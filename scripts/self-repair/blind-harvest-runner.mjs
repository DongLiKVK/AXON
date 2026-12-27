import { spawnSync } from 'node:child_process';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, isAbsolute, join, resolve } from 'node:path';
import {
  callPoolMcp,
  dispatchBlindAttempt,
  extractCandidateJson,
} from './run-blind.mjs';
import { assertNoHiddenLeak, sanitizeFeedback } from './trial.mjs';
import { assertNoLeakage, isBlacklistedPath } from './harvest-bugs.mjs';

const DEFAULT_MCP_URL = 'http://127.0.0.1:4771/mcp';
const DEFAULT_MAX_COST_TIER = 'free_pool';
const DEFAULT_CONCURRENCY = 4;
const DEFAULT_MAX_FORMAT_RETRIES = 1;
const DEFAULT_MAX_SEMANTIC_ATTEMPTS = 2;
const DEFAULT_MAX_SLOT_RETRIES = 5;
const SOFT_EXCLUDE_THRESHOLD = 2;
const SOFT_EXCLUDE_CODES = new Set(['empty_output', 'no_answer', 'slot_timeout', 'lan_gpu_offline']);
const DEFAULT_MAX_PROMPT_BYTES = 15_800;
const PRE_DISPATCH_FALLBACK_RE = /outbound payload blocked by L0 secret guard|prompt exceeds \d+ UTF-8 bytes/i;
const DEFAULT_WAIT_TIMEOUT_MS = 120_000;
const DEFAULT_MAX_WAIT_MS = 360_000;
const DEFAULT_TIMEOUT_MS = 180_000;
const MIN_TEST_NAME_CHARS = 6;
const MAX_HISTORY_ENTRIES = 2;
const MAX_HISTORY_SNIPPET_CHARS = 1_200;

const SECRET_PATTERNS = Object.freeze([
  { name: 'openai_style_key', regex: /\bsk-[A-Za-z0-9]{16,}\b/ },
  { name: 'github_pat', regex: /\bghp_[A-Za-z0-9]{20,}\b/ },
  { name: 'mdcg_token', regex: /\bmdcg1\./i },
  { name: 'tk_token', regex: /\btk_[A-Za-z0-9_-]{8,}\b/ },
  { name: 'aws_access_key', regex: /\bAKIA[0-9A-Z]{16}\b/ },
  { name: 'bearer_token', regex: /\bBearer\s+[A-Za-z0-9._-]{16,}/i },
  { name: 'private_key_block', regex: /-----BEGIN [A-Z ]*PRIVATE KEY-----/ },
  {
    name: 'assigned_secret',
    regex: /\b(?:api[_-]?key|secret|password|token)\s*[:=]\s*['"][^'"]{8,}['"]/i,
  },
]);

const REPORT_BUCKETS = Object.freeze([
  'passed',
  'invalid_json',
  'out_of_scope',
  'before_not_found',
  'public_test_failed',
  'hidden_test_failed',
  'slot_unavailable',
]);

function createEmptyCounts() {
  const counts = {};
  for (const key of REPORT_BUCKETS) {
    counts[key] = 0;
  }
  return counts;
}

function isPlainObject(val) {
  return val !== null && typeof val === 'object' && !Array.isArray(val);
}

function hasExactKeys(obj, keys) {
  if (!isPlainObject(obj)) return false;
  const actual = Object.keys(obj);
  return actual.length === keys.length && keys.every(k => Object.hasOwn(obj, k));
}

function normalizeRelPath(rawPath) {
  let s = String(rawPath ?? '').trim().replaceAll('\\', '/');
  while (s.startsWith('./')) s = s.slice(2);
  return s;
}

function isUnsafeRelPath(rawPath) {
  const norm = normalizeRelPath(rawPath);
  if (!norm || norm.includes('\0')) return true;
  if (isAbsolute(rawPath) || norm.startsWith('/') || /^[a-z]:/i.test(norm)) return true;
  const parts = norm.split('/');
  if (parts.some(p => p === '..' || p === '')) return true;
  return false;
}

function readJsonFile(filePath) {
  return JSON.parse(readFileSync(filePath, 'utf8'));
}

function roundRate(num, den) {
  if (!den || den <= 0) return 0;
  return Number((num / den).toFixed(4));
}

function truncateUtf8ToBytes(text, maxBytes) {
  if (Buffer.byteLength(text, 'utf8') <= maxBytes) return text;
  const marker = '\n// ... [truncated to fit prompt budget]';
  const markerBytes = Buffer.byteLength(marker, 'utf8');
  const limit = Math.max(0, maxBytes - markerBytes);
  const buf = Buffer.from(text, 'utf8').subarray(0, limit);
  return buf.toString('utf8').replace(/\uFFFD+$/g, '') + marker;
}

function checkTextForLeaks(text, hiddenBundle) {
  const raw = String(text ?? '');
  const lower = raw.toLowerCase();

  // Check raw git unified fix diff headers.
  if (/^diff --git a\/.+ b\/.+/m.test(raw)) {
    return { ok: false, reason: 'leak_blocked:fix_diff_header' };
  }
  if (hiddenBundle?.referenceDiff && typeof hiddenBundle.referenceDiff === 'string') {
    const trimmedDiff = hiddenBundle.referenceDiff.trim();
    if (trimmedDiff.length >= 24 && raw.includes(trimmedDiff)) {
      return { ok: false, reason: 'leak_blocked:fix_diff_verbatim' };
    }
  }

  // Check commit SHAs (full and 7/8-char prefixes).
  for (const rawSha of [hiddenBundle?.commitSha, hiddenBundle?.parentSha]) {
    const sha = String(rawSha ?? '').trim().toLowerCase();
    if (sha.length < 7) continue;
    if (
      lower.includes(sha)
      || lower.includes(sha.slice(0, 8))
      || lower.includes(sha.slice(0, 7))
    ) {
      return { ok: false, reason: `leak_blocked:commit_sha:${sha.slice(0, 8)}` };
    }
  }

  // Check standalone hidden test names & file paths.
  for (const name of hiddenBundle?.hiddenTestNames ?? []) {
    if (typeof name === 'string' && name.length >= MIN_TEST_NAME_CHARS && raw.includes(name)) {
      return { ok: false, reason: `leak_blocked:hidden_test_name:${name}` };
    }
  }
  for (const tf of hiddenBundle?.testFiles ?? []) {
    const norm = normalizeRelPath(tf).toLowerCase();
    if (norm && lower.includes(norm)) {
      return { ok: false, reason: `leak_blocked:hidden_test_path:${norm}` };
    }
  }

  // Check secret credentials.
  for (const pat of SECRET_PATTERNS) {
    if (pat.regex.test(raw)) {
      return { ok: false, reason: `leak_blocked:secret_credential:${pat.name}` };
    }
  }

  return { ok: true };
}

function collectObjectStrings(value, out = []) {
  if (typeof value === 'string') {
    out.push(value);
  } else if (Array.isArray(value)) {
    for (const item of value) collectObjectStrings(item, out);
  } else if (isPlainObject(value)) {
    for (const [k, v] of Object.entries(value)) {
      out.push(k);
      collectObjectStrings(v, out);
    }
  }
  return out;
}

export function checkProblemLeakGuard(problem, hiddenBundle = null, promptText = null) {
  if (!isPlainObject(problem)) {
    return { ok: false, reason: 'leak_blocked:invalid_problem_object' };
  }

  if (hiddenBundle && isPlainObject(hiddenBundle)) {
    try {
      assertNoLeakage(problem, hiddenBundle);
    } catch (err) {
      return { ok: false, reason: err instanceof Error ? err.message : String(err) };
    }
  }

  try {
    assertNoHiddenLeak(problem, {
      baseline: hiddenBundle?.parentSha ?? '',
      leakMarkers: Array.isArray(hiddenBundle?.leakMarkers) ? hiddenBundle.leakMarkers : [],
    });
  } catch (err) {
    return { ok: false, reason: err instanceof Error ? err.message : String(err) };
  }

  const serializedProblem = JSON.stringify(problem);
  const probCheck = checkTextForLeaks(serializedProblem, hiddenBundle);
  if (!probCheck.ok) return probCheck;

  for (const fieldText of collectObjectStrings(problem)) {
    const fieldCheck = checkTextForLeaks(fieldText, hiddenBundle);
    if (!fieldCheck.ok) return fieldCheck;
  }

  if (promptText !== null && promptText !== undefined) {
    const promptCheck = checkTextForLeaks(String(promptText), hiddenBundle);
    if (!promptCheck.ok) return promptCheck;
  }

  return { ok: true };
}

function validateEditEntry(entry, index) {
  if (!isPlainObject(entry)) {
    return { ok: false, detail: `edit[${index}] must be an object` };
  }
  const { file, before, after } = entry;
  if (typeof file !== 'string' || !file.isWellFormed() || file.trim().length === 0 || file.includes('\0')) {
    return { ok: false, detail: `edit[${index}].file must be a non-empty string` };
  }
  if (typeof before !== 'string' || !before.isWellFormed() || before.length === 0 || before.includes('\0')) {
    return { ok: false, detail: `edit[${index}].before must be a non-empty string` };
  }
  if (typeof after !== 'string' || !after.isWellFormed() || after.trim().length === 0 || after.includes('\0')) {
    return { ok: false, detail: `edit[${index}].after must be a non-empty string` };
  }
  if (after === before) {
    return { ok: false, detail: `edit[${index}].after must differ from before` };
  }
  return {
    ok: true,
    edit: {
      file: normalizeRelPath(file),
      rawFile: file,
      before,
      after,
    },
  };
}

export function validateCandidatePatch(rawReply, problem, sourceFilesMap) {
  const extracted = extractCandidateJson(rawReply);
  if (!extracted.ok) {
    return {
      ok: false,
      bucket: 'invalid_json',
      errorCode: extracted.errorCode,
      isFormatError: true,
      detail: extracted.detail,
    };
  }

  const parsed = extracted.parsed;
  let rawEdits = null;
  let shape = null;

  if (hasExactKeys(parsed, ['file', 'before', 'after'])) {
    shape = 'single_object';
    rawEdits = [{ file: parsed.file, before: parsed.before, after: parsed.after }];
  } else if (hasExactKeys(parsed, ['edits']) && Array.isArray(parsed.edits)) {
    if (parsed.edits.length === 0) {
      return {
        ok: false,
        bucket: 'invalid_json',
        errorCode: 'schema_invalid',
        isFormatError: true,
        detail: 'edits array must be non-empty',
      };
    }
    shape = 'edits_array';
    rawEdits = [];
    for (let i = 0; i < parsed.edits.length; i++) {
      const item = parsed.edits[i];
      if (!hasExactKeys(item, ['file', 'before', 'after'])) {
        return {
          ok: false,
          bucket: 'invalid_json',
          errorCode: 'schema_invalid',
          isFormatError: true,
          detail: `edits[${i}] must have exact keys file, before, after`,
        };
      }
      rawEdits.push({ file: item.file, before: item.before, after: item.after });
    }
  } else if (hasExactKeys(parsed, ['edits']) && isPlainObject(parsed.edits)) {
    const fileKeys = Object.keys(parsed.edits);
    if (fileKeys.length === 0) {
      return {
        ok: false,
        bucket: 'invalid_json',
        errorCode: 'schema_invalid',
        isFormatError: true,
        detail: 'edits map must be non-empty',
      };
    }
    shape = 'edits_map';
    rawEdits = [];
    for (const key of fileKeys) {
      const item = parsed.edits[key];
      if (!hasExactKeys(item, ['before', 'after'])) {
        return {
          ok: false,
          bucket: 'invalid_json',
          errorCode: 'schema_invalid',
          isFormatError: true,
          detail: `edits["${key}"] must have exact keys before, after`,
        };
      }
      rawEdits.push({ file: key, before: item.before, after: item.after });
    }
  } else {
    return {
      ok: false,
      bucket: 'invalid_json',
      errorCode: 'schema_invalid',
      isFormatError: true,
      detail: 'JSON must match {file,before,after} or {edits:[{file,before,after}]}',
    };
  }

  const normalizedEdits = [];
  for (let i = 0; i < rawEdits.length; i++) {
    const check = validateEditEntry(rawEdits[i], i);
    if (!check.ok) {
      return {
        ok: false,
        bucket: 'invalid_json',
        errorCode: 'schema_invalid',
        isFormatError: true,
        detail: check.detail,
      };
    }
    normalizedEdits.push(check.edit);
  }

  const allowedSet = new Set(
    (Array.isArray(problem?.allowFiles) ? problem.allowFiles : []).map(normalizeRelPath),
  );
  for (const edit of normalizedEdits) {
    if (isUnsafeRelPath(edit.rawFile) || isBlacklistedPath(edit.file) || !allowedSet.has(edit.file)) {
      return {
        ok: false,
        bucket: 'out_of_scope',
        errorCode: 'out_of_scope',
        isFormatError: false,
        detail: `file not permitted: ${edit.file}`,
      };
    }
  }

  const patchedFiles = {};
  if (isPlainObject(sourceFilesMap)) {
    for (const [k, v] of Object.entries(sourceFilesMap)) {
      patchedFiles[normalizeRelPath(k)] = String(v);
    }
  }

  const cleanEdits = [];
  for (const edit of normalizedEdits) {
    const content = patchedFiles[edit.file];
    if (typeof content !== 'string') {
      return {
        ok: false,
        bucket: 'before_not_found',
        errorCode: 'before_not_found',
        isFormatError: false,
        detail: `source content unavailable for ${edit.file}`,
      };
    }
    const idx = content.indexOf(edit.before);
    if (idx < 0) {
      return {
        ok: false,
        bucket: 'before_not_found',
        errorCode: 'before_not_found',
        isFormatError: false,
        detail: `before substring not found in ${edit.file}`,
      };
    }
    if (content.indexOf(edit.before, idx + 1) !== -1) {
      return {
        ok: false,
        bucket: 'before_not_found',
        errorCode: 'before_not_unique',
        isFormatError: false,
        detail: `before substring is not unique in ${edit.file}`,
      };
    }
    patchedFiles[edit.file] = content.slice(0, idx) + edit.after + content.slice(idx + edit.before.length);
    cleanEdits.push({ file: edit.file, before: edit.before, after: edit.after });
  }

  return {
    ok: true,
    shape,
    edits: cleanEdits,
    patchedFiles,
    parseSource: extracted.source,
  };
}

function stripTrailingCfgTestBlock(content, problemSource) {
  const lines = String(content ?? '').replaceAll('\r\n', '\n').split('\n');
  let cfgTestIdx = -1;
  for (let i = 5; i < lines.length; i++) {
    if (/^\s*#\[cfg\(test\)\]/.test(lines[i])) {
      cfgTestIdx = i;
      break;
    }
  }
  if (cfgTestIdx < 0) return lines.join('\n');

  const probText = String(problemSource ?? '');
  if (probText.length > 0) {
    const afterLines = lines.slice(cfgTestIdx);
    const hasAfterLine = afterLines.some(ln => {
      const t = ln.trim();
      return t.length >= 12 && probText.includes(t);
    });
    if (hasAfterLine) return lines.join('\n');
  }

  return lines.slice(0, cfgTestIdx).join('\n').trimEnd();
}

function extractAnchorExcerpt(fullContent, problemExcerpt, maxBytes) {
  const allLines = String(fullContent ?? '').replaceAll('\r\n', '\n').split('\n');
  const excerptLines = String(problemExcerpt ?? '')
    .replaceAll('\r\n', '\n')
    .split('\n')
    .map(l => l.trim())
    .filter(l => l.length >= 8 && !l.startsWith('// === FILE:') && !l.startsWith('// ...'));

  const anchorSet = new Set();
  if (excerptLines.length > 0) {
    const needleSet = new Set(excerptLines);
    for (let i = 0; i < allLines.length; i++) {
      if (needleSet.has(allLines[i].trim())) {
        anchorSet.add(i);
      }
    }
  }

  if (anchorSet.size === 0) {
    return truncateUtf8ToBytes(allLines.join('\n'), maxBytes);
  }

  const buildFor = (headerCount, radius) => {
    const ranges = [];
    if (headerCount > 0 && allLines.length > 0) {
      ranges.push([0, Math.min(allLines.length - 1, headerCount - 1)]);
    }
    for (const idx of anchorSet) {
      ranges.push([Math.max(0, idx - radius), Math.min(allLines.length - 1, idx + radius)]);
    }
    ranges.sort((a, b) => a[0] - b[0]);
    const merged = [ranges[0]];
    for (let i = 1; i < ranges.length; i++) {
      const prev = merged[merged.length - 1];
      const cur = ranges[i];
      if (cur[0] <= prev[1] + 3) {
        prev[1] = Math.max(prev[1], cur[1]);
      } else {
        merged.push(cur);
      }
    }
    return merged.map(([s, e]) => allLines.slice(s, e + 1).join('\n')).join('\n// ...\n');
  };

  for (const [hdr, rad] of [[40, 120], [40, 60], [25, 30], [15, 15], [10, 6], [5, 2], [0, 1]]) {
    const candidate = buildFor(hdr, rad);
    if (Buffer.byteLength(candidate, 'utf8') <= maxBytes) {
      return candidate;
    }
  }
  return truncateUtf8ToBytes(buildFor(0, 1), maxBytes);
}

export function buildExpandedPreFixSource(problem, sourceFilesMap, maxSourceBytes = 50_000) {
  const allowFiles = Array.isArray(problem?.allowFiles) ? problem.allowFiles.map(normalizeRelPath) : [];
  if (allowFiles.length === 0 || !isPlainObject(sourceFilesMap)) {
    return String(problem?.source ?? '');
  }

  const prepared = {};
  for (const file of allowFiles) {
    const raw = sourceFilesMap[file];
    if (typeof raw !== 'string' || raw.length === 0) continue;
    const perProblemExcerpt = isPlainObject(problem?.sources) && typeof problem.sources[file] === 'string'
      ? problem.sources[file]
      : (allowFiles.length === 1 ? String(problem?.source ?? '') : String(problem?.source ?? ''));
    const normalized = raw.replaceAll('\r\n', '\n');
    prepared[file] = file.endsWith('.rs')
      ? stripTrailingCfgTestBlock(normalized, perProblemExcerpt)
      : normalized;
  }

  const availableFiles = allowFiles.filter(f => typeof prepared[f] === 'string');
  if (availableFiles.length === 0) {
    return String(problem?.source ?? '');
  }

  const formatMap = (map) => (availableFiles.length === 1
    ? map[availableFiles[0]]
    : availableFiles.map(f => `// === FILE: ${f} ===\n${map[f]}`).join('\n\n'));

  const fullFormatted = formatMap(prepared);
  if (Buffer.byteLength(fullFormatted, 'utf8') <= maxSourceBytes) {
    return fullFormatted;
  }

  const overhead = availableFiles.length === 1
    ? 0
    : Buffer.byteLength(
      availableFiles.map(f => `// === FILE: ${f} ===\n`).join('\n\n'),
      'utf8',
    );
  const availBytes = Math.max(2_400, maxSourceBytes - overhead);
  const totalRawBytes = availableFiles.reduce(
    (sum, f) => sum + Buffer.byteLength(prepared[f], 'utf8'),
    0,
  );
  const sliced = {};
  for (const f of availableFiles) {
    const rawBytes = Buffer.byteLength(prepared[f], 'utf8');
    const share = totalRawBytes > 0
      ? Math.floor((availBytes * rawBytes) / totalRawBytes)
      : Math.floor(availBytes / availableFiles.length);
    const budget = Math.max(2_400, share);
    const problemExcerpt = isPlainObject(problem?.sources) && typeof problem.sources[f] === 'string'
      ? problem.sources[f]
      : String(problem?.source ?? '');
    sliced[f] = rawBytes <= budget
      ? prepared[f]
      : extractAnchorExcerpt(prepared[f], problemExcerpt, budget);
  }

  const result = formatMap(sliced);
  return Buffer.byteLength(result, 'utf8') <= maxSourceBytes
    ? result
    : truncateUtf8ToBytes(result, maxSourceBytes);
}

function capSnippet(text, maxChars = MAX_HISTORY_SNIPPET_CHARS) {
  const s = String(text ?? '');
  if (s.length <= maxChars) return s;
  return `${s.slice(0, maxChars)}\n... [truncated]`;
}

function formatPreviousAttemptsBlock(previousAttempts) {
  if (!Array.isArray(previousAttempts) || previousAttempts.length === 0) return [];
  const recent = previousAttempts.slice(-MAX_HISTORY_ENTRIES);
  const lines = ['', 'Previous candidate attempts (do NOT repeat failed patches):'];
  for (const entry of recent) {
    const outcome = String(entry?.outcome ?? 'rejected');
    lines.push(`- Attempt ${String(entry?.attempt ?? '?')} outcome: ${outcome}`);
    if (outcome === 'hidden_test_failed') {
      lines.push('  Your previous candidate patch passed public checks but FAILED hidden verification (hidden evaluation details withheld). Do NOT repeat this patch; inspect edge cases, missing branches, error paths, callers, or multi-file consistency and return a different, more complete fix.');
    } else if (typeof entry?.detail === 'string' && entry.detail.trim().length > 0) {
      lines.push(`  Detail: ${capSnippet(entry.detail.trim(), 900)}`);
    }
    if (Array.isArray(entry?.edits) && entry.edits.length > 0) {
      const compactEdits = entry.edits.map(e => ({
        file: e.file,
        before: capSnippet(e.before, MAX_HISTORY_SNIPPET_CHARS),
        after: capSnippet(e.after, MAX_HISTORY_SNIPPET_CHARS),
      }));
      lines.push(`  Patch tried: ${JSON.stringify(compactEdits)}`);
    }
  }
  return lines;
}

export function buildHarvestRepairPrompt(problem, {
  feedback = null,
  formatRepairError = null,
  maxPromptBytes = DEFAULT_MAX_PROMPT_BYTES,
  sourceTextOverride = null,
  previousAttempts = [],
} = {}) {
  const allowFiles = Array.isArray(problem?.allowFiles) ? problem.allowFiles.map(normalizeRelPath) : [];
  const isSingle = allowFiles.length <= 1;
  const formatObj = isSingle
    ? {
      file: allowFiles[0] ?? '<allowed-file>',
      before: '<exact unique literal substring>',
      after: '<non-empty replacement>',
    }
    : {
      edits: allowFiles.map(f => ({
        file: f,
        before: '<exact unique literal substring>',
        after: '<non-empty replacement>',
      })),
    };

  const headerLines = [
    `Task: ${String(problem?.taskId ?? '')}`,
    `Tier: ${String(problem?.tier ?? (isSingle ? 'single_file' : 'multi_file'))}`,
    `Allowed files: ${allowFiles.join(', ')}`,
    `Symptom: ${String(problem?.symptom ?? '')}`,
    '',
    'Strict output rules:',
    '- Return ONLY a single raw JSON object matching the exact schema below.',
    '- NO markdown fences (no ```json or ```).',
    '- NO explanation, prose, or extra keys.',
    '- NO tool calls, file reads, or delegation.',
    '- Every "file" must be in Allowed files.',
    '- Every "before" must be an exact, unique literal substring in that file.',
    '- Every "after" must be non-empty and different from "before".',
  ];

  if (formatRepairError) {
    headerLines.push(
      '',
      'Format self-repair notice:',
      `Previous reply could not be parsed (${String(formatRepairError)}).`,
      'Return ONLY the corrected raw JSON object matching the schema below with no extra text.',
    );
  } else {
    const historyLines = formatPreviousAttemptsBlock(previousAttempts);
    if (historyLines.length > 0) {
      headerLines.push(...historyLines);
    } else if (feedback && typeof feedback === 'object') {
      headerLines.push(
        '',
        'Previous attempt feedback:',
        `status: ${String(feedback.status ?? 'rejected')}`,
        ...(feedback.detail ? [`detail: ${String(feedback.detail)}`] : []),
        'Correct the issue and return ONLY the raw JSON object.',
      );
    }
  }

  headerLines.push(
    '',
    'Required JSON format:',
    JSON.stringify(formatObj, null, 2),
    '',
    'Source:',
  );

  const prefix = headerLines.join('\n') + '\n';
  if (
    Array.isArray(previousAttempts)
    && previousAttempts.length > 0
    && Buffer.byteLength(prefix, 'utf8') > maxPromptBytes - 1_500
  ) {
    return buildHarvestRepairPrompt(problem, {
      feedback,
      formatRepairError,
      maxPromptBytes,
      sourceTextOverride,
      previousAttempts: [],
    });
  }
  const remainingBytes = Math.max(256, maxPromptBytes - Buffer.byteLength(prefix, 'utf8'));
  const rawSource = sourceTextOverride !== null && sourceTextOverride !== undefined
    ? String(sourceTextOverride)
    : String(problem?.source ?? '');
  const sourceText = truncateUtf8ToBytes(rawSource, remainingBytes);
  return prefix + sourceText;
}

function buildSafeRepairPrompt({
  problem,
  hidden,
  expandedSource,
  previousAttempts,
  feedback,
  formatRepairError = null,
  maxPromptBytes = DEFAULT_MAX_PROMPT_BYTES,
}) {
  const candidates = formatRepairError
    ? [
      { sourceTextOverride: expandedSource, previousAttempts: [] },
      { sourceTextOverride: null, previousAttempts: [] },
    ]
    : [
      { sourceTextOverride: expandedSource, previousAttempts },
      { sourceTextOverride: expandedSource, previousAttempts: [] },
      { sourceTextOverride: null, previousAttempts },
      {
        sourceTextOverride: null,
        previousAttempts: [],
        feedback: feedback ? sanitizeFeedback({ status: feedback.status ?? 'rejected' }) : null,
      },
    ];

  let lastReason = 'leak_blocked:prompt_rejected';
  for (const cand of candidates) {
    const prompt = buildHarvestRepairPrompt(problem, {
      feedback: cand.feedback !== undefined ? cand.feedback : feedback,
      formatRepairError,
      maxPromptBytes,
      sourceTextOverride: cand.sourceTextOverride,
      previousAttempts: cand.previousAttempts,
    });
    const check = checkProblemLeakGuard(problem, hidden, prompt);
    if (check.ok) {
      return { ok: true, prompt };
    }
    lastReason = check.reason;
  }
  return { ok: false, reason: lastReason };
}

function defaultLoadSourceFiles(problem, hidden, repoPath) {
  const allowFiles = Array.isArray(problem?.allowFiles) ? problem.allowFiles.map(normalizeRelPath) : [];
  const map = {};
  const canUseGit = Boolean(repoPath && hidden?.parentSha);

  for (const file of allowFiles) {
    if (canUseGit) {
      const res = spawnSync('git', ['show', `${hidden.parentSha}:${file}`], {
        cwd: repoPath,
        encoding: 'utf8',
        timeout: 30_000,
        maxBuffer: 16 << 20,
      });
      if (res.status === 0 && typeof res.stdout === 'string') {
        map[file] = res.stdout.replaceAll('\r\n', '\n');
        continue;
      }
    }
    if (isPlainObject(problem?.sources) && typeof problem.sources[file] === 'string') {
      map[file] = problem.sources[file].replaceAll('\r\n', '\n');
    } else if (allowFiles.length === 1 && typeof problem?.source === 'string') {
      map[file] = problem.source.replaceAll('\r\n', '\n');
    }
  }
  return map;
}

function gitHasFileAtRev(repoPath, rev, relPath) {
  const res = spawnSync('git', ['cat-file', '-e', `${rev}:${relPath}`], {
    cwd: repoPath,
    timeout: 15_000,
    stdio: 'ignore',
  });
  return res.status === 0;
}

function exportParentToTempDir(repoPath, parentSha, tempRepoDir) {
  mkdirSync(tempRepoDir, { recursive: true });
  const archive = spawnSync('git', ['archive', parentSha], {
    cwd: repoPath,
    timeout: 60_000,
    maxBuffer: 64 << 20,
  });
  if (archive.status !== 0) {
    return { ok: false, detail: (archive.stderr?.toString() || 'git archive failed').slice(0, 240) };
  }
  const unpack = spawnSync('tar', ['-xf', '-', '-C', tempRepoDir], {
    input: archive.stdout,
    timeout: 60_000,
  });
  if (unpack.status !== 0) {
    return { ok: false, detail: (unpack.stderr?.toString() || 'tar unpack failed').slice(0, 240) };
  }
  return { ok: true };
}

function extractCrateFromPath(relPath) {
  const m = normalizeRelPath(relPath).match(/^crates\/([^/]+)\//);
  return m ? m[1] : null;
}

function escapeRegExp(str) {
  return String(str).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

export function redactHiddenMarkersFromDiagnostic(detail, hiddenBundle = null) {
  let text = String(detail ?? '').replaceAll('\r\n', '\n');
  if (!text.trim()) return '';

  text = text.replace(/^diff --git a\/.+ b\/.+$/gm, '<redacted>');

  if (hiddenBundle && typeof hiddenBundle === 'object') {
    const refDiff = typeof hiddenBundle.referenceDiff === 'string'
      ? hiddenBundle.referenceDiff.trim()
      : '';
    if (refDiff.length >= 24 && text.includes(refDiff)) {
      text = text.replaceAll(refDiff, '<redacted>');
    }

    for (const rawSha of [hiddenBundle.commitSha, hiddenBundle.parentSha]) {
      const sha = String(rawSha ?? '').trim();
      if (sha.length < 7) continue;
      for (const candidate of [sha, sha.slice(0, 8), sha.slice(0, 7)]) {
        if (candidate.length >= 7) {
          text = text.replace(new RegExp(escapeRegExp(candidate), 'gi'), '<redacted-sha>');
        }
      }
    }

    for (const name of hiddenBundle.hiddenTestNames ?? []) {
      if (typeof name === 'string' && name.length >= MIN_TEST_NAME_CHARS) {
        text = text.replace(new RegExp(escapeRegExp(name), 'gi'), '<redacted-test>');
      }
    }

    for (const tf of hiddenBundle.testFiles ?? []) {
      const norm = normalizeRelPath(tf);
      if (!norm) continue;
      text = text.replace(new RegExp(escapeRegExp(norm), 'gi'), '<redacted-test-file>');
      const win = norm.replaceAll('/', '\\');
      if (win !== norm) {
        text = text.replace(new RegExp(escapeRegExp(win), 'gi'), '<redacted-test-file>');
      }
    }

    for (const marker of hiddenBundle.leakMarkers ?? []) {
      if (typeof marker === 'string' && marker.length >= 4) {
        text = text.replace(new RegExp(escapeRegExp(marker), 'gi'), '<redacted>');
      }
    }
  }

  for (const pat of SECRET_PATTERNS) {
    text = text.replace(
      new RegExp(pat.regex.source, pat.regex.flags.includes('g') ? pat.regex.flags : `${pat.regex.flags}g`),
      '<redacted>',
    );
  }

  return text.trim();
}

export function extractPublicDiagnostic(stdout, stderr, maxChars = 900) {
  const combined = `${stderr || ''}\n${stdout || ''}`
    .replaceAll('\r\n', '\n')
    .replace(/[A-Za-z]:\\[^\s'"]*axon-blind-harvest-[^\s'"]*/g, '<temp-repo>')
    .replace(/\/[^\s'"]*axon-blind-harvest-[^\s'"]*/g, '<temp-repo>')
    .trim();
  if (!combined) return 'public check failed';
  const lines = combined.split('\n');
  const markerIdx = lines.findIndex(ln =>
    /error\[E\d+\]|\berror:|AssertionError|FAILED|not ok|panicked at|SyntaxError|TypeError|ReferenceError/i.test(ln)
  );
  const start = markerIdx >= 0 ? Math.max(0, markerIdx - 1) : Math.max(0, lines.length - 16);
  let excerpt = lines.slice(start, start + 24).join('\n').trim();
  if (!excerpt) excerpt = combined.slice(-maxChars);
  for (const pat of SECRET_PATTERNS) {
    excerpt = excerpt.replace(new RegExp(pat.regex.source, pat.regex.flags.includes('g') ? pat.regex.flags : `${pat.regex.flags}g`), '<redacted>');
  }
  return excerpt.length > maxChars ? `${excerpt.slice(0, maxChars)}\n...` : excerpt;
}

function runCargoCheck(tempRepoDir, cargoArgs, timeoutMs) {
  const res = spawnSync('cargo', cargoArgs, {
    cwd: tempRepoDir,
    encoding: 'utf8',
    timeout: timeoutMs,
    env: {
      ...process.env,
      CARGO_BUILD_JOBS: process.env.CARGO_BUILD_JOBS || '1',
      RUST_TEST_THREADS: process.env.RUST_TEST_THREADS || '1',
    },
    maxBuffer: 16 << 20,
  });
  return {
    passed: res.status === 0,
    exitCode: res.status ?? 1,
    detail: extractPublicDiagnostic(res.stdout, res.stderr, 900),
  };
}

export function verifyHarvestCandidateInTempRepo({
  problem,
  hidden,
  edits,
  repoPath = '.',
  timeoutMs = DEFAULT_TIMEOUT_MS,
}) {
  const absRepo = resolve(repoPath);
  const parentSha = hidden?.parentSha;
  if (!parentSha) {
    return { publicPassed: false, hiddenPassed: false, stage: 'missing_parent_sha', detail: 'hidden.parentSha missing' };
  }

  const tempRoot = mkdtempSync(join(tmpdir(), 'axon-blind-harvest-'));
  const tempRepoDir = join(tempRoot, 'repo');

  try {
    const exported = exportParentToTempDir(absRepo, parentSha, tempRepoDir);
    if (!exported.ok) {
      return { publicPassed: false, hiddenPassed: false, stage: 'export_parent', detail: exported.detail };
    }

    // Apply candidate edits strictly against pre-fix files.
    for (const edit of edits) {
      const target = join(tempRepoDir, edit.file);
      if (!existsSync(target)) {
        return { publicPassed: false, hiddenPassed: false, stage: 'missing_file', detail: edit.file };
      }
      const src = readFileSync(target, 'utf8').replaceAll('\r\n', '\n');
      const idx = src.indexOf(edit.before);
      if (idx < 0 || src.indexOf(edit.before, idx + 1) !== -1) {
        return { publicPassed: false, hiddenPassed: false, stage: 'patch_mismatch', detail: edit.file };
      }
      writeFileSync(target, src.slice(0, idx) + edit.after + src.slice(idx + edit.before.length), 'utf8');
    }

    const allowFiles = (Array.isArray(problem?.allowFiles) ? problem.allowFiles : []).map(normalizeRelPath);
    const isJsTask = allowFiles.length > 0 && allowFiles.every(f => f.endsWith('.mjs') || f.endsWith('.js'));
    const testFiles = (Array.isArray(hidden?.testFiles) ? hidden.testFiles : []).map(normalizeRelPath);

    // Phase 1: PUBLIC verification BEFORE hidden tests are restored.
    if (isJsTask) {
      for (const rel of allowFiles) {
        const chk = spawnSync(process.execPath, ['--check', rel], {
          cwd: tempRepoDir,
          encoding: 'utf8',
          timeout: Math.min(30_000, timeoutMs),
        });
        if (chk.status !== 0) {
          return {
            publicPassed: false,
            hiddenPassed: false,
            stage: 'public_js_syntax',
            exitCode: chk.status ?? 1,
            detail: (chk.stderr || chk.stdout || '').slice(-300),
          };
        }
      }
      const preExistingJsTests = testFiles.filter(
        tf => (tf.endsWith('.test.mjs') || tf.endsWith('.test.js'))
          && gitHasFileAtRev(absRepo, parentSha, tf),
      );
      if (preExistingJsTests.length > 0) {
        const pubRes = spawnSync(process.execPath, ['--test', ...preExistingJsTests], {
          cwd: tempRepoDir,
          encoding: 'utf8',
          timeout: timeoutMs,
        });
        if (pubRes.status !== 0) {
          return {
            publicPassed: false,
            hiddenPassed: false,
            stage: 'public_node_test',
            exitCode: pubRes.status ?? 1,
            detail: extractPublicDiagnostic(pubRes.stdout, pubRes.stderr, 900),
          };
        }
      }
    } else {
      const crates = [...new Set(allowFiles.map(extractCrateFromPath).filter(Boolean))];
      for (const crateName of crates) {
        const pubRes = runCargoCheck(
          tempRepoDir,
          ['test', '--locked', '--offline', '-p', crateName, '--lib'],
          timeoutMs,
        );
        if (!pubRes.passed) {
          return {
            publicPassed: false,
            hiddenPassed: false,
            stage: 'public_cargo_lib',
            crate: crateName,
            exitCode: pubRes.exitCode,
            detail: pubRes.detail,
          };
        }
      }
    }

    // Phase 2: HIDDEN verification (only after public checks pass and candidate is fixed).
    const hiddenTestsMap = isPlainObject(hidden?.hiddenTests) ? hidden.hiddenTests : {};
    const restoredTestFiles = [];
    for (const tf of testFiles) {
      let testContent = typeof hiddenTestsMap[tf] === 'string' ? hiddenTestsMap[tf] : null;
      if (testContent === null && hidden?.commitSha) {
        const show = spawnSync('git', ['show', `${hidden.commitSha}:${tf}`], {
          cwd: absRepo,
          encoding: 'utf8',
          timeout: 30_000,
          maxBuffer: 16 << 20,
        });
        if (show.status === 0) testContent = show.stdout;
      }
      if (testContent === null) {
        return { publicPassed: true, hiddenPassed: false, stage: 'restore_hidden_test', detail: tf };
      }
      const dst = join(tempRepoDir, tf);
      mkdirSync(dirname(dst), { recursive: true });
      writeFileSync(dst, testContent, 'utf8');
      restoredTestFiles.push(tf);
    }

    if (restoredTestFiles.length === 0) {
      const inlineEntries = Object.entries(hiddenTestsMap).filter(([k, v]) => k.startsWith('inline:') && typeof v === 'string' && v.trim().length > 0);
      if (inlineEntries.length === 0) {
        return { publicPassed: true, hiddenPassed: false, stage: 'no_hidden_tests', detail: 'no hidden test files or inline snippets' };
      }
      for (const [key, snippet] of inlineEntries) {
        const rel = normalizeRelPath(key.slice('inline:'.length));
        const dst = join(tempRepoDir, rel);
        if (!existsSync(dst)) continue;
        if (rel.endsWith('.rs')) {
          const existing = readFileSync(dst, 'utf8');
          const modName = `__axon_hidden_check_${Math.random().toString(36).slice(2, 8)}`;
          writeFileSync(dst, `${existing}\n\n#[cfg(test)]\nmod ${modName} {\n    use super::*;\n${snippet}\n}\n`, 'utf8');
          restoredTestFiles.push(rel);
        } else if (rel.endsWith('.mjs') || rel.endsWith('.js')) {
          const testFile = `${rel.replace(/\.(mjs|js)$/, '')}.__hidden.test.mjs`;
          writeFileSync(join(tempRepoDir, testFile), snippet, 'utf8');
          restoredTestFiles.push(testFile);
        }
      }
    }

    if (isJsTask || restoredTestFiles.every(f => f.endsWith('.mjs') || f.endsWith('.js'))) {
      const jsHidden = restoredTestFiles.filter(f => f.endsWith('.test.mjs') || f.endsWith('.test.js'));
      if (jsHidden.length === 0) {
        return { publicPassed: true, hiddenPassed: false, stage: 'no_js_hidden_tests', detail: restoredTestFiles.join(',') };
      }
      const hidRes = spawnSync(process.execPath, ['--test', ...jsHidden], {
        cwd: tempRepoDir,
        encoding: 'utf8',
        timeout: timeoutMs,
      });
      return {
        publicPassed: true,
        hiddenPassed: hidRes.status === 0,
        stage: 'hidden_node_test',
        exitCode: hidRes.status ?? 1,
        detail: ((hidRes.stderr || '') + '\n' + (hidRes.stdout || '')).slice(-300),
      };
    }

    const rsTargets = restoredTestFiles.filter(f => f.endsWith('.rs'));
    const intTargets = rsTargets
      .map(f => f.match(/^crates\/([^/]+)\/tests\/([^/]+)\.rs$/))
      .filter(Boolean);
    if (intTargets.length > 0) {
      for (const m of intTargets) {
        const hidRes = runCargoCheck(
          tempRepoDir,
          ['test', '--locked', '--offline', '-p', m[1], '--test', m[2]],
          timeoutMs,
        );
        if (!hidRes.passed) {
          return {
            publicPassed: true,
            hiddenPassed: false,
            stage: 'hidden_cargo_test',
            crate: m[1],
            exitCode: hidRes.exitCode,
            detail: hidRes.detail,
          };
        }
      }
      return { publicPassed: true, hiddenPassed: true, stage: 'hidden_cargo_test', exitCode: 0 };
    }

    const crates = [...new Set(rsTargets.map(extractCrateFromPath).filter(Boolean))];
    if (crates.length === 0) {
      return { publicPassed: true, hiddenPassed: false, stage: 'unsupported_verifier', detail: restoredTestFiles.join(',') };
    }
    for (const crateName of crates) {
      const hidRes = runCargoCheck(
        tempRepoDir,
        ['test', '--locked', '--offline', '-p', crateName, '--lib'],
        timeoutMs,
      );
      if (!hidRes.passed) {
        return {
          publicPassed: true,
          hiddenPassed: false,
          stage: 'hidden_cargo_lib',
          crate: crateName,
          exitCode: hidRes.exitCode,
          detail: hidRes.detail,
        };
      }
    }
    return { publicPassed: true, hiddenPassed: true, stage: 'hidden_cargo_lib', exitCode: 0 };
  } finally {
    rmSync(tempRoot, { recursive: true, force: true });
  }
}

function recordExcludedSlot(excludeList, slotId) {
  if (typeof slotId === 'string' && slotId.trim().length > 0 && !excludeList.includes(slotId.trim())) {
    excludeList.push(slotId.trim());
  }
}

export async function runBlindHarvestTask({
  taskMeta,
  problem,
  hidden = null,
  repoPath = '.',
  mcpUrl = DEFAULT_MCP_URL,
  auth = undefined,
  maxCostTier = DEFAULT_MAX_COST_TIER,
  model = null,
  slotId = null,
  escalateCostTier = null,
  escalateModel = null,
  escalateSlotId = null,
  escalateFallbackSlotId = null,
  escalateSlots = [],
  excludeSlots = [],
  maxFormatRetries = DEFAULT_MAX_FORMAT_RETRIES,
  maxSemanticAttempts = DEFAULT_MAX_SEMANTIC_ATTEMPTS,
  maxSlotRetries = DEFAULT_MAX_SLOT_RETRIES,
  maxPromptBytes = DEFAULT_MAX_PROMPT_BYTES,
  timeoutMs = DEFAULT_TIMEOUT_MS,
  waitTimeoutMs = DEFAULT_WAIT_TIMEOUT_MS,
  maxWaitMs = DEFAULT_MAX_WAIT_MS,
  mcpCaller = callPoolMcp,
  sourceLoader = null,
  verifier = null,
}) {
  const startedAt = Date.now();
  const taskId = String(problem?.taskId ?? taskMeta?.taskId ?? 'unknown');
  const tier = String(problem?.tier ?? taskMeta?.tier ?? 'single_file');
  const crossCrate = Boolean(problem?.crossCrate ?? taskMeta?.crossCrate ?? false);

  // 1. Pre-dispatch anti-leak check before any prompt is constructed or sent.
  const initialLeakCheck = checkProblemLeakGuard(problem, hidden);
  if (!initialLeakCheck.ok) {
    return {
      taskId,
      tier,
      crossCrate,
      outcome: 'leak_blocked',
      leakGuardBlocked: true,
      passed: false,
      firstHit: false,
      hiddenPassed: false,
      formatRetriesUsed: 0,
      semanticAttemptsUsed: 0,
      slotRotations: [],
      reason: initialLeakCheck.reason,
      attempts: [],
      elapsedMs: Date.now() - startedAt,
    };
  }

  const loadSources = sourceLoader ?? ((p, h, r) => defaultLoadSourceFiles(p, h, r));
  const sourceFilesMap = loadSources(problem, hidden, repoPath);
  const expandedSource = buildExpandedPreFixSource(
    problem,
    sourceFilesMap,
    Math.max(2_400, maxPromptBytes - 2_000),
  );
  const runVerifier = verifier ?? ((args) => verifyHarvestCandidateInTempRepo(args));

  const taskExcludeSlots = Array.isArray(excludeSlots)
    ? excludeSlots.filter(s => typeof s === 'string' && s.trim().length > 0)
    : [];
  const taskExcludeModels = [];
  const normalizedEscalateSlots = Array.isArray(escalateSlots)
    ? escalateSlots.filter(s => typeof s === 'string' && s.trim().length > 0).map(s => s.trim())
    : [];
  const attempts = [];
  const previousAttempts = [];
  const allSlotRotations = [];
  let useExpandedSource = true;
  let formatRetriesUsed = 0;
  let semanticAttemptsUsed = 0;
  let feedback = null;
  let finalOutcome = 'invalid_json';
  let finalReason = null;
  let passed = false;
  let hiddenPassed = false;
  let firstHit = false;
  let lastSlotId = null;
  let lastModel = null;
  let escalated = false;
  let paidDispatches = 0;

  const resolveAttemptRoute = (sem) => {
    const canEscalate = Boolean(
      escalateCostTier
      || escalateModel
      || escalateSlotId
      || escalateFallbackSlotId
      || normalizedEscalateSlots.length > 0,
    );
    if (sem === 1 || !canEscalate) {
      return {
        tier: maxCostTier,
        model: model || null,
        slotId: slotId || null,
        isEscalated: false,
        excludeSlots: [...taskExcludeSlots],
        excludeModels: [...taskExcludeModels],
      };
    }
    let targetSlot = null;
    if (normalizedEscalateSlots.length > 0) {
      targetSlot = normalizedEscalateSlots[Math.min(sem - 2, normalizedEscalateSlots.length - 1)];
    } else {
      targetSlot = sem >= 3 && escalateFallbackSlotId
        ? escalateFallbackSlotId
        : (escalateSlotId || escalateFallbackSlotId || null);
    }
    const tier = escalateCostTier || maxCostTier;
    const targetModel = normalizedEscalateSlots.length > 0
      ? (escalateModel || null)
      : (sem >= 3 && escalateFallbackSlotId && !escalateModel ? null : (escalateModel || null));
    const filteredExcludes = targetSlot
      ? taskExcludeSlots.filter(s => s !== targetSlot)
      : [...taskExcludeSlots];
    return {
      tier,
      model: targetModel,
      slotId: targetSlot,
      isEscalated: tier !== 'free_pool',
      excludeSlots: filteredExcludes,
      excludeModels: [],
    };
  };

  for (let sem = 1; sem <= maxSemanticAttempts; sem++) {
    semanticAttemptsUsed = sem;
    const route = resolveAttemptRoute(sem);
    if (route.isEscalated) escalated = true;

    let dispatched = null;
    let dispatchFailed = false;
    for (let preFallback = 0; preFallback < 2; preFallback++) {
      const promptRes = buildSafeRepairPrompt({
        problem,
        hidden,
        expandedSource: useExpandedSource ? expandedSource : null,
        previousAttempts,
        feedback,
        maxPromptBytes,
      });
      if (!promptRes.ok) {
        return {
          taskId,
          tier,
          crossCrate,
          outcome: 'leak_blocked',
          leakGuardBlocked: true,
          passed: false,
          firstHit: false,
          hiddenPassed: false,
          formatRetriesUsed,
          semanticAttemptsUsed,
          slotRotations: allSlotRotations,
          reason: promptRes.reason,
          attempts,
          elapsedMs: Date.now() - startedAt,
        };
      }
      const prompt = promptRes.prompt;

      try {
        if (route.tier !== 'free_pool') paidDispatches++;
        dispatched = await dispatchBlindAttempt({
          prompt,
          mcpUrl,
          auth,
          maxCostTier: route.tier,
          model: route.model,
          slotId: route.slotId,
          excludeSlots: route.excludeSlots,
          excludeModels: route.excludeModels,
          maxSlotRetries,
          workspaceKey: resolve(repoPath),
          title: `blind-harvest-${taskId}-s${sem}`,
          waitTimeoutMs,
          maxWaitMs,
          mcpCaller,
        });
        break;
      } catch (err) {
        const errMsg = err instanceof Error ? err.message : String(err);
        if (useExpandedSource && PRE_DISPATCH_FALLBACK_RE.test(errMsg)) {
          useExpandedSource = false;
          if (route.tier !== 'free_pool') paidDispatches--;
          continue;
        }
        if (err?.code === 'slot_unavailable') {
          if (Array.isArray(err.slotRotations)) allSlotRotations.push(...err.slotRotations);
          if (Array.isArray(err.excludedSlots)) {
            for (const s of err.excludedSlots) recordExcludedSlot(taskExcludeSlots, s);
          }
          finalOutcome = 'slot_unavailable';
          finalReason = err.message;
          attempts.push({
            semanticAttempt: sem,
            kind: 'semantic',
            outcome: 'slot_unavailable',
            error: err.message,
          });
          dispatchFailed = true;
          break;
        }
        finalOutcome = 'slot_unavailable';
        finalReason = errMsg;
        attempts.push({
          semanticAttempt: sem,
          kind: 'semantic',
          outcome: 'slot_unavailable',
          error: finalReason,
        });
        dispatchFailed = true;
        break;
      }
    }
    if (dispatchFailed || !dispatched) {
      break;
    }

    if (Array.isArray(dispatched.slotRotations) && dispatched.slotRotations.length > 0) {
      allSlotRotations.push(...dispatched.slotRotations);
    }
    if (Array.isArray(dispatched.excludedSlots)) {
      for (const s of dispatched.excludedSlots) recordExcludedSlot(taskExcludeSlots, s);
    }
    if (Array.isArray(dispatched.excludedModels)) {
      for (const m of dispatched.excludedModels) recordExcludedSlot(taskExcludeModels, m);
    }
    lastSlotId = dispatched.slotId ?? lastSlotId;
    lastModel = dispatched.model ?? lastModel;

    let patchRes = validateCandidatePatch(dispatched.rawText, problem, sourceFilesMap);

    // Bounded format self-repair retry (at most maxFormatRetries across the whole task).
    if (!patchRes.ok && patchRes.isFormatError && formatRetriesUsed < maxFormatRetries) {
      attempts.push({
        semanticAttempt: sem,
        kind: 'semantic',
        slotId: dispatched.slotId,
        model: dispatched.model,
        jobId: dispatched.jobId,
        outcome: patchRes.bucket,
        errorCode: patchRes.errorCode,
      });
      if (dispatched.slotId) {
        recordExcludedSlot(taskExcludeSlots, dispatched.slotId);
      } else if (dispatched.model) {
        recordExcludedSlot(taskExcludeModels, dispatched.model);
      }

      formatRetriesUsed++;
      const repairPromptRes = buildSafeRepairPrompt({
        problem,
        hidden,
        expandedSource: useExpandedSource ? expandedSource : null,
        previousAttempts: [],
        feedback: null,
        formatRepairError: patchRes.errorCode,
        maxPromptBytes,
      });
      if (!repairPromptRes.ok) {
        return {
          taskId,
          tier,
          crossCrate,
          outcome: 'leak_blocked',
          leakGuardBlocked: true,
          passed: false,
          firstHit: false,
          hiddenPassed: false,
          formatRetriesUsed,
          semanticAttemptsUsed,
          slotRotations: allSlotRotations,
          reason: repairPromptRes.reason,
          attempts,
          elapsedMs: Date.now() - startedAt,
        };
      }
      const repairPrompt = repairPromptRes.prompt;

      try {
        if (route.tier !== 'free_pool') paidDispatches++;
        const repairDispatched = await dispatchBlindAttempt({
          prompt: repairPrompt,
          mcpUrl,
          auth,
          maxCostTier: route.tier,
          model: route.model,
          slotId: null,
          excludeSlots: [...taskExcludeSlots],
          excludeModels: [...taskExcludeModels],
          maxSlotRetries,
          workspaceKey: resolve(repoPath),
          title: `blind-harvest-${taskId}-fmt${formatRetriesUsed}`,
          waitTimeoutMs,
          maxWaitMs,
          mcpCaller,
        });
        if (Array.isArray(repairDispatched.slotRotations) && repairDispatched.slotRotations.length > 0) {
          allSlotRotations.push(...repairDispatched.slotRotations);
        }
        if (Array.isArray(repairDispatched.excludedSlots)) {
          for (const s of repairDispatched.excludedSlots) recordExcludedSlot(taskExcludeSlots, s);
        }
        if (Array.isArray(repairDispatched.excludedModels)) {
          for (const m of repairDispatched.excludedModels) recordExcludedSlot(taskExcludeModels, m);
        }
        dispatched = repairDispatched;
        lastSlotId = repairDispatched.slotId ?? lastSlotId;
        lastModel = repairDispatched.model ?? lastModel;
        patchRes = validateCandidatePatch(repairDispatched.rawText, problem, sourceFilesMap);
      } catch (err) {
        if (Array.isArray(err?.slotRotations)) allSlotRotations.push(...err.slotRotations);
        finalOutcome = 'slot_unavailable';
        finalReason = err instanceof Error ? err.message : String(err);
        attempts.push({
          semanticAttempt: sem,
          kind: 'format_retry',
          outcome: 'slot_unavailable',
          error: finalReason,
        });
        break;
      }
    }

    if (!patchRes.ok) {
      finalOutcome = patchRes.bucket;
      finalReason = patchRes.detail;
      attempts.push({
        semanticAttempt: sem,
        kind: formatRetriesUsed > 0 && attempts.at(-1)?.semanticAttempt === sem ? 'format_retry' : 'semantic',
        slotId: dispatched.slotId,
        model: dispatched.model,
        jobId: dispatched.jobId,
        outcome: patchRes.bucket,
        errorCode: patchRes.errorCode,
      });
      if (dispatched.slotId) recordExcludedSlot(taskExcludeSlots, dispatched.slotId);
      feedback = {
        status: patchRes.bucket,
        detail: patchRes.isFormatError
          ? `previous reply failed JSON format check (${patchRes.errorCode}); return only raw JSON matching format`
          : `previous patch rejected (${patchRes.bucket}); ensure file is allowed and before matches uniquely`,
      };
      previousAttempts.push({
        attempt: sem,
        outcome: patchRes.bucket,
        edits: [],
        detail: patchRes.detail,
      });
      continue;
    }

    const ver = await runVerifier({
      task: taskMeta,
      problem,
      hidden,
      edits: patchRes.edits,
      patchedFiles: patchRes.patchedFiles,
      repoPath,
      timeoutMs,
    });

    if (!ver?.publicPassed) {
      finalOutcome = 'public_test_failed';
      finalReason = ver?.stage ?? 'public_test_failed';
      attempts.push({
        semanticAttempt: sem,
        kind: 'verify',
        slotId: dispatched.slotId,
        model: dispatched.model,
        jobId: dispatched.jobId,
        outcome: 'public_test_failed',
        verifyStage: ver?.stage ?? null,
      });
      if (dispatched.slotId) recordExcludedSlot(taskExcludeSlots, dispatched.slotId);
      const rawPubDetail = typeof ver?.detail === 'string' && ver.detail.trim().length > 0
        ? redactHiddenMarkersFromDiagnostic(extractPublicDiagnostic('', ver.detail, 900), hidden)
        : '';
      if (rawPubDetail) {
        const candidateFeedback = { status: 'public-failed', detail: rawPubDetail };
        const candidatePrompt = buildHarvestRepairPrompt(problem, { feedback: candidateFeedback });
        feedback = checkProblemLeakGuard(problem, hidden, candidatePrompt).ok
          ? candidateFeedback
          : sanitizeFeedback({ status: 'public-failed' });
      } else {
        feedback = sanitizeFeedback({ status: 'public-failed' });
      }
      previousAttempts.push({
        attempt: sem,
        outcome: 'public_test_failed',
        edits: patchRes.edits,
        detail: feedback.detail ?? null,
      });
      continue;
    }

    if (!ver?.hiddenPassed) {
      finalOutcome = 'hidden_test_failed';
      finalReason = ver?.stage ?? 'hidden_test_failed';
      attempts.push({
        semanticAttempt: sem,
        kind: 'verify',
        slotId: dispatched.slotId,
        model: dispatched.model,
        jobId: dispatched.jobId,
        outcome: 'hidden_test_failed',
        verifyStage: ver?.stage ?? null,
      });
      if (dispatched.slotId) recordExcludedSlot(taskExcludeSlots, dispatched.slotId);
      // Strictly withhold all hidden failure details from subsequent model attempts.
      feedback = sanitizeFeedback({ status: 'hidden-failed' });
      previousAttempts.push({
        attempt: sem,
        outcome: 'hidden_test_failed',
        edits: patchRes.edits,
        detail: null,
      });
      continue;
    }

    passed = true;
    hiddenPassed = true;
    firstHit = (sem === 1 && formatRetriesUsed === 0);
    finalOutcome = 'passed';
    finalReason = null;
    attempts.push({
      semanticAttempt: sem,
      kind: 'verify',
      slotId: dispatched.slotId,
      model: dispatched.model,
      jobId: dispatched.jobId,
      outcome: 'passed',
      verifyStage: ver?.stage ?? null,
    });
    break;
  }

  return {
    taskId,
    tier,
    crossCrate,
    outcome: finalOutcome,
    leakGuardBlocked: false,
    passed,
    firstHit,
    hiddenPassed,
    slotId: lastSlotId,
    model: lastModel,
    escalated,
    paidDispatches,
    formatRetriesUsed,
    semanticAttemptsUsed,
    slotRotations: allSlotRotations,
    reason: finalReason,
    attempts,
    elapsedMs: Date.now() - startedAt,
  };
}

export async function runBlindHarvestSuite({
  harvestDir,
  repoPath = '.',
  hiddenDir = null,
  mcpUrl = DEFAULT_MCP_URL,
  auth = undefined,
  maxCostTier = DEFAULT_MAX_COST_TIER,
  model = null,
  slotId = null,
  escalateCostTier = null,
  escalateModel = null,
  escalateSlotId = null,
  escalateFallbackSlotId = null,
  escalateSlots = [],
  maxTasks = null,
  concurrency = DEFAULT_CONCURRENCY,
  excludeSlots = [],
  maxFormatRetries = DEFAULT_MAX_FORMAT_RETRIES,
  maxSemanticAttempts = DEFAULT_MAX_SEMANTIC_ATTEMPTS,
  maxSlotRetries = DEFAULT_MAX_SLOT_RETRIES,
  maxPromptBytes = DEFAULT_MAX_PROMPT_BYTES,
  timeoutMs = DEFAULT_TIMEOUT_MS,
  waitTimeoutMs = DEFAULT_WAIT_TIMEOUT_MS,
  maxWaitMs = DEFAULT_MAX_WAIT_MS,
  dryRun = false,
  outFile = null,
  mcpCaller = callPoolMcp,
  sourceLoader = null,
  verifier = null,
}) {
  const startedAt = Date.now();
  const absHarvest = resolve(harvestDir);
  const absHidden = resolve(hiddenDir ?? join(absHarvest, 'hidden_tests'));
  const manifest = readJsonFile(join(absHarvest, 'manifest.json'));
  const allTasks = Array.isArray(manifest.tasks) ? manifest.tasks : [];
  const selectedTasks = Number.isInteger(maxTasks) && maxTasks > 0
    ? allTasks.slice(0, maxTasks)
    : allTasks;

  const parsedConc = Number.isFinite(Number(concurrency)) ? Math.trunc(Number(concurrency)) : DEFAULT_CONCURRENCY;
  const clampedConcurrency = Math.max(1, Math.min(8, parsedConc));

  const baseExcludeSlots = Array.isArray(excludeSlots)
    ? excludeSlots.filter(s => typeof s === 'string' && s.trim().length > 0).map(s => s.trim())
    : [];
  const slotFailureStreaks = new Map();
  const softExcludedSlots = new Set();

  const mergedExcludeSlots = () => (
    softExcludedSlots.size === 0
      ? [...baseExcludeSlots]
      : [...new Set([...baseExcludeSlots, ...softExcludedSlots])]
  );

  const isNoAvailableSlotResult = (res) => {
    if (res?.outcome !== 'slot_unavailable') return false;
    const text = String(res?.reason ?? '').toLowerCase();
    return text.includes('no available slot')
      || text.includes('no slot available')
      || text.includes('no eligible');
  };

  const recordTaskSlotHealth = (taskResult) => {
    if (Array.isArray(taskResult?.slotRotations)) {
      for (const rot of taskResult.slotRotations) {
        const slotId = typeof rot?.slotId === 'string' ? rot.slotId.trim() : '';
        if (!slotId || !SOFT_EXCLUDE_CODES.has(rot?.code)) continue;
        const nextStreak = (slotFailureStreaks.get(slotId) ?? 0) + 1;
        slotFailureStreaks.set(slotId, nextStreak);
        if (nextStreak >= SOFT_EXCLUDE_THRESHOLD) {
          softExcludedSlots.add(slotId);
        }
      }
    }
    if (Array.isArray(taskResult?.attempts)) {
      for (const att of taskResult.attempts) {
        const slotId = typeof att?.slotId === 'string' ? att.slotId.trim() : '';
        if (!slotId) continue;
        const isHealthy = att.kind === 'verify'
          || att.outcome === 'passed'
          || (att.outcome && att.outcome !== 'slot_unavailable' && att.errorCode !== 'empty_reply');
        if (isHealthy) {
          slotFailureStreaks.set(slotId, 0);
          softExcludedSlots.delete(slotId);
        }
      }
    }
  };

  const results = new Array(selectedTasks.length);
  let nextIdx = 0;

  const workerCount = Math.max(1, Math.min(clampedConcurrency, selectedTasks.length || 1));
  await Promise.all(Array.from({ length: selectedTasks.length === 0 ? 0 : workerCount }, async () => {
    while (true) {
      const idx = nextIdx++;
      if (idx >= selectedTasks.length) break;
      const meta = selectedTasks[idx];
      const problemPath = join(absHarvest, meta.problemPath ?? join('problems', meta.taskId, 'problem.json'));
      const hiddenPath = join(absHidden, `${meta.taskId}.json`);
      const problem = readJsonFile(problemPath);
      const hidden = existsSync(hiddenPath) ? readJsonFile(hiddenPath) : null;

      if (dryRun) {
        const leakCheck = checkProblemLeakGuard(problem, hidden);
        results[idx] = {
          taskId: meta.taskId,
          tier: problem.tier ?? meta.tier ?? 'single_file',
          crossCrate: Boolean(problem.crossCrate ?? meta.crossCrate ?? false),
          outcome: leakCheck.ok ? 'dry_run_ready' : 'leak_blocked',
          leakGuardBlocked: !leakCheck.ok,
          passed: false,
          firstHit: false,
          hiddenPassed: false,
          formatRetriesUsed: 0,
          semanticAttemptsUsed: 0,
          slotRotations: [],
          reason: leakCheck.ok ? null : leakCheck.reason,
          attempts: [],
          elapsedMs: 0,
        };
        continue;
      }

      const hadSoftExclusions = softExcludedSlots.size > 0;
      let taskResult = await runBlindHarvestTask({
        taskMeta: meta,
        problem,
        hidden,
        repoPath,
        mcpUrl,
        auth,
        maxCostTier,
        model,
        slotId,
        escalateCostTier,
        escalateModel,
        escalateSlotId,
        escalateFallbackSlotId,
        escalateSlots,
        excludeSlots: mergedExcludeSlots(),
        maxFormatRetries,
        maxSemanticAttempts,
        maxSlotRetries,
        maxPromptBytes,
        timeoutMs,
        waitTimeoutMs,
        maxWaitMs,
        mcpCaller,
        sourceLoader,
        verifier,
      });

      if (hadSoftExclusions && isNoAvailableSlotResult(taskResult)) {
        softExcludedSlots.clear();
        slotFailureStreaks.clear();
        taskResult = await runBlindHarvestTask({
          taskMeta: meta,
          problem,
          hidden,
          repoPath,
          mcpUrl,
          auth,
          maxCostTier,
          model,
          slotId,
          escalateCostTier,
          escalateModel,
          escalateSlotId,
          escalateFallbackSlotId,
          escalateSlots,
          excludeSlots: [...baseExcludeSlots],
          maxFormatRetries,
          maxSemanticAttempts,
          maxSlotRetries,
          maxPromptBytes,
          timeoutMs,
          waitTimeoutMs,
          maxWaitMs,
          mcpCaller,
          sourceLoader,
          verifier,
        });
      }

      recordTaskSlotHealth(taskResult);
      results[idx] = taskResult;
    }
  }));

  const counts = createEmptyCounts();
  let leakGuardBlocked = 0;
  let passed = 0;
  let firstHitCount = 0;
  let hiddenPassCount = 0;
  let singleTotal = 0;
  let singlePassed = 0;
  let multiTotal = 0;
  let multiPassed = 0;

  for (const r of results) {
    if (r.leakGuardBlocked || r.outcome === 'leak_blocked') {
      leakGuardBlocked++;
    } else if (Object.hasOwn(counts, r.outcome)) {
      counts[r.outcome]++;
    }
    if (r.passed) passed++;
    if (r.firstHit) firstHitCount++;
    if (r.hiddenPassed) hiddenPassCount++;

    if (r.tier === 'single_file') {
      singleTotal++;
      if (r.passed) singlePassed++;
    } else if (r.tier === 'multi_file') {
      multiTotal++;
      if (r.passed) multiPassed++;
    }
  }

  const totalTasks = results.length;
  const escalatedTasks = results.filter(r => r.escalated).length;
  const totalPaidDispatches = results.reduce((sum, r) => sum + (Number(r.paidDispatches) || 0), 0);
  const report = {
    schemaVersion: 1,
    mode: dryRun ? 'dry_run_blind_harvest' : 'blind_harvest_repair',
    harvestDir: absHarvest,
    mcpUrl,
    maxCostTier,
    escalationSummary: {
      initialCostTier: maxCostTier,
      initialModel: model ?? null,
      initialSlotId: slotId ?? null,
      escalateCostTier: escalateCostTier ?? null,
      escalateModel: escalateModel ?? null,
      escalateSlotId: escalateSlotId ?? null,
      escalateFallbackSlotId: escalateFallbackSlotId ?? null,
      escalateSlots: Array.isArray(escalateSlots) ? [...escalateSlots] : [],
      escalatedTasks,
      paidDispatches: totalPaidDispatches,
    },
    concurrency: clampedConcurrency,
    totalTasks,
    passed,
    passRate: roundRate(passed, totalTasks),
    firstHitRate: roundRate(firstHitCount, totalTasks),
    singleFilePassRate: roundRate(singlePassed, singleTotal),
    multiFilePassRate: roundRate(multiPassed, multiTotal),
    hiddenPassCount,
    leakGuardBlocked,
    counts,
    durationMs: Date.now() - startedAt,
    results,
  };

  if (outFile) {
    const absOut = resolve(outFile);
    mkdirSync(dirname(absOut), { recursive: true });
    writeFileSync(absOut, JSON.stringify(report, null, 2) + '\n', 'utf8');
  }

  return report;
}

export function parseCliArgs(argv) {
  const opts = {
    harvestDir: null,
    repoPath: '.',
    hiddenDir: null,
    mcpUrl: DEFAULT_MCP_URL,
    maxCostTier: DEFAULT_MAX_COST_TIER,
    model: null,
    slotId: null,
    escalateCostTier: null,
    escalateModel: null,
    escalateSlotId: null,
    escalateFallbackSlotId: null,
    escalateSlots: [],
    maxSemanticAttempts: DEFAULT_MAX_SEMANTIC_ATTEMPTS,
    maxPromptBytes: DEFAULT_MAX_PROMPT_BYTES,
    maxWaitMs: DEFAULT_MAX_WAIT_MS,
    maxTasks: null,
    concurrency: DEFAULT_CONCURRENCY,
    excludeSlots: [],
    outFile: null,
    dryRun: false,
    json: false,
  };

  const requireValue = (flag, i) => {
    const val = argv[i + 1];
    if (val === undefined || val.startsWith('--')) {
      throw new Error(`Missing value for ${flag}`);
    }
    return val;
  };

  const parsePositiveInt = (flag, raw) => {
    const n = Number(raw);
    if (!Number.isInteger(n) || n <= 0) {
      throw new Error(`Invalid positive integer for ${flag}: ${raw}`);
    }
    return n;
  };

  for (let i = 0; i < argv.length; i++) {
    const token = argv[i];
    switch (token) {
      case '--harvest-dir':
        opts.harvestDir = requireValue(token, i++);
        break;
      case '--repo':
        opts.repoPath = requireValue(token, i++);
        break;
      case '--hidden-dir':
        opts.hiddenDir = requireValue(token, i++);
        break;
      case '--mcp-url':
        opts.mcpUrl = requireValue(token, i++);
        break;
      case '--max-cost-tier':
        opts.maxCostTier = requireValue(token, i++);
        break;
      case '--model':
        opts.model = requireValue(token, i++);
        break;
      case '--slot-id':
        opts.slotId = requireValue(token, i++);
        break;
      case '--escalate-cost-tier':
        opts.escalateCostTier = requireValue(token, i++);
        break;
      case '--escalate-model':
        opts.escalateModel = requireValue(token, i++);
        break;
      case '--escalate-slot-id':
        opts.escalateSlotId = requireValue(token, i++);
        break;
      case '--escalate-fallback-slot-id':
        opts.escalateFallbackSlotId = requireValue(token, i++);
        break;
      case '--escalate-slots':
        opts.escalateSlots = requireValue(token, i++).split(',').map(s => s.trim()).filter(Boolean);
        break;
      case '--max-prompt-bytes':
        opts.maxPromptBytes = parsePositiveInt(token, requireValue(token, i++));
        break;
      case '--max-wait-ms':
        opts.maxWaitMs = parsePositiveInt(token, requireValue(token, i++));
        break;
      case '--max-semantic-attempts':
        opts.maxSemanticAttempts = parsePositiveInt(token, requireValue(token, i++));
        break;
      case '--max-tasks':
        opts.maxTasks = parsePositiveInt(token, requireValue(token, i++));
        break;
      case '--concurrency':
        opts.concurrency = parsePositiveInt(token, requireValue(token, i++));
        break;
      case '--exclude-slots':
        opts.excludeSlots = requireValue(token, i++).split(',').map(s => s.trim()).filter(Boolean);
        break;
      case '--out':
        opts.outFile = requireValue(token, i++);
        break;
      case '--dry-run':
        opts.dryRun = true;
        break;
      case '--json':
        opts.json = true;
        break;
      default:
        throw new Error(`Unknown argument: ${token}`);
    }
  }

  if (!opts.harvestDir) {
    throw new Error('Missing required --harvest-dir <path> argument');
  }
  return opts;
}

async function main(argv) {
  try {
    const opts = parseCliArgs(argv);
    const report = await runBlindHarvestSuite(opts);
    if (opts.json) {
      process.stdout.write(JSON.stringify(report, null, 2) + '\n');
    } else {
      process.stdout.write(
        `blind-harvest total=${report.totalTasks} passed=${report.passed} `
        + `passRate=${report.passRate} firstHitRate=${report.firstHitRate} `
        + `single=${report.singleFilePassRate} multi=${report.multiFilePassRate} `
        + `leakBlocked=${report.leakGuardBlocked} counts=${JSON.stringify(report.counts)}\n`,
      );
    }
  } catch (err) {
    process.stderr.write(`${err instanceof Error ? err.message : String(err)}\n`);
    process.exitCode = 1;
  }
}

if (import.meta.main) {
  await main(process.argv.slice(2));
}
