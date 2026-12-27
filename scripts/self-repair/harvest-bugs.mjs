import { createHash } from 'node:crypto';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, realpathSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join, relative, resolve, sep } from 'node:path';
import { assertNoHiddenLeak } from './trial.mjs';

const DEFAULT_MAX_TASKS = 25;
const TARGET_MIN_TASKS = 20;
const DEFAULT_CONTEXT_LINES = 25;
const DEFAULT_MAX_SLICE_LINES = 240;
const DEFAULT_MAX_TOTAL_SOURCE_BYTES = 9_500;
const MAX_PROBLEM_JSON_BYTES = 15_500;
const TRUNCATE_MARKER = '\n// ... [truncated to fit budget]';
const MIN_FINGERPRINT_LINE_CHARS = 20;
const MIN_TEST_NAME_CHARS = 6;
const DEFAULT_MAX_ATTEMPTS = 2;
const DEFAULT_TIMEOUT_MS = 240_000;
const DEFAULT_INITIAL_BUDGET = 100;
const DEFAULT_RESERVE_PER_ATTEMPT = 30;
const DEFAULT_COST_PER_ATTEMPT = 30;

export const BLACKLIST_BASENAMES = Object.freeze([
  'file_budget.rs',
  'test_guard.rs',
  'kani_proofs.rs',
  'protocol_model_check.rs',
  'check_code_health.py',
  'file_budget.json',
  'module_manifest.json',
  'select.mjs',
  'trial.mjs',
]);

const BLACKLIST_SET = new Set(BLACKLIST_BASENAMES.map(name => name.toLowerCase()));

const FIX_SUBJECT_RE = /^fix(?:\(([^)]*)\))?:\s*(.+)$/i;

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

const HIDDEN_PATH_MARKERS = Object.freeze([
  'hidden_test',
  'hidden_eval',
  'referencesolution',
  'reference_solution',
]);

function sha256Hex(text) {
  return createHash('sha256').update(text).digest('hex');
}

function normalizeRelPath(rawPath) {
  let s = String(rawPath ?? '').trim().replaceAll('\\', '/');
  while (s.startsWith('./')) s = s.slice(2);
  return s;
}

export function isBlacklistedPath(relPath) {
  const norm = normalizeRelPath(relPath).toLowerCase();
  if (!norm) return false;
  const base = basename(norm);
  if (BLACKLIST_SET.has(base)) return true;
  if (norm.startsWith('verification/') && norm.endsWith('.lean')) return true;
  return false;
}

export function isTestPath(relPath) {
  const norm = normalizeRelPath(relPath).toLowerCase();
  if (!norm) return false;
  if (norm.includes('/tests/') || norm.startsWith('tests/')) return true;
  if (norm.endsWith('_test.rs') || norm.endsWith('_tests.rs')) return true;
  if (norm.endsWith('.test.mjs') || norm.endsWith('.test.js')) return true;
  return false;
}

export function isSourcePath(relPath) {
  const norm = normalizeRelPath(relPath);
  if (!norm || isTestPath(norm) || isBlacklistedPath(norm)) return false;
  const lower = norm.toLowerCase();
  if (lower.startsWith('crates/') && lower.includes('/src/') && lower.endsWith('.rs')) {
    return true;
  }
  if (lower.startsWith('scripts/') && (lower.endsWith('.mjs') || lower.endsWith('.js'))) {
    return true;
  }
  return false;
}

function extractCrateName(relPath) {
  const norm = normalizeRelPath(relPath);
  const match = norm.match(/^crates\/([^/]+)\//);
  return match ? match[1] : null;
}

export function deriveTaskId(commitSha, allowFiles, tier) {
  const prefix = tier === 'single_file' ? 'hist-single' : 'hist-multi';
  const sorted = [...allowFiles].map(normalizeRelPath).sort();
  const digest = sha256Hex(`harvest-v1:${commitSha}:${sorted.join(',')}`).slice(0, 12);
  return `${prefix}-${digest}`;
}

function runGit(repoPath, args, { allowFail = false, maxBuffer = 32 << 20 } = {}) {
  const res = spawnSync('git', args, {
    cwd: repoPath,
    encoding: 'utf8',
    timeout: 60_000,
    maxBuffer,
  });
  if (res.status !== 0) {
    if (allowFail) return null;
    const detail = (res.stderr || res.error?.message || `exit ${res.status}`).trim();
    throw new Error(`git ${args.join(' ')} failed: ${detail}`);
  }
  return res.stdout ?? '';
}

function isShallowRepo(repoPath) {
  const out = runGit(repoPath, ['rev-parse', '--is-shallow-repository'], { allowFail: true });
  return out?.trim() === 'true';
}

function parseUnifiedHunks(diffText) {
  const hunks = [];
  const lines = String(diffText ?? '').replaceAll('\r\n', '\n').split('\n');
  let current = null;
  for (const line of lines) {
    const match = line.match(/^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@/);
    if (match) {
      if (current) hunks.push(current);
      current = {
        oldStart: Number(match[1]),
        oldCount: match[2] === undefined ? 1 : Number(match[2]),
        newStart: Number(match[3]),
        newCount: match[4] === undefined ? 1 : Number(match[4]),
        lines: [],
      };
      continue;
    }
    if (current) {
      current.lines.push(line);
    }
  }
  if (current) hunks.push(current);
  return hunks;
}

function findCfgTestLine(lines) {
  for (let i = 0; i < lines.length; i++) {
    if (/^\s*#\[cfg\(test\)\]/.test(lines[i])) return i + 1;
  }
  return null;
}

function extractAddedInlineTestContent(diffText, isJsFile) {
  const hunks = parseUnifiedHunks(diffText);
  const blocks = [];
  for (const hunk of hunks) {
    const added = hunk.lines
      .filter(l => l.startsWith('+') && !l.startsWith('+++'))
      .map(l => l.slice(1));
    if (added.length === 0) continue;
    const joined = added.join('\n');
    const looksLikeTest = isJsFile
      ? /\b(?:test|it|describe)\s*\(/.test(joined)
      : /#\[(?:tokio::)?test\]|\bassert(?:_eq|_ne)?!/.test(joined);
    if (looksLikeTest) {
      blocks.push(joined);
    }
  }
  return blocks.join('\n\n');
}

function extractPreFixSlice(parentContent, unifiedDiff, {
  contextLines = DEFAULT_CONTEXT_LINES,
  maxSliceLines = DEFAULT_MAX_SLICE_LINES,
  isRust = true,
} = {}) {
  const normalized = String(parentContent ?? '').replaceAll('\r\n', '\n');
  const allLines = normalized.split('\n');
  const cfgTestLine = isRust ? findCfgTestLine(allLines) : null;
  const hunks = parseUnifiedHunks(unifiedDiff);

  let targetHunks = hunks;
  if (cfgTestLine !== null) {
    const prodHunks = hunks.filter(h => h.oldStart < cfgTestLine);
    if (prodHunks.length > 0) {
      targetHunks = prodHunks;
    }
  }

  const maxLine = cfgTestLine !== null && targetHunks.every(h => h.oldStart < cfgTestLine)
    ? Math.max(1, cfgTestLine - 1)
    : allLines.length;

  const ranges = [];
  for (const h of targetHunks) {
    const baseStart = Math.max(1, h.oldStart);
    const baseEnd = Math.max(baseStart, h.oldStart + Math.max(0, h.oldCount - 1));
    ranges.push([
      Math.max(1, baseStart - contextLines),
      Math.min(maxLine, baseEnd + contextLines),
    ]);
  }

  if (ranges.length === 0) {
    const capEnd = Math.min(maxLine, maxSliceLines);
    return allLines.slice(0, capEnd).join('\n').trimEnd();
  }

  ranges.sort((a, b) => a[0] - b[0]);
  const merged = [ranges[0]];
  for (let i = 1; i < ranges.length; i++) {
    const prev = merged[merged.length - 1];
    const cur = ranges[i];
    if (cur[0] <= prev[1] + 2) {
      prev[1] = Math.max(prev[1], cur[1]);
    } else {
      merged.push(cur);
    }
  }

  const chunks = [];
  let remaining = maxSliceLines;
  for (const [start, end] of merged) {
    if (remaining <= 0) break;
    const takeEnd = Math.min(end, start + remaining - 1);
    const body = allLines.slice(start - 1, takeEnd).join('\n');
    chunks.push(body);
    remaining -= (takeEnd - start + 1);
  }
  return chunks.join('\n// ...\n').trimEnd();
}

export function extractHiddenTestNames(testContent) {
  const names = new Set();
  const lines = String(testContent ?? '').replaceAll('\r\n', '\n').split('\n');
  for (let i = 0; i < lines.length; i++) {
    if (/^\s*#\[(?:tokio::)?test(?:\([^)]*\))?\]/.test(lines[i])) {
      for (let j = i + 1; j <= Math.min(lines.length - 1, i + 4); j++) {
        const fnMatch = lines[j].match(/\b(?:async\s+)?fn\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(/);
        if (fnMatch) {
          if (fnMatch[1].length >= MIN_TEST_NAME_CHARS) {
            names.add(fnMatch[1]);
          }
          break;
        }
      }
    }
    const jsMatch = lines[i].match(/\b(?:test|it)\s*\(\s*['"`]([^'"`]+)['"`]/);
    if (jsMatch) {
      const name = jsMatch[1].trim();
      if (name.length >= MIN_TEST_NAME_CHARS) {
        names.add(name);
      }
    }
  }
  return [...names].sort();
}

export function extractDistinctiveAddedLines(diffText, visibleSourceText) {
  const visibleLines = new Set(
    String(visibleSourceText ?? '')
      .replaceAll('\r\n', '\n')
      .split('\n')
      .map(l => l.trim())
      .filter(Boolean),
  );
  const visibleText = String(visibleSourceText ?? '');
  const distinctive = new Set();

  for (const line of String(diffText ?? '').replaceAll('\r\n', '\n').split('\n')) {
    if (!line.startsWith('+') || line.startsWith('+++')) continue;
    const trimmed = line.slice(1).trim();
    if (trimmed.length < MIN_FINGERPRINT_LINE_CHARS) continue;
    if (trimmed.startsWith('//') || trimmed.startsWith('/*') || trimmed.startsWith('*')) continue;
    if (visibleLines.has(trimmed)) continue;
    if (visibleText.includes(trimmed)) continue;
    distinctive.add(trimmed);
  }
  return [...distinctive].sort();
}

function escapeRegex(s) {
  return s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function sanitizeSymptomText(rawSubject, allowFiles, crates, hiddenTestNames, forbiddenShas, distinctiveLines) {
  const match = String(rawSubject ?? '').trim().match(FIX_SUBJECT_RE);
  const scope = match?.[1]?.trim() || (crates.length > 0 ? crates.join(', ') : 'module');
  let body = (match?.[2] ?? String(rawSubject ?? '')).trim();

  // Remove any commit SHA-like hex tokens (7..40 hex chars).
  body = body.replace(/\b[0-9a-f]{7,40}\b/gi, '[ref]');
  for (const sha of forbiddenShas) {
    if (!sha) continue;
    const short7 = sha.slice(0, 7);
    if (short7.length >= 7) {
      body = body.replace(new RegExp(escapeRegex(short7) + '[0-9a-f]*', 'gi'), '[ref]');
    }
  }

  // Strip leaked hidden test function names if referenced in subject.
  for (const name of hiddenTestNames) {
    if (name.length >= MIN_TEST_NAME_CHARS) {
      body = body.replace(new RegExp(escapeRegex(name), 'g'), 'regression check');
    }
  }

  // Strip secret-like patterns.
  for (const pat of SECRET_PATTERNS) {
    body = body.replace(new RegExp(pat.regex.source, pat.regex.flags + (pat.regex.flags.includes('g') ? '' : 'g')), '[redacted]');
  }

  // Remove any distinctive post-fix line accidentally embedded verbatim.
  for (const line of distinctiveLines) {
    if (line.length >= MIN_FINGERPRINT_LINE_CHARS && body.includes(line)) {
      body = body.replaceAll(line, '[redacted]');
    }
  }

  body = body.replace(/\s+/g, ' ').trim();
  if (!body) body = 'behavior mismatch in target module';

  const fileList = allowFiles.join(', ');
  return `Defect in ${scope} (${fileList}): reported issue involves "${body}". Diagnose and repair the pre-fix code so behavior matches the contract.`;
}

function isPathInside(candidate, baseDir) {
  const normBase = process.platform === 'win32' ? baseDir.toLowerCase() : baseDir;
  const normCand = process.platform === 'win32' ? candidate.toLowerCase() : candidate;
  const rel = relative(normBase, normCand);
  if (rel === '') return true;
  if (rel.startsWith('..') || rel.startsWith(sep)) return false;
  if (process.platform === 'win32' && /^[a-z]:/i.test(rel)) return false;
  return resolve(normBase, rel) === normCand;
}

function realOrResolved(targetPath) {
  const abs = resolve(targetPath);
  if (existsSync(abs)) {
    try {
      return realpathSync(abs);
    } catch {
      return abs;
    }
  }
  const parent = resolve(abs, '..');
  if (parent !== abs && existsSync(parent)) {
    try {
      return join(realpathSync(parent), basename(abs));
    } catch {
      return abs;
    }
  }
  return abs;
}

export function assertPrivateHiddenDir(hiddenDir, repoPath = '.') {
  const resolvedHidden = realOrResolved(hiddenDir);
  const resolvedLocalRuns = realOrResolved(join(resolve(repoPath), '.local', 'runs'));
  const resolvedTmp = realOrResolved(tmpdir());
  const inLocalRuns = isPathInside(resolvedHidden, resolvedLocalRuns);
  const inTmp = isPathInside(resolvedHidden, resolvedTmp);
  if (!inLocalRuns && !inTmp) {
    throw new Error(
      `refusing to write hidden_tests outside private .local/runs or tmpdir: ${hiddenDir}`,
    );
  }
  return resolvedHidden;
}

export function assertNoLeakage(problemObj, hiddenBundle) {
  const serialized = JSON.stringify(problemObj);
  const serializedLower = serialized.toLowerCase();

  // Reuse trial.mjs leakage gate for baseline SHA + hiddenRun/hiddenTest markers.
  try {
    assertNoHiddenLeak(problemObj, {
      baseline: hiddenBundle.parentSha || '',
      leakMarkers: [],
    });
  } catch (err) {
    throw new Error(`leak-rejected:trial_guard:${err.message}`);
  }

  // 1. Commit SHA check (full and 7+ char prefixes for both commitSha and parentSha).
  for (const rawSha of [hiddenBundle.commitSha, hiddenBundle.parentSha]) {
    const sha = String(rawSha ?? '').trim().toLowerCase();
    if (sha.length < 7) continue;
    const short7 = sha.slice(0, 7);
    const short8 = sha.slice(0, 8);
    if (
      serializedLower.includes(sha)
      || serializedLower.includes(short8)
      || serializedLower.includes(short7)
    ) {
      throw new Error(`leak-rejected:commit_sha:${short8}`);
    }
  }

  // 2. Hidden test file paths and generic hidden/reference path markers.
  for (const testPath of hiddenBundle.testFiles ?? []) {
    const norm = normalizeRelPath(testPath).toLowerCase();
    if (norm && serializedLower.includes(norm)) {
      throw new Error(`leak-rejected:hidden_test_path:${norm}`);
    }
  }
  for (const marker of HIDDEN_PATH_MARKERS) {
    if (serializedLower.includes(marker)) {
      throw new Error(`leak-rejected:hidden_path_marker:${marker}`);
    }
  }

  // 3. Hidden test function names.
  for (const testName of hiddenBundle.hiddenTestNames ?? []) {
    if (testName && testName.length >= MIN_TEST_NAME_CHARS && serialized.includes(testName)) {
      throw new Error(`leak-rejected:hidden_test_name:${testName}`);
    }
  }

  // 4. Distinctive post-fix added lines (reference solution fingerprints).
  const refLines = hiddenBundle.referenceAddedLines ?? hiddenBundle.leakMarkers ?? [];
  for (const line of refLines) {
    if (typeof line === 'string' && line.length >= MIN_FINGERPRINT_LINE_CHARS && serialized.includes(line)) {
      const digest = sha256Hex(line).slice(0, 12);
      throw new Error(`leak-rejected:reference_solution_fingerprint:${digest}`);
    }
  }

  // 5. Sensitive credential patterns.
  for (const pat of SECRET_PATTERNS) {
    if (pat.regex.test(serialized)) {
      throw new Error(`leak-rejected:secret_credential:${pat.name}`);
    }
  }

  return true;
}

export function scanFixCommits(repoPath = '.', { rev = 'HEAD' } = {}) {
  const raw = runGit(repoPath, [
    'log',
    rev,
    '--no-merges',
    '--format=COMMIT\x1f%H\x1f%P\x1f%ct\x1f%s',
    '--name-status',
  ]);

  const commits = [];
  let current = null;
  for (const line of raw.replaceAll('\r\n', '\n').split('\n')) {
    if (line.startsWith('COMMIT\x1f')) {
      if (current) commits.push(current);
      const parts = line.split('\x1f');
      const parents = (parts[2] ?? '').trim().split(/\s+/).filter(Boolean);
      current = {
        sha: (parts[1] ?? '').trim(),
        parentSha: parents[0] ?? null,
        commitTimestampSec: Number(parts[3] ?? 0) || 0,
        subject: (parts[4] ?? '').trim(),
        files: [],
      };
      continue;
    }
    if (!current || !line.trim()) continue;
    const cols = line.split('\t');
    const status = (cols[0] ?? '').trim();
    const filePath = normalizeRelPath(cols[cols.length - 1] ?? '');
    if (status && filePath) {
      current.files.push({ status, path: filePath });
    }
  }
  if (current) commits.push(current);

  const skipped = {
    nonFix: 0,
    noParent: 0,
    blacklisted: 0,
    noModifiedSource: 0,
    noTests: 0,
  };
  const candidates = [];

  for (const c of commits) {
    if (!FIX_SUBJECT_RE.test(c.subject)) {
      skipped.nonFix++;
      continue;
    }
    if (!c.parentSha) {
      skipped.noParent++;
      continue;
    }
    if (c.files.some(f => isBlacklistedPath(f.path))) {
      skipped.blacklisted++;
      continue;
    }

    const modifiedSources = [...new Set(
      c.files
        .filter(f => f.status.startsWith('M') && isSourcePath(f.path))
        .map(f => f.path),
    )].sort();
    const testFiles = [...new Set(
      c.files
        .filter(f => isTestPath(f.path) && !f.status.startsWith('D'))
        .map(f => f.path),
    )].sort();

    if (modifiedSources.length === 0) {
      skipped.noModifiedSource++;
      continue;
    }

    let hasInlineTests = false;
    if (testFiles.length === 0) {
      const inlineDiff = runGit(
        repoPath,
        ['diff', '-U0', c.parentSha, c.sha, '--', ...modifiedSources],
        { allowFail: true },
      ) ?? '';
      hasInlineTests = /(?:^\+.*#\[(?:tokio::)?test\]|^\+.*\b(?:test|it)\s*\()/m.test(inlineDiff);
    }

    if (testFiles.length === 0 && !hasInlineTests) {
      skipped.noTests++;
      continue;
    }

    const crates = [...new Set(modifiedSources.map(extractCrateName).filter(Boolean))].sort();
    const tier = modifiedSources.length === 1 ? 'single_file' : 'multi_file';
    candidates.push({
      sha: c.sha,
      parentSha: c.parentSha,
      commitTimestampSec: c.commitTimestampSec,
      subject: c.subject,
      allowFiles: modifiedSources,
      testFiles,
      hasInlineTests,
      crates,
      tier,
      crossCrate: crates.length > 1,
    });
  }

  return {
    totalScanned: commits.length,
    candidates,
    skipped,
  };
}

function truncateUtf8Bytes(text, maxBytes) {
  if (Buffer.byteLength(text, 'utf8') <= maxBytes) return text;
  const markerBytes = Buffer.byteLength(TRUNCATE_MARKER, 'utf8');
  const limit = Math.max(0, maxBytes - markerBytes);
  if (limit === 0) return text.slice(0, 0);
  const lines = text.split('\n');
  const kept = [];
  let used = 0;
  for (const line of lines) {
    const cost = Buffer.byteLength(line, 'utf8') + (kept.length > 0 ? 1 : 0);
    if (used + cost > limit) break;
    kept.push(line);
    used += cost;
  }
  if (kept.length === 0) {
    const buf = Buffer.from(text, 'utf8').subarray(0, limit);
    return buf.toString('utf8').replace(/\uFFFD+$/g, '') + TRUNCATE_MARKER;
  }
  return kept.join('\n') + TRUNCATE_MARKER;
}

function capSourcesToByteBudget(allowFiles, sourcesMap, maxTotalBytes = DEFAULT_MAX_TOTAL_SOURCE_BYTES) {
  const capped = { ...sourcesMap };
  const formatVisible = map => (allowFiles.length === 1
    ? map[allowFiles[0]]
    : allowFiles.map(f => `// === FILE: ${f} ===\n${map[f]}`).join('\n\n'));

  let visible = formatVisible(capped);
  if (Buffer.byteLength(visible, 'utf8') <= maxTotalBytes) {
    return { sourcesMap: capped, visibleSource: visible };
  }

  const overhead = allowFiles.length === 1
    ? 0
    : Buffer.byteLength(
      allowFiles.map(f => `// === FILE: ${f} ===\n`).join('\n\n'),
      'utf8',
    );
  const perFileBudget = Math.max(
    160,
    Math.floor((Math.max(256, maxTotalBytes - overhead)) / Math.max(1, allowFiles.length)),
  );
  for (const f of allowFiles) {
    capped[f] = truncateUtf8Bytes(capped[f], perFileBudget);
  }
  visible = formatVisible(capped);
  if (Buffer.byteLength(visible, 'utf8') > maxTotalBytes) {
    visible = truncateUtf8Bytes(visible, maxTotalBytes);
  }
  return { sourcesMap: capped, visibleSource: visible };
}

function buildTaskFromCommit(repoPath, commit, options = {}) {
  const contextLines = options.contextLines ?? DEFAULT_CONTEXT_LINES;
  const maxSliceLines = options.maxSliceLines ?? DEFAULT_MAX_SLICE_LINES;
  const maxTotalSourceBytes = options.maxTotalSourceBytes ?? DEFAULT_MAX_TOTAL_SOURCE_BYTES;
  const allowFiles = commit.allowFiles;
  const taskId = deriveTaskId(commit.sha, allowFiles, commit.tier);

  const sourcesMap = {};
  const sourceDiffs = [];
  const inlineTestSnippets = [];

  for (const file of allowFiles) {
    const parentContent = runGit(repoPath, ['show', `${commit.parentSha}:${file}`], { allowFail: true });
    if (parentContent === null) {
      throw new Error(`missing parent file ${file}`);
    }
    const diff = runGit(repoPath, ['diff', '-U3', commit.parentSha, commit.sha, '--', file], { allowFail: true }) ?? '';
    sourceDiffs.push(diff);
    const isRust = file.endsWith('.rs');
    const slice = extractPreFixSlice(parentContent, diff, { contextLines, maxSliceLines, isRust });
    if (!slice.trim()) {
      throw new Error(`empty pre-fix slice for ${file}`);
    }
    sourcesMap[file] = slice;

    const inlineSnippet = extractAddedInlineTestContent(diff, !isRust);
    if (inlineSnippet) {
      inlineTestSnippets.push({ file, content: inlineSnippet });
    }
  }

  const combinedSourceDiff = sourceDiffs.join('\n');
  const { sourcesMap: budgetedSourcesMap, visibleSource } = capSourcesToByteBudget(
    allowFiles,
    sourcesMap,
    maxTotalSourceBytes,
  );

  const hiddenTests = {};
  for (const tf of commit.testFiles) {
    const content = runGit(repoPath, ['show', `${commit.sha}:${tf}`], { allowFail: true });
    if (content !== null) {
      hiddenTests[tf] = content.replaceAll('\r\n', '\n');
    }
  }
  for (const snp of inlineTestSnippets) {
    hiddenTests[`inline:${snp.file}`] = snp.content;
  }

  const allHiddenTestText = Object.values(hiddenTests).join('\n\n');
  const hiddenTestNames = extractHiddenTestNames(allHiddenTestText);
  const referenceAddedLines = extractDistinctiveAddedLines(combinedSourceDiff, visibleSource);
  const forbiddenShas = [commit.sha, commit.parentSha];

  const symptom = sanitizeSymptomText(
    commit.subject,
    allowFiles,
    commit.crates,
    hiddenTestNames,
    forbiddenShas,
    referenceAddedLines,
  );

  const formatEdits = {};
  for (const f of allowFiles) {
    formatEdits[f] = { before: '<exact substring>', after: '<replacement>' };
  }

  const problemObj = {
    taskId,
    tier: commit.tier,
    crossCrate: commit.crossCrate,
    crates: commit.crates,
    symptom,
    allowFiles,
    maxAttempts: DEFAULT_MAX_ATTEMPTS,
    logicalBudget: {
      initial: DEFAULT_INITIAL_BUDGET,
      reservePerAttempt: DEFAULT_RESERVE_PER_ATTEMPT,
      costPerAttempt: DEFAULT_COST_PER_ATTEMPT,
    },
    timeoutMs: DEFAULT_TIMEOUT_MS,
    instruction: allowFiles.length === 1
      ? 'No tools, files or delegation. Return only a JSON object. Replace one unique literal substring of the provided excerpt. No Markdown or explanation.'
      : 'No tools, files or delegation. Return only a JSON object. Provide exact literal substring replacements for the affected files. No Markdown or explanation.',
    format: { edits: formatEdits },
    source: visibleSource,
    ...(allowFiles.length > 1 ? { sources: budgetedSourcesMap } : {}),
  };

  // Guarantee serialized problem.json always stays safely below :4771's 16,384-byte limit.
  let curBytes = maxTotalSourceBytes;
  while (Buffer.byteLength(JSON.stringify(problemObj), 'utf8') > MAX_PROBLEM_JSON_BYTES && curBytes > 256) {
    const excess = Buffer.byteLength(JSON.stringify(problemObj), 'utf8') - MAX_PROBLEM_JSON_BYTES;
    curBytes = Math.max(256, curBytes - Math.max(excess + 256, Math.floor(curBytes * 0.25)));
    const recapped = capSourcesToByteBudget(allowFiles, sourcesMap, curBytes);
    problemObj.source = recapped.visibleSource;
    if (allowFiles.length > 1) {
      problemObj.sources = recapped.sourcesMap;
    }
  }

  const leakMarkers = [
    ...hiddenTestNames,
    ...referenceAddedLines,
    commit.sha,
    commit.sha.slice(0, 8),
    commit.parentSha,
    commit.parentSha.slice(0, 8),
  ];

  const hiddenBundle = {
    schemaVersion: 1,
    taskId,
    commitSha: commit.sha,
    parentSha: commit.parentSha,
    commitTimestampMs: commit.commitTimestampSec * 1000,
    tier: commit.tier,
    crossCrate: commit.crossCrate,
    crates: commit.crates,
    allowFiles,
    testFiles: commit.testFiles,
    hiddenTestNames,
    hiddenTests,
    referenceAddedLines,
    referenceDiffSha256: sha256Hex(combinedSourceDiff),
    leakMarkers,
  };

  // Fail-closed anti-leakage gate BEFORE returning or writing problem.json.
  assertNoLeakage(problemObj, hiddenBundle);

  return {
    taskId,
    problem: problemObj,
    hidden: hiddenBundle,
    problemSha256: sha256Hex(JSON.stringify(problemObj)),
  };
}

function stratifySelect(tasks, maxTasks) {
  const singles = tasks.filter(t => t.problem.tier === 'single_file');
  const multis = tasks.filter(t => t.problem.tier === 'multi_file');
  const selected = [];
  let si = 0;
  let mi = 0;
  while (selected.length < maxTasks && (si < singles.length || mi < multis.length)) {
    if (si < singles.length) {
      selected.push(singles[si++]);
    }
    if (selected.length < maxTasks && mi < multis.length) {
      selected.push(multis[mi++]);
    }
  }
  return selected;
}

export function harvestBugs({
  repoPath = '.',
  rev = 'HEAD',
  maxTasks = DEFAULT_MAX_TASKS,
  outDir = null,
  hiddenDir = null,
  dryRun = false,
  contextLines = DEFAULT_CONTEXT_LINES,
  maxSliceLines = DEFAULT_MAX_SLICE_LINES,
} = {}) {
  const absRepo = resolve(repoPath);
  const shallow = isShallowRepo(absRepo);
  const scan = scanFixCommits(absRepo, { rev });

  const skipped = {
    ...scan.skipped,
    leakRejected: 0,
    extractionFailed: 0,
  };
  const rejectedDetails = [];
  const validTasks = [];

  for (const commit of scan.candidates) {
    try {
      const built = buildTaskFromCommit(absRepo, commit, { contextLines, maxSliceLines });
      validTasks.push(built);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      if (msg.startsWith('leak-rejected:')) {
        skipped.leakRejected++;
        rejectedDetails.push({ tier: commit.tier, reason: msg });
      } else {
        skipped.extractionFailed++;
        rejectedDetails.push({ tier: commit.tier, reason: msg });
      }
    }
  }

  const selected = stratifySelect(validTasks, maxTasks);
  const stratification = {
    singleFile: selected.filter(t => t.problem.tier === 'single_file').length,
    multiFile: selected.filter(t => t.problem.tier === 'multi_file').length,
    crossCrate: selected.filter(t => t.problem.crossCrate).length,
  };

  const manifestTasks = selected.map(t => ({
    taskId: t.taskId,
    tier: t.problem.tier,
    crossCrate: t.problem.crossCrate,
    crates: t.problem.crates,
    allowFiles: t.problem.allowFiles,
    maxAttempts: t.problem.maxAttempts,
    problemSha256: t.problemSha256,
    problemPath: `problems/${t.taskId}/problem.json`,
  }));

  const manifest = {
    schemaVersion: 1,
    generator: 'harvest-bugs.mjs',
    dryRun,
    isShallowRepo: shallow,
    targetMinTasks: TARGET_MIN_TASKS,
    totalScannedCommits: scan.totalScanned,
    totalCandidates: scan.candidates.length,
    totalValidAfterLeakGate: validTasks.length,
    totalHarvested: selected.length,
    targetMet: selected.length >= TARGET_MIN_TASKS,
    gapToTarget: Math.max(0, TARGET_MIN_TASKS - selected.length),
    stratification,
    skipped,
    tasks: manifestTasks,
  };

  if (!dryRun) {
    if (!outDir) {
      throw new Error('--out-dir is required unless --dry-run is set');
    }
    const absOut = resolve(outDir);
    const absHidden = resolve(hiddenDir ?? join(absOut, 'hidden_tests'));
    // Enforce fail-closed private storage BEFORE writing any file.
    assertPrivateHiddenDir(absHidden, absRepo);

    mkdirSync(join(absOut, 'problems'), { recursive: true });
    mkdirSync(absHidden, { recursive: true });

    for (const task of selected) {
      const taskProblemDir = join(absOut, 'problems', task.taskId);
      mkdirSync(taskProblemDir, { recursive: true });
      writeFileSync(
        join(taskProblemDir, 'problem.json'),
        JSON.stringify(task.problem, null, 2) + '\n',
        'utf8',
      );
      writeFileSync(
        join(absHidden, `${task.taskId}.json`),
        JSON.stringify(task.hidden, null, 2) + '\n',
        'utf8',
      );
    }

    writeFileSync(
      join(absOut, 'manifest.json'),
      JSON.stringify(manifest, null, 2) + '\n',
      'utf8',
    );
  }

  return {
    manifest,
    tasks: selected,
    rejectedDetails,
  };
}

export function parseCliArgs(argv) {
  const opts = {
    repoPath: '.',
    rev: 'HEAD',
    maxTasks: DEFAULT_MAX_TASKS,
    outDir: null,
    hiddenDir: null,
    dryRun: false,
    json: false,
  };

  const requireValue = (flag, idx) => {
    const val = argv[idx + 1];
    if (val === undefined || val.startsWith('--')) {
      throw new Error(`Missing value for ${flag}`);
    }
    return val;
  };

  for (let i = 0; i < argv.length; i++) {
    const token = argv[i];
    switch (token) {
      case '--repo':
        opts.repoPath = requireValue(token, i++);
        break;
      case '--rev':
        opts.rev = requireValue(token, i++);
        break;
      case '--max-tasks': {
        const raw = requireValue(token, i++);
        const n = Number(raw);
        if (!Number.isInteger(n) || n <= 0) {
          throw new Error(`Invalid positive integer for --max-tasks: ${raw}`);
        }
        opts.maxTasks = n;
        break;
      }
      case '--out-dir':
        opts.outDir = requireValue(token, i++);
        break;
      case '--hidden-dir':
        opts.hiddenDir = requireValue(token, i++);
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

  if (!opts.dryRun && !opts.outDir) {
    throw new Error('Missing required --out-dir <path> (or pass --dry-run)');
  }
  return opts;
}

function main(argv) {
  try {
    const opts = parseCliArgs(argv);
    const result = harvestBugs(opts);
    if (opts.json) {
      process.stdout.write(JSON.stringify(result.manifest, null, 2) + '\n');
    } else {
      const m = result.manifest;
      process.stdout.write(
        `harvested ${m.totalHarvested}/${m.targetMinTasks} (single=${m.stratification.singleFile}, `
        + `multi=${m.stratification.multiFile}, crossCrate=${m.stratification.crossCrate}, `
        + `leakRejected=${m.skipped.leakRejected}, shallow=${m.isShallowRepo})\n`,
      );
    }
  } catch (err) {
    process.stderr.write(`${err instanceof Error ? err.message : String(err)}\n`);
    process.exitCode = 1;
  }
}

if (import.meta.main) {
  main(process.argv.slice(2));
}
