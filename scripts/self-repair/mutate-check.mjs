import { createHash } from 'node:crypto';
import { spawnSync } from 'node:child_process';
import {
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  realpathSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';

export const TARGET_CRATES = Object.freeze([
  'axon-core',
  'axon-router',
  'axon-pool',
  'axon-pool-scheduler',
  'axon-store',
]);

export const PRIORITY_FILES = Object.freeze([
  'crates/axon-core/src/budget.rs',
  'crates/axon-router/src/online.rs',
  'crates/axon-pool-scheduler/src/scheduler.rs',
  'crates/axon-store/src/mission_leases.rs',
]);

export const OPERATORS = Object.freeze([
  'boundary_flip',
  'saturating_sub_zero',
  'bool_guard_negate',
  'early_return_skip',
]);

const EXCLUDED_BASENAMES = new Set([
  'file_budget.rs',
  'test_guard.rs',
  'kani_proofs.rs',
  'protocol_model_check.rs',
  'lib.rs',
]);

const FORBIDDEN_TICKET_FILES = Object.freeze([
  'crates/axon-core/src/kani_proofs.rs',
  'scripts/file_budget.json',
  'scripts/module_manifest.json',
  'scripts/self-repair/trial.mjs',
]);

const DEFAULT_MAX_MUTANTS = 32;
const DEFAULT_TIMEOUT_MS = 180_000;
const DEFAULT_ALL_TIMEOUT_MS = 600_000;
const MAX_LINE_DRIFT = 30;
const SKIPPED_OVERLAY_SEGMENTS = new Set(['.git', 'target', '.local', 'node_modules']);

const BOUNDARY_FLIP_MAP = Object.freeze({
  '<': '<=',
  '<=': '<',
  '>': '>=',
  '>=': '>',
});

function sha256Hex(text) {
  return createHash('sha256').update(text).digest('hex');
}

function normalizeRelPath(raw) {
  let s = String(raw ?? '').trim().replaceAll('\\', '/');
  while (s.startsWith('./')) s = s.slice(2);
  return s;
}

export function flipBoundaryOperator(op) {
  const flipped = BOUNDARY_FLIP_MAP[op];
  if (!flipped) {
    throw new Error(`unsupported boundary operator: ${op}`);
  }
  return flipped;
}

function isExcludedModule(relPath) {
  const norm = normalizeRelPath(relPath).toLowerCase();
  const base = basename(norm);
  if (EXCLUDED_BASENAMES.has(base)) return true;
  if (norm.endsWith('_test.rs') || norm.endsWith('_tests.rs') || norm.includes('/tests/')) {
    return true;
  }
  return false;
}

function stripStringsAndLineComment(line) {
  let out = '';
  let inString = false;
  let escaped = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    const next = line[i + 1];
    if (inString) {
      if (escaped) {
        escaped = false;
        out += ' ';
        continue;
      }
      if (ch === '\\') {
        escaped = true;
        out += ' ';
        continue;
      }
      if (ch === '"') {
        inString = false;
      }
      out += ' ';
      continue;
    }
    if (ch === '/' && next === '/') {
      break;
    }
    if (ch === '"') {
      inString = true;
      out += ' ';
      continue;
    }
    out += ch;
  }
  return out;
}

function isSkippableLine(trimmed) {
  if (!trimmed) return true;
  if (trimmed.startsWith('//') || trimmed.startsWith('/*') || trimmed.startsWith('*')) return true;
  if (trimmed.startsWith('#[')) return true;
  if (/^(?:pub(?:\([^)]*\))?\s+)?(?:use|const|static|struct|enum|trait|type|impl|mod)\b/.test(trimmed)) {
    return true;
  }
  if (/^(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?(?:unsafe\s+)?fn\b/.test(trimmed)) {
    return true;
  }
  if (/\b(?:debug_assert|assert)(?:_eq|_ne)?!/.test(trimmed)) return true;
  return false;
}

function buildUniqueAnchor(lines, lineIdx, before, after) {
  const fullSource = lines.join('\n');
  const origLine = lines[lineIdx];
  const posInLine = origLine.indexOf(before);
  if (posInLine < 0 || posInLine !== origLine.lastIndexOf(before)) {
    return null;
  }
  const mutatedLine = origLine.slice(0, posInLine) + after + origLine.slice(posInLine + before.length);

  for (let radius = 1; radius <= 3; radius++) {
    const start = Math.max(0, lineIdx - radius);
    const end = Math.min(lines.length - 1, lineIdx + radius);
    const anchorLines = lines.slice(start, end + 1);
    const contextAnchor = anchorLines.join('\n');
    if (fullSource.split(contextAnchor).length === 2) {
      const mutLines = [...anchorLines];
      mutLines[lineIdx - start] = mutatedLine;
      return {
        contextAnchor,
        mutatedAnchor: mutLines.join('\n'),
      };
    }
  }
  return null;
}

export function verifyUniqueMatch(sourceText, mutant) {
  const normalized = String(sourceText ?? '').replaceAll('\r\n', '\n');
  const anchor = mutant?.contextAnchor ?? mutant?.before;
  if (!anchor || typeof anchor !== 'string') return false;
  if (normalized.split(anchor).length !== 2) return false;
  if (mutant.before && anchor.split(mutant.before).length !== 2) return false;
  return true;
}

export function applyMutation(sourceText, mutant) {
  const normalized = String(sourceText ?? '').replaceAll('\r\n', '\n');
  if (!verifyUniqueMatch(normalized, mutant)) {
    throw new Error(`non-unique mutation anchor for ${mutant?.mutantId ?? 'unknown'}`);
  }
  const anchor = mutant.contextAnchor;
  const mutAnchor = mutant.mutatedAnchor;
  const pos = normalized.indexOf(anchor);
  return normalized.slice(0, pos) + mutAnchor + normalized.slice(pos + anchor.length);
}

export function revertMutation(mutatedText, mutant) {
  const normalized = String(mutatedText ?? '').replaceAll('\r\n', '\n');
  const mutAnchor = mutant?.mutatedAnchor;
  const origAnchor = mutant?.contextAnchor;
  if (!mutAnchor || !origAnchor || normalized.split(mutAnchor).length !== 2) {
    throw new Error(`cannot revert mutation ${mutant?.mutantId ?? 'unknown'}`);
  }
  const pos = normalized.indexOf(mutAnchor);
  return normalized.slice(0, pos) + origAnchor + normalized.slice(pos + mutAnchor.length);
}

function makeMutant({
  file,
  crateName,
  lineNumber,
  operator,
  before,
  after,
  description,
  verifyCmd,
  protectedTests,
  lines,
}) {
  const anchored = buildUniqueAnchor(lines, lineNumber - 1, before, after);
  if (!anchored) return null;
  const fullSource = lines.join('\n');
  const mutantId = `mut-${crateName}-${operator}-${sha256Hex(`${file}:${lineNumber}:${operator}:${before}->${after}`).slice(0, 10)}`;
  const candidate = {
    mutantId,
    crate: crateName,
    file,
    line: lineNumber,
    operator,
    before,
    after,
    contextAnchor: anchored.contextAnchor,
    mutatedAnchor: anchored.mutatedAnchor,
    description,
    verifyCmd,
    protectedTests: protectedTests ?? [],
  };
  if (!verifyUniqueMatch(fullSource, candidate)) return null;
  // Verify exact round-trip reversibility.
  const applied = applyMutation(fullSource, candidate);
  if (applied === fullSource || revertMutation(applied, candidate) !== fullSource) {
    return null;
  }
  return candidate;
}

function hasEarlyReturnNearby(lines, startIdx) {
  const limit = Math.min(lines.length - 1, startIdx + 10);
  for (let j = startIdx + 1; j <= limit; j++) {
    const t = lines[j].trim();
    if (/\breturn\s+(?:Err|Ok)\s*\(|\breturn\s+None\s*;/.test(t)) {
      return true;
    }
    if (t === '}' && j === startIdx + 1) break;
  }
  return false;
}

function hasFollowingElse(lines, startIdx) {
  let depth = 0;
  const limit = Math.min(lines.length - 1, startIdx + 14);
  for (let j = startIdx; j <= limit; j++) {
    const clean = stripStringsAndLineComment(lines[j]);
    for (const ch of clean) {
      if (ch === '{') depth++;
      else if (ch === '}') depth--;
    }
    if (depth === 0 && j > startIdx) {
      if (/\}\s*else\b/.test(clean)) return true;
      const next = lines[j + 1]?.trim() ?? '';
      return next.startsWith('else');
    }
  }
  return false;
}

export function discoverMutationsForSource(
  filePath,
  crateName,
  sourceText,
  verifyCmd,
  protectedTests = [],
) {
  const file = normalizeRelPath(filePath);
  const normalized = String(sourceText ?? '').replaceAll('\r\n', '\n');
  const lines = normalized.split('\n');
  const results = [];
  let inBlockComment = false;

  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    const trimmed = line.trim();

    // Stop scanning once inline test module begins.
    if (/^\s*#\[cfg\(test\)\]/.test(line)) break;

    if (inBlockComment) {
      if (trimmed.includes('*/')) inBlockComment = false;
      continue;
    }
    if (trimmed.startsWith('/*') && !trimmed.includes('*/')) {
      inBlockComment = true;
      continue;
    }
    if (isSkippableLine(trimmed)) continue;

    const clean = stripStringsAndLineComment(line);
    const cleanTrimmed = clean.trim();
    if (!cleanTrimmed) continue;
    const lineNumber = i + 1;

    // 1. boundary_flip: spaced relational operators on guard/assignment lines.
    const isConditionLike = /^(?:if|else\s+if|while|&&|\|\|)\b/.test(cleanTrimmed)
      || /^let\s+[A-Za-z_][A-Za-z0-9_]*\s*=/.test(cleanTrimmed);
    if (isConditionLike && !/\bif\s+let\b/.test(cleanTrimmed)) {
      const cmpMatch = clean.match(/(\s)(<=|>=|<|>)(\s)/);
      if (cmpMatch) {
        const op = cmpMatch[2];
        const flipped = flipBoundaryOperator(op);
        const idx = cmpMatch.index;
        const before = line.slice(idx, idx + cmpMatch[0].length);
        const after = `${cmpMatch[1]}${flipped}${cmpMatch[3]}`;
        const m = makeMutant({
          file,
          crateName,
          lineNumber,
          operator: 'boundary_flip',
          before,
          after,
          description: `Flip boundary comparison ${op} -> ${flipped}`,
          verifyCmd,
          protectedTests,
          lines,
        });
        if (m) results.push(m);
      }
    }

    // 2. saturating_sub_zero: .saturating_sub(arg) -> .saturating_sub(0)
    const satMatch = clean.match(/\.saturating_sub\(([^()]+)\)/);
    if (satMatch && satMatch[1].trim() !== '0') {
      const before = satMatch[0];
      const after = '.saturating_sub(0)';
      const m = makeMutant({
        file,
        crateName,
        lineNumber,
        operator: 'saturating_sub_zero',
        before,
        after,
        description: `Replace ${before} with .saturating_sub(0)`,
        verifyCmd,
        protectedTests,
        lines,
      });
      if (m) results.push(m);
    }

    // 3. bool_guard_negate: single-line boolean guard `if !cond {` or `if simple_bool {`
    const negMatch = clean.match(/\bif\s+!([A-Za-z_][A-Za-z0-9_.()]*)\s*\{$/);
    const posMatch = !negMatch
      ? clean.match(/\bif\s+([A-Za-z_][A-Za-z0-9_.]*(?:\(\))?)\s*\{$/)
      : null;
    if (negMatch && !/\blet\b/.test(negMatch[1])) {
      const before = negMatch[0];
      const after = `if ${negMatch[1]} {`;
      const m = makeMutant({
        file,
        crateName,
        lineNumber,
        operator: 'bool_guard_negate',
        before,
        after,
        description: `Negate boolean guard !${negMatch[1]} -> ${negMatch[1]}`,
        verifyCmd,
        protectedTests,
        lines,
      });
      if (m) results.push(m);
    } else if (
      posMatch
      && !['let', 'true', 'false', 'matches', 'cfg'].includes(posMatch[1])
      && !clean.includes('==')
      && !clean.includes('!=')
      && !clean.includes('&&')
      && !clean.includes('||')
    ) {
      const before = posMatch[0];
      const after = `if !${posMatch[1]} {`;
      const m = makeMutant({
        file,
        crateName,
        lineNumber,
        operator: 'bool_guard_negate',
        before,
        after,
        description: `Negate boolean guard ${posMatch[1]} -> !${posMatch[1]}`,
        verifyCmd,
        protectedTests,
        lines,
      });
      if (m) results.push(m);
    }

    // 4. early_return_skip: skip guard before early return, or force cooldown false.
    const cooldownAssign = clean.match(/\blet\s+in_cooldown\s*=\s*[^;]+;/);
    if (cooldownAssign) {
      const before = cooldownAssign[0];
      const after = 'let in_cooldown = false;';
      const m = makeMutant({
        file,
        crateName,
        lineNumber,
        operator: 'early_return_skip',
        before,
        after,
        description: 'Force cooldown check to false',
        verifyCmd,
        protectedTests,
        lines,
      });
      if (m) results.push(m);
    } else {
      const earlyIf = clean.match(/\bif\s+(.+?)\s*\{$/);
      if (
        earlyIf
        && !earlyIf[1].trim().startsWith('let ')
        && !hasFollowingElse(lines, i)
        && hasEarlyReturnNearby(lines, i)
        && !earlyIf[1].includes('&& false')
      ) {
        const cond = earlyIf[1].trim();
        const before = earlyIf[0];
        const after = `if (${cond}) && false {`;
        const m = makeMutant({
          file,
          crateName,
          lineNumber,
          operator: 'early_return_skip',
          before,
          after,
          description: `Skip early-return guard on (${cond})`,
          verifyCmd,
          protectedTests,
          lines,
        });
        if (m) results.push(m);
      }
    }
  }

  return results;
}

export function loadCrateVerifyMap(manifestPath, {
  crates = TARGET_CRATES,
  verifyScope = 'crate',
} = {}) {
  const raw = JSON.parse(readFileSync(manifestPath, 'utf8'));
  const targetSet = new Set(crates);
  const crateMap = {};
  const moduleMap = {};

  for (const c of raw.crates ?? []) {
    if (!targetSet.has(c.crate)) continue;
    const cmd = verifyScope === 'all'
      ? `cargo test --locked --offline -p ${c.crate}`
      : c.fast_verify_cmd;
    crateMap[c.crate] = {
      crate: c.crate,
      fastVerifyCmd: cmd,
      protectedTests: c.protected_tests ?? [],
    };
  }

  for (const mod of raw.modules ?? []) {
    if (!targetSet.has(mod.crate)) continue;
    const rel = normalizeRelPath(mod.path);
    const cmd = verifyScope === 'module'
      ? mod.fast_verify_cmd
      : (crateMap[mod.crate]?.fastVerifyCmd ?? mod.fast_verify_cmd);
    moduleMap[rel] = {
      path: rel,
      crate: mod.crate,
      fastVerifyCmd: cmd,
      protectedTests: mod.protected_tests?.length
        ? mod.protected_tests
        : (crateMap[mod.crate]?.protectedTests ?? []),
    };
  }

  return { crateMap, moduleMap };
}

function selectBalancedMutants(candidates, crates, maxMutants) {
  const byCrate = new Map();
  for (const crate of crates) {
    byCrate.set(crate, []);
  }
  for (const m of candidates) {
    if (!byCrate.has(m.crate)) byCrate.set(m.crate, []);
    byCrate.get(m.crate).push(m);
  }

  // Within each crate, interleave operators while keeping priority files first.
  const orderedByCrate = new Map();
  for (const [crate, list] of byCrate.entries()) {
    const byOp = new Map(OPERATORS.map(op => [op, []]));
    for (const m of list) {
      if (!byOp.has(m.operator)) byOp.set(m.operator, []);
      byOp.get(m.operator).push(m);
    }
    const interleaved = [];
    let progress = true;
    while (progress) {
      progress = false;
      for (const op of OPERATORS) {
        const bucket = byOp.get(op);
        if (bucket && bucket.length > 0) {
          interleaved.push(bucket.shift());
          progress = true;
        }
      }
    }
    orderedByCrate.set(crate, interleaved);
  }

  const selected = [];
  let progress = true;
  while (selected.length < maxMutants && progress) {
    progress = false;
    for (const crate of crates) {
      const bucket = orderedByCrate.get(crate);
      if (bucket && bucket.length > 0 && selected.length < maxMutants) {
        selected.push(bucket.shift());
        progress = true;
      }
    }
  }
  return selected;
}

export function planMutations({
  repoPath = '.',
  manifestPath = 'scripts/module_manifest.json',
  crates = TARGET_CRATES,
  maxMutants = DEFAULT_MAX_MUTANTS,
  verifyScope = 'crate',
} = {}) {
  const absRepo = resolve(repoPath);
  const absManifest = resolve(manifestPath);
  const { crateMap, moduleMap } = loadCrateVerifyMap(absManifest, { crates, verifyScope });

  const allPaths = Object.keys(moduleMap).sort((a, b) => {
    const pa = PRIORITY_FILES.indexOf(a);
    const pb = PRIORITY_FILES.indexOf(b);
    if (pa !== -1 && pb !== -1) return pa - pb;
    if (pa !== -1) return -1;
    if (pb !== -1) return 1;
    return a.localeCompare(b);
  });

  const allCandidates = [];
  const scannedFiles = [];
  for (const relPath of allPaths) {
    if (isExcludedModule(relPath)) continue;
    const absFile = join(absRepo, relPath);
    if (!existsSync(absFile)) continue;
    const mod = moduleMap[relPath];
    const sourceText = readFileSync(absFile, 'utf8');
    const found = discoverMutationsForSource(
      relPath,
      mod.crate,
      sourceText,
      mod.fastVerifyCmd,
      mod.protectedTests,
    );
    scannedFiles.push(relPath);
    allCandidates.push(...found);
  }

  const mutants = selectBalancedMutants(allCandidates, crates, maxMutants);
  const byCrate = {};
  const byOperator = {};
  for (const crate of crates) byCrate[crate] = 0;
  for (const op of OPERATORS) byOperator[op] = 0;
  for (const m of mutants) {
    byCrate[m.crate] = (byCrate[m.crate] ?? 0) + 1;
    byOperator[m.operator] = (byOperator[m.operator] ?? 0) + 1;
  }

  return {
    schemaVersion: 1,
    generator: 'mutate-check.mjs',
    crates: [...crates],
    verifyScope,
    totalScannedFiles: scannedFiles.length,
    totalCandidatesFound: allCandidates.length,
    selectedCount: mutants.length,
    coveredFiles: [...new Set(mutants.map(m => m.file))].sort(),
    byCrate,
    byOperator,
    crateVerifyCommands: Object.fromEntries(
      Object.entries(crateMap).map(([k, v]) => [k, v.fastVerifyCmd]),
    ),
    mutants,
  };
}

export function classifyMutationOutcome(execResult) {
  const stdout = String(execResult?.stdout ?? '');
  const stderr = String(execResult?.stderr ?? '');
  const combined = `${stdout}\n${stderr}`;

  if (execResult?.timedOut === true) {
    return {
      status: 'timeout',
      testsPassed: 0,
      testsFailed: 0,
      zeroTestsRan: false,
    };
  }

  let testsPassed = 0;
  let testsFailed = 0;
  const summaryMatches = [...combined.matchAll(/test result:\s*(?:ok|FAILED)\.\s*(\d+)\s*passed;\s*(\d+)\s*failed/g)];
  for (const m of summaryMatches) {
    testsPassed += Number(m[1]);
    testsFailed += Number(m[2]);
  }

  const exitCode = Number(execResult?.exitCode ?? 1);
  if (exitCode !== 0) {
    const hasTestFailure = /test result:\s*FAILED/.test(combined) || testsFailed > 0;
    const hasBuildError = /error\[E\d+\]|could not compile|aborting due to|error: failed to parse|error: no matching package/.test(combined);
    if (hasBuildError && !hasTestFailure) {
      return {
        status: 'build_failed',
        testsPassed,
        testsFailed,
        zeroTestsRan: false,
      };
    }
    return {
      status: 'killed',
      testsPassed,
      testsFailed,
      zeroTestsRan: false,
    };
  }

  return {
    status: 'escaped',
    testsPassed,
    testsFailed,
    zeroTestsRan: testsPassed === 0 && testsFailed === 0,
  };
}

export function sanitizeTicketText(raw) {
  let s = String(raw ?? '');
  // Strip Windows absolute paths (e.g. D:\path\to\file or C:/path/to/file).
  s = s.replace(/[A-Za-z]:[\\/][^\s"'`<>|]+/g, '<redacted-path>');
  // Strip Unix home/user paths.
  s = s.replace(/\/(?:Users|home|tmp)\/[^\s"'`<>|]+/g, '<redacted-path>');
  // Redact secret-like tokens.
  s = s.replace(/\bsk-[A-Za-z0-9]{12,}\b/g, '<redacted-secret>');
  s = s.replace(/\bghp_[A-Za-z0-9]{16,}\b/g, '<redacted-secret>');
  s = s.replace(/\bmdcg1\.[A-Za-z0-9._-]+/gi, '<redacted-secret>');
  s = s.replace(/\btk_[A-Za-z0-9_-]{8,}\b/g, '<redacted-secret>');
  s = s.replace(/\bBearer\s+[A-Za-z0-9._-]{12,}/gi, 'Bearer <redacted-secret>');
  s = s.replace(/\bAKIA[0-9A-Z]{16}\b/g, '<redacted-secret>');
  return s;
}

export function generateEscapeTicket(mutant, outcome) {
  const safeTarget = sanitizeTicketText(normalizeRelPath(mutant.file));
  const safeBefore = sanitizeTicketText(mutant.before);
  const safeAfter = sanitizeTicketText(mutant.after);
  const safeDesc = sanitizeTicketText(mutant.description);
  const safeVerifyCmd = sanitizeTicketText(mutant.verifyCmd);
  const suggestedTests = (mutant.protectedTests ?? [])
    .slice(0, 5)
    .map(p => sanitizeTicketText(normalizeRelPath(p)));

  return {
    schemaVersion: 1,
    ticketId: `esc-${mutant.mutantId}`,
    kind: 'regression_test_request',
    crate: mutant.crate,
    targetFile: safeTarget,
    line: mutant.line,
    operator: mutant.operator,
    description: safeDesc,
    verifyCmd: safeVerifyCmd,
    zeroTestsRan: Boolean(outcome?.zeroTestsRan),
    mutantDiff: {
      before: safeBefore,
      after: safeAfter,
    },
    suggestedTestFiles: suggestedTests,
    forbiddenFiles: [...FORBIDDEN_TICKET_FILES],
    prompt: sanitizeTicketText(
      `Add one minimal regression test for crate "${mutant.crate}" (${safeTarget}:${mutant.line}) `
      + `so that mutating "${safeBefore}" to "${safeAfter}" (${safeDesc}) causes \`${safeVerifyCmd}\` to fail. `
      + 'Do not weaken existing assertions or touch forbidden judge files.',
    ),
  };
}

function shouldSkipOverlayPath(relPath) {
  const norm = normalizeRelPath(relPath);
  if (!norm) return true;
  return norm.split('/').some(seg => SKIPPED_OVERLAY_SEGMENTS.has(seg));
}

function overlayWorkingTreeChanges(repoPath, copyDir) {
  const statusRes = spawnSync(
    'git',
    ['status', '--porcelain=v1', '-z', '--untracked-files=all'],
    { cwd: repoPath, timeout: 60_000, maxBuffer: 16 << 20 },
  );
  if (statusRes.status !== 0 || !statusRes.stdout) {
    return;
  }
  const entries = statusRes.stdout.toString('utf8').split('\0').filter(Boolean);
  for (let i = 0; i < entries.length; i++) {
    const entry = entries[i];
    if (entry.length < 4) continue;
    const x = entry[0];
    const y = entry[1];
    const relPath = normalizeRelPath(entry.slice(3));
    const isRenameOrCopy = x === 'R' || x === 'C' || y === 'R' || y === 'C';
    const isRename = x === 'R' || y === 'R';
    let oldPath = null;
    if (isRenameOrCopy && i + 1 < entries.length) {
      oldPath = normalizeRelPath(entries[++i]);
    }
    if (isRename && oldPath && !shouldSkipOverlayPath(oldPath)) {
      rmSync(join(copyDir, oldPath), { recursive: true, force: true });
    }
    if (shouldSkipOverlayPath(relPath)) continue;
    const src = join(repoPath, relPath);
    const dst = join(copyDir, relPath);
    const isDeleted = x === 'D' || y === 'D';
    if (isDeleted || !existsSync(src)) {
      rmSync(dst, { recursive: true, force: true });
      continue;
    }
    mkdirSync(dirname(dst), { recursive: true });
    cpSync(src, dst, { force: true });
  }
}

function createIsolatedCopy(repoPath, workBaseDir) {
  mkdirSync(workBaseDir, { recursive: true });
  const copyDir = mkdtempSync(join(realpathSync(workBaseDir), 'axon-mut-'));
  const isGit = existsSync(join(repoPath, '.git'));
  if (isGit) {
    const archive = spawnSync(
      'git',
      ['archive', 'HEAD'],
      { cwd: repoPath, timeout: 60_000, maxBuffer: 64 << 20 },
    );
    if (archive.status === 0 && archive.stdout?.length > 0) {
      const unpack = spawnSync(
        'tar',
        ['-xf', '-', '-C', copyDir],
        { input: archive.stdout, timeout: 60_000 },
      );
      if (unpack.status === 0) {
        overlayWorkingTreeChanges(repoPath, copyDir);
        return copyDir;
      }
    }
  }
  // Fallback for non-git fixtures (e.g. unit tests).
  cpSync(repoPath, copyDir, {
    recursive: true,
    filter: (src) => {
      const name = basename(src);
      return !['.git', 'target', '.local', 'node_modules'].includes(name);
    },
  });
  return copyDir;
}

export function normalizeEquivalentMutants(raw) {
  const list = Array.isArray(raw)
    ? raw
    : (Array.isArray(raw?.equivalentMutants) ? raw.equivalentMutants : []);
  return list
    .filter(item => item && typeof item === 'object')
    .map(item => ({
      mutantId: item.mutantId ? String(item.mutantId) : null,
      file: normalizeRelPath(item.file ?? item.targetFile ?? ''),
      line: Number.isFinite(Number(item.line)) ? Number(item.line) : null,
      operator: item.operator ? String(item.operator) : null,
      reason: sanitizeTicketText(item.reason ?? ''),
    }));
}

function findEquivalentAnnotation(mutant, equivalentList) {
  if (!equivalentList.length) return null;
  const relFile = normalizeRelPath(mutant.file);
  for (const eq of equivalentList) {
    if (eq.mutantId && eq.mutantId === mutant.mutantId) return eq;
    if (
      eq.file
      && eq.file === relFile
      && eq.line === mutant.line
      && (!eq.operator || eq.operator === mutant.operator)
    ) {
      return eq;
    }
  }
  return null;
}

function extractTicketsFromJson(parsed) {
  if (Array.isArray(parsed)) return parsed;
  if (parsed && typeof parsed === 'object') {
    if (Array.isArray(parsed.escapeTickets)) return parsed.escapeTickets;
    if (Array.isArray(parsed.results)) return parsed.results;
    if (parsed.targetFile || parsed.file || parsed.mutantId) return [parsed];
  }
  throw new Error('Unsupported tickets JSON format');
}

export function loadTicketsFromPath(ticketsPath) {
  const absPath = resolve(ticketsPath);
  const st = statSync(absPath);
  if (st.isDirectory()) {
    const tickets = [];
    const files = readdirSync(absPath)
      .filter(name => name.endsWith('.json'))
      .sort((a, b) => a.localeCompare(b));
    for (const name of files) {
      const parsed = JSON.parse(readFileSync(join(absPath, name), 'utf8'));
      tickets.push(...extractTicketsFromJson(parsed));
    }
    return tickets;
  }
  const parsed = JSON.parse(readFileSync(absPath, 'utf8'));
  return extractTicketsFromJson(parsed);
}

function matchCandidateForTicket(candidates, ticket) {
  const ticketMutantId = ticket.mutantId
    ?? (typeof ticket.ticketId === 'string' && ticket.ticketId.startsWith('esc-')
      ? ticket.ticketId.slice(4)
      : null);
  const operator = ticket.operator ?? null;
  const targetLine = Number.isFinite(Number(ticket.line)) ? Number(ticket.line) : null;
  const before = ticket.mutantDiff?.before ?? ticket.before ?? null;
  const after = ticket.mutantDiff?.after ?? ticket.after ?? null;

  if (ticketMutantId) {
    const byId = candidates.find(c => c.mutantId === ticketMutantId);
    if (byId) return byId;
  }

  if (operator && before !== null && after !== null && targetLine !== null) {
    const exact = candidates.find(
      c => c.operator === operator
        && c.before === before
        && c.after === after
        && c.line === targetLine,
    );
    if (exact) return exact;
  }

  if (operator && before !== null && after !== null) {
    const drifted = candidates
      .filter(c => c.operator === operator && c.before === before && c.after === after)
      .map(c => ({ c, dist: targetLine === null ? 0 : Math.abs(c.line - targetLine) }))
      .filter(x => targetLine === null || x.dist <= MAX_LINE_DRIFT)
      .sort((a, b) => a.dist - b.dist || a.c.line - b.c.line);
    if (drifted.length > 0) return drifted[0].c;
  }

  if (operator && targetLine !== null) {
    const byOpLine = candidates.find(c => c.operator === operator && c.line === targetLine);
    if (byOpLine) return byOpLine;

    const driftedOp = candidates
      .filter(c => c.operator === operator)
      .map(c => ({ c, dist: Math.abs(c.line - targetLine) }))
      .filter(x => x.dist <= MAX_LINE_DRIFT)
      .sort((a, b) => a.dist - b.dist || a.c.line - b.c.line);
    if (driftedOp.length > 0) return driftedOp[0].c;
  }

  return null;
}

export function planMutationsFromTickets({
  repoPath = '.',
  manifestPath = 'scripts/module_manifest.json',
  ticketsPath,
  crates = TARGET_CRATES,
  verifyScope = 'crate',
  maxMutants = null,
} = {}) {
  if (!ticketsPath) {
    throw new Error('ticketsPath is required');
  }
  const absRepo = resolve(repoPath);
  const absManifest = resolve(manifestPath);
  const crateFilter = new Set(crates);
  const { crateMap, moduleMap } = loadCrateVerifyMap(absManifest, { crates, verifyScope });
  const rawTickets = loadTicketsFromPath(ticketsPath);

  const discoveredByFile = new Map();
  const selected = [];
  const seenIds = new Set();
  const unmatchedTickets = [];

  for (const ticket of rawTickets) {
    if (maxMutants !== null && selected.length >= maxMutants) break;
    const relPath = normalizeRelPath(ticket?.targetFile ?? ticket?.file ?? '');
    const crateName = ticket?.crate ?? moduleMap[relPath]?.crate ?? '';
    if (!relPath || !crateName) {
      unmatchedTickets.push({
        ticketId: ticket?.ticketId ?? ticket?.mutantId ?? null,
        targetFile: relPath,
        reason: 'missing targetFile or crate',
      });
      continue;
    }
    if (crateFilter.size > 0 && !crateFilter.has(crateName)) {
      continue;
    }
    const absFile = join(absRepo, relPath);
    if (!existsSync(absFile)) {
      unmatchedTickets.push({
        ticketId: ticket?.ticketId ?? ticket?.mutantId ?? null,
        targetFile: relPath,
        line: ticket?.line ?? null,
        operator: ticket?.operator ?? null,
        reason: 'target file does not exist',
      });
      continue;
    }

    if (!discoveredByFile.has(relPath)) {
      const mod = moduleMap[relPath];
      const verifyCmd = verifyScope === 'all'
        ? `cargo test --locked --offline -p ${crateName}`
        : (mod?.fastVerifyCmd ?? crateMap[crateName]?.fastVerifyCmd ?? `cargo test --locked --offline -p ${crateName} --lib`);
      const protectedTests = mod?.protectedTests ?? crateMap[crateName]?.protectedTests ?? [];
      const sourceText = readFileSync(absFile, 'utf8');
      discoveredByFile.set(
        relPath,
        discoverMutationsForSource(relPath, crateName, sourceText, verifyCmd, protectedTests),
      );
    }

    const candidates = discoveredByFile.get(relPath);
    const match = matchCandidateForTicket(candidates, ticket);
    if (!match) {
      unmatchedTickets.push({
        ticketId: ticket?.ticketId ?? ticket?.mutantId ?? null,
        targetFile: relPath,
        line: ticket?.line ?? null,
        operator: ticket?.operator ?? null,
        reason: 'no matching mutation anchor found',
      });
      continue;
    }
    if (!seenIds.has(match.mutantId)) {
      seenIds.add(match.mutantId);
      selected.push(match);
    }
  }

  const byCrate = {};
  const byOperator = {};
  for (const crate of crates) byCrate[crate] = 0;
  for (const op of OPERATORS) byOperator[op] = 0;
  for (const m of selected) {
    byCrate[m.crate] = (byCrate[m.crate] ?? 0) + 1;
    byOperator[m.operator] = (byOperator[m.operator] ?? 0) + 1;
  }

  return {
    schemaVersion: 1,
    generator: 'mutate-check.mjs',
    crates: [...crates],
    verifyScope,
    sourceTicketsPath: sanitizeTicketText(ticketsPath),
    ticketCount: rawTickets.length,
    totalScannedFiles: discoveredByFile.size,
    totalCandidatesFound: [...discoveredByFile.values()].reduce((acc, arr) => acc + arr.length, 0),
    selectedCount: selected.length,
    coveredFiles: [...new Set(selected.map(m => m.file))].sort(),
    byCrate,
    byOperator,
    crateVerifyCommands: Object.fromEntries(
      Object.entries(crateMap).map(([k, v]) => [k, v.fastVerifyCmd]),
    ),
    mutants: selected,
    unmatchedTickets,
  };
}

function defaultVerifyRunner({ cwd, verifyCmd, timeoutMs, cargoTargetDir }) {
  const tokens = verifyCmd.trim().split(/\s+/).filter(Boolean);
  const cmd = tokens[0];
  const args = tokens.slice(1);
  const res = spawnSync(cmd, args, {
    cwd,
    encoding: 'utf8',
    timeout: timeoutMs,
    maxBuffer: 16 << 20,
    env: {
      ...process.env,
      CARGO_NET_OFFLINE: 'true',
      CARGO_BUILD_JOBS: '1',
      RUST_TEST_THREADS: '1',
      ...(cargoTargetDir ? { CARGO_TARGET_DIR: cargoTargetDir } : {}),
    },
  });
  const timedOut = res.error?.code === 'ETIMEDOUT' || res.signal === 'SIGTERM';
  return {
    exitCode: timedOut ? 124 : (res.status ?? 1),
    stdout: res.stdout ?? '',
    stderr: res.stderr ?? res.error?.message ?? '',
    timedOut,
  };
}

export function runMutationSuite(plan, {
  repoPath = '.',
  workDir = null,
  outDir = null,
  timeoutMs = null,
  runner = null,
  equivalentMutants = [],
} = {}) {
  const absRepo = resolve(repoPath);
  const scratchBase = workDir ? resolve(workDir) : tmpdir();
  const useCustomRunner = typeof runner === 'function';
  const execRunner = useCustomRunner ? runner : defaultVerifyRunner;
  const effectiveTimeoutMs = timeoutMs
    ?? (plan.verifyScope === 'all' ? DEFAULT_ALL_TIMEOUT_MS : DEFAULT_TIMEOUT_MS);
  const equivalentList = normalizeEquivalentMutants(equivalentMutants);
  const sharedTargetDir = !useCustomRunner
    ? (process.env.CARGO_TARGET_DIR ? resolve(process.env.CARGO_TARGET_DIR) : join(absRepo, 'target'))
    : null;

  const counts = {
    total: plan.mutants.length,
    killed: 0,
    escaped: 0,
    build_failed: 0,
    timeout: 0,
  };
  const results = [];
  const escapeTickets = [];
  const mutatedCrates = new Set();
  const startedAt = Date.now();
  let copyDir = null;

  try {
    if (plan.mutants.length > 0) {
      copyDir = createIsolatedCopy(absRepo, scratchBase);
    }

    for (const mutant of plan.mutants) {
      const t0 = Date.now();
      const targetPath = join(copyDir, mutant.file);
      const originalContent = readFileSync(targetPath, 'utf8');
      let wroteMutation = false;
      try {
        const mutatedContent = applyMutation(originalContent, mutant);
        writeFileSync(targetPath, mutatedContent, 'utf8');
        wroteMutation = true;
        if (mutant.crate) {
          mutatedCrates.add(mutant.crate);
        }

        let execResult;
        try {
          execResult = execRunner({
            cwd: copyDir,
            mutant,
            verifyCmd: mutant.verifyCmd,
            timeoutMs: effectiveTimeoutMs,
            cargoTargetDir: sharedTargetDir,
          });
        } catch (err) {
          execResult = {
            exitCode: 1,
            stdout: '',
            stderr: err instanceof Error ? err.message : String(err),
            timedOut: false,
          };
        }

        const classified = classifyMutationOutcome(execResult);
        counts[classified.status] = (counts[classified.status] ?? 0) + 1;
        const eq = findEquivalentAnnotation(mutant, equivalentList);

        const record = {
          mutantId: mutant.mutantId,
          crate: mutant.crate,
          file: mutant.file,
          line: mutant.line,
          operator: mutant.operator,
          verifyCmd: mutant.verifyCmd,
          status: classified.status,
          testsPassed: classified.testsPassed,
          testsFailed: classified.testsFailed,
          zeroTestsRan: classified.zeroTestsRan,
          elapsedMs: Date.now() - t0,
          outputExcerpt: sanitizeTicketText(`${execResult?.stderr ?? ''}\n${execResult?.stdout ?? ''}`.trim().slice(-600)),
          ...(eq ? { equivalent: true, equivalentReason: eq.reason } : {}),
        };
        results.push(record);

        if (classified.status === 'escaped') {
          escapeTickets.push(generateEscapeTicket(mutant, classified));
        }
      } finally {
        if (wroteMutation) {
          writeFileSync(targetPath, originalContent, 'utf8');
        }
      }
    }
  } finally {
    if (!useCustomRunner && mutatedCrates.size > 0 && sharedTargetDir) {
      // Remove mutated workspace crate artifacts so subsequent repo builds never link stale mutant rlibs.
      const cleanArgs = ['clean'];
      for (const crate of mutatedCrates) {
        cleanArgs.push('-p', crate);
      }
      spawnSync('cargo', cleanArgs, {
        cwd: copyDir && existsSync(copyDir) ? copyDir : absRepo,
        timeout: 60_000,
        env: {
          ...process.env,
          CARGO_NET_OFFLINE: 'true',
          CARGO_TARGET_DIR: sharedTargetDir,
        },
      });
    }
    if (copyDir && existsSync(copyDir)) {
      rmSync(copyDir, { recursive: true, force: true });
    }
  }

  const evaluated = counts.killed + counts.escaped;
  const escapeRate = evaluated > 0 ? Number((counts.escaped / evaluated).toFixed(4)) : 0;
  const killRate = evaluated > 0 ? Number((counts.killed / evaluated).toFixed(4)) : 0;
  const report = {
    schemaVersion: 1,
    generator: 'mutate-check.mjs',
    mode: 'run',
    crates: plan.crates,
    verifyScope: plan.verifyScope,
    counts,
    evaluated,
    escapeRate,
    killRate,
    libKillRate: plan.verifyScope === 'crate' ? killRate : null,
    allKillRate: plan.verifyScope === 'all' ? killRate : null,
    equivalentMutants: equivalentList,
    elapsedMs: Date.now() - startedAt,
    escapeTicketCount: escapeTickets.length,
    results,
    escapeTickets,
  };

  if (outDir) {
    const absOut = resolve(outDir);
    mkdirSync(absOut, { recursive: true });
    writeFileSync(
      join(absOut, 'mutation-report.json'),
      JSON.stringify(report, null, 2) + '\n',
      'utf8',
    );
    if (escapeTickets.length > 0) {
      const ticketsDir = join(absOut, 'escape-tickets');
      mkdirSync(ticketsDir, { recursive: true });
      for (const ticket of escapeTickets) {
        writeFileSync(
          join(ticketsDir, `${ticket.ticketId}.json`),
          JSON.stringify(ticket, null, 2) + '\n',
          'utf8',
        );
      }
    }
  }

  return report;
}

export function parseCliArgs(argv) {
  let timeoutExplicit = false;
  let maxMutantsExplicit = false;
  const opts = {
    repoPath: '.',
    manifestPath: 'scripts/module_manifest.json',
    crates: [...TARGET_CRATES],
    maxMutants: DEFAULT_MAX_MUTANTS,
    timeoutMs: DEFAULT_TIMEOUT_MS,
    workDir: null,
    outDir: null,
    ticketsPath: null,
    equivalentMutantsPath: null,
    verifyScope: 'crate',
    mode: 'plan',
    json: false,
  };

  const requireValue = (flag, idx) => {
    const val = argv[idx + 1];
    if (val === undefined || val.startsWith('--')) {
      throw new Error(`Missing value for ${flag}`);
    }
    return val;
  };

  const parsePosInt = (flag, raw) => {
    const n = Number(raw);
    if (!Number.isInteger(n) || n <= 0) {
      throw new Error(`Invalid positive integer for ${flag}: ${raw}`);
    }
    return n;
  };

  for (let i = 0; i < argv.length; i++) {
    const token = argv[i];
    switch (token) {
      case '--repo':
        opts.repoPath = requireValue(token, i++);
        break;
      case '--manifest':
        opts.manifestPath = requireValue(token, i++);
        break;
      case '--crates': {
        const raw = requireValue(token, i++);
        opts.crates = raw.split(',').map(s => s.trim()).filter(Boolean);
        break;
      }
      case '--max-mutants':
        opts.maxMutants = parsePosInt(token, requireValue(token, i++));
        maxMutantsExplicit = true;
        break;
      case '--timeout-ms':
        opts.timeoutMs = parsePosInt(token, requireValue(token, i++));
        timeoutExplicit = true;
        break;
      case '--work-dir':
        opts.workDir = requireValue(token, i++);
        break;
      case '--out-dir':
        opts.outDir = requireValue(token, i++);
        break;
      case '--tickets':
        opts.ticketsPath = requireValue(token, i++);
        break;
      case '--equivalent-mutants':
        opts.equivalentMutantsPath = requireValue(token, i++);
        break;
      case '--verify-scope': {
        const scope = requireValue(token, i++);
        if (!['crate', 'module', 'all'].includes(scope)) {
          throw new Error(`Invalid --verify-scope: ${scope}`);
        }
        opts.verifyScope = scope;
        break;
      }
      case '--dry-run':
      case '--plan-only':
        opts.mode = 'plan';
        break;
      case '--run':
        opts.mode = 'run';
        break;
      case '--json':
        opts.json = true;
        break;
      default:
        throw new Error(`Unknown argument: ${token}`);
    }
  }

  if (!timeoutExplicit && opts.verifyScope === 'all') {
    opts.timeoutMs = DEFAULT_ALL_TIMEOUT_MS;
  }
  if (!maxMutantsExplicit && opts.ticketsPath) {
    opts.maxMutants = null;
  }

  return opts;
}

function main(argv) {
  try {
    const opts = parseCliArgs(argv);
    const plan = opts.ticketsPath
      ? planMutationsFromTickets({
          repoPath: opts.repoPath,
          manifestPath: opts.manifestPath,
          ticketsPath: opts.ticketsPath,
          crates: opts.crates,
          verifyScope: opts.verifyScope,
          maxMutants: opts.maxMutants,
        })
      : planMutations({
          repoPath: opts.repoPath,
          manifestPath: opts.manifestPath,
          crates: opts.crates,
          maxMutants: opts.maxMutants,
          verifyScope: opts.verifyScope,
        });

    const equivalentMutants = opts.equivalentMutantsPath
      ? JSON.parse(readFileSync(resolve(opts.equivalentMutantsPath), 'utf8'))
      : [];

    if (opts.mode === 'plan') {
      if (opts.outDir) {
        const absOut = resolve(opts.outDir);
        mkdirSync(dirname(join(absOut, 'mutation-plan.json')), { recursive: true });
        writeFileSync(
          join(absOut, 'mutation-plan.json'),
          JSON.stringify(plan, null, 2) + '\n',
          'utf8',
        );
      }
      if (opts.json) {
        process.stdout.write(JSON.stringify(plan, null, 2) + '\n');
      } else {
        process.stdout.write(
          `planned ${plan.selectedCount} mutants (from ${plan.totalCandidatesFound} candidates across `
          + `${plan.coveredFiles.length} files, crates=${JSON.stringify(plan.byCrate)})\n`,
        );
      }
      return;
    }

    const report = runMutationSuite(plan, {
      repoPath: opts.repoPath,
      workDir: opts.workDir,
      outDir: opts.outDir,
      timeoutMs: opts.timeoutMs,
      equivalentMutants,
    });
    if (opts.json) {
      process.stdout.write(JSON.stringify(report, null, 2) + '\n');
    } else {
      process.stdout.write(
        `mutants total=${report.counts.total} killed=${report.counts.killed} `
        + `escaped=${report.counts.escaped} build_failed=${report.counts.build_failed} `
        + `timeout=${report.counts.timeout} escapeRate=${report.escapeRate}\n`,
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
