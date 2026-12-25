/**
 * Swarm-wave runner for the Gfg cost audit (scripts/cost-audit).
 *
 * Zero-dependency Node.js ESM. Safe by default: any live (paid) run requires
 * --confirm-paid-run, otherwise it throws before the first HTTP request.
 * Never logs API keys, tokens, raw prompts or absolute secrets.
 * Wave fixtures, manifests and independent verification live in
 * ./benchmark/swarm-waves.mjs so this file stays a thin orchestration layer.
 */
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import {
  getWaveSpec,
  listWaveIds,
  computeWaveManifest,
  materializeWaveRepo,
  cleanupWaveRepo,
  verifyWaveTask,
} from './benchmark/swarm-waves.mjs';

export const PRIMARY_SLOT = 'relay-axon-audit-treat';
export const ESCALATION_SLOT = 'relay-axon-audit-treat-gpt';
export const PRIMARY_MODEL = 'deepseek-v4.1-flash-1214';
export const ESCALATION_MODEL = 'gpt-6.3-astra';
export const GFG_TOKENS = ['axon-audit-treat-ds', 'axon-audit-treat-gpt'];
export const DEFAULT_MCP_URL = 'http://127.0.0.1:4771/mcp';
export const EMPIRICAL_RATES_CNY_PER_1M = {
  'gpt-6.3-astra': { uncachedIn: 0.721, cachedIn: 0.072, out: 3.605 },
  'deepseek-v4.1-flash-1214': { uncachedIn: 0.28, cachedIn: 0.028, out: 0.42 },
};

const SLOT_MODEL = { [PRIMARY_SLOT]: PRIMARY_MODEL, [ESCALATION_SLOT]: ESCALATION_MODEL };
const FAST_PATH_BLACKLIST = ['Cargo.toml', 'package.json', 'lib.rs', 'mod.rs', 'main.rs'];
const STRUCTURAL_PROMPT =
  /\b(create|delete|remove|rename|move)\b[^.\n]{0,60}\b(module|modules|crate|crates|file|files|package|directory|folder|workspace)\b/i;
const TERMINAL_STATUSES = new Set([
  'succeeded', 'success', 'completed', 'complete', 'ok', 'done',
  'failed', 'failure', 'error', 'cancelled', 'canceled', 'timeout', 'timedout', 'aborted', 'expired',
]);
const OK_STATUSES = new Set(['succeeded', 'success', 'completed', 'complete', 'ok', 'done']);
const DEFAULTS = {
  round: 'v0',
  wave: null,
  dryRun: false,
  verifyFixtures: false,
  confirmPaidRun: false,
  maxPaidCalls: 9,
  mcpUrl: DEFAULT_MCP_URL,
  outDir: '.local/runs/cost-audit-swarm-wave',
  maxTurns: 14,
  timeoutMs: 180000,
  escalationMaxTurns: 14,
};

/* ------------------------------------------------------------------ utils */

const round6 = value => Math.round(value * 1e6) / 1e6;
const posInt = (value, fallback) => (Number.isInteger(value) && value >= 1 ? value : fallback);
const emptyTokens = () => ({ prompt: 0, cached: 0, completion: 0, total: 0 });

function numField(obj, keys) {
  for (const key of keys) {
    const value = obj?.[key];
    if (typeof value === 'number' && Number.isFinite(value)) return value;
    if (typeof value === 'string' && value.trim() !== '' && Number.isFinite(Number(value))) return Number(value);
  }
  return 0;
}

export function tokensFromUsage(usage) {
  if (!usage || typeof usage !== 'object') return emptyTokens();
  const prompt = numField(usage, ['prompt', 'promptTokens', 'prompt_tokens', 'input', 'input_tokens']);
  const cached = numField(
    { ...usage, _detailsCached: usage.prompt_tokens_details?.cached_tokens },
    ['cached', 'cachedPromptTokens', 'cachedTokens', 'cached_tokens', 'cache_read_input_tokens', '_detailsCached'],
  );
  const completion = numField(usage, ['completion', 'completionTokens', 'completion_tokens', 'output', 'output_tokens']);
  return { prompt, cached, completion, total: prompt + completion };
}

function addTokens(acc, tokens) {
  acc.prompt += tokens.prompt;
  acc.cached += tokens.cached;
  acc.completion += tokens.completion;
  acc.total = acc.prompt + acc.completion;
  return acc;
}

export function estimateCostCny(model, usage) {
  const rates = EMPIRICAL_RATES_CNY_PER_1M[model];
  if (!rates || !usage || typeof usage !== 'object') return 0;
  const tokens = tokensFromUsage(usage);
  const uncached = Math.max(0, tokens.prompt - tokens.cached);
  return round6((uncached * rates.uncachedIn + tokens.cached * rates.cachedIn + tokens.completion * rates.out) / 1e6);
}

/** Deterministic mirror of DirectFastPathGate (no network, no model calls). */
export function evaluateFastPath(task) {
  const files = Array.isArray(task?.ownedFiles) ? task.ownedFiles.filter(f => typeof f === 'string' && f.trim()) : [];
  if (files.length !== 1) return { eligible: false, reason: `owned_files_count_${files.length}_not_single` };
  const base = files[0].split(/[\\/]/).pop() ?? '';
  if (FAST_PATH_BLACKLIST.includes(base)) return { eligible: false, reason: `blacklisted_file_${base}` };
  const prompt = typeof task?.prompt === 'string' ? task.prompt : '';
  if (STRUCTURAL_PROMPT.test(prompt)) return { eligible: false, reason: 'prompt_requests_cross_module_create_delete_rename' };
  return { eligible: true, reason: 'single_owned_file_no_structural_change' };
}

export function detectCircuitBreakerSignal(text) {
  if (text === null || text === undefined) return null;
  const raw = typeof text === 'string' ? text : JSON.stringify(text) ?? String(text);
  if (/\b(?:401|403)\b/.test(raw) || /unauthori[sz]ed|forbidden|invalid[_\s-]?api[_\s-]?key|authentication failed|invalid token/i.test(raw)) {
    return 'auth_401_403';
  }
  if (/\b(?:500|502|503|504|529)\b/.test(raw) || /bad gateway|gateway timeout|service unavailable|internal server error|upstream (?:error|failure|timeout)|overloaded/i.test(raw)) {
    return 'upstream_5xx';
  }
  return null;
}

export function sanitizeDiag(text, limit = 1200) {
  const raw = typeof text === 'string' ? text : text === null || text === undefined ? '' : JSON.stringify(text) ?? '';
  const cleaned = raw
    .replace(/\b(?:sk|pk|rk|ghp|gho|glpat)[-_][A-Za-z0-9_-]{6,}/g, '[redacted-key]')
    .replace(/\b[A-Fa-f0-9]{32,}\b/g, '[redacted-hex]')
    .replace(/\b(authorization|api[-_]?key|access[-_]?token|token|secret)\b\s*[:=]\s*\S+/gi, '$1=[redacted]');
  return cleaned.length > limit ? `${cleaned.slice(0, limit)}…` : cleaned;
}

const HANDOFF_MAX_CHARS = 500;
const HANDOFF_DETAIL_MAX_CHARS = 360;
const HIDDEN_FAILURE_NOTE =
  'Prior attempt passed public tests, but failed hidden contract edge cases. Re-read the full contract and double-check all boundary conditions, empty/invalid inputs, sorting, and rounding.';

/**
 * Bounded, sanitized note handed to an escalation attempt. Never echoes hidden
 * test names, assertions or bodies: a hidden-contract failure degrades to a
 * generic, actionable instruction instead of verification detail.
 */
export function buildEscalationHandoff(verification) {
  const v = verification && typeof verification === 'object' ? verification : {};
  const detailOf = limit =>
    sanitizeDiag(typeof v.detail === 'string' ? v.detail : '', limit)
      .replace(/\s+/g, ' ')
      .trim();
  if (v.publicPassed !== true) {
    const detail = detailOf(HANDOFF_DETAIL_MAX_CHARS);
    const note = detail
      ? `Prior attempt failed public verification: ${detail}.`
      : 'Prior attempt failed public verification.';
    return note.slice(0, HANDOFF_MAX_CHARS);
  }
  if (v.hiddenPassed !== true) return HIDDEN_FAILURE_NOTE;
  const detail = detailOf(HANDOFF_MAX_CHARS - 60);
  return (detail ? `Prior attempt finished verification: ${detail}` : 'Prior attempt finished verification.').slice(
    0,
    HANDOFF_MAX_CHARS,
  );
}

/* -------------------------------------------------------------- CLI parsing */

function intFlag(flag, value, min = 0) {
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed < min) throw new Error(`Invalid value for ${flag}: ${value}`);
  return parsed;
}

export function parseArgs(argv = []) {
  const opts = { ...DEFAULTS };
  const args = Array.isArray(argv) ? [...argv] : [];
  for (let i = 0; i < args.length; i += 1) {
    const raw = String(args[i]);
    const eq = raw.indexOf('=');
    const flag = eq === -1 ? raw : raw.slice(0, eq);
    const inline = eq === -1 ? null : raw.slice(eq + 1);
    const value = () => {
      if (inline !== null) return inline;
      const next = args[i + 1];
      if (next === undefined || String(next).startsWith('--')) throw new Error(`Missing value for ${flag}`);
      i += 1;
      return String(next);
    };
    switch (flag) {
      case '--round': {
        const round = value();
        if (!['v0', 'v1', 'v2'].includes(round)) throw new Error(`Invalid --round: ${round}`);
        opts.round = round;
        break;
      }
      case '--wave': opts.wave = value(); break;
      case '--dry-run': opts.dryRun = true; break;
      case '--verify-fixtures': opts.verifyFixtures = true; break;
      case '--confirm-paid-run': opts.confirmPaidRun = true; break;
      case '--max-paid-calls': opts.maxPaidCalls = intFlag(flag, value()); break;
      case '--mcp-url': opts.mcpUrl = value(); break;
      case '--out-dir': opts.outDir = value(); break;
      case '--max-turns': opts.maxTurns = intFlag(flag, value(), 1); break;
      case '--timeout-ms': opts.timeoutMs = intFlag(flag, value(), 1); break;
      case '--escalation-max-turns': opts.escalationMaxTurns = intFlag(flag, value(), 1); break;
      default: throw new Error(`Unknown flag: ${flag}`);
    }
  }
  return opts;
}

function normalizeOptions(options = {}) {
  const merged = { ...DEFAULTS, ...(options && typeof options === 'object' ? options : {}) };
  return {
    round: ['v0', 'v1', 'v2'].includes(merged.round) ? merged.round : DEFAULTS.round,
    wave: merged.wave ?? null,
    dryRun: merged.dryRun === true,
    verifyFixtures: merged.verifyFixtures === true,
    confirmPaidRun: merged.confirmPaidRun === true,
    maxPaidCalls: Number.isInteger(merged.maxPaidCalls) && merged.maxPaidCalls >= 0 ? merged.maxPaidCalls : DEFAULTS.maxPaidCalls,
    mcpUrl: typeof merged.mcpUrl === 'string' && merged.mcpUrl ? merged.mcpUrl : DEFAULT_MCP_URL,
    outDir: typeof merged.outDir === 'string' && merged.outDir ? merged.outDir : DEFAULTS.outDir,
    maxTurns: posInt(merged.maxTurns, DEFAULTS.maxTurns),
    timeoutMs: posInt(merged.timeoutMs, DEFAULTS.timeoutMs),
    escalationMaxTurns: posInt(merged.escalationMaxTurns, DEFAULTS.escalationMaxTurns),
  };
}

/* ------------------------------------------------------------------- MCP IO */

let rpcSeq = 0;

function parseToolResult(result) {
  if (!result || typeof result !== 'object') return result ?? null;
  if (Array.isArray(result.content)) {
    const text = result.content
      .filter(part => part && part.type === 'text' && typeof part.text === 'string')
      .map(part => part.text)
      .join('\n')
      .trim();
    if (text) {
      try {
        return JSON.parse(text);
      } catch {
        return { text, isError: result.isError === true };
      }
    }
    if (result.structuredContent && typeof result.structuredContent === 'object') return result.structuredContent;
    return result;
  }
  return result.structuredContent && typeof result.structuredContent === 'object' ? result.structuredContent : result;
}

export async function callMcpTool(mcpUrl, name, args = {}, timeoutMs = 60000) {
  rpcSeq += 1;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), Math.max(1000, timeoutMs));
  try {
    const response = await fetch(mcpUrl, {
      method: 'POST',
      headers: { 'content-type': 'application/json', accept: 'application/json' },
      body: JSON.stringify({ jsonrpc: '2.0', id: rpcSeq, method: 'tools/call', params: { name, arguments: args ?? {} } }),
      signal: controller.signal,
    });
    const raw = await response.text();
    let payload;
    try {
      payload = raw ? JSON.parse(raw) : {};
    } catch {
      payload = { raw };
    }
    if (payload?.error) throw new Error(`MCP ${name} error: ${sanitizeDiag(payload.error.message ?? payload.error, 400)}`);
    const parsed = parseToolResult(payload?.result ?? payload);
    if (payload?.result?.isError === true) {
      throw new Error(`MCP ${name} error: ${sanitizeDiag(parsed?.error ?? parsed?.text ?? JSON.stringify(parsed), 400)}`);
    }
    return parsed;
  } finally {
    clearTimeout(timer);
  }
}

/* ---------------------------------------------------------- job/verify glue */

function jobIdOf(res) {
  return res?.jobId ?? res?.job_id ?? res?.id ?? res?.job?.jobId ?? res?.job?.id ?? null;
}

function jobStatusOf(job) {
  return String(job?.status ?? job?.state ?? '').toLowerCase();
}

function isTerminal(job) {
  return Boolean(job && typeof job === 'object' && TERMINAL_STATUSES.has(jobStatusOf(job)));
}

function jobSucceeded(job) {
  return Boolean(job && typeof job === 'object' && job.ok !== false && job.success !== false && OK_STATUSES.has(jobStatusOf(job)));
}

function worktreeOf(job) {
  return job?.result?.worktree?.worktreePath ?? job?.result?.worktree?.path ?? job?.result?.worktreePath ?? job?.worktree?.worktreePath ?? job?.worktree?.path ?? job?.worktreePath ?? null;
}

function jobErrorText(job) {
  const parts = [];
  const push = value => {
    if (typeof value === 'string' && value.trim()) parts.push(value);
    else if (value && typeof value === 'object') parts.push(JSON.stringify(value));
  };
  for (const value of [job?.error, job?.errorMessage, job?.message, job?.failureReason, job?.result?.error, job?.result?.message]) {
    push(value);
  }
  if (typeof job?.result?.stderr === 'string') parts.push(job.result.stderr.slice(-2000));
  const status = jobStatusOf(job);
  if (status) parts.push(`status=${status}`);
  return parts.join('\n');
}

export function normalizeVerifyResult(res) {
  if (typeof res === 'boolean') return { passed: res, publicPassed: res, hiddenPassed: res, detail: '' };
  const raw = res && typeof res === 'object' ? res : {};
  const pickBool = (...keys) => {
    for (const key of keys) if (typeof raw[key] === 'boolean') return raw[key];
    return undefined;
  };
  const passed = pickBool('passed', 'ok', 'qualified', 'pass');
  const publicPassed = pickBool('publicPassed', 'publicOk', 'publicTestsPassed', 'publicTestsOk', 'public');
  const hiddenPassed = pickBool('hiddenPassed', 'hiddenOk', 'hiddenTestsPassed', 'hiddenTestsOk', 'hidden');
  const finalPassed = passed ?? (publicPassed === true && hiddenPassed === true);
  const detail = [raw.summary, raw.message, raw.stderr, raw.detail, raw.reason].filter(v => typeof v === 'string' && v.trim()).join('\n');
  return {
    passed: finalPassed === true,
    publicPassed: (publicPassed ?? finalPassed) === true,
    hiddenPassed: (hiddenPassed ?? finalPassed) === true,
    detail,
  };
}

/* -------------------------------------------------------------- git helpers */

function runGit(repoDir, args) {
  const res = spawnSync('git', ['-C', repoDir, ...args], { encoding: 'utf8' });
  return { status: res.status ?? 1, stdout: res.stdout ?? '', stderr: res.stderr ?? '' };
}

function gitHead(repoDir) {
  return runGit(repoDir, ['rev-parse', 'HEAD']).stdout.trim() || null;
}

function gitCommitAll(repoDir, message) {
  runGit(repoDir, ['add', '-A']);
  const res = runGit(repoDir, ['-c', 'user.name=axon-swarm-wave', '-c', 'user.email=swarm-wave@local', 'commit', '-m', message, '--no-verify']);
  return res.status === 0;
}

/* ------------------------------------------------------- wave/task plumbing */

function digestOf(manifest) {
  if (typeof manifest === 'string') return manifest;
  return manifest?.digest ?? manifest?.manifestDigest ?? manifest?.sha256 ?? null;
}

function tasksOf(spec) {
  if (Array.isArray(spec)) return spec;
  if (Array.isArray(spec?.tasks)) return spec.tasks;
  return [];
}

const taskIdOf = task => task?.id ?? task?.taskId ?? task?.task_id ?? 'unknown-task';
const stageOf = task => (Number.isFinite(Number(task?.stage)) ? Number(task.stage) : 1);

const CONTEXT_MAX_FILE_BYTES = 4096;
const CONTEXT_MAX_TOTAL_BYTES = 10240;
const REFERENCE_FILES_MAX = 8;

/** Paths that a writer may read but must never modify, ordered and deduplicated. */
export function readOnlyContextPaths(task, tasksById) {
  const paths = [];
  const seen = new Set();
  const excluded = new Set();
  const hidden = task?.hiddenTests;
  const hiddenPaths = Array.isArray(hidden) ? hidden : hidden && typeof hidden === 'object' ? Object.keys(hidden) : [];
  for (const rel of hiddenPaths) {
    if (typeof rel === 'string') excluded.add(rel);
  }
  for (const rel of Array.isArray(task?.ownedFiles) ? task.ownedFiles : []) {
    if (typeof rel === 'string') excluded.add(rel);
  }
  const push = value => {
    if (typeof value !== 'string') return;
    const rel = value.trim();
    if (!rel || seen.has(rel) || excluded.has(rel)) return;
    seen.add(rel);
    paths.push(rel);
  };
  for (const rel of Array.isArray(task?.publicTestFiles) ? task.publicTestFiles : []) push(rel);
  for (const depId of Array.isArray(task?.dependsOn) ? task.dependsOn : []) {
    const dep = tasksById?.get?.(depId);
    for (const rel of Array.isArray(dep?.ownedFiles) ? dep.ownedFiles : []) push(rel);
  }
  return paths;
}

function packReadOnlyContext(task, repoDir, tasksById) {
  const root = path.resolve(repoDir);
  const prefix = `${root}${path.sep}`;
  const sections = [];
  let totalBytes = 0;
  for (const rel of readOnlyContextPaths(task, tasksById)) {
    const abs = path.resolve(root, rel);
    if (!abs.startsWith(prefix)) continue;
    if (!existsSync(abs)) continue;
    let content;
    try {
      content = readFileSync(abs, 'utf8');
    } catch {
      continue;
    }
    const bytes = Buffer.byteLength(content, 'utf8');
    if (bytes > CONTEXT_MAX_FILE_BYTES) continue;
    if (totalBytes + bytes > CONTEXT_MAX_TOTAL_BYTES) continue;
    totalBytes += bytes;
    sections.push(`### ${rel}\n\`\`\`\n${content}\n\`\`\``);
  }
  if (!sections.length) return '';
  return `\n\n## Read-Only Reference Context (DO NOT MODIFY)\n\n${sections.join('\n\n')}`;
}

export function buildPrompt(task, repoDir = null, tasksById = null) {
  const base = typeof task?.prompt === 'string' ? task.prompt : '';
  const owned = Array.isArray(task?.ownedFiles) ? task.ownedFiles.join(', ') : '';
  const prompt = `${base}\n\n## Scope\nOnly modify these owned files: ${owned}\nRun the public verification command before finishing.`;
  if (typeof repoDir !== 'string' || !repoDir.trim()) return prompt;
  return `${prompt}${packReadOnlyContext(task, repoDir, tasksById)}`;
}

function newTaskRecord(task) {
  return {
    taskId: taskIdOf(task),
    stage: stageOf(task),
    ownedFiles: Array.isArray(task?.ownedFiles) ? [...task.ownedFiles] : [],
    fastPath: evaluateFastPath(task),
    qualified: false,
    firstPassQualified: false,
    escalated: false,
    retryCount: 0,
    escalationCount: 0,
    reworkCount: 0,
    paidCalls: 0,
    costCny: 0,
    tokens: emptyTokens(),
    skippedReason: null,
    qualifiedWorktreePath: null,
    qualifiedJobId: null,
    attempts: [],
  };
}

function attemptRecord({ slotId, tool, jobId, job, worktree, verification }) {
  return {
    slotId,
    model: SLOT_MODEL[slotId] ?? null,
    tool,
    jobId: jobId ?? null,
    status: jobStatusOf(job) || (jobSucceeded(job) ? 'succeeded' : 'failed'),
    succeeded: jobSucceeded(job),
    retryable: job?.retryable === true,
    worktreePath: worktree ?? null,
    verified: verification.passed === true,
    publicPassed: verification.publicPassed === true,
    hiddenPassed: verification.hiddenPassed === true,
    latencyMs: job?.result?.latencyMs ?? job?.latencyMs ?? null,
    queueWaitMs: job?.result?.queueWaitMs ?? job?.queueWaitMs ?? null,
    writerTurns: job?.result?.writerTurns ?? null,
    error: job?.error ?? null,
    diagnostic: sanitizeDiag(verification.detail || jobErrorText(job), 400),
  };
}

function knownWaveIds(deps) {
  try {
    const fn = deps.listWaveIds ?? listWaveIds;
    const ids = fn();
    return Array.isArray(ids) ? ids.filter(id => typeof id === 'string') : [];
  } catch {
    return [];
  }
}

function resolveWaveId(opts, deps) {
  const ids = knownWaveIds(deps);
  if (opts.wave) {
    if (ids.length && !ids.includes(opts.wave)) throw new Error(`Unknown --wave: ${opts.wave} (known: ${ids.join(', ')})`);
    return opts.wave;
  }
  if (!ids.length) throw new Error('No wave id available: pass --wave <waveId>');
  return ids[0];
}

function writeSummary(outDir, summary) {
  mkdirSync(outDir, { recursive: true });
  const outPath = path.join(outDir, 'summary.json');
  writeFileSync(outPath, `${JSON.stringify(summary, null, 2)}\n`, 'utf8');
  return outPath;
}

/* ------------------------------------------------------------ wave runner */

export async function runSwarmWave(options = {}, deps = {}) {
  const opts = normalizeOptions(options);
  if (!opts.dryRun && !opts.confirmPaidRun) {
    throw new Error('Refusing to run a paid swarm wave: pass --confirm-paid-run (or use --dry-run for the offline rehearsal).');
  }
  const call = deps.mcpCall ?? ((name, args, timeoutMs) => callMcpTool(opts.mcpUrl, name, args, timeoutMs));
  const verify = deps.verifyWaveTask ?? verifyWaveTask;
  const materialize = deps.materializeWaveRepo ?? materializeWaveRepo;
  const cleanup = deps.cleanupWaveRepo ?? cleanupWaveRepo;

  const startedMs = Date.now();
  const startedAtUtc = new Date(startedMs).toISOString();
  const waveId = resolveWaveId(opts, deps);
  const spec = (deps.getWaveSpec ?? getWaveSpec)(waveId);
  const manifest = (deps.computeWaveManifest ?? computeWaveManifest)(waveId);
  const manifestDigest = digestOf(manifest);
  const tasks = tasksOf(spec);
  let publicTestHashes = spec?.publicTestHashes ?? manifest?.publicTestHashes ?? null;

  const strongTokens = emptyTokens();
  const lowTokens = emptyTokens();
  const records = tasks.map(task => newTaskRecord(task));
  const stages = new Map();
  tasks.forEach((task, index) => {
    const key = stageOf(task);
    if (!stages.has(key)) stages.set(key, []);
    stages.get(key).push({ task, record: records[index] });
  });
  const stageKeys = [...stages.keys()].sort((a, b) => a - b);

  const state = {
    paidCallsMade: 0,
    consecutive5xx: 0,
    circuitBreakerTripped: false,
    circuitBreakerReason: null,
    estimatedCostCny: 0,
    retryCount: 0,
    escalationCount: 0,
    reworkCount: 0,
    conflictCount: 0,
    bisectionCount: 0,
    batchVerifyInvocations: 0,
  };
  let repoDir = null;
  let endedAtUtc = startedAtUtc;
  let wallClockMs = 0;

  const canPay = () => !state.circuitBreakerTripped && state.paidCallsMade < opts.maxPaidCalls;
  const trip = reason => {
    state.circuitBreakerTripped = true;
    state.circuitBreakerReason = reason;
  };
  const skipReason = () => (state.circuitBreakerTripped ? 'circuit_breaker' : 'max_paid_calls');

  const recordUsage = (slotId, usage, record, model) => {
    const tokens = tokensFromUsage(usage);
    addTokens(slotId === ESCALATION_SLOT ? strongTokens : lowTokens, tokens);
    const cost = estimateCostCny(model ?? SLOT_MODEL[slotId], usage);
    state.estimatedCostCny = round6(state.estimatedCostCny + cost);
    if (record) {
      addTokens(record.tokens, tokens);
      record.costCny = round6(record.costCny + cost);
    }
    return { tokens, cost };
  };

  const noteOutcome = job => {
    const signal = detectCircuitBreakerSignal(jobErrorText(job));
    if (signal === 'auth_401_403') {
      trip('auth_401_403');
      return;
    }
    if (signal === 'upstream_5xx') {
      state.consecutive5xx += 1;
      if (state.consecutive5xx >= 3) trip('upstream_5xx');
      return;
    }
    state.consecutive5xx = 0;
  };

  const waitForJob = async jobId => {
    const started = Date.now();
    let last = null;
    while (Date.now() - started < opts.timeoutMs + 90_000) {
      const chunk = Math.min(30000, Math.max(1000, opts.timeoutMs + 90_000 - (Date.now() - started)));
      const res = await call('axon_wait', { jobIds: [jobId], mode: 'any', timeoutMs: chunk }, chunk + 15000);
      if (Array.isArray(res?.ready)) {
        const readyEntry = res.ready.find(item => (item?.jobId ?? item?.job_id) === jobId);
        if (readyEntry) {
          last = readyEntry;
          if (isTerminal(readyEntry)) return readyEntry;
        } else {
          continue;
        }
      } else {
        const candidate = res?.job ?? res;
        if (candidate && typeof candidate === 'object') {
          last = candidate;
          if (isTerminal(candidate)) return candidate;
        }
      }
    }
    return { ...(last ?? {}), status: jobStatusOf(last) || 'timeout', timedOut: true };
  };

  const callAndWait = async (tool, args, slotId, record) => {
    if (!canPay()) return { skipped: true, reason: skipReason() };
    state.paidCallsMade += 1;
    if (record) record.paidCalls += 1;
    let job;
    let jobId = null;
    try {
      const res = await call(tool, args, opts.timeoutMs);
      jobId = jobIdOf(res);
      job = jobId ? await waitForJob(jobId) : res?.job ?? res ?? {};
      jobId = jobId ?? jobIdOf(job);
    } catch (error) {
      job = { status: 'failed', error: sanitizeDiag(error?.message ?? String(error)), retryable: false };
    }
    noteOutcome(job);
    recordUsage(slotId, job?.result?.usage ?? job?.usage, record, job?.result?.model ?? SLOT_MODEL[slotId]);
    return { job, jobId };
  };

  const verifyWorktree = async (job, task, worktree) => {
    if (!jobSucceeded(job) || !worktree) {
      return { passed: false, publicPassed: false, hiddenPassed: false, detail: jobSucceeded(job) ? 'no_worktree_path' : 'job_failed' };
    }
    return normalizeVerifyResult(await verify(worktree, task, publicTestHashes));
  };

  const runTask = async ({ task, record }) => {
    const tasksById = new Map(tasks.map(item => [taskIdOf(item), item]));
    // Native zero-read snapshots: paths only, contents are resolved server-side.
    const referenceFiles = readOnlyContextPaths(task, tasksById).slice(0, REFERENCE_FILES_MAX);
    const prompt = buildPrompt(task);
    const primary = await callAndWait('axon_dispatch', {
      role: 'writer',
      isolation: 'worktree',
      keepWorktree: true,
      keepFailedWorktree: true,
      slotId: PRIMARY_SLOT,
      maxCostTier: 'paid_low',
      workspaceKey: repoDir,
      ownedFiles: task.ownedFiles,
      ...(referenceFiles.length ? { referenceFiles } : {}),
      verifyCommand: task.publicVerifyCmd,
      timeoutMs: opts.timeoutMs,
      maxTurns: opts.maxTurns,
      prompt,
    }, PRIMARY_SLOT, record);
    if (primary.skipped) {
      record.skippedReason = primary.reason;
      return record;
    }
    const job = primary.job;
    const worktree = worktreeOf(job);
    const verification = await verifyWorktree(job, task, worktree);
    record.attempts.push(attemptRecord({ slotId: PRIMARY_SLOT, tool: 'axon_dispatch', jobId: primary.jobId, job, worktree, verification }));
    if (verification.passed) {
      record.qualified = true;
      record.firstPassQualified = true;
      record.qualifiedWorktreePath = worktree;
      record.qualifiedJobId = primary.jobId;
      return record;
    }
    if (!canPay()) {
      record.skippedReason = skipReason();
      return record;
    }
    state.retryCount += 1;
    state.escalationCount += 1;
    state.reworkCount += 1;
    record.retryCount += 1;
    record.escalationCount += 1;
    record.reworkCount += 1;
    record.escalated = true;
    const diagnostic = sanitizeDiag(verification.detail || jobErrorText(job) || 'attempt 1 failed independent verification', 800);
    const handoff = buildEscalationHandoff(verification);
    const failedWorktree = job?.failedWorktreePath ?? job?.result?.failedWorktreePath ?? null;
    const useRetry = job?.retryable === true && Boolean(failedWorktree);
    const escalation = useRetry
      ? await callAndWait('axon_retry', {
        jobId: primary.jobId ?? jobIdOf(job),
        slotId: ESCALATION_SLOT,
        excludeFailedSlot: true,
        maxCostTier: 'paid_low',
        maxTurns: opts.escalationMaxTurns,
        timeoutMs: opts.timeoutMs,
        hint: diagnostic,
        diagnostic: handoff,
      }, ESCALATION_SLOT, record)
      : await callAndWait('axon_dispatch', {
        role: 'writer',
        isolation: 'worktree',
        keepWorktree: true,
        slotId: ESCALATION_SLOT,
        maxCostTier: 'paid_low',
        workspaceKey: repoDir,
        ownedFiles: task.ownedFiles,
        ...(referenceFiles.length ? { referenceFiles } : {}),
        verifyCommand: task.publicVerifyCmd,
        timeoutMs: opts.timeoutMs,
        maxTurns: opts.escalationMaxTurns,
        prompt: `${prompt}\n\n## Previous Attempt Note\n${handoff}`,
      }, ESCALATION_SLOT, record);
    if (escalation.skipped) {
      record.skippedReason = escalation.reason;
      return record;
    }
    const escalatedJob = escalation.job;
    const escalatedWorktree = worktreeOf(escalatedJob);
    const escalatedVerify = await verifyWorktree(escalatedJob, task, escalatedWorktree);
    record.attempts.push(attemptRecord({
      slotId: ESCALATION_SLOT,
      tool: useRetry ? 'axon_retry' : 'axon_dispatch',
      jobId: escalation.jobId,
      job: escalatedJob,
      worktree: escalatedWorktree,
      verification: escalatedVerify,
    }));
    if (escalatedVerify.passed) {
      record.qualified = true;
      record.qualifiedWorktreePath = escalatedWorktree;
      record.qualifiedJobId = escalation.jobId;
    }
    return record;
  };

  const applyStage = async (stageNo, pairs) => {
    const applied = pairs.filter(pair => pair.record.qualified && pair.record.qualifiedWorktreePath);
    const items = applied.map(pair => ({
      worktreePath: pair.record.qualifiedWorktreePath,
      ownedFiles: pair.task.ownedFiles ?? [],
      jobId: pair.record.qualifiedJobId ?? null,
    }));
    if (!items.length) return;
    const verifyCommand = applied.map(pair => pair.task.publicVerifyCmd).filter(Boolean).join(' && ');
    let res;
    try {
      res = await call('axon_apply_batch', {
        workspaceKey: repoDir,
        items,
        expectedRepoHead: gitHead(repoDir),
        cleanupWorktrees: true,
        verifyCommand,
      }, opts.timeoutMs);
    } catch (error) {
      for (const pair of pairs) pair.record.batchError = sanitizeDiag(error?.message ?? String(error), 400);
      return;
    }
    state.batchVerifyInvocations += Number.isFinite(res?.verifyInvocations) ? res.verifyInvocations : 1;
    if (res?.bisected) state.bisectionCount += 1;
    const rejected = Array.isArray(res?.rejectedItems) ? res.rejectedItems : [];
    state.conflictCount += rejected.length;
    if (rejected.length) {
      const rejectedPaths = new Set(
        rejected.map(item => (typeof item === 'string' ? item : item?.worktreePath ?? item?.path)).filter(Boolean),
      );
      for (const pair of pairs) {
        if (rejectedPaths.has(pair.record.qualifiedWorktreePath)) {
          pair.record.qualified = false;
          pair.record.batchRejected = true;
          pair.record.qualifiedWorktreePath = null;
        }
      }
    }
    gitCommitAll(repoDir, `stage ${stageNo}`);
  };

  const runFixtureChecks = async () => {
    if (!opts.verifyFixtures) return;
    const materialized = await materialize(waveId);
    repoDir = materialized?.repoDir ?? materialized;
    publicTestHashes = materialized?.publicTestHashes ?? spec?.publicTestHashes ?? manifest?.publicTestHashes ?? null;
    for (const { task, record } of [...stages.values()].flat()) {
      const baseline = normalizeVerifyResult(await verify(repoDir, task, publicTestHashes));
      if (baseline.passed) throw new Error(`Baseline unexpectedly passed for ${taskIdOf(task)}`);
      record.baselineFailed = true;
    }
    for (const stageNo of stageKeys) {
      const pairs = stages.get(stageNo);
      for (const { task } of pairs) {
        if (typeof task.applyReferenceFix !== 'function') throw new Error(`Task ${taskIdOf(task)} is missing applyReferenceFix()`);
        await task.applyReferenceFix(repoDir);
      }
      gitCommitAll(repoDir, `stage ${stageNo} reference fix`);
      for (const { task, record } of pairs) {
        const after = normalizeVerifyResult(await verify(repoDir, task, publicTestHashes));
        if (!after.passed || !after.publicPassed || !after.hiddenPassed) {
          throw new Error(`Reference fix did not pass public+hidden tests for ${taskIdOf(task)}`);
        }
        record.referenceFixPassed = true;
        record.qualified = true;
      }
    }
  };

  try {
    if (opts.dryRun) {
      await runFixtureChecks();
    } else {
      const materialized = await materialize(waveId);
      repoDir = materialized?.repoDir ?? materialized;
      publicTestHashes = materialized?.publicTestHashes ?? spec?.publicTestHashes ?? manifest?.publicTestHashes ?? null;
      for (const stageNo of stageKeys) {
        const pairs = stages.get(stageNo);
        await Promise.all(pairs.map(pair => runTask(pair)));
        await applyStage(stageNo, pairs);
      }
    }
  } finally {
    if (repoDir) {
      try {
        await cleanup(repoDir);
      } catch (error) {
        // Cleanup is best effort and must never mask the run outcome.
      }
    }
    wallClockMs = Date.now() - startedMs;
    endedAtUtc = new Date(startedMs + wallClockMs).toISOString();
  }

  const qualified = records.filter(record => record.qualified);
  const totalTokens = {
    prompt: strongTokens.prompt + lowTokens.prompt,
    cached: strongTokens.cached + lowTokens.cached,
    completion: strongTokens.completion + lowTokens.completion,
    total: strongTokens.total + lowTokens.total,
  };
  const summary = {
    schemaVersion: 1,
    round: opts.round,
    waveId,
    manifestDigest,
    dryRun: opts.dryRun === true,
    startedAtUtc,
    endedAtUtc,
    gfgTokens: [...GFG_TOKENS],
    costBasis: 'estimated_gfg_1x_table',
    circuitBreakerTripped: state.circuitBreakerTripped,
    circuitBreakerReason: state.circuitBreakerReason,
    metrics: {
      taskCount: tasks.length,
      qualifiedCount: qualified.length,
      qualifiedRatePct: tasks.length ? Math.round((qualified.length / tasks.length) * 10000) / 100 : 0,
      firstPassQualifiedCount: qualified.filter(record => record.firstPassQualified).length,
      escalatedQualifiedCount: qualified.filter(record => record.escalated).length,
      wallClockMs,
      wallClockSec: Math.round(wallClockMs / 100) / 10,
      strongTokens,
      lowTokens,
      totalTokens,
      estimatedCostCny: state.estimatedCostCny,
      paidCallsMade: state.paidCallsMade,
      retryCount: state.retryCount,
      escalationCount: state.escalationCount,
      reworkCount: state.reworkCount,
      conflictCount: state.conflictCount,
      bisectionCount: state.bisectionCount,
      batchVerifyInvocations: state.batchVerifyInvocations,
    },
    tasks: records,
  };
  writeSummary(opts.outDir, summary);
  return summary;
}

/* ------------------------------------------------------------------- entry */

export async function main(argv = process.argv.slice(2)) {
  const opts = parseArgs(argv);
  const summary = await runSwarmWave(opts);
  process.stdout.write(`${JSON.stringify(summary, null, 2)}\n`);
  return summary;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => {
    process.stderr.write(`${sanitizeDiag(error?.stack ?? error?.message ?? String(error), 4000)}\n`);
    process.exitCode = 1;
  });
}
