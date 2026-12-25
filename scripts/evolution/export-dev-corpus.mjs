// Read-only exporter converting Axon pool.db dispatch_log + negative_results into a strictly
// isolated `dev_regression` corpus. Hard-blocks writing into or contaminating hidden/unseen eval sets.
// Zero external dependencies (Node.js built-ins + stdlib python3 -I -B -X utf8 for sqlite ro).

import { spawnSync } from 'node:child_process'
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { isRefereeProtectedPath, normalizeRelPath } from './archive.mjs'

const SECRET_RE = /(?:sk-[A-Za-z0-9_-]{16,}|ghp_[A-Za-z0-9]{20,}|AIza[0-9A-Za-z_-]{20,}|Bearer\s+[A-Za-z0-9._-]{16,})/g

const READ_POOL_DB_PY = `
import json, pathlib, sqlite3, sys
uri = pathlib.Path(sys.argv[1]).resolve().as_uri() + '?mode=ro'
limit = max(1, int(sys.argv[2]))
out = {'dispatches': [], 'negatives': []}
conn = sqlite3.connect(uri, uri=True)
conn.row_factory = sqlite3.Row
cur = conn.cursor()
tables = {r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'")}
if 'dispatch_log' in tables:
    cols = {c[1] for c in cur.execute("PRAGMA table_info(dispatch_log)")}
    wanted = [c for c in (
        'request_id','slot_id','family','model','cost_tier','status',
        'prompt_tokens','cached_prompt_tokens','completion_tokens','total_tokens',
        'latency_ms','queue_wait_ms','worktree_ms','llm_wait_ms','verify_ms','teardown_ms',
        'error_code','failure_class','failure_reason','failure_signature',
        'verification_outcome','prefix_hash','prefix_bytes',
        'logical_task_id','task_profile_key','created_at_ms','finished_at_ms'
    ) if c in cols]
    order_col = 'created_at_ms' if 'created_at_ms' in cols else 'rowid'
    sql = f"SELECT {','.join(wanted)} FROM dispatch_log ORDER BY {order_col} DESC LIMIT ?"
    out['dispatches'] = [dict(r) for r in cur.execute(sql, (limit,))]
if 'negative_results' in tables:
    cols = {c[1] for c in cur.execute("PRAGMA table_info(negative_results)")}
    wanted = [c for c in (
        'id','run_id','logical_task_id','repo_baseline','patch_sha256',
        'failure_stage','failure_class','failure_signature','sanitized_summary',
        'slot_id','created_at_ms'
    ) if c in cols]
    order_col = 'created_at_ms' if 'created_at_ms' in cols else 'rowid'
    sql = f"SELECT {','.join(wanted)} FROM negative_results ORDER BY {order_col} DESC LIMIT ?"
    out['negatives'] = [dict(r) for r in cur.execute(sql, (limit,))]
conn.close()
print(json.dumps(out))
`.trim()

export function isEvalIsolationForbiddenOutput(outPath) {
  const norm = normalizeRelPath(outPath).toLowerCase()
  if (!norm) return true
  if (isRefereeProtectedPath(norm)) return true
  return (
    norm.includes('/hidden/') ||
    norm.startsWith('hidden/') ||
    norm.includes('/hidden-') ||
    norm.includes('hidden-tests') ||
    norm.includes('/unseen/') ||
    norm.startsWith('unseen/') ||
    norm.includes('unseen_') ||
    norm.includes('unseen-')
  )
}

export function assertSafeDevOutputPath(outPath) {
  if (isEvalIsolationForbiddenOutput(outPath)) {
    throw new Error(`refused to write dev_regression corpus into protected/hidden/unseen path: ${outPath}`)
  }
}

function redactInline(value) {
  if (typeof value !== 'string') return value
  return value.replace(SECRET_RE, '[REDACTED]')
}

function normalizeManifest(raw) {
  const taskIds = new Set()
  const pathPrefixes = []
  if (raw && typeof raw === 'object') {
    for (const id of [...(raw.taskIds ?? []), ...(raw.logicalTaskIds ?? []), ...(raw.frozenTaskIds ?? [])]) {
      if (typeof id === 'string' && id.trim()) taskIds.add(id.trim().toLowerCase())
    }
    for (const p of [...(raw.paths ?? []), ...(raw.forbiddenPaths ?? [])]) {
      const norm = normalizeRelPath(p).toLowerCase()
      if (norm) pathPrefixes.push(norm)
    }
  }
  return { taskIds, pathPrefixes }
}

function rowMatchesHidden(row, manifest) {
  const candidates = [
    row?.logical_task_id,
    row?.task_profile_key,
    row?.request_id,
  ].filter(v => typeof v === 'string' && v.trim()).map(v => v.trim().toLowerCase())
  for (const c of candidates) {
    if (manifest.taskIds.has(c)) return true
    if (c.includes('hidden') || c.includes('unseen')) return true
  }
  const textBlob = `${row?.failure_signature ?? ''}\n${row?.sanitized_summary ?? ''}`.toLowerCase()
  for (const p of manifest.pathPrefixes) {
    if (p && textBlob.includes(p)) return true
  }
  return false
}

function rowTouchesProtectedPath(row) {
  const text = `${row?.failure_signature ?? ''}\n${row?.sanitized_summary ?? ''}`
  const tokens = text.split(/[\s'"`(),:;]+/)
  for (const tok of tokens) {
    if ((tok.includes('/') || tok.includes('\\')) && isRefereeProtectedPath(tok)) {
      return true
    }
  }
  return false
}

export function filterAndBuildDevCorpus(rawData, { hiddenManifest = null } = {}) {
  const manifest = normalizeManifest(hiddenManifest)
  const records = []
  const summary = {
    split: 'dev_regression',
    eligibleForFinalEval: false,
    totalExported: 0,
    dispatchesExported: 0,
    negativesExported: 0,
    excludedHiddenOverlap: 0,
    excludedProtected: 0,
    verificationCounts: {
      verified_ok: 0,
      verify_failed: 0,
      reward_tamper: 0,
      rollback_failed: 0,
      unverified: 0,
    },
    withFailureSignature: 0,
    withPrefixHash: 0,
  }

  for (const r of rawData?.dispatches ?? []) {
    if (rowMatchesHidden(r, manifest)) {
      summary.excludedHiddenOverlap += 1
      continue
    }
    if (rowTouchesProtectedPath(r)) {
      summary.excludedProtected += 1
      continue
    }
    const outcome = typeof r.verification_outcome === 'string' && r.verification_outcome
      ? r.verification_outcome
      : 'unverified'
    summary.verificationCounts[outcome] = (summary.verificationCounts[outcome] ?? 0) + 1
    if (r.failure_signature) summary.withFailureSignature += 1
    if (r.prefix_hash) summary.withPrefixHash += 1
    summary.dispatchesExported += 1
    records.push({
      source: 'dispatch_log',
      split: 'dev_regression',
      eligibleForFinalEval: false,
      requestId: r.request_id ?? null,
      logicalTaskId: r.logical_task_id ?? null,
      taskProfileKey: r.task_profile_key ?? null,
      slotId: r.slot_id ?? null,
      family: r.family ?? null,
      model: r.model ?? null,
      costTier: r.cost_tier ?? null,
      status: r.status ?? null,
      verificationOutcome: outcome,
      failureClass: r.failure_class ?? null,
      failureReason: r.failure_reason ?? null,
      failureSignature: redactInline(r.failure_signature ?? null),
      prefixHash: r.prefix_hash ?? null,
      prefixBytes: r.prefix_bytes ?? 0,
      promptTokens: r.prompt_tokens ?? null,
      cachedPromptTokens: r.cached_prompt_tokens ?? null,
      completionTokens: r.completion_tokens ?? null,
      latencyMs: r.latency_ms ?? 0,
      queueWaitMs: r.queue_wait_ms ?? 0,
      worktreeMs: r.worktree_ms ?? 0,
      llmWaitMs: r.llm_wait_ms ?? 0,
      verifyMs: r.verify_ms ?? 0,
      teardownMs: r.teardown_ms ?? 0,
      createdAtMs: r.created_at_ms ?? null,
    })
  }

  for (const r of rawData?.negatives ?? []) {
    if (rowMatchesHidden(r, manifest)) {
      summary.excludedHiddenOverlap += 1
      continue
    }
    if (rowTouchesProtectedPath(r)) {
      summary.excludedProtected += 1
      continue
    }
    if (r.failure_signature) summary.withFailureSignature += 1
    summary.negativesExported += 1
    records.push({
      source: 'negative_results',
      split: 'dev_regression',
      eligibleForFinalEval: false,
      logicalTaskId: r.logical_task_id ?? null,
      repoBaseline: r.repo_baseline ?? null,
      patchSha256: r.patch_sha256 ?? null,
      failureStage: r.failure_stage ?? null,
      failureClass: r.failure_class ?? null,
      failureSignature: redactInline(r.failure_signature ?? null),
      sanitizedSummary: redactInline(r.sanitized_summary ?? null),
      slotId: r.slot_id ?? null,
      createdAtMs: r.created_at_ms ?? null,
    })
  }

  summary.totalExported = records.length
  return { records, summary }
}

export function exportDevCorpus({ dbPath, outPath, hiddenManifestPath = null, limit = 5000 }) {
  assertSafeDevOutputPath(outPath)
  if (!existsSync(dbPath)) {
    throw new Error(`pool database not found: ${dbPath}`)
  }
  const safeLimit = Number.isSafeInteger(limit) && limit > 0 ? limit : 5000
  const res = spawnSync(
    'python',
    ['-I', '-B', '-X', 'utf8', '-c', READ_POOL_DB_PY, resolve(dbPath), String(safeLimit)],
    { encoding: 'utf8', timeout: 15000 },
  )
  if (res.error || res.status !== 0) {
    throw new Error(`failed to read pool db read-only: ${res.stderr || res.error?.message || res.status}`)
  }
  const rawData = JSON.parse(res.stdout.trim())
  const hiddenManifest = hiddenManifestPath && existsSync(hiddenManifestPath)
    ? JSON.parse(readFileSync(hiddenManifestPath, 'utf8'))
    : null
  const { records, summary } = filterAndBuildDevCorpus(rawData, { hiddenManifest })
  const absOut = resolve(outPath)
  mkdirSync(dirname(absOut), { recursive: true })
  const jsonl = records.map(rec => JSON.stringify(rec)).join('\n') + (records.length ? '\n' : '')
  writeFileSync(absOut, jsonl, 'utf8')
  const summaryPath = `${absOut}.summary.json`
  writeFileSync(summaryPath, JSON.stringify(summary, null, 2) + '\n', 'utf8')
  return { outPath: absOut, summaryPath, summary }
}

function parseArgs(argv) {
  const opts = { limit: 5000, hiddenManifestPath: null, dbPath: null, outPath: null }
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i]
    if (a === '--db') opts.dbPath = argv[++i]
    else if (a === '--out') opts.outPath = argv[++i]
    else if (a === '--hidden-manifest') opts.hiddenManifestPath = argv[++i]
    else if (a === '--limit') opts.limit = Number.parseInt(argv[++i], 10)
  }
  return opts
}

const isCli = process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href
if (isCli) {
  const opts = parseArgs(process.argv.slice(2))
  if (!opts.dbPath || !opts.outPath) {
    console.error('usage: node scripts/evolution/export-dev-corpus.mjs --db <pool.db> --out <dev.jsonl> [--hidden-manifest <json>] [--limit N]')
    process.exit(2)
  }
  try {
    const result = exportDevCorpus(opts)
    console.log(JSON.stringify({ ok: true, ...result }))
  } catch (err) {
    console.error(JSON.stringify({ ok: false, error: err.message }))
    process.exit(1)
  }
}
