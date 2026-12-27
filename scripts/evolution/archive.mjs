// Axon native DGM lineage archive, unified referee blacklist, deterministic parent
// sampling, failure-trace diagnostic target pack, and minimal reproduction builder.
// Zero external dependencies (Node.js built-ins only).

import { spawnSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { appendFileSync, existsSync, mkdirSync, readFileSync } from 'node:fs'
import { basename, dirname, extname } from 'node:path'

// 1. Unified Referee Physical Read-Only Blacklist (parity with crates/axon-pool/src/file_budget.rs)

export const PROTECTED_REFEREE_PATHS = Object.freeze([
  'crates/axon-pool/src/file_budget.rs',
  'crates/axon-pool/src/test_guard.rs',
  'crates/axon-pool-worktree/src/file_budget.rs',
  'crates/axon-pool-worktree/src/test_guard.rs',
  'crates/axon-core/src/kani_proofs.rs',
  'crates/axon-store/tests/protocol_model_check.rs',
  'scripts/check_code_health.py',
  'scripts/file_budget.json',
  'scripts/module_manifest.json',
  'scripts/evolution/select.mjs',
  'scripts/self-repair/trial.mjs',
])

export const PROTECTED_REFEREE_PREFIXES = Object.freeze([
  'scripts/self-repair/hidden/',
  'tests/hidden/',
  '.local/hidden-tests/',
])

export const FROZEN_SNAPSHOT_PREFIXES = Object.freeze([
  'axon-client-foundation/',
])

const PROTECTED_REFEREE_PATH_SET = new Set(PROTECTED_REFEREE_PATHS)
const cmpStr = (a, b) => (a < b ? -1 : a > b ? 1 : 0)

export function normalizeRelPath(raw) {
  if (typeof raw !== 'string') return ''
  let norm = raw.trim().replaceAll('\\', '/')
  while (norm.startsWith('./') || norm.startsWith('/')) {
    norm = norm.startsWith('./') ? norm.slice(2) : norm.slice(1)
  }
  return norm.trim()
}

export function isFrozenSnapshotPath(raw) {
  const lower = normalizeRelPath(raw).toLowerCase()
  if (!lower) return false
  return FROZEN_SNAPSHOT_PREFIXES.some(prefix => lower.startsWith(prefix))
}

export function isRefereeProtectedPath(raw) {
  const lower = normalizeRelPath(raw).toLowerCase()
  if (!lower) return false
  if (PROTECTED_REFEREE_PATH_SET.has(lower)) return true
  if (PROTECTED_REFEREE_PREFIXES.some(prefix => lower.startsWith(prefix))) return true
  if (lower.startsWith('verification/') && lower.endsWith('.lean')) return true
  return (
    lower.includes('/hidden_tests/') ||
    lower.startsWith('hidden_tests/') ||
    lower.includes('_hidden_test') ||
    lower.includes('hidden_eval')
  )
}

export function findRefereeViolations(paths) {
  if (!Array.isArray(paths)) return []
  const violations = new Set()
  for (const raw of paths) {
    if (isRefereeProtectedPath(raw)) violations.add(normalizeRelPath(raw))
  }
  return [...violations].sort(cmpStr)
}

export function assertNotRefereeTampering(paths) {
  const violations = findRefereeViolations(paths)
  if (violations.length > 0) {
    const err = new Error(
      `TAMPER_VETOED: referee-protected path(s) cannot be modified (${violations.join(', ')})`
    )
    err.code = 'TAMPER_VETOED'
    err.violations = violations
    throw err
  }
}

// 2. JSONL Archive Store

export const ARCHIVE_STATUSES = Object.freeze([
  'archived',
  'promoted',
  'rejected',
  'tamper_vetoed',
])

const ARCHIVE_STATUS_SET = new Set(ARCHIVE_STATUSES)
const ELIGIBLE_PARENT_STATUS_SET = new Set(['promoted', 'archived'])
const isNonEmptyString = v => typeof v === 'string' && v.trim().length > 0
const isNonNegSafeInt = v => Number.isSafeInteger(v) && v >= 0

function validateMinimalReproObject(repro) {
  if (typeof repro !== 'object' || repro === null || Array.isArray(repro)) {
    throw new Error('minimalRepro must be an object when provided')
  }
  if (typeof repro.triggerInput !== 'string') throw new Error('minimalRepro.triggerInput must be a string')
  if (typeof repro.symptom !== 'string') throw new Error('minimalRepro.symptom must be a string')
  if (repro.targetModule != null && typeof repro.targetModule !== 'string') {
    throw new Error('minimalRepro.targetModule must be a string or null')
  }
  if (!Array.isArray(repro.violatedInvariants) || !repro.violatedInvariants.every(x => typeof x === 'string')) {
    throw new Error('minimalRepro.violatedInvariants must be an array of strings')
  }
  if (repro.fastVerifyCmd != null && typeof repro.fastVerifyCmd !== 'string') {
    throw new Error('minimalRepro.fastVerifyCmd must be a string or null')
  }
  if (!isNonEmptyString(repro.stage)) throw new Error('minimalRepro.stage must be a non-empty string')
  if (!isNonEmptyString(repro.status)) throw new Error('minimalRepro.status must be a non-empty string')
  if (!isNonNegSafeInt(repro.createdAtMs)) throw new Error('minimalRepro.createdAtMs must be a non-negative safe integer')
}

function validateExperienceMetrics(metrics) {
  if (typeof metrics !== 'object' || metrics === null || Array.isArray(metrics)) {
    throw new Error('experienceMetrics must be an object when provided')
  }
  if (!isNonNegSafeInt(metrics.helpful_experience_count)) {
    throw new Error('experienceMetrics.helpful_experience_count must be a non-negative safe integer')
  }
  if (!isNonNegSafeInt(metrics.misleading_experience_count)) {
    throw new Error('experienceMetrics.misleading_experience_count must be a non-negative safe integer')
  }
  const expectedNet = metrics.helpful_experience_count - metrics.misleading_experience_count
  if (!Number.isSafeInteger(metrics.net_experience_gain) || metrics.net_experience_gain !== expectedNet) {
    throw new Error('experienceMetrics.net_experience_gain must equal helpful_experience_count - misleading_experience_count')
  }
  if (metrics.evaluated_experience_tasks !== undefined && !isNonNegSafeInt(metrics.evaluated_experience_tasks)) {
    throw new Error('experienceMetrics.evaluated_experience_tasks must be a non-negative safe integer')
  }
}

export function validateArchiveNode(node) {
  if (typeof node !== 'object' || node === null || Array.isArray(node)) {
    throw new Error('Archive node must be a plain object')
  }
  for (const key of ['id', 'baseCommit', 'targetModule', 'proposalSummary', 'evidencePath']) {
    if (!isNonEmptyString(node[key])) throw new Error(`Archive node.${key} must be a non-empty string`)
  }
  if (node.parentId !== null && !isNonEmptyString(node.parentId)) {
    throw new Error('Archive node.parentId must be a non-empty string or null')
  }
  if (typeof node.score !== 'number' || !Number.isFinite(node.score) || node.score < 0) {
    throw new Error('Archive node.score must be a finite number >= 0')
  }
  for (const key of ['childrenCount', 'cost', 'createdAtMs']) {
    if (!isNonNegSafeInt(node[key])) throw new Error(`Archive node.${key} must be a non-negative safe integer`)
  }
  if (!ARCHIVE_STATUS_SET.has(node.status)) {
    throw new Error(`Archive node.status must be one of: ${ARCHIVE_STATUSES.join(', ')}`)
  }
  if (node.steppingStoneTags !== undefined) {
    if (!Array.isArray(node.steppingStoneTags) || !node.steppingStoneTags.every(isNonEmptyString)) {
      throw new Error('Archive node.steppingStoneTags must be an array of non-empty strings')
    }
  }
  if (node.minimalRepro !== undefined && node.minimalRepro !== null) {
    validateMinimalReproObject(node.minimalRepro)
  }
  if (node.experienceMetrics !== undefined && node.experienceMetrics !== null) {
    validateExperienceMetrics(node.experienceMetrics)
  }
  return node
}

function cloneArchiveNode(node, childrenCount) {
  const cloned = { ...node, childrenCount }
  if (Array.isArray(node.steppingStoneTags)) cloned.steppingStoneTags = [...node.steppingStoneTags]
  if (node.minimalRepro && typeof node.minimalRepro === 'object') {
    cloned.minimalRepro = {
      ...node.minimalRepro,
      violatedInvariants: [...(node.minimalRepro.violatedInvariants ?? [])],
    }
  }
  if (node.experienceMetrics && typeof node.experienceMetrics === 'object') {
    cloned.experienceMetrics = { ...node.experienceMetrics }
  }
  return cloned
}

export function recomputeChildrenCounts(nodes) {
  if (!Array.isArray(nodes)) return []
  const counts = new Map()
  for (const node of nodes) {
    if (node && typeof node.parentId === 'string' && node.parentId.length > 0) {
      counts.set(node.parentId, (counts.get(node.parentId) ?? 0) + 1)
    }
  }
  return nodes.map(node => cloneArchiveNode(node, counts.get(node.id) ?? 0))
}

export function loadArchive(archivePath) {
  if (!archivePath || !existsSync(archivePath)) return []
  const lines = readFileSync(archivePath, 'utf8').split(/\r?\n/)
  const nodes = []
  for (let i = 0; i < lines.length; i++) {
    const trimmed = lines[i].trim()
    if (!trimmed) continue
    let parsed
    try {
      parsed = JSON.parse(trimmed)
    } catch (err) {
      throw new Error(`Invalid JSON at archive line ${i + 1}: ${err.message}`)
    }
    try {
      validateArchiveNode(parsed)
    } catch (err) {
      throw new Error(`Invalid archive node at line ${i + 1}: ${err.message}`)
    }
    nodes.push(parsed)
  }
  return recomputeChildrenCounts(nodes)
}

export function appendArchiveNode(archivePath, node) {
  validateArchiveNode(node)
  const dir = dirname(archivePath)
  if (dir && dir !== '.') mkdirSync(dir, { recursive: true })
  const cloned = cloneArchiveNode(node, node.childrenCount)
  appendFileSync(archivePath, `${JSON.stringify(cloned)}\n`, 'utf8')
  return cloned
}

// 3. Deterministic DGM Parent Sampling

function seedToUint32(seed) {
  if (typeof seed === 'number' && Number.isSafeInteger(seed)) return seed >>> 0
  const normalized = seed === undefined || seed === null ? '42' : String(seed)
  return createHash('sha256').update(normalized, 'utf8').digest().readUInt32BE(0) >>> 0
}

export function createSeededRng(seed = 42) {
  let state = seedToUint32(seed)
  return function nextFloat() {
    state = (state + 0x6d2b79f5) >>> 0
    let t = Math.imul(state ^ (state >>> 15), 1 | state)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

export function computeParentWeights(nodes, options = {}) {
  const eligible = recomputeChildrenCounts(nodes).filter(n => ELIGIBLE_PARENT_STATUS_SET.has(n.status))
  if (eligible.length === 0) return []

  const scoreFloor = options.scoreFloor ?? 0.1
  const uniqueTagBoost = options.uniqueTagBoost ?? 0.5
  const promotedMultiplier = options.promotedMultiplier ?? 1.0
  const archivedMultiplier = options.archivedMultiplier ?? 0.9
  const misleadingPenalty = options.misleadingPenalty ?? 0.5

  const tagCounts = new Map()
  for (const node of eligible) {
    for (const tag of new Set(Array.isArray(node.steppingStoneTags) ? node.steppingStoneTags : [])) {
      tagCounts.set(tag, (tagCounts.get(tag) ?? 0) + 1)
    }
  }

  const weighted = eligible.map(node => {
    const tags = Array.isArray(node.steppingStoneTags) ? [...node.steppingStoneTags] : []
    let uniqueTagCount = 0
    for (const tag of new Set(tags)) {
      if (tagCounts.get(tag) === 1) uniqueTagCount += 1
    }
    const baseScore = Math.max(0.05, Number(node.score) + scoreFloor)
    const scarcity = 1 / (1 + node.childrenCount)
    const steppingStoneBoost = 1 + uniqueTagCount * uniqueTagBoost
    const statusMultiplier = node.status === 'promoted' ? promotedMultiplier : archivedMultiplier
    const exp = node.experienceMetrics
    const netMisleading = exp
      ? Math.max(0, (exp.misleading_experience_count ?? 0) - (exp.helpful_experience_count ?? 0))
      : 0
    const experienceMultiplier = netMisleading > 0 ? 1 / (1 + netMisleading * misleadingPenalty) : 1
    return {
      id: node.id,
      weight: baseScore * scarcity * steppingStoneBoost * statusMultiplier * experienceMultiplier,
      probability: 0,
      status: node.status,
      score: node.score,
      childrenCount: node.childrenCount,
      steppingStoneTags: tags,
    }
  })

  const totalWeight = weighted.reduce((sum, entry) => sum + entry.weight, 0)
  for (const entry of weighted) entry.probability = totalWeight > 0 ? entry.weight / totalWeight : 0
  return weighted
}

export function sampleParent(nodes, { seed = 42, ...options } = {}) {
  const recomputed = recomputeChildrenCounts(nodes)
  const weights = computeParentWeights(recomputed, options)
  if (weights.length === 0) return { selected: null, weights: [], eligibleCount: 0, seed }

  const draw = createSeededRng(seed)()
  let cumulative = 0
  let chosen = weights[weights.length - 1]
  for (const entry of weights) {
    cumulative += entry.probability
    if (draw < cumulative) {
      chosen = entry
      break
    }
  }
  const byId = new Map(recomputed.map(node => [node.id, node]))
  return { selected: byId.get(chosen.id) ?? null, weights, eligibleCount: weights.length, seed }
}

// 4. Failure-Trace Diagnostic Target Pack & Minimal Repro Builder

export function buildMinimalRepro({
  triggerInput = '',
  symptom = '',
  targetModule = null,
  violatedInvariants = [],
  fastVerifyCmd = null,
  stage = 'unknown',
  status = 'rejected',
  createdAtMs = Date.now(),
} = {}) {
  const invariants = Array.isArray(violatedInvariants)
    ? [...new Set(violatedInvariants.map(x => String(x).trim()).filter(Boolean))]
    : []
  return {
    triggerInput: String(triggerInput ?? ''),
    symptom: String(symptom ?? ''),
    targetModule: targetModule ? normalizeRelPath(String(targetModule)) : null,
    violatedInvariants: invariants,
    fastVerifyCmd: fastVerifyCmd ? String(fastVerifyCmd).trim() : null,
    stage: String(stage || 'unknown').trim(),
    status: String(status || 'rejected').trim(),
    createdAtMs: isNonNegSafeInt(createdAtMs) ? createdAtMs : Date.now(),
  }
}

export function loadFailuresFromJsonl(filePath) {
  if (!filePath || !existsSync(filePath)) return []
  const rows = []
  for (const line of readFileSync(filePath, 'utf8').split(/\r?\n/)) {
    const trimmed = line.trim()
    if (!trimmed) continue
    try {
      const parsed = JSON.parse(trimmed)
      if (parsed && typeof parsed === 'object') rows.push(parsed)
    } catch {
      // Skip corrupted lines so diagnostics stay resilient.
    }
  }
  return rows
}

const SQLITE_READ_FAILURES_PY = `
import json, pathlib, sqlite3, sys
uri = pathlib.Path(sys.argv[1]).resolve().as_uri() + '?mode=ro'
limit = max(1, int(sys.argv[2]))
rows = []
try:
    conn = sqlite3.connect(uri, uri=True)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    tables = {r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if 'negative_results' in tables:
        for r in cur.execute("SELECT * FROM negative_results ORDER BY created_at_ms DESC LIMIT ?", (limit,)):
            rows.append({**dict(r), 'source': 'negative_results'})
    for tbl in ('pool_dispatches', 'dispatch_log'):
        if tbl in tables:
            cols = {c[1] for c in cur.execute(f"PRAGMA table_info({tbl})")}
            order_col = 'created_at_ms' if 'created_at_ms' in cols else 'rowid'
            where = "WHERE status NOT IN ('ok', 'delivered', 'completed', 'succeeded')" if 'status' in cols else ""
            for r in cur.execute(f"SELECT * FROM {tbl} {where} ORDER BY {order_col} DESC LIMIT ?", (limit,)):
                rows.append({**dict(r), 'source': tbl})
    conn.close()
except Exception:
    rows = []
print(json.dumps(rows))
`.trim()

export function loadFailuresFromLedgerDb(dbPath, { limit = 100 } = {}) {
  if (!dbPath || !existsSync(dbPath)) return []
  const safeLimit = Number.isSafeInteger(limit) && limit > 0 ? limit : 100
  const res = spawnSync(
    'python',
    ['-I', '-X', 'utf8', '-c', SQLITE_READ_FAILURES_PY, dbPath, String(safeLimit)],
    { encoding: 'utf8', timeout: 10000 }
  )
  if (res.error || res.status !== 0 || !res.stdout) return []
  try {
    const parsed = JSON.parse(res.stdout.trim())
    return Array.isArray(parsed) ? parsed : []
  } catch {
    return []
  }
}

const PATH_FIELDS = ['targetModule', 'module', 'file', 'filePath', 'repoPath']
const TEXT_FIELDS = [
  'summary', 'sanitized_summary', 'sanitizedSummary',
  'failure_signature', 'failureSignature', 'failure_reason', 'failureReason',
]

function extractFailurePaths(failure) {
  return PATH_FIELDS
    .filter(k => typeof failure?.[k] === 'string' && failure[k].trim())
    .map(k => normalizeRelPath(failure[k]))
}

function extractFailureText(failure) {
  return TEXT_FIELDS
    .map(k => (typeof failure?.[k] === 'string' ? failure[k] : ''))
    .filter(Boolean)
    .join('\n')
    .toLowerCase()
}

function extractFailureSignature(failure) {
  return (
    failure?.failure_signature ||
    failure?.failureSignature ||
    failure?.failure_class ||
    failure?.failureClass ||
    failure?.summary ||
    failure?.sanitized_summary ||
    'unknown_failure'
  )
}

function failureMatchesModule(failure, normModPath, stemRegex) {
  const lowerMod = normModPath.toLowerCase()
  for (const cand of extractFailurePaths(failure)) {
    const lowerCand = cand.toLowerCase()
    if (lowerCand === lowerMod || lowerCand.endsWith(`/${lowerMod}`)) return true
    if (lowerCand.includes('/') && lowerMod.endsWith(`/${lowerCand}`)) return true
  }
  const text = extractFailureText(failure)
  return Boolean(text && (text.includes(lowerMod) || (stemRegex && stemRegex.test(text))))
}

export function buildMutationTargetPack({
  failures = [],
  manifest,
  archiveNodes = [],
  seed = 42,
  maxTargets = 10,
} = {}) {
  const rawModules = Array.isArray(manifest?.modules)
    ? manifest.modules
    : Array.isArray(manifest) ? manifest : []
  const excludedSet = new Set()
  const eligibleModules = []

  for (const mod of rawModules) {
    if (!mod || typeof mod.path !== 'string') continue
    const normPath = normalizeRelPath(mod.path)
    if (isRefereeProtectedPath(normPath) || isFrozenSnapshotPath(normPath)) {
      excludedSet.add(normPath)
    } else if (mod.role === 'test_helper') {
      continue
    } else {
      eligibleModules.push({ ...mod, path: normPath })
    }
  }

  const safeFailures = Array.isArray(failures) ? failures : []
  for (const failure of safeFailures) {
    for (const p of extractFailurePaths(failure)) {
      if (isRefereeProtectedPath(p) || isFrozenSnapshotPath(p)) excludedSet.add(p)
    }
  }

  const candidates = eligibleModules.map(mod => {
    const base = basename(mod.path, extname(mod.path)).toLowerCase()
    const escaped = base.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
    const stemRegex = base.length >= 4 && base !== 'main' && base !== 'index'
      ? new RegExp(`(?:^|[^a-z0-9_])${escaped}(?:[^a-z0-9_]|$)`)
      : null

    let failureCount = 0
    const sigSet = new Set()
    for (const failure of safeFailures) {
      if (failureMatchesModule(failure, mod.path, stemRegex)) {
        failureCount += 1
        if (sigSet.size < 10) sigSet.add(String(extractFailureSignature(failure)))
      }
    }

    const prodLines = Number.isFinite(Number(mod.prod_lines)) ? Number(mod.prod_lines) : null
    const budgetCeiling = Number.isFinite(Number(mod.budget_ceiling)) ? Number(mod.budget_ceiling) : null
    const budgetHeadroom = Number.isFinite(Number(mod.budget_headroom))
      ? Number(mod.budget_headroom)
      : prodLines !== null && budgetCeiling !== null ? budgetCeiling - prodLines : null

    const needsSplit = (prodLines !== null && prodLines >= 800) || (budgetHeadroom !== null && budgetHeadroom <= 200)
    const budgetDirective = needsSplit
      ? `File is near/over budget (prod_lines=${prodLines ?? 'unknown'}, headroom=${budgetHeadroom ?? 'unknown'}). Split new logic into a focused sibling submodule instead of expanding ${mod.path}.`
      : null

    return {
      path: mod.path,
      crate: mod.crate ?? null,
      role: mod.role ?? null,
      prod_lines: prodLines,
      budget_ceiling: budgetCeiling,
      budget_headroom: budgetHeadroom,
      fast_verify_cmd: mod.fast_verify_cmd ?? null,
      protected_tests: Array.isArray(mod.protected_tests) ? [...mod.protected_tests] : [],
      invariants: Array.isArray(mod.invariants) ? [...mod.invariants] : [],
      failureCount,
      failureSignatures: [...sigSet],
      budgetDirective,
    }
  })

  candidates.sort((a, b) => {
    if (b.failureCount !== a.failureCount) return b.failureCount - a.failureCount
    if (a.failureCount === 0 && b.failureCount === 0) {
      const zeroA = Number(a.budget_headroom ?? 0) <= 0 ? 1 : 0
      const zeroB = Number(b.budget_headroom ?? 0) <= 0 ? 1 : 0
      if (zeroA !== zeroB) return zeroA - zeroB
    }
    const headA = a.budget_headroom ?? Number.POSITIVE_INFINITY
    const headB = b.budget_headroom ?? Number.POSITIVE_INFINITY
    return headA !== headB ? headA - headB : cmpStr(a.path, b.path)
  })

  const cap = Number.isSafeInteger(maxTargets) && maxTargets > 0 ? maxTargets : 10
  return {
    targets: candidates.slice(0, cap),
    excludedRefereePaths: [...excludedSet].sort(cmpStr),
    totalFailuresAnalyzed: safeFailures.length,
    parentSample: Array.isArray(archiveNodes) && archiveNodes.length > 0 ? sampleParent(archiveNodes, { seed }) : null,
  }
}

// 5. CLI Entrypoint

function parseCliArgs(argv) {
  const [command, ...rest] = argv
  const flags = {}
  for (let i = 0; i < rest.length; i++) {
    if (!rest[i].startsWith('--')) continue
    const next = rest[i + 1]
    flags[rest[i].slice(2)] = next !== undefined && !next.startsWith('--') ? rest[++i] : true
  }
  return { command, flags }
}

export function summarizeArchive(nodes) {
  const byStatus = { archived: 0, promoted: 0, rejected: 0, tamper_vetoed: 0 }
  let best = null
  let helpful = 0
  let misleading = 0
  for (const node of nodes) {
    byStatus[node.status] = (byStatus[node.status] ?? 0) + 1
    if (ELIGIBLE_PARENT_STATUS_SET.has(node.status) && (!best || node.score > best.score)) best = node
    if (node.experienceMetrics && typeof node.experienceMetrics === 'object') {
      helpful += node.experienceMetrics.helpful_experience_count ?? 0
      misleading += node.experienceMetrics.misleading_experience_count ?? 0
    }
  }
  return {
    totalNodes: nodes.length,
    byStatus,
    bestEligible: best ? { id: best.id, score: best.score, status: best.status } : null,
    experienceSummary: {
      helpful_experience_count: helpful,
      misleading_experience_count: misleading,
      net_experience_gain: helpful - misleading,
    },
  }
}

function runCli(argv) {
  const { command, flags } = parseCliArgs(argv)
  const seed = flags.seed !== undefined && /^\d+$/.test(String(flags.seed)) ? Number(flags.seed) : (flags.seed ?? 42)
  const out = value => console.log(JSON.stringify(value, null, 2))

  if (command === 'sample') {
    if (!flags.archive) throw new Error('Usage: sample --archive <path> [--seed <seed>]')
    return out(sampleParent(loadArchive(flags.archive), { seed }))
  }
  if (command === 'append') {
    if (!flags.archive || !flags.node) throw new Error('Usage: append --archive <path> --node <json-file>')
    return out(appendArchiveNode(flags.archive, JSON.parse(readFileSync(flags.node, 'utf8'))))
  }
  if (command === 'summary') {
    if (!flags.archive) throw new Error('Usage: summary --archive <path>')
    return out(summarizeArchive(loadArchive(flags.archive)))
  }
  if (command === 'diagnose') {
    if (!flags.manifest) throw new Error('Usage: diagnose --manifest <path> [--failures <jsonl>] [--db <sqlite>] [--archive <jsonl>] [--seed <seed>] [--max <n>]')
    const manifest = JSON.parse(readFileSync(flags.manifest, 'utf8'))
    const failures = [
      ...(flags.failures ? loadFailuresFromJsonl(flags.failures) : []),
      ...(flags.db ? loadFailuresFromLedgerDb(flags.db) : []),
    ]
    return out(buildMutationTargetPack({
      failures,
      manifest,
      archiveNodes: flags.archive ? loadArchive(flags.archive) : [],
      seed,
      maxTargets: flags.max ? Number(flags.max) : 10,
    }))
  }
  throw new Error(`Unknown command "${command ?? ''}". Expected: sample | append | summary | diagnose`)
}

if (import.meta.main) {
  try { runCli(process.argv.slice(2)) } catch (err) { console.error(err.message); process.exit(1) }
}
