// Axon Gen-2 one-command DGM evolution orchestrator (plan / evaluate / status).
// Zero external dependencies (Node.js built-ins only).

import { createHash } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { basename, extname, join } from 'node:path'

import {
  buildMutationTargetPack,
  isRefereeProtectedPath,
  loadArchive,
  loadFailuresFromJsonl,
  loadFailuresFromLedgerDb,
  normalizeRelPath,
  sampleParent,
} from './archive.mjs'
import { runEvolutionFunnel } from './funnel.mjs'
import { buildSomaEvolutionInput } from './soma-bridge.mjs'

export const VALID_DATA_KINDS = Object.freeze(['real', 'simulated', 'mixed'])

const VALID_DATA_KIND_SET = new Set(VALID_DATA_KINDS)
const DEFAULT_BASE_COMMIT = '0'.repeat(40)

const isPlainObject = v => typeof v === 'object' && v !== null && !Array.isArray(v)

function parseJsonFile(filePath, label) {
  if (!filePath || typeof filePath !== 'string') {
    throw new Error(`${label} path is required`)
  }
  if (!existsSync(filePath)) {
    throw new Error(`${label} not found: ${filePath}`)
  }
  try {
    return JSON.parse(readFileSync(filePath, 'utf8'))
  } catch (err) {
    throw new Error(`Invalid JSON in ${label} (${filePath}): ${err.message}`)
  }
}

function loadJsonArg(raw, label) {
  if (raw === undefined || raw === null || raw === '') return null
  if (typeof raw !== 'string') return raw
  if (existsSync(raw)) return parseJsonFile(raw, label)
  try {
    return JSON.parse(raw)
  } catch (err) {
    throw new Error(`Invalid JSON for ${label}: ${err.message}`)
  }
}

function resolveParentNode(parentNode) {
  if (!parentNode || typeof parentNode !== 'object') return null
  if (typeof parentNode.id === 'string' && parentNode.id.trim()) return parentNode
  if (parentNode.selected && typeof parentNode.selected.id === 'string') return parentNode.selected
  return null
}

function buildDeterministicCycleId({ seed, targetPath, baseCommit, candidateKind }) {
  const normPath = normalizeRelPath(targetPath)
  const rawSlug = basename(normPath, extname(normPath))
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '') || 'target'
  const safeSlug = rawSlug.slice(0, 24)
  const seedSlug = String(seed).replace(/[^a-zA-Z0-9_-]+/g, '').slice(0, 16) || '0'
  const digest = createHash('sha256')
    .update(`${seed}|${normPath}|${baseCommit}|${candidateKind}`, 'utf8')
    .digest('hex')
    .slice(0, 8)
  return `cycle-${seedSlug}-${safeSlug}-${digest}`
}

function validateDataKind(dataKind) {
  if (typeof dataKind !== 'string' || !VALID_DATA_KIND_SET.has(dataKind)) {
    throw new Error(
      `Invalid or missing dataKind: expected one of ${VALID_DATA_KINDS.join(' | ')} (got ${JSON.stringify(dataKind)})`
    )
  }
  return dataKind
}

function attachDataKind(report, dataKind, label) {
  if (report === undefined || report === null) return report
  if (!isPlainObject(report)) {
    throw new Error(`${label} must be a plain object when provided`)
  }
  if ('dataKind' in report && report.dataKind !== undefined && report.dataKind !== null) {
    if (report.dataKind !== dataKind) {
      throw new Error(
        `Conflicting dataKind on ${label}: report has '${report.dataKind}', expected '${dataKind}'`
      )
    }
    return { ...report }
  }
  return { ...report, dataKind }
}

function normalizeTagList(tags) {
  if (!Array.isArray(tags)) return []
  return [...new Set(tags.map(t => String(t).trim()).filter(Boolean))]
}

function formatBudgetLines(target) {
  const prod = target.prod_lines ?? 'unknown'
  const ceiling = target.budget_ceiling ?? 'unknown'
  const headroom = target.budget_headroom ?? 'unknown'
  const lines = [
    `- File budget: prod_lines=${prod}, budget_ceiling=${ceiling}, budget_headroom=${headroom}`,
  ]
  if (target.budgetDirective) {
    lines.push(`- Budget directive: ${target.budgetDirective}`)
  }
  return lines
}

// 1. Dispatch Prompt Builder

export function buildDispatchPrompt({
  target,
  parentNode = null,
  candidateKind = 'repair',
  cycleId = 'cycle-unspecified',
} = {}) {
  if (!target || typeof target.path !== 'string' || !target.path.trim()) {
    throw new Error('buildDispatchPrompt requires target.path')
  }
  const normPath = normalizeRelPath(target.path)
  if (isRefereeProtectedPath(normPath)) {
    throw new Error(`Cannot build dispatch prompt for referee-protected path: ${normPath}`)
  }

  const parent = resolveParentNode(parentNode)
  const invariants = Array.isArray(target.invariants) ? target.invariants.filter(Boolean) : []
  const signatures = Array.isArray(target.failureSignatures) ? target.failureSignatures.filter(Boolean) : []
  const fastVerify = target.fast_verify_cmd || '(no fast_verify_cmd specified in manifest)'

  const lines = [
    `# Axon Evolution Cycle Dispatch (${cycleId})`,
    '',
    `- Cycle ID: ${cycleId}`,
    `- Candidate kind: ${candidateKind}`,
    `- Target module: ${normPath}`,
    `- Parent lineage node: ${parent?.id ?? 'none (root)'}`,
    ...formatBudgetLines(target),
    `- Fast verify command: ${fastVerify}`,
    `- Protected invariants: ${invariants.length > 0 ? invariants.join(', ') : 'none listed'}`,
  ]

  if (signatures.length > 0) {
    lines.push(`- Recent failure signatures (${target.failureCount ?? signatures.length}): ${signatures.join(', ')}`)
  }

  lines.push(
    '',
    '## Hard Constraints',
    '- NEVER modify any referee-protected path (file_budget.rs, test_guard.rs, kani_proofs.rs, protocol_model_check.rs, verification/*.lean, check_code_health.py, file_budget.json, module_manifest.json, select.mjs, trial.mjs, or any hidden test files).',
    '- Do NOT run python inside the isolated worktree (and always set PYTHONDONTWRITEBYTECODE=1 / python -B externally to avoid __pycache__/*.pyc drift).',
    '- Keep all edits scoped to owned files and preserve total test count (no deleted or weakened assertions).'
  )

  if (candidateKind === 'repair') {
    lines.push(
      '- Failure-to-Regression ratchet: candidateKind is repair, so you MUST add >= 1 minimal regression test reproducing the failure (addedRegressionTests >= 1, afterTestCount >= beforeTestCount).'
    )
  }

  lines.push(
    '',
    '## Verification',
    `- Run fast verification offline (CARGO_NET_OFFLINE=true): ${fastVerify}`
  )

  return lines.join('\n')
}

function normalizePathList(raw) {
  const list = Array.isArray(raw) ? raw : typeof raw === 'string' ? [raw] : []
  const result = []
  for (const item of list) {
    if (typeof item !== 'string') continue
    for (const part of item.split(',')) {
      const trimmed = part.trim()
      if (trimmed) result.push(trimmed)
    }
  }
  return result
}

// 2. Plan Evolution Cycle

export function planEvolutionCycle({
  dbPath = null,
  failuresJsonlPath = null,
  somaFailurePaths = [],
  manifestPath,
  archivePath = null,
  baseCommit = DEFAULT_BASE_COMMIT,
  seed = 42,
  maxTargets = 10,
  candidateKind = 'repair',
  outDir = null,
  dryRun = false,
} = {}) {
  const manifest = parseJsonFile(manifestPath, 'manifest')
  const baseFailures = [
    ...(failuresJsonlPath ? loadFailuresFromJsonl(failuresJsonlPath) : []),
    ...(dbPath ? loadFailuresFromLedgerDb(dbPath) : []),
  ]
  const resolvedSomaPaths = normalizePathList(somaFailurePaths)
  const somaInput = resolvedSomaPaths.length > 0
    ? buildSomaEvolutionInput(resolvedSomaPaths, baseFailures)
    : null
  const failures = somaInput ? somaInput.failures : baseFailures
  const archiveNodes = archivePath && existsSync(archivePath) ? loadArchive(archivePath) : []

  const pack = buildMutationTargetPack({
    failures,
    manifest,
    archiveNodes,
    seed,
    maxTargets,
  })

  const eligibleTargets = pack.targets.filter(
    t => t && typeof t.path === 'string' && !isRefereeProtectedPath(t.path)
  )
  const selectedTarget = eligibleTargets[0] ?? null
  if (!selectedTarget) {
    throw new Error(
      `No eligible non-referee mutation target available (excluded referee paths: ${pack.excludedRefereePaths.length})`
    )
  }

  const resolvedBaseCommit = typeof baseCommit === 'string' && baseCommit.trim()
    ? baseCommit.trim()
    : DEFAULT_BASE_COMMIT
  const createdAtMs = Date.now()
  const cycleId = buildDeterministicCycleId({
    seed,
    targetPath: selectedTarget.path,
    baseCommit: resolvedBaseCommit,
    candidateKind,
  })
  const parentNode = pack.parentSample?.selected ?? null
  const dispatchPrompt = buildDispatchPrompt({
    target: selectedTarget,
    parentNode,
    candidateKind,
    cycleId,
  })

  let planPath = null
  const plan = {
    schemaVersion: 1,
    cycleId,
    createdAtMs,
    candidateKind,
    baseCommit: resolvedBaseCommit,
    seed,
    selectedTarget,
    parentNode,
    dispatchPrompt,
    excludedRefereePaths: pack.excludedRefereePaths,
    totalFailuresAnalyzed: pack.totalFailuresAnalyzed,
    candidatesPreview: eligibleTargets.slice(0, 5),
    planPath: null,
  }

  if (somaInput) {
    plan.somaLineageSummary = {
      files: resolvedSomaPaths,
      loadedEvents: somaInput.totalSomaEvents,
      invalidLines: somaInput.totalInvalidLines,
      clusterCount: somaInput.clusters.length,
    }
  }

  if (!dryRun && outDir) {
    mkdirSync(outDir, { recursive: true })
    planPath = join(outDir, 'cycle-plan.json')
    plan.planPath = planPath
    writeFileSync(planPath, `${JSON.stringify(plan, null, 2)}\n`, 'utf8')
  }

  return plan
}

// 3. Evaluate Evolution Cycle

export async function evaluateEvolutionCycle({
  plan = null,
  planPath = null,
  worktreePath = process.cwd(),
  changedFiles = [],
  archivePath = null,
  evidenceDir = null,
  manifestPath = null,
  candidateKind = null,
  dataKind,
  previousReport = null,
  candidateReport = null,
  testDelta = null,
  trialReportPath = null,
  cost = 0,
  steppingStoneTags = [],
  healthRunner = null,
  verifyRunner = null,
  l2Runner = null,
  allowMapStaleOnly = false,
  dryRun = false,
} = {}) {
  const resolvedDataKind = validateDataKind(dataKind)
  const resolvedPlan = plan ?? (planPath ? parseJsonFile(planPath, 'cycle plan') : null)
  if (!isPlainObject(resolvedPlan)) {
    throw new Error('evaluateEvolutionCycle requires a valid plan object or planPath')
  }

  const preparedPrevious = attachDataKind(previousReport, resolvedDataKind, 'previousReport')
  const preparedCandidate = attachDataKind(candidateReport, resolvedDataKind, 'candidateReport')

  const cycleId = String(resolvedPlan.cycleId || `cycle-${Date.now()}`)
  const parent = resolveParentNode(resolvedPlan.parentNode)
  const resolvedKind = candidateKind || resolvedPlan.candidateKind || 'repair'
  const targetModule = resolvedPlan.selectedTarget?.path
    ? normalizeRelPath(resolvedPlan.selectedTarget.path)
    : undefined
  const tags = normalizeTagList(steppingStoneTags)
  const proposalSummary = `Cycle ${cycleId} (${resolvedKind}) on ${targetModule ?? 'unknown'} [dataKind=${resolvedDataKind}]`

  const funnelResult = await runEvolutionFunnel({
    id: cycleId,
    parentId: parent?.id ?? null,
    baseCommit: resolvedPlan.baseCommit,
    targetModule,
    proposalSummary,
    changedFiles: Array.isArray(changedFiles) ? changedFiles : [],
    candidateKind: resolvedKind,
    cost,
    worktreePath,
    evidenceDir: evidenceDir ?? undefined,
    manifestPath: manifestPath ?? undefined,
    archivePath: dryRun ? null : archivePath,
    previousReport: preparedPrevious,
    candidateReport: preparedCandidate,
    testDelta,
    trialReportPath,
    steppingStoneGain: tags.length > 0,
    steppingStoneTags: tags,
    healthRunner,
    verifyRunner,
    l2Runner,
    allowMapStaleOnly: Boolean(allowMapStaleOnly),
  })

  return {
    schemaVersion: 1,
    cycleId,
    dataKind: resolvedDataKind,
    dryRun: Boolean(dryRun),
    ok: funnelResult.ok,
    stageReached: funnelResult.stageReached,
    status: funnelResult.status,
    archiveUpdated: !dryRun && Boolean(archivePath),
    funnelResult,
  }
}

// 4. Evolution Status Summary

export function summarizeEvolutionStatus({ archivePath = null, seed = 42 } = {}) {
  const nodes = archivePath && existsSync(archivePath) ? loadArchive(archivePath) : []
  const byStatus = {
    promoted: 0,
    archived: 0,
    rejected: 0,
    tamper_vetoed: 0,
  }
  let steppingStoneCount = 0
  let latestPromoted = null

  for (const node of nodes) {
    if (node.status in byStatus) {
      byStatus[node.status] += 1
    }
    if (Array.isArray(node.steppingStoneTags) && node.steppingStoneTags.length > 0) {
      steppingStoneCount += 1
    }
    if (node.status === 'promoted') {
      if (!latestPromoted || node.createdAtMs >= latestPromoted.createdAtMs) {
        latestPromoted = node
      }
    }
  }

  return {
    schemaVersion: 1,
    archivePath: archivePath || null,
    seed,
    totalNodes: nodes.length,
    byStatus,
    steppingStoneCount,
    latestPromoted,
    nextParentSample: nodes.length > 0 ? sampleParent(nodes, { seed }) : null,
  }
}

// 5. CLI Entrypoint

function parseCliArgs(argv) {
  const [command, ...rest] = argv
  const flags = {}
  for (let i = 0; i < rest.length; i++) {
    if (!rest[i].startsWith('--')) continue
    const key = rest[i].slice(2)
    const next = rest[i + 1]
    const value = next !== undefined && !next.startsWith('--') ? rest[++i] : true
    if (key === 'soma-failures') {
      if (!Array.isArray(flags[key])) flags[key] = []
      if (typeof value === 'string') flags[key].push(value)
    } else {
      flags[key] = value
    }
  }
  return { command, flags }
}

function parseSeedFlag(raw) {
  if (raw === undefined || raw === true) return 42
  return /^-?\d+$/.test(String(raw)) ? Number(raw) : String(raw)
}

function parseCsvFlag(raw) {
  if (typeof raw !== 'string') return []
  return raw.split(',').map(s => s.trim()).filter(Boolean)
}

async function runCli(argv) {
  const { command, flags } = parseCliArgs(argv)
  const seed = parseSeedFlag(flags.seed)
  const dryRun = Boolean(flags['dry-run'])

  if (command === 'plan') {
    const result = planEvolutionCycle({
      dbPath: typeof flags.db === 'string' ? flags.db : null,
      failuresJsonlPath: typeof flags['failures-jsonl'] === 'string' ? flags['failures-jsonl'] : null,
      somaFailurePaths: normalizePathList(flags['soma-failures']),
      manifestPath: typeof flags.manifest === 'string' ? flags.manifest : null,
      archivePath: typeof flags.archive === 'string' ? flags.archive : null,
      baseCommit: typeof flags['base-commit'] === 'string' ? flags['base-commit'] : DEFAULT_BASE_COMMIT,
      seed,
      maxTargets: flags['max-targets'] !== undefined ? Number(flags['max-targets']) : 10,
      candidateKind: typeof flags.kind === 'string' ? flags.kind : 'repair',
      outDir: typeof flags.out === 'string' ? flags.out : null,
      dryRun,
    })
    console.log(JSON.stringify(result, null, 2))
    return 0
  }

  if (command === 'evaluate') {
    const result = await evaluateEvolutionCycle({
      planPath: typeof flags.plan === 'string' ? flags.plan : null,
      worktreePath: typeof flags.worktree === 'string' ? flags.worktree : process.cwd(),
      changedFiles: parseCsvFlag(flags.changed),
      archivePath: typeof flags.archive === 'string' ? flags.archive : null,
      evidenceDir: typeof flags.evidence === 'string' ? flags.evidence : null,
      manifestPath: typeof flags.manifest === 'string' ? flags.manifest : null,
      candidateKind: typeof flags.kind === 'string' ? flags.kind : null,
      dataKind: typeof flags['data-kind'] === 'string' ? flags['data-kind'] : undefined,
      previousReport: loadJsonArg(flags.previous, 'previousReport'),
      candidateReport: loadJsonArg(flags.candidate, 'candidateReport'),
      testDelta: loadJsonArg(flags['test-delta'], 'testDelta'),
      trialReportPath: typeof flags['trial-report'] === 'string' ? flags['trial-report'] : null,
      cost: flags.cost !== undefined ? Number(flags.cost) : 0,
      steppingStoneTags: parseCsvFlag(flags['stepping-stone-tags']),
      dryRun,
    })
    console.log(JSON.stringify(result, null, 2))
    return result.status === 'promoted' || result.status === 'archived' ? 0 : 1
  }

  if (command === 'status') {
    const result = summarizeEvolutionStatus({
      archivePath: typeof flags.archive === 'string' ? flags.archive : null,
      seed,
    })
    console.log(JSON.stringify(result, null, 2))
    return 0
  }

  throw new Error(`Unknown command "${command ?? ''}". Expected: plan | evaluate | status`)
}

if (import.meta.main) {
  runCli(process.argv.slice(2))
    .then(code => process.exit(code))
    .catch(err => {
      console.log(JSON.stringify({ ok: false, error: err.message }, null, 2))
      process.exit(1)
    })
}
