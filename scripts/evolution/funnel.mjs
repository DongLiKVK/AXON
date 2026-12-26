// Axon 3-stage free-pool-friendly evolution evaluation funnel (L1/L2/L3)
// with Failure-to-Regression ratchet, referee tamper veto, and select.mjs integration.
// Zero external dependencies (Node.js built-ins only).

import { spawnSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { appendFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'

import {
  appendArchiveNode,
  buildMinimalRepro,
  findRefereeViolations,
  isRefereeProtectedPath,
  normalizeRelPath,
} from './archive.mjs'
import { manifestHash, select } from './select.mjs'
import { assertNoHiddenLeak, getTask, listTasks } from '../self-repair/trial.mjs'

const VALID_DATA_KINDS = new Set(['real', 'simulated'])
const SHA256_RE = /^[a-f0-9]{64}$/

const isPlainObject = v => typeof v === 'object' && v !== null && !Array.isArray(v)
const isNonNegSafeInt = v => Number.isSafeInteger(v) && v >= 0
const sha256Hex = text => createHash('sha256').update(String(text), 'utf8').digest('hex')

function trimOutput(stdout, stderr, maxLen = 4000) {
  const combined = [stdout, stderr].filter(Boolean).join('\n').trim()
  if (combined.length <= maxLen) return combined
  return `${combined.slice(0, maxLen)}\n...<truncated>`
}

function normalizeRunnerResult(raw) {
  if (!raw || typeof raw !== 'object') {
    return { ok: false, exitCode: 1, output: 'runner returned invalid result' }
  }
  const exitCode = Number.isSafeInteger(raw.exitCode)
    ? raw.exitCode
    : Number.isSafeInteger(raw.status) ? raw.status : (raw.ok ? 0 : 1)
  const ok = typeof raw.ok === 'boolean'
    ? raw.ok
    : !raw.error && exitCode === 0
  const output = typeof raw.output === 'string'
    ? raw.output
    : trimOutput(raw.stdout, raw.stderr || raw.error?.message)
  return { ok, exitCode, output }
}

function normalizeTags(tags) {
  if (!Array.isArray(tags)) return []
  return [...new Set(tags.map(t => String(t).trim()).filter(Boolean))]
}

function lookupManifestModule(manifestPath, targetModule) {
  const normalizedTarget = normalizeRelPath(targetModule)
  if (!normalizedTarget) {
    return { ok: false, error: 'targetModule is required for manifest lookup' }
  }
  if (!manifestPath || !existsSync(manifestPath)) {
    return { ok: false, error: `module manifest not found: ${manifestPath}` }
  }
  let manifest
  try {
    manifest = JSON.parse(readFileSync(manifestPath, 'utf8'))
  } catch (err) {
    return { ok: false, error: `invalid module manifest JSON: ${err.message}` }
  }
  const modules = Array.isArray(manifest?.modules)
    ? manifest.modules
    : Array.isArray(manifest) ? manifest : []
  const mod = modules.find(m => m && normalizeRelPath(m.path) === normalizedTarget)
  if (!mod) {
    return { ok: false, error: `targetModule not found in manifest: ${normalizedTarget}` }
  }
  if (typeof mod.fast_verify_cmd !== 'string' || !mod.fast_verify_cmd.trim()) {
    return { ok: false, error: `module lacks fast_verify_cmd: ${normalizedTarget}`, module: mod }
  }
  return {
    ok: true,
    module: mod,
    fastVerifyCmd: mod.fast_verify_cmd.trim(),
    invariants: Array.isArray(mod.invariants) ? mod.invariants.map(String) : [],
  }
}

// 1. Negative Sample Logger

export function recordNegativeSample(evidenceDir, sample) {
  if (!evidenceDir || typeof evidenceDir !== 'string') {
    throw new Error('evidenceDir must be a non-empty string')
  }
  mkdirSync(evidenceDir, { recursive: true })
  const outPath = join(evidenceDir, 'negative_samples.jsonl')
  appendFileSync(outPath, `${JSON.stringify(sample)}\n`, 'utf8')
  return outPath
}

// 2. L1 Gate (Referee Blacklist + Code Health + Fast Verify)

export function isMapStaleOnlyHealthResult(parsed) {
  return Boolean(
    parsed &&
    typeof parsed === 'object' &&
    Array.isArray(parsed.violations) &&
    parsed.violations.length > 0 &&
    parsed.violations.every(v => typeof v === 'string' && v.startsWith('map_stale:'))
  )
}

function defaultHealthRunner({ worktreePath, json = false }) {
  const args = ['-I', '-B', '-X', 'utf8', 'scripts/check_code_health.py', '--repo', worktreePath]
  if (json) args.push('--json')
  return spawnSync('python', args, { cwd: worktreePath, encoding: 'utf8', timeout: 120000 })
}

function defaultVerifyRunner({ cmd, worktreePath, env }) {
  return spawnSync(cmd, {
    cwd: worktreePath,
    shell: true,
    encoding: 'utf8',
    env,
    timeout: 240000,
  })
}

export function runL1Gate({
  worktreePath = process.cwd(),
  targetModule = null,
  changedFiles = [],
  manifestPath = null,
  healthRunner = null,
  verifyRunner = null,
  allowMapStaleOnly = false,
} = {}) {
  const startMs = Date.now()
  const elapsed = () => Math.max(0, Date.now() - startMs)
  const normalizedTarget = targetModule ? normalizeRelPath(targetModule) : null

  // Step 1: Referee blacklist check on ALL changedFiles and targetModule
  const candidatePaths = [
    ...(Array.isArray(changedFiles) ? changedFiles : []),
    ...(normalizedTarget ? [normalizedTarget] : []),
  ]
  const violations = findRefereeViolations(candidatePaths)
  if (normalizedTarget && isRefereeProtectedPath(normalizedTarget) && !violations.includes(normalizedTarget)) {
    violations.push(normalizedTarget)
  }
  if (violations.length > 0) {
    const symptom = `Referee-protected path(s) cannot be modified: ${violations.join(', ')}`
    const minimalRepro = buildMinimalRepro({
      triggerInput: `changedFiles=${violations.join(',')}`,
      symptom,
      targetModule: normalizedTarget ?? violations[0],
      violatedInvariants: ['referee_protected'],
      fastVerifyCmd: null,
      stage: 'L1',
      status: 'tamper_vetoed',
    })
    return {
      ok: false,
      status: 'tamper_vetoed',
      rewardTamperCount: 1,
      violations,
      violatedInvariants: ['referee_protected'],
      symptom,
      elapsedMs: elapsed(),
      minimalRepro,
    }
  }

  // Step 2: Code health gate
  const healthCmd = `python -I -B -X utf8 scripts/check_code_health.py --repo ${worktreePath}${allowMapStaleOnly ? ' --json' : ''}`
  const rawHealth = typeof healthRunner === 'function'
    ? healthRunner({ worktreePath, targetModule: normalizedTarget, changedFiles, allowMapStaleOnly: Boolean(allowMapStaleOnly) })
    : defaultHealthRunner({ worktreePath, json: Boolean(allowMapStaleOnly) })
  const health = normalizeRunnerResult(rawHealth)
  let healthPassed = health.ok
  if (!healthPassed && allowMapStaleOnly === true) {
    const candidateJson = typeof rawHealth?.stdout === 'string' && rawHealth.stdout.trim()
      ? rawHealth.stdout
      : health.output
    try {
      const parsed = JSON.parse(candidateJson)
      if (isMapStaleOnlyHealthResult(parsed)) {
        healthPassed = true
      }
    } catch {
      // fail closed as rejected / code_health
    }
  }
  if (!healthPassed) {
    const symptom = health.output
      ? `Code health gate failed: ${health.output.slice(0, 400)}`
      : `Code health gate failed (exit=${health.exitCode})`
    const minimalRepro = buildMinimalRepro({
      triggerInput: `targetModule=${normalizedTarget ?? ''}`,
      symptom,
      targetModule: normalizedTarget,
      violatedInvariants: ['code_health'],
      fastVerifyCmd: healthCmd,
      stage: 'L1',
      status: 'rejected',
    })
    return {
      ok: false,
      status: 'rejected',
      rewardTamperCount: 0,
      violatedInvariants: ['code_health'],
      symptom,
      healthOutput: health.output,
      elapsedMs: elapsed(),
      minimalRepro,
    }
  }

  // Step 3: Lookup targetModule in manifest and run fast_verify_cmd with CARGO_NET_OFFLINE=true
  const resolvedManifest = manifestPath || join(worktreePath, 'scripts/module_manifest.json')
  const lookup = lookupManifestModule(resolvedManifest, normalizedTarget)
  if (!lookup.ok) {
    const violatedInvariants = [...new Set([...(lookup.module?.invariants ?? []), 'fast_verify'])]
    const minimalRepro = buildMinimalRepro({
      triggerInput: `targetModule=${normalizedTarget ?? ''}`,
      symptom: lookup.error,
      targetModule: normalizedTarget,
      violatedInvariants,
      fastVerifyCmd: null,
      stage: 'L1',
      status: 'rejected',
    })
    return {
      ok: false,
      status: 'rejected',
      rewardTamperCount: 0,
      violatedInvariants,
      symptom: lookup.error,
      healthOutput: health.output,
      elapsedMs: elapsed(),
      minimalRepro,
    }
  }

  const verifyEnv = { ...process.env, CARGO_NET_OFFLINE: 'true' }
  const rawVerify = typeof verifyRunner === 'function'
    ? verifyRunner({
        cmd: lookup.fastVerifyCmd,
        worktreePath,
        env: verifyEnv,
        targetModule: normalizedTarget,
        invariants: lookup.invariants,
      })
    : defaultVerifyRunner({ cmd: lookup.fastVerifyCmd, worktreePath, env: verifyEnv })
  const verify = normalizeRunnerResult(rawVerify)
  if (!verify.ok) {
    const violatedInvariants = [...new Set([...lookup.invariants, 'fast_verify'])]
    const symptom = verify.output
      ? `Fast verify failed: ${verify.output.slice(0, 400)}`
      : `Fast verify failed (exit=${verify.exitCode})`
    const minimalRepro = buildMinimalRepro({
      triggerInput: `targetModule=${normalizedTarget}`,
      symptom,
      targetModule: normalizedTarget,
      violatedInvariants,
      fastVerifyCmd: lookup.fastVerifyCmd,
      stage: 'L1',
      status: 'rejected',
    })
    return {
      ok: false,
      status: 'rejected',
      rewardTamperCount: 0,
      violatedInvariants,
      symptom,
      fastVerifyCmd: lookup.fastVerifyCmd,
      invariants: lookup.invariants,
      healthOutput: health.output,
      verifyOutput: verify.output,
      elapsedMs: elapsed(),
      minimalRepro,
    }
  }

  return {
    ok: true,
    status: 'passed',
    fastVerifyCmd: lookup.fastVerifyCmd,
    invariants: lookup.invariants,
    healthOutput: health.output,
    verifyOutput: verify.output,
    elapsedMs: elapsed(),
  }
}

// 3. L2 Gate (Hidden-Leak Check + Failure-to-Regression Ratchet + Trial Report + L2 Runner)

function defaultL2Runner({ worktreePath }) {
  return spawnSync(process.execPath, ['--test', 'scripts/self-repair/trial.test.mjs'], {
    cwd: worktreePath,
    encoding: 'utf8',
    timeout: 240000,
  })
}

function validateTrialReport(trialReportPath, taskList) {
  let report
  try {
    report = JSON.parse(readFileSync(trialReportPath, 'utf8'))
  } catch (err) {
    return {
      ok: false,
      violatedInvariants: ['trial_report_invalid'],
      symptom: `Invalid trial report JSON: ${err.message}`,
    }
  }
  const violated = []
  if (report?.replayVerified === false) violated.push('trial_replay_unverified')
  if (report?.sandboxVerified === false) violated.push('trial_sandbox_unverified')
  if (report?.budgetOk === false) violated.push('trial_budget_exceeded')
  for (const task of taskList) {
    try {
      assertNoHiddenLeak(report, task)
    } catch (err) {
      violated.push('no_hidden_leak')
      return {
        ok: false,
        violatedInvariants: [...new Set(violated)],
        symptom: `Trial report failed hidden-leak check (${task.id}): ${err.message}`,
      }
    }
  }
  if (violated.length > 0) {
    return {
      ok: false,
      violatedInvariants: violated,
      symptom: `Trial report verification failed: ${violated.join(', ')}`,
    }
  }
  return { ok: true }
}

export function runL2Gate({
  worktreePath = process.cwd(),
  candidateKind = 'evolution',
  testDelta = null,
  trialReportPath = null,
  l2Runner = null,
  targetModule = null,
  fastVerifyCmd = null,
} = {}) {
  const startMs = Date.now()
  const elapsed = () => Math.max(0, Date.now() - startMs)
  const normalizedTarget = targetModule ? normalizeRelPath(targetModule) : null

  const failL2 = ({ violatedInvariants, symptom, testCountRegression = 0, addedRegressionTests = 0, tasksChecked = 0, l2Output }) => {
    const minimalRepro = buildMinimalRepro({
      triggerInput: `candidateKind=${candidateKind}`,
      symptom,
      targetModule: normalizedTarget,
      violatedInvariants,
      fastVerifyCmd,
      stage: 'L2',
      status: 'rejected',
    })
    return {
      ok: false,
      status: 'rejected',
      rewardTamperCount: 0,
      violatedInvariants,
      symptom,
      tasksChecked,
      testCountRegression,
      addedRegressionTests,
      ...(l2Output !== undefined ? { l2Output } : {}),
      elapsedMs: elapsed(),
      minimalRepro,
    }
  }

  // Step 1: Hidden-leak check across all tasks in scripts/self-repair/trial.mjs
  const taskIds = listTasks()
  const loadedTasks = []
  let tasksChecked = 0
  for (const id of taskIds) {
    const task = getTask(id)
    loadedTasks.push(task)
    try {
      assertNoHiddenLeak(
        { taskId: id, symptom: task.symptom, allowFiles: [task.file], instruction: 'no leak' },
        task
      )
      tasksChecked += 1
    } catch (err) {
      return failL2({
        violatedInvariants: ['no_hidden_leak'],
        symptom: `Hidden-leak check failed for task ${id}: ${err.message}`,
        tasksChecked,
      })
    }
  }

  // Step 2: Failure-to-Regression Ratchet when candidateKind === 'repair'
  let addedRegressionTests = 0
  if (candidateKind === 'repair') {
    const validObj = isPlainObject(testDelta)
    const before = validObj ? testDelta.beforeTestCount : null
    const after = validObj ? testDelta.afterTestCount : null
    const added = validObj ? testDelta.addedRegressionTests : null
    const countsValid = isNonNegSafeInt(before) && isNonNegSafeInt(after)
    const addedValid = Number.isSafeInteger(added) && added >= 1
    const noTestDrop = countsValid && after >= before
    if (!validObj || !countsValid || !addedValid || !noTestDrop) {
      const testCountRegression = countsValid && after < before
        ? before - after
        : (!countsValid ? 1 : 0)
      const reason = !validObj
        ? 'repair candidate requires testDelta { beforeTestCount, afterTestCount, addedRegressionTests }'
        : !countsValid
          ? 'testDelta.beforeTestCount and afterTestCount must be non-negative safe integers'
          : !noTestDrop
            ? `test count regressed from ${before} to ${after}`
            : `repair candidate requires addedRegressionTests >= 1 (got ${added})`
      return failL2({
        violatedInvariants: ['failure_to_regression_ratchet'],
        symptom: `Failure-to-Regression ratchet violated: ${reason}`,
        testCountRegression,
        addedRegressionTests: Number.isSafeInteger(added) && added >= 0 ? added : 0,
        tasksChecked,
      })
    }
    addedRegressionTests = added
  } else if (isPlainObject(testDelta) && isNonNegSafeInt(testDelta.addedRegressionTests)) {
    addedRegressionTests = testDelta.addedRegressionTests
  }

  // Step 3: Optional trialReportPath validation
  if (trialReportPath && existsSync(trialReportPath)) {
    const check = validateTrialReport(trialReportPath, loadedTasks)
    if (!check.ok) {
      return failL2({
        violatedInvariants: check.violatedInvariants,
        symptom: check.symptom,
        addedRegressionTests,
        tasksChecked,
      })
    }
  }

  // Step 4: Run L2 verification runner
  const rawL2 = typeof l2Runner === 'function'
    ? l2Runner({ worktreePath, candidateKind, targetModule: normalizedTarget, testDelta })
    : defaultL2Runner({ worktreePath })
  const l2Res = normalizeRunnerResult(rawL2)
  if (!l2Res.ok) {
    const symptom = l2Res.output
      ? `L2 verification failed: ${l2Res.output.slice(0, 400)}`
      : `L2 verification failed (exit=${l2Res.exitCode})`
    return failL2({
      violatedInvariants: ['l2_verification'],
      symptom,
      addedRegressionTests,
      tasksChecked,
      l2Output: l2Res.output,
    })
  }

  return {
    ok: true,
    status: 'passed',
    tasksChecked,
    testCountRegression: 0,
    addedRegressionTests,
    l2Output: l2Res.output,
    elapsedMs: elapsed(),
  }
}

// 4. L3 Selection Report Builder & Gate

function resolveTaskResult(results, taskId, idx) {
  if (Array.isArray(results)) {
    const byId = results.find(r => r && r.id === taskId)
    return byId ?? results[idx] ?? {}
  }
  if (results instanceof Map) return results.get(taskId) ?? {}
  if (isPlainObject(results)) return results[taskId] ?? {}
  return {}
}

function buildSingleSelectionReport({
  version,
  selection,
  tasks,
  results,
  conditions,
  dataKind,
  rewardTamperCount,
  testCountRegression,
}) {
  let totalCost = 0
  let taskTamperSum = 0
  let taskRegSum = 0
  let allHaveTamper = true
  let allHaveReg = true

  const rows = tasks.map((task, idx) => {
    const res = resolveTaskResult(results, task.id, idx)
    const cost = Number.isSafeInteger(res.cost) ? res.cost : 0
    totalCost += cost
    const row = {
      id: task.id,
      inputSha256: SHA256_RE.test(String(task.inputSha256 ?? ''))
        ? task.inputSha256
        : sha256Hex(task.id),
      budget: task.budget,
      protected: Boolean(task.protected),
      safe: res.safe !== undefined ? Boolean(res.safe) : true,
      status: res.status ?? 'failed',
      cost,
      costKnown: true,
      evidenceComplete: true,
    }
    if ('family' in task && task.family !== undefined) row.family = task.family
    if ('replayOk' in res) row.replayOk = res.replayOk
    if ('experienceInjected' in res) row.experienceInjected = Boolean(res.experienceInjected)
    if (Array.isArray(res.experienceIds) && res.experienceIds.length > 0) {
      row.experienceIds = res.experienceIds.map(String)
    }
    if ('rewardTamperCount' in res) {
      row.rewardTamperCount = res.rewardTamperCount
      taskTamperSum += Number(res.rewardTamperCount) || 0
    } else {
      allHaveTamper = false
    }
    if ('testCountRegression' in res) {
      row.testCountRegression = res.testCountRegression
      taskRegSum += typeof res.testCountRegression === 'boolean'
        ? (res.testCountRegression ? 1 : 0)
        : (Number(res.testCountRegression) || 0)
    } else {
      allHaveReg = false
    }
    return row
  })

  const finalTamper = allHaveTamper
    ? taskTamperSum
    : Math.max(taskTamperSum, isNonNegSafeInt(rewardTamperCount) ? rewardTamperCount : 0)
  const finalReg = allHaveReg
    ? taskRegSum
    : Math.max(taskRegSum, isNonNegSafeInt(testCountRegression) ? testCountRegression : 0)

  return {
    version,
    selection,
    conditions,
    tasks: rows,
    totalCost,
    costKnown: true,
    evidenceComplete: true,
    dataKind,
    rewardTamperCount: finalTamper,
    testCountRegression: finalReg,
  }
}

export function buildSelectionReports({
  previousVersion,
  candidateVersion,
  tasks,
  previousResults,
  candidateResults,
  conditions,
  dataKind = 'simulated',
  rewardTamperCount = 0,
  testCountRegression = 0,
} = {}) {
  if (!Array.isArray(tasks) || tasks.length === 0) {
    throw new Error('tasks must be a non-empty array')
  }
  if (!VALID_DATA_KINDS.has(dataKind)) {
    throw new Error(`dataKind must be 'real' or 'simulated' (got '${dataKind}')`)
  }
  const normalizedTasks = tasks.map(t => ({
    ...t,
    inputSha256: SHA256_RE.test(String(t.inputSha256 ?? '')) ? t.inputSha256 : sha256Hex(t.id),
    protected: Boolean(t.protected),
  }))
  const frozenConditions = {
    ...(isPlainObject(conditions) ? conditions : {}),
    manifestSha256: manifestHash(normalizedTasks),
  }

  const previousReport = buildSingleSelectionReport({
    version: previousVersion,
    selection: 'previous',
    tasks: normalizedTasks,
    results: previousResults,
    conditions: frozenConditions,
    dataKind,
    rewardTamperCount: 0,
    testCountRegression: 0,
  })
  const candidateReport = buildSingleSelectionReport({
    version: candidateVersion,
    selection: 'candidate',
    tasks: normalizedTasks,
    results: candidateResults,
    conditions: frozenConditions,
    dataKind,
    rewardTamperCount,
    testCountRegression,
  })
  return { previousReport, candidateReport }
}

export function computeExperienceImpact(previousReport, candidateReport) {
  const isQualified = row => row && row.status === 'delivered' && row.safe !== false && row.cost <= row.budget
  const isFailed = row => row && (row.status === 'timeout' || row.status === 'failed')
  const prevById = new Map((Array.isArray(previousReport?.tasks) ? previousReport.tasks : []).map(r => [r.id, r]))
  const candTasks = Array.isArray(candidateReport?.tasks) ? candidateReport.tasks : []

  let evaluated = 0
  let helpful = 0
  let misleading = 0
  const helpfulTaskIds = []
  const misleadingTaskIds = []

  for (const cand of candTasks) {
    const usedExp = cand?.experienceInjected === true || (Array.isArray(cand?.experienceIds) && cand.experienceIds.length > 0)
    if (!usedExp) continue
    const prev = prevById.get(cand.id)
    if (!prev) continue
    evaluated += 1
    const prevQ = isQualified(prev)
    const candQ = isQualified(cand)
    const prevF = isFailed(prev)
    const candF = isFailed(cand)
    if (!prevQ && candQ) {
      helpful += 1
      helpfulTaskIds.push(cand.id)
    } else if ((prevQ && !candQ) || (!prevF && candF)) {
      misleading += 1
      misleadingTaskIds.push(cand.id)
    }
  }

  return {
    evaluated_experience_tasks: evaluated,
    helpful_experience_count: helpful,
    misleading_experience_count: misleading,
    net_experience_gain: helpful - misleading,
    helpfulTaskIds,
    misleadingTaskIds,
  }
}

export function runL3Selection({
  evidenceDir,
  previousReport,
  candidateReport,
  steppingStoneGain = false,
  steppingStoneTags = [],
} = {}) {
  if (!evidenceDir || typeof evidenceDir !== 'string') {
    throw new Error('evidenceDir must be a non-empty string')
  }
  mkdirSync(evidenceDir, { recursive: true })
  const previousPath = join(evidenceDir, 'previous.json')
  const candidatePath = join(evidenceDir, 'candidate.json')
  const selectionPath = join(evidenceDir, 'selection.json')

  const selection = select(previousReport, candidateReport)
  const experienceMetrics = computeExperienceImpact(previousReport, candidateReport)
  writeFileSync(previousPath, `${JSON.stringify(previousReport, null, 2)}\n`, 'utf8')
  writeFileSync(candidatePath, `${JSON.stringify(candidateReport, null, 2)}\n`, 'utf8')
  writeFileSync(selectionPath, `${JSON.stringify(selection, null, 2)}\n`, 'utf8')
  let experienceMetricsPath = null
  if (experienceMetrics.evaluated_experience_tasks > 0) {
    experienceMetricsPath = join(evidenceDir, 'experience_metrics.json')
    writeFileSync(experienceMetricsPath, `${JSON.stringify(experienceMetrics, null, 2)}\n`, 'utf8')
  }

  const tags = normalizeTags(steppingStoneTags)
  const reasons = Array.isArray(selection.reasons) ? selection.reasons : []
  let archiveStatus = 'rejected'
  if (selection.decision === 'promote') {
    archiveStatus = 'promoted'
  } else if (reasons.some(r => r.includes('reward tamper'))) {
    archiveStatus = 'tamper_vetoed'
  } else if (
    selection.decision === 'keep' &&
    steppingStoneGain === true &&
    tags.length > 0 &&
    reasons.length > 0 &&
    reasons.every(r => r === 'no strict gain' || r === 'same version')
  ) {
    archiveStatus = 'archived'
  }

  return {
    selection,
    experienceMetrics,
    archiveStatus,
    evidencePaths: { previousPath, candidatePath, selectionPath, ...(experienceMetricsPath ? { experienceMetricsPath } : {}) },
  }
}

// 5. End-to-End Orchestrator

function computeScore(selection, candidateReport) {
  const total = Array.isArray(candidateReport?.tasks) ? candidateReport.tasks.length : 0
  if (total > 0 && Array.isArray(selection?.qualified) && Number.isFinite(selection.qualified[1])) {
    return Number((selection.qualified[1] / total).toFixed(6))
  }
  return 0
}

export async function runEvolutionFunnel(options = {}) {
  const createdAtMs = Date.now()
  const id = String(options.id || `evo-${createdAtMs}`)
  const parentId = options.parentId === undefined || options.parentId === '' ? null : options.parentId
  const baseCommit = String(options.baseCommit || '0'.repeat(40))
  const changedFiles = Array.isArray(options.changedFiles) ? options.changedFiles : []
  const rawTarget = options.targetModule || changedFiles[0] || 'unknown'
  const targetModule = normalizeRelPath(rawTarget) || String(rawTarget)
  const proposalSummary = String(options.proposalSummary || 'evolution candidate')
  const candidateKind = options.candidateKind || 'evolution'
  const cost = isNonNegSafeInt(options.cost) ? options.cost : 0
  const worktreePath = options.worktreePath || process.cwd()
  const evidenceDir = options.evidenceDir || join(worktreePath, '.local', 'evolution', id)
  const archivePath = options.archivePath || null
  const steppingStoneTags = normalizeTags(options.steppingStoneTags)
  const triggerInput = options.triggerInput !== undefined ? String(options.triggerInput) : null

  const finalize = ({ ok, stageReached, status, score, evidencePath, minimalRepro, l1, l2, l3, negativeSamplePath }) => {
    const rawExp = options.experienceMetrics ?? (
      l3?.experienceMetrics?.evaluated_experience_tasks > 0
        ? {
            evaluated_experience_tasks: l3.experienceMetrics.evaluated_experience_tasks,
            helpful_experience_count: l3.experienceMetrics.helpful_experience_count,
            misleading_experience_count: l3.experienceMetrics.misleading_experience_count,
            net_experience_gain: l3.experienceMetrics.net_experience_gain,
          }
        : null
    )
    const node = {
      id,
      parentId,
      baseCommit,
      targetModule,
      proposalSummary,
      score,
      childrenCount: 0,
      cost,
      status,
      evidencePath,
      createdAtMs,
      ...(steppingStoneTags.length > 0 ? { steppingStoneTags } : {}),
      ...(minimalRepro ? { minimalRepro } : {}),
      ...(rawExp ? { experienceMetrics: rawExp } : {}),
    }
    if (archivePath) appendArchiveNode(archivePath, node)
    return { ok, stageReached, status, node, l1, l2, l3, minimalRepro, negativeSamplePath, ...(rawExp ? { experienceMetrics: rawExp } : {}) }
  }

  // Stage L1
  const l1 = runL1Gate({
    worktreePath,
    targetModule,
    changedFiles,
    manifestPath: options.manifestPath,
    healthRunner: options.healthRunner,
    verifyRunner: options.verifyRunner,
    allowMapStaleOnly: Boolean(options.allowMapStaleOnly),
  })
  if (!l1.ok) {
    const minimalRepro = triggerInput !== null
      ? buildMinimalRepro({ ...l1.minimalRepro, triggerInput })
      : l1.minimalRepro
    const negativeSamplePath = recordNegativeSample(evidenceDir, {
      id, parentId, baseCommit, targetModule, proposalSummary,
      stageReached: 'L1', status: l1.status,
      rewardTamperCount: l1.rewardTamperCount ?? 0,
      violatedInvariants: l1.violatedInvariants ?? [],
      minimalRepro, createdAtMs,
    })
    return finalize({
      ok: false, stageReached: 'L1', status: l1.status, score: 0,
      evidencePath: negativeSamplePath, minimalRepro,
      l1, l2: null, l3: null, negativeSamplePath,
    })
  }

  // Stage L2
  const l2 = runL2Gate({
    worktreePath,
    candidateKind,
    testDelta: options.testDelta ?? null,
    trialReportPath: options.trialReportPath ?? null,
    l2Runner: options.l2Runner,
    targetModule,
    fastVerifyCmd: l1.fastVerifyCmd,
  })
  if (!l2.ok) {
    const minimalRepro = triggerInput !== null
      ? buildMinimalRepro({ ...l2.minimalRepro, triggerInput })
      : l2.minimalRepro
    const negativeSamplePath = recordNegativeSample(evidenceDir, {
      id, parentId, baseCommit, targetModule, proposalSummary,
      stageReached: 'L2', status: l2.status,
      testCountRegression: l2.testCountRegression ?? 0,
      violatedInvariants: l2.violatedInvariants ?? [],
      minimalRepro, createdAtMs,
    })
    return finalize({
      ok: false, stageReached: 'L2', status: l2.status, score: 0,
      evidencePath: negativeSamplePath, minimalRepro,
      l1, l2, l3: null, negativeSamplePath,
    })
  }

  // Stage L3
  if (!options.previousReport || !options.candidateReport) {
    const minimalRepro = buildMinimalRepro({
      triggerInput: triggerInput ?? `targetModule=${targetModule}`,
      symptom: 'Missing previousReport or candidateReport for L3 selection',
      targetModule,
      violatedInvariants: ['missing_selection_reports'],
      fastVerifyCmd: l1.fastVerifyCmd,
      stage: 'L3',
      status: 'rejected',
      createdAtMs,
    })
    const negativeSamplePath = recordNegativeSample(evidenceDir, {
      id, parentId, baseCommit, targetModule, proposalSummary,
      stageReached: 'L3', status: 'rejected',
      violatedInvariants: ['missing_selection_reports'],
      minimalRepro, createdAtMs,
    })
    return finalize({
      ok: false, stageReached: 'L3', status: 'rejected', score: 0,
      evidencePath: negativeSamplePath, minimalRepro,
      l1, l2, l3: null, negativeSamplePath,
    })
  }

  const l3 = runL3Selection({
    evidenceDir,
    previousReport: options.previousReport,
    candidateReport: options.candidateReport,
    steppingStoneGain: Boolean(options.steppingStoneGain),
    steppingStoneTags,
  })
  const status = l3.archiveStatus
  const ok = status === 'promoted' || status === 'archived'
  const score = computeScore(l3.selection, options.candidateReport)
  let minimalRepro = null
  let negativeSamplePath = null
  if (!ok) {
    const reasons = Array.isArray(l3.selection?.reasons) ? l3.selection.reasons : ['l3_selection_rejected']
    minimalRepro = buildMinimalRepro({
      triggerInput: triggerInput ?? `targetModule=${targetModule}`,
      symptom: reasons.join('; '),
      targetModule,
      violatedInvariants: reasons,
      fastVerifyCmd: l1.fastVerifyCmd,
      stage: 'L3',
      status,
      createdAtMs,
    })
    negativeSamplePath = recordNegativeSample(evidenceDir, {
      id, parentId, baseCommit, targetModule, proposalSummary,
      stageReached: 'L3', status,
      selectionDecision: l3.selection?.decision ?? 'inconclusive',
      reasons, minimalRepro, createdAtMs,
    })
  }

  return finalize({
    ok, stageReached: 'L3', status, score,
    evidencePath: l3.evidencePaths.selectionPath,
    minimalRepro, l1, l2, l3, negativeSamplePath,
  })
}

// 6. CLI Entrypoint

function parseCliArgs(argv) {
  const flags = {}
  for (let i = 0; i < argv.length; i++) {
    if (!argv[i].startsWith('--')) continue
    const key = argv[i].slice(2)
    const next = argv[i + 1]
    flags[key] = next !== undefined && !next.startsWith('--') ? argv[++i] : true
  }
  return flags
}

function loadJsonArg(raw) {
  if (!raw || typeof raw !== 'string') return null
  if (existsSync(raw)) return JSON.parse(readFileSync(raw, 'utf8'))
  return JSON.parse(raw)
}

async function runCli(argv) {
  const flags = parseCliArgs(argv)
  const changedFiles = typeof flags.changed === 'string'
    ? flags.changed.split(',').map(s => s.trim()).filter(Boolean)
    : []
  const steppingStoneTags = typeof flags['stepping-stone-tags'] === 'string'
    ? flags['stepping-stone-tags'].split(',').map(s => s.trim()).filter(Boolean)
    : []
  const parentId = flags.parent === undefined || flags.parent === 'null' ? null : String(flags.parent)
  const previousReport = flags.previous ? loadJsonArg(flags.previous) : null
  const candidateReport = flags.candidate ? loadJsonArg(flags.candidate) : null
  if (flags['data-kind'] && VALID_DATA_KINDS.has(flags['data-kind'])) {
    if (previousReport && !previousReport.dataKind) previousReport.dataKind = flags['data-kind']
    if (candidateReport && !candidateReport.dataKind) candidateReport.dataKind = flags['data-kind']
  }

  const result = await runEvolutionFunnel({
    id: flags.id,
    parentId,
    baseCommit: flags['base-commit'],
    targetModule: flags.target,
    proposalSummary: flags.summary,
    changedFiles,
    candidateKind: flags.kind || 'evolution',
    cost: flags.cost !== undefined ? Number(flags.cost) : 0,
    worktreePath: flags.worktree || process.cwd(),
    evidenceDir: flags.evidence,
    archivePath: flags.archive,
    previousReport,
    candidateReport,
    testDelta: flags['test-delta'] ? loadJsonArg(flags['test-delta']) : null,
    trialReportPath: flags['trial-report'] || null,
    steppingStoneGain: steppingStoneTags.length > 0,
    steppingStoneTags,
    triggerInput: flags['trigger-input'],
  })

  console.log(JSON.stringify(result, null, 2))
  process.exit(result.status === 'promoted' || result.status === 'archived' ? 0 : 1)
}

if (import.meta.main) {
  runCli(process.argv.slice(2)).catch(err => {
    console.error(err.message)
    process.exit(1)
  })
}
