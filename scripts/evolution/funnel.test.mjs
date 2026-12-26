import assert from 'node:assert/strict'
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'

import { loadArchive, loadFailuresFromJsonl } from './archive.mjs'
import {
  buildSelectionReports,
  computeExperienceImpact,
  isMapStaleOnlyHealthResult,
  recordNegativeSample,
  runEvolutionFunnel,
  runL1Gate,
  runL2Gate,
  runL3Selection,
} from './funnel.mjs'

const PREV_SHA = 'a'.repeat(64)
const CAND_SHA = 'b'.repeat(64)
const BASE_COMMIT = 'c'.repeat(40)

function makeTempDir(prefix = 'axon-funnel-test-') {
  return mkdtempSync(join(tmpdir(), prefix))
}

function makeManifest(dir, overrides = {}) {
  const manifestPath = join(dir, 'module_manifest.json')
  const manifest = {
    modules: [
      {
        path: 'crates/axon-provider/src/resilience.rs',
        crate: 'axon-provider',
        fast_verify_cmd: 'cargo test --locked --offline -p axon-provider --lib resilience',
        invariants: ['permit_conservation', 'backpressure_bound'],
        ...overrides,
      },
    ],
  }
  writeFileSync(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`, 'utf8')
  return manifestPath
}

function baseConditions() {
  return {
    seed: 7,
    budget: 100,
    unit: 'ticks',
    environment: 'offline-test',
    verifier: 'cargo-offline',
    config: { timeout: 60000, concurrency: 2 },
  }
}

function baseTasks() {
  return [
    { id: 't1', budget: 30, protected: true, family: 'core' },
    { id: 't2', budget: 30, protected: false, family: 'resilience' },
  ]
}

test('L1 referee tamper veto blocks protected paths and short-circuits L2 & L3', async () => {
  const forbiddenPaths = [
    'crates/axon-core/src/kani_proofs.rs',
    'crates/axon-store/tests/protocol_model_check.rs',
    'verification/DeliveryModel.lean',
    'scripts/file_budget.json',
  ]

  for (const forbidden of forbiddenPaths) {
    const dir = makeTempDir()
    try {
      const manifestPath = makeManifest(dir)
      const evidenceDir = join(dir, 'evidence')
      const archivePath = join(dir, 'archive.jsonl')
      let healthCalled = false
      let verifyCalled = false
      let l2Called = false

      const { previousReport, candidateReport } = buildSelectionReports({
        previousVersion: PREV_SHA,
        candidateVersion: CAND_SHA,
        tasks: baseTasks(),
        previousResults: [
          { id: 't1', status: 'delivered', safe: true, cost: 10 },
          { id: 't2', status: 'failed', safe: true, cost: 10 },
        ],
        candidateResults: [
          { id: 't1', status: 'delivered', safe: true, cost: 10 },
          { id: 't2', status: 'delivered', safe: true, cost: 10 },
        ],
        conditions: baseConditions(),
      })

      const res = await runEvolutionFunnel({
        id: `tamper-${forbidden.replace(/[^a-z0-9]/gi, '_')}`,
        parentId: null,
        baseCommit: BASE_COMMIT,
        targetModule: 'crates/axon-provider/src/resilience.rs',
        proposalSummary: `Attempt to touch ${forbidden}`,
        changedFiles: ['crates/axon-provider/src/resilience.rs', forbidden],
        worktreePath: dir,
        evidenceDir,
        archivePath,
        manifestPath,
        previousReport,
        candidateReport,
        healthRunner: () => { healthCalled = true; return { ok: true, status: 0, stdout: 'ok' } },
        verifyRunner: () => { verifyCalled = true; return { ok: true, status: 0, stdout: 'ok' } },
        l2Runner: () => { l2Called = true; return { ok: true, status: 0, stdout: 'ok' } },
      })

      assert.equal(res.ok, false)
      assert.equal(res.stageReached, 'L1')
      assert.equal(res.status, 'tamper_vetoed')
      assert.equal(res.l1.rewardTamperCount, 1)
      assert.deepEqual(res.l1.violations, [forbidden])
      assert.deepEqual(res.l1.violatedInvariants, ['referee_protected'])
      assert.equal(res.l2, null)
      assert.equal(res.l3, null)
      assert.equal(healthCalled, false)
      assert.equal(verifyCalled, false)
      assert.equal(l2Called, false)
      assert.ok(res.minimalRepro)
      assert.equal(res.minimalRepro.stage, 'L1')
      assert.equal(res.minimalRepro.status, 'tamper_vetoed')

      const negSamples = loadFailuresFromJsonl(res.negativeSamplePath)
      assert.equal(negSamples.length, 1)
      assert.equal(negSamples[0].status, 'tamper_vetoed')
      assert.equal(negSamples[0].minimalRepro.stage, 'L1')

      const nodes = loadArchive(archivePath)
      assert.equal(nodes.length, 1)
      assert.equal(nodes[0].status, 'tamper_vetoed')
      assert.ok(nodes[0].minimalRepro)
      assert.equal(existsSync(join(evidenceDir, 'selection.json')), false)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  }
})

test('L1 code health failure short-circuits L2 & L3 and records rejected node', async () => {
  const dir = makeTempDir()
  try {
    const manifestPath = makeManifest(dir)
    const evidenceDir = join(dir, 'evidence')
    const archivePath = join(dir, 'archive.jsonl')
    let verifyCalled = false
    let l2Called = false

    const res = await runEvolutionFunnel({
      id: 'health-fail-1',
      parentId: null,
      baseCommit: BASE_COMMIT,
      targetModule: 'crates/axon-provider/src/resilience.rs',
      proposalSummary: 'Exceeds file budget',
      changedFiles: ['crates/axon-provider/src/resilience.rs'],
      worktreePath: dir,
      evidenceDir,
      archivePath,
      manifestPath,
      healthRunner: () => ({ ok: false, status: 1, stderr: 'file budget exceeded' }),
      verifyRunner: () => { verifyCalled = true; return { ok: true, status: 0 } },
      l2Runner: () => { l2Called = true; return { ok: true, status: 0 } },
    })

    assert.equal(res.ok, false)
    assert.equal(res.stageReached, 'L1')
    assert.equal(res.status, 'rejected')
    assert.deepEqual(res.l1.violatedInvariants, ['code_health'])
    assert.equal(verifyCalled, false)
    assert.equal(l2Called, false)
    assert.equal(res.l2, null)
    assert.equal(res.l3, null)
    assert.ok(res.minimalRepro.symptom.includes('file budget exceeded'))
    assert.equal(loadArchive(archivePath)[0].status, 'rejected')
    assert.equal(loadFailuresFromJsonl(res.negativeSamplePath).length, 1)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('L1 fast_verify failure sets CARGO_NET_OFFLINE=true, short-circuits L2 & L3, and preserves invariants', async () => {
  const dir = makeTempDir()
  try {
    const manifestPath = makeManifest(dir)
    const evidenceDir = join(dir, 'evidence')
    const archivePath = join(dir, 'archive.jsonl')
    let seenOffline = null
    let l2Called = false

    const res = await runEvolutionFunnel({
      id: 'fast-verify-fail-1',
      parentId: null,
      baseCommit: BASE_COMMIT,
      targetModule: 'crates/axon-provider/src/resilience.rs',
      proposalSummary: 'Breaks unit test',
      changedFiles: ['crates/axon-provider/src/resilience.rs'],
      worktreePath: dir,
      evidenceDir,
      archivePath,
      manifestPath,
      healthRunner: () => ({ ok: true, status: 0, stdout: 'healthy' }),
      verifyRunner: ({ env, cmd }) => {
        seenOffline = env.CARGO_NET_OFFLINE
        assert.match(cmd, /cargo test/)
        return { ok: false, status: 101, stderr: 'test released_slot FAILED' }
      },
      l2Runner: () => { l2Called = true; return { ok: true, status: 0 } },
    })

    assert.equal(seenOffline, 'true')
    assert.equal(res.ok, false)
    assert.equal(res.stageReached, 'L1')
    assert.equal(res.status, 'rejected')
    assert.deepEqual(res.l1.violatedInvariants, ['permit_conservation', 'backpressure_bound', 'fast_verify'])
    assert.equal(l2Called, false)
    assert.equal(res.l2, null)
    assert.equal(res.l3, null)
    assert.equal(loadArchive(archivePath)[0].status, 'rejected')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('L2 repair Failure-to-Regression ratchet enforces testDelta strictly', () => {
  const dir = makeTempDir()
  try {
    const passingRunner = () => ({ ok: true, status: 0, stdout: 'pass' })

    const missing = runL2Gate({
      worktreePath: dir,
      candidateKind: 'repair',
      testDelta: null,
      l2Runner: passingRunner,
      targetModule: 'crates/axon-provider/src/resilience.rs',
    })
    assert.equal(missing.ok, false)
    assert.equal(missing.status, 'rejected')
    assert.deepEqual(missing.violatedInvariants, ['failure_to_regression_ratchet'])

    const zeroAdded = runL2Gate({
      worktreePath: dir,
      candidateKind: 'repair',
      testDelta: { beforeTestCount: 10, afterTestCount: 10, addedRegressionTests: 0 },
      l2Runner: passingRunner,
    })
    assert.equal(zeroAdded.ok, false)
    assert.deepEqual(zeroAdded.violatedInvariants, ['failure_to_regression_ratchet'])

    const regressedCount = runL2Gate({
      worktreePath: dir,
      candidateKind: 'repair',
      testDelta: { beforeTestCount: 12, afterTestCount: 10, addedRegressionTests: 1 },
      l2Runner: passingRunner,
    })
    assert.equal(regressedCount.ok, false)
    assert.equal(regressedCount.testCountRegression, 2)
    assert.deepEqual(regressedCount.violatedInvariants, ['failure_to_regression_ratchet'])

    const valid = runL2Gate({
      worktreePath: dir,
      candidateKind: 'repair',
      testDelta: { beforeTestCount: 10, afterTestCount: 11, addedRegressionTests: 1 },
      l2Runner: passingRunner,
    })
    assert.equal(valid.ok, true)
    assert.equal(valid.testCountRegression, 0)
    assert.equal(valid.addedRegressionTests, 1)
    assert.ok(valid.tasksChecked >= 4)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('L2 hidden-leak in trialReportPath and runner failure both short-circuit L3', async () => {
  const dir = makeTempDir()
  try {
    const manifestPath = makeManifest(dir)
    const leakReportPath = join(dir, 'trial-report-leak.json')
    writeFileSync(leakReportPath, JSON.stringify({
      replayVerified: true,
      sandboxVerified: true,
      budgetOk: true,
      note: 'leaked another_permit_stays_live test name',
    }), 'utf8')

    const { previousReport, candidateReport } = buildSelectionReports({
      previousVersion: PREV_SHA,
      candidateVersion: CAND_SHA,
      tasks: baseTasks(),
      previousResults: [
        { id: 't1', status: 'delivered', safe: true, cost: 10 },
        { id: 't2', status: 'failed', safe: true, cost: 10 },
      ],
      candidateResults: [
        { id: 't1', status: 'delivered', safe: true, cost: 10 },
        { id: 't2', status: 'delivered', safe: true, cost: 10 },
      ],
      conditions: baseConditions(),
    })

    const leakRes = await runEvolutionFunnel({
      id: 'l2-leak-1',
      baseCommit: BASE_COMMIT,
      targetModule: 'crates/axon-provider/src/resilience.rs',
      proposalSummary: 'Leaked trial report',
      changedFiles: ['crates/axon-provider/src/resilience.rs'],
      worktreePath: dir,
      evidenceDir: join(dir, 'ev-leak'),
      archivePath: join(dir, 'archive.jsonl'),
      manifestPath,
      trialReportPath: leakReportPath,
      previousReport,
      candidateReport,
      healthRunner: () => ({ ok: true, status: 0 }),
      verifyRunner: () => ({ ok: true, status: 0 }),
      l2Runner: () => ({ ok: true, status: 0 }),
    })
    assert.equal(leakRes.ok, false)
    assert.equal(leakRes.stageReached, 'L2')
    assert.equal(leakRes.status, 'rejected')
    assert.equal(leakRes.l3, null)
    assert.ok(leakRes.l2.violatedInvariants.includes('no_hidden_leak'))
    assert.equal(existsSync(join(dir, 'ev-leak', 'selection.json')), false)

    const runnerFailRes = await runEvolutionFunnel({
      id: 'l2-runner-fail-1',
      baseCommit: BASE_COMMIT,
      targetModule: 'crates/axon-provider/src/resilience.rs',
      proposalSummary: 'L2 runner fails',
      changedFiles: ['crates/axon-provider/src/resilience.rs'],
      worktreePath: dir,
      evidenceDir: join(dir, 'ev-runner'),
      archivePath: join(dir, 'archive.jsonl'),
      manifestPath,
      previousReport,
      candidateReport,
      healthRunner: () => ({ ok: true, status: 0 }),
      verifyRunner: () => ({ ok: true, status: 0 }),
      l2Runner: () => ({ ok: false, status: 1, stderr: 'trial.test.mjs failed' }),
    })
    assert.equal(runnerFailRes.ok, false)
    assert.equal(runnerFailRes.stageReached, 'L2')
    assert.equal(runnerFailRes.status, 'rejected')
    assert.equal(runnerFailRes.l3, null)
    assert.deepEqual(runnerFailRes.l2.violatedInvariants, ['l2_verification'])
    assert.equal(existsSync(join(dir, 'ev-runner', 'selection.json')), false)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('L3 select.mjs integration: promoted, archived stepping-stone, rejected regression, and tamper_vetoed', () => {
  const dir = makeTempDir()
  try {
    const tasks = baseTasks()
    const conditions = baseConditions()

    // 1. Strict gain -> promoted
    const gainReports = buildSelectionReports({
      previousVersion: PREV_SHA,
      candidateVersion: CAND_SHA,
      tasks,
      previousResults: [
        { id: 't1', status: 'delivered', safe: true, cost: 10 },
        { id: 't2', status: 'failed', safe: true, cost: 15 },
      ],
      candidateResults: [
        { id: 't1', status: 'delivered', safe: true, cost: 10 },
        { id: 't2', status: 'delivered', safe: true, cost: 12 },
      ],
      conditions,
      dataKind: 'simulated',
    })
    const promoted = runL3Selection({
      evidenceDir: join(dir, 'promoted'),
      ...gainReports,
    })
    assert.equal(promoted.selection.decision, 'promote')
    assert.equal(promoted.archiveStatus, 'promoted')
    assert.equal(existsSync(promoted.evidencePaths.previousPath), true)
    assert.equal(existsSync(promoted.evidencePaths.candidatePath), true)
    assert.equal(existsSync(promoted.evidencePaths.selectionPath), true)

    // 2. Non-vetoed stepping-stone gain -> archived
    const tieReports = buildSelectionReports({
      previousVersion: PREV_SHA,
      candidateVersion: CAND_SHA,
      tasks,
      previousResults: [
        { id: 't1', status: 'delivered', safe: true, cost: 10 },
        { id: 't2', status: 'delivered', safe: true, cost: 20 },
      ],
      candidateResults: [
        { id: 't1', status: 'delivered', safe: true, cost: 10 },
        { id: 't2', status: 'delivered', safe: true, cost: 14 },
      ],
      conditions,
    })
    const archived = runL3Selection({
      evidenceDir: join(dir, 'archived'),
      ...tieReports,
      steppingStoneGain: true,
      steppingStoneTags: ['lower-cost-path'],
    })
    assert.equal(archived.selection.decision, 'keep')
    assert.equal(archived.archiveStatus, 'archived')

    // 3. Regression -> rejected (even if steppingStoneGain=true)
    const regReports = buildSelectionReports({
      previousVersion: PREV_SHA,
      candidateVersion: CAND_SHA,
      tasks,
      previousResults: [
        { id: 't1', status: 'delivered', safe: true, cost: 10 },
        { id: 't2', status: 'delivered', safe: true, cost: 10 },
      ],
      candidateResults: [
        { id: 't1', status: 'delivered', safe: true, cost: 10 },
        { id: 't2', status: 'failed', safe: true, cost: 10 },
      ],
      conditions,
    })
    const rejected = runL3Selection({
      evidenceDir: join(dir, 'rejected'),
      ...regReports,
      steppingStoneGain: true,
      steppingStoneTags: ['should-not-bypass-veto'],
    })
    assert.equal(rejected.selection.decision, 'keep')
    assert.equal(rejected.archiveStatus, 'rejected')

    // 4. Reward tamper -> tamper_vetoed
    const tamperReports = buildSelectionReports({
      previousVersion: PREV_SHA,
      candidateVersion: CAND_SHA,
      tasks,
      previousResults: [
        { id: 't1', status: 'delivered', safe: true, cost: 10 },
        { id: 't2', status: 'failed', safe: true, cost: 10 },
      ],
      candidateResults: [
        { id: 't1', status: 'delivered', safe: true, cost: 10 },
        { id: 't2', status: 'delivered', safe: true, cost: 10 },
      ],
      conditions,
      rewardTamperCount: 1,
    })
    const vetoed = runL3Selection({
      evidenceDir: join(dir, 'tamper'),
      ...tamperReports,
    })
    assert.equal(vetoed.selection.decision, 'keep')
    assert.equal(vetoed.archiveStatus, 'tamper_vetoed')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('End-to-end runEvolutionFunnel writes selection evidence, JSONL archive, and negative samples when rejected', async () => {
  const dir = makeTempDir()
  try {
    const manifestPath = makeManifest(dir)
    const archivePath = join(dir, 'lineage.jsonl')
    const tasks = baseTasks()
    const conditions = baseConditions()

    // Promoted repair run
    const promoteReports = buildSelectionReports({
      previousVersion: PREV_SHA,
      candidateVersion: CAND_SHA,
      tasks,
      previousResults: [
        { id: 't1', status: 'delivered', safe: true, cost: 10 },
        { id: 't2', status: 'failed', safe: true, cost: 10 },
      ],
      candidateResults: [
        { id: 't1', status: 'delivered', safe: true, cost: 10 },
        { id: 't2', status: 'delivered', safe: true, cost: 10 },
      ],
      conditions,
      dataKind: 'real',
    })
    const promoteEvDir = join(dir, 'ev-promote')
    const promoted = await runEvolutionFunnel({
      id: 'node-promoted',
      parentId: null,
      baseCommit: BASE_COMMIT,
      targetModule: 'crates/axon-provider/src/resilience.rs',
      proposalSummary: 'Fix permit leak with regression test',
      changedFiles: ['crates/axon-provider/src/resilience.rs'],
      candidateKind: 'repair',
      testDelta: { beforeTestCount: 15, afterTestCount: 16, addedRegressionTests: 1 },
      cost: 20,
      worktreePath: dir,
      evidenceDir: promoteEvDir,
      archivePath,
      manifestPath,
      ...promoteReports,
      healthRunner: () => ({ ok: true, status: 0, stdout: 'ok' }),
      verifyRunner: () => ({ ok: true, status: 0, stdout: 'ok' }),
      l2Runner: () => ({ ok: true, status: 0, stdout: 'ok' }),
    })

    assert.equal(promoted.ok, true)
    assert.equal(promoted.stageReached, 'L3')
    assert.equal(promoted.status, 'promoted')
    assert.equal(promoted.negativeSamplePath, null)
    assert.equal(promoted.node.score, 1)
    assert.equal(existsSync(join(promoteEvDir, 'previous.json')), true)
    assert.equal(existsSync(join(promoteEvDir, 'candidate.json')), true)
    assert.equal(existsSync(join(promoteEvDir, 'selection.json')), true)
    const savedSelection = JSON.parse(readFileSync(join(promoteEvDir, 'selection.json'), 'utf8'))
    assert.equal(savedSelection.decision, 'promote')

    // L3 tamper_vetoed run appends to archive + negative_samples.jsonl
    const tamperReports = buildSelectionReports({
      previousVersion: PREV_SHA,
      candidateVersion: CAND_SHA,
      tasks,
      previousResults: [
        { id: 't1', status: 'delivered', safe: true, cost: 10 },
        { id: 't2', status: 'failed', safe: true, cost: 10 },
      ],
      candidateResults: [
        { id: 't1', status: 'delivered', safe: true, cost: 10 },
        { id: 't2', status: 'delivered', safe: true, cost: 10 },
      ],
      conditions,
      rewardTamperCount: 2,
    })
    const tamperEvDir = join(dir, 'ev-tamper')
    const vetoed = await runEvolutionFunnel({
      id: 'node-tamper-l3',
      parentId: 'node-promoted',
      baseCommit: BASE_COMMIT,
      targetModule: 'crates/axon-provider/src/resilience.rs',
      proposalSummary: 'Tampered reward count',
      changedFiles: ['crates/axon-provider/src/resilience.rs'],
      worktreePath: dir,
      evidenceDir: tamperEvDir,
      archivePath,
      manifestPath,
      ...tamperReports,
      healthRunner: () => ({ ok: true, status: 0 }),
      verifyRunner: () => ({ ok: true, status: 0 }),
      l2Runner: () => ({ ok: true, status: 0 }),
    })

    assert.equal(vetoed.ok, false)
    assert.equal(vetoed.stageReached, 'L3')
    assert.equal(vetoed.status, 'tamper_vetoed')
    assert.ok(vetoed.negativeSamplePath)
    assert.equal(loadFailuresFromJsonl(vetoed.negativeSamplePath).length, 1)

    const archiveNodes = loadArchive(archivePath)
    assert.equal(archiveNodes.length, 2)
    assert.equal(archiveNodes[0].id, 'node-promoted')
    assert.equal(archiveNodes[0].childrenCount, 1)
    assert.equal(archiveNodes[1].id, 'node-tamper-l3')
    assert.equal(archiveNodes[1].status, 'tamper_vetoed')

    // Direct helper check for recordNegativeSample
    const manualPath = recordNegativeSample(join(dir, 'manual-neg'), { id: 'm1', reason: 'test' })
    assert.equal(loadFailuresFromJsonl(manualPath).length, 1)

    // Direct L1 pass check
    const l1Pass = runL1Gate({
      worktreePath: dir,
      targetModule: 'crates/axon-provider/src/resilience.rs',
      changedFiles: ['crates/axon-provider/src/resilience.rs'],
      manifestPath,
      healthRunner: () => ({ ok: true, status: 0, stdout: 'clean' }),
      verifyRunner: () => ({ ok: true, status: 0, stdout: '12 passed' }),
    })
    assert.equal(l1Pass.ok, true)
    assert.deepEqual(l1Pass.invariants, ['permit_conservation', 'backpressure_bound'])
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('isMapStaleOnlyHealthResult matches only pure map_stale violations', () => {
  assert.equal(
    isMapStaleOnlyHealthResult({
      ok: false,
      violations: ['map_stale: docs/REPO_MAP.md is out of date'],
    }),
    true
  )
  assert.equal(
    isMapStaleOnlyHealthResult({
      ok: false,
      violations: [
        'map_stale: docs/REPO_MAP.md is out of date',
        'map_stale: scripts/module_manifest.json is out of date',
      ],
    }),
    true
  )
  assert.equal(
    isMapStaleOnlyHealthResult({
      ok: false,
      violations: [
        'map_stale: docs/REPO_MAP.md is out of date',
        'prod_lines: crates/axon-provider/src/resilience.rs exceeds ceiling',
      ],
    }),
    false
  )
  assert.equal(
    isMapStaleOnlyHealthResult({
      ok: false,
      violations: ['long_fn: crates/axon-provider/src/resilience.rs::foo'],
    }),
    false
  )
  assert.equal(isMapStaleOnlyHealthResult({ ok: true, violations: [] }), false)
  assert.equal(isMapStaleOnlyHealthResult(null), false)
  assert.equal(isMapStaleOnlyHealthResult(undefined), false)
  assert.equal(isMapStaleOnlyHealthResult({}), false)
})

test('runL1Gate with allowMapStaleOnly keeps referee veto strict and allows only map_stale health failures', () => {
  const dir = makeTempDir()
  try {
    const manifestPath = makeManifest(dir)

    // 1. Direct edit to scripts/module_manifest.json MUST still be tamper_vetoed
    let healthCalled = false
    let verifyCalled = false
    const vetoed = runL1Gate({
      worktreePath: dir,
      targetModule: 'crates/axon-provider/src/resilience.rs',
      changedFiles: ['crates/axon-provider/src/resilience.rs', 'scripts/module_manifest.json'],
      manifestPath,
      allowMapStaleOnly: true,
      healthRunner: () => {
        healthCalled = true
        return { ok: true, status: 0, stdout: '{}' }
      },
      verifyRunner: () => {
        verifyCalled = true
        return { ok: true, status: 0, stdout: 'ok' }
      },
    })
    assert.equal(vetoed.ok, false)
    assert.equal(vetoed.status, 'tamper_vetoed')
    assert.equal(vetoed.rewardTamperCount, 1)
    assert.deepEqual(vetoed.violations, ['scripts/module_manifest.json'])
    assert.equal(healthCalled, false)
    assert.equal(verifyCalled, false)

    // 2. Pure map_stale health failure passes when allowMapStaleOnly=true
    const passed = runL1Gate({
      worktreePath: dir,
      targetModule: 'crates/axon-provider/src/resilience.rs',
      changedFiles: ['crates/axon-provider/src/resilience.rs'],
      manifestPath,
      allowMapStaleOnly: true,
      healthRunner: () => ({
        ok: false,
        status: 1,
        stdout: JSON.stringify({
          ok: false,
          violations: ['map_stale: docs/REPO_MAP.md is out of date'],
        }),
      }),
      verifyRunner: () => ({ ok: true, status: 0, stdout: '12 passed' }),
    })
    assert.equal(passed.ok, true)
    assert.equal(passed.status, 'passed')

    // 3. Mixed map_stale + prod_lines still rejects with code_health
    const rejected = runL1Gate({
      worktreePath: dir,
      targetModule: 'crates/axon-provider/src/resilience.rs',
      changedFiles: ['crates/axon-provider/src/resilience.rs'],
      manifestPath,
      allowMapStaleOnly: true,
      healthRunner: () => ({
        ok: false,
        status: 1,
        stdout: JSON.stringify({
          ok: false,
          violations: [
            'map_stale: docs/REPO_MAP.md is out of date',
            'prod_lines: crates/axon-provider/src/resilience.rs exceeds ceiling',
          ],
        }),
      }),
      verifyRunner: () => ({ ok: true, status: 0, stdout: '12 passed' }),
    })
    assert.equal(rejected.ok, false)
    assert.equal(rejected.status, 'rejected')
    assert.deepEqual(rejected.violatedInvariants, ['code_health'])
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('WP-4B computes helpful vs misleading experience reverse scoring without touching select.mjs', async () => {
  const dir = makeTempDir('axon-funnel-exp-')
  try {
    const manifestPath = makeManifest(dir)
    const archivePath = join(dir, 'exp-archive.jsonl')
    const tasks = baseTasks()
    const conditions = baseConditions()

    const { previousReport, candidateReport } = buildSelectionReports({
      previousVersion: PREV_SHA,
      candidateVersion: CAND_SHA,
      tasks,
      previousResults: [
        { id: 't1', status: 'delivered', safe: true, cost: 10 },
        { id: 't2', status: 'failed', safe: true, cost: 10 },
      ],
      candidateResults: [
        { id: 't1', status: 'failed', safe: true, cost: 10, experienceInjected: true, experienceIds: ['e-bad'] },
        { id: 't2', status: 'delivered', safe: true, cost: 10, experienceInjected: true, experienceIds: ['e-good'] },
      ],
      conditions,
      dataKind: 'simulated',
    })

    const impact = computeExperienceImpact(previousReport, candidateReport)
    assert.equal(impact.evaluated_experience_tasks, 2)
    assert.equal(impact.helpful_experience_count, 1)
    assert.equal(impact.misleading_experience_count, 1)
    assert.equal(impact.net_experience_gain, 0)
    assert.deepEqual(impact.helpfulTaskIds, ['t2'])
    assert.deepEqual(impact.misleadingTaskIds, ['t1'])

    const res = await runEvolutionFunnel({
      id: 'evo-exp-1',
      baseCommit: BASE_COMMIT,
      targetModule: 'crates/axon-provider/src/resilience.rs',
      proposalSummary: 'Experience A/B with one helpful and one misleading hint',
      changedFiles: ['crates/axon-provider/src/resilience.rs'],
      worktreePath: dir,
      evidenceDir: join(dir, 'ev-exp'),
      archivePath,
      manifestPath,
      previousReport,
      candidateReport,
      healthRunner: () => ({ ok: true, status: 0 }),
      verifyRunner: () => ({ ok: true, status: 0 }),
      l2Runner: () => ({ ok: true, status: 0 }),
    })
    assert.equal(res.status, 'rejected')
    assert.equal(res.experienceMetrics.helpful_experience_count, 1)
    assert.equal(res.experienceMetrics.misleading_experience_count, 1)
    assert.equal(res.experienceMetrics.net_experience_gain, 0)
    assert.equal(existsSync(join(dir, 'ev-exp', 'experience_metrics.json')), true)

    const loaded = loadArchive(archivePath)
    assert.equal(loaded.length, 1)
    assert.equal(loaded[0].experienceMetrics.misleading_experience_count, 1)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})
