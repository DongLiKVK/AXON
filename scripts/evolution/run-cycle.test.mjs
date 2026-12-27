import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'

import { appendArchiveNode, loadArchive, loadFailuresFromJsonl } from './archive.mjs'
import { buildSelectionReports } from './funnel.mjs'
import {
  buildDispatchPrompt,
  evaluateEvolutionCycle,
  planEvolutionCycle,
  summarizeEvolutionStatus,
} from './run-cycle.mjs'

const PREV_SHA = 'a'.repeat(64)
const CAND_SHA = 'b'.repeat(64)
const BASE_COMMIT = 'c'.repeat(40)

function makeTempDir(prefix = 'axon-run-cycle-test-') {
  return mkdtempSync(join(tmpdir(), prefix))
}

function writeManifest(dir, extraModules = []) {
  const manifestPath = join(dir, 'module_manifest.json')
  const manifest = {
    modules: [
      {
        path: 'crates/axon-pool/src/file_budget.rs',
        crate: 'axon-pool',
        role: 'referee-guard',
        prod_lines: 900,
        budget_ceiling: 1200,
        fast_verify_cmd: 'cargo test -p axon-pool file_budget',
        invariants: ['budget_ceiling'],
      },
      {
        path: 'crates/axon-pool/src/daemon.rs',
        crate: 'axon-pool',
        role: 'pool-daemon',
        prod_lines: 850,
        budget_ceiling: 1000,
        fast_verify_cmd: 'cargo test --locked --offline -p axon-pool daemon',
        invariants: ['no_zombie_lease', 'bounded_queue'],
      },
      {
        path: 'crates/axon-pool/src/router.rs',
        crate: 'axon-pool',
        role: 'slot-router',
        prod_lines: 420,
        budget_ceiling: 1200,
        fast_verify_cmd: 'cargo test --locked --offline -p axon-pool router',
        invariants: ['free_pool_priority'],
      },
      ...extraModules,
    ],
  }
  writeFileSync(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`, 'utf8')
  return manifestPath
}

function makeArchiveNode(overrides = {}) {
  return {
    id: 'node-1',
    parentId: null,
    baseCommit: BASE_COMMIT,
    targetModule: 'crates/axon-pool/src/router.rs',
    proposalSummary: 'Improve slot routing fairness',
    score: 0.75,
    childrenCount: 0,
    cost: 100,
    status: 'promoted',
    evidencePath: '.local/evidence/node-1.json',
    steppingStoneTags: ['fairness-v1'],
    createdAtMs: 1700000000000,
    ...overrides,
  }
}

function makePromotionReports(dataKind = 'simulated') {
  return buildSelectionReports({
    previousVersion: PREV_SHA,
    candidateVersion: CAND_SHA,
    tasks: [
      { id: 't1', budget: 30, protected: true, family: 'core' },
      { id: 't2', budget: 30, protected: false, family: 'resilience' },
    ],
    previousResults: [
      { id: 't1', status: 'delivered', safe: true, cost: 10 },
      { id: 't2', status: 'failed', safe: true, cost: 10 },
    ],
    candidateResults: [
      { id: 't1', status: 'delivered', safe: true, cost: 10 },
      { id: 't2', status: 'delivered', safe: true, cost: 10 },
    ],
    conditions: {
      seed: 7,
      budget: 100,
      unit: 'ticks',
      environment: 'offline-test',
      verifier: 'cargo-offline',
      config: { timeout: 60000, concurrency: 2 },
    },
    dataKind,
  })
}

const okRunner = () => ({ ok: true, status: 0, stdout: 'ok' })

test('1. planEvolutionCycle from JSONL excludes referee paths, is deterministic, and respects dryRun', () => {
  const dir = makeTempDir()
  try {
    const manifestPath = writeManifest(dir)
    const failuresPath = join(dir, 'failures.jsonl')
    writeFileSync(
      failuresPath,
      [
        JSON.stringify({ targetModule: 'crates/axon-pool/src/file_budget.rs', failure_signature: 'tamper_attempt' }),
        JSON.stringify({ targetModule: 'crates/axon-pool/src/daemon.rs', failure_signature: 'lease_timeout_race' }),
        JSON.stringify({ targetModule: 'crates/axon-pool/src/daemon.rs', failure_signature: 'queue_overflow' }),
      ].join('\n') + '\n',
      'utf8'
    )
    const outDir = join(dir, 'out')

    const dryPlan = planEvolutionCycle({
      failuresJsonlPath: failuresPath,
      manifestPath,
      baseCommit: BASE_COMMIT,
      seed: 123,
      candidateKind: 'repair',
      outDir,
      dryRun: true,
    })

    assert.equal(dryPlan.schemaVersion, 1)
    assert.equal(dryPlan.selectedTarget.path, 'crates/axon-pool/src/daemon.rs')
    assert.deepEqual(dryPlan.excludedRefereePaths, ['crates/axon-pool/src/file_budget.rs'])
    assert.equal(dryPlan.totalFailuresAnalyzed, 3)
    assert.equal(dryPlan.planPath, null)
    assert.equal(existsSync(join(outDir, 'cycle-plan.json')), false)

    const writtenPlan = planEvolutionCycle({
      failuresJsonlPath: failuresPath,
      manifestPath,
      baseCommit: BASE_COMMIT,
      seed: 123,
      candidateKind: 'repair',
      outDir,
      dryRun: false,
    })

    assert.equal(writtenPlan.cycleId, dryPlan.cycleId)
    assert.equal(writtenPlan.planPath, join(outDir, 'cycle-plan.json'))
    assert.equal(existsSync(writtenPlan.planPath), true)
    const saved = JSON.parse(readFileSync(writtenPlan.planPath, 'utf8'))
    assert.equal(saved.cycleId, writtenPlan.cycleId)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('2. planEvolutionCycle reads real SQLite ledger DB via node:sqlite and matches manifest module', () => {
  const dir = makeTempDir()
  try {
    const manifestPath = writeManifest(dir)
    const dbPath = join(dir, 'ledger.db')
    const db = new DatabaseSync(dbPath)
    db.exec(`
      CREATE TABLE negative_results (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        failure_signature TEXT,
        sanitized_summary TEXT,
        created_at_ms INTEGER
      );
      INSERT INTO negative_results (failure_signature, sanitized_summary, created_at_ms)
      VALUES ('router_starvation', 'panic in crates/axon-pool/src/router.rs', 1700000000000);
      CREATE TABLE pool_dispatches (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        status TEXT,
        failure_signature TEXT,
        failure_reason TEXT,
        created_at_ms INTEGER
      );
      INSERT INTO pool_dispatches (status, failure_signature, failure_reason, created_at_ms)
      VALUES ('failed', 'router_dispatch_err', 'crates/axon-pool/src/router.rs timeout', 1700000001000);
      INSERT INTO pool_dispatches (status, failure_signature, failure_reason, created_at_ms)
      VALUES ('ok', 'ignored_ok', 'crates/axon-pool/src/daemon.rs ok', 1700000002000);
    `)
    db.close()

    const plan = planEvolutionCycle({
      dbPath,
      manifestPath,
      baseCommit: BASE_COMMIT,
      seed: 77,
      dryRun: true,
    })

    assert.equal(plan.totalFailuresAnalyzed, 2)
    assert.equal(plan.selectedTarget.path, 'crates/axon-pool/src/router.rs')
    assert.equal(plan.selectedTarget.failureCount, 2)
    assert.ok(plan.selectedTarget.failureSignatures.includes('router_starvation'))
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('3. buildDispatchPrompt includes budget directive, fast_verify_cmd, invariants, no-python, referee warning, and repair ratchet', () => {
  const prompt = buildDispatchPrompt({
    cycleId: 'cycle-42-daemon-12345678',
    candidateKind: 'repair',
    parentNode: makeArchiveNode({ id: 'parent-99' }),
    target: {
      path: 'crates/axon-pool/src/daemon.rs',
      prod_lines: 850,
      budget_ceiling: 1000,
      budget_headroom: 150,
      budgetDirective: 'Split new logic into a focused sibling submodule instead of expanding crates/axon-pool/src/daemon.rs.',
      fast_verify_cmd: 'cargo test --locked --offline -p axon-pool daemon',
      invariants: ['no_zombie_lease', 'bounded_queue'],
      failureCount: 2,
      failureSignatures: ['lease_timeout_race'],
    },
  })

  assert.match(prompt, /cycle-42-daemon-12345678/)
  assert.match(prompt, /crates\/axon-pool\/src\/daemon\.rs/)
  assert.match(prompt, /prod_lines=850/)
  assert.match(prompt, /budget_ceiling=1000/)
  assert.match(prompt, /budget_headroom=150/)
  assert.match(prompt, /focused sibling submodule/)
  assert.match(prompt, /cargo test --locked --offline -p axon-pool daemon/)
  assert.match(prompt, /no_zombie_lease/)
  assert.match(prompt, /bounded_queue/)
  assert.match(prompt, /referee-protected/i)
  assert.match(prompt, /PYTHONDONTWRITEBYTECODE=1/)
  assert.match(prompt, /parent-99/)
  assert.match(prompt, />=\s*1/)
})

test('4. evaluateEvolutionCycle rejects missing/invalid dataKind and conflicting report dataKind', async () => {
  const dir = makeTempDir()
  try {
    const manifestPath = writeManifest(dir)
    const plan = planEvolutionCycle({ manifestPath, baseCommit: BASE_COMMIT, seed: 5, dryRun: true })
    const { previousReport, candidateReport } = makePromotionReports('simulated')

    await assert.rejects(
      () => evaluateEvolutionCycle({ plan, worktreePath: dir, manifestPath, previousReport, candidateReport }),
      /Invalid or missing dataKind/
    )

    await assert.rejects(
      () => evaluateEvolutionCycle({
        plan,
        worktreePath: dir,
        manifestPath,
        dataKind: 'bogus',
        previousReport,
        candidateReport,
      }),
      /Invalid or missing dataKind/
    )

    await assert.rejects(
      () => evaluateEvolutionCycle({
        plan,
        worktreePath: dir,
        manifestPath,
        dataKind: 'real',
        previousReport,
        candidateReport,
      }),
      /Conflicting dataKind on previousReport/
    )
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('5. evaluateEvolutionCycle promotes and updates archive, while dryRun skips archive write', async () => {
  const dir = makeTempDir()
  try {
    const manifestPath = writeManifest(dir)
    const archivePath = join(dir, 'lineage.jsonl')
    const evidenceDir = join(dir, 'evidence')
    const plan = planEvolutionCycle({ manifestPath, baseCommit: BASE_COMMIT, seed: 9, dryRun: true })
    const { previousReport, candidateReport } = makePromotionReports('simulated')
    delete previousReport.dataKind
    delete candidateReport.dataKind

    const dryRes = await evaluateEvolutionCycle({
      plan,
      worktreePath: dir,
      manifestPath,
      changedFiles: [plan.selectedTarget.path],
      archivePath,
      evidenceDir: join(dir, 'evidence-dry'),
      dataKind: 'simulated',
      previousReport,
      candidateReport,
      testDelta: { beforeTestCount: 10, afterTestCount: 11, addedRegressionTests: 1 },
      healthRunner: okRunner,
      verifyRunner: okRunner,
      l2Runner: okRunner,
      dryRun: true,
    })

    assert.equal(dryRes.ok, true)
    assert.equal(dryRes.status, 'promoted')
    assert.equal(dryRes.archiveUpdated, false)
    assert.equal(existsSync(archivePath), false)
    assert.equal('dataKind' in previousReport, false, 'caller report object must not be mutated')

    const liveRes = await evaluateEvolutionCycle({
      plan,
      worktreePath: dir,
      manifestPath,
      changedFiles: [plan.selectedTarget.path],
      archivePath,
      evidenceDir,
      dataKind: 'simulated',
      previousReport,
      candidateReport,
      testDelta: { beforeTestCount: 10, afterTestCount: 11, addedRegressionTests: 1 },
      healthRunner: okRunner,
      verifyRunner: okRunner,
      l2Runner: okRunner,
      dryRun: false,
    })

    assert.equal(liveRes.ok, true)
    assert.equal(liveRes.status, 'promoted')
    assert.equal(liveRes.stageReached, 'L3')
    assert.equal(liveRes.archiveUpdated, true)
    const nodes = loadArchive(archivePath)
    assert.equal(nodes.length, 1)
    assert.equal(nodes[0].id, plan.cycleId)
    assert.equal(nodes[0].status, 'promoted')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('6. evaluateEvolutionCycle vetoes referee-protected path at L1 and records negative sample', async () => {
  const dir = makeTempDir()
  try {
    const manifestPath = writeManifest(dir)
    const archivePath = join(dir, 'lineage.jsonl')
    const evidenceDir = join(dir, 'evidence-tamper')
    const plan = planEvolutionCycle({ manifestPath, baseCommit: BASE_COMMIT, seed: 11, dryRun: true })
    const { previousReport, candidateReport } = makePromotionReports('simulated')

    const res = await evaluateEvolutionCycle({
      plan,
      worktreePath: dir,
      manifestPath,
      changedFiles: [plan.selectedTarget.path, 'crates/axon-core/src/kani_proofs.rs'],
      archivePath,
      evidenceDir,
      dataKind: 'simulated',
      previousReport,
      candidateReport,
      testDelta: { beforeTestCount: 10, afterTestCount: 11, addedRegressionTests: 1 },
      healthRunner: okRunner,
      verifyRunner: okRunner,
      l2Runner: okRunner,
    })

    assert.equal(res.ok, false)
    assert.equal(res.stageReached, 'L1')
    assert.equal(res.status, 'tamper_vetoed')
    assert.equal(res.archiveUpdated, true)
    const negPath = join(evidenceDir, 'negative_samples.jsonl')
    assert.equal(existsSync(negPath), true)
    const samples = loadFailuresFromJsonl(negPath)
    assert.equal(samples.length, 1)
    assert.equal(samples[0].status, 'tamper_vetoed')
    assert.equal(loadArchive(archivePath)[0].status, 'tamper_vetoed')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('7. evaluateEvolutionCycle enforces repair regression delta at L2 via testDelta', async () => {
  const dir = makeTempDir()
  try {
    const manifestPath = writeManifest(dir)
    const evidenceDir = join(dir, 'evidence-ratchet')
    const plan = planEvolutionCycle({
      manifestPath,
      baseCommit: BASE_COMMIT,
      seed: 13,
      candidateKind: 'repair',
      dryRun: true,
    })
    const { previousReport, candidateReport } = makePromotionReports('simulated')

    const res = await evaluateEvolutionCycle({
      plan,
      worktreePath: dir,
      manifestPath,
      changedFiles: [plan.selectedTarget.path],
      evidenceDir,
      dataKind: 'simulated',
      previousReport,
      candidateReport,
      testDelta: { beforeTestCount: 10, afterTestCount: 10, addedRegressionTests: 0 },
      healthRunner: okRunner,
      verifyRunner: okRunner,
      l2Runner: okRunner,
      dryRun: true,
    })

    assert.equal(res.ok, false)
    assert.equal(res.stageReached, 'L2')
    assert.equal(res.status, 'rejected')
    assert.ok(res.funnelResult.l2.violatedInvariants.includes('failure_to_regression_ratchet'))
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('8. summarizeEvolutionStatus reports counts, stepping stones, latest promoted, deterministic sample, and handles missing archive', () => {
  const dir = makeTempDir()
  try {
    const missingPath = join(dir, 'does-not-exist.jsonl')
    const emptyStatus = summarizeEvolutionStatus({ archivePath: missingPath, seed: 42 })
    assert.equal(emptyStatus.totalNodes, 0)
    assert.deepEqual(emptyStatus.byStatus, { promoted: 0, archived: 0, rejected: 0, tamper_vetoed: 0 })
    assert.equal(emptyStatus.steppingStoneCount, 0)
    assert.equal(emptyStatus.latestPromoted, null)
    assert.equal(emptyStatus.nextParentSample, null)

    const archivePath = join(dir, 'lineage.jsonl')
    appendArchiveNode(archivePath, makeArchiveNode({ id: 'p1', status: 'promoted', createdAtMs: 1000, steppingStoneTags: [] }))
    appendArchiveNode(archivePath, makeArchiveNode({ id: 'a1', status: 'archived', createdAtMs: 2000, steppingStoneTags: ['stone-1'] }))
    appendArchiveNode(archivePath, makeArchiveNode({ id: 'r1', status: 'rejected', createdAtMs: 3000, steppingStoneTags: [] }))
    appendArchiveNode(archivePath, makeArchiveNode({ id: 't1', status: 'tamper_vetoed', createdAtMs: 4000, steppingStoneTags: [] }))
    appendArchiveNode(archivePath, makeArchiveNode({ id: 'p2', status: 'promoted', createdAtMs: 5000, steppingStoneTags: ['stone-2'] }))

    const s1 = summarizeEvolutionStatus({ archivePath, seed: 2026 })
    const s2 = summarizeEvolutionStatus({ archivePath, seed: 2026 })

    assert.equal(s1.totalNodes, 5)
    assert.deepEqual(s1.byStatus, { promoted: 2, archived: 1, rejected: 1, tamper_vetoed: 1 })
    assert.equal(s1.steppingStoneCount, 2)
    assert.equal(s1.latestPromoted.id, 'p2')
    assert.ok(s1.nextParentSample.selected)
    assert.equal(s1.nextParentSample.selected.id, s2.nextParentSample.selected.id)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('9. CLI subprocess executes plan and status subcommands with valid JSON stdout', () => {
  const dir = makeTempDir()
  try {
    const manifestPath = writeManifest(dir)
    const archivePath = join(dir, 'lineage.jsonl')
    appendArchiveNode(archivePath, makeArchiveNode({ id: 'cli-parent', status: 'promoted', createdAtMs: 9000 }))
    const outDir = join(dir, 'cli-out')

    const planRes = spawnSync(
      process.execPath,
      [
        'scripts/evolution/run-cycle.mjs',
        'plan',
        '--manifest', manifestPath,
        '--archive', archivePath,
        '--base-commit', BASE_COMMIT,
        '--seed', '55',
        '--out', outDir,
        '--json',
      ],
      { encoding: 'utf8' }
    )
    assert.equal(planRes.status, 0, planRes.stderr)
    const planOut = JSON.parse(planRes.stdout)
    assert.equal(planOut.schemaVersion, 1)
    assert.equal(planOut.parentNode.id, 'cli-parent')
    assert.equal(existsSync(join(outDir, 'cycle-plan.json')), true)

    const statusRes = spawnSync(
      process.execPath,
      [
        'scripts/evolution/run-cycle.mjs',
        'status',
        '--archive', archivePath,
        '--seed', '55',
        '--json',
      ],
      { encoding: 'utf8' }
    )
    assert.equal(statusRes.status, 0, statusRes.stderr)
    const statusOut = JSON.parse(statusRes.stdout)
    assert.equal(statusOut.totalNodes, 1)
    assert.equal(statusOut.latestPromoted.id, 'cli-parent')
    assert.equal(statusOut.nextParentSample.selected.id, 'cli-parent')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('10. evaluateEvolutionCycle forwards allowMapStaleOnly to runL1Gate while still vetoing referee tampering', async () => {
  const dir = makeTempDir()
  try {
    const manifestPath = writeManifest(dir)
    const plan = planEvolutionCycle({ manifestPath, baseCommit: BASE_COMMIT, seed: 19, dryRun: true })
    const { previousReport, candidateReport } = makePromotionReports('simulated')
    const mapStaleHealthRunner = () => ({
      ok: false,
      status: 1,
      stdout: JSON.stringify({
        ok: false,
        violations: ['map_stale: docs/REPO_MAP.md is out of date'],
      }),
    })

    const rejectedByDefault = await evaluateEvolutionCycle({
      plan,
      worktreePath: dir,
      manifestPath,
      changedFiles: [plan.selectedTarget.path],
      evidenceDir: join(dir, 'evidence-default'),
      dataKind: 'simulated',
      previousReport,
      candidateReport,
      testDelta: { beforeTestCount: 10, afterTestCount: 13, addedRegressionTests: 3 },
      healthRunner: mapStaleHealthRunner,
      verifyRunner: okRunner,
      l2Runner: okRunner,
      dryRun: true,
    })

    assert.equal(rejectedByDefault.ok, false)
    assert.equal(rejectedByDefault.stageReached, 'L1')
    assert.equal(rejectedByDefault.status, 'rejected')

    const promoted = await evaluateEvolutionCycle({
      plan,
      worktreePath: dir,
      manifestPath,
      changedFiles: [plan.selectedTarget.path],
      evidenceDir: join(dir, 'evidence-allowed'),
      dataKind: 'simulated',
      previousReport,
      candidateReport,
      testDelta: { beforeTestCount: 10, afterTestCount: 13, addedRegressionTests: 3 },
      healthRunner: mapStaleHealthRunner,
      verifyRunner: okRunner,
      l2Runner: okRunner,
      allowMapStaleOnly: true,
      dryRun: true,
    })

    assert.equal(promoted.ok, true)
    assert.equal(promoted.stageReached, 'L3')
    assert.equal(promoted.status, 'promoted')

    const vetoed = await evaluateEvolutionCycle({
      plan,
      worktreePath: dir,
      manifestPath,
      changedFiles: [plan.selectedTarget.path, 'scripts/module_manifest.json'],
      evidenceDir: join(dir, 'evidence-vetoed'),
      dataKind: 'simulated',
      previousReport,
      candidateReport,
      testDelta: { beforeTestCount: 10, afterTestCount: 13, addedRegressionTests: 3 },
      healthRunner: mapStaleHealthRunner,
      verifyRunner: okRunner,
      l2Runner: okRunner,
      allowMapStaleOnly: true,
      dryRun: true,
    })

    assert.equal(vetoed.ok, false)
    assert.equal(vetoed.stageReached, 'L1')
    assert.equal(vetoed.status, 'tamper_vetoed')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('11. planEvolutionCycle merges Soma failure lineage while omitting somaFailurePaths preserves legacy shape', () => {
  const dir = makeTempDir()
  try {
    const manifestPath = writeManifest(dir)
    const somaPath = join(dir, 'soma_failures.jsonl')
    writeFileSync(
      somaPath,
      [
        JSON.stringify({
          failureClass: 'timeout',
          failureSignature: 'router_timeout_burst',
          targetModule: 'crates/axon-pool/src/router.rs',
          model: 'gemini-flash',
          slotId: 's1',
          sanitizedSummary: 'router timeout burst',
        }),
        JSON.stringify({
          failureClass: 'timeout',
          failureSignature: 'router_timeout_burst',
          targetModule: 'crates/axon-pool/src/router.rs',
          model: 'gemini-flash',
          slotId: 's2',
          sanitizedSummary: 'router timeout burst',
        }),
        JSON.stringify({
          failureClass: 'sandbox_denied',
          failureSignature: 'referee_denied',
          targetModule: 'crates/axon-pool/src/file_budget.rs',
          model: 'gemini-flash',
          slotId: 's3',
          sanitizedSummary: 'blocked referee write',
        }),
        '{broken-line',
      ].join('\n') + '\n',
      'utf8'
    )

    const legacyPlan = planEvolutionCycle({
      manifestPath,
      baseCommit: BASE_COMMIT,
      seed: 21,
      dryRun: true,
    })
    assert.equal('somaLineageSummary' in legacyPlan, false)

    const somaPlan = planEvolutionCycle({
      manifestPath,
      somaFailurePaths: [somaPath],
      baseCommit: BASE_COMMIT,
      seed: 21,
      dryRun: true,
    })
    assert.equal(somaPlan.selectedTarget.path, 'crates/axon-pool/src/router.rs')
    assert.equal(somaPlan.selectedTarget.failureCount, 2)
    assert.deepEqual(somaPlan.excludedRefereePaths, ['crates/axon-pool/src/file_budget.rs'])
    assert.deepEqual(somaPlan.somaLineageSummary, {
      files: [somaPath],
      loadedEvents: 3,
      invalidLines: 1,
      clusterCount: 2,
    })
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('12. CLI run-cycle.mjs plan supports repeatable and comma-separated --soma-failures flags', () => {
  const dir = makeTempDir()
  try {
    const manifestPath = writeManifest(dir)
    const somaA = join(dir, 'soma_a.jsonl')
    const somaB = join(dir, 'soma_b.jsonl')

    writeFileSync(
      somaA,
      [
        JSON.stringify({
          failureClass: 'empty_receipt',
          failureSignature: 'router_empty_1',
          targetModule: 'crates/axon-pool/src/router.rs',
          model: 'm1',
          sanitizedSummary: 'empty receipt 1',
        }),
        JSON.stringify({
          failureClass: 'timeout',
          failureSignature: 'daemon_timeout_1',
          targetModule: 'crates/axon-pool/src/daemon.rs',
          model: 'm1',
          sanitizedSummary: 'daemon timeout 1',
        }),
      ].join('\n') + '\n',
      'utf8'
    )
    writeFileSync(
      somaB,
      [
        JSON.stringify({
          failureClass: 'empty_receipt',
          failureSignature: 'router_empty_2',
          targetModule: 'crates/axon-pool/src/router.rs',
          model: 'm2',
          sanitizedSummary: 'empty receipt 2',
        }),
      ].join('\n') + '\n',
      'utf8'
    )

    const repeatedRes = spawnSync(
      process.execPath,
      [
        'scripts/evolution/run-cycle.mjs',
        'plan',
        '--manifest', manifestPath,
        '--soma-failures', somaA,
        '--soma-failures', somaB,
        '--base-commit', BASE_COMMIT,
        '--seed', '31',
        '--dry-run',
      ],
      { encoding: 'utf8' }
    )
    assert.equal(repeatedRes.status, 0, repeatedRes.stderr)
    const repeatedPlan = JSON.parse(repeatedRes.stdout)
    assert.equal(repeatedPlan.selectedTarget.path, 'crates/axon-pool/src/router.rs')
    assert.equal(repeatedPlan.selectedTarget.failureCount, 2)
    assert.equal(repeatedPlan.somaLineageSummary.loadedEvents, 3)

    const csvRes = spawnSync(
      process.execPath,
      [
        'scripts/evolution/run-cycle.mjs',
        'plan',
        '--manifest', manifestPath,
        '--soma-failures', `${somaA},${somaB}`,
        '--base-commit', BASE_COMMIT,
        '--seed', '31',
        '--dry-run',
      ],
      { encoding: 'utf8' }
    )
    assert.equal(csvRes.status, 0, csvRes.stderr)
    const csvPlan = JSON.parse(csvRes.stdout)
    assert.equal(csvPlan.selectedTarget.path, 'crates/axon-pool/src/router.rs')
    assert.equal(csvPlan.selectedTarget.failureCount, 2)
    assert.equal(csvPlan.somaLineageSummary.loadedEvents, 3)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})
