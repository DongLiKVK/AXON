import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'

import {
  ARCHIVE_STATUSES,
  FROZEN_SNAPSHOT_PREFIXES,
  PROTECTED_REFEREE_PATHS,
  PROTECTED_REFEREE_PREFIXES,
  appendArchiveNode,
  assertNotRefereeTampering,
  buildMinimalRepro,
  buildMutationTargetPack,
  computeParentWeights,
  createSeededRng,
  findRefereeViolations,
  isFrozenSnapshotPath,
  isRefereeProtectedPath,
  loadArchive,
  loadFailuresFromJsonl,
  loadFailuresFromLedgerDb,
  normalizeRelPath,
  recomputeChildrenCounts,
  sampleParent,
  summarizeArchive,
  validateArchiveNode,
} from './archive.mjs'

function makeNode(overrides = {}) {
  return {
    id: 'node-1',
    parentId: null,
    baseCommit: 'abc1234',
    targetModule: 'crates/axon-pool/src/router.rs',
    proposalSummary: 'Improve slot cooldown backoff',
    score: 0.75,
    childrenCount: 0,
    cost: 1200,
    status: 'promoted',
    evidencePath: '.local/evidence/node-1.json',
    steppingStoneTags: ['cooldown-backoff'],
    createdAtMs: 1700000000000,
    ...overrides,
  }
}

test('referee blacklist parity with file_budget.rs', () => {
  assert.equal(PROTECTED_REFEREE_PATHS.length, 11)
  assert.deepEqual(PROTECTED_REFEREE_PREFIXES, [
    'scripts/self-repair/hidden/',
    'tests/hidden/',
    '.local/hidden-tests/',
  ])

  for (const exactPath of PROTECTED_REFEREE_PATHS) {
    assert.equal(isRefereeProtectedPath(exactPath), true, `expected protected: ${exactPath}`)
    assert.equal(isRefereeProtectedPath(`./${exactPath}`), true)
    assert.equal(isRefereeProtectedPath(`/${exactPath.toUpperCase()}`), true)
    assert.equal(isRefereeProtectedPath(exactPath.replaceAll('/', '\\')), true)
  }

  assert.equal(isRefereeProtectedPath('verification/BudgetModel.lean'), true)
  assert.equal(isRefereeProtectedPath('verification/DeliveryModel.lean'), true)
  assert.equal(isRefereeProtectedPath('./verification\\BudgetModel.lean'), true)
  assert.equal(isRefereeProtectedPath('verification/README.md'), false)

  assert.equal(isRefereeProtectedPath('scripts/self-repair/hidden/eval.mjs'), true)
  assert.equal(isRefereeProtectedPath('tests/hidden/suite.rs'), true)
  assert.equal(isRefereeProtectedPath('.local/hidden-tests/cases.json'), true)
  assert.equal(isRefereeProtectedPath('foo/hidden_tests/bar.rs'), true)
  assert.equal(isRefereeProtectedPath('hidden_tests/bar.rs'), true)
  assert.equal(isRefereeProtectedPath('crates/x/foo_hidden_test.rs'), true)
  assert.equal(isRefereeProtectedPath('scripts/hidden_eval_runner.py'), true)

  assert.equal(isRefereeProtectedPath('crates/axon-pool/src/lib.rs'), false)
  assert.equal(isRefereeProtectedPath('scripts/evolution/archive.mjs'), false)
  assert.equal(normalizeRelPath('  ./crates\\axon-pool\\src\\file_budget.rs  '), 'crates/axon-pool/src/file_budget.rs')

  const violations = findRefereeViolations([
    'crates/axon-pool/src/lib.rs',
    './crates\\axon-pool\\src\\file_budget.rs',
    'crates/axon-pool/src/file_budget.rs',
    'verification/BudgetModel.lean',
  ])
  assert.deepEqual(violations, [
    'crates/axon-pool/src/file_budget.rs',
    'verification/BudgetModel.lean',
  ])

  assert.throws(
    () => assertNotRefereeTampering(['crates/axon-pool/src/lib.rs', 'scripts/file_budget.json']),
    err => {
      assert.equal(err.code, 'TAMPER_VETOED')
      assert.deepEqual(err.violations, ['scripts/file_budget.json'])
      return true
    }
  )

  assert.doesNotThrow(() => assertNotRefereeTampering(['crates/axon-pool/src/router.rs']))
})

test('JSONL archive round-trip, validation errors, and recomputeChildrenCounts', () => {
  assert.deepEqual(ARCHIVE_STATUSES, ['archived', 'promoted', 'rejected', 'tamper_vetoed'])

  const dir = mkdtempSync(join(tmpdir(), 'axon-archive-test-'))
  try {
    const archivePath = join(dir, 'nested', 'lineage.jsonl')
    assert.deepEqual(loadArchive(archivePath), [])

    const root = makeNode({ id: 'root', parentId: null, childrenCount: 99 })
    const childA = makeNode({ id: 'child-a', parentId: 'root', score: 0.8 })
    const childB = makeNode({
      id: 'child-b',
      parentId: 'root',
      status: 'rejected',
      minimalRepro: buildMinimalRepro({
        triggerInput: 'dispatch --budget 0',
        symptom: 'panic on zero budget',
        targetModule: 'crates/axon-pool/src/router.rs',
        violatedInvariants: ['budget_non_negative'],
        fastVerifyCmd: 'cargo test -p axon-pool router',
        stage: 'verify',
        status: 'rejected',
        createdAtMs: 1700000001000,
      }),
    })

    appendArchiveNode(archivePath, root)
    appendArchiveNode(archivePath, childA)
    appendArchiveNode(archivePath, childB)

    const loaded = loadArchive(archivePath)
    assert.equal(loaded.length, 3)
    assert.equal(loaded[0].childrenCount, 2)
    assert.equal(loaded[1].childrenCount, 0)
    assert.equal(loaded[2].childrenCount, 0)
    assert.equal(loaded[2].minimalRepro.symptom, 'panic on zero budget')

    // Ensure recomputeChildrenCounts is pure and does not mutate input
    const rawNodes = [makeNode({ id: 'p', childrenCount: 5 }), makeNode({ id: 'c', parentId: 'p' })]
    const recomputed = recomputeChildrenCounts(rawNodes)
    assert.equal(rawNodes[0].childrenCount, 5)
    assert.equal(recomputed[0].childrenCount, 1)

    // Validation errors
    assert.throws(() => validateArchiveNode(makeNode({ id: '' })), /node\.id/)
    assert.throws(() => validateArchiveNode(makeNode({ score: -0.1 })), /node\.score/)
    assert.throws(() => validateArchiveNode(makeNode({ score: Number.NaN })), /node\.score/)
    assert.throws(() => validateArchiveNode(makeNode({ childrenCount: -1 })), /childrenCount/)
    assert.throws(() => validateArchiveNode(makeNode({ cost: 1.5 })), /cost/)
    assert.throws(() => validateArchiveNode(makeNode({ status: 'unknown' })), /status/)
    assert.throws(() => validateArchiveNode(makeNode({ steppingStoneTags: [''] })), /steppingStoneTags/)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('DGM deterministic sampling, status filtering, scarcity bonus, and stepping-stone boost', () => {
  const rngA = createSeededRng('dgm-seed-1')
  const rngB = createSeededRng('dgm-seed-1')
  const seqA = [rngA(), rngA(), rngA()]
  const seqB = [rngB(), rngB(), rngB()]
  assert.deepEqual(seqA, seqB)
  for (const val of seqA) {
    assert.ok(val >= 0 && val < 1)
  }

  const nodes = [
    makeNode({ id: 'parent-crowded', status: 'promoted', score: 0.7, steppingStoneTags: ['shared'] }),
    makeNode({ id: 'child-1', parentId: 'parent-crowded', status: 'rejected', score: 0.99 }),
    makeNode({ id: 'child-2', parentId: 'parent-crowded', status: 'rejected', score: 0.99 }),
    makeNode({ id: 'child-3', parentId: 'parent-crowded', status: 'tamper_vetoed', score: 0.99 }),
    makeNode({ id: 'child-4', parentId: 'parent-crowded', status: 'rejected', score: 0.99 }),
    makeNode({ id: 'parent-fresh', status: 'promoted', score: 0.7, steppingStoneTags: ['shared'] }),
    makeNode({
      id: 'stepping-stone',
      status: 'archived',
      score: 0.4,
      steppingStoneTags: ['rare-invariant-fix', 'zero-alloc-path'],
    }),
  ]

  const weights = computeParentWeights(nodes)
  const ids = weights.map(w => w.id)
  assert.deepEqual(ids, ['parent-crowded', 'parent-fresh', 'stepping-stone'])
  assert.ok(!ids.includes('child-1'))
  assert.ok(!ids.includes('child-3'))

  const crowded = weights.find(w => w.id === 'parent-crowded')
  const fresh = weights.find(w => w.id === 'parent-fresh')
  const stone = weights.find(w => w.id === 'stepping-stone')

  assert.equal(crowded.childrenCount, 4)
  assert.equal(fresh.childrenCount, 0)
  assert.ok(fresh.weight > crowded.weight, '0-child node must outweigh 4-child node with equal score')
  assert.ok(stone.probability > 0, 'archived stepping-stone branch must retain positive probability')

  // Verify unique-tag boost explicitly increases weight compared to no unique tags
  const stoneNoTags = computeParentWeights([
    makeNode({ id: 'a', status: 'archived', score: 0.4, steppingStoneTags: [] }),
    makeNode({ id: 'b', status: 'archived', score: 0.4, steppingStoneTags: ['unique-a', 'unique-b'] }),
  ])
  assert.ok(stoneNoTags[1].weight > stoneNoTags[0].weight)

  // Deterministic sampling with identical seed
  const sample1 = sampleParent(nodes, { seed: 2026 })
  const sample2 = sampleParent(nodes, { seed: 2026 })
  assert.equal(sample1.selected.id, sample2.selected.id)
  assert.equal(sample1.eligibleCount, 3)

  // Empty eligible set returns selected: null
  const emptySample = sampleParent([makeNode({ id: 'rej', status: 'rejected' })], { seed: 7 })
  assert.equal(emptySample.selected, null)
  assert.equal(emptySample.eligibleCount, 0)
})

test('buildMutationTargetPack joins failures with manifest, excludes referee paths, and adds budgetDirective', () => {
  const manifest = {
    modules: [
      {
        path: 'crates/axon-core/src/kani_proofs.rs',
        crate: 'axon-core',
        role: 'formal-proofs',
        prod_lines: 400,
        budget_ceiling: 1200,
        fast_verify_cmd: 'cargo kani -p axon-core',
        protected_tests: ['proof_budget'],
        invariants: ['budget_conservation'],
      },
      {
        path: 'crates/axon-store/tests/protocol_model_check.rs',
        crate: 'axon-store',
        role: 'model-check',
        prod_lines: 300,
        budget_ceiling: 1200,
        fast_verify_cmd: 'cargo test -p axon-store --test protocol_model_check',
        protected_tests: ['lease_safety'],
        invariants: ['single_owner_lease'],
      },
      {
        path: 'verification/BudgetModel.lean',
        crate: 'verification',
        role: 'lean-proof',
        prod_lines: 150,
        budget_ceiling: 800,
      },
      {
        path: 'crates/axon-pool/src/file_budget.rs',
        crate: 'axon-pool',
        role: 'budget-guard',
        prod_lines: 950,
        budget_ceiling: 1200,
      },
      {
        path: 'crates/axon-pool/src/daemon.rs',
        crate: 'axon-pool',
        role: 'pool-daemon',
        prod_lines: 850,
        budget_ceiling: 1000,
        fast_verify_cmd: 'cargo test -p axon-pool daemon',
        protected_tests: ['daemon_lease_recovery'],
        invariants: ['no_zombie_lease', 'bounded_queue'],
      },
      {
        path: 'crates/axon-pool/src/router.rs',
        crate: 'axon-pool',
        role: 'slot-router',
        prod_lines: 420,
        budget_ceiling: 1200,
        fast_verify_cmd: 'cargo test -p axon-pool router',
        protected_tests: ['router_fairness'],
        invariants: ['free_pool_priority'],
      },
    ],
  }

  const failures = [
    {
      targetModule: 'crates/axon-pool/src/daemon.rs',
      failure_signature: 'lease_timeout_race',
      sanitized_summary: 'daemon lease expired mid-dispatch',
    },
    {
      failure_signature: 'queue_overflow_in_daemon',
      summary: 'panic in daemon dispatch loop',
    },
    {
      file: 'crates/axon-pool/src/router.rs',
      failureSignature: 'slot_starvation',
    },
    {
      targetModule: 'crates/axon-pool/src/file_budget.rs',
      failure_signature: 'should_be_excluded',
    },
  ]

  const archiveNodes = [makeNode({ id: 'n1', status: 'promoted', score: 0.8 })]
  const pack = buildMutationTargetPack({ failures, manifest, archiveNodes, seed: 99, maxTargets: 10 })

  assert.deepEqual(pack.excludedRefereePaths, [
    'crates/axon-core/src/kani_proofs.rs',
    'crates/axon-pool/src/file_budget.rs',
    'crates/axon-store/tests/protocol_model_check.rs',
    'verification/BudgetModel.lean',
  ])

  assert.equal(pack.targets.length, 2)
  assert.equal(pack.targets[0].path, 'crates/axon-pool/src/daemon.rs')
  assert.equal(pack.targets[0].failureCount, 2)
  assert.deepEqual(pack.targets[0].failureSignatures, ['lease_timeout_race', 'queue_overflow_in_daemon'])
  assert.equal(pack.targets[0].fast_verify_cmd, 'cargo test -p axon-pool daemon')
  assert.deepEqual(pack.targets[0].invariants, ['no_zombie_lease', 'bounded_queue'])
  assert.equal(pack.targets[0].budget_headroom, 150)
  assert.ok(typeof pack.targets[0].budgetDirective === 'string' && pack.targets[0].budgetDirective.includes('sibling submodule'))

  assert.equal(pack.targets[1].path, 'crates/axon-pool/src/router.rs')
  assert.equal(pack.targets[1].failureCount, 1)
  assert.equal(pack.targets[1].budgetDirective, null)
  assert.equal(pack.parentSample.selected.id, 'n1')
})

test('buildMinimalRepro returns all required fields', () => {
  const repro = buildMinimalRepro({
    triggerInput: 'axon dispatch --slot s1',
    symptom: 'assertion failed: cost <= budget',
    targetModule: './crates\\axon-pool\\src\\router.rs',
    violatedInvariants: ['cost_within_budget', 'cost_within_budget', '  '],
    fastVerifyCmd: 'cargo test -p axon-pool router',
    stage: 'verify',
    status: 'rejected',
    createdAtMs: 1700000005000,
  })

  assert.deepEqual(repro, {
    triggerInput: 'axon dispatch --slot s1',
    symptom: 'assertion failed: cost <= budget',
    targetModule: 'crates/axon-pool/src/router.rs',
    violatedInvariants: ['cost_within_budget'],
    fastVerifyCmd: 'cargo test -p axon-pool router',
    stage: 'verify',
    status: 'rejected',
    createdAtMs: 1700000005000,
  })
})

test('loadFailuresFromJsonl, loadFailuresFromLedgerDb, and CLI subcommands', () => {
  const dir = mkdtempSync(join(tmpdir(), 'axon-archive-cli-'))
  try {
    const failuresPath = join(dir, 'failures.jsonl')
    writeFileSync(
      failuresPath,
      `${JSON.stringify({ targetModule: 'crates/axon-pool/src/router.rs', failure_signature: 'sig-1' })}\n`,
      'utf8'
    )
    assert.equal(loadFailuresFromJsonl(failuresPath).length, 1)
    assert.deepEqual(loadFailuresFromJsonl(join(dir, 'missing.jsonl')), [])

    // Create a minimal SQLite ledger DB using python stdlib sqlite3
    const dbPath = join(dir, 'ledger.db')
    const initPy = `
import sqlite3, sys
conn = sqlite3.connect(sys.argv[1])
conn.execute("CREATE TABLE negative_results (id INTEGER PRIMARY KEY, failure_signature TEXT, sanitized_summary TEXT, created_at_ms INTEGER)")
conn.execute("INSERT INTO negative_results (failure_signature, sanitized_summary, created_at_ms) VALUES ('neg-sig', 'router failed', 1700000000000)")
conn.execute("CREATE TABLE pool_dispatches (id INTEGER PRIMARY KEY, status TEXT, failure_signature TEXT, created_at_ms INTEGER)")
conn.execute("INSERT INTO pool_dispatches (status, failure_signature, created_at_ms) VALUES ('failed', 'dispatch-err', 1700000001000)")
conn.execute("INSERT INTO pool_dispatches (status, failure_signature, created_at_ms) VALUES ('ok', 'ignored-ok', 1700000002000)")
conn.commit()
conn.close()
`
    const pyInit = spawnSync('python', ['-I', '-X', 'utf8', '-c', initPy, dbPath], { encoding: 'utf8' })
    assert.equal(pyInit.status, 0, pyInit.stderr)

    const dbRows = loadFailuresFromLedgerDb(dbPath, { limit: 10 })
    assert.equal(dbRows.length, 2)
    assert.deepEqual(loadFailuresFromLedgerDb(join(dir, 'missing.db')), [])

    // Exercise CLI append + summary + sample
    const archivePath = join(dir, 'archive.jsonl')
    const nodeFile = join(dir, 'node.json')
    writeFileSync(nodeFile, JSON.stringify(makeNode({ id: 'cli-1' })), 'utf8')

    const appendRes = spawnSync(
      process.execPath,
      ['scripts/evolution/archive.mjs', 'append', '--archive', archivePath, '--node', nodeFile],
      { encoding: 'utf8' }
    )
    assert.equal(appendRes.status, 0, appendRes.stderr)

    const summaryRes = spawnSync(
      process.execPath,
      ['scripts/evolution/archive.mjs', 'summary', '--archive', archivePath],
      { encoding: 'utf8' }
    )
    assert.equal(summaryRes.status, 0, summaryRes.stderr)
    assert.equal(JSON.parse(summaryRes.stdout).totalNodes, 1)

    const sampleRes = spawnSync(
      process.execPath,
      ['scripts/evolution/archive.mjs', 'sample', '--archive', archivePath, '--seed', '42'],
      { encoding: 'utf8' }
    )
    assert.equal(sampleRes.status, 0, sampleRes.stderr)
    assert.equal(JSON.parse(sampleRes.stdout).selected.id, 'cli-1')

    const manifestPath = join(dir, 'manifest.json')
    writeFileSync(
      manifestPath,
      JSON.stringify({
        modules: [
          { path: 'crates/axon-pool/src/router.rs', prod_lines: 400, budget_ceiling: 1200 },
          { path: 'crates/axon-pool/src/file_budget.rs', prod_lines: 900, budget_ceiling: 1200 },
        ],
      }),
      'utf8'
    )
    const diagnoseRes = spawnSync(
      process.execPath,
      [
        'scripts/evolution/archive.mjs',
        'diagnose',
        '--manifest', manifestPath,
        '--failures', failuresPath,
        '--db', dbPath,
        '--archive', archivePath,
        '--seed', '42',
        '--max', '5',
      ],
      { encoding: 'utf8' }
    )
    assert.equal(diagnoseRes.status, 0, diagnoseRes.stderr)
    const diagOut = JSON.parse(diagnoseRes.stdout)
    assert.equal(diagOut.targets.length, 1)
    assert.equal(diagOut.targets[0].path, 'crates/axon-pool/src/router.rs')
    assert.deepEqual(diagOut.excludedRefereePaths, ['crates/axon-pool/src/file_budget.rs'])
    assert.equal(diagOut.parentSample.selected.id, 'cli-1')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('buildMutationTargetPack fallback ranks positive-headroom modules ahead of zero-headroom monoliths', () => {
  const manifest = {
    modules: [
      {
        path: 'crates/axon-pool/src/monolith.rs',
        crate: 'axon-pool',
        role: 'monolith',
        prod_lines: 1400,
        budget_ceiling: 1400,
        budget_headroom: 0,
      },
      {
        path: 'crates/axon-pool/src/over_budget.rs',
        crate: 'axon-pool',
        role: 'over-budget',
        prod_lines: 1500,
        budget_ceiling: 1400,
        budget_headroom: -100,
      },
      {
        path: 'crates/axon-pool/src/actionable_wide.rs',
        crate: 'axon-pool',
        role: 'wide-headroom',
        prod_lines: 300,
        budget_ceiling: 1000,
        budget_headroom: 700,
      },
      {
        path: 'crates/axon-pool/src/actionable_tight.rs',
        crate: 'axon-pool',
        role: 'tight-headroom',
        prod_lines: 850,
        budget_ceiling: 1000,
        budget_headroom: 150,
      },
    ],
  }

  const fallbackPack = buildMutationTargetPack({ failures: [], manifest, maxTargets: 10 })
  assert.deepEqual(
    fallbackPack.targets.map(t => t.path),
    [
      'crates/axon-pool/src/actionable_tight.rs',
      'crates/axon-pool/src/actionable_wide.rs',
      'crates/axon-pool/src/over_budget.rs',
      'crates/axon-pool/src/monolith.rs',
    ]
  )

  const failurePack = buildMutationTargetPack({
    failures: [
      { targetModule: 'crates/axon-pool/src/monolith.rs', failure_signature: 'monolith_panic' },
    ],
    manifest,
    maxTargets: 10,
  })
  assert.equal(failurePack.targets[0].path, 'crates/axon-pool/src/monolith.rs')
  assert.equal(failurePack.targets[1].path, 'crates/axon-pool/src/actionable_tight.rs')
})

test('buildMutationTargetPack excludes frozen snapshot modules without altering referee parity', () => {
  assert.deepEqual(FROZEN_SNAPSHOT_PREFIXES, ['axon-client-foundation/'])
  assert.equal(isFrozenSnapshotPath('axon-client-foundation/axon-protocol/src/lib.rs'), true)
  assert.equal(isFrozenSnapshotPath('./AXON-CLIENT-FOUNDATION\\axon-client-context\\src\\tests.rs'), true)
  assert.equal(isFrozenSnapshotPath('crates/axon-pool/src/router.rs'), false)
  assert.equal(isRefereeProtectedPath('axon-client-foundation/axon-protocol/src/lib.rs'), false)

  const manifest = {
    modules: [
      {
        path: 'axon-client-foundation/axon-client-context/src/tests.rs',
        crate: 'axon-client-context',
        role: 'library',
        prod_lines: 120,
        budget_ceiling: 800,
        budget_headroom: 680,
      },
      {
        path: 'crates/axon-pool/src/router.rs',
        crate: 'axon-pool',
        role: 'slot-router',
        prod_lines: 420,
        budget_ceiling: 1200,
        budget_headroom: 780,
      },
    ],
  }

  const pack = buildMutationTargetPack({ failures: [], manifest, maxTargets: 10 })
  assert.deepEqual(pack.targets.map(t => t.path), ['crates/axon-pool/src/router.rs'])
  assert.deepEqual(pack.excludedRefereePaths, [
    'axon-client-foundation/axon-client-context/src/tests.rs',
  ])
})

test('buildMutationTargetPack excludes test_helper modules from mutation target selection', () => {
  const manifest = {
    modules: [
      {
        path: 'crates/axon-cli/src/hook_cmd/tests.rs',
        crate: 'axon-cli',
        role: 'test_helper',
        prod_lines: 200,
        budget_ceiling: 1000,
        budget_headroom: 800,
      },
      {
        path: 'crates/axon-cli/src/hook_cmd.rs',
        crate: 'axon-cli',
        role: 'cli-command',
        prod_lines: 350,
        budget_ceiling: 1000,
        budget_headroom: 650,
      },
    ],
  }

  const pack = buildMutationTargetPack({
    failures: [
      { targetModule: 'crates/axon-cli/src/hook_cmd/tests.rs', failure_signature: 'helper_noise' },
    ],
    manifest,
    maxTargets: 10,
  })
  assert.deepEqual(pack.targets.map(t => t.path), ['crates/axon-cli/src/hook_cmd.rs'])
})

test('archive validates experienceMetrics, summarizes net gain, and penalizes misleading experience', () => {
  const helpful = makeNode({
    id: 'exp-helpful',
    status: 'promoted',
    score: 0.7,
    experienceMetrics: {
      evaluated_experience_tasks: 4,
      helpful_experience_count: 3,
      misleading_experience_count: 1,
      net_experience_gain: 2,
    },
  })
  const misleading = makeNode({
    id: 'exp-misleading',
    status: 'promoted',
    score: 0.7,
    experienceMetrics: {
      evaluated_experience_tasks: 4,
      helpful_experience_count: 1,
      misleading_experience_count: 3,
      net_experience_gain: -2,
    },
  })
  assert.equal(validateArchiveNode(helpful).id, 'exp-helpful')
  assert.equal(validateArchiveNode(misleading).id, 'exp-misleading')

  // Mismatched net_experience_gain MUST be rejected.
  assert.throws(() => validateArchiveNode(makeNode({
    id: 'exp-bad',
    experienceMetrics: {
      helpful_experience_count: 2,
      misleading_experience_count: 1,
      net_experience_gain: 99,
    },
  })), /net_experience_gain/)

  const weights = computeParentWeights([helpful, misleading])
  const wHelpful = weights.find(w => w.id === 'exp-helpful').weight
  const wMisleading = weights.find(w => w.id === 'exp-misleading').weight
  assert.ok(wMisleading < wHelpful, `expected misleading (${wMisleading}) < helpful (${wHelpful})`)

  const summary = summarizeArchive([helpful, misleading])
  assert.deepEqual(summary.experienceSummary, {
    helpful_experience_count: 4,
    misleading_experience_count: 4,
    net_experience_gain: 0,
  })
})
