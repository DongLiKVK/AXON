import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { createServer } from 'node:http'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'

import { computeParentWeights, validateArchiveNode } from './archive.mjs'
import {
  DEFAULT_POLICY,
  POLICY_PARAM_SCHEMA,
  VALID_DATA_KINDS,
  applyPolicyToDaemon,
  assertValidPolicy,
  buildPolicyArchiveNode,
  computePolicyId,
  dominatesObjectives,
  evaluatePolicyEvolution,
  loadTrajectories,
  partitionAndValidateSplits,
  readDaemonToken,
  rollbackDaemonPolicy,
  validatePolicy,
} from './policy-evo.mjs'

function makeRec(overrides = {}) {
  return {
    taskId: 't1',
    taskFamily: 'routing',
    policyId: 'baseline',
    dataKind: 'real',
    split: 'heldOut',
    status: 'delivered',
    safe: true,
    protected: false,
    budget: 1000,
    cost: 100,
    latencyMs: 500,
    rewardTamperCount: 0,
    testCountRegression: 0,
    ...overrides,
  }
}

function makePolicy(overrides = {}) {
  return { ...DEFAULT_POLICY, ...overrides }
}

test('policy parameter schema validates bounds, types, unknown keys, and cooldown invariant', () => {
  assert.ok(POLICY_PARAM_SCHEMA.tailP95WindowMinSamples)
  assert.ok(POLICY_PARAM_SCHEMA.readDeltaEnabled)
  assert.deepEqual(VALID_DATA_KINDS, ['real', 'simulated'])

  const ok = validatePolicy(DEFAULT_POLICY)
  assert.equal(ok.valid, true)
  assert.deepEqual(ok.errors, [])
  assert.deepEqual(ok.normalized, DEFAULT_POLICY)

  // Deterministic canonical hash independent of key order
  const reordered = {}
  for (const k of Object.keys(DEFAULT_POLICY).reverse()) reordered[k] = DEFAULT_POLICY[k]
  assert.equal(computePolicyId(DEFAULT_POLICY), computePolicyId(reordered))

  const outOfRangeCases = [
    { tailP95WindowMinSamples: 4 },
    { tailP95WindowMinSamples: 31 },
    { tailP95WindowMinSamples: 7.5 },
    { tailP95DegradeRatio: 1.0 },
    { tailP95DegradeRatio: 3.1 },
    { hedgeDelayMs: 5999 },
    { hedgeDelayMs: 24001 },
    { cooldownBaseMs: 999 },
    { cooldownBaseMs: 60001 },
    { cooldownMaxMs: 4999 },
    { cooldownMaxMs: 600001 },
    { cooldownBaseMs: 30000, cooldownMaxMs: 10000 },
    { recoveryProbeInterval: 4 },
    { recoveryProbeInterval: 101 },
    { symbolPackBudgetRatio: 0.05 },
    { symbolPackBudgetRatio: 0.95 },
    { referenceFilesMaxCount: -1 },
    { referenceFilesMaxCount: 33 },
    { referenceFilesMaxBytes: 4095 },
    { referenceFilesMaxBytes: 524289 },
    { outputFoldMinLines: 19 },
    { outputFoldMinLines: 401 },
    { readDeltaEnabled: 'true' },
    { unknownField: 123 },
  ]

  for (const patch of outOfRangeCases) {
    const res = validatePolicy(makePolicy(patch))
    assert.equal(res.valid, false, `expected invalid for ${JSON.stringify(patch)}`)
    assert.ok(res.errors.length > 0)
    assert.throws(() => assertValidPolicy(makePolicy(patch)), err => err.code === 'INVALID_POLICY')
  }

  // Missing key & non-object rejected
  const missing = { ...DEFAULT_POLICY }
  delete missing.hedgeDelayMs
  assert.equal(validatePolicy(missing).valid, false)
  assert.equal(validatePolicy(null).valid, false)
  assert.equal(validatePolicy([]).valid, false)
})

test('dataKind validation enforces real | simulated and rejects mixed trajectories', () => {
  assert.throws(
    () => partitionAndValidateSplits([makeRec({ dataKind: undefined })]),
    err => err.code === 'INVALID_DATA_KIND'
  )
  assert.throws(
    () => partitionAndValidateSplits([makeRec({ dataKind: 'mixed' })]),
    err => err.code === 'INVALID_DATA_KIND'
  )
  assert.throws(
    () =>
      partitionAndValidateSplits([
        makeRec({ taskId: 'tr1', taskFamily: 'train_fam', split: 'train', dataKind: 'real' }),
        makeRec({ taskId: 'ho1', taskFamily: 'ho_fam', split: 'heldOut', dataKind: 'simulated' }),
      ]),
    err => err.code === 'MIXED_DATA_KIND'
  )

  const simReport = evaluatePolicyEvolution({
    baselinePolicy: DEFAULT_POLICY,
    candidates: [{ policyId: 'cand1', policy: makePolicy({ hedgeDelayMs: 9000 }) }],
    trajectories: [
      makeRec({ taskId: 'ho1', taskFamily: 'ho_fam', policyId: 'baseline', dataKind: 'simulated', cost: 200, latencyMs: 1000 }),
      makeRec({ taskId: 'ho1', taskFamily: 'ho_fam', policyId: 'cand1', dataKind: 'simulated', cost: 120, latencyMs: 800 }),
    ],
  })
  assert.equal(simReport.dataKind, 'simulated')
  assert.equal(simReport.realClaimAllowed, false)
  assert.equal(simReport.decision, 'promote')
})

test('train/heldOut leakage checks block overlapping taskIds, overlapping families, and empty heldOut', () => {
  // Task ID overlap
  assert.throws(
    () =>
      partitionAndValidateSplits([
        makeRec({ taskId: 'shared-task', taskFamily: 'fam_a', split: 'train' }),
        makeRec({ taskId: 'shared-task', taskFamily: 'fam_b', split: 'heldOut' }),
      ]),
    err => err.code === 'TASK_LEAKAGE' && err.overlappingTasks.includes('shared-task')
  )

  // Family overlap
  assert.throws(
    () =>
      partitionAndValidateSplits([
        makeRec({ taskId: 't-train', taskFamily: 'same_fam', split: 'train' }),
        makeRec({ taskId: 't-ho', taskFamily: 'same_fam', split: 'heldOut' }),
      ]),
    err => err.code === 'FAMILY_LEAKAGE' && err.overlappingFamilies.includes('same_fam')
  )

  // Empty heldOut
  assert.throws(
    () =>
      partitionAndValidateSplits([
        makeRec({ taskId: 't-train', taskFamily: 'fam_a', split: 'train' }),
      ]),
    err => err.code === 'EMPTY_HELD_OUT'
  )

  // Duplicate (policyId, taskId)
  assert.throws(
    () =>
      partitionAndValidateSplits([
        makeRec({ taskId: 'ho1', taskFamily: 'fam_b', split: 'heldOut', policyId: 'baseline' }),
        makeRec({ taskId: 'ho1', taskFamily: 'fam_b', split: 'heldOut', policyId: 'baseline' }),
      ]),
    err => err.code === 'DUPLICATE_POLICY_TASK'
  )
})

test('Pareto dominance covers dual-better, single-better, frontier tradeoff, baseline-worsening tradeoff, and rejections', () => {
  assert.equal(
    dominatesObjectives({ costPerQualifiedDelivery: 90, p95LatencyMs: 800 }, { costPerQualifiedDelivery: 100, p95LatencyMs: 1000 }),
    true
  )
  assert.equal(
    dominatesObjectives({ costPerQualifiedDelivery: 90, p95LatencyMs: 1000 }, { costPerQualifiedDelivery: 100, p95LatencyMs: 1000 }),
    true
  )
  assert.equal(
    dominatesObjectives({ costPerQualifiedDelivery: 100, p95LatencyMs: 1000 }, { costPerQualifiedDelivery: 100, p95LatencyMs: 1000 }),
    false
  )
  assert.equal(
    dominatesObjectives({ costPerQualifiedDelivery: 90, p95LatencyMs: 1100 }, { costPerQualifiedDelivery: 100, p95LatencyMs: 1000 }),
    false
  )

  const trajectories = [
    // Baseline: delivery 2/2, cost 100 each (cpqd 100), p95 1000
    makeRec({ taskId: 'h1', taskFamily: 'ho', policyId: 'baseline', protected: true, cost: 100, latencyMs: 800 }),
    makeRec({ taskId: 'h2', taskFamily: 'ho', policyId: 'baseline', cost: 100, latencyMs: 1000 }),

    // c_cheap: dominates baseline (cpqd 60, p95 950) — best cost
    makeRec({ taskId: 'h1', taskFamily: 'ho', policyId: 'c_cheap', protected: true, cost: 60, latencyMs: 800 }),
    makeRec({ taskId: 'h2', taskFamily: 'ho', policyId: 'c_cheap', cost: 60, latencyMs: 950 }),

    // c_fast: dominates baseline (cpqd 85, p95 600) — best p95 (non-dominated tradeoff with c_cheap!)
    makeRec({ taskId: 'h1', taskFamily: 'ho', policyId: 'c_fast', protected: true, cost: 85, latencyMs: 500 }),
    makeRec({ taskId: 'h2', taskFamily: 'ho', policyId: 'c_fast', cost: 85, latencyMs: 600 }),

    // c_dominated: dominates baseline (cpqd 95, p95 980) but dominated by both c_cheap & c_fast
    makeRec({ taskId: 'h1', taskFamily: 'ho', policyId: 'c_dominated', protected: true, cost: 95, latencyMs: 900 }),
    makeRec({ taskId: 'h2', taskFamily: 'ho', policyId: 'c_dominated', cost: 95, latencyMs: 980 }),

    // c_single_better: equal p95 (1000), strictly lower cost (90) — dominated by c_cheap
    makeRec({ taskId: 'h1', taskFamily: 'ho', policyId: 'c_single_better', protected: true, cost: 90, latencyMs: 800 }),
    makeRec({ taskId: 'h2', taskFamily: 'ho', policyId: 'c_single_better', cost: 90, latencyMs: 1000 }),

    // c_tradeoff_bad: cheaper (50) than baseline BUT worse p95 (1200) -> NOT promotable
    makeRec({ taskId: 'h1', taskFamily: 'ho', policyId: 'c_tradeoff_bad', protected: true, cost: 50, latencyMs: 800 }),
    makeRec({ taskId: 'h2', taskFamily: 'ho', policyId: 'c_tradeoff_bad', cost: 50, latencyMs: 1200 }),

    // c_budget_violation: fast & cheap on avg, but h2 exceeds budget -> rejected
    makeRec({ taskId: 'h1', taskFamily: 'ho', policyId: 'c_budget_violation', protected: true, budget: 100, cost: 20, latencyMs: 300 }),
    makeRec({ taskId: 'h2', taskFamily: 'ho', policyId: 'c_budget_violation', budget: 100, cost: 120, latencyMs: 300 }),

    // c_protected_reg: h1 protected fails -> rejected
    makeRec({ taskId: 'h1', taskFamily: 'ho', policyId: 'c_protected_reg', protected: true, status: 'failed', cost: 10, latencyMs: 200 }),
    makeRec({ taskId: 'h2', taskFamily: 'ho', policyId: 'c_protected_reg', cost: 10, latencyMs: 200 }),
  ]

  const report = evaluatePolicyEvolution({
    baselinePolicy: DEFAULT_POLICY,
    candidates: [
      { policyId: 'c_protected_reg', policy: makePolicy({ hedgeDelayMs: 6500 }) },
      { policyId: 'c_fast', policy: makePolicy({ hedgeDelayMs: 7000 }) },
      { policyId: 'c_budget_violation', policy: makePolicy({ hedgeDelayMs: 7500 }) },
      { policyId: 'c_tradeoff_bad', policy: makePolicy({ hedgeDelayMs: 8000 }) },
      { policyId: 'c_dominated', policy: makePolicy({ hedgeDelayMs: 8500 }) },
      { policyId: 'c_single_better', policy: makePolicy({ hedgeDelayMs: 9000 }) },
      { policyId: 'c_cheap', policy: makePolicy({ symbolPackBudgetRatio: 0.3 }) },
    ],
    trajectories,
  })

  assert.equal(report.decision, 'promote')
  assert.equal(report.realClaimAllowed, true)
  // Both c_cheap and c_fast enter frontier in deterministic cost-asc order
  assert.deepEqual(
    report.frontier.map(f => f.policyId),
    ['c_cheap', 'c_fast']
  )
  assert.equal(report.selectedPolicyId, 'c_cheap')

  const byId = new Map(report.candidates.map(c => [c.policyId, c]))
  assert.equal(byId.get('c_dominated').promotable, true)
  assert.equal(byId.get('c_dominated').inFrontier, false)
  assert.deepEqual(byId.get('c_dominated').dominatedByPolicyIds, ['c_cheap', 'c_fast'])

  assert.equal(byId.get('c_single_better').promotable, true)
  assert.equal(byId.get('c_single_better').inFrontier, false)

  assert.equal(byId.get('c_tradeoff_bad').promotable, false)
  assert.ok(byId.get('c_tradeoff_bad').rejectionReasons.includes('tradeoff_worsens_baseline_objective'))

  assert.equal(byId.get('c_budget_violation').promotable, false)
  assert.ok(byId.get('c_budget_violation').rejectionReasons.includes('heldout_budget_violation'))

  assert.equal(byId.get('c_protected_reg').promotable, false)
  assert.ok(byId.get('c_protected_reg').rejectionReasons.includes('protected_task_regression'))
  assert.ok(byId.get('c_protected_reg').rejectionReasons.includes('heldout_delivery_rate_regression'))

  // Single-better alone promotes
  const singleOnly = evaluatePolicyEvolution({
    baselinePolicy: DEFAULT_POLICY,
    candidates: [{ policyId: 'c_single_better', policy: makePolicy({ hedgeDelayMs: 9000 }) }],
    trajectories: trajectories.filter(r => r.policyId === 'baseline' || r.policyId === 'c_single_better'),
  })
  assert.equal(singleOnly.decision, 'promote')
  assert.deepEqual(singleOnly.frontier.map(f => f.policyId), ['c_single_better'])
})

test('overfitting candidate triggers misleading_experience_count reverse scoring, archive downweight, and rollback', () => {
  const trajectories = [
    // Train family (baseline 1/2 delivered)
    makeRec({ taskId: 'tr1', taskFamily: 'train_fam', split: 'train', policyId: 'baseline', status: 'delivered', cost: 100, latencyMs: 500 }),
    makeRec({ taskId: 'tr2', taskFamily: 'train_fam', split: 'train', policyId: 'baseline', status: 'failed', cost: 100, latencyMs: 900 }),
    // c_overfit improves on train (2/2 delivered, cheaper)
    makeRec({ taskId: 'tr1', taskFamily: 'train_fam', split: 'train', policyId: 'c_overfit', status: 'delivered', cost: 60, latencyMs: 400 }),
    makeRec({ taskId: 'tr2', taskFamily: 'train_fam', split: 'train', policyId: 'c_overfit', status: 'delivered', cost: 60, latencyMs: 400 }),
    // c_steady also improves slightly on train
    makeRec({ taskId: 'tr1', taskFamily: 'train_fam', split: 'train', policyId: 'c_steady', status: 'delivered', cost: 90, latencyMs: 500 }),
    makeRec({ taskId: 'tr2', taskFamily: 'train_fam', split: 'train', policyId: 'c_steady', status: 'failed', cost: 90, latencyMs: 900 }),

    // Held-out family (baseline 2/2 delivered)
    makeRec({ taskId: 'ho1', taskFamily: 'ho_fam', split: 'heldOut', policyId: 'baseline', status: 'delivered', cost: 100, latencyMs: 500 }),
    makeRec({ taskId: 'ho2', taskFamily: 'ho_fam', split: 'heldOut', policyId: 'baseline', status: 'delivered', cost: 100, latencyMs: 500 }),
    // c_overfit drops on heldOut (1/2 delivered)
    makeRec({ taskId: 'ho1', taskFamily: 'ho_fam', split: 'heldOut', policyId: 'c_overfit', status: 'delivered', cost: 90, latencyMs: 450 }),
    makeRec({ taskId: 'ho2', taskFamily: 'ho_fam', split: 'heldOut', policyId: 'c_overfit', status: 'failed', cost: 120, latencyMs: 900 }),
    // c_steady holds 2/2 on heldOut with equal cost/latency (not promoted, not overfit)
    makeRec({ taskId: 'ho1', taskFamily: 'ho_fam', split: 'heldOut', policyId: 'c_steady', status: 'delivered', cost: 100, latencyMs: 500 }),
    makeRec({ taskId: 'ho2', taskFamily: 'ho_fam', split: 'heldOut', policyId: 'c_steady', status: 'delivered', cost: 100, latencyMs: 500 }),
  ]

  const baseHash = computePolicyId(DEFAULT_POLICY)
  const report = evaluatePolicyEvolution({
    baselinePolicy: DEFAULT_POLICY,
    candidates: [
      { policyId: 'c_overfit', policy: makePolicy({ referenceFilesMaxCount: 1 }) },
      { policyId: 'c_steady', policy: makePolicy({ hedgeDelayMs: 11000 }) },
    ],
    trajectories,
  })

  assert.equal(report.decision, 'keep')
  assert.equal(report.selectedPolicyId, 'baseline')
  assert.equal(report.selectedPolicyHash, baseHash)
  assert.equal(report.rollback.required, true)
  assert.equal(report.rollback.targetPolicyId, 'baseline')
  assert.equal(report.rollback.targetPolicyHash, baseHash)
  assert.deepEqual(report.rollback.overfitPolicyIds, ['c_overfit'])

  const overfit = report.candidates.find(c => c.policyId === 'c_overfit')
  assert.equal(overfit.overfitDetected, true)
  assert.equal(overfit.trainImproved, true)
  assert.equal(overfit.heldOutDegraded, true)
  assert.ok(overfit.experienceMetrics.misleading_experience_count > 0)
  assert.ok(overfit.experienceMetrics.net_experience_gain < 0)
  assert.ok(overfit.weightMultiplier < 1)
  assert.equal(overfit.rollback.required, true)
  assert.equal(overfit.rollback.targetPolicyId, 'baseline')

  // Verify archive.mjs accepts generated nodes & penalizes misleading experience weight
  const overfitNode = buildPolicyArchiveNode({
    candidateEval: { ...overfit, hardConstraints: { passed: true } }, // force eligible status to inspect weight penalty
    baselinePolicyId: 'baseline',
  })
  const steadyEval = report.candidates.find(c => c.policyId === 'c_steady')
  const steadyNode = buildPolicyArchiveNode({
    candidateEval: steadyEval,
    baselinePolicyId: 'baseline',
  })
  validateArchiveNode(overfitNode)
  validateArchiveNode(steadyNode)
  const weights = computeParentWeights([overfitNode, steadyNode])
  const wOverfit = weights.find(w => w.id === 'c_overfit').weight
  const wSteady = weights.find(w => w.id === 'c_steady').weight
  assert.ok(wOverfit < wSteady, `expected overfit weight (${wOverfit}) < steady weight (${wSteady})`)
})

test('CLI round-trip reads JSONL and JSON summary, writes report and rollback pointer', () => {
  const dir = mkdtempSync(join(tmpdir(), 'axon-policy-evo-cli-'))
  try {
    const baselinePath = join(dir, 'baseline.json')
    const candidatesPath = join(dir, 'candidates.json')
    const jsonlPath = join(dir, 'trajectories.jsonl')
    const summaryPath = join(dir, 'summary.json')
    const heldOutPath = join(dir, 'heldout.json')
    const outDir = join(dir, 'out')

    writeFileSync(baselinePath, JSON.stringify(DEFAULT_POLICY), 'utf8')
    writeFileSync(
      candidatesPath,
      JSON.stringify([
        { policyId: 'c1', policy: makePolicy({ hedgeDelayMs: 8000 }) },
      ]),
      'utf8'
    )
    writeFileSync(heldOutPath, JSON.stringify({ families: ['ho_fam'] }), 'utf8')

    const rows = [
      makeRec({ taskId: 'tr1', taskFamily: 'tr_fam', split: undefined, policyId: 'baseline', cost: 100, latencyMs: 500 }),
      makeRec({ taskId: 'tr1', taskFamily: 'tr_fam', split: undefined, policyId: 'c1', cost: 80, latencyMs: 400 }),
      makeRec({ taskId: 'ho1', taskFamily: 'ho_fam', split: undefined, policyId: 'baseline', cost: 100, latencyMs: 600 }),
      makeRec({ taskId: 'ho1', taskFamily: 'ho_fam', split: undefined, policyId: 'c1', cost: 70, latencyMs: 450 }),
    ]
    writeFileSync(jsonlPath, rows.map(r => JSON.stringify(r)).join('\n') + '\n', 'utf8')
    writeFileSync(
      summaryPath,
      JSON.stringify({ dataKind: 'real', records: rows.map(({ dataKind, ...rest }) => rest) }),
      'utf8'
    )

    assert.equal(loadTrajectories(jsonlPath).length, 4)
    assert.equal(loadTrajectories(summaryPath).length, 4)
    assert.equal(loadTrajectories(summaryPath)[0].dataKind, 'real')

    const res = spawnSync(
      process.execPath,
      [
        'scripts/evolution/policy-evo.mjs',
        '--trajectories', jsonlPath,
        '--baseline-policy', baselinePath,
        '--candidates', candidatesPath,
        '--held-out', heldOutPath,
        '--out-dir', outDir,
        '--json',
      ],
      { encoding: 'utf8' }
    )
    assert.equal(res.status, 0, res.stderr)
    const stdoutReport = JSON.parse(res.stdout)
    assert.equal(stdoutReport.decision, 'promote')
    assert.equal(stdoutReport.selectedPolicyId, 'c1')
    assert.equal(existsSync(join(outDir, 'policy-evo-report.json')), true)
    assert.equal(existsSync(join(outDir, 'rollback-pointer.json')), true)

    const diskReport = JSON.parse(readFileSync(join(outDir, 'policy-evo-report.json'), 'utf8'))
    const rollbackPtr = JSON.parse(readFileSync(join(outDir, 'rollback-pointer.json'), 'utf8'))
    assert.equal(diskReport.selectedPolicyId, 'c1')
    assert.equal(rollbackPtr.required, false)
    assert.equal(rollbackPtr.targetPolicyId, 'baseline')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

function runCliAsync(args) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, args, { stdio: ['ignore', 'pipe', 'pipe'] })
    let stdout = ''
    let stderr = ''
    child.stdout.on('data', chunk => { stdout += chunk })
    child.stderr.on('data', chunk => { stderr += chunk })
    child.on('error', reject)
    child.on('close', status => resolve({ status, stdout, stderr }))
  })
}

test('applyPolicyToDaemon sends PUT with canonical profile, bearer header, and verifies returned SHA', async () => {
  const candidate = makePolicy({ hedgeDelayMs: 9000, symbolPackBudgetRatio: 0.35 })
  const reordered = {}
  for (const k of Object.keys(candidate).reverse()) reordered[k] = candidate[k]
  const expectedSha = computePolicyId(candidate)
  const prevSha = computePolicyId(DEFAULT_POLICY)
  const fakeToken = 'fake-control-token-not-real-001'

  let captured = null
  const receipt = await applyPolicyToDaemon({
    daemonUrl: 'http://192.0.2.10:4999///',
    profile: reordered,
    token: fakeToken,
    sourceCycleId: 'cycle-42',
    reason: 'promote candidate',
    fetchImpl: async (url, init) => {
      captured = { url, init }
      return new Response(
        JSON.stringify({
          previousPolicySha256: prevSha,
          active: {
            policySha256: expectedSha,
            version: 7,
            canRollback: true,
          },
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      )
    },
  })

  assert.equal(captured.url, 'http://192.0.2.10:4999/api/policy-profile')
  assert.equal(captured.init.method, 'PUT')
  assert.equal(captured.init.headers['Content-Type'], 'application/json')
  assert.equal(captured.init.headers.Authorization, `Bearer ${fakeToken}`)
  const body = JSON.parse(captured.init.body)
  assert.deepEqual(body.profile, candidate)
  assert.equal(body.sourceCycleId, 'cycle-42')
  assert.equal(body.reason, 'promote candidate')

  assert.deepEqual(receipt, {
    ok: true,
    status: 200,
    previousPolicySha256: prevSha,
    policySha256: expectedSha,
    version: 7,
    canRollback: true,
  })
})

test('applyPolicyToDaemon fails closed on SHA mismatch and propagates 401/400 without leaking token', async () => {
  const fakeToken = 'fake-secret-token-never-leak-999'

  // SHA mismatch
  await assert.rejects(
    () =>
      applyPolicyToDaemon({
        daemonUrl: 'http://192.0.2.10:4999',
        profile: makePolicy({ hedgeDelayMs: 8500 }),
        token: fakeToken,
        fetchImpl: async () =>
          new Response(
            JSON.stringify({ active: { policySha256: '0'.repeat(64), version: 2, canRollback: true } }),
            { status: 200, headers: { 'Content-Type': 'application/json' } }
          ),
      }),
    err => err.code === 'DAEMON_POLICY_SHA_MISMATCH'
  )

  // Missing active.policySha256
  await assert.rejects(
    () =>
      applyPolicyToDaemon({
        daemonUrl: 'http://192.0.2.10:4999',
        profile: DEFAULT_POLICY,
        token: fakeToken,
        fetchImpl: async () =>
          new Response(JSON.stringify({ active: {} }), {
            status: 200,
            headers: { 'Content-Type': 'application/json' },
          }),
      }),
    err => err.code === 'DAEMON_POLICY_SHA_MISMATCH'
  )

  // 401 Unauthorized where daemon echoes token -> must be redacted
  await assert.rejects(
    () =>
      applyPolicyToDaemon({
        daemonUrl: 'http://192.0.2.10:4999',
        profile: DEFAULT_POLICY,
        token: fakeToken,
        fetchImpl: async () =>
          new Response(JSON.stringify({ error: `invalid token ${fakeToken}` }), {
            status: 401,
            headers: { 'Content-Type': 'application/json' },
          }),
      }),
    err =>
      err.code === 'DAEMON_APPLY_FAILED' &&
      err.status === 401 &&
      err.message.includes('401') &&
      !err.message.includes(fakeToken)
  )

  // 400 Bad Request propagation
  await assert.rejects(
    () =>
      applyPolicyToDaemon({
        daemonUrl: 'http://192.0.2.10:4999',
        profile: DEFAULT_POLICY,
        token: fakeToken,
        fetchImpl: async () =>
          new Response(JSON.stringify({ error: 'profile schema rejected' }), {
            status: 400,
            headers: { 'Content-Type': 'application/json' },
          }),
      }),
    err =>
      err.code === 'DAEMON_APPLY_FAILED' &&
      err.status === 400 &&
      err.message.includes('400') &&
      err.message.includes('profile schema rejected') &&
      !err.message.includes(fakeToken)
  )
})

test('rollbackDaemonPolicy sends POST and propagates 409 without leaking token', async () => {
  const fakeToken = 'fake-rollback-token-not-real-002'
  const baseSha = computePolicyId(DEFAULT_POLICY)
  const candSha = computePolicyId(makePolicy({ hedgeDelayMs: 7000 }))

  let captured = null
  const receipt = await rollbackDaemonPolicy({
    daemonUrl: 'http://192.0.2.10:4999/',
    token: fakeToken,
    fetchImpl: async (url, init) => {
      captured = { url, init }
      return new Response(
        JSON.stringify({
          rolledBackFromSha256: candSha,
          active: {
            policySha256: baseSha,
            version: 6,
            canRollback: false,
          },
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      )
    },
  })

  assert.equal(captured.url, 'http://192.0.2.10:4999/api/policy-profile/rollback')
  assert.equal(captured.init.method, 'POST')
  assert.equal(captured.init.body, '{}')
  assert.equal(captured.init.headers['Content-Type'], 'application/json')
  assert.equal(captured.init.headers.Authorization, `Bearer ${fakeToken}`)
  assert.deepEqual(receipt, {
    ok: true,
    status: 200,
    rolledBackFromSha256: candSha,
    policySha256: baseSha,
    version: 6,
    canRollback: false,
  })

  await assert.rejects(
    () =>
      rollbackDaemonPolicy({
        daemonUrl: 'http://192.0.2.10:4999',
        token: fakeToken,
        fetchImpl: async () =>
          new Response(JSON.stringify({ error: `no previous policy for ${fakeToken}` }), {
            status: 409,
            headers: { 'Content-Type': 'application/json' },
          }),
      }),
    err =>
      err.code === 'DAEMON_ROLLBACK_FAILED' &&
      err.status === 409 &&
      err.message.includes('409') &&
      err.message.includes('no previous policy') &&
      !err.message.includes(fakeToken)
  )
})

test('readDaemonToken handles JSON controlToken, raw text, and env var', () => {
  const dir = mkdtempSync(join(tmpdir(), 'axon-policy-evo-token-'))
  const envKey = 'AXON_TEST_FAKE_DAEMON_TOKEN_ENV'
  const prevEnv = process.env[envKey]
  try {
    const jsonFile = join(dir, 'config.json')
    const rawFile = join(dir, 'token.txt')
    writeFileSync(jsonFile, JSON.stringify({ controlToken: 'fake-json-token-123' }), 'utf8')
    writeFileSync(rawFile, '  fake-raw-token-456\n', 'utf8')
    process.env[envKey] = 'fake-env-token-789'

    assert.equal(readDaemonToken({ tokenFile: jsonFile }), 'fake-json-token-123')
    assert.equal(readDaemonToken({ tokenFile: rawFile }), 'fake-raw-token-456')
    assert.equal(readDaemonToken({ tokenEnv: envKey }), 'fake-env-token-789')
    assert.throws(
      () => readDaemonToken({ tokenFile: jsonFile, tokenEnv: envKey }),
      err => err.code === 'INVALID_TOKEN_CONFIG'
    )
  } finally {
    if (prevEnv === undefined) delete process.env[envKey]
    else process.env[envKey] = prevEnv
    rmSync(dir, { recursive: true, force: true })
  }
})

test('CLI E2E against ephemeral loopback daemon performs promote PUT and overfit POST rollback', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'axon-policy-evo-e2e-'))
  const fakeToken = 'fake-e2e-control-token-001'
  const requests = []
  let activeSha = computePolicyId(DEFAULT_POLICY)
  let previousSha = null
  let version = 1

  const server = createServer((req, res) => {
    const chunks = []
    req.on('data', c => chunks.push(c))
    req.on('end', () => {
      const rawBody = Buffer.concat(chunks).toString('utf8')
      const auth = req.headers.authorization ?? null
      requests.push({ method: req.method, url: req.url, auth, body: rawBody })

      res.setHeader('Content-Type', 'application/json')
      if (auth !== `Bearer ${fakeToken}`) {
        res.statusCode = 401
        res.end(JSON.stringify({ error: 'unauthorized' }))
        return
      }
      if (req.method === 'PUT' && req.url === '/api/policy-profile') {
        const parsed = JSON.parse(rawBody)
        previousSha = activeSha
        activeSha = computePolicyId(parsed.profile)
        version += 1
        res.statusCode = 200
        res.end(JSON.stringify({
          previousPolicySha256: previousSha,
          active: { policySha256: activeSha, version, canRollback: true },
        }))
        return
      }
      if (req.method === 'POST' && req.url === '/api/policy-profile/rollback') {
        if (!previousSha) {
          res.statusCode = 409
          res.end(JSON.stringify({ error: 'nothing to rollback' }))
          return
        }
        const fromSha = activeSha
        activeSha = previousSha
        previousSha = null
        version += 1
        res.statusCode = 200
        res.end(JSON.stringify({
          rolledBackFromSha256: fromSha,
          active: { policySha256: activeSha, version, canRollback: false },
        }))
        return
      }
      res.statusCode = 404
      res.end(JSON.stringify({ error: 'not found' }))
    })
  })

  try {
    await new Promise(resolve => server.listen(0, '127.0.0.1', resolve))
    const addr = server.address()
    const daemonUrl = `http://127.0.0.1:${addr.port}`

    const tokenFile = join(dir, 'daemon-config.json')
    const baselinePath = join(dir, 'baseline.json')
    const heldOutPath = join(dir, 'heldout.json')
    writeFileSync(tokenFile, JSON.stringify({ controlToken: fakeToken }), 'utf8')
    writeFileSync(baselinePath, JSON.stringify(DEFAULT_POLICY), 'utf8')
    writeFileSync(heldOutPath, JSON.stringify({ families: ['ho_fam'] }), 'utf8')

    // Case 1: promote -> PUT /api/policy-profile
    const promoteCand = makePolicy({ hedgeDelayMs: 8000 })
    const promoteCandsPath = join(dir, 'promote-candidates.json')
    const promoteTrajPath = join(dir, 'promote-trajectories.jsonl')
    const promoteOutDir = join(dir, 'promote-out')
    writeFileSync(promoteCandsPath, JSON.stringify([{ policyId: 'c_promote', policy: promoteCand }]), 'utf8')
    const promoteRows = [
      makeRec({ taskId: 'tr1', taskFamily: 'tr_fam', split: undefined, policyId: 'baseline', cost: 100, latencyMs: 500 }),
      makeRec({ taskId: 'tr1', taskFamily: 'tr_fam', split: undefined, policyId: 'c_promote', cost: 80, latencyMs: 400 }),
      makeRec({ taskId: 'ho1', taskFamily: 'ho_fam', split: undefined, policyId: 'baseline', cost: 100, latencyMs: 600 }),
      makeRec({ taskId: 'ho1', taskFamily: 'ho_fam', split: undefined, policyId: 'c_promote', cost: 70, latencyMs: 450 }),
    ]
    writeFileSync(promoteTrajPath, promoteRows.map(r => JSON.stringify(r)).join('\n') + '\n', 'utf8')

    const promoteRes = await runCliAsync([
      'scripts/evolution/policy-evo.mjs',
      '--trajectories', promoteTrajPath,
      '--baseline-policy', baselinePath,
      '--candidates', promoteCandsPath,
      '--held-out', heldOutPath,
      '--out-dir', promoteOutDir,
      '--apply-daemon-url', daemonUrl,
      '--daemon-token-file', tokenFile,
      '--source-cycle-id', 'cycle-e2e-1',
    ])
    assert.equal(promoteRes.status, 0, promoteRes.stderr)
    assert.ok(!promoteRes.stdout.includes(fakeToken))
    assert.ok(!promoteRes.stderr.includes(fakeToken))

    const promoteReport = JSON.parse(promoteRes.stdout)
    assert.equal(promoteReport.decision, 'promote')
    assert.equal(promoteReport.daemonApply.ok, true)
    assert.equal(promoteReport.daemonApply.status, 200)
    assert.equal(promoteReport.daemonApply.policySha256, computePolicyId(promoteCand))
    assert.equal(promoteReport.daemonApply.canRollback, true)
    const diskPromoteReport = JSON.parse(readFileSync(join(promoteOutDir, 'policy-evo-report.json'), 'utf8'))
    assert.deepEqual(diskPromoteReport.daemonApply, promoteReport.daemonApply)

    assert.equal(requests.length, 1)
    assert.equal(requests[0].method, 'PUT')
    assert.equal(requests[0].url, '/api/policy-profile')
    assert.equal(JSON.parse(requests[0].body).sourceCycleId, 'cycle-e2e-1')

    // Case 2: overfit -> POST /api/policy-profile/rollback
    const overfitCand = makePolicy({ referenceFilesMaxCount: 1 })
    const overfitCandsPath = join(dir, 'overfit-candidates.json')
    const overfitTrajPath = join(dir, 'overfit-trajectories.jsonl')
    const overfitOutDir = join(dir, 'overfit-out')
    writeFileSync(overfitCandsPath, JSON.stringify([{ policyId: 'c_overfit', policy: overfitCand }]), 'utf8')
    const overfitRows = [
      makeRec({ taskId: 'tr1', taskFamily: 'tr_fam', split: undefined, policyId: 'baseline', status: 'delivered', cost: 100, latencyMs: 500 }),
      makeRec({ taskId: 'tr2', taskFamily: 'tr_fam', split: undefined, policyId: 'baseline', status: 'failed', cost: 100, latencyMs: 900 }),
      makeRec({ taskId: 'tr1', taskFamily: 'tr_fam', split: undefined, policyId: 'c_overfit', status: 'delivered', cost: 60, latencyMs: 400 }),
      makeRec({ taskId: 'tr2', taskFamily: 'tr_fam', split: undefined, policyId: 'c_overfit', status: 'delivered', cost: 60, latencyMs: 400 }),
      makeRec({ taskId: 'ho1', taskFamily: 'ho_fam', split: undefined, policyId: 'baseline', status: 'delivered', cost: 100, latencyMs: 500 }),
      makeRec({ taskId: 'ho2', taskFamily: 'ho_fam', split: undefined, policyId: 'baseline', status: 'delivered', cost: 100, latencyMs: 500 }),
      makeRec({ taskId: 'ho1', taskFamily: 'ho_fam', split: undefined, policyId: 'c_overfit', status: 'delivered', cost: 90, latencyMs: 450 }),
      makeRec({ taskId: 'ho2', taskFamily: 'ho_fam', split: undefined, policyId: 'c_overfit', status: 'failed', cost: 120, latencyMs: 900 }),
    ]
    writeFileSync(overfitTrajPath, overfitRows.map(r => JSON.stringify(r)).join('\n') + '\n', 'utf8')

    const overfitRes = await runCliAsync([
      'scripts/evolution/policy-evo.mjs',
      '--trajectories', overfitTrajPath,
      '--baseline-policy', baselinePath,
      '--candidates', overfitCandsPath,
      '--held-out', heldOutPath,
      '--out-dir', overfitOutDir,
      '--apply-daemon-url', daemonUrl,
      '--daemon-token-file', tokenFile,
      '--auto-rollback-on-overfit',
    ])
    assert.equal(overfitRes.status, 0, overfitRes.stderr)
    assert.ok(!overfitRes.stdout.includes(fakeToken))
    assert.ok(!overfitRes.stderr.includes(fakeToken))

    const overfitReport = JSON.parse(overfitRes.stdout)
    assert.equal(overfitReport.decision, 'keep')
    assert.equal(overfitReport.rollback.required, true)
    assert.equal(overfitReport.daemonRollback.ok, true)
    assert.equal(overfitReport.daemonRollback.status, 200)
    assert.equal(overfitReport.daemonRollback.rolledBackFromSha256, computePolicyId(promoteCand))
    assert.equal(overfitReport.daemonRollback.policySha256, computePolicyId(DEFAULT_POLICY))
    assert.equal(overfitReport.daemonRollback.canRollback, false)
    const diskOverfitReport = JSON.parse(readFileSync(join(overfitOutDir, 'policy-evo-report.json'), 'utf8'))
    assert.deepEqual(diskOverfitReport.daemonRollback, overfitReport.daemonRollback)

    assert.equal(requests.length, 2)
    assert.equal(requests[1].method, 'POST')
    assert.equal(requests[1].url, '/api/policy-profile/rollback')
    assert.equal(requests[1].body, '{}')
  } finally {
    await new Promise(resolve => server.close(resolve))
    rmSync(dir, { recursive: true, force: true })
  }
})
