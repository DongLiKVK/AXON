import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'

import {
  ABLATION_ARM_IDS,
  evaluateAblationMatrix,
  formatAblationMarkdown,
} from './ablation-matrix.mjs'

function makeTask(overrides = {}) {
  return {
    taskId: 't1',
    inputDigest: 'd1'.repeat(16),
    budget: 1000,
    verifier: 'exact-v1',
    window: '2026-12-27T00:00Z/2026-12-27T01:00Z',
    qualified: true,
    costMinor: 100,
    latencyMs: 1000,
    savedInputBytes: 0,
    missedDependencyReworkBytes: 0,
    missedDependencyReworkCostMinor: 0,
    ...overrides,
  }
}

function makeFullMatrix(overrides = {}) {
  return {
    dataKind: 'real',
    currency: 'USD',
    arms: {
      arm0_baseline_strong: {
        tasks: [
          makeTask({ taskId: 't1', inputDigest: 'a'.repeat(32), costMinor: 1000, latencyMs: 4000 }),
          makeTask({ taskId: 't2', inputDigest: 'b'.repeat(32), costMinor: 1000, latencyMs: 5000 }),
        ],
      },
      arm1_routing_only: {
        tasks: [
          makeTask({ taskId: 't1', inputDigest: 'a'.repeat(32), costMinor: 700, latencyMs: 3000 }),
          makeTask({ taskId: 't2', inputDigest: 'b'.repeat(32), costMinor: 700, latencyMs: 3500 }),
        ],
      },
      arm2_routing_context: {
        tasks: [
          makeTask({
            taskId: 't1',
            inputDigest: 'a'.repeat(32),
            costMinor: 500,
            latencyMs: 2500,
            savedInputBytes: 12000,
            missedDependencyReworkBytes: 2000,
          }),
          makeTask({
            taskId: 't2',
            inputDigest: 'b'.repeat(32),
            costMinor: 500,
            latencyMs: 2800,
            savedInputBytes: 8000,
            missedDependencyReworkBytes: 0,
          }),
        ],
      },
      arm3_full_swarm: {
        tasks: [
          makeTask({
            taskId: 't1',
            inputDigest: 'a'.repeat(32),
            costMinor: 450,
            latencyMs: 1800,
            savedInputBytes: 12000,
            missedDependencyReworkBytes: 1000,
          }),
          makeTask({
            taskId: 't2',
            inputDigest: 'b'.repeat(32),
            costMinor: 450,
            latencyMs: 2000,
            savedInputBytes: 8000,
            missedDependencyReworkBytes: 0,
          }),
        ],
      },
    },
    ...overrides,
  }
}

test('full 4-arm paired real ablation computes exact metrics, marginal attribution, and positive context net benefit', () => {
  assert.deepEqual(ABLATION_ARM_IDS, [
    'arm0_baseline_strong',
    'arm1_routing_only',
    'arm2_routing_context',
    'arm3_full_swarm',
  ])

  const report = evaluateAblationMatrix(makeFullMatrix())
  assert.equal(report.comparable, true)
  assert.deepEqual(report.issues, [])
  assert.equal(report.dataKind, 'real')
  assert.equal(report.currency, 'USD')
  assert.equal(report.realSavingsClaimAllowed, true)
  assert.deepEqual(report.pairedTaskIds, ['t1', 't2'])

  const [arm0, arm1, arm2, arm3] = report.arms
  assert.equal(arm0.totalCostMinor, 2000)
  assert.equal(arm0.exactCostRatio, '2000/2')
  assert.equal(arm1.vsBaseline.totalCostSavingsPct, 30)
  assert.equal(arm2.vsBaseline.totalCostSavingsPct, 50)
  assert.equal(arm3.vsBaseline.totalCostSavingsPct, 55)
  assert.equal(arm3.vsBaseline.p95LatencySavingsPct, 60)

  assert.equal(report.marginalAttribution.length, 3)
  assert.equal(report.marginalAttribution[0].netCostBenefitMinor, 600)
  assert.equal(report.marginalAttribution[1].netCostBenefitMinor, 400)
  assert.equal(report.marginalAttribution[1].netByteBenefit, 18000)
  assert.equal(report.marginalAttribution[2].netCostBenefitMinor, 100)

  assert.equal(report.contextNetBenefit.netNegativeDetected, false)
  assert.equal(report.contextNetBenefit.arm2VsArm1.savedInputBytes, 20000)
  assert.equal(report.contextNetBenefit.arm2VsArm1.missedDependencyReworkBytes, 2000)
  assert.equal(report.contextNetBenefit.arm2VsArm1.netByteBenefit, 18000)
  assert.equal(report.contextNetBenefit.arm2VsArm1.netCostBenefitMinor, 400)
})

test('alignment errors (digest, budget, verifier, missing task, duplicate task, window, currency) block savings percentages', () => {
  const cases = [
    {
      name: 'inputDigest mismatch',
      mutate: m => { m.arms.arm2_routing_context.tasks[0].inputDigest = 'f'.repeat(32) },
      issueMatch: /unaligned:t1:inputDigest/,
    },
    {
      name: 'budget mismatch',
      mutate: m => { m.arms.arm1_routing_only.tasks[0].budget = 999 },
      issueMatch: /unaligned:t1:budget/,
    },
    {
      name: 'verifier mismatch',
      mutate: m => { m.arms.arm3_full_swarm.tasks[1].verifier = 'loose-v2' },
      issueMatch: /unaligned:t2:verifier/,
    },
    {
      name: 'missing task',
      mutate: m => { m.arms.arm2_routing_context.tasks.pop() },
      issueMatch: /missing-task:arm2_routing_context:t2/,
    },
    {
      name: 'duplicate task',
      mutate: m => { m.arms.arm1_routing_only.tasks.push({ ...m.arms.arm1_routing_only.tasks[0] }) },
      issueMatch: /duplicate-task:arm1_routing_only:t1/,
    },
    {
      name: 'mixed observation windows',
      mutate: m => { m.arms.arm2_routing_context.tasks[0].window = '2026-12-28T00:00Z/2026-12-28T01:00Z' },
      issueMatch: /window-mismatch:t1/,
    },
    {
      name: 'mixed currency',
      mutate: m => { m.arms.arm3_full_swarm.currency = 'CNY' },
      issueMatch: /mixed-currency/,
    },
    {
      name: 'missing arm',
      mutate: m => { delete m.arms.arm3_full_swarm },
      issueMatch: /missing-arm:arm3_full_swarm/,
    },
  ]

  for (const tc of cases) {
    const matrix = makeFullMatrix()
    tc.mutate(matrix)
    const report = evaluateAblationMatrix(matrix)
    assert.equal(report.comparable, false, tc.name)
    assert.equal(report.realSavingsClaimAllowed, false, tc.name)
    assert.match(report.issues.join(' '), tc.issueMatch, tc.name)
    for (const arm of report.arms) {
      assert.equal(arm.vsBaseline.costPerDeliverySavingsPct, null, `${tc.name} ${arm.armId}`)
      assert.equal(arm.vsBaseline.totalCostSavingsPct, null, `${tc.name} ${arm.armId}`)
      assert.equal(arm.vsBaseline.p95LatencySavingsPct, null, `${tc.name} ${arm.armId}`)
    }
    const md = formatAblationMarkdown(report)
    assert.match(md, /不可计算（不可比）/, tc.name)
    assert.doesNotMatch(md, /\+30%|\+50%|\+55%/, tc.name)
  }
})

test('missed-dependency rework counterexample flags negative net bytes and negative net cost', () => {
  const matrix = makeFullMatrix()
  matrix.arms.arm2_routing_context.tasks[0] = makeTask({
    taskId: 't1',
    inputDigest: 'a'.repeat(32),
    costMinor: 1100, // more expensive than arm1 (700) because of rework!
    latencyMs: 6000,
    savedInputBytes: 4000,
    missedDependencyReworkBytes: 11000,
    missedDependencyReworkCostMinor: 600,
  })

  const report = evaluateAblationMatrix(matrix)
  assert.equal(report.comparable, true)
  assert.equal(report.contextNetBenefit.netNegativeDetected, true)
  assert.equal(report.contextNetBenefit.arm2VsArm1.netByteBenefit, 1000) // +8000 on t2, -7000 on t1
  assert.equal(report.contextNetBenefit.arm2VsArm1.netCostBenefitMinor, -200) // arm1 1400 - arm2 1600
  assert.ok(report.blockedReasons.includes('context_rework_negative_net_benefit'))
  assert.equal(report.contextNetBenefit.counterexampleTasks.length, 1)
  const ce = report.contextNetBenefit.counterexampleTasks[0]
  assert.equal(ce.taskId, 't1')
  assert.equal(ce.netByteBenefit, -7000)
  assert.equal(ce.netCostBenefitMinor, -400)
  assert.match(ce.reason, /saved_bytes_exceeded_by_rework_bytes/)
  assert.match(ce.reason, /rework_cost_exceeded_context_savings/)

  const md = formatAblationMarkdown(report)
  assert.match(md, /触发净负收益反例\*\*：是/)
  assert.match(md, /`t1`/)
  assert.match(md, /-7000/)
})

test('simulated data strictly forbids real savings claim and Markdown states it explicitly', () => {
  const matrix = makeFullMatrix({ dataKind: 'simulated' })
  const report = evaluateAblationMatrix(matrix)
  assert.equal(report.comparable, true)
  assert.equal(report.realSavingsClaimAllowed, false)
  assert.ok(report.blockedReasons.includes('simulated_data_only'))

  const md = formatAblationMarkdown(report)
  assert.match(md, /# 四臂消融矩阵评估报告/)
  assert.match(md, /禁止（simulated 数据）/)
  assert.match(md, /## 四臂总览表/)
  assert.match(md, /## 边际增量归因/)
  assert.match(md, /## 上下文优化净收益与返工反例/)
  assert.match(md, /arm0_baseline_strong/)
  assert.match(md, /arm3_full_swarm/)
})

test('CLI outputs JSON/Markdown and writes --out-json / --out-md artifacts', () => {
  const dir = mkdtempSync(join(tmpdir(), 'axon-ablation-cli-'))
  try {
    const inputPath = join(dir, 'matrix.json')
    const outJson = join(dir, 'out', 'report.json')
    const outMd = join(dir, 'out', 'report.md')
    writeFileSync(inputPath, JSON.stringify(makeFullMatrix()), 'utf8')

    const res = spawnSync(
      process.execPath,
      [
        'scripts/evolution/ablation-matrix.mjs',
        '--input', inputPath,
        '--out-json', outJson,
        '--out-md', outMd,
        '--markdown',
      ],
      { encoding: 'utf8' }
    )
    assert.equal(res.status, 0, res.stderr)
    assert.match(res.stdout, /# 四臂消融矩阵评估报告/)
    assert.equal(existsSync(outJson), true)
    assert.equal(existsSync(outMd), true)

    const diskJson = JSON.parse(readFileSync(outJson, 'utf8'))
    assert.equal(diskJson.comparable, true)
    assert.equal(diskJson.realSavingsClaimAllowed, true)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})
