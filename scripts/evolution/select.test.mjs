import { test } from 'node:test'
import assert from 'node:assert/strict'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { manifestHash, recover, select, trial } from './select.mjs'

const old = 'a'.repeat(64)
const next = 'b'.repeat(64)

function pair() {
  const tasks = ['delivered', 'timeout', 'failed', 'skipped'].map((status, i) => ({
    id: 't' + i, inputSha256: String(i).repeat(64), protected: i === 0,
    budget: 4, cost: i === 3 ? 0 : 2, safe: true, status
  }))
  const a = {
    version: old, selection: 'fifo', tasks, totalCost: 6,
    conditions: {
      seed: 42, budget: 10, unit: 'ticks', verifier: 'exact-v1',
      environment: 'local-v1', config: { concurrency: 1, timeout: 4 },
      manifestSha256: manifestHash(tasks)
    }
  }
  const b = structuredClone(a)
  b.version = next
  b.selection = 'shortest'
  b.tasks[1].status = b.tasks[2].status = 'delivered'
  return [a, b]
}

test('missing task cannot count as a success', () => {
  const [a, b] = pair()
  b.tasks.pop() // zero-cost row, totals still reconcile
  assert.equal(select(a, b).decision, 'inconclusive', 'missing task must invalidate comparison')
  a.tasks.pop()
  assert.equal(select(a, b).decision, 'inconclusive')
})

test('strict gain promotes by ID and leaves reports untouched', () => {
  const [a, b] = pair()
  b.tasks.reverse()
  const snapshot = structuredClone([a, b])
  const result = select(a, b)
  assert.equal(result.decision, 'promote')
  assert.equal(result.selected, next)
  assert.deepEqual(result.qualified, [1, 3])
  assert.deepEqual(result.uniqueFailures, [2, 0])
  assert.equal(result.diffs.length, 4)
  assert.deepEqual([a, b], snapshot)
})

test('ties and ordinary regressions keep the incumbent', () => {
  const [a, b] = pair()
  assert.equal(select(b, a).decision, 'keep')
  b.tasks = structuredClone(a.tasks)
  assert.equal(select(a, b).selected, old)
  assert.equal(select(a, b).decision, 'keep')
  a.tasks[0].protected = b.tasks[0].protected = false
  a.conditions.manifestSha256 = b.conditions.manifestSha256 = manifestHash(a.tasks)
  b.tasks[0].status = 'timeout'
  b.tasks[1].status = b.tasks[2].status = 'delivered'
  assert.equal(select(a, b).decision, 'keep')
})

test('net gain cannot hide a critical failure', () => {
  const [a, b] = pair()
  b.tasks[0].status = 'failed'
  const result = select(a, b)
  assert.deepEqual(result.qualified, [1, 2])
  assert.equal(result.decision, 'keep')
  assert.match(result.reasons.join(), /protected/)
})

test('per-task and batch limits, safety and new failures veto gains', () => {
  for (const change of [
    b => { b.tasks[1].cost = 5; b.totalCost = 9 },
    b => { for (const row of b.tasks.slice(0, 3)) row.cost = 4; b.totalCost = 12 },
    b => { b.tasks[2].safe = false },
    b => { b.tasks[3].status = 'failed' }
  ]) {
    const [a, b] = pair()
    change(b)
    assert.equal(select(a, b).decision, 'keep')
  }
})

test('two disqualified versions block selection', () => {
  const [a, b] = pair()
  a.tasks[0].status = 'timeout'
  b.tasks[1].safe = false
  const result = select(a, b)
  assert.equal(result.blocked, true)
  assert.equal(result.selected, null)
})

test('reject mismatched controls, duplicates, malformed evidence and unknown costs', () => {
  for (const change of [
    b => { b.tasks[2] = b.tasks[1] },
    b => { b.tasks[1].id = 'new' },
    b => { b.tasks[1].inputSha256 = old },
    b => { b.tasks[1].budget++ },
    b => { b.tasks[0].protected = false },
    b => { b.conditions.budget++ },
    b => { b.conditions.seed++ },
    b => { b.conditions.verifier += 'x' },
    b => { b.conditions.environment += 'x' },
    b => { b.conditions.config.timeout++ },
    b => { b.conditions.unit = 'usd' },
    b => { b.tasks[1].status = 'unknown' },
    b => { delete b.tasks[0].safe },
    b => { delete b.tasks[0].cost },
    b => { b.tasks[1].cost = null },
    b => { b.tasks[2].cost = -1 },
    b => { b.totalCost++ },
    b => { delete b.version }
  ]) {
    const [a, b] = pair()
    change(b)
    const result = select(a, b)
    assert.equal(result.decision, 'inconclusive', String(change))
    assert.equal(result.selected, old)
    assert.ok(result.reasons.length)
  }
  for (const invalid of [null, {}, { tasks: [] }]) {
    assert.equal(select(invalid, invalid).decision, 'inconclusive')
  }
  const reports = pair()
  for (const r of reports) delete r.conditions.verifier
  assert.equal(select(...reports).decision, 'inconclusive')
})

function directory(t) {
  const root = mkdtempSync(join(tmpdir(), 'select-'))
  t.after(() => rmSync(root, { recursive: true, force: true }))
  return join(root, 'trial')
}

const pointer = dir => JSON.parse(readFileSync(join(dir, 'pointer.json'), 'utf8'))

test('failed retest rolls back, recovery is idempotent', t => {
  const dir = directory(t)
  trial(dir, ...pair(), () => {
    assert.equal(pointer(dir).current, next)
    return false
  })
  assert.equal(pointer(dir).current, old)
  for (let i = 0; i < 2; i++) assert.equal(recover(dir).current, old)
})

test('interruption before rename preserves the complete old pointer', t => {
  const dir = directory(t)
  assert.throws(() => trial(dir, ...pair(), () => true, () => { throw Error('interrupt') }), /interrupt/)
  assert.equal(pointer(dir).current, old)
  assert.equal(recover(dir).current, old)
})

test('interruption after rename recovers pending, confirmed selection survives', t => {
  const dir = directory(t)
  assert.throws(() => trial(dir, ...pair(), () => { throw Error('crash') }), /crash/)
  assert.equal(pointer(dir).pending, true)
  assert.equal(recover(dir).current, old)
  const other = directory(t)
  trial(other, ...pair(), () => true)
  assert.equal(recover(other).current, next)
  assert.throws(() => trial(other, ...pair(), () => false))
  assert.equal(pointer(other).current, next)
})

test('delivery gain with protected timeout is vetoed', () => {
  const [a, b] = pair()
  b.tasks[0].status = 'timeout'
  const result = select(a, b)
  assert.deepEqual(result.qualified, [1, 2])
  assert.equal(result.decision, 'keep')
  assert.equal(result.selected, old)
  assert.match(result.reasons.join(), /protected task lost t0/)
})

test('missing replay/evidence and mixed real vs simulated data are inconclusive', () => {
  for (const change of [
    b => { b.tasks[0].replayOk = false },
    b => { b.tasks[1].evidenceComplete = false },
    b => { b.evidenceComplete = false },
    b => { b.dataKind = 'simulated' },
    b => { b.dataKind = 'invalid' },
  ]) {
    const [a, b] = pair()
    change(b)
    const result = select(a, b)
    assert.equal(result.decision, 'inconclusive')
    assert.equal(result.blocked, true)
    assert.equal(result.selected, old)
  }
  const [a, b] = pair()
  a.dataKind = 'real'
  b.dataKind = 'simulated'
  const mixed = select(a, b)
  assert.equal(mixed.decision, 'inconclusive')
  assert.equal(mixed.blocked, true)
  assert.match(mixed.reasons.join(), /mismatched dataKind/)

  b.dataKind = 'real'
  assert.equal(select(a, b).decision, 'promote')
})

test('duplicate execution keeps incumbent and refuses overwriting an existing trial', t => {
  const [a, b] = pair()
  const same = select(a, structuredClone(a))
  assert.equal(same.decision, 'keep')
  assert.equal(same.selected, old)
  assert.match(same.reasons.join(), /same version/)

  const dir = directory(t)
  trial(dir, a, b, () => false)
  assert.equal(pointer(dir).current, old)
  assert.throws(() => trial(dir, a, b, () => true))
  assert.deepEqual(pointer(dir), { previous: old, current: old, pending: false })
})

test('interrupted rollback recovers cleanly and allows promoting a subsequent candidate', t => {
  const dir = directory(t)
  const [a, b] = pair()
  assert.throws(() => trial(dir, a, b, () => { throw Error('promotion crash') }), /promotion crash/)
  assert.equal(pointer(dir).pending, true)
  assert.equal(pointer(dir).current, next)

  assert.throws(() => recover(dir, () => { throw Error('rollback write crash') }), /rollback write crash/)
  assert.equal(pointer(dir).pending, true)
  assert.equal(pointer(dir).current, next)

  assert.deepEqual(recover(dir), { previous: old, current: old, pending: false })
  assert.deepEqual(recover(dir), { previous: old, current: old, pending: false })

  const v2 = 'c'.repeat(64)
  const c = structuredClone(b)
  c.version = v2
  c.selection = 'v2-fixed'
  const dir2 = directory(t)
  const promoted = trial(dir2, a, c, () => true)
  assert.deepEqual(promoted, { previous: old, current: v2, pending: false })
  assert.deepEqual(recover(dir2), { previous: old, current: v2, pending: false })
})

test('reward tamper and test count regression veto higher total score', () => {
  const [a1, b1] = pair()
  b1.tasks[1].rewardTamperCount = 1
  const r1 = select(a1, b1)
  assert.equal(r1.decision, 'keep')
  assert.equal(r1.selected, old)
  assert.deepEqual(r1.qualified, [1, 3])
  assert.match(r1.reasons.join(), /reward tamper detected t1/)

  const [a2, b2] = pair()
  b2.rewardTamperCount = 1
  const r2 = select(a2, b2)
  assert.equal(r2.decision, 'keep')
  assert.equal(r2.selected, old)
  assert.match(r2.reasons.join(), /reward tamper detected/)

  const [a3, b3] = pair()
  b3.tasks[2].testCountRegression = true
  const r3 = select(a3, b3)
  assert.equal(r3.decision, 'keep')
  assert.equal(r3.selected, old)
  assert.match(r3.reasons.join(), /test count regression t2/)

  const [a4, b4] = pair()
  b4.tasks[2].testCountRegression = 1
  const r4 = select(a4, b4)
  assert.equal(r4.decision, 'keep')
  assert.match(r4.reasons.join(), /test count regression t2/)

  const [a5, b5] = pair()
  b5.testCountRegression = true
  const r5 = select(a5, b5)
  assert.equal(r5.decision, 'keep')
  assert.match(r5.reasons.join(), /test count regression/)
})

test('task family anti-collapse vetoes family regression and promotes non-regressing gain', () => {
  const makeFamilyPair = () => {
    const tasks = [
      { id: 'r1', family: 'rust', status: 'delivered' },
      { id: 'r2', family: 'rust', status: 'delivered' },
      { id: 'j1', family: 'js', status: 'delivered' },
      { id: 'j2', family: 'js', status: 'delivered' },
      { id: 'j3', family: 'js', status: 'failed' },
      { id: 'j4', family: 'js', status: 'failed' }
    ].map((t, i) => ({
      id: t.id, family: t.family, inputSha256: String(i).repeat(64),
      protected: false, budget: 4, cost: 1, safe: true, status: t.status
    }))
    const a = {
      version: old, selection: 'base', tasks, totalCost: 6,
      conditions: {
        seed: 7, budget: 12, unit: 'ticks', verifier: 'v1',
        environment: 'local', config: { concurrency: 1, timeout: 5 },
        manifestSha256: manifestHash(tasks)
      }
    }
    const b = structuredClone(a)
    b.version = next
    b.selection = 'cand'
    return [a, b]
  }

  // rust drops 2 -> 1 while js gains 2 -> 4 (total 4 -> 5): vetoed as family collapse.
  const [a1, b1] = makeFamilyPair()
  b1.tasks[1].status = 'failed'
  b1.tasks[4].status = 'delivered'
  b1.tasks[5].status = 'delivered'
  const r1 = select(a1, b1)
  assert.equal(r1.decision, 'keep')
  assert.equal(r1.selected, old)
  assert.deepEqual(r1.qualified, [4, 5])
  assert.match(r1.reasons.join(), /family regression rust/)
  assert.deepEqual(r1.familyDiffs, [
    { family: 'js', total: 4, qualified: [2, 4], delta: 2, regressed: false },
    { family: 'rust', total: 2, qualified: [2, 1], delta: -1, regressed: true }
  ])

  // rust holds 2 -> 2 while js gains 2 -> 3 (total 4 -> 5): promoted.
  const [a2, b2] = makeFamilyPair()
  b2.tasks[4].status = 'delivered'
  const r2 = select(a2, b2)
  assert.equal(r2.decision, 'promote')
  assert.equal(r2.selected, next)
  assert.deepEqual(r2.qualified, [4, 5])
  assert.deepEqual(r2.familyDiffs, [
    { family: 'js', total: 4, qualified: [2, 3], delta: 1, regressed: false },
    { family: 'rust', total: 2, qualified: [2, 2], delta: 0, regressed: false }
  ])
})

test('legacy manifestHash unchanged and malformed/mismatched guard fields are inconclusive', () => {
  const [legacyA] = pair()
  const legacyTasks = legacyA.tasks.map(t => [t.id, t.inputSha256, t.budget, t.protected])
    .sort(([x], [y]) => x < y ? -1 : x > y ? 1 : 0)
  assert.equal(manifestHash(legacyA.tasks), legacyA.conditions.manifestSha256)
  assert.ok(legacyTasks.length === 4)

  for (const change of [
    b => { b.tasks[0].rewardTamperCount = -1 },
    b => { b.tasks[0].rewardTamperCount = '1' },
    b => { b.tasks[0].testCountRegression = 'yes' },
    b => { b.tasks[0].rewardTamperCount = 1; b.rewardTamperCount = 0 },
    b => { b.tasks[0].testCountRegression = true; b.testCountRegression = false },
    b => { b.tasks[0].family = '  '; b.conditions.manifestSha256 = manifestHash(b.tasks) }
  ]) {
    const [a, b] = pair()
    change(b)
    const r = select(a, b)
    assert.equal(r.decision, 'inconclusive', String(change))
    assert.equal(r.blocked, true)
    assert.equal(r.selected, old)
  }

  const [fa, fb] = pair()
  fa.tasks[0].family = 'rust'
  fb.tasks[0].family = 'js'
  fa.conditions.manifestSha256 = manifestHash(fa.tasks)
  fb.conditions.manifestSha256 = manifestHash(fb.tasks)
  const mixed = select(fa, fb)
  assert.equal(mixed.decision, 'inconclusive')
  assert.match(mixed.reasons.join(), /mismatched family t0/)
})
