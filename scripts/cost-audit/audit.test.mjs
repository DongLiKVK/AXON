import test from 'node:test';
import assert from 'node:assert/strict';
import { audit, computeCanonicalSha256, freezePairedProtocol, summarize } from './audit.mjs';

// Synthetic only. The two strategies have different calls and verdicts.
function fixture() {
  function group(strategy, rows) {
    const tasks = Array.from({ length: 6 }, (_, i) => ({
      taskId: String(i + 1), summary: 'case ' + i, inputDigest: 'input-' + i,
      baseline: 'rev1', budget: 100, budgetUnit: 'points',
      standard: 'suite-v1', window: '2026-01-01/2026-01-31 UTC',
    }));
    const g = { strategy, origin: 'synthetic', tasks, receipts: [], verdicts: [], bills: [] };
    for (const [i, [task, attempt, status, minor, role = 'controller']] of rows.entries()) {
      const taskId = String(task);
      const requestId = (strategy === 'A' ? 'a' : 'b') + String(i).padStart(63, '0');
      g.receipts.push({ requestId, taskId, attempt, role, status, cachedTokens: i });
      g.verdicts.push({ taskId, attempt, qualified: status === 'ok' });
      g.bills.push({ requestId, entryId: requestId, source: 'invoice',
        kind: 'charge', confirmed: true, currency: 'USD', minor });
    }
    return g;
  }
  const a = group('A', [
    [1, 1, 'failed', 12], [1, 2, 'ok', 8, 'worker'], [2, 1, 'failed', 10],
    [3, 1, 'ok', 0], [4, 1, 'ok', 5], [4, 2, 'ok', 7],
    [5, 1, 'cancelled', 11], [6, 1, 'ok', 6],
  ]);
  a.bills.push({ ...a.bills[6], entryId: 'c'.repeat(64), kind: 'refund', minor: 3 });
  const b = group('B', [
    [1, 1, 'ok', 9], [2, 1, 'ok', 4], [3, 1, 'ok', 3],
    [4, 1, 'failed', 2], [5, 1, 'ok', 6], [6, 1, 'ok', 7],
  ]);
  return [a, b];
}

function check(edit) {
  const pair = fixture();
  edit(...pair);
  return audit(...pair);
}

test('failed calls before retry and failed deliveries remain in the numerator', () => {
  const pair = fixture();
  const original = structuredClone(pair);
  const report = audit(...pair);
  assert.deepEqual(pair, original);
  assert.equal(report.comparable, true);
  const [a, b] = report.groups;
  assert.equal(a.knownMinor.USD, 56, 'include failed retry charges');
  assert.deepEqual(a.coverage, { matched: 8, total: 8 });
  assert.equal(a.qualified, 4);
  assert.deepEqual(a.unitCost, { currency: 'USD', minor: 56, deliveries: 4 });
  assert.deepEqual(b.unitCost, { currency: 'USD', minor: 31, deliveries: 5 });
  const retry = a.calls[1];
  assert.equal(retry.retry, true);
  assert.equal(retry.role, 'worker');
  assert.equal(retry.cachedTokens, 1);
  assert.equal(retry.netMinor, 8);
  assert.equal(a.calls[6].netMinor, 8);
  assert.match(summarize(report), /56.*4/);
});

test('repeated identical exports count once, even with reordered keys', () => {
  const [a, b] = fixture();
  const expected = audit(a, b);
  for (const name of ['receipts', 'bills', 'verdicts', 'tasks']) {
    a[name].push(Object.fromEntries(Object.entries(a[name][0]).reverse()));
  }
  assert.deepEqual(audit(a, b), expected);
});

test('different amounts under one entry ID quarantine both versions', () => {
  const r = check(a => a.bills.push({ ...a.bills[1], minor: 9 }));
  assert.equal(r.groups[0].knownMinor.USD, 48);
  assert.equal(r.groups[0].coverage.matched, 7);
  assert.equal(r.groups[0].unitCost, null);
  assert.match(r.groups[0].issues.join(), /bill-conflict/);
});

test('two separate debits are visible but block comparison', () => {
  const r = check(a => a.bills.push({ ...a.bills[1], entryId: 'e'.repeat(64) }));
  assert.equal(r.comparable, false);
  assert.equal(r.groups[0].knownMinor.USD, 64);
  assert.match(r.groups[0].issues.join(), /multiple-charges/);
});

test('overcharge and undercharge against a receipt never replace the invoice', () => {
  for (const minor of [7, 9]) {
    const r = check(a => { a.receipts[1].expected = { currency: 'USD', minor }; });
    assert.equal(r.groups[0].knownMinor.USD, 56);
    assert.match(r.groups[0].issues.join(), /amount-mismatch/);
    assert.equal(r.comparable, false);
  }
});

test('unconfirmed and excessive refunds cannot reduce verified cost', () => {
  const r = check(a => { a.bills.at(-1).confirmed = false; });
  assert.equal(r.groups[0].knownMinor.USD, 59);
  assert.equal(r.comparable, false);
  const excess = check(a => { a.bills.at(-1).minor = 12; });
  assert.match(excess.groups[0].issues.join(), /excess-refund/);
  assert.equal(excess.groups[0].unitCost, null);
});

test('logical, plan and estimated usage stay separate without bills (R5)', () => {
  const r = check(a => {
    a.bills = [];
    a.receipts[0].usage = { kind: 'simulated', unit: 'points', heldUnknown: 30, amount: 1 };
    a.receipts[1].usage = { kind: 'plan', unit: 'calls', amount: 2 };
    a.receipts[2].usage = { kind: 'estimate', unit: 'USD', amount: 17 };
    a.receipts[3].usage = { kind: 'unknown', reason: 'missing' };
  });
  const a = r.groups[0];
  assert.equal(a.calls[0].usage.heldUnknown, 30);
  assert.deepEqual(a.usage, { simulated: { points: 1 }, plan: { calls: 2 }, estimate: { USD: 17 } });
  assert.deepEqual(a.knownMinor, {});
  assert.equal(a.calls[0].netMinor, null);
  assert.equal(a.coverage.matched, 0);
  assert.equal(a.unitCost, null);
  assert.match(summarize(r), /未知/);
  assert.doesNotMatch(summarize(r), /节省|29|%/);
});

test('verified zero, missing and untrusted charge have distinct outcomes', () => {
  const zero = check(a => { a.bills.pop(); for (const line of a.bills) line.minor = 0; });
  assert.equal(zero.groups[0].unitCost.minor, 0);
  for (const edit of [a => a.bills.splice(1, 1), a => { a.bills[1].source = 'tokens'; }]) {
    const r = check(edit);
    assert.equal(r.groups[0].knownMinor.USD, 48);
    assert.equal(r.groups[0].unitCost, null);
    assert.equal(r.comparable, false);
  }
});

test('no pooling across currencies within or between groups', () => {
  const mixed = check(a => { a.bills[1].currency = 'EUR'; });
  assert.deepEqual(mixed.groups[0].knownMinor, { USD: 48, EUR: 8 });
  assert.equal(mixed.groups[0].unitCost, null);
  const split = check((a, b) => { for (const x of b.bills) x.currency = 'EUR'; });
  assert.equal(split.comparable, false);
  assert.match(split.issues.join(), /currency/);
});

test('zero deliveries do not erase the known subtotal', () => {
  const r = check(a => { for (const v of a.verdicts) v.qualified = false; });
  assert.equal(r.groups[0].knownMinor.USD, 56);
  assert.equal(r.groups[0].qualified, 0);
  assert.equal(r.groups[0].unitCost, null);
  assert.match(r.groups[0].issues.join(), /zero-deliveries/);
});

test('every paired criterion is required and omissions are identified', () => {
  for (const field of Object.keys(fixture()[0].tasks[0])) {
    const r = check(a => { a.tasks[0][field] = field === 'budget' ? 90 : 'changed'; });
    assert.equal(r.comparable, false, field);
    assert.equal(r.paired.length, 5);
    assert.equal(r.groups[0].unitCost, null);
  }
  const r = check((a, b) => { b.tasks.pop(); b.receipts.pop(); b.verdicts.pop(); b.bills.pop(); });
  assert.equal(r.paired.length, 5);
  assert.match(r.issues.join(), /missing-task.*6/);
});

test('unmatched rows, conflicting receipts or verdicts and reused IDs block conclusions', () => {
  for (const edit of [
    a => a.bills.push({ ...a.bills[1], requestId: 'd'.repeat(64), entryId: 'f'.repeat(64) }),
    a => a.receipts.push({ ...a.receipts[1], role: 'controller' }),
    a => a.verdicts.push({ ...a.verdicts[0], qualified: true }),
    a => a.verdicts.pop(),
    a => { a.verdicts[0].qualified = true; },
    (a, b) => { b.receipts[0].requestId = b.bills[0].requestId = a.receipts[0].requestId; },
    (a, b) => { b.bills[0].entryId = a.bills[0].entryId; },
  ]) assert.equal(check(edit).comparable, false);
});

test('reject malformed amounts, overflow and raw billing identifiers', () => {
  for (const minor of [-1, 0.5, '9', null, Number.MAX_SAFE_INTEGER, 2 ** 53]) {
    assert.throws(() => check(a => { a.bills[0].minor = minor; }));
  }
  assert.throws(() => check(a => { a.receipts[0].requestId = 'raw-id'; }));
});

test('a gap in the attempt series cannot hide an unpaid or unreported call', () => {
  const r = check(a => { a.receipts.shift(); a.verdicts.shift(); a.bills.shift(); });
  assert.equal(r.comparable, false);
  assert.match(r.groups[0].issues.join(), /missing-attempt/);
});

test('controller and worker in the same attempt share one verdict', () => {
  const r = check(a => {
    const requestId = 'f'.repeat(64);
    a.receipts.push({ ...a.receipts[1], requestId, role: 'controller' });
    a.bills.push({ ...a.bills[1], requestId, entryId: requestId });
  });
  assert.deepEqual(r.groups[0].unitCost, { currency: 'USD', minor: 64, deliveries: 4 });
});

function protocolSpec() {
  return {
    protocolId: 'proto-r1',
    seed: 'seed-2026-r1',
    controlStrategy: 'direct-paid',
    treatmentStrategy: 'axon-pool',
    version: 'v1.0.0',
    window: '2026-02-01/2026-02-28 UTC',
    budget: 200,
    budgetUnit: 'points',
    timeoutMs: 60000,
    maxRetries: 2,
    verifier: 'verify-suite-v1',
    tasks: Array.from({ length: 12 }, (_, i) => ({
      taskId: 'task-' + String(i + 1).padStart(2, '0'),
      summary: 'paired benchmark task ' + (i + 1),
      inputDigest: 'digest-' + String(i + 1).padStart(2, '0'),
      split: i < 4 ? 'tuning' : 'heldout',
    })),
  };
}

function protocolFixture(manifest) {
  function buildGroup(strategy, side, prefix) {
    const tasks = manifest.tasks.map(t => ({
      taskId: t.taskId,
      summary: t.summary,
      inputDigest: t.inputDigest,
      baseline: t.baseline,
      version: t.version,
      window: t.window,
      budget: t.budget,
      budgetUnit: t.budgetUnit,
      standard: 'suite-v1',
      timeoutMs: t.timeoutMs,
      maxRetries: t.maxRetries,
      verifier: t.verifier,
      split: t.split,
      orderRank: t.orderRank,
      runOrder: t[side].runOrder,
      cacheIsolationId: t[side].cacheIsolationId,
      workdirIsolationId: t[side].workdirIsolationId,
    }));
    const receipts = [];
    const verdicts = [];
    const bills = [];
    for (const [i, t] of manifest.tasks.entries()) {
      const requestId = prefix + String(i + 1).padStart(63, '0');
      receipts.push({
        requestId,
        taskId: t.taskId,
        attempt: 1,
        role: 'controller',
        status: 'ok',
      });
      verdicts.push({ taskId: t.taskId, attempt: 1, qualified: true });
      bills.push({
        requestId,
        entryId: requestId,
        source: 'invoice',
        kind: 'charge',
        confirmed: true,
        currency: 'USD',
        minor: side === 'control' ? 10 : 5,
      });
    }
    return { strategy, origin: 'synthetic', tasks, receipts, verdicts, bills };
  }
  return [
    buildGroup(manifest.controlStrategy, 'control', '1'),
    buildGroup(manifest.treatmentStrategy, 'treatment', '2'),
  ];
}

test('freezePairedProtocol is deterministic with 6/6 alternation, unique isolation IDs and digest validation', () => {
  const spec = protocolSpec();
  const m1 = freezePairedProtocol(spec);
  const m2 = freezePairedProtocol({ ...spec, tasks: [...spec.tasks].reverse() });
  assert.deepEqual(m1, m2);
  assert.equal(m1.baseline, 'v1.0.0');
  assert.deepEqual(m1.alternatingCounts, { controlFirst: 6, treatmentFirst: 6 });
  assert.equal(m1.tasks.length, 12);
  assert.match(m1.manifestDigest, /^[a-f0-9]{64}$/);
  const { manifestDigest, ...withoutDigest } = m1;
  assert.equal(manifestDigest, computeCanonicalSha256(withoutDigest));

  const cacheIds = new Set();
  const workdirIds = new Set();
  for (const [idx, t] of m1.tasks.entries()) {
    assert.equal(t.orderRank, idx + 1);
    const expectedControlOrder = idx % 2 === 0 ? 1 : 2;
    assert.equal(t.control.runOrder, expectedControlOrder);
    assert.equal(t.treatment.runOrder, expectedControlOrder === 1 ? 2 : 1);
    cacheIds.add(t.control.cacheIsolationId);
    cacheIds.add(t.treatment.cacheIsolationId);
    workdirIds.add(t.control.workdirIsolationId);
    workdirIds.add(t.treatment.workdirIsolationId);
  }
  assert.equal(cacheIds.size, 24);
  assert.equal(workdirIds.size, 24);

  assert.throws(() => freezePairedProtocol({
    ...spec,
    tasks: spec.tasks.map(t => ({ ...t, split: 'tuning' })),
  }));
  assert.throws(() => freezePairedProtocol({
    ...spec,
    tasks: [...spec.tasks, { ...spec.tasks[0] }],
  }));
  assert.throws(() => freezePairedProtocol({
    ...spec,
    treatmentStrategy: spec.controlStrategy,
  }));
});

test('audit with a valid 12-pair synthetic protocol and manifest passes', () => {
  const manifest = freezePairedProtocol(protocolSpec());
  const [left, right] = protocolFixture(manifest);
  const report = audit(left, right, { manifest });
  assert.equal(report.comparable, true);
  assert.deepEqual(report.issues, []);
  assert.equal(report.protocol.manifestVerified, true);
  assert.equal(report.protocol.alternationChecked, true);
  assert.deepEqual(report.protocol.alternatingCounts, { leftFirst: 6, rightFirst: 6 });
  assert.equal(report.protocol.isolationChecked, true);
  assert.equal(report.protocol.manifestDigest, manifest.manifestDigest);
  assert.deepEqual(report.sampleCounts, {
    totalPaired: 12,
    syntheticPairs: 12,
    observedPairs: 0,
    heldoutPairs: 8,
    tuningPairs: 4,
    unspecifiedSplitPairs: 0,
  });
});

test('protocol field mismatches, order/isolation violations, retry limits and manifest tampering block comparison', () => {
  const manifest = freezePairedProtocol(protocolSpec());

  const runCase = (mutate, useManifest = false) => {
    const [left, right] = protocolFixture(manifest);
    const m = structuredClone(manifest);
    mutate(left, right, m);
    return audit(left, right, useManifest ? { manifest: m } : {});
  };

  for (const [field, value] of [
    ['timeoutMs', 30000],
    ['maxRetries', 1],
    ['verifier', 'other-verifier'],
    ['split', 'tuning'],
    ['orderRank', 99],
  ]) {
    const r = runCase((left) => {
      const target = field === 'split'
        ? left.tasks.find(t => t.split === 'heldout')
        : left.tasks[0];
      target[field] = value;
    });
    assert.equal(r.comparable, false, field);
    assert.match(r.issues.join(), new RegExp('unaligned:.*' + field));
  }

  const nonPairedOrder = runCase((left, right) => {
    left.tasks[0].runOrder = 1;
    right.tasks[0].runOrder = 1;
  });
  assert.equal(nonPairedOrder.comparable, false);
  assert.match(nonPairedOrder.issues.join(), /order-not-paired/);

  const nonAlternatingOrder = runCase((left, right) => {
    left.tasks[1].runOrder = 1;
    right.tasks[1].runOrder = 2;
  });
  assert.equal(nonAlternatingOrder.comparable, false);
  assert.match(nonAlternatingOrder.issues.join(), /order-not-alternating/);

  const reusedCache = runCase((left, right) => {
    right.tasks[0].cacheIsolationId = left.tasks[0].cacheIsolationId;
  });
  assert.equal(reusedCache.comparable, false);
  assert.match(reusedCache.issues.join(), /shared-cache-isolation/);

  const reusedWorkdir = runCase((left, right) => {
    right.tasks[0].workdirIsolationId = left.tasks[0].workdirIsolationId;
  });
  assert.equal(reusedWorkdir.comparable, false);
  assert.match(reusedWorkdir.issues.join(), /shared-workdir-isolation/);

  const retryExceeded = runCase((left) => {
    const taskId = left.tasks[0].taskId;
    for (const attempt of [2, 3, 4]) {
      const requestId = '9' + String(attempt).padStart(63, '0');
      left.receipts.push({ requestId, taskId, attempt, role: 'worker', status: 'ok' });
      left.verdicts.push({ taskId, attempt, qualified: true });
      left.bills.push({
        requestId, entryId: requestId, source: 'invoice',
        kind: 'charge', confirmed: true, currency: 'USD', minor: 1,
      });
    }
  });
  assert.equal(retryExceeded.comparable, false);
  assert.match(retryExceeded.groups[0].issues.join(), /max-retries-exceeded/);

  const tamperedDigest = runCase((_left, _right, m) => {
    m.manifestDigest = '0'.repeat(64);
  }, true);
  assert.equal(tamperedDigest.comparable, false);
  assert.equal(tamperedDigest.protocol.manifestVerified, false);
  assert.match(tamperedDigest.issues.join(), /manifest-digest-mismatch/);

  const mismatchedStrategy = runCase((left) => {
    left.strategy = 'wrong-strategy';
  }, true);
  assert.equal(mismatchedStrategy.comparable, false);
  assert.equal(mismatchedStrategy.protocol.manifestVerified, false);
  assert.match(mismatchedStrategy.issues.join(), /manifest-strategy-mismatch/);
});
