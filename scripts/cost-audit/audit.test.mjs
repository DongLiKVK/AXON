import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  audit, computeCanonicalSha256, formatMarkdownReport, freezePairedProtocol,
  mergeGroupExports, recomputeTaskPair, summarize,
} from './audit.mjs';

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

// Round 2 tests: 9 boundary cases, idempotent merge, 4-dimension cost separation, and ID linkage.

const hexId = (prefix, n) => prefix + String(n).padStart(64 - prefix.length, '0');

test('Round 2 boundary cases: no_receipt (billed/unbilled, cannot qualify), cross-round, orphan refundOfEntryId, no usage, zero deliveries', () => {
  // 1-3: first-fail-then-retry-ok, all-fail task, cancelled + partial refund (verified on base fixture)
  const base = audit(...fixture());
  const aBase = base.groups[0];
  assert.deepEqual(aBase.costDimensions.actualMoney.firstPassSuccessKnownMinor, { USD: 11 });
  assert.deepEqual(aBase.costDimensions.actualMoney.retrySuccessKnownMinor, { USD: 15 });
  assert.deepEqual(aBase.costDimensions.actualMoney.failedAndCancelledKnownMinor, { USD: 30 });
  assert.deepEqual(aBase.costDimensions.actualMoney.failedAndRetryKnownMinor, { USD: 45 });
  assert.deepEqual(aBase.costDimensions.actualMoney.grossChargeMinor, { USD: 59 });
  assert.deepEqual(aBase.costDimensions.actualMoney.confirmedRefundMinor, { USD: 3 });
  assert.deepEqual(aBase.costDimensions.actualMoney.knownNetMinor, { USD: 56 });
  assert.equal(aBase.costDimensions.actualMoney.partialData, false);

  // 4a: no_receipt (billed) — still counted in knownMinor & coverage.matched, blocks comparable, cannot qualify
  const noReceiptBilled = check(a => {
    a.receipts[2].status = 'no_receipt';
    a.verdicts[2].qualified = false;
  });
  const nrGroup = noReceiptBilled.groups[0];
  const nrCall = nrGroup.calls.find(c => c.requestId === nrGroup.calls[2].requestId);
  assert.equal(nrCall.unreceipted, true);
  assert.equal(nrCall.netMinor, 10);
  assert.deepEqual(nrCall.issues, []);
  assert.equal(nrGroup.knownMinor.USD, 56);
  assert.deepEqual(nrGroup.coverage, { matched: 8, total: 8 });
  assert.match(nrGroup.issues.join(), /unreceipted-call:/);
  assert.equal(nrGroup.unitCost, null);
  assert.equal(noReceiptBilled.comparable, false);
  assert.match(summarize(noReceiptBilled), /无回执调用/);

  // 4b: no_receipt marked qualified -> triggers invalid-delivery
  const noReceiptQualified = check(a => {
    a.receipts[2].status = 'no_receipt';
    a.verdicts[2].qualified = true;
  });
  assert.match(noReceiptQualified.groups[0].issues.join(), /invalid-delivery:\["2",1\]/);
  assert.match(noReceiptQualified.groups[0].issues.join(), /unreceipted-call:/);

  // 4c: no_receipt (unbilled) — both unreceipted-call and missing-charge
  const noReceiptUnbilled = check(a => {
    a.receipts[2].status = 'no_receipt';
    a.bills.splice(2, 1);
  });
  assert.equal(noReceiptUnbilled.groups[0].calls[2].netMinor, null);
  assert.match(noReceiptUnbilled.groups[0].issues.join(), /unreceipted-call:/);
  assert.match(noReceiptUnbilled.groups[0].issues.join(), /missing-charge:/);
  assert.equal(noReceiptUnbilled.groups[0].costDimensions.actualMoney.partialData, true);

  // 5: duplicate bills — identical dedup vs conflicting vs multiple distinct debits
  const dupIdentical = check(a => {
    a.bills.push({ ...a.bills[0] });
  });
  assert.equal(dupIdentical.comparable, true);
  assert.equal(dupIdentical.groups[0].knownMinor.USD, 56);

  const dupConflict = check(a => {
    a.bills.push({ ...a.bills[0], minor: 99 });
  });
  assert.equal(dupConflict.comparable, false);
  assert.match(dupConflict.groups[0].issues.join(), /bill-conflict:/);
  assert.equal(dupConflict.groups[0].costDimensions.actualMoney.partialData, true);

  const multiDebit = check(a => {
    a.bills.push({ ...a.bills[0], entryId: hexId('9', 1), minor: 4 });
  });
  assert.equal(multiDebit.comparable, false);
  assert.equal(multiDebit.groups[0].knownMinor.USD, 60);
  assert.match(multiDebit.groups[0].issues.join(), /multiple-charges:/);

  // 6 & 7a: cross-round receipt (round-1) + bill & valid partial refund (round-2) with refundOfEntryId
  const crossRound = check(a => {
    a.receipts[6].round = 'round-1';
    a.bills[6].billingRound = 'round-2';
    a.bills[8].billingRound = 'round-2';
    a.bills[8].refundOfEntryId = a.bills[6].entryId;
  });
  assert.equal(crossRound.comparable, true);
  assert.equal(crossRound.groups[0].crossRoundBillCount, 2);
  assert.equal(crossRound.groups[0].calls[6].crossRoundReconciled, true);
  assert.deepEqual(crossRound.groups[0].calls[6].rounds, ['round-1', 'round-2']);
  assert.equal(crossRound.groups[0].calls[6].netMinor, 8);
  assert.deepEqual(crossRound.groups[0].calls[6].grossChargeMinor, { USD: 11 });
  assert.deepEqual(crossRound.groups[0].calls[6].confirmedRefundMinor, { USD: 3 });

  // 7b: orphan refundOfEntryId (wrong requestId / non-existent) cannot reduce verified cost
  const orphanRefundWrongReq = check(a => {
    a.bills[8].refundOfEntryId = a.bills[0].entryId;
  });
  assert.equal(orphanRefundWrongReq.comparable, false);
  assert.equal(orphanRefundWrongReq.groups[0].knownMinor.USD, 59);
  assert.match(orphanRefundWrongReq.groups[0].issues.join(), /orphan-refund-target:/);
  assert.match(summarize(orphanRefundWrongReq), /退款指向无效扣款/);

  const orphanRefundMissing = check(a => {
    a.bills[8].refundOfEntryId = hexId('d', 999);
  });
  assert.equal(orphanRefundMissing.comparable, false);
  assert.equal(orphanRefundMissing.groups[0].knownMinor.USD, 59);
  assert.match(orphanRefundMissing.groups[0].issues.join(), /orphan-refund-target:/);

  assert.throws(() => check(a => {
    a.bills[0].refundOfEntryId = a.bills[1].entryId;
  }), TypeError);

  // 8: no usage (null, kind: 'none', kind: 'unknown')
  const noUsage = check(a => {
    a.receipts[0].usage = null;
    a.receipts[1].usage = { kind: 'none', reason: 'local-cache' };
    a.receipts[2].usage = { kind: 'unknown', reason: 'provider-omitted' };
  });
  const nuGroup = noUsage.groups[0];
  assert.equal(noUsage.comparable, true);
  assert.deepEqual(nuGroup.usage, { plan: {}, estimate: {}, simulated: {} });
  assert.ok(nuGroup.unknownUsage.includes(nuGroup.calls[0].requestId));
  assert.ok(nuGroup.unknownUsage.includes(nuGroup.calls[1].requestId));
  assert.ok(nuGroup.unknownUsage.includes(nuGroup.calls[2].requestId));

  // 9: zero qualified deliveries
  const zeroDeliv = check(a => {
    for (const v of a.verdicts) v.qualified = false;
  });
  assert.equal(zeroDeliv.comparable, false);
  assert.equal(zeroDeliv.groups[0].qualified, 0);
  assert.equal(zeroDeliv.groups[0].unitCost, null);
  assert.equal(zeroDeliv.groups[0].knownMinor.USD, 56);
  assert.match(zeroDeliv.groups[0].issues.join(), /zero-deliveries/);
});

test('mergeGroupExports and audit are strictly byte-for-byte idempotent across duplicated and shuffled exports', () => {
  const [left, right] = fixture();
  left.receipts[0].round = 'round-1';
  left.receipts[0].attemptId = hexId('1', 1);
  left.receipts[0].latencyMs = 420;
  left.verdicts[0].attemptId = hexId('1', 1);
  left.verdicts[0].verdictId = hexId('2', 1);
  left.bills[0].billingRound = 'round-2';
  left.rework = [
    { reworkId: hexId('3', 1), taskId: '1', attempt: 1, kind: 'rework', minutes: 12, round: 'round-1' },
    { taskId: '2', kind: 'review', minutes: null, unknownReason: 'untracked' },
  ];

  const batch1 = {
    strategy: left.strategy,
    origin: left.origin,
    tasks: left.tasks.slice(0, 4),
    receipts: left.receipts.slice(0, 5),
    verdicts: left.verdicts.slice(0, 4),
    bills: left.bills.slice(0, 5),
    rework: [left.rework[0]],
  };
  const batch2 = {
    strategy: left.strategy,
    origin: left.origin,
    tasks: [...left.tasks.slice(2), Object.fromEntries(Object.entries(left.tasks[0]).reverse())],
    receipts: [...left.receipts.slice(3).reverse(), Object.fromEntries(Object.entries(left.receipts[0]).reverse())],
    verdicts: [...left.verdicts.slice(2).reverse(), Object.fromEntries(Object.entries(left.verdicts[0]).reverse())],
    bills: [...left.bills.slice(4).reverse(), Object.fromEntries(Object.entries(left.bills[0]).reverse())],
    rework: [...left.rework.slice().reverse()],
  };

  const merged1 = mergeGroupExports([batch1, batch2]);
  const merged2 = mergeGroupExports([batch2, batch1]);
  assert.equal(JSON.stringify(merged1), JSON.stringify(merged2));

  const baselineReport = audit(left, right);
  const report1 = audit(merged1, right);
  const report2 = audit(merged2, right);
  assert.equal(JSON.stringify(report1), JSON.stringify(baselineReport));
  assert.equal(JSON.stringify(report2), JSON.stringify(baselineReport));

  // Direct audit on shuffled & duplicated inputs is also byte-for-byte identical
  const shuffledLeft = {
    ...left,
    tasks: [...left.tasks].reverse(),
    receipts: [...left.receipts, left.receipts[1]].reverse(),
    verdicts: [...left.verdicts, left.verdicts[2]].reverse(),
    bills: [...left.bills, left.bills[0]].reverse(),
    rework: [...left.rework, Object.fromEntries(Object.entries(left.rework[0]).reverse())].reverse(),
  };
  const shuffledRight = {
    ...right,
    tasks: [...right.tasks].reverse(),
    receipts: [...right.receipts].reverse(),
    verdicts: [...right.verdicts].reverse(),
    bills: [...right.bills].reverse(),
  };
  assert.equal(JSON.stringify(audit(shuffledLeft, shuffledRight)), JSON.stringify(baselineReport));

  // Conflicting bills survive mergeGroupExports so audit() quarantines them
  const conflictBatch = {
    ...batch1,
    bills: [{ ...left.bills[0], minor: 999 }],
  };
  const mergedConflict = mergeGroupExports([batch1, batch2, conflictBatch]);
  const conflictReport = audit(mergedConflict, right);
  assert.equal(conflictReport.comparable, false);
  assert.match(conflictReport.groups[0].issues.join(), /bill-conflict:/);

  // Validation errors in mergeGroupExports
  assert.throws(() => mergeGroupExports([]), TypeError);
  assert.throws(() => mergeGroupExports([left, right]), TypeError);
  assert.throws(() => mergeGroupExports([left, { ...left, origin: 'observed' }]), TypeError);
});

test('4-dimension cost separation keeps money, logical units, subscription quota and human minutes strictly separated', () => {
  const report = check(a => {
    a.receipts[0].usage = { kind: 'logical', unit: 'tokens', amount: 1500, heldUnknown: 200 };
    a.receipts[1].usage = { kind: 'simulated', unit: 'points', amount: 4, heldUnknown: 10 };
    a.receipts[2].usage = { kind: 'estimate', unit: 'USD', amount: 25 };
    a.receipts[3].usage = { kind: 'plan', unit: 'requests', amount: 3 };
    a.receipts[4].usage = { kind: 'unknown', reason: 'missing', heldUnknown: 5 };
    a.verdicts[0].humanReworkMinutes = 15;
    a.verdicts[0].humanIntervention = true;
    a.verdicts[2].humanReworkMinutes = null;
    a.verdicts[2].humanReworkUnknownReason = 'no-timer';
    a.verdicts[3].humanReworkMinutes = 0;
    a.verdicts[3].humanIntervention = true;
    a.rework = [
      { reworkId: hexId('5', 1), taskId: '5', attempt: 1, kind: 'intervention', minutes: 20 },
      { reworkId: hexId('5', 2), taskId: '6', kind: 'review', minutes: null, unknownReason: 'unlogged' },
      { reworkId: hexId('5', 3), taskId: '4', kind: 'none', minutes: 0 },
    ];
  });

  const a = report.groups[0];
  assert.equal(report.comparable, true);
  // Backward-compatible usage shape has ONLY { plan, estimate, simulated }
  assert.deepEqual(a.usage, {
    plan: { requests: 3 },
    estimate: { USD: 25 },
    simulated: { points: 4 },
  });

  const dims = a.costDimensions;
  assert.equal(dims.conversionPolicy, 'strictly_separated_no_conversion');
  assert.deepEqual(dims.actualMoney, {
    knownNetMinor: { USD: 56 },
    grossChargeMinor: { USD: 59 },
    confirmedRefundMinor: { USD: 3 },
    failedAndCancelledKnownMinor: { USD: 30 },
    retrySuccessKnownMinor: { USD: 15 },
    firstPassSuccessKnownMinor: { USD: 11 },
    failedAndRetryKnownMinor: { USD: 45 },
    unknownRequests: 0,
    partialData: false,
  });
  assert.deepEqual(dims.logicalUnits, {
    simulated: { points: 4 },
    estimate: { USD: 25 },
    logical: { tokens: 1500 },
    heldUnknown: { points: 10, tokens: 200, unknown: 5 },
  });
  assert.deepEqual(dims.subscriptionQuota, {
    plan: { requests: 3 },
  });
  assert.deepEqual(dims.humanMinutes, {
    totalMinutes: 35,
    reworkTasks: ['1', '5'],
    reworkEvents: 5,
    unknownTasks: ['2', '6'],
  });

  // Conflicting reworkId blocks comparison
  const reworkConflict = check(a => {
    a.rework = [
      { reworkId: hexId('5', 9), taskId: '1', kind: 'rework', minutes: 5 },
      { reworkId: hexId('5', 9), taskId: '1', kind: 'rework', minutes: 10 },
    ];
  });
  assert.equal(reworkConflict.comparable, false);
  assert.match(reworkConflict.groups[0].issues.join(), /rework-conflict:/);
  assert.match(summarize(reworkConflict), /返工记录冲突/);

  // Null human minutes without reason must throw TypeError
  assert.throws(() => check(a => {
    a.verdicts[0].humanReworkMinutes = null;
  }), TypeError);
  assert.throws(() => check(a => {
    a.rework = [{ taskId: '1', kind: 'rework', minutes: null }];
  }), TypeError);
});

test('attemptId and verdictId conflicts within group and sharing across groups block comparison', () => {
  // Same (taskId, attempt) with two distinct attemptIds (receipt vs verdict)
  const attemptMismatch = check(a => {
    a.receipts[0].attemptId = hexId('1', 1);
    a.verdicts[0].attemptId = hexId('1', 2);
  });
  assert.equal(attemptMismatch.comparable, false);
  assert.match(attemptMismatch.groups[0].issues.join(), /attempt-id-conflict:\["1",1\]/);
  assert.match(summarize(attemptMismatch), /尝试标识冲突/);

  // Same attemptId reused on two distinct (taskId, attempt)
  const attemptReuse = check(a => {
    a.receipts[0].attemptId = hexId('1', 1);
    a.receipts[1].attemptId = hexId('1', 1);
  });
  assert.equal(attemptReuse.comparable, false);
  assert.match(attemptReuse.groups[0].issues.join(), new RegExp('attempt-id-conflict:' + hexId('1', 1)));

  // Same attemptId shared between left and right
  const sharedAttempt = check((a, b) => {
    a.receipts[0].attemptId = hexId('1', 9);
    b.receipts[0].attemptId = hexId('1', 9);
  });
  assert.equal(sharedAttempt.comparable, false);
  assert.match(sharedAttempt.issues.join(), new RegExp('shared-attempt-id:' + hexId('1', 9)));
  assert.match(summarize(sharedAttempt), /组间共享尝试标识/);

  // Same verdictId reused on two distinct (taskId, attempt)
  const verdictReuse = check(a => {
    a.verdicts[0].verdictId = hexId('2', 1);
    a.verdicts[1].verdictId = hexId('2', 1);
  });
  assert.equal(verdictReuse.comparable, false);
  assert.match(verdictReuse.groups[0].issues.join(), new RegExp('verdict-id-conflict:' + hexId('2', 1)));
  assert.match(summarize(verdictReuse), /判定标识冲突/);

  // Same verdictId shared between left and right
  const sharedVerdict = check((a, b) => {
    a.verdicts[0].verdictId = hexId('2', 9);
    b.verdicts[0].verdictId = hexId('2', 9);
  });
  assert.equal(sharedVerdict.comparable, false);
  assert.match(sharedVerdict.issues.join(), new RegExp('shared-verdict-id:' + hexId('2', 9)));
  assert.match(summarize(sharedVerdict), /组间共享判定标识/);
});

// Round 3 tests: latency P50/P95, zero/partial delivery guardrails, exclusion policy,
// recomputeTaskPair, formatMarkdownReport, and CLI options.

const AUDIT_DIR = dirname(fileURLToPath(import.meta.url));
const AUDIT_SCRIPT = join(AUDIT_DIR, 'audit.mjs');
const FIXTURES_DIR = join(AUDIT_DIR, 'fixtures');
const FIXTURE_LEFT_PATH = join(FIXTURES_DIR, 'synthetic-12pairs.single-model.json');
const FIXTURE_RIGHT_PATH = join(FIXTURES_DIR, 'synthetic-12pairs.axon.json');
const FIXTURE_MANIFEST_PATH = join(FIXTURES_DIR, 'frozen-12pairs.manifest.json');

test('Round 3 latency P50/P95 nearest-rank, qualified-only percentiles, call-sum fallback, and missing latency never coerced to 0', () => {
  const report = check(a => {
    // Task 1 (qualified, 2 calls): no endToEndLatencyMs -> fallback sum 40 + 60 = 100
    a.receipts[0].latencyMs = 40;
    a.receipts[1].latencyMs = 60;
    // Task 2 (unqualified): endToEndLatencyMs = 200
    a.tasks[1].endToEndLatencyMs = 200;
    // Task 3 (qualified): endToEndLatencyMs = 300
    a.tasks[2].endToEndLatencyMs = 300;
    // Task 4 (qualified): endToEndLatencyMs = 400 (overrides call latencyMs if present)
    a.tasks[3].endToEndLatencyMs = 400;
    a.receipts[4].latencyMs = 999;
    // Task 5 (cancelled/unqualified): both endToEndLatencyMs and call latencyMs absent -> missing
    // Task 6 (qualified): endToEndLatencyMs = 1000
    a.tasks[5].endToEndLatencyMs = 1000;
  });

  const a = report.groups[0];
  const b = report.groups[1];
  const byTask = new Map(a.taskBreakdown.map(t => [t.taskId, t]));

  assert.equal(byTask.get('1').latencyMs, 100);
  assert.equal(byTask.get('2').latencyMs, 200);
  assert.equal(byTask.get('3').latencyMs, 300);
  assert.equal(byTask.get('4').latencyMs, 400);
  assert.equal(byTask.get('5').latencyMs, null);
  assert.equal(byTask.get('6').latencyMs, 1000);

  // Observed latencies = [100, 200, 300, 400, 1000] -> nearest-rank P50 = 300, P95 = 1000
  // Qualified latencies = [100, 300, 400, 1000] -> nearest-rank P50 = 300, P95 = 1000
  assert.deepEqual(a.latencyMs, {
    basis: 'endToEndLatencyMs_or_sum_of_call_latencies',
    observedTasks: 5,
    missingTasks: 1,
    p50Ms: 300,
    p95Ms: 1000,
    qualifiedP50Ms: 300,
    qualifiedP95Ms: 1000,
  });

  // Group B has no latency recorded at all -> never coerced to 0
  assert.deepEqual(b.latencyMs, {
    basis: 'endToEndLatencyMs_or_sum_of_call_latencies',
    observedTasks: 0,
    missingTasks: 6,
    p50Ms: null,
    p95Ms: null,
    qualifiedP50Ms: null,
    qualifiedP95Ms: null,
  });
});

test('Round 3 zero qualified deliveries reports not_computable without losing knownMinor or claiming savings', () => {
  const report = check(a => {
    for (const v of a.verdicts) v.qualified = false;
  });
  const a = report.groups[0];
  assert.equal(a.qualified, 0);
  assert.deepEqual(a.knownMinor, { USD: 56 });
  assert.equal(a.costPerQualifiedDelivery.status, 'not_computable');
  assert.equal(a.costPerQualifiedDelivery.label, '不可计算');
  assert.equal(a.costPerQualifiedDelivery.denominatorDeliveries, 0);
  assert.deepEqual(a.costPerQualifiedDelivery.numeratorMinor, { USD: 56 });

  const text = summarize(report);
  assert.match(text, /不可计算/);
  assert.doesNotMatch(text, /节省|29|%/);
});

test('Round 3 partial billing data (missing charge and conflicting bill) blocks savings claims', () => {
  const missingCharge = check(a => {
    a.bills.splice(1, 1);
  });
  const mc = missingCharge.groups[0];
  assert.equal(mc.coverageDetail.dataCompleteness, 'partial');
  assert.ok(mc.coverageDetail.unmatchedCount > 0);
  assert.ok(mc.coverageDetail.unmatchedReasons['missing-charge'] > 0);
  assert.equal(mc.costPerQualifiedDelivery.status, 'partial_not_comparable');
  assert.match(mc.costPerQualifiedDelivery.label, /部分数据（不可宣称完整节省）/);
  const mcSummary = summarize(missingCharge);
  assert.match(mcSummary, /部分数据/);
  assert.doesNotMatch(mcSummary, /节省|29|%/);

  const conflictingBill = check(a => {
    a.bills.push({ ...a.bills[1], minor: 99 });
  });
  const cb = conflictingBill.groups[0];
  assert.equal(cb.coverageDetail.dataCompleteness, 'partial');
  assert.ok(cb.coverageDetail.unmatchedCount > 0);
  assert.ok(cb.coverageDetail.unmatchedReasons['bill-conflict'] > 0);
  assert.equal(cb.costPerQualifiedDelivery.status, 'partial_not_comparable');
  assert.match(cb.costPerQualifiedDelivery.label, /部分数据（不可宣称完整节省）/);
  const cbSummary = summarize(conflictingBill);
  assert.match(cbSummary, /部分数据/);
  assert.doesNotMatch(cbSummary, /节省|29|%/);
});

test('Round 3 failed tasks stay in denominator and quality asymmetry blocks cost wins', () => {
  const report = audit(...fixture());
  assert.equal(report.exclusionPolicy.failedTasksExcludedFromDenominator, false);
  assert.equal(report.exclusionPolicy.failedAttemptCostsRetainedInNumerator, true);

  const a = report.groups[0];
  assert.equal(a.metrics.taskCount, 6);
  assert.equal(a.metrics.failedTasks, 1);
  assert.equal(a.metrics.cancelledTasks, 1);
  assert.equal(a.metrics.qualified, 4);

  // Task 4: left is qualified (USD 12), right is unqualified (failed) but cheaper (USD 2)
  const task4 = report.pairedTasks.find(pt => pt.taskId === '4');
  assert.equal(task4.left.qualified, true);
  assert.equal(task4.right.qualified, false);
  assert.equal(task4.left.knownNetMinor.USD, 12);
  assert.equal(task4.right.knownNetMinor.USD, 2);
  assert.equal(task4.diff.qualifiedWinner, 'left');
  assert.equal(task4.diff.costWinner, 'quality_asymmetric_no_cost_win');
  assert.equal(task4.diff.overallOutcome, 'control_qualified_only');
});

test('Round 3 recomputeTaskPair matches report on base fixture and committed 12-pair fixtures', () => {
  const [baseLeft, baseRight] = fixture();
  for (const taskId of ['1', '5']) {
    const res = recomputeTaskPair(baseLeft, baseRight, taskId);
    assert.equal(res.taskId, taskId);
    assert.equal(res.matchesReport, true);
    assert.deepEqual(res.discrepancies, []);
  }

  const left12 = JSON.parse(readFileSync(FIXTURE_LEFT_PATH, 'utf8'));
  const right12 = JSON.parse(readFileSync(FIXTURE_RIGHT_PATH, 'utf8'));
  const manifest12 = JSON.parse(readFileSync(FIXTURE_MANIFEST_PATH, 'utf8'));
  for (const taskId of ['t01', 'h03', 'h04', 'h07']) {
    const res = recomputeTaskPair(left12, right12, taskId, { manifest: manifest12 });
    assert.equal(res.taskId, taskId);
    assert.equal(res.matchesReport, true);
    assert.deepEqual(res.discrepancies, []);
  }
});

test('Round 3 formatMarkdownReport emits required Chinese headings and guardrail labels', () => {
  const baseReport = audit(...fixture());
  const baseMd = formatMarkdownReport(baseReport);
  for (const heading of [
    '成本审计配对对照报告',
    '核心指标对比',
    '四维资源严格分离汇总',
    '逐任务对照与胜负明细',
    '统计口径与排除规则',
  ]) {
    assert.match(baseMd, new RegExp(heading));
  }

  const zeroReport = check(a => {
    for (const v of a.verdicts) v.qualified = false;
  });
  const zeroMd = formatMarkdownReport(zeroReport);
  assert.match(zeroMd, /不可计算/);

  const partialReport = check(a => {
    a.bills.splice(1, 1);
  });
  const partialMd = formatMarkdownReport(partialReport);
  assert.match(partialMd, /部分数据（不可宣称完整节省）/);
});

test('Round 3 CLI options --manifest, --out-json, --out-md, --markdown, and --verify-task', () => {
  const tmpDir = mkdtempSync(join(tmpdir(), 'axon-audit-r3-'));
  try {
    const outJson = join(tmpDir, 'report.json');
    const outMd = join(tmpDir, 'report.md');

    const fullRun = spawnSync('node', [
      AUDIT_SCRIPT,
      FIXTURE_LEFT_PATH,
      FIXTURE_RIGHT_PATH,
      '--manifest', FIXTURE_MANIFEST_PATH,
      '--out-json', outJson,
      '--out-md', outMd,
    ], { encoding: 'utf8' });
    assert.equal(fullRun.status, 0, fullRun.stderr);
    const writtenJson = JSON.parse(readFileSync(outJson, 'utf8'));
    assert.equal(writtenJson.protocol.manifestVerified, true);
    assert.equal(writtenJson.paired.length, 12);
    const writtenMd = readFileSync(outMd, 'utf8');
    assert.match(writtenMd, /成本审计配对对照报告/);
    assert.match(writtenMd, /核心指标对比/);

    const mdRun = spawnSync('node', [
      AUDIT_SCRIPT,
      FIXTURE_LEFT_PATH,
      FIXTURE_RIGHT_PATH,
      '--manifest', FIXTURE_MANIFEST_PATH,
      '--markdown',
    ], { encoding: 'utf8' });
    assert.equal(mdRun.status, 0, mdRun.stderr);
    assert.match(mdRun.stdout, /成本审计配对对照报告/);
    assert.match(mdRun.stdout, /统计口径与排除规则/);

    const verifyOk = spawnSync('node', [
      AUDIT_SCRIPT,
      FIXTURE_LEFT_PATH,
      FIXTURE_RIGHT_PATH,
      '--manifest', FIXTURE_MANIFEST_PATH,
      '--verify-task', 'h07',
    ], { encoding: 'utf8' });
    assert.equal(verifyOk.status, 0, verifyOk.stderr);
    const okParsed = JSON.parse(verifyOk.stdout);
    assert.equal(okParsed.taskId, 'h07');
    assert.equal(okParsed.matchesReport, true);
    assert.deepEqual(okParsed.discrepancies, []);

    const verifyMissing = spawnSync('node', [
      AUDIT_SCRIPT,
      FIXTURE_LEFT_PATH,
      FIXTURE_RIGHT_PATH,
      '--manifest', FIXTURE_MANIFEST_PATH,
      '--verify-task', 'nonexistent',
    ], { encoding: 'utf8' });
    assert.equal(verifyMissing.status, 1);
    const missingParsed = JSON.parse(verifyMissing.stdout);
    assert.equal(missingParsed.taskId, 'nonexistent');
    assert.equal(missingParsed.matchesReport, false);
  } finally {
    rmSync(tmpDir, { recursive: true, force: true });
  }
});

// Round 4 tests: counterexample guardrails, partial-billing blocks, blank observed templates,
// and synthetic vs observed benefit conclusions.

const TEMPLATES_DIR = join(AUDIT_DIR, 'templates');

function loadJson(filePath) {
  return JSON.parse(readFileSync(filePath, 'utf8'));
}

test('Round 4 counterexample 1: failed and retry costs reverse naive success-only advantage', () => {
  const left = loadJson(join(FIXTURES_DIR, 'counterexample-retry-cost.single-model.json'));
  const right = loadJson(join(FIXTURES_DIR, 'counterexample-retry-cost.axon.json'));
  const manifest = loadJson(join(FIXTURES_DIR, 'counterexample-retry-cost.manifest.json'));

  const report = audit(left, right, { manifest });
  assert.equal(report.comparable, true);
  assert.equal(report.protocol.manifestVerified, true);

  const naive = report.guardrails.naiveSuccessOnlyFallacy;
  assert.equal(naive.detected, true);
  assert.equal(naive.leftSuccessOnlyRatio, '600/6');
  assert.equal(naive.rightSuccessOnlyRatio, '420/6');
  assert.equal(naive.leftFullRatio, '600/6');
  assert.equal(naive.rightFullRatio, '800/6');

  assert.ok(report.conclusion.blockedReasons.includes('failed_and_retry_cost_reverses_advantage'));
  assert.equal(report.conclusion.treatmentCostAdvantage, false);
  assert.equal(report.conclusion.savingsClaimAllowed, false);
  assert.equal(report.conclusion.realBenefitStatus, 'unverified_synthetic_only');

  const text = summarize(report);
  assert.match(text, /拦截失败重试误导/);
  assert.doesNotMatch(text, /节省|29|%/);

  const md = formatMarkdownReport(report);
  for (const token of ['判定与反例防线', '反例 1', '触发阻断', '允许宣称真实节省']) {
    assert.match(md, new RegExp(token));
  }

  const recomputed = recomputeTaskPair(left, right, 'r03', { manifest });
  assert.equal(recomputed.matchesReport, true);
  assert.deepEqual(recomputed.discrepancies, []);
});

test('Round 4 counterexample 2: lower total spend from fewer qualified deliveries is blocked', () => {
  const left = loadJson(join(FIXTURES_DIR, 'counterexample-low-delivery.single-model.json'));
  const right = loadJson(join(FIXTURES_DIR, 'counterexample-low-delivery.axon.json'));
  const manifest = loadJson(join(FIXTURES_DIR, 'counterexample-low-delivery.manifest.json'));

  const report = audit(left, right, { manifest });
  assert.equal(report.comparable, true);
  assert.equal(report.protocol.manifestVerified, true);

  const trap = report.guardrails.lowerDeliveryTotalPriceTrap;
  assert.equal(trap.detected, true);
  assert.equal(trap.totalSpendDeltaMinor, -180);
  assert.equal(trap.deliveryDelta, -3);
  assert.equal(trap.leftTotalMinor, 600);
  assert.equal(trap.rightTotalMinor, 420);

  assert.ok(report.conclusion.blockedReasons.includes('lower_total_spend_from_fewer_deliveries'));
  assert.ok(report.conclusion.blockedReasons.includes('lower_qualified_delivery_count'));
  assert.equal(report.conclusion.treatmentCostAdvantage, false);
  assert.equal(report.conclusion.savingsClaimAllowed, false);

  const text = summarize(report);
  assert.match(text, /拦截少交付低总价误导/);
  assert.doesNotMatch(text, /节省|29|%/);

  const recomputed = recomputeTaskPair(left, right, 'd04', { manifest });
  assert.equal(recomputed.matchesReport, true);
  assert.deepEqual(recomputed.discrepancies, []);
});

test('Round 4 counterexample 2 sub-case: fewer deliveries with lower unit cost still blocks advantage and savings claims', () => {
  const left = loadJson(join(FIXTURES_DIR, 'counterexample-low-delivery.single-model.json'));
  const right = structuredClone(loadJson(join(FIXTURES_DIR, 'counterexample-low-delivery.axon.json')));
  const manifest = loadJson(join(FIXTURES_DIR, 'counterexample-low-delivery.manifest.json'));

  const failedTasks = new Set(['d04', 'd05', 'd06']);
  const failedRequestIds = new Set();
  for (const r of right.receipts) {
    if (failedTasks.has(r.taskId)) {
      failedRequestIds.add(r.requestId);
      if (r.expected) r.expected.minor = 0;
    }
  }
  for (const b of right.bills) {
    if (failedRequestIds.has(b.requestId)) {
      b.minor = 0;
    }
  }

  const report = audit(left, right, { manifest });
  assert.equal(report.comparable, true);
  const trap = report.guardrails.lowerDeliveryTotalPriceTrap;
  assert.equal(trap.detected, true);
  assert.equal(trap.unitCostLowerDespiteFewerDeliveries, true);
  assert.equal(report.conclusion.treatmentCostAdvantage, false);
  assert.equal(report.conclusion.savingsClaimAllowed, false);
});

test('Round 4 partial billing blocks savings claims and marks realBenefitStatus unverified', () => {
  const report = check(a => {
    a.bills.splice(1, 1);
  });
  assert.equal(report.comparable, false);
  assert.equal(report.guardrails.partialBillingBlocked, true);
  assert.equal(report.conclusion.realBenefitStatus, 'unverified_partial_or_invalid_data');
  assert.equal(report.conclusion.savingsClaimAllowed, false);
});

test('Round 4 blank observed templates parse and audit cleanly without claiming real benefit', () => {
  const left = loadJson(join(TEMPLATES_DIR, 'observed-template.single-model.json'));
  const right = loadJson(join(TEMPLATES_DIR, 'observed-template.axon.json'));

  const report = audit(left, right);
  assert.equal(report.comparable, false);
  assert.equal(report.sampleCounts.observedPairs, 0);
  assert.equal(report.conclusion.toolStatus, 'verified');
  assert.equal(report.conclusion.realDataAvailable, false);
  assert.equal(report.conclusion.realBenefitStatus, 'unverified_partial_or_invalid_data');
  assert.equal(report.conclusion.savingsClaimAllowed, false);
});

test('Round 4 distinguishes synthetic 12-pair benchmark from observed advantage and observed regression', () => {
  const left12 = loadJson(FIXTURE_LEFT_PATH);
  const right12 = loadJson(FIXTURE_RIGHT_PATH);
  const manifest12 = loadJson(FIXTURE_MANIFEST_PATH);
  const syntheticReport = audit(left12, right12, { manifest: manifest12 });
  assert.equal(syntheticReport.comparable, true);
  assert.equal(syntheticReport.conclusion.toolStatus, 'verified');
  assert.equal(syntheticReport.conclusion.realDataAvailable, false);
  assert.equal(syntheticReport.conclusion.treatmentCostAdvantage, true);
  assert.equal(syntheticReport.conclusion.realBenefitStatus, 'unverified_synthetic_only');
  assert.equal(syntheticReport.conclusion.savingsClaimAllowed, false);

  const [obsLeft, obsRight] = structuredClone(fixture());
  obsLeft.origin = 'observed';
  obsRight.origin = 'observed';
  const advantageReport = audit(obsLeft, obsRight);
  assert.equal(advantageReport.comparable, true);
  assert.equal(advantageReport.conclusion.realDataAvailable, true);
  assert.equal(advantageReport.conclusion.treatmentCostAdvantage, true);
  assert.equal(advantageReport.conclusion.realBenefitStatus, 'verified_treatment_advantage');
  assert.equal(advantageReport.conclusion.savingsClaimAllowed, true);

  const regressionReport = audit(obsRight, obsLeft);
  assert.equal(regressionReport.comparable, true);
  assert.equal(regressionReport.conclusion.realDataAvailable, true);
  assert.equal(regressionReport.conclusion.treatmentCostAdvantage, false);
  assert.equal(regressionReport.conclusion.realBenefitStatus, 'verified_no_advantage_or_regression');
  assert.equal(regressionReport.conclusion.savingsClaimAllowed, false);
});
