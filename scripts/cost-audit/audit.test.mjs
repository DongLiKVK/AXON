import test from 'node:test';
import assert from 'node:assert/strict';
import { audit, summarize } from './audit.mjs';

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
