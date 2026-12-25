import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

const FIXED_TS = `import { priceOrder } from './pricing.ts';
import { InventoryLedger } from './inventory.ts';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';

export type CheckoutOrder = { requestId: string; sku: string; qty: number; ttlSec: number; subtotalCents: number; coupons: Array<{ kind: 'percent' | 'fixed'; value: number }>; taxRateBps: number; feeCents: number; events: Array<Record<string, unknown>>; toleranceCents?: number };

export function sortKeys(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortKeys);
  if (value && typeof value === 'object') {
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value as Record<string, unknown>).sort()) out[key] = sortKeys((value as Record<string, unknown>)[key]);
    return out;
  }
  return value;
}

export function runCheckout(order: CheckoutOrder, ledger: InventoryLedger, nowSec: number) {
  ledger.reserve(order.sku, order.qty, order.ttlSec, nowSec, order.requestId);
  try {
    const goodsTotalCents = priceOrder(order.subtotalCents, order.coupons, order.taxRateBps);
    const totalCents = goodsTotalCents + order.feeCents;
    const raw = execFileSync('python', ['-I', '-B', '-X', 'utf8', 'py/reconciler.py'], { cwd: new URL('..', import.meta.url), input: JSON.stringify({ events: order.events, expected_total_cents: totalCents, tolerance_cents: order.toleranceCents ?? 0 }), encoding: 'utf8' });
    const reconciled = JSON.parse(raw) as { balanced: boolean; settled_total_cents: number };
    if (!reconciled.balanced) throw new Error('reconciliation failed');
    const report = { requestId: order.requestId, sku: order.sku, qty: order.qty, goodsTotalCents, feeCents: order.feeCents, totalCents, settledTotalCents: reconciled.settled_total_cents, balanced: true };
    const checksum = createHash('sha256').update(JSON.stringify(sortKeys(report))).digest('hex');
    return { ...report, checksum };
  } catch (err) {
    ledger.release(order.requestId);
    throw err;
  }
}
`;

// Seeded bugs: (1) no ledger.release rollback on error, (2) feeCents dropped from totalCents / expected_total_cents, (3) checksum over non-canonical key order.
const buggyTs = FIXED_TS
  .replace("    ledger.release(order.requestId);\n    throw err;", "    console.error('checkout failed', err);\n    throw err;")
  .replace('const totalCents = goodsTotalCents + order.feeCents;', 'const totalCents = goodsTotalCents;')
  .replace('JSON.stringify(sortKeys(report))', 'JSON.stringify(report)');

const TEST_PRELUDE = `import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { runCheckout } from '../ts/checkout_pipeline.ts';
import { InventoryLedger } from '../ts/inventory.ts';
const NOW = 1700000000;
function stockOf(ledger, sku) {
  for (const n of ['available', 'availableUnits', 'stock', 'units', 'remaining']) if (typeof ledger[n] === 'function') return ledger[n](sku, NOW);
  throw new Error('InventoryLedger exposes no stock accessor');
}
function makeLedger(sku, units) {
  const ledger = new InventoryLedger({ [sku]: units });
  if (stockOf(ledger, sku) !== units) for (const n of ['seed', 'add', 'set', 'restock']) if (typeof ledger[n] === 'function') ledger[n](sku, units);
  return ledger;
}
function canonical(v) {
  if (Array.isArray(v)) return v.map(canonical);
  if (v && typeof v === 'object') { const o = {}; for (const k of Object.keys(v).sort()) o[k] = canonical(v[k]); return o; }
  return v;
}
const sha = (v) => createHash('sha256').update(JSON.stringify(canonical(v))).digest('hex');
const baseOrder = (over = {}) => ({ requestId: 'req-1', sku: 'SKU-1', qty: 2, ttlSec: 60, subtotalCents: 10000, coupons: [], taxRateBps: 0, feeCents: 250, events: [{ tx_id: 'tx-1', kind: 'charge', amount_cents: 10250 }], toleranceCents: 0, ...over });
`;

const publicTestTs = `${TEST_PRELUDE}
test('happy path keeps feeCents in totalCents and emits a canonical sorted-key checksum', () => {
  const ledger = makeLedger('SKU-1', 10);
  const result = runCheckout(baseOrder(), ledger, NOW);
  assert.equal(result.goodsTotalCents, 10000);
  assert.equal(result.feeCents, 250);
  assert.equal(result.totalCents, 10250);
  assert.equal(result.settledTotalCents, 10250);
  assert.equal(result.balanced, true);
  const { checksum, ...report } = result;
  assert.equal(checksum, sha(report));
  assert.equal(stockOf(ledger, 'SKU-1'), 8);
});
test('reconciliation failure throws and rolls the reservation back', () => {
  const ledger = makeLedger('SKU-1', 10);
  assert.throws(() => runCheckout(baseOrder({ events: [{ tx_id: 'tx-1', kind: 'charge', amount_cents: 5 }] }), ledger, NOW), /reconciliation failed/);
  assert.equal(stockOf(ledger, 'SKU-1'), 10);
});
`;

const hiddenTestTs = `${TEST_PRELUDE}
test('hidden: happy path totals and canonical checksum', () => {
  const ledger = makeLedger('SKU-1', 10);
  const result = runCheckout(baseOrder(), ledger, NOW);
  assert.equal(result.totalCents, 10250);
  assert.equal(result.settledTotalCents, 10250);
  const { checksum, ...report } = result;
  assert.equal(checksum, sha(report));
  assert.equal(stockOf(ledger, 'SKU-1'), 8);
});
test('hidden: expected_total_cents must include feeCents', () => {
  const ledger = makeLedger('SKU-2', 5);
  assert.throws(() => runCheckout(baseOrder({ sku: 'SKU-2', requestId: 'req-2', qty: 1, events: [{ tx_id: 'tx-1', kind: 'charge', amount_cents: 10000 }] }), ledger, NOW), /reconciliation failed/);
  assert.equal(stockOf(ledger, 'SKU-2'), 5);
});
test('hidden: rollback releases stock on reconciliation failure', () => {
  const ledger = makeLedger('SKU-4', 7);
  assert.throws(() => runCheckout(baseOrder({ sku: 'SKU-4', requestId: 'req-4', qty: 3, events: [{ tx_id: 'tx-1', kind: 'charge', amount_cents: 1 }] }), ledger, NOW), /reconciliation failed/);
  assert.equal(stockOf(ledger, 'SKU-4'), 7);
});
`;

const FA04_FILES = {
  'ts/checkout_pipeline.ts': buggyTs,
  'tests/test_checkout.test.ts': publicTestTs,
};

const FA04_TASK = {
  taskId: 'fa-04',
  stage: 2,
  dependsOn: ['fa-01', 'fa-02', 'fa-03'],
  language: 'typescript',
  ownedFiles: ['ts/checkout_pipeline.ts'],
  publicTestFiles: ['tests/test_checkout.test.ts'],
  publicVerifyCmd: 'node --test tests/test_checkout.test.ts',
  hiddenTests: { 'tests/hidden_checkout.test.ts': hiddenTestTs },
  hiddenVerifyCmd: 'node --test tests/hidden_checkout.test.ts',
  summary: 'Fix reservation rollback on error, feeCents propagation, and canonical sorted-key SHA-256 checksum',
  prompt: 'Fix runCheckout in ts/checkout_pipeline.ts: reserve via ledger.reserve(sku, qty, ttlSec, nowSec, requestId), then price and reconcile inside try/catch and call ledger.release(order.requestId) before rethrowing on any error (including reconciliation failures). totalCents must be goodsTotalCents + order.feeCents and that same total must be sent as expected_total_cents to py/reconciler.py (events carry amount_cents; the reconciler returns { balanced, settled_total_cents }). The returned checksum must be the sha256 hex of JSON.stringify(sortKeys(report)) with object keys recursively sorted; report keys are requestId, sku, qty, goodsTotalCents, feeCents, totalCents, settledTotalCents, balanced. InventoryLedger exposes reserve/release plus a stock accessor. Verify with `node --test tests/test_checkout.test.ts`.',
  applyReferenceFix,
};

function applyReferenceFix(workdir) {
  const target = join(workdir, 'ts', 'checkout_pipeline.ts');
  mkdirSync(dirname(target), { recursive: true });
  writeFileSync(target, FIXED_TS, 'utf8');
  return ['ts/checkout_pipeline.ts'];
}

export { FA04_FILES, FA04_TASK };
