// Wave fa-02: reservation ledger — TTL expiry boundary, requestId idempotency, partial backorder, idempotent release.
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

const buggyTs = `type Reservation = { requestId: string; sku: string; allocated: number; backordered: number; expiresAt: number };

export class InventoryLedger {
  private stock: Record<string, number>;
  private reservations = new Map<string, Reservation>();
  constructor(initialStock: Record<string, number>) { this.stock = { ...initialStock }; }
  private expire(nowSec: number): void { for (const [id, r] of this.reservations) if (r.expiresAt < nowSec) this.reservations.delete(id); }
  available(sku: string, nowSec: number): number { this.expire(nowSec); let held = 0; for (const r of this.reservations.values()) if (r.sku === sku) held += r.allocated; return (this.stock[sku] ?? 0) - held; }
  reserve(sku: string, qty: number, ttlSec: number, nowSec: number, requestId: string, opts: { allowPartial?: boolean } = {}): Reservation {
    this.expire(nowSec);
    const expiresAt = nowSec + ttlSec;
    const avail = this.available(sku, nowSec);
    if (avail >= qty) { const rec: Reservation = { requestId, sku, allocated: qty, backordered: 0, expiresAt }; this.reservations.set(requestId, rec); return rec; }
    if (opts.allowPartial) return { requestId, sku, allocated: 0, backordered: 0, expiresAt };
    throw new Error('insufficient stock');
  }
  release(requestId: string): boolean { return this.reservations.delete(requestId); }
}
`;

// Reference fix: inclusive expiry boundary, active-requestId replay, real partial backorder math.
const FIXES = [
  ['r.expiresAt < nowSec', 'r.expiresAt <= nowSec'],
  ['    this.expire(nowSec);\n    const expiresAt', '    this.expire(nowSec);\n    const seen = this.reservations.get(requestId);\n    if (seen) return { ...seen };\n    const expiresAt'],
  ["    if (opts.allowPartial) return { requestId, sku, allocated: 0, backordered: 0, expiresAt };\n    throw new Error('insufficient stock');", "    if (!opts.allowPartial) throw new Error('insufficient stock');\n    const allocated = Math.max(avail, 0);\n    const rec: Reservation = { requestId, sku, allocated, backordered: qty - allocated, expiresAt };\n    if (allocated > 0) this.reservations.set(requestId, rec);\n    return rec;"],
];
const fixedTs = FIXES.reduce((src, [from, to]) => { if (!src.includes(from)) throw new Error('fa-02: reference fix anchor missing'); return src.replace(from, to); }, buggyTs);

const publicTestTs = `import test from 'node:test';
import assert from 'node:assert/strict';
import { InventoryLedger } from '../ts/inventory.ts';

const make = (stock: number) => new InventoryLedger({ 'sku-a': stock });

test('available counts active reservations and expires at the boundary', () => {
  const l = make(10);
  assert.equal(l.available('sku-a', 100), 10);
  const rec = l.reserve('sku-a', 4, 60, 100, 'req-1');
  assert.deepEqual([rec.allocated, rec.backordered, rec.expiresAt], [4, 0, 160]);
  assert.deepEqual([l.available('sku-a', 159), l.available('sku-a', 160)], [6, 10]);
});

test('reserve rejects short stock and release is idempotent', () => {
  const l = make(10);
  assert.throws(() => l.reserve('sku-a', 11, 60, 100, 'req-2'), /insufficient stock/);
  l.reserve('sku-a', 10, 60, 100, 'req-3');
  assert.equal(l.available('sku-a', 100), 0);
  assert.deepEqual([l.release('req-3'), l.release('req-3'), l.release('unknown')], [true, false, false]);
  assert.equal(l.available('sku-a', 100), 10);
});
`;

const hiddenTestTs = `import test from 'node:test';
import assert from 'node:assert/strict';
import { InventoryLedger } from '../ts/inventory.ts';

const make = (stock: number) => new InventoryLedger({ 'sku-a': stock });

test('expiry boundary is inclusive', () => {
  const l = make(10);
  assert.equal(l.reserve('sku-a', 4, 30, 100, 'h1').expiresAt, 130);
  assert.deepEqual([l.available('sku-a', 129), l.available('sku-a', 130)], [6, 10]);
});

test('reserve replays an active requestId without reserving more', () => {
  const l = make(10);
  const first = l.reserve('sku-a', 4, 60, 100, 'h2');
  assert.deepEqual(l.reserve('sku-a', 4, 60, 110, 'h2'), first);
  assert.deepEqual(l.reserve('sku-a', 9, 60, 110, 'h2'), first);
  assert.equal(l.available('sku-a', 110), 6);
});

test('partial backorder allocates what is available and release is idempotent', () => {
  const l = make(5);
  const rec = l.reserve('sku-a', 8, 60, 100, 'h3', { allowPartial: true });
  assert.deepEqual([rec.allocated, rec.backordered, rec.expiresAt], [5, 3, 160]);
  assert.equal(l.available('sku-a', 100), 0);
  assert.deepEqual([l.release('h3'), l.release('h3'), l.release('unknown')], [true, false, false]);
  assert.equal(l.available('sku-a', 100), 5);
  l.reserve('sku-a', 5, 60, 100, 'h4');
  const none = l.reserve('sku-a', 3, 60, 100, 'h5', { allowPartial: true });
  assert.deepEqual([none.allocated, none.backordered], [0, 3]);
  assert.equal(l.release('h5'), false);
});
`;

export const FA02_FILES = { 'ts/inventory.ts': buggyTs, 'tests/test_inventory.test.ts': publicTestTs };
export function applyReferenceFix(workdir) {
  const files = { ...FA02_FILES, 'ts/inventory.ts': fixedTs, 'tests/hidden_inventory.test.ts': hiddenTestTs };
  for (const [rel, src] of Object.entries(files)) { const target = join(workdir, rel); mkdirSync(dirname(target), { recursive: true }); writeFileSync(target, src, 'utf8'); }
}

export const FA02_TASK = {
  taskId: 'fa-02', stage: 1, dependsOn: [], language: 'typescript',
  ownedFiles: ['ts/inventory.ts'], publicTestFiles: ['tests/test_inventory.test.ts'],
  publicVerifyCmd: 'node --test tests/test_inventory.test.ts',
  hiddenTests: { 'tests/hidden_inventory.test.ts': hiddenTestTs },
  hiddenVerifyCmd: 'node --test tests/hidden_inventory.test.ts',
  summary: 'Fix reservation TTL expiry boundary, requestId idempotency, partial backorder allocation, and idempotent release',
  prompt: 'The reservation ledger in ts/inventory.ts has several defects. Fix InventoryLedger so that:\n- available(sku, nowSec) expires every reservation with expiresAt <= nowSec first, then returns unreserved stock.\n- reserve(...) expires stale reservations first, then returns the existing record when requestId is still active, without reserving extra stock.\n- When available stock is below qty and opts.allowPartial is set, allocate everything available and report the rest as backordered, storing a reservation only when allocated > 0; otherwise throw new Error("insufficient stock").\n- release(requestId) is idempotent: true the first time it frees stock, false for unknown or already-released ids.\nKeep the public API unchanged and make node --test tests/test_inventory.test.ts pass.',
  applyReferenceFix,
};
