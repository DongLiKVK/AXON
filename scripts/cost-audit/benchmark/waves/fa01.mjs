import { writeFileSync } from 'node:fs';
import path from 'node:path';

const BUGGY_TS = `export type Coupon = { kind: 'percent' | 'fixed'; value: number };
export function priceOrder(subtotalCents: number, coupons: Array<Coupon>, taxRateBps: number): number {
  let amount = subtotalCents;
  // BUG 1: percentages run in input order (not descending by value); BUG 2: Math.round is half-up.
  for (const coupon of coupons) {
    if (coupon.kind === 'percent') amount = Math.round((amount * (100 - coupon.value)) / 100);
  }
  // BUG 3: tax is applied before fixed-amount coupons are subtracted.
  amount = Math.round((amount * (10000 + taxRateBps)) / 10000);
  for (const coupon of coupons) {
    if (coupon.kind === 'fixed') amount -= coupon.value;
  }
  return Math.max(0, amount);
}
`;

const FIXED_TS = `export type Coupon = { kind: 'percent' | 'fixed'; value: number };
function roundHalfToEven(x: number): number {
  const floor = Math.floor(x);
  const diff = x - floor;
  if (diff > 0.5) return floor + 1;
  if (diff < 0.5) return floor;
  return floor % 2 === 0 ? floor : floor + 1;
}
export function priceOrder(subtotalCents: number, coupons: Array<Coupon>, taxRateBps: number): number {
  const percents = coupons.filter((c) => c.kind === 'percent').sort((a, b) => b.value - a.value);
  let amount = subtotalCents;
  for (const coupon of percents) amount = roundHalfToEven((amount * (100 - coupon.value)) / 100);
  for (const coupon of coupons) if (coupon.kind === 'fixed') amount -= coupon.value;
  if (amount < 0) amount = 0;
  return roundHalfToEven((amount * (10000 + taxRateBps)) / 10000);
}
`;

const PUBLIC_TEST_TS = `import test from 'node:test';
import assert from 'node:assert/strict';
import { priceOrder } from '../ts/pricing.ts';
test('percent then fixed then tax', () => {
  assert.equal(priceOrder(1000, [{ kind: 'percent', value: 10 }, { kind: 'fixed', value: 200 }], 1000), 770);
});
test('percent coupons stack in descending value order', () => {
  assert.equal(priceOrder(105, [{ kind: 'percent', value: 5 }, { kind: 'percent', value: 10 }], 0), 89);
});
test('banker rounding (half-to-even) at percent and tax steps', () => {
  assert.equal(priceOrder(5, [{ kind: 'percent', value: 50 }], 0), 2);
  assert.equal(priceOrder(7, [{ kind: 'percent', value: 50 }], 0), 4);
  assert.equal(priceOrder(3, [], 5000), 4);
});
test('clamps to zero before tax', () => {
  assert.equal(priceOrder(100, [{ kind: 'fixed', value: 105 }], 1000), 0);
});
`;

const HIDDEN_TEST_TS = `import test from 'node:test';
import assert from 'node:assert/strict';
import { priceOrder } from '../ts/pricing.ts';
test('mixed percent and fixed coupons with tax', () => {
  assert.equal(priceOrder(1000, [{ kind: 'percent', value: 20 }, { kind: 'percent', value: 10 }, { kind: 'fixed', value: 50 }, { kind: 'fixed', value: 25 }], 825), 698);
});
test('coupon input order does not matter', () => {
  assert.equal(priceOrder(105, [{ kind: 'percent', value: 5 }, { kind: 'percent', value: 10 }], 0), 89);
  assert.equal(priceOrder(105, [{ kind: 'percent', value: 10 }, { kind: 'percent', value: 5 }], 0), 89);
});
test('half-to-even ties at percent and tax steps', () => {
  assert.equal(priceOrder(101, [{ kind: 'percent', value: 50 }], 0), 50);
  assert.equal(priceOrder(3, [], 5000), 4);
  assert.equal(priceOrder(999, [], 875), 1086);
});
test('over-discount clamps to zero', () => {
  assert.equal(priceOrder(500, [{ kind: 'percent', value: 100 }, { kind: 'fixed', value: 10 }], 500), 0);
  assert.equal(priceOrder(100, [{ kind: 'fixed', value: 40 }, { kind: 'fixed', value: 60 }], 1000), 0);
  assert.equal(priceOrder(250, [{ kind: 'fixed', value: 300 }], 2000), 0);
});
`;

export const FA01_FILES = {
  'ts/pricing.ts': BUGGY_TS,
  'tests/test_pricing.test.ts': PUBLIC_TEST_TS,
};

export const FA01_TASK = {
  taskId: 'fa-01',
  stage: 1,
  dependsOn: [],
  language: 'typescript',
  ownedFiles: ['ts/pricing.ts'],
  publicTestFiles: ['tests/test_pricing.test.ts'],
  publicVerifyCmd: 'node --test tests/test_pricing.test.ts',
  hiddenTests: { 'tests/hidden_pricing.test.ts': HIDDEN_TEST_TS },
  hiddenVerifyCmd: 'node --test tests/hidden_pricing.test.ts',
  summary: 'Fix coupon stacking order, banker rounding, tax-after-discount, and min-0 clamp',
  prompt:
    "Fix ts/pricing.ts so priceOrder applies percentage coupons in descending value order with banker's rounding (half-to-even) at each step, then subtracts fixed-amount coupons, clamps the total to >= 0, and finally applies taxRateBps (basis points, 1/10000) with banker's rounding. Verify with: node --test tests/test_pricing.test.ts",
  applyReferenceFix(workdir) {
    writeFileSync(path.join(workdir, 'ts/pricing.ts'), FIXED_TS, 'utf8');
  },
};
