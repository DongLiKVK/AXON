import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

import { audit } from './audit.mjs';
import {
  assertTemplateHasNoFabricatedBilling,
  buildObservedPlanTemplate,
  buildVendorAblationPlan,
  checkWindowContamination,
  validateSameVendorConfig,
} from './ablation-vendor-plan.mjs';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const SCRIPT = path.join(HERE, 'ablation-vendor-plan.mjs');

test('manifestDigest is deterministic across repeated calls and option key order', () => {
  const a = buildVendorAblationPlan({
    vendor: 'deepseek-official',
    mode: '4-arm',
    suite: 'long-horizon',
    seed: 'det-seed-1',
    baselineSha: '56df4c667b119c5d39ae3ac06d8d41728a61c4b3',
    window: '2026-12-27T00:00:00Z/2026-12-27T23:59:59Z',
  });
  const b = buildVendorAblationPlan({
    window: '2026-12-27T00:00:00Z/2026-12-27T23:59:59Z',
    baselineSha: '56df4c667b119c5d39ae3ac06d8d41728a61c4b3',
    seed: 'det-seed-1',
    suite: 'long-horizon',
    mode: '4-arm',
    vendor: 'deepseek-official',
  });
  assert.equal(a.manifest.manifestDigest, b.manifest.manifestDigest);
  assert.equal(a.ablationPlanDigest, b.ablationPlanDigest);
  assert.match(a.manifest.manifestDigest, /^[a-f0-9]{64}$/);
  assert.equal(a.arms.length, 4);

  const c = buildVendorAblationPlan({
    vendor: 'deepseek-official',
    mode: '4-arm',
    suite: 'long-horizon',
    seed: 'det-seed-2',
    baselineSha: '56df4c667b119c5d39ae3ac06d8d41728a61c4b3',
    window: '2026-12-27T00:00:00Z/2026-12-27T23:59:59Z',
  });
  assert.notEqual(a.manifest.manifestDigest, c.manifest.manifestDigest);
});

test('accepts default deepseek-official and arbitrary custom 3rd same-vendor dual-tier config', () => {
  const ds = validateSameVendorConfig('deepseek-official');
  assert.equal(ds.vendorId, 'deepseek-official');
  assert.equal(ds.strongModel, 'deepseek-reasoner');
  assert.equal(ds.fastModel, 'deepseek-chat');

  const custom = validateSameVendorConfig({
    vendorId: 'qwen-dashscope',
    displayName: 'Alibaba DashScope Official',
    baseUrl: 'https://dashscope.aliyuncs.com/compatible-mode/v1',
    controlBaseUrl: 'https://dashscope.aliyuncs.com/compatible-mode/v1',
    treatmentBaseUrl: 'https://dashscope.aliyuncs.com/compatible-mode/v1',
    strongModel: 'qwen3-max',
    fastModel: 'qwen3-flash',
    controlCostTier: 'paid_mid',
    treatmentPrimaryCostTier: 'paid_low',
    treatmentEscalationCostTier: 'paid_mid',
    billingCurrency: 'CNY',
    billingTimezone: 'UTC+08:00',
    billingTimezoneIana: 'Asia/Shanghai',
  });
  assert.equal(custom.vendorId, 'qwen-dashscope');
  const twoArm = buildVendorAblationPlan({ vendor: custom, mode: '2-arm', suite: 'v1' });
  assert.equal(twoArm.arms.length, 2);
  const tzIds = twoArm.windowIsolationChecklist.timezones.map(t => t.id);
  assert.deepEqual(tzIds, ['UTC', 'PST', 'vendorBilling']);
});

test('rejects cross-vendor mixing, identical models, and free/local tiers or slots', () => {
  assert.throws(
    () =>
      validateSameVendorConfig({
        vendorId: 'deepseek-official',
        controlVendorId: 'deepseek-official',
        treatmentVendorId: 'openai-official',
        baseUrl: 'https://api.deepseek.com/v1',
        strongModel: 'deepseek-reasoner',
        fastModel: 'deepseek-chat',
      }),
    /Cross-vendor mixing/,
  );

  assert.throws(
    () =>
      validateSameVendorConfig({
        vendorId: 'deepseek-official',
        baseUrl: 'https://api.deepseek.com/v1',
        treatmentBaseUrl: 'https://api.openai.com/v1',
        strongModel: 'deepseek-reasoner',
        fastModel: 'deepseek-chat',
      }),
    /Cross-vendor origin mixing/,
  );

  assert.throws(
    () =>
      validateSameVendorConfig({
        vendorId: 'deepseek-official',
        baseUrl: 'https://api.deepseek.com/v1',
        strongModel: 'deepseek-chat',
        fastModel: 'deepseek-chat',
      }),
    /distinct models/,
  );

  assert.throws(
    () =>
      validateSameVendorConfig({
        vendorId: 'deepseek-official',
        baseUrl: 'https://api.deepseek.com/v1',
        strongModel: 'deepseek-reasoner',
        fastModel: 'deepseek-chat',
        treatmentPrimaryCostTier: 'free_pool',
      }),
    /Non-commercial cost tier/,
  );

  assert.throws(
    () =>
      validateSameVendorConfig({
        vendorId: 'deepseek-official',
        baseUrl: 'https://api.deepseek.com/v1',
        strongModel: 'deepseek-reasoner',
        fastModel: 'deepseek-chat',
        treatmentPrimarySlotId: 'deepseek-credits-pool',
      }),
    /Free\/local slot/,
  );
});

test('checkWindowContamination passes clean window and blocks all 4 contamination classes', () => {
  const clean = {
    vendorId: 'deepseek-official',
    windowStartUtc: '2026-12-27T01:00:00Z',
    windowEndUtc: '2026-12-27T02:00:00Z',
    crossVendorContamination: 0,
    freeCreditsUsed: 0,
    windowOverlap: false,
    missingUsageCount: 0,
    calls: [
      {
        vendorId: 'deepseek-official',
        baseUrlHost: 'api.deepseek.com',
        model: 'deepseek-chat',
        costTier: 'paid_low',
        timestampUtc: '2026-12-27T01:15:00Z',
        promptTokens: 1200,
        completionTokens: 400,
      },
    ],
  };
  const okRes = checkWindowContamination(clean, {
    expectedVendorId: 'deepseek-official',
    expectedHost: 'api.deepseek.com',
    allowedModels: ['deepseek-chat', 'deepseek-reasoner'],
  });
  assert.equal(okRes.comparableReady, true);
  assert.deepEqual(okRes.blockingReasons, []);

  // 1) Cross-vendor contamination (both explicit and hidden inside calls)
  const crossExplicit = checkWindowContamination({ ...clean, crossVendorContamination: 2 });
  assert.equal(crossExplicit.comparableReady, false);
  assert.equal(crossExplicit.checks.crossVendorContamination.passed, false);

  const crossDerived = checkWindowContamination(
    {
      ...clean,
      calls: [{ ...clean.calls[0], vendorId: 'openai-official', baseUrlHost: 'api.openai.com' }],
    },
    { expectedVendorId: 'deepseek-official', expectedHost: 'api.deepseek.com' },
  );
  assert.equal(crossDerived.comparableReady, false);
  assert.equal(crossDerived.metrics.crossVendorContamination, 1);

  // 2) Free credits used (both explicit and derived from free_pool)
  const freeExplicit = checkWindowContamination({ ...clean, freeCreditsUsed: 50 });
  assert.equal(freeExplicit.comparableReady, false);
  assert.equal(freeExplicit.checks.freeCreditsUsed.passed, false);

  const freeDerived = checkWindowContamination({
    ...clean,
    calls: [{ ...clean.calls[0], costTier: 'free_pool' }],
  });
  assert.equal(freeDerived.comparableReady, false);
  assert.ok(freeDerived.metrics.freeCreditsUsed > 0);

  // 3) Window overlap (explicit, overlapping otherWindows, and out-of-window call)
  const overlapExplicit = checkWindowContamination({ ...clean, windowOverlap: true });
  assert.equal(overlapExplicit.comparableReady, false);
  assert.equal(overlapExplicit.checks.windowOverlap.passed, false);

  const overlapDerived = checkWindowContamination({
    ...clean,
    otherWindows: [{ startUtc: '2026-12-27T01:30:00Z', endUtc: '2026-12-27T03:00:00Z' }],
  });
  assert.equal(overlapDerived.comparableReady, false);
  assert.equal(overlapDerived.metrics.windowOverlap, true);

  const outOfWindowCall = checkWindowContamination({
    ...clean,
    calls: [{ ...clean.calls[0], timestampUtc: '2026-12-27T02:30:00Z' }],
  });
  assert.equal(outOfWindowCall.comparableReady, false);
  assert.equal(outOfWindowCall.metrics.windowOverlap, true);

  // 4) Missing usage count (explicit and derived)
  const missingExplicit = checkWindowContamination({ ...clean, missingUsageCount: 1 });
  assert.equal(missingExplicit.comparableReady, false);
  assert.equal(missingExplicit.checks.missingUsageCount.passed, false);

  const missingDerived = checkWindowContamination({
    ...clean,
    calls: [{ ...clean.calls[0], completionTokens: null }],
  });
  assert.equal(missingDerived.comparableReady, false);
  assert.equal(missingDerived.metrics.missingUsageCount, 1);

  // Fail closed when metrics are omitted entirely
  const emptyRes = checkWindowContamination({});
  assert.equal(emptyRes.comparableReady, false);
  assert.equal(emptyRes.blockingReasons.length, 4);
});

test('observed-plan.template.json has zero fabricated billing and passes audit.mjs manifest verification', () => {
  const plan = buildVendorAblationPlan({ vendor: 'deepseek-official', mode: '4-arm', suite: 'long-horizon' });
  const tpl = buildObservedPlanTemplate(plan);
  const report = assertTemplateHasNoFabricatedBilling(tpl);
  assert.equal(report.protocol.manifestVerified, true);
  assert.equal(report.comparable, false);
  assert.equal(report.conclusion.savingsClaimAllowed, false);
  assert.deepEqual(report.groups[0].knownMinor, {});
  assert.deepEqual(report.groups[1].knownMinor, {});

  // Verify direct call to untouched audit.mjs accepts the template cleanly
  const direct = audit(tpl.control, tpl.treatment, { manifest: tpl.manifest });
  assert.equal(direct.protocol.manifestVerified, true);
  assert.equal(direct.comparable, false);
  assert.equal(tpl.control.bills.length, 0);
  assert.equal(tpl.treatment.bills.length, 0);
  assert.equal(tpl.arms.length, 4);
  for (const arm of tpl.arms) {
    assert.deepEqual(arm.bills, []);
    assert.deepEqual(arm.receipts, []);
    assert.deepEqual(arm.verdicts, []);
  }
});

test('CLI generates template offline and enforces --check-window exit codes', () => {
  const tmp = mkdtempSync(path.join(tmpdir(), 'axon-ablation-plan-'));
  try {
    const outDir = path.join(tmp, 'out');
    const gen = spawnSync(
      process.execPath,
      [SCRIPT, '--out-dir', outDir, '--vendor', 'deepseek-official', '--mode', '4-arm', '--suite', 'long-horizon'],
      { encoding: 'utf8' },
    );
    assert.equal(gen.status, 0, gen.stderr);
    const meta = JSON.parse(gen.stdout);
    assert.equal(meta.ok, true);
    const tpl = JSON.parse(readFileSync(path.join(outDir, 'observed-plan.template.json'), 'utf8'));
    assert.equal(tpl.manifestDigest, meta.manifestDigest);
    assertTemplateHasNoFabricatedBilling(tpl);

    const cleanFile = path.join(tmp, 'clean.json');
    writeFileSync(
      cleanFile,
      JSON.stringify({
        crossVendorContamination: 0,
        freeCreditsUsed: 0,
        windowOverlap: false,
        missingUsageCount: 0,
      }),
      'utf8',
    );
    const okChk = spawnSync(process.execPath, [SCRIPT, '--check-window', cleanFile], { encoding: 'utf8' });
    assert.equal(okChk.status, 0, okChk.stderr);
    assert.equal(JSON.parse(okChk.stdout).comparableReady, true);

    const badFile = path.join(tmp, 'bad.json');
    writeFileSync(
      badFile,
      JSON.stringify({
        crossVendorContamination: 0,
        freeCreditsUsed: 1,
        windowOverlap: false,
        missingUsageCount: 0,
      }),
      'utf8',
    );
    const badChk = spawnSync(process.execPath, [SCRIPT, '--check-window', badFile], { encoding: 'utf8' });
    assert.equal(badChk.status, 1);
    assert.equal(JSON.parse(badChk.stdout).comparableReady, false);
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
});
