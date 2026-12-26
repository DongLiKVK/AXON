import test from 'node:test';
import assert from 'node:assert/strict';

import { audit, freezePairedProtocol } from './audit.mjs';
import {
  parseGoogleLiveCostsCsv,
  reconcileTrack2CleanSingleDay,
} from './reconcile-track2-day2.mjs';

function makeManifest() {
  return freezePairedProtocol({
    protocolId: 'd2-track2-test',
    seed: 's2',
    controlStrategy: 'single_model:gemini-4-neon',
    treatmentStrategy: 'axon:gemini-4-helium-to-neon',
    version: 'v4',
    window: '2026-12-26/2026-12-26 PST',
    budget: 1_000_000_000,
    budgetUnit: 'JPY_micro',
    timeoutMs: 120_000,
    maxRetries: 2,
    verifier: 'independent-v1',
    tasks: [
      { taskId: 'h1', summary: 's1', inputDigest: 'sha256:111', split: 'heldout' },
      { taskId: 'h2', summary: 's2', inputDigest: 'sha256:222', split: 'heldout' },
    ],
  });
}

function makeRawRun() {
  return {
    control: {
      tasks: [
        { taskId: 'h1', endToEndLatencyMs: 2000 },
        { taskId: 'h2', endToEndLatencyMs: 3000 },
      ],
      receipts: [
        { requestId: 'raw-c1', attemptId: 'att-c1', taskId: 'h1', attempt: 1, model: 'gemini-4-neon', status: 'ok', latencyMs: 2000, promptTokens: 4000, completionTokens: 1000, cachedTokens: 0 },
        { requestId: 'raw-c2', attemptId: 'att-c2', taskId: 'h2', attempt: 1, model: 'gemini-4-neon', status: 'ok', latencyMs: 3000, promptTokens: 6000, completionTokens: 2000, cachedTokens: 0 },
      ],
      verdicts: [
        { verdictId: 'ver-c1', attemptId: 'att-c1', taskId: 'h1', attempt: 1, qualified: true },
        { verdictId: 'ver-c2', attemptId: 'att-c2', taskId: 'h2', attempt: 1, qualified: true },
      ],
    },
    treatment: {
      tasks: [
        { taskId: 'h1', endToEndLatencyMs: 1000 },
        { taskId: 'h2', endToEndLatencyMs: 1500 },
      ],
      receipts: [
        { requestId: 'raw-t1', attemptId: 'att-t1', taskId: 'h1', attempt: 1, model: 'gemini-4-helium', status: 'ok', latencyMs: 1000, promptTokens: 4000, completionTokens: 900, cachedTokens: 0 },
        { requestId: 'raw-t2', attemptId: 'att-t2', taskId: 'h2', attempt: 1, model: 'gemini-4-helium', status: 'ok', latencyMs: 1500, promptTokens: 6000, completionTokens: 2100, cachedTokens: 0 },
      ],
      verdicts: [
        { verdictId: 'ver-t1', attemptId: 'att-t1', taskId: 'h1', attempt: 1, qualified: true },
        { verdictId: 'ver-t2', attemptId: 'att-t2', taskId: 'h2', attempt: 1, qualified: true },
      ],
    },
  };
}

function makePoolWindow(overrides = {}) {
  return {
    otherGeminiCalls: 0,
    models: {
      'gemini-4-neon': { calls: 2, promptTokens: 10000, cachedTokens: 0, completionTokens: 3000 },
      'gemini-4-helium': { calls: 2, promptTokens: 10000, cachedTokens: 0, completionTokens: 3000 },
    },
    ...overrides,
  };
}

test('live unsettled Google CSV stays honestly blocked with partialBillingBlocked=true', () => {
  const gcpBuf = Buffer.from([
    'SKU,SKU ID,Service,Settled,Unsettled,Subtotal',
    'Generate content output token count gemini 4 neon text,2F66-38A2-E6E5,Gemini API,JP\xa50,~JP\xa5377,~JP\xa5377',
    'Generate content output token count gemini helium text,7FEA-422C-02EA,Gemini API,JP\xa50,~JP\xa5154,~JP\xa5154',
    'Generate content input token count gemini 4 neon text,25D2-14F6-B4CC,Gemini API,JP\xa50,~JP\xa545,~JP\xa545',
    'Generate content input token count gemini helium text,993C-98BE-6750,Gemini API,JP\xa50,~JP\xa523,~JP\xa523',
    'Total,,,,,~JP\xa5599',
  ].join('\n'), 'latin1');

  const parsed = parseGoogleLiveCostsCsv(gcpBuf);
  assert.equal(parsed.length, 4);
  assert.equal(parsed.every(r => r.isSettled === false), true);

  const manifest = makeManifest();
  const res = reconcileTrack2CleanSingleDay({
    manifest,
    rawRun: makeRawRun(),
    gcpCsvBuffer: gcpBuf,
    poolWindowCounts: makePoolWindow(),
    salt: 'salt-live',
  });
  assert.equal(res.summary.exactZeroContamination, true);
  assert.equal(res.summary.allSkusSettled, false);
  assert.equal(res.summary.billingStatus, 'live_unsettled_pending');
  assert.equal(res.summary.controlTotalJpy, 422);
  assert.equal(res.summary.treatmentTotalJpy, 177);
  assert.equal(res.summary.deltaJpy, -245);
  assert.equal(res.summary.deltaPct, -58.06);
  assert.equal(res.summary.controlMinorTotal, 422_000_000);
  assert.equal(res.summary.treatmentMinorTotal, 177_000_000);

  const rep = audit(res.control, res.treatment, { manifest });
  assert.equal(rep.guardrails.partialBillingBlocked, true);
  assert.equal(rep.conclusion.savingsClaimAllowed, false);
});

test('settled Google CSV flips to confirmed invoice and passes audit() cleanly without PII', () => {
  const gcpBuf = Buffer.from([
    'SKU,SKU ID,Service,Settled,Unsettled,Subtotal',
    'Generate content output token count gemini 4 neon text,2F66-38A2-E6E5,Gemini API,"JP\xa5377",JP\xa50,"JP\xa5377"',
    'Generate content output token count gemini helium text,7FEA-422C-02EA,Gemini API,JP\xa5154,JP\xa50,JP\xa5154',
    'Generate content input token count gemini 4 neon text,25D2-14F6-B4CC,Gemini API,JP\xa545,JP\xa50,JP\xa545',
    'Generate content input token count gemini helium text,993C-98BE-6750,Gemini API,JP\xa523,JP\xa50,JP\xa523',
    'Total,,,,,JP\xa5599',
  ].join('\n'), 'latin1');

  const manifest = makeManifest();
  const res = reconcileTrack2CleanSingleDay({
    manifest,
    rawRun: makeRawRun(),
    gcpCsvBuffer: gcpBuf,
    poolWindowCounts: makePoolWindow(),
    salt: 'salt-settled',
  });
  assert.equal(res.summary.allSkusSettled, true);
  assert.equal(res.summary.billingStatus, 'settled_invoice');
  assert.equal(res.summary.controlMinorTotal, 422_000_000);
  assert.equal(res.summary.treatmentMinorTotal, 177_000_000);

  const serialized = JSON.stringify(res);
  assert.doesNotMatch(serialized, /raw-c1|raw-t1|att-c1|ver-c1/);

  const rep = audit(res.control, res.treatment, { manifest });
  assert.equal(rep.comparable, true);
  assert.deepEqual(rep.issues, []);
  assert.equal(rep.conclusion.realBenefitStatus, 'verified_treatment_advantage');
  assert.equal(rep.conclusion.savingsClaimAllowed, true);
});

test('rejects contaminated pool window, token mismatch, and unexpected SKU rows', () => {
  const gcpBuf = Buffer.from([
    'SKU,SKU ID,Service,Settled,Unsettled,Subtotal',
    'Generate content output token count gemini 4 neon text,2F66-38A2-E6E5,Gemini API,JP\xa50,~JP\xa5377,~JP\xa5377',
    'Generate content output token count gemini helium text,7FEA-422C-02EA,Gemini API,JP\xa50,~JP\xa5154,~JP\xa5154',
    'Generate content input token count gemini 4 neon text,25D2-14F6-B4CC,Gemini API,JP\xa50,~JP\xa545,~JP\xa545',
    'Generate content input token count gemini helium text,993C-98BE-6750,Gemini API,JP\xa50,~JP\xa523,~JP\xa523',
  ].join('\n'), 'latin1');

  assert.throws(
    () => reconcileTrack2CleanSingleDay({
      manifest: makeManifest(),
      rawRun: makeRawRun(),
      gcpCsvBuffer: gcpBuf,
      poolWindowCounts: makePoolWindow({ otherGeminiCalls: 1 }),
    }),
    /Contaminated/,
  );

  assert.throws(
    () => reconcileTrack2CleanSingleDay({
      manifest: makeManifest(),
      rawRun: makeRawRun(),
      gcpCsvBuffer: gcpBuf,
      poolWindowCounts: makePoolWindow({
        models: {
          'gemini-4-neon': { calls: 2, promptTokens: 9999, cachedTokens: 0, completionTokens: 3000 },
          'gemini-4-helium': { calls: 2, promptTokens: 10000, cachedTokens: 0, completionTokens: 3000 },
        },
      }),
    }),
    /parity mismatch/,
  );

  const extraSkuBuf = Buffer.from(
    gcpBuf.toString('latin1') + '\nGenerate content cached input token count gemini 4 neon text,CACD,Gemini API,JP\xa50,~JP\xa51,~JP\xa51',
    'latin1',
  );
  assert.throws(
    () => reconcileTrack2CleanSingleDay({
      manifest: makeManifest(),
      rawRun: makeRawRun(),
      gcpCsvBuffer: extraSkuBuf,
      poolWindowCounts: makePoolWindow(),
    }),
    /Unexpected cached input/,
  );
});
