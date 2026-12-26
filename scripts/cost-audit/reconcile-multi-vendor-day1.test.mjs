import test from 'node:test';
import assert from 'node:assert/strict';

import { audit, freezePairedProtocol } from './audit.mjs';
import {
  parseGoogleBillingSkuCsv,
  reconcileTrack1CrossVendor,
  reconcileTrack2GoogleSkuAggregate,
} from './reconcile-multi-vendor-day1.mjs';

function makeManifest(ctrl, treat) {
  return freezePairedProtocol({
    protocolId: 'mv-test',
    seed: 's1',
    controlStrategy: ctrl,
    treatmentStrategy: treat,
    version: 'v4',
    window: '2026-12-26/2026-12-26 UTC',
    budget: 1_000_000,
    budgetUnit: 'CNY_micro',
    timeoutMs: 120_000,
    maxRetries: 2,
    verifier: 'independent-v1',
    tasks: [
      { taskId: 'h1', summary: 's1', inputDigest: 'sha256:aaa', split: 'heldout' },
    ],
  });
}

test('reconcileTrack1CrossVendor checks exact DeepSeek parity and yields observed_regression in audit()', () => {
  const manifest = makeManifest('single_model:gfg-gpt-6.3-astra', 'axon:deepseek-official-to-gfg-gpt');
  const rawRun = {
    control: {
      tasks: [{ taskId: 'h1', endToEndLatencyMs: 5000 }],
      receipts: [{
        requestId: 'r-c1', attemptId: 'a-c1', taskId: 'h1', attempt: 1,
        slotId: 'relay-axon-audit-ctrl', model: 'gpt-6.3-astra', status: 'ok',
        startedAtUtc: '2026-12-26T02:32:00Z', endedAtUtc: '2026-12-26T02:32:05Z',
        latencyMs: 5000, promptTokens: 1000, completionTokens: 500, cachedTokens: 0,
      }],
      verdicts: [{ verdictId: 'v-c1', attemptId: 'a-c1', taskId: 'h1', attempt: 1, qualified: true }],
    },
    treatment: {
      tasks: [{ taskId: 'h1', endToEndLatencyMs: 3000 }],
      receipts: [{
        requestId: 'r-t1', attemptId: 'a-t1', taskId: 'h1', attempt: 1,
        slotId: 'deepseek-official', model: 'deepseek-flash', status: 'ok',
        startedAtUtc: '2026-12-26T02:32:10Z', endedAtUtc: '2026-12-26T02:32:13Z',
        latencyMs: 3000, promptTokens: 1200, completionTokens: 2000, cachedTokens: 200,
      }],
      verdicts: [{ verdictId: 'v-t1', attemptId: 'a-t1', taskId: 'h1', attempt: 1, qualified: true }],
    },
  };
  const gfgCsv = [
    '"时间","类型","令牌","分组","模型","流","输入 Token","输出 Token","缓存读取","缓存写入","费用","耗时","IP","请求 ID","详情"',
    '"2026-12-26T02:32:05Z","消费","axon-audit-ctrl","default","gpt-6.3-astra","true","1000","500","0","0","¥0.002000","5s","1.2.3.4","raw-999","ok"',
  ].join('\n');
  const dsCost = [
    'user_id,start_time_iso,end_time_iso,model,name,wallet_type,cost,currency',
    'Wechat-secret,2026-12-26T11:00:00+09:00,2026-12-26T12:00:00+09:00,deepseek-flash,deepseek-flash,Paid,0.00900400,CNY',
  ].join('\n');
  const dsAmt = [
    'user_id,start_time_iso,end_time_iso,model,name,api_key_name,api_key,type,price,amount,project_id,project_name',
    'Wechat-secret,2026-12-26T11:00:00+09:00,2026-12-26T12:00:00+09:00,deepseek-flash,deepseek-flash,axon,sk-secret,request_count,,1,p,n',
    'Wechat-secret,2026-12-26T11:00:00+09:00,2026-12-26T12:00:00+09:00,deepseek-flash,deepseek-flash,axon,sk-secret,input_cache_hit_tokens,0.00000002,200,p,n',
    'Wechat-secret,2026-12-26T11:00:00+09:00,2026-12-26T12:00:00+09:00,deepseek-flash,deepseek-flash,axon,sk-secret,input_cache_miss_tokens,0.000001,1000,p,n',
    'Wechat-secret,2026-12-26T11:00:00+09:00,2026-12-26T12:00:00+09:00,deepseek-flash,deepseek-flash,axon,sk-secret,output_tokens,0.000004,2000,p,n',
  ].join('\n');

  const res = reconcileTrack1CrossVendor({ manifest, rawRun, smokeRawRun: null, gfgCsvText: gfgCsv, deepseekCostCsvText: dsCost, deepseekAmountCsvText: dsAmt, salt: 's' });
  assert.equal(res.summary.parityExact, true);
  assert.equal(res.summary.controlGfgMinor, 2000);
  assert.equal(res.summary.treatmentTotalMinor, 9004);
  const serialized = JSON.stringify(res);
  assert.doesNotMatch(serialized, /Wechat-secret|sk-secret|raw-999|1\.2\.3\.4/);

  const rep = audit(res.control, res.treatment, { manifest });
  assert.equal(rep.comparable, true);
  assert.deepEqual(rep.issues, []);
  assert.equal(rep.conclusion.realBenefitStatus, 'verified_no_advantage_or_regression');
  assert.equal(rep.conclusion.savingsClaimAllowed, false);

  assert.throws(
    () => reconcileTrack1CrossVendor({
      manifest,
      rawRun,
      smokeRawRun: null,
      gfgCsvText: gfgCsv,
      deepseekCostCsvText: dsCost,
      deepseekAmountCsvText: dsAmt.replace(',2000,', ',2001,'),
    }),
    /mismatch/,
  );
});

test('reconcileTrack2GoogleSkuAggregate stays honestly non-confirmed and blocked in audit()', () => {
  const gcpBuf = Buffer.from([
    'SKU,SKU ID,Service,Gross,Discounts,Subtotal',
    'Generate content output token count gemini 4 neon text,2F66,Gemini API,"JP\xa51,284",~JP\xa50,"~JP\xa51,284"',
    'Generate content input token count gemini 4 neon text,25D2,Gemini API,JP\xa5522,~JP\xa50,~JP\xa5522',
    'Generate content cached input token count gemini 4 neon text,CACD,Gemini API,JP\xa564,~JP\xa50,~JP\xa564',
    'Generate content output token count gemini helium text,7FEA,Gemini API,JP\xa5170,~JP\xa50,~JP\xa5170',
    'Generate content input token count gemini helium text,993C,Gemini API,JP\xa524,~JP\xa50,~JP\xa524',
  ].join('\n'), 'latin1');
  const parsed = parseGoogleBillingSkuCsv(gcpBuf);
  assert.equal(parsed.length, 5);

  const manifest = makeManifest('single_model:gemini-4-neon', 'axon:gemini-4-helium-to-neon');
  const rawRun = {
    control: {
      tasks: [{ taskId: 'h1', endToEndLatencyMs: 2000 }],
      receipts: [{ requestId: 'rc', attemptId: 'ac', taskId: 'h1', attempt: 1, model: 'gemini-4-neon', status: 'ok', promptTokens: 1000, completionTokens: 500, cachedTokens: 0 }],
      verdicts: [{ verdictId: 'vc', attemptId: 'ac', taskId: 'h1', attempt: 1, qualified: true }],
    },
    treatment: {
      tasks: [{ taskId: 'h1', endToEndLatencyMs: 1000 }],
      receipts: [{ requestId: 'rt', attemptId: 'at', taskId: 'h1', attempt: 1, model: 'gemini-4-helium', status: 'ok', promptTokens: 1000, completionTokens: 500, cachedTokens: 0 }],
      verdicts: [{ verdictId: 'vt', attemptId: 'at', taskId: 'h1', attempt: 1, qualified: true }],
    },
  };
  const poolTotalsByModel = {
    'gemini-4-neon': { calls: 10, uncachedPromptTokens: 100_000, cachedTokens: 200_000, completionTokens: 50_000 },
    'gemini-4-helium': { calls: 10, uncachedPromptTokens: 100_000, cachedTokens: 0, completionTokens: 50_000 },
  };
  const res = reconcileTrack2GoogleSkuAggregate({ manifest, rawRun, gcpCsvBuffer: gcpBuf, poolTotalsByModel, salt: 's2' });
  assert.equal(res.summary.gcpCsvTotalJpy, 2064);
  assert.equal(res.summary.skuTotalsJpy.neonUncachedInput, 522);
  assert.equal(res.summary.skuTotalsJpy.neonCachedInput, 64);
  assert.equal(res.summary.skuTotalsJpy.neonOutput, 1284);
  assert.equal(res.summary.skuTotalsJpy.heliumInput, 24);
  assert.equal(res.summary.skuTotalsJpy.heliumOutput, 170);
  assert.ok(res.summary.apportionedTrack2Jpy.deltaPct < 0);
  const rep = audit(res.control, res.treatment, { manifest });
  assert.equal(rep.guardrails.partialBillingBlocked, true);
  assert.equal(rep.conclusion.savingsClaimAllowed, false);
});
