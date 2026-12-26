import test from 'node:test';
import assert from 'node:assert/strict';
import { audit, freezePairedProtocol, recomputeTaskPair } from './audit.mjs';
import {
  importGfgAudit,
  parseGfgLogs,
  parseMoneyToMicroUnits,
} from './import-gfg-logs.mjs';

const HEX64 = /^[a-f0-9]{64}$/;

function makeManifest() {
  return freezePairedProtocol({
    protocolId: 'proto-gfg-e2e',
    seed: 'seed-gfg-2026',
    controlStrategy: 'single_model:strong-fixed',
    treatmentStrategy: 'axon:hybrid-pool',
    version: 'v1.0.0',
    baseline: 'base-sha-001',
    window: '2026-04-15/2026-04-15 UTC',
    budget: 100,
    budgetUnit: 'logical_points',
    timeoutMs: 60000,
    maxRetries: 2,
    verifier: 'verify-suite-v1',
    tasks: [
      { taskId: 't01', summary: 'tuning task 01', inputDigest: 'digest-t01', split: 'tuning' },
      { taskId: 'h01', summary: 'heldout task 01', inputDigest: 'digest-h01', split: 'heldout' },
    ],
  });
}

function makeFixture({
  controlToken = 'axon-audit-ctrl',
  treatmentToken = 'axon-audit-treat',
  rawApiKey = ['s', 'k', '-test-redaction-dummy-99999'].join(''),
} = {}) {
  const manifest = makeManifest();
  const t0 = Date.parse('2026-04-15T10:00:00Z');
  const rawRun = {
    standard: 'suite-v1',
    apiKey: rawApiKey,
    control: {
      tokenName: controlToken,
      apiKey: rawApiKey,
      tasks: [
        { taskId: 't01', standard: 'suite-v1', endToEndLatencyMs: 1400 },
        { taskId: 'h01', standard: 'suite-v1', endToEndLatencyMs: 1800 },
      ],
      receipts: [
        {
          requestId: 'raw-req-ctrl-t01-1',
          taskId: 't01',
          attempt: 1,
          role: 'controller',
          status: 'ok',
          billingSource: 'gfg_relay',
          model: 'gpt-4o-mini',
          timestampMs: t0 + 5_000,
          promptTokens: 120,
          completionTokens: 45,
          latencyMs: 1250,
          round: 'round-1',
          tokenName: controlToken,
          apiKey: rawApiKey,
        },
        {
          requestId: 'raw-req-ctrl-h01-1',
          taskId: 'h01',
          attempt: 1,
          role: 'controller',
          status: 'ok',
          billingSource: 'gfg_relay',
          model: 'gpt-4o-mini',
          timestampMs: t0 + 65_000,
          promptTokens: 200,
          completionTokens: 80,
          latencyMs: 1650,
          round: 'round-1',
          tokenName: controlToken,
          apiKey: rawApiKey,
        },
      ],
      verdicts: [
        { taskId: 't01', attempt: 1, qualified: true, round: 'round-1', humanReworkMinutes: 0 },
        { taskId: 'h01', attempt: 1, qualified: true, round: 'round-1', humanReworkMinutes: 0 },
      ],
    },
    treatment: {
      tokenName: treatmentToken,
      apiKey: rawApiKey,
      tasks: [
        { taskId: 't01', standard: 'suite-v1', endToEndLatencyMs: 1100 },
        { taskId: 'h01', standard: 'suite-v1', endToEndLatencyMs: 900 },
      ],
      receipts: [
        {
          requestId: 'raw-req-treat-t01-1',
          taskId: 't01',
          attempt: 1,
          role: 'worker',
          status: 'ok',
          billingSource: 'gfg_relay',
          model: 'gpt-4o-mini',
          timestampMs: t0 + 125_000,
          promptTokens: 100,
          completionTokens: 40,
          latencyMs: 950,
          round: 'round-1',
          tokenName: treatmentToken,
          apiKey: rawApiKey,
        },
        {
          requestId: 'raw-req-treat-h01-1',
          taskId: 'h01',
          attempt: 1,
          role: 'worker',
          status: 'ok',
          billingSource: 'local_free',
          model: 'local-qwen-free',
          timestampMs: t0 + 185_000,
          promptTokens: 180,
          completionTokens: 60,
          latencyMs: 700,
          round: 'round-1',
        },
      ],
      verdicts: [
        { taskId: 't01', attempt: 1, qualified: true, round: 'round-1', humanReworkMinutes: 0 },
        { taskId: 'h01', attempt: 1, qualified: true, round: 'round-1', humanReworkMinutes: 0 },
      ],
    },
  };

  const gfgLogs = [
    {
      rawRowId: 'gfg-row-1',
      rowIndex: 0,
      timestampMs: t0 + 7_000,
      tokenName: controlToken,
      model: 'gpt-4o-mini',
      isStream: true,
      promptTokens: 120,
      completionTokens: 45,
      currency: 'CNY',
      minor: 4215,
      latencyMs: 1250,
      detailHasRefund: false,
    },
    {
      rawRowId: 'gfg-row-2',
      rowIndex: 1,
      timestampMs: t0 + 67_000,
      tokenName: controlToken,
      model: 'gpt-4o-mini',
      isStream: true,
      promptTokens: 200,
      completionTokens: 80,
      currency: 'CNY',
      minor: 70700,
      latencyMs: 1650,
      detailHasRefund: false,
    },
    {
      rawRowId: 'gfg-row-3',
      rowIndex: 2,
      timestampMs: t0 + 127_000,
      tokenName: treatmentToken,
      model: 'gpt-4o-mini',
      isStream: true,
      promptTokens: 100,
      completionTokens: 40,
      currency: 'CNY',
      minor: 3100,
      latencyMs: 950,
      detailHasRefund: false,
    },
  ];

  return { manifest, rawRun, gfgLogs, controlToken, treatmentToken, rawApiKey };
}

test('1. parseMoneyToMicroUnits parses exact 6-decimal micro-units and rejects invalid inputs', () => {
  assert.deepEqual(parseMoneyToMicroUnits('¥0.000000'), { currency: 'CNY', minor: 0 });
  assert.deepEqual(parseMoneyToMicroUnits('¥0.004215'), { currency: 'CNY', minor: 4215 });
  assert.deepEqual(parseMoneyToMicroUnits('0.0707'), { currency: 'CNY', minor: 70700 });
  assert.deepEqual(parseMoneyToMicroUnits('$0.001234'), { currency: 'USD', minor: 1234 });

  for (const bad of [
    '-¥0.001000',
    '-0.001',
    '',
    'abc',
    '¥',
    '0.1.2',
    '¥0.0000001',
    '0.1234567',
    null,
    undefined,
  ]) {
    assert.throws(() => parseMoneyToMicroUnits(bad), `expected throw for ${String(bad)}`);
  }
});

test('2. parseGfgLogs parses BOM Chinese CSV, English CSV, TSV copy-paste, and JSON items', () => {
  const bomZhCsv = [
    '\uFEFF时间,令牌,模型,流,TOKEN,费用,耗时,详情',
    '2026-04-15 10:00:05,axon-audit-ctrl,gpt-4o-mini,是,120/45,¥0.004215,1.25s,模型倍率 1.00',
    '2026-04-15 10:01:10,axon-audit-treat,gpt-4o-mini,否,80/20,¥0.000000,850ms,已退款',
  ].join('\n');

  const zhRows = parseGfgLogs(bomZhCsv);
  assert.equal(zhRows.length, 2);
  assert.equal(zhRows[0].tokenName, 'axon-audit-ctrl');
  assert.equal(zhRows[0].model, 'gpt-4o-mini');
  assert.equal(zhRows[0].isStream, true);
  assert.equal(zhRows[0].promptTokens, 120);
  assert.equal(zhRows[0].completionTokens, 45);
  assert.equal(zhRows[0].currency, 'CNY');
  assert.equal(zhRows[0].minor, 4215);
  assert.equal(zhRows[0].latencyMs, 1250);
  assert.equal(zhRows[0].detailHasRefund, false);
  assert.ok(Number.isFinite(zhRows[0].timestampMs) && zhRows[0].timestampMs > 0);

  assert.equal(zhRows[1].tokenName, 'axon-audit-treat');
  assert.equal(zhRows[1].isStream, false);
  assert.equal(zhRows[1].promptTokens, 80);
  assert.equal(zhRows[1].completionTokens, 20);
  assert.equal(zhRows[1].currency, 'CNY');
  assert.equal(zhRows[1].minor, 0);
  assert.equal(zhRows[1].latencyMs, 850);
  assert.equal(zhRows[1].detailHasRefund, true);

  const enCsv = [
    'Time,Token,Model,Stream,Tokens,Cost,Latency,Detail',
    '2026-04-15T10:00:05Z,axon-audit-ctrl,gpt-4o-mini,true,120/45,$0.001234,1250ms,normal charge',
  ].join('\n');
  const enRows = parseGfgLogs(enCsv);
  assert.equal(enRows.length, 1);
  assert.equal(enRows[0].tokenName, 'axon-audit-ctrl');
  assert.equal(enRows[0].model, 'gpt-4o-mini');
  assert.equal(enRows[0].isStream, true);
  assert.equal(enRows[0].promptTokens, 120);
  assert.equal(enRows[0].completionTokens, 45);
  assert.equal(enRows[0].currency, 'USD');
  assert.equal(enRows[0].minor, 1234);
  assert.equal(enRows[0].latencyMs, 1250);
  assert.equal(enRows[0].detailHasRefund, false);

  const tsv = [
    '时间\t令牌\t模型\t流\tTOKEN\t费用\t耗时\t详情',
    '2026-04-15 10:02:00\taxon-audit-ctrl\tclaude-3-5-sonnet\t是\t300/150\t¥0.0707\t2.40s\t正常扣费',
  ].join('\n');
  const tsvRows = parseGfgLogs(tsv);
  assert.equal(tsvRows.length, 1);
  assert.equal(tsvRows[0].tokenName, 'axon-audit-ctrl');
  assert.equal(tsvRows[0].model, 'claude-3-5-sonnet');
  assert.equal(tsvRows[0].isStream, true);
  assert.equal(tsvRows[0].promptTokens, 300);
  assert.equal(tsvRows[0].completionTokens, 150);
  assert.equal(tsvRows[0].currency, 'CNY');
  assert.equal(tsvRows[0].minor, 70700);
  assert.equal(tsvRows[0].latencyMs, 2400);
  assert.equal(tsvRows[0].detailHasRefund, false);

  const jsonPayload = JSON.stringify({
    success: true,
    data: {
      items: [
        {
          id: 1001,
          created_at: 1776247205,
          token_name: 'axon-audit-ctrl',
          model_name: 'gpt-4o-mini',
          is_stream: true,
          prompt_tokens: 120,
          completion_tokens: 45,
          cost: '¥0.004215',
          use_time: 1250,
          content: 'normal',
        },
      ],
    },
  });
  const jsonRows = parseGfgLogs(jsonPayload);
  assert.equal(jsonRows.length, 1);
  assert.equal(jsonRows[0].tokenName, 'axon-audit-ctrl');
  assert.equal(jsonRows[0].model, 'gpt-4o-mini');
  assert.equal(jsonRows[0].isStream, true);
  assert.equal(jsonRows[0].promptTokens, 120);
  assert.equal(jsonRows[0].completionTokens, 45);
  assert.equal(jsonRows[0].currency, 'CNY');
  assert.equal(jsonRows[0].minor, 4215);
  assert.equal(jsonRows[0].detailHasRefund, false);
  assert.ok(Number.isFinite(jsonRows[0].timestampMs) && jsonRows[0].timestampMs > 0);
});

test('3. importGfgAudit ignores unrelated token rows and throws on unmatched receipts or audit-token charges', () => {
  const base = makeFixture();
  const logsWithUnrelated = [
    ...base.gfgLogs,
    {
      rawRowId: 'gfg-row-unrelated',
      rowIndex: 3,
      timestampMs: Date.parse('2026-04-15T10:05:00Z'),
      tokenName: 'personal-unrelated-token',
      model: 'gpt-4o-mini',
      isStream: false,
      promptTokens: 50,
      completionTokens: 10,
      currency: 'CNY',
      minor: 9999,
      latencyMs: 500,
      detailHasRefund: false,
    },
  ];

  const { summary } = importGfgAudit({
    manifest: base.manifest,
    rawRun: base.rawRun,
    gfgLogs: logsWithUnrelated,
    salt: 'salt-test-3',
  });
  assert.equal(summary.controlIgnoredNonAuditLogs, 1);

  const missingChargeLogs = base.gfgLogs.slice(1);
  assert.throws(() => importGfgAudit({
    manifest: base.manifest,
    rawRun: base.rawRun,
    gfgLogs: missingChargeLogs,
    salt: 'salt-test-3',
  }));

  const extraAuditChargeLogs = [
    ...base.gfgLogs,
    {
      rawRowId: 'gfg-row-orphan-ctrl',
      rowIndex: 4,
      timestampMs: Date.parse('2026-04-15T10:10:00Z'),
      tokenName: base.controlToken,
      model: 'gpt-4o-mini',
      isStream: true,
      promptTokens: 300,
      completionTokens: 100,
      currency: 'CNY',
      minor: 12345,
      latencyMs: 1100,
      detailHasRefund: false,
    },
  ];
  assert.throws(() => importGfgAudit({
    manifest: base.manifest,
    rawRun: base.rawRun,
    gfgLogs: extraAuditChargeLogs,
    salt: 'salt-test-3',
  }));
});

test('4. importGfgAudit emits explicit minor: 0 confirmed bill for local_free receipts', () => {
  const { manifest, rawRun, gfgLogs } = makeFixture();
  const { treatment } = importGfgAudit({
    manifest,
    rawRun,
    gfgLogs,
    salt: 'salt-test-4',
  });

  const freeReceipt = treatment.receipts.find(r => r.taskId === 'h01' && r.attempt === 1);
  assert.ok(freeReceipt, 'expected local_free receipt for h01');
  assert.deepEqual(freeReceipt.usage, { kind: 'none', reason: 'free-local-tier' });

  const freeBills = treatment.bills.filter(b => b.requestId === freeReceipt.requestId);
  assert.equal(freeBills.length, 1);
  assert.equal(freeBills[0].source, 'invoice');
  assert.equal(freeBills[0].confirmed, true);
  assert.equal(freeBills[0].kind, 'charge');
  assert.equal(freeBills[0].currency, 'CNY');
  assert.equal(freeBills[0].minor, 0);
});

test('5. importGfgAudit enforces strict de-identification on all IDs and serialized output', () => {
  const { manifest, rawRun, gfgLogs, controlToken, treatmentToken, rawApiKey } = makeFixture();
  const { control, treatment } = importGfgAudit({
    manifest,
    rawRun,
    gfgLogs,
    controlToken,
    treatmentToken,
    salt: 'salt-test-5',
  });

  for (const group of [control, treatment]) {
    for (const task of group.tasks) {
      if (task.cacheIsolationId != null) assert.match(task.cacheIsolationId, HEX64);
      if (task.workdirIsolationId != null) assert.match(task.workdirIsolationId, HEX64);
    }
    for (const r of group.receipts) {
      assert.match(r.requestId, HEX64);
      if (r.attemptId != null) assert.match(r.attemptId, HEX64);
    }
    for (const v of group.verdicts) {
      if (v.verdictId != null) assert.match(v.verdictId, HEX64);
      if (v.attemptId != null) assert.match(v.attemptId, HEX64);
    }
    for (const b of group.bills) {
      assert.match(b.entryId, HEX64);
      assert.match(b.requestId, HEX64);
      if (b.refundOfEntryId != null) assert.match(b.refundOfEntryId, HEX64);
    }
  }

  const serialized = JSON.stringify({ control, treatment });
  for (const secret of [
    rawApiKey,
    controlToken,
    treatmentToken,
    'raw-req-ctrl-t01-1',
    'raw-req-ctrl-h01-1',
    'raw-req-treat-t01-1',
    'raw-req-treat-h01-1',
  ]) {
    assert.equal(serialized.includes(secret), false, `output must not leak ${secret}`);
  }
});

test('6. end-to-end integration with freezePairedProtocol, audit, and recomputeTaskPair', () => {
  const { manifest, rawRun, gfgLogs } = makeFixture();
  const { control, treatment } = importGfgAudit({
    manifest,
    rawRun,
    gfgLogs,
    salt: 'salt-test-6',
  });

  const report = audit(control, treatment, { manifest });
  assert.equal(report.comparable, true);
  assert.equal(report.protocol.manifestVerified, true);
  assert.equal(report.issues.length, 0);
  assert.equal(report.groups[0].issues.length, 0);
  assert.equal(report.groups[1].issues.length, 0);
  assert.deepEqual(report.paired, ['h01', 't01']);

  for (const taskId of ['t01', 'h01']) {
    const check = recomputeTaskPair(control, treatment, taskId, { manifest });
    assert.equal(check.matchesReport, true, `recomputeTaskPair mismatch for ${taskId}`);
    assert.equal(check.discrepancies.length, 0);
  }
});

test('7. parseGfgLogs parses real Gfg exported CSV headers with separate token columns, cachedTokens, and rawId', () => {
  const realCsv = [
    '\uFEFF"时间","类型","令牌","分组","模型","流","输入 Token","输出 Token","缓存读取","缓存写入","费用","耗时","IP","请求 ID","详情"',
    '"2026-04-15 10:00:07","消费","axon-audit-ctrl","default","gpt-4o-mini","是","120","45","30","0","¥0.004215","1.25s","-","req-gfg-9001","模型倍率 1.00"',
  ].join('\n');

  const rows = parseGfgLogs(realCsv);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].tokenName, 'axon-audit-ctrl');
  assert.equal(rows[0].model, 'gpt-4o-mini');
  assert.equal(rows[0].isStream, true);
  assert.equal(rows[0].promptTokens, 120);
  assert.equal(rows[0].completionTokens, 45);
  assert.equal(rows[0].cachedTokens, 30);
  assert.equal(rows[0].currency, 'CNY');
  assert.equal(rows[0].minor, 4215);
  assert.equal(rows[0].latencyMs, 1250);
  assert.equal(rows[0].rawId, 'req-gfg-9001');
  assert.equal(rows[0].rawRowId, 'req-gfg-9001');
});

test('8. importGfgAudit matches completion-time logs via endedAtUtc and latencyMs beyond start-time skewSec', () => {
  const { manifest, rawRun, gfgLogs } = makeFixture();
  const t0 = Date.parse('2026-04-15T10:00:00Z');

  // Receipt 0 uses endedAtUtc (180s after start); log recorded 5s after endedAtUtc.
  rawRun.control.receipts[0].timestampMs = t0;
  rawRun.control.receipts[0].endedAtUtc = new Date(t0 + 180_000).toISOString();
  rawRun.control.receipts[0].latencyMs = 180_000;
  gfgLogs[0].timestampMs = t0 + 185_000;

  // Receipt 1 has no endedAtUtc and relies on latencyMs (150s after start); log recorded 4s after completion.
  rawRun.control.receipts[1].timestampMs = t0 + 300_000;
  delete rawRun.control.receipts[1].endedAtUtc;
  rawRun.control.receipts[1].latencyMs = 150_000;
  gfgLogs[1].timestampMs = t0 + 454_000;

  const { summary } = importGfgAudit({
    manifest,
    rawRun,
    gfgLogs,
    skewSec: 30,
    salt: 'salt-test-8',
  });
  assert.equal(summary.controlMatched, 2);
  assert.equal(summary.treatmentMatched, 1);
});

test('9. importGfgAudit scopes audit logs with windowStart/windowEnd and validates window arguments', () => {
  const { manifest, rawRun, gfgLogs, controlToken } = makeFixture();
  const t0 = Date.parse('2026-04-15T10:00:00Z');

  const logsWithOutOfWindow = [
    {
      rawRowId: 'gfg-row-pre-window',
      rowIndex: 99,
      timestampMs: t0 - 600_000,
      tokenName: controlToken,
      model: 'gpt-4o-mini',
      isStream: true,
      promptTokens: 500,
      completionTokens: 200,
      currency: 'CNY',
      minor: 50000,
      latencyMs: 1000,
      detailHasRefund: false,
    },
    ...gfgLogs,
    {
      rawRowId: 'gfg-row-post-window',
      rowIndex: 100,
      timestampMs: t0 + 3_600_000,
      tokenName: controlToken,
      model: 'gpt-4o-mini',
      isStream: true,
      promptTokens: 600,
      completionTokens: 250,
      currency: 'CNY',
      minor: 60000,
      latencyMs: 1000,
      detailHasRefund: false,
    },
  ];

  const { summary } = importGfgAudit({
    manifest,
    rawRun,
    gfgLogs: logsWithOutOfWindow,
    windowStart: '2026-04-15T10:00:00Z',
    windowEnd: '2026-04-15T10:10:00Z',
    salt: 'salt-test-9',
  });
  assert.equal(summary.ignoredOutOfWindowLogs, 2);
  assert.equal(summary.controlMatched, 2);
  assert.equal(summary.treatmentMatched, 1);

  assert.throws(() => importGfgAudit({
    manifest,
    rawRun,
    gfgLogs,
    windowStart: 'not-a-timestamp',
    salt: 'salt-test-9',
  }), /Invalid windowStart/);

  assert.throws(() => importGfgAudit({
    manifest,
    rawRun,
    gfgLogs,
    windowStart: '2026-04-15T10:10:00Z',
    windowEnd: '2026-04-15T10:00:00Z',
    salt: 'salt-test-9',
  }), /windowStart.*after.*windowEnd/);
});

test('10. importGfgAudit emits confirmed zero bill for unbilled failed null-token receipts and still rejects other unmatched receipts', () => {
  const base = makeFixture();
  base.rawRun.control.receipts[0].status = 'failed';
  base.rawRun.control.receipts[0].promptTokens = null;
  base.rawRun.control.receipts[0].completionTokens = null;
  const logsWithoutFirst = base.gfgLogs.slice(1);

  const { control, summary } = importGfgAudit({
    manifest: base.manifest,
    rawRun: base.rawRun,
    gfgLogs: logsWithoutFirst,
    salt: 'salt-test-10',
  });
  assert.equal(summary.controlUnbilledFailed, 1);
  assert.equal(summary.treatmentUnbilledFailed, 0);
  assert.equal(summary.controlMatched, 1);

  const failedReceipt = control.receipts.find(r => r.taskId === 't01' && r.attempt === 1);
  assert.ok(failedReceipt);
  const zeroBills = control.bills.filter(b => b.requestId === failedReceipt.requestId);
  assert.equal(zeroBills.length, 1);
  assert.equal(zeroBills[0].source, 'invoice');
  assert.equal(zeroBills[0].confirmed, true);
  assert.equal(zeroBills[0].kind, 'charge');
  assert.equal(zeroBills[0].currency, 'CNY');
  assert.equal(zeroBills[0].minor, 0);

  // Unmatched status: 'ok' receipt must still throw anti-silent-drop.
  const okFixture = makeFixture();
  assert.throws(() => importGfgAudit({
    manifest: okFixture.manifest,
    rawRun: okFixture.rawRun,
    gfgLogs: okFixture.gfgLogs.slice(1),
    salt: 'salt-test-10',
  }), /Anti-silent-drop failure/);

  // Unmatched status: 'failed' receipt with non-null tokens must still throw anti-silent-drop.
  const failedWithTokens = makeFixture();
  failedWithTokens.rawRun.control.receipts[0].status = 'failed';
  assert.throws(() => importGfgAudit({
    manifest: failedWithTokens.manifest,
    rawRun: failedWithTokens.rawRun,
    gfgLogs: failedWithTokens.gfgLogs.slice(1),
    salt: 'salt-test-10',
  }), /Anti-silent-drop failure/);
});

test('11. parseGfgLogs skips non-consumption top-up rows without cost while rejecting consumption rows missing cost', () => {
  const csvWithTopup = [
    '\uFEFF时间,类型,令牌,模型,流,输入 Token,输出 Token,费用,耗时',
    '2026-12-26 09:53:21,消耗,axon-audit-ctrl,gpt-6.3-astra,是,6985,3498,¥0.013972,73s',
    '2026-12-26 06:03:52,充值,,,,,,,',
  ].join('\n');
  const parsed = parseGfgLogs(csvWithTopup);
  assert.equal(parsed.length, 1);
  assert.equal(parsed[0].tokenName, 'axon-audit-ctrl');
  assert.equal(parsed[0].minor, 13972);

  const csvMissingConsumeCost = [
    '\uFEFF时间,类型,令牌,模型,流,输入 Token,输出 Token,费用,耗时',
    '2026-12-26 09:53:21,消耗,axon-audit-ctrl,gpt-6.3-astra,是,6985,3498,,73s',
  ].join('\n');
  assert.throws(() => parseGfgLogs(csvMissingConsumeCost), /Missing cost value/);
});
