import test from 'node:test';
import assert from 'node:assert/strict';

import { audit } from './audit.mjs';
import {
  FIXED_A_MANIFEST_DIGEST,
  assignRowsToWaves,
  buildFixedAAuditExport,
  partitionWaveRowsByTask,
  reconcileSwarmWaves,
} from './reconcile-swarm-waves.mjs';

function makeCsv(rows) {
  const header = '"时间","类型","令牌","分组","模型","流","输入 Token","输出 Token","缓存读取","缓存写入","费用","耗时","IP","请求 ID","详情"';
  const body = rows.map(r =>
    `"${r.time}","消费","${r.token}","default","${r.model}","true","${r.p}","${r.c}","${r.cache ?? 0}","0","¥${r.cost}","1s","127.0.0.1","raw-${r.id}","ok"`,
  );
  return [header, ...body].join('\n');
}

test('partitionWaveRowsByTask matches stage 1 and stage 2 tasks uniquely by turns and tokens', () => {
  const tasks = [
    { taskId: 'fa-01', stage: 1, attempts: [{ writerTurns: 2 }], tokens: { prompt: 300, completion: 50 } },
    { taskId: 'fa-02', stage: 1, attempts: [{ writerTurns: 1 }], tokens: { prompt: 200, completion: 40 } },
    { taskId: 'fa-04', stage: 2, attempts: [{ writerTurns: 1 }], tokens: { prompt: 400, completion: 80 } },
  ];
  const rows = [
    { rowIndex: 0, timestampMs: 1000, promptTokens: 100, completionTokens: 20, minor: 100 },
    { rowIndex: 1, timestampMs: 1100, promptTokens: 200, completionTokens: 40, minor: 220 },
    { rowIndex: 2, timestampMs: 1200, promptTokens: 200, completionTokens: 30, minor: 180 },
    { rowIndex: 3, timestampMs: 2000, promptTokens: 400, completionTokens: 80, minor: 500 },
  ];

  const mapped = partitionWaveRowsByTask(tasks, rows);
  assert.equal(mapped.get('fa-01').reduce((s, r) => s + r.minor, 0), 280);
  assert.equal(mapped.get('fa-02').reduce((s, r) => s + r.minor, 0), 220);
  assert.equal(mapped.get('fa-04').reduce((s, r) => s + r.minor, 0), 500);
});

test('assignRowsToWaves excludes unrelated tokens and never double counts overlapping edges', () => {
  const waves = [
    { key: 'w1', summary: { startedAtUtc: '2026-12-25T20:00:00.000Z', endedAtUtc: '2026-12-25T20:01:00.000Z' } },
    { key: 'w2', summary: { startedAtUtc: '2026-12-25T20:01:02.000Z', endedAtUtc: '2026-12-25T20:02:00.000Z' } },
  ];
  const rows = [
    { tokenName: 'ds1214', timestampMs: Date.parse('2026-12-25T20:01:00.000Z'), minor: 100 },
    { tokenName: 'ds1214', timestampMs: Date.parse('2026-12-25T20:01:02.000Z'), minor: 200 },
    { tokenName: 'axon-audit-ctrl', timestampMs: Date.parse('2026-12-25T20:01:10.000Z'), minor: 9999 },
  ];

  const { buckets, excludedByToken, outsideWindowCount } = assignRowsToWaves(waves, rows, ['ds1214', 'axon-audit-treat']);
  assert.equal(buckets.get('w1').length, 1);
  assert.equal(buckets.get('w2').length, 1);
  assert.equal(excludedByToken['axon-audit-ctrl'], 1);
  assert.equal(outsideWindowCount, 0);
});

test('reconcileSwarmWaves retains unreceipted billed rows and produces audit.mjs-valid exports', () => {
  const waves = [
    {
      key: 'v0-fixed-a',
      round: 'v0',
      waveId: 'wave-fixed-a',
      strategy: 'swarm:v0-baseline',
      summary: {
        round: 'v0',
        waveId: 'wave-fixed-a',
        manifestDigest: FIXED_A_MANIFEST_DIGEST,
        startedAtUtc: '2026-12-25T20:10:00.000Z',
        endedAtUtc: '2026-12-25T20:11:00.000Z',
        metrics: { taskCount: 2, qualifiedCount: 2, wallClockSec: 60, paidCallsMade: 2, estimatedCostCny: 0.002, totalTokens: { prompt: 300, completion: 100, cached: 0 } },
        tasks: [
          { taskId: 'fa-01', stage: 1, ownedFiles: ['a.ts'], qualified: true, costCny: 0.001, tokens: { prompt: 100, completion: 40, cached: 0 }, qualifiedJobId: 'j1', attempts: [{ writerTurns: 1, latencyMs: 1000, queueWaitMs: 0 }] },
          { taskId: 'fa-04', stage: 2, ownedFiles: ['b.ts'], qualified: true, costCny: 0.001, tokens: { prompt: 200, completion: 60, cached: 0 }, qualifiedJobId: 'j2', attempts: [{ writerTurns: 1, latencyMs: 1200, queueWaitMs: 0 }] },
        ],
      },
    },
    {
      key: 'v2-fixed-a',
      round: 'v2',
      waveId: 'wave-fixed-a',
      strategy: 'swarm:v2-iter',
      summary: {
        round: 'v2',
        waveId: 'wave-fixed-a',
        manifestDigest: FIXED_A_MANIFEST_DIGEST,
        startedAtUtc: '2026-12-25T20:20:00.000Z',
        endedAtUtc: '2026-12-25T20:21:00.000Z',
        metrics: { taskCount: 2, qualifiedCount: 2, wallClockSec: 40, paidCallsMade: 2, estimatedCostCny: 0.001, totalTokens: { prompt: 200, completion: 50, cached: 0 } },
        tasks: [
          { taskId: 'fa-01', stage: 1, ownedFiles: ['a.ts'], qualified: true, costCny: 0.0005, tokens: { prompt: 80, completion: 20, cached: 0 }, qualifiedJobId: 'j3', attempts: [{ writerTurns: 1, latencyMs: 800, queueWaitMs: 0 }] },
          { taskId: 'fa-04', stage: 2, ownedFiles: ['b.ts'], qualified: true, costCny: 0.0005, tokens: { prompt: 120, completion: 30, cached: 0 }, qualifiedJobId: 'j4', attempts: [{ writerTurns: 1, latencyMs: 900, queueWaitMs: 0 }] },
        ],
      },
    },
    {
      key: 'v1-unseen-2',
      round: 'v1',
      waveId: 'wave-unseen-2',
      strategy: 'swarm:v1-iter',
      summary: {
        round: 'v1',
        waveId: 'wave-unseen-2',
        manifestDigest: 'abc',
        startedAtUtc: '2026-12-25T20:30:00.000Z',
        endedAtUtc: '2026-12-25T20:31:00.000Z',
        metrics: { taskCount: 1, qualifiedCount: 0, wallClockSec: 10, paidCallsMade: 1, estimatedCostCny: 0, totalTokens: { prompt: 0, completion: 0, cached: 0 } },
        tasks: [],
      },
    },
  ];

  const csv = makeCsv([
    { id: 1, time: '2026-12-25T20:10:20Z', token: 'ds1214', model: 'deepseek-v4.1-flash-1214', p: 100, c: 40, cost: '0.001000' },
    { id: 2, time: '2026-12-25T20:10:50Z', token: 'ds1214', model: 'deepseek-v4.1-flash-1214', p: 200, c: 60, cost: '0.001200' },
    { id: 3, time: '2026-12-25T20:20:20Z', token: 'ds1214', model: 'deepseek-v4.1-flash-1214', p: 80, c: 20, cost: '0.000500' },
    { id: 4, time: '2026-12-25T20:20:50Z', token: 'ds1214', model: 'deepseek-v4.1-flash-1214', p: 120, c: 30, cost: '0.000600' },
    { id: 5, time: '2026-12-25T20:30:10Z', token: 'ds1214', model: 'deepseek-v4.1-flash-1214', p: 500, c: 100, cost: '0.000350' },
    { id: 6, time: '2026-12-25T20:20:30Z', token: 'axon-audit-ctrl', model: 'gpt-6.3-astra', p: 900, c: 100, cost: '0.050000' },
  ]);

  const { report, fixedAExports } = reconcileSwarmWaves({ waves, gfgLogsText: csv, salt: 'test-salt' });
  assert.equal(report.totalSwarmBilledRows, 5);
  assert.equal(report.excludedByToken['axon-audit-ctrl'], 1);
  assert.equal(report.waves[2].actualMinor, 350);
  assert.equal(report.waves[2].exactTokenMatch, false);
  assert.equal(report.comparisons.fixedAV0ToV2.actualDeltaPct, -50);

  const audited = audit(fixedAExports['v0-fixed-a'], fixedAExports['v2-fixed-a']);
  assert.equal(audited.comparable, true);
  assert.deepEqual(audited.issues, []);
  assert.equal(audited.guardrails.naiveSuccessOnlyFallacy.detected, false);
  assert.equal(audited.guardrails.lowerDeliveryTotalPriceTrap.detected, false);
  assert.equal(audited.conclusion.realBenefitStatus, 'verified_treatment_advantage');
  assert.equal(audited.conclusion.savingsClaimAllowed, true);
});
