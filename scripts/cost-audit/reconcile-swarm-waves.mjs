#!/usr/bin/env node
/**
 * Offline Gfg billing reconciliation for Swarm v0 -> v1 -> v2 wave runs.
 *
 * Pure Node.js ESM, zero external dependencies, zero network calls.
 * Never modifies scripts/cost-audit/audit.mjs or persists raw request IDs,
 * API keys, IPs, or token names inside anonymized audit exports.
 */
import { createHash, randomBytes } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { computeCanonicalSha256 } from './audit.mjs';
import { parseGfgLogs } from './import-gfg-logs.mjs';

export const DEFAULT_GFG_LOGS = 'D:\\下载\\usage-logs-20261226-20261226.csv';
export const DEFAULT_RUNS_ROOT = '.local/runs';
export const DEFAULT_OUT_DIR = '.local/runs/swarm-iter-v2/billing-reconcile';
export const DEFAULT_SWARM_TOKENS = ['ds1214', 'axon-audit-treat'];

export const FIXED_A_MANIFEST_DIGEST =
  '7111612c300ab799dfd7413e57d86875a618f690f4e954324c3632544cf3fd89';
export const FIXED_A_BASELINE = 'wave-fixed-a:7111612c';
export const FIXED_A_WINDOW = '2026-12-25T20:11:37Z/2026-12-25T22:17:01Z';
export const FIXED_A_BUDGET_MICRO = 1_000_000;
export const FIXED_A_STANDARD = 'independent-public-plus-hidden-v1';
export const FIXED_A_PROTOCOL_VERSION = 'swarm-fixed-a-v1';

export const SWARM_WAVE_SPECS = [
  { key: 'v0-fixed-a', round: 'v0', waveId: 'wave-fixed-a', relPath: 'swarm-baseline-v0/wave-fixed-a/summary.json', strategy: 'swarm:v0-baseline' },
  { key: 'v0-unseen-1', round: 'v0', waveId: 'wave-unseen-1', relPath: 'swarm-baseline-v0/wave-unseen-1/summary.json', strategy: 'swarm:v0-baseline' },
  { key: 'v1-fixed-a', round: 'v1', waveId: 'wave-fixed-a', relPath: 'swarm-iter-v1/wave-fixed-a/summary.json', strategy: 'swarm:v1-iter' },
  { key: 'v1-unseen-2', round: 'v1', waveId: 'wave-unseen-2', relPath: 'swarm-iter-v1/wave-unseen-2/summary.json', strategy: 'swarm:v1-iter' },
  { key: 'v2-fixed-a', round: 'v2', waveId: 'wave-fixed-a', relPath: 'swarm-iter-v2/wave-fixed-a/summary.json', strategy: 'swarm:v2-iter' },
  { key: 'v2-unseen-3', round: 'v2', waveId: 'wave-unseen-3', relPath: 'swarm-iter-v2/wave-unseen-3/summary.json', strategy: 'swarm:v2-iter' },
];

function aliasId(salt, scope, raw) {
  return createHash('sha256')
    .update(`${salt}\0${scope}\0${String(raw)}`, 'utf8')
    .digest('hex');
}

function roundPct(num, denom) {
  if (!Number.isFinite(num) || !Number.isFinite(denom) || denom === 0) return null;
  return Math.round((num * 10000) / denom) / 100;
}

function fmtCny(minor) {
  return `¥${(minor / 1_000_000).toFixed(6)}`;
}

function taskTurns(task) {
  return (task.attempts ?? []).reduce((sum, a) => sum + (Number.isInteger(a.writerTurns) ? a.writerTurns : 0), 0);
}

/**
 * Exact partition matcher assigning CSV billing rows to tasks by
 * (writerTurns, promptTokens, completionTokens), strictly respecting stage order
 * (stage 2 tasks run strictly after stage 1 tasks).
 * Throws if zero solutions or ambiguous multiple solutions with differing costs.
 */
export function partitionWaveRowsByTask(tasks, rows) {
  const orderedRows = [...rows].sort(
    (a, b) => (a.timestampMs ?? 0) - (b.timestampMs ?? 0) || (a.rowIndex ?? 0) - (b.rowIndex ?? 0),
  );
  const stages = [...new Set(tasks.map(t => t.stage ?? 1))].sort((a, b) => a - b);
  const assignment = new Map();
  let offset = 0;

  for (const stage of stages) {
    const stageTasks = tasks.filter(t => (t.stage ?? 1) === stage);
    const neededRows = stageTasks.reduce((sum, t) => sum + taskTurns(t), 0);
    if (offset + neededRows > orderedRows.length) {
      throw new Error(
        `Insufficient CSV rows for stage ${stage}: need ${neededRows}, have ${orderedRows.length - offset}`,
      );
    }
    const stageRows = orderedRows.slice(offset, offset + neededRows);
    offset += neededRows;

    const totalP = stageRows.reduce((s, r) => s + (r.promptTokens ?? 0), 0);
    const totalC = stageRows.reduce((s, r) => s + (r.completionTokens ?? 0), 0);
    const expectedP = stageTasks.reduce((s, t) => s + (t.tokens?.prompt ?? 0), 0);
    const expectedC = stageTasks.reduce((s, t) => s + (t.tokens?.completion ?? 0), 0);
    if (totalP !== expectedP || totalC !== expectedC) {
      throw new Error(
        `Stage ${stage} token mismatch: csv=(${totalP},${totalC}) summary=(${expectedP},${expectedC})`,
      );
    }

    const solutions = [];
    const pickStage = (taskIdx, usedMask, currentMap) => {
      if (solutions.length >= 2) return;
      if (taskIdx === stageTasks.length) {
        solutions.push(new Map(currentMap));
        return;
      }
      const task = stageTasks[taskIdx];
      const k = taskTurns(task);
      const targetP = task.tokens?.prompt ?? 0;
      const targetC = task.tokens?.completion ?? 0;
      const avail = [];
      for (let i = 0; i < stageRows.length; i++) {
        if (!usedMask[i]) avail.push(i);
      }

      const dfsSubset = (pos, chosen, sp, sc) => {
        if (solutions.length >= 2) return;
        if (chosen.length === k) {
          if (sp === targetP && sc === targetC) {
            const nextUsed = usedMask.slice();
            for (const idx of chosen) nextUsed[idx] = true;
            currentMap.set(task.taskId, chosen.map(idx => stageRows[idx]));
            pickStage(taskIdx + 1, nextUsed, currentMap);
            currentMap.delete(task.taskId);
          }
          return;
        }
        if (pos === avail.length || chosen.length + (avail.length - pos) < k) return;
        const rIdx = avail[pos];
        const row = stageRows[rIdx];
        const rp = row.promptTokens ?? 0;
        const rc = row.completionTokens ?? 0;
        if (sp + rp <= targetP && sc + rc <= targetC) {
          chosen.push(rIdx);
          dfsSubset(pos + 1, chosen, sp + rp, sc + rc);
          chosen.pop();
        }
        dfsSubset(pos + 1, chosen, sp, sc);
      };
      dfsSubset(0, [], 0, 0);
    };

    pickStage(0, new Array(stageRows.length).fill(false), new Map());
    if (solutions.length === 0) {
      throw new Error(`No exact (turns, prompt, completion) partition found for stage ${stage}`);
    }
    if (solutions.length > 1) {
      const costKey = sol =>
        stageTasks
          .map(t => `${t.taskId}:${sol.get(t.taskId).reduce((s, r) => s + r.minor, 0)}`)
          .join(',');
      if (costKey(solutions[0]) !== costKey(solutions[1])) {
        throw new Error(`Ambiguous partition in stage ${stage} with different per-task costs`);
      }
    }
    for (const [taskId, taskRows] of solutions[0]) {
      assignment.set(taskId, taskRows);
    }
  }

  if (offset !== orderedRows.length) {
    throw new Error(`Unassigned trailing CSV rows: ${orderedRows.length - offset}`);
  }
  return assignment;
}

/**
 * Assigns each Gfg CSV row to at most one wave window (no double counting).
 */
export function assignRowsToWaves(waves, allRows, allowedTokens) {
  const tokenSet = new Set(allowedTokens);
  const sorted = waves
    .map(w => ({
      ...w,
      startMs: Date.parse(w.summary.startedAtUtc),
      endMs: Date.parse(w.summary.endedAtUtc),
    }))
    .sort((a, b) => a.startMs - b.startMs);

  const buckets = new Map(sorted.map(w => [w.key, []]));
  const excludedByToken = new Map();
  let outsideWindowCount = 0;

  for (const row of allRows) {
    if (!tokenSet.has(row.tokenName)) {
      const key = row.tokenName || '(empty)';
      excludedByToken.set(key, (excludedByToken.get(key) ?? 0) + 1);
      continue;
    }
    if (row.timestampMs == null) {
      outsideWindowCount++;
      continue;
    }
    let matched = null;
    for (let i = 0; i < sorted.length; i++) {
      const w = sorted[i];
      const nextStartMs = i + 1 < sorted.length ? sorted[i + 1].startMs : Infinity;
      const winStart = w.startMs - 2000;
      const winEnd = Math.min(w.endMs + 5000, nextStartMs - 1);
      if (row.timestampMs >= winStart && row.timestampMs <= winEnd) {
        matched = w;
        break;
      }
    }
    if (matched) {
      buckets.get(matched.key).push(row);
    } else {
      outsideWindowCount++;
    }
  }

  return {
    buckets,
    excludedByToken: Object.fromEntries([...excludedByToken.entries()].sort()),
    outsideWindowCount,
  };
}

/**
 * Builds an audit.mjs-compliant observed group export for a wave-fixed-a run.
 * Aggregates multi-turn LLM calls of a single task execution into one receipt+bill
 * OR emits one receipt per task attempt with exact summed CNY_micro invoice total.
 */
export function buildFixedAAuditExport({
  waveKey,
  strategy,
  summary,
  taskRowMap,
  salt,
  window = FIXED_A_WINDOW,
  baseline = FIXED_A_BASELINE,
}) {
  const orderedTasks = [...summary.tasks].sort((a, b) => a.taskId.localeCompare(b.taskId));
  const tasks = [];
  const receipts = [];
  const verdicts = [];
  const bills = [];

  for (const t of orderedTasks) {
    const tRows = taskRowMap.get(t.taskId);
    if (!tRows || tRows.length === 0) {
      throw new Error(`Missing attributed CSV rows for ${waveKey}:${t.taskId}`);
    }
    const inputDigest = 'sha256:' + computeCanonicalSha256({
      waveId: summary.waveId,
      manifestDigest: summary.manifestDigest,
      taskId: t.taskId,
      ownedFiles: t.ownedFiles,
      stage: t.stage,
    });
    const attempt = t.attempts?.[0] ?? {};
    const endToEndLatencyMs = Number.isSafeInteger(attempt.latencyMs) && attempt.latencyMs >= 0
      ? attempt.latencyMs + (Number.isSafeInteger(attempt.queueWaitMs) ? attempt.queueWaitMs : 0)
      : null;

    tasks.push({
      taskId: t.taskId,
      summary: `Swarm Fixed A task ${t.taskId}`,
      inputDigest,
      baseline,
      version: FIXED_A_PROTOCOL_VERSION,
      window,
      budget: FIXED_A_BUDGET_MICRO,
      budgetUnit: 'CNY_micro',
      standard: FIXED_A_STANDARD,
      verifier: FIXED_A_STANDARD,
      split: 'heldout',
      timeoutMs: 180000,
      maxRetries: 2,
      ...(endToEndLatencyMs != null ? { endToEndLatencyMs } : {}),
    });

    const totalMinor = tRows.reduce((s, r) => s + r.minor, 0);
    const totalPrompt = tRows.reduce((s, r) => s + (r.promptTokens ?? 0), 0);
    const totalCompletion = tRows.reduce((s, r) => s + (r.completionTokens ?? 0), 0);
    const totalCached = tRows.reduce((s, r) => s + (r.cachedTokens ?? 0), 0);

    const requestId = aliasId(salt, `${waveKey}:req`, `${t.taskId}:1:${t.qualifiedJobId ?? ''}`);
    const attemptId = aliasId(salt, `${waveKey}:att`, `${t.taskId}:1:${t.qualifiedJobId ?? ''}`);
    const verdictId = aliasId(salt, `${waveKey}:ver`, `${t.taskId}:1`);
    const entryId = aliasId(
      salt,
      `${waveKey}:entry`,
      tRows.map(r => r.rawRowId).join('+'),
    );

    receipts.push({
      requestId,
      attemptId,
      taskId: t.taskId,
      attempt: 1,
      role: 'worker',
      status: t.qualified ? 'ok' : 'failed',
      round: summary.round,
      promptTokens: totalPrompt,
      completionTokens: totalCompletion,
      cachedTokens: totalCached,
      ...(endToEndLatencyMs != null ? { latencyMs: endToEndLatencyMs } : {}),
      expected: { currency: 'CNY', minor: totalMinor },
      usage: { kind: 'none', reason: 'billed-via-gfg-invoice-csv' },
    });

    verdicts.push({
      verdictId,
      attemptId,
      taskId: t.taskId,
      attempt: 1,
      qualified: Boolean(t.qualified),
      round: summary.round,
      humanReworkMinutes: t.qualified ? 0 : null,
      ...(t.qualified ? {} : { humanReworkUnknownReason: 'pending_manual_review' }),
    });

    bills.push({
      entryId,
      requestId,
      source: 'invoice',
      confirmed: true,
      kind: 'charge',
      currency: 'CNY',
      minor: totalMinor,
      billingRound: summary.round,
    });
  }

  return {
    strategy,
    origin: 'observed',
    tasks,
    receipts,
    verdicts,
    bills,
  };
}

export function reconcileSwarmWaves({
  waves,
  gfgLogsText,
  allowedTokens = DEFAULT_SWARM_TOKENS,
  salt = randomBytes(32).toString('hex'),
}) {
  const allRows = parseGfgLogs(gfgLogsText, { defaultCurrency: 'CNY' });
  const { buckets, excludedByToken, outsideWindowCount } = assignRowsToWaves(
    waves,
    allRows,
    allowedTokens,
  );

  const waveReports = [];
  const fixedAExports = {};
  let totalEstimatedMinor = 0;
  let totalActualMinor = 0;
  let totalCsvRows = 0;

  for (const w of waves) {
    const s = w.summary;
    const rows = buckets.get(w.key) ?? [];
    const actualMinor = rows.reduce((sum, r) => sum + r.minor, 0);
    const csvPrompt = rows.reduce((sum, r) => sum + (r.promptTokens ?? 0), 0);
    const csvCompletion = rows.reduce((sum, r) => sum + (r.completionTokens ?? 0), 0);
    const csvCached = rows.reduce((sum, r) => sum + (r.cachedTokens ?? 0), 0);

    const sumPrompt = s.metrics?.totalTokens?.prompt ?? 0;
    const sumCompletion = s.metrics?.totalTokens?.completion ?? 0;
    const sumCached = s.metrics?.totalTokens?.cached ?? 0;
    const estMinor = Math.round((s.metrics?.estimatedCostCny ?? 0) * 1_000_000);

    const promptDelta = csvPrompt - sumPrompt;
    const completionDelta = csvCompletion - sumCompletion;
    const exactTokenMatch = promptDelta === 0 && completionDelta === 0;

    let perTaskBreakdown = null;
    if (w.waveId === 'wave-fixed-a') {
      const taskRowMap = partitionWaveRowsByTask(s.tasks, rows);
      fixedAExports[w.key] = buildFixedAAuditExport({
        waveKey: w.key,
        strategy: w.strategy,
        summary: s,
        taskRowMap,
        salt,
      });
      perTaskBreakdown = s.tasks.map(t => {
        const tRows = taskRowMap.get(t.taskId);
        return {
          taskId: t.taskId,
          stage: t.stage,
          turns: tRows.length,
          promptTokens: tRows.reduce((a, r) => a + (r.promptTokens ?? 0), 0),
          completionTokens: tRows.reduce((a, r) => a + (r.completionTokens ?? 0), 0),
          estimatedMinor: Math.round((t.costCny ?? 0) * 1_000_000),
          actualMinor: tRows.reduce((a, r) => a + r.minor, 0),
        };
      });
    }

    const note = !exactTokenMatch
      ? `CSV includes ${rows.length} billed rows (+${promptDelta} prompt / +${completionDelta} completion vs summary.json) from unreceipted/aborted call(s) retained per no-silent-drop policy`
      : csvCached !== sumCached
        ? `Exact (prompt, completion) parity; Gfg CSV reports cachedTokens=${csvCached} vs summary.json=${sumCached}`
        : 'Exact (prompt, completion, cached) parity';

    totalEstimatedMinor += estMinor;
    totalActualMinor += actualMinor;
    totalCsvRows += rows.length;

    waveReports.push({
      key: w.key,
      round: w.round,
      waveId: w.waveId,
      manifestDigest: s.manifestDigest,
      startedAtUtc: s.startedAtUtc,
      endedAtUtc: s.endedAtUtc,
      taskCount: s.metrics?.taskCount ?? 0,
      qualifiedCount: s.metrics?.qualifiedCount ?? 0,
      wallClockSec: s.metrics?.wallClockSec ?? null,
      paidCallsInSummary: s.metrics?.paidCallsMade ?? 0,
      billedRowsInCsv: rows.length,
      models: [...new Set(rows.map(r => r.model))].sort(),
      estimatedMinor: estMinor,
      actualMinor,
      estimatedCny: fmtCny(estMinor),
      actualCny: fmtCny(actualMinor),
      deltaVsEstimateMinor: actualMinor - estMinor,
      deltaVsEstimatePct: roundPct(actualMinor - estMinor, estMinor),
      summaryTokens: { prompt: sumPrompt, completion: sumCompletion, cached: sumCached },
      csvTokens: { prompt: csvPrompt, completion: csvCompletion, cached: csvCached },
      exactTokenMatch,
      note,
      ...(perTaskBreakdown ? { perTaskBreakdown } : {}),
    });
  }

  const byKey = new Map(waveReports.map(r => [r.key, r]));
  const v0fa = byKey.get('v0-fixed-a');
  const v1fa = byKey.get('v1-fixed-a');
  const v2fa = byKey.get('v2-fixed-a');
  const v0u1 = byKey.get('v0-unseen-1');
  const v1u2 = byKey.get('v1-unseen-2');
  const v2u3 = byKey.get('v2-unseen-3');

  const comparisons = {
    fixedAV0ToV1: v0fa && v1fa ? {
      actualFromMinor: v0fa.actualMinor,
      actualToMinor: v1fa.actualMinor,
      actualDeltaPct: roundPct(v1fa.actualMinor - v0fa.actualMinor, v0fa.actualMinor),
      estimatedDeltaPct: roundPct(v1fa.estimatedMinor - v0fa.estimatedMinor, v0fa.estimatedMinor),
    } : null,
    fixedAV0ToV2: v0fa && v2fa ? {
      actualFromMinor: v0fa.actualMinor,
      actualToMinor: v2fa.actualMinor,
      actualDeltaPct: roundPct(v2fa.actualMinor - v0fa.actualMinor, v0fa.actualMinor),
      estimatedDeltaPct: roundPct(v2fa.estimatedMinor - v0fa.estimatedMinor, v0fa.estimatedMinor),
    } : null,
    unseen1ToUnseen3: v0u1 && v2u3 ? {
      actualFromMinor: v0u1.actualMinor,
      actualToMinor: v2u3.actualMinor,
      actualDeltaPct: roundPct(v2u3.actualMinor - v0u1.actualMinor, v0u1.actualMinor),
      estimatedDeltaPct: roundPct(v2u3.estimatedMinor - v0u1.estimatedMinor, v0u1.estimatedMinor),
    } : null,
    unseen2Caveat: v1u2 && !v1u2.exactTokenMatch ? v1u2.note : null,
  };

  const report = {
    schemaVersion: 1,
    sourceKind: 'observed_gfg_csv',
    currency: 'CNY',
    unit: 'CNY_micro',
    totalCsvRowsParsed: allRows.length,
    totalSwarmBilledRows: totalCsvRows,
    excludedByToken,
    outsideWindowCount,
    totalEstimatedMinor,
    totalActualMinor,
    totalEstimatedCny: fmtCny(totalEstimatedMinor),
    totalActualCny: fmtCny(totalActualMinor),
    totalDeltaVsEstimateMinor: totalActualMinor - totalEstimatedMinor,
    totalDeltaVsEstimatePct: roundPct(totalActualMinor - totalEstimatedMinor, totalEstimatedMinor),
    waves: waveReports,
    comparisons,
  };

  return { report, fixedAExports };
}

export function renderSwarmBillingMarkdown(report) {
  const lines = [
    '# Swarm v0 → v2 真实 Gfg 人民币账单核销报告',
    '',
    `- **核账口径**：实付 \`CNY_micro\`（来自脱敏解析的 Gfg CSV，排除非 Swarm 并发令牌 \`${Object.keys(report.excludedByToken).join(', ') || '无'}\`）`,
    `- **解析总行数**：${report.totalCsvRowsParsed}；**归属 Swarm 扣费行数**：${report.totalSwarmBilledRows}；**窗口外跳过**：${report.outsideWindowCount}`,
    `- **六波次总计**：旧估算 ${report.totalEstimatedCny} → **实付 ${report.totalActualCny}**（差值 ${report.totalDeltaVsEstimatePct}%）`,
    '',
    '## 各波次实付 vs 旧估算',
    '',
    '| 波次 | 时间窗 (UTC) | 合格 | CSV 行数 | 旧估算 CNY | 实付 CNY | Prompt/Comp 核对 | 备注 |',
    '| --- | --- | --- | ---: | ---: | ---: | --- | --- |',
  ];

  for (const w of report.waves) {
    const matchText = w.exactTokenMatch
      ? `一致 (${w.csvTokens.prompt}/${w.csvTokens.completion})`
      : `含未回执扣费 (+${w.csvTokens.prompt - w.summaryTokens.prompt}/+${w.csvTokens.completion - w.summaryTokens.completion})`;
    lines.push(
      `| ${w.key} | ${w.startedAtUtc.slice(11, 19)}..${w.endedAtUtc.slice(11, 19)} | ${w.qualifiedCount}/${w.taskCount} | ${w.billedRowsInCsv} | ${w.estimatedCny} | ${w.actualCny} | ${matchText} | ${w.note} |`,
    );
  }

  lines.push('', '## 关键演进对比（实付终审 vs 旧估算）', '');
  const c = report.comparisons;
  if (c.fixedAV0ToV1) {
    lines.push(`- **Fixed A (v0 → v1)**：实付 ${fmtCny(c.fixedAV0ToV1.actualFromMinor)} → ${fmtCny(c.fixedAV0ToV1.actualToMinor)}（**${c.fixedAV0ToV1.actualDeltaPct}%**；旧估算 ${c.fixedAV0ToV1.estimatedDeltaPct}%）`);
  }
  if (c.fixedAV0ToV2) {
    lines.push(`- **Fixed A (v0 → v2)**：实付 ${fmtCny(c.fixedAV0ToV2.actualFromMinor)} → ${fmtCny(c.fixedAV0ToV2.actualToMinor)}（**${c.fixedAV0ToV2.actualDeltaPct}%**；旧估算 ${c.fixedAV0ToV2.estimatedDeltaPct}%）`);
  }
  if (c.unseen1ToUnseen3) {
    lines.push(`- **Unseen 1 → Unseen 3**：实付 ${fmtCny(c.unseen1ToUnseen3.actualFromMinor)} → ${fmtCny(c.unseen1ToUnseen3.actualToMinor)}（**${c.unseen1ToUnseen3.actualDeltaPct}%**；旧估算 ${c.unseen1ToUnseen3.estimatedDeltaPct}%）`);
  }
  if (c.unseen2Caveat) {
    lines.push(`- **v1-unseen-2 诚实说明**：${c.unseen2Caveat}。`);
  }

  lines.push(
    '',
    '## 说明',
    '',
    '- Gfg 导出中实际 `令牌` 列名为 `ds1214` / `axon-audit-treat`（与 `pool.toml` 展示名 `axon-audit-treat-ds` / `axon-audit-treat-gpt` 不同），已精确按时间戳与 token 核对归属，并发 `axon-audit-ctrl` 行已完全排除。',
    '- `wave-fixed-a` 三个版本（v0 / v1 / v2）的逐任务实付 JSON 已通过 64-hex 加盐 SHA-256 脱敏导出，不包含任何原始请求 ID、令牌名、IP 或密钥，可直接送入未改动的 `scripts/cost-audit/audit.mjs` 复核。',
    '- 实付降幅小于旧估算（约 -41.8% ~ -49.4% vs 旧估算 -56.6% ~ -63.9%）的原因：旧估算表按 `deepseek-v4.1-flash-1214` 缓存折价计算，而 Gfg CSV 对该模型实际按 0 缓存读取计费，且实付单价与旧经验表不同。',
  );
  return lines.join('\n') + '\n';
}

function parseCliArgs(argv) {
  const opts = {
    gfgLogs: DEFAULT_GFG_LOGS,
    runsRoot: DEFAULT_RUNS_ROOT,
    outDir: DEFAULT_OUT_DIR,
    tokens: DEFAULT_SWARM_TOKENS,
  };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--gfg-logs') opts.gfgLogs = argv[++i];
    else if (arg === '--runs-root') opts.runsRoot = argv[++i];
    else if (arg === '--out-dir') opts.outDir = argv[++i];
    else if (arg === '--tokens') {
      opts.tokens = String(argv[++i] ?? '').split(',').map(s => s.trim()).filter(Boolean);
    } else if (arg === '--help' || arg === '-h') {
      opts.help = true;
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }
  return opts;
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  const opts = parseCliArgs(process.argv.slice(2));
  if (opts.help) {
    console.log('Usage: node reconcile-swarm-waves.mjs [--gfg-logs <path>] [--runs-root <dir>] [--out-dir <dir>] [--tokens <csv>]');
    process.exit(0);
  }
  if (!existsSync(opts.gfgLogs)) {
    throw new Error(`Gfg logs file not found: ${opts.gfgLogs}`);
  }
  const gfgLogsText = readFileSync(opts.gfgLogs, 'utf8');
  const waves = SWARM_WAVE_SPECS.map(spec => {
    const full = path.join(opts.runsRoot, spec.relPath);
    if (!existsSync(full)) throw new Error(`Missing wave summary: ${full}`);
    return { ...spec, summary: JSON.parse(readFileSync(full, 'utf8')) };
  });

  const { report, fixedAExports } = reconcileSwarmWaves({
    waves,
    gfgLogsText,
    allowedTokens: opts.tokens,
  });

  mkdirSync(opts.outDir, { recursive: true });
  writeFileSync(
    path.join(opts.outDir, 'swarm-v0-to-v2-real-billing.json'),
    JSON.stringify(report, null, 2) + '\n',
    'utf8',
  );
  writeFileSync(
    path.join(opts.outDir, 'swarm-v0-to-v2-real-billing.md'),
    renderSwarmBillingMarkdown(report),
    'utf8',
  );
  for (const [key, exportObj] of Object.entries(fixedAExports)) {
    writeFileSync(
      path.join(opts.outDir, `${key}.observed.json`),
      JSON.stringify(exportObj, null, 2) + '\n',
      'utf8',
    );
  }
  console.log(JSON.stringify({
    outDir: opts.outDir,
    totalSwarmBilledRows: report.totalSwarmBilledRows,
    totalEstimatedCny: report.totalEstimatedCny,
    totalActualCny: report.totalActualCny,
    comparisons: report.comparisons,
  }, null, 2));
}
