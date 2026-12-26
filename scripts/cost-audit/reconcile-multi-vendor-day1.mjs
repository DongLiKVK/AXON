#!/usr/bin/env node
/**
 * Offline multi-vendor billing reconciliation for Day 1 commercial audit runs:
 *   - Track 1 (cross-vendor CNY): Gfg CSV (control + escalations) + DeepSeek Official CSV (1h bucket)
 *   - Track 2 (Google Cloud Billing JPY): 48h PST SKU aggregate -> honest non-confirmed estimate
 *
 * Pure Node.js ESM, zero external dependencies, zero network calls.
 * Never modifies scripts/cost-audit/audit.mjs or persists PII/keys/raw IDs.
 */
import { createHash, randomBytes } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { parseGfgLogs } from './import-gfg-logs.mjs';

const DEFAULT_DS_WINDOW_START = '2026-12-26T11:00:00+09:00';
const DEFAULT_GFG_TRACK1_START = '2026-12-26T02:31:50Z';
const DEFAULT_GFG_TRACK1_END = '2026-12-26T02:59:21Z';

function aliasId(salt, scope, raw) {
  return createHash('sha256')
    .update(`${salt}\0${scope}\0${String(raw)}`, 'utf8')
    .digest('hex');
}

function parseSimpleCsv(text) {
  const clean = String(text ?? '').replace(/^\uFEFF/, '');
  const lines = clean.split(/\r?\n/).filter(l => l.trim().length > 0);
  if (lines.length === 0) return [];
  const parseLine = line => {
    const out = [];
    let field = '';
    let inQuotes = false;
    for (let i = 0; i < line.length; i++) {
      const ch = line[i];
      if (inQuotes) {
        if (ch === '"' && line[i + 1] === '"') {
          field += '"';
          i++;
        } else if (ch === '"') {
          inQuotes = false;
        } else {
          field += ch;
        }
      } else if (ch === '"') {
        inQuotes = true;
      } else if (ch === ',') {
        out.push(field);
        field = '';
      } else {
        field += ch;
      }
    }
    out.push(field);
    return out;
  };
  const headers = parseLine(lines[0]).map(h => h.trim());
  const rows = [];
  for (let i = 1; i < lines.length; i++) {
    const cells = parseLine(lines[i]);
    const obj = {};
    for (let c = 0; c < headers.length; c++) {
      obj[headers[c]] = (cells[c] ?? '').trim();
    }
    rows.push(obj);
  }
  return rows;
}

function buildTasksFromManifest(manifest, rawSide, sideKey) {
  const byId = new Map((rawSide.tasks ?? []).map(t => [t.taskId, t]));
  return manifest.tasks.map(mt => {
    const sideMeta = mt[sideKey];
    const rt = byId.get(mt.taskId);
    return {
      taskId: mt.taskId,
      summary: mt.summary,
      inputDigest: mt.inputDigest,
      baseline: mt.baseline,
      version: mt.version,
      window: mt.window,
      budget: mt.budget,
      budgetUnit: mt.budgetUnit,
      standard: mt.verifier,
      verifier: mt.verifier,
      timeoutMs: mt.timeoutMs,
      maxRetries: mt.maxRetries,
      split: mt.split,
      orderRank: mt.orderRank,
      runOrder: sideMeta.runOrder,
      cacheIsolationId: sideMeta.cacheIsolationId,
      workdirIsolationId: sideMeta.workdirIsolationId,
      ...(rt?.endToEndLatencyMs != null ? { endToEndLatencyMs: rt.endToEndLatencyMs } : {}),
    };
  });
}

function matchGfgReceipts(receipts, logs, skewMs = 90_000) {
  const used = new Set();
  const matched = new Map();
  for (let i = 0; i < receipts.length; i++) {
    const r = receipts[i];
    const rTs = Date.parse(r.endedAtUtc ?? r.startedAtUtc ?? '');
    const candidates = logs
      .map((g, idx) => ({ g, idx, diff: Math.abs((g.timestampMs ?? 0) - rTs) }))
      .filter(({ g, idx, diff }) =>
        !used.has(idx)
        && g.model === r.model
        && diff <= skewMs
        && (r.promptTokens == null || g.promptTokens === r.promptTokens)
        && (r.completionTokens == null || g.completionTokens === r.completionTokens),
      )
      .sort((a, b) => a.diff - b.diff);
    if (candidates.length === 0) {
      throw new Error(`Unmatched Gfg receipt: ${r.taskId}#${r.attempt} (${r.model})`);
    }
    used.add(candidates[0].idx);
    matched.set(i, candidates[0].g);
  }
  if (used.size !== logs.length) {
    throw new Error(`Unmatched Gfg logs in Track 1 window: matched ${used.size} of ${logs.length}`);
  }
  return matched;
}

/**
 * Reconciles Track 1 (cross-vendor CNY) with exact parity verification against
 * DeepSeek Official 1h invoice CSV + Gfg CSV.
 */
export function reconcileTrack1CrossVendor({
  manifest,
  rawRun,
  smokeRawRun,
  gfgCsvText,
  deepseekCostCsvText,
  deepseekAmountCsvText,
  dsWindowStartIso = DEFAULT_DS_WINDOW_START,
  gfgWindowStartIso = DEFAULT_GFG_TRACK1_START,
  gfgWindowEndIso = DEFAULT_GFG_TRACK1_END,
  salt = randomBytes(32).toString('hex'),
}) {
  const gfgStartMs = Date.parse(gfgWindowStartIso);
  const gfgEndMs = Date.parse(gfgWindowEndIso);
  const allGfg = parseGfgLogs(gfgCsvText, { defaultCurrency: 'CNY' });
  const ctrlGfgLogs = allGfg.filter(
    r => r.tokenName === 'axon-audit-ctrl' && r.timestampMs >= gfgStartMs && r.timestampMs <= gfgEndMs,
  );
  const treatGfgLogs = allGfg.filter(
    r => (r.tokenName === 'axon-audit-treat' || r.tokenName === 'ds1214')
      && r.timestampMs >= gfgStartMs && r.timestampMs <= gfgEndMs,
  );

  const dsCostRows = parseSimpleCsv(deepseekCostCsvText).filter(
    r => r.start_time_iso === dsWindowStartIso && r.model === 'deepseek-flash',
  );
  if (dsCostRows.length !== 1) {
    throw new Error(`Expected 1 DeepSeek cost row for ${dsWindowStartIso}, found ${dsCostRows.length}`);
  }
  const invoiceTotalCny = Number(dsCostRows[0].cost);
  if (!Number.isFinite(invoiceTotalCny) || invoiceTotalCny <= 0) {
    throw new Error(`Invalid DeepSeek cost value: ${dsCostRows[0].cost}`);
  }

  const dsAmountRows = parseSimpleCsv(deepseekAmountCsvText).filter(
    r => r.start_time_iso === dsWindowStartIso && r.model === 'deepseek-flash',
  );
  const byType = new Map();
  for (const row of dsAmountRows) {
    byType.set(row.type, {
      amount: Number(row.amount),
      price: row.price === '' ? null : Number(row.price),
    });
  }
  const invRequests = byType.get('request_count')?.amount ?? 0;
  const invHit = byType.get('input_cache_hit_tokens')?.amount ?? 0;
  const invMiss = byType.get('input_cache_miss_tokens')?.amount ?? 0;
  const invOut = byType.get('output_tokens')?.amount ?? 0;
  const hitPrice = byType.get('input_cache_hit_tokens')?.price ?? 0;
  const missPrice = byType.get('input_cache_miss_tokens')?.price ?? 0;
  const outPrice = byType.get('output_tokens')?.price ?? 0;

  const computedInvoiceTotal = invHit * hitPrice + invMiss * missPrice + invOut * outPrice;
  if (Math.abs(computedInvoiceTotal - invoiceTotalCny) > 1e-8) {
    throw new Error(
      `DeepSeek CSV internal cost mismatch: computed=${computedInvoiceTotal} vs invoice=${invoiceTotalCny}`,
    );
  }

  const dsReceiptsMain = rawRun.treatment.receipts.filter(r => r.slotId === 'deepseek-official');
  const dsReceiptsSmoke = (smokeRawRun?.treatment?.receipts ?? []).filter(r => r.slotId === 'deepseek-official');
  const dsAll = [...dsReceiptsMain, ...dsReceiptsSmoke];

  const sumHit = dsAll.reduce((s, r) => s + (r.cachedTokens ?? 0), 0);
  const sumMiss = dsAll.reduce((s, r) => s + Math.max(0, (r.promptTokens ?? 0) - (r.cachedTokens ?? 0)), 0);
  const sumOut = dsAll.reduce((s, r) => s + (r.completionTokens ?? 0), 0);

  if (
    dsAll.length !== invRequests
    || sumHit !== invHit
    || sumMiss !== invMiss
    || sumOut !== invOut
  ) {
    throw new Error(
      `DeepSeek parity mismatch: invoice(n=${invRequests},hit=${invHit},miss=${invMiss},out=${invOut}) vs receipts(n=${dsAll.length},hit=${sumHit},miss=${sumMiss},out=${sumOut})`,
    );
  }

  const exactCostMicro = r => {
    const hit = r.cachedTokens ?? 0;
    const miss = Math.max(0, (r.promptTokens ?? 0) - hit);
    const out = r.completionTokens ?? 0;
    return (hit * hitPrice + miss * missPrice + out * outPrice) * 1_000_000;
  };
  const dsMainExactMicro = dsReceiptsMain.reduce((s, r) => s + exactCostMicro(r), 0);
  const dsSmokeExactMicro = dsReceiptsSmoke.reduce((s, r) => s + exactCostMicro(r), 0);
  const dsMainTargetMicro = Math.round(dsMainExactMicro);

  // Largest-remainder rounding so per-request integer micro-CNY sums exactly to dsMainTargetMicro.
  const rounded = dsReceiptsMain.map(r => {
    const exact = exactCostMicro(r);
    const floored = Math.floor(exact);
    return { req: r, floored, frac: exact - floored, minor: floored };
  });
  let remainder = dsMainTargetMicro - rounded.reduce((s, x) => s + x.minor, 0);
  const byFrac = [...rounded].sort((a, b) => b.frac - a.frac);
  for (let i = 0; i < byFrac.length && remainder > 0; i++) {
    byFrac[i].minor += 1;
    remainder -= 1;
  }
  const dsMinorByReq = new Map(rounded.map(x => [x.req.requestId, x.minor]));

  // Match Gfg rows for control (12) and treatment escalation (2).
  const ctrlGfgMatch = matchGfgReceipts(rawRun.control.receipts, ctrlGfgLogs);
  const treatGfgReceipts = rawRun.treatment.receipts.filter(r => r.slotId !== 'deepseek-official');
  const treatGfgMatch = matchGfgReceipts(treatGfgReceipts, treatGfgLogs);
  const treatGfgByReq = new Map();
  treatGfgReceipts.forEach((r, idx) => treatGfgByReq.set(r.requestId, treatGfgMatch.get(idx)));

  const buildSide = (sideKey, gfgMatchMap, isTreatment) => {
    const rawSide = rawRun[sideKey];
    const tasks = buildTasksFromManifest(manifest, rawSide, sideKey);
    const receipts = [];
    const bills = [];
    const verdicts = rawSide.verdicts.map(v => ({
      verdictId: aliasId(salt, `${sideKey}:ver`, v.verdictId),
      attemptId: aliasId(salt, `${sideKey}:att`, v.attemptId),
      taskId: v.taskId,
      attempt: v.attempt,
      qualified: Boolean(v.qualified),
      round: 'day1',
      humanReworkMinutes: v.qualified ? 0 : null,
      ...(v.qualified ? {} : { humanReworkUnknownReason: 'pending_manual_review' }),
    }));

    rawSide.receipts.forEach((r, idx) => {
      const reqAlias = aliasId(salt, `${sideKey}:req`, r.requestId);
      const attAlias = aliasId(salt, `${sideKey}:att`, r.attemptId);
      let minor;
      let entryScope;
      let reason;
      if (!isTreatment) {
        const g = gfgMatchMap.get(idx);
        minor = g.minor;
        entryScope = `gfg:${g.rawId ?? g.rowIndex}`;
        reason = 'gfg-invoice-csv';
      } else if (r.slotId === 'deepseek-official') {
        minor = dsMinorByReq.get(r.requestId);
        entryScope = `ds-official:${r.requestId}`;
        reason = 'deepseek-official-invoice-1h-exact-parity';
      } else {
        const g = treatGfgByReq.get(r.requestId);
        minor = g.minor;
        entryScope = `gfg:${g.rawId ?? g.rowIndex}`;
        reason = 'gfg-invoice-csv';
      }

      receipts.push({
        requestId: reqAlias,
        attemptId: attAlias,
        taskId: r.taskId,
        attempt: r.attempt,
        role: 'worker',
        status: r.status,
        round: 'day1',
        ...(r.latencyMs != null ? { latencyMs: r.latencyMs } : {}),
        ...(r.promptTokens != null ? { promptTokens: r.promptTokens } : {}),
        ...(r.completionTokens != null ? { completionTokens: r.completionTokens } : {}),
        ...(r.cachedTokens != null ? { cachedTokens: r.cachedTokens } : {}),
        expected: { currency: 'CNY', minor },
        usage: { kind: 'none', reason },
      });

      bills.push({
        entryId: aliasId(salt, `${sideKey}:entry`, entryScope),
        requestId: reqAlias,
        source: 'invoice',
        confirmed: true,
        kind: 'charge',
        currency: 'CNY',
        minor,
        billingRound: 'day1',
      });
    });

    return { strategy: manifest[sideKey === 'control' ? 'controlStrategy' : 'treatmentStrategy'], origin: 'observed', tasks, receipts, verdicts, bills };
  };

  const control = buildSide('control', ctrlGfgMatch, false);
  const treatment = buildSide('treatment', null, true);

  const ctrlMinor = control.bills.reduce((s, b) => s + b.minor, 0);
  const treatGfgMinor = treatGfgLogs.reduce((s, g) => s + g.minor, 0);
  const treatMinor = treatment.bills.reduce((s, b) => s + b.minor, 0);

  return {
    control,
    treatment,
    summary: {
      parityExact: true,
      deepseekInvoiceBucketUtc: '2026-12-26T02:00:00Z..2026-12-26T03:00:00Z',
      deepseekInvoiceTotalCny: invoiceTotalCny,
      deepseekSmokeMicro: Number(dsSmokeExactMicro.toFixed(2)),
      deepseekMainExactMicro: Number(dsMainExactMicro.toFixed(2)),
      deepseekMainBilledMicro: dsMainTargetMicro,
      deepseekRoundingResidualMicro: Number((dsMainExactMicro - dsMainTargetMicro).toFixed(2)),
      controlGfgMinor: ctrlMinor,
      treatmentGfgEscalationMinor: treatGfgMinor,
      treatmentTotalMinor: treatMinor,
      deltaPct: Math.round(((treatMinor - ctrlMinor) * 10000) / ctrlMinor) / 100,
    },
  };
}

/**
 * Parses Google Cloud Billing SKU CSV (handles mojibake currency/header bytes safely
 * by extracting ASCII SKU name, SKU ID, and JP¥ integer amounts).
 */
export function parseGoogleBillingSkuCsv(buffer) {
  const text = Buffer.isBuffer(buffer) ? buffer.toString('latin1') : String(buffer);
  const lines = text.split(/\r?\n/).filter(l => l.trim().length > 0);
  const rows = [];
  for (let i = 1; i < lines.length; i++) {
    const line = lines[i];
    // Extract first 3 comma-separated fields safely (SKU names contain no commas).
    const parts = line.match(/^([^,]*),([^,]*),([^,]*),(.*)$/);
    if (!parts) continue;
    const sku = parts[1].trim();
    const skuId = parts[2].trim();
    const service = parts[3].trim();
    if (!skuId) continue;
    const amounts = [...parts[4].matchAll(/JP[^\d-]*([\d,]+)/g)].map(m =>
      Number.parseInt(m[1].replace(/,/g, ''), 10),
    );
    const grossJpy = amounts.length > 0 ? amounts[0] : 0;
    const subtotalJpy = amounts.length > 0 ? amounts[amounts.length - 1] : grossJpy;
    rows.push({ sku, skuId, service, grossJpy, subtotalJpy });
  }
  return rows;
}

/**
 * Reconciles Track 2 (Google Official Direct) honestly as non-confirmed SKU aggregate estimates
 * so audit.mjs blocks any finalized savings claim while documenting exact GCP CSV numbers.
 */
export function reconcileTrack2GoogleSkuAggregate({
  manifest,
  rawRun,
  gcpCsvBuffer,
  poolTotalsByModel,
  salt = randomBytes(32).toString('hex'),
}) {
  const skuRows = parseGoogleBillingSkuCsv(gcpCsvBuffer);
  const findSkuJpy = pattern =>
    skuRows.filter(r => pattern.test(r.sku)).reduce((s, r) => s + r.subtotalJpy, 0);

  const neonCachedJpy = findSkuJpy(/cached input.*gemini 4 neon/i);
  const neonInJpy = skuRows
    .filter(r => /input.*gemini 4 neon/i.test(r.sku) && !/cached/i.test(r.sku))
    .reduce((s, r) => s + r.subtotalJpy, 0);
  const neonOutJpy = findSkuJpy(/output.*gemini 4 neon/i);
  const heliumInJpy = skuRows
    .filter(r => /input.*gemini helium/i.test(r.sku) && !/cached/i.test(r.sku))
    .reduce((s, r) => s + r.subtotalJpy, 0);
  const heliumOutJpy = findSkuJpy(/output.*gemini helium/i);
  const totalGcpJpy = skuRows.reduce((s, r) => s + r.subtotalJpy, 0);

  const neonPool = poolTotalsByModel['gemini-4-neon'];
  const heliumPool = poolTotalsByModel['gemini-4-helium'];
  if (!neonPool || !heliumPool) {
    throw new Error('poolTotalsByModel must include gemini-4-neon and gemini-4-helium');
  }

  const rates = {
    'gemini-4-neon': {
      uncachedInJpyPer1M: (neonInJpy / neonPool.uncachedPromptTokens) * 1_000_000,
      cachedInJpyPer1M: neonPool.cachedTokens > 0 ? (neonCachedJpy / neonPool.cachedTokens) * 1_000_000 : 0,
      outJpyPer1M: (neonOutJpy / neonPool.completionTokens) * 1_000_000,
    },
    'gemini-4-helium': {
      uncachedInJpyPer1M: (heliumInJpy / heliumPool.uncachedPromptTokens) * 1_000_000,
      cachedInJpyPer1M: 0,
      outJpyPer1M: (heliumOutJpy / heliumPool.completionTokens) * 1_000_000,
    },
  };

  const estMicroJpy = r => {
    const rate = rates[r.model];
    const cached = r.cachedTokens ?? 0;
    const uncached = Math.max(0, (r.promptTokens ?? 0) - cached);
    const out = r.completionTokens ?? 0;
    const jpy = (uncached * rate.uncachedInJpyPer1M + cached * rate.cachedInJpyPer1M + out * rate.outJpyPer1M) / 1_000_000;
    return Math.round(jpy * 1_000_000);
  };

  const buildSide = sideKey => {
    const rawSide = rawRun[sideKey];
    const tasks = buildTasksFromManifest(manifest, rawSide, sideKey);
    const receipts = [];
    const bills = [];
    const verdicts = rawSide.verdicts.map(v => ({
      verdictId: aliasId(salt, `t2:${sideKey}:ver`, v.verdictId),
      attemptId: aliasId(salt, `t2:${sideKey}:att`, v.attemptId),
      taskId: v.taskId,
      attempt: v.attempt,
      qualified: Boolean(v.qualified),
      round: 'day1',
      humanReworkMinutes: v.qualified ? 0 : null,
      ...(v.qualified ? {} : { humanReworkUnknownReason: 'pending_manual_review' }),
    }));

    for (const r of rawSide.receipts) {
      const reqAlias = aliasId(salt, `t2:${sideKey}:req`, r.requestId);
      const attAlias = aliasId(salt, `t2:${sideKey}:att`, r.attemptId);
      const minor = estMicroJpy(r);
      receipts.push({
        requestId: reqAlias,
        attemptId: attAlias,
        taskId: r.taskId,
        attempt: r.attempt,
        role: 'worker',
        status: r.status,
        round: 'day1',
        ...(r.latencyMs != null ? { latencyMs: r.latencyMs } : {}),
        ...(r.promptTokens != null ? { promptTokens: r.promptTokens } : {}),
        ...(r.completionTokens != null ? { completionTokens: r.completionTokens } : {}),
        ...(r.cachedTokens != null ? { cachedTokens: r.cachedTokens } : {}),
        usage: { kind: 'estimate', unit: 'JPY_micro', amount: minor },
      });
      bills.push({
        entryId: aliasId(salt, `t2:${sideKey}:entry`, r.requestId),
        requestId: reqAlias,
        source: 'sku_aggregate_estimate',
        confirmed: false,
        kind: 'charge',
        currency: 'JPY',
        minor,
        billingRound: 'day1',
      });
    }

    return {
      strategy: manifest[sideKey === 'control' ? 'controlStrategy' : 'treatmentStrategy'],
      origin: 'observed',
      tasks,
      receipts,
      verdicts,
      bills,
    };
  };

  const control = buildSide('control');
  const treatment = buildSide('treatment');
  const ctrlJpy = control.bills.reduce((s, b) => s + b.minor, 0) / 1_000_000;
  const treatJpy = treatment.bills.reduce((s, b) => s + b.minor, 0) / 1_000_000;

  return {
    control,
    treatment,
    summary: {
      gcpCsvTotalJpy: totalGcpJpy,
      skuTotalsJpy: {
        neonUncachedInput: neonInJpy,
        neonCachedInput: neonCachedJpy,
        neonOutput: neonOutJpy,
        neonTotal: neonInJpy + neonCachedJpy + neonOutJpy,
        heliumInput: heliumInJpy,
        heliumOutput: heliumOutJpy,
        heliumTotal: heliumInJpy + heliumOutJpy,
      },
      empiricalRatesJpyPer1M: {
        'gemini-4-neon': {
          uncachedIn: Number(rates['gemini-4-neon'].uncachedInJpyPer1M.toFixed(2)),
          cachedIn: Number(rates['gemini-4-neon'].cachedInJpyPer1M.toFixed(2)),
          out: Number(rates['gemini-4-neon'].outJpyPer1M.toFixed(2)),
        },
        'gemini-4-helium': {
          uncachedIn: Number(rates['gemini-4-helium'].uncachedInJpyPer1M.toFixed(2)),
          out: Number(rates['gemini-4-helium'].outJpyPer1M.toFixed(2)),
        },
      },
      priceDeltaPct: {
        uncachedIn: Math.round(((rates['gemini-4-helium'].uncachedInJpyPer1M - rates['gemini-4-neon'].uncachedInJpyPer1M) * 10000) / rates['gemini-4-neon'].uncachedInJpyPer1M) / 100,
        out: Math.round(((rates['gemini-4-helium'].outJpyPer1M - rates['gemini-4-neon'].outJpyPer1M) * 10000) / rates['gemini-4-neon'].outJpyPer1M) / 100,
      },
      apportionedTrack2Jpy: {
        control: Number(ctrlJpy.toFixed(2)),
        treatment: Number(treatJpy.toFixed(2)),
        deltaPct: Math.round(((treatJpy - ctrlJpy) * 10000) / ctrlJpy) / 100,
      },
      poolWindowCalls: {
        'gemini-4-neon': neonPool.calls,
        'gemini-4-helium': heliumPool.calls,
      },
    },
  };
}

function parseArgs(argv) {
  const opts = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a.startsWith('--')) opts[a.slice(2)] = argv[++i];
  }
  return opts;
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  const opts = parseArgs(process.argv.slice(2));
  const day1Dir = opts['day1-dir'];
  const t1Dir = path.join(day1Dir, 'track1-cross-vendor-cny');
  const s1Dir = path.join(day1Dir, 'smoke-track1');
  const t2Dir = path.join(day1Dir, 'track2-gemini-usd');

  const t1 = reconcileTrack1CrossVendor({
    manifest: JSON.parse(readFileSync(path.join(t1Dir, 'manifest.json'), 'utf8')),
    rawRun: JSON.parse(readFileSync(path.join(t1Dir, 'raw-run.json'), 'utf8')),
    smokeRawRun: JSON.parse(readFileSync(path.join(s1Dir, 'raw-run.json'), 'utf8')),
    gfgCsvText: readFileSync(opts['gfg-csv'], 'utf8'),
    deepseekCostCsvText: readFileSync(opts['deepseek-cost-csv'], 'utf8'),
    deepseekAmountCsvText: readFileSync(opts['deepseek-amount-csv'], 'utf8'),
  });
  mkdirSync(t1Dir, { recursive: true });
  writeFileSync(path.join(t1Dir, 'control.observed.json'), JSON.stringify(t1.control, null, 2) + '\n', 'utf8');
  writeFileSync(path.join(t1Dir, 'treatment.observed.json'), JSON.stringify(t1.treatment, null, 2) + '\n', 'utf8');
  writeFileSync(path.join(t1Dir, 'reconcile-summary.json'), JSON.stringify(t1.summary, null, 2) + '\n', 'utf8');

  const poolSummary = JSON.parse(readFileSync(opts['pool-db-summary'], 'utf8'));
  const t2 = reconcileTrack2GoogleSkuAggregate({
    manifest: JSON.parse(readFileSync(path.join(t2Dir, 'manifest.json'), 'utf8')),
    rawRun: JSON.parse(readFileSync(path.join(t2Dir, 'raw-run.json'), 'utf8')),
    gcpCsvBuffer: readFileSync(opts['gcp-csv']),
    poolTotalsByModel: poolSummary.models,
  });
  mkdirSync(t2Dir, { recursive: true });
  writeFileSync(path.join(t2Dir, 'control.observed.sku-aggregate.json'), JSON.stringify(t2.control, null, 2) + '\n', 'utf8');
  writeFileSync(path.join(t2Dir, 'treatment.observed.sku-aggregate.json'), JSON.stringify(t2.treatment, null, 2) + '\n', 'utf8');
  writeFileSync(path.join(t2Dir, 'reconcile-summary.json'), JSON.stringify(t2.summary, null, 2) + '\n', 'utf8');

  console.log(JSON.stringify({ track1: t1.summary, track2: t2.summary }, null, 2));
}
