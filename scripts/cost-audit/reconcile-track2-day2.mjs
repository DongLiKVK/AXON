#!/usr/bin/env node
/**
 * Offline zero-contamination reconciler for Day 2 Google Official Direct Track 2
 * single-day billing CSV (2026-12-26 PST).
 *
 * Pure Node.js ESM, zero external dependencies, zero network calls.
 * Strict settlement gate: Live/unsettled rows (`~JP¥` or `settledJpy == 0`) are NEVER
 * marked `source: "invoice", confirmed: true`. Only fully settled SKU rows pass.
 * Never modifies scripts/cost-audit/audit.mjs or persists PII/account IDs/keys/raw IDs.
 */
import { execFileSync } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { audit, formatMarkdownReport } from './audit.mjs';

function aliasId(salt, scope, raw) {
  return createHash('sha256')
    .update(`${salt}\0${scope}\0${String(raw)}`, 'utf8')
    .digest('hex');
}

function parseCsvCells(text) {
  const out = [];
  let field = '';
  let inQuotes = false;
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (inQuotes) {
      if (ch === '"' && text[i + 1] === '"') {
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
      out.push(field.trim());
      field = '';
    } else {
      field += ch;
    }
  }
  out.push(field.trim());
  return out;
}

function parseJpyCell(rawCell) {
  const cell = String(rawCell ?? '').trim();
  const hasTilde = cell.startsWith('~');
  const m = cell.match(/JP[^\d-]*(-?[\d,]+)/i);
  const amount = m ? Number.parseInt(m[1].replace(/,/g, ''), 10) : 0;
  return {
    amount: Number.isFinite(amount) ? amount : 0,
    hasTilde,
  };
}

/**
 * Parses Google Cloud Billing SKU CSV (Live costs or settled single-day export).
 * Safely handles mojibake headers/currency symbols via latin1 decoding and full
 * quote-aware parsing for comma-formatted JPY columns.
 */
export function parseGoogleLiveCostsCsv(buffer) {
  const text = Buffer.isBuffer(buffer) ? buffer.toString('latin1') : String(buffer);
  const lines = text.split(/\r?\n/).filter(l => l.trim().length > 0);
  const rows = [];
  for (let i = 1; i < lines.length; i++) {
    const line = lines[i];
    const parts = line.match(/^([^,]*),([^,]*),([^,]*),(.*)$/);
    if (!parts) continue;
    const sku = parts[1].trim();
    const skuId = parts[2].trim();
    const service = parts[3].trim();
    if (!skuId) continue;

    const rest = parseCsvCells(parts[4]);
    const settled = parseJpyCell(rest[0] ?? '');
    const unsettled = parseJpyCell(rest[1] ?? '');
    const subtotal = parseJpyCell(rest[2] ?? rest[0] ?? '');
    const isSettled = !settled.hasTilde
      && settled.amount > 0
      && unsettled.amount === 0
      && settled.amount === subtotal.amount;

    rows.push({
      sku,
      skuId,
      service,
      settledJpy: settled.amount,
      unsettledJpy: unsettled.amount,
      subtotalJpy: subtotal.amount,
      col4HasTilde: settled.hasTilde,
      col5HasTilde: unsettled.hasTilde,
      col6HasTilde: subtotal.hasTilde,
      isSettled,
    });
  }
  return rows;
}

function summarizeReceiptsByModel(receipts, expectedModel) {
  let calls = 0;
  let promptTokens = 0;
  let cachedTokens = 0;
  let uncachedPromptTokens = 0;
  let completionTokens = 0;
  for (const r of receipts) {
    if (r.model !== expectedModel) {
      throw new Error(`Unexpected receipt model ${r.model}; expected ${expectedModel}`);
    }
    const p = r.promptTokens ?? 0;
    const c = r.cachedTokens ?? 0;
    const out = r.completionTokens ?? 0;
    calls += 1;
    promptTokens += p;
    cachedTokens += c;
    uncachedPromptTokens += Math.max(0, p - c);
    completionTokens += out;
  }
  return { calls, promptTokens, cachedTokens, uncachedPromptTokens, completionTokens };
}

function assertPoolParity(model, receiptTotals, poolTotals) {
  if (!poolTotals) {
    throw new Error(`Missing poolWindowCounts entry for ${model}`);
  }
  const fields = ['calls', 'promptTokens', 'cachedTokens', 'completionTokens'];
  for (const f of fields) {
    const pv = Number(poolTotals[f] ?? 0);
    const rv = Number(receiptTotals[f] ?? 0);
    if (pv !== rv) {
      throw new Error(
        `Pool parity mismatch for ${model}.${f}: pool=${pv} vs rawRun=${rv}`,
      );
    }
  }
}

function allocateProportionalMicro(items, weightFn, totalJpy) {
  const targetMicro = Math.round(totalJpy * 1_000_000);
  const weights = items.map(it => Math.max(0, Number(weightFn(it)) || 0));
  const totalWeight = weights.reduce((s, w) => s + w, 0);
  if (targetMicro === 0) return items.map(() => 0);
  if (totalWeight <= 0) {
    throw new Error(`Cannot allocate ${totalJpy} JPY across zero-weight items`);
  }
  const rounded = weights.map((w, idx) => {
    const exact = (w / totalWeight) * targetMicro;
    const floored = Math.floor(exact);
    return { idx, floored, frac: exact - floored, minor: floored };
  });
  let remainder = targetMicro - rounded.reduce((s, x) => s + x.minor, 0);
  const byFrac = [...rounded].sort((a, b) => b.frac - a.frac || a.idx - b.idx);
  for (let i = 0; i < byFrac.length && remainder > 0; i++) {
    byFrac[i].minor += 1;
    remainder -= 1;
  }
  const out = new Array(items.length).fill(0);
  for (const x of rounded) out[x.idx] = x.minor;
  return out;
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

function classifyExpectedSku(row) {
  const s = row.sku.toLowerCase();
  if (/cached input/.test(s)) return 'cached_unexpected';
  if (/gemini 4 neon/.test(s) && /input token count/.test(s)) return 'neonIn';
  if (/gemini 4 neon/.test(s) && /output token count/.test(s)) return 'neonOut';
  if (/gemini helium/.test(s) && /input token count/.test(s)) return 'heliumIn';
  if (/gemini helium/.test(s) && /output token count/.test(s)) return 'heliumOut';
  return 'unexpected';
}

/**
 * Reconciles Day 2 Track 2 (Google Official Direct) zero-contamination single-day billing.
 */
export function reconcileTrack2CleanSingleDay({
  manifest,
  rawRun,
  gcpCsvBuffer,
  poolWindowCounts,
  salt = randomBytes(32).toString('hex'),
}) {
  if (!poolWindowCounts || typeof poolWindowCounts !== 'object') {
    throw new Error('poolWindowCounts is required');
  }
  const otherGeminiCalls = Number(poolWindowCounts.otherGeminiCalls ?? 0);
  if (otherGeminiCalls !== 0) {
    throw new Error(`Contaminated Google billing window: otherGeminiCalls=${otherGeminiCalls}`);
  }

  const neonTotals = summarizeReceiptsByModel(rawRun.control.receipts, 'gemini-4-neon');
  const heliumTotals = summarizeReceiptsByModel(rawRun.treatment.receipts, 'gemini-4-helium');
  const models = poolWindowCounts.models ?? {};
  assertPoolParity('gemini-4-neon', neonTotals, models['gemini-4-neon']);
  assertPoolParity('gemini-4-helium', heliumTotals, models['gemini-4-helium']);

  const skuRows = parseGoogleLiveCostsCsv(gcpCsvBuffer);
  if (skuRows.length === 0) {
    throw new Error('No SKU rows found in Google billing CSV');
  }
  const buckets = { neonIn: [], neonOut: [], heliumIn: [], heliumOut: [] };
  for (const row of skuRows) {
    const kind = classifyExpectedSku(row);
    if (kind === 'cached_unexpected') {
      if (neonTotals.cachedTokens === 0 && heliumTotals.cachedTokens === 0) {
        throw new Error(`Unexpected cached input SKU row when cachedTokens=0: ${row.sku}`);
      }
      throw new Error(`Cached input SKU row unsupported for clean zero-cache Day 2: ${row.sku}`);
    }
    if (kind === 'unexpected') {
      throw new Error(`Unexpected SKU row in zero-contamination Day 2 CSV: ${row.sku} (${row.skuId})`);
    }
    buckets[kind].push(row);
  }
  for (const key of ['neonIn', 'neonOut', 'heliumIn', 'heliumOut']) {
    if (buckets[key].length !== 1) {
      throw new Error(`Expected exactly 1 SKU row for ${key}, found ${buckets[key].length}`);
    }
  }

  const neonIn = buckets.neonIn[0];
  const neonOut = buckets.neonOut[0];
  const heliumIn = buckets.heliumIn[0];
  const heliumOut = buckets.heliumOut[0];

  const allSkusSettled = skuRows.every(r => r.isSettled);
  const controlTotalJpy = neonIn.subtotalJpy + neonOut.subtotalJpy;
  const treatmentTotalJpy = heliumIn.subtotalJpy + heliumOut.subtotalJpy;
  const deltaJpy = treatmentTotalJpy - controlTotalJpy;
  const deltaPct = controlTotalJpy > 0
    ? Math.round((deltaJpy * 10000) / controlTotalJpy) / 100
    : 0;

  const ctrlInMicro = allocateProportionalMicro(
    rawRun.control.receipts,
    r => Math.max(0, (r.promptTokens ?? 0) - (r.cachedTokens ?? 0)),
    neonIn.subtotalJpy,
  );
  const ctrlOutMicro = allocateProportionalMicro(
    rawRun.control.receipts,
    r => r.completionTokens ?? 0,
    neonOut.subtotalJpy,
  );
  const treatInMicro = allocateProportionalMicro(
    rawRun.treatment.receipts,
    r => Math.max(0, (r.promptTokens ?? 0) - (r.cachedTokens ?? 0)),
    heliumIn.subtotalJpy,
  );
  const treatOutMicro = allocateProportionalMicro(
    rawRun.treatment.receipts,
    r => r.completionTokens ?? 0,
    heliumOut.subtotalJpy,
  );

  const buildSide = (sideKey, inMicro, outMicro) => {
    const rawSide = rawRun[sideKey];
    const tasks = buildTasksFromManifest(manifest, rawSide, sideKey);
    const receipts = [];
    const bills = [];
    const verdicts = rawSide.verdicts.map(v => ({
      verdictId: aliasId(salt, `d2:${sideKey}:ver`, v.verdictId),
      attemptId: aliasId(salt, `d2:${sideKey}:att`, v.attemptId),
      taskId: v.taskId,
      attempt: v.attempt,
      qualified: Boolean(v.qualified),
      round: 'day2',
      humanReworkMinutes: v.qualified ? 0 : null,
      ...(v.qualified ? {} : { humanReworkUnknownReason: 'pending_manual_review' }),
    }));

    rawSide.receipts.forEach((r, idx) => {
      const reqAlias = aliasId(salt, `d2:${sideKey}:req`, r.requestId);
      const attAlias = aliasId(salt, `d2:${sideKey}:att`, r.attemptId);
      const minor = inMicro[idx] + outMicro[idx];

      if (allSkusSettled) {
        receipts.push({
          requestId: reqAlias,
          attemptId: attAlias,
          taskId: r.taskId,
          attempt: r.attempt,
          role: 'worker',
          status: r.status,
          round: 'day2',
          ...(r.latencyMs != null ? { latencyMs: r.latencyMs } : {}),
          ...(r.promptTokens != null ? { promptTokens: r.promptTokens } : {}),
          ...(r.completionTokens != null ? { completionTokens: r.completionTokens } : {}),
          ...(r.cachedTokens != null ? { cachedTokens: r.cachedTokens } : {}),
          expected: { currency: 'JPY', minor },
          usage: { kind: 'none', reason: 'gcp-single-day-zero-contamination-settled-sku' },
        });
        bills.push({
          entryId: aliasId(salt, `d2:${sideKey}:entry`, r.requestId),
          requestId: reqAlias,
          source: 'invoice',
          confirmed: true,
          kind: 'charge',
          currency: 'JPY',
          minor,
          billingRound: 'day2',
        });
      } else {
        receipts.push({
          requestId: reqAlias,
          attemptId: attAlias,
          taskId: r.taskId,
          attempt: r.attempt,
          role: 'worker',
          status: r.status,
          round: 'day2',
          ...(r.latencyMs != null ? { latencyMs: r.latencyMs } : {}),
          ...(r.promptTokens != null ? { promptTokens: r.promptTokens } : {}),
          ...(r.completionTokens != null ? { completionTokens: r.completionTokens } : {}),
          ...(r.cachedTokens != null ? { cachedTokens: r.cachedTokens } : {}),
          usage: { kind: 'estimate', unit: 'JPY_micro', amount: minor },
        });
        bills.push({
          entryId: aliasId(salt, `d2:${sideKey}:entry`, r.requestId),
          requestId: reqAlias,
          source: 'gcp_live_unsettled',
          confirmed: false,
          kind: 'charge',
          currency: 'JPY',
          minor,
          billingRound: 'day2',
        });
      }
    });

    return {
      strategy: manifest[sideKey === 'control' ? 'controlStrategy' : 'treatmentStrategy'],
      origin: 'observed',
      tasks,
      receipts,
      verdicts,
      bills,
    };
  };

  const control = buildSide('control', ctrlInMicro, ctrlOutMicro);
  const treatment = buildSide('treatment', treatInMicro, treatOutMicro);

  const empiricalRatesJpyPer1M = {
    'gemini-4-neon': {
      uncachedIn: Number(((neonIn.subtotalJpy / neonTotals.uncachedPromptTokens) * 1_000_000).toFixed(2)),
      out: Number(((neonOut.subtotalJpy / neonTotals.completionTokens) * 1_000_000).toFixed(2)),
    },
    'gemini-4-helium': {
      uncachedIn: Number(((heliumIn.subtotalJpy / heliumTotals.uncachedPromptTokens) * 1_000_000).toFixed(2)),
      out: Number(((heliumOut.subtotalJpy / heliumTotals.completionTokens) * 1_000_000).toFixed(2)),
    },
  };

  return {
    control,
    treatment,
    summary: {
      exactZeroContamination: true,
      allSkusSettled,
      billingStatus: allSkusSettled ? 'settled_invoice' : 'live_unsettled_pending',
      controlTotalJpy,
      treatmentTotalJpy,
      deltaJpy,
      deltaPct,
      controlMinorTotal: control.bills.reduce((s, b) => s + b.minor, 0),
      treatmentMinorTotal: treatment.bills.reduce((s, b) => s + b.minor, 0),
      skuBreakdown: {
        neonIn: { skuId: neonIn.skuId, settledJpy: neonIn.settledJpy, unsettledJpy: neonIn.unsettledJpy, subtotalJpy: neonIn.subtotalJpy, isSettled: neonIn.isSettled },
        neonOut: { skuId: neonOut.skuId, settledJpy: neonOut.settledJpy, unsettledJpy: neonOut.unsettledJpy, subtotalJpy: neonOut.subtotalJpy, isSettled: neonOut.isSettled },
        heliumIn: { skuId: heliumIn.skuId, settledJpy: heliumIn.settledJpy, unsettledJpy: heliumIn.unsettledJpy, subtotalJpy: heliumIn.subtotalJpy, isSettled: heliumIn.isSettled },
        heliumOut: { skuId: heliumOut.skuId, settledJpy: heliumOut.settledJpy, unsettledJpy: heliumOut.unsettledJpy, subtotalJpy: heliumOut.subtotalJpy, isSettled: heliumOut.isSettled },
      },
      poolTotals: {
        'gemini-4-neon': neonTotals,
        'gemini-4-helium': heliumTotals,
      },
      empiricalRatesJpyPer1M,
    },
  };
}

function queryPoolWindowReadonly(poolDbPath, windowStartUtc, windowEndUtc) {
  const pyCode = [
    'import json, sqlite3, sys',
    'from datetime import datetime',
    'db, start_iso, end_iso = sys.argv[1], sys.argv[2], sys.argv[3]',
    's_ms = int(datetime.fromisoformat(start_iso.replace("Z","+00:00")).timestamp()*1000)',
    'e_ms = int(datetime.fromisoformat(end_iso.replace("Z","+00:00")).timestamp()*1000)',
    'conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)',
    'cur = conn.cursor()',
    'rows = cur.execute("SELECT slot_id, model, COUNT(*), COALESCE(SUM(prompt_tokens),0), COALESCE(SUM(cached_prompt_tokens),0), COALESCE(SUM(completion_tokens),0) FROM dispatch_log WHERE created_at_ms >= ? AND created_at_ms < ? GROUP BY slot_id, model", (s_ms, e_ms)).fetchall()',
    'models = {}',
    'other = 0',
    'for slot_id, model, cnt, p, c, out in rows:',
    '    if model in ("gemini-4-neon", "gemini-4-helium"):',
    '        m = models.setdefault(model, {"calls":0,"promptTokens":0,"cachedTokens":0,"completionTokens":0})',
    '        m["calls"] += cnt; m["promptTokens"] += p; m["cachedTokens"] += c; m["completionTokens"] += out',
    '    elif "gemini" in str(model).lower() and not str(slot_id).startswith("cli:"):',
    '        other += cnt',
    'print(json.dumps({"windowStartUtc": start_iso, "windowEndUtc": end_iso, "otherGeminiCalls": other, "models": models}))',
  ].join('\n');
  const raw = execFileSync('python', ['-I', '-B', '-X', 'utf8', '-c', pyCode, poolDbPath, windowStartUtc, windowEndUtc], {
    encoding: 'utf8',
    timeout: 15_000,
  });
  return JSON.parse(raw.trim());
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
  const day2Dir = opts['day2-dir'];
  if (!day2Dir || !opts['gcp-csv']) {
    console.error('Usage: node scripts/cost-audit/reconcile-track2-day2.mjs --day2-dir <dir> --gcp-csv <csv> (--pool-window-json <json> | --pool-db <db> --window-start-utc <iso> --window-end-utc <iso>)');
    process.exit(1);
  }
  const manifest = JSON.parse(readFileSync(path.join(day2Dir, 'manifest.json'), 'utf8'));
  const rawRun = JSON.parse(readFileSync(path.join(day2Dir, 'raw-run.json'), 'utf8'));
  const gcpCsvBuffer = readFileSync(opts['gcp-csv']);
  const poolWindowCounts = opts['pool-window-json']
    ? JSON.parse(readFileSync(opts['pool-window-json'], 'utf8'))
    : queryPoolWindowReadonly(
      opts['pool-db'],
      opts['window-start-utc'] ?? '2026-12-26T08:00:00Z',
      opts['window-end-utc'] ?? '2026-12-27T08:00:00Z',
    );

  const res = reconcileTrack2CleanSingleDay({ manifest, rawRun, gcpCsvBuffer, poolWindowCounts });
  const suffix = res.summary.allSkusSettled ? 'settled' : 'live';
  mkdirSync(day2Dir, { recursive: true });
  writeFileSync(path.join(day2Dir, 'reconcile-summary.json'), JSON.stringify(res.summary, null, 2) + '\n', 'utf8');
  writeFileSync(path.join(day2Dir, `control.observed.${suffix}.json`), JSON.stringify(res.control, null, 2) + '\n', 'utf8');
  writeFileSync(path.join(day2Dir, `treatment.observed.${suffix}.json`), JSON.stringify(res.treatment, null, 2) + '\n', 'utf8');

  const report = audit(res.control, res.treatment, { manifest });
  writeFileSync(path.join(day2Dir, `audit-report.${suffix}.json`), JSON.stringify(report, null, 2) + '\n', 'utf8');
  writeFileSync(path.join(day2Dir, `audit-report.${suffix}.md`), formatMarkdownReport(report) + '\n', 'utf8');

  console.log(JSON.stringify({
    suffix,
    summary: res.summary,
    audit: {
      comparable: report.comparable,
      issues: report.issues,
      partialBillingBlocked: report.guardrails?.partialBillingBlocked ?? false,
      realBenefitStatus: report.conclusion?.realBenefitStatus,
      savingsClaimAllowed: report.conclusion?.savingsClaimAllowed,
    },
  }, null, 2));
}
