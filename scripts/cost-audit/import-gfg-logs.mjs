/**
 * Offline importer for Gfg (New-API / One-API) usage logs into paired
 * cost-audit group exports compatible with scripts/cost-audit/audit.mjs.
 *
 * Pure Node.js ESM, zero external dependencies, zero network.
 * Never persists salt, API keys, raw token names, URLs, or prompts in output.
 */
import { createHash, randomBytes } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';

const SUPPORTED_CURRENCIES = new Set(['CNY', 'USD']);
const MICRO_SCALE = 1_000_000n;
const MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);

function assertSupportedCurrency(currency, field = 'defaultCurrency') {
  if (typeof currency !== 'string' || !SUPPORTED_CURRENCIES.has(currency)) {
    throw new TypeError(`Invalid ${field}: expected 'CNY' or 'USD'`);
  }
  return currency;
}

function expandScientificDecimal(mantissaInt, mantissaFrac, exponent) {
  const digits = mantissaInt + mantissaFrac;
  const decimalPos = mantissaInt.length + exponent;
  if (decimalPos <= 0) {
    return { whole: '0', frac: '0'.repeat(-decimalPos) + digits };
  }
  if (decimalPos >= digits.length) {
    return { whole: digits + '0'.repeat(decimalPos - digits.length), frac: '' };
  }
  return {
    whole: digits.slice(0, decimalPos),
    frac: digits.slice(decimalPos),
  };
}

/**
 * Exact string/BigInt money parser returning micro-units (1 unit = 1_000_000 minor).
 * Rejects negative values, malformed inputs, unknown currencies, or >6 non-zero decimal digits.
 */
export function parseMoneyToMicroUnits(raw, defaultCurrency = 'CNY') {
  assertSupportedCurrency(defaultCurrency);

  let text;
  if (typeof raw === 'number') {
    if (!Number.isFinite(raw) || raw < 0) {
      throw new RangeError(`Invalid money number: ${raw}`);
    }
    text = String(raw);
  } else if (typeof raw === 'string') {
    text = raw.trim();
  } else {
    throw new TypeError('Money value must be a string or finite non-negative number');
  }

  if (!text) {
    throw new Error('Malformed money value: empty string');
  }

  let currency = null;
  let rest = text;

  const prefixMatch = rest.match(/^(?:(¥|￥)|(US\$|\$)|(CNY|RMB)(?=\s|$|\d)|(USD)(?=\s|$|\d))\s*/i);
  if (prefixMatch) {
    if (prefixMatch[1] || prefixMatch[3]) currency = 'CNY';
    else if (prefixMatch[2] || prefixMatch[4]) currency = 'USD';
    rest = rest.slice(prefixMatch[0].length).trim();
  }

  const suffixMatch = rest.match(/\s+(CNY|RMB|USD)$/i);
  if (suffixMatch) {
    const suffixCurrency = suffixMatch[1].toUpperCase() === 'USD' ? 'USD' : 'CNY';
    if (currency && currency !== suffixCurrency) {
      throw new Error(`Conflicting currency markers in money value: ${raw}`);
    }
    currency = suffixCurrency;
    rest = rest.slice(0, -suffixMatch[0].length).trim();
  }

  if (!currency) currency = defaultCurrency;
  if (!rest || rest.startsWith('-') || rest.startsWith('+')) {
    throw new Error(`Negative or malformed money value: ${raw}`);
  }

  let whole;
  let frac;

  const sciMatch = rest.match(/^(\d+)(?:\.(\d+))?[eE]([+-]?\d+)$/);
  if (sciMatch) {
    const exp = Number.parseInt(sciMatch[3], 10);
    if (!Number.isSafeInteger(exp) || exp < -30 || exp > 30) {
      throw new Error(`Out-of-range scientific notation in money value: ${raw}`);
    }
    ({ whole, frac } = expandScientificDecimal(sciMatch[1], sciMatch[2] ?? '', exp));
  } else {
    const normalized = /^\d{1,3}(?:,\d{3})+(?:\.\d+)?$/.test(rest)
      ? rest.replace(/,/g, '')
      : rest;
    const decMatch = normalized.match(/^(\d+)(?:\.(\d+))?$/);
    if (!decMatch) {
      throw new Error(`Malformed money value: ${raw}`);
    }
    whole = decMatch[1];
    frac = decMatch[2] ?? '';
  }

  if (frac.length > 6 && /[^0]/.test(frac.slice(6))) {
    throw new Error(`Money value exceeds 6 decimal places (micro-units): ${raw}`);
  }

  const frac6 = frac.slice(0, 6).padEnd(6, '0');
  const microBig = BigInt(whole) * MICRO_SCALE + BigInt(frac6);
  if (microBig > MAX_SAFE_BIGINT) {
    throw new RangeError(`Money value exceeds MAX_SAFE_INTEGER micro-units: ${raw}`);
  }

  return { currency, minor: Number(microBig) };
}

function parseDelimitedRows(text, delimiter) {
  const rows = [];
  let row = [];
  let field = '';
  let inQuotes = false;
  let atFieldStart = true;

  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (inQuotes) {
      if (ch === '"') {
        if (text[i + 1] === '"') {
          field += '"';
          i++;
        } else {
          inQuotes = false;
        }
      } else {
        field += ch;
      }
      continue;
    }

    if (atFieldStart && ch === '"') {
      inQuotes = true;
      atFieldStart = false;
    } else if (ch === delimiter) {
      row.push(field);
      field = '';
      atFieldStart = true;
    } else if (ch === '\r') {
      if (text[i + 1] === '\n') i++;
      row.push(field);
      rows.push(row);
      row = [];
      field = '';
      atFieldStart = true;
    } else if (ch === '\n') {
      row.push(field);
      rows.push(row);
      row = [];
      field = '';
      atFieldStart = true;
    } else {
      field += ch;
      atFieldStart = false;
    }
  }

  if (inQuotes) {
    throw new Error('Malformed delimited input: unterminated quoted field');
  }
  if (row.length > 0 || field.length > 0) {
    row.push(field);
    rows.push(row);
  }

  return rows.filter(r => r.some(cell => cell.trim() !== ''));
}

function detectFormat(text) {
  const trimmed = text.trimStart();
  if (trimmed.startsWith('[') || trimmed.startsWith('{')) return 'json';
  const firstLine = trimmed.split(/\r?\n/, 1)[0] ?? '';
  const tabCount = (firstLine.match(/\t/g) ?? []).length;
  const commaCount = (firstLine.match(/,/g) ?? []).length;
  if (tabCount > 0 && (commaCount === 0 || tabCount >= commaCount)) return 'tsv';
  return 'csv';
}

function parseNonNegInt(raw) {
  if (raw === null || raw === undefined || raw === '') return null;
  if (typeof raw === 'number') {
    return Number.isSafeInteger(raw) && raw >= 0 ? raw : null;
  }
  const s = String(raw).trim().replace(/,/g, '');
  if (!/^\d+$/.test(s)) return null;
  const n = Number(s);
  return Number.isSafeInteger(n) && n >= 0 ? n : null;
}

function parseTimestampMs(raw) {
  if (raw === null || raw === undefined || raw === '') return null;
  if (typeof raw === 'number') {
    if (!Number.isFinite(raw) || raw <= 0) return null;
    return raw < 1e11 ? Math.round(raw * 1000) : Math.round(raw);
  }
  const s = String(raw).trim();
  if (!s || s === '-') return null;
  if (/^\d+(?:\.\d+)?$/.test(s)) {
    const n = Number(s);
    if (!Number.isFinite(n) || n <= 0) return null;
    return n < 1e11 ? Math.round(n * 1000) : Math.round(n);
  }
  const normalized = s.replace(/^(\d{4})\/(\d{1,2})\/(\d{1,2})/, '$1-$2-$3');
  const parsed = Date.parse(normalized);
  return Number.isFinite(parsed) ? parsed : null;
}

function parseTokenCell(raw) {
  if (raw === null || raw === undefined) {
    return { promptTokens: null, completionTokens: null, cachedTokens: null };
  }
  const s = String(raw).trim();
  if (!s || s === '-' || s.toLowerCase() === 'n/a') {
    return { promptTokens: null, completionTokens: null, cachedTokens: null };
  }

  let promptTokens = null;
  let completionTokens = null;
  let cachedTokens = null;

  const slashMatch = s.match(/^([\d,]+)\s*\/\s*([\d,]+)(?:\s*\/\s*([\d,]+))?$/);
  if (slashMatch) {
    promptTokens = parseNonNegInt(slashMatch[1]);
    completionTokens = parseNonNegInt(slashMatch[2]);
    if (slashMatch[3] !== undefined) cachedTokens = parseNonNegInt(slashMatch[3]);
    return { promptTokens, completionTokens, cachedTokens };
  }

  const promptMatch = s.match(/(?:输入|提示|prompt|input|in)\s*[:：]?\s*([\d,]+)/i);
  const completionMatch = s.match(/(?:输出|补全|completion|output|out)\s*[:：]?\s*([\d,]+)/i);
  const cacheMatch = s.match(/(?:缓存|cache|cached)\s*[:：]?\s*([\d,]+)/i);

  if (promptMatch) promptTokens = parseNonNegInt(promptMatch[1]);
  if (completionMatch) completionTokens = parseNonNegInt(completionMatch[1]);
  if (cacheMatch) cachedTokens = parseNonNegInt(cacheMatch[1]);

  return { promptTokens, completionTokens, cachedTokens };
}

function parseLatencyMs(raw) {
  if (raw === null || raw === undefined) return null;
  if (typeof raw === 'number') {
    if (!Number.isFinite(raw) || raw < 0) return null;
    return Math.round(raw);
  }
  const s = String(raw).trim();
  if (!s || s === '-' || s.toLowerCase() === 'n/a') return null;

  const msMatch = s.match(/^(\d+(?:\.\d+)?)\s*(?:ms|毫秒)$/i);
  if (msMatch) return Math.round(Number(msMatch[1]));

  const secMatch = s.match(/^(\d+(?:\.\d+)?)\s*(?:s|sec|secs|秒)$/i);
  if (secMatch) return Math.round(Number(secMatch[1]) * 1000);

  const plainMatch = s.match(/^(\d+(?:\.\d+)?)$/);
  if (plainMatch) return Math.round(Number(plainMatch[1]));

  return null;
}

function parseStreamFlag(raw) {
  if (typeof raw === 'boolean') return raw;
  if (typeof raw === 'number') return raw !== 0;
  if (raw === null || raw === undefined) return null;
  const s = String(raw).trim().toLowerCase();
  if (!s || s === '-') return null;
  if (['true', '1', 'yes', 'y', 'stream', '是', '流'].includes(s)) return true;
  if (['false', '0', 'no', 'n', 'non-stream', '否', '非流'].includes(s)) return false;
  return null;
}

const HEADER_ALIASES = new Map([
  ['时间', 'time'],
  ['created_at', 'time'],
  ['createdat', 'time'],
  ['time', 'time'],
  ['timestamp', 'time'],

  ['类型', 'logType'],
  ['type', 'logType'],
  ['log_type', 'logType'],
  ['logtype', 'logType'],

  ['令牌', 'tokenName'],
  ['token_name', 'tokenName'],
  ['tokenname', 'tokenName'],

  ['模型', 'model'],
  ['model_name', 'model'],
  ['modelname', 'model'],
  ['model', 'model'],

  ['流', 'isStream'],
  ['is_stream', 'isStream'],
  ['isstream', 'isStream'],
  ['stream', 'isStream'],

  ['token', 'tokenCell'],
  ['tokens', 'tokenCell'],
  ['prompt_tokens', 'promptTokens'],
  ['prompttokens', 'promptTokens'],
  ['input_tokens', 'promptTokens'],
  ['inputtokens', 'promptTokens'],
  ['输入', 'promptTokens'],
  ['输入 token', 'promptTokens'],
  ['completion_tokens', 'completionTokens'],
  ['completiontokens', 'completionTokens'],
  ['output_tokens', 'completionTokens'],
  ['outputtokens', 'completionTokens'],
  ['输出', 'completionTokens'],
  ['输出 token', 'completionTokens'],
  ['cached_tokens', 'cachedTokens'],
  ['cachedtokens', 'cachedTokens'],
  ['cache_tokens', 'cachedTokens'],
  ['缓存', 'cachedTokens'],
  ['缓存读取', 'cachedTokens'],

  ['费用', 'cost'],
  ['cost', 'cost'],
  ['amount', 'cost'],
  ['quota', 'cost'],

  ['耗时', 'latency'],
  ['use_time', 'latency'],
  ['usetime', 'latency'],
  ['latency', 'latency'],
  ['latency_ms', 'latency'],
  ['latencyms', 'latency'],
  ['duration', 'latency'],

  ['详情', 'detail'],
  ['other', 'detail'],
  ['content', 'detail'],
  ['detail', 'detail'],
  ['details', 'detail'],

  ['id', 'rawId'],
  ['log_id', 'rawId'],
  ['logid', 'rawId'],
  ['request_id', 'rawId'],
  ['requestid', 'rawId'],
  ['请求 id', 'rawId'],
]);

function normalizeRawRecord(rawObj, rowIndex, defaultCurrency) {
  const normalizedKeys = new Set(
    Object.keys(rawObj).map(k => String(k).replace(/^\uFEFF/, '').trim().toLowerCase()),
  );
  const hasSeparateTokensCol = normalizedKeys.has('tokens')
    || normalizedKeys.has('prompt_tokens')
    || normalizedKeys.has('input_tokens')
    || normalizedKeys.has('输入 token')
    || normalizedKeys.has('输出 token');
  const mapped = {};
  for (const [k, v] of Object.entries(rawObj)) {
    const lk = String(k).replace(/^\uFEFF/, '').trim().toLowerCase();
    const key = lk === 'token' && hasSeparateTokensCol ? 'tokenName' : HEADER_ALIASES.get(lk);
    if (!key) continue;
    if (mapped[key] === undefined || mapped[key] === '' || mapped[key] === null) {
      mapped[key] = v;
    }
  }

  const parsedTokens = parseTokenCell(mapped.tokenCell);
  const promptTokens = parseNonNegInt(mapped.promptTokens) ?? parsedTokens.promptTokens;
  const completionTokens = parseNonNegInt(mapped.completionTokens) ?? parsedTokens.completionTokens;
  const cachedTokens = parseNonNegInt(mapped.cachedTokens) ?? parsedTokens.cachedTokens;

  const logType = mapped.logType != null ? String(mapped.logType).trim() : '';
  const model = mapped.model != null ? String(mapped.model).trim() : '';
  const tokenName = mapped.tokenName != null ? String(mapped.tokenName).trim() : '';
  const costEmpty = mapped.cost === undefined || mapped.cost === null || String(mapped.cost).trim() === '';
  if (costEmpty) {
    if (
      !model
      && !tokenName
      && /^(?:充值|top[\s_-]?up|recharge|管理|admin|系统|system)$/i.test(logType)
    ) {
      return null;
    }
    throw new Error(`Missing cost value in Gfg log row ${rowIndex}`);
  }
  const { currency, minor } = parseMoneyToMicroUnits(mapped.cost, defaultCurrency);

  const rawId = mapped.rawId != null && String(mapped.rawId).trim() !== '' ? String(mapped.rawId).trim() : null;
  const detail = mapped.detail != null && String(mapped.detail).trim() !== '' ? String(mapped.detail).trim() : null;
  return {
    rowIndex,
    rawId,
    rawRowId: rawId ?? `row-${rowIndex}`,
    timestampMs: parseTimestampMs(mapped.time),
    tokenName,
    model,
    isStream: parseStreamFlag(mapped.isStream),
    promptTokens,
    completionTokens,
    cachedTokens,
    currency,
    minor,
    latencyMs: parseLatencyMs(mapped.latency),
    detail,
    detailHasRefund: detail !== null && /refund|退款|退回/i.test(detail),
  };
}

/**
 * Parses Gfg usage logs from CSV, TSV, or JSON into normalized rows.
 */
export function parseGfgLogs(text, { format = 'auto', defaultCurrency = 'CNY' } = {}) {
  assertSupportedCurrency(defaultCurrency);
  if (typeof text !== 'string') {
    throw new TypeError('gfgLogs text must be a string');
  }
  const clean = text.replace(/^\uFEFF/, '');
  if (!clean.trim()) return [];

  const resolvedFormat = format === 'auto' ? detectFormat(clean) : String(format).toLowerCase();
  let records;

  if (resolvedFormat === 'json') {
    const parsed = JSON.parse(clean);
    if (Array.isArray(parsed)) {
      records = parsed;
    } else if (parsed && typeof parsed === 'object') {
      if (Array.isArray(parsed.data?.items)) records = parsed.data.items;
      else if (Array.isArray(parsed.data)) records = parsed.data;
      else if (Array.isArray(parsed.items)) records = parsed.items;
      else throw new Error('Unsupported Gfg JSON structure: expected array, { data: { items } }, { data }, or { items }');
    } else {
      throw new Error('Unsupported Gfg JSON root value');
    }
  } else if (resolvedFormat === 'csv' || resolvedFormat === 'tsv') {
    const delimiter = resolvedFormat === 'tsv' ? '\t' : ',';
    const matrix = parseDelimitedRows(clean, delimiter);
    if (matrix.length === 0) return [];
    const headers = matrix[0].map(h => h.replace(/^\uFEFF/, '').trim());
    records = [];
    for (let i = 1; i < matrix.length; i++) {
      const cells = matrix[i];
      const obj = {};
      for (let c = 0; c < headers.length; c++) {
        if (headers[c]) obj[headers[c]] = cells[c] ?? '';
      }
      records.push(obj);
    }
  } else {
    throw new TypeError(`Unsupported Gfg log format: ${format}`);
  }

  const normalized = [];
  for (let idx = 0; idx < records.length; idx++) {
    const rec = records[idx];
    if (!rec || typeof rec !== 'object' || Array.isArray(rec)) {
      throw new TypeError(`Invalid Gfg log record at row ${idx}`);
    }
    const row = normalizeRawRecord(rec, idx, defaultCurrency);
    if (row !== null) normalized.push(row);
  }
  return normalized;
}

function aliasId(salt, scope, rawId) {
  return createHash('sha256')
    .update(`${salt}\0${scope}\0${String(rawId)}`, 'utf8')
    .digest('hex');
}

function resolveReceiptTimestampMs(receipt) {
  const candidates = [
    receipt.timestampMs,
    receipt.timestamp,
    receipt.createdAt,
    receipt.startedAt,
    receipt.time,
  ];
  for (const value of candidates) {
    if (value !== undefined && value !== null && value !== '') {
      const ts = parseTimestampMs(value);
      if (ts !== null) return ts;
    }
  }
  return null;
}

function matchPaidReceiptsToLogs(paidReceipts, logs, skewMs) {
  // Build sorted adjacency list per receipt: prefer exact token match, then smallest time skew.
  const adj = paidReceipts.map((item, rIdx) => {
    const r = item.raw;
    const rModel = typeof r.model === 'string' ? r.model.trim() : '';
    const rTs = resolveReceiptTimestampMs(r);
    const rPrompt = parseNonNegInt(r.promptTokens);
    const rCompletion = parseNonNegInt(r.completionTokens);
    const edges = [];

    if (!rModel || rTs === null) return edges;

    const rLatency = parseNonNegInt(r.latencyMs);
    const rEndTs = r.endedAtUtc ? parseTimestampMs(r.endedAtUtc) : (rLatency !== null ? rTs + rLatency : null);

    for (let lIdx = 0; lIdx < logs.length; lIdx++) {
      const g = logs[lIdx];
      if (!g.model || g.model !== rModel) continue;
      if (g.timestampMs === null) continue;
      const timeDiffMs = rEndTs !== null
        ? Math.min(Math.abs(rTs - g.timestampMs), Math.abs(rEndTs - g.timestampMs))
        : Math.abs(rTs - g.timestampMs);
      if (timeDiffMs > skewMs) continue;

      const bothPrompt = rPrompt !== null && g.promptTokens !== null;
      const bothCompletion = rCompletion !== null && g.completionTokens !== null;
      if (bothPrompt && rPrompt !== g.promptTokens) continue;
      if (bothCompletion && rCompletion !== g.completionTokens) continue;

      const tokenRank = (bothPrompt && bothCompletion)
        ? 0
        : (bothPrompt || bothCompletion)
          ? 1
          : 2;
      edges.push({ lIdx, tokenRank, timeDiffMs, rIdx });
    }

    edges.sort((a, b) =>
      (a.tokenRank - b.tokenRank)
      || (a.timeDiffMs - b.timeDiffMs)
      || (a.lIdx - b.lIdx),
    );
    return edges;
  });

  // Maximum bipartite matching (Kuhn's algorithm) ordered by best-ranked receipt edges.
  const receiptOrder = paidReceipts
    .map((_, rIdx) => ({
      rIdx,
      deg: adj[rIdx].length,
      bestRank: adj[rIdx][0]?.tokenRank ?? 9,
      bestDiff: adj[rIdx][0]?.timeDiffMs ?? Number.MAX_SAFE_INTEGER,
    }))
    .sort((a, b) =>
      (a.deg - b.deg)
      || (a.bestRank - b.bestRank)
      || (a.bestDiff - b.bestDiff)
      || (a.rIdx - b.rIdx),
    );

  const matchLogToReceipt = new Int32Array(logs.length).fill(-1);
  const matchReceiptToLog = new Int32Array(paidReceipts.length).fill(-1);

  function tryAugment(rIdx, visitedLogs) {
    for (const edge of adj[rIdx]) {
      const lIdx = edge.lIdx;
      if (visitedLogs[lIdx]) continue;
      visitedLogs[lIdx] = 1;
      if (matchLogToReceipt[lIdx] === -1 || tryAugment(matchLogToReceipt[lIdx], visitedLogs)) {
        matchLogToReceipt[lIdx] = rIdx;
        matchReceiptToLog[rIdx] = lIdx;
        return true;
      }
    }
    return false;
  }

  for (const { rIdx } of receiptOrder) {
    const visitedLogs = new Uint8Array(logs.length);
    tryAugment(rIdx, visitedLogs);
  }

  return { matchReceiptToLog, matchLogToReceipt };
}

function buildSideExport({
  side,
  strategy,
  manifestTasks,
  rawSide,
  defaultRound,
  sideLogs,
  skewMs,
  defaultCurrency,
  salt,
}) {
  if (!rawSide || typeof rawSide !== 'object' || Array.isArray(rawSide)) {
    throw new TypeError(`Missing rawRun.${side} object`);
  }

  const rawTasksById = new Map();
  if (Array.isArray(rawSide.tasks)) {
    for (const t of rawSide.tasks) {
      if (t && typeof t.taskId === 'string') rawTasksById.set(t.taskId, t);
    }
  } else if (rawSide.tasks && typeof rawSide.tasks === 'object') {
    for (const [taskId, t] of Object.entries(rawSide.tasks)) {
      if (t && typeof t === 'object') rawTasksById.set(taskId, t);
    }
  }

  const tasks = manifestTasks.map(mt => {
    const sideMeta = mt[side];
    if (!sideMeta || typeof sideMeta !== 'object') {
      throw new TypeError(`Manifest task ${mt.taskId} missing ${side} metadata`);
    }
    const taskObj = {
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
    };
    const rawTask = rawTasksById.get(mt.taskId);
    if (rawTask && rawTask.endToEndLatencyMs !== undefined && rawTask.endToEndLatencyMs !== null) {
      taskObj.endToEndLatencyMs = rawTask.endToEndLatencyMs;
    }
    return taskObj;
  });

  const rawReceipts = Array.isArray(rawSide.receipts) ? rawSide.receipts : [];
  const preparedReceipts = [];
  const paidItems = [];
  const bills = [];
  let freeLocalCount = 0;

  for (let idx = 0; idx < rawReceipts.length; idx++) {
    const r = rawReceipts[idx];
    if (!r || typeof r !== 'object' || Array.isArray(r)) {
      throw new TypeError(`Invalid receipt at rawRun.${side}.receipts[${idx}]`);
    }
    const rawRequestId = r.requestId != null && String(r.requestId).trim() !== ''
      ? String(r.requestId)
      : `${r.taskId}:${r.attempt}:${r.role ?? 'worker'}:${idx}`;
    const aliasedRequestId = aliasId(salt, `${side}:request`, rawRequestId);
    const round = r.round ?? rawSide.round ?? defaultRound;

    const outReceipt = {
      requestId: aliasedRequestId,
      taskId: r.taskId,
      attempt: r.attempt,
      role: r.role ?? 'worker',
      status: r.status,
    };
    if (r.attemptId != null) {
      outReceipt.attemptId = aliasId(salt, `${side}:attempt`, r.attemptId);
    }
    if (round != null) outReceipt.round = round;

    const rLatency = parseNonNegInt(r.latencyMs);
    if (rLatency !== null) outReceipt.latencyMs = rLatency;
    const rPrompt = parseNonNegInt(r.promptTokens);
    if (rPrompt !== null) outReceipt.promptTokens = rPrompt;
    const rCompletion = parseNonNegInt(r.completionTokens);
    if (rCompletion !== null) outReceipt.completionTokens = rCompletion;
    const rCached = parseNonNegInt(r.cachedTokens);
    if (rCached !== null) outReceipt.cachedTokens = rCached;

    if (r.expected != null) {
      outReceipt.expected = {
        currency: r.expected.currency,
        minor: r.expected.minor,
      };
    }

    if (r.billingSource === 'local_free') {
      freeLocalCount++;
      outReceipt.usage = { kind: 'none', reason: 'free-local-tier' };
      bills.push({
        entryId: aliasId(salt, `${side}:entry`, `free:${rawRequestId}:${idx}`),
        requestId: aliasedRequestId,
        source: 'invoice',
        confirmed: true,
        kind: 'charge',
        currency: defaultCurrency,
        minor: 0,
        billingRound: round,
      });
    } else {
      if (r.usage != null) {
        outReceipt.usage = structuredClone(r.usage);
      }
      paidItems.push({
        idx,
        raw: r,
        rawRequestId,
        aliasedRequestId,
        round,
        outReceipt,
      });
    }

    preparedReceipts.push(outReceipt);
  }

  const { matchReceiptToLog, matchLogToReceipt } = matchPaidReceiptsToLogs(
    paidItems,
    sideLogs,
    skewMs,
  );

  let matchedCount = 0;
  let unbilledFailedCount = 0;
  const unmatchedReceipts = [];
  const unmatchedLogs = [];

  for (let pIdx = 0; pIdx < paidItems.length; pIdx++) {
    const item = paidItems[pIdx];
    const lIdx = matchReceiptToLog[pIdx];
    if (lIdx === -1) {
      if (
        item.raw.status === 'failed'
        && parseNonNegInt(item.raw.promptTokens) === null
        && parseNonNegInt(item.raw.completionTokens) === null
      ) {
        unbilledFailedCount++;
        bills.push({
          entryId: aliasId(salt, `${side}:entry`, `unbilled-failed:${item.rawRequestId}:${item.idx}`),
          requestId: item.aliasedRequestId,
          source: 'invoice',
          confirmed: true,
          kind: 'charge',
          currency: defaultCurrency,
          minor: 0,
          billingRound: item.round,
        });
        continue;
      }
      unmatchedReceipts.push({
        side,
        index: item.idx,
        taskId: item.raw.taskId,
        attempt: item.raw.attempt,
        model: item.raw.model ?? null,
      });
      continue;
    }

    matchedCount++;
    const log = sideLogs[lIdx];
    if (item.outReceipt.promptTokens === undefined && log.promptTokens !== null) {
      item.outReceipt.promptTokens = log.promptTokens;
    }
    if (item.outReceipt.completionTokens === undefined && log.completionTokens !== null) {
      item.outReceipt.completionTokens = log.completionTokens;
    }
    if (item.outReceipt.cachedTokens === undefined && log.cachedTokens !== null) {
      item.outReceipt.cachedTokens = log.cachedTokens;
    }
    if (item.outReceipt.latencyMs === undefined && log.latencyMs !== null) {
      item.outReceipt.latencyMs = log.latencyMs;
    }

    bills.push({
      entryId: aliasId(
        salt,
        `${side}:entry`,
        `gfg:${log.rawId ?? log.rowIndex}:${item.rawRequestId}`,
      ),
      requestId: item.aliasedRequestId,
      source: 'invoice',
      confirmed: true,
      kind: 'charge',
      currency: log.currency,
      minor: log.minor,
      billingRound: item.round,
    });
  }

  for (let lIdx = 0; lIdx < sideLogs.length; lIdx++) {
    if (matchLogToReceipt[lIdx] === -1) {
      const log = sideLogs[lIdx];
      unmatchedLogs.push({
        side,
        rowIndex: log.rowIndex,
        model: log.model,
        currency: log.currency,
        minor: log.minor,
      });
    }
  }

  const rawVerdicts = Array.isArray(rawSide.verdicts) ? rawSide.verdicts : [];
  const verdicts = rawVerdicts.map((v, idx) => {
    if (!v || typeof v !== 'object' || Array.isArray(v)) {
      throw new TypeError(`Invalid verdict at rawRun.${side}.verdicts[${idx}]`);
    }
    const out = {
      taskId: v.taskId,
      attempt: v.attempt,
      qualified: v.qualified,
    };
    if (v.verdictId != null) out.verdictId = aliasId(salt, `${side}:verdict`, v.verdictId);
    if (v.attemptId != null) out.attemptId = aliasId(salt, `${side}:attempt`, v.attemptId);
    const vRound = v.round ?? rawSide.round ?? defaultRound;
    if (vRound != null) out.round = vRound;
    if (v.humanIntervention != null) out.humanIntervention = v.humanIntervention;
    if (v.humanReworkMinutes !== undefined) {
      out.humanReworkMinutes = v.humanReworkMinutes;
      if (v.humanReworkMinutes === null) {
        out.humanReworkUnknownReason = v.humanReworkUnknownReason;
      }
    }
    return out;
  });

  const group = {
    strategy,
    origin: rawSide.origin ?? 'observed',
    tasks,
    receipts: preparedReceipts,
    verdicts,
    bills,
  };

  if (rawSide.rework != null) {
    if (!Array.isArray(rawSide.rework)) {
      throw new TypeError(`rawRun.${side}.rework must be an array`);
    }
    group.rework = rawSide.rework.map((rw, idx) => {
      if (!rw || typeof rw !== 'object' || Array.isArray(rw)) {
        throw new TypeError(`Invalid rework at rawRun.${side}.rework[${idx}]`);
      }
      const out = {
        taskId: rw.taskId,
        kind: rw.kind,
        minutes: rw.minutes,
      };
      if (rw.reworkId != null) out.reworkId = aliasId(salt, `${side}:rework`, rw.reworkId);
      if (rw.attempt != null) out.attempt = rw.attempt;
      if (rw.minutes === null) out.unknownReason = rw.unknownReason;
      const rwRound = rw.round ?? rawSide.round ?? defaultRound;
      if (rwRound != null) out.round = rwRound;
      return out;
    });
  }

  return {
    group,
    matchedCount,
    freeLocalCount,
    unbilledFailedCount,
    unmatchedReceipts,
    unmatchedLogs,
  };
}

function parseTokenNameSet(raw, fieldName) {
  let items;
  if (typeof raw === 'string') {
    items = raw.split(',');
  } else if (Array.isArray(raw)) {
    items = raw.flatMap(entry => {
      if (typeof entry !== 'string') {
        throw new TypeError(`Invalid ${fieldName}: expected string or array of strings`);
      }
      return entry.split(',');
    });
  } else {
    throw new TypeError(`Invalid ${fieldName}: expected string or array of strings`);
  }
  const set = new Set(items.map(s => s.trim()).filter(Boolean));
  if (set.size === 0) {
    throw new Error(`${fieldName} must contain at least one non-empty token name`);
  }
  return set;
}

/**
 * Matches raw paired execution receipts against Gfg billing logs and produces
 * anonymized control & treatment group exports aligned with scripts/cost-audit/audit.mjs.
 */
export function importGfgAudit({
  manifest,
  rawRun,
  gfgLogs,
  controlToken = 'axon-audit-ctrl',
  treatmentToken = 'axon-audit-treat',
  skewSec = 90,
  defaultCurrency = 'CNY',
  salt = randomBytes(32).toString('hex'),
  allowUnmatched = false,
  windowStart = null,
  windowEnd = null,
}) {
  assertSupportedCurrency(defaultCurrency);
  if (!manifest || typeof manifest !== 'object' || !Array.isArray(manifest.tasks)) {
    throw new TypeError('Invalid manifest: expected object with tasks array');
  }
  if (!rawRun || typeof rawRun !== 'object') {
    throw new TypeError('Invalid rawRun: expected object with control and treatment');
  }
  if (typeof salt !== 'string' || !salt) {
    throw new TypeError('Invalid salt: expected non-empty string');
  }
  if (typeof skewSec !== 'number' || !Number.isFinite(skewSec) || skewSec < 0) {
    throw new TypeError('Invalid skewSec: expected non-negative finite number');
  }

  let windowStartMs = null;
  if (windowStart !== null && windowStart !== undefined && windowStart !== '') {
    windowStartMs = parseTimestampMs(windowStart);
    if (windowStartMs === null) {
      throw new Error(`Invalid windowStart: ${windowStart}`);
    }
  }
  let windowEndMs = null;
  if (windowEnd !== null && windowEnd !== undefined && windowEnd !== '') {
    windowEndMs = parseTimestampMs(windowEnd);
    if (windowEndMs === null) {
      throw new Error(`Invalid windowEnd: ${windowEnd}`);
    }
  }
  if (windowStartMs !== null && windowEndMs !== null && windowStartMs > windowEndMs) {
    throw new Error(`Invalid time window: windowStart (${windowStart}) is after windowEnd (${windowEnd})`);
  }

  const controlTokens = parseTokenNameSet(controlToken, 'controlToken');
  const treatmentTokens = parseTokenNameSet(treatmentToken, 'treatmentToken');
  for (const token of controlTokens) {
    if (treatmentTokens.has(token)) {
      throw new Error(`controlToken and treatmentToken must be distinct (overlap: ${token})`);
    }
  }

  const parsedLogs = typeof gfgLogs === 'string'
    ? parseGfgLogs(gfgLogs, { defaultCurrency })
    : Array.isArray(gfgLogs)
      ? gfgLogs
      : (() => { throw new TypeError('gfgLogs must be a string or parsed log array'); })();

  const controlLogs = [];
  const treatmentLogs = [];
  let ignoredNonAuditLogs = 0;
  let ignoredOutOfWindowLogs = 0;

  for (const row of parsedLogs) {
    const isControl = controlTokens.has(row.tokenName);
    const isTreatment = !isControl && treatmentTokens.has(row.tokenName);
    if (!isControl && !isTreatment) {
      ignoredNonAuditLogs++;
      continue;
    }
    if (
      (windowStartMs !== null && (row.timestampMs === null || row.timestampMs < windowStartMs))
      || (windowEndMs !== null && (row.timestampMs === null || row.timestampMs > windowEndMs))
    ) {
      ignoredOutOfWindowLogs++;
      continue;
    }
    if (isControl) controlLogs.push(row);
    else treatmentLogs.push(row);
  }

  const skewMs = Math.round(skewSec * 1000);
  const defaultRound = rawRun.round ?? 'round-1';

  const ctrl = buildSideExport({
    side: 'control',
    strategy: manifest.controlStrategy,
    manifestTasks: manifest.tasks,
    rawSide: rawRun.control,
    defaultRound,
    sideLogs: controlLogs,
    skewMs,
    defaultCurrency,
    salt,
  });

  const treat = buildSideExport({
    side: 'treatment',
    strategy: manifest.treatmentStrategy,
    manifestTasks: manifest.tasks,
    rawSide: rawRun.treatment,
    defaultRound,
    sideLogs: treatmentLogs,
    skewMs,
    defaultCurrency,
    salt,
  });

  const allUnmatchedReceipts = [...ctrl.unmatchedReceipts, ...treat.unmatchedReceipts];
  const allUnmatchedLogs = [...ctrl.unmatchedLogs, ...treat.unmatchedLogs];

  if (!allowUnmatched && (allUnmatchedReceipts.length > 0 || allUnmatchedLogs.length > 0)) {
    const parts = [];
    if (allUnmatchedReceipts.length > 0) {
      const sample = allUnmatchedReceipts
        .slice(0, 5)
        .map(u => `${u.side}:${u.taskId}#${u.attempt}(${u.model ?? 'no-model'})`)
        .join(', ');
      parts.push(`unmatched paid receipts=${allUnmatchedReceipts.length} [${sample}]`);
    }
    if (allUnmatchedLogs.length > 0) {
      const sample = allUnmatchedLogs
        .slice(0, 5)
        .map(u => `${u.side}:row#${u.rowIndex}(${u.model},${u.currency}:${u.minor})`)
        .join(', ');
      parts.push(`unmatched Gfg audit logs=${allUnmatchedLogs.length} [${sample}]`);
    }
    throw new Error(`Anti-silent-drop failure: ${parts.join('; ')}`);
  }

  return {
    control: ctrl.group,
    treatment: treat.group,
    summary: {
      controlMatched: ctrl.matchedCount,
      treatmentMatched: treat.matchedCount,
      controlFreeLocal: ctrl.freeLocalCount,
      treatmentFreeLocal: treat.freeLocalCount,
      controlUnbilledFailed: ctrl.unbilledFailedCount,
      treatmentUnbilledFailed: treat.unbilledFailedCount,
      controlUnmatchedReceipts: ctrl.unmatchedReceipts.length,
      treatmentUnmatchedReceipts: treat.unmatchedReceipts.length,
      controlUnmatchedLogs: ctrl.unmatchedLogs.length,
      treatmentUnmatchedLogs: treat.unmatchedLogs.length,
      controlIgnoredNonAuditLogs: ignoredNonAuditLogs,
      ignoredNonAuditLogs,
      ignoredOutOfWindowLogs,
      totalGfgRows: parsedLogs.length,
      skewSec,
      allowUnmatched: Boolean(allowUnmatched),
    },
  };
}

if (import.meta.main) {
  const usage = 'Usage: node import-gfg-logs.mjs --manifest <path> --raw-run <path> --gfg-logs <path> --out-control <path> --out-treatment <path> [--control-token <name>] [--treatment-token <name>] [--skew-sec <sec>] [--window-start <iso-or-ms>] [--window-end <iso-or-ms>] [--allow-unmatched]';
  try {
    const argv = process.argv.slice(2);
    const opts = {
      manifestPath: null,
      rawRunPath: null,
      gfgLogsPath: null,
      outControlPath: null,
      outTreatmentPath: null,
      controlToken: 'axon-audit-ctrl',
      treatmentToken: 'axon-audit-treat',
      skewSec: 90,
      windowStart: null,
      windowEnd: null,
      allowUnmatched: false,
    };

    const nextValue = (i, flag) => {
      if (i + 1 >= argv.length) throw new Error(`Missing value for ${flag}; ${usage}`);
      return argv[i + 1];
    };

    for (let i = 0; i < argv.length; i++) {
      const arg = argv[i];
      if (arg === '--manifest') opts.manifestPath = nextValue(i++, arg);
      else if (arg === '--raw-run') opts.rawRunPath = nextValue(i++, arg);
      else if (arg === '--gfg-logs') opts.gfgLogsPath = nextValue(i++, arg);
      else if (arg === '--out-control') opts.outControlPath = nextValue(i++, arg);
      else if (arg === '--out-treatment') opts.outTreatmentPath = nextValue(i++, arg);
      else if (arg === '--control-token') opts.controlToken = nextValue(i++, arg);
      else if (arg === '--treatment-token') opts.treatmentToken = nextValue(i++, arg);
      else if (arg === '--window-start') opts.windowStart = nextValue(i++, arg);
      else if (arg === '--window-end') opts.windowEnd = nextValue(i++, arg);
      else if (arg === '--skew-sec') {
        const rawSkew = nextValue(i++, arg);
        const parsedSkew = Number(rawSkew);
        if (!Number.isFinite(parsedSkew) || parsedSkew < 0) {
          throw new Error(`Invalid --skew-sec: ${rawSkew}`);
        }
        opts.skewSec = parsedSkew;
      } else if (arg === '--allow-unmatched') {
        opts.allowUnmatched = true;
      } else {
        throw new Error(`Unknown argument: ${arg}; ${usage}`);
      }
    }

    if (!opts.manifestPath || !opts.rawRunPath || !opts.gfgLogsPath || !opts.outControlPath || !opts.outTreatmentPath) {
      throw new Error(usage);
    }

    const manifest = JSON.parse(readFileSync(opts.manifestPath, 'utf8'));
    const rawRun = JSON.parse(readFileSync(opts.rawRunPath, 'utf8'));
    const gfgLogs = readFileSync(opts.gfgLogsPath, 'utf8');

    const { control, treatment, summary } = importGfgAudit({
      manifest,
      rawRun,
      gfgLogs,
      controlToken: opts.controlToken,
      treatmentToken: opts.treatmentToken,
      skewSec: opts.skewSec,
      windowStart: opts.windowStart,
      windowEnd: opts.windowEnd,
      allowUnmatched: opts.allowUnmatched,
    });

    writeFileSync(opts.outControlPath, JSON.stringify(control, null, 2) + '\n', 'utf8');
    writeFileSync(opts.outTreatmentPath, JSON.stringify(treatment, null, 2) + '\n', 'utf8');
    console.log(JSON.stringify(summary, null, 2));
  } catch (error) {
    console.error(error instanceof SyntaxError ? `Invalid JSON: ${error.message}` : error.message);
    process.exitCode = 1;
  }
}
