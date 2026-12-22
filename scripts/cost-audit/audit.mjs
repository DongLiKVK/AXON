/**
 * Offline only. Run node scripts/cost-audit/audit.mjs left.json right.json
 * JSON goes to stdout, a short Chinese summary to stderr. See fixture() in
 * audit.test.mjs for two complete examples. One UTF-8 file per strategy:
 *
 * { strategy, origin: "synthetic" | "observed", tasks, receipts, verdicts, bills }
 * tasks: taskId, summary, inputDigest, baseline, budget, budgetUnit, standard,
 *   window (use the same canonical closed observation interval on both sides).
 * receipts: taskId, attempt (1-based), role (controller/worker), status
 *   (ok/failed/cancelled), requestId, optional cachedTokens/promptTokens/
 *   completionTokens, expected {currency, minor} for gross debit, and usage
 *   {kind: plan/estimate/simulated, unit, amount, heldUnknown?} or
 *   {kind: unknown, reason}. Never add cached tokens to input or price usage.
 * verdicts: taskId, attempt, qualified (independently verified delivery).
 * bills: entryId, requestId, source, confirmed, kind (charge/refund),
 *   currency (three uppercase letters), minor (unsigned integer). Only mark
 *   independent finalized invoice rows source="invoice", confirmed=true.
 *   Require one debit per request, including an explicit zero for free calls.
 * Use stable, globally scoped 64-hex irreversible aliases for request and
 * entry IDs, generated before export. Never include raw identifiers or keys.
 * Provenance and completeness of exports must be checked by the operator.
 * Unit cost is an exact ratio of minor units to deliveries, never rounded.
 */
import { readFileSync } from 'node:fs';
import { isDeepStrictEqual } from 'node:util';

function requireValue(condition, field) {
  if (!condition) throw new TypeError('Invalid ' + field);
}

function label(value, field) {
  requireValue(typeof value === 'string' && value.trim() && value === value.trim(), field);
}

function integer(value) {
  requireValue(Number.isSafeInteger(value) && value >= 0, 'nonnegative safe integer');
  return value;
}

function money(row) {
  requireValue(typeof row.currency === 'string' && /^[A-Z]{3}$/.test(row.currency), 'currency');
  integer(row.minor);
}

function alias(id) {
  requireValue(typeof id === 'string' && /^[a-f0-9]{64}$/.test(id), 'billing alias');
}

const attemptKey = row => JSON.stringify([row.taskId, row.attempt]);

function validate(group) {
  label(group.strategy, 'strategy');
  requireValue(['synthetic', 'observed'].includes(group.origin), 'origin');
  for (const field of ['tasks', 'receipts', 'verdicts', 'bills']) {
    requireValue(Array.isArray(group[field]), field);
  }
  for (const task of group.tasks) {
    for (const field of ['taskId', ...criteria]) {
      if (field === 'budget') integer(task.budget);
      else label(task[field], field);
    }
  }
  for (const row of [...group.receipts, ...group.verdicts]) {
    label(row.taskId, 'taskId');
    requireValue(integer(row.attempt) > 0, 'attempt');
  }
  for (const v of group.verdicts) requireValue(typeof v.qualified === 'boolean', 'qualified');
  for (const row of group.receipts) {
    alias(row.requestId);
    requireValue(['controller', 'worker'].includes(row.role), 'role');
    requireValue(['ok', 'failed', 'cancelled'].includes(row.status), 'status');
    for (const field of ['promptTokens', 'completionTokens', 'cachedTokens']) {
      if (row[field] != null) integer(row[field]);
    }
    if (row.expected != null) money(row.expected);
    const u = row.usage;
    if (u == null) continue;
    if (u.kind === 'unknown') label(u.reason, 'reason');
    else {
      requireValue(['plan', 'estimate', 'simulated'].includes(u.kind), 'usage kind');
      label(u.unit, 'unit');
      integer(u.amount);
    }
    if (u.heldUnknown != null) integer(u.heldUnknown);
  }
  for (const bill of group.bills) {
    alias(bill.entryId);
    alias(bill.requestId);
    requireValue(['charge', 'refund'].includes(bill.kind), 'bill kind');
    money(bill);
  }
}

// Null tombstones keep a third copy from reviving a disputed key.
function index(rows, key, name, issues) {
  const map = new Map();
  for (const row of rows) {
    const id = key(row);
    if (!map.has(id)) map.set(id, row);
    else if (map.get(id) && !isDeepStrictEqual(map.get(id), row)) {
      map.set(id, null);
      issues.push(name + '-conflict:' + id);
    }
  }
  return map;
}

function prepare(group) {
  validate(group);
  const issues = [];
  const entries = index(group.bills, b => b.entryId, 'bill', issues);
  const disputed = new Set(group.bills.filter(b => !entries.get(b.entryId)).map(b => b.requestId));
  return {
    strategy: group.strategy, origin: group.origin, issues, entries, disputed,
    tasks: index(group.tasks, t => t.taskId, 'task', issues),
    requests: index(group.receipts, r => r.requestId, 'receipt', issues),
    verdicts: index(group.verdicts, attemptKey, 'verdict', issues),
  };
}

const criteria = ['summary', 'inputDigest', 'baseline', 'budget', 'budgetUnit', 'standard', 'window'];

function align(left, right) {
  const issues = [];
  const paired = [];
  if (left.origin !== right.origin) issues.push('different-origin');
  for (const id of new Set([...left.tasks.keys(), ...right.tasks.keys()])) {
    const a = left.tasks.get(id);
    const b = right.tasks.get(id);
    if (!a || !b) {
      issues.push('missing-task:' + (!a ? left.strategy : right.strategy) + ':' + id);
      continue;
    }
    const mismatch = criteria.filter(key => a[key] !== b[key]);
    if (mismatch.length) issues.push('unaligned:' + id + ':' + mismatch.join(','));
    else paired.push(id);
  }
  if (!paired.length) issues.push('no-pairs');
  for (const field of ['requests', 'entries']) {
    for (const id of left[field].keys()) {
      if (right[field].has(id)) {
        issues.push('shared-' + field + ':' + id);
        for (const group of [left, right]) {
          const row = group[field].get(id);
          if (field === 'entries' && row) group.disputed.add(row.requestId);
          group[field].set(id, null);
        }
      }
    }
  }
  return { paired, issues };
}

function deliveries(group, calls) {
  const { tasks, verdicts, issues } = group;
  const attempts = new Map();
  const last = new Map();
  const counts = new Map();
  const passed = new Set();
  for (const row of calls) {
    const { taskId, attempt } = row;
    const key = attemptKey(row);
    if (!tasks.get(taskId)) issues.push('orphan-receipt:' + row.requestId);
    if (!attempts.has(key)) counts.set(taskId, (counts.get(taskId) ?? 0) + 1);
    attempts.set(key, attempts.get(key) || row.status === 'ok');
    last.set(taskId, Math.max(last.get(taskId) ?? 0, attempt));
    if (!verdicts.get(key)) issues.push('missing-verdict:' + key);
  }
  for (const id of tasks.keys()) {
    if (!counts.has(id)) issues.push('missing-receipt:' + id);
    else if (counts.get(id) !== last.get(id)) issues.push('missing-attempt:' + id);
  }
  for (const [key, verdict] of verdicts) {
    if (!attempts.has(key)) issues.push('orphan-verdict:' + key);
    else if (verdict?.qualified) {
      if (!attempts.get(key)) issues.push('invalid-delivery:' + key);
      else if (tasks.get(verdict.taskId)) passed.add(verdict.taskId);
    }
  }
  if (!passed.size) issues.push('zero-deliveries');
  return [...passed];
}

function invoices({ entries, requests, issues }) {
  const byRequest = new Map();
  for (const bill of entries.values()) {
    if (!bill) continue;
    const { requestId, entryId } = bill;
    if (!requests.get(requestId)) {
      issues.push('orphan-bill:' + entryId);
      continue;
    }
    if (!byRequest.has(requestId)) byRequest.set(requestId, []);
    byRequest.get(requestId).push(bill);
  }
  return byRequest;
}

function add(totals, unit, amount) {
  totals.set(unit, integer((totals.get(unit) ?? 0) + amount));
}

function reconcile(row, bills, totals, disputed) {
  const issues = disputed ? ['disputed-entry'] : [];
  const charges = new Map();
  const refunds = new Map();
  let debits = 0;
  for (const bill of bills) {
    if (bill.source !== 'invoice' || bill.confirmed !== true) {
      issues.push('untrusted-or-pending:' + bill.entryId);
      continue;
    }
    if (bill.kind === 'charge') {
      debits++;
      add(charges, bill.currency, bill.minor);
    } else add(refunds, bill.currency, bill.minor);
  }
  if (!debits) issues.push('missing-charge');
  if (debits > 1) issues.push('multiple-charges');
  for (const [unit, amount] of refunds) {
    if (!charges.has(unit) || amount > charges.get(unit)) issues.push('excess-refund:' + unit);
  }
  for (const [unit, amount] of charges) {
    const refund = refunds.get(unit) ?? 0;
    if (refund <= amount) add(totals, unit, amount - refund);
  }
  const [currency] = charges.keys();
  if (row.expected && (currency !== row.expected.currency || charges.get(currency) !== row.expected.minor)) {
    issues.push('amount-mismatch');
  }
  const netMinor = issues.length ? null : charges.get(currency) - (refunds.get(currency) ?? 0);
  return {
    ...row, retry: row.attempt > 1, usage: row.usage ?? { kind: 'unknown', reason: 'not-reported' },
    entries: bills.map(b => b.entryId), charges: Object.fromEntries(charges),
    refunds: Object.fromEntries(refunds), netMinor, issues,
  };
}

function summarizeGroup(group, aligned) {
  const { strategy, origin, issues, requests, tasks, verdicts } = group;
  const rows = [...requests.values()].filter(Boolean);
  const qualifiedTasks = deliveries(group, rows);
  const qualified = qualifiedTasks.length;
  const bills = invoices(group);
  const totals = new Map();
  const units = { plan: new Map(), estimate: new Map(), simulated: new Map() };
  const calls = rows.map(row => {
    const call = reconcile(row, bills.get(row.requestId) ?? [], totals, group.disputed.has(row.requestId));
    for (const issue of call.issues) issues.push(issue + ':' + row.requestId);
    const u = call.usage;
    if (u.kind !== 'unknown') add(units[u.kind], u.unit, u.amount);
    return call;
  });
  const usage = Object.fromEntries(Object.entries(units).map(([k, v]) => [k, Object.fromEntries(v)]));
  const coverage = { matched: calls.filter(c => c.netMinor !== null).length, total: requests.size };
  if (totals.size > 1) issues.push('mixed-currency');
  const [currency] = totals.keys();
  const unitCost = aligned && currency && issues.length === 0
    ? { currency, minor: totals.get(currency), deliveries: qualified } : null;
  return {
    strategy, origin, basis: 'confirmed independent invoice debits minus confirmed refunds',
    tasks: [...tasks.values()].filter(Boolean), verdicts: [...verdicts.values()].filter(Boolean),
    calls, coverage, usage, knownMinor: Object.fromEntries(totals),
    unknownUsage: calls.filter(c => c.usage.kind === 'unknown').map(c => c.requestId),
    qualifiedTasks, qualified, unitCost, issues,
  };
}

export function audit(left, right) {
  const inputs = [prepare(left), prepare(right)];
  const { paired, issues } = align(...inputs);
  const groups = inputs.map(g => summarizeGroup(g, issues.length === 0));
  const [a, b] = groups.map(g => g.unitCost);
  if (a && b && a.currency !== b.currency) issues.push('different-currency');
  return { schemaVersion: 1, paired, issues, groups, comparable: Boolean(a && b && !issues.length) };
}

export function summarize(report) {
  const title = report.comparable ? '可比' : '不可判定';
  const lines = [title + '，配对任务 ' + report.paired.length + '，金额均为最小货币单位'];
  for (const g of report.groups) {
    const known = Object.entries(g.knownMinor).map(([k, v]) => k + ' ' + v).join('，') || '未知';
    const { matched, total } = g.coverage;
    const c = g.unitCost;
    const ratio = c ? c.currency + ' ' + c.minor + '/' + c.deliveries : '不可判定';
    const source = g.origin === 'synthetic' ? '合成' : '观测';
    lines.push(source + ' ' + g.strategy + '，账单匹配 ' + matched + '/' + total +
      '，已知小计 ' + known + '，合格 ' + g.qualified + '，每次交付 ' + ratio);
  }
  const reasons = [...report.issues, ...report.groups.flatMap(g => g.issues)];
  const names = {
    'missing-charge': '缺少扣款', 'untrusted-or-pending': '来源不可信或未确认',
    'zero-deliveries': '无合格交付', 'multiple-charges': '重复扣款',
    'missing-task': '任务漏配', unaligned: '对照条件不一致', 'no-pairs': '无配对',
    'mixed-currency': '混合币种', 'different-currency': '组间币种不同',
    'amount-mismatch': '金额不符', 'bill-conflict': '账单冲突', 'orphan-bill': '账单未配对',
  };
  const codes = new Set(reasons.map(x => x.split(':')[0]));
  if (codes.size) lines.push('待核对 ' + [...codes].map(k => names[k] ?? k).join('、'));
  return lines.join('\n');
}

if (import.meta.main) {
  try {
    const paths = process.argv.slice(2);
    if (paths.length !== 2) throw new Error('用法 node audit.mjs left.json right.json');
    const report = audit(...paths.map(path => JSON.parse(readFileSync(path, 'utf8'))));
    console.log(JSON.stringify(report, null, 2));
    console.error(summarize(report));
  } catch (error) {
    console.error(error instanceof SyntaxError ? '无效 JSON' : error.message);
    process.exitCode = 1;
  }
}
