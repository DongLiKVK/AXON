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
import { createHash } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';
import { isDeepStrictEqual } from 'node:util';

const cmpCodeUnit = (a, b) => (a < b ? -1 : a > b ? 1 : 0);
const uniqueSorted = list => [...new Set(list)].sort(cmpCodeUnit);

function nearestRankPercentile(values, pct) {
  if (!values.length) return null;
  const s = [...values].sort((a, b) => a - b);
  return s[Math.max(1, Math.ceil((pct * s.length) / 100)) - 1];
}

function roundPct(num, denom) {
  return denom === 0 ? null : Math.round((num * 10000) / denom) / 100;
}

function sortedObjectFromMap(map) {
  const out = {};
  for (const key of [...map.keys()].sort(cmpCodeUnit)) {
    out[key] = map.get(key);
  }
  return out;
}

function sha256Hex(text) {
  return createHash('sha256').update(text, 'utf8').digest('hex');
}

function canonicalize(value) {
  if (value === null || typeof value === 'boolean' || typeof value === 'string') return value;
  if (typeof value === 'number') {
    requireValue(Number.isFinite(value), 'canonical number');
    return value;
  }
  if (Array.isArray(value)) return value.map(canonicalize);
  if (typeof value === 'object') {
    const out = {};
    for (const key of Object.keys(value).sort(cmpCodeUnit)) {
      if (value[key] !== undefined) out[key] = canonicalize(value[key]);
    }
    return out;
  }
  throw new TypeError('Invalid canonical value');
}

export function computeCanonicalSha256(value) {
  return sha256Hex(JSON.stringify(canonicalize(value)));
}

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

function positiveInteger(value, field) {
  requireValue(Number.isSafeInteger(value) && value > 0, field);
  return value;
}

export function freezePairedProtocol(spec) {
  requireValue(spec && typeof spec === 'object' && !Array.isArray(spec), 'protocol spec');
  for (const field of [
    'protocolId', 'seed', 'controlStrategy', 'treatmentStrategy',
    'version', 'window', 'budgetUnit', 'verifier',
  ]) {
    label(spec[field], field);
  }
  const baseline = spec.baseline ?? spec.version;
  label(baseline, 'baseline');
  requireValue(spec.controlStrategy !== spec.treatmentStrategy, 'distinct strategies');
  const budget = integer(spec.budget);
  const timeoutMs = positiveInteger(spec.timeoutMs, 'timeoutMs');
  const maxRetries = integer(spec.maxRetries);
  requireValue(Array.isArray(spec.tasks) && spec.tasks.length > 0, 'tasks');

  const seenTaskIds = new Set();
  let heldoutCount = 0;
  const normalized = spec.tasks.map(task => {
    requireValue(task && typeof task === 'object' && !Array.isArray(task), 'task');
    label(task.taskId, 'taskId');
    requireValue(!seenTaskIds.has(task.taskId), 'unique taskId');
    seenTaskIds.add(task.taskId);
    label(task.summary, 'summary');
    label(task.inputDigest, 'inputDigest');
    requireValue(task.split === 'tuning' || task.split === 'heldout', 'split');
    if (task.split === 'heldout') heldoutCount++;

    const taskVersion = task.version ?? spec.version;
    const taskBaseline = task.baseline ?? baseline;
    const taskWindow = task.window ?? spec.window;
    const taskBudget = task.budget ?? budget;
    const taskBudgetUnit = task.budgetUnit ?? spec.budgetUnit;
    const taskTimeoutMs = task.timeoutMs ?? timeoutMs;
    const taskMaxRetries = task.maxRetries ?? maxRetries;
    const taskVerifier = task.verifier ?? spec.verifier;

    label(taskVersion, 'version');
    label(taskBaseline, 'baseline');
    label(taskWindow, 'window');
    integer(taskBudget);
    label(taskBudgetUnit, 'budgetUnit');
    positiveInteger(taskTimeoutMs, 'timeoutMs');
    integer(taskMaxRetries);
    label(taskVerifier, 'verifier');

    return {
      taskId: task.taskId,
      summary: task.summary,
      inputDigest: task.inputDigest,
      split: task.split,
      baseline: taskBaseline,
      version: taskVersion,
      window: taskWindow,
      budget: taskBudget,
      budgetUnit: taskBudgetUnit,
      timeoutMs: taskTimeoutMs,
      maxRetries: taskMaxRetries,
      verifier: taskVerifier,
      _sortHash: sha256Hex(spec.seed + ':' + task.taskId),
    };
  });

  requireValue(heldoutCount > 0, 'heldout tasks');
  normalized.sort((a, b) => cmpCodeUnit(a._sortHash, b._sortHash) || cmpCodeUnit(a.taskId, b.taskId));

  let controlFirst = 0;
  let treatmentFirst = 0;
  const isoId = (taskId, strategy, kind) =>
    sha256Hex(JSON.stringify([spec.protocolId, spec.seed, taskId, strategy, kind]));

  const frozenTasks = normalized.map(({ _sortHash, ...task }, index) => {
    const orderRank = index + 1;
    const controlIsFirst = orderRank % 2 === 1;
    if (controlIsFirst) controlFirst++;
    else treatmentFirst++;
    return {
      ...task,
      orderRank,
      firstGroup: controlIsFirst ? spec.controlStrategy : spec.treatmentStrategy,
      control: {
        runOrder: controlIsFirst ? 1 : 2,
        cacheIsolationId: isoId(task.taskId, spec.controlStrategy, 'cache'),
        workdirIsolationId: isoId(task.taskId, spec.controlStrategy, 'workdir'),
      },
      treatment: {
        runOrder: controlIsFirst ? 2 : 1,
        cacheIsolationId: isoId(task.taskId, spec.treatmentStrategy, 'cache'),
        workdirIsolationId: isoId(task.taskId, spec.treatmentStrategy, 'workdir'),
      },
    };
  });

  const manifest = {
    schemaVersion: 1,
    protocolId: spec.protocolId,
    seed: spec.seed,
    controlStrategy: spec.controlStrategy,
    treatmentStrategy: spec.treatmentStrategy,
    version: spec.version,
    baseline,
    window: spec.window,
    budget,
    budgetUnit: spec.budgetUnit,
    timeoutMs,
    maxRetries,
    verifier: spec.verifier,
    alternatingCounts: { controlFirst, treatmentFirst },
    tasks: frozenTasks,
  };
  return { ...manifest, manifestDigest: computeCanonicalSha256(manifest) };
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
  requireValue(group && typeof group === 'object' && !Array.isArray(group), 'group');
  label(group.strategy, 'strategy');
  requireValue(['synthetic', 'observed'].includes(group.origin), 'origin');
  for (const field of ['tasks', 'receipts', 'verdicts', 'bills']) {
    requireValue(Array.isArray(group[field]), field);
  }
  for (const task of group.tasks) {
    requireValue(task && typeof task === 'object' && !Array.isArray(task), 'task');
    for (const field of ['taskId', ...criteria]) {
      if (field === 'budget') integer(task.budget);
      else label(task[field], field);
    }
    for (const field of ['version', 'verifier']) {
      if (task[field] != null) label(task[field], field);
    }
    if (task.split != null) requireValue(task.split === 'heldout' || task.split === 'tuning', 'split');
    for (const field of ['timeoutMs', 'orderRank']) {
      if (task[field] != null) positiveInteger(task[field], field);
    }
    for (const field of ['maxRetries', 'endToEndLatencyMs']) {
      if (task[field] != null) integer(task[field]);
    }
    if (task.runOrder != null) requireValue(task.runOrder === 1 || task.runOrder === 2, 'runOrder');
    for (const field of ['cacheIsolationId', 'workdirIsolationId']) {
      if (task[field] != null) alias(task[field]);
    }
  }
  for (const row of [...group.receipts, ...group.verdicts]) {
    requireValue(row && typeof row === 'object' && !Array.isArray(row), 'row');
    label(row.taskId, 'taskId');
    requireValue(integer(row.attempt) > 0, 'attempt');
  }
  for (const v of group.verdicts) {
    requireValue(typeof v.qualified === 'boolean', 'qualified');
    if (v.verdictId != null) alias(v.verdictId);
    if (v.attemptId != null) alias(v.attemptId);
    if (v.round != null) label(v.round, 'round');
    if (v.humanIntervention != null) {
      requireValue(typeof v.humanIntervention === 'boolean', 'humanIntervention');
    }
    if (v.humanReworkMinutes !== undefined) {
      if (v.humanReworkMinutes === null) {
        label(v.humanReworkUnknownReason, 'humanReworkUnknownReason');
      } else {
        integer(v.humanReworkMinutes);
      }
    }
  }
  for (const row of group.receipts) {
    alias(row.requestId);
    requireValue(['controller', 'worker'].includes(row.role), 'role');
    requireValue(['ok', 'failed', 'cancelled', 'no_receipt'].includes(row.status), 'status');
    if (row.attemptId != null) alias(row.attemptId);
    if (row.round != null) label(row.round, 'round');
    if (row.latencyMs != null) integer(row.latencyMs);
    for (const field of ['promptTokens', 'completionTokens', 'cachedTokens']) {
      if (row[field] != null) integer(row[field]);
    }
    if (row.expected != null) money(row.expected);
    const u = row.usage;
    if (u == null) continue;
    requireValue(typeof u === 'object' && !Array.isArray(u), 'usage');
    if (u.kind === 'unknown') {
      label(u.reason, 'reason');
    } else if (u.kind === 'none') {
      if (u.reason != null) label(u.reason, 'reason');
    } else {
      requireValue(['plan', 'estimate', 'simulated', 'logical'].includes(u.kind), 'usage kind');
      label(u.unit, 'unit');
      integer(u.amount);
    }
    if (u.heldUnknown != null) integer(u.heldUnknown);
  }
  for (const bill of group.bills) {
    requireValue(bill && typeof bill === 'object' && !Array.isArray(bill), 'bill');
    alias(bill.entryId);
    alias(bill.requestId);
    requireValue(['charge', 'refund'].includes(bill.kind), 'bill kind');
    if (bill.round != null) label(bill.round, 'round');
    if (bill.billingRound != null) label(bill.billingRound, 'billingRound');
    if (bill.refundOfEntryId != null) {
      requireValue(bill.kind === 'refund', 'refundOfEntryId');
      alias(bill.refundOfEntryId);
    }
    money(bill);
  }
  if (group.rework != null) {
    requireValue(Array.isArray(group.rework), 'rework');
    for (const row of group.rework) {
      requireValue(row && typeof row === 'object' && !Array.isArray(row), 'rework row');
      if (row.reworkId != null) alias(row.reworkId);
      label(row.taskId, 'taskId');
      requireValue(['rework', 'intervention', 'review', 'none'].includes(row.kind), 'rework kind');
      if (row.attempt != null) positiveInteger(row.attempt, 'attempt');
      if (row.minutes === null) label(row.unknownReason, 'unknownReason');
      else integer(row.minutes);
      if (row.round != null) label(row.round, 'round');
    }
  }
}

export function mergeGroupExports(batches) {
  requireValue(Array.isArray(batches) && batches.length > 0, 'batches');
  const first = batches[0];
  validate(first);
  const { strategy, origin } = first;
  let hasRework = first.rework != null;

  for (let i = 1; i < batches.length; i++) {
    const batch = batches[i];
    validate(batch);
    requireValue(batch.strategy === strategy, 'matching strategy');
    requireValue(batch.origin === origin, 'matching origin');
    if (batch.rework != null) hasRework = true;
  }

  function mergeArray(getter, cmp) {
    const byHash = new Map();
    for (const batch of batches) {
      const list = getter(batch);
      if (!list) continue;
      for (const item of list) {
        const canonical = canonicalize(item);
        const hash = sha256Hex(JSON.stringify(canonical));
        if (!byHash.has(hash)) byHash.set(hash, { row: canonical, hash });
      }
    }
    return [...byHash.values()].sort(cmp).map(x => x.row);
  }

  const tasks = mergeArray(
    b => b.tasks,
    (a, b) => cmpCodeUnit(a.row.taskId, b.row.taskId) || cmpCodeUnit(a.hash, b.hash),
  );
  const receipts = mergeArray(
    b => b.receipts,
    (a, b) => cmpCodeUnit(a.row.taskId, b.row.taskId)
      || (a.row.attempt - b.row.attempt)
      || cmpCodeUnit(a.row.requestId, b.row.requestId)
      || cmpCodeUnit(a.hash, b.hash),
  );
  const verdicts = mergeArray(
    b => b.verdicts,
    (a, b) => cmpCodeUnit(a.row.taskId, b.row.taskId)
      || (a.row.attempt - b.row.attempt)
      || cmpCodeUnit(a.hash, b.hash),
  );
  const bills = mergeArray(
    b => b.bills,
    (a, b) => cmpCodeUnit(a.row.requestId, b.row.requestId)
      || cmpCodeUnit(a.row.entryId, b.row.entryId)
      || cmpCodeUnit(a.hash, b.hash),
  );

  const merged = { strategy, origin, tasks, receipts, verdicts, bills };
  if (hasRework) {
    merged.rework = mergeArray(
      b => b.rework,
      (a, b) => cmpCodeUnit(a.row.taskId, b.row.taskId)
        || ((a.row.attempt ?? 0) - (b.row.attempt ?? 0))
        || cmpCodeUnit(a.row.reworkId ?? '', b.row.reworkId ?? '')
        || cmpCodeUnit(a.hash, b.hash),
    );
  }
  return merged;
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
  const tasks = index(group.tasks, t => t.taskId, 'task', issues);
  const requests = index(group.receipts, r => r.requestId, 'receipt', issues);
  const verdicts = index(group.verdicts, attemptKey, 'verdict', issues);
  const rework = index(
    group.rework ?? [],
    r => r.reworkId ?? computeCanonicalSha256(r),
    'rework',
    issues,
  );

  const attemptKeyToAttemptIds = new Map();
  const attemptIdToAttemptKeys = new Map();
  const attemptIds = new Set();
  const recordAttemptId = row => {
    if (!row || row.attemptId == null) return;
    const key = attemptKey(row);
    const id = row.attemptId;
    attemptIds.add(id);
    if (!attemptKeyToAttemptIds.has(key)) attemptKeyToAttemptIds.set(key, new Set());
    attemptKeyToAttemptIds.get(key).add(id);
    if (!attemptIdToAttemptKeys.has(id)) attemptIdToAttemptKeys.set(id, new Set());
    attemptIdToAttemptKeys.get(id).add(key);
  };
  for (const row of requests.values()) recordAttemptId(row);
  for (const row of verdicts.values()) recordAttemptId(row);
  for (const [key, ids] of attemptKeyToAttemptIds) {
    if (ids.size > 1) issues.push('attempt-id-conflict:' + key);
  }
  for (const [id, keys] of attemptIdToAttemptKeys) {
    if (keys.size > 1) issues.push('attempt-id-conflict:' + id);
  }

  const verdictIdToAttemptKeys = new Map();
  const verdictIds = new Set();
  for (const [key, row] of verdicts) {
    if (!row || row.verdictId == null) continue;
    const id = row.verdictId;
    verdictIds.add(id);
    if (!verdictIdToAttemptKeys.has(id)) verdictIdToAttemptKeys.set(id, new Set());
    verdictIdToAttemptKeys.get(id).add(key);
  }
  for (const [id, keys] of verdictIdToAttemptKeys) {
    if (keys.size > 1) issues.push('verdict-id-conflict:' + id);
  }

  return {
    strategy: group.strategy, origin: group.origin, issues, entries, disputed,
    tasks, requests, verdicts, rework, attemptIds, verdictIds,
  };
}

const criteria = ['summary', 'inputDigest', 'baseline', 'budget', 'budgetUnit', 'standard', 'window'];
const optionalCriteria = ['version', 'timeoutMs', 'maxRetries', 'verifier', 'split', 'orderRank'];
const manifestTaskFields = [
  'summary', 'inputDigest', 'baseline', 'version', 'window',
  'budget', 'budgetUnit', 'timeoutMs', 'maxRetries', 'verifier', 'split', 'orderRank',
];
const manifestSideFields = ['runOrder', 'cacheIsolationId', 'workdirIsolationId'];

function checkIsolation(left, right, field, kind, issues) {
  const present = [...left.tasks.values(), ...right.tasks.values()].some(t => t && t[field] != null);
  if (!present) return false;
  const seen = new Set();
  const reportedShared = new Set();
  for (const group of [left, right]) {
    for (const [taskId, task] of group.tasks) {
      if (!task) continue;
      const id = task[field];
      if (id == null) {
        issues.push('missing-' + kind + '-isolation:' + group.strategy + ':' + taskId);
      } else if (seen.has(id)) {
        if (!reportedShared.has(id)) {
          reportedShared.add(id);
          issues.push('shared-' + kind + '-isolation:' + id);
        }
      } else {
        seen.add(id);
      }
    }
  }
  return true;
}

function verifyManifest(left, right, manifest, issues) {
  const manifestIssues = [];
  if (!manifest || typeof manifest !== 'object' || Array.isArray(manifest)) {
    manifestIssues.push('manifest-digest-mismatch');
  } else {
    const { manifestDigest, ...manifestWithoutDigest } = manifest;
    let computed = null;
    try {
      computed = computeCanonicalSha256(manifestWithoutDigest);
    } catch {
      computed = null;
    }
    if (typeof manifestDigest !== 'string' || manifestDigest !== computed) {
      manifestIssues.push('manifest-digest-mismatch');
    }
    if (left.strategy !== manifest.controlStrategy || right.strategy !== manifest.treatmentStrategy) {
      manifestIssues.push('manifest-strategy-mismatch');
    }
    if (!Array.isArray(manifest.tasks) || !manifest.tasks.some(t => t && t.split === 'heldout')) {
      manifestIssues.push('no-heldout-tasks');
    }
    if (Array.isArray(manifest.tasks)) {
      const manifestTaskIds = new Set();
      for (const mt of manifest.tasks) {
        if (!mt || typeof mt.taskId !== 'string') continue;
        manifestTaskIds.add(mt.taskId);
        const lt = left.tasks.get(mt.taskId);
        const rt = right.tasks.get(mt.taskId);
        if (!lt || !rt) {
          const missing = [];
          if (!lt) missing.push('missing-control');
          if (!rt) missing.push('missing-treatment');
          manifestIssues.push('manifest-task-mismatch:' + mt.taskId + ':' + missing.join(','));
          continue;
        }
        const bad = [];
        for (const f of manifestTaskFields) {
          if (lt[f] !== mt[f] || rt[f] !== mt[f]) bad.push(f);
        }
        for (const f of manifestSideFields) {
          if (lt[f] !== mt.control?.[f]) bad.push('control.' + f);
          if (rt[f] !== mt.treatment?.[f]) bad.push('treatment.' + f);
        }
        if (bad.length) manifestIssues.push('manifest-task-mismatch:' + mt.taskId + ':' + bad.join(','));
      }
      for (const group of [left, right]) {
        for (const taskId of group.tasks.keys()) {
          if (!manifestTaskIds.has(taskId)) {
            manifestIssues.push('extra-task-not-in-manifest:' + group.strategy + ':' + taskId);
          }
        }
      }
    }
  }
  issues.push(...manifestIssues);
  return manifestIssues.length === 0;
}

function align(left, right, options = {}) {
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
    for (const key of optionalCriteria) {
      if ((a[key] != null || b[key] != null) && a[key] !== b[key]) mismatch.push(key);
    }
    if (mismatch.length) issues.push('unaligned:' + id + ':' + mismatch.join(','));
    else paired.push(id);
  }
  if (!paired.length) issues.push('no-pairs');

  let alternationChecked = false;
  let alternatingCounts = null;
  const hasRunOrder = [...left.tasks.values(), ...right.tasks.values()].some(t => t && t.runOrder != null);
  if (hasRunOrder) {
    alternationChecked = true;
    for (const id of paired) {
      const a = left.tasks.get(id);
      const b = right.tasks.get(id);
      const validPair = (a.runOrder === 1 && b.runOrder === 2) || (a.runOrder === 2 && b.runOrder === 1);
      if (!validPair) issues.push('order-not-paired:' + id);
    }
    const allHaveOrderRank = paired.every(id => left.tasks.get(id)?.orderRank != null);
    const orderedPaired = [...paired].sort((idA, idB) =>
      allHaveOrderRank
        ? (left.tasks.get(idA).orderRank - left.tasks.get(idB).orderRank) || cmpCodeUnit(idA, idB)
        : cmpCodeUnit(idA, idB),
    );
    let leftFirstCount = 0;
    let rightFirstCount = 0;
    let prevLeftFirst = null;
    let strictlyAlternates = true;
    for (const id of orderedPaired) {
      const leftFirst = left.tasks.get(id).runOrder === 1;
      if (leftFirst) leftFirstCount++;
      else rightFirstCount++;
      if (prevLeftFirst !== null && prevLeftFirst === leftFirst) strictlyAlternates = false;
      prevLeftFirst = leftFirst;
    }
    if (!strictlyAlternates || Math.abs(leftFirstCount - rightFirstCount) > 1) {
      issues.push('order-not-alternating');
    }
    alternatingCounts = { leftFirst: leftFirstCount, rightFirst: rightFirstCount };
  }

  const hasCache = checkIsolation(left, right, 'cacheIsolationId', 'cache', issues);
  const hasWorkdir = checkIsolation(left, right, 'workdirIsolationId', 'workdir', issues);
  const isolationChecked = hasCache || hasWorkdir;

  const manifestVerified = options?.manifest != null
    ? verifyManifest(left, right, options.manifest, issues)
    : false;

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
  for (const id of left.attemptIds) {
    if (right.attemptIds.has(id)) issues.push('shared-attempt-id:' + id);
  }
  for (const id of left.verdictIds) {
    if (right.verdictIds.has(id)) issues.push('shared-verdict-id:' + id);
  }
  paired.sort(cmpCodeUnit);
  return {
    paired,
    issues: uniqueSorted(issues),
    alternationChecked,
    alternatingCounts,
    isolationChecked,
    manifestVerified,
  };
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
  for (const [id, task] of tasks) {
    if (!counts.has(id)) issues.push('missing-receipt:' + id);
    else {
      if (counts.get(id) !== last.get(id)) issues.push('missing-attempt:' + id);
      if (task?.maxRetries != null && counts.get(id) - 1 > task.maxRetries) {
        issues.push('max-retries-exceeded:' + id);
      }
    }
  }
  for (const [key, verdict] of verdicts) {
    if (!attempts.has(key)) issues.push('orphan-verdict:' + key);
    else if (verdict?.qualified) {
      if (!attempts.get(key)) issues.push('invalid-delivery:' + key);
      else if (tasks.get(verdict.taskId)) passed.add(verdict.taskId);
    }
  }
  if (!passed.size) issues.push('zero-deliveries');
  return [...passed].sort(cmpCodeUnit);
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
  for (const list of byRequest.values()) {
    list.sort((a, b) => cmpCodeUnit(a.entryId, b.entryId));
  }
  return byRequest;
}

function add(totals, unit, amount) {
  totals.set(unit, integer((totals.get(unit) ?? 0) + amount));
}

function reconcile(row, bills, totals, grossTotals, refundTotals, disputed, entries) {
  const issues = disputed ? ['disputed-entry'] : [];
  const charges = new Map();
  const refunds = new Map();
  const receiptRound = row.round ?? null;
  const roundSet = new Set();
  if (receiptRound !== null) roundSet.add(receiptRound);
  let crossRoundBills = 0;
  let debits = 0;
  for (const bill of bills) {
    const billRound = bill.billingRound ?? bill.round ?? null;
    if (billRound !== null) {
      roundSet.add(billRound);
      if (receiptRound !== null && billRound !== receiptRound) {
        crossRoundBills++;
      }
    }
    if (bill.source !== 'invoice' || bill.confirmed !== true) {
      issues.push('untrusted-or-pending:' + bill.entryId);
      continue;
    }
    if (bill.kind === 'charge') {
      debits++;
      add(charges, bill.currency, bill.minor);
    } else {
      if (bill.refundOfEntryId != null) {
        const target = entries.get(bill.refundOfEntryId);
        const validTarget = Boolean(
          target
          && target.source === 'invoice'
          && target.confirmed === true
          && target.kind === 'charge'
          && target.requestId === row.requestId,
        );
        if (!validTarget) {
          issues.push('orphan-refund-target:' + bill.entryId);
          continue;
        }
      }
      add(refunds, bill.currency, bill.minor);
    }
  }
  if (!debits) issues.push('missing-charge');
  if (debits > 1) issues.push('multiple-charges');
  for (const [unit, amount] of refunds) {
    if (!charges.has(unit) || amount > charges.get(unit)) issues.push('excess-refund:' + unit);
  }
  for (const [unit, amount] of charges) {
    const refund = refunds.get(unit) ?? 0;
    if (refund <= amount) {
      add(totals, unit, amount - refund);
      add(grossTotals, unit, amount);
      add(refundTotals, unit, refund);
    }
  }
  const sortedIssues = uniqueSorted(issues);
  const [currency] = charges.keys();
  if (row.expected && (currency !== row.expected.currency || charges.get(currency) !== row.expected.minor)) {
    sortedIssues.push('amount-mismatch');
    sortedIssues.sort(cmpCodeUnit);
  }
  const finalIssues = uniqueSorted(sortedIssues);
  const netMinor = finalIssues.length ? null : charges.get(currency) - (refunds.get(currency) ?? 0);
  const chargesObj = sortedObjectFromMap(charges);
  const refundsObj = sortedObjectFromMap(refunds);
  const call = {
    ...canonicalize(row),
    retry: row.attempt > 1,
    attemptId: row.attemptId ?? null,
    round: receiptRound,
    latencyMs: row.latencyMs ?? null,
    unreceipted: row.status === 'no_receipt',
    crossRoundReconciled: crossRoundBills > 0,
    rounds: [...roundSet].sort(cmpCodeUnit),
    usage: canonicalize(row.usage ?? { kind: 'unknown', reason: 'not-reported' }),
    entries: bills.map(b => b.entryId).sort(cmpCodeUnit),
    charges: chargesObj,
    refunds: refundsObj,
    grossChargeMinor: { ...chargesObj },
    confirmedRefundMinor: { ...refundsObj },
    netMinor,
    issues: finalIssues,
  };
  return { call, crossRoundBills, netCurrency: netMinor !== null ? currency : null };
}

function summarizeGroup(group, aligned, pairedSet = null) {
  const { strategy, origin, issues, requests, tasks, verdicts, entries, rework } = group;
  const rows = [...requests.values()]
    .filter(Boolean)
    .sort((a, b) => cmpCodeUnit(a.taskId, b.taskId)
      || (a.attempt - b.attempt)
      || cmpCodeUnit(a.requestId, b.requestId));
  const qualifiedTasks = deliveries(group, rows);
  const qualified = qualifiedTasks.length;
  const bills = invoices(group);
  const totals = new Map();
  const grossTotals = new Map();
  const refundTotals = new Map();
  const firstPassSuccessMap = new Map();
  const retrySuccessMap = new Map();
  const failedAndCancelledMap = new Map();
  const units = { plan: new Map(), estimate: new Map(), simulated: new Map() };
  const logicalUnitsMap = new Map();
  const heldUnknownMap = new Map();
  let crossRoundBillCount = 0;

  const calls = rows.map(row => {
    const { call, crossRoundBills, netCurrency } = reconcile(
      row,
      bills.get(row.requestId) ?? [],
      totals,
      grossTotals,
      refundTotals,
      group.disputed.has(row.requestId),
      entries,
    );
    crossRoundBillCount += crossRoundBills;
    if (call.unreceipted) issues.push('unreceipted-call:' + row.requestId);
    for (const issue of call.issues) issues.push(issue + ':' + row.requestId);
    const u = call.usage;
    if (u.kind === 'plan' || u.kind === 'estimate' || u.kind === 'simulated') {
      add(units[u.kind], u.unit, u.amount);
    } else if (u.kind === 'logical') {
      add(logicalUnitsMap, u.unit, u.amount);
    }
    if (u.heldUnknown != null) {
      add(heldUnknownMap, u.unit ?? 'unknown', u.heldUnknown);
    }
    if (call.netMinor !== null && netCurrency !== null) {
      const verdict = verdicts.get(attemptKey(call));
      const verdictQualifiedForAttempt = Boolean(verdict && verdict.qualified === true);
      if (call.status !== 'ok' || !verdictQualifiedForAttempt) {
        add(failedAndCancelledMap, netCurrency, call.netMinor);
      } else if (call.attempt > 1) {
        add(retrySuccessMap, netCurrency, call.netMinor);
      } else {
        add(firstPassSuccessMap, netCurrency, call.netMinor);
      }
    }
    return call;
  });

  const usage = {
    plan: sortedObjectFromMap(units.plan),
    estimate: sortedObjectFromMap(units.estimate),
    simulated: sortedObjectFromMap(units.simulated),
  };
  const coverage = { matched: calls.filter(c => c.netMinor !== null).length, total: requests.size };
  if (totals.size > 1) issues.push('mixed-currency');
  const finalIssues = uniqueSorted(issues);
  const knownMinor = sortedObjectFromMap(totals);
  const [currency] = Object.keys(knownMinor);
  const unitCost = aligned && currency && finalIssues.length === 0
    ? { currency, minor: knownMinor[currency], deliveries: qualified } : null;

  const taskRows = [...tasks.values()]
    .filter(Boolean)
    .map(canonicalize)
    .sort((a, b) => cmpCodeUnit(a.taskId, b.taskId));
  const verdictRows = [...verdicts.values()]
    .filter(Boolean)
    .map(canonicalize)
    .sort((a, b) => cmpCodeUnit(a.taskId, b.taskId) || (a.attempt - b.attempt));
  const reworkRows = [...rework.values()].filter(Boolean);

  const failedAndRetryMap = new Map();
  for (const [unit, amount] of failedAndCancelledMap) add(failedAndRetryMap, unit, amount);
  for (const [unit, amount] of retrySuccessMap) add(failedAndRetryMap, unit, amount);

  const billingPartialPrefixes = [
    'bill-conflict:', 'orphan-bill:', 'missing-charge:', 'multiple-charges:',
    'untrusted-or-pending:', 'excess-refund:', 'orphan-refund-target:',
    'amount-mismatch:', 'disputed-entry:',
  ];
  const partialData = calls.some(c => c.netMinor === null)
    || finalIssues.some(i => billingPartialPrefixes.some(p => i.startsWith(p)));

  let totalMinutes = 0;
  let reworkEvents = 0;
  const reworkTasksSet = new Set();
  const unknownTasksSet = new Set();

  for (const v of verdictRows) {
    if (v.humanReworkMinutes !== undefined) {
      if (v.humanReworkMinutes === null) {
        unknownTasksSet.add(v.taskId);
        reworkEvents++;
      } else {
        totalMinutes = integer(totalMinutes + v.humanReworkMinutes);
        if (v.humanReworkMinutes > 0) {
          reworkTasksSet.add(v.taskId);
          reworkEvents++;
        } else if (v.humanIntervention === true) {
          reworkEvents++;
        }
      }
    } else if (v.humanIntervention === true) {
      reworkEvents++;
    }
  }

  for (const r of reworkRows) {
    if (r.minutes === null) {
      unknownTasksSet.add(r.taskId);
      if (r.kind !== 'none') reworkEvents++;
    } else {
      totalMinutes = integer(totalMinutes + r.minutes);
      if (r.minutes > 0) {
        reworkTasksSet.add(r.taskId);
        if (r.kind !== 'none') reworkEvents++;
      }
    }
  }

  const costDimensions = {
    actualMoney: {
      knownNetMinor: { ...knownMinor },
      grossChargeMinor: sortedObjectFromMap(grossTotals),
      confirmedRefundMinor: sortedObjectFromMap(refundTotals),
      failedAndCancelledKnownMinor: sortedObjectFromMap(failedAndCancelledMap),
      retrySuccessKnownMinor: sortedObjectFromMap(retrySuccessMap),
      firstPassSuccessKnownMinor: sortedObjectFromMap(firstPassSuccessMap),
      failedAndRetryKnownMinor: sortedObjectFromMap(failedAndRetryMap),
      unknownRequests: calls.filter(c => c.netMinor === null).length,
      partialData,
    },
    logicalUnits: {
      simulated: { ...usage.simulated },
      estimate: { ...usage.estimate },
      logical: sortedObjectFromMap(logicalUnitsMap),
      heldUnknown: sortedObjectFromMap(heldUnknownMap),
    },
    subscriptionQuota: {
      plan: { ...usage.plan },
    },
    humanMinutes: {
      totalMinutes,
      reworkTasks: [...reworkTasksSet].sort(cmpCodeUnit),
      reworkEvents,
      unknownTasks: [...unknownTasksSet].sort(cmpCodeUnit),
    },
    conversionPolicy: 'strictly_separated_no_conversion',
  };

  const qualifiedTaskSet = new Set(qualifiedTasks);
  const callsByTask = new Map();
  for (const c of calls) {
    if (!callsByTask.has(c.taskId)) callsByTask.set(c.taskId, []);
    callsByTask.get(c.taskId).push(c);
  }
  const verdictsByTask = new Map();
  for (const v of verdictRows) {
    if (!verdictsByTask.has(v.taskId)) verdictsByTask.set(v.taskId, []);
    verdictsByTask.get(v.taskId).push(v);
  }
  const reworkByTask = new Map();
  for (const r of reworkRows) {
    if (!reworkByTask.has(r.taskId)) reworkByTask.set(r.taskId, []);
    reworkByTask.get(r.taskId).push(r);
  }

  const taskBreakdown = taskRows.map(task => {
    const taskId = task.taskId;
    const taskCalls = callsByTask.get(taskId) ?? [];
    const taskVerdicts = verdictsByTask.get(taskId) ?? [];
    const taskRework = reworkByTask.get(taskId) ?? [];
    const taskQualified = qualifiedTaskSet.has(taskId);
    const attemptNums = new Set(taskCalls.map(c => c.attempt));
    const attempts = attemptNums.size;
    const retries = Math.max(0, attempts - 1);
    const callCount = taskCalls.length;

    const firstAttemptVerdict = verdicts.get(attemptKey({ taskId, attempt: 1 }));
    const firstPassOk = taskQualified
      && taskCalls.some(c => c.attempt === 1 && c.status === 'ok')
      && Boolean(firstAttemptVerdict && firstAttemptVerdict.qualified === true);

    let outcome;
    if (firstPassOk) outcome = 'qualified_first_pass';
    else if (taskQualified) outcome = 'qualified_after_retry';
    else if (callCount === 0) outcome = 'no_receipt_record';
    else if (taskCalls.some(c => c.status === 'no_receipt')) outcome = 'unreceipted';
    else if (taskCalls.some(c => c.status === 'cancelled') && !taskCalls.some(c => c.status === 'ok')) outcome = 'cancelled';
    else outcome = 'failed';

    let taskLatencyMs = null;
    if (task.endToEndLatencyMs != null) {
      taskLatencyMs = task.endToEndLatencyMs;
    } else if (callCount > 0 && taskCalls.every(c => c.latencyMs != null)) {
      taskLatencyMs = taskCalls.reduce((sum, c) => integer(sum + c.latencyMs), 0);
    }

    const tKnownNet = new Map();
    const tGross = new Map();
    const tRefund = new Map();
    const tFailedMinor = new Map();
    const tSuccessMinor = new Map();
    const tUnits = { plan: new Map(), estimate: new Map(), simulated: new Map() };
    const tLogical = new Map();
    const tHeldUnknown = new Map();
    const tRounds = new Set();
    const tIssues = [];
    const tEntryIds = [];
    let coverageMatched = 0;

    for (const c of taskCalls) {
      for (const r of c.rounds) tRounds.add(r);
      for (const e of c.entries) tEntryIds.push(e);
      if (c.unreceipted) tIssues.push('unreceipted-call:' + c.requestId);
      for (const iss of c.issues) tIssues.push(iss + ':' + c.requestId);

      for (const [unit, amount] of Object.entries(c.grossChargeMinor)) {
        const ref = c.confirmedRefundMinor[unit] ?? 0;
        if (ref <= amount) {
          add(tKnownNet, unit, amount - ref);
          add(tGross, unit, amount);
          add(tRefund, unit, ref);
        }
      }

      if (c.netMinor !== null) {
        coverageMatched++;
        const netCur = Object.keys(c.charges)[0] ?? null;
        if (netCur !== null) {
          const verdict = verdicts.get(attemptKey(c));
          const verdictQualified = Boolean(verdict && verdict.qualified === true);
          if (c.status !== 'ok' || !verdictQualified) {
            add(tFailedMinor, netCur, c.netMinor);
          } else {
            add(tSuccessMinor, netCur, c.netMinor);
          }
        }
      }

      const u = c.usage;
      if (u.kind === 'plan' || u.kind === 'estimate' || u.kind === 'simulated') {
        add(tUnits[u.kind], u.unit, u.amount);
      } else if (u.kind === 'logical') {
        add(tLogical, u.unit, u.amount);
      }
      if (u.heldUnknown != null) {
        add(tHeldUnknown, u.unit ?? 'unknown', u.heldUnknown);
      }
    }

    let reworkSum = null;
    let reworkUnknown = false;
    for (const v of taskVerdicts) {
      if (v.round != null) tRounds.add(v.round);
      if (v.humanReworkMinutes !== undefined) {
        if (v.humanReworkMinutes === null) reworkUnknown = true;
        else reworkSum = integer((reworkSum ?? 0) + v.humanReworkMinutes);
      }
    }
    for (const r of taskRework) {
      if (r.round != null) tRounds.add(r.round);
      if (r.minutes === null) reworkUnknown = true;
      else reworkSum = integer((reworkSum ?? 0) + r.minutes);
    }

    const attemptKeyPrefix = '[' + JSON.stringify(taskId) + ',';
    for (const iss of finalIssues) {
      const colonIdx = iss.indexOf(':');
      if (colonIdx === -1) continue;
      const code = iss.slice(0, colonIdx);
      const target = iss.slice(colonIdx + 1);
      if (
        ((code === 'missing-receipt' || code === 'missing-attempt' || code === 'max-retries-exceeded') && target === taskId)
        || ((code === 'missing-verdict' || code === 'orphan-verdict' || code === 'invalid-delivery' || code === 'attempt-id-conflict')
          && target.startsWith(attemptKeyPrefix))
      ) {
        tIssues.push(iss);
      }
    }

    return {
      taskId,
      split: task.split ?? null,
      orderRank: task.orderRank ?? null,
      runOrder: task.runOrder ?? null,
      qualified: taskQualified,
      outcome,
      attempts,
      retries,
      callCount,
      latencyMs: taskLatencyMs,
      knownNetMinor: sortedObjectFromMap(tKnownNet),
      grossChargeMinor: sortedObjectFromMap(tGross),
      confirmedRefundMinor: sortedObjectFromMap(tRefund),
      failedAttemptMinor: sortedObjectFromMap(tFailedMinor),
      successfulAttemptMinor: sortedObjectFromMap(tSuccessMinor),
      coverageMatched,
      coverageTotal: callCount,
      reworkMinutes: reworkSum,
      reworkUnknown,
      logicalUnits: {
        simulated: sortedObjectFromMap(tUnits.simulated),
        estimate: sortedObjectFromMap(tUnits.estimate),
        logical: sortedObjectFromMap(tLogical),
        heldUnknown: sortedObjectFromMap(tHeldUnknown),
      },
      subscriptionQuota: {
        plan: sortedObjectFromMap(tUnits.plan),
      },
      rounds: [...tRounds].sort(cmpCodeUnit),
      issues: uniqueSorted(tIssues),
      requestIds: uniqueSorted(taskCalls.map(c => c.requestId)),
      entryIds: uniqueSorted(tEntryIds),
    };
  });

  const metrics = {
    taskCount: taskBreakdown.length,
    pairedTaskCount: pairedSet ? taskBreakdown.filter(t => pairedSet.has(t.taskId)).length : 0,
    qualified,
    qualifiedRatePct: roundPct(qualified, taskBreakdown.length),
    firstPassQualified: taskBreakdown.filter(t => t.outcome === 'qualified_first_pass').length,
    retryQualified: taskBreakdown.filter(t => t.outcome === 'qualified_after_retry').length,
    failedTasks: taskBreakdown.filter(t => t.outcome === 'failed' || t.outcome === 'no_receipt_record').length,
    cancelledTasks: taskBreakdown.filter(t => t.outcome === 'cancelled').length,
    unreceiptedTasks: taskBreakdown.filter(t => t.outcome === 'unreceipted').length,
    attemptCount: taskBreakdown.reduce((s, t) => s + t.attempts, 0),
    callCount: calls.length,
    retryCount: taskBreakdown.reduce((s, t) => s + t.retries, 0),
    retryCallCount: calls.filter(c => c.retry).length,
    unreceiptedCalls: calls.filter(c => c.unreceipted).length,
    crossRoundBillCount,
  };

  const reworkSummary = {
    tasksWithRework: costDimensions.humanMinutes.reworkTasks.length,
    totalEvents: costDimensions.humanMinutes.reworkEvents,
    totalMinutes: costDimensions.humanMinutes.totalMinutes,
    unknownMinutesTasks: costDimensions.humanMinutes.unknownTasks,
  };

  const observedLatencies = taskBreakdown.filter(t => t.latencyMs != null).map(t => t.latencyMs);
  const qualifiedLatencies = taskBreakdown.filter(t => t.qualified && t.latencyMs != null).map(t => t.latencyMs);
  const latencyMs = {
    basis: 'endToEndLatencyMs_or_sum_of_call_latencies',
    observedTasks: observedLatencies.length,
    missingTasks: taskBreakdown.length - observedLatencies.length,
    p50Ms: nearestRankPercentile(observedLatencies, 50),
    p95Ms: nearestRankPercentile(observedLatencies, 95),
    qualifiedP50Ms: nearestRankPercentile(qualifiedLatencies, 50),
    qualifiedP95Ms: nearestRankPercentile(qualifiedLatencies, 95),
  };

  const unmatchedReasonsMap = new Map();
  for (const c of calls) {
    if (c.netMinor === null) {
      for (const iss of c.issues) {
        const code = iss.split(':')[0];
        unmatchedReasonsMap.set(code, (unmatchedReasonsMap.get(code) ?? 0) + 1);
      }
    }
  }
  for (const iss of finalIssues) {
    const code = iss.split(':')[0];
    if (code === 'bill-conflict' || code === 'orphan-bill') {
      unmatchedReasonsMap.set(code, (unmatchedReasonsMap.get(code) ?? 0) + 1);
    }
  }
  const coverageDetail = {
    matched: coverage.matched,
    total: coverage.total,
    pct: roundPct(coverage.matched, coverage.total),
    unmatchedCount: coverage.total - coverage.matched,
    unmatchedReasons: sortedObjectFromMap(unmatchedReasonsMap),
    partialData,
    dataCompleteness: coverage.total === 0
      ? 'unknown'
      : (partialData || coverage.matched < coverage.total ? 'partial' : 'complete'),
  };

  let costPerQualifiedDelivery;
  if (qualified === 0) {
    costPerQualifiedDelivery = {
      status: 'not_computable',
      label: '不可计算',
      reason: 'zero_qualified_deliveries',
      numeratorMinor: { ...knownMinor },
      denominatorDeliveries: 0,
      partialData,
    };
  } else if (partialData || !aligned || finalIssues.length > 0 || Object.keys(knownMinor).length !== 1) {
    const reason = partialData
      ? 'partial_billing_data'
      : Object.keys(knownMinor).length === 0
        ? 'missing_billing_data'
        : Object.keys(knownMinor).length > 1
          ? 'mixed_currency'
          : !aligned
            ? 'unaligned_groups'
            : 'group_issues_present';
    costPerQualifiedDelivery = {
      status: 'partial_not_comparable',
      label: '部分数据（不可宣称完整节省）',
      reason,
      knownNumeratorMinor: { ...knownMinor },
      denominatorDeliveries: qualified,
      partialData: true,
    };
  } else {
    const minor = knownMinor[currency];
    costPerQualifiedDelivery = {
      status: 'verified',
      label: currency + ' ' + minor + '/' + qualified,
      currency,
      numeratorMinor: minor,
      denominatorDeliveries: qualified,
      exactRatio: minor + '/' + qualified,
      decimalApprox: Math.round((minor * 10000) / qualified) / 10000,
      failedAndRetryIncludedMinor: costDimensions.actualMoney.failedAndRetryKnownMinor[currency] ?? 0,
      partialData: false,
    };
  }

  return {
    strategy, origin, basis: 'confirmed independent invoice debits minus confirmed refunds',
    tasks: taskRows, verdicts: verdictRows,
    calls, coverage, usage, knownMinor,
    unknownUsage: calls
      .filter(c => c.usage.kind === 'unknown' || c.usage.kind === 'none')
      .map(c => c.requestId)
      .sort(cmpCodeUnit),
    qualifiedTasks, qualified, unitCost, issues: finalIssues,
    crossRoundBillCount,
    costDimensions,
    taskBreakdown,
    metrics,
    reworkSummary,
    latencyMs,
    coverageDetail,
    costPerQualifiedDelivery,
  };
}

function taskAlignmentIssues(taskId, issues, leftStrategy, rightStrategy) {
  const out = [];
  for (const iss of issues) {
    if (
      iss === 'missing-task:' + leftStrategy + ':' + taskId
      || iss === 'missing-task:' + rightStrategy + ':' + taskId
      || iss.startsWith('unaligned:' + taskId + ':')
      || iss === 'order-not-paired:' + taskId
      || iss === 'missing-cache-isolation:' + leftStrategy + ':' + taskId
      || iss === 'missing-cache-isolation:' + rightStrategy + ':' + taskId
      || iss === 'missing-workdir-isolation:' + leftStrategy + ':' + taskId
      || iss === 'missing-workdir-isolation:' + rightStrategy + ':' + taskId
      || iss.startsWith('manifest-task-mismatch:' + taskId + ':')
      || iss === 'extra-task-not-in-manifest:' + leftStrategy + ':' + taskId
      || iss === 'extra-task-not-in-manifest:' + rightStrategy + ':' + taskId
    ) {
      out.push(iss);
    }
  }
  return uniqueSorted(out);
}

function evaluateGuardrailsAndConclusion(left, right, comparable, finalIssues, sampleCounts) {
  const partialBillingBlocked = Boolean(
    !comparable
    || left.coverageDetail.partialData
    || right.coverageDetail.partialData
    || left.coverageDetail.dataCompleteness !== 'complete'
    || right.coverageDetail.dataCompleteness !== 'complete',
  );

  const blockedReasons = [];

  const leftCurrencies = Object.keys(left.knownMinor);
  const rightCurrencies = Object.keys(right.knownMinor);
  const sharedCurrency = (
    left.unitCost && right.unitCost && left.unitCost.currency === right.unitCost.currency
      ? left.unitCost.currency
      : (leftCurrencies.length === 1 && rightCurrencies.length === 1 && leftCurrencies[0] === rightCurrencies[0]
        ? leftCurrencies[0]
        : null)
  );

  const canEvaluateNaive = Boolean(
    sharedCurrency !== null
    && left.qualified > 0
    && right.qualified > 0
    && !left.coverageDetail.partialData
    && !right.coverageDetail.partialData,
  );

  let naiveSuccessOnlyFallacy;
  if (canEvaluateNaive) {
    const cur = sharedCurrency;
    const leftSuccessMinor = BigInt(left.costDimensions.actualMoney.firstPassSuccessKnownMinor[cur] ?? 0)
      + BigInt(left.costDimensions.actualMoney.retrySuccessKnownMinor[cur] ?? 0);
    const rightSuccessMinor = BigInt(right.costDimensions.actualMoney.firstPassSuccessKnownMinor[cur] ?? 0)
      + BigInt(right.costDimensions.actualMoney.retrySuccessKnownMinor[cur] ?? 0);
    const leftTotalMinor = BigInt(left.knownMinor[cur] ?? 0);
    const rightTotalMinor = BigInt(right.knownMinor[cur] ?? 0);
    const leftDeliv = BigInt(left.qualified);
    const rightDeliv = BigInt(right.qualified);

    const successOnlyAppearsCheaper = (rightSuccessMinor * leftDeliv) < (leftSuccessMinor * rightDeliv);
    const fullCostNotCheaper = (rightTotalMinor * leftDeliv) >= (leftTotalMinor * rightDeliv);
    const detected = successOnlyAppearsCheaper && fullCostNotCheaper;

    naiveSuccessOnlyFallacy = {
      detected,
      currency: cur,
      successOnlyAppearsCheaper,
      fullCostNotCheaper,
      leftSuccessOnlyRatio: `${leftSuccessMinor}/${leftDeliv}`,
      rightSuccessOnlyRatio: `${rightSuccessMinor}/${rightDeliv}`,
      leftFullRatio: `${leftTotalMinor}/${leftDeliv}`,
      rightFullRatio: `${rightTotalMinor}/${rightDeliv}`,
      failedAndRetryIncluded: {
        leftMinor: left.costDimensions.actualMoney.failedAndRetryKnownMinor[cur] ?? 0,
        rightMinor: right.costDimensions.actualMoney.failedAndRetryKnownMinor[cur] ?? 0,
      },
    };
    if (detected) blockedReasons.push('failed_and_retry_cost_reverses_advantage');
  } else {
    naiveSuccessOnlyFallacy = {
      detected: false,
      currency: sharedCurrency,
      successOnlyAppearsCheaper: false,
      fullCostNotCheaper: false,
      leftSuccessOnlyRatio: null,
      rightSuccessOnlyRatio: null,
      leftFullRatio: null,
      rightFullRatio: null,
      failedAndRetryIncluded: {
        leftMinor: sharedCurrency ? (left.costDimensions.actualMoney.failedAndRetryKnownMinor[sharedCurrency] ?? 0) : 0,
        rightMinor: sharedCurrency ? (right.costDimensions.actualMoney.failedAndRetryKnownMinor[sharedCurrency] ?? 0) : 0,
      },
    };
  }

  const sameCurComplete = Boolean(
    sharedCurrency !== null
    && left.coverage.total > 0
    && right.coverage.total > 0
    && left.coverageDetail.matched === left.coverageDetail.total
    && right.coverageDetail.matched === right.coverageDetail.total
    && !left.coverageDetail.partialData
    && !right.coverageDetail.partialData,
  );

  let lowerDeliveryTotalPriceTrap;
  if (sameCurComplete) {
    const cur = sharedCurrency;
    const leftTotalMinor = BigInt(left.knownMinor[cur] ?? 0);
    const rightTotalMinor = BigInt(right.knownMinor[cur] ?? 0);
    const totalSpendLower = rightTotalMinor < leftTotalMinor;
    const fewerQualifiedDeliveries = right.qualified < left.qualified;
    const detected = totalSpendLower && fewerQualifiedDeliveries;
    const unitCostLowerDespiteFewerDeliveries = right.qualified > 0
      && left.qualified > 0
      && (rightTotalMinor * BigInt(left.qualified) < leftTotalMinor * BigInt(right.qualified));

    lowerDeliveryTotalPriceTrap = {
      detected,
      currency: cur,
      totalSpendLower,
      fewerQualifiedDeliveries,
      totalSpendDeltaMinor: Number(rightTotalMinor - leftTotalMinor),
      deliveryDelta: right.qualified - left.qualified,
      leftTotalMinor: Number(leftTotalMinor),
      rightTotalMinor: Number(rightTotalMinor),
      leftDeliveries: left.qualified,
      rightDeliveries: right.qualified,
      unitCostLowerDespiteFewerDeliveries,
    };
    if (detected) {
      blockedReasons.push('lower_total_spend_from_fewer_deliveries');
      blockedReasons.push('lower_qualified_delivery_count');
    }
  } else {
    lowerDeliveryTotalPriceTrap = {
      detected: false,
      currency: null,
      totalSpendLower: false,
      fewerQualifiedDeliveries: right.qualified < left.qualified,
      totalSpendDeltaMinor: null,
      deliveryDelta: right.qualified - left.qualified,
      leftTotalMinor: null,
      rightTotalMinor: null,
      leftDeliveries: left.qualified,
      rightDeliveries: right.qualified,
      unitCostLowerDespiteFewerDeliveries: false,
    };
  }

  if (right.qualified < left.qualified) {
    blockedReasons.push('lower_qualified_delivery_count');
  }
  if (partialBillingBlocked) {
    blockedReasons.push('partial_or_unaligned_billing');
  }

  const realDataAvailable = Boolean(
    left.origin === 'observed'
    && right.origin === 'observed'
    && sampleCounts.observedPairs > 0,
  );

  const treatmentCostAdvantage = Boolean(
    comparable
    && !partialBillingBlocked
    && !naiveSuccessOnlyFallacy.detected
    && !lowerDeliveryTotalPriceTrap.detected
    && right.qualified >= left.qualified
    && left.unitCost
    && right.unitCost
    && left.unitCost.currency === right.unitCost.currency
    && (BigInt(right.unitCost.minor) * BigInt(left.unitCost.deliveries)
      < BigInt(left.unitCost.minor) * BigInt(right.unitCost.deliveries)),
  );

  if (!realDataAvailable && left.origin === 'synthetic' && right.origin === 'synthetic') {
    blockedReasons.push('synthetic_data_only');
  }
  if (!realDataAvailable && (left.origin === 'observed' || right.origin === 'observed')) {
    blockedReasons.push('no_observed_paired_tasks');
  }

  const savingsClaimAllowed = Boolean(realDataAvailable && treatmentCostAdvantage);

  let realBenefitStatus;
  if (!comparable || partialBillingBlocked || sampleCounts.totalPaired === 0) {
    realBenefitStatus = 'unverified_partial_or_invalid_data';
  } else if (!realDataAvailable) {
    realBenefitStatus = 'unverified_synthetic_only';
  } else if (treatmentCostAdvantage) {
    realBenefitStatus = 'verified_treatment_advantage';
  } else {
    realBenefitStatus = 'verified_no_advantage_or_regression';
  }

  const sortedReasons = uniqueSorted(blockedReasons);
  return {
    guardrails: {
      naiveSuccessOnlyFallacy,
      lowerDeliveryTotalPriceTrap,
      partialBillingBlocked,
      blockedReasons: sortedReasons,
    },
    conclusion: {
      toolStatus: 'verified',
      realDataAvailable,
      realBenefitStatus,
      treatmentCostAdvantage,
      savingsClaimAllowed,
      blockedReasons: sortedReasons,
    },
  };
}

export function audit(left, right, options = {}) {
  const inputs = [prepare(left), prepare(right)];
  const {
    paired, issues, alternationChecked, alternatingCounts, isolationChecked, manifestVerified,
  } = align(...inputs, options);
  const pairedSet = new Set(paired);
  const groups = inputs.map(g => summarizeGroup(g, issues.length === 0, pairedSet));
  const [a, b] = groups.map(g => g.unitCost);
  if (a && b && a.currency !== b.currency) issues.push('different-currency');
  const finalIssues = uniqueSorted(issues);
  let heldoutPairs = 0;
  let tuningPairs = 0;
  let unspecifiedSplitPairs = 0;
  for (const id of paired) {
    const split = inputs[0].tasks.get(id)?.split;
    if (split === 'heldout') heldoutPairs++;
    else if (split === 'tuning') tuningPairs++;
    else unspecifiedSplitPairs++;
  }
  const sampleCounts = {
    totalPaired: paired.length,
    syntheticPairs: inputs[0].origin === 'synthetic' && inputs[1].origin === 'synthetic' ? paired.length : 0,
    observedPairs: inputs[0].origin === 'observed' && inputs[1].origin === 'observed' ? paired.length : 0,
    heldoutPairs,
    tuningPairs,
    unspecifiedSplitPairs,
  };
  const protocol = {
    controlStrategy: inputs[0].strategy,
    treatmentStrategy: inputs[1].strategy,
    alternationChecked,
    alternatingCounts,
    isolationChecked,
    manifestVerified,
    manifestDigest: options?.manifest?.manifestDigest ?? null,
  };

  const leftBreakdownMap = new Map(groups[0].taskBreakdown.map(t => [t.taskId, t]));
  const rightBreakdownMap = new Map(groups[1].taskBreakdown.map(t => [t.taskId, t]));
  const allTaskIds = uniqueSorted([...inputs[0].tasks.keys(), ...inputs[1].tasks.keys()]);

  const pairedTasks = allTaskIds.map(taskId => {
    const l = leftBreakdownMap.get(taskId) ?? null;
    const r = rightBreakdownMap.get(taskId) ?? null;
    const alignmentIssues = taskAlignmentIssues(taskId, finalIssues, groups[0].strategy, groups[1].strategy);
    const taskAligned = pairedSet.has(taskId) && alignmentIssues.length === 0;
    const split = l?.split ?? r?.split ?? null;
    const orderRank = l?.orderRank ?? r?.orderRank ?? null;
    let firstGroup = null;
    if (l?.runOrder === 1 && r?.runOrder === 2) firstGroup = groups[0].strategy;
    else if (r?.runOrder === 1 && l?.runOrder === 2) firstGroup = groups[1].strategy;

    let qualifiedWinner;
    if (!l || !r) qualifiedWinner = 'unavailable';
    else if (l.qualified && !r.qualified) qualifiedWinner = 'left';
    else if (!l.qualified && r.qualified) qualifiedWinner = 'right';
    else if (l.qualified && r.qualified) qualifiedWinner = 'tie';
    else qualifiedWinner = 'both_unqualified';

    let costWinner;
    let netMinorDelta = null;
    const leftComplete = Boolean(l && l.coverageTotal > 0 && l.coverageMatched === l.coverageTotal);
    const rightComplete = Boolean(r && r.coverageTotal > 0 && r.coverageMatched === r.coverageTotal);
    const leftCurrencies = l ? Object.keys(l.knownNetMinor) : [];
    const rightCurrencies = r ? Object.keys(r.knownNetMinor) : [];
    const sameSingleCurrency = leftComplete && rightComplete
      && leftCurrencies.length === 1 && rightCurrencies.length === 1
      && leftCurrencies[0] === rightCurrencies[0];

    if (sameSingleCurrency) {
      const cur = leftCurrencies[0];
      netMinorDelta = { [cur]: r.knownNetMinor[cur] - l.knownNetMinor[cur] };
    }

    if (!l || !r) {
      costWinner = 'unavailable';
    } else if (l.qualified !== r.qualified) {
      costWinner = 'quality_asymmetric_no_cost_win';
    } else if (!l.qualified && !r.qualified) {
      costWinner = 'both_unqualified';
    } else if (sameSingleCurrency) {
      const cur = leftCurrencies[0];
      const lm = l.knownNetMinor[cur];
      const rm = r.knownNetMinor[cur];
      costWinner = lm < rm ? 'left' : rm < lm ? 'right' : 'tie';
    } else {
      costWinner = 'incomplete_or_mixed_currency';
    }

    const latencyMsDelta = l && r && l.latencyMs != null && r.latencyMs != null
      ? r.latencyMs - l.latencyMs : null;
    let latencyWinner;
    if (latencyMsDelta === null) latencyWinner = 'unavailable';
    else if (l.latencyMs < r.latencyMs) latencyWinner = 'left';
    else if (r.latencyMs < l.latencyMs) latencyWinner = 'right';
    else latencyWinner = 'tie';

    const retriesDelta = l && r ? r.retries - l.retries : null;
    const reworkMinutesDelta = l && r
      && !l.reworkUnknown && !r.reworkUnknown
      && l.reworkMinutes != null && r.reworkMinutes != null
      ? r.reworkMinutes - l.reworkMinutes : null;

    let overallOutcome;
    if (!taskAligned || !l || !r) {
      overallOutcome = 'unaligned';
    } else if (!l.qualified && r.qualified) {
      overallOutcome = 'treatment_qualified_only';
    } else if (l.qualified && !r.qualified) {
      overallOutcome = 'control_qualified_only';
    } else if (!l.qualified && !r.qualified) {
      overallOutcome = 'both_failed';
    } else if (costWinner === 'right') {
      overallOutcome = 'both_qualified_treatment_cheaper';
    } else if (costWinner === 'left') {
      overallOutcome = 'both_qualified_control_cheaper';
    } else if (costWinner === 'tie') {
      overallOutcome = 'both_qualified_cost_tie';
    } else {
      overallOutcome = 'both_qualified_cost_incomplete';
    }

    return {
      taskId,
      split,
      orderRank,
      firstGroup,
      aligned: taskAligned,
      alignmentIssues,
      left: l,
      right: r,
      diff: {
        qualifiedWinner,
        costWinner,
        latencyWinner,
        netMinorDelta,
        latencyMsDelta,
        retriesDelta,
        reworkMinutesDelta,
        overallOutcome,
      },
    };
  });

  const exclusionPolicy = {
    failedTasksExcludedFromDenominator: false,
    failedAttemptCostsRetainedInNumerator: true,
    excludedFromPairing: pairedTasks
      .filter(pt => !pt.aligned)
      .map(pt => ({ taskId: pt.taskId, reasons: pt.alignmentIssues })),
    nonQualifyingRules: [
      'status_not_ok',
      'no_receipt',
      'verdict_qualified_false',
      'missing_verdict',
      'max_retries_exceeded',
    ],
  };

  const comparable = Boolean(a && b && !finalIssues.length);
  const { guardrails, conclusion } = evaluateGuardrailsAndConclusion(
    groups[0], groups[1], comparable, finalIssues, sampleCounts,
  );

  return {
    schemaVersion: 1, paired, issues: finalIssues, groups, comparable,
    sampleCounts, protocol, pairedTasks, exclusionPolicy,
    guardrails, conclusion,
  };
}

function dedupeRawRows(rows) {
  const seen = new Set();
  const out = [];
  for (const row of rows ?? []) {
    const hash = computeCanonicalSha256(row);
    if (!seen.has(hash)) {
      seen.add(hash);
      out.push(canonicalize(row));
    }
  }
  return out;
}

function recomputeSideFromRaw(rawGroup, otherRawGroup, taskId) {
  const rawTasks = dedupeRawRows(rawGroup.tasks);
  const matchingTasks = rawTasks.filter(t => t.taskId === taskId);
  if (matchingTasks.length !== 1) return null;
  const task = matchingTasks[0];

  const otherRequestIds = new Set((otherRawGroup.receipts ?? []).map(r => r.requestId));
  const otherEntryIds = new Set((otherRawGroup.bills ?? []).map(b => b.entryId));

  const receiptById = new Map();
  for (const r of dedupeRawRows(rawGroup.receipts)) {
    if (!receiptById.has(r.requestId)) receiptById.set(r.requestId, r);
    else receiptById.set(r.requestId, null);
  }
  const taskReceipts = [];
  for (const [reqId, r] of receiptById) {
    if (!r || otherRequestIds.has(reqId)) continue;
    if (r.taskId === taskId) taskReceipts.push(r);
  }
  taskReceipts.sort((a, b) => (a.attempt - b.attempt) || cmpCodeUnit(a.requestId, b.requestId));

  const verdictByAttempt = new Map();
  for (const v of dedupeRawRows(rawGroup.verdicts)) {
    if (v.taskId !== taskId) continue;
    const key = attemptKey(v);
    if (!verdictByAttempt.has(key)) verdictByAttempt.set(key, v);
    else verdictByAttempt.set(key, null);
  }

  const billByEntryId = new Map();
  const disputedReqIds = new Set();
  for (const b of dedupeRawRows(rawGroup.bills)) {
    if (!billByEntryId.has(b.entryId)) {
      billByEntryId.set(b.entryId, b);
    } else {
      const prev = billByEntryId.get(b.entryId);
      if (prev) disputedReqIds.add(prev.requestId);
      disputedReqIds.add(b.requestId);
      billByEntryId.set(b.entryId, null);
    }
  }
  for (const [entryId, b] of billByEntryId) {
    if (b && otherEntryIds.has(entryId)) {
      disputedReqIds.add(b.requestId);
      billByEntryId.set(entryId, null);
    }
  }

  const billsByReq = new Map();
  for (const b of billByEntryId.values()) {
    if (!b) continue;
    if (!billsByReq.has(b.requestId)) billsByReq.set(b.requestId, []);
    billsByReq.get(b.requestId).push(b);
  }

  const reworkByKey = new Map();
  for (const rw of dedupeRawRows(rawGroup.rework)) {
    if (rw.taskId !== taskId) continue;
    const key = rw.reworkId ?? computeCanonicalSha256(rw);
    if (!reworkByKey.has(key)) reworkByKey.set(key, rw);
    else reworkByKey.set(key, null);
  }

  const attemptOk = new Map();
  for (const r of taskReceipts) {
    const key = attemptKey(r);
    attemptOk.set(key, Boolean(attemptOk.get(key)) || r.status === 'ok');
  }
  let qualified = false;
  for (const [key, hasOk] of attemptOk) {
    const v = verdictByAttempt.get(key);
    if (hasOk && v && v.qualified === true) {
      qualified = true;
      break;
    }
  }

  const attempts = attemptOk.size;
  const retries = Math.max(0, attempts - 1);
  const callCount = taskReceipts.length;

  let latencyMs = null;
  if (task.endToEndLatencyMs != null) {
    latencyMs = task.endToEndLatencyMs;
  } else if (callCount > 0 && taskReceipts.every(r => r.latencyMs != null)) {
    latencyMs = taskReceipts.reduce((s, r) => integer(s + r.latencyMs), 0);
  }

  const knownNetMap = new Map();
  const grossMap = new Map();
  const refundMap = new Map();
  const failedAttemptMap = new Map();
  const successfulAttemptMap = new Map();
  const entryIds = [];
  let coverageMatched = 0;

  for (const r of taskReceipts) {
    const reqBills = billsByReq.get(r.requestId) ?? [];
    for (const b of reqBills) entryIds.push(b.entryId);

    let hasIssue = disputedReqIds.has(r.requestId);
    const charges = new Map();
    const refunds = new Map();
    let debits = 0;

    for (const b of reqBills) {
      if (b.source !== 'invoice' || b.confirmed !== true) {
        hasIssue = true;
        continue;
      }
      if (b.kind === 'charge') {
        debits++;
        add(charges, b.currency, b.minor);
      } else {
        if (b.refundOfEntryId != null) {
          const target = billByEntryId.get(b.refundOfEntryId);
          const validTarget = Boolean(
            target
            && target.source === 'invoice'
            && target.confirmed === true
            && target.kind === 'charge'
            && target.requestId === r.requestId,
          );
          if (!validTarget) {
            hasIssue = true;
            continue;
          }
        }
        add(refunds, b.currency, b.minor);
      }
    }

    if (debits !== 1) hasIssue = true;
    for (const [cur, ref] of refunds) {
      if (!charges.has(cur) || ref > charges.get(cur)) hasIssue = true;
    }
    for (const [cur, chg] of charges) {
      const ref = refunds.get(cur) ?? 0;
      if (ref <= chg) {
        add(knownNetMap, cur, chg - ref);
        add(grossMap, cur, chg);
        add(refundMap, cur, ref);
      }
    }
    const [cur] = charges.keys();
    if (r.expected && (cur !== r.expected.currency || charges.get(cur) !== r.expected.minor)) {
      hasIssue = true;
    }

    if (!hasIssue && cur != null) {
      coverageMatched++;
      const net = charges.get(cur) - (refunds.get(cur) ?? 0);
      const v = verdictByAttempt.get(attemptKey(r));
      const verdictQualified = Boolean(v && v.qualified === true);
      if (r.status !== 'ok' || !verdictQualified) {
        add(failedAttemptMap, cur, net);
      } else {
        add(successfulAttemptMap, cur, net);
      }
    }
  }

  let reworkMinutes = null;
  let reworkUnknown = false;
  for (const v of verdictByAttempt.values()) {
    if (!v || v.humanReworkMinutes === undefined) continue;
    if (v.humanReworkMinutes === null) reworkUnknown = true;
    else reworkMinutes = integer((reworkMinutes ?? 0) + v.humanReworkMinutes);
  }
  for (const rw of reworkByKey.values()) {
    if (!rw) continue;
    if (rw.minutes === null) reworkUnknown = true;
    else reworkMinutes = integer((reworkMinutes ?? 0) + rw.minutes);
  }

  return {
    attempts,
    retries,
    callCount,
    qualified,
    knownNetMinor: sortedObjectFromMap(knownNetMap),
    grossChargeMinor: sortedObjectFromMap(grossMap),
    confirmedRefundMinor: sortedObjectFromMap(refundMap),
    failedAttemptMinor: sortedObjectFromMap(failedAttemptMap),
    successfulAttemptMinor: sortedObjectFromMap(successfulAttemptMap),
    coverageMatched,
    coverageTotal: callCount,
    latencyMs,
    reworkMinutes,
    reworkUnknown,
    requestIds: uniqueSorted(taskReceipts.map(r => r.requestId)),
    entryIds: uniqueSorted(entryIds),
  };
}

export function recomputeTaskPair(left, right, taskId, options = {}) {
  label(taskId, 'taskId');
  const report = audit(left, right, options);
  const reportPair = report.pairedTasks.find(p => p.taskId === taskId) ?? null;
  const rawLeft = recomputeSideFromRaw(left, right, taskId);
  const rawRight = recomputeSideFromRaw(right, left, taskId);

  const fields = [
    'attempts', 'retries', 'callCount', 'qualified',
    'knownNetMinor', 'grossChargeMinor', 'confirmedRefundMinor',
    'failedAttemptMinor', 'successfulAttemptMinor',
    'coverageMatched', 'coverageTotal', 'latencyMs',
    'reworkMinutes', 'reworkUnknown', 'requestIds', 'entryIds',
  ];
  const discrepancies = [];
  for (const [side, rawSide, repSide] of [
    ['left', rawLeft, reportPair?.left ?? null],
    ['right', rawRight, reportPair?.right ?? null],
  ]) {
    if (rawSide === null && repSide === null) continue;
    if (rawSide === null || repSide === null) {
      discrepancies.push({ side, field: 'presence', recomputed: rawSide !== null, reported: repSide !== null });
      continue;
    }
    for (const field of fields) {
      if (!isDeepStrictEqual(rawSide[field], repSide[field])) {
        discrepancies.push({ side, field, recomputed: rawSide[field], reported: repSide[field] });
      }
    }
  }

  return {
    taskId,
    matchesReport: discrepancies.length === 0 && reportPair !== null,
    discrepancies,
    left: rawLeft,
    right: rawRight,
    reportPair,
  };
}

function fmtMoneyMap(obj) {
  const entries = Object.entries(obj ?? {});
  return entries.length ? entries.map(([k, v]) => k + ' ' + v).join(', ') : '无';
}

function fmtUnitMap(obj) {
  const entries = Object.entries(obj ?? {});
  return entries.length ? entries.map(([k, v]) => k + '=' + v).join(', ') : '无';
}

function fmtPct(pct) {
  return pct == null ? '未知' : pct + '%';
}

function fmtMs(ms) {
  return ms == null ? '未知' : ms + 'ms';
}

export function formatMarkdownReport(report) {
  const [left, right] = report.groups;
  const originLabel = o => (o === 'synthetic' ? '合成' : '观测');
  const lines = [];

  lines.push('# 成本审计配对对照报告');
  lines.push('');
  lines.push(`- **可比性**：${report.comparable ? '可比' : '不可判定'}${report.issues.length ? `（问题：${report.issues.join('、')}）` : ''}`);
  lines.push(`- **数据来源**：对照组 \`${left.strategy}\`（${originLabel(left.origin)}） vs 实验组 \`${right.strategy}\`（${originLabel(right.origin)}）`);
  lines.push(`- **冻结协议**：清单校验=${report.protocol.manifestVerified ? '通过' : '未通过/未提供'}，摘要=\`${report.protocol.manifestDigest ?? '无'}\`，交替校验=${report.protocol.alternationChecked ? `是（对照先手 ${report.protocol.alternatingCounts?.leftFirst ?? 0} / 实验先手 ${report.protocol.alternatingCounts?.rightFirst ?? 0}）` : '否'}，隔离校验=${report.protocol.isolationChecked ? '是' : '否'}`);
  lines.push(`- **样本分布**：配对总数 ${report.sampleCounts.totalPaired}（合成 ${report.sampleCounts.syntheticPairs} / 观测 ${report.sampleCounts.observedPairs}；heldout ${report.sampleCounts.heldoutPairs} / tuning ${report.sampleCounts.tuningPairs} / 未标注 ${report.sampleCounts.unspecifiedSplitPairs}）`);
  lines.push('');

  const realBenefitLabels = {
    unverified_synthetic_only: '未验证（仅合成数据）',
    unverified_partial_or_invalid_data: '未验证（数据不完整/无配对/不可比）',
    verified_treatment_advantage: '已验证（实验组具成本优势且合格数不低于对照）',
    verified_no_advantage_or_regression: '已验证（无优势或退步）',
  };
  const { guardrails, conclusion } = report;
  const naive = guardrails.naiveSuccessOnlyFallacy;
  const trap = guardrails.lowerDeliveryTotalPriceTrap;
  const naiveDetail = naive.currency && naive.leftSuccessOnlyRatio !== null
    ? `（币种 ${naive.currency}；仅成功比值 对照 ${naive.leftSuccessOnlyRatio} vs 实验 ${naive.rightSuccessOnlyRatio}；全成本比值 对照 ${naive.leftFullRatio} vs 实验 ${naive.rightFullRatio}；含失败与重试 对照 ${naive.failedAndRetryIncluded.leftMinor} vs 实验 ${naive.failedAndRetryIncluded.rightMinor}）`
    : '（数据不足，未计算比值）';
  const spendDeltaStr = trap.totalSpendDeltaMinor == null
    ? '未知'
    : `${trap.currency} ${trap.totalSpendDeltaMinor > 0 ? '+' + trap.totalSpendDeltaMinor : trap.totalSpendDeltaMinor}`;
  const deliveryDeltaStr = trap.deliveryDelta > 0 ? '+' + trap.deliveryDelta : String(trap.deliveryDelta);
  const trapDetail = `（总价差 ${spendDeltaStr}；合格交付数差 ${deliveryDeltaStr}，对照 ${trap.leftDeliveries} vs 实验 ${trap.rightDeliveries}）`;

  lines.push('## 判定与反例防线');
  lines.push('');
  lines.push(`- **工具可用性**：通过（\`toolStatus=${conclusion.toolStatus}\`）`);
  lines.push(`- **真实收益验证**：${realBenefitLabels[conclusion.realBenefitStatus] ?? conclusion.realBenefitStatus}`);
  lines.push(`- **允许宣称真实节省**：${conclusion.savingsClaimAllowed ? '是' : '否'}`);
  lines.push(`- **反例 1（只看成功请求更便宜、计入失败后更贵）**：${naive.detected ? '触发阻断' : '未触发'}${naiveDetail}`);
  lines.push(`- **反例 2（少交付导致总价低）**：${trap.detected ? '触发阻断' : '未触发'}${trapDetail}`);
  lines.push(`- **部分账单阻断**：${guardrails.partialBillingBlocked ? '是' : '否'}`);
  lines.push(`- **阻断原因**：${guardrails.blockedReasons.length ? guardrails.blockedReasons.join('、') : '无'}`);
  lines.push('');

  lines.push('## 核心指标对比');
  lines.push('');
  lines.push(`| 指标 | 对照组 (${left.strategy}) | 实验组 (${right.strategy}) |`);
  lines.push('| --- | --- | --- |');
  lines.push(`| 任务数（配对数） | ${left.metrics.taskCount}（${left.metrics.pairedTaskCount}） | ${right.metrics.taskCount}（${right.metrics.pairedTaskCount}） |`);
  lines.push(`| 合格交付数（合格率） | ${left.metrics.qualified}（${fmtPct(left.metrics.qualifiedRatePct)}） | ${right.metrics.qualified}（${fmtPct(right.metrics.qualifiedRatePct)}） |`);
  lines.push(`| 首次通过 / 重试通过 | ${left.metrics.firstPassQualified} / ${left.metrics.retryQualified} | ${right.metrics.firstPassQualified} / ${right.metrics.retryQualified} |`);
  lines.push(`| 失败 / 取消 / 无回执任务 | ${left.metrics.failedTasks} / ${left.metrics.cancelledTasks} / ${left.metrics.unreceiptedTasks} | ${right.metrics.failedTasks} / ${right.metrics.cancelledTasks} / ${right.metrics.unreceiptedTasks} |`);
  lines.push(`| 重试次数（重试调用） | ${left.metrics.retryCount}（${left.metrics.retryCallCount}） | ${right.metrics.retryCount}（${right.metrics.retryCallCount}） |`);
  lines.push(`| 人工返工（分钟 / 未知任务） | ${left.reworkSummary.totalMinutes} 分（未知：${left.reworkSummary.unknownMinutesTasks.join(', ') || '无'}） | ${right.reworkSummary.totalMinutes} 分（未知：${right.reworkSummary.unknownMinutesTasks.join(', ') || '无'}） |`);
  lines.push(`| 延迟 P50 / P95（缺失） | ${fmtMs(left.latencyMs.p50Ms)} / ${fmtMs(left.latencyMs.p95Ms)}（缺 ${left.latencyMs.missingTasks}） | ${fmtMs(right.latencyMs.p50Ms)} / ${fmtMs(right.latencyMs.p95Ms)}（缺 ${right.latencyMs.missingTasks}） |`);
  lines.push(`| 合格任务延迟 P50 / P95 | ${fmtMs(left.latencyMs.qualifiedP50Ms)} / ${fmtMs(left.latencyMs.qualifiedP95Ms)} | ${fmtMs(right.latencyMs.qualifiedP50Ms)} / ${fmtMs(right.latencyMs.qualifiedP95Ms)} |`);
  lines.push(`| 总扣款 / 确认退款 / 净实付 | ${fmtMoneyMap(left.costDimensions.actualMoney.grossChargeMinor)} / ${fmtMoneyMap(left.costDimensions.actualMoney.confirmedRefundMinor)} / ${fmtMoneyMap(left.costDimensions.actualMoney.knownNetMinor)} | ${fmtMoneyMap(right.costDimensions.actualMoney.grossChargeMinor)} / ${fmtMoneyMap(right.costDimensions.actualMoney.confirmedRefundMinor)} / ${fmtMoneyMap(right.costDimensions.actualMoney.knownNetMinor)} |`);
  lines.push(`| 失败与重试成本（含于分子） | ${fmtMoneyMap(left.costDimensions.actualMoney.failedAndRetryKnownMinor)} | ${fmtMoneyMap(right.costDimensions.actualMoney.failedAndRetryKnownMinor)} |`);
  lines.push(`| 单次合格交付成本 | ${left.costPerQualifiedDelivery.label} | ${right.costPerQualifiedDelivery.label} |`);
  lines.push(`| 账单覆盖率与未匹配原因 | ${left.coverageDetail.matched}/${left.coverageDetail.total}（${fmtPct(left.coverageDetail.pct)}，${left.coverageDetail.dataCompleteness}；${fmtUnitMap(left.coverageDetail.unmatchedReasons)}） | ${right.coverageDetail.matched}/${right.coverageDetail.total}（${fmtPct(right.coverageDetail.pct)}，${right.coverageDetail.dataCompleteness}；${fmtUnitMap(right.coverageDetail.unmatchedReasons)}） |`);
  lines.push('');

  lines.push('## 四维资源严格分离汇总（禁止跨维换算）');
  lines.push('');
  lines.push(`| 维度 | 对照组 (${left.strategy}) | 实验组 (${right.strategy}) |`);
  lines.push('| --- | --- | --- |');
  lines.push(`| 1. 实际货币（净实付） | ${fmtMoneyMap(left.costDimensions.actualMoney.knownNetMinor)} | ${fmtMoneyMap(right.costDimensions.actualMoney.knownNetMinor)} |`);
  lines.push(`| 2. 逻辑用量（simulated / estimate / logical / heldUnknown） | sim:${fmtUnitMap(left.costDimensions.logicalUnits.simulated)}；est:${fmtUnitMap(left.costDimensions.logicalUnits.estimate)}；log:${fmtUnitMap(left.costDimensions.logicalUnits.logical)}；unk:${fmtUnitMap(left.costDimensions.logicalUnits.heldUnknown)} | sim:${fmtUnitMap(right.costDimensions.logicalUnits.simulated)}；est:${fmtUnitMap(right.costDimensions.logicalUnits.estimate)}；log:${fmtUnitMap(right.costDimensions.logicalUnits.logical)}；unk:${fmtUnitMap(right.costDimensions.logicalUnits.heldUnknown)} |`);
  lines.push(`| 3. 订阅额度（plan） | ${fmtUnitMap(left.costDimensions.subscriptionQuota.plan)} | ${fmtUnitMap(right.costDimensions.subscriptionQuota.plan)} |`);
  lines.push(`| 4. 人工返工时间 | ${left.costDimensions.humanMinutes.totalMinutes} 分（事件 ${left.costDimensions.humanMinutes.reworkEvents}，未知 ${left.costDimensions.humanMinutes.unknownTasks.length}） | ${right.costDimensions.humanMinutes.totalMinutes} 分（事件 ${right.costDimensions.humanMinutes.reworkEvents}，未知 ${right.costDimensions.humanMinutes.unknownTasks.length}） |`);
  lines.push('');

  lines.push('## 逐任务对照与胜负明细（含失败任务）');
  lines.push('');
  lines.push('| 任务 | 分层 | 先手 | 对照结果 | 实验结果 | 对照净成本 | 实验净成本 | 净成本差(实验-对照) | 延迟差(ms) | 重试差 | 返工差(分) | 结论 |');
  lines.push('| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |');
  for (const pt of report.pairedTasks) {
    const lNet = pt.left ? fmtMoneyMap(pt.left.knownNetMinor) : '缺失';
    const rNet = pt.right ? fmtMoneyMap(pt.right.knownNetMinor) : '缺失';
    const netDelta = pt.diff.netMinorDelta
      ? Object.entries(pt.diff.netMinorDelta).map(([k, v]) => `${k} ${v > 0 ? '+' + v : v}`).join(', ')
      : '不可比';
    const latDelta = pt.diff.latencyMsDelta == null ? '未知' : (pt.diff.latencyMsDelta > 0 ? '+' + pt.diff.latencyMsDelta : String(pt.diff.latencyMsDelta));
    const retDelta = pt.diff.retriesDelta == null ? '未知' : (pt.diff.retriesDelta > 0 ? '+' + pt.diff.retriesDelta : String(pt.diff.retriesDelta));
    const rewDelta = pt.diff.reworkMinutesDelta == null ? '未知' : (pt.diff.reworkMinutesDelta > 0 ? '+' + pt.diff.reworkMinutesDelta : String(pt.diff.reworkMinutesDelta));
    lines.push(`| ${pt.taskId} | ${pt.split ?? '-'} | ${pt.firstGroup ?? '-'} | ${pt.left?.outcome ?? 'missing'} | ${pt.right?.outcome ?? 'missing'} | ${lNet} | ${rNet} | ${netDelta} | ${latDelta} | ${retDelta} | ${rewDelta} | ${pt.diff.overallOutcome} |`);
  }
  lines.push('');

  lines.push('## 统计口径与排除规则');
  lines.push('');
  lines.push(`- 失败任务不从分母剔除（\`failedTasksExcludedFromDenominator=${report.exclusionPolicy.failedTasksExcludedFromDenominator}\`）；失败与重试调用成本保留在分子（\`failedAttemptCostsRetainedInNumerator=${report.exclusionPolicy.failedAttemptCostsRetainedInNumerator}\`）。`);
  lines.push(`- 不计入合格交付规则：${report.exclusionPolicy.nonQualifyingRules.join(', ')}。`);
  lines.push(`- 未纳入配对任务：${report.exclusionPolicy.excludedFromPairing.length ? report.exclusionPolicy.excludedFromPairing.map(e => `${e.taskId}(${e.reasons.join(';')})`).join('、') : '无'}。`);
  lines.push('- 独立复算抽检：`node scripts/cost-audit/audit.mjs <left.json> <right.json> --verify-task <taskId>`');

  return lines.join('\n');
}

export function summarize(report) {
  const title = report.comparable ? '可比' : '不可判定';
  const lines = [title + '，配对任务 ' + report.paired.length + '，金额均为最小货币单位'];
  for (const g of report.groups) {
    const known = Object.entries(g.knownMinor).map(([k, v]) => k + ' ' + v).join('，') || '未知';
    const { matched, total } = g.coverage;
    const c = g.unitCost;
    const ratio = g.costPerQualifiedDelivery?.status === 'not_computable'
      ? '不可计算'
      : c
        ? c.currency + ' ' + c.minor + '/' + c.deliveries
        : '不可判定';
    const partialTag = g.coverageDetail?.partialData ? '，部分数据' : '';
    const source = g.origin === 'synthetic' ? '合成' : '观测';
    lines.push(source + ' ' + g.strategy + '，账单匹配 ' + matched + '/' + total + partialTag +
      '，已知小计 ' + known + '，合格 ' + g.qualified + '，每次交付 ' + ratio);
  }
  const reasons = [...report.issues, ...report.groups.flatMap(g => g.issues)];
  const names = {
    'missing-charge': '缺少扣款', 'untrusted-or-pending': '来源不可信或未确认',
    'zero-deliveries': '无合格交付', 'multiple-charges': '重复扣款',
    'missing-task': '任务漏配', unaligned: '对照条件不一致', 'no-pairs': '无配对',
    'mixed-currency': '混合币种', 'different-currency': '组间币种不同',
    'amount-mismatch': '金额不符', 'bill-conflict': '账单冲突', 'orphan-bill': '账单未配对',
    'order-not-paired': '执行顺序未配对', 'order-not-alternating': '执行顺序未交替',
    'missing-cache-isolation': '缺少缓存隔离标识', 'shared-cache-isolation': '缓存隔离标识复用',
    'missing-workdir-isolation': '缺少工作区隔离标识', 'shared-workdir-isolation': '工作区隔离标识复用',
    'manifest-digest-mismatch': '冻结清单摘要不匹配', 'manifest-strategy-mismatch': '冻结清单策略不匹配',
    'no-heldout-tasks': '缺少留出评估任务', 'manifest-task-mismatch': '任务与冻结清单不一致',
    'extra-task-not-in-manifest': '存在清单外任务', 'max-retries-exceeded': '重试次数超限',
    'unreceipted-call': '无回执调用', 'orphan-refund-target': '退款指向无效扣款',
    'attempt-id-conflict': '尝试标识冲突', 'shared-attempt-id': '组间共享尝试标识',
    'verdict-id-conflict': '判定标识冲突', 'shared-verdict-id': '组间共享判定标识',
    'rework-conflict': '返工记录冲突',
  };
  const codes = new Set(reasons.map(x => x.split(':')[0]));
  if (codes.size) lines.push('待核对 ' + [...codes].map(k => names[k] ?? k).join('、'));
  if (report.conclusion && report.guardrails) {
    const benefitVerified = report.conclusion.realBenefitStatus === 'verified_treatment_advantage'
      || report.conclusion.realBenefitStatus === 'verified_no_advantage_or_regression';
    const guardTags = [];
    if (report.guardrails.naiveSuccessOnlyFallacy?.detected) {
      guardTags.push('拦截失败重试误导');
    }
    if (report.guardrails.lowerDeliveryTotalPriceTrap?.detected) {
      guardTags.push('拦截少交付低总价误导');
    }
    lines.push(
      '工具 可用，真实收益 ' + (benefitVerified ? '已验证' : '未验证')
      + (guardTags.length ? '，' + guardTags.join('，') : ''),
    );
  }
  return lines.join('\n');
}

if (import.meta.main) {
  try {
    const argv = process.argv.slice(2);
    const paths = [];
    let manifestPath = null;
    let outJsonPath = null;
    let outMdPath = null;
    let markdown = false;
    let verifyTaskId = null;

    const usage = '用法 node audit.mjs left.json right.json [--manifest <path>] [--out-json <path>] [--out-md <path>] [--markdown] [--verify-task <taskId>]';
    for (let i = 0; i < argv.length; i++) {
      const arg = argv[i];
      if (arg === '--manifest') {
        if (++i >= argv.length) throw new Error(usage);
        manifestPath = argv[i];
      } else if (arg === '--out-json') {
        if (++i >= argv.length) throw new Error(usage);
        outJsonPath = argv[i];
      } else if (arg === '--out-md') {
        if (++i >= argv.length) throw new Error(usage);
        outMdPath = argv[i];
      } else if (arg === '--markdown') {
        markdown = true;
      } else if (arg === '--verify-task') {
        if (++i >= argv.length) throw new Error(usage);
        verifyTaskId = argv[i];
      } else if (arg.startsWith('--')) {
        throw new Error('未知参数 ' + arg + '；' + usage);
      } else {
        paths.push(arg);
      }
    }
    if (paths.length !== 2) throw new Error(usage);

    const [leftData, rightData] = paths.map(path => JSON.parse(readFileSync(path, 'utf8')));
    const options = manifestPath ? { manifest: JSON.parse(readFileSync(manifestPath, 'utf8')) } : {};

    if (verifyTaskId !== null) {
      const result = recomputeTaskPair(leftData, rightData, verifyTaskId, options);
      const jsonText = JSON.stringify(result, null, 2);
      if (outJsonPath) writeFileSync(outJsonPath, jsonText + '\n', 'utf8');
      console.log(jsonText);
      console.error(result.matchesReport
        ? '复算一致：任务 ' + verifyTaskId
        : '复算不一致：任务 ' + verifyTaskId + '，差异数 ' + result.discrepancies.length);
      if (!result.matchesReport) process.exitCode = 1;
    } else {
      const report = audit(leftData, rightData, options);
      const jsonText = JSON.stringify(report, null, 2);
      if (outJsonPath) writeFileSync(outJsonPath, jsonText + '\n', 'utf8');
      if (outMdPath) writeFileSync(outMdPath, formatMarkdownReport(report) + '\n', 'utf8');
      if (markdown) console.log(formatMarkdownReport(report));
      else console.log(jsonText);
      console.error(summarize(report));
    }
  } catch (error) {
    console.error(error instanceof SyntaxError ? '无效 JSON' : error.message);
    process.exitCode = 1;
  }
}
