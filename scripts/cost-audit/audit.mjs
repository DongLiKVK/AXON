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
import { readFileSync } from 'node:fs';
import { isDeepStrictEqual } from 'node:util';

const cmpCodeUnit = (a, b) => (a < b ? -1 : a > b ? 1 : 0);
const uniqueSorted = list => [...new Set(list)].sort(cmpCodeUnit);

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

function summarizeGroup(group, aligned) {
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
  };
}

export function audit(left, right, options = {}) {
  const inputs = [prepare(left), prepare(right)];
  const {
    paired, issues, alternationChecked, alternatingCounts, isolationChecked, manifestVerified,
  } = align(...inputs, options);
  const groups = inputs.map(g => summarizeGroup(g, issues.length === 0));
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
  return {
    schemaVersion: 1, paired, issues: finalIssues, groups, comparable: Boolean(a && b && !finalIssues.length),
    sampleCounts, protocol,
  };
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
