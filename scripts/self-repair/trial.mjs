// From the worktree root, after building axon-cli, use a new directory per trial:
// node scripts/self-repair/trial.mjs prepare .local/runs/<iteration>/<trial> [--task permit|budget|context|recovery]
// Use the same directory after each command, in this order:
// export DIR, receive DIR REPLY_FILE ORIGIN [--meta META_JSON], verify DIR [COHORT], report DIR [COHORT].
// For controls, set ORIGIN to control or control:<label> and pass the matching cohort to verify/report.
// Only problem.json may leave the evaluator. A job ID is provenance supplied by
// the operator, not proof of generation. Use "control" or "control:<label>" for scripted inputs.
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve, sep } from 'node:path';

const DEFAULT_TASK = 'permit';
const DEFAULT_FILE = 'crates/axon-provider/src/resilience.rs';
const DEFAULT_LIMIT = 2;
const DEFAULT_INITIAL_BUDGET = 100;
const DEFAULT_RESERVE_PER_ATTEMPT = 30;
const DEFAULT_COST_PER_ATTEMPT = 30;
const DEFAULT_TIMEOUT_MS = 240000;

const TASKS = Object.freeze({
  permit: Object.freeze({
    id: 'permit',
    taskId: 'permit-trial',
    title: 'Permit accounting',
    prompt: 'Repair permit accounting.',
    baseline: '28996ebf4a9228779afcf6eab1dacbb3669f508b',
    file: 'crates/axon-provider/src/resilience.rs',
    testFile: 'crates/axon-provider/tests/permit_trial.rs',
    maxAttempts: DEFAULT_LIMIT,
    initialBudget: DEFAULT_INITIAL_BUDGET,
    reservePerAttempt: DEFAULT_RESERVE_PER_ATTEMPT,
    costPerAttempt: DEFAULT_COST_PER_ATTEMPT,
    timeoutMs: DEFAULT_TIMEOUT_MS,
    excerptStart: '/// Bounded concurrency',
    excerptEnd: '/// Circuit breaker state',
    bugTarget: '*active = active.saturating_sub(1);',
    bugReplacement: '*active = active.saturating_sub(0);',
    symptom: 'Dropping a single permit leaves in_flight() at 1 instead of 0.',
    imports: 'use axon_provider::BackpressureLimiter;\n',
    publicTest: `
#[test]
fn released_slot() {
    let limiter = BackpressureLimiter::new(1);
    let guard = limiter.try_acquire().unwrap();
    assert_eq!(limiter.in_flight(), 1);
    drop(guard);
    assert_eq!(limiter.in_flight(), 0, "single release");
}
`,
    hidden: Object.freeze([`
#[test]
fn another_permit_stays_live() {
    let limiter = BackpressureLimiter::new(2);
    let first = limiter.try_acquire().unwrap();
    let second = limiter.try_acquire().unwrap();
    drop(first);
    assert_eq!(limiter.in_flight(), 1);
    let replacement = limiter.try_acquire().unwrap();
    assert!(limiter.try_acquire().is_err());
    drop((second, replacement));
    assert_eq!(limiter.in_flight(), 0);
}
`, `
#[test]
fn unwind_restores_clamped_capacity() {
    let limiter = BackpressureLimiter::new(0);
    let result = std::panic::catch_unwind(|| {
        let _held = limiter.acquire(&std::sync::atomic::AtomicBool::new(false)).unwrap();
        panic!("exit while holding a permit");
    });
    assert!(result.is_err());
    let next = limiter.try_acquire().expect("slot after unwind");
    assert!(limiter.try_acquire().is_err());
    drop(next);
    assert_eq!(limiter.in_flight(), 0);
}
`]),
    failureMatch: /single release/,
    leakMarkers: Object.freeze([
      'another_permit_stays_live',
      'unwind_restores_clamped_capacity',
      'slot after unwind',
      'exit while holding a permit',
      'saturating_sub(1)',
    ]),
  }),

  budget: Object.freeze({
    id: 'budget',
    taskId: 'budget-trial',
    title: 'Budget settlement unknown-hold guard',
    prompt: 'Repair budget settlement unknown-hold guard.',
    baseline: '5ebf7ef4f4e30353a4fb1c7dbf61ab9e7966570a',
    file: 'crates/axon-core/src/budget.rs',
    testFile: 'crates/axon-core/tests/budget_trial.rs',
    maxAttempts: DEFAULT_LIMIT,
    initialBudget: DEFAULT_INITIAL_BUDGET,
    reservePerAttempt: DEFAULT_RESERVE_PER_ATTEMPT,
    costPerAttempt: DEFAULT_COST_PER_ATTEMPT,
    timeoutMs: DEFAULT_TIMEOUT_MS,
    excerptStart: '/// Per-unit budget balance accounting.',
    excerptEnd: '    pub fn apply_mark_unknown(',
    bugTarget: 'if self.reserved < held || self.reserved - held < self.unknown_held {',
    bugReplacement: 'if self.reserved < held {',
    symptom: 'When an account holds unknown_held reservations, calling apply_settle with held exceeding non-unknown reserved returns an error only after mutating available, reserved, and settled, corrupting the account state.',
    imports: 'use axon_core::{BudgetAccount, BudgetUnitSpec, CoreError};\n',
    publicTest: `
#[test]
fn budget_exact_charge_preserves_unknown_hold() {
    let mut acct = BudgetAccount::new(BudgetUnitSpec {
        unit: "ticks".into(),
        is_real_currency: false,
        initial: 100,
    }).unwrap();
    acct.apply_reserve(30).unwrap();
    acct.apply_mark_unknown(30).unwrap();
    let err = acct.apply_settle(30, 30).unwrap_err();
    assert!(matches!(err, CoreError::ConservationViolated { .. }), "exact hold guard: {err:?}");
    assert_eq!(acct.available, 70);
    assert_eq!(acct.reserved, 30);
    assert_eq!(acct.settled, 0);
    assert_eq!(acct.unknown_held, 30);
}
`,
    hidden: Object.freeze([`
#[test]
fn budget_refund_settle_preserves_unknown_hold() {
    let mut acct = BudgetAccount::new(BudgetUnitSpec {
        unit: "ticks".into(),
        is_real_currency: false,
        initial: 100,
    }).unwrap();
    acct.apply_reserve(40).unwrap();
    acct.apply_mark_unknown(30).unwrap();
    let err = acct.apply_settle(20, 5).unwrap_err();
    assert!(matches!(err, CoreError::ConservationViolated { .. }), "refund must preserve unknown_held: {err:?}");
    assert_eq!(acct.available, 60);
    assert_eq!(acct.reserved, 40);
    assert_eq!(acct.settled, 0);
    assert_eq!(acct.unknown_held, 30);
}
`, `
#[test]
fn budget_overrun_and_valid_non_unknown_settle() {
    let mut acct = BudgetAccount::new(BudgetUnitSpec {
        unit: "ticks".into(),
        is_real_currency: false,
        initial: 100,
    }).unwrap();
    acct.apply_reserve(50).unwrap();
    acct.apply_mark_unknown(30).unwrap();
    let err = acct.apply_settle(25, 35).unwrap_err();
    assert!(matches!(err, CoreError::ConservationViolated { .. }), "overrun must preserve unknown_held: {err:?}");
    assert_eq!(acct.available, 50);
    assert_eq!(acct.reserved, 50);
    assert_eq!(acct.settled, 0);
    assert_eq!(acct.unknown_held, 30);
    acct.apply_settle(20, 15).unwrap();
    assert_eq!(acct.available, 55);
    assert_eq!(acct.reserved, 30);
    assert_eq!(acct.settled, 15);
    assert_eq!(acct.unknown_held, 30);
}
`]),
    failureMatch: /budget_exact_charge_preserves_unknown_hold --- FAILED/,
    leakMarkers: Object.freeze([
      'budget_refund_settle_preserves_unknown_hold',
      'budget_overrun_and_valid_non_unknown_settle',
      'refund must preserve unknown_held',
      'overrun must preserve unknown_held',
      'self.reserved - held < self.unknown_held',
    ]),
  }),

  context: Object.freeze({
    id: 'context',
    taskId: 'context-trial',
    title: 'Context relative parent import resolution',
    prompt: 'Repair relative parent import resolution in context packer.',
    baseline: '5ebf7ef4f4e30353a4fb1c7dbf61ab9e7966570a',
    file: 'crates/axon-context/src/packer.rs',
    testFile: 'crates/axon-context/tests/context_trial.rs',
    maxAttempts: DEFAULT_LIMIT,
    initialBudget: DEFAULT_INITIAL_BUDGET,
    reservePerAttempt: DEFAULT_RESERVE_PER_ATTEMPT,
    costPerAttempt: DEFAULT_COST_PER_ATTEMPT,
    timeoutMs: DEFAULT_TIMEOUT_MS,
    excerptStart: 'fn static_closure(',
    excerptEnd: null,
    bugTarget: '".." => {\n                parts.pop()?;\n            }',
    bugReplacement: '".." => {}',
    symptom: 'Packing static dependencies for a module that imports from a parent directory via \'../\' fails to resolve the parent path and omits the imported dependency from packed context.',
    imports: 'use axon_context::{ContextMode, RepoIndex, pack_context};\n',
    publicTest: `
#[test]
fn parent_relative_import_selected() {
    let mut index = RepoIndex::new();
    index.upsert_file("src/app.mjs", "import { helper } from '../util.mjs';\\nexport function run() { return helper(); }").unwrap();
    index.upsert_file("util.mjs", "export function helper() { return 7; }").unwrap();
    let packed = pack_context(&index, "src/app.mjs", "run", ContextMode::StaticDepsPruned).unwrap();
    assert!(packed.selected_symbols.iter().any(|s| s == "util.mjs::helper"), "parent relative import missing: {:?}", packed.selected_symbols);
    assert!(packed.files.contains_key("util.mjs"));
}
`,
    hidden: Object.freeze([`
#[test]
fn nested_multi_parent_import_selected() {
    let mut index = RepoIndex::new();
    index.upsert_file("a/b/c/app.mjs", "import { calc } from '../../shared/math.mjs';\\nexport function run() { return calc(); }").unwrap();
    index.upsert_file("a/shared/math.mjs", "export function calc() { return 42; }").unwrap();
    let packed = pack_context(&index, "a/b/c/app.mjs", "run", ContextMode::StaticDepsPruned).unwrap();
    assert!(packed.selected_symbols.iter().any(|s| s == "a/shared/math.mjs::calc"), "multi-parent import missing: {:?}", packed.selected_symbols);
    assert!(packed.files.contains_key("a/shared/math.mjs"));
}
`, `
#[test]
fn escaping_parent_import_rejected_and_nested_dot_resolved() {
    let mut index = RepoIndex::new();
    index.upsert_file("a/b/entry.mjs", "import { safe } from './../sibling/ok.mjs';\\nimport { trap } from '../../../trap.mjs';\\nexport function run() { return safe() + trap(); }").unwrap();
    index.upsert_file("a/sibling/ok.mjs", "export function safe() { return 1; }").unwrap();
    index.upsert_file("trap.mjs", "export function trap() { return 999; }").unwrap();
    let packed = pack_context(&index, "a/b/entry.mjs", "run", ContextMode::StaticDepsPruned).unwrap();
    assert!(packed.selected_symbols.iter().any(|s| s == "a/sibling/ok.mjs::safe"), "dot-parent import missing: {:?}", packed.selected_symbols);
    assert!(!packed.files.contains_key("trap.mjs"), "escaping parent import must be rejected");
}
`]),
    failureMatch: /parent relative import missing/,
    leakMarkers: Object.freeze([
      'nested_multi_parent_import_selected',
      'escaping_parent_import_rejected_and_nested_dot_resolved',
      '../../shared/math.mjs',
      '../../../trap.mjs',
      'trap.mjs',
      'parts.pop()?',
    ]),
  }),

  recovery: Object.freeze({
    id: 'recovery',
    taskId: 'recovery-trial',
    title: 'Checkpoint restore metadata and invariant validation',
    prompt: 'Repair checkpoint restore validation.',
    baseline: '5ebf7ef4f4e30353a4fb1c7dbf61ab9e7966570a',
    file: 'crates/axon-core/src/state.rs',
    testFile: 'crates/axon-core/tests/recovery_trial.rs',
    maxAttempts: DEFAULT_LIMIT,
    initialBudget: DEFAULT_INITIAL_BUDGET,
    reservePerAttempt: DEFAULT_RESERVE_PER_ATTEMPT,
    costPerAttempt: DEFAULT_COST_PER_ATTEMPT,
    timeoutMs: DEFAULT_TIMEOUT_MS,
    excerptStart: '    /// Create a verified checkpoint',
    excerptEnd: '    /// Pure state transition function:',
    bugTarget:
      '        if state.run_id != cp.run_id {\n'
      + '            return Err(CoreError::CorruptedCheckpoint {\n'
      + '                reason: format!(\n'
      + '                    "run_id mismatch: checkpoint={}, state={}",\n'
      + '                    cp.run_id, state.run_id\n'
      + '                ),\n'
      + '            });\n'
      + '        }\n'
      + '        if state.last_seq != cp.last_seq {\n'
      + '            return Err(CoreError::CorruptedCheckpoint {\n'
      + '                reason: format!(\n'
      + '                    "last_seq mismatch: checkpoint={}, state={}",\n'
      + '                    cp.last_seq, state.last_seq\n'
      + '                ),\n'
      + '            });\n'
      + '        }\n'
      + '        state.verify_invariants()?;',
    bugReplacement: '',
    symptom: 'KernelState::restore_checkpoint accepts a checkpoint whose state_json digest is valid even when envelope metadata (such as run_id) disagrees with the embedded state or invariants are violated.',
    imports: `use axon_core::{BudgetUnitSpec, Command, CoreError, KernelState, sha256_hex};

fn initialized_checkpoint() -> axon_core::CheckpointData {
    let s = KernelState::new_empty();
    let out = s.transition(
        Command::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: "usd".into(),
                is_real_currency: false,
                initial: 100,
            }],
        },
        "run_a",
        "ev",
        None,
        1,
    ).unwrap();
    out.state.create_checkpoint(2).unwrap()
}
`,
    publicTest: `
#[test]
fn checkpoint_rejects_mismatched_run_id() {
    let mut cp = initialized_checkpoint();
    cp.run_id = "run_b".into();
    let err = KernelState::restore_checkpoint(&cp).unwrap_err();
    assert!(matches!(err, CoreError::CorruptedCheckpoint { .. }), "run_id mismatch must fail: {err:?}");
}
`,
    hidden: Object.freeze([`
#[test]
fn checkpoint_rejects_mismatched_last_seq() {
    let mut cp = initialized_checkpoint();
    cp.last_seq = 99;
    let err = KernelState::restore_checkpoint(&cp).unwrap_err();
    assert!(matches!(err, CoreError::CorruptedCheckpoint { .. }), "last_seq mismatch must fail: {err:?}");
}
`, `
#[test]
fn checkpoint_rejects_broken_budget_invariant() {
    let mut cp = initialized_checkpoint();
    let mut tampered = KernelState::restore_checkpoint(&cp).unwrap();
    tampered.budgets.get_mut("usd").unwrap().available = 999;
    let json = tampered.to_canonical_json().unwrap();
    cp.state_sha256 = sha256_hex(json.as_bytes());
    cp.state_json = json;
    let err = KernelState::restore_checkpoint(&cp).unwrap_err();
    assert!(matches!(err, CoreError::ConservationViolated { .. }), "broken budget invariant must fail: {err:?}");
}
`]),
    failureMatch: /checkpoint_rejects_mismatched_run_id --- FAILED/,
    leakMarkers: Object.freeze([
      'checkpoint_rejects_mismatched_last_seq',
      'checkpoint_rejects_broken_budget_invariant',
      'last_seq mismatch',
      'available = 999',
      'state.last_seq != cp.last_seq',
      'state.verify_invariants()?;',
    ]),
  }),
});

export function listTasks() {
  return Object.keys(TASKS);
}

export function getTask(taskId = DEFAULT_TASK) {
  const task = TASKS[taskId];
  if (!task) throw Error(`unknown task: ${taskId}`);
  return task;
}

function exact(value, keys) {
  return value && typeof value === 'object' && !Array.isArray(value)
    && Object.keys(value).length === keys.length && keys.every(k => Object.hasOwn(value, k));
}

export function parseCandidate(raw, excerpt, allowedFile = DEFAULT_FILE) {
  if (!raw.trim()) throw Error('empty');
  if (Buffer.byteLength(raw) > 16384) throw Error('oversize');
  let data;
  try {
    data = JSON.parse(raw);
  } catch {
    throw Error('protocol');
  }
  if (!exact(data, ['edits'])) throw Error('protocol');
  if (!exact(data.edits, [allowedFile])) throw Error('scope');
  // The schema has four keys. Count separators outside JSON strings so that
  // duplicate members (even escaped ones) can't be hidden by JSON.parse.
  const separators = raw.replace(/"(?:[^"\\]|\\.)*"/g, '').match(/:/g);
  if (separators?.length !== 4) throw Error('protocol');
  const edit = data.edits[allowedFile];
  if (!exact(edit, ['before', 'after'])
    || !Object.values(edit).every(s => typeof s === 'string' && s.isWellFormed() && s.trim() && !s.includes('\0'))) {
    throw Error('protocol');
  }
  const { before, after } = edit;
  const pos = excerpt.indexOf(before);
  if (before === after || pos < 0 || pos !== excerpt.lastIndexOf(before)) throw Error('context');
  return excerpt.slice(0, pos) + after + excerpt.slice(pos + before.length);
}

export function nextAttempt(statuses, options = {}) {
  const limit = options.limit ?? DEFAULT_LIMIT;
  if (statuses.includes('accepted')) throw Error('closed');
  if (statuses.includes('pending')) throw Error('pending');
  if (statuses.length >= limit) throw Error('limit');
  if (options.budget) {
    const { remaining, perAttempt } = options.budget;
    if (!Number.isSafeInteger(remaining) || !Number.isSafeInteger(perAttempt) || perAttempt <= 0 || remaining < perAttempt) {
      throw Error('budget');
    }
  }
  return statuses.length + 1;
}

export function verdict(publicPassed, hiddenPassed, options = {}) {
  if (options.budgetOk === false) return 'budget-failed';
  if (options.sandboxOk === false) return 'sandbox-failed';
  if (options.replayOk === false) return 'replay-failed';
  if (!publicPassed) return 'public-failed';
  if (hiddenPassed == null) return 'pending';
  return hiddenPassed ? 'accepted' : 'hidden-failed';
}

export function checkReplay(replayReport) {
  return Boolean(
    replayReport
    && replayReport.ok === true
    && replayReport.statesMatch === true
    && replayReport.dbTablesMatch === true
  );
}

export function checkDuplicateSubmission(attempts, origin, rawSha256, candidateSha256) {
  if (origin?.startsWith('job_') && attempts.some(a => a.origin === origin)) {
    throw Error('duplicate');
  }
  if (rawSha256 != null && attempts.some(a => a.sha256 === rawSha256)) {
    throw Error('duplicate');
  }
  if (candidateSha256 != null && attempts.some(a => a.candidateSha256 === candidateSha256)) {
    throw Error('duplicate');
  }
}

export function assertNoHiddenLeak(problemObj, task) {
  const serialized = JSON.stringify(problemObj);
  const markers = [
    ...(task.leakMarkers ?? []),
    task.baseline,
    'hiddenRun',
    'hiddenTest',
  ];
  for (const marker of markers) {
    if (marker && serialized.includes(marker)) {
      throw Error(`hidden-leak: ${marker}`);
    }
  }
  return true;
}

export function sanitizeFeedback(attemptRecord) {
  if (!attemptRecord || typeof attemptRecord !== 'object') {
    return { status: 'rejected', detail: 'invalid attempt record' };
  }
  const status = attemptRecord.status;
  if (status === 'hidden-failed') {
    return { status: 'rejected', detail: 'hidden evaluation details withheld' };
  }
  if (status === 'public-failed') {
    return { status: 'public-failed', detail: 'public check did not pass; return only valid JSON matching format' };
  }
  if (['empty', 'oversize', 'protocol', 'scope', 'context', 'encoding', 'duplicate', 'budget'].includes(status)) {
    return { status, detail: `candidate rejected during validation (${status}); return only the raw JSON object matching format` };
  }
  if (status === 'accepted') {
    return { status: 'accepted', detail: 'all checks passed' };
  }
  return { status: 'rejected', detail: 'candidate not accepted' };
}

const hash = data => createHash('sha256').update(data).digest('hex');

export function diffSummary(beforeText, afterText) {
  const a = beforeText.split('\n');
  const b = afterText.split('\n');
  let prefix = 0;
  while (prefix < a.length && prefix < b.length && a[prefix] === b[prefix]) prefix++;
  let suffix = 0;
  while (
    suffix < a.length - prefix
    && suffix < b.length - prefix
    && a[a.length - 1 - suffix] === b[b.length - 1 - suffix]
  ) suffix++;
  const removed = a.slice(prefix, a.length - suffix);
  const added = b.slice(prefix, b.length - suffix);
  const header = `@@ -${prefix + 1},${removed.length} +${prefix + 1},${added.length} @@`;
  const body = [
    header,
    ...removed.map(line => '-' + line),
    ...added.map(line => '+' + line),
  ].join('\n');
  return {
    startLine: prefix + 1,
    removedLines: removed.length,
    addedLines: added.length,
    diffSha256: hash(body),
    diffPreview: body.length > 2048 ? body.slice(0, 2048) + '\n...<truncated>' : body,
  };
}

const decode = bytes => new TextDecoder('utf-8', { fatal: true }).decode(bytes);
const read = path => readFileSync(path, 'utf8');
const load = path => JSON.parse(read(path));
const save = (path, value) => writeFileSync(path, JSON.stringify(value, null, 2) + '\n', { flag: 'wx' });

function git(cwd, ...args) {
  const p = spawnSync('git', args, { cwd, timeout: 30000, encoding: 'utf8' });
  if (p.status !== 0) throw p.error ?? Error(p.stderr);
  return p.stdout;
}

function fixture(task) {
  const good = git('.', 'show', task.baseline + ':' + task.file).replaceAll('\r\n', '\n');
  assert.equal(good.split(task.bugTarget).length, 2, `unique bug target for ${task.id}`);
  const broken = good.replace(task.bugTarget, task.bugReplacement);
  const start = broken.indexOf(task.excerptStart);
  assert.ok(start >= 0, `excerpt start for ${task.id}`);
  const end = task.excerptEnd ? broken.indexOf(task.excerptEnd, start) : broken.length;
  assert.ok(end > start, `excerpt end for ${task.id}`);
  const excerpt = broken.slice(start, end).trimEnd();
  assert.ok(good.includes(excerpt) === false || task.bugReplacement === '');
  assert.ok(broken.includes(excerpt));
  if (task.bugReplacement) {
    assert.ok(excerpt.includes(task.bugReplacement), `broken excerpt includes injected fault for ${task.id}`);
  }
  return { good, broken, excerpt };
}

function problem(task, excerpt) {
  const obj = {
    taskId: task.id,
    symptom: task.symptom,
    allowFiles: [task.file],
    maxAttempts: task.maxAttempts,
    logicalBudget: {
      initial: task.initialBudget,
      reservePerAttempt: task.reservePerAttempt,
      costPerAttempt: task.costPerAttempt,
    },
    timeoutMs: task.timeoutMs,
    instruction: 'No tools, files or delegation. Return only a JSON object. Replace one unique '
      + 'literal substring of the provided Rust excerpt. No Markdown or explanation.',
    format: { edits: { [task.file]: { before: '<exact substring>', after: '<replacement>' } } },
    source: excerpt,
  };
  assertNoHiddenLeak(obj, task);
  return obj;
}

function freeze(task) {
  const { good, broken, excerpt } = fixture(task);
  const question = problem(task, excerpt);
  return {
    taskId: task.id,
    baseline: task.baseline,
    allowFiles: [task.file],
    testFile: task.testFile,
    maxAttempts: task.maxAttempts,
    initialBudget: task.initialBudget,
    reservePerAttempt: task.reservePerAttempt,
    costPerAttempt: task.costPerAttempt,
    timeoutMs: task.timeoutMs,
    good: hash(good),
    broken: hash(broken),
    public: hash(task.imports + task.publicTest),
    hidden: task.hidden.map(test => hash(task.imports + test)),
    combined: hash(task.imports + task.hidden.join('')),
    problemSha256: hash(JSON.stringify(question)),
  };
}

function checkout(repo, task, initial, tests) {
  mkdirSync(repo);
  // Export only tracked package inputs. Never copy a live index or local history.
  const archive = spawnSync('git', ['archive', task.baseline, 'Cargo.toml', 'Cargo.lock', 'crates'],
    { timeout: 30000, maxBuffer: 32 << 20 });
  assert.equal(archive.status, 0, archive.stderr?.toString());
  const unpack = spawnSync('tar', ['-xf', '-', '-C', repo], { input: archive.stdout, timeout: 30000 });
  assert.equal(unpack.status, 0, unpack.stderr?.toString());
  git(repo, 'init', '-q');
  git(repo, 'config', 'core.autocrlf', 'false');
  git(repo, 'config', 'user.name', 'Trial');
  git(repo, 'config', 'user.email', 'trial@example.invalid');
  writeFileSync(join(repo, task.file), initial);
  writeFileSync(join(repo, task.testFile), tests, { flag: 'wx' });
  git(repo, 'add', '-f', '--', 'Cargo.toml', 'Cargo.lock', 'crates');
  git(repo, 'commit', '-qm', `Frozen ${task.id} test`);
  assert.equal(git(repo, 'show', 'HEAD:' + task.testFile), tests);
  return git(repo, 'rev-parse', 'HEAD').trim();
}

function resolveAxonExe() {
  if (process.env.AXON_BIN) return resolve(process.env.AXON_BIN);
  if (process.env.CARGO_TARGET_DIR) return resolve(process.env.CARGO_TARGET_DIR, 'debug/axon.exe');
  return resolve('target/debug/axon.exe');
}

function axon(dir, command, args) {
  const exe = resolveAxonExe();
  const log = join(dir, command);
  const scratch = mkdtempSync(join(realpathSync(tmpdir()), 'ax-'));
  try {
    const p = spawnSync(exe, [command, '--db', join(dir, 'run.db'), ...args, '--json'], {
      timeout: command === 'run' ? 540000 : 30000, maxBuffer: 8 << 20,
      env: { ...process.env, TMP: scratch, TEMP: scratch },
    });
    writeFileSync(log + '.stdout', p.stdout ?? '');
    writeFileSync(log + '.stderr', p.stderr ?? p.error?.message ?? '');
    save(log + '.exit', p.status);
    if (p.error) throw p.error;
    return { code: p.status, report: JSON.parse(p.stdout.toString()) };
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
}

function isIsolated(result) {
  return Boolean(
    result
    && result.sandbox?.backend === 'windows-lpac-job'
    && result.sandbox.networkCapabilities === false
    && !result.infraError
    && !result.timedOut
  );
}

// Each phase starts from a new Git repository. Hidden tests never appear in
// the public repo, even as deleted files in its history.
function evaluate(dir, task, initial, candidate, tests, count) {
  mkdirSync(dir);
  const repo = join(dir, 'repo');
  const head = checkout(repo, task, initial, tests);
  const taskPath = join(dir, 'task.json');
  const script = join(dir, 'script.json');
  save(taskPath, {
    schemaVersion: 1,
    taskId: task.taskId,
    title: task.title,
    prompt: task.prompt,
    verifier: 'cargo',
    allowFiles: [task.file],
    testFiles: [task.testFile],
    initialBudget: task.initialBudget,
    reservePerAttempt: task.reservePerAttempt,
    maxAttempts: 1,
  });
  save(script, {
    schemaVersion: 1,
    sourceKind: 'mock',
    attempts: [{ edits: { [task.file]: candidate }, summary: 'Fixed input', actualCost: 10 }],
  });
  const { code, report: run } = axon(dir, 'run', [
    '--repo', repo, '--task', taskPath, '--provider-script', script, '--timeout-ms', String(task.timeoutMs),
  ]);
  assert.ok(run.runId);
  const replay = axon(dir, 'replay', ['--run-id', run.runId]);
  const replayOk = replay.code === 0 && checkReplay(replay.report) && run.replay?.ok === true;
  assert.equal(run.attempts.length, 1);
  const [attempt] = run.attempts;
  const check = attempt.verification;
  assert.deepEqual(attempt.editedFiles, [task.file]);
  assert.ok(check, attempt.error);
  const sandboxOk = isIsolated(check);
  assert.equal(read(join(repo, task.testFile)), tests);
  assert.equal(git(repo, 'status', '--porcelain'), '');
  const result = {
    runId: run.runId,
    passed: check.passed,
    testsPassed: check.testsPassed,
    testsFailed: check.testsFailed,
    replayOk,
    sandboxOk,
    candidate: hash(candidate),
    tests: hash(tests),
  };
  if (check.passed === false) {
    assert.equal(code, 1);
    assert.equal(attempt.verificationStatus, 'failed');
    assert.equal(git(repo, 'rev-parse', 'HEAD').trim(), head);
    assert.ok(check.testsFailed > 0 || check.exitCode > 0, check.outputExcerpt);
    return result;
  }
  assert.equal(code, 0);
  assert.equal(run.ok, true);
  assert.equal(attempt.verificationStatus, 'passed');
  assert.equal(run.deliveryStatus, 'delivered');
  assert.equal(run.merge.status, 'applied');
  const postSandboxOk = isIsolated(run.postMergeVerify);
  for (const outcome of [check, run.postMergeVerify]) {
    assert.equal(outcome.passed, true);
    assert.equal(outcome.testsPassed, count);
    assert.equal(outcome.testsFailed, 0);
  }
  assert.equal(git(repo, 'diff', '--name-only', head, 'HEAD').trim(), task.file);
  assert.equal(git(repo, 'show', 'HEAD:' + task.file), candidate);
  assert.equal(read(join(repo, task.file)), candidate);
  return { ...result, sandboxOk: sandboxOk && postSandboxOk };
}

function prepare(root, task) {
  mkdirSync(root, { recursive: true });
  const { good, broken } = fixture(task);
  save(join(root, 'freeze.json'), freeze(task));
  const tests = task.imports + task.publicTest + task.hidden.join('');
  const healthy = evaluate(join(root, 'healthy'), task, broken, good, tests, 3);
  assert.equal(healthy.passed, true);
  assert.equal(healthy.replayOk, true);
  assert.equal(healthy.sandboxOk, true);
  const regression = evaluate(join(root, 'broken'), task, good, broken, tests, 3);
  assert.equal(regression.passed, false);
  assert.equal(regression.testsFailed, 3);
  assert.equal(regression.replayOk, true);
  assert.equal(regression.sandboxOk, true);
  const log = load(join(root, 'broken/run.stdout')).attempts[0].verification.outputExcerpt;
  assert.match(log, task.failureMatch);
  save(join(root, 'ready.json'), { taskId: task.id, healthy, regression });
}

const META_KEYS = new Set([
  'sourceKind', 'transport', 'humanIntervention', 'slotId', 'model',
  'costTier', 'latencyMs', 'fullTextChars', 'note', 'attemptIndex',
  'providerStatus', 'truncated',
]);

function sanitizeMeta(metaPath) {
  if (!metaPath) return null;
  const raw = load(metaPath);
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) throw Error('invalid meta');
  const out = {};
  for (const key of Object.keys(raw)) {
    if (META_KEYS.has(key)) out[key] = raw[key];
  }
  return out;
}

function cohortFromOrigin(origin) {
  if (origin === 'control') return 'control';
  if (origin.startsWith('control:')) return 'control-' + origin.slice('control:'.length);
  return 'blind';
}

function cohortFromArg(arg) {
  if (arg === undefined || arg === 'blind') return 'blind';
  if (arg === 'control') return 'control';
  if (arg.startsWith('control:')) {
    const label = arg.slice('control:'.length);
    if (!/^[a-zA-Z0-9_-]+$/.test(label)) throw Error('invalid cohort');
    return 'control-' + label;
  }
  if (/^control-[a-zA-Z0-9_-]+$/.test(arg)) return arg;
  throw Error('invalid cohort');
}

function history(dir, task) {
  const attempts = [];
  for (let i = 1; i <= task.maxAttempts; i++) {
    const slot = join(dir, String(i));
    if (!existsSync(slot)) break;
    const input = load(join(slot, 'input.json'));
    const result = join(slot, 'result.json');
    const fixed = join(slot, 'fixed.json');
    attempts.push({
      ...input,
      ...(existsSync(fixed) ? { candidateSha256: load(fixed).sha256, fixed: load(fixed) } : {}),
      ...(existsSync(result) ? load(result) : { status: 'pending' }),
    });
  }
  return attempts;
}

function rejectAttempt(dir, raw, input, reason) {
  const rejected = join(dir, `rejected-${Date.now()}-${randomUUID().slice(0, 8)}`);
  mkdirSync(rejected);
  writeFileSync(join(rejected, 'reply'), raw);
  save(join(rejected, 'reason.json'), { ...input, reason });
}

function receive(dir, task, path, origin, attempts, metaPath) {
  assert.match(origin, /^(control(?::[a-zA-Z0-9_-]+)?|job_[a-zA-Z0-9_-]+)$/);
  const raw = readFileSync(path);
  const rawSha = hash(raw);
  const provenance = sanitizeMeta(metaPath);
  const input = {
    origin,
    sha256: rawSha,
    logicalCost: task.costPerAttempt,
    ...(provenance ? { provenance } : {}),
  };
  const spent = attempts.reduce((sum, a) => sum + (a.logicalCost ?? task.costPerAttempt), 0);
  const remaining = task.initialBudget - spent;
  let number;
  try {
    number = nextAttempt(attempts.map(a => a.status), {
      limit: task.maxAttempts,
      budget: { remaining, perAttempt: task.costPerAttempt },
    });
    checkDuplicateSubmission(attempts, origin, rawSha, null);
  } catch (error) {
    rejectAttempt(dir, raw, input, error.message);
    throw error;
  }
  // Reserve the slot before decoding. Even empty replies consume the budget.
  const slot = join(dir, String(number));
  mkdirSync(slot);
  writeFileSync(join(slot, 'reply'), raw);
  save(join(slot, 'input.json'), input);
  const { broken, excerpt } = fixture(task);
  let edited;
  try {
    edited = parseCandidate(decode(raw), excerpt, task.file);
  } catch (error) {
    const status = error instanceof TypeError ? 'encoding' : error.message;
    save(join(slot, 'result.json'), { status, logicalCostSpent: task.costPerAttempt });
    throw error;
  }
  const candidate = broken.replace(excerpt, () => edited);
  const candidateSha256 = hash(candidate);
  try {
    checkDuplicateSubmission(attempts, null, null, candidateSha256);
  } catch (error) {
    save(join(slot, 'result.json'), {
      status: error.message,
      candidateSha256,
      logicalCostSpent: task.costPerAttempt,
    });
    throw error;
  }
  const editSummary = diffSummary(broken, candidate);
  const rawParsed = JSON.parse(decode(raw));
  const edit = rawParsed.edits[task.file];
  save(join(slot, 'fixed.json'), {
    sha256: candidateSha256,
    editBeforeSha256: hash(edit.before),
    editAfterSha256: hash(edit.after),
    appliedExactMatch: candidate.includes(edit.after) && broken.replace(edit.before, () => edit.after) === candidate,
    ...editSummary,
  });
}

function verify(dir, task, attempts) {
  const input = attempts.at(-1);
  assert.equal(input?.status, 'pending', 'no pending candidate');
  const slot = join(dir, String(attempts.length));
  const raw = readFileSync(join(slot, 'reply'));
  assert.equal(hash(raw), input.sha256);
  const { broken, excerpt } = fixture(task);
  const edited = parseCandidate(decode(raw), excerpt, task.file);
  const candidate = broken.replace(excerpt, () => edited);
  const fixedMeta = load(join(slot, 'fixed.json'));
  assert.equal(hash(candidate), fixedMeta.sha256);
  const publicRun = evaluate(join(slot, 'public'), task, broken, candidate, task.imports + task.publicTest, 1);
  const hiddenRun = publicRun.passed
    ? evaluate(join(slot, 'hidden'), task, broken, candidate, task.imports + task.hidden.join(''), 2)
    : null;
  const replayVerified = Boolean(publicRun.replayOk && (hiddenRun == null || hiddenRun.replayOk));
  const sandboxVerified = Boolean(publicRun.sandboxOk && (hiddenRun == null || hiddenRun.sandboxOk));
  const spent = attempts.reduce((sum, a) => sum + (a.logicalCost ?? task.costPerAttempt), 0);
  const budgetOk = spent <= task.initialBudget;
  const status = verdict(publicRun.passed, hiddenRun?.passed, {
    replayOk: replayVerified,
    sandboxOk: sandboxVerified,
    budgetOk,
  });
  save(join(slot, 'result.json'), {
    status,
    publicRun,
    hiddenRun,
    replayVerified,
    sandboxVerified,
    budgetOk,
    logicalCostSpent: input.logicalCost ?? task.costPerAttempt,
  });
  console.log(status);
  if (status !== 'accepted') process.exitCode = 1;
}

function parseCliArgs(argv) {
  const positional = [];
  let taskId = null;
  let metaPath = null;
  for (let i = 0; i < argv.length; i++) {
    const token = argv[i];
    if (token === '--task') {
      taskId = argv[++i];
      if (!taskId) throw Error('missing --task value');
    } else if (token === '--meta') {
      metaPath = argv[++i];
      if (!metaPath) throw Error('missing --meta value');
    } else {
      positional.push(token);
    }
  }
  return { positional, taskId, metaPath };
}

function handle(root, task, ready, action, arg, origin, metaPath) {
  const question = problem(task, fixture(task).excerpt);
  const exported = join(root, 'problem.json');
  if (action === 'export') {
    assertNoHiddenLeak(question, task);
    return save(exported, question);
  }
  assert.deepEqual(load(exported), question);
  const cohort = action === 'receive' ? cohortFromOrigin(origin) : cohortFromArg(arg);
  const dir = join(root, cohort);
  mkdirSync(dir, { recursive: true });
  const attempts = history(dir, task);
  switch (action) {
    case 'receive':
      return receive(dir, task, arg, origin, attempts, metaPath);
    case 'verify':
      return verify(dir, task, attempts);
    case 'report': {
      const accepted = attempts.some(a => a.status === 'accepted');
      const spent = attempts.reduce((sum, a) => sum + (a.logicalCost ?? task.costPerAttempt), 0);
      const result = {
        taskId: task.id,
        baseline: task.baseline,
        cohort,
        budget: {
          initial: task.initialBudget,
          reservePerAttempt: task.reservePerAttempt,
          costPerAttempt: task.costPerAttempt,
          spent,
          remaining: Math.max(0, task.initialBudget - spent),
        },
        transport: cohort.startsWith('control') ? 'scripted control' : 'operator import / mock provider script',
        ready,
        attempts,
        count: attempts.length,
        firstHit: attempts[0]?.status === 'accepted',
        accepted,
        bestHiddenPassed: Math.max(0, ...attempts.map(a => a.hiddenRun?.testsPassed ?? 0)),
      };
      console.log(JSON.stringify(result, null, 2));
      return;
    }
    default:
      throw Error('expected prepare, export, receive, verify or report');
  }
}

function main(argv) {
  assert.equal(process.platform, 'win32', 'requires Windows LPAC');
  const { positional, taskId, metaPath } = parseCliArgs(argv);
  const [action, path, arg, origin] = positional;
  const root = resolve(path);
  assert.ok(root.startsWith(resolve('.local/runs') + sep));
  if (action === 'prepare') {
    const task = getTask(taskId ?? DEFAULT_TASK);
    return prepare(root, task);
  }
  const frozen = load(join(root, 'freeze.json'));
  const task = getTask(taskId ?? frozen.taskId ?? DEFAULT_TASK);
  assert.deepEqual(frozen, freeze(task));
  const ready = load(join(root, 'ready.json'));
  assert.equal(ready.healthy.testsPassed, 3);
  assert.equal(ready.regression.testsFailed, 3);
  return handle(root, task, ready, action, arg, origin, metaPath);
}

if (import.meta.main) main(process.argv.slice(2));
