// From the worktree root, after building axon-cli, use a new directory per trial:
// node scripts/self-repair/trial.mjs prepare .local/runs/<iteration>/<trial>
// Use the same directory after each command, in this order:
// export DIR, receive DIR REPLY_FILE JOB_ID, verify DIR, report DIR.
// For controls, set JOB_ID to control and append control to verify/report.
// Only problem.json may leave the evaluator. A job ID is provenance supplied by
// the operator, not proof of generation. Use "control" for scripted inputs.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join, resolve, sep } from 'node:path';

const baseline = '28996ebf4a9228779afcf6eab1dacbb3669f508b';
const file = 'crates/axon-provider/src/resilience.rs';
const target = 'crates/axon-provider/tests/permit_trial.rs';
const limit = 2;

function exact(value, keys) {
  return value && typeof value === 'object' && !Array.isArray(value)
    && Object.keys(value).length === keys.length && keys.every(k => Object.hasOwn(value, k));
}

export function parseCandidate(raw, excerpt) {
  if (!raw.trim()) throw Error('empty');
  if (Buffer.byteLength(raw) > 16384) throw Error('oversize');
  let data;
  try {
    data = JSON.parse(raw);
  } catch {
    throw Error('protocol');
  }
  if (!exact(data, ['edits'])) throw Error('protocol');
  if (!exact(data.edits, [file])) throw Error('scope');
  // The schema has four keys. Count separators outside JSON strings so that
  // duplicate members (even escaped ones) can't be hidden by JSON.parse.
  const separators = raw.replace(/"(?:[^"\\]|\\.)*"/g, '').match(/:/g);
  if (separators?.length !== 4) throw Error('protocol');
  const edit = data.edits[file];
  if (!exact(edit, ['before', 'after'])
    || !Object.values(edit).every(s => typeof s === 'string' && s.isWellFormed() && s.trim() && !s.includes('\0'))) {
    throw Error('protocol');
  }
  const { before, after } = edit;
  const pos = excerpt.indexOf(before);
  if (before === after || pos < 0 || pos !== excerpt.lastIndexOf(before)) throw Error('context');
  return excerpt.slice(0, pos) + after + excerpt.slice(pos + before.length);
}

export function nextAttempt(statuses) {
  if (statuses.includes('accepted')) throw Error('closed');
  if (statuses.includes('pending')) throw Error('pending');
  if (statuses.length >= limit) throw Error('limit');
  return statuses.length + 1;
}

export function verdict(publicPassed, hiddenPassed) {
  if (!publicPassed) return 'public-failed';
  if (hiddenPassed == null) return 'pending';
  return hiddenPassed ? 'accepted' : 'hidden-failed';
}

const imports = 'use axon_provider::BackpressureLimiter;\n';
const publicTest = `
#[test]
fn released_slot() {
    let limiter = BackpressureLimiter::new(1);
    let guard = limiter.try_acquire().unwrap();
    assert_eq!(limiter.in_flight(), 1);
    drop(guard);
    assert_eq!(limiter.in_flight(), 0, "single release");
}
`;
const hidden = [`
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
`];

const hash = data => createHash('sha256').update(data).digest('hex');
const decode = bytes => new TextDecoder('utf-8', { fatal: true }).decode(bytes);
const read = path => readFileSync(path, 'utf8');
const load = path => JSON.parse(read(path));
const save = (path, value) => writeFileSync(path, JSON.stringify(value, null, 2) + '\n', { flag: 'wx' });

function git(cwd, ...args) {
  const p = spawnSync('git', args, { cwd, timeout: 30000, encoding: 'utf8' });
  if (p.status !== 0) throw p.error ?? Error(p.stderr);
  return p.stdout;
}

function fixture() {
  const good = git('.', 'show', baseline + ':' + file);
  const release = '*active = active.saturating_sub(1);';
  assert.equal(good.split(release).length, 2);
  const broken = good.replace(release, '*active = active.saturating_sub(0);');
  const excerpt = broken.slice(broken.indexOf('/// Bounded concurrency'),
    broken.indexOf('/// Circuit breaker state')).trimEnd();
  assert.ok(excerpt.includes('saturating_sub(0)'));
  return { good, broken, excerpt };
}

function freeze() {
  const { good, broken } = fixture();
  return { baseline, good: hash(good), broken: hash(broken), public: hash(imports + publicTest),
    hidden: hidden.map(test => hash(imports + test)), combined: hash(imports + hidden.join('')) };
}

function checkout(repo, initial, tests) {
  mkdirSync(repo);
  // Export only tracked package inputs. Never copy a live index or local history.
  const archive = spawnSync('git', ['archive', baseline, 'Cargo.toml', 'Cargo.lock', 'crates'],
    { timeout: 30000, maxBuffer: 32 << 20 });
  assert.equal(archive.status, 0, archive.stderr?.toString());
  const unpack = spawnSync('tar', ['-xf', '-', '-C', repo], { input: archive.stdout, timeout: 30000 });
  assert.equal(unpack.status, 0, unpack.stderr?.toString());
  git(repo, 'init', '-q');
  git(repo, 'config', 'core.autocrlf', 'false');
  git(repo, 'config', 'user.name', 'Trial');
  git(repo, 'config', 'user.email', 'trial@example.invalid');
  writeFileSync(join(repo, file), initial);
  writeFileSync(join(repo, target), tests, { flag: 'wx' });
  git(repo, 'add', '-f', '--', 'Cargo.toml', 'Cargo.lock', 'crates');
  git(repo, 'commit', '-qm', 'Frozen permit test');
  assert.equal(git(repo, 'show', 'HEAD:' + target), tests);
  return git(repo, 'rev-parse', 'HEAD').trim();
}

function axon(dir, command, args) {
  const exe = resolve('target/debug/axon.exe');
  const log = join(dir, command);
  const p = spawnSync(exe, [command, '--db', join(dir, 'run.db'), ...args, '--json'], {
    timeout: command === 'run' ? 540000 : 30000, maxBuffer: 8 << 20,
    env: { ...process.env, TMP: dir, TEMP: dir },
  });
  writeFileSync(log + '.stdout', p.stdout ?? '');
  writeFileSync(log + '.stderr', p.stderr ?? p.error?.message ?? '');
  save(log + '.exit', p.status);
  if (p.error) throw p.error;
  return { code: p.status, report: JSON.parse(p.stdout.toString()) };
}

function isolated(result) {
  assert.equal(result.sandbox?.backend, 'windows-lpac-job', result.outputExcerpt);
  assert.equal(result.sandbox.networkCapabilities, false);
  assert.ok(!result.infraError && !result.timedOut, result.outputExcerpt);
}

// Each phase starts from a new Git repository. Hidden tests never appear in
// the public repo, even as deleted files in its history.
function evaluate(dir, initial, candidate, tests, count) {
  mkdirSync(dir);
  const repo = join(dir, 'repo');
  const head = checkout(repo, initial, tests);
  const task = join(dir, 'task.json');
  const script = join(dir, 'script.json');
  save(task, { schemaVersion: 1, taskId: 'permit-trial', title: 'Permit accounting',
    prompt: 'Repair permit accounting.', verifier: 'cargo', allowFiles: [file],
    testFiles: [target], initialBudget: 100, reservePerAttempt: 30, maxAttempts: 1 });
  save(script, { schemaVersion: 1, sourceKind: 'mock',
    attempts: [{ edits: { [file]: candidate }, summary: 'Fixed input', actualCost: 10 }] });
  const { code, report: run } = axon(dir, 'run', [
    '--repo', repo, '--task', task, '--provider-script', script, '--timeout-ms', '240000',
  ]);
  assert.ok(run.runId);
  const replay = axon(dir, 'replay', ['--run-id', run.runId]);
  assert.equal(replay.code, 0);
  for (const key of ['ok', 'statesMatch', 'dbTablesMatch']) assert.equal(replay.report[key], true);
  assert.equal(run.replay.ok, true);
  assert.equal(run.attempts.length, 1);
  const [attempt] = run.attempts;
  const check = attempt.verification;
  assert.deepEqual(attempt.editedFiles, [file]);
  assert.ok(check, attempt.error);
  isolated(check);
  assert.equal(read(join(repo, target)), tests);
  assert.equal(git(repo, 'status', '--porcelain'), '');
  const result = { runId: run.runId, passed: check.passed, testsPassed: check.testsPassed,
    testsFailed: check.testsFailed, candidate: hash(candidate), tests: hash(tests) };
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
  isolated(run.postMergeVerify);
  for (const outcome of [check, run.postMergeVerify]) {
    assert.equal(outcome.passed, true);
    assert.equal(outcome.testsPassed, count);
    assert.equal(outcome.testsFailed, 0);
  }
  assert.equal(git(repo, 'diff', '--name-only', head, 'HEAD').trim(), file);
  assert.equal(git(repo, 'show', 'HEAD:' + file), candidate);
  assert.equal(read(join(repo, file)), candidate);
  return result;
}

function prepare(root) {
  mkdirSync(root);
  const { good, broken } = fixture();
  save(join(root, 'freeze.json'), freeze());
  const tests = imports + publicTest + hidden.join('');
  const healthy = evaluate(join(root, 'healthy'), broken, good, tests, 3);
  assert.equal(healthy.passed, true);
  const regression = evaluate(join(root, 'broken'), good, broken, tests, 3);
  assert.equal(regression.passed, false);
  assert.equal(regression.testsFailed, 3);
  const log = load(join(root, 'broken/run.stdout')).attempts[0].verification.outputExcerpt;
  assert.match(log, /single release/);
  save(join(root, 'ready.json'), { healthy, regression });
}

function main([action, path, reply, origin]) {
  assert.equal(process.platform, 'win32', 'requires Windows LPAC');
  const root = resolve(path);
  assert.ok(root.startsWith(resolve('.local/runs') + sep));
  if (action === 'prepare') return prepare(root);
  assert.deepEqual(load(join(root, 'freeze.json')), freeze());
  const ready = load(join(root, 'ready.json'));
  assert.equal(ready.healthy.testsPassed, 3);
  assert.equal(ready.regression.testsFailed, 3);
  return handle(root, ready, action, reply, origin);
}

function problem(excerpt) {
  return {
    symptom: 'Dropping a single permit leaves in_flight() at 1 instead of 0.',
    allowFiles: [file], maxAttempts: limit,
    instruction: 'No tools, files or delegation. Return only a JSON object. Replace one unique '
      + 'literal substring of the provided Rust excerpt. No Markdown or explanation.',
    format: { edits: { [file]: { before: '<exact substring>', after: '<replacement>' } } },
    source: excerpt,
  };
}

function history(dir) {
  const attempts = [];
  for (let i = 1; i <= limit; i++) {
    const slot = join(dir, String(i));
    if (!existsSync(slot)) break;
    const input = load(join(slot, 'input.json'));
    const result = join(slot, 'result.json');
    attempts.push({ ...input, ...(existsSync(result) ? load(result) : { status: 'pending' }) });
  }
  return attempts;
}

function receive(dir, path, origin, attempts) {
  assert.match(origin, /^(control|job_[a-zA-Z0-9_-]+)$/);
  const raw = readFileSync(path);
  const input = { origin, sha256: hash(raw) };
  let number;
  try {
    number = nextAttempt(attempts.map(a => a.status));
    if (origin !== 'control' && attempts.some(a => a.origin === origin)) throw Error('duplicate');
  } catch (error) {
    const rejected = join(dir, 'rejected-' + Date.now());
    mkdirSync(rejected);
    writeFileSync(join(rejected, 'reply'), raw);
    save(join(rejected, 'reason.json'), { ...input, reason: error.message });
    throw error;
  }
  // Reserve the slot before decoding. Even empty replies consume the budget.
  const slot = join(dir, String(number));
  mkdirSync(slot);
  writeFileSync(join(slot, 'reply'), raw);
  save(join(slot, 'input.json'), input);
  const { broken, excerpt } = fixture();
  let edited;
  try {
    edited = parseCandidate(decode(raw), excerpt);
  } catch (error) {
    const status = error instanceof TypeError ? 'encoding' : error.message;
    save(join(slot, 'result.json'), { status });
    throw error;
  }
  const candidate = broken.replace(excerpt, () => edited);
  save(join(slot, 'fixed.json'), { sha256: hash(candidate) });
}

function verify(dir, attempts) {
  const input = attempts.at(-1);
  assert.equal(input?.status, 'pending', 'no pending candidate');
  const slot = join(dir, String(attempts.length));
  const raw = readFileSync(join(slot, 'reply'));
  assert.equal(hash(raw), input.sha256);
  const { broken, excerpt } = fixture();
  const edited = parseCandidate(decode(raw), excerpt);
  const candidate = broken.replace(excerpt, () => edited);
  assert.equal(hash(candidate), load(join(slot, 'fixed.json')).sha256);
  const publicRun = evaluate(join(slot, 'public'), broken, candidate, imports + publicTest, 1);
  const hiddenRun = publicRun.passed
    ? evaluate(join(slot, 'hidden'), broken, candidate, imports + hidden.join(''), 2)
    : null;
  const status = verdict(publicRun.passed, hiddenRun?.passed);
  save(join(slot, 'result.json'), { status, publicRun, hiddenRun });
  console.log(status);
  if (status !== 'accepted') process.exitCode = 1;
}

function handle(root, ready, action, arg, origin) {
  const question = problem(fixture().excerpt);
  const exported = join(root, 'problem.json');
  if (action === 'export') return save(exported, question);
  assert.deepEqual(load(exported), question);
  if (action !== 'receive' && arg !== undefined && arg !== 'control') throw Error('invalid cohort');
  const cohort = (action === 'receive' ? origin : arg) === 'control' ? 'control' : 'blind';
  const dir = join(root, cohort);
  mkdirSync(dir, { recursive: true });
  const attempts = history(dir);
  switch (action) {
    case 'receive':
      return receive(dir, arg, origin, attempts);
    case 'verify':
      return verify(dir, attempts);
    case 'report': {
      const accepted = attempts.some(a => a.status === 'accepted');
      const result = { baseline, cohort, transport: 'operator import / mock provider script',
        ready, attempts, count: attempts.length, firstHit: attempts[0]?.status === 'accepted',
        accepted,
        bestHiddenPassed: Math.max(0, ...attempts.map(a => a.hiddenRun?.testsPassed ?? 0)) };
      console.log(JSON.stringify(result, null, 2));
      return;
    }
    default:
      throw Error('expected prepare, export, receive, verify or report');
  }
}

if (import.meta.main) main(process.argv.slice(2));
