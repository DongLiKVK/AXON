import test from 'node:test';
import assert from 'node:assert/strict';
import {
  assertNoHiddenLeak,
  checkDuplicateSubmission,
  checkReplay,
  diffSummary,
  getTask,
  listTasks,
  nextAttempt,
  parseCandidate,
  sanitizeFeedback,
  verdict,
} from './trial.mjs';

const file = 'crates/axon-provider/src/resilience.rs';
const source = 'first\nbroken\nlast';
const change = { before: 'broken', after: 'replacement' };
const encode = edits => JSON.stringify({ edits });
const valid = encode({ [file]: change });
const parse = raw => parseCandidate(raw, source);

test('reject edits outside the exact source path', () => {
  for (const name of [file + '.bak', file.toUpperCase(), './' + file, 'other.rs',
    'crates/axon-provider/tests/public.rs', 'scripts/self-repair/trial.test.mjs']) {
    assert.throws(() => parse(encode({ [name]: change })), /scope/, 'outside whitelist');
  }
  assert.throws(() => parse(encode({ [file]: change, 'tests/extra.rs': change })), /scope/);
});

test('empty and malformed replies consume attempts without edits', () => {
  for (const raw of ['', ' \n', 'no JSON', 'null', '[]', '{}', encode({}), encode([change]),
    encode({ [file]: '' }), valid + '\nexplanation', '{"edits":{},' + valid.slice(1),
    JSON.stringify({ edits: { [file]: change }, testFiles: [] })]) {
    assert.throws(() => parse(raw));
  }
});

test('only one nonempty unambiguous literal replacement is allowed', () => {
  for (const edit of [{ ...change, after: '' }, { ...change, before: '' },
    { ...change, before: 'missing' }, { ...change, after: 'broken' }, { ...change, extra: true }]) {
    assert.throws(() => parse(encode({ [file]: edit })));
  }
  assert.throws(() => parseCandidate(valid, 'brokenbroken'));
  assert.equal(parse(valid), 'first\nreplacement\nlast');
  assert.equal(parse(encode({ [file]: { ...change, after: '$&' } })), 'first\n$&\nlast');
});

test('two failures end the trial and a pending or successful attempt blocks retries', () => {
  assert.equal(nextAttempt([]), 1);
  assert.equal(nextAttempt(['empty']), 2);
  assert.throws(() => nextAttempt(['empty', 'scope']), /limit/);
  assert.throws(() => nextAttempt(['pending']), /pending/);
  assert.throws(() => nextAttempt(['accepted']), /closed/);
});

test('public success alone never qualifies a repair', () => {
  assert.equal(verdict(false, null), 'public-failed');
  assert.equal(verdict(true, false), 'hidden-failed');
  assert.equal(verdict(true, null), 'pending');
  assert.equal(verdict(true, true), 'accepted');
});

test('multi-task catalog exposes four frozen isolatable tasks without leaking hidden markers', () => {
  const ids = listTasks();
  assert.deepEqual(ids.sort(), ['budget', 'context', 'permit', 'recovery']);
  for (const id of ids) {
    const task = getTask(id);
    assert.ok(task.baseline.length === 40);
    assert.ok(task.file.endsWith('.rs'));
    assert.ok(task.testFile.endsWith('.rs'));
    assert.equal(task.hidden.length, 2);
    const problem = {
      taskId: task.id,
      symptom: task.symptom,
      allowFiles: [task.file],
      maxAttempts: task.maxAttempts,
      source: 'clean broken excerpt without answers',
    };
    assert.equal(assertNoHiddenLeak(problem, task), true);
    assert.throws(
      () => assertNoHiddenLeak({ ...problem, source: task.leakMarkers[0] }, task),
      /hidden-leak/,
    );
    assert.throws(
      () => assertNoHiddenLeak({ ...problem, note: task.baseline }, task),
      /hidden-leak/,
    );
    assert.throws(
      () => assertNoHiddenLeak({ ...problem, extra: 'hiddenRun' }, task),
      /hidden-leak/,
    );
  }
  assert.throws(() => getTask('missing'), /unknown task/);
});

test('budget exhaustion, replay failure, and sandbox failure veto acceptance', () => {
  assert.throws(
    () => nextAttempt(['empty'], { limit: 3, budget: { remaining: 29, perAttempt: 30 } }),
    /budget/,
  );
  assert.equal(nextAttempt(['empty'], { limit: 3, budget: { remaining: 30, perAttempt: 30 } }), 2);
  assert.equal(verdict(true, true, { budgetOk: false }), 'budget-failed');
  assert.equal(verdict(true, true, { sandboxOk: false }), 'sandbox-failed');
  assert.equal(verdict(true, true, { replayOk: false }), 'replay-failed');
  assert.equal(checkReplay({ ok: true, statesMatch: true, dbTablesMatch: true }), true);
  assert.equal(checkReplay({ ok: true, statesMatch: false, dbTablesMatch: true }), false);
  assert.equal(checkReplay({ ok: true, statesMatch: true, dbTablesMatch: false }), false);
  assert.equal(checkReplay({ ok: false, statesMatch: true, dbTablesMatch: true }), false);
  assert.equal(checkReplay(null), false);
});

test('duplicate origins, duplicate raw replies, and duplicate candidates are rejected', () => {
  const attempts = [{ origin: 'job_abc', sha256: 'r1', candidateSha256: 'c1', status: 'public-failed' }];
  assert.throws(() => checkDuplicateSubmission(attempts, 'job_abc', 'r2', null), /duplicate/);
  assert.throws(() => checkDuplicateSubmission(attempts, 'job_def', 'r1', null), /duplicate/);
  assert.throws(() => checkDuplicateSubmission(attempts, 'job_def', 'r2', 'c1'), /duplicate/);
  assert.doesNotThrow(() => checkDuplicateSubmission(attempts, 'job_def', 'r2', 'c2'));
  assert.doesNotThrow(() => checkDuplicateSubmission(attempts, 'control:other', 'r2', 'c2'));
});

test('feedback sanitization never leaks hidden test details or excerpts', () => {
  const hiddenFailure = {
    status: 'hidden-failed',
    hiddenRun: {
      passed: false,
      outputExcerpt: 'budget_refund_settle_preserves_unknown_hold FAILED',
    },
    publicRun: { passed: true, outputExcerpt: 'ok' },
  };
  const feedback = sanitizeFeedback(hiddenFailure);
  assert.equal(feedback.status, 'rejected');
  const text = JSON.stringify(feedback);
  assert.ok(!text.includes('budget_refund_settle_preserves_unknown_hold'));
  assert.ok(!text.includes('hiddenRun'));
  assert.ok(!text.includes('outputExcerpt'));

  const diff = diffSummary('a\nb\nc', 'a\nB\nc');
  assert.equal(diff.removedLines, 1);
  assert.equal(diff.addedLines, 1);
  assert.match(diff.diffSha256, /^[a-f0-9]{64}$/);
  assert.match(diff.diffPreview, /-b\n\+B/);
});

test('custom allowedFile parameter scopes edits per task', () => {
  const budgetFile = 'crates/axon-core/src/budget.rs';
  const payload = JSON.stringify({ edits: { [budgetFile]: { before: 'broken', after: 'fixed' } } });
  assert.throws(() => parseCandidate(payload, source), /scope/);
  assert.equal(parseCandidate(payload, source, budgetFile), 'first\nfixed\nlast');
});
