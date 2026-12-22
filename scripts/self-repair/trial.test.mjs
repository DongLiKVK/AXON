import test from 'node:test';
import assert from 'node:assert/strict';
import { parseCandidate, nextAttempt, verdict } from './trial.mjs';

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
