import test from 'node:test';
import assert from 'node:assert/strict';
import { join, resolve } from 'node:path';
import { firstRun, judge, render } from './start.mjs';

const root = resolve('中文 路径', 'Axon 工程');
const binary = join(root, 'target', 'debug', process.platform === 'win32' ? 'axon.exe' : 'axon');
const run_id = 'run_123';
const demo = { ok: true, run_id, fourState: { deliveryStatus: 'delivered' } };
const replay = { ok: true, run_id, statesMatch: true, dbTablesMatch: true, conservationOk: true };
const result = (value, status = 0) => ({ status, stdout: JSON.stringify(value) });

function fixture(overrides = {}, failureStage, failure) {
  const calls = [];
  let created = 0;
  const io = {
    root, node: '20.0.0',
    isExecutable: file => file === binary,
    newDatabase: () => join(root, '私有 目录', String(++created), 'demo.db'),
    run(file, args) {
      calls.push([file, ...args]);
      if (file === binary && args[0] === failureStage) return failure;
      if (file === binary) return result(args[0] === 'demo' ? demo : replay);
      const version = { git: 'git version 2.46', cargo: 'cargo 1.90', rustc: 'rustc 1.90.0' };
      assert.ok(Object.hasOwn(version, file), 'unexpected command: ' + file);
      return { status: 0, stdout: args[0] === 'rev-parse' ? 'a'.repeat(40) : version[file] };
    },
    ...overrides,
  };
  return { calls, execute: (...args) => firstRun(args, io), count: () => created };
}

test('a zero exit cannot turn a failed replay into success', () => {
  const verdict = judge('replay', result({ ...replay, ok: false }), run_id);
  assert.equal(verdict.ok, false, 'reject replay.ok=false even on exit 0');
  assert.notEqual(verdict.exitCode, 0);
});

test('replay must verify the requested run and every invariant', () => {
  for (const patch of [
    { statesMatch: false }, { dbTablesMatch: false }, { conservationOk: false },
    { statesMatch: 'true' }, { dbTablesMatch: null }, { run_id: 'another' },
  ]) {
    assert.equal(judge('replay', result({ ...replay, ...patch }), run_id).ok, false);
  }
});

test('no arguments and --check probe only, with an explicit next step', () => {
  const f = fixture();
  const check = f.execute();
  assert.deepEqual(check, f.execute('--check', '--json'));
  assert.equal(check.ok, true);
  assert.equal(check.head, 'a'.repeat(40));
  assert.equal(check.binary, binary);
  assert.match(check.next, /start\.mjs --demo/);
  assert.match(render(check), /LPAC/);
  assert.equal(f.count(), 0);
  assert.equal(f.calls.some(([file]) => file === binary), false);
});

test('help, optional blank feedback and invalid flags never execute', () => {
  const f = fixture();
  assert.match(render(f.execute('--help')), /--check.*--demo/s);
  assert.deepEqual(f.execute('--feedback-template').feedback, {
    completed: null, neededHelp: null, wouldReuse: null, maintenanceMinutes: null,
  });
  for (const bad of ['--chek', '--check', '--feedback-template', '--bin']) {
    assert.equal(f.execute('--demo', bad).exitCode, 2);
  }
  assert.equal(f.calls.length, 0);
});

test('missing artifact gives an offline build command and never probes axon on PATH', () => {
  const f = fixture({ isExecutable: () => false });
  const report = f.execute('--demo');
  assert.equal(report.ok, false);
  assert.match(report.next, /cargo build .*--offline.*--bin axon/);
  assert.equal(f.count(), 0);
  assert.equal(f.calls.some(([file]) => /axon(\.exe)?$/i.test(file)), false);
});

test('old Node blocks execution; failed Git probe cannot claim readiness', () => {
  for (const opts of [{ node: '16.20.0' }, { node: '18.0.0' },
    { run: () => ({ status: 1, stderr: 'missing' }) }]) {
    const f = fixture(opts);
    assert.equal(f.execute('--demo').ok, false);
    assert.equal(f.count(), 0);
  }
});

test('each invocation gets its own DB and preserves Unicode, spaces and run ID', () => {
  const f = fixture();
  const first = f.execute('--demo', '--json');
  const second = f.execute('--demo');
  assert.equal(first.ok, true);
  assert.equal(first.runId, run_id);
  assert.equal(first.exitCode, 0);
  assert.notEqual(first.db, second.db);
  assert.deepEqual(f.calls.filter(([file]) => file === binary), [first, second].flatMap(({ db }) => [
    [binary, 'demo', '--db', db, '--json'],
    [binary, 'replay', '--db', db, '--run-id', run_id, '--json'],
  ]));
});

function withFailure(stage, failure) {
  const { calls, execute } = fixture({}, stage, failure);
  const report = execute('--demo');
  assert.equal(report.ok, false);
  assert.equal(report.stage, stage);
  assert.notEqual(report.exitCode, 0);
  if (stage === 'demo') assert.equal(calls.some(([, command]) => command === 'replay'), false);
  return report;
}

test('nonzero exit overrides valid JSON and keeps diagnostics at either stage', () => {
  for (const stage of ['demo', 'replay']) {
    const report = withFailure(stage, { ...result(stage === 'demo' ? demo : replay, 17), stderr: 'LPAC denied' });
    assert.equal(report.exitCode, 17);
    assert.match(render(report), /LPAC denied/);
  }
});

test('invalid JSON, launch errors and signals fail closed', () => {
  for (const stage of ['demo', 'replay']) {
    for (const response of [{ status: 0, stdout: '{' }, result(null),
      { status: null, signal: 'SIGTERM' }, { error: new Error('ENOENT') }]) {
      withFailure(stage, response);
    }
  }
});

test('demo rejects missing, wrong-type and blank IDs or failed delivery before replay', () => {
  for (const value of [{ ...demo, run_id: null, runId: 'other' }, { ...demo, run_id: 4 },
    { ...demo, run_id: ' ' }, { ...demo, ok: false },
    { ok: true, run_id }, { ...demo, fourState: { deliveryStatus: 'failed' } }]) {
    withFailure('demo', result(value));
  }
});

test('database creation failure is actionable', () => {
  const f = fixture({ newDatabase() { throw new Error('EACCES'); } });
  const report = f.execute('--demo');
  assert.equal(report.ok, false);
  assert.match(render(report), /EACCES/);
});
