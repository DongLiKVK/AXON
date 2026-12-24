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

const SHA_A = 'a'.repeat(64);
const SHA_B = 'b'.repeat(64);
const LOCK_SHA = 'c'.repeat(64);
const COMMIT_A = '1234567890abcdef1234567890abcdef12345678';
const COMMIT_B = 'fedcba0987654321fedcba0987654321fedcba09';
const customBin = join(root, 'dist', 'axon');
const manifestPath = join(root, 'dist', 'build-manifest.json');
const manifestObj = {
  binary: { sha256: SHA_A },
  build: { version: '0.2.0-rc.1', gitCommit: COMMIT_A, gitStatus: 'clean', cargoLockSha256: LOCK_SHA },
};
const versionObj = {
  version: '0.2.0-rc.1',
  gitCommit: COMMIT_A,
  gitStatus: 'clean',
  cargoLockSha256: LOCK_SHA,
  binarySha256: SHA_A,
};
const doctorObj = {
  ok: true,
  l0CommandGuard: { ok: true },
  vmBackendImplemented: false,
  host: { os: 'windows', windowsBuild: 22631 },
};

function enhancedFixture({
  binPath = customBin,
  files = {},
  sha256 = SHA_A,
  versionResponse = result(versionObj),
  doctorResponse = result(doctorObj),
  gitAvailable = true,
  io: ioOverrides = {},
} = {}) {
  const fileMap = { [manifestPath]: JSON.stringify(manifestObj), ...files };
  const written = new Map();
  const workDirs = [];
  const io = {
    root,
    node: '20.0.0',
    env: {},
    isExecutable: file => file === binPath,
    readFile(file) {
      if (Object.hasOwn(fileMap, file)) return fileMap[file];
      throw new Error('ENOENT: ' + file);
    },
    sha256File: () => sha256,
    newDatabase: () => join(root, 'runs', 'run-0', 'demo.db'),
    newDatabaseIn(dir) {
      workDirs.push(dir);
      return join(dir, `run-${workDirs.length}`, 'demo.db');
    },
    writeJson: (file, data) => written.set(file, data),
    checkPort: () => ({ available: true }),
    run(file, args) {
      if (file === binPath) {
        if (args[0] === 'version') return versionResponse;
        if (args[0] === 'doctor') return doctorResponse;
        if (args[0] === 'demo') return result(demo);
        if (args[0] === 'replay') return result(replay);
      }
      if (file === 'git') {
        if (!gitAvailable) return { status: 1, stdout: '', stderr: 'git not found' };
        return { status: 0, stdout: args[0] === 'rev-parse' ? COMMIT_A : 'git version 2.46' };
      }
      if (file === 'rustc') return { status: 0, stdout: 'rustc 1.90.0' };
      if (file === 'cargo') return { status: 0, stdout: 'cargo 1.90' };
      return { status: 1, stdout: '', stderr: 'unexpected: ' + file };
    },
    ...ioOverrides,
  };
  return { written, workDirs, execute: (...args) => firstRun(args, io) };
}

test('enhanced --check with --bin succeeds without git, while --demo fails with MISSING_GIT', () => {
  const f = enhancedFixture({ gitAvailable: false });
  const check = f.execute('--check', '--bin', customBin);
  assert.equal(check.ok, true);
  assert.equal(check.stage, 'check');
  assert.equal(check.exitCode, 0);

  const demoRes = f.execute('--demo', '--bin', customBin);
  assert.equal(demoRes.ok, false);
  assert.equal(demoRes.stage, 'check');
  assert.equal(demoRes.code, 'MISSING_GIT');
});

test('enhanced --check reports NODE_TOO_OLD for Node 18.0.0 and MISSING_BINARY for missing --bin', () => {
  const oldNode = enhancedFixture({ io: { node: '18.0.0' } }).execute('--check', '--bin', customBin);
  assert.equal(oldNode.ok, false);
  assert.equal(oldNode.code, 'NODE_TOO_OLD');

  const missing = enhancedFixture({ io: { isExecutable: () => false } }).execute('--check', '--bin', customBin);
  assert.equal(missing.ok, false);
  assert.equal(missing.code, 'MISSING_BINARY');
});

test('identity verification passes on match and detects same-version ambiguity on mismatch', () => {
  const ok = enhancedFixture().execute('--check', '--bin', customBin, '--manifest', manifestPath);
  assert.equal(ok.ok, true);
  assert.equal(ok.identity.verified, true);

  const bad = enhancedFixture({
    sha256: SHA_B,
    versionResponse: result({ ...versionObj, gitCommit: COMMIT_B, binarySha256: SHA_B }),
  }).execute('--check', '--bin', customBin, '--manifest', manifestPath);
  assert.equal(bad.ok, false);
  assert.equal(bad.stage, 'identity');
  assert.equal(bad.code, 'BINARY_MISMATCH');
  for (const token of ['同版本程序歧义', COMMIT_A, COMMIT_B, SHA_A, SHA_B]) {
    assert.ok(bad.error.includes(token), 'expected error to contain ' + token);
  }
});

test('identity verification fails with BINARY_MISMATCH when version --json fails', () => {
  const oldBin = enhancedFixture({
    versionResponse: { status: 2, stdout: '', stderr: 'unknown subcommand version' },
  }).execute('--check', '--bin', customBin, '--manifest', manifestPath);
  assert.equal(oldBin.ok, false);
  assert.equal(oldBin.stage, 'identity');
  assert.equal(oldBin.code, 'BINARY_MISMATCH');
});

test('relative --bin, --manifest and --work-dir resolve against io.cwd rather than io.root', () => {
  const cwd = resolve('外部 目录', 'caller-cwd');
  const relBin = join('bin', 'axon');
  const relManifest = join('meta', 'manifest.json');
  const relWorkDir = join('out', 'runs');
  const expectedBin = resolve(cwd, relBin);
  const expectedManifest = resolve(cwd, relManifest);
  const expectedWorkDir = resolve(cwd, relWorkDir);

  const f = enhancedFixture({
    binPath: expectedBin,
    files: { [expectedManifest]: JSON.stringify(manifestObj) },
    io: { cwd, root },
  });
  const res = f.execute('--demo', '--bin', relBin, '--manifest', relManifest, '--work-dir', relWorkDir);
  assert.equal(res.ok, true);
  assert.equal(res.binary, expectedBin);
  assert.equal(res.identity.manifest, expectedManifest);
  assert.equal(res.identity.verified, true);
  assert.equal(f.workDirs[0], expectedWorkDir);
});

test('port conflict reports PORT_IN_USE with next port and daemon status; invalid ports exit 2', () => {
  const conflict = enhancedFixture({
    io: { checkPort: () => ({ available: false }) },
  }).execute('--check', '--bin', customBin, '--port', '8765');
  assert.equal(conflict.ok, false);
  assert.equal(conflict.stage, 'port');
  assert.equal(conflict.code, 'PORT_IN_USE');
  assert.match(conflict.next, /--port 8766/);
  assert.match(conflict.next, /daemon status/);

  for (const badPort of ['0', '70000', 'abc']) {
    assert.equal(enhancedFixture().execute('--check', '--port', badPort).exitCode, 2);
  }
});

test('model pool check enforces free_pool, --require-model, offline fallback and never leaks secrets', () => {
  const offline = enhancedFixture().execute('--demo', '--bin', customBin, '--pool-config', join(root, 'missing.toml'));
  assert.equal(offline.ok, true);
  assert.equal(offline.models.available, false);
  assert.equal(offline.models.paidFallbackBlocked, true);
  assert.equal(offline.models.offlineDemoAllowed, true);
  assert.equal(offline.offlineDemo, true);
  assert.ok(offline.offlineNotice);

  const emptyPath = join(root, 'empty.toml');
  const blocked = enhancedFixture({ files: { [emptyPath]: '  \n' } })
    .execute('--check', '--bin', customBin, '--pool-config', emptyPath, '--require-model');
  assert.equal(blocked.ok, false);
  assert.equal(blocked.stage, 'model');
  assert.equal(blocked.code, 'NO_MODEL_AVAILABLE');

  const secret = ['sk', 'never', 'leak', '987654321'].join('-');
  const tomlPath = join(root, 'pool.toml');
  const toml = [
    '[[endpoints]]',
    'enabled = true',
    'cost_tier = "free_pool"',
    'base_url = "http://127.0.0.1:8080/v1"',
    'key_env = "AXON_SECRET_KEY"',
  ].join('\n');
  const tomlOk = enhancedFixture({
    files: { [tomlPath]: toml },
    io: { env: { AXON_SECRET_KEY: secret } },
  }).execute('--check', '--bin', customBin, '--pool-config', tomlPath, '--require-model');
  assert.equal(tomlOk.ok, true);
  assert.equal(tomlOk.models.available, true);
  assert.equal(tomlOk.models.freeSlots, 1);
  assert.equal(JSON.stringify(tomlOk).includes(secret), false);
  assert.equal(render(tomlOk).includes(secret), false);

  const jsonPath = join(root, 'pool.json');
  const jsonCfg = JSON.stringify({
    endpoints: [{ enabled: true, cost_tier: 'free_pool', base_url: 'https://api.example.com/v1', key_env: 'AXON_SECRET_KEY' }],
  });
  const jsonOk = enhancedFixture({
    files: { [jsonPath]: jsonCfg },
    io: { env: { AXON_SECRET_KEY: secret } },
  }).execute('--check', '--bin', customBin, '--pool-config', jsonPath, '--require-model');
  assert.equal(jsonOk.ok, true);
  assert.equal(jsonOk.models.available, true);
  assert.equal(jsonOk.models.freeSlots, 1);
  assert.equal(JSON.stringify(jsonOk).includes(secret), false);
  assert.equal(render(jsonOk).includes(secret), false);
});

test('enhanced --demo maps doctorSummary, writes summary.json and renders details and failure codes', () => {
  const workDir = join(root, '中文 输出 目录', 'trial 1');
  const f = enhancedFixture();
  const res = f.execute('--demo', '--bin', customBin, '--manifest', manifestPath, '--work-dir', workDir);

  assert.equal(res.ok, true);
  assert.equal(res.doctorSummary.l0GuardOk, true);
  assert.equal(res.doctorSummary.os, 'windows');
  assert.equal(res.doctorSummary.windowsBuild, 22631);
  assert.equal(res.outputDir, join(workDir, 'run-1'));
  assert.equal(res.db, join(res.outputDir, 'demo.db'));
  assert.equal(res.summaryFile, join(res.outputDir, 'summary.json'));
  assert.equal(f.written.has(res.summaryFile), true);
  assert.equal(f.written.get(res.summaryFile).runId, run_id);
  assert.equal(res.runId, run_id);
  assert.match(res.replayCommand, /replay/);
  assert.match(res.inspectCommand, /inspect/);
  assert.equal(typeof res.elapsedMs, 'number');
  assert.equal(res.offlineDemo, true);
  assert.ok(res.offlineNotice);

  const text = render(res);
  for (const token of [res.outputDir, res.db, res.summaryFile, res.runId, res.replayCommand, res.inspectCommand, res.offlineNotice, 'windows']) {
    assert.ok(text.includes(token), 'expected render() to contain ' + token);
  }
  for (const [stage, code] of [['identity', 'BINARY_MISMATCH'], ['port', 'PORT_IN_USE'], ['model', 'NO_MODEL_AVAILABLE']]) {
    assert.match(render({ ok: false, stage, exitCode: 1, code, error: 'err', next: 'next' }), new RegExp(code));
  }
});

test('enhanced --demo with --bin succeeds in a non-Git unpacked directory when git CLI is installed', () => {
  const workDir = join(root, 'unpacked-runs');
  const f = enhancedFixture({
    io: {
      run(file, args) {
        if (file === customBin) {
          if (args[0] === 'version') return result(versionObj);
          if (args[0] === 'doctor') return result(doctorObj);
          if (args[0] === 'demo') return result(demo);
          if (args[0] === 'replay') return result(replay);
        }
        if (file === 'git') {
          if (args[0] === 'rev-parse') return { status: 128, stdout: '', stderr: 'not a git repository' };
          return { status: 0, stdout: 'git version 2.46' };
        }
        return { status: 1, stdout: '', stderr: 'unexpected: ' + file };
      },
    },
  });
  const res = f.execute('--demo', '--bin', customBin, '--manifest', manifestPath, '--work-dir', workDir);
  assert.equal(res.ok, true);
  assert.equal(res.runId, run_id);
  assert.equal(res.head, '');
});
