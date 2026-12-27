import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import {
  buildExpandedPreFixSource,
  buildHarvestRepairPrompt,
  checkProblemLeakGuard,
  extractPublicDiagnostic,
  parseCliArgs,
  redactHiddenMarkersFromDiagnostic,
  runBlindHarvestSuite,
  runBlindHarvestTask,
  validateCandidatePatch,
  verifyHarvestCandidateInTempRepo,
} from './blind-harvest-runner.mjs';
import { harvestBugs } from './harvest-bugs.mjs';

function makeMockMcp(handler) {
  let seq = 0;
  const jobs = new Map();
  const calls = [];
  const caller = async ({ tool, args }) => {
    calls.push({ tool, args });
    if (tool === 'axon_dispatch') {
      const jobId = `job_mock_${++seq}`;
      const outcome = await handler({ seq, args, jobId });
      jobs.set(jobId, outcome);
      return { jobId, slotId: outcome.slotId ?? null, model: outcome.model ?? null };
    }
    if (tool === 'axon_wait') {
      const jobId = args.jobIds[0];
      const item = jobs.get(jobId);
      if (item?.status === 'failed') {
        return {
          ready: [{
            jobId,
            status: 'failed',
            slotId: item.slotId ?? null,
            model: item.model ?? null,
            error: item.error ?? 'failed',
          }],
        };
      }
      return {
        ready: [{
          jobId,
          status: 'completed',
          slotId: item?.slotId ?? 'slot-default',
          model: item?.model ?? 'mock-model',
          fullText: item?.fullText ?? '',
        }],
      };
    }
    if (tool === 'axon_job_status') {
      return {};
    }
    throw new Error(`unexpected mock MCP tool: ${tool}`);
  };
  return { caller, calls };
}

test('validateCandidatePatch accepts single-file, multi-file array, and map shapes', () => {
  const singleProblem = {
    taskId: 't-single',
    allowFiles: ['crates/a/src/lib.rs'],
  };
  const singleSources = { 'crates/a/src/lib.rs': 'fn f() -> i32 { 0 }\n' };
  const singleOk = validateCandidatePatch(
    '{"file":"crates/a/src/lib.rs","before":"{ 0 }","after":"{ 1 }"}',
    singleProblem,
    singleSources,
  );
  assert.equal(singleOk.ok, true);
  assert.equal(singleOk.shape, 'single_object');
  assert.equal(singleOk.patchedFiles['crates/a/src/lib.rs'], 'fn f() -> i32 { 1 }\n');

  const multiProblem = {
    taskId: 't-multi',
    allowFiles: ['crates/a/src/lib.rs', 'crates/b/src/lib.rs'],
  };
  const multiSources = {
    'crates/a/src/lib.rs': 'pub const A: u32 = 1;\n',
    'crates/b/src/lib.rs': 'pub const B: u32 = 2;\n',
  };
  const multiOk = validateCandidatePatch(
    JSON.stringify({
      edits: [
        { file: 'crates/a/src/lib.rs', before: '= 1;', after: '= 10;' },
        { file: 'crates/b/src/lib.rs', before: '= 2;', after: '= 20;' },
      ],
    }),
    multiProblem,
    multiSources,
  );
  assert.equal(multiOk.ok, true);
  assert.equal(multiOk.shape, 'edits_array');
  assert.equal(multiOk.patchedFiles['crates/a/src/lib.rs'], 'pub const A: u32 = 10;\n');
  assert.equal(multiOk.patchedFiles['crates/b/src/lib.rs'], 'pub const B: u32 = 20;\n');

  const mapOk = validateCandidatePatch(
    JSON.stringify({ edits: { 'crates/a/src/lib.rs': { before: '= 1;', after: '= 9;' } } }),
    multiProblem,
    multiSources,
  );
  assert.equal(mapOk.ok, true);
  assert.equal(mapOk.shape, 'edits_map');
  assert.equal(mapOk.patchedFiles['crates/a/src/lib.rs'], 'pub const A: u32 = 9;\n');
});

test('validateCandidatePatch enforces out_of_scope, before_not_found, uniqueness, and schema rules', () => {
  const problem = { taskId: 't-val', allowFiles: ['scripts/app.mjs'] };
  const sources = { 'scripts/app.mjs': 'let x = 1;\nlet dup = 0;\nlet dup2 = 0;\n' };

  const outScope = validateCandidatePatch(
    '{"file":"scripts/other.mjs","before":"1","after":"2"}',
    problem,
    sources,
  );
  assert.equal(outScope.ok, false);
  assert.equal(outScope.bucket, 'out_of_scope');

  const traversal = validateCandidatePatch(
    '{"file":"../secret.mjs","before":"1","after":"2"}',
    problem,
    sources,
  );
  assert.equal(traversal.ok, false);
  assert.equal(traversal.bucket, 'out_of_scope');

  const blacklisted = validateCandidatePatch(
    '{"file":"scripts/self-repair/trial.mjs","before":"1","after":"2"}',
    { taskId: 't-bl', allowFiles: ['scripts/self-repair/trial.mjs'] },
    { 'scripts/self-repair/trial.mjs': 'const a = 1;' },
  );
  assert.equal(blacklisted.ok, false);
  assert.equal(blacklisted.bucket, 'out_of_scope');

  const missing = validateCandidatePatch(
    '{"file":"scripts/app.mjs","before":"does_not_exist","after":"2"}',
    problem,
    sources,
  );
  assert.equal(missing.ok, false);
  assert.equal(missing.bucket, 'before_not_found');

  const nonUnique = validateCandidatePatch(
    '{"file":"scripts/app.mjs","before":"= 0;","after":"= 9;"}',
    problem,
    sources,
  );
  assert.equal(nonUnique.ok, false);
  assert.equal(nonUnique.bucket, 'before_not_found');
  assert.equal(nonUnique.errorCode, 'before_not_unique');

  const emptyAfter = validateCandidatePatch(
    '{"file":"scripts/app.mjs","before":"let x = 1;","after":"   "}',
    problem,
    sources,
  );
  assert.equal(emptyAfter.ok, false);
  assert.equal(emptyAfter.bucket, 'invalid_json');
  assert.equal(emptyAfter.isFormatError, true);

  const sameAfter = validateCandidatePatch(
    '{"file":"scripts/app.mjs","before":"let x = 1;","after":"let x = 1;"}',
    problem,
    sources,
  );
  assert.equal(sameAfter.ok, false);
  assert.equal(sameAfter.bucket, 'invalid_json');
});

test('checkProblemLeakGuard blocks commit SHA, hidden test names, fix diffs, and credentials', () => {
  const cleanProblem = {
    taskId: 'hist-single-111111111111',
    symptom: 'Boundary off-by-one in calc',
    allowFiles: ['crates/axon-core/src/calc.rs'],
    source: 'pub fn add_one(x: u32) -> u32 { x }',
  };
  const hidden = {
    commitSha: 'abcdef1234567890abcdef1234567890abcdef12',
    parentSha: '1234567890abcdef1234567890abcdef12345678',
    testFiles: ['crates/axon-core/tests/secret_calc.rs'],
    hiddenTestNames: ['verifies_calc_boundary_hidden'],
    referenceAddedLines: ['let safe_val = x.checked_add(1)?;'],
    referenceDiff: '@@ -1,3 +1,3 @@\n-x\n+x.checked_add(1)?',
  };

  assert.equal(checkProblemLeakGuard(cleanProblem, hidden).ok, true);
  assert.equal(checkProblemLeakGuard({ ...cleanProblem, symptom: 'from abcdef12' }, hidden).ok, false);
  assert.equal(checkProblemLeakGuard({ ...cleanProblem, symptom: 'fix verifies_calc_boundary_hidden' }, hidden).ok, false);
  assert.equal(checkProblemLeakGuard({ ...cleanProblem, source: 'diff --git a/x b/x\n@@ -1 +1 @@' }, hidden).ok, false);
  const fakeKey = ['sk', '1234567890abcdefghijklmnop'].join('-');
  assert.equal(checkProblemLeakGuard({ ...cleanProblem, symptom: fakeKey }, hidden).ok, false);
});

test('runBlindHarvestTask performs at most 1 format self-repair retry excluding failed slot', async () => {
  const problem = {
    taskId: 'hist-single-fmt',
    tier: 'single_file',
    allowFiles: ['scripts/demo.mjs'],
    symptom: 'Wrong return value',
    source: 'export const val = 0;\n',
  };
  const hidden = { commitSha: 'aaaaaaa111111111111111111111111111111111', parentSha: 'bbbbbbb222222222222222222222222222222222' };

  // Case 1: invalid_json -> format retry succeeds on different slot.
  const seenPrompts = [];
  const seenExcludes = [];
  const mock1 = makeMockMcp(({ seq, args }) => {
    seenPrompts.push(args.prompt);
    seenExcludes.push(args.excludeSlots ? [...args.excludeSlots] : []);
    if (seq === 1) {
      return { slotId: 'slot-bad-fmt', fullText: 'sorry, not json at all' };
    }
    return { slotId: 'slot-good-fmt', fullText: '{"file":"scripts/demo.mjs","before":"= 0;","after":"= 42;"}' };
  });

  const res1 = await runBlindHarvestTask({
    taskMeta: { taskId: problem.taskId },
    problem,
    hidden,
    mcpCaller: mock1.caller,
    sourceLoader: () => ({ 'scripts/demo.mjs': 'export const val = 0;\n' }),
    verifier: async () => ({ publicPassed: true, hiddenPassed: true, stage: 'mock_ok' }),
  });

  assert.equal(res1.passed, true);
  assert.equal(res1.firstHit, false);
  assert.equal(res1.formatRetriesUsed, 1);
  assert.equal(res1.semanticAttemptsUsed, 1);
  assert.deepEqual(seenExcludes, [[], ['slot-bad-fmt']]);
  assert.ok(seenPrompts[1].includes('Format self-repair notice:'));
  assert.ok(seenPrompts[1].includes('invalid_json'));

  // Case 2: persistent invalid_json across 2 semantic attempts caps formatRetriesUsed at <= 1.
  const mock2 = makeMockMcp(({ seq }) => ({ slotId: `slot-f-${seq}`, fullText: 'still broken json {' }));
  const res2 = await runBlindHarvestTask({
    taskMeta: { taskId: problem.taskId },
    problem,
    hidden,
    maxFormatRetries: 1,
    maxSemanticAttempts: 2,
    mcpCaller: mock2.caller,
    sourceLoader: () => ({ 'scripts/demo.mjs': 'export const val = 0;\n' }),
    verifier: async () => { throw new Error('should not verify invalid json'); },
  });

  assert.equal(res2.outcome, 'invalid_json');
  assert.equal(res2.formatRetriesUsed, 1);
  assert.equal(res2.semanticAttemptsUsed, 2);
  assert.equal(mock2.calls.filter(c => c.tool === 'axon_dispatch').length, 3);
});

test('runBlindHarvestTask withholds hidden failure details and skips hidden tests on public failure', async () => {
  const problem = {
    taskId: 'hist-single-hid',
    tier: 'single_file',
    allowFiles: ['scripts/demo.mjs'],
    symptom: 'Returns wrong value for edge input',
    source: 'export function f(x) { return x; }\n',
  };
  const hidden = {
    commitSha: 'ccccccc111111111111111111111111111111111',
    parentSha: 'ddddddd222222222222222222222222222222222',
    hiddenTestNames: ['secret_edge_case_assertion'],
  };

  const prompts = [];
  const mock = makeMockMcp(({ seq, args }) => {
    prompts.push(args.prompt);
    return {
      slotId: `slot-h-${seq}`,
      fullText: `{"file":"scripts/demo.mjs","before":"return x;","after":"return x + ${seq};"}`,
    };
  });

  const res = await runBlindHarvestTask({
    taskMeta: { taskId: problem.taskId },
    problem,
    hidden,
    maxSemanticAttempts: 2,
    mcpCaller: mock.caller,
    sourceLoader: () => ({ 'scripts/demo.mjs': 'export function f(x) { return x; }\n' }),
    verifier: async () => ({
      publicPassed: true,
      hiddenPassed: false,
      stage: 'hidden_node_test',
      detail: 'secret_edge_case_assertion FAILED expected 99 got 1',
    }),
  });

  assert.equal(res.outcome, 'hidden_test_failed');
  assert.equal(prompts.length, 2);
  assert.ok(prompts[1].includes('hidden evaluation details withheld'));
  assert.ok(!prompts[1].includes('secret_edge_case_assertion'));
  assert.ok(!prompts[1].includes('expected 99 got 1'));

  // Public failure skips hidden tests and reports public_test_failed.
  const pubMock = makeMockMcp(() => ({
    slotId: 'slot-pub',
    fullText: '{"file":"scripts/demo.mjs","before":"return x;","after":"return x + 100;"}',
  }));
  const pubRes = await runBlindHarvestTask({
    taskMeta: { taskId: problem.taskId },
    problem,
    hidden,
    maxSemanticAttempts: 1,
    mcpCaller: pubMock.caller,
    sourceLoader: () => ({ 'scripts/demo.mjs': 'export function f(x) { return x; }\n' }),
    verifier: async () => ({ publicPassed: false, hiddenPassed: false, stage: 'public_node_test' }),
  });
  assert.equal(pubRes.outcome, 'public_test_failed');
  assert.equal(pubRes.hiddenPassed, false);
});

test('runBlindHarvestSuite aggregates all buckets, rates, leakGuardBlocked, and slot_unavailable', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'axon-blind-suite-'));
  try {
    mkdirSync(join(dir, 'problems'), { recursive: true });
    mkdirSync(join(dir, 'hidden_tests'), { recursive: true });

    const defs = [
      { id: 's-pass', tier: 'single_file', allowFiles: ['scripts/a.mjs'], reply: '{"file":"scripts/a.mjs","before":"0","after":"1"}', ver: { publicPassed: true, hiddenPassed: true } },
      { id: 'm-pass', tier: 'multi_file', allowFiles: ['scripts/a.mjs', 'scripts/b.mjs'], reply: '{"edits":[{"file":"scripts/a.mjs","before":"0","after":"1"},{"file":"scripts/b.mjs","before":"0","after":"1"}]}', ver: { publicPassed: true, hiddenPassed: true } },
      { id: 's-badjson', tier: 'single_file', allowFiles: ['scripts/a.mjs'], reply: 'not json', ver: null },
      { id: 's-scope', tier: 'single_file', allowFiles: ['scripts/a.mjs'], reply: '{"file":"scripts/evil.mjs","before":"0","after":"1"}', ver: null },
      { id: 's-before', tier: 'single_file', allowFiles: ['scripts/a.mjs'], reply: '{"file":"scripts/a.mjs","before":"MISSING","after":"1"}', ver: null },
      { id: 's-pub', tier: 'single_file', allowFiles: ['scripts/a.mjs'], reply: '{"file":"scripts/a.mjs","before":"0","after":"1"}', ver: { publicPassed: false, hiddenPassed: false } },
      { id: 'm-hid', tier: 'multi_file', allowFiles: ['scripts/a.mjs', 'scripts/b.mjs'], reply: '{"edits":[{"file":"scripts/a.mjs","before":"0","after":"1"}]}', ver: { publicPassed: true, hiddenPassed: false } },
      { id: 's-slot', tier: 'single_file', allowFiles: ['scripts/a.mjs'], failSlot: true, ver: null },
      { id: 's-leak', tier: 'single_file', allowFiles: ['scripts/a.mjs'], leak: true, ver: null },
    ];

    const manifestTasks = [];
    const byId = new Map();
    for (const d of defs) {
      byId.set(d.id, d);
      const pDir = join(dir, 'problems', d.id);
      mkdirSync(pDir, { recursive: true });
      const problem = {
        taskId: d.id,
        tier: d.tier,
        crossCrate: false,
        allowFiles: d.allowFiles,
        symptom: d.leak ? 'leaked sha deadbeef1234' : `issue in ${d.id}`,
        source: 'export const x = 0;\n',
      };
      const hidden = {
        taskId: d.id,
        commitSha: 'deadbeef1234567890abcdef1234567890abcdef',
        parentSha: 'cafebabe1234567890abcdef1234567890abcdef',
        testFiles: [],
        hiddenTestNames: [],
        referenceAddedLines: [],
      };
      writeFileSync(join(pDir, 'problem.json'), JSON.stringify(problem), 'utf8');
      writeFileSync(join(dir, 'hidden_tests', `${d.id}.json`), JSON.stringify(hidden), 'utf8');
      manifestTasks.push({ taskId: d.id, tier: d.tier, crossCrate: false, problemPath: `problems/${d.id}/problem.json` });
    }
    writeFileSync(join(dir, 'manifest.json'), JSON.stringify({ schemaVersion: 1, tasks: manifestTasks }), 'utf8');

    const mock = makeMockMcp(({ args }) => {
      const m = args.prompt.match(/^Task:\s+(\S+)/m);
      const d = byId.get(m?.[1]);
      if (d?.id === 's-leak') throw new Error('leak task must never dispatch');
      if (d?.failSlot) return { status: 'failed', slotId: 'slot-dead', error: 'lan_gpu_offline' };
      return { slotId: 'slot-ok', fullText: d?.reply ?? '' };
    });

    const outFile = join(dir, 'report.json');
    const report = await runBlindHarvestSuite({
      harvestDir: dir,
      concurrency: 3,
      maxSlotRetries: 1,
      maxFormatRetries: 1,
      maxSemanticAttempts: 1,
      outFile,
      mcpCaller: mock.caller,
      sourceLoader: (p) => Object.fromEntries(p.allowFiles.map(f => [f, 'export const x = 0;\n'])),
      verifier: async ({ problem }) => byId.get(problem.taskId).ver,
    });

    assert.equal(report.totalTasks, 9);
    assert.equal(report.passed, 2);
    assert.equal(report.passRate, 0.2222);
    assert.equal(report.firstHitRate, 0.2222);
    assert.equal(report.singleFilePassRate, 0.1429);
    assert.equal(report.multiFilePassRate, 0.5);
    assert.equal(report.hiddenPassCount, 2);
    assert.equal(report.leakGuardBlocked, 1);
    assert.deepEqual(report.counts, {
      passed: 2,
      invalid_json: 1,
      out_of_scope: 1,
      before_not_found: 1,
      public_test_failed: 1,
      hidden_test_failed: 1,
      slot_unavailable: 1,
    });

    const written = JSON.parse(readFileSync(outFile, 'utf8'));
    assert.deepEqual(written.counts, report.counts);

    // Dry-run check skips MCP completely and still catches leak.
    const dryReport = await runBlindHarvestSuite({
      harvestDir: dir,
      dryRun: true,
      mcpCaller: async () => { throw new Error('dry-run must not call MCP'); },
    });
    assert.equal(dryReport.mode, 'dry_run_blind_harvest');
    assert.equal(dryReport.leakGuardBlocked, 1);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('end-to-end harvestBugs -> runBlindHarvestSuite -> verifyHarvestCandidateInTempRepo on JS fixture git repo', async () => {
  const work = mkdtempSync(join(tmpdir(), 'axon-blind-e2e-'));
  const repo = join(work, 'repo');
  const harvestDir = join(work, 'harvest');
  const git = (...args) => {
    const r = spawnSync('git', args, { cwd: repo, encoding: 'utf8' });
    assert.equal(r.status, 0, r.stderr);
  };
  try {
    mkdirSync(join(repo, 'scripts'), { recursive: true });
    git('init', '-q');
    git('config', 'core.autocrlf', 'false');
    git('config', 'user.email', 'test@example.invalid');
    git('config', 'user.name', 'Test');

    writeFileSync(join(repo, 'scripts', 'math.mjs'), 'export function clamp(v, max) { return v < max ? v : max; }\n', 'utf8');
    writeFileSync(
      join(repo, 'scripts', 'math.test.mjs'),
      "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { clamp } from './math.mjs';\ntest('basic clamp', () => { assert.equal(clamp(5, 10), 5); });\n",
      'utf8',
    );
    git('add', '.');
    git('commit', '-qm', 'chore: init');

    writeFileSync(join(repo, 'scripts', 'math.mjs'), 'export function clamp(v, max) { return v <= max ? v : max; }\n', 'utf8');
    writeFileSync(
      join(repo, 'scripts', 'math_hidden.test.mjs'),
      "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { clamp } from './math.mjs';\ntest('clamp_exact_boundary', () => { assert.equal(clamp(10, 10), 10); });\n",
      'utf8',
    );
    git('add', '.');
    git('commit', '-qm', 'fix(scripts): preserve exact max boundary in clamp');

    harvestBugs({ repoPath: repo, outDir: harvestDir, maxTasks: 5 });

    const mock = makeMockMcp(() => ({
      slotId: 'slot-e2e',
      fullText: 'Explanation first:\n```json\n{"file":"scripts/math.mjs","before":"v < max","after":"v <= max"}\n```',
    }));

    const report = await runBlindHarvestSuite({
      harvestDir,
      repoPath: repo,
      concurrency: 1,
      mcpCaller: mock.caller,
      verifier: verifyHarvestCandidateInTempRepo,
    });

    assert.equal(report.totalTasks, 1);
    assert.equal(report.passed, 1);
    assert.equal(report.passRate, 1);
    assert.equal(report.firstHitRate, 1);
    assert.equal(report.hiddenPassCount, 1);
    assert.equal(report.leakGuardBlocked, 0);
    assert.equal(report.counts.passed, 1);
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
});

test('parseCliArgs validates flags and buildHarvestRepairPrompt switches schema by file count', () => {
  assert.throws(() => parseCliArgs([]), /--harvest-dir/);
  const opts = parseCliArgs([
    '--harvest-dir', './h',
    '--max-tasks', '4',
    '--concurrency', '2',
    '--mcp-url', 'http://127.0.0.1:4771/mcp',
    '--out', './out.json',
    '--dry-run',
    '--json',
  ]);
  assert.equal(opts.harvestDir, './h');
  assert.equal(opts.maxTasks, 4);
  assert.equal(opts.concurrency, 2);
  assert.equal(opts.dryRun, true);
  assert.equal(opts.json, true);

  const singlePrompt = buildHarvestRepairPrompt({ taskId: 's', allowFiles: ['a.rs'], symptom: 'x', source: 'fn a(){}' });
  assert.ok(singlePrompt.includes('"file": "a.rs"'));
  const multiPrompt = buildHarvestRepairPrompt({ taskId: 'm', allowFiles: ['a.rs', 'b.rs'], symptom: 'x', source: 'fn a(){}' });
  assert.ok(multiPrompt.includes('"edits"'));
});

function createMinimalHarvestDir(dir, taskIds) {
  mkdirSync(join(dir, 'problems'), { recursive: true });
  mkdirSync(join(dir, 'hidden_tests'), { recursive: true });
  const tasks = [];
  for (const id of taskIds) {
    const pDir = join(dir, 'problems', id);
    mkdirSync(pDir, { recursive: true });
    writeFileSync(
      join(pDir, 'problem.json'),
      JSON.stringify({
        taskId: id,
        tier: 'single_file',
        crossCrate: false,
        allowFiles: ['scripts/a.mjs'],
        symptom: `issue in ${id}`,
        source: 'export const x = 0;\n',
      }),
      'utf8',
    );
    writeFileSync(
      join(dir, 'hidden_tests', `${id}.json`),
      JSON.stringify({
        taskId: id,
        commitSha: '1111111111111111111111111111111111111111',
        parentSha: '2222222222222222222222222222222222222222',
        testFiles: [],
        hiddenTestNames: [],
        referenceAddedLines: [],
      }),
      'utf8',
    );
    tasks.push({ taskId: id, tier: 'single_file', crossCrate: false, problemPath: `problems/${id}/problem.json` });
  }
  writeFileSync(join(dir, 'manifest.json'), JSON.stringify({ schemaVersion: 1, tasks }), 'utf8');
}

test('runBlindHarvestSuite soft-excludes slot after 2 consecutive transient failures and resets on healthy attempt', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'axon-blind-soft-excl-'));
  try {
    createMinimalHarvestDir(dir, ['t1', 't2', 't3']);
    const initialExcludesByTask = new Map();
    const taskCallCounts = new Map();

    const mock = makeMockMcp(({ args }) => {
      const taskId = args.prompt.match(/^Task:\s+(\S+)/m)?.[1];
      const n = (taskCallCounts.get(taskId) ?? 0) + 1;
      taskCallCounts.set(taskId, n);
      if (n === 1) {
        initialExcludesByTask.set(taskId, args.excludeSlots ? [...args.excludeSlots] : []);
      }
      if ((taskId === 't1' || taskId === 't2') && n === 1) {
        return { status: 'failed', slotId: 'slot-flaky', error: 'empty output received from slot `slot-flaky`' };
      }
      return { slotId: 'slot-healthy', fullText: '{"file":"scripts/a.mjs","before":"0","after":"1"}' };
    });

    const report = await runBlindHarvestSuite({
      harvestDir: dir,
      concurrency: 1,
      excludeSlots: ['slot-caller'],
      maxSemanticAttempts: 1,
      maxSlotRetries: 3,
      mcpCaller: mock.caller,
      sourceLoader: () => ({ 'scripts/a.mjs': 'export const x = 0;\n' }),
      verifier: async () => ({ publicPassed: true, hiddenPassed: true }),
    });

    assert.equal(report.passed, 3);
    assert.deepEqual(initialExcludesByTask.get('t1'), ['slot-caller']);
    assert.deepEqual(initialExcludesByTask.get('t2'), ['slot-caller']);
    assert.deepEqual(initialExcludesByTask.get('t3'), ['slot-caller', 'slot-flaky']);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }

  // Healthy attempt resets transient failure streak so slot is not soft-excluded.
  const dirReset = mkdtempSync(join(tmpdir(), 'axon-blind-soft-reset-'));
  try {
    createMinimalHarvestDir(dirReset, ['r1', 'r2', 'r3', 'r4']);
    const initialExcludesByTask = new Map();
    const taskCallCounts = new Map();

    const mock = makeMockMcp(({ args }) => {
      const taskId = args.prompt.match(/^Task:\s+(\S+)/m)?.[1];
      const n = (taskCallCounts.get(taskId) ?? 0) + 1;
      taskCallCounts.set(taskId, n);
      if (n === 1) {
        initialExcludesByTask.set(taskId, args.excludeSlots ? [...args.excludeSlots] : []);
      }
      if ((taskId === 'r1' || taskId === 'r3') && n === 1) {
        return { status: 'failed', slotId: 'slot-flaky', error: 'timeout' };
      }
      if (taskId === 'r2') {
        return { slotId: 'slot-flaky', fullText: '{"file":"scripts/a.mjs","before":"0","after":"1"}' };
      }
      return { slotId: 'slot-healthy', fullText: '{"file":"scripts/a.mjs","before":"0","after":"1"}' };
    });

    const report = await runBlindHarvestSuite({
      harvestDir: dirReset,
      concurrency: 1,
      maxSemanticAttempts: 1,
      maxSlotRetries: 3,
      mcpCaller: mock.caller,
      sourceLoader: () => ({ 'scripts/a.mjs': 'export const x = 0;\n' }),
      verifier: async () => ({ publicPassed: true, hiddenPassed: true }),
    });

    assert.equal(report.passed, 4);
    assert.deepEqual(initialExcludesByTask.get('r1'), []);
    assert.deepEqual(initialExcludesByTask.get('r2'), []);
    assert.deepEqual(initialExcludesByTask.get('r3'), []);
    assert.deepEqual(initialExcludesByTask.get('r4'), []);
  } finally {
    rmSync(dirReset, { recursive: true, force: true });
  }
});

test('runBlindHarvestSuite clears softExcludedSlots and retries once on no available slot', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'axon-blind-soft-clear-'));
  try {
    createMinimalHarvestDir(dir, ['c1', 'c2', 'c3', 'c4']);
    const t3Calls = [];
    const t4InitialExcludes = [];
    const counts = new Map();

    const mock = makeMockMcp(({ args }) => {
      const taskId = args.prompt.match(/^Task:\s+(\S+)/m)?.[1];
      const n = (counts.get(taskId) ?? 0) + 1;
      counts.set(taskId, n);
      const ex = args.excludeSlots ? [...args.excludeSlots] : [];

      if ((taskId === 'c1' || taskId === 'c2') && n === 1) {
        return { status: 'failed', slotId: 'slot-only', error: 'lan_gpu_offline' };
      }
      if ((taskId === 'c1' || taskId === 'c2') && n === 2) {
        return { slotId: 'slot-backup', fullText: '{"file":"scripts/a.mjs","before":"0","after":"1"}' };
      }
      if (taskId === 'c3') {
        t3Calls.push(ex);
        if (ex.includes('slot-only')) {
          return { status: 'failed', error: 'no available slot for free_pool' };
        }
        return { slotId: 'slot-only', fullText: '{"file":"scripts/a.mjs","before":"0","after":"1"}' };
      }
      if (taskId === 'c4' && n === 1) {
        t4InitialExcludes.push(...ex);
      }
      return { slotId: 'slot-only', fullText: '{"file":"scripts/a.mjs","before":"0","after":"1"}' };
    });

    const report = await runBlindHarvestSuite({
      harvestDir: dir,
      concurrency: 1,
      excludeSlots: ['slot-base'],
      maxSemanticAttempts: 1,
      maxSlotRetries: 1,
      mcpCaller: mock.caller,
      sourceLoader: () => ({ 'scripts/a.mjs': 'export const x = 0;\n' }),
      verifier: async () => ({ publicPassed: true, hiddenPassed: true }),
    });

    assert.equal(report.passed, 4);
    assert.ok(t3Calls.some(ex => ex.includes('slot-only')));
    assert.ok(t3Calls.some(ex => !ex.includes('slot-only') && ex.includes('slot-base')));
    assert.deepEqual(t4InitialExcludes, ['slot-base']);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('extractPublicDiagnostic focuses on first compiler/test error and redacts paths/secrets', () => {
  const fakeKey = ['sk', '1234567890abcdefghijklmn'].join('-');
  const diag = extractPublicDiagnostic(
    'running 10 tests\n',
    `Compiling axon-core\nerror[E0308]: mismatched types in C:\\Users\\foo\\AppData\\Local\\Temp\\axon-blind-harvest-xyz\\repo\\src\\lib.rs\n  --> src/lib.rs:10:5\nBearer ${fakeKey}\n`,
    400,
  );
  assert.match(diag, /error\[E0308\]/);
  assert.ok(!diag.includes('axon-blind-harvest-xyz'));
  assert.ok(!diag.includes(fakeKey));
});

test('runBlindHarvestTask escalates across tiers on attempts 2/3, sends public diag, and withholds hidden diag', async () => {
  const dispatched = [];
  const mcpCaller = async ({ tool, args }) => {
    if (tool === 'axon_dispatch') {
      dispatched.push({
        tier: args.maxCostTier,
        model: args.model ?? null,
        slotId: args.slotId ?? null,
        prompt: args.prompt,
      });
      return { jobId: `job_esc_${dispatched.length}` };
    }
    if (tool === 'axon_wait') {
      const id = args.jobIds[0];
      return {
        ready: [{
          jobId: id,
          status: 'completed',
          slotId: id === 'job_esc_1' ? 'cli:free1' : (id === 'job_esc_2' ? 'gemini-api-deep' : 'relay-ctrl'),
          model: id === 'job_esc_1' ? 'gemini-4-neon-high' : (id === 'job_esc_2' ? 'gemini-4-neon' : 'gpt-6.3-astra'),
          fullText: '{"file":"scripts/a.mjs","before":"0","after":"1"}',
        }],
      };
    }
    throw new Error(`unexpected tool: ${tool}`);
  };
  let call = 0;
  const res = await runBlindHarvestTask({
    taskMeta: { taskId: 'esc-1', tier: 'single_file', crossCrate: false },
    problem: {
      taskId: 'esc-1',
      tier: 'single_file',
      crossCrate: false,
      symptom: 'off by one',
      allowFiles: ['scripts/a.mjs'],
      format: { edits: { 'scripts/a.mjs': { before: 'a', after: 'b' } } },
      source: 'export const x = 0;\n',
    },
    hidden: { commitSha: 'abcdef1234567890', parentSha: '1234567890abcdef', testFiles: ['scripts/a.test.mjs'], hiddenTestNames: ['secret_hidden_case'] },
    maxCostTier: 'free_pool',
    model: 'gemini-4-neon-high',
    escalateCostTier: 'paid_mid',
    escalateSlotId: 'gemini-api-deep',
    escalateFallbackSlotId: 'relay-ctrl',
    maxSemanticAttempts: 3,
    mcpCaller,
    sourceLoader: () => ({ 'scripts/a.mjs': 'export const x = 0;\n' }),
    verifier: async () => {
      call++;
      if (call === 1) return { publicPassed: false, hiddenPassed: false, stage: 'public_node_test', detail: 'AssertionError: expected 1 got 0' };
      if (call === 2) return { publicPassed: true, hiddenPassed: false, stage: 'hidden_node_test', detail: 'secret_hidden_case failed' };
      return { publicPassed: true, hiddenPassed: true, stage: 'hidden_node_test' };
    },
  });

  assert.equal(res.passed, true);
  assert.equal(res.escalated, true);
  assert.equal(res.paidDispatches, 2);
  assert.equal(dispatched[0].tier, 'free_pool');
  assert.equal(dispatched[1].tier, 'paid_mid');
  assert.equal(dispatched[1].slotId, 'gemini-api-deep');
  assert.match(dispatched[1].prompt, /AssertionError: expected 1 got 0/);
  assert.equal(dispatched[2].slotId, 'relay-ctrl');
  assert.ok(!dispatched[2].prompt.includes('secret_hidden_case'));

  const parsed = parseCliArgs([
    '--harvest-dir', 'h',
    '--model', 'gemini-4-neon-high',
    '--escalate-cost-tier', 'paid_mid',
    '--escalate-slot-id', 'gemini-api-deep',
    '--escalate-fallback-slot-id', 'relay-ctrl',
    '--max-semantic-attempts', '3',
  ]);
  assert.equal(parsed.model, 'gemini-4-neon-high');
  assert.equal(parsed.escalateCostTier, 'paid_mid');
  assert.equal(parsed.escalateSlotId, 'gemini-api-deep');
  assert.equal(parsed.escalateFallbackSlotId, 'relay-ctrl');
  assert.equal(parsed.maxSemanticAttempts, 3);
});

test('redactHiddenMarkersFromDiagnostic scrubs hidden test names/SHAs/paths so public retries never trip leak guard', async () => {
  const hidden = {
    commitSha: 'deadbeef1234567890abcdef1234567890abcdef',
    parentSha: 'cafebabe1234567890abcdef1234567890abcdef',
    testFiles: ['scripts/eval.test.mjs'],
    hiddenTestNames: ['selectAttemptPlan routes pool-mcp (credits-first, relay-tier, control)'],
    leakMarkers: ['SUPER_SECRET_MARKER'],
  };
  const raw = 'not ok 1 - selectAttemptPlan routes pool-mcp (credits-first, relay-tier, control)\n'
    + 'at scripts/eval.test.mjs:42:5\n'
    + 'commit deadbeef12 SUPER_SECRET_MARKER\n'
    + 'AssertionError: expected 2 got 1\n';
  const clean = redactHiddenMarkersFromDiagnostic(raw, hidden);
  assert.ok(!clean.includes('selectAttemptPlan routes pool-mcp'));
  assert.ok(!clean.includes('scripts/eval.test.mjs'));
  assert.ok(!clean.includes('deadbeef'));
  assert.ok(!clean.includes('SUPER_SECRET_MARKER'));
  assert.match(clean, /AssertionError: expected 2 got 1/);

  const dispatchedPrompts = [];
  const mcpCaller = async ({ tool, args }) => {
    if (tool === 'axon_dispatch') {
      dispatchedPrompts.push(args.prompt);
      return { jobId: `job_scrub_${dispatchedPrompts.length}` };
    }
    if (tool === 'axon_wait') {
      return {
        ready: [{
          jobId: args.jobIds[0],
          status: 'completed',
          slotId: `slot-${dispatchedPrompts.length}`,
          model: 'm1',
          fullText: '{"file":"scripts/a.mjs","before":"0","after":"1"}',
        }],
      };
    }
    throw new Error(`unexpected tool: ${tool}`);
  };

  let vCall = 0;
  const res = await runBlindHarvestTask({
    taskMeta: { taskId: 'scrub-1', tier: 'single_file', crossCrate: false },
    problem: {
      taskId: 'scrub-1',
      tier: 'single_file',
      crossCrate: false,
      symptom: 'wrong return value',
      allowFiles: ['scripts/a.mjs'],
      source: 'export const x = 0;\n',
    },
    hidden,
    maxSemanticAttempts: 2,
    mcpCaller,
    sourceLoader: () => ({ 'scripts/a.mjs': 'export const x = 0;\n' }),
    verifier: async () => {
      vCall++;
      if (vCall === 1) {
        return { publicPassed: false, hiddenPassed: false, stage: 'public_node_test', detail: raw };
      }
      return { publicPassed: true, hiddenPassed: true, stage: 'hidden_node_test' };
    },
  });

  assert.equal(res.leakGuardBlocked, false);
  assert.equal(res.passed, true);
  assert.equal(dispatchedPrompts.length, 2);
  assert.ok(!dispatchedPrompts[1].includes('selectAttemptPlan routes pool-mcp'));
  assert.match(dispatchedPrompts[1], /AssertionError: expected 2 got 1/);
});

test('buildExpandedPreFixSource strips #[cfg(test)] and expands anchor windows when oversized', () => {
  const rsProd = [
    'use std::collections::HashMap;',
    'pub struct State { pub count: usize }',
    'impl State {',
    '    pub fn new() -> Self { Self { count: 0 } }',
    '    pub fn inc(&mut self) { self.count += 1; }',
    '    pub fn helper_anchor_target(&self) -> usize { self.count }',
    '}',
  ].join('\n');
  const rsFull = `${rsProd}\n\n#[cfg(test)]\nmod tests {\n    #[test]\n    fn it_works() { assert_eq!(1, 1); }\n}\n`;
  const problem = {
    taskId: 'exp-1',
    allowFiles: ['crates/demo/src/lib.rs'],
    source: '    pub fn helper_anchor_target(&self) -> usize { self.count }',
  };

  const expanded = buildExpandedPreFixSource(problem, { 'crates/demo/src/lib.rs': rsFull }, 10_000);
  assert.ok(expanded.includes('pub fn inc(&mut self)'));
  assert.ok(!expanded.includes('#[cfg(test)]'));
  assert.ok(!expanded.includes('fn it_works'));

  // Oversized file keeps header + anchor neighborhood within budget.
  const longLines = [];
  for (let i = 0; i < 400; i++) {
    longLines.push(`pub fn filler_fn_${i}() -> usize { ${i} } // padding comment text`);
  }
  longLines[250] = 'pub fn target_buggy_fn(x: usize) -> usize { x }';
  const oversized = longLines.join('\n');
  const sliced = buildExpandedPreFixSource(
    { taskId: 'exp-2', allowFiles: ['crates/demo/src/big.rs'], source: 'pub fn target_buggy_fn(x: usize) -> usize { x }' },
    { 'crates/demo/src/big.rs': oversized },
    3_500,
  );
  assert.ok(Buffer.byteLength(sliced, 'utf8') <= 3_500);
  assert.ok(sliced.includes('filler_fn_0'));
  assert.ok(sliced.includes('target_buggy_fn'));
});

test('previousAttempts includes prior candidate patch on hidden failure without leaking hidden details', async () => {
  const hidden = {
    commitSha: 'aaaa111122223333444455556666777788889999',
    parentSha: 'bbbb111122223333444455556666777788889999',
    testFiles: ['scripts/h.test.mjs'],
    hiddenTestNames: ['super_secret_hidden_edge'],
  };
  const seenPrompts = [];
  const seenRoutes = [];
  let seq = 0;
  const mcpCaller = async ({ tool, args }) => {
    if (tool === 'axon_dispatch') {
      seenPrompts.push(args.prompt);
      seenRoutes.push({ tier: args.maxCostTier, slotId: args.slotId ?? null });
      return { jobId: `job_hist_${++seq}` };
    }
    if (tool === 'axon_wait') {
      const idx = Number(args.jobIds[0].split('_').at(-1));
      const afterVal = idx === 1 ? 'x + 1' : (idx === 2 ? 'x + 2' : (idx === 3 ? 'x + 3' : 'Math.max(0, x)'));
      return {
        ready: [{
          jobId: args.jobIds[0],
          status: 'completed',
          slotId: args.slotId ?? `slot-${idx}`,
          model: 'm-test',
          fullText: JSON.stringify({ file: 'scripts/a.mjs', before: 'return x;', after: `return ${afterVal};` }),
        }],
      };
    }
    throw new Error(`unexpected tool: ${tool}`);
  };

  let vCall = 0;
  const res = await runBlindHarvestTask({
    taskMeta: { taskId: 'hist-esc-1', tier: 'single_file', crossCrate: false },
    problem: {
      taskId: 'hist-esc-1',
      tier: 'single_file',
      crossCrate: false,
      symptom: 'negative inputs fail',
      allowFiles: ['scripts/a.mjs'],
      source: 'export function f(x) { return x; }\n',
    },
    hidden,
    maxCostTier: 'free_pool',
    slotId: 'free-slot',
    escalateCostTier: 'paid_mid',
    escalateSlots: ['esc-slot-a', 'esc-slot-b', 'esc-slot-c'],
    maxSemanticAttempts: 4,
    mcpCaller,
    sourceLoader: () => ({ 'scripts/a.mjs': 'export function f(x) { return x; }\n' }),
    verifier: async () => {
      vCall++;
      if (vCall < 4) {
        return {
          publicPassed: true,
          hiddenPassed: false,
          stage: 'hidden_node_test',
          detail: 'super_secret_hidden_edge FAILED expected 0 got -5',
        };
      }
      return { publicPassed: true, hiddenPassed: true, stage: 'hidden_node_test' };
    },
  });

  assert.equal(res.passed, true);
  assert.equal(res.leakGuardBlocked, false);
  assert.deepEqual(seenRoutes, [
    { tier: 'free_pool', slotId: 'free-slot' },
    { tier: 'paid_mid', slotId: 'esc-slot-a' },
    { tier: 'paid_mid', slotId: 'esc-slot-b' },
    { tier: 'paid_mid', slotId: 'esc-slot-c' },
  ]);
  assert.match(seenPrompts[1], /FAILED hidden verification \(hidden evaluation details withheld\)/);
  assert.match(seenPrompts[1], /return x \+ 1;/);
  assert.ok(!seenPrompts[1].includes('super_secret_hidden_edge'));
  assert.ok(!seenPrompts[1].includes('expected 0 got -5'));

  const parsed = parseCliArgs([
    '--harvest-dir', 'h',
    '--escalate-slots', 's1,s2,s3',
    '--max-prompt-bytes', '60000',
    '--max-wait-ms', '360000',
  ]);
  assert.deepEqual(parsed.escalateSlots, ['s1', 's2', 's3']);
  assert.equal(parsed.maxPromptBytes, 60000);
  assert.equal(parsed.maxWaitMs, 360000);
});

test('runBlindHarvestTask falls back from expandedSource to problem.source on L0 secret guard rejection', async () => {
  const seenPrompts = [];
  const mcpCaller = async ({ tool, args }) => {
    if (tool === 'axon_dispatch') {
      seenPrompts.push(args.prompt);
      if (seenPrompts.length === 1) {
        throw new Error('outbound payload blocked by L0 secret guard (1 hit(s): ["authorization_header"])');
      }
      return { jobId: 'job_l0_fb_ok' };
    }
    if (tool === 'axon_wait') {
      return {
        ready: [{
          jobId: 'job_l0_fb_ok',
          status: 'completed',
          slotId: 'slot-ok',
          model: 'm1',
          fullText: '{"file":"scripts/a.mjs","before":"return 0;","after":"return 1;"}',
        }],
      };
    }
    throw new Error(`unexpected tool: ${tool}`);
  };

  const res = await runBlindHarvestTask({
    taskMeta: { taskId: 'l0-fb-1', tier: 'single_file', crossCrate: false },
    problem: {
      taskId: 'l0-fb-1',
      tier: 'single_file',
      crossCrate: false,
      symptom: 'wrong return value',
      allowFiles: ['scripts/a.mjs'],
      source: 'export function f() { return 0; }\n',
    },
    hidden: {
      commitSha: '1234567890abcdef1234567890abcdef12345678',
      parentSha: 'abcdef1234567890abcdef1234567890abcdef12',
      testFiles: [],
      hiddenTestNames: [],
    },
    maxCostTier: 'free_pool',
    maxPromptBytes: 15_800,
    mcpCaller,
    sourceLoader: () => ({
      'scripts/a.mjs': 'export const AUTH_LINE = "header-context-only";\nexport function f() { return 0; }\n',
    }),
    verifier: async () => ({ publicPassed: true, hiddenPassed: true, stage: 'hidden_node_test' }),
  });

  assert.equal(res.passed, true);
  assert.equal(res.firstHit, true);
  assert.equal(res.leakGuardBlocked, false);
  assert.equal(seenPrompts.length, 2);
  assert.ok(seenPrompts[0].includes('AUTH_LINE'));
  assert.ok(!seenPrompts[1].includes('AUTH_LINE'));
  assert.ok(seenPrompts[1].includes('export function f() { return 0; }'));
});
