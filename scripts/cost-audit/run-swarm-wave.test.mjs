import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import {
  PRIMARY_SLOT,
  ESCALATION_SLOT,
  PRIMARY_MODEL,
  ESCALATION_MODEL,
  buildPrompt,
  buildEscalationHandoff,
  estimateCostCny,
  detectCircuitBreakerSignal,
  evaluateFastPath,
  parseArgs,
  runSwarmWave,
} from './run-swarm-wave.mjs';

async function withTempOut(fn) {
  const dir = mkdtempSync(path.join(tmpdir(), 'swarm-wave-test-'));
  try {
    return await fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

function makeBaseDeps(tasks, overrides = {}) {
  return {
    listWaveIds: () => ['test-wave'],
    getWaveSpec: () => ({ waveId: 'test-wave', tasks }),
    computeWaveManifest: () => ({ digest: 'sha256-test' }),
    materializeWaveRepo: async () => ({ repoDir: '/tmp/fake-repo', publicTestHashes: {} }),
    cleanupWaveRepo: async () => {},
    verifyWaveTask: async () => ({ passed: true, publicPassed: true, hiddenPassed: true }),
    ...overrides,
  };
}

test('estimateCostCny computes empirical rates and returns 0 for missing usage', () => {
  assert.equal(
    estimateCostCny(ESCALATION_MODEL, { prompt: 1_000_000, cached: 200_000, completion: 500_000 }),
    2.3937,
  );
  assert.equal(
    estimateCostCny(PRIMARY_MODEL, { prompt_tokens: 1_000_000, cached_tokens: 400_000, completion_tokens: 500_000 }),
    0.3892,
  );
  assert.equal(estimateCostCny(PRIMARY_MODEL, null), 0);
  assert.equal(estimateCostCny(ESCALATION_MODEL, undefined), 0);
  assert.equal(estimateCostCny('unknown-model', { prompt: 1000, completion: 500 }), 0);
});

test('detectCircuitBreakerSignal classifies 401/403, 5xx, and normal errors', () => {
  assert.equal(detectCircuitBreakerSignal('HTTP 401 Unauthorized'), 'auth_401_403');
  assert.equal(detectCircuitBreakerSignal('status=403 Forbidden'), 'auth_401_403');
  for (const code of ['500 Internal Server Error', '502 Bad Gateway', '503 Service Unavailable', '504 Gateway Timeout']) {
    assert.equal(detectCircuitBreakerSignal(code), 'upstream_5xx');
  }
  assert.equal(detectCircuitBreakerSignal('AssertionError: expected 1 to equal 2'), null);
  assert.equal(detectCircuitBreakerSignal(null), null);
});

test('evaluateFastPath accepts single safe file and rejects blacklisted, multi-file, and structural tasks', () => {
  assert.equal(evaluateFastPath({ ownedFiles: ['src/worker.rs'], prompt: 'Fix off-by-one bug' }).eligible, true);
  assert.equal(evaluateFastPath({ ownedFiles: ['crates/app/Cargo.toml'], prompt: 'Update dep' }).eligible, false);
  assert.equal(evaluateFastPath({ ownedFiles: ['src/lib.rs'], prompt: 'Export fn' }).eligible, false);
  assert.equal(evaluateFastPath({ ownedFiles: ['src/a.rs', 'src/b.rs'], prompt: 'Fix bug' }).eligible, false);
  assert.equal(
    evaluateFastPath({ ownedFiles: ['src/worker.rs'], prompt: 'Create a new module for auth' }).eligible,
    false,
  );
});

test('parseArgs parses wave runner CLI flags and rejects invalid values', () => {
  const parsed = parseArgs([
    '--round', 'v2',
    '--wave=wave-a',
    '--dry-run',
    '--verify-fixtures',
    '--confirm-paid-run',
    '--max-paid-calls', '5',
  ]);
  assert.deepEqual(
    {
      round: parsed.round,
      wave: parsed.wave,
      dryRun: parsed.dryRun,
      verifyFixtures: parsed.verifyFixtures,
      confirmPaidRun: parsed.confirmPaidRun,
      maxPaidCalls: parsed.maxPaidCalls,
    },
    { round: 'v2', wave: 'wave-a', dryRun: true, verifyFixtures: true, confirmPaidRun: true, maxPaidCalls: 5 },
  );
  assert.throws(() => parseArgs(['--round', 'v9']), /Invalid --round/);
  assert.throws(() => parseArgs(['--unknown-flag']), /Unknown flag/);
});

test('runSwarmWave safety gate rejects before any MCP call without confirmPaidRun or dryRun', async () => {
  let mcpCalls = 0;
  let materializeCalls = 0;
  await assert.rejects(
    () => runSwarmWave({ wave: 'test-wave' }, makeBaseDeps([], {
      mcpCall: async () => { mcpCalls += 1; return {}; },
      materializeWaveRepo: async () => { materializeCalls += 1; return '/tmp/repo'; },
    })),
    /--confirm-paid-run/,
  );
  assert.equal(mcpCalls, 0);
  assert.equal(materializeCalls, 0);
});

test('runSwarmWave handles Stage 1 parallel dispatch, axon_retry escalation, lowTokens accounting, and axon_apply_batch', async () => {
  await withTempOut(async outDir => {
    const tasks = [
      { id: 't1', stage: 1, ownedFiles: ['src/a.rs'], publicVerifyCmd: 'cargo test a', prompt: 'Fix a' },
      { id: 't2', stage: 1, ownedFiles: ['src/b.rs'], publicVerifyCmd: 'cargo test b', prompt: 'Fix b' },
    ];
    const calls = [];
    const jobs = {
      j1: { status: 'succeeded', worktreePath: '/wt/t1', usage: { prompt: 1000, cached: 200, completion: 300 } },
      j2: {
        status: 'failed',
        retryable: true,
        failedWorktreePath: '/wt/t2-fail',
        error: 'test failed',
        usage: { prompt: 2000, cached: 500, completion: 400 },
      },
      'j2-retry': { status: 'succeeded', worktreePath: '/wt/t2-ok', usage: { prompt: 3000, cached: 1000, completion: 600 } },
    };
    const deps = makeBaseDeps(tasks, {
      mcpCall: async (name, args) => {
        calls.push({ name, args });
        if (name === 'axon_dispatch') return { jobId: args.ownedFiles[0] === 'src/a.rs' ? 'j1' : 'j2' };
        if (name === 'axon_retry') return { jobId: 'j2-retry' };
        if (name === 'axon_wait') return { ready: [{ jobId: args.jobIds[0], ...jobs[args.jobIds[0]] }] };
        if (name === 'axon_apply_batch') return { verifyInvocations: 3, bisected: true, rejectedItems: [{ worktreePath: '/wt/t1' }] };
        throw new Error(`Unexpected tool: ${name}`);
      },
      verifyWaveTask: async wt => ({ passed: wt === '/wt/t1' || wt === '/wt/t2-ok', publicPassed: true, hiddenPassed: true }),
    });
    const summary = await runSwarmWave({ wave: 'test-wave', confirmPaidRun: true, outDir }, deps);
    const retryCall = calls.find(c => c.name === 'axon_retry');
    assert.ok(retryCall, 'expected axon_retry on retryable Attempt 1 failure');
    assert.equal(retryCall.args.slotId, ESCALATION_SLOT);
    assert.equal(retryCall.args.jobId, 'j2');
    assert.equal(calls.filter(c => c.name === 'axon_dispatch' && c.args.slotId === PRIMARY_SLOT).length, 2);
    assert.deepEqual(summary.metrics.lowTokens, { prompt: 3000, cached: 700, completion: 700, total: 3700 });
    assert.deepEqual(summary.metrics.strongTokens, { prompt: 3000, cached: 1000, completion: 600, total: 3600 });
    assert.equal(summary.metrics.paidCallsMade, 3);
    assert.equal(summary.metrics.retryCount, 1);
    assert.equal(summary.metrics.escalationCount, 1);
    assert.equal(summary.metrics.batchVerifyInvocations, 3);
    assert.equal(summary.metrics.bisectionCount, 1);
    assert.equal(summary.metrics.conflictCount, 1);
    assert.equal(summary.metrics.qualifiedCount, 1);
    assert.equal(summary.tasks[0].batchRejected, true);
    assert.equal(summary.tasks[1].qualified, true);
  });
});

test('runSwarmWave trips circuit breaker immediately on 403 and after 3 consecutive 503s', async () => {
  await withTempOut(async outDir => {
    const seqTasks = [1, 2, 3].map(n => ({ id: `t${n}`, stage: n, ownedFiles: [`src/f${n}.rs`], prompt: `Fix ${n}` }));
    const res403 = await runSwarmWave({ wave: 'test-wave', confirmPaidRun: true, outDir }, makeBaseDeps(seqTasks, {
      mcpCall: async name => (name === 'axon_dispatch' ? { status: 'failed', error: 'HTTP 403 Forbidden' } : {}),
    }));
    assert.equal(res403.circuitBreakerTripped, true);
    assert.equal(res403.circuitBreakerReason, 'auth_401_403');
    assert.equal(res403.metrics.paidCallsMade, 1);
    assert.equal(res403.tasks[1].skippedReason, 'circuit_breaker');

    const res503 = await runSwarmWave({ wave: 'test-wave', confirmPaidRun: true, maxPaidCalls: 10, outDir }, makeBaseDeps(seqTasks, {
      mcpCall: async name => (name === 'axon_dispatch' ? { status: 'failed', error: 'HTTP 503 Service Unavailable' } : {}),
    }));
    assert.equal(res503.circuitBreakerTripped, true);
    assert.equal(res503.circuitBreakerReason, 'upstream_5xx');
    assert.equal(res503.metrics.paidCallsMade, 3);
    assert.equal(res503.tasks[2].skippedReason, 'circuit_breaker');
  });
});

test('runSwarmWave enforces maxPaidCalls hard cap', async () => {
  await withTempOut(async outDir => {
    const tasks = [1, 2, 3].map(n => ({ id: `t${n}`, stage: n, ownedFiles: [`src/c${n}.rs`], prompt: `Fix ${n}` }));
    let dispatches = 0;
    const summary = await runSwarmWave({ wave: 'test-wave', confirmPaidRun: true, maxPaidCalls: 2, outDir }, makeBaseDeps(tasks, {
      mcpCall: async name => {
        if (name === 'axon_dispatch') {
          dispatches += 1;
          return { status: 'succeeded', worktreePath: `/wt/c${dispatches}` };
        }
        return { verifyInvocations: 1, bisected: false, rejectedItems: [] };
      },
    }));
    assert.equal(dispatches, 2);
    assert.equal(summary.metrics.paidCallsMade, 2);
    assert.equal(summary.metrics.qualifiedCount, 2);
    assert.equal(summary.tasks[2].skippedReason, 'max_paid_calls');
  });
});

test('runSwarmWave waits through axon_wait timedOut envelopes and reads nested result.worktree.worktreePath', async () => {
  await withTempOut(async outDir => {
    const tasks = [
      { id: 'chunk_1', stage: 1, ownedFiles: ['src/chunk.rs'], publicVerifyCmd: 'cargo test chunk', prompt: 'Fix chunk' },
    ];
    let waitCalls = 0;
    const deps = makeBaseDeps(tasks, {
      mcpCall: async name => {
        if (name === 'axon_dispatch') {
          return { ok: true, jobId: 'j_chunk_1', status: 'running' };
        }
        if (name === 'axon_wait') {
          waitCalls += 1;
          if (waitCalls === 1) {
            return { ok: true, timedOut: true, ready: [], pending: [{ jobId: 'j_chunk_1', status: 'running' }] };
          }
          return {
            ok: true,
            timedOut: false,
            ready: [
              {
                jobId: 'j_chunk_1',
                status: 'completed',
                result: {
                  slotId: 'relay-axon-audit-treat',
                  model: 'deepseek-v4.1-flash-1214',
                  usage: { promptTokens: 120, cachedPromptTokens: 20, completionTokens: 30, totalTokens: 150 },
                  worktree: { worktreePath: 'C:\\mock\\wt_chunk_1' },
                },
              },
            ],
          };
        }
        if (name === 'axon_apply_batch') {
          return { ok: true, verifyInvocations: 1, bisected: false, rejectedItems: [] };
        }
        throw new Error(`Unexpected tool: ${name}`);
      },
      verifyWaveTask: async workdir => {
        assert.equal(workdir, 'C:\\mock\\wt_chunk_1');
        return { ok: true, publicPassed: true, hiddenPassed: true, summary: 'all_public_and_hidden_ok' };
      },
    });

    const summary = await runSwarmWave({ wave: 'test-wave', confirmPaidRun: true, outDir }, deps);
    assert.equal(summary.metrics.qualifiedCount, 1);
    assert.equal(summary.metrics.firstPassQualifiedCount, 1);
    assert.equal(summary.metrics.lowTokens.total, 150);
    assert.equal(summary.metrics.lowTokens.cached, 20);
    assert.equal(summary.metrics.batchVerifyInvocations, 1);
    assert.equal(summary.tasks[0].attempts[0].diagnostic, 'all_public_and_hidden_ok');
    assert.equal(waitCalls, 2);
  });
});

test('buildEscalationHandoff bounds length, stays actionable, and never echoes hidden-test detail', () => {
  const publicFail = buildEscalationHandoff({
    publicPassed: false,
    hiddenPassed: false,
    detail: `AssertionError: expected 1 to equal 2 ${'x'.repeat(900)}`,
  });
  assert.ok(publicFail.startsWith('Prior attempt failed public verification: '));
  assert.ok(publicFail.length <= 500);

  const hiddenFail = buildEscalationHandoff({
    publicPassed: true,
    hiddenPassed: false,
    detail: 'assert SECRET_HIDDEN_ASSERTION(empty_input) == 0',
  });
  assert.equal(
    hiddenFail,
    'Prior attempt passed public tests, but failed hidden contract edge cases. Re-read the full contract and double-check all boundary conditions, empty/invalid inputs, sorting, and rounding.',
  );
  assert.ok(hiddenFail.length <= 500);
  assert.ok(!hiddenFail.includes('SECRET_HIDDEN_ASSERTION'));

  const other = buildEscalationHandoff({ publicPassed: true, hiddenPassed: true, detail: `no worktree ${'y'.repeat(600)}` });
  assert.ok(other.length <= 500);
  assert.ok(!other.includes('SECRET'));
});

test('runSwarmWave forwards capped referenceFiles on axon_dispatch and keeps the inline read-only section out of prompts', async () => {
  await withTempOut(async outDir => {
    const depFiles = ['ref/d1.rs', 'ref/d2.rs', 'ref/d3.rs', 'ref/d4.rs', 'ref/d5.rs', 'ref/d6.rs', 'ref/d7.rs'];
    const tasks = [
      {
        id: 't1',
        stage: 1,
        ownedFiles: ['src/owned.rs'],
        publicTestFiles: ['tests/pub1.test.ts', 'tests/pub2.test.ts', 'tests/pub3.test.ts', 'tests/pub4.test.ts'],
        dependsOn: ['t0'],
        hiddenTests: { 'tests/hidden.test.ts': 'SECRET_HIDDEN' },
        prompt: 'Fix it',
      },
      { id: 't0', stage: 2, ownedFiles: depFiles, prompt: 'Later stage fix' },
    ];
    const dispatches = [];
    const deps = makeBaseDeps(tasks, {
      mcpCall: async (name, args) => {
        if (name === 'axon_dispatch') {
          dispatches.push(args);
          return { status: 'succeeded', worktreePath: `/wt/${args.ownedFiles[0].replace(/\W+/g, '_')}` };
        }
        if (name === 'axon_apply_batch') return { verifyInvocations: 1, bisected: false, rejectedItems: [] };
        throw new Error(`Unexpected tool: ${name}`);
      },
      verifyWaveTask: async () => ({ passed: true, publicPassed: true, hiddenPassed: true, summary: 'ok' }),
    });

    const summary = await runSwarmWave({ wave: 'test-wave', confirmPaidRun: true, maxPaidCalls: 10, outDir }, deps);
    assert.equal(summary.metrics.qualifiedCount, 2);

    const primaryArgs = dispatches.find(args => args.ownedFiles.includes('src/owned.rs'));
    assert.ok(primaryArgs, 'expected a primary dispatch for the t1 task');
    assert.equal(primaryArgs.slotId, PRIMARY_SLOT);
    assert.deepEqual(primaryArgs.referenceFiles, [
      'tests/pub1.test.ts',
      'tests/pub2.test.ts',
      'tests/pub3.test.ts',
      'tests/pub4.test.ts',
      'ref/d1.rs',
      'ref/d2.rs',
      'ref/d3.rs',
      'ref/d4.rs',
    ]);
    assert.equal(primaryArgs.referenceFiles.length, 8, 'referenceFiles must be capped at 8 paths');
    assert.ok(!primaryArgs.referenceFiles.includes('src/owned.rs'), 'owned files must never be reference files');
    assert.ok(!primaryArgs.referenceFiles.includes('tests/hidden.test.ts'), 'hidden tests must never be reference files');
    assert.ok(!primaryArgs.referenceFiles.includes('ref/d5.rs'), 'referenceFiles must be capped at 8 paths');
    assert.ok(
      !primaryArgs.prompt.includes('## Read-Only Reference Context'),
      'packed read-only context must not be inlined when native referenceFiles are used',
    );
    assert.ok(!primaryArgs.prompt.includes('SECRET_HIDDEN'), 'hidden tests must never leak into the prompt');

    const laterArgs = dispatches.find(args => args.ownedFiles.includes('ref/d1.rs'));
    assert.ok(laterArgs, 'expected a dispatch for the stage 2 task');
    assert.equal(
      Object.prototype.hasOwnProperty.call(laterArgs, 'referenceFiles'),
      false,
      'referenceFiles must be omitted when there is nothing to reference',
    );
  });
});

test('escalation axon_dispatch includes a bounded Previous Attempt Note without leaking hidden test details', async () => {
  await withTempOut(async outDir => {
    const tasks = [
      {
        id: 't1',
        stage: 1,
        ownedFiles: ['src/round.rs'],
        publicTestFiles: ['tests/pub.test.ts'],
        hiddenTests: { 'tests/hidden.test.ts': 'assert SECRET_HIDDEN_ASSERTION(0) == 42' },
        prompt: 'Fix rounding',
      },
    ];
    const dispatches = [];
    let verifyCalls = 0;
    const deps = makeBaseDeps(tasks, {
      mcpCall: async (name, args) => {
        if (name === 'axon_dispatch') {
          dispatches.push(args);
          return { status: 'succeeded', worktreePath: args.slotId === PRIMARY_SLOT ? '/wt/primary' : '/wt/escalated' };
        }
        if (name === 'axon_apply_batch') return { verifyInvocations: 1, bisected: false, rejectedItems: [] };
        throw new Error(`Unexpected tool: ${name}`);
      },
      verifyWaveTask: async () => {
        verifyCalls += 1;
        if (verifyCalls === 1) {
          return {
            passed: false,
            publicPassed: true,
            hiddenPassed: false,
            summary: 'hidden tests failed (status 1) SECRET_HIDDEN_ASSERTION(0) == 42',
          };
        }
        return { passed: true, publicPassed: true, hiddenPassed: true, summary: 'ok' };
      },
    });

    const summary = await runSwarmWave({ wave: 'test-wave', confirmPaidRun: true, outDir }, deps);
    assert.equal(dispatches.length, 2, 'expected primary dispatch plus a non-retry escalation dispatch');
    const escalatedArgs = dispatches[1];
    assert.equal(escalatedArgs.slotId, ESCALATION_SLOT);
    assert.deepEqual(escalatedArgs.referenceFiles, ['tests/pub.test.ts']);

    const marker = '\n\n## Previous Attempt Note\n';
    const markerIndex = escalatedArgs.prompt.indexOf(marker);
    assert.notEqual(markerIndex, -1, 'escalation prompt must carry a Previous Attempt Note section');
    const handoff = escalatedArgs.prompt.slice(markerIndex + marker.length);
    assert.ok(handoff.length > 0 && handoff.length <= 500, `handoff must be bounded, got ${handoff.length} chars`);
    assert.ok(!handoff.includes('SECRET_HIDDEN_ASSERTION'), 'handoff must never leak hidden test assertions');
    assert.ok(!handoff.includes('hidden.test.ts'), 'handoff must never leak hidden test paths');
    assert.equal(summary.metrics.escalationCount, 1);
    assert.equal(summary.metrics.qualifiedCount, 1);
  });
});

test('buildPrompt packs bounded read-only publicTestFiles and dependsOn files while excluding hiddenTests and ownedFiles', () => {
  const dir = mkdtempSync(path.join(tmpdir(), 'swarm-wave-prompt-'));
  try {
    mkdirSync(path.join(dir, 'tests'), { recursive: true });
    writeFileSync(path.join(dir, 'owned.ts'), 'export const OWNED_SENTINEL = "owned-body-sentinel";\n');
    writeFileSync(path.join(dir, 'dep.py'), 'DEP_SENTINEL = "dep-body-sentinel"\n');
    writeFileSync(
      path.join(dir, 'tests/pub.test.ts'),
      'export const PUBLIC_TEST_SENTINEL = "public-test-body-sentinel";\n',
    );
    writeFileSync(path.join(dir, 'tests/hidden.test.ts'), 'export const HIDDEN_TEST_SENTINEL = "SECRET";\n');

    const prompt = buildPrompt(
      {
        taskId: 't2',
        prompt: 'fix it',
        ownedFiles: ['owned.ts'],
        publicTestFiles: ['tests/pub.test.ts'],
        dependsOn: ['t1'],
        hiddenTests: { 'tests/hidden.test.ts': 'SECRET' },
      },
      dir,
      new Map([['t1', { taskId: 't1', ownedFiles: ['dep.py'] }]]),
    );

    assert.equal(typeof prompt, 'string');
    const marker = 'Read-Only Reference Context';
    const markerIndex = prompt.indexOf(marker);
    assert.notEqual(markerIndex, -1, 'prompt should contain a Read-Only Reference Context section');
    const readOnlySection = prompt.slice(markerIndex);

    assert.ok(readOnlySection.includes('tests/pub.test.ts'), 'public test path should be packed read-only');
    assert.ok(readOnlySection.includes('public-test-body-sentinel'), 'public test content should be packed read-only');
    assert.ok(readOnlySection.includes('dep.py'), 'dependency owned file path should be packed read-only');
    assert.ok(readOnlySection.includes('dep-body-sentinel'), 'dependency owned file content should be packed read-only');

    assert.ok(!prompt.includes('SECRET'), 'hidden test body must never be packed');
    assert.ok(!prompt.includes('hidden.test.ts'), 'hidden test path must never be packed');
    assert.ok(
      !readOnlySection.includes('owned-body-sentinel'),
      'the task owned file content must not be packed in the read-only section',
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
