import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  buildBlindRepairPrompt,
  callPoolMcp,
  dispatchBlindAttempt,
  normalizeCandidateReply,
  runBlindSuite,
  runBlindTask,
} from './run-blind.mjs';
import { getTask, sanitizeFeedback } from './trial.mjs';

test('normalizeCandidateReply handles raw JSON, json fences, plain fences, prose, and non-strings', () => {
  const json = '{"edits":{"a.rs":{"before":"x","after":"y"}}}';
  assert.equal(normalizeCandidateReply(`  ${json}\n`), json);
  assert.equal(normalizeCandidateReply('```json\n' + json + '\n```'), json);
  assert.equal(normalizeCandidateReply('```JSON  \r\n  ' + json + '  \r\n```'), json);
  assert.equal(normalizeCandidateReply('```\n' + json + '\n```'), json);

  const prose = 'Here is the fix:\n```json\n' + json + '\n```\nHope that helps.';
  assert.equal(normalizeCandidateReply(prose), prose);
  assert.equal(normalizeCandidateReply('  plain prose without fences  '), 'plain prose without fences');
  assert.equal(normalizeCandidateReply(null), '');
  assert.equal(normalizeCandidateReply(undefined), '');
  assert.equal(normalizeCandidateReply(123), '');
});

test('buildBlindRepairPrompt includes problem fields and sanitized feedback without leaking hidden markers', () => {
  const task = getTask('budget');
  const problem = {
    taskId: task.id,
    symptom: task.symptom,
    allowFiles: [task.file],
    instruction: 'Return only a JSON object.',
    format: { edits: { [task.file]: { before: '<exact>', after: '<replacement>' } } },
    source: 'pub fn apply_settle() { if self.reserved < held { return Err(e); } }',
    baseline: task.baseline,
    hiddenRun: { secret: 'should_never_appear' },
    hiddenTest: 'budget_refund_settle_preserves_unknown_hold',
  };

  const feedback = sanitizeFeedback({
    status: 'hidden-failed',
    hiddenRun: { passed: false, outputExcerpt: 'budget_refund_settle_preserves_unknown_hold FAILED' },
  });

  const prompt = buildBlindRepairPrompt(problem, feedback);
  assert.ok(prompt.includes(problem.taskId));
  assert.ok(prompt.includes(problem.symptom));
  assert.ok(prompt.includes(task.file));
  assert.ok(prompt.includes(problem.instruction));
  assert.ok(prompt.includes(problem.source));
  assert.ok(prompt.includes('Previous attempt feedback:'));
  assert.ok(prompt.includes('status: rejected'));
  assert.ok(prompt.includes(feedback.detail));

  assert.ok(!prompt.includes(task.baseline));
  assert.ok(!prompt.includes('hiddenTest'));
  assert.ok(!prompt.includes('hiddenRun'));
  for (const marker of task.leakMarkers) {
    assert.ok(!prompt.includes(marker), `prompt leaked marker: ${marker}`);
  }
});

test('dispatchBlindAttempt polls across multiple axon_wait ticks and normalizes reply', async () => {
  const calls = [];
  let waitCount = 0;

  const mcpCaller = async ({ tool, args }) => {
    calls.push({ tool, args });
    if (tool === 'axon_dispatch') {
      assert.equal(args.role, 'readonly');
      assert.equal(args.async, true);
      assert.equal(args.maxCostTier, 'free_pool');
      assert.deepEqual(args.excludeSlots, ['slot-bad']);
      return { jobId: 'job_poll_1' };
    }
    if (tool === 'axon_wait') {
      waitCount++;
      if (waitCount < 3) {
        return { ready: [{ jobId: 'job_poll_1', status: 'running' }] };
      }
      return {
        ready: [{
          jobId: 'job_poll_1',
          status: 'completed',
          fullText: '```json\n{"edits":{"f.rs":{"before":"a","after":"b"}}}\n```',
          fullTextTruncated: false,
          slotId: 'slot-1',
          model: 'test-model',
          family: 'test-family',
          costTier: 'free_pool',
          latencyMs: 420,
        }],
      };
    }
    throw new Error(`unexpected tool: ${tool}`);
  };

  const res = await dispatchBlindAttempt({
    prompt: 'fix it',
    excludeSlots: ['slot-bad'],
    waitTimeoutMs: 50,
    maxWaitMs: 5000,
    mcpCaller,
  });

  assert.equal(waitCount, 3);
  assert.equal(res.jobId, 'job_poll_1');
  assert.equal(res.normalizedText, '{"edits":{"f.rs":{"before":"a","after":"b"}}}');
  assert.equal(res.slotId, 'slot-1');
  assert.equal(res.model, 'test-model');
  assert.equal(res.family, 'test-family');
  assert.equal(res.costTier, 'free_pool');
  assert.equal(res.latencyMs, 420);
});

test('dispatchBlindAttempt paginates axon_read_output when fullTextTruncated is true', async () => {
  const pages = [
    { text: '{"edits":{"f.rs":', nextOffset: 17, hasMore: true },
    { text: '{"before":"old",', nextOffset: 33, hasMore: true },
    { text: '"after":"new"}}}', nextOffset: 49, hasMore: false },
  ];
  const readOffsets = [];

  const mcpCaller = async ({ tool, args }) => {
    if (tool === 'axon_dispatch') return { jobId: 'job_trunc_1' };
    if (tool === 'axon_wait') {
      return {
        ready: [{
          jobId: 'job_trunc_1',
          status: 'completed',
          fullText: '{"edits":...truncated',
          fullTextTruncated: true,
          output: { handle: 'out_handle_99' },
          slotId: 'slot-2',
          model: 'big-model',
        }],
      };
    }
    if (tool === 'axon_read_output') {
      assert.equal(args.handle, 'out_handle_99');
      readOffsets.push(args.offset);
      return pages[readOffsets.length - 1];
    }
    throw new Error(`unexpected tool: ${tool}`);
  };

  const res = await dispatchBlindAttempt({
    prompt: 'fix it',
    mcpCaller,
  });

  assert.deepEqual(readOffsets, [0, 17, 33]);
  assert.equal(res.rawText, '{"edits":{"f.rs":{"before":"old","after":"new"}}}');
  assert.equal(res.normalizedText, '{"edits":{"f.rs":{"before":"old","after":"new"}}}');
});

test('dispatchBlindAttempt throws timeout error when maxWaitMs elapses', async () => {
  const mcpCaller = async ({ tool }) => {
    if (tool === 'axon_dispatch') return { jobId: 'job_timeout_1' };
    if (tool === 'axon_wait') {
      await new Promise(r => setTimeout(r, 15));
      return { ready: [] };
    }
    throw new Error(`unexpected tool: ${tool}`);
  };

  await assert.rejects(
    () => dispatchBlindAttempt({
      prompt: 'fix it',
      waitTimeoutMs: 10,
      maxWaitMs: 30,
      mcpCaller,
    }),
    /Timed out waiting for job job_timeout_1/,
  );
});

function createFakeTrialRunner({ onReceive, onVerify, maxAttempts = 2 } = {}) {
  const calls = [];
  let attemptCounter = 0;
  const attemptsHistory = [];

  const runner = (args) => {
    calls.push(args);
    const [cmd, taskDir] = args;

    if (cmd === 'prepare') {
      mkdirSync(taskDir, { recursive: true });
      return { status: 0, stdout: '', stderr: '' };
    }

    if (cmd === 'export') {
      const taskId = args[args.indexOf('--task') + 1];
      writeFileSync(
        join(taskDir, 'problem.json'),
        JSON.stringify({
          taskId,
          symptom: `Symptom for ${taskId}`,
          allowFiles: ['crates/demo/src/lib.rs'],
          maxAttempts,
          instruction: 'Return only JSON.',
          format: { edits: { 'crates/demo/src/lib.rs': { before: '<before>', after: '<after>' } } },
          source: 'fn broken() { 0 }',
        }, null, 2),
        'utf8',
      );
      return { status: 0, stdout: '', stderr: '' };
    }

    if (cmd === 'receive') {
      attemptCounter++;
      const slotDir = join(taskDir, 'blind', String(attemptCounter));
      mkdirSync(slotDir, { recursive: true });
      const outcome = onReceive ? onReceive({ attempt: attemptCounter, args, slotDir }) : { status: 0 };
      if (outcome.resultJson) {
        writeFileSync(join(slotDir, 'result.json'), JSON.stringify(outcome.resultJson), 'utf8');
        attemptsHistory.push(outcome.resultJson);
      }
      return { status: outcome.status ?? 0, stdout: '', stderr: outcome.stderr ?? '' };
    }

    if (cmd === 'verify') {
      const slotDir = join(taskDir, 'blind', String(attemptCounter));
      const outcome = onVerify
        ? onVerify({ attempt: attemptCounter, args, slotDir })
        : { status: 0, resultJson: { status: 'accepted', hiddenRun: { testsPassed: 2 } } };
      if (outcome.resultJson) {
        writeFileSync(join(slotDir, 'result.json'), JSON.stringify(outcome.resultJson), 'utf8');
        attemptsHistory.push(outcome.resultJson);
      }
      return { status: outcome.status ?? 0, stdout: outcome.resultJson?.status ?? '', stderr: '' };
    }

    if (cmd === 'report') {
      const accepted = attemptsHistory.some(a => a.status === 'accepted');
      const firstHit = attemptsHistory[0]?.status === 'accepted';
      const bestHiddenPassed = Math.max(0, ...attemptsHistory.map(a => a.hiddenRun?.testsPassed ?? 0));
      return {
        status: 0,
        stdout: JSON.stringify({ accepted, firstHit, bestHiddenPassed, count: attemptsHistory.length }),
        stderr: '',
      };
    }

    throw new Error(`unexpected trial command: ${cmd}`);
  };

  return { runner, calls };
}

test('runBlindTask stops early on first-attempt acceptance and writes provenance artifacts', async () => {
  const workDir = mkdtempSync(join(tmpdir(), 'blind-task-first-'));
  try {
    let dispatchCalls = 0;
    const mcpCaller = async ({ tool }) => {
      if (tool === 'axon_dispatch') {
        dispatchCalls++;
        return { jobId: `job_first_${dispatchCalls}` };
      }
      if (tool === 'axon_wait') {
        return {
          ready: [{
            jobId: `job_first_${dispatchCalls}`,
            status: 'completed',
            fullText: '{"edits":{"crates/demo/src/lib.rs":{"before":"0","after":"1"}}}',
            slotId: 'slot-a',
            model: 'm1',
            family: 'fam1',
            costTier: 'free_pool',
            latencyMs: 123,
          }],
        };
      }
      throw new Error(`unexpected tool: ${tool}`);
    };

    const { runner } = createFakeTrialRunner();
    const res = await runBlindTask({
      taskId: 'permit',
      taskDir: join(workDir, 'permit'),
      mcpCaller,
      trialRunner: runner,
    });

    assert.equal(dispatchCalls, 1);
    assert.equal(res.accepted, true);
    assert.equal(res.firstHit, true);
    assert.equal(res.attemptsCount, 1);
    assert.equal(res.hiddenPassed, 2);
    assert.equal(res.hiddenPossible, 2);
    assert.ok(existsSync(res.reportPath));
    assert.ok(existsSync(join(workDir, 'permit', 'attempt-1-reply.json')));
    const meta = JSON.parse(readFileSync(join(workDir, 'permit', 'attempt-1-meta.json'), 'utf8'));
    assert.equal(meta.jobId, 'job_first_1');
    assert.equal(meta.slotId, 'slot-a');
    assert.match(meta.rawSha256, /^[a-f0-9]{64}$/);
  } finally {
    rmSync(workDir, { recursive: true, force: true });
  }
});

test('runBlindTask feeds sanitized feedback to attempt 2 after receive rejection and succeeds', async () => {
  const workDir = mkdtempSync(join(tmpdir(), 'blind-task-retry-'));
  try {
    const seenPrompts = [];
    let dispatchCalls = 0;

    const mcpCaller = async ({ tool, args }) => {
      if (tool === 'axon_dispatch') {
        dispatchCalls++;
        seenPrompts.push(args.prompt);
        return { jobId: `job_retry_${dispatchCalls}` };
      }
      if (tool === 'axon_wait') {
        return {
          ready: [{
            jobId: `job_retry_${dispatchCalls}`,
            status: 'completed',
            fullText: dispatchCalls === 1
              ? 'not valid json'
              : '{"edits":{"crates/demo/src/lib.rs":{"before":"0","after":"1"}}}',
            slotId: 'slot-b',
            model: 'm2',
          }],
        };
      }
      throw new Error(`unexpected tool: ${tool}`);
    };

    const { runner } = createFakeTrialRunner({
      onReceive: ({ attempt }) => {
        if (attempt === 1) {
          return { status: 1, resultJson: { status: 'protocol' } };
        }
        return { status: 0 };
      },
      onVerify: () => ({
        status: 0,
        resultJson: { status: 'accepted', hiddenRun: { testsPassed: 2 } },
      }),
    });

    const res = await runBlindTask({
      taskId: 'budget',
      taskDir: join(workDir, 'budget'),
      mcpCaller,
      trialRunner: runner,
    });

    assert.equal(dispatchCalls, 2);
    assert.equal(seenPrompts.length, 2);
    assert.ok(!seenPrompts[0].includes('Previous attempt feedback:'));
    assert.ok(seenPrompts[1].includes('Previous attempt feedback:'));
    assert.ok(seenPrompts[1].includes('status: protocol'));
    assert.equal(res.accepted, true);
    assert.equal(res.firstHit, false);
    assert.equal(res.attemptsCount, 2);
    assert.equal(res.hiddenPassed, 2);
  } finally {
    rmSync(workDir, { recursive: true, force: true });
  }
});

test('runBlindSuite enforces bounded concurrency, aggregates metrics, and writes blind-summary.json', async () => {
  const outDir = mkdtempSync(join(tmpdir(), 'blind-suite-'));
  try {
    let active = 0;
    let peakActive = 0;
    let jobSeq = 0;
    const jobToTask = new Map();

    const mcpCaller = async ({ tool, args }) => {
      if (tool === 'axon_dispatch') {
        active++;
        peakActive = Math.max(peakActive, active);
        await new Promise(r => setTimeout(r, 25));
        const jobId = `job_suite_${++jobSeq}`;
        const taskMatch = args.prompt.match(/^Task:\s+(\S+)/m);
        jobToTask.set(jobId, taskMatch ? taskMatch[1] : 'unknown');
        return { jobId };
      }
      if (tool === 'axon_wait') {
        const jobId = args.jobIds[0];
        await new Promise(r => setTimeout(r, 15));
        active--;
        return {
          ready: [{
            jobId,
            status: 'completed',
            fullText: '{"edits":{"crates/demo/src/lib.rs":{"before":"0","after":"1"}}}',
            slotId: 'slot-suite',
            model: 'suite-model',
          }],
        };
      }
      throw new Error(`unexpected tool: ${tool}`);
    };

    const taskRunners = new Map();
    const trialRunner = (args, opts) => {
      const taskDir = args[1];
      if (!taskRunners.has(taskDir)) {
        const isRecovery = taskDir.endsWith('recovery');
        const isContext = taskDir.endsWith('context');
        taskRunners.set(taskDir, createFakeTrialRunner({
          onVerify: ({ attempt }) => {
            if (isRecovery) {
              return { status: 1, resultJson: { status: 'hidden-failed', hiddenRun: { testsPassed: 1 } } };
            }
            if (isContext && attempt === 1) {
              return { status: 1, resultJson: { status: 'public-failed', hiddenRun: null } };
            }
            return { status: 0, resultJson: { status: 'accepted', hiddenRun: { testsPassed: 2 } } };
          },
        }).runner);
      }
      return taskRunners.get(taskDir)(args, opts);
    };

    const summary = await runBlindSuite({
      tasks: ['permit', 'budget', 'context', 'recovery'],
      outDir,
      concurrency: 2,
      mcpCaller,
      trialRunner,
    });

    assert.ok(peakActive <= 2, `expected peak concurrency <= 2, got ${peakActive}`);
    assert.equal(summary.schemaVersion, 1);
    assert.equal(summary.dataKind, 'real');
    assert.equal(summary.ok, false);
    assert.equal(summary.totalTasks, 4);
    assert.equal(summary.acceptedCount, 3);
    assert.equal(summary.firstHitCount, 2);
    assert.equal(summary.passRate, 0.75);
    assert.equal(summary.firstHitRate, 0.5);
    assert.equal(summary.totalHiddenPassed, 7);
    assert.equal(summary.totalHiddenPossible, 8);
    assert.equal(summary.tasks.length, 4);

    const written = JSON.parse(readFileSync(join(outDir, 'blind-summary.json'), 'utf8'));
    assert.deepEqual(written, summary);
  } finally {
    rmSync(outDir, { recursive: true, force: true });
  }
});

test('callPoolMcp sends JSON-RPC 2.0 with Bearer auth and parses structuredContent, text JSON, plain text, and errors', async () => {
  const originalFetch = globalThis.fetch;
  try {
    let lastReq = null;
    globalThis.fetch = async (url, init) => {
      lastReq = { url, init, body: JSON.parse(init.body) };
      return new Response(JSON.stringify({
        jsonrpc: '2.0',
        id: 1,
        result: { structuredContent: { jobId: 'job_42' } },
      }), { status: 200 });
    };

    const structured = await callPoolMcp({
      mcpUrl: 'http://127.0.0.1:4771/mcp',
      tool: 'axon_dispatch',
      args: { prompt: 'hi' },
      auth: 'secret-token',
    });
    assert.deepEqual(structured, { jobId: 'job_42' });
    assert.equal(lastReq.init.method, 'POST');
    assert.equal(lastReq.init.headers.authorization, 'Bearer secret-token');
    assert.deepEqual(lastReq.body, {
      jsonrpc: '2.0',
      id: 1,
      method: 'tools/call',
      params: { name: 'axon_dispatch', arguments: { prompt: 'hi' } },
    });

    globalThis.fetch = async () => new Response(JSON.stringify({
      jsonrpc: '2.0',
      id: 1,
      result: { content: [{ type: 'text', text: '{"ok":true}' }] },
    }), { status: 200 });
    assert.deepEqual(await callPoolMcp({ tool: 't1' }), { ok: true });

    globalThis.fetch = async () => new Response(JSON.stringify({
      jsonrpc: '2.0',
      id: 1,
      result: { content: [{ type: 'text', text: 'plain output' }] },
    }), { status: 200 });
    assert.deepEqual(await callPoolMcp({ tool: 't2' }), { text: 'plain output' });

    globalThis.fetch = async () => new Response('boom', { status: 502, statusText: 'Bad Gateway' });
    await assert.rejects(() => callPoolMcp({ tool: 't3' }), /MCP HTTP 502/);

    globalThis.fetch = async () => new Response(JSON.stringify({
      jsonrpc: '2.0',
      id: 1,
      error: { code: -32000, message: 'bad params' },
    }), { status: 200 });
    await assert.rejects(() => callPoolMcp({ tool: 't4' }), /MCP JSON-RPC error/);

    globalThis.fetch = async () => new Response(JSON.stringify({
      jsonrpc: '2.0',
      id: 1,
      result: { isError: true, content: [{ type: 'text', text: 'slot unavailable' }] },
    }), { status: 200 });
    await assert.rejects(() => callPoolMcp({ tool: 't5' }), /slot unavailable/);
  } finally {
    globalThis.fetch = originalFetch;
  }
});

test('runBlindSuite awaits async trialRunner and allows concurrent tasks to overlap', async () => {
  const outDir = mkdtempSync(join(tmpdir(), 'blind-async-overlap-'));
  try {
    let activeTrials = 0;
    let peakActiveTrials = 0;
    let jobSeq = 0;

    const mcpCaller = async ({ tool, args }) => {
      if (tool === 'axon_dispatch') {
        return { jobId: `job_overlap_${++jobSeq}` };
      }
      if (tool === 'axon_wait') {
        return {
          ready: [{
            jobId: args.jobIds[0],
            status: 'completed',
            fullText: '{"edits":{"crates/demo/src/lib.rs":{"before":"0","after":"1"}}}',
            slotId: 'slot-async',
            model: 'async-model',
          }],
        };
      }
      throw new Error(`unexpected tool: ${tool}`);
    };

    const taskRunners = new Map();
    const asyncTrialRunner = async (args, opts) => {
      const [cmd, taskDir] = args;
      if (!taskRunners.has(taskDir)) {
        taskRunners.set(taskDir, createFakeTrialRunner().runner);
      }
      if (cmd === 'prepare' || cmd === 'verify') {
        activeTrials++;
        peakActiveTrials = Math.max(peakActiveTrials, activeTrials);
        await new Promise(r => setTimeout(r, 40));
        activeTrials--;
      }
      return taskRunners.get(taskDir)(args, opts);
    };

    const summary = await runBlindSuite({
      tasks: ['permit', 'budget'],
      outDir,
      concurrency: 2,
      mcpCaller,
      trialRunner: asyncTrialRunner,
    });

    assert.equal(summary.ok, true);
    assert.equal(summary.acceptedCount, 2);
    assert.ok(peakActiveTrials >= 2, `expected concurrent async trialRunner overlap >= 2, got ${peakActiveTrials}`);
  } finally {
    rmSync(outDir, { recursive: true, force: true });
  }
});

test('runBlindTask excludes failed slot on retry without mutating caller excludeSlots', async () => {
  const workDir = mkdtempSync(join(tmpdir(), 'blind-task-exclude-slot-'));
  try {
    const callerExcludeSlots = ['slot-preexcluded'];
    const seenExcludeSlots = [];
    let dispatchCalls = 0;

    const mcpCaller = async ({ tool, args }) => {
      if (tool === 'axon_dispatch') {
        dispatchCalls++;
        seenExcludeSlots.push(args.excludeSlots ? [...args.excludeSlots] : []);
        return { jobId: `job_excl_${dispatchCalls}` };
      }
      if (tool === 'axon_wait') {
        return {
          ready: [{
            jobId: `job_excl_${dispatchCalls}`,
            status: 'completed',
            fullText: '{"edits":{"crates/demo/src/lib.rs":{"before":"0","after":"1"}}}',
            slotId: dispatchCalls === 1 ? 'slot-alpha' : 'slot-beta',
            model: dispatchCalls === 1 ? 'm-alpha' : 'm-beta',
          }],
        };
      }
      throw new Error(`unexpected tool: ${tool}`);
    };

    const { runner } = createFakeTrialRunner({
      onVerify: ({ attempt }) => {
        if (attempt === 1) {
          return { status: 1, resultJson: { status: 'public-failed', hiddenRun: null } };
        }
        return { status: 0, resultJson: { status: 'accepted', hiddenRun: { testsPassed: 2 } } };
      },
    });

    const res = await runBlindTask({
      taskId: 'budget',
      taskDir: join(workDir, 'budget'),
      excludeSlots: callerExcludeSlots,
      mcpCaller,
      trialRunner: runner,
    });

    assert.equal(res.accepted, true);
    assert.equal(dispatchCalls, 2);
    assert.deepEqual(seenExcludeSlots, [
      ['slot-preexcluded'],
      ['slot-preexcluded', 'slot-alpha'],
    ]);
    assert.deepEqual(callerExcludeSlots, ['slot-preexcluded']);
  } finally {
    rmSync(workDir, { recursive: true, force: true });
  }
});
