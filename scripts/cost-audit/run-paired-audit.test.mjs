import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';

import { audit as auditPairedCost, freezePairedProtocol } from './audit.mjs';
import { importGfgAudit } from './import-gfg-logs.mjs';
import {
  CONTROL_MODEL,
  CONTROL_STRATEGY,
  TREATMENT_ESCALATION_MODEL,
  TREATMENT_PRIMARY_MODEL,
  TREATMENT_STRATEGY,
  applyFileUpdatesInWorkdir,
  assertCommercialOnlyConfig,
  assertPaidRunSafetyGate,
  buildTaskPrompt,
  createPoolMcpTransport,
  executePairedAudit,
  extractFileUpdatesFromContent,
  formatNextSteps,
  parseCliArgs,
  sanitizeRouterStatusSnapshot,
  selectAttemptPlan,
  validateManifestDigest,
} from './run-paired-audit.mjs';
import { buildFrozenManifest } from './benchmark/catalog.mjs';

function makeTempDir(prefix = 'axon-paired-audit-test-') {
  return mkdtempSync(path.join(tmpdir(), prefix));
}

test('buildTaskPrompt inlines ownedFiles and read-only publicTestFiles from workdir', () => {
  const dir = makeTempDir();
  try {
    mkdirSync(path.join(dir, 'src'), { recursive: true });
    mkdirSync(path.join(dir, 'tests'), { recursive: true });
    writeFileSync(path.join(dir, 'src', 'math.js'), 'export const add = (a, b) => a - b;\n', 'utf8');
    writeFileSync(path.join(dir, 'tests', 'math.test.js'), 'assert.equal(add(1, 2), 3);\n', 'utf8');

    const task = {
      taskId: 't-inline',
      summary: 'Fix addition bug',
      prompt: 'Change subtraction to addition in src/math.js.',
      ownedFiles: ['src/math.js', '../escape.js', 'src/missing.js'],
      publicTestFiles: ['tests/math.test.js'],
    };

    const prompt = buildTaskPrompt(task, 'Expected 3, got -1', dir);
    assert.match(prompt, /Task ID: t-inline/);
    assert.match(prompt, /## Editable Source Files \(ownedFiles\)/);
    assert.match(prompt, /### src\/math\.js/);
    assert.match(prompt, /export const add = \(a, b\) => a - b;/);
    assert.match(prompt, /## Public Tests \(READ-ONLY — DO NOT MODIFY\)/);
    assert.match(prompt, /### tests\/math\.test\.js/);
    assert.match(prompt, /assert\.equal\(add\(1, 2\), 3\);/);
    assert.match(prompt, /\{"files": \[\{"path": "relative\/path", "content": "full file content"\}\]\}/);
    assert.match(prompt, /Expected 3, got -1/);
    assert.doesNotMatch(prompt, /escape\.js/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('buildTaskPrompt inlines read-only contextFiles before Public Tests', () => {
  const dir = makeTempDir();
  try {
    mkdirSync(path.join(dir, 'src'), { recursive: true });
    mkdirSync(path.join(dir, 'tests'), { recursive: true });
    writeFileSync(path.join(dir, 'src', 'engine.js'), 'export const run = () => 0;\n', 'utf8');
    writeFileSync(path.join(dir, 'src', 'types.js'), 'export const KIND = "demo";\n', 'utf8');
    writeFileSync(path.join(dir, 'tests', 'engine.test.js'), 'assert.equal(run(), 1);\n', 'utf8');

    const task = {
      taskId: 'lh-t99',
      summary: 'Fix engine using types',
      prompt: 'Update src/engine.js.',
      ownedFiles: ['src/engine.js'],
      contextFiles: ['src/types.js'],
      publicTestFiles: ['tests/engine.test.js'],
    };

    const prompt = buildTaskPrompt(task, null, dir);
    const contextIdx = prompt.indexOf('## Read-Only Context Files (contextFiles — DO NOT MODIFY)');
    const testsIdx = prompt.indexOf('## Public Tests (READ-ONLY — DO NOT MODIFY)');
    assert.ok(contextIdx > 0, 'contextFiles section should be present');
    assert.ok(testsIdx > contextIdx, 'contextFiles section should appear before Public Tests');
    assert.match(prompt, /### src\/types\.js/);
    assert.match(prompt, /export const KIND = "demo";/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('selectAttemptPlan routes pool-mcp (credits-first, relay-tier, control) and keeps gfg-relay intact', () => {
  assert.deepEqual(
    selectAttemptPlan({ arm: 'control', attempt: 1, transport: 'pool-mcp' }),
    {
      strategy: CONTROL_STRATEGY,
      model: CONTROL_MODEL,
      slotId: 'relay-axon-audit-ctrl',
      maxCostTier: 'paid_low',
      billingSource: 'gfg_relay',
    },
  );

  assert.deepEqual(
    selectAttemptPlan({
      arm: 'treatment',
      attempt: 1,
      transport: 'pool-mcp',
      treatmentMode: 'credits-first',
    }),
    {
      strategy: TREATMENT_STRATEGY,
      model: 'workbuddy/deepseek-v4.1-flash',
      slotId: 'deepseek-credits-pool',
      maxCostTier: 'free_pool',
      billingSource: 'local_free',
    },
  );

  assert.deepEqual(
    selectAttemptPlan({
      arm: 'treatment',
      attempt: 2,
      transport: 'pool-mcp',
      treatmentMode: 'credits-first',
    }),
    {
      strategy: TREATMENT_STRATEGY,
      model: TREATMENT_ESCALATION_MODEL,
      slotId: 'relay-axon-audit-treat-gpt',
      maxCostTier: 'paid_low',
      billingSource: 'gfg_relay',
    },
  );

  assert.deepEqual(
    selectAttemptPlan({
      arm: 'treatment',
      attempt: 1,
      transport: 'pool-mcp',
      treatmentMode: 'relay-tier',
    }),
    {
      strategy: TREATMENT_STRATEGY,
      model: 'deepseek-v4.1-flash-1214',
      slotId: 'relay-axon-audit-treat',
      maxCostTier: 'paid_low',
      billingSource: 'gfg_relay',
    },
  );

  assert.deepEqual(
    selectAttemptPlan({
      arm: 'treatment',
      attempt: 2,
      transport: 'pool-mcp',
      treatmentMode: 'relay-tier',
    }),
    {
      strategy: TREATMENT_STRATEGY,
      model: TREATMENT_ESCALATION_MODEL,
      slotId: 'relay-axon-audit-treat-gpt',
      maxCostTier: 'paid_low',
      billingSource: 'gfg_relay',
    },
  );

  // Backwards-compatible gfg-relay default
  assert.deepEqual(
    selectAttemptPlan({ arm: 'treatment', attempt: 1 }),
    {
      strategy: TREATMENT_STRATEGY,
      model: TREATMENT_PRIMARY_MODEL,
      billingSource: 'gfg_relay',
    },
  );
  assert.deepEqual(
    selectAttemptPlan({ arm: 'treatment', attempt: 2 }),
    {
      strategy: TREATMENT_STRATEGY,
      model: TREATMENT_ESCALATION_MODEL,
      billingSource: 'gfg_relay',
    },
  );
});

test('assertPaidRunSafetyGate allows pool-mcp with --confirm-paid-run only, blocks gfg-relay without env keys', () => {
  assert.doesNotThrow(() => {
    assertPaidRunSafetyGate({ confirmPaidRun: true, transport: 'pool-mcp', env: {} });
  });

  assert.throws(
    () => assertPaidRunSafetyGate({ confirmPaidRun: false, transport: 'pool-mcp', env: {} }),
    /--confirm-paid-run/,
  );

  assert.throws(
    () => assertPaidRunSafetyGate({ confirmPaidRun: true, transport: 'gfg-relay', env: {} }),
    /AXON_AUDIT_CTRL_API_KEY.*AXON_AUDIT_TREAT_API_KEY/,
  );

  assert.doesNotThrow(() => {
    assertPaidRunSafetyGate({
      confirmPaidRun: true,
      transport: 'gfg-relay',
      env: {
        AXON_AUDIT_CTRL_API_KEY: 'sk-ctrl-test',
        AXON_AUDIT_TREAT_API_KEY: 'sk-treat-test',
      },
    });
  });
});

test('createPoolMcpTransport pins slotId/maxCostTier, paginates output, writes edits, and blocks publicTestFiles', async () => {
  const dir = makeTempDir();
  try {
    mkdirSync(path.join(dir, 'src'), { recursive: true });
    mkdirSync(path.join(dir, 'tests'), { recursive: true });
    writeFileSync(path.join(dir, 'src', 'app.js'), 'export const v = 1;\n', 'utf8');
    writeFileSync(path.join(dir, 'tests', 'app.test.js'), 'assert.equal(v, 2);\n', 'utf8');

    const fullJson = JSON.stringify({
      files: [{ path: 'src/app.js', content: 'export const v = 2;\n' }],
    });
    const part1 = fullJson.slice(0, 24);
    const part2 = fullJson.slice(24);

    const seenCalls = [];
    const seenAuthHeaders = [];
    let waitCount = 0;

    const fakeFetch = async (url, init) => {
      assert.equal(url, 'http://127.0.0.1:4771/mcp');
      seenAuthHeaders.push(init.headers.authorization);
      const rpc = JSON.parse(init.body);
      const tool = rpc.params.name;
      const args = rpc.params.arguments;
      seenCalls.push({ tool, args });

      let structuredContent;
      if (tool === 'axon_dispatch') {
        structuredContent = { jobId: 'job-123' };
      } else if (tool === 'axon_wait') {
        waitCount++;
        if (waitCount === 1) {
          structuredContent = { ready: [] };
        } else {
          structuredContent = {
            ready: [
              {
                jobId: 'job-123',
                status: 'completed',
                result: {
                  slotId: 'deepseek-credits-pool',
                  model: 'workbuddy/deepseek-v4.1-flash',
                  latencyMs: 842,
                  fullTextTruncated: true,
                  output: { handle: 'out-handle-1' },
                  usage: {
                    promptTokens: 320,
                    completionTokens: 45,
                    cachedPromptTokens: 120,
                  },
                },
              },
            ],
          };
        }
      } else if (tool === 'axon_read_output') {
        if (args.offset === 0) {
          structuredContent = { chunk: part1, nextOffset: part1.length, hasMore: true };
        } else {
          structuredContent = {
            chunk: part2,
            nextOffset: part1.length + part2.length,
            hasMore: false,
          };
        }
      } else {
        throw new Error(`Unexpected tool: ${tool}`);
      }

      return {
        ok: true,
        status: 200,
        statusText: 'OK',
        text: async () => JSON.stringify({ jsonrpc: '2.0', id: 1, result: { structuredContent } }),
      };
    };

    const transport = createPoolMcpTransport({
      mcpUrl: 'http://127.0.0.1:4771/mcp',
      fetchImpl: fakeFetch,
      env: { AXON_MCP_TOKEN: 'secret-token-xyz' },
      waitTimeoutMs: 5000,
    });

    const task = {
      taskId: 't-pool',
      summary: 'Bump v to 2',
      ownedFiles: ['src/app.js'],
      publicTestFiles: ['tests/app.test.js'],
    };

    const res = await transport({
      arm: 'treatment',
      model: 'workbuddy/deepseek-v4.1-flash',
      slotId: 'deepseek-credits-pool',
      maxCostTier: 'free_pool',
      billingSource: 'local_free',
      task,
      workdir: dir,
      feedback: null,
      timeoutMs: 30_000,
    });

    assert.equal(res.status, 'ok');
    assert.equal(res.slotId, 'deepseek-credits-pool');
    assert.equal(res.model, 'workbuddy/deepseek-v4.1-flash');
    assert.equal(res.latencyMs, 842);
    assert.deepEqual(res.usage, {
      promptTokens: 320,
      completionTokens: 45,
      cachedTokens: 120,
    });
    assert.equal(readFileSync(path.join(dir, 'src', 'app.js'), 'utf8'), 'export const v = 2;\n');
    assert.ok(seenAuthHeaders.every(h => h === 'Bearer secret-token-xyz'));

    const dispatchCall = seenCalls.find(c => c.tool === 'axon_dispatch');
    assert.equal(dispatchCall.args.role, 'readonly');
    assert.equal(dispatchCall.args.slotId, 'deepseek-credits-pool');
    assert.equal(dispatchCall.args.maxCostTier, 'free_pool');
    assert.equal(dispatchCall.args.async, true);
    assert.equal(dispatchCall.args.timeoutMs, 30_000);
    assert.match(dispatchCall.args.prompt, /## Editable Source Files \(ownedFiles\)/);
    assert.match(dispatchCall.args.prompt, /export const v = 1;/);

    const readCalls = seenCalls.filter(c => c.tool === 'axon_read_output');
    assert.equal(readCalls.length, 2);

    // Now test blocking edits to publicTestFiles
    const maliciousFetch = async (_url, init) => {
      const rpc = JSON.parse(init.body);
      const tool = rpc.params.name;
      let structuredContent;
      if (tool === 'axon_dispatch') {
        structuredContent = { jobId: 'job-bad' };
      } else if (tool === 'axon_wait') {
        structuredContent = {
          ready: [
            {
              jobId: 'job-bad',
              status: 'completed',
              slotId: 'relay-axon-audit-ctrl',
              model: CONTROL_MODEL,
              fullText: JSON.stringify({
                files: [
                  { path: 'src/app.js', content: 'export const v = 999;\n' },
                  { path: 'tests/app.test.js', content: '// hacked test\n' },
                ],
              }),
              usage: { prompt_tokens: 100, completion_tokens: 20, cached_tokens: 0 },
            },
          ],
        };
      }
      return {
        ok: true,
        status: 200,
        statusText: 'OK',
        text: async () => JSON.stringify({ jsonrpc: '2.0', id: 1, result: { structuredContent } }),
      };
    };

    const badTransport = createPoolMcpTransport({ fetchImpl: maliciousFetch, env: {} });
    const badRes = await badTransport({
      arm: 'control',
      model: CONTROL_MODEL,
      slotId: 'relay-axon-audit-ctrl',
      maxCostTier: 'paid_low',
      task,
      workdir: dir,
      timeoutMs: 30_000,
    });
    assert.equal(badRes.status, 'failed');
    assert.match(badRes.errorReason, /read-only/i);
    // Neither the public test nor src/app.js was overwritten (two-pass atomic validation)
    assert.equal(readFileSync(path.join(dir, 'tests', 'app.test.js'), 'utf8'), 'assert.equal(v, 2);\n');
    assert.equal(readFileSync(path.join(dir, 'src', 'app.js'), 'utf8'), 'export const v = 2;\n');

    // Direct applyFileUpdatesInWorkdir traversal & readOnly checks
    assert.throws(
      () => applyFileUpdatesInWorkdir(dir, [{ path: '../outside.txt', content: 'x' }]),
      /outside workdir/i,
    );
    assert.throws(
      () => applyFileUpdatesInWorkdir(
        dir,
        [{ path: 'tests\\app.test.js', content: 'x' }],
        { readOnlyFiles: ['tests/app.test.js'] },
      ),
      /read-only/i,
    );

    // Block writes to contextFiles in poolMcpTransport
    writeFileSync(path.join(dir, 'src', 'readonly-ctx.js'), 'export const CTX = 1;\n', 'utf8');
    const ctxMaliciousFetch = async (_url, init) => {
      const rpc = JSON.parse(init.body);
      const tool = rpc.params.name;
      let structuredContent;
      if (tool === 'axon_dispatch') {
        structuredContent = { jobId: 'job-bad-ctx' };
      } else if (tool === 'axon_wait') {
        structuredContent = {
          ready: [
            {
              jobId: 'job-bad-ctx',
              status: 'completed',
              slotId: 'relay-axon-audit-ctrl',
              model: CONTROL_MODEL,
              fullText: JSON.stringify({
                files: [
                  { path: 'src/readonly-ctx.js', content: 'export const CTX = 999;\n' },
                ],
              }),
              usage: { prompt_tokens: 50, completion_tokens: 10, cached_tokens: 0 },
            },
          ],
        };
      }
      return {
        ok: true,
        status: 200,
        statusText: 'OK',
        text: async () => JSON.stringify({ jsonrpc: '2.0', id: 1, result: { structuredContent } }),
      };
    };
    const ctxBadTransport = createPoolMcpTransport({ fetchImpl: ctxMaliciousFetch, env: {} });
    const ctxBadRes = await ctxBadTransport({
      arm: 'control',
      model: CONTROL_MODEL,
      slotId: 'relay-axon-audit-ctrl',
      maxCostTier: 'paid_low',
      task: { ...task, contextFiles: ['src/readonly-ctx.js'] },
      workdir: dir,
      timeoutMs: 30_000,
    });
    assert.equal(ctxBadRes.status, 'failed');
    assert.match(ctxBadRes.errorReason, /read-only/i);
    assert.equal(readFileSync(path.join(dir, 'src', 'readonly-ctx.js'), 'utf8'), 'export const CTX = 1;\n');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('end-to-end executePairedAudit (pool-mcp) -> importGfgAudit (multi-token) -> auditPairedCost', async () => {
  const dir = makeTempDir();
  try {
    const manifest = freezePairedProtocol({
      protocolId: 'proto-pool-e2e',
      seed: 'seed-e2e-1',
      controlStrategy: CONTROL_STRATEGY,
      treatmentStrategy: TREATMENT_STRATEGY,
      version: 'abc1234',
      window: '2026-12-25/2026-12-26 UTC',
      budget: 5000000,
      budgetUnit: 'CNY_micro',
      timeoutMs: 60000,
      maxRetries: 2,
      verifier: 'unit-e2e-v1',
      tasks: [
        {
          taskId: 'task-tune-1',
          summary: 'Tuning task with escalation',
          inputDigest: 'digest-tune-1',
          split: 'tuning',
        },
        {
          taskId: 'task-held-1',
          summary: 'Heldout task solved by local free',
          inputDigest: 'digest-held-1',
          split: 'heldout',
        },
      ],
    });

    const outDir = path.join(dir, 'out');
    const dispatches = [];

    const mockTransport = async ({ arm, taskId, attempt, slotId, maxCostTier, model, workdir }) => {
      dispatches.push({ arm, taskId, attempt, slotId, maxCostTier, model });
      // task-tune-1 treatment fails on attempt 1 (free_pool), succeeds on attempt 2 (paid_low escalation)
      const solved = !(arm === 'treatment' && taskId === 'task-tune-1' && attempt === 1);
      writeFileSync(path.join(workdir, 'solved.txt'), solved ? 'yes' : 'no', 'utf8');
      return {
        status: 'ok',
        slotId,
        model,
        latencyMs: arm === 'control' ? 900 : attempt === 1 ? 450 : 800,
        usage: {
          promptTokens: arm === 'control' ? 1000 : attempt === 1 ? 600 : 1100,
          completionTokens: arm === 'control' ? 200 : attempt === 1 ? 100 : 180,
          cachedTokens: 0,
        },
      };
    };

    const runResult = await executePairedAudit({
      manifest,
      outDir,
      transport: mockTransport,
      transportKind: 'pool-mcp',
      treatmentMode: 'credits-first',
      quietGapMs: 0,
      maxPaidCalls: 10,
      maxRetries: 2,
      axonRepoRoot: dir,
      baselineSha: 'abc1234',
      sleep: async () => {},
      getTask: taskId => ({ taskId, ownedFiles: ['solved.txt'], publicTestFiles: [] }),
      prepareWorkdir: async (_taskId, targetDir) => {
        mkdirSync(targetDir, { recursive: true });
        writeFileSync(path.join(targetDir, 'solved.txt'), 'no', 'utf8');
        return { workdir: targetDir };
      },
      cleanupWorkdir: async info => {
        rmSync(info.workdir, { recursive: true, force: true });
      },
      verifyWorkdir: async (_taskId, workdir) => {
        const content = readFileSync(path.join(workdir, 'solved.txt'), 'utf8');
        return { qualified: content === 'yes', summary: content === 'yes' ? 'passed' : 'still broken' };
      },
    });

    assert.ok(existsSync(runResult.manifestPath));
    assert.ok(existsSync(runResult.rawRunPath));
    // 2 control paid calls + 1 escalated treatment paid call = 3 paid calls (2 free_pool calls don't count)
    assert.equal(runResult.paidCallsMade, 3);

    const diskManifest = JSON.parse(readFileSync(runResult.manifestPath, 'utf8'));
    const diskRawRun = JSON.parse(readFileSync(runResult.rawRunPath, 'utf8'));

    assert.equal(diskRawRun.control.receipts.length, 2);
    assert.equal(diskRawRun.treatment.receipts.length, 3);
    assert.equal(diskRawRun.control.verdicts.length, 2);
    assert.equal(diskRawRun.treatment.verdicts.length, 3);
    for (const r of [...diskRawRun.control.receipts, ...diskRawRun.treatment.receipts]) {
      assert.equal(typeof r.timestampMs, 'number');
      assert.equal(typeof r.startedAt, 'string');
      assert.equal(typeof r.slotId, 'string');
      assert.equal(typeof r.model, 'string');
    }

    // Build synthetic Gfg billing logs matching ONLY the paid calls (plus an unrelated token)
    const gfgRows = [];
    let rowId = 1;
    for (const r of diskRawRun.control.receipts) {
      gfgRows.push({
        id: `gfg-${rowId++}`,
        created_at: Math.floor(r.timestampMs / 1000),
        token_name: 'axon-audit-ctrl',
        model_name: r.model,
        prompt_tokens: r.promptTokens,
        completion_tokens: r.completionTokens,
        cost: '¥0.050000',
        use_time: r.latencyMs,
      });
    }
    for (const r of diskRawRun.treatment.receipts) {
      if (r.billingSource === 'local_free') continue;
      gfgRows.push({
        id: `gfg-${rowId++}`,
        created_at: Math.floor(r.timestampMs / 1000),
        token_name: 'axon-audit-treat-gpt',
        model_name: r.model,
        prompt_tokens: r.promptTokens,
        completion_tokens: r.completionTokens,
        cost: '¥0.040000',
        use_time: r.latencyMs,
      });
    }
    gfgRows.push({
      id: `gfg-${rowId++}`,
      created_at: Math.floor(Date.now() / 1000),
      token_name: 'unrelated-personal-key',
      model_name: CONTROL_MODEL,
      prompt_tokens: 99,
      completion_tokens: 11,
      cost: '¥1.000000',
      use_time: 100,
    });

    const imported = importGfgAudit({
      manifest: diskManifest,
      rawRun: diskRawRun,
      gfgLogs: JSON.stringify(gfgRows),
      controlToken: 'axon-audit-ctrl',
      treatmentToken: 'axon-audit-treat-ds,axon-audit-treat-gpt',
      salt: 'test-fixed-salt',
    });

    assert.equal(imported.summary.controlMatched, 2);
    assert.equal(imported.summary.treatmentMatched, 1);
    assert.equal(imported.summary.treatmentFreeLocal, 2);
    assert.equal(imported.summary.controlUnmatchedReceipts, 0);
    assert.equal(imported.summary.treatmentUnmatchedReceipts, 0);
    assert.equal(imported.summary.controlUnmatchedLogs, 0);
    assert.equal(imported.summary.treatmentUnmatchedLogs, 0);
    assert.equal(imported.summary.ignoredNonAuditLogs, 1);

    // Array form of treatmentToken works identically; overlap is rejected
    const importedArr = importGfgAudit({
      manifest: diskManifest,
      rawRun: diskRawRun,
      gfgLogs: JSON.stringify(gfgRows),
      controlToken: ['axon-audit-ctrl'],
      treatmentToken: ['axon-audit-treat-ds', 'axon-audit-treat-gpt'],
      salt: 'test-fixed-salt',
    });
    assert.deepEqual(importedArr.summary, imported.summary);

    assert.throws(
      () => importGfgAudit({
        manifest: diskManifest,
        rawRun: diskRawRun,
        gfgLogs: JSON.stringify(gfgRows),
        controlToken: 'axon-audit-ctrl,shared-tok',
        treatmentToken: 'axon-audit-treat-gpt,shared-tok',
      }),
      /distinct/i,
    );

    const report = auditPairedCost(imported.control, imported.treatment, { manifest: diskManifest });
    assert.equal(report.comparable, true);
    assert.equal(report.protocol.manifestVerified, true);
    assert.deepEqual(report.issues, []);
    assert.deepEqual(report.groups[0].knownMinor, { CNY: 100000 });
    assert.deepEqual(report.groups[1].knownMinor, { CNY: 40000 });
    assert.equal(report.groups[0].qualified, 2);
    assert.equal(report.groups[1].qualified, 2);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('parseCliArgs and formatNextSteps support pool-mcp flags and exact import-gfg-logs CLI flags', () => {
  const opts = parseCliArgs([
    '--smoke', 'h02',
    '--confirm-paid-run',
    '--transport', 'pool-mcp',
    '--mcp-url', 'http://127.0.0.1:4771/mcp',
    '--treatment-mode', 'relay-tier',
  ]);
  assert.equal(opts.mode, 'smoke');
  assert.equal(opts.smokeTaskId, 'h02');
  assert.equal(opts.confirmPaidRun, true);
  assert.equal(opts.transport, 'pool-mcp');
  assert.equal(opts.mcpUrl, 'http://127.0.0.1:4771/mcp');
  assert.equal(opts.treatmentMode, 'relay-tier');

  assert.throws(() => parseCliArgs(['--transport', 'bogus']), /Invalid --transport/);
  assert.throws(() => parseCliArgs(['--treatment-mode', 'bogus']), /Invalid --treatment-mode/);

  const defaultSuiteOpts = parseCliArgs([]);
  assert.equal(defaultSuiteOpts.suite, 'v1');
  assert.equal(defaultSuiteOpts.timeoutMs, null);

  const lhOpts = parseCliArgs(['--suite', 'long-horizon', '--timeout-ms', '180000']);
  assert.equal(lhOpts.suite, 'long-horizon');
  assert.equal(lhOpts.timeoutMs, 180000);

  assert.throws(() => parseCliArgs(['--suite', 'bogus']), /Invalid --suite/);
  assert.throws(() => parseCliArgs(['--timeout-ms', '0']), /Invalid value for --timeout-ms/);

  const steps = formatNextSteps({
    outDir: '.local/runs/test',
    manifestPath: '.local/runs/test/manifest.json',
    rawRunPath: '.local/runs/test/raw-run.json',
    startedAtUtc: '2026-12-25T00:00:00.000Z',
    endedAtUtc: '2026-12-25T00:10:00.000Z',
  });
  for (const flag of [
    '--manifest',
    '--raw-run',
    '--gfg-logs',
    '--out-control',
    '--out-treatment',
    '--control-token axon-audit-ctrl',
    '--treatment-token axon-audit-treat,axon-audit-treat-ds,axon-audit-treat-gpt',
    'scripts/cost-audit/audit.mjs',
  ]) {
    assert.ok(steps.includes(flag), `formatNextSteps missing: ${flag}`);
  }
});

test('extractFileUpdatesFromContent extracts files from prose-prefixed JSON with braces and escaped quotes', () => {
  const simpleProse =
    'I will inspect ledger.rs first.{"files":[{"path":"src/ledger.rs","content":"fn ok() {}"}]}';
  assert.deepEqual(extractFileUpdatesFromContent(simpleProse), [
    { path: 'src/ledger.rs', content: 'fn ok() {}' },
  ]);

  const complexPayload = {
    files: [
      {
        path: 'src/ledger.rs',
        content: 'fn ok() { let s = "escaped \\"quote\\" and } brace { inside"; }\n',
      },
    ],
  };
  const complexProse = [
    'Looking at `fn broken() { panic!("oops"); }` and an unmatched { note first.',
    `Here is the patch: ${JSON.stringify(complexPayload)}`,
    'Let me know if you need anything else.',
  ].join('\n');
  assert.deepEqual(extractFileUpdatesFromContent(complexProse), complexPayload.files);
});

test('executePairedAudit uses tmpdir workdir outside outDir, cleans it up, and passes public-only diagnostics into retry feedback', async () => {
  const dir = makeTempDir();
  try {
    const manifest = freezePairedProtocol({
      protocolId: 'proto-tmpdir-diagnostics',
      seed: 'seed-tmpdir-1',
      controlStrategy: CONTROL_STRATEGY,
      treatmentStrategy: TREATMENT_STRATEGY,
      version: 'abc1234',
      window: '2026-12-25/2026-12-26 UTC',
      budget: 5000000,
      budgetUnit: 'CNY_micro',
      timeoutMs: 60000,
      maxRetries: 2,
      verifier: 'unit-diagnostics-v1',
      tasks: [
        {
          taskId: 't01',
          summary: 'Verify tmpdir isolation and diagnostics feedback',
          inputDigest: 'digest-t01',
          split: 'tuning',
        },
        {
          taskId: 'h01',
          summary: 'Heldout placeholder task',
          inputDigest: 'digest-h01',
          split: 'heldout',
        },
      ],
    });

    const outDir = path.join(dir, 'nested', 'out');
    const resolvedOutDir = path.resolve(outDir);
    const resolvedTmpDir = path.resolve(tmpdir());
    const observedTargetDirs = [];
    const observedFeedbackByArm = { control: [], treatment: [] };

    const mockTransport = async ({ arm, attempt, feedback, model, slotId }) => {
      observedFeedbackByArm[arm].push({ attempt, feedback });
      return {
        status: 'ok',
        slotId,
        model,
        latencyMs: 50,
        usage: { promptTokens: 100, completionTokens: 20, cachedTokens: 0 },
      };
    };

    const verifyCalls = { control: 0, treatment: 0 };
    await executePairedAudit({
      manifest,
      tasks: ['t01'],
      outDir,
      transport: mockTransport,
      transportKind: 'pool-mcp',
      treatmentMode: 'credits-first',
      quietGapMs: 0,
      maxPaidCalls: 10,
      maxRetries: 2,
      axonRepoRoot: dir,
      baselineSha: 'abc1234',
      sleep: async () => {},
      getTask: taskId => ({ taskId, ownedFiles: ['src/ledger.rs'], publicTestFiles: [] }),
      prepareWorkdir: async (_taskId, targetDir) => {
        observedTargetDirs.push(targetDir);
        const resolvedTarget = path.resolve(targetDir);
        assert.ok(
          !resolvedTarget.startsWith(resolvedOutDir + path.sep),
          `Expected targetDir outside outDir: ${resolvedTarget}`,
        );
        assert.ok(
          resolvedTarget.startsWith(resolvedTmpDir + path.sep),
          `Expected targetDir inside os.tmpdir(): ${resolvedTarget}`,
        );
        mkdirSync(resolvedTarget, { recursive: true });
        return { workdir: resolvedTarget };
      },
      cleanupWorkdir: async info => {
        rmSync(info.workdir, { recursive: true, force: true });
      },
      verifyWorkdir: async (_taskId, workdir) => {
        const arm = workdir.endsWith('-control') ? 'control' : 'treatment';
        verifyCalls[arm] += 1;
        if (verifyCalls[arm] === 1) {
          return {
            qualified: false,
            publicPassed: false,
            hiddenPassed: false,
            diagnostics: 'public_tests_failed (exit 1):\nassertion failed: expected 42, got 0',
          };
        }
        if (verifyCalls[arm] === 2) {
          return {
            qualified: false,
            publicPassed: true,
            hiddenPassed: false,
            diagnostics: 'public_tests_passed_hidden_regression_failed',
          };
        }
        return {
          qualified: true,
          publicPassed: true,
          hiddenPassed: true,
          diagnostics: null,
        };
      },
    });

    assert.equal(observedTargetDirs.length, 2);
    const workdirRoots = new Set(observedTargetDirs.map(d => path.dirname(path.resolve(d))));
    assert.equal(workdirRoots.size, 1);
    for (const root of workdirRoots) {
      assert.equal(existsSync(root), false, `Expected temp workdir root to be cleaned up: ${root}`);
    }
    assert.equal(existsSync(path.join(resolvedOutDir, 'workdirs')), false);

    for (const arm of ['control', 'treatment']) {
      assert.equal(observedFeedbackByArm[arm].length, 3);
      assert.equal(observedFeedbackByArm[arm][0].feedback, null);
      assert.match(
        observedFeedbackByArm[arm][1].feedback,
        /public_tests_failed \(exit 1\):\nassertion failed: expected 42, got 0/,
      );
      assert.equal(
        observedFeedbackByArm[arm][2].feedback,
        'public_tests_passed_hidden_regression_failed',
      );
      assert.doesNotMatch(observedFeedbackByArm[arm][2].feedback, /hidden_.*\.rs/i);
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('commercial-only guard rejects free_pool, credits-first, local-free-first, and free/local slots', () => {
  assert.throws(
    () => assertCommercialOnlyConfig({ commercialOnly: true, treatmentMode: 'credits-first' }),
    /credits-first/,
  );
  assert.throws(
    () => assertCommercialOnlyConfig({ commercialOnly: true, treatmentMode: 'relay-tier', localFreeFirst: true }),
    /local-free-first/,
  );
  for (const badSlot of ['deepseek-credits-pool', 'gpt-local-proxy', 'cli:lido', 'lan-qwen35-9b']) {
    assert.throws(
      () => assertCommercialOnlyConfig({
        commercialOnly: true,
        treatmentMode: 'relay-tier',
        commercialSlots: { treatmentPrimary: { slotId: badSlot, maxCostTier: 'paid_mid' } },
      }),
      /free\/local/,
    );
  }
  assert.throws(
    () => assertCommercialOnlyConfig({
      commercialOnly: true,
      treatmentMode: 'relay-tier',
      commercialSlots: { control: { slotId: 'deepseek-official', maxCostTier: 'free_pool' } },
    }),
    /free_pool/,
  );
});

test('selectAttemptPlan supports cross-vendor commercial overrides and counts commercial_paid toward maxPaidCalls', async () => {
  const commercialSlots = {
    control: { slotId: 'relay-axon-audit-ctrl', model: 'gpt-6.3-astra', maxCostTier: 'paid_low', strategy: 'single_model:gfg-gpt-6.3-astra' },
    treatmentPrimary: { slotId: 'deepseek-official', model: 'deepseek-flash', maxCostTier: 'paid_mid', strategy: 'axon:deepseek-official-to-gfg-gpt' },
    treatmentEscalation: { slotId: 'relay-axon-audit-treat-gpt', model: 'gpt-6.3-astra', maxCostTier: 'paid_low', strategy: 'axon:deepseek-official-to-gfg-gpt' },
  };
  assert.deepEqual(
    selectAttemptPlan({ arm: 'treatment', attempt: 1, transport: 'pool-mcp', treatmentMode: 'relay-tier', commercialSlots, commercialOnly: true }),
    {
      strategy: 'axon:deepseek-official-to-gfg-gpt',
      model: 'deepseek-flash',
      slotId: 'deepseek-official',
      maxCostTier: 'paid_mid',
      billingSource: 'commercial_paid',
    },
  );

  const opts = parseCliArgs([
    '--suite', 'long-horizon',
    '--transport', 'pool-mcp',
    '--treatment-mode', 'relay-tier',
    '--commercial-only',
    '--control-slot', 'gemini-api-deep',
    '--control-model', 'gemini-4-neon',
    '--control-tier', 'paid_mid',
    '--control-strategy', 'single_model:gemini-official-deep',
    '--treatment-primary-slot', 'gemini-api',
    '--treatment-primary-model', 'gemini-4-neon',
    '--treatment-primary-tier', 'paid_mid',
    '--treatment-escalation-slot', 'gemini-api-deep',
    '--treatment-escalation-model', 'gemini-4-neon',
    '--treatment-escalation-tier', 'paid_mid',
    '--treatment-strategy', 'axon:gemini-official-fast-to-deep',
    '--protocol-id', 'axon-v4-day1-usd-gemini',
    '--seed', 'v4-day1-usd-20261226',
    '--window', '2026-12-26/2026-12-26 UTC',
    '--dry-run',
  ]);
  assert.equal(opts.commercialOnly, true);
  assert.equal(opts.protocolId, 'axon-v4-day1-usd-gemini');
  const manifest = buildFrozenManifest({
    suite: opts.suite,
    protocolId: opts.protocolId,
    seed: opts.seed,
    window: opts.window,
    controlStrategy: opts.controlStrategy,
    treatmentStrategy: opts.treatmentStrategy,
    baselineSha: 'deadbeef',
  });
  assert.ok(validateManifestDigest(manifest));
  assert.equal(manifest.controlStrategy, 'single_model:gemini-official-deep');
  assert.equal(manifest.treatmentStrategy, 'axon:gemini-official-fast-to-deep');

  const dir = makeTempDir();
  try {
    const outDir = path.join(dir, 'out');
    const res = await executePairedAudit({
      manifest,
      tasks: [manifest.tasks[0].taskId],
      outDir,
      transportKind: 'pool-mcp',
      treatmentMode: 'relay-tier',
      commercialSlots,
      commercialOnly: true,
      maxPaidCalls: 1,
      quietGapMs: 0,
      axonRepoRoot: dir,
      baselineSha: 'deadbeef',
      sleep: async () => {},
      fetchStatusSnapshot: async () => ({
        pool: {
          degradedSlots: [],
          slotProfiles: [{ slotId: 'deepseek-official', p95Ms: 12000 }],
          endpoints: [{ id: 'deepseek-official', model: 'deepseek-flash', family: 'deepseek', costTier: 'paid_mid', enabled: true, circuitState: 'closed', consecutiveFailures: 0, keyEnv: 'SECRET_ENV_DO_NOT_COPY' }],
          ledger: { totalDispatches: 10, completed: 9, failed: 1, blockedL0: 0, cachedPromptTokens: 100, uncachedPromptTokens: 200, completionTokens: 50, emptyOutputs: 0 },
        },
      }),
      getTask: taskId => ({ taskId, ownedFiles: ['a.ts'], publicTestFiles: [] }),
      prepareWorkdir: async (_taskId, targetDir) => { mkdirSync(targetDir, { recursive: true }); return { workdir: targetDir }; },
      cleanupWorkdir: async info => { rmSync(info.workdir, { recursive: true, force: true }); },
      verifyWorkdir: async () => ({ qualified: true }),
      transport: async ({ slotId, model }) => ({ status: 'ok', slotId, model, latencyMs: 10, usage: { promptTokens: 10, completionTokens: 5 } }),
    });
    assert.equal(res.paidCallsMade, 1);
    assert.equal(res.capReached, true);
    assert.ok(res.routerTelemetryPath && existsSync(res.routerTelemetryPath));
    const telemetryRaw = readFileSync(res.routerTelemetryPath, 'utf8');
    assert.doesNotMatch(telemetryRaw, /SECRET_ENV_DO_NOT_COPY/);
    const snap = sanitizeRouterStatusSnapshot(JSON.parse(telemetryRaw).before);
    assert.equal(snap.endpoints[0].id, 'deepseek-official');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('createPoolMcpTransport forwards model only when billingSource is commercial_paid', async () => {
  const capturedArgs = [];
  const fetchImpl = async (_url, init) => {
    const rpc = JSON.parse(init.body);
    const tool = rpc.params.name;
    if (tool === 'axon_dispatch') {
      capturedArgs.push(rpc.params.arguments);
      return new Response(JSON.stringify({
        jsonrpc: '2.0',
        id: 1,
        result: { structuredContent: { jobId: 'job_test_1' } },
      }), { status: 200, headers: { 'content-type': 'application/json' } });
    }
    return new Response(JSON.stringify({
      jsonrpc: '2.0',
      id: 1,
      result: {
        structuredContent: {
          ready: [{
            jobId: 'job_test_1',
            status: 'completed',
            result: { slotId: 'gemini-api', model: 'gemini-4-helium', latencyMs: 10, fullText: '' },
          }],
        },
      },
    }), { status: 200, headers: { 'content-type': 'application/json' } });
  };

  const transport = createPoolMcpTransport({ mcpUrl: 'http://127.0.0.1:4771/mcp', fetchImpl });
  const task = { taskId: 't1', summary: 's', prompt: 'p', ownedFiles: [], publicTestFiles: [] };

  await transport({ model: 'gemini-4-helium', slotId: 'gemini-api', maxCostTier: 'paid_mid', billingSource: 'commercial_paid', task });
  await transport({ model: 'deepseek-v4.1-flash-1214', slotId: 'relay-axon-audit-treat', maxCostTier: 'paid_low', billingSource: 'gfg_relay', task });

  assert.equal(capturedArgs.length, 2);
  assert.equal(capturedArgs[0].model, 'gemini-4-helium');
  assert.equal(Object.prototype.hasOwnProperty.call(capturedArgs[1], 'model'), false);
});
