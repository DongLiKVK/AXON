#!/usr/bin/env node
/**
 * Stage-3 LAN GPU non-thinking concurrency benchmark (pure Node.js ESM, zero deps).
 *
 * Reads the LAN gateway URL from `--base-url` or `AXON_LAN_GPU_BASE_URL` so no private
 * network IP is hardcoded in git-tracked files. All RFC1918 private IPs are sanitized
 * before writing JSON output.
 */

import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const DEFAULT_OUT = path.join(".local", "runs", "swarm-scale-stage3", "lan-gpu-scale-v2.json");

function parseArgs(argv) {
  const opts = {
    baseUrl: process.env.AXON_LAN_GPU_BASE_URL || "",
    caps: [24, 32, 50],
    maxTokens: 1024,
    reqTimeoutMs: 120_000,
    wake: true,
    wakeWaitS: 150,
    warmup: true,
    out: DEFAULT_OUT,
  };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === "--base-url" && argv[i + 1]) opts.baseUrl = argv[++i];
    else if (a === "--caps" && argv[i + 1]) {
      opts.caps = argv[++i]
        .split(",")
        .map((s) => Number.parseInt(s.trim(), 10))
        .filter((n) => Number.isFinite(n) && n > 0);
    } else if (a === "--max-tokens" && argv[i + 1]) {
      opts.maxTokens = Math.max(1024, Number.parseInt(argv[++i], 10) || 1024);
    } else if (a === "--req-timeout-s" && argv[i + 1]) {
      opts.reqTimeoutMs = Math.max(5_000, (Number.parseFloat(argv[++i]) || 120) * 1000);
    } else if (a === "--wake-wait-s" && argv[i + 1]) {
      opts.wakeWaitS = Math.max(0, Number.parseInt(argv[++i], 10) || 150);
    } else if (a === "--no-wake") opts.wake = false;
    else if (a === "--no-warmup") opts.warmup = false;
    else if (a === "--out" && argv[i + 1]) opts.out = argv[++i];
  }
  if (!opts.baseUrl) {
    throw new Error("Missing LAN gateway URL: pass --base-url <url> or set AXON_LAN_GPU_BASE_URL");
  }
  opts.baseUrl = opts.baseUrl.replace(/\/+$/, "");
  return opts;
}

function sanitizePrivateIps(value, baseHost) {
  if (typeof value === "string") {
    let out = value;
    if (baseHost) out = out.replaceAll(baseHost, "<lan-gateway>");
    out = out.replace(
      /\b(?:10\.\d{1,3}\.\d{1,3}\.\d{1,3}|192\.168\.\d{1,3}\.\d{1,3}|172\.(?:1[6-9]|2\d|3[01])\.\d{1,3}\.\d{1,3})\b/g,
      "<lan-node-ip>",
    );
    return out;
  }
  if (Array.isArray(value)) return value.map((v) => sanitizePrivateIps(v, baseHost));
  if (value && typeof value === "object") {
    const out = {};
    for (const [k, v] of Object.entries(value)) {
      out[k] = sanitizePrivateIps(v, baseHost);
    }
    return out;
  }
  return value;
}

async function httpJson(method, url, payload, timeoutMs) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      method,
      headers: payload === undefined ? {} : { "Content-Type": "application/json" },
      body: payload === undefined ? undefined : JSON.stringify(payload),
      signal: controller.signal,
    });
    const raw = await res.text();
    try {
      return { code: res.status, body: JSON.parse(raw) };
    } catch {
      return { code: res.status, body: raw };
    }
  } catch (err) {
    return { code: 0, body: String(err?.name === "AbortError" ? "timed out" : err) };
  } finally {
    clearTimeout(timer);
  }
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function probeAndWake(baseUrl, wake, wakeWaitS) {
  const initial = await httpJson("GET", `${baseUrl}/cluster/status`, undefined, 5_000);
  if (initial.code !== 200 || !initial.body || typeof initial.body !== "object") {
    return {
      reachable: false,
      code: initial.code,
      initialOnlineCount: 0,
      wakeCalled: false,
      status: initial.body,
    };
  }
  const initialOnline = Number(initial.body.online_count || 0);
  if (initialOnline >= 7 || !wake) {
    return {
      reachable: true,
      code: 200,
      initialOnlineCount: initialOnline,
      wakeCalled: false,
      status: initial.body,
    };
  }

  const wakeResp = await httpJson("POST", `${baseUrl}/cluster/wake`, {}, 10_000);
  let lastStatus = initial.body;
  let lastOnline = initialOnline;
  let stableSince = initialOnline >= 1 ? Date.now() : null;
  const deadline = Date.now() + wakeWaitS * 1000;
  while (Date.now() < deadline) {
    await sleep(5_000);
    const poll = await httpJson("GET", `${baseUrl}/cluster/status`, undefined, 5_000);
    if (poll.code !== 200 || !poll.body || typeof poll.body !== "object") continue;
    lastStatus = poll.body;
    const cur = Number(poll.body.online_count || 0);
    if (cur >= 7) break;
    if (cur >= 1) {
      if (cur !== lastOnline) {
        lastOnline = cur;
        stableSince = Date.now();
      } else if (stableSince !== null && Date.now() - stableSince >= 20_000) {
        break;
      }
    }
  }
  return {
    reachable: true,
    code: 200,
    initialOnlineCount: initialOnline,
    wakeCalled: true,
    wakeCode: wakeResp.code,
    wakeResponse: wakeResp.body,
    status: lastStatus,
  };
}

function isQwen3(model) {
  return /^qwen3/i.test(model);
}

function buildPayload(model, prompt, maxTokens, nonThinkMode) {
  const userContent = isQwen3(model) ? `${prompt}\n/no_think` : prompt;
  const payload = {
    model,
    messages: [{ role: "user", content: userContent }],
    temperature: 0,
    max_tokens: maxTokens,
  };
  if (isQwen3(model)) {
    if (nonThinkMode === "reasoning_effort_none") {
      payload.reasoning_effort = "none";
    } else if (nonThinkMode === "both") {
      payload.think = false;
      payload.chat_template_kwargs = { enable_thinking: false };
    } else if (nonThinkMode === "chat_template_kwargs") {
      payload.chat_template_kwargs = { enable_thinking: false };
    } else if (nonThinkMode === "think_false") {
      payload.think = false;
    }
  }
  return payload;
}

async function detectNonThinkMode(baseUrl, models, maxTokens, reqTimeoutMs) {
  const qwen3Model = models.find((m) => isQwen3(m));
  if (!qwen3Model) return { mode: "none", testedModel: null, httpCode: null };
  let firstHttpOk = null;
  for (const mode of [
    "reasoning_effort_none",
    "both",
    "chat_template_kwargs",
    "think_false",
    "prompt_only",
  ]) {
    const payload = buildPayload(qwen3Model, "Reply with OK.", Math.min(maxTokens, 64), mode);
    const res = await httpJson(
      "POST",
      `${baseUrl}/v1/chat/completions`,
      payload,
      Math.min(reqTimeoutMs, 60_000),
    );
    if (res.code === 200 && res.body && typeof res.body === "object") {
      const msg = res.body.choices?.[0]?.message || {};
      const content = String(msg.content || "").trim();
      const reasoning = String(msg.reasoning || msg.reasoning_content || "").trim();
      if (content && !reasoning) {
        return {
          mode,
          testedModel: qwen3Model,
          httpCode: res.code,
          reasoningLen: 0,
          contentLen: content.length,
        };
      }
      firstHttpOk ||= {
        mode,
        testedModel: qwen3Model,
        httpCode: res.code,
        reasoningLen: reasoning.length,
        contentLen: content.length,
      };
    } else if (res.code !== 400) {
      firstHttpOk ||= {
        mode,
        testedModel: qwen3Model,
        httpCode: res.code,
        note: String(res.body).slice(0, 160),
      };
    }
  }
  return firstHttpOk || { mode: "prompt_only", testedModel: qwen3Model, httpCode: 400 };
}

function extractJs(text) {
  const cleaned = String(text || "").replace(/<think>[\s\S]*?<\/think>/gi, "").trim();
  const match = cleaned.match(/```(?:js|javascript|mjs)?\s*\n([\s\S]*?)```/i);
  const candidate = match ? match[1].trim() : cleaned;
  return `${candidate}\n`;
}

function sweepLinePeak(intervals) {
  const events = [];
  for (const [s, e] of intervals) {
    events.push([s, 1]);
    events.push([Math.max(s, e), -1]);
  }
  events.sort((a, b) => (a[0] === b[0] ? a[1] - b[1] : a[0] - b[0]));
  let cur = 0;
  let peak = 0;
  for (const [, d] of events) {
    cur += d;
    if (cur > peak) peak = cur;
  }
  return peak;
}

function pct(vals, p) {
  if (!vals.length) return 0;
  const s = [...vals].sort((a, b) => a - b);
  const idx = Math.min(s.length - 1, Math.max(0, Math.round((s.length - 1) * p)));
  return s[idx];
}

function git(cwd, args) {
  execFileSync("git", args, { cwd, stdio: "pipe", encoding: "utf8" });
}

async function runPool(items, cap, fn) {
  const results = new Array(items.length);
  let next = 0;
  async function worker() {
    while (true) {
      const idx = next;
      next += 1;
      if (idx >= items.length) return;
      results[idx] = await fn(items[idx], idx);
    }
  }
  const n = Math.min(cap, items.length);
  await Promise.all(Array.from({ length: n }, () => worker()));
  return results;
}

async function warmupModels(baseUrl, models, nonThinkMode, timeoutMs) {
  const results = [];
  for (const model of models) {
    const t0 = Date.now();
    const res = await httpJson(
      "POST",
      `${baseUrl}/v1/chat/completions`,
      buildPayload(model, "Return ONLY: OK", 64, nonThinkMode),
      Math.min(timeoutMs, 60_000),
    );
    results.push({ model, httpCode: res.code, elapsedMs: Date.now() - t0 });
  }
  return results;
}

async function runWave(opts, models, nonThinkMode, cap) {
  const workers = Math.max(32, cap);
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), `axon-lan-s3-cap${cap}-`));
  const repo = path.join(tmp, "repo");
  const wtParent = path.join(tmp, "wts");
  fs.mkdirSync(path.join(repo, "src"), { recursive: true });
  fs.mkdirSync(path.join(repo, "test"), { recursive: true });
  fs.mkdirSync(wtParent, { recursive: true });

  try {
    git(repo, ["init", "-b", "main"]);
    git(repo, ["config", "user.name", "axon-bench"]);
    git(repo, ["config", "user.email", "bench@example.invalid"]);
    git(repo, ["config", "core.autocrlf", "false"]);
    for (let i = 0; i < workers; i += 1) {
      fs.writeFileSync(path.join(repo, "src", `m${i}.mjs`), `export function calc_${i}(x) { return 0; }\n`);
      fs.writeFileSync(
        path.join(repo, "test", `m${i}.test.mjs`),
        `import test from 'node:test';\nimport assert from 'node:assert/strict';\n` +
          `import { calc_${i} } from '../src/m${i}.mjs';\n` +
          `test('m${i}', () => { assert.equal(calc_${i}(10), ${10 + i}); assert.equal(calc_${i}(-3), ${-3 + i}); });\n`,
      );
    }
    git(repo, ["add", "-A"]);
    git(repo, ["commit", "-m", "init"]);

    // Pre-create worktrees so HTTP concurrency reflects gateway capacity, not git lock contention.
    const wtDirs = [];
    for (let i = 0; i < workers; i += 1) {
      const wtDir = path.join(wtParent, `wt_${i}`);
      git(repo, ["worktree", "add", "--detach", "--quiet", wtDir, "HEAD"]);
      wtDirs.push(wtDir);
    }

    const t0Ns = process.hrtime.bigint();
    const waveStart = Date.now();
    const indices = Array.from({ length: workers }, (_, i) => i);
    const results = await runPool(indices, cap, async (idx) => {
      const model = models[idx % models.length];
      const prompt =
        `Return ONLY a JavaScript ES module code block implementing:\n` +
        `\`export function calc_${idx}(x) { return x + ${idx}; }\`\n` +
        `No explanation.`;
      const wtDir = wtDirs[idx];
      const startNs = Number(process.hrtime.bigint() - t0Ns);
      const res = await httpJson(
        "POST",
        `${opts.baseUrl}/v1/chat/completions`,
        buildPayload(model, prompt, opts.maxTokens, nonThinkMode),
        opts.reqTimeoutMs,
      );
      const endNs = Number(process.hrtime.bigint() - t0Ns);
      const okHttp = res.code === 200 && res.body && typeof res.body === "object";
      let content = "";
      let promptTokens = 0;
      let completionTokens = 0;
      if (okHttp) {
        const msg = res.body.choices?.[0]?.message || {};
        content = msg.content || "";
        promptTokens = Number(res.body.usage?.prompt_tokens || 0);
        completionTokens = Number(res.body.usage?.completion_tokens || 0);
      }
      let testPassed = false;
      if (okHttp && content) {
        fs.writeFileSync(path.join(wtDir, "src", `m${idx}.mjs`), extractJs(content));
        try {
          execFileSync(process.execPath, ["--test", `test/m${idx}.test.mjs`], {
            cwd: wtDir,
            stdio: "pipe",
            timeout: 30_000,
          });
          testPassed = true;
        } catch {
          testPassed = false;
        }
      }
      return {
        idx,
        model,
        httpCode: res.code,
        okHttp,
        testPassed,
        startNs,
        endNs,
        latencyMs: (endNs - startNs) / 1_000_000,
        promptTokens,
        completionTokens,
        error: okHttp ? null : String(res.body).slice(0, 200),
      };
    });
    const waveSeconds = (Date.now() - waveStart) / 1000;

    for (const wtDir of wtDirs) {
      try {
        git(repo, ["worktree", "remove", "--force", wtDir]);
      } catch {
        fs.rmSync(wtDir, { recursive: true, force: true });
      }
    }
    const wtList = execFileSync("git", ["worktree", "list", "--porcelain"], {
      cwd: repo,
      encoding: "utf8",
    });
    const totalWts = wtList.split(/\r?\n/).filter((ln) => ln.startsWith("worktree ")).length;
    const extraWorktreesRemaining = Math.max(0, totalWts - 1);

    const httpOk = results.filter((r) => r.okHttp).length;
    const qualified = results.filter((r) => r.testPassed).length;
    const totalTokens = results.reduce((acc, r) => acc + r.promptTokens + r.completionTokens, 0);
    const lats = results.map((r) => r.latencyMs);
    const perModel = {};
    for (const r of results) {
      const e = (perModel[r.model] ||= { total: 0, httpOk: 0, qualified: 0, tokens: 0 });
      e.total += 1;
      e.httpOk += r.okHttp ? 1 : 0;
      e.qualified += r.testPassed ? 1 : 0;
      e.tokens += r.promptTokens + r.completionTokens;
    }
    return {
      requestedCap: cap,
      workers,
      modelsUsed: models,
      measuredPeakHttpConcurrency: sweepLinePeak(results.map((r) => [r.startNs, r.endNs])),
      httpOk,
      httpSuccessRate: Number((httpOk / workers).toFixed(4)),
      qualified,
      qualifiedRate: Number((qualified / workers).toFixed(4)),
      failed: workers - qualified,
      waveSeconds: Number(waveSeconds.toFixed(3)),
      throughputTasksPerSec: waveSeconds > 0 ? Number((qualified / waveSeconds).toFixed(3)) : 0,
      totalTokens,
      tokensPerSec: waveSeconds > 0 ? Number((totalTokens / waveSeconds).toFixed(2)) : 0,
      latencyP50Ms: Number(pct(lats, 0.5).toFixed(1)),
      latencyP95Ms: Number(pct(lats, 0.95).toFixed(1)),
      extraWorktreesRemaining,
      perModel,
      sampleErrors: results.filter((r) => r.error).map((r) => r.error).slice(0, 5),
    };
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  const baseHost = new URL(opts.baseUrl).hostname;
  fs.mkdirSync(path.dirname(opts.out), { recursive: true });

  const probe = await probeAndWake(opts.baseUrl, opts.wake, opts.wakeWaitS);
  const st = probe.reachable && probe.status && typeof probe.status === "object" ? probe.status : {};
  const onlineCount = Number(st.online_count || 0);
  const pools = st.pools && typeof st.pools === "object" ? st.pools : {};
  const onlineModels = Object.entries(pools)
    .filter(([, info]) => info && typeof info === "object" && Array.isArray(info.all_online) && info.all_online.length > 0)
    .map(([m]) => m);

  if (!probe.reachable || onlineCount === 0 || onlineModels.length === 0) {
    const report = sanitizePrivateIps(
      {
        status: !probe.reachable ? "cluster_unreachable" : "cluster_offline_after_wake",
        modelConcurrencyClaimAllowed: false,
        gateway: "<lan-gateway>",
        onlineCount,
        onlineModels,
        maxTokens: opts.maxTokens,
        nonThinkingParamsUsed: "not_run_offline",
        probe,
        waves: [],
        generatedAt: new Date().toISOString(),
      },
      baseHost,
    );
    fs.writeFileSync(opts.out, `${JSON.stringify(report, null, 2)}\n`, "utf8");
    console.log(JSON.stringify({ status: report.status, onlineCount, out: opts.out }));
    return;
  }

  const nonThinkProbe = await detectNonThinkMode(opts.baseUrl, onlineModels, opts.maxTokens, opts.reqTimeoutMs);
  const warmup = opts.warmup
    ? await warmupModels(opts.baseUrl, onlineModels, nonThinkProbe.mode, opts.reqTimeoutMs)
    : [];
  const waves = [];
  for (const cap of opts.caps) {
    waves.push(await runWave(opts, onlineModels, nonThinkProbe.mode, cap));
  }
  const report = sanitizePrivateIps(
    {
      status: "completed",
      modelConcurrencyClaimAllowed: true,
      gateway: "<lan-gateway>",
      onlineCount,
      onlineModels,
      maxTokens: opts.maxTokens,
      nonThinkingParamsUsed: nonThinkProbe,
      warmup,
      probe,
      waves,
      generatedAt: new Date().toISOString(),
    },
    baseHost,
  );
  fs.writeFileSync(opts.out, `${JSON.stringify(report, null, 2)}\n`, "utf8");
  console.log(JSON.stringify({ status: "completed", onlineCount, nonThinkingParamsUsed: nonThinkProbe, waves, out: opts.out }));
}

main().catch((err) => {
  console.error(String(err));
  process.exit(1);
});
