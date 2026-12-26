#!/usr/bin/env node
/**
 * Safe-by-default paired cost-audit runner for the 12-task cross-language benchmark.
 *
 * Pure Node.js ESM, zero external dependencies.
 *
 * Modes:
 *   --dry-run (default)        Build & validate frozen manifest, write manifest.json,
 *                              print summary JSON, make ZERO network calls.
 *   --dry-run --verify-fixtures Also run offline baseline-fail + cleanup smoke check.
 *   --smoke <taskId>           Live paired run for a single task (requires --confirm-paid-run
 *                              and both AXON_AUDIT_CTRL_API_KEY & AXON_AUDIT_TREAT_API_KEY).
 *   --run-all                  Live paired run for all 12 tasks (same hard safety gate).
 */

import { execFileSync } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { computeCanonicalSha256 } from './audit.mjs';
import {
  buildFrozenManifest,
  cleanupTaskWorkdir,
  getBenchmarkTask,
  listBenchmarkTasks,
  prepareTaskWorkdir,
  verifyTaskWorkdir,
} from './benchmark/catalog.mjs';

export const CONTROL_STRATEGY = 'single_model:gpt-relay';
export const TREATMENT_STRATEGY = 'axon:v41-tier-escalate';
export const CONTROL_MODEL = 'gpt-6.3-astra';
export const TREATMENT_PRIMARY_MODEL = 'deepseek-v4.1-flash-1214';
export const TREATMENT_ESCALATION_MODEL = 'gpt-6.3-astra';
export const LOCAL_FREE_MODEL = 'local-free-slot';

export const DEFAULT_DRY_RUN_OUT_DIR = '.local/runs/cost-audit-phase1-dryrun';
export const DEFAULT_GFG_BASE_URL = 'https://api.thatgfsj.xyz/v1';
export const DEFAULT_POOL_MCP_URL = 'http://127.0.0.1:4771/mcp';
export const GFG_USAGE_LOGS_URL = 'https://api.thatgfsj.xyz/usage-logs/common';

const CTRL_KEY_ENV = 'AXON_AUDIT_CTRL_API_KEY';
const TREAT_KEY_ENV = 'AXON_AUDIT_TREAT_API_KEY';
const READ_OUTPUT_PAGE_LIMIT = 65_536;
const READ_OUTPUT_MAX_PAGES = 1024;

function defaultSleep(ms) {
  if (!Number.isFinite(ms) || ms <= 0) return Promise.resolve();
  return new Promise(resolve => setTimeout(resolve, ms));
}

function makeAlias(...parts) {
  return createHash('sha256').update(JSON.stringify(parts), 'utf8').digest('hex');
}

function toNonNegativeIntOrNull(value) {
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) return value;
  return null;
}

function parsePositiveInt(raw, flagName) {
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new Error(`Invalid value for ${flagName}: expected non-negative integer`);
  }
  return value;
}

function resolveBaselineSha(explicitBaseline, axonRepoRoot = process.cwd()) {
  if (typeof explicitBaseline === 'string' && explicitBaseline.trim()) {
    return explicitBaseline.trim();
  }
  return execFileSync('git', ['rev-parse', 'HEAD'], {
    cwd: axonRepoRoot,
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
  }).trim();
}

export function validateManifestDigest(manifest) {
  if (!manifest || typeof manifest !== 'object' || Array.isArray(manifest)) {
    throw new Error('Manifest must be a non-null object');
  }
  const { manifestDigest, ...manifestWithoutDigest } = manifest;
  if (typeof manifestDigest !== 'string' || !/^[a-f0-9]{64}$/.test(manifestDigest)) {
    throw new Error('Manifest is missing a valid 64-hex manifestDigest');
  }
  const computed = computeCanonicalSha256(manifestWithoutDigest);
  if (computed !== manifestDigest) {
    throw new Error(`Manifest digest mismatch: expected ${manifestDigest}, computed ${computed}`);
  }
  return manifestDigest;
}

export function assertPaidRunSafetyGate({
  confirmPaidRun = false,
  transport = 'gfg-relay',
  env = process.env,
} = {}) {
  const missing = [];
  if (!confirmPaidRun) {
    missing.push('--confirm-paid-run');
  }
  if (transport !== 'pool-mcp') {
    const ctrlKey = typeof env?.[CTRL_KEY_ENV] === 'string' ? env[CTRL_KEY_ENV].trim() : '';
    const treatKey = typeof env?.[TREAT_KEY_ENV] === 'string' ? env[TREAT_KEY_ENV].trim() : '';
    if (!ctrlKey) missing.push(CTRL_KEY_ENV);
    if (!treatKey) missing.push(TREAT_KEY_ENV);
  }

  if (missing.length > 0) {
    const hint = transport === 'pool-mcp'
      ? 'Re-run with --dry-run for offline manifest generation, or explicitly provide --confirm-paid-run.'
      : 'Re-run with --dry-run for offline manifest generation, or explicitly provide --confirm-paid-run and both API key environment variables.';
    throw new Error(
      `Paid run blocked by safety gate. Required before live API calls: ${missing.join(', ')}. ${hint}`,
    );
  }
}

export function sanitizeText(input, { maxLen = 2000, env = process.env } = {}) {
  let text = String(input ?? '');
  for (const envName of [CTRL_KEY_ENV, TREAT_KEY_ENV]) {
    const secret = typeof env?.[envName] === 'string' ? env[envName].trim() : '';
    if (secret.length >= 4) {
      text = text.split(secret).join('[REDACTED]');
    }
  }
  text = text
    .replace(/\bBearer\s+[A-Za-z0-9._-]{8,}\b/gi, 'Bearer [REDACTED]')
    .replace(/\bsk-[A-Za-z0-9_-]{8,}\b/g, '[REDACTED]')
    .trim();
  if (text.length > maxLen) {
    return text.slice(0, maxLen) + '...[truncated]';
  }
  return text;
}

const FREE_OR_LOCAL_SLOTS = new Set([
  'deepseek-credits-pool',
  'gpt-local-proxy',
]);

export function isFreeOrLocalSlot(slotId) {
  if (typeof slotId !== 'string' || !slotId.trim()) return false;
  const s = slotId.trim();
  return FREE_OR_LOCAL_SLOTS.has(s) || s.startsWith('cli:') || s.startsWith('lan-');
}

export function assertCommercialOnlyConfig({
  commercialOnly = false,
  treatmentMode = 'credits-first',
  localFreeFirst = false,
  commercialSlots = null,
} = {}) {
  if (!commercialOnly) return;
  const violations = [];
  if (treatmentMode === 'credits-first') {
    violations.push('treatmentMode=credits-first uses free_pool');
  }
  if (localFreeFirst) {
    violations.push('--local-free-first uses local_free');
  }
  const slotChecks = [
    ['control', commercialSlots?.control],
    ['treatmentPrimary', commercialSlots?.treatmentPrimary],
    ['treatmentEscalation', commercialSlots?.treatmentEscalation],
  ];
  for (const [label, cfg] of slotChecks) {
    if (!cfg) continue;
    if (cfg.maxCostTier === 'free_pool') {
      violations.push(`${label}.maxCostTier=free_pool`);
    }
    if (cfg.slotId && isFreeOrLocalSlot(cfg.slotId)) {
      violations.push(`${label}.slotId=${cfg.slotId} is free/local`);
    }
  }
  if (violations.length > 0) {
    throw new Error(`--commercial-only violation: ${violations.join('; ')}`);
  }
}

export function isPaidBillingSource(billingSource) {
  return billingSource === 'gfg_relay' || billingSource === 'commercial_paid';
}

export function sanitizeRouterStatusSnapshot(rawStatus) {
  if (!rawStatus || typeof rawStatus !== 'object') return null;
  const pool = rawStatus.pool && typeof rawStatus.pool === 'object' ? rawStatus.pool : rawStatus;
  const endpoints = Array.isArray(pool.endpoints)
    ? pool.endpoints.map(ep => ({
        id: ep?.id ?? null,
        model: ep?.model ?? null,
        family: ep?.family ?? null,
        costTier: ep?.costTier ?? null,
        enabled: Boolean(ep?.enabled),
        circuitState: ep?.circuitState ?? null,
        consecutiveFailures: ep?.consecutiveFailures ?? 0,
        profile: ep?.profile && typeof ep.profile === 'object'
          ? {
              sampleCount: ep.profile.sampleCount ?? 0,
              effectiveCompletionRateBps: ep.profile.effectiveCompletionRateBps ?? null,
              capabilityDemoted: Boolean(ep.profile.capabilityDemoted),
              latencyP50Ms: ep.profile.latencyP50Ms ?? null,
              latencyP95Ms: ep.profile.latencyP95Ms ?? null,
              timeoutCount: ep.profile.timeoutCount ?? null,
              tailDemoted: ep.profile.tailDemoted ?? null,
            }
          : null,
      }))
    : [];
  return {
    capturedAtUtc: new Date().toISOString(),
    degradedSlots: Array.isArray(pool.degradedSlots) ? pool.degradedSlots : [],
    slotProfiles: Array.isArray(pool.slotProfiles) ? pool.slotProfiles : [],
    endpoints,
    ledger: pool.ledger && typeof pool.ledger === 'object'
      ? {
          totalDispatches: pool.ledger.totalDispatches ?? 0,
          completed: pool.ledger.completed ?? 0,
          failed: pool.ledger.failed ?? 0,
          blockedL0: pool.ledger.blockedL0 ?? 0,
          cachedPromptTokens: pool.ledger.cachedPromptTokens ?? 0,
          uncachedPromptTokens: pool.ledger.uncachedPromptTokens ?? 0,
          completionTokens: pool.ledger.completionTokens ?? 0,
          emptyOutputs: pool.ledger.emptyOutputs ?? 0,
        }
      : null,
  };
}

export function selectAttemptPlan({
  arm,
  attempt,
  localFreeFirst = false,
  transport = 'gfg-relay',
  treatmentMode = 'credits-first',
  commercialSlots = null,
  commercialOnly = false,
}) {
  assertCommercialOnlyConfig({ commercialOnly, treatmentMode, localFreeFirst, commercialSlots });

  if (transport === 'pool-mcp') {
    const customCtrl = commercialSlots?.control;
    const customPrimary = commercialSlots?.treatmentPrimary;
    const customEsc = commercialSlots?.treatmentEscalation;
    const hasCustomCtrl = Boolean(customCtrl?.slotId || customCtrl?.model || customCtrl?.maxCostTier);
    const hasCustomPrimary = Boolean(customPrimary?.slotId || customPrimary?.model || customPrimary?.maxCostTier);
    const hasCustomEsc = Boolean(customEsc?.slotId || customEsc?.model || customEsc?.maxCostTier);

    if (arm === 'control') {
      const slotId = customCtrl?.slotId || 'relay-axon-audit-ctrl';
      const maxCostTier = customCtrl?.maxCostTier || 'paid_low';
      const plan = {
        strategy: customCtrl?.strategy || CONTROL_STRATEGY,
        model: customCtrl?.model || CONTROL_MODEL,
        slotId,
        maxCostTier,
        billingSource: hasCustomCtrl ? 'commercial_paid' : 'gfg_relay',
      };
      if (commercialOnly && (plan.maxCostTier === 'free_pool' || isFreeOrLocalSlot(plan.slotId))) {
        throw new Error(`--commercial-only violation: control slot ${plan.slotId} (${plan.maxCostTier})`);
      }
      return plan;
    }
    if (arm === 'treatment') {
      if (treatmentMode === 'credits-first') {
        if (attempt === 1) {
          return {
            strategy: TREATMENT_STRATEGY,
            model: 'workbuddy/deepseek-v4.1-flash',
            slotId: 'deepseek-credits-pool',
            maxCostTier: 'free_pool',
            billingSource: 'local_free',
          };
        }
        return {
          strategy: TREATMENT_STRATEGY,
          model: TREATMENT_ESCALATION_MODEL,
          slotId: 'relay-axon-audit-treat-gpt',
          maxCostTier: 'paid_low',
          billingSource: 'gfg_relay',
        };
      }
      if (treatmentMode === 'relay-tier') {
        if (attempt === 1) {
          const slotId = customPrimary?.slotId || 'relay-axon-audit-treat';
          const maxCostTier = customPrimary?.maxCostTier || 'paid_low';
          const plan = {
            strategy: customPrimary?.strategy || TREATMENT_STRATEGY,
            model: customPrimary?.model || TREATMENT_PRIMARY_MODEL,
            slotId,
            maxCostTier,
            billingSource: hasCustomPrimary ? 'commercial_paid' : 'gfg_relay',
          };
          if (commercialOnly && (plan.maxCostTier === 'free_pool' || isFreeOrLocalSlot(plan.slotId))) {
            throw new Error(`--commercial-only violation: treatment primary slot ${plan.slotId} (${plan.maxCostTier})`);
          }
          return plan;
        }
        const slotId = customEsc?.slotId || 'relay-axon-audit-treat-gpt';
        const maxCostTier = customEsc?.maxCostTier || 'paid_low';
        const plan = {
          strategy: customEsc?.strategy || TREATMENT_STRATEGY,
          model: customEsc?.model || TREATMENT_ESCALATION_MODEL,
          slotId,
          maxCostTier,
          billingSource: hasCustomEsc ? 'commercial_paid' : 'gfg_relay',
        };
        if (commercialOnly && (plan.maxCostTier === 'free_pool' || isFreeOrLocalSlot(plan.slotId))) {
          throw new Error(`--commercial-only violation: treatment escalation slot ${plan.slotId} (${plan.maxCostTier})`);
        }
        return plan;
      }
      throw new Error(`Unknown treatmentMode: ${treatmentMode}`);
    }
    throw new Error(`Unknown arm: ${arm}`);
  }

  if (arm === 'control') {
    return {
      strategy: CONTROL_STRATEGY,
      model: CONTROL_MODEL,
      billingSource: 'gfg_relay',
    };
  }
  if (arm === 'treatment') {
    if (localFreeFirst) {
      if (attempt === 1) {
        return {
          strategy: TREATMENT_STRATEGY,
          model: LOCAL_FREE_MODEL,
          billingSource: 'local_free',
        };
      }
      if (attempt === 2) {
        return {
          strategy: TREATMENT_STRATEGY,
          model: TREATMENT_PRIMARY_MODEL,
          billingSource: 'gfg_relay',
        };
      }
      return {
        strategy: TREATMENT_STRATEGY,
        model: TREATMENT_ESCALATION_MODEL,
        billingSource: 'gfg_relay',
      };
    }
    return {
      strategy: TREATMENT_STRATEGY,
      model: attempt === 1 ? TREATMENT_PRIMARY_MODEL : TREATMENT_ESCALATION_MODEL,
      billingSource: 'gfg_relay',
    };
  }
  throw new Error(`Unknown arm: ${arm}`);
}

function normalizeWorkdirInfo(info, fallbackDir) {
  if (typeof info === 'string') {
    return { workdir: info, publicTestHashes: undefined, raw: info };
  }
  if (info && typeof info === 'object') {
    return {
      workdir: info.workdir ?? info.dir ?? info.path ?? fallbackDir,
      publicTestHashes: info.publicTestHashes,
      raw: info,
    };
  }
  return { workdir: fallbackDir, publicTestHashes: undefined, raw: info };
}

function normalizeVerdictResult(result, env = process.env) {
  if (typeof result === 'boolean') {
    return { qualified: result, summary: result ? 'verifier_passed' : 'verifier_failed' };
  }
  if (result && typeof result === 'object') {
    const qualified = Boolean(result.qualified ?? result.passed ?? result.ok ?? false);
    const detailParts = [
      result.summary,
      result.reason,
      result.error,
      result.diagnostics,
      result.stderr,
    ].filter(v => typeof v === 'string' && v.trim());
    const summary = detailParts.length
      ? sanitizeText(detailParts.join('\n'), { maxLen: 1500, env })
      : (qualified ? 'verifier_passed' : 'verifier_failed');
    return { qualified, summary };
  }
  return { qualified: false, summary: 'verifier_invalid_result' };
}

function normalizeTransportResult(res, elapsedMs, env = process.env) {
  if (!res || typeof res !== 'object') {
    return {
      status: 'no_receipt',
      slotId: null,
      model: null,
      latencyMs: elapsedMs,
      promptTokens: null,
      completionTokens: null,
      cachedTokens: null,
      errorReason: 'empty_transport_response',
    };
  }
  const rawStatus = res.status;
  let status;
  if (rawStatus === 'ok' || rawStatus === 'failed' || rawStatus === 'cancelled' || rawStatus === 'no_receipt') {
    status = rawStatus;
  } else if (res.ok === false) {
    status = 'failed';
  } else {
    status = 'ok';
  }

  const usage = res.usage && typeof res.usage === 'object' ? res.usage : {};
  const promptTokens = toNonNegativeIntOrNull(
    res.promptTokens ?? usage.promptTokens ?? usage.prompt_tokens,
  );
  const completionTokens = toNonNegativeIntOrNull(
    res.completionTokens ?? usage.completionTokens ?? usage.completion_tokens,
  );
  const cachedTokens = toNonNegativeIntOrNull(
    res.cachedTokens
      ?? res.cachedPromptTokens
      ?? usage.cachedPromptTokens
      ?? usage.cachedTokens
      ?? usage.cached_tokens
      ?? usage.prompt_tokens_details?.cached_tokens,
  );
  const latencyMs = toNonNegativeIntOrNull(res.latencyMs) ?? elapsedMs;
  const errorReason = res.errorReason ?? res.error
    ? sanitizeText(res.errorReason ?? res.error, { maxLen: 500, env })
    : null;
  const slotId = typeof res.slotId === 'string' && res.slotId.trim() ? res.slotId.trim() : null;
  const model = typeof res.model === 'string' && res.model.trim() ? res.model.trim() : null;

  return {
    status,
    slotId,
    model,
    latencyMs,
    promptTokens,
    completionTokens,
    cachedTokens,
    errorReason,
  };
}

function toPosixRelPath(filePath) {
  return String(filePath ?? '')
    .replace(/\\/g, '/')
    .replace(/^\/+/, '')
    .replace(/^\.\//, '');
}

export function applyFileUpdatesInWorkdir(
  workdir,
  updates,
  { allowedFiles = null, readOnlyFiles = null } = {},
) {
  const root = path.resolve(workdir);
  const allowedSet = Array.isArray(allowedFiles) && allowedFiles.length > 0
    ? new Set(allowedFiles.map(toPosixRelPath).filter(Boolean))
    : null;
  const readOnlySet = Array.isArray(readOnlyFiles) && readOnlyFiles.length > 0
    ? new Set(readOnlyFiles.map(toPosixRelPath).filter(Boolean))
    : null;

  const validated = [];
  for (const item of updates) {
    if (!item || typeof item.path !== 'string' || typeof item.content !== 'string') continue;
    const rel = item.path.replace(/^[/\\]+/, '');
    const dest = path.resolve(root, rel);
    if (dest !== root && !dest.startsWith(root + path.sep)) {
      throw new Error(`Refusing to write outside workdir: ${item.path}`);
    }
    const relPosix = path.relative(root, dest).replace(/\\/g, '/');
    if (readOnlySet && readOnlySet.has(relPosix)) {
      throw new Error(`Refusing to modify read-only file: ${relPosix}`);
    }
    if (allowedSet && !allowedSet.has(relPosix)) {
      throw new Error(`Refusing to modify file outside allowedFiles: ${relPosix}`);
    }
    validated.push({ dest, relPosix, content: item.content });
  }

  const applied = [];
  for (const entry of validated) {
    mkdirSync(path.dirname(entry.dest), { recursive: true });
    writeFileSync(entry.dest, entry.content, 'utf8');
    applied.push(entry.relPosix);
  }
  return applied;
}

export function extractFileUpdatesFromContent(content) {
  if (typeof content !== 'string' || !content.trim()) return [];
  const trimmed = content.trim();
  const candidates = [trimmed];
  const jsonFenceRegex = /```(?:json)?\s*([\s\S]*?)```/gi;
  let match;
  while ((match = jsonFenceRegex.exec(trimmed)) !== null) {
    candidates.push(match[1].trim());
  }
  for (const candidate of candidates) {
    try {
      const parsed = JSON.parse(candidate);
      if (parsed && Array.isArray(parsed.files)) {
        return parsed.files;
      }
    } catch {
      // try next candidate
    }
  }
  for (let start = trimmed.indexOf('{'); start !== -1; start = trimmed.indexOf('{', start + 1)) {
    let depth = 0;
    let inString = false;
    let escaped = false;
    for (let i = start; i < trimmed.length; i++) {
      const ch = trimmed[i];
      if (inString) {
        if (escaped) {
          escaped = false;
        } else if (ch === '\\') {
          escaped = true;
        } else if (ch === '"') {
          inString = false;
        }
        continue;
      }
      if (ch === '"') {
        inString = true;
      } else if (ch === '{') {
        depth += 1;
      } else if (ch === '}') {
        depth -= 1;
        if (depth === 0) {
          try {
            const parsed = JSON.parse(trimmed.slice(start, i + 1));
            if (parsed && Array.isArray(parsed.files)) {
              return parsed.files;
            }
          } catch {
            // continue scanning for subsequent JSON objects
          }
          break;
        }
      }
    }
  }
  return [];
}

function readConfinedFiles(workdir, relPaths) {
  if (!workdir || !Array.isArray(relPaths) || relPaths.length === 0) return [];
  const root = path.resolve(workdir);
  const results = [];
  for (const relPath of relPaths) {
    if (typeof relPath !== 'string' || !relPath.trim()) continue;
    const rel = relPath.replace(/^[/\\]+/, '');
    const full = path.resolve(root, rel);
    if (!full.startsWith(root + path.sep)) continue;
    if (!existsSync(full)) continue;
    const displayPath = path.relative(root, full).replace(/\\/g, '/');
    results.push({ displayPath, content: readFileSync(full, 'utf8') });
  }
  return results;
}

export function buildTaskPrompt(task, feedback, workdir = null) {
  const parts = [
    `Task ID: ${task.taskId}`,
    task.summary ? `Summary: ${task.summary}` : '',
    task.prompt ? `Instructions:\n${task.prompt}` : '',
    Array.isArray(task.targetFiles) && task.targetFiles.length
      ? `Target files: ${task.targetFiles.join(', ')}`
      : '',
  ].filter(Boolean);

  if (workdir) {
    const ownedEntries = readConfinedFiles(workdir, task.ownedFiles);
    if (ownedEntries.length > 0) {
      const ownedBlocks = ownedEntries.map(
        entry => `### ${entry.displayPath}\n\`\`\`\n${entry.content}\n\`\`\``,
      );
      parts.push(`## Editable Source Files (ownedFiles)\n\n${ownedBlocks.join('\n\n')}`);
    }

    if (Array.isArray(task.contextFiles) && task.contextFiles.length > 0) {
      const contextEntries = readConfinedFiles(workdir, task.contextFiles);
      if (contextEntries.length > 0) {
        const contextBlocks = contextEntries.map(
          entry => `### ${entry.displayPath}\n\`\`\`\n${entry.content}\n\`\`\``,
        );
        parts.push(
          `## Read-Only Context Files (contextFiles — DO NOT MODIFY)\n\n${contextBlocks.join('\n\n')}`,
        );
      }
    }

    const publicTestEntries = readConfinedFiles(workdir, task.publicTestFiles);
    if (publicTestEntries.length > 0) {
      const testBlocks = publicTestEntries.map(
        entry => `### ${entry.displayPath}\n\`\`\`\n${entry.content}\n\`\`\``,
      );
      parts.push(`## Public Tests (READ-ONLY — DO NOT MODIFY)\n\n${testBlocks.join('\n\n')}`);
    }
  }

  parts.push(
    'Return a JSON object with shape {"files": [{"path": "relative/path", "content": "full file content"}]} containing only the modified files.',
  );

  if (feedback) {
    parts.push(`Previous attempt failed independent verification. Sanitized failure feedback:\n${feedback}`);
  }
  return parts.join('\n\n');
}

function normalizePoolUsage(rawUsage) {
  if (!rawUsage || typeof rawUsage !== 'object') return null;
  const promptTokens = toNonNegativeIntOrNull(rawUsage.promptTokens ?? rawUsage.prompt_tokens);
  const completionTokens = toNonNegativeIntOrNull(rawUsage.completionTokens ?? rawUsage.completion_tokens);
  const cachedTokens = toNonNegativeIntOrNull(
    rawUsage.cachedPromptTokens
      ?? rawUsage.cachedTokens
      ?? rawUsage.cached_tokens
      ?? rawUsage.prompt_tokens_details?.cached_tokens,
  );
  if (promptTokens === null && completionTokens === null && cachedTokens === null) {
    return null;
  }
  return { promptTokens, completionTokens, cachedTokens };
}

export function createPoolMcpTransport({
  mcpUrl = DEFAULT_POOL_MCP_URL,
  auth,
  fetchImpl = globalThis.fetch,
  env = process.env,
  waitTimeoutMs = 90_000,
} = {}) {
  if (typeof fetchImpl !== 'function') {
    throw new Error('Global fetch is unavailable; Node.js 18+ is required for pool-mcp transport');
  }

  async function callPoolMcp({ tool, args = {}, timeoutMs = 120_000 }) {
    const headers = {
      'content-type': 'application/json',
      accept: 'application/json, text/event-stream',
    };
    const credential = auth ?? env?.AXON_MCP_TOKEN;
    if (typeof credential === 'string' && credential.trim().length > 0) {
      const trimmed = credential.trim();
      headers.authorization = /^Bearer\s+/i.test(trimmed) ? trimmed : `Bearer ${trimmed}`;
    }

    const controller = new AbortController();
    const timer = setTimeout(() => {
      controller.abort(new Error(`MCP call "${tool}" timed out after ${timeoutMs}ms`));
    }, timeoutMs);

    let resp;
    try {
      resp = await fetchImpl(mcpUrl, {
        method: 'POST',
        headers,
        body: JSON.stringify({
          jsonrpc: '2.0',
          id: 1,
          method: 'tools/call',
          params: {
            name: tool,
            arguments: args,
          },
        }),
        signal: controller.signal,
      });
    } finally {
      clearTimeout(timer);
    }

    const rawBody = await resp.text();
    let body = null;
    if (rawBody.trim().length > 0) {
      try {
        body = JSON.parse(rawBody);
      } catch {
        body = null;
      }
    }

    if (!resp.ok) {
      const detail = body?.error?.message ?? rawBody.slice(0, 500) ?? resp.statusText;
      throw new Error(`MCP HTTP ${resp.status} calling "${tool}": ${detail}`);
    }
    if (!body || typeof body !== 'object') {
      throw new Error(`MCP call "${tool}" returned non-JSON response`);
    }
    if (body.error) {
      const code = body.error.code !== undefined ? ` (${body.error.code})` : '';
      const msg = body.error.message ?? JSON.stringify(body.error);
      throw new Error(`MCP JSON-RPC error${code} calling "${tool}": ${msg}`);
    }

    const result = body.result;
    if (result?.isError) {
      const errText = result?.content?.[0]?.text
        ?? (result?.structuredContent ? JSON.stringify(result.structuredContent) : 'unknown tool error');
      throw new Error(`MCP tool "${tool}" returned error: ${errText}`);
    }

    if (result?.structuredContent && typeof result.structuredContent === 'object') {
      return result.structuredContent;
    }

    const text = result?.content?.[0]?.text;
    if (typeof text === 'string') {
      try {
        return JSON.parse(text);
      } catch {
        return { text };
      }
    }

    return {};
  }

  const transportFn = async function poolMcpTransport({
    model,
    slotId,
    maxCostTier,
    billingSource,
    task,
    workdir,
    feedback,
    timeoutMs = 120_000,
  }) {
    const startMs = Date.now();
    try {
      const prompt = buildTaskPrompt(task, feedback, workdir);
      const dispatchArgs = {
        prompt,
        role: 'readonly',
        slotId,
        maxCostTier,
        async: true,
        timeoutMs,
      };
      if (billingSource === 'commercial_paid' && typeof model === 'string' && model.trim()) {
        dispatchArgs.model = model.trim();
      }
      const dispatchRes = await callPoolMcp({
        tool: 'axon_dispatch',
        args: dispatchArgs,
        timeoutMs: Math.max(30_000, timeoutMs),
      });

      const jobId = dispatchRes?.jobId ?? dispatchRes?.job_id;
      if (!jobId || typeof jobId !== 'string') {
        return {
          status: 'no_receipt',
          slotId: slotId ?? null,
          model: model ?? null,
          latencyMs: Math.max(0, Date.now() - startMs),
          usage: null,
          errorReason: 'axon_dispatch_missing_job_id',
        };
      }

      const maxWaitMs = timeoutMs + 30_000;
      const deadline = Date.now() + maxWaitMs;
      let terminalEntry = null;

      while (true) {
        const remainingMs = deadline - Date.now();
        if (remainingMs <= 0) {
          return {
            status: 'cancelled',
            slotId: slotId ?? null,
            model: model ?? null,
            latencyMs: Math.max(0, Date.now() - startMs),
            usage: null,
            errorReason: `pool_mcp_wait_timeout:${jobId}`,
          };
        }

        const stepTimeoutMs = Math.max(1, Math.min(waitTimeoutMs, remainingMs));
        const waitRes = await callPoolMcp({
          tool: 'axon_wait',
          args: {
            jobIds: [jobId],
            mode: 'any',
            timeoutMs: stepTimeoutMs,
          },
          timeoutMs: stepTimeoutMs + 15_000,
        });

        const ready = Array.isArray(waitRes?.ready) ? waitRes.ready : [];
        const match = ready.find(item => (item?.jobId ?? item?.job_id ?? item?.id) === jobId);
        if (
          match
          && (
            match.status === 'completed'
            || match.status === 'failed'
            || match.status === 'cancelled'
            || match.status === 'timed_out'
            || match.status === 'timeout'
          )
        ) {
          terminalEntry = match;
          break;
        }
      }

      const result = terminalEntry?.result && typeof terminalEntry.result === 'object'
        ? { ...terminalEntry, ...terminalEntry.result }
        : (terminalEntry || {});
      const actualSlotId = result?.slotId ?? slotId ?? null;
      const actualModel = result?.model ?? model ?? null;
      const latencyMs = toNonNegativeIntOrNull(result?.latencyMs) ?? Math.max(0, Date.now() - startMs);
      const usage = normalizePoolUsage(result?.usage);

      if (result.status === 'cancelled' || result.status === 'timed_out' || result.status === 'timeout') {
        return {
          status: 'cancelled',
          slotId: actualSlotId,
          model: actualModel,
          latencyMs,
          usage,
          errorReason: sanitizeText(result.errorReason ?? result.error ?? `job_${result.status}`, { maxLen: 400, env }),
        };
      }

      if (result.status !== 'completed') {
        return {
          status: 'failed',
          slotId: actualSlotId,
          model: actualModel,
          latencyMs,
          usage,
          errorReason: sanitizeText(result.errorReason ?? result.error ?? `job_${result.status || 'failed'}`, { maxLen: 400, env }),
        };
      }

      let rawText = '';
      if (result.fullTextTruncated && result.output?.handle) {
        const handle = result.output.handle;
        let offset = 0;
        const chunks = [];
        for (let pageIndex = 0; pageIndex < READ_OUTPUT_MAX_PAGES; pageIndex++) {
          const page = await callPoolMcp({
            tool: 'axon_read_output',
            args: { handle, offset, limit: READ_OUTPUT_PAGE_LIMIT },
            timeoutMs: 60_000,
          });
          const chunk = typeof page?.chunk === 'string'
            ? page.chunk
            : typeof page?.text === 'string'
              ? page.text
              : typeof page?.content === 'string'
                ? page.content
                : '';
          if (chunk.length > 0) {
            chunks.push(chunk);
          }
          const nextOffset = typeof page?.nextOffset === 'number'
            ? page.nextOffset
            : offset + chunk.length;
          const reachedEnd = page?.hasMore === false
            || page?.eof === true
            || page?.done === true
            || chunk.length === 0
            || nextOffset <= offset
            || (typeof page?.totalLength === 'number' && nextOffset >= page.totalLength)
            || (typeof page?.totalChars === 'number' && nextOffset >= page.totalChars)
            || (typeof page?.totalBytes === 'number' && nextOffset >= page.totalBytes);
          if (reachedEnd) break;
          offset = nextOffset;
        }
        rawText = chunks.join('');
      } else {
        rawText = typeof result.fullText === 'string'
          ? result.fullText
          : typeof result.text === 'string'
            ? result.text
            : '';
      }

      const updates = extractFileUpdatesFromContent(rawText);
      if (updates.length > 0 && workdir) {
        try {
          applyFileUpdatesInWorkdir(workdir, updates, {
            readOnlyFiles: [...(task?.publicTestFiles ?? []), ...(task?.contextFiles ?? [])],
          });
        } catch (err) {
          return {
            status: 'failed',
            slotId: actualSlotId,
            model: actualModel,
            latencyMs,
            usage,
            errorReason: sanitizeText(err?.message || String(err), { maxLen: 400, env }),
          };
        }
      }

      return {
        status: 'ok',
        slotId: actualSlotId,
        model: actualModel,
        latencyMs,
        usage,
      };
    } catch (err) {
      const latencyMs = Math.max(0, Date.now() - startMs);
      const isAbort = err?.name === 'AbortError';
      return {
        status: isAbort ? 'cancelled' : 'no_receipt',
        slotId: slotId ?? null,
        model: model ?? null,
        latencyMs,
        usage: null,
        errorReason: sanitizeText(err?.message || String(err), { maxLen: 400, env }),
      };
    }
  };
  transportFn.fetchStatus = async () => callPoolMcp({
    tool: 'axon_status',
    args: { verbose: true },
    timeoutMs: 30_000,
  });
  return transportFn;
}

export function createGfgRelayTransport({
  baseUrl = process.env.AXON_AUDIT_BASE_URL || DEFAULT_GFG_BASE_URL,
  env = process.env,
  fetchImpl = globalThis.fetch,
} = {}) {
  if (typeof fetchImpl !== 'function') {
    throw new Error('Global fetch is unavailable; Node.js 18+ is required for live transport');
  }
  const normalizedBaseUrl = String(baseUrl).replace(/\/+$/, '');

  return async function gfgRelayTransport({
    arm,
    model,
    billingSource,
    task,
    workdir,
    feedback,
    timeoutMs = 120000,
  }) {
    if (billingSource === 'local_free') {
      return {
        status: 'failed',
        errorReason: 'local_free_slot_not_configured',
        promptTokens: 0,
        completionTokens: 0,
        cachedTokens: 0,
      };
    }

    const keyEnvName = arm === 'control' ? CTRL_KEY_ENV : TREAT_KEY_ENV;
    const apiKey = typeof env?.[keyEnvName] === 'string' ? env[keyEnvName].trim() : '';
    if (!apiKey) {
      throw new Error(`Missing API key environment variable: ${keyEnvName}`);
    }

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    const startMs = Date.now();

    try {
      const response = await fetchImpl(`${normalizedBaseUrl}/chat/completions`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${apiKey}`,
        },
        body: JSON.stringify({
          model,
          temperature: 0,
          messages: [
            {
              role: 'system',
              content: 'You are a precise software engineering worker. Produce minimal, correct file updates as JSON.',
            },
            {
              role: 'user',
              content: buildTaskPrompt(task, feedback, workdir),
            },
          ],
        }),
        signal: controller.signal,
      });

      const latencyMs = Math.max(0, Date.now() - startMs);
      let payload = null;
      try {
        payload = await response.json();
      } catch {
        payload = null;
      }

      if (!response.ok) {
        const msg = payload?.error?.message || `HTTP ${response.status}`;
        return {
          status: 'failed',
          latencyMs,
          usage: payload?.usage ?? null,
          errorReason: sanitizeText(msg, { maxLen: 400, env }),
        };
      }

      const content = payload?.choices?.[0]?.message?.content ?? '';
      const updates = extractFileUpdatesFromContent(content);
      if (updates.length > 0 && workdir) {
        try {
          applyFileUpdatesInWorkdir(workdir, updates, {
            readOnlyFiles: [...(task?.publicTestFiles ?? []), ...(task?.contextFiles ?? [])],
          });
        } catch (err) {
          return {
            status: 'failed',
            latencyMs,
            usage: payload?.usage ?? null,
            errorReason: sanitizeText(err?.message || String(err), { maxLen: 400, env }),
          };
        }
      }

      return {
        status: 'ok',
        latencyMs,
        usage: payload?.usage ?? null,
      };
    } catch (err) {
      const latencyMs = Math.max(0, Date.now() - startMs);
      const isAbort = err?.name === 'AbortError' || controller.signal.aborted;
      return {
        status: isAbort ? 'cancelled' : 'no_receipt',
        latencyMs,
        errorReason: sanitizeText(err?.message || String(err), { maxLen: 400, env }),
      };
    } finally {
      clearTimeout(timer);
    }
  };
}

export function formatNextSteps({ outDir, manifestPath, rawRunPath, startedAtUtc, endedAtUtc }) {
  const normOut = outDir.replace(/\\/g, '/');
  const normManifest = manifestPath.replace(/\\/g, '/');
  const normRaw = rawRunPath.replace(/\\/g, '/');

  return [
    '=== Next Steps: Gfg Relay Log Export & Offline Cost Audit ===',
    `1. Open ${GFG_USAGE_LOGS_URL}`,
    `   Filter UTC window: ${startedAtUtc} .. ${endedAtUtc}`,
    `   Export usage logs (CSV or JSON) to ${normOut}/gfg-logs.json (or .csv).`,
    '2. Reconcile raw-run.json with exported Gfg logs (CNY_micro integer accounting):',
    `   node scripts/cost-audit/import-gfg-logs.mjs \\`,
    `     --manifest ${normManifest} \\`,
    `     --raw-run ${normRaw} \\`,
    `     --gfg-logs ${normOut}/gfg-logs.json \\`,
    `     --out-control ${normOut}/control.observed.json \\`,
    `     --out-treatment ${normOut}/treatment.observed.json \\`,
    `     --control-token axon-audit-ctrl \\`,
    `     --treatment-token axon-audit-treat,axon-audit-treat-ds,axon-audit-treat-gpt`,
    '3. Run the offline paired cost audit (never modifies audit.mjs):',
    `   node scripts/cost-audit/audit.mjs \\`,
    `     ${normOut}/control.observed.json \\`,
    `     ${normOut}/treatment.observed.json \\`,
    `     --manifest ${normManifest} \\`,
    `     --out-json ${normOut}/audit-report.json \\`,
    `     --out-md ${normOut}/audit-report.md`,
  ].join('\n');
}

export async function executePairedAudit({
  manifest,
  tasks,
  outDir,
  transport,
  transportKind = 'gfg-relay',
  treatmentMode = 'credits-first',
  commercialSlots = null,
  commercialOnly = false,
  fetchStatusSnapshot = null,
  quietGapMs = 3000,
  maxPaidCalls = 60,
  maxRetries = 2,
  axonRepoRoot = process.cwd(),
  baselineSha,
  localFreeFirst = false,
  sleep = defaultSleep,
  prepareWorkdir = prepareTaskWorkdir,
  cleanupWorkdir = cleanupTaskWorkdir,
  verifyWorkdir = verifyTaskWorkdir,
  getTask = getBenchmarkTask,
  env = process.env,
}) {
  if (typeof transport !== 'function') {
    throw new Error('executePairedAudit requires a transport function');
  }
  if (!outDir || typeof outDir !== 'string') {
    throw new Error('executePairedAudit requires an outDir path');
  }
  assertCommercialOnlyConfig({ commercialOnly, treatmentMode, localFreeFirst, commercialSlots });
  const manifestDigest = validateManifestDigest(manifest);
  const resolvedOutDir = path.resolve(axonRepoRoot, outDir);
  mkdirSync(resolvedOutDir, { recursive: true });

  const statusFetcher = fetchStatusSnapshot ?? (typeof transport.fetchStatus === 'function' ? transport.fetchStatus : null);
  let routerTelemetryBefore = null;
  if (statusFetcher && transportKind === 'pool-mcp') {
    try {
      routerTelemetryBefore = sanitizeRouterStatusSnapshot(await statusFetcher());
    } catch {
      routerTelemetryBefore = null;
    }
  }

  const sortedManifestTasks = [...manifest.tasks].sort(
    (a, b) => (a.orderRank ?? 0) - (b.orderRank ?? 0),
  );

  let selectedTasks = sortedManifestTasks;
  if (Array.isArray(tasks) && tasks.length > 0) {
    const wantedIds = new Set(tasks.map(t => (typeof t === 'string' ? t : t.taskId)));
    selectedTasks = sortedManifestTasks.filter(t => wantedIds.has(t.taskId));
    if (selectedTasks.length !== wantedIds.size) {
      const foundIds = new Set(selectedTasks.map(t => t.taskId));
      const unknown = [...wantedIds].filter(id => !foundIds.has(id));
      throw new Error(`Requested task(s) not found in manifest: ${unknown.join(', ')}`);
    }
  }

  const runId = randomBytes(8).toString('hex');
  const runStartedAtUtc = new Date().toISOString();
  const effectiveBaseline = baselineSha || manifest.baseline || manifest.version;

  let paidCallsMade = 0;
  let hasMadeRemoteCall = false;
  let capReached = false;

  const arms = {
    control: {
      strategy: manifest.controlStrategy || CONTROL_STRATEGY,
      tasks: [],
      attempts: [],
      verdicts: [],
    },
    treatment: {
      strategy: manifest.treatmentStrategy || TREATMENT_STRATEGY,
      tasks: [],
      attempts: [],
      verdicts: [],
    },
  };

  const workdirRoot = mkdtempSync(path.join(tmpdir(), 'axon-cost-audit-'));

  try {
    for (const manifestTask of selectedTasks) {
      const taskId = manifestTask.taskId;
      const catalogTask = typeof getTask === 'function' ? (getTask(taskId) || {}) : {};
      const mergedTask = { ...catalogTask, ...manifestTask };

      const armSequence = [
        { arm: 'control', side: manifestTask.control },
        { arm: 'treatment', side: manifestTask.treatment },
      ].sort((a, b) => (a.side?.runOrder ?? 0) - (b.side?.runOrder ?? 0));

      for (const { arm, side } of armSequence) {
        const targetDir = path.join(workdirRoot, `${taskId}-${arm}`);
      const armStartedMs = Date.now();
      const armStartedAtUtc = new Date(armStartedMs).toISOString();
      const maxAttempts = Math.max(1, (manifestTask.maxRetries ?? maxRetries) + 1);
      const strategy = arms[arm].strategy;

      let workdirInfo = null;
      let armQualified = false;
      let attemptsMade = 0;
      let feedback = null;

      try {
        const rawInfo = await prepareWorkdir(taskId, targetDir, {
          axonRepoRoot,
          baselineSha: effectiveBaseline,
        });
        workdirInfo = normalizeWorkdirInfo(rawInfo, targetDir);

        for (let attempt = 1; attempt <= maxAttempts; attempt++) {
          attemptsMade = attempt;
          const plan = selectAttemptPlan({
            arm,
            attempt,
            localFreeFirst,
            transport: transportKind,
            treatmentMode,
            commercialSlots,
            commercialOnly,
          });
          const attemptId = makeAlias(manifest.protocolId, manifestDigest, runId, arm, taskId, attempt, 'attempt');
          const requestId = makeAlias(manifest.protocolId, manifestDigest, runId, arm, taskId, attempt, 'request');
          const verdictId = makeAlias(manifest.protocolId, manifestDigest, runId, arm, taskId, attempt, 'verdict');

          if (isPaidBillingSource(plan.billingSource) && paidCallsMade >= maxPaidCalls) {
            capReached = true;
            const nowMs = Date.now();
            const nowIso = new Date(nowMs).toISOString();
            arms[arm].attempts.push({
              requestId,
              attemptId,
              taskId,
              arm,
              strategy,
              attempt,
              role: 'worker',
              slotId: plan.slotId ?? null,
              model: plan.model,
              billingSource: plan.billingSource,
              status: 'cancelled',
              timestampMs: nowMs,
              startedAt: nowIso,
              startedAtUtc: nowIso,
              endedAtUtc: nowIso,
              latencyMs: 0,
              promptTokens: null,
              completionTokens: null,
              cachedTokens: null,
              errorReason: `max_paid_calls_reached:${maxPaidCalls}`,
            });
            arms[arm].verdicts.push({
              verdictId,
              attemptId,
              taskId,
              arm,
              attempt,
              qualified: false,
              humanReworkMinutes: null,
              humanReworkUnknownReason: 'pending_manual_review',
              verifierSummary: `skipped_due_to_max_paid_calls_cap:${maxPaidCalls}`,
            });
            break;
          }

          if (isPaidBillingSource(plan.billingSource)) {
            if (hasMadeRemoteCall && quietGapMs > 0) {
              await sleep(quietGapMs);
            }
            hasMadeRemoteCall = true;
            paidCallsMade += 1;
          }

          const callStartedMs = Date.now();
          const callStartedAtUtc = new Date(callStartedMs).toISOString();
          let normalizedCall;
          try {
            const rawResponse = await transport({
              arm,
              strategy,
              model: plan.model,
              slotId: plan.slotId ?? null,
              maxCostTier: plan.maxCostTier ?? null,
              transportKind,
              treatmentMode,
              billingSource: plan.billingSource,
              taskId,
              task: mergedTask,
              manifestTask,
              attempt,
              maxAttempts,
              workdir: workdirInfo.workdir,
              feedback,
              cacheIsolationId: side?.cacheIsolationId ?? null,
              workdirIsolationId: side?.workdirIsolationId ?? null,
              timeoutMs: manifestTask.timeoutMs ?? manifest.timeoutMs ?? 120000,
              requestId,
              attemptId,
            });
            const callEndedMs = Date.now();
            normalizedCall = normalizeTransportResult(
              rawResponse,
              Math.max(0, callEndedMs - callStartedMs),
              env,
            );
          } catch (err) {
            const callEndedMs = Date.now();
            const isAbort = err?.name === 'AbortError';
            const errStatus =
              err?.status === 'no_receipt' || err?.status === 'cancelled' || err?.status === 'failed'
                ? err.status
                : (isAbort ? 'cancelled' : 'failed');
            normalizedCall = {
              status: errStatus,
              slotId: plan.slotId ?? null,
              model: plan.model,
              latencyMs: Math.max(0, callEndedMs - callStartedMs),
              promptTokens: null,
              completionTokens: null,
              cachedTokens: null,
              errorReason: sanitizeText(err?.message || String(err), { maxLen: 400, env }),
            };
          }
          const callEndedAtUtc = new Date().toISOString();

          arms[arm].attempts.push({
            requestId,
            attemptId,
            taskId,
            arm,
            strategy,
            attempt,
            role: 'worker',
            slotId: normalizedCall.slotId ?? plan.slotId ?? null,
            model: normalizedCall.model ?? plan.model,
            billingSource: plan.billingSource,
            status: normalizedCall.status,
            timestampMs: callStartedMs,
            startedAt: callStartedAtUtc,
            startedAtUtc: callStartedAtUtc,
            endedAtUtc: callEndedAtUtc,
            latencyMs: normalizedCall.latencyMs,
            promptTokens: normalizedCall.promptTokens,
            completionTokens: normalizedCall.completionTokens,
            cachedTokens: normalizedCall.cachedTokens,
            ...(normalizedCall.errorReason ? { errorReason: normalizedCall.errorReason } : {}),
          });

          let verdictInfo;
          if (normalizedCall.status === 'ok') {
            try {
              const rawVerdict = await verifyWorkdir(taskId, workdirInfo.workdir, {
                publicTestHashes: workdirInfo.publicTestHashes,
              });
              verdictInfo = normalizeVerdictResult(rawVerdict, env);
            } catch (err) {
              verdictInfo = {
                qualified: false,
                summary: sanitizeText(`verifier_error: ${err?.message || String(err)}`, { maxLen: 1500, env }),
              };
            }
          } else {
            verdictInfo = {
              qualified: false,
              summary: normalizedCall.errorReason
                ? `attempt_${normalizedCall.status}: ${normalizedCall.errorReason}`
                : `attempt_${normalizedCall.status}`,
            };
          }

          arms[arm].verdicts.push({
            verdictId,
            attemptId,
            taskId,
            arm,
            attempt,
            qualified: verdictInfo.qualified,
            humanReworkMinutes: verdictInfo.qualified ? 0 : null,
            ...(verdictInfo.qualified ? {} : { humanReworkUnknownReason: 'pending_manual_review' }),
            verifierSummary: verdictInfo.summary,
          });

          if (verdictInfo.qualified) {
            armQualified = true;
            break;
          }
          feedback = sanitizeText(verdictInfo.summary, { maxLen: 1500, env });
        }
      } finally {
        if (workdirInfo !== null) {
          try {
            await cleanupWorkdir(workdirInfo.raw, { axonRepoRoot });
          } catch {
            // best-effort fallback removal if cleanup threw
            rmSync(targetDir, { recursive: true, force: true });
          }
        }
      }

      const armEndedMs = Date.now();
      arms[arm].tasks.push({
        taskId,
        arm,
        strategy,
        split: manifestTask.split,
        orderRank: manifestTask.orderRank,
        runOrder: side?.runOrder ?? null,
        cacheIsolationId: side?.cacheIsolationId ?? null,
        workdirIsolationId: side?.workdirIsolationId ?? null,
        startedAtUtc: armStartedAtUtc,
        endedAtUtc: new Date(armEndedMs).toISOString(),
        endToEndLatencyMs: Math.max(0, armEndedMs - armStartedMs),
        qualified: armQualified,
        attemptsMade,
      });
    }
  }
  } finally {
    rmSync(workdirRoot, { recursive: true, force: true });
  }

  const runEndedAtUtc = new Date().toISOString();
  const manifestPath = path.join(resolvedOutDir, 'manifest.json');
  const rawRunPath = path.join(resolvedOutDir, 'raw-run.json');

  const rawRun = {
    schemaVersion: 1,
    runId,
    protocolId: manifest.protocolId,
    manifestDigest,
    baselineSha: effectiveBaseline,
    transport: transportKind,
    treatmentMode,
    controlStrategy: arms.control.strategy,
    treatmentStrategy: arms.treatment.strategy,
    startedAtUtc: runStartedAtUtc,
    endedAtUtc: runEndedAtUtc,
    quietGapMs,
    maxPaidCalls,
    maxRetries,
    localFreeFirst: Boolean(localFreeFirst),
    paidCallsMade,
    capReached,
    taskCount: selectedTasks.length,
    control: {
      strategy: arms.control.strategy,
      tasks: arms.control.tasks,
      receipts: arms.control.attempts,
      verdicts: arms.control.verdicts,
    },
    treatment: {
      strategy: arms.treatment.strategy,
      tasks: arms.treatment.tasks,
      receipts: arms.treatment.attempts,
      verdicts: arms.treatment.verdicts,
    },
    arms,
    attempts: [...arms.control.attempts, ...arms.treatment.attempts],
    verdicts: [...arms.control.verdicts, ...arms.treatment.verdicts],
  };

  writeFileSync(manifestPath, JSON.stringify(manifest, null, 2) + '\n', 'utf8');
  writeFileSync(rawRunPath, JSON.stringify(rawRun, null, 2) + '\n', 'utf8');

  let routerTelemetryPath = null;
  if (statusFetcher && transportKind === 'pool-mcp') {
    let routerTelemetryAfter = null;
    try {
      routerTelemetryAfter = sanitizeRouterStatusSnapshot(await statusFetcher());
    } catch {
      routerTelemetryAfter = null;
    }
    if (routerTelemetryBefore || routerTelemetryAfter) {
      routerTelemetryPath = path.join(resolvedOutDir, 'router-telemetry.json');
      writeFileSync(
        routerTelemetryPath,
        JSON.stringify({
          schemaVersion: 1,
          runId,
          protocolId: manifest.protocolId,
          before: routerTelemetryBefore,
          after: routerTelemetryAfter,
        }, null, 2) + '\n',
        'utf8',
      );
    }
  }

  const nextSteps = formatNextSteps({
    outDir: resolvedOutDir,
    manifestPath,
    rawRunPath,
    startedAtUtc: runStartedAtUtc,
    endedAtUtc: runEndedAtUtc,
  });

  return {
    manifestPath,
    rawRunPath,
    routerTelemetryPath,
    rawRun,
    paidCallsMade,
    capReached,
    nextSteps,
  };
}

export async function runFixtureSmokeCheck({
  manifest,
  outDir,
  axonRepoRoot = process.cwd(),
  baselineSha,
  prepareWorkdir = prepareTaskWorkdir,
  cleanupWorkdir = cleanupTaskWorkdir,
  verifyWorkdir = verifyTaskWorkdir,
}) {
  const results = [];
  const smokeRoot = mkdtempSync(path.join(tmpdir(), 'axon-cost-audit-smoke-'));

  try {
    for (const task of manifest.tasks) {
      const targetDir = path.join(smokeRoot, task.taskId);
      let info = null;
      let baselineFailed = false;
      let error = null;
      try {
        const rawInfo = await prepareWorkdir(task.taskId, targetDir, { axonRepoRoot, baselineSha });
        info = normalizeWorkdirInfo(rawInfo, targetDir);
        const verdict = normalizeVerdictResult(
          await verifyWorkdir(task.taskId, info.workdir, { publicTestHashes: info.publicTestHashes }),
        );
        baselineFailed = !verdict.qualified;
        if (!baselineFailed) {
          error = 'baseline_unexpectedly_passed';
        }
      } catch (err) {
        error = sanitizeText(err?.message || String(err), { maxLen: 300 });
      } finally {
        if (info !== null) {
          try {
            await cleanupWorkdir(info.raw, { axonRepoRoot });
          } catch {
            rmSync(targetDir, { recursive: true, force: true });
          }
        }
      }
      results.push({ taskId: task.taskId, baselineFailed, error });
    }
  } finally {
    rmSync(smokeRoot, { recursive: true, force: true });
  }

  return {
    checked: results.length,
    allBaselineFailed: results.every(r => r.baselineFailed && !r.error),
    results,
  };
}

export function parseCliArgs(argv) {
  const opts = {
    mode: 'dry-run',
    smokeTaskId: null,
    verifyFixtures: false,
    confirmPaidRun: false,
    localFreeFirst: false,
    transport: 'gfg-relay',
    mcpUrl: process.env.AXON_MCP_URL || DEFAULT_POOL_MCP_URL,
    treatmentMode: 'credits-first',
    commercialOnly: false,
    controlSlot: null,
    controlModel: null,
    controlTier: null,
    controlStrategy: null,
    treatmentPrimarySlot: null,
    treatmentPrimaryModel: null,
    treatmentPrimaryTier: null,
    treatmentEscalationSlot: null,
    treatmentEscalationModel: null,
    treatmentEscalationTier: null,
    treatmentStrategy: null,
    window: null,
    seed: null,
    protocolId: null,
    suite: 'v1',
    timeoutMs: null,
    outDir: null,
    baselineSha: null,
    baseUrl: process.env.AXON_AUDIT_BASE_URL || DEFAULT_GFG_BASE_URL,
    quietGapMs: 3000,
    maxPaidCalls: 60,
    maxRetries: 2,
    help: false,
  };

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--help' || arg === '-h') {
      opts.help = true;
    } else if (arg === '--dry-run') {
      opts.mode = 'dry-run';
    } else if (arg === '--run-all') {
      opts.mode = 'run-all';
    } else if (arg === '--smoke') {
      const next = argv[++i];
      if (!next || next.startsWith('--')) {
        throw new Error('--smoke requires a <taskId>');
      }
      opts.mode = 'smoke';
      opts.smokeTaskId = next;
    } else if (arg === '--verify-fixtures') {
      opts.verifyFixtures = true;
    } else if (arg === '--confirm-paid-run') {
      opts.confirmPaidRun = true;
    } else if (arg === '--local-free-first') {
      opts.localFreeFirst = true;
    } else if (arg === '--commercial-only') {
      opts.commercialOnly = true;
    } else if (arg === '--control-slot') {
      opts.controlSlot = argv[++i];
      if (!opts.controlSlot) throw new Error('--control-slot requires a slot ID');
    } else if (arg === '--control-model') {
      opts.controlModel = argv[++i];
      if (!opts.controlModel) throw new Error('--control-model requires a model name');
    } else if (arg === '--control-tier') {
      const next = argv[++i];
      if (next !== 'paid_low' && next !== 'paid_mid' && next !== 'free_pool') {
        throw new Error(`Invalid --control-tier "${next}"`);
      }
      opts.controlTier = next;
    } else if (arg === '--control-strategy') {
      opts.controlStrategy = argv[++i];
      if (!opts.controlStrategy) throw new Error('--control-strategy requires a label');
    } else if (arg === '--treatment-primary-slot') {
      opts.treatmentPrimarySlot = argv[++i];
      if (!opts.treatmentPrimarySlot) throw new Error('--treatment-primary-slot requires a slot ID');
    } else if (arg === '--treatment-primary-model') {
      opts.treatmentPrimaryModel = argv[++i];
      if (!opts.treatmentPrimaryModel) throw new Error('--treatment-primary-model requires a model name');
    } else if (arg === '--treatment-primary-tier') {
      const next = argv[++i];
      if (next !== 'paid_low' && next !== 'paid_mid' && next !== 'free_pool') {
        throw new Error(`Invalid --treatment-primary-tier "${next}"`);
      }
      opts.treatmentPrimaryTier = next;
    } else if (arg === '--treatment-escalation-slot') {
      opts.treatmentEscalationSlot = argv[++i];
      if (!opts.treatmentEscalationSlot) throw new Error('--treatment-escalation-slot requires a slot ID');
    } else if (arg === '--treatment-escalation-model') {
      opts.treatmentEscalationModel = argv[++i];
      if (!opts.treatmentEscalationModel) throw new Error('--treatment-escalation-model requires a model name');
    } else if (arg === '--treatment-escalation-tier') {
      const next = argv[++i];
      if (next !== 'paid_low' && next !== 'paid_mid' && next !== 'free_pool') {
        throw new Error(`Invalid --treatment-escalation-tier "${next}"`);
      }
      opts.treatmentEscalationTier = next;
    } else if (arg === '--treatment-strategy') {
      opts.treatmentStrategy = argv[++i];
      if (!opts.treatmentStrategy) throw new Error('--treatment-strategy requires a label');
    } else if (arg === '--window') {
      opts.window = argv[++i];
      if (!opts.window) throw new Error('--window requires a string');
    } else if (arg === '--seed') {
      opts.seed = argv[++i];
      if (!opts.seed) throw new Error('--seed requires a string');
    } else if (arg === '--protocol-id') {
      opts.protocolId = argv[++i];
      if (!opts.protocolId) throw new Error('--protocol-id requires a string');
    } else if (arg === '--transport') {
      const next = argv[++i];
      if (next !== 'gfg-relay' && next !== 'pool-mcp') {
        throw new Error(`Invalid --transport "${next}": expected gfg-relay or pool-mcp`);
      }
      opts.transport = next;
    } else if (arg === '--mcp-url') {
      const next = argv[++i];
      if (!next || next.startsWith('--')) throw new Error('--mcp-url requires a URL');
      opts.mcpUrl = next;
    } else if (arg === '--treatment-mode') {
      const next = argv[++i];
      if (next !== 'credits-first' && next !== 'relay-tier') {
        throw new Error(`Invalid --treatment-mode "${next}": expected credits-first or relay-tier`);
      }
      opts.treatmentMode = next;
    } else if (arg === '--suite') {
      const next = argv[++i];
      if (next !== 'v1' && next !== 'long-horizon') {
        throw new Error(`Invalid --suite "${next}": expected v1 or long-horizon`);
      }
      opts.suite = next;
    } else if (arg === '--timeout-ms') {
      const parsed = parsePositiveInt(argv[++i], '--timeout-ms');
      if (parsed <= 0) {
        throw new Error('Invalid value for --timeout-ms: expected positive integer');
      }
      opts.timeoutMs = parsed;
    } else if (arg === '--out-dir') {
      const next = argv[++i];
      if (!next) throw new Error('--out-dir requires a path');
      opts.outDir = next;
    } else if (arg === '--baseline') {
      const next = argv[++i];
      if (!next) throw new Error('--baseline requires a commit SHA');
      opts.baselineSha = next;
    } else if (arg === '--base-url') {
      const next = argv[++i];
      if (!next) throw new Error('--base-url requires a URL');
      opts.baseUrl = next;
    } else if (arg === '--quiet-gap-ms') {
      opts.quietGapMs = parsePositiveInt(argv[++i], '--quiet-gap-ms');
    } else if (arg === '--max-paid-calls') {
      opts.maxPaidCalls = parsePositiveInt(argv[++i], '--max-paid-calls');
    } else if (arg === '--max-retries') {
      opts.maxRetries = parsePositiveInt(argv[++i], '--max-retries');
    } else {
      throw new Error(`Unknown CLI argument: ${arg}`);
    }
  }

  return opts;
}

function printHelp() {
  console.log([
    'Usage: node scripts/cost-audit/run-paired-audit.mjs [options]',
    '',
    'Safe-by-default modes:',
    '  --dry-run                  (Default) Build/validate manifest.json, ZERO network calls.',
    '  --verify-fixtures          (With --dry-run) Offline baseline-fail & cleanup smoke check.',
    '  --smoke <taskId>           Live paired run for one task (requires safety gate).',
    '  --run-all                  Live paired run for all 12 tasks (requires safety gate).',
    '',
    'Hard safety gate (required for --smoke / --run-all):',
    '  --confirm-paid-run         Explicit confirmation to spend paid API quota.',
    `  env ${CTRL_KEY_ENV}   Control arm Gfg relay key (gfg-relay transport only; never logged).`,
    `  env ${TREAT_KEY_ENV}  Treatment arm Gfg relay key (gfg-relay transport only; never logged).`,
    '',
    'Options:',
    '  --transport <mode>         Transport: gfg-relay (default) or pool-mcp.',
    `  --mcp-url <url>            4771 Pool MCP URL (default: ${DEFAULT_POOL_MCP_URL}).`,
    '  --treatment-mode <mode>    pool-mcp treatment routing: credits-first (default) or relay-tier.',
    '  --suite <suite>            Benchmark suite: v1 (default) or long-horizon.',
    '  --timeout-ms <ms>          Per-attempt timeout override in milliseconds.',
    `  --out-dir <dir>            Output directory (default: ${DEFAULT_DRY_RUN_OUT_DIR} for dry-run).`,
    '  --baseline <sha>           Baseline commit SHA (default: git rev-parse HEAD).',
    `  --base-url <url>           Relay base URL (default: ${DEFAULT_GFG_BASE_URL}).`,
    '  --quiet-gap-ms <ms>        Pause between remote API calls (default: 3000).',
    '  --max-paid-calls <n>       Hard client-side cap on remote calls (default: 60).',
    '  --max-retries <n>          Max retries per arm after attempt 1 (default: 2).',
    '  --local-free-first         Treatment arm tries local free slot before remote escalation.',
  ].join('\n'));
}

export async function runCli(argv = process.argv.slice(2), { axonRepoRoot = process.cwd(), env = process.env } = {}) {
  const opts = parseCliArgs(argv);
  if (opts.help) {
    printHelp();
    return 0;
  }

  const commercialSlots = (
    opts.controlSlot || opts.controlModel || opts.controlTier || opts.controlStrategy
    || opts.treatmentPrimarySlot || opts.treatmentPrimaryModel || opts.treatmentPrimaryTier
    || opts.treatmentEscalationSlot || opts.treatmentEscalationModel || opts.treatmentEscalationTier
    || opts.treatmentStrategy
  ) ? {
    control: {
      slotId: opts.controlSlot,
      model: opts.controlModel,
      maxCostTier: opts.controlTier,
      strategy: opts.controlStrategy,
    },
    treatmentPrimary: {
      slotId: opts.treatmentPrimarySlot,
      model: opts.treatmentPrimaryModel,
      maxCostTier: opts.treatmentPrimaryTier,
      strategy: opts.treatmentStrategy,
    },
    treatmentEscalation: {
      slotId: opts.treatmentEscalationSlot,
      model: opts.treatmentEscalationModel,
      maxCostTier: opts.treatmentEscalationTier,
      strategy: opts.treatmentStrategy,
    },
  } : null;

  assertCommercialOnlyConfig({
    commercialOnly: opts.commercialOnly,
    treatmentMode: opts.treatmentMode,
    localFreeFirst: opts.localFreeFirst,
    commercialSlots,
  });

  const baselineSha = resolveBaselineSha(opts.baselineSha, axonRepoRoot);
  const manifest = buildFrozenManifest({
    baselineSha,
    suite: opts.suite,
    ...(opts.protocolId ? { protocolId: opts.protocolId } : {}),
    ...(opts.seed ? { seed: opts.seed } : {}),
    ...(opts.window ? { window: opts.window } : {}),
    ...(opts.controlStrategy ? { controlStrategy: opts.controlStrategy } : {}),
    ...(opts.treatmentStrategy ? { treatmentStrategy: opts.treatmentStrategy } : {}),
    ...(opts.timeoutMs != null ? { timeoutMs: opts.timeoutMs } : {}),
  });
  const manifestDigest = validateManifestDigest(manifest);

  if (opts.mode === 'dry-run') {
    const outDir = path.resolve(axonRepoRoot, opts.outDir || DEFAULT_DRY_RUN_OUT_DIR);
    mkdirSync(outDir, { recursive: true });
    const manifestPath = path.join(outDir, 'manifest.json');
    writeFileSync(manifestPath, JSON.stringify(manifest, null, 2) + '\n', 'utf8');

    let fixtureVerification = null;
    if (opts.verifyFixtures) {
      fixtureVerification = await runFixtureSmokeCheck({
        manifest,
        outDir,
        axonRepoRoot,
        baselineSha,
      });
    }

    const summary = {
      mode: 'dry-run',
      baselineSha,
      manifestPath,
      manifestDigest,
      tasks: manifest.tasks.length,
      controlFirst: manifest.alternatingCounts?.controlFirst ?? 0,
      treatmentFirst: manifest.alternatingCounts?.treatmentFirst ?? 0,
      paidCallsMade: 0,
      ...(fixtureVerification ? { fixtureVerification } : {}),
    };
    console.log(JSON.stringify(summary, null, 2));

    if (fixtureVerification && !fixtureVerification.allBaselineFailed) {
      return 1;
    }
    return 0;
  }

  // Hard safety gate for --smoke and --run-all
  assertPaidRunSafetyGate({
    confirmPaidRun: opts.confirmPaidRun,
    transport: opts.transport,
    env,
  });

  const defaultLiveOutDir = opts.mode === 'smoke'
    ? `.local/runs/cost-audit-phase2-smoke-${opts.smokeTaskId}`
    : '.local/runs/cost-audit-phase2-live';
  const outDir = path.resolve(axonRepoRoot, opts.outDir || defaultLiveOutDir);
  const selectedTasks = opts.mode === 'smoke' ? [opts.smokeTaskId] : undefined;

  if (opts.mode === 'smoke' && !getBenchmarkTask(opts.smokeTaskId)) {
    const known = listBenchmarkTasks({ suite: opts.suite }).map(t => t.taskId).join(', ');
    throw new Error(`Unknown smoke taskId "${opts.smokeTaskId}". Available: ${known}`);
  }

  const transport = opts.transport === 'pool-mcp'
    ? createPoolMcpTransport({ mcpUrl: opts.mcpUrl, env })
    : createGfgRelayTransport({ baseUrl: opts.baseUrl, env });
  const result = await executePairedAudit({
    manifest,
    tasks: selectedTasks,
    outDir,
    transport,
    transportKind: opts.transport,
    treatmentMode: opts.treatmentMode,
    commercialSlots,
    commercialOnly: opts.commercialOnly,
    quietGapMs: opts.quietGapMs,
    maxPaidCalls: opts.maxPaidCalls,
    maxRetries: opts.maxRetries,
    axonRepoRoot,
    baselineSha,
    localFreeFirst: opts.localFreeFirst,
    env,
  });

  console.log(JSON.stringify({
    mode: opts.mode,
    baselineSha,
    manifestPath: result.manifestPath,
    rawRunPath: result.rawRunPath,
    manifestDigest,
    tasks: result.rawRun.taskCount,
    paidCallsMade: result.paidCallsMade,
    capReached: result.capReached,
  }, null, 2));
  console.error('\n' + result.nextSteps);
  return 0;
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  runCli().then(
    code => {
      process.exitCode = code;
    },
    err => {
      console.error(sanitizeText(err?.message || String(err)));
      process.exitCode = 1;
    },
  );
}
