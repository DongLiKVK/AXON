import { createHash } from 'node:crypto';
import { spawn } from 'node:child_process';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { listTasks, sanitizeFeedback } from './trial.mjs';

const DEFAULT_MCP_URL = 'http://127.0.0.1:4771/mcp';
const DEFAULT_TASKS = ['permit', 'budget', 'context', 'recovery'];
const DEFAULT_CONCURRENCY = 4;
const DEFAULT_MAX_COST_TIER = 'free_pool';
const DEFAULT_WAIT_TIMEOUT_MS = 60_000;
const DEFAULT_MAX_WAIT_MS = 360_000;
const READ_OUTPUT_PAGE_LIMIT = 65_536;
const READ_OUTPUT_MAX_PAGES = 1024;

function sha256(data) {
  return createHash('sha256').update(typeof data === 'string' ? data : '').digest('hex');
}

export async function callPoolMcp({
  mcpUrl = DEFAULT_MCP_URL,
  tool,
  args = {},
  auth = undefined,
  timeoutMs = 120_000,
}) {
  if (!tool || typeof tool !== 'string') {
    throw new Error('callPoolMcp requires a non-empty tool name');
  }

  const headers = {
    'content-type': 'application/json',
    accept: 'application/json, text/event-stream',
  };

  const credential = auth ?? process.env.AXON_MCP_TOKEN;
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
    resp = await fetch(mcpUrl, {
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

function isPlainObject(val) {
  return val !== null && typeof val === 'object' && !Array.isArray(val);
}

function patchFieldScore(obj) {
  if (!isPlainObject(obj)) return 0;
  if (typeof obj.before === 'string' && typeof obj.after === 'string') return 2;
  if (Object.hasOwn(obj, 'edits') && obj.edits !== null && typeof obj.edits === 'object') return 2;
  return 1;
}

function scanBalancedJsonObjects(text, maxAttempts = 256) {
  const candidates = [];
  let cursor = 0;
  let attempts = 0;

  while (cursor < text.length && attempts < maxAttempts) {
    const start = text.indexOf('{', cursor);
    if (start === -1) break;
    attempts++;

    let depth = 0;
    let inString = false;
    let escaped = false;
    let end = -1;

    for (let i = start; i < text.length; i++) {
      const ch = text[i];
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
        depth++;
      } else if (ch === '}') {
        depth--;
        if (depth === 0) {
          end = i;
          break;
        }
      }
    }

    if (end === -1) {
      cursor = start + 1;
      continue;
    }

    const slice = text.slice(start, end + 1).trim();
    try {
      const parsed = JSON.parse(slice);
      if (isPlainObject(parsed)) {
        candidates.push({ rawJson: slice, parsed, score: patchFieldScore(parsed) });
        cursor = end + 1;
        continue;
      }
    } catch {
      // Advance past opening brace so broken prose braces cannot hide a valid JSON object.
    }
    cursor = start + 1;
  }

  return candidates;
}

function pickLastCandidate(list, minScore = 1) {
  for (let i = list.length - 1; i >= 0; i--) {
    if (list[i].score >= minScore) return list[i];
  }
  return null;
}

export function extractCandidateJson(rawText) {
  if (typeof rawText !== 'string') {
    return { ok: false, errorCode: 'empty_reply', detail: 'candidate reply is empty', rawText: '' };
  }
  const trimmed = rawText.trim();
  if (trimmed.length === 0) {
    return { ok: false, errorCode: 'empty_reply', detail: 'candidate reply is empty', rawText };
  }

  // 1. Direct pure JSON object.
  try {
    const direct = JSON.parse(trimmed);
    if (isPlainObject(direct)) {
      return {
        ok: true,
        rawJson: trimmed,
        parsed: direct,
        source: 'direct',
        hasPatchFields: patchFieldScore(direct) >= 2,
      };
    }
  } catch {
    // Fall through to fence and balanced-brace scanning.
  }

  // 2. Markdown code fences (single or multiple).
  const fencedCandidates = [];
  const fenceRegex = /```[^\r\n]*\r?\n([\s\S]*?)```/g;
  let match;
  while ((match = fenceRegex.exec(trimmed)) !== null) {
    const body = match[1].trim();
    if (!body) continue;
    let parsedDirect = null;
    try {
      const parsed = JSON.parse(body);
      if (isPlainObject(parsed)) {
        parsedDirect = { rawJson: body, parsed, score: patchFieldScore(parsed), source: 'fence' };
      }
    } catch {
      // Fall back to balanced scan inside the fence body.
    }
    if (parsedDirect) {
      fencedCandidates.push(parsedDirect);
    } else {
      for (const item of scanBalancedJsonObjects(body)) {
        fencedCandidates.push({ ...item, source: 'fence' });
      }
    }
  }

  // 3. Balanced brace fallback across full text.
  const balancedCandidates = scanBalancedJsonObjects(trimmed).map(item => ({
    ...item,
    source: 'balanced',
  }));

  // 4. Selection priority: prefer the last valid object containing patch fields.
  const chosen = pickLastCandidate(fencedCandidates, 2)
    ?? pickLastCandidate(balancedCandidates, 2)
    ?? pickLastCandidate(fencedCandidates, 1)
    ?? pickLastCandidate(balancedCandidates, 1);

  if (chosen) {
    return {
      ok: true,
      rawJson: chosen.rawJson,
      parsed: chosen.parsed,
      source: chosen.source,
      hasPatchFields: chosen.score >= 2,
    };
  }

  return {
    ok: false,
    errorCode: 'invalid_json',
    detail: 'no valid JSON object found in candidate reply',
    rawText,
  };
}

export function normalizeCandidateReply(rawText) {
  if (typeof rawText !== 'string') return '';
  const extracted = extractCandidateJson(rawText);
  if (extracted.ok) return extracted.rawJson;
  if (extracted.errorCode === 'empty_reply') return '';
  return rawText.trim();
}

export function classifyTransientSlotError(errorOrMessage) {
  let detail = '';
  if (typeof errorOrMessage === 'string') {
    detail = errorOrMessage;
  } else if (errorOrMessage && typeof errorOrMessage === 'object') {
    const parts = [
      errorOrMessage.transientCode,
      errorOrMessage.code,
      errorOrMessage.error,
      errorOrMessage.message,
    ].filter(v => typeof v === 'string' && v.trim().length > 0);
    detail = parts.join(' | ');
  } else if (errorOrMessage != null) {
    detail = String(errorOrMessage);
  }

  const lower = detail.toLowerCase();
  if (
    lower.includes('no eligible endpoint available')
    || lower.includes('all eligible endpoints and cli accounts are busy')
    || lower.includes('all slots are busy')
  ) {
    return { transient: true, code: 'pool_busy', detail };
  }
  if (
    lower.includes('lan_gpu_offline')
    || lower.includes('no online lan gpu')
  ) {
    return { transient: true, code: 'lan_gpu_offline', detail };
  }
  if (
    lower.includes('slot_unavailable')
    || lower.includes('slot unavailable')
    || lower.includes('no available slot')
    || lower.includes('no slot available')
    || lower.includes('slot overloaded')
    || lower.includes('slot offline')
  ) {
    return { transient: true, code: 'slot_unavailable', detail };
  }
  if (
    lower.includes('http 503')
    || lower.includes('some(503)')
    || lower.includes('status 503')
    || lower.includes('status=503')
    || lower.includes('service unavailable')
    || lower.includes('service_unavailable')
    || lower.includes('temporarily unavailable')
    || /\b503\b/.test(lower)
  ) {
    return { transient: true, code: 'http_503', detail };
  }
  if (
    lower.includes('empty output')
    || lower.includes('empty_output')
    || lower.includes('empty reply')
  ) {
    return { transient: true, code: 'empty_output', detail };
  }
  if (
    lower.includes('no_answer')
    || lower.includes('no answer')
  ) {
    return { transient: true, code: 'no_answer', detail };
  }
  if (
    lower.includes('model must use provider/model format')
    || lower.includes('provider/model format')
  ) {
    return { transient: true, code: 'model_incompatible', detail };
  }
  if (
    lower.includes('timeout')
    || lower.includes('timed out')
    || lower.includes('deadline exceeded')
    || /cli\s+driver\s+error:.*timeout/i.test(detail)
  ) {
    return { transient: true, code: 'slot_timeout', detail };
  }
  if (
    lower.includes('fetch failed')
    || lower.includes('econnreset')
    || lower.includes('econnrefused')
    || lower.includes('socket hang up')
    || lower.includes('http 502')
    || lower.includes('http 504')
    || lower.includes('bad gateway')
    || lower.includes('gateway timeout')
  ) {
    return { transient: true, code: 'transport_error', detail };
  }
  return { transient: false, code: null, detail };
}

function pushUniqueString(list, value) {
  if (typeof value === 'string') {
    const trimmed = value.trim();
    if (trimmed.length > 0 && !list.includes(trimmed)) {
      list.push(trimmed);
      return true;
    }
  }
  return false;
}

function extractSlotFromError(errMsg) {
  if (typeof errMsg !== 'string') return null;
  const slotMatch = errMsg.match(/slot\s+[`'"]([^`'"]+)[`'"]/i);
  if (slotMatch && slotMatch[1].trim().length > 0) {
    return slotMatch[1].trim();
  }
  const cliMatch = errMsg.match(/cli\s+driver\s+error:\s*([a-z0-9_-]+)/i);
  if (cliMatch && cliMatch[1].trim().length > 0) {
    return `cli:${cliMatch[1].toLowerCase()}`;
  }
  return null;
}

function extractModelFromError(errMsg) {
  if (typeof errMsg !== 'string') return null;
  const match = errMsg.match(/model\s+['"]([^'"]+)['"]/i);
  return match ? match[1].trim() : null;
}

async function extractFailedSlotAndModel({
  dispatchRes,
  terminalEntry,
  lastRunningEntry,
  errMsg,
  mcpCaller,
  mcpUrl,
  auth,
  jobId,
}) {
  let slotId = terminalEntry?.slotId
    ?? terminalEntry?.slot_id
    ?? terminalEntry?.result?.slotId
    ?? terminalEntry?.result?.slot_id
    ?? lastRunningEntry?.slotId
    ?? lastRunningEntry?.slot_id
    ?? dispatchRes?.slotId
    ?? dispatchRes?.slot_id
    ?? extractSlotFromError(errMsg)
    ?? null;
  let model = terminalEntry?.model
    ?? terminalEntry?.result?.model
    ?? lastRunningEntry?.model
    ?? dispatchRes?.model
    ?? extractModelFromError(errMsg)
    ?? null;

  if (!slotId && jobId && typeof mcpCaller === 'function') {
    try {
      const statusRes = await mcpCaller({
        mcpUrl,
        tool: 'axon_job_status',
        args: { jobId },
        auth,
      });
      slotId = statusRes?.slotId
        ?? statusRes?.slot_id
        ?? statusRes?.result?.slotId
        ?? statusRes?.result?.slot_id
        ?? slotId;
      model = statusRes?.model
        ?? statusRes?.result?.model
        ?? model;
    } catch {
      // Best-effort lookup; mocks may not implement axon_job_status.
    }
  }

  return {
    slotId: typeof slotId === 'string' && slotId.trim().length > 0 ? slotId.trim() : null,
    model: typeof model === 'string' && model.trim().length > 0 ? model.trim() : null,
  };
}

function buildSlotExhaustedError(transientInfo, excludedSlots, excludedModels, slotRotations) {
  const err = new Error(
    `All free slots unavailable after ${slotRotations.length} rotation(s) (${transientInfo.code}): ${transientInfo.detail.slice(0, 240)}`,
  );
  err.code = 'slot_unavailable';
  err.transientCode = transientInfo.code;
  err.excludedSlots = [...excludedSlots];
  err.excludedModels = [...excludedModels];
  err.slotRotations = [...slotRotations];
  return err;
}

export function buildBlindRepairPrompt(problem, previousFeedback = null) {
  const taskId = String(problem?.taskId ?? '');
  const symptom = String(problem?.symptom ?? '');
  const allowFiles = Array.isArray(problem?.allowFiles) ? problem.allowFiles : [];
  const instruction = String(problem?.instruction ?? '');
  const format = JSON.stringify(problem?.format ?? {}, null, 2);
  const source = String(problem?.source ?? '');

  const lines = [
    `Task: ${taskId}`,
    `Allowed files: ${allowFiles.join(', ')}`,
    `Symptom: ${symptom}`,
    '',
    'Strict output requirements:',
    '- Return ONLY the raw JSON object matching the exact format below.',
    '- NO markdown fences (no ```json or ```).',
    '- NO explanation, commentary, or extra keys.',
    '- NO tool calls, file reads, or delegation.',
    '- The "before" value must be an exact, unique literal substring from the provided source.',
    '- The "after" value must be a non-empty replacement that differs from "before".',
  ];

  if (instruction) {
    lines.push(`- Instruction: ${instruction}`);
  }

  if (previousFeedback && typeof previousFeedback === 'object') {
    const status = String(previousFeedback.status ?? 'rejected');
    const detail = String(previousFeedback.detail ?? '');
    lines.push(
      '',
      'Previous attempt feedback:',
      `status: ${status}`,
      ...(detail ? [`detail: ${detail}`] : []),
      'Correct the problem and return ONLY the raw JSON object.',
    );
  }

  lines.push(
    '',
    'Required JSON format:',
    format,
    '',
    'Source:',
    source,
  );

  return lines.join('\n');
}

export async function dispatchBlindAttempt({
  prompt,
  mcpUrl = DEFAULT_MCP_URL,
  auth,
  maxCostTier = DEFAULT_MAX_COST_TIER,
  model = null,
  slotId = null,
  excludeSlots = [],
  excludeModels = [],
  maxSlotRetries = 3,
  retryBackoffMs = 2_500,
  workspaceKey = undefined,
  title = undefined,
  waitTimeoutMs = DEFAULT_WAIT_TIMEOUT_MS,
  maxWaitMs = DEFAULT_MAX_WAIT_MS,
  mcpCaller = callPoolMcp,
}) {
  let effectiveModel = typeof model === 'string' && model.trim().length > 0 ? model.trim() : null;
  let effectiveSlotId = typeof slotId === 'string' && slotId.trim().length > 0 ? slotId.trim() : null;
  const effectiveExcludeSlots = Array.isArray(excludeSlots)
    ? excludeSlots.filter(s => typeof s === 'string' && s.trim().length > 0)
    : [];
  const effectiveExcludeModels = Array.isArray(excludeModels)
    ? excludeModels.filter(m => typeof m === 'string' && m.trim().length > 0)
    : [];
  const slotRetryCap = Number.isInteger(maxSlotRetries) && maxSlotRetries >= 0
    ? maxSlotRetries
    : 3;
  const slotRotations = [];
  const TERMINAL_SUCCESS = new Set(['completed', 'ok', 'succeeded', 'done']);
  const TERMINAL_FAILURE = new Set(['failed', 'error', 'cancelled', 'timeout']);

  for (let slotRetry = 0; slotRetry <= slotRetryCap; slotRetry++) {
    const dispatchArgs = {
      prompt,
      role: 'readonly',
      maxCostTier,
      async: true,
      ...(effectiveModel ? { model: effectiveModel } : {}),
      ...(effectiveSlotId ? { slotId: effectiveSlotId } : {}),
      ...(effectiveExcludeSlots.length > 0 ? { excludeSlots: [...effectiveExcludeSlots] } : {}),
      ...(effectiveExcludeModels.length > 0 ? { excludeModels: [...effectiveExcludeModels] } : {}),
      ...(workspaceKey ? { workspaceKey } : {}),
      ...(title ? { title } : {}),
    };

    let dispatchRes = null;
    let jobId = null;
    let lastRunningEntry = null;
    let terminalEntry = null;

    try {
      dispatchRes = await mcpCaller({
        mcpUrl,
        tool: 'axon_dispatch',
        args: dispatchArgs,
        auth,
      });

      jobId = dispatchRes?.jobId ?? dispatchRes?.job_id ?? dispatchRes?.id;
      if (!jobId || typeof jobId !== 'string') {
        throw new Error('axon_dispatch did not return a jobId');
      }

      const deadline = Date.now() + maxWaitMs;
      while (true) {
        const remainingMs = deadline - Date.now();
        if (remainingMs <= 0) {
          throw new Error(`Timed out waiting for job ${jobId} after ${maxWaitMs}ms`);
        }

        const perCallWaitMs = Math.max(1, Math.min(waitTimeoutMs, remainingMs));
        const waitRes = await mcpCaller({
          mcpUrl,
          tool: 'axon_wait',
          args: {
            jobIds: [jobId],
            mode: 'any',
            timeoutMs: perCallWaitMs,
          },
          auth,
          timeoutMs: Math.max(perCallWaitMs + 30_000, 120_000),
        });

        const ready = Array.isArray(waitRes?.ready) ? waitRes.ready : [];
        const match = ready.find(item => (item?.jobId ?? item?.job_id ?? item?.id) === jobId);
        if (!match) continue;
        const status = String(match.status ?? match.state ?? '').toLowerCase();
        if (status === 'running') {
          lastRunningEntry = match;
          continue;
        }
        if (TERMINAL_SUCCESS.has(status) || TERMINAL_FAILURE.has(status)) {
          terminalEntry = match;
          break;
        }
      }
    } catch (err) {
      const transient = classifyTransientSlotError(err);
      if (transient.transient) {
        const errMsg = err instanceof Error ? err.message : String(err);
        const failedSlot = err?.slotId ?? lastRunningEntry?.slotId ?? dispatchRes?.slotId ?? extractSlotFromError(errMsg) ?? effectiveSlotId ?? null;
        const failedModel = err?.model ?? lastRunningEntry?.model ?? dispatchRes?.model ?? extractModelFromError(errMsg);
        if (transient.code === 'model_incompatible') {
          effectiveModel = null;
          effectiveSlotId = null;
        } else if (transient.code === 'pool_busy') {
          if (slotRetry >= 2) effectiveSlotId = null;
        } else {
          pushUniqueString(effectiveExcludeSlots, failedSlot);
          pushUniqueString(effectiveExcludeModels, failedModel);
          effectiveSlotId = null;
          if (failedModel && effectiveModel === failedModel) effectiveModel = null;
        }
        slotRotations.push({
          retry: slotRetry + 1,
          code: transient.code,
          slotId: failedSlot,
          model: failedModel,
          detail: transient.detail.slice(0, 240),
        });
        if (slotRetry < slotRetryCap) {
          if (transient.code === 'pool_busy' && retryBackoffMs > 0) {
            await new Promise(resolve => setTimeout(resolve, retryBackoffMs));
          }
          continue;
        }
        throw buildSlotExhaustedError(transient, effectiveExcludeSlots, effectiveExcludeModels, slotRotations);
      }
      throw err;
    }

    const terminalStatus = String(terminalEntry?.status ?? terminalEntry?.state ?? '').toLowerCase();
    if (TERMINAL_FAILURE.has(terminalStatus)) {
      const errMsg = String(
        terminalEntry?.error
        ?? terminalEntry?.reason
        ?? terminalEntry?.result?.error
        ?? `job status=${terminalStatus}`,
      );
      const transient = classifyTransientSlotError(errMsg);
      const { slotId: failedSlot, model: failedModel } = await extractFailedSlotAndModel({
        dispatchRes,
        terminalEntry,
        lastRunningEntry,
        errMsg,
        mcpCaller,
        mcpUrl,
        auth,
        jobId,
      });

      if (transient.transient) {
        const effFailedSlot = failedSlot ?? effectiveSlotId ?? null;
        if (transient.code === 'model_incompatible') {
          effectiveModel = null;
          effectiveSlotId = null;
        } else if (transient.code === 'pool_busy') {
          if (slotRetry >= 2) effectiveSlotId = null;
        } else {
          pushUniqueString(effectiveExcludeSlots, effFailedSlot);
          pushUniqueString(effectiveExcludeModels, failedModel);
          effectiveSlotId = null;
          if (failedModel && effectiveModel === failedModel) effectiveModel = null;
        }
        slotRotations.push({
          retry: slotRetry + 1,
          code: transient.code,
          slotId: effFailedSlot,
          model: failedModel,
          detail: errMsg.slice(0, 240),
        });
        if (slotRetry < slotRetryCap) {
          if (transient.code === 'pool_busy' && retryBackoffMs > 0) {
            await new Promise(resolve => setTimeout(resolve, retryBackoffMs));
          }
          continue;
        }
        throw buildSlotExhaustedError(transient, effectiveExcludeSlots, effectiveExcludeModels, slotRotations);
      }

      const failErr = new Error(errMsg);
      failErr.code = 'dispatch_failed';
      failErr.jobId = jobId;
      failErr.slotId = failedSlot;
      failErr.model = failedModel;
      throw failErr;
    }

    const result = terminalEntry?.result && typeof terminalEntry.result === 'object'
      ? { ...terminalEntry, ...terminalEntry.result }
      : terminalEntry;

    let rawText = '';
    if (result.fullTextTruncated && result.output?.handle) {
      const handle = result.output.handle;
      let offset = 0;
      const chunks = [];
      for (let pageIndex = 0; pageIndex < READ_OUTPUT_MAX_PAGES; pageIndex++) {
        const page = await mcpCaller({
          mcpUrl,
          tool: 'axon_read_output',
          args: { handle, offset, limit: READ_OUTPUT_PAGE_LIMIT },
          auth,
        });
        const chunk = typeof page?.text === 'string'
          ? page.text
          : typeof page?.content === 'string'
            ? page.content
            : typeof page?.chunk === 'string'
              ? page.chunk
              : '';
        if (chunk.length > 0) {
          chunks.push(chunk);
        }
        const nextOffset = typeof page?.nextOffset === 'number'
          ? page.nextOffset
          : offset + chunk.length;
        const reachedEnd = page?.eof === true
          || page?.done === true
          || page?.hasMore === false
          || chunk.length === 0
          || nextOffset <= offset
          || (typeof page?.totalLength === 'number' && nextOffset >= page.totalLength)
          || (typeof page?.totalChars === 'number' && nextOffset >= page.totalChars)
          || (typeof page?.totalBytes === 'number' && nextOffset >= page.totalBytes);
        if (reachedEnd) break;
        offset = nextOffset;
      }
      rawText = chunks.join('');
    } else if (typeof result.fullText === 'string') {
      rawText = result.fullText;
    } else if (typeof result.text === 'string') {
      rawText = result.text;
    } else if (typeof result.output === 'string') {
      rawText = result.output;
    }

    const extracted = extractCandidateJson(rawText);
    return {
      jobId,
      rawText,
      normalizedText: extracted.ok ? extracted.rawJson : (extracted.errorCode === 'empty_reply' ? '' : rawText.trim()),
      extractedJson: extracted.ok ? extracted.parsed : null,
      parseOk: extracted.ok,
      parseErrorCode: extracted.ok ? null : extracted.errorCode,
      parseSource: extracted.ok ? extracted.source : null,
      slotId: result.slotId ?? result.slot_id ?? lastRunningEntry?.slotId ?? dispatchRes?.slotId ?? null,
      model: result.model ?? lastRunningEntry?.model ?? dispatchRes?.model ?? null,
      family: result.family ?? null,
      costTier: result.costTier ?? maxCostTier,
      latencyMs: result.latencyMs ?? null,
      excludedSlots: [...effectiveExcludeSlots],
      excludedModels: [...effectiveExcludeModels],
      slotRotations,
    };
  }

  throw buildSlotExhaustedError(
    { code: 'slot_unavailable', detail: 'slot retry cap reached' },
    effectiveExcludeSlots,
    effectiveExcludeModels,
    slotRotations,
  );
}

function readJsonIfExists(filePath) {
  if (!existsSync(filePath)) return null;
  try {
    return JSON.parse(readFileSync(filePath, 'utf8'));
  } catch {
    return null;
  }
}

export async function runBlindTask({
  taskId,
  taskDir,
  mcpUrl = DEFAULT_MCP_URL,
  auth,
  maxCostTier = DEFAULT_MAX_COST_TIER,
  excludeSlots = [],
  axonBin = null,
  waitTimeoutMs = DEFAULT_WAIT_TIMEOUT_MS,
  maxWaitMs = DEFAULT_MAX_WAIT_MS,
  mcpCaller = callPoolMcp,
  trialRunner = null,
}) {
  const env = {
    ...process.env,
    ...(axonBin ? { AXON_BIN: axonBin } : {}),
  };

  const runTrial = trialRunner ?? ((args, options = {}) => new Promise((resolve) => {
    const timeoutMs = options.timeout ?? 600_000;
    const child = spawn(
      process.execPath,
      ['scripts/self-repair/trial.mjs', ...args],
      {
        env: options.env ?? env,
        stdio: ['ignore', 'pipe', 'pipe'],
      },
    );

    let stdout = '';
    let stderr = '';
    let settled = false;
    let timedOut = false;

    const finish = (status, extraStderr = '') => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve({
        status: status ?? 1,
        stdout,
        stderr: extraStderr ? (stderr ? `${stderr}\n${extraStderr}` : extraStderr) : stderr,
      });
    };

    const timer = setTimeout(() => {
      timedOut = true;
      try {
        child.kill();
      } catch {
        // Ignore kill errors if child already exited.
      }
      finish(1, `trial command timed out after ${timeoutMs}ms`);
    }, timeoutMs);

    child.stdout?.setEncoding('utf8');
    child.stdout?.on('data', chunk => {
      stdout += chunk;
    });

    child.stderr?.setEncoding('utf8');
    child.stderr?.on('data', chunk => {
      stderr += chunk;
    });

    child.on('error', err => {
      finish(1, err instanceof Error ? err.message : String(err));
    });

    child.on('close', code => {
      if (timedOut) {
        finish(1, `trial command timed out after ${timeoutMs}ms`);
        return;
      }
      finish(code ?? 1);
    });
  }));

  const prepareRes = await runTrial(['prepare', taskDir, '--task', taskId], { env });
  if (prepareRes.status !== 0) {
    throw new Error(`trial prepare failed for "${taskId}" (status ${prepareRes.status}): ${prepareRes.stderr || prepareRes.stdout}`);
  }

  const exportRes = await runTrial(['export', taskDir, '--task', taskId], { env });
  if (exportRes.status !== 0) {
    throw new Error(`trial export failed for "${taskId}" (status ${exportRes.status}): ${exportRes.stderr || exportRes.stdout}`);
  }

  mkdirSync(taskDir, { recursive: true });
  const problem = JSON.parse(readFileSync(join(taskDir, 'problem.json'), 'utf8'));
  const maxAttempts = Number.isInteger(problem?.maxAttempts) && problem.maxAttempts > 0
    ? problem.maxAttempts
    : 2;

  const attempts = [];
  let previousFeedback = null;
  const attemptExcludeSlots = Array.isArray(excludeSlots) ? [...excludeSlots] : [];
  const rememberFailedSlot = (slotId) => {
    if (typeof slotId === 'string' && slotId.trim().length > 0 && !attemptExcludeSlots.includes(slotId)) {
      attemptExcludeSlots.push(slotId);
    }
  };

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    const prompt = buildBlindRepairPrompt(problem, previousFeedback);
    let dispatched;
    try {
      dispatched = await dispatchBlindAttempt({
        prompt,
        mcpUrl,
        auth,
        maxCostTier,
        excludeSlots: [...attemptExcludeSlots],
        waitTimeoutMs,
        maxWaitMs,
        mcpCaller,
      });
    } catch (err) {
      if (err?.code === 'slot_unavailable') {
        if (Array.isArray(err.excludedSlots)) {
          for (const slotId of err.excludedSlots) rememberFailedSlot(slotId);
        }
        attempts.push({
          attempt,
          status: 'slot_unavailable',
          error: err.message,
          slotRotations: Array.isArray(err.slotRotations) ? err.slotRotations : [],
          hiddenPassed: 0,
        });
        break;
      }
      throw err;
    }

    if (Array.isArray(dispatched.excludedSlots)) {
      for (const slotId of dispatched.excludedSlots) rememberFailedSlot(slotId);
    }

    const replyPath = join(taskDir, `attempt-${attempt}-reply.json`);
    const metaPath = join(taskDir, `attempt-${attempt}-meta.json`);

    writeFileSync(replyPath, dispatched.normalizedText, 'utf8');
    writeFileSync(
      metaPath,
      JSON.stringify({
        jobId: dispatched.jobId,
        slotId: dispatched.slotId,
        model: dispatched.model,
        family: dispatched.family,
        costTier: dispatched.costTier,
        latencyMs: dispatched.latencyMs,
        rawSha256: sha256(dispatched.rawText),
      }, null, 2) + '\n',
      'utf8',
    );

    const receiveRes = await runTrial(
      ['receive', taskDir, replyPath, dispatched.jobId, '--meta', metaPath],
      { env },
    );

    const resultPath = join(taskDir, 'blind', String(attempt), 'result.json');

    if (receiveRes.status !== 0) {
      const resJson = readJsonIfExists(resultPath);
      const status = resJson?.status ?? 'protocol';
      rememberFailedSlot(dispatched.slotId);
      previousFeedback = sanitizeFeedback(resJson ?? { status: 'protocol' });
      attempts.push({
        attempt,
        jobId: dispatched.jobId,
        slotId: dispatched.slotId,
        model: dispatched.model,
        family: dispatched.family,
        costTier: dispatched.costTier,
        latencyMs: dispatched.latencyMs,
        status,
        receiveStatus: receiveRes.status,
        verifyStatus: null,
        hiddenPassed: 0,
      });
      continue;
    }

    const verifyRes = await runTrial(['verify', taskDir, 'blind'], { env });
    const resJson = readJsonIfExists(resultPath);
    const status = resJson?.status ?? (verifyRes.status === 0 ? 'accepted' : 'rejected');
    const hiddenPassed = Number(resJson?.hiddenRun?.testsPassed ?? 0);

    attempts.push({
      attempt,
      jobId: dispatched.jobId,
      slotId: dispatched.slotId,
      model: dispatched.model,
      family: dispatched.family,
      costTier: dispatched.costTier,
      latencyMs: dispatched.latencyMs,
      status,
      receiveStatus: receiveRes.status,
      verifyStatus: verifyRes.status,
      hiddenPassed,
    });

    if (resJson?.status === 'accepted') {
      break;
    }

    rememberFailedSlot(dispatched.slotId);
    previousFeedback = sanitizeFeedback(resJson);
  }

  const reportRes = await runTrial(['report', taskDir, 'blind'], { env });
  let reportObj = {};
  if (reportRes.stdout && reportRes.stdout.trim().length > 0) {
    try {
      reportObj = JSON.parse(reportRes.stdout);
    } catch {
      reportObj = {};
    }
  }

  const reportPath = join(taskDir, 'blind-report.json');
  writeFileSync(reportPath, JSON.stringify(reportObj, null, 2) + '\n', 'utf8');

  const accepted = attempts.some(a => a.status === 'accepted') || reportObj?.accepted === true;
  const firstHit = attempts[0]?.status === 'accepted' || reportObj?.firstHit === true;
  const hiddenPassed = Math.max(
    0,
    Number(reportObj?.bestHiddenPassed ?? 0),
    ...attempts.map(a => a.hiddenPassed ?? 0),
  );
  const hiddenPossible = 2;

  return {
    taskId,
    accepted,
    firstHit,
    attemptsCount: attempts.length,
    hiddenPassed,
    hiddenPossible,
    attempts,
    reportPath,
  };
}

export async function runBlindSuite({
  tasks,
  outDir,
  concurrency = DEFAULT_CONCURRENCY,
  mcpUrl = DEFAULT_MCP_URL,
  auth,
  maxCostTier = DEFAULT_MAX_COST_TIER,
  excludeSlots = [],
  axonBin = null,
  waitTimeoutMs = DEFAULT_WAIT_TIMEOUT_MS,
  maxWaitMs = DEFAULT_MAX_WAIT_MS,
  mcpCaller = callPoolMcp,
  trialRunner = null,
}) {
  const startedAt = Date.now();
  const taskList = Array.isArray(tasks) ? tasks.filter(Boolean) : [];
  const parsedConcurrency = Number.isFinite(Number(concurrency))
    ? Math.trunc(Number(concurrency))
    : DEFAULT_CONCURRENCY;
  const clampedConcurrency = Math.max(1, Math.min(8, parsedConcurrency));

  mkdirSync(outDir, { recursive: true });

  const results = new Array(taskList.length);
  let nextIndex = 0;

  const workerCount = Math.min(clampedConcurrency, taskList.length);
  const workers = Array.from({ length: workerCount }, async () => {
    while (true) {
      const index = nextIndex++;
      if (index >= taskList.length) break;
      const taskId = taskList[index];
      results[index] = await runBlindTask({
        taskId,
        taskDir: join(outDir, taskId),
        mcpUrl,
        auth,
        maxCostTier,
        excludeSlots,
        axonBin,
        waitTimeoutMs,
        maxWaitMs,
        mcpCaller,
        trialRunner,
      });
    }
  });

  await Promise.all(workers);

  const totalTasks = results.length;
  const acceptedCount = results.filter(r => r.accepted).length;
  const firstHitCount = results.filter(r => r.firstHit).length;
  const passRate = totalTasks > 0 ? acceptedCount / totalTasks : 0;
  const firstHitRate = totalTasks > 0 ? firstHitCount / totalTasks : 0;
  const totalHiddenPassed = results.reduce((sum, r) => sum + (r.hiddenPassed ?? 0), 0);
  const totalHiddenPossible = results.reduce((sum, r) => sum + (r.hiddenPossible ?? 0), 0);
  const elapsedMs = Date.now() - startedAt;

  const summary = {
    schemaVersion: 1,
    dataKind: 'real',
    ok: acceptedCount === totalTasks,
    totalTasks,
    acceptedCount,
    firstHitCount,
    passRate,
    firstHitRate,
    totalHiddenPassed,
    totalHiddenPossible,
    elapsedMs,
    concurrency: clampedConcurrency,
    maxCostTier,
    mcpUrl,
    tasks: results,
  };

  writeFileSync(
    join(outDir, 'blind-summary.json'),
    JSON.stringify(summary, null, 2) + '\n',
    'utf8',
  );

  return summary;
}

function parseCliArgs(argv) {
  const opts = {
    outDir: null,
    tasks: [...DEFAULT_TASKS],
    concurrency: DEFAULT_CONCURRENCY,
    mcpUrl: DEFAULT_MCP_URL,
    maxCostTier: DEFAULT_MAX_COST_TIER,
    excludeSlots: [],
    axonBin: null,
    waitTimeoutMs: DEFAULT_WAIT_TIMEOUT_MS,
    maxWaitMs: DEFAULT_MAX_WAIT_MS,
  };

  const requireValue = (flag, i) => {
    const val = argv[i + 1];
    if (val === undefined || val.startsWith('--')) {
      throw new Error(`Missing value for ${flag}`);
    }
    return val;
  };

  const parsePositiveInt = (flag, raw) => {
    const n = Number(raw);
    if (!Number.isInteger(n) || n <= 0) {
      throw new Error(`Invalid positive integer for ${flag}: ${raw}`);
    }
    return n;
  };

  for (let i = 0; i < argv.length; i++) {
    const token = argv[i];
    switch (token) {
      case '--out':
        opts.outDir = requireValue(token, i);
        i++;
        break;
      case '--tasks': {
        const raw = requireValue(token, i);
        i++;
        opts.tasks = raw.split(',').map(s => s.trim()).filter(Boolean);
        break;
      }
      case '--concurrency':
        opts.concurrency = parsePositiveInt(token, requireValue(token, i));
        i++;
        break;
      case '--mcp-url':
        opts.mcpUrl = requireValue(token, i);
        i++;
        break;
      case '--max-cost-tier':
        opts.maxCostTier = requireValue(token, i);
        i++;
        break;
      case '--exclude-slots': {
        const raw = requireValue(token, i);
        i++;
        opts.excludeSlots = raw.split(',').map(s => s.trim()).filter(Boolean);
        break;
      }
      case '--axon-bin':
        opts.axonBin = requireValue(token, i);
        i++;
        break;
      case '--wait-timeout-ms':
        opts.waitTimeoutMs = parsePositiveInt(token, requireValue(token, i));
        i++;
        break;
      case '--max-wait-ms':
        opts.maxWaitMs = parsePositiveInt(token, requireValue(token, i));
        i++;
        break;
      default:
        throw new Error(`Unknown argument: ${token}`);
    }
  }

  if (!opts.outDir) {
    throw new Error('Missing required --out <dir> argument');
  }

  if (opts.tasks.length === 0) {
    throw new Error('--tasks must specify at least one task');
  }

  const validTasks = new Set(listTasks());
  for (const t of opts.tasks) {
    if (!validTasks.has(t)) {
      throw new Error(`Unknown task "${t}". Valid tasks: ${[...validTasks].join(', ')}`);
    }
  }

  return opts;
}

async function main(argv) {
  try {
    const opts = parseCliArgs(argv);
    const summary = await runBlindSuite(opts);
    process.stdout.write(JSON.stringify(summary, null, 2) + '\n');
  } catch (err) {
    process.stderr.write(`${err instanceof Error ? err.message : String(err)}\n`);
    process.exitCode = 1;
  }
}

if (import.meta.main) {
  await main(process.argv.slice(2));
}
