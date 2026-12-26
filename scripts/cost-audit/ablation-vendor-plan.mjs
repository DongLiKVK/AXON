#!/usr/bin/env node
/**
 * Zero-dependency offline plan generator & contamination preflight checker for
 * 3rd-vendor same-vendor intra-provider ablation A/B experiments (Z Window 1).
 *
 * Pure Node.js ESM. Never makes network calls, never calls any commercial API,
 * never writes fabricated settled invoice numbers.
 */
import { createHash } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';

import { audit, computeCanonicalSha256, freezePairedProtocol } from './audit.mjs';
import { listBenchmarkTasks } from './benchmark/catalog.mjs';

const PAID_TIERS = new Set(['paid_low', 'paid_mid', 'paid_high']);
const FREE_OR_LOCAL_SLOTS = new Set(['deepseek-credits-pool', 'gpt-local-proxy']);

export const VENDOR_PRESETS = Object.freeze({
  'deepseek-official': Object.freeze({
    vendorId: 'deepseek-official',
    displayName: 'DeepSeek Official Direct',
    baseUrl: 'https://api.deepseek.com/v1',
    strongModel: 'deepseek-reasoner',
    fastModel: 'deepseek-chat',
    controlCostTier: 'paid_mid',
    treatmentPrimaryCostTier: 'paid_low',
    treatmentEscalationCostTier: 'paid_mid',
    billingCurrency: 'CNY',
    budgetUnit: 'CNY_micro',
    billingTimezone: 'UTC+08:00',
    billingTimezoneIana: 'Asia/Shanghai',
    apiKeyEnv: 'DEEPSEEK_API_KEY',
  }),
});

function requireNonEmptyString(value, field) {
  if (typeof value !== 'string' || !value.trim() || value !== value.trim()) {
    throw new Error(`Invalid ${field}: expected trimmed non-empty string`);
  }
  return value;
}

function isFreeOrLocalSlotId(slotId) {
  if (typeof slotId !== 'string' || !slotId.trim()) return false;
  const s = slotId.trim();
  return FREE_OR_LOCAL_SLOTS.has(s) || s.startsWith('cli:') || s.startsWith('lan-');
}

function parseOrigin(rawUrl, field, { allowPrivateNetwork = false } = {}) {
  const text = requireNonEmptyString(rawUrl, field);
  let parsed;
  try {
    parsed = new URL(text);
  } catch {
    throw new Error(`Invalid ${field}: "${text}" is not a valid URL`);
  }
  if (parsed.protocol !== 'https:' && !(allowPrivateNetwork && parsed.protocol === 'http:')) {
    throw new Error(`Invalid ${field}: must use https:// (got ${parsed.protocol})`);
  }
  return {
    origin: `${parsed.protocol}//${parsed.host}`.toLowerCase(),
    host: parsed.host.toLowerCase(),
    href: text,
  };
}

function sha256Hex(text) {
  return createHash('sha256').update(text, 'utf8').digest('hex');
}

function resolveVendorInput(vendorInput) {
  if (vendorInput == null || vendorInput === '') {
    return { ...VENDOR_PRESETS['deepseek-official'] };
  }
  if (typeof vendorInput === 'string') {
    const preset = VENDOR_PRESETS[vendorInput];
    if (!preset) {
      throw new Error(`Unknown vendor preset "${vendorInput}". Known presets: ${Object.keys(VENDOR_PRESETS).join(', ')}`);
    }
    return { ...preset };
  }
  if (typeof vendorInput === 'object' && !Array.isArray(vendorInput)) {
    return { ...vendorInput };
  }
  throw new Error('Invalid vendor config: expected preset string or object');
}

export function validateSameVendorConfig(rawConfig) {
  const cfg = resolveVendorInput(rawConfig);
  const vendorId = requireNonEmptyString(cfg.vendorId, 'vendorId');
  const displayName = cfg.displayName ? requireNonEmptyString(cfg.displayName, 'displayName') : vendorId;
  const strongModel = requireNonEmptyString(cfg.strongModel, 'strongModel');
  const fastModel = requireNonEmptyString(cfg.fastModel, 'fastModel');
  if (strongModel === fastModel) {
    throw new Error(`Same-vendor ablation requires distinct models (strongModel === fastModel === "${strongModel}")`);
  }

  for (const field of ['controlVendorId', 'treatmentVendorId', 'escalationVendorId']) {
    if (cfg[field] != null) {
      const value = requireNonEmptyString(cfg[field], field);
      if (value !== vendorId) {
        throw new Error(`Cross-vendor mixing rejected: ${field}="${value}" does not match vendorId="${vendorId}"`);
      }
    }
  }

  const allowPrivateNetwork = Boolean(cfg.allowPrivateNetwork);
  const baseParsed = parseOrigin(cfg.baseUrl, 'baseUrl', { allowPrivateNetwork });
  for (const field of ['controlBaseUrl', 'treatmentBaseUrl', 'escalationBaseUrl']) {
    if (cfg[field] != null) {
      const armParsed = parseOrigin(cfg[field], field, { allowPrivateNetwork });
      if (armParsed.origin !== baseParsed.origin) {
        throw new Error(
          `Cross-vendor origin mixing rejected: ${field} origin "${armParsed.origin}" !== baseUrl origin "${baseParsed.origin}"`,
        );
      }
    }
  }

  const controlCostTier = cfg.controlCostTier ?? 'paid_mid';
  const treatmentPrimaryCostTier = cfg.treatmentPrimaryCostTier ?? 'paid_low';
  const treatmentEscalationCostTier = cfg.treatmentEscalationCostTier ?? controlCostTier;
  for (const [label, tier] of [
    ['controlCostTier', controlCostTier],
    ['treatmentPrimaryCostTier', treatmentPrimaryCostTier],
    ['treatmentEscalationCostTier', treatmentEscalationCostTier],
  ]) {
    if (!PAID_TIERS.has(tier)) {
      throw new Error(`Non-commercial cost tier rejected for ${label}: "${String(tier)}" (must be paid_low|paid_mid|paid_high)`);
    }
  }

  for (const field of ['controlSlotId', 'treatmentPrimarySlotId', 'treatmentEscalationSlotId']) {
    if (cfg[field] != null && isFreeOrLocalSlotId(cfg[field])) {
      throw new Error(`Free/local slot rejected for ${field}: "${cfg[field]}"`);
    }
  }

  const billingCurrency = requireNonEmptyString(cfg.billingCurrency ?? 'CNY', 'billingCurrency');
  if (!/^[A-Z]{3}$/.test(billingCurrency)) {
    throw new Error(`Invalid billingCurrency "${billingCurrency}": expected 3 uppercase ASCII letters`);
  }

  const budgetUnit = requireNonEmptyString(cfg.budgetUnit ?? `${billingCurrency}_micro`, 'budgetUnit');
  const billingTimezone = requireNonEmptyString(cfg.billingTimezone ?? 'UTC+00:00', 'billingTimezone');
  const billingTimezoneIana = requireNonEmptyString(cfg.billingTimezoneIana ?? 'UTC', 'billingTimezoneIana');
  const apiKeyEnv = cfg.apiKeyEnv != null ? requireNonEmptyString(cfg.apiKeyEnv, 'apiKeyEnv') : null;

  return {
    vendorId,
    displayName,
    baseUrl: baseParsed.href,
    baseOrigin: baseParsed.origin,
    baseHost: baseParsed.host,
    strongModel,
    fastModel,
    controlCostTier,
    treatmentPrimaryCostTier,
    treatmentEscalationCostTier,
    billingCurrency,
    budgetUnit,
    billingTimezone,
    billingTimezoneIana,
    apiKeyEnv,
  };
}

function parseCanonicalUtcWindow(windowStr) {
  const text = requireNonEmptyString(windowStr, 'window');
  const m = text.match(/^([^\s/]+)\/([^\s]+)(?:\s+UTC)?$/i);
  if (!m) {
    throw new Error(`Invalid canonical UTC window "${text}": expected "START_ISO/END_ISO" or "YYYY-MM-DD/YYYY-MM-DD UTC"`);
  }
  const toIso = (raw, endOfDay) => {
    if (/^\d{4}-\d{2}-\d{2}$/.test(raw)) {
      return `${raw}T${endOfDay ? '23:59:59' : '00:00:00'}Z`;
    }
    const ms = Date.parse(raw);
    if (!Number.isFinite(ms)) {
      throw new Error(`Invalid window timestamp "${raw}"`);
    }
    return new Date(ms).toISOString();
  };
  const startUtc = toIso(m[1], false);
  const endUtc = toIso(m[2], true);
  if (Date.parse(endUtc) < Date.parse(startUtc)) {
    throw new Error(`Invalid window interval: end (${endUtc}) precedes start (${startUtc})`);
  }
  return { startUtc, endUtc };
}

function buildArms(vendor, mode) {
  const control = {
    armId: 'control_strong_only',
    role: 'control',
    strategy: `single_model:${vendor.vendorId}:${vendor.strongModel}`,
    vendorId: vendor.vendorId,
    baseHost: vendor.baseHost,
    primaryModel: vendor.strongModel,
    escalationModel: null,
    primaryCostTier: vendor.controlCostTier,
    escalationCostTier: null,
    contextPolicy: 'baseline_full',
    description: `Same-vendor strong model baseline (${vendor.strongModel} only)`,
  };
  const fastOnly = {
    armId: 'treatment_fast_only',
    role: 'ablation',
    strategy: `single_model:${vendor.vendorId}:${vendor.fastModel}`,
    vendorId: vendor.vendorId,
    baseHost: vendor.baseHost,
    primaryModel: vendor.fastModel,
    escalationModel: null,
    primaryCostTier: vendor.treatmentPrimaryCostTier,
    escalationCostTier: null,
    contextPolicy: 'baseline_full',
    description: `Same-vendor fast/low-cost model only (${vendor.fastModel}, no escalation)`,
  };
  const tierEscalate = {
    armId: 'treatment_tier_escalate',
    role: 'treatment',
    strategy: `axon:${vendor.vendorId}:${vendor.fastModel}->${vendor.strongModel}`,
    vendorId: vendor.vendorId,
    baseHost: vendor.baseHost,
    primaryModel: vendor.fastModel,
    escalationModel: vendor.strongModel,
    primaryCostTier: vendor.treatmentPrimaryCostTier,
    escalationCostTier: vendor.treatmentEscalationCostTier,
    contextPolicy: 'baseline_full',
    description: `Same-vendor fast-first (${vendor.fastModel}) with escalation to ${vendor.strongModel}`,
  };
  const axonFull = {
    armId: 'treatment_axon_full',
    role: 'ablation',
    strategy: `axon:${vendor.vendorId}:${vendor.fastModel}->${vendor.strongModel}+verifier-context`,
    vendorId: vendor.vendorId,
    baseHost: vendor.baseHost,
    primaryModel: vendor.fastModel,
    escalationModel: vendor.strongModel,
    primaryCostTier: vendor.treatmentPrimaryCostTier,
    escalationCostTier: vendor.treatmentEscalationCostTier,
    contextPolicy: 'verifier_feedback_pruned',
    description: 'Same-vendor tiered escalation with Axon verifier-feedback and pruned context policy',
  };

  if (mode === '2-arm') {
    return [control, tierEscalate];
  }
  if (mode === '4-arm') {
    return [control, fastOnly, tierEscalate, axonFull];
  }
  throw new Error(`Invalid ablation mode "${String(mode)}": expected "4-arm" or "2-arm"`);
}

function buildWindowIsolationChecklist(vendor, windowStr) {
  const { startUtc, endUtc } = parseCanonicalUtcWindow(windowStr);
  return {
    canonicalWindowUtc: { startUtc, endUtc, label: windowStr },
    timezones: [
      {
        id: 'UTC',
        label: 'UTC (UTC+00:00)',
        iana: 'UTC',
        note: 'Canonical audit manifest and dispatch_log timestamp frame.',
      },
      {
        id: 'PST',
        label: 'PST/PDT (UTC-08:00 / UTC-07:00)',
        iana: 'America/Los_Angeles',
        note: 'Alignment reference for US-billed vendors (e.g. Google Cloud / OpenAI daily cutoffs).',
      },
      {
        id: 'vendorBilling',
        label: `${vendor.displayName} (${vendor.billingTimezone})`,
        iana: vendor.billingTimezoneIana,
        note: `Align vendor invoice/usage-export date boundaries with ${vendor.billingTimezoneIana} before running preflight.`,
      },
    ],
    checks: [
      { id: 'dedicated-api-key', phase: 'pre-window', required: true, rule: 'Use a dedicated commercial API key (or isolated single-window billing scope) with zero free/trial credits.' },
      { id: 'serial-concurrency', phase: 'pre-window', required: true, rule: 'Pin max_global_concurrency = 1 so call timestamps map unambiguously to single-arm usage records.' },
      { id: 'no-timezone-rollover', phase: 'pre-window', required: true, rule: 'Keep the execution window inside a single calendar day in both UTC and the vendor billing timezone.' },
      { id: 'no-other-sessions', phase: 'in-window', required: true, rule: 'Zero parallel/background sessions may invoke the same vendor account or billing key during the window.' },
      { id: 'same-vendor-only', phase: 'in-window', required: true, rule: `Every arm must target ${vendor.vendorId} (${vendor.baseOrigin}) exclusively; zero relay or cross-vendor fallback.` },
      { id: 'export-finalized-invoice', phase: 'post-window', required: true, rule: 'Export token usage receipts and finalized settled invoice lines before running scripts/cost-audit/audit.mjs.' },
    ],
  };
}

function normalizeAblationTasks({ suite, explicitTasks, baselineSha }) {
  if (Array.isArray(explicitTasks)) {
    if (explicitTasks.length === 0) throw new Error('Explicit tasks array must not be empty');
    return explicitTasks.map(task => ({
      taskId: task.taskId,
      summary: task.summary,
      inputDigest: task.inputDigest,
      split: task.split,
      baseline: task.baseline ?? baselineSha,
    }));
  }

  return listBenchmarkTasks({ suite }).map(task => {
    const digestPayload = {
      taskId: task.taskId,
      split: task.split,
      language: task.language,
      repoId: task.repoId,
      difficulty: task.difficulty,
      summary: task.summary,
      prompt: task.prompt,
      ownedFiles: task.ownedFiles,
      baselineSha,
    };
    if (Array.isArray(task.contextFiles) && task.contextFiles.length > 0) {
      digestPayload.contextFiles = task.contextFiles;
    }
    return {
      taskId: task.taskId,
      summary: task.summary,
      inputDigest: 'sha256:' + computeCanonicalSha256(digestPayload),
      split: task.split,
      baseline: baselineSha,
    };
  });
}

export function buildVendorAblationPlan({
  vendor = 'deepseek-official',
  mode = '4-arm',
  suite = 'long-horizon',
  tasks = null,
  protocolId,
  seed = 'window1-ablation-seed-20261227',
  baselineSha = '56df4c667b119c5d39ae3ac06d8d41728a61c4b3',
  window = '2026-12-27T00:00:00Z/2026-12-27T23:59:59Z',
  version = 'v0.2.1-window1-ablation',
  budget = 20_000_000,
  timeoutMs,
  maxRetries = 2,
  verifier = 'independent-public-plus-hidden-v1',
} = {}) {
  const validatedVendor = validateSameVendorConfig(vendor);
  const arms = buildArms(validatedVendor, mode);
  const resolvedProtocolId = protocolId ?? `${validatedVendor.vendorId}-${mode}-${suite}-v1`;
  const resolvedTimeoutMs = timeoutMs ?? (suite === 'long-horizon' ? 300_000 : 120_000);
  const normalizedTasks = normalizeAblationTasks({ suite, explicitTasks: tasks, baselineSha });

  const controlArm = arms.find(a => a.armId === 'control_strong_only');
  const primaryTreatmentArm = arms.find(a => a.armId === 'treatment_tier_escalate');

  const manifest = freezePairedProtocol({
    protocolId: resolvedProtocolId,
    seed,
    controlStrategy: controlArm.strategy,
    treatmentStrategy: primaryTreatmentArm.strategy,
    version,
    baseline: baselineSha,
    window,
    budget,
    budgetUnit: validatedVendor.budgetUnit,
    timeoutMs: resolvedTimeoutMs,
    maxRetries,
    verifier,
    tasks: normalizedTasks,
  });

  const armSchedules = manifest.tasks.map((task, idx) => {
    const offset = idx % arms.length;
    const rotated = arms.slice(offset).concat(arms.slice(0, offset));
    return {
      taskId: task.taskId,
      orderRank: task.orderRank,
      split: task.split,
      inputDigest: task.inputDigest,
      arms: rotated.map((arm, armPos) => ({
        armId: arm.armId,
        strategy: arm.strategy,
        runOrder: armPos + 1,
        primaryModel: arm.primaryModel,
        escalationModel: arm.escalationModel,
        cacheIsolationId: sha256Hex(JSON.stringify([resolvedProtocolId, seed, task.taskId, arm.armId, 'cache'])),
        workdirIsolationId: sha256Hex(JSON.stringify([resolvedProtocolId, seed, task.taskId, arm.armId, 'workdir'])),
      })),
    };
  });

  const windowIsolationChecklist = buildWindowIsolationChecklist(validatedVendor, window);

  const planBody = {
    schemaVersion: 1,
    planKind: 'same-vendor-ablation-plan',
    executionTarget: 'Z-window-1-exclusive',
    vendor: validatedVendor,
    mode,
    suite: Array.isArray(tasks) ? 'custom' : suite,
    manifest,
    manifestDigest: manifest.manifestDigest,
    arms,
    armSchedules,
    windowIsolationChecklist,
  };

  return {
    ...planBody,
    ablationPlanDigest: computeCanonicalSha256(planBody),
  };
}

function intervalsOverlap(aStart, aEnd, bStart, bEnd) {
  return aStart <= bEnd && bStart <= aEnd;
}

export function checkWindowContamination(summary, options = {}) {
  const blockingReasons = [];
  if (!summary || typeof summary !== 'object' || Array.isArray(summary)) {
    return {
      comparableReady: false,
      checks: {
        crossVendorContamination: { passed: false, value: null, expected: 0 },
        freeCreditsUsed: { passed: false, value: null, expected: 0 },
        windowOverlap: { passed: false, value: null, expected: false },
        missingUsageCount: { passed: false, value: null, expected: 0 },
      },
      metrics: {
        crossVendorContamination: null,
        freeCreditsUsed: null,
        windowOverlap: null,
        missingUsageCount: null,
      },
      blockingReasons: ['invalid_summary_object'],
    };
  }

  const calls = Array.isArray(summary.calls) ? summary.calls : null;
  const expectedVendorId = options.expectedVendorId ?? summary.vendorId ?? null;
  const expectedHost = options.expectedHost ? String(options.expectedHost).toLowerCase() : null;
  const allowedModels = Array.isArray(options.allowedModels) ? new Set(options.allowedModels) : null;

  // 1. crossVendorContamination === 0
  let derivedCrossVendor = 0;
  if (calls) {
    for (const c of calls) {
      if (!c || typeof c !== 'object') {
        derivedCrossVendor += 1;
        continue;
      }
      const cVendor = c.vendorId ?? c.vendor;
      if (expectedVendorId && cVendor && cVendor !== expectedVendorId) {
        derivedCrossVendor += 1;
        continue;
      }
      const cHost = c.baseUrlHost ?? c.host;
      if (expectedHost && cHost && String(cHost).toLowerCase() !== expectedHost) {
        derivedCrossVendor += 1;
        continue;
      }
      if (allowedModels && c.model && !allowedModels.has(c.model)) {
        derivedCrossVendor += 1;
      }
    }
  }

  const hasExplicitCross = summary.crossVendorContamination !== undefined && summary.crossVendorContamination !== null;
  let crossValue = null;
  let crossPassed = false;
  if (hasExplicitCross) {
    if (!Number.isSafeInteger(summary.crossVendorContamination) || summary.crossVendorContamination < 0) {
      blockingReasons.push('invalid_metric:crossVendorContamination');
    } else {
      crossValue = Math.max(summary.crossVendorContamination, calls ? derivedCrossVendor : 0);
      crossPassed = crossValue === 0;
      if (!crossPassed) blockingReasons.push(`cross_vendor_contamination:${crossValue}`);
    }
  } else if (calls) {
    crossValue = derivedCrossVendor;
    crossPassed = crossValue === 0;
    if (!crossPassed) blockingReasons.push(`cross_vendor_contamination:${crossValue}`);
  } else {
    blockingReasons.push('missing_metric:crossVendorContamination');
  }

  // 2. freeCreditsUsed === 0
  let derivedFreeCredits = 0;
  if (typeof summary.creditsAppliedMinor === 'number' && summary.creditsAppliedMinor > 0) {
    derivedFreeCredits += summary.creditsAppliedMinor;
  }
  if (calls) {
    for (const c of calls) {
      if (!c || typeof c !== 'object') continue;
      if (c.costTier === 'free_pool' || c.billingSource === 'local_free') {
        derivedFreeCredits += 1;
      }
      if (typeof c.freeCreditMinor === 'number' && c.freeCreditMinor > 0) {
        derivedFreeCredits += c.freeCreditMinor;
      }
      if (typeof c.promoCreditMinor === 'number' && c.promoCreditMinor > 0) {
        derivedFreeCredits += c.promoCreditMinor;
      }
      if (c.couponApplied === true) {
        derivedFreeCredits += 1;
      }
    }
  }

  const hasExplicitFree = summary.freeCreditsUsed !== undefined && summary.freeCreditsUsed !== null;
  let freeValue = null;
  let freePassed = false;
  if (hasExplicitFree) {
    if (typeof summary.freeCreditsUsed !== 'number' || !Number.isFinite(summary.freeCreditsUsed) || summary.freeCreditsUsed < 0) {
      blockingReasons.push('invalid_metric:freeCreditsUsed');
    } else {
      freeValue = Math.max(summary.freeCreditsUsed, derivedFreeCredits);
      freePassed = freeValue === 0;
      if (!freePassed) blockingReasons.push(`free_credits_used:${freeValue}`);
    }
  } else if (calls || summary.creditsAppliedMinor !== undefined) {
    freeValue = derivedFreeCredits;
    freePassed = freeValue === 0;
    if (!freePassed) blockingReasons.push(`free_credits_used:${freeValue}`);
  } else {
    blockingReasons.push('missing_metric:freeCreditsUsed');
  }

  // 3. windowOverlap === false
  let derivedOverlap = false;
  if (typeof summary.concurrentRuns === 'number' && summary.concurrentRuns > 0) {
    derivedOverlap = true;
  }
  const winStartMs = summary.windowStartUtc ? Date.parse(summary.windowStartUtc) : NaN;
  const winEndMs = summary.windowEndUtc ? Date.parse(summary.windowEndUtc) : NaN;
  if (Number.isFinite(winStartMs) && Number.isFinite(winEndMs)) {
    if (Array.isArray(summary.otherWindows)) {
      for (const other of summary.otherWindows) {
        const os = other?.startUtc ? Date.parse(other.startUtc) : NaN;
        const oe = other?.endUtc ? Date.parse(other.endUtc) : NaN;
        if (Number.isFinite(os) && Number.isFinite(oe) && intervalsOverlap(winStartMs, winEndMs, os, oe)) {
          derivedOverlap = true;
        }
      }
    }
    if (calls) {
      for (const c of calls) {
        if (!c?.timestampUtc) continue;
        const ts = Date.parse(c.timestampUtc);
        if (!Number.isFinite(ts) || ts < winStartMs || ts > winEndMs) {
          derivedOverlap = true;
        }
      }
    }
  }

  const hasExplicitOverlap = summary.windowOverlap !== undefined && summary.windowOverlap !== null;
  let overlapValue = null;
  let overlapPassed = false;
  if (hasExplicitOverlap) {
    if (typeof summary.windowOverlap !== 'boolean') {
      blockingReasons.push('invalid_metric:windowOverlap');
    } else {
      overlapValue = summary.windowOverlap || derivedOverlap;
      overlapPassed = overlapValue === false;
      if (!overlapPassed) blockingReasons.push('window_overlap_detected');
    }
  } else {
    blockingReasons.push('missing_metric:windowOverlap');
  }

  // 4. missingUsageCount === 0
  let derivedMissingUsage = 0;
  if (calls) {
    for (const c of calls) {
      const p = c?.promptTokens ?? c?.usage?.promptTokens;
      const o = c?.completionTokens ?? c?.usage?.completionTokens;
      if (!Number.isSafeInteger(p) || p < 0 || !Number.isSafeInteger(o) || o < 0) {
        derivedMissingUsage += 1;
      }
    }
  }

  const hasExplicitMissing = summary.missingUsageCount !== undefined && summary.missingUsageCount !== null;
  let missingValue = null;
  let missingPassed = false;
  if (hasExplicitMissing) {
    if (!Number.isSafeInteger(summary.missingUsageCount) || summary.missingUsageCount < 0) {
      blockingReasons.push('invalid_metric:missingUsageCount');
    } else {
      missingValue = Math.max(summary.missingUsageCount, calls ? derivedMissingUsage : 0);
      missingPassed = missingValue === 0;
      if (!missingPassed) blockingReasons.push(`missing_usage_count:${missingValue}`);
    }
  } else if (calls) {
    missingValue = derivedMissingUsage;
    missingPassed = missingValue === 0;
    if (!missingPassed) blockingReasons.push(`missing_usage_count:${missingValue}`);
  } else {
    blockingReasons.push('missing_metric:missingUsageCount');
  }

  return {
    comparableReady: blockingReasons.length === 0,
    checks: {
      crossVendorContamination: { passed: crossPassed, value: crossValue, expected: 0 },
      freeCreditsUsed: { passed: freePassed, value: freeValue, expected: 0 },
      windowOverlap: { passed: overlapPassed, value: overlapValue, expected: false },
      missingUsageCount: { passed: missingPassed, value: missingValue, expected: 0 },
    },
    metrics: {
      crossVendorContamination: crossValue,
      freeCreditsUsed: freeValue,
      windowOverlap: overlapValue,
      missingUsageCount: missingValue,
    },
    blockingReasons,
  };
}

function buildEmptyAuditSide(manifest, strategy, sideKey) {
  return {
    strategy,
    origin: 'observed',
    tasks: manifest.tasks.map(mt => {
      const sideMeta = mt[sideKey];
      return {
        taskId: mt.taskId,
        summary: mt.summary,
        inputDigest: mt.inputDigest,
        baseline: mt.baseline,
        version: mt.version,
        window: mt.window,
        budget: mt.budget,
        budgetUnit: mt.budgetUnit,
        standard: mt.verifier,
        verifier: mt.verifier,
        timeoutMs: mt.timeoutMs,
        maxRetries: mt.maxRetries,
        split: mt.split,
        orderRank: mt.orderRank,
        runOrder: sideMeta.runOrder,
        cacheIsolationId: sideMeta.cacheIsolationId,
        workdirIsolationId: sideMeta.workdirIsolationId,
      };
    }),
    receipts: [],
    verdicts: [],
    bills: [],
    rework: [],
  };
}

export function buildObservedPlanTemplate(plan) {
  if (!plan || !plan.manifest || !Array.isArray(plan.arms)) {
    throw new Error('Invalid ablation plan passed to buildObservedPlanTemplate');
  }
  const control = buildEmptyAuditSide(plan.manifest, plan.manifest.controlStrategy, 'control');
  const treatment = buildEmptyAuditSide(plan.manifest, plan.manifest.treatmentStrategy, 'treatment');

  const arms = plan.arms.map(arm => ({
    armId: arm.armId,
    strategy: arm.strategy,
    origin: 'observed',
    vendorId: arm.vendorId,
    primaryModel: arm.primaryModel,
    escalationModel: arm.escalationModel,
    tasks: plan.armSchedules.map(sched => {
      const entry = sched.arms.find(x => x.armId === arm.armId);
      const manifestTask = plan.manifest.tasks.find(mt => mt.taskId === sched.taskId);
      return {
        taskId: sched.taskId,
        summary: manifestTask.summary,
        inputDigest: manifestTask.inputDigest,
        baseline: manifestTask.baseline,
        version: manifestTask.version,
        window: manifestTask.window,
        budget: manifestTask.budget,
        budgetUnit: manifestTask.budgetUnit,
        standard: manifestTask.verifier,
        verifier: manifestTask.verifier,
        timeoutMs: manifestTask.timeoutMs,
        maxRetries: manifestTask.maxRetries,
        split: manifestTask.split,
        orderRank: manifestTask.orderRank,
        runOrder: entry.runOrder,
        cacheIsolationId: entry.cacheIsolationId,
        workdirIsolationId: entry.workdirIsolationId,
      };
    }),
    receipts: [],
    verdicts: [],
    bills: [],
    rework: [],
  }));

  return {
    schemaVersion: 1,
    templateKind: 'observed-ablation-plan-template',
    windowExecutionTarget: 'Z-window-1-exclusive',
    vendor: plan.vendor,
    mode: plan.mode,
    manifestDigest: plan.manifest.manifestDigest,
    ablationPlanDigest: plan.ablationPlanDigest,
    windowIsolationChecklist: plan.windowIsolationChecklist,
    manifest: plan.manifest,
    control,
    treatment,
    arms,
    _instructions:
      'Populate receipts, verdicts, and finalized confirmed invoice bills only after Z Window 1 executes and clears checkWindowContamination(). Pass template.control, template.treatment, and { manifest: template.manifest } to scripts/cost-audit/audit.mjs.',
  };
}

export function assertTemplateHasNoFabricatedBilling(template) {
  const groups = [
    ['control', template.control],
    ['treatment', template.treatment],
    ...(Array.isArray(template.arms) ? template.arms.map(a => [`arm:${a.armId}`, a]) : []),
  ];
  for (const [label, group] of groups) {
    if (!group || typeof group !== 'object') {
      throw new Error(`Missing group ${label} in template`);
    }
    for (const key of ['receipts', 'verdicts', 'bills', 'rework']) {
      if (!Array.isArray(group[key]) || group[key].length !== 0) {
        throw new Error(`Template ${label}.${key} must be empty (no fabricated data allowed)`);
      }
    }
  }
  const report = audit(template.control, template.treatment, { manifest: template.manifest });
  if (report.protocol?.manifestVerified !== true) {
    throw new Error('Template failed audit.mjs manifest verification');
  }
  if (report.comparable !== false) {
    throw new Error('Empty template must not report comparable=true');
  }
  if (report.conclusion?.savingsClaimAllowed !== false) {
    throw new Error('Empty template must not allow savings claims');
  }
  return report;
}

function parseCliArgs(argv) {
  const opts = {};
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (!arg.startsWith('--')) continue;
    const key = arg.slice(2);
    const val = argv[i + 1];
    if (val === undefined || val.startsWith('--')) {
      throw new Error(`Missing value for --${key}`);
    }
    opts[key] = val;
    i += 1;
  }
  return opts;
}

function loadVendorArg(raw) {
  if (!raw) return 'deepseek-official';
  if (VENDOR_PRESETS[raw]) return raw;
  return JSON.parse(readFileSync(raw, 'utf8'));
}

if (import.meta.main) {
  try {
    const opts = parseCliArgs(process.argv.slice(2));
    if (opts['check-window']) {
      const summary = JSON.parse(readFileSync(opts['check-window'], 'utf8'));
      const result = checkWindowContamination(summary, {
        expectedVendorId: opts['expected-vendor'] ?? undefined,
        expectedHost: opts['expected-host'] ?? undefined,
      });
      console.log(JSON.stringify(result, null, 2));
      if (!result.comparableReady) process.exitCode = 1;
    } else {
      const plan = buildVendorAblationPlan({
        vendor: loadVendorArg(opts.vendor),
        mode: opts.mode ?? '4-arm',
        suite: opts.suite ?? 'long-horizon',
        window: opts.window ?? '2026-12-27T00:00:00Z/2026-12-27T23:59:59Z',
        seed: opts.seed ?? 'window1-ablation-seed-20261227',
        baselineSha: opts.baseline ?? '56df4c667b119c5d39ae3ac06d8d41728a61c4b3',
      });
      const template = buildObservedPlanTemplate(plan);
      assertTemplateHasNoFabricatedBilling(template);

      if (opts['out-dir']) {
        mkdirSync(opts['out-dir'], { recursive: true });
        const planPath = path.join(opts['out-dir'], 'ablation-plan.json');
        const templatePath = path.join(opts['out-dir'], 'observed-plan.template.json');
        writeFileSync(planPath, JSON.stringify(plan, null, 2) + '\n', 'utf8');
        writeFileSync(templatePath, JSON.stringify(template, null, 2) + '\n', 'utf8');
        console.log(
          JSON.stringify(
            {
              ok: true,
              vendorId: plan.vendor.vendorId,
              mode: plan.mode,
              taskCount: plan.manifest.tasks.length,
              armCount: plan.arms.length,
              manifestDigest: plan.manifest.manifestDigest,
              ablationPlanDigest: plan.ablationPlanDigest,
              planPath,
              templatePath,
            },
            null,
            2,
          ),
        );
      } else {
        console.log(JSON.stringify(template, null, 2));
      }
    }
  } catch (err) {
    console.error(err.message);
    process.exitCode = 1;
  }
}
