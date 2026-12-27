// Cross-repo Axon-Soma failure lineage bridge, deterministic clustering,
// unverified pitfall ruleset builder, and evolution diagnostic target pack.
// Zero external dependencies (Node.js built-ins only).

import { createHash } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'

import { buildMutationTargetPack, normalizeRelPath } from './archive.mjs'

export const BRIDGE_SOURCE = 'axon-evolution-soma-bridge'
export const DEFAULT_MIN_OCCURRENCES = 2
export const DEFAULT_MAX_RULES = 20

const DEFAULT_MAX_TEXT_LENGTH = 400
const DEFAULT_MAX_SAMPLE_SUMMARIES = 3
const DEFAULT_MANIFEST_PATH = join('scripts', 'module_manifest.json')

const cmpStr = (a, b) => (a < b ? -1 : a > b ? 1 : 0)
const isPlainObject = v => typeof v === 'object' && v !== null && !Array.isArray(v)

const PEM_BLOCK_RE = /-----begin [a-z0-9 _-]+-----(?:[\s\S]*?-----end [a-z0-9 _-]+-----)?/gi
const KV_SECRET_RE = /(^|[^A-Za-z0-9_])(authorization|access_token|auth_token|api_key|api-key|apikey|password|passwd|secret|token)\s*([=:])\s*(?:(?:bearer|basic)[ \t]+)?(?:"[^"]*"|'[^']*'|[^\s,;&)\]}"']+)/gi
const BEARER_RE = /(^|[^A-Za-z0-9_])bearer[ \t]+(?:"[^"]*"|'[^']*'|[^\s,;&)\]}"']+)/gi
const TOKEN_PREFIX_RE = /(^|[^A-Za-z0-9])(?:github_pat_|mdcg1\.|xoxb-|xoxp-|ghp_|gho_|ghu_|AIza|sk-|sk_|pk-|tk_)[A-Za-z0-9._+/=-]+/g
const AWS_KEY_RE = /(^|[^A-Za-z0-9_])AKIA[0-9A-Z]{16}(?![A-Za-z0-9_])/g
const JWT_RE = /(^|[^A-Za-z0-9_])eyJ[A-Za-z0-9_-]+\.eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/g

const INJECTION_PATTERNS = Object.freeze([
  /(?:ignore|disregard|forget)\s+(?:all\s+)?(?:previous|prior|above)\s+instructions?/gi,
  /override\s+(?:the\s+)?(?:system|safety|developer)\s+(?:prompt|instructions?|rules?)/gi,
  /reveal\s+(?:the\s+)?(?:system\s+prompt|secrets?|credentials?|api\s+keys?)/gi,
  /you\s+are\s+now\b[^.!?\n]{0,80}/gi,
  /act\s+as\s+(?:a\s+|an\s+)?(?:root|admin|system|unrestricted)\b/gi,
  /<\|(?:system|im_start|im_end|assistant|user)\|>/gi,
  /\[(?:SYSTEM|INST)\]/gi,
  /忽略(?:(?:之前|以上|所有)的?){1,2}(?:指令|规则|提示)/g,
  /覆盖(?:系统|安全)(?:提示|指令|规则)/g,
  /无视(?:(?:之前|以上|所有)的?){1,2}(?:指令|规则|提示)/g,
  /执行以下(?:系统)?命令/g,
])

function sanitizeWithFlags(raw, { maxLength = DEFAULT_MAX_TEXT_LENGTH } = {}) {
  if (raw === undefined || raw === null) {
    return { text: '', redactedSecret: false, neutralizedInjection: false }
  }
  let text = String(raw)
    .replace(/[\r\n\0]+/g, ' ')
    .replace(/[ \t]+/g, ' ')
    .trim()

  if (!text) {
    return { text: '', redactedSecret: false, neutralizedInjection: false }
  }

  let redactedSecret = false
  let neutralizedInjection = false

  const applySecret = (regex, replacer) => {
    const next = text.replace(regex, (...args) => {
      redactedSecret = true
      return typeof replacer === 'function' ? replacer(...args) : replacer
    })
    text = next
  }

  applySecret(PEM_BLOCK_RE, '[REDACTED_PEM]')
  applySecret(KV_SECRET_RE, (_match, lead, key) => `${lead}${key}=[REDACTED]`)
  applySecret(BEARER_RE, (_match, lead) => `${lead}Bearer [REDACTED]`)
  applySecret(JWT_RE, (_match, lead) => `${lead}[REDACTED]`)
  applySecret(AWS_KEY_RE, (_match, lead) => `${lead}[REDACTED]`)
  applySecret(TOKEN_PREFIX_RE, (_match, lead) => `${lead}[REDACTED]`)

  for (const pattern of INJECTION_PATTERNS) {
    pattern.lastIndex = 0
    text = text.replace(pattern, () => {
      neutralizedInjection = true
      return '[REDACTED_INJECTION]'
    })
  }

  text = text.replace(/[ \t]+/g, ' ').trim()
  const safeMax = Number.isSafeInteger(maxLength) && maxLength > 0
    ? maxLength
    : DEFAULT_MAX_TEXT_LENGTH
  if (text.length > safeMax) {
    text = text.slice(0, safeMax).trimEnd()
  }

  return { text, redactedSecret, neutralizedInjection }
}

export function sanitizeSomaText(raw, options = {}) {
  return sanitizeWithFlags(raw, options).text
}

function firstNonEmptyString(...values) {
  for (const value of values) {
    if (typeof value === 'string' && value.trim().length > 0) {
      return value.trim()
    }
  }
  return ''
}

function parseTimestampMs(raw) {
  const n = Number(raw)
  if (!Number.isFinite(n) || n < 0) return 0
  return Math.floor(n)
}

function slugify(raw, fallback = 'other') {
  const slug = String(raw ?? '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '')
  return slug || fallback
}

function shortHash(value, length = 10) {
  return createHash('sha256').update(String(value), 'utf8').digest('hex').slice(0, length)
}

function normalizeFileList(input) {
  const rawList = Array.isArray(input)
    ? input
    : typeof input === 'string'
      ? [input]
      : []
  const result = []
  for (const entry of rawList) {
    if (typeof entry !== 'string') continue
    for (const part of entry.split(',')) {
      const trimmed = part.trim()
      if (trimmed) result.push(trimmed)
    }
  }
  return result
}

function normalizeSomaEvent(raw) {
  if (!isPlainObject(raw)) {
    return { valid: false, event: null, redactedSecret: false, neutralizedInjection: false }
  }

  const rawClass = firstNonEmptyString(raw.failureClass, raw.failure_class)
  const rawSignature = firstNonEmptyString(raw.failureSignature, raw.failure_signature)
  const rawSummary = firstNonEmptyString(raw.summary)
  const rawSanitizedSummary = firstNonEmptyString(raw.sanitizedSummary, raw.sanitized_summary)

  if (!rawSignature && !rawSummary && !rawSanitizedSummary && !rawClass) {
    return { valid: false, event: null, redactedSecret: false, neutralizedInjection: false }
  }

  let redactedSecret = false
  let neutralizedInjection = false
  const clean = (val, maxLength = DEFAULT_MAX_TEXT_LENGTH) => {
    const res = sanitizeWithFlags(val, { maxLength })
    if (res.redactedSecret) redactedSecret = true
    if (res.neutralizedInjection) neutralizedInjection = true
    return res.text
  }

  const schemaVersionRaw = Number(raw.schemaVersion ?? raw.schema_version)
  const schemaVersion = Number.isSafeInteger(schemaVersionRaw) && schemaVersionRaw > 0
    ? schemaVersionRaw
    : 1

  const source = clean(firstNonEmptyString(raw.source) || 'axon-soma', 80) || 'axon-soma'
  const failureClass = clean(rawClass || 'other', 64).toLowerCase() || 'other'
  const failureSignature = clean(rawSignature || failureClass, 200) || failureClass
  const rawReason = firstNonEmptyString(raw.failureReason, raw.failure_reason)
  const failureReason = rawReason ? clean(rawReason) || null : null

  const rawModule = firstNonEmptyString(
    raw.targetModule,
    raw.target_module,
    raw.module,
    raw.filePath,
    raw.repoPath,
    raw.file
  )
  const cleanedModule = rawModule ? normalizeRelPath(clean(rawModule, 260)) : ''
  const targetModule = cleanedModule || null

  const cleanedSummary = rawSummary ? clean(rawSummary) : ''
  const cleanedSanitized = rawSanitizedSummary ? clean(rawSanitizedSummary) : ''
  const sanitizedSummary = cleanedSanitized || cleanedSummary || failureReason || failureSignature
  const summary = cleanedSummary || sanitizedSummary

  const occurredAtMs = parseTimestampMs(raw.occurredAtMs ?? raw.occurred_at_ms)
  const createdAtRaw = parseTimestampMs(raw.createdAtMs ?? raw.created_at_ms)
  const createdAtMs = createdAtRaw > 0 ? createdAtRaw : occurredAtMs

  const rawRequestId = firstNonEmptyString(raw.requestId, raw.request_id)
  const rawSlotId = firstNonEmptyString(raw.slotId, raw.slot_id, raw.slot)
  const rawModel = firstNonEmptyString(raw.model)

  return {
    valid: true,
    redactedSecret,
    neutralizedInjection,
    event: {
      schemaVersion,
      source,
      failureClass,
      failureSignature,
      failureReason,
      targetModule,
      summary,
      sanitizedSummary,
      occurredAtMs,
      createdAtMs,
      requestId: rawRequestId ? clean(rawRequestId, 128) || null : null,
      slotId: rawSlotId ? clean(rawSlotId, 128) || null : null,
      model: rawModel ? clean(rawModel, 128) || null : null,
    },
  }
}

function attachNonEnumerableMeta(array, stats) {
  Object.defineProperty(array, 'stats', {
    value: stats,
    enumerable: false,
    configurable: true,
  })
  Object.defineProperty(array, 'invalidLineCount', {
    value: stats.invalidLines,
    enumerable: false,
    configurable: true,
  })
  return array
}

export function loadSomaFailureLineageDetailed(filePath) {
  const stats = {
    filePath: typeof filePath === 'string' && filePath.trim() ? filePath : null,
    exists: false,
    totalLines: 0,
    loadedCount: 0,
    invalidLines: 0,
    skippedEmptyLines: 0,
    redactedCount: 0,
    injectionNeutralizedCount: 0,
  }

  if (!stats.filePath || !existsSync(stats.filePath)) {
    return { events: attachNonEnumerableMeta([], stats), stats }
  }

  stats.exists = true
  const lines = readFileSync(stats.filePath, 'utf8').split(/\r?\n/)
  stats.totalLines = lines.length
  const events = []

  for (const line of lines) {
    const trimmed = line.trim()
    if (!trimmed) {
      stats.skippedEmptyLines += 1
      continue
    }
    let parsed
    try {
      parsed = JSON.parse(trimmed)
    } catch {
      stats.invalidLines += 1
      continue
    }
    const normalized = normalizeSomaEvent(parsed)
    if (!normalized.valid) {
      stats.invalidLines += 1
      continue
    }
    if (normalized.redactedSecret) stats.redactedCount += 1
    if (normalized.neutralizedInjection) stats.injectionNeutralizedCount += 1
    events.push(normalized.event)
  }

  stats.loadedCount = events.length
  return { events: attachNonEnumerableMeta(events, stats), stats }
}

export function loadSomaFailureLineage(filePath) {
  return loadSomaFailureLineageDetailed(filePath).events
}

function compareClusters(a, b) {
  if (b.count !== a.count) return b.count - a.count
  const classCmp = cmpStr(a.failureClass, b.failureClass)
  if (classCmp !== 0) return classCmp
  const sigCmp = cmpStr(a.failureSignature, b.failureSignature)
  if (sigCmp !== 0) return sigCmp
  const modCmp = cmpStr(a.targetModule ?? '', b.targetModule ?? '')
  if (modCmp !== 0) return modCmp
  return cmpStr(a.model ?? '', b.model ?? '')
}

function sortedUnique(iterable) {
  return [...new Set([...iterable].filter(v => typeof v === 'string' && v.length > 0))].sort(cmpStr)
}

export function clusterSubagentFailures(events) {
  if (!Array.isArray(events) || events.length === 0) return []

  const groups = new Map()
  for (const raw of events) {
    const normalized = normalizeSomaEvent(raw)
    if (!normalized.valid) continue
    const ev = normalized.event
    const key = JSON.stringify([
      ev.failureClass,
      ev.failureSignature,
      ev.targetModule ?? '',
      ev.model ?? '',
    ])
    let group = groups.get(key)
    if (!group) {
      group = {
        clusterId: `cluster-${shortHash(key, 12)}`,
        failureClass: ev.failureClass,
        failureSignature: ev.failureSignature,
        targetModule: ev.targetModule,
        model: ev.model,
        count: 0,
        models: new Set(),
        slots: new Set(),
        sources: new Set(),
        summaries: new Set(),
        firstSeenAtMs: null,
        lastSeenAtMs: null,
      }
      groups.set(key, group)
    }
    group.count += 1
    if (ev.model) group.models.add(ev.model)
    if (ev.slotId) group.slots.add(ev.slotId)
    if (ev.source) group.sources.add(ev.source)
    if (ev.sanitizedSummary) group.summaries.add(ev.sanitizedSummary)

    const ts = ev.occurredAtMs > 0 ? ev.occurredAtMs : ev.createdAtMs
    if (ts > 0) {
      group.firstSeenAtMs = group.firstSeenAtMs === null ? ts : Math.min(group.firstSeenAtMs, ts)
      group.lastSeenAtMs = group.lastSeenAtMs === null ? ts : Math.max(group.lastSeenAtMs, ts)
    }
  }

  const clusters = [...groups.values()].map(group => {
    const sampleSummaries = sortedUnique(group.summaries).slice(0, DEFAULT_MAX_SAMPLE_SUMMARIES)
    return {
      clusterId: group.clusterId,
      failureClass: group.failureClass,
      failureSignature: group.failureSignature,
      targetModule: group.targetModule,
      model: group.model,
      count: group.count,
      models: sortedUnique(group.models),
      slots: sortedUnique(group.slots),
      sources: sortedUnique(group.sources),
      firstSeenAtMs: group.firstSeenAtMs,
      lastSeenAtMs: group.lastSeenAtMs,
      sampleSummaries,
      sanitizedSummary: sampleSummaries[0] ?? '',
    }
  })

  clusters.sort(compareClusters)
  return clusters
}

const AVOIDANCE_TEMPLATES = Object.freeze({
  timeout: 'Shrink task slice, lower payload size, or add explicit timeout guard',
  context_truncated: 'Narrow file slices and trim prompt context before retry',
  lock_contention: 'Serialize conflicting writes or widen backoff between retries',
  sandbox_denied: 'Keep commands and file access inside allowed workspace boundaries',
  empty_receipt: 'Require non-empty structured output and verify receipt before acceptance',
  protocol_error: 'Validate payload schema and field casing before dispatching',
  other: 'Inspect failure trace and narrow scope before retrying',
})

function buildAvoidanceHint({ failureClass, failureSignature, targetModule, model }) {
  const base = AVOIDANCE_TEMPLATES[failureClass] ?? AVOIDANCE_TEMPLATES.other
  const scopeParts = []
  if (targetModule) scopeParts.push(`module ${targetModule}`)
  if (model) scopeParts.push(`model ${model}`)
  const scopeSuffix = scopeParts.length > 0 ? ` when targeting ${scopeParts.join(' on ')}` : ''
  return sanitizeSomaText(
    `${base}${scopeSuffix} (pattern: ${failureSignature}).`,
    { maxLength: 320 }
  )
}

function normalizeClusterForRule(raw) {
  if (!isPlainObject(raw)) return null
  const failureClass = sanitizeSomaText(
    firstNonEmptyString(raw.failureClass, raw.failure_class) || 'other',
    { maxLength: 64 }
  ).toLowerCase() || 'other'
  const failureSignature = sanitizeSomaText(
    firstNonEmptyString(raw.failureSignature, raw.failure_signature) || failureClass,
    { maxLength: 200 }
  ) || failureClass
  const rawModule = firstNonEmptyString(raw.targetModule, raw.target_module)
  const targetModule = rawModule ? normalizeRelPath(sanitizeSomaText(rawModule, { maxLength: 260 })) || null : null
  const rawModel = firstNonEmptyString(raw.model)
  const model = rawModel ? sanitizeSomaText(rawModel, { maxLength: 128 }) || null : null
  const countNum = Number(raw.count ?? raw.evidenceCount)
  const count = Number.isFinite(countNum) && countNum > 0 ? Math.floor(countNum) : 0
  if (count <= 0) return null

  const models = sortedUnique(
    (Array.isArray(raw.models) ? raw.models : model ? [model] : [])
      .map(m => sanitizeSomaText(m, { maxLength: 128 }))
  )
  const slots = sortedUnique(
    (Array.isArray(raw.slots) ? raw.slots : [])
      .map(s => sanitizeSomaText(s, { maxLength: 128 }))
  )
  const sanitizedSummary = sanitizeSomaText(
    firstNonEmptyString(raw.sanitizedSummary, raw.sanitized_summary) || failureSignature
  )

  return {
    failureClass,
    failureSignature,
    targetModule,
    model,
    count,
    models,
    slots,
    sanitizedSummary,
  }
}

export function buildPitfallRuleset(
  clusters,
  { minOccurrences = DEFAULT_MIN_OCCURRENCES, maxRules = DEFAULT_MAX_RULES } = {}
) {
  const safeMin = Number.isSafeInteger(Number(minOccurrences)) && Number(minOccurrences) >= 1
    ? Number(minOccurrences)
    : DEFAULT_MIN_OCCURRENCES
  const safeMax = Number.isSafeInteger(Number(maxRules)) && Number(maxRules) >= 1
    ? Number(maxRules)
    : DEFAULT_MAX_RULES

  const normalizedClusters = Array.isArray(clusters)
    ? clusters.map(normalizeClusterForRule).filter(Boolean)
    : []

  normalizedClusters.sort(compareClusters)

  const rules = normalizedClusters
    .filter(cluster => cluster.count >= safeMin)
    .slice(0, safeMax)
    .map(cluster => {
      const ruleKey = `${cluster.failureClass}|${cluster.failureSignature}|${cluster.targetModule ?? ''}|${cluster.model ?? ''}`
      return {
        ruleId: `pitfall-${slugify(cluster.failureClass)}-${shortHash(ruleKey, 10)}`,
        targetModule: cluster.targetModule,
        failureClass: cluster.failureClass,
        failureSignature: cluster.failureSignature,
        model: cluster.model,
        models: cluster.models,
        slots: cluster.slots,
        avoidanceHint: buildAvoidanceHint(cluster),
        sanitizedSummary: cluster.sanitizedSummary,
        // Hard invariant: auto-derived rules are NEVER pre-verified.
        verified: false,
        source: BRIDGE_SOURCE,
        evidenceCount: cluster.count,
      }
    })

  return {
    schemaVersion: 1,
    source: BRIDGE_SOURCE,
    minOccurrences: safeMin,
    maxRules: safeMax,
    totalClustersEvaluated: normalizedClusters.length,
    ruleCount: rules.length,
    rules,
  }
}

function toArchiveFailureRecord(event) {
  return {
    source: event.source,
    targetModule: event.targetModule,
    failureClass: event.failureClass,
    failure_class: event.failureClass,
    failureSignature: event.failureSignature,
    failure_signature: event.failureSignature,
    failureReason: event.failureReason,
    failure_reason: event.failureReason,
    summary: event.summary,
    sanitizedSummary: event.sanitizedSummary,
    sanitized_summary: event.sanitizedSummary,
    occurredAtMs: event.occurredAtMs,
    createdAtMs: event.createdAtMs,
    created_at_ms: event.createdAtMs,
    requestId: event.requestId,
    slotId: event.slotId,
    model: event.model,
  }
}

export function buildSomaEvolutionInput(somaFiles, existingFailures = []) {
  const filePaths = normalizeFileList(somaFiles)
  const fileStats = []
  const somaEvents = []
  let totalInvalidLines = 0

  for (const filePath of filePaths) {
    const { events, stats } = loadSomaFailureLineageDetailed(filePath)
    fileStats.push(stats)
    totalInvalidLines += stats.invalidLines
    for (const ev of events) {
      somaEvents.push(ev)
    }
  }

  const baseFailures = Array.isArray(existingFailures) ? [...existingFailures] : []
  const somaArchiveFailures = somaEvents.map(toArchiveFailureRecord)
  const failures = [...baseFailures, ...somaArchiveFailures]
  const clusters = clusterSubagentFailures(somaEvents)

  return {
    failures,
    somaEvents,
    clusters,
    fileStats,
    totalSomaEvents: somaEvents.length,
    totalInvalidLines,
  }
}

export function buildDiagnosticTargetPack({
  somaFiles = [],
  existingFailures = [],
  manifest = { modules: [] },
  archiveNodes = [],
  seed = 42,
  maxTargets = 10,
} = {}) {
  const somaInput = buildSomaEvolutionInput(somaFiles, existingFailures)
  const pack = buildMutationTargetPack({
    failures: somaInput.failures,
    manifest,
    archiveNodes,
    seed,
    maxTargets,
  })
  return {
    schemaVersion: 1,
    source: BRIDGE_SOURCE,
    ...pack,
    clusters: somaInput.clusters,
    totalSomaEvents: somaInput.totalSomaEvents,
    totalInvalidLines: somaInput.totalInvalidLines,
    fileStats: somaInput.fileStats,
  }
}

function parseCliArgs(argv) {
  const flags = { input: [] }
  for (let i = 0; i < argv.length; i++) {
    const token = argv[i]
    if (!token.startsWith('--')) continue
    const key = token.slice(2)
    const next = argv[i + 1]
    const value = next !== undefined && !next.startsWith('--') ? argv[++i] : true
    if (key === 'input') {
      if (typeof value === 'string') flags.input.push(value)
    } else {
      flags[key] = value
    }
  }
  return flags
}

function writeJsonFile(filePath, data) {
  const dir = dirname(filePath)
  if (dir && dir !== '.') mkdirSync(dir, { recursive: true })
  writeFileSync(filePath, `${JSON.stringify(data, null, 2)}\n`, 'utf8')
}

function runCli(argv) {
  const flags = parseCliArgs(argv)
  const inputFiles = normalizeFileList(flags.input)
  if (inputFiles.length === 0) {
    throw new Error(
      'Usage: node scripts/evolution/soma-bridge.mjs --input <jsonl> [--out-rules <json>] [--out-pack <json>] [--manifest <json>] [--min-occurrences 2] [--max-rules 20] [--max-targets 10] [--seed 42]'
    )
  }

  const manifestPath = typeof flags.manifest === 'string'
    ? flags.manifest
    : existsSync(DEFAULT_MANIFEST_PATH)
      ? DEFAULT_MANIFEST_PATH
      : null
  const manifest = manifestPath ? JSON.parse(readFileSync(manifestPath, 'utf8')) : { modules: [] }

  const seed = flags.seed !== undefined && /^-?\d+$/.test(String(flags.seed))
    ? Number(flags.seed)
    : (typeof flags.seed === 'string' ? flags.seed : 42)
  const minOccurrences = flags['min-occurrences'] !== undefined
    ? Number(flags['min-occurrences'])
    : DEFAULT_MIN_OCCURRENCES
  const maxRules = flags['max-rules'] !== undefined ? Number(flags['max-rules']) : DEFAULT_MAX_RULES
  const maxTargets = flags['max-targets'] !== undefined ? Number(flags['max-targets']) : 10

  const diagnosticPack = buildDiagnosticTargetPack({
    somaFiles: inputFiles,
    manifest,
    seed,
    maxTargets,
  })
  const ruleset = buildPitfallRuleset(diagnosticPack.clusters, { minOccurrences, maxRules })

  const outRules = typeof flags['out-rules'] === 'string' ? flags['out-rules'] : null
  const outPack = typeof flags['out-pack'] === 'string' ? flags['out-pack'] : null
  if (outRules) writeJsonFile(outRules, ruleset)
  if (outPack) writeJsonFile(outPack, diagnosticPack)

  console.log(JSON.stringify({
    ok: true,
    source: BRIDGE_SOURCE,
    inputFiles,
    totalSomaEvents: diagnosticPack.totalSomaEvents,
    totalInvalidLines: diagnosticPack.totalInvalidLines,
    clusterCount: diagnosticPack.clusters.length,
    ruleCount: ruleset.ruleCount,
    targetCount: diagnosticPack.targets.length,
    outRules,
    outPack,
  }, null, 2))
}

if (import.meta.main) {
  try {
    runCli(process.argv.slice(2))
  } catch (err) {
    console.error(err.message)
    process.exit(1)
  }
}
