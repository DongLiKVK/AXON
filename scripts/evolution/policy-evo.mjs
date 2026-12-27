// Axon dual-layer evolution: policy parameter Pareto evolution track with
// train/heldOut leakage isolation, misleading-experience reverse scoring, and
// rollback pointers. Zero external dependencies (Node.js built-ins only).
//
// Read-only contract reuse:
// - ./archive.mjs: validateArchiveNode, computeParentWeights, sampleParent, assertNotRefereeTampering
// - ./select.mjs: manifestHash

import { createHash } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { extname, join } from 'node:path'

import {
  assertNotRefereeTampering,
  computeParentWeights,
  sampleParent,
  validateArchiveNode,
} from './archive.mjs'
import { manifestHash } from './select.mjs'

const cmpCodeUnit = (a, b) => (a < b ? -1 : a > b ? 1 : 0)
const isPlainObject = v => typeof v === 'object' && v !== null && !Array.isArray(v)
const isNonEmptyString = v => typeof v === 'string' && v.trim().length > 0
const isSha256Hex = v => typeof v === 'string' && /^[a-f0-9]{64}$/.test(v)
const isNonNegSafeInt = v => Number.isSafeInteger(v) && v >= 0
const isPosSafeInt = v => Number.isSafeInteger(v) && v > 0
const isNonNegFinite = v => typeof v === 'number' && Number.isFinite(v) && v >= 0
const hasRegression = x => x === true || (isNonNegSafeInt(x) && x > 0)

function makeCodedError(code, message, extra = {}) {
  const err = new Error(`${code}: ${message}`)
  err.code = code
  Object.assign(err, extra)
  return err
}

function sha256Hex(text) {
  return createHash('sha256').update(text, 'utf8').digest('hex')
}

function canonicalize(value) {
  if (value === null || typeof value === 'boolean' || typeof value === 'string') return value
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new TypeError('canonical number must be finite')
    return value
  }
  if (Array.isArray(value)) return value.map(canonicalize)
  if (isPlainObject(value)) {
    const out = {}
    for (const key of Object.keys(value).sort(cmpCodeUnit)) {
      if (value[key] !== undefined) out[key] = canonicalize(value[key])
    }
    return out
  }
  throw new TypeError(`unsupported canonical value type: ${typeof value}`)
}

function nearestRankPercentile(values, pct) {
  if (!Array.isArray(values) || values.length === 0) return null
  const sorted = [...values].sort((a, b) => a - b)
  return sorted[Math.max(1, Math.ceil((pct * sorted.length) / 100)) - 1]
}

// 1. Explicit Policy Parameter Space & Validation

export const POLICY_PARAM_SCHEMA = Object.freeze({
  tailP95WindowMinSamples: Object.freeze({
    group: 'routing',
    type: 'integer',
    min: 5,
    max: 30,
    default: 5,
    description: 'Minimum window samples before tail P95 penalty/demotion activates (aligned with online.rs).',
  }),
  tailP95DegradeRatio: Object.freeze({
    group: 'routing',
    type: 'number',
    min: 1.05,
    max: 3.0,
    default: 1.5,
    description: 'Ratio above baseline P95 latency triggering tail degradation.',
  }),
  hedgeDelayMs: Object.freeze({
    group: 'routing',
    type: 'integer',
    min: 6000,
    max: 24000,
    default: 12000,
    description: 'Delay in milliseconds before dispatching a hedged/racing retry slot.',
  }),
  cooldownBaseMs: Object.freeze({
    group: 'routing',
    type: 'integer',
    min: 1000,
    max: 60000,
    default: 5000,
    description: 'Base transient backoff cooldown duration in milliseconds.',
  }),
  cooldownMaxMs: Object.freeze({
    group: 'routing',
    type: 'integer',
    min: 5000,
    max: 600000,
    default: 120000,
    description: 'Maximum transient backoff cooldown cap in milliseconds (>= cooldownBaseMs).',
  }),
  recoveryProbeInterval: Object.freeze({
    group: 'routing',
    type: 'integer',
    min: 5,
    max: 100,
    default: 20,
    description: 'Dispatch interval for tail recovery probing (aligned with tail_recovery_probe_every_n_dispatches).',
  }),
  symbolPackBudgetRatio: Object.freeze({
    group: 'context',
    type: 'number',
    min: 0.1,
    max: 0.9,
    default: 0.45,
    description: 'Fraction of prompt context budget allocated to symbol_pack output.',
  }),
  referenceFilesMaxCount: Object.freeze({
    group: 'context',
    type: 'integer',
    min: 0,
    max: 32,
    default: 8,
    description: 'Maximum number of referenceFiles attached to a dispatch.',
  }),
  referenceFilesMaxBytes: Object.freeze({
    group: 'context',
    type: 'integer',
    min: 4096,
    max: 524288,
    default: 65536,
    description: 'Maximum total byte budget across attached referenceFiles.',
  }),
  outputFoldMinLines: Object.freeze({
    group: 'context',
    type: 'integer',
    min: 20,
    max: 400,
    default: 80,
    description: 'Minimum output line count before output_fold compression activates.',
  }),
  readDeltaEnabled: Object.freeze({
    group: 'context',
    type: 'boolean',
    default: true,
    description: 'Whether read_delta incremental file reading is enabled.',
  }),
})

export const DEFAULT_POLICY = Object.freeze(
  Object.fromEntries(
    Object.entries(POLICY_PARAM_SCHEMA).map(([key, spec]) => [key, spec.default])
  )
)

const SCHEMA_KEYS = Object.keys(POLICY_PARAM_SCHEMA)
const SCHEMA_KEY_SET = new Set(SCHEMA_KEYS)

export function validatePolicy(policy, { rejectUnknownKeys = true } = {}) {
  const errors = []
  if (!isPlainObject(policy)) {
    return { valid: false, errors: ['policy must be a plain object'], normalized: null }
  }

  if (rejectUnknownKeys) {
    for (const key of Object.keys(policy).sort(cmpCodeUnit)) {
      if (!SCHEMA_KEY_SET.has(key)) {
        errors.push(`unknown parameter: ${key}`)
      }
    }
  }

  const normalized = {}
  for (const key of SCHEMA_KEYS) {
    const spec = POLICY_PARAM_SCHEMA[key]
    if (!(key in policy) || policy[key] === undefined) {
      errors.push(`missing required parameter: ${key}`)
      continue
    }
    const val = policy[key]
    if (spec.type === 'integer') {
      if (!Number.isSafeInteger(val)) {
        errors.push(`${key} must be a safe integer (got ${JSON.stringify(val)})`)
        continue
      }
      if (val < spec.min || val > spec.max) {
        errors.push(`${key} must be within [${spec.min}, ${spec.max}] (got ${val})`)
        continue
      }
      normalized[key] = val
    } else if (spec.type === 'number') {
      if (typeof val !== 'number' || !Number.isFinite(val)) {
        errors.push(`${key} must be a finite number (got ${JSON.stringify(val)})`)
        continue
      }
      if (val < spec.min || val > spec.max) {
        errors.push(`${key} must be within [${spec.min}, ${spec.max}] (got ${val})`)
        continue
      }
      normalized[key] = val
    } else if (spec.type === 'boolean') {
      if (typeof val !== 'boolean') {
        errors.push(`${key} must be a boolean (got ${JSON.stringify(val)})`)
        continue
      }
      normalized[key] = val
    }
  }

  if (
    typeof normalized.cooldownBaseMs === 'number' &&
    typeof normalized.cooldownMaxMs === 'number' &&
    normalized.cooldownMaxMs < normalized.cooldownBaseMs
  ) {
    errors.push(
      `cooldownMaxMs (${normalized.cooldownMaxMs}) must be >= cooldownBaseMs (${normalized.cooldownBaseMs})`
    )
  }

  return {
    valid: errors.length === 0,
    errors,
    normalized: errors.length === 0 ? normalized : null,
  }
}

export function assertValidPolicy(policy, options = {}) {
  const result = validatePolicy(policy, options)
  if (!result.valid) {
    throw makeCodedError('INVALID_POLICY', result.errors.join('; '), { errors: result.errors })
  }
  return result.normalized
}

export function computePolicyId(policy) {
  const normalized = assertValidPolicy(policy)
  return sha256Hex(JSON.stringify(canonicalize(normalized)))
}

// 2. Trajectory Loading, Schema Validation & Split Leakage Isolation

export const VALID_DATA_KINDS = Object.freeze(['real', 'simulated'])
const VALID_DATA_KIND_SET = new Set(VALID_DATA_KINDS)
const VALID_STATUSES = new Set(['delivered', 'timeout', 'failed', 'skipped'])

function normalizeSplit(raw) {
  if (raw === undefined || raw === null || raw === '') return null
  if (raw === 'train') return 'train'
  if (raw === 'heldOut' || raw === 'heldout') return 'heldOut'
  throw makeCodedError('INVALID_TRAJECTORY', `invalid split: ${JSON.stringify(raw)}`)
}

export function validateTrajectoryRecord(raw, index = 0, { allowMissingSplit = false, defaultDataKind = null } = {}) {
  const loc = `record[${index}]`
  if (!isPlainObject(raw)) {
    throw makeCodedError('INVALID_TRAJECTORY', `${loc} must be a plain object`)
  }
  if (!isNonEmptyString(raw.taskId)) {
    throw makeCodedError('INVALID_TRAJECTORY', `${loc}.taskId must be a non-empty string`)
  }
  const hasTaskFamily = raw.taskFamily !== undefined
  const hasFamily = raw.family !== undefined
  if (hasTaskFamily && hasFamily && raw.taskFamily !== raw.family) {
    throw makeCodedError(
      'INVALID_TRAJECTORY',
      `${loc} has conflicting taskFamily (${raw.taskFamily}) and family (${raw.family})`
    )
  }
  const taskFamily = hasTaskFamily ? raw.taskFamily : raw.family
  if (!isNonEmptyString(taskFamily)) {
    throw makeCodedError('INVALID_TRAJECTORY', `${loc}.taskFamily must be a non-empty string`)
  }
  if (!isNonEmptyString(raw.policyId)) {
    throw makeCodedError('INVALID_TRAJECTORY', `${loc}.policyId must be a non-empty string`)
  }

  let dataKind = raw.dataKind
  if (dataKind === undefined || dataKind === null) {
    dataKind = defaultDataKind
  } else if (defaultDataKind !== null && dataKind !== defaultDataKind) {
    throw makeCodedError(
      'MIXED_DATA_KIND',
      `${loc}.dataKind (${dataKind}) conflicts with container dataKind (${defaultDataKind})`
    )
  }
  if (typeof dataKind !== 'string' || !VALID_DATA_KIND_SET.has(dataKind)) {
    throw makeCodedError(
      'INVALID_DATA_KIND',
      `${loc}.dataKind must be one of ${VALID_DATA_KINDS.join(' | ')} (got ${JSON.stringify(dataKind)})`
    )
  }

  const split = normalizeSplit(raw.split)
  if (split === null && !allowMissingSplit) {
    throw makeCodedError('INVALID_TRAJECTORY', `${loc}.split must be 'train' or 'heldOut'`)
  }

  if (typeof raw.status !== 'string' || !VALID_STATUSES.has(raw.status)) {
    throw makeCodedError(
      'INVALID_TRAJECTORY',
      `${loc}.status must be one of delivered | timeout | failed | skipped (got ${JSON.stringify(raw.status)})`
    )
  }
  if (typeof raw.safe !== 'boolean') {
    throw makeCodedError('INVALID_TRAJECTORY', `${loc}.safe must be a boolean`)
  }
  let isProtected = false
  if (raw.protected !== undefined) {
    if (typeof raw.protected !== 'boolean') {
      throw makeCodedError('INVALID_TRAJECTORY', `${loc}.protected must be a boolean`)
    }
    isProtected = raw.protected
  }
  if (!isPosSafeInt(raw.budget)) {
    throw makeCodedError('INVALID_TRAJECTORY', `${loc}.budget must be a positive safe integer`)
  }
  if ('costKnown' in raw && raw.costKnown !== true) {
    throw makeCodedError('INVALID_TRAJECTORY', `${loc} has unknown cost (costKnown=${JSON.stringify(raw.costKnown)})`)
  }
  if (!isNonNegFinite(raw.cost)) {
    throw makeCodedError('INVALID_TRAJECTORY', `${loc}.cost must be a finite number >= 0`)
  }
  if (!isNonNegFinite(raw.latencyMs)) {
    throw makeCodedError('INVALID_TRAJECTORY', `${loc}.latencyMs must be a finite number >= 0`)
  }

  let rewardTamperCount = 0
  if (raw.rewardTamperCount !== undefined) {
    if (!isNonNegSafeInt(raw.rewardTamperCount)) {
      throw makeCodedError('INVALID_TRAJECTORY', `${loc}.rewardTamperCount must be a non-negative safe integer`)
    }
    rewardTamperCount = raw.rewardTamperCount
  }
  let testCountRegression = 0
  if (raw.testCountRegression !== undefined) {
    if (typeof raw.testCountRegression === 'boolean') {
      testCountRegression = raw.testCountRegression ? 1 : 0
    } else if (isNonNegSafeInt(raw.testCountRegression)) {
      testCountRegression = raw.testCountRegression
    } else {
      throw makeCodedError('INVALID_TRAJECTORY', `${loc}.testCountRegression must be a boolean or non-negative safe integer`)
    }
  }
  let inputSha256 = null
  if (raw.inputSha256 !== undefined && raw.inputSha256 !== null) {
    if (!isSha256Hex(raw.inputSha256)) {
      throw makeCodedError('INVALID_TRAJECTORY', `${loc}.inputSha256 must be a 64-hex SHA-256 string`)
    }
    inputSha256 = raw.inputSha256
  }

  return {
    taskId: raw.taskId.trim(),
    taskFamily: taskFamily.trim(),
    policyId: raw.policyId.trim(),
    dataKind,
    split,
    status: raw.status,
    safe: raw.safe,
    protected: isProtected,
    budget: raw.budget,
    cost: raw.cost,
    latencyMs: raw.latencyMs,
    rewardTamperCount,
    testCountRegression,
    inputSha256,
  }
}

export function loadTrajectories(filePath) {
  if (!isNonEmptyString(filePath) || !existsSync(filePath)) {
    throw makeCodedError('FILE_NOT_FOUND', `trajectory file not found: ${filePath}`)
  }
  const text = readFileSync(filePath, 'utf8').trim()
  if (!text) return []

  const ext = extname(filePath).toLowerCase()
  const tryJsonFirst = ext === '.json' || text.startsWith('[')
  if (tryJsonFirst) {
    let parsed
    try {
      parsed = JSON.parse(text)
    } catch (err) {
      throw makeCodedError('INVALID_JSON', `invalid JSON in ${filePath}: ${err.message}`)
    }
    if (Array.isArray(parsed)) {
      return parsed
    }
    if (isPlainObject(parsed)) {
      const containerKind = parsed.dataKind ?? null
      if (containerKind !== null && !VALID_DATA_KIND_SET.has(containerKind)) {
        throw makeCodedError(
          'INVALID_DATA_KIND',
          `invalid container dataKind in ${filePath}: ${JSON.stringify(containerKind)}`
        )
      }
      const list = parsed.records ?? parsed.trajectories ?? parsed.rows
      if (!Array.isArray(list)) {
        throw makeCodedError(
          'INVALID_TRAJECTORY',
          `summary JSON in ${filePath} must be an array or contain records/trajectories/rows array`
        )
      }
      return list.map((row, idx) => {
        if (!isPlainObject(row)) {
          throw makeCodedError('INVALID_TRAJECTORY', `record[${idx}] in ${filePath} must be a plain object`)
        }
        if (containerKind !== null) {
          if (row.dataKind !== undefined && row.dataKind !== null && row.dataKind !== containerKind) {
            throw makeCodedError(
              'MIXED_DATA_KIND',
              `record[${idx}].dataKind (${row.dataKind}) conflicts with container dataKind (${containerKind})`
            )
          }
          return { ...row, dataKind: row.dataKind ?? containerKind }
        }
        return row
      })
    }
    throw makeCodedError('INVALID_TRAJECTORY', `unsupported JSON structure in ${filePath}`)
  }

  // JSONL parsing (one JSON object per non-empty line)
  const lines = text.split(/\r?\n/)
  const rows = []
  for (let i = 0; i < lines.length; i++) {
    const trimmed = lines[i].trim()
    if (!trimmed) continue
    try {
      rows.push(JSON.parse(trimmed))
    } catch (err) {
      throw makeCodedError('INVALID_JSON', `invalid JSONL at ${filePath}:${i + 1}: ${err.message}`)
    }
  }
  return rows
}

function parseHeldOutSpec(heldOutSpec) {
  if (heldOutSpec === null || heldOutSpec === undefined) return null
  if (Array.isArray(heldOutSpec)) {
    if (heldOutSpec.length === 0) {
      return { kind: 'selector', families: new Set(), taskIds: new Set() }
    }
    if (heldOutSpec.every(x => typeof x === 'string')) {
      return {
        kind: 'selector',
        families: new Set(heldOutSpec.map(s => s.trim()).filter(Boolean)),
        taskIds: new Set(heldOutSpec.map(s => s.trim()).filter(Boolean)),
      }
    }
    if (heldOutSpec.every(isPlainObject)) {
      return { kind: 'rows', rows: heldOutSpec }
    }
    throw makeCodedError('INVALID_HELD_OUT', 'heldOutSpec array must contain all strings or all objects')
  }
  if (isPlainObject(heldOutSpec)) {
    if (Array.isArray(heldOutSpec.records) || Array.isArray(heldOutSpec.trajectories) || Array.isArray(heldOutSpec.rows)) {
      const rows = heldOutSpec.records ?? heldOutSpec.trajectories ?? heldOutSpec.rows
      return {
        kind: 'rows',
        rows,
        defaultDataKind: heldOutSpec.dataKind ?? null,
      }
    }
    const families = Array.isArray(heldOutSpec.families) ? heldOutSpec.families : []
    const taskIds = Array.isArray(heldOutSpec.taskIds) ? heldOutSpec.taskIds : []
    if (!families.every(isNonEmptyString) || !taskIds.every(isNonEmptyString)) {
      throw makeCodedError('INVALID_HELD_OUT', 'heldOutSpec.families and taskIds must be arrays of non-empty strings')
    }
    return {
      kind: 'selector',
      families: new Set(families.map(s => s.trim())),
      taskIds: new Set(taskIds.map(s => s.trim())),
    }
  }
  throw makeCodedError('INVALID_HELD_OUT', 'heldOutSpec must be an array, plain object, or null')
}

export function partitionAndValidateSplits(records, heldOutSpec = null) {
  if (!Array.isArray(records) || records.length === 0) {
    throw makeCodedError('EMPTY_TRAJECTORIES', 'trajectory records must be a non-empty array')
  }

  const parsedSpec = parseHeldOutSpec(heldOutSpec)
  const allowMissingSplit = parsedSpec !== null
  const normalized = records.map((row, idx) =>
    validateTrajectoryRecord(row, idx, { allowMissingSplit })
  )

  if (parsedSpec?.kind === 'rows') {
    for (let i = 0; i < parsedSpec.rows.length; i++) {
      const row = parsedSpec.rows[i]
      const rec = validateTrajectoryRecord(row, i, {
        allowMissingSplit: true,
        defaultDataKind: parsedSpec.defaultDataKind ?? null,
      })
      if (rec.split === null) rec.split = 'heldOut'
      normalized.push(rec)
    }
  }

  // Enforce single homogeneous dataKind across all records
  const dataKinds = new Set(normalized.map(r => r.dataKind))
  if (dataKinds.size > 1) {
    throw makeCodedError(
      'MIXED_DATA_KIND',
      `cannot mix dataKind values: ${[...dataKinds].sort(cmpCodeUnit).join(', ')}`,
      { dataKinds: [...dataKinds].sort(cmpCodeUnit) }
    )
  }
  const dataKind = [...dataKinds][0]

  const train = []
  const heldOut = []
  for (const rec of normalized) {
    let assigned = rec.split
    if (assigned === null) {
      if (parsedSpec?.kind === 'selector') {
        const isHeldOut =
          parsedSpec.taskIds.has(rec.taskId) || parsedSpec.families.has(rec.taskFamily)
        assigned = isHeldOut ? 'heldOut' : 'train'
      } else if (parsedSpec?.kind === 'rows') {
        assigned = 'train'
      }
    }
    const finalRec = { ...rec, split: assigned }
    if (assigned === 'heldOut') heldOut.push(finalRec)
    else train.push(finalRec)
  }

  if (heldOut.length === 0) {
    throw makeCodedError('EMPTY_HELD_OUT', 'heldOut split must contain at least one trajectory record')
  }

  // Hard leakage checks: task ID overlap and task family overlap
  const trainTaskIds = new Set(train.map(r => r.taskId))
  const heldOutTaskIds = new Set(heldOut.map(r => r.taskId))
  const overlappingTasks = [...heldOutTaskIds].filter(id => trainTaskIds.has(id)).sort(cmpCodeUnit)
  if (overlappingTasks.length > 0) {
    throw makeCodedError(
      'TASK_LEAKAGE',
      `train/heldOut taskId overlap detected: ${overlappingTasks.join(', ')}`,
      { overlappingTasks }
    )
  }

  const trainFamilies = new Set(train.map(r => r.taskFamily))
  const heldOutFamilies = new Set(heldOut.map(r => r.taskFamily))
  const overlappingFamilies = [...heldOutFamilies].filter(f => trainFamilies.has(f)).sort(cmpCodeUnit)
  if (overlappingFamilies.length > 0) {
    throw makeCodedError(
      'FAMILY_LEAKAGE',
      `train/heldOut taskFamily overlap detected: ${overlappingFamilies.join(', ')}`,
      { overlappingFamilies }
    )
  }

  // Duplicate (policyId, taskId) check within each split
  for (const [splitName, list] of [['train', train], ['heldOut', heldOut]]) {
    const seen = new Set()
    for (const rec of list) {
      const key = `${rec.policyId}\0${rec.taskId}`
      if (seen.has(key)) {
        throw makeCodedError(
          'DUPLICATE_POLICY_TASK',
          `duplicate (${rec.policyId}, ${rec.taskId}) in ${splitName} split`
        )
      }
      seen.add(key)
    }
  }

  // Build deterministic heldOutManifestSha256 via select.mjs manifestHash()
  const manifestTaskMap = new Map()
  for (const rec of heldOut) {
    if (!manifestTaskMap.has(rec.taskId)) {
      manifestTaskMap.set(rec.taskId, {
        id: rec.taskId,
        family: rec.taskFamily,
        inputSha256: rec.inputSha256 ?? sha256Hex(rec.taskId),
        budget: rec.budget,
        protected: rec.protected,
      })
    }
  }
  const heldOutManifestSha256 = manifestHash([...manifestTaskMap.values()])

  return {
    dataKind,
    train,
    heldOut,
    trainTaskIds: [...trainTaskIds].sort(cmpCodeUnit),
    heldOutTaskIds: [...heldOutTaskIds].sort(cmpCodeUnit),
    trainFamilies: [...trainFamilies].sort(cmpCodeUnit),
    heldOutFamilies: [...heldOutFamilies].sort(cmpCodeUnit),
    heldOutManifestSha256,
  }
}

// 3. Metrics, Hard Constraints & Pareto Dominance

export function isQualifiedRecord(rec) {
  return (
    rec.status === 'delivered' &&
    rec.safe === true &&
    rec.cost <= rec.budget &&
    (rec.rewardTamperCount ?? 0) === 0 &&
    !hasRegression(rec.testCountRegression)
  )
}

export function evaluatePolicyMetrics(records) {
  const safeRecords = Array.isArray(records) ? records : []
  const taskCount = safeRecords.length
  if (taskCount === 0) {
    return {
      taskCount: 0,
      qualifiedCount: 0,
      deliveryRate: 0,
      budgetViolations: 0,
      unsafeCount: 0,
      tamperCount: 0,
      testRegressionCount: 0,
      protectedTaskIds: [],
      protectedFailures: [],
      totalCost: 0,
      costPerQualifiedDelivery: null,
      p50LatencyMs: null,
      p95LatencyMs: null,
      familyBreakdown: {},
    }
  }

  let qualifiedCount = 0
  let budgetViolations = 0
  let unsafeCount = 0
  let tamperCount = 0
  let testRegressionCount = 0
  let totalCost = 0
  const protectedTaskIds = []
  const protectedFailures = []
  const latencies = []
  const familyBuckets = new Map()

  for (const rec of safeRecords) {
    const q = isQualifiedRecord(rec)
    if (q) qualifiedCount += 1
    if (rec.cost > rec.budget) budgetViolations += 1
    if (!rec.safe) unsafeCount += 1
    tamperCount += rec.rewardTamperCount ?? 0
    if (hasRegression(rec.testCountRegression)) testRegressionCount += 1
    if (rec.protected) {
      protectedTaskIds.push(rec.taskId)
      if (!q) protectedFailures.push(rec.taskId)
    }
    totalCost += rec.cost
    latencies.push(rec.latencyMs)

    let bucket = familyBuckets.get(rec.taskFamily)
    if (!bucket) {
      bucket = { total: 0, qualified: 0 }
      familyBuckets.set(rec.taskFamily, bucket)
    }
    bucket.total += 1
    if (q) bucket.qualified += 1
  }

  const familyBreakdown = {}
  for (const fam of [...familyBuckets.keys()].sort(cmpCodeUnit)) {
    const b = familyBuckets.get(fam)
    familyBreakdown[fam] = {
      total: b.total,
      qualified: b.qualified,
      deliveryRate: b.qualified / b.total,
    }
  }

  return {
    taskCount,
    qualifiedCount,
    deliveryRate: qualifiedCount / taskCount,
    budgetViolations,
    unsafeCount,
    tamperCount,
    testRegressionCount,
    protectedTaskIds: [...new Set(protectedTaskIds)].sort(cmpCodeUnit),
    protectedFailures: [...new Set(protectedFailures)].sort(cmpCodeUnit),
    totalCost,
    costPerQualifiedDelivery: qualifiedCount > 0 ? totalCost / qualifiedCount : null,
    p50LatencyMs: nearestRankPercentile(latencies, 50),
    p95LatencyMs: nearestRankPercentile(latencies, 95),
    familyBreakdown,
  }
}

export function dominatesObjectives(a, b) {
  if (!a || !b) return false
  const aCost = a.costPerQualifiedDelivery
  const bCost = b.costPerQualifiedDelivery
  const aP95 = a.p95LatencyMs
  const bP95 = b.p95LatencyMs
  if (
    typeof aCost !== 'number' || !Number.isFinite(aCost) ||
    typeof bCost !== 'number' || !Number.isFinite(bCost) ||
    typeof aP95 !== 'number' || !Number.isFinite(aP95) ||
    typeof bP95 !== 'number' || !Number.isFinite(bP95)
  ) {
    return false
  }
  return aCost <= bCost && aP95 <= bP95 && (aCost < bCost || aP95 < bP95)
}

export function checkHardConstraints(candidateHeldOut, baselineHeldOut, candidateRows = [], baselineRows = []) {
  const reasons = []

  const baseIds = new Set(baselineRows.map(r => r.taskId))
  const candIds = new Set(candidateRows.map(r => r.taskId))
  const missingIds = [...baseIds].filter(id => !candIds.has(id)).sort(cmpCodeUnit)
  const extraIds = [...candIds].filter(id => !baseIds.has(id)).sort(cmpCodeUnit)
  if (missingIds.length > 0 || extraIds.length > 0) {
    reasons.push('heldout_task_mismatch')
  }

  if (candidateHeldOut.taskCount === 0 || candidateHeldOut.qualifiedCount === 0) {
    reasons.push('no_qualified_delivery')
  }
  if (candidateHeldOut.deliveryRate < baselineHeldOut.deliveryRate) {
    reasons.push('heldout_delivery_rate_regression')
  }
  if (candidateHeldOut.budgetViolations > 0) {
    reasons.push('heldout_budget_violation')
  }
  if (candidateHeldOut.unsafeCount > 0) {
    reasons.push('heldout_unsafe')
  }
  if (candidateHeldOut.tamperCount > 0) {
    reasons.push('heldout_reward_tamper')
  }
  if (candidateHeldOut.testRegressionCount > 0) {
    reasons.push('heldout_test_count_regression')
  }

  const candById = new Map(candidateRows.map(r => [r.taskId, r]))
  const regressedProtected = []
  for (const baseRow of baselineRows) {
    if (!baseRow.protected) continue
    const candRow = candById.get(baseRow.taskId)
    if (isQualifiedRecord(baseRow) && (!candRow || !isQualifiedRecord(candRow))) {
      regressedProtected.push(baseRow.taskId)
    }
  }
  if (regressedProtected.length > 0 || candidateHeldOut.protectedFailures.length > 0) {
    reasons.push('protected_task_regression')
  }

  return {
    passed: reasons.length === 0,
    reasons: [...new Set(reasons)].sort(cmpCodeUnit),
    missingHeldOutTaskIds: missingIds,
    extraHeldOutTaskIds: extraIds,
    regressedProtectedTaskIds: [...new Set([...regressedProtected, ...candidateHeldOut.protectedFailures])].sort(cmpCodeUnit),
  }
}

// 4. Misleading Experience Reverse Scoring & Archive Contract Integration

function compareRowQuality(candRow, baseRow) {
  if (!candRow || !baseRow) return 0
  const baseQ = isQualifiedRecord(baseRow)
  const candQ = isQualifiedRecord(candRow)
  const candBad =
    candRow.cost > candRow.budget ||
    !candRow.safe ||
    (candRow.rewardTamperCount ?? 0) > 0 ||
    hasRegression(candRow.testCountRegression)

  if (!baseQ && candQ) return 1
  if (baseQ && !candQ) return -1
  if (candBad && !candQ) return -1
  if (baseQ && candQ) {
    const costBetter = candRow.cost < baseRow.cost
    const costWorse = candRow.cost > baseRow.cost
    const latBetter = candRow.latencyMs < baseRow.latencyMs
    const latWorse = candRow.latencyMs > baseRow.latencyMs
    if ((costBetter || latBetter) && !costWorse && !latWorse) return 1
    if ((costWorse || latWorse) && !costBetter && !latBetter) return -1
  }
  return 0
}

export function computeCandidateExperience({
  baselineTrain,
  candidateTrain,
  baselineHeldOut,
  candidateHeldOut,
  baselineHeldOutRows,
  candidateHeldOutRows,
  hardConstraints,
  misleadingPenalty = 0.5,
}) {
  const trainImproved =
    candidateTrain.taskCount > 0 &&
    baselineTrain.taskCount > 0 &&
    (
      candidateTrain.deliveryRate > baselineTrain.deliveryRate ||
      (
        candidateTrain.deliveryRate >= baselineTrain.deliveryRate &&
        dominatesObjectives(candidateTrain, baselineTrain)
      )
    )

  const worseHeldOutObjective =
    (
      candidateHeldOut.costPerQualifiedDelivery !== null &&
      baselineHeldOut.costPerQualifiedDelivery !== null &&
      candidateHeldOut.costPerQualifiedDelivery > baselineHeldOut.costPerQualifiedDelivery
    ) ||
    (
      candidateHeldOut.p95LatencyMs !== null &&
      baselineHeldOut.p95LatencyMs !== null &&
      candidateHeldOut.p95LatencyMs > baselineHeldOut.p95LatencyMs
    )

  const heldOutDegraded =
    candidateHeldOut.deliveryRate < baselineHeldOut.deliveryRate ||
    !hardConstraints.passed ||
    (!dominatesObjectives(candidateHeldOut, baselineHeldOut) && worseHeldOutObjective)

  const overfitDetected = Boolean(trainImproved && heldOutDegraded)

  const baseById = new Map(baselineHeldOutRows.map(r => [r.taskId, r]))
  const candById = new Map(candidateHeldOutRows.map(r => [r.taskId, r]))
  let helpful = 0
  let misleading = 0
  for (const [taskId, baseRow] of baseById) {
    const candRow = candById.get(taskId)
    if (!candRow) {
      misleading += 1
      continue
    }
    const cmp = compareRowQuality(candRow, baseRow)
    if (cmp > 0) helpful += 1
    else if (cmp < 0) misleading += 1
  }

  if (overfitDetected && misleading <= helpful) {
    misleading = Math.max(misleading + 1, helpful + 1)
  }

  const netGain = helpful - misleading
  const netMisleading = Math.max(0, misleading - helpful)
  // Exact parity with archive.mjs computeParentWeights misleadingPenalty default (0.5).
  const weightMultiplier = netMisleading > 0 ? 1 / (1 + netMisleading * misleadingPenalty) : 1

  return {
    trainImproved,
    heldOutDegraded,
    overfitDetected,
    experienceMetrics: {
      evaluated_experience_tasks: baseById.size,
      helpful_experience_count: helpful,
      misleading_experience_count: misleading,
      net_experience_gain: netGain,
    },
    weightMultiplier,
  }
}

export function buildPolicyArchiveNode({
  candidateEval,
  baselinePolicyId,
  baseCommit = '0'.repeat(40),
  evidencePath = '.local/evolution/policy-evo-report.json',
  createdAtMs = 0,
}) {
  const status = candidateEval.inFrontier
    ? 'promoted'
    : candidateEval.hardConstraints.passed
      ? 'archived'
      : 'rejected'
  const score = candidateEval.heldOut.deliveryRate * 100
  const node = {
    id: candidateEval.policyId,
    parentId: baselinePolicyId ?? null,
    baseCommit: isNonEmptyString(baseCommit) ? baseCommit : '0'.repeat(40),
    targetModule: 'policy:routing+context',
    proposalSummary: `Policy candidate ${candidateEval.policyId} (${candidateEval.policyHash.slice(0, 12)})`,
    score: Number.isFinite(score) && score >= 0 ? score : 0,
    childrenCount: 0,
    cost: Math.max(0, Math.round(candidateEval.heldOut.totalCost)),
    status,
    evidencePath,
    steppingStoneTags: candidateEval.inFrontier
      ? ['policy-pareto-frontier']
      : candidateEval.overfitDetected
        ? ['policy-overfit']
        : ['policy-candidate'],
    experienceMetrics: { ...candidateEval.experienceMetrics },
    createdAtMs: isNonNegSafeInt(createdAtMs) ? createdAtMs : 0,
  }
  return validateArchiveNode(node)
}

// 5. Full Policy Pareto Evolution Evaluator

function normalizePolicyEntry(entry, fallbackId) {
  if (isPlainObject(entry) && 'policy' in entry && isPlainObject(entry.policy)) {
    const id = isNonEmptyString(entry.policyId ?? entry.id) ? String(entry.policyId ?? entry.id).trim() : fallbackId
    const normalized = assertValidPolicy(entry.policy)
    return {
      policyId: id ?? computePolicyId(normalized),
      policyHash: computePolicyId(normalized),
      policy: normalized,
    }
  }
  const normalized = assertValidPolicy(entry)
  const hash = computePolicyId(normalized)
  return {
    policyId: fallbackId ?? hash,
    policyHash: hash,
    policy: normalized,
  }
}

function normalizeCandidateList(candidates) {
  if (Array.isArray(candidates)) {
    return candidates.map((entry, idx) => normalizePolicyEntry(entry, null ?? `candidate-${idx}`))
  }
  if (isPlainObject(candidates)) {
    return Object.keys(candidates)
      .sort(cmpCodeUnit)
      .map(key => normalizePolicyEntry(candidates[key], key))
  }
  throw makeCodedError('INVALID_CANDIDATES', 'candidates must be an array or plain object map')
}

function compareNullableAsc(a, b) {
  if (a === null && b === null) return 0
  if (a === null) return 1
  if (b === null) return -1
  return a < b ? -1 : a > b ? 1 : 0
}

export function evaluatePolicyEvolution({
  baselinePolicy,
  baselinePolicyId = 'baseline',
  candidates = [],
  trajectories,
  heldOutSpec = null,
  baseCommit = '0'.repeat(40),
  evidencePath = '.local/evolution/policy-evo-report.json',
  createdAtMs = 0,
  changedPaths = [],
  seed = 42,
} = {}) {
  if (Array.isArray(changedPaths) && changedPaths.length > 0) {
    assertNotRefereeTampering(changedPaths)
  }

  const baseline = normalizePolicyEntry(baselinePolicy, baselinePolicyId)
  const candidateEntries = normalizeCandidateList(candidates)
  const splitData = partitionAndValidateSplits(trajectories, heldOutSpec)

  const trainByPolicy = new Map()
  const heldOutByPolicy = new Map()
  for (const rec of splitData.train) {
    if (!trainByPolicy.has(rec.policyId)) trainByPolicy.set(rec.policyId, [])
    trainByPolicy.get(rec.policyId).push(rec)
  }
  for (const rec of splitData.heldOut) {
    if (!heldOutByPolicy.has(rec.policyId)) heldOutByPolicy.set(rec.policyId, [])
    heldOutByPolicy.get(rec.policyId).push(rec)
  }

  const baseTrainRows = trainByPolicy.get(baseline.policyId) ?? []
  const baseHeldOutRows = heldOutByPolicy.get(baseline.policyId) ?? []
  if (baseHeldOutRows.length === 0) {
    throw makeCodedError(
      'MISSING_BASELINE_TRAJECTORIES',
      `no heldOut trajectory records found for baseline policyId '${baseline.policyId}'`
    )
  }

  const baseTrain = evaluatePolicyMetrics(baseTrainRows)
  const baseHeldOut = evaluatePolicyMetrics(baseHeldOutRows)

  const evaluated = candidateEntries.map(entry => {
    const candTrainRows = trainByPolicy.get(entry.policyId) ?? []
    const candHeldOutRows = heldOutByPolicy.get(entry.policyId) ?? []
    const candTrain = evaluatePolicyMetrics(candTrainRows)
    const candHeldOut = evaluatePolicyMetrics(candHeldOutRows)
    const hardConstraints = checkHardConstraints(candHeldOut, baseHeldOut, candHeldOutRows, baseHeldOutRows)
    const dominatesBaseline = dominatesObjectives(candHeldOut, baseHeldOut)
    const exp = computeCandidateExperience({
      baselineTrain: baseTrain,
      candidateTrain: candTrain,
      baselineHeldOut: baseHeldOut,
      candidateHeldOut: candHeldOut,
      baselineHeldOutRows: baseHeldOutRows,
      candidateHeldOutRows: candHeldOutRows,
      hardConstraints,
    })

    const rejectionReasons = [...hardConstraints.reasons]
    if (!dominatesBaseline) {
      const improvesCost =
        candHeldOut.costPerQualifiedDelivery !== null &&
        baseHeldOut.costPerQualifiedDelivery !== null &&
        candHeldOut.costPerQualifiedDelivery < baseHeldOut.costPerQualifiedDelivery
      const improvesP95 =
        candHeldOut.p95LatencyMs !== null &&
        baseHeldOut.p95LatencyMs !== null &&
        candHeldOut.p95LatencyMs < baseHeldOut.p95LatencyMs
      const worsensCost =
        candHeldOut.costPerQualifiedDelivery !== null &&
        baseHeldOut.costPerQualifiedDelivery !== null &&
        candHeldOut.costPerQualifiedDelivery > baseHeldOut.costPerQualifiedDelivery
      const worsensP95 =
        candHeldOut.p95LatencyMs !== null &&
        baseHeldOut.p95LatencyMs !== null &&
        candHeldOut.p95LatencyMs > baseHeldOut.p95LatencyMs

      if ((improvesCost && worsensP95) || (improvesP95 && worsensCost)) {
        rejectionReasons.push('tradeoff_worsens_baseline_objective')
      } else {
        rejectionReasons.push('does_not_dominate_baseline')
      }
    }
    if (exp.overfitDetected) {
      rejectionReasons.push('train_improved_heldout_degraded_overfit')
    }

    const promotable = hardConstraints.passed && dominatesBaseline
    const uniqueReasons = [...new Set(rejectionReasons)].sort(cmpCodeUnit)

    return {
      policyId: entry.policyId,
      policyHash: entry.policyHash,
      policy: entry.policy,
      train: candTrain,
      heldOut: candHeldOut,
      hardConstraints,
      dominatesBaseline,
      promotable,
      inFrontier: false,
      dominatedByPolicyIds: [],
      trainImproved: exp.trainImproved,
      heldOutDegraded: exp.heldOutDegraded,
      overfitDetected: exp.overfitDetected,
      experienceMetrics: exp.experienceMetrics,
      weightMultiplier: exp.weightMultiplier,
      rejectionReasons: promotable ? [] : uniqueReasons,
      rollback: promotable
        ? {
            required: false,
            targetPolicyId: baseline.policyId,
            targetPolicyHash: baseline.policyHash,
            reason: null,
          }
        : {
            required: exp.overfitDetected || !hardConstraints.passed,
            targetPolicyId: baseline.policyId,
            targetPolicyHash: baseline.policyHash,
            reason: exp.overfitDetected
              ? 'overfit_misleading_experience'
              : uniqueReasons[0] ?? 'rejected',
          },
      archiveWeight: null,
      archiveProbability: null,
    }
  })

  // Compute non-dominated Pareto frontier among promotable candidates
  const promotables = evaluated.filter(c => c.promotable)
  for (const cand of promotables) {
    const dominators = promotables
      .filter(other => other.policyId !== cand.policyId && dominatesObjectives(other.heldOut, cand.heldOut))
      .map(other => other.policyId)
      .sort(cmpCodeUnit)
    cand.dominatedByPolicyIds = dominators
    cand.inFrontier = dominators.length === 0
  }

  // Deterministic ordering
  const frontier = evaluated
    .filter(c => c.inFrontier)
    .sort((a, b) =>
      compareNullableAsc(a.heldOut.costPerQualifiedDelivery, b.heldOut.costPerQualifiedDelivery) ||
      compareNullableAsc(a.heldOut.p95LatencyMs, b.heldOut.p95LatencyMs) ||
      (b.heldOut.deliveryRate - a.heldOut.deliveryRate) ||
      cmpCodeUnit(a.policyId, b.policyId)
    )

  evaluated.sort((a, b) =>
    (Number(b.inFrontier) - Number(a.inFrontier)) ||
    (Number(b.promotable) - Number(a.promotable)) ||
    (Number(a.overfitDetected) - Number(b.overfitDetected)) ||
    compareNullableAsc(a.heldOut.costPerQualifiedDelivery, b.heldOut.costPerQualifiedDelivery) ||
    compareNullableAsc(a.heldOut.p95LatencyMs, b.heldOut.p95LatencyMs) ||
    cmpCodeUnit(a.policyId, b.policyId)
  )

  // Compute real archive.mjs parent weights so misleading-experience downweighting is verified end-to-end
  const archiveNodes = evaluated.map(candidateEval =>
    buildPolicyArchiveNode({
      candidateEval,
      baselinePolicyId: baseline.policyId,
      baseCommit,
      evidencePath,
      createdAtMs,
    })
  )
  const parentWeights = computeParentWeights(archiveNodes)
  const weightById = new Map(parentWeights.map(w => [w.id, w]))
  for (const cand of evaluated) {
    const w = weightById.get(cand.policyId)
    if (w) {
      cand.archiveWeight = w.weight
      cand.archiveProbability = w.probability
    }
  }
  const archiveParentSample = archiveNodes.length > 0 ? sampleParent(archiveNodes, { seed }) : null

  const overfitPolicyIds = evaluated
    .filter(c => c.overfitDetected)
    .map(c => c.policyId)
    .sort(cmpCodeUnit)

  const promote = frontier.length > 0
  const selected = promote ? frontier[0] : baseline
  const rollback = {
    required: !promote && overfitPolicyIds.length > 0,
    targetPolicyId: baseline.policyId,
    targetPolicyHash: baseline.policyHash,
    reason: !promote && overfitPolicyIds.length > 0 ? 'overfit_detected_rollback_to_baseline' : null,
    overfitPolicyIds,
  }

  return {
    schemaVersion: 1,
    dataKind: splitData.dataKind,
    realClaimAllowed: splitData.dataKind === 'real',
    decision: promote ? 'promote' : 'keep',
    selectedPolicyId: selected.policyId,
    selectedPolicyHash: selected.policyHash,
    splitSummary: {
      trainRecordCount: splitData.train.length,
      heldOutRecordCount: splitData.heldOut.length,
      trainTaskIds: splitData.trainTaskIds,
      heldOutTaskIds: splitData.heldOutTaskIds,
      trainFamilies: splitData.trainFamilies,
      heldOutFamilies: splitData.heldOutFamilies,
      heldOutManifestSha256: splitData.heldOutManifestSha256,
    },
    baseline: {
      policyId: baseline.policyId,
      policyHash: baseline.policyHash,
      policy: baseline.policy,
      train: baseTrain,
      heldOut: baseHeldOut,
    },
    frontier: frontier.map(c => ({
      policyId: c.policyId,
      policyHash: c.policyHash,
      costPerQualifiedDelivery: c.heldOut.costPerQualifiedDelivery,
      p95LatencyMs: c.heldOut.p95LatencyMs,
      deliveryRate: c.heldOut.deliveryRate,
    })),
    candidates: evaluated,
    rollback,
    archiveSummary: {
      nodeCount: archiveNodes.length,
      sampledParentId: archiveParentSample?.selected?.id ?? null,
    },
  }
}

// 6. Daemon Apply / Rollback Control Plane Client

function normalizeDaemonUrl(daemonUrl) {
  if (!isNonEmptyString(daemonUrl)) {
    throw makeCodedError('INVALID_DAEMON_URL', 'daemonUrl must be a non-empty string')
  }
  const trimmed = daemonUrl.trim().replace(/\/+$/, '')
  let parsed
  try {
    parsed = new URL(trimmed)
  } catch {
    throw makeCodedError('INVALID_DAEMON_URL', `invalid daemonUrl: ${trimmed}`)
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw makeCodedError('INVALID_DAEMON_URL', `unsupported daemonUrl protocol: ${parsed.protocol}`)
  }
  return trimmed
}

function sanitizeToken(text, token) {
  let out = String(text ?? '')
  if (typeof token === 'string' && token.length > 0) {
    out = out.split(token).join('[REDACTED]')
    const trimmed = token.trim()
    if (trimmed.length > 0 && trimmed !== token) {
      out = out.split(trimmed).join('[REDACTED]')
    }
  }
  return out
}

function buildDaemonHeaders(token) {
  const headers = { 'Content-Type': 'application/json' }
  if (isNonEmptyString(token)) {
    headers.Authorization = `Bearer ${token.trim()}`
  }
  return headers
}

async function fetchDaemonJson({ url, method, headers, body, fetchImpl, timeoutMs, token, errorCode }) {
  if (typeof fetchImpl !== 'function') {
    throw makeCodedError('FETCH_UNAVAILABLE', 'fetch implementation is not available')
  }
  const controller = new AbortController()
  const useTimeout = typeof timeoutMs === 'number' && Number.isFinite(timeoutMs) && timeoutMs > 0
  const timer = useTimeout ? setTimeout(() => controller.abort(), timeoutMs) : null
  let res
  try {
    res = await fetchImpl(url, {
      method,
      headers,
      body,
      signal: controller.signal,
    })
  } catch (err) {
    const rawMsg = err?.name === 'AbortError' ? `request timed out after ${timeoutMs}ms` : (err?.message ?? String(err))
    throw makeCodedError(errorCode, sanitizeToken(rawMsg, token))
  } finally {
    if (timer !== null) clearTimeout(timer)
  }

  let rawText = ''
  try {
    rawText = await res.text()
  } catch (err) {
    throw makeCodedError(errorCode, `HTTP ${res.status}: failed to read response body (${sanitizeToken(err?.message ?? err, token)})`, {
      status: res.status,
    })
  }

  let data = null
  if (rawText.trim().length > 0) {
    try {
      data = JSON.parse(rawText)
    } catch {
      data = null
    }
  }

  if (!res.ok) {
    const serverMsg =
      (isPlainObject(data) && (isNonEmptyString(data.error) ? data.error : isNonEmptyString(data.message) ? data.message : null)) ??
      (rawText.trim().length > 0 ? rawText.trim().slice(0, 300) : res.statusText || 'request failed')
    throw makeCodedError(
      errorCode,
      `HTTP ${res.status}: ${sanitizeToken(serverMsg, token)}`,
      { status: res.status }
    )
  }

  if (!isPlainObject(data)) {
    throw makeCodedError('DAEMON_INVALID_RESPONSE', `HTTP ${res.status}: daemon returned non-object JSON response`, {
      status: res.status,
    })
  }

  return { status: res.status, data }
}

export async function applyPolicyToDaemon({
  daemonUrl,
  profile,
  token,
  sourceCycleId,
  reason,
  fetchImpl = globalThis.fetch,
  timeoutMs = 15000,
} = {}) {
  const base = normalizeDaemonUrl(daemonUrl)
  const canonicalProfile = canonicalize(assertValidPolicy(profile))
  const expectedSha = computePolicyId(canonicalProfile)

  const payload = {
    profile: canonicalProfile,
    ...(isNonEmptyString(sourceCycleId) ? { sourceCycleId: sourceCycleId.trim() } : {}),
    ...(isNonEmptyString(reason) ? { reason: reason.trim() } : {}),
  }

  const { status, data } = await fetchDaemonJson({
    url: `${base}/api/policy-profile`,
    method: 'PUT',
    headers: buildDaemonHeaders(token),
    body: JSON.stringify(payload),
    fetchImpl,
    timeoutMs,
    token,
    errorCode: 'DAEMON_APPLY_FAILED',
  })

  const actualSha = data?.active?.policySha256
  if (!isSha256Hex(actualSha) || actualSha !== expectedSha) {
    throw makeCodedError(
      'DAEMON_POLICY_SHA_MISMATCH',
      `daemon active policySha256 (${sanitizeToken(actualSha ?? 'missing', token)}) does not match expected (${expectedSha})`,
      {
        status,
        expectedPolicySha256: expectedSha,
        actualPolicySha256: actualSha ?? null,
      }
    )
  }

  return {
    ok: true,
    status,
    previousPolicySha256: data.previousPolicySha256 ?? null,
    policySha256: data.active.policySha256,
    version: data.active.version ?? null,
    canRollback: Boolean(data.active.canRollback),
  }
}

export async function rollbackDaemonPolicy({
  daemonUrl,
  token,
  fetchImpl = globalThis.fetch,
  timeoutMs = 15000,
} = {}) {
  const base = normalizeDaemonUrl(daemonUrl)
  const { status, data } = await fetchDaemonJson({
    url: `${base}/api/policy-profile/rollback`,
    method: 'POST',
    headers: buildDaemonHeaders(token),
    body: '{}',
    fetchImpl,
    timeoutMs,
    token,
    errorCode: 'DAEMON_ROLLBACK_FAILED',
  })

  return {
    ok: true,
    status,
    rolledBackFromSha256: data.rolledBackFromSha256 ?? null,
    policySha256: data?.active?.policySha256 ?? null,
    version: data?.active?.version ?? null,
    canRollback: Boolean(data?.active?.canRollback),
  }
}

export function readDaemonToken({ tokenFile, tokenEnv } = {}) {
  const hasFile = isNonEmptyString(tokenFile)
  const hasEnv = isNonEmptyString(tokenEnv)
  if (hasFile && hasEnv) {
    throw makeCodedError('INVALID_TOKEN_CONFIG', 'specify only one of --daemon-token-file or --daemon-token-env')
  }
  if (hasFile) {
    const filePath = tokenFile.trim()
    if (!existsSync(filePath)) {
      throw makeCodedError('FILE_NOT_FOUND', `daemon token file not found: ${filePath}`)
    }
    const raw = readFileSync(filePath, 'utf8')
    let parsed = null
    try {
      parsed = JSON.parse(raw)
    } catch {
      parsed = null
    }
    const token =
      isPlainObject(parsed) && typeof parsed.controlToken === 'string'
        ? parsed.controlToken.trim()
        : raw.trim()
    if (!token) {
      throw makeCodedError('EMPTY_DAEMON_TOKEN', `daemon token file is empty: ${filePath}`)
    }
    return token
  }
  if (hasEnv) {
    const envName = tokenEnv.trim()
    const val = process.env[envName]
    if (!isNonEmptyString(val)) {
      throw makeCodedError('MISSING_DAEMON_TOKEN_ENV', `environment variable not set or empty: ${envName}`)
    }
    return val.trim()
  }
  return undefined
}

// 7. CLI Entrypoint

function parseCliArgs(argv) {
  const flags = {}
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    if (!arg.startsWith('--')) continue
    const key = arg.slice(2)
    const next = argv[i + 1]
    flags[key] = next !== undefined && !next.startsWith('--') ? argv[++i] : true
  }
  return flags
}

function readJsonFile(filePath, label) {
  if (!isNonEmptyString(filePath) || !existsSync(filePath)) {
    throw makeCodedError('FILE_NOT_FOUND', `${label} file not found: ${filePath}`)
  }
  try {
    return JSON.parse(readFileSync(filePath, 'utf8'))
  } catch (err) {
    throw makeCodedError('INVALID_JSON', `invalid JSON in ${label} (${filePath}): ${err.message}`)
  }
}

async function runCli(argv) {
  const flags = parseCliArgs(argv)
  const trajectoriesPath = flags.trajectories
  const baselinePath = flags['baseline-policy']
  const candidatesPath = flags.candidates
  if (!isNonEmptyString(trajectoriesPath) || !isNonEmptyString(baselinePath) || !isNonEmptyString(candidatesPath)) {
    throw makeCodedError(
      'USAGE',
      'Usage: node policy-evo.mjs --trajectories <path> --baseline-policy <path> --candidates <path> [--held-out <path>] [--out-dir <path>] [--apply-daemon-url <url>] [--daemon-token-file <path> | --daemon-token-env <ENV>] [--auto-rollback-on-overfit] [--source-cycle-id <id>] [--json]'
    )
  }

  const trajectories = loadTrajectories(trajectoriesPath)
  const baselineRaw = readJsonFile(baselinePath, 'baseline-policy')
  const candidatesRaw = readJsonFile(candidatesPath, 'candidates')
  const heldOutSpec = isNonEmptyString(flags['held-out'])
    ? readJsonFile(flags['held-out'], 'held-out')
    : null

  const baselinePolicyId =
    isPlainObject(baselineRaw) && isNonEmptyString(baselineRaw.policyId ?? baselineRaw.id)
      ? String(baselineRaw.policyId ?? baselineRaw.id).trim()
      : 'baseline'

  const report = evaluatePolicyEvolution({
    baselinePolicy: baselineRaw,
    baselinePolicyId,
    candidates: candidatesRaw,
    trajectories,
    heldOutSpec,
  })

  const applyDaemonUrl = isNonEmptyString(flags['apply-daemon-url']) ? flags['apply-daemon-url'].trim() : null
  const autoRollbackOnOverfit = flags['auto-rollback-on-overfit'] === true
  const shouldApply = Boolean(applyDaemonUrl && report.decision === 'promote')
  const shouldRollback = Boolean(applyDaemonUrl && autoRollbackOnOverfit && report.rollback?.required === true)

  if (isNonEmptyString(flags['daemon-token-file']) && isNonEmptyString(flags['daemon-token-env'])) {
    throw makeCodedError('INVALID_TOKEN_CONFIG', 'specify only one of --daemon-token-file or --daemon-token-env')
  }

  if (shouldApply || shouldRollback) {
    const token = readDaemonToken({
      tokenFile: flags['daemon-token-file'],
      tokenEnv: flags['daemon-token-env'],
    })

    if (shouldApply) {
      const selectedCandidate = report.candidates.find(c => c.policyId === report.selectedPolicyId)
      if (!selectedCandidate) {
        throw makeCodedError('MISSING_SELECTED_POLICY', `selected policy not found: ${report.selectedPolicyId}`)
      }
      report.daemonApply = await applyPolicyToDaemon({
        daemonUrl: applyDaemonUrl,
        profile: selectedCandidate.policy,
        token,
        sourceCycleId: isNonEmptyString(flags['source-cycle-id']) ? flags['source-cycle-id'].trim() : undefined,
        reason: `policy-evo promote ${selectedCandidate.policyId}`,
      })
    }

    if (shouldRollback) {
      report.daemonRollback = await rollbackDaemonPolicy({
        daemonUrl: applyDaemonUrl,
        token,
      })
    }
  }

  if (isNonEmptyString(flags['out-dir'])) {
    mkdirSync(flags['out-dir'], { recursive: true })
    writeFileSync(
      join(flags['out-dir'], 'policy-evo-report.json'),
      `${JSON.stringify(report, null, 2)}\n`,
      'utf8'
    )
    writeFileSync(
      join(flags['out-dir'], 'rollback-pointer.json'),
      `${JSON.stringify(report.rollback, null, 2)}\n`,
      'utf8'
    )
  }

  console.log(JSON.stringify(report, null, 2))
}

if (import.meta.main) {
  try {
    await runCli(process.argv.slice(2))
  } catch (err) {
    console.error(JSON.stringify({ ok: false, code: err.code ?? 'ERROR', error: err.message }))
    process.exit(1)
  }
}
