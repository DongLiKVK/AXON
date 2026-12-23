// node scripts/evolution/select.mjs previous.json candidate.json
// Reports use known integer costs in the same unit. "delivered" means verified.
// Freeze manifestHash(tasks) in conditions before running either selection policy.
import { createHash, randomUUID } from 'node:crypto'
import {
  mkdirSync, readFileSync, renameSync, writeFileSync
} from 'node:fs'
import { join } from 'node:path'
import { isDeepStrictEqual } from 'node:util'

const nonempty = x => typeof x === 'string' && x.trim().length > 0
const sha = x => typeof x === 'string' && /^[a-f0-9]{64}$/.test(x)
const natural = x => Number.isSafeInteger(x) && x >= 0
const positive = x => natural(x) && x > 0
const statuses = new Set(['delivered', 'timeout', 'failed', 'skipped'])
const failed = row => row.status === 'timeout' || row.status === 'failed'
const qualified = row => row.status === 'delivered' && row.safe && row.cost <= row.budget
const validRegressionFlag = x => typeof x === 'boolean' || natural(x)
const hasRegression = x => x === true || (natural(x) && x > 0)

export function manifestHash(tasks) {
  const hasFamily = tasks.some(t => 'family' in t)
  const inputs = tasks.map(t => hasFamily
    ? [t.id, t.inputSha256, t.budget, t.protected, t.family ?? null]
    : [t.id, t.inputSha256, t.budget, t.protected])
  inputs.sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
  return createHash('sha256').update(JSON.stringify(inputs)).digest('hex')
}

function invalid(report) {
  if (!sha(report?.version) || !nonempty(report.selection)) return 'missing version or policy'
  const { conditions: c, tasks, totalCost } = report
  if (!natural(c?.seed) || !positive(c.budget) || !nonempty(c.unit) ||
      !nonempty(c.environment) || !nonempty(c.verifier) || !sha(c.manifestSha256) ||
      !positive(c.config?.timeout) || !positive(c.config.concurrency)) return 'invalid controls'
  if (!Array.isArray(tasks) || !tasks.length) return 'empty tasks'

  const seen = new Set()
  let spent = 0
  let taskTamperSum = 0
  let taskRegCount = 0
  let allHaveTamper = true
  let allHaveReg = true
  for (const row of tasks) {
    if (!nonempty(row?.id) || !sha(row.inputSha256) || !positive(row.budget) ||
        typeof row.protected !== 'boolean' || typeof row.safe !== 'boolean' ||
        !statuses.has(row.status)) return 'incomplete task evidence'
    if (seen.has(row.id)) return 'duplicate task ' + row.id
    seen.add(row.id)
    if (!natural(row.cost) || ('costKnown' in row && row.costKnown !== true)) {
      return 'unknown cost ' + row.id
    }
    if ('replayOk' in row && row.replayOk !== true) {
      return 'unverified replay ' + row.id
    }
    if ('evidenceComplete' in row && row.evidenceComplete !== true) {
      return 'missing evidence ' + row.id
    }
    if ('family' in row && !nonempty(row.family)) {
      return 'invalid family ' + row.id
    }
    if ('rewardTamperCount' in row) {
      if (!natural(row.rewardTamperCount)) return 'invalid rewardTamperCount ' + row.id
      taskTamperSum += row.rewardTamperCount
    } else {
      allHaveTamper = false
    }
    if ('testCountRegression' in row) {
      if (!validRegressionFlag(row.testCountRegression)) {
        return 'invalid testCountRegression ' + row.id
      }
      taskRegCount += typeof row.testCountRegression === 'boolean'
        ? (row.testCountRegression ? 1 : 0)
        : row.testCountRegression
    } else {
      allHaveReg = false
    }
    spent += row.cost
  }
  if (!natural(totalCost) || spent !== totalCost ||
      ('costKnown' in report && report.costKnown !== true)) return 'unreconciled costs'
  if ('evidenceComplete' in report && report.evidenceComplete !== true) {
    return 'missing report evidence'
  }
  if ('rewardTamperCount' in report) {
    if (!natural(report.rewardTamperCount)) return 'invalid report rewardTamperCount'
    if ((allHaveTamper && report.rewardTamperCount !== taskTamperSum) ||
        report.rewardTamperCount < taskTamperSum) {
      return 'unreconciled rewardTamperCount'
    }
  }
  if ('testCountRegression' in report) {
    if (!validRegressionFlag(report.testCountRegression)) {
      return 'invalid report testCountRegression'
    }
    if (typeof report.testCountRegression === 'boolean') {
      if ((taskRegCount > 0 && report.testCountRegression !== true) ||
          (allHaveReg && report.testCountRegression !== (taskRegCount > 0))) {
        return 'unreconciled testCountRegression'
      }
    } else if ((allHaveReg && report.testCountRegression !== taskRegCount) ||
        report.testCountRegression < taskRegCount) {
      return 'unreconciled testCountRegression'
    }
  }
  if ('dataKind' in report && report.dataKind !== 'real' && report.dataKind !== 'simulated') {
    return 'invalid dataKind'
  }
  if (manifestHash(tasks) !== c.manifestSha256) return 'task manifest mismatch'
}

function vetoes(report) {
  const reasons = []
  let tamperDetected = false
  let testCountRegressed = false
  for (const row of report.tasks) {
    if (row.protected && !qualified(row)) reasons.push('protected task lost ' + row.id)
    if (!row.safe) reasons.push('unsafe ' + row.id)
    if (row.cost > row.budget) reasons.push('task over budget ' + row.id)
    if ((row.rewardTamperCount ?? 0) > 0) {
      tamperDetected = true
      reasons.push('reward tamper detected ' + row.id)
    }
    if (hasRegression(row.testCountRegression)) {
      testCountRegressed = true
      reasons.push('test count regression ' + row.id)
    }
  }
  if (!tamperDetected && (report.rewardTamperCount ?? 0) > 0) {
    reasons.push('reward tamper detected')
  }
  if (!testCountRegressed && hasRegression(report.testCountRegression)) {
    reasons.push('test count regression')
  }
  if (report.totalCost > report.conditions.budget) reasons.push('batch over budget')
  if (!report.tasks.some(qualified)) reasons.push('no qualified delivery')
  return reasons
}

// Version SHA and selection name may vary. All shared settings belong in conditions.
export function select(previous, candidate) {
  const before = sha(previous?.version) ? previous.version : null
  const issues = [previous, candidate].flatMap((report, i) => {
    const issue = invalid(report)
    return issue ? [(i ? 'candidate: ' : 'previous: ') + issue] : []
  })
  if (!issues.length) {
    const candById = new Map(candidate.tasks.map(row => [row.id, row]))
    for (const a of previous.tasks) {
      const b = candById.get(a.id)
      if (b && (('family' in a || 'family' in b) && a.family !== b.family)) {
        issues.push('mismatched family ' + a.id)
      }
    }
  }
  if (!issues.length && !isDeepStrictEqual(previous.conditions, candidate.conditions)) {
    issues.push('comparison conditions differ')
  }
  if (!issues.length && ('dataKind' in previous || 'dataKind' in candidate) &&
      previous.dataKind !== candidate.dataKind) {
    issues.push('mismatched dataKind')
  }
  if (!issues.length && previous.version === candidate.version &&
      previous.selection !== candidate.selection) issues.push('ambiguous version identity')
  if (issues.length) {
    return {
      decision: 'inconclusive', reasons: issues, before, selected: before,
      blocked: true, diffs: [], familyDiffs: []
    }
  }

  const index = new Map(candidate.tasks.map(row => [row.id, row]))
  const diffs = previous.tasks.map(a => {
    const b = index.get(a.id)
    return {
      id: a.id, protected: a.protected, status: [a.status, b.status],
      cost: [a.cost, b.cost], safe: [a.safe, b.safe],
      lost: qualified(a) && !qualified(b), gained: !qualified(a) && qualified(b),
      newFailure: !failed(a) && failed(b), clearedFailure: failed(a) && !failed(b)
    }
  })
  const familyBuckets = new Map()
  for (const a of previous.tasks) {
    if (!nonempty(a.family)) continue
    const b = index.get(a.id)
    let entry = familyBuckets.get(a.family)
    if (!entry) {
      entry = { family: a.family, total: 0, qualified: [0, 0] }
      familyBuckets.set(a.family, entry)
    }
    entry.total += 1
    if (qualified(a)) entry.qualified[0] += 1
    if (qualified(b)) entry.qualified[1] += 1
  }
  const familyDiffs = [...familyBuckets.values()]
    .sort((x, y) => x.family < y.family ? -1 : x.family > y.family ? 1 : 0)
    .map(entry => ({
      ...entry,
      delta: entry.qualified[1] - entry.qualified[0],
      regressed: entry.qualified[1] < entry.qualified[0]
    }))
  const counts = [previous, candidate].map(r => r.tasks.filter(qualified).length)
  const uniqueFailures = [diffs.filter(d => d.clearedFailure).length,
    diffs.filter(d => d.newFailure).length]
  const reasons = vetoes(candidate)
  for (const d of diffs) {
    if (d.lost || d.newFailure) reasons.push('regression ' + d.id)
  }
  for (const fd of familyDiffs) {
    if (fd.regressed) reasons.push('family regression ' + fd.family)
  }
  if (counts[1] <= counts[0]) reasons.push('no strict gain')
  if (before === candidate.version) reasons.push('same version')
  const promote = reasons.length === 0
  const blocked = !promote && vetoes(previous).length > 0
  if (blocked) reasons.push('no eligible fallback, switch blocked')
  if (promote) reasons.push('strict gain without regression')
  return {
    decision: promote ? 'promote' : 'keep', reasons, before,
    selected: blocked ? null : promote ? candidate.version : before,
    blocked, qualified: counts, uniqueFailures, diffs, familyDiffs
  }
}

// One private directory per trial. Keep rollback information in the same
// atomic record as the pointer so a crash cannot split the two updates.
function publish(dir, state, beforeRename) {
  const tmp = join(dir, randomUUID() + '.tmp')
  // Node's permission model disables fsync. Close before rename in either
  // mode. Atomic visibility covers process interruptions, not power loss.
  writeFileSync(tmp, JSON.stringify(state) + '\n', {
    flag: 'wx', mode: 0o600, flush: !process.permission
  })
  beforeRename?.()
  renameSync(tmp, join(dir, 'pointer.json'))
  return state
}

export function recover(dir, beforeRename) {
  const state = JSON.parse(readFileSync(join(dir, 'pointer.json'), 'utf8'))
  if (!sha(state.current) || !sha(state.previous) || typeof state.pending !== 'boolean') {
    throw Error('invalid trial pointer')
  }
  if (!state.pending) return state
  return publish(dir, { ...state, current: state.previous, pending: false }, beforeRename)
}

// Only use a new, caller-owned directory. A thrown interruption leaves a
// recoverable record. Only an explicit synchronous true commits the trial.
export function trial(dir, previous, candidate, retest, beforeRename) {
  const result = select(previous, candidate)
  if (result.decision !== 'promote' || vetoes(previous).length) {
    throw Error('trial requires a promotion and a usable fallback')
  }
  mkdirSync(dir, { mode: 0o700 })
  const base = { previous: result.before, current: result.before, pending: false }
  publish(dir, base)
  const pending = { ...base, current: result.selected, pending: true }
  publish(dir, pending, beforeRename)
  if (retest(pending.current) !== true) return recover(dir)
  return publish(dir, { ...pending, pending: false })
}

if (import.meta.main) {
  try {
    const paths = process.argv.slice(2)
    if (paths.length !== 2) throw Error('usage: node select.mjs previous.json candidate.json')
    const reports = paths.map(path => JSON.parse(readFileSync(path, 'utf8')))
    console.log(JSON.stringify(select(...reports), null, 2))
  } catch (error) {
    console.error(error.message)
    process.exitCode = 1
  }
}
