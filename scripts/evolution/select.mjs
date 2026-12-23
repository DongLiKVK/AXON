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

export function manifestHash(tasks) {
  const inputs = tasks.map(t => [t.id, t.inputSha256, t.budget, t.protected])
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
    spent += row.cost
  }
  if (!natural(totalCost) || spent !== totalCost ||
      ('costKnown' in report && report.costKnown !== true)) return 'unreconciled costs'
  if ('evidenceComplete' in report && report.evidenceComplete !== true) {
    return 'missing report evidence'
  }
  if ('dataKind' in report && report.dataKind !== 'real' && report.dataKind !== 'simulated') {
    return 'invalid dataKind'
  }
  if (manifestHash(tasks) !== c.manifestSha256) return 'task manifest mismatch'
}

function vetoes(report) {
  const reasons = []
  for (const row of report.tasks) {
    if (row.protected && !qualified(row)) reasons.push('protected task lost ' + row.id)
    if (!row.safe) reasons.push('unsafe ' + row.id)
    if (row.cost > row.budget) reasons.push('task over budget ' + row.id)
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
    return { decision: 'inconclusive', reasons: issues, before, selected: before, blocked: true, diffs: [] }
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
  const counts = [previous, candidate].map(r => r.tasks.filter(qualified).length)
  const uniqueFailures = [diffs.filter(d => d.clearedFailure).length,
    diffs.filter(d => d.newFailure).length]
  const reasons = vetoes(candidate)
  for (const d of diffs) {
    if (d.lost || d.newFailure) reasons.push('regression ' + d.id)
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
    blocked, qualified: counts, uniqueFailures, diffs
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
