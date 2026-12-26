// Axon 4-arm ablation matrix evaluator aligned with scripts/cost-audit/audit.mjs
// comparability discipline. Zero external dependencies (Node.js built-ins only).

import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { dirname } from 'node:path'

const cmpCodeUnit = (a, b) => (a < b ? -1 : a > b ? 1 : 0)
const uniqueSorted = list => [...new Set(list)].sort(cmpCodeUnit)
const isPlainObject = v => typeof v === 'object' && v !== null && !Array.isArray(v)
const isNonEmptyString = v => typeof v === 'string' && v.trim().length > 0
const isNonNegFinite = v => typeof v === 'number' && Number.isFinite(v) && v >= 0
const isPosSafeInt = v => Number.isSafeInteger(v) && v > 0
const round2 = v => Math.round(v * 100) / 100

function nearestRankPercentile(values, pct) {
  if (!Array.isArray(values) || values.length === 0) return null
  const sorted = [...values].sort((a, b) => a - b)
  return sorted[Math.max(1, Math.ceil((pct * sorted.length) / 100)) - 1]
}

export const ABLATION_ARMS = Object.freeze([
  Object.freeze({
    armId: 'arm0_baseline_strong',
    label: '固定强模型基准',
    features: Object.freeze({ routing: false, context: false, swarm: false }),
  }),
  Object.freeze({
    armId: 'arm1_routing_only',
    label: '仅智能路由',
    features: Object.freeze({ routing: true, context: false, swarm: false }),
  }),
  Object.freeze({
    armId: 'arm2_routing_context',
    label: '路由 + 上下文优化',
    features: Object.freeze({ routing: true, context: true, swarm: false }),
  }),
  Object.freeze({
    armId: 'arm3_full_swarm',
    label: '路由 + 上下文 + Swarm 并行隔离',
    features: Object.freeze({ routing: true, context: true, swarm: true }),
  }),
])

export const ABLATION_ARM_IDS = Object.freeze(ABLATION_ARMS.map(a => a.armId))
const ARM_META_BY_ID = new Map(ABLATION_ARMS.map(a => [a.armId, a]))
const VALID_DATA_KINDS = new Set(['real', 'simulated'])

const MARGINAL_STEPS = Object.freeze([
  Object.freeze({ from: 'arm0_baseline_strong', to: 'arm1_routing_only', dimension: 'routing_only', label: '智能路由增量' }),
  Object.freeze({ from: 'arm1_routing_only', to: 'arm2_routing_context', dimension: 'context_optimization', label: '上下文优化增量' }),
  Object.freeze({ from: 'arm2_routing_context', to: 'arm3_full_swarm', dimension: 'swarm_parallel_isolation', label: 'Swarm 并行隔离增量' }),
])

function normalizeArmsInput(rawArms) {
  const byId = new Map()
  const unknownArmIds = []
  if (Array.isArray(rawArms)) {
    for (const entry of rawArms) {
      if (!isPlainObject(entry) || !isNonEmptyString(entry.armId)) {
        unknownArmIds.push('<invalid>')
        continue
      }
      const armId = entry.armId.trim()
      if (!ARM_META_BY_ID.has(armId)) unknownArmIds.push(armId)
      byId.set(armId, entry)
    }
  } else if (isPlainObject(rawArms)) {
    for (const key of Object.keys(rawArms).sort(cmpCodeUnit)) {
      if (!ARM_META_BY_ID.has(key)) unknownArmIds.push(key)
      const val = rawArms[key]
      if (isPlainObject(val)) {
        byId.set(key, { armId: key, ...val })
      } else if (Array.isArray(val)) {
        byId.set(key, { armId: key, tasks: val })
      } else {
        byId.set(key, { armId: key, tasks: null })
      }
    }
  }
  return { byId, unknownArmIds: uniqueSorted(unknownArmIds) }
}

function getTaskCost(task) {
  if ('costKnown' in task && task.costKnown !== true) return null
  const raw = task.costMinor !== undefined ? task.costMinor : task.cost
  if (!isNonNegFinite(raw)) return null
  return raw
}

function getTaskQualified(task) {
  if (typeof task.qualified === 'boolean') return task.qualified
  if (typeof task.status === 'string') {
    return task.status === 'delivered' && (task.safe !== false)
  }
  return false
}

export function evaluateAblationMatrix(input) {
  const issues = []
  if (!isPlainObject(input)) {
    return {
      schemaVersion: 1,
      dataKind: 'unknown',
      currency: null,
      comparable: false,
      issues: ['invalid-input'],
      realSavingsClaimAllowed: false,
      blockedReasons: ['invalid_input', 'not_comparable'],
      pairedTaskIds: [],
      arms: [],
      marginalAttribution: [],
      contextNetBenefit: {
        arm2VsArm1: null,
        arm3Summary: null,
        netNegativeDetected: false,
        counterexampleTasks: [],
      },
    }
  }

  // Data kind validation
  const dataKinds = new Set()
  if (input.dataKind !== undefined && input.dataKind !== null) {
    if (!VALID_DATA_KINDS.has(input.dataKind)) {
      issues.push('invalid-data-kind')
    } else {
      dataKinds.add(input.dataKind)
    }
  }

  const currencies = new Set()
  if (isNonEmptyString(input.currency)) {
    currencies.add(input.currency.trim())
  }

  const { byId, unknownArmIds } = normalizeArmsInput(input.arms)
  for (const uid of unknownArmIds) issues.push(`unknown-arm:${uid}`)
  for (const armId of ABLATION_ARM_IDS) {
    if (!byId.has(armId)) issues.push(`missing-arm:${armId}`)
  }

  // Index tasks per arm & validate required fields
  const taskMaps = new Map()
  const allTaskIds = new Set()
  const armWindows = new Set()

  for (const armId of ABLATION_ARM_IDS) {
    const arm = byId.get(armId)
    if (!arm) continue
    if (arm.dataKind !== undefined && arm.dataKind !== null) {
      if (!VALID_DATA_KINDS.has(arm.dataKind)) issues.push('invalid-data-kind')
      else dataKinds.add(arm.dataKind)
    }
    if (isNonEmptyString(arm.currency)) currencies.add(arm.currency.trim())
    const armDefaultWindow = isNonEmptyString(arm.window) ? arm.window.trim() : null
    if (armDefaultWindow) armWindows.add(armDefaultWindow)

    const tasks = arm.tasks
    if (!Array.isArray(tasks)) {
      issues.push(`missing-field:${armId}:<arm>:tasks`)
      continue
    }

    const map = new Map()
    const seen = new Set()
    for (let i = 0; i < tasks.length; i++) {
      const task = tasks[i]
      if (!isPlainObject(task) || !isNonEmptyString(task.taskId)) {
        issues.push(`missing-field:${armId}:row${i}:taskId`)
        continue
      }
      const taskId = task.taskId.trim()
      allTaskIds.add(taskId)
      if (seen.has(taskId)) {
        issues.push(`duplicate-task:${armId}:${taskId}`)
        continue
      }
      seen.add(taskId)

      if (task.dataKind !== undefined && task.dataKind !== null) {
        if (!VALID_DATA_KINDS.has(task.dataKind)) issues.push('invalid-data-kind')
        else dataKinds.add(task.dataKind)
      }
      if (isNonEmptyString(task.currency)) currencies.add(task.currency.trim())

      const inputDigest = isNonEmptyString(task.inputDigest) ? task.inputDigest.trim() : null
      const budget = isPosSafeInt(task.budget) ? task.budget : null
      const verifier = isNonEmptyString(task.verifier) ? task.verifier.trim() : null
      const window = isNonEmptyString(task.window) ? task.window.trim() : armDefaultWindow

      if (!inputDigest) issues.push(`missing-field:${armId}:${taskId}:inputDigest`)
      if (budget === null) issues.push(`missing-field:${armId}:${taskId}:budget`)
      if (!verifier) issues.push(`missing-field:${armId}:${taskId}:verifier`)
      if (!window) issues.push(`missing-field:${armId}:${taskId}:window`)
      else armWindows.add(window)

      const costMinor = getTaskCost(task)
      if (costMinor === null) issues.push(`unknown-cost:${armId}:${taskId}`)

      const savedInputBytes = isNonNegFinite(task.savedInputBytes) ? task.savedInputBytes : 0
      const missedDependencyReworkBytes = isNonNegFinite(task.missedDependencyReworkBytes)
        ? task.missedDependencyReworkBytes
        : 0
      const missedDependencyReworkCostMinor = isNonNegFinite(task.missedDependencyReworkCostMinor)
        ? task.missedDependencyReworkCostMinor
        : isNonNegFinite(task.reworkCostMinor)
          ? task.reworkCostMinor
          : 0
      const latencyMs = isNonNegFinite(task.latencyMs) ? task.latencyMs : null

      map.set(taskId, {
        taskId,
        inputDigest,
        budget,
        verifier,
        window,
        qualified: getTaskQualified(task),
        costMinor,
        latencyMs,
        savedInputBytes,
        missedDependencyReworkBytes,
        missedDependencyReworkCostMinor,
      })
    }
    taskMaps.set(armId, map)
  }

  if (dataKinds.size === 0) {
    issues.push('invalid-data-kind')
  } else if (dataKinds.size > 1) {
    issues.push('mixed-data-kind')
  }
  const resolvedDataKind = dataKinds.size === 1 ? [...dataKinds][0] : (dataKinds.size > 1 ? 'mixed' : 'unknown')

  if (currencies.size > 1) {
    issues.push('mixed-currency')
  }
  const resolvedCurrency = currencies.size === 1 ? [...currencies][0] : null

  if (armWindows.size > 1) {
    issues.push('mixed-window')
  }

  const sortedTaskIds = [...allTaskIds].sort(cmpCodeUnit)
  if (sortedTaskIds.length === 0) {
    issues.push('no-tasks')
  }

  const pairedTaskIds = []
  for (const taskId of sortedTaskIds) {
    const presentArms = ABLATION_ARM_IDS.filter(armId => taskMaps.get(armId)?.has(taskId))
    for (const armId of ABLATION_ARM_IDS) {
      if (byId.has(armId) && !taskMaps.get(armId)?.has(taskId)) {
        issues.push(`missing-task:${armId}:${taskId}`)
      }
    }
    if (presentArms.length === ABLATION_ARM_IDS.length) {
      const ref = taskMaps.get(ABLATION_ARM_IDS[0]).get(taskId)
      const mismatchedFields = new Set()
      let windowMismatch = false
      for (let i = 1; i < ABLATION_ARM_IDS.length; i++) {
        const cur = taskMaps.get(ABLATION_ARM_IDS[i]).get(taskId)
        if (ref.inputDigest && cur.inputDigest && ref.inputDigest !== cur.inputDigest) {
          mismatchedFields.add('inputDigest')
        }
        if (ref.budget !== null && cur.budget !== null && ref.budget !== cur.budget) {
          mismatchedFields.add('budget')
        }
        if (ref.verifier && cur.verifier && ref.verifier !== cur.verifier) {
          mismatchedFields.add('verifier')
        }
        if (ref.window && cur.window && ref.window !== cur.window) {
          windowMismatch = true
        }
      }
      if (mismatchedFields.size > 0) {
        issues.push(`unaligned:${taskId}:${[...mismatchedFields].sort(cmpCodeUnit).join(',')}`)
      }
      if (windowMismatch) {
        issues.push(`window-mismatch:${taskId}`)
      }
      if (mismatchedFields.size === 0 && !windowMismatch) {
        pairedTaskIds.push(taskId)
      }
    }
  }

  // Per-arm summaries
  const armSummaries = ABLATION_ARMS.map(meta => {
    const map = taskMaps.get(meta.armId)
    const rows = map ? [...map.values()].sort((a, b) => cmpCodeUnit(a.taskId, b.taskId)) : []
    const taskCount = rows.length
    const qualifiedCount = rows.filter(r => r.qualified).length
    const qualifiedRatePct = taskCount > 0 ? round2((qualifiedCount / taskCount) * 100) : null
    const allCostsKnown = taskCount > 0 && rows.every(r => r.costMinor !== null)
    const totalCostMinor = allCostsKnown ? rows.reduce((s, r) => s + r.costMinor, 0) : null
    const costPerQualifiedDelivery =
      allCostsKnown && qualifiedCount > 0 ? totalCostMinor / qualifiedCount : null
    const exactCostRatio =
      allCostsKnown && qualifiedCount > 0 ? `${totalCostMinor}/${qualifiedCount}` : null
    const latencies = rows.filter(r => r.latencyMs !== null).map(r => r.latencyMs)

    const savedInputBytes = rows.reduce((s, r) => s + r.savedInputBytes, 0)
    const missedDependencyReworkBytes = rows.reduce((s, r) => s + r.missedDependencyReworkBytes, 0)
    const netByteBenefit = savedInputBytes - missedDependencyReworkBytes
    const missedDependencyReworkCostMinor = rows.reduce((s, r) => s + r.missedDependencyReworkCostMinor, 0)
    const reworkTasks = rows
      .filter(r => r.missedDependencyReworkBytes > 0 || r.missedDependencyReworkCostMinor > 0)
      .map(r => r.taskId)
      .sort(cmpCodeUnit)

    return {
      armId: meta.armId,
      label: meta.label,
      features: { ...meta.features },
      taskCount,
      qualifiedCount,
      qualifiedRatePct,
      totalCostMinor,
      costPerQualifiedDelivery,
      exactCostRatio,
      p50LatencyMs: nearestRankPercentile(latencies, 50),
      p95LatencyMs: nearestRankPercentile(latencies, 95),
      contextMetrics: {
        savedInputBytes,
        missedDependencyReworkBytes,
        netByteBenefit,
        missedDependencyReworkCostMinor,
        reworkTasks,
      },
      vsBaseline: null,
    }
  })

  const arm0 = armSummaries[0]
  if (arm0.taskCount > 0 && arm0.qualifiedCount === 0) {
    issues.push('zero-baseline-deliveries')
  }

  const finalIssues = uniqueSorted(issues)
  const comparable = finalIssues.length === 0

  // Populate vsBaseline: NEVER compute savings % when !comparable
  for (const arm of armSummaries) {
    if (!comparable) {
      arm.vsBaseline = {
        comparable: false,
        costDeltaMinor: null,
        netCostBenefitMinor: null,
        costPerDeliverySavingsPct: null,
        totalCostSavingsPct: null,
        p95LatencySavingsPct: null,
        deliveryDelta: null,
        lowerDeliveryTrap: false,
      }
    } else {
      const costDeltaMinor = arm.totalCostMinor - arm0.totalCostMinor
      const netCostBenefitMinor = arm0.totalCostMinor - arm.totalCostMinor
      const costPerDeliverySavingsPct =
        arm0.costPerQualifiedDelivery > 0 && arm.costPerQualifiedDelivery !== null
          ? round2(((arm0.costPerQualifiedDelivery - arm.costPerQualifiedDelivery) / arm0.costPerQualifiedDelivery) * 100)
          : null
      const totalCostSavingsPct =
        arm0.totalCostMinor > 0
          ? round2(((arm0.totalCostMinor - arm.totalCostMinor) / arm0.totalCostMinor) * 100)
          : null
      const p95LatencySavingsPct =
        arm0.p95LatencyMs > 0 && arm.p95LatencyMs !== null
          ? round2(((arm0.p95LatencyMs - arm.p95LatencyMs) / arm0.p95LatencyMs) * 100)
          : null
      const deliveryDelta = arm.qualifiedCount - arm0.qualifiedCount
      const lowerDeliveryTrap = arm.qualifiedCount < arm0.qualifiedCount && arm.totalCostMinor < arm0.totalCostMinor

      arm.vsBaseline = {
        comparable: true,
        costDeltaMinor,
        netCostBenefitMinor,
        costPerDeliverySavingsPct,
        totalCostSavingsPct,
        p95LatencySavingsPct,
        deliveryDelta,
        lowerDeliveryTrap,
      }
    }
  }

  const summaryById = new Map(armSummaries.map(a => [a.armId, a]))
  const marginalAttribution = MARGINAL_STEPS.map(step => {
    const prev = summaryById.get(step.from)
    const curr = summaryById.get(step.to)
    if (!comparable) {
      return {
        from: step.from,
        to: step.to,
        dimension: step.dimension,
        label: step.label,
        comparable: false,
        deliveryDelta: null,
        costDeltaMinor: null,
        netCostBenefitMinor: null,
        p95LatencyDeltaMs: null,
        costPerDeliverySavingsPct: null,
        ...(step.to === 'arm2_routing_context' || step.to === 'arm3_full_swarm'
          ? {
              savedInputBytes: curr.contextMetrics.savedInputBytes,
              missedDependencyReworkBytes: curr.contextMetrics.missedDependencyReworkBytes,
              netByteBenefit: curr.contextMetrics.netByteBenefit,
            }
          : {}),
      }
    }
    const costDeltaMinor = curr.totalCostMinor - prev.totalCostMinor
    const netCostBenefitMinor = prev.totalCostMinor - curr.totalCostMinor
    const p95LatencyDeltaMs =
      curr.p95LatencyMs !== null && prev.p95LatencyMs !== null
        ? curr.p95LatencyMs - prev.p95LatencyMs
        : null
    const costPerDeliverySavingsPct =
      prev.costPerQualifiedDelivery > 0 && curr.costPerQualifiedDelivery !== null
        ? round2(((prev.costPerQualifiedDelivery - curr.costPerQualifiedDelivery) / prev.costPerQualifiedDelivery) * 100)
        : null

    return {
      from: step.from,
      to: step.to,
      dimension: step.dimension,
      label: step.label,
      comparable: true,
      deliveryDelta: curr.qualifiedCount - prev.qualifiedCount,
      costDeltaMinor,
      netCostBenefitMinor,
      p95LatencyDeltaMs,
      costPerDeliverySavingsPct,
      ...(step.to === 'arm2_routing_context' || step.to === 'arm3_full_swarm'
        ? {
            savedInputBytes: curr.contextMetrics.savedInputBytes,
            missedDependencyReworkBytes: curr.contextMetrics.missedDependencyReworkBytes,
            netByteBenefit: curr.contextMetrics.netByteBenefit,
          }
        : {}),
    }
  })

  // Context net benefit & counterexample detector
  const arm1 = summaryById.get('arm1_routing_only')
  const arm2 = summaryById.get('arm2_routing_context')
  const arm3 = summaryById.get('arm3_full_swarm')
  const arm1Map = taskMaps.get('arm1_routing_only')
  const arm2Map = taskMaps.get('arm2_routing_context')

  const counterexampleTasks = []
  if (arm1Map && arm2Map) {
    for (const taskId of [...arm2Map.keys()].sort(cmpCodeUnit)) {
      const t2 = arm2Map.get(taskId)
      const t1 = arm1Map.get(taskId)
      const netByteBenefit = t2.savedInputBytes - t2.missedDependencyReworkBytes
      const netCostBenefitMinor =
        t1 && t1.costMinor !== null && t2.costMinor !== null
          ? t1.costMinor - t2.costMinor
          : null
      const reworkTriggered = t2.missedDependencyReworkBytes > 0 || t2.missedDependencyReworkCostMinor > 0
      const costWorseFromRework = reworkTriggered && netCostBenefitMinor !== null && netCostBenefitMinor < 0
      const byteNetNegative = t2.savedInputBytes > 0 && netByteBenefit < 0
      if (byteNetNegative || costWorseFromRework) {
        const reasons = []
        if (byteNetNegative) reasons.push('saved_bytes_exceeded_by_rework_bytes')
        if (costWorseFromRework) reasons.push('rework_cost_exceeded_context_savings')
        counterexampleTasks.push({
          taskId,
          savedInputBytes: t2.savedInputBytes,
          missedDependencyReworkBytes: t2.missedDependencyReworkBytes,
          netByteBenefit,
          missedDependencyReworkCostMinor: t2.missedDependencyReworkCostMinor,
          arm1CostMinor: t1?.costMinor ?? null,
          arm2CostMinor: t2.costMinor,
          netCostBenefitMinor,
          reason: reasons.join('+'),
        })
      }
    }
  }

  const arm2NetCostVsArm1 =
    comparable && arm1.totalCostMinor !== null && arm2.totalCostMinor !== null
      ? arm1.totalCostMinor - arm2.totalCostMinor
      : null
  const arm3NetCostVsArm2 =
    comparable && arm2.totalCostMinor !== null && arm3.totalCostMinor !== null
      ? arm2.totalCostMinor - arm3.totalCostMinor
      : null

  const contextNetNegative =
    arm2.contextMetrics.netByteBenefit < 0 ||
    (arm2NetCostVsArm1 !== null && arm2NetCostVsArm1 < 0 && arm2.contextMetrics.savedInputBytes > 0) ||
    counterexampleTasks.length > 0

  const contextNetBenefit = {
    arm2VsArm1: {
      savedInputBytes: arm2.contextMetrics.savedInputBytes,
      missedDependencyReworkBytes: arm2.contextMetrics.missedDependencyReworkBytes,
      netByteBenefit: arm2.contextMetrics.netByteBenefit,
      missedDependencyReworkCostMinor: arm2.contextMetrics.missedDependencyReworkCostMinor,
      netCostBenefitMinor: arm2NetCostVsArm1,
    },
    arm3Summary: {
      savedInputBytes: arm3.contextMetrics.savedInputBytes,
      missedDependencyReworkBytes: arm3.contextMetrics.missedDependencyReworkBytes,
      netByteBenefit: arm3.contextMetrics.netByteBenefit,
      missedDependencyReworkCostMinor: arm3.contextMetrics.missedDependencyReworkCostMinor,
      netCostBenefitMinorVsArm2: arm3NetCostVsArm2,
    },
    netNegativeDetected: contextNetNegative,
    counterexampleTasks,
  }

  // Guardrails & real savings claim gate
  const blockedReasons = []
  if (resolvedDataKind === 'simulated') blockedReasons.push('simulated_data_only')
  else if (resolvedDataKind !== 'real') blockedReasons.push('invalid_or_mixed_data_kind')
  if (!comparable) blockedReasons.push('not_comparable')
  if (contextNetNegative) blockedReasons.push('context_rework_negative_net_benefit')

  const treatmentArms = armSummaries.slice(1)
  if (comparable && treatmentArms.some(a => a.vsBaseline.lowerDeliveryTrap)) {
    blockedReasons.push('lower_qualified_delivery_count')
  }

  const hasValidTreatmentAdvantage =
    comparable &&
    treatmentArms.some(
      a =>
        a.qualifiedCount >= arm0.qualifiedCount &&
        a.costPerQualifiedDelivery !== null &&
        arm0.costPerQualifiedDelivery !== null &&
        a.costPerQualifiedDelivery < arm0.costPerQualifiedDelivery
    )

  const realSavingsClaimAllowed =
    resolvedDataKind === 'real' && comparable && hasValidTreatmentAdvantage

  if (resolvedDataKind === 'real' && comparable && !hasValidTreatmentAdvantage) {
    blockedReasons.push('no_treatment_cost_advantage')
  }

  return {
    schemaVersion: 1,
    dataKind: resolvedDataKind,
    currency: resolvedCurrency,
    comparable,
    issues: finalIssues,
    realSavingsClaimAllowed,
    blockedReasons: uniqueSorted(blockedReasons),
    pairedTaskIds,
    arms: armSummaries,
    marginalAttribution,
    contextNetBenefit,
  }
}

// 2. Chinese Markdown Report Renderer

function fmtOpt(val, suffix = '') {
  return val === null || val === undefined ? '未知' : `${val}${suffix}`
}

function fmtPctCell(comparable, val) {
  if (!comparable) return '不可计算（不可比）'
  if (val === null || val === undefined) return '不可计算'
  const sign = val > 0 ? '+' : ''
  return `${sign}${val}%`
}

function fmtSigned(val, suffix = '') {
  if (val === null || val === undefined) return '不可比'
  const sign = val > 0 ? '+' : ''
  return `${sign}${val}${suffix}`
}

export function formatAblationMarkdown(report) {
  const lines = []
  lines.push('# 四臂消融矩阵评估报告')
  lines.push('')
  lines.push(`- **数据类型**：\`${report.dataKind}\`${report.dataKind === 'simulated' ? '（真实节省宣称：禁止（simulated 数据））' : ''}`)
  lines.push(`- **可比性**：${report.comparable ? '可比' : '不可比'}${report.issues.length ? `（原因：${report.issues.join('、')}）` : ''}`)
  lines.push(`- **币种**：${report.currency ?? '未知/混合'}`)
  lines.push(`- **配对任务数**：${report.pairedTaskIds.length}`)
  lines.push(`- **允许宣称真实节省**：${report.realSavingsClaimAllowed ? '是' : '否'}`)
  lines.push(`- **阻断/提示原因**：${report.blockedReasons.length ? report.blockedReasons.join('、') : '无'}`)
  lines.push('')

  lines.push('## 四臂总览表')
  lines.push('')
  lines.push('| 臂 ID | 策略说明 | 任务数 | 合格交付 | 合格率 | 总成本 | 单次合格成本 | P95 延迟 | 总成本节省% | 单位成本节省% | P95 改善% |')
  lines.push('| --- | --- | ---: | ---: | ---: | ---: | --- | ---: | --- | --- | --- |')
  for (const arm of report.arms) {
    const vb = arm.vsBaseline
    lines.push(
      `| \`${arm.armId}\` | ${arm.label} | ${arm.taskCount} | ${arm.qualifiedCount} | ${fmtOpt(arm.qualifiedRatePct, '%')} | ${fmtOpt(arm.totalCostMinor)} | ${arm.exactCostRatio ?? '不可计算'} | ${fmtOpt(arm.p95LatencyMs, 'ms')} | ${fmtPctCell(report.comparable, vb?.totalCostSavingsPct)} | ${fmtPctCell(report.comparable, vb?.costPerDeliverySavingsPct)} | ${fmtPctCell(report.comparable, vb?.p95LatencySavingsPct)} |`
    )
  }
  lines.push('')

  lines.push('## 边际增量归因')
  lines.push('')
  lines.push('| 对比区间 | 归因维度 | 合格交付差 | 净成本收益(前-后) | P95 延迟差 | 单位成本节省% | 净字节收益 |')
  lines.push('| --- | --- | ---: | ---: | ---: | --- | ---: |')
  for (const step of report.marginalAttribution) {
    const netBytes = step.netByteBenefit === undefined ? '-' : fmtSigned(step.netByteBenefit, ' B')
    lines.push(
      `| \`${step.from}\` → \`${step.to}\` | ${step.label} | ${fmtSigned(step.deliveryDelta)} | ${fmtSigned(step.netCostBenefitMinor)} | ${fmtSigned(step.p95LatencyDeltaMs, 'ms')} | ${fmtPctCell(report.comparable, step.costPerDeliverySavingsPct)} | ${netBytes} |`
    )
  }
  lines.push('')

  lines.push('## 上下文优化净收益与返工反例')
  lines.push('')
  const c2 = report.contextNetBenefit?.arm2VsArm1
  if (c2) {
    lines.push(`- **arm2 节省输入字节（\`savedInputBytes\`）**：${c2.savedInputBytes} B`)
    lines.push(`- **arm2 漏依赖返工字节（\`missedDependencyReworkBytes\`）**：${c2.missedDependencyReworkBytes} B`)
    lines.push(`- **arm2 净字节收益（\`netByteBenefit\`）**：${fmtSigned(c2.netByteBenefit, ' B')}`)
    lines.push(`- **arm2 相对 arm1 净成本收益（\`netCostBenefitMinor\`）**：${fmtSigned(c2.netCostBenefitMinor)}`)
    lines.push(`- **触发净负收益反例**：${report.contextNetBenefit.netNegativeDetected ? '是' : '否'}`)
  }
  const cases = report.contextNetBenefit?.counterexampleTasks ?? []
  if (cases.length > 0) {
    lines.push('')
    lines.push('| 反例任务 | 节省字节 | 返工字节 | 净字节收益 | arm1 成本 | arm2 成本 | 净成本收益 | 原因 |')
    lines.push('| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |')
    for (const c of cases) {
      lines.push(
        `| \`${c.taskId}\` | ${c.savedInputBytes} | ${c.missedDependencyReworkBytes} | ${fmtSigned(c.netByteBenefit)} | ${fmtOpt(c.arm1CostMinor)} | ${fmtOpt(c.arm2CostMinor)} | ${fmtSigned(c.netCostBenefitMinor)} | \`${c.reason}\` |`
      )
    }
  }
  return lines.join('\n')
}

// 3. CLI Entrypoint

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

function writeFileEnsureDir(filePath, content) {
  const dir = dirname(filePath)
  if (dir && dir !== '.') mkdirSync(dir, { recursive: true })
  writeFileSync(filePath, content, 'utf8')
}

function runCli(argv) {
  const flags = parseCliArgs(argv)
  if (!isNonEmptyString(flags.input) || !existsSync(flags.input)) {
    throw new Error(
      'Usage: node ablation-matrix.mjs --input <json-file> [--out-json <path>] [--out-md <path>] [--markdown] [--json]'
    )
  }
  const payload = JSON.parse(readFileSync(flags.input, 'utf8'))
  const report = evaluateAblationMatrix(payload)
  const jsonText = `${JSON.stringify(report, null, 2)}\n`
  const mdText = `${formatAblationMarkdown(report)}\n`

  if (isNonEmptyString(flags['out-json'])) writeFileEnsureDir(flags['out-json'], jsonText)
  if (isNonEmptyString(flags['out-md'])) writeFileEnsureDir(flags['out-md'], mdText)

  if (flags.markdown) process.stdout.write(mdText)
  else process.stdout.write(jsonText)
}

if (import.meta.main) {
  try {
    runCli(process.argv.slice(2))
  } catch (err) {
    console.error(JSON.stringify({ ok: false, error: err.message }))
    process.exit(1)
  }
}
