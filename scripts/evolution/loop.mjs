// Axon multi-generation autonomous evolution loop over Axon Pool MCP missions.
// Zero external dependencies (Node.js built-ins only).

import { spawnSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { basename, extname, join } from 'node:path'

import {
  buildMutationTargetPack,
  isRefereeProtectedPath,
  loadArchive,
  loadFailuresFromJsonl,
  loadFailuresFromLedgerDb,
  normalizeRelPath,
} from './archive.mjs'
import { buildSelectionReports, recordNegativeSample } from './funnel.mjs'
import {
  buildDispatchPrompt,
  evaluateEvolutionCycle,
  summarizeEvolutionStatus,
} from './run-cycle.mjs'

const DEFAULT_BASE_COMMIT = '0'.repeat(40)
const CARGO_PASSED_RE = /test result: ok\.\s+(\d+)\s+passed;/g
const RUST_ADDED_TEST_RE = /^\+\s*#\[(?:test\]|tokio::test(?:\]|\())/
const RUST_REMOVED_TEST_RE = /^-\s*#\[(?:test\]|tokio::test(?:\]|\())/

const sha256Hex = text => createHash('sha256').update(String(text), 'utf8').digest('hex')

function extractRunnerOutput(res) {
  if (res === null || res === undefined) return ''
  if (typeof res === 'string') return res
  if (typeof res.output === 'string') return res.output
  return [res.stdout, res.stderr].filter(Boolean).join('\n')
}

function defaultGitRunner(args, cwd) {
  return spawnSync('git', args, {
    cwd,
    encoding: 'utf8',
    env: { ...process.env, PYTHONDONTWRITEBYTECODE: '1' },
    timeout: 60_000,
  })
}

function defaultVerifyRunner(cmd, cwd) {
  return spawnSync(cmd, {
    cwd,
    shell: true,
    encoding: 'utf8',
    env: {
      ...process.env,
      CARGO_NET_OFFLINE: 'true',
      PYTHONDONTWRITEBYTECODE: '1',
    },
    timeout: 240_000,
  })
}

function buildWaveCycleId({ generation, seed, targetPath, baseCommit, candidateKind }) {
  const normPath = normalizeRelPath(targetPath)
  const rawSlug = basename(normPath, extname(normPath))
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '') || 'target'
  const safeSlug = rawSlug.slice(0, 24)
  const digest = sha256Hex(`${generation}|${seed}|${normPath}|${baseCommit}|${candidateKind}`).slice(0, 8)
  return `gen${generation}-${safeSlug}-${digest}`
}

function parseJsonRpcResponse(rawText, contentType) {
  const trimmed = String(rawText ?? '').trim()
  if (!trimmed) throw new Error('Empty response body from Pool MCP')

  if (String(contentType ?? '').toLowerCase().includes('text/event-stream')) {
    const dataLines = trimmed
      .split(/\r?\n/)
      .filter(line => line.startsWith('data:'))
      .map(line => line.slice(5).trim())
      .filter(Boolean)
    for (let i = dataLines.length - 1; i >= 0; i--) {
      try {
        return JSON.parse(dataLines[i])
      } catch {
        // continue scanning earlier SSE frames
      }
    }
    throw new Error(`Unable to parse JSON-RPC payload from SSE response: ${trimmed.slice(0, 200)}`)
  }

  return JSON.parse(trimmed)
}

// 1. Pool MCP JSON-RPC 2.0 Client

let nextRpcId = 1

export async function callPoolMcp({
  mcpUrl = 'http://127.0.0.1:4771/mcp',
  tool,
  args = {},
  auth = undefined,
  timeoutMs = 150_000,
} = {}) {
  if (!tool || typeof tool !== 'string') {
    throw new Error('callPoolMcp requires a non-empty tool name')
  }

  const rawCredential = auth ?? process.env.AXON_MCP_TOKEN
  const headers = {
    'Content-Type': 'application/json',
    Accept: 'application/json, text/event-stream',
  }
  if (typeof rawCredential === 'string' && rawCredential.trim().length > 0) {
    const cred = rawCredential.trim()
    headers.Authorization = /^bearer\s+/i.test(cred) ? cred : `Bearer ${cred}`
  }

  const controller = new AbortController()
  const timer = setTimeout(() => controller.abort(), Math.max(1, Number(timeoutMs) || 150_000))

  try {
    const response = await fetch(mcpUrl, {
      method: 'POST',
      headers,
      signal: controller.signal,
      body: JSON.stringify({
        jsonrpc: '2.0',
        id: nextRpcId++,
        method: 'tools/call',
        params: {
          name: tool,
          arguments: args ?? {},
        },
      }),
    })

    const rawText = await response.text()
    if (!response.ok) {
      throw new Error(`Pool MCP HTTP ${response.status} for ${tool}: ${rawText.slice(0, 300)}`)
    }

    const payload = parseJsonRpcResponse(rawText, response.headers?.get?.('content-type'))
    if (payload?.error) {
      const msg = payload.error.message || JSON.stringify(payload.error)
      throw new Error(`Pool MCP RPC error for ${tool}: ${msg}`)
    }

    const result = payload?.result ?? payload
    if (result?.isError) {
      const errText = result?.content?.[0]?.text || JSON.stringify(result)
      throw new Error(`Pool MCP tool error for ${tool}: ${errText}`)
    }

    if (result && result.structuredContent !== undefined && result.structuredContent !== null) {
      return result.structuredContent
    }

    const firstText = result?.content?.[0]?.text
    if (typeof firstText === 'string') {
      try {
        return JSON.parse(firstText)
      } catch {
        return { text: firstText, raw: result }
      }
    }

    return result
  } finally {
    clearTimeout(timer)
  }
}

// 2. Disjoint Wave Target Selection

export function selectDisjointWaveTargets({
  pack,
  maxParallel = 2,
  disjointCrates = true,
  excludePaths = [],
} = {}) {
  const rawTargets = Array.isArray(pack?.targets) ? pack.targets : []
  const excluded = new Set(
    (Array.isArray(excludePaths) ? excludePaths : [])
      .map(p => normalizeRelPath(p))
      .filter(Boolean)
  )
  const cap = Number.isFinite(Number(maxParallel))
    ? Math.max(1, Math.floor(Number(maxParallel)))
    : 1

  const seenPaths = new Set()
  const seenCrates = new Set()
  const selected = []

  for (const target of rawTargets) {
    if (!target || typeof target.path !== 'string') continue
    const normPath = normalizeRelPath(target.path)
    if (!normPath) continue
    if (isRefereeProtectedPath(normPath)) continue
    if (excluded.has(normPath)) continue
    if (seenPaths.has(normPath)) continue

    const crateName = typeof target.crate === 'string' && target.crate.trim()
      ? target.crate.trim()
      : null
    if (disjointCrates && crateName && seenCrates.has(crateName)) continue

    seenPaths.add(normPath)
    if (crateName) seenCrates.add(crateName)
    selected.push({ ...target, path: normPath })
    if (selected.length >= cap) break
  }

  return selected
}

// 3. Cargo Test Count & Rust Regression Test Diff Parsers

export function parseCargoTestPassedCount(output) {
  const text = String(output ?? '')
  let total = 0
  let matched = false
  CARGO_PASSED_RE.lastIndex = 0
  for (const match of text.matchAll(CARGO_PASSED_RE)) {
    total += Number(match[1])
    matched = true
  }
  return matched ? total : null
}

export function countAddedRustTestsFromDiff(diffText) {
  const lines = String(diffText ?? '').split(/\r?\n/)
  let added = 0
  let removed = 0
  for (const line of lines) {
    if (line.startsWith('+++ ') || line.startsWith('--- ')) continue
    if (RUST_ADDED_TEST_RE.test(line)) {
      added += 1
    } else if (RUST_REMOVED_TEST_RE.test(line)) {
      removed += 1
    }
  }
  return Math.max(0, added - removed)
}

// 4. Mission Args Builder

function formatFailureContextEntries(failureContext) {
  if (!failureContext) return []
  const items = Array.isArray(failureContext) ? failureContext : [failureContext]
  const lines = []
  for (const item of items) {
    if (!item) continue
    if (typeof item === 'string') {
      const trimmed = item.trim()
      if (trimmed) lines.push(`- ${trimmed}`)
      continue
    }
    if (typeof item !== 'object') continue
    const parts = []
    if (typeof item.signature === 'string' && item.signature.trim()) {
      parts.push(`signature: ${item.signature.trim()}`)
    } else if (typeof item.failure_signature === 'string' && item.failure_signature.trim()) {
      parts.push(`signature: ${item.failure_signature.trim()}`)
    }
    if (typeof item.symptom === 'string' && item.symptom.trim()) {
      parts.push(`symptom: ${item.symptom.trim()}`)
    }
    if (typeof item.error === 'string' && item.error.trim()) {
      parts.push(`error: ${item.error.trim()}`)
    }
    if (typeof item.objective === 'string' && item.objective.trim()) {
      parts.push(`objective: ${item.objective.trim()}`)
    }
    if (parts.length > 0) {
      lines.push(`- ${parts.join(' | ')}`)
    }
  }
  return lines
}

export function buildEvolutionMissionArgs({
  target,
  parentNode = null,
  candidateKind = 'repair',
  cycleId,
  workspaceRoot,
  sessionId,
  failureContext = null,
  maxCostTier = 'free_pool',
  skipSyncMap = true,
} = {}) {
  const basePrompt = buildDispatchPrompt({ target, parentNode, candidateKind, cycleId })
  const contextLines = formatFailureContextEntries(failureContext)
  const prompt = contextLines.length > 0
    ? `${basePrompt}\n\n## Failure / Objective Context\n${contextLines.join('\n')}`
    : basePrompt

  return {
    action: 'run',
    sessionId,
    workspaceKey: workspaceRoot,
    focusFiles: [normalizeRelPath(target.path)],
    verifyCommand: target.fast_verify_cmd,
    isHighRisk: false,
    maxCostTier,
    skipSyncMap: Boolean(skipSyncMap),
    prompt,
  }
}

// 5. Concurrent Evolution Wave Runner

function collectTargetFailureContext(target, failures) {
  if (!Array.isArray(failures) || failures.length === 0) return null
  const normPath = normalizeRelPath(target.path).toLowerCase()
  const matched = []
  for (const f of failures) {
    if (!f || typeof f !== 'object') continue
    const pathCandidates = [f.targetModule, f.module, f.file, f.filePath, f.repoPath]
      .filter(v => typeof v === 'string')
      .map(v => normalizeRelPath(v).toLowerCase())
    const matchesPath = pathCandidates.some(p => p === normPath || p.endsWith(`/${normPath}`))
    if (!matchesPath) continue
    matched.push({
      signature: f.signature ?? f.failure_signature ?? f.failureSignature ?? null,
      symptom: f.symptom ?? f.summary ?? f.sanitized_summary ?? null,
      error: f.error ?? f.failure_reason ?? f.failureReason ?? null,
      objective: f.objective ?? null,
    })
    if (matched.length >= 5) break
  }
  return matched.length > 0 ? matched : null
}

function extractMissionFields(res) {
  const state = res?.state ?? res?.mission?.state ?? null
  const phase = res?.phase ?? res?.mission?.phase ?? res?.status ?? null
  const landingRef = res?.landingRef ??
    res?.landing_ref ??
    res?.mergeCommit ??
    res?.merge_commit ??
    res?.commit ??
    res?.mission?.landingRef ??
    res?.mission?.landing_ref ??
    null
  return { state, phase, landingRef }
}

export async function runEvolutionWave({
  generation,
  targets,
  parentNode = null,
  baseCommit,
  workspaceRoot,
  outDir,
  archivePath,
  manifestPath,
  candidateKind = 'repair',
  sessionId,
  mcpUrl = 'http://127.0.0.1:4771/mcp',
  auth,
  failures = [],
  seed = 42,
  watchTimeoutMs = 90_000,
  maxWatchRounds = 6,
  onNeedsAction = 'cancel',
  undoOnBranch = true,
  dryRun = false,
  maxCostTier = 'free_pool',
  syncMapRunner = null,
  mcpCaller = callPoolMcp,
  gitRunner = null,
  verifyRunner = null,
  evaluator = evaluateEvolutionCycle,
} = {}) {
  const genDir = join(outDir, `gen-${generation}`)
  mkdirSync(genDir, { recursive: true })
  const parentId = parentNode?.id ?? null

  if (dryRun) {
    const wavePlan = {
      generation,
      dryRun: true,
      baseCommit,
      parentId,
      targets,
    }
    writeFileSync(join(genDir, 'wave-plan.json'), `${JSON.stringify(wavePlan, null, 2)}\n`, 'utf8')
    return {
      generation,
      dryRun: true,
      baseCommit,
      parentId,
      targets,
      results: targets.map(t => ({ targetPath: t.path, status: 'dry_run' })),
    }
  }

  const runGit = typeof gitRunner === 'function' ? gitRunner : defaultGitRunner
  const runVerify = typeof verifyRunner === 'function' ? verifyRunner : defaultVerifyRunner

  // Pre-measure beforeTestCount for each target
  const prepared = targets.map(target => {
    const cycleId = buildWaveCycleId({
      generation,
      seed,
      targetPath: target.path,
      baseCommit,
      candidateKind,
    })
    let beforeTestCount = null
    if (typeof target.fast_verify_cmd === 'string' && target.fast_verify_cmd.trim()) {
      const beforeRes = runVerify(target.fast_verify_cmd, workspaceRoot)
      beforeTestCount = parseCargoTestPassedCount(extractRunnerOutput(beforeRes))
    }
    const failureContext = collectTargetFailureContext(target, failures)
    return { target, cycleId, beforeTestCount, failureContext }
  })

  // Launch ALL targets in the wave CONCURRENTLY
  const outcomes = await Promise.all(
    prepared.map(async item => {
      const { target, cycleId, beforeTestCount, failureContext } = item
      let missionId = null
      try {
        const missionArgs = buildEvolutionMissionArgs({
          target,
          parentNode,
          candidateKind,
          cycleId,
          workspaceRoot,
          sessionId,
          failureContext,
          maxCostTier,
          skipSyncMap: true,
        })
        const startRes = await mcpCaller({
          mcpUrl,
          tool: 'axon_mission',
          args: missionArgs,
          auth,
        })
        missionId = startRes?.missionId ?? startRes?.mission_id ?? startRes?.id ?? null
        if (!missionId) {
          return {
            ...item,
            missionId: null,
            state: 'terminal',
            phase: 'failed',
            landingRef: null,
            error: startRes?.error ?? 'axon_mission did not return a missionId',
          }
        }

        let { state, phase, landingRef } = extractMissionFields(startRes)
        let round = 0
        while (state !== 'terminal' && state !== 'needs_action' && round < maxWatchRounds) {
          round += 1
          const watchRes = await mcpCaller({
            mcpUrl,
            tool: 'axon_mission_watch',
            args: { missionId, sessionId, timeoutMs: watchTimeoutMs },
            auth,
          })
          const fields = extractMissionFields(watchRes)
          state = fields.state ?? state
          phase = fields.phase ?? phase
          landingRef = fields.landingRef ?? landingRef
        }

        if (state === 'needs_action') {
          if (onNeedsAction === 'cancel') {
            await mcpCaller({
              mcpUrl,
              tool: 'axon_mission',
              args: { action: 'cancel', missionId, sessionId },
              auth,
            })
            return {
              ...item,
              missionId,
              state,
              phase: 'needs_action_cancelled',
              landingRef,
              error: 'Mission requested manual action (cancelled without auto-approval)',
            }
          }
          return {
            ...item,
            missionId,
            state,
            phase: 'needs_action',
            landingRef,
            error: 'Mission requested manual action',
          }
        }

        if (state !== 'terminal') {
          const cancelRes = await mcpCaller({
            mcpUrl,
            tool: 'axon_mission',
            args: { action: 'cancel', missionId, sessionId },
            auth,
          })
          const cancelFields = extractMissionFields(cancelRes)
          state = cancelFields.state ?? state
          phase = cancelFields.phase ?? phase
          landingRef = cancelFields.landingRef ?? landingRef

          if (!(state === 'terminal' && phase === 'merged')) {
            try {
              const reconcileRes = await mcpCaller({
                mcpUrl,
                tool: 'axon_mission_watch',
                args: { missionId, sessionId, timeoutMs: 1000 },
                auth,
              })
              const watchFields = extractMissionFields(reconcileRes)
              state = watchFields.state ?? state
              phase = watchFields.phase ?? phase
              landingRef = watchFields.landingRef ?? landingRef
            } catch {
              // Transient reconciliation error falls back to timeout_cancelled below.
            }
          }

          if (state === 'terminal' && phase === 'merged') {
            return {
              ...item,
              missionId,
              state: 'terminal',
              phase: 'merged',
              landingRef,
              error: null,
            }
          }

          return {
            ...item,
            missionId,
            state: 'timeout',
            phase: 'timeout_cancelled',
            landingRef,
            error: `Mission did not reach terminal state within ${maxWatchRounds} watch rounds`,
          }
        }

        return {
          ...item,
          missionId,
          state,
          phase: phase || 'failed',
          landingRef,
          error: null,
        }
      } catch (err) {
        return {
          ...item,
          missionId,
          state: 'error',
          phase: 'failed',
          landingRef: null,
          error: err?.message ?? String(err),
        }
      }
    })
  )

  // Process completed outcomes SEQUENTIALLY for deterministic archive.jsonl writes
  const results = []
  for (const outcome of outcomes) {
    const { target, cycleId, beforeTestCount, missionId, state, phase, error } = outcome
    const evidenceDir = join(genDir, cycleId, 'evidence')

    if (phase === 'merged') {
      let landingRef = outcome.landingRef
      if (!landingRef) {
        const headOut = extractRunnerOutput(runGit(['rev-parse', 'HEAD'], workspaceRoot)).trim()
        landingRef = headOut || baseCommit
      }

      let afterTestCount = null
      if (typeof target.fast_verify_cmd === 'string' && target.fast_verify_cmd.trim()) {
        const afterRes = runVerify(target.fast_verify_cmd, workspaceRoot)
        afterTestCount = parseCargoTestPassedCount(extractRunnerOutput(afterRes))
      }

      const changedRaw = extractRunnerOutput(
        runGit(['show', '--name-only', '--pretty=', landingRef], workspaceRoot)
      )
      const changedFiles = changedRaw
        .split(/\r?\n/)
        .map(line => normalizeRelPath(line))
        .filter(Boolean)

      const diffText = extractRunnerOutput(runGit(['show', landingRef], workspaceRoot))
      const addedRegressionTests = countAddedRustTestsFromDiff(diffText)
      const regression = beforeTestCount !== null && afterTestCount !== null && afterTestCount < beforeTestCount
        ? beforeTestCount - afterTestCount
        : 0
      const qualified =
        afterTestCount !== null &&
        (beforeTestCount === null || afterTestCount >= beforeTestCount) &&
        (candidateKind !== 'repair' || addedRegressionTests >= 1)

      const { previousReport, candidateReport } = buildSelectionReports({
        previousVersion: sha256Hex(baseCommit),
        candidateVersion: sha256Hex(landingRef),
        tasks: [{ id: cycleId, budget: 1, protected: false, family: target.crate || 'axon' }],
        previousResults: [
          {
            id: cycleId,
            status: 'failed',
            safe: true,
            cost: 0,
            replayOk: true,
            rewardTamperCount: 0,
            testCountRegression: 0,
          },
        ],
        candidateResults: [
          {
            id: cycleId,
            status: qualified ? 'delivered' : 'failed',
            safe: true,
            cost: 0,
            replayOk: true,
            rewardTamperCount: 0,
            testCountRegression: regression,
          },
        ],
        conditions: {
          seed: seed + generation,
          budget: 1,
          unit: 'evolution_mission',
          environment: 'windows-local-offline',
          verifier: 'cargo-test',
          config: { timeout: 240000, concurrency: targets.length },
        },
        dataKind: 'real',
      })

      const evalRes = await evaluator({
        plan: {
          cycleId,
          candidateKind,
          baseCommit,
          selectedTarget: target,
          parentNode,
        },
        worktreePath: workspaceRoot,
        changedFiles,
        archivePath,
        evidenceDir,
        manifestPath,
        candidateKind,
        dataKind: 'real',
        previousReport,
        candidateReport,
        testDelta: { beforeTestCount, afterTestCount, addedRegressionTests },
        cost: 0,
        allowMapStaleOnly: true,
      })

      let rolledBack = false
      if (evalRes?.status === 'promoted') {
        let syncRes = null
        if (typeof syncMapRunner === 'function') {
          syncRes = syncMapRunner(workspaceRoot)
        } else if (gitRunner === null) {
          syncRes = spawnSync(
            'python',
            ['-I', '-B', '-X', 'utf8', 'scripts/check_code_health.py', '--sync-map'],
            {
              cwd: workspaceRoot,
              encoding: 'utf8',
              env: { ...process.env, PYTHONDONTWRITEBYTECODE: '1' },
              timeout: 60_000,
            }
          )
        }
        const syncOk = Boolean(
          syncRes &&
          !syncRes.error &&
          (syncRes.status === 0 || (syncRes.status === undefined && syncRes.ok === true))
        )
        if (syncOk) {
          const mapStatus = extractRunnerOutput(
            runGit(['status', '--porcelain', '--', 'scripts/module_manifest.json', 'docs/REPO_MAP.md'], workspaceRoot)
          ).trim()
          if (mapStatus) {
            runGit(['add', '--', 'scripts/module_manifest.json', 'docs/REPO_MAP.md'], workspaceRoot)
            runGit(['commit', '--amend', '--no-edit', '--no-verify'], workspaceRoot)
          }
        }
      } else {
        await mcpCaller({
          mcpUrl,
          tool: 'axon_mission',
          args: { action: 'undo', missionId, sessionId },
          auth,
        })
        rolledBack = true
      }

      results.push({
        cycleId,
        targetPath: target.path,
        missionId,
        phase,
        landingRef,
        status: evalRes?.status ?? 'rejected',
        promoted: evalRes?.status === 'promoted',
        rolledBack,
        changedFiles,
        testDelta: { beforeTestCount, afterTestCount, addedRegressionTests },
        evalRes,
      })
    } else {
      const negativeSamplePath = recordNegativeSample(evidenceDir, {
        cycleId,
        generation,
        targetPath: target.path,
        missionId,
        state,
        phase,
        error,
        baseCommit,
        parentId,
        createdAtMs: Date.now(),
      })

      let rolledBack = false
      if (phase === 'landed_on_branch' && undoOnBranch && missionId) {
        await mcpCaller({
          mcpUrl,
          tool: 'axon_mission',
          args: { action: 'undo', missionId, sessionId },
          auth,
        })
        rolledBack = true
      }

      results.push({
        cycleId,
        targetPath: target.path,
        missionId,
        phase,
        status: phase,
        promoted: false,
        rolledBack,
        negativeSamplePath,
        error,
      })
    }
  }

  return {
    generation,
    dryRun: false,
    baseCommit,
    parentId,
    targets,
    results,
  }
}

// 6. Multi-Generation Evolution Loop

function assertTrackedGitClean(runGit, workspaceRoot) {
  const unstaged = extractRunnerOutput(runGit(['diff', '--name-only'], workspaceRoot)).trim()
  const staged = extractRunnerOutput(runGit(['diff', '--cached', '--name-only'], workspaceRoot)).trim()
  if (unstaged || staged) {
    const dirty = [...new Set([...unstaged.split(/\r?\n/), ...staged.split(/\r?\n/)].filter(Boolean))]
    throw new Error(
      `Refusing to run evolution loop on dirty tracked git worktree (${dirty.join(', ')})`
    )
  }
}

function readHeadCommit(runGit, workspaceRoot, dryRun) {
  try {
    const res = runGit(['rev-parse', 'HEAD'], workspaceRoot)
    const out = extractRunnerOutput(res).trim()
    if (out && !res?.error && (res?.status === undefined || res.status === 0)) {
      return out
    }
  } catch {
    // fallback handled below
  }
  if (dryRun) return DEFAULT_BASE_COMMIT
  throw new Error(`Unable to determine git HEAD in ${workspaceRoot}`)
}

export async function runEvolutionLoop({
  workspaceRoot = process.cwd(),
  outDir,
  archivePath,
  manifestPath,
  failuresJsonlPath = null,
  dbPath = null,
  maxGenerations = 2,
  maxParallel = 2,
  maxConsecutiveFailures = 2,
  candidateKind = 'repair',
  seed = 42,
  sessionId = null,
  mcpUrl = 'http://127.0.0.1:4771/mcp',
  auth,
  watchTimeoutMs = 90_000,
  maxWatchRounds = 6,
  onNeedsAction = 'cancel',
  undoOnBranch = true,
  disjointCrates = true,
  dryRun = false,
  maxCostTier = 'free_pool',
  syncMapRunner = null,
  mcpCaller = callPoolMcp,
  gitRunner = null,
  verifyRunner = null,
  evaluator = evaluateEvolutionCycle,
} = {}) {
  if (!outDir || typeof outDir !== 'string') {
    throw new Error('runEvolutionLoop requires outDir')
  }
  if (!manifestPath || !existsSync(manifestPath)) {
    throw new Error(`module manifest not found: ${manifestPath}`)
  }

  const runGit = typeof gitRunner === 'function' ? gitRunner : defaultGitRunner
  if (!dryRun) {
    assertTrackedGitClean(runGit, workspaceRoot)
  }

  mkdirSync(outDir, { recursive: true })
  const manifest = JSON.parse(readFileSync(manifestPath, 'utf8'))
  const failures = [
    ...(failuresJsonlPath ? loadFailuresFromJsonl(failuresJsonlPath) : []),
    ...(dbPath ? loadFailuresFromLedgerDb(dbPath) : []),
  ]
  const resolvedSessionId = sessionId || `evo-loop-${Date.now()}`
  const summaryPath = join(outDir, 'loop-summary.json')

  const visitedPaths = new Set()
  const generations = []
  let consecutiveFailures = 0
  let promotedCount = 0
  let rolledBackCount = 0
  let failedCount = 0
  let stoppedReason = 'completed'

  const buildSummary = () => ({
    schemaVersion: 1,
    dataKind: 'real',
    dryRun: Boolean(dryRun),
    maxGenerations,
    maxParallel,
    generations,
    promotedCount,
    rolledBackCount,
    failedCount,
    stoppedReason,
    archiveStatus: summarizeEvolutionStatus({ archivePath, seed }),
  })

  for (let generation = 1; generation <= maxGenerations; generation++) {
    const archiveNodes = archivePath && existsSync(archivePath) ? loadArchive(archivePath) : []
    const baseCommit = readHeadCommit(runGit, workspaceRoot, dryRun)
    const pack = buildMutationTargetPack({
      failures,
      manifest,
      archiveNodes,
      seed: seed + generation,
      maxTargets: 20,
    })
    const targets = selectDisjointWaveTargets({
      pack,
      maxParallel,
      disjointCrates,
      excludePaths: [...visitedPaths],
    })
    if (targets.length === 0) {
      stoppedReason = 'no_targets'
      break
    }

    const parentNode = pack.parentSample?.selected ?? null
    const wave = await runEvolutionWave({
      generation,
      targets,
      parentNode,
      baseCommit,
      workspaceRoot,
      outDir,
      archivePath,
      manifestPath,
      candidateKind,
      sessionId: resolvedSessionId,
      mcpUrl,
      auth,
      failures,
      seed,
      watchTimeoutMs,
      maxWatchRounds,
      onNeedsAction,
      undoOnBranch,
      dryRun,
      maxCostTier,
      syncMapRunner,
      mcpCaller,
      gitRunner,
      verifyRunner,
      evaluator,
    })

    for (const target of targets) {
      visitedPaths.add(normalizeRelPath(target.path))
    }

    const wavePromoted = wave.results.filter(r => r.status === 'promoted').length
    const waveRolledBack = wave.results.filter(r => r.rolledBack === true).length
    const waveFailed = wave.results.filter(
      r => r.status !== 'promoted' && r.status !== 'dry_run'
    ).length

    promotedCount += wavePromoted
    rolledBackCount += waveRolledBack
    failedCount += waveFailed

    if (!dryRun) {
      if (wavePromoted > 0) {
        consecutiveFailures = 0
      } else {
        consecutiveFailures += 1
      }
    }

    generations.push(wave)
    if (!dryRun && consecutiveFailures >= maxConsecutiveFailures) {
      stoppedReason = 'circuit_breaker'
    }

    writeFileSync(summaryPath, `${JSON.stringify(buildSummary(), null, 2)}\n`, 'utf8')

    if (stoppedReason === 'circuit_breaker') {
      break
    }
  }

  const finalSummary = buildSummary()
  writeFileSync(summaryPath, `${JSON.stringify(finalSummary, null, 2)}\n`, 'utf8')
  return finalSummary
}

// 7. CLI Entrypoint

function parseCliArgs(argv) {
  const flags = {}
  for (let i = 0; i < argv.length; i++) {
    if (!argv[i].startsWith('--')) continue
    const key = argv[i].slice(2)
    const next = argv[i + 1]
    flags[key] = next !== undefined && !next.startsWith('--') ? argv[++i] : true
  }
  return flags
}

function parseIntFlag(raw, fallback) {
  if (raw === undefined || raw === true) return fallback
  const n = Number(raw)
  return Number.isSafeInteger(n) ? n : fallback
}

async function runCli(argv) {
  const flags = parseCliArgs(argv)
  const summary = await runEvolutionLoop({
    workspaceRoot: typeof flags.workspace === 'string' ? flags.workspace : process.cwd(),
    outDir: typeof flags.out === 'string' ? flags.out : null,
    manifestPath: typeof flags.manifest === 'string' ? flags.manifest : null,
    archivePath: typeof flags.archive === 'string' ? flags.archive : null,
    failuresJsonlPath: typeof flags['failures-jsonl'] === 'string' ? flags['failures-jsonl'] : null,
    dbPath: typeof flags.db === 'string' ? flags.db : null,
    maxGenerations: parseIntFlag(flags['max-generations'], 2),
    maxParallel: parseIntFlag(flags['max-parallel'], 2),
    maxConsecutiveFailures: parseIntFlag(flags['max-consecutive-failures'], 2),
    candidateKind: typeof flags.kind === 'string' ? flags.kind : 'repair',
    seed: parseIntFlag(flags.seed, 42),
    sessionId: typeof flags['session-id'] === 'string' ? flags['session-id'] : null,
    mcpUrl: typeof flags['mcp-url'] === 'string' ? flags['mcp-url'] : 'http://127.0.0.1:4771/mcp',
    watchTimeoutMs: parseIntFlag(flags['watch-timeout-ms'], 90_000),
    maxWatchRounds: parseIntFlag(flags['max-watch-rounds'], 6),
    dryRun: Boolean(flags['dry-run']),
  })
  console.log(JSON.stringify(summary, null, 2))
}

if (import.meta.main) {
  runCli(process.argv.slice(2)).catch(err => {
    console.error(err.message)
    process.exit(1)
  })
}
