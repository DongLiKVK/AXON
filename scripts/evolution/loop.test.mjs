import assert from 'node:assert/strict'
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'

import { appendArchiveNode, loadArchive } from './archive.mjs'
import {
  buildEvolutionMissionArgs,
  countAddedRustTestsFromDiff,
  parseCargoTestPassedCount,
  runEvolutionLoop,
  runEvolutionWave,
  selectDisjointWaveTargets,
} from './loop.mjs'

function makeTempDir(prefix = 'axon-evo-loop-test-') {
  return mkdtempSync(join(tmpdir(), prefix))
}

function makeManifest(modules) {
  return {
    schemaVersion: 1,
    modules,
  }
}

test('selectDisjointWaveTargets excludes referee paths, excludePaths, and enforces disjoint crates', () => {
  const pack = {
    targets: [
      { path: 'scripts/evolution/select.mjs', crate: 'scripts' },
      { path: 'crates/axon-pool/src/file_budget.rs', crate: 'axon-pool' },
      { path: './crates/axon-core/src/already.rs', crate: 'axon-core' },
      { path: 'crates/axon-pool/src/router.rs', crate: 'axon-pool' },
      { path: 'crates/axon-pool/src/scheduler.rs', crate: 'axon-pool' },
      { path: 'crates/axon-store/src/ledger.rs', crate: 'axon-store' },
      { path: 'crates/axon-mcp/src/server.rs', crate: 'axon-mcp' },
    ],
  }

  const picked = selectDisjointWaveTargets({
    pack,
    maxParallel: 2,
    disjointCrates: true,
    excludePaths: ['crates/axon-core/src/already.rs'],
  })

  assert.equal(picked.length, 2)
  assert.deepEqual(
    picked.map(t => [t.path, t.crate]),
    [
      ['crates/axon-pool/src/router.rs', 'axon-pool'],
      ['crates/axon-store/src/ledger.rs', 'axon-store'],
    ]
  )

  const allowSameCrate = selectDisjointWaveTargets({
    pack,
    maxParallel: 2,
    disjointCrates: false,
    excludePaths: ['crates/axon-core/src/already.rs'],
  })
  assert.deepEqual(
    allowSameCrate.map(t => t.path),
    ['crates/axon-pool/src/router.rs', 'crates/axon-pool/src/scheduler.rs']
  )
})

test('parseCargoTestPassedCount handles single, multi-crate summed, and failed/empty outputs', () => {
  assert.equal(
    parseCargoTestPassedCount(
      'running 12 tests\ntest result: ok. 12 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n'
    ),
    12
  )

  const multiCrate = [
    'test result: ok. 14 passed; 0 failed; 0 ignored;',
    'test result: ok. 0 passed; 0 failed; 0 ignored;',
    'test result: ok. 23 passed; 0 failed; 1 ignored;',
  ].join('\n')
  assert.equal(parseCargoTestPassedCount(multiCrate), 37)

  assert.equal(
    parseCargoTestPassedCount('test result: FAILED. 3 passed; 1 failed; 0 ignored;'),
    null
  )
  assert.equal(parseCargoTestPassedCount(''), null)
  assert.equal(parseCargoTestPassedCount(null), null)
})

test('countAddedRustTestsFromDiff counts net added #[test] and #[tokio::test], ignores headers, clamps at 0', () => {
  const diffAdded = [
    'diff --git a/crates/axon-pool/src/router.rs b/crates/axon-pool/src/router.rs',
    '--- a/crates/axon-pool/src/router.rs',
    '+++ b/crates/axon-pool/src/router.rs',
    '@@ -10,0 +11,15 @@',
    '+#[test]',
    '+fn regression_one() {}',
    '+    #[tokio::test]',
    '+    async fn regression_two() {}',
    '+  #[tokio::test(flavor = "multi_thread")]',
    '+  async fn regression_three() {}',
    '-#[test]',
    '-fn old_test() {}',
  ].join('\n')
  assert.equal(countAddedRustTestsFromDiff(diffAdded), 2)

  const diffRemovedMore = [
    '--- a/crates/axon-pool/src/router.rs',
    '+++ b/crates/axon-pool/src/router.rs',
    '-#[test]',
    '-#[tokio::test(flavor = "current_thread")]',
    '+#[test]',
  ].join('\n')
  assert.equal(countAddedRustTestsFromDiff(diffRemovedMore), 0)
})

test('buildEvolutionMissionArgs appends failureContext and sets focusFiles, verifyCommand, action', () => {
  const args = buildEvolutionMissionArgs({
    target: {
      path: './crates/axon-pool/src/router.rs',
      crate: 'axon-pool',
      fast_verify_cmd: 'cargo test -p axon-pool router',
      invariants: ['deterministic_routing'],
      prod_lines: 320,
      budget_ceiling: 800,
      budget_headroom: 480,
    },
    parentNode: { id: 'gen0-root' },
    candidateKind: 'repair',
    cycleId: 'gen1-router-deadbeef',
    workspaceRoot: 'C:/repo',
    sessionId: 'sess-1',
    failureContext: {
      signature: 'panic_empty_slot',
      symptom: 'router panics when pool has zero free slots',
      error: 'index out of bounds',
      objective: 'return Err(NoFreeSlot) cleanly',
    },
  })

  assert.equal(args.action, 'run')
  assert.equal(args.sessionId, 'sess-1')
  assert.equal(args.workspaceKey, 'C:/repo')
  assert.deepEqual(args.focusFiles, ['crates/axon-pool/src/router.rs'])
  assert.equal(args.verifyCommand, 'cargo test -p axon-pool router')
  assert.equal(args.isHighRisk, false)
  assert.equal(args.maxCostTier, 'free_pool')
  assert.equal(args.skipSyncMap, true)
  assert.match(args.prompt, /## Failure \/ Objective Context/)
  assert.match(args.prompt, /panic_empty_slot/)
  assert.match(args.prompt, /router panics when pool has zero free slots/)
  assert.match(args.prompt, /index out of bounds/)
  assert.match(args.prompt, /return Err\(NoFreeSlot\) cleanly/)
})

test('runEvolutionWave runs 2 missions concurrently, promotes passing, undoes rejected, cancels needs_action', async () => {
  const dir = makeTempDir()
  try {
    const outDir = join(dir, 'out')
    const archivePath = join(dir, 'archive.jsonl')
    const manifestPath = join(dir, 'manifest.json')
    writeFileSync(
      manifestPath,
      JSON.stringify(
        makeManifest([
          {
            path: 'crates/axon-pool/src/router.rs',
            crate: 'axon-pool',
            fast_verify_cmd: 'cargo test -p axon-pool router',
          },
          {
            path: 'crates/axon-store/src/ledger.rs',
            crate: 'axon-store',
            fast_verify_cmd: 'cargo test -p axon-store ledger',
          },
          {
            path: 'crates/axon-mcp/src/server.rs',
            crate: 'axon-mcp',
            fast_verify_cmd: 'cargo test -p axon-mcp server',
          },
        ])
      ),
      'utf8'
    )

    const targets = [
      {
        path: 'crates/axon-pool/src/router.rs',
        crate: 'axon-pool',
        fast_verify_cmd: 'cargo test -p axon-pool router',
      },
      {
        path: 'crates/axon-store/src/ledger.rs',
        crate: 'axon-store',
        fast_verify_cmd: 'cargo test -p axon-store ledger',
      },
      {
        path: 'crates/axon-mcp/src/server.rs',
        crate: 'axon-mcp',
        fast_verify_cmd: 'cargo test -p axon-mcp server',
      },
    ]

    let activeStarts = 0
    let maxConcurrentStarts = 0
    const mcpCalls = []

    const mcpCaller = async ({ tool, args }) => {
      mcpCalls.push({ tool, args })
      if (tool === 'axon_mission' && args.action === 'run') {
        activeStarts += 1
        maxConcurrentStarts = Math.max(maxConcurrentStarts, activeStarts)
        await new Promise(resolve => setTimeout(resolve, 15))
        activeStarts -= 1

        const file = args.focusFiles[0]
        if (file.includes('router.rs')) return { missionId: 'm-router', state: 'running' }
        if (file.includes('ledger.rs')) return { missionId: 'm-ledger', state: 'running' }
        return { missionId: 'm-server', state: 'running' }
      }
      if (tool === 'axon_mission_watch') {
        if (args.missionId === 'm-router') {
          return { state: 'terminal', phase: 'merged', landingRef: '1'.repeat(40) }
        }
        if (args.missionId === 'm-ledger') {
          return { state: 'terminal', phase: 'merged', landingRef: '2'.repeat(40) }
        }
        if (args.missionId === 'm-server') {
          return { state: 'needs_action', phase: 'awaiting_approval' }
        }
      }
      if (tool === 'axon_mission' && (args.action === 'undo' || args.action === 'cancel')) {
        return { ok: true, action: args.action, missionId: args.missionId }
      }
      throw new Error(`Unexpected MCP call: ${tool} ${JSON.stringify(args)}`)
    }

    const verifyCounts = new Map()
    const verifyRunner = cmd => {
      const n = (verifyCounts.get(cmd) ?? 0) + 1
      verifyCounts.set(cmd, n)
      if (cmd.includes('router')) {
        return { status: 0, stdout: `test result: ok. ${n === 1 ? 10 : 11} passed; 0 failed;` }
      }
      if (cmd.includes('ledger')) {
        return { status: 0, stdout: `test result: ok. ${n === 1 ? 8 : 8} passed; 0 failed;` }
      }
      return { status: 0, stdout: 'test result: ok. 5 passed; 0 failed;' }
    }

    const gitRunner = args => {
      if (args[0] === 'show' && args[1] === '--name-only') {
        const ref = args[3]
        if (ref === '1'.repeat(40)) return { status: 0, stdout: 'crates/axon-pool/src/router.rs\n' }
        if (ref === '2'.repeat(40)) return { status: 0, stdout: 'crates/axon-store/src/ledger.rs\n' }
      }
      if (args[0] === 'show' && args.length === 2) {
        if (args[1] === '1'.repeat(40)) {
          return { status: 0, stdout: '+++ b/crates/axon-pool/src/router.rs\n+#[test]\n+fn added_test() {}\n' }
        }
        if (args[1] === '2'.repeat(40)) {
          return { status: 0, stdout: '+++ b/crates/axon-store/src/ledger.rs\n+// no test added\n' }
        }
      }
      return { status: 0, stdout: '' }
    }

    const evaluator = async ({ plan, testDelta }) => {
      if (plan.selectedTarget.path.includes('router.rs')) {
        assert.equal(testDelta.beforeTestCount, 10)
        assert.equal(testDelta.afterTestCount, 11)
        assert.equal(testDelta.addedRegressionTests, 1)
        return { ok: true, status: 'promoted', stageReached: 'L3' }
      }
      return { ok: false, status: 'rejected', stageReached: 'L2' }
    }

    const wave = await runEvolutionWave({
      generation: 1,
      targets,
      parentNode: null,
      baseCommit: 'a'.repeat(40),
      workspaceRoot: dir,
      outDir,
      archivePath,
      manifestPath,
      candidateKind: 'repair',
      sessionId: 'sess-wave',
      mcpCaller,
      gitRunner,
      verifyRunner,
      evaluator,
    })

    // Verified concurrent launch
    assert.ok(maxConcurrentStarts >= 2, `expected concurrent launch, got ${maxConcurrentStarts}`)

    const byPath = new Map(wave.results.map(r => [r.targetPath, r]))
    assert.equal(byPath.get('crates/axon-pool/src/router.rs').status, 'promoted')
    assert.equal(byPath.get('crates/axon-pool/src/router.rs').rolledBack, false)

    assert.equal(byPath.get('crates/axon-store/src/ledger.rs').status, 'rejected')
    assert.equal(byPath.get('crates/axon-store/src/ledger.rs').rolledBack, true)

    assert.equal(byPath.get('crates/axon-mcp/src/server.rs').status, 'needs_action_cancelled')
    assert.ok(existsSync(byPath.get('crates/axon-mcp/src/server.rs').negativeSamplePath))

    // Auto-undo called for rejected merged candidate m-ledger
    assert.ok(
      mcpCalls.some(c => c.tool === 'axon_mission' && c.args.action === 'undo' && c.args.missionId === 'm-ledger')
    )
    // Cancel called for needs_action m-server, and never approve
    assert.ok(
      mcpCalls.some(c => c.tool === 'axon_mission' && c.args.action === 'cancel' && c.args.missionId === 'm-server')
    )
    assert.ok(!mcpCalls.some(c => c.args?.action === 'approve'))
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('runEvolutionLoop chains 2-generation lineage, excludes visited targets, and trips circuit breaker', async () => {
  const dir = makeTempDir()
  try {
    const outDir = join(dir, 'out-lineage')
    const archivePath = join(dir, 'archive.jsonl')
    const manifestPath = join(dir, 'manifest.json')
    writeFileSync(
      manifestPath,
      JSON.stringify(
        makeManifest([
          {
            path: 'crates/axon-pool/src/alpha.rs',
            crate: 'axon-pool',
            budget_headroom: 100,
            fast_verify_cmd: 'cargo test -p axon-pool alpha',
          },
          {
            path: 'crates/axon-store/src/beta.rs',
            crate: 'axon-store',
            budget_headroom: 200,
            fast_verify_cmd: 'cargo test -p axon-store beta',
          },
          {
            path: 'crates/axon-mcp/src/gamma.rs',
            crate: 'axon-mcp',
            budget_headroom: 300,
            fast_verify_cmd: 'cargo test -p axon-mcp gamma',
          },
        ])
      ),
      'utf8'
    )

    let currentHead = 'a'.repeat(40)
    const observedPlans = []
    let missionSeq = 0

    const gitRunner = args => {
      if (args[0] === 'diff') return { status: 0, stdout: '' }
      if (args[0] === 'rev-parse' && args[1] === 'HEAD') return { status: 0, stdout: `${currentHead}\n` }
      if (args[0] === 'show' && args[1] === '--name-only') {
        const ref = args[3]
        if (ref === 'b'.repeat(40)) return { status: 0, stdout: 'crates/axon-pool/src/alpha.rs\n' }
        if (ref === 'c'.repeat(40)) return { status: 0, stdout: 'crates/axon-store/src/beta.rs\n' }
      }
      if (args[0] === 'show' && args.length === 2) {
        return { status: 0, stdout: '+++ b/file.rs\n+#[test]\n+fn added_reg() {}\n' }
      }
      return { status: 0, stdout: '' }
    }

    const verifyRunner = () => ({
      status: 0,
      stdout: 'test result: ok. 10 passed; 0 failed;',
    })

    const mcpCaller = async ({ tool, args }) => {
      if (tool === 'axon_mission' && args.action === 'run') {
        missionSeq += 1
        return { missionId: `m-${missionSeq}`, state: 'running' }
      }
      if (tool === 'axon_mission_watch') {
        const nextRef = args.missionId === 'm-1' ? 'b'.repeat(40) : 'c'.repeat(40)
        currentHead = nextRef
        return { state: 'terminal', phase: 'merged', landingRef: nextRef }
      }
      if (tool === 'axon_mission' && args.action === 'undo') {
        return { ok: true }
      }
      throw new Error(`Unexpected call: ${tool}`)
    }

    const evaluator = async ({ plan, archivePath: archPath }) => {
      observedPlans.push(plan)
      appendArchiveNode(archPath, {
        id: plan.cycleId,
        parentId: plan.parentNode?.id ?? null,
        baseCommit: plan.baseCommit,
        targetModule: plan.selectedTarget.path,
        proposalSummary: `Promoted ${plan.cycleId}`,
        score: 1,
        childrenCount: 0,
        cost: 0,
        status: 'promoted',
        evidencePath: join(outDir, `${plan.cycleId}.json`),
        createdAtMs: Date.now(),
      })
      return { ok: true, status: 'promoted', stageReached: 'L3' }
    }

    const summary = await runEvolutionLoop({
      workspaceRoot: dir,
      outDir,
      archivePath,
      manifestPath,
      maxGenerations: 2,
      maxParallel: 1,
      maxConsecutiveFailures: 2,
      candidateKind: 'repair',
      seed: 7,
      mcpCaller,
      gitRunner,
      verifyRunner,
      evaluator,
    })

    assert.equal(summary.stoppedReason, 'completed')
    assert.equal(summary.promotedCount, 2)
    assert.equal(summary.generations.length, 2)
    assert.equal(observedPlans.length, 2)

    // Gen-1 started at root with baseCommit = 'a'*40 on alpha.rs
    assert.equal(observedPlans[0].parentNode, null)
    assert.equal(observedPlans[0].baseCommit, 'a'.repeat(40))
    assert.equal(observedPlans[0].selectedTarget.path, 'crates/axon-pool/src/alpha.rs')

    // Gen-2 received Gen-1 promoted node as parentNode, updated baseCommit = 'b'*40, and skipped visited alpha.rs
    assert.equal(observedPlans[1].parentNode?.id, observedPlans[0].cycleId)
    assert.equal(observedPlans[1].baseCommit, 'b'.repeat(40))
    assert.equal(observedPlans[1].selectedTarget.path, 'crates/axon-store/src/beta.rs')

    // Verify archive and loop-summary.json written
    assert.equal(loadArchive(archivePath).length, 2)
    const persisted = JSON.parse(readFileSync(join(outDir, 'loop-summary.json'), 'utf8'))
    assert.equal(persisted.promotedCount, 2)

    // Circuit breaker test: 2 consecutive failing generations should stop before Gen-3
    const cbOutDir = join(dir, 'out-cb')
    const cbArchivePath = join(dir, 'cb-archive.jsonl')
    const cbSummary = await runEvolutionLoop({
      workspaceRoot: dir,
      outDir: cbOutDir,
      archivePath: cbArchivePath,
      manifestPath,
      maxGenerations: 3,
      maxParallel: 1,
      maxConsecutiveFailures: 2,
      candidateKind: 'repair',
      seed: 11,
      mcpCaller: async ({ tool, args }) => {
        if (tool === 'axon_mission' && args.action === 'run') {
          return { missionId: `cb-${args.focusFiles[0]}`, state: 'running' }
        }
        if (tool === 'axon_mission_watch') {
          return { state: 'terminal', phase: 'failed' }
        }
        return { ok: true }
      },
      gitRunner: args => {
        if (args[0] === 'diff') return { status: 0, stdout: '' }
        if (args[0] === 'rev-parse') return { status: 0, stdout: `${'d'.repeat(40)}\n` }
        return { status: 0, stdout: '' }
      },
      verifyRunner,
      evaluator,
    })

    assert.equal(cbSummary.stoppedReason, 'circuit_breaker')
    assert.equal(cbSummary.generations.length, 2)
    assert.equal(cbSummary.promotedCount, 0)
    assert.equal(cbSummary.failedCount, 2)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('runEvolutionWave passes allowMapStaleOnly=true and syncs/amends map files only when promoted', async () => {
  const dir = makeTempDir()
  try {
    const outDir = join(dir, 'out-sync')
    const archivePath = join(dir, 'archive.jsonl')
    const manifestPath = join(dir, 'manifest.json')
    writeFileSync(
      manifestPath,
      JSON.stringify(
        makeManifest([
          {
            path: 'crates/axon-pool/src/router.rs',
            crate: 'axon-pool',
            fast_verify_cmd: 'cargo test -p axon-pool router',
          },
          {
            path: 'crates/axon-store/src/ledger.rs',
            crate: 'axon-store',
            fast_verify_cmd: 'cargo test -p axon-store ledger',
          },
        ])
      ),
      'utf8'
    )

    const targets = [
      {
        path: 'crates/axon-pool/src/router.rs',
        crate: 'axon-pool',
        fast_verify_cmd: 'cargo test -p axon-pool router',
      },
      {
        path: 'crates/axon-store/src/ledger.rs',
        crate: 'axon-store',
        fast_verify_cmd: 'cargo test -p axon-store ledger',
      },
    ]

    const gitCalls = []
    const syncCalls = []
    const seenEvaluatorOpts = []

    const mcpCaller = async ({ tool, args }) => {
      if (tool === 'axon_mission' && args.action === 'run') {
        assert.equal(args.skipSyncMap, true)
        assert.equal(args.maxCostTier, 'free_pool')
        const file = args.focusFiles[0]
        return { missionId: file.includes('router.rs') ? 'm-router' : 'm-ledger', state: 'running' }
      }
      if (tool === 'axon_mission_watch') {
        const ref = args.missionId === 'm-router' ? '1'.repeat(40) : '2'.repeat(40)
        return { state: 'terminal', phase: 'merged', landingRef: ref }
      }
      if (tool === 'axon_mission' && args.action === 'undo') {
        return { ok: true }
      }
      throw new Error(`Unexpected MCP call: ${tool}`)
    }

    const gitRunner = args => {
      gitCalls.push(args)
      if (args[0] === 'show' && args[1] === '--name-only') {
        const ref = args[3]
        if (ref === '1'.repeat(40)) return { status: 0, stdout: 'crates/axon-pool/src/router.rs\n' }
        if (ref === '2'.repeat(40)) return { status: 0, stdout: 'crates/axon-store/src/ledger.rs\n' }
      }
      if (args[0] === 'show' && args.length === 2) {
        return { status: 0, stdout: '+++ b/file.rs\n+#[test]\n+fn added_reg() {}\n' }
      }
      if (args[0] === 'status' && args[1] === '--porcelain') {
        return { status: 0, stdout: ' M scripts/module_manifest.json\n M docs/REPO_MAP.md\n' }
      }
      return { status: 0, stdout: '' }
    }

    const verifyRunner = () => ({ status: 0, stdout: 'test result: ok. 10 passed; 0 failed;' })

    const syncMapRunner = cwd => {
      syncCalls.push(cwd)
      return { status: 0, stdout: 'synced' }
    }

    const evaluator = async opts => {
      seenEvaluatorOpts.push(opts)
      if (opts.plan.selectedTarget.path.includes('router.rs')) {
        return { ok: true, status: 'promoted', stageReached: 'L3' }
      }
      return { ok: false, status: 'rejected', stageReached: 'L2' }
    }

    await runEvolutionWave({
      generation: 1,
      targets,
      parentNode: null,
      baseCommit: 'a'.repeat(40),
      workspaceRoot: dir,
      outDir,
      archivePath,
      manifestPath,
      candidateKind: 'repair',
      sessionId: 'sess-sync',
      mcpCaller,
      gitRunner,
      verifyRunner,
      syncMapRunner,
      evaluator,
    })

    assert.equal(seenEvaluatorOpts.length, 2)
    assert.ok(seenEvaluatorOpts.every(o => o.allowMapStaleOnly === true))

    // syncMapRunner and git add/commit --amend run exactly once (for promoted router.rs, NOT rejected ledger.rs)
    assert.deepEqual(syncCalls, [dir])
    const addCalls = gitCalls.filter(
      a => a[0] === 'add' && a.includes('scripts/module_manifest.json') && a.includes('docs/REPO_MAP.md')
    )
    const amendCalls = gitCalls.filter(
      a => a[0] === 'commit' && a.includes('--amend') && a.includes('--no-edit') && a.includes('--no-verify')
    )
    assert.equal(addCalls.length, 1)
    assert.equal(amendCalls.length, 1)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('runEvolutionWave reconciles merged mission when watch rounds expire right as merge finishes', async () => {
  const dir = makeTempDir()
  try {
    const outDir = join(dir, 'out-race')
    const archivePath = join(dir, 'archive.jsonl')
    const manifestPath = join(dir, 'manifest.json')
    writeFileSync(
      manifestPath,
      JSON.stringify(
        makeManifest([
          {
            path: 'crates/axon-core/src/replay.rs',
            crate: 'axon-core',
            fast_verify_cmd: 'cargo test -p axon-core replay',
          },
        ])
      ),
      'utf8'
    )

    const targets = [
      {
        path: 'crates/axon-core/src/replay.rs',
        crate: 'axon-core',
        fast_verify_cmd: 'cargo test -p axon-core replay',
      },
    ]

    const landingRef = '3'.repeat(40)
    const mcpCalls = []
    let watchCalls = 0
    let evaluated = false

    const mcpCaller = async ({ tool, args }) => {
      mcpCalls.push({ tool, args })
      if (tool === 'axon_mission' && args.action === 'run') {
        return { missionId: 'm-replay-race', state: 'running' }
      }
      if (tool === 'axon_mission_watch') {
        watchCalls += 1
        if (watchCalls <= 2) {
          return { state: 'running', phase: 'verifying' }
        }
        assert.equal(args.timeoutMs, 1000)
        return { state: 'terminal', phase: 'merged', landingRef }
      }
      if (tool === 'axon_mission' && args.action === 'cancel') {
        return { ok: true, action: 'cancel', missionId: args.missionId }
      }
      throw new Error(`Unexpected MCP call: ${tool} ${JSON.stringify(args)}`)
    }

    let verifyCalls = 0
    const verifyRunner = () => {
      verifyCalls += 1
      return {
        status: 0,
        stdout: `test result: ok. ${verifyCalls === 1 ? 10 : 11} passed; 0 failed;`,
      }
    }

    const gitRunner = args => {
      if (args[0] === 'show' && args[1] === '--name-only') {
        return { status: 0, stdout: 'crates/axon-core/src/replay.rs\n' }
      }
      if (args[0] === 'show' && args.length === 2) {
        return { status: 0, stdout: '+++ b/crates/axon-core/src/replay.rs\n+#[test]\n+fn race_test() {}\n' }
      }
      return { status: 0, stdout: '' }
    }

    const evaluator = async ({ plan, testDelta }) => {
      evaluated = true
      assert.equal(plan.selectedTarget.path, 'crates/axon-core/src/replay.rs')
      assert.equal(testDelta.beforeTestCount, 10)
      assert.equal(testDelta.afterTestCount, 11)
      assert.equal(testDelta.addedRegressionTests, 1)
      return { ok: true, status: 'promoted', stageReached: 'L3' }
    }

    const wave = await runEvolutionWave({
      generation: 1,
      targets,
      parentNode: null,
      baseCommit: 'a'.repeat(40),
      workspaceRoot: dir,
      outDir,
      archivePath,
      manifestPath,
      candidateKind: 'repair',
      sessionId: 'sess-race',
      maxWatchRounds: 2,
      mcpCaller,
      gitRunner,
      verifyRunner,
      evaluator,
    })

    assert.equal(evaluated, true)
    assert.equal(watchCalls, 3)
    assert.ok(
      mcpCalls.some(c => c.tool === 'axon_mission' && c.args.action === 'cancel' && c.args.missionId === 'm-replay-race')
    )
    assert.equal(wave.results.length, 1)
    assert.equal(wave.results[0].phase, 'merged')
    assert.equal(wave.results[0].status, 'promoted')
    assert.equal(wave.results[0].promoted, true)
    assert.equal(wave.results[0].landingRef, landingRef)
    assert.equal(wave.results[0].rolledBack, false)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})
