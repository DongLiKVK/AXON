#!/usr/bin/env node
/**
 * Comprehensive offline release-candidate acceptance harness for AXON Rust (`v0.2.0-rc.1`).
 *
 * Usage:
 *   node scripts/rc-acceptance.mjs
 *   node scripts/rc-acceptance.mjs --with-legacy-input .local/input --summary-out .local/runs/v0.2.0-rc.1-qa/rc-summary.json
 *
 * Keeps `scripts/acceptance.mjs` untouched. Exits non-zero on any failure.
 */

import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import crypto from 'node:crypto'
import fs from 'node:fs'
import http from 'node:http'
import os from 'node:os'
import path from 'node:path'

function parseArgs(argv) {
  let legacyInputDir = null
  let summaryOut = null
  let binPath = null
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--with-legacy-input') {
      legacyInputDir = argv[++i]
      if (!legacyInputDir) throw new Error('--with-legacy-input requires a directory path')
    } else if (argv[i] === '--summary-out') {
      summaryOut = argv[++i]
      if (!summaryOut) throw new Error('--summary-out requires a file path')
    } else if (argv[i] === '--bin') {
      binPath = argv[++i]
      if (!binPath) throw new Error('--bin requires an executable path')
    } else if (argv[i] === '--help' || argv[i] === '-h') {
      console.log('Usage: node scripts/rc-acceptance.mjs [--with-legacy-input <dir>] [--summary-out <file>] [--bin <exe>]')
      process.exit(0)
    } else {
      throw new Error(`Unknown argument: ${argv[i]}`)
    }
  }
  return { legacyInputDir, summaryOut, binPath }
}

function resolveRunner(binPath) {
  if (binPath && fs.existsSync(binPath)) {
    return { cmd: binPath, prefix: [] }
  }
  const relExe = path.resolve(process.platform === 'win32' ? 'target/release/axon.exe' : 'target/release/axon')
  if (fs.existsSync(relExe)) {
    return { cmd: relExe, prefix: [] }
  }
  return { cmd: 'cargo', prefix: ['run', '--locked', '-q', '-p', 'axon-cli', '--'] }
}

function runAxon(runner, args, label) {
  return new Promise((resolve) => {
    const child = spawn(runner.cmd, [...runner.prefix, ...args], {
      stdio: ['ignore', 'pipe', 'pipe'],
    })
    let stdout = ''
    let stderr = ''
    child.stdout.setEncoding('utf8')
    child.stderr.setEncoding('utf8')
    child.stdout.on('data', (chunk) => { stdout += chunk })
    child.stderr.on('data', (chunk) => { stderr += chunk })
    child.on('error', (err) => {
      console.error(`[FAIL] ${label}: spawn error: ${err.message}`)
      process.exit(1)
    })
    child.on('close', (code) => {
      if (code !== 0) {
        console.error(`[FAIL] ${label} (exit=${code})`)
        if (stderr.trim()) console.error(stderr.trim())
        if (stdout.trim()) console.error(stdout.trim())
        process.exit(code || 1)
      }
      resolve(stdout.trim())
    })
  })
}

async function runAxonJson(runner, args, label) {
  const out = await runAxon(runner, args, label)
  try {
    return JSON.parse(out)
  } catch (err) {
    console.error(`[FAIL] ${label}: invalid JSON: ${err.message}\n${out.slice(0, 600)}`)
    process.exit(1)
  }
}

function runAxonAllowFail(runner, args) {
  return new Promise((resolve) => {
    const child = spawn(runner.cmd, [...runner.prefix, ...args], {
      stdio: ['ignore', 'pipe', 'pipe'],
    })
    let stdout = ''
    let stderr = ''
    child.stdout.setEncoding('utf8')
    child.stderr.setEncoding('utf8')
    child.stdout.on('data', (chunk) => { stdout += chunk })
    child.stderr.on('data', (chunk) => { stderr += chunk })
    child.on('error', (err) => {
      resolve({ code: -1, stdout: '', stderr: err.message, json: null })
    })
    child.on('close', (code) => {
      let json = null
      const trimmed = stdout.trim()
      if (trimmed) {
        try { json = JSON.parse(trimmed) } catch { json = null }
      }
      resolve({ code: code ?? -1, stdout: trimmed, stderr: stderr.trim(), json })
    })
  })
}

function runGit(cwd, args) {
  return new Promise((resolve, reject) => {
    const child = spawn('git', args, { cwd, stdio: ['ignore', 'pipe', 'pipe'] })
    let stdout = ''
    let stderr = ''
    child.stdout.setEncoding('utf8')
    child.stderr.setEncoding('utf8')
    child.stdout.on('data', (c) => { stdout += c })
    child.stderr.on('data', (c) => { stderr += c })
    child.on('error', reject)
    child.on('close', (code) => {
      if (code !== 0) {
        reject(new Error(`git ${args.join(' ')} failed: ${stderr}`))
      } else {
        resolve(stdout.trim())
      }
    })
  })
}

async function initCalcRepo(dir) {
  fs.mkdirSync(path.join(dir, 'src'), { recursive: true })
  fs.mkdirSync(path.join(dir, 'test'), { recursive: true })
  await runGit(dir, ['init', '-b', 'main'])
  await runGit(dir, ['config', 'user.name', 'AXON RC Test'])
  await runGit(dir, ['config', 'user.email', 'rc@example.invalid'])
  await runGit(dir, ['config', 'core.autocrlf', 'false'])
  fs.writeFileSync(path.join(dir, 'src/math.mjs'), 'export const add = (a, b) => a - b;\n')
  fs.writeFileSync(
    path.join(dir, 'test/math.test.mjs'),
    "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { add } from '../src/math.mjs';\ntest('add', () => { assert.equal(add(2, 3), 5); assert.equal(add(-1, 4), 3); });\n",
  )
  await runGit(dir, ['add', '-A'])
  await runGit(dir, ['commit', '-m', 'init rc repo'])
}

function startLoopbackMockServer(handler) {
  return new Promise((resolve) => {
    const server = http.createServer((req, res) => {
      let body = ''
      req.on('data', (chunk) => { body += chunk })
      req.on('end', () => {
        const parsed = body ? JSON.parse(body) : {}
        const reply = handler(parsed)
        const payload = JSON.stringify(reply)
        res.writeHead(200, { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(payload) })
        res.end(payload)
      })
    })
    server.listen(0, '127.0.0.1', () => {
      const addr = server.address()
      resolve({ server, url: `http://127.0.0.1:${addr.port}` })
    })
  })
}

async function main() {
  const { legacyInputDir, summaryOut, binPath } = parseArgs(process.argv.slice(2))
  const runner = resolveRunner(binPath)
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'axon-rc-acceptance-'))
  const checks = []
  const record = (name, detail) => {
    checks.push({ name, ok: true, detail })
    console.log(`[PASS] ${name}: ${detail}`)
  }

  let server = null
  try {
    // 1. Version check
    const ver = await runAxon(runner, ['--version'], 'version')
    assert.ok(ver.includes('0.2.0-rc.1'), `expected 0.2.0-rc.1, got ${ver}`)
    record('version', ver)

    // 2. Demo + replay
    const demoDb = path.join(tmpDir, 'demo.db')
    const demo = await runAxonJson(runner, ['demo', '--db', demoDb, '--json'], 'demo')
    assert.equal(demo.ok, true)
    assert.equal(demo.fourState.deliveryStatus, 'delivered')
    const demoReplay = await runAxonJson(
      runner,
      ['replay', '--db', demoDb, '--run-id', demo.run_id, '--json'],
      'demo replay',
    )
    assert.equal(demoReplay.ok, true)
    assert.equal(demoReplay.statesMatch, true)
    assert.equal(demoReplay.dbTablesMatch, true)
    record('demo+replay', `runId=${demo.run_id} budget=${demo.budget.available}/${demo.budget.settled}/${demo.budget.reserved}`)

    // 3. `axon run` + replay
    const runRepo = path.join(tmpDir, 'run-repo')
    await initCalcRepo(runRepo)
    const runTask = path.join(tmpDir, 'task.json')
    const runScript = path.join(tmpDir, 'script.json')
    const runDb = path.join(tmpDir, 'run.db')
    fs.writeFileSync(
      runTask,
      JSON.stringify({
        schemaVersion: 1,
        taskId: 'rc-add',
        title: 'RC add fix',
        prompt: 'Fix add()',
        testFiles: ['test/math.test.mjs'],
        allowFiles: ['src/math.mjs'],
        reservePerAttempt: 30,
      }),
    )
    fs.writeFileSync(
      runScript,
      JSON.stringify({
        schemaVersion: 1,
        sourceKind: 'mock',
        attempts: [
          { edits: { 'src/math.mjs': 'export const add = (a, b) => a * b;\n' }, actualCost: 8 },
          { edits: { 'src/math.mjs': 'export const add = (a, b) => a + b;\n' }, actualCost: 12 },
        ],
      }),
    )
    const runRep = await runAxonJson(
      runner,
      ['run', '--task', runTask, '--repo', runRepo, '--db', runDb, '--provider-script', runScript, '--json'],
      'axon run',
    )
    assert.equal(runRep.ok, true)
    assert.equal(runRep.deliveryStatus, 'delivered')
    assert.equal(runRep.replay.ok, true)
    record('run+replay', `runId=${runRep.runId} attempts=${runRep.attempts.length} settled=${runRep.settlement.settled}`)

    // 4. `route compare` + `route run` (single & low-cost-escalate)
    const rCmp = await runAxonJson(runner, ['route', 'compare', '--json'], 'route compare')
    assert.equal(rCmp.ok, true)

    const srvObj = await startLoopbackMockServer((reqBody) => {
      const isCheap = reqBody.model === 'cheap'
      const content = JSON.stringify({
        edits: {
          'src/math.mjs': isCheap
            ? 'export const add = (a, b) => a * b;\n'
            : 'export const add = (a, b) => a + b;\n',
        },
      })
      return {
        id: `rc-mock-${reqBody.model}`,
        model: reqBody.model,
        choices: [{ message: { role: 'assistant', content }, finish_reason: 'stop' }],
        usage: {
          prompt_tokens: 10,
          completion_tokens: 10,
          total_tokens: 20,
          cost_unit: 'offline_logical_units',
          cost_amount: isCheap ? 5 : 14,
        },
      }
    })
    server = srvObj.server

    const rRepoSingle = path.join(tmpDir, 'route-single-repo')
    await initCalcRepo(rRepoSingle)
    const rSingle = await runAxonJson(
      runner,
      [
        'route', 'run',
        '--strategy', 'single',
        '--task', runTask,
        '--repo', rRepoSingle,
        '--db', path.join(tmpDir, 'route-single.db'),
        '--provider-url', srvObj.url,
        '--budget', '60',
        '--json',
      ],
      'route run single',
    )
    assert.equal(rSingle.ok, true)
    assert.equal(rSingle.deliveryStatus, 'delivered')

    const rRepoEsc = path.join(tmpDir, 'route-esc-repo')
    await initCalcRepo(rRepoEsc)
    const rEsc = await runAxonJson(
      runner,
      [
        'route', 'run',
        '--strategy', 'low-cost-escalate',
        '--task', runTask,
        '--repo', rRepoEsc,
        '--db', path.join(tmpDir, 'route-esc.db'),
        '--provider-url', srvObj.url,
        '--budget', '60',
        '--json',
      ],
      'route run low-cost-escalate',
    )
    assert.equal(rEsc.ok, true)
    assert.equal(rEsc.deliveryStatus, 'delivered')
    assert.equal(rEsc.attempts.length, 2)
    record('route', `compare=ok single=delivered(settled=${rSingle.settledBudget}) escalate=delivered(settled=${rEsc.settledBudget},attempts=2)`)

    // 5. `recover` diagnosis (healthy demo DB)
    const rec = await runAxonJson(
      runner,
      ['recover', '--db', demoDb, '--run-id', demo.run_id, '--now-ms', '999999', '--json'],
      'recover diagnosis',
    )
    assert.equal(rec.ok, true)
    assert.equal(rec.diagnosis.replay.ok, true)
    record('recover', `hasSchedulerTables=${rec.diagnosis.hasSchedulerTables} ok=true`)

    // 6. `context eval`
    const ctx = await runAxonJson(runner, ['context', 'eval', '--json'], 'context eval')
    assert.equal(ctx.ok, true)
    record('context eval', `hits=${ctx.cacheHits} invalidations=${ctx.cacheInvalidations}`)

    // 7. `swarm demo`
    const swarm = await runAxonJson(
      runner,
      ['swarm', 'demo', '--db', path.join(tmpDir, 'swarm.db'), '--json'],
      'swarm demo',
    )
    assert.equal(swarm.ok, true)
    assert.equal(swarm.userWipIntact, true)
    assert.equal(swarm.userUntrackedIntact, true)
    record('swarm demo', `workers=${swarm.workers.length} wipIntact=true untrackedIntact=true`)

    // 8. `compare`
    const cmp = await runAxonJson(
      runner,
      ['compare', '--seed', '42', '--budget', '100', '--concurrency', '4', '--json'],
      'compare',
    )
    assert.equal(cmp.ok, true)
    assert.equal(cmp.dataOrigin, 'offline_mock_synthetic')
    assert.equal(cmp.realModelQualityClaimAllowed, false)
    assert.equal(cmp.quotaSavingsClaimAllowed, false)
    assert.equal(cmp.endToEndBatch.ok, true)
    assert.equal(cmp.endToEndBatch.stages.length, 5)
    assert.ok(cmp.endToEndBatch.stages.every((s) => s.ok === true), 'all 5 end-to-end batch stages must pass')
    assert.equal(cmp.endToEndBatch.replayAllByteIdentical, true)
    assert.equal(cmp.endToEndBatch.scopeDisclosure.leanMachineChecked, false)
    assert.equal(cmp.endToEndBatch.scopeDisclosure.realBillingCostKnown, false)
    record('compare', `origin=${cmp.dataOrigin} replayMatches=${cmp.stateMachineReplay.replayMatches} batchStages=5/5`)

    // 9. `soak` (12 rounds with injected interrupts)
    const soak = await runAxonJson(
      runner,
      ['soak', '--rounds', '12', '--inject-interrupts', '--json'],
      'soak 12',
    )
    assert.equal(soak.ok, true)
    assert.equal(soak.roundsCompleted, 12)
    assert.equal(soak.danglingWorktreeViolations, 0)
    assert.equal(soak.staleLockViolations, 0)
    assert.equal(soak.residualProcessViolations, 0)
    assert.equal(soak.frozenBalanceViolations, 0)
    assert.equal(soak.sqliteIntegrityFailures, 0)
    assert.equal(soak.replayFailures, 0)
    record('soak-12', `clean=${soak.cleanDelivered} faulted=${soak.injectedFaultRounds} recovered=${soak.recoveredRounds} rolledBack=${soak.rolledBackRounds} leaks=0/0/0/0`)

    // 10. Real OS kill + double recover idempotency + idempotent retry + reconcile
    const crashRepo = path.join(tmpDir, 'crash-repo')
    await initCalcRepo(crashRepo)
    const crashBaseHead = await runGit(crashRepo, ['rev-parse', 'HEAD'])
    const crashDb = path.join(tmpDir, 'crash.db')
    const crashSockets = new Set()
    let crashHits = 0
    let resolveFirstHit = null
    const firstHitSeen = new Promise((resolve) => { resolveFirstHit = resolve })
    const crashServer = http.createServer((req, res) => {
      req.resume()
      req.on('end', () => {
        crashHits += 1
        if (crashHits === 1 && resolveFirstHit) {
          resolveFirstHit()
        }
        // Intentionally stall until child is killed.
        void res
      })
    })
    crashServer.on('connection', (sock) => {
      crashSockets.add(sock)
      sock.on('close', () => crashSockets.delete(sock))
    })
    await new Promise((resolve) => crashServer.listen(0, '127.0.0.1', resolve))
    try {
      const crashUrl = `http://127.0.0.1:${crashServer.address().port}`
      const crashChild = spawn(
        runner.cmd,
        [
          ...runner.prefix,
          'run',
          '--task', runTask,
          '--repo', crashRepo,
          '--db', crashDb,
          '--provider-url', crashUrl,
          '--idempotency-prefix', 'rc-crash',
          '--json',
        ],
        { stdio: ['ignore', 'pipe', 'pipe'] },
      )
      const crashClosed = new Promise((resolve) => crashChild.on('close', (code) => resolve(code)))
      await Promise.race([
        firstHitSeen,
        new Promise((_, reject) => setTimeout(() => reject(new Error('timed out waiting for crash server hit')), 15_000)),
      ])
      crashChild.kill()
      await crashClosed
      assert.equal(crashHits, 1, 'expected exactly 1 provider request before kill')

      const crashRunId = 'run_' + crypto.createHash('sha256').update('rc-crash').digest('hex').slice(0, 24)
      const r1 = await runAxonAllowFail(runner, [
        'recover', '--db', crashDb, '--run-id', crashRunId, '--reclaim-now-ms', '9000000000000', '--json',
      ])
      assert.notEqual(r1.code, 0)
      assert.equal(r1.json?.ok, false)
      assert.equal(r1.json?.diagnosis?.replay?.ok, true)
      assert.equal(r1.json?.diagnosis?.replay?.budgets?.[0]?.unknownHeld, 30)
      assert.ok((r1.json?.diagnosis?.recommendedCommands?.length ?? 0) > 0)
      const wtList = await runGit(crashRepo, ['worktree', 'list', '--porcelain'])
      assert.equal(wtList.split(/\r?\n/).filter((l) => l.startsWith('worktree ')).length, 1)

      const r2 = await runAxonAllowFail(runner, [
        'recover', '--db', crashDb, '--run-id', crashRunId, '--reclaim-now-ms', '9000000000000', '--json',
      ])
      assert.notEqual(r2.code, 0)
      assert.equal(r2.json?.ok, false)
      assert.equal(r2.json?.diagnosis?.replay?.budgets?.[0]?.unknownHeld, 30)
      assert.equal(r2.json?.diagnosis?.replay?.eventCount, r1.json?.diagnosis?.replay?.eventCount)
      assert.equal(r2.json?.reclaim?.reservationsMarkedUnknown?.length, 0)
      assert.equal(r2.json?.reclaim?.requeuedTasks?.length, 0)

      const retry = await runAxonAllowFail(runner, [
        'run',
        '--task', runTask,
        '--repo', crashRepo,
        '--db', crashDb,
        '--provider-url', crashUrl,
        '--idempotency-prefix', 'rc-crash',
        '--json',
      ])
      assert.notEqual(retry.code, 0)
      assert.equal(retry.json?.ok, false)
      assert.equal(retry.json?.replayedIdempotently, true)
      assert.equal(crashHits, 1, 'idempotent retry must not re-dispatch to provider')
      assert.equal(await runGit(crashRepo, ['rev-parse', 'HEAD']), crashBaseHead)

      const recOk = await runAxonAllowFail(runner, [
        'recover', '--db', crashDb, '--run-id', crashRunId, '--reconcile', 'res-1', '--actual', '12', '--json',
      ])
      assert.equal(recOk.code, 0)
      assert.equal(recOk.json?.ok, true)
      assert.equal(recOk.json?.diagnosis?.replay?.ok, true)
      assert.equal(recOk.json?.diagnosis?.unknownReservations?.length, 0)
      assert.equal(recOk.json?.diagnosis?.replay?.budgets?.[0]?.settled, 12)
      assert.equal(recOk.json?.diagnosis?.replay?.budgets?.[0]?.unknownHeld, 0)
      record('crash+double-recover+reconcile', `runId=${crashRunId} hits=${crashHits} wt=1 settled=12 unknownHeld=0`)
    } finally {
      for (const sock of crashSockets) sock.destroy()
      await new Promise((resolve) => crashServer.close(resolve))
    }

    // 10. `bench self-check` (builtin + optional legacy corpora)
    const builtin = await runAxonJson(
      runner,
      ['bench', 'self-check', '--suite', 'builtin', '--json'],
      'bench builtin',
    )
    assert.equal(builtin.ok, true)
    assert.equal(builtin.refsPassed, 3)
    assert.equal(builtin.suiteIdentityVerified, true)
    record('bench builtin', `${builtin.refsPassed}/${builtin.totalTasks}`)

    if (legacyInputDir) {
      for (const [suite, expected] of [['w4_23', 23], ['base100', 100]]) {
        const rep = await runAxonJson(
          runner,
          ['bench', 'self-check', '--suite', suite, '--input-dir', legacyInputDir, '--json'],
          `bench ${suite}`,
        )
        assert.equal(rep.ok, true)
        assert.equal(rep.refsPassed, expected)
        assert.equal(rep.suiteIdentityVerified, true)
        record(`bench ${suite}`, `${rep.refsPassed}/${rep.totalTasks} (${rep.durationMs}ms)`)
      }
    } else {
      console.log('[SKIP] legacy corpora (pass --with-legacy-input <dir> for w4_23 and base100)')
    }

    const summary = {
      schemaVersion: 1,
      ok: true,
      version: ver,
      checks,
    }
    if (summaryOut) {
      fs.mkdirSync(path.dirname(summaryOut), { recursive: true })
      fs.writeFileSync(summaryOut, JSON.stringify(summary, null, 2))
    }
    console.log(`[PASS] rc-acceptance completed (${checks.length} checks passed)`)
  } finally {
    if (server) server.close()
    fs.rmSync(tmpDir, { recursive: true, force: true })
  }
}

main().catch((err) => {
  console.error(`[FAIL] rc-acceptance unexpected error: ${err.stack || err}`)
  process.exit(1)
})
