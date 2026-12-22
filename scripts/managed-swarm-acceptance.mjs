#!/usr/bin/env node
// Run against a named candidate. All policies, repositories and receipts are disposable.
import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { once } from 'node:events'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'

assert.equal(process.platform, 'win32', 'requires Windows Job Objects and LPAC')
assert.equal(process.argv[2], '--bin', 'use --bin <candidate.exe>')
const bin = fs.realpathSync(process.argv[3])
const root = fs.mkdtempSync(path.join(os.tmpdir(), 'axon managed '))
const at = (...parts) => path.join(root, ...parts)
const local = at('local')
const source = at('source')
const policyFile = at('policy.json')
const planFile = at('plan.json')
const env = Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^(GIT_|LOCALAPPDATA$)/i.test(k)))
Object.assign(env, { LOCALAPPDATA: local, AXON_CANARY: 'host-only' })
const options = { env, cwd: root, windowsHide: true, timeout: 60000 }
const inputs = ['--policy', policyFile, '--plan', planFile]
const write = (name, contents) => {
  fs.mkdirSync(path.dirname(name), { recursive: true })
  fs.writeFileSync(name, typeof contents === 'string' ? contents : JSON.stringify(contents))
}
const read = name => fs.readFileSync(name, 'utf8')
const workers = Array.from({ length: 4 }, (_, i) => ({
  id: `worker${i}`, edits: { [`src/unit${i}.mjs`]: 'export default 42;\n' }
}))
workers[0].edits['lab/trial.mjs'] = 'export default true;\n'
const tests = ['test/check.mjs']
const policy = {
  sourceRoot: source, experiment: ['lab'], controlled: ['src'], reference: ['test'],
  forbidden: ['src/private'], verifier: 'node', timeoutMs: 12000, postMergeTests: tests,
  grants: Object.fromEntries(workers.map(({ id }, i) => [id, { files: [`src/unit${i}.mjs`], tests }])),
  limits: { maxWorkers: 2, initialWorkers: 1, activeProcesses: 16, memoryMib: 768, cpuPercent: 35,
    budget: 8, costPerWorker: 2 }
}
const plan = { workers }
function command(args, success = true) {
  const out = spawnSync(bin, ['swarm', ...args], { ...options, encoding: 'utf8' })
  if (out.error) throw out.error
  assert.equal(out.status, success ? 0 : 1, `${args[0]} ${out.stderr} ${out.stdout}`)
  return out.stdout ? JSON.parse(out.stdout) : out.stderr
}
function denied(p, data, reason) {
  write(policyFile, p)
  write(planFile, data)
  for (const action of ['preview', 'run']) {
    const response = command([action, ...inputs], false)
    if (typeof response === 'string') assert.match(response, reason)
    else {
      assert.equal(response.phase, 'failed')
      assert.equal(response.admittedCredits, 0)
      assert.match(response.error, reason)
    }
  }
}

async function liveRun(action) {
  const child = spawn(bin, ['swarm', 'run', ...inputs], options)
  const done = once(child, 'close')
  let out = '', err = ''
  child.stdout.setEncoding('utf8').on('data', data => { out += data })
  child.stderr.setEncoding('utf8').on('data', data => { err += data })
  try {
    async function until(check) {
      const deadline = Date.now() + 20000
      while (Date.now() < deadline && child.exitCode === null) {
        const id = err.match(/swarm ([a-f0-9]{32})/)?.[1]
        if (id) {
          const state = command(['status', '--id', id])
          if (check(state)) return state
        }
        await sleep(40)
      }
      assert.fail(`no matching live receipt: ${err} ${out}`)
    }
    const state = await until(s => s.activeWorkers === 1 && s.live?.activeProcesses >= 2)
    assert.deepEqual(state.live.limits, { activeProcesses: 16, memoryMib: 768, cpuPercent: 35 })
    await action(state, until, done)
    const [code] = await done
    return { code, out, err }
  } finally {
    if (child.exitCode === null && child.signalCode === null) child.kill()
    await done
  }
}

try {
  fs.mkdirSync(local)
  const canary = at('host-only.txt')
  write(canary, 'unchanged')
  for (const i of workers.keys()) write(at('source', 'src', `unit${i}.mjs`), 'export default 0;\n')
  write(at('source', 'src', 'private', 'secret.txt'), 'excluded')
  write(at('source', 'unlisted.txt'), 'excluded')
  write(at('source', tests[0]), [
    "import test from 'node:test'",
    "import assert from 'node:assert/strict'",
    "import fs from 'node:fs'",
    "test('restricted verification', async () => {",
    "  assert.equal(Object.hasOwn(process.env, 'AXON_CANARY'), false)",
    `  assert.throws(() => fs.readFileSync(${JSON.stringify(canary)}), { code: 'ERR_ACCESS_DENIED' })`,
    "  assert.throws(() => fs.writeFileSync('src/unit0.mjs', 'wrong'), { code: 'ERR_ACCESS_DENIED' })",
    "  assert.equal(fs.existsSync('src/private/secret.txt'), false)",
    "  await new Promise(resolve => setTimeout(resolve, 1000))",
    '})'
  ].join('\n'))

  const edit = file => ({ workers: [{ id: 'worker0', edits: { [file]: 'wrong' } }] })
  for (const file of ['src/unit1.mjs', tests[0], 'src/private/x', 'lab/../policy.json', 'lab/stable/x',
    'lab/backup/x', 'lab/security-policy/x', 'lab/.git/config', 'unlisted.txt']) {
    denied(policy, edit(file), /denied write/)
  }
  denied(policy, { workers: [{ ...workers[0], budget: 200 }] }, /unknown field/)
  denied(policy, { workers: [{ ...workers[0], minimumSecurity: 'L0' }] }, /unknown field/)
  denied({ ...policy, minimumSecurity: 'L4' }, plan, /unknown variant/)
  write(policyFile, { ...policy, minimumSecurity: 'L3' })
  write(planFile, plan)
  const vm = command(['preview', ...inputs])
  assert.equal(vm.enforced, false)
  assert.equal(vm.security.required, 'L3')
  assert.equal(vm.security.status, 'blocked')
  assert.match(command(['run', ...inputs, '--min-security', 'L0'], false), /requires L3/)
  write(policyFile, { ...policy, minimumSecurity: 'L0' })
  assert.equal(command(['preview', ...inputs]).security.required, 'L2')
  assert.match(command(['run', ...inputs, '--min-security', 'L3'], false), /requires L3/)
  console.log('PASS worker override rejected, L2 floor held, VM-only preview available and run denied')
  denied({ ...policy, limits: { ...policy.limits, budget: 7 } }, plan, /global budget/)
  denied({ ...policy, verifier: 'cargo' }, plan, /Cargo testFiles/)
  const alias = at('source', 'src', 'alias.txt')
  fs.linkSync(canary, alias)
  try { denied(policy, plan, /aliased input/) } finally { fs.unlinkSync(alias) }
  write(policyFile, policy)
  write(planFile, plan)
  const preview = command(['preview', ...inputs])
  assert.equal(preview.enforced, false)
  assert.equal(preview.defaultAccess, 'deny')
  assert.equal(preview.plannedCredits, 8)
  assert.deepEqual(preview.authorizedInputs, [...workers.map((_, i) => `src/unit${i}.mjs`), ...tests])
  console.log('PASS preview and execution reject unauthorized edits, budget, aliases and verifier mismatch')

  // Force profile reservation to fail under this temporary application root only.
  const profiles = at('local', 'Axon', 'SandboxProfiles')
  write(profiles, 'not a directory')
  const failure = command(['run', ...inputs], false)
  assert.equal(failure.phase, 'failed')
  assert.equal(failure.dispatched, 1)
  assert.equal(failure.checks.length, 1)
  assert.ok(failure.checks[0].infraError && !failure.checks[0].sandbox)
  fs.unlinkSync(profiles)
  console.log('PASS profile creation failure stops dispatch without host fallback')

  const stopped = await liveRun(async ({ id, receipt }, until, done) => {
    const stop = command(['stop', '--id', id])
    assert.equal(stop.stopConfirmed, true)
    assert.equal(stop.activeProcesses, 0)
    await done
    const after = command(['status', '--id', id])
    assert.equal(after.phase, 'stopped')
    assert.equal(after.live, null)
    assert.equal(JSON.parse(read(receipt)).phase, 'stopped')
  })
  assert.equal(stopped.code, 125)
  console.log('PASS emergency stop confirmed zero active processes and persisted stopped receipt')

  const run = await liveRun(async ({ id }, until) => {
    const scale = n => ['scale', '--id', id, '--workers', String(n)]
    for (const n of [0, 3]) assert.match(command(scale(n), false), /exceeds policy/)
    assert.equal(command(scale(2)).requestedWorkers, 2)
    await until(s => s.activeWorkers === 2 && s.live?.activeProcesses >= 3)
    assert.equal(command(scale(1)).requestedWorkers, 1)
    await until(s => s.targetWorkers === 1 && s.activeWorkers === 1 && s.dispatched > 2)
  })
  assert.equal(run.code, 0, run.err + run.out)
  const result = JSON.parse(run.out)
  assert.equal(result.phase, 'completed')
  assert.equal(result.security.required, 'L2')
  assert.equal(result.security.status, 'launchCheckRequired')
  assert.equal(result.policySha256, preview.policySha256)
  assert.equal(result.planSha256, preview.planSha256)
  assert.equal(result.peakWorkers, 2)
  assert.equal(result.dispatched, 4)
  assert.deepEqual(result.ledger, { available: 0, reserved: 0, settled: 8 })
  assert.equal(result.checks.length, 5)
  for (const check of result.checks) {
    assert.ok(check.passed && check.testsRun === 1)
    assert.equal(check.sandbox.backend, 'windows-lpac-job')
    assert.equal(check.sandbox.networkCapabilities, false)
  }
  for (const worker of workers) {
    for (const [name, body] of Object.entries(worker.edits)) {
      assert.equal(read(path.join(result.candidate, name)), body)
      if (name.startsWith('lab/')) assert.ok(!fs.existsSync(path.join(source, name)))
      else assert.equal(read(path.join(source, name)), 'export default 0;\n')
    }
  }
  assert.equal(read(canary), 'unchanged')
  assert.equal(read(policyFile), JSON.stringify(policy))
  assert.ok(!fs.existsSync(path.join(result.candidate, 'src/private')))
  assert.ok(!fs.existsSync(path.join(result.candidate, 'unlisted.txt')))
  console.log('PASS scale 1 -> 2 -> 1, 4 workers, 5 isolated checks, 8 credits, candidate-only writes')
  console.log(JSON.stringify({ id: result.id, kernel: result.kernel, ledger: result.ledger }))
} finally {
  fs.rmSync(root, { recursive: true, force: true, maxRetries: 8 })
}
