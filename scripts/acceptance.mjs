#!/usr/bin/env node
/**
 * Re-runnable local acceptance script for AXON Rust v0.1.0.
 *
 * Usage:
 *   node scripts/acceptance.mjs
 *   node scripts/acceptance.mjs --with-legacy-input .local/input
 *
 * Exits non-zero on any failure. Never fabricates external corpus results.
 */

import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

function parseArgs(argv) {
  let legacyInputDir = null
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--with-legacy-input') {
      legacyInputDir = argv[++i]
      if (!legacyInputDir) {
        throw new Error('--with-legacy-input requires a directory path')
      }
    } else if (argv[i] === '--help' || argv[i] === '-h') {
      console.log('Usage: node scripts/acceptance.mjs [--with-legacy-input <dir>]')
      process.exit(0)
    } else {
      throw new Error(`Unknown argument: ${argv[i]}`)
    }
  }
  return { legacyInputDir }
}

function runJson(args, label) {
  const res = spawnSync('cargo', args, {
    encoding: 'utf8',
    maxBuffer: 20 * 1024 * 1024,
  })
  if (res.status !== 0) {
    console.error(`[FAIL] ${label} (exit=${res.status})`)
    if (res.stderr) console.error(res.stderr.trim())
    if (res.stdout) console.error(res.stdout.trim())
    process.exit(res.status || 1)
  }
  let parsed
  try {
    parsed = JSON.parse(res.stdout)
  } catch (err) {
    console.error(`[FAIL] ${label}: invalid JSON on stdout: ${err.message}`)
    console.error(res.stdout.slice(0, 600))
    process.exit(1)
  }
  return parsed
}

const { legacyInputDir } = parseArgs(process.argv.slice(2))
const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'axon-acceptance-'))
const dbPath = path.join(tmpDir, 'acceptance.db')

try {
  // 1. Offline real-Git demo with retry, merge, re-verify, and idempotent settlement.
  const demo = runJson(
    ['run', '--locked', '-q', '-p', 'axon-cli', '--', 'demo', '--db', dbPath, '--json'],
    'axon demo',
  )
  assert.equal(demo.ok, true, 'demo.ok must be true')
  assert.equal(typeof demo.run_id, 'string', 'demo.run_id must be a string')
  const runId = demo.run_id
  assert.ok(runId.length > 0, 'run_id must be non-empty')
  assert.equal(demo.budget.available, 63, 'demo available balance must be 63')
  assert.equal(demo.budget.settled, 37, 'demo settled balance must be 37')
  assert.equal(demo.budget.reserved, 0, 'demo reserved balance must be 0')
  assert.equal(demo.budget.idempotentReplayVerified, true)
  assert.equal(demo.fourState.deliveryStatus, 'delivered')
  console.log(`[PASS] demo runId=${runId} budget=63/37/0`)

  // 2. Separate-process strict read-only replay.
  const replay = runJson(
    [
      'run',
      '--locked',
      '-q',
      '-p',
      'axon-cli',
      '--',
      'replay',
      '--db',
      dbPath,
      '--run-id',
      runId,
      '--json',
    ],
    'axon replay',
  )
  assert.equal(replay.ok, true, 'replay.ok must be true')
  assert.equal(replay.statesMatch, true, 'full replay must match checkpoint+tail replay')
  assert.equal(replay.dbTablesMatch, true, 'SQLite tables must match replayed state')
  assert.equal(replay.conservationOk, true, 'budget conservation must hold')
  assert.equal(replay.budgets[0].available, 63)
  assert.equal(replay.budgets[0].settled, 37)
  assert.equal(replay.budgets[0].reserved, 0)
  console.log(`[PASS] replay sha256=${replay.stateSha256.slice(0, 16)}...`)

  // 3. Built-in standalone benchmark self-check (no external files required).
  const builtin = runJson(
    [
      'run',
      '--locked',
      '-q',
      '-p',
      'axon-cli',
      '--',
      'bench',
      'self-check',
      '--suite',
      'builtin',
      '--json',
    ],
    'bench builtin',
  )
  assert.equal(builtin.ok, true)
  assert.equal(builtin.startersFailedAsExpected, 3)
  assert.equal(builtin.refsPassed, 3)
  assert.equal(builtin.infraErrors, 0)
  console.log(`[PASS] bench builtin ${builtin.refsPassed}/${builtin.totalTasks}`)

  // 4. Optional fixed legacy corpora self-checks when explicitly provided.
  if (legacyInputDir) {
    for (const [suite, expected] of [
      ['w4_23', 23],
      ['base100', 100],
    ]) {
      const report = runJson(
        [
          'run',
          '--locked',
          '-q',
          '-p',
          'axon-cli',
          '--',
          'bench',
          'self-check',
          '--suite',
          suite,
          '--input-dir',
          legacyInputDir,
          '--json',
        ],
        `bench ${suite}`,
      )
      assert.equal(report.ok, true, `${suite} failed: ${JSON.stringify(report.anomalies)}`)
      assert.equal(report.totalTasks, expected)
      assert.equal(report.startersFailedAsExpected, expected)
      assert.equal(report.refsPassed, expected)
      assert.equal(report.infraErrors, 0)
      console.log(`[PASS] bench ${suite} ${report.refsPassed}/${report.totalTasks} (${report.durationMs}ms)`)
    }
  } else {
    console.log('[SKIP] legacy corpora (pass --with-legacy-input <dir> to verify w4_23 and base100)')
  }
} finally {
  fs.rmSync(tmpDir, { recursive: true, force: true })
}
