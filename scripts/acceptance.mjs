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

function verifyBenchReport(report, suite, expectedCount, expectedSources, expectedOrderedIdsSha256) {
  assert.equal(report.ok, true, `${suite} failed: ${JSON.stringify(report.anomalies)}`)
  assert.equal(report.suite, suite, `unexpected suite name: ${report.suite}`)
  assert.equal(report.expectedTasks, expectedCount, `${suite} expectedTasks mismatch`)
  assert.equal(report.totalTasks, expectedCount, `${suite} totalTasks mismatch`)
  assert.equal(report.suiteIdentityVerified, true, `${suite} suiteIdentityVerified must be true`)
  assert.equal(
    report.orderedIdsSha256,
    expectedOrderedIdsSha256,
    `${suite} orderedIdsSha256 mismatch: got ${report.orderedIdsSha256}, expected ${expectedOrderedIdsSha256}`,
  )
  assert.equal(report.infraErrors, 0, `${suite} infraErrors must be 0`)
  assert.ok(Array.isArray(report.anomalies), `${suite} anomalies must be an array`)
  assert.equal(report.anomalies.length, 0, `${suite} anomalies must be empty: ${JSON.stringify(report.anomalies)}`)
  assert.ok(Array.isArray(report.sources) && report.sources.length > 0, `${suite} sources must be non-empty`)
  for (const req of expectedSources) {
    const found = report.sources.find((s) => s.file === req.file)
    assert.ok(found, `${suite} missing source ${req.file}`)
    assert.equal(found.identityVerified, true, `${suite} source ${req.file} identityVerified must be true`)
    if (req.taskCount !== undefined) {
      assert.equal(found.taskCount, req.taskCount, `${suite} source ${req.file} taskCount mismatch`)
    }
    if (req.selectedCount !== undefined) {
      assert.equal(
        found.selectedCount,
        req.selectedCount,
        `${suite} source ${req.file} selectedCount mismatch`,
      )
    }
    if (req.sha256 !== undefined) {
      assert.equal(found.sha256, req.sha256, `${suite} source ${req.file} sha256 mismatch`)
    }
    if (req.orderedIdsSha256 !== undefined) {
      assert.equal(
        found.orderedIdsSha256,
        req.orderedIdsSha256,
        `${suite} source ${req.file} orderedIdsSha256 mismatch`,
      )
    }
  }

  assert.ok(Array.isArray(report.results), `${suite} results must be an array`)
  assert.equal(report.results.length, expectedCount, `${suite} results length mismatch`)
  const seenIds = new Set()
  let starterFailedCount = 0
  let refPassedCount = 0
  for (const row of report.results) {
    assert.equal(typeof row.id, 'string', `${suite} row.id must be string`)
    assert.ok(row.id.length > 0, `${suite} row.id must be non-empty`)
    assert.ok(!seenIds.has(row.id), `${suite} duplicate task id: ${row.id}`)
    seenIds.add(row.id)
    assert.equal(row.ok, true, `${suite} task ${row.id} row.ok must be true`)
    assert.equal(row.starterFailedAsExpected, true, `${suite} task ${row.id} starter flag`)
    assert.equal(row.refPassed, true, `${suite} task ${row.id} ref flag`)

    const st = row.starter
    assert.equal(st.infraError, null, `${suite} task ${row.id} starter infraError`)
    assert.equal(st.passed, false, `${suite} task ${row.id} starter must fail`)
    assert.ok(Number.isInteger(st.exitCode) && st.exitCode !== 0, `${suite} task ${row.id} starter exitCode`)
    assert.ok(st.testsRun > 0, `${suite} task ${row.id} starter testsRun > 0`)
    assert.ok(st.testsFailed > 0, `${suite} task ${row.id} starter testsFailed > 0`)
    assert.equal(st.testsCancelled, 0, `${suite} task ${row.id} starter testsCancelled == 0`)
    starterFailedCount++

    const rf = row.reference
    assert.equal(rf.infraError, null, `${suite} task ${row.id} ref infraError`)
    assert.equal(rf.passed, true, `${suite} task ${row.id} ref must pass`)
    assert.equal(rf.exitCode, 0, `${suite} task ${row.id} ref exitCode == 0`)
    assert.ok(rf.testsRun > 0, `${suite} task ${row.id} ref testsRun > 0`)
    assert.ok(rf.testsPassed > 0, `${suite} task ${row.id} ref testsPassed > 0`)
    assert.equal(rf.testsPassed, rf.testsRun, `${suite} task ${row.id} ref testsPassed == testsRun`)
    assert.equal(rf.testsFailed, 0, `${suite} task ${row.id} ref testsFailed == 0`)
    assert.equal(rf.testsSkipped, 0, `${suite} task ${row.id} ref testsSkipped == 0`)
    assert.equal(rf.testsTodo, 0, `${suite} task ${row.id} ref testsTodo == 0`)
    assert.equal(rf.testsCancelled, 0, `${suite} task ${row.id} ref testsCancelled == 0`)
    refPassedCount++
  }

  assert.equal(starterFailedCount, expectedCount)
  assert.equal(refPassedCount, expectedCount)
  assert.equal(report.startersFailedAsExpected, starterFailedCount)
  assert.equal(report.refsPassed, refPassedCount)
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
  assert.ok(Array.isArray(replay.mismatches), 'replay.mismatches must be an array')
  assert.equal(replay.mismatches.length, 0, `replay mismatches: ${JSON.stringify(replay.mismatches)}`)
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
  verifyBenchReport(
    builtin,
    'builtin',
    3,
    [
      {
        file: 'embedded',
        taskCount: 3,
        selectedCount: 3,
        orderedIdsSha256: '439f35c0a165a945caf573fbad95157c4977aa771239a02c337274b2126dbc3a',
      },
    ],
    '439f35c0a165a945caf573fbad95157c4977aa771239a02c337274b2126dbc3a',
  )
  console.log(`[PASS] bench builtin ${builtin.refsPassed}/${builtin.totalTasks}`)

  // 4. Optional fixed legacy corpora self-checks when explicitly provided.
  if (legacyInputDir) {
    for (const [suite, expected, expectedSources, expectedSuiteIdsSha] of [
      [
        'w4_23',
        23,
        [
          {
            file: 'base100.json',
            taskCount: 100,
            selectedCount: 20,
            sha256: 'b842b4f95d326cc29bac4072dbd3ab719b731abdbfccde74ef810a1829ad3c57',
            orderedIdsSha256: '688383206c55da4d316460ffbfdde1aa137558f466dd7b3fe68af54e70cd8a8c',
          },
          {
            file: 'multi.json',
            taskCount: 3,
            selectedCount: 3,
            sha256: '0bbf9db5bddee4e6ed3dbf526ce8eda0965b4fcab3c6a6f27db708b26311f75d',
            orderedIdsSha256: '2a729100ae3736ad119c5bfdb6319284d1086a2e2602bc16b392e62974104804',
          },
        ],
        'eebda801a861256d50ddc9375ee9a3b609df066adb8b7212b6bcd8a4c59d7707',
      ],
      [
        'base100',
        100,
        [
          {
            file: 'base100.json',
            taskCount: 100,
            selectedCount: 100,
            sha256: 'b842b4f95d326cc29bac4072dbd3ab719b731abdbfccde74ef810a1829ad3c57',
            orderedIdsSha256: 'b94c2907eae64ab0446e1101506e5eabf13c9493a7f9b65319979e811a2a6227',
          },
        ],
        'b94c2907eae64ab0446e1101506e5eabf13c9493a7f9b65319979e811a2a6227',
      ],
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
      verifyBenchReport(report, suite, expected, expectedSources, expectedSuiteIdsSha)
      console.log(`[PASS] bench ${suite} ${report.refsPassed}/${report.totalTasks} (${report.durationMs}ms)`)
    }
  } else {
    console.log('[SKIP] legacy corpora (pass --with-legacy-input <dir> to verify w4_23 and base100)')
  }
} finally {
  fs.rmSync(tmpDir, { recursive: true, force: true })
}
