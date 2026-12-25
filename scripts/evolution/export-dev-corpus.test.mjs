import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import {
  assertSafeDevOutputPath,
  exportDevCorpus,
  filterAndBuildDevCorpus,
  isEvalIsolationForbiddenOutput,
} from './export-dev-corpus.mjs'

test('blocks writing dev corpus into hidden, unseen, or referee-protected paths', () => {
  for (const bad of [
    'scripts/self-repair/hidden/dev.jsonl',
    'tests/hidden/dev.jsonl',
    '.local/hidden-tests/dev.jsonl',
    'bench/unseen_wave3/dev.jsonl',
    'bench/unseen-eval/dev.jsonl',
    'scripts/evolution/select.mjs',
    'crates/axon-pool/src/test_guard.rs',
  ]) {
    assert.equal(isEvalIsolationForbiddenOutput(bad), true, bad)
    assert.throws(() => assertSafeDevOutputPath(bad), /refused to write dev_regression/)
  }
  assert.equal(isEvalIsolationForbiddenOutput('.local/runs/dev-corpus/dev.jsonl'), false)
})

test('excludes hidden manifest overlaps and referee paths while summarizing verified telemetry', () => {
  const { records, summary } = filterAndBuildDevCorpus(
    {
      dispatches: [
        {
          request_id: 'req-ok',
          logical_task_id: 'task-dev-1',
          task_profile_key: 'writer:rust',
          status: 'completed',
          verification_outcome: 'verified_ok',
          prefix_hash: 'abc123',
          prefix_bytes: 512,
          failure_signature: null,
        },
        {
          request_id: 'req-fail',
          logical_task_id: 'task-dev-2',
          task_profile_key: 'writer:rust',
          status: 'failed',
          verification_outcome: 'verify_failed',
          failure_signature: `error[E0308] token ${'sk-' + 'a'.repeat(24)}`,
        },
        {
          request_id: 'req-hidden',
          logical_task_id: 'hidden-secret-task',
          task_profile_key: 'writer:rust',
          status: 'completed',
          verification_outcome: 'verified_ok',
        },
        {
          request_id: 'req-manifest',
          logical_task_id: 'frozen-eval-42',
          task_profile_key: 'writer:rust',
          status: 'completed',
          verification_outcome: 'verified_ok',
        },
        {
          request_id: 'req-referee',
          logical_task_id: 'task-dev-3',
          status: 'failed',
          verification_outcome: 'verify_failed',
          failure_signature: 'touched scripts/self-repair/trial.mjs unexpectedly',
        },
      ],
      negatives: [
        {
          logical_task_id: 'task-dev-2',
          failure_signature: 'compile_error',
          sanitized_summary: 'mismatch',
        },
      ],
    },
    { hiddenManifest: { taskIds: ['frozen-eval-42'], paths: ['secret_eval/'] } },
  )

  assert.equal(records.length, 3)
  assert.equal(summary.split, 'dev_regression')
  assert.equal(summary.eligibleForFinalEval, false)
  assert.equal(summary.excludedHiddenOverlap, 2)
  assert.equal(summary.excludedProtected, 1)
  assert.equal(summary.verificationCounts.verified_ok, 1)
  assert.equal(summary.verificationCounts.verify_failed, 1)
  assert.equal(summary.withFailureSignature, 2)
  assert.equal(summary.withPrefixHash, 1)
  const failRec = records.find(r => r.requestId === 'req-fail')
  assert.ok(failRec.failureSignature.includes('[REDACTED]'))
  assert.equal(failRec.failureSignature.includes('a'.repeat(20)), false)
})

test('exportDevCorpus reads sqlite db read-only and emits jsonl + summary', () => {
  const dir = mkdtempSync(join(tmpdir(), 'axon-dev-corpus-'))
  try {
    const dbPath = join(dir, 'pool.db')
    const outPath = join(dir, 'out', 'dev.jsonl')
    const manifestPath = join(dir, 'hidden.json')
    writeFileSync(manifestPath, JSON.stringify({ taskIds: ['eval-heldout-1'] }), 'utf8')
    const py = `
import sqlite3, sys
conn = sqlite3.connect(sys.argv[1])
conn.execute("""CREATE TABLE dispatch_log (
    request_id TEXT, logical_task_id TEXT, task_profile_key TEXT, status TEXT,
    verification_outcome TEXT, failure_signature TEXT, prefix_hash TEXT, prefix_bytes INTEGER,
    created_at_ms INTEGER
)""")
conn.execute("INSERT INTO dispatch_log VALUES ('r1','dev-1','writer','completed','verified_ok',NULL,'ph1',120,100)")
conn.execute("INSERT INTO dispatch_log VALUES ('r2','eval-heldout-1','writer','completed','verified_ok',NULL,'ph2',120,200)")
conn.execute("""CREATE TABLE negative_results (
    id INTEGER, logical_task_id TEXT, failure_signature TEXT, sanitized_summary TEXT, created_at_ms INTEGER
)""")
conn.execute("INSERT INTO negative_results VALUES (1,'dev-1','err_sig','summary',150)")
conn.commit()
conn.close()
`
    const init = spawnSync('python', ['-I', '-B', '-X', 'utf8', '-c', py, dbPath], { encoding: 'utf8' })
    assert.equal(init.status, 0, init.stderr)

    const result = exportDevCorpus({ dbPath, outPath, hiddenManifestPath: manifestPath, limit: 100 })
    assert.equal(result.summary.totalExported, 2)
    assert.equal(result.summary.excludedHiddenOverlap, 1)
    assert.equal(result.summary.verificationCounts.verified_ok, 1)
    assert.equal(result.summary.withPrefixHash, 1)
    const lines = readFileSync(result.outPath, 'utf8').trim().split('\n').map(l => JSON.parse(l))
    assert.equal(lines.length, 2)
    assert.ok(lines.every(l => l.split === 'dev_regression' && l.eligibleForFinalEval === false))
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})
