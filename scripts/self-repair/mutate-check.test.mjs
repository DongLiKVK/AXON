import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  OPERATORS,
  applyMutation,
  classifyMutationOutcome,
  discoverMutationsForSource,
  flipBoundaryOperator,
  generateEscapeTicket,
  parseCliArgs,
  revertMutation,
  runMutationSuite,
  sanitizeTicketText,
  verifyUniqueMatch,
} from './mutate-check.mjs';

const SAMPLE_RUST = `use std::collections::BTreeMap;

/// Doc comment with a < b comparison should never mutate.
pub fn check_budget(reserved: u64, held: u64, available: u64, flag: bool) -> Result<u64, &'static str> {
    let items: Vec<u64> = Vec::new();
    let _msg = "if a < b { return Err(x); }";
    if reserved < held {
        return Err("insufficient");
    }
    let remaining = available.saturating_sub(10);
    if !flag {
        return Err("flag disabled");
    }
    let in_cooldown = reserved > held;
    if in_cooldown {
        let _x = items.len();
    }
    Ok(remaining)
}

#[cfg(test)]
mod tests {
    #[test]
    fn inside_test_module_ignored() {
        let a = 1u64;
        let b = 2u64;
        if a < b {
            let _ = b.saturating_sub(1);
        }
    }
}
`;

test('flipBoundaryOperator is strictly reversible across all four operators', () => {
  for (const op of ['<', '<=', '>', '>=']) {
    const once = flipBoundaryOperator(op);
    assert.notEqual(once, op);
    assert.equal(flipBoundaryOperator(once), op);
  }
  assert.throws(() => flipBoundaryOperator('=='), /unsupported boundary operator/);
});

test('discoverMutationsForSource finds all four operator families and skips comments, strings, generics, and #[cfg(test)]', () => {
  const mutants = discoverMutationsForSource(
    'crates/axon-core/src/sample.rs',
    'axon-core',
    SAMPLE_RUST,
    'cargo test --locked --offline -p axon-core --lib',
    ['crates/axon-core/tests/sample.rs'],
  );

  const opsFound = new Set(mutants.map(m => m.operator));
  for (const op of OPERATORS) {
    assert.ok(opsFound.has(op), `expected operator ${op} to be discovered`);
  }

  for (const m of mutants) {
    // Never mutate inside #[cfg(test)] block (starts around line 21).
    assert.ok(m.line < 21, `mutant leaked into #[cfg(test)] at line ${m.line}`);
    // Never mutate doc comment, Vec<u64>, or string literal.
    assert.ok(!m.contextAnchor.includes('Doc comment') || m.line > 4);
    assert.ok(!m.before.includes('Vec'));
    assert.ok(!m.before.includes('return Err(x)'));
    // Every mutant must be uniquely anchored and exactly reversible.
    assert.equal(verifyUniqueMatch(SAMPLE_RUST, m), true);
    const mutated = applyMutation(SAMPLE_RUST, m);
    assert.notEqual(mutated, SAMPLE_RUST);
    assert.equal(revertMutation(mutated, m), SAMPLE_RUST);
  }
});

test('verifyUniqueMatch rejects ambiguous anchors and missing targets', () => {
  const dup = 'if a < b {\n    return;\n}\nif a < b {\n    return;\n}\n';
  assert.equal(verifyUniqueMatch(dup, { contextAnchor: 'if a < b {', before: ' < ' }), false);
  assert.equal(verifyUniqueMatch(dup, { contextAnchor: 'nonexistent', before: 'x' }), false);
  assert.throws(() => applyMutation(dup, { mutantId: 'm1', contextAnchor: 'if a < b {', before: ' < ', mutatedAnchor: 'if a <= b {' }), /non-unique/);
});

test('classifyMutationOutcome distinguishes killed, escaped, build_failed, and timeout accurately', () => {
  assert.deepEqual(
    classifyMutationOutcome({
      exitCode: 101,
      stdout: 'test result: FAILED. 3 passed; 1 failed; 0 ignored',
      stderr: '',
      timedOut: false,
    }),
    { status: 'killed', testsPassed: 3, testsFailed: 1, zeroTestsRan: false },
  );

  assert.deepEqual(
    classifyMutationOutcome({
      exitCode: 0,
      stdout: 'test result: ok. 5 passed; 0 failed; 0 ignored',
      stderr: '',
      timedOut: false,
    }),
    { status: 'escaped', testsPassed: 5, testsFailed: 0, zeroTestsRan: false },
  );

  assert.deepEqual(
    classifyMutationOutcome({
      exitCode: 0,
      stdout: 'test result: ok. 0 passed; 0 failed; 0 ignored',
      stderr: '',
      timedOut: false,
    }),
    { status: 'escaped', testsPassed: 0, testsFailed: 0, zeroTestsRan: true },
  );

  assert.deepEqual(
    classifyMutationOutcome({
      exitCode: 101,
      stdout: '',
      stderr: 'error[E0308]: mismatched types\nerror: could not compile `axon-core`',
      timedOut: false,
    }),
    { status: 'build_failed', testsPassed: 0, testsFailed: 0, zeroTestsRan: false },
  );

  assert.deepEqual(
    classifyMutationOutcome({
      exitCode: 124,
      stdout: '',
      stderr: 'ETIMEDOUT',
      timedOut: true,
    }),
    { status: 'timeout', testsPassed: 0, testsFailed: 0, zeroTestsRan: false },
  );
});

test('runMutationSuite runs isolated copies, never modifies repo, cleans temp dirs, and emits sanitized escape tickets', () => {
  const repo = mkdtempSync(join(tmpdir(), 'axon-mut-repo-'));
  const workDir = mkdtempSync(join(tmpdir(), 'axon-mut-work-'));
  const outDir = mkdtempSync(join(tmpdir(), 'axon-mut-out-'));
  try {
    const relFile = 'crates/axon-core/src/sample.rs';
    mkdirSync(join(repo, 'crates/axon-core/src'), { recursive: true });
    writeFileSync(join(repo, relFile), SAMPLE_RUST, 'utf8');
    const origSha = createHash('sha256').update(SAMPLE_RUST).digest('hex');

    const mutants = discoverMutationsForSource(
      relFile,
      'axon-core',
      SAMPLE_RUST,
      'cargo test --locked --offline -p axon-core --lib',
      ['crates/axon-core/tests/sample.rs'],
    ).slice(0, 4);
    assert.equal(mutants.length, 4);

    const plan = {
      schemaVersion: 1,
      crates: ['axon-core'],
      verifyScope: 'crate',
      mutants,
    };

    const seenCwds = [];
    let idx = 0;
    const mockRunner = ({ cwd }) => {
      seenCwds.push(cwd);
      assert.notEqual(cwd, repo);
      const mutatedFile = readFileSync(join(cwd, relFile), 'utf8');
      assert.notEqual(mutatedFile, SAMPLE_RUST);
      const step = idx++;
      if (step === 0) {
        return { exitCode: 101, stdout: 'test result: FAILED. 2 passed; 1 failed', stderr: '', timedOut: false };
      }
      if (step === 1) {
        return { exitCode: 0, stdout: 'test result: ok. 4 passed; 0 failed', stderr: '', timedOut: false };
      }
      if (step === 2) {
        return { exitCode: 101, stdout: '', stderr: 'error[E0308]: mismatched types\nerror: could not compile', timedOut: false };
      }
      return { exitCode: 124, stdout: '', stderr: 'timed out at D:\\secret\\user\\key.txt Bearer abcdefghijklmnopqrst', timedOut: true };
    };

    const report = runMutationSuite(plan, {
      repoPath: repo,
      workDir,
      outDir,
      runner: mockRunner,
    });

    assert.deepEqual(report.counts, {
      total: 4,
      killed: 1,
      escaped: 1,
      build_failed: 1,
      timeout: 1,
    });
    assert.equal(report.evaluated, 2);
    assert.equal(report.escapeRate, 0.5);
    assert.equal(report.killRate, 0.5);
    assert.equal(report.escapeTicketCount, 1);

    // Original repo file must be untouched.
    const afterSha = createHash('sha256').update(readFileSync(join(repo, relFile), 'utf8')).digest('hex');
    assert.equal(afterSha, origSha);

    // All isolated temp copies must be cleaned up.
    assert.equal(readdirSync(workDir).length, 0);
    for (const cwd of seenCwds) {
      assert.equal(existsSync(cwd), false);
    }

    // Timeout output excerpt must be sanitized.
    assert.ok(!report.results[3].outputExcerpt.includes('D:\\secret'));
    assert.ok(!report.results[3].outputExcerpt.includes('abcdefghijklmnopqrst'));

    // Escape ticket written to disk.
    const ticket = report.escapeTickets[0];
    assert.equal(ticket.kind, 'regression_test_request');
    assert.ok(existsSync(join(outDir, 'mutation-report.json')));
    assert.ok(existsSync(join(outDir, 'escape-tickets', `${ticket.ticketId}.json`)));
  } finally {
    rmSync(repo, { recursive: true, force: true });
    rmSync(workDir, { recursive: true, force: true });
    rmSync(outDir, { recursive: true, force: true });
  }
});

test('sanitizeTicketText and generateEscapeTicket strip absolute host paths and secrets', () => {
  const fakePath = ['D:', 'example-work', 'axon-rs', '.local', 'key'].join('\\');
  const fakeSk = ['sk', '1234567890abcdef'].join('-');
  const fakeMdcg = ['mdcg1', 'hidden'].join('.');
  const dirty = `Path ${fakePath} and /home/alice/secret with ${fakeSk} and ${fakeMdcg}`;
  const clean = sanitizeTicketText(dirty);
  assert.ok(!clean.includes('D:\\example-work'));
  assert.ok(!clean.includes('/home/alice/secret'));
  assert.ok(!clean.includes(fakeSk));
  assert.ok(!clean.includes(fakeMdcg));

  const ticket = generateEscapeTicket(
    {
      mutantId: 'mut-axon-core-boundary_flip-0123456789',
      crate: 'axon-core',
      file: 'crates/axon-core/src/budget.rs',
      line: 205,
      operator: 'boundary_flip',
      before: ' < ',
      after: ' <= ',
      description: 'Flip boundary comparison < -> <=',
      verifyCmd: 'cargo test --locked --offline -p axon-core --lib',
      protectedTests: ['crates/axon-core/tests/kernel_tests.rs'],
    },
    { zeroTestsRan: false },
  );
  assert.equal(ticket.schemaVersion, 1);
  assert.equal(ticket.ticketId, 'esc-mut-axon-core-boundary_flip-0123456789');
  assert.deepEqual(ticket.mutantDiff, { before: ' < ', after: ' <= ' });
  assert.deepEqual(ticket.suggestedTestFiles, ['crates/axon-core/tests/kernel_tests.rs']);
  assert.ok(ticket.forbiddenFiles.includes('scripts/self-repair/trial.mjs'));
});

test('parseCliArgs handles --plan-only, --dry-run, --run, and rejects invalid --verify-scope', () => {
  assert.equal(parseCliArgs(['--plan-only', '--json']).mode, 'plan');
  assert.equal(parseCliArgs(['--dry-run']).mode, 'plan');
  assert.equal(parseCliArgs(['--run', '--max-mutants', '8']).mode, 'run');
  assert.throws(() => parseCliArgs(['--verify-scope', 'bogus']), /Invalid --verify-scope/);
});
