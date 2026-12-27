import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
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
  loadCrateVerifyMap,
  loadTicketsFromPath,
  parseCliArgs,
  planMutationsFromTickets,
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
    assert.equal(report.libKillRate, 0.5);
    assert.equal(report.allKillRate, null);
    assert.deepEqual(report.equivalentMutants, []);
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

test('parseCliArgs handles --plan-only, --dry-run, --run, --tickets, --equivalent-mutants, and rejects invalid --verify-scope', () => {
  assert.equal(parseCliArgs(['--plan-only', '--json']).mode, 'plan');
  assert.equal(parseCliArgs(['--dry-run']).mode, 'plan');
  assert.equal(parseCliArgs(['--run', '--max-mutants', '8']).mode, 'run');
  const allOpts = parseCliArgs(['--run', '--verify-scope', 'all', '--tickets', 't.json', '--equivalent-mutants', 'eq.json']);
  assert.equal(allOpts.verifyScope, 'all');
  assert.equal(allOpts.timeoutMs, 600_000);
  assert.equal(allOpts.ticketsPath, 't.json');
  assert.equal(allOpts.equivalentMutantsPath, 'eq.json');
  assert.equal(allOpts.maxMutants, null);
  assert.equal(parseCliArgs(['--run', '--verify-scope', 'all', '--timeout-ms', '5000']).timeoutMs, 5000);
  assert.throws(() => parseCliArgs(['--verify-scope', 'bogus']), /Invalid --verify-scope/);
});

test('loadCrateVerifyMap distinguishes crate (--lib) and all verify scopes', () => {
  const dir = mkdtempSync(join(tmpdir(), 'axon-mut-manifest-'));
  try {
    const manifestPath = join(dir, 'manifest.json');
    writeFileSync(manifestPath, JSON.stringify({
      crates: [{
        crate: 'axon-core',
        fast_verify_cmd: 'cargo test --locked --offline -p axon-core --lib',
        protected_tests: ['crates/axon-core/tests/kernel_tests.rs'],
      }],
      modules: [{
        path: 'crates/axon-core/src/sample.rs',
        crate: 'axon-core',
        fast_verify_cmd: 'cargo test --locked --offline -p axon-core --lib sample',
      }],
    }), 'utf8');

    const crateScope = loadCrateVerifyMap(manifestPath, { crates: ['axon-core'], verifyScope: 'crate' });
    assert.equal(crateScope.crateMap['axon-core'].fastVerifyCmd, 'cargo test --locked --offline -p axon-core --lib');
    assert.equal(crateScope.moduleMap['crates/axon-core/src/sample.rs'].fastVerifyCmd, 'cargo test --locked --offline -p axon-core --lib');

    const allScope = loadCrateVerifyMap(manifestPath, { crates: ['axon-core'], verifyScope: 'all' });
    assert.equal(allScope.crateMap['axon-core'].fastVerifyCmd, 'cargo test --locked --offline -p axon-core');
    assert.equal(allScope.moduleMap['crates/axon-core/src/sample.rs'].fastVerifyCmd, 'cargo test --locked --offline -p axon-core');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('runMutationSuite reports allKillRate for verifyScope all, leaves libKillRate null, and annotates equivalentMutants', () => {
  const repo = mkdtempSync(join(tmpdir(), 'axon-mut-all-repo-'));
  const workDir = mkdtempSync(join(tmpdir(), 'axon-mut-all-work-'));
  try {
    const relFile = 'crates/axon-core/src/sample.rs';
    mkdirSync(join(repo, 'crates/axon-core/src'), { recursive: true });
    writeFileSync(join(repo, relFile), SAMPLE_RUST, 'utf8');
    const mutants = discoverMutationsForSource(
      relFile,
      'axon-core',
      SAMPLE_RUST,
      'cargo test --locked --offline -p axon-core',
    ).slice(0, 2);

    const eq = [{
      mutantId: mutants[1].mutantId,
      file: relFile,
      line: mutants[1].line,
      operator: mutants[1].operator,
      reason: 'proven equivalent in unit fixture',
    }];

    const report = runMutationSuite(
      { schemaVersion: 1, crates: ['axon-core'], verifyScope: 'all', mutants },
      {
        repoPath: repo,
        workDir,
        equivalentMutants: eq,
        runner: ({ mutant }) => (
          mutant.mutantId === mutants[0].mutantId
            ? { exitCode: 101, stdout: 'test result: FAILED. 1 passed; 1 failed', stderr: '', timedOut: false }
            : { exitCode: 0, stdout: 'test result: ok. 2 passed; 0 failed', stderr: '', timedOut: false }
        ),
      },
    );

    assert.equal(report.libKillRate, null);
    assert.equal(report.allKillRate, 0.5);
    assert.equal(report.equivalentMutants.length, 1);
    assert.equal(report.results[1].equivalent, true);
    assert.equal(report.results[1].equivalentReason, 'proven equivalent in unit fixture');
    assert.equal(readdirSync(workDir).length, 0);
  } finally {
    rmSync(repo, { recursive: true, force: true });
    rmSync(workDir, { recursive: true, force: true });
  }
});

test('loadTicketsFromPath and planMutationsFromTickets handle report, single ticket, array, line drift, and rebind verifyCmd', () => {
  const repo = mkdtempSync(join(tmpdir(), 'axon-mut-tkt-repo-'));
  const dir = mkdtempSync(join(tmpdir(), 'axon-mut-tkt-dir-'));
  try {
    const relFile = 'crates/axon-core/src/sample.rs';
    mkdirSync(join(repo, 'crates/axon-core/src'), { recursive: true });
    writeFileSync(join(repo, relFile), SAMPLE_RUST, 'utf8');

    const manifestPath = join(dir, 'manifest.json');
    writeFileSync(manifestPath, JSON.stringify({
      crates: [{
        crate: 'axon-core',
        fast_verify_cmd: 'cargo test --locked --offline -p axon-core --lib',
        protected_tests: [],
      }],
      modules: [{
        path: relFile,
        crate: 'axon-core',
        fast_verify_cmd: 'cargo test --locked --offline -p axon-core --lib',
      }],
    }), 'utf8');

    const sampleMut = discoverMutationsForSource(
      relFile,
      'axon-core',
      SAMPLE_RUST,
      'cargo test --locked --offline -p axon-core --lib',
    ).find(m => m.operator === 'saturating_sub_zero');
    assert.ok(sampleMut);

    const driftedTicket = {
      schemaVersion: 1,
      ticketId: 'esc-drifted-sample',
      crate: 'axon-core',
      targetFile: relFile,
      line: sampleMut.line + 4,
      operator: sampleMut.operator,
      verifyCmd: 'cargo test --locked --offline -p axon-core --lib',
      mutantDiff: { before: sampleMut.before, after: sampleMut.after },
    };

    const reportPath = join(dir, 'mutation-report.json');
    writeFileSync(reportPath, JSON.stringify({ escapeTickets: [driftedTicket] }), 'utf8');
    assert.equal(loadTicketsFromPath(reportPath).length, 1);

    const singlePath = join(dir, 'single.json');
    writeFileSync(singlePath, JSON.stringify(driftedTicket), 'utf8');
    assert.equal(loadTicketsFromPath(singlePath).length, 1);

    const arrayPath = join(dir, 'array.json');
    writeFileSync(arrayPath, JSON.stringify([driftedTicket]), 'utf8');
    assert.equal(loadTicketsFromPath(arrayPath).length, 1);

    const plan = planMutationsFromTickets({
      repoPath: repo,
      manifestPath,
      ticketsPath: reportPath,
      crates: ['axon-core'],
      verifyScope: 'all',
    });
    assert.equal(plan.selectedCount, 1);
    assert.equal(plan.unmatchedTickets.length, 0);
    assert.equal(plan.mutants[0].mutantId, sampleMut.mutantId);
    assert.equal(plan.mutants[0].verifyCmd, 'cargo test --locked --offline -p axon-core');
  } finally {
    rmSync(repo, { recursive: true, force: true });
    rmSync(dir, { recursive: true, force: true });
  }
});

test('runMutationSuite overlays dirty and untracked git files into single reused isolated copy without touching repo', () => {
  const repo = mkdtempSync(join(tmpdir(), 'axon-mut-git-repo-'));
  const workDir = mkdtempSync(join(tmpdir(), 'axon-mut-git-work-'));
  try {
    const git = (args) => {
      const res = spawnSync('git', args, { cwd: repo, encoding: 'utf8' });
      assert.equal(res.status, 0, `git ${args.join(' ')} failed: ${res.stderr}`);
    };
    git(['init']);
    git(['config', 'user.email', 'test@example.invalid']);
    git(['config', 'user.name', 'Test User']);

    const relFile = 'crates/axon-core/src/sample.rs';
    const untrackedTest = 'crates/axon-core/tests/mutation_kill_s2.rs';
    mkdirSync(join(repo, 'crates/axon-core/src'), { recursive: true });
    mkdirSync(join(repo, 'crates/axon-core/tests'), { recursive: true });
    writeFileSync(join(repo, relFile), SAMPLE_RUST, 'utf8');
    git(['add', relFile]);
    git(['commit', '-m', 'init']);

    // Modify tracked file (append comment) and add untracked integration test file.
    const dirtySource = `${SAMPLE_RUST}\n// dirty marker\n`;
    writeFileSync(join(repo, relFile), dirtySource, 'utf8');
    writeFileSync(join(repo, untrackedTest), '// untracked s2 test\n', 'utf8');

    const mutants = discoverMutationsForSource(
      relFile,
      'axon-core',
      dirtySource,
      'cargo test --locked --offline -p axon-core',
    ).slice(0, 2);
    assert.equal(mutants.length, 2);

    const seenCwds = new Set();
    let seenRestoredBetweenMutants = false;
    const report = runMutationSuite(
      { schemaVersion: 1, crates: ['axon-core'], verifyScope: 'all', mutants },
      {
        repoPath: repo,
        workDir,
        runner: ({ cwd, mutant }) => {
          seenCwds.add(cwd);
          assert.equal(existsSync(join(cwd, untrackedTest)), true);
          const content = readFileSync(join(cwd, relFile), 'utf8');
          assert.ok(content.includes('// dirty marker'));
          assert.ok(content.includes(mutant.mutatedAnchor));
          if (mutant.mutantId === mutants[1].mutantId) {
            seenRestoredBetweenMutants = !content.includes(mutants[0].mutatedAnchor);
          }
          return { exitCode: 101, stdout: 'test result: FAILED. 1 passed; 1 failed', stderr: '', timedOut: false };
        },
      },
    );

    assert.equal(seenCwds.size, 1, 'should reuse one isolated copy across mutants');
    assert.equal(seenRestoredBetweenMutants, true, 'previous mutant must be reverted before next run');
    assert.equal(report.counts.killed, 2);
    assert.equal(readFileSync(join(repo, relFile), 'utf8'), dirtySource);
    assert.equal(existsSync(join(repo, untrackedTest)), true);
    assert.equal(readdirSync(workDir).length, 0);
  } finally {
    rmSync(repo, { recursive: true, force: true });
    rmSync(workDir, { recursive: true, force: true });
  }
});
