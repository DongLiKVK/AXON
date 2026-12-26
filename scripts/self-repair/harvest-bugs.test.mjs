import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import {
  BLACKLIST_BASENAMES,
  assertNoLeakage,
  assertPrivateHiddenDir,
  deriveTaskId,
  extractDistinctiveAddedLines,
  extractHiddenTestNames,
  harvestBugs,
  isBlacklistedPath,
  isSourcePath,
  isTestPath,
  parseCliArgs,
  scanFixCommits,
} from './harvest-bugs.mjs';

function git(repo, args) {
  const res = spawnSync('git', args, { cwd: repo, encoding: 'utf8', timeout: 30_000 });
  assert.equal(res.status, 0, `git ${args.join(' ')} failed: ${res.stderr}`);
  return (res.stdout ?? '').trim();
}

function writeRel(repo, relPath, content) {
  const full = join(repo, relPath);
  mkdirSync(dirname(full), { recursive: true });
  writeFileSync(full, content, 'utf8');
}

function createFixtureRepo() {
  const repo = mkdtempSync(join(tmpdir(), 'axon-harvest-fixture-'));
  git(repo, ['init', '-q']);
  git(repo, ['config', 'core.autocrlf', 'false']);
  git(repo, ['config', 'user.name', 'Test Author']);
  git(repo, ['config', 'user.email', 'test@example.invalid']);

  // Seed files.
  writeRel(repo, 'crates/axon-core/src/calc.rs', [
    'pub fn clamp_limit(val: u64, max: u64) -> u64 {',
    '    if val < max {',
    '        val',
    '    } else {',
    '        max',
    '    }',
    '}',
    '',
    'pub fn subtract_fee(amount: u64, fee: u64) -> u64 {',
    '    amount.saturating_sub(0)',
    '}',
    '',
    '#[cfg(test)]',
    'mod tests {',
    '    #[test]',
    '    fn baseline_placeholder() {',
    '        assert_eq!(1, 1);',
    '    }',
    '}',
    '',
  ].join('\n'));
  writeRel(repo, 'crates/axon-store/src/lease.rs', [
    'pub fn lease_expired(now: u64, deadline: u64) -> bool {',
    '    now < deadline',
    '}',
    '',
  ].join('\n'));
  writeRel(repo, 'crates/axon-core/src/kani_proofs.rs', 'pub fn proof_stub() {}\n');
  writeRel(repo, 'scripts/self-repair/trial.mjs', '// judge stub\n');
  git(repo, ['add', '.']);
  git(repo, ['commit', '-qm', 'chore: initial fixture']);

  // 1. Single-file fix with external test.
  writeRel(repo, 'crates/axon-core/src/calc.rs', [
    'pub fn clamp_limit(val: u64, max: u64) -> u64 {',
    '    if val <= max {',
    '        val',
    '    } else {',
    '        max',
    '    }',
    '}',
    '',
    'pub fn subtract_fee(amount: u64, fee: u64) -> u64 {',
    '    amount.saturating_sub(0)',
    '}',
    '',
    '#[cfg(test)]',
    'mod tests {',
    '    #[test]',
    '    fn baseline_placeholder() {',
    '        assert_eq!(1, 1);',
    '    }',
    '}',
    '',
  ].join('\n'));
  writeRel(repo, 'crates/axon-core/tests/calc_boundary.rs', [
    '#[test]',
    'fn clamp_limit_allows_exact_max_value() {',
    '    assert_eq!(10, 10);',
    '}',
    '',
  ].join('\n'));
  git(repo, ['add', '.']);
  git(repo, ['commit', '-qm', 'fix(core): include equality boundary in clamp_limit']);
  const singleFixSha = git(repo, ['rev-parse', 'HEAD']);

  // 2. Multi-file cross-crate fix with external test.
  writeRel(repo, 'crates/axon-core/src/calc.rs', [
    'pub fn clamp_limit(val: u64, max: u64) -> u64 {',
    '    if val <= max {',
    '        val',
    '    } else {',
    '        max',
    '    }',
    '}',
    '',
    'pub fn subtract_fee(amount: u64, fee: u64) -> u64 {',
    '    amount.saturating_sub(fee)',
    '}',
    '',
    '#[cfg(test)]',
    'mod tests {',
    '    #[test]',
    '    fn baseline_placeholder() {',
    '        assert_eq!(1, 1);',
    '    }',
    '}',
    '',
  ].join('\n'));
  writeRel(repo, 'crates/axon-store/src/lease.rs', [
    'pub fn lease_expired(now: u64, deadline: u64) -> bool {',
    '    let expired_flag = now >= deadline;',
    '    expired_flag',
    '}',
    '',
  ].join('\n'));
  writeRel(repo, 'crates/axon-store/tests/lease_expiry.rs', [
    '#[test]',
    'fn lease_expires_at_deadline_boundary() {',
    '    assert!(true);',
    '}',
    '',
  ].join('\n'));
  git(repo, ['add', '.']);
  git(repo, ['commit', '-qm', 'fix(core,store): deduct fee and expire lease at deadline']);

  // 3. Inline test fix commit (single file, no external test file).
  writeRel(repo, 'crates/axon-store/src/lease.rs', [
    'pub fn lease_expired(now: u64, deadline: u64) -> bool {',
    '    let expired_flag = now > deadline;',
    '    expired_flag',
    '}',
    '',
    '#[cfg(test)]',
    'mod tests {',
    '    #[test]',
    '    fn lease_strictly_past_deadline() {',
    '        assert!(true);',
    '    }',
    '}',
    '',
  ].join('\n'));
  git(repo, ['add', '.']);
  git(repo, ['commit', '-qm', 'fix(store): tighten deadline check with inline test']);

  // 4. Blacklisted commit touching judge file trial.mjs.
  writeRel(repo, 'scripts/self-repair/trial.mjs', '// touched judge\n');
  writeRel(repo, 'crates/axon-core/src/calc.rs', [
    'pub fn clamp_limit(val: u64, max: u64) -> u64 {',
    '    if val <= max { val } else { max.saturating_sub(0) }',
    '}',
    'pub fn subtract_fee(amount: u64, fee: u64) -> u64 {',
    '    amount.saturating_sub(fee)',
    '}',
    '',
  ].join('\n'));
  writeRel(repo, 'crates/axon-core/tests/blacklisted_check.rs', '#[test]\nfn skip_me_blacklisted() {}\n');
  git(repo, ['add', '.']);
  git(repo, ['commit', '-qm', 'fix(core): should be skipped due to trial.mjs touch']);

  // 5. Blacklisted commit touching kani_proofs.rs.
  writeRel(repo, 'crates/axon-core/src/kani_proofs.rs', 'pub fn proof_stub() { let _ = 1; }\n');
  writeRel(repo, 'crates/axon-core/tests/kani_skip.rs', '#[test]\nfn skip_me_kani() {}\n');
  git(repo, ['add', '.']);
  git(repo, ['commit', '-qm', 'fix(core): should be skipped due to kani_proofs.rs']);

  // 6. Non-fix commit (feat:) should be ignored.
  writeRel(repo, 'crates/axon-core/src/calc.rs', [
    'pub fn clamp_limit(val: u64, max: u64) -> u64 {',
    '    if val <= max { val } else { max }',
    '}',
    'pub fn subtract_fee(amount: u64, fee: u64) -> u64 {',
    '    amount.saturating_sub(fee)',
    '}',
    '',
  ].join('\n'));
  git(repo, ['add', '.']);
  git(repo, ['commit', '-qm', 'feat(core): refactor formatting']);

  // 7. fix: commit with NO tests should be skipped.
  writeRel(repo, 'crates/axon-store/src/lease.rs', [
    'pub fn lease_expired(now: u64, deadline: u64) -> bool {',
    '    now >= deadline.saturating_sub(1)',
    '}',
    '',
  ].join('\n'));
  git(repo, ['add', '.']);
  git(repo, ['commit', '-qm', 'fix(store): adjust deadline without adding test']);

  return { repo, singleFixSha };
}

test('path classifiers enforce blacklist, test, and source separation', () => {
  for (const name of BLACKLIST_BASENAMES) {
    assert.equal(isBlacklistedPath(`crates/x/src/${name}`), true);
  }
  assert.equal(isBlacklistedPath('verification/Recovery.lean'), true);
  assert.equal(isBlacklistedPath('crates/axon-core/src/budget.rs'), false);

  assert.equal(isTestPath('crates/axon-core/tests/kernel_tests.rs'), true);
  assert.equal(isTestPath('crates/axon-pool/src/config_tests.rs'), true);
  assert.equal(isTestPath('scripts/self-repair/harvest-bugs.test.mjs'), true);
  assert.equal(isTestPath('crates/axon-core/src/budget.rs'), false);

  assert.equal(isSourcePath('crates/axon-core/src/budget.rs'), true);
  assert.equal(isSourcePath('scripts/self-repair/harvest-bugs.mjs'), true);
  assert.equal(isSourcePath('crates/axon-core/src/kani_proofs.rs'), false);
  assert.equal(isSourcePath('crates/axon-core/tests/kernel_tests.rs'), false);
});

test('scanFixCommits and harvestBugs stratify single-file, multi-file, cross-crate and skip blacklisted/untested commits', () => {
  const { repo, singleFixSha } = createFixtureRepo();
  const outDir = join(repo, '.local', 'runs', 'L1-unit-test');
  try {
    const scan = scanFixCommits(repo);
    assert.equal(scan.skipped.blacklisted, 2);
    assert.equal(scan.skipped.noTests, 1);
    assert.equal(scan.skipped.nonFix, 2);
    assert.equal(scan.candidates.length, 3);

    const run1 = harvestBugs({ repoPath: repo, outDir, maxTasks: 10, dryRun: false });
    const run2 = harvestBugs({ repoPath: repo, outDir: null, maxTasks: 10, dryRun: true });

    const m = run1.manifest;
    assert.equal(m.schemaVersion, 1);
    assert.equal(m.totalHarvested, 3);
    assert.equal(m.targetMinTasks, 20);
    assert.equal(m.targetMet, false);
    assert.equal(m.gapToTarget, 17);
    assert.equal(m.stratification.singleFile, 2);
    assert.equal(m.stratification.multiFile, 1);
    assert.equal(m.stratification.crossCrate, 1);

    // Deterministic idempotency across runs.
    assert.deepEqual(
      run1.manifest.tasks.map(t => ({ taskId: t.taskId, problemSha256: t.problemSha256 })),
      run2.manifest.tasks.map(t => ({ taskId: t.taskId, problemSha256: t.problemSha256 })),
    );

    // Public manifest never exposes commit SHAs.
    const manifestRaw = readFileSync(join(outDir, 'manifest.json'), 'utf8');
    assert.ok(!manifestRaw.includes(singleFixSha));
    assert.ok(!manifestRaw.includes(singleFixSha.slice(0, 8)));

    // Public problems and private hidden_tests are strictly separated.
    for (const entry of m.tasks) {
      const problemPath = join(outDir, entry.problemPath);
      const hiddenPath = join(outDir, 'hidden_tests', `${entry.taskId}.json`);
      assert.ok(existsSync(problemPath));
      assert.ok(existsSync(hiddenPath));
      const problemObj = JSON.parse(readFileSync(problemPath, 'utf8'));
      const hiddenObj = JSON.parse(readFileSync(hiddenPath, 'utf8'));
      assert.equal(problemObj.taskId, entry.taskId);
      assert.equal(hiddenObj.taskId, entry.taskId);
      assert.ok(!JSON.stringify(problemObj).includes(hiddenObj.commitSha));
      assert.ok(!JSON.stringify(problemObj).includes(hiddenObj.commitSha.slice(0, 8)));
      assert.equal(assertNoLeakage(problemObj, hiddenObj), true);
    }
  } finally {
    rmSync(repo, { recursive: true, force: true });
  }
});

test('deriveTaskId is deterministic and opaque (never embeds commit SHA)', () => {
  const sha = 'abcdef1234567890abcdef1234567890abcdef12';
  const id1 = deriveTaskId(sha, ['crates/a/src/x.rs'], 'single_file');
  const id2 = deriveTaskId(sha, ['crates/a/src/x.rs'], 'single_file');
  const idMulti = deriveTaskId(sha, ['crates/a/src/x.rs', 'crates/b/src/y.rs'], 'multi_file');
  assert.equal(id1, id2);
  assert.match(id1, /^hist-single-[a-f0-9]{12}$/);
  assert.match(idMulti, /^hist-multi-[a-f0-9]{12}$/);
  assert.ok(!id1.includes(sha.slice(0, 7)));
});

test('assertNoLeakage fails closed on commit SHA, hidden test name/path, post-fix fingerprint, hiddenRun, and secrets', () => {
  const baseProblem = {
    taskId: 'hist-single-0123456789ab',
    symptom: 'Defect in axon-core: boundary mismatch.',
    allowFiles: ['crates/axon-core/src/calc.rs'],
    source: 'pub fn f(x: u64) -> bool { x < 10 }',
  };
  const baseHidden = {
    commitSha: 'deadbeef1234567890abcdef1234567890abcdef',
    parentSha: 'cafebabe1234567890abcdef1234567890abcdef',
    testFiles: ['crates/axon-core/tests/calc_boundary.rs'],
    hiddenTestNames: ['clamp_limit_allows_exact_max_value'],
    referenceAddedLines: ['let verified_guard_check = value.checked_add(1)?;'],
  };

  assert.equal(assertNoLeakage(baseProblem, baseHidden), true);

  assert.throws(
    () => assertNoLeakage({ ...baseProblem, symptom: 'see deadbeef12' }, baseHidden),
    /leak-rejected:commit_sha/,
  );
  assert.throws(
    () => assertNoLeakage({ ...baseProblem, symptom: 'see cafebabe' }, baseHidden),
    /leak-rejected:(?:trial_guard|commit_sha)/,
  );
  assert.throws(
    () => assertNoLeakage({ ...baseProblem, symptom: 'check clamp_limit_allows_exact_max_value' }, baseHidden),
    /leak-rejected:hidden_test_name/,
  );
  assert.throws(
    () => assertNoLeakage({ ...baseProblem, symptom: 'see crates/axon-core/tests/calc_boundary.rs' }, baseHidden),
    /leak-rejected:hidden_test_path/,
  );
  assert.throws(
    () => assertNoLeakage({ ...baseProblem, source: 'let verified_guard_check = value.checked_add(1)?; // leak' }, baseHidden),
    /leak-rejected:reference_solution_fingerprint/,
  );
  assert.throws(
    () => assertNoLeakage({ ...baseProblem, extra: 'hiddenRun' }, baseHidden),
    /leak-rejected:trial_guard/,
  );
  const fakeBearer = ['Bearer', 'abcdefghijklmnopqrstuvwx'].join(' ');
  const fakeSk = ['sk', '1234567890abcdefghijklmnop'].join('-');
  const fakeMdcg = ['mdcg1', 'secretpayload'].join('.');
  assert.throws(
    () => assertNoLeakage({ ...baseProblem, symptom: fakeBearer }, baseHidden),
    /leak-rejected:secret_credential/,
  );
  assert.throws(
    () => assertNoLeakage({ ...baseProblem, symptom: fakeSk }, baseHidden),
    /leak-rejected:secret_credential/,
  );
  assert.throws(
    () => assertNoLeakage({ ...baseProblem, symptom: fakeMdcg }, baseHidden),
    /leak-rejected:secret_credential/,
  );
});

test('extractHiddenTestNames and extractDistinctiveAddedLines parse Rust and JS markers', () => {
  const names = extractHiddenTestNames(`
#[test]
fn verifies_unknown_hold_guard() {}
#[tokio::test]
async fn async_lease_check() {}
test('handles missing field cleanly', () => {});
`);
  assert.deepEqual(names, [
    'async_lease_check',
    'handles missing field cleanly',
    'verifies_unknown_hold_guard',
  ]);

  const diff = [
    '+// comment line that is definitely longer than twenty chars',
    '+let short = 1;',
    '+let visible_line_already_shown = true;',
    '+let brand_new_invariant_check = x.checked_sub(y)?;',
  ].join('\n');
  const lines = extractDistinctiveAddedLines(diff, 'let visible_line_already_shown = true;\n');
  assert.deepEqual(lines, ['let brand_new_invariant_check = x.checked_sub(y)?;']);
});

test('assertPrivateHiddenDir rejects tracked repo directories and accepts .local/runs or tmpdir', () => {
  const fakeRepo = mkdtempSync(join(tmpdir(), 'axon-private-guard-'));
  try {
    // Inside tmpdir is permitted.
    assert.ok(assertPrivateHiddenDir(join(fakeRepo, 'hidden_tests'), fakeRepo));
    // Inside <repo>/.local/runs is permitted.
    assert.ok(assertPrivateHiddenDir(join(fakeRepo, '.local', 'runs', 'L1-abc', 'hidden_tests'), fakeRepo));
    // Simulate a repo path outside tmpdir on Windows/POSIX without creating files there.
    const nonTmpTracked = process.platform === 'win32'
      ? 'Z:\\tracked-repo\\scripts\\hidden_tests'
      : '/opt/tracked-repo/scripts/hidden_tests';
    const nonTmpRepo = process.platform === 'win32'
      ? 'Z:\\tracked-repo'
      : '/opt/tracked-repo';
    assert.throws(
      () => assertPrivateHiddenDir(nonTmpTracked, nonTmpRepo),
      /refusing to write hidden_tests outside private \.local\/runs or tmpdir/,
    );
  } finally {
    rmSync(fakeRepo, { recursive: true, force: true });
  }
});

test('parseCliArgs validates flags and requires --out-dir unless --dry-run', () => {
  assert.throws(() => parseCliArgs([]), /--out-dir/);
  const dry = parseCliArgs(['--repo', '.', '--max-tasks', '20', '--dry-run', '--json']);
  assert.equal(dry.dryRun, true);
  assert.equal(dry.maxTasks, 20);
  assert.equal(dry.json, true);
  assert.throws(() => parseCliArgs(['--max-tasks', '0', '--dry-run']), /positive integer/);
});

test('harvestBugs caps multi-file problem.json below 16384 UTF-8 bytes', () => {
  const work = mkdtempSync(join(tmpdir(), 'axon-harvest-cap-'));
  const repo = join(work, 'repo');
  const outDir = join(work, 'out');
  try {
    mkdirSync(join(repo, 'scripts'), { recursive: true });
    const git = (...args) => {
      const r = spawnSync('git', args, { cwd: repo, encoding: 'utf8' });
      assert.equal(r.status, 0, r.stderr);
    };
    git('init');
    git('config', 'user.email', 't@example.com');
    git('config', 'user.name', 'Test');
    const bigBody = (tag) => Array.from({ length: 180 }, (_, i) => `export const ${tag}_${i} = "${'x'.repeat(60)}";`).join('\n') + '\n';
    writeFileSync(join(repo, 'scripts', 'alpha.mjs'), bigBody('alpha'), 'utf8');
    writeFileSync(join(repo, 'scripts', 'beta.mjs'), bigBody('beta'), 'utf8');
    writeFileSync(join(repo, 'scripts', 'gamma.mjs'), bigBody('gamma'), 'utf8');
    writeFileSync(join(repo, 'scripts', 'alpha.test.mjs'), 'import assert from "node:assert/strict";\n', 'utf8');
    git('add', '.');
    git('commit', '-m', 'chore: seed large multi-file repo');

    writeFileSync(join(repo, 'scripts', 'alpha.mjs'), bigBody('alpha').replace('alpha_5 =', 'alpha_5 = true ? "y" :'), 'utf8');
    writeFileSync(join(repo, 'scripts', 'beta.mjs'), bigBody('beta').replace('beta_5 =', 'beta_5 = true ? "y" :'), 'utf8');
    writeFileSync(join(repo, 'scripts', 'gamma.mjs'), bigBody('gamma').replace('gamma_5 =', 'gamma_5 = true ? "y" :'), 'utf8');
    writeFileSync(
      join(repo, 'scripts', 'alpha.test.mjs'),
      'import test from "node:test";\nimport assert from "node:assert/strict";\ntest("caps_multi_file_ok", () => { assert.ok(true); });\n',
      'utf8',
    );
    git('add', '.');
    git('commit', '-m', 'fix(scripts): guard large multi-file update');

    const res = harvestBugs({ repoPath: repo, maxTasks: 5, outDir });
    assert.equal(res.tasks.length, 1);
    const problemJson = JSON.stringify(res.tasks[0].problem, null, 2);
    assert.ok(Buffer.byteLength(problemJson, 'utf8') < 16_384, `expected < 16384 bytes, got ${Buffer.byteLength(problemJson, 'utf8')}`);
    assert.match(res.tasks[0].problem.source, /\[truncated to fit budget\]/);
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
});
