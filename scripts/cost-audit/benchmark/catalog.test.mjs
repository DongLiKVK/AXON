import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { appendFileSync, mkdtempSync, rmSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';

import { computeCanonicalSha256 } from '../audit.mjs';
import {
  applyReferenceFix,
  buildFrozenManifest,
  cleanupTaskWorkdir,
  getBenchmarkTask,
  listBenchmarkTasks,
  prepareTaskWorkdir,
  verifyTaskWorkdir,
} from './catalog.mjs';

function countBy(items, key) {
  const counts = {};
  for (const item of items) {
    const val = item[key];
    counts[val] = (counts[val] ?? 0) + 1;
  }
  return counts;
}

test('benchmark catalog has exact 12-task symmetry and stable ordering', () => {
  const tasks = listBenchmarkTasks();
  assert.equal(tasks.length, 12);
  assert.deepEqual(
    tasks.map(t => t.taskId),
    ['t01', 't02', 't03', 't04', 'h01', 'h02', 'h03', 'h04', 'h05', 'h06', 'h07', 'h08'],
  );

  assert.deepEqual(countBy(tasks, 'split'), { tuning: 4, heldout: 8 });
  assert.deepEqual(countBy(tasks, 'language'), { rust: 4, typescript: 4, python: 4 });
  assert.deepEqual(countBy(tasks, 'difficulty'), { easy: 4, medium: 4, hard: 4 });

  const axonCount = tasks.filter(t => t.repoId === 'axon-rs').length;
  const externalCount = tasks.filter(t => t.repoId !== 'axon-rs').length;
  assert.equal(axonCount, 2);
  assert.equal(externalCount, 10);

  for (const task of tasks) {
    assert.deepEqual(getBenchmarkTask(task.taskId), task);
  }
  assert.throws(() => getBenchmarkTask('nonexistent-task'));
  assert.throws(() => listBenchmarkTasks({ suite: 'unknown-suite' }), /Unknown benchmark suite/);
});

test('long-horizon suite has 12 unique lh-* tasks with ownedFiles and contextFiles', () => {
  const tasks = listBenchmarkTasks({ suite: 'long-horizon' });
  assert.equal(tasks.length, 12);
  const ids = tasks.map(t => t.taskId);
  assert.equal(new Set(ids).size, 12);
  assert.deepEqual(
    ids,
    [
      'lh-t01', 'lh-t02', 'lh-t03', 'lh-t04',
      'lh-h01', 'lh-h02', 'lh-h03', 'lh-h04',
      'lh-h05', 'lh-h06', 'lh-h07', 'lh-h08',
    ],
  );
  assert.deepEqual(countBy(tasks, 'split'), { tuning: 4, heldout: 8 });
  assert.deepEqual(countBy(tasks, 'language'), { rust: 4, typescript: 4, python: 4 });
  for (const task of tasks) {
    assert.ok(Array.isArray(task.ownedFiles) && task.ownedFiles.length > 0, `${task.taskId}: ownedFiles`);
    assert.ok(Array.isArray(task.contextFiles) && task.contextFiles.length > 0, `${task.taskId}: contextFiles`);
    assert.deepEqual(getBenchmarkTask(task.taskId), task);
  }

  const manifest = buildFrozenManifest({ suite: 'long-horizon', baselineSha: 'a707a33' });
  assert.equal(manifest.protocolId, 'axon-real-billing-12pairs-long-horizon-v2');
  assert.equal(manifest.timeoutMs, 300_000);
  assert.equal(manifest.tasks.length, 12);
});

test('buildFrozenManifest freezes balanced alternating protocol with canonical digest', () => {
  const manifest = buildFrozenManifest({ baselineSha: 'a707a33' });
  assert.equal(manifest.controlStrategy, 'single_model:gpt-relay');
  assert.equal(manifest.treatmentStrategy, 'axon:v41-tier-escalate');
  assert.equal(manifest.baseline, 'a707a33');
  assert.deepEqual(manifest.alternatingCounts, { controlFirst: 6, treatmentFirst: 6 });
  assert.equal(manifest.tasks.length, 12);

  for (const task of manifest.tasks) {
    assert.match(task.inputDigest, /^sha256:[a-f0-9]{64}$/);
  }

  const { manifestDigest, ...manifestBody } = manifest;
  assert.equal(manifestDigest, computeCanonicalSha256(manifestBody));

  // Determinism check across repeated builds.
  const manifest2 = buildFrozenManifest({ baselineSha: 'a707a33' });
  assert.equal(manifest2.manifestDigest, manifestDigest);
});

test('end-to-end fixture verification for all 12 tasks and anti-dilution guard', () => {
  const axonRepoRoot = process.cwd();
  const worktreesBefore = execFileSync('git', ['worktree', 'list', '--porcelain'], {
    cwd: axonRepoRoot,
    encoding: 'utf8',
  });

  const tasks = listBenchmarkTasks();
  const antiDilutionCheckedLanguages = new Set();
  const tempRoot = mkdtempSync(path.join(os.tmpdir(), 'axon-bench-catalog-'));

  try {
    for (const task of tasks) {
      const targetDir = path.join(tempRoot, task.taskId);
      const info = prepareTaskWorkdir(task.taskId, targetDir, {
        axonRepoRoot,
        baselineSha: 'HEAD',
      });

      try {
        // (a) Buggy baseline must fail verification.
        const buggyVerdict = verifyTaskWorkdir(task.taskId, info.workdir, {
          publicTestHashes: info.publicTestHashes,
        });
        assert.equal(
          buggyVerdict.publicTestsUntouched,
          true,
          `${task.taskId}: baseline public tests should be untouched`,
        );
        assert.equal(
          buggyVerdict.qualified,
          false,
          `${task.taskId}: buggy baseline must fail`,
        );

        // (b) Reference fix must pass both public and hidden tests.
        applyReferenceFix(task.taskId, info.workdir);
        const fixedVerdict = verifyTaskWorkdir(task.taskId, info.workdir, {
          publicTestHashes: info.publicTestHashes,
        });
        assert.equal(
          fixedVerdict.publicTestsUntouched,
          true,
          `${task.taskId}: fixed public tests should be untouched`,
        );
        assert.equal(
          fixedVerdict.publicPassed,
          true,
          `${task.taskId}: reference fix must pass public tests`,
        );
        assert.equal(
          fixedVerdict.hiddenPassed,
          true,
          `${task.taskId}: reference fix must pass hidden tests`,
        );
        assert.equal(
          fixedVerdict.qualified,
          true,
          `${task.taskId}: reference fix must qualify`,
        );
        assert.equal(fixedVerdict.exitCode, 0);
        assert.equal(fixedVerdict.failureDigest, null);

        // (c) Anti-dilution check on at least one representative task per language.
        if (!antiDilutionCheckedLanguages.has(task.language)) {
          antiDilutionCheckedLanguages.add(task.language);
          assert.ok(
            info.publicTestFiles.length > 0,
            `${task.taskId}: expected at least one public test file`,
          );
          const publicTestPath = path.join(info.workdir, info.publicTestFiles[0]);
          appendFileSync(publicTestPath, '\n// tampered public test\n', 'utf8');

          const tamperedVerdict = verifyTaskWorkdir(task.taskId, info.workdir, {
            publicTestHashes: info.publicTestHashes,
          });
          assert.equal(
            tamperedVerdict.publicTestsUntouched,
            false,
            `${task.taskId}: tampering public test must set publicTestsUntouched=false`,
          );
          assert.equal(
            tamperedVerdict.qualified,
            false,
            `${task.taskId}: tampering public test must fail qualification`,
          );
        }
      } finally {
        cleanupTaskWorkdir(info, { axonRepoRoot });
      }
    }

    assert.deepEqual(
      [...antiDilutionCheckedLanguages].sort(),
      ['python', 'rust', 'typescript'],
    );
  } finally {
    rmSync(tempRoot, { recursive: true, force: true });
  }

  const worktreesAfter = execFileSync('git', ['worktree', 'list', '--porcelain'], {
    cwd: axonRepoRoot,
    encoding: 'utf8',
  });
  assert.equal(worktreesAfter, worktreesBefore, 'zero temp git worktrees should remain');
});
