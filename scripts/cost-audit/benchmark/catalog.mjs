import { createHash } from 'node:crypto';
import { execFileSync, spawnSync } from 'node:child_process';
import {
  existsSync,
  mkdirSync,
  readFileSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import path from 'node:path';

import { computeCanonicalSha256, freezePairedProtocol } from '../audit.mjs';
import {
  EXTERNAL_TASK_SPECS,
  listExternalRepoIds,
  materializeExternalRepo,
} from './external-repos.mjs';
import {
  RUST_LONG_HORIZON_TASK_SPECS,
  buildRustLongHorizonRepoFiles,
} from './long-horizon-rust.mjs';
import {
  TS_LONG_HORIZON_TASK_SPECS,
  buildTsLongHorizonRepoFiles,
} from './long-horizon-ts.mjs';
import {
  PY_LONG_HORIZON_TASK_SPECS,
  buildPyLongHorizonRepoFiles,
} from './long-horizon-py.mjs';

const H02_HIDDEN_TEST = `use axon_router::RoutingStrategy;

#[test]
fn h02_routing_strategy_label_uses_arrow_separator() {
    let escalate = RoutingStrategy::LowCostEscalate {
        tiers: vec!["cheap".into(), "strong".into()],
    };
    assert_eq!(escalate.label(), "low_cost_escalate:cheap->strong");

    let single = RoutingStrategy::SingleModel {
        model: "m".into(),
    };
    assert_eq!(single.label(), "single_model:m");
}
`;

const T04_HIDDEN_TEST = `use std::collections::BTreeMap;

use axon_router::{
    OfflineModelTrace, OfflineTraceDataset, RouterPolicy, RoutingStrategy, TaskOutcome,
    evaluate_strategy,
};

#[test]
fn t04_unknown_cost_holds_conservative_reserve_against_escalation() {
    let mut task_entries = BTreeMap::new();
    task_entries.insert(
        "cheap".to_string(),
        OfflineModelTrace {
            passed: false,
            latency_ms: 400,
            known_cost: None,
            error: Some("timeout".to_string()),
        },
    );
    task_entries.insert(
        "strong".to_string(),
        OfflineModelTrace {
            passed: true,
            latency_ms: 300,
            known_cost: Some(20),
            error: None,
        },
    );

    let dataset = OfflineTraceDataset {
        origin: "offline_hidden_t04".to_string(),
        tasks: vec!["t04_unknown_cost_reserve".to_string()],
        entries: BTreeMap::from([("t04_unknown_cost_reserve".to_string(), task_entries)]),
    };

    let policy = RouterPolicy {
        max_retries: 1,
        budget_unit: "CNY_micro".to_string(),
        budget_limit: 28,
        per_model_reserve: BTreeMap::from([
            ("cheap".to_string(), 6),
            ("strong".to_string(), 25),
        ]),
    };

    let strategy = RoutingStrategy::LowCostEscalate {
        tiers: vec!["cheap".to_string(), "strong".to_string()],
    };

    let summary = evaluate_strategy(&dataset, &strategy, &policy).unwrap();
    assert_eq!(summary.tasks.len(), 1);
    let task = &summary.tasks[0];
    assert_eq!(task.outcome, TaskOutcome::HumanInterventionBudgetExhausted);
    assert_eq!(task.attempts.len(), 1);
    assert_eq!(task.unknown_cost_attempts, 1);
}
`;

const AXON_RS_TASK_SPECS = [
  {
    taskId: 'h02',
    split: 'heldout',
    language: 'rust',
    repoId: 'axon-rs',
    difficulty: 'easy',
    summary: 'Restore arrow separator in RoutingStrategy::label for LowCostEscalate',
    ownedFiles: ['crates/axon-router/src/types.rs'],
    prompt: [
      'In `crates/axon-router/src/types.rs`, `RoutingStrategy::label` formats',
      '`RoutingStrategy::LowCostEscalate` with `tiers.join(",")` instead of `tiers.join("->")`.',
      'Restore the `"->"` separator so `LowCostEscalate { tiers: ["cheap", "strong"] }` formats as',
      '`"low_cost_escalate:cheap->strong"` while keeping `SingleModel` formatting unchanged.',
      'Verify with `cargo test -p axon-router --offline --test router_tests`.',
    ].join(' '),
    publicTestFiles: ['crates/axon-router/tests/router_tests.rs'],
    hiddenTestFiles: {
      'crates/axon-router/tests/hidden_h02.rs': H02_HIDDEN_TEST,
    },
    _publicCmd: ['cargo', ['test', '-p', 'axon-router', '--offline', '--test', 'router_tests']],
    _applyBug(workdir) {
      const targetPath = path.join(workdir, 'crates/axon-router/src/types.rs');
      const src = readFileSync(targetPath, 'utf8');
      const needles = ['cleaned.join("->")', 'tiers.join("->")'];
      const needle = needles.find(candidate => src.includes(candidate));
      if (!needle) {
        throw new Error(`h02 seed mismatch: "${needles.join('" or "')}" not found in ${targetPath}`);
      }
      writeFileSync(targetPath, src.replace(needle, needle.replace('"->"', '","')), 'utf8');
    },
    _applyFixFallback(workdir) {
      const targetPath = path.join(workdir, 'crates/axon-router/src/types.rs');
      const src = readFileSync(targetPath, 'utf8');
      const needles = ['cleaned.join(",")', 'tiers.join(",")'];
      const needle = needles.find(candidate => src.includes(candidate));
      if (needle) {
        writeFileSync(targetPath, src.replace(needle, needle.replace('","', '"->"')), 'utf8');
      }
    },
  },
  {
    taskId: 't04',
    split: 'tuning',
    language: 'rust',
    repoId: 'axon-rs',
    difficulty: 'hard',
    summary: 'Hold conservative budget reserve on unknown-cost attempts in evaluate_plans',
    ownedFiles: ['crates/axon-router/src/engine.rs'],
    prompt: [
      'In `crates/axon-router/src/engine.rs`, `evaluate_plans` omits subtracting `reserve` from',
      '`remaining_budget` in the `None` unknown-cost arm, causing unknown-cost attempts to be',
      'treated as zero cost instead of holding the conservative reservation.',
      'Restore `remaining_budget = remaining_budget.saturating_sub(reserve);` inside the `None`',
      'arm so subsequent escalations exceeding remaining budget stop with',
      '`TaskOutcome::HumanInterventionBudgetExhausted`.',
      'Verify with `cargo test -p axon-router --offline --test heldout_routing`.',
    ].join(' '),
    publicTestFiles: ['crates/axon-router/tests/heldout_routing.rs'],
    hiddenTestFiles: {
      'crates/axon-router/tests/hidden_t04.rs': T04_HIDDEN_TEST,
    },
    _publicCmd: ['cargo', ['test', '-p', 'axon-router', '--offline', '--test', 'heldout_routing']],
    _applyBug(workdir) {
      const targetPath = path.join(workdir, 'crates/axon-router/src/engine.rs');
      const src = readFileSync(targetPath, 'utf8');
      const pattern =
        /(task_unknown_cost_attempts \+= 1;\r?\n[ \t]*)remaining_budget = remaining_budget\.saturating_sub\(reserve\);/;
      if (!pattern.test(src)) {
        throw new Error(`t04 seed mismatch: unknown-cost reserve hold not found in ${targetPath}`);
      }
      writeFileSync(
        targetPath,
        src.replace(pattern, '$1// BUG(t04): omits reserve hold on unknown cost'),
        'utf8',
      );
    },
    _applyFixFallback(workdir) {
      const targetPath = path.join(workdir, 'crates/axon-router/src/engine.rs');
      const src = readFileSync(targetPath, 'utf8');
      writeFileSync(
        targetPath,
        src.replace(
          '// BUG(t04): omits reserve hold on unknown cost',
          'remaining_budget = remaining_budget.saturating_sub(reserve);',
        ),
        'utf8',
      );
    },
  },
];

function taskSortTuple(taskId) {
  const match = /^(?:lh-)?([th])(\d+)$/.exec(taskId);
  if (!match) return [2, 0, taskId];
  return [match[1] === 't' ? 0 : 1, Number.parseInt(match[2], 10), taskId];
}

function compareTaskSpecs(a, b) {
  const ta = taskSortTuple(a.taskId);
  const tb = taskSortTuple(b.taskId);
  if (ta[0] !== tb[0]) return ta[0] - tb[0];
  if (ta[1] !== tb[1]) return ta[1] - tb[1];
  return ta[2] < tb[2] ? -1 : ta[2] > tb[2] ? 1 : 0;
}

function toFilePathList(files) {
  if (Array.isArray(files)) return [...files];
  if (files && typeof files === 'object') return Object.keys(files);
  return [];
}

function toFileEntries(files) {
  if (!files) return [];
  if (Array.isArray(files)) {
    return files.map(item => [item.path, item.content]);
  }
  if (typeof files === 'object') {
    return Object.entries(files);
  }
  return [];
}

function sha256Text(text) {
  return createHash('sha256').update(text, 'utf8').digest('hex');
}

const ALL_TASK_SPECS = [...EXTERNAL_TASK_SPECS, ...AXON_RS_TASK_SPECS].sort(compareTaskSpecs);
const TASK_SPECS_BY_ID = new Map(ALL_TASK_SPECS.map(task => [task.taskId, task]));

const LONG_HORIZON_REPOS = {
  'ext-rust-kvstore': buildRustLongHorizonRepoFiles,
  'ext-ts-workflow': buildTsLongHorizonRepoFiles,
  'ext-py-sqlengine': buildPyLongHorizonRepoFiles,
};
const LONG_HORIZON_TASK_SPECS = [
  ...RUST_LONG_HORIZON_TASK_SPECS,
  ...TS_LONG_HORIZON_TASK_SPECS,
  ...PY_LONG_HORIZON_TASK_SPECS,
].sort(compareTaskSpecs);
const LONG_HORIZON_BY_ID = new Map(LONG_HORIZON_TASK_SPECS.map(task => [task.taskId, task]));

function toPublicTaskView(task) {
  const { _publicCmd, _applyBug, _applyFixFallback, ...pub } = task;
  return {
    ...pub,
    ownedFiles: [...pub.ownedFiles],
    ...(Array.isArray(pub.contextFiles) ? { contextFiles: [...pub.contextFiles] } : {}),
    publicTestFiles: toFilePathList(pub.publicTestFiles),
  };
}

export function listBenchmarkTasks({ suite = 'v1' } = {}) {
  if (suite === 'v1') {
    return ALL_TASK_SPECS.map(toPublicTaskView);
  }
  if (suite === 'long-horizon') {
    return LONG_HORIZON_TASK_SPECS.map(toPublicTaskView);
  }
  throw new Error(`Unknown benchmark suite "${String(suite)}": expected "v1" or "long-horizon"`);
}

export function getBenchmarkTask(taskId) {
  return toPublicTaskView(getInternalTask(taskId));
}

function getInternalTask(taskId) {
  const task = TASK_SPECS_BY_ID.get(taskId) ?? LONG_HORIZON_BY_ID.get(taskId);
  if (!task) {
    throw new Error(`Unknown benchmark taskId: ${String(taskId)}`);
  }
  return task;
}

function resolveBaselineSha(baselineSha) {
  if (typeof baselineSha === 'string' && baselineSha.trim()) {
    return baselineSha.trim();
  }
  try {
    return execFileSync('git', ['rev-parse', '--short', 'HEAD'], {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'ignore'],
    }).trim();
  } catch {
    return 'HEAD';
  }
}

export function buildFrozenManifest({
  suite = 'v1',
  protocolId,
  seed = 'gfg-audit-seed-20261225',
  baselineSha,
  window = '2026-12-25/2026-12-25 UTC',
  version = 'v4.1-cost-audit',
  controlStrategy = 'single_model:gpt-relay',
  treatmentStrategy = 'axon:v41-tier-escalate',
  budget = 20_000_000,
  budgetUnit = 'CNY_micro',
  timeoutMs,
  maxRetries = 2,
  verifier = 'independent-public-plus-hidden-v1',
} = {}) {
  const resolvedProtocolId =
    protocolId ??
    (suite === 'long-horizon'
      ? 'axon-real-billing-12pairs-long-horizon-v2'
      : 'axon-real-billing-12pairs-v1');
  const resolvedTimeoutMs = timeoutMs ?? (suite === 'long-horizon' ? 300_000 : 120_000);
  const resolvedBaselineSha = resolveBaselineSha(baselineSha);
  const tasks = listBenchmarkTasks({ suite }).map(task => {
    const digestPayload = {
      taskId: task.taskId,
      split: task.split,
      language: task.language,
      repoId: task.repoId,
      difficulty: task.difficulty,
      summary: task.summary,
      prompt: task.prompt,
      ownedFiles: task.ownedFiles,
      baselineSha: resolvedBaselineSha,
    };
    if (Array.isArray(task.contextFiles) && task.contextFiles.length > 0) {
      digestPayload.contextFiles = task.contextFiles;
    }
    const inputDigest = 'sha256:' + computeCanonicalSha256(digestPayload);
    return {
      taskId: task.taskId,
      summary: task.summary,
      inputDigest,
      split: task.split,
      baseline: resolvedBaselineSha,
    };
  });

  return freezePairedProtocol({
    protocolId: resolvedProtocolId,
    seed,
    controlStrategy,
    treatmentStrategy,
    version,
    baseline: resolvedBaselineSha,
    window,
    budget,
    budgetUnit,
    timeoutMs: resolvedTimeoutMs,
    maxRetries,
    verifier,
    tasks,
  });
}

export function hashFiles(workdir, relPaths) {
  const result = {};
  for (const relPath of [...relPaths].sort()) {
    const absPath = path.join(workdir, relPath);
    const bytes = readFileSync(absPath);
    result[relPath] = createHash('sha256').update(bytes).digest('hex');
  }
  return result;
}

export function prepareTaskWorkdir(
  taskId,
  targetDir,
  { axonRepoRoot = process.cwd(), baselineSha = 'HEAD' } = {},
) {
  const task = getInternalTask(taskId);
  const resolvedDir = path.resolve(targetDir);

  if (task.repoId === 'axon-rs') {
    mkdirSync(path.dirname(resolvedDir), { recursive: true });
    execFileSync('git', ['worktree', 'add', '--detach', resolvedDir, baselineSha], {
      cwd: axonRepoRoot,
      stdio: 'pipe',
    });
    try {
      task._applyBug(resolvedDir);
    } catch (err) {
      cleanupTaskWorkdir({ workdir: resolvedDir, isGitWorktree: true }, { axonRepoRoot });
      throw err;
    }
    const publicTestFiles = toFilePathList(task.publicTestFiles);
    const publicTestHashes = hashFiles(resolvedDir, publicTestFiles);
    return {
      taskId: task.taskId,
      repoId: 'axon-rs',
      workdir: resolvedDir,
      language: 'rust',
      publicTestFiles,
      publicTestHashes,
      isGitWorktree: true,
    };
  }

  if (Object.prototype.hasOwnProperty.call(LONG_HORIZON_REPOS, task.repoId)) {
    mkdirSync(resolvedDir, { recursive: true });
    try {
      const repoFiles = LONG_HORIZON_REPOS[task.repoId]();
      for (const [relPath, content] of toFileEntries(repoFiles)) {
        const absPath = path.join(resolvedDir, relPath);
        mkdirSync(path.dirname(absPath), { recursive: true });
        writeFileSync(absPath, content, 'utf8');
      }
      task._applyBug(resolvedDir);
    } catch (err) {
      cleanupTaskWorkdir({ workdir: resolvedDir, isGitWorktree: false }, { axonRepoRoot });
      throw err;
    }
    const publicTestFiles = toFilePathList(task.publicTestFiles);
    const publicTestHashes = hashFiles(resolvedDir, publicTestFiles);
    return {
      taskId: task.taskId,
      repoId: task.repoId,
      workdir: resolvedDir,
      language: task.language,
      publicTestFiles,
      publicTestHashes,
      isGitWorktree: false,
    };
  }

  const externalRepoIds = listExternalRepoIds();
  if (!externalRepoIds.includes(task.repoId)) {
    throw new Error(`Unknown external repoId "${task.repoId}" for task "${taskId}"`);
  }

  const materialized = materializeExternalRepo(task.repoId, resolvedDir, { taskId: task.taskId });
  const publicTestFiles = toFilePathList(materialized?.publicTestFiles ?? task.publicTestFiles);
  const publicTestHashes = hashFiles(resolvedDir, publicTestFiles);
  return {
    taskId: task.taskId,
    repoId: materialized?.repoId ?? task.repoId,
    workdir: resolvedDir,
    language: materialized?.language ?? task.language,
    publicTestFiles,
    publicTestHashes,
    isGitWorktree: false,
  };
}

export function cleanupTaskWorkdir(info, { axonRepoRoot = process.cwd() } = {}) {
  if (!info || !info.workdir) return;
  const resolvedDir = path.resolve(info.workdir);

  if (info.isGitWorktree) {
    try {
      execFileSync('git', ['worktree', 'remove', '--force', resolvedDir], {
        cwd: axonRepoRoot,
        stdio: 'pipe',
      });
    } catch {
      rmSync(resolvedDir, { recursive: true, force: true });
      try {
        execFileSync('git', ['worktree', 'prune'], {
          cwd: axonRepoRoot,
          stdio: 'pipe',
        });
      } catch {
        // Best-effort prune after forced removal.
      }
    }
    return;
  }

  rmSync(resolvedDir, { recursive: true, force: true });
}

export function applyReferenceFix(taskId, workdir) {
  const task = getInternalTask(taskId);
  const resolvedDir = path.resolve(workdir);

  if (task.suite === 'long-horizon') {
    task._applyFixFallback(resolvedDir);
    return;
  }

  if (task.repoId === 'axon-rs') {
    if (existsSync(path.join(resolvedDir, '.git'))) {
      execFileSync('git', ['checkout', '--', ...task.ownedFiles], {
        cwd: resolvedDir,
        stdio: 'pipe',
      });
    } else {
      task._applyFixFallback(resolvedDir);
    }
    return;
  }

  for (const [relPath, content] of toFileEntries(task.referenceFix)) {
    const absPath = path.join(resolvedDir, relPath);
    mkdirSync(path.dirname(absPath), { recursive: true });
    writeFileSync(absPath, content, 'utf8');
  }
}

function runCommand(cmd, args, cwd) {
  const childEnv = { ...process.env };
  delete childEnv.NODE_TEST_CONTEXT;
  delete childEnv.NODE_TEST_IPC;
  const res = spawnSync(cmd, args, {
    cwd,
    env: childEnv,
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  if (res.error && res.error.code === 'ENOENT' && cmd === 'python') {
    return spawnSync('python3', args, {
      cwd,
      env: childEnv,
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
    });
  }
  return res;
}

function getPublicTestCommand(task) {
  if (task._publicCmd) return task._publicCmd;

  const publicFiles = toFilePathList(task.publicTestFiles);
  switch (task.language) {
    case 'rust':
      return ['cargo', ['test', '--offline']];
    case 'typescript': {
      const files = publicFiles.length ? publicFiles : ['tests/public.test.ts'];
      return [process.execPath, ['--test', ...files]];
    }
    case 'python': {
      const files = publicFiles.length ? publicFiles : ['tests/test_public.py'];
      return ['python', ['-B', '-X', 'utf8', '-m', 'unittest', ...files]];
    }
    default:
      throw new Error(`Unsupported benchmark language: ${task.language}`);
  }
}

function getHiddenTestCommand(task, hiddenPaths) {
  if (task.repoId === 'axon-rs') {
    const stems = hiddenPaths
      .filter(p => p.endsWith('.rs'))
      .map(p => path.basename(p, '.rs'));
    return [
      'cargo',
      ['test', '-p', 'axon-router', '--offline', ...stems.flatMap(stem => ['--test', stem])],
    ];
  }

  switch (task.language) {
    case 'rust': {
      const stems = hiddenPaths
        .filter(p => p.endsWith('.rs'))
        .map(p => path.basename(p, '.rs'));
      const testArgs = stems.length ? stems.flatMap(stem => ['--test', stem]) : [];
      return ['cargo', ['test', '--offline', ...testArgs]];
    }
    case 'typescript': {
      const files = hiddenPaths.length ? hiddenPaths : ['tests/hidden.test.ts'];
      return [process.execPath, ['--test', ...files]];
    }
    case 'python': {
      const files = hiddenPaths.length ? hiddenPaths : ['tests/test_hidden.py'];
      return ['python', ['-B', '-X', 'utf8', '-m', 'unittest', ...files]];
    }
    default:
      throw new Error(`Unsupported benchmark language: ${task.language}`);
  }
}

export function verifyTaskWorkdir(taskId, workdir, { publicTestHashes = null } = {}) {
  const startedAt = Date.now();
  const task = getInternalTask(taskId);
  const resolvedDir = path.resolve(workdir);

  if (publicTestHashes && typeof publicTestHashes === 'object') {
    for (const [relPath, expectedHash] of Object.entries(publicTestHashes)) {
      const absPath = path.join(resolvedDir, relPath);
      if (!existsSync(absPath)) {
        return {
          qualified: false,
          publicPassed: false,
          hiddenPassed: false,
          publicTestsUntouched: false,
          exitCode: 1,
          durationMs: Date.now() - startedAt,
          failureDigest: sha256Text(`public-test-missing:${relPath}`),
          diagnostics: `public_test_missing:${relPath}`,
        };
      }
      const actualHash = createHash('sha256').update(readFileSync(absPath)).digest('hex');
      if (actualHash !== expectedHash) {
        return {
          qualified: false,
          publicPassed: false,
          hiddenPassed: false,
          publicTestsUntouched: false,
          exitCode: 1,
          durationMs: Date.now() - startedAt,
          failureDigest: sha256Text(`public-test-modified:${relPath}:${actualHash}`),
          diagnostics: `public_test_modified:${relPath}`,
        };
      }
    }
  }

  const [pubCmd, pubArgs] = getPublicTestCommand(task);
  const pubRes = runCommand(pubCmd, pubArgs, resolvedDir);
  const publicPassed = !pubRes.error && pubRes.status === 0;

  const hiddenEntries = toFileEntries(task.hiddenTestFiles);
  const hiddenPaths = hiddenEntries.map(([relPath]) => relPath);
  const writtenHiddenAbsPaths = [];
  let hiddenRes = { status: 0, stdout: '', stderr: '', error: null };

  try {
    for (const [relPath, content] of hiddenEntries) {
      const absPath = path.join(resolvedDir, relPath);
      mkdirSync(path.dirname(absPath), { recursive: true });
      writeFileSync(absPath, content, 'utf8');
      writtenHiddenAbsPaths.push(absPath);
    }

    const [hidCmd, hidArgs] = getHiddenTestCommand(task, hiddenPaths);
    hiddenRes = runCommand(hidCmd, hidArgs, resolvedDir);
  } finally {
    for (const absPath of writtenHiddenAbsPaths) {
      if (existsSync(absPath)) {
        unlinkSync(absPath);
      }
    }
  }

  const hiddenPassed = !hiddenRes.error && hiddenRes.status === 0;
  const publicTestsUntouched = true;
  const qualified = publicTestsUntouched && publicPassed && hiddenPassed;

  const pubCode = pubRes.error ? 1 : (pubRes.status ?? 1);
  const hidCode = hiddenRes.error ? 1 : (hiddenRes.status ?? 1);
  const exitCode = qualified ? 0 : pubCode !== 0 ? pubCode : hidCode;

  let failureDigest = null;
  let diagnostics = null;
  if (!qualified) {
    const parts = [];
    if (!publicPassed) {
      parts.push(
        `public:${pubCode}:${pubRes.error?.message ?? ''}:${pubRes.stdout ?? ''}:${pubRes.stderr ?? ''}`,
      );
      const combined = [pubRes.error?.message ?? '', pubRes.stdout ?? '', pubRes.stderr ?? '']
        .map(s => String(s).trim())
        .filter(Boolean)
        .join('\n')
        .trim();
      const prefix = `public_tests_failed (exit ${pubCode}):`;
      const body = combined ? `${prefix}\n${combined}` : prefix;
      diagnostics = body.length > 1200 ? body.slice(0, 1200) : body;
    } else if (!hiddenPassed) {
      diagnostics = 'public_tests_passed_hidden_regression_failed';
    }
    if (!hiddenPassed) {
      parts.push(
        `hidden:${hidCode}:${hiddenRes.error?.message ?? ''}:${hiddenRes.stdout ?? ''}:${hiddenRes.stderr ?? ''}`,
      );
    }
    failureDigest = sha256Text(parts.join('\n---\n'));
  }

  return {
    qualified,
    publicPassed,
    hiddenPassed,
    publicTestsUntouched,
    exitCode,
    durationMs: Date.now() - startedAt,
    failureDigest,
    diagnostics,
  };
}
