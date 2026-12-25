// u3-03: mini dependency graph & build scheduler (critical-path priority, concurrency cap, failure propagation).
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

const FIXED_PY = `"""Dependency graph build scheduler with critical-path priority and failure handling."""


def plan_waves(targets, max_concurrency, failed_targets=None, keep_going=False):
    if max_concurrency < 1:
        raise ValueError("max_concurrency must be >= 1")

    by_id = {t["id"]: t for t in targets}
    deps = {t["id"]: set(t.get("deps", ())) for t in targets}
    dependents = {tid: set() for tid in by_id}
    for tid, dset in deps.items():
        for d in dset:
            if d in dependents:
                dependents[d].add(tid)

    memo = {}

    def cp(tid):
        if tid not in memo:
            dur = by_id[tid]["duration_ms"]
            memo[tid] = dur + max((cp(child) for child in dependents[tid]), default=0)
        return memo[tid]

    failed = set(failed_targets or ())
    scheduled = set()
    skipped = set()
    remaining = set(by_id.keys())
    waves = []

    while remaining:
        ready = [tid for tid in remaining if deps[tid].issubset(scheduled)]
        if not ready:
            break
        ready.sort(key=lambda tid: (-cp(tid), tid))
        wave = ready[:max_concurrency]
        waves.append(wave)
        for tid in wave:
            scheduled.add(tid)
            remaining.discard(tid)

        wave_failed = [tid for tid in wave if tid in failed]
        if wave_failed:
            stack = list(wave_failed)
            while stack:
                cur = stack.pop()
                for child in dependents[cur]:
                    if child in remaining:
                        remaining.discard(child)
                        skipped.add(child)
                        stack.append(child)
            if not keep_going:
                skipped.update(remaining)
                remaining.clear()
                break

    return {"waves": waves, "skipped": sorted(skipped)}
`;

const buggyPy = `"""Dependency graph build scheduler."""


def plan_waves(targets, max_concurrency, failed_targets=None, keep_going=False):
    if max_concurrency < 1:
        raise ValueError("max_concurrency must be >= 1")

    by_id = {t["id"]: t for t in targets}
    deps = {t["id"]: set(t.get("deps", ())) for t in targets}
    dependents = {tid: set() for tid in by_id}
    for tid, dset in deps.items():
        for d in dset:
            if d in dependents:
                dependents[d].add(tid)

    failed = set(failed_targets or ())
    scheduled = set()
    skipped = set()
    remaining = set(by_id.keys())
    waves = []

    while remaining:
        ready = [tid for tid in remaining if deps[tid].issubset(scheduled)]
        if not ready:
            break
        ready.sort()
        wave = ready
        waves.append(wave)
        for tid in wave:
            scheduled.add(tid)
            remaining.discard(tid)

        wave_failed = [tid for tid in wave if tid in failed]
        if wave_failed:
            for cur in wave_failed:
                for child in dependents[cur]:
                    if child in remaining:
                        remaining.discard(child)
                        skipped.add(child)

    return {"waves": waves, "skipped": sorted(skipped)}
`;

const LOW_HINT_PROMPT = `Build wave planning schedules targets in the wrong order, exceeds concurrency limits, and mishandles build failures.

Symptoms: ready targets are scheduled alphabetically instead of prioritizing longer critical paths; waves can contain more targets than max_concurrency; when a target fails, transitive dependents are not all skipped and fail-fast mode (keep_going=False) keeps scheduling subsequent waves instead of halting immediately.

Layout: py/scheduler.py (plan_waves(targets, max_concurrency, failed_targets=None, keep_going=False)), tests/test_scheduler.py

Contract
- Target: {"id": str, "deps": list[str], "duration_ms": int}; deduplicate deps per target.
- Raise ValueError if max_concurrency < 1.
- Critical-path duration: cp(t) = duration_ms + max((cp(child) for child in dependents(t)), default=0).
- Simulate wave by wave: ready targets (all deps already scheduled) are sorted by (-cp(t), t) and capped to max_concurrency per wave.
- After executing a wave, if any target in that wave is in failed_targets: mark all transitive dependents of failed targets as skipped; if keep_going is False, mark all remaining unscheduled targets as skipped and halt immediately; if keep_going is True, continue scheduling remaining unaffected ready targets.
- Return {"waves": list[list[str]], "skipped": list[str]} with skipped sorted ascending and unique.
`;

const HEAD = `import os, sys, unittest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from py.scheduler import plan_waves
T = lambda tid, deps, dur: {"id": tid, "deps": deps, "duration_ms": dur}

`;

const publicTestPy = HEAD + `class PublicSchedulerTest(unittest.TestCase):
    def test_critical_path_priority_and_concurrency_cap(self):
        targets = [
            T("a", [], 10),
            T("b", ["a"], 50),
            T("c", ["a"], 10),
            T("d", ["b"], 20),
        ]
        res = plan_waves(targets, max_concurrency=1)
        self.assertEqual(res, {"waves": [["a"], ["b"], ["d"], ["c"]], "skipped": []})

    def test_fail_fast_halts_and_skips_remaining(self):
        targets = [
            T("a", [], 10),
            T("b", [], 10),
            T("c", ["a"], 10),
            T("d", ["b"], 10),
        ]
        res = plan_waves(targets, max_concurrency=2, failed_targets={"a"}, keep_going=False)
        self.assertEqual(res, {"waves": [["a", "b"]], "skipped": ["c", "d"]})

    def test_keep_going_skips_transitive_dependents_only(self):
        targets = [
            T("a", [], 10),
            T("b", [], 10),
            T("c", ["a"], 10),
            T("d", ["c"], 10),
            T("e", ["b"], 10),
        ]
        res = plan_waves(targets, max_concurrency=2, failed_targets={"a"}, keep_going=True)
        self.assertEqual(res, {"waves": [["a", "b"], ["e"]], "skipped": ["c", "d"]})
`;

const hiddenTestPy = HEAD + `class HiddenSchedulerTest(unittest.TestCase):
    def test_invalid_max_concurrency(self):
        with self.assertRaises(ValueError):
            plan_waves([T("a", [], 10)], max_concurrency=0)

    def test_duplicate_deps_and_tie_breaking(self):
        targets = [
            T("root", [], 5),
            T("beta", ["root", "root"], 20),
            T("alpha", ["root"], 20),
        ]
        res = plan_waves(targets, max_concurrency=1)
        self.assertEqual(res, {"waves": [["root"], ["alpha"], ["beta"]], "skipped": []})

    def test_diamond_failure_keep_going_dedups_skipped(self):
        targets = [
            T("a", [], 10),
            T("b", ["a"], 10),
            T("c", ["a"], 10),
            T("d", ["b", "c"], 10),
            T("indep", [], 5),
            T("after_indep", ["indep"], 5),
        ]
        res = plan_waves(targets, max_concurrency=2, failed_targets=["a"], keep_going=True)
        self.assertEqual(res, {"waves": [["a", "indep"], ["after_indep"]], "skipped": ["b", "c", "d"]})

    def test_empty_targets(self):
        self.assertEqual(plan_waves([], max_concurrency=2), {"waves": [], "skipped": []})
`;

export const U303_FILES = { 'py/scheduler.py': buggyPy, 'tests/test_scheduler.py': publicTestPy };

export const U303_TASK = {
  taskId: 'u3-03', stage: 1, dependsOn: [], language: 'python',
  ownedFiles: ['py/scheduler.py'],
  publicTestFiles: ['tests/test_scheduler.py'],
  publicVerifyCmd: 'python -B -X utf8 -m unittest tests/test_scheduler.py',
  hiddenTests: { 'tests/hidden_scheduler.py': hiddenTestPy },
  hiddenVerifyCmd: 'python -B -X utf8 -m unittest tests/hidden_scheduler.py',
  summary: 'Fix build scheduler critical-path priority, concurrency cap, and failure propagation',
  prompt: LOW_HINT_PROMPT,
  applyReferenceFix(workdir) {
    const target = join(workdir, 'py/scheduler.py');
    mkdirSync(dirname(target), { recursive: true });
    writeFileSync(target, FIXED_PY, 'utf8');
  },
};
