#!/usr/bin/env python3
"""Unit tests for scripts/clean_artifacts.py."""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import os
import stat
import tempfile
import time
import unittest
from pathlib import Path


def _load_clean_artifacts():
    module_path = Path(__file__).resolve().parent / "clean_artifacts.py"
    spec = importlib.util.spec_from_file_location("clean_artifacts", module_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load module from {module_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


clean_artifacts = _load_clean_artifacts()


def _write_file(path: Path, data: bytes, *, age_seconds: float | None = None) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    if age_seconds is not None:
        ts = time.time() - age_seconds
        os.utime(path, (ts, ts))
    return path


def _age_tree(root: Path, age_seconds: float) -> None:
    ts = time.time() - age_seconds
    for dirpath, dirnames, filenames in os.walk(root, topdown=False):
        base = Path(dirpath)
        for name in filenames:
            os.utime(base / name, (ts, ts))
        for name in dirnames:
            os.utime(base / name, (ts, ts))
    os.utime(root, (ts, ts))


class CleanArtifactsTests(unittest.TestCase):
    def _build_fixture(self, repo: Path) -> dict[str, Path]:
        five_days = 5 * 86400
        old_exe = _write_file(
            repo / "target" / "debug" / "deps" / "old_test.exe",
            b"A" * 2048,
            age_seconds=five_days,
        )
        fresh_exe = _write_file(
            repo / "target" / "debug" / "deps" / "fresh_test.exe",
            b"B" * 1024,
        )
        old_inc_file = _write_file(
            repo / "target" / "debug" / "incremental" / "old_sess" / "dep.bin",
            b"C" * 512,
        )
        old_inc_dir = old_inc_file.parent
        _age_tree(old_inc_dir, five_days)

        release_bin = _write_file(
            repo / "target" / "release" / "deps" / "app.exe",
            b"R" * 1024,
        )
        tmp_file = _write_file(repo / "target" / "tmp" / "scratch.bin", b"T" * 128)
        root_sh = _write_file(
            repo / "target" / "axon-resume-board.sh", b"#!/bin/sh\necho ok\n"
        )
        cachedir_tag = _write_file(
            repo / "target" / "CACHEDIR.TAG",
            b"Signature: 8a477f597d28d172789f06886806bc55",
        )

        local_target = _write_file(
            repo / ".local" / "ag17" / "A" / "target" / "debug" / "x.rlib", b"L" * 768
        ).parents[1]
        local_isotarget = _write_file(
            repo / ".local" / "maint" / "isotarget" / "out.o", b"I" * 256
        ).parent
        local_deps_target = _write_file(
            repo / ".local" / "maint" / "deps-target" / "d.a", b"D" * 256
        ).parent

        mem_state = _write_file(
            repo / ".local" / "axon-memory-state.json", b'{"version":1}'
        )
        handoff = _write_file(
            repo / ".local" / "runs" / "r1" / "handoff.md", b"# Report\n"
        )
        demo_db = _write_file(repo / ".local" / "demo.db", b"sqlite")
        src_file = _write_file(repo / "crates" / "lib.rs", b"pub fn ok() {}\n")

        return {
            "old_exe": old_exe,
            "fresh_exe": fresh_exe,
            "old_inc_dir": old_inc_dir,
            "release_bin": release_bin,
            "tmp_file": tmp_file,
            "root_sh": root_sh,
            "cachedir_tag": cachedir_tag,
            "local_target": local_target,
            "local_isotarget": local_isotarget,
            "local_deps_target": local_deps_target,
            "mem_state": mem_state,
            "handoff": handoff,
            "demo_db": demo_db,
            "src_file": src_file,
        }

    def test_default_dry_run_identifies_targets_without_deleting(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            fx = self._build_fixture(repo)
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = clean_artifacts.main(
                    ["--repo", str(repo), "--no-build-cache", "--json"],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc, 0)
            data = json.loads(buf.getvalue())
            self.assertEqual(data["mode"], "dry-run")
            paths = {item["path"] for item in data["items"]}
            self.assertIn("target/debug/deps/old_test.exe", paths)
            self.assertIn("target/debug/incremental/old_sess", paths)
            self.assertIn(".local/ag17/A/target", paths)
            self.assertIn(".local/maint/isotarget", paths)
            self.assertIn(".local/maint/deps-target", paths)
            self.assertNotIn("target/debug/deps/fresh_test.exe", paths)
            self.assertEqual(data["reclaimed_bytes"], 0)
            self.assertGreater(data["reclaimable_bytes"], 0)
            for p in fx.values():
                self.assertTrue(p.exists(), f"dry-run must not delete {p}")

    def test_apply_deletes_only_stale_and_local_targets_preserving_protected_files(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            fx = self._build_fixture(repo)
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = clean_artifacts.main(
                    ["--repo", str(repo), "--no-build-cache", "--apply", "--json"],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc, 0)
            data = json.loads(buf.getvalue())
            self.assertEqual(data["mode"], "apply")
            self.assertEqual(data["errors"], [])
            self.assertGreater(data["reclaimed_bytes"], 0)

            self.assertFalse(fx["old_exe"].exists())
            self.assertFalse(fx["old_inc_dir"].exists())
            self.assertFalse(fx["local_target"].exists())
            self.assertFalse(fx["local_isotarget"].exists())
            self.assertFalse(fx["local_deps_target"].exists())

            for keep in (
                "fresh_exe",
                "release_bin",
                "root_sh",
                "cachedir_tag",
                "mem_state",
                "handoff",
                "demo_db",
                "src_file",
            ):
                self.assertTrue(fx[keep].exists(), f"must preserve {keep}")

    def test_all_target_apply_clears_profile_dirs_but_preserves_root_target_files(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            fx = self._build_fixture(repo)
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = clean_artifacts.main(
                    [
                        "--repo",
                        str(repo),
                        "--no-build-cache",
                        "--all-target",
                        "--apply",
                    ],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc, 0)
            self.assertFalse((repo / "target" / "debug").exists())
            self.assertFalse((repo / "target" / "release").exists())
            self.assertFalse((repo / "target" / "tmp").exists())
            self.assertTrue(fx["root_sh"].exists())
            self.assertTrue(fx["cachedir_tag"].exists())

    def test_active_build_process_blocks_apply_and_force_overrides(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            fx = self._build_fixture(repo)
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = clean_artifacts.main(
                    ["--repo", str(repo), "--no-build-cache", "--apply", "--json"],
                    process_checker=lambda: ["cargo.exe"],
                )
            self.assertEqual(rc, 3)
            data = json.loads(buf.getvalue())
            self.assertEqual(data["reclaimed_bytes"], 0)
            self.assertEqual(data["blocked_by_processes"], ["cargo.exe"])
            self.assertTrue(fx["old_exe"].exists())
            self.assertTrue(fx["local_target"].exists())

            buf_force = io.StringIO()
            with contextlib.redirect_stdout(buf_force):
                rc_force = clean_artifacts.main(
                    [
                        "--repo",
                        str(repo),
                        "--no-build-cache",
                        "--apply",
                        "--force",
                        "--json",
                    ],
                    process_checker=lambda: ["cargo.exe"],
                )
            self.assertEqual(rc_force, 0)
            self.assertFalse(fx["old_exe"].exists())
            self.assertFalse(fx["local_target"].exists())

    def test_check_only_threshold_and_mutual_exclusion(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            fx = self._build_fixture(repo)
            buf_over = io.StringIO()
            with contextlib.redirect_stdout(buf_over):
                rc_over = clean_artifacts.main(
                    [
                        "--repo",
                        str(repo),
                        "--no-build-cache",
                        "--check-only",
                        "--warn-gb",
                        "0.0000001",
                        "--json",
                    ],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc_over, 2)
            self.assertTrue(json.loads(buf_over.getvalue())["threshold_exceeded"])
            self.assertTrue(fx["old_exe"].exists())

            buf_ok = io.StringIO()
            with contextlib.redirect_stdout(buf_ok):
                rc_ok = clean_artifacts.main(
                    [
                        "--repo",
                        str(repo),
                        "--no-build-cache",
                        "--check-only",
                        "--warn-gb",
                        "100",
                        "--json",
                    ],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc_ok, 0)
            self.assertFalse(json.loads(buf_ok.getvalue())["threshold_exceeded"])
            self.assertTrue(fx["old_exe"].exists())

            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as ctx:
                    clean_artifacts.main(
                        [
                            "--repo",
                            str(repo),
                            "--no-build-cache",
                            "--check-only",
                            "--apply",
                        ],
                        process_checker=lambda: [],
                    )
            self.assertNotEqual(ctx.exception.code, 0)

    def test_symlink_target_outside_repo_never_followed_or_deleted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            repo = base / "repo"
            outside = base / "outside"
            marker = _write_file(outside / "keep.txt", b"do not delete")
            link_path = repo / ".local" / "ext" / "target"
            link_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.symlink(outside, link_path, target_is_directory=True)
            except (OSError, NotImplementedError) as exc:
                self.skipTest(f"symlink creation unavailable: {exc}")

            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = clean_artifacts.main(
                    ["--repo", str(repo), "--no-build-cache", "--apply", "--json"],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc, 0)
            data = json.loads(buf.getvalue())
            self.assertTrue(marker.exists())
            self.assertTrue(link_path.is_symlink())
            self.assertEqual(data["items"], [])

    def test_json_output_contract(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            self._build_fixture(repo)
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = clean_artifacts.main(
                    ["--repo", str(repo), "--no-build-cache", "--json"],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc, 0)
            data = json.loads(buf.getvalue())
            required = {
                "mode",
                "repo",
                "total_bytes_before",
                "build_cache_bytes_before",
                "reclaimable_bytes",
                "reclaimed_bytes",
                "warn_gb",
                "threshold_exceeded",
                "items",
                "worktree_audit",
            }
            self.assertTrue(required.issubset(data.keys()))
            self.assertIn(data["mode"], {"dry-run", "apply", "check-only"})
            self.assertIsInstance(data["total_bytes_before"], int)
            self.assertIsInstance(data["build_cache_bytes_before"], int)
            self.assertEqual(data["build_cache_bytes_before"], 0)
            self.assertIsInstance(data["reclaimable_bytes"], int)
            self.assertIsInstance(data["reclaimed_bytes"], int)
            self.assertIsInstance(data["threshold_exceeded"], bool)
            self.assertIsInstance(data["items"], list)
            self.assertIn("axon_worktrees", data["worktree_audit"])
            self.assertIn("clean_zero_ahead", data["worktree_audit"])
            for item in data["items"]:
                self.assertTrue(
                    {"path", "kind", "bytes", "deleted"}.issubset(item.keys())
                )

    def test_readonly_file_deletion_and_local_filters(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            ro_file = _write_file(
                repo / ".local" / "tmp" / "target" / "readonly.bin", b"RO" * 128
            )
            os.chmod(ro_file, stat.S_IREAD)

            buf_skip = io.StringIO()
            with contextlib.redirect_stdout(buf_skip):
                rc_skip = clean_artifacts.main(
                    [
                        "--repo",
                        str(repo),
                        "--no-build-cache",
                        "--no-local-targets",
                        "--apply",
                        "--json",
                    ],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc_skip, 0)
            self.assertTrue(ro_file.exists())

            buf_age = io.StringIO()
            with contextlib.redirect_stdout(buf_age):
                rc_age = clean_artifacts.main(
                    [
                        "--repo",
                        str(repo),
                        "--no-build-cache",
                        "--local-min-age-hours",
                        "24",
                        "--apply",
                        "--json",
                    ],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc_age, 0)
            self.assertTrue(ro_file.exists())

            buf_del = io.StringIO()
            with contextlib.redirect_stdout(buf_del):
                rc_del = clean_artifacts.main(
                    ["--repo", str(repo), "--no-build-cache", "--apply", "--json"],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc_del, 0)
            self.assertFalse(ro_file.parent.exists())

    def _build_cache_fixture(self, cache_root: Path) -> dict[str, Path]:
        five_days = 5 * 86400
        slot0 = cache_root / "repo_abc123" / "slot-0"
        stale_dep = _write_file(
            slot0 / "debug" / "deps" / "old_crate.rlib",
            b"S" * 2048,
            age_seconds=five_days,
        )
        fresh_dep = _write_file(
            slot0 / "debug" / "deps" / "fresh_crate.rlib",
            b"F" * 1024,
        )
        stale_inc_file = _write_file(
            slot0 / "debug" / "incremental" / "old_sess" / "s.bin",
            b"I" * 512,
        )
        stale_inc_dir = stale_inc_file.parent
        _age_tree(stale_inc_dir, five_days)

        fresh_inc_dir = _write_file(
            slot0 / "debug" / "incremental" / "fresh_sess" / "s.bin",
            b"N" * 256,
        ).parent
        release_dep = _write_file(
            slot0 / "release" / "deps" / "app.exe",
            b"R" * 1024,
        )
        slot_tag = _write_file(
            slot0 / "CACHEDIR.TAG",
            b"Signature: 8a477f597d28d172789f06886806bc55",
        )
        return {
            "slot0": slot0,
            "stale_dep": stale_dep,
            "fresh_dep": fresh_dep,
            "stale_inc_dir": stale_inc_dir,
            "fresh_inc_dir": fresh_inc_dir,
            "release_dep": release_dep,
            "slot_tag": slot_tag,
        }

    def test_build_cache_dry_run_detects_stale_and_ignores_fresh(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            repo = base / "repo"
            repo.mkdir()
            cache_root = base / "build-cache"
            fx = self._build_cache_fixture(cache_root)

            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = clean_artifacts.main(
                    [
                        "--repo",
                        str(repo),
                        "--build-cache-dir",
                        str(cache_root),
                        "--json",
                    ],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc, 0)
            data = json.loads(buf.getvalue())
            self.assertEqual(data["mode"], "dry-run")
            self.assertGreater(data["build_cache_bytes_before"], 0)
            self.assertEqual(data["reclaimed_bytes"], 0)
            self.assertGreater(data["reclaimable_bytes"], 0)

            by_path = {item["path"]: item for item in data["items"]}
            self.assertIn(
                "build-cache/repo_abc123/slot-0/debug/deps/old_crate.rlib", by_path
            )
            self.assertEqual(
                by_path["build-cache/repo_abc123/slot-0/debug/deps/old_crate.rlib"][
                    "kind"
                ],
                "build_cache_stale_dep_file",
            )
            self.assertIn(
                "build-cache/repo_abc123/slot-0/debug/incremental/old_sess", by_path
            )
            self.assertEqual(
                by_path["build-cache/repo_abc123/slot-0/debug/incremental/old_sess"][
                    "kind"
                ],
                "build_cache_stale_incremental_dir",
            )
            self.assertNotIn(
                "build-cache/repo_abc123/slot-0/debug/deps/fresh_crate.rlib", by_path
            )
            self.assertNotIn(
                "build-cache/repo_abc123/slot-0/debug/incremental/fresh_sess", by_path
            )
            for p in fx.values():
                self.assertTrue(p.exists(), f"dry-run must not delete {p}")

            human_buf = io.StringIO()
            with contextlib.redirect_stdout(human_buf):
                rc_human = clean_artifacts.main(
                    ["--repo", str(repo), "--build-cache-dir", str(cache_root)],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc_human, 0)
            self.assertIn("Build cache size:", human_buf.getvalue())

    def test_build_cache_apply_deletes_stale_and_keeps_fresh_and_slot_root(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            repo = base / "repo"
            repo.mkdir()
            cache_root = base / "build-cache"
            fx = self._build_cache_fixture(cache_root)

            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = clean_artifacts.main(
                    [
                        "--repo",
                        str(repo),
                        "--build-cache-dir",
                        str(cache_root),
                        "--apply",
                        "--json",
                    ],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc, 0)
            data = json.loads(buf.getvalue())
            self.assertEqual(data["errors"], [])
            self.assertGreater(data["reclaimed_bytes"], 0)
            self.assertFalse(fx["stale_dep"].exists())
            self.assertFalse(fx["stale_inc_dir"].exists())
            self.assertTrue(fx["fresh_dep"].exists())
            self.assertTrue(fx["fresh_inc_dir"].exists())
            self.assertTrue(fx["release_dep"].exists())
            self.assertTrue(fx["slot0"].is_dir())
            self.assertTrue(fx["slot_tag"].exists())

    def test_build_cache_all_target_apply_removes_profile_dirs_inside_slots(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            repo = base / "repo"
            repo.mkdir()
            cache_root = base / "build-cache"
            fx = self._build_cache_fixture(cache_root)

            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = clean_artifacts.main(
                    [
                        "--repo",
                        str(repo),
                        "--build-cache-dir",
                        str(cache_root),
                        "--all-target",
                        "--apply",
                        "--json",
                    ],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc, 0)
            data = json.loads(buf.getvalue())
            self.assertEqual(data["errors"], [])
            kinds = {item["kind"] for item in data["items"]}
            self.assertEqual(kinds, {"build_cache_profile_dir"})
            self.assertFalse((fx["slot0"] / "debug").exists())
            self.assertFalse((fx["slot0"] / "release").exists())
            self.assertTrue(fx["slot0"].is_dir())
            self.assertTrue(fx["slot_tag"].exists())

    def test_no_build_cache_flag_skips_scanning(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            repo = base / "repo"
            repo.mkdir()
            cache_root = base / "build-cache"
            fx = self._build_cache_fixture(cache_root)

            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = clean_artifacts.main(
                    [
                        "--repo",
                        str(repo),
                        "--build-cache-dir",
                        str(cache_root),
                        "--no-build-cache",
                        "--apply",
                        "--json",
                    ],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc, 0)
            data = json.loads(buf.getvalue())
            self.assertEqual(data["build_cache_bytes_before"], 0)
            self.assertEqual(data["items"], [])
            self.assertTrue(fx["stale_dep"].exists())
            self.assertTrue(fx["stale_inc_dir"].exists())

    def test_build_cache_symlink_outside_never_followed_or_deleted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            repo = base / "repo"
            repo.mkdir()
            cache_root = base / "build-cache"
            outside = base / "outside"
            five_days = 5 * 86400
            outside_dep = _write_file(
                outside / "debug" / "deps" / "escape.rlib",
                b"E" * 512,
                age_seconds=five_days,
            )
            slot_link = cache_root / "repo_abc123" / "slot-0"
            slot_link.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.symlink(outside, slot_link, target_is_directory=True)
            except (OSError, NotImplementedError) as exc:
                self.skipTest(f"symlink creation unavailable: {exc}")

            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = clean_artifacts.main(
                    [
                        "--repo",
                        str(repo),
                        "--build-cache-dir",
                        str(cache_root),
                        "--apply",
                        "--json",
                    ],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc, 0)
            data = json.loads(buf.getvalue())
            self.assertEqual(data["items"], [])
            self.assertTrue(outside_dep.exists())
            self.assertTrue(slot_link.is_symlink())

            buf_all = io.StringIO()
            with contextlib.redirect_stdout(buf_all):
                rc_all = clean_artifacts.main(
                    [
                        "--repo",
                        str(repo),
                        "--build-cache-dir",
                        str(cache_root),
                        "--all-target",
                        "--apply",
                        "--json",
                    ],
                    process_checker=lambda: [],
                )
            self.assertEqual(rc_all, 0)
            self.assertEqual(json.loads(buf_all.getvalue())["items"], [])
            self.assertTrue(outside_dep.exists())
            self.assertTrue(slot_link.is_symlink())


if __name__ == "__main__":
    unittest.main()
