#!/usr/bin/env python3
"""Unit tests for scripts/dashboard/build.py."""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

DASHBOARD_DIR = Path(__file__).resolve().parent
REPO_ROOT = DASHBOARD_DIR.parents[1]
BUILD_SCRIPT = DASHBOARD_DIR / "build.py"
MEMORY_SCRIPT = REPO_ROOT / "scripts" / "axon_memory.py"

APP_DATA_RE = re.compile(
    r'<script\b(?=[^>]*\btype=["\']application/json["\'])(?=[^>]*\bid=["\']axonAppData["\'])[^>]*>(.*?)</script>',
    re.IGNORECASE | re.DOTALL,
)
ITERATIONS_RE = re.compile(
    r'<script\s+type="application/json"\s+id="axonIterations">(.*?)</script>',
    re.DOTALL,
)

SYNTHETIC_EVENTS = [
    {
        "id": "20260401-100000-deadbeef",
        "time": "2026-04-01T10:00:00+08:00",
        "title": "看板重建验证事件 1",
        "area": "dashboard",
        "actor": "Axon 测试",
        "status": "进行中",
        "change": "初始化 5-tab 看板构建管线。",
        "check": "等待验证",
        "next": "完成构建与校验",
        "ref": "scripts/dashboard/build.py",
    },
    {
        "id": "20260401-100000-deadbeef",
        "time": "2026-04-01T10:05:00+08:00",
        "title": "看板重建验证事件 1",
        "area": "dashboard",
        "actor": "Axon 测试",
        "status": "已完成",
        "change": "完成 5-tab 看板构建并通过 verify 校验。",
        "check": "test_build.py 与 axon_memory.py verify 通过",
        "next": "已收尾",
        "ref": "scripts/dashboard/test_build.py",
    },
]


def _pick_list(mapping: dict, *keys: str) -> list:
    for key in keys:
        val = mapping.get(key)
        if isinstance(val, list):
            return val
    return []


class DashboardBuildTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.tmp_dir = Path(self._tmp.name)
        self.output_html = self.tmp_dir / "Axon-Rust.html"
        self.events_dir = self.tmp_dir / "Axon-Iterations"
        self.events_dir.mkdir(parents=True, exist_ok=True)
        self.events_path = self.events_dir / "events.jsonl"
        self.events_bytes = "".join(
            json.dumps(ev, ensure_ascii=False, separators=(",", ":")) + "\n"
            for ev in SYNTHETIC_EVENTS
        ).encode("utf-8")
        self.events_path.write_bytes(self.events_bytes)

    def _run_build(self, extra_args: list[str] | None = None) -> subprocess.CompletedProcess:
        cmd = [
            sys.executable,
            "-I",
            "-B",
            "-X",
            "utf8",
            str(BUILD_SCRIPT),
            "--repo",
            str(REPO_ROOT),
            "--output",
            str(self.output_html),
            "--events",
            str(self.events_path),
        ]
        if extra_args:
            cmd.extend(extra_args)
        proc = subprocess.run(
            cmd,
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=60,
            check=False,
        )
        self.assertEqual(
            proc.returncode,
            0,
            f"build.py failed:\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}",
        )
        return proc

    def test_build_and_memory_verify_and_schema_and_size(self) -> None:
        self._run_build()
        self.assertTrue(self.output_html.is_file(), "Axon-Rust.html was not created")

        # events.jsonl must remain strictly untouched
        self.assertEqual(self.events_path.read_bytes(), self.events_bytes)

        # Verify compatibility with scripts/axon_memory.py verify
        env = dict(os.environ)
        env["AXON_MEMORY_DIR"] = str(self.tmp_dir)
        verify_proc = subprocess.run(
            [
                sys.executable,
                "-I",
                "-B",
                "-X",
                "utf8",
                str(MEMORY_SCRIPT),
                "verify",
            ],
            cwd=REPO_ROOT,
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=60,
            check=False,
        )
        self.assertEqual(
            verify_proc.returncode,
            0,
            f"axon_memory.py verify failed:\nstdout:\n{verify_proc.stdout}\nstderr:\n{verify_proc.stderr}",
        )

        html = self.output_html.read_text(encoding="utf-8")
        self.assertEqual(html.count('id="axonIterations"'), 1)
        for token in (
            'data-domain-nav="engine"',
            'data-domain-nav="client"',
            'data-domain-nav="site"',
            'id="domainSubbar"',
            'id="tab-client-arch"',
            'id="tab-client-charts"',
            'id="tab-site-arch"',
        ):
            self.assertIn(token, html, f"Expected three-domain token {token} in generated HTML")

        iter_match = ITERATIONS_RE.search(html)
        self.assertIsNotNone(iter_match, "Missing axonIterations script tag")
        iterations_raw = iter_match.group(1)
        self.assertEqual(json.loads(iterations_raw), SYNTHETIC_EVENTS)

        # Verify axonAppData schema counts
        app_match = APP_DATA_RE.search(html)
        self.assertIsNotNone(app_match, "Missing axonAppData script tag")
        app_data = json.loads(app_match.group(1))

        crates = _pick_list(app_data.get("architecture", {}), "crates")
        dims = _pick_list(app_data.get("abilities", {}), "dims", "dimensions", "rubric")
        peers = _pick_list(app_data.get("abilities", {}), "peers", "competitors")
        idea_nodes = _pick_list(app_data.get("ideas", {}), "nodes", "journal", "entries", "items")
        rounds = _pick_list(app_data.get("archive", {}), "rounds")
        releases = _pick_list(app_data.get("archive", {}), "versions", "releases")

        manifest = json.loads((REPO_ROOT / "scripts" / "module_manifest.json").read_text(encoding="utf-8"))
        expected_crates = len(manifest.get("crates", []))
        self.assertGreaterEqual(expected_crates, 12, f"Expected >= 12 manifest crates, got {expected_crates}")
        self.assertEqual(len(crates), expected_crates, f"Expected {expected_crates} crates, got {len(crates)}")

        client_repo = app_data.get("architecture", {}).get("clientRepo")
        self.assertIsInstance(client_repo, dict, "Expected architecture.clientRepo to be a dict")
        self.assertEqual(client_repo.get("name"), "axon-soma")
        soma_crates = _pick_list(client_repo, "crates")
        self.assertGreaterEqual(len(soma_crates), 13, f"Expected >= 13 axon-soma crates, got {len(soma_crates)}")

        mcp_tools = _pick_list(app_data.get("architecture", {}).get("interfaces", {}), "mcp")
        self.assertGreaterEqual(len(mcp_tools), 10, f"Expected >= 10 MCP tools, got {len(mcp_tools)}")

        self.assertEqual(len(dims), 17, f"Expected 17 ability dims, got {len(dims)}")
        self.assertEqual(len(peers), 8, f"Expected 8 peers, got {len(peers)}")
        self.assertEqual(len(idea_nodes), 76, f"Expected 76 idea journal nodes, got {len(idea_nodes)}")
        self.assertEqual(len(rounds), 4, f"Expected 4 QA rounds, got {len(rounds)}")
        self.assertEqual(len(releases), 35, f"Expected 35 releases, got {len(releases)}")

        health_crates = _pick_list(app_data.get("health", {}), "crates")
        self.assertEqual(len(health_crates), expected_crates, f"Expected {expected_crates} health crates, got {len(health_crates)}")
        self.assertIsInstance(app_data.get("health", {}).get("retrospective"), dict, "Expected health.retrospective dict")

        soma_harness = app_data.get("somaHarness")
        self.assertIsInstance(soma_harness, dict, "Expected somaHarness to be a dict")
        self.assertEqual(len(_pick_list(soma_harness, "dims")), 14, "Expected 14 somaHarness dims")
        self.assertEqual(len(_pick_list(soma_harness, "peers")), 8, "Expected 8 somaHarness peers")
        iter_series = soma_harness.get("iterationSeries")
        self.assertIsInstance(iter_series, dict, "Expected somaHarness.iterationSeries dict")
        self.assertTrue(iter_series.get("allRows"), "Expected non-empty allRows series")
        self.assertTrue(iter_series.get("toolEvo"), "Expected non-empty toolEvo series")

        tracks = app_data.get("tracks")
        self.assertIsInstance(tracks, dict, "Expected tracks to be a dict")
        self.assertEqual(tracks.get("order"), ["engine", "client", "site"])
        items = tracks.get("items") or {}
        for key in ("engine", "client", "site"):
            tk = items.get(key)
            self.assertIsInstance(tk, dict, f"Expected tracks.items.{key}")
            self.assertGreaterEqual(len(_pick_list(tk, "milestones")), 5, f"Expected >= 5 milestones for {key}")
            self.assertIn("metrics", tk)
            self.assertIn("dirtyFiles", tk)

        # Assert total HTML size excluding events.jsonl payload is < 760_000 bytes
        html_size = len(html.encode("utf-8"))
        events_payload_size = len(iterations_raw.encode("utf-8"))
        net_size = html_size - events_payload_size
        self.assertLess(
            net_size,
            760_000,
            f"HTML size excluding events payload ({net_size} bytes) must be < 760,000 bytes",
        )

    def test_assembled_js_syntax(self) -> None:
        if shutil.which("node") is None:
            self.skipTest("node is not available on PATH")
        self._run_build(extra_args=["--check-js"])


if __name__ == "__main__":
    unittest.main()
