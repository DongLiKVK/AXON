#!/usr/bin/env python3
"""Stdlib-only regression tests for CI scheduling, path gating, and stale PR cancellation."""

from __future__ import annotations

from pathlib import Path
import re
import textwrap
import tomllib
import unittest


REPO_ROOT = Path(__file__).resolve().parents[2]
CI_YML = REPO_ROOT / ".github" / "workflows" / "ci.yml"
CANCEL_YML = REPO_ROOT / ".github" / "workflows" / "cancel-closed-pr-ci.yml"
NEXTEST_TOML = REPO_ROOT / ".config" / "nextest.toml"


def extract_classify_fn(ci_text: str):
    """Extract and exec the pure classify() helper from ci.yml without duplicating rules."""
    marker_start = "RUST_OR_CI_PREFIXES ="
    marker_end = "def changed_files()"
    start = ci_text.index(marker_start)
    start = ci_text.rfind("\n", 0, start) + 1
    end = ci_text.index(marker_end)
    end = ci_text.rfind("\n", 0, end) + 1
    snippet = textwrap.dedent(ci_text[start:end])
    ns: dict[str, object] = {}
    exec(snippet, ns)
    return ns["classify"]


class CiWorkflowTests(unittest.TestCase):
    def test_ci_routes_pr_to_hosted_and_reserves_local_for_main(self) -> None:
        text = CI_YML.read_text(encoding="utf-8")
        self.assertIn("\n  changes:\n", text)
        self.assertIn("\n  workspace-windows:\n", text)
        self.assertIn("\n  workspace-windows-pr:\n", text)
        self.assertNotIn("\n  workspace-windows-fork-pr:\n", text)

        # workspace-windows must stay on axon-local and exclude pull_request events.
        m_local = re.search(
            r"\n  workspace-windows:\n(.*?)(?=\n  workspace-windows-pr:\n)",
            text,
            re.S,
        )
        self.assertIsNotNone(m_local)
        local_block = m_local.group(1)
        self.assertIn("needs: [changes]", local_block)
        self.assertIn("needs.changes.outputs.rust_or_ci == 'true'", local_block)
        self.assertIn("github.event_name == 'push' || github.event_name == 'workflow_dispatch'", local_block)
        self.assertIn("[self-hosted, windows, x64, axon-local]", local_block)
        self.assertIn("timeout-minutes: 45", local_block)

        # workspace-windows-pr must run across 3 GitHub-hosted windows-latest shards with nextest.
        m_pr = re.search(
            r"\n  workspace-windows-pr:\n(.*?)(?=\n  formal-and-core-linux:\n)",
            text,
            re.S,
        )
        self.assertIsNotNone(m_pr)
        pr_block = m_pr.group(1)
        self.assertIn("needs: [changes]", pr_block)
        self.assertIn("github.event_name == 'pull_request'", pr_block)
        self.assertIn("needs.changes.outputs.rust_or_ci == 'true'", pr_block)
        self.assertIn("runs-on: windows-latest", pr_block)
        self.assertIn("taiki-e/install-action@nextest", pr_block)
        self.assertIn("cargo nextest run", pr_block)
        self.assertIn("shard: [1, 2, 3]", pr_block)
        self.assertIn('--partition "hash:${{ matrix.shard }}/3"', pr_block)
        self.assertIn("not test(native_tools_are_private_and_read_only)", pr_block)
        self.assertIn("cargo test --doc", pr_block)
        self.assertIn("AXON_NODE_EXE=", pr_block)

        # formal-and-core-linux must gate heavy steps on rust_or_ci == 'true'.
        m_linux = re.search(r"\n  formal-and-core-linux:\n(.*)$", text, re.S)
        self.assertIsNotNone(m_linux)
        linux_block = m_linux.group(1)
        self.assertIn("needs: [changes]", linux_block)
        for step_name in (
            "uses: dtolnay/rust-toolchain@stable",
            "uses: Swatinem/rust-cache@v2",
            "Check portable crates and proof mirrors",
            "Check Lean models with Lean 4.37.1",
            "Check bounded Rust proofs",
        ):
            idx = linux_block.index(step_name)
            window = linux_block[idx : idx + 180]
            self.assertIn(
                "if: needs.changes.outputs.rust_or_ci == 'true'",
                window,
                f"Heavy step not gated on rust_or_ci: {step_name}",
            )

    def test_nextest_config_valid_and_no_retries(self) -> None:
        self.assertTrue(NEXTEST_TOML.is_file(), "Missing .config/nextest.toml")
        data = tomllib.loads(NEXTEST_TOML.read_text(encoding="utf-8"))
        self.assertIn("sandbox-kernel", data.get("test-groups", {}))
        heavy_group = data.get("test-groups", {}).get("heavy-integration", {})
        self.assertIsInstance(heavy_group.get("max-threads"), int)
        self.assertLessEqual(heavy_group["max-threads"], 2)
        profiles = data.get("profile", {})
        ci_threads = profiles.get("ci", {}).get("test-threads")
        self.assertIsInstance(ci_threads, int, "profile.ci must explicitly cap test-threads")
        self.assertLessEqual(ci_threads, 4, "profile.ci test-threads must be <= 4 to prevent 20-core LPAC starvation")
        for prof_name in ("default", "ci"):
            prof = profiles.get(prof_name, {})
            self.assertEqual(prof.get("retries"), 0, f"{prof_name} must not mask flakes with retries")
            overrides = prof.get("overrides", [])
            self.assertTrue(
                any(
                    ov.get("filter") == "package(axon-sandbox)"
                    and ov.get("test-group") == "sandbox-kernel"
                    for ov in overrides
                ),
                f"{prof_name} must isolate axon-sandbox in sandbox-kernel group",
            )
            heavy_filters = [
                ov.get("filter", "")
                for ov in overrides
                if ov.get("test-group") == "heavy-integration"
            ]
            combined_heavy = " ".join(heavy_filters)
            for required_token in (
                "package(axon-bench)",
                "package(axon-swarm)",
                "binary(cargo_verifier)",
                "binary(v41_merge_queue_scale)",
                "binary(host_guard_daemon)",
                "binary(v41_phase3_mission)",
                "binary(workspace_guard_v012)",
            ):
                self.assertIn(
                    required_token,
                    combined_heavy,
                    f"{prof_name} must bound {required_token} in heavy-integration group",
                )
            self.assertTrue(
                any(
                    ov.get("filter") == "test(probe_host_resources_smoke_test)"
                    and ov.get("threads-required") == "num-test-threads"
                    for ov in overrides
                ),
                f"{prof_name} must run probe_host_resources_smoke_test solo",
            )

    def test_cancel_closed_pr_workflow_safe_and_scoped(self) -> None:
        self.assertTrue(CANCEL_YML.is_file(), "Missing cancel-closed-pr-ci.yml")
        text = CANCEL_YML.read_text(encoding="utf-8")
        self.assertIn("pull_request:", text)
        self.assertIn("- closed", text)
        self.assertIn("actions: write", text)
        self.assertIn("event=pull_request", text)
        self.assertIn("head_sha=${HEAD_SHA}", text)
        self.assertNotIn("actions/checkout", text, "Cancel workflow must not execute PR code")

    def test_path_classification_matrix(self) -> None:
        classify = extract_classify_fn(CI_YML.read_text(encoding="utf-8"))
        cases = [
            (["docs/README.md"], (False, False)),
            (["scripts/dashboard/src/js/01-core.js"], (False, False)),
            (["scripts/install.sh"], (False, True)),
            (["docs/QUICKSTART-EXTERNAL.md", ".github/workflows/release.yml"], (False, True)),
            (["crates/axon-pool/src/lib.rs"], (True, False)),
            (["verification/BudgetModel.lean"], (True, False)),
            (["Cargo.toml"], (True, False)),
            ([".github/workflows/ci.yml"], (True, False)),
            ([".config/nextest.toml"], (True, False)),
            (["scripts/tests/test_ci_workflow.py"], (True, False)),
            (["scripts/tests/test_install_scripts.py"], (False, True)),
            (["crates/axon-cli/src/main.rs", "scripts/install.sh"], (True, True)),
            ([], (True, True)),
        ]
        for paths, expected in cases:
            with self.subTest(paths=paths):
                self.assertEqual(classify(paths), expected)


if __name__ == "__main__":
    unittest.main()
