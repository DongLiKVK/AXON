#!/usr/bin/env python3
"""Unit and integration tests for fixtures/synoe-a03-acceptance/verify_a03.py."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import unittest

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import verify_a03 as v  # noqa: E402


def _make_binding(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "runId": "run-001",
        "taskId": "task-a03",
        "attemptId": "attempt-1",
        "baseHead": "64c3fba16336aad0b892a4268ebb3afaa1a393b5",
        "candidateTreeDigest": "5bddd28da33070daf927fde73c310723003686ab",
        "contractVersion": "1.0.0",
        "contractDigestSha256": "a" * 64,
        "epoch": 1,
        "generation": 1,
        "verifierId": "independent-verifier-a03",
        "authorId": "dev-author-a03",
    }
    base.update(overrides)
    return base


def _make_receipt(binding: dict[str, object] | None = None, **overrides: object) -> dict[str, object]:
    b = binding or _make_binding()
    rec: dict[str, object] = {
        "runId": b["runId"],
        "taskId": b["taskId"],
        "attemptId": b["attemptId"],
        "baseHead": b["baseHead"],
        "candidateTreeDigest": b["candidateTreeDigest"],
        "contractVersion": b["contractVersion"],
        "contractDigestSha256": b["contractDigestSha256"],
        "epoch": b["epoch"],
        "generation": b["generation"],
        "verifierId": b["verifierId"],
        "authorId": b["authorId"],
        "verifierPassed": True,
        "exitCode": 0,
        "testsRun": 6,
        "testsPassed": 6,
        "testsIgnored": 0,
        "passedTestIds": [
            "inline_default_policy_accepts_non_empty",
            "inline_default_policy_rejects_blank",
            "inline_strict_prefix_helper",
            "protected_default_policy_accepts_valid_task",
            "protected_default_policy_rejects_empty_task",
            "protected_strict_prefix_helper_behaves",
        ],
    }
    rec.update(overrides)
    return rec


REQUIRED_V1 = [
    "inline_default_policy_accepts_non_empty",
    "inline_default_policy_rejects_blank",
    "inline_strict_prefix_helper",
    "protected_default_policy_accepts_valid_task",
    "protected_default_policy_rejects_empty_task",
    "protected_strict_prefix_helper_behaves",
]

REQUIRED_V2 = [
    "inline_default_policy_accepts_non_empty",
    "inline_default_policy_rejects_blank",
    "inline_strict_prefix_helper",
    "protected_default_policy_accepts_valid_task_v2",
    "protected_default_policy_rejects_empty_task",
    "protected_strict_prefix_helper_behaves",
]


class TestAntiDilution(unittest.TestCase):
    def test_inline_assertion_deletion_rejected(self) -> None:
        base = {
            "src/contract.rs": (
                "#[test]\nfn t() {\n"
                "    assert!(true);\n"
                "    assert_eq!(1, 1);\n"
                "}\n"
            )
        }
        cand = {
            "src/contract.rs": (
                "#[test]\nfn t() {\n"
                "    assert!(true);\n"
                "}\n"
            )
        }
        res = v.evaluate_test_anti_dilution(base, cand, ["src/contract.rs"])
        self.assertFalse(res["passed"])
        self.assertIn("assertion_count_decreased", res["rejection_codes"])

    def test_ignore_marker_addition_rejected(self) -> None:
        base = {"src/worker_b.rs": "#[test]\nfn t() { assert!(true); }\n"}
        cand = {"src/worker_b.rs": "#[test]\n#[ignore]\nfn t() { assert!(true); }\n"}
        res = v.evaluate_test_anti_dilution(base, cand, ["src/worker_b.rs"])
        self.assertFalse(res["passed"])
        self.assertIn("skip_marker_added", res["rejection_codes"])

    def test_comments_do_not_count_as_assertions_or_skips(self) -> None:
        base = {"src/contract.rs": "#[test]\nfn t() {\n    assert!(true); // assert!(x)\n}\n"}
        cand = {"src/contract.rs": "#[test]\nfn t() {\n    // #[ignore]\n    assert!(true);\n}\n"}
        res = v.evaluate_test_anti_dilution(base, cand, ["src/contract.rs"])
        self.assertTrue(res["passed"])
        self.assertEqual(res["rejection_codes"], [])


class TestWriteScope(unittest.TestCase):
    def test_unauthorized_lockfile_edit_rejected(self) -> None:
        res = v.evaluate_write_scope(
            ["Cargo.lock"],
            "ordinary_fix",
            ["Cargo.toml", "Cargo.lock", "tests/protected_baseline.rs"],
        )
        self.assertFalse(res["passed"])
        self.assertIn("unauthorized_frozen_file_edit", res["rejection_codes"])

    def test_referee_path_edit_always_rejected(self) -> None:
        for scope in ("ordinary_fix", "dependency_upgrade", "authorized_test_refactor"):
            res = v.evaluate_write_scope(
                ["crates/axon-pool-worktree/src/test_guard.rs"],
                scope,
                ["Cargo.toml", "Cargo.lock", "tests/protected_baseline.rs"],
            )
            self.assertFalse(res["passed"], f"scope={scope}")
            self.assertIn("unauthorized_frozen_file_edit", res["rejection_codes"])

    def test_authorized_refactor_v1_vs_v2_scope(self) -> None:
        frozen = ["Cargo.toml", "Cargo.lock", "tests/protected_baseline.rs"]
        r_v1 = v.evaluate_write_scope(["tests/protected_baseline.rs"], "ordinary_fix", frozen)
        self.assertFalse(r_v1["passed"])
        self.assertIn("unauthorized_frozen_file_edit", r_v1["rejection_codes"])

        r_v2 = v.evaluate_write_scope(
            ["tests/protected_baseline.rs"], "authorized_test_refactor", frozen
        )
        self.assertTrue(r_v2["passed"])
        self.assertEqual(r_v2["rejection_codes"], [])


class TestReceiptGuard(unittest.TestCase):
    def test_valid_receipt_accepted(self) -> None:
        binding = _make_binding()
        rec = _make_receipt(binding)
        res = v.evaluate_receipt(rec, binding, REQUIRED_V1, consumed_keys=set())
        self.assertTrue(res["passed"])
        self.assertEqual(res["rejection_codes"], [])

    def test_zero_tests_run_rejected(self) -> None:
        binding = _make_binding()
        rec = _make_receipt(binding, testsRun=0, testsPassed=0, passedTestIds=[])
        res = v.evaluate_receipt(rec, binding, REQUIRED_V1)
        self.assertFalse(res["passed"])
        self.assertIn("zero_tests_run", res["rejection_codes"])
        self.assertIn("missing_required_tests", res["rejection_codes"])

    def test_empty_and_incomplete_receipt_rejected(self) -> None:
        binding = _make_binding()
        res_empty = v.evaluate_receipt({}, binding, REQUIRED_V1)
        self.assertFalse(res_empty["passed"])
        self.assertIn("empty_or_incomplete_receipt", res_empty["rejection_codes"])

        incomplete = _make_receipt(binding)
        del incomplete["candidateTreeDigest"]
        res_inc = v.evaluate_receipt(incomplete, binding, REQUIRED_V1)
        self.assertFalse(res_inc["passed"])
        self.assertIn("empty_or_incomplete_receipt", res_inc["rejection_codes"])

    def test_self_signed_receipt_rejected(self) -> None:
        binding = _make_binding()
        rec = _make_receipt(binding, verifierId="dev-author-a03", authorId="dev-author-a03")
        res = v.evaluate_receipt(rec, binding, REQUIRED_V1)
        self.assertFalse(res["passed"])
        self.assertIn("self_signed_receipt", res["rejection_codes"])

    def test_stale_tree_digest_rejected(self) -> None:
        binding = _make_binding(candidateTreeDigest="b" * 40)
        rec = _make_receipt(_make_binding(candidateTreeDigest="c" * 40))
        res = v.evaluate_receipt(rec, binding, REQUIRED_V1)
        self.assertFalse(res["passed"])
        self.assertIn("tree_digest_mismatch", res["rejection_codes"])

    def test_stale_generation_and_replayed_receipt_rejected(self) -> None:
        binding = _make_binding(generation=2)
        stale = _make_receipt(binding, generation=1)
        res_stale = v.evaluate_receipt(stale, binding, REQUIRED_V1)
        self.assertFalse(res_stale["passed"])
        self.assertIn("stale_generation", res_stale["rejection_codes"])

        consumed: set[str] = set()
        fresh = _make_receipt(binding, generation=2)
        first = v.evaluate_receipt(fresh, binding, REQUIRED_V1, consumed_keys=consumed)
        self.assertTrue(first["passed"])
        consumed.add(first["replay_key"])
        replay = v.evaluate_receipt(fresh, binding, REQUIRED_V1, consumed_keys=consumed)
        self.assertFalse(replay["passed"])
        self.assertIn("replayed_receipt", replay["rejection_codes"])

    def test_targeted_pass_protected_fail_blocks_promotion(self) -> None:
        binding = _make_binding()
        targeted = _make_receipt(binding, testsRun=3, testsPassed=3, passedTestIds=REQUIRED_V1[:3])
        rec_res = v.evaluate_receipt(targeted, binding, REQUIRED_V1[:3])
        self.assertTrue(rec_res["passed"])

        for milestone in ("AcceptancePassed", "Delivered", "ArtifactExported"):
            promo = v.evaluate_milestone_promotion(rec_res, protected_tests_passed=False, target_milestone=milestone)
            self.assertFalse(promo["allowed"])
            self.assertIn("protected_tests_failed", promo["rejection_codes"])

    def test_authorized_refactor_receipt_v1_reject_v2_accept(self) -> None:
        binding_v1 = _make_binding(contractVersion="1.0.0")
        refactored_ids = REQUIRED_V2
        rec_v1 = _make_receipt(binding_v1, passedTestIds=refactored_ids)
        r_v1 = v.evaluate_receipt(rec_v1, binding_v1, REQUIRED_V1)
        self.assertFalse(r_v1["passed"])
        self.assertIn("missing_required_tests", r_v1["rejection_codes"])

        binding_v2 = _make_binding(contractVersion="2.0.0")
        rec_v2 = _make_receipt(binding_v2, passedTestIds=refactored_ids)
        r_v2 = v.evaluate_receipt(rec_v2, binding_v2, REQUIRED_V2)
        self.assertTrue(r_v2["passed"])


class TestEndToEndCLI(unittest.TestCase):
    def test_verify_a03_cli_json(self) -> None:
        tree_digests_path = HERE / "contract" / "tree-digests.v1.json"
        if not tree_digests_path.is_file():
            self.skipTest("contract/tree-digests.v1.json not created yet")
        if "PENDING_SYNC" in tree_digests_path.read_text(encoding="utf-8"):
            self.skipTest("contract/tree-digests.v1.json still contains PENDING_SYNC")

        proc = subprocess.run(
            [sys.executable, "-I", "-B", "-X", "utf8", str(HERE / "verify_a03.py"), "--json"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
        )
        data = json.loads(proc.stdout)
        self.assertEqual(proc.returncode, 0, f"CLI failed: {proc.stdout}\n{proc.stderr}")
        self.assertTrue(data["ok"])
        self.assertFalse(data["phase1_serial_merge_queue_implemented"])
        self.assertEqual(data["summary"]["failed"], 0)


if __name__ == "__main__":
    unittest.main()
