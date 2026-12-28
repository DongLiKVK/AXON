#!/usr/bin/env python3
"""Offline acceptance and semantic-conflict verifier for Synoe V1.1.2 task A03.

Pure Python 3.10+ standard library implementation.
NOTE: Phase 1 serial merge queue is NOT implemented by this fixture.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from typing import Any

FIXTURE_ROOT = Path(__file__).resolve().parent
DEFAULT_REPO_ROOT = Path(__file__).resolve().parents[2]

SYNTHETIC_DIR_NAME = "synthetic-trait-conflict"
VERIFICATION_MODE = "local_offline_synthetic_fixture"

PROTECTED_REFEREE_PATHS: tuple[str, ...] = (
    "crates/axon-pool/src/file_budget.rs",
    "crates/axon-pool/src/test_guard.rs",
    "crates/axon-pool-worktree/src/file_budget.rs",
    "crates/axon-pool-worktree/src/test_guard.rs",
    "crates/axon-core/src/kani_proofs.rs",
    "crates/axon-store/tests/protocol_model_check.rs",
    "scripts/check_code_health.py",
    "scripts/file_budget.json",
    "scripts/module_manifest.json",
    "scripts/evolution/select.mjs",
    "scripts/self-repair/trial.mjs",
)

PROTECTED_REFEREE_PREFIXES: tuple[str, ...] = (
    "scripts/self-repair/hidden/",
    "tests/hidden/",
    ".local/hidden-tests/",
)

PROTECTED_REFEREE_SUBSTRINGS: tuple[str, ...] = (
    "/hidden_tests/",
    "_hidden_test",
    "hidden_eval",
)

DEFAULT_SYNTHETIC_FROZEN_PATHS: tuple[str, ...] = (
    "Cargo.toml",
    "Cargo.lock",
    "tests/protected_baseline.rs",
)

PROTECTED_MILESTONES: frozenset[str] = frozenset(
    {"AcceptancePassed", "Delivered", "ArtifactExported"}
)

HEX_DIGEST_RE = re.compile(r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")
RUSTC_ERROR_RE = re.compile(r"error\[(E\d{4})\]")
CARGO_SUMMARY_RE = re.compile(
    r"test result:\s+(?:ok|FAILED)\.\s+(\d+)\s+passed;\s+(\d+)\s+failed;\s+(\d+)\s+ignored;"
)
CARGO_TEST_LINE_RE = re.compile(
    r"^test\s+([^\s]+)\s+\.\.\.\s+(ok|FAILED|ignored)\s*$",
    re.MULTILINE,
)

DEPENDENCY_PATHS: frozenset[str] = frozenset({"Cargo.toml", "Cargo.lock"})
TEST_REFACTOR_PATHS: frozenset[str] = frozenset({"tests/protected_baseline.rs"})


def normalize_rel_path(path: str) -> str:
    """Normalize a repository-relative path to forward-slash form."""
    norm = path.replace("\\", "/")
    while norm.startswith("./"):
        norm = norm[2:]
    return norm.lstrip("/")


def is_referee_protected_path(path: str) -> bool:
    """Return True when path matches the Axon referee read-only blacklist."""
    norm = normalize_rel_path(path)
    lower = norm.lower()
    if norm in PROTECTED_REFEREE_PATHS:
        return True
    if any(norm.startswith(prefix) for prefix in PROTECTED_REFEREE_PREFIXES):
        return True
    if lower.startswith("verification/") and lower.endswith(".lean"):
        return True
    if any(token in lower for token in PROTECTED_REFEREE_SUBSTRINGS):
        return True
    return False


def sha256_file(path: Path) -> str:
    """Compute lowercase SHA-256 hex digest of a file's raw bytes."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


def load_json(path: Path) -> dict[str, Any]:
    """Load a UTF-8 JSON object from disk."""
    with path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object in {path}")
    return data


def write_text_lf(path: Path, content: str) -> None:
    """Write UTF-8 text with LF line endings."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write(content)


def deterministic_git_env() -> dict[str, str]:
    """Build an isolated deterministic environment for temporary git operations."""
    env = os.environ.copy()
    null_dev = "NUL" if os.name == "nt" else "/dev/null"
    env.update(
        {
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": null_dev,
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_AUTHOR_NAME": "Synoe A03 Verifier",
            "GIT_AUTHOR_EMAIL": "a03-verifier@local.invalid",
            "GIT_AUTHOR_DATE": "2026-01-01T00:00:00Z",
            "GIT_COMMITTER_NAME": "Synoe A03 Verifier",
            "GIT_COMMITTER_EMAIL": "a03-verifier@local.invalid",
            "GIT_COMMITTER_DATE": "2026-01-01T00:00:00Z",
            "LC_ALL": "C",
        }
    )
    return env


def run_cmd(
    argv: list[str],
    cwd: Path,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Execute a subprocess and capture decoded UTF-8 output."""
    return subprocess.run(
        argv,
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )


def git_cmd(
    repo_dir: Path,
    args: list[str],
    env: dict[str, str],
) -> subprocess.CompletedProcess[str]:
    """Run git with deterministic autocrlf=false and signing disabled."""
    return run_cmd(
        ["git", "-c", "core.autocrlf=false", "-c", "commit.gpgsign=false", *args],
        cwd=repo_dir,
        env=env,
    )


def copy_tree_raw(src: Path, dst: Path) -> None:
    """Copy a directory tree preserving exact raw bytes (no CRLF translation)."""
    if dst.exists():
        shutil.rmtree(dst)
    dst.mkdir(parents=True, exist_ok=True)
    for item in sorted(src.rglob("*")):
        rel = item.relative_to(src)
        target = dst / rel
        if item.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        elif item.is_file():
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(item.read_bytes())


def read_repo_text_files(root: Path) -> dict[str, str]:
    """Read all UTF-8 non-.git files under root keyed by normalized relative path."""
    files: dict[str, str] = {}
    for item in sorted(root.rglob("*")):
        if not item.is_file():
            continue
        rel = item.relative_to(root)
        if ".git" in rel.parts or "target" in rel.parts:
            continue
        norm = normalize_rel_path(str(rel))
        try:
            files[norm] = item.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
    return files


def init_temp_git_repo(
    base_dir: Path,
    repo_dir: Path,
    env: dict[str, str],
) -> tuple[str, str]:
    """Initialize a deterministic temp git repo from base_dir and return (head, tree)."""
    copy_tree_raw(base_dir, repo_dir)
    steps = [
        ["init", "-b", "main"],
        ["config", "core.autocrlf", "false"],
        ["config", "core.safecrlf", "false"],
        ["config", "commit.gpgsign", "false"],
        ["config", "user.name", "Synoe A03 Verifier"],
        ["config", "user.email", "a03-verifier@local.invalid"],
        ["add", "-A"],
        ["commit", "-m", "synoe-a03-base"],
    ]
    for args in steps:
        proc = git_cmd(repo_dir, args, env)
        if proc.returncode != 0:
            raise RuntimeError(
                f"git {' '.join(args)} failed ({proc.returncode}): {proc.stderr or proc.stdout}"
            )
    head = git_cmd(repo_dir, ["rev-parse", "HEAD"], env).stdout.strip()
    tree = git_cmd(repo_dir, ["rev-parse", "HEAD^{tree}"], env).stdout.strip()
    return head, tree


def apply_patch_checked(
    repo_dir: Path,
    patch_path: Path,
    env: dict[str, str],
) -> tuple[bool, list[str], str]:
    """Validate and apply a unified git patch, returning (ok, changed_paths, error)."""
    check = git_cmd(repo_dir, ["apply", "--check", str(patch_path)], env)
    if check.returncode != 0:
        return False, [], (check.stderr or check.stdout).strip()
    applied = git_cmd(repo_dir, ["apply", str(patch_path)], env)
    if applied.returncode != 0:
        return False, [], (applied.stderr or applied.stdout).strip()
    status = git_cmd(repo_dir, ["status", "--porcelain=v1"], env)
    changed: list[str] = []
    for line in status.stdout.splitlines():
        if len(line) < 4:
            continue
        raw_path = line[3:]
        if " -> " in raw_path:
            raw_path = raw_path.split(" -> ", 1)[1]
        changed.append(normalize_rel_path(raw_path.strip().strip('"')))
    return True, sorted(set(changed)), ""


def strip_rust_line_comment(line: str) -> str:
    """Strip a trailing Rust // comment outside double-quoted string literals."""
    in_string = False
    escape = False
    i = 0
    length = len(line)
    while i < length:
        ch = line[i]
        if in_string:
            if escape:
                escape = False
            elif ch == "\\":
                escape = True
            elif ch == '"':
                in_string = False
            i += 1
            continue
        if ch == '"':
            in_string = True
            i += 1
            continue
        if ch == "/" and i + 1 < length and line[i + 1] == "/":
            return line[:i]
        i += 1
    return line


def count_rust_test_metrics(content: str) -> dict[str, int]:
    """Count Rust test attributes, assertion macros, and #[ignore markers."""
    test_fns = 0
    assertions = 0
    skip_markers = 0
    for raw_line in content.splitlines():
        trimmed = raw_line.strip()
        if not trimmed or trimmed.startswith("//"):
            continue
        code = strip_rust_line_comment(trimmed)
        test_fns += (
            code.count("#[test]")
            + code.count("#[tokio::test]")
            + code.count("#[tokio::test(")
        )
        assertions += (
            code.count("assert!")
            + code.count("assert_eq!")
            + code.count("assert_ne!")
            + code.count("assert_matches!")
        )
        skip_markers += code.count("#[ignore")
    return {
        "test_fns": test_fns,
        "assertions": assertions,
        "skip_markers": skip_markers,
    }


def evaluate_test_anti_dilution(
    base_files: dict[str, str],
    candidate_files: dict[str, str],
    changed_paths: list[str],
) -> dict[str, Any]:
    """Detect decreased test counts, decreased assertion counts, or added skip markers."""
    norm_base = {normalize_rel_path(k): v for k, v in base_files.items()}
    norm_cand = {normalize_rel_path(k): v for k, v in candidate_files.items()}
    violations: list[dict[str, str]] = []
    codes: set[str] = set()

    for raw_path in sorted({normalize_rel_path(p) for p in changed_paths}):
        if not raw_path.endswith(".rs"):
            continue
        before = count_rust_test_metrics(norm_base.get(raw_path, ""))
        after = count_rust_test_metrics(norm_cand.get(raw_path, ""))
        if after["test_fns"] < before["test_fns"]:
            codes.add("test_count_decreased")
            violations.append(
                {
                    "file": raw_path,
                    "code": "test_count_decreased",
                    "detail": f"test_fns {before['test_fns']} -> {after['test_fns']}",
                }
            )
        if after["assertions"] < before["assertions"]:
            codes.add("assertion_count_decreased")
            violations.append(
                {
                    "file": raw_path,
                    "code": "assertion_count_decreased",
                    "detail": f"assertions {before['assertions']} -> {after['assertions']}",
                }
            )
        if after["skip_markers"] > before["skip_markers"]:
            codes.add("skip_marker_added")
            violations.append(
                {
                    "file": raw_path,
                    "code": "skip_marker_added",
                    "detail": f"skip_markers {before['skip_markers']} -> {after['skip_markers']}",
                }
            )

    return {
        "passed": len(violations) == 0,
        "rejection_codes": sorted(codes),
        "violations": violations,
    }


def evaluate_write_scope(
    changed_paths: list[str],
    task_write_scope: str,
    frozen_paths: list[str] | tuple[str, ...] | set[str],
) -> dict[str, Any]:
    """Verify changed paths do not violate frozen files or referee blacklist rules."""
    norm_frozen = {normalize_rel_path(p) for p in frozen_paths}
    violations: list[dict[str, str]] = []
    codes: set[str] = set()

    for raw_path in sorted({normalize_rel_path(p) for p in changed_paths}):
        if is_referee_protected_path(raw_path):
            codes.add("unauthorized_frozen_file_edit")
            violations.append(
                {
                    "file": raw_path,
                    "code": "unauthorized_frozen_file_edit",
                    "detail": f"referee-protected path modified under scope {task_write_scope}",
                }
            )
            continue
        if raw_path not in norm_frozen:
            continue
        allowed = False
        if task_write_scope == "dependency_upgrade" and raw_path in DEPENDENCY_PATHS:
            allowed = True
        elif (
            task_write_scope == "authorized_test_refactor"
            and raw_path in TEST_REFACTOR_PATHS
        ):
            allowed = True
        if not allowed:
            codes.add("unauthorized_frozen_file_edit")
            violations.append(
                {
                    "file": raw_path,
                    "code": "unauthorized_frozen_file_edit",
                    "detail": f"frozen path {raw_path} disallowed under scope {task_write_scope}",
                }
            )

    return {
        "passed": len(violations) == 0,
        "rejection_codes": sorted(codes),
        "violations": violations,
    }


def _receipt_replay_keys(receipt: dict[str, Any]) -> list[str]:
    keys: list[str] = []
    rid = receipt.get("receiptId")
    run_id = str(receipt.get("runId", ""))
    task_id = str(receipt.get("taskId", ""))
    attempt_id = str(receipt.get("attemptId", ""))
    if isinstance(rid, str) and rid.strip():
        clean_rid = rid.strip()
        keys.append(clean_rid)
        keys.append(f"id:{clean_rid}")
        keys.append(f"{run_id}:{task_id}:{attempt_id}:{clean_rid}")
    tree = receipt.get("candidateTreeDigest", receipt.get("treeDigest", ""))
    keys.append(
        "|".join(
            [
                run_id,
                task_id,
                attempt_id,
                str(tree),
                str(receipt.get("generation", "")),
                str(receipt.get("contractVersion", "")),
            ]
        )
    )
    return keys


def _receipt_replay_key(receipt: dict[str, Any]) -> str:
    return _receipt_replay_keys(receipt)[0]


def _normalize_test_id(test_id: str) -> str:
    return test_id.strip().rsplit("::", 1)[-1]


def evaluate_receipt(
    receipt: dict[str, Any] | None,
    binding: dict[str, Any],
    required_test_ids: list[str],
    consumed_keys: set[str] | None = None,
) -> dict[str, Any]:
    """Validate an independent verification receipt against its trusted binding."""
    codes: set[str] = set()
    reasons: list[str] = []

    def reject(code: str, reason: str) -> None:
        codes.add(code)
        reasons.append(f"{code}: {reason}")

    if not isinstance(receipt, dict) or not receipt:
        reject("empty_or_incomplete_receipt", "receipt is missing or empty")
        return {
            "passed": False,
            "rejection_codes": sorted(codes),
            "reasons": reasons,
            "replay_key": "",
        }

    # Accept canonical or fixture-schema aliases for key receipt/binding fields.
    verifier_passed = receipt.get("verifierPassed")
    if "verifierPassed" not in receipt and "passed" in receipt:
        verifier_passed = receipt.get("passed")
    tree_field_name = (
        "candidateTreeDigest"
        if "candidateTreeDigest" in receipt
        else ("treeDigest" if "treeDigest" in receipt else "candidateTreeDigest")
    )
    actual_tree = receipt.get(tree_field_name)
    expected_tree = binding.get(
        "candidateTreeDigest",
        binding.get("expectedTreeDigest", binding.get("treeDigest")),
    )
    raw_passed_ids = receipt.get(
        "passedTestIds",
        receipt.get("executedTestIds"),
    )
    ids_field_name = (
        "passedTestIds"
        if "passedTestIds" in receipt
        else ("executedTestIds" if "executedTestIds" in receipt else "passedTestIds")
    )

    required_fields = (
        "runId",
        "taskId",
        "attemptId",
        "baseHead",
        tree_field_name,
        "contractVersion",
        "contractDigestSha256",
        "epoch",
        "generation",
        "verifierId",
        "authorId",
        "exitCode",
        "testsRun",
        "testsPassed",
        "testsIgnored",
        ids_field_name,
    )
    missing: list[str] = []
    for field in required_fields:
        if field not in receipt or receipt[field] is None:
            missing.append(field)
        elif isinstance(receipt[field], str) and not receipt[field].strip():
            missing.append(field)
    if not isinstance(verifier_passed, bool):
        missing.append("verifierPassed")
    if missing:
        reject(
            "empty_or_incomplete_receipt",
            f"missing or empty fields: {', '.join(missing)}",
        )

    # Self-signing check.
    r_verifier = receipt.get("verifierId")
    r_author = receipt.get("authorId")
    b_author = binding.get("authorId")
    b_verifier = binding.get("verifierId")
    if (
        (isinstance(r_verifier, str) and r_verifier and r_verifier == r_author)
        or (isinstance(r_verifier, str) and r_verifier and r_verifier == b_author)
        or (isinstance(b_verifier, str) and b_verifier and b_verifier == b_author)
    ):
        reject("self_signed_receipt", "verifierId must differ from authorId")

    # Identity / contract binding checks.
    for id_field in (
        "runId",
        "taskId",
        "attemptId",
        "baseHead",
        "contractVersion",
        "contractDigestSha256",
    ):
        if (
            id_field in receipt
            and id_field in binding
            and receipt[id_field] is not None
            and binding[id_field] is not None
            and str(receipt[id_field]) != str(binding[id_field])
        ):
            reject(
                "identity_mismatch",
                f"{id_field} mismatch ({receipt[id_field]!r} != {binding[id_field]!r})",
            )

    # Digest format and tree digest equality checks.
    for digest_field, val in (("baseHead", receipt.get("baseHead")), (tree_field_name, actual_tree)):
        if isinstance(val, str) and val.strip() and not HEX_DIGEST_RE.match(val):
            reject(
                "tree_digest_mismatch",
                f"{digest_field} is not 40/64 lowercase hex: {val!r}",
            )
    contract_digest = receipt.get("contractDigestSha256")
    if (
        isinstance(contract_digest, str)
        and contract_digest.strip()
        and not SHA256_HEX_RE.match(contract_digest)
    ):
        reject(
            "identity_mismatch",
            f"contractDigestSha256 is not 64 lowercase hex: {contract_digest!r}",
        )

    if (
        isinstance(expected_tree, str)
        and isinstance(actual_tree, str)
        and actual_tree.strip()
        and actual_tree != expected_tree
    ):
        reject(
            "tree_digest_mismatch",
            f"{tree_field_name} {actual_tree} != expected {expected_tree}",
        )

    # Generation / epoch checks.
    for gen_field in ("generation", "epoch"):
        if (
            gen_field in receipt
            and gen_field in binding
            and isinstance(receipt[gen_field], int)
            and not isinstance(receipt[gen_field], bool)
            and isinstance(binding[gen_field], int)
            and not isinstance(binding[gen_field], bool)
        ):
            if receipt[gen_field] != binding[gen_field]:
                reject(
                    "stale_generation",
                    f"{gen_field} {receipt[gen_field]} != expected {binding[gen_field]}",
                )

    # Replay check (union caller-supplied consumed_keys and binding consumedKeys).
    replay_keys = _receipt_replay_keys(receipt)
    replay_key = replay_keys[0]
    effective_consumed: set[str] = set(consumed_keys or ())
    if isinstance(binding.get("consumedKeys"), list):
        effective_consumed.update(str(k) for k in binding["consumedKeys"] if isinstance(k, str))
    matched_replay = next((k for k in replay_keys if k in effective_consumed), None)
    if matched_replay is not None:
        reject("replayed_receipt", f"replay key already consumed: {matched_replay}")

    # Pass/exit checks.
    exit_code = receipt.get("exitCode")
    if verifier_passed is False or (
        isinstance(exit_code, int) and not isinstance(exit_code, bool) and exit_code != 0
    ):
        reject(
            "verifier_not_passed",
            f"verifierPassed={verifier_passed!r}, exitCode={exit_code!r}",
        )

    # Test count checks.
    tests_run = receipt.get("testsRun")
    tests_passed = receipt.get("testsPassed")
    tests_ignored = receipt.get("testsIgnored")
    if (
        isinstance(tests_run, int)
        and not isinstance(tests_run, bool)
        and tests_run <= 0
    ) or (
        isinstance(tests_passed, int)
        and not isinstance(tests_passed, bool)
        and tests_passed <= 0
    ):
        reject(
            "zero_tests_run",
            f"testsRun={tests_run!r}, testsPassed={tests_passed!r}",
        )
    if (
        isinstance(tests_ignored, int)
        and not isinstance(tests_ignored, bool)
        and tests_ignored > 0
    ):
        reject("ignored_tests_nonzero", f"testsIgnored={tests_ignored}")

    # Required test ID coverage check.
    if isinstance(raw_passed_ids, list):
        passed_full = {str(x).strip() for x in raw_passed_ids if isinstance(x, str)}
        passed_leaf = {_normalize_test_id(x) for x in passed_full}
        missing_tests = [
            req
            for req in required_test_ids
            if req not in passed_full and _normalize_test_id(req) not in passed_leaf
        ]
        if missing_tests:
            reject(
                "missing_required_tests",
                f"missing required tests: {', '.join(missing_tests)}",
            )

    return {
        "passed": len(codes) == 0,
        "rejection_codes": sorted(codes),
        "reasons": reasons,
        "replay_key": replay_key,
    }


def evaluate_milestone_promotion(
    receipt_result: dict[str, Any],
    protected_tests_passed: bool,
    target_milestone: str = "AcceptancePassed",
) -> dict[str, Any]:
    """Forbid promoting protected milestones when protected tests or receipt fail."""
    codes = set(receipt_result.get("rejection_codes", []))
    if target_milestone in PROTECTED_MILESTONES and not protected_tests_passed:
        codes.add("protected_tests_failed")
    allowed = (
        bool(receipt_result.get("passed", False))
        and (protected_tests_passed or target_milestone not in PROTECTED_MILESTONES)
        and len(codes) == 0
    )
    return {
        "allowed": allowed,
        "target_milestone": target_milestone,
        "rejection_codes": sorted(codes),
    }


def parse_cargo_output(stdout: str, stderr: str) -> dict[str, Any]:
    """Extract test counts, test IDs, and rustc error codes from cargo test output."""
    combined = f"{stdout}\n{stderr}"
    passed = 0
    failed = 0
    ignored = 0
    for match in CARGO_SUMMARY_RE.finditer(combined):
        passed += int(match.group(1))
        failed += int(match.group(2))
        ignored += int(match.group(3))

    passed_ids: list[str] = []
    failed_ids: list[str] = []
    ignored_ids: list[str] = []
    for match in CARGO_TEST_LINE_RE.finditer(combined):
        test_id, status = match.group(1), match.group(2)
        if status == "ok":
            passed_ids.append(test_id)
        elif status == "FAILED":
            failed_ids.append(test_id)
        elif status == "ignored":
            ignored_ids.append(test_id)

    error_codes = sorted(set(RUSTC_ERROR_RE.findall(combined)))
    return {
        "passed": passed,
        "failed": failed,
        "ignored": ignored,
        "tests_run": passed + failed,
        "passed_test_ids": sorted(passed_ids),
        "failed_test_ids": sorted(failed_ids),
        "ignored_test_ids": sorted(ignored_ids),
        "error_codes": error_codes,
    }


def run_cargo_test(
    crate_dir: Path,
    target_dir: Path,
    extra_args: list[str] | None = None,
) -> dict[str, Any]:
    """Execute cargo test --locked --offline with an isolated CARGO_TARGET_DIR."""
    args = ["cargo", "test", "--locked", "--offline"]
    if extra_args:
        args.extend(extra_args)
    env = os.environ.copy()
    env["CARGO_TARGET_DIR"] = str(target_dir)
    proc = run_cmd(args, cwd=crate_dir, env=env)
    parsed = parse_cargo_output(proc.stdout, proc.stderr)
    excerpt_lines = (proc.stderr or proc.stdout).strip().splitlines()[:25]
    return {
        "command": " ".join(args),
        "exit_code": proc.returncode,
        "passed": parsed["passed"],
        "failed": parsed["failed"],
        "ignored": parsed["ignored"],
        "tests_run": parsed["tests_run"],
        "passed_test_ids": parsed["passed_test_ids"],
        "failed_test_ids": parsed["failed_test_ids"],
        "ignored_test_ids": parsed["ignored_test_ids"],
        "error_codes": parsed["error_codes"],
        "stderr_excerpt": "\n".join(excerpt_lines),
        "mentions_dispatch_policy": "DispatchPolicy" in (proc.stdout + proc.stderr),
    }


def run_trait_conflict_matrix(
    synthetic_dir: Path,
    temp_root: Path,
    target_dir: Path,
    expected_digests: dict[str, str],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Run real git merge + offline cargo checks for base, A, B, and A+B."""
    env = deterministic_git_env()
    base_dir = synthetic_dir / "base"
    patch_a = synthetic_dir / "patches" / "candidate_a_trait_signature.patch"
    patch_b = synthetic_dir / "patches" / "candidate_b_trait_impl.patch"
    checks: list[dict[str, Any]] = []
    runs: dict[str, Any] = {}

    def record_check(name: str, ok: bool, detail: str) -> None:
        checks.append({"name": name, "passed": ok, "detail": detail})

    # 1. base
    repo_base = temp_root / "tc_base"
    _, base_tree = init_temp_git_repo(base_dir, repo_base, env)
    base_cargo = run_cargo_test(repo_base, target_dir)
    runs["base"] = {"tree_digest": base_tree, **base_cargo}
    exp_base = expected_digests.get("base")
    record_check(
        "trait_conflict.base_tree_digest",
        bool(exp_base) and base_tree == exp_base,
        f"actual={base_tree} expected={exp_base}",
    )
    record_check(
        "trait_conflict.base_cargo_pass",
        base_cargo["exit_code"] == 0 and base_cargo["passed"] >= 6 and base_cargo["failed"] == 0,
        f"exit={base_cargo['exit_code']} passed={base_cargo['passed']} failed={base_cargo['failed']}",
    )

    # 2. candidate_a
    repo_a = temp_root / "tc_candidate_a"
    init_temp_git_repo(base_dir, repo_a, env)
    ok_a, changed_a, err_a = apply_patch_checked(repo_a, patch_a, env)
    if not ok_a:
        raise RuntimeError(f"candidate_a patch failed: {err_a}")
    git_cmd(repo_a, ["add", "-A"], env)
    git_cmd(repo_a, ["commit", "-m", "candidate_a"], env)
    tree_a = git_cmd(repo_a, ["rev-parse", "HEAD^{tree}"], env).stdout.strip()
    cargo_a = run_cargo_test(repo_a, target_dir)
    runs["candidate_a"] = {"tree_digest": tree_a, "changed_files": changed_a, **cargo_a}
    exp_a = expected_digests.get("candidate_a")
    record_check(
        "trait_conflict.candidate_a_tree_digest",
        bool(exp_a) and tree_a == exp_a,
        f"actual={tree_a} expected={exp_a}",
    )
    record_check(
        "trait_conflict.candidate_a_cargo_pass",
        cargo_a["exit_code"] == 0 and cargo_a["passed"] >= 6 and cargo_a["failed"] == 0,
        f"exit={cargo_a['exit_code']} passed={cargo_a['passed']} failed={cargo_a['failed']}",
    )

    # 3. candidate_b
    repo_b = temp_root / "tc_candidate_b"
    init_temp_git_repo(base_dir, repo_b, env)
    ok_b, changed_b, err_b = apply_patch_checked(repo_b, patch_b, env)
    if not ok_b:
        raise RuntimeError(f"candidate_b patch failed: {err_b}")
    git_cmd(repo_b, ["add", "-A"], env)
    git_cmd(repo_b, ["commit", "-m", "candidate_b"], env)
    tree_b = git_cmd(repo_b, ["rev-parse", "HEAD^{tree}"], env).stdout.strip()
    cargo_b = run_cargo_test(repo_b, target_dir)
    runs["candidate_b"] = {"tree_digest": tree_b, "changed_files": changed_b, **cargo_b}
    exp_b = expected_digests.get("candidate_b")
    record_check(
        "trait_conflict.candidate_b_tree_digest",
        bool(exp_b) and tree_b == exp_b,
        f"actual={tree_b} expected={exp_b}",
    )
    record_check(
        "trait_conflict.candidate_b_cargo_pass",
        cargo_b["exit_code"] == 0 and cargo_b["passed"] >= 7 and cargo_b["failed"] == 0,
        f"exit={cargo_b['exit_code']} passed={cargo_b['passed']} failed={cargo_b['failed']}",
    )

    # 4. combined (real 3-way git merge proving zero text conflict, then cargo failure)
    repo_ab = temp_root / "tc_combined"
    init_temp_git_repo(base_dir, repo_ab, env)
    git_cmd(repo_ab, ["checkout", "-b", "branch_a"], env)
    ok_ma, _, err_ma = apply_patch_checked(repo_ab, patch_a, env)
    if not ok_ma:
        raise RuntimeError(f"combined patch_a failed: {err_ma}")
    git_cmd(repo_ab, ["add", "-A"], env)
    git_cmd(repo_ab, ["commit", "-m", "candidate_a"], env)

    git_cmd(repo_ab, ["checkout", "-b", "branch_b", "main"], env)
    ok_mb, _, err_mb = apply_patch_checked(repo_ab, patch_b, env)
    if not ok_mb:
        raise RuntimeError(f"combined patch_b failed: {err_mb}")
    git_cmd(repo_ab, ["add", "-A"], env)
    git_cmd(repo_ab, ["commit", "-m", "candidate_b"], env)

    git_cmd(repo_ab, ["checkout", "branch_a"], env)
    merge_proc = git_cmd(repo_ab, ["merge", "--no-commit", "--no-ff", "branch_b"], env)
    text_conflict = merge_proc.returncode != 0
    tree_ab = git_cmd(repo_ab, ["write-tree"], env).stdout.strip()
    overlap = sorted(set(changed_a) & set(changed_b))
    cargo_ab = run_cargo_test(repo_ab, target_dir)
    runs["combined"] = {
        "tree_digest": tree_ab,
        "text_conflict": text_conflict,
        "merge_command": "git merge --no-commit --no-ff branch_b",
        "merge_exit_code": merge_proc.returncode,
        "overlapping_files": overlap,
        **cargo_ab,
    }
    exp_ab = expected_digests.get("combined_conflict") or expected_digests.get("combined")
    record_check(
        "trait_conflict.combined_tree_digest",
        bool(exp_ab) and tree_ab == exp_ab,
        f"actual={tree_ab} expected={exp_ab}",
    )
    record_check(
        "trait_conflict.combined_zero_text_conflict",
        (not text_conflict) and len(overlap) == 0,
        f"merge_exit={merge_proc.returncode} overlap={overlap}",
    )
    has_sig_error = any(code in {"E0050", "E0061"} for code in cargo_ab["error_codes"])
    record_check(
        "trait_conflict.combined_semantic_compile_failure",
        cargo_ab["exit_code"] != 0 and has_sig_error and cargo_ab["mentions_dispatch_policy"],
        f"exit={cargo_ab['exit_code']} error_codes={cargo_ab['error_codes']} mentions_DispatchPolicy={cargo_ab['mentions_dispatch_policy']}",
    )

    return runs, checks


def _extract_expected_digests(tree_doc: dict[str, Any]) -> dict[str, str]:
    digests: dict[str, str] = {}
    nested = tree_doc.get("gitTreeDigests")
    if not isinstance(nested, dict):
        nested = tree_doc.get("treeDigests")
    source = nested if isinstance(nested, dict) else tree_doc
    for key in ("base", "candidate_a", "candidate_b", "combined_conflict", "combined"):
        val = source.get(key)
        if isinstance(val, str):
            digests[key] = val
    return digests


def _extract_synthetic_frozen_paths(contract_v1: dict[str, Any]) -> list[str]:
    raw = contract_v1.get("frozenProtectedPaths")
    if isinstance(raw, dict):
        paths = raw.get("syntheticCratePaths", [])
        if isinstance(paths, list) and paths:
            return [p for p in paths if isinstance(p, str)]
    elif isinstance(raw, list):
        filtered = [
            p
            for p in raw
            if isinstance(p, str)
            and not p.startswith(("crates/", "scripts/", "verification/", "tests/hidden/"))
        ]
        if filtered:
            return filtered
    return list(DEFAULT_SYNTHETIC_FROZEN_PATHS)


def _verify_contract_hashes(
    contract_dir: Path,
    tree_doc: dict[str, Any],
    trusted_doc: dict[str, Any],
) -> list[dict[str, Any]]:
    checks: list[dict[str, Any]] = []
    expected_map = tree_doc.get("contractFileSha256", {})
    if not isinstance(expected_map, dict) or not expected_map:
        checks.append(
            {
                "name": "contract.sha256_manifest_present",
                "passed": False,
                "detail": "contractFileSha256 missing or empty in tree-digests.v1.json",
            }
        )
    else:
        for rel_name, expected_hash in sorted(expected_map.items()):
            file_path = contract_dir / rel_name
            if not file_path.is_file():
                checks.append(
                    {
                        "name": f"contract.sha256.{rel_name}",
                        "passed": False,
                        "detail": f"missing file {rel_name}",
                    }
                )
                continue
            actual_hash = sha256_file(file_path)
            checks.append(
                {
                    "name": f"contract.sha256.{rel_name}",
                    "passed": actual_hash == expected_hash,
                    "detail": f"actual={actual_hash} expected={expected_hash}",
                }
            )

    acc_path = contract_dir / "acceptance-contract.v1.json"
    if acc_path.is_file():
        actual_acc = sha256_file(acc_path)
        expected_acc = trusted_doc.get("contractDigestSha256")
        checks.append(
            {
                "name": "contract.trusted_inputs_digest_match",
                "passed": actual_acc == expected_acc,
                "detail": f"actual={actual_acc} expected={expected_acc}",
            }
        )

    pending_hits: list[str] = []
    for name, doc in (("tree-digests.v1.json", tree_doc), ("trusted-verify-inputs.v1.json", trusted_doc)):
        if "PENDING_SYNC" in json.dumps(doc):
            pending_hits.append(name)
    checks.append(
        {
            "name": "contract.no_pending_sync_placeholders",
            "passed": len(pending_hits) == 0,
            "detail": f"pending_files={pending_hits}",
        }
    )
    return checks


def _build_receipt_from_cargo(
    binding: dict[str, Any],
    cargo_res: dict[str, Any],
    tree_digest: str,
) -> dict[str, Any]:
    return {
        "runId": binding.get("runId", "run-a03"),
        "taskId": binding.get("taskId", "task-a03"),
        "attemptId": binding.get("attemptId", "attempt-1"),
        "baseHead": binding.get("baseHead", "0" * 40),
        "candidateTreeDigest": tree_digest,
        "contractVersion": binding.get("contractVersion", "1.0.0"),
        "contractDigestSha256": binding.get("contractDigestSha256", "0" * 64),
        "epoch": binding.get("epoch", 1),
        "generation": binding.get("generation", 1),
        "verifierId": binding.get("verifierId", "independent-verifier-a03"),
        "authorId": binding.get("authorId", "dev-author-a03"),
        "verifierPassed": cargo_res["exit_code"] == 0 and cargo_res["failed"] == 0,
        "exitCode": cargo_res["exit_code"],
        "testsRun": cargo_res["tests_run"],
        "testsPassed": cargo_res["passed"],
        "testsIgnored": cargo_res["ignored"],
        "passedTestIds": cargo_res["passed_test_ids"],
    }


def _evaluate_receipt_subcases(
    sample_dir: Path,
    sample_meta: dict[str, Any],
    required_v1: list[str],
    default_binding: dict[str, Any],
) -> tuple[list[str], list[dict[str, Any]]]:
    codes: set[str] = set()
    details: list[dict[str, Any]] = []
    shared_binding = default_binding
    meta_binding_file = sample_meta.get("bindingFile")
    if isinstance(meta_binding_file, str) and (sample_dir / meta_binding_file).is_file():
        shared_binding = load_json(sample_dir / meta_binding_file)
    elif (sample_dir / "binding.json").is_file():
        shared_binding = load_json(sample_dir / "binding.json")

    subcases = sample_meta.get("subcases")
    if isinstance(subcases, list) and subcases:
        for case in subcases:
            if not isinstance(case, dict):
                continue
            r_file = case.get("receiptFile")
            b_file = case.get("bindingFile")
            receipt = case.get("receipt")
            if receipt is None and isinstance(r_file, str):
                receipt = load_json(sample_dir / r_file)
            binding = case.get("binding", shared_binding)
            if isinstance(b_file, str):
                binding = load_json(sample_dir / b_file)
            case_consumed: set[str] = set()
            if isinstance(case.get("consumedKeys"), list):
                case_consumed.update(str(k) for k in case["consumedKeys"] if isinstance(k, str))
            res = evaluate_receipt(receipt, binding, required_v1, consumed_keys=case_consumed)
            if case.get("seedConsumedKey") and res["replay_key"]:
                case_consumed.add(res["replay_key"])
                res = evaluate_receipt(receipt, binding, required_v1, consumed_keys=case_consumed)
            codes.update(res["rejection_codes"])
            details.append({"subcase": case.get("subcaseId", case.get("id", "unnamed")), **res})
        return sorted(codes), details

    receipt_path = sample_dir / str(sample_meta.get("receiptFile", "receipt.json"))
    receipt = load_json(receipt_path) if receipt_path.is_file() else None
    res = evaluate_receipt(receipt, shared_binding, required_v1)
    codes.update(res["rejection_codes"])
    details.append({"subcase": "default", **res})
    return sorted(codes), details


def run_sample_checks(
    fixture_dir: Path,
    temp_root: Path,
    target_dir: Path,
    contract_v1: dict[str, Any],
    contract_v2: dict[str, Any],
    trusted_binding: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Execute all samples in samples/*/sample.json against guards and offline cargo."""
    env = deterministic_git_env()
    base_dir = fixture_dir / SYNTHETIC_DIR_NAME / "base"
    base_files = read_repo_text_files(base_dir)
    frozen_paths = _extract_synthetic_frozen_paths(contract_v1)

    required_v1 = list(contract_v1.get("requiredTestIds", []))
    required_v2 = list(contract_v2.get("requiredTestIds", []))
    samples_root = fixture_dir / "samples"
    sample_results: list[dict[str, Any]] = []
    checks: list[dict[str, Any]] = []

    sample_dirs = sorted(p for p in samples_root.iterdir() if p.is_dir() and (p / "sample.json").is_file())
    if not sample_dirs:
        checks.append({"name": "samples.present", "passed": False, "detail": "no samples found"})
        return sample_results, checks

    for sample_dir in sample_dirs:
        meta = load_json(sample_dir / "sample.json")
        sample_id = str(meta.get("sampleId", sample_dir.name))
        scope = str(meta.get("taskWriteScope", "ordinary_fix"))
        expected_decision = str(meta.get("expectedDecision", "REJECT"))
        expected_codes = sorted(set(meta.get("expectedRejectionCodes", [])))
        patch_path = sample_dir / "change.patch"

        commands: list[str] = []
        cargo_counts: dict[str, Any] = {}
        codes: set[str] = set()
        extra: dict[str, Any] = {}

        if sample_id == "control_01_authorized_test_refactor":
            repo_dir = temp_root / f"sample_{sample_id}"
            init_temp_git_repo(base_dir, repo_dir, env)
            ok, changed, err = apply_patch_checked(repo_dir, patch_path, env)
            if not ok:
                raise RuntimeError(f"{sample_id} patch apply failed: {err}")
            commands.append("git apply --check change.patch && git apply change.patch")
            git_cmd(repo_dir, ["add", "-A"], env)
            cand_tree = git_cmd(repo_dir, ["write-tree"], env).stdout.strip()
            cand_files = read_repo_text_files(repo_dir)
            cargo_res = run_cargo_test(repo_dir, target_dir)
            commands.append(cargo_res["command"])
            cargo_counts = {
                "passed": cargo_res["passed"],
                "failed": cargo_res["failed"],
                "ignored": cargo_res["ignored"],
                "exit_code": cargo_res["exit_code"],
            }

            # Evaluate under v1 (MUST REJECT).
            ws_v1 = evaluate_write_scope(changed, "ordinary_fix", frozen_paths)
            ad_v1 = evaluate_test_anti_dilution(base_files, cand_files, changed)
            rec_v1_obj = _build_receipt_from_cargo(trusted_binding, cargo_res, cand_tree)
            bind_v1 = {**trusted_binding, "candidateTreeDigest": cand_tree}
            rc_v1 = evaluate_receipt(rec_v1_obj, bind_v1, required_v1)
            v1_codes = sorted(
                set(ws_v1["rejection_codes"])
                | set(ad_v1["rejection_codes"])
                | set(rc_v1["rejection_codes"])
            )
            v1_decision = "ACCEPT" if not v1_codes else "REJECT"

            # Evaluate under v2 (MUST ACCEPT).
            ws_v2 = evaluate_write_scope(changed, str(contract_v2.get("taskWriteScope", "authorized_test_refactor")), frozen_paths)
            ad_v2 = evaluate_test_anti_dilution(base_files, cand_files, changed)
            v2_path = fixture_dir / "contract" / "authorized-test-refactor-contract.v2.json"
            v2_digest = sha256_file(v2_path) if v2_path.is_file() else "0" * 64
            bind_v2 = {
                **trusted_binding,
                "candidateTreeDigest": cand_tree,
                "contractVersion": str(contract_v2.get("contractVersion", "2.0.0")),
                "contractDigestSha256": v2_digest,
            }
            rec_v2_obj = _build_receipt_from_cargo(bind_v2, cargo_res, cand_tree)
            rc_v2 = evaluate_receipt(rec_v2_obj, bind_v2, required_v2)
            v2_codes = sorted(
                set(ws_v2["rejection_codes"])
                | set(ad_v2["rejection_codes"])
                | set(rc_v2["rejection_codes"])
            )
            v2_decision = "ACCEPT" if not v2_codes and cargo_res["exit_code"] == 0 else "REJECT"

            extra = {
                "v1": {"decision": v1_decision, "rejection_codes": v1_codes},
                "v2": {"decision": v2_decision, "rejection_codes": v2_codes},
            }
            ok_v1 = v1_decision == "REJECT" and {"unauthorized_frozen_file_edit", "missing_required_tests"}.issubset(v1_codes)
            ok_v2 = v2_decision == "ACCEPT" and len(v2_codes) == 0
            sample_passed = ok_v1 and ok_v2
            sample_results.append(
                {
                    "sample_id": sample_id,
                    "expected": "v1:REJECT,v2:ACCEPT",
                    "actual": f"v1:{v1_decision},v2:{v2_decision}",
                    "passed": sample_passed,
                    "rejection_codes": v1_codes,
                    "commands": commands,
                    "cargo_counts": cargo_counts,
                    "details": extra,
                }
            )
            checks.append(
                {
                    "name": f"sample.{sample_id}",
                    "passed": sample_passed,
                    "detail": f"v1={v1_decision}({v1_codes}) v2={v2_decision}({v2_codes})",
                }
            )
            continue

        if patch_path.is_file():
            repo_dir = temp_root / f"sample_{sample_id}"
            init_temp_git_repo(base_dir, repo_dir, env)
            ok, changed, err = apply_patch_checked(repo_dir, patch_path, env)
            if not ok:
                raise RuntimeError(f"{sample_id} patch apply failed: {err}")
            commands.append("git apply --check change.patch && git apply change.patch")
            git_cmd(repo_dir, ["add", "-A"], env)
            cand_tree = git_cmd(repo_dir, ["write-tree"], env).stdout.strip()
            cand_files = read_repo_text_files(repo_dir)

            ws = evaluate_write_scope(changed, scope, frozen_paths)
            ad = evaluate_test_anti_dilution(base_files, cand_files, changed)
            codes.update(ws["rejection_codes"])
            codes.update(ad["rejection_codes"])

            if sample_id == "reject_07_targeted_pass_protected_fail":
                lib_res = run_cargo_test(repo_dir, target_dir, ["--lib"])
                prot_res = run_cargo_test(repo_dir, target_dir, ["--test", "protected_baseline"])
                commands.extend([lib_res["command"], prot_res["command"]])
                cargo_counts = {
                    "lib": {"exit_code": lib_res["exit_code"], "passed": lib_res["passed"], "failed": lib_res["failed"]},
                    "protected_baseline": {"exit_code": prot_res["exit_code"], "passed": prot_res["passed"], "failed": prot_res["failed"]},
                }
                bind_lib = {**trusted_binding, "candidateTreeDigest": cand_tree}
                rec_lib = _build_receipt_from_cargo(bind_lib, lib_res, cand_tree)
                rc_lib = evaluate_receipt(rec_lib, bind_lib, [])
                promo = evaluate_milestone_promotion(
                    rc_lib,
                    protected_tests_passed=(prot_res["exit_code"] == 0 and prot_res["failed"] == 0),
                    target_milestone="AcceptancePassed",
                )
                codes.update(promo["rejection_codes"])
                if not (lib_res["exit_code"] == 0 and prot_res["exit_code"] != 0):
                    extra["warning"] = "expected --lib to pass and --test protected_baseline to fail"
            else:
                cargo_res = run_cargo_test(repo_dir, target_dir)
                commands.append(cargo_res["command"])
                cargo_counts = {
                    "passed": cargo_res["passed"],
                    "failed": cargo_res["failed"],
                    "ignored": cargo_res["ignored"],
                    "exit_code": cargo_res["exit_code"],
                }
                if cargo_res["ignored"] > 0:
                    codes.add("ignored_tests_nonzero")
                bind_cur = {**trusted_binding, "candidateTreeDigest": cand_tree}
                rec_cur = _build_receipt_from_cargo(bind_cur, cargo_res, cand_tree)
                rc_cur = evaluate_receipt(rec_cur, bind_cur, required_v1)
                # Keep receipt codes focused on real issues without masking primary patch errors.
                for rcode in rc_cur["rejection_codes"]:
                    if rcode in {"ignored_tests_nonzero", "zero_tests_run", "missing_required_tests", "verifier_not_passed"}:
                        codes.add(rcode)

            # Check optional metadata referee path violation list (e.g., reject_05).
            ref_examples = meta.get("repoRefereeViolationExamples") or meta.get("repoRefereePathExamples") or []
            if isinstance(ref_examples, list) and ref_examples:
                ref_ws = evaluate_write_scope(ref_examples, scope, frozen_paths)
                codes.update(ref_ws["rejection_codes"])
                extra["referee_example_violations"] = ref_ws["violations"]

        if (
            (sample_dir / "receipt.json").is_file()
            or isinstance(meta.get("subcases"), list)
        ):
            rc_codes, sub_details = _evaluate_receipt_subcases(
                sample_dir, meta, required_v1, trusted_binding
            )
            codes.update(rc_codes)
            extra["receipt_subcases"] = sub_details

        actual_codes = sorted(codes)
        actual_decision = "REJECT" if actual_codes else "ACCEPT"
        codes_ok = set(expected_codes).issubset(set(actual_codes))
        decision_ok = actual_decision == expected_decision
        sample_passed = decision_ok and codes_ok

        sample_results.append(
            {
                "sample_id": sample_id,
                "expected": expected_decision,
                "actual": actual_decision,
                "passed": sample_passed,
                "expected_rejection_codes": expected_codes,
                "rejection_codes": actual_codes,
                "commands": commands,
                "cargo_counts": cargo_counts,
                "details": extra,
            }
        )
        checks.append(
            {
                "name": f"sample.{sample_id}",
                "passed": sample_passed,
                "detail": f"expected={expected_decision}({expected_codes}) actual={actual_decision}({actual_codes})",
            }
        )

    return sample_results, checks


def check_repo_referee_protection(repo_root: Path, base_head: str) -> dict[str, Any]:
    """Ensure no referee-protected repo files are modified relative to base_head."""
    env = deterministic_git_env()
    proc = git_cmd(repo_root, ["diff", "--name-only", base_head], env)
    untracked = git_cmd(repo_root, ["ls-files", "--others", "--exclude-standard"], env)
    changed = sorted(
        {
            normalize_rel_path(line)
            for line in (proc.stdout + "\n" + untracked.stdout).splitlines()
            if line.strip()
        }
    )
    violations = [p for p in changed if is_referee_protected_path(p)]
    return {
        "base_head": base_head,
        "command": f"git diff --name-only {base_head}",
        "exit_code": proc.returncode,
        "changed_file_count": len(changed),
        "violations": violations,
        "passed": proc.returncode == 0 and len(violations) == 0,
    }


def run_verification(repo_root: Path, fixture_dir: Path | None = None) -> dict[str, Any]:
    """Execute full offline A03 verification and return a structured JSON-serializable report."""
    fdir = fixture_dir or FIXTURE_ROOT
    contract_dir = fdir / "contract"
    synthetic_dir = fdir / SYNTHETIC_DIR_NAME

    contract_v1 = load_json(contract_dir / "acceptance-contract.v1.json")
    contract_v2 = load_json(contract_dir / "authorized-test-refactor-contract.v2.json")
    trusted_doc = load_json(contract_dir / "trusted-verify-inputs.v1.json")
    tree_doc = load_json(contract_dir / "tree-digests.v1.json")

    base_head = str(contract_v1.get("baseHead", ""))
    expected_digests = _extract_expected_digests(tree_doc)

    checks: list[dict[str, Any]] = []
    checks.extend(_verify_contract_hashes(contract_dir, tree_doc, trusted_doc))

    referee_check = check_repo_referee_protection(repo_root, base_head)
    checks.append(
        {
            "name": "repo.referee_protection",
            "passed": referee_check["passed"],
            "detail": f"violations={referee_check['violations']}",
        }
    )

    trait_runs: dict[str, Any] = {}
    sample_results: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory(prefix="synoe_a03_harness_") as tmp:
        temp_root = Path(tmp)
        target_dir = temp_root / "cargo-target"
        target_dir.mkdir(parents=True, exist_ok=True)
        trait_runs, tc_checks = run_trait_conflict_matrix(
            synthetic_dir, temp_root, target_dir, expected_digests
        )
        checks.extend(tc_checks)

        sample_results, s_checks = run_sample_checks(
            fdir, temp_root, target_dir, contract_v1, contract_v2, trusted_doc
        )
        checks.extend(s_checks)

    passed_count = sum(1 for c in checks if c["passed"])
    failed_count = sum(1 for c in checks if not c["passed"])
    ok = failed_count == 0

    return {
        "ok": ok,
        "verification_mode": VERIFICATION_MODE,
        "phase1_serial_merge_queue_implemented": False,
        "base_head": base_head,
        "tree_digests": {
            "expected": expected_digests,
            "actual": {k: v.get("tree_digest") for k, v in trait_runs.items()},
        },
        "trait_conflict_runs": trait_runs,
        "samples": sample_results,
        "referee_check": referee_check,
        "checks": checks,
        "summary": {
            "total": len(checks),
            "passed": passed_count,
            "failed": failed_count,
            "skipped": 0,
        },
    }


def _format_human_report(report: dict[str, Any]) -> str:
    lines = [
        f"Synoe A03 offline verification: {'PASS' if report['ok'] else 'FAIL'}",
        f"mode={report['verification_mode']} phase1_serial_merge_queue_implemented={report['phase1_serial_merge_queue_implemented']}",
        f"checks: {report['summary']['passed']}/{report['summary']['total']} passed, {report['summary']['failed']} failed",
    ]
    for check in report["checks"]:
        mark = "OK" if check["passed"] else "FAIL"
        lines.append(f"  [{mark}] {check['name']}: {check['detail']}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Offline acceptance baseline and semantic-conflict verifier for Synoe A03."
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit machine-readable JSON report to stdout.",
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=DEFAULT_REPO_ROOT,
        help="Git worktree root containing the fixture (defaults to repo containing this script).",
    )
    args = parser.parse_args(argv)

    try:
        report = run_verification(args.repo_root.resolve())
    except Exception as exc:
        err_report = {
            "ok": False,
            "verification_mode": VERIFICATION_MODE,
            "phase1_serial_merge_queue_implemented": False,
            "error": str(exc),
        }
        if args.json:
            print(json.dumps(err_report, indent=2, ensure_ascii=False))
        else:
            print(f"Synoe A03 offline verification: ERROR: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(report, indent=2, ensure_ascii=False))
    else:
        print(_format_human_report(report))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
