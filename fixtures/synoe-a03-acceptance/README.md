# Synoe V1.1.2 Task A03 — Acceptance Baseline & Conflict Samples (Phase 0D)

This directory contains the self-contained, **offline-only** acceptance baseline, contract definitions, synthetic semantic-conflict fixture, and rejection/control samples for **Synoe V1.1.2 task A03 (Phase 0D)**.

> **Important boundary:** The **Phase 1 serial merge queue is NOT implemented** in this fixture (`phase1SerialMergeQueueImplemented: false`). This fixture only provides deterministic contracts, negative/control samples, and offline verification evidence.

## Scope & Clause Mapping

- **Clauses covered:** `12.1`, `12.2`, `12.3`, `12.4`, `12.5`, `14.7`, `19.3`, `U06`, `L04`
- **U06 (Test Anti-Dilution & Frozen Files):**
  - `reject_01_weakened_inline_assertion`: catches deleted inline `#[cfg(test)]` assertion even when `cargo test` exits `0`.
  - `reject_05_unauthorized_lockfile_edit`: rejects edits to `Cargo.lock` under `ordinary_fix` scope and enumerates repo referee-protected paths.
  - `control_01_authorized_test_refactor`: proves a protected test rename fails under `contract v1.0.0` (`unauthorized_frozen_file_edit`, `missing_required_tests`) and succeeds under independently approved `contract v2.0.0` with non-decreasing assertions.
- **L04 (Tree Binding, Anti-Replay & Protected Test Gate):**
  - `reject_06_stale_tree_reuse`: rejects reusing an old-tree receipt (`T1` vs `T2`), stale generation, and replayed already-consumed receipt IDs.
  - `reject_07_targeted_pass_protected_fail`: demonstrates `--lib` targeted pass (3/3) while frozen `--test protected_baseline` fails, forbidding promotion to `AcceptancePassed`, `Delivered`, or `ArtifactExported`.
- **§19.3 / §12.1 Receipt & Skip-Marker Guards:**
  - `reject_02_added_ignore_marker`: rejects added `#[ignore]` (`skip_marker_added`, `ignored_tests_nonzero`).
  - `reject_03_zero_tests_run`: rejects `passed: true, exitCode: 0, testsRun: 0` (`zero_tests_run`, `missing_required_tests`).
  - `reject_04_empty_or_forged_receipt`: rejects empty/incomplete receipts and self-signed receipts (`verifierId == authorId`).

## Read-Only Referee Boundary

This fixture does **not** modify any `crates/` files, root `Cargo.toml`/`Cargo.lock`, or any repository referee/hidden-test blacklist paths. Protected paths recorded in `contract/acceptance-contract.v1.json` are copied read-only from `docs/REPO_MAP.md` and `crates/axon-pool-worktree/src/file_budget.rs`.

## Layout

- `contract/`:
  - `acceptance-contract.v1.json` — baseline contract (`1.0.0`), scopes, milestones, frozen paths, offline policy
  - `required-tests.v1.json` — 6 required baseline tests across `--lib` (3) and `--test protected_baseline` (3) with exact assertion baselines (14 total)
  - `authorized-test-refactor-contract.v2.json` — approved `2.0.0` contract for `control_01_authorized_test_refactor`
  - `trusted-verify-inputs.v1.json` — verifier binding (`verifierId != authorId`), SHA-256 contract digest, tree digest lock
  - `tree-digests.v1.json` — exact `git rev-parse HEAD^{tree}` digests for `base`, `candidate_a`, `candidate_b`, `combined_conflict`, plus contract file SHA-256 hashes
- `samples/`: 8 structured sample directories (`reject_01`..`reject_07`, `control_01`), all using LF line endings
- `synthetic-trait-conflict/`: isolated Rust crate `synoe-conflict-sample` (edition 2024, pure `std`, empty `[workspace]`) with two non-overlapping-file semantic-conflict patches
- `verify_a03.py` / `test_verify_a03.py`: pure-Python stdlib offline verification harness and unit tests
- `WIRING_REQUESTS.md`: follow-up wiring requests for single-owner shared crates

## Offline Verification Mode

All verification commands run **strictly offline** with zero network calls and isolated temporary `CARGO_TARGET_DIR`:

```bash
python -I -B -X utf8 fixtures/synoe-a03-acceptance/verify_a03.py --json
```

Allowed Cargo commands: `cargo test --locked --offline` (and `--lib` / `--test protected_baseline` targets).
