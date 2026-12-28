# A03 Wiring Requests (Single-Owner Shared Files)

Task A03 (Phase 0D) is strictly scoped to `fixtures/synoe-a03-acceptance/**`. It does **not** modify any `crates/` source files, root manifests, or referee-protected blacklist files.

The **Phase 1 serial merge queue is NOT implemented** in A03. Below are the proposed follow-up wiring requests for single-owner integration in subsequent phases:

## 1. `crates/axon-pool-worktree` (Merge Queue & Referee Binding)
- **Owner:** Worktree / Merge Queue owner
- **Do NOT touch referee-protected files** (`file_budget.rs`, `test_guard.rs`) without an explicit governance review.
- **Proposed wiring:**
  - Integrate a Phase 1 serial merge queue step that applies non-overlapping candidate patches onto the current `main` tree, computes `git rev-parse HEAD^{tree}`, and runs the full contract-required offline verification command (catching semantic conflicts like `synthetic-trait-conflict` where `text_conflict == false` and `rustc` fails with `E0050`/`E0061`).
  - Bind verification receipts to `trusted-verify-inputs` (`runId`, `taskId`, `attemptId`, `baseHead`, `candidateTreeDigest`, `contractVersion`, `contractDigestSha256`, `epoch`, `generation`, `verifierId != authorId`).
  - Enforce `taskWriteScopes` (`ordinary_fix`, `dependency_upgrade`, `authorized_test_refactor`, `independent_acceptance`) before applying candidate writes, reusing `control_01_authorized_test_refactor` as an integration test for v1-reject vs v2-accept.

## 2. `crates/axon-swarm` (Orchestrator & Milestone Promotion Gate)
- **Owner:** Swarm orchestrator owner
- **Proposed wiring:**
  - Reject milestone promotion to `AcceptancePassed`, `Delivered`, or `ArtifactExported` unless an independent verification receipt matches the active `candidateTreeDigest`, `contractDigestSha256`, `epoch`, and `generation`, and `protected_tests_passed == true` (mirroring `reject_07_targeted_pass_protected_fail`).
  - Track interactive edit states (`PatchPresented`, `EditApplied`, `EditConflict`, `TargetedCheckOnly`) separately from acceptance milestones per §12.5.
  - Persist consumed receipt idempotency keys per `(runId, taskId, attemptId, receiptId)` to block replays (`reject_06_stale_tree_reuse`).

## 3. Verification Harness Integration (CI / Offline Gate)
- **Owner:** CI / Repo Health owner
- **Proposed wiring:**
  - Run `python -I -B -X utf8 fixtures/synoe-a03-acceptance/verify_a03.py --json` as an offline regression gate when modifying acceptance contract rules, merge-queue semantics, or receipt schemas.
  - Keep `synthetic-trait-conflict/base/Cargo.toml`'s empty `[workspace]` isolation intact so the fixture never pollutes the root workspace lockfile.
