# AXON Rust (`axon-rs`)

Deterministic, multi-process-isolated Rust runtime for AXON (`v0.2.0-rc.1` offline release candidate).

## Workspace Crates (Rust 2024, `#![forbid(unsafe_code)]`)

| Crate | Purpose |
|---|---|
| `crates/axon-core` | Zero-IO deterministic state machine, four-state delivery invariants (`executionStatus`, `verificationStatus`, `mergeStatus`, `deliveryStatus`), checked multi-unit integer budget ledger (`unknown_pending` hold + reconciliation), SHA-256 canonical digests, checkpoint replay, and seeded property tests + delta-debugging shrinker. |
| `crates/axon-store` | SQLite WAL (`synchronous = FULL`, `foreign_keys = ON`) persistence using bundled SQLite via `rusqlite`, atomic `IMMEDIATE` transactions, request-fingerprinted idempotency keys with bijective event-group correlation, `i64::MAX` range checking, additive schema migration, persistent scheduler queue (`task_queue`), fenced worker leases (`worker_leases`), lease reaper, recovery diagnosis, and strict read-only replay verification (`query_only = ON`). |
| `crates/axon-bench` | Strict corpus validator (rejecting traversal, absolute/drive paths, ADS colons, reserved Windows names, symlink escapes, and test overwrites), frozen SHA-256 corpus identity verification (`builtin`, `w4_23`, `base100`), `ModelTaskInput` view excluding `tests`/`referenceSolution`, and bounded `node --test --test-reporter=tap` runner with an 8 KiB rolling tail buffer. |
| `crates/axon-provider` | `Provider` trait, minimal loopback HTTP/1.1 + SSE client (JSON, byte-buffered UTF-8-safe chunked SSE streaming, cancellation, timeout, truncated-disconnect failure, duplicate chunk deduplication, missing usage -> `Unknown`), `BackpressureLimiter` (RAII permits), `CircuitBreaker` (`Closed`/`Open`/`HalfOpen`), `GuardedProvider`, default-disabled `LegacyAxonAdapter` (`enabled: false`, `allow_paid_fallback: false`), and offline `OfflineReplayProvider` (`mock`). |
| `crates/axon-router` | Offline strategy comparison engine (`SingleModel` vs `LowCostEscalate`) with `DispatchGuard`, retry caps, budget limits, missing-model unknown preservation, and cost coverage percentages. |
| `crates/axon-context` | Tree-sitter incremental JS/MJS index, persistent SHA-256 content-addressed cache (`save_cache`/`load_cache`/`load_cache_or_rebuild`), git-aware directory sync (`sync_repo_dir` handling branch switches, renames, deletions, uncommitted edits, path fencing, hidden test/`referenceSolution` exclusions), fence-delimiter escaping, static dependency pruning with automatic dynamic-lookup fallback, sandboxed native repo tools (`list_files`, `read_slice`, `search_symbol`), and multi-file comparison. |
| `crates/axon-swarm` | Concurrent multi-worker DAG validator (cycle detection, transitive ownership disjointness, diff-within-ownership guard), `run_swarm_wave` and multi-wave `run_swarm_dag` orchestrators, parallel isolated Git worktrees, `v0.1.2` workspace guards (branch switch, late same-file edit, ignored-file preservation), post-wave parent interrupt simulation, combined post-merge verification, and non-destructive targeted rollback preserving user WIP, untracked, and ignored files. |
| `crates/axon-monty` | Opt-in feature-gated (`--features monty-experimental`, disabled by default) self-spawning Monty subprocess probe testing stateful multi-turn execution, memory limits, timeout/crash kill, worker reclamation, PID rebuild, and clean shutdown. |
| `crates/axon-cli` | Unified `axon` CLI binary emitting strictly one JSON document to `stdout` when `--json` is passed and diagnostics to `stderr`. |

## Prerequisites

- Rust 1.89+ (tested on 1.99.1 `x86_64-pc-windows-gnu` with `cargo`, `rustfmt`, `clippy`, and MinGW GCC)
- Git
- Node.js (tested on v26.14.0, required for `node --test` verification)

## Build, Lint, Test, and Release

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo build --workspace --release --locked
```

## CLI Quickstart (Offline / No External Repo Required)

```bash
# Single-task offline demo + strict read-only replay
.\target\release\axon.exe demo --db .local/demo.db --json > .local/last-demo.json
.\target\release\axon.exe replay --db .local/demo.db --run-id <RUN_ID> --json

# Full offline task pipeline (scripted mock or loopback HTTP mock server)
.\target\release\axon.exe run --task task.json --repo <REPO_DIR> --db .local/run.db --provider-script script.json --json

# Read-only recovery diagnosis, expired lease reclamation, and unknown-cost reconciliation
.\target\release\axon.exe recover --db .local/run.db --run-id <RUN_ID> --json
.\target\release\axon.exe recover --db .local/run.db --run-id <RUN_ID> --reclaim-now-ms <MS> --json
.\target\release\axon.exe recover --db .local/run.db --run-id <RUN_ID> --reconcile <RES_ID> --actual <AMOUNT> --json

# Benchmark self-checks
.\target\release\axon.exe bench self-check --suite builtin --json
node scripts/acceptance.mjs

# Routing comparison & loopback routed execution
.\target\release\axon.exe route compare --json
.\target\release\axon.exe route run --strategy low-cost-escalate --task task.json --repo <REPO_DIR> --db .local/route.db --provider-url http://127.0.0.1:<PORT> --budget 60 --json

# Context evaluation & concurrent multi-worker swarm demo
.\target\release\axon.exe context eval --json
.\target\release\axon.exe swarm demo --db .local/swarm-demo.db --json

# Unified offline comparison & multi-batch fault-injected soak
.\target\release\axon.exe compare --seed 42 --budget 100 --concurrency 4 --json
.\target\release\axon.exe soak --rounds 12 --inject-interrupts --json

# Full RC acceptance suite (add --with-legacy-input .local/input for w4_23 + base100)
node scripts/rc-acceptance.mjs --with-legacy-input .local/input
```

### Opt-In Experimental Monty Subprocess Probe

Disabled by default; compile and verify explicitly with:

```bash
cargo clippy -p axon-monty --all-targets --features monty-experimental --locked -- -D warnings
cargo test -p axon-monty --features monty-experimental --locked -- --nocapture
```

## External Corpus Verification (`w4_23` and `base100`)

Extract fixed JSON corpus blobs into `<INPUT_DIR>` as `base100.json` and `multi.json`:

```bash
git -C "<LEGACY_REPO>" cat-file blob "<BASE_COMMIT>:benchmarks/real-coding-tasks-100.json" > .local/input/base100.json
git -C "<LEGACY_REPO>" cat-file blob "<BASE_COMMIT>:benchmarks/multi-file-repo-tasks.json" > .local/input/multi.json
git hash-object --no-filters .local/input/base100.json .local/input/multi.json
```

Expected blob IDs:
- `base100.json`: `d3e9f40e7095043dbab666a265ebe9f5c7a8ee76`
- `multi.json`: `b73ed7653fff1b4938b19182743527fd3e813f05`

```bash
node scripts/acceptance.mjs --with-legacy-input .local/input
node scripts/rc-acceptance.mjs --with-legacy-input .local/input
```

## Legacy Database Compatibility & Additive Migration

- `v0.1.0`–`v0.1.4` SQLite databases open cleanly in strict read-only mode (`query_only = ON`) across `axon replay` and `axon recover` without altering existing tables or bytes.
- Read-only `diagnose_recovery` reports `hasSchedulerTables: false` when `task_queue` / `worker_leases` are absent instead of failing or mutating the database.
- Opening a legacy database read-write applies strictly additive migrations (`ALTER TABLE idempotency_keys ADD COLUMN request_json TEXT` and `CREATE TABLE IF NOT EXISTS task_queue / worker_leases`).

## Disable / Stop Instructions

- `LegacyAxonAdapter` defaults to `enabled: false` and `allow_paid_fallback: false`. Requests targeting any cost tier other than `free_pool` are rejected unless explicitly overridden in code.
- `axon run` and `axon route run` reject non-loopback provider URLs; stopping execution terminates only local child processes and leaves repository worktrees/recovery patches intact under `<db_parent>/<run_id>-artifacts/` or `.git/axon-recovery/`.
- `axon-monty` is disabled unless built explicitly with `--features monty-experimental`.

## Scope & Honest Limitations

- All current tests, CLI demos, comparisons, and soak runs operate offline or against loopback mocks (`sourceKind: "mock"`, `dataOrigin: "offline_mock_synthetic"`, `offline_logical_units`). **None** of the metrics represent real AI model quality, real API spend, or subscription quota savings.
- `axon context eval` reports UTF-8 source byte reduction separately from `reportedTokens`, `knownCost`, and `visiblePlanQuota` (all unknown offline).
- Process-kill crash recovery tests terminate child processes (`TerminateProcess` on Windows); they do not simulate power loss or external invoice reconciliation.
- Deferred beyond this release: live model benchmarks, automatic traffic cutover, JillClimb integration, full Web UI, and distributed cluster coordination.

## License

Dual-licensed under `MIT OR Apache-2.0`. The experimental `axon-monty` worker protocol shell derives from `monty-runtime` (MIT, Pydantic Services Inc.).
