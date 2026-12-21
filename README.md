# AXON Rust (`axon-rs`)

Deterministic, multi-process-isolated Rust runtime for AXON (`v0.1.0` core + Wave 2 modular extensions).

## Workspace Crates (Rust 2024, `#![forbid(unsafe_code)]`)

| Crate | Purpose |
|---|---|
| `crates/axon-core` | Zero-IO deterministic state machine, four-state delivery invariants (`executionStatus`, `verificationStatus`, `mergeStatus`, `deliveryStatus`), checked multi-unit integer budget ledger (`unknown_pending` hold + reconciliation), SHA-256 canonical digests, and checkpoint replay. |
| `crates/axon-store` | SQLite WAL (`synchronous = FULL`, `foreign_keys = ON`) persistence using bundled SQLite via `rusqlite`, atomic `IMMEDIATE` transactions, request-fingerprinted idempotency keys, `i64::MAX` range checking, checkpointing, and strict read-only replay verification (`query_only = ON`). |
| `crates/axon-bench` | Strict corpus validator (rejecting traversal, absolute/drive paths, ADS colons, reserved Windows names, symlink escapes, and test overwrites), `ModelTaskInput` view excluding `tests`/`referenceSolution`, and bounded `node --test --test-reporter=tap` runner with an 8 KiB rolling tail buffer. |
| `crates/axon-provider` | `Provider` trait, minimal loopback HTTP/1.1 + SSE client (JSON, SSE streaming, cancellation, timeout, truncated-disconnect failure, duplicate chunk deduplication, missing usage -> `Unknown`), default-disabled `LegacyAxonAdapter` (`enabled: false`, `allow_paid_fallback: false`), and offline `OfflineReplayProvider` (`mock`). |
| `crates/axon-router` | Offline strategy comparison engine (`SingleModel` vs `LowCostEscalate`) enforcing retry caps, budget limits, duplicate-dispatch rejection, missing-model unknown preservation, and cost coverage percentages. |
| `crates/axon-context` | Tree-sitter incremental JS/MJS index (SHA-256 cache hits/invalidations), static dependency pruning with automatic dynamic-lookup fallback to full context, sandboxed native repo tools (`list_files`, `read_slice`, `search_symbol`), and real `node --test` evaluation with separated byte/token/cost/quota metrics. |
| `crates/axon-swarm` | Concurrent multi-worker DAG validator (cycle detection, transitive ownership disjointness, diff-within-ownership guard), parallel isolated Git worktrees, baseline-drift protection, combined post-merge verification, and non-destructive targeted rollback (`git reset --mixed` + owned-file restore only, preserving user WIP and untracked files). |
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

## CLI Quickstart (No External Repo Required)

```bash
# Offline single-task retry/merge/re-verify demo + strict read-only replay
cargo run --locked -q -p axon-cli -- demo --db .local/demo.db --json > .local/last-demo.json
RUN_ID=$(node -p 'require("./.local/last-demo.json").run_id || ""')
cargo run --locked -q -p axon-cli -- replay --db .local/demo.db --run-id "$RUN_ID" --json

# Standalone built-in benchmark self-check (3/3)
cargo run --locked -q -p axon-cli -- bench self-check --suite builtin --json
node scripts/acceptance.mjs

# Wave 2 offline evaluations
cargo run --locked -q -p axon-cli -- route compare --json
cargo run --locked -q -p axon-cli -- context eval --json
cargo run --locked -q -p axon-cli -- swarm demo --db .local/swarm-demo.db --json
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
cargo run --locked -q -p axon-cli -- bench self-check --suite w4_23 --input-dir .local/input --json
cargo run --locked -q -p axon-cli -- bench self-check --suite base100 --input-dir .local/input --json
node scripts/acceptance.mjs --with-legacy-input .local/input
```

## Scope & Honest Limitations

- All current tests and CLI demos run offline / against loopback mocks (`sourceKind: "mock"`, `origin: "offline_mock_trace"`, `demo_logical_units`). **None** of the metrics represent real AI model quality, real API spend, or subscription quota savings.
- `axon context eval` reports UTF-8 source byte reduction separately from `reportedTokens`, `knownCost`, and `visiblePlanQuota` (all unknown offline).
- `LegacyAxonAdapter` defaults to `enabled: false` and `allow_paid_fallback: false`.
- Process-kill crash recovery tests terminate child processes (`TerminateProcess` on Windows); they do not simulate power loss or external invoice reconciliation.
- Deferred beyond this release: JillClimb integration, full Web UI, distributed cluster coordination, and live production traffic switching.

## License

Dual-licensed under `MIT OR Apache-2.0`. The experimental `axon-monty` worker protocol shell derives from `monty-runtime` (MIT, Pydantic Services Inc.).
