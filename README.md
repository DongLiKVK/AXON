# AXON Rust (`axon-rs`)

Deterministic, multi-process-ready Rust runtime foundation for AXON (`v0.1.0` offline milestone).

## Architecture

The workspace is intentionally split into four focused crates (Rust 2024, `#![forbid(unsafe_code)]`):

- **`crates/axon-core`** — Zero-IO deterministic kernel. All IDs, timestamps, and observations are passed in explicitly. Implements the task lifecycle state machine, the four-state trusted delivery model (`executionStatus`, `verificationStatus`, `mergeStatus`, `deliveryStatus`), checked multi-unit integer budget accounting (including `unknown_pending` holds that block zero-cost assumptions), canonical SHA-256 event digests, and checkpoint replay.
- **`crates/axon-store`** — SQLite WAL (`synchronous = FULL`, `foreign_keys = ON`) persistence using bundled SQLite via `rusqlite`. Executes commands in atomic `IMMEDIATE` transactions with request-fingerprinted idempotency keys, `CHECK` conservation constraints, `i64::MAX` range checking, checkpointing, and strict read-only replay verification (`query_only = ON`).
- **`crates/axon-bench`** — Benchmark corpus loader, path/symlink/test-overwrite security validator, sanitized `ModelTaskInput` view (structurally omitting `tests` and `referenceSolution`), and bounded `node --test --test-reporter=tap` runner separating infrastructure errors (timeout, missing `node`, skipped recursive files, zero discovered tests) from expected assertion failures.
- **`crates/axon-cli`** — `axon` CLI binary exposing:
  - `axon demo --db <PATH> [--json]`: Creates an isolated temporary Git repo, executes Attempt 1 (buggy candidate, real test failure, partial settlement) and Attempt 2 (fixed candidate, real test pass, baseline drift check, merge, post-merge re-verify, settlement, and idempotent settlement replay). Emits a fresh top-level `run_id`.
  - `axon replay --db <PATH> --run-id <RUN_ID> [--json]`: Opens the database strictly read-only and verifies full event replay, checkpoint + tail replay, materialized SQLite tables, and budget conservation.
  - `axon bench self-check --suite <builtin|w4_23|base100> [--input-dir <DIR>] [--concurrency <N>] [--timeout-ms <MS>] [--json]`: Independently verifies starter failures and reference passes with real `node --test`.

## Prerequisites

- Rust 1.89+ (tested on 1.99.1 `x86_64-pc-windows-gnu` with `cargo`, `rustfmt`, `clippy`, and MinGW GCC)
- Git
- Node.js (tested on v26.14.0, required for `node --test` verification)

## Build, Check, and Test

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo build --workspace --release --locked
```

## Standalone Quickstart (No External Repo Needed)

```bash
cargo run --locked -q -p axon-cli -- demo --db .local/demo.db --json > .local/last-demo.json
RUN_ID=$(node -p 'require("./.local/last-demo.json").run_id || ""')
cargo run --locked -q -p axon-cli -- replay --db .local/demo.db --run-id "$RUN_ID" --json
cargo run --locked -q -p axon-cli -- bench self-check --suite builtin --json
node scripts/acceptance.mjs
```

When `--json` is passed, `stdout` contains strictly one JSON document and diagnostics are written to `stderr`.

## External Corpus Verification (`w4_23` and `base100`)

To reproduce self-checks against fixed JSON corpus blobs placed in `<INPUT_DIR>` (as `base100.json` and `multi.json`):

```bash
git -C "<LEGACY_REPO>" cat-file blob "<BASE_COMMIT>:benchmarks/real-coding-tasks-100.json" > .local/input/base100.json
git -C "<LEGACY_REPO>" cat-file blob "<BASE_COMMIT>:benchmarks/multi-file-repo-tasks.json" > .local/input/multi.json
git hash-object --no-filters .local/input/base100.json .local/input/multi.json
```

Expected blob IDs:
- `base100.json`: `d3e9f40e7095043dbab666a265ebe9f5c7a8ee76`
- `multi.json`: `b73ed7653fff1b4938b19182743527fd3e813f05`

Then run:

```bash
cargo run --locked -q -p axon-cli -- bench self-check --suite w4_23 --input-dir .local/input --json
cargo run --locked -q -p axon-cli -- bench self-check --suite base100 --input-dir .local/input --json
node scripts/acceptance.mjs --with-legacy-input .local/input
```

## Scope & Known Limitations (`v0.1.0`)

- Offline foundation only: no live model provider calls, routing, web UI, or distributed coordination yet.
- Demo budgets use `demo_logical_units` (`isRealCurrency: false`) and are strictly distinct from real API or subscription costs.
- Benchmark self-check results measure corpus usability (starters fail, reference solutions pass), **not** AI quality, cost savings, or delivery speed.
- Process-kill crash recovery tests terminate writer processes at commit boundaries (`TerminateProcess` on Windows); they do not simulate full-machine power loss or external billing reconciliation without provider invoices.
- Windows symlink creation tests execute automatically when Developer Mode or symlink privileges are available.

## License

Dual-licensed under `MIT OR Apache-2.0`.
