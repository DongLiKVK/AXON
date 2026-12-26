# AXON Rust (`axon-rs`)

Deterministic, multi-process-isolated Rust runtime for AXON (`v0.2.0-rc.1` offline release candidate).

[Core · AGPL-3.0-only](LICENSE) · [SDK and examples · MIT](#license) · [Brand](TRADEMARK.md) · [Commercial licensing](COMMERCIAL.md) · [Contributing](CONTRIBUTING.md)

## Axon Setup (主控规则配置)

**中文**

在可信终端中运行 `axon setup`，然后打开终端输出的本地一次性地址。选择 `Codex`、`DSH` 或 `Antigravity` 并明确同意后，Axon 才会写入该宿主的用户级规则。选择暂不启用会保留原配置。如需撤销，请重新运行 `axon setup` 并重载宿主。使用 `Antigravity` 时，可能还需启用规则插件。如需接入 MCP，请另在可信项目中运行 `axon mcp --workspace . --config`。将生成的配置加入宿主后再重新连接。启用规则不授予外发、付费或项目文件写入权限。

**English**

Run `axon setup` in a trusted terminal, then open the local one-time URL shown in the output. Orchestrator rules are enabled only after you select `Codex`, `DSH`, or `Antigravity` and explicitly consent. Skipping or declining leaves your settings intact. To revoke, re-run `axon setup` and reload your host. With `Antigravity`, you may also need to enable the rules plugin. To connect MCP, separately run `axon mcp --workspace . --config` in a trusted project. Add the generated configuration to your host and reconnect. Enabling rules grants no permission to send project data, spend money, or edit project files.

## Quick Install & Release Entry (一键安装与外部快速上手)

外部新机器无需私有配置或个人免费池，可直接从 [GitHub Releases](https://github.com/DongLiKVK/AXON/releases) 一键安装（安装脚本会在解压前强制校验 `SHA256SUMS.txt`，并自动运行 `axon version --json` 与 `axon doctor --json` 自检）：

```powershell
# Windows (PowerShell 5.1+ / 7+, prebuilt x86_64)
irm https://raw.githubusercontent.com/DongLiKVK/AXON/main/scripts/install.ps1 | iex
```

```sh
# Linux (x86_64, POSIX sh)
curl -fsSL https://raw.githubusercontent.com/DongLiKVK/AXON/main/scripts/install.sh | sh
```

- **外部 5 分钟上手（填入自有商业 API Key 跑通读写任务 + `v3` A/B 实测数据）**：[docs/QUICKSTART-EXTERNAL.md](docs/QUICKSTART-EXTERNAL.md)
- **版本变更与升级说明**：[CHANGELOG.md](CHANGELOG.md)
- **发行说明**：在 `WINDOWS_CERTIFICATE` Secret 配置前，Windows 预发布/社区包为未签名二进制，请务必核对 `SHA256SUMS.txt` 与 `axon version --json`。

## Build Identity & First-Run Quickstart (构建身份与首次使用)

为保持兼容，`axon --version` 仅显示语义版本（如 `axon 0.2.0-rc.1`），**不能区分同版本不同提交的构建**。请用 `axon version --json` 核对 `gitCommit`、`gitStatus`、`cargoLockSha256`、`target`、`toolchain` 和实时计算的 `binarySha256`。缺少 Git 元数据时，Git 状态明确显示为 `unknown`，不会误报为 `clean`。首次离线体验、校验、诊断与本地回退见[中文快速入门](docs/FIRST-RUN.zh-CN.md)及 `scripts/first-run/start.mjs`、`scripts/first-run/package-candidate.mjs`。本地候选包不含代码签名，不会替换已安装程序或修改系统 `PATH`。

For compatibility, `axon --version` shows only the semantic version (e.g., `axon 0.2.0-rc.1`) and **cannot distinguish builds from different commits with the same version**. Use `axon version --json` to check `gitCommit`, `gitStatus`, `cargoLockSha256`, `target`, `toolchain`, and the `binarySha256` computed at runtime. Without Git metadata, Git status is explicitly `unknown`, not `clean`. For an offline demo, verification, diagnostics, and local rollback, see the [Chinese quickstart](docs/FIRST-RUN.zh-CN.md), `scripts/first-run/start.mjs`, and `scripts/first-run/package-candidate.mjs`. Local candidate packages are unsigned and neither replace installed programs nor change the system `PATH`.

```sh
axon version --json
node scripts/first-run/start.mjs --check --json
node scripts/first-run/start.mjs --demo --json
```

## Connect your coding agent to Axon

[中文接入与验收指南](docs/HARNESS.zh-CN.md)

Run this at the root of a trusted project with the Rust binary on your PATH. Supply the port and model ID of a trusted, free local chat service. For local scans alone, omit `--free-model`.

```sh
axon mcp --workspace . --free-model 8080/local-model --config
```

Merge the generated `mcpServers.axon` entry into the host's MCP settings. For hosts with another settings format, use the same executable and argument list as a stdio server. Use a distinct project configuration per workspace. The command records absolute paths and never edits client settings. Restart the connection after changes.

Connecting to MCP alone leaves the host workflow unchanged. After you approve lead mode for this host and reload its rules, the host defines acceptance criteria and reviews Axon evidence, diffs and test results. Delegation depends on the configured capabilities and your separate data permissions. The external bridge enforces `free_pool` on its own dispatches. A host controls its own tools and may ignore or cache server instructions.

- **Existing sessions** can reload the connection or use a host lifecycle hook. A host that accepts `hookSpecificOutput.additionalContext` can invoke `axon mcp --workspace . --hook` on `SessionStart` and `UserPromptSubmit` with a single JSON event on stdin. The hook returns guidance only. For a rules-only host, use `--instructions` to print it. The MCP server must still be connected.
- **Native Rust pool** accepts up to eight distinct `--free-model PORT/MODEL` slots per connection. Read-only work uses `127.0.0.1:<port>/v1/chat/completions` against a trusted local open-weight model server (e.g., Ollama, llama.cpp, vLLM) or another authorized local OpenAI-compatible service. Add `--native-writer` to permit strict, file-scoped candidate generation in a retained Git worktree from a clean baseline. You provide the model service and verify its pricing and data handling. Idle slots indicate capacity only. The server sends no bridge token, starts no model, and never falls back to a different pool. Cost remains unknown. `axon-rs` supports any user-configured official API, OpenAI-compatible third-party API provider/gateway, or local inference server via your own local configuration (`base_url` + environment variable key), while never bundling reverse-proxy tools, hardcoded relay domains, or account-sharing pools; external CLI adapters are opt-in and must be configured explicitly via `cli_dispatch_script` or `AXON_CLI_DISPATCH_SCRIPT`.
- **Offline use** is available by omitting both pool options. The built-in `axon_scan` lists files or returns bounded local excerpts. No model runs in this mode. To use an existing Axon pool instead, select `--pool-port 4770` with its trusted loopback port and provide `AXON_MCP_TOKEN` via the server's protected environment if required.
- **Disclosure** depends on the chosen pool. A dispatch sends your task and any selected `query` or `files` excerpts to workers. Review sensitive workspaces before enabling delegation. Filename exclusions cannot detect embedded secrets. Use a trusted, stable directory without concurrent path replacement. The local scanner is outside the generated-code sandbox.
- **Writing** is opt-in. Use `--native-writer` for the local Rust pool or `--allow-writer` for an external pool that supports isolated Git worktrees. Native candidate generation requires a clean Git baseline. Each writer needs explicit, disjoint `ownedFiles`. Candidates stay separate for review and are never applied automatically. Configure child hosts with `--worker` instead of a pool, or set `AXON_WORKER=1` in their server environment. They expose only local scanning.
- **Independent verification** starts with the returned evidence. Poll submitted jobs over the same connection and retain their results. Reconnecting reapplies policy and starts a fresh job namespace. Empty output fails. A completed result still reports `verified: false`. This interface never applies candidates automatically.
- **Whole phases** can be sent to `axon_phase` as a goal with `acceptanceCriteria`, selected `contextFiles`, and exact `writableFiles`. Rust first requests a read-only `free_pool` plan, validates its DAG and scope, then dispatches tasks in dependency order. A caller may also supply a prepared `tasks` graph. The report contains the plan and each task outcome. Nothing is verified or automatically merged.

### Collaboration topology

Add `--board-dir <existing-private-directory>` when generating the MCP entry. Each connection gets a local, self-contained HTML/SVG board, with its location printed to stderr. The board tracks scans, dispatches and polls. It refreshes every five seconds until a graceful disconnect. It excludes prompts, paths, code and results. Open the file locally in a browser. Rust renders the view without JavaScript or a Node.js service.

To draw dependencies from a `SwarmDag`, run `axon topology --plan plan.json > topology.html`. An optional `--report report.json` adds matching `SwarmDagReport` outcomes. Exported plans show task IDs and titles. Use UTF-8 output redirection and check the exit code. See [the examples and migration limits](docs/HARNESS.zh-CN.md).

## Architecture Boundary (`crates/` vs `axon-client-foundation/`)

This repository currently co-locates two **logically separated, zero-coupling** Rust workspaces:

| Workspace | Crates | Role & Contract |
| --- | --- | --- |
| `crates/` (root workspace) | **12 crates** | Headless background compute scheduler and managed development engine daemon (`axon`). Exposes standard **MCP** and **HTTP/SSE** endpoints only, serving future first-party standalone clients and all external harnesses (Antigravity, Codex, Claude Code, DSH, etc.) equally. |
| `axon-client-foundation/` (separate workspace) | **5 crates** implemented (11-module target) | Foundation layers for a future standalone first-party client (`axon-protocol`, `axon-ops-adapter`, `axon-cache`, `axon-session`, `axon-budget`). Maintains its own `Cargo.toml`, `Cargo.lock`, and `target/`. |

- **Zero code coupling**: No crate in `crates/` may depend on `axon-client-foundation/`, and no crate in `axon-client-foundation/` may depend on `../crates/*`. This invariant is enforced automatically in CI by `scripts/check_code_health.py` and `scripts/file_budget.json`.
- **Concept disambiguation** (avoid accidental cross-workspace coupling):
  - `crates/axon-context` (headless repo indexing, git-aware sync, CLI output folding, and hash-delta file reading) vs. `axon-client-foundation/`'s planned L3 `axon-context` (client-side prompt orchestration, fragment attribution, `TrustTier`, attachment refs, and live-cut compaction).
  - `crates/axon-core` / `crates/axon-store` (engine delivery state machine, budget ledger, and SQLite runtime persistence) vs. `axon-client-foundation/`'s `axon-budget` / `axon-session` / `axon-cache` (client-side provenance budget gating, rollout watermark ledger, and prompt-prefix cache stability).
- **Physical repository split triggers**: `axon-client-foundation/` stays co-located in this repository for now and will be extracted into its own standalone repository (e.g., `axon-client`) once **any** of the following triggers is met:
  1. Standalone client shell / UI development begins with an independent release cadence.
  2. The standalone client adopts an open-source or proprietary license distinct from core `AGPL-3.0-only`.
  3. `axon-rs` is prepared for public repository launch or external contributor PRs.

## Workspace Crates (Rust 2024)

| Crate | Purpose |
|---|---|
| `crates/axon-core` | Zero-IO deterministic state machine, four-state delivery invariants (`executionStatus`, `verificationStatus`, `mergeStatus`, `deliveryStatus`), checked multi-unit integer budget ledger (`unknown_pending` hold + reconciliation), SHA-256 canonical digests, checkpoint replay, and seeded property tests + delta-debugging shrinker. |
| `crates/axon-store` | SQLite WAL (`synchronous = FULL`, `foreign_keys = ON`) persistence using bundled SQLite via `rusqlite`, atomic `IMMEDIATE` transactions, request-fingerprinted idempotency keys with bijective event-group correlation, `i64::MAX` range checking, additive schema migration, persistent scheduler queue (`task_queue`), fenced worker leases (`worker_leases`), lease reaper, recovery diagnosis, and strict read-only replay verification (`query_only = ON`). |
| `crates/axon-bench` | Strict corpus validator (rejecting traversal, absolute/drive paths, ADS colons, reserved Windows names, symlink escapes, and test overwrites), frozen SHA-256 corpus identity verification (`builtin`, `w4_23`, `base100`), `ModelTaskInput` view excluding `tests`/`referenceSolution`, and bounded `node --test --test-reporter=tap` runner with an 8 KiB rolling tail buffer. |
| `crates/axon-provider` | `Provider` trait, minimal loopback HTTP/1.1 + SSE client (JSON, byte-buffered UTF-8-safe chunked SSE streaming, cancellation, timeout, truncated-disconnect failure, duplicate chunk deduplication, missing usage -> `Unknown`), `BackpressureLimiter` (RAII permits), `CircuitBreaker` (`Closed`/`Open`/`HalfOpen`), `GuardedProvider`, default-disabled `LegacyAxonAdapter` (`enabled: false`, `allow_paid_fallback: false`), and offline `OfflineReplayProvider` (`mock`). |
| `crates/axon-router` | Offline strategy comparison engine (`SingleModel` vs `LowCostEscalate`) with `DispatchGuard`, retry caps, budget limits, missing-model unknown preservation, cost coverage percentages, and v4.1 Phase 1 dual-field pool routing (`pool_tier × billing × effort` + AIMD soft-landing). |
| `crates/axon-pool` | Pure-Rust compute pool configuration, secret-safe legacy importer, HTTP/HTTPS OpenAI-compatible client, CLI adapter driver, isolated Git worktree manager, SQLite WAL dispatch/health ledger, cost-capped scheduler, and loopback `axon daemon` (`POST /mcp`, HTTP/SSE APIs, and local dashboard). |
| `crates/axon-context` | Tree-sitter incremental JS/MJS index, persistent SHA-256 content-addressed cache (`save_cache`/`load_cache`/`load_cache_or_rebuild`), git-aware directory sync (`sync_repo_dir` handling branch switches, renames, deletions, uncommitted edits, path fencing, hidden test/`referenceSolution` exclusions), fence-delimiter escaping, static dependency pruning with automatic dynamic-lookup fallback, sandboxed native repo tools (`list_files`, `read_slice`, `search_symbol`), deterministic CLI output folding, hash-delta file reader, and multi-file comparison. |
| `crates/axon-swarm` | Concurrent multi-worker DAG validator (cycle detection, transitive ownership disjointness, diff-within-ownership guard), `run_swarm_wave` and multi-wave `run_swarm_dag` orchestrators, parallel isolated Git worktrees, `v0.1.2` workspace guards (branch switch, late same-file edit, ignored-file preservation), post-wave parent interrupt simulation, combined post-merge verification, and non-destructive targeted rollback preserving user WIP, untracked, and ignored files. |
| `crates/axon-security` | Trusted minimum levels, preflight decisions, L0 command/redaction guards, and read-only diagnostics. |
| `crates/axon-sandbox` | Windows LPAC, Job objects and native OS queries. Windows FFI is confined to this crate. |
| `crates/axon-monty` | Optional experimental interpreter. All execution modes require L3 and are currently blocked. |
| `crates/axon-cli` | Unified `axon` CLI binary emitting strictly one JSON document to `stdout` when `--json` is passed and diagnostics to `stderr`. |

### Separate Client Foundation Workspace (`axon-client-foundation/`)

Built independently with `--manifest-path axon-client-foundation/Cargo.toml` and zero dependency on `crates/`:

| Crate | Layer | Purpose |
|---|---|---|
| `axon-client-foundation/axon-protocol` | L0 | Leaf wire types, semver negotiation, `TrustTier`, `PromptPlan`, `UsageProvenance`, and gateway DTOs. |
| `axon-client-foundation/axon-ops-adapter` | L1 | Pluggable tool/ops adapter traits and execution policy boundary pinned to `dsh-ops v0.5.11`. |
| `axon-client-foundation/axon-cache` | L1 | Deterministic prefix canonicalization, SHA-256 prefix fingerprinting, and cache-breakpoint planning. |
| `axon-client-foundation/axon-session` | L1 | Append-only session/rollout ledger, `SessionMode` transitions, and `ConfirmedWatermark` replay. |
| `axon-client-foundation/axon-budget` | L1 | Client-side token/cost budget enforcement and provenance-gated receipt accounting. |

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

## Execution policy and diagnostics

Run `axon doctor` or `axon doctor --json` for a read-only inventory. The command uses OS queries and does not create a sandbox, run a child, change permissions, or enable services. `launchCheckRequired` means the Windows build meets the preflight threshold. Each launch still has to pass its own checks. Firmware and `vmcompute` signals can disagree on a virtualized host. Neither proves that a VM backend is available.

| Minimum | Entry points | Execution boundary |
|---|---|---|
| L0 | `doctor`, `inspect`, `replay`, `route compare`, managed `swarm preview` and `status` | Read-only. Managed controls require Windows. Preview shows the proposed decision even when execution is blocked. |
| L1 | Recovery without re-verification, managed `scale` and `stop` | Trusted host operations with fixed commands. Host Git, status helpers and the compiler location query use trusted local tools. |
| L2 | `run`, `route run`, `demo`, `bench self-check`, `context eval`, `compare`, `soak`, Swarm execution and `recover --reverify-merge` | Generated Node code, Cargo tests, build steps and post-merge checks require a Windows LPAC and Job. This includes both bootstrap fixtures. |
| L3 | Dynamic Monty interpreter or an explicit VM-only minimum | Blocked until Axon has a VM launcher. Hyper-V availability alone grants no permission. |

The host selects the operation. `--min-security L0` cannot lower its minimum. Specify the option only once across all command levels. Use `--min-security L3` or `"minimumSecurity": "L3"` in a task or managed policy to require a VM. Task and policy documents reject unknown fields. Worker plans cannot set the minimum. Read-only commands stay available. An unsupported higher minimum stops execution before dispatch. The serialized preflight decision is available for future coordination across runs. It grants no launch permission on its own.

L2 needs Windows 10 build 14393 or later and successful native checks. It works independently of virtualization. A failed profile, token, capability or Job check blocks the launch. On other platforms, use the read-only commands and policy tests. The execution suites require a supported Windows host. For GNU Rust raw imports, keep the trusted MinGW assembler on the toolchain PATH. Verification copies only the needed helpers into the private environment.

Treat host tool paths, Git configuration, the repository baseline, policy files and operator callbacks as trusted. Provider fixtures are data. Loopback provider services and development scripts run outside the verifier boundary. The fixed `soak` helper only waits for a simulated interruption. Keep external services and credentials separate. Managed resource limits apply per invocation. There is no cross-run quota or VM isolation in this version.

To exercise the policy tests and both isolated bootstraps on a configured checkout, run

```bash
cargo test --locked -p axon-security
cargo test --locked -p axon-cli --test security
cargo test --locked -p axon-cli --test cargo_verifier bootstrap_ -- --ignored --nocapture --test-threads=1
```

Both bootstraps use predetermined candidates in disposable copies of the checkout. The original binaries and source tree remain outside the candidate.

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

### Managed Windows Swarm

Build the candidate in its own directory. Run these commands from the repository root in PowerShell. The acceptance script uses a disposable source tree and a separate application-data directory.

```powershell
cargo build --locked --release -p axon-cli --target-dir target/managed
$axon = ".\target\managed\release\axon.exe"
node scripts/managed-swarm-acceptance.mjs --bin $axon
```

Keep the operator policy and the worker plan outside `sourceRoot` in separate JSON files. The acceptance script includes a working example of both documents. Use absolute paths for `sourceRoot` and slash-separated relative paths for its contents.

```powershell
& $axon swarm preview --policy policy.json --plan plan.json
& $axon swarm run --policy policy.json --plan plan.json

# From a second terminal, use the run ID printed on stderr.
& $axon swarm status --id $runId
& $axon swarm scale --id $runId --workers 2
& $axon swarm stop --id $runId
```

The trusted scheduler admits a fixed plan and materializes a fresh Git candidate under `%LOCALAPPDATA%\Axon\Swarm`. Workers supply file edits as data. They cannot set the verifier, the limits or the per-worker charge. Preview lists the inputs and planned credits without reserving funds. Each run validates its inputs again. Compare both document hashes and review the source snapshot separately.

| Policy field | Effect on candidate files |
| --- | --- |
| `experiment` | Granted workers can propose edits within this area. |
| `controlled` | Each edit requires the exact path in that worker’s `grants.files`. |
| `reference` | Shared read-only inputs, including the required tests. |
| `forbidden` | Excluded even inside an allowed subtree. Unlisted paths are excluded by default. |

The verifier sees a read-only copy of the admitted tree and a private writable scratch directory. Windows checks the low-privilege AppContainer token, its capabilities and Job membership before resuming the process. No network capability or inherited model environment is supplied. Cargo validation additionally restricts edits to Rust sources in the tested package. Treat every admitted input as visible to all verifiers. Keep credentials outside these trees.

Windows applies the aggregate CPU, commit and process limits to one managed run, including the scheduler and its children. Live counters are under `live`. The last sample is under `kernel`. Scale-down lets active work drain. Stop confirms the job has no active processes. A stopped or interrupted candidate may contain partial edits. Review a completed candidate separately before promoting it.

This boundary covers `swarm run` on Windows. Other invocations and external provider processes have separate lifetimes and budgets. The trusted host, Git configuration, toolchain and control directory must be protected by the operator. The file policy controls snapshots and edits. It does not change machine-wide ACLs or start a virtual machine.

### Opt-In Experimental Monty Subprocess Probe

The optional build checks that all interpreter entry points reject execution. The two legacy pool and crash probes are deferred until a VM launcher exists. Run the gate tests with

```bash
cargo clippy -p axon-monty --all-targets --features monty-experimental --locked -- -D warnings
cargo test -p axon-monty --features monty-experimental --locked -- --nocapture
```

## Optional Legacy Corpus Import (`w4_23` and `base100`)

The old JavaScript checkout is not a Cargo build, Rust runtime, or default offline-test dependency. This optional import procedure reads two frozen corpus files from the specified Git revision so the acceptance scripts can test those external datasets. Built-in Rust fixtures and normal project operation remain available without that checkout. `START-HERE.md` is a historical workstation handoff and is not part of the build.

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
- `--features monty-experimental` enables compilation only. Execution still requires L3.

## Scope & Honest Limitations

- All current tests, CLI demos, comparisons, and soak runs operate offline or against loopback mocks (`sourceKind: "mock"`, `dataOrigin: "offline_mock_synthetic"`, `offline_logical_units`). **None** of the metrics represent real AI model quality, real API spend, or subscription quota savings.
- `axon context eval` reports UTF-8 source byte reduction separately from `reportedTokens`, `knownCost`, and `visiblePlanQuota` (all unknown offline).
- Process-kill crash recovery tests terminate child processes (`TerminateProcess` on Windows); they do not simulate power loss or external invoice reconciliation.
- Deferred beyond this release: live model benchmarks, automatic traffic cutover, JillClimb integration, full Web UI, and distributed cluster coordination.

## License

The default license for original AXON Rust code is the [GNU Affero General Public License, version 3 only](LICENSE). The following scopes are relative to the repository root. Third-party notices and explicit file licenses take precedence for the material they cover.

| Component | License and scope |
| --- | --- |
| Runtime, CLI and all twelve crates under `crates/` | [AGPL-3.0-only](LICENSE), including their internal APIs and tests |
| `axon-client-foundation/` (five separate-workspace crates) | Future standalone client foundation; co-located with zero coupling to `crates/`. License is to be independently determined upon physical repository extraction (default repository notice applies until then). |
| `sdk/` | [MIT](sdk/LICENSE) for independent client SDKs, plugin development interfaces and accompanying documentation |
| `examples/` | [MIT](examples/LICENSE) for standalone examples and their documentation |
| Name and artwork | [Brand guidance](TRADEMARK.md) and [separately designated artwork](ASSETS.md) |

The MIT directories allow commercial and closed-source reuse with the required copyright and permission notices. They do not change the license of AXON binaries or core code copied, linked or packaged with a client. The SDK directory currently establishes the license for future independent packages.

Try the [MIT example](examples/route-compare.mjs) with Node.js after building the CLI. It runs a separate process against the offline comparison fixture. Pass the path to your executable, or omit it if `axon` is on your `PATH`.

```sh
node examples/route-compare.mjs ./target/release/axon.exe
```

### Using the core

The community release comes without warranty to the extent permitted by law.

- **Using AXON at work** — Individuals and businesses may run AXON, including for paid work, without a licensing fee. Running the unmodified program does not by itself require you to publish the code it processes.
- **Distributing AXON** — Preserve notices and include the license. If you distribute binaries, provide Corresponding Source as required by section 6. For downloads, one option is to offer matching source and build scripts alongside each binary at no extra charge.
- **Running a modified service** — If your modified version supports remote interaction over a network, prominently offer every user interacting with it remotely free network access to its Corresponding Source under section 13. A link to the exact deployed revision and build materials can serve this purpose.
- **Alternative terms** — For rights beyond the AGPL, see [commercial licensing](COMMERCIAL.md). For contributions, see the [contributor agreement](CLA.md) and [submission steps](CONTRIBUTING.md).

This change applies to the Rust source tree carrying this notice. Earlier grants under `MIT OR Apache-2.0` remain in effect for the copies they cover. The separate Node.js project retains its own license.

### Third-party code

The experimental [subprocess worker](crates/axon-monty/src/subprocess.rs) adapts code from [Pydantic Monty](https://github.com/pydantic/monty/blob/6a0eef842d317ed6c954008de7e7106ae74bb170/crates/monty-runtime/src/subprocess.rs). The upstream portions retain their MIT license. Keep the [upstream notices](crates/axon-monty/THIRD-PARTY-NOTICES.txt) with copies containing those portions. Dependencies retain their own licenses. See the [release checklist](CONTRIBUTING.md#release-checklist) for handling binary distributions.
