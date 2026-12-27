# Changelog

All notable changes to **AXON Rust (`axon-rs`)** are documented in this file.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.2] - 2026-12-27

Minor patch release shipping the resilience four-piece set, formal staging/lease verification, hot-reloadable scheduling policy profiles wired into live hot paths, self-repair mutation/blind-harvest tooling, and hardened Windows LPAC toolchain support.

### Added
- **Resilience Four-Piece Set (`axon-pool`, `axon-cli`, `axon-sandbox`, `axon-context`, `axon-bench`)**:
  - `Light` / `Balanced` / `Full` `ResourceProfile` presets with `/api/resource-profile` live switching.
  - Managed process tracking and standalone `axon emergency-stop` CLI with timestamp-fingerprinted termination.
  - External write-receipt reconciliation with `Indeterminate` fail-closed retry blocking and `axon-context` revocation tombstones.
  - `axon-bench` anti-leakage guard and misleading-experience reverse scoring in evolution archive/funnel scripts.
- **Policy Profile Hot-Reload & Evolution Closed Loop (`axon-pool`, `scripts/evolution`)**:
  - Authenticated `GET`/`PUT /api/policy-profile` and `POST /api/policy-profile/rollback` with canonical SHA-256 verification and atomic rollback.
  - All 11 `PolicyProfile` parameters wired into live scheduler, cooldown, hedge, context, and `read_delta` hot paths (preserving explicit `pool.toml` `hedge = 0` precedence).
  - `scripts/evolution/policy-evo.mjs` daemon apply/rollback client verified against live `:4771`.
- **Formal Staging/Lease Verification & Self-Repair Factory**:
  - `StagingLeaseModel.lean` (machine-checked Lean 4), Kani proofs, and `lease_staging_model_check` BFS model checking (`1,128` states / `7,875` edges), catching and fixing missing `daemon_epoch` fencing on `wave_file_leases`.
  - Full-scope mutation rescan (`12/12` killed, `0%` escape rate) and git-history bug harvester + blind-repair runner (`scripts/self-repair/`) with zero-leak public diagnostic redaction, anchor-centered `15.8KB` pre-fix context, L0/size fallback, retry patch history, and multi-slot escalation.
- **Multi-Vendor Billing Reconcilers & Dashboard Hub**:
  - Day 1/Day 2 billing reconcilers, vendor ablation plans, cold-start onboarding regression tests, and three-domain dashboard hub (`140/170` ratified Stage 2 score).

### Fixed
- **Windows LPAC Sandbox Hardening (`axon-sandbox`, `axon-pool`, `axon-cli`)**:
  - Added `WorkspaceExecError::AclLimitExceeded` returning structured `error_code = workspace_too_large_for_acl` (HTTP `400`, exit `2`, path-free message).
  - Exposed verified host Git/Node/Python/Rust toolchains in LPAC `PATH` and trusted `NODE_OPTIONS` for `npm` execution.
- **Reliability & CI**:
  - Failed closed on truncated SSE EOF and aligned replay unbilled-release handling.
  - Routed PR Windows CI checks to 3-shard `nextest` with capped threads and bounded heavy LPAC suites.

## [0.2.1] - 2026-12-27

Patch release adding dual-architecture macOS release packaging, hardened cross-platform cold-start installers, per-call usage transparency APIs for the Soma client bridge, and scheduler/CI reliability fixes.

### Added
- **macOS Dual-Architecture Release Pipeline**:
  - `.github/workflows/release.yml` now builds and verifies all 4 release targets (`windows-x86_64`, `linux-x86_64`, `macos-aarch64` / `aarch64-apple-darwin`, and `macos-x86_64` / `x86_64-apple-darwin` on `macos-latest`) with `MACOSX_DEPLOYMENT_TARGET=11.0`, `lipo -archs` validation, Rosetta smoke checks, `COPYFILE_DISABLE=1 tar`, strict `binarySha256` identity checks, `dry_run` release-creation guard, and an 8-asset completeness gate for `SHA256SUMS.txt`.
- **Cross-Platform Installer Regression Suite & External Cold-Start Docs**:
  - `scripts/tests/test_install_scripts.py`: stdlib-only regression tests covering POSIX `sh -n`, Darwin/Linux asset matrix resolution, offline `--local-archive` installs, 1-byte tamper rejection, `shasum -a 256` fallback, and 4-platform workflow invariants.
  - Updated `docs/QUICKSTART-EXTERNAL.md` with macOS (`arm64` / `x86_64`) and Linux (`x86_64`) install/verification instructions and unsigned-binary Gatekeeper guidance.
- **Per-Call Usage & Summary APIs (`axon-pool`)**:
  - Added read-only per-call usage and summary query endpoints (`crates/axon-pool/src/daemon/usage_api.rs`, `crates/axon-pool/src/ledger.rs`, `crates/axon-pool/src/daemon/http_api.rs`) for the `axon-soma` bridge, with integration tests (`crates/axon-pool/tests/usage_api_and_soma_bridge.rs`) covering filtering, pagination, secret redaction, cache/cost aggregation, and percentile summaries.

### Changed
- Upgraded `scripts/install.sh` with Darwin `arm64`/`aarch64` and `x86_64` platform mapping, `shasum -a 256` fallback with strict 64-hex digest validation, CRLF-safe checksum parsing, trailing-slash-safe `TMPDIR` handling, and pre-extraction integrity verification.

### Fixed
- **Same-slot FIFO queue ordering (`axon-pool`)**: Enforced strict FIFO admission under lock in `crates/axon-pool/src/daemon/dispatch_queue.rs` with regression tests in `crates/axon-pool/tests/turbo_throughput.rs`.
- **CI Lean installer resilience**: Added retry handling for transient Lean `elan` download failures in `.github/workflows/ci.yml`.
- **Clippy cleanup**: Factored `MockHandler` type alias in `crates/axon-pool/tests/usage_api_and_soma_bridge.rs` to satisfy `clippy::type_complexity`.

## [0.2.0] - 2026-12-26

First stable `v0.2.0` release of the pure-Rust AXON engine (`axon-rs`), following the `v0.2.0-rc.1` offline release candidate and 30-iteration self-bootstrap hardening pass.

### Added
- **Release Pipeline & Zero-Prereq Installers**:
  - `.github/workflows/release.yml` supporting `workflow_dispatch` dry-runs and `v*` tag draft GitHub Releases across Windows (`x86_64-pc-windows-msvc`) and Linux (`x86_64-unknown-linux-gnu`), with preflight gates (`cargo fmt --check`, `cargo test --workspace --locked`, `scripts/check_code_health.py`), `SHA256SUMS.txt`, post-signing `axon version --json` build-identity manifests, and optional `WINDOWS_CERTIFICATE` code signing hook.
  - `scripts/install.ps1` (Windows PowerShell 5.1+/7+) and `scripts/install.sh` (Linux/macOS POSIX `sh`) with mandatory pre-extraction SHA-256 verification, offline `-LocalArchive` / `--local-archive` testing mode, and post-install `version --json` + `doctor --json` self-checks.
  - `docs/QUICKSTART-EXTERNAL.md`: 5-minute cold-start guide for external developers using their own commercial API keys without any private local pool or setup.
- **Pure-Rust Compute Pool, Daemon & HTTP/MCP Runtime (`axon-pool`, `axon-cli`)**:
  - `axon pool` (`status`, `import-legacy`, `dispatch`, `verify-feedback`) and `axon daemon` (`serve`, `start`, `status`, `stop`) exposing loopback `/health`, `/api/status`, `/api/slots/:id/ledger`, `/shutdown`, `/mcp`, and the built-in local dashboard.
  - Strict `pool.toml` validation (`schema_version = 1`), allowlisted `api_key_env` names (no raw secrets on disk), `max_cost_tier` hard ceiling, and `outbound_secret_policy` (`block` by default, optional `redact`).
  - v4.1 dual-field routing (`pool_tier × billing × effort`), speed-first routing, optional paid race/hedge, SSE streaming with TLS handshake retry, `cachedPromptTokens` telemetry, per-slot token usage summaries, and HTTP keep-alive connection pooling.
  - Isolated Git worktree improvements: standby worktrees, `overlayUncommitted` dispatch, build-artifact ignore rules, `rust-lld` injection, zero-read writer snapshots, `multi_replace`, `referenceFiles`, and focused verification diagnostics.
  - `axon wait` (`Condvar` long-poll over async daemon jobs) and `axon-context` pure-Rust `symbol_pack`.
- **Hardening v3 & Formal Verification**:
  - Hardening v3 Waves 1–3 across `axon-swarm`, `axon-pool`, `axon-sandbox`, `axon-security`, `axon-provider`, and `axon-cli` (DAG wave merging, native sandbox probes, HTTP framing/prefill heartbeats, black-box contracts).
  - Expanded verification suite: Lean 4 models (`verification/BudgetModel.lean`, `verification/DeliveryModel.lean`), 6 bounded Kani proof harnesses in `axon-core`, BFS `protocol_model_check` in `axon-store`, and `scripts/remote_test.py` for `axon-lab` Linux VM builds/formal checks.
- **Public Repository & Community Readiness**:
  - Added `SECURITY.md`, `CODE_OF_CONDUCT.md`, `.github/ISSUE_TEMPLATE/` forms (`config.yml`, `bug_report.yml`, `feature_request.yml`), complete workspace Cargo metadata (`repository`, `homepage`, `readme`, `keywords`, `categories`), and a dedicated GitHub-hosted `windows-latest` CI job for external forked pull requests.
  - Completed 30-iteration self-bootstrap hardening: cleared `prod_line_ceilings` (`9 → 0`) and `inline_test_ceilings`, reduced non-referee production `.unwrap()` calls (`39 → 0`), and expanded fault-recovery, tail-latency routing, and Windows LPAC boundary regression tests.
  - Sanitized personal workstation paths and slot labels across tests, documentation, and dashboard snapshots.
- **Cost Audit Benchmarks & Evidence**:
  - Audited `v3` pure commercial paid-API A/B (`scripts/cost-audit/`, 12 paired long-horizon multi-file tasks, 8 heldout + 4 tuning, 100% independent invoice-matched): `axon:v41-tier-escalate` matched `single_model:gpt-relay` at **12/12** qualified deliveries while reducing total invoice spend by **80.25%** (`¥0.038880` vs `¥0.196853`) and end-to-end latency by **15.74%** (p50 `69.0 s` vs `86.0 s`, −19.75%).

### Security Boundaries
- **No bundled secrets, proxies, or shared pools**: `axon-rs` never bundles reverse-proxy tools, hardcoded relay domains, or shared account pools. External API providers are configured solely by the user via `base_url` and allowlisted environment variable names.
- **Outbound secret protection**: `outbound_secret_policy` defaults to `"block"`, halting requests pre-send if credential patterns are detected.
- **Cost ceiling enforcement**: `max_cost_tier` defaults to `free_pool` and is never escalated implicitly; `default_cost_tier` is clamped to `max_cost_tier`.
- **Unsigned Windows binaries until certificate provisioning**: When `WINDOWS_CERTIFICATE` is not configured in GitHub Secrets, release workflows explicitly mark the Windows package as `unsigned`. Users must verify `SHA256SUMS.txt` and `axon version --json` (`binarySha256`, `gitCommit`, `gitStatus`).
- **Windows LPAC + Job isolation**: L2 execution requires Windows 10 build 14393+ native LPAC + Job checks; L3 dynamic VM execution (`axon-monty`) remains blocked until a VM launcher is implemented.

### Removed
- **Frozen `axon-client-foundation/` snapshot**: Physically removed the read-only `axon-client-foundation/` snapshot ahead of public launch. The decoupled standalone client foundation and apps live in the separate `DongLiKVK/axon-soma` repository.

### Breaking Changes & Upgrade Notes
- **Explicit CLI adapter opt-in**: External CLI adapters are no longer auto-discovered from private directories; configure `cli_dispatch_script` or `AXON_CLI_DISPATCH_SCRIPT` explicitly.
- **Pinned `pool.toml` schema**: `schema_version = 1` enforces allowlisted `api_key_env` prefixes/suffixes, blocks sensitive header literals, and rejects non-public endpoints unless `allow_private_network = true` is explicitly set.
- **Database compatibility**: Legacy `v0.1.0`–`v0.1.4` SQLite databases continue to open cleanly in strict read-only mode (`query_only = ON`) across `axon replay` and `axon recover`; read-write opens apply strictly additive migrations.

## [0.2.0-rc.1] - 2026-12-23

Offline release candidate establishing verified Windows sandbox enforcement, build identity tracing, and host onboarding flows.

### Added
- **Build Identity & First-Run Kit**: `axon version --json` (reporting `gitCommit`, `gitStatus`, `cargoLockSha256`, `target`, `toolchain`, and live `binarySha256`), `docs/FIRST-RUN.zh-CN.md`, and `scripts/first-run/` (`start.mjs`, `package-candidate.mjs`).
- **Host Onboarding & MCP Surface**: `axon setup` (consent-based local browser setup for Codex, DSH, and Antigravity), `axon mcp` (offline/native/external-pool stdio server, `--hook`, `--instructions`, `--board-dir`), `axon hook`, and `axon topology` (zero-JS SVG DAG renderer).
- **Windows Sandbox & Execution Policy**: `axon-security` minimum levels (`L0`–`L3`), `axon doctor` read-only host inventory, `axon-sandbox` Windows LPAC + Job isolation with per-swarm `preview`/`run`/`status`/`scale`/`stop` controls, and isolated Rust bootstrap self-verification tests.
- **Diagnostics & Formal Baseline**: `axon inspect` redacted timeline replay and HTML/text/JSON export; Lean 4 budget model (`verification/BudgetModel.lean`) with Rust conformance tests; `scripts/rc-acceptance.mjs`.
- **Licensing Clarity**: Dual-scoped tree (`AGPL-3.0-only` for core runtime under `crates/`, `MIT` for independent `sdk/` and `examples/`), `CLA.md`, `COMMERCIAL.md`, and `TRADEMARK.md`.

### Changed
- `axon-monty` remains compile-time opt-in (`--features monty-experimental`) and requires L3 (blocked at runtime without a VM backend).
- Hardened workspace identity, settlement-before-delivery, cost provenance, and worktree ownership guards across `axon-core`, `axon-store`, `axon-swarm`, and `axon-cli`.

## [0.1.0] - 2026-12-22

Initial deterministic Rust runtime foundation (covering incremental milestones `v0.1.0` through `v0.1.9`).

### Added
- **Core Runtime & Storage (`axon-core`, `axon-store`)**: Zero-IO four-state delivery machine (`executionStatus`, `verificationStatus`, `mergeStatus`, `deliveryStatus`), checked multi-unit integer budget ledger with `unknown_pending` holds, SHA-256 canonical digests, seeded property tests + delta-debugging shrinker, and SQLite WAL (`synchronous = FULL`, `foreign_keys = ON`) persistence with idempotency keys, persistent scheduler queue (`task_queue`), fenced leases (`worker_leases`), and strict read-only replay (`query_only = ON`).
- **Benchmarking & Verification (`axon-bench`, `axon-cli`)**: Strict corpus validator (path traversal/ADS/symlink guards), frozen SHA-256 corpus identity (`builtin`, `w4_23`, `base100`), bounded `node --test` TAP runner, offline `demo`/`run`/`recover`/`replay`/`compare`/`soak` CLI commands, and `scripts/acceptance.mjs`.
- **Providers & Routing (`axon-provider`, `axon-router`)**: `Provider` trait, loopback HTTP/1.1 + SSE client, `BackpressureLimiter`, `CircuitBreaker`, `OfflineReplayProvider`, default-disabled `LegacyAxonAdapter`, and `SingleModel` vs `LowCostEscalate` strategy comparison.
- **Context & Multi-Worker Swarm (`axon-context`, `axon-swarm`)**: Tree-sitter incremental JS/MJS indexing, persistent SHA-256 content-addressed cache, git-aware sync/invalidation, dependency pruning with fallback, multi-wave DAG validator/orchestrator, parallel isolated Git worktrees, and non-destructive targeted rollback.
