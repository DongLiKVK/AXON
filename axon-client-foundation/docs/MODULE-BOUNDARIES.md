# Axon Client Foundation — Module Boundaries & Ownership Matrix

This document defines the unified 11-module architecture for `axon-client-foundation`. It enforces an **acyclic dependency DAG** and **zero-duplication single ownership** while reconciling four upstream reference lineages:

1. `openai/codex` (`52baeae2e1fde193e0f879f33ba5c5e39d385686`)
2. `dsh-live-compact` (`v1.2.2`)
3. `dsh-ops` (`v0.5.11`, commit `cf918fdebcc257ce77e09c0170d4c78740a92540`)
4. `MemKernel` (`v1.1.0`)

---

## 1. Acyclic 11-Module Dependency DAG

```mermaid
flowchart TD
    tests["tests (integration harness)"]
    obs["axon-observability"]
    gw["axon-gateway"]
    budget["axon-budget"]
    livecut["axon-live-cut"]
    cache["axon-cache"]
    memory["axon-memory"]
    context["axon-context"]
    session["axon-session"]
    ops["axon-ops-adapter"]
    proto["axon-protocol (leaf)"]

    ops --> proto
    session --> proto
    context --> proto
    memory --> proto
    budget --> proto
    obs --> proto

    cache --> proto
    cache --> context

    livecut --> proto
    livecut --> session
    livecut --> context
    livecut --> cache

    gw --> proto
    gw --> cache
    gw --> budget
    gw --> obs

    tests --> proto
    tests --> ops
    tests --> session
    tests --> context
    tests --> cache
    tests --> livecut
    tests --> memory
    tests --> budget
    tests --> gw
    tests --> obs
```

### Strict DAG Invariants
- **`axon-protocol`** is the universal leaf crate: it depends on **zero** sibling crates and **zero** network/filesystem runtimes.
- **No upward or lateral cycles**:
  - `axon-ops-adapter`, `axon-session`, `axon-context`, `axon-memory`, `axon-budget`, and `axon-observability` depend **only** on `axon-protocol`.
  - `axon-cache` depends only on `axon-protocol` and `axon-context`.
  - `axon-live-cut` depends only on `axon-protocol`, `axon-session`, `axon-context`, and `axon-cache`.
  - `axon-gateway` depends only on `axon-protocol`, `axon-cache`, `axon-budget`, and `axon-observability`.
  - `tests` is the top-level integration verification crate; no production crate may depend on `tests`.
- **Workspace Isolation**: No crate in `axon-client-foundation/` may depend on `../crates/*` or inherit the outer repository's `Cargo.toml`.

---

## 2. Module Responsibilities

| # | Module | Layer | Direct Sibling Deps | Single Responsibility |
|---|---|---|---|---|
| 1 | `axon-protocol` | L0 (Leaf) | None | Wire types, semver negotiation, `TrustTier`, `AttributedFragment`, `AttachmentRef`, `CanonicalSegment`, tool/exec contracts, `PromptPlan`, `UsageProvenance`, `ProviderUsageReceipt`, `ProviderCapabilities` (6 probes), versioned `GatewayRequest`/`GatewayResponse`/`GatewayStreamEvent`, `ProtocolError`. |
| 2 | `axon-ops-adapter` | L1 | `axon-protocol` | Clean-room adapter for `dsh-ops v0.5.11` (`cf918fd`): tool registration, schema validation, `ExecDecision` policy evaluation, and typed tool dispatch. Rejects legacy `FastCtx`, `background`, and `ops_job_*`. |
| 3 | `axon-session` | L1 | `axon-protocol` | Pure-Rust append-only session/rollout ledger, `SessionMode` transitions (`ColdStart`/`WarmSession`/`ResumedSession`), and `ConfirmedWatermark` persistence and replay. |
| 4 | `axon-context` | L1 | `axon-protocol` | Fragment ingestion, `TrustTier` normalization (`Agent < Tool < User`), content-addressed SHA-256 `AttachmentRef` storage, and deterministic `CanonicalSegment` rendering. |
| 5 | `axon-memory` | L1 | `axon-protocol` | Clean-room `MemKernel v1.1.0` contract: durable cross-session memory read/write, provenance tagging, and recall output strictly as `SegmentKind::MemoryRecall` fragments. |
| 6 | `axon-budget` | L1 | `axon-protocol` | Token/cost budget enforcement, receipt ledger keyed by `UsageProvenance`, and strict gating so `SimulatedMockServer` or `EstimatedUnavailable` never count as real billing receipts. |
| 7 | `axon-observability` | L1 | `axon-protocol` | Vendor-neutral structured JSONL event/trace sink, latency metrics, capability probe logs, and rollout audit export (no OTLP/Statsig lock-in). |
| 8 | `axon-cache` | L2 | `axon-protocol`, `axon-context` | Deterministic prefix canonicalization, SHA-256 prefix fingerprinting, cache-breakpoint planning, and prefix-stability diff diagnostics. |
| 9 | `axon-live-cut` | L3 | `axon-protocol`, `axon-session`, `axon-context`, `axon-cache` | Clean-room `dsh-live-compact v1.2.2` engine: live-cut compaction triggers, watermark-preserving history folding, and prefix-cache-friendly `PromptPlan` regeneration. |
| 10 | `axon-gateway` | L3 | `axon-protocol`, `axon-cache`, `axon-budget`, `axon-observability` | Pure-Rust HTTP/1.1 + `rustls` (`ring`, `webpki-root-certs`) provider transport, SSE stream decoding, 6-probe capability discovery, and `ProviderUsageReceipt` extraction. |
| 11 | `tests` | L4 | All 10 crates | Offline end-to-end integration tests, loopback mock HTTP/SSE provider server (`UsageProvenance::SimulatedMockServer`), DAG/boundary regression checks. |

---

## 3. Zero-Duplication Ownership Matrix

| Concern | Authoritative Owner | Reconciled Upstream Lineage | Explicitly Prohibited Elsewhere |
|---|---|---|---|
| Wire DTOs & semver negotiation | `axon-protocol` | `openai/codex` (`52baeae` `app-server`) | No duplicate request/response/receipt/capability structs in `axon-gateway`, `axon-session`, or `axon-ops-adapter`. |
| Tool schema & exec policy (`Allow`/`PromptUser`/`Deny`) | `axon-ops-adapter` (types in `axon-protocol`) | `dsh-ops` (`v0.5.11` / `cf918fd`) + `codex` `execpolicy` | No shell/exec policy heuristics in `axon-gateway`, `axon-context`, or `axon-session`. No `FastCtx`, `background`, or `ops_job_*`. |
| Session log & `ConfirmedWatermark` | `axon-session` | `openai/codex` (`52baeae` `rollout`/`thread-store`) | No parallel SQLite thread store; no watermark mutation inside `axon-gateway` or `axon-memory`. |
| Fragment attribution, `TrustTier`, & SHA-256 attachments | `axon-context` | `openai/codex` (`52baeae` `context-fragments`/`attachment-store`) | No raw attachment blobs in `axon-session` logs or `axon-memory` indices; no untrusted fragment promotion. |
| Prefix fingerprinting & cache breakpoints | `axon-cache` | `dsh-live-compact` (`v1.2.2`) + `codex` prompt stability | No ad-hoc prompt hashing in `axon-gateway` or `axon-live-cut`. |
| Live-cut compaction & summary folding | `axon-live-cut` | `dsh-live-compact` (`v1.2.2`) | No compaction logic inside `axon-session`, `axon-context`, or `axon-memory`. |
| Cross-session durable memory (read/write/recall) | `axon-memory` | `MemKernel` (`v1.1.0`) + `codex` `memories/{read,write}` | No cross-session memory storage inside `axon-session` or `axon-live-cut`. |
| Token accounting & provenance-gated budgets | `axon-budget` | Clean-room Axon requirement | No silent mixing of `RealProviderReceipt` and `SimulatedMockServer` in `axon-gateway` or `axon-observability`. |
| HTTP/TLS transport, SSE, & 6-item capability probes | `axon-gateway` | `openai/codex` (`52baeae` `model-provider`) | No HTTP clients, TLS configs, or vendor headers outside `axon-gateway`. |
| Structured traces & diagnostic audit logs | `axon-observability` | `openai/codex` (`52baeae` `diagnostics`/`rollout-trace`) | No OTLP/Statsig dependencies; no direct stdout logging in library crates. |
| End-to-end & mock-server verification | `tests` | Clean-room Axon verification | No mock server or test-only provenance overrides compiled into production crates. |
