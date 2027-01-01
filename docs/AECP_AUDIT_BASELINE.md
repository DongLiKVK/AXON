# AECP V1.0 R0 只读审计基线报告

> **状态标签图例**：`已实现`（仓库已有代码并有证据）｜`已冻结`（V1.0 契约已定稿，不可破坏）｜`草案`（设计待收敛/待评审）｜`计划实现`（Wave 2 排期中）｜`模拟验证`（仅通过离线仿真/Mock 校验）｜`待真实GPU验证`（未在物理 GPU/LAN 节点实测）｜`暂不支持`（V1.0 明确范围外）
>
> **重要声明**：离线模拟通过 ≠ 真实 GPU 验证；56GB 为 7 张独立 8GB 显卡总和，不可直接视作单卡连续显存。
>
> **角色定义**：**SMS** = Synoe Memory System（记忆/向量化/重排序/知识库）；**SCM** = Synoe Code Model（代码模型压缩/蒸馏/QLoRA/微调/量化/剪枝/评测）；**Synoe** = AI 自主工程开发与验证；**AxonInternal** = 调度器内部控制面。

- **当前文档状态**：`已实现`（基线审计证据来自只读核查，记录于板内 #7 / #8 / #9 / #10 / #11）
- **审计基线工作树**：`D:\DSH program\axon-rs\.local\worktrees\aecp-v1`
- **分支 / Base SHA**：`feat/aecp-v1` @ `90819edf59f2a423eba3e4150041d8a8415f8ad4` (`90819ed`, clean)
- **Axon 记忆追踪 ID**：`20261230-143153-3d02b4a1`
- **单一事实源**：与自动生成的 [docs/REPO_MAP.md](REPO_MAP.md) 及 `scripts/module_manifest.json` 保持一致；严禁手改黑名单文件。

---

## 1. 测试与代码健康基线（#10 实测）

- **健康检查**：`python -I -B -X utf8 scripts/check_code_health.py` → `PASS`
  - 规模：`293 .rs files across 16 crates`（`axon-core`、`axon-store`、`axon-pool-scheduler`、`axon-pool-daemon`、`axon-pool-transport`、`axon-pool-worktree`、`axon-pool`、`axon-provider`、`axon-router`、`axon-security`、`axon-sandbox`、`axon-bench`、`axon-context`、`axon-swarm`、`axon-monty`、`axon-cli`）
  - 棘轮：`ratchets: prod=0, inline_test=0, long_fn=17 | violations=0, soft_warns=46, ratchet_warns=0`
- **离线单测基线**（`cargo test --locked --offline -p <crate> --lib`，全部 `EXIT=0`，总耗时 `1m28s`）：

| Crate | 结果 | Wall Time | Run Time |
| --- | --- | ---: | ---: |
| `axon-core` | `12 passed; 0 failed; 0 ignored` | `18.13s` | `0.05s` |
| `axon-store` | `20 passed; 0 failed; 0 ignored` | `17.11s` | `2.69s` |
| `axon-pool-scheduler` | `30 passed; 0 failed; 0 ignored` | `37.61s` | `0.05s` |
| `axon-pool-daemon` | `33 passed; 0 failed; 0 ignored` | `14.55s` | `0.14s` |

- **既有硬件/LAN 配置核查**：仓库内**不存在**物理节点/GPU UUID/MAC 硬件清单文件，仅存在：
  - `scripts/cost-audit/pool.audit.template.toml`（无密钥 `PoolConfig` `schema_version = 1` 模板，末尾含注释掉的 `lan-qwen35-9b` OpenAI 兼容端点示例）
  - `scripts/swarm-scale/lan-gpu-bench.mjs`（零依赖 LAN GPU 并发基准脚本，经 `AXON_LAN_GPU_BASE_URL` 调用 `GET /cluster/status` 与 `POST /cluster/wake`，内含脱敏逻辑）
  - 电源控制参考：`crates/axon-pool-daemon/src/daemon/local_power_api.rs`、`crates/axon-pool/tests/local_power_control_daemon.rs`、`crates/axon-cli/tests/topology.rs`

---

## 2. 七项 R0 审计产出摘要

### 2.1 当前能力清单（#7 / #8 / #9）

| 子系统 | 现有能力（已核实 file:line） | 关键缺口（面向 AECP V1.0） | 状态 |
| --- | --- | --- | --- |
| 核心状态机 (`axon-core`) | `KernelState`（`state.rs:334-534`，10 态 `TaskPhase` + `FourState` + `BudgetBalances`，受 Kani+Lean4+BFS 锁死）；`ManagedTaskStateMachine`（`synoe_state.rs:116-379`，7 态 `ControlState` + 6 态 `SynoeTerminalState`，未接 daemon）；12 种信封 `synoe_protocol.rs:12-168`（`LEGACY_STAGE_MAX_BYTES=6144`） | 无 15 态 GPU/节点资源生命周期、无 30 项 `WorkloadKind`、无 P0-P5、无抢占与电源建议纯模型 | `已实现` |
| 持久化与租约 (`axon-store`) | 主库 `SCHEMA_SQL` 16 表（WAL+FULL+FK+busy_timeout=5000，`schema.rs:7-338`）；三类租约：`task_queue`/`worker_leases`（单调 `fencing_epoch` + `dispatched` 防盲重派）、`wave_file_leases`（字典序原子路径锁）、`slot_health`；`managed_jobs` 存 `(pid, process_create_time)` 防复用；`SynoeControlStore` 独立 7 表 + `StopGate` | `dispatch_log`/`slot_health` 高度面向 LLM slot；无 `aecp_*` 节点/GPU UUID/显存租约/历史性能表；无 `worker_release_acked` 宽限回收机制 | `已实现` |
| 调度与路由 (`axon-pool-scheduler` / `transport` / `router`) | `PoolScheduler`（HTTP OpenAI + CLI 双轨槽位）；2 种调度模式 `OnlineFeedback`/`LegacyStatic`；2 级优先级 `Foreground`/`Background`；`model_rewrite`/`exactModelLock`；`QuotaDomainController`（429/502 熔断）；`FailureDomainTracker`（铁律：**禁主动探 `cli:`**）；`HostGuard`（仅本机 CPU/RAM） | 无节点/GPU 一级实体（`PoolConfig` schema v1 无 GPU UUID/VRAM/温度/功耗）；无 6 种调度模式与 7 维评分；无 P0-P5 抢占与电源状态机 | `已实现` |
| HTTP API / MCP / 电源 / 安全 (`axon-pool-daemon` / `axon-security`) | loopback `TcpListener` HTTP/1.1；`/api/*` + `/mcp`（14 工具）+ `/v1/{models,chat/completions}`；`check_ui_or_control_auth`（Bearer `control_token` 或 `X-Axon-Ui-Token`+Origin）；`local_power_api` 调下游 `/cluster/{status,wake,poweroff,reboot}`（禁云元数据 IP、L0 脱敏）；`dashboard.rs` CSP 禁外链/零 `innerHTML` | 无 `/v1/compute/*` 端点；无统一 HTTP `Idempotency-Key` 解析器；Dashboard 无中文算力资源管理中心；无独立 Mock Compute Server | `已实现` |

### 2.2 直接复用模块

- `axon_core`: `sha256_hex`、`validate_id`、`is_valid_sha256_hex`、`ContentRef`、`FORBIDDEN_PAYLOAD_FIELDS`、`BudgetBalances` 守恒模式
- `axon_store`: `schema::{configure_wal, configure_read_only}`、`to_i64` 守卫、`StopGate`/`EventNotifier`/`SubscriberCursor`、`wave_file_leases` 字典序原子事务模式、`managed_jobs` 防 PID 复用模式
- `axon_pool_transport`: `retry_after`、`policy_profile`（SHA-256 + 16 层回滚栈）、`adaptive_admission`、`host_guard`、`synoe_egress::ControlledEgressGate`（单调 `generation` fencing 范式）
- `axon_pool_scheduler`: `failure_domain`（不探 `cli:`）、`model_rewrite`、`synoe_quota_domain`、`endpoint_admin`（密钥仓脱敏/TOML 无密钥）
- `axon_pool_daemon`: `http_api::{check_ui_or_control_auth, check_bearer_header, is_safe_loopback_origin}`、`local_power_api`（SSRF 防护与 `/cluster/*` 协议）、`dashboard.rs`（`el()`/`uiHeaders()`/主题变量/`powerArmed` 二次确认范式）
- `axon_security`: `l0_redact::redact_text_lossless`、`scope_projection`（`restrictedScopes`）

### 2.3 仅作最小胶水的扩展模块（严守 1200 行硬限）

| 文件 | 现有 ProdL | 硬限余量 | 允许改动范围 |
| --- | ---: | ---: | --- |
| `crates/axon-core/src/lib.rs` | 50 | 1150 | +1 行 `pub mod compute;`（不动既有导出与形式化路径） |
| `crates/axon-store/src/lib.rs` | 50 | 1150 | +1 行 `pub mod compute;` |
| `crates/axon-pool-scheduler/src/lib.rs` | 53 | 1147 | +1 行 `pub mod compute;` |
| `crates/axon-pool/src/lib.rs` | 103 | 1097 | +1 行 `pub use axon_pool_scheduler::compute;` |
| `crates/axon-pool-daemon/src/daemon.rs` | 822 | 378 | +`compute` 字段初始化（约 15 行） |
| `crates/axon-pool-daemon/src/daemon/http_api.rs` | 889 | 311 | +`mod compute_api;` 及 `try_handle_subrouters` 1 行分发 |
| `crates/axon-pool-daemon/src/dashboard.rs` | 1091 | 109 | <= 12 行（`#[path]` + Tab 占位 + `.replace("__AXON_COMPUTE_*__")`） |
| `crates/axon-cli/src/main.rs` | 472 | 728 | +`Commands::Compute` 路由（约 10 行） |
| `crates/axon-cli/src/cli_dispatch.rs` | 812 | 388 | +`Compute` 子命令分发（约 10 行） |

### 2.4 热文件余量清单（严禁塞入 AECP 新逻辑）

根据 `docs/REPO_MAP.md` 与 `scripts/module_manifest.json`（`prod_hard_lines = 1200`，`fn_hard_lines = 120`，`inline_test_hard_lines = 300`）：

| 热文件 | ProdL | 余量 | 保护/约束标签 |
| --- | ---: | ---: | --- |
| `crates/axon-pool-daemon/src/daemon/dispatch.rs` | 1190 | **10** | 极紧，严禁修改 |
| `crates/axon-pool-worktree/src/worktree.rs` | 1190 | **10** | `test_guard`，严禁修改 |
| `crates/axon-pool-transport/src/cli_driver.rs` | 1186 | **14** | 极紧，严禁修改 |
| `crates/axon-pool-worktree/src/http_writer.rs` | 1183 | **17** | 极紧，严禁修改 |
| `crates/axon-pool-transport/src/http.rs` | 1170 | **30** | 极紧，严禁修改 |
| `crates/axon-pool-daemon/src/daemon/dispatch_race.rs` | 1158 | **42** | 极紧，严禁修改 |
| `crates/axon-router/src/online.rs` | 1155 | **45** | `test_guard`，严禁修改 |
| `crates/axon-pool-transport/src/synoe_egress.rs` | 1120 | **80** | 极紧，严禁修改 |
| `crates/axon-pool-daemon/src/dashboard.rs` | 1091 | **109** | 仅允许极小占位扩展（见 2.3） |
| `crates/axon-core/src/synoe_state.rs` | 1061 | **139** | 偏紧，严禁塞入 AECP 逻辑 |
| `crates/axon-pool-transport/src/config.rs` | 1061 | **139** | 偏紧，严禁修改 |
| `crates/axon-store/src/synoe_control.rs` | 1021 | **179** | 偏紧，严禁塞入 AECP 逻辑 |
| `crates/axon-pool-scheduler/src/mission_exec.rs` | 995 | **205** | `public_api_guard`, `test_guard` |
| `crates/axon-pool-scheduler/src/scheduler.rs` | 985 | **215** | `test_guard` |
| `crates/axon-store/src/store.rs` | 931 | **269** | `lean4`, `protocol_model_check`, `test_guard` |
| `crates/axon-core/src/synoe_protocol.rs` | 827 | **373** | 冻结 12 信封与 6144B 限制 |
| `crates/axon-core/src/state.rs` | 652 | 548 | `kani`, `lean4`, `protocol_model_check`, `test_guard` |
| `crates/axon-core/src/budget.rs` | 471 | 729 | `kani`, `lean4`, `protocol_model_check`, `test_guard` |
| `crates/axon-core/src/path.rs` | 182 | 1018 | `kani`, `test_guard` |

### 2.5 新增正交模块规划（`计划实现`）

- `crates/axon-core/src/compute/`：`mod.rs`、`error.rs`、`state.rs`、`workload.rs`、`types.rs`、`request.rs`
- `crates/axon-store/src/compute/`：`mod.rs`、`schema.rs`（`aecp_*` 8 表）、`registry.rs`、`leases.rs`、`perf_history.rs`
- `crates/axon-pool-scheduler/src/compute/`：`mod.rs`、`scorer.rs`、`orchestrator.rs`、`simulator.rs`
- `crates/axon-pool-daemon/src/daemon/`：`compute_api.rs`、`compute_api_handlers.rs`
- `crates/axon-pool-daemon/src/`：`dashboard_compute.rs`、`dashboard_compute_js.rs`
- `crates/axon-cli/src/`：`compute_cmd.rs`
- `docs/` & `docs/schemas/`：本文档集及机器可读 JSON Schema 与兼容性样例

### 2.6 架构冲突点与裁判黑名单边界

**裁判只读黑名单（严禁任何修改，来源：`docs/REPO_MAP.md:83-98`）**：
- `crates/axon-core/src/kani_proofs.rs`（6 个 Kani proof：结算/路径/账本守恒/冻结保护/8步交付/回放幂等）
- `crates/axon-store/tests/protocol_model_check.rs`（BFS 全状态空间：租约围栏/TTL/unknown_held/merge/rollback/recover）
- `verification/{BudgetModel,DeliveryModel,StagingLeaseModel}.lean`
- `crates/axon-pool/src/{file_budget,test_guard}.rs`、`crates/axon-pool-worktree/src/{file_budget,test_guard}.rs`
- `scripts/check_code_health.py`、`scripts/file_budget.json`、`scripts/module_manifest.json`（仅允许 `--tighten`/`--sync-map` 自动更新）
- `scripts/evolution/select.mjs`、`scripts/self-repair/trial.mjs`
- 所有 `*hidden*` 测试路径

**关键冲突决策**：
1. **不新建 `crates/axon-compute`**：`scripts/check_code_health.py:1395-1404` 强制校验 `crates/*/Cargo.toml` 必须在黑名单文件 `scripts/file_budget.json` 的 `crate_dependency_rules.crates` 白名单内，否则直接报 `crate_dag: undeclared crate`。改用现有四层 DAG 的 `compute/` 正交子模块（详见 [AECP_ARCHITECTURE.md](AECP_ARCHITECTURE.md)）。
2. **不改 `KernelState` / `FourState` / `BudgetBalances`**：仅通过可选外键 `kernel_run_id` 引用；未经完整证据链严禁回写 `DeliveryStatus::Delivered`。
3. **不混用 `dispatch_log` / `tasks` / `attempts`**：避免破坏 `replay_verify` 逐列全等对账，全部落独立 `aecp_*` 表。
4. **不主动探测 `cli:` 槽位**：遵守 `failure_domain.rs` 铁律，AECP 健康探针与电源建议仅限注册在 `aecp_nodes` 的物理/LAN 计算节点。
5. **契约口径收敛说明**：早期 R0 架构汇总（#11）曾草案 29 类 Workload 与另一组 15 态命名；Wave 2.1 冻结契约（#12 / #13 / #14）已统一修正并锁定为 **15 态 `OFFLINE..DISABLED`**、**5 大类 30 项 `WorkloadKind`**、**6 种 `SchedulingMode`**（`auto_balanced`..`manual_reservation`）与准确角色映射（SMS / SCM / Synoe / AxonInternal）。

### 2.7 向后兼容与分阶段迁移/回滚

- **兼容性保证**：`pool.toml` `schema_version = 1`、`EndpointConfig`/`CliAccountConfig`/`PolicyProfile`（SHA-256 摘要）、`PoolStatusReport`、`/api/*`、`/v1/models`、`/v1/chat/completions`、14 个 MCP 工具、`p0_daemon_gates.rs`、`dashboard.rs` 零外链/零 `innerHTML` 单测、`checked-lan/2`、`LEGACY_STAGE_MAX_BYTES=6144` 均零破坏。
- **迁移/回滚概要**：详见 [AECP_ARCHITECTURE.md](AECP_ARCHITECTURE.md#6-迁移与回滚方案)。
