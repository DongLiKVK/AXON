# AECP V1.0 总体架构设计

> **状态标签图例**：`已实现`（仓库已有代码并有证据）｜`已冻结`（V1.0 契约已定稿，不可破坏）｜`草案`（设计待收敛/待评审）｜`计划实现`（Wave 2 排期中）｜`模拟验证`（仅通过离线仿真/Mock 校验）｜`待真实GPU验证`（未在物理 GPU/LAN 节点实测）｜`暂不支持`（V1.0 明确范围外）
>
> **重要声明**：离线模拟通过 ≠ 真实 GPU 验证；56GB 为 7 张独立 8GB 显卡总和，不可直接视作单卡连续显存。
>
> **角色定义**：**SMS** = Synoe Memory System（记忆/向量化/重排序/知识库）；**SCM** = Synoe Code Model（代码模型压缩/蒸馏/QLoRA/微调/量化/剪枝/评测）；**Synoe** = AI 自主工程开发与验证；**AxonInternal** = 调度器内部控制面。

- **当前文档状态**：`已冻结`（架构分层与边界已冻结；`axon-{core,store,pool-scheduler}::compute`、`/v1/compute/*`、`dashboard_compute*`、`axon compute mock-server|sim` 为 `已实现（离线模拟验证通过，真实GPU待授权验证）`）

---

## 1. 设计目标与边界声明

AECP（Axon Elastic Compute Plane）V1.0 为 **Synoe**、**SMS**、**SCM** 提供统一的局域网异构算力资源管理、确定性调度、单调围栏租约、只读预演（`/preview`）、电源建议与可审计观测能力。

- **显存物理真实性原则**：即使集群拥有 7 张 8GB 独立 GPU（总计 56GB 分布式物理显存），也**严禁**将多卡显存直接视作单卡连续显存；所有单卡模型加载、QLoRA 训练、蒸馏和推理准入均以单张物理 GPU 的 `vram_available_mib` 与显存预留为准。
- **验证真实性原则**：离线离散事件仿真（7/14/30 节点）与 loopback Mock Compute Server 通过，仅代表 `模拟验证`，**不等价于**物理 GPU、驱动、CUDA、PCIe、温度传感器、网络挂载或 WoL 电源的 `待真实GPU验证`。
- **零侵入原则**：既有 `KernelState`、`FourState`、`BudgetBalances`、`replay_verify`、14 个 MCP 工具、`pool.toml` `schema_version = 1` 及线上 4771 实例保持零破坏。

---

## 2. 为什么不新建 `crates/axon-compute`（实证决策）

状态：`已冻结`

经对仓库构建门禁与裁判黑名单的实证核查，V1.0 **否决**直接新建独立 crate `crates/axon-compute`，理由如下：

1. **硬门禁拦截**：`scripts/check_code_health.py:1395-1404` 强制遍历 `crates/*/Cargo.toml` 并校验 crate 名是否登记在 `scripts/file_budget.json` 的 `crate_dependency_rules.crates` 白名单中（`scripts/file_budget.json:55-128`），未登记会直接触发硬违规：
   - `crate_dag: undeclared crate 'axon-compute' under 'crates' (add to crate_dependency_rules.crates)`
   - 以及消费方的 `crate_dag: disallowed dependency ... -> axon-compute`
2. **裁判黑名单约束**：`scripts/file_budget.json` 与 `scripts/check_code_health.py` 均列在裁判只读黑名单（`docs/REPO_MAP.md:83-98`），严禁普通开发或进化任务为换取通过而修改。
3. **锁文件约束**：新增 workspace crate 会改动 `Cargo.toml` 成员列表与 `Cargo.lock`，影响 `--locked --offline` 验证路径。
4. **演进预留**：V1.0 采用现有四层 DAG 下的 `compute/` 正交子目录；所有新增类型、SQL 表（`aecp_*`）、HTTP 路由（`/v1/compute/*`）与 UI 模块（`dashboard_compute*`）均零侵入既有业务代码。未来若仓库治理流程正式放行白名单，可零重构整体抽离为独立 `crates/axon-compute`。

---

## 3. 四层 DAG 复用架构

状态：`已实现（离线模拟验证通过，真实GPU待授权验证）`（模块边界 `已冻结`）

```mermaid
flowchart TD
    subgraph L4["Layer 4: 接入与展示层 (axon-pool-daemon / axon-cli)"]
        API["daemon::compute_api* (/v1/compute/*)"]
        UI["dashboard_compute* (中文算力资源管理中心)"]
        CLI["axon-cli::compute_cmd (mock-server / sim / status)"]
    end
    subgraph L3["Layer 3: 调度与仿真层 (axon-pool-scheduler::compute)"]
        SC["scorer (6模式 / 7维权重 / 只读 preview)"]
        OR["orchestrator (状态机 / 抢占 / 电源建议)"]
        SIM["simulator (7/14/30 节点离线仿真)"]
    end
    subgraph L2["Layer 2: 持久化与租约层 (axon-store::compute)"]
        DB["aecp_* 8 表 WAL Schema"]
        REG["registry (节点 / GPU UUID / 模型)"]
        LS["leases (generation / fencing_token CAS)"]
        PH["perf_history (历史性能库)"]
    end
    subgraph L1["Layer 1: 零 IO 纯领域层 (axon-core::compute)"]
        ST["state (15 态状态机 + 迁移校验)"]
        WL["workload (5大类 30项 Workload + P0-P5)"]
        TY["types / request / error (冻结契约模型)"]
    end
    EXT["外部调用方: Synoe / SMS / SCM"] --> API
    API --> SC
    API --> OR
    UI --> API
    CLI --> SIM
    CLI --> API
    SC --> REG
    OR --> LS
    OR --> REG
    OR --> PH
    SIM --> SC
    DB --> ST
    REG --> TY
    LS --> ST
    PH --> TY
```

| 层级 | 模块落位 | 职责 | 禁止触碰 | 状态 |
| --- | --- | --- | --- | --- |
| L1 纯领域 | `crates/axon-core/src/compute/` | 15 态状态机、30 项 Workload、P0-P5、6 种模式、7 维权重、租约/节点/GPU/请求/错误纯类型 | `state.rs`、`budget.rs`、`path.rs`、`kani_proofs.rs`、`synoe_state.rs`、`synoe_protocol.rs` | `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| L2 存储 | `crates/axon-store/src/compute/` | `AECP_SCHEMA_SQL` 8 张 `aecp_*` 表、WAL/FULL/FK、节点与 GPU 注册、CAS 租约与宽限回收、幂等表、性能历史 | `schema.rs` 既有 16 表、`store.rs` `replay_verify`、`protocol_model_check.rs` | `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| L3 调度 | `crates/axon-pool-scheduler/src/compute/` | 6 模式确定性评分、严格无副作用 `preview()`、抢占规划、电源建议、7/14/30 节点离线仿真 | `online.rs`、`scheduler.rs` 既有 LLM 路由、`failure_domain.rs`（禁探 `cli:`） | `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| L4 接入 | `axon-pool-daemon::daemon::compute_api*`、`dashboard_compute*`、`axon-cli::compute_cmd` | `/v1/compute/*` subrouter、鉴权/Origin/幂等/L0 脱敏、中文管理面板、Mock Server 与 `sim` CLI | `dispatch.rs`、`dispatch_race.rs`、`openai_gateway.rs`、既有 14 MCP 工具 | `已实现（离线模拟验证通过，真实GPU待授权验证）` |

### 3.1 直接复用与隔离说明

- **复用的既有能力**（`已实现`）：`sha256_hex`、`configure_wal`、`configure_read_only`、`to_i64`、`StopGate`、`l0_redact::redact_text_lossless`、`check_ui_or_control_auth`、`is_safe_loopback_origin`、`local_power_api` SSRF 防护与 `/cluster/*` 协议、`dashboard.rs` 的 `el()`/`uiHeaders()`/主题 CSS 变量/`powerArmed` 二次确认模式。
- **与 `KernelState` 隔离**：`aecp_*` 仅通过可选 `kernel_run_id` 引用 `KernelState`，严禁借算力完成状态跳过验证/基线/合并/合并后验证直接写入 `DeliveryStatus::Delivered`。
- **与 `wave_file_leases` 隔离**：文件级路径锁归属代码工程修改协调；`aecp_*` 租约锁定物理/逻辑计算资源（节点、GPU UUID、VRAM、CPU 核数、内存），二者正交。
- **与 `cli:` 槽位隔离**：严格遵守 `failure_domain.rs` 铁律，严禁对任何 `cli:` 账号发起主动健康探测或电源控制。

---

## 4. 无盘节点与 CPU / 存储 / 网络协调

状态：`草案`（数据模型字段 `已冻结`，运行期探针与调度联动 `待真实GPU验证`）

实际局域网集群可能包含无本地持久化磁盘（无盘/PXE/网络启动）或存储受限的计算节点。AECP V1.0 采用显式资源视图协同：

1. **无盘节点声明**：在 `NodeRecord.tags` / `capabilities` 中显式标记 `diskless`、`nfs_ro` 或 `tmpfs_only`，并将 `insufficient_storage` 作为标准等待原因（`WaitReason`）、`storage_insufficient` 作为标准错误码（`ErrorCode`）。
   - 无盘节点禁止调度要求本地持久化 checkpoint 或大规模临时数据集写入的训练任务（如 SCM `qlora_training`），除非任务声明了远端/共享存储挂载路径且容量校验通过。
   - 无盘节点的模型权重缓存依赖内存盘或网络只读挂载；节点重启后 `loaded_models` 必须重置并经健康核验（`verified = true`）后才能回 `IDLE`。
2. **CPU 池视图（`CpuPoolView`）**：跟踪节点 `cpu_cores`、`cpu_threads`、`cpu_usage_pct`（缺失为 `null`）、`memory_total_mib`、`memory_available_mib`，支持 SMS 在 GPU 不可用时执行受控 CPU 降级（如低并发 `embedding` / `document_processing`）以及 SCM/Synoe 的 `compilation`、`unit_test`、`static_analysis`。
3. **存储与网络视图（`StorageNetworkView`）**：记录 `network_status`、共享存储可用性、模型权重分发与检查点写入的网络代价，计入 7 维评分中的 `network_cost`（权重 5%）。
4. **缺省监控诚实性**：无法采集到的监控字段（CPU 利用率、GPU 利用率、显存利用率、温度、功耗、今日耗电量）**必须**返回 `null` 并在 UI 显示“不可用 / 暂不可用”，**严禁**伪造 `0`。

---

## 5. 电源建议边界（严格建议模式）

状态：`已冻结`（策略接口 `已实现（离线模拟验证通过，真实GPU待授权验证）`；物理电源/WoL 联调 `待真实GPU验证`）

- **核心原则**：AECP 调度器输出的 `PowerAdvisory` 的 `recommended_only` 字段**恒为 `true`**。调度器**绝不自动关机、休眠、重启或唤醒物理机器**。
- **动作枚举**：`wake_node`（唤醒备用节点）、`drain_for_sleep`（建议排空后休眠）、`idle_power_off`（建议空闲关机）、`keep_warm`（建议保持热备）。
- **执行门禁**：若管理员决定采纳建议，必须在 Dashboard 经 `armed` 二次确认或持有合法 `UI/Control` 鉴权，显式调用既有 `POST /api/endpoints/:id/power`（仅对 `allow_private_network == true && capabilities contains "local-gpu"` 开放，复用 SSRF 防护与 `nodes_busy` 409 拦截）。
- **安全约束**：存在任何未释放租约（包括 `worker_release_acked == false` 的宽限期内租约）的节点，禁止发出 `idle_power_off` 建议；`power_controllable == false` 的节点仅允许展示状态，禁止下发电源命令。

---

## 6. 迁移与回滚方案

状态：`已冻结`

| 阶段 | 范围 | 验收标志 | 回滚方式 |
| --- | --- | --- | --- |
| Phase 1（Wave 2.1） | `axon-core::compute` + `axon-store::compute` + `docs/` + `docs/schemas/` | `axon-core`、`axon-store` 离线单测与 JSON Schema 校验通过；老库原地 `CREATE TABLE IF NOT EXISTS aecp_*` | 回退新增模块与文档；忽略 `aecp_*` 表零影响主库 `replay_verify` |
| Phase 2（Wave 2.2） | `axon-pool-scheduler::compute` + `/v1/compute/*` + Dashboard 算力页 + `axon compute mock-server` | 7/14/30 节点仿真零双重分配、`preview` 零副作用、`p0_daemon_gates` 全过 | 停用 `compute_api` subrouter 与 Dashboard Tab；既有 `/api/*` `/v1/*` `/mcp` 原样运行 |
| Phase 3（Wave 2.3） | 独立双验证员回归 + `check_code_health.py --tighten --sync-map` | 0 违规、0 超 1200L/120L、无 `__pycache__`、全部既有门禁通过 | 仅在独立 worktree `feat/aecp-v1` 内修复，不污染主工作树或 4771 实例 |
| Phase 4（后续灰度） | Synoe / SMS / SCM 接入（按真实硬件逐节点验证） | 真实 GPU 压测、显存清零与掉线恢复证据归档 | 按 `CallerSystem` 关闭接入或回退至旧调用路径 |

- **分支级回滚**：所有 AECP V1.0 改动位于独立 worktree `D:\DSH program\axon-rs\.local\worktrees\aecp-v1`（分支 `feat/aecp-v1`），合入前主工作树与线上 4771 实例零改动；回滚只需放弃或 revert 该分支。

---

## 7. 模块能力实现状态总表

| 模块/特性 | 状态 |
| --- | --- |
| 既有 `KernelState` / `BudgetBalances` / `replay_verify` / 14 MCP / `local_power_api` | `已实现` |
| AECP 15 态状态机、30 项 Workload、P0-P5、6 种调度模式、JSON Schema 与接口文档 | `已冻结` |
| `axon-{core,store,pool-scheduler}::compute`、`/v1/compute/*`、`dashboard_compute*`、`axon compute mock-server\|sim` | `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| 7/14/30 节点离散事件离线仿真 | `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| 无盘节点运行期存储/网络探针与自适应降级 | `草案` |
| 物理 GPU/VRAM/温度/功耗/WoL 真实硬件联调 | `待真实GPU验证` |
| 多机分布式训练（多卡跨机并行 / AllReduce / NCCL）、MIG 分片 | `暂不支持` |
| 自动无确认关机/断电执行 | `暂不支持` |
