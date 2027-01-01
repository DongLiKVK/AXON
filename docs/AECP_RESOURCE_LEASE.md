# AECP V1.0 资源状态机与租约围栏规范

> **状态标签图例**：`已实现`（仓库已有代码并有证据）｜`已冻结`（V1.0 契约已定稿，不可破坏）｜`草案`（设计待收敛/待评审）｜`计划实现`（Wave 2 排期中）｜`模拟验证`（仅通过离线仿真/Mock 校验）｜`待真实GPU验证`（未在物理 GPU/LAN 节点实测）｜`暂不支持`（V1.0 明确范围外）
>
> **重要声明**：离线模拟通过 ≠ 真实 GPU 验证；56GB 为 7 张独立 8GB 显卡总和，不可直接视作单卡连续显存。
>
> **角色定义**：**SMS** = Synoe Memory System（记忆/向量化/重排序/知识库）；**SCM** = Synoe Code Model（代码模型压缩/蒸馏/QLoRA/微调/量化/剪枝/评测）；**Synoe** = AI 自主工程开发与验证；**AxonInternal** = 调度器内部控制面。

- **当前文档状态**：`已冻结`（状态机与不变量已冻结；Rust 纯核与 SQLite 引擎处于 `计划实现`，物理 GPU 显存清零与分区演练 `待真实GPU验证`）

---

## 1. 15 态资源状态机（`ResourceState`）

AECP V1.0 严格冻结以下 **15 个资源状态**（线格式 `SCREAMING_SNAKE_CASE`），适用于节点与物理 GPU 资源生命周期管理，与代码任务流 `MissionPhase`（17 态）及 `KernelState::FourState` 完全正交：

`OFFLINE`、`UNKNOWN`、`DISCOVERED`、`INITIALIZING`、`IDLE`、`RESERVED`、`LOADING`、`RUNNING`、`DRAINING`、`PREEMPTING`、`COOLING`、`MAINTENANCE`、`ERROR`、`QUARANTINED`、`DISABLED`

> **口径说明**：早期 R0 草案（#11）曾列出另一组 15 态候选命名；自 Wave 2.1（#12 / #13 / #14）起，以上述 `OFFLINE..DISABLED` 15 态为唯一冻结标准。

```mermaid
stateDiagram-v2
    [*] --> DISCOVERED
    [*] --> UNKNOWN
    OFFLINE --> DISCOVERED: 上线发现
    OFFLINE --> INITIALIZING: 核验后初始化 (verified=true)
    UNKNOWN --> INITIALIZING: 探测核验 (verified=true)
    UNKNOWN --> OFFLINE: 超时判离线
    UNKNOWN --> QUARANTINED: 异常隔离
    DISCOVERED --> INITIALIZING: 开始体检与初始化
    INITIALIZING --> IDLE: 自检通过 (verified=true)
    INITIALIZING --> ERROR: 初始化失败
    IDLE --> RESERVED: 签发租约预留
    IDLE --> LOADING: 预加载模型
    IDLE --> DRAINING: 排空准备维护/休眠
    IDLE --> COOLING: 过温保护
    IDLE --> MAINTENANCE: 进入维护
    IDLE --> DISABLED: 管理员禁用
    RESERVED --> LOADING: 开始加载模型
    RESERVED --> RUNNING: 模型已驻留直接执行
    RESERVED --> IDLE: 释放预留
    LOADING --> RUNNING: 加载成功
    LOADING --> ERROR: OOM/加载失败
    LOADING --> PREEMPTING: 抢占中止加载
    RUNNING --> IDLE: 任务完成且 Worker 释放确认
    RUNNING --> PREEMPTING: 收到抢占请求
    RUNNING --> DRAINING: 优雅排空
    RUNNING --> COOLING: 过温降频/保护
    RUNNING --> ERROR: 运行时故障/崩溃
    PREEMPTING --> IDLE: 检查点完成且释放确认
    PREEMPTING --> RESERVED: 直接交接给更高优先级租约
    PREEMPTING --> COOLING: 抢占后降温/清显存
    PREEMPTING --> QUARANTINED: 宽限超时未确认释放
    DRAINING --> IDLE: 取消排空
    DRAINING --> MAINTENANCE: 排空完毕进入维护
    DRAINING --> OFFLINE: 排空完毕离线/关机
    DRAINING --> DISABLED: 排空完毕禁用
    COOLING --> IDLE: 温度与显存核验正常
    COOLING --> ERROR: 冷却超时故障
    MAINTENANCE --> INITIALIZING: 维护完毕重新自检 (verified=true)
    MAINTENANCE --> DISABLED: 转入禁用
    MAINTENANCE --> OFFLINE: 离线
    ERROR --> QUARANTINED: 连续/严重故障隔离
    ERROR --> INITIALIZING: 人工或探针核验后重启初始化 (verified=true)
    ERROR --> MAINTENANCE: 转入维修
    ERROR --> DISABLED: 禁用
    QUARANTINED --> MAINTENANCE: 运维介入排查
    QUARANTINED --> INITIALIZING: 核验通过后允许重新初始化 (verified=true)
    QUARANTINED --> DISABLED: 禁用
    DISABLED --> INITIALIZING: 管理员启用并核验 (verified=true)
    DISABLED --> MAINTENANCE: 转入维护
    DISABLED --> OFFLINE: 离线
```

### 1.1 合法转换矩阵（`can_transition(from, to)`）

| `from \ to` | 允许的目标状态（未列出者一律拒绝并返回 `409 invalid_state_transition`） | 特殊核验要求 |
| --- | --- | --- |
| `OFFLINE` | `DISCOVERED`, `UNKNOWN`, `INITIALIZING`, `MAINTENANCE`, `DISABLED` | **严禁直接转 `IDLE`**；转 `INITIALIZING` 须 `verified == true` |
| `UNKNOWN` | `OFFLINE`, `DISCOVERED`, `INITIALIZING`, `ERROR`, `QUARANTINED`, `MAINTENANCE`, `DISABLED` | **严禁直接转 `IDLE`**；转 `INITIALIZING` 须 `verified == true` |
| `DISCOVERED` | `INITIALIZING`, `UNKNOWN`, `OFFLINE`, `ERROR`, `QUARANTINED`, `MAINTENANCE`, `DISABLED` | - |
| `INITIALIZING` | `IDLE`, `ERROR`, `QUARANTINED`, `OFFLINE`, `UNKNOWN`, `MAINTENANCE`, `DISABLED` | 转 `IDLE` 须 `verified == true` |
| `IDLE` | `RESERVED`, `LOADING`, `DRAINING`, `COOLING`, `MAINTENANCE`, `DISABLED`, `OFFLINE`, `UNKNOWN`, `ERROR`, `QUARANTINED` | 仅可调度态接收新租约 |
| `RESERVED` | `LOADING`, `RUNNING`, `IDLE`, `PREEMPTING`, `ERROR`, `QUARANTINED`, `OFFLINE`, `UNKNOWN`, `DRAINING` | 释放回 `IDLE` 须释放租约 |
| `LOADING` | `RUNNING`, `PREEMPTING`, `IDLE`, `ERROR`, `QUARANTINED`, `OFFLINE`, `UNKNOWN` | 加载失败入 `ERROR` 并清理残余显存 |
| `RUNNING` | `IDLE`, `PREEMPTING`, `DRAINING`, `COOLING`, `ERROR`, `QUARANTINED`, `OFFLINE`, `UNKNOWN` | 回 `IDLE` 须 `worker_release_acked == true` |
| `DRAINING` | `IDLE`, `MAINTENANCE`, `OFFLINE`, `DISABLED`, `COOLING`, `ERROR`, `QUARANTINED`, `UNKNOWN` | 须等待在途租约结束 |
| `PREEMPTING` | `IDLE`, `RESERVED`, `COOLING`, `ERROR`, `QUARANTINED`, `OFFLINE`, `UNKNOWN` | 宽限超时未确认须转 `QUARANTINED` |
| `COOLING` | `IDLE`, `INITIALIZING`, `ERROR`, `QUARANTINED`, `MAINTENANCE`, `OFFLINE`, `DISABLED`, `UNKNOWN` | 温度/显存恢复后才回 `IDLE` |
| `MAINTENANCE` | `INITIALIZING`, `OFFLINE`, `DISABLED`, `QUARANTINED` | 严禁跳过 `INITIALIZING` 直接回 `IDLE` |
| `ERROR` | `INITIALIZING`, `QUARANTINED`, `MAINTENANCE`, `OFFLINE`, `DISABLED`, `UNKNOWN` | **严禁直接转 `IDLE`**；转 `INITIALIZING` 须 `verified == true` |
| `QUARANTINED` | `INITIALIZING`, `MAINTENANCE`, `OFFLINE`, `DISABLED` | **严禁直接转 `IDLE`**；转 `INITIALIZING` 须 `verified == true` |
| `DISABLED` | `INITIALIZING`, `MAINTENANCE`, `OFFLINE` | 须先经管理员启用再核验初始化 |

### 1.2 禁止异常节点未经核验自动恢复规则（硬门禁）

- 当 `from` 属于 `{ERROR, QUARANTINED, OFFLINE, UNKNOWN}` 时：
  - 若 `to == IDLE`，**无论 `verified` 为何值均拒绝**（返回 `409 quarantine_requires_verification` 或 `invalid_state_transition`），必须先经过 `INITIALIZING` 完成体检/显存清零探测；
  - 若 `verified == false`，试图从上述四态恢复到 `INITIALIZING`（或任何可调度路径）一律拒绝并返回 `409 quarantine_requires_verification`。
- 所有状态迁移必须持久化 `StateTransitionRecord`（含 `entity_kind`、`entity_id`、`from_state`、`to_state`、`timestamp_ms`、`reason`、`task_id`、`lease_id`、`source`、`verified`）。

---

## 2. 模型状态机与租约状态机

- **模型生命周期 `ModelState`（7 态）**：`UNLOADED`、`LOADING`、`READY`、`BUSY`、`DRAINING`、`UNLOADING`、`ERROR`
- **租约状态机 `LeaseState`（7 态）**：`RESERVED` → `ACTIVE` → (`PREEMPT_REQUESTED` → `RELEASING` → `RELEASED`)；超时/撤销路径：`RESERVED`/`ACTIVE`/`PREEMPT_REQUESTED`/`RELEASING` → `EXPIRED` / `REVOKED`

---

## 3. 租约数据结构（`ComputeLease`）

| 字段 | 类型 | 约束 / 语义 |
| --- | --- | --- |
| `lease_id` | `string` | 全局唯一租约 ID |
| `request_id` | `string` | 关联的调度请求 ID |
| `task_id` | `string` | 关联的任务 ID |
| `project_id` | `string` | 归属项目（如 `synoe`、`sms`、`scm`） |
| `owner_id` | `string` | 调用方主体/执行器标识 |
| `caller` | `CallerSystem` | `synoe` \| `sms` \| `scm` \| `axon_internal` |
| `node_id` | `string` | 绑定节点 ID |
| `gpu_uuids` | `string[]` | 绑定的物理 GPU UUID 列表（独占或按显存共享） |
| `resource_type` | `string` | `gpu` \| `cpu` \| `hybrid` |
| `cpu_cores` / `memory_mib` | `u32` / `u64` | 预留 CPU 核数与系统内存 |
| `reserved_vram_mib` | `u64` | 在目标 GPU 上预留的显存（MiB） |
| `priority` | `ComputePriority` | `P0`..`P5` |
| `model_id` | `string \| null` | 绑定的模型 ID |
| `created_at_ms` / `expires_at_ms` / `last_heartbeat_ms` / `grace_deadline_ms` | `u64` | 毫秒时间戳；`grace_deadline_ms >= expires_at_ms` |
| `preemptible` / `checkpoint_supported` | `bool` | 是否允许被高优先级抢占、是否支持检查点恢复 |
| `generation` | `u64` | 资源代次号（每次状态/租约变更严格单调递增） |
| `fencing_token` | `u64` | 全局严格单调递增围栏令牌 |
| `state` | `LeaseState` | 7 态之一 |
| `worker_release_acked` / `worker_release_ack_at_ms` | `bool` / `u64 \| null` | Worker 显式释放确认标志与时间戳 |
| `release_reason` | `string \| null` | 释放/抢占/撤销原因 |
| `idempotency_key` | `string \| null` | 签发幂等键（同键不同请求摘要报 `409 idempotency_conflict`） |
| `kernel_run_id` | `string \| null` | 可选只读关联到 `KernelState` `run_id` |

---

## 4. `generation` / `fencing_token` 单调性与 CAS

- **单调性来源**：复用 `axon_pool_transport::synoe_egress::ControlledEgressGate` 与 `axon_store::scheduler` `fencing_epoch` 的成熟范式，在 SQLite `IMMEDIATE` 事务内原子递增，永不回退、永不复用。
- **CAS 校验**：所有租约续期（`/heartbeat`）、释放（`/release`）、抢占确认（`/preempt-ack`）必须同时匹配 `(lease_id, generation, fencing_token)`。
- **陈旧写拒绝**：任何持旧 `generation` 或旧 `fencing_token` 的迟到 Worker 心跳/释放/结果写入均被拒绝，返回 `409 fencing_token_stale`，防止“脑裂”旧任务覆盖新租约。

---

## 5. Worker 释放确认、网络分区隔离与崩溃对账

1. **Worker 释放确认与宽限期**：
   - 租约正常结束时，Worker 必须调用 `POST /v1/compute/leases/:leaseId/release`，服务端将 `worker_release_acked = true` 写入后，才将对应 GPU 显存归还可用池并把资源置回 `IDLE`。
   - 若租约过期（`now_ms >= expires_at_ms`）但 `worker_release_acked == false`，在 `now_ms < grace_deadline_ms` 宽限期内**严禁将同一 GPU 显存二次分配给新租约**。
   - 宽限期超时仍未确认，强制置租约为 `REVOKED`，并将 GPU/节点迁入 `QUARANTINED`（或 `COOLING`/`INITIALIZING` 经核验探测），完成显存清零确认（`verified = true`）后才允许回 `IDLE`。
2. **网络分区隔离**：
   - 节点心跳超时先迁入 `UNKNOWN`（停止新调度），不假设其已停止计算；
   - 既有在途租约进入宽限等待与对账状态，绝不在分区未解决前把同卡显存分配给其他任务；
   - 被分区孤立的 Worker 在尝试续期时若发现 `fencing_token` 已递增，必须立即终止本地计算并保存/丢弃未提交输出。
3. **控制面崩溃对账**（对齐 `axon_store::scheduler::recovery` 既有不变量）：
   - 调度器重启后扫描所有 `RESERVED`、`ACTIVE`、`PREEMPT_REQUESTED`、`RELEASING` 租约及对应 `aecp_nodes`/`aecp_gpus`；
   - 对未确认释放的租约不盲目重派，将其关联任务置为 `UNKNOWN_OUTCOME` 或 `AWAITING_RECOVERY`，待节点心跳核验与 Worker 对账后再推进；
   - 已被用户取消的任务（`CANCELLED`）永不自动重入队。

---

## 6. 抢占流程

```mermaid
sequenceDiagram
    participant High as 高优先级请求 (req.priority < victim.priority)
    participant Sched as AECP 调度器
    participant DB as aecp_* SQLite
    participant Victim as 被抢占 Worker
    High->>Sched: 提交请求 (允许抢占)
    Sched->>DB: 检查 victim: P0? preemptible? checkpoint_supported?
    alt 满足抢占条件
        Sched->>DB: CAS 置 Lease=PREEMPT_REQUESTED, Resource=PREEMPTING, generation++
        Sched-->>Victim: 下发抢占通知 (含 fencing_token, grace_deadline_ms)
        Victim->>Victim: 保存 checkpoint 并释放显存
        Victim->>Sched: POST /leases/:id/preempt-ack (含 fencing_token)
        Sched->>DB: CAS 置 worker_release_acked=true, Lease=RELEASED, 回收显存
        Sched->>DB: 原子签发新高优先级租约 (fencing_token++)
    else 宽限超时未确认
        Sched->>DB: 置 Lease=REVOKED, Resource=QUARANTINED (禁二次分配)
    end
```

- **绝对保护**：`P0` 永不可被抢占；同优先级严禁互抢；未声明 `preemptible == true` 的任务严禁被抢占。

---

## 7. 六大核心不变量

1. **无双重分配（No Double Allocation）**：任意时刻同一物理 GPU 上已分配显存之和 ≤ `vram_total_mib`，独占租约（`exclusive_gpu == true`）不与任何其他活跃/宽限期租约共存。
2. **显存物理真实性（No Fake Contiguous VRAM）**：总显存 56GB 仅为 7 × 8GB 汇总展示；准入与租约始终按单卡物理显存检查。
3. **围栏严格单调（Monotonic Fencing）**：`generation` 与 `fencing_token` 全局严格单调递增，陈旧令牌写入恒被 `409 fencing_token_stale` 拒绝。
4. **未确认释放禁重分（Release-Ack Barrier）**：`worker_release_acked == false` 且未完成核验显存清零前，禁止同一 GPU 显存再分配。
5. **异常态禁免检恢复（Verified Recovery Only）**：`ERROR`、`QUARANTINED`、`OFFLINE`、`UNKNOWN` 在 `verified == false` 或未经过 `INITIALIZING` 时，严禁自动恢复为 `IDLE`。
6. **只读预演与交付隔离（Side-Effect-Free Preview & Delivery Gate）**：`/v1/compute/preview` 零 DB 写入且 `side_effects == false`；AECP 状态永不跳过 `KernelState` 完整验证链直接写入 `DeliveryStatus::Delivered`。
