# Synoe 算力接入与零破坏协同契约

> **状态标签图例**：`已实现`（仓库已有代码并有证据）｜`已冻结`（V1.0 契约已定稿，不可破坏）｜`草案`（设计待收敛/待评审）｜`计划实现`（Wave 2 排期中）｜`模拟验证`（仅通过离线仿真/Mock 校验）｜`待真实GPU验证`（未在物理 GPU/LAN 节点实测）｜`暂不支持`（V1.0 明确范围外）
>
> **重要声明**：离线模拟通过 ≠ 真实 GPU 验证；56GB 为 7 张独立 8GB 显卡总和，不可直接视作单卡连续显存。
>
> **角色定义**：**SMS** = Synoe Memory System（记忆/向量化/重排序/知识库）；**SCM** = Synoe Code Model（代码模型压缩/蒸馏/QLoRA/微调/量化/剪枝/评测）；**Synoe** = AI 自主工程开发与验证；**AxonInternal** = 调度器内部控制面。

- **当前文档状态**：`已冻结`（零破坏边界全部对应仓库现有证据；`/v1/compute/*` 接入层 `计划实现`）
- **JSON Schema**：[docs/schemas/aecp-compute-v1.schema.json](schemas/aecp-compute-v1.schema.json)
- **兼容性样例**：[docs/schemas/aecp-compat-fixtures.json](schemas/aecp-compat-fixtures.json)

---

## 1. 零破坏协同总原则

Synoe（AI 自主工程开发与验证）既可以继续使用 Axon 现有的 OpenAI 兼容网关（`/v1/chat/completions`）与 14 个 MCP 工具，也可以在需要显式算力预演、节点/GPU 租约或工程计算（编译/测试/静态分析）时通过 `/v1/compute/*`（携带 `X-Axon-Caller: synoe`）协同。

| 既有核心不变量 | 仓库证据（`已实现`） | AECP V1.0 零破坏保证 |
| --- | --- | --- |
| **模型锁定（exactModelLock / strict_model_rewrite）** | `axon-pool-scheduler/src/model_rewrite.rs:14-58`、`slot_exec.rs:9-76`、`synoe_admission.rs:31-74` | AECP 不会跨槽重写或静默替换 Synoe 锁定的 `model_id`；模型不兼容时返回 `422 no_compatible_gpu` 或等待原因 `model_not_loaded` |
| **账本守恒 `BudgetBalances`** | `crates/axon-core/src/budget.rs:34-65`（`available + reserved + settled == initial && reserved >= unknown_held`） | AECP 不修改 `BudgetBalances` 结构体及 `budget_accounts`/`budget_ledger` 表；算力租约计量独立落 `aecp_*` 表，与 LLM token 预算正交 |
| **独立 worktree 隔离** | `axon-pool-worktree`、`lifecycle.rs:175-201`（隔离探针门控） | AECP 租约不放宽沙箱探测门控，严禁 `UNKNOWN`/`FAILED` 时回退共享目录 |
| **文件所有权与路径锁** | `axon-store/src/mission_leases.rs:110-350`（`wave_file_leases` 字典序原子锁） | `wave_file_leases` 管代码文件路径独占；`aecp_*` 租约管物理 GPU/CPU/VRAM 独占，二者正交互不替代 |
| **12 种控制面信封** | `crates/axon-core/src/synoe_protocol.rs:124-137`（`ALLOWED_ENVELOPE_KINDS`） | 保持 12 种信封及 `deny_unknown_fields`、`18` 个 `FORBIDDEN_PAYLOAD_FIELDS` 原样不动 |
| **6144B 载荷上限** | `crates/axon-core/src/synoe_protocol.rs:14-35`（`LEGACY_STAGE_MAX_BYTES = 6144`） | 保持完整序列化 UTF-8 字节上限 6144B（含 CJK 3 字节计数）不动，不静默截断 |
| **`DeliveryStatus::Delivered` 证据链** | `crates/axon-core/src/state.rs:124-269`、`synoe_state.rs:1032-1040` | 强制 `execution → verification → baseline_clean → merge → post_merge_verification → delivered`；`ArtifactOnly` 严禁设 `DeliveryStatus::Delivered`；`unknown_pending_reservations > 0` 禁止合并/交付；**AECP 算力完成状态严禁回写 `DeliveryStatus::Delivered`** |
| **回放全量对账** | `crates/axon-store/src/store.rs:344-573`、`replay_projection/table_checks.rs:463-552` | AECP 算力事件不写入 `dispatch_log`/`tasks`/`attempts`/`events`，保证既有 `replay_verify` 逐列全等 |

---

## 2. 既有 12 种 Synoe 信封（冻结清单，只读引用）

来自 `crates/axon-core/src/synoe_protocol.rs:124-137`：

1. `submit_task`
2. `reserve_request`
3. `record_intent`
4. `reconcile_intent`
5. `stop_execution`（公开别名 `"stop"`）
6. `pause_task`
7. `resume_task`
8. `record_acceptance`
9. `export_artifact`
10. `reconcile_usage`
11. `schedule_dag`
12. `rework_attribution`

> 上述信封严禁携带 `bypass_policy`、`allow_paid_fallback`、`skip_verification`、`force_merge`、`raw_api_key`、`disable_sandbox`、`relax_delivered`、`auto_merge`、`elevate_cost_tier` 等 18 个禁用字段（`synoe_protocol.rs:139-165`）。

---

## 3. Synoe 申请代码生成算力示例（`POST /v1/compute/leases`）

请求头：`X-Axon-Caller: synoe`、`Idempotency-Key: synoe-idem-codegen-001`

```json
{
  "request_id": "synoe-req-codegen-001",
  "project_id": "synoe",
  "caller": "synoe",
  "workload_type": "code_generation",
  "priority": "P1",
  "resources": {
    "min_vram_mib": 6144,
    "preferred_vram_mib": 7168,
    "gpu_count": 1,
    "cpu_cores": 4,
    "memory_mib": 8192,
    "storage_mib": 1024,
    "exclusive_gpu": false,
    "allow_cpu_fallback": false
  },
  "capabilities": {
    "required_precision": ["fp16"],
    "required_backends": ["ollama"],
    "required_tags": [],
    "required_capabilities": [],
    "min_compute_capability": null,
    "require_checkpoint_support": false
  },
  "scheduling": {
    "mode_override": "dev_first",
    "preferred_node_id": null,
    "allowed_node_ids": [],
    "excluded_node_ids": [],
    "allow_preemption": true,
    "preemptible": false,
    "allow_wake_advisory": true,
    "max_wait_ms": null,
    "ttl_ms": 180000,
    "grace_period_ms": 10000
  },
  "data_scope": {
    "classification": "internal",
    "allow_remote_node": true,
    "allowed_zones": [],
    "content_ref_ids": ["synoe:run-20261230:task-42"]
  },
  "idempotency_key": "synoe-idem-codegen-001",
  "model_id": "qwen2.5-coder-7b-q4",
  "checkpoint_interval_secs": null,
  "kernel_run_id": "run-20261230-0042"
}
```

### 字段协同说明

- `kernel_run_id`：仅为只读审计关联字段，指向 `KernelState` 中的 `run_id`；不会自动触发任何 `Command` 或修改 `budget_accounts`。
- **禁止自提权**：`synoe` 典型前台优先级为 `P1`/`P2`，严禁自行申请 `P0`（否则返回 `403 priority_escalation_denied`）。
- **释放与交付解耦**：Synoe 收到代码生成结果后应立即调用 `POST /v1/compute/leases/:leaseId/release` 归还 GPU 显存，再在独立 worktree 中完成验证、基线检查、合并与合并后验证，最后才由 `KernelState` 按证据链推进 `DeliveryStatus::Delivered`。

---

## 4. 既有 `/mcp` 与 `/v1/chat/completions` 兼容性

- **14 个既有 MCP 工具**（`axon_status`、`axon_dispatch`、`axon_dispatch_batch`、`axon_job_status`、`axon_wait`、`axon_read_output`、`axon_read_diff`、`axon_cancel`、`axon_discard_worktree`、`axon_apply_worktree`、`axon_retry`、`axon_apply_batch`、`axon_mission`、`axon_mission_watch`）schema 与行为零改动。
- **`GET /v1/models` 与 `POST /v1/chat/completions`** 原样透传至 `openai_gateway.rs`，与 `/v1/compute/*` 严格前缀隔离。
- **`restrictedScopes`**：沿用 `crates/axon-security/src/scope_projection.rs:26-240`，在 `readonly_only` 等受限作用域下不得放行变异操作。
