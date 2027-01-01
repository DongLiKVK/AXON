# SCM 算力接入交接契约

> **状态标签图例**：`已实现`（仓库已有代码并有证据）｜`已冻结`（V1.0 契约已定稿，不可破坏）｜`草案`（设计待收敛/待评审）｜`计划实现`（Wave 2 排期中）｜`模拟验证`（仅通过离线仿真/Mock 校验）｜`待真实GPU验证`（未在物理 GPU/LAN 节点实测）｜`暂不支持`（V1.0 明确范围外）
>
> **重要声明**：离线模拟通过 ≠ 真实 GPU 验证；56GB 为 7 张独立 8GB 显卡总和，不可直接视作单卡连续显存。
>
> **角色定义**：**SMS** = Synoe Memory System（记忆/向量化/重排序/知识库）；**SCM** = Synoe Code Model（代码模型压缩/蒸馏/QLoRA/微调/量化/剪枝/评测）；**Synoe** = AI 自主工程开发与验证；**AxonInternal** = 调度器内部控制面。

- **当前文档状态**：`已冻结`（单卡独占训练/评测契约冻结，服务端 `/v1/compute/*` 处于 `计划实现`，物理 GPU 显存/BF16/FP16/检查点恢复 `待真实GPU验证`）
- **明确限制声明**：**多机分布式训练暂不支持，需单独验证**。
- **JSON Schema**：[docs/schemas/aecp-compute-v1.schema.json](schemas/aecp-compute-v1.schema.json)
- **兼容性样例**：[docs/schemas/aecp-compat-fixtures.json](schemas/aecp-compat-fixtures.json)

---

## 1. 职责边界与核心限制

- **SCM（Synoe Code Model）**负责：代码模型压缩、蒸馏、QLoRA/LoRA/SFT 微调、量化、剪枝与评测脚本执行、权重/检查点 SHA-256 校验、断点续训与评估报告归档。
- **AECP**负责：提供单卡独占物理 GPU 租约、`generation`/`fencing_token` 围栏、存储/架构/精度能力匹配、抢占窗口保护（仅在 `preemptible == true` 时）、异常节点隔离与只读 `/preview`。
- **身份头约定**：所有写操作与 `/preview` 必须携带 `X-Axon-Caller: scm` 与唯一 `Idempotency-Key`。
- **明确暂不支持（`暂不支持`）**：
  - **多机分布式训练暂不支持，需单独验证**（包括 NCCL / AllReduce / ZeRO 跨机切分 / 多节点显存聚合）。
  - 严禁把 7 张 8GB 独立显卡（合计 56GB）当作单卡连续显存来提交 > 8GB 显存需求的单卡训练任务。

---

## 2. 支持的单卡独占工作负载声明

| 工作负载 `workload_type` | `exclusive_gpu` | 推荐 `min_vram_mib` | 推荐精度声明 | 默认可抢占 | 支持检查点 | 需持久化存储 | 状态 |
| --- | :---: | ---: | --- | :---: | :---: | :---: | --- |
| `qlora_training` | **`true`** | `7168` | `["bf16"]` 或 `["fp16"]` + `int4` 权重 | 是 | 是 | **`true`** | `已冻结` / `待真实GPU验证` |
| `lora_training` | **`true`** | `7168` | `["bf16"]` 或 `["fp16"]` | 是 | 是 | **`true`** | `已冻结` / `待真实GPU验证` |
| `sft_training` | **`true`** | `7680` | `["bf16"]` 或 `["fp16"]` | 是 | 是 | **`true`** | `已冻结` / `待真实GPU验证` |
| `distillation` | **`true`** | `7680` | `["fp16"]` 或 `["bf16"]` | 是 | 是 | **`true`** | `已冻结` / `待真实GPU验证` |
| `model_pruning` | **`true`** | `6144` | `["fp16"]` | 是 | 是 | **`true`** | `已冻结` / `待真实GPU验证` |
| `quantization` | **`true`** | `6144` | `["fp16", "int4"]` | 否 | 是 | **`true`** | `已冻结` / `待真实GPU验证` |
| `model_evaluation` | **`true`** | `6144` | `["fp16"]` 或 `["bf16"]` | 是 | 是 | 视数据集 | `已冻结` / `待真实GPU验证` |
| 多机分布式训练（DDP/FSDP/DeepSpeed 跨机） | - | - | - | - | - | - | **`暂不支持`** |

---

## 3. 显存、架构与 FP16 / BF16 能力要求

- **显存边界**：单卡 8GB GPU 实际可用显存约为 `7680–8000 MiB`（需为驱动/CUDA 上下文预留安全余量）；若请求 `min_vram_mib > single_gpu.vram_available_mib`，调度器将拒绝并返回 `409 insufficient_vram`。
- **计算能力匹配**：通过 `CapabilitySpec.min_compute_capability`（如 `"8.0"`、`"8.6"`）与 `GpuRecord.compute_capability`（如 `"8.6"`、`"8.9"`）匹配。
- **FP16 vs BF16**：
  - 老一代架构（如 Compute Capability `< 8.0`）可能不支持原生 `bf16`；
  - 若 SCM 请求 `required_precision: ["bf16"]` 而集群内仅有支持 `fp16` 的卡，调度器必须诚实返回 `422 no_compatible_gpu`，**严禁**静默降级精度导致训练数值溢出或 NaN。
- **存储要求**：无盘节点（`tags` 含 `diskless`）不得承接声明了 `required_tags: ["persistent_storage"]` / `required_capabilities: ["persistent_storage"]` 或大 `storage_mib` 的 QLoRA/蒸馏/量化任务，除非配置了经验证的共享持久化存储挂载。

---

## 4. QLoRA 单卡独占申请示例（`POST /v1/compute/leases`）

```json
{
  "request_id": "scm-req-qlora-001",
  "project_id": "scm",
  "caller": "scm",
  "workload_type": "qlora_training",
  "priority": "P3",
  "resources": {
    "min_vram_mib": 7168,
    "preferred_vram_mib": 7680,
    "gpu_count": 1,
    "cpu_cores": 4,
    "memory_mib": 16384,
    "storage_mib": 20480,
    "exclusive_gpu": true,
    "allow_cpu_fallback": false
  },
  "capabilities": {
    "required_precision": ["fp16", "int4"],
    "required_backends": ["cuda", "pytorch"],
    "required_tags": ["persistent_storage"],
    "required_capabilities": ["persistent_storage"],
    "min_compute_capability": null,
    "require_checkpoint_support": true
  },
  "scheduling": {
    "mode_override": "training_first",
    "preferred_node_id": null,
    "allowed_node_ids": [],
    "excluded_node_ids": [],
    "allow_preemption": false,
    "preemptible": true,
    "allow_wake_advisory": true,
    "max_wait_ms": null,
    "ttl_ms": 3600000,
    "grace_period_ms": 60000
  },
  "data_scope": {
    "classification": "internal",
    "allow_remote_node": true,
    "allowed_zones": [],
    "content_ref_ids": ["scm:qlora:code-7b-sft-run12"]
  },
  "idempotency_key": "scm-idem-qlora-001",
  "model_id": "scm-code-base-7b-nf4",
  "checkpoint_interval_secs": 300,
  "kernel_run_id": null
}
```

---

## 5. 检查点与恢复契约

1. **周期性检查点**：QLoRA / LoRA / SFT / 蒸馏任务建议设置 `checkpoint_interval_secs`（如 `300s`），并在每次心跳上报最新 `checkpoint_ref` 与 `sha256` 摘要（仅传引用，不传权重本体）。
2. **抢占保护窗口**：SCM 申请的 `grace_period_ms` 建议 ≥ `60000`（60 秒），确保在收到 `PREEMPT_REQUESTED` 时有足够时间落盘 adapter 权重、优化器状态与步数游标，随后调用 `POST /v1/compute/leases/:leaseId/preempt-ack`。
3. **断点恢复**：
   - 被抢占或异常中断后，SCM 使用新的 `idempotency_key` 重新发起租约申请并在 `data_scope` 标明起始 step；
   - 若旧租约收到 `409 fencing_token_stale`，必须立即中止旧训练进程，防止覆盖新租约正在写入的 checkpoint 目录。
4. **显存清零确认**：训练结束或抢占完成调用 `/release` 时，必须在 Python/CUDA 进程退出或确认显存释放后再上报 `vram_freed_verified: true`。在真实 GPU 上，需重点验证异常退出（OOM/SIGKILL）后的残留显存探测与 `QUARANTINED -> INITIALIZING (verified=true) -> IDLE` 流程（`待真实GPU验证`）。

---

## 6. 性能观测上报（`POST /v1/compute/perf/record`）

SCM 训练/评测完成后建议上报观测数据供调度器优化 `historical_perf`（10% 权重）：包含 `node_id`、`gpu_model`、`workload`、`model_id`、`duration_ms`、`peak_vram_mib`、`avg_power_watts`（不可采集时传 `null`）、`oom`、`failed`。
