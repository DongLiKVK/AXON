# SMS V1.1 算力接入交接契约

> **状态标签图例**：`已实现`（仓库已有代码并有证据）｜`已冻结`（V1.0 契约已定稿，不可破坏）｜`草案`（设计待收敛/待评审）｜`计划实现`（Wave 2 排期中）｜`模拟验证`（仅通过离线仿真/Mock 校验）｜`待真实GPU验证`（未在物理 GPU/LAN 节点实测）｜`暂不支持`（V1.0 明确范围外）
>
> **重要声明**：离线模拟通过 ≠ 真实 GPU 验证；56GB 为 7 张独立 8GB 显卡总和，不可直接视作单卡连续显存。
>
> **角色定义**：**SMS** = Synoe Memory System（记忆/向量化/重排序/知识库）；**SCM** = Synoe Code Model（代码模型压缩/蒸馏/QLoRA/微调/量化/剪枝/评测）；**Synoe** = AI 自主工程开发与验证；**AxonInternal** = 调度器内部控制面。

- **当前文档状态**：`已冻结`（接口契约冻结，服务端 `/v1/compute/*` 处于 `计划实现`，真实 GPU Embedding/Rerank 压测 `待真实GPU验证`）
- **JSON Schema**：[docs/schemas/aecp-compute-v1.schema.json](schemas/aecp-compute-v1.schema.json)
- **兼容性样例**：[docs/schemas/aecp-compat-fixtures.json](schemas/aecp-compat-fixtures.json)

---

## 1. 职责边界

| 归属 | 负责内容 | 严禁越界 |
| --- | --- | --- |
| **SMS（Synoe Memory System）** | 记忆分片管理、Embedding / Reranking / 文档处理 / 知识索引 / 记忆整合 / 语义去重的业务编排与批次切分、断点游标持久化、CPU 降级策略决策、完成后主动调用 `/release` | 严禁绕过 AECP 直接抢占其他项目 GPU；严禁自行将请求提权至 `P0`；严禁在请求体中传输原始文档库大文件或凭证 |
| **AECP（Axon Compute Plane）** | 节点/GPU 发现与 15 态生命周期管理、单卡显存准入与 `generation`/`fencing_token` 租约围栏、评分预演 `/preview`、抢占通知与宽限保护、电源建议 | 不解析 SMS 向量库 schema 或记忆业务语义；不直接修改 SMS 索引文件 |

- **身份头约定**：所有写操作与 `/preview` 必须携带 `X-Axon-Caller: sms` 与唯一 `Idempotency-Key`。
- **支持的工作负载**（6 项）：`embedding`、`reranking`、`document_processing`、`knowledge_indexing`、`memory_consolidation`、`semantic_deduplication`（以及后台 `historical_indexing`、`offline_analysis`、`dataset_preparation`）。

---

## 2. 端到端接入流程与 JSON 示例

### 2.1 获取可用节点与只读预演（无副作用）

`GET /v1/compute/nodes?state=IDLE&workload=embedding` 或 `POST /v1/compute/preview`：

```json
{
  "request_id": "sms-prev-emb-001",
  "project_id": "sms",
  "caller": "sms",
  "workload_type": "embedding",
  "priority": "P4",
  "resources": {
    "min_vram_mib": 2048,
    "preferred_vram_mib": 4096,
    "gpu_count": 1,
    "cpu_cores": 2,
    "memory_mib": 4096,
    "storage_mib": 1024,
    "exclusive_gpu": false,
    "allow_cpu_fallback": true
  },
  "capabilities": {
    "required_precision": ["fp16"],
    "required_backends": ["cuda"],
    "required_tags": [],
    "required_capabilities": [],
    "min_compute_capability": null,
    "require_checkpoint_support": true
  },
  "scheduling": {
    "mode_override": "knowledge_build",
    "preferred_node_id": null,
    "allowed_node_ids": [],
    "excluded_node_ids": [],
    "allow_preemption": false,
    "preemptible": true,
    "allow_wake_advisory": true,
    "max_wait_ms": null,
    "ttl_ms": 300000,
    "grace_period_ms": 15000
  },
  "data_scope": {
    "classification": "internal",
    "allow_remote_node": true,
    "allowed_zones": [],
    "content_ref_ids": ["sms:kb-v1:chunk-batch-042"]
  },
  "idempotency_key": "sms-idem-prev-001",
  "model_id": "bge-m3-fp16",
  "checkpoint_interval_secs": 30,
  "kernel_run_id": null
}
```

`/preview` 响应恒含 `"side_effects": false`（不会预留显存、不会改状态机、不会触发加载或电源动作）。

### 2.2 申请 Embedding 算力租约（`POST /v1/compute/leases`）

请求头：`X-Axon-Caller: sms`、`Idempotency-Key: sms-idem-emb-0001`

```json
{
  "request_id": "sms-req-emb-0001",
  "project_id": "sms",
  "caller": "sms",
  "workload_type": "embedding",
  "priority": "P4",
  "resources": {
    "min_vram_mib": 2048,
    "preferred_vram_mib": 4096,
    "gpu_count": 1,
    "cpu_cores": 2,
    "memory_mib": 4096,
    "storage_mib": 512,
    "exclusive_gpu": false,
    "allow_cpu_fallback": true
  },
  "capabilities": {
    "required_precision": ["fp16"],
    "required_backends": ["cuda"],
    "required_tags": [],
    "required_capabilities": [],
    "min_compute_capability": null,
    "require_checkpoint_support": true
  },
  "scheduling": {
    "mode_override": null,
    "preferred_node_id": null,
    "allowed_node_ids": [],
    "excluded_node_ids": [],
    "allow_preemption": false,
    "preemptible": true,
    "allow_wake_advisory": false,
    "max_wait_ms": null,
    "ttl_ms": 300000,
    "grace_period_ms": 15000
  },
  "data_scope": {
    "classification": "internal",
    "allow_remote_node": true,
    "allowed_zones": [],
    "content_ref_ids": ["sms:memory-l2:batch-20261230-01"]
  },
  "idempotency_key": "sms-idem-emb-0001",
  "model_id": "bge-m3-fp16",
  "checkpoint_interval_secs": 30,
  "kernel_run_id": null
}
```

成功签发返回的租约示例（含 `generation` 与全局单调 `fencing_token`）：

```json
{
  "lease_id": "lease-sms-0001",
  "request_id": "sms-req-emb-0001",
  "task_id": "sms-task-emb-0001",
  "project_id": "sms",
  "owner_id": "sms-worker-1",
  "caller": "sms",
  "node_id": "node-lan-02",
  "gpu_uuids": ["GPU-00000000-0000-0000-0000-000000000002"],
  "resource_type": "gpu",
  "cpu_cores": 2,
  "memory_mib": 4096,
  "reserved_vram_mib": 2048,
  "priority": "P4",
  "model_id": "bge-m3-fp16",
  "created_at_ms": 1798600000000,
  "expires_at_ms": 1798600300000,
  "last_heartbeat_ms": 1798600000000,
  "grace_deadline_ms": 1798600315000,
  "preemptible": true,
  "checkpoint_supported": true,
  "generation": 12,
  "fencing_token": 10042,
  "state": "ACTIVE",
  "worker_release_acked": false,
  "worker_release_ack_at_ms": null,
  "release_reason": null,
  "idempotency_key": "sms-idem-emb-0001",
  "kernel_run_id": null
}
```

### 2.3 提交前台 Reranking 租约申请（较高优先级、共享显存）

```json
{
  "request_id": "sms-req-rerank-0002",
  "project_id": "sms",
  "caller": "sms",
  "workload_type": "reranking",
  "priority": "P2",
  "resources": {
    "min_vram_mib": 2048,
    "preferred_vram_mib": 2048,
    "gpu_count": 1,
    "cpu_cores": 2,
    "memory_mib": 2048,
    "storage_mib": 0,
    "exclusive_gpu": false,
    "allow_cpu_fallback": true
  },
  "capabilities": {
    "required_precision": ["fp16"],
    "required_backends": ["cuda"],
    "required_tags": [],
    "required_capabilities": [],
    "min_compute_capability": null,
    "require_checkpoint_support": false
  },
  "scheduling": {
    "mode_override": null,
    "preferred_node_id": "node-lan-02",
    "allowed_node_ids": [],
    "excluded_node_ids": [],
    "allow_preemption": true,
    "preemptible": true,
    "allow_wake_advisory": false,
    "max_wait_ms": 5000,
    "ttl_ms": 60000,
    "grace_period_ms": 5000
  },
  "data_scope": {
    "classification": "internal",
    "allow_remote_node": true,
    "allowed_zones": [],
    "content_ref_ids": ["sms:query-rerank:top50"]
  },
  "idempotency_key": "sms-idem-rerank-0002",
  "model_id": "bge-reranker-v2-m3",
  "checkpoint_interval_secs": null,
  "kernel_run_id": null
}
```

### 2.4 查询状态与续期心跳

- 查询租约状态：`GET /v1/compute/leases?caller=sms&state=ACTIVE`
- 续期心跳：`POST /v1/compute/leases/lease-sms-0001/heartbeat`

```json
{
  "generation": 12,
  "fencing_token": 10042,
  "progress_pct": 64,
  "checkpoint_ref": "sms://checkpoints/emb-batch-042/cursor-6400"
}
```

心跳响应中若包含 `"lease_state": "PREEMPT_REQUESTED"`，SMS 必须在 `grace_deadline_ms` 前完成保存断点并主动调用 `/preempt-ack`。

### 2.5 归还资源（显式释放确认）

`POST /v1/compute/leases/lease-sms-0001/release`：

```json
{
  "generation": 12,
  "fencing_token": 10042,
  "release_reason": "batch_completed",
  "vram_freed_verified": true
}
```

> 只有服务端确认 `worker_release_acked = true` 后，该卡显存才会重新进入可分配池。

### 2.6 接收抢占通知与断点恢复

`POST /v1/compute/leases/lease-sms-0001/preempt-ack`：

```json
{
  "generation": 12,
  "fencing_token": 10042,
  "checkpoint_ref": "sms://checkpoints/emb-batch-042/cursor-6400",
  "saved_items_count": 6400,
  "release_reason": "preempted_by_higher_priority"
}
```

断点恢复原则：SMS 重新提交请求时使用**新的 `idempotency_key`** 与 `data_scope`（携带上次断点偏移），切勿复用已释放租约的 `fencing_token`。

### 2.7 CPU 降级约定

当 GPU 暂不可用（返回 `409 insufficient_vram` 或 `409 resource_busy`）且请求设置了 `"allow_cpu_fallback": true` 时：
- AECP 可在响应/预览中返回 `resource_type: "cpu"` 的节点建议（或 SMS 按本地策略降级至 CPU 线程池执行低并发 Embedding / 文档切分）。
- **严禁**因为 GPU 繁忙就把 `embedding` 误标为已完成或跳过重排序校验。

---

## 3. SMS 常见错误码处理表

```json
{
  "ok": false,
  "code": "insufficient_vram",
  "error": "no single GPU has >= 2048 MiB free VRAM (56GB total is sum of 7x8GB cards, not contiguous)",
  "request_id": "sms-req-emb-0001",
  "retryable": true
}
```

| 错误码 | HTTP | SMS 推荐动作 |
| --- | ---: | --- |
| `insufficient_vram` | 409 | 缩小 batch/显存需求、等待重试，或切换 `allow_cpu_fallback: true` |
| `fencing_token_stale` | 409 | 立即停止写入该租约对应批次，丢弃旧句柄，从最近 checkpoint 重新申请新租约 |
| `idempotency_conflict` | 409 | 核查本地是否误复用了同一 `Idempotency-Key` 绑定不同请求参数 |
| `priority_escalation_denied` | 403 | 检查 `priority` 是否误设为 `P0`，回退至 `P2`（前台）或 `P4`（批量） |
| `resource_busy` | 409 | 退避重试或调用 `/preview` 查看预计等待时间与等待原因 |
| `lease_expired` | 410 | 停止当前任务片，确认本地释放，从上次已提交 checkpoint 重新申请 |
| `storage_insufficient` | 507 | 避免调度到无盘节点或清理临时缓存，确保 `required_tags` / `required_capabilities`（如持久化存储）与挂载匹配 |
