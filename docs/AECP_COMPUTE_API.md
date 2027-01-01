# AECP V1.0 Compute HTTP API 契约（`/v1/compute/*`）

> **状态标签图例**：`已实现`（仓库已有代码并有证据）｜`已冻结`（V1.0 契约已定稿，不可破坏）｜`草案`（设计待收敛/待评审）｜`计划实现`（Wave 2 排期中）｜`模拟验证`（仅通过离线仿真/Mock 校验）｜`待真实GPU验证`（未在物理 GPU/LAN 节点实测）｜`暂不支持`（V1.0 明确范围外）
>
> **重要声明**：离线模拟通过 ≠ 真实 GPU 验证；56GB 为 7 张独立 8GB 显卡总和，不可直接视作单卡连续显存。
>
> **角色定义**：**SMS** = Synoe Memory System（记忆/向量化/重排序/知识库）；**SCM** = Synoe Code Model（代码模型压缩/蒸馏/QLoRA/微调/量化/剪枝/评测）；**Synoe** = AI 自主工程开发与验证；**AxonInternal** = 调度器内部控制面。

- **当前文档状态**：`已冻结`（API 契约冻结，服务端 `/v1/compute/*` handler 为 `已实现（离线模拟验证通过，真实GPU待授权验证）`，既有 `/api/*` 与 `/v1/{models,chat/completions}` 为 `已实现`）
- **JSON Schema**：[docs/schemas/aecp-compute-v1.schema.json](schemas/aecp-compute-v1.schema.json)
- **兼容性样例**：[docs/schemas/aecp-compat-fixtures.json](schemas/aecp-compat-fixtures.json)

---

## 1. 传输边界、路由隔离与公共响应头

- **监听范围**：沿用 Axon Daemon 的 `validate_loopback_host`（仅允许 `localhost` 或 loopback IP，不暴露公网）。
- **请求体与超时**：沿用 `MAX_HEADER_BYTES = 32 KiB`、`MAX_BODY_BYTES = 4 MiB`（管控写操作建议更小上限）、`IO_TIMEOUT = 30s`。
- **路由隔离**：`/v1/compute/*` 由独立 subrouter 精确匹配 `route_path.starts_with("/v1/compute/")` 拦截；既有 `GET /v1/models`、`POST /v1/chat/completions`、`/api/*`、`POST /mcp` 原样透传，100% 向后兼容。
- **公共响应头**：
  - `Content-Type: application/json; charset=utf-8`
  - `Cache-Control: no-store`（所有动态与变更响应强制携带）
  - `X-Axon-Request-Id: <request_id>`（便于跨系统审计追踪）
  - `X-Axon-Compute-Contract: v1.0`

---

## 2. 鉴权、Origin、`X-Axon-Caller` 与幂等约定

| 机制 | 请求头 / 规则 | 适用范围 | 失败响应 |
| --- | --- | --- | --- |
| Loopback 只读 | 仅限 loopback 连接，无需 Token | `GET` 查询类、`POST /v1/compute/preview`、`POST /v1/compute/simulate` | 非 loopback 由监听层拒绝 |
| UI / Control 鉴权 | 复用 `check_ui_or_control_auth`：`Authorization: Bearer <control_token>` **或** `X-Axon-Ui-Token: <ui_token>` + 校验 `is_safe_loopback_origin`（`Origin` 为 `http://127.0.0.1:{port}` / `http://localhost:{port}` 且 `Sec-Fetch-Site` 为 `same-origin`/`none`） | 节点状态变更、策略切换、管理面操作 | `401 unauthorized` / `403 forbidden` |
| 服务端调用鉴权 | 可选 `AXON_MCP_TOKEN`（Bearer）；未配置时仅放行 loopback，配置后强制常量时间比对 | SMS / SCM / Synoe 服务端申请租约、心跳、释放、抢占确认、性能上报 | `401 unauthorized` |
| 调用方身份标识 | `X-Axon-Caller: synoe \| sms \| scm \| axon_internal`（与 body 中 `caller` 一致） | 全部写操作及 `/preview`；服务端严禁凭此头自行提权至 `P0` | `400 invalid_request` / `403 priority_escalation_denied` |
| 幂等键 | `Idempotency-Key: <string>`（可与 body `idempotency_key` 等价；二者同传必须一致） | `POST /v1/compute/leases`、`POST /v1/compute/nodes/register`、`POST /v1/compute/jobs` | 相同键不同摘要返回 `409 idempotency_conflict` |
| 围栏令牌 | 请求体 `generation` + `fencing_token` | 租约续期、释放、抢占确认、状态迁移 CAS | 失配返回 `409 fencing_token_stale` |

> **安全铁律**：严禁在请求负载或错误响应中传递或回显 API Key、私钥、原始凭证、原始媒体或大代码文件；所有错误文本经 `axon_security::l0_redact::redact_text_lossless` 脱敏。

---

## 3. 标准错误码与错误体格式

所有 `/v1/compute/*` 错误响应统一使用（对齐 `ErrorResponse` Schema）：

```json
{
  "ok": false,
  "code": "fencing_token_stale",
  "error": "lease generation/fencing_token mismatch; stale worker rejected",
  "request_id": "req-001",
  "retryable": false
}
```

> **契约说明**：纯 Rust 领域层 `axon_core::compute::ErrorResponse` 序列化字段为 `{ ok, code, error, http_status }`（无 `request_id`/`retryable`）；HTTP 层 `compute_api.rs::send_compute_err` 将状态码写入 HTTP 状态行并额外注入 `request_id` 与 `retryable`。`ErrorResponse` Schema 同时兼容这两种格式。

| `code` | HTTP | 语义 | `retryable` | 状态 |
| --- | ---: | --- | :---: | --- |
| `invalid_request` | 400 | 字段缺失、枚举非法、权重之和不为 100、`X-Axon-Caller` 与 body 冲突 | 否 | `已冻结` |
| `unauthorized` | 401 | 缺失或无效的 Token | 否 | `已冻结` |
| `permission_denied` | 403 | `Origin` 校验失败、调用方无权操作该节点/项目 | 否 | `已冻结` |
| `priority_escalation_denied` | 403 | 调用方试图自提权至未授权优先级（如非控制面申请 `P0`） | 否 | `已冻结` |
| `node_not_found` | 404 | 指定的 `node_id` 不存在 | 否 | `已冻结` |
| `gpu_not_found` | 404 | 指定的 `gpu_uuid` 不存在 | 否 | `已冻结` |
| `lease_not_found` | 404 | 指定的 `lease_id` 不存在 | 否 | `已冻结` |
| `invalid_state_transition` | 409 | 15 态资源状态机或租约状态机非法迁移 | 否 | `已冻结` |
| `quarantine_requires_verification` | 409 | 试图在 `verified == false` 时将 `ERROR`/`QUARANTINED`/`OFFLINE`/`UNKNOWN` 恢复为 `IDLE` | 否 | `已冻结` |
| `fencing_token_stale` | 409 | `generation` 或 `fencing_token` 过期/失配 | 否 | `已冻结` |
| `idempotency_conflict` | 409 | 相同 `Idempotency-Key` 绑定了不同的请求摘要 | 否 | `已冻结` |
| `resource_busy` | 409 | 资源已被独占租约锁定或处于宽限释放期 | 是 | `已冻结` |
| `not_preemptible` | 409 | 目标任务不可抢占或为 `P0` 保护任务 | 否 | `已冻结` |
| `lease_expired` | 410 | 租约已过期或已被撤销（`REVOKED`） | 否 | `已冻结` |
| `payload_too_large` | 413 | 请求体超出大小上限 | 否 | `已冻结` |
| `insufficient_vram` | 409 | 无单卡可用显存满足 `required_vram_mib`（注意：不把多卡 8GB 拼成单卡连续显存） | 是 | `已冻结` |
| `no_compatible_gpu` | 422 | 架构、精度（FP16/BF16）、后端或标签不兼容 | 否 | `已冻结` |
| `budget_exceeded` | 402 | 超出调用方配额/预算上限 | 是 | `已冻结` |
| `storage_insufficient` | 507 | 节点（如无盘节点）或共享存储空间不足 | 是 | `已冻结` |
| `internal_error` | 500 | 内部未预期异常（已 L0 脱敏） | 是 | `已冻结` |

---

## 4. `/v1/compute/*` 端点总览与状态标注

| 方法与路径 | 鉴权 | 幂等/副作用 | 说明 | 状态 |
| --- | --- | --- | --- | --- |
| `GET /v1/compute/overview` | loopback 只读 | 无副作用 | 集群 15 态统计、总/已用/可用显存（标注分布式物理显存总和）、功耗/能耗（无数据为 `null`）、活跃租约、排队/预约/异常节点数、调度模式、电源建议数 | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `GET /v1/compute/nodes` | loopback 只读 | 无副作用 | 节点列表及关联 GPU 概要；支持 `?state=&workload=&power_controllable=&limit=&cursor=` | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `GET /v1/compute/gpus` | loopback 只读 | 无副作用 | GPU 资源卡片清单（含 15 态、显存、利用率、温度、功耗、当前模型/租约/`generation`）；缺失指标为 `null` | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `GET /v1/compute/queue` | loopback 只读 | 无副作用 | 任务队列与 8 种中文等待原因；支持 `?project_id=&workload=&priority=&state=&limit=&cursor=` | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `GET /v1/compute/models` | loopback 只读 | 无副作用 | 已注册模型生命周期清单（7 态 `ModelState`、量化格式、显存占用、兼容 GPU、LoRA 适配器） | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `GET /v1/compute/history` | loopback 只读 | 无副作用 | 历史统计聚合；`?window=1h\|24h\|7d\|30d`；无真实样本时显式返回 `data_source: "empty"\|"simulated"` | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `POST /v1/compute/nodes/register` | UI/Control 或 `mcp_token` | 幂等（可选 `Idempotency-Key`） | 注册/更新节点与 GPU UUID（禁止将多卡拼作单卡显存声明） | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `POST /v1/compute/nodes/:nodeId/heartbeat` | UI/Control 或 `mcp_token` | 幂等上报 | 上报显存/温度/功耗/利用率/存活租约集合；缺失字段传 `null` | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `POST /v1/compute/nodes/:nodeId/state` | UI/Control | CAS 校验 | 显式 15 态迁移（启用/禁用/维护/排空/核验恢复）；异常态无 `verified:true` 回 `IDLE` 返回 `409 quarantine_requires_verification` | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `POST /v1/compute/preview` | loopback 只读 | **严格只读零副作用** | 评分预演：基于只读快照（`query_only=ON`/内存快照），不写 DB、不预留显存、不改状态机、不触发加载/抢占/电源动作；响应恒含 `"side_effects": false` | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `POST /v1/compute/leases` | UI/Control 或 `mcp_token` | `Idempotency-Key` 强幂等 | 原子签发租约，返回全局单调 `fencing_token` 与 `generation` | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `GET /v1/compute/leases` | loopback 只读 | 无副作用 | 查询租约；支持 `?state=&caller=&node_id=&project_id=&limit=&cursor=` | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `POST /v1/compute/leases/:leaseId/heartbeat` | UI/Control 或 `mcp_token` | CAS(`generation`,`fencing_token`) | 租约续期；过期返回 `410 lease_expired`，失配返回 `409 fencing_token_stale` | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `POST /v1/compute/leases/:leaseId/release` | UI/Control 或 `mcp_token` | CAS + 幂等 | Worker 显式释放确认，置 `worker_release_acked=true` 并进入显存清零/回收 | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `POST /v1/compute/leases/:leaseId/preempt-ack` | UI/Control 或 `mcp_token` | CAS + 幂等 | Worker 完成检查点保存并确认交回被抢占租约 | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `GET /v1/compute/policy` | loopback 只读 | 无副作用 | 读取当前 6 种调度模式、7 维权重、抢占与电源建议阈值 | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `PUT /v1/compute/policy` | UI/Control | 严格 `deny_unknown_fields` | 切换调度模式或更新权重（要求权重之和 == 100）/后台计算开关/暂停或恢复调度器 | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `GET /v1/compute/advisories/power` | loopback 只读 | 无副作用 | 返回 `PowerAdvisory` 列表（`recommended_only` 恒 `true`，**不会自动关机**） | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `POST /v1/compute/perf/record` | UI/Control 或 `mcp_token` | 追加观测 | 上报任务性能观测样本（时延、峰值显存、平均功耗、OOM/失败标记） | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `GET /v1/compute/perf/summary` | loopback 只读 | 无副作用 | 查询 `(node_id, gpu_model, workload, model_id)` 维度的 P50/P95/P99/EWMA 聚合 | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `POST /v1/compute/simulate` | loopback 只读 | 纯内存无副作用 | 执行 7/14/30 节点离线离散事件仿真，结果标记 `data_source: "simulated"` | `已冻结` / `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `POST /v1/compute/jobs` | UI/Control 或 `mcp_token` | `Idempotency-Key` | 统一任务提交与排队入口 | `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `GET /v1/compute/jobs/:jobId` | loopback 只读 | 无副作用 | 查询任务状态、等待原因、绑定的租约与检查点引用 | `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `POST /v1/compute/jobs/:jobId/cancel` | UI/Control 或 `mcp_token` | 幂等取消 | 取消任务；已终止任务返回 `already_terminal: true`，不会重入队 | `已实现（离线模拟验证通过，真实GPU待授权验证）` |
| `POST /v1/compute/distributed-training` | - | - | 多机分布式训练（NCCL/AllReduce/跨机显存拼接） | `暂不支持` |

### 既有兼容性路由（零改动）

| 路由 | 状态 |
| --- | --- |
| `GET /health`、`GET /api/status`、`GET /api/jobs*`、`GET /api/usage/*`、`GET /api/endpoints/power-status`、`POST /api/endpoints/:id/power`、`GET/PUT /api/policy-profile`、`POST /api/verify-feedback`、`POST /shutdown` | `已实现` |
| `GET /v1/models`、`POST /v1/chat/completions` | `已实现` |
| `POST /mcp`（既有 14 个 MCP 工具） | `已实现` |

---

## 5. 严格只读 `/preview` 语义

状态：`已冻结`

`POST /v1/compute/preview` 必须满足以下硬约束：

1. **零数据库写入**：仅允许在 SQLite `query_only = ON` 只读连接或不可变内存快照上执行。
2. **零副作用**：不分配或预留显存、不自增 `fencing_token`/`generation`、不改变任何节点/GPU/租约/任务状态、不触发模型加载/卸载、不发送抢占信号、不触发任何电源动作。
3. **显式字段保证**：响应必须包含 `"side_effects": false`、`decision_sha256`（64 位小写 hex 确定性摘要）、`excluded` 候选排除原因列表，以及可选 `preemption_plan` / `power_advisory`（均为“若真实提交将如何规划”的只读预测）。

---

## 6. 分页、超时与取消语义

- **分页**：列表类 `GET` 端点统一支持 `?limit=<1..=200>`（默认 `50`）与不透明 `cursor=<opaque>`；响应附 `{ items, next_cursor, has_more }`。游标格式按时间与主键字典序稳定排序（参考既有 `usage_api` 的 `createdAtMs:requestId` 模式）。
- **超时**：
  - Daemon 单次 HTTP IO 超时 `30s`（`daemon.rs:62`）；
  - 下游 `/cluster/status` 拉取超时 `2.5s`（2s 缓存）、`/cluster/{wake|poweroff|reboot}` 超时 `10s`；
  - 租约本身由 `ttl_ms`（活跃有效期）与 `grace_period_ms`（过期/抢占宽限释放期）控制，HTTP 请求超时**不会**自动将不确定执行的任务判定为成功或盲目重派。
- **取消**：取消操作遵循幂等原则（参考 `managed_jobs.rs` `user_cancelled = 1` 语义）：
  - 排队中任务立即出队置 `cancelled`；
  - 运行中任务向租约下发释放/抢占请求，在 `worker_release_acked == false && now_ms < grace_deadline_ms` 期间**不得二次分配**同一 GPU 显存；
  - 已被用户取消的任务**永不自动重入队**。
