# AECP V1.0 工作负载分类、优先级与调度评分规范

> **状态标签图例**：`已实现`（仓库已有代码并有证据）｜`已冻结`（V1.0 契约已定稿，不可破坏）｜`草案`（设计待收敛/待评审）｜`计划实现`（Wave 2 排期中）｜`模拟验证`（仅通过离线仿真/Mock 校验）｜`待真实GPU验证`（未在物理 GPU/LAN 节点实测）｜`暂不支持`（V1.0 明确范围外）
>
> **重要声明**：离线模拟通过 ≠ 真实 GPU 验证；56GB 为 7 张独立 8GB 显卡总和，不可直接视作单卡连续显存。
>
> **角色定义**：**SMS** = Synoe Memory System（记忆/向量化/重排序/知识库）；**SCM** = Synoe Code Model（代码模型压缩/蒸馏/QLoRA/微调/量化/剪枝/评测）；**Synoe** = AI 自主工程开发与验证；**AxonInternal** = 调度器内部控制面。

- **当前文档状态**：`已冻结`（5 大类 30 项 Workload、P0-P5、6 种模式与 7 维默认权重已冻结；调度引擎处于 `计划实现`，各工作负载真实显存/耗时参数标定 `待真实GPU验证`）

---

## 1. 5 大类共 30 项工作负载（`WorkloadKind`）

> **口径说明**：早期 R0 草案（#11）曾列出 29 类候选命名；Wave 2.1 冻结契约（#12 / #14）统一为以下 **5 大类 30 项 `snake_case` 枚举**，与 `axon-core::compute::workload` 及 `aecp-compute-v1.schema.json` 严格一一对应。

### 1.1 AI 推理（`ai_inference`，6 项）

| `workload_type` | 默认主调用方 | 典型显存需求(MiB)* | 默认可抢占 | 默认检查点 | 默认独占 GPU | CPU 降级 |
| --- | --- | ---: | :---: | :---: | :---: | :---: |
| `llm_inference` | Synoe | 6144 | 否 | 否 | 否 | 否 |
| `code_generation` | Synoe | 6144 | 否 | 否 | 否 | 否 |
| `code_review` | Synoe | 6144 | 否 | 否 | 否 | 否 |
| `tool_calling` | Synoe | 4096 | 否 | 否 | 否 | 否 |
| `model_routing` | AxonInternal / Synoe | 2048 | 否 | 否 | 否 | 是 |
| `multi_agent_execution` | Synoe | 6144 | 否 | 否 | 否 | 否 |

### 1.2 模型训练（`model_training`，7 项）

| `workload_type` | 默认主调用方 | 典型显存需求(MiB)* | 默认可抢占 | 默认检查点 | 默认独占 GPU | CPU 降级 |
| --- | --- | ---: | :---: | :---: | :---: | :---: |
| `sft_training` | SCM | 7680 | 是 | 是 | 是 | 否 |
| `qlora_training` | SCM | 7168 | 是 | 是 | 是 | 否 |
| `lora_training` | SCM | 7168 | 是 | 是 | 是 | 否 |
| `distillation` | SCM | 7680 | 是 | 是 | 是 | 否 |
| `model_pruning` | SCM | 6144 | 是 | 是 | 是 | 否 |
| `quantization` | SCM | 6144 | 否 | 是 | 是 | 是 |
| `model_evaluation` | SCM | 6144 | 是 | 是 | 是 | 否 |

> *注意*：以上默认显存为单张 8GB 卡（8192 MiB）边界下的经验估算默认值（`待真实GPU验证`），**严禁**假设可跨 7 张 8GB 卡自动拼接为 56GB 连续显存。多机分布式训练明确 `暂不支持`。

### 1.3 SMS 记忆计算（`sms_memory`，6 项）

| `workload_type` | 默认主调用方 | 典型显存需求(MiB)* | 默认可抢占 | 默认检查点 | 默认独占 GPU | CPU 降级 |
| --- | --- | ---: | :---: | :---: | :---: | :---: |
| `embedding` | SMS | 2048 | 是 | 是 | 否 | 是 |
| `reranking` | SMS | 2048 | 是 | 否 | 否 | 是 |
| `document_processing` | SMS | 1024 | 是 | 是 | 否 | 是 |
| `knowledge_indexing` | SMS | 2048 | 是 | 是 | 否 | 是 |
| `memory_consolidation` | SMS | 3072 | 是 | 是 | 否 | 是 |
| `semantic_deduplication` | SMS | 2048 | 是 | 是 | 否 | 是 |

### 1.4 工程计算（`engineering_compute`，6 项）

| `workload_type` | 默认主调用方 | 典型显存需求(MiB)* | 默认可抢占 | 默认检查点 | 默认独占 GPU | CPU 降级 |
| --- | --- | ---: | :---: | :---: | :---: | :---: |
| `compilation` | Synoe / SCM | 0 | 否 | 否 | 否 | 是 |
| `unit_test` | Synoe / SCM | 0 | 否 | 否 | 否 | 是 |
| `integration_test` | Synoe | 0 | 否 | 否 | 否 | 是 |
| `static_analysis` | Synoe / SCM | 0 | 是 | 否 | 否 | 是 |
| `data_processing` | SMS / SCM | 1024 | 是 | 是 | 否 | 是 |
| `gpu_kernel_benchmark` | SCM / AxonInternal | 6144 | 否 | 否 | 是 | 否 |

### 1.5 后台计算（`background_compute`，5 项）

| `workload_type` | 默认主调用方 | 典型显存需求(MiB)* | 默认可抢占 | 默认检查点 | 默认独占 GPU | CPU 降级 |
| --- | --- | ---: | :---: | :---: | :---: | :---: |
| `dataset_preparation` | SCM / SMS | 2048 | 是 | 是 | 否 | 是 |
| `historical_indexing` | SMS | 2048 | 是 | 是 | 否 | 是 |
| `cache_warmup` | AxonInternal | 4096 | 是 | 否 | 否 | 否 |
| `offline_analysis` | SMS / SCM | 2048 | 是 | 是 | 否 | 是 |
| `research_experiment` | SCM | 6144 | 是 | 是 | 是 | 否 |

---

## 2. 统一请求规格（资源 / 能力 / 调度）

对应 `ComputeRequest`（完整 JSON Schema 见 [aecp-compute-v1.schema.json](schemas/aecp-compute-v1.schema.json)）：

- **资源规格（`resources: ResourceSpec`）**：
  - `min_vram_mib`、`preferred_vram_mib: u64 | null`
  - `gpu_count`（V1.0 单卡有效上限为 1，多卡跨机分布式 `暂不支持`）
  - `cpu_cores`、`memory_mib`、`storage_mib`
  - `exclusive_gpu: bool`（训练/评测/基准任务建议 `true`）
  - `allow_cpu_fallback: bool`（SMS 记忆计算等支持降级任务可设为 `true`）
- **能力规格（`capabilities: CapabilitySpec`）**：
  - `required_precision: string[]`（如 `["fp16"]`、`["bf16"]`、`["int4"]`）
  - `required_backends: string[]`（如 `["cuda"]`、`["ollama"]`、`["llama_cpp"]`、`["pytorch"]`）
  - `required_tags: string[]`（如 `["nvme_local"]`、`["shared_nfs"]`、`["persistent_storage"]`）
  - `required_capabilities: string[]`（如 `["persistent_storage"]`）
  - `min_compute_capability: string | null`（如 `"8.0"`、`"8.6"`）
  - `require_checkpoint_support: bool`
- **调度规格（`scheduling: SchedulingSpec`）**：
  - `mode_override: SchedulingMode | null`
  - `preferred_node_id: string | null`
  - `allowed_node_ids: string[]`、`excluded_node_ids: string[]`
  - `allow_preemption: bool`、`preemptible: bool`、`allow_wake_advisory: bool`
  - `max_wait_ms: u64 | null`、`ttl_ms: u64`（必须 `> 0`）、`grace_period_ms: u64`
- **数据作用域（`data_scope: DataScope`）**：
  - `classification: string`（如 `"internal"`）
  - `allow_remote_node: bool`
  - `allowed_zones: string[]`
  - `content_ref_ids: string[]`

---

## 3. P0–P5 全局优先级、反饥饿与禁自提权规则

| 优先级 | `rank` | 语义定位 | 典型任务 | 可否被抢占 |
| :---: | :---: | --- | --- | :---: |
| `P0` | 0 | 系统紧急/控制面保护 | 故障核验、紧急安全恢复、管理员置顶 | **永不可被抢占** |
| `P1` | 1 | 高优交互与关键交付 | Synoe 前台交互推理、关键代码生成/修复、热路径验证 | 仅可被 `P0`（需人工策略） |
| `P2` | 2 | 标准前台任务 | Synoe 代码审查、SMS 前台检索 Rerank/Embedding | 可被 `P0`/`P1`（若 `preemptible`） |
| `P3` | 3 | 常规作业 | SCM 常规微调/评测、SMS 批量文档处理 | 可被 `P0`-`P2`（若 `preemptible`） |
| `P4` | 4 | 可延后批处理 | 知识库构建、历史索引、数据集准备 | 可被 `P0`-`P3` |
| `P5` | 5 | 机会型后台任务 | 缓存预热、离线分析、探索实验 | 可被 `P0`-`P4` |

- **抢占铁律**：仅当 `req.priority.rank < victim.priority.rank && victim.preemptible == true` 时才允许生成抢占计划；**同优先级严禁互抢**；`P0` 永不可被抢占。
- **反饥饿机制（Aging）**：排队任务超过配置等待阈值后，调度器在评分排序阶段逐步给予等待时间加权提升（仅作用于调度队列内部排序，**不改变**任务的声明优先级等级与抢占保护资格，避免低优任务无限饿死且不破坏 `P0` 边界）。
- **禁止自提权规则**：
  - 外部调用方（`synoe`、`sms`、`scm`）**严禁**自行申请 `P0` 或超过其配额授权的最高优先级；
  - `axon_internal` 控制面以外的任何请求若申请 `P0`，或请求体携带 `elevate_cost_tier` 等越权字段，直接拒绝并返回 `403 priority_escalation_denied`。

---

## 4. 6 种调度模式（`SchedulingMode`）

| 模式枚举值 | 中文名称 | 适用场景 | 策略倾向 | 状态 |
| --- | --- | --- | --- | --- |
| `auto_balanced` | 模式 A：自动均衡（默认） | 日常混合负载 | 使用默认 7 维权重 30/20/15/10/10/10/5，兼顾响应、显存与能效 | `已冻结` |
| `dev_first` | 模式 B：开发优先 | Synoe 集中编码/验证阶段 | 优先保障交互推理与验证低延迟，允许抢占可检查点的后台/低优任务 | `已冻结` |
| `training_first` | 模式 C：训练优先 | SCM QLoRA/蒸馏窗口 | 提高单卡独占亲和与模型驻留保护，降低高频碎任务打断训练的概率 | `已冻结` |
| `knowledge_build` | 模式 D：知识库建设 | SMS 批量 Embedding/索引窗口 | 提升批处理吞吐与驻留复用，允许 CPU 降级协同分摊压力 | `已冻结` |
| `energy_saving` | 模式 E：节能 | 低峰/夜间时段 | 提高 `energy_cost` 权重，倾向整合负载并输出 `drain_for_sleep` / `idle_power_off` 电源建议（仍仅建议模式） | `已冻结` |
| `manual_reservation` | 模式 F：手动预约 | 演示、基准测试、定向独占 | 严格遵循 `preferred_node_id` 与管理员预约锁，关闭自动抢占 | `已冻结` |

---

## 5. 7 维默认评分权重（总和恒为 100）

| 维度字段 | 默认权重 | 含义 |
| --- | ---: | --- |
| `completion_time` | **30** | 预计完成时间（含排队等待 + 冷启动加载 + 执行时长） |
| `model_residency` | **20** | 模型已驻留命中收益（避免昂贵的换模与加载开销） |
| `vram_headroom` | **15** | 单卡可用显存余量与碎片保护 |
| `historical_perf` | **10** | 来自 `aecp_perf_history` 的历史 P50/P95/EWMA/OOM 表现 |
| `node_health` | **10** | 节点健康分、温度余量、心跳新鲜度与故障域历史 |
| `energy_cost` | **10** | 功耗与能效成本（缺省功耗时按保守中性分处理，不伪造 0） |
| `network_cost` | **5** | 网络传输与存储访问代价（重点影响无盘节点与大权重分发） |
| **合计** | **100** | `PUT /v1/compute/policy` 强校验 7 项之和严格等于 `100` |

---

## 6. 统一任务状态（10 态）与等待原因（8 种）

- **任务状态 `ComputeJobState`**：`QUEUED`、`RESERVING`、`LOADING`、`RUNNING`、`PAUSED`、`AWAITING_RECOVERY`、`COMPLETED`、`FAILED`、`CANCELLED`、`UNKNOWN_OUTCOME`
- **标准等待原因 `WaitReason`**：
  1. `insufficient_vram`（显存不足）
  2. `no_compatible_gpu`（无兼容GPU）
  3. `model_not_loaded`（模型未加载）
  4. `node_unavailable`（节点不可用）
  5. `resource_reserved`（资源已预约）
  6. `lower_priority`（优先级较低）
  7. `permission_denied`（权限不足）
  8. `insufficient_storage`（存储不足）
