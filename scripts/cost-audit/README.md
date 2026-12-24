# 离线成本与合格交付对照评估器（`scripts/cost-audit/`）

本目录提供纯离线、零网络、零外部依赖的配对成本核账与对照评估工具，用于回答：

> **相同质量要求下，Axon 每交付一项合格任务，实际支出和等待时间怎样变化？**

工具结论允许出现“无优势”或“退步”。**工具可用性**与**真实收益验证**分开判定。

## 1. 当前数据与结论边界

- 本仓库（含 `.local/runs/` 与在线槽位画像 `knownCostCoverageBps: 0`）目前**不存在**经明确授权、已脱敏的同条件两组真实回执 + 独立验收 + 供应商最终账单数据集。
- 随仓附带的 3 套夹具均为合成数据（`origin: "synthetic"`）：
  1. `fixtures/frozen-12pairs.manifest.json` + `fixtures/synthetic-12pairs.{single-model,axon}.json`：12 对合成基准（4 `tuning` + 8 `heldout`，严格 6/6 先后交替，含首次成功、先败后重试、全败、取消+跨轮次部分退款、同尝试 controller+worker 双调用、确认零费用、四维资源与人工返工分钟）。
  2. `fixtures/counterexample-retry-cost.{manifest,single-model,axon}.json`：反例 1（只看成功请求更便宜 `420/6=70` vs `600/6=100`，计入失败重试 `380` 后真实单价 `800/6=133.33` 更贵）。
  3. `fixtures/counterexample-low-delivery.{manifest,single-model,axon}.json`：反例 2（少交付导致总价低 `420` vs `600`，但仅合格 3/6，真实单价 `420/3=140` 更贵且未满足同等质量）。
- 因缺少真实账单数据，当前**真实收益未验证**（`savingsClaimAllowed: false`）。严禁将合成数据或逻辑预算单位当作真实节省。

## 2. 导出文件契约与四维严格分列

每组导出一份无 BOM UTF-8 JSON：

```json
{
  "strategy": "single_model:strong-fixed",
  "origin": "observed",
  "tasks": [],
  "receipts": [],
  "verdicts": [],
  "bills": [],
  "rework": []
}
```

### 2.1 四维资源（禁止跨维换算）

1. **实际货币（`costDimensions.actualMoney`）**：仅计 `bills` 中 `source: "invoice"` 且 `confirmed: true` 的独立最终扣款减去已确认有效退款（整数最小货币单位，如 USD cents）。未知费用绝不记 0；跨币种绝不相加。
2. **逻辑单位（`costDimensions.logicalUnits`）**：`simulated`、`estimate`、`logical` 与 `heldUnknown`（如未知成本预留冻结单位）独立分列。
3. **订阅配额（`costDimensions.subscriptionQuota`）**：`plan` 套餐调用/配额计数独立分列。
4. **人工分钟（`costDimensions.humanMinutes`）**：来自 `verdicts[].humanReworkMinutes` 与 `rework[].minutes`；`minutes: null` 记入 `unknownTasks`，绝不记 0。

### 2.2 脱敏标识要求

所有计费与关联标识（`requestId`、`entryId`、`refundOfEntryId`、`attemptId`、`verdictId`、`reworkId`、`cacheIsolationId`、`workdirIsolationId`）必须是在导出前生成的稳定、全局唯一 64 位小写十六进制不可逆代号（`^[a-f0-9]{64}$`）。严禁包含原始 API Key、账单账户号、真实邮箱或原始提示词。

## 3. 公开排除规则

- **失败任务不从分母消失**：`exclusionPolicy.failedTasksExcludedFromDenominator = false`，`metrics.taskCount` 始终包含全败、取消与无回执任务。
- **失败与重试成本保留在分子**：`exclusionPolicy.failedAttemptCostsRetainedInNumerator = true`。
- **不计入合格交付规则**：`status_not_ok`、`no_receipt`、`verdict_qualified_false`、`missing_verdict`、`max_retries_exceeded`。
- **质量不对称禁止低价胜出**：单任务配对中若仅一方合格而另一方不合格且更便宜，记为 `quality_asymmetric_no_cost_win`。
- **零合格交付**：显示 `不可计算`（`status: "not_computable"`），同时保留已知小计 `knownMinor`。
- **部分账单或争议账单**：标记 `部分数据（不可宣称完整节省）`（`status: "partial_not_comparable"`），阻断完整节省结论。
- **反例防线**：
  - `naiveSuccessOnlyFallacy`：仅成功尝试单价更低但计入失败/重试后 ≥ 对照组时自动阻断。
  - `lowerDeliveryTotalPriceTrap`：实验组总净支出更低但合格交付数低于对照组时自动阻断（即使偶然单价更低亦阻止收益结论）。

## 4. 真实数据缺失字段清单（待补齐后方可验证真实收益）

导入 `templates/observed-*.json` 开展真实对照前，需逐项补齐并经人工核验来源完整性：

| 层次 | 缺失字段 / 材料 | 现状 | 要求 |
| --- | --- | --- | --- |
| 冻结协议 | `protocolId`, `seed`, `controlStrategy`, `treatmentStrategy`, `version`, `window`, `budget`, `budgetUnit`, `timeoutMs`, `maxRetries`, `verifier`, `tasks[].split` (`tuning`/`heldout`), `manifestDigest` | 模板为空 | 使用 `freezePairedProtocol()` 预先冻结，留出未调参 `heldout` 任务并严格交替两组先后顺序 |
| 隔离证明 | `tasks[].cacheIsolationId`, `tasks[].workdirIsolationId`, `tasks[].runOrder` | 模板为空 | 每对任务的每组独立缓存与工作目录，全局唯一 64-hex |
| 逐次尝试回执 | `receipts[].requestId`, `attemptId`, `taskId`, `attempt`, `role`, `status` (`ok`/`failed`/`cancelled`/`no_receipt`), `round`, `latencyMs` | 线上仅部分延迟/token 统计 | 覆盖全部失败、重试、取消与无回执请求，不可只导成功请求 |
| 独立验收 | `verdicts[].verdictId`, `attemptId`, `taskId`, `attempt`, `qualified`, `humanReworkMinutes`（或 `null` + `humanReworkUnknownReason`） | 线上未与账单关联 | 由独立验收器产生，不能由模型自报 |
| 供应商最终账单 | `bills[].entryId`, `requestId`, `source: "invoice"`, `confirmed: true`, `kind` (`charge`/`refund`), `currency`, `minor`, `billingRound`, `refundOfEntryId` | `knownCostCoverageBps: 0` | 免费请求亦需显式 `minor: 0` 确认账单行；跨轮退款保留 `refundOfEntryId` |
| 端到端耗时 | `tasks[].endToEndLatencyMs` | 待采集 | 缺失记 `null`，绝不记 0 |
| 人工返工台账 | `rework[]` (`reworkId`, `taskId`, `attempt`, `kind`, `minutes`, `unknownReason`, `round`) | 待采集 | 与货币费用严格分列 |
| 授权与脱敏证明 | 数据使用授权与去标识化核对记录 | 尚无 | 不得在仓内写入真实密钥、原始账单或未授权私密数据 |

## 5. 复跑与逐对复算命令

在仓库根目录（或目标工作树）执行：

```powershell
# 1. 运行评估器单测
node --test scripts/cost-audit/audit.test.mjs

# 2. 12 对合成基准：生成机器可读 JSON 与一页中文 Markdown 对照表
node scripts/cost-audit/audit.mjs `
  scripts/cost-audit/fixtures/synthetic-12pairs.single-model.json `
  scripts/cost-audit/fixtures/synthetic-12pairs.axon.json `
  --manifest scripts/cost-audit/fixtures/frozen-12pairs.manifest.json `
  --out-json .local/cost-audit-12pairs.json `
  --out-md .local/cost-audit-12pairs.md

# 3. 从原始脱敏记录独立复算任意一对任务（一致返回退出码 0，不一致返回 1）
node scripts/cost-audit/audit.mjs `
  scripts/cost-audit/fixtures/synthetic-12pairs.single-model.json `
  scripts/cost-audit/fixtures/synthetic-12pairs.axon.json `
  --manifest scripts/cost-audit/fixtures/frozen-12pairs.manifest.json `
  --verify-task h07

# 4. 反例 1（只看成功请求更便宜、计入失败后更贵）
node scripts/cost-audit/audit.mjs `
  scripts/cost-audit/fixtures/counterexample-retry-cost.single-model.json `
  scripts/cost-audit/fixtures/counterexample-retry-cost.axon.json `
  --manifest scripts/cost-audit/fixtures/counterexample-retry-cost.manifest.json `
  --markdown

# 5. 反例 2（少交付导致总价低）
node scripts/cost-audit/audit.mjs `
  scripts/cost-audit/fixtures/counterexample-low-delivery.single-model.json `
  scripts/cost-audit/fixtures/counterexample-low-delivery.axon.json `
  --manifest scripts/cost-audit/fixtures/counterexample-low-delivery.manifest.json `
  --markdown

# 6. 空白真实观测模板安全检查（预期输出不可判定、允许宣称真实节省=否）
node scripts/cost-audit/audit.mjs `
  scripts/cost-audit/templates/observed-template.single-model.json `
  scripts/cost-audit/templates/observed-template.axon.json `
  --markdown
```

待取得授权脱敏的真实数据集后，按 `templates/observed-*.json` 填入并先由 `freezePairedProtocol()` 生成 `manifestDigest`，再运行第 2、3 条命令即可完成离线交叉复算。
