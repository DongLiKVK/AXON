# L2（Wave B）｜ 路由与上下文策略帕累托进化轨 + 四臂消融矩阵

你是 Axon 自举 2.0 的并行开发会话 **L2**。请直接完成实现、离线单测、边界反例和本地交接，不止写方案。本任务自包含，可与 L1、L3–L5 并行开发。

- **撬动维度（参考，严禁自动涨分）**：`自动版本进化 8→9`、`模型智能路由 8→9`、`上下文优化 8→9`
- **目标**：把进化飞轮从「只改源码补单测」升级为**双层进化**——在不碰裁判黑名单的前提下，新增消费真实/回放轨迹与留出集的**策略超参帕累托进化轨**（路由 P95/对冲/冷却 + 上下文 `symbol_pack`/`output_fold`/`referenceFiles`）与**四臂消融矩阵评估器**。

## 首次启动（PowerShell 7）

先只读核对 `D:\DSH program\axon-rs\AGENTS.md` 与 `git worktree list`。确认分支 `boot-v2/l2-policy-evolution` 与目录空闲后再建树。

```powershell
$ErrorActionPreference = "Stop"
$root = 'D:\DSH program\axon-rs'
$base = '56df4c667b119c5d39ae3ac06d8d41728a61c4b3'
$tree = 'D:\DSH program\axon-rs\.local\boot-v2\L2'
$branch = 'boot-v2/l2-policy-evolution'
Set-Location -LiteralPath $root
function Invoke-AxonRecord {
    $mutex = [System.Threading.Mutex]::new($false, 'Local\AxonBootV2Memory')
    $held = $false
    try {
        try { $held = $mutex.WaitOne(180000) }
        catch [System.Threading.AbandonedMutexException] { $held = $true }
        if (-not $held) { throw "memory busy" }
        python -I -B -X utf8 scripts/axon_memory.py @args
        if ($LASTEXITCODE -ne 0) { throw "check memory history" }
    } finally {
        if ($held) { $mutex.ReleaseMutex() }
        $mutex.Dispose()
    }
}
Invoke-AxonRecord list
git cat-file -e "$base^{commit}"
if ($LASTEXITCODE -ne 0) { throw "missing base" }
git show-ref --verify --quiet "refs/heads/$branch"
if ($LASTEXITCODE -eq 0) { throw "occupied branch" }
if (Test-Path -LiteralPath $tree) { throw "occupied worktree" }
git worktree add -b $branch $tree $base
if ($LASTEXITCODE -ne 0) { throw "worktree creation failed" }
Set-Location -LiteralPath $tree
$env:CARGO_TARGET_DIR = Join-Path $tree "target"
$env:CARGO_BUILD_JOBS = "1"
$env:RUST_TEST_THREADS = "1"
$env:PYTHONDONTWRITEBYTECODE = "1"
Invoke-AxonRecord start "boot-v2 L2 路由与上下文策略帕累托进化轨与四臂消融矩阵" --area "evolution" --actor "未知"
```

> 可靠知道自身身份时把 `"未知"` 换成实际标签。保存返回的 `$iterId`。此后所有操作限定在 `$tree` 内；换终端时重新 `Set-Location` 并恢复环境变量与 `Invoke-AxonRecord`。

## 写入边界（独占，仅限以下 4 个新文件）

- `scripts/evolution/policy-evo.mjs`
- `scripts/evolution/policy-evo.test.mjs`
- `scripts/evolution/ablation-matrix.mjs`
- `scripts/evolution/ablation-matrix.test.mjs`

**严禁触碰（只读 / 禁止）**：
- `scripts/evolution/select.mjs`（裁判黑名单，仅允许 import 复用）
- `scripts/evolution/archive.mjs`（仅允许 import 复用其谱系与 `misleading_experience_count` 反向计分）
- `scripts/evolution/funnel.mjs`、`scripts/evolution/loop.mjs`、`scripts/evolution/run-cycle.mjs`
- `scripts/cost-audit/audit.mjs`（只读对齐可比口径）
- `scripts/file_budget.json`、`scripts/module_manifest.json`、`docs/REPO_MAP.md`
- 任何 Rust 源码、主仓未提交文件、线上 `:4771` 及其他线工作树

## 免费池 MCP 分工规则

若接入 `axon-rs_pool`：先查 `axon_status`，确认空闲 `free_pool` 槽位。`workspaceKey` 指向 `D:\DSH program\axon-rs\.local\boot-v2\L2`，`maxCostTier="free_pool"`。独立分析用 `readonly`；委派写手用 `writer` + `worktree` 隔离 + 独占文件，审阅 diff 后用 `axon_apply_worktree` 合入本树并复测。禁止外发凭据与递归派工。

## 具体交付物

### 1. `scripts/evolution/policy-evo.mjs`（零外部依赖 Node ESM）
只读参考：`scripts/evolution/archive.mjs`、`scripts/evolution/select.mjs`、`crates/axon-router/src/online.rs`。
- 定义显式、可校验的策略参数空间（JSON Schema 风格校验函数）：
  - **路由参数**：`tailP95WindowMinSamples`（如 `5`–`30`）、`tailP95DegradeRatio`、`hedgeDelayMs`（如 `6000`–`24000`）、`cooldownBaseMs` / `cooldownMaxMs`、`recoveryProbeInterval`。
  - **上下文参数**：`symbolPackBudgetRatio`、`referenceFilesMaxCount`、`referenceFilesMaxBytes`、`outputFoldMinLines`、`readDeltaEnabled`。
- 支持读取 JSONL 执行轨迹（及可选只读 SQLite 导出的摘要 JSON），严格区分 `dataKind: 'real' | 'simulated'`，并按任务族隔离 `train` 与 `heldOut` 留出集（检测重合即报错拦截）。
- 实现**帕累托前沿支配判定**：候选策略必须满足硬约束（`heldOutDeliveryRate >= baselineDeliveryRate` 且 `heldOutBudgetViolations === 0` 且无受保护任务回归），同时在 `costPerQualifiedDelivery` 或 `p95LatencyMs` 上至少一项严格改善且另一项不恶化，才可进入 `frontier` / 判定 `promote`。
- 集成**误导经验反向计分**：若某策略在 `train` 涨分但在 `heldOut` 掉分，自动记录 `misleading_experience_count`（与 `archive.mjs` `experienceMetrics` 字段一致：`helpful_experience_count`、`misleading_experience_count`、`net_experience_gain`），降权并输出 `rollback` 指针与原因。
- 提供 CLI 入口（`--trajectories`、`--baseline-policy`、`--candidates`、`--held-out`、`--out-dir`、`--json`）及可单测纯函数。

### 2. `scripts/evolution/ablation-matrix.mjs`（零外部依赖 Node ESM）
- 确定性评估标准 **4 臂消融矩阵**：
  1. `arm0_baseline_strong`：固定强模型基准
  2. `arm1_routing_only`：仅开启智能路由（不含上下文裁剪与 Swarm 并行）
  3. `arm2_routing_context`：路由 + 上下文优化（`symbol_pack` / `output_fold` / `read_delta`）
  4. `arm3_full_swarm`：路由 + 上下文 + Swarm 并行隔离
- 严格对齐 `audit.mjs` 可比性纪律：
  - 逐任务对齐 `taskId`、`inputDigest`、`budget`、`verifier`，缺项/重复/窗口混杂即标 `comparable: false` 与具体原因，**严禁**计算节省百分比。
  - 针对上下文优化，单独计算**净字节收益** = `savedInputBytes - missedDependencyReworkBytes` 与**净成本收益**，显式暴露“省了字节却因漏依赖返工反而更贵”的反例。
  - `dataKind === 'simulated'` 时输出强制标记 `realSavingsClaimAllowed: false`，绝不伪造真实省钱结论。
- 产出机器可读 JSON 与简洁中文 Markdown 消融报告表。

### 3. 完整离线单元测试（`.test.mjs`）
- `policy-evo.test.mjs`：覆盖参数越界拒绝、`train`/`heldOut` 泄露拦截、帕累托支配（双优/单优不恶化/权衡入前沿/退化拒晋级）、过拟合误导经验反向计分与自动回退、`dataKind` 校验、确定性排序与 JSON 输出。
- `ablation-matrix.test.mjs`：覆盖 4 臂完整配对计算、错配/缺题/重复题阻断、漏依赖返工净负收益反例、`simulated` 禁宣称真实节省、Markdown 表格渲染完整性。

## 阶段验收命令（本线必跑）

```powershell
node --test scripts/evolution/policy-evo.test.mjs scripts/evolution/ablation-matrix.test.mjs
# 用仓库现有 archive/select 回归确认零兼容破坏（只读运行）
node --test scripts/evolution/archive.test.mjs scripts/evolution/select.test.mjs
git diff --check
git status --short --untracked-files=all
```

## 交付与交接（`handoff.md`）

1. 通过后仅 `git add -- scripts/evolution/policy-evo.mjs scripts/evolution/policy-evo.test.mjs scripts/evolution/ablation-matrix.mjs scripts/evolution/ablation-matrix.test.mjs`，核对 `git diff --cached --name-only` 与 `--check` 后在 `boot-v2/l2-policy-evolution` 提交。**严禁**推送或合入 `main`。
2. 调用 `Invoke-AxonRecord log <ID> --actor "..." --status 已完成 --change "..." --check "..." --next "交 Z 在 Window 2 合入并接真实 pool.db/消融账单实跑" --file ... --commit ...`，收尾执行 `pending` 与 `verify`。
3. 在 `.local/runs/L2-<ID>/handoff.md` 记录：基线、分支、提交 SHA、4 文件清单、实测命令与通过/失败数、与 `archive.mjs`/`select.mjs` 的契约复用说明、待 Z Window 1/2 接入真实商业账单与 `pool.db` 轨迹的缺口、可否合入。
