# L1（Wave A）｜ 动态盲修历史采矿 + 核心 Crate 语义突变工厂

你是 Axon 自举 2.0 的并行开发会话 **L1**。请直接完成实现、离线单测、边界反例和本地交接，不止写方案。本任务自包含，可与 L2–L5 并行开发。

- **撬动维度（参考，严禁自动涨分）**：`自主生成自身修复 7→9`、`自动化验证 9→10`
- **目标**：把当前饱和的 4 道单文件固定盲修题库扩展为 **≥ 20 道来自真实 `fix(*):` Git 历史的跨文件/单文件盲修题库**，并建立针对 `axon-core`、`axon-router`、`axon-pool`、`axon-store` 的**有界语义突变逃逸工厂**。

## 首次启动（PowerShell 7）

先只读核对 `D:\DSH program\axon-rs\AGENTS.md` 与 `git worktree list`。确认分支 `boot-v2/l1-blind-mutation` 与目录空闲后再建树。

```powershell
$ErrorActionPreference = "Stop"
$root = 'D:\DSH program\axon-rs'
$base = '56df4c667b119c5d39ae3ac06d8d41728a61c4b3'
$tree = 'D:\DSH program\axon-rs\.local\boot-v2\L1'
$branch = 'boot-v2/l1-blind-mutation'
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
Invoke-AxonRecord start "boot-v2 L1 动态盲修历史采矿与核心 Crate 语义突变工厂" --area "self-repair" --actor "未知"
```

> 可靠知道自身身份时把 `"未知"` 换成实际标签（如 `Neon`、`Codex`、`Claude Code`）。保存返回的 `$iterId`。此后所有编辑、命令与工具限定在 `$tree` 内；换终端时重新 `Set-Location` 并恢复上述环境变量与 `Invoke-AxonRecord`。

## 写入边界（独占，仅限以下 4 个新文件）

- `scripts/self-repair/harvest-bugs.mjs`
- `scripts/self-repair/harvest-bugs.test.mjs`
- `scripts/self-repair/mutate-check.mjs`
- `scripts/self-repair/mutate-check.test.mjs`

**严禁触碰（只读 / 禁止）**：
- `scripts/self-repair/trial.mjs`（裁判黑名单，仅允许 import / 读取契约）
- `scripts/self-repair/run-blind.mjs`（只读对齐输出清单格式）
- `scripts/file_budget.json`、`scripts/module_manifest.json`、`docs/REPO_MAP.md`
- 任何 Rust 生产/测试源码、主仓未提交文件、`axon-soma` 及其他线工作树
- 严禁运行 `check_code_health.py --tighten` / `--sync-map` 或重启 `:4771`

## 免费池 MCP 分工规则

若本会话接入 `axon-rs_pool`：先调 `axon_status` 确认有空闲 `free_pool` 槽位。`workspaceKey` 指向 `D:\DSH program\axon-rs\.local\boot-v2\L1`，`maxCostTier="free_pool"`。独立分析用 `role="readonly"`；拆分写手时严格用 `role="writer"`、`isolation="worktree"` 且每任务独占上述 4 文件之一，审阅真实 diff 后再用 `axon_apply_worktree` 合入本树并跑测试。**禁止**外发凭据或触碰黑名单，**禁止**子任务递归派工。

## 具体交付物

### 1. `scripts/self-repair/harvest-bugs.mjs`（零外部依赖 Node ESM）
只读参考：`scripts/self-repair/trial.mjs`、`scripts/self-repair/run-blind.mjs`、`crates/axon-bench/src/leak_guard.rs`。
- 从本地 Git 历史扫描 `fix(*):` / `fix:` 提交，优先选取同时包含「源码修改 + 新增/修改测试」且未触碰黑名单的提交。
- 按**单文件**与**多文件/跨 crate**分层导出冻结任务清单（目标从本仓真实历史产出 **≥ 20 道**任务 metadata；如本机浅克隆不足 20 道，如实报告可采数量与缺口，绝不伪造）。
- 对每道题分离：
  - `problem.json`：仅含反转 bug 后的必要源码切片、公开症状/报错摘要、允许编辑白名单与尝试上限（**严禁**包含修复 diff、commit SHA、隐藏测试名或解题提示）。
  - `hidden_tests`（仅落本机私有 `.local/runs/L1-<ID>/`，**严禁**提交到 Git 公开目录，防被模型污染）。
- 内置防答案穿越校验：复刻/对齐 `leakMarkers` 规则，扫描 `problem.json` 是否泄漏修复后特征串、commit hash、隐藏测试函数名或敏感凭据；命中即 fail-closed 拒出。
- 提供 CLI 入口（`--repo`、`--max-tasks`、`--out-dir`、`--dry-run`、`--json`）与可单测的纯导出函数。

### 2. `scripts/self-repair/mutate-check.mjs`（零外部依赖 Node ESM）
只读参考：`scripts/module_manifest.json`（读取各 crate 的 `fast_verify_cmd`）、`crates/axon-core/src/budget.rs`、`crates/axon-router/src/online.rs`、`crates/axon-pool/src/scheduler.rs`、`crates/axon-store/src/mission_leases.rs`。
- 针对 `axon-core`、`axon-router`、`axon-pool`、`axon-store` 四个核心 crate，定义可复现的确定性语义突变算子（如：边界比较符翻转 `<`/`<=`/`>`/`>=`、饱和减法归零、布尔守卫取反、冷却/重试早返跳过）。
- **绝不原地修改本树源码**：每次突变在独立临时 Git 副本（`os.tmpdir()` 或 `.local/runs/L1-<ID>/mutants/`）中应用单个突变并清理残留。
- 支持 `--dry-run` / `--plan-only`（零编译列出确定性突变计划与覆盖文件）和 `--run`（离线 `CARGO_NET_OFFLINE=true` 调用 `fast_verify_cmd` 并限时）。
- 输出结构化结果：`killed` / `escaped` / `build_failed` / `timeout`、逃逸率统计，并为每个 `escaped` 突变自动生成供免费池补写最小回归测试的脱敏工单 JSON。

### 3. 完整离线单元测试（`.test.mjs`）
- `harvest-bugs.test.mjs`：覆盖真实临时 Git 仓解析 `fix:` 提交、单文件/多文件分层、防泄漏拦截（命中隐藏测试名/修复 diff/密钥即拒）、跳过黑名单提交、幂等确定性 ID 与 manifest 格式校验。
- `mutate-check.test.mjs`：覆盖突变算子生成与唯一命中校验、边界翻转可逆性、模拟 runner 判定 `killed` / `escaped` / `build_failed` / `timeout`、逃逸工单脱敏生成及临时目录清理。

## 阶段验收命令（本线必跑）

```powershell
node --test scripts/self-repair/harvest-bugs.test.mjs scripts/self-repair/mutate-check.test.mjs
# 另用只读干跑校验在本仓真实 Git 历史上可采出任务与突变计划（输出落 .local/runs/L1-<ID>/）
node scripts/self-repair/harvest-bugs.mjs --repo . --max-tasks 25 --dry-run --json
node scripts/self-repair/mutate-check.mjs --repo . --manifest scripts/module_manifest.json --plan-only --json
git diff --check
git status --short --untracked-files=all
```

> 若时间/资源允许，可选在临时副本中实跑 2–3 个小型 `axon-core` 突变验证 `--run` 端到端链路；重型全仓突变扫描留给 **Z 的 Window 2** 串行执行，避免与并行线抢占本机 CPU/Cargo。

## 交付与交接（`handoff.md`）

1. 通过后仅 `git add -- scripts/self-repair/harvest-bugs.mjs scripts/self-repair/harvest-bugs.test.mjs scripts/self-repair/mutate-check.mjs scripts/self-repair/mutate-check.test.mjs`，核对 `git diff --cached --name-only` 与 `--check` 后在 `boot-v2/l1-blind-mutation` 分支提交（Conventional Commit）。**严禁**推送或合入 `main`。
2. 运行 `Invoke-AxonRecord log <ID> --actor "..." --status 已完成 --change "..." --check "..." --next "交 Z 在 Window 2 合入并实跑 20 题盲修与全量突变扫描" --file ... --commit ...`，收尾执行 `pending` 与 `verify`。
3. 在 `.local/runs/L1-<ID>/handoff.md` 写明：基线、分支、提交 SHA、4 个文件清单、实测命令与通过/失败数、干跑采出的真实历史题数（单文件 vs 多文件）与突变计划数、未实测项（全量 20 题实跑 / 核心 crate 全量突变实跑留给 Z Window 2）、可否合入。
