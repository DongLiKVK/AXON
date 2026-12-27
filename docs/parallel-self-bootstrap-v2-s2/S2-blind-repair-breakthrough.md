# S2 ｜ 20 题真历史盲修破冰（结构化解析 · 格式自纠 · 槽位轮换）

你是 Axon 自举 2.0 第二阶段的并行开发会话 **S2**。请直接完成 `run-blind.mjs` 升级、新增 `blind-harvest-runner.mjs` 桥接器、离线 mock 单测与本地交接，不止写方案。本任务可与 S1 / S3A / S3B 并行开发。

- **撬动维度（参考，严禁自动涨分）**：`自主生成自身修复 7→9`
- **直接靶点**：第一阶段 20 题真实盲修 `0 / 20`（`14/20 invalid_json`、`5/20 >16KB` 已由 `79b818f` 修复至 `over16KB=0`、`1/20 lan_gpu_offline`）。本线打通「真历史采矿清单 → `:4771` 免费池严格盲修 → 隔离验证 → 细粒度分桶报告」端到端闭环。

## 首次启动（PowerShell 7）

先只读核对 `D:\DSH program\axon-rs\AGENTS.md` 与 `git worktree list`。确认分支 `boot-v2-s2/s2-blind-repair` 与目录空闲后再建树。

```powershell
$ErrorActionPreference = "Stop"
$root = 'D:\DSH program\axon-rs'
$base = '5a46223a37d7b13cafd6efcd2636837fcfbe01b6'
$tree = 'D:\DSH program\axon-rs\.local\boot-v2-s2\S2'
$branch = 'boot-v2-s2/s2-blind-repair'
Set-Location -LiteralPath $root
function Invoke-AxonRecord {
    $mutex = [System.Threading.Mutex]::new($false, 'Local\AxonBootV2S2Memory')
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
Invoke-AxonRecord start "boot-v2-s2 S2 20 题真历史盲修破冰（结构化解析与桥接器）" --area "self-repair" --actor "未知"
```

> 可靠知道自身身份时把 `"未知"` 换成实际标签。保存返回的 `$iterId`。此后所有操作限定在 `$tree` 内；换终端时重新 `Set-Location` 并恢复上述环境变量与 `Invoke-AxonRecord`。

## 写入边界（独占，仅限以下 4 个文件）

- `scripts/self-repair/run-blind.mjs`
- `scripts/self-repair/run-blind.test.mjs`
- `scripts/self-repair/blind-harvest-runner.mjs`（新增）
- `scripts/self-repair/blind-harvest-runner.test.mjs`（新增）

**严禁触碰（只读 / 禁止）**：
- `scripts/self-repair/trial.mjs`（裁判黑名单，仅允许 import 契约）
- `scripts/self-repair/harvest-bugs.mjs`（只读对齐输入清单格式）
- `scripts/self-repair/mutate-check.mjs`（S1 独占）
- `scripts/file_budget.json`、`scripts/module_manifest.json`、`docs/REPO_MAP.md`
- 任何 Rust 源码及其他并行线工作树

## 免费池 MCP 分工规则

若接入 `axon-rs_pool`：先查 `axon_status` 确认空闲 `free_pool` 槽位。`workspaceKey` 指向 S2 工作树，`maxCostTier="free_pool"`。禁止外发凭据与递归派工。

## 具体交付物

### 1. 升级 `scripts/self-repair/run-blind.mjs` & `.test.mjs`
只读参考第一阶段失败回执：`D:\DSH program\axon-rs\.local\runs\Z-20261227-071729-19b5eb36\l1-blind-live-report.json`。
1. **严格零泄露结构化 JSON 提取器**（升级 `normalizeCandidateReply`）：
   - 兼容纯 JSON、单/多 Markdown code fence、解释性前后文包裹的平衡 `{...}` JSON 对象（优先选取同时包含补丁字段 `before`/`after` 或 `edits` 的最后一个合法对象，严禁执行 `eval`）。
   - 对空回复、无 JSON、损坏 JSON 给出明确结构化错误码 `invalid_json` / `empty_reply`。
2. **瞬态槽位故障自动排除轮换**：
   - 捕获 `lan_gpu_offline`、HTTP `503`、`slot_unavailable` 等瞬态槽位错误时，自动将失败槽位加入 `excludeSlots` 并换槽重试（**不白白消耗语义修复预算**，但保留硬上限防止死循环）。

### 2. 新增 `scripts/self-repair/blind-harvest-runner.mjs`（零外部依赖 Node ESM）
桥接 `harvest-bugs.mjs` 产出的冻结清单（`single_file` + `multi_file`）与 `:4771` `free_pool` 盲修：
1. **每次派发前强制防答案穿越检查**：断言 `problem.json` 不含 commit SHA、修复 diff、隐藏测试函数名或敏感凭据（命中即计 `leakGuardBlocked++` 并拒发）。
2. **双形态严格补丁校验**：
   - 单文件：`{ "file": "...", "before": "...", "after": "..." }`
   - 多文件：`{ "edits": [{ "file": "...", "before": "...", "after": "..." }, ...] }`
   - 强制校验：每个 `file` 都在 `allowFiles` 内（否则 `out_of_scope`）；`before` 在源码中必须精确且唯一匹配（否则 `before_not_found`）；`after` 非空且不同于 `before`。
3. **有界格式自纠重试**：
   - 遇 `invalid_json` / schema 错误时，触发**最多 1 次纯格式修复重试**（仅传脱敏语法错误提示 + 排除刚才失败的槽位），另加**最多 2 次语义修复尝试**。
4. **隔离临时 Git 副本验收 + 细粒度报告**：
   - 先跑公开测试，通过后再跑隐藏测试（候选固定后运行，严禁泄露隐藏报错给模型）。
   - 输出 JSON 报告字段：`totalTasks`、`passed`、`passRate`、`firstHitRate`、`singleFilePassRate`、`multiFilePassRate`、`hiddenPassCount`、`leakGuardBlocked`、`counts`（分桶：`passed` / `invalid_json` / `out_of_scope` / `before_not_found` / `public_test_failed` / `hidden_test_failed` / `slot_unavailable`）、`results[]`。
   - 提供 CLI 入口（`--harvest-dir`、`--mcp-url`、`--max-tasks`、`--concurrency`、`--out`、`--dry-run`、`--json`）与可注入 `mcpCaller` 的纯函数接口。

### 3. 完整离线单元测试（`.test.mjs`）
- `run-blind.test.mjs`：保留既有测试全绿，新增前/后文包裹 JSON、多 code fence 选择、平衡花括号转义字符串、`lan_gpu_offline` 自动换槽排除单测。
- `blind-harvest-runner.test.mjs`：覆盖单文件/多文件补丁校验与隔离应用、越界 `out_of_scope` 拦截、`before_not_found`、纯格式自纠重试（≤1 次）、防答案穿越阻断（`leakGuardBlocked`）、公开过/隐藏挂判定、以及完整分桶统计。

## 阶段验收命令（本线必跑）

```powershell
node --test scripts/self-repair/run-blind.test.mjs scripts/self-repair/blind-harvest-runner.test.mjs scripts/self-repair/harvest-bugs.test.mjs
git diff --check
git status --short --untracked-files=all
```

> 若执行时 `:4771` 空闲且不与其它重负载冲突，可选用 **4 题小冒烟**验证真实链路（`--max-tasks 4 --max-cost-tier free_pool`）；**完整 20 题真盲修实跑留给 Z2 Window 2** 串行执行，避免与 S1 突变扫描抢占槽位。

## 交付与交接（`handoff.md`）

1. 仅暂存本线 4 个文件，核对 `git diff --cached --name-only` 与 `--check` 后在 `boot-v2-s2/s2-blind-repair` 分支提交。**严禁**推送或合入 `main`。
2. 调用 `Invoke-AxonRecord log <ID> --actor "..." --status 已完成 ...`，收尾运行 `pending` 与 `verify`。
3. 在 `.local/runs/S2-<ID>/handoff.md` 记录：基线 `5a46223`、分支、提交 SHA、4 文件清单、单测结果、可选 4 题冒烟回执（或注明待 Z2 Window 2 跑满 20 题）、可否合入。
