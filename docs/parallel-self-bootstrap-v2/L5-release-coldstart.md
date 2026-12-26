# L5（Wave C + Wave A 准备）｜ 外部冷启动自动化验收 + 第 3 家同供应商消融计划生成器 + v0.2.1 预检

你是 Axon 自举 2.0 的并行开发会话 **L5**。请直接完成冷启动验收测试套、第 3 家同供应商消融 A/B 计划生成器、只读 v0.2.1 发版预检报告与本地交接，不止写方案。本任务自包含，可与 L1–L4 并行开发。

- **撬动维度（参考，严禁自动涨分）**：`产品易用性 8→9`、`商业化成熟度 4→6+`、`真实成本收益证明 7→9`（准备 Window 1 实验弹药）
- **目标**：自动化验收干净外部用户按 `docs/QUICKSTART-EXTERNAL.md` 从零安装与冷启动的每一步，产出可直接供 **Z 的 Window 1** 独占执行的第 3 家同供应商消融 A/B 计划生成器，并出具只读 v0.2.1 四平台发版核对清单（**绝不自动点击 Publish**）。

## 首次启动（PowerShell 7）

先只读核对 `D:\DSH program\axon-rs\AGENTS.md` 与 `git worktree list`。确认分支 `boot-v2/l5-release-coldstart` 与目录空闲后再建树。

```powershell
$ErrorActionPreference = "Stop"
$root = 'D:\DSH program\axon-rs'
$base = '56df4c667b119c5d39ae3ac06d8d41728a61c4b3'
$tree = 'D:\DSH program\axon-rs\.local\boot-v2\L5'
$branch = 'boot-v2/l5-release-coldstart'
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
Invoke-AxonRecord start "boot-v2 L5 外部冷启动验收与第 3 家同供应商消融计划生成器" --area "release-onboarding" --actor "未知"
```

> 可靠知道自身身份时把 `"未知"` 换成实际标签。保存返回的 `$iterId`。此后所有操作限定在 `$tree` 内；换终端时重新 `Set-Location` 并恢复环境变量与 `Invoke-AxonRecord`。

## 写入边界（独占，仅限以下 3 个新文件）

- `scripts/tests/test_cold_start_onboarding.py`
- `scripts/cost-audit/ablation-vendor-plan.mjs`
- `scripts/cost-audit/ablation-vendor-plan.test.mjs`

**严禁触碰（只读 / 禁止）**：
- `scripts/cost-audit/audit.mjs`、`scripts/cost-audit/reconcile-track2-day2.mjs`、`scripts/cost-audit/import-gfg-logs.mjs`
- `scripts/install.ps1`、`scripts/install.sh`、`docs/QUICKSTART-EXTERNAL.md`、`scripts/dashboard/data/*`
- `.github/workflows/*`、任何 Rust 源码、用户真实 `~/.axon-rs`、线上 `:4771` 及其他线工作树
- **严禁**执行 `gh release edit --draft=false` 或任何发布/推送操作！**严禁**在本线调用任何商业供应商 API（账单实验留给 Z Window 1 独占窗口）！

## 免费池 MCP 分工规则

若接入 `axon-rs_pool`：先查 `axon_status`，确认空闲 `free_pool` 槽位。`workspaceKey` 指向 `D:\DSH program\axon-rs\.local\boot-v2\L5`，`maxCostTier="free_pool"`。禁止外发凭据、账单与递归派工。

## 具体交付物

### 1. `scripts/tests/test_cold_start_onboarding.py`（Python 3.10+ 仅标准库 unittest）
只读参考：`docs/QUICKSTART-EXTERNAL.md`、`scripts/install.ps1`、`scripts/install.sh`、`scripts/tests/test_install_scripts.py`。
- 模拟完全干净的外部用户环境（隔离临时 `HOME` / `USERPROFILE` / `PATH` / 临时安装目录，**绝不触碰用户真实 `~/.axon-rs` 或 `:4771`**）：
  - 解析 `docs/QUICKSTART-EXTERNAL.md` 中的命令与 CLI 子命令，核对与本仓 `axon` CLI 实际命令/参数契约一致（无过期 flag 或失效脚本路径；若本树无预编 `axon.exe`，支持环境变量指向已有二进制或对文档/源码枚举做确定性静态核验并诚实标明跳过的运行时项）。
  - 校验 `scripts/install.ps1` / `scripts/install.sh` 在隔离离线目录中的语法、参数帮助、SHA-256 正常包校验通过与篡改 1 字节拒装（fail-closed）。
  - 统计外部冷启动必经步骤数与潜在摩擦点清单（如缺少环境变量、未明示依赖），输出可读摘要。

### 2. `scripts/cost-audit/ablation-vendor-plan.mjs`（零外部依赖 Node ESM）
只读参考：`scripts/cost-audit/audit.mjs`、`scripts/cost-audit/run-paired-audit.mjs`、`scripts/cost-audit/benchmark/`。
- 为 **第 3 家商业供应商同供应商内消融 A/B**（例如 DeepSeek 官方强模型 vs 快/低价模型，或任意传入的同供应商双档配置）生成零混杂实验计划与预检器：
  - 输出冻结的 4 臂（或 2 臂配对）任务清单、确定性 `manifestDigest`（SHA-256）与时间窗隔离检查表（UTC/PST/供应商账单时区对齐提示）。
  - 提供**窗口污染预检函数**：接收窗口内导出的调用摘要 JSON，断言 `crossVendorContamination === 0`、`freeCreditsUsed === 0`、`windowOverlap === false`、`missingUsageCount === 0`，任何一条不满足即 `comparableReady: false`。
  - 生成严格兼容未改动 `scripts/cost-audit/audit.mjs` 的空模板 `observed-plan.template.json`（**严禁**填伪造实付数字）。
- 配套 `scripts/cost-audit/ablation-vendor-plan.test.mjs`：覆盖 `manifestDigest` 确定性、同供应商强/快双档校验、拒绝跨供应商混配、污染预检 4 类阻断反例、模板不含伪造已结算金额。

### 3. 只读 v0.2.1 发版预检报告（写入 `.local/runs/L5-<ID>/release-readiness.md`）
- 若本机 `gh` 已认证且可访问，**只读**运行 `gh release view v0.2.1 -R DongLiKVK/AXON --json tagName,isDraft,isPrerelease,assets,url`（无网络或未认证则诚实记录「只读跳过，待人工核对」）。
- 核对 4 平台资产完整性（Win / Linux / macOS arm64 / macOS x86_64 + `SHA256SUMS.txt`）与当前 `origin/main` 差异，列出人工点击 Publish 前的最后检查项。

## 阶段验收命令（本线必跑）

```powershell
python -I -B -X utf8 -m unittest scripts/tests/test_cold_start_onboarding.py -v
node --test scripts/cost-audit/ablation-vendor-plan.test.mjs
# 只读复核既有安装脚本单测无冲突
python -I -B -X utf8 -m unittest scripts/tests/test_install_scripts.py -v
git diff --check
git status --short --untracked-files=all
```

## 交付与交接（`handoff.md`）

1. 通过后仅 `git add -- scripts/tests/test_cold_start_onboarding.py scripts/cost-audit/ablation-vendor-plan.mjs scripts/cost-audit/ablation-vendor-plan.test.mjs`，核对暂存清单与 `--check` 后在 `boot-v2/l5-release-coldstart` 分支提交。**严禁**推送、发布或合入 `main`。
2. 调用 `Invoke-AxonRecord log <ID> --actor "..." --status 已完成 ...`，收尾运行 `pending` 与 `verify`。
3. 在 `.local/runs/L5-<ID>/handoff.md` 写明：基线、分支、提交 SHA、3 文件清单、实测命令与通过/失败数、冷启动步骤核对结果、消融计划生成的模板位置、v0.2.1 只读发版核对结论（需人工决定 Publish）、发现的只读文档/脚本缺陷（如有）、可否合入。
