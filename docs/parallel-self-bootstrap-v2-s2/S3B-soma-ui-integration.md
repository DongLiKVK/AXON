# S3B ｜ 独立仓 `axon-soma` TUI & Desktop 接入 `:4771` v0.2.2 能力

你是 Axon 自举 2.0 第二阶段的并行开发会话 **S3B**。本线工作在**独立仓库 `axon-soma`** 中，与 `axon-rs` 各线文件零重叠，可完全并行开工。请直接完成 Desktop 后端/面板、TUI 命令、离线 Mock 测试、clippy、健康检查与本地交接。

- **撬动维度（参考，严禁自动涨分）**：`产品易用性 8→9`、`商业化成熟度` 底座
- **目标**：把 L3 已合入 `soma-core` 的 `v022_bridge`（逐调用用量、三档资源模式、独立强停、故障谱系 JSONL 回灌）挂接到 **`soma-desktop`** 与 **`soma-tui`**，让用户在桌面端与终端都能直接可视化查看与安全操作。

## 首次启动（PowerShell 7）

> **跨仓边界**：代码修改仅限 `D:\DSH program\axon-soma\.local\boot-v2-s2\S3B`；仅在 `Invoke-AxonRecord` 登记里程碑时临时切换至 `D:\DSH program\axon-rs` 执行记忆脚本。**严禁修改 `axon-rs` 任何文件，严禁改写 `axon-soma` Git 历史**（未推送历史 `d92ce3d` 的 3 处合成夹具字面量待用户另行决定）。

```powershell
$ErrorActionPreference = "Stop"
$somaRoot = 'D:\DSH program\axon-soma'
$somaBase = 'fe535f88880292d4b3fb12299d7988be5d34bb04'
$tree = 'D:\DSH program\axon-soma\.local\boot-v2-s2\S3B'
$branch = 'boot-v2-s2/s3b-soma-ui'
Set-Location -LiteralPath $somaRoot
function Invoke-AxonRecord {
    $prev = Get-Location
    $mutex = [System.Threading.Mutex]::new($false, 'Local\AxonBootV2S2Memory')
    $held = $false
    try {
        try { $held = $mutex.WaitOne(180000) }
        catch [System.Threading.AbandonedMutexException] { $held = $true }
        if (-not $held) { throw "memory busy" }
        Set-Location -LiteralPath 'D:\DSH program\axon-rs'
        python -I -B -X utf8 scripts/axon_memory.py @args
        if ($LASTEXITCODE -ne 0) { throw "check memory history" }
    } finally {
        Set-Location -LiteralPath $prev
        if ($held) { $mutex.ReleaseMutex() }
        $mutex.Dispose()
    }
}
git cat-file -e "$somaBase^{commit}"
if ($LASTEXITCODE -ne 0) { throw "missing soma base" }
git show-ref --verify --quiet "refs/heads/$branch"
if ($LASTEXITCODE -eq 0) { throw "occupied branch" }
if (Test-Path -LiteralPath $tree) { throw "occupied worktree" }
git worktree add -b $branch $tree $somaBase
if ($LASTEXITCODE -ne 0) { throw "worktree creation failed" }
Set-Location -LiteralPath $tree
$env:CARGO_TARGET_DIR = Join-Path $tree "target"
$env:CARGO_BUILD_JOBS = "1"
$env:RUST_TEST_THREADS = "1"
$env:PYTHONDONTWRITEBYTECODE = "1"
Invoke-AxonRecord start "boot-v2-s2 S3B axon-soma TUI & Desktop 接入 :4771 v0.2.2 能力" --area "soma-ui" --actor "未知"
```

> 可靠知道自身身份时把 `"未知"` 换成实际标签。保存返回的 `$iterId`。

## 写入边界（独占，仅限 `axon-soma` 以下路径）

- **Desktop 后端**：
  - `apps/soma-desktop/src/v022_commands.rs`（新增，`<= 400L`）
  - `apps/soma-desktop/src/lib.rs`（仅注册模块与命令，保持最小改动）
  - `apps/soma-desktop/tests/v022_commands_e2e.rs`（新增，`<= 400L`）
- **Desktop UI**：
  - `apps/soma-desktop/ui/pool_v022_panel.js`（新增，`<= 400L`，纯 `createElement`/`textContent`，**严禁**使用不安全的 HTML 字符串拼接 API）
  - `apps/soma-desktop/ui/panels.js`（仅最小挂载入口）
  - `apps/soma-desktop/ui/index.html`（仅引入 `<script src="pool_v022_panel.js">` 与最小容器挂载点）
- **TUI**：
  - `apps/soma-tui/src/commands/pool_v022.rs`（新增，`<= 400L`）
  - `apps/soma-tui/src/commands/mod.rs`（或先核对真实命令分发入口文件做最小挂接，优先不动大型核心文件）
  - `apps/soma-tui/tests/pool_v022_tui_e2e.rs`（新增，`<= 400L`）

**硬性禁止**：
- 严禁修改 `axon-rs` 任何文件、严禁修改 `soma-core`（仅调用既有 `v022_bridge` 公共接口；如发现缺少小导出先在 `handoff.md` 标明再决定是否最小暴露）。
- 严禁修改 `Cargo.toml`/`Cargo.lock`（零新外部依赖）、严禁修改 `axon-soma/scripts/check_code_health.py` 或预算配置。
- 严禁使用外部 CDN、严禁在 UI JS 中使用危险 HTML 注入赋值、严禁在自动化测试中执行真实宿主 `axon emergency-stop`。
- 严禁改动 `axon-soma-wt-w10-*` 其他工作树或改写 `axon-soma` 历史提交。

## 具体交付物

### 1. 先只读核对 `v022_bridge` 真实导出与现有 UI/TUI 惯例
读取 `crates/soma-core/src/engine/v022_bridge/{mod,usage,resource_profile,emergency_stop,failure_lineage}.rs` 以及 `apps/soma-desktop/src/lib.rs`、`apps/soma-desktop/ui/panels.js`、`apps/soma-tui/src/commands/`，按真实签名与风格挂接。

### 2. `soma-desktop`（后端 + 面板）
- 后端命令（`#![forbid(unsafe_code)]`，生产零 `unwrap()`）：
  - 获取 `/api/usage/summary`（全局调用数、Token、缓存命中摘要）
  - 获取 / 切换 `/api/resource-profile`（`light` / `balanced` / `full`，非法值 fail-closed 报错）
  - 触发独立强停（**强制显式参数 `confirmed: true`**，否则拒绝执行并返回结构化错误 `confirmation_required`；支持注入测试用 runner/stub）
  - 返回当前故障谱系 JSONL 回灌文件路径与脱敏状态提示
- UI 面板 `pool_v022_panel.js`（零外部依赖、纯安全 DOM）：
  - 展示用量摘要卡片、三档资源模式切换按钮（带明确当前态）、带二次确认门的「独立强停」按钮与回执区、故障谱系 JSONL 路径提示。

### 3. `soma-tui`（斜杠命令）
- `/usage`：调用 `v022_bridge` 拉取摘要并输出紧凑可读文本（不可达时诚实报错不 panic）。
- `/profile` / `/profile <light|balanced|full>`：查看或切换三档资源模式，非法参数给出明确用法提示。
- `/estop`：无 `--confirm` 时 **fail-closed 拒绝执行**并提示需 `/estop --confirm`；仅在显式携带 `--confirm` 时调用强停并渲染结构化回执。

### 4. 离线 Mock E2E 与静态安全校验
- `apps/soma-desktop/tests/v022_commands_e2e.rs`：本地 `127.0.0.1:0` Mock HTTP 服务测试用量摘要、三档切换、非法档位拦截、未确认强停拒执行、强停 JSON 回执解析。
- `apps/soma-tui/tests/pool_v022_tui_e2e.rs`：测试 `/usage`、`/profile` 读写与非法值拦截、`/estop` 缺 `--confirm` 拒绝与带 `--confirm` mock 回执。
- 核查 `apps/soma-desktop/ui/pool_v022_panel.js` 不含任何 HTML 字符串注入 API 或 `http(s)://` 外链资源。

## 阶段验收命令（本线必跑）

```powershell
cargo test --locked --offline -p soma-tui -p soma-desktop
cargo clippy --locked --offline -p soma-tui -p soma-desktop --tests -- -D warnings
python -I -B -X utf8 scripts/check_code_health.py
git diff --check
git status --short --untracked-files=all
```

> 若 `soma-desktop` 在无 Tauri 运行时的 CLI 环境下有特定 feature 要求，先查 `apps/soma-desktop/Cargo.toml` 沿用仓库现有验证命令；所有新文件须满足 `<= 400L` 与 `check_code_health.py` `violations=0`。

## 交付与交接（`handoff.md`）

1. 通过后仅暂存本线修改文件，在 `axon-soma` 的 `boot-v2-s2/s3b-soma-ui` 分支本地提交（Conventional Commit）。**严禁**推送或合入 `main`（尤其禁止强推历史）。
2. 经 `Invoke-AxonRecord log <ID> --actor "..." --status 已完成 ...` 登记（跨仓路径放 `--ref`），收尾运行 `pending` 与 `verify`。
3. 在 `D:\DSH program\axon-soma\.local\runs\S3B-<ID>\handoff.md` 写明：基线 `fe535f8`、分支、提交 SHA、改动文件清单、实测命令与通过/失败数、待 Z2 Window 2 对线上 `:4771` 实机联调项、可否合入。
