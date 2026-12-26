# L3（Wave B）｜ 独立仓 `axon-soma` 对接 `:4771` v0.2.1/v0.2.2 接口与故障谱系回灌

你是 Axon 自举 2.0 的并行开发会话 **L3**。本线工作在**独立仓库 `axon-soma`** 中，与 `axon-rs` 各线文件零重叠，完全可并行开工。请直接完成实现、离线 Mock E2E 单测、clippy、健康检查与本地交接。

- **撬动维度（参考，严禁自动涨分）**：`产品易用性 8→9`、`自动版本进化 8→9`（真实外部负载反哺引擎谱系）、`商业化成熟度` 底座
- **目标**：在 `axon-soma` 的 `soma-core` 中新增纯 Rust、零 `unsafe`、零生产 `unwrap()` 的 `:4771` v0.2.1/v0.2.2 类型化桥接客户端，打通：
  1. 逐调用用量透明 API（`/api/usage/calls`、`/api/usage/summary`）
  2. 三档资源模式（`/api/resource-profile`：`light` / `balanced` / `full`）
  3. 独立强停 CLI（`axon emergency-stop --json`）安全调用与 fail-closed 回执解析
  4. 脱敏故障事件 JSONL 导出器（直接兼容 `axon-rs` 的 `scripts/evolution/archive.mjs` `loadFailuresFromJsonl`），让 `axon-soma` 的大仓真实失败反哺 `axon-rs` 自进化！

## 首次启动（PowerShell 7）

> **跨仓边界**：代码修改仅限 `D:\DSH program\axon-soma\.local\boot-v2\L3`；仅在调用 `Invoke-AxonRecord` 登记里程碑时临时切换目录至 `D:\DSH program\axon-rs` 执行记忆脚本，**绝不修改 `axon-rs` 任何源码文件**。

```powershell
$ErrorActionPreference = "Stop"
$somaRoot = 'D:\DSH program\axon-soma'
$somaBase = '7af651441055222316067c32ec738cfc1fe5008c'
$tree = 'D:\DSH program\axon-soma\.local\boot-v2\L3'
$branch = 'boot-v2/l3-soma-feedback'
Set-Location -LiteralPath $somaRoot
function Invoke-AxonRecord {
    $prev = Get-Location
    $mutex = [System.Threading.Mutex]::new($false, 'Local\AxonBootV2Memory')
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
Invoke-AxonRecord start "boot-v2 L3 axon-soma 对接 :4771 v0.2.1/v0.2.2 接口与故障谱系回灌" --area "soma-bridge" --actor "未知"
```

> 可靠知道自身身份时把 `"未知"` 换成实际标签。保存返回的 `$iterId`。

## 写入边界（独占，仅限 `axon-soma` 以下 3 个文件）

- `crates/soma-core/src/engine/v022_bridge.rs`（新增）
- `crates/soma-core/src/engine/mod.rs`（仅新增 `pub mod v022_bridge;` 与最小重导出）
- `crates/soma-core/tests/engine_v022_bridge_e2e.rs`（新增）

**只读契约参考（`axon-rs` 侧，严禁修改）**：
- `D:\DSH program\axon-rs\crates\axon-pool\src\daemon\resource_profile_api.rs`
- `D:\DSH program\axon-rs\crates\axon-pool\tests\usage_api_and_soma_bridge.rs`
- `D:\DSH program\axon-rs\crates\axon-cli\src\emergency_stop_cmd.rs`
- `D:\DSH program\axon-rs\scripts\evolution\archive.mjs`（核对 `loadFailuresFromJsonl` 读取字段）
- 本仓：`crates/soma-core/src/engine/client.rs`、`crates/soma-core/src/engine/types.rs`

**严禁触碰**：`axon-rs` 任何文件、`axon-soma` 的 `apps/*` UI 层（留给下一波接入）、`Cargo.toml` / `Cargo.lock`（仅复用现有依赖，零新外部依赖）、线上 `:4771` 守护进程。

## 免费池 MCP 分工规则

若接入 `axon-rs_pool`：先查 `axon_status`，确认空闲 `free_pool` 槽位。`workspaceKey` 指向 `D:\DSH program\axon-soma\.local\boot-v2\L3`，`maxCostTier="free_pool"`。禁止外发凭据与递归派工。

## 具体交付物

### 1. `crates/soma-core/src/engine/v022_bridge.rs`（`#![forbid(unsafe_code)]`，生产零 `unwrap()`）
严格先读完上述 4 份只读契约文件，确保字段名、HTTP method、query 参数、状态码与 JSON 结构 **100% 与 `axon-rs` 实际代码一致**（不要猜测字段名！）：
1. **逐调用用量客户端**：
   - `fetch_usage_calls(...)`：`GET /api/usage/calls`（支持可选过滤参数与分页，拒绝超大响应体/截断 JSON）。
   - `fetch_usage_summary(...)`：`GET /api/usage/summary`。
2. **三档资源模式客户端**：
   - `ResourceProfileMode` 枚举（`Light` / `Balanced` / `Full`）。
   - `get_resource_profile(...)` / `set_resource_profile(...)`：读写 `/api/resource-profile`，非 2xx 或未知模式 fail-closed 返回结构化错误。
3. **独立强停 CLI 调用器**：
   - `invoke_emergency_stop(...)`：以超时限制安全执行 `axon emergency-stop --json`（可注入二进制路径与 runner 以便离线测试，**测试严禁执行真实全局强停**），严格解析 JSON 回执，非零退出/损坏 JSON/超时均 fail-closed。
4. **脱敏故障谱系回灌导出器**：
   - `SomaFailureLineageEvent`：记录 `timeout` / `context_truncated` / `lock_contention` / `sandbox_denied` / `empty_receipt` 等真实故障类别、失败签名、目标模块提示、发生时间与脱敏摘要。
   - 对摘要和报错字段执行凭据/Token 脱敏（过滤 `Bearer ...`、`sk-...`、`api_key=...`、`token=...` 等常见密钥模式，严禁明文落盘）。
   - `append_failure_lineage_jsonl(path, event)`：原子/追加写出单行 JSONL，字段严格兼容 `axon-rs/scripts/evolution/archive.mjs` 的 `loadFailuresFromJsonl`。

### 2. `crates/soma-core/tests/engine_v022_bridge_e2e.rs`
使用本地 `127.0.0.1:0` 动态端口 Mock HTTP Server（**绝不连接线上 `:4771`**）：
- 逐调用 `/api/usage/calls` 与 `/api/usage/summary` 正常解析 + 截断/畸形 JSON fail-closed。
- `/api/resource-profile` 读取与 `light`/`balanced`/`full` 切换 + 非法值/500 错误拦截。
- `emergency-stop` 回执解析（正常 JSON、损坏 JSON、非零退出码、注入 fake stub 可执行文件/命令校验）。
- 故障谱系 JSONL 导出：验证敏感凭据已脱敏、字段齐全、重复追加行格式合法且不包含换行注入。

## 阶段验收命令（本线必跑）

```powershell
cargo test --locked --offline -p soma-core --test engine_v022_bridge_e2e
cargo clippy --locked --offline -p soma-core --tests -- -D warnings
python -I -B -X utf8 scripts/check_code_health.py
git diff --check
git status --short --untracked-files=all
```

> 若 `scripts/check_code_health.py` 对新文件报行预算或命名问题，优先拆分本模块内部结构或确认符合 `soma-core` 健康棘轮规则，不要改动健康检查脚本本身。

## 交付与交接（`handoff.md`）

1. 通过后仅 `git add -- crates/soma-core/src/engine/v022_bridge.rs crates/soma-core/src/engine/mod.rs crates/soma-core/tests/engine_v022_bridge_e2e.rs`，在 `axon-soma` 的 `boot-v2/l3-soma-feedback` 分支本地提交。**严禁**推送或合入 `main`。
2. 经 `Invoke-AxonRecord log <ID> --actor "..." --status 已完成 ...` 登记（注意 `--file` 说明是 `axon-soma` 跨仓路径或放 `--ref`），收尾运行 `pending` 与 `verify`。
3. 在 `D:\DSH program\axon-soma\.local\runs\L3-<ID>\handoff.md` 写明：基线 `7af6514`、分支、提交 SHA、3 文件清单、实测命令与通过/失败数、JSONL 字段与 `archive.mjs` 对齐表、待 Z Window 2 对线上 `:4771` 实测联调项、可否合入。
