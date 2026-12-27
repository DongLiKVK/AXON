# S3A ｜ `axon-rs` 策略热载与回滚闭环（`/api/policy-profile`）

你是 Axon 自举 2.0 第二阶段的并行开发会话 **S3A**。请直接完成纯 Rust `PolicyProfile` 状态管理、`:4771` HTTP 热载与原子回滚端点、动态端口 E2E 集成测试与本地交接，不止写方案。本任务可与 S1 / S2 / S3B 并行开发。

- **撬动维度（参考，严禁自动涨分）**：`模型智能路由 8→9`、`上下文优化 8→9`、`自动版本进化 8→9`
- **直接靶点**：L2 `policy-evo.mjs` 目前只产出建议 JSON，尚无受校验的 `:4771` 热载与回滚通道。本线严格对齐 `scripts/evolution/policy-evo.mjs` 的 `POLICY_PARAM_SCHEMA`，打通 `GET /api/policy-profile`、`PUT /api/policy-profile`、`POST /api/policy-profile/rollback`。

## 首次启动（PowerShell 7）

先只读核对 `D:\DSH program\axon-rs\AGENTS.md` 与 `git worktree list`。确认分支 `boot-v2-s2/s3a-policy-hotload` 与目录空闲后再建树。

```powershell
$ErrorActionPreference = "Stop"
$root = 'D:\DSH program\axon-rs'
$base = '5a46223a37d7b13cafd6efcd2636837fcfbe01b6'
$tree = 'D:\DSH program\axon-rs\.local\boot-v2-s2\S3A'
$branch = 'boot-v2-s2/s3a-policy-hotload'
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
Invoke-AxonRecord start "boot-v2-s2 S3A axon-rs 策略热载与回滚闭环 (/api/policy-profile)" --area "policy-hotload" --actor "未知"
```

> 可靠知道自身身份时把 `"未知"` 换成实际标签。保存返回的 `$iterId`。此后所有操作限定在 `$tree` 内；换终端时重新 `Set-Location` 并恢复上述环境变量与 `Invoke-AxonRecord`。

## 写入边界（独占，仅限以下 6 个文件）

- `crates/axon-pool/src/policy_profile.rs`（新增）
- `crates/axon-pool/src/daemon/policy_profile_api.rs`（新增）
- `crates/axon-pool/src/lib.rs`（仅加 `pub mod policy_profile;`）
- `crates/axon-pool/src/daemon.rs`（仅加 `policy_profile` 状态字段与初始化，不重构无关逻辑）
- `crates/axon-pool/src/daemon/http_api.rs`（仅加 `#[path = "policy_profile_api.rs"] mod policy_profile_api;` 与路由分发）
- `crates/axon-pool/tests/policy_profile_api_s2.rs`（新增）

**严禁触碰（只读 / 禁止）**：
- `scripts/evolution/policy-evo.mjs`（只读核对 `POLICY_PARAM_SCHEMA` 精确字段与范围）
- `crates/axon-pool/src/daemon/resource_profile_api.rs`（只读参考风格与鉴权惯例）
- `crates/axon-pool/tests/mutation_kill_s2.rs`（S1 独占）
- `scripts/file_budget.json`、`scripts/module_manifest.json`、`docs/REPO_MAP.md`
- 线上 `:4771` 守护进程（严禁重启或替换 `axon.exe`，热切留给 Z2 Window 2）

## 代码与健康约束

- `#![forbid(unsafe_code)]`（零 `unsafe`）
- 生产代码 **0 `unwrap()`**（含锁毒化恢复或安全返回错误）
- 新文件生产行数 `< 800L`，每个函数 `< 120L`
- 严格先读 `scripts/evolution/policy-evo.mjs` 中完整的 `POLICY_PARAM_SCHEMA`，保证 **camelCase 字段名、默认值、最小/最大值与跨字段约束 100% 一致**（不要猜测区间！）。

## 免费池 MCP 分工规则

若接入 `axon-rs_pool`：先查 `axon_status` 确认空闲 `free_pool` 槽位。`workspaceKey` 指向 S3A 工作树，`maxCostTier="free_pool"`。禁止外发凭据与递归派工。

## 具体交付物

### 1. `crates/axon-pool/src/policy_profile.rs`
- `PolicyProfile` 结构体（`#[serde(rename_all = "camelCase", deny_unknown_fields)]`）：覆盖 `POLICY_PARAM_SCHEMA` 全部路由与上下文字段（`tailP95WindowMinSamples`、`tailP95DegradeRatio`、`hedgeDelayMs`、`cooldownBaseMs`、`cooldownMaxMs`、`recoveryProbeInterval`、`symbolPackBudgetRatio`、`referenceFilesMaxCount`、`referenceFilesMaxBytes`、`outputFoldMinLines`、`readDeltaEnabled`）。
- 严格 `validate(&self) -> Result<(), String>`：拦截任何越界、NaN/Inf、以及 `cooldownMaxMs < cooldownBaseMs` 等跨字段违规。
- 规范化 SHA-256 `canonical_sha256(&self) -> String`（确定性键序，保证与 JSON 摘要可核对）。
- `PolicyProfileStore`（线程安全 `Mutex`，有界历史栈上限 `16` 个快照）：
  - `snapshot()`：返回当前 `profile`、`policySha256`、`version`、`canRollback`、`previousPolicySha256`、`lastSourceCycleId`、`lastReason`。
  - `apply_update(next, source_cycle_id, reason)`：先校验，**失败时当前策略零改变**；成功后把旧快照压栈、版本递增、更新当前策略。
  - `rollback()`：原子弹出上一可用快照；若已在初始默认且无历史快照，返回明确 `no_previous_policy` 错误（不 panic）。
- 附简洁单元测试（校验边界、NaN/Inf、未知字段拒收、连续更新 + 回滚、栈上限 16 截断、SHA-256 确定性）。

### 2. `crates/axon-pool/src/daemon/policy_profile_api.rs`
参照 `daemon/resource_profile_api.rs` 复用相同鉴权、请求体大小上限与 JSON 响应惯例：
- `GET /api/policy-profile` → `200 OK` 返回快照 JSON。
- `PUT /api/policy-profile` → 接收 `{ "profile": { ... }, "sourceCycleId"?: "...", "reason"?: "..." }`（也可明确报错拒收畸形体）：合法返回 `200 OK`（含 `previousPolicySha256`、`active`）；越界/未知字段/损坏 JSON 返回 `400 Bad Request`（fail-closed，线上值不变）。
- `POST /api/policy-profile/rollback` → 有历史快照返回 `200 OK`（含 `rolledBackFromSha256` 与 `active`）；无历史快照返回 `409 Conflict`（`no_previous_policy`）。

### 3. `crates/axon-pool/tests/policy_profile_api_s2.rs`
在 `127.0.0.1:0` 动态端口启动隔离守护进程：
- 覆盖 `GET` 初始默认值与 `canRollback: false`。
- 覆盖 `PUT` 合法更新、`version` 递增、`policySha256` 变化、`canRollback: true`。
- 覆盖 `PUT` 越界参数、`cooldownMaxMs < cooldownBaseMs`、未知字段、畸形 JSON 返回 `400` 且未污染当前激活策略。
- 覆盖 `POST /rollback` 恢复上一版本 SHA-256，以及再次无历史时返回 `409`。
- 若守护鉴权开启，验证未授权请求被拒。

## 阶段验收命令（本线必跑）

```powershell
cargo test --locked --offline -p axon-pool --lib policy_profile
cargo test --locked --offline -p axon-pool --test policy_profile_api_s2
cargo clippy --locked --offline -p axon-pool --tests -- -D warnings
python -I -B -X utf8 scripts/check_code_health.py
git diff --check
git status --short --untracked-files=all
```

> 若 `check_code_health.py` 仅提示 `map_stale`（因新增模块未运行 `--sync-map`），**不要手改 `module_manifest.json` 或 `REPO_MAP.md`**，在 `handoff.md` 注明由 Z2 Window 2 统一执行 `--tighten --sync-map` 即可；其他任何违规必须清零。

## 交付与交接（`handoff.md`）

1. 仅暂存本线 6 个文件，核对 `git diff --cached --name-only` 与 `--check` 后在 `boot-v2-s2/s3a-policy-hotload` 分支提交。**严禁**推送或合入 `main`。
2. 调用 `Invoke-AxonRecord log <ID> --actor "..." --status 已完成 ...`，收尾运行 `pending` 与 `verify`。
3. 在 `.local/runs/S3A-<ID>/handoff.md` 记录：基线 `5a46223`、分支、提交 SHA、6 文件清单、与 `policy-evo.mjs` 字段对齐表、实测命令与通过/失败数、待 Z2 Window 2 热切联调事项、可否合入。
