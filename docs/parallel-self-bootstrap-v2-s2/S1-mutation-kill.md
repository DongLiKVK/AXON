# S1 ｜ 核心 4 Crate 突变逐一击杀与全范围验证

你是 Axon 自举 2.0 第二阶段的并行开发会话 **S1**。请直接完成 `mutate-check.mjs` 的 `--verify-scope all` 升级、4 个核心 crate 逃逸突变的最小回归测试补齐、复扫实证与本地交接，不止写方案。本任务可与 S2 / S3A / S3B 并行开发。

- **撬动维度（参考，严禁自动涨分）**：`自动化验证 9→10`
- **直接靶点**：第一阶段 `Z-handoff.md` 实测 4 核心 crate 12 突变在 `--lib` 下逃逸 **11 / 12（91.67%）**。本线目标：通过 `--verify-scope all` 区分“已被集成测覆盖”与“真逃逸”，并补写最小回归测试，将 **12 突变逃逸率压降至 `< 20%`（≥ 10 / 12 击杀）**。

## 首次启动（PowerShell 7）

先只读核对 `D:\DSH program\axon-rs\AGENTS.md` 与 `git worktree list`。确认分支 `boot-v2-s2/s1-mutation-kill` 与目录空闲后再建树。

```powershell
$ErrorActionPreference = "Stop"
$root = 'D:\DSH program\axon-rs'
$base = '5a46223a37d7b13cafd6efcd2636837fcfbe01b6'
$tree = 'D:\DSH program\axon-rs\.local\boot-v2-s2\S1'
$branch = 'boot-v2-s2/s1-mutation-kill'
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
Invoke-AxonRecord start "boot-v2-s2 S1 核心 4 Crate 突变逐一击杀与全范围验证" --area "mutation-kill" --actor "未知"
```

> 可靠知道自身身份时把 `"未知"` 换成实际标签。保存返回的 `$iterId`。此后所有操作限定在 `$tree` 内；换终端时重新 `Set-Location` 并恢复上述环境变量与 `Invoke-AxonRecord`。

## 写入边界（独占，仅限以下 6 个文件）

- `scripts/self-repair/mutate-check.mjs`（升级 `--verify-scope all` 与定向复扫）
- `scripts/self-repair/mutate-check.test.mjs`
- `crates/axon-core/tests/mutation_kill_s2.rs`（新增）
- `crates/axon-router/tests/mutation_kill_s2.rs`（新增）
- `crates/axon-pool/tests/mutation_kill_s2.rs`（新增）
- `crates/axon-store/tests/mutation_kill_s2.rs`（新增）

**严禁触碰（只读 / 禁止）**：
- 所有生产 `crates/*/src/*.rs` 文件（如发现某个突变命中了真正不可达或语义等价代码，**禁止改生产源码**，须在 `handoff.md` 精确标注行号与等价论证）
- `scripts/self-repair/trial.mjs`、`scripts/self-repair/run-blind.mjs`、`scripts/self-repair/harvest-bugs.mjs`
- 任何既有测试文件（严禁弱化或删除断言）、`scripts/file_budget.json`、`scripts/module_manifest.json`、`docs/REPO_MAP.md`
- 线上 `:4771` 守护进程及其他并行线工作树

## 免费池 MCP 分工规则

若接入 `axon-rs_pool`：先查 `axon_status` 确认空闲 `free_pool` 槽位。可将 4 个新增 `mutation_kill_s2.rs` 切片分别派 `role="writer"`、`isolation="worktree"`、`maxCostTier="free_pool"`、`workspaceKey` 指向 S1 工作树（每任务严格独占 1 个测试文件）；审阅真实 diff 并通过测试后用 `axon_apply_worktree` 合入本树。禁止外发凭据与递归派工。

## 具体交付物

### 1. 升级 `scripts/self-repair/mutate-check.mjs` & `.test.mjs`
- 确保 `--verify-scope all` 干净运行整包单元 + 集成测试（`cargo test --locked --offline -p <crate>`，跳过需外部服务或 `#[ignore]` 项），与 `--verify-scope crate`（仅 `--lib`）明确区分。
- 新增 `--tickets <file>` / 定向复扫支持（允许直接喂入第一阶段 `mutation-report.json` 中的逃逸工单列表做精确复验，无需盲扫无关行）。
- 在报告 JSON 中同时输出 `libKillRate` / `allKillRate`（按实测范围填写，未跑的范围保持 `null`）与可选 `equivalentMutants` 标注字段；同步补齐 `mutate-check.test.mjs` 单测。

### 2. 逐一核查并击杀第一阶段 11 个具体逃逸突变
只读参考第一阶段报告：`D:\DSH program\axon-rs\.local\runs\Z-20261227-071729-19b5eb36\l1-mutation-live\mutation-report.json`。

| Crate | 逃逸位置 | 突变算子 | 目标测试文件 |
| --- | --- | --- | --- |
| `axon-core` | `crates/axon-core/src/state_apply.rs:295` | `saturating_sub_zero` | `crates/axon-core/tests/mutation_kill_s2.rs` |
| `axon-core` | `crates/axon-core/src/state_apply.rs:83` | `bool_guard_negate` | `crates/axon-core/tests/mutation_kill_s2.rs` |
| `axon-router` | `crates/axon-router/src/online.rs:515` | `boundary_flip` (`>` → `>=`) | `crates/axon-router/tests/mutation_kill_s2.rs` |
| `axon-router` | `crates/axon-router/src/online.rs:520` | `saturating_sub_zero` | `crates/axon-router/tests/mutation_kill_s2.rs` |
| `axon-router` | `crates/axon-router/src/online.rs:141` | `bool_guard_negate` | `crates/axon-router/tests/mutation_kill_s2.rs` |
| `axon-pool` | `crates/axon-pool/src/scheduler.rs:87` | `boundary_flip` (`>=` → `>`) | `crates/axon-pool/tests/mutation_kill_s2.rs` |
| `axon-pool` | `crates/axon-pool/src/scheduler.rs:98` | `saturating_sub_zero` | `crates/axon-pool/tests/mutation_kill_s2.rs` |
| `axon-pool` | `crates/axon-pool/src/scheduler.rs:335` | `bool_guard_negate` | `crates/axon-pool/tests/mutation_kill_s2.rs` |
| `axon-store` | `crates/axon-store/src/negative_results.rs:245` | `boundary_flip` | `crates/axon-store/tests/mutation_kill_s2.rs` |
| `axon-store` | `crates/axon-store/src/pool_ledger/queries.rs:397` | `saturating_sub_zero` | `crates/axon-store/tests/mutation_kill_s2.rs` |
| `axon-store` | `crates/axon-store/src/mission_leases.rs:123` | `bool_guard_negate` | `crates/axon-store/tests/mutation_kill_s2.rs` |

> 先核查每个突变在当前 `5a46223` 基线上的精确行号与语义（因第一阶段 `79b818f` 已修改过 `mission_leases.rs` 等文件，若行号微漂以实际 `mutate-check.mjs` 定位为准）。每条新增回归测试必须确定性、离线、无网络、无脆弱 sleep。

## 阶段验收命令（本线必跑）

```powershell
node --test scripts/self-repair/mutate-check.test.mjs
cargo test --locked --offline -p axon-core --test mutation_kill_s2
cargo test --locked --offline -p axon-router --test mutation_kill_s2
cargo test --locked --offline -p axon-pool --test mutation_kill_s2
cargo test --locked --offline -p axon-store --test mutation_kill_s2
node scripts/self-repair/mutate-check.mjs --repo . --manifest scripts/module_manifest.json --verify-scope all --max-mutants 12 --run --out-dir .local/runs/S1-<ID>/mutation-rescan --json
git diff --check
git status --short --untracked-files=all
```

## 交付与交接（`handoff.md`）

1. 确认 `--verify-scope all` 逃逸率 `< 20%`（≥ 10/12 击杀；如有真实等价突变需写清证明依据）。
2. 仅暂存本线 6 个文件，核对 `git diff --cached --name-only` 与 `--check` 后在 `boot-v2-s2/s1-mutation-kill` 分支提交（Conventional Commit）。**严禁**推送或合入 `main`。
3. 调用 `Invoke-AxonRecord log <ID> --actor "..." --status 已完成 ...`，收尾运行 `pending` 与 `verify`。
4. 在 `.local/runs/S1-<ID>/handoff.md` 记录：基线 `5a46223`、分支、提交 SHA、6 文件清单、逐个突变前后状态表（`lib` vs `all`）、最终击杀率/逃逸率、等价突变说明（如有）、可否合入。
