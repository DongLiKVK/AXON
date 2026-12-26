# L4（Wave C）｜ `staging`/`merge_queue`/`mission_leases` 形式化外推 + 混沌故障回归台

你是 Axon 自举 2.0 的并行开发会话 **L4**。请直接完成形式化模型、有界 BFS 模型检查、隔离混沌故障测试套和本地交接，不止写方案。本任务自包含，可与 L1–L3、L5 并行开发。

- **撬动维度（参考，严禁自动涨分）**：`形式化验证 8→9`、`故障恢复 9→10`、`Windows 沙箱 8→9`
- **目标**：把当前集中在 `axon-core` 的形式化证明防线外推到最容易出并发事故的三块——`staging`、`merge_queue` 与 `mission_leases`——并建立零触碰线上 `:4771` 的隔离混沌故障回归测试套。

## 首次启动（PowerShell 7）

先只读核对 `D:\DSH program\axon-rs\AGENTS.md` 与 `git worktree list`。确认分支 `boot-v2/l4-formal-chaos` 与目录空闲后再建树。

```powershell
$ErrorActionPreference = "Stop"
$root = 'D:\DSH program\axon-rs'
$base = '56df4c667b119c5d39ae3ac06d8d41728a61c4b3'
$tree = 'D:\DSH program\axon-rs\.local\boot-v2\L4'
$branch = 'boot-v2/l4-formal-chaos'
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
Invoke-AxonRecord start "boot-v2 L4 staging/merge_queue/mission_leases 形式化外推与混沌故障回归台" --area "formal-chaos" --actor "未知"
```

> 可靠知道自身身份时把 `"未知"` 换成实际标签。保存返回的 `$iterId`。此后所有操作限定在 `$tree` 内；换终端时重新 `Set-Location` 并恢复环境变量与 `Invoke-AxonRecord`。

## 写入边界（独占，仅限以下 3 个新文件）

- `verification/StagingLeaseModel.lean`
- `crates/axon-store/tests/lease_staging_model_check.rs`
- `crates/axon-pool/tests/chaos_recovery_v2.rs`

> **关键安全警示**：`verification/*.lean` 匹配裁判只读黑名单规则，**严禁**将 `verification/StagingLeaseModel.lean` 派发给 `:4771` 自动 writer！必须由本会话主执行者直接编写并严格自审（且绝不改动既有 `BudgetModel.lean` 与 `DeliveryModel.lean`）。

**严禁触碰（只读 / 禁止）**：
- `verification/BudgetModel.lean`、`verification/DeliveryModel.lean`
- `crates/axon-core/src/kani_proofs.rs`、`crates/axon-store/tests/protocol_model_check.rs`
- 所有生产 `src/*.rs` 文件（如在模型检查或混沌测试中**真的发现生产代码缺陷**，不要擅自扩大范围修改 `src/`，而是保留最小复现测试或 `#[ignore = "repro: ..."]` 说明并精确写入 `handoff.md` 交 Z 安排修复波次！）
- 线上 `:4771` 守护进程及宿主全局进程（严禁执行真实 `axon emergency-stop` 杀宿主任务！）

## 免费池 MCP 分工规则

两个 Rust 测试文件（`lease_staging_model_check.rs`、`chaos_recovery_v2.rs`）允许在核查 `axon_status` 后派 `free_pool` 辅助（`workspaceKey` 指向 L4 工作树）；`verification/StagingLeaseModel.lean` **禁止**外派，由本会话直接完成。禁止外发凭据与递归派工。

## 具体交付物

### 1. `verification/StagingLeaseModel.lean`（Lean 4.37.1 仅核心库）
只读参考：`verification/DeliveryModel.lean`、`crates/axon-store/src/mission_leases.rs`、`crates/axon-pool/src/staging.rs`、`crates/axon-pool/src/merge_queue.rs`。
建立轻量、无外部依赖的 Lean 4 模型（禁止 `sorry` / `axiom` 走捷径），机器证明至少 3 类核心定理：
1. **字典序波次文件租约无死锁性**：任意两个 Mission 按字典序一次性原子获取不相交/有交集文件集合，不存在循环等待（wait-for graph 无环 / 必有一方获锁或全不持有）。
2. **`daemon_epoch` 租约围栏单调性**：守护进程重启递增 `epoch` 后，旧 `epoch` 的迟到续租或释放操作不能覆盖/破坏新 `epoch` 持有的活跃租约。
3. **Staging 引用在回滚/脏主仓下零污染**：`main` 工作区脏或合并校验失败时，主分支 `HEAD` 与已提交树保持不变，结果安全落入独立分支或保持原状。

### 2. `crates/axon-store/tests/lease_staging_model_check.rs`
只读参考：`crates/axon-store/tests/protocol_model_check.rs`、`crates/axon-store/src/mission_leases.rs`、`crates/axon-store/src/managed_jobs.rs`。
- 构建**有界 BFS 穷举状态空间检查器**（直接在真实 `axon-store` SQLite 租约/恢复 API 上验证或与严格状态转移镜像交叉校验）：
  - 场景覆盖：2 个并发 Mission、多文件字典序租约获取/冲突拒接、守护进程重启 `daemon_epoch` 递增、取消/过期租约回收与重复恢复幂等性。
  - 核心不变量：任意可达状态**零重叠活跃文件租约**、旧 `epoch` 释放被拒、恢复终止后**零幽灵租约**。
- 打印实测可达状态数（`states_explored`），保证在常规 CPU 上数秒内确定性完成。

### 3. `crates/axon-pool/tests/chaos_recovery_v2.rs`
全部使用隔离临时目录、`127.0.0.1:0` 动态端口 Mock Server 与本测专属 DB（**绝不碰线上 `:4771` 或全局进程**）：
1. **SQLite 写事务故障回滚**：模拟写锁竞争/只读/错误注入场景，断言账本事务保持原子、无半成品状态泄漏。
2. **损坏 Worktree 锁恢复**：在隔离临时 Git 仓中制造 stale `index.lock` / 悬空 worktree 元数据，验证清理/安全失败关闭且不破坏主仓 `HEAD`。
3. **上游 SSE 半包断流 fail-closed**：Mock HTTP 服务在 SSE 流中途截断 EOF（无 `data: [DONE]` / 损坏 JSON 块），验证调用端严格 fail-closed 报错而非静默返回半截“成功”。
4. **`managed_jobs` `user_cancelled` 重启防复活**：写入已取消受管任务记录后重建存储/模拟守护重启恢复，断言该任务**绝不**被自动重新调度复活。

## 阶段验收命令（本线必跑）

```powershell
cargo test --locked --offline -p axon-store --test lease_staging_model_check -- --nocapture
cargo test --locked --offline -p axon-pool --test chaos_recovery_v2 -- --nocapture
# 若本机装有 lean 4.37.1 则实跑；缺失则诚实标为「待 Z 在 axon-lab / Linux CI 实跑」
if (Get-Command lean -ErrorAction SilentlyContinue) {
    lean -DwarningAsError=true verification/StagingLeaseModel.lean
} else {
    Write-Host "lean not installed locally; defer machine-check to axon-lab / Linux CI"
}
git diff --check
git status --short --untracked-files=all
```

## 交付与交接（`handoff.md`）

1. 通过后仅 `git add -- verification/StagingLeaseModel.lean crates/axon-store/tests/lease_staging_model_check.rs crates/axon-pool/tests/chaos_recovery_v2.rs`，核对暂存清单与 `--check` 后在 `boot-v2/l4-formal-chaos` 分支提交。**严禁**推送或合入 `main`。
2. 调用 `Invoke-AxonRecord log <ID> --actor "..." --status 已完成 ...`，收尾运行 `pending` 与 `verify`。
3. 在 `.local/runs/L4-<ID>/handoff.md` 记录：基线、分支、提交 SHA、3 文件清单、实测可达状态数与测试通过数、Lean 是否已在本机实跑（或待 `axon-lab` 机检）、是否抓到任何生产源码 bug（如有，附精确复现步骤供 Z 排修复）、待 Z Window 3 真实强停与 64 并发混沌项、可否合入。
