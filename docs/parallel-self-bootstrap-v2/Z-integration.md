# Z（验收收口）｜ 总控合入与三窗口串行实测

你是 Axon 自举 2.0 的总控合入与验收会话 **Z**。**仅在 L1–L5 全部交接完成后启动！** 你负责审计五线产物边界、在三个**严格串行且独占**的窗口内完成真实账单终审、合入与 `:4771` 热切、自举 2.0 实跑以及 64 并发/混沌验收。

> **铁律**：严禁自动涨分（17 维分数变更须附真实终审证据并由人工拍板）、严禁无授权推送 `main` 或公开 Release、严禁覆盖主仓既有未提交文件。

## 首次启动（PowerShell 7）

先核对 L1–L5 五份 `handoff.md` 均已落盘且状态为「可合入」，再建立 Z 的独立集成工作树。

```powershell
$ErrorActionPreference = "Stop"
$root = 'D:\DSH program\axon-rs'
$base = '56df4c667b119c5d39ae3ac06d8d41728a61c4b3'
$tree = 'D:\DSH program\axon-rs\.local\boot-v2\Z'
$branch = 'boot-v2/z-integrate'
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
git show-ref --verify --quiet "refs/heads/$branch"
if ($LASTEXITCODE -eq 0) { throw "occupied branch" }
if (Test-Path -LiteralPath $tree) { throw "occupied worktree" }
git worktree add -b $branch $tree $base
if ($LASTEXITCODE -ne 0) { throw "worktree creation failed" }
Set-Location -LiteralPath $tree
$env:CARGO_TARGET_DIR = Join-Path $tree "target"
$env:CARGO_BUILD_JOBS = "2"
$env:RUST_TEST_THREADS = "2"
$env:PYTHONDONTWRITEBYTECODE = "1"
Invoke-AxonRecord start "boot-v2 Z 总控合入与三窗口串行验收" --area "integration" --actor "未知"
```

## Preflight：五线边界与裁判黑名单审计

在进入任何串行窗口前逐项核验：
1. 读取 L1、L2、L3（`axon-soma`）、L4、L5 的 `handoff.md` 与 `git diff --stat $base..<branch>`。
2. 断言 L1/L2/L4/L5 之间 **零文件重叠**，且全部提交未触碰以下黑名单：
   - `crates/axon-pool/src/file_budget.rs`、`crates/axon-pool/src/test_guard.rs`
   - `crates/axon-core/src/kani_proofs.rs`、`crates/axon-store/tests/protocol_model_check.rs`
   - `scripts/check_code_health.py`、`scripts/file_budget.json`、`scripts/module_manifest.json`
   - `scripts/evolution/select.mjs`、`scripts/self-repair/trial.mjs`
   - `verification/BudgetModel.lean`、`verification/DeliveryModel.lean`
3. 核验 L4 新增 `verification/StagingLeaseModel.lean` 不含 `sorry` / `axiom`（并在 Linux / `axon-lab` 跑通 `lean -DwarningAsError=true`）。
4. 核验 L3 仅改动 `axon-soma` 的 3 个独占文件且 `cargo clippy -D warnings` 与 `check_code_health.py` 全绿。
5. 检查主仓 `D:\DSH program\axon-rs` 既有未提交改动（dashboard JSON 与 `reconcile-track2-day2.*`）完好无损。

## Window 1（独占干净账单窗 · 严禁并行商业请求）

1. 确认本机及所有会话在实验窗口内**停止向目标商业供应商发任何其它请求**。
2. 若 Google Cloud `2026/12/26` Settled 列已转正：用用户导出的已结算 CSV 运行 `node scripts/cost-audit/reconcile-track2-day2.mjs ...` 终审 Day 2 Track 2（保留未结算/已结算口径对比）。
3. 使用 L5 产出的 `scripts/cost-audit/ablation-vendor-plan.mjs` 在独占窗口跑第 3 家同供应商内消融 A/B（如 DeepSeek 官方强 vs 快档），导出账单 CSV 后经 **未改动** 的 `scripts/cost-audit/audit.mjs` 复核 `comparable=true`、`savingsClaimAllowed` 与零混杂；同时校验 `/api/usage/summary` 本地估算 vs 供应商已结算 CSV 偏差（目标 `< 1%`）。

## Window 2（按序合入 + 健康同步 + 热切 `:4771` + 自举 2.0 实跑）

1. 在 `boot-v2/z-integrate` 中按序合入 `L1 → L2 → L4 → L5`（保留清晰线性提交，遇冲突立即停下定位）。
2. 全量回归与健康同步：
   ```powershell
   python -I -B -X utf8 scripts/check_code_health.py --tighten
   python -I -B -X utf8 scripts/check_code_health.py --sync-map
   python -I -B -X utf8 -m unittest discover -s scripts/tests -p "test_*.py" -v
   node --test scripts/self-repair/*.test.mjs scripts/evolution/*.test.mjs scripts/cost-audit/*.test.mjs
   cargo test --locked --offline -p axon-store --test lease_staging_model_check -- --nocapture
   cargo test --locked --offline -p axon-pool --test chaos_recovery_v2 -- --nocapture
   ```
3. 按需将 `axon-rs` 集成提交合入 `main` 并重编 Release 二进制热切 `:4771`（**热切前先确认 `:4771` 空闲无活跃作业，并备份旧二进制哈希**）。
4. 对热切后的 `:4771` 实跑：
   - L1：`harvest-bugs.mjs` 产出 ≥20 道真历史盲修题并实跑盲修通过率与逃逸突变扫描（严禁把隐藏测试喂给模型）。
   - L2：`policy-evo.mjs` 消费真实 `pool.db` 轨迹与冻结留出集跑一轮策略帕累托评估 + `ablation-matrix.mjs` 接入 Window 1 真实账单报告。
   - L3：在 `axon-soma` 对接热切后的 `:4771` 跑通 `/api/usage/*`、`/api/resource-profile` 实机冒烟与故障谱系 JSONL 回灌。
   - Linux / `axon-lab` 跑通 `lean -DwarningAsError=true verification/StagingLeaseModel.lean` 与既有 Lean4/Kani 回归。

## Window 3（独占 64 并发满载与混沌强停验收 · 严禁并行重负载）

1. 确认 LAN 7 节点与本机独占空闲，停止其他重负载任务与账单实验。
2. 在多仓混合负载（`axon-rs` + `axon-soma` + `axon-soma-site`）下跑 64 并发稳态压力曲线（记录吞吐、P50/P95、失败率、CPU/内存/句柄峰值）。
3. 注入单节点掉线与受管任务满载时的真实 `axon emergency-stop --json` 强停验收，断言：
   - 活动受管进程归零、无孤儿残留；
   - `user_cancelled` 任务重启后零复活；
   - SQLite 账本一致性与 `axon replay` 全通过。

## 最终交接与汇报（`Z-handoff.md`）

在 `.local/runs/Z-<ID>/Z-handoff.md` 产出总验收报告，包含：
- L1–L5 各自合入提交 SHA 与边界审计结果；
- Window 1（真实账单核对 & 偏差 %）、Window 2（20 题盲修 / 突变逃逸率 / 策略前沿 / L3 联调 / Lean 机检）、Window 3（64 并发曲线 & 强停零复活）全部实测原始证据路径；
- **17 维能力逐项建议表**（标明“仅建议，未经人工确认不修改看板 JSON、不自动涨分”）；
- 待人工决策项：是否推送 `main`、是否点击公开 v0.2.1 Draft Release、是否按实测数据刷新看板。

收尾运行 `Invoke-AxonRecord log <ID> ...`、`pending` 与 `verify`。
