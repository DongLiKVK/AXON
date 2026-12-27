# Z2（验收收口）｜ Stage 2 总控合入 + 三大独占实证窗

你是 Axon 自举 2.0 第二阶段的总控合入与验收会话 **Z2**。**仅在 S1 / S2 / S3A / S3B 全部交接完成后启动！** 你负责审计四线边界、按三个严格串行且独占的窗口完成商业账单终审、合入与 `:4771` 热切、突变/盲修/策略实战验真以及 LAN 7 节点 64 并发压测。

> **铁律**：严禁自动涨分（17 维分数变更须附真实终审证据并由人工拍板）、严禁无授权推送 `main` 或改写 `axon-soma` 历史、严禁遗留未备份二进制或污染账单窗口。

## 首次启动（PowerShell 7）

先核对 S1、S2、S3A、S3B 四份 `handoff.md` 均已落盘且状态为「可合入」，再创建 Z2 集成工作树。

```powershell
$ErrorActionPreference = "Stop"
$root = 'D:\DSH program\axon-rs'
$base = '5a46223a37d7b13cafd6efcd2636837fcfbe01b6'
$tree = 'D:\DSH program\axon-rs\.local\boot-v2-s2\Z2'
$branch = 'boot-v2-s2/z2-integrate'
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
Invoke-AxonRecord start "boot-v2-s2 Z2 总控合入与三大独占实证窗验收" --area "integration-s2" --actor "未知"
```

## Preflight：四线边界与裁判黑名单审计

1. 读取 S1、S2、S3A、S3B（`axon-soma`）的 `handoff.md` 与各自 `git diff --stat`。
2. 断言 S1 / S2 / S3A 之间 **零文件重叠**，且全部提交未触碰任何裁判黑名单路径。
3. 核验 S3B 仅改动 `axon-soma` 白名单路径且 `check_code_health.py` `violations=0`。

## Window 1（独占干净商业账单窗 · 严禁并行商业调用）

1. **先取得用户明确授权后再消耗任何商业付费 API**（未授权则诚实标记 `Window 1 pending`，继续 Window 2/3）。
2. 若 Google Cloud `2026/12/26` Settled 列已转正：用导出 CSV 运行 `node scripts/cost-audit/reconcile-track2-day2.mjs ...` 终审 Day 2 Track 2（`7→8`）。
3. 若获授权执行第 3 家同供应商消融 A/B（如 DeepSeek 官方强 vs 快档）：
   - 按 `scripts/cost-audit/ablation-vendor-plan.mjs` 锁定冻结清单与零混杂窗口；
   - 导出供应商 CSV 后用 **未改动** 的 `scripts/cost-audit/audit.mjs` 核账（`comparable=true`、`savingsClaimAllowed`）；
   - 将**同一批真账单**同时喂给 `scripts/evolution/ablation-matrix.mjs`（`dataKind=real`）与 `scripts/evolution/policy-evo.mjs`（真实货币帕累托前沿）；
   - 校验 `:4771` `/api/usage/summary` 本地估算与供应商已结算 CSV 偏差（目标 `< 1%`）。

## Window 2（按序合入 + 健康同步 + `:4771` 热切 + 实战验真）

1. 在 `boot-v2-s2/z2-integrate` 中按序合入 `S1 → S2 → S3A`（保留清晰线性提交）。
2. 全量回归与健康同步：
   ```powershell
   python -I -B -X utf8 scripts/check_code_health.py --tighten
   python -I -B -X utf8 scripts/check_code_health.py --sync-map
   python -I -B -X utf8 -m unittest discover -s scripts/tests -p "test_*.py" -v
   node --test scripts/self-repair/*.test.mjs scripts/evolution/*.test.mjs scripts/cost-audit/*.test.mjs
   cargo test --locked --offline -p axon-core --test mutation_kill_s2
   cargo test --locked --offline -p axon-router --test mutation_kill_s2
   cargo test --locked --offline -p axon-pool --test mutation_kill_s2 --test policy_profile_api_s2
   cargo test --locked --offline -p axon-store --test mutation_kill_s2
   ```
3. 确认 `:4771` 空闲（`activeJobs=0, activeMissions=0`），备份旧 `axon.exe` 与 SHA256，编译 Release 并热切 `:4771`（核验 `/health`、`/api/status`、`/api/policy-profile`）。
4. 对热切后的 `:4771` 实跑三大实战验真：
   - **S1 复扫**：`node scripts/self-repair/mutate-check.mjs --repo . --manifest scripts/module_manifest.json --verify-scope all --max-mutants 12 --run --out-dir .local/runs/Z2-<ID>/s1-rescan --json`（验证逃逸率 `< 20%`）。
   - **S2 破冰实跑**：用 `harvest-bugs.mjs` + `blind-harvest-runner.mjs` 在 **20 题真历史盲修集** 上实跑 `:4771` `free_pool`（零泄露、零商业付费），诚实记录 `passRate` / `singleFilePassRate` / `multiFilePassRate` / 分桶（目标 `≥ 60%`）。
   - **S3A + S3B 实机联调**：实测 `GET /api/policy-profile` → `PUT` 测试参数 → `POST /api/policy-profile/rollback` 恢复原 SHA-256；并在 `axon-soma` 对 `:4771` 跑通 `/usage`、`/profile` 冒烟（**不做破坏性真实强停除非在隔离测试进程上**）。

## Window 3（独占物理 LAN 7 节点 64 并发压测 · 严禁并行重负载）

1. 先检查 `http://<LAN_CLUSTER_HOST>:11430` 集群在线状态（可尝试唤醒并等待 45s）。
2. 若节点在线：独占运行 `node scripts/swarm-scale/lan-gpu-bench.mjs --caps 24,32,64`（记录吞吐、P50/P95、失败率、主机 CPU/内存/句柄峰值）；若仍离线，诚实记为 `cluster_offline_after_wake`，绝不伪造硬件数据。

## 最终交接与汇报（`Z2-handoff.md`）

在 `.local/runs/Z2-<ID>/Z2-handoff.md` 产出总验收报告：
- S1 / S2 / S3A / S3B 各自合入提交 SHA 与边界审计结果；
- Window 1（真账单核对 & 偏差 %）、Window 2（突变逃逸率 / 20 题真盲修通过率 / 策略热载回滚 / Soma 联调）、Window 3（LAN 7 节点 64 并发曲线）全部原始证据路径；
- **17 维能力逐项复议建议表**（从 `138/170` 基线出发，严禁自动改看板 JSON 或自动涨分）；
- 待人工拍板项：是否推送 `axon-rs` `main`、是否处理 `axon-soma` 历史 `d92ce3d` 夹具并推送、是否按证据刷新看板。

收尾运行 `Invoke-AxonRecord log <ID> ...`、`pending` 与 `verify`。
