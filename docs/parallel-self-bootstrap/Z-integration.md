# Z ｜ 串行集成与独立验收

你负责 Axon 这批任务的最后验收，仅在选中的开发会话交接后执行。不要求七条线全部开工。只操作自己的 Z 树，不向 main 写入、不推送、不替别人修功能、不修改看板分数。

本批起点 `28996eb` 已含 R5。旧标签 `v0.2.0-rc.1` 在 `e279059`，两者的 CLI 版本号相同。用提交、实际构建路径和本次回执辨别，不调用共享安装程序。原验收只证明预设候选下的进程中断恢复与回滚。

## 首次启动

用本会话自己的 PowerShell 窗口直接执行下列命令。先在 `D:/DSH program/axon-rs` 只读核对 AGENTS.md 和 `git worktree list`。已有人负责同一分支或范围时不接管。只在首次启动时建树。

```powershell
$ErrorActionPreference = "Stop"
$root = 'D:/DSH program/axon-rs'
$base = '28996ebf4a9228779afcf6eab1dacbb3669f508b'
$tree = 'D:/DSH program/axon-rs/.local/ag17-r1/Z'
$branch = 'ag17-r1/z'
Set-Location -LiteralPath $root
function Invoke-AxonRecord {
    $mutex = [System.Threading.Mutex]::new($false, 'Local\AxonAg17Memory')
    $held = $false
    try {
        try { $held = $mutex.WaitOne(180000) }
        catch [System.Threading.AbandonedMutexException] { $held = $true }
        if (-not $held) { throw "memory busy" }
        python -I -X utf8 scripts/axon_memory.py @args
        if ($LASTEXITCODE -ne 0) { throw "check memory history" }
    } finally {
        if ($held) { $mutex.ReleaseMutex() }
        $mutex.Dispose()
    }
}
Invoke-AxonRecord list
git cat-file -e "$base^{commit}"
if ($LASTEXITCODE -ne 0) { throw "missing base" }
if (Test-Path -LiteralPath $tree) { throw "occupied worktree" }
git worktree add -b $branch $tree $base
if ($LASTEXITCODE -ne 0) { throw "worktree creation failed" }
Set-Location -LiteralPath $tree
if ((git rev-parse HEAD) -ne $base -or (git branch --show-current) -ne $branch) { throw "wrong checkout" }
if ((git rev-parse --show-toplevel) -ne $tree) { throw "wrong root" }
$env:CARGO_TARGET_DIR = Join-Path $tree "target"
$env:CARGO_BUILD_JOBS = "1"
$env:RUST_TEST_THREADS = "1"
Invoke-AxonRecord list
```

此后只允许从已交接的来源树读取 Git 状态、交接清单和证据，不在来源树执行项目代码。所有写入、编译和验证都限定在 `D:/DSH program/axon-rs/.local/ag17-r1/Z`。每次新开终端先 Set-Location 到该目录，恢复上面三个环境变量并核对 git rev-parse --show-toplevel。若编辑器仍指向主仓，使用本树绝对路径。所有登记都走上面的 Invoke-AxonRecord，它只把共享记录器的调用排队。换窗口或续跑时重新加载函数定义。锁超时或写入中断先核对 list 与 verify，确认是否已写入，禁止盲目重复 start 或 log。

进入本树后核对两份 list 的交接与本树 AGENTS.md。只在首次登记时运行 `Invoke-AxonRecord start "ag17-r1 Z 串行集成与独立验收" --area "integration" --actor "未知"`。可靠知道身份才把“未知”换成实际执行者。保存返回的 ID。续跑只在确认是本会话原任务、路径、分支、基线祖先、未提交改动和 ID 全部匹配后接续，跳过建树和 start。冲突时保留现场，报告占用方。

在动手前记录本树 HEAD 和 git status。若接入 Axon MCP，先用 axon_status 查空闲槽，workspaceKey 指向本树绝对路径，maxCostTier 设为 free_pool。独立复核优先派 readonly，长任务取回 jobId 和输出正文，空答复不作证据。子任务不得递归派工。 只做只读复核，集成由本会话独立执行。

## 认领范围

只读取已交接树 `.local/runs/字母-迭代ID/handoff.md` 及其本轮证据。按任务字母、迭代 ID、分支和完整 SHA 匹配，不按修改时间猜。用 `git --no-optional-locks -C $source status --porcelain --untracked-files=all` 核对来源树，`$source` 为该字母的绝对路径。另核对分支和 HEAD。缺交接、在研、状态读取失败、未提交改动或提交号不符时暂不纳入。只报告差异，保留对方现场。

| 会话 | 只读来源分支 | 允许进入集成的路径 |
|---|---|---|
| A | `ag17-r1/a` | `scripts/evolution/select.mjs` 和 `scripts/evolution/select.test.mjs` |
| B | `ag17-r1/b` | `scripts/self-repair/trial.mjs` 和 `scripts/self-repair/trial.test.mjs` |
| C | `ag17-r1/c` | `scripts/cost-audit/audit.mjs` 和 `scripts/cost-audit/audit.test.mjs` |
| D | `ag17-r1/d` | `crates/axon-swarm/src/dag.rs` 和 `crates/axon-swarm/tests/dag_scale.rs` |
| E | `ag17-r1/e` | `crates/axon-router/src/engine.rs` 和 `crates/axon-router/tests/heldout_routing.rs` |
| F | `ag17-r1/f` | `scripts/first-run/start.mjs` 和 `scripts/first-run/start.test.mjs` |
| G | `ag17-r1/g` | `crates/axon-context/src/packer.rs` 和 `crates/axon-context/tests/packing_quality.rs` |

## 逐项验收

1. 记录开工时的 main SHA 和 Z 树基线。对空白 Z 树先测下方适用的基线命令，区分既有失败。检查 `git merge-base --is-ancestor $base main` 和 `git diff --name-only $base main`。若祖先检查失败，保留现场并报告分叉。若 main 已前进，继续固定批次的隔离验收，标注需在新主线重验。主仓里的 Fleet 未提交代码和其他人的在研树一律不纳入。
2. 按 A → B → C → D → E → F → G 逐个检查实际已交接的分支。读取 Git 分支头并核对交接号，冻结为 `$tip`。拒绝 `$tip` 与 `$base` 相同的空交付。用 `git merge-base --is-ancestor $base $tip`、`git log --reverse --oneline "$base..$tip"`、`git diff --name-status --no-renames $base $tip` 和 `git diff --check $base $tip`。审每个提交的完整 diff、文件模式和测试，拒绝越界、链接、检查被弱化、混入其他分支或测试为零。
3. 逐一对照自举首错、正确候选、合并后复验和回放。必须有真实 run ID，提交版实现与被验收候选一致。为每条线独立加做一个反例，置于 Z 私有临时副本，不改交付代码。看不到原始证据时，保留为待验证。
4. 只在干净 Z 上逐个执行 `git cherry-pick -x` 加已审的单个完整 SHA，按原顺序处理。每条线之前记录检查点和本轮接收的提交号。挑选前再次核对来源分支、状态和冻结的 SHA。若变动则暂缓。冲突用 `git cherry-pick --abort` 退出本次挑选。若该线只挑入一部分或复测失败，在干净 Z 上从新到旧用 `git revert --no-edit` 逐个撤销该线已纳入的本地提交，核对与检查点树一致。出现不明文件、无法撤销或复验不一致就保存现场并停止继续叠加。禁止 reset、clean、覆盖或删树。
5. 每次纳入后执行下表对应命令并复跑已有相关集。全部纳入后执行下方整体验收。重负载串行运行，日志、临时数据库、构建与回放均放 Z 本树。环境缺失、超时、未运行、零测和测试失败分别记录，不以退出码单独判断。

| 会话 | 专项复验 |
|---|---|
| A | `node --test scripts/evolution/select.test.mjs` |
| B | `node --test scripts/self-repair/trial.test.mjs` |
| C | `node --test scripts/cost-audit/audit.test.mjs` |
| D | `cargo test --locked --offline -p axon-swarm --test dag_scale`，再运行 `cargo test --locked --offline -p axon-swarm` |
| E | `cargo test --locked --offline -p axon-router --test heldout_routing`，再运行 `cargo test --locked --offline -p axon-router` |
| F | `node --test scripts/first-run/start.test.mjs` |
| G | `cargo test --locked --offline -p axon-context --test packing_quality`，再运行 `cargo test --locked --offline -p axon-context` |

### R5 回归与整体验收

在干净的 `28996eb` 和最后的 Z 提交上分别跑下面两条 Release 命令，保留两组 SHA、输出和每条退出码。默认 workspace 测试会跳过自举用例。基线尚无新文件时跳过 A–G 的新增专项。

```powershell
cargo test --release --offline --locked -p axon-cli --bin axon recovery_tests
cargo test --release --offline --locked -p axon-cli --test cargo_verifier bootstrap_ -- --ignored --nocapture --test-threads=1
```

- 解析测试应实际通过 `reverify_requires_the_complete_recorded_plan` 和 `reverify_keeps_the_explicit_backend_and_all_targets` 两项。
- 自举应实际通过 `bootstrap_budget_guard`、`bootstrap_security_floor` 和 `recovery::bootstrap_interrupted_security_upgrade` 三项。核对中断后拒绝不完整复验计划、保护用户修改、首次回滚 `rolled_back`、重复回滚 `already_rolled_back` 和一致回放。失败、缺用例、零测或环境不满足，均不得报本项通过。
- 隔离复现中断用例可运行 `cargo test --release --offline --locked -p axon-cli --test cargo_verifier recovery::bootstrap_interrupted_security_upgrade -- --ignored --exact --nocapture --test-threads=1`，确认跑到 1 项。只运行已有的临时仓库测试，不终止其他会话。

最后在 Z 上执行整体验收，每条核对退出码。收尾再查 `git rev-parse main`，如有漂移记录开工和收尾两个提交号。

```powershell
cargo fmt --all -- --check
cargo test --locked --offline --workspace
python -I -X utf8 scripts/test_axon_memory.py
git diff --check $base HEAD
git status --short --untracked-files=all
```

## 如何判定

- A 检查未见任务、既有版本和回退证据。B 的盲修不得复用 R5 预设候选成绩。C 核对费用来源、失败项和分母，无账单时结算 1 个预算单位仍属实付未知。D 区分 DAG 规模和实跑峰值。E、G 复查留出样本和所有次尝试。F 复核同版本号的外部程序不会被误用，区分自行演练和外部试用。
- 分开报告“实现可以集成”“本线受控自举已通过”“真实场景得到证明”。某一项缺实测不能用另一项替代。回执无证据就不作能力结论。
- 只有新证据可用于人工复评。按看板要求与真实日志同目录留存对应 run ID 的复盘，禁止改写历史或自动调分。

用 `Invoke-AxonRecord log` 逐阶段记录同一 ID，填写实际 --actor、--status、--change、--check、--next 及经核实的 --commit 和 --run。最后执行 `Invoke-AxonRecord pending` 与 `Invoke-AxonRecord verify`。

在 Z 的 `.local/runs/` 中落盘集成清单，回复当前基线、Z 分支与最终 SHA、每线原 SHA 与新 SHA、纳入或退回原因、通过数、失败数、未运行项、证据路径、主线漂移及风险。保留工作树和现场，交给用户决定何时落主线。
