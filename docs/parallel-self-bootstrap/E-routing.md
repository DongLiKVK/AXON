# E ｜ 模型智能路由

你是 Axon 的反重力开发会话 E。请直接完成实现、反例、Axon 自举、复测和本地交接，不止写方案。本任务自包含，无需等待其他开发会话。

在相同任务和逐任务预算下，验证什么时候该升级到更强的模型。

看板参考为 7 → 9 · 仅 RouteLLM 1 项参照。箭头表示 Axon 与同行人工中位数的对照，不是涨分承诺。

## 首次启动

用本会话自己的 PowerShell 窗口直接执行下列命令。先在 `D:/DSH program/axon-rs` 只读核对 AGENTS.md 和 `git worktree list`。已有人负责同一分支或范围时不接管。只在首次启动时建树。

```powershell
$ErrorActionPreference = "Stop"
$root = 'D:/DSH program/axon-rs'
$base = '28996ebf4a9228779afcf6eab1dacbb3669f508b'
$tree = 'D:/DSH program/axon-rs/.local/ag17-r1/E'
$branch = 'ag17-r1/e'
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

此后所有编辑、命令和工具都限定在 `D:/DSH program/axon-rs/.local/ag17-r1/E`。每次新开终端先 Set-Location 到该目录，恢复上面三个环境变量并核对 git rev-parse --show-toplevel。若编辑器仍指向主仓，使用本树绝对路径。所有登记都走上面的 Invoke-AxonRecord，它只把共享记录器的调用排队。换窗口或续跑时重新加载函数定义。锁超时或写入中断先核对 list 与 verify，确认是否已写入，禁止盲目重复 start 或 log。

进入本树后核对两份 list 的交接与本树 AGENTS.md。只在首次登记时运行 `Invoke-AxonRecord start "ag17-r1 E 模型智能路由" --area "routing" --actor "未知"`。可靠知道身份才把“未知”换成实际执行者。保存返回的 ID。续跑只在确认是本会话原任务、路径、分支、基线祖先、未提交改动和 ID 全部匹配后接续，跳过建树和 start。冲突时保留现场，报告占用方。

在动手前记录本树 HEAD 和 git status。若接入 Axon MCP，先用 axon_status 查空闲槽，workspaceKey 指向本树绝对路径，maxCostTier 设为 free_pool。独立复核优先派 readonly，长任务取回 jobId 和输出正文，空答复不作证据。子任务不得递归派工。若委派写入，用 writer、worktree 隔离和精确 ownedFiles，主会话不得同时改相同文件。审阅真实 diff 后才用 axon_apply_worktree 合入本树，核对原 workspaceKey、返回的 worktreePath、ownedFiles、派工前 expectedRepoHead，提供 verifyCommand 和 postMergeVerifyCommand 并在本树复测。测试冻结后不可交给候选修改。

## 写入边界

- `crates/axon-router/src/engine.rs`
- `crates/axon-router/tests/heldout_routing.rs`

只允许以上两条版本化路径。可以建其父目录。保持现有测试只读。在本树的 `target/` 构建，在 `.local/runs/E-本轮ID/` 下放日志、临时副本、数据库和报告，实际目录名替换为记录器 ID。另开试验用新的子目录，端口交给系统动态分配。记录器按项目规则写公共流水，禁止直接编写看板。

不得在主仓、其他工作树或共享安装目录中改文件。不得改清单、锁文件、公共 CLI、既有测试、Fleet、R5、沙箱策略或其他会话的产物。不跑全仓写入式格式化，不使用全局急停，不推送、不并入 main。跨界需求写成交接项，先完成范围内工作。

仅在本树用已有工具和缓存，单次只跑一个重负载实验。缺少 LPAC、构建环境或依赖时保留错误，继续独立部分，不降级执行隔离。外派走已配置的 Axon 免费池，不发送凭据、未获准源码、私密数据或账单。默认不付费。

## 要交付的能力

从这些只读入口核对现状。evaluate_strategy、compare_strategies、builtin_offline_trace、RouterPolicy 和 OfflineTraceDataset。现有策略与类型定义只读。

1. 先用现有 SingleModel 和 LowCostEscalate 建立两个基线。额外准备跨任务族的确定性离线轨迹，校准集和至少 12 个留出任务不重叠，包含强弱模型各有优势、超时、缺样本、未知费用和低预算。
2. 在 engine 模块实现可单独调用且不改变默认策略的选择器，用校准集选择首模型或升级门槛。冻结参数后再跑留出集。运行时只读当前可见元数据及已发生尝试，严禁利用后续结果或用留出任务 ID 查表。
3. 复用既有预占、最大重试、去重与缺失处理。单个任务的预算独立，禁止拿全批剩余额填补超支。报告每次决策理由、尝试数、交付、人工介入、未知与已知逻辑花费。
4. 做反事实检查。只改变尚未观测的第二次结果，第一次决策必须不变。换序、删除模型轨迹、用尽预算，均不能虚构成功或超额派发。若策略不优，保留负结果和原默认策略。

## 让本次改动经过 Axon

让一个读取未来结果或跳过预算的错误 engine.rs 在 heldout_routing.rs 中失败，再验证无信息泄漏的候选。

1. 先把本线测试写成会捕获真实逻辑错误的断言。用干净副本的错误版本、错误候选、修复候选分别验证。三个版本内容互异，第一候选应当可以编译并因指定断言失败。冻结测试并记散列，禁止自举候选改测试。
2. 在本轮目录创建独立 Git 仓库 repo。用固定基线中的 Cargo.toml、Cargo.lock、crates 和本线新增测试组装，按原相对路径放入初始错误版，提交副本初态。参照 crates/axon-cli/tests/cargo_verifier.rs 的 bootstrap_checkout。
3. 将以下 JSON 写到副本外的 task.json。文件使用无 BOM 的 UTF-8 编码。在同一层用 JSON 序列化生成 script.json，顶层 schemaVersion 为 1、sourceKind 为 mock、attempts 依次为错误和修复两项。每项 edits 仅映射白名单第一条路径到完整源码字符串，另含 summary 和逻辑 actualCost 10。候选来自本次代码，不能只跑历史样例。

```json
{
  "schemaVersion": 1,
  "taskId": "ag17-routing",
  "title": "模型智能路由",
  "prompt": "在相同任务和逐任务预算下，验证什么时候该升级到更强的模型。",
  "verifier": "cargo",
  "allowFiles": [
    "crates/axon-router/src/engine.rs"
  ],
  "testFiles": [
    "crates/axon-router/tests/heldout_routing.rs"
  ],
  "initialBudget": 100,
  "reservePerAttempt": 30,
  "maxAttempts": 2
}
```

在工作树根执行，先令 `$run` 为本轮新试验目录的绝对路径，里面已有 repo、task.json 和 script.json。逐条检查退出码，保留真实 stdout、stderr 与退出码。

```powershell
cargo build --locked --offline -p axon-cli --bin axon
if ($LASTEXITCODE -ne 0) { throw "build failed" }
$axon = Join-Path $env:CARGO_TARGET_DIR "debug/axon.exe"
& $axon run --repo "$run/repo" --task "$run/task.json" --provider-script "$run/script.json" --db "$run/run.db" --timeout-ms 240000 --json
```

从返回 JSON 读取真实 runId（demo 输出用 run_id）赋给 `$runId`，用 `& $axon replay --db "$run/run.db" --run-id $runId --json` 核实回放，要求 ok、statesMatch、dbTablesMatch 均为 true。检查首个候选确因预期断言被拒、第二个被接受、deliveryStatus 为 delivered、merge.status 为 applied、postMergeVerify 实际跑了测试、replay.ok 为 true。核对副本最终 diff 只含实现文件，内容与本树候选相同。失败则保存证据，修正原因后在新副本重试。该实验属于预设候选验证。

## 专项验收与交接

逐任务配对三种策略，给出合格数、重试、超支、未知、延迟和失败差异，明确每项分母。用完全相同的留出样本复跑两次，除耗时外结论一致。离线表现不作实付节省或真实多厂商接入证明。

```powershell
cargo test --locked --offline -p axon-router --test heldout_routing
cargo test --locked --offline -p axon-router
git diff --check
git status --short --untracked-files=all
```

逐项核实新旧文件。通过后仅执行 `git add -- crates/axon-router/src/engine.rs crates/axon-router/tests/heldout_routing.rs`，核对 `git diff --cached --name-only`、`git diff --cached --check` 及完整暂存差异，确认没有范围外文件再在本分支本地提交。若测试失败或越界，保留本树、标明未通过，不能冒充可集成。

每个阶段、失败或交接按 AGENTS.md 运行 `Invoke-AxonRecord log`，沿用 ID，带真实 --actor、--status、--change、--check、--next 及已核对的 --file、--commit、--run。收尾执行 `Invoke-AxonRecord pending` 和 `Invoke-AxonRecord verify`。只认领本任务。真实日志按看板复盘要求留证，无新证据不改分，禁止伪造自举摘要。

在本树 `.local/runs/` 的本轮目录内保存 `handoff.md`，并在会话中给出它的绝对路径。回报 E、迭代 ID、基线、分支、提交 SHA、文件清单、实测命令与通过/失败数、真实 run ID、同预算合格率、违规派发数、未知费用覆盖、证据路径、未验证项和可否集成。若仅完成部分目标，明确写“待验证”及缺失条件。
