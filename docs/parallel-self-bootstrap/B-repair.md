# B ｜ 自主生成自身修复

你是 Axon 的反重力开发会话 B。请直接完成实现、反例、Axon 自举、复测和本地交接，不止写方案。本任务自包含，无需等待其他开发会话。

用 Axon 自己的一处故障做盲测，让模型只凭症状和允许的源码提交修复。

看板参考为 4 → 9 · 仅 DGM 1 项参照。箭头表示 Axon 与同行人工中位数的对照，不是涨分承诺。

## 首次启动

用本会话自己的 PowerShell 窗口直接执行下列命令。先在 `D:/DSH program/axon-rs` 只读核对 AGENTS.md 和 `git worktree list`。已有人负责同一分支或范围时不接管。只在首次启动时建树。

```powershell
$ErrorActionPreference = "Stop"
$root = 'D:/DSH program/axon-rs'
$base = '28996ebf4a9228779afcf6eab1dacbb3669f508b'
$tree = 'D:/DSH program/axon-rs/.local/ag17-r1/B'
$branch = 'ag17-r1/b'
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

此后所有编辑、命令和工具都限定在 `D:/DSH program/axon-rs/.local/ag17-r1/B`。每次新开终端先 Set-Location 到该目录，恢复上面三个环境变量并核对 git rev-parse --show-toplevel。若编辑器仍指向主仓，使用本树绝对路径。所有登记都走上面的 Invoke-AxonRecord，它只把共享记录器的调用排队。换窗口或续跑时重新加载函数定义。锁超时或写入中断先核对 list 与 verify，确认是否已写入，禁止盲目重复 start 或 log。

进入本树后核对两份 list 的交接与本树 AGENTS.md。只在首次登记时运行 `Invoke-AxonRecord start "ag17-r1 B 自主生成自身修复" --area "repair" --actor "未知"`。可靠知道身份才把“未知”换成实际执行者。保存返回的 ID。续跑只在确认是本会话原任务、路径、分支、基线祖先、未提交改动和 ID 全部匹配后接续，跳过建树和 start。冲突时保留现场，报告占用方。

在动手前记录本树 HEAD 和 git status。若接入 Axon MCP，先用 axon_status 查空闲槽，workspaceKey 指向本树绝对路径，maxCostTier 设为 free_pool。独立复核优先派 readonly，长任务取回 jobId 和输出正文，空答复不作证据。子任务不得递归派工。若委派写入，用 writer、worktree 隔离和精确 ownedFiles，主会话不得同时改相同文件。审阅真实 diff 后才用 axon_apply_worktree 合入本树，核对原 workspaceKey、返回的 worktreePath、ownedFiles、派工前 expectedRepoHead，提供 verifyCommand 和 postMergeVerifyCommand 并在本树复测。测试冻结后不可交给候选修改。

## 写入边界

- `scripts/self-repair/trial.mjs`
- `scripts/self-repair/trial.test.mjs`

只允许以上两条版本化路径。可以建其父目录。保持现有测试只读。在本树的 `target/` 构建，在 `.local/runs/B-本轮ID/` 下放日志、临时副本、数据库和报告，实际目录名替换为记录器 ID。另开试验用新的子目录，端口交给系统动态分配。记录器按项目规则写公共流水，禁止直接编写看板。

不得在主仓、其他工作树或共享安装目录中改文件。不得改清单、锁文件、公共 CLI、既有测试、Fleet、R5、沙箱策略或其他会话的产物。不跑全仓写入式格式化，不使用全局急停，不推送、不并入 main。跨界需求写成交接项，先完成范围内工作。

仅在本树用已有工具和缓存，单次只跑一个重负载实验。缺少 LPAC、构建环境或依赖时保留错误，继续独立部分，不降级执行隔离。外派走已配置的 Axon 免费池，不发送凭据、未获准源码、私密数据或账单。默认不付费。

## 要交付的能力

从这些只读入口核对现状。crates/axon-cli/tests/cargo_verifier.rs 中的 bootstrap_checkout、run_pair，verification/README.md 和 crates/axon-provider/src/resilience.rs。基线 `28996eb` 已通过预设候选中断恢复与重复回滚。保持 R5 只读，既有回执只证明恢复路径。盲修成功数只计本次独立模型从受限信息生成且通过隐藏验收的候选。

1. 实现可重复的 trial.mjs，分出准备、导出脱敏问题、接收受限候选、验证、出具结果五步。用临时 Git 副本，源自固定基线。在副本中给 axon-provider 的许可释放或取消行为注入一个确定性回归。先证明健康基线通过、损坏版失败。测试使用有限时、无网络的本地断言，避免计时竞态。
2. 评测者先冻结两个互不重复的边界测试，记录散列。模型只看到损坏后的必要源码、公开失败摘要、编辑白名单和尝试上限。隔离生成上下文，不给原实现、修复 diff、Git 历史、评测脚本、隐藏测试或解题步骤。初选和隐藏验收分开，隐藏用例由评测者在候选固定后运行。
3. 若有已配置、获准的 Axon 免费池，可用独立无工具生成上下文，每次只请求候选数据，最多 2 次，仅向其提供允许外发且脱敏的最小材料。主会话不代写盲测答案。拒绝超范围、空响应、测试变更和协议不符的候选。没有可用独立模型时仍完成可复现实验器和受控对照，真实盲测标为待验证。
4. 通过本线 Axon 的 cargo 验证器在副本校验候选，限定 allowFiles 为 crates/axon-provider/src/resilience.rs，testFiles 只取同包专门建立的无网络测试。保护测试应在验证前提交到副本。验证、合并后复测、独立隐藏验收、回放缺一不可。保留被拒候选和超限记录。

## 让本次改动经过 Axon

另用 trial.mjs 的候选范围校验做本线自举，错误实现接受越界编辑，正确实现拒绝。它与 Rust 盲测各自留证。

1. 先把本线测试写成会捕获真实逻辑错误的断言。用干净副本的错误版本、错误候选、修复候选分别验证。三个版本内容互异，第一候选应当可以编译并因指定断言失败。冻结测试并记散列，禁止自举候选改测试。
2. 在本轮目录创建独立 Git 仓库 repo。仅按原相对路径放入初始错误版与冻结测试，提交副本初态。模块用相对导入，纯逻辑测试无需网络和子进程，不在导入时运行 CLI。参照 crates/axon-cli/tests/pipeline_v014.rs。
3. 将以下 JSON 写到副本外的 task.json。文件使用无 BOM 的 UTF-8 编码。在同一层用 JSON 序列化生成 script.json，顶层 schemaVersion 为 1、sourceKind 为 mock、attempts 依次为错误和修复两项。每项 edits 仅映射白名单第一条路径到完整源码字符串，另含 summary 和逻辑 actualCost 10。候选来自本次代码，不能只跑历史样例。

```json
{
  "schemaVersion": 1,
  "taskId": "ag17-repair",
  "title": "自主生成自身修复",
  "prompt": "用 Axon 自己的一处故障做盲测，让模型只凭症状和允许的源码提交修复。",
  "verifier": "node",
  "allowFiles": [
    "scripts/self-repair/trial.mjs"
  ],
  "testFiles": [
    "scripts/self-repair/trial.test.mjs"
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

覆盖空答复、越界改测试、仅过公开集、两次失败终止、合格候选。最终表格分开列出预设答案、独立模型生成、传输渠道和人工干预。报告真实生成尝试数、首轮命中、隐藏通过和失败类别。回灌模型输出到脚本只证明分段试验，不能声称无人值守端到端。

```powershell
node --test scripts/self-repair/trial.test.mjs
git diff --check
git status --short --untracked-files=all
```

逐项核实新旧文件。通过后仅执行 `git add -- scripts/self-repair/trial.mjs scripts/self-repair/trial.test.mjs`，核对 `git diff --cached --name-only`、`git diff --cached --check` 及完整暂存差异，确认没有范围外文件再在本分支本地提交。若测试失败或越界，保留本树、标明未通过，不能冒充可集成。

每个阶段、失败或交接按 AGENTS.md 运行 `Invoke-AxonRecord log`，沿用 ID，带真实 --actor、--status、--change、--check、--next 及已核对的 --file、--commit、--run。收尾执行 `Invoke-AxonRecord pending` 和 `Invoke-AxonRecord verify`。只认领本任务。真实日志按看板复盘要求留证，无新证据不改分，禁止伪造自举摘要。

在本树 `.local/runs/` 的本轮目录内保存 `handoff.md`，并在会话中给出它的绝对路径。回报 B、迭代 ID、基线、分支、提交 SHA、文件清单、实测命令与通过/失败数、真实 run ID、独立模型盲修成功数、尝试数、隐藏测试通过数、证据路径、未验证项和可否集成。若仅完成部分目标，明确写“待验证”及缺失条件。
