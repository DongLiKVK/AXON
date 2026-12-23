# F ｜ 产品易用性与试用反馈

你是 Axon 的反重力开发会话 F。请直接完成实现、反例、Axon 自举、复测和本地交接，不止写方案。本任务自包含，无需等待其他开发会话。

让首次接触 Axon 的人用一条命令完成环境检查、演示和回放，并能看懂失败。

看板参考为 易用性 5 → 6.5 · 8 项参照，商业化 3 · 无可比项。箭头表示 Axon 与同行人工中位数的对照，不是涨分承诺。

## 首次启动

用本会话自己的 PowerShell 窗口直接执行下列命令。先在 `D:/DSH program/axon-rs` 只读核对 AGENTS.md 和 `git worktree list`。已有人负责同一分支或范围时不接管。只在首次启动时建树。

```powershell
$ErrorActionPreference = "Stop"
$root = 'D:/DSH program/axon-rs'
$base = '28996ebf4a9228779afcf6eab1dacbb3669f508b'
$tree = 'D:/DSH program/axon-rs/.local/ag17-r1/F'
$branch = 'ag17-r1/f'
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

此后所有编辑、命令和工具都限定在 `D:/DSH program/axon-rs/.local/ag17-r1/F`。每次新开终端先 Set-Location 到该目录，恢复上面三个环境变量并核对 git rev-parse --show-toplevel。若编辑器仍指向主仓，使用本树绝对路径。所有登记都走上面的 Invoke-AxonRecord，它只把共享记录器的调用排队。换窗口或续跑时重新加载函数定义。锁超时或写入中断先核对 list 与 verify，确认是否已写入，禁止盲目重复 start 或 log。

进入本树后核对两份 list 的交接与本树 AGENTS.md。只在首次登记时运行 `Invoke-AxonRecord start "ag17-r1 F 产品易用性与试用反馈" --area "onboarding" --actor "未知"`。可靠知道身份才把“未知”换成实际执行者。保存返回的 ID。续跑只在确认是本会话原任务、路径、分支、基线祖先、未提交改动和 ID 全部匹配后接续，跳过建树和 start。冲突时保留现场，报告占用方。

在动手前记录本树 HEAD 和 git status。若接入 Axon MCP，先用 axon_status 查空闲槽，workspaceKey 指向本树绝对路径，maxCostTier 设为 free_pool。独立复核优先派 readonly，长任务取回 jobId 和输出正文，空答复不作证据。子任务不得递归派工。若委派写入，用 writer、worktree 隔离和精确 ownedFiles，主会话不得同时改相同文件。审阅真实 diff 后才用 axon_apply_worktree 合入本树，核对原 workspaceKey、返回的 worktreePath、ownedFiles、派工前 expectedRepoHead，提供 verifyCommand 和 postMergeVerifyCommand 并在本树复测。测试冻结后不可交给候选修改。

## 写入边界

- `scripts/first-run/start.mjs`
- `scripts/first-run/start.test.mjs`

只允许以上两条版本化路径。可以建其父目录。保持现有测试只读。在本树的 `target/` 构建，在 `.local/runs/F-本轮ID/` 下放日志、临时副本、数据库和报告，实际目录名替换为记录器 ID。另开试验用新的子目录，端口交给系统动态分配。记录器按项目规则写公共流水，禁止直接编写看板。

不得在主仓、其他工作树或共享安装目录中改文件。不得改清单、锁文件、公共 CLI、既有测试、Fleet、R5、沙箱策略或其他会话的产物。不跑全仓写入式格式化，不使用全局急停，不推送、不并入 main。跨界需求写成交接项，先完成范围内工作。

仅在本树用已有工具和缓存，单次只跑一个重负载实验。缺少 LPAC、构建环境或依赖时保留错误，继续独立部分，不降级执行隔离。外派走已配置的 Axon 免费池，不发送凭据、未获准源码、私密数据或账单。默认不付费。

## 要交付的能力

从这些只读入口核对现状。START-HERE.md、README.md 中 demo 与 replay 命令、crates/axon-cli/tests/e2e_cli.rs 的 JSON 返回值。

1. 实现本地 Node 入口，提供 --help、--check、--json 和显式 --demo。默认只检查，列出 Git、Node、Rust、已编译 axon 路径与下一条可复制命令。只探测可证实的状态，实际隔离能力须由运行结果确认。旧标签 `v0.2.0-rc.1`（`e279059`）与 R5（`28996eb`）的 CLI 版本字符串相同。分别显示工作树提交和实际程序路径，禁止用版本号或当前 HEAD 推断已有程序含 R5。
2. --demo 只调用当前工作树明确指定的构建产物，缺失时给出本树构建命令并退出，不回退到 PATH。用同版本号的外部程序验证这一点。执行演示时，新建私有数据库，读出真实 run ID 后执行 replay。参数数组传递，支持带空格和中文的路径。保留真实退出码和简短可操作诊断，不自动安装、改系统设置、联外网或降低隔离要求。
3. 测试覆盖缺程序、旧版 Node、路径含空格、运行失败、JSON 损坏、没有 run ID、回放失败、重复启动。子进程失败不能显示成功。纯判定逻辑与进程调用分离，依赖注入供离线测试。
4. 在空的本线运行目录走一遍真实 --check 和 --demo，记录到首个可验证回放的耗时、命令数和失败点。生成本地无身份信息的可选试用记录范本，含完成、求助、复用意愿与维护时间，默认关闭，不收集或发送数据。

## 让本次改动经过 Axon

让一个把回放失败误判为成功的 start.mjs 被纯逻辑用例拒绝，再验证正确候选。隔离测试里不启动嵌套 CLI。

1. 先把本线测试写成会捕获真实逻辑错误的断言。用干净副本的错误版本、错误候选、修复候选分别验证。三个版本内容互异，第一候选应当可以编译并因指定断言失败。冻结测试并记散列，禁止自举候选改测试。
2. 在本轮目录创建独立 Git 仓库 repo。仅按原相对路径放入初始错误版与冻结测试，提交副本初态。模块用相对导入，纯逻辑测试无需网络和子进程，不在导入时运行 CLI。参照 crates/axon-cli/tests/pipeline_v014.rs。
3. 将以下 JSON 写到副本外的 task.json。文件使用无 BOM 的 UTF-8 编码。在同一层用 JSON 序列化生成 script.json，顶层 schemaVersion 为 1、sourceKind 为 mock、attempts 依次为错误和修复两项。每项 edits 仅映射白名单第一条路径到完整源码字符串，另含 summary 和逻辑 actualCost 10。候选来自本次代码，不能只跑历史样例。

```json
{
  "schemaVersion": 1,
  "taskId": "ag17-onboarding",
  "title": "产品易用性与试用反馈",
  "prompt": "让首次接触 Axon 的人用一条命令完成环境检查、演示和回放，并能看懂失败。",
  "verifier": "node",
  "allowFiles": [
    "scripts/first-run/start.mjs"
  ],
  "testFiles": [
    "scripts/first-run/start.test.mjs"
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

交付一段新用户可照抄的最短命令、成功与失败各一份脱敏输出及真实 run ID。自行演练、模拟进程和外部用户观察分栏，未经外部试用不能认定留存或商业化改善。

```powershell
node --test scripts/first-run/start.test.mjs
git diff --check
git status --short --untracked-files=all
```

逐项核实新旧文件。通过后仅执行 `git add -- scripts/first-run/start.mjs scripts/first-run/start.test.mjs`，核对 `git diff --cached --name-only`、`git diff --cached --check` 及完整暂存差异，确认没有范围外文件再在本分支本地提交。若测试失败或越界，保留本树、标明未通过，不能冒充可集成。

每个阶段、失败或交接按 AGENTS.md 运行 `Invoke-AxonRecord log`，沿用 ID，带真实 --actor、--status、--change、--check、--next 及已核对的 --file、--commit、--run。收尾执行 `Invoke-AxonRecord pending` 和 `Invoke-AxonRecord verify`。只认领本任务。真实日志按看板复盘要求留证，无新证据不改分，禁止伪造自举摘要。

在本树 `.local/runs/` 的本轮目录内保存 `handoff.md`，并在会话中给出它的绝对路径。回报 F、迭代 ID、基线、分支、提交 SHA、文件清单、实测命令与通过/失败数、真实 run ID、首次完成耗时、操作步数、失败后能否自行恢复、证据路径、未验证项和可否集成。若仅完成部分目标，明确写“待验证”及缺失条件。
