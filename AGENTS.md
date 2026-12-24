# Axon 项目级统一记忆

对 Axon 的开发、配置、文档、验证、自举、失败、暂停、回滚使用同一个项目记录器。纯问答不登记。所有命令在仓库根目录执行，使用已有 Python 3.10+ 和 Git，不要求安装依赖。项目命令与本机 DSH 桌面记录器共用历史，同一轮只登记一次。

1. 先运行 `python -I -X utf8 scripts/axon_memory.py list`，核对最近进度与待补录。续做自己的任务沿用原 ID，并发任务分别登记。若项目检查正在进行，不要清除他人的修改。
2. 开发前运行 `python -I -X utf8 scripts/axon_memory.py start "目标" --area "模块" --actor "实际执行者"`，保存返回的 ID。只有可靠知道执行者时才填写 Neon、Codex、Claude Code、DSH、本人等标签，未知用“未知”。不要根据 Git 作者推断模型。
3. 每个阶段或交接前运行 `python -I -X utf8 scripts/axon_memory.py log ID --actor "实际执行者" --status 进行中 --change "实际修改" --check "实测结果或未测原因" --next "下一步"`。状态如实用 进行中、已完成、待验证、受阻、失败、已暂停、已回滚。已有证据可加 `--ref "证据说明"`。
4. 在上述 log 中逐个添加经核对的 `--file 仓库相对路径`、`--commit 提交号` 或 `--run 运行ID`，每个参数可重复。正在做的改动也可以关联。只确认本轮证据，其他人的条目留给对应任务。漏记用待补录 ID 直接 log 或用 add 补录并关联。
5. 收尾运行 `python -I -X utf8 scripts/axon_memory.py pending` 和 `python -I -X utf8 scripts/axon_memory.py verify`。只有核实的测试才能作为通过依据。禁止自动涨分、改写历史、写入凭据、个人信息或完整提示词。保留看板内嵌历史。

## 想法地图的续记

在 Axon 迭代中，如果用户明确提出新的项目想法、改变方向或决定暂缓，在该轮已有的 `log` 中用 `--ref "想法｜主题｜一句话"` 记录一次，按实际登记日进入看板。主题选 `成本与交付`、`派工与协作`、`产品与架构`、`实验证据`、`自举与边界`、`体验与记忆`。一句话只概括用户明确表达的项目内容，保留疑问和取舍，去掉私人信息。助手建议、转贴材料和测试结果不代作用户决定。若已有依据说明，把依据留在 `--check` 或另一个阶段的记录中。没有新想法时沿用原流程，不为凑数新建议题。

规则文件本身不运行命令。异常时保留两份历史，按 [项目记忆说明](scripts/AXON-MEMORY.md) 核对，明确报告未登记的部分。不要因记忆工具不可用而清空或重建历史。

## Codex 用 Axon 自举开发

当 Codex 是本仓库的主执行者且已接入 `axon` MCP 时，多文件排查、独立复核或可拆分的修改优先使用 Axon 免费池。由 Axon 派出的子任务不要递归派工。

1. 用 `axon_status` 检查可用槽位。派工时将 `workspaceKey` 指向本次 Git 工作树根目录，指定 `maxCostTier="free_pool"`，只提供必要的上下文，不发送凭据。
2. 分析用 `axon_dispatch` 的 `role="readonly"`。长任务设 `async=true`，用 `axon_job_status` 查询 `jobId`，有输出句柄时用 `axon_read_output` 读取正文。核实结果与仓库一致，空回执不算通过。
3. 修改前记录当前 HEAD 和本地改动。用 `role="writer"`、`isolation="worktree"` 和 `ownedFiles` 限定范围，每个任务独占所改文件。Codex 审阅实际 diff 并在工作树中运行针对性测试。
4. 需要合入时用 `axon_apply_worktree`，传入原 `workspaceKey`、返回的 `worktreePath`、`ownedFiles`、派工前的 `expectedRepoHead` 以及 `verifyCommand` 和 `postMergeVerifyCommand`。遇到冲突或基线变化先核对，保留用户改动。由 Codex 在目标仓库复测并按上文登记结果。

## AI 高准确率维护与进化铁律

1. **单一事实源导航**：开局优先一次读完自动生成的 `docs/REPO_MAP.md`，精确编辑前查询 `scripts/module_manifest.json` 获取 `fast_verify_cmd`、`budget_headroom` 与 `invariants`；严禁手写易过期的静态模块/架构清文档。
2. **错误棘轮与裁判只读**：每次真实 bug 修复必须新增至少 1 条最小回归测试且总测试数只增不减；禁止通过弱化断言、删改隐藏测试或触碰裁判黑名单文件（`file_budget.rs`、`test_guard.rs`、`kani_proofs.rs`、`protocol_model_check.rs`、`verification/*.lean`、`check_code_health.py`、`file_budget.json`、`module_manifest.json`、`select.mjs`、`trial.mjs`）换取通过。
3. **预算收紧与地图同步**：拆分模块或收缩超大文件后，必须运行 `python -I -B -X utf8 scripts/check_code_health.py --tighten` 与 `--sync-map`，并始终带 `-B` 运行 Python 脚本避免在隔离工作树产生 `__pycache__/*.pyc` 越界文件。
