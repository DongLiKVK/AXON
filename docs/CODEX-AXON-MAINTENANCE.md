# 给 Codex 的任务书 · 用 Axon 免费池重构 Axon Rust

请你担任主执行者，实际调用 Axon MCP 免费算力池完成下列改造。你负责划定文件范围、审阅真实 diff、在本地运行测试和安全合入。Axon 负责独立分析、隔离实现和交叉复核。交付可运行的修改与验收证据，持续推进能独立完成的阶段。

## 先核实现场

- 目标是 `axon-rs` Git 仓库。本机位置为 `D:/DSH program/axon-rs`，其他机器以当前检出的仓库为准。核对 `Cargo.toml` 和 `crates/axon-cli`、`crates/axon-swarm`。
- 阅读当前 `AGENTS.md`，从仓库根目录运行下列命令。检查活动任务和文件占用。若已有同一轮实现任务，沿用其 ID。新实现轮次用项目记录器 `start` 登记，执行者按实际填写。不要复用已完成的检查 ID。

```bash
python -I -X utf8 scripts/axon_memory.py list
git rev-parse --show-toplevel
git rev-parse HEAD
git status --short --branch
git diff --stat
git diff --cached --stat
cargo metadata --locked --no-deps --format-version 1
```

原检查基线为 `28996ebf4a9228779afcf6eab1dacbb3669f508b`，检查 ID 为 `20261223-011248-67780e12`。在本机可选读 `.local/maintenance-20261223-011248-67780e12/report.md`。拿到这份任务书即可独立开工。先按当前 HEAD 核对下述符号和测试，已修项目用实测确认后跳过。不得重置到旧提交。

检查时有 11 个包、92 个受 Git 跟踪的 Rust 文件。CLI 与 Swarm 的 Git 模块有 31 个同名顶层函数，其中 20 对归一化文本相同。两边各涉及 8 次非合并提交，其中 6 次同时改动。优先减少同一规则需要双写的地方。

## 如何调用 Axon

1. 调用 `axon_status` 查看免费槽位、写锁及冻结状态。`workspaceKey` 使用 `git rev-parse --show-toplevel` 返回的实际绝对路径。工具前缀以当前 MCP 注册名为准。
2. 先用 `axon_dispatch` 并行派发两项 `role="readonly"`。第一项找出 Git 两端的共享位置、依赖方向和最小失败样本。第二项梳理 CLI 恢复边界、结算约束及现有回归用例。每项返回代码位置、具体风险和验收办法。
3. 每次派工指定 `maxCostTier="free_pool"`。只提供完成任务所需的脱敏代码和约束，不传凭据、私有配置或完整会话。子任务禁止递归派工。长任务设 `async=true`，使用 `axon_job_status` 取结果，再用 `axon_read_output` 按句柄读完必要正文。
4. 文字任务必须有对应的实质性证据。上轮三份回执显示完成，实际正文均为 0 字符，改派免费 Gemini CLI 后取得有效内容。遇到空回执先查句柄，确认为空时保留原编号，限次换可用免费后端重派。可在 Axon 内用 `preferredBackend="cli"`、`preferredFamily="gemini"`。不得绕过 Axon 直调外部 CLI 或切到付费池。
5. 每个实现任务用 `role="writer"`、`isolation="worktree"`，用 `ownedFiles` 逐个列出本阶段独占的仓库相对路径，包括新增模块和测试文件。先核对当前 MCP 的测试编辑选项，明确允许新增回归用例，保留原有断言。对有依赖或重叠文件的阶段串行派工。
6. Codex 逐文件检查真实修改和未跟踪文件，在隔离树运行针对性验证。另派只读任务审查实际 diff。确认所有权、基线和验证结果后，用 `axon_apply_worktree` 合入，传原 `workspaceKey`、返回的 `worktreePath`、`ownedFiles`、派工前的 `expectedRepoHead`、实际可运行的 `verifyCommand` 和 `postMergeVerifyCommand`。合入后在目标树复测。
7. 新建隔离树前核对它是否包含上阶段依赖的改动。遇到基线变化、重叠修改或工具限制，保护已有成果，重核差异后继续能独立完成的部分。保留用户和其他会话的修改，不清空工作树，不覆盖冲突，不推送、不发布、不替换运行程序。若 Axon 不可用，明确记录未派成的环节，先做本地可验证工作。

## 依次实施

### 1. 统一 Git 变更解析，先复现后修复

定位 `crates/axon-cli/src/git_ops.rs` 和 `crates/axon-swarm/src/worktree.rs` 的 `list_commit_changes`。两侧都读取 `git diff-tree -r --name-status --no-renames -z`。在原版本，最后一个状态缺少路径时，CLI 返回错误，Swarm 静默返回已解析的前缀。该分歧来自合成输入，尚无真实改动丢失的证据。

先用同一组字节输入覆盖两个入口，记录修改前失败和修复后通过的结果。下表使用 Rust 字节串。

| 输入 | 两端期望 |
|---|---|
| `b""` | 成功，空列表 |
| `b"M\0one.txt\0A\0two.txt\0"` | 成功，按原顺序返回两个变更 |
| `b"M\0one.txt\0A\0"` | 整体报错，不返回第一条作为完整结果 |

将解析收敛到一份实现，避免引入依赖环。保留上层错误类型、路径与合法状态行为，再用临时 Git 仓库验证正常输出。对路径规范化、合并锁、收据读写分别核对兼容性，只共享已验证等价的部分。保留 CLI 的恢复诊断、Swarm 的收据链回滚和不同的工作树所有权模型。

### 2. 分离 CLI 恢复业务

从 `crates/axon-cli/src/main.rs` 提取状态重放、待合并上下文、恢复复验、回滚和清理到 CLI 内部模块。先做保持行为的迁移。对同一组临时仓库样本比较新旧参数、退出码、JSON 语义、用户未提交文件和恢复记录。动态时间及临时路径单独归一化。

### 3. 验收算力池空回执

先定位文字派工结果和输出句柄的实际实现归属。若本仓库拥有对应链路，为状态完成但正文为空、纯空白、预览空但句柄非空、正常多页输出和重试耗尽补测试。只对要求文字交付的任务判空，保存首次记录并限制重试次数。写任务先核验工作树副作用，禁止只因空文本重复写入。若归属外部插件，只提交脱敏复现、定位依据及上游修改建议，继续后续阶段。

### 4. 统一预算判定

检查 `crates/axon-cli/src/pipeline.rs` 的 `finalize_attempt_budget`、`settle_or_unknown`，以及 `crates/axon-swarm/src/orchestrator.rs` 的 `settle_or_mark_unknown`。先用用例约束已知成本、恰好到上限、超额、成本未知、重复提交和内核拒绝。将等价的纯判断提取到共同层。保留各入口的幂等键、合并时点、错误传播和持久化顺序。核对余额、预留、挂起、合并状态和 `SqliteStore::replay_verify`。上次只发现规则分散，尚未复现错账。

### 5. 按职责拆分编排函数

逐个处理 `run_task_pipeline_with_hook`、`run_swarm_wave`、`run_controlled_dag`。原跨度分别约为 1,425、950 和 1,162 行。每次只提取一个职责明确、可单测的步骤。检查执行失败、验证失败、取消、合并后回滚和中断恢复。保持事件顺序、预算守恒、用户文件保护和资源清理。避免以行数指标驱动机械切分。

### 6. 复核包依赖

对比改造前后的 Cargo 依赖图。`axon-context` 的评估逻辑和 `axon-swarm` 的验证逻辑实际使用 `axon-bench`。移动路径校验函数后，仍需检查真实运行时调用。只移除已证实冗余的依赖，说明其余保留原因。

## 验收与交付

按阶段选用下列目标并运行本轮新增测试。命令以当前检出的包名和测试目标为准。

```bash
cargo test --locked -p axon-cli --test workspace_guard_v012
cargo test --locked -p axon-swarm --test swarm_guard_v012 --test dag_delivery_v018
cargo test --locked -p axon-cli --test recover_v015 --test round4_remediation
cargo test --locked -p axon-core --test spec_conformance
cargo test --locked -p axon-cli --test pipeline_v014 --test route_pipeline_v016
```

最终在目标仓库执行以下检查，分别记录退出码。

```bash
git diff --check
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked -- --list
cargo test --workspace --locked --no-fail-fast
cargo test --locked -p axon-cli --test cargo_verifier bootstrap_ -- --ignored --test-threads=1
```

上次 Windows 基线为默认 131 项通过，另有 3 项隔离自举逐项通过。按当前顶层清单核数，排除子进程重复输出。为耗时测试留足时间，超时就分包、分目标补跑。上次已有沙箱改动导致工作树格式检查未通过，同一提交的独立归档通过。重新核对当前现场，不顺手格式化其他任务的文件。

每阶段按 `AGENTS.md` 使用 `scripts/axon_memory.py log`，只关联核实过的文件、运行和提交。收尾执行 `python -I -X utf8 scripts/axon_memory.py pending` 与 `python -I -X utf8 scripts/axon_memory.py verify`。

最后给我一份中文交付摘要，逐阶段写明已合入、仅在隔离树、已由当前版本满足、归属外部或受阻。列出 Axon 任务编号、实际改动、修复前后对照、复测结果、保留风险和未完成原因。将空回执、测试跳过、超时和失败分别列出。
