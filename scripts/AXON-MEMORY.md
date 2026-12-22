# Axon 项目记忆

在同一个 Axon Git 工作区打开 Antigravity、Codex、Claude Code 或 DSH，均使用项目根目录的同一套命令。Antigravity 规则以 `trigger: always_on` 启用，已打开的工具如未加载新规则，重新打开工作区。执行者是每次记录自报的标签，不是经认证的身份。没有可信身份时显示“未知”。

## 开发与补录

以下为 PowerShell 示例。把标题、执行者、文件、ID 和结果替换为本轮真实信息。

```powershell
python -I -X utf8 scripts/axon_memory.py list
python -I -X utf8 scripts/axon_memory.py start "修复路由回退" --area 路由 --actor Neon
python -I -X utf8 scripts/axon_memory.py log ID --actor Neon --status 待验证 --change "补充回退分支" --check "未执行测试" --next "运行路由测试" --file crates/axon-cli/src/route_cmd.rs
python -I -X utf8 scripts/axon_memory.py pending
python -I -X utf8 scripts/axon_memory.py verify
```

- 也可使用 `add "目标" --area 模块` 加上 log 的各个结果参数，一次性补录。`--ref` 只保存说明，不认领证据。`--file` 对应相对路径，`--commit` 对应可解析的 Git 提交号，`--run` 对应自举运行 ID。每项可重复。并发编辑同一路径时先核实归属。
- `scan` 手动巡检。项目命令 list、pending、start、log、add 也会检查，verify 只比对 HTML 和流水。直接对待补录 ID 执行 log 可以保留原卡片。关联其他 ID 后，原卡片显示“已关联”并给出目标 ID，原始发现记录仍保留。
- 明确的自举流程可使用 `--actor "Axon 自举" --run run_…` 登记真实回执。新出现的 `.local/runs/**/boot*.log` 若包含规范的 `AXON bootstrap` 结果行（单文件至多 256000 字节），按运行 ID 去重并以“待验证”入账。没有标准摘要的运行需手动登记。任何摘要都不会自动改分或判定交付。

## 存储和范围

- 项目录入程序为 `scripts/axon_memory.py`。本机默认看板位于用户桌面 `AXON/Axon-rs` 目录。迁移时把看板、启动器和完整的 `Axon-Iterations` 目录一同迁移，设置环境变量 `AXON_MEMORY_DIR` 指向看板所在目录。独立副本不会跨电脑同步。缺少原看板时命令会报错，避免写进另一份历史。
- `Axon-Rust.html` 和 `Axon-Iterations/events.jsonl` 共用写锁，保留历史前缀。中断后先核实备份，再运行 `python -I -X utf8 scripts/axon_memory.py sync` 恢复缺少的尾部，并 verify。两份历史冲突时停止，人工比对，禁止删除任一份。
- 桌面 `Axon-Iteration.py` 是项目脚本的已安装副本。未来升级录入器请先跑 `python -I -X utf8 scripts/test_axon_memory.py`，校验后将同一脚本更新到桌面副本。旧命令仍可登记。以项目入口或显式 `--repo` 发起检查。实时启动器使用已安装的副本，不执行工作区中的未审查代码。
- 跨进程检查点 `.local/axon-memory-state.json` 不入 Git。首次扫描只建立基线。之后检查当前工作树中新可达的提交、Git 报告的变更及非忽略的新文件。新提交依据提交号判断，切换分支时也可能出现待核实项。仅检查常见源码、配置和文档扩展名，排除链接、构建目录及常见敏感路径。文件变化只记相对路径及指纹，超过 4 MB 仅比较大小和时间。
- 实时看板打开时约每 15 秒检查一次。静态页面要刷新才显示已落盘的事件。没有系统服务或 Git 钩子。关闭工具期间的变更若在下次检查前撤销、被清理或未留下可达提交，可能无法发现。巡检提示并不证明测试通过，也不推断是谁开发。
