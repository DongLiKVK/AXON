---
trigger: always_on
description: "Axon 项目迭代统一登记、验证和交接"
---

# Antigravity 工作区记忆

在 Axon 项目里执行实际开发或验证时，遵循仓库根目录 AGENTS.md。先在项目根目录运行 `python -I -X utf8 scripts/axon_memory.py list`，然后 start，保留 ID，阶段进度和结束时用 log 追加实际变化、验证和下一步，最后 pending、verify。已有本轮 ID 时续记，不重复创建。纯问答不创建事件。

Antigravity 明确使用 Neon 时在 start 和每次 log 中加 `--actor Neon`。模型不确定则填写 `--actor Antigravity`，执行者不明填 `--actor 未知`。只关联亲自确认的 --file、--commit、--run。禁止用其他人的修改补齐自己的记录。
