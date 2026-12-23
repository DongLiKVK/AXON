# Axon 空回执脱敏复现与上游建议

## 归属与边界
- 归属外部插件 `@donglikvk/axon`（`1.0.1-beta.1`），根因待上游定位。
- 本仓在 `crates/` 中以 `git grep` 检索 `axon_dispatch`、`axon_job_status`、`axon_read_output`、`inlineMaxChars` 均零命中。
- 本仓 Rust provider 编辑校验不经过该回执链路，本次仅记录脱敏证据与上游验收建议。

## 脱敏复现证据
- 免费 `openai-compat` 文字只读任务 `job_8e3e2ea8-24c` 状态为 `completed`、`ok=true`，但 `preview` 为空、`totalChars=0`。
- 取该任务返回的 `output.handle`，调用 `axon_read_output`（`offset=0`）返回 `chunk=''`、`hasMore=false`。
- 免费 Gemini CLI 仅重派一次 `job_5b94e869-81e` 返回 `665` 字符，`limit=260` 分页 `260+260+145` 拼接一致。

## 复查方法

通过 Axon MCP 派发明确要求文字交付的只读任务，设置 `async=true` 和 `maxCostTier="free_pool"`。用 `axon_job_status` 取终态和输出句柄，再用 `axon_read_output` 从偏移 0 按 `nextOffset` 读取，直到 `hasMore=false`。同一通道未必每次复现。建议上游分别核查后端原始字符数、输出落盘和句柄分页，区分模型空输出与传输丢失。

## 仅针对要求文字交付的上游验收建议

| 情况 | 应有结果 |
|---|---|
| 正文为空或只含空白 | 记录交付失败原因，不能仅凭执行状态判成功 |
| 预览为空但句柄有正文 | 读取完整正文后再判定 |
| 正常分页 | 偏移量持续前进，拼接内容与原文和总长度一致 |
| 重试耗尽 | 返回结构化失败，保留首次任务编号、状态和每次读取结果 |

对可安全重复的只读任务，建议最多更换一次免费后端。对于写任务，先核验隔离树的实际差异、未跟踪文件及其他副作用，禁止仅因文本为空自动重写。
