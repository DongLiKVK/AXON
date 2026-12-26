# Axon 自举 2.0 多维度并行任务书包（`boot-v2`）

本批次将 **多维度自举 2.0** 拆解为 **5 条零重叠并行开发线（L1–L5）** 与 **1 条总控串行验收线（Z）**。所有开发线在隔离 Git Worktree 中并行编码与离线单测，**真金白银账单核对、热切 `:4771`、以及 64 并发/混沌强停验收** 严格由 Z 在三个独占串行窗口内错峰执行。

## 基线快照（请勿改动主仓既有未提交文件）

| 仓库 | 根目录 | 固定基线 `HEAD` | 当前状态说明 |
| --- | --- | --- | --- |
| `axon-rs` | `D:\DSH program\axon-rs` | `56df4c667b119c5d39ae3ac06d8d41728a61c4b3` (`56df4c6`) | 17 维严守 `136/170`（健康 `91.5 / A`）；v0.2.1 四平台 Draft 就绪、v0.2.2 韧性基线 `bc5d7bd` 已热切 `:4771` |
| `axon-soma` | `D:\DSH program\axon-soma` | `7af651441055222316067c32ec738cfc1fe5008c` (`7af6514`) | 已同步 `origin/main`（0/0），供 L3 跨仓对接使用 |

> **主仓脏文件保护**：`axon-rs` 当前既有未提交改动（`scripts/dashboard/data/{architecture,health,soma_harness,tracks}.json`、`scripts/cost-audit/reconcile-track2-day2.{mjs,test.mjs}`）由其他任务持有，**各线一律禁止触碰、暂存、回滚或关联进自己的迭代记录**。

## 并行总览（L1–L5 可同时开工，Z 等全部交接后启动）

| 线 | 波次 | 文档 | 分支 | 隔离 Worktree 路径 | 独占可写文件 | 撬动维度（参考） | 允许 `:4771` 免费池 writer |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **L1** | Wave A | [L1-blind-mutation.md](L1-blind-mutation.md) | `boot-v2/l1-blind-mutation` | `D:/DSH program/axon-rs/.local/boot-v2/L1` | `scripts/self-repair/{harvest-bugs,mutate-check}.{mjs,test.mjs}` | 自主生成自身修复 `7→9` · 自动化验证 `9→10` | 允许（限本线 4 文件） |
| **L2** | Wave B | [L2-policy-evolution.md](L2-policy-evolution.md) | `boot-v2/l2-policy-evolution` | `D:/DSH program/axon-rs/.local/boot-v2/L2` | `scripts/evolution/{policy-evo,ablation-matrix}.{mjs,test.mjs}` | 自动版本进化 `8→9` · 模型智能路由 `8→9` · 上下文优化 `8→9` | 允许（限本线 4 文件） |
| **L3** | Wave B | [L3-soma-feedback.md](L3-soma-feedback.md) | `boot-v2/l3-soma-feedback` | `D:/DSH program/axon-soma/.local/boot-v2/L3` | `axon-soma`: `crates/soma-core/src/engine/{v022_bridge.rs,mod.rs}`, `crates/soma-core/tests/engine_v022_bridge_e2e.rs` | 产品易用性 `8→9` · 自动版本进化 `8→9` · 商业化底座 | 允许（独立仓 `axon-soma`） |
| **L4** | Wave C | [L4-formal-chaos.md](L4-formal-chaos.md) | `boot-v2/l4-formal-chaos` | `D:/DSH program/axon-rs/.local/boot-v2/L4` | `verification/StagingLeaseModel.lean`, `crates/axon-store/tests/lease_staging_model_check.rs`, `crates/axon-pool/tests/chaos_recovery_v2.rs` | 形式化验证 `8→9` · 故障恢复 `9→10` · Windows 沙箱 `8→9` | `.lean` **禁止**外派；两个测试文件允许 |
| **L5** | Wave C+A | [L5-release-coldstart.md](L5-release-coldstart.md) | `boot-v2/l5-release-coldstart` | `D:/DSH program/axon-rs/.local/boot-v2/L5` | `scripts/tests/test_cold_start_onboarding.py`, `scripts/cost-audit/ablation-vendor-plan.{mjs,test.mjs}` | 产品易用性 `8→9` · 商业化成熟度 `4→6+` · 成本证明 `7→9` 准备 | 允许（限本线 3 文件） |
| **Z** | 验收收口 | [Z-integration.md](Z-integration.md) | `boot-v2/z-integrate` | `D:/DSH program/axon-rs/.local/boot-v2/Z` | 按序合入 L1/L2/L4/L5 + `--sync-map` + 验收报告 | 全部 17 维实测复核（严禁自动涨分） | 仅在 Window 2/3 统筹使用 |

## 四条硬冲突规则（严格遵守）

1. **商业账单时间窗独占**：跑 Google Day 2 / 第 3 家（如 DeepSeek 官方）商业消融 A/B 期间，严禁其他会话向同一商业供应商账号发请求，避免账单 CSV 混杂触发 `audit.mjs` 不可比判定。
2. **64 并发压测与混沌强停独占**：满载 LAN 7 节点压测与真实 `axon emergency-stop` 强停验收必须独占本机与 LAN，禁止与盲修、进化循环或商业账单实验并行。
3. **串行合入与热切 `:4771`**：L1–L5 在各自 worktree 编码并跑完离线单测；合入 `main`、运行 `python -I -B -X utf8 scripts/check_code_health.py --tighten` 与 `--sync-map`、以及 release 重编热切 `:4771` 一律由 **Z 的 Window 2** 串行完成。
4. **裁判黑名单物理只读**：严禁任何开发线触碰以下受保护文件（新增能力一律外挂新文件）：
   - `crates/axon-pool/src/file_budget.rs`、`crates/axon-pool/src/test_guard.rs`
   - `crates/axon-core/src/kani_proofs.rs`、`crates/axon-store/tests/protocol_model_check.rs`
   - `scripts/check_code_health.py`、`scripts/file_budget.json`、`scripts/module_manifest.json`
   - `scripts/evolution/select.mjs`、`scripts/self-repair/trial.mjs`
   - `verification/BudgetModel.lean`、`verification/DeliveryModel.lean`（以及既有 `hidden` 测试目录）

## 两阶段执行排程

- **阶段 1（并行编码）**：双击打开 [index.html](index.html)，同时开 5 个新会话分别粘贴 `L1`–`L5` 的完整任务书；各线只改自己独占的新文件，跑通离线单测并落盘 `handoff.md`。
- **阶段 2（Z 的 3 个串行窗口）**：
  1. **Window 1（干净账单窗）**：Google Day 2 已结算 CSV 终审（若 Settled 列已转正）+ 执行 L5 生成的第 3 家同供应商消融 A/B + 未改动 `audit.mjs` 核账。
  2. **Window 2（合入 + `:4771` 热切 + 自举 2.0 实跑）**：按序合入 L1/L2/L4/L5 → 全仓回归 + `--tighten --sync-map` → release 热切 `:4771` → 实跑 20 题动态盲修、突变逃逸扫描、策略进化周期与 L3 `axon-soma` 跨仓联调。
  3. **Window 3（独占 64 并发与混沌验收）**：独占 LAN 7 节点跑 `axon-rs + axon-soma + axon-soma-site` 64 并发稳态压测 + 单节点掉线注入 + 强停恢复核验。

## 通用原会话续跑短指令（`index.html` 已为每线生成专属版）

```text
继续本会话在 boot-v2 的原任务。先核对本线编号、隔离 Worktree 路径、分支名、基线提交、迭代 ID、Git 状态、项目记忆与上次验证停顿点。保留现有未提交改动，不重建 Worktree，不重复 start，不切换主仓或热切线上 :4771。
回到本线 Worktree，重载任务书中的 Invoke-AxonRecord 与环境变量（含 PYTHONDONTWRITEBYTECODE=1）。按原独占文件边界完成剩余实现与离线验证，沿用原迭代 ID 留证并更新 handoff.md。遇归属冲突、基线漂移或黑名单碰撞立刻停止并上报。
```
