# Axon 自举 2.0 第二阶段并行任务书包（`boot-v2-s2`）

本批次针对第一阶段（`boot-v2`）实测暴露出的 **4 个真实工程瓶颈**，拆解为 **4 条零重叠并行开发线（S1 / S2 / S3A / S3B）** 与 **1 条总控串行验收线（Z2）**。编码与离线测试完全并行；**商业账单核对、合入热切 `:4771`、以及物理 LAN 7 节点 64 并发压测** 严格由 Z2 在三个独占串行窗口内错峰执行。

## 当前干净基线

| 仓库 | 根目录 | 固定基线 `HEAD` | 当前状态 |
| --- | --- | --- | --- |
| `axon-rs` | `D:\DSH program\axon-rs` | `5a46223a37d7b13cafd6efcd2636837fcfbe01b6` (`5a46223`) | 工作树干净；健康 **91.8 / A**（`violations=0, long_fn=17`）；17 维 **`138 / 170`**；`:4771` 常驻在线（PID `22180`, `healthyFreeWriterIdle=18`） |
| `axon-soma` | `D:\DSH program\axon-soma` | `fe535f88880292d4b3fb12299d7988be5d34bb04` (`fe535f8`) | 工作树干净（注意：未推送历史 `d92ce3d` 含 3 处合成夹具字面量待人工处置，**S3B 严禁改写历史**） |

## 第一阶段暴露的 4 个真靶点

1. **核心突变逃逸率过高**：4 核心 crate 12 突变在 `--lib` 下逃逸 **11 / 12（91.67%）** → 交 **S1**。
2. **20 题真历史盲修 0/20**：16KB 截断已修（`over16KB=0`），剩余 **14/20 `invalid_json`** + **1/20 `lan_gpu_offline`** → 交 **S2**。
3. **策略进化未热载、Soma 桥接未上 UI**：`policy-evo.mjs` 仅产出 JSON 未回写 `:4771`；`v022_bridge` 仅在 `soma-core` → 交 **S3A**（引擎）/ **S3B**（Soma UI）。
4. **两场独占实证窗待补**：Google Day 2 Live 未结算 / 第 3 家 DeepSeek 官方消融 A/B、物理 LAN 7 节点 64 并发 → 交 **Z2 Window 1 / Window 3**。

## 并行总览（S1 / S2 / S3A / S3B 可同时开工，Z2 等全部交接后启动）

| 线 | 文档 | 分支 | 隔离 Worktree 路径 | 独占可写文件 | 撬动维度（参考） | 允许 `:4771` 免费池 writer |
| --- | --- | --- | --- | --- | --- | --- |
| **S1** | [S1-mutation-kill.md](S1-mutation-kill.md) | `boot-v2-s2/s1-mutation-kill` | `D:/DSH program/axon-rs/.local/boot-v2-s2/S1` | `scripts/self-repair/mutate-check.{mjs,test.mjs}`, `crates/{axon-core,axon-router,axon-pool,axon-store}/tests/mutation_kill_s2.rs` | 自动化验证 `9→10` | 允许（限 4 个新测试切片） |
| **S2** | [S2-blind-repair-breakthrough.md](S2-blind-repair-breakthrough.md) | `boot-v2-s2/s2-blind-repair` | `D:/DSH program/axon-rs/.local/boot-v2-s2/S2` | `scripts/self-repair/{run-blind,blind-harvest-runner}.{mjs,test.mjs}` | 自主生成自身修复 `7→9` | 允许（限本线 4 文件） |
| **S3A** | [S3A-policy-hotload.md](S3A-policy-hotload.md) | `boot-v2-s2/s3a-policy-hotload` | `D:/DSH program/axon-rs/.local/boot-v2-s2/S3A` | `crates/axon-pool/src/{policy_profile.rs,daemon/policy_profile_api.rs,lib.rs,daemon.rs,daemon/http_api.rs}`, `crates/axon-pool/tests/policy_profile_api_s2.rs` | 模型智能路由 `8→9` · 上下文优化 `8→9` · 自动进化 `8→9` | 允许（不重叠切片） |
| **S3B** | [S3B-soma-ui-integration.md](S3B-soma-ui-integration.md) | `boot-v2-s2/s3b-soma-ui` | `D:/DSH program/axon-soma/.local/boot-v2-s2/S3B` | `axon-soma`: `apps/soma-desktop/{src/v022_commands.rs,src/lib.rs,ui/pool_v022_panel.js,ui/panels.js,ui/index.html}`, `apps/soma-tui/src/commands/pool_v022.rs` (+ 最小挂接与测试) | 产品易用性 `8→9` · 商业化底座 | 允许（独立仓 `axon-soma`） |
| **Z2** | [Z2-integration.md](Z2-integration.md) | `boot-v2-s2/z2-integrate` | `D:/DSH program/axon-rs/.local/boot-v2-s2/Z2` | 按序合入 S1/S2/S3A + `--tighten --sync-map` + 三窗口终验报告 | 真实成本 `7→9` · 大规模 Swarm `8→9` · 17 维复核 | 仅 Window 2/3 统筹使用 |

## 四条硬冲突规则

1. **商业账单时间窗独占**：Window 1 跑 Google Day 2 已结算终审或第 3 家 DeepSeek 官方消融 A/B 期间，严禁其他会话向同一商业供应商账号发请求。
2. **物理 LAN 7 节点 64 并发独占**：Window 3 跑 `lan-gpu-bench.mjs --caps 24,32,64` 期间独占本机与 LAN，严禁与盲修、突变扫描或账单实验并行。
3. **串行合入与热切 `:4771`**：S1/S2/S3A 在各自 worktree 编码并验证；合入 `main`、`--tighten --sync-map` 与 `:4771` Release 热切统一由 **Z2 Window 2** 串行执行。
4. **裁判黑名单物理只读**：严禁任何线触碰 `file_budget.rs`、`test_guard.rs`、`kani_proofs.rs`、`protocol_model_check.rs`、`verification/*.lean`、`check_code_health.py`、`file_budget.json`、`module_manifest.json`、`select.mjs`、`trial.mjs` 及隐藏测试目录。

## 两阶段执行排程

- **阶段 1（并行编码）**：双击打开 [index.html](index.html)，同时开 4 个新会话分别粘贴 `S1` / `S2` / `S3A` / `S3B` 的完整任务书；各线只改自己独占文件，跑通离线测试并交付 `handoff.md`。
- **阶段 2（Z2 的 3 个独占串行窗口）**：
  1. **Window 1（干净账单窗）**：Google Day 2 Settled CSV 终审 + 第 3 家 DeepSeek 官方同供应商消融 A/B → 同批真账单同时喂 `audit.mjs`、`ablation-matrix.mjs`、`policy-evo.mjs` + 核验 `/api/usage/summary` 偏差 `< 1%`。
  2. **Window 2（合入 + `:4771` 热切 + 实战验真）**：按序合入 `S1 → S2 → S3A` → 全仓回归 + `--tighten --sync-map` → Release 热切 `:4771` → 实跑 S1 突变复扫（`<20%` 逃逸）、S2 20 题真盲修（目标 `≥60%`）、S3A 策略热载/回滚与 S3B Soma UI 联调。
  3. **Window 3（独占 LAN 7 节点 64 并发压测）**：通电后实跑 `lan-gpu-bench.mjs --caps 24,32,64`（若仍离线则诚实记录）。

## 通用原会话续跑短指令（`index.html` 已生成专属版）

```text
继续本会话在 boot-v2-s2 的原任务。先核对本线编号、隔离 Worktree 路径、分支名、基线提交、迭代 ID、Git 状态、项目记忆与上次验证停顿点。保留现有改动，不重建 Worktree，不重复 start，不触碰裁判黑名单或重启线上 :4771。
回到本线 Worktree，重载 Invoke-AxonRecord 与环境变量（CARGO_TARGET_DIR、CARGO_BUILD_JOBS=1、RUST_TEST_THREADS=1、PYTHONDONTWRITEBYTECODE=1）。按原独占文件边界完成剩余实现与验收，沿用原迭代 ID 留证并更新 handoff.md。
```
