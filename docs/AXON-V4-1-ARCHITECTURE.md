# Axon 三层架构升级规格书（v4.1 正式封板规格）

> **版本状态**：**v4.1 正式封板规格（MVP 实施蓝图）**（基于 v4 外部架构评审 P0/P1 修补清单、20/80 减法刀法及 4 项落地前工程微调正式定稿）
> **适用底座**：`axon-rs`（纯 Rust 本地多模型调度与执行守护进程，`SQLite WAL` 账本 + `Git Worktree` 隔离底座）
> **核心目标**：以最小状态机复杂度与零 Git 竞态代价，把宿主 AI 从“重模型全程读仓、拆 `ownedFiles`、盯进度、审 diff”中彻底解放出来。

## 零、v4 → v4.1 核心修订对照（砍掉了什么、修补了什么）

| 维度 | v4 草案原设计 | v4.1 封板定论 | 修订解决的致命问题 |
| :--- | :--- | :--- | :--- |
| **确认门禁边界** | 按“跨能力池”弹窗 + 独立 `pool_crossing_prompt` | 只在**首次动用 `payg` 真钱轨或 `apex` 稀缺池**时确认；删冗余配置 | 消除“池内静默烧 `payg` 真钱、跨池用免费推理模型却弹窗”的倒挂 |
| **精确选槽序** | 全局无差别先排 `free → pkg → payg` | 区分 `standard` 与 `reasoning+` 任务门槛：**同计费轨内优先消耗主力池** | 防止 `standard` 小活先烧掉稀缺的 `reasoning` 免费额度，同时绝不静默烧 `payg` |
| **运行模式与定级** | 4 档模式 × `L1~L4` 四级无真源定级 × 主力池做 Planner | 压为 **3 档模式** × **`standard / high_risk` 二元风险**；Planner 固定 `reasoning` 起跳 | 砍掉上千种路由组合打架，杜绝 `economy` 弱模型瞎拆 DAG 与漏标风险 |
| **Git 合入与撤回** | 直接合主仓 + `hard_pivot` 回退 `preMissionHead` | 引入 **`refs/axon/staging/<id>` 私有集成分支**；主仓通过 **`git merge --ff-only`** 原子落地；严禁 `reset` 主分支 | 彻底根除后台 `rebase` 撞坏 IDE 脏工作区、主仓 Index/HEAD 失步与跨会话误删他人提交 |
| **人工等待与租约** | `PoolGate` 挂起等侧边栏胶囊；运行中动态扩锁 | 任何人工确认立即转 **`CheckpointSaved` 并释放全部租约/槽位**；波次字典序一次性取锁 | 根除用户离开屏幕导致的并发会话连环假死、无 UI 宿主死锁与扩锁死锁 |
| **审查与测试护栏** | `ReviewAudit` 打回直进 `Esc`；物理锁死既有测试 | 打回先走 **1 次 `SameSlotFix`**，到顶限 2 轮落分支；测试改为**反弱化静态审计** | 堵死 `(apex, max)` 无限打回烧钱死循环，放行合法签名重构的测试适配 |
| **直通路径判定** | L1 宿主前台判定是否走单文件直通 | 下沉至守护进程 `Intake` 跑 **`<30ms` 纯 Rust `DirectFastPathGate`** + `seed_patch` 兜底 | 避免宿主重模型为判直通先翻遍仓库，直通猜错也不浪费已生成代码 |
| **生态探测与降权** | 5 次 `<40%` 业务通过率踢出池 + CLI 主动探针 + 参考单价 | **仅协议/空回执硬故障计入短冷却**；CLI 禁主动探针改用 **AIMD 软着陆**；砍假单价表 | 防止环境/难题连坐清空高端算力池，避免 CLI 自动化探针自招 24h 风控 |
| **缓存清理与UI** | 仅主仓 `target/` 清理；强制绑定侧边栏卡片 | **`~/.axon-rs/build-cache/` 纳入 `clean_artifacts.py`**；纯 MCP 100% 自闭环 + **可选薄 MCP App 侧边栏投影** | 防止磁盘膨胀搬家至缓存槽；兼顾零宿主依赖与 Antigravity/DSH 侧边栏顺手体验 |
| **过度设计裁剪** | L3/L4 2 路赛马、`soft_pivot` 热拆半截 DAG | **赛马与细粒度热剪枝延至 v5**；`steer` 改为停当波留已成波次重排 | 砍掉双倍编译/配额消耗与节点级并发热改状态机，用 20% 成本拿稳 80% 体验 |

## 一、产品边界与 4 条统一铁律

### 1.1 产品定位
**托管式本地并发开发守护进程**：宿主 AI 只做薄意图转发与人话呈现；拆解、选槽、隔离执行、编译测试、串行合入与后悔药归档全部收敛在 `axon-rs` 守护进程内部。

### 1.2 四条架构铁律（不可违背的不变量）
1. **成本门禁优先于能力分池，且保主力优先**：免费积分（`free_credits`）与包月套餐（`package_credits`）在满足能力门槛下按序消耗，绝不抢跑 `payg` 真钱轨；**唯有首次触碰按量真钱（`payg`）或稀缺顶尖池（`apex`）时**，才触发一次三选一门禁（`[本次允许]` / `[今日允许]` / `[暂停存断点]`）。
2. **Planner 不降级，风险二元化**：Planner Token 占比不足整场 Mission 的 5%，固定从 `reasoning` 池起跳，严禁用 `workhorse` 经济模型做多文件拆解。子任务取消模糊的 `L1~L4` 分级，统一由确定性路径规则与 Planner 联合标记为 `standard` 或 `high_risk`。
3. **主工作区零触碰与原子落地（Staging-First, Guarded Landing）**：多波次推进与 `Merge Queue` 的 `rebase + postMergeVerify` 全程在守护进程私有引用 `refs/axon/staging/<mission-id>` 与隔离 worktree 中完成。**在整场 Mission 最终验证全绿之前，绝不修改用户主工作区（Live Working Tree）与当前分支一字节**；最终落地主仓时必须以 `git merge --ff-only`（或 `read-tree -m -u`）原子推进 `HEAD + Index + Working Tree`。任何需等待人类响应的节点必须立即持久化为 `CheckpointSaved` 并释放全部文件租约与并发槽位。
4. **纯 MCP 协议自闭环，薄 GUI 可选投影**：所有确认、澄清、改向、撤回必须在 `axon_mission` + `axon_mission_watch` 两个标准 MCP 工具内 100% 闭环，不依赖任何宿主专有侧边栏协议；现有 `127.0.0.1:4771` 看板通过单向 SSE 订阅同一状态流，支持 MCP Apps 的宿主（如 Antigravity / DSH）可叠加一层**薄只读/投射 MCP App 侧边栏壳**（零额外状态机复杂度）。

## 二、v4.1 三层目标架构

```mermaid
flowchart TD
    User["用户自然语言需求 (4~5 会话并发)"] --> Host["第一层: 宿主薄转发层 (透传 sessionId + 焦点文件)"]
    Host -->|"只读问答 / 轻查询"| FastLane["快车道 Fast Lane (预留只读配额秒回)"]
    FastLane --> Host
    Host -->|"代码修改 / 复杂任务 / 改向"| Intake["守护进程 Mission Intake"]

    subgraph L2["第二层: 确定性直通门禁 + Reasoning Planner"]
        Intake --> Ambiguity{"高风险外部副作用 / 极度模糊?"}
        Ambiguity -->|"是 (写 Checkpoint 放锁)"| EarlyReturn["watch 立即返回 needs_action"]
        Ambiguity -->|"否"| FastGate{"DirectFastPathGate (<30ms 纯 Rust 扇出扫描)"}
        FastGate -->|"单叶子文件 / 低扇出"| DirectSpec["生成单节点直通波次 (附 PublicApiHashGuard)"]
        FastGate -->|"多文件 / 高扇出 / 入口黑名单"| Planner["Reasoning/Apex Planner (禁 Workhorse)"]
        Planner --> PlanJSON["MissionPlan JSON (standard | high_risk + 白名单 verify)"]
        PlanJSON --> DagVal["SwarmDag::validate() 拓扑与所有权校验"]
        DagVal -->|"校验失败 (限 2 次)"| Planner
    end

    EarlyReturn --> Host
    DirectSpec --> LeaseMgr
    DagVal -->|"通过"| LeaseMgr

    subgraph L3["第三层: Staging 隔离波次调度 + 串行 Merge Queue"]
        LeaseMgr["波次字典序文件租约 (绑定 daemon_epoch)"] --> Router["三档池 × effort 路由器 (绑池化 CARGO_TARGET_DIR)"]
        Router --> CostGate{"首次触碰 payg 真钱或 apex 池?"}
        CostGate -->|"未授权"| SaveCP["落盘 CheckpointSaved + 释放全部租约与槽位"]
        SaveCP --> EarlyReturn
        CostGate -->|"已授权 / 免费套餐轨"| Exec["隔离 Worktree 执行 (CLI / HTTP Writer)"]
        Exec --> Guard["L0 脱敏 + 测试反弱化静态审计 + 白名单 verifyCommand"]
        Guard --> Classify{"结果分类器"}

        Classify -->|"协议/网络短故障 (限 2 次)"| Retry["同槽短退避重试"]
        Retry --> Exec
        Classify -->|"429 / 24h 风控 / 连续 2 次硬故障"| Cool["全局 SQLite 冷却 (业务测试失败不计入)"]
        Cool --> Router
        Classify -->|"直通越界 / 缺文件权限"| Replan["释放当波租约 -> 带 seed_patch 转 Planner"]
        Replan --> Planner
        Classify -->|"编译/测试不过或早停熔断"| Esc["注入脱敏负反馈: 先提 effort 再升池"]
        Esc --> Router
        Classify -->|"本波验证全绿"| StageCommit["合入私有 refs/axon/staging/mission-id"]

        StageCommit -->|"尚有下一波 (抽 Rust 确定性 diff 摘要)"| LeaseMgr
        StageCommit -->|"全部波次完成"| RiskCheck{"包含 high_risk 或改了既有测试?"}
        RiskCheck -->|"是"| Audit["独立 review_audit (异家族优先)"]
        Audit -->|"打回 (第 1 次)"| SameFix["SameSlotFix: 原槽带意见返工 1 次"]
        SameFix --> Exec
        Audit -->|"打回 (已返工且未到顶)"| Esc
        Audit -->|"到顶仍打回 (>2 轮)"| BranchWarn["落分支 axon/mission-id (标审查分歧)"]
        Audit -->|"通过"| MergeQ
        RiskCheck -->|"否 (standard)"| MergeQ

        MergeQ["仓库级串行 Merge Queue (私有 merge-worktree rebase + fmt + postMergeVerify)"]
        MergeQ -->|"跨文件语义冲突 (限 1 次)"| IntFix["IntegrationFix 基于新 HEAD 轻量适配"]
        IntFix --> MergeQ
        MergeQ -->|"仍冲突或主工作区目标文件脏"| BranchFallback["安全落分支 axon/mission-id (绝不丢代码/不覆写手改)"]
        MergeQ -->|"全绿且主工作区目标文件干净"| FinalLand["主仓执行 git merge --ff-only 原子落地 (单颗 Mission Commit)"]
    end

    FinalLand --> Receipt["终态人话回执 (诚实验收等级 + git revert 锚点)"]
    BranchWarn --> Receipt
    BranchFallback --> Receipt
    Receipt --> Host
    Host --> User
```

## 三、核心工程机制与协议规格

### 3.1 两个核心高层 MCP 工具契约（向后兼容原 6 个原子工具）

所有核心交互收敛于以下两个标准 MCP 工具（所有调用必传 `sessionId`），不强依赖任何宿主专有侧边栏协议；支持 MCP Apps 的宿主可另挂一层**薄侧边栏投影壳**复用 `:4771` SSE 状态流：

1. **`axon_mission`（统一控制面）**
   * `action`：`"run" (默认) | "steer" | "pause" | "resume" | "rework" | "undo" | "cancel"`
   * 核心入参：
     * `workspaceKey`：Git 仓库根目录路径；
     * `prompt`：用户自然语言需求或改向补充说明；
     * `focusFiles`（可选）：宿主当前打开的焦点文件路径列表（供 `DirectFastPathGate` 锚定，无需宿主预读全文）；
     * `steerMode`（仅 `steer`）：`"amend"`（默认，停当波、留已完成波次 Staging 成果并重排）或 `"restart"`（归档当前 Staging，从最新 `HEAD` 重开）；
     * `approval`（仅 `resume`）：`"once" | "today" | "deny"`（响应费用/顶尖池或副作用门禁）；
     * `clarificationReply`（仅 `resume`）：用户对 1 句澄清问题的回答。

2. **`axon_mission_watch`（查态 + 阻塞等待 + 非终态门禁提前返回）**
   * 入参：`missionId`、`sessionId`、`timeoutMs`（`0` 为瞬时查态，默认 `30000` 长轮询等待状态跃迁）。
   * **三态返回契约（严禁死等终态）**：
     * `state: "running"`：超时窗口内仍在正常推进，返回当前波次进度百分比与去机房化的一句话阶段描述；
     * `state: "needs_action"`：**一旦后台触碰门禁，立即中断等待提前返回**（此时后台已进入 `CheckpointSaved` 并释放全部文件租约与槽位），携带 `actionType: "cost_gate" | "clarification" | "side_effect_confirm"`、`promptForUser` 及合法的 `options` 枚举，宿主 AI 直接向用户转达并用 `axon_mission(action="resume")` 续跑；
     * `state: "terminal"`：返回 `outcome: "merged" | "landed_on_branch" | "failed" | "cancelled"`、`summary`、`verificationLevel`、`changedFiles`、`landingRef`（主分支新 Commit SHA 或 `axon/mission-<id>` 分支名）、`undoCommand` 与精简 `taskTraces`。

### 3.2 单真源槽位模型、精确无倒挂选槽序与 3 档运行模式

每个接入渠道（官方 API、第三方中转站、本机包月 CLI）仅配置 **2 个正交真源字段**：
* **`pool_tier`**：`workhorse`（主力经济池） / `reasoning`（主力推理池） / `apex`（稀缺顶尖池）。支持思考档位的同一模型可按 `(slot, model, effort)` 映射入不同池（如 `low/medium` 入 `reasoning`，`high/max` 入 `apex`）。
* **`billing`**：`free_credits`（免费额度） / `package_credits`（包月/套餐积分，配额轨不触发 `unknown_cost` 冻结） / `payg`（按量真钱硬预算轨，受 `daily_budget_units` 与未知费用门禁严格约束）。

**精确无倒挂选槽序（同时保护稀缺 `reasoning` 免费额度与 `payg` 真钱）**：
* **`standard` 任务**（允许 `tier >= workhorse`）：
  `workhorse(free_credits → package_credits) → reasoning(free_credits → package_credits) → [首次门禁] workhorse/reasoning(payg) → [首次门禁] apex(任意)`
  （先用完主力池的免费/套餐额度，再借用推理池的免费/套餐额度，**既不先烧稀缺 `reasoning` 免费额度，也绝不静默启用 `payg` 真钱**。）
* **`Planner` 与 `high_risk` 任务**（固定要求 `tier >= reasoning`）：
  `reasoning(free_credits → package_credits) → [首次门禁] reasoning(payg) → [首次门禁] apex(任意)`
* **同组升档**：同池内优先低 `effort`，失败升档时先提同池 `effort`，再升 `pool_tier`。
* **门禁触发点**：仅当选出的最佳候选槽位满足 `billing == payg` 或 `pool_tier == apex`，且当前会话/当日尚未获得对应授权时，落盘 `CheckpointSaved(NeedsApproval)`。

**三档精简运行模式（删除独立 `pool_crossing_prompt`）**：

| 模式 (`run_mode`) | 费用与顶尖池门禁行为 | Planner 起点 | 独立 `review_audit` 触发条件 |
| :--- | :--- | :--- | :--- |
| **`economy`** | 硬锁死免费与套餐轨；**严禁动用 `payg` 与 `apex`**（无可用免费/套餐槽位时直接存断点暂停） | `reasoning`（免费/套餐） | 仅改了既有测试文件或 `high_risk` |
| **`auto`（默认）** | `free/package` 在 `workhorse <-> reasoning` 全静默；**每日首次触碰 `payg` 或 `apex` 询问 1 次** | `reasoning` | `high_risk` 任务或改了既有测试文件 |
| **`max`** | `daily_budget_units` 硬上限内全自动放行 `apex` 与 `payg` | `apex`（无则 `reasoning`） | 全部多文件 Mission 均执行异家族审查 |

**生态容错与被动健康度规则（防连坐雪崩、防主动探针招风控）**：
* **CLI 渠道零主动探针 + AIMD 并发软着陆**：本机包月 CLI 账号严禁后台周期性发自动化探针；仅在真实任务回执中旁路提取剩余额度或限流信号。若读取到 `remaining <= 15%`，或额度未知但出现单次 `429 / rate_limit / 响应延迟突增 >3x`，立即通过 AIMD 将该账号并发上限乘性压至 `1`。
* **业务失败与渠道故障严格解耦**：`verifyCommand` 编译/测试失败**绝不扣减槽位健康分**（仅对当前子任务触发 `Esc`）。唯有**协议与生成级硬故障**（HTTP 5xx、连接超时、HTTP 200 空回执、连续 2 次 Tool Schema JSON 损坏、重复死循环熔断）连续发生 2 次时，才将该槽位标记短冷却 `15m`；命中配额耗尽或 24h 风控特征码时，写入全局 SQLite 长冷却表（跨所有并发会话瞬时生效）。

### 3.3 `<30ms` 确定性单文件直通门禁（`DirectFastPathGate`）

守护进程 `Intake` 收到 `axon_mission(run)` 后，不调 LLM，直接用纯 Rust 执行 4 步确定性筛选：
1. **唯一已存文件锚定**：从 `focusFiles` 与 `prompt` 路径正则中提取出的仓内目标路径严格等于 **1 个已存在常规文件 `F`**，且 `prompt` 不含创建、删除、移动、重命名或跨模块改名语义。
2. **高辐射入口黑名单过滤**：`F` 不属于构建配置、模块总入口或全局契约文件（硬黑名单：`Cargo.toml`, `Cargo.lock`, `package.json`, `tsconfig*.json`, `lib.rs`, `mod.rs`, `main.rs`, `build.rs`, `index.*`, `schema.*`, `*types*`, `migrations/**`）。
3. **内存级导出符号扇出扫描**：扫描 `F` 提取公开符号定义（如 Rust `pub fn/struct/enum/trait/type/const` 或 TS/JS `export`），利用内存字节匹配统计工作区内引用这些符号的其他源码文件数 `fan_out`：
   * `fan_out == 0`：无脑直通；
   * `1 <= fan_out <= 3`：附加 **`PublicApiHashGuard`**（记录 `F` 所有公开签名归一化哈希）放行直通；
   * `fan_out > 3`：拒绝直通，直接进 `Planner`。
4. **`seed_patch` 零浪费退路**：直通 Worker 执行完毕后，若尝试修改 `F` 以外的文件，或修改了 `F` 的公开签名导致下游引用文件编译失败，守护进程**不记槽位错误、不升档惩罚**，而是提取 `F` 当前 diff 作为 `seed_patch` 注入 `Planner`，自动补拆下游引用文件的适配波次。

### 3.4 修正后的无死锁状态机（含同槽返工与到顶熔断出口）

硬上限内置常量：`MAX_TRANSIENT_RETRIES = 2`、`MAX_SAME_SLOT_AUDIT_FIX = 1`、`MAX_ESCALATION_STEPS = 3`、`MAX_REPLAN_ROUNDS = 2`。

```mermaid
stateDiagram-v2
    [*] --> Queued
    state "Queued (等待波次字典序文件租约)" as Queued
    state "Routing (按精确无倒挂规则选槽)" as Routing
    state "CheckpointSaved (落盘断点并释放全部租约与槽位)" as CheckpointSaved
    state "Executing (隔离 Worktree + 池化构建缓存槽)" as Executing
    state "Classify (L0 + 反弱化测试审计 + 白名单 verify)" as Classify
    state "ShortBackoff (同槽短退避 <=2 次)" as ShortBackoff
    state "SlotCooldown (SQLite 短冷却15m / 风控24h)" as SlotCooldown
    state "ReplanWithSeed (释放租约 + 带 seed_patch 扩边界 <=2 次)" as ReplanWithSeed
    state "Escalate (带脱敏负反馈: 先提 effort 再升池 <=3 步)" as Escalate
    state "ReviewAudit (异家族独立审查)" as ReviewAudit
    state "SameSlotFix (原槽带审查意见返工 1 次)" as SameSlotFix
    state "StageCommitted (写入 refs/axon/staging/mission-id)" as StageCommitted
    state "LandedOnBranch (落分支 axon/mission-id 保留完整成果)" as LandedOnBranch

    Queued --> Routing: "原子获取当波全部文件租约"
    Routing --> CheckpointSaved: "触碰 payg/apex 未授权 或 预算耗尽 或 无健康胜任槽位"
    Routing --> Executing: "槽位健康且已授权"

    Executing --> Classify: "执行返回或早停熔断"
    Classify --> ShortBackoff: "网络抖动 / 5xx / 短 429 (未超 2 次)"
    ShortBackoff --> Executing
    Classify --> SlotCooldown: "配额耗尽 / 24h风控 / 连续2次空回执协议错"
    SlotCooldown --> Routing: "切同档其他健康槽位或准备跨轨"

    Classify --> ReplanWithSeed: "直通越界 / Worker 报缺文件权限 (未超 2 次)"
    ReplanWithSeed --> Queued: "Planner 重排后续波次"
    ReplanWithSeed --> CheckpointSaved: "超 Replan 上限请用户拍板"

    Classify --> Escalate: "编译测试失败 / 测试反弱化拦截 / 早停熔断"
    Escalate --> Routing: "仍有更高 effort 或更高 pool_tier"
    Escalate --> LandedOnBranch: "已达最高允许档位仍失败 (保留已成波次与补丁)"

    Classify --> StageCommitted: "verify 全绿 且 standard 且未改既有测试"
    Classify --> ReviewAudit: "verify 全绿 且 (high_risk 或 改了既有测试)"

    ReviewAudit --> StageCommitted: "审查通过"
    ReviewAudit --> SameSlotFix: "首次打回 (附具体修改意见)"
    SameSlotFix --> Executing
    ReviewAudit --> Escalate: "同槽返工后仍打回 且 未达最高档"
    ReviewAudit --> LandedOnBranch: "最高档打回满 2 轮 (标 review_diverged 交人类)"

    CheckpointSaved --> Queued: "axon_mission(resume) 授权 / 补预算 / 冷却解除"
    StageCommitted --> [*]
    LandedOnBranch --> [*]
```

### 3.5 Git Staging 合入拓扑、文件租约与 `steer` / `undo` 协议

为统一 `axon-pool`（工作区覆盖）与 `axon-swarm`（分支提交）两套旧模型，v4.1 采用 **私有 Staging Ref + 私有 Merge Worktree + 主仓 `git merge --ff-only` 原子落地** 三段式拓扑：

```mermaid
sequenceDiagram
    participant UserIDE as "用户主工作区 (Live IDE)"
    participant Daemon as "Axon 调度器 & 租约表"
    participant Staging as "refs/axon/staging/m-1"
    participant MergeWT as "私有 Merge Worktree"

    Note over UserIDE,Staging: 启动 Mission m-1: 记录 base_head = HEAD, 初始化 Staging 指向 base_head
    Daemon->>Staging: Wave 1 各隔离 Worker 验证通过, 提交 Tree 至 Staging (不碰 UserIDE)
    Daemon->>Staging: Rust 抽取 Wave 1 确定性 diff 摘要注入 Wave 2, 验证通过推进 Staging
    Note over Daemon,Staging: 若中途 steer(amend): 秒停在途 Worker, 保留 Staging 已成波次直接 Re-plan!
    Note over Daemon,Staging: 若中途 steer(restart): Staging 移入 refs/axon/archive/m-1-ts, 从最新 HEAD 重建!

    Staging->>MergeWT: 全部波次完成, 进入仓库级串行 Merge Queue
    MergeWT->>MergeWT: 基于主分支最新 HEAD 执行 squash/rebase + fmt/lint + postMergeVerify
    alt postMergeVerify 因并发会话新提交产生语义冲突
        MergeWT->>MergeWT: 触发 1 次 IntegrationFix 子任务适配新 HEAD
    end
    alt 验证全绿 且 主仓目标分支可快进 且 changedFiles 无脏手改冲突
        MergeWT->>UserIDE: 在主仓执行 git merge --ff-only <prepared_commit> (原子同步 HEAD+Index+工作区)
    else 仍冲突 或 主分支受保护 或 主仓已前移/目标文件脏
        MergeWT->>UserIDE: 创建正式分支 axon/mission-m-1 (绝不覆写 UserIDE 未保存手改代码)
    end
```

**并发与存储关键细则**：
1. **波次级字典序租约与孤儿回收**：
   * 守护进程每次启动生成唯一 `daemon_epoch`（UUID）写入 SQLite。
   * 波次启动前，将该波所有子任务的 `ownedFiles` 规范化并按字节字典序排序，在单个 SQLite 事务内检查并获取租约 `(repo_root, norm_path, mission_id, wave_idx, daemon_epoch)`；若有任一路径被其他活跃 Mission 当前波次占用，则整波排队等待（**不持有一半锁去等另一半锁，从数学上根除死锁**）。
   * 守护进程崩溃重启或 Worker 异常退出时，Reaper 自动清理非当前 `daemon_epoch` 的陈旧租约与孤儿 worktree。
2. **主仓原子落地（严禁 Index 失步）**：
   * **禁止**在 `Merge Worktree` 中直接更新主仓当前签出的分支引用再拷文件（会导致主仓 Git Index 与 `HEAD` 失步、出现满屏反向 staged 改动）。
   * 最终落地时必须在主仓校验目标分支与 `changedFiles` 干净，然后执行 **`git merge --ff-only <prepared_commit>`**（或等价的 `git read-tree -m -u HEAD <prepared_commit>`）原子推进 `HEAD + Index + Working Tree`；若主仓 `HEAD` 刚被外部推进或存在脏冲突，立刻退回落分支 `axon/mission-<id>`。
3. **Windows 池化构建缓存槽 + 统一纳入定期清理**：
   * 维护固定 $K$ 个构建缓存槽 `~/.axon-rs/build-cache/<repo-hash>/slot-{0..K-1}`（$K = \text{max\_writer\_concurrency}$）。
   * Worker 领到第 $i$ 号执行令牌时，自动注入环境变量 `CARGO_TARGET_DIR = .../slot-{i}`（Node/TS 仓库自动为隔离 worktree 建立指向主仓 `node_modules` 的只读目录 Junction），编译提速 5~10 倍且避免多份 `target/` 重复堆积。
   * **必须将 `~/.axon-rs/build-cache/` 纳入 `scripts/clean_artifacts.py` 托管清理范围**（按相同的过期阈值与警戒线自动修剪旧 hash 依赖与增量缓存），防止磁盘膨胀只是从主仓 `target/` 搬家到用户目录。
4. **绝对安全的 `undo`（永久废除 `git reset --hard preMissionHead`）**：
   * 若 Mission 落在 `axon/mission-<id>` 分支：删除该分支（已自动备份于 `refs/axon/archive/`），主工作区无需任何改动；
   * 若 Mission 已合入主分支生成单颗提交 `C_mission`：无论此后其他并发会话或用户是否又提交了 `C_next1, C_next2`，`undo` 一律在私有 `Merge Worktree` 中对最新 `HEAD` 执行 `git revert --no-edit <C_mission>` 并跑验证。验证无冲突且主工作区涉及文件干净时直接通过 `git merge --ff-only` 落地 Revert Commit；若后续提交在同一行之上叠加了新逻辑导致 revert 冲突，则输出冲突文件与 `axon/undo-<id>` 分支供用户确认，**绝不抹杀任何并发会话或用户的后续提交**。

## 四、安全、反弱化测试护栏与极简配置

### 4.1 六道硬护栏
1. **服务端禁递归派工**：Planner、Worker、`ReviewAudit` 的 MCP/HTTP 上下文硬剥离 `axon_mission` 与 `axon_dispatch` 权限。
2. **双轨硬预算门禁**：`payg` 轨严格执行预留扣减、`daily_budget_units` 上限与 `costKnown == false` 阻断；`free_credits` 与 `package_credits` 走配额冷却轨，不被未知单价误锁。
3. **L0 全链路出站脱敏与隐私锁**：Prompt、波次 diff 摘要、报错负反馈在出站前统一过 `axon-security` L0 密钥脱敏；开启 `privacy_mode = "official_only_no_relay"` 时硬过滤一切第三方中转站槽位。
4. **`verifyCommand` 参数化白名单**：只允许预置无 Shell 注入的参数化执行模板（`cargo test` / `cargo check` / `npm test` / `pnpm test` / `pytest` / `go test`），禁止管道拼接与网络下载。
5. **测试反弱化静态审计（`TestAntiDilutionGuard`，替代物理死锁测试文件）**：
   * 允许 Worker 在接口重构时同步修改测试文件使其编译通过；
   * Guard 对比 worktree 基线与改后 AST/词法特征：**严禁测试函数总数净减少、严禁新增 `#[ignore]` / `.skip` / `.todo` 跳过标记、严禁断言语句（`assert*!` / `expect(`）净减少**；
   * 只要 diff 触碰了任何既有测试文件，该波次自动强制升级送入 `ReviewAudit` 核验测试语义是否被篡改。
6. **诚实验收分级标签**：终态回执如实标注 `verified_e2e`、`verified_unit`、`verified_existing_tests_only`（新代码编译通过且未破坏老测试，但未新增专属测试）或 `compile_only_needs_manual_check`。

### 4.2 零冲突 TOML 配置（全局仅 6 项核心设置）

```toml
[mission]
run_mode = "auto"                        # economy | auto | max (单一真源，已移除冗余 pool_crossing_prompt)
privacy_mode = "standard"                # standard | official_only_no_relay
daily_budget_units = 1000                # 仅约束 billing = "payg" 按量真钱轨的日硬上限
max_writer_concurrency = 3               # 同时决定隔离 worktree 并发度与池化构建缓存槽数量

[roles]
planner_preferred = []                   # 空 = Auto (固定从 reasoning/apex 健康槽位选，永不用 workhorse)
reviewer_preferred = []                  # 空 = Auto (优先选择与 Writer 异家族的 reasoning/apex 槽位)

[[cli_accounts]]
account = "cli_gemini_main"
family = "gemini"
model = "auto"
pool_tier = "reasoning"                  # workhorse | reasoning | apex
billing = "free_credits"                 # free_credits | package_credits | payg

[[endpoints]]
name = "official_openai_flagship"
base_url = "https://api.openai.com/v1"
api_key_env = "OPENAI_API_KEY"
family = "openai"
model = "gpt-6.3-ultra"
effort_tiers = { low = "reasoning", high = "apex" }
billing = "payg"
```

## 五、贴合 `axon-rs` 现有底座的 3 阶段 MVP 落地路线图

| 阶段 | 改造目标 Crate | 交付闭环内容 | 验收硬指标 |
| :--- | :--- | :--- | :--- |
| **Phase 1：双字段算力池与精确无倒挂路由** | `axon-pool` / `axon-store` / `axon-core` | ① `pool_tier × billing × effort` 槽位模型与 TOML 迁移；② 区分 `standard` / `reasoning+` 门槛的精确无倒挂选槽器；③ 全局 SQLite 24h 风控冷却表 + 仅协议硬故障 15m 短冷却；④ CLI 被动观测 + AIMD 压并发软着陆 + 快慢双车道。 | `standard` 任务优先消耗 `workhorse` 免费/套餐额度且绝不先烧 `payg`；模拟单槽 24h 风控后其余 4 个并发会话 <50ms 瞬时绕行；重开发满载时只读快车道 P95 响应不退化。 |
| **Phase 2：Staging 隔离合入、租约、清理与断点门禁** | `axon-swarm` / `axon-pool` / `axon-cli` / `scripts/clean_artifacts.py` | ① `refs/axon/staging/<id>` 波次集成分支与私有 `Merge Worktree` 串行队列（主仓 `git merge --ff-only` 原子落地，零 Index 失步）；② 波次字典序文件租约 + `daemon_epoch` 崩溃回收；③ Windows 池化 `build-cache/slot-{0..K}` 并纳入 `clean_artifacts.py` 托管清理；④ `CheckpointSaved` 放锁协议与安全 `git revert` 撤销。 | 双会话并发改不同文件自动 rebase 并通过 `merge --ff-only` 合入、主工作区未提交手改零受损；A/B 交叉扩锁零死锁；会话 B 合入后会话 A 执行 `restart` 或 `undo` 绝不丢失 B 的提交；`clean_artifacts.py` 能扫描并清理池化缓存槽。 |
| **Phase 3：高层 MCP 闭环、直通门禁与反弱化审查** | `axon-pool` (`daemon.rs`) / `axon-swarm` / `axon-security` | ① `axon_mission` + `axon_mission_watch`（含 `needs_action` 非终态提前返回）；② `<30ms` 纯 Rust `DirectFastPathGate` + `seed_patch` 转 Planner；③ `TestAntiDilutionGuard` + `ReviewAudit`（含 1 次 `SameSlotFix` 与到顶落分支）；④ `:4771` 看板接入 Mission SSE 流、`repo-habits.md` 静态注入及**可选薄 MCP App 侧边栏投影壳**。 | 纯文本 MCP 宿主不开浏览器即可完成“费用确认 -> 多波次开发 -> 验收/一键 `undo`”全闭环；单叶子文件任务跳过 Planner 耗时减半，公开签名重构越界时 100% 无损带补丁转 Planner；支持 MCP App 的宿主可零额外状态机投影同一 SSE 流。 |

### 延后至 v5 的特性池（在收集满真实 12-pair 成本与成功率基线前不启动）
1. **`high_risk` 跨家族 2 路并行赛马（Best-of-N Worktree Racing）**：待单路 `SameSlotFix + Escalate` 真实失败率基线跑出后，仅针对单步重试成本高于双路并发的场景按需开启。
2. **重型跨宿主交互式 MCP-UI 协议（原生拖拽/表单控制面）**：MVP 仅保留薄侧边栏投影壳复用 `:4771` SSE，完整原生跨宿主控制面待 MCP-UI 标准统一后再做。
3. **运行中细粒度 DAG 局部热手术（`soft_pivot` 节点级剪枝）**：现阶段“停当波、留已提交 Staging 波次重排”已覆盖 95% 改主意场景，无需引入节点级并发热改状态机。
