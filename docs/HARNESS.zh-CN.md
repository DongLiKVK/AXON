# Axon MCP 接入指南

> [!TIP]
> 接入 MCP 前，建议先用 `axon version --json` 核对实际运行程序的提交号（`gitCommit`）、`gitStatus` 与 `binarySha256`。
> 不要仅凭 `axon --version` 判断，因为同一语义版本可能对应不同构建。
> 首次离线检查、演示、诊断、候选包校验及回退演练请参见[首次使用与版本追溯指南](FIRST-RUN.zh-CN.md)。

## 选择是否启用主控模式

主控模式默认关闭。连接 MCP、加载钩子或恢复会话都不会自动启用。你仍可直接要求宿主调用 Axon 的工具。

1. 在终端运行 `axon setup`。Windows 便携包也可双击与 `axon.exe` 放在一起的 `Axon-Setup.cmd`。在本机浏览器打开终端显示的一次性地址，十分钟内有效，请勿分享。
2. 选择 Codex、DSH 或 Antigravity，核对将要改动的文件。点击 **同意并启用** 后，Axon 才会为当前用户写入所选宿主的主控规则。其他宿主保持原样。点击 **暂不启用** 或关闭页面不会更改已有设置。
3. 重新加载宿主规则并开启新会话。Antigravity 还需在插件设置中启用 `axon-controller`。如需撤销，重新运行 `axon setup`，选择同一宿主，点击 **撤销主控模式** 后重载。若提示冲突，请先核对已有的手动编辑。

主控规则适用于该宿主下的工程任务，包括单文件开发。宿主负责明确目标和验收标准，使用当前可用的 Axon 编排能力，并核对证据、实际差异与测试。授权只涉及本次规则变更。项目代码外发、付费、项目文件修改、信任设置均需独立授权。

主控规则和 MCP 连接可以分别配置。没有 MCP 连接时请按下文接入。没有模型池时仅能本地检索，无法执行的任务应由主控说明原因。

## 1. 生成配置与连接边界

把 Rust 版 `axon` 放入 PATH，或使用解压后的程序绝对路径。在可信项目根目录选择一种模式。已有本机免费模型服务时，把 `8080/local-model` 换成实际端口和模型名称。

```bash
axon mcp --workspace . --free-model 8080/local-model --config
```

把输出中的 `mcpServers.axon` 合并到宿主的项目级 MCP 配置。如果宿主使用其他格式，选用标准输入输出（stdio）并照填 `command` 和 `args`。每个项目单独生成配置，避免将其他项目指向同一目录。生成 MCP 配置的命令只打印结果。

| 模式 | 生成配置时的参数 | 能力与边界 |
|---|---|---|
| 离线 | 省略两个池参数 | 本地检索，不发出模型请求 |
| Rust 原生调度 | `--free-model 8080/local-model` | 直接向本机模型服务发起只读规划和任务分析，无需旧仓或 Node.js |
| 兼容外部池 | `--pool-port 4770` | 使用已启动的 Axon `/mcp` 服务。按实际情况替换端口，按需通过受保护的进程环境变量 `AXON_MCP_TOKEN` 鉴权 |

原生调度只请求 `127.0.0.1:<端口>/v1/chat/completions`，面向你自行部署的可信本地开源模型服务（如 Ollama、llama.cpp、vLLM）或获准的官方/合规本地 OpenAI 兼容接口，使用非流式文本响应。可重复传入 `--free-model`，每个连接最多 8 个不同端口，保留端口 4770。轮流选择空闲槽位，每个槽位同时执行一个任务，轮询收取终态后释放。状态中的空闲数表示已配置容量，连通性未探测。单次响应读取限时 30 秒，正文上限 4 MiB，模型输出上限 64 KiB。只接受正常结束且非空的文本。

Axon 支持用户在本地配置中接入任何标准 OpenAI 兼容接口（官方 API、第三方 API 服务商/聚合网关、合规中转或本机开源推理服务，通过 `base_url` 与环境变量 Key 配置，并统一受成本上限与出站脱敏约束）；开源仓库本身不内置、不预填也不依赖反代程序、特定第三方域名或共享号池。若要接入官方允许的外部 CLI 适配脚本，须在本地配置 `cli_dispatch_script` 或环境变量 `AXON_CLI_DISPATCH_SCRIPT` 显式指定路径（不默认自动探测私有目录）。

两种池互斥，失败后不会自动切换。原生调度不附带旧服务令牌，也不下载、启动或绑定模型。请自行确认本机端点是否免费、是否将内容转发到外部。缺少计费证据时，`costKnown` 始终为 `false`。

写入任务需要显式启用。使用 `--native-writer` 开启本机模型候选，或使用 `--allow-writer` 开启支持隔离 Git 工作树的兼容外部池。原生候选要求工作区处于干净 Git 基线。每个 writer 都要独占明确的 `ownedFiles`。候选留在独立工作树供主控审查，Rust 入口不会自动合并。

## 2. 策略下发、Hook 与子任务隔离

宿主可能缓存初始化结果。更新后先重连 MCP，必要时恢复或重开对话。若宿主支持从会话事件读取 `hookSpecificOutput.additionalContext`，可在 `SessionStart` 和 `UserPromptSubmit` 注册 `axon mcp --workspace . --hook`。钩子从标准输入读取单个 JSON 事件，只返回规则，不转发对话。只支持规则文件的宿主可用 `--instructions` 导出相同指令。

给子任务单独配置 `--worker`，或在子进程环境中设置 `AXON_WORKER=1`。该模式只提供 `axon_scan`，防止子任务继续派工。宿主能否约束其他工具取决于自己的权限机制。

## 3. 核心工具与无敏感数据验证

在没有敏感数据的测试项目里打开一条对话，要求查找一个已有函数并报告行号。检查调用顺序。

1. 先用 `axon_status` 看可用槽位。无池时用 `axon_scan` 本地检索并说明限制。
2. 调用 `axon_dispatch`，提供任务、`query` 和可选的 `files`。服务会把最多 8 KiB 的匹配摘录附给免费池。只选择获准共享的文件，文件名过滤无法识别源码中的所有秘密。
3. 在同一连接用 `axon_job_status` 取回正文。附带摘录的只读任务须在单独一行使用 `Evidence: 路径:行号: 原文` 引用至少一条真实摘录，保留原文缩进。缺失或不匹配的引用会返回 `needs_evidence`，主控应核查原文或重新派工。这个状态已结束，继续轮询同一 ID 不会补齐证据。
4. 空回执会报错。引用匹配只能证明引文来自摘录，完成的任务仍标为 `verified: false`。重连后无法继续轮询上一连接的任务。

可用以下命令检查规则和会话恢复事件。

```bash
axon mcp --workspace . --instructions
echo '{"hook_event_name":"SessionStart","source":"resume"}' | axon mcp --workspace . --hook
```

### 目标驱动的整阶段编排

axon_phase 支持两种输入。已有 DAG 可以继续传 tasks。如果希望把拆分、依赖和调度交给 Rust Axon，只传目标与验收标准即可。Rust 会先发起一个只读 free_pool 规划任务，让它返回 JSON DAG，然后在本地校验任务数量、依赖无环、上下文路径、写入范围、重试上限和 free_pool 限制。规划任务没有写权限，也不能继续派工。

contextFiles 是规划器可见的最小源码范围。writableFiles 只是允许规划器提出的 writer 范围，实际每个 writer 任务还必须声明不重叠的 ownedFiles，并且只在 --allow-writer 的隔离外部池或 --native-writer 的本机隔离候选模式中可用。规划输出会显示在 plan 字段中，所有任务和整个阶段依旧是 verified: false。Rust 不执行规划器给出的 shell 命令，不自动合入候选。规划失败、空回执、超时或越界会直接停止阶段。

axon_phase 目标输入示例

    {
      "goal": "让 src/worker.rs 支持可取消的批处理",
      "acceptanceCriteria": [
        "保留现有公共函数签名",
        "为取消路径增加测试"
      ],
      "contextFiles": ["src/worker.rs", "tests/worker.rs"],
      "writableFiles": ["src/worker.rs", "tests/worker.rs"],
      "maxTasks": 4,
      "maxRetries": 1,
      "maxCostTier": "free_pool"
    }

## 4. 查看协作拓扑树

Rust 直接生成单文件 HTML，内含 SVG 和 CSS。用浏览器打开即可，无需网页服务或 JavaScript。点任务节点可以看详情，点前置任务可以沿依赖回看。大图可选择原始尺寸或放大后滚动。

### 会话看板

为每个项目准备一个已有、仅自己可读的目录。以下示例使用 PowerShell 7。

```powershell
New-Item -ItemType Directory -Force .local/boards
axon mcp --workspace . --free-model 8080/local-model --board-dir .local/boards --config
```

导入配置并重连后，每个 MCP 连接生成独立的 `axon-*.html`。启动时会将文件位置打印到标准错误。离线和兼容模式也支持 `--board-dir`。子任务不生成看板。

- 看板只画主控的检索、派工和轮询状态，最多保留 96 个节点。页面每 5 秒刷新一次，任务进度以主控最近一次轮询为准。关闭连接后，未收回执的任务显示为“无终态”。正常退出时页面停止刷新。
- 合格回执显示“待验收”，摘录引用缺失或不匹配显示“待补证”。主控仍需独立验证。看板不保存提示词、源码、模型正文、路径、任务句柄或服务错误原文。
- 每个连接的文件独立保留。已有快照不会被下一次连接覆盖。看板不会推断并列任务的依赖。

### 任务计划与执行报告

将下方示例保存为 UTF-8 编码的 `plan.json`。

```json
{
  "tasks": [
    {"taskId":"scan","title":"检索代码","dependsOn":[],"ownedFiles":["src/scan.rs"],"budgetUnit":"tok","reserveAmount":10},
    {"taskId":"pool","title":"调度模型","dependsOn":[],"ownedFiles":["src/pool.rs"],"budgetUnit":"tok","reserveAmount":10},
    {"taskId":"check","title":"独立验收","dependsOn":["scan","pool"],"ownedFiles":["tests/check.rs"],"budgetUnit":"tok","reserveAmount":10}
  ]
}
```

```powershell
axon topology --plan plan.json > topology.html
# 已有配套的 SwarmDagReport 时，可另行生成执行视图
axon topology --plan plan.json --report report.json > results.html
```

确认退出码为 0 后打开文件。任务计划只展示依赖，不触发执行。输入为 `SwarmDag` 和可选的 `SwarmDagReport`，每个 JSON 文件最多 4 MiB。支持 512 个节点、4096 条边和最长 256 字节的任务 ID。导出页显示计划中的标题和 ID，请勿在这些字段填写敏感信息。工具会核对批次、任务、文件归属与交付状态。它无法认证报告来源，独立验收仍需核对对应运行的原始证据。

## 5. Rust 版独立运行与服务退役条件

Rust workspace、离线 CLI、MCP 配置、整阶段计划、原生只读调度和隔离候选都不依赖旧仓即可构建与启动。Node.js 只用于运行 JavaScript 验证目标及部分验收脚本，旧仓只在可选导入冻结题库时读取。

这证明 Rust 项目可以独立开发和运行，不代表所有旧服务能力都已完成替换。实际下线旧服务前，还要在目标模型与宿主验证原生写入、候选复核和 MCP 规则加载，并完成跨进程共享调度与回收、账号或浏览器算力接入、协作控制和完整看板交互的迁移验收。还需在干净环境核验安装、升级与回退。旧仓保留与否不影响 Rust 项目独立构建。
