# AXON Rust（`axon-rs`）

一个装在你自己电脑上的 **AI 算力池 + 多任务隔离改代码 + 内核级沙箱验证引擎**（当前版本 **`v0.2.2`**）。

它本身不绑死某个聊天界面，而是通过标准的 **MCP / HTTP 接口**，给 Codex、Claude Code、Antigravity、DSH 或者独立桌面客户端 [Axon Soma](https://github.com/DongLiKVK/axon-soma) 当“后台调度员和质检员”。

[核心 · AGPL-3.0-only](LICENSE) · [SDK 与示例 · MIT](#开源协议) · [安全说明](SECURITY.md) · [行为准则](CODE_OF_CONDUCT.md) · [品牌规范](TRADEMARK.md) · [商业授权](COMMERCIAL.md) · [参与贡献](CONTRIBUTING.md)

---

## 它到底能帮你解决什么问题？

1. **把便宜模型、本地模型和贵模型放进一个池子，省钱又稳**
   你可以把本地开源模型（Ollama / llama.cpp / vLLM）和自己的商业 API 统一配在一起。简单活优先交给本地或低价模型，卡壳了再升级；遇到限流、超时、报错会自动换槽重试，每一笔调用花了多少 token、多少成本都能查到。
2. **多个子任务同时改代码，不会互相踩脚**
   每个改代码的任务都在独立的 Git 工作树（worktree）里干活，只能改你允许的那几个文件。改完先跑真实测试，不通过就拒绝合并或自动回滚，绝不会弄乱你手里正在写的代码。
3. **Windows 原生内核级沙箱，不用开虚拟机**
   借助 Windows LPAC + Job Object，直接限制子进程的 CPU、内存、进程数、联网权限和可访问目录；万一任务失控，一条 `axon emergency-stop` 命令就能把相关子进程全部强停干净。
4. **纯 Rust 后台引擎，想接谁就接谁**
   本仓库只包含 12 个无界面核心模块，不绑死任何一家前端。如果你想要开箱即用的桌面界面 / 终端 TUI，可以搭配独立仓库 [DongLiKVK/axon-soma](https://github.com/DongLiKVK/axon-soma) 使用。

---

## 30 秒一键安装（`v0.2.2`）

直接从 [GitHub Releases](https://github.com/DongLiKVK/AXON/releases/tag/v0.2.2) 下载并安装（脚本会**自动校验 `SHA256SUMS.txt`**，装完自动跑 `axon version --json` 和 `axon doctor --json` 做体检）。

**Windows（PowerShell 5.1+ / 7+，x86_64）：**

```powershell
irm https://raw.githubusercontent.com/DongLiKVK/AXON/v0.2.2/scripts/install.ps1 | iex
```

**macOS（Apple Silicon `arm64` / Intel `x86_64`）与 Linux（`x86_64`）：**

```sh
curl -fsSL https://raw.githubusercontent.com/DongLiKVK/AXON/v0.2.2/scripts/install.sh | sh
```

> [!WARNING]
> **未签名提醒**：目前 Windows / macOS 预编译包暂未配置代码签名证书，Windows SmartScreen 可能会弹出提示；macOS 建议优先用上面的 `curl | sh` 安装，避免浏览器下载触发隔离拦截。使用前请核对 `SHA256SUMS.txt` 与 `axon version --json` 的 `binarySha256`。

**推荐阅读：**
- [外部 5 分钟上手指南（填入你自己的 API Key 跑通读写任务）](docs/QUICKSTART-EXTERNAL.md)
- [首次运行、离线体验与本地回退](docs/FIRST-RUN.zh-CN.md)
- [接入编程助手与验收指南](docs/HARNESS.zh-CN.md)
- [版本更新日志（CHANGELOG）](CHANGELOG.md)

---

## 三步接给你的编程助手用

### 1. 给宿主配置主控规则（可选，需你亲自点头）

在可信终端里运行：

```sh
axon setup
```

打开终端打印的本地一次性网页，勾选你要启用的宿主（`Codex`、`DSH` 或 `Antigravity`）并点同意后，Axon 才会写入用户级规则。跳过不会改你任何配置；随时重跑 `axon setup` 就能撤销。

> 注意：开启规则**不等于**允许自动发代码、花钱或改项目文件，这些权限都要单独配置。

### 2. 接入 MCP 服务

在你项目的根目录运行（以本地 `8080` 端口的免费模型为例）：

```sh
# 只读分析与派工
axon mcp --workspace . --free-model 8080/local-model --config

# 允许在独立 Git worktree 里生成代码改动（不会自动合并到主分支）
axon mcp --workspace . --free-model 8080/local-model --native-writer --config

# 什么模型都不配，只用内置离线扫描（axon_scan）
axon mcp --workspace . --config
```

把生成的 `mcpServers.axon` 配置粘贴进你的宿主 MCP 设置里并重连即可。如果是给子代理用的，请改用 `--worker`（或设环境变量 `AXON_WORKER=1`），让它只保留本地扫描权限。

### 3. 常用命令速查

```sh
# 查准确构建身份（gitCommit / gitStatus / binarySha256）
axon version --json

# 跑只读环境体检（不创建沙箱、不改任何权限）
axon doctor --json

# 离线跑一次完整演示并做只读回放（不联网、不花钱）
axon demo --db .local/demo.db --json > .local/last-demo.json
axon replay --db .local/demo.db --run-id <RUN_ID> --json

# 失控时一键强停受管子进程
axon emergency-stop --json

# 从本地源码编译与全量检查（需 Rust 1.89+、Git、Node.js）
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo build --workspace --release --locked
```

---

## 仓库里的 12 个核心模块

| 模块 | 大白话职责 |
|---|---|
| `crates/axon-core` | 核心规则引擎：管任务状态、整数预算账本（防超支与未知费用冻结）和校验哈希，不做任何磁盘/网络读写 |
| `crates/axon-store` | 本地账本数据库：基于 SQLite WAL 持久化任务队列、租约、崩溃恢复和只读回放 |
| `crates/axon-pool` | 本地算力池守护进程：管多模型配置、自动换槽/限流、MCP/HTTP 接口、策略热更新和用量统计 |
| `crates/axon-router` | 调度路由策略：对比单模型 vs 低价优先再升级，控制重试上限和预算红线 |
| `crates/axon-provider` | 模型通信客户端：对接 OpenAI 兼容 HTTP/SSE 接口、断流保护、并发背压与熔断器 |
| `crates/axon-context` | 上下文瘦身工具：增量代码索引、缓存、切片读取和输出折叠，少喂废话省 token |
| `crates/axon-swarm` | 多任务并行编排：按依赖图同时开多个独立 Git worktree 干活，合前复测、出错无损回滚 |
| `crates/axon-bench` | 评测与防作弊裁判：隔离测试视图、路径安全检查、哈希锁题库和有界测试运行器 |
| `crates/axon-security` | 安全闸门：管理 L0–L3 最低安全等级、命令预检和敏感信息脱敏拦截 |
| `crates/axon-sandbox` | Windows 原生沙箱：封装 LPAC 与 Job Object 限制（全仓仅此模块包含 Windows FFI） |
| `crates/axon-monty` | 实验性子进程解释器：必须要求 L3 虚拟机隔离，目前默认封存禁用 |
| `crates/axon-cli` | 统一命令行入口 `axon`（带 `--json` 时保证只向标准输出打印一份合法 JSON） |

---

## 使用边界与坦诚说明

- **不内置任何号池或中转站**：`axon-rs` 不捆绑反代工具、硬编码中转域名或共享账号。你用的所有官方 API、兼容网关或本地推理服务，都由你自己填 `base_url` 和环境变量 Key。
- **平台与沙箱边界**：完整 L2 内核沙箱需要 Windows 10（build 14393 及以上）；macOS 与 Linux 可正常使用安装、诊断、算力池、只读回放和策略检查等能力。跨运行全局磁盘配额与 L3 虚拟机隔离尚未实现。
- **离线演示不等于真实模型评测**：`axon demo`、`compare`、`soak` 等命令使用本地模拟数据验证工程稳定性，不代表真实模型的付费账单或解题成功率。
- **隐私与目录安全**：派工时会把任务说明和选中的代码片段发给对应模型，使用前请确认工作区不含敏感密钥；本地文件扫描器运行在生成代码沙箱之外，请指向可信目录。

---

## 开源协议

核心引擎默认采用 **[AGPL-3.0-only](LICENSE)**，独立的 SDK 与示例采用 **MIT**，方便业务和闭源工具安全集成：

| 目录范围 | 协议 |
|---|---|
| `crates/` 下全部 12 个核心模块与 `axon` CLI | [AGPL-3.0-only](LICENSE) |
| `sdk/`（独立客户端开发接口与文档） | [MIT](sdk/LICENSE) |
| `examples/`（独立示例代码） | [MIT](examples/LICENSE) |
| 名称、Logo 与美术资源 | [品牌规范](TRADEMARK.md) · [资源说明](ASSETS.md) |

- **自己用 / 公司内部用**：个人和企业都可以免费使用（包括商业办公），原样运行工具本身不会要求你开源正在处理的业务代码。
- **分发修改版 / 二进制**：保留版权和协议声明，并提供对应源代码（详见 AGPL 第 6 条）。
- **做成远程网络服务**：如果修改版通过网络提供远程交互，需向远程用户提供对应源码获取入口（详见 AGPL 第 13 条）。
- **需要更宽松的商业授权**：见 [COMMERCIAL.md](COMMERCIAL.md)；提交代码前请看 [CONTRIBUTING.md](CONTRIBUTING.md) 和 [CLA.md](CLA.md)。

试跑 MIT 协议的离线示例（构建完 CLI 后）：

```sh
node examples/route-compare.mjs ./target/release/axon.exe
```

### 第三方代码致谢

实验性模块 [`crates/axon-monty/src/subprocess.rs`](crates/axon-monty/src/subprocess.rs) 改写自 [Pydantic Monty](https://github.com/pydantic/monty/blob/6a0eef842d317ed6c954008de7e7106ae74bb170/crates/monty-runtime/src/subprocess.rs)（MIT 协议），对应声明保留在 [`crates/axon-monty/THIRD-PARTY-NOTICES.txt`](crates/axon-monty/THIRD-PARTY-NOTICES.txt)。
