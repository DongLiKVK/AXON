# Axon-rs 外部开发者 5 分钟上手指南

本指南面向**全新机器上的外部开发者**，严格假设你：
- **没有任何本机私藏配置**（无需既有 `~/.axon` 或历史项目文件）
- **没有灵枢记忆系统**
- **没有任何个人免费积分池或共享号池**

只需准备你自己的商业 LLM API Key（任何标准 OpenAI 兼容接口）和一个 Git 仓库，约 **5 分钟**即可完成：下载安装 → 写入配置 → 跑通首个只读任务 → 跑通隔离 Git worktree 写任务。

---

## 0:00–1:00｜一键安装与完整性校验

> [!WARNING]
> **Windows 代码签名说明**：在维护者尚未配置 `WINDOWS_CERTIFICATE` Secret 前，发布的 Windows 二进制为**未签名社区/预发布包**，Windows SmartScreen 可能会弹出提示。请务必通过安装脚本（自动校验 `SHA256SUMS.txt`）安装，并核对 `axon version --json` 中的 `binarySha256` 与 `gitCommit`。

### Windows（PowerShell 5.1+ / 7+）

```powershell
# 从最新 Release 安装到 ~/.axon-rs/bin，自动校验 SHA256SUMS.txt 并运行自检
irm https://raw.githubusercontent.com/DongLiKVK/AXON/main/scripts/install.ps1 | iex
```

如需锁定版本或离线安装已下载的压缩包（同目录需含 `SHA256SUMS.txt`）：

```powershell
# 离线本地包验证（不改系统 PATH，解压到指定目录）
pwsh -NoProfile -ExecutionPolicy Bypass -File .\scripts\install.ps1 `
  -LocalArchive .\axon-v0.2.2-windows-x86_64.zip `
  -InstallDir "$HOME\.axon-rs\bin" `
  -NoPathUpdate
```

### macOS（`arm64` / `x86_64`）与 Linux（`x86_64`）

```sh
# 从最新 Release 安装到 ~/.axon-rs/bin，自动校验 SHA256SUMS.txt 并运行自检
curl -fsSL https://raw.githubusercontent.com/DongLiKVK/AXON/main/scripts/install.sh | sh
```

常用参数（锁定版本、自定义安装目录、写入 shell profile）：

```sh
# 锁定版本并写入 PATH（macOS 默认 ~/.zshrc，Linux 默认 ~/.bashrc 或 ~/.profile）
curl -fsSL https://raw.githubusercontent.com/DongLiKVK/AXON/main/scripts/install.sh | \
  sh -s -- --version v0.2.2 --modify-path

# 指定安装目录且不修改 shell profile
curl -fsSL https://raw.githubusercontent.com/DongLiKVK/AXON/main/scripts/install.sh | \
  sh -s -- --install-dir "$HOME/.local/bin" --no-path-update
```

离线安装与校验示例（需提供同目录 `SHA256SUMS.txt` 或显式传 `--checksums`）：

```sh
# macOS Apple Silicon (v0.2.1+ 双架构发布包)
sh ./scripts/install.sh \
  --local-archive ./axon-v0.2.2-macos-aarch64.tar.gz \
  --checksums ./SHA256SUMS.txt \
  --no-path-update

# macOS Intel (v0.2.1+ 双架构发布包)
sh ./scripts/install.sh \
  --local-archive ./axon-v0.2.2-macos-x86_64.tar.gz \
  --checksums ./SHA256SUMS.txt \
  --no-path-update

# Linux x86_64
sh ./scripts/install.sh \
  --local-archive ./axon-v0.2.2-linux-x86_64.tar.gz \
  --checksums ./SHA256SUMS.txt \
  --no-path-update
```

手动校验发布包完整性：

```sh
# Linux
sha256sum -c SHA256SUMS.txt
# macOS
shasum -a 256 -c SHA256SUMS.txt
```

> [!NOTE]
> **macOS 双架构与 Gatekeeper 提示**：`macOS arm64` / `x86_64` 预编译包自 `v0.2.1` 发布流水线开始提供（`v0.2.0` 公开 Release 资产为 `windows-x86_64` 与 `linux-x86_64`）。若当前 Release 尚未包含对应平台包，也可直接执行 `cargo build --release --locked -p axon-cli --bin axon` 从源码构建。
> 通过 `curl | sh` 下载不会触发浏览器 quarantine 标记；若你通过浏览器手动下载并遇到未签名二进制 Gatekeeper 拦截，**请先完成 `shasum -a 256 -c SHA256SUMS.txt` 校验**，确认哈希一致后再执行 `xattr -d com.apple.quarantine ~/.axon-rs/bin/axon`，并核对 `axon version --json`。

### 核对安装自检输出

安装脚本会自动运行以下两条只读命令（退出码均应为 `0`）：

```sh
axon version --json
axon doctor --json
```

重点确认：
- `axon version --json` 返回 `gitStatus: "clean"` 与可复核的 `binarySha256`（不要只看 `axon --version`）。
- `axon doctor --json` 返回 `l0CommandGuard.ok: true`。Windows L2 沙箱执行需要 Windows 10 build 14393+，读/写 CLI 与 daemon 基础功能不受影响。

---

## 1:00–2:00｜填入你自己的商业 API Key

`axon-rs` **不存明文密钥**到配置文件。`pool.toml` 只填写允许的环境变量名：
- 允许前缀：`AXON_`、`OPENAI_`、`OPENROUTER_`、`DEEPSEEK_`、`GEMINI_`、`GOOGLE_`、`ANTHROPIC_`、`XAI_`、`GROK_`、`LLM_`
- 允许后缀：`_API_KEY`、`_TOKEN`

### 1. 设置环境变量

**PowerShell（当前会话）：**
```powershell
$env:DEEPSEEK_API_KEY = "sk-your-workhorse-key"
$env:OPENAI_API_KEY   = "sk-your-reasoning-key"
```

**Linux / macOS：**
```sh
export DEEPSEEK_API_KEY="sk-your-workhorse-key"
export OPENAI_API_KEY="sk-your-reasoning-key"
```

### 2. 创建 `~/.axon-rs/pool.toml`

下面的双槽位配置遵循 `schema_version = 1` 校验规则：常规任务优先走低成本主力模型（`workhorse`），复杂或失败升级任务才允许上升到 `paid_mid` 推理模型（`reasoning`），并默认拦截含疑似凭据的出站内容。

```toml
schema_version = 1

[policy]
max_cost_tier = "paid_mid"
default_cost_tier = "paid_low"
routing_objective = "cost_first"
outbound_secret_policy = "block"
max_global_concurrency = 4
max_http_writer_turns = 8

[[endpoints]]
id = "workhorse-main"
display_name = "Workhorse (Pay-as-you-go)"
enabled = true
family = "deepseek"
base_url = "https://api.deepseek.com/v1"
api_key_env = "DEEPSEEK_API_KEY"
model = "deepseek-chat"
cost_tier = "paid_low"
pool_tier = "workhorse"
billing = "payg"
rank = 10
max_concurrency = 2
timeout_ms = 120000
supports_tools = true

[[endpoints]]
id = "reasoning-escalate"
display_name = "Reasoning Escalate (Pay-as-you-go)"
enabled = true
family = "openai"
base_url = "https://api.openai.com/v1"
api_key_env = "OPENAI_API_KEY"
model = "gpt-4.1"
cost_tier = "paid_mid"
pool_tier = "reasoning"
billing = "payg"
rank = 20
max_concurrency = 1
timeout_ms = 180000
supports_tools = true
```

> 只需单模型体验时，删掉第二个 `[[endpoints]]` 块并将 `max_cost_tier = "paid_low"` 即可。也支持 OpenRouter 或其他任意标准 OpenAI 兼容 HTTPS 端点（本机 `127.0.0.1` 推理服务如 Ollama/vLLM 需显式加 `allow_private_network = true`）。

### 3. 检查槽位与密钥识别

```sh
axon pool status --json
```

确认输出中两个槽位的 `enabled` 为 `true`、`api_key_env` 状态为已检测到（不会回显任何密钥值）。

---

## 2:00–3:00｜跑通首个只读任务

直接通过 CLI 验证端到端路由与调用回执（默认成本上限为 `free_pool`，使用商业 Key 必须显式传 `--max-cost-tier paid_low`）：

```sh
axon pool dispatch \
  --prompt "Explain in 3 bullets why Git worktrees prevent concurrent agent merge conflicts." \
  --max-cost-tier paid_low \
  --json
```

检查返回 JSON 中的关键字段：
- `status` 为成功终态且输出正文非空（空回执会被视为失败）。
- `costTier` 不超过你指定的 `paid_low`。
- 请求与 token 使用记录已写入本地 SQLite WAL 账本 `~/.axon-rs/pool.db`。

---

## 3:00–5:00｜跑通首个隔离 Git Worktree 写任务（含 MCP 接入）

### 1. 启动本地回环守护进程

```sh
axon daemon start --port 4771 --allow-writer --no-probe --json
axon daemon status --port 4771 --json
```

启动后可在浏览器打开本地监控面板 `http://127.0.0.1:4771/` 查看槽位状态、Token 用量与任务流水。

### 2. 在目标 Git 仓库生成 MCP 配置

```sh
cd /path/to/your-git-repo
axon mcp --workspace . --pool-port 4771 --allow-writer --config
```

将输出的 `mcpServers.axon` 合并到你的宿主工具（Codex / Claude Code / Antigravity / DSH 等）MCP 配置并重连。

### 3. 派发隔离写任务 → 审阅 Diff → 显式合入

在宿主中按以下顺序调用 MCP 工具：

1. **`axon_status`**：确认有可用 `paid_low` / `workhorse` 槽位。
2. **`axon_dispatch`**（隔离写任务，只允许触碰 `ownedFiles`）：
   ```json
   {
     "role": "writer",
     "isolation": "worktree",
     "workspaceKey": "/path/to/your-git-repo",
     "ownedFiles": ["docs/example-note.md"],
     "maxCostTier": "paid_low",
     "prompt": "Create a concise 5-line markdown note explaining how to run tests in this repo."
   }
   ```
3. **`axon_job_status`**：拿到终态和独立的 `worktreePath`。**注意**：候选修改永远不会自动写入你的主工作区，未审阅前状态为未验证。
4. **独立审阅与合入**：检查 `git -C <worktreePath> diff`，确认无越界修改后再调用 `axon_apply_worktree`（传入 `workspaceKey`、`worktreePath`、`ownedFiles` 与派工前基线 `expectedRepoHead`）完成合入与复测。

用完可优雅停止守护进程：

```sh
axon daemon stop --port 4771 --json
```

---

## 商业实测成本与延迟披露（`v3` 纯商业付费 A/B）

为避免仅用离线 mock 数据误导判断，我们按独立账单核对协议完成了 **`v3` 12 题长程多文件纯商业付费 API A/B 对照**（来源记录：`.local/runs/cost-audit-v3-long-horizon-real/audit-report.json`，基准提交 `d0aad64`）：

- **实验协议**：12 道配对长程多文件任务（8 道未见留出 `heldout` + 4 道调参 `tuning`），100% 真实观测样本（`syntheticPairs = 0`），**AB/BA 6:6 交替先后顺序**，独立公开 + 隐藏测试验收，**100%（12/12）独立账单逐笔对账**（未匹配调用 = 0）。

| 组别 | 合格交付 | 实付总额（`CNY_micro` / 元） | 单次交付成本 | p50 延迟 | p95 延迟 | 总耗时 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 对照组 `single_model:gpt-relay` | `12 / 12` | `196,853`（¥0.196853） | ¥0.016404 | `85,991 ms` | `126,089 ms` | `1,036,660 ms` |
| 实验组 `axon:v41-tier-escalate` | `12 / 12` | `38,880`（¥0.038880） | ¥0.003240 | `69,004 ms` | `120,924 ms` | `873,472 ms` |
| **对比变化** | **12/12 持平** | **节省 80.25%** | **节省 80.25%** | **快 19.75%** | **快 4.09%** | **快 15.74%** |

### 诚实边界与限制
- 本组数据仅覆盖 **12 道题**与**单次实验窗口的商业模型定价组合**，不能外推为所有语言、仓库规模或供应商的固定节省比例。
- 跨多家商业供应商、多仓库与连续多日长周期运行的对照实验仍在规划中。
- `axon-rs` 默认**零遥测**、**不内置任何反代或共享号池**，所有费用直接由你与所选 API 供应商结算。

---

## 常见问题与卸载

| 现象 | 处理建议 |
| --- | --- |
| `SHA-256 verification FAILED` | 安装脚本已在解压前中止并保持目标目录不变。重新下载对应 Release 的压缩包与 `SHA256SUMS.txt`，确认两者来自同一 tag。 |
| `api_key_env` 被校验拒绝 | 环境变量名必须使用允许前缀（如 `OPENAI_`、`DEEPSEEK_`、`OPENROUTER_`）且以 `_API_KEY` 或 `_TOKEN` 结尾。 |
| 请求被 `outbound_secret_policy` 拦截 | 输入文本命中了凭据特征；请移除密钥内容后再派发（默认 `block` 模式不会发出网络请求）。 |
| `axon pool dispatch` 拒绝进入付费槽位 | 默认成本上限是 `free_pool`；请确认 `pool.toml` 中 `max_cost_tier` 已设高并在命令中显式传 `--max-cost-tier paid_low`。 |
| 彻底卸载 | 运行 `axon daemon stop`，删除 `~/.axon-rs` 目录并从用户 `PATH` / shell profile 移除 `~/.axon-rs/bin`。 |

更多进阶内容：
- 本地离线演练与版本追溯：[FIRST-RUN.zh-CN.md](FIRST-RUN.zh-CN.md)
- MCP 主控接入、拓扑看板与 Hook：[HARNESS.zh-CN.md](HARNESS.zh-CN.md)
- 版本变更与破坏性变化：[CHANGELOG.md](../CHANGELOG.md)
