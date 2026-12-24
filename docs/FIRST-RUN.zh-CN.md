# AXON Rust（`v0.2.0-rc.1` 本地候选包）首次运行指南

本文面向想在本地独立目录试用和核验 AXON Rust `v0.2.0-rc.1` 本地候选包的用户，提供最短可执行命令、常见问题诊断、本地回退方法与当前诚实边界。所有命令均在 PowerShell 中可直接复制执行，支持包含空格与中文的路径。

## 1. 范围与边界

- **仅面向本地候选包**：本文流程只在你指定的独立目录与临时工作目录内运行，**不含代码签名**，**不会自动替换**已安装的 `axon.exe`，也**不会修改**系统 `PATH`、开机自启动项或真实 MCP 配置。
- **不要仅凭 `--version` 判断构建**：仅靠 `axon --version`（例如输出 `axon 0.2.0-rc.1`）无法区分同语义版本但不同提交或不同产物的构建。验证程序来源时，务必核对 `.\bin\axon.exe version --json` 的构建身份，以及随包附带的 `manifest.json` 和 `SHA256SUMS.txt`。

## 2. 最短操作步骤（PowerShell）

下方命令均对路径参数加引号，路径包含空格或中文（如 `C:\测试 目录\axon rc1`）时无需改写。请将尖括号 `<...>` 替换为你的实际路径或上一步输出的真实值。

### 第 1 步：解包并校验候选包

在源码仓库根目录执行解包与完整性校验（会将候选包解到独立目录）：

```powershell
node scripts/first-run/package-candidate.mjs unpack --archive "<候选包.zip>" --dest "<独立目录>" --json
```

如果你已经手动解压好候选包，也可以进入解包后的候选目录执行本地校验并核对二进制 SHA-256：

```powershell
Set-Location -LiteralPath "<独立目录>"
node scripts/package-candidate.mjs verify --dir . --json
Get-FileHash -Algorithm SHA256 .\bin\axon.exe
```

将 `Get-FileHash` 输出的哈希值与包内 `SHA256SUMS.txt` 及 `manifest.json` 比对一致后再继续。

### 第 2 步：查看并核对构建身份

进入 `<独立目录>` 后查看二进制自报的构建身份：

```powershell
Set-Location -LiteralPath "<独立目录>"
.\bin\axon.exe version --json
```

重点核对以下字段并与 `manifest.json` 保持一致：

- `version`
- `gitCommit`
- `gitStatus`
- `cargoLockSha256`
- `binarySha256`
- `binarySizeBytes`

> **边界提示**：如果返回中 `gitMetadataAvailable` 为 `false`，或 `gitStatus` 为 `"dirty"`，说明该二进制缺少完整 Git 元数据或构建自未清理的工作树，**不得当成干净正式构建**。

### 第 3 步：环境检查（无模型也可用）

在 `<独立目录>` 中执行环境检查，确认依赖、二进制身份与临时目录写权限（不连接外部模型）：

```powershell
node scripts/start.mjs --bin .\bin\axon.exe --manifest .\manifest.json --work-dir "<临时用户目录>" --check --json
```

### 第 4 步：离线演示与自动只读回放

在 `<独立目录>` 中运行离线演示并自动执行只读回放：

```powershell
node scripts/start.mjs --bin .\bin\axon.exe --manifest .\manifest.json --work-dir "<临时用户目录>" --demo --json
```

成功后，从返回的 JSON 中记下 `db` 与 `runId` 字段，供下一步独立核验使用。

### 第 5 步：独立只读回放与文本诊断

使用候选包自带的 `axon.exe` 直接对刚刚生成的数据库做独立只读回放与文本检查：

```powershell
.\bin\axon.exe replay --db "<输出里的 db>" --run-id "<输出里的 runId>" --json
.\bin\axon.exe inspect --db "<输出里的 db>" --run-id "<输出里的 runId>" --format text
```

回放 JSON 应确认状态、数据表与预算守恒校验均为通过；`inspect` 会以纯文本输出该次运行的只读诊断视图。

### 无可用模型说明

- 离线演示全程在本地运行，**不连接任何外部服务或收费接口**。
- 演示与回放中出现的预算数值仅为逻辑单位（`offline_logical_units` / `demo_logical_units`），不对应真实 API 计费或 token 账单。
- 如果你的目标不是离线演练，而是要强制核验当前环境是否存在可用模型，请在命令中追加 `--require-model`：

```powershell
node scripts/start.mjs --bin .\bin\axon.exe --manifest .\manifest.json --work-dir "<临时用户目录>" --check --require-model --json
```

## 3. 常见 5 类问题与诊断表

| 问题类型 | 常见现象 / 诊断码 | 原因说明 | 可执行下一步命令 |
|---|---|---|---|
| **路径含空格或中文** | 命令把路径拆成多个参数，提示未知参数或找不到文件 | PowerShell 中未给含空格/中文的路径加引号，或切换目录时未用 `-LiteralPath` | 给所有路径参数加双引号，并用 `-LiteralPath` 切换目录：<br>`Set-Location -LiteralPath "<独立目录>"`<br>`node scripts/start.mjs --bin .\bin\axon.exe --manifest .\manifest.json --work-dir "<临时用户目录>" --check --json` |
| **缺少依赖** | 报错提示 Node 版本过低、找不到 `git` 或候选二进制不可用 | 本地 `Node.js < 18.1`、未安装 `Git` 或不在 `PATH` 中，或解包目录缺少 `.\bin\axon.exe` | 先核对版本与文件是否存在：<br>`node --version; git --version; Test-Path -LiteralPath .\bin\axon.exe`<br>升级 Node.js 至 `18.1+`、安装 Git，或重新解包校验：<br>`node scripts/package-candidate.mjs verify --dir . --json` |
| **同版本错误程序** | `BINARY_MISMATCH` | `axon --version` 虽同为 `0.2.0-rc.1`，但实际二进制的 `binarySha256`、`gitCommit` 或文件大小与 `manifest.json` 不符（常见于误用了 `PATH` 中的旧程序或其他分支产物） | 显式指向当前候选目录的 `.\bin\axon.exe` 并重新核对哈希与清单：<br>`.\bin\axon.exe version --json`<br>`Get-FileHash -Algorithm SHA256 .\bin\axon.exe`<br>`node scripts/package-candidate.mjs verify --dir . --json` |
| **无可用模型** | `NO_MODEL_AVAILABLE` | 传入了 `--require-model`（或目标流程要求真实模型端点），但本机未配置或未启动可用的模型服务 | 仅做本地离线验收时去掉 `--require-model`，改跑离线演示：<br>`node scripts/start.mjs --bin .\bin\axon.exe --manifest .\manifest.json --work-dir "<临时用户目录>" --demo --json`<br>若需接入真实本地或外部模型，先按 `docs/HARNESS.zh-CN.md` 完成配置后再加 `--require-model` 复查 |
| **端口已占用** | `PORT_IN_USE` | 预设或指定的本地监听端口已被其他进程占用。**严禁强杀现有未知进程**，以免中断本机其他服务 | 先只读查看端口占用情况，再改用空闲端口或独立临时工作目录重试：<br>`Get-NetTCPConnection -State Listen \| Where-Object LocalPort -eq <冲突端口> \| Format-Table LocalAddress,LocalPort,OwningProcess`<br>确认后在不影响现有进程的前提下更换端口参数重新执行 |

## 4. 本地回退步骤

本地候选包演练通过**本地指针文件**切换当前指向的候选目录，**不会改动已安装的全局程序或系统 `PATH`**。

需要回退到上一临时候选目录时，在候选目录中执行：

```powershell
node scripts/package-candidate.mjs switch --to "<上一临时候选目录>" --pointer "<本地指针.json>" --json
```

- `switch` 在更新 `<本地指针.json>` 之前，会先对 `<上一临时候选目录>` 执行完整校验（清单与哈希）。如果目标目录缺少文件、哈希不匹配或包已损坏，命令会直接拒收并保持原指针不变。
- 回退成功后，切换到 `<上一临时候选目录>`，按第 2 节顺序重新复核三项结果：

```powershell
Set-Location -LiteralPath "<上一临时候选目录>"
.\bin\axon.exe version --json
node scripts/start.mjs --bin .\bin\axon.exe --manifest .\manifest.json --work-dir "<回退验证临时目录>" --demo --json
.\bin\axon.exe replay --db "<输出里的 db>" --run-id "<输出里的 runId>" --json
```

## 5. 未验证项与准许发布前仍缺证据

当前 `v0.2.0-rc.1` 本地候选包仅代表本地独立目录可复现的演练基线，以下项目尚未完成，不得当作已满足正式发布条件：

- **无第二台独立 Windows 机器冷启验证**：目前仅覆盖同机新建独立目录验证，尚未在干净的第二台 Windows 机器上完成从零冷启动验收。
- **无真实外部用户试用记录**：尚未收集外部用户的独立试用反馈，不宣称已完成用户研究，也不宣称带来留存或商业化改善。
- **无代码签名、安装器与自动更新通道**：当前仅为未签名的本地候选压缩包，不包含 Windows 代码签名、标准安装器或自动升级机制。
- **离线演示与合成回放不代表真实模型表现**：`--demo` 与只读回放使用本地逻辑单位验证执行与回放闭环，不代表真实模型输出质量，也不能作为真实 API 账单节省的依据。
- **MCP 接入与主控规则启用**：如需将 `axon.exe` 接入 Codex、DSH 或 Antigravity 的 MCP 服务，或了解主控模式的授权与撤销方式，请参阅 [docs/HARNESS.zh-CN.md](HARNESS.zh-CN.md)。
