# dsh-ops-superagent

工业视觉与设备运维工单系统（`ops-platform-v3`）专属的 **DSH Superagent** 独立魔改版（纯工单架构，无 GitHub/飞书依赖），优先面向 **Windows** 部署并兼容 Linux/macOS。

> 本仓库基于 MIT 协议分叉自 [`deepseek-ai/dsh-superagent-prototype`](https://github.com/deepseek-ai/dsh-superagent-prototype)（commit `8c32a9dc`），保留上游著作权与许可声明，详见 [LICENSE](LICENSE) 与 [NOTICE](NOTICE)。

## 核心特性

1. **单工单独立 Worker 与目录 1:1 对齐**：每张工单（`WO-...`）拥有专属 DSH Worker 会话与隔离目录（`<stateDir>\work\<folder_key>`，与服务端 `vault/<folder_key>/` 完全同名，例如 `WO-20261212-003__PYCCD__极耳翻折漏检`），通过主控 `bot:resolver` 签发单工单作用域租约（`opsworker_...`），支持多机台共性问题协作。
2. **挂起零驻留（支持数百张在办/挂起工单）**：所有长连接（`/bots/ws` + `/v3/agent/stream` SSE + 活跃租约控制面轮询）全部由宿主 Node.js 进程承载；Worker 回复完毕后立刻退出进入 SQLite 休眠，绝不在后台驻留轮询进程，有新消息、重开或归档时自动按需唤醒。
3. **内置 22 个原生工具（16 个工单协作/Checklist/计划表工具 + 6 个 F2 现场机台只读工具）**：
   - 自动绑定当前工单租约与 `division_version`，内置暂停/停止硬闸门；
   - F2 工具仅允许在生产 HTTPS 通道下执行只读采数/取文件，所有机台返回体自动标记 `_untrusted_diagnostic_data`。
4. **工单结案强制知识总结与脱敏上下文双归档**：
   - 无论工单是否有活跃 Worker、曾被手动停止，或是纯人工处理的工单，进入归档时均由宿主强制调度结案总结模式（`kb_summary`，锁定写操作只允许只读检索与提交总结）；
   - 自动抓取本机 Worker 真实对话记录（`snapshotEvents()` / `sessionController.inspect()`），经密钥正则脱敏后随总结稿一并回传工单归档目录，并在成功后按配置清理临时目录。
5. **完整保留本地对话、Subagent 委派与共享外置 Skill**：
   - 管理员可在 DSH Web 面板点击「打开主控本地对话」，直接指挥主控安装外部 Skill（放入 `<skillsDir>` 后全部 Worker 自动继承）或调用本机已挂载 MCP 工具（采用黑名单裁剪，不拦截第三方 MCP 与 Windows PowerShell）。
6. **D 宿主机原生 Windows Computer Use（仅 Worker 开放 · 唯一工位独占锁 · 官方蓝框动画 + 物理 ESC 介入暂停）**：
   - 基于 DSH `0.3.0-rc.4` 原生挂载 `@deepseek-ai/dsh-computer-use`、`@deepseek-ai/dsh-cua-windows`（自带预编译 `dsh-cua-windows.exe`）与官方视觉反馈插件 **`@deepseek-ai/dsh-cua-animations`**（在被操作窗口上绘制钴蓝色发光边框、虚拟指针与点击波纹，鼠标可穿透，让现场人员一眼知道电脑正在被 Agent 操作）；
   - **全局物理 `ESC` 紧急介入暂停**：仅当有 Worker 占用宿主机桌面时自动挂载底层键盘监听（自动过滤 CUA 自身模拟的 `Escape`，只响应现场人员真实的物理键盘 `ESC`）；按下 `ESC` 后立即中止当前操作、释放残留键鼠与蓝框提示、在工单内发大白话暂停通知并锁定桌面，直到对方在工单内重新 `@` 继续；
   - **Agent 独有电脑免同意放行**：安装 DSH 的 D 宿主机是 Agent 自己独有的专用电脑（多 Worker 共用），已关闭面向个人电脑的 `offerSkill` 交互询问并启用持久化自动放行（`Always allow` + `requireSystemInputApproval: false`），操作本机软件绝不向工单用户弹窗索要同意或键鼠交接（远端现场机台仍归 T/F2 授权通道负责）；
   - **主控 Router 严格禁止**调用任何 Computer Use 工具；
   - **唯一工位限制（`DesktopWorkstationLock`）**：整台 D 宿主机同一时刻仅允许 1 个活跃工单 Worker（及其子智能体）独占桌面工位，其余并发工单调用 `cua_run_code` 时会被明确拦截并提示占用工单号；持有者本轮结束、暂停、停止或销毁时自动释放工位并清理键鼠输入（远端现场机台仍归 F2 通道负责）。
7. **D 宿主机原生浏览器自动化（`@deepseek-ai/dsh-browser-use` + 官方 Playwright MCP · 按会话并发隔离）**：
   - 通过 `dsh-ops-superagent/browser-use` 挂载官方 `@deepseek-ai/dsh-experimental-browser-use-playwright-mcp@0.3.0-rc.4`，为每个会话提供独立隔离的无头 Chromium（`mcp__playwright-mcp__*` 工具集）；
   - **Windows 零额外下载开箱即用**：自动识别本机已安装的 Google Chrome 或 Microsoft Edge（也可通过环境变量 `DSH_OPS_BROWSER_EXECUTABLE` 或 Profile 配置指定 `executablePath` / `mode: attach`）；
   - **免用户同意且多 Worker 可并发**：遵循 Agent 独有专用机原则，无任何弹窗审批，也**不占用桌面 CUA 唯一工位锁**（`kb_summary` 结案只读及暂停/停止态自动禁调）。

## 架构速览

```text
ops-platform-v3 (HTTPS / WSS / SSE)
        │
        ▼
┌──────────────────────────────────────────────────────────┐
│  dsh-ops-superagent (DSH Host Node.js Plugin)            │
│  ├─ OpsApiClient: /bots/ws + /v3/agent/stream + REST     │
│  ├─ OpsWorkOrderController: 确定性派单 / 控制环 / 归档对账 │
│  ├─ WorkerLeaseManager: 单单 opsworker_ 租约签发与续签     │
│  ├─ ContextArchiver: 真实会话脱敏归档 + 临时目录安全清理   │
│  └─ SQLite Store: 工单、增量序号、租约与状态持久化          │
├───────────────────────────┬──────────────────────────────┤
│ Router (主控会话)          │ Worker #1 .. #N (按需唤醒)    │
│ • 本地直接对话             │ • 独立目录 work/<folder_key> │
│ • 安装外置 Skill 到共享目录 │ • 22 个原生 ops_*/f2_* 工具   │
│ • 派发 Subagent           │ • 自动继承共享 Skill & MCP    │
└───────────────────────────┴──────────────────────────────┘
```

## 快速上手（Windows 前台 GUI 启动器 · 无需 cmd）

1. 克隆仓库并安装/构建（首次部署执行一次，或在启动器界面点击「构建插件」）：
   ```powershell
   git clone https://github.com/angrysweetmochi-group/dsh-ops-superagent.git
   cd dsh-ops-superagent
   corepack pnpm install
   corepack pnpm build
   ```
2. **双击仓库根目录的 `DSH工单启动器.vbs`**（全程无 cmd 黑框，首次双击自动调用 Windows 内置 `.NET Framework 4.x` 静默编译原生 GUI 程序 `.artifacts\launcher\DshOpsLauncher.exe` 并立即拉起主窗口）：
   - **完整生命周期管理**：图形化一键「启动 / 重启 / 停止 / 打开 Web 面板 / 初始化 DSH Profile / 一键构建插件 / 创建桌面快捷方式 / Windows 开机自启」；
   - **无 cmd 壳直启 + Windows Job Object**：直接解析 `dsh` 并托管 `node.exe` 子进程，关闭启动器时由系统内核保证无孤儿残留；
   - **自动重启看门狗**：支持崩溃指数退避自动重启、稳定运行自动重置计数、连续异常熔断保护、HTTP 健康检查失联自动重启僵死进程，以及系统托盘常驻守护；
   - **实时彩色日志与快捷目录**：内置实时滚动日志与关键词筛选，一键直达日志文件、`stateDir` 与共享外置 `skillsDir`。
3. 点击启动器右上角 **「打开 Web 面板」**（默认 `http://127.0.0.1:3082`）→ 左侧「工单 Superagent」→「设置 › 来源」，填入工单平台 HTTPS 地址与 `bot:resolver` 主控令牌即可上线！

> 如需在无界面服务器或 CI 中通过命令行控制，仓库同样保留 [scripts/dsh-ops-superagent.ps1](scripts/dsh-ops-superagent.ps1)（Windows）与 [scripts/dsh-ops-superagent](scripts/dsh-ops-superagent)（Linux/macOS）。

## 从旧版升级（v0.2.x → v0.3.0 · DSH `0.3.0-rc.4` + Windows Computer Use）

本次 `v0.3.0` 将底层 DSH 框架由 `0.2.1-alpha.2` 升级至 **`0.3.0-rc.4`**，并原生接入 D 宿主机 Windows Computer Use（仅工单 Worker 可用、唯一工位独占锁、主控 Router 禁用）。**原有 `stateDir`（SQLite 状态库）、共享 `skillsDir` 及 Web 面板已填凭据均可直接保留，无需重新配置。**

按顺序在 Agent 部署机（Windows）执行以下 5 步即可完成升级：

1. **先停止正在运行的服务**：在「DSH 工单智能体前台启动器」中点击 **「■ 停止」**（或命令行执行 `.\scripts\dsh-ops-superagent.ps1 stop -Profile ops-superagent`）。
2. **升级 Node.js 至 `24.22.3+`**（`@deepseek-ai/dsh@0.3.0-rc.4` 官方运行要求 `^24.22.3 || >=26.13.1`）：
   ```powershell
   node -v   # 若低于 v24.22.3，请升级 Node.js 24 LTS 后重开终端：
   winget install --id OpenJS.NodeJS.LTS --exact --accept-source-agreements --accept-package-agreements
   # 升级后重新打开 PowerShell 确认：
   node -v
   corepack enable
   ```
3. **升级全局 DSH CLI 到 `0.3.0-rc.4`**（该版本在 Windows x64 下自带预编译签名 `dsh-cua-windows.exe`，无需手工编译 C#）：
   ```powershell
   npm install -g @deepseek-ai/dsh@0.3.0-rc.4
   dsh --version   # 确认输出 0.3.0-rc.4
   ```
4. **拉取仓库最新代码、安装依赖、构建插件与官方桌面视觉动画层**：
   ```powershell
   cd D:\dsh-ops-superagent
   git pull --ff-only origin main
   corepack pnpm install --frozen-lockfile
   corepack pnpm build
   # 编译官方 @deepseek-ai/dsh-cua-animations 蓝框/虚拟指针动画 exe（需安装 .NET 10+ SDK；未装时 CUA 仍可用但无蓝框动画）：
   corepack pnpm run build:cua-animations
   ```
   > 若部署机尚未安装 `.NET 10+ SDK`，先运行一次 `winget install --id Microsoft.DotNet.SDK.10 --exact`（或 `.NET 11 SDK`），重开终端后再执行 `corepack pnpm run build:cua-animations` 即可。**物理 `ESC` 紧急介入暂停**组件使用 Windows 系统自带 `.NET Framework 4.x`，无需额外安装 SDK，首次触发自动编译缓存。
5. **重新启动并核验**：
   - 双击 `DSH工单启动器.vbs` 点击 **「▶ 启动」**（如需在工单内使用宿主机桌面 Computer Use，请保持部署机 Windows 处于**交互式未锁屏桌面**，不要作为 Session 0 无界面服务运行）。
   - 核对启动器顶部显示绿色 **「● 运行正常」**、工单平台显示主控机器人在线；Worker 操作桌面时可看到钴蓝边框与虚拟指针，随时按物理 **`ESC`** 键即可立刻介入暂停并释放桌面。

> 详细升级注意事项、日常小版本更新与回滚命令见 [docs/002-windows-deploy.md](docs/002-windows-deploy.md#6-升级与回滚)。

## 文档导航

- [SETUP.md](SETUP.md) — 首次接入与上线核验完整步骤
- [docs/001-architecture.md](docs/001-architecture.md) — 系统架构、控制环协议、16 个工具清单与模块索引
- [docs/002-windows-deploy.md](docs/002-windows-deploy.md) — Windows（及 Linux）部署、服务脚本退出码与运维排障
- [docs/003-external-skills.md](docs/003-external-skills.md) — 本地主控对话、Subagent 与共享外置 Skill / MCP 接入指南
- [docs/004-browser-use.md](docs/004-browser-use.md) — 宿主机浏览器工具（Browser Use · Playwright MCP）24 项工具清单、配置与排障手册
- [examples/profile.cordis.patch.yml](examples/profile.cordis.patch.yml) — Profile 配置示例

## 与工单平台（`ops-platform-v3`）兼容说明

- 本项目已直接适配 `ops-platform-v3 v3.1.0` 现网接口契约（`GET /me` + `GET /actors` + `GET /v3/agent/control-state` 三步启动校验、`/bots/ws` 心跳保活、`/v3/agent/dispatch-worker` 单单租约签发、`/v3/archive/overview` 归档兜底补录）。
- 若工单平台尚未应用 `target_run_id` 重开续签补丁，本客户端会在重开时自动降级重建新租约，无需等待平台改动即可投入运行。

## 开发与校验

```powershell
corepack pnpm typecheck   # TypeScript 严格类型检查
corepack pnpm test        # 全量 Vitest 单元与面板集成测试
corepack pnpm build       # 构建 lib/index.js、lib/ops-watch.js、lib/client.js
corepack pnpm check       # 一次性执行 typecheck + test + build
```
