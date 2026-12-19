# 首次接入与上线指南（SETUP）

本文档用于将 `dsh-ops-superagent` 从内部 Git 组织部署到 Windows 分析机（如 `AG-07`）并完成上线验证。

## 前置条件

1. **Node.js `^24.22.3`（或 `>=26.13.1`）**（`@deepseek-ai/dsh@0.3.0-rc.4` 官方运行要求；本仓库开发/构建向下兼容 Node 22.19+）及 `corepack`（`pnpm 11.x`）。
2. **DSH CLI（`@deepseek-ai/dsh@0.3.0-rc.4` 及以上）** 已安装并加入系统 `PATH`，且已完成大模型 Provider 凭据配置。
   - 升级命令示例：`npm install -g @deepseek-ai/dsh@0.3.0-rc.4`
   - 若启用 **D 宿主机原生 Windows Computer Use**（`cua_run_code`）：`@deepseek-ai/dsh-cua-windows@0.3.0-rc.4` 已内置预编译签名版 `native/bin/win-x64/dsh-cua-windows.exe`（无需额外编译 C#）；如需启用**官方窗口钴蓝发光边框与虚拟指针动画**（`@deepseek-ai/dsh-cua-animations`），请在装有 `.NET 10+ SDK` 的 Windows 机器上执行一次 `corepack pnpm run build:cua-animations`；**物理 `ESC` 紧急介入暂停**利用 Windows 内置 `.NET Framework 4.x` 自动就绪。部署机是 Agent 独有专用分析电脑（多 Worker 共用），已配置免用户同意/免键鼠交接自动放行（`offerSkill: false` + 持久化应用授权），仅需保持 **Windows 桌面处于交互式未锁屏状态**（不可作为 Session 0 无界面服务运行）。该能力默认仅向工单 Worker 按「唯一工位限制」开放，主控 Router 会话严格禁用。
   - **D 宿主机浏览器自动化（Playwright MCP）**：已随本包默认挂载 `@deepseek-ai/dsh-browser-use` + `dsh-ops-superagent/browser-use`（底层调用官方 `@deepseek-ai/dsh-experimental-browser-use-playwright-mcp@0.3.0-rc.4`），默认以每会话独立无头模式运行，自动检测本机已安装的 Chrome 或 Edge（无需额外下载 Chromium，也支持设置环境变量 `DSH_OPS_BROWSER_EXECUTABLE` 自定义路径）。不占用桌面 CUA 唯一工位锁，多 Worker 可并发浏览网页。
3. **工单平台主控机器人令牌**：在 `ops-platform-v3` 管理员页面签发 `bot:resolver`（DSH SuperAgent 主控智能体）令牌，确保其账号状态为 `enabled = true` 且 `publish_status = published`。
   - 切勿使用分流建单机器人（`bot:triage`）或单工单临时令牌（`opsworker_*`）。
   - 生产模式（`envScope = prod`）强制要求工单平台地址以 `https://` 开头。

## 第一步：拉取代码并构建校验

```powershell
git clone https://github.com/angrysweetmochi-group/dsh-ops-superagent.git
cd dsh-ops-superagent
corepack pnpm install
corepack pnpm check
```

确认输出 `tsc --noEmit` 零错误、全部 Vitest 用例通过，且 `lib/` 下生成 `index.js`、`ops-watch.js` 与 `client.js`。

## 第二步：双击启动「DSH 工单智能体前台启动器」（推荐，无需 cmd）

直接双击仓库根目录下的 **`DSH工单启动器.vbs`**（或运行 `.\launcher\windows\build-launcher.ps1 -CreateShortcut -Launch` 生成桌面快捷方式）：

1. 首次双击会自动利用 Windows 内置 `.NET Framework 4.x` 在 1~2 秒内静默生成原生桌面程序 `.artifacts\launcher\DshOpsLauncher.exe` 并打开前台 UI 窗口（全程无 `cmd.exe` 黑框）；
2. 启动器首次打开会自动在 `%USERPROFILE%\.dsh\profiles\ops-superagent\cordis.patch.yml` 初始化默认 Profile（`StateDir = D:\dsh-ops-state`、`SkillsDir = D:\dsh-ops-state\skills`、`Port = 3082`），也可切到 **「配置与生命周期管理」** 标签页修改路径、配置内网 CA 证书、点击 **「初始化 DSH Profile」**、**「创建桌面快捷方式」** 及勾选 **「Windows 登录时自动运行本启动器」**；
3. 若尚未向 DSH 注册插件链接，首次可先执行一次 `dsh plugin --profile ops-superagent add link:<仓库路径>`（或运行 `.\scripts\dsh-ops-superagent.ps1 install` 自动注册）。

## 第三步：在启动器中启动服务并配置工单平台连接

在启动器顶部点击 **「▶ 启动」**（默认开启启动器时自动拉起），启动器会自动绕过 `cmd` 壳直启 `node.exe` 并持续守护：

- 首次启动因尚未填写主控令牌，启动器状态徽章会显示 **「● 待完成 Web 配置」** 并弹出操作横幅，属正常现象；
- 点击 **「打开 Web 面板」**（`http://127.0.0.1:3082`），进入左侧栏 **「工单 Superagent」 → 「设置 › 来源」**，在 **工单协作平台 (ops-platform-v3)** 卡片中填写：
   - **工单平台地址 (HTTPS)**：例如 `https://<ops-host>:8080/machine-hub/v2`
   - **主控机器人令牌 (bot:resolver)**：粘贴管理员签发的主控令牌（保存后界面自动脱敏为 `opsbot_...xxxx`，再次修改其他开关时留空或保持掩码不会丢失原令牌）
   - **运行环境**：生产填 `prod`，测试隔离填 `demo`
   - **本机分析主机名**：例如 `AG-07`
   - **默认自动接开放池新工单**：默认开启（关闭后仅响应受邀工单与结案总结）
- 点击 **保存**，服务会自动完成三步启动校验（`/me` → `/actors` → `/v3/agent/control-state`）并重启生效。

## 第四步：上线核验清单

回到 **DSH 工单智能体前台启动器** 主界面，核对顶部徽章与 4 张监控卡片：

- 状态徽章为绿色 **「● 运行正常」**；
- `运行态与组件健康` 显示 `runtime: ready` 且全部已注册组件正常（`ops-ws` / `ops-sse` 无报错，工单平台端显示 `bot:resolver` 绿灯在线）；
- 点击关闭按钮（×）会最小化到右下角系统托盘持续守护（崩溃/失联均会自动退避重启），如需彻底退出请右键托盘图标选择 **「退出启动器（并停止服务）」**。

> 如需无界面 CLI 巡检，仍可使用 `.\scripts\dsh-ops-superagent.ps1 status -Profile ops-superagent`（退出码 `0` 表示就绪）。

进一步阅读：
- 详细部署参数与开机自启：[docs/002-windows-deploy.md](docs/002-windows-deploy.md)
- 本地对话与安装外置 Skill：[docs/003-external-skills.md](docs/003-external-skills.md)
- 宿主机浏览器工具手册：[docs/004-browser-use.md](docs/004-browser-use.md)
- 完整架构与协议细节：[docs/001-architecture.md](docs/001-architecture.md)
