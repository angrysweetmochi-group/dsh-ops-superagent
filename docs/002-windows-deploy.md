# 002 Windows（及 Linux）部署与运维手册

本文档面向分析主机管理员，说明 `dsh-ops-superagent` 在 Windows 生产机上的安装、启停、升级、日志排查与守护配置。架构原理见 [001-architecture.md](001-architecture.md)。

## 1. 目录规划建议（Windows）

| 目录 | 建议路径 | 说明 |
|---|---|---|
| 代码仓库 | `D:\dsh-ops-superagent` | 通过 `git pull` + `corepack pnpm build` 更新 |
| 运行状态根目录（`stateDir`） | `D:\dsh-ops-state` | 存放 SQLite 库、脱敏本地备份与各工单临时目录 `work\<folder_key>`（与服务端工单目录同名） |
| 共享外置 Skill 目录（`skillsDir`） | `D:\dsh-ops-state\skills` | 管理员在主控本地对话安装的 Skill 存放目录，全部 Worker 自动加载 |
| DSH Profile 配置 | `%USERPROFILE%\.dsh\profiles\ops-superagent\cordis.patch.yml` | 参考 [../examples/profile.cordis.patch.yml](../examples/profile.cordis.patch.yml) |

## 2. Windows 前台 GUI 启动器（首选 · 无 cmd 窗口）

仓库内置原生 Windows 前台图形启动器（源码位于 `launcher/windows/*.cs`，入口为仓库根目录的 `DSH工单启动器.vbs`），基于系统自带 `.NET Framework 4.x` 运行，无需安装 Electron/Python 等额外体积依赖：

- **双击启动**：直接双击 `DSH工单启动器.vbs`，首次自动静默编译 `.artifacts\launcher\DshOpsLauncher.exe` 并显示前台管理窗口（全程无 `cmd.exe` 黑框）；
- **单实例防重**：重复双击会自动唤醒已有窗口，并检测目标端口是否已有运行中实例；
- **无 cmd 壳托管 + Job Object 防孤儿**：自动解析 `dsh.cmd`/`dsh.ps1` 直接拉起 `node.exe` 子进程并绑定 Windows Job Object（`KILL_ON_JOB_CLOSE`），启动器退出时由内核确保子进程树全部干净回收；
- **全生命周期自动守护**：
  - **崩溃自动重启**：异常退出后按指数退避（默认 `3s -> 6s -> 12s -> ... -> 60s`）自动拉起；持续健康运行满 60 秒后自动重置连续异常计数；超过连续异常上限（默认 8 次）触发熔断防止刷屏并支持一键重置重启；
  - **健康检查失联自愈**：定期直连 `http://127.0.0.1:<port>/orchestrator/api/state`（禁用系统代理避免 WPAD 延迟），超过宽限期连续失联或 `runtime` 报错达到阈值时自动强杀僵死进程并重启；
  - **手动停机尊重**：点击「停止」写入 `manually-stopped` 标记并暂停自动重启；
  - **托盘常驻与开机自启**：关闭窗口默认最小化到右下角系统托盘（右键可启停/打开 Web 面板/完全退出），并可在「配置与生命周期管理」页一键创建桌面快捷方式与当前用户开机自启（写入 `HKCU\...\Run`，无需管理员权限）。

> 如需手动单独构建可执行文件或生成桌面快捷方式，也可执行：`.\launcher\windows\build-launcher.ps1 -CreateShortcut -Launch`。

## 3. PowerShell CLI 服务脚本（无界面服务器 / 计划任务可选）

若在无桌面会话的 Windows Server 上需要脚本化运维，仍可使用 `scripts/dsh-ops-superagent.ps1`：

```powershell
# 初始化目录与 DSH Profile（首次安装）
.\scripts\dsh-ops-superagent.ps1 install -Profile ops-superagent -StateDir D:\dsh-ops-state -Port 3082

# 启动后台服务并等待健康检查就绪
.\scripts\dsh-ops-superagent.ps1 start -Profile ops-superagent

# 查看 JSON 状态与退出码
.\scripts\dsh-ops-superagent.ps1 status -Profile ops-superagent

# 查看最新 100 行运行日志
.\scripts\dsh-ops-superagent.ps1 logs -Profile ops-superagent -Tail 100

# 优雅停止（会写入 manually-stopped 标记，防止计划任务自动拉起）
.\scripts\dsh-ops-superagent.ps1 stop -Profile ops-superagent

# 重启服务（清掉 manually-stopped 标记）
.\scripts\dsh-ops-superagent.ps1 restart -Profile ops-superagent
```

### 退出码约定（可用于监控与计划任务巡检）

| 退出码 | 含义 | 处理建议 |
|---|---|---|
| `0` | 运行正常（`runtime` 就绪、无待配项、无来源报错） | 无需人工干预 |
| `1` | 进程已停、多实例冲突、接口不可达或 `runtime` 自身报错 | 检查日志并执行 `restart` |
| `2` | 主进程存活，但子组件（如 `ops-ws` 或 `ops-sse`）断线异常 | 检查网络、TLS 证书或工单平台服务状态 |
| `3` | 主进程存活，等待在 Web 面板完成初始配置（如未填令牌） | 打开 `http://127.0.0.1:3082` 完成「设置 › 来源」配置 |

## 4. 内网自签名 HTTPS 证书说明

如果工单平台使用内网自签名证书，请将内部 CA 根证书加入 Windows 信任根存储，或在「DSH 工单智能体前台启动器 → 配置与生命周期管理 → 内网 CA 证书 (可选)」中选择证书文件（会自动注入 `NODE_EXTRA_CA_CERTS`）。为保障生产通道与大模型 API 传输安全，插件不会全局禁用 TLS 证书校验。

## 5. 无界面计划任务巡检（可选）

可在「任务计划程序」创建每 5 分钟运行一次的巡检命令（自动尊重 `stop` 留下的手动停机标记）：

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "D:\dsh-ops-superagent\scripts\dsh-ops-superagent.ps1" start -Profile ops-superagent -RespectStop
```

## 6. 升级与回滚

### 6.1 跨大版本升级：v0.2.x（DSH `0.2.1-alpha.2`）→ v0.3.0（DSH `0.3.0-rc.4` + Windows Computer Use）

> **数据兼容性**：升级过程不会清空 `D:\dsh-ops-state\orchestrator.sqlite`、`D:\dsh-ops-state\skills` 或 `%USERPROFILE%\.dsh\profiles\ops-superagent\cordis.patch.yml`，原有工单记录、令牌配置与外置 Skill 全部保留。建议升级前顺手备份 `D:\dsh-ops-state\orchestrator.sqlite` 以便随时回滚。

1. **停止当前服务**
   - 在「DSH 工单智能体前台启动器」点击 **「■ 停止」**（若最小化在托盘，右键托盘图标选「显示主窗口」或「退出启动器」）；
   - 或命令行执行：
     ```powershell
     .\scripts\dsh-ops-superagent.ps1 stop -Profile ops-superagent
     ```
2. **检查并升级 Node.js（关键）**
   - `@deepseek-ai/dsh@0.3.0-rc.4` 官方要求 **`Node.js ^24.22.3`（或 `>=26.13.1`）**。
   - 在 PowerShell 中执行 `node -v`；若仍为 Node 22.x，请升级至 Node 24 LTS（可使用 `winget` 或官方 `.msi` 安装包）：
     ```powershell
     winget install --id OpenJS.NodeJS.LTS --exact --accept-source-agreements --accept-package-agreements
     ```
   - **升级 Node.js 后必须重新打开 PowerShell 窗口**，并确认：
     ```powershell
     node -v          # 应 >= v24.22.3
     corepack enable
     ```
3. **升级全局 DSH CLI 到 `0.3.0-rc.4`**
   ```powershell
   npm install -g @deepseek-ai/dsh@0.3.0-rc.4
   dsh --version      # 应显示 0.3.0-rc.4
   ```
   - `@deepseek-ai/dsh@0.3.0-rc.4` 在 Windows x64 上会自动附带预编译签名的 `@deepseek-ai/dsh-cua-windows`（`native/bin/win-x64/dsh-cua-windows.exe`），无需手工编译 C#。
4. **拉取最新代码、同步依赖并构建插件与官方桌面动画覆盖层**
   ```powershell
   cd D:\dsh-ops-superagent
   git pull --ff-only origin main
   corepack pnpm install --frozen-lockfile
   corepack pnpm build
   # 编译官方 @deepseek-ai/dsh-cua-animations 原生窗口蓝框与虚拟指针动画 exe（仅首次或升级后执行一次）：
   corepack pnpm run build:cua-animations
   ```
   - `build:cua-animations` 需在 Windows 上安装 `.NET 10+ SDK`（如 `winget install --id Microsoft.DotNet.SDK.10 --exact`，编译目标为系统内置 `.NET Framework 4.8`）。若暂未安装 `.NET 10+ SDK`，CUA 功能本身不受影响，仅不显示蓝框与虚拟指针动画。
   - 物理 **`ESC` 紧急介入暂停** 监听程序采用 Windows 系统自带 `.NET Framework 4.x` (`csc.exe`) 自动编译并缓存在 `<stateDir>\bin\`，**无需额外安装 SDK**。
   - **浏览器自动化（Playwright MCP）**随 `corepack pnpm install --frozen-lockfile` 与 `corepack pnpm build` 一并就绪，默认自动调用本机已安装的 Chrome 或 Microsoft Edge（免下载独立浏览器内核）；如需指定浏览器路径可设置环境变量 `DSH_OPS_BROWSER_EXECUTABLE`，或直接在 Profile `cordis.patch.yml` 对 `dsh-ops-superagent-browser-playwright` 覆盖 `executablePath` / `headless` / `mode: attach`。
   - 如需在升级前先做本地自检，可运行 `corepack pnpm check`（执行 `tsc --noEmit` + 全量单测 + 构建）。
   - 如果此前更换过仓库路径或升级 Node 后全局 `dsh` profile 需重新关联插件，可执行一次：
     ```powershell
     dsh plugin --profile ops-superagent add link:D:\dsh-ops-superagent
     ```
5. **重启并验收（含 Computer Use 蓝框提示与物理 ESC 暂停）**
   - 双击 `DSH工单启动器.vbs` 点击 **「▶ 启动」**；
   - 核对启动器徽章为绿色 **「● 运行正常」**，`http://127.0.0.1:3082` 面板内「工单 Superagent → 运行态与组件健康」无报错；
   - **Windows Computer Use 注意事项**：
     - 部署机需保持 **交互式已登录、未锁屏的 Windows 桌面**（不可作为 Session 0 后台服务运行，锁屏后截屏与前台输入会不可用）；
     - 操作期间目标窗口会出现**官方钴蓝色发光边框与虚拟指针/点击波纹**，让现场人员明确知道电脑正在被 Agent 操作；
     - **随时按物理 `ESC` 键介入暂停**：宿主仅在 Worker 占用桌面期间挂载底层键盘监听（自动忽略 CUA 自身发出的模拟 `Escape` 按键）；现场人员按下物理 `ESC` 会立刻中止本轮操作、清理残留键鼠输入与蓝框提示、在工单中播报暂停通知并锁定桌面工位，直到人员确认桌面并在工单内重新 `@` 指令后恢复；
     - 宿主机 Computer Use（`cua_run_code`）仅向工单 Worker 按 **「唯一工位限制」** 开放（同一时刻仅允许 1 张工单占用宿主机桌面），主控 Router 会话与 `kb_summary` 结案总结模式均严格禁用；
     - 远端现场机台诊断仍由 F2 机台通道负责，与本机 Computer Use 互不混淆。

### 6.2 日常同大版本小升级（已在 DSH `0.3.0-rc.4` 上）

在前台启动器点击 **「■ 停止」** 后拉取更新并重建（也可直接在启动器点击 **「构建插件 (pnpm build)」** 后点击 **「▶ 启动」**）：

```powershell
cd D:\dsh-ops-superagent
git pull --ff-only origin main
corepack pnpm install --frozen-lockfile
corepack pnpm build
```

### 6.3 异常回滚（退回 v0.2.x / DSH `0.2.1-alpha.2`）

如部署机遇到意外兼容问题需要立即退回升级前版本：

```powershell
# 1. 先停止前台启动器
.\scripts\dsh-ops-superagent.ps1 stop -Profile ops-superagent

# 2. 退回升级前提交（例如 v0.2.x 最后一个提交 14786aa）
cd D:\dsh-ops-superagent
git checkout 14786aa
corepack pnpm install --frozen-lockfile
corepack pnpm build

# 3. 退回全局 DSH CLI
npm install -g @deepseek-ai/dsh@0.2.1-alpha.2

# 4. 重新启动前台启动器
```

## 7. Linux / macOS 部署

Linux/macOS 主机使用同协议的 POSIX 脚本 `scripts/dsh-ops-superagent`（依赖 `python3`、`tmux` 与 `dsh`）：

```bash
./scripts/dsh-ops-superagent start --profile ops-superagent --url http://127.0.0.1:3082
./scripts/dsh-ops-superagent status --profile ops-superagent
```
