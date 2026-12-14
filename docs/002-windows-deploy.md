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

在前台启动器点击 **「■ 停止」** 后拉取更新并重建（也可直接在启动器点击 **「构建插件 (pnpm build)」** 后点击 **「▶ 启动」**）：

```powershell
git pull --ff-only
corepack pnpm install --frozen-lockfile
corepack pnpm build
```

## 7. Linux / macOS 部署

Linux/macOS 主机使用同协议的 POSIX 脚本 `scripts/dsh-ops-superagent`（依赖 `python3`、`tmux` 与 `dsh`）：

```bash
./scripts/dsh-ops-superagent start --profile ops-superagent --url http://127.0.0.1:3082
./scripts/dsh-ops-superagent status --profile ops-superagent
```
