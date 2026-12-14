# 002 Windows（及 Linux）部署与运维手册

本文档面向分析主机管理员，说明 `dsh-ops-superagent` 在 Windows 生产机上的安装、启停、升级、日志排查与守护配置。架构原理见 [001-architecture.md](001-architecture.md)。

## 1. 目录规划建议（Windows）

| 目录 | 建议路径 | 说明 |
|---|---|---|
| 代码仓库 | `D:\dsh-ops-superagent` | 通过 `git pull` + `corepack pnpm build` 更新 |
| 运行状态根目录（`stateDir`） | `D:\dsh-ops-state` | 存放 SQLite 库、脱敏本地备份与各工单临时目录 `work\<wo_id>` |
| 共享外置 Skill 目录（`skillsDir`） | `D:\dsh-ops-state\skills` | 管理员在主控本地对话安装的 Skill 存放目录，全部 Worker 自动加载 |
| DSH Profile 配置 | `%USERPROFILE%\.dsh\profiles\ops-superagent\cordis.patch.yml` | 参考 [../examples/profile.cordis.patch.yml](../examples/profile.cordis.patch.yml) |

## 2. PowerShell 服务管理脚本用法

仓库内置 Windows PowerShell 5.1+ / 7+ 兼容脚本 `scripts/dsh-ops-superagent.ps1`：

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

## 3. 内网自签名 HTTPS 证书说明

如果工单平台（如 `https://110.42.211.132:8080/machine-hub/v2`）使用内网自签名证书，建议优先将内部 CA 根证书加入 Windows 信任根存储或通过环境变量 `NODE_EXTRA_CA_CERTS` 指定 CA 文件。仅在受控内网临时联调时，才可在高级配置中关闭 TLS 严格校验。

## 4. 开机自启与无人值守巡检（Windows 计划任务）

可在「任务计划程序」创建每 5 分钟运行一次的巡检命令（自动尊重 `stop` 留下的手动停机标记）：

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "D:\dsh-ops-superagent\scripts\dsh-ops-superagent.ps1" start -Profile ops-superagent -RespectStop
```

## 5. 升级与回滚

```powershell
.\scripts\dsh-ops-superagent.ps1 stop
git pull --ff-only
corepack pnpm install --frozen-lockfile
corepack pnpm build
.\scripts\dsh-ops-superagent.ps1 start
```

## 6. Linux / macOS 部署

Linux/macOS 主机使用同协议的 POSIX 脚本 `scripts/dsh-ops-superagent`（依赖 `python3`、`tmux` 与 `dsh`）：

```bash
./scripts/dsh-ops-superagent start --profile ops-superagent --url http://127.0.0.1:3082
./scripts/dsh-ops-superagent status --profile ops-superagent
```
