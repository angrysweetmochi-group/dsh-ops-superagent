# 首次接入与上线指南（SETUP）

本文档用于将 `dsh-ops-superagent` 从内部 Git 组织部署到 Windows 分析机（如 `AG-07`）并完成上线验证。

## 前置条件

1. **Node.js >= 22.19**（内置原生 `fetch`、`WebSocket` 与 `node:sqlite`）及 `corepack`（`pnpm 11.x`）。
2. **DSH CLI（`dsh`）** 已安装并加入系统 `PATH`，且已完成大模型 Provider 凭据配置。
3. **工单平台主控机器人令牌**：在 `ops-platform-v3` 管理员页面签发 `bot:resolver`（DSH SuperAgent 主控智能体）令牌，确保其账号状态为 `enabled = true` 且 `publish_status = published`。
   - 切勿使用分流建单机器人（`bot:triage`）或单工单临时令牌（`opsworker_*`）。
   - 生产模式（`envScope = prod`）强制要求工单平台地址以 `https://` 开头。

## 第一步：拉取代码并构建校验

```powershell
git clone <your-git-org>/dsh-ops-superagent.git
cd dsh-ops-superagent
corepack pnpm install
corepack pnpm check
```

确认输出 `tsc --noEmit` 零错误、全部 Vitest 用例通过，且 `lib/` 下生成 `index.js`、`ops-watch.js` 与 `client.js`。

## 第二步：初始化 DSH Profile 与目录

```powershell
.\scripts\dsh-ops-superagent.ps1 install `
  -Profile ops-superagent `
  -StateDir D:\dsh-ops-state `
  -SkillsDir D:\dsh-ops-state\skills `
  -Port 3082
```

该命令会自动完成：
1. 创建 `D:\dsh-ops-state`、`D:\dsh-ops-state\work` 与 `D:\dsh-ops-state\skills`；
2. 在 `%USERPROFILE%\.dsh\profiles\ops-superagent\cordis.patch.yml` 写入配置（模板见 [examples/profile.cordis.patch.yml](examples/profile.cordis.patch.yml)）；
3. 执行 `dsh plugin --profile ops-superagent add link:<仓库路径>` 注册插件。

## 第三步：启动服务并配置工单平台连接

```powershell
.\scripts\dsh-ops-superagent.ps1 start -Profile ops-superagent
```

首次启动因尚未填写主控令牌，`status` 返回退出码 `3`（等待初始配置）属正常现象。

1. 打开浏览器访问 `http://127.0.0.1:3082`，点击左侧栏 **「工单 Superagent」**；
2. 进入 **「设置 › 来源」**，在 **工单协作平台 (ops-platform-v3)** 卡片中填写：
   - **工单平台地址 (HTTPS)**：例如 `https://<ops-host>:8080/machine-hub/v2`
   - **主控机器人令牌 (bot:resolver)**：粘贴管理员签发的主控令牌（保存后界面自动脱敏为 `opsbot_...xxxx`，再次修改其他开关时留空或保持掩码不会丢失原令牌）
   - **运行环境**：生产填 `prod`，测试隔离填 `demo`
   - **本机分析主机名**：例如 `AG-07`
   - **默认自动接开放池新工单**：默认开启（关闭后仅响应受邀工单与结案总结）
3. 点击 **保存**，服务会自动完成三步启动校验（`/me` → `/actors` → `/v3/agent/control-state`）并重启生效。

## 第四步：上线核验清单

执行状态检查：

```powershell
.\scripts\dsh-ops-superagent.ps1 status -Profile ops-superagent
```

预期返回退出码 `0`，且 JSON 输出中 `health` 满足：
- `runtime`: `ready`
- `ops-ws`: `ready`（工单平台端显示 `bot:resolver` 绿灯在线）
- `ops-sse`: `ready`
- `setup`: `null`

进一步阅读：
- 详细部署参数与开机自启：[docs/002-windows-deploy.md](docs/002-windows-deploy.md)
- 本地对话与安装外置 Skill：[docs/003-external-skills.md](docs/003-external-skills.md)
- 完整架构与协议细节：[docs/001-architecture.md](docs/001-architecture.md)
