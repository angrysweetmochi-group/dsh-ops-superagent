# dsh-ops-superagent

工业视觉与设备运维工单系统（`ops-platform-v3`）专属的 **DSH Superagent** 独立魔改版（纯工单架构，无 GitHub/飞书依赖），优先面向 **Windows** 部署并兼容 Linux/macOS。

> 本仓库基于 MIT 协议分叉自 [`deepseek-ai/dsh-superagent-prototype`](https://github.com/deepseek-ai/dsh-superagent-prototype)（commit `8c32a9dc`），保留上游著作权与许可声明，详见 [LICENSE](LICENSE) 与 [NOTICE](NOTICE)。

## 核心特性

1. **单工单独立 Worker 与独立工作区**：每张工单（`WO-...`）拥有专属 DSH Worker 会话与隔离目录（`<stateDir>\work\<wo_id>`），通过主控 `bot:resolver` 签发单工单作用域租约（`opsworker_...`），支持多机台共性问题协作。
2. **挂起零驻留（支持数百张在办/挂起工单）**：所有长连接（`/bots/ws` + `/v3/agent/stream` SSE + 活跃租约控制面轮询）全部由宿主 Node.js 进程承载；Worker 回复完毕后立刻退出进入 SQLite 休眠，绝不在后台驻留轮询进程，有新消息、重开或归档时自动按需唤醒。
3. **内置 16 个原生工具（10 个工单工具 + 6 个 F2 现场机台只读工具）**：
   - 自动绑定当前工单租约与 `division_version`，内置暂停/停止硬闸门；
   - F2 工具仅允许在生产 HTTPS 通道下执行只读采数/取文件，所有机台返回体自动标记 `_untrusted_diagnostic_data`。
4. **工单结案强制知识总结与脱敏上下文双归档**：
   - 无论工单是否有活跃 Worker、曾被手动停止，或是纯人工处理的工单，进入归档时均由宿主强制调度结案总结模式（`kb_summary`，锁定写操作只允许只读检索与提交总结）；
   - 自动抓取本机 Worker 真实对话记录（`snapshotEvents()` / `sessionController.inspect()`），经密钥正则脱敏后随总结稿一并回传工单归档目录，并在成功后按配置清理临时目录。
5. **完整保留本地对话、Subagent 委派与共享外置 Skill**：
   - 管理员可在 DSH Web 面板点击「打开主控本地对话」，直接指挥主控安装外部 Skill（放入 `<skillsDir>` 后全部 Worker 自动继承）或调用本机已挂载 MCP 工具（采用黑名单裁剪，不拦截第三方 MCP 与 Windows PowerShell）。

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
│ • 本地直接对话             │ • 独立目录 work/<wo_id>       │
│ • 安装外置 Skill 到共享目录 │ • 16 个原生 ops_*/f2_* 工具   │
│ • 派发 Subagent           │ • 自动继承共享 Skill & MCP    │
└───────────────────────────┴──────────────────────────────┘
```

## 快速上手（Windows）

```powershell
# 1. 从内部 Git 组织克隆并安装依赖、构建产物
git clone <your-git-org>/dsh-ops-superagent.git
cd dsh-ops-superagent
corepack pnpm install
corepack pnpm check

# 2. 初始化目录与 DSH Profile（默认 Profile: ops-superagent，端口 3082）
.\scripts\dsh-ops-superagent.ps1 install -StateDir D:\dsh-ops-state

# 3. 启动服务
.\scripts\dsh-ops-superagent.ps1 start

# 4. 打开浏览器访问 http://127.0.0.1:3082 -> 左侧「工单 Superagent」-> 设置 › 来源
#    填入工单平台 HTTPS 地址与 bot:resolver 主控令牌即可上线！
```

## 文档导航

- [SETUP.md](SETUP.md) — 首次接入与上线核验完整步骤
- [docs/001-architecture.md](docs/001-architecture.md) — 系统架构、控制环协议、16 个工具清单与模块索引
- [docs/002-windows-deploy.md](docs/002-windows-deploy.md) — Windows（及 Linux）部署、服务脚本退出码与运维排障
- [docs/003-external-skills.md](docs/003-external-skills.md) — 本地主控对话、Subagent 与共享外置 Skill / MCP 接入指南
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
