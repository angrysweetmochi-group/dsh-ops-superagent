# 001 系统架构与协议说明

本文档说明 `dsh-ops-superagent` 的核心架构、单工单多实例派驻租约生命周期（统一 Agent 与二级 MCP v1.1）、30 个内置工具分层与代码模块布局。

## 1. 总体分层

`dsh-ops-superagent` 运行在 DSH（DeepSeek Shell）宿主插件体系内，通过 `cordis.patch.yml` 注册两个插件（`dsh-ops-superagent` 与 `dsh-ops-superagent-ops`）以及两个会话 Preset（`dsh-ops-superagent-router` 与 `dsh-ops-superagent-worker`）：

- **宿主控制面（Host Node.js，常驻零 AI 消耗）**：
  - `OpsApiClient`（`src/ops/client.ts`）：基于 Node 22 原生 `fetch` 与 `WebSocket`，负责三步身份校验、`/bots/ws` 绿灯保活与断线重播、`/v3/agent/stream` SSE 监听、租约鉴权 Agent MCP 通道（`POST /v3/work-orders/{wo_id}/runs/{run_id}/agent-mcp`）以及全部工单/F2 REST 接口。
  - `WorkerMcpSessionManager`（`src/ops/worker-mcp.ts`）：按复合实例键隔离管理每实例的本地任务待办队列（游标推进前落盘）、`get_task -> claim_task -> get_context -> finish_task` 生命周期、`order/machine/market` 动态目录缓存与即时失效、保留工具名与 `forms` 过滤，以及副作用 `operation_id` 追踪与未知结果只查 `lookup_operation`。
  - `OpsWorkOrderController`（`src/sources/ops.ts`）：统一驱动受邀入场、同单多实例（`W1`/`W2`）独立路由、开放工单池自动派单、审批续办与早到/重到去重、断线先同步控制态后补拉游标、控制指令处理（暂停/停止/重开/挂起）以及结案归档强总结。
  - `WorkerLeaseManager`（`src/ops/leases.ts`）：在 SQLite `KV.ops` 中按复合键 `(envScope, woId, actorId, instanceId)` 持久化租约与 `ticket -> instance` 反向索引，核对 `binding/run/lease` 代次，缺失绑定标 `pending_binding` 不自行合成 `instance_id`，并提供防冲突的旧缓存安全迁移。
  - `ContextArchiver`（`src/ops/context-archive.ts`）：提取真实会话事件流（优先活跃会话 `snapshotEvents()`，休眠会话回退 `sessionController.inspect()`），执行敏感凭据脱敏（剥离 `opsbot_*`、`opsworker_*`、`Bearer`、`X-Bot-Token` 与私钥段），归档并安全清理 `<stateDir>/work/<folder_key>`。
- **确定性核心引擎（`src/core/*`）**：
  - 通过 `Engine.dispatchDirect`、`Engine.deliverDirect` 与 `Engine.wakeForSummary` 绕过开放 IM 猜意图评估，确保受邀工单、开放池抢单与结案归档总结 100% 确定性派发到对应工单的唯一 Ticket 与 Worker。
- **会话执行层（`src/app/sessions.ts` & `src/executor/dsh.ts`）**：
  - 每个 Worker 运行在独立的 `<stateDir>/work/<folder_key>` 工作目录（与服务端 `vault/<folder_key>/` 严格同名）；
  - 工具权限采用 **黑名单裁剪（`restrict({ deny })`）**，仅拦截与自动化执行冲突的交互/自管工具（`ask_user`、`plugin_manager`、`schedule` 等），完整透传 Windows `pwsh`、外部挂载 MCP 工具与 `<skillsDir>` 共享外置 Skill。
- **D 宿主机桌面 Computer Use 设计原则（Agent 独有电脑 · 长期架构约束）**：
  - **宿主机归属前提**：部署 `dsh-ops-superagent` 的 Windows 宿主机是 **Agent 自己独有的专用分析电脑**（由多个工单 Worker 轮流共用），**不是**现场操作员或客户的个人电脑；
  - **免用户同意 / 零弹窗放行**：D 宿主机本机 CUA 及本地工具**不得设计成向工单用户索取电脑操作同意或键鼠交接确认**。`cordis.patch.yml` 关闭上游个人电脑导向的 `offerSkill`（`offerSkill: false`）并禁用系统输入审批（`blockSystemInput: false` / `requireSystemInputApproval: false`）；`approveWorkerCuaQuestions`（`src/app/desktop-slot.ts`）对持有工位的 Worker 自动以持久化 `'Always allow'`（及 `cua-first-use` 静默确认）放行，使所有工单 Worker 及其子智能体零阻碍复用本机软件；
  - **多 Worker 并发隔离与人工兜底**：多工单共享同一宿主机桌面通过 `DesktopWorkstationLock`（唯一工位限制，同一时刻仅 1 个活跃 Worker 及其子智能体持有）防键鼠/焦点冲突；主控 Router 与 `kb_summary`/暂停/停止态严禁调用 CUA；操作期间由 `@deepseek-ai/dsh-cua-animations` 展示官方蓝框与虚拟指针，并由 `DesktopEscMonitor`（`src/app/desktop-esc-monitor.ts`）提供物理 `ESC` 键一键紧急介入暂停；
  - **边界区分**：仅访问**远端现场机台**（通过 Agent 中心 T 与 F2 通道）才保留工单机台授权审批。
- **D 宿主机浏览器自动化（`dsh-ops-superagent/browser-use` · 官方 Playwright MCP）**：
  - 通过 `@deepseek-ai/dsh-browser-use` 与薄封装 `dsh-ops-superagent/browser-use`（`src/browser-use.ts`）挂载官方 `@deepseek-ai/dsh-experimental-browser-use-playwright-mcp`（`@playwright/mcp`），默认 `mode: launch` + `headless: true`（按 Session 独立隔离 Chromium，会话销毁自动释放）；
  - 启动时自动探测本机已安装的 Google Chrome / Microsoft Edge（亦支持通过 `DSH_OPS_BROWSER_EXECUTABLE` 或 Profile `executablePath` 覆盖，若均不存在则回退 Playwright 自带 Chromium），Windows 机台零额外下载开箱即用；
  - 遵循 Agent 独有电脑原则，零用户同意弹窗且**不占用桌面 CUA 唯一工位锁**，多个工单 Worker 可并发浏览网页；仅在 `kb_summary` 结案总结或 `paused`/`stopped`/`revoked` 态下禁止调用。

## 2. 控制状态机与挂起零驻留

| 平台指令 / 事件 | 宿主行为 | Worker 行为 |
|---|---|---|
| `agent.invited` / 开放池新单 | 跳过平台级 BUG 单（`source_app=平台BUG反馈箱` / `bug_dispatch:`）；签发 `opsworker_...`（`#W1`）并立即发 `working` 心跳；入单后仅投递轻量先问后做提示，回合结束 `handleWorkerIdle` 1 秒内切回蓝色 `standby` / `waiting_reply` 待命心跳（后续每 45 秒保活） | 轻量读 `ops_get_work_order(after_seq=0)`，缺信息则简短提问并提示「回复时 `@我`」，立刻 `waiting` 休眠，不擅自下载大文件或跑 F2 |
| 严格 `@` 触发（`agent.mentioned` SSE + 15s 轮询 `msg.mentions` 双路去重） | 普通对话推进 `lastSeqByWo` 但**绝不唤醒**；仅当 `mentions` 命中当前活跃 Worker / `bot:resolver` 且发送方为人类/机台时去重投递并立刻上报 `working` 心跳 | 唤醒后先调 `ops_get_work_order(after_seq=0)` 补读休眠期间全部普通对话与共享区文件，按需 `ops_download_file` / F2 响应本轮指令后即刻回到蓝色待命态 |
| 协商挂起（`active_hold`） | 等待当前分析轮自然结束后置为挂起并归档上下文，释放槽位 | 完成本轮回复后立刻 `orchestrator_report(state="waiting")` 并退出 |
| 硬暂停（`agent.pause` / `pause_unconfirmed`） | 立即取消正在运行的轮次并终止残留后台作业，存盘并回执 `ack(paused)`；若返回 `409 stop_takes_precedence` 自动升级为 `ack(stopped)` | 暂停进展上报、产物上传与 F2 调用直至平台恢复 |
| 分工恢复（`agent.division_confirmed`） | 更新本地 `division_version`、**立即发送恢复后首次心跳**，将 `agent_task` / `human_task` 投递给原 Worker | 读取最新分工与版本号继续排查（`409 division_version_conflict` 自动对齐） |
| 硬停止 / 裁决停止 / 移出工单（`agent.stop`） | 立即终止并停止 Ticket；正常停止存盘并 `ack(stopped)` 后清空旧令牌；**离线收敛停止（`offline_converged: true`）跳过已吊销的归档/ack 直接清空旧令牌并收敛本地状态**；移出工单（`member_removed_from_order`）或管理员裁决锁（`admin_override_stop`）绝不静默续签或新开 `#W2` | 立即停止推进，不再重试已吊销令牌 |
| 任意停止态重拉（`agent.worker_restart_requested` / 轮询兜底） | 实时解析 `prev_run_id`、`round_no`、`agent_task`、`human_task`、`restarted_by_name`、`folder_key`，并对 `stopped` / `completed` / `revoked`（非移出）租约兜底比对 `round_no`；携带 `reuse_existing: true` + `worker_suffix` + `target_run_id` 原地续签并立即发心跳唤醒原 Worker（历史平台 BUG 单仅在 `started_by=human:*` 时放行） | 复用原会话按新轮次任务范围继续排查 |
| 归档总结（`work_order.archive_knowledge_summary`） | 强制切换至 `kb_summary` 模式（复用原 Worker，纯人工单则新建 `#KB1`） | 写工具与 F2 硬锁禁止；仅允许只读回溯并调用 `ops_submit_knowledge_summary` |

## 3. 内置 30 个原生 Worker 工具分层（`kb_summary` 仅保留 5 个只读/总结工具）

在 `src/app/tools/ops-worker.ts` 中按 `ticket -> instanceKey` 严格隔离注册到每个工单 Worker 的作用域内，遵循**单路径原则**（v1.1 实例绝不自动回退旧接口，也不新旧双发）：

- **16 个固定工单协作、Checklist、计划表与归档工具**：`ops_get_work_order`、`ops_download_file`、`ops_post_message`、`ops_report_progress`、`ops_upload_artifact`（全文件类型/不限体积，>8 MiB 自动走 100 MiB 流式分片续传 + 实时进度条，默认直出工单聊天）、`ops_update_summary`、`ops_ack_control`、`ops_get_run_state`、`ops_archive_context`、`ops_submit_knowledge_summary`、`ops_checklist_item_create`、`ops_checklist_item_update`、`ops_checklist_item_delete`、`ops_plan_item_create`、`ops_plan_item_update`、`ops_plan_item_delete`。
- **3 个固定动态机台授权别名**：`ops_list_order_machines`、`ops_request_machine_access`、`ops_release_machine_access`（内部经 `hub_describe -> hub_execute` 走 M 权威校验）。
- **5 个统一二级目录 / 扩展 / 回执 / 任务工具**：`ops_hub_catalog`、`ops_hub_describe`、`ops_hub_execute`、`ops_lookup_operation`、`ops_finish_task`（自动过滤 `forms` 与占名冲突的 `market` 扩展，超时未知结果仅查 `lookup_operation` 不重发写入）。
- **6 个 `f2_machine_*` 现场机台兼容工具**：`f2_machine_get_access`、`f2_machine_list_software`、`f2_machine_search_tools`、`f2_machine_describe_tool`、`f2_machine_call_tool`、`f2_machine_get_result`（v1.1 下严格按当前动态持有适配，拒绝旧机台引用改投新机台；仅旧实例保留旧 F2 协议）。
- **`kb_summary` 归档总结 Worker**：仅注册 5 个只读/总结工具，零现场机台、零市场扩展、零个人表单工具。

主控会话（`src/app/tools/main.ts`）另内置 3 个管理辅助工具：`ops_list_pool`、`ops_dispatch_work_order`、`ops_list_external_skills`。

## 4. 关键目录与源码索引

| 目录 / 文件 | 职责 |
|---|---|
| `cordis.patch.yml` | 插件注入与 Windows/POSIX Router、Worker 会话 Preset 定义 |
| `src/ops/client.ts` | REST / SSE / WebSocket 工单平台客户端与 HTTPS/envScope 安全闸门 |
| `src/ops/leases.ts` | 单工单 `opsworker_...` 租约管理、重开续签与 `kb_summary` 切换 |
| `src/ops/context-archive.ts` | 真实会话事件抓取、密钥脱敏与 `<stateDir>/work` 安全目录清理 |
| `src/sources/ops.ts` | `opsKind` 定义、`OpsWorkOrderController` 与后台长连接保活插件 |
| `src/app/tools/ops-worker.ts` | 22 个原生工单（含 Checklist / 计划表附图）与 F2 只读诊断工具实现 |
| `src/app/sessions.ts` | 黑名单工具裁剪、外置 Skill 扫描注入、CUA 唯一工位锁与浏览器安全闸门 |
| `src/browser-use.ts` | 官方 DSH Browser Use（Playwright MCP）薄封装与本机 Chrome/Edge 自动探测 |
| `src/app/setup.ts` / `src/deployment.ts` | Windows/POSIX 路径校验、三步启动核验与 `botToken` 脱敏工具 |
| `src/client/*` | DSH Web 侧边栏管理面板（概览、本地对话入口、来源、工单、提示词、部署） |
| `prompts/*` & `skills/dsh-ops-workorder/SKILL.md` | 中文化主控/Worker 系统提示词与内置工单技能 |
| `DSH工单启动器.vbs` / `launcher/windows/*` | Windows 原生前台 GUI 启动器（零 cmd、Job Object 防孤儿、崩溃/失联自动重启与托盘守护） |
| `scripts/dsh-ops-superagent.ps1` | Windows PowerShell 5.1/7 无界面 CLI 服务管理脚本 |
| `scripts/dsh-ops-superagent` | Linux/macOS 服务管理脚本 |
