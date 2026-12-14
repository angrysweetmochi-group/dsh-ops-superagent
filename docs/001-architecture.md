# 001 系统架构与协议说明

本文档说明 `dsh-ops-superagent` 的核心架构、单工单租约生命周期、16 个内置工具与代码模块布局。

## 1. 总体分层

`dsh-ops-superagent` 运行在 DSH（DeepSeek Shell）宿主插件体系内，通过 `cordis.patch.yml` 注册两个插件（`dsh-ops-superagent` 与 `dsh-ops-superagent-ops`）以及两个会话 Preset（`dsh-ops-superagent-router` 与 `dsh-ops-superagent-worker`）：

- **宿主控制面（Host Node.js，常驻零 AI 消耗）**：
  - `OpsApiClient`（`src/ops/client.ts`）：基于 Node 22 原生 `fetch` 与 `WebSocket`，负责三步身份校验、`/bots/ws` 绿灯保活与断线重播、`/v3/agent/stream` SSE 监听以及全部工单/F2 REST 接口。
  - `OpsWorkOrderController`（`src/sources/ops.ts`）：统一驱动受邀入场、开放工单池自动派单、活跃租约增量消息同步、控制指令处理（暂停/停止/重开/挂起）、结案归档强总结与 `/v3/archive/overview` 兜底补录。
  - `WorkerLeaseManager`（`src/ops/leases.ts`）：在 SQLite `KV.ops` 中持久化每张工单的 `opsworker_...` 单单作用域租约、当前绑定 `division_version`、重开续签（含平台未打补丁时的优雅降级）以及 `kb_summary` 租约切换。
  - `ContextArchiver`（`src/ops/context-archive.ts`）：提取真实会话事件流（优先活跃会话 `snapshotEvents()`，休眠会话回退 `sessionController.inspect()`），执行敏感凭据脱敏（剥离 `opsbot_*`、`opsworker_*`、`Bearer`、`X-Bot-Token` 与私钥段），归档并安全清理 `<stateDir>/work/<folder_key>`。
- **确定性核心引擎（`src/core/*`）**：
  - 通过 `Engine.dispatchDirect`、`Engine.deliverDirect` 与 `Engine.wakeForSummary` 绕过开放 IM 猜意图评估，确保受邀工单、开放池抢单与结案归档总结 100% 确定性派发到对应工单的唯一 Ticket 与 Worker。
- **会话执行层（`src/app/sessions.ts` & `src/executor/dsh.ts`）**：
  - 每个 Worker 运行在独立的 `<stateDir>/work/<folder_key>` 工作目录（与服务端 `vault/<folder_key>/` 严格同名）；
  - 工具权限采用 **黑名单裁剪（`restrict({ deny })`）**，仅拦截与自动化执行冲突的交互/自管工具（`ask_user`、`plugin_manager`、`schedule` 等），完整透传 Windows `pwsh`、外部挂载 MCP 工具与 `<skillsDir>` 共享外置 Skill。

## 2. 控制状态机与挂起零驻留

| 平台指令 / 事件 | 宿主行为 | Worker 行为 |
|---|---|---|
| `agent.invited` / 开放池新单 | 签发 `opsworker_...`（`#W1`），不占主控 `/claim` | 唤醒专属 Worker，读取工单与附件开始排查 |
| 协商挂起（`active_hold`） | 等待当前分析轮自然结束后置为挂起并归档上下文，释放槽位 | 完成本轮回复后立刻 `orchestrator_report(state="waiting")` 并退出 |
| 硬暂停（`agent.pause`） | 立即取消正在运行的轮次并终止残留后台作业，回执 `ack` | 暂停 F2/写操作直至平台恢复 |
| 硬停止（`agent.stop`） | 立即终止并停止 Ticket、归档上下文、释放槽位 | 停止推进，保留完整上下文备查 |
| 平台重开（`restart`） | 复用原工单 Worker 历史会话并续签租约（兼容降级新签） | 读取增量消息继续排查 |
| 归档总结（`work_order.archive_knowledge_summary`） | 强制切换至 `kb_summary` 模式（复用原 Worker，纯人工单则新建 `#KB1`） | 写工具与 F2 硬锁禁止；仅允许只读回溯并调用 `ops_submit_knowledge_summary` |

## 3. 内置 16 个原生 Worker 工具

在 `src/app/tools/ops-worker.ts` 中直接注册到每个工单 Worker 的作用域内，自动注入当前 `work_order_id`、`opsworker_...` 租约与 `division_version`：

- **10 个工单协作与归档工具**：`ops_get_work_order`、`ops_download_file`、`ops_post_message`、`ops_report_progress`、`ops_upload_artifact`、`ops_update_summary`、`ops_ack_control`、`ops_get_run_state`、`ops_archive_context`、`ops_submit_knowledge_summary`。
- **6 个 F2 现场机台只读工具**：`f2_machine_get_access`、`f2_machine_list_software`、`f2_machine_search_tools`、`f2_machine_describe_tool`、`f2_machine_call_tool`、`f2_machine_get_result`。
  - 仅允许在 `envScope === 'prod'` 且 `https://` 地址下执行（fail-closed）；
  - 严格校验 `division_version` 与暂停/停止状态，所有返回体统一附加 `_untrusted_diagnostic_data: true`。

主控会话（`src/app/tools/main.ts`）另内置 3 个管理辅助工具：`ops_list_pool`、`ops_dispatch_work_order`、`ops_list_external_skills`。

## 4. 关键目录与源码索引

| 目录 / 文件 | 职责 |
|---|---|
| `cordis.patch.yml` | 插件注入与 Windows/POSIX Router、Worker 会话 Preset 定义 |
| `src/ops/client.ts` | REST / SSE / WebSocket 工单平台客户端与 HTTPS/envScope 安全闸门 |
| `src/ops/leases.ts` | 单工单 `opsworker_...` 租约管理、重开续签与 `kb_summary` 切换 |
| `src/ops/context-archive.ts` | 真实会话事件抓取、密钥脱敏与 `<stateDir>/work` 安全目录清理 |
| `src/sources/ops.ts` | `opsKind` 定义、`OpsWorkOrderController` 与后台长连接保活插件 |
| `src/app/tools/ops-worker.ts` | 16 个原生工单与 F2 只读诊断工具实现 |
| `src/app/sessions.ts` | 黑名单工具裁剪、外置 Skill 扫描注入与会话创建管理 |
| `src/app/setup.ts` / `src/deployment.ts` | Windows/POSIX 路径校验、三步启动核验与 `botToken` 脱敏工具 |
| `src/client/*` | DSH Web 侧边栏管理面板（概览、本地对话入口、来源、工单、提示词、部署） |
| `prompts/*` & `skills/dsh-ops-workorder/SKILL.md` | 中文化主控/Worker 系统提示词与内置工单技能 |
| `scripts/dsh-ops-superagent.ps1` | Windows PowerShell 5.1/7 服务管理脚本 |
| `scripts/dsh-ops-superagent` | Linux/macOS 服务管理脚本 |
