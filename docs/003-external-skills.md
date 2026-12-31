# 003 本地主控对话、Subagent、云端 F2 动态引导与共享外置 Skill 指南

`dsh-ops-superagent` 在剥离 GitHub/飞书的同时，完整保留了管理员与主控（Router）及 Subagent 本地对话的能力，专门用于现场排查辅助、云端 F2 统一入口诊断以及按需安装独立外置 Skill 与 MCP 工具。背景架构见 [001-architecture.md](001-architecture.md)，目录部署见 [002-windows-deploy.md](002-windows-deploy.md)。

## 1. 打开主控本地对话

1. 打开浏览器访问 `http://127.0.0.1:3082`，进入左侧 **「工单 Superagent」** 面板；
2. 在 **概览** 顶部 **「本地对话与共享外置 Skill」** 区块中，点击 **「打开主控本地对话（安装外置 Skill / 派发 Subagent）」**；
3. DSH 工作区会直接打开主控会话窗口，你可以像使用普通本地 Agent 一样与主控对话、让主控执行 PowerShell 命令、读写本机文件或拉起 Subagent 并行处理任务。

## 2. 云端本机 PyCCD 走 F2 统一入口动态发现（严禁写死路径/端口）

当宿主机启用云端 F2 统一入口（`<stateDir>/f2-router.json` 或 `DSH_OPS_F2_*`）时，**不要再在共享外置目录中维护写死固定路径的 `pyccd-flow-debugger/SKILL.md`**：

1. **完全动态发现**：主控与工单 Worker 统一先调用 `f2_discover(op="catalog")` 发现当前在线本机目标，再按需对指定 `target` 调用 `f2_discover(op="skill.read")` 读取活体技能正文与 `f2_discover(op="describe")` 查参数，最后通过 `f2_call` 执行；**严禁写死任何 `D:\pyccd` 目录、CLI 可执行路径或 `18766` 端口**。
2. **自动过滤旧静态 PyCCD Skill**：只要 F2 处于 `f2` 或 `f2_unavailable` 模式，`dsh-ops-superagent` 会在 `bindSkills` 阶段自动过滤共享外置目录（`skillsDir`）中的 `pyccd-flow-debugger`、`pyccd_flow_debugger` 以及包含 `<!-- pyccd.dynamic-entry/` 头的旧静态 PyCCD 技能（并记日志），防止 Worker 加载写死旧路径的 `SKILL.md` 触发 `suite_mismatch`。
3. **`nativePyccdCli` 缺失/失效自动降级**：`f2-router.json` 中的 `nativePyccdCli`（或 `nativeBindings.pyccdCli`）仅为可选配置；若对应文件不存在、被移动/删除或校验不合法，宿主不会注入失效的 `F2_PYCCD_CLI` 环境变量，也绝不阻塞 F2 路由动态发现其他在线目标。
4. **非 F2 环境排障**：仅在未启用 F2 的独立环境中若遇到 `suite_mismatch`，应从 `%LOCALAPPDATA%\pyccd\tool-hosts\v1` 动态核对当前在线 PyCCD 实例，不要依赖历史写死路径或端口。

## 3. 安装共享外置 Skill（全部 Worker 自动继承）

适用于独立知识库与通用辅助技能（例如 `pyccd-online-knowledge`、`sam3-yolo-helper` 等，不受 F2 本地 PyCCD 过滤影响）。你可以直接在主控本地对话中这样下达指令：

> 「帮我把 `sam3-yolo-helper` 技能安装到共享外置 Skill 目录，并检查安装是否生效。」

主控会通过执行环境中的共享目录（默认 `D:\dsh-ops-state\skills`，可通过 `skillsDir` 自定义）存放外置 Skill。目录规范如下：

```text
D:\dsh-ops-state\skills\
├─ pyccd-online-knowledge\
│  └─ SKILL.md          # 独立在线知识库技能（F2 启用本地 PyCCD 过滤时自动保留）
└─ sam3-yolo-helper\
   ├─ SKILL.md          # 必须存在；支持标准 YAML frontmatter (name / description)
   └─ references\       # 可选参考手册与脚本
```

### 生效与校验方式

1. 在主控对话中让它调用 `ops_list_external_skills`，即可实时扫描共享目录返回已识别的 Skill 名称、路径及 `suppressed_by_f2` 状态；
2. 在 **概览** 页的 **「本地对话与共享外置 Skill」** 卡片中也会直接展示当前已发现的外置 Skill 列表；
3. **无需重启服务**：此后所有新唤醒的工单 Worker 会话在创建时都会自动加载全部有效共享外置 Skill。

## 4. 挂载第三方 MCP 服务器

DSH 支持在用户的全局或 Profile `cordis.patch.yml` 中挂载任意标准 MCP 服务器。
`dsh-ops-superagent` 对 Worker 工具权限采用 **黑名单裁剪**（仅禁止 `ask_user`、`plugin_manager`、`schedule` 等冲突工具；当 F2 接管本机 PyCCD 时同步屏蔽旧直连本地 PyCCD MCP），**不会拦截其他独立第三方 MCP 工具**：

- 独立第三方 MCP（例如在线知识库或独立训练/工具 MCP）挂载后，主控与全部工单 Worker 均可直接调用；
- 推荐将独立第三方 MCP 的操作规范写成 `SKILL.md` 放入 `<skillsDir>`；本机 PyCCD 能力则统一通过 F2 `f2_discover(op="catalog")` / `skill.read` 动态获取，不再放静态本地路径 Skill。

## 5. 常用主控本地指令示例

- **查看开放工单池**：「查看当前工单池有哪些未接工单」（调用 `ops_list_pool`）
- **手动派单给专属 Worker**：「把 `WO-20261214-018` 派发给专属 Worker 开始分析」（调用 `ops_dispatch_work_order`）
- **核对共享外置技能**：「列出当前共享目录里已安装的全部外置 Skill，并确认旧静态 PyCCD 技能是否已由 F2 过滤」（调用 `ops_list_external_skills`）
- **动态发现云端本机 F2 目标**：「调用 `f2_discover(op="catalog")` 查看当前本机在线目标，不要使用静态写死路径」
