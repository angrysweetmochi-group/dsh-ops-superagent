# 003 本地主控对话、Subagent 与共享外置 Skill 指南

`dsh-ops-superagent` 在剥离 GitHub/飞书的同时，完整保留了管理员与主控（Router）及 Subagent 本地对话的能力，专门用于现场排查辅助以及按需安装外置 Skill 与 MCP 工具。背景架构见 [001-architecture.md](001-architecture.md)，目录部署见 [002-windows-deploy.md](002-windows-deploy.md)。

## 1. 打开主控本地对话

1. 打开浏览器访问 `http://127.0.0.1:3082`，进入左侧 **「工单 Superagent」** 面板；
2. 在 **概览** 顶部 **「本地对话与共享外置 Skill」** 区块中，点击 **「打开主控本地对话（安装外置 Skill / 派发 Subagent）」**；
3. DSH 工作区会直接打开主控会话窗口，你可以像使用普通本地 Agent 一样与主控对话、让主控执行 PowerShell 命令、读写本机文件或拉起 Subagent 并行处理任务。

## 2. 安装共享外置 Skill（全部 Worker 自动继承）

你可以直接在主控本地对话中这样下达指令：

> 「帮我把 `pyccd-flow-debugger` 技能安装到共享外置 Skill 目录，并检查安装是否生效。」

主控会通过执行环境中的共享目录（默认 `D:\dsh-ops-state\skills`，可通过 `skillsDir` 自定义）存放外置 Skill。目录规范如下：

```text
D:\dsh-ops-state\skills\
├─ pyccd-flow-debugger\
│  ├─ SKILL.md          # 必须存在；支持标准 YAML frontmatter (name / description)
│  └─ references\       # 可选参考手册与脚本
└─ sam3-yolo-helper\
   └─ SKILL.md
```

### 生效与校验方式

1. 在主控对话中让它调用 `ops_list_external_skills`，即可实时扫描共享目录返回已识别的 Skill 名称与路径；
2. 在 **概览** 页的 **「本地对话与共享外置 Skill」** 卡片中也会直接展示当前已发现的外置 Skill 列表；
3. **无需重启服务**：此后所有新唤醒的工单 Worker 会话在创建时都会自动加载全部共享外置 Skill。

## 3. 挂载第三方 MCP 服务器（如 PyCCD 调试器）

DSH 支持在用户的全局或 Profile `cordis.patch.yml` 中挂载任意标准 MCP 服务器。
`dsh-ops-superagent` 对 Worker 工具权限采用 **黑名单裁剪**（仅禁止 `ask_user`、`plugin_manager`、`schedule` 等冲突工具），**不会拦截任何第三方 MCP 工具**：

- 只要在 DSH 中挂载了某个 MCP（例如 `pyccd-flow-debugger`），主控与全部工单 Worker 都可直接调用该 MCP 暴露的工具；
- 推荐将对应 MCP 的操作规范写成 `SKILL.md` 放入 `<skillsDir>`，让 Worker 在处理相关算法/流程图工单时自动按规范调用。

## 4. 常用主控本地指令示例

- **查看开放工单池**：「查看当前工单池有哪些未接工单」（调用 `ops_list_pool`）
- **手动派单给专属 Worker**：「把 `WO-20261214-018` 派发给专属 Worker 开始分析」（调用 `ops_dispatch_work_order`）
- **核对共享外置技能**：「列出当前共享目录里已安装的全部外置 Skill」（调用 `ops_list_external_skills`）
- **安装/更新外置技能**：「从内网地址拉取最新 `pyccd-flow-debugger` 技能包解压到共享 Skill 目录，确认 `SKILL.md` 完整」
