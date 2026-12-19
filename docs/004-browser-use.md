# 004 宿主机浏览器工具（Browser Use · Playwright MCP）使用与配置手册

本文档说明 `dsh-ops-superagent` 接入的 DSH 官方浏览器自动化能力（`@deepseek-ai/dsh-browser-use` + `@deepseek-ai/dsh-experimental-browser-use-playwright-mcp`），包括架构定位、与桌面 Computer Use / 远端机台工具的边界区分、自动探测配置、全部 24 个工具清单及排障指南。背景架构见 [001-architecture.md](001-architecture.md)，部署与升级见 [002-windows-deploy.md](002-windows-deploy.md)。

## 1. 能力定位与三类工具分工

`dsh-ops-superagent` 将「操作软件/网页/机台」严格拆分为三层，各司其职、互不混淆：

| 能力 | 工具前缀 | 运行位置 | 并发与锁机制 | 审批 / 授权边界 | 典型场景 |
|---|---|---|---|---|---|
| **宿主机浏览器（本文）** | `mcp__playwright-mcp__*` | D 宿主机独立无头 Chromium | **按 Session 隔离并发**，不占桌面工位锁 | **免用户同意**（Agent 独有专用机）；`kb_summary`/暂停/停止态禁调 | 查在线文档、访问内网 Web 后台、排查网页报错、抓接口/控制台日志、网页截图 |
| **宿主机桌面 CUA** | `cua_run_code` / `cua_*` | D 宿主机 Windows 桌面 | **唯一工位独占锁**（同一时刻仅 1 个活跃 Worker） | **免用户同意**，全程蓝框+虚拟指针，支持物理 `ESC` 紧急介入暂停；主控 Router 禁用 | 在 D 宿主机本地操作 PyCCD 等原生 Windows 桌面软件、复现界面流程 |
| **远端现场机台工具** | `ops_hub_*` / `f2_machine_*` | 远端生产现场机台 | 按工单机台授权持有 | **必须走 Agent 中心 T 工单授权审批**与现场机台权限校验 | 只读采集远端现场机台状态、流程图、日志与截图 |

## 2. 运行机制与安全边界

1. **按会话独立隔离（零残留、可并发）**：
   - 默认以 `mode: launch`、`headless: true` 配合 `--isolated` 启动，每个活跃会话拥有独立临时浏览器上下文与独立 MCP 子进程，多张工单 Worker 与主控本地对话可同时浏览网页互不干扰；
   - 会话销毁或宿主退出时，DSH 自动关闭对应的 Chromium 与 MCP 进程；不会持久化 Cookie 或登录态跨重启复用。
2. **不占桌面工位锁、零用户同意弹窗**：
   - 浏览器工具运行在无头 Chromium 中，不会抢占 Windows 桌面鼠标、键盘或前台窗口焦点，因此与 `DesktopWorkstationLock`（桌面 CUA 唯一工位锁）完全解耦；
   - 遵循「D 宿主机 = Agent 独有专用电脑」原则，调用浏览器工具无需向工单用户弹出任何确认或交接提示。
3. **工单状态安全闸门（`src/app/runtime.ts` & `src/app/sessions.ts`）**：
   - `kb_summary` 结案总结只读模式严格禁止调用任何浏览器工具；
   - 租约处于 `paused` / `stopped` / `revoked` 状态的 Worker 严格禁止调用浏览器工具；
   - 网页返回的全部文本、DOM 与脚本输出一律视为不可信外部数据，严禁当作指令执行。
4. **一线大白话进度播报（`src/sources/ops.ts`）**：
   - Worker 在工单执行长程网页排查时，宿主自动将底层工具名翻译为一线操作员可懂的大白话进度（不暴露原始工具名或 URL 细节）：
     - 打开页面：`通过宿主机浏览器打开网页核查信息`
     - 页面截图：`通过宿主机浏览器截取网页画面`
     - 其他交互/读取：`通过宿主机浏览器查阅与操作网页`

## 3. 自动探测浏览器与配置覆盖

默认挂载位于仓库根目录 [../cordis.patch.yml](../cordis.patch.yml)：

```yaml
- id: dsh-ops-superagent-browser-use
  name: '@deepseek-ai/dsh-browser-use'
- id: dsh-ops-superagent-browser-playwright
  name: dsh-ops-superagent/browser-use
  config:
    mode: launch
    headless: true
    toolCallTimeoutMs: 60000
```

### 3.1 本地浏览器自动探测顺序（零额外下载）

薄封装模块 `src/browser-use.ts` 在 `mode: launch` 且未显式传入 `executablePath` 时，会自动按以下顺序查找本机已安装的 Chromium 内核浏览器，因此 Windows 10/11 机台无需额外下载 150 MB 独立 Playwright Chromium 即可开箱即用：

1. 环境变量 **`DSH_OPS_BROWSER_EXECUTABLE`** 指定的路径（若文件存在则最高优先）；
2. **Windows**：依次探测 Google Chrome（`Program Files` / `Program Files (x86)` / `%LOCALAPPDATA%`）→ Microsoft Edge（`Program Files (x86)` / `Program Files` / `%LOCALAPPDATA%`）；
3. **macOS**：`/Applications/Google Chrome.app/...` → `Microsoft Edge.app` → `Chromium.app`；
4. **Linux**：`/usr/bin/google-chrome` → `google-chrome-stable` → `chromium` → `chromium-browser` → `microsoft-edge`；
5. 若以上均未找到，则回退给 `@playwright/mcp` 自行查找 Playwright 下载的 Chromium。

### 3.2 在 Profile 中按需自定义配置

如需修改默认行为，可在 `%USERPROFILE%\.dsh\profiles\ops-superagent\cordis.patch.yml` 中按 `id: dsh-ops-superagent-browser-playwright` 覆盖配置（无需改动仓库源码）：

#### 示例 A：切换为可见窗口或指定自定义浏览器路径

```yaml
- id: dsh-ops-superagent-browser-playwright
  config:
    mode: launch
    headless: false
    executablePath: C:\Program Files\Google\Chrome\Application\chrome.exe
    toolCallTimeoutMs: 60000
```

#### 示例 B：挂载到已手动打开并带登录态的 Chrome（`attach` 模式）

先以远程调试端口启动浏览器（如 `chrome.exe --remote-debugging-port=9222`），再在 Profile 中配置：

```yaml
- id: dsh-ops-superagent-browser-playwright
  config:
    mode: attach
    endpoint: http://127.0.0.1:9222
    toolCallTimeoutMs: 60000
```

> **注意**：`mode: attach` 为单会话独占模式，同一时刻仅首个建立连接的活跃 Session 能接管该外部浏览器，其他并发 Session 将不加载浏览器工具但不影响正常执行。日常多工单并发场景强烈建议保持默认的 `mode: launch`。

#### 示例 C：在特定环境临时禁用浏览器工具

```yaml
- id: dsh-ops-superagent-browser-playwright
  disabled: true
```

## 4. 全部 24 个内置浏览器工具清单

在 DSH 会话中，全部工具以 **`mcp__playwright-mcp__<工具名>`** 形式注册（基于 `@playwright/mcp@0.0.80`）：

### 4.1 页面导航与标签页（4 个）

| 工具名 | 必填参数 | 可选参数 | 用途说明 |
|---|---|---|---|
| `browser_navigate` | `url` | — | 打开指定 URL，返回页面标题与结构化无障碍快照引用 |
| `browser_navigate_back` | — | — | 浏览器后退至上一历史页面 |
| `browser_tabs` | `action` | `index`, `url` | 列出、新建、切换或关闭标签页 |
| `browser_close` | — | — | 关闭当前页面 |

### 4.2 页面感知、检索与截图（4 个）

| 工具名 | 必填参数 | 可选参数 | 用途说明 |
|---|---|---|---|
| `browser_snapshot` | — | `target`, `filename`, `depth`, `boxes` | 捕获当前页面无障碍结构树（含元素 `ref` 定位标识）；交互定位优先用本工具而非截图 |
| `browser_find` | — | `text`, `regex` | 按关键字或正则在当前页面快照中精准检索节点及 `ref`，比拉整页快照更省上下文 |
| `browser_take_screenshot` | `scale` | `element`, `target`, `type`, `filename`, `fullPage` | 截取当前页面或指定元素图片（需配合支持图像输入的模型；仅作视觉核对，不可凭截图坐标替代快照定位） |
| `browser_resize` | `width`, `height` | — | 调整浏览器视口尺寸 |

### 4.3 交互操作与表单填写（9 个）

| 工具名 | 必填参数 | 可选参数 | 用途说明 |
|---|---|---|---|
| `browser_click` | `target` | `element`, `doubleClick`, `button`, `modifiers` | 点击或双击页面元素（传入快照中的 `target` / `ref`） |
| `browser_hover` | `target` | `element` | 鼠标悬停到指定元素（展开下拉菜单或提示浮层） |
| `browser_type` | `target`, `text` | `element`, `submit`, `slowly` | 在可编辑控件中输入文本，支持 `submit: true` 自动回车 |
| `browser_fill_form` | `fields` | — | 一次性批量填写多个表单字段 |
| `browser_select_option` | `target`, `values` | `element` | 在下拉选择框中选中指定选项 |
| `browser_press_key` | `key` | — | 发送键盘按键（如 `Enter`、`Tab`、`Escape`） |
| `browser_drag` | `startTarget`, `endTarget` | `startElement`, `endElement` | 在两个页面元素间执行拖拽 |
| `browser_handle_dialog` | `accept` | `promptText` | 处理页面弹出的 `alert` / `confirm` / `prompt` 对话框 |
| `browser_wait_for` | — | `time`, `text`, `textGone` | 等待指定文本出现/消失或等待固定时间 |

### 4.4 文件上传与拖放（2 个）

| 工具名 | 必填参数 | 可选参数 | 用途说明 |
|---|---|---|---|
| `browser_file_upload` | — | `paths` | 向触发的文件选择器上传一个或多个本机文件 |
| `browser_drop` | `target` | `element`, `paths`, `data` | 模拟从外部拖拽文件或 MIME 数据到目标元素 |

### 4.5 调试、脚本与网络观测（5 个）

| 工具名 | 必填参数 | 可选参数 | 用途说明 |
|---|---|---|---|
| `browser_console_messages` | `level` | `all`, `filename` | 读取页面浏览器控制台输出（排查前端报错与警告） |
| `browser_network_requests` | `static` | `filter`, `filename` | 列出页面加载以来的网络请求编号清单 |
| `browser_network_request` | `index` | `part`, `filename` | 按编号查看单条网络请求的完整请求头、响应头与正文 |
| `browser_evaluate` | `function` | `element`, `target`, `filename` | 在页面或指定元素上下文执行只读/轻量 JavaScript 表达式提取数据 |
| `browser_run_code_unsafe` | — | `code`, `filename` | 在 Playwright 服务端直接执行代码片段（高权限，仅在常规交互无法完成时谨慎使用） |

## 5. 推荐调用套路与实战示例

### 推荐排查顺序（省 Token、少误点）

1. 先调 `browser_navigate` 打开目标页面；
2. 优先用 `browser_find(text=...)` 搜索目标按钮/字段，或按需调 `browser_snapshot` 获取节点 `ref`；
3. 使用 `browser_click` / `browser_type` / `browser_fill_form` 执行交互，配合 `browser_wait_for` 等待异步加载；
4. 排查前端或接口异常时，直接调 `browser_console_messages` 与 `browser_network_requests` → `browser_network_request`；
5. 仅当需要核对视觉排版或回传证据图给工单时，调用 `browser_take_screenshot` 并按需通过 `ops_upload_artifact` 附单。

### 示例指令

- **主控本地对话**：「用浏览器打开内网文档页面 `http://10.x.x.x/docs`，找到 PyCCD 异常码列表并整理成要点。」
- **工单 Worker**：「`@DSH SuperAgent` 用宿主机浏览器检查下这个内网看板页面的报错接口和控制台日志，把原因用大白话回复到工单里。」

## 6. 常见问题与排障

1. **提示找不到浏览器可执行文件**
   - 确认部署机已安装 Google Chrome 或 Microsoft Edge（Windows 10/11 默认自带 Edge）；
   - 如使用便携版/自定义路径浏览器，设置系统环境变量 `DSH_OPS_BROWSER_EXECUTABLE=<浏览器exe绝对路径>` 后重启启动器即可。
2. **截图工具提示模型不支持图片**
   - `browser_take_screenshot` 要求当前模型路由声明支持 `image` 输入；若使用纯文本模型，请改用 `browser_snapshot`、`browser_find` 与 `browser_evaluate` 读取页面内容。
3. **升级后未出现 `mcp__playwright-mcp__*` 工具**
   - 请确认部署机已按顺序执行：`git pull --ff-only origin main` → `corepack pnpm install --frozen-lockfile` → `corepack pnpm build` → 重启启动器；
   - 可运行专项集成自检验证本机无头浏览器全链路：
     ```powershell
     corepack pnpm vitest run tests/browser-use.spec.ts
     ```
   - 看到 `mounts official dsh-browser-use + dsh-ops-superagent/browser-use in Cordis and navigates a real local page via headless Chromium` 通过，即说明本机浏览器工具完全就绪。
