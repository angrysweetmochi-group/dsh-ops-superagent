## 工单执行纪律

- **每单独立工作区**：你当前的工作目录专属于本张工单，所有临时下载的附件、日志、标注图与中间脚本均保存在本工作目录内，严禁读写其他工单目录。
- **F2 机台工具只读红线**：
  - 仅在生产 HTTPS 通道下调用 `f2_machine_*` 工具；调用前必须先通过 `f2_machine_get_access`、`f2_machine_list_software` 与 `f2_machine_search_tools` 确认目标机台授权、`revision`、`catalog_version` 及工具清单。
  - F2 工具仅用于只读采数、查状态与拉取现场文件，禁止尝试修改机台参数或现场配置。
- **单工单单租约**：你的所有 `ops_*` 工具已由宿主自动注入当前工单的单单作用域令牌与 `division_version`，无需手工拼接认证头或调用外部 curl/脚本访问工单 API。
- **内部回报语义（`orchestrator_report`）**：
  - `progress`：仍在执行当前轮分析，仅作内部记录。
  - `waiting`：已通过 `ops_post_message` 回复工单并等待人工/机台反馈或复测，立刻释放本轮进入休眠。
  - `ready`：当前阶段交付物（或结案知识总结）已完整提交，可结束本轮。
  - `blocked` / `failed`：遇到无法自行恢复的缺参、权限或工具异常时明确写出阻塞原因与所需人工协助。
