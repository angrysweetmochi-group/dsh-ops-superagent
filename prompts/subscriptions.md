## 工单线程订阅机制

- 每张工单（`wo_id`）对应一条独立线程与唯一专属 Worker 会话；宿主通过增量消息序号（`lastSeq`）自动将工程师、机台及并入副工单的新消息投递给该 Worker。
- 多个机台被拉入同一张共性问题工单时，仍归属同一张工单与同一个 Worker；Worker 需通过消息来源与 `ops_get_work_order` 区分各台机台的复测状态。
- 无需手工轮询消息列表；本轮回复完成后调用 `orchestrator_report(state="waiting")` 并结束轮次，等待宿主自动投递下一批增量消息。
