# RM-SDD-017

| ID | 验收标准 | 状态 |
|---|---|---|
| AC-RT-01 | 同源 Cookie，撤销或变权后重新认证，心跳不延期。断线补取，故障降级。 | DONE |
| AC-RT-02 | 空闲不循环查询会话和任务。仅可见任务变化触发合并刷新。 | DONE |
| AC-RT-03 | 只展示本人结果和有权处理的他人待办。离线补取，按版本已读，点击定位。禁止推送 SQL。 | DONE |
| AC-RT-04 | 验证跨节点投递、去重、接管、任务异常与节点告警。 | DONE |
| AC-RT-05 | 验证同端口 WebSocket 升级、动态订阅和代理兼容。 | DONE |

WebSocket 和 SSE 共用控制台端口的 GET `/api/realtime`。代理转发原始 Origin、Host 和 HTTP/1.1 升级头，关闭 SSE 响应缓冲，空闲超时设为 30 秒以上。WebSocket 首帧或 SSE 请求头校验 CSRF。每台服务最多 128 条流，每 2 秒合并变化，空闲每 12 秒心跳。写操作和断线降级使用 REST。

审批台账按申请时间倒序提供最近 100 条可见 SQL 通知。已读标记按账号、申请和状态加密保存。启用 Ratis 写入路由时，共享审计提示变化，由绑定节点返回授权后的通知摘要。绑定节点离线时保留原列表并提示重试。未开启路由的集群不提供审批通知。任务异常、节点离线和管理员可见的 30 天内到期 CA 提醒在恢复后移除。

- RT-01 · BrowserSessionsTest.streamRequiresCookieAndCsrfAndStopsAtLogout
- RT-02 · tests/ui/browser-smoke.mjs
- RT-03 · WorkspaceNotificationsTest, BrowserSessionsTest.readFromAnotherBrowserUpdatesOpenStreamWithoutReturningSql
- RT-03 / RT-04 · tests/ui/console.test.mjs (live approval inbox)
- RT-04 · tests/workspace-write-postgres-native.py --verify-ratis, ManagedFilesTest
- RT-05 · tests/ui/browser-smoke.mjs (Chrome, WebSocket → SSE → WebSocket)

本机三控制节点测试覆盖已打开的流收到异地审批结果、账号已读隔离、跨控制节点去重和绑定执行节点重启后的通知恢复。Chrome 模拟升级受阻。未验证物理宿主机故障和实际部署代理。
