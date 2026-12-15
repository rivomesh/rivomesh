# RM-SDD-017

| ID | Criteria | Status |
|---|---|---|
| AC-RT-01 | Same-origin cookie. Revalidate revocation and permissions without extending idle time. Resync on reconnect, fall back on failure. | DONE |
| AC-RT-02 | No idle session or task loop. Coalesce updates for visible tasks. | DONE |
| AC-RT-03 | Only own outcomes and authorized pending reviews. Recover offline, read by version, open details. Never push SQL. | DONE |
| AC-RT-04 | Verify cross-node delivery, deduplication, failover and worker and node alerts. | DONE |
| AC-RT-05 | Verify same-port WebSocket upgrade, dynamic subscriptions and proxy compatibility. | DONE |

WebSocket and SSE share GET `/api/realtime` on the console port. Forward the original Origin, Host and HTTP/1.1 Upgrade headers. Disable response buffering for SSE and allow idle timeouts above 30 seconds. CSRF travels in the first WebSocket frame or SSE header. 128 streams per server, two-second sampling and 12-second heartbeats. REST handles writes and fallback.

The latest 100 authorized SQL approvals are projected from the ledger. Encrypted read markers are scoped by account, request and state. With Ratis write routing, only the owner returns authorized metadata. Shared audit signals changes. During owner loss the panel flags stale data and retries. Without routing, cluster notifications cover tasks and nodes only. Active task failures, offline nodes and current CA versions expiring within 30 days clear on recovery. CA warnings require admin access.

- RT-01 · BrowserSessionsTest.streamRequiresCookieAndCsrfAndStopsAtLogout
- RT-02 · tests/ui/browser-smoke.mjs
- RT-03 · WorkspaceNotificationsTest, BrowserSessionsTest.readFromAnotherBrowserUpdatesOpenStreamWithoutReturningSql
- RT-03 / RT-04 · tests/ui/console.test.mjs (live approval inbox)
- RT-04 · tests/workspace-write-postgres-native.py --verify-ratis, ManagedFilesTest
- RT-05 · tests/ui/browser-smoke.mjs (Chrome, WebSocket → SSE → WebSocket)

The local three-controller test checks an approval arriving on an open stream, read isolation, cross-controller deduplication and inbox restoration after the pinned executor restarts. Chrome simulates a blocked upgrade. Physical host failure and the deployment proxy were not tested.
