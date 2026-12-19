# WS-03 / WS-04

运行 `node --test tests/ui/{console,sql-editor,workspace-writes}.test.mjs`。首次全量 474 通过，追加原生元数据延迟断言后单独重跑以下三个场景均通过。

- SQL tabs isolate reversed completions — 两个库同名表逆序返回，取消只命中对应执行 ID，切库和重载恢复草稿，关页确认，退出清空。
- SQL workspace shows connection marks — 已加载表按需读取元数据，失焦后不弹出迟到结果，重复输入只发一次请求。
- PostgreSQL workspace loads tables independently — 两个同名表、脱敏字段和未知对象不推断列，不额外枚举目录。

Completion uses only authorized catalog entries in this tab. The flat SELECT scanner ignores comments, rejects nested SELECTs and resolves aliases after the caret. Native metadata promises are bounded to 32 entries and discarded on database change, catalog refresh or session cleanup. No execution SQL or backend access policy changed.

## WS-05 / WS-06 / WS-07 — PostgreSQL 17

- `tests/fixtures/workspace/ResultOriginProbe.java` uses a disposable loopback PostgreSQL 17.5 database, the PostgreSQL driver and the ServiceLoader providers. Run with the port as argument and `PGTEST_PASSWORD` for the isolated admin. Two empty-result projections pass. A missing key, omitted key, alias, aggregate and join remain read-only. Prepared insert/update/stale update/delete affect 1/1/0/1 rows, then the fixture rolls back.
- `WorkspaceResultReferencesTest` covers opaque references, tenant and revision changes, expiry, revocation, omitted or forged columns, empty results, duplicate identities, wrong database and forbidden extra SQL. Snapshot handles are local for five minutes and capped at 64 results. Re-query after node changes.
- `tests/ui/workspace-writes.test.mjs` covers double-click, F2, copying raw text, sorting bigint strings, explicit NULL, omission, undo, restoration, delayed responses and disposal. Unsupported types and clipped results stay read-only.
- Add `--verify-result-preview --verify-ratis` to the isolated PostgreSQL test in implementation.md. The initial packaged run passed 50 checks. Preview is verified on standalone HTTP. Ratis coverage is for the existing workflow only.

仅支持返回全部列的 schema 限定单表 SELECT，可选 LIMIT。整数单主键，字段限整数和文本。预览采用查询结果快照，不代表拥有写权限。SQL 模板复用产品写入器。新预览的执行路径为空，尚未开放提交、审批或写库。节点切换后需重查，旧申请仍由原流程处理。后续需验证独立写档案、受理版本、集群归属和最终回执。
