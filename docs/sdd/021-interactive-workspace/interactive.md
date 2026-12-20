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

## WS-08 / WS-09 / WS-19 — isolated verification

使用 Corretto 23（release 21）、PostgreSQL 17.5、macOS arm64 M1 Pro 和 Headless Chrome 159。以下命令使用一次性数据目录，脚本退出时关闭进程并清理。无生产连接、真实主题或业务槽。

```sh
python3 tests/workspace-write-postgres-native.py --artifact "$ARTIFACT" --pg-bin "$PG_BIN" --psql "$PSQL" --java-home "$JAVA_HOME" --verify-grid-ledger --verify-result-preview --output target/ws021-grid.json
node tests/ui/workspace-cold.mjs "$CHROME" "$ARTIFACT" --interactive
node --test tests/ui/console.test.mjs tests/ui/sql-editor.test.mjs tests/ui/workspace-writes.test.mjs
```

The standalone fixture passed 17 checks. BatchLedgerProbe uses the internal owner entry in an isolated process with a dedicated writer. It checks separate databases with same-name tables, an approved insert/update/delete, revocation, self-review and substitute execution rejection, replay after ledger reload, notifications, audit, direct mixed DML, a second connection updating an original value and a duplicate key. Final values verify rollback and database isolation. An initial resume failed on JSON integer width. Normalizing small BIGINT values before persistence fixed that regression. CommitBoundaryProbe commits two rows, closes the actual JDBC connection and simulates loss of the acknowledgement. It asserts one open, one commit and OUTCOME_UNKNOWN. A separate query confirms both rows.

前端全套 476 项通过。补充排序、复制和审批展示后，写入界面 15 项复测通过。Java 定向回归 130 项中 124 项通过、6 项跳过。故障注入版本另行构建并运行定向测试。浏览器冷加载 266.7 ms，打开工作区 10.2 ms。5 标签、100 行 × 20 列、10000 个内存候选，25 次采样，补全 P95 18.4 ms，单格反馈 P95 30.4 ms。仅测客户端到下一帧，未测远端目录请求延迟。

Open items include public plan admission, receipt refresh failure handling, owner routing across peers and release checks. The preview endpoint never enables writes. The isolated ledger probe supplies a trusted scope, profile and policy directly. This does not verify browser submission, production authorization or cluster failover for result plans.

### WS-18a
`node --test tests/ui/workspace-writes.test.mjs` 16/16. TSV inserts validate all rows before staging, report the failing row and undo as one action. Filtering clears selections and retains hidden drafts in the plan. Local sorting and filtering only. No server paging claim.

制表符粘贴先校验整批，失败定位行，成功后可整批撤销。筛选清空选中行，隐藏草稿仍计入预览。仅验证本地排序筛选。

### WS-09c
After a confirmed direct commit the isolated native probe triggers PostgreSQL statement timeout 57014 on a read-only connection. Reloading the receipt preserves COMMITTED and its version without new events. Retrying SELECT returns the committed value. The UI explicitly requires refresh and offers no execution on committed receipts.

隔离库直写提交后，独立只读连接回读超时。重开账本后状态及版本不变，未增加执行事件。重试查询得到已提交值。回执提示手动刷新。原生验证通过，界面测试 16/16。WS-09 总项等待 WS-08 接入后再验收。

### WS-08c
The encrypted receipt preserves the plan ID, version, database and reason across approval, direct execution and restart. The isolated PostgreSQL fixture rejects a changed profile revision argument, an altered reason, expired references and revoked approval. A live connection rebind remains to test. Java 10/10 and history UI 17/17 passed.

加密回执保留计划编号、版本、数据库和变更原因。隔离验证覆盖修订参数错误、原因变化、过期、审批撤权，实际连接重绑待验。

### WS-14
`python3 tests/fixtures/workspace/nosql.py runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar` uses disposable Redis 7.4.2 and MongoDB 8.0 with random loopback ports. Redis scanned all 128 seeded keys via bounded pages and verified TTL and type. MongoDB with only find on one collection initially failed listCollections (13). Authorized listing and object catalog now return just that collection. The other collection denies find. The fixture checks row and value clipping, field projection and exact canonical BSON Int64. Final catalog change tested with a freshly compiled class ahead of the packaged jar. Workspace UI 18/18 and selected console tests 55/55. Tree view keeps the original table available and expands redacted values only as placeholders.

隔离 Docker 验证覆盖 Redis 分页、键类型和 TTL。MongoDB 单集合账号仅列出授权集合，直接查询其他集合被拒。验证投影、长文档截断和精确的长整数。保留表格，按需展开树形视图。最终目录修订使用重新编译的类优先于原应用包加载。

### WS-08 owner submission
Only planId, version, action and reason are accepted in the owner submission body with a separate request ID. A forged action, extra field or stale version is rejected. JUnit 10/10, UI 19/19. The packaged PostgreSQL probe exercised the new decision path and the packaged NoSQL probe passed including catalog checks. Submission remains disconnected from production HTTP until cluster qualification. A lost UI response freezes the current draft.

受理仅接受计划引用、版本、动作和原因，请求号单独传入。应用包已验证审批和直接执行分支，超时冻结当前草稿。生产入口仍仅预览，集群写入待验。

### WS-15
Use a packaged JAR and local apache/kafka:3.9.2 and apachepulsar/pulsar:4.0.14 images. Run each script independently from the repository root.

```sh
python3 -B tests/fixtures/workspace/kafka.py runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar
python3 -B tests/fixtures/workspace/pulsar.py runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar
```

Both passed against disposable services. Kafka explicit partition and offset read left the idle verification group members and committed offset unchanged. Pulsar read one ledger entry by ID without creating a consumer. The verification subscription retained one queued message and zero consumers. Metadata omits payload. The host must supply a current authorization guard. No browser or HTTP message access has been enabled yet.

隔离 Kafka 验证读取前后验证组成员和位点未变化，正文按权限隐藏并限长。隔离 Pulsar 按消息 ID 浏览后，验证订阅仍有一条积压、零消费者，无新增订阅。协议层已测，工作区页面和 HTTP 授权入口尚未开放。

### WS-10, WS-13a
The JUnit group including WorkspacePlanRouteTest passed 11/11. The route checks voter configuration index, exact artifact identity, owner directory, incarnation and epoch on review and before commit. Protocol mismatch and missing or mixed registrations fail the unit check. The 52 checks on the prior candidate cover legacy Ratis and isolated PostgreSQL workflows only. Cross-node plan submission and failure injection are still pending.

The new packaged ledger fixture reads grid_other.business.grid_test over TLS as the same account that can write postgres.business.grid_test. Despite the matching table name it offers neither path in grid_other, rejects both submitted actions and verifies final rows independently. Follows the WS-09 invocation above.

单测已覆盖成员版本和节点目录等变化。原三节点回归不等于表格计划跨节点验收。独立应用包已验证 PostgreSQL 同名表可跨库读，写档案未覆盖的库拒绝审批及直写。

## WS-12 / WS-13 / WS-16 / WS-18 · 2026-12-19

跨库写入默认关闭。管理员逐库选择可提交、审批、直写的账号，仍须通过当前连接权限校验。原档案的凭据不复制，额外授权绑定租户、连接、父档案版本及目标表身份。撤销后再次授予也需重新审批。当前仅在隔离的账本测试中开放，管理界面和三节点链路待验收。

The owner ledger defaults to the original writer database. Explicit per-database submit, approve and direct actor sets intersect live connection permissions. The TLS PostgreSQL fixture grants database DML in both databases. It first verifies both paths denied, then submit only. Approval followed by revocation or replacement cannot execute. A fresh approval changes only grid_other. Run tests/workspace-write-postgres-native.py with --verify-grid-ledger --verify-result-preview as above. Management UI and cluster admission remain gated.

隔离 openGauss 验证了默认值、触发器拒绝及批量事务、并发和回滚。OpenSearch 2.19.3 验证映射、精确匹配、分页、截断和隐藏索引规则，超时使用模拟响应。真实受限账号和映射界面待验收。

The isolated openGauss native fixture passed including defaults, user triggers, concurrent execution and rollback. tests/fixtures/workspace/search.py passed on Docker OpenSearch 2.19.3 for mapping, exact term, bounded paging, clipping, hidden index naming and synthetic timeout. Restricted credentials and mapping UI remain pending.

编辑器、写入工作流和控制台共 480 个 Node 用例通过。收藏和对比仅保留在本次标签页内，对比按返回行序进行，不证明全表一致性。

The three Node suites sql-editor, workspace-writes and console passed 480 tests. Favorites and comparison stay in tab memory. Comparison uses returned row order and cannot certify table consistency.

## WS-16 / WS-17a · 2026-12-20

OpenSearch 2.19.3 在一次性 Docker 实例启用权限插件。受限账号可以读取 fixture，查询 privatefixture 的映射与文档必须返回 OPENSEARCH_PERMISSION_DENIED。验证索引及字段视图、精确匹配、分页上限、文档截断与模拟超时。模板由连接器提供，点击仅填入空编辑器。未连接业务环境。

Run the packaged application fixture with JDK 23 and a locally available opensearchproject/opensearch:2.19.3 image. The initial fixture without the security plugin only checked hidden names. The restricted account run passed both explicit denial checks, mapping, exact terms, offset, clipping and a synthetic timeout. The temporary container and its volumes are removed on exit. No cluster-wide index enumeration grant is assigned to this reader.

```sh
python3 -B tests/fixtures/workspace/search.py runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar
node --test --test-name-pattern='Native snapshot wizard' tests/ui/console.test.mjs
```

WorkspacePlanAdmissionTest and WorkspaceExtensionsTest verify SQL direct access does not enable publishing, offset changes or native administration. Native mutation execution is still disabled.

## WS-08 / WS-10 / WS-18b · 2026-12-20

验证环境使用 JDK 23、PostgreSQL 17 和本机三个隔离的 Ratis 进程。测试脚本在临时目录内建立专用库、账号和节点，退出时释放。未对开发环境启用写入。当前仅隔离验证模式允许非租户管理员使用新表格提交路由，租户仍只预览。单独的账本测试覆盖成员授权和撤销。混合版本的真实滚动升级与强制切主尚未验收。

Run the packaged PostgreSQL fixture with the options below. PG_BIN points to the PostgreSQL binaries. Both scripts and reports must stay outside active data directories.

```sh
python3 tests/workspace-write-postgres-native.py --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --pg-bin "$PG_BIN" --psql "$(command -v psql)" --java-home "$JAVA_HOME" \
  --verify-result-preview --verify-grid-ledger --verify-ratis --output "target/ws-$(date +%s)"
node --test tests/ui/workspace-writes.test.mjs
```

The first profile was rejected because the fixture writer held unrelated table privileges. A dedicated role fixed the setup. The first committed receipt lacked affectedRows. Grid success now reports the batch size after enforcing one affected row per change. The cluster scenario submits from A, replays the same request through C, verifies one notification, approves on B and attempts execution with B offline. No row changes until B rejoins. Execution through C commits one row and A rejects replay. The audit summary identifies B and omits the private value. The reviewer cannot read the audit. Transient contention was observed on a subsequent profile read. Only read-only checks retry that condition.

The separate ledger test actually changes the connection endpoint after approval. Execution rejects the stale revision and both final tables retain their expected values. Draft pagination, stable sorting and filtering operate on the loaded result only. A 101-row test edits the last page, changes sort order and filters the modified row. This does not implement server-side cursors.

Final combined report on 2026-12-20 passed 53 checks including the Ratis grid scenario. The later connection rebind case also passed independently with --verify-grid-ledger. The targeted Java suite passed 20 tests. The three Node suites passed 481 tests including the pagination change, which was made after packaging the cluster fixture.

### WS-08 tenant scope · 2026-12-20

隔离验收开关下，已有原生 SQL 权限的租户管理员通过租户写入身份复核连接归属、信任和写权限。普通成员仍走受限查询。模拟两个租户持有相同连接标识时，修复前另一租户审批人收到通知。修复后，通知、历史和单条回执均按计划租户隔离，重开账本后仍有效。普通成员受限查询生成可编辑结果的链路待完成。

The packaged PostgreSQL fixture with --verify-grid-ledger --verify-result-preview passed using synthetic tenant roles and a real isolated database. It verified denial for read-only and approval-only actors at snapshot issuance, submit-only actions for the writer, independent approval and tenant isolation after reopening the ledger. TenantSharedBoundaryTest verifies the two HTTP routes stay closed on an unverified shared directory. The Java group passed 21 tests. Positive tenant HTTP and cross-node tenant acceptance remain open. The prior 53 checks predate this change.
