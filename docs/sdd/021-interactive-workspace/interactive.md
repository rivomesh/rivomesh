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

### WS-08 / WS-09 · 租户成员受限查询与审批 · 2026-12-20

在隔离的 PostgreSQL 17.5 和独立单机控制器上执行上述 `--verify-grid-ledger --verify-result-preview`。先建立三个成员、连接和写入档案，再离线迁移默认租户。只读成员查询成功且无编辑引用，提交人访问原生 SQL 返回 403。受限查询生成行引用，提交人只能提交，重复请求返回同一申请。独立审批后提交人执行，重新查询确认指定主键已变更。单机 HTTP 验收通过。集群验收单列在 WS-10。

PostgreSQL bounded reads cast values and limit text length. The connector describes the allowed projection without fetching extra rows and verifies its base columns, key and original statement. The first run exposed missing lineage on those casts. The corrected run passed, including truncated results without references, using artifact f4214e8e39d57b06d7fb4b5bfc9e82a1f450a31939fa0d630a3d486d36e9befd. 481 Node tests passed, including the tenant draft route, database binding and cancellation on tenant switch. The Java group passed 29 tests with three environment-dependent skips. The isolated gate remains required. Production enablement depends on WS-10 and WS-19.

### WS-10 / WS-18 / WS-19 · 滚动升级与预估计划 · 2026-12-20

使用 `git archive 0bc9fbba` 解包至独立目录，按当前构建命令生成旧版 JAR。运行上文三节点 PostgreSQL 命令并追加 `--previous-grid-artifact "$OLD_JAR"`。三个控制器和数据库均使用临时目录和回环端口。先核对旧节点实际注册的 JAR 摘要，然后验证新版入口拒绝混合版本计划、旧节点拒绝提交。替换回来后 A 预览和提交，B 审批，强制结束当选主进程，等待两个存活节点确认更高任期。原主重入后申请保持不变。再关闭 B、以停用网格写入的配置重启 B、恢复 B。停用期间可读取申请，执行被拒绝，表值未改。C 执行，重复请求被拒绝，检查原文权限、审计脱敏和最终行。

The first run passed 57 checks with artifact 692377332691cd720d89940d021f58b7daf72e31f226d8cbf888fd6d3beebbcd. A second run with 8ff25c8e889d0de30655113240da4dd7e0c4efdfc05c6a9778b2aad9e01c7ed4 added an interrupted response. The client consumed only the first byte of the execution receipt and retrieved identical committed receipts on A and B. All grid checks passed before a later unrelated account fixture encountered CONTROL_STORE_UNAVAILABLE during login. The login fixture now waits with bounded backoff only on that explicit 503. No execution retry was added.

预估计划仅对登记能力的原生查询入口开放。PostgreSQL 连接器仅从已解析的单表列名、模式、表名、可选 LIMIT 重建预估语句。隔离实库返回 QUERY PLAN 且没有行引用。拒绝分析执行、写语句、函数和多语句。受限成员不展示入口，打开预估计划不会进入 SQL 变更流程。收藏和本页对比仍仅在当前页内保留。

Chrome 159 verification using the second artifact and `--interactive` reported zero workspace module requests before entering the workspace, 20 scripts and 465254 encoded bytes after entry. The baseline was 20 scripts and 464761 bytes. Single load and workspace open measurements were 532.7 ms and 13.5 ms. Across 25 samples on five tabs with 100 rows, 20 columns and 10000 completion candidates, feedback P95 was 38.6 ms and completion P95 was 17.4 ms. These are local observations. The targeted estimate and tenant scope browser-model tests passed, with 481 tests in the Node group.

## 2026-12-20 · WS-10 / WS-12 / WS-13 / WS-15 / WS-17 / WS-19

以下记录补充前几轮的限制。测试未连接现有业务数据，没有发布或改变默认开关。候选 SHA-256 为 `71228bc4e6666196064b45846d3b4b6fa9e20f99f2f7bce00f1974770c4eca04` 的 PostgreSQL 17.5 单机与三节点回归通过 59 项。使用实施手册 P 命令，追加 `--verify-grid-ledger --verify-result-preview --previous-grid-artifact "$OLD_JAR"`，旧包由 0bc9fbba 构建。切主后若通知流首帧显式标记不可用，测试继续等同一条流的恢复事件，超时仍失败。关闭网格写入的节点保留已审批申请，再启用后仅执行一次。回执响应中断时两个节点读到相同结果。

Chrome 159 on macOS, five tabs, 100 × 20 cells, 10,000 candidates, 25 samples. Running `node tests/ui/workspace-cold.mjs "$CHROME" "$ARTIFACT" --interactive` gave 0 eager workspace modules, 20 scripts, 465254 encoded bytes, 389.5 ms load and 11.1 ms open. Cell feedback P95 was 40.6 ms and completion P95 was 16.7 ms. The browser verified the editor label, F2, Escape and focus restoration on both cancel and commit. Local timings are observations, not a production SLA.

第二个候选包 `4a5450fd83f6ca4516d2f34d1f458f4caa347d8ffb76a592dcaee44ee9e2327a` 包含跨库接口与以下连接器内部能力。使用临时容器、随机回环端口和一次性账号，结束后删除用例自己创建的容器及匿名卷。命令在仓库根执行。仅测试夹具编译在包外。

```sh
for fixture in mysql nosql kafka pulsar search; do
  python3 -B "tests/fixtures/workspace/$fixture.py" "$ARTIFACT" || exit 1
done
```

- MySQL 8.4 与 Connector/J 8.4 使用两种 useAffectedRows 模式。相同值分别返回匹配 1 行或改变 0 行。先锁定并核对原值，再区分未改动、已改动和冲突。乱序输入的完整二列主键按索引顺序绑定。仅接受明确的非空唯一键或主键，不完整键、无键、可空唯一键、MyISAM 与触发器表拒绝。验证缺省值、同键前缀的其他行和事务回滚。初次建触发器因权限失败，仅在临时实例禁用 binlog 后重跑。该内部方法要求能完整查看触发器的授权环境。未登记为通用写入器。
- PostgreSQL 的结果编辑仍限制为单个整数主键。openGauss 的实测范围见上文。未验证的键组合保持只读，禁止以 MySQL 测试代替其他数据库验证。
- Redis 7.4.2 检查字符串类型、原值、精确过期时间，更新保持 TTL。修改过期时间、已过期、旧值及类型冲突均不覆盖。MongoDB 8.0 按标量 ID 和 Long 版本更新并原子递增，旧版本、数组、缺失文档和未授权集合不写入。
- Kafka 3.9.2 按分区、偏移及毫秒时间戳定位。读取前后检查验证组成员及位点，拒绝正文越权。另一个隔离主题验证单执行者已持久化认领。发送后模拟应答丢失，重新打开账本保留未知状态，修改摘要被拒绝。再提交另一笔正常请求，重复读取回执后 broker 总消息数仍为 2。
- Pulsar 按 ledger 和 entry 定位。原订阅零消费者、积压 1 条，测试结束后订阅集合不变。两种消息源均由真实控制器保存并通过 HTTP 读取，拒绝普通查看者和请求中的正文、组名及超限参数。工作区仅投影分区、位置、时间、大小。旧版协议层验证不再是唯一覆盖。
- OpenSearch 2.19.3 验证真实受限账号、映射与分页。用另一个测试账号针对具体索引核对 UUID，按序号与主分片任期提交两个更新，得到有序的 200 与 409 回执。回读确认仅第一条改变。

These are isolated connector and ledger checks. The MySQL grid route was added later. Non-relational changes have no registered public mutation route. The Kafka claim assumes exclusive ownership and a server-issued approval ID. It does not provide a distributed exactly-once guarantee. OpenSearch only covers default routing. SQL permissions do not grant message publication or operational privileges.

### WS-13

独立验证模式下平台管理员可在写入所属节点配置额外数据库。接口绑定连接修订、父档案和预期授权版本。A 预览并申请，B 审批，C 执行。额外库与原库分别查询同名表，只有额外库改变。验证初始无权、非管理员拒绝、非所属节点拒绝、旧版本冲突和撤权。首次新套件在上述用例通过后，后续旧版拒绝测试碰到 WORKSPACE_WRITE_BUSY。测试增加读取已批准状态的先决检查。UI 单独验证选择非默认库、保留既有审批账号和显式保存。未向租户管理员开放平台档案管理。

### WS-11

仍需独立分布式 GaussDB CN、可跨 DN 建表与注入断连的测试账号。测试矩阵包含分布键完整或缺失、主键是否覆盖分布键、同分片与跨分片、并发更新、提交前后 CN 断连及回执丢失。分别核对实际行、审批版本、未知结果和无重放。单机开发镜像和原业务连接不能证明分布式行为，本轮未执行，也未登记写能力。

离线执行 `java --class-path "$ARTIFACT" tests/fixtures/workspace/GaussGridPreflight.java --self-test`，Temurin 21.0.13.1 通过。拒绝单机、直连 DN、仅一台 DN 及分布列不符的样例。这是离线断言，没有登记真实数据库版本。

For a dedicated CN only, set WS021_TEST_PASSWORD through the test secret manager and replace --self-test with the host, port, database, login and trusted CA file as separate arguments. Database and login names must start with ws021_. Pre-create ws021.single_key, ws021.tuple_key and ws021.no_key with first-column hash distribution, and primary keys on the first column, first two columns and no key respectively. The probe checks metadata under a read-only transaction and rolls it back. Passing this step alone does not qualify cross-shard reads, commits or CN failure recovery.

### Regression commands and isolation

The full UI command `npm --prefix tests/ui test` passed 511 tests. The Java selection J ran 97 application tests, with 6 skipped and no failures. `python3 tests/workspace-extension-install.py --artifact "$ARTIFACT"` verified dynamic TABLE, JSON and uninstall variants with the same artifact and unchanged unrelated result. Documentation verification used a temporary index including implementation files and new fixtures, excluding unrelated local drafts.

### WS-19 final regression · 2026-12-20

- `4a5450fd83f6ca4516d2f34d1f458f4caa347d8ffb76a592dcaee44ee9e2327a` passed 60 PostgreSQL checks in the subsequent full run including the three-node grant and same-name table assertions. The previously unavailable notification stream and account checks passed. No production request was retried.
- Temurin 21.0.13.1, macOS arm64. Ran the CONTRIBUTING verify command offline in a temporary source snapshot. The app suite reported 1323 tests, 40 skipped and one failure. The legacy Ratis fixture expected per-node account activation to succeed even though this would fork the credential revision. The updated test requires HTTP 409 with RATIS_SHARED_ACCOUNT_REQUIRED, unchanged revision, both HTTP audit events on the other entry and no committed activation. No production authorization check changed.
- Repeated verify with `-Dtest=RatisRoutedCommandsTest#acceptsOfflineStopAtAnotherEndpointAndNeverRelaunchesTheOwnerWorker -Dsurefire.failIfNoSpecifiedTests=false`. The failing case and packaging passed. This was a targeted rerun, not a second full suite.
- Chrome on the first Temurin build measured 50.2 ms edit P95. Changed ordinary cell commit and cancel to replace just the edited row. Sorted and filtered pages still rebuild. Repeated verify with `-Dtest=ConsoleAssetsTest -Dsurefire.failIfNoSpecifiedTests=false`, passed. Final local UI candidate SHA-256 `fc0fbd5187412e3d72dafa1056584edcf65a7e1170f615968e0b34712bde613f`. The full npm suite passed again, 511 tests, no skips. Chrome 159 reported 289.5 ms load, 10.5 ms open, 0 eager modules, 20 scripts, 465254 bytes, 18.7 ms cell P95 and 17.6 ms completion P95. The harness checks that editing keeps the next row mounted and enabled.

本轮的 60 项实库与集群测试、511 项 UI 测试及真实浏览器性能测试使用上述各自的构建。最终前端改动后未重复完整 Java 套件。40 个跳过项不计通过。表格写入继续保留显式验证开关，不随验收标记自动上线。

### 2026-12-20 · 表格编辑按权限默认可用 / Grid access by default

此条取代上文候选版本中关于实验性开关的说明。普通启动即可使用符合条件的 PostgreSQL 结果编辑。只读账号没有写权限，保存仍需有效写入档案。非默认库仍须逐库授权。没有变更既有账号、档案或连接权限。

Artifact `88f2e55be7c1b6fcc6f32e01f5af27e747dfa7437b04e6b6d3abb92ff9ab4b81` passed 60 checks with PostgreSQL 17.5 and three Ratis nodes, using the WS-19 command above. All fixture controllers and the ledger probe start without a grid feature flag. The test option --verify-grid-ledger selects test cases only. The offline owner refuses execution, the original approval remains available after restart, and a lost response does not trigger another commit. The targeted Java build ran 32 tests with three skipped and no failures.

## 连接账号与表格变更

本节取代上文表格编辑依赖独立写入档案的旧流程。连接已保存的数据库账号必须具备实际操作权限。新增、双击修改、选择行删除都先修改草稿，保存后核对 SQL 模板和绑定值，填写原因后再提交或执行。

| 数据工作区权限 | 表格操作 |
| --- | --- |
| 只读 | 查询，无编辑引用 |
| 提交变更 | 生成申请，获得另一人审批后由提交人执行 |
| 审批变更 | 审批其他人的申请，单独授予该权限不会开放编辑 |
| 直接执行 | 核对预览后执行，保留审计和回执 |

默认范围为连接默认库。其他库须按账号及操作逐库授权。旧的跨库授权绑定独立档案，不自动转为连接授权。旧表格申请缺少查询时的物理表证据，需重新查询和提交。旧结构化 API 与 DDL 档案保留兼容性，不参与新表格计划。

PostgreSQL 表格编辑支持受限的普通单表。可用完整列的单表查询，例如 `SELECT * FROM business.stock LIMIT 50`。表需具备单列整数主键、整数或文本字段，排除触发器、默认值、生成列、未验证的索引、外键和行安全策略等不支持的结构。结果有截断、脱敏或无法确认列来源时保持只读。每批最多 16 行，冲突回滚整批，提交结果未知时禁止自动重放。集群首次绑定可编辑结果时沿用 SQL 写入节点分配方式。

本轮隔离验收使用 PostgreSQL 17.5，报告 `target/ws-1797733129`，应用 SHA-256 为 `9661d2b3b65bd88034d7c0ad3a7208538065c7630a9a6ceaf7eef999bb9c617b`。单机和三节点共通过 62 项，包括首次空表结果自动绑定、混合变更、同名换表拒绝、撤权、重启和跨节点回执。前端 512 项通过。Java 定向测试共 32 项，跳过 3 项。

### 2026-12-20 · 连接账号表格编辑扩展

| 产品 | 已验证的范围 | 保持只读的示例 |
|---|---|---|
| PostgreSQL 17.5 | 支持上述结构及内置整数或文本的普通单列非唯一 B-tree 索引，提交前重新核对索引身份 | 表达式索引、部分索引 |
| openGauss 7.0.0-RC3 | PG 兼容库、行存 Astore，单列整数主键及支持的整型和文本列 | 未经验证的存储格式 |
| MySQL 8.4 | InnoDB、单列有符号 BIGINT 主键，支持 BIGINT 和 utf8mb4 VARCHAR（最多 8192 个字符）列 | 无法完整核对物理表、触发器或外键 |
| SQL Server 2025 | 显式指定模式的单表全列查询，非自增单列 BIGINT 主键，列类型为 BIGINT、NVARCHAR、DECIMAL 或 NUMERIC | 联表、筛选条件、外键、启用的触发器、元数据不足或版本缺少所需系统字段 |
| 分布式 GaussDB | 已注册，限下文所列 HASH 表。仅通过模拟事务和实库只读验证 | 复合键、全局二级索引、无法验证的结构 |

MySQL 提交变更前需要能读取 InnoDB 元数据并证明触发器可见性。仅可验证逻辑主键时，有工作区编辑权限的用户可编辑草稿和预览参数化 SQL。没有物理表身份的计划不提供审批或执行操作。文本旧值按字节比较，大小写和尾随空格变化都会阻止覆盖。请勿为启用表格编辑而扩大生产账号权限。各产品仅在能证明单表完整列来源、物理身份和操作授权时提供编辑。旧版独立写入档案不适用于新表格流程。

只读复核命令为 `python3 tests/fixtures/workspace/gauss_catalog.py --connection local-gaussdb`。通过本机开发控制器对默认库执行两条固定的系统目录 SELECT，保留平台审计。GaussDB Kernel 505.2.1.SPC0800，3 CN、3 DN。样本中 1,546 张持久化哈希表有 130 张无有效主键。1,416 张有主键，其中 1,415 张覆盖分布键，1,359 张按顺序完全匹配，1,175 张完全匹配且为单列 int4 或 int8。统计不能证明可编辑性。未执行写入、建表、断连或复制槽操作。WS-11 仍待独立测试库验收。

本次隔离回归报告为 PostgreSQL 单机及三节点 `target/ws-1797734117`（62 项）和 openGauss `target/ws021oggrid.json`（11 项）。MySQL 8.4 隔离夹具通过存储引擎、影响行数、混合保存及冲突回滚验证。前端最终 512 项通过，包含批量删除超限保护与撤销后的行序恢复。Java 定向测试 29 项通过，3 项跳过。未更新开发服务。

### WS-11 · CN 与主键类型复核

通过当前节点名与协调节点目录匹配，确认连接落在 CN。1,415 张主键覆盖分布键的表均使用可用普通主键索引。另 1 张主键未覆盖分布键的表使用全局二级索引（`pg_class.relkind='G'`），符合[分布式 ALTER TABLE 约束](https://support.huaweicloud.com/distributed-devg-v8-gaussdb/gaussdb-12-0509.html)及[PG_CLASS 定义](https://support.huaweicloud.com/intl/zh-cn/distributed-devg-v8-gaussdb/gaussdb-12-0929.html)。专用普通索引夹具拒绝全局二级索引及不可用主键。现有目录检查不提供表格写入执行器。WS-11b、WS-11c 仍未通过。

### WS-11b · 分布式表格写入候选实现

手写 SQL 继续执行原有权限、审批和数据库规则。表格自动生成 DML 另行验证行身份，暂限普通 HASH 行存表、单列整数主键与分布键一致、普通 B-tree 主键索引、无额外索引、默认值、触发器、行安全策略及其他约束。只接受可验证的整型或文本列，禁止改键。绑定数据库、会话账号、兼容模式、物理表、主键索引、分布键、节点组和节点列表。在同一 CN 连接内锁表前后、提交前复核。每条语句必须只影响一行。提交应答丢失返回未知，禁止自动重放。

只读目录采样发现本库为 MYSQL 兼容模式。部分行存表没有显式 storage_type 选项。候选规则要求 orientation=row、普通 B-tree 主键且无明确的非 Astore 存储设置。目录初筛 88 张，列类型也满足条件的有 1 张。该数字不代表实库写入已验证。

执行 `sh tests/fixtures/workspace/gauss-grid-offline.sh "$ARTIFACT"` 检查应用包内的三个 SPI 注册及模拟 JDBC 事务。表格编辑已注册，提交前逐行核对最终值，发生隐式转换或回读不符时回滚。普通 SQL 与 CDC 逻辑保持不变。跨 DN 写入、并发、断连、回执与实际行核对仍需独立测试集群。

本机开发环境已通过镜像、数据卷及任务断点核对。以已授权连接显式指定数据库，对结构符合要求的表运行带模式名的单表查询及 `LIMIT 0`，返回零行、来源验证成功并取得编辑引用。未指定数据库时没有编辑引用。未向业务库提交变更，WS-11 继续保留实库事务验收项。

### WS-12d · 连接器表格编辑复核

本地开发环境的 44 种连接产品中，5 种声明工作区写入能力，与应用包中来源解析、变更计划和写入执行器的注册一致。其余 39 种没有这组通用表格编辑适配器。清单核对不代表各产品均已做实库写入测试。

隔离 SQL Server 2025 通过中文、定点小数、空值、混合提交和并发冲突回滚测试。更新开发环境后，对 MySQL demo_source.orders 及 SQL Server 的 rivo_source.dbo.orders、rivo_target.preview.orders 只执行查询和预览。三处均返回编辑引用和增删改三条计划。MySQL 示例连接仅可预览，SQL Server 两端在测试管理员下均返回直接执行及提交审批。未提交现有连接的计划。

### WS-11 / WS-12d · 单表编辑和连接器复核

分布式 GaussDB 原规则先拒绝了 TIMESTAMP WITHOUT TIME ZONE 和 SMALLINT，随后还会拒绝普通二级索引和默认值。新规则保留单列整型主键与 HASH 分布键一致的要求。新增两种非键类型，绑定时显式转换，时间戳格式为 `YYYY-MM-DD HH:mm:ss`，可带 1 至 6 位小数。允许通过目录校验的单列普通整型非唯一 B-tree 索引和有限的默认表达式（整数、简单字符常量和 pg_systimestamp）。索引和默认表达式参与结构指纹。新增时仍须提供完整行，可空列可显式设为 NULL。没有验证分布式业务库写入。

运行 `tests/fixtures/workspace/WorkspaceInventory.java` 时将应用包及部署使用的驱动加入类路径。检查每个产品的来源识别、计划、写入和对外声明是否匹配。本次 44 种租户连接中，8 种有表格编辑适配器（含 MariaDB 11.4、Percona Server 8.4 和 TiDB 8.5），另外 36 种如下。CSV 和 Parquet 为独立文件入口，未计入 44 种。清单检查不验证远程服务是否可用。

| 工作区入口 | 数量 | 产品 |
|---|---:|---|
| SQL，无表格编辑器 | 19 | Apache AGE、ClickHouse、Cloudberry、DM、Doris、GBase 8a / 8c / 8s、Greenplum、H2、Hive、IBM Db2、Kingbase、OceanBase、Oracle、Oscar、PolarDB、SAP HANA、StarRocks |
| 原生数据浏览 | 5 | HBase、MongoDB、OpenSearch、Qdrant、Redis |
| 消息浏览 | 2 | Kafka、Pulsar |
| 流目录 | 2 | NATS JetStream、Redis Streams |
| 未注册工作区浏览入口 | 8 | ActiveMQ Artemis / Classic、EMQX、IBM MQ、RabbitMQ / Queue / Stream、RocketMQ |

后续设计见[对象浏览、详情、指标与消息工作区](resource-explorer.md)。首批已实现的范围和缺口见[统一工作区](unified-workspace.md)。

## WS-48

2026-12-21 本机 Chrome 159，隔离控制器、全新浏览器配置。运行 `node tests/ui/workspace-cold.mjs "$CHROME" "$ARTIFACT" --interactive`。冷启动和打开各采样一次，其他指标各 25 次，使用第 95 百分位。预算用于发现本地回归，不能推算生产网络耗时。

| 项目 | 实测 ms | 测试上限 ms |
| --- | ---: | ---: |
| 冷启动，工作区模块预加载 0 项 | 285.6 | 4000 |
| 登录后首次打开工作区 | 12.5 | 2000 |
| 5 标签，100 行 × 20 列，编辑反馈 | 17.0 | 150 |
| 左右滚动至宽表边缘 | 16.7 | 100 |
| 10000 项候选补全 | 16.7 | 100 |
| 2000 个已加载未展开对象，筛选和清空 | 86.6 | 250 |

`node tests/ui/browser-layout.mjs "$CHROME" "$BUILT_CONSOLE"` 使用含生成资源的 console 目录。首个工作区脚本响应 503 后从页面重试，375、768、1280 像素宽度无页面级横向溢出。宽表允许容器内部滚动。交互脚本验证 F2、Escape、双击、确认后焦点和无关行保持。console.test.mjs 验证不同租户、修订、标签和数据库的草稿隔离，方言配置不兼容时回退、过滤未展开对象及恢复祖先。workspace-writes.test.mjs 验证撤销、预览和分页行定位。
