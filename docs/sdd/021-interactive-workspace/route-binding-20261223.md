# WS-57 至 WS-59 · 复制路径与验证证据

2026-12-23 本机隔离验收。首次构建 6f0c5feaf6e56be13b7e5ae95580f2c96b153142ba41dd6ce1ba78b051ca091e 和复测构建 dc9f3b322a05f777799339fa2e96b023116bc87bf022bb5fea994ad3889bcea0 均覆盖 MariaDB 11.4.13 ROW/FULL、HBase 2.1.3 REST 有序变更表和 Java 8 单区 WAL 插件。下方为复测摘要。

## WS-57

ReplicationProfile 的 routeId 在产品和角色内唯一。默认取采集机制或 SNAPSHOT、TARGET_APPLY、STREAM_PUBLISH，SPI 可指定稳定标识。空声明继承内置角色，非空完整替换，重复标识拒绝。旧 sourceCapture 从路径及协议映射投影，保留 GaussDB EXPERIMENTAL_CDC。ReplicationDirectory.selectedSource 选择提供者路径，PipelineEngine 在多目标启动与恢复前核对 captureRouteId，防止切换工厂后复用旧位点。

## WS-58

同一路径条件同时满足，备选路径由提供者选择。ONLINE 允许在线衔接，不能推断全程无锁。MariaDB TABLE_READ_LOCK 需要读锁、复制权限、唯一副本 ID 和 ROW/FULL。rm_binlog_config 配置行指定 epoch，缺少配置行才可选择事务变更表。MariaRowLog 使用 MARIADB_ROW_V1。HBase 和追加源 QUIESCED 要求停写。另有 PROVIDER_MANAGED、NOT_APPLICABLE。版本范围参考 nativeProfiles 和提供者预检，报告只说明受测版本。

CAPTURE_ROUTE_CHANGED、CAPTURE_ROUTE_UNDECLARED、CAPTURE_ROUTE_REQUIRED 应停止并核查原配置。位点失效须重建一致基线并校验数据，禁止手改位点或自动降级。JournalBoundSource 分离宿主日志代次和源 epoch。

旧 HBase 应用变更表继续使用 ordered-feed-v1。旧 WAL 位点与其同名，无法安全判别，升级须停写，使用新 epoch 及 SeedFeed 在序号 0 建立 HBASE_WAL_V1 标记，重新建立基线后使用 wal-feed-v1 和 region/WAL 位点。不得覆盖旧头记录。单区实测范围不扩展到其他拓扑。

## WS-59

replicationReview 分列角色状态、展示状态和逐路径成熟度、证据。LIVE、SIMULATED、UNLINKED 与 DECLARED、EXPERIMENTAL 独立。92 个角色共 94 条路径中 5 条关联历史报告，另 89 条明确未关联。按产品、角色、路径、制品摘要、版本、拓扑和操作核对，历史证据不自动提升新制品等级。MySQL 源和 PostgreSQL 目标见[多目标验收](transfer-admission-20261223.md)。发布验收仍归 WS-50。

检查命令为 node tests/replication-console.cjs 和 python3 tests/replication-report-check.py <inventory.jsonl>，输入由 SourceCapabilityInventory --json 生成。Chrome 仅定向验证添加连接的五种图标。

```text
PASS WAL 1
PASS WAL 2
PASS WAL 3
PASS WAL 4
PASS WAL 5
PASS native WAL to HBase source, seeded row and resume
PASS HBase versioned insert, key change, delete, replay, conflict, gap and restart
PASS HBase snapshot, premature seal refusal, restart and receipt
PASS HBase change feed insert/update/delete, restart, missing event refusal
PASS HBASE /api/ templates, scoped reads and revocation
PASS HBASE /api/tenants/default/ templates, scoped reads and revocation
MARIADB_BINLOG_RESUME_VERIFIED
PASS H2_DATABASE -> PostgreSQL snapshot, rollback, replay and resume
PASS H2_DATABASE snapshot, ordered insert/update/delete, resume and gap
PASS PostgreSQL WAL confirms one insert, update and delete
PASS packaged local journal task crash, restart and target readback
PASS Native Tab navigation stays in the login dialog and Escape keeps login required
PASS Connection product catalog and picker use the same AGE, HBase, OpenSearch, Elasticsearch and Qdrant icons
```
