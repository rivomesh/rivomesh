# RivoMesh 连接器抽象清单

[返回架构说明](./rivomesh-repository-and-connector-architecture.md) · [放大查看服务接口图](./rivomesh-connector-abstractions.svg)

![连接器服务接口分组](./rivomesh-connector-abstractions.svg)

## 如何读这份清单

按 `connector-api` 和 `connectors` 各模块的 `src/main/java` 声明统计，包含非公开类型与内部回调。排除测试、运行时内部实现、普通具体类、枚举和记录。`ConnectorProvider` 专门负责消息目标，各角色可以独立实现。

| 范围 | 顶层接口 | 顶层抽象类 | 嵌套接口 | 嵌套抽象类 | 合计 |
|---|---:|---:|---:|---:|---:|
| `connector-api` | 103 | 12 | 167 | 2 | 284 |
| `connectors` | 5 | 13 | 50 | 3 | 71 |
| 合计 | 108 | 25 | 217 | 5 | 355 |

图中按职责分组，点号表示嵌套类型。注册数来自 `connectors/**/src/main/resources/META-INF/services`，按实现类全名去重。实际加载范围取决于部署时的类路径。下表的横线表示未找到该类型的直接服务声明。

## 从服务接口查实现

### 采集与恢复

- [`DatabaseSourceProvider`](../connector-api/src/main/java/io/github/rivomesh/api/DatabaseSourceProvider.java#L17)（18）　`Db2SourceProvider`、`DmSnapshotProvider`、`GaussDbSourceProvider`、`Gbase8cSourceProvider`、`HiveSourceProvider`、`KingbaseSourceProvider`、`MongoSourceProvider`、`MysqlSourceProvider`、`OpenGaussSourceProvider`、`OracleSourceProvider`、`OscarSnapshotProvider`、`PostgresqlSourceProvider`、`SqlISnapshotProvider`、`Gbase8aSourceProvider`、`RedisSourceProvider`、`H2SnapshotProvider`、`HanaProvider`、`SqlServerSourceProvider`
- [`MessageSourceProvider`](../connector-api/src/main/java/io/github/rivomesh/api/MessageSourceProvider.java#L10)（11）　`ArtemisSourceProvider`、`ClassicSourceProvider`、`EmqxSourceProvider`、`IbmMqSourceProvider`、`JetStreamSourceProvider`、`KafkaSourceProvider`、`PulsarSourceProvider`、`RabbitQueueSourceProvider`、`RabbitStreamSourceProvider`、`RedisStreamsSourceProvider`、`RocketSourceProvider`
- [`PublishedAppendFeed`](../connector-api/src/main/java/io/github/rivomesh/api/PublishedAppendFeed.java#L7)（5）　`ClickHouseReader`、`DorisReader`、`Gbase8aReader`、`HiveReader`、`StarRocksReader`
- [`HistoricalStartProvider`](../connector-api/src/main/java/io/github/rivomesh/api/HistoricalStartProvider.java#L6)（3）　`OracleHistoricalStartProvider`、`PostgresHistoricalStartProvider`、`SqlServerHistoricalStartProvider`
- [`HistoricalStartProvider.FlatOption`](../connector-api/src/main/java/io/github/rivomesh/api/HistoricalStartProvider.java#L8)（1）　`MysqlFlatHistoricalStart`
- [`LegacySourceOptionGroup`](../connector-api/src/main/java/io/github/rivomesh/api/LegacySourceOptionGroup.java#L7)（1）　`GaussDbCaptureOptions$Profile`
- [`SourceCaptureRecoveryProvider.Provider`](../connector-api/src/main/java/io/github/rivomesh/api/SourceCaptureRecoveryProvider.java#L54)（1）　`GaussCaptureRecovery`
- [`SourceSchemaMigrationProvider`](../connector-api/src/main/java/io/github/rivomesh/api/SourceSchemaMigrationProvider.java#L14)（2）　`GaussDdlWorkflow`、`MysqlDdlWorkflow`

### 全量、目标与保真

- [`CatalogSnapshotProvider`](../connector-api/src/main/java/io/github/rivomesh/api/CatalogSnapshotProvider.java#L15)（3）　`ClickHouseSourceProvider`、`DorisSourceProvider`、`StarRocksSnapshotProvider`
- [`NativeSnapshotProvider`](../connector-api/src/main/java/io/github/rivomesh/api/NativeSnapshotProvider.java#L16)（6）　`ApacheAgeSnapshotProvider`、`ElasticsearchSnapshotProvider`、`OpenSearchSnapshotProvider`、`QdrantSnapshotProvider`、`HBaseSnapshotProvider`、`NebulaProvider`
- [`SnapshotFileProvider`](../connector-api/src/main/java/io/github/rivomesh/api/SnapshotFileProvider.java#L13)（2）　`ParquetSnapshotProvider`、`CsvSnapshotProvider`
- [`AnalyticalTargetProvider`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalTargetProvider.java#L13)（5）　`ClickHouseTargetProvider`、`DorisTargetProvider`、`Gbase8aTargetProvider`、`HiveTargetProvider`、`AtomicClickHouseProvider`
- [`StatefulTargetProvider`](../connector-api/src/main/java/io/github/rivomesh/api/StatefulTargetProvider.java#L13)（2）　`MongoTargetProvider`、`RedisTargetProvider`
- [`ConnectorProvider`](../connector-api/src/main/java/io/github/rivomesh/api/ConnectorProvider.java#L10)（12）　`ArtemisTargetProvider`、`ClassicTargetProvider`、`EmqxTargetProvider`、`IbmMqTargetProvider`、`JetStreamProvider`、`KafkaTargetProvider`、`PulsarTargetProvider`、`RabbitQueueTargetProvider`、`RabbitStreamTargetProvider`、`RedisStreamsTargetProvider`、`RocketTargetProvider`、`HttpReceiptProvider`
- [`FidelityProvider`](../connector-api/src/main/java/io/github/rivomesh/api/FidelityProvider.java#L9)（20）　`ClickHouseBusinessRows`、`CloudberryBusinessRows`、`Db2Rows`、`DmRows`、`DorisBusinessRows`、`GaussRows`、`Gbase8aBusinessRows`、`Gbase8cRows`、`Gbase8sRows`、`GreenplumBusinessRows`、`H2Rows`、`HanaRows`、`HiveBusinessRows`、`KingbaseRows`、`OpenGaussRows`、`OracleRows`、`OscarRows`、`PostgresRows`、`SqlServerRows`、`StarRocksBusinessRows`
- [`TargetPreflightAdvisor`](../connector-api/src/main/java/io/github/rivomesh/api/TargetPreflightAdvisor.java#L13)（1）　`GaussDistributionReview$Advisor`

### JDBC 写入与回执

- [`JdbcTargetProvider`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetProvider.java#L12)（5）　`OscarTargetProvider`、`PostgresqlTargetProvider`、`PostgresTextProvider`、`H2JdbcTargetProvider`、`HanaTargetProvider`
- [`JdbcTargetProvider.LegacyBusinessCatalog`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetProvider.java#L36)（1）　`GaussTargetBusinessCatalog`
- [`JdbcTargetProvider.LegacyReceiptProfile`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetProvider.java#L14)（1）　`OpenGaussReceiptProfile`
- [`JdbcTargetProvider.NativeReceiptProfile`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetProvider.java#L48)（1）　`GaussLegacyTargetLayout`
- [`JdbcTargetPairing`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetPairing.java#L11)（9）　`PostgresqlNativeTargetPairing`、`MariaDbNativeTargetPairing`、`MysqlNativeTargetPairing`、`OceanBaseNativeTargetPairing`、`OpenGaussOracleProfile`、`OracleMysqlTargetPairing`、`PerconaNativeTargetPairing`、`PolarDbNativeTargetPairing`、`TidbNativeTargetPairing`
- [`JdbcTargetObjectMigration`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetObjectMigration.java#L13)（1）　`MysqlTargetObjectMigration`
- [`JdbcWritePermissions.Provider`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWritePermissions.java#L34)（2）　`OpenGaussWritePermissions`、`MysqlWritePermissions`
- [`JdbcLegacyWriter`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcLegacyWriter.java#L13)（1）　`MysqlTargetCatalog`
- [`JdbcSessionWriter`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcSessionWriter.java#L9)（1）　`OceanBaseMysqlWireProfile`

### 连接、协议与方言

- [`JdbcEndpointProfile`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcEndpointProfile.java#L8)（2）　`GaussDbEndpointProfile`、`OpenGaussEndpointProfile`
- [`JdbcUrlProtocol`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcUrlProtocol.java#L6)（1）　`PgUrlProtocol`
- [`JdbcSessionProvider`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcSessionProvider.java#L9)（6）　`Db2JdbcSession`、`GaussDbJdbcSession`、`OracleJdbcSession`、`PostgresqlJdbcSessionProvider`、`SqlIJdbcSession`、`SqlServerJdbcSession`
- [`JdbcVendorProfile`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcVendorProfile.java#L9)（7）　`Db2ConnectionProfile`、`DmConnectionProfile`、`Gbase8cJdbcProfile`、`KingbaseJdbcProfile`、`SqlIConnectionProfile`、`OracleVendorProfile`、`SqlServerVendorProfile`
- [`JdbcAnalyticalProfile`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcAnalyticalProfile.java#L10)（3）　`Gbase8aTargetProvider`、`CloudberryProfile`、`GreenplumProfile`
- [`MysqlWireProfile`](../connector-api/src/main/java/io/github/rivomesh/api/MysqlWireProfile.java#L12)（1）　`OceanBaseMysqlWireProfile`
- [`JdbcCaptureCompatibility`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcCaptureCompatibility.java#L10)（1）　`GaussCaptureCompatibility`
- [`JdbcConnectionReview`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcConnectionReview.java#L9)（1）　`MysqlConnectionReview`

### 工作区与连接命令

- [`WorkspaceExtension`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceExtension.java#L11)（56）　`AgeGridWriter$Estimate`、`AgeGridWriter$Origin`、`AgeGridWriter$Planner`、`CloudberryTableWorkspace$Lineage`、`CloudberryTableWorkspace$Plan`、`DmTableWorkspace$Lineage`、`DmTableWorkspace$Plan`、`GaussDbGridOrigin`、`GaussDbGridPlan`、`Gbase8STableWorkspace$Lineage`、`Gbase8STableWorkspace$Plan`、`Gbase8cGrid`、`Gbase8cGrid$Plan`、`Gbase8cGrid$PlanEstimate`、`GreenplumTableWorkspace$Lineage`、`GreenplumTableWorkspace$Plan`、`IbmDb2TableWorkspace$Lineage`、`IbmDb2TableWorkspace$Plan`、`KingbaseGrid`、`KingbaseGrid$Plan`、`KingbaseGrid$PlanEstimate`、`MariaDbGrid`、`MariaDbGridPlan`、`MysqlGrid`、`MysqlGridPlan`、`OceanBaseWorkspace$Grid`、`OceanBaseWorkspace$Plan`、`OpenGaussChangePlan`、`OpenGaussResultOrigin`、`OracleTableWorkspace$Lineage`、`OracleTableWorkspace$Plan`、`OscarTableWorkspace$Lineage`、`OscarTableWorkspace$Plan`、`PerconaWorkspace$Grid`、`PerconaWorkspace$Plan`、`PolarDbWorkspace$Grid`、`PolarDbWorkspace$Plan`、`PostgresChangePlan`、`PostgresResultOrigin`、`PostgresResultOrigin$PlanEstimate`、`SapHanaTableWorkspace$Lineage`、`SapHanaTableWorkspace$Plan`、`TidbWorkspace$Grid`、`TidbWorkspace$Plan`、`ElasticsearchDocumentMutation`、`JetStreamPublication`、`KafkaWorkspacePublication`、`MongoDocumentMutation`、`RedisStreamPublication`、`RedisStringMutation`、`H2Grid`、`H2Grid$Plan`、`H2Grid$PlanEstimate`、`SqlServerGrid`、`SqlServerGridPlan`、`PulsarWorkspacePublication`
- [`DataWorkspaceProvider`](../connector-api/src/main/java/io/github/rivomesh/api/DataWorkspaceProvider.java#L12)（2）　`MongoSourceProvider`、`RedisSourceProvider`
- [`JdbcWorkspaceProvider`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWorkspaceProvider.java#L10)（13）　`Db2Catalog`、`DmCatalog`、`Gbase8cWorkspaceProvider`、`Gbase8sCatalog`、`KingbaseWorkspaceProvider`、`OscarSnapshotProvider`、`PostgresqlWorkspaceProvider`、`DorisSourceProvider`、`StarRocksSnapshotProvider`、`H2WorkspaceProvider`、`HanaProvider`、`OracleWorkspaceProvider`、`SqlServerWorkspaceProvider`
- [`JdbcWorkspaceWriteProvider`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWorkspaceWriteProvider.java#L11)（22）　`AgeGridWriter`、`CloudberryTableWorkspace$Writer`、`DmTableWorkspace$Writer`、`GaussDbGridWriter`、`Gbase8STableWorkspace$Writer`、`Gbase8cGrid$Write`、`GreenplumTableWorkspace$Writer`、`IbmDb2TableWorkspace$Writer`、`KingbaseGrid$Write`、`MariaDbGridWriter`、`MysqlGridWriter`、`OceanBaseWorkspace$Writer`、`OpenGaussWorkspaceWriteProvider`、`OracleTableWorkspace$Writer`、`OscarTableWorkspace$Writer`、`PerconaWorkspace$Writer`、`PolarDbWorkspace$Writer`、`PostgresWorkspaceWriteProvider`、`SapHanaTableWorkspace$Writer`、`TidbWorkspace$Writer`、`H2GridWriter`、`SqlServerGridWriter`
- [`RestrictedJdbcQueryProvider`](../connector-api/src/main/java/io/github/rivomesh/api/RestrictedJdbcQueryProvider.java#L12)（27）　`CloudberryTableWorkspace$Reader`、`DmTableWorkspace$Reader`、`GaussDbRestrictedQueryProvider`、`Gbase8STableWorkspace$Reader`、`Gbase8cRestrictedQuery`、`GreenplumTableWorkspace$Reader`、`IbmDb2TableWorkspace$Reader`、`KingbaseRestrictedQuery`、`MariaDbRestrictedQuery`、`MysqlRestrictedQuery`、`OceanBaseWorkspace$Queries`、`OpenGaussRestrictedQueryProvider`、`OracleTableWorkspace$Reader`、`OscarTableWorkspace$Reader`、`PerconaWorkspace$Queries`、`PolarDbWorkspace$Queries`、`PostgresRestrictedQueryProvider`、`SapHanaTableWorkspace$Reader`、`TidbWorkspace$Queries`、`AgeRestrictedQuery`、`ClickHouseReader`、`DorisReader`、`Gbase8aReader`、`HiveReader`、`StarRocksReader`、`H2RestrictedQuery`、`SqlServerRestrictedQueryProvider`
- [`JdbcRelationProvider`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcRelationProvider.java#L6)（1）　`GaussFamilyRelationProvider`
- [`SavedConnectionCommand`](../connector-api/src/main/java/io/github/rivomesh/api/SavedConnectionCommand.java#L14)（1）　`GaussSavedCaptureOperations`

### 日志、存储与运维

- [`JournalStoreProvider`](../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java#L14)（4）　`Gbase8cJournalProvider`、`KingbaseJournalProvider`、`PostgresqlJournalProvider`、`H2JournalProvider`
- [`JournalStoreProvider.LegacyCatalog`](../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java#L98)（1）　`MysqlJournalCatalog`
- [`JournalStoreProvider.OfflineLayout`](../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java#L125)（1）　`MysqlJournalObjectMigration`
- [`JdbcJournalDialect`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcJournalDialect.java#L7)（3）　`Db2JournalDialect`、`DmJournalDialect`、`OracleJournalDialect`
- [`JdbcControlDialect`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcControlDialect.java#L11)（1）　`MysqlControlDialect`
- [`EmbeddedStorage`](../connector-api/src/main/java/io/github/rivomesh/api/EmbeddedStorage.java#L18)（1）　`H2LocalStorage`
- [`PublicationReceiptProtocol`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublicationReceiptProtocol.java#L13)（1）　`KafkaPublicationReceiptProtocol`
- [`WorkerDiagnosticProvider`](../connector-api/src/main/java/io/github/rivomesh/api/WorkerDiagnosticProvider.java#L7)（1）　`GaussWorkerDiagnostics`

## connector-api 顶层接口（103）

| 声明 | 包或模块 | 注册数 |
|---|---|---:|
| [`AnalyticalMaintenanceProvider`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalMaintenanceProvider.java#L4) | `io.github.rivomesh.api` | — |
| [`AnalyticalOperations`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalOperations.java#L14) | `io.github.rivomesh.api` | — |
| [`AnalyticalReceiptTable`](../connector-api/src/main/java/io/github/rivomesh/cdc/AnalyticalReceiptTable.java#L4) | `io.github.rivomesh.cdc` | — |
| [`AnalyticalReceiptVerifier`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalReceiptVerifier.java#L4) | `io.github.rivomesh.api` | — |
| [`AnalyticalRouting`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalRouting.java#L10) | `io.github.rivomesh.api` | — |
| [`AnalyticalSqlSession`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalSqlSession.java#L8) | `io.github.rivomesh.api` | — |
| [`AnalyticalTargetProvider`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalTargetProvider.java#L13) | `io.github.rivomesh.api` | 5 |
| [`ArchivedSourceRecovery`](../connector-api/src/main/java/io/github/rivomesh/api/ArchivedSourceRecovery.java#L10) | `io.github.rivomesh.api` | — |
| [`CaptureProvider`](../connector-api/src/main/java/io/github/rivomesh/api/CaptureProvider.java#L7) | `io.github.rivomesh.api` | — |
| [`CatalogSnapshotProvider`](../connector-api/src/main/java/io/github/rivomesh/api/CatalogSnapshotProvider.java#L15) | `io.github.rivomesh.api` | 3 |
| [`ConfirmedPublisher`](../connector-api/src/main/java/io/github/rivomesh/cdc/ConfirmedPublisher.java#L6) | `io.github.rivomesh.cdc` | — |
| [`ConnectorProvider`](../connector-api/src/main/java/io/github/rivomesh/api/ConnectorProvider.java#L10) | `io.github.rivomesh.api` | 12 |
| [`DataWorkspaceProvider`](../connector-api/src/main/java/io/github/rivomesh/api/DataWorkspaceProvider.java#L12) | `io.github.rivomesh.api` | 2 |
| [`DatabaseSourceProvider`](../connector-api/src/main/java/io/github/rivomesh/api/DatabaseSourceProvider.java#L17) | `io.github.rivomesh.api` | 18 |
| [`EmbeddedStorage`](../connector-api/src/main/java/io/github/rivomesh/api/EmbeddedStorage.java#L18) | `io.github.rivomesh.api` | 1 |
| [`FidelityProvider`](../connector-api/src/main/java/io/github/rivomesh/api/FidelityProvider.java#L9) | `io.github.rivomesh.api` | 20 |
| [`FixedMessageDestination`](../connector-api/src/main/java/io/github/rivomesh/api/FixedMessageDestination.java#L4) | `io.github.rivomesh.api` | — |
| [`FrozenSource`](../connector-api/src/main/java/io/github/rivomesh/api/FrozenSource.java#L9) | `io.github.rivomesh.api` | — |
| [`HistoricalStartProvider`](../connector-api/src/main/java/io/github/rivomesh/api/HistoricalStartProvider.java#L6) | `io.github.rivomesh.api` | 3 |
| [`JdbcAdoptedUnique`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcAdoptedUnique.java#L12) | `io.github.rivomesh.api` | — |
| [`JdbcAdoptionReceipts`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcAdoptionReceipts.java#L9) | `io.github.rivomesh.api` | — |
| [`JdbcAnalyticalProfile`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcAnalyticalProfile.java#L10) | `io.github.rivomesh.api` | 3 |
| [`JdbcBucketMaintenance`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcBucketMaintenance.java#L12) | `io.github.rivomesh.api` | — |
| [`JdbcCaptureCompatibility`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcCaptureCompatibility.java#L10) | `io.github.rivomesh.api` | 1 |
| [`JdbcConnectionReview`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcConnectionReview.java#L9) | `io.github.rivomesh.api` | 1 |
| [`JdbcControlDialect`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcControlDialect.java#L11) | `io.github.rivomesh.api` | 1 |
| [`JdbcCrossDatabaseRoutes`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcCrossDatabaseRoutes.java#L13) | `io.github.rivomesh.api` | — |
| [`JdbcEndpointProfile`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcEndpointProfile.java#L8) | `io.github.rivomesh.api` | 2 |
| [`JdbcHashPartitions`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcHashPartitions.java#L11) | `io.github.rivomesh.api` | — |
| [`JdbcHashRekey`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcHashRekey.java#L14) | `io.github.rivomesh.api` | — |
| [`JdbcHashReshape`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcHashReshape.java#L13) | `io.github.rivomesh.api` | — |
| [`JdbcJournalDialect`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcJournalDialect.java#L7) | `io.github.rivomesh.api` | 3 |
| [`JdbcLegacyWriter`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcLegacyWriter.java#L13) | `io.github.rivomesh.api` | 1 |
| [`JdbcPermissionReview`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcPermissionReview.java#L8) | `io.github.rivomesh.api` | — |
| [`JdbcReaderAdmission`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcReaderAdmission.java#L8) | `io.github.rivomesh.api` | — |
| [`JdbcReceiptFingerprints`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcReceiptFingerprints.java#L10) | `io.github.rivomesh.api` | — |
| [`JdbcReceiptLayout`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcReceiptLayout.java#L13) | `io.github.rivomesh.api` | — |
| [`JdbcReceiptMigration`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcReceiptMigration.java#L9) | `io.github.rivomesh.api` | — |
| [`JdbcReceiptReviewCommand`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcReceiptReviewCommand.java#L4) | `io.github.rivomesh.api` | — |
| [`JdbcRelationProvider`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcRelationProvider.java#L6) | `io.github.rivomesh.api` | 1 |
| [`JdbcRouteMaintenance`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcRouteMaintenance.java#L10) | `io.github.rivomesh.api` | — |
| [`JdbcSessionProvider`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcSessionProvider.java#L9) | `io.github.rivomesh.api` | 6 |
| [`JdbcSessionWriter`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcSessionWriter.java#L9) | `io.github.rivomesh.api` | 1 |
| [`JdbcSourceIsolation`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcSourceIsolation.java#L7) | `io.github.rivomesh.api` | — |
| [`JdbcSourceRoleReview`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcSourceRoleReview.java#L11) | `io.github.rivomesh.api` | — |
| [`JdbcSqlTarget`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcSqlTarget.java#L16) | `io.github.rivomesh.api` | — |
| [`JdbcStagedHashLayout`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcStagedHashLayout.java#L11) | `io.github.rivomesh.api` | — |
| [`JdbcTableCatalog`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTableCatalog.java#L8) | `io.github.rivomesh.api` | — |
| [`JdbcTargetDialect`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetDialect.java#L15) | `io.github.rivomesh.api` | — |
| [`JdbcTargetMaintenance`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetMaintenance.java#L13) | `io.github.rivomesh.api` | — |
| [`JdbcTargetObjectMigration`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetObjectMigration.java#L13) | `io.github.rivomesh.api` | 1 |
| [`JdbcTargetPairing`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetPairing.java#L11) | `io.github.rivomesh.api` | 9 |
| [`JdbcTargetProvider`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetProvider.java#L12) | `io.github.rivomesh.api` | 5 |
| [`JdbcTargetSchemaChanges`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetSchemaChanges.java#L12) | `io.github.rivomesh.api` | — |
| [`JdbcUrlProtocol`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcUrlProtocol.java#L6) | `io.github.rivomesh.api` | 1 |
| [`JdbcVendorProfile`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcVendorProfile.java#L9) | `io.github.rivomesh.api` | 7 |
| [`JdbcWorkspaceProvider`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWorkspaceProvider.java#L10) | `io.github.rivomesh.api` | 13 |
| [`JdbcWorkspaceWriteProvider`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWorkspaceWriteProvider.java#L11) | `io.github.rivomesh.api` | 22 |
| [`JdbcWritePermissions`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWritePermissions.java#L10) | `io.github.rivomesh.api` | — |
| [`JdbcWriterAdministration`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWriterAdministration.java#L10) | `io.github.rivomesh.api` | — |
| [`Journal`](../connector-api/src/main/java/io/github/rivomesh/cdc/Journal.java#L10) | `io.github.rivomesh.cdc` | — |
| [`JournalBoundSource`](../connector-api/src/main/java/io/github/rivomesh/cdc/JournalBoundSource.java#L4) | `io.github.rivomesh.cdc` | — |
| [`JournalStoreProvider`](../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java#L14) | `io.github.rivomesh.api` | 4 |
| [`LegacySourceOptionGroup`](../connector-api/src/main/java/io/github/rivomesh/api/LegacySourceOptionGroup.java#L7) | `io.github.rivomesh.api` | 1 |
| [`MessageBrowse`](../connector-api/src/main/java/io/github/rivomesh/api/MessageBrowse.java#L8) | `io.github.rivomesh.api` | — |
| [`MessageDirectory`](../connector-api/src/main/java/io/github/rivomesh/api/MessageDirectory.java#L7) | `io.github.rivomesh.api` | — |
| [`MessageNoticeJournal`](../connector-api/src/main/java/io/github/rivomesh/cdc/MessageNoticeJournal.java#L8) | `io.github.rivomesh.cdc` | — |
| [`MessageNoticeRecovery`](../connector-api/src/main/java/io/github/rivomesh/cdc/MessageNoticeRecovery.java#L9) | `io.github.rivomesh.cdc` | — |
| [`MessagePublicationReview`](../connector-api/src/main/java/io/github/rivomesh/api/MessagePublicationReview.java#L6) | `io.github.rivomesh.api` | — |
| [`MessageSourceProvider`](../connector-api/src/main/java/io/github/rivomesh/api/MessageSourceProvider.java#L10) | `io.github.rivomesh.api` | 11 |
| [`MysqlProtocolOlapWorkspace`](../connector-api/src/main/java/io/github/rivomesh/api/MysqlProtocolOlapWorkspace.java#L6) | `io.github.rivomesh.api` | — |
| [`MysqlWireProfile`](../connector-api/src/main/java/io/github/rivomesh/api/MysqlWireProfile.java#L12) | `io.github.rivomesh.api` | 1 |
| [`NativeMessageRelay`](../connector-api/src/main/java/io/github/rivomesh/api/NativeMessageRelay.java#L9) | `io.github.rivomesh.api` | — |
| [`NativeSnapshotProvider`](../connector-api/src/main/java/io/github/rivomesh/api/NativeSnapshotProvider.java#L16) | `io.github.rivomesh.api` | 6 |
| [`PostgresCapture`](../connector-api/src/main/java/io/github/rivomesh/PostgresCapture.java#L12) | `io.github.rivomesh` | — |
| [`PreparedMessageTarget`](../connector-api/src/main/java/io/github/rivomesh/api/PreparedMessageTarget.java#L7) | `io.github.rivomesh.api` | — |
| [`PublicationEvidenceJournal`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublicationEvidenceJournal.java#L8) | `io.github.rivomesh.cdc` | — |
| [`PublicationHistory`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublicationHistory.java#L7) | `io.github.rivomesh.cdc` | — |
| [`PublicationReceiptProtocol`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublicationReceiptProtocol.java#L13) | `io.github.rivomesh.cdc` | 1 |
| [`PublicationReceiptReview`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublicationReceiptReview.java#L8) | `io.github.rivomesh.cdc` | — |
| [`PublicationStore`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublicationStore.java#L4) | `io.github.rivomesh.cdc` | — |
| [`PublishedAppendFeed`](../connector-api/src/main/java/io/github/rivomesh/api/PublishedAppendFeed.java#L7) | `io.github.rivomesh.api` | 5 |
| [`RestrictedJdbcQueryProvider`](../connector-api/src/main/java/io/github/rivomesh/api/RestrictedJdbcQueryProvider.java#L12) | `io.github.rivomesh.api` | 27 |
| [`RetainedCaptureArchive`](../connector-api/src/main/java/io/github/rivomesh/api/RetainedCaptureArchive.java#L10) | `io.github.rivomesh.api` | — |
| [`RetainedTransactionSource`](../connector-api/src/main/java/io/github/rivomesh/api/RetainedTransactionSource.java#L9) | `io.github.rivomesh.api` | — |
| [`SavedConnectionCommand`](../connector-api/src/main/java/io/github/rivomesh/api/SavedConnectionCommand.java#L14) | `io.github.rivomesh.api` | 1 |
| [`SinkAdapter`](../connector-api/src/main/java/io/github/rivomesh/cdc/SinkAdapter.java#L5) | `io.github.rivomesh.cdc` | — |
| [`SlotCaptureSource`](../connector-api/src/main/java/io/github/rivomesh/api/SlotCaptureSource.java#L9) | `io.github.rivomesh.api` | — |
| [`SnapshotFileProvider`](../connector-api/src/main/java/io/github/rivomesh/api/SnapshotFileProvider.java#L13) | `io.github.rivomesh.api` | 2 |
| [`SourceAdapter`](../connector-api/src/main/java/io/github/rivomesh/cdc/SourceAdapter.java#L12) | `io.github.rivomesh.cdc` | — |
| [`SourceCaptureRecoveryProvider`](../connector-api/src/main/java/io/github/rivomesh/api/SourceCaptureRecoveryProvider.java#L12) | `io.github.rivomesh.api` | — |
| [`SourceDiagnostic`](../connector-api/src/main/java/io/github/rivomesh/api/SourceDiagnostic.java#L6) | `io.github.rivomesh.api` | — |
| [`SourceExclusionLedger`](../connector-api/src/main/java/io/github/rivomesh/api/SourceExclusionLedger.java#L9) | `io.github.rivomesh.api` | — |
| [`SourceRecoveryApprovalProvider`](../connector-api/src/main/java/io/github/rivomesh/api/SourceRecoveryApprovalProvider.java#L12) | `io.github.rivomesh.api` | — |
| [`SourceSchemaMigrationProvider`](../connector-api/src/main/java/io/github/rivomesh/api/SourceSchemaMigrationProvider.java#L14) | `io.github.rivomesh.api` | 2 |
| [`StatefulTargetProvider`](../connector-api/src/main/java/io/github/rivomesh/api/StatefulTargetProvider.java#L13) | `io.github.rivomesh.api` | 2 |
| [`StructuredQueryProvider`](../connector-api/src/main/java/io/github/rivomesh/api/StructuredQueryProvider.java#L7) | `io.github.rivomesh.api` | — |
| [`TargetPreflightAdvisor`](../connector-api/src/main/java/io/github/rivomesh/api/TargetPreflightAdvisor.java#L13) | `io.github.rivomesh.api` | 1 |
| [`TargetRead`](../connector-api/src/main/java/io/github/rivomesh/cdc/TargetRead.java#L6) | `io.github.rivomesh.cdc` | — |
| [`WorkerDiagnosticProvider`](../connector-api/src/main/java/io/github/rivomesh/api/WorkerDiagnosticProvider.java#L7) | `io.github.rivomesh.api` | 1 |
| [`WorkspaceExtension`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceExtension.java#L11) | `io.github.rivomesh.api` | 56 |
| [`WorkspaceMutation`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceMutation.java#L11) | `io.github.rivomesh.api` | — |
| [`WorkspaceObservation`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceObservation.java#L7) | `io.github.rivomesh.api` | — |

## connector-api 顶层抽象类（12）

| 声明 | 包或模块 | 注册数 |
|---|---|---:|
| [`AnalyticalReader`](../connector-api/src/main/java/io/github/rivomesh/AnalyticalReader.java#L14) | `io.github.rivomesh` | — |
| [`CatalogJdbcTargetProvider`](../connector-api/src/main/java/io/github/rivomesh/api/CatalogJdbcTargetProvider.java#L13) | `io.github.rivomesh.api` | — |
| [`CatalogSnapshotAdapter`](../connector-api/src/main/java/io/github/rivomesh/cdc/CatalogSnapshotAdapter.java#L11) | `io.github.rivomesh.cdc` | — |
| [`CreateOnlyJdbcDialect`](../connector-api/src/main/java/io/github/rivomesh/api/CreateOnlyJdbcDialect.java#L14) | `io.github.rivomesh.api` | — |
| [`JdbcCatalogSnapshotProvider`](../connector-api/src/main/java/io/github/rivomesh/JdbcCatalogSnapshotProvider.java#L19) | `io.github.rivomesh` | — |
| [`JdbcGridPlan`](../connector-api/src/main/java/io/github/rivomesh/JdbcGridPlan.java#L7) | `io.github.rivomesh` | — |
| [`JdbcGridTransaction`](../connector-api/src/main/java/io/github/rivomesh/JdbcGridTransaction.java#L12) | `io.github.rivomesh` | — |
| [`JdbcGridWriter`](../connector-api/src/main/java/io/github/rivomesh/JdbcGridWriter.java#L12) | `io.github.rivomesh` | — |
| [`JdbcSnapshotSource`](../connector-api/src/main/java/io/github/rivomesh/JdbcSnapshotSource.java#L14) | `io.github.rivomesh` | — |
| [`OrderedQueueCapture`](../connector-api/src/main/java/io/github/rivomesh/cdc/OrderedQueueCapture.java#L6) | `io.github.rivomesh.cdc` | — |
| [`PublishedBatchFeed`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublishedBatchFeed.java#L7) | `io.github.rivomesh.cdc` | — |
| [`TextStreamPublication`](../connector-api/src/main/java/io/github/rivomesh/api/TextStreamPublication.java#L10) | `io.github.rivomesh.api` | — |

## connector-api 嵌套接口（167）

| 声明 | 包或模块 | 注册数 |
|---|---|---:|
| [`AnalyticalBaseline.Health`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalBaseline.java#L19) | `io.github.rivomesh.api` | — |
| [`AnalyticalBaseline.RowEncoder`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalBaseline.java#L14) | `io.github.rivomesh.api` | — |
| [`AnalyticalCatalog.Provider`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalCatalog.java#L74) | `io.github.rivomesh.api` | — |
| [`AnalyticalMaintenanceProvider.Context`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalMaintenanceProvider.java#L9) | `io.github.rivomesh.api` | — |
| [`AnalyticalMaintenanceProvider.DataCut`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalMaintenanceProvider.java#L23) | `io.github.rivomesh.api` | — |
| [`AnalyticalMaintenanceProvider.DataInspection`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalMaintenanceProvider.java#L18) | `io.github.rivomesh.api` | — |
| [`AnalyticalRouting.Destination`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalRouting.java#L11) | `io.github.rivomesh.api` | — |
| [`AnalyticalSqlSession.Provider`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalSqlSession.java#L14) | `io.github.rivomesh.api` | — |
| [`AnalyticalSqlSession.ResultReader`](../connector-api/src/main/java/io/github/rivomesh/api/AnalyticalSqlSession.java#L9) | `io.github.rivomesh.api` | — |
| [`CaptureProvider.DatabaseSelection`](../connector-api/src/main/java/io/github/rivomesh/api/CaptureProvider.java#L8) | `io.github.rivomesh.api` | — |
| [`CaptureProvider.Factory`](../connector-api/src/main/java/io/github/rivomesh/api/CaptureProvider.java#L21) | `io.github.rivomesh.api` | — |
| [`CatalogSnapshotProvider.Target`](../connector-api/src/main/java/io/github/rivomesh/api/CatalogSnapshotProvider.java#L146) | `io.github.rivomesh.api` | — |
| [`ConfirmedPublisher.InitialProgress`](../connector-api/src/main/java/io/github/rivomesh/cdc/ConfirmedPublisher.java#L32) | `io.github.rivomesh.cdc` | — |
| [`ConfirmedPublisher.RetainedCut`](../connector-api/src/main/java/io/github/rivomesh/cdc/ConfirmedPublisher.java#L42) | `io.github.rivomesh.cdc` | — |
| [`DatabaseSourceProvider.Configured`](../connector-api/src/main/java/io/github/rivomesh/api/DatabaseSourceProvider.java#L124) | `io.github.rivomesh.api` | — |
| [`DatabaseSourceProvider.LegacyFlat`](../connector-api/src/main/java/io/github/rivomesh/api/DatabaseSourceProvider.java#L147) | `io.github.rivomesh.api` | — |
| [`DatabaseSourceProvider.LegacyFlat.CompatibleCapture`](../connector-api/src/main/java/io/github/rivomesh/api/DatabaseSourceProvider.java#L152) | `io.github.rivomesh.api` | — |
| [`DatabaseSourceProvider.LegacyFlat.CompatibleSnapshot`](../connector-api/src/main/java/io/github/rivomesh/api/DatabaseSourceProvider.java#L161) | `io.github.rivomesh.api` | — |
| [`DatabaseSourceProvider.LegacyTask`](../connector-api/src/main/java/io/github/rivomesh/api/DatabaseSourceProvider.java#L187) | `io.github.rivomesh.api` | — |
| [`DatabaseSourceProvider.Probe`](../connector-api/src/main/java/io/github/rivomesh/api/DatabaseSourceProvider.java#L35) | `io.github.rivomesh.api` | — |
| [`DatabaseSourceProvider.SavedSourceBinding`](../connector-api/src/main/java/io/github/rivomesh/api/DatabaseSourceProvider.java#L204) | `io.github.rivomesh.api` | — |
| [`FidelityProvider.Inspector`](../connector-api/src/main/java/io/github/rivomesh/api/FidelityProvider.java#L15) | `io.github.rivomesh.api` | — |
| [`FrozenSource.Provider`](../connector-api/src/main/java/io/github/rivomesh/api/FrozenSource.java#L13) | `io.github.rivomesh.api` | — |
| [`FrozenSource.RowVisitor`](../connector-api/src/main/java/io/github/rivomesh/api/FrozenSource.java#L10) | `io.github.rivomesh.api` | — |
| [`HistoricalStartProvider.FlatOption`](../connector-api/src/main/java/io/github/rivomesh/api/HistoricalStartProvider.java#L8) | `io.github.rivomesh.api` | 1 |
| [`JdbcAdoptedUnique.Check`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcAdoptedUnique.java#L40) | `io.github.rivomesh.api` | — |
| [`JdbcAnalyticalProfile.Coordinator`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcAnalyticalProfile.java#L17) | `io.github.rivomesh.api` | — |
| [`JdbcAnalyticalProfile.PostgresMpp`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcAnalyticalProfile.java#L26) | `io.github.rivomesh.api` | — |
| [`JdbcCrossDatabaseRoutes.CutoverStore`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcCrossDatabaseRoutes.java#L27) | `io.github.rivomesh.api` | — |
| [`JdbcGridTransaction.Opener`](../connector-api/src/main/java/io/github/rivomesh/JdbcGridTransaction.java#L13) | `io.github.rivomesh` | — |
| [`JdbcHashReshape.Ownership`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcHashReshape.java#L20) | `io.github.rivomesh.api` | — |
| [`JdbcLegacyWriter.ExistingTables`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcLegacyWriter.java#L15) | `io.github.rivomesh.api` | — |
| [`JdbcOlapSnapshotSource.Profile`](../connector-api/src/main/java/io/github/rivomesh/cdc/JdbcOlapSnapshotSource.java#L26) | `io.github.rivomesh.cdc` | — |
| [`JdbcOutboxSource.Begin`](../connector-api/src/main/java/io/github/rivomesh/JdbcOutboxSource.java#L49) | `io.github.rivomesh` | — |
| [`JdbcOutboxSource.Describe`](../connector-api/src/main/java/io/github/rivomesh/JdbcOutboxSource.java#L50) | `io.github.rivomesh` | — |
| [`JdbcPermissionReview.Outcome`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcPermissionReview.java#L17) | `io.github.rivomesh.api` | — |
| [`JdbcPermissionReview.Target`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcPermissionReview.java#L20) | `io.github.rivomesh.api` | — |
| [`JdbcReaderAdmission.Connect`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcReaderAdmission.java#L17) | `io.github.rivomesh.api` | — |
| [`JdbcReaderAdmission.VerifyAndApply`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcReaderAdmission.java#L20) | `io.github.rivomesh.api` | — |
| [`JdbcSessionProvider.EndpointPolicy`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcSessionProvider.java#L16) | `io.github.rivomesh.api` | — |
| [`JdbcSessionWriter.BaselineLock`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcSessionWriter.java#L10) | `io.github.rivomesh.api` | — |
| [`JdbcSnapshotRows.CatalogTableReader`](../connector-api/src/main/java/io/github/rivomesh/JdbcSnapshotRows.java#L24) | `io.github.rivomesh` | — |
| [`JdbcSnapshotRows.ColumnReader`](../connector-api/src/main/java/io/github/rivomesh/JdbcSnapshotRows.java#L60) | `io.github.rivomesh` | — |
| [`JdbcSnapshotRows.CursorOpener`](../connector-api/src/main/java/io/github/rivomesh/JdbcSnapshotRows.java#L100) | `io.github.rivomesh` | — |
| [`JdbcSnapshotRows.RowDecoder`](../connector-api/src/main/java/io/github/rivomesh/JdbcSnapshotRows.java#L129) | `io.github.rivomesh` | — |
| [`JdbcSnapshotRows.TableLookup`](../connector-api/src/main/java/io/github/rivomesh/JdbcSnapshotRows.java#L95) | `io.github.rivomesh` | — |
| [`JdbcSourceRoleReview.Reader`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcSourceRoleReview.java#L60) | `io.github.rivomesh.api` | — |
| [`JdbcSourceRoleReview.Row`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcSourceRoleReview.java#L47) | `io.github.rivomesh.api` | — |
| [`JdbcSqlTarget.FreshReceiptLayout`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcSqlTarget.java#L91) | `io.github.rivomesh.api` | — |
| [`JdbcStagedHashLayout.VerifyLeaf`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcStagedHashLayout.java#L20) | `io.github.rivomesh.api` | — |
| [`JdbcTableWorkspace.OwnerKeys`](../connector-api/src/main/java/io/github/rivomesh/JdbcTableWorkspace.java#L18) | `io.github.rivomesh` | — |
| [`JdbcTargetDialect.Bootstrap`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetDialect.java#L17) | `io.github.rivomesh.api` | — |
| [`JdbcTargetMaintenance.AdoptionView`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetMaintenance.java#L173) | `io.github.rivomesh.api` | — |
| [`JdbcTargetMaintenance.CutReceipts`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetMaintenance.java#L88) | `io.github.rivomesh.api` | — |
| [`JdbcTargetMaintenance.ManagedRekeyProfile`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetMaintenance.java#L61) | `io.github.rivomesh.api` | — |
| [`JdbcTargetMaintenance.OfflinePlanArguments`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetMaintenance.java#L51) | `io.github.rivomesh.api` | — |
| [`JdbcTargetMaintenance.UniqueRestorationReceipts`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetMaintenance.java#L23) | `io.github.rivomesh.api` | — |
| [`JdbcTargetObjectMigration.Connect`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetObjectMigration.java#L17) | `io.github.rivomesh.api` | — |
| [`JdbcTargetObjectMigration.Fences`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetObjectMigration.java#L26) | `io.github.rivomesh.api` | — |
| [`JdbcTargetProvider.LegacyBusinessCatalog`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetProvider.java#L36) | `io.github.rivomesh.api` | 1 |
| [`JdbcTargetProvider.LegacyReceiptProfile`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetProvider.java#L14) | `io.github.rivomesh.api` | 1 |
| [`JdbcTargetProvider.NativeReceiptProfile`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetProvider.java#L48) | `io.github.rivomesh.api` | 1 |
| [`JdbcTargetProvider.NativeReceiptProfile.Layout`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetProvider.java#L57) | `io.github.rivomesh.api` | — |
| [`JdbcVendorProfile.DiagnosticAddressReader`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcVendorProfile.java#L17) | `io.github.rivomesh.api` | — |
| [`JdbcVendorProfile.SourcePermissions`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcVendorProfile.java#L57) | `io.github.rivomesh.api` | — |
| [`JdbcWorkspaceProvider.CatalogBrowser`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWorkspaceProvider.java#L137) | `io.github.rivomesh.api` | — |
| [`JdbcWorkspaceProvider.CatalogDialect`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWorkspaceProvider.java#L48) | `io.github.rivomesh.api` | — |
| [`JdbcWorkspaceProvider.DatabaseSelection`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWorkspaceProvider.java#L182) | `io.github.rivomesh.api` | — |
| [`JdbcWorkspaceProvider.RelationReader`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWorkspaceProvider.java#L128) | `io.github.rivomesh.api` | — |
| [`JdbcWorkspaceProvider.SourcePredicate`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWorkspaceProvider.java#L30) | `io.github.rivomesh.api` | — |
| [`JdbcWorkspaceWriteProvider.BeforeCommit`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWorkspaceWriteProvider.java#L88) | `io.github.rivomesh.api` | — |
| [`JdbcWritePermissions.Provider`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWritePermissions.java#L34) | `io.github.rivomesh.api` | 2 |
| [`JdbcWriterAdministration.Fence`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWriterAdministration.java#L48) | `io.github.rivomesh.api` | — |
| [`JdbcWriterAdministration.Host`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWriterAdministration.java#L51) | `io.github.rivomesh.api` | — |
| [`JdbcWriterAdministration.Transition`](../connector-api/src/main/java/io/github/rivomesh/api/JdbcWriterAdministration.java#L57) | `io.github.rivomesh.api` | — |
| [`JournalStoreProvider.LegacyCatalog`](../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java#L98) | `io.github.rivomesh.api` | 1 |
| [`JournalStoreProvider.ObjectMigration`](../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java#L81) | `io.github.rivomesh.api` | — |
| [`JournalStoreProvider.OfflineLayout`](../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java#L125) | `io.github.rivomesh.api` | 1 |
| [`JournalStoreProvider.OfflineLayout.Access`](../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java#L130) | `io.github.rivomesh.api` | — |
| [`JournalStoreProvider.OfflineTargetAddition`](../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java#L179) | `io.github.rivomesh.api` | — |
| [`JournalStoreProvider.PlacementProbe`](../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java#L92) | `io.github.rivomesh.api` | — |
| [`JournalStoreProvider.SchemaRecovery`](../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java#L193) | `io.github.rivomesh.api` | — |
| [`JournalStoreProvider.TransactionDialect`](../connector-api/src/main/java/io/github/rivomesh/api/JournalStoreProvider.java#L47) | `io.github.rivomesh.api` | — |
| [`KeyedPublication.Publish`](../connector-api/src/main/java/io/github/rivomesh/cdc/KeyedPublication.java#L14) | `io.github.rivomesh.cdc` | — |
| [`MessageBrowse.Factory`](../connector-api/src/main/java/io/github/rivomesh/api/MessageBrowse.java#L10) | `io.github.rivomesh.api` | — |
| [`MessageBrowse.Guard`](../connector-api/src/main/java/io/github/rivomesh/api/MessageBrowse.java#L17) | `io.github.rivomesh.api` | — |
| [`MessageDirectory.GroupProgress`](../connector-api/src/main/java/io/github/rivomesh/api/MessageDirectory.java#L38) | `io.github.rivomesh.api` | — |
| [`MessageDirectory.StreamProgress`](../connector-api/src/main/java/io/github/rivomesh/api/MessageDirectory.java#L43) | `io.github.rivomesh.api` | — |
| [`MessageNoticeRecovery.CommitAction`](../connector-api/src/main/java/io/github/rivomesh/cdc/MessageNoticeRecovery.java#L40) | `io.github.rivomesh.cdc` | — |
| [`MessageNoticeRecovery.Fence`](../connector-api/src/main/java/io/github/rivomesh/cdc/MessageNoticeRecovery.java#L43) | `io.github.rivomesh.cdc` | — |
| [`MessageNoticeRecovery.InspectWriter`](../connector-api/src/main/java/io/github/rivomesh/cdc/MessageNoticeRecovery.java#L68) | `io.github.rivomesh.cdc` | — |
| [`MessageNoticeRecovery.Ledger`](../connector-api/src/main/java/io/github/rivomesh/cdc/MessageNoticeRecovery.java#L53) | `io.github.rivomesh.cdc` | — |
| [`MessageNoticeRecovery.Publication`](../connector-api/src/main/java/io/github/rivomesh/cdc/MessageNoticeRecovery.java#L63) | `io.github.rivomesh.cdc` | — |
| [`MysqlWireProfile.BaselineLock`](../connector-api/src/main/java/io/github/rivomesh/api/MysqlWireProfile.java#L18) | `io.github.rivomesh.api` | — |
| [`MysqlWireProfile.CatalogVisibility`](../connector-api/src/main/java/io/github/rivomesh/api/MysqlWireProfile.java#L20) | `io.github.rivomesh.api` | — |
| [`NativeSnapshotProvider.JdbcAccess`](../connector-api/src/main/java/io/github/rivomesh/api/NativeSnapshotProvider.java#L54) | `io.github.rivomesh.api` | — |
| [`OrderedChangeReader.Poll`](../connector-api/src/main/java/io/github/rivomesh/cdc/OrderedChangeReader.java#L5) | `io.github.rivomesh.cdc` | — |
| [`PostgresCapture.DiscoveryReview`](../connector-api/src/main/java/io/github/rivomesh/PostgresCapture.java#L15) | `io.github.rivomesh` | — |
| [`PreparedMessageTarget.Admission`](../connector-api/src/main/java/io/github/rivomesh/api/PreparedMessageTarget.java#L19) | `io.github.rivomesh.api` | — |
| [`PreparedMessageTarget.WriteExclusion`](../connector-api/src/main/java/io/github/rivomesh/api/PreparedMessageTarget.java#L30) | `io.github.rivomesh.api` | — |
| [`PublicationOwnership.Grant`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublicationOwnership.java#L24) | `io.github.rivomesh.cdc` | — |
| [`PublicationOwnership.Signed`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublicationOwnership.java#L31) | `io.github.rivomesh.cdc` | — |
| [`PublicationReceiptProtocol.Committer`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublicationReceiptProtocol.java#L23) | `io.github.rivomesh.cdc` | — |
| [`PublicationReceiptProtocol.Observer`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublicationReceiptProtocol.java#L26) | `io.github.rivomesh.cdc` | — |
| [`PublicationReceiptProtocol.Publisher`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublicationReceiptProtocol.java#L20) | `io.github.rivomesh.cdc` | — |
| [`PublicationReceiptProtocol.ReceiptStore`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublicationReceiptProtocol.java#L14) | `io.github.rivomesh.cdc` | — |
| [`PublicationReceiptReview.Read`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublicationReceiptReview.java#L18) | `io.github.rivomesh.cdc` | — |
| [`PublishedAppendFeed.Database`](../connector-api/src/main/java/io/github/rivomesh/api/PublishedAppendFeed.java#L10) | `io.github.rivomesh.api` | — |
| [`PublishedAppendSource.Feed`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublishedAppendSource.java#L21) | `io.github.rivomesh.cdc` | — |
| [`PublishedAppendSource.Read`](../connector-api/src/main/java/io/github/rivomesh/cdc/PublishedAppendSource.java#L16) | `io.github.rivomesh.cdc` | — |
| [`ReplicationProfile.BoundCapture`](../connector-api/src/main/java/io/github/rivomesh/api/ReplicationProfile.java#L20) | `io.github.rivomesh.api` | — |
| [`ReplicationProfile.GuardedTarget`](../connector-api/src/main/java/io/github/rivomesh/api/ReplicationProfile.java#L86) | `io.github.rivomesh.api` | — |
| [`ReplicationProfile.KeyedTarget`](../connector-api/src/main/java/io/github/rivomesh/api/ReplicationProfile.java#L104) | `io.github.rivomesh.api` | — |
| [`ReplicationProfile.Provider`](../connector-api/src/main/java/io/github/rivomesh/api/ReplicationProfile.java#L92) | `io.github.rivomesh.api` | — |
| [`ReplicationProfile.RowChangeTarget`](../connector-api/src/main/java/io/github/rivomesh/api/ReplicationProfile.java#L97) | `io.github.rivomesh.api` | — |
| [`RestrictedJdbcQueryProvider.Dialect`](../connector-api/src/main/java/io/github/rivomesh/api/RestrictedJdbcQueryProvider.java#L74) | `io.github.rivomesh.api` | — |
| [`RestrictedJdbcQueryProvider.StatementUse`](../connector-api/src/main/java/io/github/rivomesh/api/RestrictedJdbcQueryProvider.java#L160) | `io.github.rivomesh.api` | — |
| [`RetainedCaptureArchive.CustodyCopy`](../connector-api/src/main/java/io/github/rivomesh/api/RetainedCaptureArchive.java#L28) | `io.github.rivomesh.api` | — |
| [`SavedConnectionCommand.Context`](../connector-api/src/main/java/io/github/rivomesh/api/SavedConnectionCommand.java#L37) | `io.github.rivomesh.api` | — |
| [`SavedConnectionCommand.Handler`](../connector-api/src/main/java/io/github/rivomesh/api/SavedConnectionCommand.java#L23) | `io.github.rivomesh.api` | — |
| [`SavedConnectionCommand.Source`](../connector-api/src/main/java/io/github/rivomesh/api/SavedConnectionCommand.java#L28) | `io.github.rivomesh.api` | — |
| [`SlotCaptureSource.ApprovedRecovery`](../connector-api/src/main/java/io/github/rivomesh/api/SlotCaptureSource.java#L16) | `io.github.rivomesh.api` | — |
| [`SnapshotFileProvider.Inspector`](../connector-api/src/main/java/io/github/rivomesh/api/SnapshotFileProvider.java#L42) | `io.github.rivomesh.api` | — |
| [`SourceAdapter.ConsistentRead`](../connector-api/src/main/java/io/github/rivomesh/cdc/SourceAdapter.java#L52) | `io.github.rivomesh.cdc` | — |
| [`SourceAdapter.Receiver`](../connector-api/src/main/java/io/github/rivomesh/cdc/SourceAdapter.java#L13) | `io.github.rivomesh.cdc` | — |
| [`SourceAdapter.Snapshot`](../connector-api/src/main/java/io/github/rivomesh/cdc/SourceAdapter.java#L23) | `io.github.rivomesh.cdc` | — |
| [`SourceAdapter.SnapshotLookup`](../connector-api/src/main/java/io/github/rivomesh/cdc/SourceAdapter.java#L80) | `io.github.rivomesh.cdc` | — |
| [`SourceAdapter.Stream`](../connector-api/src/main/java/io/github/rivomesh/cdc/SourceAdapter.java#L50) | `io.github.rivomesh.cdc` | — |
| [`SourceCaptureRecoveryProvider.Apply`](../connector-api/src/main/java/io/github/rivomesh/api/SourceCaptureRecoveryProvider.java#L42) | `io.github.rivomesh.api` | — |
| [`SourceCaptureRecoveryProvider.Probe`](../connector-api/src/main/java/io/github/rivomesh/api/SourceCaptureRecoveryProvider.java#L34) | `io.github.rivomesh.api` | — |
| [`SourceCaptureRecoveryProvider.Provider`](../connector-api/src/main/java/io/github/rivomesh/api/SourceCaptureRecoveryProvider.java#L54) | `io.github.rivomesh.api` | 1 |
| [`SourceCaptureRecoveryProvider.Session`](../connector-api/src/main/java/io/github/rivomesh/api/SourceCaptureRecoveryProvider.java#L25) | `io.github.rivomesh.api` | — |
| [`SourceCaptureRecoveryProvider.Task`](../connector-api/src/main/java/io/github/rivomesh/api/SourceCaptureRecoveryProvider.java#L13) | `io.github.rivomesh.api` | — |
| [`SourceCaptureRecoveryProvider.TopologyRisk`](../connector-api/src/main/java/io/github/rivomesh/api/SourceCaptureRecoveryProvider.java#L96) | `io.github.rivomesh.api` | — |
| [`SourceDiagnostic.Evidence`](../connector-api/src/main/java/io/github/rivomesh/api/SourceDiagnostic.java#L11) | `io.github.rivomesh.api` | — |
| [`SourceExclusionLedger.Approval`](../connector-api/src/main/java/io/github/rivomesh/api/SourceExclusionLedger.java#L33) | `io.github.rivomesh.api` | — |
| [`SourceExclusionLedger.FencedCut`](../connector-api/src/main/java/io/github/rivomesh/api/SourceExclusionLedger.java#L20) | `io.github.rivomesh.api` | — |
| [`SourceExclusionLedger.ReceiptRead`](../connector-api/src/main/java/io/github/rivomesh/api/SourceExclusionLedger.java#L15) | `io.github.rivomesh.api` | — |
| [`SourceExclusionLedger.Receipts`](../connector-api/src/main/java/io/github/rivomesh/api/SourceExclusionLedger.java#L10) | `io.github.rivomesh.api` | — |
| [`SourceRecoveryApprovalProvider.ApprovalContext`](../connector-api/src/main/java/io/github/rivomesh/api/SourceRecoveryApprovalProvider.java#L39) | `io.github.rivomesh.api` | — |
| [`SourceRecoveryApprovalProvider.ColumnTargets`](../connector-api/src/main/java/io/github/rivomesh/api/SourceRecoveryApprovalProvider.java#L23) | `io.github.rivomesh.api` | — |
| [`SourceRecoveryApprovalProvider.ReadContext`](../connector-api/src/main/java/io/github/rivomesh/api/SourceRecoveryApprovalProvider.java#L28) | `io.github.rivomesh.api` | — |
| [`SourceSchemaMigrationProvider.Cli`](../connector-api/src/main/java/io/github/rivomesh/api/SourceSchemaMigrationProvider.java#L53) | `io.github.rivomesh.api` | — |
| [`SourceSchemaMigrationProvider.ConfirmCut`](../connector-api/src/main/java/io/github/rivomesh/api/SourceSchemaMigrationProvider.java#L34) | `io.github.rivomesh.api` | — |
| [`SourceSchemaMigrationProvider.Participant`](../connector-api/src/main/java/io/github/rivomesh/api/SourceSchemaMigrationProvider.java#L108) | `io.github.rivomesh.api` | — |
| [`SourceSchemaMigrationProvider.SchemaHistory`](../connector-api/src/main/java/io/github/rivomesh/api/SourceSchemaMigrationProvider.java#L32) | `io.github.rivomesh.api` | — |
| [`SourceSchemaMigrationProvider.Session`](../connector-api/src/main/java/io/github/rivomesh/api/SourceSchemaMigrationProvider.java#L79) | `io.github.rivomesh.api` | — |
| [`SourceSchemaMigrationProvider.Target`](../connector-api/src/main/java/io/github/rivomesh/api/SourceSchemaMigrationProvider.java#L73) | `io.github.rivomesh.api` | — |
| [`SourceSchemaMigrationProvider.TargetCatalog`](../connector-api/src/main/java/io/github/rivomesh/api/SourceSchemaMigrationProvider.java#L123) | `io.github.rivomesh.api` | — |
| [`SourceSchemaMigrationProvider.Task`](../connector-api/src/main/java/io/github/rivomesh/api/SourceSchemaMigrationProvider.java#L60) | `io.github.rivomesh.api` | — |
| [`StatefulTargetProvider.Authority`](../connector-api/src/main/java/io/github/rivomesh/api/StatefulTargetProvider.java#L31) | `io.github.rivomesh.api` | — |
| [`TargetPreflightAdvisor.Target`](../connector-api/src/main/java/io/github/rivomesh/api/TargetPreflightAdvisor.java#L27) | `io.github.rivomesh.api` | — |
| [`TargetPreflightAdvisor.Task`](../connector-api/src/main/java/io/github/rivomesh/api/TargetPreflightAdvisor.java#L19) | `io.github.rivomesh.api` | — |
| [`TargetPreflightAdvisor.Tasks`](../connector-api/src/main/java/io/github/rivomesh/api/TargetPreflightAdvisor.java#L40) | `io.github.rivomesh.api` | — |
| [`WorkspaceExtension.Browser`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceExtension.java#L26) | `io.github.rivomesh.api` | — |
| [`WorkspaceExtension.Estimate`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceExtension.java#L72) | `io.github.rivomesh.api` | — |
| [`WorkspaceExtension.Lineage`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceExtension.java#L76) | `io.github.rivomesh.api` | — |
| [`WorkspaceExtension.Planner`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceExtension.java#L103) | `io.github.rivomesh.api` | — |
| [`WorkspaceMutation.Executor`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceMutation.java#L116) | `io.github.rivomesh.api` | — |
| [`WorkspaceMutation.GroupOffset`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceMutation.java#L128) | `io.github.rivomesh.api` | — |
| [`WorkspaceMutation.KeyLifecycle`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceMutation.java#L124) | `io.github.rivomesh.api` | — |
| [`WorkspaceMutation.MemberReplacement`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceMutation.java#L122) | `io.github.rivomesh.api` | — |
| [`WorkspaceMutation.Publication`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceMutation.java#L129) | `io.github.rivomesh.api` | — |
| [`WorkspaceMutation.Resolver`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceMutation.java#L142) | `io.github.rivomesh.api` | — |
| [`WorkspaceMutation.ResourceChange`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceMutation.java#L136) | `io.github.rivomesh.api` | — |
| [`WorkspaceMutation.ScalarReplacement`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceMutation.java#L125) | `io.github.rivomesh.api` | — |
| [`WorkspaceObservation.Reader`](../connector-api/src/main/java/io/github/rivomesh/api/WorkspaceObservation.java#L65) | `io.github.rivomesh.api` | — |

## connector-api 嵌套抽象类（2）

| 声明 | 包或模块 | 注册数 |
|---|---|---:|
| [`AnalyticalReader.Jdbc`](../connector-api/src/main/java/io/github/rivomesh/AnalyticalReader.java#L124) | `io.github.rivomesh` | — |
| [`MppTableWorkspace.Writer`](../connector-api/src/main/java/io/github/rivomesh/MppTableWorkspace.java#L27) | `io.github.rivomesh` | — |

## connectors 顶层接口（5）

| 声明 | 包或模块 | 注册数 |
|---|---|---:|
| [`ClickHouseRecoveryProvider`](../connectors/products/analytical/clickhouse/src/main/java/io/github/rivomesh/cdc/ClickHouseRecoveryProvider.java#L9) | `products/analytical/clickhouse` | — |
| [`KafkaPhysicalPublisher`](../connectors/products/messaging/kafka/wire/src/main/java/io/github/rivomesh/cdc/KafkaPhysicalPublisher.java#L6) | `products/messaging/kafka/wire` | — |
| [`MessageNoticeTransport`](../connectors/products/messaging/kafka/wire/src/main/java/io/github/rivomesh/api/MessageNoticeTransport.java#L8) | `products/messaging/kafka/wire` | — |
| [`PgSlotProtocol`](../connectors/jdbc/pg-sql-compat/src/main/java/io/github/rivomesh/PgSlotProtocol.java#L7) | `jdbc/pg-sql-compat` | — |
| [`PostgresqlCapture`](../connectors/products/relational/postgresql/src/main/java/io/github/rivomesh/PostgresqlCapture.java#L4) | `products/relational/postgresql` | — |

## connectors 顶层抽象类（13）

| 声明 | 包或模块 | 注册数 |
|---|---|---:|
| [`AnalyticalRows`](../connectors/jdbc/native-rows/src/main/java/io/github/rivomesh/fidelity/AnalyticalRows.java#L12) | `jdbc/native-rows` | — |
| [`GaussRestrictedQueryProvider`](../connectors/jdbc/gauss-catalog/src/main/java/io/github/rivomesh/GaussRestrictedQueryProvider.java#L17) | `jdbc/gauss-catalog` | — |
| [`MysqlScalarPairing`](../connectors/jdbc/mysql-wire/src/main/java/io/github/rivomesh/cdc/MysqlScalarPairing.java#L10) | `jdbc/mysql-wire` | — |
| [`MysqlVariantPairing`](../connectors/jdbc/mysql-wire/src/main/java/io/github/rivomesh/cdc/MysqlVariantPairing.java#L7) | `jdbc/mysql-wire` | — |
| [`NativeRows`](../connectors/jdbc/native-rows/src/main/java/io/github/rivomesh/fidelity/NativeRows.java#L12) | `jdbc/native-rows` | — |
| [`PgCompatibleGrid`](../connectors/jdbc/pg-sql-compat/src/main/java/io/github/rivomesh/PgCompatibleGrid.java#L10) | `jdbc/pg-sql-compat` | — |
| [`PgCompatibleRestrictedQuery`](../connectors/jdbc/pg-sql-compat/src/main/java/io/github/rivomesh/PgCompatibleRestrictedQuery.java#L11) | `jdbc/pg-sql-compat` | — |
| [`PgCompatibleSnapshotProvider`](../connectors/jdbc/pg-sql-compat/src/main/java/io/github/rivomesh/PgCompatibleSnapshotProvider.java#L15) | `jdbc/pg-sql-compat` | — |
| [`PgGridOrigin`](../connectors/jdbc/pg-sql-compat/src/main/java/io/github/rivomesh/PgGridOrigin.java#L11) | `jdbc/pg-sql-compat` | — |
| [`PgGridPlan`](../connectors/jdbc/pg-sql-compat/src/main/java/io/github/rivomesh/PgGridPlan.java#L13) | `jdbc/pg-sql-compat` | — |
| [`PgJdbcGridOrigin`](../connectors/jdbc/pg-jdbc-client/src/main/java/io/github/rivomesh/PgJdbcGridOrigin.java#L7) | `jdbc/pg-jdbc-client` | — |
| [`PgRestrictedQuery`](../connectors/jdbc/pg-jdbc-client/src/main/java/io/github/rivomesh/PgRestrictedQuery.java#L21) | `jdbc/pg-jdbc-client` | — |
| [`PgWorkspaceWriter`](../connectors/jdbc/pg-jdbc-client/src/main/java/io/github/rivomesh/PgWorkspaceWriter.java#L19) | `jdbc/pg-jdbc-client` | — |

## connectors 嵌套接口（50）

| 声明 | 包或模块 | 注册数 |
|---|---|---:|
| [`CaptureArchiveReceipt.CustodyCopy`](../connectors/products/relational/mysql/src/main/java/io/github/rivomesh/CaptureArchiveReceipt.java#L62) | `products/relational/mysql` | — |
| [`ClassicTransport.Management`](../connectors/products/messaging/activemq-classic/src/main/java/io/github/rivomesh/transport/classic/ClassicTransport.java#L21) | `products/messaging/activemq-classic` | — |
| [`ClickHouseLayoutMaintenance.DataConfirmation`](../connectors/products/analytical/clickhouse/src/main/java/io/github/rivomesh/cdc/ClickHouseLayoutMaintenance.java#L203) | `products/analytical/clickhouse` | — |
| [`ClickHouseLayoutMaintenance.DataWork`](../connectors/products/analytical/clickhouse/src/main/java/io/github/rivomesh/cdc/ClickHouseLayoutMaintenance.java#L199) | `products/analytical/clickhouse` | — |
| [`ClickHouseRecoveryProvider.DataSession`](../connectors/products/analytical/clickhouse/src/main/java/io/github/rivomesh/cdc/ClickHouseRecoveryProvider.java#L19) | `products/analytical/clickhouse` | — |
| [`CoordinatedJdbcSnapshot.ConnectionOpener`](../connectors/jdbc/pg-sql-compat/src/main/java/io/github/rivomesh/CoordinatedJdbcSnapshot.java#L20) | `jdbc/pg-sql-compat` | — |
| [`Db2LogRange.Pages`](../connectors/products/relational/ibm-db2/src/main/java/io/github/rivomesh/cdc/Db2LogRange.java#L74) | `products/relational/ibm-db2` | — |
| [`GaussDbCdcSource.PrimaryCheck`](../connectors/products/relational/gaussdb/src/main/java/io/github/rivomesh/GaussDbCdcSource.java#L1250) | `products/relational/gaussdb` | — |
| [`GaussDbCdcSource.SlotCheck`](../connectors/products/relational/gaussdb/src/main/java/io/github/rivomesh/GaussDbCdcSource.java#L1105) | `products/relational/gaussdb` | — |
| [`GaussDbCdcSource.TopologyConnection`](../connectors/products/relational/gaussdb/src/main/java/io/github/rivomesh/GaussDbCdcSource.java#L505) | `products/relational/gaussdb` | — |
| [`GaussDbGridWriter.Session`](../connectors/products/relational/gaussdb/src/main/java/io/github/rivomesh/GaussDbGridWriter.java#L16) | `products/relational/gaussdb` | — |
| [`GaussDbRecoveryReview.ApprovedStart`](../connectors/products/relational/gaussdb/src/main/java/io/github/rivomesh/GaussDbRecoveryReview.java#L28) | `products/relational/gaussdb` | — |
| [`GaussDbRecoveryReview.VerifyAndCommit`](../connectors/products/relational/gaussdb/src/main/java/io/github/rivomesh/GaussDbRecoveryReview.java#L32) | `products/relational/gaussdb` | — |
| [`GaussDbSlotProvision.Authorization`](../connectors/products/relational/gaussdb/src/main/java/io/github/rivomesh/platform/GaussDbSlotProvision.java#L43) | `products/relational/gaussdb` | — |
| [`GaussDbSlotProvision.Inspect`](../connectors/products/relational/gaussdb/src/main/java/io/github/rivomesh/platform/GaussDbSlotProvision.java#L38) | `products/relational/gaussdb` | — |
| [`GaussDbSqlDecoding.Advance`](../connectors/products/relational/gaussdb/src/main/java/io/github/rivomesh/GaussDbSqlDecoding.java#L57) | `products/relational/gaussdb` | — |
| [`GaussDbSqlDecoding.DdlScope`](../connectors/products/relational/gaussdb/src/main/java/io/github/rivomesh/GaussDbSqlDecoding.java#L63) | `products/relational/gaussdb` | — |
| [`GaussDbSqlDecoding.Persist`](../connectors/products/relational/gaussdb/src/main/java/io/github/rivomesh/GaussDbSqlDecoding.java#L51) | `products/relational/gaussdb` | — |
| [`Gbase8aCatalog.Read`](../connectors/products/analytical/gbase8a/src/main/java/io/github/rivomesh/cdc/Gbase8aCatalog.java#L151) | `products/analytical/gbase8a` | — |
| [`HBaseSnapshotSource.RestCall`](../connectors/products/nosql/hbase/src/main/java/io/github/rivomesh/hbase/HBaseSnapshotSource.java#L163) | `products/nosql/hbase` | — |
| [`HiveTransport.ResultReader`](../connectors/products/analytical/hive/transport/src/main/java/io/github/rivomesh/transport/hive/HiveTransport.java#L57) | `products/analytical/hive/transport` | — |
| [`HiveTransport.Work`](../connectors/products/analytical/hive/transport/src/main/java/io/github/rivomesh/transport/hive/HiveTransport.java#L18) | `products/analytical/hive/transport` | — |
| [`JdbcKafkaNoticeLedger.Transaction`](../connectors/products/messaging/kafka/recovery/src/main/java/io/github/rivomesh/cdc/JdbcKafkaNoticeLedger.java#L20) | `products/messaging/kafka/recovery` | — |
| [`KafkaNoticeProtocol.Attempt`](../connectors/products/messaging/kafka/wire/src/main/java/io/github/rivomesh/cdc/KafkaNoticeProtocol.java#L107) | `products/messaging/kafka/wire` | — |
| [`KafkaNoticeProtocol.Authority`](../connectors/products/messaging/kafka/wire/src/main/java/io/github/rivomesh/cdc/KafkaNoticeProtocol.java#L69) | `products/messaging/kafka/wire` | — |
| [`KafkaNoticeProtocol.Broker`](../connectors/products/messaging/kafka/wire/src/main/java/io/github/rivomesh/cdc/KafkaNoticeProtocol.java#L97) | `products/messaging/kafka/wire` | — |
| [`KafkaNoticeProtocol.CommitAction`](../connectors/products/messaging/kafka/wire/src/main/java/io/github/rivomesh/cdc/KafkaNoticeProtocol.java#L64) | `products/messaging/kafka/wire` | — |
| [`KafkaNoticeProtocol.Ledger`](../connectors/products/messaging/kafka/wire/src/main/java/io/github/rivomesh/cdc/KafkaNoticeProtocol.java#L87) | `products/messaging/kafka/wire` | — |
| [`KafkaNoticeWriterReview.Inspector`](../connectors/products/messaging/kafka/recovery/src/main/java/io/github/rivomesh/cdc/KafkaNoticeWriterReview.java#L24) | `products/messaging/kafka/recovery` | — |
| [`KafkaWorkspaceReader.Configuration`](../connectors/products/messaging/kafka/protocol/src/main/java/io/github/rivomesh/cdc/KafkaWorkspaceReader.java#L14) | `products/messaging/kafka/protocol` | — |
| [`MessageNoticeTransport.Publication`](../connectors/products/messaging/kafka/wire/src/main/java/io/github/rivomesh/api/MessageNoticeTransport.java#L27) | `products/messaging/kafka/wire` | — |
| [`MongoTransactionalSink.Work`](../connectors/products/nosql/mongodb/src/main/java/io/github/rivomesh/cdc/MongoTransactionalSink.java#L47) | `products/nosql/mongodb` | — |
| [`MysqlCatalogSnapshot.Identity`](../connectors/jdbc/mysql-wire/src/main/java/io/github/rivomesh/MysqlCatalogSnapshot.java#L24) | `jdbc/mysql-wire` | — |
| [`MysqlContentArchive.ReceiptAuthority`](../connectors/products/relational/mysql/src/main/java/io/github/rivomesh/MysqlContentArchive.java#L34) | `products/relational/mysql` | — |
| [`MysqlSchemaChangeReview.Addition`](../connectors/products/relational/mysql/src/main/java/io/github/rivomesh/cdc/MysqlSchemaChangeReview.java#L34) | `products/relational/mysql` | — |
| [`NativeRows.ColumnType`](../connectors/jdbc/native-rows/src/main/java/io/github/rivomesh/fidelity/NativeRows.java#L68) | `jdbc/native-rows` | — |
| [`OceanBaseExistingBaseline.CatalogVisibility`](../connectors/products/relational/oceanbase/src/main/java/io/github/rivomesh/cdc/OceanBaseExistingBaseline.java#L19) | `products/relational/oceanbase` | — |
| [`OceanBaseProfile.ProbeTimeout`](../connectors/products/relational/oceanbase/src/main/java/io/github/rivomesh/cdc/OceanBaseProfile.java#L63) | `products/relational/oceanbase` | — |
| [`OracleArchiveRead.Receiver`](../connectors/products/relational/oracle/src/main/java/io/github/rivomesh/OracleArchiveRead.java#L41) | `products/relational/oracle` | — |
| [`ParquetOriginal.Parts`](../connectors/products/lakehouse/parquet/src/main/java/io/github/rivomesh/cdc/ParquetOriginal.java#L39) | `products/lakehouse/parquet` | — |
| [`PgCompatibleSnapshotProvider.Admission`](../connectors/jdbc/pg-sql-compat/src/main/java/io/github/rivomesh/PgCompatibleSnapshotProvider.java#L18) | `jdbc/pg-sql-compat` | — |
| [`PgSnapshotCatalog.ColumnType`](../connectors/jdbc/pg-sql-compat/src/main/java/io/github/rivomesh/PgSnapshotCatalog.java#L13) | `jdbc/pg-sql-compat` | — |
| [`PgWorkspaceStatements.OpenConnection`](../connectors/jdbc/pg-sql-compat/src/main/java/io/github/rivomesh/PgWorkspaceStatements.java#L23) | `jdbc/pg-sql-compat` | — |
| [`PgWorkspaceWriter.TransactionConnection`](../connectors/jdbc/pg-jdbc-client/src/main/java/io/github/rivomesh/PgWorkspaceWriter.java#L105) | `jdbc/pg-jdbc-client` | — |
| [`PostgresRekeyAdmission.ReadScalar`](../connectors/products/relational/postgresql/src/main/java/io/github/rivomesh/cdc/PostgresRekeyAdmission.java#L312) | `products/relational/postgresql` | — |
| [`PostgresRekeyAdmission.SqlAction`](../connectors/products/relational/postgresql/src/main/java/io/github/rivomesh/cdc/PostgresRekeyAdmission.java#L290) | `products/relational/postgresql` | — |
| [`RedisKeyValueSink.RedisWork`](../connectors/products/nosql/redis/src/main/java/io/github/rivomesh/cdc/RedisKeyValueSink.java#L69) | `products/nosql/redis` | — |
| [`RedisReplicationStream.Heartbeat`](../connectors/products/nosql/redis/src/main/java/io/github/rivomesh/cdc/RedisReplicationStream.java#L66) | `products/nosql/redis` | — |
| [`RedisStreamCatalog.Connector`](../connectors/products/nosql/redis/src/main/java/io/github/rivomesh/platform/RedisStreamCatalog.java#L31) | `products/nosql/redis` | — |
| [`RocketControllerSafety.MetadataReader`](../connectors/products/messaging/rocketmq/src/main/java/io/github/rivomesh/transport/rocketmq/RocketControllerSafety.java#L31) | `products/messaging/rocketmq` | — |

## connectors 嵌套抽象类（3）

| 声明 | 包或模块 | 注册数 |
|---|---|---:|
| [`PgCompatibleGrid.Planner`](../connectors/jdbc/pg-sql-compat/src/main/java/io/github/rivomesh/PgCompatibleGrid.java#L76) | `jdbc/pg-sql-compat` | — |
| [`PgCompatibleGrid.Writer`](../connectors/jdbc/pg-sql-compat/src/main/java/io/github/rivomesh/PgCompatibleGrid.java#L83) | `jdbc/pg-sql-compat` | — |
| [`PgGridOrigin.Estimate`](../connectors/jdbc/pg-sql-compat/src/main/java/io/github/rivomesh/PgGridOrigin.java#L207) | `jdbc/pg-sql-compat` | — |
