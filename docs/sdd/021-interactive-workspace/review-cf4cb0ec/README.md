# 连接器逐项核对

本轮制品 `cf4cb0ecbabd4a255a69fc8f350b2916e4f02661e03fd486472bc0a7b39efc78`。共 48 个产品标识，94 个源端和目标端角色，105 条路径。本批完整实测 3 条。

|当前制品|角色总数|已验证|部分验证|待实测|
|---|---:|---:|---:|---:|
|源端|47|1|0|46|
|目标端|47|1|0|46|

每个角色的所有路径均通过时，才计作已验证。下表粗体为本次制品的角色实测状态，第二行依次为历史登记、各路径的声明汇总。✓ 表示该制品在所列版本和拓扑通过全部必测项，△ 表示仅覆盖部分检查。空白表示本批无报告。详见 [验收矩阵](matrix.json)。

★ 表示新任务向导优先选择。增量路径除消息流外均声明新增、修改和删除。PostgreSQL 还捕获 TRUNCATE，目标是否能处理需单独核对。消息消费不计为数据库全量或 CDC。工作区按已安装扩展列出，受连接权限、端点及对象条件限制。

|产品标识|全量|增量或消费路径（声明）|源端实测<br>登记 / 声明|目标实测<br>登记 / 声明|数据工作区|本批实测|
|---|---|---|---|---|---|---|
|ACTIVEMQ_ARTEMIS|—|MESSAGE_STREAM · 已验证|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 已验证|消息目录、不展示正文||
|ACTIVEMQ_CLASSIC|—|MESSAGE_STREAM · 已验证|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 已验证|消息目录、不展示正文||
|APACHE_AGE|是|APPEND_FEED · 部分<br>★ AGE_PGOUTPUT_V1 · 部分|**待实测**<br>已验证 / 部分|**待实测**<br>已验证 / 部分|受限 SQL、表格变更、行删除||
|CLICKHOUSE|是|APPEND_FEED · 部分|**待实测**<br>已验证 / 部分|**待实测**<br>可用 / 部分|受限 SQL||
|CLOUDBERRY|是|TRANSACTIONAL_OUTBOX · 部分|**待实测**<br>已验证 / 部分|**待实测**<br>已验证 / 部分|受限 SQL、表格变更、行删除||
|CSV|是|—|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 已验证|挂载文件预览||
|DM|是|TRANSACTIONAL_OUTBOX · 部分<br>DM_LOGMNR_V1 · 实验|**待实测**<br>可用 / 部分|**待实测**<br>可用 / 部分|受限 SQL、表格变更、行删除||
|DORIS|是|APPEND_FEED · 模拟|**待实测**<br>已验证 / 模拟|**待实测**<br>可用 / 部分|受限 SQL||
|ELASTICSEARCH|是|APPEND_FEED · 已验证|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 部分|原生查询、文档新增、条件替换与删除||
|EMQX|—|MESSAGE_STREAM · 已验证|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 已验证|消息目录、不展示正文||
|GAUSSDB|是|LOGICAL_REPLICATION · 实验|**待实测**<br>可用 / 实验|**待实测**<br>可用 / 部分|受限 SQL、表格变更、行删除||
|GBASE_8A|是|APPEND_FEED · 模拟|**待实测**<br>已验证 / 模拟|**待实测**<br>可用 / 部分|受限 SQL||
|GBASE_8C|是|TRANSACTIONAL_OUTBOX · 部分<br>★ GBASE8C_MPPDB_V1 · 部分|**待实测**<br>已验证 / 部分|**待实测**<br>可用 / 部分|受限 SQL、表格变更、行删除||
|GBASE_8S|是|TRANSACTIONAL_OUTBOX · 部分<br>GBASE8S_CDC_V66 · 实验|**待实测**<br>已验证 / 部分|**待实测**<br>可用 / 部分|受限 SQL、表格变更、行删除||
|GREENPLUM|是|TRANSACTIONAL_OUTBOX · 部分|**待实测**<br>已验证 / 部分|**待实测**<br>已验证 / 部分|受限 SQL、表格变更、行删除||
|H2_DATABASE|是|TRANSACTIONAL_OUTBOX · 部分|**待实测**<br>已验证 / 部分|**待实测**<br>已验证 / 部分|受限 SQL、表格变更、行删除||
|HBASE|是|★ WAL_REPLICATION · 部分<br>APPEND_FEED · 部分|**待实测**<br>已验证 / 部分|**待实测**<br>可用 / 部分|原生查询、仅查询||
|HIVE|是|APPEND_FEED · 模拟|**待实测**<br>已验证 / 模拟|**待实测**<br>可用 / 部分|受限 SQL||
|IBM_DB2|是|TRANSACTIONAL_OUTBOX · 部分<br>DB2_READ_LOG_V1（仅增量） · 模拟|**已验证**<br>可用 / 部分|**已验证**<br>可用 / 部分|受限 SQL、表格变更、行删除|源端 DB2_READ_LOG_V1 ✓<br>源端 TRANSACTIONAL_OUTBOX ✓<br>目标端 TARGET_APPLY ✓|
|IBM_MQ|—|MESSAGE_STREAM · 已验证|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 已验证|消息目录、不展示正文||
|KAFKA|—|MESSAGE_STREAM · 已验证|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 已验证|消息目录、位置与元数据、消费进度、受控发布、位点调整、不展示正文||
|KINGBASE|是|TRANSACTIONAL_OUTBOX · 部分<br>★ KINGBASE_DECODERBUFS_V1 · 部分|**待实测**<br>可用 / 部分|**待实测**<br>可用 / 部分|受限 SQL、表格变更、行删除||
|MARIADB|是|★ TRANSACTION_LOG · 部分<br>TRANSACTIONAL_OUTBOX · 部分|**待实测**<br>已验证 / 部分|**待实测**<br>已验证 / 部分|受限 SQL、表格变更、行删除||
|MONGODB|是|CHANGE_STREAM · 已验证|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 部分|集合与等值查询、文档新增、条件替换与删除、索引、样本分组||
|MYSQL|是|TRANSACTION_LOG · 部分|**待实测**<br>可用 / 部分|**待实测**<br>可用 / 部分|受限 SQL、表格变更、行删除||
|NATS_JETSTREAM|—|MESSAGE_STREAM · 已验证|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 已验证|消息目录、位置与元数据、消费进度、受控发布、不展示正文||
|NEBULAGRAPH|是|APPEND_FEED · 实验|**待实测**<br>可用 / 实验|**待实测**<br>可用 / 实验|原生查询、仅查询||
|OCEANBASE|是|TRANSACTIONAL_OUTBOX · 部分<br>OBCDC_V1 · 实验|**待实测**<br>已验证 / 部分|**待实测**<br>已验证 / 部分|受限 SQL、表格变更、行删除||
|OPENGAUSS|是|LOGICAL_REPLICATION · 部分|**待实测**<br>可用 / 部分|**待实测**<br>可用 / 部分|受限 SQL、表格变更、行删除||
|OPENSEARCH|是|APPEND_FEED · 已验证|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 部分|原生查询、仅查询||
|ORACLE|是|TRANSACTION_LOG · 部分|**待实测**<br>可用 / 部分|**待实测**<br>可用 / 部分|受限 SQL、表格变更、行删除||
|OSCAR|是|TRANSACTIONAL_OUTBOX · 部分|**待实测**<br>已验证 / 部分|**待实测**<br>已验证 / 部分|受限 SQL、表格变更、行删除||
|PARQUET|是|—|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 已验证|挂载文件预览||
|PERCONA_SERVER|是|TRANSACTION_LOG · 部分|**待实测**<br>已验证 / 部分|**待实测**<br>已验证 / 部分|受限 SQL、表格变更、行删除||
|POLARDB|是|TRANSACTION_LOG · 模拟|**待实测**<br>可用 / 模拟|**待实测**<br>可用 / 模拟|受限 SQL、表格变更、行删除||
|POSTGRESQL|是|LOGICAL_REPLICATION · 已验证|**待实测**<br>已验证 / 已验证|**待实测**<br>可用 / 部分|受限 SQL、表格变更、行删除、结构变更||
|PULSAR|—|MESSAGE_STREAM · 已验证|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 已验证|消息目录、位置与元数据、受控发布、不展示正文||
|QDRANT|是|APPEND_FEED · 部分|**待实测**<br>已验证 / 部分|**待实测**<br>已验证 / 部分|原生查询、仅查询||
|RABBITMQ|—|—|—|**待实测**<br>已验证 / 已验证|消息目录、不展示正文||
|RABBITMQ_QUEUE|—|MESSAGE_STREAM · 已验证|**待实测**<br>已验证 / 已验证|—|消息目录、不展示正文||
|RABBITMQ_STREAM|—|MESSAGE_STREAM · 已验证|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 已验证|消息目录、不展示正文||
|REDIS|是|APPEND_FEED · 部分<br>★ REDIS_PSYNC_V1 · 部分|**待实测**<br>已验证 / 部分|**待实测**<br>已验证 / 部分|原生查询、条件替换、成员变更、键管理、集合内容、实例指标、逻辑库、慢查询||
|REDIS_STREAMS|—|MESSAGE_STREAM · 已验证|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 已验证|消息目录、位置与元数据、消费进度、受控发布、不展示正文||
|ROCKETMQ|—|MESSAGE_STREAM · 已验证|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 已验证|消息目录、不展示正文||
|SAP_HANA|是|TRANSACTIONAL_OUTBOX · 部分|**待实测**<br>已验证 / 部分|**待实测**<br>已验证 / 部分|受限 SQL、表格变更、行删除||
|SQLSERVER|是|DATABASE_CDC · 已验证|**待实测**<br>已验证 / 已验证|**待实测**<br>已验证 / 部分|受限 SQL、表格变更、行删除||
|STARROCKS|是|APPEND_FEED · 模拟|**待实测**<br>已验证 / 模拟|**待实测**<br>已验证 / 模拟|受限 SQL||
|TIDB|是|TRANSACTIONAL_OUTBOX · 部分<br>★ TICDC_OPEN_V1 · 部分|**待实测**<br>已验证 / 部分|**待实测**<br>已验证 / 部分|受限 SQL、表格变更、行删除||

## PostgreSQL 全量接增量的组合预检

47 个目标中 45 个通过组合预检。仍需核对实例、键、字段和配置。行写入协议未声明支持 TRUNCATE 时，遇到该事件应停止复制。

未通过的目标及原因

- CSV · TARGET_INCREMENTAL_APPLY_UNSUPPORTED
- PARQUET · TARGET_INCREMENTAL_APPLY_UNSUPPORTED

## 当前制品待实测的路径

同一产品可有多条采集路径。缺少某条路径的实测记录不代表该产品缺少实现。原生与兼容路径分别验收，不能相互替代。

|方向|路径|数量|产品标识|
|---|---|---:|---|
|目标端|STREAM_PUBLISH|11|ACTIVEMQ_ARTEMIS、ACTIVEMQ_CLASSIC、EMQX、IBM_MQ、KAFKA、NATS_JETSTREAM、PULSAR、RABBITMQ、RABBITMQ_STREAM、REDIS_STREAMS、ROCKETMQ|
|目标端|TARGET_APPLY|35|APACHE_AGE、CLICKHOUSE、CLOUDBERRY、CSV、DM、DORIS、ELASTICSEARCH、GAUSSDB、GBASE_8A、GBASE_8C、GBASE_8S、GREENPLUM、H2_DATABASE、HBASE、HIVE、KINGBASE、MARIADB、MONGODB、MYSQL、NEBULAGRAPH、OCEANBASE、OPENGAUSS、OPENSEARCH、ORACLE、OSCAR、PARQUET、PERCONA_SERVER、POLARDB、POSTGRESQL、QDRANT、REDIS、SAP_HANA、SQLSERVER、STARROCKS、TIDB|
|源端|AGE_PGOUTPUT_V1|1|APACHE_AGE|
|源端|APPEND_FEED|12|APACHE_AGE、CLICKHOUSE、DORIS、ELASTICSEARCH、GBASE_8A、HBASE、HIVE、NEBULAGRAPH、OPENSEARCH、QDRANT、REDIS、STARROCKS|
|源端|CHANGE_STREAM|1|MONGODB|
|源端|DATABASE_CDC|1|SQLSERVER|
|源端|DM_LOGMNR_V1|1|DM|
|源端|GBASE8C_MPPDB_V1|1|GBASE_8C|
|源端|GBASE8S_CDC_V66|1|GBASE_8S|
|源端|KINGBASE_DECODERBUFS_V1|1|KINGBASE|
|源端|LOGICAL_REPLICATION|3|GAUSSDB、OPENGAUSS、POSTGRESQL|
|源端|MESSAGE_STREAM|11|ACTIVEMQ_ARTEMIS、ACTIVEMQ_CLASSIC、EMQX、IBM_MQ、KAFKA、NATS_JETSTREAM、PULSAR、RABBITMQ_QUEUE、RABBITMQ_STREAM、REDIS_STREAMS、ROCKETMQ|
|源端|OBCDC_V1|1|OCEANBASE|
|源端|REDIS_PSYNC_V1|1|REDIS|
|源端|SNAPSHOT|2|CSV、PARQUET|
|源端|TICDC_OPEN_V1|1|TIDB|
|源端|TRANSACTIONAL_OUTBOX|12|CLOUDBERRY、DM、GBASE_8C、GBASE_8S、GREENPLUM、H2_DATABASE、KINGBASE、MARIADB、OCEANBASE、OSCAR、SAP_HANA、TIDB|
|源端|TRANSACTION_LOG|5|MARIADB、MYSQL、ORACLE、PERCONA_SERVER、POLARDB|
|源端|WAL_REPLICATION|1|HBASE|
