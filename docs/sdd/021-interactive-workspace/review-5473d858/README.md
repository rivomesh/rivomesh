# 连接器逐项核对

本轮制品 `5473d8581506180bfe59c6a15431a3ccd2096f7b06f797e357bcc36b08563847`。共 47 个产品标识，92 个源端和目标端角色，103 条路径。本批完整实测 97 条。

|当前制品|角色总数|已验证|部分验证|待实测|
|---|---:|---:|---:|---:|
|源端|46|43|0|3|
|目标端|46|44|0|2|

每个角色的所有路径均通过时，才计作已验证。下表粗体为本次制品的角色实测状态，第二行依次为历史登记、各路径的声明汇总。✓ 表示该制品在所列版本和拓扑通过全部必测项，△ 表示仅覆盖部分检查。空白表示本批无报告。详见 [验收矩阵](matrix.json)。

★ 表示新任务向导优先选择。增量路径除消息流外均声明新增、修改和删除。PostgreSQL 还捕获 TRUNCATE，目标是否能处理需单独核对。消息消费不计为数据库全量或 CDC。工作区按已安装扩展列出，受连接权限、端点及对象条件限制。

|产品标识|全量|增量或消费路径（声明）|源端实测<br>登记 / 声明|目标实测<br>登记 / 声明|数据工作区|本批实测|
|---|---|---|---|---|---|---|
|ACTIVEMQ_ARTEMIS|—|MESSAGE_STREAM · 已验证|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 已验证|消息目录、不展示正文|源端 MESSAGE_STREAM ✓<br>目标端 STREAM_PUBLISH ✓|
|ACTIVEMQ_CLASSIC|—|MESSAGE_STREAM · 已验证|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 已验证|消息目录、不展示正文|源端 MESSAGE_STREAM ✓<br>目标端 STREAM_PUBLISH ✓|
|APACHE_AGE|是|APPEND_FEED · 部分<br>★ AGE_PGOUTPUT_V1 · 部分|**已验证**<br>已验证 / 部分|**已验证**<br>已验证 / 部分|受限 SQL、表格变更、行删除|源端 AGE_PGOUTPUT_V1 ✓<br>源端 APPEND_FEED ✓<br>目标端 TARGET_APPLY ✓|
|CLICKHOUSE|是|APPEND_FEED · 部分|**已验证**<br>已验证 / 部分|**已验证**<br>可用 / 部分|受限 SQL|源端 APPEND_FEED ✓<br>目标端 TARGET_APPLY ✓|
|CLOUDBERRY|是|TRANSACTIONAL_OUTBOX · 部分|**已验证**<br>已验证 / 部分|**已验证**<br>已验证 / 部分|受限 SQL、表格变更、行删除|源端 TRANSACTIONAL_OUTBOX ✓<br>目标端 TARGET_APPLY ✓|
|CSV|是|—|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 已验证|挂载文件预览|源端 SNAPSHOT ✓<br>目标端 TARGET_APPLY ✓|
|DM|是|TRANSACTIONAL_OUTBOX · 部分<br>DM_LOGMNR_V1 · 实验|**已验证**<br>可用 / 部分|**已验证**<br>可用 / 部分|受限 SQL、表格变更、行删除|源端 DM_LOGMNR_V1 ✓<br>源端 TRANSACTIONAL_OUTBOX ✓<br>目标端 TARGET_APPLY ✓|
|DORIS|是|APPEND_FEED · 模拟|**已验证**<br>已验证 / 模拟|**已验证**<br>可用 / 部分|受限 SQL|源端 APPEND_FEED ✓<br>目标端 TARGET_APPLY ✓|
|ELASTICSEARCH|是|APPEND_FEED · 已验证|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 部分|原生查询、文档新增、条件替换与删除|源端 APPEND_FEED ✓<br>目标端 TARGET_APPLY ✓|
|EMQX|—|MESSAGE_STREAM · 已验证|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 已验证|消息目录、不展示正文|源端 MESSAGE_STREAM ✓<br>目标端 STREAM_PUBLISH ✓|
|GAUSSDB|是|LOGICAL_REPLICATION · 实验|**待实测**<br>可用 / 实验|**已验证**<br>可用 / 部分|受限 SQL、表格变更、行删除|目标端 TARGET_APPLY ✓|
|GBASE_8A|是|APPEND_FEED · 模拟|**已验证**<br>已验证 / 模拟|**已验证**<br>可用 / 部分|受限 SQL|源端 APPEND_FEED ✓<br>目标端 TARGET_APPLY ✓|
|GBASE_8C|是|TRANSACTIONAL_OUTBOX · 部分<br>★ GBASE8C_MPPDB_V1 · 部分|**已验证**<br>已验证 / 部分|**已验证**<br>可用 / 部分|受限 SQL、表格变更、行删除|源端 GBASE8C_MPPDB_V1 ✓<br>源端 TRANSACTIONAL_OUTBOX ✓<br>目标端 TARGET_APPLY ✓|
|GBASE_8S|是|TRANSACTIONAL_OUTBOX · 部分<br>GBASE8S_CDC_V66 · 实验|**已验证**<br>已验证 / 部分|**已验证**<br>可用 / 部分|受限 SQL、表格变更、行删除|源端 GBASE8S_CDC_V66 ✓<br>源端 TRANSACTIONAL_OUTBOX ✓<br>目标端 TARGET_APPLY ✓|
|GREENPLUM|是|TRANSACTIONAL_OUTBOX · 部分|**已验证**<br>已验证 / 部分|**已验证**<br>已验证 / 部分|受限 SQL、表格变更、行删除|源端 TRANSACTIONAL_OUTBOX ✓<br>目标端 TARGET_APPLY ✓|
|H2_DATABASE|是|TRANSACTIONAL_OUTBOX · 部分|**已验证**<br>已验证 / 部分|**已验证**<br>已验证 / 部分|受限 SQL、表格变更、行删除|源端 TRANSACTIONAL_OUTBOX ✓<br>目标端 TARGET_APPLY ✓|
|HBASE|是|★ WAL_REPLICATION · 部分<br>APPEND_FEED · 部分|**已验证**<br>已验证 / 部分|**已验证**<br>可用 / 部分|原生查询、仅查询|源端 APPEND_FEED ✓<br>源端 WAL_REPLICATION ✓<br>目标端 TARGET_APPLY ✓|
|HIVE|是|APPEND_FEED · 模拟|**已验证**<br>已验证 / 模拟|**已验证**<br>可用 / 部分|受限 SQL|源端 APPEND_FEED ✓<br>目标端 TARGET_APPLY ✓|
|IBM_DB2|是|TRANSACTIONAL_OUTBOX · 部分<br>DB2_READ_LOG_V1（仅增量） · 模拟|**待实测**<br>可用 / 部分|**待实测**<br>可用 / 部分|受限 SQL、表格变更、行删除||
|IBM_MQ|—|MESSAGE_STREAM · 已验证|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 已验证|消息目录、不展示正文|源端 MESSAGE_STREAM ✓<br>目标端 STREAM_PUBLISH ✓|
|KAFKA|—|MESSAGE_STREAM · 已验证|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 已验证|消息目录、位置与元数据、消费进度、受控发布、位点调整、不展示正文|源端 MESSAGE_STREAM ✓<br>目标端 STREAM_PUBLISH ✓|
|KINGBASE|是|TRANSACTIONAL_OUTBOX · 部分<br>★ KINGBASE_DECODERBUFS_V1 · 部分|**已验证**<br>可用 / 部分|**已验证**<br>可用 / 部分|受限 SQL、表格变更、行删除|源端 KINGBASE_DECODERBUFS_V1 ✓<br>源端 TRANSACTIONAL_OUTBOX ✓<br>目标端 TARGET_APPLY ✓|
|MARIADB|是|★ TRANSACTION_LOG · 部分<br>TRANSACTIONAL_OUTBOX · 部分|**已验证**<br>已验证 / 部分|**已验证**<br>已验证 / 部分|受限 SQL、表格变更、行删除|源端 TRANSACTIONAL_OUTBOX ✓<br>源端 TRANSACTION_LOG ✓<br>目标端 TARGET_APPLY ✓|
|MONGODB|是|CHANGE_STREAM · 已验证|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 部分|集合与等值查询、文档新增、条件替换与删除、索引、样本分组|源端 CHANGE_STREAM ✓<br>目标端 TARGET_APPLY ✓|
|MYSQL|是|TRANSACTION_LOG · 部分|**已验证**<br>可用 / 部分|**已验证**<br>可用 / 部分|受限 SQL、表格变更、行删除|源端 TRANSACTION_LOG ✓<br>目标端 TARGET_APPLY ✓|
|NATS_JETSTREAM|—|MESSAGE_STREAM · 已验证|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 已验证|消息目录、位置与元数据、消费进度、受控发布、不展示正文|源端 MESSAGE_STREAM ✓<br>目标端 STREAM_PUBLISH ✓|
|OCEANBASE|是|TRANSACTIONAL_OUTBOX · 部分<br>OBCDC_V1 · 实验|**已验证**<br>已验证 / 部分|**已验证**<br>已验证 / 部分|受限 SQL、表格变更、行删除|源端 OBCDC_V1 ✓<br>源端 TRANSACTIONAL_OUTBOX ✓<br>目标端 TARGET_APPLY ✓|
|OPENGAUSS|是|LOGICAL_REPLICATION · 部分|**已验证**<br>可用 / 部分|**已验证**<br>可用 / 部分|受限 SQL、表格变更、行删除|源端 LOGICAL_REPLICATION ✓<br>目标端 TARGET_APPLY ✓|
|OPENSEARCH|是|APPEND_FEED · 已验证|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 部分|原生查询、仅查询|源端 APPEND_FEED ✓<br>目标端 TARGET_APPLY ✓|
|ORACLE|是|TRANSACTION_LOG · 部分|**已验证**<br>可用 / 部分|**已验证**<br>可用 / 部分|受限 SQL、表格变更、行删除|源端 TRANSACTION_LOG ✓<br>目标端 TARGET_APPLY ✓|
|OSCAR|是|TRANSACTIONAL_OUTBOX · 部分|**已验证**<br>已验证 / 部分|**已验证**<br>已验证 / 部分|受限 SQL、表格变更、行删除|源端 TRANSACTIONAL_OUTBOX ✓<br>目标端 TARGET_APPLY ✓|
|PARQUET|是|—|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 已验证|挂载文件预览|源端 SNAPSHOT ✓<br>目标端 TARGET_APPLY ✓|
|PERCONA_SERVER|是|TRANSACTION_LOG · 部分|**已验证**<br>已验证 / 部分|**已验证**<br>已验证 / 部分|受限 SQL、表格变更、行删除|源端 TRANSACTION_LOG ✓<br>目标端 TARGET_APPLY ✓|
|POLARDB|是|TRANSACTION_LOG · 模拟|**待实测**<br>可用 / 模拟|**待实测**<br>可用 / 模拟|受限 SQL、表格变更、行删除||
|POSTGRESQL|是|LOGICAL_REPLICATION · 已验证|**已验证**<br>已验证 / 已验证|**已验证**<br>可用 / 部分|受限 SQL、表格变更、行删除、结构变更|源端 LOGICAL_REPLICATION ✓<br>目标端 TARGET_APPLY ✓|
|PULSAR|—|MESSAGE_STREAM · 已验证|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 已验证|消息目录、位置与元数据、受控发布、不展示正文|源端 MESSAGE_STREAM ✓<br>目标端 STREAM_PUBLISH ✓|
|QDRANT|是|APPEND_FEED · 部分|**已验证**<br>已验证 / 部分|**已验证**<br>已验证 / 部分|原生查询、仅查询|源端 APPEND_FEED ✓<br>目标端 TARGET_APPLY ✓|
|RABBITMQ|—|—|—|**已验证**<br>已验证 / 已验证|消息目录、不展示正文|目标端 STREAM_PUBLISH ✓|
|RABBITMQ_QUEUE|—|MESSAGE_STREAM · 已验证|**已验证**<br>已验证 / 已验证|—|消息目录、不展示正文|源端 MESSAGE_STREAM ✓|
|RABBITMQ_STREAM|—|MESSAGE_STREAM · 已验证|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 已验证|消息目录、不展示正文|源端 MESSAGE_STREAM ✓<br>目标端 STREAM_PUBLISH ✓|
|REDIS|是|APPEND_FEED · 部分<br>★ REDIS_PSYNC_V1 · 部分|**已验证**<br>已验证 / 部分|**已验证**<br>已验证 / 部分|原生查询、条件替换、成员变更、键管理、集合内容、实例指标、逻辑库、慢查询|源端 APPEND_FEED ✓<br>源端 REDIS_PSYNC_V1 ✓<br>目标端 TARGET_APPLY ✓|
|REDIS_STREAMS|—|MESSAGE_STREAM · 已验证|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 已验证|消息目录、位置与元数据、消费进度、受控发布、不展示正文|源端 MESSAGE_STREAM ✓<br>目标端 STREAM_PUBLISH ✓|
|ROCKETMQ|—|MESSAGE_STREAM · 已验证|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 已验证|消息目录、不展示正文|源端 MESSAGE_STREAM ✓<br>目标端 STREAM_PUBLISH ✓|
|SAP_HANA|是|TRANSACTIONAL_OUTBOX · 部分|**已验证**<br>已验证 / 部分|**已验证**<br>已验证 / 部分|受限 SQL、表格变更、行删除|源端 TRANSACTIONAL_OUTBOX ✓<br>目标端 TARGET_APPLY ✓|
|SQLSERVER|是|DATABASE_CDC · 已验证|**已验证**<br>已验证 / 已验证|**已验证**<br>已验证 / 部分|受限 SQL、表格变更、行删除|源端 DATABASE_CDC ✓<br>目标端 TARGET_APPLY ✓|
|STARROCKS|是|APPEND_FEED · 模拟|**已验证**<br>已验证 / 模拟|**已验证**<br>已验证 / 模拟|受限 SQL|源端 APPEND_FEED ✓<br>目标端 TARGET_APPLY ✓|
|TIDB|是|TRANSACTIONAL_OUTBOX · 部分<br>★ TICDC_OPEN_V1 · 部分|**已验证**<br>已验证 / 部分|**已验证**<br>已验证 / 部分|受限 SQL、表格变更、行删除|源端 TICDC_OPEN_V1 ✓<br>源端 TRANSACTIONAL_OUTBOX ✓<br>目标端 TARGET_APPLY ✓|

## PostgreSQL 全量接增量的组合预检

46 个目标中 44 个通过组合预检。仍需核对实例、键、字段和配置。行写入协议未声明支持 TRUNCATE 时，遇到该事件应停止复制。

未通过的目标及原因

- CSV · TARGET_INCREMENTAL_APPLY_UNSUPPORTED
- PARQUET · TARGET_INCREMENTAL_APPLY_UNSUPPORTED

## 当前制品待实测的路径

同一产品可有多条采集路径。缺少某条路径的实测记录不代表该产品缺少实现。原生与兼容路径分别验收，不能相互替代。

|方向|路径|数量|产品标识|
|---|---|---:|---|
|目标端|TARGET_APPLY|2|IBM_DB2、POLARDB|
|源端|DB2_READ_LOG_V1|1|IBM_DB2|
|源端|LOGICAL_REPLICATION|1|GAUSSDB|
|源端|TRANSACTIONAL_OUTBOX|1|IBM_DB2|
|源端|TRANSACTION_LOG|1|POLARDB|
