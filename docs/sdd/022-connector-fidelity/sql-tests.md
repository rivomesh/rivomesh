# RM-SDD-022 · JDBC 原生行镜像开发验收

2026-12-29。本机隔离环境，合成数据。按 [冻结用例](baseline.json) 和 [共用规则](acceptance.md) 验收 FD-06、07、10、11、12。兼容测试仅支撑开发状态。除 PostgreSQL 和 H2 外，其余产品的完整保真发布仍为 BLOCKED。部分真实日志验证另列，不能替代全部厂商类型的实测。

## 实现与边界

- [共用 JDBC 库](../../../connectors/jdbc/native-rows/README.md) 提供列定义比较、原生读写、生成列跳过、回读校验与保存点回滚。根 POM 只注册模块。13 个产品分别注册 FidelityProvider，使用各自的取值、模式及采集限制。没有修改 runtime 或 connector-api。
- EXACT 仅描述本次传入列、类型参数和前后镜像。调用方须提供完整的目录、拓扑和解码列证据。未证明整表结构、依赖和事务边界时不能提升为整表严格保真。接口未替换既有任务默认映射。新建表由夹具准备，复杂类型没有自动建表承诺。
- C1/C2 兼容夹具按产品声明构造同构表，在 PostgreSQL 或 H2 上执行真实 SQL，分别比对空值、通常值、边界值、回滚、完整前后镜像、删除键及重复投递。各路由以其声明的模式执行计划检查。模拟路线以事务前后独立读取得到的镜像驱动行接口，未连接对应厂商线上日志。C3 共用测试另见下文。C4–C6 不适用。
- 计划标识为 native-rows-v1，测试参数由 [SqlMatrix](../../../tests/fidelity/sql/SqlMatrix.java) 固定。模拟版本明确为 simulation-1，差异覆盖版本与模式匹配规则、列缺失、解码器类型、精度、字符集和计划漂移。直接调用的行接口不产生控制台任务指纹。

## 本轮证据

|用例及对象|路线和输入|实际结果|
|---|---|---|
|AC-FD-06 · origin → copied|GaussDB LOGICAL_REPLICATION，集中式、CN、DN 及集中式 → PostgreSQL|兼容 PASS。NUMERIC(20,6)、中文、7 万字符、ff00、JSONB、下界 0 数组、带偏移时间。集中式和 CN 同构严格，DN 仅增量并拒绝组合。PG 模式 NVARCHAR2 → VARCHAR、CLOB → TEXT 在声明一致时为 LOSSLESS，拒绝严格跨库和数组降级。完整文本帧读取更新前后和删除镜像，+05:30 与同一 UTC 时刻一致。CN 重叠、倒序及不连续回读由 GaussDbCnDecodingTest、GaussDbCnProgressTest 守住。|
|AC-FD-07 · PostgreSQL 17.12，pgJDBC 42.7.14|LOGICAL_REPLICATION，public.src → fresh、existing，REPLICA IDENTITY FULL，隔离 pgoutput 槽|实库 PASS。原生目录、原始 pgoutput 元组和独立 SQL 三方检查。int2、int4、varchar、numeric(12,2)、UUID、JSON、JSONB、枚举、域、负标度、微秒、生成列及数组。驱动二进制转换曾丢下界，改服务端转文本后以 prepareThreshold=1 重测，0 和 −1 均保留。枚举、域漂移及未支持的 point 均拒绝。旧整数和 scalar-v2 由原有 Pipeline 复测全量、增量、持久重启与升级。|
|AC-FD-10 · openGauss|LOGICAL_REPLICATION|兼容 PASS。PG 模式 int4、numeric、timestamp(6) 和空串变 NULL，拒绝 A 模式与 PG 模式混用。|
|AC-FD-10 · KingbaseES|TRANSACTIONAL_OUTBOX、KINGBASE_DECODERBUFS_V1|兼容 PASS。int4、varchar(8)、numeric(12,2)。独立合成 decoderbufs 帧比对 1.20 和 −9999999999.99。缩减字段、超过声明标度拒绝。仅接受精确文本数值。|
|AC-FD-10 · GBase 8c|TRANSACTIONAL_OUTBOX、GBASE8C_MPPDB_V1|兼容 PASS。int4、varchar、bytea。合成 mppdb 帧按 OID 17 比较 00 和 ff00，拒绝错误类型及奇数长度十六进制。实际槽插件输出格式、槽创建及恢复仍需厂商环境验证。|
|AC-FD-11 · Oracle|TRANSACTION_LOG|兼容 PASS。NUMBER(20,6)、带时间 DATE、RAW、70001 字符 CLOB。负标度阻断，模拟目标截断后回滚。另有 OracleRedoDmlTest。|
|AC-FD-11 · SQL Server|DATABASE_CDC|兼容 PASS。DATETIME2(7)、DATETIMEOFFSET(7)、GUID、NVARCHAR。保留第七位和 +05:30，实际压至六位触发回滚。另有 SqlServerCdcSourceTest 的排序和配对反例。|
|AC-FD-11 · IBM Db2|TRANSACTIONAL_OUTBOX、DB2_READ_LOG_V1|兼容 PASS。可空 VARCHAR、INTEGER、34 位 DECFLOAT、TIMESTAMP。读日志只接受增量。合成 DMS 交错事务、回滚、过滤空页、游标缺口和重复页检查通过。进程退出 81 后从 7/1 恢复，尾页无重复投递。|
|AC-FD-12 · DM|TRANSACTIONAL_OUTBOX、DM_LOGMNR_V1|兼容 PASS。ID、NOTE、VARCHAR2、NUMBER(12,2)。字符替换触发回滚。另以 DM8 隔离实例验证归档范围、回滚、SCN 恢复和删除。|
|AC-FD-12 · GBase 8s|TRANSACTIONAL_OUTBOX、GBASE8S_CDC_V66|兼容 PASS。SERIAL、MONEY、INTERVAL 和 DATETIME 五位小数。另以 8s 隔离实例验证完整行、重连、回滚排除、未确认重投、离线删除和无效 LSN。|
|AC-FD-12 · Oscar|TRANSACTIONAL_OUTBOX|兼容 PASS。INTEGER、DECIMAL、CHAR(8) 的尾部空格和 TIMESTAMP 微秒。|
|AC-FD-12 · SAP HANA|TRANSACTIONAL_OUTBOX|兼容 PASS。SMALLDECIMAL 用十进制浮点兼容表示，另验证 NVARCHAR、SECONDDATE 和标度差异。|
|AC-FD-12 · H2 2.2.224|TRANSACTIONAL_OUTBOX，独立业务表|实库行接口 PASS。UUID、含 NULL 的 INTEGER ARRAY、JSON null、带偏移时间。日志和目标为两个独立文件。四次 JVM 启动，日志落盘和目标提交未回执各停止一次，随后恢复并复核，只有一行和一份回执。|

## 复现和报告

JDK 23。开发包 SHA-256 为 `44b2c3bed895b129a4aa9a8fc9dc74a309c4a7957f5dbcce135ab6e5a913d1ad`，升级基线 `b853c085c01df7a06d4e1815da62f733cb29eefb6553ce185ecba7c8c8eab503`。Maven 19 个测试类共 173 项通过。日志在 target/fd4/build.log，隔离测试在 target/fd4/report/ 下的 artifacts.sha256、check.log、dm.log、8s.log。驱动随应用包，DM 与 GBase 8s 另用本地厂商驱动。复测均使用临时对象，无外部连接。

```sh
jar=target/fd4/verified.jar
bash tests/fidelity/sql/check.sh "$jar" target/fd3/routes.jar target/fd4/report
python3 tests/fixtures/workspace/dm_log_probe.py "$jar"
GBASE_RUNTIME_CP="$PWD/$jar" python3 tests/fixtures/workspace/gbase8s_cdc.py --records
```

FD-30 仍需使用同一发布候选包、真实版本与拓扑验证完整路径。上述行接口未自动启用任何现有任务，也未把模拟档案升级为 VERIFIED。
