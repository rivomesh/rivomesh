# 全连接器数据保真复核 · 2026-12-29

**建议决策**　同步任务在启动前回答“沿这条采集和写入路径，哪些数据会变化”。产品页展示支持范围。任务页根据实际表、主题、集合、版本、配置和目标做判定。已有任务维持原映射。本报告是设计建议，未启用新行为。

## 1　复核口径

以开发环境制品 `6bd595f517e666791cf7656df3a684d0efd8fddf0fa2615284323ba8cca48dc2` 的能力接口快照为准，交叉核对仓库实现与已有验收记录。本次没有逐库重跑。下表“已有”指注册或实现，待验列包含未覆盖和缺少证据两种情况。未声明不直接推断为不可用。

- 47 个源角色、47 个目标角色，另有 1 个 H2 日志角色。RabbitMQ 队列源 RABBITMQ_QUEUE 和目标 RABBITMQ 合并为一行，原始产品 ID 合计 48 个。按使用场景整理为 8 个已接入类别和 5 个预留类别。
- 58 条源路径包含 44 条全量衔接增量、Db2 一条纯增量、2 条文件全量、11 条消息消费。47 条目标路径包含 34 条全量及增量应用、2 条仅全量、11 条消息发布。105 条角色路径不能推导任意两端都能配对。
- 20 个源有日志、逻辑复制、数据库 CDC、变更流或 WAL 路径。其余 14 个可增量源中，H2、Oscar、HANA、Greenplum、Cloudberry 只有事务变更表，ClickHouse、Doris、StarRocks、Hive、GBase 8a、NebulaGraph、OpenSearch、Elasticsearch、Qdrant 只有上游发布变更。原生路径也可能需要 SDK、特定版本、专用表、静默切换或外部采集服务。
- PostgreSQL 源声明 TRUNCATE，目标清单没有声明该操作。DDL 也不能从工作区改表能力推导出复制支持。预检应对不匹配操作明确阻断或要求单独处理，不能静默跳过。
- [SDD-014 验收](../014-sync-performance/acceptance.md)覆盖的是两套同产品标量档案。部分产品另有专用转换、原生回执、二进制传输或特定类型实测。缺少命名档案不表示这些数据全部丢失。历史角色实测不覆盖任意类型、新构建或任意下游。
- 以下各表按标识核对。工作区列来自源角色的 workspaceFeatures，描述平台公开的操作粒度。SQL 表格变更不保证所有表可改，消息目录可以包含订阅统计。同步目标写入和操作员在工作区写入是两条独立路径。

## 2　逐产品矩阵

采集列中“优先”和“显式”来自注册的选择策略，实际任务须核对其绑定路径。变更表要求业务在同一事务内记录变更。发布记录要求上游完整发布，未发布的修改或删除不会自动补齐。除文件与消息外，表内产品均有全量和增量能力声明，Db2 单独标明纯增量例外。


### 关系数据库

|产品 ID|源采集路径|工作区声明|现有范围或限制|优先补齐或实测|
|---|---|---|---|---|
|GAUSSDB|逻辑复制|受限SQL、表格变更、删除|集中式、CN、DN 的列解码范围不同|优先验证到 PostgreSQL 的 NVARCHAR2 字符长度、CLOB、BYTEA、NUMERIC、JSONB、text[] 下界和时区。分别测试全量、更新前后镜像和删除键|
|POSTGRESQL|逻辑复制|受限SQL、表格变更、删除、DDL|postgresql-scalar-v2 保留部分整数、VARCHAR 和标准 NUMERIC|UUID、无约束或负标度 NUMERIC、JSON 与 JSONB 区分、数组、枚举、域、范围、时间精度|
|MYSQL|事务日志|受限SQL、表格变更、删除|mysql-scalar-v1 保留常规整数、符号位、标准有符号 DECIMAL、定长和变长二进制|TINYINT(1)、BIT、ENUM、SET、字符集、排序规则、零日期、TIME 时长、空间参考系。默认路径另查 BINARY 主键尾零|
|MARIADB|事务日志（优先）<br>变更表|受限SQL、表格变更、删除|原生 Binlog 单表路径的类型集比 JDBC 快照窄|先校验有符号整数和 utf8mb4 VARCHAR 以外的列能否解码，再扩展 DECIMAL、无符号数、JSON 和时间|
|PERCONA_SERVER|事务日志|受限SQL、表格变更、删除|GTID 行日志可用，MySQL 同构档案按产品 ID 绑定|复用已证明等价的整数、二进制和精度规则，补版本差异及现有表校验|
|POLARDB|事务日志|受限SQL、表格变更、删除|MySQL 8.0 主地址，普通 MySQL 兼容模拟不算产品实测|专用可写主库验证 ROW/FULL、GTID、日志缺口、字符集和双向类型回读|
|OCEANBASE|变更表<br>OBCDC_V1（显式）|受限SQL、表格变更、删除|按 MySQL 模式及 libobcdc 实际输出限定|比对两条路径的精度、空串、时间、字符排序和完整镜像，不能外推其他兼容模式|
|TIDB|变更表<br>TICDC_OPEN_V1（优先）|受限SQL、表格变更、删除|TiCDC Open Protocol 经过外部消息通道|核对 JSON 数字、无符号上界、BIT、时间和二进制的二次编码，验证删除前镜像|
|OPENGAUSS|逻辑复制|受限SQL、表格变更、删除|PG 模式逻辑复制，另有特定兼容模式转换|区分 PG 与 A 模式，核对空字符串、NUMBER、时间及大对象|
|KINGBASE|变更表<br>KINGBASE_DECODERBUFS_V1（优先）|受限SQL、表格变更、删除|专用 decoderbufs 路径限定表结构|扩展 int4、varchar 以外的镜像并分兼容模式验证|
|GBASE_8C|变更表<br>GBASE8C_MPPDB_V1（优先）|受限SQL、表格变更、删除|专用 mppdb_decoding 路径限定表结构|验证数值标度、二进制、时区、分布键和跨节点重启|
|ORACLE|事务日志|受限SQL、表格变更、删除|Flashback 与 LogMiner，另有 MySQL 系列转换|NUMBER 无精度及负标度、DATE 含时间、时区、RAW、空串、完整 LOB 与原生二进制 JSON|
|SQLSERVER|数据库 CDC|受限SQL、表格变更、删除|CDC 表、LSN 恢复|NVARCHAR 补充字符、DATETIME2 第七位、DATETIMEOFFSET 原偏移、GUID、MONEY、rowversion 和计算列|
|IBM_DB2|变更表<br>DB2_READ_LOG_V1（显式）|受限SQL、表格变更、删除|原生路径只采增量，单张主键表、非空定长整数。全量衔接走变更表|扩展可空和变长行、DECIMAL、DECFLOAT、GRAPHIC、时间及 LOB，另验部分回滚与过滤空页|
|DM|变更表<br>DM_LOGMNR_V1（显式）|受限SQL、表格变更、删除|LogMiner 路径有专用列和空表起点限制|核对 NUMBER、VARCHAR2、日期、LOB 及日志镜像，不能用目标写入测试替代源端测试|
|GBASE_8S|变更表<br>GBASE8S_CDC_V66（显式）|受限SQL、表格变更、删除|syscdcv1 和变更表分别验证|SERIAL 的值与自增行为、DATETIME 分量、INTERVAL、MONEY、字符集|
|OSCAR|变更表|受限SQL、表格变更、删除|业务维护变更表|核对 JDBC 和变更表中小数、定长字符、时间、LOB 的一致性|
|SAP_HANA|变更表|受限SQL、表格变更、删除|单表主键变更表|SMALLDECIMAL、NVARCHAR、SECONDDATE、时间精度、二进制与 LOB|
|H2_DATABASE|变更表|受限SQL、表格变更、删除|TCP 业务库与外部日志角色独立|UUID、ARRAY、JSON、时区。日志落盘及往返编码单独验收|

### 分析数据库

|产品 ID|源采集路径|工作区声明|现有范围或限制|优先补齐或实测|
|---|---|---|---|---|
|GREENPLUM|变更表|受限SQL、表格变更、删除|协调节点、普通非分区表|数组、NUMERIC、分布键、唯一性与跨 Segment 一致性|
|CLOUDBERRY|变更表|受限SQL、表格变更、删除|协调节点读取，单表变更表|验证 PG 类型修饰符、分布和分区差异，不直接继承 Greenplum 的证据|
|CLICKHOUSE|发布记录|受限SQL|MergeTree 源，目标有 RowBinary 写入|UInt、Decimal、DateTime64、Nullable、LowCardinality、数组、元组、Map 与引擎合并后的实际结果|
|DORIS|发布记录|受限SQL|FE 读取、Stream Load 写入|LARGEINT、DECIMAL、DATETIMEV2、复杂类型及聚合键是否合并原行|
|STARROCKS|发布记录|受限SQL|内部 OLAP 表|高精度数、JSON、ARRAY、MAP、STRUCT，核对主键和聚合模型|
|HIVE|发布记录|受限SQL|HiveServer2 事务表|分区列、DECIMAL、时间、嵌套 LIST、MAP、STRUCT、UNION 和文件空值|
|GBASE_8A|发布记录|受限SQL|EXPRESS 表|字符编码、定长补空格、二进制、DECIMAL 和时间精度|

### NoSQL 数据库

|产品 ID|源采集路径|工作区声明|现有范围或限制|优先补齐或实测|
|---|---|---|---|---|
|MONGODB|变更流|数据访问、条件替换、索引、分组|副本集变更流与规范扩展 JSON，目标有关系表写集合路径|逐 BSON 类型回读 ObjectId、Int64、Decimal128、Binary 子类型、时间戳、缺失与 null、字段顺序和嵌套。检查普通文档与扩展 JSON 标记冲突|
|REDIS|发布记录<br>REDIS_PSYNC_V1（优先）|数据访问、条件替换、成员替换、键管理、集合内容、实例指标、逻辑库、慢查询|PSYNC 限单逻辑库的特定字符串或 Hash 档案。关系目标写 JSON 键值|不能从工作区可浏览推断可复制。补二进制键、TTL 绝对到期、混合类型、List 顺序、Set、ZSet 分数、Stream 条目及过期删除|
|HBASE|WAL（优先）<br>发布记录|数据访问|REST 全量与 WAL 插件有不同版本和 Region 限制。目标写专用表|按字节核对 RowKey、列族、限定符、时间戳、多版本、同时间戳覆盖及删除范围|

### 消息系统

|产品 ID|源采集路径|工作区声明|现有范围或限制|优先补齐或实测|
|---|---|---|---|---|
|KAFKA|流消费|目录、定位、组进度、发布、位点|分区、偏移、时间、字节键值、有序头。已有 Kafka 原样路径，要求分区匹配|空值与墓碑、重复二进制头、时间策略、事务可见性和 Schema 引用。不能照搬目标 offset|
|PULSAR|流消费|目录、定位、发布|主题实例、ledger、entry、发布与事件时间、键值及属性|分区与批内 ID、排序键、Schema 版本、延迟消息、属性和订阅恢复。目录能列分区不表示消费路径覆盖分区|
|RABBITMQ_QUEUE|流消费|目录|队列实例、消息 ID、Exchange、路由键、载荷与属性|AMQP 字段表原生类型、返回地址、优先级、剩余 TTL、路由与重投|
|RABBITMQ_STREAM|流消费|目录|流、原生偏移、块时间和载荷|Super Stream 分区、应用属性、注解、消息段、生产者去重|
|ROCKETMQ|流消费|目录|队列偏移、CommitLog 偏移、Keys、Tags、属性及时间|队列顺序、事务可见性、延迟级别、用户属性及目标再生成 ID|
|NATS_JETSTREAM|流消费|目录、定位、组进度、发布|流实例、序号、Subject、时间、头及载荷|多值头、Reply、去重窗口、消费者确认与重新投递|
|REDIS_STREAMS|流消费|目录、定位、组进度、发布|流名、条目 ID、JSON 字段表示|按有序字节对回读重复字段与二进制。检查 ID 冲突，消费组待确认状态另管|
|IBM_MQ|流消费|目录|队列身份、消息 ID、Format、CCSID、载荷|MQMD、MQRFH2、关联 ID、编码转换、消息分组、过期和同步点|
|ACTIVEMQ_CLASSIC|流消费|目录|队列标记、序号、原生 ID、载荷|JMS 消息类型、类型化属性、关联 ID、过期、重投。对象正文只作为不透明字节|
|ACTIVEMQ_ARTEMIS|流消费|目录|队列身份、原生 ID、载荷|区分 CORE、JMS、AMQP，验证属性类型、调度、持久性和路由|
|EMQX|流消费|目录|客户端、主题、事件 ID、载荷|QoS、Retain、MQTT 5 用户属性、响应主题、过期时间和会话重连|

### 图数据库

|产品 ID|源采集路径|工作区声明|现有范围或限制|优先补齐或实测|
|---|---|---|---|---|
|APACHE_AGE|发布记录<br>AGE_PGOUTPUT_V1（优先）|受限SQL、表格变更、删除|源读取顶点、边和原图 ID，目标支持图实体投影|agtype 数值、标签、方向、重边、自环、顶点 ID 重映射和删除依赖|
|NEBULAGRAPH|发布记录|数据访问|源保留点、边和 Rank，目标只写 rm_row 点标签|先补真实边和标签重建，核对 VID 类型、Rank、多标签、边属性及删除顺序|

### 搜索与索引

|产品 ID|源采集路径|工作区声明|现有范围或限制|优先补齐或实测|
|---|---|---|---|---|
|ELASTICSEARCH|发布记录|数据访问、条件替换|实体索引至文档表，目标批量写入并发布别名|分别验证原文、ID、routing、mapping、nested、分析器、模板与别名。源版本号不能直接充当目标并发令牌|
|OPENSEARCH|发布记录|数据访问|实体索引读取与别名发布|独立验收字段映射、分析器、向量配置、路由、数字精度和查询行为|

### 向量与 AI 存储

|产品 ID|源采集路径|工作区声明|现有范围或限制|优先补齐或实测|
|---|---|---|---|---|
|QDRANT|发布记录|数据访问|已有稠密 Dot 向量及载荷路径|点 ID 类型、维度、浮点误差、距离函数、归一化、命名和稀疏向量、过滤和近邻结果|

### 湖仓与文件

|产品 ID|源采集路径|工作区声明|现有范围或限制|优先补齐或实测|
|---|---|---|---|---|
|CSV|仅全量|文件预览|CSV_UTF8_V1 挂载文件，全量|编码、BOM、引号、换行、空字符串、NULL、前导零及外部类型定义。没有定义时禁止推断无损|
|PARQUET|仅全量|文件预览|文档文件源，目标还有部分关系表列写入|区分读写覆盖。验证逻辑与物理类型、DECIMAL、时间单位、时区标记、嵌套和空列表|

## 3　尚未注册的五类产品

以下是拟议的接口验收条件。当前目录没有独立产品角色。已有 HTTP 回执示例、EMQX 消息通道和平台自身监控均不能据此计入整类支持。

|类别|源读取与增量边界|目标与保真重点|工作区及验收样例|
|---|---|---|---|
|时序数据库|序列、标签、字段和时间窗。明确乱序、迟到、回填、覆盖及范围删除|时间单位、精度、同时间戳冲突、保留期、降采样|曲线和原始点双视图。两个只差 1 ns 的点写入毫秒库应预警或阻断|
|API 与网络协议|分页快照、ETag、游标、Webhook、原始字节和多值头。轮询间隔不能证明删除完整|方法、状态码、内容协商、签名重建、幂等键、限流重试|受限调试与脱敏响应。验收分页中途变更、429、请求超时但服务端已提交|
|企业应用与 SaaS|租户、对象、关联、增量令牌、软删除和权限可见范围|外部 ID 映射、枚举、币种、小数、附件、引用顺序及 API 配额|业务对象与差异预览。区分空值、字段未返回、权限收回和删除|
|工业互联网与物联网|设备、点位、采样、事件、断连补传。传输 QoS 与业务采样完整性分别计量|数据类型、单位、比例、字节序、质量码、源时间与接收时间|设备树、实时值、质量和离线状态。遥测回放不得触发设备控制写入|
|日志与可观测性|日志、指标、追踪分开建模。文件轮转、批次、采样和乱序|Trace/Span 关联、结构化属性、直方图桶、累计与差分、时间精度|检索、指标、调用链。测试计数器重置、日志跨行、部分 Span 缺失和敏感字段过滤|

## 4　统一模型建议

### 4.1 复用已有抽象，分开六个问题

|问题|复用或新增|边界|
|---|---|---|
|能复制什么|复用 ReplicationProfile 的模式、采集机制、操作、前置条件、衔接方式|不能从数据库家族自动继承另一产品的能力。消息消费不等同于全量快照|
|对象是什么|新增资源路径与稳定身份|连接、租户、数据库或 namespace、表或 topic、分区、对象版本。名称和不可变身份分开，识别同名重建|
|值是什么|扩展原生类型和结构描述|保留原生定义、逻辑类型、字节表示、精度、字符集、比较规则、时区、嵌套子类型和未知扩展。区分字段缺失、NULL、空字节及删除标记|
|如何转换|在 JdbcTargetPairing 和各非 JDBC Provider 上提供按路径规划接口|按实际两端协商值、结构、行为与可接受损失。多个目标逐个规划。建表、预检、预览、绑定和回读使用相同版本的计划|
|如何投递|复用日志、SourcePosition、回执、订阅和控制面，独立声明交付保证|区分消息身份、源游标、目标 ID 和应用幂等键。声明顺序范围、事务边界、确认时机、重放和去重期限|
|如何证明|复用验证状态，新增阶段、样例和证据范围|声明、运行观测、历史实测、当前构建实测分列。工作区的读、写、导出和审批证据各自独立|

建议接口形状如下。复用现有产品和能力注册。每个产品可有多种对象形态，避免在核心代码中加入按产品名称分支的转换表。

```text
ResourceRef       = product + version + dialect + topology + path + stableId + revision
RouteScope        = source + captureRoute + handoff + sink + applyMode + schemaVersion
ValueDescriptor   = nativeDefinition + logicalType + parameters + children + encoding
RecordShape       = Row | Document | KeyValue | WideCell | Message | Vertex | Edge
                  | SearchDocument | VectorPoint | FileRecord | Sample | Request | Event
MappingDecision   = scope + stage + fieldPath + dimension + grade + conditions
                  + transformId + reason + validationRule + fallback
DeliveryContract  = orderScope + transactionScope + ackPoint + replay + deduplication
WorkspaceContract = resourceKinds + browse + inspect + query + change + metrics + limits
Evidence          = scope + buildDigest + driverVersion + fixture + stage + operation
                  + expected + observed + verificationStatus + reportRef
```

### 4.2 分开保真等级、验证状态和准入

- 保真按值、结构、行为分别计算。EXACT 表示所比较维度完全等价，LOSSLESS 表示可以无损恢复，CONDITIONAL 要列约束和验证方法，LOSSY 要给出具体变化，UNSUPPORTED 表示无实现。UNKNOWN 表示证据或元数据不足，N/A 不参与汇总。不能用“兼容”掩盖未知。
- 验证状态继续使用 UNVERIFIED、SIMULATED、EXPERIMENTAL、PARTIALLY_VERIFIED、VERIFIED。实验性是成熟度，后续可单列，兼容保留现有枚举。实测通过有损转换不应显示为无损。
- 准入独立输出允许、需确认、阻断及原因。新任务 AUTO 先找无损路径，严格模式拒绝未证明映射。不安全的键碰撞、删除定位错误、事务拆分或游标丢失直接阻断。可接受的展示差异可显式确认。运行中遇到未知结构变化停在可重放边界。
- 预检取已选快照、增量、日志往返、转换、目标建表或存量表、参数绑定和回读能力的交集。全量看似成功但增量无法表达时，建任务前就应指出首个失败列及可选方案。工作区展示能力不应挡住独立的复制路径。
- 计划、类型版本和转换参数进入新任务指纹。旧任务保持原指纹与映射，升级先离线对比，变化涉及主键、顺序或位点时须评估重新建立基线。不能把变更表断点直接切到 Binlog、PSYNC 或逻辑槽。

### 4.3 消息、工作区与指标

原始转发、协议映射、仅正文、按 Schema 解码、RivoMesh 事件封装是不同输出契约。AUTO 是选择方式，不能无提示地将原样转发降为封装。无需下游 SDK 的普通消费者应能按选择的契约直接消费。分组消费或广播由目标产品和订阅配置决定。

- 消息原件保留原始键值字节、带类型且有序的多值头、属性、协议版本、内容类型、Schema 引用与原始时间。正文解析仅生成视图。不可跨集群照搬 Schema ID、位点、权限或 Broker 分配的 ID。重发单独选择保留绝对到期、重新计时或拒绝过期项。
- 工作区统一使用只读、变更申请、审批、直接执行，沿用租户和连接资源范围与底层账号约束。无需为每种数据类型再设开关。读取、消息发布、重放、位点变更在现有权限下分别做操作校验、影响预览和审计。浏览不得推进生产订阅、确认或删除消息。无法安全窥读时只展示元数据并解释原因。
- 目录按产品提供层级。Pulsar 已有 Tenant、Namespace、Topic、Partition、Subscription 及流入流出速率、字节吞吐、存储、积压、未确认、消费者和重投统计。Kafka 应关联集群、Topic、Partition、消费组及起止位点。队列类应体现虚拟主机或队列管理器、交换机、绑定、队列和消费者。不能把所有产品硬套到 Topic 树。
- 消息工作区声明中，11 条有目录，4 条有定位与发布，3 条有组进度，1 条有位点操作。订阅统计与专门的组进度查询分开。建议细分正文预览、Schema、重发、统计和管理操作，补齐目录下已实现但未独立标示的能力。
- 指标需带资源、单位、采样时刻、窗口和数据来源。区分平台采集速度、目标应用延迟及源系统原生积压。无权限、接口不支持、超时、过期、真实零分别呈现。SQL 增加日志滞留与应用水位，Redis 区分单库与实例，搜索区分分片与索引，文件区分已发现和已提交。
- 有限预览必须显式标出截断与脱敏，不允许截断值直接覆盖原值。大整数不经浏览器浮点转换，写入使用对象版本或原值前置条件，审批和执行复核相同资源身份与载荷摘要。工作区导出另验换行、公式注入、二进制和精度。

## 5　实施顺序和关闭条件

建议先做小范围端到端验收，再决定同族能否共享实现。下列均为拟议工作，未新增已完成的任务。

|顺序|交付|可关闭条件|
|---|---|---|
|P0 目录与预检|补充按路径、对象和阶段的能力声明，显示选中路径与未验证原因|47 组双端均可查询。覆盖快照可读但 CDC 不可读、源能 TRUNCATE 目标不能、无权限与未知四类负例|
|P0 首批试点|GaussDB → PostgreSQL，MySQL 和 PostgreSQL 同构，Kafka → Kafka|同一组数据经过预检、新建表和已有表、快照、增删改、崩溃续传及回读。Kafka 用分区、墓碑、重复头和消费者回读替代行操作。旧任务指纹不变|
|P1 扩充数据库|按方言复用并逐个覆盖其余关系及分析型产品|每个产品至少给出全量与实际增量路径各自的类型清单、反例和版本限制。对没有原生 CDC 的产品保留真实标签|
|P1 消息与 NoSQL|Pulsar 和其余消息协议、MongoDB、Redis、HBase|同构与跨协议分测。验证二进制、顺序、身份、过期、重放、无副作用浏览和受控写入|
|P2 专用结构|图、搜索、向量、文件及分析库复杂结构|除内容外比较图拓扑、索引查询、向量误差、文件逻辑类型，明确哪些只能投影|
|P2 预留领域|五类接口样例和契约测试|仅验证抽象可表达。没有真实 Provider 和对应证据前不计入已支持或已验证|

每条路径建立最小正例、边界值、负例、故障恢复、目标原生回读及版本记录。相同类型记录大小写、排序规则、空值与键唯一性。消息以独立消费者观察结果。对不可逆投影明确记录丢弃项。实库证据按制品、驱动、版本、拓扑、方向和路径绑定，兼容模拟单列。优先使用本机隔离环境，不在运行任务上制造断档。

## 6　复核入口

- [复制路径声明](../../../runtime/src/main/resources/replication-routes.json)、[复制档案接口](../../../connector-api/src/main/java/io/github/rivomesh/api/ReplicationProfile.java)、[历史报告索引](../../../runtime/src/main/resources/replication-evidence.json)
- [行类型](../../../connector-api/src/main/java/io/github/rivomesh/cdc/TableSchema.java)、[JDBC 配对](../../../connector-api/src/main/java/io/github/rivomesh/api/JdbcTargetPairing.java)、[通用目标转换](../../../runtime/src/main/java/io/github/rivomesh/cdc/TargetConversion.java)、[Db2 实测](review-cf4cb0ec/README.md)
- [Kafka 原始投递](../../../connectors/products/messaging/kafka/protocol/src/main/java/io/github/rivomesh/cdc/KafkaRawSink.java)、[工作区能力](../../../runtime/src/main/java/io/github/rivomesh/platform/WorkspaceReadAccess.java)、[Pulsar 目录和指标](../../../connectors/products/messaging/pulsar/src/main/java/io/github/rivomesh/transport/pulsar/PulsarWorkspaceDirectory.java)
