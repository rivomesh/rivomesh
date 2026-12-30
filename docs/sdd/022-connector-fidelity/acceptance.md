# RM-SDD-022 · 冻结验收规则 v0.1

[规格](spec.md) · [任务](tasks.md) · [用例](baseline.json) · [English](acceptance.en.md)

## 固定边界

1. 需求边界由同号 AC、任务的交付与反例、所属 baseline.json 行及下列共用测试构成。背景复核、例子、后续发布的新版本和新产品不追加验收条件。每行只绑定 source、sink 所指的同产品方向及该行的源、目标路径，按原有模式测试，不取全部产品或版本的笛卡尔积。跨产品只增加 FD-06 与 FD-20 明列的方向。
2. 锁定本期已有路径，使用 [版本和拓扑记录](../021-interactive-workspace/review-cf4cb0ec/README.md) 与[逐产品复核](../021-interactive-workspace/fidelity-review-20261229.md)定位环境。每条路径选择一个已有支持版本与拓扑（任务明确分模式的按任务），首测前写入证据清单并锁定。不得通过换版本规避失败。缺实库记 BLOCKED，不临时增加部署任务。
3. samples 为正向类型或语义检查，challenge 为故障或边界检查。合法输入须原生回读，不兼容输入须在写入前拒绝或在运行时安全停住。比如尾零键必须可定位，精度收窄必须拒绝。若特定路径因已有协议限制无法完成正例，测试阻断并记录缺口，该正例仍未通过。不得以拒绝代替正例或擅自要求新引擎。
4. 所有权只表示负责验收的任务。目录快照不证明任意端点可配对。不同路径测试同一组输入时可复用一次测试覆盖多个声明，报告逐条列出。预留领域仅执行 reserved 中每对正反例。FD-01 仅关闭盘点，证据是按制品提取的清单和复核文档。

## 共用测试

|编号|适用范围|固定动作及断言|
|---|---|---|
|C1|支持全量的路径|使用边界值、普通值、允许的空值。关系库分别新建和复用空表，从原生目录比对列及约束，再用独立客户端比对值与身份。文件按完整发布回读。|
|C2|支持增量的路径|按该路径声明依次测试新增、更新、删除，未声明的操作验证拒绝，不补采集引擎。支持事务时加入回滚。校验前后镜像、删除键、顺序及目标结果。组合模式增加一笔衔接边界写入，静默模式验证写入隔离。纯增量不绑定全量。|
|C3|有重启语义的路径|分别在日志持久化后、目标已提交但回执前停止 Worker，使用原日志恢复两次。无漏项，重复量满足声明，核对最终身份、游标、回执、过期与事务。断点失效时拒绝跳过。|
|C4|消息替代 C1/C2|独立生产和消费，比较原始键值、头、时间和本协议样例，按分区或声明顺序核对。验证确认前中断重投，不以平台内部解码结果自证。|
|C5|工作区与控制面|按任务明确的入口验证读、写和拒绝条件。预览不触发写入或确认。浏览器测试留界面断言及服务端结果。|
|C6|通用抽象与发布|只运行任务反例、兼容性及修改域检查。使用测试 Provider 验证扩展无需修改核心。发布核对既有证据，不重复发明检查项。|

## 证据与状态

开发状态 NEW、PARTIAL、DONE 与兼容测试、实库验证、发布状态分开。依赖 DONE 且同号交付、测试与证据齐备才可勾选。可用本地隔离兼容测试关闭已实现的开发项，明确要求真实产品的断言仍须实测。模拟不可把产品升为 VERIFIED。FD-30 仅在冻结发布范围证据完整时完成。缺少实库不阻止独立任务推进。

证据最少记录任务和用例 ID、路径、对象、版本及拓扑、制品与计划摘要、驱动、命令、输入、预期、实际、原生回读与报告路径。用合成数据，不收集凭证或业务明文。逐行记 PASS、FAIL、BLOCKED 或有固定理由的 N/A。缺记录按未通过计算。不得跨制品拼接当前验证。新增缺口单独登记，不修改原断言。

<!-- FD-INDEX -->
|ID|固定验收条件|状态|证据|
|---|---|---|---|
| AC-FD-01 | 按制品摘要冻结 47 组角色、105 条路径、工作区声明、别名和五类预留领域，逐组关联差距及负责的任务。 | DONE | [baseline.json](baseline.json) |
| AC-FD-02 | 注册方可扩展对象形态和原生参数。往返保留嵌套、精度、编码、稳定身份及未知参数，旧插件缺省为未知。 | DONE | [C6](contract-tests.md) |
| AC-FD-03 | 按字段、阶段和维度输出等级与原因。样例覆盖值相同但类型不同、无适用阶段、能力未知及有损但测试通过。 | DONE | [C6](contract-tests.md) |
| AC-FD-04 | 同产品默认严格，逐目标求交。拒绝仅快照可读、目标不支持删除或 TRUNCATE、排序冲突和未知类型。预检零写入，运行时漂移不越过失败边界。 | DONE | [C3/C5/C6](implementation-tests.md) |
| AC-FD-05 | 验证旧配置、旧日志和旧回执原位续传。新计划固定版本，故障重放保留原始字节、空值和事务，拒绝不兼容的计划或位点。 | DONE | [C3/C5/C6](implementation-tests.md) |
| AC-FD-06 | 分集中式、CN、DN 核对 NUMERIC、NVARCHAR2、CLOB、BYTEA、JSONB、数组和时区。验证同构严格及跨库无损条件，覆盖更新前镜像和删除键。 | DONE | [C1–C3](sql-tests.md) |
| AC-FD-07 | 回归旧整数及 scalar-v2 档案，验证 UUID、域、枚举、数组下界、非标准标度、JSON 与 JSONB、时间和生成列，未知扩展阻断。 | DONE | [C1–C3](sql-tests.md) |
| AC-FD-08 | 回归 scalar-v1，验证无符号上界、定长二进制尾零键、BIT、ENUM、SET、字符集、排序、时间精度及无主键重放边界。 | DONE | [C1–C3](route-tests.md) |
| AC-FD-09 | 分别核对 MariaDB、Percona、PolarDB、OceanBase、TiDB 的全量、各日志或变更表路径与同构目标，验证二次编码及版本差异。普通 MySQL 不替代 PolarDB。 | DONE | [C1–C3](mysql-variant-tests.md) |
| AC-FD-10 | 分别验证 openGauss、KingbaseES、GBase 8c 的兼容模式、空串、复制槽、解码插件类型集和同构回读。 | DONE | [C1–C3](sql-tests.md) |
| AC-FD-11 | 覆盖 Oracle NUMBER、DATE、LOB，SQL Server 时间第七位及 GUID，Db2 可空变长、DECFLOAT、回滚。禁止将纯增量冒充全量衔接。 | DONE | [C1–C3](sql-tests.md) |
| AC-FD-12 | 分别核对 DM、GBase 8s、Oscar、HANA、H2 的数值、字符、时间、LOB 及厂商专有类型，分开记录业务表和日志角色。 | DONE | [C1–C3](sql-tests.md) |
| AC-FD-13 | 七种产品逐一核对复杂列、空值、分区、分布、聚合及去重模型。以合并后业务查询验证，严格拒绝行丢失和静默聚合。 | DONE | [C1–C3](analytics-tests.md) |
| AC-FD-14 | 以 BSON 回读验证 ID、数字宽度、Decimal128、Binary 子类型、缺失和 null、字段顺序、嵌套、索引、事务及令牌恢复。 | DONE | [C1–C3](native-pair-tests.md) |
| AC-FD-15 | 逐类型覆盖原始键值、混合类型、多逻辑库、过期、改名、Hash、List、Set、ZSet、Stream 和模块限制。核对重启不延长 TTL、不复活旧键。 | DONE | [C1–C3](native-pair-tests.md) |
| AC-FD-16 | 逐版本实测二进制行键、列族、限定符、时间戳、多版本、删除范围和 Region 变化。专用投影表不能当原表验收。 | DONE | [C1–C3](route-tests.md) |
| AC-FD-17 | 保留有序可重复的类型化头、字节键值、空消息与墓碑差异、Schema、时间和顺序范围。区分源身份、游标、目标身份和回执。 | DONE | [C6](contract-tests.md) |
| AC-FD-18 | 独立消费者验证原始字节、分区、重复头、Schema、时间、批次和断点重投。分区不匹配或不能还原属性时严格阻断。 | DONE | [C4](route-tests.md) |
| AC-FD-19 | 逐协议验证原始载荷、属性、路由、过期、确认及重投，普通客户端无需平台 SDK，保留各产品支持的分组或广播方式。 | DONE | [C4](broker-tests.md) |
| AC-FD-20 | 验证 Kafka 与 Pulsar 双向、数据库到消息及消息落库。Schema ID 重新绑定，无法表达的头、顺序或时间在投递前给出差异。 | DONE | [C4](route-tests.md) |
| AC-FD-21 | AGE 与 NebulaGraph 原生回读顶点、标签、边方向、Rank、重边、自环及依赖删除。只有点投影不得通过。 | DONE | [C1–C3](route-tests.md) |
| AC-FD-22 | 分别回读 Elasticsearch 与 OpenSearch 的文档、ID、路由、Mapping、分析器、别名和查询行为，阻止 keyword 静默变 text。 | DONE | [C1–C3](native-pair-tests.md) |
| AC-FD-23 | Qdrant 核对 ID、向量名称、稠密与稀疏表示、精度、维度、距离和载荷。近邻容差与原值精确比较分别报告。 | DONE | [C1–C3](native-pair-tests.md) |
| AC-FD-24 | CSV 验证 BOM、引号、换行、前导零及空值，Parquet 验证物理与逻辑类型、嵌套、时间单位和原子发布。区分字节与记录契约。 | DONE | [C1–C3](native-pair-tests.md) |
| AC-FD-25 | 以纳秒时间冲突、API 重试、SaaS 缺失字段、设备质量码、指标重置五个反例验收扩展接口。无 Provider 不发布产品能力。 | DONE | [C6](contract-tests.md) |
| AC-FD-26 | 类型化预览与条件写入可往返。覆盖大数、原始字节、截断、脱敏、导出和过期审批。撤权后拒绝执行，拒绝预览值覆盖完整值。 | DONE | [C3/C5/C6](implementation-tests.md) |
| AC-FD-27 | 逐协议验证层级、定位、统计单位、无副作用浏览、受控发布和位点操作。区分无权限、不可用和真实零。 | DONE | [C3/C5/C6](implementation-tests.md) |
| AC-FD-28 | 中英文 UI、API、CLI 与 Worker 在每个目标上给出相同计划摘要、列级风险、阻断原因及修复建议，旧任务不被自动改写。 | DONE | [C3/C5/C6](implementation-tests.md) |
| AC-FD-29 | 分列支持、保真、历史证据和当前构建。新增类型不抹去已验证范围，版本或摘要不符的报告不能抬高当前等级。 | DONE | [C5/C6](planning-tests.md) |
| AC-FD-30 | 逐路径生成同一候选制品的正例、负例、恢复、独立回读和升级回退矩阵。漏项、缺实库或错误归档阻止对应范围发布。 | DONE | [C6 · 开发验收及发布缺口](release-tests.md) |
