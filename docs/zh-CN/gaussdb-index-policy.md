# Gauss 目标的索引转换、正确性与业务接管

更新日期：2026-11-14。English: [Gauss index policy](../en/gaussdb-index-policy.md)。范围及待确认事项见[需求与决策](requirements-and-decisions.md)。

Rivomesh 支持创建普通次级索引，并可把业务 UNIQUE 转为普通索引。 `IndexPolicy` 生成明确转换动作，`JdbcSink` 在新建表时执行支持的普通索引；表达式/前缀/倒序/特殊方法及既有 UNIQUE/GSI 要求单独计划，不自动 DROP。业务 GSI 模型可转普通索引，身份 GSI 不降级；商业分布式 GaussDB 仍待实机验收。操作与边界见 [手册](pipeline.md)。

## 已确认的同步策略

MySQL 是数据权威源。同步期间目标仅由同步服务写入，业务应用可以只读；应用接管写入前必须完成数据校验并恢复必要约束。对 Gauss 的新建业务表：

| 源对象 / 目标需求 | 同步阶段策略 |
|---|---|
| MySQL PRIMARY KEY | 保留稳定行身份及唯一性，不降级为普通索引 |
| 业务次级 UNIQUE(email) 或联合 UNIQUE | 转成对应列及顺序的非唯一普通索引；保留可兼容的列定义及 NOT NULL |
| 普通二级索引 | 按目标能力创建普通索引 |
| 为次级 UNIQUE 或查询加速而计划引入的 GSI | 改用普通二级索引，不保留全局路由/唯一约束能力 |
| 为主键、行身份或内部正确性必需的唯一结构 | 不适用降级规则；选择兼容的分布/约束方案，否则预检查失败 |
| 同步管理表的事务去重、owner/租约、断点唯一约束 | 必须保留，不能按业务索引规则弱化 |
| 已有目标 UNIQUE、GSI、外键依赖等 | 检查依赖并生成差异/迁移计划；不自动 DROP 或原地弱化 |

普通索引不能代替主键。不能把原来的全局 UNIQUE 擅自改成 `UNIQUE(email, distribution_key)` 并宣称等价：这允许不同分布键下重复 email，且仍然保留同步过程中可能不需要的约束。

本专题适用于 openGauss/分布式 GaussDB。其他目标在约束不兼容时也已允许降级业务次级 UNIQUE，具体方式由各适配器声明；主键/候选定位键和内部正确性约束不能降级。分析引擎的 Unique Key/物化键也不属于可任意降级的次级约束，详见[平台设计](platform-design.md)。

## 启动前审阅索引计划

新建 openGauss 目标使用 `product: OPENGAUSS`。华为 GaussDB 统一使用 `product: GAUSSDB`。JDBC 核对实际拓扑，验证过的 507.0.T1 构建 abb74b87 B 兼容单机可写，商用分布式协调节点提供目录检查。旧 `GAUSS` 配置先核对实际引擎及原任务回执，再沿原位点恢复。在已验收的单机兼容档案中，新任务使用 `rm_sink_job`、`rm_sink_table` 和 `_rivomesh_owner`。使用旧回执的任务须保留原业务 Schema、管理 Schema 和日志。计划重建时，给新任务分配独立命名空间并校验原切点。商用分布式 GaussDB 的目标写入与日志迁移需实际拓扑验收。

在控制台执行**检查连接与对象**，然后展开该次操作的**检查结果与操作详情**。CLI 的 `check` 命令返回同一份 `gaussIndexReview`。预检读取映射到 Gauss 目标的 MySQL 和 PostgreSQL 源索引元数据。Oracle 源的次级索引检查返回 `SOURCE_INDEX_METADATA_UNAVAILABLE`。

| 动作 | 预期结果 |
|---|---|
| `CREATE` | 写入端计划按列序及唯一性属性创建普通索引。 |
| `DOWNGRADE_UNIQUE` | 写入端计划将业务 UNIQUE 转为非唯一普通索引。业务应用接管写入前需恢复必要约束。 |
| `REPLACE_GSI` | 写入端计划将已建模的业务 GSI 转为非唯一普通索引，失去全局路由及唯一性。MySQL 源端发现不会返回 Gauss 原生 GSI 定义。 |
| `REQUIRES_PLAN` | 启动前须处理对应索引。原因 `GLOBAL_IDENTITY_REQUIRES_DISTRIBUTION_PLAN` 表示分布方案须保留行身份。表达式、前缀、倒序列和其他不支持的定义另有原因。 |

计数覆盖全部 Gauss 映射中的索引决策，同一源对象可按不同目标分别计数。分布计划项 `distributionPlanRequired` 包含在 `requiresPlan` 内。普通主键独立建表，不计入此次审阅。详情优先展示阻断项，阻断与可执行计划两组各最多 24 条且紧凑 UTF-8 JSON 各不超过 8 KiB。`omittedEntries` 表示未展示的详情条数。详情仅包含标识符、动作、原因与计划索引属性，排除源表达式、SQL 和连接凭据。

连接检查成功时仍可能返回 `REQUIRES_PLAN`。实际写入端启动时按同一策略重新判断，遇到阻断索引会在业务 DDL 前停止。预检不执行 DDL、不读取既有目标索引，也不验证分布能力。请单独验收 openGauss 的目录与写入行为。商业分布式 GaussDB 需用准备部署的确切版本、兼容模式、GTM 模式及 JDBC 驱动完成下文的多 CN/DN 实机验收。

### 复现 openGauss 目录检查

临时实库夹具比对 `check` 的索引方案和 openGauss 系统目录，覆盖名称、列顺序和唯一性。夹具验证 `UNIQUE(email)` 在目标成为普通索引并在 MySQL 保持原约束，也检查复合业务主键、原生收据主键，以及基于原目标数据和日志续传。恢复必要约束之前，所选目标表仅由同步 Worker 写入。[openGauss PG_INDEX](https://docs.opengauss.org/en/docs/latest/database_reference/pg_index.html)

原生验收使用 MySQL 8.4.13、ARM64 openGauss 7.0.0-RC3 构建 `f08516a2` 的 A 兼容模式，以及 Temurin 21 和内置 Gauss JDBC。目标和 Worker 重启后保留原快照、原收据和五个索引 OID，下一源事务使原生断点推进一次。独立的前缀索引场景返回 `REQUIRES_PLAN`，写入端在创建业务映射 schema 前停止。

```bash
python3 tests/opengauss-index-native.py --artifact /path/to/rivomesh.jar \
  --gauss-image opengauss/opengauss-server:latest --gauss-version 7.0.0-RC3 \
  --output target/opengauss-index-native
```

夹具使用本地 Docker 镜像，记录镜像 ID、数据库版本和制品内 JDBC 驱动。商业分布式 GaussDB 和真实 GSI 另行验收。

另有 PostgreSQL 17.12 到 openGauss 7.0.0-RC3 `DBCOMPATIBILITY 'PG'` 实库档案。核对普通二级索引、业务 UNIQUE 降级及主键保留。Worker 强杀后沿用原逻辑槽和快照，离线更新中的空字符串仍为非 NULL。[实库验收](../verification/README.md#postgresql-to-opengauss-pg-compatibility-mode)

openGauss 7.0.0-RC3 的 PG 和 A 模式已实测按同步列及管理表核对权限。结果区分常规写入、快照和回执行锁的权限，行级安全与其他兼容模式仍需按对应档案核对。 [实库夹具](../../tests/gauss/permission-review-native.py)

同一夹具也通过了 C 模式的非空值、双 schema、普通索引和原逻辑槽重启验证。[实库验收](../verification/README.md#postgresql-to-opengauss-c-compatibility-mode)

PostgreSQL 17.12 到 openGauss 7.0.0-RC3 B 模式已通过 UTF-8 实库验收，覆盖 JSONB 大整数、精确二进制和小数、原生索引列顺序、主键及原逻辑槽续传。目标端新增未经审阅的 UNIQUE 时，B 模式订阅会暂停并保留原回执，同任务中的 PostgreSQL 订阅继续投递。[实库验收](../verification/README.md#postgresql-to-opengauss-b-compatibility-mode)

B 模式请使用专用写入角色。读取该角色实际生效的 `dolphin.sql_mode`，保留原值并追加 `ansi_quotes,pipes_as_concat`，将该角色的 `dolphin.b_compatibility_mode` 设为 `off`，随后重连。夹具使用此组合校验双引号标识符和表达式语义。请只调整专用角色。[Dolphin 会话设置](https://docs.opengauss.org/en/docs/latest/extension_reference/dolphin_guc_parameters.html)

## UNIQUE(email) 的含义

源表示意：

```sql
-- MySQL
CREATE TABLE customer (
    id BIGINT NOT NULL,
    email VARCHAR(64),
    PRIMARY KEY (id),
    UNIQUE KEY uk_customer_email (email)
);
```

目标逻辑示意，非当前程序自动产物，也不是所有版本通用脚本：

```sql
-- 按目标能力选择具体类型/长度、分布及索引方法
CREATE TABLE app.customer (
    id BIGINT NOT NULL,
    email VARCHAR(256),
    PRIMARY KEY (id)
);
CREATE INDEX ix_customer_email ON app.customer (email);
-- 分布式 GaussDB 还需按能力规划表分布，例如 HASH(id)。
-- 上述长度遵循当前项目 UTF-8 字节扩容策略，不能替代实际版本检查。
```

不创建目标 UNIQUE 不会主动制造重复；数据最终是否正确，依赖源到目标的完整复制。对于已追平的同一个源事务边界，只要满足以下条件，目标应保留源中每个主键对应的同一行：

1. 源事务全部有 binlog，采集完整，FULL 行镜像、事务顺序和映射均正确。
2. 主键映射保持一一对应，目标主键比较语义不合并不同源键。
3. 全量与增量衔接无遗漏，重复投递被持久化 GTID/断点和幂等应用处理。
4. 业务修改与应用断点原子提交，重试不跳过失败事务，旧 owner 被隔离。
5. 没有额外写入、触发器副作用、丢失精度的转换或两个源表合并写入。

满足这些条件时，源端负责约束 email，目标负责复制结果。**目标普通索引本身不再检查 email 唯一性。** 重试幂等依靠主键和事务断点，不能依靠 email 索引，也不能把“无目标 UNIQUE”当成故障恢复方案。

源允许的多个 NULL 需要如实复制；对 NULL 的约束语义不能简单套用 `GROUP BY email HAVING COUNT(*) > 1`。大小写、排序规则、尾随空格、空字符串/NULL 及类型转换可能使目标的相等判断不同于 MySQL。因此“源端唯一”不等于“目标未来建立同名 UNIQUE 必定成功”。

## 全量阶段可能出现临时重复值

现有全量是在线分块扫描加日志回放，并非全库同一时间点快照。例如：扫描到 `id=1,email=a` 后，源事务把该行改为 b 并插入 `id=2,email=a`；随后扫描到 id=2。追平之前，目标可能暂时有两个不同主键都为 email=a；源在每个已提交状态都合法。

这类临时次级键重复不等于主键行重复，不能据此丢弃数据。完整有序回放后应恢复到源边界的正确结果。全量/早期追平结果不得作为一致性数据对外承诺；需要一致读取的消费者等待指定屏障并按约定读取。

普通次级索引允许这种过程状态，也是本策略适合当前在线扫描方式的原因之一。即使以后选择保留某些目标 UNIQUE，也必须重新设计快照/回放与约束建立时机，不能只在建表 SQL 中加入 UNIQUE。

## GSI 是否能改普通索引

可以在**新建表的索引规划**中选择普通索引，以保留对应列的基本访问路径；这属于有明确能力变化的替代，不是数据库原生无损“转换”。MySQL 源没有 Gauss GSI，不能通过替换 MySQL DDL 中的关键字来实现。

华为的分布式 GaussDB 文档说明 GSI 可以拥有与基表不同的分布；其调优示例展示，同一非分布列条件使用普通索引时访问所有 DN，使用 GSI 时可以定位单个 DN。因此本方案接受可能增加跨节点查询开销，不承诺相同性能。具体限制必须以实际版本为准。[CREATE GLOBAL INDEX](https://support.huaweicloud.com/intl/zh-cn/distributed-devg-v8-gaussdb/gaussdb-12-0546.html)、[官方查询计划示例](https://support.huaweicloud.com/intl/zh-cn/distributed-devg-v8-gaussdb/gaussdb-12-1729.html)。

对项目的设计影响：

- 普通索引不提供跨 DN 的全局唯一性，也不保留 GSI 独立分布/覆盖列设计；替换索引不会改变基表分布。
- 保留索引列不表示查询计划、覆盖查询或 JOIN 性能等价，需要真实查询与 `EXPLAIN` 验证。
- 主键若只能依赖某种全局唯一结构才能正确成立，不能把它降级。优先规划与主键相容的分布键；无法满足则拒绝建表并报告原因。
- 显式声明的全局主键，或列集合与主键或候选定位键完全相同的 GSI，需要分布方案，列顺序不同也一样。包含额外列的业务 GSI 仍可转为普通索引。普通 UNIQUE 的列集合与声明的定位键完全相同时保留唯一性。
- 现存 GSI 可能承载约束或其他依赖，迁移要识别索引所有权、依赖、有效状态和回滚路径，不能盲目 DROP。

注意：分区表的 GLOBAL/LOCAL 索引表示索引覆盖分区的范围，不能与分布式 GSI 混为一谈。openGauss 的分区索引语法也不能直接当成 GaussDB GSI 能力证明。[openGauss 索引文档](https://docs.opengauss.org/zh/docs/latest/database_administration_guide/creating_and_managing_indexes.html)。

各版本和兼容模式分别限制 GSI。华为分布式 8.x SQL 参考要求 GTM-lite，并限制修改 GSI 分布键。分布式 10.x M 兼容模式也有专门的 UPDATE 和 MERGE 限制。确认实际版本、兼容模式和 GTM 模式后再选择索引方案。 [分布式 8.x CREATE GLOBAL INDEX](https://support.huaweicloud.com/intl/zh-cn/distributed-devg-v8-gaussdb/gaussdb-12-0546.html) · [分布式 10.x M 模式 CREATE GLOBAL INDEX](https://support.huaweicloud.com/intl/en-us/distributed-m-comp-devg-v10-gaussdb/gaussdb-21-0062.html)

## 分布式表和管理表

普通索引策略只放宽业务次级约束，不消除分布式表对主键、分布列、分区列或数据类型的要求。分布方案要确定性、可诊断、可覆盖配置，并检查主键更新或分布键更新时的写入策略。

管理表单独设计：去重键、任务标识、流序号和租约操作必须满足分布式约束，数据与本目标断点仍须原子提交。不能为了避免 GSI，把管理表的 `UNIQUE(job_id, transaction_key)` 删除，或仅凭各 CN 的自增 ID 推断源顺序。现有管理表布局未经商业分布式 GaussDB 实测，不作为直接部署模板。

## 索引规划与可恢复执行

后续实现应包含以下过程，不能把任务简化成“去掉 UNIQUE 关键字”：

1. 发现源表及索引元数据：主键/次级、列顺序、前缀长度、表达式、排序、可见性和索引类型，生成固定版本的转换清单。
2. 根据目标产品、版本、模式、分布/分区和列类型，生成可执行 DDL 及能力差异报告。等价目标索引可去重，名称截断需带稳定摘要避免冲突。
3. 全量前创建字段和主键，保存表定义、转换策略及指纹；首先保证正确行定位。
4. 建议在首次追平后创建普通业务次级索引，限制建索引并发；已进入增量不代表索引全部 READY。数据进度和索引就绪状态分别展示。
5. 对每个目标/表/索引记录计划、开始、成功、失败和定义摘要；重启先查目录，核对定义及有效性，再继续。DDL 非事务性或在线建索引留下无效对象时，按适配器提供的恢复步骤处理。
6. 相同名字但定义不符不能当作成功；失败保留诊断并重试该对象，不回退全量游标，也不跳过业务事务。若 DDL 故障影响安全写入，暂停该目标；若仅缺查询加速索引，可让该目标继续增量但标记索引阶段失败。

前缀、表达式、FULLTEXT、SPATIAL、不可见索引、超长键及不支持的排序规则都要逐对象报告。初版建议仅自动转换普通列 B-tree 类索引；其他对象生成明确的未支持/需手工处理报告，不能静默当成“全部索引同步成功”。不自动把前缀索引扩大成整列索引，以免超长或改变计划。

## 业务接管流程

以下是计划中的操作规程，不是当前已提供的自动化命令。每个准备接管的目标独立验收，不要求全部目标同时切换：

1. 冻结源的相关业务写入及 DDL，记录最终源 GTID 屏障；确认没有双写入口。
2. 等该目标完整应用到屏障，且无失败事务、缺失日志或未完成全量；使用可证明的目标应用位置，不能只看公共采集 GTID。
3. 对同一静止边界核对行数、主键集合、分块摘要/必要逐行值，以及准备恢复约束的比较语义。索引转换清单保存原 UNIQUE 定义，作为恢复依据。
4. 按目标实际比较规则校验重复、NULL、长度及约束依赖，创建所需 UNIQUE/外键等约束。分布式版本若必须使用 GSI 或调整表分布，在本阶段单独规划并验收；同步阶段使用普通索引不代表接管阶段可以永久省略约束。
5. 必要约束全部有效、数据检查成功后，停止或隔离该目标同步写入，再允许应用写目标。检查失败则不开放写入，修复后重试；不得删掉冲突行以强行通过。

目标开始写业务数据后，不能再让原单向同步服务无协调地覆盖它。回切或双向同步属于另一套方案，不因保留了 GTID 就自动获得支持。其他仍做镜像的目标可继续保持自己的同步关系，但源业务改到新库之后，原 MySQL 源不会自动包含新业务写入。

## FAQ

**业务 UNIQUE 降级后，重试会多插入一行吗？** 有键表通过主键和事务断点重放。无主键表按相同行的重数处理，每个出现次数都有独立的同步行身份。openGauss 7.0.0-RC3 实库保留了两条相同 JSON 行，更新其中一条，并在 Worker 强杀后重放剩余行的删除。

**多个源行 email 相同是否永远是错误？** 不是。NULL、源/目标比较语义差异以及追平前的混合扫描状态都要区分。用源定义及约定边界判断，不自动删除“重复”行。

**普通索引一定比 GSI 快吗？** 不能保证。可能减少写入维护成本，也可能增加查询访问的 DN 数；以实际工作负载验证。

**已有目标 UNIQUE 会自动变普通索引吗？** 当前不会；后续也默认先生成对象差异和依赖计划。约束拥有的索引不能直接当作独立索引删除。

**建索引中断是否重做全量？** 设计要求保留数据断点、检查索引目录后恢复索引阶段。此能力尚待实现和故障验证。

**同步阶段不保留 UNIQUE，接管能保证建成功吗？** 不能提前保证。接管必须执行实际语义校验与建约束；不支持的分布/约束或不一致的数据都应阻止接管。

## 按华为文档做本地模拟

使用隔离的华为 GaussDB 开发版验证实际 SQL 和 Rivomesh 使用的 JDBC 驱动。开发版是单机。两个本地 TCP 转发入口指向同一个后端，用来模拟配置两个 CN 地址后遇到入口断开。该测试使用现有驱动的有序地址列表。商业环境仍需按部署版本和驱动重新验证 CN 发现及 `autoBalance` 参数。[华为 GaussDB 开发版](https://www.huaweicloud.com/intl/zh-cn/product/gaussdb/download.html) · [华为分布式 JDBC 连接参数](https://support.huaweicloud.com/distributed-devg-v10-gaussdb/gaussdb-12-0086.html)

原生夹具使用本地已有的开发版镜像，独立创建临时库。入口脚本从 `/run/secrets/db-password` 读取临时口令，数据写入 `/data`，容器内提供本地 `omm` 账号和 `/opt/gauss/bin/gsql`。夹具创建专用写入账号和 B 模式数据库，仅发布回环端口，结束时清理自己的数据卷。开发版二进制需按华为条款自行取得。 [华为 GaussDB 开发版服务声明](https://www.huaweicloud.com/intl/zh-cn/declaration/gaussdb-developer.html)

```sh
python3 tests/opengauss-index-native.py --artifact ./rivomesh.jar \
  --gauss-image "$GAUSS_DEVELOPER_IMAGE" --huawei-developer \
  --output target/gauss-simulation/native
```

华为 GaussDB 开发版 507.0.T1 B 模式通过 12 项原生检查。自动建 schema 后识别本地 UB-tree，目标重启和双 TCP 入口断开均沿原断点续传。建模业务 GSI 实际创建普通索引，两类身份 GSI 在业务 DDL 前被拒绝。 [验证记录](../verification/README.md#huawei-developer-edition-native-recovery-and-modeled-gsi)

开发版随后通过 13 项原生复验，新增证据表明业务行和回执在两个 JDBC 连接下保持提交、回滚与重开读回一致。分布模型也核对了邮箱变更提交、回滚与原复合键。直接写入目标的邮箱重复值可被普通索引接受，夹具已回滚该写入。 [新增验证记录](../verification/README.md#gaussdb-native-receipt-atomicity-and-distribution-model-updates)

使用临时 PostgreSQL 容器模拟按租户分布的基表、基表上的普通邮箱索引，以及按邮箱独立分布的查询路径。独立查找表仅存在于夹具，服务部署时不会创建这张表。

```sh
python3 tests/gauss-distribution-model.py --output target/gauss-simulation/distribution.json
```

PostgreSQL 17.12 本地实测在两个哈希分区写入 34 行，保留复合主键。不含分布键的邮箱唯一索引返回 `0A000`。普通邮箱索引有效且为非唯一，按邮箱查询访问两个分区，按租户查询和按独立分布的邮箱查询各访问一个分区。JSON 报告记录原生查询计划与所返回的行。真实 DN 路由、全局索引维护、CN 目录发现、GTM 及集群存储恢复需要分布式实例验证。 [华为分布式表设计](https://support.huaweicloud.com/bestpractice-gaussdb/gaussdb-22-0158.html) · [华为 GSI 执行计划](https://support.huaweicloud.com/intl/zh-cn/distributed-tngg-v10-gaussdb/gaussdb-24-0125.html)


### 核对已安装的分布式目标

准备华为 JDBC 驱动后，针对 MySQL 或 PostgreSQL 任务中显式配置为 `GAUSSDB` 的目标执行只读检查。

```sh
java -cp "$app" io.github.rivomesh.GaussDistributionReview task.yml gaussdb
```

工具先识别华为协调节点，再按任务路由检查已安装的表。输出 HASH 分布列、源行身份是否覆盖分布键、计划降级的索引、当前普通索引和 GSI、索引有效性，以及会修改分布列的更新。PostgreSQL 17.12 模型复刻了华为目录字段，并通过原生分区计划核对邮箱查询访问两个分区、租户查询访问一个。真实 openGauss 测试在连接源库前拒绝了分布式档案。写入门禁保留 `GAUSSDB_TARGET_WRITE_UNQUALIFIED`。真实 GSI 维护和恢复需要商用 CN/DN 拓扑。 [复现夹具](../../tests/gauss/distributed-catalog-model.py) · [华为分布目录](https://support.huaweicloud.com/eu/distributed-devg-v3-gaussdb/gaussdb-12-0886.html) · [华为索引目录](https://support.huaweicloud.com/eu/distributed-devg-v8-gaussdb/gaussdb-12-0944.html)

在任务的**映射预览**或 **检查** 中打开 **分布式 GaussDB 目标目录**。报告区分连接协调节点失败、引擎不匹配和目录不可见。可见表会显示实际分布列、索引类型及状态、业务 Schema 的建表权限和所选列的写入授权。管理 Schema 有单独的授权结果，分布式回执显示待验收。CLI 的 `check` 输出同一报告，遇到该写入门禁时退出非零。检查不会创建对象或消费源日志。

本地模型用 PostgreSQL 17.12 执行权限查询和分区计划，验证了列级授权撤销、行级策略和目录访问拒绝。模型进程异常重启后，未提交的业务行和回执同时回滚，重试后一起提交。openGauss 单独按实库验收。分布式 GaussDB 的生产写入需在实际 CN/DN 拓扑上验证事务、全局索引和恢复。 [华为权限查询函数](https://support.huaweicloud.com/intl/en-us/distributed-devg-v8-gaussdb/gaussdb-12-2653.html)

### 既有业务表的接管与断点恢复演练

使用 PostgreSQL 17.12 和 JDK 21 运行以下夹具。`pg_bin` 指向含 `postgres`、`initdb` 和 `pg_ctl` 的目录。夹具使用两个回环入口、一个 PostgreSQL 实例和同一 WAL 内的两个真实哈希分区，分别模拟协调节点入口和业务行放置位置。临时实例和凭据在结束后清理。JSON 报告记录制品哈希、两次实际断连的位置、原快照标识和重启后的确认位点。 [复现夹具](../../tests/gauss/distributed-baseline-model.py)

```sh
python3 tests/gauss/distributed-baseline-model.py \
  --artifact "$app" --pg-bin "$pg_bin" --psql "$psql" --java "$JAVA_HOME/bin/java" \
  --output target/gauss-simulation/existing-baseline.json
```

业务表使用 `PRIMARY KEY (tenant_id, order_id) DISTRIBUTE BY HASH (tenant_id)` 对应的模型布局。任务和快照回执按 `pipeline_id` 分布，归属表按 `table_name` 分布，分布键均包含在各自主键内。采用 `READ COMMITTED`，在同一事务中按固定顺序锁定管理表和所有选定的业务表，然后比较原快照。`LOCK TABLE ... IN SHARE ROW EXCLUSIVE MODE NOWAIT` 遇到竞争写入立即返回冲突，并要求目标表级 `UPDATE` 和/或 `DELETE` 权限。当前分布式文档规定 `SERIALIZABLE` 的实际效果等同于 `REPEATABLE READ`。 [建表语法](https://support.huaweicloud.com/eu/distributed-devg-v8-gaussdb/gaussdb-12-0567.html) · [锁语法与权限](https://support.huaweicloud.com/intl/en-us/distributed-ref-v10-gaussdb/gaussdb-08-0353.html) · [事务隔离](https://support.huaweicloud.com/distributed-ref-v10-gaussdb/gaussdb-08-0806.html)

演练覆盖空表并发插入、子分区直接写入、任一表同行数但内容不同时回滚全部归属和快照回执，以及只读入口拒绝恢复。TCP 代理分别丢弃 `COMMIT` 请求和数据库已提交后的响应。换入口后，重新取得锁并核对原分区布局，完整的原回执允许重试，精确的新回执允许确认。分区、回执行或回执表丢失、其他任务占用归属、事务摘要变化均待人工核查。进程异常重启后，原快照、分区布局和回执摘要保持，确认位点仍为 2。

商用验收应在两个实际 CN、至少两个实际 DN 和计划上线的驱动上重复上述情形。记录相同会话锁的跨 CN 可见性，DN 主备切换期间跨分片业务写入和管理回执的原子性，以及故障节点恢复后切点是否一致。记录版本、兼容模式、GTM 模式和相关参数。在 GTM-Free 档案核对 `enable_twophase_commit`，并按部署版本确认残留事务清理与等待超时。应用通过正常事务提交和精确回执判定结果。分布式版限制客户使用 `PREPARE TRANSACTION`，该语法不提供应用全局事务能力。开发者版许可仅提供单机服务。生产写入仍受 `GAUSSDB_TARGET_WRITE_UNQUALIFIED` 阻断。 [集群事务参数](https://support.huaweicloud.com/distributed-ref-v10-gaussdb/gaussdb-08-0806.html) · [事务监控](https://support.huaweicloud.com/distributed-ref-v10-gaussdb/gaussdb-08-0813.html) · [PREPARE TRANSACTION 限制](https://support.huaweicloud.com/distributed-ref-v10-gaussdb/gaussdb-08-0362.html) · [华为开发者版声明](https://www.huaweicloud.com/declaration/gaussdb-developer.html)

## 验收清单

- 单列及联合 UNIQUE 转非唯一索引，列顺序、NULL/NOT NULL、索引清单可追踪；PK 和内部唯一约束未被弱化。
- 在线扫描中出现临时 email 重复，正常追平后与固定源边界一致；更新、删除、主键修改和事务重放不丢行。
- 多目标进度不同时分别验证结果；一个目标建索引失败不错误修改其他目标状态。
- 索引 DDL 前后杀进程、目标连接丢失、提交响应不确定、同名异定义、无效索引和旧 owner 均正确处理。
- 分布式 GaussDB 在真实多 CN/DN 环境验证分布键兼容、全局行身份、事务顺序和普通索引查询计划；openGauss 单独验证。
- 接管前验证排序规则、空字符串/NULL、目标唯一约束和冻结屏障；故意制造冲突时阻止切换并保留全部数据。

商用验收要记录分布式 GaussDB 的确切版本、兼容模式、GTM 模式、CN/DN 拓扑及 JDBC 驱动。在一次性测试库用实际写入端分别验证普通业务 `UNIQUE(email)`、建模的业务 GSI、键列换序的复合定位 GSI 和显式全局主键。通过 JDBC 目录核对两类业务索引均为非唯一普通索引，名称和列顺序符合计划，并确认两类身份 GSI 均在建表前停止。对声明分布上的代表查询留存 `EXPLAIN`。随后执行断连重放，同时核验真实主键约束与写入断点。[GaussDB CREATE GLOBAL INDEX](https://support.huaweicloud.com/intl/zh-cn/distributed-devg-v8-gaussdb/gaussdb-12-0546.html) · [GaussDB GSI 查询计划](https://support.huaweicloud.com/intl/zh-cn/distributed-devg-v8-gaussdb/gaussdb-12-1729.html)

本地结果已汇总至 [验证记录](../verification/README.md#local-gaussdb-distribution-model)。生产资格按商用检查项核验。


Doris目标的业务UNIQUE/GSI转换为非唯一倒排索引，内部UNIQUE KEY只保护源行身份；不等于GaussDB普通B树，也不保留业务唯一性、排序规则或全局路由。类型、布局和接管限制见[Doris手册](doris.md)。

任务向导的映射预览会显示实际路由后的索引去向。PostgreSQL 源可勾选 **采集 PostgreSQL 二级索引供目标审核**。分布式 GaussDB 仍按源目录给出转换计划，并在目标环境单独核对分布键、全局索引及回执。

## GaussDB 字符类型映射到 PostgreSQL

| GaussDB 声明 | PostgreSQL 声明 | GaussDB 默认长度口径 | PostgreSQL 长度口径 |
|---|---|---|---|
| `VARCHAR(n)` | `VARCHAR(n)` | 字节 | 字符 |
| `VARCHAR2(n)` | `VARCHAR(n)` | 字节，`VARCHAR` 的别名 | 字符 |
| `NVARCHAR2(n)` | `VARCHAR(n)` | 字符 | 字符 |
| `CLOB` | `TEXT` | 大文本 | 无声明长度 |

界面中的 PostgreSQL 格式与全量迁移建表保留声明中的 `n`。对于源端按字节计数的列，界面提示长度语义差异。以 UTF-8 为例，源端 `VARCHAR(8)` 可保存两个三字节汉字，而目标端 `VARCHAR(8)` 可接受八个汉字。GaussDB 在支持的兼容模式下可以显式指定长度单位。产品按目录返回的声明处理。 [华为字符类型](https://support.huaweicloud.com/distributed-ref-v10-gaussdb/gaussdb-08-0008.html) · [华为类型映射](https://support.huaweicloud.com/productdesc-drs/drs_01_0365.html) · [PostgreSQL 字符类型](https://www.postgresql.org/docs/17/datatype-character.html)
