# WS-76 至 WS-96 · 采集与发布

早期批次仅用本机隔离容器。缺少厂商实例时保持阻塞。实测针对 [565555d2 逐路径矩阵](ws96-565555d2/matrix.json)，不修改已部署服务，不把本次单主测试扩展到其他版本和拓扑。

## WS-76、77

- CapturePolicy 将采集阶段和选择策略分开。正式路径返回 implementationStage 和 selectionPolicy，报告按产品、方向、路径、制品、版本和拓扑区分。测试读取器不在正式可选路径中。RUNTIME_INTEGRATED 表示已有运行路径，不能推断为已验证。
- AdapterCatalog 只在安装了至少两条可选路径且恰好一条满足原生优先条件时返回 preferredCaptureRoute。模拟、实验和未验证路径不自动推荐。新建向导对 MariaDB、TiDB、KingbaseES、GBase 8c、AGE、Redis、HBase 预选并展示条件。纯全量不提交采集路径。手动选择自动或兼容路径后重新渲染时保留选择。
- 原有配置及直接提交且未指定路径的 API 请求保留兼容语义。指定路径无法打开时不切换。创建时预选不证明实例具备复制权限、插件或槽。HBase 仍需 WAL 插件，Redis 仅支持单主 DB 0 字符串。
- Java 21 下执行 build/maven -o -s build/settings.xml -DskipTests package，另跑 node tests/replication-console.cjs。使用应用 JAR 和 deploy/development/drivers/* 编译运行 tests/recovery/CapturePreference.java，验证七个默认选择、倒序和单路径场景。首轮 [API 准入](ws96-565555d2/first.json)覆盖七个双路径产品，含 TiDB、MariaDB 和 HBase 指纹及错误选择检查。

## WS-87、88、94、96

- [逻辑复制报告](ws96-565555d2/slots.json)对 KingbaseES 和 GBase 8c 验证提交、回滚、重放、断点、重启和目标回读。保持字段及完整行标识相同，替换源表后旧位点必须拒绝。 [Redis 和 AGE](ws96-565555d2/nosql.json)验证复制身份、回放、历史缺口与任务恢复。AGE 另检查回滚产生的顶点不可见。
- [外置索引](ws96-565555d2/live/index.json)与最终 JAR 摘要绑定。四个原生单主范围和一个 H2 变更表范围通过本轮检查，未测试 HA。其余路径缺完整报告，不能据此推断功能缺失。索引由受信测试产出，摘要检查用于发现错配，不提供签名认证。该批次仅有内置历史证据。当前构建范围见文末。
- [补充实测](ws96-565555d2/additional.json)保留失败和重试摘要。Elasticsearch 首次创建索引失败。测试改用隔离内存盘后 Elasticsearch、OpenSearch 均通过本地及外部日志回读，属于发布事件增量。HBase WAL、MariaDB Binlog 等单项通过不等于整条任务通过。
- GBase 8s、DM 仅完成限定日志验证，Oscar 仅验证目录。OceanBase、Db2、HANA、Greenplum、Cloudberry 等仍需正式接入或确认厂商限制。不得把日志读取、发布事件和正式原生任务混算。
- 迁移审计只接收脱敏的任务数组，字段 task、product、activeRoute、captureRouteId、snapshotOnly。缺运行路径或发生漂移时必须核验断点。REBASE_REQUIRED 仅为候选，须验证新快照边界、追平及回读后再切换。旧位点不可复用，本轮未删表。

从仓库根目录复核。release.py 缺完整实测时返回 1。release_gate.py 同时检查 76 至 95 的完成状态和每条路径声明。不得把失败退出解释为发布成功。

```sh
D=docs/sdd/021-interactive-workspace/ws96-565555d2
python3 -m unittest discover -s tests/recovery
python3 tests/recovery/native_reports.py "$J" "$OUT/live" "$D/slots.json" "$D/nosql.json" "$D/h2.json"
python3 tests/recovery/release.py "$J" "$OUT/matrix.json" --index "$OUT/live/index.json"
python3 tests/recovery/release_gate.py "$J" --index "$OUT/live/index.json"
python3 tests/recovery/capture_audit.py "$J" "$SANITIZED_TASKS"
```

## 原生可行性与迁移

[按产品核对](ws96-565555d2/products.csv)包括 16 个有原生或日志路径的源产品、17 个原生路径待确认的源产品、11 个消息消费产品、2 个快照文件产品和 1 个纯目标产品。NATIVE_UNRESOLVED 不代表厂商无法支持。实现了原生入口也不表示所有版本和拓扑都能迁移。[TiCDC 重试](ws96-565555d2/tidb-retry.json)在同一制品上通过，保留首次握手失败记录。

[模拟迁移清单](ws96-565555d2/migration-simulation.json)按每个协作路径构造一行输入，未读取用户任务。24 个样本中 7 个需重新建立基线，17 个须保留协作方式。未执行源库 DDL、任务切换或位点重写。复核命令为 `python3 tests/recovery/feasibility.py "$J"`。外置索引不会修改已发布 JAR。制品重建后必须重新测试。

### 复现实测

使用预置镜像及 JDK 21，在本机隔离环境执行。OUT 为新目录。保留非零退出结果，不能把探针通过视为发布通过。

```sh
T=tests/fixtures/workspace
python3 "$T/native_qualification.py" "$J" "$OUT/slots.json" --live --scripts vendor_logical.py
python3 "$T/native_qualification.py" "$J" "$OUT/nosql.json" --live --scripts redis_psync_source.py age_logical.py
python3 "$T/native_qualification.py" "$J" "$OUT/tidb.json" --live --scripts ticdc_lab.py
python3 "$T/hbase_wal.py" "$J"
python3 "$T/verify_capture.py" "$J"
python3 tests/recovery/greenplum_log.py
```

## 本地隔离验收边界

- [H2 变更表](ws96-565555d2/h2.json)使用 `python3 tests/recovery/h2_live.py "$J" "$OUT/h2.json"` 复测。中断任务后重启，再读目标表及 PostgreSQL WAL，确认各操作只提交一次。旧代次和缺口必须被拒绝。该路径属于协作式采集。
- [OceanBase SDK](ws96-565555d2/ob.json)验证同一租户的行回放和错误租户拒绝。没有把采样程序注册成长驻任务。
- Greenplum 6.25.3 的 [初始检查](ws96-565555d2/gp2.json)和[启用逻辑日志后的检查](ws96-565555d2/gp3.json)均覆盖两个 Segment 的协调节点事务。初始状态不支持创建逻辑槽。运行 `python3 tests/recovery/greenplum_log.py --logical` 在一次性集群调整参数并重启，确认 wal_level 为 logical，但本机镜像不含 test_decoding。缺插件时不能证明分布式行日志有完整顺序。
- [矩阵](ws96-565555d2/matrix.json)中 5 条范围满足当前单主检查，94 条缺完整证据。整体发布仍被阻止。不能用单主证据认证主备、集群、其他拓扑或版本。

## WS-78 · OceanBase 单表实验路径

[ae90f7d2 产品清单](ws96-ae90f7d2/products.csv)来自本次打包制品。100 条路径覆盖 47 个产品。33 个具有增量复制入口的产品中，17 个注册了原生或日志路径，16 个待确认。该数字包含实验路径，不能作为实库覆盖率。上文 565555d2 的报告只适用于历史制品。

显式指定 OBCDC_V1。旧任务仍保留原路径，切换需要新基线。仅限 MySQL 模式专用租户、单表、首列有符号 INT 主键、第二列非空且不超过 32 字节的 UTF-8 VARCHAR。当前不支持 DDL、空字符串、空值、主备切换或日志轮换。采集期间需冻结结构。首个完整事务后才能以提交 SCN 读取快照，最多一万行。

在受控的独立空目录以 umask 077 运行 libobcdc 配套程序 probe conf 起始微秒 --follow。白名单仅包含该租户、库和表。节点系统属性前缀为 rivomesh.obcdc.<clusterId>.，配置 directory（真实绝对目录）、epoch（唯一采集代次）、serverUuid、tenantId 和 tenant（名称）。仅允许采集进程写 events 文件，主进程只读。禁止将其他来源的文件放入此目录。文件超过 16 MiB、三万帧、超过 90 秒未更新或历史前缀不匹配时停止。保留原文件用于任务恢复。采集端中断后不可自行拼接新文件。

```sh
export OB_CDC_RPM=/path/to/cdc.rpm OB_CDC_SDK=/path/to/sdk
bash tests/fixtures/workspace/build_oceanbase_sdk.sh
OB_FOLLOW=1 OB_TEMP_STORE=1 OB_RUNTIME_CP="$J" python3 tests/fixtures/workspace/oceanbase_cdc.py
```

## WS-89、92、93、96 · 防止误迁移与误发布

迁移候选必须包含原路径全部操作和复制模式。发布检查新增 --scope-manifest 参数。缺清单时阻止发布。清单由受信验收方提供，包含 artifactSha256、scopes、completeTaskInventory 和脱敏的 tasks。每个增量产品至少一个范围。范围按 product、version、topology 唯一标识。UNKNOWN 阻止发布。UNAVAILABLE 和 FEASIBLE 需附本地依据文件 basis 及 sha256。FEASIBLE 还需 routeId、operations、capabilities，同版本同拓扑的完整实库证据及已验证声明。任务按 task 唯一标识，另含范围三字段、activeRoute 及可选 captureRouteId。运行路径漂移、仍依赖可替代协作路径或清单不完整均阻止发布。清单完整性仍需与实际环境逐项核对。

## WS-79、80 · 故障回放

[隔离检查记录](ws96-ae90f7d2/checks.json)区分测试探针与制品内运行路径。GBase 8s 使用实际 Smart Blob 读取器和制品 v66 解码器，在接收更新时主动中断。新会话从已确认事务的开始 LSN 重开，未确认的更新以相同标识及位点重投，回滚删除被排除，随后提交的删除到达。达梦 DM8 使用四个归档文件，插入、更新、删除分布在不同归档中。两次 LogMiner 回读一致，按更新的提交 SCN 恢复仅剩删除。目标回读使用隔离 SQLite。两者仍需正式任务入口及快照衔接。

```sh
GBASE_RUNTIME_CP="$J" python3 tests/fixtures/workspace/gbase8s_cdc.py --records
python3 tests/fixtures/workspace/dm_log_probe.py
```

WS-78 按上述单表范围完成开发验收。真实 SDK 日志经分段追加验证制品内 SourceAdapter 的 SCN 快照、未提交事务隔离、断点重开和前缀改写拒绝。另以 --follow 从首笔事务前一微秒重开，核对三次原提交，再提交更新和删除，两笔均被读取。第一次在重放范围内创建测试账号并授权的运行中，SDK 进程以 139 退出。测试账号预先建好后复测通过，根因未确定。两段测试没有覆盖长时间运行、跨代次续传或完整目标写入，仍为 EXPERIMENTAL。

## WS-79 · GBase 8s 原生任务入口

选择 GBASE8S_CDC_V66 时从 syscdcv1 读取，不检查业务变更表。原有 TRANSACTIONAL_OUTBOX 保留。当前仅支持 GBase 8s 8.8 单主、所有者登录、单表 id INTEGER PRIMARY KEY 和 note VARCHAR(40) 的完整行日志，限定非空 UTF-8 内容，禁止结构变更。需要驱动 Smart Blob 接口、syscdcv1 会话权限及事先启用的全行日志。连接地址采用 jdbc:gbasedbt-sqli://主机:端口/数据库:GBASEDBTSERVER=服务名;DB_LOCALE=zh_CN.utf8;CLIENT_LOCALE=zh_CN.utf8;DELIMIDENT=Y 格式。

首次采集前暂停写入并清空在途事务。节点配置前缀为 rivomesh.gbase8s.<clusterId>.，server 对应服务名，epoch 是本次日志代次，restart 和 commit 必须为最后一笔已提交表事务的起始与提交 LSN（十进制）。保持停写直到快照完成、日志会话确认重叠。程序检查指定事务能否重放，无法证明操作员提供的事务一定是停写前最后一笔。禁止直接复用变更表位点。后续重启使用日志检查点，日志不保留或代次变化时需重新建立基线。此路径保持实验性，未认证高可用切换。

[本机隔离实测](ws96-8045073b/checks.json)及[本次制品清单](ws96-8045073b/products.csv)。WS-79 在上述限定范围完成开发验收。实库测试从空表快照启动，收到在线插入后关闭采集，在离线期间删除该行，再从插入事务的 LSN 重开。首次空闲等待 30 秒未收到删除，追加新提交后收到删除。自动复测在重连后插入另一行并确认首先交付此前删除。空闲尾部延迟尚未确定，不承诺实时性。未完成完整目标写入或高可用验收。WS-80 另测试不加载首个归档时重开 LogMiner，核对持久化提交的 SCN 与操作内容，仅交付后续删除。达梦仍为探针验证。

## c8a150cd · 本机隔离验收

- WS-86 在 Redis 7.4.2 主库连接一台副本时，从 DB 3 的纯 Hash 库同步到 PostgreSQL 17.12。验证快照、更新、离线删除字段、末字段删除、重建、整键删除、接收失败重放、复制身份及历史缺口。另测 DB 0 字符串。详见 [Hash](ws96-c8a150cd/live/REDIS_HASH.json)、[字符串](ws96-c8a150cd/live/REDIS.json)和[配置](native-capture.md)。副本在线不代表支持提升副本或 Cluster。
- WS-87、88 对[101 条路径](ws96-c8a150cd/matrix.json)逐条生成检查条件，5 条源端路径合计 6 个版本与拓扑范围通过。包括 Redis 两种模式、AGE、GBase 8c、KingbaseES、H2 事务变更表。只在 buildScopes 标明该范围 VERIFIED。AGE [首轮](ws96-c8a150cd/first.json)在快照阶段报 AGE_SLOT_PUBLICATION_OR_HISTORY_INVALID，同一制品[复跑](ws96-c8a150cd/nosql.json)通过，原因未确定。保留发布风险。
- WS-91 按当前构建登记[47 个产品](ws96-c8a150cd/products.csv)，33 个增量源共 [45 个版本与拓扑范围](ws96-c8a150cd/decisions.json)。28 个范围有原生路径依据，含实验路径。另 17 个范围当前构建没有相应版本的可用依据，按 UNKNOWN 阻断，不作为厂商不支持的豁免。这里完成的是当前构建的版本适配审查，厂商可行性待确认项继续阻塞 WS-92。未导入用户任务清单。
- WS-95 以 JAR 内中英文渲染函数核对[92 个角色条目](ws96-c8a150cd/console.json)及其路径、操作、条件、声明等级和当前构建证据。检查双语说明非空。未进行浏览器视觉验收。[反例](ws96-c8a150cd/rejected.json)覆盖摘要、制品、缺路径、重复范围、缺检查与声明不符。
- 发布仍[阻塞](ws96-c8a150cd/gate.json)。外部矩阵需来自受信验收流程。启动时同时传入 `-Drivomesh.qualification.matrix=/absolute/path/matrix.json` 和 `-Drivomesh.qualification.sha256=<console.json 中的 matrixSha256>`。未配置时只显示历史与未关联提示。修改矩阵或更换 JAR 后必须重新验收。

复核时使用相同制品，J 指向打包 JAR。前两条实测命令如需重跑，使用新目录存放输出。发布检查预期返回 1。

```sh
D=docs/sdd/021-interactive-workspace/ws96-c8a150cd
T=tests/fixtures/workspace
python3 "$T/native_qualification.py" "$J" "$OUT/nosql.json" --live --scripts redis_psync_source.py age_logical.py redis_hash_psync.py
python3 "$T/native_qualification.py" "$J" "$OUT/slots.json" --live --scripts vendor_logical.py
python3 tests/recovery/h2_live.py "$J" "$OUT/h2.json"
python3 tests/recovery/console_scope.py "$J" "$D/matrix.json" "$D/live/index.json"
python3 tests/recovery/reject_matrix.py "$J" "$D/matrix.json"
python3 tests/recovery/version_scope.py "$J" "$D/live/index.json" "$D"
python3 tests/recovery/release_gate.py "$J" --index "$D/live/index.json" --matrix "$D/matrix.json" --scope-manifest "$D/scope.json"
```

## c47a1d7a · 归档与发布事件恢复

### WS-80 达梦

在本机独立 DM8 rev288894 实例上，以 4 次日志切换产生的归档验证已打包的 DM_LOGMNR_V1。按 ARCH_SEQ 与 NEXT_SEQ 检查连续性，按数据库标识和表结构绑定位置。使用 XID 暂存操作，回滚时丢弃，提交时按 SCN 输出事务。重开前核对已提交前缀摘要。[隔离测试](ws96-c47a1d7a/archive.json)核对了插入后的基线、回滚更新、已提交更新、重开后删除的前镜像和错误摘要拒绝。未验证完整 PipelineEngine 到目标库的传递，保持 EXPERIMENTAL。

显式指定 source.captureRouteId 为 DM_LOGMNR_V1。将 JVM 属性中的 sample 替换为 source.clusterId。

- `-Drivomesh.dm.sample.firstArchive=<起始 ARCH_SEQ>` 指向空表起点，要求专用单主、单表、开启本地归档和 RLOG_APPEND_LOGIC=1，具备目录和 DBMS_LOGMNR 权限。
- `-Drivomesh.dm.sample.baselineCommit=<冻结时已归档的提交 SCN>` 指向完整提交。源表只支持大写 ID 整型主键和 NOTE 字符串两列，按测试中的重做 SQL 形式解析。不能混入其他表、DDL、主键更新和不支持的语句。
- SQL_UNDO 在测试实例中为空。读取器每次重建已提交镜像，要求保留起始归档。最多 64 个封闭文件、50000 条日志记录，超限、退档、源身份或历史不一致会停止，必须核实并重建基线。单独的 SQL 探针能够在退档后识别重叠提交，这不表示运行时能在丢失起始归档后恢复。默认变更表路径不变。

### WS-85 搜索及向量订阅

Elasticsearch 8.17.4、OpenSearch 2.19.3、Qdrant 1.16.3 使用 APPEND_FEED。业务发布者仍须保存完整批次、再推进 head，并保留上次确认的批次。新位置包含 batchSha256，重启和故障切换时重读上一个批次。内容被替换、代次变化或批次丢失时拒绝续传。旧位置可继续读取，在下一笔成功提交后获得摘要。该规则也适用于共享 PublishedAppendSource 的分析库等路径。不要在重启前删除最后一个已确认批次。摘要核对无法证明上游发布了全部业务写入。

复核时以相同 JAR、JDK 21 和本机隔离镜像运行。OUT 为新的输出目录。

```sh
T=tests/fixtures/workspace
python3 "$T/native_qualification.py" "$J" "$OUT/archive.json" --live --scripts dm_log_probe.py
python3 "$T/native_qualification.py" "$J" "$OUT/index.json" --live --scripts qdrant_delivery.py analytical_reader.py verify_capture.py
```

[实测断言](ws96-c47a1d7a/index.json)记录三种产品到 PostgreSQL 的全量、增删改、重启回读，以及接收删除失败后的稳定重放、同序号内容替换和代次变化拒绝。每种产品独立计证。WS-85 关闭范围为发布事件订阅恢复，未提供三种存储引擎的原生日志读取能力。

### 尚未关闭的采集项

- WS-83 使用 `python3 tests/recovery/greenplum_log.py --logical --probe` 在本机 Greenplum 6.25.3 镜像中提取服务器头文件，用 gcc:12 离线编译只输出关系名和操作码的探针。两段分布式写入后检查回滚与提交可见性。[实验结果](ws96-c47a1d7a/greenplum.json)显示槽建立成功，peek 与 get 均在解码记录 176 时失败。不能据此断言所有版本不支持。Cloudberry 双分片结果见下文。
- WS-84 在 ClickHouse 25.3-alpine 上以两部分发布表验证缺口拒绝、重放及更新删除后的镜像回读。该证据不覆盖原生日志、分布式事务或其他分析产品。

[当前制品清单](ws96-c47a1d7a/products.csv)有 33 个增量源，19 个有原生或日志入口，14 个仍只有协作路径。19 个中包含实验和模拟等级。[版本核对](ws96-c47a1d7a/decisions.json)覆盖 45 个范围，16 个仍待确认。[发布矩阵](ws96-c47a1d7a/matrix.json)与[控制台核对](ws96-c47a1d7a/console.json)一致，102 条路径中 47 条具有本制品完整范围证据，55 条不足。[发布检查](ws96-c47a1d7a/gate.json)仍阻塞。

```sh
D=docs/sdd/021-interactive-workspace/ws96-c47a1d7a
python3 tests/recovery/native_reports.py "$J" "$OUT/live" "$D"/{archive,files,h2,index,nosql,slots,sinks,binlogs,ch,streams,CLOUDBERRY-repl,GREENPLUM-repl}.json "$D"/*-target.json
python3 tests/recovery/release.py "$J" "$OUT/matrix.json" --index "$OUT/live/index.json"
python3 tests/recovery/console_scope.py "$J" "$OUT/matrix.json" "$OUT/live/index.json"
python3 tests/recovery/release_gate.py "$J" --index "$OUT/live/index.json" --matrix "$OUT/matrix.json" --scope-manifest "$D/scope.json" --workspace-batch "${D%/*}/ws50-c47a1d7a"
```

### WS-90 / WS-94 文件双向与 PostgreSQL 写入验收

本次消除 5 个 EVIDENCE 阻塞项。未扩大原生采集范围，未修改连接器声明或发布条件。

| 产品与方向 | 本制品通过范围 | 依据 |
| --- | --- | --- |
| CSV 源端 | 本地与外部日志各导入 6 行，重启后检查任务完成状态及回执 | [报告](ws96-c47a1d7a/live/CSV.json) |
| CSV 目标端 | 导出 3 行，发布中断后恢复，核对文件内容与 inode 不变 | [报告](ws96-c47a1d7a/live/CSV_SINK.json) |
| Parquet 源端 | 持久化 3 行快照后中断，恢复并从 PostgreSQL 回读中文文档 | [报告](ws96-c47a1d7a/live/PARQUET.json) |
| Parquet 目标端 | 本地与外部日志，重启后核对文件摘要、精确小数、二进制及空值 | [报告](ws96-c47a1d7a/live/PARQUET_SINK.json) |
| PostgreSQL 目标端 | 复核[同制品 H2 测试](ws96-c47a1d7a/h2.json)中的重复投递、任务重启、回读与 WAL 增改删各一次 | [报告](ws96-c47a1d7a/live/POSTGRESQL_SINK.json) |

文件实测复现命令（Java 21）。CSV 必须使用与当前报告相同摘要的外置提供程序。临时目录包含隔离测试配置，验收后删除。

```sh
set -e
W=$(mktemp -d)
trap 'rm -rf "$W"' EXIT
CSV=deploy/development/drivers/rivomesh-csv-file-provider.jar
python3 tests/csv-native.py --java "$JAVA_HOME/bin/java" --artifact "$J" --provider "$CSV" --output "$W/csv" > "$W/c.log"
python3 tests/parquet-relational-native.py --java "$JAVA_HOME/bin/java" --artifact "$J" --output "$W/parquet" > "$W/p.log"
python3 tests/recovery/file_live.py "$J" "$CSV" "$W" "$OUT/files.json"
```

### 2026-12-26 本地复测，制品 c47a1d7a

本轮沿用原 JAR，测试容器、临时表和挂载目录均独立创建。产品可用性、原生采集和工作区动作分开验收。

| 工作项 | 本轮已验收 | 未满足条件 |
| --- | --- | --- |
| WS-81 | 新增 Db2 单实例日志边界文件，在两个进程间保存和重开。离线测试覆盖高位无符号位置、文件缺失、截断、尾随数据和重复创建。模拟日志覆盖事务回滚、删除及日志链变化。 | 未运行新版 Db2 预编译程序。需实库完成归档切换、数据库重启、同区间比对及旧活动日志不可用后的归档读取，再验证行镜像和正式任务回读。 |
| WS-82 | Oscar V8.0.251217 普通表提交插入、修改、删除并回读，SYS_CDC 中对应注册项仍为零。另测工作区审批恢复。 | 该结果只说明无自动注册。需确认显式订阅接口、事务顺序、保留期与断点重放。HANA 本轮无授权的实库订阅证据。 |
| WS-83 | [Greenplum 6.25.3 两分片](ws50-c47a1d7a/GREENPLUM.json)实测 512 行更新、256 行删除、回滚后重试、另一会话的可重复读及重新开事务后的逐分片结果。 | [协调节点逻辑解码失败](ws96-c47a1d7a/greenplum.json)，分片事务合并和故障恢复尚未通过。Cloudberry 已验证串行事务合并，尚缺并发提交屏障和故障切换。 |
| WS-84 | [分析库检查](ws96-c47a1d7a/analytics.json)核对三个固定版本接口。ClickHouse 在单实例验证分片发布与恢复，物化视图在删除掩码落地后仍保留旧行。GBase 8a 在隔离网络中沿用原节点地址，协调节点实测二进制日志关闭。 | ClickHouse 物化视图不能替代完整行日志。GBase 仍缺数据节点顺序和恢复验证，Doris、StarRocks、Hive 只有接口复核与兼容测试。 |

Db2 探针要求本次隔离运行的 IBM 许可授权。检查点只在同一临时实例与 SDK 内使用。探针检查归档目录出现新日志，但单靠归档文件存在无法证明读到了已淘汰的日志。此项从 NEW 调整为 PARTIAL。其他项保留原状态。

复核命令在仓库根目录运行，使用 Java 21，输出到新目录。

```sh
T=tests/fixtures/workspace
J=runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar
OUT=$(mktemp -d)
python3 -m unittest discover -s tests/recovery
python3 "$T/native_qualification.py" "$J" "$OUT/probes.json" --live --scripts test_db2_native_log.py oscar_matrix.py
python3 tests/connection-workspace-greenplum-native.py "$J" "$OUT/GREENPLUM.json" --outbox
python3 "$T/analytical_routes.py" "$J" "$OUT/analytics.json"
```

### WS-50 全量动作复核

[逐产品动作清单](ws50-c47a1d7a/matrix.csv)覆盖 47 个产品的查询、预览、申请、审批、直执、取消、回读、导出、指标、恢复。可按 reference 跳转到同目录的独立证据。同一制品 470 个动作中，99 个只读实测、121 个实写或操作实测、28 个模拟、222 个未验证。36 个产品有实测，11 个产品只有模拟。18 个产品的 Chrome 测试实际下载 CSV 并核对结果统计。导出不代表恢复。模拟和未验证均保留发布阻塞，未用批量不适用豁免。

- H2、Oscar、PostgreSQL、MySQL、Kingbase、GBase 8c、openGauss 和 Greenplum 分别在独立账号批准后杀掉控制进程，重启后检查未提前写入。申请人执行后再次强制重启，确认只读到预期的一行。覆盖单控制进程持久化，不覆盖跨节点故障切换。
- CSV 的旧开发驱动 9fa459df 可以复制，但 DESCRIBE 报 SNAPSHOT_FILE_WORKSPACE_SELECT_REQUIRED。本次文件查询使用当前编译的提供程序 f4cb96cc。升级时须一并核对程序和插件摘要。未修改本地服务。
- [Db2 和 Oscar 探针记录](ws96-c47a1d7a/log-checks.json)按用例标记范围。Oscar 目录不代表已接入订阅，Db2 合成测试不计作实库。
- 回退前停止新增写入和采集，保留日志、检查点与变更回执。恢复上一套配对应用及提供程序，在隔离副本确认位点可读、目标端一致后再恢复任务。无法判定提交结果时先回读。

```sh
python3 tests/workspace-release-audit.py "$J" docs/sdd/021-interactive-workspace/ws50-c47a1d7a > "$OUT/rechecked.csv"
```

该命令在存在未通过动作时应退出 1。分批复测使用 release_check.py 的 --only 和 --greenplum，浏览器使用 workspace-release-browser.py，模拟使用 workspace-release-simulations.py --only，最后由 workspace-release-audit.py --bundle 合并。禁止跨制品拼接。

### WS-90 / WS-94 目标端强停恢复

[本批记录](ws96-c47a1d7a/sinks.json)补齐 MySQL、MariaDB、Percona Server、TiDB、Kingbase、GBase 8c、openGauss、达梦和 H2 的 9 条 TARGET_APPLY。沿用同一 JAR，完整证据从 13 条增至 22 条。复测使用本机隔离环境。

```sh
python3 tests/recovery/sink_live.py "$J" "$OUT/sinks.json" DM GBASE_8C H2_DATABASE KINGBASE MARIADB MYSQL OPENGAUSS PERCONA_SERVER TIDB
```

每个用例启动独立 JVM，使用 H2 TCP 协作变更表作为源。全量和新增均从目标库回读，再强停工作进程，离线更新和删除后用同一日志重新启动，检查目标最终行集。另用 JdbcDeliveryProbe 核验重复投递、唯一键冲突后回滚和位点恢复。仅限单节点，TiDB 使用 UniStore。没有验证源端日志采集或集群故障转移。Greenplum 拒绝本用例的 H2 源配置，Oscar 临时实例认证失败，均未列入通过清单。

### WS-89 / WS-92 / WS-93 位点迁移检查

`python3 tests/recovery/native_scope.py "$J" "$D/scope.json" "$D/live/index.json"` 输出脱敏的 migrations 清单。同版本、同拓扑、已验证且能保持所有操作及全量衔接的路径，仍需完整任务清单、confirmedRequirements、newTargetEmpty 和 newJournalEmpty 才可产生新任务建议。保留旧任务及位点，切换前可恢复原任务。未切换并复核前，原依赖仍阻塞发布。本批没有用户任务清单，未迁移实际任务。

### WS-50 / WS-96 联合验收

总检查复核同一制品的工作区批次。未提供批次、制品不一致、工作区检查失败或 WS-50 未完成都会阻止放行。47 个产品共 470 项，220 项有实测，28 项模拟，222 项缺证。剩余的 250 个 WORKSPACE 明细来自既有缺口，未计作复制路径退回。当前 release.py、native_scope.py 和 release_gate.py 预期返回 1，控制台核对返回 0。

### WS-84 / WS-90 / WS-92 / WS-94 原生行日志与 ClickHouse

[Binlog 实测](ws96-c47a1d7a/binlogs.json)包括 MySQL 5.7.44、8.4.13、Percona Server 8.4.13-13 和 MariaDB 11.4.13。前两种 MySQL 版本共用一条产品路径，各自保留独立证据。MySQL 和 Percona 使用 GTID，MariaDB 使用单表 ROW FULL 文件位点和显式来源代次。每个测试先回读全量和新增，验证回滚行未出现，强停后提交更新及删除，重启并核对 PostgreSQL 17.12 行集。再分别验证改动来源标识、清理未读日志后拒绝继续。未测试自动主从切换。

[ClickHouse 实测](ws96-c47a1d7a/ch.json)使用 25.3.14.14 两张 MergeTree 分表和一个联合视图。以实际任务替换同一镜像原有的适配器探针作为验收依据。停机期间发布跨分表更新和删除，恢复后回读 PostgreSQL。代次更换和分表缺行独立测试，均拒绝推进。String 的行镜像按二进制契约使用 Base64 编码。仍需业务发布变更，不能从普通 Mutation 自动恢复删除。未覆盖 25.8。

[原生范围核对](ws96-c47a1d7a/native.json)分开统计 29 个可行范围中的实测完整数和声明也已验证的范围数。前者为 8，分布在 6 个产品，后者为 0。无任务清单时不将空列表解释为完成迁移。

```sh
for p in MYSQL57 MYSQL MARIADB PERCONA_SERVER; do
  python3 tests/recovery/binlog_live.py "$J" "$p" "$OUT/$p.json"
done
python3 tests/recovery/ch_live.py "$J" "$OUT/ch.json"
```

### WS-50 查询取消和强停恢复

H2、Kingbase、GBase 8c、openGauss、MariaDB、Percona Server、TiDB、OceanBase 新增独立 HTTP 取消实测。执行前先读取，取消在途查询，核对 SQL_WORKSPACE_CANCELLED，随后再次查询。后四个产品还增加了审批后和提交后强停控制进程，分别核对尚未写入及重启后的已提交回执和行值。加上 PostgreSQL 和 MySQL，首批共 10 个产品完成全部 10 项。保留各连接器原有授权，未改动用户任务。

```sh
T=tests/fixtures/workspace
export OB_TEMP_STORE=1
for product in H2_DATABASE KINGBASE GBASE_8C OPENGAUSS MARIADB PERCONA_SERVER TIDB OCEANBASE; do
  python3 "$T/cancel_live.py" "$J" "$product" "$OUT/cancel"
done
python3 "$T/workspace_batch.py" "$J" "$OUT/recovery" --only MARIADB PERCONA_SERVER TIDB OCEANBASE
```

### WS-90 MariaDB 跨文件回放

原包 c47a1d7a 在单文件恢复后的一次复测因 MARIADB_UNSUPPORTED_BINLOG_CHECKPOINT 停止。旧证据不再计入 REPLAY。驱动使用 BINLOG_CHECKPOINT 与 ANNOTATE_ROWS，读取器改用枚举匹配，不让这两类元数据事件推进事务位点。未知事件仍会使读取停止。

[候选包独立记录](ws90-b868ece5/maria-rotation.json)仅覆盖单表 MariaDB 11.4.13 到 PostgreSQL 17.12。使用 JDK 21 编译 MariaRowLog.java，将其生成类替换进原包的副本。通过 FLUSH BINARY LOGS 后继续写入和回读，再删除尚未读取的日志，核对任务拒绝推进。候选包与原包分开核算，未部署。

### WS-90 / WS-94 五条实库路径验收

同一制品 c47a1d7a 的[实测记录](ws96-c47a1d7a/streams.json)关闭以下五条 EVIDENCE。每条路径均使用独立临时实例，完成目标回读。未测试集群故障切换。

| 已关闭路径 | 验收内容 |
| --- | --- |
| [openGauss 7.0.0-RC3 源端](ws96-c47a1d7a/live/OPENGAUSS.json) | 全量、提交与回滚、主键迁移、删除、强停恢复、来源身份冲突及复制槽丢失拒绝 |
| [ActiveMQ Classic 5.19.12 源端](ws96-c47a1d7a/live/ACTIVEMQ_CLASSIC.json) | OpenWire 持久队列，目标离线时先落日志再确认，重启去重，同名队列替换后拒绝续读 |
| [ActiveMQ Artemis 2.57.0 源端](ws96-c47a1d7a/live/ACTIVEMQ_ARTEMIS.json) | CORE 持久队列，离线确认、重启重放和同名队列替换拒绝 |
| [EMQX 5.8.8 源端](ws96-c47a1d7a/live/EMQX.json) | MQTT 5 持久会话，断线恢复、稳定事件标识去重、内容冲突及会话丢失后保持位点 |
| [EMQX 5.8.8 目标端](ws96-c47a1d7a/live/EMQX_SINK.json) | MySQL 8.4 变更发布、无订阅者时保留日志、PUBACK 与日志重启重放 |

使用 JDK 21、paho-mqtt 2.1.0、PostgreSQL 17.12 服务端工具和 psql。在当前批次以外的目录复跑，核对镜像 ID 后再汇总。

```sh
python3 tests/recovery/stream_live.py "$J" "$OUT/streams.json" --pg-bin "$PG_BIN" --psql "$(command -v psql)" \
  --only opengauss-source classic-ingress artemis-ingress emqx-source emqx-target
```

[原生范围](ws96-c47a1d7a/native.json)有 9 个范围具备完整实测。openGauss 的产品声明仍为 PARTIALLY_VERIFIED，发布检查继续阻塞。RabbitMQ Stream 4.1.8 在本机重启后未恢复第二条消息，MySQL 和 PostgreSQL 到 Stream 的首笔发布均出现 RABBIT_STREAM_TARGET_POSITION_CHANGED。两条路径均保留缺证状态。


### 双分片与工作区复验

[同制品矩阵](ws50-c47a1d7a/matrix.csv)新增 Greenplum、Redis、Redis Streams、Kafka、Pulsar 和 Cloudberry 六个十项全部实测的产品，累计 16 个。Greenplum 补在途取消。Redis 核对带引号和中文的导出内容与实例指标。三个消息产品逐行核对浏览器下载的元数据，未导出消息正文。Cloudberry 以双分片实测替换三项 H2 模拟并补齐七项缺证。联合检查仍阻止发布。

[独立候选制品](ws50-31ee9337/matrix.csv)在 c47a1d7a 的副本中替换 OscarSnapshotProvider。Oscar JDBC16 取消仅匹配指定错误信息、状态 40000 和错误码 0，并由上层确认取消请求。Oscar、Greenplum、Redis、Redis Streams 和 Kafka 在候选制品上分别通过十项。两版证据分开核对，不跨制品合并。候选制品未部署。

[Cloudberry 2.2.0 实验](ws96-c47a1d7a/cloudberry.json)在两个主分片分别创建 test_decoding 槽。串行写入 6 行，回滚一次更新，再提交 6 次更新和 3 次删除。通过各自 gp_distributed_log 的已提交映射还原事务，两个分片的本地事务 871 与 868 同属事务 8。重启后逐行核对日志和映射，消费后再次读取为空。分布式事务号仅用于关联，不能推出并发提交顺序。没有验证多槽原子确认与主备切换。Greenplum 6.25.3 的协调节点和两个分片均在读取时拒绝类型 176。两者仍保留事务变更表路径。

在 ARM64 本机使用 Ubuntu 22.04 和固定摘要的依赖生成隔离镜像。复跑前设置 J、OUT 和 CHROME，使用新的输出目录。只在临时容器执行建表和重启。

```sh
python3 tests/recovery/build_cloudberry.py
python3 tests/recovery/cloudberry_log.py
python3 tests/recovery/greenplum_log.py --logical --probe
T=tests/fixtures/workspace
python3 "$T/release_check.py" "$J" "$OUT/base" --only H2_DATABASE --greenplum --cloudberry
for product in GREENPLUM CLOUDBERRY; do
  python3 tests/connection-workspace-greenplum-native.py "$J" "$OUT/$product.json" --product "$product" --outbox
  python3 "$T/cancel_live.py" "$J" "$product" "$OUT/$product-cancel" --batch "$OUT/base"
  python3 tests/workspace-release-browser.py "$J" "$CHROME" "$OUT/base" "$OUT/$product-browser" "$product"
done
```

单批只运行部分产品时，release_check.py 在生成明细后因整体验收不完整退出 1。核对正式发布批次时还需逐项比对产品版本清单、决策依据文件摘要以及制品摘要。


### WS-90 与 WS-94 双向任务

| 方向 | 实测结果 |
| --- | --- |
| [Cloudberry 2.2.0](ws96-c47a1d7a/live/CLOUDBERRY.json) 和 [Greenplum 6.25.3](ws96-c47a1d7a/live/GREENPLUM.json) → PostgreSQL 17.12 | 双主分片协调快照与事务变更表交接。适配器验证旧来源标识拒绝、缺口拒绝、冲突回滚和重放。实际任务在插入后强停，离线修改并删除，重启核对目标行和 WAL。 |
| PostgreSQL 17.12 → [Cloudberry](ws96-c47a1d7a/live/CLOUDBERRY_SINK.json) 和 [Greenplum](ws96-c47a1d7a/live/GREENPLUM_SINK.json) | 逻辑复制源端。目标端验证快照、插入、强停、离线更新和删除、恢复回读。独立 JDBC 探针复核重复投递、冲突回滚及重新打开检查点。 |
| MySQL 8.4.13 → [Oscar](ws96-c47a1d7a/live/OSCAR_SINK.json) | 原生 Binlog 到 Oscar。验证全量、增删改、任务强停重启、目标冲突回滚和重放。未覆盖 PostgreSQL TRUNCATE。 |

本批限定单机、持久化本地日志和上述版本，未验证主备切换。控制台只对匹配的制品、版本和拓扑展示实测结果。协调节点的变更表不能证明分片日志能在集群切换后保持全局顺序。

```sh
for product in GREENPLUM CLOUDBERRY; do
  python3 tests/connection-workspace-greenplum-native.py "$J" "$OUT/$product-repl.json" --product "$product" --replication
  python3 tests/recovery/sink_live.py "$J" "$OUT/$product-target.json" "$product"
done
python3 tests/recovery/sink_live.py "$J" "$OUT/OSCAR-target.json" OSCAR
```

### 2026-12-26 · v0.4 开发与发布分开验收

[双语决策表](acceptance.md)的开发列对应 requirements.json 的 status。开发依赖使用 dependsOn，发布时另加 releaseDependsOn，递归检查全部上游。WS-92 仍需 WS-81 到 WS-84，WS-93 仍需实际迁移 WS-89，WS-94 仍需全路径实测 WS-90。WS-96 联查 WS-50 和 WS-76 至 WS-95，同时检查自身发布状态。原验收条件继续约束发布。没有改变制品声明或将模拟提升为实测。

- WS-83 · [Greenplum 6.25.3](ws96-c47a1d7a/greenplum.json) 在协调节点和两个主分片解码均遇到记录类型 176。[Cloudberry 2.2.0](ws96-c47a1d7a/cloudberry-overlap.json) 两个主分片均观察到 10 先于 9 提交，仅消费一个分片后重启，两个槽的待消费状态不同。快照、增删改、重放和回读见 [GP 源](ws96-c47a1d7a/live/GREENPLUM.json)、[GP 目标](ws96-c47a1d7a/live/GREENPLUM_SINK.json)、[CB 源](ws96-c47a1d7a/live/CLOUDBERRY.json)、[CB 目标](ws96-c47a1d7a/live/CLOUDBERRY_SINK.json)。现用事务变更表，未启用原生日志。不能从局部确认推断全局进度。
- WS-92 · [原生范围报告](ws96-c47a1d7a/native.json)覆盖 33 个产品的 45 个版本和拓扑。29 个可行，9 个有完整实测，0 个同时满足 VERIFIED 声明，16 个待判定。产品的所有范围都必须通过或有经审核的排除依据。
- WS-93 · 联合检查的 --checkpoint-export 接收单独导出的脱敏 JSON，包含 artifactSha256、complete、count、tasks。每条任务只需 task、product、version、topology、activeRoute 和可选 captureRouteId。按任务唯一标识比对，来源可信性由导出方负责。本批未提供真实导出，空清单不证明依赖清零。
- WS-94 · [routeAudit.gaps](ws96-c47a1d7a/gate.json) 按版本与拓扑列出缺失动作，声明故障切换的范围还需要 FAILOVER。102 条路径中 47 条实测完整，55 条仍缺证。实测完整与产品正式声明单独判定。
- WS-96 · [联合报告](ws96-c47a1d7a/gate.json)保留原有全部阻塞。工作区 470 项中 250 项仍需实测。当前检查预期返回 1。
- WS-81、82、84 · Db2 脚本新增归档段必须离开活动日志目录、重启后按原位点重读的校验，本轮仅验证脚本逻辑。Oscar 普通写入没有自动注册 SYS_CDC，未证明可用原生订阅。HANA 未复测。[五个分析库的模拟恢复及 Oscar 探测](ws96-c47a1d7a/development-checks.json)不构成原生发布依据。

从仓库根目录复核，J 指向 c47a1d7a 批次原始 JAR。

```sh
S=docs/sdd/021-interactive-workspace
D=$S/ws96-c47a1d7a
python3 -m unittest discover -s tests/recovery
python3 tests/recovery/delivery_status.py
python3 tests/recovery/release_gate.py "$J" --index "$D/live/index.json" --matrix "$D/matrix.json" --scope-manifest "$D/scope.json" --workspace-batch "$S/ws50-c47a1d7a"
```

### WS-90 · 消息消费与发布恢复

[同一制品的五份实测记录](ws96-c47a1d7a/message-recovery.json)将实测完整路径从 42 增至 47。Kafka、Redis Streams、NATS JetStream、RabbitMQ Queue 分别验证 PostgreSQL 离线期间的采集、进程强制停止、代理重启和接管回读。RabbitMQ Queue 的历史缺失检查限于原队列被同名新队列替换。Kafka 发布单独通过 NATS JetStream 转发测试，目标停止期间的消息在接管后回读。以上均为单节点消息路径，不覆盖集群故障切换或数据库全量快照。

复测使用本机 Docker Compose、JDK 21 或 23 和对应镜像。Kafka 探针将本次生成的 CA 上传到隔离控制台，使用固定版本引用。将 JAR 指向待测制品后执行以下命令。

~~~sh
out=$(mktemp -d)
python3 tests/recovery/stream_live.py "$JAR" "$out/messages.json" --only redis-ingress nats-ingress kafka-ingress rabbit-queue-ingress nats-kafka-relay
python3 tests/recovery/native_reports.py "$JAR" "$out/live" "$out/messages.json"
~~~

### WS-90 · 2026-12-26 · 五条事务变更表源端路径

[同一制品实测记录](ws96-c47a1d7a/outbox-tasks.json)覆盖 MariaDB、TiDB、KingbaseES、GBase 8c 和达梦到 PostgreSQL 17.12 的单表复制。实测完整路径由 37 增至 42。每个源都由业务事务同步写入变更表，目标端的 WAL 仅用于核对增删改次数。此次验收不改变原生采集、故障切换或正式发布状态。

复测使用 JDK 23 和本机隔离镜像，达梦需要对应 JDBC 驱动。将 JAR 指向待测制品，在仓库根目录执行以下命令。每次使用空目录，报告仅适用于本次制品。

~~~sh
out=$(mktemp -d)
for source in MARIADB TIDB KINGBASE GBASE_8C DM
do
  python3 tests/recovery/outbox_live.py "$JAR" "$source" "$out/$source.json" || exit 1
done
python3 tests/recovery/native_reports.py "$JAR" "$out/live" "$out"/*.json
~~~

<a id="ws90-recovery"></a>
### WS-90 · 2026-12-26 · MariaDB 轮转和 RabbitMQ Stream 恢复

| 制品 | 实库结果 | 发布边界 |
| --- | --- | --- |
| c47a1d7a | RabbitMQ 4.3.8 [源端](ws96-c47a1d7a/live/RABBITMQ_STREAM.json)、[目标端](ws96-c47a1d7a/live/RABBITMQ_STREAM_SINK.json)通过。 | [同批矩阵](ws96-c47a1d7a/matrix.json)完整路径由 35 增至 37。MariaDB 在线轮转仍报 MARIADB_UNSUPPORTED_BINLOG_CHECKPOINT。RabbitMQ 4.1.8 目标端首次投递暂停，报 RABBIT_STREAM_TARGET_POSITION_CHANGED。 |
| f325f33b | [MariaDB 11.4.13](ws90-f325f33b/live/MARIADB.json)、RabbitMQ 4.3.8 [源端](ws90-f325f33b/live/RABBITMQ_STREAM.json)、[目标端](ws90-f325f33b/live/RABBITMQ_STREAM_SINK.json)通过。 | [控制台核对](ws90-f325f33b/console.json)覆盖 47 产品和 102 条路径。本批仅实测 3 条，不继承其他批次。 |

MariaDB 在单主、单表、ROW FULL、文件位点模式下写入 PostgreSQL 17.12。在线轮转后回读，再停止任务，跨两个日志文件插入和更新，中间回滚删除。重启任务后核对目标端所有行，再提交删除和更新，最后清理旧日志验证任务拒绝续读。仅在线轮转或同文件恢复均不能取得跨文件重放结论。

RabbitMQ Stream 使用单节点及 PostgreSQL 17.12。[消费端](ws90-f325f33b/rabbit-source.json)核验命名位点、分别重启 Broker 和控制器、同名流替换后拒绝续读且保留原有目标行。发布端核验停机期间更新和删除、持久化日志、重启回读及确认。不涉及多节点切换或其他 RabbitMQ 产品。

在仓库根目录设置 J 为对应批次 JAR，OUT 为新的空目录。当前隔离构建保存在 target/ws90-f325f33b 下。回放仅使用本机临时容器。

```sh
python3 tests/recovery/binlog_live.py "$J" MARIADB "$OUT/mariadb.json"
python3 tests/recovery/stream_live.py "$J" "$OUT/streams.json" --only rabbit-stream-target rabbit-stream-source
python3 tests/recovery/native_reports.py "$J" "$OUT/live" "$OUT/mariadb.json" "$OUT/streams.json"
python3 tests/recovery/release.py "$J" "$OUT/matrix.json" --index "$OUT/live/index.json"
python3 tests/recovery/console_scope.py "$J" "$OUT/matrix.json" "$OUT/live/index.json"
```

仅运行这三条路径时，release.py 因缺少其他路径的证据返回 1。

<a id="ws89-rebase"></a>
### WS-89 · 隔离迁移与回退

开发验收使用同一制品、独立任务和独立目标。原任务的序号只适用于原采集方式，不能直接作为 Binlog 文件位点。迁移时保留原日志，在停止业务写入并核对原任务追平后，用新任务从一致快照重新建立位点。业务切换前核对新旧目标，切换后不得直接恢复原任务覆盖新数据。

[隔离实测](ws90-f325f33b/rebase.json)使用 MariaDB 11.4.13 单表和 PostgreSQL 17.12。先以事务变更表执行快照和插入，启动原生任务预演后放弃临时目标，再用原日志恢复更新和删除。最终重建前清理临时变更表，核对快照，写入新行，停止任务并轮转日志，离线更新与删除后重启回读。原任务日志文件摘要及旧目标未改变。两次独立运行结果一致。

测试发现原生快照后执行 DROP TABLE 会触发 MARIADB_BINLOG_BOUNDARY。脚本只在一次性测试库中删除演练对象。实际环境保留旧表和旧任务以供回退，停用业务侧事件写入前需完成切换和回读确认。独立 DDL 维护需要重新评估采集边界。

迁移工具只打印变更字段。输入 original.json 是单个本地日志任务，namespaces.json 只含新 metadataSchema 和 mappings。要求旧任务及候选证据与实际位点清单一致、原生路径具备全部操作和快照衔接、目标为空、日志路径全新。新目标限同一 PostgreSQL 连接上的独立命名空间。工具不连接业务库，也不替代对空目标和停写状态的现场核验。

```sh
python3 tests/recovery/rebase_live.py "$J" "$OUT/rebase.json"
python3 tests/recovery/rebase.py "$J" "$INDEX" "$MANIFEST" "$CHECKPOINT_EXPORT" original.json namespaces.json "$NEW_JOURNAL" "$NEW_TASK_ID"
```

追加事件路径的配置转换与拒绝降级仅有自动化测试。仍需在各适用拓扑实测，导出实际任务清单并逐项切换。WS-89 的发布状态保持 BLOCKED，WS-93 继续要求清零核验。

### RabbitMQ Stream 目标端 · 首条记录定位

4.1.8 可返回 firstOffset，同时没有 committedOffset。原先将两者一起读取导致存在首条记录的流被当成空流。发布端现独立判断 firstOffset，继续从位置 0 回读并核验所有者与内容摘要。未使用块编号替代消息位置。外部测试读取器缺少末尾位置时按空闲结束单次读取，仍要求全部预期事件及事务提交回执。

[隔离回归](rabbit-stream-offset-recovery.json)使用 f325f33b 的独立副本替换发布器类，在 4.1.8 和 4.3.8 上分别通过 PostgreSQL 17.12 增量投递、离线更新删除、重启及回读。此结果不计入原制品发布矩阵。复测使用修复后的 JAR 及本地镜像。

```sh
for broker in rabbitmq:4.1-management-alpine rabbitmq:4.3.8-alpine; do
  python3 tests/rabbit-stream-target-native.py --artifact "$J" --postgres-image postgres:17.12 --rabbit-image "$broker"
done
```

## 2026-12-26 开发验收与发布验收

WS-50、90 开发交付为可复跑的逐动作与逐路径检查。WS-82、84 开发交付为原生能力边界核对、显式选路和协作采集恢复测试。四项原始验收条件保留在 requirements.json 的 releaseAcceptance，发布仍阻塞。WS-81 仍缺 Db2 实库解码验收与正式任务接入。

- [c47a1d7a 基线](ws96-c47a1d7a/delivery.json)覆盖 47 个产品。470 个工作区动作中 220 个有实测，102 条复制路径中 47 条实测完整。下面的严格检查在当前批次应返回 1。去掉 --require-release 可单独检查开发证据一致性。
- [d365a40d 候选](ws82-d365a40d/development.json)是以基线为底、用 javac --release 21 编译修改类并覆盖的隔离测试包。[8 个产品显式选路与 7 个原生优先路径](ws82-d365a40d/routes.json)通过。Oscar 事务变更表与 ClickHouse 追加事件在隔离实库通过，见[报告索引](ws82-d365a40d/live/index.json)。HANA 和五个分析库另有模拟恢复测试。该候选独立统计，仅 2/102，不能补入基线。缺少原生订阅或原生删除恢复证据的产品不升级验证等级。

~~~sh
s=docs/sdd/021-interactive-workspace
python3 tests/recovery/check_capture_routes.py "$CANDIDATE_JAR"
python3 tests/recovery/delivery_ci.py "$BASELINE_JAR" "$s/ws96-c47a1d7a" "$s/ws50-c47a1d7a" --require-release
~~~

### WS-81 · Db2 行镜像

按 [IBM Db2 数据管理器日志格式](https://www.ibm.com/docs/en/db2/11.5.x?topic=records-data-manager-log) 实现受限解码。支持普通页和空页的插入、删除及双镜像更新，要求小端、无压缩、非空定长有符号整数、物理列顺序和已知表标识。拒绝跨表、压缩、截断及不支持的布局。未覆盖变长列、溢出行、表结构变更和多表事务。

[离线测试](ws81-images.json)使用合成前缀和两个 INTEGER 列，从 C 导出、Java 解码、事务回滚、目标端失败重试到 H2 回读。测试基于源码覆盖，不代表原 JAR 或 IBM SDK 实测。新版完整 JAR 可省略 --overlay。

仅在确认本次 IBM 许可后运行第二条命令。脚本从临时表目录读取物理标识，在归档轮换、实例重启前后分别读取相同范围并核对行值。测试限定 7 条过滤记录，未开放通用原生日志路径。实库验证、生产任务位点绑定和正式目标端回读仍是阻塞条件。

~~~sh
python3 tests/fixtures/workspace/db2_images.py "$J" --overlay
python3 tests/fixtures/workspace/db2_native_log.py --accept-db2-license --jar "$J" --overlay
~~~

### WS-81、90 · b65bd86d 完整 Maven 构建

[控制台检查](ws90-b65bd86d/console.json)覆盖 47 个产品、92 个角色、102 条路径和中英文页面。[本批矩阵](ws90-b65bd86d/matrix.json)的 15 条完整路径均来自同一 JAR，另 87 条缺本批证据。保留历史矩阵，禁止将新旧批次相加。

- [消息写入](ws90-b65bd86d/streams.json)覆盖 ActiveMQ Classic、Artemis、NATS JetStream、Pulsar 和 RocketMQ。PostgreSQL 17.12 作为 WAL 源，同时写入 SQL 目标与消息目标。核对跨 schema 事务、断线积压、工作进程重启、原始位点续传和消息回读。JetStream 额外检查选主和已确认消息丢失后的拒绝续写。
- [MariaDB 11.4.13](ws90-b65bd86d/mariadb.json)通过在线轮转、离线跨文件续读、回滚排除和过期日志拒绝。c47a1d7a 仍在轮转时失败。
- [PostgreSQL 双目标](ws90-b65bd86d/truncate.json)验证常规行操作和独立审批边界。旧版把源端能捕获的 TRUNCATE 当作每个目标必须自动执行的操作。RowChangeTarget 仅声明常规行操作需求。发布缺 TRUNCATE 时预检拒绝，收到 TRUNCATE 时保留事务和审批依据，目标不提前写入。
- [Db2 开发检查](ws90-b65bd86d/db2.json)使用打包的 Db2LogRange 连接解码器和事务接收接口。模拟两事务交错，验证未提交起点、重启去重、日志链替换和不完整输入。测试接收端在写入数据和位点后提交前退出，PostgreSQL 17.12 回滚两者，新 JVM 续读并再次重启核对。尚缺真实 Db2 SDK 日志、归档恢复和正式任务绑定，未注册原生日志路由。

~~~sh
python3 tests/fixtures/workspace/db2_images.py "$J"
python3 tests/recovery/db2_receipt.py "$J"
python3 tests/recovery/binlog_live.py "$J" MARIADB "$OUT/mariadb.json"
python3 tests/recovery/stream_live.py "$J" "$OUT/streams.json" --only classic-target artemis-target jetstream-target pulsar-target rocketmq-target
python3 tests/postgres-source-run.py --artifact "$J" --source-image postgres:17.12 --output target/ws90-truncate --truncate-review
python3 tests/recovery/native_reports.py "$J" "$OUT/live" "$OUT/streams.json" "$OUT/mariadb.json"
~~~

同一制品第二批从 6 条增加到 15 条。MySQL、Percona Server 实测原生 Binlog，ClickHouse 实测追加事件，Oscar、DM、MariaDB、TiDB、H2 实测事务变更表。H2 → PostgreSQL 同时验证目标端应用。MariaDB 两条采集方式分别计数。复测原始报告均在 ws90-b65bd86d 下以 retest- 开头。

~~~sh
for p in MYSQL PERCONA_SERVER; do python3 tests/recovery/binlog_live.py "$J" "$p" "$OUT/retest-$p.json"; done
for p in OSCAR DM MARIADB TIDB; do python3 tests/recovery/outbox_live.py "$J" "$p" "$OUT/retest-$p.json"; done
python3 tests/recovery/ch_live.py "$J" "$OUT/retest-ch.json"
python3 tests/recovery/h2_live.py "$J" "$OUT/retest-h2.json"
python3 tests/recovery/native_reports.py "$J" "$OUT/combined" "$OUT/streams.json" "$OUT/mariadb.json" "$OUT"/retest-*.json
~~~

### WS-81c、81d · 80eea7e1 跨页事务与任务日志恢复

[完整制品测试](ws81-80eea7e1/pages.json)使用模拟的 Db2 DMS 输入。七条记录中包含交错提交和回滚，覆盖六处分页边界的全部 64 种组合。每次检查读取一页。遇到缺页、重叠、日志链或表结构变化、接收异常时停止，须从持久化位点重新打开。

首笔事务在 LOCAL JdbcJournal 落盘、接收回调返回前终止 JVM。租约到期后新进程从 7/1 重建未完成事务，仅交付第二笔。再次从 7/7 启动没有重复交付。核对了两笔事务的内容、顺序及位点。[PostgreSQL 17.12 测试接收端](ws81-80eea7e1/receipt.json)另行验证提交前终止的回滚行为。

复测使用同一完整 JAR。

~~~sh
python3 tests/fixtures/workspace/db2_pages.py "$J"
python3 tests/fixtures/workspace/db2_images.py "$J"
python3 tests/recovery/db2_receipt.py "$J"
~~~

T-WS-81 仍缺真实 Db2 SDK 连续取页、归档恢复和任务工厂接入。保留事务变更表路由，以上检查不能用于原生实库发布。

### WS-81e、81f · 1abd84e9 有界归档与任务代次

[归档测试](ws81-1abd84e9/archive.json)使用模拟 Db2 输入。实库脚本和模拟测试共用 db2_read_range.h，分别由 Db2 SDK 和本地桩提供数据。每页独立记录起点、终点和记录数。读取端要求单表、两端没有未完成的事务，最多 64 页、10,000 条记录和 32 MiB 文本。拒绝缺页、重叠、孤立提交、未提交尾部及超出任务限制的事务。

Db2ArchiveSource.provider 通过 CaptureProvider.openCapture 打开 DB2_READ_LOG_ARCHIVE_V1。调用方提供固定范围、表结构和受信任的完整导出。仅支持增量重放，不读取历史快照。位点绑定集群、数据库、日志链、表和完整记录内容，允许恢复时重新分页。只接受本批次起点和实际提交产生的位点。日志链和宿主任务代次独立，任务代次由 JournalBoundSource 绑定。

两组行格式都从七页恢复为一页。首笔写入 LOCAL 日志后退出，租约接管时只交付第二笔，再启动交付零笔。另见[跨页回归](ws81-1abd84e9/pages.json)、[PostgreSQL 17.12 测试接收端](ws81-1abd84e9/receipt.json)及[正式路由核对](ws81-1abd84e9/routes.json)。

~~~sh
python3 tests/fixtures/workspace/db2_archive_task.py "$J"
python3 tests/fixtures/workspace/db2_pages.py "$J"
python3 tests/fixtures/workspace/db2_images.py "$J"
python3 tests/recovery/db2_receipt.py "$J"
python3 tests/recovery/check_capture_routes.py "$J"
~~~

本轮未运行 Db2 实例。实库脚本 db2_native_log.py 已接入同一工厂验收，仍需在可启动的本机隔离实例验证实际 SDK 输出、归档段离开活动目录后重启重读，以及连续读取与正式任务选路。显式归档工厂未注册到默认产品路由。WS-81 保持 PARTIAL / SIMULATED / BLOCKED。

### WS-81 · cded8520 开发验收完成，发布阻塞

按开发与发布分离的决定，开发验收覆盖正式任务选路及本机模拟。保留原实库条件作为 releaseAcceptance，验证状态 SIMULATED，发布状态 BLOCKED。

[连续采集测试](ws81-cded8520/continuous.json)通过 DatabaseSources.open 和已注册的 DB2_READ_LOG_V1 进入增量适配器。JDBC 元数据由 H2 模拟，C 端执行与 SDK 程序共用的 db2_page.h，日志由桩提供。测试从空闲开始，追加跨页事务，重开后处理回滚、更新和删除，拒绝日志链变化及末端回退。[路由测试](ws81-cded8520/routes.json)核对显式选项和默认路径。另见[跨页](ws81-cded8520/pages.json)、[有界归档](ws81-cded8520/archive.json)及[接收端](ws81-cded8520/receipt.json)回归。

~~~sh
python3 tests/fixtures/workspace/db2_continuous.py "$J"
python3 tests/fixtures/workspace/db2_pages.py "$J"
python3 tests/fixtures/workspace/db2_archive_task.py "$J"
python3 tests/recovery/db2_receipt.py "$J"
python3 tests/recovery/check_capture_routes.py "$J"
~~~

默认增量路径保留事务变更表。显式日志路径要求单实例、单表主键、完整镜像、静默起点、非空定长整数列和专用日志范围。只接受支持的 DMS 记录，遇到无关表、跨表操作、未知记录或缺口即停止。首次接入请新建增量任务，禁止沿用变更表位点。宿主配置见 [Db2 读取器说明](../../../connectors/products/relational/ibm-db2/native/README.md)。

发布前仍须在本地隔离 Db2 LUW 实例预编译、绑定和运行 SDK 程序，确认日志链、真实 LRI 边界、事务回滚、删除、强制重启及归档段移出活动目录后的续读。缺少任一项均不能标为已验证。

### WS-81 · 9ca72a34 可选 SDK 容器

[本地隔离记录](ws81-9ca72a34/sdk.json)覆盖 IBM Db2 Community 11.5.9.0 客户端实例、C 编译链接、健康检查和跨架构请求。ARM64 工作进程通过私有 Unix 套接字请求 AMD64 读取器。双方使用隔离网络，目标为未监听的回环端口，预期收到 DB2_SDK_CONNECT。模拟日志分别通过本机启动程序和套接字完成空闲、增长、恢复、回滚和删除测试。未进行真实登录和实库日志读取，发布条件不变。

使用 [SDK 部署说明](../../../connectors/products/relational/ibm-db2/native/README.md) 选择可选服务。启用时复用任务连接配置。原有按连接指定的本机读取器优先。未选择该服务的开发环境仍按原拓扑运行。仅在已获得对应许可的隔离环境执行 db2_sdk_smoke.sh。

## 2026-12-27 复制与工作区复核

[逐产品能力、实测范围和补齐顺序](connector-review-20261227.md)

### TiCDC 打包任务和消息源恢复复验

在仓库根目录用同一份 JAR、JDK 21 以上版本、Docker Compose 和本机隔离镜像运行。输出目录必须新建。TiCDC 第二个参数指定证据文件，省略它只运行适配器探针。以下是局部复验，完整发布矩阵还需要合并其余路径的同制品报告。

~~~sh
out=$(mktemp -d)
python3 tests/fixtures/workspace/ticdc_lab.py "$JAR" "$out/ticdc.json"
python3 tests/recovery/stream_live.py "$JAR" "$out/pulsar.json" --only pulsar-ingress
python3 tests/recovery/stream_live.py "$JAR" "$out/rocketmq.json" --only rocketmq-ingress
python3 tests/recovery/native_reports.py "$JAR" "$out/live" "$out"/*.json
~~~

TiCDC 使用双分区 Open Protocol，真实 PostgreSQL 回读分别核对初始数据、提交及回滚、工作进程重启、绑定变化、Kafka 位点过期。Pulsar 需验证订阅游标超前，RocketMQ 需验证原位点的消息身份不符。缺少任一对应断言的旧报告不能证明该路径已通过。

### PostgreSQL 17.12 源端复验

用同一制品、相同测试脚本及相同源镜像运行两组任务，输出放在仓库内。普通任务验证跨 schema 事务、失败重放、重启和复制槽丢失。双目标任务验证回滚排除、关系身份和 TRUNCATE 暂停证据。TRUNCATE 的通过范围限捕获和暂停审核，未授权自动清空目标。

~~~sh
out=$(mktemp -d "$PWD/target/pg-check.XXXXXX")
python3 tests/postgres-source-run.py --artifact "$JAR" --source-image postgres:17.12 --output "$out/default"
python3 tests/postgres-source-run.py --artifact "$JAR" --source-image postgres:17.12 --truncate-review --output "$out/truncate"
python3 tests/recovery/pg_live.py "$JAR" "$out/default/manifest.json" "$out/truncate/manifest.json" "$out/pg.json"
~~~

将 pg.json 作为 native_reports.py 的输入之一。默认任务检查 Compose 清理退出码，双目标任务另外检查容器、卷及网络的残留数量。

### 非 JDBC 目标端回读

在本机预载 document_live.py 指定版本的镜像和 PostgreSQL 17.12。每次任务单独创建源、目标和本地日志。任务进程强制退出后，源端用一个事务修改第一行并删除第二行。重启后核对原生存储中的结果，消息目标还需要原始消息 ID 和提交事件。这里只验证单节点，未验证集群故障转移。

~~~sh
out=$(mktemp -d)
for product in REDIS QDRANT ELASTICSEARCH OPENSEARCH REDIS_STREAMS RABBITMQ
do
  python3 tests/recovery/document_live.py "$JAR" "$product" "$out/$product.json" || exit 1
done
python3 tests/recovery/native_reports.py "$JAR" "$out/live" "$out"/*.json
~~~

仅在本地开发且指定 RIVOMESH_DEV_MATRIX 和 --artifact 时，可设置 RIVOMESH_DEV_CONSOLE_PREVIEW=1 预览工作区的 console/app.js。页面随开发镜像单独打包，复制矩阵绑定的后端 JAR 不变。发布制品不包含该覆盖目录，重建发布 JAR 后需重新验收。

## 13d723db 的原生日志、发布流和目标端补验

使用同一候选 JAR、JDK 23、开发驱动及本机隔离镜像。每次使用新目录，保留各路径独立报告。以下命令从项目根目录执行，JAR 变量为候选制品绝对路径。

```bash
set -e
out=$(mktemp -d)
export PYTHONPATH="$PWD/tests/recovery"
python3 tests/fixtures/workspace/dm_log_probe.py "$JAR" "$out/dm-task-qual.json"
GBASE_RUNTIME_CP="$JAR" python3 tests/fixtures/workspace/gbase8s_cdc.py --records --task "$out/gbase-task-qual.json"
python3 tests/fixtures/workspace/hbase_wal.py "$JAR" "$out"
for product in REDIS APACHE_AGE; do
  python3 tests/recovery/published_live.py "$JAR" "$product" "$out/$product-feed-qual.json"
done
for product in APACHE_AGE HBASE; do
  python3 tests/recovery/document_live.py "$JAR" "$product" "$out/$product-sink.json"
done
python3 tests/recovery/native_reports.py "$JAR" "$out/live" "$out"/*.json
```

补验报告仅覆盖这八条路径。生成整批矩阵时，将这些输入和同制品其他实测输入一起交给 native_reports.py。打包任务结果优先于适配器探针，禁止用探针覆盖失败的任务。GBase 8s 使用额外提交推动空闲尾部的读取。DM 和 GBase 8s 的实验性限制及显式选路不变。见[完整清单](review-13d723db/README.md)。

### GBase 8s 和 OceanBase 的兼容路径补验

在同一候选制品上单独验收事务变更表和目标端。MYSQL_JDBC 为本机 MySQL Connector/J 8.4.0 的路径。GBase 8s 仅使用固定 ARM 镜像，MySQL 全量结束后强停任务并重启原库，检查原回执和两张表的快照 ID。OceanBase 使用一次性 MySQL 模式租户，目标端仅在隔离租户开启锁优先级。

```bash
set -e
out=$(mktemp -d)
export PYTHONPATH="$PWD/tests/recovery"
python3 tests/recovery/outbox_live.py "$JAR" GBASE_8S "$out/gbase-outbox-qual.json"
python3 tests/gbase8s-pipeline.py --artifact "$JAR" \
  --jdbc-driver deploy/development/drivers/gbasedbt-jdbc-3.6.3.32.jar \
  --mysql-driver "$MYSQL_JDBC" --output "$out/gbase"
OB_TEMP_STORE=1 python3 tests/recovery/outbox_live.py "$JAR" OCEANBASE "$out/ob-outbox-qual.json"
OB_TEMP_STORE=1 python3 tests/recovery/sink_live.py "$JAR" "$out/ob-target.json" OCEANBASE
python3 tests/recovery/native_reports.py "$JAR" "$out/live" "$out"/*.json "$out/gbase/manifest.json"
```

原生 OBCDC_V1 需另行提供匹配的 ARM64 SDK 和 RPM。构建脚本固定编译器架构。按 WS-78 准备 OB_CDC_RPM、OB_CDC_SDK，使用以下命令在一次性租户上生成独立结果。测试将 SDK 真实事务按提交边界分段交给应用，刻意保留前缀验证重启回放。应用不负责管理外部 SDK 进程。

```bash
OB_TEMP_STORE=1 OB_FOLLOW=1 OB_RUNTIME_CP="$JAR" OB_TASK_OUT="$out/ob-native-qual.json" \
  python3 tests/fixtures/workspace/oceanbase_cdc.py
```

## 5473d858 的双向复测

以下命令只用于隔离实例。SQL Server Developer 及 IBM MQ 的许可参数限已取得相应授权的测试。指定新的输出目录，保留同一次运行的完整报告。不要把多个版本的结果合并。运行前设置指向打包应用的 B、临时输出目录 RUN、JDK 的 JAVA_HOME 和驱动目录 DRIVERS。

```bash
ACCEPT_EULA=Y python3 tests/sqlserver-native-run.py --artifact "$B" --release 2025 \
  --jdbc-driver "$DRIVERS/mssql-jdbc-13.2.1.jre11.jar" --emulated --postgres-fanout \
  --recovery-boundaries --output "$RUN/sql"
python3 tests/recovery/mq_live.py "$B" "$RUN/mq.json" --jdk "$JAVA_HOME" \
  --sdk-classpath "$DRIVERS/com.ibm.mq.allclient-9.4.4.0.jar:$DRIVERS/javax.jms-api-2.0.1.jar" \
  --accept-ibm-developer-license
python3 tests/postgres-source-run.py --artifact "$B" --source-image postgres:17.12 \
  --redis-clickhouse --output "$RUN/column"
python3 tests/recovery/native_reports.py "$B" "$RUN/live" \
  "$RUN/sql/manifest.json" "$RUN/mq.json" "$RUN/column/manifest.json"
```

- SQL Server 2025 Developer 跑在 ARM64 主机的 AMD64 模拟环境中，使用真实数据库引擎。普通双目标报告只验收目标端。源端另需回滚排除、日志清理超越断点后拒绝续传、重新注册采集表后拒绝原身份，且拒绝后两端数据和 SQL Server 回执保持不变。
- IBM MQ 9.4.5.1 使用持久队列。消费端在 PostgreSQL 离线时先记本地日志，重启后核对原始字节。发布端从 MySQL 8.4.13 接收变更。重建队列后两端均需拒绝旧身份并保留进度。此处验证的是队列连续性，不承诺任意历史回溯或集群切换。
- ClickHouse 的源端使用 25.3.14.14 上由业务发布的有序变更，目标端使用 25.8.33.6。目标端结论不外推到未通过 FINAL 索引检查的旧版本。通过目标端验收也不会将源端标为原生日志 CDC。

### 单机实库补测

每次使用空的 RUN 目录和同一个打包制品。下列脚本只创建临时容器。HANA 参数仅在已同意对应版本许可时使用。

```bash
python3 tests/recovery/doris_live.py "$B" \
  "$HOME/.m2/repository/com/mysql/mysql-connector-j/8.4.0/mysql-connector-j-8.4.0.jar" "$RUN/doris.json"
python3 tests/recovery/gbase8a_live.py "$B" \
  deploy/development/drivers/gbase-connector-java-9.5.0.10-build1-bin.jar "$RUN"
python3 tests/recovery/sink_live.py "$B" "$RUN/gauss-sink.json" GAUSSDB
python3 tests/recovery/hana_live.py "$B" "$RUN" --agree-to-sap-license --rosetta
```

- Doris 4.1.6 使用单 FE、单 BE、单副本，GBase 8a FREE 9.5.3.28.12 使用单 vc1。两者共用 PostgreSQL 17.12 对端的断点恢复测试。源端依赖业务发布的 APPEND_FEED，校验初始行、插入、离线更新及删除、世代变化和事件缺口。目标端重启后回读业务结果。通过这些检查仍不代表能直接从数据库日志解码。
- GBase 8a 的镜像内节点表使用固定地址。只在一次性容器的网络命名空间内设置回环别名，不修改宿主或已有容器的网络。
- GaussDB 目标端使用独立的 507.0.T1 abb74b87 开发版实例和 B 兼容库，源端为 MySQL 8.4.13。另建临时实例执行逻辑槽检查，数据库拒绝 mppdb_decoding 并返回 `Logical decoding is not supported in developer mode.`。源端仍需支持逻辑解码的主库实测。
- HANA Express 使用 HXE 租户，分别执行事务变更表源端到 PostgreSQL、MySQL 到 HXE 目标端和工作区 ROW/COLUMN 表测试。源端报告只适用于业务事务同步写入变更表的路径。工作区结果不用于提升复制路径的验证等级。

### Oracle Free、Hive 和 StarRocks 隔离命令

Oracle Free Lite 使用 23.26.4.0.0 ARM64 单 PDB 的临时数据目录。Lite 镜像缺少 USERS 时，脚本只在测试 PDB 内建立该表空间。源端测试在工作进程停止后暂移一份已登记的归档，检查断点、目标行和回执不变，再恢复同一文件验证原提交。历史 SCN 场景另查 PDB 身份、已提交基线排除及缺口。目标端从 MySQL 8.4.13 接收快照、变更及恢复后的重放。tmpfs 仅用于 Worker 重启，不覆盖数据库重启或主备切换。

```bash
ORACLE_IMAGE=container-registry.oracle.com/database/free:latest-lite
DRIVER=deploy/development/drivers/ojdbc8.jar
python3 tests/oracle-target-run.py --artifact "$B" --jdbc-driver "$DRIVER" --image "$ORACLE_IMAGE" \
  --oracle-platform linux/arm64 --oradata-tmpfs --output "$RUN/oracle-target"
python3 tests/recovery/oracle_live.py "$B" SINK "$RUN/oracle-target/manifest.json" "$RUN/oracle-sink.json"
python3 tests/oracle-source-probe.py --artifact "$B" --jdbc-driver "$DRIVER" --image "$ORACLE_IMAGE" \
  --oracle-platform linux/arm64 --oradata-tmpfs --startup-timeout 480 --logminer --historical-scn \
  --pipeline --archive-file-loss --output "$RUN/oracle-source"
python3 tests/recovery/oracle_live.py "$B" SOURCE "$RUN/oracle-source/manifest.json" "$RUN/oracle-source.json"
python3 tests/recovery/analytical_live.py "$B" HIVE "$RUN/hive.json"
python3 tests/recovery/analytical_live.py "$B" STARROCKS "$RUN/starrocks.json" \
  "$HOME/.m2/repository/com/mysql/mysql-connector-j/8.4.0/mysql-connector-j-8.4.0.jar"
```

Hive 4.0.1 使用本地 Derby、ORC 事务表和无额外参数的 HiveServer2 地址。StarRocks 3.5.8 使用单 FE、单 BE 和一份副本。与 Doris、GBase 8a 同样核对冻结基线和发布事件，不能由此推断可以直接采集 Hive ACID 文件或 StarRocks Tablet 日志。脚本须完整通过才生成对应报告。

### WS-100 订阅验收

在同意 SAP 许可的本机隔离环境中，以下命令分别创建临时 HXE。第二条验证内置 ODBC 适配器，第三条使用已安装在测试主机上的独立 DP Agent。每次使用新的输出目录。

```bash
python3 tests/recovery/hana_live.py "$B" "$RUN/trigger" --agree-to-sap-license --rosetta --trigger
python3 tests/recovery/hana_live.py "$B" "$RUN/odbc" --agree-to-sap-license --rosetta --subscription
python3 tests/recovery/hana_live.py "$B" "$RUN/agent" --agree-to-sap-license --rosetta --subscription --agent-bootstrap "$LOCAL_AGENT_SETUP"
```

仅在 ARM Mac 模拟运行 HXE 时使用 `--rosetta`。第三条的 `LOCAL_AGENT_SETUP` 指向测试机上可信的注册程序，由本机的 SAP 安装提供或适配。程序按顺序接收操作（`register` 或 `unregister`）、随机代理名、回环地址、临时租户映射端口和临时管理账号。单行密码通过标准输入传递。注册程序须在 120 秒内完成代理和 HanaAdapter 注册后退出。注销操作应仅清理本次注册，允许注册尝试只完成一部分。程序不接收 SYSTEM 密码。不要传入生产代理或固定业务库的脚本。

依据 [SAP 远程源配置](https://help.sap.com/docs/HANA_SMART_DATA_INTEGRATION/018757bb7f5c4700a8840976c8730f34/5d667b85725e4960b80550a0f75442ac.html)和 [DP Agent 注册说明](https://help.sap.com/docs/SUPPORT_CONTENT/hanasdi/4769317139.html)，分别核对代理、适配器、虚拟表、订阅登记、排队、基线和分发。复制基线后、启用分发前产生一笔更新，要求目标追上该更新，再核对回滚排除、提交新增、更新和删除。仅登记成功不能证明交付。HanaAdapter 使用触发器的模式不能作为直接读 redo 的证据。独立订阅检查也不替代运行时源端恢复测试。

### WS-104 逐路径复核

```bash
python3 tests/recovery/build_review.py "$B" "$REPORTS" "$RUN/review"
```

输入目录仅放同一制品的本轮最终路径报告，每个范围一份。输出目录必须尚不存在。脚本重建实测索引和矩阵，对比 JAR 中的角色、路径、版本、拓扑、检查项与中英文显示，再用导出的角色目录验证工作区代码中的筛选。共享同一产品卡的消息协议仍按各自连接器标识和角色核对。缺少实测时生成报告并返回非零退出码。没有生成 README.md 时不得使用该次输出部署。保留旧任务原有的采集方式和位点。

### 2026-12-28 本机隔离复测

[24d9d7fc 逐产品矩阵](review-24d9d7fc/README.md)中，97/103 条路径通过本轮完整检查，源端 43/46 个角色、目标端 44/46 个角色全部路径已验证。源端部分通过 0 个，目标端部分通过 0 个。其余路径缺本轮证据，不能沿用上一制品的 97 条通过记录。控制台收到部分实测矩阵时，所有没有范围证据的路径显示未验证。产品详情保留历史登记和声明。没有加载任何实测范围的环境继续显示声明。状态筛选只展示符合条件的连接器角色。

HXE 2.00.089.06 在同一隔离租户分阶段复测。源端事务变更表和目标端写入已通过。[触发器](capture-24d9d7fc/hana-trigger.json)独立通过回滚、重启、更新、删除和断档测试，继续使用事务变更表交付。[外部订阅](capture-24d9d7fc/hana-subscription.json)通过虚拟表读取和订阅注册。dpserver 为 1，代理数为 0，排队时报 NO_AGENT_OR_AGENT_GROUP。未证明外部订阅分发，WS-100 和依赖它的 WS-104 均保留 PARTIAL。

[TiDB TiCDC](review-24d9d7fc/live/TIDB.json)、[OceanBase libobcdc](review-24d9d7fc/live/OCEANBASE.json) 和 [Oracle LogMiner](review-24d9d7fc/live/ORACLE.json) 均通过本轮制品验收，三个产品的目标端也已通过。GaussDB 目标端已通过，源端已有全量完成且持续采集增量的任务。控制台按当前租户可见任务展示运行情况，独立故障恢复验收仍需支持逻辑复制的隔离主库。

Db2 Community 11.5.9.0 的 SDK 布局、截断记录拒绝和模拟 LRI 范围测试通过，本机 ARM 上的 AMD64 容器首次在 240 秒超时，第二次将上限延长至 420 秒，实例创建成功后数据库管理器报 `SQL1042C / DB2_SYSTEM_CONTROLLER_EXITED`。未进入实库日志回放。启动异常与超时均只保留诊断分类，不导出原始诊断日志。PolarDB MySQL 缺专用隔离主库，普通 MySQL 测试不计入产品实测。

[MongoDB](review-24d9d7fc/live/MONGODB.json) 的三节点复制集通过主节点切换、两种检查点存储恢复、历史丢失和身份变更拒绝测试，[目标端](review-24d9d7fc/live/MONGODB_SINK.json)也通过重启与提交恢复。[HBase WAL](review-24d9d7fc/live/HBASE.json) 和[有序变更](review-24d9d7fc/live/HBASE_FEED.json)分别覆盖全量、离线更新和删除回放、世代变更与缺批拒绝。[GBase 8a](review-24d9d7fc/live/GBASE_8A_SINK.json) 与 [GBase 8s](review-24d9d7fc/live/GBASE_8S_SINK.json) 补齐目标端回放，Hive 补齐有序变更源端与目标端。各项结果限矩阵所列的版本、拓扑和操作。

[Doris](review-24d9d7fc/live/DORIS.json) 和 [StarRocks](review-24d9d7fc/live/STARROCKS.json) 的源端通过全量、离线回放、世代变更和断档拒绝，目标端通过快照、插入和回放。这里验证的是有序追加变更，不代表原生数据库日志采集。GaussDB 的本地重读回归测试还确认，重读缺少已缓存的空提交时，即使到达空闲刷新时间，检查点也不会前移。

### Db2 LUW 11.5.9.0 和 PolarDB MySQL 8.0 复测

本机 ARM 环境使用隔离的 x86_64 系统虚拟机运行 Db2 Community 11.5.9.0，JCC 经回环端口连接真实 FIXTURE 数据库。测试制品由原开发包和本次修复的 Java 类组成。源端、原生日志和目标端必须绑定相同的 JAR 摘要才合并展示，不能替代后续制品验收。

- 默认源端由 `tests/recovery/db2_live.py --role SOURCE` 验证。单表快照衔接同事务变更表，目标为 PostgreSQL 17.12。覆盖回滚、停机更新和删除、重启、WAL 回读、源身份变化及缺失事务拒绝。
- 显式 `DB2_READ_LOG_V1` 由 `tests/recovery/db2_log_live.py` 验证。仅用于独占测试库的空表 `DB2INST1.EVENTS(ID INTEGER NOT NULL PRIMARY KEY, NOTE INTEGER NOT NULL)`，启用 `DATA CAPTURE CHANGES`，使用同库的本机 SDK 启动器。等 Redis Streams 7.4.2 持久订阅就绪再写入，检查完整回滚、停止后更新删除、LOCAL 日志恢复和消息回读。另测源身份变化和无效 LRI 拒绝。此路径只采增量，不支持保存点部分回滚。曾观察到前沿前进但 SDK 过滤后没有记录时读取器返回 4，按边界不确定停止，未验证共享库后台活动下的连续可用性。
- 目标端由 `tests/recovery/db2_live.py --role SINK` 验证。MySQL 8.4.13 全量及增量写入 Db2，检查重放、回滚、离线变更和重启回读。

三个脚本入口均要求 JAR、全新输出文件、`--port` 及 `--disposable-db2-fixture`。原生日志还需 `--launcher`，参见 [SDK 说明](../../../connectors/products/relational/ibm-db2/native/README.md)。依次执行，禁止并行写测试库。

PolarDB 仍需专用隔离主库。安装 PyMySQL 后，使用已认证的本机回环隧道运行 `tests/recovery/polardb_primary.py JAR --port PORT --username USER --dedicated-disposable-primary`，密码交互输入。脚本要求 TLS 加密，依赖隧道认证远端身份，检查产品版本、可写性、GTID 和 ROW/FULL，双向验证新建随机库的全量、增删改、回滚及重启，源端另测身份变化拒绝。脚本不清除主库日志。日志缺口拒绝仍需独立实库证据。普通 MySQL 的兼容测试不计入 PolarDB 实测。
