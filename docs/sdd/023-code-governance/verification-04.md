# RM-SDD-023 · 第四批验收 / Final batch evidence

2026-12-30 · main · d0276c49 加前三批工作树。前三批记录见 [一](verification.md)、[二](verification-02.md)、[三](verification-03.md)。[产品与角色逐项对照](verification-04-products.md)。

The review covers repository changes and isolated fixtures. No deployed node, grant, slot, business data or verification grade was changed. External writers, archived formats and production rollback windows remain unverified. Keep their readers. The product matrix records declared capabilities separately from this run's test coverage.

## CG-16 · 范围和动态入口

以 git 索引导出基线并叠加前三批的源码和 SDD，保留隔离副本用于比对。排除工作目录里的个人草稿、备份、凭据、部署数据和构建缓存。以 Java 21 编译器语法树检查 1,186 个生产源文件及 580 个非生产 Java 文件，扫描 227 份 SPI 声明、60 份 POM 和 4 份独立 SQL。方法体相似度、名称出现次数仅用于筛选。基线控制台 536 项通过。首次离线安装缺 xmlchars，按锁文件安装后可离线复跑。基线制品 SHA-256 为 `1b8a44cc4f15c15f3594bef7d302188fe859118732eea4d61936e37deb517849`，用于协议比较，不推断现场部署版本。

| 范围 | 静态检查后追踪的入口 | 验证边界 |
|---|---|---|
| connector-api、connectors/jdbc、products | ProductReactor、产品注册、ServiceLoader、反射 JDBC 驱动、私有 SDK、资源合并和外置 JAR | 逐角色制品比对，改动产品按下表隔离验证。API、SaaS、物联网、可观测性、时序只有分类，无额外运行产品 |
| runtime | Main、PipelineMain、ConsoleServer、AgentDirectory、TaskWorker、Ratis 路由、事件监听、定时补偿、关闭钩子、Jackson 字段与历史导入器 | 已查调用链并跑 Maven 回归。未盘点现场节点 |
| console | HTML、app.js 延迟模块、外部 API、动态资源路径、拼接翻译键及选择器 | npm 与 Chrome 浏览器夹具 |
| config、deploy、tools、build | 环境占位符、运维子命令、Compose、Helm、Kubernetes、Dockerfile、服务模板、发布清单 | 清单比对和本机隔离运行。无现场安装 |
| tests、docs | 独立编译夹具、手工发布入口、双语说明与 SDD 交叉引用 | 单元、隔离产品测试与交付文件检查 |

反查线索包括 ServiceLoader 40 个文件、Class.forName 11 个、getDeclared 4 个、@Json 34 个、schedule 14 个、addShutdownHook 3 个及 Listener 14 个。保留仅由注解、外置客户端、序列化、配置或调度命中的符号。基线与候选制品的 118 个非目录服务资源、123 个 META-INF/rivomesh 资源逐字节相同。

## CG-17、36、37 · 版本与存量判定

| 对象 | 读写方与证据 | 迁移和退役结论 |
|---|---|---|
| SavedConnectionV1 | ConnectionRegistry.encode、encodeCluster、decode 仍使用同一格式。nativeLogin 只生成调用参数，测试覆盖密文、空角色、序列化和脱敏 | 无新持久字段。旧连接无需转换，保留读写 |
| DatabaseSourceV1、JdbcTargetV1、AnalyticalTargetV1、NativeSnapshotV1 | PipelineSources、目标配置、兼容目录和外部 YAML 仍消费。产品身份校验与列投影不改配置 | 未发现需要合并的第二套存储写者。保留格式与诊断 |
| MessageConnectorV1、MessageRecoveryV1、BrokerOptionsV1 | 消息配置和 MessageNoticeCatalog 仍解码历史消息。5 个位点解析器新旧对比，NATS 旧制品交接后回执从 1 续到 2 | 只合并内存解析。原命名、投递与确认协议保留 |
| LegacyJdbcOperations、LegacyOptionShape、兼容资源、ConfigurationVersions | jdbc-operations-v1.json、历史诊断、配置备份和恢复仍有入口 | 无新版本写入。仅当历史配置、外部客户端和备份都不再需要时才可移除 |
| TenantMigration、TenantRoleMigration | 显式迁移命令处理旧租户和授权，正常请求仍校验租户及角色 | 本批没有租户、权限或密文格式变更。保留导入入口 |
| JournalObjectMigration、LocalJournalNamespaceMigration、JdbcTargetReceiptMigration | 分别处理对象、命名空间与目标回执，旧归档可经独立工具恢复 | 无新增日志、位点或回执版本。未改变表名、列顺序、索引、事务或锁，见 CG-32 |
| Handoff 目录、浏览器存储、工作区审批与插件 | 新旧目录权限、原子落盘、历史键、审批账本、注册和服务资源对照 | 只合并代码，不转换文件、草稿、待投递或插件配置 |

上述对象均沿用原有存储表示。本批未引入接替旧写者的数据路径，未触发现场停写、迁移或销毁。各现场节点、运行中及暂停或失败任务的存量、新增量、外部读者、归档和回滚窗口均未知，禁止据此删除兼容读者。若后续退役，须先核实所有节点和外部调用、完成备份恢复及中断续跑演练、确认存量与新增量为零且回退窗口已过。不得覆盖新写入或重置复制槽。

## CG-18 至 CG-26 · 候选、抽象和反例

| 任务 | 原路径与处置 | 回归证据 |
|---|---|---|
| CG-18 | 检查 53 组长重复方法体。单次私有名字中包括 record 分量，访问器由编译器生成。保留 SPI 空钩子、产品 override、错误映射和资源释放。删除下列已逐调用方替换的局部助手 | 编译、NativeMessageTest 和下列负例。未按引用次数删除类型或枚举 |
| CG-19 | PipelineControls、DurableCommands、RatisTaskCommands 到 OwnerWorkerLease 各自处在不同租约和重试边界。保留二次检查，不挪动调度与关停 | WorkerShutdownTest、ManagedHandoffTest、RatisRoutedCommandsTest，覆盖重复命令、租约、切主和中断 |
| CG-20 | 保留 BrowserSessions、AccessControl、租户与角色绑定、托管文件、审批和执行时复核。浏览器提示不代替服务端判定 | TenantAuditTest、ConnectionRoleBindingsTest、ConnectionRegistryTest 及 AGE 和 Kafka 的权限撤销、隔离与审计反例 |
| CG-21 | RawCaptureHandoffStaging 删去重复的创建目录与刷盘实现，复用 HandoffStaging。保留原始文件的禁止跟随链接、权限及错误码检查。Journal、提交回执与已确认位置不可互换 | HandoffStagingTest 和 RawCaptureHandoffStagingTest 各 5 个。断点恢复、Kafka 丢回执、目标回读与重启重放 |
| CG-22 | MariaDB、Percona、PolarDB、TiDB 的 NativeTargetPairing 复用 MysqlVariantProfile.verifyWritable。先验产品身份再验可写。OceanBase 的租户身份、方言锁和分析库捕获路径独立保留 | 变体全量及增删改、回滚、重放、窄化拒绝和重连。PolarDB 仅兼容模拟，TiDB 用 UniStore。其他未变路径以声明比对与 Java 回归为限 |
| CG-23 | Classic、Artemis、Kafka、NATS、RocketMQ 的十进制位置复用 MessageSourceProvider.parseSequence。各自生成原错误，保留队列、订阅、分区和确认时机 | 用旧、新 JAR 分别调用五个入口。每个入口覆盖 19 个边界值和固定种子 10,000 个随机 long，含 null、前导零、符号、空白、非 ASCII、最大值和溢出。50,095 个结果或异常一致。另见消息实测 |
| CG-24 | AGE、HBase、Redis、Qdrant、OpenSearch 与 Elasticsearch 共用的投影列改由 TableSchema.Column.projected 构造。MongoDB、NebulaGraph、CSV、Parquet 的标识与游标协议不同，保留独立实现 | Redis 两库、文档、图、搜索、向量、宽表与文件夹具，检查边界、空值、回放和拒绝路径 |
| CG-25 | messageField 复用 projected 的名称、类型及可空约定，保留消息 sourceType 为类型名、普通投影为空、nullable 取原值。保留源解码和目标绑定差异 | NativeMessageTest 全类型与数字边界、PipelineFidelityTest、SqlMatrix、GaussImages、SlotTypes、VariantFrames、消息头与二进制回读。保真等级不变 |
| CG-26 | ConnectionRegistry.Definition.nativeLogin 取代分散的账户映射。连接探测、目录、原生 SQL、数据、快照和标量预览复用。仍先解析实际角色，操作授权、超时、审批、冲突与账本独立 | ConnectionRegistryTest 证明无新增序列化属性，WorkspaceReadAccessTest、WorkspaceMutationLedgerTest、AGE 跨租户和冲突、Kafka 只读浏览及授权撤销 |

## CG-27 至 CG-35、38 · 控制台、配置和装配

| 任务 | 处置与反证 | 验证 |
|---|---|---|
| CG-27 | 扫描 27 个控制台脚本，并从 HTML 和安装器追踪事件、路由、查询及权限错误。无仅凭名称可移除的页面、API 或监听器。保留服务端动态生成的 OIDC 帮助和 Gauss 兼容节点 | npm、browser-layout 和 browser-workspace-accessibility。覆盖冷启动、租户切换、工作区、对话框与键盘操作 |
| CG-28 | connection-readiness.js、workspace-metrics.js 移除本地 text，复用 app.js 通过 RivomeshConfiguration 提供的文本节点构造器。保留各自的取消、轮询、会话和草稿作用域 | 控制台 536 项，含异步响应、连接及库切换、编辑和审批。浏览器另测 Redis 与消息发布 |
| CG-29 | app.css 删除 5 条失效的 restricted-query-history 选择器。保留 sql-history 控件、审计标识 restricted-query-history-v2、动态 sql-kind 和 sql-token 类。图标与翻译仍由产品目录、语言和回退路径使用 | Chrome 159 检查角色、语言、明暗主题、窄屏、减弱动效、聚焦和产品切换。制品内控制台仅 app.js、app.css 与上述两个调用脚本变化 |
| CG-30 | 按产品与角色比较声明、表单及运行入口。Redis 与 Streams、RabbitMQ 发布与队列消费分开，共享搜索模块的两个产品分别统计。手册修正模块归属，避免从目录名推断能力 | 48 个产品、源与目标各 47 个角色，58 条源端及 47 条目标端配置。SQL 5、表格 22、数据 7、文件 2、消息 4、目录 8。详见产品对照。外置 Provider 安装和移除均验证 |
| CG-31 | 检索示例、脚本、部署、Java 和手册中的 327 个 RIVOMESH 前缀词，其中 64 个只出现一次。包括格式标志、错误码和前缀。动态引用见下表。未证实无消费者的配置一律保留 | PlatformConfigurationTest、GlobalConfigurationTest、托管文件、密文和权限回归。未改变默认值、禁用语义或旧别名 |
| CG-32 | 逐类区分 4 份夹具 SQL 与 95 个含内嵌 DDL 的生产源文件。PostgresAdoptionReceipts.RECEIPT_COLUMNS 复用于 rm_sink_adoption、rm_sink_adopted_unique、rm_sink_writer_ready。保留各自建表时机、主键、哈希、锁和授权。Journal 前缀虽同但表不同，方言间 createSql 继续独立 | MySQL 8.4 与 PostgreSQL 17.12 隔离演练。两条采用流程覆盖非空目标、重复提交、索引漂移、权限变化、拒绝写者、重启后恢复同一审批、无写入回退和继续 CDC |
| CG-33 | 检查有效 POM 62 个，直接依赖 compile 167、provided 23、test 21、runtime 3，同模块无重复坐标。保留 SPI 驱动、私有 SDK、测试依赖、插件合并与许可资源。修复校验器误要求完全裁剪包包含 MysqlConsistentRead 的问题 | 默认完整制品、最小制品、外置扩展与缺 Provider 场景。分别向最小包副本注入 MySQL 实现、JDBC 注册、回执 SPI，均被拒绝。默认和原 external 配置保持检查 |
| CG-34 | 核对容器、Compose、Helm、原生清单、Linux 服务与开发脚本。卷名与健康检查由编排层消费。未删除只在部署时生效的字段 | deployment-check 离线渲染和独立开发镜像通过。含 RBAC、Secret 引用、重复身份和明文拒绝、非 root、健康、鉴权、UI、配置权限、幂等、卷重启。仅清理本次创建的资源 |
| CG-35 | PlatformConfigurationTest、LocalJournalLifecycleTest、ManagedRepairTest、ManagedValidationTest、ManagedFailureReviewTest、PlatformAuditTest、TaskAuthorizationTest 共用 PlatformTest.config。保留独立管理员、会话与进程夹具。未删除差异断言或手工发布脚本 | 7 类定向 48 项通过。新增 2 个消息测试、1 个登录映射测试。UI 基线及最终均 536。负例含数字溢出、字段类型、凭据暴露和污染制品 |
| CG-38 | 同步 docs/en 与 docs/zh-CN 的 repository-layout，修正关系型、分析型、图和搜索归属及裁剪包验证命令。保留历史验收、LICENSE、NOTICE 和发布说明 | SDD 索引、双语状态、制品、发布清单与文档测试。未将未跟踪的个人草稿纳入交付 |

### 配置取值边界

下表中的环境键省略共同的 RIVOMESH_ 前缀。仅列可能误删的消费路径，不记录任何实际值。

| 配置或键 | 最终读取和优先级 |
|---|---|
| platform 里的 authToken、users.token、cluster.url、nodeId、advertiseUrl、username、password、taskKey、ratis.commandKey | CLI 指定文件，PlatformConfig.load 按字段处理完整环境占位符。普通字面量保留，缺失引用不能转换为可用凭据。Worker 先取恢复环境，再用当前环境覆盖同名项 |
| TOKEN、ADMIN_TOKEN、OPERATOR_TOKEN、VIEWER_TOKEN、USER_TOKEN_0 至 USER_TOKEN_2 | 独立令牌和账户令牌按各自 YAML 字段读取。Helm 按用户序号拼接 USER_TOKEN_，由 Secret 引用提供，不能删除只有模板拼接的键 |
| CONTROL_URL、CONTROL_USERNAME、CONTROL_PASSWORD、TASK_KEY、NODE_ID、RATIS_COMMAND_KEY、OIDC_CLIENT_SECRET | 控制库、节点和身份提供商分别从集群配置或部署注入读取。节点选择与任务密钥、命令密钥不通用，保留各自校验 |
| DEV_CONSOLE_PREVIEW、DEV_MATRIX、DB2_SDK、DB2_LICENSE、TEST_PREVIOUS | refresh.sh 只对显式 1 开启预览或 SDK。非空 DEV_MATRIX 需指定制品。SDK Compose 要求显式许可。TEST_PREVIOUS 只由部署回退测试替身读取，保留对应负例 |
| GBASE8A_PASSWORD、ORACLE_TARGET_PASSWORD、SQLSERVER_SOURCE_PASSWORD、SQLSERVER_TARGET_PASSWORD、SOURCE_PASSWORD、MYSQL_PASSWORD、ORACLE_ROOT_PASSWORD、ORACLE_PDB_PASSWORD、TARGET_PASSWORD | config 样例的凭据引用，实际名称由使用者指定，按字符串查找消费者会漏判 |
| GAUSSDB_CDC_PRIMARY_ROUTES、GAUSSDB_PARALLEL_DECODE_NUM | GaussPrimaryRoute 与 GaussDbCnSlots。开发 Compose 的空值或缺省并行度为 4，直接运行未设置为 2，显式只接受 2 到 20，零与空串均非法 |
| DEV_STARTUP_TIMEOUT_SECONDS、DEV_DATA_VOLUME | Compose 直接消费，缺省或空时分别采用 600 秒和项目名派生卷名，不传入 Java |
| CSV_ROOT、PARQUET_ROOT、GBASE8A_SEED_DIRECTORY、DB2_SDK_SOCKET、REDIS_SCAN_NODES | MountedCsv、ParquetFiles、Gbase8aExistingExport、Db2ContinuousSource、RedisPrimaryScan 各自解析；挂载根、导入目录、套接字及扫描节点不能共享通用默认 |
| RABBIT_STREAM_CA_PEM、RABBIT_REVIEW_USERNAME、RABBIT_REVIEW_PASSWORD | RabbitStreamIngress 先取显式 CA 并经 BrokerCa 解析，未指定才取环境。RabbitOfflineAppend 独立读取审核身份 |
| CLICKHOUSE_OPERATOR_USER、CLICKHOUSE_OPERATOR_PASSWORD、CLICKHOUSE_OBSERVER_USER、CLICKHOUSE_OBSERVER_PASSWORD | ClickHouseLayoutMaintenance 按维护或观察命令分别读取，不能互作兜底 |
| 发布授权、审计、归档、控制面引用 | PipelineMain.workerGrantVariable、PreparedMessageTargets 的工具和审计变量、RatisDataArchiveCommand 的归档密钥名按配置动态读取。CONTROL_ 是前缀。日志和回执协议的同前缀常量保留 |

## CG-39 · 复核办法

在两份独立源码副本执行，候选代码包括前三批工作树。JBR 21.0.11、Maven 3.8.4、Node 22.22.3、Chrome 159。JBR 为本机测试 JVM，隔离检查使用容器内的 Temurin 21。Maven Help 3.6.0 需要较新 Maven，本次用 3.5.1 导出有效模型。命令中的路径使用本次隔离目录。

```sh
export JAVA_TOOL_OPTIONS="-Djava.io.tmpdir=$(pwd -P)/target/test-tmp"
mkdir -p target/test-tmp
./build/maven -B -o -s build/settings.xml -DforkCount=3 verify
./build/maven -B -o -s build/settings.xml org.apache.maven.plugins:maven-dependency-plugin:3.8.1:tree
./build/maven -B -s build/settings.xml org.apache.maven.plugins:maven-help-plugin:3.5.1:effective-pom -Doutput="$out/effective.xml"
jar=$(python3 build/runtime_artifact.py)
python3 tests/verify-artifact.py "$jar"
python3 tests/workspace-extension-install.py --artifact "$jar"
npm --prefix tests/ui ci --offline
npm --prefix tests/ui test
for name in layout workspace-accessibility fidelity key-value; do
  node "tests/ui/browser-$name.mjs" "$chrome"
done
python3 tests/deployment-check.py --image "$isolated_image"
python3 tests/sdd-check.py
git diff --check -- connector-api connectors docs runtime tests
```

在单独的干净目录执行最小组合，避免复用默认构建的 target。

```sh
./build/maven -B -o -s build/settings.xml -pl :rivomesh-app -am -Dmaven.test.skip=true \
  -Drivomesh.products.include=none -Drivomesh.localStorage.external=true \
  -Drivomesh.messageRecovery.external=true -Drivomesh.control.pgjdbc.external=true package
python3 tests/verify-artifact.py runtime/target/rivomesh-app-*-selected-products.jar \
  --jdbc-profile external-vendor-jdbc --product-profile minimal
```

### 最终隔离验证

| 检查 | 实际结果与边界 |
|---|---|
| 完整、外置、裁剪 | 完整隔离制品 SHA-256 为 `335af64335f7465155f7581c636b1c81c09aac5a0f71cd80cc1fe7862f6d5133`。普通外置为 `4f847c57ddd0e50d9dd4b20fe75aadd07c65fd9a7676380591f5a9e7edb9df7b`，最小包为 `8aa2a8f88d1805e0e57673b07eecb2eda3df2ce375085f9d4d694c3c28ba373d`。三种均通过 verify-artifact.py |
| 外置包反例 | 普通 external 的 recovery 依赖 wire，必须保留 Kafka 3.9.2。修复此前误报，继续拒绝隔离的通知 SDK 和 RabbitMQ SDK。最小包连 wire 也不能有。除 CG-33 三个反例，另测普通包缺 KafkaProducer、误含通知 SDK 或 RabbitMQ SDK、最小包误含 Kafka SDK，累计 7 个均拒绝。message-source-external.py 实测外置 Redis Streams 与 PostgreSQL，移除、恢复插件后序号 1 到 2，核心摘要不变 |
| 高可用与回退 | ratis-worker-recovery.py --workspace-baseline 以 MySQL 8.4.13 和 PostgreSQL 17.12 启动三投票节点，逐一升级并逐一回退。两轮都核对原代次、回执序号与目标行后再写入增量，均成功。checkpoint-inspection-native.py 在两库各 18 项通过 |
| 关系及分析型 | nonempty-target-preview.py 的 --only-adopted-unique-chain、--only-writer-readiness 均通过。outbox-recovery.sh 默认与 --h2-trigger 均通过。新发现 connection-workspace-greenplum-native.py 的 --outbox 引用了已移走的 cloud 变量，改与 mpp_recovery.py 共享 mpp_fixture.create_business_schema。Greenplum 及 Cloudberry 的 --outbox 和 --replication 四组全部通过，覆盖分布式更新、精度、回滚、审批、宕机续传和 PostgreSQL WAL 回读 |
| 变体和保真 | tests/fixtures/workspace 下 percona、mariadb、tidb、polardb_sim、age_graph、hbase_workspace 通过。tests/fidelity/check-pairs.sh 覆盖 CSV、Parquet、MongoDB、Redis、Qdrant、Elasticsearch、OpenSearch 和恢复负例。SQL 变体与类型探针在提取 PostgreSQL 常量前运行，该次制品与最终隔离制品的应用类差异限于三个 PostgreSQL 回执类，后者已单独双路径复验 |
| 消息 | tests/fidelity/broker/check.sh 的 8 种默认产品均通过，含 Artemis ANYCAST 与 MULTICAST、Classic 事务重投、RocketMQ 队列顺序、EMQX 重连、NATS、Redis Streams、RabbitMQ Queue 与 Stream 回读。kafka.py 验证目录、位点、授权与回执。rabbit-stream-source-native.py --tls 验证私有 CA、Broker 和 Controller 重启以及拒绝替换流。workspace-stream-browser.py 验证租户浏览器发布与独立回读 |
| 发布辅助 | workspace-fixture-guards、release-inventory-test、workspace-release-audit-test、prepare-release-documents-test 分别通过 13、9、5、6 项。未操作正式发布清单或更新证据等级 |
| 测试可靠性 | 首次完整构建 1,504 项中 40 项按条件跳过，其余通过。提取回执定义后复跑发现 TaskRoleGrantsTest 调参偶遇调度占用的 409 TASK_BUSY。仅该成功路径用原 request ID 和原版本有界重试，其他错误立即失败，保留重复提交、冲突、撤权和未提前启动断言。修复后单独连续执行该类 5 次共 40 项通过。一次重跑遗漏 java.io.tmpdir，证据目录安全检查按预期拒绝符号链接父目录，已停止该轮并用指定物理目录重新构建 |
| 交付边界 | 验收覆盖仓库治理和受影响路径。无全产品重新认证、生产停写、现场迁移或发布操作。未改旧日志和未确认消息。回退代码时同时撤销共用方法、对应调用方与夹具，保留其他本地修改。个人 TODO 已有 7 处行尾空白，未跟踪的 connector-extension-prompt-draft.md 引用缺失的表格，均不纳入本批交付检查 |

### 终验结果

- 最后一次全量运行中，RatisRoutedCommandsTest 在节点停止后立刻请求历史指标，5 秒 HTTP 超时早于 10 秒租约到期。测试改为在租约加原等待预算内观察到指定节点 STOPPED 或 STALE 后，再严格断言 503、WORKSPACE_METRICS_NODE_UNAVAILABLE 及其余节点正常。原等待工具的默认时限仍为 8 秒，生产 API 和路由未改。
- 全量运行执行到 1,498 项，只有上面的路由测试超时。修正夹具后，以相同生产源码执行 Maven verify，重跑 RatisRoutedCommandsTest、PlatformTest、TaskRoleGrantsTest 共 41 项，另补跑后续 CSV 模块 CsvFormatTest、MountedCsvTest 6 项。按测试类与方法覆盖旧报告，最终 1,504 项中 1,464 项通过、40 项条件跳过、0 失败、0 错误。与首轮的 1,504 个标识及跳过条件完全一致。此处汇总全量和补跑结果，未把多次运行相加。
- 跳过项由显式集成开关和专用连接控制，包括消息、管道、MySQL、ClickHouse、故障注入、租户 PostgreSQL、工作区端口和多库场景。未设置现场环境变量以绕过这些前提。独立容器结果另列。
- 最终构建 SHA-256 为 `2041a5509678ec6eeaa4c6c2bee8c42e00f4a3a3010d24a2668b82bf04ca85fc`。解包后 35,487 个应用类及资源、控制台、服务注册和产品元数据文件与实际隔离测试包逐字节一致。两包差异仅在 44 个 Maven pom.properties 的注释，去除注释后内容相同。部署刷新脚本的 11 项参数及回退测试通过。
- 交付范围通过 tests/sdd-check.py、双语 39 项对应关系、git diff --check 及敏感信息差异复查。未改动现场配置和用户草稿。

Final result across the full run and targeted reruns, deduplicated by class and test name, was 1,464 passed and 40 conditionally skipped. All 536 UI tests passed. The three-voter upgrade and rollback preserved live replication progress in the isolated fixture.
