# RM-SDD-024 · 控制台、非 SQL 连接器与交付复核

2026-12-30。沿用[基线](baseline.json)的计量范围、[首轮记录](verification.md)和原验收条件。未更新运行环境、业务表、授权、归档或复制位点。本文中的启动和写入仅针对临时实例。

## 本轮差异与回退

生产清单从首轮的 `f8515fd72dd73cab52a7dacd8eaf5c6884fed8901146021594691d90b3742ebf` 变为 `99995ff0bd3c48283019a44fa1c1389389ae5fa25e4ffe88c937aed2dccbd86c`。按[计划](plan.md)计量，以下增减均相对首轮工作树。

| 范围 | 修改文件 | 增加 LF | 删除 LF | 非空行净变化 | 字节净变化 |
|---|---:|---:|---:|---:|---:|
| connector-api | 2 | 26 | 1 | +22 | +1,527 |
| connectors | 12 | 14 | 66 | −52 | −3,344 |
| 控制台 | 2 | 52 | 55 | −8 | −2,648 |
| 生产合计 | 16 | 92 | 122 | −38 | −4,465 |
| 测试另计 | 2 | 39 | 0 | +37 | +2,653 |

累计相对 024 起点，49 个生产文件有差异，+307 / −481，生产文件共 1,215 个、216,975 LF、199,653 非空行、12,803,330 字节。净减 174 LF、171 非空行和 9,363 字节。八行重复窗口从 160 种降至 128 种，现为 47 组。未删整文件、公开类型、服务注册或配置开关。新增测试累计 109 行，不计入生产删减。

回退按本轮前的源码副本同步恢复控制台、接口和调用方，重新构建并比对。新插件需要同批提供的 API 方法，回退须连同依赖这些方法的外置插件一起进行。存储结构没有变化。既有备份、离线任务及外置版本的调查仍归 CR-02，不能凭本次隔离试验退役旧格式。

## CR-11 · 控制台状态与资源

- 从 index.html 的 script、模块链接和 /t/{tenant}/tasks 深链追到 app.js。activate 比对模块请求号、会话代次和租户页面，加载失败清除缓存以便重试。RivomeshWorkspaceViews 按产品延迟装载，保留工作区、草稿和 JSON 查看器的入口。forgetSession 负责中止请求及清除会话，pollConsole 在实时通道不可用时继续轮询。connections.js 的 pageGeneration 和观察器取消保护离开页面后到达的响应，不能由隐藏视图代替。
- sql-workspace.js 将消息定位、数据库授权、单元格查看的弹窗布局、关闭和解绑统一为 showCellDialog。保留各自的表单、角色检查、aria-label 或 aria-labelledby，以及旧弹窗关闭时对当前弹窗的身份核对。目录刷新、隐藏与注销共用清理步骤。仅隐藏时仍保留浏览器实例，注销才清空草稿和收藏。历史记录仍使用独立请求号，迟到的成功或失败不得覆盖新上下文。
- draftScope 统一绑定和恢复时的六元键，顺序仍为连接、修订、角色、原生读版本、库、执行器。恢复刷新时仍清空参数。移除 app.js 中 32 次被覆盖的词条赋值，保留最终赋值及各产品注入顺序。使用原控制台测试装载器对照修改前后两种语言各 4,345 个词条和首屏文本，逐项相等。按码点统计长度的 for-of 循环保留，直接改为字符串 length 会把扩展字符计作两个。
- 对照 ConsoleServer 资源映射、目录数据和动态加载路径，所有跟踪的顶层脚本及样式均有消费者。222 个目录 PNG 中 221 个文件名出现于目录数据。NebulaGraph 同图同时经公开目录 URL 和独立插件资源提供，后者不随最小包发布，保留两个路径及署名。未删除外部 API。
- 在隔离副本执行 `npm --prefix tests/ui ci --offline` 和 `npm --prefix tests/ui test`，536 项通过，零跳过。原有租户测试新增历史后退、前进、再次后退，逐次核对当前租户及任务列表。覆盖重复打开、连接与数据库切换、撤权、乱序查询、跨标签草稿、注销及弹窗。Chrome 159 运行 tests/ui 的 browser-layout、browser-workspace-accessibility、browser-fidelity、browser-key-value 四个脚本，全部通过，含 12 组角色、语言、主题和键盘检查。核对前端测试包和最终包中 console 下 328 个文件的路径与字节，完全相同。
- 本项只计上表控制台和 9 行 UI 测试。回退两个脚本须同批替换，外部扩展运行环境未做现场切换。

## CR-14 · 构建与部署

- 使用 JBR 21，隔离目录运行 `./build/maven -B -o -s build/settings.xml`，分别附加 maven-dependency-plugin 3.8.1 的 tree 和 maven-help-plugin 3.5.1 的 effective-pom。62 个有效 POM 共 214 项直接声明，compile 167、provided 23、test 21、runtime 3。同模块内按组、制品、类型和分类器核对，没有重复坐标。
- 对照 ProductReactor 生成的 bundle、standard 和 support，42 项由装配模块引入。其余声明用编译产物类名与依赖 JAR 或模块类目录交叉查找，132 项命中，另 40 项逐类检查。类名匹配仅用于选择复核对象。JUnit 聚合包由测试引擎消费，OracleSourceProbe 直接使用 YAMLFactory。StarRocks 通过驱动名称打开 MySQL，GBase8c 反射加载并与 PostgreSQL、Gauss 驱动同进程验证。DM、Db2、Kingbase、Gauss 与控制库驱动也依赖运行时装载。Ratis 指标和日志实现由运行时选择，不能只保留接口。
- Artemis 的 Johnzon、日志和 BeanUtils 参与重定位，Classic 和 Pulsar 有各自的日志依赖。NebulaGraph 显式排除了客户端的传递依赖，保留 Guava 和日志 API。HiveTransport 按摘要提取并单独加载 Hive JDBC 4.0.1，IBM MQ 的外置客户端由 Class.forName 探测。AssembleConnectorCatalog 负责合并向导与服务资源。Dockerfile 的制品、平台配置、资格矩阵和数据目录由 Java 入口、BuildQualification 和控制器读取。托管 CA、Db2 SDK 套接字和文件根目录均有独立消费者。未发现可以安全移除的依赖、许可文件、挂载或参数，本项代码增删为零。
- 三种制品都通过 `python3 tests/verify-artifact.py`。完整包检查项目 LICENSE、NOTICE、Gauss 和 GBase 授权资源、Hive SDK 摘要和隔离客户端。普通外置使用 `-Drivomesh.products.external=true` 与 `--product-profile external`。最小包使用 `-Drivomesh.products.include=none -Drivomesh.localStorage.external=true -Drivomesh.messageRecovery.external=true -Drivomesh.control.pgjdbc.external=true` 与 `--jdbc-profile external-vendor-jdbc --product-profile minimal`。两者均用 `-pl :rivomesh-app -am -Dmaven.test.skip=true package` 独立生成。
- `tests/release-inventory-test.py` 9 项通过。完整包运行 workspace-extension-install.py，未安装、TABLE、JSON 和移除后的 NONE 均通过。普通外置核心运行 message-source-external.py，只附带 Redis、PostgreSQL 对应模块及依赖。隔离 Redis 7.4.2 与 PostgreSQL 17.12 上移除插件后 CLI 和 Worker 均报告 MESSAGE_SOURCE_PROVIDER_NOT_INSTALLED，重新安装后序号 1 续到 2，核心摘要未变。
- 以完整包作为 application 构建上下文，只构建 development 临时标签，运行 `python3 tests/deployment-check.py --image <临时标签>`。Helm、原生清单一致性、RBAC、Secret 引用、无效参数拒绝、非 root 启动、健康、鉴权、UI、重复执行及卷重启均通过。临时标签已删除。未连接外部 Kubernetes 集群，未更换开发服务。

| 制品 | SHA-256 |
|---|---|
| 完整 | `4975184da509936009a69ee835b701d2b8d4dcac71308d359f1c8ca4027ebb1c` |
| 普通外置 | `35a6d38507198086006ec26fc2574546fa6964c420e2a6d8543df9b2f27e10f1` |
| 最小 | `01ff116e3c69b9ca60bac63350062bc1ba6f551188a9f90cd4a125d00ae7f92f` |

## CR-10 · 非 SQL、文件与跨产品路径

位置均为 baseline.json 的八行窗口起点，区间按列逐项配对。首轮已计入 C57，本轮接口和连接器合计 +40 / −67 LF，另增 30 行 Java 测试。

| 窗口及位置 | 处理与保留边界 |
|---|---|
| C55 ApacheAgeSnapshotProvider 20、NebulaProvider 10 | 统一到 NativeSnapshotProvider.Profile.describeJsonPair。两个图产品仍返回 graph。HBase、Qdrant、OpenSearch 也移除重复判定，分别传 cells、point、index。Elasticsearch 继承搜索实现，仍由当前产品的 profile 决定身份。产品、版本、资源、方言、拓扑或修订任一不符仍拒绝。 |
| C56 ApacheAgeSnapshotProvider 202–204、218 与 QdrantSnapshotProvider 138–140、146 | 两处 validateChanges 仍先校验各自的源端，再调用 SourceSettings.requireSingleChangeScope。一个命名空间允许隐式表，多个选择仍报 CATALOG_CHANGE_TABLE_REQUIRED。搜索要求显式选择一个索引，不套用隐式表规则。保留各自 openChanges 和协议声明，AGE 还有独立逻辑复制工厂，Qdrant 从记录名派生点 UUID。 |
| C57 MongoTargetProvider、RedisTargetProvider 各 11–12 | 沿用首轮 StatefulTargetProvider.validateSnapshotTask 和 768 组准入对照。Mongo 文档与 Redis 键空间读写及删除语义仍在产品实现，复测两条通路。 |
| C58 OpenSearchSnapshotSource 145–148 与 QdrantSnapshotSource 143–146 | 保留 position 和 close 的短委托。搜索需删除远端 scroll 并保留中断标志，向量使用 offset，须拒绝重复偏移和空页带下一页。复用动态重算身份的 CatalogSnapshotAdapter 会改变既有基准和索引或集合变更错误。 |
| C59 ParquetSnapshotSink 42、81–83、94 与 QdrantSnapshotSink 49、102–104、115 | 提取 PublicationStore.loadOrBeginSnapshot，保留产品的分片和清单不匹配错误、批次发布及访问器。文件路径使用 SnapshotFileProvider.SinkSettings，需检查符号链接和字节限制。向量路径使用 NativeSnapshotProvider.SinkSettings，检查已有远端回执和点哈希。 |
| C60 PgSlotSource 188–191 与 AgeLogicalSource 227–230 | 保留取消、唤醒、中断及限时等待的协议所有权。前者依据帧与下限消费，拒绝不支持的记录。后者依据 pgoutput 的确认位置和推进校验发布与历史。统一关闭循环不足以替代两者的确认顺序。 |
| C61 StarRocksSnapshotSink 104 与 OpenSearchSnapshotSink 48 | 两者共用上述断点读取。保留短访问器和独立校验。StarRocks 使用 SQL 和既有回执的 key，搜索按集群、索引 UUID 与回执 hash 核对。 |

统一的断点方法只在首次读取为空时发起 begin 并复读。CSV、Parquet、Qdrant、OpenSearch（含 Elasticsearch）、StarRocks、AGE、NebulaGraph 的七处重复代码已删除。HBase 即使首次命中也会复读，消息端有独立确认顺序，均保留。回退时按本文开头约定恢复接口与产品，不改断点。

- 比较 Java 改动前完整包 `970b221e052ce0c4bb2a880333b48fbd2949496c5d7448cc12a5bb6a53278025` 和本轮最终完整包。隔离探针逐一比较六个产品各 64 组配对、两个产品各 24 组变更选择，输出完全相同。用代理存储调用真实 ParquetSnapshotSink，核对命中、缺失、过期、错表、租约失效、创建失败、复读失败、错分片和错快照九种场景，方法顺序和错误码相同。用 javap -protected -s 对照 36 个类型，原 449 个签名全部保留，新增上述三项。
- 增加 FidelityProviderTest 的配对及隐式表边界测试。合并配对和范围校验后运行 Maven 离线 verify，1,468 项通过，40 项跳过。合并断点读取后在新目录运行同一命令，追加 `-DforkCount=3 '-Dtest=*Snapshot*,*Fidelity*,*Publication*,*Target*,*Source*,*Sink*,*Manifest*,*File*,*Replay*,*Connector*,*Ledger*,*Journal*,*Native*,*Dispatch*' -Dsurefire.failIfNoSpecifiedTests=false`，262 项通过，4 项跳过。两次均无失败，不累计。
- 最终完整包运行 tests/fidelity/check-pairs.sh，CSV、Parquet、MongoDB、Redis 变更流与 PSYNC、DB0 和 DB1、Qdrant、Elasticsearch、OpenSearch 通过。运行 tests/fidelity/routes 下的 age.sh、nebula.sh，图投影拒绝、变更流、逻辑复制、自环、平行边与依赖删除通过。cells.py --readback 早期并发试跑扫描超时，最终包单独按原超时运行，快照、追加、精确删除、WAL 写入、区域漂移拒绝、范围与列族删除均通过。
- 另在隔离 OpenSearch 2.19.3 和 Elasticsearch 8.17.4 各装载 17 条，读 16 条后清除 scroll，下一页按产品返回 OBJECT_UNAVAILABLE，重新打开读全 17 条。此专项使用合并断点前的构建，对照最终包的搜索源与 HTTP 相关 8 个类文件，字节一致。未用该测试推断其他服务版本已验证。
- tests/starrocks-native.py 用上述两份完整包及本轮 StarRocks 模块，在 3.5.8 实例上通过 H2、PostgreSQL 两种日志的旧回执续跑及工作区检查。首次 Docker 文件系统剩余 4 GB，FE 元数据目录要求至少 5 GB，服务未启动。复跑仅给临时实例的 fe/meta、be/storage 分别挂载上限 8 GiB 的 tmpfs，未修改测试或数据库检查。此项验证进程切换时的回执续用，未验证内存盘跨容器持久化。
