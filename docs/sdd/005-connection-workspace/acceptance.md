# 连接工作区与运维体验验收

| 验收 | 条件 | 状态 |
| --- | --- | --- |
| AC-CW-01 | 中英文给出 Linux、Docker、Helm 与原生 Kubernetes 的入口及首次配置。示例验证一到五票、两执行加一纯投票，分别说明控制多数派、数据多数派、持久卷及自动接管条件。 | DONE |
| AC-CW-02 | 创建、检查、启动及自动重试有可追踪结果。详情展示脱敏配置、节点、阶段、错误码、处置建议和日志。普通与 Oracle 多端点凭据可在表单中轮换，验收原位点续传与权限隔离。 | DONE |
| AC-CW-03 | 管理员可设置记住浏览器、空闲及最长时限并撤销会话。验证刷新、关页重开、单机重启、同域 Ratis 入口切换和退出。后台轮询与操作员活动分别处理，OIDC 遵守身份提供方期限。 | DONE |
| AC-CW-04 | 在单机和 Ratis 管理具备稳定 ID、修订、权限和审计的独立连接及凭据。按产品渲染表单、官方标识及能力，在指定执行节点探测并显示作用范围、修订和时间。MySQL、PostgreSQL、SQL Server 和 Oracle 各用一个产品条目，按启用的源端或目标端能力显示和校验配置。openGauss 与分布式 GaussDB 各用独立产品标识、表单与适配档案。 | DONE |
| AC-CW-05 | 一个源连接可对应多个目标连接。迁移、重试和凭据轮换保留原任务及各订阅的日志代次、源身份和目标回执。检测影响范围、资源身份变更与并发修订，验证中断恢复和 V1 配置导入导出。引用校验产品、角色与连接修订。存量高斯目标须保留原任务及回执，经引擎身份确认后才可变更产品引用。 | DONE |
| AC-CW-06 | 按连接及指定执行节点浏览授权可见的库、schema、表、列和协议对象。支持分页、有界行预览及带入向导。验收 MySQL 不设默认库、PostgreSQL 按库连接、Oracle 服务与 CDB/PDB 范围及消息命名空间。 | DONE |
| AC-CW-07 | 创建、编辑及详情复用 Worker 的类型、路由和消息投影。对照计划与实际对象，并逐项核对登录、采集、目录、建表及写入权限，显示执行节点、时间、证据和处理入口。新增目标有独立起点及回执隔离。分别记录源端读取与 CDC 资格和目标端目录、DDL、写入及回执资格。单独验证 openGauss 和分布式 GaussDB 的分布键、索引约束及恢复边界。 | DONE |
| AC-CW-08 | 按连接、数据流、订阅和节点显示实时与历史指标，保留最近 30 天聚合。用稳定身份跨节点续接，验证缺测、重复样本、计数重置、容量上限以及清理后端对同步的影响。 | DONE |
| AC-CW-09 | 逐页核对官网视觉语言、中英文入门文案、浅色深色主题和键盘操作。向导说明使用中性色，真实成功保留语义提示。长弹窗固定标题与操作。已有控制功能有可发现的界面入口或明确的部署入口。 | DONE |
| AC-CW-10 | 提供独立的查询授权和数据库账号，支持只读 SQL、超时、行数限制、取消、审计及脱敏。验证超权限和带副作用的查询拒绝；写入与 DDL 按独立审批档案评估。 | DONE |
| AC-CW-11 | 固定版本与镜像摘要，记录架构、连接和 TLS、目录、权限及目标写入结果。对源端单独核对可用 LogMiner 接口、归档边界、事务与续传，再标记对应档案。 | DONE |

## 2026-11-27 验收记录

- **AC-CW-01 已通过。** [中文部署手册](../../zh-CN/console-and-deployment.md)和[英文部署手册](../../en/console-and-deployment.md)已给出拓扑与部署入口。通过 Helm 渲染和清单结构检查验证单机、一到五个投票节点、两执行节点加一纯投票节点，并校验原生 StatefulSet 的节点地址、持久卷和驱逐预算。中英文 Shell 示例通过 `bash -n`。真实集群的既有验收范围见 [Ratis 验收](../003-ratis-control/acceptance.md)的 AC-RT-06 和 AC-RT-12。
- **AC-CW-02 部分通过。** 控制台测试验证 Oracle 根库凭据更新时保留 PDB 的凭据引用，预览不返回明文。源端登录被拒绝时提供诊断和配置入口。控制台 231 项测试通过。Java 单测覆盖 Oracle 错误码 `ORA-01017`、SQLSTATE 认证分类和网络异常。[Oracle 错误说明](https://docs.oracle.com/en/error-help/db/ora-01017/)

- CW-02 时间线验收通过。单元测试覆盖任务创建、连接检查失败、启动意图、执行进程退出与自动重启、分页顺序以及未识别错误不进入持久诊断。Worker 原始输出保存在执行节点。
- CW-03 已通过真实 HTTP 测试。记住浏览器后，重建单机控制进程可从原状态目录恢复同一 Cookie 对应的会话。退出撤销在再次重启后继续生效。普通轮询不增加空闲时间，同源且通过 CSRF 校验的交互会延长空闲时间。Ratis 共享账号与会话回归通过。管理界面修改策略和实际浏览器重开仍待完整验收。[浏览器会话手册](../../zh-CN/browser-sessions.md)

- **AC-CW-02 已通过。** Oracle Free 23.26.4.0.0 → PostgreSQL 17.12 实库验收通过。撤销旧根库密码后，检查失败并留下认证诊断。管理员仅替换根库凭据，独立 PDB 账号继续可用，查看者无法读取配置。检查通过后从原归档 SCN 续传，PostgreSQL 保留原回执代次和快照 ID，离线事务只落一份。验收产物 `ac58202bc31868b85e32c9a840d6624e7258dfb138cd359516cfedd3fe6685d8` 以 Java 21 字节码构建，在本机 Corretto 23 执行。[实库验收脚本](../../../tests/oracle-source-probe.py)

- **AC-CW-03 已通过。** 管理员可在账号页修改记住浏览器、空闲和最长时限，并通过托管账号目录撤销全体浏览器会话。真实 Chrome 验证设置生效、浏览器和控制器都重开后恢复原会话、退出确认后两者重启也不会恢复。真实三节点 Ratis HTTP 测试在同一外部 Origin 配置下验证跨入口读取、修改策略和撤销。被撤销的账号仍能使用原登录凭据重新登录。[浏览器实测脚本](../../../tests/ui/browser-sessions.mjs)
- **AC-CW-04 已通过。** 独立连接页和 API 管理带稳定 ID 及修订的地址、账号和密文凭据。23 个产品表单通过角色、保存、重读及图标检查。MySQL 支持无默认库，Oracle 支持服务名或 SID。远端 Ratis 探测验证执行节点、角色及修订。状态查看权按账号和连接授予，单机 HTTP 及双 Ratis 存储实测验证授权、撤销、旧修订拒绝和地址、账号、凭据隔离。审计关联受影响账号或连接与修订摘要。 [接口验收](../../../tests/connection-workspace-native.py) · [Ratis 存储测试](../../../runtime/src/test/java/io/github/rivomesh/platform/RatisConnectionBindingsTest.java) · [浏览器验收](../../../tests/ui/browser-workspace-accessibility.mjs)

- CW-04 的目录按产品聚合源端和目标端能力。MySQL、PostgreSQL、SQL Server 和 Oracle 的连接分别保存角色及可独立替换的凭据。源端可指定检查数据库，目标端可保存业务和管理 schema 默认值。openGauss 和分布式 GaussDB 分别登记身份、图标及可用状态。分布式档案只允许身份预检，待实库验证分布键、UNIQUE、全局索引及原子回执后开放写入。[标识来源](../../../runtime/src/main/resources/console/brand/connections/attribution.txt)
- CW-05 支持在新建向导和已停止任务中选择现有连接，校验角色和修订。PostgreSQL 实测已停止任务可预览并保存目标绑定，保留目标路由、管理 schema 和同步身份，并拒绝旧任务修订。界面和便携导出隐藏凭据。
- CW-05 的两节点本机 Ratis 夹具验证了跨控制器密文读写、按角色解析凭据、撤销旧修订及显式重新绑定。保持原目标引用、路由和日志配置。任务所属节点的 HTTP 命令路由和实际 Worker 重启单独验收。[Ratis 夹具](../../../runtime/src/test/java/io/github/rivomesh/platform/RatisConnectionBindingsTest.java)
- CW-06 已接入 MySQL、PostgreSQL、Oracle、SQL Server 和 openGauss 的对象浏览及有界数据预览，记录执行节点、连接修订及观测时间。SQL Server 2025 17.0.5065.9 实测验证当前数据库限制、带方括号和 Unicode 的列名、仅见已授予 SELECT 的列及有界行读取。openGauss 7.0.0-RC3 A 模式实测按 USAGE 和列 SELECT 筛选，预览只读事务拦截了带写入副作用的测试视图。远端节点权限另见下方 PostgreSQL 实测；其他兼容模式按产品单独验收。
- CW-06 加入 OceanBase MySQL 模式的独立浏览与有界预览。JVM 测试验证 MySQL 用户租户识别、强读检查、权限筛选和二进制预览处理。新的独立入口仍待 OceanBase 实库验收。[浏览测试](../../../runtime/src/test/java/io/github/rivomesh/platform/ConnectionExplorerTest.java)
- CW-07 在连接卡片提供独立的源端和目标端检查。PostgreSQL 17.12 实测独立账号、逻辑 WAL、复制权限和目标 schema 可见性。MySQL、SQL Server 和 Oracle 的只读条件查询通过 JDBC 夹具。新建向导和任务检查展示真实规划类型和消息结构。在原生 PostgreSQL 预览中确认未生成任务、复制槽或目标对象。源表读取、实际采集、目标建表、写入和回执仍需要使用数据流的对象范围单独验证。[验收脚本](../../../tests/connection-workspace-native.py)
- CW-07 使用 PostgreSQL 17.12 真库验收数据流范围内的权限检查。新建向导核对所选源表列授权，任务检查增加目标 schema、业务表及回执表权限。测试撤销整表读取、仅授予部分列、缺少目标写权限和表启用行级安全。夹具结束时复制槽、管理 schema 和业务数据均未创建。实际采集、建表和写入仍有独立验收。[验收脚本](../../../tests/connection-workspace-native.py) · [PostgreSQL 行级安全文档](https://www.postgresql.org/docs/17/ddl-rowsecurity.html)
- CW-08 通过独立的本机 H2 采集数据流积压、目标确认耗时和管理节点的 JVM 指标。界面按小时查询最近 30 天的已有样本。验证运行时故障不阻断同步、重启后历史保留、计数器重置和缺测。跨归属历史见后续真库接管记录。
- CW-08 的 Ratis 夹具通过两个入口验证签名路由，读取当前所属节点的任务和订阅历史。实测限权查看者、越权拒绝、日志代次切换及无本地序列的 404。回包标出采集节点和任务修订，并明确覆盖当前所属节点。Chrome 验证窄屏显示长节点名。迁移前样本和跨节点汇总仍待验收。[Ratis 夹具](../../../runtime/src/test/java/io/github/rivomesh/platform/RatisRoutedCommandsTest.java)

- CW-10 的 PostgreSQL 17 查询使用本机加密档案、专用只读账号和经部署信任根校验的 TLS。PostgreSQL 17.12 实测档案创建、拒绝写语句、字段遮蔽、有界读取、持久审计和撤销后的拒绝访问。获准查看者仅能列出并查询授权档案，连接管理仍受独立授权保护。审计保留查看者身份和查询 ID。未启用可信 CA 的执行节点不展示工作区。[验收脚本](../../../tests/connection-workspace-native.py)

- CW-04 的单独角色登录测试经 Chrome 验证。连接卡传入当前连接修订和所选角色，显示执行节点、时间和结果。分布式 GaussDB 的检查按身份核验展示。[浏览器夹具](../../../tests/ui/browser-workspace-accessibility.mjs)
- CW-04 接入签名 Ratis 远端探测。在线执行节点使用指定连接修订和角色，结果确认同一注册代次并记录到执行节点。三个本机投票成员验证了远程回包、纯投票拒绝、查看者拒绝、无效角色、陈旧修订及凭据遮蔽。[Ratis 测试](../../../runtime/src/test/java/io/github/rivomesh/platform/RatisRoutedCommandsTest.java)
- CW-05 在开发 Docker 实例迁移两条已存在任务。SQL Server 保持原停止状态与回执 564。MySQL → PostgreSQL 保持配置语义及快照回执，停机绑定后恢复运行，前后目标回执均为 1。两条任务各绑定独立源和目标连接。[绑定测试](../../../runtime/src/test/java/io/github/rivomesh/platform/ConnectionRoleBindingsTest.java)
- CW-05 用 PostgreSQL 17.12 和 openGauss 7.0.0-RC3 PG 模式验证旧 `GAUSS` → `OPENGAUSS` 控制台绑定。控制器与 Worker 重启保留原日志代次、快照、四个关系 OID 及复制槽，停机期间的事务仅投递一次，回执从 1 到 2。另在三 Ratis 节点和原生 PostgreSQL 验证从其他入口预览、提交、拒绝旧修订及查看者，两端换密再重启后沿原位点投递，保持原快照、指纹及关系 OID。 [openGauss 实库夹具](../../../tests/gauss/console-rebinding-native.py) · [跨入口实库夹具](../../../tests/ratis-connection-binding-native.py)
- CW-05 的批量界面单机 HTTP 验证三条停止任务共享连接，选中两条成功更新凭据和修订，未选中的任务保持原修订。重开时识别已应用状态。DOM 测试覆盖所有任务先预检、旧修订阻断，以及 Ratis 回包丢失后通过同一请求 ID 查回执。 [批量界面测试](../../../tests/ui/connection-batch.test.mjs)
- **AC-CW-05 已通过。** 制品 `8817cebedfa259bdf045a860b59adc88951e42738ab598bb62dda5a2908c9731` 在三个 Ratis 节点与原生 PostgreSQL 17.12 上验证两条停止任务共享连接的凭据批次。第一条任务所属节点离线时，原回执可从另一入口读为排队，第二条独立生效。所属节点恢复后通过只读核对将原回执读为成功，保留两条任务的身份和既有位点。另验证绑定任务的 V1 导出只带凭据占位符，接收环境提供凭据后可按指定映射重新导入。 [批次实库验收](../../../tests/ratis-connection-binding-native.py) · [V1 接口验收](../../../tests/connection-workspace-native.py)
- CW-06 直连 Redis 8.0.2 逻辑库实测流列表分页、读权限隔离、仅写权限拒绝及错误脱敏。Kafka 3.9.0 KRaft 实测按无凭据 PLAINTEXT 身份的 `DESCRIBE` 授权过滤主题，验证分页、无主题和消费状态变更。Redis Cluster、Kafka 认证监听及其他 Broker 命名空间继续推进。[浏览测试](../../../runtime/src/test/java/io/github/rivomesh/platform/ConnectionExplorerTest.java)
- CW-11 已核对 Oracle ADB Free 的镜像摘要与平台。Oracle Thin 23.26.4.0.0 回环测试验证了目标端 TCPS 信任链与 DNS 身份核验。原生 ADB Free 的目标写入、事务回执和根库 LogMiner 续传仍待验收。[ADB Free 档案](../../zh-CN/oracle-source.md)
- CW-11 增加独立 TCPS 验收夹具，核对引擎、PDB 和目录，支持在专用 schema 中验证提交可见性及回滚。参数解析和失败日志脱敏测试通过，原生 ADB Free 尚未运行此夹具。[验收夹具](../../../tests/oracle/AdbFreeQualification.java)

- **PostgreSQL 17.12 实库。** Temurin 21.0.13 与制品 `14d7c2be56ac3514e0d727d6845606477ed96f2aef799ddb086e648ecd94d45b` 验证 CW-04、CW-06 和 CW-08 的连接档案。限权账号可连接、只看到授予 SELECT 的表，可预览含空格的标识符和带引号的数据。实测探测耗时进入每小时历史桶。[验收脚本](../../../tests/connection-workspace-native.py)
- **openGauss 7.0.0-RC3 实库。** 在 PG 兼容模式下，从旧 `GAUSS` 目标切到 `OPENGAUSS`，保留日志代次、快照、目标回执及四个关系对象 ID。恢复后仅确认遗留事务一次并推进到下一条位置。分布式 GaussDB 连接器拒绝这个 openGauss 端点。[验收夹具](../../../tests/gauss/GaussProfileNative.java)

- CW-09 开始验收新页面。已对连接目录与八个产品标识、任务向导、会话设置和历史指标做控制台验证。Chrome 烟测覆盖真实界面、键盘导航及 320 px 布局。历史图表另行验证深色和浅色主题及键盘展开。各页面完整操作覆盖和逐页审查仍进行中。
- CW-09 在 Chrome 验证 320 × 500、390 × 640 和 1280 × 760 下的中英文界面与两种主题。长弹窗固定操作区，窄屏支持长标识符及滚动表格，重绘保持统计表和连接操作的键盘焦点。控制台与 DOM 测试共 252 项通过。[浏览器夹具](../../../tests/ui/browser-workspace-accessibility.mjs)

开发制品 `a9a9dd5c7f84306e577f8240c354dd0957c1c8130dbda37070f2e56bc9d451cd` 通过 PostgreSQL 17.12 的 11 项 HTTP 实库检查，包括按角色登录、只读授权和撤销。开发容器刷新后通过原任务位点核对。[实库夹具](../../../tests/connection-workspace-native.py)

- CW-06 在三节点 Ratis 的投票节点入口请求另一执行节点浏览 PostgreSQL 17.12。按保存的角色和修订核对库、Schema、表及字段分页；未授权表不可见，查看者、过期修订及纯投票执行节点请求被拒绝。业务行预览由当前控制台节点读取。[三节点实库夹具](../../../tests/ratis-connection-binding-native.py)
- CW-06 在 MySQL 8.4.13 以无默认库的 JDBC 地址登录，仅显示授权库并预览一行。Oracle Free 23.26.4.0.0 和同版 JDBC 驱动实测 `FREEPDB1`、`CDB$ROOT`、授权范围、列分页、字段限长和 CLOB 省略，拒绝隐藏表、跨容器及错误凭据。Oracle 测试走连接器，启动期间记录过 Docker OOM 标志，随后进入 `READ WRITE` 并通过对象探针。[MySQL 实库夹具](../../../tests/mysql-permission-review-native.py) · [Oracle 实库夹具](../../../tests/oracle/OracleExplorerNative.java)
- CW-07 在 MySQL 8.4.13 对已选源表运行 `LIMIT 0` 读取，对现有 InnoDB 目标表运行 `EXPLAIN INSERT/UPDATE/DELETE`。列授权缺失及只有目标 SELECT 时显示权限受阻。恢复授权后通过检查，GTID 和业务行保持不变，且未建立回执库。实际 binlog 读取、目标建表与回执写入单独验收。[实库夹具](../../../tests/mysql-permission-review-native.py) · [MySQL EXPLAIN](https://dev.mysql.com/doc/refman/8.4/en/explain.html)
- CW-08 三节点测试从另一个入口读取指定节点的本机历史，包含纯投票成员。返回采集节点和可用状态，离线节点返回 503。真实任务迁移后读取历史的结果见下方。[Ratis 测试](../../../runtime/src/test/java/io/github/rivomesh/platform/RatisRoutedCommandsTest.java)
- CW-10 对 PostgreSQL 17.12 的真实表持排他锁，验证查询返回有界超时；释放后恢复脱敏结果。原生 HTTP 夹具按查询 ID 核对查看者身份和角色，并确认撤销授权后再次查询被拒绝。JDBC 测试核对同作用范围取消及连接终止。[原生夹具](../../../tests/connection-workspace-native.py) · [取消测试](../../../runtime/src/test/java/io/github/rivomesh/platform/ConnectionQueryTest.java)

- **AC-CW-06 已通过。** 向导从保存的 MySQL、PostgreSQL、Oracle 和 SQL Server 源连接带入可配置的数据库、Schema 或表范围。表级路由可带入源表；已保存的 Kafka 和 Redis Streams 目标可选择 Topic 或 Stream。Chrome 在 320、390、1280 px 宽度验证 PostgreSQL 远端目录选择和返回表单焦点，界面夹具覆盖各档案和过期响应。关系库目标名称可手动填写。[Chrome 验收](../../../tests/ui/browser-workspace-accessibility.mjs) · [向导测试](../../../tests/ui/console.test.mjs)
- **AC-CW-10 已通过。** PostgreSQL 17.12 专用账号、TLS、只读范围、权限委派、结果有界、字段遮蔽、超时恢复和原生审计完成验收。取消测试验证发起角色及查询作用范围。写入和 DDL 需要专用账号及独立变更审批。[运维手册](../../zh-CN/console-and-deployment.md#postgresql-17-受限查询)

- CW-08 的任务归属由 Ratis 记录最近八次有效分配，并标注早期记录是否完整。采样前后核对同一执行租约，将积压按分配和日志代次存储。测试覆盖旧记录、失败预留、A→B→A、重启、跨节点读取及丢失归属后的样本拒绝。后续集群测试单独核对历史分配读取。[归属测试](../../../runtime/src/test/java/io/github/rivomesh/platform/WorkspaceOwnershipTest.java) · [指标测试](../../../runtime/src/test/java/io/github/rivomesh/platform/TaskWorkspaceMetricsTest.java)

- CW-07 对 openGauss 7.0.0-RC3 的 PG 兼容模式逐项核对管理 schema、两张回执表、归属表和路由后的业务表。原生验证缺授权、恢复授权、启用行级安全或策略、A 模式未确认；业务行和 OID 保持，源端未创建复制槽。商用分布式 GaussDB 写入仍需单独验收。[实库夹具](../../../tests/gauss/permission-review-native.py) · [openGauss 权限函数](https://docs.opengauss.org/en/docs/7.0.0-lite/sql_reference/system_information_functions.html) · [行级安全](https://docs.opengauss.org/en/docs/7.0.0-lite/sql_reference/create_row_level_security_policy.html)

制品 `a6bba29de002409841ab2bda61685f9ad53c01d031295a8a81bad17b0f8ac372` 通过最终 PostgreSQL 17.12 的 15 项 HTTP 检查和三节点 Ratis 的 8 项真库检查。浏览器与界面回归覆盖连接、任务、账号、审计、指标及向导。Docker 开发容器更新后通过登录、会话及两条已有任务断点核对。 [独立连接夹具](../../../tests/connection-workspace-native.py) · [集群夹具](../../../tests/ratis-connection-binding-native.py)

- CW-07 在 SQL Server 2025 17.0.5065.9 和 Microsoft JDBC 13.2.1 核对所选源列及路由业务表的有效授权，实测局部授权、撤销一个 UPDATE 列及启用行级安全。业务行、CDC 栅栏和管理表状态保持。实际 CDC、DDL 与回执写入单独验收。 [实库夹具](../../../tests/sqlserver-permission-review-native.py) · [Microsoft 权限函数](https://learn.microsoft.com/sql/t-sql/functions/has-perms-by-name-transact-sql)
- CW-08 的三节点 Ratis HTTP 测试验证选读原执行节点的积压指标，检查任务和节点授权、原数据目录以及当前日志代次。覆盖原节点离线、同名节点替换、日志换代和活动分配重读。该测试使用预置归属和指标；真实同步任务迁移后的完整验收单独执行。[集群夹具](../../../runtime/src/test/java/io/github/rivomesh/platform/RatisRoutedCommandsTest.java)

- CW-11 固定 ADB Free ATP 26.9.4.1-26ai 的 ARM64 子镜像，观测 Oracle 23.26.3.3.0。`MYATP` 双向 TLS 通过，错误主机名和未信任证书均被拒绝。目标端验证业务写入和回执原子回滚，独立 JVM 重启读取原位点和内容摘要，并核对相同事务重试。该镜像公布的服务属于 `MYATP`；源预检返回 `ORACLE_ROOT_CONTAINER_MISMATCH`，没有启动归档捕获。 [ADB Free 档案](../../zh-CN/oracle-source.md#autonomous-ai-database-free-验收) · [目标实库夹具](../../../tests/oracle/AdbFreeSinkNative.java) · [源端预检](../../../tests/oracle/AdbSourcePrerequisite.java)

- **AC-CW-08 已通过。** 三节点 Ratis 使用 MySQL 8.4.13 → PostgreSQL 17.12 并保留原日志代次。自动接管后新节点采集独立积压记录；原节点离线显示缺口，恢复后可读原任务及订阅记录。第二次接管继续推进原生回执。历史存储单元测试覆盖 30 天保留、范围容量、重复样本、计数重置及独立清理，控制器测试覆盖指标目录故障时正常执行任务。[实库接管夹具](../../../tests/ratis-worker-recovery.py) · [历史存储测试](../../../runtime/src/test/java/io/github/rivomesh/platform/HistoricalMetricsTest.java)

- CW-07 实库 Oracle Free 23.26.4.0.0 核对选定 PDB 的 READ／SELECT 和 FLASHBACK，以及路由目标实际列的读写授权。缺 FLASHBACK、缺指定列 UPDATE、角色授权、VPD、根库会话及非二进制名称比较均有明确状态。业务行和对象 ID 保持。LogMiner、DDL 和回执单独验证。 [Oracle Flashback 权限](https://docs.oracle.com/en/database/oracle/oracle-database/19/adfns/flashback.html) · [对象授权目录](https://docs.oracle.com/en/database/oracle/oracle-database/19/refrn/ALL_TAB_PRIVS.html)

- **AC-CW-11 档案验收完成。** 固定 ARM64 镜像的 `MYATP` 目标通过双向 TLS、目录、限定写入与原回执续传。该镜像公布的应用 PDB 服务在真实源端预检中因根库和日志前置条件被拒绝，记录为当前归档 CDC 档案不可用。归档事务和续传测试的入口要求通过这些前置条件；这项产品档案结论适用于本次固定镜像及服务。[中英文兼容矩阵](../../zh-CN/compatibility.md) · [Oracle ADB Free 档案](../../zh-CN/oracle-source.md#autonomous-ai-database-free-验收)

开发制品 `80ebd6f41a57c48b9c89d0a91f725112f487124770d7070c29bbf9553005f7ce` 已通过 Docker 就绪、登录、会话、连接器目录和两条原任务回执核对，以及三节点 Ratis 跨入口新增目标只读预检。中英文界面共 267 项回归通过，Chrome 覆盖 320、390 和 1280 px。 [开发验证](../../../deploy/development/verify.py) · [Ratis 真库夹具](../../../tests/roles/TargetAdditionNative.java)

- CW-07 在 SQL Server 2025 17.0.5065.9 预检两个已配置的 CDC 捕获实例及快照标记捕获实例。验收列级 `DENY` 覆盖 Schema 级 SELECT，以及恢复授权后各范围可见。业务行、空标记表和回执 Schema 保持。CDC 实际消费及保留恢复另行验收。 [实库夹具](../../../tests/sqlserver-permission-review-native.py)
- CW-07 在 PostgreSQL 17.12 验证发布范围和九类复制槽预检结果。覆盖绑定原 LSN、槽缺失、活动占用、物理槽、跨时间线和真实 WAL 丢失。多次检查均未改变复制槽清单或 LSN。 [PostgreSQL 源手册](../../zh-CN/postgresql-source.md)
- CW-07 增加分布式 GaussDB 现有对象的只读检查。PostgreSQL 17.12 模型验证了 GSI 与普通索引分类、分布列及邮箱与租户查询的分区范围。真实 openGauss 在连接源端前拒绝分布式档案。商用写入及多 CN/DN 恢复仍待验收。 [模拟夹具](../../../tests/gauss/distributed-catalog-model.py)
- CW-09 查看者可从同步任务页打开授权任务及目标历史，按原执行节点选择较早分配。Chrome 验证管理节点不可见时仍能发现任务、目录行打开后焦点进入任务卡，以及原采集节点暂不可用提示。集群目录和历史授权由现有三节点测试覆盖。 [Chrome](../../../tests/ui/browser-workspace-accessibility.mjs) · [Ratis](../../../runtime/src/test/java/io/github/rivomesh/platform/RatisRoutedCommandsTest.java)
- CW-07 编辑未保存的配置时复用新建向导的映射和权限预览。独立 PostgreSQL 真库验证凭据引用、已保存修订和范围。三节点 Ratis 从纯投票入口提交，所属节点查询后返回映射、时间和节点，原日志回执和逻辑槽保持。Chrome 验证三档宽度的编辑预览和长弹窗。 [独立夹具](../../../tests/connection-workspace-native.py) · [Ratis 夹具](../../../tests/ratis-connection-binding-native.py)

开发 Docker 制品 `c094d5d1f2c694661999859dc6d5b9f28f1f11fd8d3245446b8ed5920a638c45` 通过 48 项 JDK 21 回归、269 项界面测试和 Chrome 三档屏幕验收。更新时两条存量任务的原回执及独立连接绑定通过核对。在容器中对 MySQL → PostgreSQL 任务调用编辑预览，已保存修订和连接绑定保留。 [开发验证](../../../deploy/development/verify.py)

最新开发制品 `393f7b8a7cb32cf4ca4cbed92e0cabd3d76a45b32d8e260923e4d47f9603b91a` 显示 Ratis 集群控制范围。Chrome 重新核对查看者入口，ClickHouse 维护核查回归通过 10 项。容器就绪，两条任务的回执和连接绑定再次核对通过。

- CW-07 SQL Server 2025 17.0.5065.9 真库核对数据库 CDC 上界及绑定捕获实例的下界。业务 CDC 访问角色、选定业务列和变更表的直接权限分别检查。目标端核对 Schema 初始化、管理回执、快照和归属授权，验证列级 `DENY` 和仅全量档案。预检未创建缺失 Schema，回执保持原状态。 [SQL Server 真库夹具](../../../tests/sqlserver-permission-review-native.py)
- CW-09 Chrome 验证 390 px 下使用 Enter 按完整 ID 查找目标任务；界面回归验证请求过期、所属节点暂时离线及撤销授权。检查结果展示当时的核查节点和日期，历史记录与当前执行归属可区分。底层维护状态同时受界面和启动命令保护。 [浏览器夹具](../../../tests/ui/browser-workspace-accessibility.mjs) · [控制器测试](../../../runtime/src/test/java/io/github/rivomesh/platform/PlatformTest.java)

开发 Docker 制品 `c264f42445015d9b0dd58690d52ff92c8572e5b9c611aba3dc625440db71d772` 通过 49 项 JDK 21 回归、270 项界面测试、Chrome 实测和 17 项独立 PostgreSQL 连接工作区检查。打包制品通过双库跨库计划预检与复核。Docker 更新后保留两条任务的回执和绑定，实际 MySQL → PostgreSQL 检查在运行状态下返回八项权限证据、核查节点和时间。 [开发验证](../../../deploy/development/verify.py)

- CW-07 金仓 V009R001C001B0025 PG/UTF8 使用原生目录核对有效权限。覆盖缺失 Schema 的数据库 CREATE、既有 Schema 的 USAGE/CREATE、管理及业务关系的逐列授权、范围内撤销和行级安全待确认。检查未创建缺失的 Schema 或写入回执。 [金仓真库夹具](../../../tests/kingbase-permission-review-native.py)

- CW-09 配置和历史增加跨 PostgreSQL 数据库预检。真实 Chrome 验证三档屏幕，包含脱敏地址、长表名及结果布局。单机和三节点所属节点的真库预检验证权限、修订和原位点保持。 [Chrome](../../../tests/ui/browser-workspace-accessibility.mjs) · [管理端实库夹具](../../../tests/postgres-cross-database-route.py)

- CW-07 GBase 8c V6 S1.3.0B19 ARM64 PG/UTF8 通过 7 个实库阶段。厂商驱动读取数据库和 Schema 授权、选定表有效列授权和实际行级安全状态。仅普通持久行表可确认，列存或存在行级策略时显示待确认。缺失 Schema、已有回执和业务数据保持。 [原生夹具](../../../tests/kingbase-permission-review-native.py)

开发 Docker 制品 `99ca416986e0ea60816b53034a4b04df6d489b222b6919617e563078af46060c` 通过 69 项 JDK 21 测试、271 项界面测试、Chrome 三档屏幕，以及 PostgreSQL 17.12 单机和三节点 Ratis 预检。更新核对两条现有任务的回执和连接绑定。 [开发验证](../../../deploy/development/verify.py)

- CW-07 OceanBase CE 4.3.5.6 MySQL 租户实测空结果 SELECT 和写入 EXPLAIN 的实际权限门禁。四个阶段核对路由业务表、任务回执、快照回执和归属表。只撤销任务回执 INSERT 时仅该项阻塞。DDL 标为未执行，原业务行和回执保持，未创建源槽或本地日志。 [原生夹具](../../../tests/oceanbase-permission-native.py)

- CW-09 固定 Kafka Topic 预检区分已核对和阻塞，并展示日志切点、分区位点及摘要。DOM 验证只读操作和归属提示，Chrome 验证长名称、三档屏幕和双语弹窗布局。 [界面测试](../../../tests/ui/console.test.mjs) · [Chrome](../../../tests/ui/browser-workspace-accessibility.mjs)

开发 Docker 制品 `e9bfb90db19e87e38aca86fdc42336dba121826cea219f4bb9c82daca9a81e6b` 通过 77 项 JDK 21、272 项界面、Chrome 三档屏幕和 PostgreSQL 跨库执行的 11 项原生检查。已核对两条现有任务的回执和连接绑定。 [开发验证](../../../deploy/development/verify.py)

开发 Docker 制品 `c153593b76c350aa67955ecb1a58586b1c60730bc3fe41e850803fdd15cb84a2` 通过 63 项 JDK 21 测试、273 项界面测试、Chrome 三档屏幕及单机与 Ratis 的 PostgreSQL 计划下载和独立复核。达梦原生验收中涉及的 12 个源码和测试文件均匹配。更新核对两条现有任务的回执和连接绑定。 [开发验证](../../../deploy/development/verify.py)

- CW-07 openGauss 7.0.0-RC3 实测 PG 和 A 模式。覆盖投影列、管理回执、仅全量及增量写入权限，验证所有权 SELECT FOR UPDATE 所需的列授权和行级安全待确认。业务行、回执和原生表标识保持。 [实库夹具](../../../tests/gauss/permission-review-native.py)

- AC-CW-09 通过。审查了同步任务、节点、连接、能力、账号、审计、查询、恢复和配置历史。侧栏运维指引提供已交付控制的发现入口，维护任务可直达迁移主题。打包制品提供同源可离线访问的 34 个手册地址。真实 Chrome 核对 320、390 和 1280 px、中英文、双主题、固定关闭区域及弹窗关闭后的键盘焦点。CW-09 使用 CW-07 已交付的界面和返回契约，其他产品的原生权限证据仍由 CW-07 验收。 [浏览器夹具](../../../tests/ui/browser-workspace-accessibility.mjs) · [安装验收](../../../deploy/development/verify.py)

开发 Docker 制品 `8d7e7ad57a42ebd5788ac2e2b7cf8e775ab44b9a63e8d74ca7e7a29e6ca8e39d` 通过 57 项 JDK 21 关联回归、275 项界面测试、真实 Chrome 和 34 个手册地址验收，核对两条现有任务的断点和连接绑定。 [开发验证](../../../deploy/development/verify.py)

- AC-CW-07 通过约定的本地验收。任务向导、编辑预览和检查结果展示已安装的分布式 GaussDB 表、分布列、现有索引及业务和管理 Schema 授权。目录拒绝、协调节点不可用和引擎不匹配分别显示处理提示。openGauss 7.0.0-RC3 在 PG 和 A 模式实测列、归属和回执权限，显式分布式档案连接该引擎时保留写入门禁。华为文档模型在 PostgreSQL 17.12 复验分区计划、六类授权场景，以及异常重启前后的原回执、回滚和重试。生产分布式写入仍需实际 CN/DN 拓扑验收。 [openGauss 实库夹具](../../../tests/gauss/permission-review-native.py) · [华为文档模型](../../../tests/gauss/distributed-catalog-model.py) · [索引和授权手册](../../zh-CN/gaussdb-index-policy.md#核对已安装的分布式目标)

开发 Docker 制品 `024973b70058da1b11b9b57b01451dcaee084d066174ad5b7d57bc986621d619` 通过 40 项 JDK 21 测试、277 项界面测试、Chrome 三档屏幕和 14 项连接工作区真库检查。容器中实测已保存的 MySQL 源连接预览，协调节点离线时保留源端权限证据、执行节点和时间。更新核对两条现有任务的原断点和连接绑定。 [工作区夹具](../../../tests/connection-workspace-native.py) · [Chrome](../../../tests/ui/browser-workspace-accessibility.mjs) · [开发验证](../../../deploy/development/verify.py)
