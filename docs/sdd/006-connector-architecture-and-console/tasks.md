# 实施任务

[实施顺序](plan.md) · [验收](acceptance.md)

- [x] T-PE-01 · 任务操作的状态、范围与恢复提示 · P0 · DONE
- [x] T-PE-02 · 连接优先的创建和变更路径 · P0 · DONE · PE-01
- [x] T-PE-03 · 连接器能力与持久协议边界 · P0 · DONE
- [x] T-PE-04 · 独立 PostgreSQL 模块与契约测试 · P1 · DONE · PE-03
- [x] T-PE-05 · 三类进程的 JVM 指标与生命周期 · P1 · DONE
- [x] T-PE-06 · 页面审查、能力说明和操作发现 · P1 · DONE · PE-02, PE-05
- [x] T-PE-07 · 运行时目录迁移和发行复验 · P1 · DONE · PE-04
- [x] T-PE-08 · 已交付高级操作的界面验收 · P1 · DONE · PE-02, PE-03
- [x] T-PE-09 · 连接器扩展基线与候选盘点 · P0 · DONE · PE-03
- [x] T-PE-10 · 消息目标公共契约和内置迁移 · P0 · DONE · PE-09
- [x] T-PE-11 · 外部消息目标纵向验收 · P0 · DONE · PE-10
- [x] T-PE-12 · 事务型 JDBC 目标扩展 · P0 · DONE · PE-04, PE-11
- [x] T-PE-13 · 消息源采集与确认契约 · P0 · DONE · PE-11
- [x] T-PE-14 · 分析目标与 Doris 存量兼容 · P0 · DONE · PE-12
- [x] T-PE-15 · 独立 ClickHouse 分析档案 · P0 · DONE · PE-14
- [x] T-PE-16 · 外部 PostgreSQL 日志存储 · P0 · DONE · PE-12, PE-13
- [x] T-PE-17 · Redis 键值目标迁移 · P0 · DONE · PE-12, PE-14
- [x] T-PE-18 · MongoDB 文档目标迁移 · P0 · DONE · PE-12, PE-17
- [x] T-PE-19 · 专用历史起点与故障回执 · P0 · DONE · PE-13, PE-16
- [x] T-PE-20 · 多节点外部模块滚动装配 · P0 · DONE · PE-15, PE-16
- [x] T-PE-21 · 关系表全量写入 Parquet · P1 · DONE · PE-16, PE-20
- [x] T-PE-22 · 独立 CSV 全量连接器 · P1 · DONE · PE-16, PE-20, PE-21
- [x] T-PE-23 · 原生全量 Provider 契约 · P1 · DONE · PE-16, PE-20, PE-22
- [x] T-PE-24 · OpenSearch 全量 Provider 迁移 · P1 · DONE · PE-23
- [x] T-PE-25 · Qdrant 全量 Provider 迁移 · P1 · DONE · PE-23, PE-24
- [x] T-PE-26 · Apache AGE 全量 Provider 迁移 · P1 · DONE · PE-23, PE-25
- [x] T-PE-27 · 原生 Provider 装配与存量兼容 · P1 · DONE · PE-24, PE-25, PE-26
- [x] T-PE-28 · 产品目录归并发布 · P0 · DONE · PE-27
- [x] T-PE-29 · ClickHouse 与 Doris 独立产品模块 · P1 · DONE · PE-14, PE-15, PE-28
- [x] T-PE-30 · Parquet 独立文件 Provider · P1 · DONE · PE-21, PE-22, PE-28
- [x] T-PE-31 · MongoDB 源端归并 · P1 · DONE · PE-18, PE-28
- [x] T-PE-32 · Redis 键值源端归并 · P1 · DONE · PE-17, PE-28
- [x] T-PE-33 · 产品模块整合发布验收 · P1 · DONE · PE-29, PE-30, PE-31, PE-32
- [x] T-PE-34 · 开发环境启动和回退 · P0 · DONE · PE-28, PE-33
- [x] T-PE-35 · Provider 发布门禁 · P1 · DONE · PE-20, PE-27, PE-33
- [x] T-PE-36 · StarRocks 产品模块 · P2 · DONE · PE-29, PE-33
- [x] T-PE-37 · 产品目录统一命名 · P1 · DONE · PE-33, PE-36
- [x] T-PE-38 · 已拆分连接器的原生职责归并 · P1 · DONE · PE-35, PE-37
- [x] T-PE-39 · 产品模块独立装配与替换 · P0 · DONE · PE-35, PE-38
- [ ] T-PE-40 · 现有产品的原生实现全部迁出核心 · P0 · PARTIAL · PE-39
- [x] T-PE-41 · 独立扩展示例归入产品目录 · P0 · DONE · PE-39
- [x] T-PE-42 · 统一角色目录与配对 · P0 · DONE · PE-41
- [x] T-PE-43 · 解除生产产品之间的直接依赖 · P0 · DONE · PE-39
- [x] T-PE-44 · 旧协议兼容职责归并 · P0 · DONE · PE-42, PE-43

### 产品目录内接入

- [x] 冻结迁移前的工作树和两个发行档案，分开记录制品和源代码摘要。
- [x] 从产品目录生成默认 Maven 装配，并使用新消息目标验证外置核心、控制台、Worker 和断点续传。
- [x] 将中央路线图、评估、品牌和 V1 档案迁入产品目录，保留原展示状态及品牌 URL。
- [x] 用声明驱动仅绑定一个数据库的 JDBC 连接与库表目录，并迁入 Oscar。原生驱动和数据库的补验另行登记。
- [x] 迁入 SAP HANA 的现有全量源、库表浏览、SQL 工作区及向导。用相同 JDBC 夹具验证旧包、默认包和外置产品包。
- [ ] 使用原生驱动和 SAP HANA 实库补验全量采集与 SQL 工作区。
- [x] 迁入金仓驱动、全量采集、目标准入与回执、同步日志、工作区及向导。实库比对旧配置及位点，验证默认包重启和外置加载。
- [x] 由产品模块提供金仓和 GBase 8c 的 V1 兼容 ID。迁入 GBase 8c 的全量源、目标 JDBC 档案、同步日志、连接检查、库表目录、工作区和向导。
- [x] 迁入 GBase 8s、达梦和 Db2 的全量源与物理连接档案，核对旧配置指纹、源和目标设置。
- [x] 将 GBase 8s、达梦和 Db2 的原生目录查询、工作区 SQL 规则和驱动会话设置由产品模块装配。达梦和 Db2 的 JDBC 驱动依赖及日志 SQL 方言已迁入产品模块。
- [x] 将 GBase 8s、达梦和 Db2 的目标写入方言由产品模块加载。GBase 8s 的历史回执选择、表锁和目标枚举也迁入产品模块。
- [x] 将 13 个关系库的角色证据、版本档案和连接入口迁入产品描述，保留原 V1 数据。Db2 与 GBase 8s 向导、品牌和旧 ID 由产品声明。
- [x] 迁入 Oracle 与 SQL Server 的目标 SQL、类型转换和 JDBC 会话。Oracle 日志方言也由产品模块加载。
- [x] 将 Oracle 与 SQL Server 的目标权限及旧回执迁移移入产品模块，由宿主持有日志围栏。Oracle 用原生目标验证前进、回退、共享订阅和断点。
- [x] 使用数据库源 Provider 加载 SQL Server CDC、历史 LSN 和 Oracle LogMiner、归档证据及 Flashback。V1 设置和源端指纹保留。
- [x] SQL Server 的受限查询方言、权限探测和同范围元数据由产品模块加载。
- [x] 消息源和目标的 V1 选项与消息恢复命令编号由产品目录声明，回归比较旧版配置指纹和保存的执行命令。
- [ ] 迁入达梦的历史回执维护。补验 Db2 实库及 SQL Server 原生路径。
- [ ] 迁入 MySQL 系列和 OceanBase 的增量源、目标、日志、原生恢复和目录助手。GaussDB 和 openGauss 的复制、方言和恢复使用产品模块加载。
- [ ] 归并 Oracle 和 SQL Server 剩余的数据目录、向导与历史恢复约束。将本地日志后端和剩余产品角色从宿主迁出，移除旧宿主源码复制。

## 七个关系库的迁移复扫

- [x] SQL Server 的命名表向导、诊断显示和工作区信任库由产品档案提供。保留源端设置和部署签名输入。
- [x] OceanBase 的原生目录快照、租户核验、目标表锁和回执、日志表引擎及权限检查由产品 Provider 提供。保留历史布局和 V1 产品 ID。
- [x] Oracle 的根库与 PDB 连接、归档起点、结构差异和列新增审阅使用产品描述。通用任务入口保留原命令、审计名和持久化审批哈希字段。
- [x] MySQL 的连接就绪条件、写入权限计划和 JDBC 控制库方言由产品提供。PostgreSQL 协议目标共用列级权限检查，openGauss 声明其行锁条件。
- [x] openGauss 的发布采集由通用源设置接口加载。openGauss 和 GaussDB 的工作区目录过滤与版本约束来自产品档案。GaussDB 的拓扑核验、采集错误映射和结构化现场证据由产品提供。
- [x] 将 MySQL 的旧配置声明、事务审阅、原始事务归档和日志维护归入产品模块，保留 V1 的字段、指纹和回执。
- [ ] 继续核对 PostgreSQL 的维护准入、控制库兼容和向导引用。区分共享协议与产品实现。
- [ ] 继续迁出 openGauss 的历史目标档案与源配置，以及 GaussDB 的采集与目标兼容、恢复、DDL 重放编排和界面。补验商业集中式、分布式 CN 和直连 DN。
- [ ] 补验 SQL Server 原生端到端和 OceanBase 原生回执、日志库与重启。完成后重新冻结迁移后的核心，并验证产品替换。

## PostgreSQL 边界收口

本轮以当前工作树和现有 PostgreSQL 替换验收的核心制品为迁移前基线。代码实施后重新冻结核心，再独立构建新增和替换模块。

- [x] 源端采集内部接口归入 PostgreSQL 产品，保留旧 Provider 可链接的类型。
- [x] 将 PG 协议与目录实现归入无驱动共享模块，验证裸核心及回执兼容。
- [x] 统一后端 JDBC 配对准入与向导能力投影，保留现有 GaussDB 拓扑和模式约束。
- [x] 统一高级恢复、权限检查、回执迁移与日志库维护的能力判定。
- [x] 由连接器提供 JDBC 目标命名空间、进度和工作区目录能力。
- [x] 收敛 V1 兼容回退，验证缺插件诊断、存量任务续传和独立 Provider 装配。

### PostgreSQL 共享运行入口

- [x] 向导按 JDBC 角色能力展示配对、源端连接表单、表路由和日志检查。
- [x] 浏览查询使用 Provider 声明的名称比较、预览值和连接超时。
- [x] 兼容日志与目标回执使用厂商档案控制物理布局和数据库校验。
- [x] 托管重分片与跨库维护共享租约、权限复核和不确定结果恢复流程，保留历史操作协议。

### MySQL、PostgreSQL 和 GaussDB 的旧任务契约

- [x] 通过 JDBC 写入契约加载 MySQL 的驱动、目录和物理类型规则，覆盖 InnoDB 事务收据、读回校验、保存的组复制连接和控制台权限说明。
- [x] 通过维护档案核对重分片账号与日志库连接，保持旧请求名及恢复凭据。将 PostgreSQL 高级维护文案交给产品目录。
- [x] 通过 V1 源档案绑定 GaussDB 快照和逻辑槽配置。目标端通过原生收据布局和结构变更契约校验对象身份，保留原 DDL 计划和回执字段。
- [x] 通过独立 MySQL 产品 JAR 加载 DDL 审阅、回放和原始事务归档，验证存量意图和回执，再复扫产品名及别名。
- [x] 将 PostgreSQL 维护请求的旧协议交由产品声明，迁出 GaussDB DDL 恢复、索引审阅和向导规则。

### MySQL 核心引用清理

- [x] 用产品档案解析 V1 默认源、历史引擎、复制组字段、目录和查询规则。迁移连接器测试，验证 `rg -i mysql runtime/src/` 零命中和旧版连接注册表的双向兼容。

### Gauss 系列与 PostgreSQL 迁移

- [x] 用可加载的源端采集恢复、结构迁移和目标预检契约运行 GaussDB，删除宿主兼容源码。
- [x] 由产品声明旧版 DDL 策略、Worker 事件、拓扑风险字段、配对档案与向导内容。
- [x] 由 PostgreSQL 产品声明维护命令、审批请求、回执错误和历史起点。共享控制面继续执行事务围栏、授权和持久化。
- [ ] 验收商业 GaussDB 集中式、分布式 CN 和直连 DN 的原生采集及自动 DDL 回放。


### Gauss 系列与 PostgreSQL 残留清理

- [x] 将 JDBC URL 语法、默认端口、库名解析和目录探查参数交给独立协议实现。
- [x] 抽出协调节点快照、共享关系目录检查和时间值编码，保留分区表拒绝、数据类型和位点语义。
- [x] 由产品声明历史错误码、维护提示、计划文件名与目录投影格式，并用 `rg -i` 和产品残留扫描验证四个产品目录的边界。
