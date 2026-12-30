# RM-SDD-025 · 验收记录

[任务](tasks.md) · [分组与口径](../024-code-reduction/plan.md) · [原组编号](../024-code-reduction/baseline.json)

## 生产代码

基线为 `6895b3cd`。同时统计 runtime、connector-api、connectors 的生产 Java、JS 和 CSS，计入所有新增源文件。连续八行去首尾空白，排除不足 160 字符、含包声明、导入或注释的窗口，按有序出现文件组合归组。测试、文档和生成物不计入生产行数。重叠窗口不换算成删减行数。

| 指标 | 基线 | 本轮 | 差值 |
|---|---:|---:|---:|
| 重复组 | 42 | 16 | −26 |
| 不同重复窗口 | 118 | 35 | −83 |
| 文件 | 1,215 | 1,219 | +4 |
| LF | 216,939 | 216,680 | −259 |
| 非空行 | 199,621 | 199,387 | −234 |
| 字节 | 12,801,351 | 12,790,144 | −11,207 |

- 基线生产清单 SHA-256 为 `0cac5152658ccf30053384863fc1a71dc5e8a64cbaf6a8157a2d8a557019de8e`。
- 本轮生产清单 SHA-256 为 `6c6dd836d8f8af20d3cb4ebf9f4cf2d4c961f89eaeed0d33688bf52ad10fff40`。
- 指定 25 组的 82 种重复窗口已消除。虽未单独处理 C48，共享线程状态和失败检查同时消除了它的 1 种重复窗口。没有新增命中组合。
- 剩余 C05、08、09、10、14、15、16、23、25、28、30、32、35、43、59、61，共 16 组。保留其产品或协议实现。本轮不改控制面、前端、存储格式和授权。

## 分组核对

| 任务 | 窗口变化 | 归并位置和保留行为 |
|---|---:|---|
| CC-01 | 5 → 0 | JdbcSnapshotRows.prepareCatalogQuery 保留 DM 5 秒和 Oracle 15 秒超时。JdbcSnapshotSource.beginChecked 保留连接所有权、原异常及关闭异常。 |
| CC-02 | 10 → 0 | JdbcOutboxSource.openCatalog、validateCatalog 和 JdbcCatalogSnapshotProvider.captureRoutes 统一构造和检查设置。DM、GBase 8s 仍分别注册原生日志和变更表入口。 |
| CC-03 | 4 → 0 | AnalyticalBaseline.boundedCut 复用字段、完整快照及行数校验。Doris 和 GBase 8a 各自检查主键、导出和回执，保留不同的失败码。 |
| CC-04 | 10 → 0 | GaussGridOrigin 在 Gauss 模块内校验驱动元数据。PgReadOnlyQuery 处理公共只读事务，PG 保留网络、锁、空闲事务和行安全设置。PgWorkspaceCatalog.Provider 复用目录规则。 |
| CC-05 | 29 → 0 | MessageCaptureSource 和 OrderedQueue 统一空快照、覆盖关系、队列身份及依赖检查。仍由各产品解码位置和维护代次。Classic 单独检查消费者。 |
| CC-06 | 1 → 0 | singleInsert 统一事件与事务 ID 关系，Artemis、Classic、RabbitMQ Queue 定义自己的行结构。 |
| CC-07 | 5 → 0 | MessageSourceProvider.Probe 与 ExplicitResources 复用失败分类及显式资源约定，保留 TLS、认证、集群错误及目录浏览。 |
| CC-08 | 7 → 0 | Reader、ThreadReader 复用先登记后启动及失败检查。保留 Kafka 唤醒、RabbitMQ Stream 关闭、各产品确认时点和等待上限。 |
| CC-09 | 11 → 0 | SingleScopeFeed、RemoteSnapshot 复用发布批次和固定快照语义。PgSlotReader 保留先取消、再中断和关闭连接、最后等待 10 秒。读取和确认仍归各协议。 |

## 回归

- 比对基线和候选包的 SourceCapabilityInventory 及 WorkspaceInventory，含 CSV 扩展。48 个产品的 94 条角色记录按集合规范化后相同，包括路由、角色、验证状态、中英文描述、工作区能力。工作区明细逐行一致。反射核对变动类及其公开成员类型，原有 1,446 条公开签名记录无缺失，包含继承方法。
- JdbcSnapshotSourceTest 覆盖成功移交连接、SQL 异常和运行时异常下关闭失败的顺序。MessageCaptureSourceTest 覆盖启动前登记、起点与续传位点分离、空快照、错表、空值和越界依赖。
- tests/fidelity/sql/check.sh、tests/fidelity/analytics/check.sh 通过。分析库用例含模拟验证，不提升产品认证等级。tests/fidelity/release/vendor.py 的 DM、GBase 8s、openGauss、Oracle 隔离用例通过。vendor_logical.py 的 KingbaseES、GBase 8c 逻辑复制路径通过。
- gauss-grid-offline.sh 通过。pg-origin.sh 在新旧包上均命中过时的 numeric 拒绝断言。按已支持类型验证 numeric(35,15) 和 timestamptz 的可写状态及 JDBC 类型，保留其余拒绝测试，两包均通过。
- tests/fidelity/broker/check.sh 默认 8 个产品、Kafka 工作区和 Pulsar 分区共享订阅用例通过。tests/fidelity/check-pairs.sh 的 Qdrant、OpenSearch 和 Elasticsearch 通过。
- Apache AGE 首轮同产品断点测试在 SOURCE_SNAPSHOT 出现一次 AGE_SLOT_PUBLICATION_OR_HISTORY_INVALID。读取线程执行 peek 或 advance 时，当前任务自己的槽也会短暂显示 active。同一 AgeLogicalSource 实例的确认检查、读取和推进已互斥，外部槽占用、绑定和历史校验保持不变。最终包连续三次通过 tests/fidelity/routes/age.sh 的 journal、commit 中断和恢复，另通过 age_logical.py 的回滚、更新、删除、离线重放及确认测试。
- 应用包、精简包、外置产品包按各自 JDBC 打包方式通过 tests/verify-artifact.py。最终应用包 SHA-256 为 `c85e45855fd2278c6fe2d47d77a0d1518a2ac9aa8bb27e82cd86b14f2f2c24e7`，再次比对了公开签名和产品清单。
- tests/sdd-check.py 额外校验指定 25 组各分配一次。在基线加本轮文件的独立目录运行，排除仓库内未跟踪的 connector-extension-prompt-draft.md。原工作区直接检查仍提示该草稿引用的 RivoMesh_扩展连接器资源清单.xlsx 不存在，未改动草稿或跳过链接检查。
- 独立目录运行 Java 21 Maven verify，62 个模块构建成功。Surefire 汇总 1,511 个测试，1,471 通过、40 条件跳过、零失败和错误。该运行启动后增加的 AGE 同实例互斥由最终包的独立实库测试覆盖。另补目录语句绑定、超时及二次异常断言，单独重跑 connector-api 的 38 个测试全部通过，未与全量结果重复加总。
