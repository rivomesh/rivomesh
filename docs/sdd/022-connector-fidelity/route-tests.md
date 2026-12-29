# RM-SDD-022 · 五项路径开发验收

2026-12-29。按 [冻结用例](baseline.json) 和 [共用断言](acceptance.md) 使用本机隔离容器和合成数据。这里记录开发验收，产品发布等级不变。只对下列输入和拓扑作结论。

## 制品与复现

- JDK 23。Maven 定向测试覆盖 connector-api 6 项、runtime 58 项，失败和跳过均为零。开发测试包由本轮应用包与增量编译的 PulsarOriginal、PostgresqlMessageArchive 组成，SHA-256 为 `b853c085c01df7a06d4e1815da62f733cb29eefb6553ce185ecba7c8c8eab503`。AGE 断点复测启动时使用替换消息类之前的 Maven 制品 `7a4f42b6c3be644864439a515586f57d7b506cc15afa54d0e3dd1435c0d149c6`，两次编译的 AGE 类相同。MySQL 旧包 `7e89c7eb88d69d34a56e1b45e46dc899ea02123fea401bd99965595ef1876eb0` 只用于历史进度兼容。HBase 单独以 Java 8 编译，按文件名顺序拼接 replication/*.java 的 SHA-256 为 `0e99bf4a5bce47e6cef6b9e2a12b627489d6f8d2968d72a055359527190e61b8`。
- [顺序复测脚本](../../../tests/fidelity/routes/check.sh) 在仓库根目录执行。传入应用包、升级前制品和输出目录。各脚本分别创建和回收容器。AGE 的两次中断只作用于测试副本。HBase 由隔离容器提供客户端库。生产制品须在 FD-30 独立复测。
- 计划以表内的产品、原生对象、档案和顺序为准。AGE 有运行计划指纹，其余直接调用的原生接口没有独立任务指纹。原生方法由调用方提供选择、事务及进度管理，并未改变控制台默认路由。C5、C6 不适用。

```sh
bash tests/fidelity/routes/check.sh target/fd3/routes.jar target/fd2/pairs.jar target/fidelity-routes
```

## 实测

|用例、拓扑与驱动|路径、输入、预期及实际|
|---|---|
|AC-FD-08 · MySQL 8.4.13 双实例，Connector/J 8.4.0、binlog 0.30.3|C1/C2/C3 PASS。InnoDB TRANSACTION_LOG → 新建 typed_new 和复用 typed_old。mysql-scalar-v2 按原生目录核对主键、类型、可空、字符集和排序。独立 mysql 客户端读取 AB000000、最大无符号整数、DECIMAL(20,6)、BIT(3)、ENUM、SET、中文、NULL 及 DATETIME(6)。回滚后提交 I/U/D，微秒尾数 000009 和更新后位值 3 一致。停机后写入，重启不重复快照。排序不符及无键重复行拒绝。scalar-v1、默认投影及旧包回执和世代延续通过。|
|AC-FD-16 · HBase 2.1.3 单 Region，Java 原生客户端|C1/C2 PASS。original → copy，在停写窗口使用 NativeCells 读取全部可见版本。行 00ff00、族 f、限定符 ff00、版本 101/102，原表 Get 独立校验。APPEND_FEED 使用调用方提供的有序 Cell 批次，删除 101 保留 102。WAL_REPLICATION 使用串行 peer，写入 103，删除至 102 后仍有 103，再删族为空。错误 Region、同时间戳异值拒绝。重放相同快照、单行变更后逐版本一致。|
|AC-FD-18 · Kafka 3.9.2 KRaft，Java 客户端 3.9.2|C4 PASS。kin → kout，两分区原始键、墓碑、空字节、重复同名头和时间由独立消费者按 offset 比对。重读未确认位置并再次投递，符合至少一次。分区数不相等拒绝。|
|AC-FD-18 · Pulsar 4.0.14 standalone，同版本客户端|C4 PASS。持久主题 pin → pout，独立订阅读取 STRING、二进制键、属性及事件时间，确认前重投。批内索引、延迟标志和未知绑定拒绝。|
|AC-FD-20 · 同一隔离 Kafka、Pulsar 与 PostgreSQL 17.12，JDBC DriverManager（应用包驱动）|C4 PASS。pin → fromp → cross。由调用方解析定义，将 input/0 重绑到 kafka/8、cross/0，显式头 rm.schema.ref 往返。异义定义、错误 ID、重复属性和纳秒收窄拒绝。PostgreSQL 事件封装 → frompg，独立读取 ID 42 及高精度小数。kin → rm_original_message，按来源与游标重投后两条原件逐字节解码比对。|
|AC-FD-21 · AGE 1.6.0 / PostgreSQL 16，pgJDBC 42.7.14|C1/C2/C3 PASS。demo → second 走 APPEND_FEED，发布完整顶点 I/U/D。demo → copy 走 AGE_PGOUTPUT_V1，完整副本标识、独立发布和槽。原生标签表按端点 ID 联接，AB1、AB2、AA3 更新至 AC1、AC2、AA3，依赖删除后仅余 AA3。两个计划均在日志落盘、目标提交回执前分别中断并恢复。对应指纹 `9f10b5db3987dfff80ab884c4b5ac36caf9a9d070a10d61303cf461e17fd0944`、`b701a28087cc2389f018453e38eff8f87ed0aedf973231be1febe8610a3dd4c6`。|
|AC-FD-21 · NebulaGraph 3.8.0，单 metad、storaged、graphd，Java 客户端 3.8.0|C1/C2 PASS。lab → dst。APPEND_FEED 的调用方提供完整图前后镜像，NativeGraph 直接应用至 person 和 knows。原生读到 a → b 的 Rank 0、1 及 a → a 的 Rank −1。重复写入、更新顶点、先删边再删 b，结果只有 a 和自环。Rank 冲突、悬空边拒绝。限定单标签、单边类型、文本 VID、字符串和整数属性，点和边各至多 1000。|

C3 的共用持久化与回执断点另由 FidelityCrashTest 验证。直接调用的 Cell、图和消息接口只验证原生重放，不声称具备独立的 Worker 日志或端到端恰好一次投递。消息按 C4 覆盖，未新增注册中心。原生读写与原有投影路径分开。

本次本机报告位于 target/fd3 下。final-v2.json 记录 7 组 PASS，final-age.log 记录 4 个 CUT 和 2 个 PASS，final-neb.log 记录平行边和依赖删除，final-broker.log 记录 4 组 PASS，final-cell.log 记录 2 组 PASS。早期 JDBC 将枚举报告成 CHAR 导致元数据不匹配，改用 JDBC 类型及 information_schema 双重校验后复测通过。启动等待超时的容器已回收并重跑。
