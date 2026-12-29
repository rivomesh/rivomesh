# RM-SDD-022 · 同构复制开发验收

2026-12-29。本机隔离容器、临时目录和合成数据。锁定 [baseline.json](baseline.json) 中下列七行。未连接业务实例，未调整产品验证等级。FD-30 仍须使用发布候选包完成发布矩阵。

## 复现

- 主包 target/fd2/pairs.jar 的 SHA-256 为 `7e89c7eb88d69d34a56e1b45e46dc899ea02123fea401bd99965595ef1876eb0`。CSV 为独立扩展，按文件名拼接 csv/src/main/java/io/github/rivomesh/example/csv/*.java 后的 SHA-256 为 `48504a172870668d4be53b0d52348bd73ebc5eaaba46d494dbc72b57354a7353`。
- JDK 23，仓库根目录执行以下命令。使用 [隔离夹具](../../../tests/fidelity/check-pairs.sh)，不向生产代码注入故障开关。

```sh
./build/maven -o -B -pl :rivomesh-app -am package -Dtest=NativeSnapshotsTest,SnapshotFilesTest,PipelineConfigTest,FidelityPlanTest,PipelineFidelityTest,FidelityReplayTest,FidelityCrashTest,ProjectionPreviewTest,ConnectorProtocolTest,FidelityProviderTest,ReservedFidelityTest -Dsurefire.failIfNoSpecifiedTests=false
bash tests/fidelity/check-pairs.sh runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar
```

C3 在临时目录编译 SnapshotDispatcher 的测试副本。PairCuts 在已读到持久化快照、尚未开始交付时中断一次，使用原日志恢复，在 finishSnapshot 后、日志 ACK 前再中断一次，随后恢复并核对原生目标。每组均有 journal 和 commit 两条 CUT 记录。模拟 Worker 停止，未强杀宿主机或数据库。FD_CUTS=0 可直接跑未插桩主包。C2 采用支持的全量衔接增量模式，未验证无基线独立启动。发布流使用冻结的基线和顺序发布的完整镜像，未验证并发改写基线。

## 结果

|任务及对象|源路径和目标|核对结果|
|---|---|---|
|FD-14 · MongoDB 8.0 单节点副本集，Java Sync 5.3.1，origin.items → replica.items|CHANGE_STREAM → TARGET_APPLY|C1/C2/C3 PASS。BSON 与有序 JSON 比对 ObjectId、Int32/64、Decimal128 尾零、Binary 128、Date、Timestamp、嵌套数组、字面量 $numberLong、缺失及 null，回读唯一索引。回滚删除，提交插入、替换和删除，重启后继续事务写入 9007199254740993，目标保留一个正确文档。|
|FD-15 · Redis 7.4.2 双独立单机，Jedis 8.0.2，DB0/1|SNAPSHOT 和 APPEND_FEED → TARGET_APPLY|C1/C2/C3 PASS。核对带命名空间的原始键字节、空键、同名异库、六种内置类型 DUMP 和绝对 PEXPIRETIME。过期后重开未复活。发布流按 DUMP 完整镜像做 I/U/D，控制键不落入业务区。模块编码 6、7 和未知编码在 RESTORE 前拒绝，负例使用合成编码。|
|FD-15 · 同版本独占单机 DB0|REDIS_PSYNC_V1 → TARGET_APPLY|C1/C2/C3 PASS。old 改名为 new，旧键消失、值及到期不变，随后更新、删除，重启后写入 resumed，删除键未复活。原生日志实测为 String，混合类型覆盖限于全量，未扩展为任意命令或模块日志。|
|FD-22 · Elasticsearch 8.17.4 单节点，HTTP，items|APPEND_FEED → TARGET_APPLY|C1/C2/C3 PASS。通过 copy__business 别名验证 mapping、nested、分析器和标签精确查询，分桶计数 1。按 abc 和路由 r1 取回原文，独立观察 other 插入、更新、删除。|
|FD-22 · OpenSearch 2.19.3 单节点，HTTP，items|APPEND_FEED → TARGET_APPLY|C1/C2/C3 PASS。同一组输入在独立 OpenSearch 实例回读，ID、路由、原文、索引定义、别名、精确命中及分桶计数 1 均符合预期，I/U/D 后 other 不存在。两个产品均不复制内部版本号。|
|FD-23 · Qdrant 1.16.3 单节点，HTTP，items|APPEND_FEED → TARGET_APPLY|C1/C2/C3 PASS。按 ID 精确比较三点、v 三维 float32、s 稀疏索引与值及载荷。单独执行过滤后 Dot Top-2，顺序 [2,1]，得分绝对误差小于 1e-6。点 99 经 I/U/D 后不存在。|
|FD-24 · CSV UTF-8 本地文件，JDK 与 Python csv|SNAPSHOT → 同格式文件|C1/C3 PASS。保留 BOM、带引号逗号和换行、001、空串和空值标记。多余分隔符被拒绝。按记录判定，不要求整文件字节一致。C2 N/A，只有全量。|
|FD-24 · Parquet 本地文件，DuckDB JDBC 1.5.6.0|SNAPSHOT → 同格式文件|C1/C3 PASS。完整发布前中断时路径不存在。恢复后 Files.mismatch 为 -1，另读 DECIMAL 12.340、纳秒余数 123456789、列表长度 2、0 与 NULL。C2 N/A，只有全量。|

PairGuards PASS。搜索索引 keyword 改 text、分析器缺失、必需路由丢失均阻断。Qdrant 拒绝维度错误、Cosine 和 float16，稀疏索引 16777216 和 16777217 比较不相等。C4–C6 不适用于上述复制路径。

## 代码归属和回归

- FD-02/04 依赖修正。DatabaseSourceProvider、NativeSnapshotProvider、SnapshotFileProvider 保留旧构造签名并传递同构事实。PipelineSources、DatabaseSources、PipelineNativeSnapshots、PipelineFileSnapshots 负责通用接线及声明检查。原单一跨产品对端无法表达同构。产品配对和格式处理保留在对应 Provider。使用旧主包编译的三个构造调用在新包上均得到默认 false。
- FD-14/15/22/23/24 分别修改 mongodb、redis、opensearch 共享搜索实现、qdrant 和 csv/parquet 产品目录及 tests/fidelity。没有引入核心产品分支。旧目录测试假定必有仅源端产品，首轮失败，改为逐项比对目录与实际目标能力。最终构建 6 + 58 个测试通过。
- 首次 MongoDB 夹具直接取消线程，第二次打开日志时遇到 JOURNAL_BUSY，未通过。改为请求停止并等待工作线程退出后，使用同一主包从空环境复测通过。未放宽租约或跳过断点。
- 跨产品升级 PASS。运行 `python3 tests/redis-source-provider.py --java "$JAVA_HOME/bin/java" --previous target/fd-proof/final.jar --core target/fd2/pairs.jar --output target/fd2/upgrade`。旧包 b9b96a2f0e0d22198fd351f2f99aef67a7181c5a27a78b35c4733fda29300a23 捕获的 Redis 快照由新包续传到 PostgreSQL 17.12，工作区 GET 和 SCAN 回归通过。见 target/fd2/upgrade/evidence.json。

## 本机配置指纹

以下为 PipelineConfig.fingerprint，包含临时端口或路径，重跑会变化。未签发独立严格计划，严格计划摘要 N/A。证据来自 target/fd2 下列日志，文件组只引用 newdb.log 中已结束的两个文件用例。

```text
target/fd2/newdb.log:PASS csv bd4209dcc930020a9a755f9d943310c00f735774e74f26fd1113cd49b26dc749
target/fd2/newdb.log:PASS parquet 278caa745ce38a5b51522eb94167e7728d6cad4e6338142c659e3c5316d57274
target/fd2/finalmongo.log:PASS MongoDB f39a66c2895d866055b42445524b38e627ad57d17aaeb3bb22348ed6e3793f1a
target/fd2/finalredis.log:PASS Redis feed a38cee0779f066b00d24557481812d7feabc3692761a48b92f44dd7f7746db47
target/fd2/finalredis.log:PASS Redis PSYNC 0190c4ad8d3ab297fbe2f7222af14a6b397131508d4502e578aff123e8025690
target/fd2/finalredis.log:PASS Redis DB0 9b978bcb9cf867ad6cd600febd96b3fe8e47cc8457b7ed01300cfadeb46a110c
target/fd2/finalredis.log:PASS Redis DB1 0b7b57eaa8aa99014ee17ebead65d80e2b24404c8bca6ac57b901bd1bd6bce8a
target/fd2/newidx.log:QDRANT eedb7872d7dadda567758ee01708f890f5c921d18e65d550554070bc3fd145ae
target/fd2/newidx.log:ELASTICSEARCH 30effad35808bfb204f0a6d88f6d7472891f810f592528e4119ad20a8293d7b4
target/fd2/newidx.log:OPENSEARCH 5d8258a82c88266d935653a9d071968ce077e3294b3617658d1dc978c487565c
```
