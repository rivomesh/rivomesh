# RM-SDD-022 · FD-13 分析型数据库业务结果验收

2026-12-29，范围依据[冻结清单](baseline.json)的七个同产品组合。以下为开发证据。实库样例只覆盖表中注明的断言，未覆盖的版本、采集与故障恢复由 FD-30 把关。

## 契约

七个产品包分别通过 FidelityProvider 注册类型与表模型。共享的 AnalyticalRows 接收调用方提供的目录和按列顺序投影的行。计划绑定源和目标描述、路径、版本、列、空值约束、唯一键、分区、分布、排序、编码。调用方应在执行前重检，并在相同提交水位提供完整、有界的合并后业务结果。仅凭结构一致返回 CONDITIONAL。此扩展不会自动切换已有任务的采集或写入路径。

按完整前后镜像顺序推演，删除一次只消耗一行。比较按规范化整行计数，排序键允许重复，声明唯一键时在提交边界拒绝冲突。未登记类型、嵌套列变字符串、空数组变 NULL、精度越界、漏行、同数量换值、聚合和分区漂移均有拒绝样例。仅覆盖声明的类型组合和 UTF-8 投影。数组样例限一维整数，JSON 限对象和数组，不接受重复字段。未增加日志引擎。

| 产品 | 模型及边界 | 原生查询补充证据 |
| --- | --- | --- |
| ClickHouse | MergeTree，UInt64 最大值、微秒、Nullable、Array、Map、Tuple、LowCardinality | 25.8.33.6 执行 OPTIMIZE FINAL 后回读 3 行，ReplacingMergeTree 仅 2 行被拒绝 |
| Apache Cloudberry | HEAP，主键分布、中文、精确小数、空值 | 2.2.0-incubating 分布表目录检查、删除回滚、独立查询 2 行 |
| Greenplum | HEAP，主键分布、精确小数、含 NULL 的数组 | [6.25.3 实库](release/f7893b0f/native-GREENPLUM-18.txt) 读回两行，移除数组内空元素后拒绝 |
| Apache Doris | DUPLICATE KEY，LARGEINT 上界、数组、映射、结构 | [4.1.6 实库](release/f7893b0f/isolated-doris.txt) 验证重复行、嵌套列与空值 |
| StarRocks | DUPLICATE KEY，LARGEINT 下界、数组、JSON 大整数 | [3.5.8 ARM64 实库](release/f7893b0f/live-STARROCKS-20.txt) 读回三行，额外重复行被拒绝 |
| Apache Hive | 分区 ORC，数组、映射、结构、分区值 | [4.0.1 实库分区表](release/f7893b0f/live-HIVE-20.txt) 三行回读一致，额外重复行被拒绝 |
| GBase 8a | EXPRESS，CHAR 尾空格、二进制、微秒 | [实库精度反例](release/f7893b0f/isolated-gb.txt) TIMESTAMP(6) 的 9 微秒读回为 0，继续拒绝。[原生 DATETIME](release/f98a2d17/GBASE_8A.txt) 源和目标各两份重复行均读回 9 微秒，另含一行 NULL。[秒级存储值](release/f7893b0f/native-GBASE_8A-21.txt)独立回读和行接口升级回退通过 |

## 复现

在仓库根目录执行，末尾三个隔离实例参数可以省略。有可启动的 Greenplum 6.25.3 时单独传 GREENPLUM。

```sh
bash tests/fidelity/analytics/check.sh runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar CLICKHOUSE CLOUDBERRY GREENPLUM_COMPAT
```

BusinessViews 从制品加载七个注册项。PublishedSlice 在 H2 文件库分别验证新建和复用空表、源端回滚、全量及衔接的新增、修改、删除。四次独立 JVM 依次持久化变更、提交目标、恢复回执、再次恢复。每组最终游标 1、回执 1 条。该兼容夹具使用本地日志和目标事务，不能代替厂商 Worker 故障注入或原生日志测试。

本次打包 JAR 的 SHA-256 为 `2c8d55d251943163c05dc083343630fda87081cb9409cade6bcd459e95f02dbe`。Maven 定向测试共 66 项，63 项通过，ClickHousePipelineIntegrationTest 的 3 项跳过。上表 ClickHouse 测试使用独立客户端和制品中的校验器。
