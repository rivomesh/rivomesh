# RM-SDD-022 · FD-09 同产品 MySQL 协议验收

2026-12-29。范围采用[冻结样例](baseline.json)中的五个产品与八条源路径。开发证据分列，完整发布验收仍归 FD-30。

## 入口与边界

在同产品 JDBC 目标上显式选择 `nativeTypeProfile: "mysql-variant-v1"`。五个配对通过 JdbcTargetPairing 注册，共享 mysql-wire 的标量声明、列目录复核和定长二进制参数补零。保留原 MySQL 的 mysql-scalar-v1、mysql-scalar-v2，默认映射不变。此配置与已有 fidelityPlan 互斥。跨产品、无键、生成列、未映射列和目录精度漂移不能获得此档案。该档案只承诺测试过的标量范围，不对触发器、外键及所有表结构作全保真承诺。

同构 Worker 用默认建表策略同时测试新建表和复用已存在的空表。显式 USE_EXISTING 仍由原有产品策略限制，MariaDB 和 Percona 的显式策略测试返回 TARGET_EXISTING_STRUCTURE_PROFILE_UNSUPPORTED。未更改增量起点或已装载目标基线的授权范围。

## 路线记录

- MariaDB 11.4.13，TRANSACTION_LOG。两个独立实例，signed INT、utf8mb4 VARCHAR(8)、DECIMAL(12,2)。真实 Worker 快照、回滚、插入空值、停机时更新和删除、两次重启及两个目标独立客户端 HEX 回读通过。另测日志轮转、身份漂移和清理断点。只增加精确 BigDecimal 日志输入，DOUBLE 反例拒绝。
- Percona Server 8.4.13-13，TRANSACTION_LOG。两个独立实例，同样的 Worker 顺序，最大 BIGINT UNSIGNED、BINARY(4) 的 80 00 00 00 尾零、DECIMAL(12,2) 通过。另测日志清理和身份漂移。
- MariaDB 11.4.13 和 OceanBase CE 4.4.2.1 MySQL 用户租户，分别执行 TRANSACTIONAL_OUTBOX。隔离实例内用独立表核对目录、创建、复用、回滚、空字符串与 NULL、缩窄拒绝。按同一游标重新打开变更源两次，核对完整 U0/U1、删除和插入，按字段比对快照与日志。OceanBase 本地镜像 ID 8e9c9b91bff2，使用临时宿主机目录。
- OceanBase OBCDC_V1。合成 EVENT 输入验证第三列 DECIMAL(12,2) 的读取，区分空值和空串，拒绝列宽不完整。SDK 测试导出端和读取端需配套更新。没有本批 SDK 实库日志证明。
- TiDB 8.5.4 UniStore，TRANSACTIONAL_OUTBOX 与 TICDC_OPEN_V1。独立 SQL 检查 BIT(3)、VARBINARY(8)、DATETIME(6) 和无符号整数。首次实测快照将 00:00:00.000009 读为 08:00:00.000009。改为直接读取 LocalDateTime 后，快照、两次变更表重放和独立 SQL 回读通过。合成 Open Protocol 测试大于 2^53 的整数、无符号上界、二进制转义、微秒和越界拒绝。编码参照 [TiFlow 8.5 列编码](https://github.com/pingcap/tiflow/blob/release-8.5/pkg/sink/codec/internal/column.go)。没有本批 TiKV 集群与真实 TiCDC 投递证明。

- PolarDB MySQL 8.0，TRANSACTION_LOG。双 MySQL 8.0 实例和临时版本标记仅用于兼容模拟。最大 BIGINT UNSIGNED、utf8mb4 VARCHAR(8) 及 DATETIME(6) 同构读写、停机更新与删除、重启两次通过。未替换标记的原始包拒绝普通 MySQL。主库身份单测拒绝缺失标记、5.7、只读、非 ROW 或非 FULL。模拟环境验证日志被清理和来源变更时停止。目标 DATETIME(3) 收窄在默认建表策略的 Worker 准备阶段报 TARGET_COLUMN_TYPE_MISMATCH，业务表保持零行。单独 CLI check 不会为默认策略复核已有表精度。专用云主库仍为发布阻塞项。

## 制品和恢复

- 首包 `0d11205d19ab470ea10f215aeee85a997e5a7159df79f798d43ebc108f8aa5c8` 完成 MariaDB、Percona 同构 Worker、独立日志故障测试及 OceanBase SQL 与变更表测试。
- 修正 DATETIME 及 OBCDC 不完整镜像检查后，开发包 `e6c9d0c7d0444d3b0a404f1624b12492b6ece3dadc8d5d2f46a57214002e7943` 完成 TiDB 和 MariaDB 变更表、协议帧与 PolarDB 模拟。Maven 定向测试 45 通过、3 跳过。复跑共用 [C3](../../../tests/fidelity/sql/Reopen.java)，日志落盘与提交未回执各停止一次，两次恢复核对单行和单回执。该夹具使用 H2，不能证明各厂商已按同一候选包通过故障注入。开发包结果不能合并作发布证据。

## 复测入口

在仓库根目录执行。脚本只创建临时隔离实例。OceanBase 使用本机固定镜像 ID，需预留磁盘空间。PolarDB 兼容夹具只对临时副本替换版本标记，不可使用该副本部署或生成实库证据。

```sh
jar=runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar
out=$(mktemp -d)
python3 tests/recovery/polardb_compat.py "$jar"
python3 -m unittest discover -s tests/recovery -p test_polardb_primary.py
javac -cp "$jar" -d "$out" tests/fidelity/sql/VariantFrames.java
java -ea -cp "$out:$jar" io.github.rivomesh.VariantFrames
OB_TEMP_STORE=1 python3 tests/fidelity/sql/variants.py "$jar" "$out"
for product in MARIADB PERCONA_SERVER POLARDB; do
  python3 tests/fidelity/sql/variant_worker.py "$jar" "$product"
done
```
