# Oracle 目标

在 AL32UTF8 的可写 PDB 中预建目标用户和对应的 schema，分配表空间配额。业务表和回执使用各自的 schema。给写入账号授予两个 schema 的建表和读写权限，或由 DBA 预建对象并授予对象级读写权限。Agent 使用 JDK 21 和外置 Oracle JDBC 驱动。 [任务示例](../../config/oracle-target-v1.yml)

当前投影覆盖 `NUMBER(≤38)`、布尔值的数值表示、Unicode 和 JSON 文本。长度不超过 1000 的字符串使用带 CHAR 语义的 VARCHAR2，较宽的字符串和 JSON 使用 CLOB。Oracle 将空字符串折为 NULL，遇到需要保留空字符串的值时暂停。文本身份键、约束或未覆盖的类型需要先检查迁移方案。行数据及回执在同一 PDB 内提交，恢复使用原回执。

适配范围为 19c、21c 和 26ai。实库验收按版本记录。 [兼容矩阵](compatibility.md)

MySQL 8.4.13 到 Oracle 26ai Free 23.26.4.0.0 的本机 PDB 档案已通过自动建表、主键变更、无主键重复行、Worker 重启和 SQL 原子回滚重试。 [实库证据](../verification/first-release-connectors.json)

## 保存和探查 Oracle TCPS 连接

在连接页面选择 **Oracle** 并启用 **目标端**。填写一个 DNS 主机名、端口和 PDB 服务名，例如 `jdbc:oracle:thin:@tcps://oracle.example:2484/FREEPDB1`。数据库用户名和密码单独填写，跨 Schema 读取获准对象时填写 **业务 Schema**。平台保存时自动补齐两条严格的服务端身份参数。再次编辑时可填写同一短地址，沿用已保存的凭据。驱动选项和 Wallet 路径由执行节点管理。

安装外置 Oracle JDBC 驱动，将服务端 Wallet 的证书加入执行节点 JVM 的信任库。使用 PKCS#12 时，在受保护的 JVM 配置中填写标准的 `javax.net.ssl.trustStore`、`javax.net.ssl.trustStoreType=PKCS12` 和信任库密码。登录测试和元数据探查均校验证书链和主机名。本机验证使用 Oracle 26ai Free `23.26.4.0.0`、Oracle JDBC `19.33.0.0`、JDK 21 和 TLS 1.2，使用仅对获准 PDB 表具备 SELECT 权限的独立账号。 [Oracle TLS 配置](https://docs.oracle.com/en/database/oracle/oracle-database/26/dbseg/configuring-transport-layer-security-encryption.html) · [原生验收脚本](../../tests/oracle-tcps-free-native.py)

若返回 `CONNECTION_TLS_REJECTED`，检查执行节点的信任库和证书上的服务主机名。Oracle 源端及 CDB/PDB 条件详见[Oracle 源端文档](oracle-source.md)。

## 接管已有表后仅同步增量

MySQL → Oracle 26ai Free 23.26.4.0.0 的预装表验收使用 Oracle 23 系列 PDB。在目标选择 **仅增量** 或配置 `syncMode: INCREMENTAL_ONLY`。目标应为普通非分区表，有已启用、已验证且不可延迟的主键。触发器、外键、行级安全策略、额外唯一或 CHECK 约束，以及带默认值、虚拟、隐藏或标识列的表需要单独规划。

对跨 Schema 业务表直接授予同步账号 SELECT，供 Oracle 原生独占锁检查使用。目录检查还需读取 `LBACSYS.DBA_OLS_STATUS` 及 `SYS.DBA_CONSTRAINTS`、`DBA_TRIGGERS`、`DBA_POLICIES`、`DBA_XS_APPLIED_POLICIES`、`REDACTION_POLICIES`。验收 PDB 停用 OLS。先预装与原源快照相同的数据。锁占用解除后可重试，同一任务继续使用原快照和回执。 [复现夹具](../../tests/oracle-target-run.py)
