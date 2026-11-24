# Oracle 目标

在 AL32UTF8 的可写 PDB 中预建目标用户和对应的 schema，分配表空间配额。业务表和回执使用各自的 schema。给写入账号授予两个 schema 的建表和读写权限，或由 DBA 预建对象并授予对象级读写权限。Agent 使用 JDK 21 和外置 Oracle JDBC 驱动。 [任务示例](../../config/oracle-target-v1.yml)

当前投影覆盖 `NUMBER(≤38)`、布尔值的数值表示、Unicode 和 JSON 文本。长度不超过 1000 的字符串使用带 CHAR 语义的 VARCHAR2，较宽的字符串和 JSON 使用 CLOB。Oracle 将空字符串折为 NULL，遇到需要保留空字符串的值时暂停。文本身份键、约束或未覆盖的类型需要先检查迁移方案。行数据及回执在同一 PDB 内提交，恢复使用原回执。

适配范围为 19c、21c 和 26ai。实库验收按版本记录。 [兼容矩阵](compatibility.md)

MySQL 8.4.13 到 Oracle 26ai Free 23.26.4.0.0 的本机 PDB 档案已通过自动建表、主键变更、无主键重复行、Worker 重启和 SQL 原子回滚重试。 [实库证据](../verification/first-release-connectors.json)
