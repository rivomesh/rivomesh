# RM-SDD-013 v0.1 · 数据工作区、连接授权与审计 · 验收

| ID | 验收标准 | 状态 | 证据 |
|---|---|---|---|
| AC-DW-01 | 数据工作区保留原生 SQL 与原生数据查询入口。非管理员只使用获授权的受限查询，服务端拒绝超范围或有副作用的语句。 | DONE | PostgreSQL 与 Chrome 验证了原生工作区、获授权的只读查询、目录隔离、拒绝写入与授权撤销。普通账号的专门写入及非 SQL 授权为后续范围。 |
| AC-DW-02 | SQL 审计记录脱敏语句和执行结果摘要。服务端可以组合筛选审计事件，并保留连续审计链导出。 | DONE | 三节点 Ratis 与 H2 TCP 实库验证了原生读写结果复制到集群审计，跨节点组合筛选、请求定位、固定窗口分页、连续导出和越权拒绝。摘要包含脱敏语句、连接修订、执行节点、耗时、读取行数和影响行数。PostgreSQL 实库验证了受限查询和审批写入的脱敏与结果记录。 |
| AC-DW-03 | 编辑器提供方言与对象补全、格式化、当前语句执行、取消、结果导出和查询历史，查询操作采用当前连接的授权边界。 | DONE | PostgreSQL、MySQL、SQL Server 和 Oracle 的实库测试覆盖标识符补全、格式化、当前语句或批次执行、CSV 导出和脱敏历史。四种数据库均验证查询取消。Chrome 自动补全布局覆盖多行、滚动、窄屏和视口边缘。 |
| AC-DW-04 | 修复中英文添加连接布局。连接卡片分组操作，连接器卡片打开站内详情。会话和 OIDC 页面展示当前策略与配置条件。 | DONE | Chrome 在 1280 和 390 像素下验证了中英文添加连接下拉、连接卡片和站内详情。浏览器与控制器重启后验证了记住登录和撤销。后端测试核对托管和部署配置两种模式的 OIDC 条件，并验证设置、密钥轮换和会话撤销。 |

连接器详情区分产品简介、商业支持和 RivoMesh 实际能力。首批为 PostgreSQL、MySQL、GaussDB、Oracle Database、SQL Server、ClickHouse、StarRocks 和 Kafka 补充了中英文资料。其余产品继续展示已收录的信息。Chrome 验证了键盘打开、关闭后返回原卡片，并核对了官网和支持链接。

同步任务列表在 1280 像素下的行内对齐问题曾在布局基线和候选包复现。本次验收覆盖添加连接、连接目录、连接器详情和账号设置。

添加连接的产品下拉框还核验了选项内部布局。旧版英文 Apache AGE 名称被能力说明挤成 7 行。新版把产品名、能力说明放在同一列，说明位于名称下方。Chrome 在中英文的 1280×820、960×540 和 390×820 视口确认 Apache AGE 与 Apache HBase 的名称完整显示。

隔离 PostgreSQL 17.12 夹具通过 API 验证查询取消、读写账号隔离、只读授权撤销及脱敏审计。Chrome 验证对象补全和实际下载的 CSV。取消会发送给正在执行语句的 JDBC 连接，涉及写入时仍应核对数据库提交结果。

原生工作区显示当前执行节点最近 20 条匹配记录。历史复用审计记录，只保存脱敏语句、结果摘要、错误码和 SQLSTATE。审计保留期内刷新页面或重启后仍可读取，审计记录清理时历史索引同步清理。历史从本版本实际执行的查询开始记录。

只读数据工作区按当前账号、连接修订和查询档案修订显示最近 20 条历史。变更授权会生成新的档案修订，旧档案的历史退出工作区视图，原审计按保留策略处理。服务端在返回历史前再次核对授权。测试确认只读用户无法读取其他账号的记录，撤权后读取返回 403，重新授权从空历史开始。历史复用脱敏审计，不保存原始查询参数和结果行。

输入 SQL 时自动提示。方向键选择，Tab 接受，Esc 关闭候选。SQL Server 的「执行当前批次」只发送光标所在的 `GO` 批次。编辑器在语句边界不确定时要求显式选中语句。重复执行批次、MySQL 客户端 `DELIMITER` 和 Oracle 客户端独立斜杠由原生客户端处理。[PostgreSQL 词法结构](https://www.postgresql.org/docs/17/sql-syntax-lexical.html) · [MySQL 注释](https://dev.mysql.com/doc/refman/8.4/en/comments.html) · [SQL Server 批次](https://learn.microsoft.com/en-us/sql/t-sql/language-elements/sql-server-utilities-statements-go) · [Oracle 字符串](https://docs.oracle.com/en/database/oracle/oracle-database/21/sqlrf/Literals.html)

原生编辑器支持在标识符引号内自动补全当前目录中的表名和列名。接受候选时按产品规则转义，并保留引号范围外的 SQL。词法回归覆盖 PostgreSQL 的双引号、MySQL 的反引号、SQL Server 的方括号及其内嵌转义字符，也覆盖 Oracle 用双引号括起的含空格标识符。PostgreSQL 17.12 与 Chrome 验证了从真实表结构加载列名并用 Tab 接受双引号内的候选。字符串、注释和客户端命令内不会弹出候选。只读工作区继续按已授权对象和受限查询语法提供候选。[PostgreSQL 标识符](https://www.postgresql.org/docs/17/sql-syntax-lexical.html) · [MySQL 标识符](https://dev.mysql.com/doc/refman/8.4/en/identifiers.html) · [SQL Server 标识符](https://learn.microsoft.com/en-us/sql/relational-databases/databases/database-identifiers) · [Oracle 标识符](https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/Database-Object-Names-and-Qualifiers.html)

格式化保留原来的光标位置和选区方向。Chrome 验证了格式化多语句脚本后仍能执行光标所在的语句。

MySQL 8.4.13 与 Chrome 使用保存的目标端账号读取名称含空格和反引号的表，以及列 `Item Value`。验收使用 JAR `b586ddc9a6da`，分别在启用 TLS 和关闭 TLS 的隔离环境中核对含分号的字符串、行注释、格式化后的当前语句执行及 CSV 文件内容。在 MySQL 会话列表确认查询已运行后发起取消，检查页面和脱敏历史均显示已取消，然后立即验证下一条查询可执行。以认证连接下的独立只读档案复核目录范围、权限限制和取消记录。[MySQL 实库夹具](../../../tests/connection-query-mysql-native.py)

SQL Server 2025（17.0.5065.9）用真实表核对含右方括号的表名补全、含变量声明的 `GO` 批次、下载的 CSV 及脱敏历史。Chrome 确认 `WAITFOR` 在服务端执行后发起取消，连接器将驱动返回的 `HY008` 记录为已取消，后续查询成功。受限查询夹具另外验证只读授权、有效写权限拒绝及锁等待期间取消。[SQL Server 实库夹具](../../../tests/connection-query-sqlserver-native.py)

Oracle Free 23.26.4.0.0 与 JDBC 19.33.0.0 在 TCPS 下通过双引号补全、含分号和撇号的替代引号、写入权限拒绝、CSV、实库长查询取消及后续查询。交互执行使用独立的 JDBC 读超时，并为驱动的带内取消响应留出时间。确认服务端返回 `ORA-01013` 后，历史显示已取消。长时间 PL/SQL 块的取消仍待单独验证。[Oracle 实库夹具](../../../tests/oracle-tcps-free-native.py) · [Oracle JDBC 排障](https://docs.oracle.com/en/database/oracle/oracle-database/19/jjdbc/JDBC-troubleshooting.html) · [ORA-01013](https://docs.oracle.com/en/error-help/db/ora-01013/)

同一构建产物 `4e9ddf30c2c2` 的 PostgreSQL、MySQL、SQL Server 和 Oracle 实库夹具均通过。Oracle 另验连接测试和表结构浏览会将证书主机名不匹配报告为 `CONNECTION_TLS_REJECTED`。[PostgreSQL 实库夹具](../../../tests/connection-workspace-native.py) · [Chrome 方言夹具](../../../tests/ui/browser-sql-native.mjs)
