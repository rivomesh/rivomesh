# 原生 SQL 工作区

| ID | 验收条件 | Status |
|---|---|---|
| AC-SQL-01 | 管理员使用保存连接的数据库账号执行 SELECT、DML 和 DDL。数据库权限决定执行结果，执行记录进入控制台审计。 | DONE |
| AC-SQL-02 | 独立页面提供连接和数据库选择、数据库对象树、字段和索引详情、SQL 编辑器及结果表。无需单独配置查询权限。 | DONE |
| AC-SQL-03 | 用实际数据库和浏览器验证只读账号被拒绝写入、可写账号提交变更、跨库目录及对象查看。 | DONE |
| AC-SQL-04 | 使用保存的 ClickHouse HTTP 连接和所选数据库执行查询与写入，验证原生授权和结果行数限制。 | DONE |
| AC-SQL-05 | 使用保存的 HiveServer2 连接执行查询与写入，验证原生授权和结果行数限制。 | DONE |
| AC-SQL-06 | 单条普通 SELECT 默认在数据库限制为 100 行，保留显式分页与写入。JSON 和文本结果可打开详情并提示裁剪。 | DONE |
| AC-SQL-07 | 按已保存的账号发现数据库及当前会话使用的库，切换数据库时同步更新目录和 SQL 执行范围。对象树按产品隐藏系统对象并保留业务对象。 | DONE |

## 实测

- SQL-01 · PostgreSQL 17、MySQL 8.4 和 SQL Server 2025 实测原生查询、表创建和提交写入。测试确认结果行数限制未缩减写入行数。读账号写入被数据库拒绝。PostgreSQL 复验审计记录连接、动作和结果，不储存 SQL。
- SQL-02 · Chrome 验证独立页面、连接切换、字段、索引、视图定义、生成 SELECT、插入字段名及移动视口。单机和 Ratis 的角色、语言、主题组合也通过浏览器验收。
- SQL-03 · 304 项界面测试和 23 项打包浏览器检查通过。PostgreSQL 实库和浏览器验证了跨库对象目录与已提交的数据变更。
- SQL-04 · `tests/connection-catalog-clickhouse-native.py` 在 ClickHouse 25.8.33.6 验证原生目录、所选默认库、账号授权、DDL、写入、NULL、高精度小数、结果行数与响应大小上限，以及 SQL 执行超时。
- SQL-05 · `tests/connection-catalog-hive-native.py` 在 HiveServer2 4.0.1 使用自定义 SASL 认证及 SQL Standard 授权，验证保存账号、默认库、写入拒绝、DDL、写入、NULL 和结果行数上限。

- SQL-06 · PostgreSQL 实测默认取 100 行、显式限制返回 140 行。Chrome 验证折叠文本、键盘打开和关闭弹层，保留 JSON 大整数及纯文本，超限值提示裁剪。
- SQL-07 · PostgreSQL 17.12 和 Chrome 验证不同账号的数据库列表、默认选中会话库、跨库查看及执行。GaussDB 的 UAT 连接通过只读探测发现 22 个数据库，确认另一个库的执行范围，并在默认库的对象树中隐藏 29 个系统 Schema、保留含 `public` 的 31 个可见 Schema。
- SQL-01 补验 · KingbaseES V009R001C001B0025 PG/UTF8、达梦 8.1.4.80、Doris 4.1.3 和 ClickHouse 25.8.33.6 通过原生结构、保存账号、读写权限和重连读取。对支持选库的档案验证了数据库发现及所选会话库。 [金仓](../../../tests/kingbase-permission-review-native.py) · [达梦](../../../tests/connection-workspace-dm-native.py) · [Doris](../../../tests/connection-catalog-doris-native.py) · [ClickHouse](../../../tests/connection-catalog-clickhouse-native.py)

本轮开发容器运行 `ab01237ff651f8dfae284290c2457b3f8c1411a4cf71328f786c3b47ba69e40a`。23 项打包浏览器检查通过，两个既有任务的连接绑定与同步位点核对通过。
