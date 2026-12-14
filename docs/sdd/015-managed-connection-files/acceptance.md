# RM-SDD-015 v0.1 · 验收

| ID | 验收标准 | 状态 |
|---|---|---|
| AC-MF-01 | 管理员可上传、下载、归档不超过 1 MiB 的 CA、CSV 和 JSON，文件按版本保留，操作可审计，单机和 Ratis 存储保持一致。 | DONE |
| AC-MF-02 | 文件页提供 JDBC 示例，连接页可在 JDBC URL 的原生证书参数插入托管文件引用，保存固定版本，发现重复和冲突参数时拒绝配置。 | DONE |
| AC-MF-03 | 在 PostgreSQL、openGauss、MySQL、SQL Server 和 Oracle 的已支持用途验证独立 CA、主机身份、节点接管和轮换。 | PARTIAL |

## 开发验收

- 五种已接入托管 CA 的 JDBC 连接器通过原生参数值解析与历史引用兼容测试。PostgreSQL 使用新写法通过 Docker 整机停机接管，Oracle Thin 使用新写法通过 TCPS、目录、SQL 以及错误 CA 和错误主机名拒绝测试。
- 文件类型按上传选择和实际内容校验。使用 JSON 类型上传约 69 KiB 的 JSON 时保留原始字节，即使文件名以 .crt 结尾。JSON 文件不能用于 CA 引用。

- `ManagedFilesTest` 覆盖单机历史版本、归档、过期版本冲突、无效上传、API 权限与审计。测试验证 1 MiB 上传和超限拒绝，也验证重启和三节点 Leader 切换后可完整下载该大小的文件版本。
- `managed-files.test.mjs` 验证文件目录、连接引用及 SQL Server URL 的版本选择。控制台测试覆盖首次加载与切换语言，并检查文件管理页上的五种 JDBC CA 引用示例。
- 隔离环境已验证 PostgreSQL 17.12、MySQL 8.0 和 SQL Server 2022 的保存、连接测试、数据库对象、管理员 SQL 查询，以及错误 CA 和主机名拒绝。PostgreSQL 与 SQL Server 使用本机 Docker，MySQL 使用本机独立实例。
- 修正隔离 openGauss 夹具的服务端证书文件权限后，连接测试、目录和管理员 SQL 通过。错误 CA 和主机名均被拒绝。成员受限查询和审批执行也通过，错误 CA 的写入已回滚。
- PostgreSQL 17.12 的成员受限查询、证书归档后引用旧版本、提交和审批、成功提交、错误 CA 导致回滚及审计均通过。MySQL 8.4 与 SQL Server 2025 的受限查询、错误 CA 拒绝和归档后固定版本通过。
- 本机 Docker 的 PostgreSQL 17.12 与 MySQL 8.4.13 通过真实 Worker 的全量和增量同步。MySQL JDBC 和 binlog 共用固定 CA。binlog 拒绝错误 CA 和错误主机名，随后用正确的固定 CA 重连。PostgreSQL 目标通过同一机制建连。上传不受信任的新版本后，任务继续使用已固定的旧版本。
- openGauss 7.0.0-RC3 通过快照、逻辑复制、外置 PostgreSQL 日志和目标写入。
- 本机三投票节点测试关闭 Ratis Leader 后，在新的执行目录从存活节点读取固定 CA，并用原外置日志恢复增量。在本机 Docker 的三个独立 Controller 容器中，A 与 B 模拟两个执行宿主机，C 仅投票并参与数据复制。验收逐一停止 A、B 的整个容器，每次同时失去控制进程、执行进程和数据副本。存活多数派提供原 CA，任务双向接管后继续原检查点，无重复写入，两个接管事件均有审计。真实物理跨宿主仍待复验。
- Worker 启动授权测试覆盖配置投影变化、关联角色错误和不受支持的引用位置。更换固定 CA 保留连接的物理身份。
- SQL Server 2022 通过启用 CDC 的真实快照和增量同步，并用固定 CA 写入 PostgreSQL。
- Oracle Free 23.26.4 配合 Oracle Thin 19.33 通过 TCPS 连接测试、对象浏览、管理员 SQL、错误 CA 和主机名拒绝，以及 Worker 的快照和增量写入。修复了建表时丢失目标产品标识导致的 ORA-00902。普通连接也通过数字、Unicode、JSON 和无主键表同步。Oracle Thin 23.26.4 在 Linux Docker 私有网络通过相同的 Controller 和 Worker 检查。macOS 经 Docker 发布端口的 TCPS 握手仍返回 ORA-17002。

### 重现 Ratis 自动接管

使用构建后的运行时 JAR，在本机 Docker 环境运行以下命令。

```sh
python3 tests/ratis-worker-recovery.py --managed-auto-failover --with-managed-ca --isolated-controllers
```
