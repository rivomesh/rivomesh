# Oracle、openGauss 与分布式 GaussDB

| ID | Acceptance | Status | Evidence |
|---|---|---|---|
| AC-OG-01 | 可从保存的 Oracle 连接设置日志 Schema，并在原存储重启后从原断点恢复。 | DONE | Oracle Free 已验证日志存储与目标的重启、回滚和续传。 |
| AC-OG-02 | openGauss 日志和目标重启后恢复原任务代次、快照、回执与未投递事务。 | DONE | openGauss 7.0.0-RC3 已验证目标和外部日志重启。 |
| AC-OG-03 | 验证 PG 模式单主的导出快照、pgoutput 增量、断点恢复及原槽缺失保护。 | DONE | 实库多表快照、增量、原槽恢复和丢槽拒绝均通过。 |
| AC-OG-04 | 以商用多 CN/DN 实例验证原生采集、分布写入、事务回执和日志恢复。 | PARTIAL | 已复验分布式目录、哈希分布与回执模型。GaussDB 开发版 507.0.T1 B 模式通过原存储重启和双 TCP 入口恢复。商用多 CN/DN 待验收。 |
| AC-OG-05 | 按版本补验目标写入、日志事务、Oracle Wallet 源端采集和真实主备恢复。 | PARTIAL | Oracle Free 单 PDB 已复验归档源和目标。ojdbc8 19.33 通过 TCPS 源与目标连接测试。ojdbc11 23.26 的 TCPS 握手及 Wallet CDC 仍待验收。 |
| AC-OG-06 | 从开发容器验证 openGauss 和 GaussDB 开发版连接及目录。GaussDB 开发版可写入并使用外部日志，保留原回执，地址中断后自动续传。 | DONE | 两条连接均通过实际部署 API 检查和目录浏览。GaussDB 开发版的外部日志与业务回执在原存储重启后保留。断开第一个 TCP 地址后，同一 Worker 从第二地址续传并将原回执推进一次。 [夹具](../../../tests/opengauss-index-native.py) |
| AC-OG-07 | 统一源、目标与日志产品标识。旧连接保留凭据和修订，旧任务沿原回执启动，单机全量源可选表并可重启。 | DONE | 开发容器已复核旧连接、单机拓扑与浏览。实库快照落到 PostgreSQL，重复启动未产生额外记录。 |
| AC-OG-08 | 目录投影与全量同步将 VARCHAR、VARCHAR2、NVARCHAR2 映射到等长度 VARCHAR，CLOB 映射到 TEXT，并说明字节和字符差异。 | DONE | 实库核对四种列类型、长度、UTF-8 中文数据及 CLOB 内容。开发容器返回相同的投影与长度提示。 |
| AC-OG-09 | 按华为文档区分集中式、主 DN 采集和 CN 强一致解码，明确输出插件、事务边界、位点持久化和实库验收。 | DONE | [Plan](plan.md) |
| AC-OG-10 | 单独报告主库、兼容模式、编码、WAL 和订阅设置，并为失败项提供责任人、验证 SQL、修复示例和复检入口。 | DONE | 本机实库发现 A 模式和逻辑订阅关闭。Java 与控制台测试覆盖逐项提示、未知状态和重新检查。 |
| AC-OG-11 | 用华为集中式 LSN SQL 记录格式验证事务边界、持久化后确认、未提交事务保留及确认丢失重放。 | DONE | 文档形状夹具与模拟确认流程通过。实际 JDBC 槽、类型投影和任务接入仍待商用实例验证。 |
| AC-OG-12 | 集中式商用 GaussDB 为仅增量消息目标读取原槽，校验完整行和持久化位点，并在实库验证同槽续传。 | PARTIAL | 集中式商用 GaussDB 到 PostgreSQL 的存量任务复用原槽和日志，在部署后恢复增量。模拟 JDBC 测试通过确认断线重放及槽归属校验。消息目标及实库受控断线验收待完成。 |
| AC-OG-13 | 分布式 GaussDB 连接登录成功时单独显示采集支持限制，并提供 DBA 核查版本与拓扑的提示。 | DONE | 开发容器以实际 UAT 分布式连接复测。登录和数据库范围通过，单独报告采集限制。开发版全量连接维持原档案。 |

## 2026-12-03 商用连接只读复验

- **集中式，AC-OG-12。** 开发实例保留原连接修订、专用 LSN 槽和本地日志。存量 PostgreSQL 目标任务在热修部署后恢复，已完成 9 张表的快照，采集和目标确认序号均为 244，待应用事务为 0。源端只读预检确认集中式 UTF-8，支持全量、增量及全量切增量。受控全量切点、业务写入后的逐条核对、源槽确认断线和外部日志接管仍需可写的独立测试环境。 [热修验收](../006-connector-architecture-and-console/acceptance.md#2026-12-03-gaussdb-删列修复与-csi-发布验收)
- **分布式，AC-OG-04。** 从 Worker 的网络复验绑定连接的三个 CN。三个 CN 的 SQL TCP 8000 均可达，配置使用的复制端口 8001 均连接超时。暂停任务绑定的连接修订已变更，按已固定修订预检报告 `CONNECTION_REVISION_CHANGED`，按当前连接修订预检报告 `CONNECTION_AUTHENTICATION_REJECTED`。历史记录分别包含 `28000`、`08001` 和主 DN 核对被拒绝。完成原 CSN 接管与跨分片验证需要有效的测试连接、Worker 可达的 CN 复制入口、可核对全部主 DN 槽位的账号，以及专用测试 Schema 和复制槽。 [华为逻辑复制](https://support.huaweicloud.com/distributed-devg-v10-gaussdb/gaussdb-12-0100.html) · [华为 EXECUTE DIRECT](https://support.huaweicloud.com/intl/en-us/distributed-ref-v10-gaussdb/gaussdb-08-0333.html)
- **隔离模型。** PostgreSQL 17.12 模型复验存量表接管、提交请求丢失和提交响应丢失，并在原目标回执上恢复到确认序号 2。外部日志模型核对两任务的持久日志、原位点和订阅回执，各自在相同日志上从序号 1 续到 2。 [存量表模型](../../../tests/gauss/distributed-baseline-model.py) · [外部日志模型](../../../tests/gauss/distributed-journal-model.py)
- **目录与解码回归。** PostgreSQL 17.12 目录模型验证已识别的直连 DN 可读结构，未知节点被拒绝，直连 DN 仍被写入档案拒绝。Java 21 定向回归通过 40 项，覆盖 LSN 确认丢失后的重放、CSN 顺序、分片槽核对和复制槽准入。三个模型使用候选 JAR SHA-256 `ba6537f50608877a29451267af2ece96259662d9d5e43b60b3e628236a3187e6`。 [目录模型](../../../tests/gauss/distributed-catalog-model.py)
