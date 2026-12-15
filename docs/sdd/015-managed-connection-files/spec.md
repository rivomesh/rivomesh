# RM-SDD-015 v0.1 · 文件管理与连接 CA

文件目录提供 PEM/CRT CA 证书、UTF-8 CSV 和 JSON。内容上限 1 MiB，上传新版本时校验当前版本。归档后的版本仍可下载，永久删除暂不开放。首期管理权限沿用连接管理员的权限边界，文件归属为当前部署。连接、文件和授权的失败均进入现有审计。

文件管理页提供 已支持的 JDBC 产品的引用示例。JDBC URL 使用驱动原生 CA 参数，值为 `rivomesh://files/<UUID>@<version>`。PostgreSQL、openGauss 和 GaussDB 用 `sslrootcert`，通过 Connector/J 连接的 MySQL、MariaDB、OceanBase、Percona Server、PolarDB 和 TiDB 用 `trustCertificateKeyStoreUrl`，SQL Server 用 `trustStore`，Oracle 用 `javax.net.ssl.trustStore`。建连前解析固定版本，按驱动需要准备 PEM 或临时信任库。已有 `rivomeshCa=<UUID>@<version>` 引用仍可读取。执行路径未接入时，应拒绝该用途。现有挂载式 TLS 配置继续有效。CSV 预览和导入另行交付。

- **MF-01** 管理员可上传、下载、归档不超过 1 MiB 的 CA、CSV 和 JSON，文件按版本保留，操作可审计，单机和 Ratis 存储保持一致。
- **MF-02** 文件页提供 JDBC 示例，连接页可在 JDBC URL 的原生证书参数插入托管文件引用，保存固定版本，发现重复和冲突参数时拒绝配置。
- **MF-03** 在 PostgreSQL、openGauss、MySQL、SQL Server 和 Oracle 的已支持用途验证独立 CA、主机身份、节点接管和轮换。

## 当前开放范围

连接测试、数据库对象、管理员 SQL、适用连接器的受限查询和受控写入使用固定 CA 版本。只读档案继续校验登录身份、授权范围及表定义，受控写入继续校验提交者、审批者和当前修订。已接入的同步任务通过连接修订引用固定 CA，可用于 PostgreSQL、openGauss、MySQL 和 SQL Server 源，五种数据库的 JDBC 目标，以及 PostgreSQL 和 MySQL 外置日志。执行节点在启动 Worker 前从文件目录读取指定版本，授权文件绑定任务配置投影，读取后删除。MySQL binlog 使用相同信任根并验证主机身份。任务配置和 JDBC 驱动入口会拒绝未解析的 CA 引用。归档保留既有引用。

## 在连接中选择 CA 证书

在「连接」中新增或编辑连接，启用源端或目标端，填写 TLS 地址。Kafka 请选择 SSL 或 SASL_SSL。点击「选择 CA 文件」，选择已有证书和版本或上传证书，点击「插入 CA 引用」，保存并测试连接。任务选择已保存的连接。每个角色单独绑定固定版本，上传新版本不会自动切换已有引用。更换 CA 时重新输入凭据。

Kafka, Pulsar (`pulsar+ssl://`), RabbitMQ (`amqps://`, `rabbitmq-stream+tls://`), NATS JetStream (`tls://`), EMQX (`mqtts://`), ActiveMQ Classic (`activemqs://`), Artemis (`artemiss://`), Redis Streams (`rediss://`), IBM MQ (`ibmmqs://`).

引用格式为 `rivomesh://files/<UUID>@<version>`。仅用于验证服务端证书。请勿上传客户端私钥。
