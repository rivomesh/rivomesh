# Rivomesh

[English project guide](docs/en/repository-layout.md)

独立的 Java/Maven 数据同步平台，包名和 Maven groupId 为 `io.github.rivomesh`。项目处于首版开发阶段。

Rivomesh 提供一致性全量、日志增量和断点续传，支持逐库映射、同源多目标与自动建表。源端支持 MySQL binlog、PostgreSQL pgoutput 和 Oracle LogMiner 归档采集。管理端提供中英文配置、节点与任务管理、权限审计、事务审阅、受控跳过和对账修复。

## 启动

首版只支持 Eclipse Temurin 21 LTS。构建、Controller、Agent 和 Worker 均使用该版本。请先确认 `mvn -version` 和 `java -version` 均指向 Temurin 21。

```sh
./build/maven -s build/settings.xml -DskipTests package
export RIVOMESH_TOKEN='replace-with-at-least-24-random-bytes'
java -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar serve config/platform.yml
```

默认管理地址为`http://127.0.0.1:8080`。认证令牌由配置提供；配置生产HTTPS/Cookie/Origin后再开放访问。创建同步任务可用向导或导入[当前多库多目标配置](config/pipeline-v1.yml)。

## 仓库目录

```text
runtime/               同步引擎、CLI、管理 API 和控制台
connectors/jdbc/        隔离的厂商 JDBC 驱动模块
connectors/products/    按品类存放的产品实现、能力档案和品牌资源
config/                 任务配置示例
deploy/                 Linux、Docker Compose、Helm 和 Kubernetes 部署
docs/                   中英文手册、SDD 和验证证据
tests/                  服务集成测试、浏览器测试和验收命令
build/                  Maven 构建配置
tools/                  审计导出和留存工具
```

`./build/maven` 从产品目录发现模块，并组装默认发行包。新增适配器可从 Source、Sink、日志库契约和注册入口开始阅读。[仓库目录与接口](docs/zh-CN/repository-layout.md) · [测试入口](tests/README.md)

| 文档 | 中文 | English |
|---|---|---|
| 当前能力、完成项和限制 | [实施状态](docs/zh-CN/implementation-status.md) | [Status](docs/en/implementation-status.md) |
| 首次部署与控制模式 | [首版基线](docs/zh-CN/first-release.md) | [First-release baseline](docs/en/first-release.md) |
| SDD规格、任务、验收 | [规格](docs/sdd/001-control-recovery-compatibility/spec.md) | [Specification](docs/sdd/001-control-recovery-compatibility/spec.en.md) |
| 源码启动、IDE 调试、日志 | [本地开发](docs/zh-CN/local-development.md) | [Local development](docs/en/local-development.md) |
| UI/Linux/Docker/Helm/Kubernetes | [控制台与部署](docs/zh-CN/console-and-deployment.md) | [Console/deployment](docs/en/console-and-deployment.md) |
| PostgreSQL 17.12 / 18.7 源 | [配置与恢复](docs/zh-CN/postgresql-source.md) | [Configuration and recovery](docs/en/postgresql-source.md) |
| Oracle Free 26ai 单 PDB 归档源 | [SCN 快照、增量和恢复](docs/zh-CN/oracle-source.md) | [SCN snapshot, archive CDC and recovery](docs/en/oracle-source.md) |
| 源库版本、目标版本与能力标记 | [兼容矩阵](docs/zh-CN/compatibility.md) | [Compatibility](docs/en/compatibility.md) |
| 同步、映射、索引与恢复 | [同步手册](docs/zh-CN/pipeline.md) | [Pipelines](docs/en/pipeline.md) |
| 多节点与持久命令 | [全局控制](docs/zh-CN/global-control.md) | [Global control](docs/en/global-control.md) |
| 事务证据与提交确认 | [审阅](docs/zh-CN/failure-review.md)、[确认](docs/zh-CN/commit-acknowledgement.md) | [Review](docs/en/failure-review.md),[confirmation](docs/en/commit-acknowledgement.md) |
| 完整事务跳过与缺口 | [跳过](docs/zh-CN/transaction-skip.md) | [Skipping](docs/en/transaction-skip.md) |
| 采集故障、日志缺失与审批加列 | [采集恢复](docs/zh-CN/capture-recovery.md) | [Capture recovery](docs/en/capture-recovery.md) |
| 共同点缺口核验 | [核验与FAQ](docs/zh-CN/gap-verification.md) | [Verification and FAQ](docs/en/gap-verification.md) |
| 失败事务补偿 | [补偿操作](docs/zh-CN/transaction-compensation.md) | [Compensation](docs/en/transaction-compensation.md) |
| 手工补数据 | [录入与导入](docs/zh-CN/manual-correction.md) | [Manual correction](docs/en/manual-correction.md) |
| 故障恢复与切换 | [场景手册](docs/zh-CN/reconciliation-workflow.md) | [Recovery runbook](docs/en/reconciliation-workflow.md) |
| 对账与管理员修复 | [校验](docs/zh-CN/managed-validation.md)、[修复](docs/zh-CN/managed-repair.md) | [Validation](docs/en/managed-validation.md),[repair](docs/en/managed-repair.md) |
| 目标产品与能力边界 | [平台方案](docs/zh-CN/platform-design.md) | [Platform design](docs/en/platform-design.md) |
| 贡献与发布包清单 | [发布审查](docs/zh-CN/release-inventory.md) | [Release inventory](docs/en/release-inventory.md) |
| 当前验证范围 | [单一验证基线](docs/verification/README.md) | [Verification baseline](docs/verification/README.md) |

已实现的目标包括 MySQL、PostgreSQL、openGauss、达梦、金仓、OceanBase MySQL 模式、GBase 8c、GBase 8s、ClickHouse、Doris、Hive 及八类消息目标。PostgreSQL 17.12 和 18.7 已验证原逻辑槽故障切换。Oracle Free 已验证单 PDB 一致性快照、归档增量及原实例恢复。具体版本、部署模式和接管条件见[兼容矩阵](docs/zh-CN/compatibility.md)。商用分布式 GaussDB、OceanBase Oracle 模式、GBase 8a 和 GBase 8s 主备的验收边界见 [SDD 任务](docs/sdd/001-control-recovery-compatibility/tasks.md)。

## 开发迭代

仅修改应用层时，可先安装连接器模块，再单独测试应用模块。

```sh
./build/maven -s build/settings.xml -pl '!:rivomesh-app' -DskipTests install
mvn -s build/settings.xml -f runtime/pom.xml test
```

连接器源码或依赖变化后重新安装对应模块。实库测试的临时服务由 `tests/` 中的夹具管理。任务 YAML 和控制台向导统一使用 `formatVersion: 1`。[贡献指南](CONTRIBUTING.md)

### 构建产品组合

默认构建继续使用完整发行包。以下命令分别构建指定产品组合、单独的 PostgreSQL 连接器，以及只带本地存储的核心。

```sh
./build/maven -s build/settings.xml -pl :rivomesh-app -am -Dmaven.test.skip=true -Drivomesh.products.include=relational/mysql,relational/gaussdb,relational/opengauss,relational/oceanbase,relational/h2-database package
./build/maven -s build/settings.xml -pl :rivomesh-postgresql-connector -am package
./build/maven -s build/settings.xml -pl :rivomesh-app -am -Dmaven.test.skip=true -Drivomesh.products.include=none -Drivomesh.control.pgjdbc.external=true package
```

`rivomesh.products.include` 接受逗号分隔的产品目录名，也支持 `all` 和 `none`。自选组合输出 `*-selected-products.jar`。Maven 会构建选中模块的依赖，例如 openGauss 目前依赖 GaussDB，OceanBase 依赖 MySQL。H2 本地日志随核心构建，H2 Database TCP 连接器可选。核心默认包含共享控制库所用的 PG JDBC 客户端，自行提供该驱动时可设置 `rivomesh.control.pgjdbc.external=true`。如果所选产品依赖 PG JDBC，发行包仍会随这些产品装配驱动。现有 `rivomesh.products.external` 仍用于保留原有标准产品的外置发行包。

### 外置本地存储和消息恢复

标准包通过产品的构建声明装配 H2 本地存储与 Kafka V1 物理回执实现。可以单独构建这两个模块，并交给 JVM 的 classpath 装配。

```sh
./build/maven -s build/settings.xml -pl :rivomesh-h2-local-storage,:rivomesh-kafka-recovery -am package
./build/maven -s build/settings.xml -pl :rivomesh-app -am -Dmaven.test.skip=true -Drivomesh.products.include=none -Drivomesh.localStorage.external=true -Drivomesh.messageRecovery.external=true -Drivomesh.control.pgjdbc.external=true package
```

核心通过 `connector-api` 的消息恢复契约接入产品，Kafka V1 的原生回执和签名格式随 Kafka 产品的 `wire/` 模块装配。外置本地存储时，使用本地日志或启动控制台前需要提供 H2 本地 Provider 与 JDBC 驱动。外置消息恢复时，固定路由、物理回执和控制通知需要同时提供同版本的 Kafka `recovery` 和 `wire` 制品。接入 Kafka 数据源或目标时还需要 Kafka 传输制品及其依赖。缺失本地存储和物理回执实现分别返回 `EMBEDDED_STORAGE_PROVIDER_NOT_INSTALLED` 和 `PUBLICATION_RECEIPT_PROVIDER_NOT_INSTALLED`。

## 许可

Rivomesh 项目源码采用 Apache License 2.0。第三方组件沿用各自的许可与署名。Apache Incubator 筹备中的权属审查和分发要求见发布指南。[LICENSE](LICENSE) · [NOTICE](NOTICE) · [发布审查](docs/zh-CN/release-inventory.md)
