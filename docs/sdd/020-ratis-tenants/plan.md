# RM-SDD-020 · Ratis 集群租户与登录

CT-01–03 先核对各入口账号目录，保留独立备份。共享认领仅用于空目录。禁止自动合并本地账号或重写已有策略。

CT-04–07 以 Ratis 账号修订和节点策略校验请求。归属、资源和审计在同一事务提交。逐项通过跨节点、撤权和隔离测试后开放对应菜单。候选包演练后再关闭条目。

## 单节点对照

同一份授权样本分别以平台管理员、租户管理员、指定资源成员及无权限成员运行。在 A 登录，B 写入，C 读取。更换入口、重启执行节点、撤销角色后重试，核对业务结果、权限边界和审计。只返回菜单、空列表或只读摘要不能判定功能等价。

| 范围 | 必测操作 | 集群附加验证 |
|---|---|---|
| 账号和登录 | 令牌、密码、组织登录、租户切换、角色和注销 | 会话及撤权跨节点，混合账号目录拒绝切换 |
| 连接与文件 | 新建、编辑、测试、归档、凭据轮换、版本、下载及使用 | 归属、配额和并发写入 |
| 同步任务 | 创建向导、导入、详情、启停、指标、校验、DDL 审阅、变更和恢复 | 执行节点分配、迁移、故障恢复与请求去重 |
| 数据工作区 | 目录、查询、提交、审批、执行、取消及历史 | 按执行节点路由，断线不重复执行 |
| 安全审计和消息 | 筛选、导出、原始 SQL、通知及已读 | 明细只在原节点解密，按租户重新鉴权 |
| 平台运维 | 系统配置、连接器能力、指引、节点状态 | 多数派、选举、节点操作与故障切换 |

CT-09 固定外部地址，HTTP 仅在部署配置显式开启，禁止从请求头推导回调目标。回调地址变更后重新授权登录。

## 部署与外部入口

- CT-10 复用 Helm 渲染单机或集群。按命名空间、发布名、内部 DNS 后缀和序号签发逐节点证书，校验双向 TLS 用途。私钥在本地生成，禁止覆盖原输出。
- CT-11 将监听、Service、NodePort 和浏览器地址分别配置。用 Nginx 实测去除前缀，分别验证保留前缀和去除前缀的页面、会话和组织登录。外部 URL 固定，内部复制地址不受影响。

## 复现租户恢复测试

在仓库根目录执行。需要本机 Docker、已下载的 `postgres:17.12`、Node.js 和 Chrome。把 `RIVOMESH_CHROME` 指向浏览器可执行文件。省略此变量时只测试接口与 Worker。

```sh
RIVOMESH_CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" \
  sh tests/tenant-postgres-recovery.sh -pl :rivomesh-app -am
```

测试使用临时数据库和三个本地节点，核对停机期间的更新、原复制槽和日志代次，确认清表和插入获批后目标回执只增加一笔。浏览器代理保持地址不变并切换后端节点。正常关闭 B 后，经 C 刷新并在 A 检查会话。主节点突发故障需要另行演练。

## 单机对照与主节点突发故障

使用 JDK 23、Node.js 22、Python 3 和 Chrome，在仓库根目录执行。脚本创建临时控制目录、账号和端口，仅向本次启动并经选举日志确认的主节点 JVM 发送 SIGKILL。浏览器始终使用同一个本机入口。测试结束后清理临时目录。

```sh
./build/maven -s build/settings.xml -pl :rivomesh-app -am -DskipTests package
RIVOMESH_CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" \
  node tests/ui/browser-ratis-election.mjs runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar
```

对照覆盖租户管理员、查看者、任务操作员、数据开发者、变更审批员、审计员、文件下载、文件管理、文件使用、无授权成员以及自定义任务只读角色。集群通过一个存活节点创建停止状态的任务，经另一个节点读写。Worker 首次启动前，恢复检查应返回 HTTP 409 和 `SOURCE_REVIEW_REQUIRES_CAPTURE_ERROR`。实际审批和重放由 PostgreSQL 测试验证。

### 跨节点修改与恢复

- 从第二入口读取连接引用，核对当前版本后预览并提交重绑。集群命令只携带连接引用，由任务所属节点解析凭据。等待最终回执并重读版本。只读账号和其他租户的连接均须被拒绝。
- 新增目标时，保留原有绑定并只追加一个授权目标。由所属节点审阅停机状态和日志位置。未初始化的日志不得返回审批凭据，伪造摘要不得修改版本。正向测试需要支持所属节点追加的消息目标和外部日志。 在隔离环境运行 `TenantPostgresRecoveryTest.sharedTenantAppendsRedis`，核对停机后租约到期、跨节点提交和原回执不变。
- 在重绑前记录配置版本，在重绑后用旧版本提交 GaussDB DDL 审批，核对版本冲突和任务版本。真实审批另须核对事务摘要、订阅行流、下一事务边界、目标表结构和恢复后的位置。测试中的 PostgreSQL 截断重放仅覆盖共享审批路径。
- 在仓库根目录运行 `python3 tests/gauss/cluster-ddl-model.py`。使用本机 Docker 和已缓存的 PostgreSQL 17.12 镜像。脚本在独立 JVM 中用只读测试驱动模拟 GaussDB 集中式 B 复制槽，运行三个 Ratis 节点、真实的任务日志和临时 PostgreSQL。检查结束标记 `CT08_DDL_OK`。该测试不覆盖分布式 CN、真实网络与复制槽确认。

### CT-08 分布式 GaussDB 实库验收

`GaussCnTenantAcceptanceTest.realCoordinator` 仅用于可丢弃的独立环境。使用当前支持的分布式 CN 版本 505.2.1.SPC0800、独立测试库、专用 CSN 槽和空闲测试账号。测试会推进槽、修改源表并插入数据。禁止使用业务槽或复用上一次的测试现场。每轮使用新夹具。测试结束会销毁临时控制器、任务日志和 PostgreSQL 目标，源库、源表和槽由测试环境负责人另行清理。

1. 在名称以 `ct08_` 开头的隔离测试库中准备 `ct08.orders(id bigint primary key)`，设置 `REPLICA IDENTITY FULL`，只保留一行 `id=17`。准备以 `ct08_` 开头的独占 CSN 槽，记录初始 CSN。停止其他写入。账号须能读各主 DN 槽、执行复制、向测试表添加列和插入数据。
2. 在仓库外建立权限为 0600 的 JSON 文件。字段为 `endpoint`（单个 CN 的 `jdbc:postgresql://host:port/ct08_db`）、`database`、`username`、`password`、`slot`、`startCsn`（十进制字符串）及 `replicationPort`（数字）。禁止向仓库或验收记录写入凭据。
3. 使用本机 Docker、已缓存的 PostgreSQL 17.12 镜像和 JDK 21 或以上版本。仅在确认测试库可改写后运行下方命令。检查测试报告中实库用例确实执行且未跳过。

```sh
RIVOMESH_CT08_CONFIG="$HOME/.config/rivomesh/ct08.json" \
RIVOMESH_CT08_LIVE=ALTER_DISPOSABLE_FIXTURE \
./build/maven -s build/settings.xml -pl :rivomesh-app -am \
  -Dtest=GaussCnTenantAcceptanceTest -Dsurefire.failIfNoSpecifiedTests=false test
```

通过条件包括全量基线、真实 ADD COLUMN 中断、跨入口审阅及重复审批、关闭 B 后 A/C 保持多数派、恢复并复制第二行、源目标结构及两行内容核对。停机后各主 DN 需空闲，确认 CSN 与任务日志持久化 CSN 相等且越过 DDL 位点。关闭 B 用于验证入口切换，任务所属节点 A 保持运行。

选主后平台角色撤权压力复测可在上文的浏览器测试命令前设置 `RIVOMESH_ROLE_TEST_ROUNDS=12`。每轮变更会话策略，轮换读写入口，并在撤权后检查三个入口都拒绝再次写入。
