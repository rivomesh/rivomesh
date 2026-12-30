# 控制台、多任务与部署

更新：2026-11-22。English: [Console and deployment](../en/console-and-deployment.md)。本页描述已实现功能；完整规划见[平台方案](platform-design.md)。

## 运行边界

每份任务在独立 Worker JVM 中运行，可限制堆大小和并发数。任务 YAML 使用 `formatVersion: 1`。向导展示控制器已开放的源和目标。 [运行手册](pipeline.md) · [版本矩阵](compatibility.md)

Web 工作台支持中英文切换、创建向导、连接/源对象检查、启停、共享暂停/恢复、运行/全量/积压状态及操作记录。已提供独立 VIEWER/OPERATOR/ADMIN 令牌身份；ADMIN 可编辑配置、轮换凭据及恢复版本。已提供逐行校验和共同暂停点的审阅修复；失败事务的补录、跳过和接管按具体目标档案启用。详见[校验](managed-validation.md)、[修复](managed-repair.md)。

默认控制范围为本机；可选 `cluster.sharedAccess=true`、`cluster.sharedTasks=true` 启用固定owner全局任务控制。任一入口可管理授权的远程任务，并区分持久接受、实际结果和未知状态。启用、独立目录/密钥、升级拒绝及Helm/原生双节点配置见[全局控制手册](global-control.md)。已验收的 Ratis 自动接管范围见下方的任务日志档案。

### 固定成员 Ratis 档案

Ratis 控制面可使用每节点独立状态目录与内嵌 H2。Linux 和 Docker 可用 `cluster.ratis.peers` 在同一网络命名空间内配置回环端口。使用独立主机或容器地址时，配置 `cluster.ratis.peerAddresses` 与双向 TLS。每个节点用该集群专用 CA 签发的独立证书，证书 SAN 包含对应的通告主机名。日志与恢复操作见 [Ratis 实施及运维手册](../sdd/003-ratis-control/plan.md)。

Helm 使用 `ratis.enabled=true`，原生 Kubernetes 使用 [rivomesh-ratis.yaml](../../deploy/kubernetes/rivomesh-ratis.yaml)。两种方式均使用 StatefulSet、每节点独立 PVC 和用于 Raft 的无头服务。首次创建时选择副本数。保留域名、节点名与 PVC 身份，受控变更成员名单的流程在 T-RT-05 验收。

### 控制集群执行

用管理员账号从任一可用的 Ratis 控制台进入 **节点**。节点卡片的 **暂停此节点的任务** 会收回该节点上托管 Worker 的执行权限，其他节点继续执行自己的任务。也可以在节点的任务列表中单独暂停任务，命令会校验任务当前的所属节点和修订。拥有集群全局权限的管理员可以 **停止全部任务**，包括当前离线节点重启后尝试启动的任务。**解除集群停止** 会保留节点级暂停、任务自身的暂停或停止状态。

操作回执确认 Ratis 已持久提交策略。节点状态显示 Worker 正在退出或已经退出。失联节点收到新状态或原执行租约到期后会失去执行权限。人为暂停节点会保留任务归属，方便解除后在原节点续传。集群执行控制适用于控制台托管的 Worker。已部署 Ratis 集群应先将所有成员升级到包含此策略的版本，再启用集群暂停操作。

启用了 Ratis 跨节点任务命令的集群可从任一控制台发起日志对象迁移。管理员先停止任务。任务详情识别旧日志布局时会显示迁移操作，命令由原所属节点执行并保留跨节点可查回执。PostgreSQL 独占日志已验证所属节点重启后继续迁移并从原位点续传。

日志和目标共用同一个 PostgreSQL 数据库时，Ratis 控制台可在任务停止后预览并提交普通表改名或跨 Schema 移动。集群先预留变更涉及的命名空间，所属节点在同一数据库事务内更新物理表和回执。目标被其他任务占用时拒绝切换。确认回滚后释放临时预留，成功后沿用已有回执和位点。

### 投票成员与容错

| Ratis 投票成员数 | 提交控制操作所需在线票数 | 可同时失联的投票成员数 |
| --- | --- | --- |
| 1 | 1 | 0 |
| 2 | 2 | 0 |
| 3 | 2 | 1 |
| 4 | 3 | 1 |
| 5 | 3 | 2 |

低于多数派时，集群拒绝提交控制操作，托管执行会随着租约到期而停止。恢复多数派后，可以读取原策略和回执。若要求两个执行节点中掉一个仍可操作，部署两个执行成员和一个纯投票成员。若要求三个执行节点中掉两个仍可操作，则部署三个执行成员和两个纯投票成员。四、五个执行节点分别需要三个、四个纯投票成员，才能承受只剩一个执行节点且额外投票成员都在线的场景。[Raft 论文](https://raft.github.io/raft.pdf)

Linux、Docker 和手工 Kubernetes 配置可以在所有成员上设置同一份 `cluster.ratis.voterOnlyNodes: [voter-c]`。Helm 可设置 `ratis.voterOnlyOrdinals`，例如三成员集群使用 `--set 'ratis.voterOnlyOrdinals={2}'`，将序号 2 的 Pod 配置为纯投票节点。该节点参与 Raft 投票、保留控制日志，并可提供控制台入口，任务执行容量为 0。每个投票成员使用独立持久卷，生产部署应将容错所需的投票成员分布在相应的故障域。

Ratis 控制多数派保存集群策略、任务归属和操作回执。默认使用固定归属及本地持久卷。MySQL → PostgreSQL 全量加增量任务创建时，可在 Ratis 控制台的 **同步日志存储** 区域勾选 **启用任务自动接管**。具备控制多数派、数据多数派和执行容量时，任务可以在所属节点及日志卷丢失后自动迁到其他节点。[自动接管配置与运维手册](../sdd/003-ratis-control/plan.md)

### 按节点数量配置

| 部署场景 | 首次配置 | 故障后控制操作 |
| --- | --- | --- |
| 单机 | 使用默认平台配置及一个持久目录。需要单成员 Ratis 时，将成员表和副本数设为 1。 | 原节点和原持久卷恢复后接续任务。 |
| 双投票节点 | 两个节点使用同一成员表和集群 ID，各自设置节点 ID、持久目录及证书。 | 两票都在线才能提交。一节点离线时等待原节点用原卷恢复。 |
| 两执行节点加一纯投票节点 | 成员表列齐三节点，把第三节点设为纯投票。 | 两票在线可提交控制操作。任务接管仍需满足任务的日志与执行条件。 |
| 三到五个投票节点 | 每节点保留独立卷，按现场故障域分布投票节点。 | 三票集群需两票，四票或五票集群需三票。 |

**Linux**。单机使用 [Linux 服务](#linux-服务) 的安装配置。初建双节点或多节点时，从 [Ratis 双向 TLS 示例](../sdd/003-ratis-control/plan.md#在独立地址之间启用双向-tls) 填写同一份 `cluster.ratis.peerAddresses`。站点地址、节点 ID、证书和状态目录按节点设置。每台主机通过原服务命令加载自己的 `platform.yml`。按需在所有成员的配置中设置同一份 `voterOnlyNodes` 名单。

**Docker**。单机用下文 [Compose 示例](#docker)。按主机部署 Ratis 时，从 [容器平台配置](../../deploy/container-platform.yml) 生成各自的 `platform.yml`，保留容器端口和数据路径，加入上面的 TLS 和成员表。将配置、证书和私钥挂载给该节点，使用独立的 `/app/data` 卷。Raft 端口发布到节点私网地址。下例的 `RATIS_PRIVATE_IP` 是本机私网 IP。私有 `platform.env` 提供控制台令牌和 Ratis 命令密钥，配置、证书和节点私钥须可由容器 UID 10001 读取。

```sh
docker run -d --name rivomesh-node --env-file ./platform.env \
  -p 127.0.0.1:8080:8080 -p "${RATIS_PRIVATE_IP}:19111:19111" \
  -v "$PWD/platform.yml:/app/config/platform.yml:ro" \
  -v "$PWD/tls:/app/config/tls:ro" \
  -v rivomesh-node-data:/app/data rivomesh:0.1.0-SNAPSHOT
```

**Kubernetes**。按 [Secret 和证书准备步骤](../sdd/003-ratis-control/plan.md#使用-helm-或原生-statefulset) 初始化。Helm 首次部署时通过 `ratis.replicas` 选择 1–5 个成员。下例让序号 2 只投票。原生部署可直接使用三投票成员的 [现成清单](../../deploy/kubernetes/rivomesh-ratis.yaml)，或用同样配置渲染后交给 `kubectl`。已初始化的集群扩缩容使用 [成员变更流程](../sdd/003-ratis-control/plan.md#在界面变更-ratis-投票节点)。从下面两种部署方式中选择一种。

```sh
# 使用 Helm 部署
helm upgrade --install rivomesh-raft deploy/helm/rivomesh -n rivomesh \
  --set ratis.enabled=true --set ratis.replicas=3 --set 'ratis.voterOnlyOrdinals={2}'

# 渲染后使用 kubectl 部署
helm template rivomesh-raft deploy/helm/rivomesh -n rivomesh \
  --set ratis.enabled=true --set ratis.replicas=3 --set 'ratis.voterOnlyOrdinals={2}' > rivomesh.generated.yml
kubectl -n rivomesh apply -f rivomesh.generated.yml
```

首次启动从 **节点** 核对成员身份、执行角色和在线票数，并检查 `/readyz`。控制投票解决命令提交，使用本地任务日志的自动接管还需要配置独立数据组、多数派和有空闲容量的执行节点。每个 Raft 成员使用自己的卷，原节点恢复时重用其原卷和身份。

## 本机启动

从源码启动、IDE 调试、单任务前台运行和日志级别见[本地开发与日志](local-development.md)。

Maven 构建、Controller、Agent 及各 Worker 统一使用 Eclipse Temurin 21 LTS。

```bash
./build/maven -s build/settings.xml verify
export RIVOMESH_TOKEN="$(openssl rand -hex 32)"
# 如任务使用密码环境变量，在启动平台前一并设置 MYSQL_PASSWORD / GAUSSDB_PASSWORD。
java -Xmx128m -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar serve config/platform.yml
```

访问 http://127.0.0.1:8080，用 RIVOMESH_TOKEN 的值登录。默认仅监听本机；令牌至少 24 字节，不能放在 URL 中。远程访问通过合适的 TLS 入口或隧道；控制台自身当前提供 HTTP。

界面创建不会自动启动任务。先执行“检查连接与对象”，再启动；检查读取源结构并验证目标连接，不执行建表，也不替代启动时的目标空表、DDL/复制权限验证。当前向导只配置已有运行适配器，高级主备地址等参数可通过文件导入。

## 独立连接目录

管理员通过 **连接** 添加数据库、分析库或消息系统地址，凭据使用专用字段保存。MySQL 可以只填服务器地址，Oracle 可用服务名或 SID。修改地址或账号时需要重新输入凭据，或明确清除旧凭据。

支持的 JDBC 连接可浏览库、schema、表、字段及有限样例行。生产同步的采集和写入权限由数据流的 **检查连接与对象** 继续验证。

支持数据工作区的连接保存后即可按授权使用。仅用于工作区时，源端和目标端都可不选。源端和目标端共用连接账号。如需不同的最小权限账号，请为同一地址分别创建连接。openGauss 与分布式 GaussDB 分别提供连接档案。新建向导可读取源端结构，预览目标列类型和消息格式。

新建任务时可在源和各目标选择保存的连接。连接身份、角色和修订与任务配置一同保存。停止或暂停任务后，通过 **配置和历史** 预览并保存连接变更。原来的任务身份、路由和管理 schema 须与候选一致。连接更新后，已有任务在明确采用新修订时才会使用它。跨环境复制任务时，用导出的 V1 配置和接收环境的凭据。

所有连接器直接使用账号或角色的连接范围。只读、变更申请、审批、直接执行分别检查，无需在连接上再开放工作区或勾选数据类型。审批不授予读取业务数据的权限。升级后，已有全部连接授权覆盖相应连接器支持的操作，包括原先未开放的内容。请复核角色范围。跨库写入限制和数据库自身权限仍生效。

“列出逻辑库”使用 INFO 显示单机 DB 0 和有键的库，最多 100 个。集群或无法确认单机模式时不执行 SELECT。“实例指标”按当前节点显示采样时间、内存字节、连接数和累计命中率，无样本时显示暂无数据。指标和列库需要 Redis 账号可执行相应 INFO 命令。

在键目录填写通配符、选择类型后扫描，可按冒号分组。展开键并点 `TYPE`，字符串可用 `GET` 或 `HEX` 读取前缀，Hash、List、Set、ZSet 可点“查看集合内容”逐页读取。含空格的键可直接点选。命令补全仅提示支持的只读快捷命令和已加载的单词键名。`KEYS *` 仅发起一页 `SCAN`，空页仍可能有下一页。分页期间若集合发生变化，结果可能重复或遗漏，请重新扫描。

MongoDB 在“加载集合”后展开集合，填写等值筛选字段、类型和匹配值。返回字段用逗号分隔，默认全部，MongoDB 默认保留 _id。文档详情以扩展 JSON 展示 BSON 类型。读取索引需要数据库账号具备 listIndexes 权限。分组按 _id 升序取前 500 条匹配文档，仅按一个顶层字段统计，不能当作全库统计。

有变更申请或直接执行权限时，打开 MongoDB 文档变更，选择新增、替换或删除，填写 `集合/主键`，例如 `orders/123`。主键支持 Int32 或 24 位小写十六进制 ObjectId。新增时填入模板，替换或删除时先读取完整原文档。使用规范扩展 JSON，`version` 必须为 Int64，新增从 1 开始，替换时自动加 1。每次预览一份文档，原文档和新文档各最多 8192 个字符。替换会移除新文档中省略的字段。预览后按权限提交申请或直接执行，申请通过后仍需执行。若集合被重建或文档在审批期间变化，请重新读取并生成预览。数据库账号需要列出集合、读取和对应的写入权限。普通集合以外的视图、固定集合和时序集合不能编辑。

受限查询历史按租户、账号、连接修订、查询配置和所选数据库隔离。升级前的混合历史无法可靠归属到具体数据库，历史面板不再显示这部分记录。原审计记录保留。

EMQX 5.8.8 使用独立的仅源端管理连接。地址填写 HTTPS 管理接口根地址，账号和密码分别填写 API Key 和 API Secret，使用系统信任的证书。仅 127.0.0.1 可使用 HTTP。普通 MQTT 连接继续用于同步。工作区显示节点和消息指标、客户端与会话、订阅和当前路由。每页最多 50 项，每次响应最多 1 MiB，不读取消息正文。

- Kafka 展开主题后输入已知消费组 ID。分区末端位点减去提交位点得到位点差，实际消息数可能不同。间隔 1 到 60 秒刷新同一页可比较位点变化速率。缺失的提交位点不会按零计算。
- Redis Streams 展开流和消费组可查看消费者数量、最后投递 ID、已投递待确认数和未投递数。服务端无法提供 lag 时显示缺失。查看不会确认消息或读取正文。
- NATS JetStream 展开流和消费者可查看未投递、待确认、重投消息数和等待拉取的请求数。查看不会创建消费者。

消息目录中展开主题，填入主题定位示例后点“按位点查询”。填写分区、起始位点和 1 至 25 条的上限。Kafka 使用十进制位点，Pulsar 使用 ledgerId:entryId。此表单不改动编辑器草稿，不展示正文，不提交消费位点。

**Kafka 消费组位点**。先停止消费组所有实例，记录目标主题、分区和已提交位点。在工作区展开“调整消费组位点”，输入消费组、主题、分区、原位点和新位点，点击“预览位点变更”。核对方向和范围后，按授权申请或直接执行。审批由其他人完成，申请人负责执行。只读账号无法变更位点。

例如原位点为 120，改到 100 后重新启动消费组会从 100 开始读取，已处理过的消息可能重复处理。改到 140 会跳过中间消息。执行期间保持消费组停止，避免其他管理工具同时改位点。刷新目录核对提交结果后再启动。遇到结果未知或回读失败时，先向 Broker 核实，避免重复提交。

需要检查消息结构时，在“按位点查询”表单勾选“本次抽样查看脱敏结构”。结果增加脱敏结构和截断标志两列。每条最多读取 6000 字节用于展示，字段名和值替换为圆点。再次打开表单时默认关闭。只有 Kafka 已停止消费且存在已提交位点的消费组可以申请回退重放或前移跳过。

Pulsar 目录中可以直接填写租户、命名空间或完整主题名。列举全部租户被拒绝时，仍可尝试已授权路径。连接测试通过不保证有权限列出主题。读取目录不会创建订阅。

在启用源端角色的 Pulsar 连接上，有变更申请或直接执行权限的用户可展开消息发布表单。输入已有持久主题的完整名称（如 `persistent://public/default/orders`）、分区编号和最多 6000 字节的 UTF-8 正文。非分区主题填 0。审批人可以看到正文。预览后若主题末尾发生变化，请重新预览。若Broker已确认而回读失败，请按回执核对消息，避免重复发送。

Redis 7 字符串替换使用原连接的变更权限。单机模式下，有变更申请或直接执行权限的成员运行原生查询后，在结果区展开“预览字符串替换”，填写键名、完整原值和新值。核对预览后，选择提交审批或直接执行并再次确认。审批人选择同一连接，展开“字符串变更”查看原值和新值，通过或拒绝申请。批准后由原申请人刷新变更并执行。只读成员无变更入口。

申请最长有效 10 分钟，并受键的绝对过期时间限制。原值或过期时间变化时不会覆盖现值。关闭数据读取也会撤销替换能力。单机重启后，已提交且仍有效的申请和结果可从“字符串变更”刷新查看。仅做过预览的内容需要重新填写。重启不会自动执行已批准的申请。若执行响应丢失，请先核对审计和实际数据，勿直接重试。集群目前仅提供预览。

Redis 可读取所有支持的键类型、可访问的逻辑库、实例指标与脱敏慢日志。申请、审批、直接执行沿用各自的连接权限，写入限定连接默认库。Stream 详情按消息 ID 分页，只读取字段，不移动消费位点。

- 集合变更。命令行支持单成员 `HSETNX h field value`、`HDEL h field`、`SADD s member`、`SREM s member`、`RPUSH l value`、`ZADD z NX 2.5 member`、`ZREM z member`。只填入草稿，预览后再申请或确认执行。添加时若键不存在，会生成新建草稿。不能移除最后一个成员，删除整个键需显式使用 DEL。
- 跨页查找。在集合详情输入关键词，即时筛选当前页。按 Enter 最多向后查找 10 页，在首个匹配页停止。可以继续查找或返回上一页。查找只检查返回的可见内容，截断时停下，不保证完整遍历并发变动的数据。
- 实时指标。打开实例指标后选择「每 5 秒刷新」，可暂停或关闭。内存、客户端数、命中率和每秒操作数展示最近 30 次采样，各自按峰值缩放。后台标签暂停自动请求，切库清空趋势。

测试 JDBC 连接可使用当前节点，Ratis 集群也可选择在线执行节点。源端和目标端测试共用连接账号，结果显示执行节点、角色、修订和时间。Redis Streams 可使用保存的目标账号浏览直连逻辑库的流名称。Redis 账号需要 `INFO CLUSTER`、`SCAN`、`TYPE`、`XRANGE` 和流键读权限，指定数据库时还需要 `SELECT`。浏览只返回流名称。

打开 **浏览结构** 后，可按已启用的角色及在线 Ratis 执行节点浏览目录。库、schema、表、字段与协议对象分页返回，结果显示读取节点和连接修订。预览业务行由当前控制台节点执行，该节点需要能访问同一连接地址。

新建任务时，向导要求源、各目标及启用的外部日志选择已保存连接。缺少连接时可在向导内添加，保存后回到原任务草稿。Oracle CDC 分别引用 CDB 和 PDB 连接。受管 V1 请求只提交连接引用和同步设置。选定已保存连接后，可从旁边的浏览入口选取对象，填入同步源范围、表级路由的源表、Kafka 主题或 Redis 消息流。关系库的目标 Schema 和表名可直接填写。

已保存 MySQL 源使用单个 JDBC 地址。配置 Group Replication 时，在源用途填入其他成员，地址采用 `主机:端口`，然后选用该连接建任务。系统从固定连接修订加载同一组候选和凭据。替换成员地址时需重新输入该连接的凭据。JDBC 地址中的 `sslMode` 同时用于 binlog 采集，`VERIFY_CA` 与 `VERIFY_IDENTITY` 使用执行 JVM 的信任库。已保存任务可下载 **导出连接引用 YAML**，再用控制台 **导入** 加载。接收端需存在对应的连接 ID 和修订。

### 连接目录 V1 API

具有连接管理权限的账号可以使用下列只读接口。目录和对象详情须提供确切的连接修订、启用的用途 `SOURCE` 或 `SINK`，以及原生对象路径。Ratis 可指定获准的在线执行节点 `executorNodeId`。

| HTTP 路径 | 用途 |
| --- | --- |
| `GET /api/v1/connections` | 按 `after` 和 `limit` 列出连接。 |
| `GET /api/v1/connections/{id}` | 读取脱敏连接详情、用途和最近检查。 |
| `GET /api/v1/connections/{id}/catalog` | 按 `catalog`、`schema`、`table` 逐级浏览，使用 `next` 作为下一次请求的 `after`。 |
| `GET /api/v1/connections/{id}/relation` | 使用 `format=NATIVE` 或 `format=POSTGRESQL` 返回单个对象详情。 |

MySQL、PostgreSQL、Oracle、SQL Server、openGauss 和 OceanBase MySQL 租户支持原生对象详情。响应带连接修订、观测节点和时间。控制台通过 **查看结构详情** 切换两种格式。MySQL 和 OceanBase 原生请求省略 `schema`，PG 格式使用统一的 `public` 展示。列投影标出需要人工核对的类型映射。

原生目录已验证 Oracle Free 23、SQL Server 2025 17.0.5065.9，以及 A 兼容模式的 openGauss 7.0.0-RC3。openGauss 目录读取列注释、默认值、生成表达式、键、约束和索引详情。只有列级权限的账号只能看到获准列。视图定义需要对象所有者角色，外键的引用对象需要其 Schema 和表的读取权限。标记为不可用的项目包括标识列属性、更新时表达式和索引键属性。PG 格式保留 openGauss 的物理类型信息，标出依赖兼容模式的转换和没有明确映射的自定义类型。[openGauss 默认值和生成列表达式目录](https://docs.opengauss.org/en/docs/6.0.0-RC1-lite/docs/DataBaseReference/pg_attrdef.html)

本地安装 openGauss 镜像后，可使用 JDK 21 运行以下验收。脚本启动独立实例，并记录数据库版本、兼容模式和构建包的 SHA-256。

```sh
python3 tests/connection-catalog-opengauss-native.py \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java java --output /tmp/rivomesh-opengauss-catalog.json
```

OceanBase CE 4.3.5.6 已在 MySQL 用户租户验证列注释、生成表达式、键、CHECK 约束、索引、有权限的视图定义及 PG 格式。使用本地已安装的 CE 镜像可重复验收。[OceanBase MySQL 兼容性](https://en.oceanbase.com/docs/common-oceanbase-database-10000000001228196)

```sh
python3 tests/oceanbase-permission-native.py --probe-only --verify-catalog \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java java --output /tmp/rivomesh-oceanbase-catalog.json
```

KingbaseES V009R001C001B0025 和 GBase 8c V6 S1.3.0B19 已在 PG 兼容模式、UTF-8 及各自厂商 JDBC 下验证。目录按连接库和原生 Schema 划分。生成列及标识列按两种产品实际提供的字典字段识别。对象详情遵循列级授权，无法查看的外键引用会标记为不可用。PG 格式映射常用内置类型，自定义域需要单独确认。[KingbaseES 数据字典](https://help.kingbase.com.cn/v9/admin/reference/ref-database-parameter/static-data-dictionary/catalogs-overview.html) · [GBase 8c 兼容模式](https://www.gbase.cn/community/post/4011)

```sh
python3 tests/kingbase-permission-review-native.py --product kingbase --verify-connection-catalog \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java "$(command -v java)" --driver "$RIVOMESH_KINGBASE_JDBC" --output /tmp/rivomesh-kingbase-catalog.json
python3 tests/kingbase-permission-review-native.py --product gbase8c --verify-connection-catalog \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java "$(command -v java)" --output /tmp/rivomesh-gbase8c-catalog.json
```

DM8 已在原生兼容模式、UTF-8、区分大小写及达梦 JDBC 下验证。目录展示实际连接数据库，保留原生 Schema 和对象名。注释、默认值、视图定义和可见的约束及索引由账号的字典权限决定。外键引用对象按其自身权限展示，生成表达式和标识列属性会标明可用性。PG 格式保留小数精度并提示核对字符及时间语义。[DM8 数据字典查询](https://eco.dameng.com/document/dm/zh-cn/faq/faq-db-check)

```sh
python3 tests/connection-catalog-dm-native.py \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar --driver "$RIVOMESH_DM_JDBC" \
  --java java --output /tmp/rivomesh-dm-catalog.json
```

GBase 8a 9.5.3.28.12 和 GBase 8s V8.8 分别使用厂商 JDBC 和已保存的目标端账号读取目录。GBase 8a 按 `vcName` 指定的虚拟集群浏览可见数据库。将 database 作为 `catalog` 传入，省略 `schema`，PG 格式会用 `public` 展示 Schema。详情展示有权限的字段、注释、默认值和 `GLOBAL HASH` 等原生索引，视图定义需要 `SHOW VIEW`。分布键及关系约束标记可用性。[GBase 8a 系统目录](https://www.gbase.cn/community/post/3385) · [GBase 8a JDBC 下载](https://www.gbase.cn/download/gbase-8a?category=DRIVER_PACKAGE)

GBase 8s 的目录范围为当前连接库，使用对象所有者作为 `schema`。直接授权、PUBLIC 和已激活角色的读取权限决定可见对象和列。表级读取权限可查询普通索引及有权查看的键和约束。视图定义需要视图所有者或数据库管理员权限。目录隐藏 RivoMesh 回执表，排除受标签访问控制保护的表。PG 格式会提示核对字符整理规则与时间限定符。[GBase 8s 系统目录](https://docs.gbasedbt.com/gbase8s/sqr/ids_sqr_009.html)

```sh
python3 tests/connection-catalog-gbase-native.py \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar --java java \
  --driver-8a "$RIVOMESH_GBASE8A_JDBC" --driver-8s "$RIVOMESH_GBASE8S_JDBC" \
  --output /tmp/rivomesh-gbase-catalog.json
```

可提供一种或两种厂商 JDBC 驱动。夹具使用本地 ARM64 镜像，记录准确的数据库版本、镜像 ID、制品及驱动哈希。已验收 8a `9.5.3.28.12509af275af` 和 JDBC `9.5.0.10-build1`，以及 8s `GBase8sV8.8_AEE_3.6.3_3X2_1_783c8d` 和 JDBC 制品 `3.6.3.32`。部署时在需要执行目录查询的节点上配置对应的厂商驱动。

### 从 Docker 连接数据库

连接测试、浏览和同步均由 RivoMesh 执行节点访问配置的地址。同一 Docker 网络使用数据库服务名和容器端口。Docker Desktop 访问宿主机发布的端口时，使用 `host.docker.internal` 和宿主机端口。例如 openGauss 发布了 5432 端口时，可保存为 **openGauss** 连接 `jdbc:postgresql://host.docker.internal:5432/postgres`。请使用实际数据库名及对应账号。修改地址后重新输入密码并执行连接测试。多节点部署时，确保所有可能执行任务的节点都能解析并访问此地址。

遇到 `CONNECTION_EXPLORER_NETWORK_UNAVAILABLE` 时，检查执行节点、DNS、数据库监听或发布端口及防火墙。`127.0.0.1` 和 `localhost` 指向执行节点所在的网络空间。如果地址可达后提示产品不匹配，请核对项目所选的连接产品与数据库引擎。

在**连接**中统一选择 **GaussDB**，测试后可看到检测到的版本和拓扑。已验收的单机档案为 507.0.T1 构建 abb74b87、B 兼容模式，支持全量源、MySQL 目标和外部同步日志。使用 GaussDB 源时，任务选择**仅全量**。外部日志指定独立 Schema。源与日志都使用 GaussDB 时，选不同的数据库。已有连接保留原标识和修订。参见 [V1 样例](../../config/gaussdb-source-v1.yml)。

### 分布式 GaussDB 连接目录

在 **连接** 中保存分布式 GaussDB 协调节点地址，启用目标角色，然后选择 **浏览结构**。目录验证华为内核与当前协调节点，并在已连接数据库内按账号权限显示 Schema、表、视图和字段。原生和 PostgreSQL 格式都可查看分布方式、按原顺序排列的分布键与索引类别。列级账号只看到获准字段，分布键和索引详情需要表级读取权限。无法读取或解析的分布规则会标明状态。[华为分布目录](https://support.huaweicloud.com/intl/en-us/distributed-devg-v8-gaussdb/gaussdb-12-0980.html) · [华为索引字典](https://support.huaweicloud.com/eu/distributed-devg-v8-gaussdb/gaussdb-12-0944.html)

API 使用 `GET /api/v1/connections/{id}/catalog` 分页浏览，用 `GET /api/v1/connections/{id}/relation` 查看详情。传入 `role=SINK` 和保存连接的 `revision`，关系详情还需 `catalog`、`schema`、`table` 及可选的 `format=POSTGRESQL`。`nativeAttributes.distribution` 保留目录中的分布规则，`constraintsAndIndexes.indexes` 的 `kind` 区分普通索引、GSI 和分区索引。连接产品接口通过 `connectionCatalogVerification=DOCUMENTATION_MODEL` 声明验收范围。索引有效标记来自协调节点的目录视图。

分布式 GaussDB 首版目录按华为文档建模验证。现场使用前，按实际 CN/DN、版本和兼容模式复验目录权限及 GSI 状态。目录档案仅提供结构读取。任务映射预检的 **分布式 GaussDB 目标目录** 仍用于核对已配置的目标表及其写入条件，配置和运行实际写入任务仍需完成商用验收。[分布式目标预检](gaussdb-index-policy.md#核对已安装的分布式目标)

Apache Doris 4.1.3 RC02 已通过 Connector/J 验证内部目录。使用已保存的目标端角色，将 database 作为 `catalog` 传入并省略 `schema`。详情在 `dorisKeys` 中标出明细模型、主键模型和聚合模型的键列。事务型主键、生成表达式及 Doris 未返回的二级索引属性会标记为不可用。查看视图定义需要 Doris 的 `SHOW_VIEW_PRIV`。[Doris 数据模型](https://doris.apache.org/docs/4.x/key-features/data-model/)

```sh
python3 tests/connection-catalog-doris-native.py \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java java --output /tmp/rivomesh-doris-catalog.json
```

HiveServer2 4.0.1 已通过二进制 JDBC、使用密码的 SASL 和 SQL 标准授权验收。JDBC 地址中的 database 是目录范围，每个 Hive database 建立独立连接。浏览时逐项检查 `DESCRIBE` 权限。如果本页扫描的对象都无权查看，可能返回空页和下一页游标。详情展示有权限的字段、列和表注释、分区键及视图定义，并标出无法确认的可空性、默认值、生成表达式、键和索引。PG 格式用 `public` 展示 Schema，集合和结构体需要自定义映射。[Hive SQL 标准授权](https://hive.apache.org/docs/latest/language/sql-standard-based-hive-authorization/)

```sh
python3 tests/connection-catalog-hive-native.py \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java java --output /tmp/rivomesh-hive-catalog.json
```

在 **连接** 页选择 **授权查看状态**，选中启用的控制台账号，填写最多 200 个不同的已有连接 ID。该账号的 **连接** 页显示获准的名称、产品、角色和可见的测试结果。地址、账号和凭据由连接管理权限控制。清空列表并保存即可撤销，修订过期的修改会被拒绝。审计记录操作者、受影响账号或连接、操作结果及保存的修订摘要。

Kafka 主题浏览使用已保存的目标角色，支持无凭据的 PLAINTEXT 监听。Broker 按该身份的 `DESCRIBE` 授权返回可见主题，控制台过滤内部主题，每页最多显示 50 个名称。[Kafka 元数据授权](https://github.com/apache/kafka/blob/3.9.2/core/src/main/scala/kafka/server/KafkaApis.scala#L1250-L1296)

迁移现有任务时，先登记任务正在使用的地址和连接凭据。在 **配置和历史** 中选中独立连接，预览并确认同步身份和日志保持一致。运行中的 Worker 需要先停止才能保存。保存后启动 Worker，比较源位点和目标回执。旧 `GAUSS` 目标可绑定显式 `OPENGAUSS` 连接，要求地址完全一致且指定数据库。预览和保存都会核对引擎及连接修订。

多个任务绑定同一连接时，可以从连接卡片打开 **批量应用凭据修订**。先登记新的连接凭据，再选中最多 20 条已停止或已完成暂停的任务。检查全部通过后逐条提交，按任务显示保存、排队或待核对结果。遇到网络中断，可用 **核对保存结果** 查询由该请求提交的回执，重开时可从当前绑定识别已应用的任务。逐个核对后显式启动或恢复。

数据流检查中的 **已观察** 表示已核实所选对象的特定授权或语句计划。逐项查看检查范围和动作。MySQL 与 SQL Server 的权限检查将实际采集、业务写入及回执创建留给独立测试。openGauss 的 PG 档案核对业务和管理 Schema 的授权，其他兼容模式在此检查中显示待确认。使用独立测试任务验证启动、事务提交及原位点续传。

创建任务时依次选择目标产品、连接和目标映射。向导为目标自动分配编号，并用该编号关联确认记录和恢复位点。数据库连接测试会展示探测版本，源角色可设置版本约束。MySQL 可以只同步勾选的表，PostgreSQL 的发布必须与勾选表完全匹配。目标库或 Schema 可从实时目录选择，也可以填写要创建的对象名称。消息源的起点和消费身份按所选产品展示，支持目录的产品可选资源，其余可手动填写后预检。

创建任务的 **目标与日志 → 高级运行参数** 提供全量分块 1000 行、增量轮询 200 毫秒、失败重试 2000 毫秒的默认设置。检查计划显示生效值。MySQL 和 PostgreSQL 目标可选择使用已有表结构。其他数据库目标按连接器规则建表，消息目标无需配置表结构。已绑定任务在 **配置和历史** 中显示连接标识；在 **连接** 页面维护账号凭据，再通过任务的绑定预览更新到新的连接修订。

在 **检查计划** 运行预检后，按源对象、同步映射和各目标查看 **已验证**、**阻断** 或 **待验证**。展开检查可看依据和处理办法。预检读取元数据和账号权限，展示实际检查节点。Ratis 手动分配时由选中的在线执行节点运行。自动分配时，当前节点具备执行能力才可试检，正式节点以保存后的分配为准。从纯控制节点进入时，请指定一个在线执行节点做预检。

已有任务可在 **配置和历史** 查看保存的源范围、目标映射、同步方式、表结构策略和配置起点。实际运行位点在任务状态中查看。在任务详情选择 **连接修订** 可对比任务绑定与连接的当前修订。停止或暂停任务后，可直接预览改绑，并另行确认保存。调整同步范围、分表路由或起点时，按页面提示评估迁移。

从连接卡片进入 **浏览库表**，或在创建同步任务时打开对象选择器。沿数据库和 Schema 路径浏览，用搜索框筛选本页。支持多选的场景可勾选对象后点击 **应用勾选**。已有任务可通过 **查看数据库结构**，在任务配置的范围内检查实时字段、索引和约束。

### SQL 工作区

从左侧 **数据工作区** 或连接卡片打开页面。搜索已保存的连接，选定数据库后，用对象树浏览库、Schema、表和视图。对象筛选同时匹配已加载的字段、索引和约束。展开表或视图后，可点击字段名插入带引用符的标识符，或点击索引和约束查看详情。对象属性展示数据库实际返回的注释、默认值、生成表达式、键和视图定义，并标出未返回或被截断的元数据。使用 **生成 SELECT** 准备查询，或复制限定对象名及视图 SQL。使用 **Ctrl/⌘ + Enter** 执行选中的 SQL，未选中文字时执行编辑器内容。

控制台管理员直接使用保存的数据库账号执行 SQL。查询、插入、更新、删除、DDL 都由数据库检查该账号的原生权限。工作区沿用连接的传输设置，每次执行使用新会话，按 JDBC 驱动的默认自动提交行为处理。点击 **执行 SQL** 或按 Ctrl/Command+Enter，可运行选中的 SQL 或整个编辑器内容。界面显示有界行样本、受影响行数或数据库错误。审计记录操作者、连接和结果状态。

单条 SELECT 没有外层行数限制时，SQL 工作区会按数据库语法自动限制为 100 行。显式分页及无法安全定位查询边界的语句保持原样，编辑器保留原输入。结果里的 JSON 和文本默认显示摘要，点击单元格即可查看和复制已返回的内容。单个字段最多返回 16 Ki 个 UTF-16 代码单元，并受结果预算限制。裁剪时弹层会提示。

数据库列表从当前账号实际连接的服务器读取。PostgreSQL、openGauss、GaussDB、金仓、GBase 8c、MySQL、OceanBase、GBase 8a、SQL Server、Doris 和 ClickHouse 支持发现多个数据库。默认选择当前会话使用的库，切换后对象树和 SQL 执行使用所选库，换账号时重新发现。Oracle 按连接保存的服务或 PDB 浏览，Hive 按 HiveServer2 连接的数据库浏览。对象与索引详情按各产品原生目录返回。仅提供对象目录的产品可进入工作区浏览。

对象树和数据库下拉框按产品隐藏已识别的系统库、Schema 和表。例如 GaussDB 和 openGauss 隐藏 `dbe_lob`、`dbe_sql`、`gql_temp` 等系统 Schema，保留 `public` 和 `dbe_reports` 这类业务 Schema。手写 SQL 仍由当前数据库账号的原生权限控制。[华为 GaussDB 系统 Schema](https://support.huaweicloud.com/intl/en-us/distributed-ref-v10-gaussdb/gaussdb-08-1409.html)

ClickHouse 使用已保存的 HTTP 端点，未限定库名的对象在所选数据库中解析。结果表使用 `JSONCompact`。响应超过 2 MiB 时，请缩小查询范围或添加 `LIMIT`。Hive 使用已保存的 HiveServer2 二进制 JDBC URL 中的默认数据库。两个引擎的写入成功后都可能没有结果集或受影响行数。权限由引擎配置决定。

### 查询结果编辑的类型限制

编辑器要求能识别的完整单表结果和单列整数主键。列类型通过校验后，还会核对表结构、账号权限和数据是否完整。仅达到查询行数上限时，仍可编辑已返回的完整行。缺列、字段被截断、包含二进制占位符或脱敏值的结果不能提交变更。无法识别的字段在结果区显示列名和驱动报告的类型（如可用）。

* PostgreSQL、Apache AGE 普通表、openGauss、KingbaseES、GBase 8c 和 GaussDB 使用原生类型标识，支持核验通过的定点数、布尔、日期时间、UUID、JSON、JSONB 和文本数组等字段。
* MySQL、MariaDB、Percona Server、PolarDB MySQL、TiDB 和 OceanBase 支持有符号整数、定点数、日期时间、utf8mb4 文本及可识别的 JSON。受产品版本、字符集、默认值和表引擎限制。
* H2、SQL Server、Oracle、Dameng、Db2、GBase 8s、Oscar、SAP HANA、Cloudberry 和 Greenplum 根据驱动和产品元数据绑定数值、布尔、字符与日期时间。定点数以十进制字符串传递。提交前回读核对，精度损失会导致事务回滚。

### GaussDB 查询结果编辑

查询带单列整数主键的普通表时，请使用包含所有字段的单表查询，例如 `SELECT * FROM "business"."orders"`。通过检查后，空表可以新增，已有行可以修改或删除。预览会绑定实际数据库。提交审批和直接执行沿用当前账号权限，执行前会再次核对表结构和原始行。

支持通过检查的分布式哈希表（主键为分布键）和集中式 B 兼容 UStore 行表。支持的字段包括 `int1`、`int2`、`int4`、`int8`、`numeric`、`float8`、`bool`、`varchar`、`nvarchar2`、`bpchar`、`text`、`clob`、`date`、`time`、`timestamp`、`json`、`jsonb` 和 `text[]`。含 `bytea` 的结果只读，二进制占位符无法用于核对原值。截断内容也不能提交。每批最多 16 行，序列化变更总量上限 8 KiB，包含原值。

### 数据工作区只读查询

仅授予成员指定连接的「数据工作区 · 只读」，即可使用该连接保存的数据库账号执行受限查询。无需额外授权连接管理、写入或配置源端、目标端及业务 Schema。适用于支持受限查询的 PostgreSQL、GaussDB、openGauss、MySQL 和 SQL Server 连接。连接必须包含有效凭据，证书和数据库权限仍须满足连接器要求。

MariaDB 11.4 和 Percona Server 8.4 按连接授权查询和编辑。仅支持连接配置库内的普通 InnoDB 表。请用含全部字段的单表查询，主键须为单列有符号整数，其他字段可包含定点数、日期时间和 utf8mb4 文本。缺少物理表和触发器元数据可见性时不能提交。

KingbaseES V9（PG 模式）和 GBase 8c V6 的只读成员可以查询连接默认库中有 SELECT 权限的普通表。请使用单节点、无附加参数的 JDBC 地址。此读取路径暂不支持 TLS，已配置的 TLS 连接不会自动降级。支持小写标识符、布尔、整数、长整数和文本列。可使用 SELECT note FROM business.report WHERE id = ? 并绑定参数。视图、继承表、触发器表和表格变更不在此范围。

TiDB 8.5 受限查询读取事务时间戳对应的快照。表格变更要求单列聚簇整数主键，且没有分区、二级索引、外键、生成列和自增列。必须能核实建表任务以及跨库外键，当前仅识别已有全局 SELECT 的数据库账号。不建议为编辑扩大数据库授权。切换 SQL 节点或发生结构变更后，请查询并重新预览。

PostgreSQL、GaussDB 和 openGauss 默认打开连接配置的数据库。成员可以在工作区切换到保存账号具有 CONNECT 权限的其他非模板数据库。切换后，对象目录和只读 SQL 使用所选库。MySQL 和 SQL Server 的受限读取仍使用连接配置的数据库。

查询范围包括受支持的表和字段，也包括同步管理表。授权前请核实该账号可见的数据。已有独立查询档案继续限制表、列及脱敏范围，档案过期时须更新，不会自动切换到连接账号。

仅有 `WORKSPACE_READ` 的成员使用受限查询入口。PostgreSQL、GaussDB 和 openGauss 支持在授权表中查询最近一条记录，例如

```sql
SELECT deleted FROM "bdp_hub"."config_release" ORDER BY id DESC LIMIT 1;
```

使用 `schema.table` 指定业务表。可用字段由查询档案和受支持的字段类型决定。`*` 仅展开档案可见字段，脱敏字段返回空值，不可用于筛选、关联、排序、分组或聚合。多张表有同名输出列时请用 `AS` 区分。标识符支持小写英文、数字和下划线，首字符不能是数字。

支持常量和 `?` 参数、比较、`AND`、`OR`、`IN`、`BETWEEN`、`LIKE`、`IS NULL`、`DISTINCT`、`ORDER BY`、`LIMIT/OFFSET`、`JOIN ... ON`、`GROUP BY/HAVING` 和 `COUNT/SUM/AVG/MIN/MAX`。可使用非递归 CTE、FROM 子查询及 IN 子查询。只接受一条查询，其他函数、锁定读取和多语句会被拒绝。每张输入表都必须通过当前连接的档案校验。建议配置独立只读账号。其他连接器沿用各自的查询语法。

通过执行节点的 JVM 参数配置受限 JDBC 查询。行数默认 200，可设为 1 到 1000。语句超时默认 3 秒，可设为 1 到 60 秒，驱动和数据库可能有更短的限制。集群各节点请使用相同的配置并重启生效。例如

```text
-Drivomesh.query.maxRows=200 -Drivomesh.query.timeoutSeconds=5
```

### PostgreSQL 受控数据写入

写入沿用已保存连接的 TLS 模式并绑定其修订。启用 `verify-ca` 或 `verify-full` 时，执行节点需要能加载连接配置的 CA。为受控写入单独创建数据库账号，授予业务 Schema 的 `USAGE` 以及批准表的 `SELECT`、`INSERT`、`UPDATE` 权限。PostgreSQL 17 写入账号使用直接授权。

首个档案支持 UTF-8 普通堆表，主键为单个有符号 `integer` 或 `bigint` 字段，其余最多八个字段逐一列出，类型支持 `integer`、`bigint`、`boolean` 和 `text`。表只保留主键索引，未配置行权限策略、触发器、继承关系、生成或默认表达式及额外约束。核验到写入提交期间，控制节点持有短时表级锁。

在 **数据工作区** 的 **受控数据写入** 区域选择已授权的连接。管理员配置专用写入账号和表规则。按档案支持的行数提交新增或更新。新增需要填写全部字段，按主键更新需要填写每个修改字段的预期旧值。由另一名有审批权限的账号批准，原申请人持执行权限时可在有效期内执行。更换写入档案或修改连接后需重新提交申请。

安全审计记录提交、审批和执行的操作者及结果。业务值和凭据加密存放在执行节点的数据目录。提交结果待核对时，先按业务主键核对实际记录。系统保留 **结果待核对** 状态，禁止重复执行原申请。

已有 PostgreSQL 结构变更记录仍可在 **变更记录** 中查看。

### 查看历史指标

从任务、目标订阅或节点打开 **查看指标**，选择指标和 1 天、7 天或 30 天的时间范围。Ratis 集群会把任务及订阅的历史查询发给任务当前所属节点。管理员可在节点卡片查看指定在线节点的采集记录，包括纯投票节点。图表标出采集节点，缺测小时显示为空档。任务迁移前的样本可能仍在原节点，节点离线时该节点的历史暂不可用。连接图表使用本地采集记录。

在节点的 **查看指标** 中可选择 Controller 或 Agent 的 JVM 指标，也可以查看本节点执行过的 Worker 启动和退出历史。在任务的 **查看指标** 中可查看该任务的 Worker JVM 指标和启动退出历史。每个 JVM 提供堆使用量和上限、平台线程数、累计 GC 和 CPU 时间、进程运行时长。管理与执行合一的节点将管理 JVM 归入 Controller。图表显示最近采样时间，超过三分钟无新样本时标为过期。

堆和日志容量按数值显示 B、KiB、MiB 或 GiB 等单位。CPU、GC、运行时长和确认耗时会自动换算为毫秒、秒、分钟、小时等。每张图的纵轴使用同一单位，明细会在每个值旁标注对应单位。CPU 时间以 CPU 实际消耗计量，多线程并行时可以超过同一进程的运行时长。

启动退出历史包括启动尝试、启动失败、就绪、观察到的退出和重启。Controller 或 Agent 的管理端点启动后记为就绪，Worker 打开采集流后记为就绪。原分配内自动重启的 Worker 计为重启，接管节点记录自己的启动尝试。Ratis 可选择较早的任务分配查看原节点记录，查询需要原节点和原目录可用。强制终止可能只留下启动记录。本地指标库保留 30 天，页面列出最近 50 条事件并统计所选期间的全部已记录事件。

Ratis 的任务及订阅积压按所属分配和日志代次分别保存。图表标出本次分配的采样，历史未绑定样本和本机投递耗时各有独立标记。先完整升级 Ratis 各成员，再恢复运行；旧开发版本无法读取包含新归属字段的控制记录。

操作员也可在同一指标面板选择早前的一次任务分配，读取原节点保存的同一日志代次的积压记录。原节点离线或目录已更换时显示缺口。图表按所选分配展示。

## 多份独立配置

把单任务 YAML 放入 config/tasks，重启平台加载，也可以通过界面的“导入 YAML”或向导新增任务。文件路径相对于 platform.yml 解析；平台不会自动扫描项目其他目录，也不热加载外部编辑。
尚未通过界面编辑的外部配置使用私有 Worker 快照，外部修改需重启控制器并通过身份检查。界面创建/编辑后的任务以私有配置版本及注册表指针为准，任务 YAML/Worker 快照是可修复投影，手改投影不会改变配置。通过 ADMIN 的“配置和历史”预览、保存及恢复；完整步骤见[配置编辑](configuration-editor.md)。

每个任务使用唯一 jobId；同一实际 MySQL 拓扑的复制客户端 serverId 不同。默认拒绝相同配置目标命名空间的业务/管理重叠；VIP/域名别名或不同入口指向同一实际库仍须由部署者避免重叠写入。无效配置单独显示，不阻止其他有效任务加载。

| 平台参数 | 默认 | 含义 |
|---|---:|---|
| maxTasks | 20 | 最大已加载任务数 |
| maxRunningTasks | 2 | 同时运行的 Worker 上限，其余显示等待资源 |
| workerHeapMiB | 256 | 每个独立 JVM 的最大堆；需额外预算原生内存、平台和数据库资源 |
| controlThreads | 4 | 连接检查、状态查询和控制操作的并发上限 |
| pollMillis | 3000 | 调度及状态刷新间隔 |
| autoStart | false | 仅决定新发现文件的初始意图；已有持久状态优先，界面新建始终先停止 |

Worker 意外退出按退避重启，连续五次退出后显示 CRASH_LOOP，修复后通过启动/重试重新执行。已保存启动意图的任务随平台重启自动重建 Worker，从目标共享断点恢复，不重新全量。连接参数或配置身份变化不自动替换已有任务。

## 常用操作入口

左侧 **节点目录** 以运行概况、节点卡片和任务状态展示单机或集群。展开 **技术详情** 查看节点 ID、Java、CPU、制品摘要及集群租约。节点时间按浏览器时区显示。**账号与授权**、**安全审计** 和 **运维指引** 在侧栏独立打开。离开账号页面时会清除未保存的凭据草稿。

左侧 **运维指引** 提供任务、权限、恢复、离线迁移和部署操作入口。点开主题即可查看随当前制品安装的中英文手册。进入达梦或分析库维护状态时，任务详情直接打开相应主题。

| 操作 | 从哪里开始 |
| --- | --- |
| 登记数据库或消息系统、测试账号、查看目录或轮换凭据 | 打开 **连接**。已有任务通过 **批量应用凭据修订** 或 **配置和历史** 采用新修订。 |
| 配置同步任务并检查数据映射 | 在新建任务或 **配置和历史** 选择 **读取源端结构并预览映射**。保存后使用 **检查连接与对象** 查看目标权限和数据格式。 |
| 从任意 Ratis 入口打开有权限的任务或查看历史 | 打开 **同步任务 → 已登记的集群任务**，从目录选择任务，或在 **按完整任务 ID 查找** 中输入标识后按 Enter。任务和目标卡片可分别 **查看指标**，在指标窗口选择较早的分配可查接管前的记录。 |
| 确认数据库实际安装的表和索引 | 在任务详情点 **查看数据库结构**，选择源或数据库目标、库或 Schema、表。页面显示实际查询的节点和时间。管理员也可从 **连接** 浏览目录。 |
| 诊断同步中断或修复失败事务 | 打开任务的 **诊断**，再按受影响的源或目标选择可用的恢复操作。可用操作由连接器和故障阶段决定。 |
| 查看或调整成员、执行归属和节点配置 | 打开 **节点**，或使用任务中的归属和执行位置控制。首批节点地址、持久存储和初始设置码在部署时准备。 |
| 修改账号、登录会话或组织登录配置 | 打开 **账号**。Ratis 托管账号提供 **组织登录配置**。 [配置步骤](../sdd/003-ratis-control/plan.md#配置组织登录和救援) |
| 查看访问与运维审计 | 打开 **安全审计**。界面可导出当前页，完整流式导出及链校验见审计手册。[审计手册](security-audit.md) |
| 下载已保存的任务配置 | 在任务详情点 **导出 V1 YAML**。导入前在执行节点配置文件引用的环境变量。 |
| 向停止的任务追加支持的仅增量目标 | 在任务详情点 **新增目标**。保留原源、日志和目标，在 **高级 JSON** 的 `targets` 中追加一个目标，或导入准备好的候选配置，再预检起点。离线 CLI 使用 `add-target`。 [数据流手册](pipeline.md) |
| 调整已运行任务的表路由 | 在任务详情点 **调整表路由**。按页内档案检查当前位点、目标表和日志条件，预检通过后再应用并核对操作记录。 [表路由手册](pipeline.md) |
| 检查历史分析库对象或进行离线迁移 | 停止相关 Worker 并备份后按产品手册运行 CLI。 [ClickHouse](clickhouse.md) · [Doris](doris.md) · [Hive](hive.md) |

## 暂停、停止与恢复

- 停止本机 Worker：只影响当前平台进程托管的 Worker；其他部署的备用节点仍可能接管。
- 暂停共享任务：目标已有任务时，同步更新共享 PAUSED 并使旧 owner 失效，备用节点也不能继续。若共享任务尚未初始化，仅记录本机暂停，结果显示 LOCAL_PAUSED_NOT_INITIALIZED。
- 修复后恢复：绑定本次错误计数，重试原失败事务。旧恢复请求不能清除后来出现的新故障，重启也不跳过暂停。

失败不会删除队列或修改 GTID。UI 可以执行恢复，源端复制 SQL 错误仍需要数据库管理员修复。状态查询失败时显示上次成功时间和故障提示，不把缓存结果当作实时健康。
工作台每任务最多展示前 100 张表的进度并显示总表数，其他表继续正常同步；全表状态仍可通过 CLI 获取，后续补充分页检索。

任务详情分别显示 Worker 进程与采集租约。采集租约按日志库时钟判断，`captureLeaseState` 可为已持有、已过期或未持有。无法取得最新日志状态时，界面显示租约未知。进程仍在而采集停滞时，可同时查看源端失败阶段和最后断点。

远端排查时，管理员可在任务的 **诊断记录 → 下载诊断日志** 保存 JSON，或按时间和目标筛选后导出历史。遇到 GaussDB DDL 阻塞，先记录错误码、断点和故障时间。诊断包不包含原始复制日志，不能据此跳过事务。

在 **节点目录 → 集群诊断** 展开各节点，下载同一份视图。每个可访问节点最多提供 25 条近期任务事件、当前进程最近 25 条心跳与投票成员状态变化。各节点读取时间不同。仅有状态或读取失败时，不能据此认定节点没有故障。更早的任务事件可在 **节点日志** 按任务筛选。向 AI 分享前请检查并替换敏感标识及地址。浏览器仅下载到本地。

管理员可以从任一管理入口打开任务的 **诊断记录**。任务时间线按时间合并创建、检查、控制操作和采集日志。执行节点记录表快照开始、快照写入同步日志、目标全量应用完成、采集故障和重试。Worker 在重试或进程重启后重新进入采集循环时，时间线显示「采集已恢复」。每个诊断流最多保留八个 64 KiB 分段，每页上限 25 条，分页使用不透明游标。`GET /api/tasks/{id}/diagnostics?limit=20&after={cursor}` 沿用现有授权和远端查询限额。执行节点失联时返回暂不可用，游标过期时重新打开第一页。故障详情显示可取得的错误码、退出码、SQLSTATE 和驱动错误号。原始 Worker 日志保存在执行节点的私有目录。

在**诊断记录**中选择采集端或具体目标，按采集故障阶段、目标事件及起始时间筛选。界面显示执行节点和日志读取时间。API 在分页前应用 `category` 与 `since`。有 `subscriptionId` 时，`category` 为目标事件类型。采集端用故障阶段。起始时间使用 UTC 的 ISO 8601 时间，界面会转换浏览器的本地时间。

任务详情的**数据流**依次显示源采集、持久日志和各个目标。相邻观测能够证明位点推进时，界面短暂标出相应路径。首次观测、已追平和观测失效时保持静态。每个目标分别显示数据库提交、Broker 确认或物化可见回执。有数据缺口、重试或阻塞时显示对应文字。系统开启减少动态效果后，进度和状态仍可读取。

长弹窗把标题和关闭按钮固定在内容区上方。创建任务、配置修订和接管等操作的主按钮保留在底部。键盘可在弹窗内操作，通过 Escape 关闭后回到打开按钮。

## 持久文件与 API

tasksDirectory 保存任务配置；dataDirectory/controller.json 保存启停意图、版本和操作记录，使用原子替换；同目录通过文件锁只允许一个控制进程。控制文件损坏时拒绝重置启动。任务的源日志/全量工件/订阅确认在 LOCAL 或 EXTERNAL 日志中，事务目标保留业务原子断点，消息目标使用确认后发布回执。LOCAL 目录为 dataDirectory/journals/pipelineId，跨主机 HA 使用 EXTERNAL；不能丢弃日志后沿用目标断点。
dataDirectory/worker-configs 保存启动时选定的任务配置快照，包含同等敏感的连接信息，需要与任务文件一并保护。

任务配置可能包含密码，写入文件权限为 0600；任务状态 API 不返回密码、原始 JDBC URL、行载荷或扫描主键值。ADMIN 配置 API 返回可编辑文档，凭据及含凭据的 URL 使用不透明引用，普通无凭据 URL 可见。普通请求不打印凭据。目录和备份同样需保护。日志每任务保留两个最多约 8 MiB 文件，不通过 Web 暴露原始日志。

| API | 用途 |
|---|---|
| GET /healthz、/readyz | 无数据库副作用的进程探针，无需令牌 |
| GET /api/tasks | 脱敏任务、状态、加载问题和操作记录 |
| POST /api/tasks | body 为 config 对象或 yaml 字符串，创建停止状态任务 |
| GET /api/tasks/{id} | 单任务视图 |
| POST /api/tasks/{id}/actions | START / STOP / PAUSE / RESUME / RESUME_TARGET / CHECK |
| GET /api/tasks/{id}/configuration、/configuration/history | ADMIN 脱敏配置和版本历史 |
| POST /api/tasks/{id}/configuration/validate、/configuration/restore/validate | ADMIN 预览配置或恢复变化 |
| PUT /api/tasks/{id}/configuration、POST .../configuration/restore | ADMIN 提交新配置版本或恢复版本，不回退断点 |
| GET /api/capabilities | 已实现、部分验证及规划中的连接器 |

API 使用 Authorization: Bearer；写请求要求 Content-Type: application/json 和 X-Request-ID。控制动作携带 expectedRevision，RESUME 还需全局 errorCount；RESUME_TARGET 需 subscriptionId 和该目标的 errorCount。消息暂停的在途发布隔离可能未确认，不能据此直接业务切换。接受返回 202，最终结果见任务 operations；同一请求 ID 及内容重复提交不重复执行。保留最近 500 个请求及每任务 40 条操作，过期请求仍受版本检查限制。一次任务只允许一个待处理操作。

## 查看数据库实际结构

在单机或 Ratis 控制台中，以管理员身份打开任务，选择 **查看数据库结构**。先选择任务配置的源或目标连接，再选择库或 Schema。表列表支持分页，打开表后可刷新并查看执行节点及读取时间。任务配置范围取自当前保存的修订，实际结构读取执行节点连接到的数据库。

浏览器读取系统目录中的对象名称、列类型、键、约束和索引。结果取决于数据库及驱动提供的元数据。JDBC 连接显示驱动返回的主键、外键和索引。MySQL、PostgreSQL、SQL Server、Oracle、高斯、OceanBase MySQL 模式、金仓、达梦、GBase 8c 和 8s 也查询检查约束和唯一约束。GBase 8s 会核对实际连接库并隐藏 RivoMesh 回执表。ClickHouse 读取实际列、主键列和跳数索引。Doris 显示实际对象、列和可查的用户定义索引。Hive 和 GBase 8a 当前浏览实际对象和列。消息目标显示协议提示。界面会标出无法读取的元数据分类。

此功能使用任务已有的连接身份和权限，只查询目录。任务修订、执行节点授权或连接发生变化时，从任务页重新打开浏览器读取最新状态。每页最多返回 20 个对象，单个表的每类详情最多显示 256 项。
查看 GBase 8a 或 GBase 8s 的原生详情及 PostgreSQL 类型投影时，可从已保存连接打开[连接目录](#连接目录-v1-api)。

## Docker

```sh
export RIVOMESH_TOKEN="$(openssl rand -hex 32)"
docker compose -f deploy/docker-compose.yml up -d --build
docker compose -f deploy/docker-compose.yml ps
docker compose -f deploy/docker-compose.yml logs --tail=100 -f rivomesh
```

从宿主机访问 http://127.0.0.1:8080。Compose 只向宿主机回环地址发布端口，容器以 UID 10001 运行，停止宽限期为 90 秒。容器内任务配置在 `/app/data/tasks`，控制状态、托管 Worker 日志和本地日志库位于 `/app/data/controller` 下。连接容器外的数据库时，从容器可达的地址填写 JDBC URL 和源地址。

```sh
task_id=sales-fanout
docker compose -f deploy/docker-compose.yml exec rivomesh \
  tail -n 100 "/app/data/controller/logs/${task_id}.log"
```

`docker compose -f deploy/docker-compose.yml stop` 停止实例并保留数据卷。升级时保留同一卷和任务身份。构建参数 `MAVEN_IMAGE`、`JAVA_IMAGE` 可指向内部镜像仓库的 Temurin 21 基础镜像。需要外置 JDBC 时，为内部部署镜像提供获准的驱动，并以 `java -cp /app/rivomesh.jar:/app/jdbc/* io.github.rivomesh.Main` 作为 Java 入口，保留原来的应用参数。Docker 公开分发前按发布文档审核驱动。[容器配置](../../deploy/docker-compose.yml) · [发布清单](release-inventory.md)

## Linux 服务

### 首次手动安装

先准备同架构的 Eclipse Temurin 21 和已构建的 JAR。以下命令从含有部署样例的仓库根目录运行。应用安装在 `/opt/rivomesh`，配置在 `/etc/rivomesh`，运行状态在 `/var/lib/rivomesh`。

```sh
/usr/bin/java -version
getent passwd rivomesh >/dev/null || sudo useradd --system --user-group \
  --home-dir /var/lib/rivomesh --shell /usr/sbin/nologin rivomesh
sudo install -d -m 0755 /opt/rivomesh
sudo install -d -m 0750 -o root -g rivomesh /etc/rivomesh
sudo install -d -m 0700 -o rivomesh -g rivomesh \
  /var/lib/rivomesh /var/lib/rivomesh/tasks /var/lib/rivomesh/controller
sudo install -m 0644 runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar /opt/rivomesh/rivomesh.jar
sudo install -m 0640 -o root -g rivomesh deploy/linux/platform.yml /etc/rivomesh/platform.yml
sudo install -m 0644 deploy/linux/rivomesh.service /etc/systemd/system/rivomesh.service
sudo touch /etc/rivomesh/platform.env
sudo chmod 0600 /etc/rivomesh/platform.env
sudoedit /etc/rivomesh/platform.env
```

环境文件每行写一个 `NAME=value`，包括 `RIVOMESH_TOKEN` 和任务 YAML 实际引用的变量，例如 `MYSQL_PASSWORD`、`POSTGRES_PASSWORD`。默认 unit 使用 `/usr/bin/java`。若 Temurin 21 安装在其他路径，先在 systemd drop-in 中清空 `ExecStart=`，再填写使用该 Java 绝对路径的完整启动命令。需要外置 JDBC 时，把 `-jar` 改为 `-cp '/opt/rivomesh/rivomesh.jar:/opt/rivomesh/jdbc/*' io.github.rivomesh.Main`，再保留 `serve /etc/rivomesh/platform.yml`。确保服务用户可读驱动目录。

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now rivomesh
systemctl status rivomesh --no-pager
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/readyz
sudo journalctl -u rivomesh -n 100 -f
```

默认监听 127.0.0.1。可从管理员工作站运行 `ssh -N -L 8080:127.0.0.1:8080 operator@server`，或配置 HTTPS 反向代理并设置 `sessions.secureCookie: true` 和匹配的 `sessions.publicOrigin`。任务可在控制台导入，或把任务 YAML 安装为服务用户可读的私有文件，放入 `/var/lib/rivomesh/tasks` 后重启发现。控制台创建的任务通过界面维护。

### 日志、更新与恢复

- 使用 `sudo journalctl -u rivomesh --since '30 minutes ago'` 查看控制进程。使用 `sudo tail -n 100 /var/lib/rivomesh/controller/logs/<任务ID>.log` 查看执行日志，并在需要时读取 `.log.1`。将 `<任务ID>` 替换为真实任务 ID 后执行。
- 更新前记录候选包校验和、任务意图和源位点，按同一切点备份控制目录、日志库和目标回执。用 `sudo systemctl stop rivomesh` 停止进程，再安装新 JAR 并启动。修改 unit 后执行 `daemon-reload`。平台配置和环境变量在进程重启时重新加载。
- 从 `readyz` 确认控制面就绪，再检查原任务、快照 ID、订阅回执和积压是否继续推进。回退或恢复备份时核对业务目标与原日志的共同切点。[恢复场景](reconciliation-workflow.md)

## Kubernetes：Helm 与原生 YAML

### 工作区权限升级

所有连接器直接使用账号或角色的连接范围。只读、变更申请、审批、直接执行分别检查，无需在连接上再开放工作区或勾选数据类型。审批不授予读取业务数据的权限。升级后，已有全部连接授权覆盖相应连接器支持的操作，包括原先未开放的内容。请复核角色范围。跨库写入限制和数据库自身权限仍生效。 旧版单独开关不再参与授权。升级前的草稿可能需要重新预览。

升级前备份集群状态。如果使用过直接在连接记录内保存 `workspaceAccess` 的过渡版本，该记录在新节点重新保存前仍不兼容旧节点。单机仍以内嵌格式保存。回退前请在隔离环境核验备份和未结申请，不要手工删除字段。

在目标集群上下文核对镜像仓库、镜像架构、命名空间和可绑定的 StorageClass。控制容器和 Worker 共用 Pod 内存预算，默认控制进程堆 512 MiB，最多运行两个 256 MiB Worker，Pod 容器内存上限为 2 GiB。数据挂载在 `/app/data`，保留 PVC 中的任务、控制状态和 LOCAL 日志库。

### 三节点 Ratis 测试集群（单文件粘贴）

**适用范围**  这份模板使用 `accessMode: CONFIG` 和共享管理员令牌，适合验证三节点组网和任务控制。它不会初始化多租户账号目录。即使启用 [Ratis 共享账号](../sdd/003-ratis-control/plan.md#首次认领和共享账号)，当前版本的租户设置、连接创建和工作区查询仍受单机条件限制。请勿用此模板验证租户隔离，也不要把单机的 `controller.json` 复制进集群。

本机生成的文件位于项目根目录下的 `deploy/kubernetes/target/rivomesh-cluster.yaml`。文件包含管理员令牌和节点私钥，已被 Git 忽略。请勿分享、提交或用于覆盖现有集群。新克隆的仓库可按 [Ratis 部署说明](../sdd/003-ratis-control/plan.md#使用-helm-或原生-statefulset) 单独准备证书和 Secret。

1. 确认集群 DNS 域为 `cluster.local`，默认 StorageClass 可动态创建 3 个 10 GiB 的 ReadWriteOnce 卷。
2. 在目标集群创建 `rivomesh` 命名空间，在其中添加名为 `ghcr-pull` 的镜像拉取凭据。镜像为 `ghcr.io/rivomesh/rivomesh:sha-226b5e14`，支持 Linux AMD64 和 ARM64。
3. 在支持多文档的 Kubernetes 控制台中粘贴该文件并应用。若命名空间已创建且控制台仅支持新建，跳过首个 Namespace 文档。只需这一份文件，无需应用整个目录或重复执行下方单实例安装步骤。
4. 确认三个 Pod 均为 Ready，再从本机转发控制台端口。

```sh
kubectl -n rivomesh get pods,pvc
kubectl -n rivomesh port-forward svc/rivomesh-raft 18080:8080
```

打开 <http://localhost:18080>，使用文件中 `rivomesh-auth` 的 `stringData.token` 登录。该测试配置使用 `secureCookie: false`，仅供本地端口转发。通过 HTTPS 对外提供控制台时，请开启 `secureCookie` 并配置匹配的 `sessions.publicOrigin`。

### Ratis 控制台刷新后反复登录

同一入口的请求可能由任意 Pod 处理。Ratis 共享会话，每个节点仍会用自己的账号目录核验凭据版本。用同一个管理员分别访问各 Pod 的 `/api/session` 和 `/api/accounts`，核对 `nodeId`、`mode`、`authority` 和 `revision`。若部分节点是 `MANAGED / LOCAL`，其余是 `CONFIG / LOCAL`，先暂停账号变更。不要在剩余节点分别点击启用管理，每次独立激活都会产生新的目录版本。

当已确认应保留的本地目录位于 `rivomesh-raft-1` 时，可在**现有控制台 HTTP Service** 的 `spec.selector` 中追加下面第二个标签，保持端口、类型、其他标签和 StatefulSet 不变。不要修改 `rivomesh-raft-peers`。这是 [StatefulSet 的 Pod 名称标签](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/#pod-name-label)。

```yaml
spec:
  selector:
    app.kubernetes.io/name: rivomesh-raft
    statefulset.kubernetes.io/pod-name: rivomesh-raft-1
```

确认 Service 的唯一就绪端点为目标 Pod，重新登录后刷新页面。此时该入口依赖单个 Pod，其他 Pod 如有独立对外入口也须限制访问。此操作不会合并账号目录。备份各节点的 PVC、配置、密钥和审计记录。完成账号迁移并确认所有节点可以互认会话后，移除新增的 `statefulset.kubernetes.io/pod-name` 标签，恢复多副本服务。

### 新建 Ratis 租户目录（需包含 bootstrapTenant 的新版镜像）

仅用于**全新控制目录**。旧版 `sha-226b5e14` 不支持此选项。按 [首次认领和共享账号](../sdd/003-ratis-control/plan.md#首次认领和共享账号) 配置 HTTPS、共享命令密钥、双向 TLS 和认领码摘要，移除静态 `authToken` 和预设账号。以下为 Helm values 片段，原生平台配置对应 `accessMode: MANAGED` 和 `cluster.ratis.bootstrapTenant: true`。

```yaml
auth:
  mode: MANAGED
  legacyTokenEnabled: false
sessions:
  enabled: true
  secureCookie: true
  publicOrigin: https://console.example.org
ratis:
  enabled: true
  replicas: 3
  managedAccess: true
  bootstrapTenant: true
  bootstrapCodeSha256: "<替换为认领码的 SHA-256 小写十六进制摘要>"
```

所有节点必须使用相同的初始化策略。首次认领时一起创建平台管理员和默认租户，并将认领人设为该租户管理员。未开启时沿用共享账号的原有行为。此开关不迁移已有账号和资源。Helm 将默认租户分配给各节点。使用原生配置时，在 cluster 下显式配置 tenantNodes，所有节点保持一致。对已有集群直接修改策略可能触发 `RATIS_COMMAND_POLICY_MISMATCH` 或 `RATIS_ACCESS_MIGRATION_REQUIRED`，请勿清空控制目录或删除 PVC。

```yaml
cluster:
  # 其余配置沿用新集群模板
  tenantNodes:
    rivomesh-raft-0: ["default"]
    rivomesh-raft-1: ["default"]
    rivomesh-raft-2: ["default"]
```

新增租户需要规划执行节点。新集群可在 Helm 的 `ratis.tenantNodes` 下按 Pod 名设置租户列表。自定义映射会完整替换默认值，未列出的节点不接收租户资源请求。节点策略参与集群绑定，请勿单独修改一个 Pod。功能覆盖与待验项目见 [集群租户验收](../sdd/020-ratis-tenants/acceptance.md)。

### 生成单机或固定成员集群清单

从项目根目录运行 [部署生成器](../../deploy/kubernetes/generate.py)。需要 Python 3.9+、Helm 3 和支持 `req -addext` 的 OpenSSL。生成器离线运行，不连接 Kubernetes。先设置 `IMAGE` 为包含本版代码的完整镜像地址和标签。旧镜像 `sha-226b5e14` 没有集群租户初始化和 HTTP 入口开关。

**新建三节点集群**，下面假设浏览器经 Nginx 访问 `https://mesh.example.org:9443/tools/mesh/`。

```bash
python3 deploy/kubernetes/generate.py \
  --ns rivomesh-dev --nodes 3 --image "${IMAGE:?请指定已发布的镜像和标签}" \
  --listen-port 8080 --service-port 80 --node-port 30196 \
  --public-url https://mesh.example.org:9443/tools/mesh \
  --out deploy/kubernetes/target/new-raft
```

**单机直接使用 NodePort**，下面的明文 HTTP 仅限明确接受风险的隔离测试环境。登录凭据、Cookie 和授权码可能被截获。单机与集群示例使用同一 NodePort，部署时二选一或更换端口。

```bash
python3 deploy/kubernetes/generate.py \
  --ns rivomesh-dev --nodes 1 --image "${IMAGE:?请指定已发布的镜像和标签}" \
  --listen-port 8080 --service-port 80 --node-port 30196 \
  --public-url http://192.0.2.10:30196 --allow-http \
  --out deploy/kubernetes/target/new-single
```

| 参数 | Helm 值 | 用途 |
|---|---|---|
| `--listen-port` | `service.targetPort` | 应用和容器监听端口，探针使用命名端口 http |
| `--service-port` | `service.port` | 集群内 Service 端口 |
| `--node-port` | `service.nodePort`，`service.type=NodePort` | 可选，按集群允许范围选择空闲端口。省略时生成 ClusterIP |
| `--public-url` | `sessions.publicOrigin` | 浏览器实际使用的协议、域名或 IP、外部端口及可选路径前缀 |
| `--allow-http` | `sessions.allowInsecureHttp` | 仅当地址为 HTTP 时生效，同时关闭 Secure Cookie |

- `--nodes 1` 生成独立 Deployment 和 PVC。两个及以上副本生成固定成员 StatefulSet，每个 Pod 有独立 PVC。推荐 3 或 5 个节点。两个节点要求两者都在线才能写入。可通过 `--name`、`--cluster-domain`、`--storage-class` 和 `--pull-secret` 指定发布名、集群 DNS 后缀、存储类和已有拉取凭据。容器云不支持 PDB 时可加 `--no-pdb`，维护期间需自行保持多数派在线。
- 在已有命名空间粘贴生成目录下的 `rivomesh.yaml`，或对该文件执行 `kubectl apply -f`。集群初次认领使用 `setup-code.txt`，单机初次登录使用 `admin-token.txt`。私有文件、清单与整个输出目录须单独保护，禁止提交到 Git。集群 `pki/` 下每个 Pod 的证书含对应的完整 DNS 名，CA 私钥仅保存在本地。节点证书仅用于 Raft 双向 TLS。浏览器 HTTPS 证书由入口代理配置。
- 使用 Nginx 时，将 `nginx-location.conf` 放在对应域名和端口的 server 块内。默认指向集群内 Service，集群外的 Nginx 应将上游替换成可达的节点地址及 NodePort，例如 `proxy_pass http://192.0.2.10:30196/;`。保留结尾斜杠以去掉前缀。已有 rewrite 规则时仅去掉一次前缀，保留查询参数。应用也接受保留前缀的请求。代理访问日志应避免记录回调查询参数。
- 所有入口使用同一外部地址。按 `urls.txt` 核对首页、会话 API、OIDC 回调和后通道注销地址。通过系统设置配置组织登录，在身份提供方登记完整回调地址。浏览器的 Origin 只含协议、主机和端口，回调、静态资源和 Cookie 路径包含外部前缀。不要把内部监听端口填入身份提供方。HTTP 选项不会放宽身份提供方 TLS 校验。
- **修改对外地址**。单机和启用 Ratis 命令密钥的集群都由平台管理员打开「系统设置 → 对外访问」，填写包含协议、域名或 IP、对外端口和可选路径的完整地址。HTTPS 启用 Secure Cookie。内网开发使用 HTTP 时关闭该选项并确认明文传输风险。点击「预检」核对组织登录回调，更新身份提供方登记和反向代理配置，再点击「发布设置」。单机重启服务后生效。集群只发布一次，刷新确认各节点均已保存，再逐台重启，每台恢复就绪后再重启下一台。切换期间新旧入口可能并存，请按生效版本分流，并通过新地址重新登录。离线节点重新上线后需要先保存新版本，再重启生效。只有「节点运行」中的运行参数需要选择节点。
- **已有集群不要重新生成替换凭据**。保留原 Secret、证书、节点身份、成员列表和卷。已保存的集群入口优先于节点旧设置和启动 YAML。后续修改或回退时，通过「对外访问」重新发布，建议同步维护部署 YAML，供新增节点首次启动使用。变更外部域名或路径不影响 Raft 证书，变更命名空间、成员数或内部 DNS 需另行规划迁移。

### 同时使用反向代理和 NodePort

在「系统设置 → 对外访问」填写主地址，例如 `http://test.com/rivomesh/`。使用 HTTP 时关闭 Secure Cookie 并确认风险。勾选「允许通过 IP 或 localhost 直接访问」，预检、发布并重启。该开关默认关闭，对应 `sessions.allowDirectAccess`。

- 访问 `http://test.com/rivomesh/` 时，浏览器使用前缀 `/rivomesh/`。Nginx 或 Ingress 可保留前缀或在转发时去掉前缀，必须保留原始 Host 和非默认端口。Nginx 可使用 `proxy_set_header Host $http_host;`。代理若改写为上游 IP，系统无法区分代理请求和 IP 直连。
- 可直接打开 `http://10.242.53.181:30196/`，无需登记 IP 或端口。主地址和直连分别登录，访问令牌和密码仍受原账号策略限制。组织登录会转到主地址完成，主地址不可用时需要其他登录方式。
- 直连与主地址使用相同协议。HTTPS 主地址需要直连入口也能提供有效的 HTTPS。主地址本身为 IP 时，相同 IP 和端口优先使用主路径。直连开关不会创建网络路由或限制来源网段，请通过网络策略控制可达范围。

### 组织登录的浏览器入口

推荐 HTTPS 域名或证书覆盖的 HTTPS IP，启用 Secure Cookie。仅在隔离开发网且身份提供方允许 HTTP 回调时，才使用以下配置。HTTP 会明文传输浏览器会话和授权码，不能抵御链路窃听或篡改。身份提供方继续使用 HTTPS，Ratis 节点之间继续使用双向 TLS。

```yaml
sessions:
  enabled: true
  secureCookie: false
  allowInsecureHttp: true
  publicOrigin: http://192.0.2.10:30196
```

这是新版的会话配置片段，合并到已有 sessions，保留其他参数。集群所有 Pod 使用同一外部地址。在身份提供方登记精确回调地址 `http://192.0.2.10:30196/auth/oidc/callback`，有路径前缀时在回调路径前加上该前缀。使用浏览器 GET 回调，跨站 POST 可能不携带 Lax Cookie。修改后重新登录。HTTP 开关不能解决各 Pod 使用不同账号目录的问题。

### 存量账号目录只读核对

将从每个 Pod 单独获取的管理员 `GET /api/accounts` 响应按序号保存到受保护的临时目录，如 `0.json`、`1.json`、`2.json`。副本数应与 StatefulSet 一致。每次取样使用空目录，预检会拒绝多余的编号文件、软链接和指向同一文件的硬链接。不要通过负载均衡入口重复取样。文件含账号信息，禁止提交到仓库。

```sh
python3 tools/ratis-account-preflight.py "$PRIVATE_EXPORT_DIR" --replicas 3
```

退出码 1 表示有本地目录或快照不一致，2 表示输入缺失或无效。0 只表示导出的共享目录模式、版本、修订、格式、账号、角色、租户及导出的资源归属一致，无法证明样本来源或备份可恢复。混合目录先保留各节点 PVC 和独立备份，不要强制认领、删除目录或修改已有集群的初始化策略。

### 单实例安装准备

把下方镜像地址换成集群可拉取的地址，然后构建和推送。

```sh
image=registry.example/rivomesh:0.1.0-candidate
docker build -t "$image" .
docker push "$image"
```

首次安装前准备私有的 `/private/rivomesh-token.env`，文件只包含一行 `token=实际私有令牌`。现有同名 Secret 可直接复用。

```sh
kubectl config current-context
kubectl apply -f deploy/kubernetes/namespace.yaml
kubectl -n rivomesh create secret generic rivomesh-auth \
  --from-env-file=/private/rivomesh-token.env
```

### 方式一：Helm

以下是 HTTPS 入口配置示例。将镜像地址、标签和浏览器访问的 HTTPS Origin 替换为现场值。若使用专用存储类，设置 `persistence.storageClass`。若使用既有 PVC，设置 `persistence.existingClaim`。

```sh
helm upgrade --install rivomesh deploy/helm/rivomesh -n rivomesh \
  --set image.repository=registry.example/rivomesh \
  --set-string image.tag=0.1.0-candidate \
  --set-string sessions.publicOrigin=https://sync.example.com \
  --wait --timeout 5m
```

### 方式二：kubectl 手动应用

从 [原生清单](../../deploy/kubernetes/rivomesh.yaml) 复制现场配置文件（以下以 `/private/rivomesh-site.yaml` 为例）。修改 Deployment 的 `image`，按现场存储设置 PVC 的 `storageClassName`、容量或已有 claim 名称。使用既有 PVC 时删去在该文件中创建新 claim 的资源段。确保 ConfigMap 中 `sessions.publicOrigin` 匹配实际 HTTPS 入口，令牌通过同命名空间下的 Secret 注入。使用此方式时，由 kubectl 单独管理这一套资源。

```sh
kubectl -n rivomesh apply -f /private/rivomesh-site.yaml
kubectl -n rivomesh rollout status deployment/rivomesh --timeout=5m
```

### 访问、日志与升级检查

```sh
kubectl -n rivomesh get pods,pvc,svc
kubectl -n rivomesh logs deployment/rivomesh --tail=100
kubectl -n rivomesh port-forward service/rivomesh 8080:8080
```

在另一终端请求 `http://127.0.0.1:8080/healthz` 和 `/readyz`。临时用纯 HTTP 访问测试控制台时，为该测试部署设置 `sessions.secureCookie=false`（原生 YAML 写 `secureCookie: false`），并清空 HTTPS `publicOrigin`。实际 HTTPS 入口保留 Secure Cookie。部署后可通过控制台导入任务 YAML。文件式任务放在数据 PVC 的 `/app/data/tasks`。数据库连接参数用 Pod 可达的 DNS 或地址。若任务 YAML 使用密码环境引用，通过 Deployment 的 `secretKeyRef` 为执行 Pod 注入对应变量。用 Helm 管理的环境将这些额外环境变量保存在可复用的渲染补丁或站点 Chart 中。Agent 启用 `workerSecretReferences` 时，同时按任务授权对应的变量。

```sh
task_id=sales-fanout
kubectl -n rivomesh exec deployment/rivomesh -- \
  tail -n 100 "/app/data/controller/logs/${task_id}.log"
```

Pod 反复重启时，先查看 `kubectl -n rivomesh describe pod <Pod名>` 的调度、镜像、Secret、PVC 及探针事件。当前 Pod 内的容器曾重启时，用 `kubectl -n rivomesh logs <Pod名> --previous` 查看上一实例。托管 Worker 原始日志从执行 Pod 的持久目录读取。

Ratis StatefulSet 上先在任务详情确认执行节点，再读取该节点对应 Pod 的日志。例如，原生 Ratis 清单中任务由 `rivomesh-raft-1` 执行时，可分别查看控制进程、Worker 现用日志和上次轮转日志。

```sh
pod=rivomesh-raft-1
task_id=sales-fanout
kubectl -n rivomesh logs "$pod" --tail=100
kubectl -n rivomesh exec "$pod" -- tail -n 100 "/app/data/controller/logs/${task_id}.log"
kubectl -n rivomesh exec "$pod" -- tail -n 100 "/app/data/controller/logs/${task_id}.log.1"
```

`.log.1` 首次轮转后才出现。任务发生接管时，按故障时间分别查看原节点和当前执行节点。保存排障日志前按[本地日志说明](local-development.md#日志打印与定位)处理凭据和业务数据。

单实例模板使用一个副本、Recreate 和 RWO PVC。更新时保留 claim、任务身份及外置控制库或日志库。原生 ConfigMap 或 Secret 更新后执行 `kubectl -n rivomesh rollout restart deployment/rivomesh`，然后等待 rollout 和源位点推进。Helm 更新平台配置会更新 Pod 规格中的配置摘要。多节点部署使用每节点独立发布、PVC 和 `nodeId`，按全局控制手册配置共享控制库。Helm 和原生清单均有 Kubernetes v1.31.0 双节点的实测记录。[Chart 参数](../../deploy/helm/rivomesh/values.yaml) · [全局控制](global-control.md) · [双节点复验](#双节点-k8s-实库复验)

## FAQ

**平台重启会重新全量吗？** 同任务配置及目标状态完整时从原断点恢复。控制目录不是业务库断点的替代品。

**暂停成功后还有其他节点写入吗？** 已初始化任务的共享暂停与业务事务使用同一任务行锁；暂停完成后旧 owner 不能再提交新的业务事务。初始化前的本机暂停没有跨部署全局效果。

**为什么任务等待资源？** 同时运行数达到 maxRunningTasks；停止一个任务或在硬件允许时调整平台配置并重启。

**为什么恢复请求失败？** 可能是错误版本已变化、数据库不可用或配置不匹配；刷新最新状态并修复原因，不修改断点来强行继续。

**能直接用这些清单跑所有新目标吗？** 不能。它们部署当前已实现服务；规划连接器会在能力页明确显示尚未实现。

## 开发验证

Maven verify 运行单元和 API 测试。在 Eclipse Temurin 21 LTS 上，`tests/matrix.sh` 默认测试 MySQL 5.7.44、8.0.46、8.2.0 和 8.4.13 的单机、GTID 主从切换和组复制档案。
可选 npm ci --prefix tests/ui --ignore-scripts 后执行 npm test --prefix tests/ui，验证实际 HTML/JavaScript 的 DOM 交互；仅开发测试需要相应 Node 版本，服务运行不需要 Node。
构建镜像后执行 python3 tests/deployment-check.py --image rivomesh:0.1.0-SNAPSHOT，检查 Helm/原生清单一致性及非 root 镜像、鉴权、配置权限、重复请求和卷恢复。脚本只删除自己创建的测试容器与卷，不部署到用户 K8s 集群。
原生 Chrome 测试打开实际控制台，验证键盘登录、刷新续登、诊断弹窗的可访问名称与移动端布局。更多操作和浏览器另行验收。[浏览器记录](../verification/README.md#worker-diagnostic-events-and-chrome-smoke)

控制台使用与 Rivomesh 官网一致的标识、浅色与深色配色。初始外观跟随浏览器的系统设置。导航栏的月亮或太阳按钮可切换外观，选择保存在当前浏览器。使用键盘时，可通过页面首个“跳到主要内容”链接略过导航。

## 独立账号与访问角色

用 [platform-rbac.yml](../../config/platform-rbac.yml) 替换共享令牌示例，设置三个令牌环境变量，运行 `java -jar rivomesh-app-0.1.0-SNAPSHOT.jar serve config/platform-rbac.yml`。令牌必须各不相同，为 24–4096 位可打印 ASCII；未解析的环境变量引用会被拒绝。最多配置 32 个用户，ID 唯一，且至少保留一位 ADMIN。令牌不是密码。浏览器登录后换取可撤销的短期会话，刷新可恢复；见[会话、HTTPS/CSRF及退出处理](browser-sessions.md)。

| 角色 | 查看任务/状态/能力目录 | 检查、启停、暂停、恢复已有任务 | 新建/导入配置 | 读取/编辑配置与版本历史 |
|---|---|---|---|---|
| VIEWER | 可以 | 不可以 | 不可以 | 不可以 |
| OPERATOR | 可以 | 可以 | 不可以 | 不可以 |
| ADMIN | 可以 | 可以 | 可以 | 可以 |

角色控制动作；VIEWER/OPERATOR可通过 `users[].taskIds` 精确限制任务。省略时保留部署内全部任务权限，空数组表示无任务权限；ADMIN全局管理。配置及撤销见[按任务授权](task-authorization.md)。运维角色仅允许 CHECK、START、STOP、PAUSE、RESUME、RESUME_TARGET；未来新增动作默认只允许管理员。API 在读取写请求正文或调用任务服务前拒绝无权请求；界面禁用对应按钮，服务端仍是最终权限边界。

`GET /api/session` 返回当前 ID、角色、权限和任务范围，不返回令牌或其他账号列表。界面刷新权限，退出或认证失效时清空草稿，旧登录迟到响应不能清除新登录。默认 CONFIG 模式从启动配置取身份；启用界面托管后由持久账号目录管理，配置/环境变化和重启不会覆盖托管授权。只有 ADMIN 可管理账号，操作、恢复和兼容边界见[账号管理](account-management.md)。

在 CONFIG 引导模式，`authToken` 对应管理员 `legacy-admin`。只使用独立账号时可省略。各账号使用不同凭据。激活托管账号后，持久化账号目录管理后续授权和凭据轮换。会话有效期、组织登录和审计归档按部署档案配置。 [登录会话](browser-sessions.md) · [组织登录](oidc-login.md) · [安全审计](security-audit.md)

Linux 可在现有服务命令/环境中指定该配置；Docker、原生 Kubernetes 通过挂载平台配置文件和注入对应 Secret/环境变量使用。默认 Helm/原生配置保留兼容的共享令牌；独立角色使用下方示例，两种配置均不嵌入令牌值。不要将令牌明文提交到 values 或导出诊断包。

Helm 角色配置：预先建立 Secret `rivomesh-accounts`，分别提供不同的 `admin-token`、`operator-token`、`viewer-token` 键，执行 `helm upgrade --install rivomesh deploy/helm/rivomesh -n rivomesh -f deploy/helm/rivomesh/values-rbac.yaml`。手动 YAML 使用 `deploy/kubernetes/rivomesh-rbac.yaml` 替代默认清单；同一资源选择一种管理方式/配置。两份原生文件均由 Chart 渲染并检查一致性。自定义用户格式为 `auth.users: [{id, role, secretRef: {name, key}}]`，`auth.legacyTokenEnabled: false` 关闭共享入口，至少保留一位 ADMIN。重复 ID/Secret 键、非法角色和令牌明文 `token` 字段在渲染时拒绝；不同 Secret 键内容恰好相同则由应用启动检查拒绝。

Secret 环境值在进程启动时读取。仅修改 Kubernetes Secret 不会轮换运行中的管理服务，修改后需执行受控滚动重启；角色/配置变化会改变部署的配置校验和。ConfigMap 和原生 YAML 均不写 Secret 内容。配置滚动更新和 Secret 轮换已通过双节点实测。

通过 HTTP 新建的配置记录 `createdBy`、`createdRole`、`createdAt`；任务操作记录认证得到的 `actorId`、`actorRole` 及异步结果，管理进程重启后仍保留。身份由服务端填写，请求正文里的身份字段不能冒名覆盖。新幂等回执将请求标识绑定身份/角色，同身份重放仍幂等，其他身份重放返回 `REQUEST_IDENTITY_CHANGED`。旧版无归属回执保持兼容；历史记录、直接文件/内部 API 变更不会被猜测归属。

这是有界操作历史：每任务保留 40 次操作、管理注册表保留 500 个请求回执，界面显示最近八次。独立全局审计已记录API拒绝/安全事件和异步操作结果，支持链校验、保留、ADMIN界面和导出，见[安全审计](security-audit.md)。它仍不等于外部不可变审计。


ClickHouse 目标使用原生版本物化和 FINAL 查询视图，事务内各行可能分批可见。
向导默认把支持的次级索引转换为非唯一跳数索引。点击“检查”后，在任务操作记录中
展开“检查结果与操作详情”，查看 `clickhouseIndexPlans` 中的不支持项及唯一性、排序、
全局路由的差异。早期仅同步数据的任务省略新字段时保留 NONE，也可通过 YAML 导入显式指定
`clickhouse.secondaryIndexes: NONE`。切换模式前请阅读 [ClickHouse 手册](clickhouse.md)。


Doris向导分别配置SQL和Stream Load HTTP入口、重定向白名单、副本/分桶及索引策略。默认3副本，单BE测试显式选1；展开检查结果的 `dorisIndexPlans` 查看索引差异。暂停显示物化在途未确认，不能作为业务切换屏障。首批身份检查需Doris ADMIN账号，完整范围见[Doris手册](doris.md)。

上述引导 Secret/环境重启说明适用于 CONFIG 或托管前的初始身份。启用托管后使用账号界面/API轮换；若移除引导凭据，请使用 accessMode: MANAGED 并保留匹配的控制/审计持久卷，见[账号管理](account-management.md)。

事务证据审阅采用可选控制协议5，支持管理员保存历史证据、原始/规范化事件分页及表格镜像；启用/升级及四类部署示例见[审阅手册](failure-review.md)。默认旧档案不自动升级。手工跳过、补偿和缺口台账仍未完成。

### 双节点 K8s 实库复验

已在 ARM64、双节点 Kubernetes v1.31.0 用同一构建分别测试 Helm 与原生 YAML。每种方式验证浏览器刷新保留登录、初始同步、RWO CSI 同卷重挂、停机期间增量追赶、配置滚动替换和 Secret 轮换。节点本地档案使用 `hostpath.csi.k8s.io`。共享 NFS CSI 档案还通过了应用镜像替换和跨节点重挂原卷，两种部署均保留原快照并自动续传。

将待验收镜像加载到隔离集群的所有节点，启用 `csi-hostpath-driver`，再执行下列命令。测试会创建并清理带随机名称的命名空间。

```sh
python3 tests/kubernetes-csi-runtime.py --context rivomesh-test \
  --image rivomesh:0.1.0-SNAPSHOT --output target/kubernetes-proof
```

复验共享卷时，准备可在两个节点先后挂载 ReadWriteOnce 卷的 StorageClass，并将升级前后的镜像都加载到各节点。隔离环境的 [NFS 测试配置](../../tests/kubernetes-nfs-fixture.yaml) 使用 Ganesha 服务和临时目录。安装 [NFS CSI 驱动](https://github.com/kubernetes-csi/csi-driver-nfs)，配置 StorageClass 的 provisioner 为 `nfs.csi.k8s.io`，`parameters.server` 填该服务的 ClusterIP，`parameters.share` 填 `/`，挂载参数使用实测的 `nfsvers=4.0`。

```sh
python3 tests/kubernetes-csi-runtime.py --context rivomesh-test \
  --storage-class rivomesh-shared --csi-driver nfs.csi.k8s.io \
  --image rivomesh:before --upgrade-image rivomesh:after --cross-node \
  --output target/kubernetes-shared-proof
```

计划迁移时，先确认旧 Pod 已退出，再在新节点挂回原 Claim。保留 Claim UID、PV 后端和应用配置，核对原快照标识、新租约及实际增量投递。外部日志可隔离仍存活的旧 Worker。切换到另一份 Agent 私有目录需要单独处理。

见[复验记录](../verification/README.md#lg-06-live-kubernetes-rwo-csi)。

附加节点故障档案在隔离的 Minikube 集群停止一个 worker，数据库保留在控制节点。原 worker 恢复后，任务挂载同一个卷并以更高日志租约继续增量。追加 `--worker-outage-node <测试 worker>` 可运行原生 YAML 故障档案。

### Java 21 部署

Docker 默认使用 Temurin 21 构建镜像和 Temurin 21 JRE。Helm 和原生 Kubernetes 使用构建出的应用镜像。Linux 上确认服务使用的 Java 可执行文件报告 Java 21。滚动替换应用时保留一个管理入口，逐个核对任务断点和执行租约。记录镜像摘要、Java 版本和应用包 SHA。

替换 Java 21 应用镜像前，记录 JAR 和镜像标识，核对任务期望状态，并按部署档案一致备份 Agent 目录、控制库和外部日志。滚动更新保留原持久卷。需要恢复时，先停写，恢复到协调一致的备份点，再核对目标原生回执和断点。首版回退范围以当前发布格式为准。[实测记录](../verification/README.md#java-21-exact-release-candidate)

### 数据工作区的受控写入连接

工作区提交、审批和执行权限按账号和连接授予。数据库登录方式、JDBC TLS 参数和变更档案在写入执行时分别校验。

- 未给 JDBC URL 配置证书校验时，可以用连接的普通模式完成写入。显式设置 `sslmode=disable` 或 `sslmode=require` 时，执行节点沿用该模式，无需配置 CA 文件。
- 使用 `sslmode=verify-ca` 或 `sslmode=verify-full` 时，可在单条连接的 JDBC URL 中设置 `sslrootcert`。把 CA 公共证书挂载到执行节点，并在控制器配置 `workspaceWriteCaDirectory`，例如 `/app/config/db-cas`。JDBC URL 示例为 `jdbc:postgresql://db.example/app?sslmode=verify-full&sslrootcert=/app/config/db-cas/db-ca.pem`。
- 已有的 `postgresQueryCaFile` 仍可提供默认 CA。既有写入档案继续使用原来的完整证书校验；新建或更新档案时记录由连接配置决定的 TLS 模式。写入账号和表列范围在受控变更档案里配置。

### 挂载文件结构

在数据工作区选取 CSV 或 Parquet 文件，点击「查看结构」，再执行查询。可使用 `DESCRIBE "orders" OFFSET 32 VERSION <sha256>` 继续读取字段，把占位符换成上一页返回的 64 位校验值。文件内容变化后需从第一页重新核对。VERSION 只验证此次结构查询。CSV 需要安装对应插件，行组数仅适用于 Parquet。

平铺目录按 `orders__part_east.csv`、`orders__part_west.csv` 这样的名称分组。选中成员后点击「查看分区」，执行 `SHOW PARTITIONS FROM "orders__part_east"`。名称不含扩展名，支持 OFFSET。Parquet 使用同一约定。该操作只列出当前挂载目录内的同组可见文件。

消息目录有指标时可点击「观察指标」，每 10 秒重新读取当前首屏。隐藏页面、断网或请求失败后停止。停止观察只结束读取，不取消远程作业或修改消费位点。

### MySQL 兼容产品的全量和增量

五种产品都可作为 JDBC 全量源和目标。Percona Server 8.4 与 PolarDB MySQL 8.0 采用 GTID 增量，需主节点、ROW 日志、FULL 行镜像及独立日志实例。PolarDB 云端验收待完成。

MariaDB、OceanBase MySQL 模式和 TiDB 默认仅全量。选择全量加增量时每个任务限定一个库和一个有主键的表。业务方必须在每个写事务中先锁定并递增该表的序号，再同时写入业务数据和完整变更镜像。未记录的写入不会同步。无法改造所有写入方时请使用仅全量。

业务表名以小写字母开头，限小写字母、数字和下划线，最长 57 字符。保留 rm_cdc_ 表名前缀和 _rm_ 列名前缀。以下示例使用 orders(id BIGINT PRIMARY KEY,n BIGINT NOT NULL)。先在停写期间初始化，确保所有表支持事务。镜像列与业务列同名同类型。

```sql
CREATE TABLE rm_cdc_head(table_name VARCHAR(64) PRIMARY KEY, epoch VARCHAR(64) NOT NULL, last_seq BIGINT NOT NULL);
CREATE TABLE rm_cdc_orders(
  _rm_epoch VARCHAR(64) NOT NULL, _rm_seq BIGINT NOT NULL,
  _rm_ordinal INT NOT NULL, _rm_side VARCHAR(2) NOT NULL, _rm_count INT NOT NULL,
  id BIGINT NOT NULL, n BIGINT NOT NULL,
  PRIMARY KEY(_rm_epoch,_rm_seq,_rm_ordinal,_rm_side)
);
INSERT INTO rm_cdc_head VALUES ('orders','run1',0);
START TRANSACTION;
UPDATE rm_cdc_head SET last_seq=last_seq+1 WHERE table_name='orders';
INSERT INTO orders VALUES (1,10);
INSERT INTO rm_cdc_orders SELECT epoch,last_seq,1,'I',1,id,n
FROM rm_cdc_head CROSS JOIN orders WHERE table_name='orders' AND id=1;
COMMIT;
```

示例中三个写操作必须各影响一行，否则回滚。每事务序号连续递增一次，_rm_count 为本事务业务操作总数，_rm_ordinal 从 1 连续编号。新增 I 写后像，删除 D 写前像，修改按相同编号写 U0 前像与 U1 后像。保持 epoch 不变并保留变更记录，缺口会停止同步。重建时更换 epoch 并重做全量。

### 其他 JDBC 源的事务变更表

KingbaseES、GBase 8c、GBase 8s、达梦、神通 Oscar、Db2、H2 和 SAP HANA 的增量源共用上节协议。默认仅全量。启用增量时选择单个模式中的一张普通主键表。变更表位于同一模式，头表的 table_name 保存目录返回的原始表名。保留表名前缀 rm_cdc_ 和列名前缀 _rm_。没有记录的写入无法采集，历史记录须保留到所有任务及恢复点均已越过对应序号。请先用测试表验证本机驱动、隔离级别和类型映射。

金仓和 GBase 8c 也可显式选择逻辑复制。使用独立的 PG 模式 UTF-8 数据库，仅保留一张普通主键表，使用小写 ASCII 标识符和 int4、varchar 字段。完成授权及 REPLICA IDENTITY FULL 设置后，由管理员创建持久逻辑槽。每槽一个任务。执行节点添加下列 JVM 参数，任务指定对应路由。启动基线需要短暂共享锁。监控 WAL 保留空间，禁止其他表写入、DDL 和 TRUNCATE。切换时间线或槽已越过断点时停止并重新核对基线。

- `-Drivomesh.logical.<source.clusterId>.slot=fixture`
- KingbaseES V009R001C001B0025 · decoderbufs · `source.captureRouteId=KINGBASE_DECODERBUFS_V1`
- GBase 8c V6 S1.3.0B19 · mppdb_decoding · `source.captureRouteId=GBASE8C_MPPDB_V1`


- 支持大写表名。对于目录中的 ORDERS，镜像表的精确名称为 "rm_cdc_ORDERS"，应使用双引号建表。头表 rm_cdc_head 和协议列按方言默认规则解析。业务列应与源表的大小写、类型、精度完全一致。
- GBase 8s 使用开启事务日志的数据库，源连接账号须为业务表和变更表属主。请避免其他属主创建同名变更表。
- 以上协议不代表数据库原生日志订阅。Oracle 已有的 Flashback 和 LogMiner 任务继续使用原有位点。


### 神通 Oscar 与 SAP HANA 同步限制

Oscar V8.0.251217 的 [系统 CDC 独立测试](../sdd/021-interactive-workspace/capture-5473d858/README.md) 已验证停写快照、反向提交、主键和值同时修改及中断恢复。只修改主键可能没有订阅事件，读取器会对账并在终态不一致时停止。该读取器需要表级共享锁并保留全部订阅历史，仅供隔离测试。向导中的 Oscar 任务仍使用事务变更表。

源端选择主库和明确的业务表，目标选择 PostgreSQL。增量遵循上述事务变更表协议。Oscar 需要读取 v$database 和系统目录。目标端支持 MySQL 或 PostgreSQL 源，新建业务表与回执表，使用全量或全量加增量模式。仅适用于普通标量和有界字符串。旧表复用、仅增量、外键和触发器尚未开放。请使用独立目标模式。

Oscar 使用 jdbc:oscar://host:2003/OSRDB。SAP HANA 使用租户端口，例如 jdbc:sap://host:30015/?encrypt=true。两个产品均需在执行节点安装相应厂商驱动。已验证神通 7.0.8 ARM64、8.0.251217 AMD64，以及 SAP HANA Express 2.00.089.06 单租户搭配 ngdbc 2.25.9。HANA 必须连接业务租户 SQL 端口。实测覆盖行存表和列存表 SQL 操作、快照、事务变更表和目标端恢复。其他版本及多节点拓扑需单独验收。

### Greenplum、Apache Cloudberry 与 Apache HBase 同步

Greenplum 与 Apache Cloudberry 支持 JDBC 全量及增量目标。源端默认全量。增量使用上文的事务变更表协议 TRANSACTIONAL_OUTBOX_V1，限单表。按实际数据库方言建表，为序号表和变更表分别设置与唯一键匹配的分布键，确保业务写入和变更记录同事务提交。没有记录的变化无法捕获。Greenplum 6.25.3 已实测，Cloudberry 增量仍需实库验收。

HBase 源通过 Stargate 读取最新单元格，全量期间须停写。增量可选择单 Region WAL 插件或应用事件，两者互斥。插件部署见 [HBase 连接器说明](../../connectors/products/nosql/hbase/README.md)。使用应用事件 HBASE_ORDERED_FEED_V1 时，在同一命名空间建立 rm_cdc_ 加业务表名的表，列族 rm。单一生产者在 rm:data 中写入 UTF-8 JSON。先初始化 head 行为 `{"epoch":"run","sequence":0}`。每次变更先发布不可变行 run-1、run-2 等，再推进 head。示例记录如下。

```json
{"epoch":"run","sequence":1,"row_key":"aw==","before":null,"after":[{"column_base64":"Zjp4","value_base64":"AQ==","timestamp":1714000000000}]}
```

新增的前镜像和删除的后镜像为 null，更新需完整前后镜像。生产者负责业务数据与事件一致性及故障补偿。缺号、代次变化或进度倒退会停止同步。应用事件模式不读取 WAL。使用 WAL 插件时所有列族须为全局复制、单版本、无 TTL。先停写，运行 SeedFeed 初始化历史行，并在全量结束且进入增量后恢复写入。禁止跳过 WAL、批量导入、历史时间戳、指定版本删除、分裂或合并 Region。

HBase 目标接收 PostgreSQL 全量或全量加增量，默认仅全量。增量要求源表有主键并提供完整行镜像。当前行使用 Put 和 Delete，跨行读取可能看到中间状态。需要完整事务时，按协调表的完成标记、摘要和记录数消费不可变版本。预建 rm_ 加小写源表名的专用表，仅保留 rm 列族且不设过期时间，禁止其他写入者。rm:data 保存表定义、按列顺序编码的行、分片回执和完成标记。单行编码上限 256 KiB。只消费已通过回读校验且存在 -seal 的快照。目标不会原地更新业务列族。

### Redis 专用实例的 PSYNC 采集

自动模式继续使用发布表 `rm_feed_redis_strings`。要使用原生复制，在新任务中指定 `source.captureRouteId=REDIS_PSYNC_V1`。仅限专用 Redis 7.4 单主、DB 0、字符串键。PSYNC 能读取整个实例，请勿使用共享实例。账号需要 INFO、PSYNC、REPLCONF 权限，RDB 须带长度和校验和。远端使用 rediss，明文只允许 127.0.0.1。

假设 source.clusterId 为 sample，在执行节点设置以下 JVM 参数。地址须与任务完全一致。

```text
-Drivomesh.psync.sample.endpoint=rediss://redis.example.org:6379/0
-Drivomesh.psync.sample.directory=/var/lib/rivomesh/psync/sample
```

提前在加密持久卷上创建权限为 0700 的目录。镜像包含可还原的原始值。迁移任务时同时迁移日志和状态目录，任务退役后再清理基线及失败遗留文件。复制 ID 变化、历史缺口或状态丢失时需重新建立基线。容量与命令限制见[采集验证记录](../sdd/021-interactive-workspace/native-capture.md)。

### Apache AGE 逻辑复制

自动模式继续使用 public.rm_graph_feed。使用 PostgreSQL 16、AGE 1.6.0 和 UTF8 时，可为新任务指定 `source.captureRouteId=AGE_PGOUTPUT_V1`，从一个固定图同步到 PostgreSQL。源端需启用逻辑复制，账号需能检查数据库身份、读取并短暂锁定全部标签表、读取及推进专用逻辑槽。

1. 为图内每个标签表（包括默认顶点和边）设置 REPLICA IDENTITY FULL。创建仅包含这些表的发布，显式逐表指定 ONLY，包含全部列、全部行和全部操作。任务运行期间保持标签和发布定义不变。
2. 创建专用持久化 pgoutput 逻辑槽。不要与其他任务或客户端共用。若 source.clusterId 为 sample，在执行节点设置 `-Drivomesh.age.sample.slot=age_reader` 和 `-Drivomesh.age.sample.publication=age_labels`，名称替换为实际值。
3. 任务建立快照视图时会短暂阻塞图写入。监控复制槽的 WAL 保留量，尤其是图长期无变更时。时间线变化、历史缺口、标签结构变化或不支持的事件会中止任务。确认原因后使用新槽和新基线恢复，不要手动推进原槽来跳过错误。

当前只覆盖固定图和可完整解码的 JSON 属性。详细限制和测试记录见[逻辑复制验收](../sdd/021-interactive-workspace/native-capture.md)。
