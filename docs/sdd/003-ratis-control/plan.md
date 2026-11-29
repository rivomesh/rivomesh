# Ratis 实施顺序

RM-SDD-003 · v0.1 · ff82b84

1. 先验收实际 JVM 里的 Raft 提交、本地持久化、重启、快照与多数派故障。随后接入节点目录。测试阶段限制在同宿主机的回环网络。
2. 迁移任务事务、账号和会话。所有影响权限或执行归属的读取采用线性一致方式。业务 I/O 在提交后的执行阶段处理，使用现有幂等回执和日志隔离。
3. 交付认证入群、界面运维与 Linux、Docker、Helm 和原生 StatefulSet。先追平再纳入投票。缩容先排空并移除成员，再减少 Pod。
4. 对照所有公开配置逐项验收界面操作。完成原卷接管、备份、故障注入长稳和硬件容量测试。需要原卷永久丢失后自动接管的部署单列内置日志复制。

[Apache Ratis](https://ratis.apache.org/) · [Ratis 成员变更](https://apache.googlesource.com/ratis/%2B/7214931166164c8207947dfa916c2e499e4d7b0e/ratis-docs/src/site/markdown/membership-change.md)

## 本机节点目录预览

使用 JDK 21，在同一受信任主机或同一容器网络命名空间内启动。各进程沿用平台现有登录配置，设置独立的界面端口、`dataDirectory` 和 `tasksDirectory`。三个配置使用相同的 `cluster.id` 和成员表，并设置各自的 `nodeId`。单节点配置只需在成员表保留自身。

```yaml
cluster:
  id: local-ratis
  nodeId: node-a
  ratis:
    peers:
      node-a: 17101
      node-b: 17102
      node-c: 17103
```

分别执行 `java -jar <jar> serve <platform.yml>`。启动达到多数派后，使用管理员身份打开节点目录，或查看 `GET /api/nodes` 的 `controlBackend`、`nodes` 和 `localNodeId`。进程把 Raft 日志写到标准输出和标准错误，可通过启动服务的日志收集器或 `docker logs` 查看。排查启动失败时检查每个进程的端口、原有成员身份、成员表和 `/readyz`。

每个进程在自己的 `dataDirectory/ratis-control` 保留 Raft 日志、快照和可重建的 H2 投影。重启时挂载原目录。预览的节点间链路使用 IPv4 回环地址。三节点的换主验收在全部节点追平后进行。空白副本的投票受 Ratis 防止误格式化机制约束，认证入群和扩容必须先完成追平再计算可用票数。 [Apache Ratis RATIS-1995](https://github.com/apache/ratis/pull/1261)

该档案提供跨入口节点观察和本机任务控制。管理进程在少数派时启动，`/healthz` 表示进程存活，`/readyz` 返回 503。Worker 等待多数派确认注册。租约超时后，独立监控线程终止本机 Worker，控制授权恢复后等待旧进程退出，再从原任务日志续跑。已经登记的控制目录要求保留 Ratis 配置，防止同一目录意外以单机模式启动。

同一集群的任务 ID 首次执行时绑定到节点和它的原控制目录。复制同一任务到另一节点，或用空控制目录重新登记同名节点，都会拒绝启动和写入操作。重启原归属节点时保留控制目录、归属身份文件和任务日志。共享命令和恢复查询需要启用命令密钥。共享账号与浏览器会话按 T-RT-04 验收。业务 CDC 和任务检查点继续使用任务日志配置。

## 在独立地址之间启用双向 TLS

在每个节点的 `platform.yml` 使用同一份 `peerAddresses` 成员表和集群 ID。下例展示独立主机使用同一个端口。每台主机设置自己的 `nodeId` 与私有数据目录。

```yaml
cluster:
  id: warehouse-control
  nodeId: mesh-a
  ratis:
    commandKey: ${RIVOMESH_RATIS_COMMAND_KEY}
    peerAddresses:
      mesh-a: mesh-a.internal:19111
      mesh-b: mesh-b.internal:19111
      mesh-c: mesh-c.internal:19111
    tls:
      certificate: tls/peer.pem
      privateKey: tls/peer.key
      caCertificate: tls/ca.pem
```

为每个节点签发带对应通告 DNS 名的证书。证书需同时具备服务端与客户端用途。Raft 监听端口仅向本集群私网开放，CA 仅签发该集群的节点证书。三个路径可以相对于 `platform.yml`，且每个进程只能读取其自己的私钥。使用原成员名单与 CA 恢复卷。带双向 TLS 的固定成员组和回环组属于各自的部署档案。 [Apache Ratis 双向 TLS](https://ratis.apache.org/logservice/security.html)

## 在界面变更 Ratis 投票节点

在新的动态档案设置 `cluster.ratis.dynamicVoters: true`，使用 TLS 专用 CA、每节点证书、`tls.peerCertificateSha256` 和同一命令密钥。证书需包含节点通告地址的 DNS SAN，并支持服务端和客户端认证。运行 `openssl x509 -in peer.pem -outform DER | shasum -a 256` 计算指纹。重启时保留原 Raft 目录和启动档案。

准备候选时，设置同一集群 ID 和命令密钥。把当前可用投票节点的 Raft 地址和证书指纹作为种子。设置候选自己的 `joinAddress`，并在指纹表加上新证书。用 `python3 -c 'import secrets; print(secrets.token_urlsafe(32))'` 生成一次性凭据，按首次认领的方式计算 `joinCodeSha256`。启动候选后，在已有控制台的 **节点目录 → Ratis 投票节点** 输入候选 ID、Raft 地址、证书指纹和一次性凭据。候选以空 Raft 配置启动，追平后经多数派加入。从任一现有入口核对回执。使用共享账号档案时，候选加入后沿用集群账号。

移除节点前先迁移它归属的任务。在界面确认并等待已生效回执，随后再停止进程或调整副本数。原证书在其余节点被撤销。如需复用相同的节点 ID 或 StatefulSet 序号，按新节点流程准备新证书、新凭据和新数据目录。两节点均需在线才能提交写操作，三节点由两票提交，五节点由三票提交。故障后的同一成员用原目录和原证书恢复。 [Ratis 成员变更](https://apache.googlesource.com/ratis/%2B/7214931166164c8207947dfa916c2e499e4d7b0e/ratis-docs/src/site/markdown/membership-change.md)

## 使用 Helm 或原生 StatefulSet

原生清单以 `rivomesh` 命名空间、`rivomesh-raft` StatefulSet 和三个成员为例。Helm 用 release 名、命名空间和 `ratis.clusterDomain` 生成相同格式的地址。以默认设置为例，序号 0 的证书 SAN 为 `rivomesh-raft-0.rivomesh-raft-peers.rivomesh.svc.cluster.local`。其余节点按序号签发。部署前在所用命名空间准备下列 Secret。

- `rivomesh-auth` 的 `token` 含当前的控制台令牌。
- `rivomesh-ratis-control` 的 `command-key` 含同一份 Base64 编码的 32 字节命令密钥。
- `rivomesh-ratis-tls` 含 `ca.pem`，以及每个 Pod 对应的 `<pod>.pem` 和 `<pod>.key`，例如 `rivomesh-raft-0.pem` 与 `rivomesh-raft-0.key`。Pod 只挂载自身证书与私钥。

从仓库根目录选择一种方式部署。镜像可通过 Helm 的 `image.repository`、`image.tag` 或原生 YAML 中的 `image` 设置。

```bash
helm upgrade --install rivomesh-raft deploy/helm/rivomesh \
  -n rivomesh --set ratis.enabled=true

kubectl -n rivomesh apply -f deploy/kubernetes/rivomesh-ratis.yaml
```

无头服务在 Pod 就绪前发布节点地址，使同组节点能在建立多数派前互相解析。每个节点单独使用 `data-rivomesh-raft-<ordinal>` PVC。多成员部署会设置 PodDisruptionBudget，保护自愿驱逐时的写入多数派。调度器优先将成员分散到不同宿主机。Pod 通过逐个重建应用新配置，保留原卷。查看 `kubectl -n rivomesh logs rivomesh-raft-0` 和 Pod 的 Ready 状态。更新构建时，先保证其他成员就绪，再逐个重建 Pod 并确认其从原 PVC 恢复。静态档案在首次启动时设置成员数。已经初始化后，改变 StatefulSet 副本数需要先按 T-RT-05 变更成员资格。

动态档案的 Helm 配置设置 `ratis.dynamicVoters: true` 和初始投票数 `ratis.bootstrapReplicas`。为候选序号填写 `ratis.joiningNodes.<ordinal>.codeSha256`、`seedOrdinals` 以及按 Pod 名索引的 `ratis.peerCertificateSha256`。扩容时先配置证书和候选条目，再改 `ratis.replicas`，然后在现有控制台批准入群。缩容时先处理最高序号，迁移其已归属任务，等待移除回执，再降低副本数。保留原 PVC 供备份和调查。重新使用已移除的序号前，归档原 PVC，让新成员使用新卷、新证书和新的一次性凭据。

不用 Helm 管理 release 时，可用下列方式生成原生清单。保留生成清单与用于渲染的配置，扩缩容时按相同顺序更新后重新应用。

```bash
helm template rivomesh-raft deploy/helm/rivomesh -n rivomesh -f ratis-values.yml > ratis.generated.yml
kubectl -n rivomesh apply -f ratis.generated.yml
```

## 任务跨节点接管的验收顺序

1. 在 Ratis 记录已审批的接管意图，绑定任务修订、原归属、接收节点、两端注册代次、日志身份和请求 ID。
2. 复用现有外部日志接管流程。在任务日志冻结原写入者，固化位点和日志写入代次，保留可重试的原生记录。
3. 在接收 Worker 启动前，校验每个目标已完成写入代次隔离，并记录目标回执。无法提供隔离证明的目标继续固定归属，等待有证明的停机迁移。
4. 在 Ratis 确认接收方授权。重复请求复用原接管记录，遇到应答丢失或部分目标已提交时重新核验回执。Raft 提交索引和目标写入代次各自独立推进。

## 在接收节点执行计划接管

当前接管档案使用 MySQL 源、外置 PostgreSQL 任务日志，以及支持写入代次的事务型 SQL 目标。Ratis 保存控制状态，PostgreSQL 保存选用此外置日志的任务数据。建议使用三个投票节点，这样原节点离线时剩余两节点仍能审批和提交接管。

原任务使用 `journal.mode: EXTERNAL`、`managedWriter: true`、`splitStoreHandoff: true`，在首次启动前用 `java -jar <jar> init-writer <original-task.yml>` 初始化原写入者。接收节点导入相同任务 ID、数据源、目标与日志配置，设置自身 `nodeId` 和新的 `journal.writerAssignment` UUID，并保持停止。

1. 可访问时先停止原任务。等外部日志租约结束，并确认日志和所有目标已追平到共同位点。
2. 在接收节点的任务详情打开 **Ratis 任务接管**，输入原节点及其写入者 UUID，核对日志代次、事务序号与目标。
3. 确认接管。Ratis 记录请求，外部日志退役原写入者，目标端逐一提交代次隔离。发生错误时，回到接收节点继续同一请求。界面重新打开会查询保留的请求。
4. 看到接管完成后，在接收节点启动任务。已退役的目录和旧写入者 UUID 无法再次获得该任务。此流程要求存在完整的共同位点。没有共同位点或不支持目标隔离的任务保持原归属，等待进一步恢复。

通过 `python3 tests/ratis-worker-recovery.py --handoff` 复验原节点宕机、目标失败、接收节点重启、同一请求继续和旧 Worker 被拒绝。

## 使用共享浏览器会话

固定成员集群已配置同一命令密钥时，本机令牌登录产生的会话加密保存到 Ratis。切换同一控制台域名后的入口或重启控制节点后，浏览器保留登录状态。任一入口提交的退出对其他入口生效。少数派节点无法确认会话有效性，返回 `CONTROL_STORE_UNAVAILABLE`。

预配置账号模式要求各节点使用相同的账号和会话策略。将多个入口置于同一个 HTTPS 域名下，由负载均衡处理切换。浏览器 Cookie 按域名绑定，直接使用不同域名访问时，每个域名单独建立会话。

## 首次认领和共享账号

使用全新的 Ratis 控制目录。每个控制节点设置相同的命令密钥和认领摘要，无需预设账号或密码。用两次独立的 `python3 -c 'import secrets; print(secrets.token_urlsafe(32))'` 生成认领凭据和可选救援凭据，私下保管。用 `printf '%s' "$credential" | shasum -a 256` 计算各自的摘要，仅把摘要加入部署配置。

```yaml
accessMode: MANAGED
sessions:
  publicOrigin: https://console.example.org
cluster:
  ratis:
    managedAccess: true
    commandKey: ${RIVOMESH_RATIS_COMMAND_KEY}
    bootstrapCodeSha256: <bootstrap-sha256>
    recoveryCodeSha256: <optional-recovery-sha256>
```

保留本节前面说明的成员和双向 TLS 设置。Helm 使用 `ratis.managedAccess=true`、`auth.mode=MANAGED`、`auth.legacyTokenEnabled=false` 和 `sessions.publicOrigin`，并给出摘要值。上面的可选救援字段可在部署时省略。各入口达到多数派后，通过同一 HTTPS 控制台打开首次认领页面，输入认领凭据、管理员 ID 和自选密码。认领和管理员创建同时提交，凭据完成一次认领后失效。使用 **账号** 页面管理用户、授权范围和密码。账号修改后，受影响的共享会话以最新授权版本判定。

## 配置组织登录和救援

先使用已认领的管理员登录，在 **账号 → 组织登录配置** 填写 OIDC 提供方资料。授权地址和令牌地址使用与发行者相同的 HTTPS 主机和端口。使用 RS256 签名验证和授权码 PKCE。将页面提供的回调地址和所需的后通道注销地址登记到提供方，再按发行者和 subject 绑定已有账号。提交结果显示 Ratis 已生效版本。密钥轮换和停用会让旧配置签发的会话失效。客户端密钥加密存储，页面和读取接口仅显示是否已经配置。

如果管理员凭据丢失，先停止要操作的控制进程，保留其原控制目录。多节点组保持其余成员可用，命令所启动的本机 Raft 节点仍须取得多数派。用同一启动用户从本机终端执行 `java -jar <jar> recover-ratis-access <platform.yml> <adminId>`，按提示输入一次性救援凭据和新密码。成功后救援凭据被消费，原会话作废并写入共享审计。退出命令后恢复服务。单节点组同样先停主进程，再使用原目录执行恢复。

## 跨入口提交任务命令

为同一固定成员 Ratis 集群的每个节点设置 `cluster.ratis.commandKey: ${RIVOMESH_RATIS_COMMAND_KEY}`。变量值为同一份 32 字节随机密钥的 Base64 编码。当前跨入口档案使用各节点一致的配置账号，执行时在所属节点重新核对账号修订和权限。

从未开启命令队列的固定成员集群启用该档案时，先停止所有节点，再以相同密钥和队列上限启动。命令策略提交后，缺少密钥或密钥不匹配的节点保持未就绪。恢复正确配置后重启节点，原命令回执仍可查询。

管理员在节点目录展开 **已登记的集群任务**。目录按任务归属去重，即使其他节点为接管预置了同名任务。归属节点的心跳过期时，界面标记观察已过期。目录支持分页，可通过 `GET /api/cluster/tasks?limit=20` 读取，并在同一账号下把 `next` 用作其他入口的 `after`。

管理员可从任务行启动、停止已登记的任务并查询命令回执。原节点离线时，只要控制多数派存在，就可以提交命令。原节点恢复时，已经提交的 STOP 或 PAUSE 会先阻止 Worker 自动启动，直到命令处理结束。刷新界面后可用 **查询命令回执** 查看最近提交的命令，也可请求 `GET /api/tasks/<taskId>/control-commands/latest`。

配置更新和历史版本恢复也使用同一队列。较大的请求会先分段加密，再作为一条命令发布。复用原请求 ID 可查看同一提交，并通过 `GET /api/tasks/<taskId>/control-commands/<requestId>` 查询。控制记录保存加密请求及其执行摘要。任务所属节点继续使用现有 YAML、修订、原生执行和持久回执。

其他入口可通过 `GET /api/tasks/<taskId>/configuration` 读取原节点最近发布的脱敏配置。响应包含 `ownerNodeId`、`observedAt` 和修订号。原节点离线时仍可读取该快照。提交编辑时带上该修订号，由任务所属节点比较当前修订。

从集群任务目录的 **配置和历史** 可以预检修改、分页查看历史和审阅恢复差异。任务所属节点使用当前 YAML、原有凭据引用和修订执行这些查询。查询使用独立的限时通道；所属节点离线时返回 `OWNER_QUERY_UNAVAILABLE`，已持久提交的操作命令仍可等待节点恢复。

开启此档案后，Worker 取得执行资格前校验集群资源占用。Ratis 将逻辑任务归属和资源占用作为同一提交保存。不同任务不得为同一 MySQL 逻辑集群或候选地址使用相同 `serverId`，也不得使用重叠的目标业务命名空间。可共用目标管理命名空间；配置冲突会在 Worker 启动前返回 `REPLICATION_SERVER_ID_COLLISION` 或 `DESTINATION_OVERLAP`。同一任务的资源占用跨节点重启保留，底层目标的写入隔离继续按适配器执行。该档案在各节点运行同一构建版本，滚动升级另按 T-RT-06 验收。

在 **安全审计 → 集群任务与安全事件** 查看命令接收、所属节点接受和终态。命令和对应事件一并提交，可通过 `GET /api/cluster/audit` 查看并在其他入口按 `after`、`through` 固定同一窗口导出。登录、退出、OIDC、账号变更和权限拒绝先记入本机审计，再由节点异步登记到共享链。共享记录提供原节点、原审计库 ID、序号和哈希。失去多数派期间，本机继续记录，恢复后从原序号补传。若待补传历史已超过本机保留范围，共享链记录 `RATIS_SECURITY_AUDIT_GAP`。按保留边界核对外部归档。**本节点安全事件** 可查看完整本机链。

## 跨入口处理 SQL 失败

在集群任务目录打开 **查看任务**，定位失败目标和出错事务。需要跳过时先暂停整个任务，等 Worker 退出，再复核失败并确认要跳过的完整事务。仅目标处于暂停时，跳过命令返回 `SKIP_REQUIRES_PIPELINE_PAUSED`。确认跳过后按任务状态恢复目标和数据流，并检查后续位点及数据缺口。复核和跳过的命令回执可从其他入口查询。

`GET /api/tasks/<taskId>/recovery-receipts/<requestId>` 可从任一入口查询已提交的恢复回执。读取权限按任务和原节点范围检查，返回操作类型、结果及证据引用。Ratis 持久保留复核回执和加密摘要。原始与归一化行保留在任务所属节点的证据库。迁移卷时先停止该卷的全部写入进程，从保留备份恢复完整目录并保持其身份，再恢复同一成员配置。实测在独立新卷上恢复后，原始故障行可从其他入口读取且内容一致。

Kafka 目标暂停后，在失败目标详情中选择 **复核 Kafka 回执**。该命令验证前序已确认事务的原生提交记录及内容摘要。所属节点离线后，仍可通过同一请求 ID 查询已提交的回执。生产者只发出部分事务时，命令返回 `KAFKA_RECOVERY_PUBLICATION_UNCERTAIN`，目标位点和源失败数据保持原状。

配置独立 Kafka 控制主题后，可从任一入口对比同一份恢复通知预审。界面显示原生主题 ID、故障事务序号和通知内容摘要。预审会重新检查故障现场，检测到部分发布时拒绝生成计划。旧回执缺少配置版本时需重新执行 **复核 Kafka 回执**。

在 Ratis 执行节点设置 `kafkaPhysicalOwnershipEvidence: true` 并配置同一命令密钥。Helm 使用 `platform.kafkaPhysicalOwnershipEvidence=true`。使用控制台创建并指定归属节点，使任务有持久配置版本。重启 Worker 后，后续 Kafka 提交使用绑定到该任务版本和执行节点租约的签名。暂停任务并完成新的复核后，可以从任一入口核对 **Kafka 物理回执**。之前的回执只有在保存了同一版本的有效证明时才会通过验证。主题重建后会显示旧证明不适用。恢复通知审批和发送继续使用 JDBC 共享控制档案。

正在执行校验时，可从其他入口提交 **取消校验**。校验和取消分别保存回执，其他写操作继续等待当前流程结束。适用的修复和恢复取消沿用各自的归属、版本及范围校验。

通过 `python3 tests/ratis-worker-recovery.py --routed` 复验原节点离线、跨入口提交、重启后的停止优先和源库续传。

## 从任一入口创建并放置任务

在新建向导或导入 YAML 时选择执行节点。API 可在 `POST /api/tasks` 请求体指定 `ownerNodeId`。提交后可从集群任务目录或提示中的 **查询命令回执** 查看结果。任务导入完成时保持停止，独立启动命令才会写入目标。

1. 在任一入口提交指定执行节点的任务，校验节点注册代次、执行能力和原数据目录身份。并行请求竞争同一任务 ID 时，只有一项取得该归属。
2. 所属节点按原 YAML 规范预检，并将逻辑资源占用和归属写入同一事务。配置加载后记录有效修订和回执。新任务以停止状态出现，启动沿用独立命令和执行资格。
3. 在发出请求后断开入口，再由其他入口查询同一请求 ID。已实测所属节点在导入前强制重启，使用原目录恢复并完成待办。已持久提交的本机创建结果可在重启后用于重新提交共享回执。

## 恢复原节点的持久卷

1. 在节点仍可访问时，从控制台记录节点 ID、任务归属、配置版本和最近成功的源位点。安排停机时先暂停在该节点执行的任务，并确认 Worker 与观测已停止更新。
2. 停止要备份的控制进程。保留它的整个 `dataDirectory`、任务配置目录、外置校验归档目录和平台 YAML。若任务日志在自定义路径，另外保留其完整目录。使用外置日志时，按日志数据库的备份方案留存共同位点。用预置密钥保管系统备份环境变量引用及其秘密，限制存储与读取权限。
3. 恢复时先确认旧进程已关停，再将副本挂载到原路径，保留文件权限和目录身份。用原节点 ID、相同的成员表和命令密钥启动，从另一入口核对节点注册、任务归属、失败证据和恢复回执。逐个恢复节点以保持可用多数派。
4. 如果 Raft 报快照校验失败或低于必需的索引，保留现存卷并核对原始可用备份。删除失效快照会丢失拒绝回退所需的边界。只有任务日志能证明目标确认位点连续时，才启动恢复写入。可接管外置日志的档案按 **在接收节点执行计划接管** 流程验证原生写入代次。

Docker 验收使用独立的备份源卷与替换卷，核对原始故障行一致。集群级配置与密钥协调备份、持久卷丢失后的界面恢复仍属于 T-RT-08 的剩余范围。

## 加密备份和恢复任务配置

在 **配置和历史 → 加密配置备份** 输入独立的 32 字节 Base64 密钥，下载当前任务的加密 JSON。可用 `openssl rand -base64 32` 生成密钥，并单独保管。恢复时，打开同一任务，选择文件，看完预览后停止该任务并确认恢复。界面仅显示变更路径与能否复用当前日志。恢复检查任务 ID、配置修订与日志身份。导出包含原任务配置和凭据引用，外部凭据的值、Ratis 控制目录和数据日志按照各自的备份流程保存。

## 在控制台维护配置

| 配置 | 控制台入口 | 预检、生效和权限 |
| --- | --- | --- |
| 源、目标、映射、连接参数、日志模式和配额、DDL 和恢复策略 | **数据流 → 配置和历史** 的表单、高级 JSON 或 YAML/JSON 文件导入。创建时使用向导或导入完整 V1 配置。 | 管理员在原归属节点预检。普通修改以当前修订发布，涉及身份和位点的修改先走迁移。跨入口查看命令回执与已生效配置。 |
| 节点任务容量、并发数、Worker 堆、控制线程、轮询、报告与本机审计保留、归档回收及新任务自启 | **节点目录 → 节点运行设置**。 | 管理员预检并发布。目标节点把版本写入原卷，显示等待重启。按部署流程重启该节点后，查看已生效版本和实际容量。发布记录进入集群审计。 |
| 节点完整部署档案 | **节点运行设置 → 部署档案** 上传 YAML 或 JSON。 | 预检当前节点、集群身份、部署与发布版本。Ratis 保存指纹和审计记录。通过部署系统应用原文件，节点就绪后核对一致的生效指纹。 |
| 本地账号、权限、组织登录和客户端密钥 | **账号**。 | 共享账号和 OIDC 版本由 Ratis 提交，凭据变更按当前授权版本判定。 |
| 入群和移除节点、证书指纹 | **节点目录 → Ratis 投票节点**。 | 在 **节点运行设置 → 证书与命令密钥** 核对生效指纹、CA 和到期时间，再使用候选凭据批准入群。追平后提交并显示回执。证书更换通过受控迁移、移除旧成员并加入持有新证书的成员。 |
| 失败恢复、校验、修复和事务跳过 | **数据流 → 任务详情**。 | 各动作附带任务修订、证据和权限检查，并记录回执。 |
| 任务配置和节点配置的加密备份 | **配置和历史**、**节点备份与恢复**。 | 支持下载、预览和权限检查。恢复节点时使用原卷和本机救援命令。 |

部署档案负责首次启动所需的监听地址、原始成员、持久卷、CA、命令密钥和首次认领摘要。运行中的组按有序成员变更调整拓扑。节点运行设置的重启操作在 Linux 服务、Docker 或 Kubernetes 执行。

## 加密备份节点配置并恢复原卷

在 **节点目录 → 节点备份与恢复** 选择租约有效的节点。用独立的 32 字节 Base64 密钥下载加密 JSON，再从另一入口核对集群、节点、控制卷标识和导出时的 Raft 应用索引。归档包含生效的节点配置、命令密钥、本节点 TLS 文件和 `workerSecretReferences` 明确授权且当前有效的凭据值。密钥单独保管。证书私钥、命令密钥和凭据值仅保存在加密载荷中。跨入口传输使用一次性收件人密钥，备份密钥留在处理当前 HTTP 请求的入口。新密钥可用 `openssl rand -base64 32` 生成。

做好受控停机后备份原控制卷和任务配置卷。外部日志和目标数据库继续执行各自的备份。记录备份时间与卷标识，确保其他投票节点在恢复期间可以维持多数派。还原时，先确认它们仍保存需要的提交记录；应用索引用于核对归档与卷的采集顺序。用原服务用户执行：

```bash
java -jar rivomesh-app.jar restore-ratis-node-config \
  node.rivomesh-node-recovery.json /path/to/controller-copy /path/to/tasks-copy /path/to/new-config
```

按终端提示输入备份密钥。恢复命令核对原控制目录、Raft 节点身份和锁，写入新的私有配置目录，无需启动控制服务。启动时把两份卷挂回原平台配置中的路径，保留节点 ID 和网络地址。检查原 Worker 已停止、参数与新环境一致，然后通过恢复出的 `platform.json` 启动节点。如果磁盘无法恢复，从集群任务目录打开该任务的 **查看恢复步骤**。可用外部日志时评估受控接管。只有本地日志且原卷或备份均不可恢复时，核对源目标数据和可读源位点，再建立独立任务重新初始化。

## 使用独立数据组保存任务日志

此档案为本地 H2 任务日志提供独立的数据副本。数据组与控制组使用不同的 Ratis 组 ID、端口和持久目录。为每个数据节点创建含组 `id`、`nodeId`、`dataDirectory` 和 `peers` 地址表的配置。跨主机使用独立信任域和双向 TLS，按节点配置 `tls.certificate`、`tls.privateKey`、`tls.caCertificate`。仅本机实验可以使用回环地址。发布和读取端在 `archiveKeyEnvironment` 指定的环境变量中注入独立的 32 字节 Base64 密钥。

在三个数据节点分别运行 `java -jar rivomesh-app.jar ratis-data-peer replica.yml`。计划恢复时停止原 Worker 并等待其任务日志租约到期。使用归属节点的实际任务配置文件，按下列顺序保存和提取归档。通过 `ratis-data-head` 核对最新发布 ID。首次发布用 `-` 表示无旧版本，之后传入上次的 ID。发布中断后用原始归档、期望版本和请求 UUID 重试。

```bash
java -jar rivomesh-app.jar ratis-data-capture task.yml task-journal.zip
java -jar rivomesh-app.jar ratis-data-publish replica.yml task.yml task-journal.zip - "$request_uuid"
java -jar rivomesh-app.jar ratis-data-head replica.yml task-id
java -jar rivomesh-app.jar ratis-data-stage replica.yml task.yml "$request_uuid" /path/to/empty-output
```

发布需要数据多数派，归档校验任务指纹、日志代次、租约代次与流序号。提取只写入新目录。压缩归档暂限 6 MiB，展开后暂限 128 MiB。把新文件挂载到原任务日志路径前，先确认原 Worker 已停止、目标原生回执可核对。独立数据组、同步提交和自动接管已通过同一 Docker 宿主机的 MySQL → PostgreSQL 场景验收。 [H2 一致性备份说明](https://h2database.github.io/html/commands.html#backup)

持续复制可使用 `ratis-data-follow replica.yml task.yml 30`。最后一项是采集间隔秒数。发布者在私有任务目录保留未确认的归档和请求，重启后继续上传。对目标提交要求同步持久化的档案使用 `ratis-data-run replica.yml task.yml`。托管任务在节点平台文件设置 `dataReplicaProfile`，并在 V1 任务 YAML 设置 `journal.replicateLocalJournal: true`。工作节点从独立环境变量读取数据组密钥。

启用任务日志复制后，任务完整配置以加密形式提交到 Ratis 控制组。所属节点失联、控制多数派仍可用时，管理员可在其他节点进入任务配置并以独立密钥导出加密备份。导出绑定原归属和配置修订。待执行命令可能改动任务时，等待命令确认后再读取备份。

托管任务启动时，如果原所属节点的任务配置和控制状态仍在，丢失的本地 H2 日志可从已提交的任务数据归档恢复。已有本地日志继续使用当前文件。若数据组存在独立监督模式的写入租约记录，固定归属档案会拒绝接入该任务。

如需原节点与原卷同时丢失时自动接管，在两个执行节点分别运行 `ratis-data-supervise replica.yml task.yml`。两份任务配置的逻辑任务、源、目标和映射相同，每个节点使用自己的 `nodeId` 和持久化 `journal.path`。数据多数派决定谁持有写入租约。备用节点取得租约后，从最后提交的归档恢复，并按新的任务日志代次围栏启动目标写入。开始前停止该任务的旧普通 Worker 和周期归档发布者。自动档案适用于具备原生事务回执的目标。务必独立备份数据组密钥、TLS 配置和节点卷。

## 运行稳定性和容量验收

在隔离的 Docker 主机使用固定构建作为候选版本。测试创建三控制节点、MySQL 8.4 与 PostgreSQL 17。每轮停止一个节点并向源提交 20 笔事务，验证有多数派时同步继续。随后中断多数派，等待 Worker 停止，再向源写入一批，核对目标位点不变。恢复多数派后，确认原命令回执仍相同，并核对目标连续收到全部事务。

```bash
python3 tests/ratis-worker-recovery.py --artifact frozen.jar --soak-seconds 3600 \
  --soak-report new-report.jsonl --runtime-memory 4g --runtime-processors 2 \
  --controller-heap 512 --worker-heap 192
```

验收持续至少 1 小时，控制恢复 P95 上限为 30 秒。报告记录每轮恢复耗时、批次吞吐和资源采样，汇总给出持续时间及恢复尾延迟。长时间稳定性和独立物理故障域由部署方另行验证。 [验收汇总](acceptance.md#rt-09-一小时独立验收)

容量样本使用 Apple M1 Pro 的同一 Docker 宿主机，虚拟机配额为 10 CPU、约 15.6 GiB 内存。MySQL 8.4 → PostgreSQL 17 流水线实测三批，每批 50 笔单行事务。速率包含源端提交到目标端确认的时间。

| 控制与 Worker 共用的容器内存上限 | 每个控制 JVM 可见 CPU | 控制堆 / Worker 堆 | 三批吞吐中位数 | 批次范围 |
| --- | --- | --- | --- | --- |
| 2 GiB | 2 | 256 / 128 MiB | 13.19 笔/秒 | 7.21–16.68 笔/秒 |
| 4 GiB | 4 | 384 / 256 MiB | 15.60 笔/秒 | 5.99–25.97 笔/秒 |

复现使用 `tests/ratis-worker-recovery.py --capacity-report <report.json>`，并指定 `--runtime-memory`、`--runtime-processors`、`--controller-heap` 和 `--worker-heap`。样本仅覆盖上述单流水线、单行事务和宿主机。全量大表、多人并行任务和独立存储可按相同口径另采数据。

## 控制集群执行

用管理员账号从任一可用的 Ratis 控制台进入 **节点**。节点卡片的 **暂停此节点的任务** 会收回该节点上托管 Worker 的执行权限，其他节点继续执行自己的任务。也可以在节点的任务列表中单独暂停任务，命令会校验任务当前的所属节点和修订。拥有集群全局权限的管理员可以 **停止全部任务**，包括当前离线节点重启后尝试启动的任务。**解除集群停止** 会保留节点级暂停、任务自身的暂停或停止状态。

操作回执确认 Ratis 已持久提交策略。节点状态显示 Worker 正在退出或已经退出。失联节点收到新状态或原执行租约到期后会失去执行权限。人为暂停节点会保留任务归属，方便解除后在原节点续传。集群执行控制适用于控制台托管的 Worker。已部署 Ratis 集群应先将所有成员升级到包含此策略的版本，再启用集群暂停操作。

## 投票成员与容错

| Ratis 投票成员数 | 提交控制操作所需在线票数 | 可同时失联的投票成员数 |
| --- | --- | --- |
| 1 | 1 | 0 |
| 2 | 2 | 0 |
| 3 | 2 | 1 |
| 4 | 3 | 1 |
| 5 | 3 | 2 |

低于多数派时，集群拒绝提交控制操作，托管执行会随着租约到期而停止。恢复多数派后，可以读取原策略和回执。若要求两个执行节点中掉一个仍可操作，部署两个执行成员和一个纯投票成员。若要求三个执行节点中掉两个仍可操作，则部署三个执行成员和两个纯投票成员。四、五个执行节点分别需要三个、四个纯投票成员，才能承受只剩一个执行节点且额外投票成员都在线的场景。[Raft 论文](https://raft.github.io/raft.pdf)

Linux、Docker 和手工 Kubernetes 配置可以在所有成员上设置同一份 `cluster.ratis.voterOnlyNodes: [voter-c]`。Helm 可设置 `ratis.voterOnlyOrdinals`，例如三成员集群使用 `--set 'ratis.voterOnlyOrdinals={2}'`，将序号 2 的 Pod 配置为纯投票节点。该节点参与 Raft 投票、保留控制日志，并可提供控制台入口，任务执行容量为 0。每个投票成员使用独立持久卷，生产部署应将容错所需的投票成员分布在相应的故障域。

## 控制台托管任务自动接管

该档案支持 MySQL → PostgreSQL 全量加增量。在每个可接管的执行节点启用相同的 Ratis 控制集群和跨节点命令，配置指向同一个数据复制组的 `dataReplicaProfile`。候选节点需具备源库和目标库凭据及访问权限。纯投票控制成员可以提供入口和投票。

在创建向导 **同步日志存储** 区域选择本地持久卷并勾选 **启用任务自动接管**。也可在 V1 任务配置中声明。

```yaml
journal:
  mode: LOCAL
  replicateLocalJournal: true
  automaticFailover: true
```

任务发布首份可靠归档后具备接管条件。原所属节点租约到期时，集群检查期望运行状态、暂停策略、容量和数据归档，再提交候选归属。候选恢复任务配置和原进度，独立数据写入租约及目标写入代次保护恢复过程。可以在任一控制台查看新归属与共享审计。用户暂停、全停、待执行任务命令、资源不足或任一多数派不可用时，自动接管等待恢复条件。

## 控制台托管任务自动接管验收顺序

1. 只为已登记复制日志、可恢复配置以及目标原生写入回执的任务开启自动接管。随配置版本加密保存可恢复材料，保留密钥和凭据引用，候选执行节点校验配置指纹与依赖可用性。默认固定归属任务在原卷恢复后续传。
2. 原执行租约到期后，用同一次控制多数派提交核对原归属、期望运行状态、执行策略和候选容量，再为一个候选节点保留接管。正在全停、原节点被刻意暂停、任务本身暂停或已停止时，禁止自动接管。使用同一份可重放接管记录处理候选故障和命令重试。
3. 候选先取得任务数据多数派的写入租约，校验并恢复最后提交的日志和快照。待目标的新写入代次已建立且旧写入方被隔离后，再更新任务归属并接续同步。候选先持久保存配置和接管结果。中途失去任一多数派时，保留进度并停止写入。
4. 用真实数据库验证只保留一个执行节点而额外投票成员仍在线、旧执行节点及卷永久丢失、接管途中候选再次掉线、旧节点返回以及同期管理员下达暂停或全停。逐笔比对目标回执、日志代次和连续序号。
