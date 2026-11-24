# 控制台、多任务与部署

更新：2026-11-22。English: [Console and deployment](../en/console-and-deployment.md)。本页描述已实现功能；完整规划见[平台方案](platform-design.md)。

## 运行边界

每份任务在独立 Worker JVM 中运行，可限制堆大小和并发数。任务 YAML 使用 `formatVersion: 1`。向导展示控制器已开放的源和目标。 [运行手册](pipeline.md) · [版本矩阵](compatibility.md)

Web 工作台支持中英文切换、创建向导、连接/源对象检查、启停、共享暂停/恢复、运行/全量/积压状态及操作记录。已提供独立 VIEWER/OPERATOR/ADMIN 令牌身份；ADMIN 可编辑配置、轮换凭据及恢复版本。已提供逐行校验和共同暂停点的审阅修复；失败事务的补录、跳过和接管按具体目标档案启用。详见[校验](managed-validation.md)、[修复](managed-repair.md)。

默认控制范围为本机；可选 `cluster.sharedAccess=true`、`cluster.sharedTasks=true` 启用固定owner全局任务控制。任一入口可管理授权的远程任务，并区分持久接受、实际结果和未知状态。启用、独立目录/密钥、升级拒绝及Helm/原生双节点配置见[全局控制手册](global-control.md)。自动跨节点执行接管仍未完成。

### 固定成员 Ratis 档案

Ratis 控制面可使用每节点独立状态目录与内嵌 H2。Linux 和 Docker 可用 `cluster.ratis.peers` 在同一网络命名空间内配置回环端口。使用独立主机或容器地址时，配置 `cluster.ratis.peerAddresses` 与双向 TLS。每个节点用该集群专用 CA 签发的独立证书，证书 SAN 包含对应的通告主机名。日志与恢复操作见 [Ratis 实施及运维手册](../sdd/003-ratis-control/plan.md)。

Helm 使用 `ratis.enabled=true`，原生 Kubernetes 使用 [rivomesh-ratis.yaml](../../deploy/kubernetes/rivomesh-ratis.yaml)。两种方式均使用 StatefulSet、每节点独立 PVC 和用于 Raft 的无头服务。首次创建时选择副本数。保留域名、节点名与 PVC 身份，受控变更成员名单的流程在 T-RT-05 验收。

## 本机启动

从源码启动、IDE 调试、单任务前台运行和日志级别见[本地开发与日志](local-development.md)。

Maven 构建、Controller、Agent 及各 Worker 统一使用 Eclipse Temurin 21 LTS。

```bash
mvn -s build/settings.xml verify
export RIVOMESH_TOKEN="$(openssl rand -hex 32)"
# 如任务使用密码环境变量，在启动平台前一并设置 MYSQL_PASSWORD / GAUSSDB_PASSWORD。
java -Xmx128m -jar sync-app/target/rivomesh-app-0.1.0-SNAPSHOT.jar serve config/platform.yml
```

访问 http://127.0.0.1:8080，用 RIVOMESH_TOKEN 的值登录。默认仅监听本机；令牌至少 24 字节，不能放在 URL 中。远程访问通过合适的 TLS 入口或隧道；控制台自身当前提供 HTTP。

界面创建不会自动启动任务。先执行“检查连接与对象”，再启动；检查读取源结构并验证目标连接，不执行建表，也不替代启动时的目标空表、DDL/复制权限验证。当前向导只配置已有运行适配器，高级主备地址等参数可通过文件导入。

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

## 暂停、停止与恢复

- 停止本机 Worker：只影响当前平台进程托管的 Worker；其他部署的备用节点仍可能接管。
- 暂停共享任务：目标已有任务时，同步更新共享 PAUSED 并使旧 owner 失效，备用节点也不能继续。若共享任务尚未初始化，仅记录本机暂停，结果显示 LOCAL_PAUSED_NOT_INITIALIZED。
- 修复后恢复：绑定本次错误计数，重试原失败事务。旧恢复请求不能清除后来出现的新故障，重启也不跳过暂停。

失败不会删除队列或修改 GTID。UI 可以执行恢复，源端复制 SQL 错误仍需要数据库管理员修复。状态查询失败时显示上次成功时间和故障提示，不把缓存结果当作实时健康。
工作台每任务最多展示前 100 张表的进度并显示总表数，其他表继续正常同步；全表状态仍可通过 CLI 获取，后续补充分页检索。

任务详情分别显示 Worker 进程与采集租约。采集租约按日志库时钟判断，`captureLeaseState` 可为已持有、已过期或未持有。无法取得最新日志状态时，界面显示租约未知。进程仍在而采集停滞时，可同时查看源端失败阶段和最后断点。

管理员可以从任一管理入口打开 任务的**采集诊断记录**。执行节点返回带时间的采集启动、失败阶段、重试和日志背压事件。最多读取两个 64 KiB 分段，每页上限 25 条，分页使用不透明游标。`GET /api/tasks/{id}/diagnostics?limit=20&after={cursor}` 沿用现有授权和远端查询限额。执行节点失联时返回暂不可用，游标过期时重新打开第一页。阶段事件仅含类型和阶段，原始 Worker 日志保存在私有目录。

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
sudo install -m 0644 sync-app/target/rivomesh-app-0.1.0-SNAPSHOT.jar /opt/rivomesh/rivomesh.jar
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

在目标集群上下文核对镜像仓库、镜像架构、命名空间和可绑定的 StorageClass。控制容器和 Worker 共用 Pod 内存预算，默认控制进程堆 512 MiB，最多运行两个 256 MiB Worker，Pod 容器内存上限为 2 GiB。数据挂载在 `/app/data`，保留 PVC 中的任务、控制状态和 LOCAL 日志库。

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

在 CONFIG/引导模式，旧 `authToken` 对应全权管理员 `legacy-admin`；采用独立账号时可省略。若与 `users` 同时保留，两种方式均有效，用户不能复用共享令牌。本地用户/授权界面、令牌轮换及离线恢复已提供；OIDC/SSO、令牌有效期和外部不可变审计锚点仍未完成。已有任务操作历史继续保留，完整权限/审计工作流仍在补齐。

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
