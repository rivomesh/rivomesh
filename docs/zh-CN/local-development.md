# 本地开发与日志

[English](../en/local-development.md) · [部署手册](console-and-deployment.md) · [版本兼容矩阵](compatibility.md)

## Docker 开发验收

运行 `deploy/development/refresh.sh`，从当前工作区构建开发镜像并更新固定容器 `rivomesh-dev-rivomesh-1`。打开 http://127.0.0.1:8080，使用 `deploy/development/.env` 中的访问令牌。每次刷新沿用 Compose 数据卷以及现有令牌。脚本核对就绪状态、登录、会话和适配器清单，并将当前镜像和 JAR 的标识写入 `target/rivomesh-dev/smoke.json`。启动或冒烟检查失败时恢复上一镜像。

把外置 JDBC JAR 放到 `deploy/development/drivers/`，刷新后控制台和 Worker 都会加载。新特性先在此镜像上验收，连接独立测试源或目标，记录厂商版本、结果和部署 JAR 的 SHA-256。需要原生 x86-64 或厂商引擎的用例可连接对应环境，沿用同一份部署制品。 [刷新脚本](../../deploy/development/refresh.sh)

已用 JDK 21 打包时，使用 `deploy/development/refresh.sh --artifact` 直接部署该制品。

要在连接器能力页显示当前构建的实测结果，运行 `RIVOMESH_DEV_MATRIX=/path/to/matrix.json deploy/development/refresh.sh --artifact /path/to/rivomesh.jar`。使用本机通过 `tests/recovery/release.py` 生成的可信矩阵。脚本在构建前核对制品摘要，并将矩阵摘要固定在开发镜像中。下次刷新未设置该变量时不会加载报告。通过的结果仅覆盖对应路径、版本及拓扑。

加载报告时，刷新脚本会逐项核对能力接口返回的制品、版本、拓扑、报告摘要和状态。若与验收矩阵不符，会尝试恢复上一镜像。验收通过的路径数记录在 `target/rivomesh-dev/smoke.json` 的 `verifiedRoutes` 字段。

刷新前会记录已有任务的目标回执。刷新后核对同一修订的回执可读且没有回退，并检查原先正常运行的任务恢复运行。任一检查失败会恢复上一镜像。

单节点开发环境可以在 `deploy/development/platform.yml` 的 `sessions` 中填写 `publicOrigin: http://rivomesh.test:8080` 和 `secureCookie: false`，也可以在「系统设置 → 节点运行」发布相同设置。开发域名应在本机解析到回环地址，Compose 保持只向回环地址发布端口。重启后用该域名打开控制台，并在身份源登记 `http://rivomesh.test:8080/auth/oidc/callback`。

通过 Nginx 在子路径提供服务时，可将出站地址设为 `http://rivomesh.test:8080/rivo`，并登记 `http://rivomesh.test:8080/rivo/auth/oidc/callback`。下方转发保留 `/rivo/` 前缀。

```nginx
location = /rivo {
    return 308 /rivo/;
}
location /rivo/ {
    proxy_pass http://127.0.0.1:8080;
    proxy_set_header Host $http_host;
}
```

## 从源码启动控制台

在仓库根目录操作。Maven 和应用都使用 Eclipse Temurin 21 LTS。控制台的 HTML、CSS 和 JavaScript 随应用 JAR 打包，启动时只需要 Java。Node.js 用于运行控制台测试。

```sh
java -version
mvn -version
./build/maven -B -s build/settings.xml -pl :rivomesh-app -am -DskipTests package

app="$(python3 build/runtime_artifact.py)"
export RIVOMESH_TOKEN="$(openssl rand -hex 32)"
java -Xmx512m -jar "$app" serve config/platform.yml
```

打开 http://127.0.0.1:8080，使用当前终端生成的令牌登录。控制台和健康检查可以在没有数据库连接时启动。若端口已被占用，在本地平台配置中改 `port` 后重启。默认任务目录为 `config/tasks/`，平台数据目录为 `data/platform/`。配置中的相对路径以该配置文件所在目录为准。[登录与会话](browser-sessions.md)

新建任务时，选择源版本与目标档案，填写实际连接、凭据和逐库映射。也可以导入 [MySQL 多库配置](../../config/pipeline-v1.yml)，只保留本地可连接的库和目标。这个模板使用 `MYSQL_PASSWORD`、`POSTGRES_PASSWORD`、`GAUSS_PASSWORD` 和 `RIVOMESH_NODE_ID` 等引用，运行前提供仍在配置中使用的变量。先执行“检查连接与对象”，再启动任务。检查读取源表结构和目标连接，启动时才验证写入权限和目标现状。

在 IDE 中可以从根 `pom.xml` 导入 Maven 工程。主类为 `io.github.rivomesh.Main`，模块选 `runtime`，工作目录选仓库根目录，程序参数填 `serve config/platform.yml`。要在断点中调试采集和写入，请直接运行下面的单任务入口。控制台会为每个已启动任务创建独立的 Worker JVM。替换应用代码或静态资源后，重新打包并重启进程。

## 前台运行单任务

用已填好地址、映射和独立日志路径的 任务配置，下面假定文件为 `config/dev-pipeline.yml`。使用与控制台不同的任务身份、目标命名空间和日志路径，或者先让控制台中的同一任务停止。

```sh
task="$PWD/config/dev-pipeline.yml"
java -jar "$app" check "$task"
java -jar "$app" run "$task"
```

`run` 在前台持续运行，按 Ctrl+C 触发关闭。在另一终端使用相同 JAR、配置和所需环境变量运行 `java -jar "$app" status "$task"`，读取已有日志库的源位点、订阅回执与错误代次。首次启动前先用 `check`。重新执行 `run` 时保留原配置身份、日志和目标回执，以便沿原断点续传。[命令和恢复](pipeline.md)

Oracle 源和 GBase 8s 目标需要自备 JDBC JAR。使用 `java -cp "$app:/path/to/driver.jar" io.github.rivomesh.Main check "$task"` 验证驱动，再用同一 classpath 执行 `run` 或 `serve`。外置厂商驱动构建还需要补齐该任务依赖的驱动，例如 MySQL Connector/J。[外置驱动构建及入口类](release-inventory.md)

## 日志打印与定位

| 场景 | 日志出口 |
|---|---|
| 前台 `serve` 或 `agent` | 控制进程的标准输出和标准错误，例如启动时打印监听地址。 |
| 前台 `run` | 单任务的标准输出和标准错误直接显示在终端。 |
| 控制台托管 Worker | 标准输出和标准错误合并，写到 `dataDirectory/logs/<任务ID>.log`，轮转时旧段是 `<任务ID>.log.1`。两段分别最多约 8 MiB。 |
| 控制台诊断 | 任务详情显示采集与目标的阶段事件、重试和暂停原因。原始文件通过执行节点的文件权限访问。 |

默认配置下可以用 `tail -n 100 data/platform/logs/<任务ID>.log` 看近期输出。日志会轮转，查看故障的前文时一并核对 `.log.1`。终端、Compose 或 Kubernetes 的进程日志只包含控制进程输出，托管 Worker 的日志请到执行节点读取。

在 Bash 或 Zsh 中可以边打印边保留本地排障日志。JVM 的 `-D` 参数放在 `-jar` 前。以下设置显示 SLF4J Simple 的时间、级别和线程，`run` 的直接诊断行继续按原格式输出。

```sh
set -o pipefail
umask 077
mkdir -p target/dev-logs
java -Dorg.slf4j.simpleLogger.defaultLogLevel=debug \
  -Dorg.slf4j.simpleLogger.showDateTime=true \
  -Dorg.slf4j.simpleLogger.dateTimeFormat="yyyy-MM-dd HH:mm:ss.SSS" \
  -jar "$app" run "$task" 2>&1 | tee -a target/dev-logs/worker.log
```

使用 JUL 的库由 `-Djava.util.logging.config.file=...` 配置。仓库内的 [logging.properties](../../tests/logging.properties) 是仅打印 WARNING 及以上的测试示例。控制台创建的 Worker 单独配置堆大小，父 JVM 的 `-D` 参数或 `JAVA_TOOL_OPTIONS` 默认不会传给它。调试 Worker 的库日志时使用上面的前台入口。

看到 `PIPELINE_DIAGNOSTIC` 时先看采集阶段和错误码。看到 `TARGET_RETRYING` 或 `TARGET_PAUSED` 时按目标 ID 核对目标连接、SQLState 和厂商错误码。看到 `JOURNAL_BACKPRESSURE` 时核对日志容量、磁盘可用空间及各订阅积压。日志级别与进度分开，核对采集或投递位点时使用状态命令或任务界面。分享诊断前去除连接凭据、SQL 值和业务数据。

## Docker Desktop 磁盘空间

出现 `No space left on device` 时，先检查容器数据路径的可用空间。Docker Desktop 虚拟磁盘可能已满，宿主机文件系统仍有余量。下面的清理命令按 RivoMesh 应用构建步骤筛选，仅删除超过 24 小时的可回收构建缓存。

```sh
docker exec rivomesh-dev-rivomesh-1 df -h /app/data
docker system df
docker buildx du --filter 'description~=rivomesh[.]jar|runtime/target/|build/settings[.]xml'
docker buildx prune --force --filter 'until=24h' \
  --filter 'description~=rivomesh[.]jar|runtime/target/|build/settings[.]xml'
```

释放空间后，等待现有开发容器和数据库恢复，再逐个重试初始化失败的临时夹具。验收中出现的失败保留在原报告。

## 本地验证

```sh
./build/maven -B -s build/settings.xml -pl :rivomesh-app -am test
python3 tests/sdd-check.py
npm --prefix tests/ui ci
npm --prefix tests/ui test
```

打包命令跳过测试。完整验证、物理临时目录配置、实库夹具和浏览器实测入口见[贡献指南](../../CONTRIBUTING.md)和[测试手册](../../tests/README.md)。
