# RM-SDD-027 · 验收记录 / Evidence

早期装配与合成目录证据见 PF-01 至 PF-04。本地独立实例的核验见下文。未连接业务数据库，发布尚未放行。The initial inventory is synthetic. Isolated database checks are recorded separately and do not qualify other products.

## PF-01 装配基线 / Assemblies

使用 JDK 21 和应用包分别启动两个独立 JVM。探针目录只包含 [ProductionProbe](../../../tests/fidelity/production/ProductionProbe.java) 编译结果，不加载测试类、测试服务描述或本机插件目录。可选包可用 `--csv`、`--http` 指定，主包可用 `--app` 指定。仓库根目录复跑命令如下。

```sh
./build/maven -B -s build/settings.xml -pl :rivomesh-app -am -Dtest=PipelineFidelityTest,FidelityPlanTest,FidelityReplayTest,ProjectionPreviewTest,PipelineConfigTest -Dsurefire.failIfNoSpecifiedTests=false package
# 如需重建两个独立扩展，请先将同版 connector-api 安装到本机 Maven 仓库。
./build/maven -B -s build/settings.xml -pl :rivomesh-connector-api -am -DskipTests install
./build/maven -B -s build/settings.xml -f connectors/products/lakehouse/csv/pom.xml package
./build/maven -B -s build/settings.xml -f connectors/products/messaging/http-receipt/pom.xml package
python3 tests/fidelity/production/check.py
python3 -m unittest discover -s tests/fidelity/production
node --test tests/ui/console.test.mjs
python3 tests/sdd-check.py
```

逐项输出到本机 `target/production-fidelity/report.json`。SHA-256 标识本次输入，重新构建须重新记录。

|制品 / Artifact|SHA-256|
|---|---|
|rivomesh-app-0.1.0-SNAPSHOT.jar|3a1141a71bf7f51f42d893a544b129cefc44567ac6dd172973726dc34b9fd3d6|
|rivomesh-csv-file-provider-0.1.0-SNAPSHOT.jar|be2d93ba62444f501b81f2a9004577026229af2696b83664e4e3c9e5dd093c04|
|rivomesh-http-receipt-provider-0.1.0-SNAPSHOT.jar|f0ce0cd1d86ce6fa933b9137c9b87b541654b6f1105400264bfb63592a8d98bb|

主包 46 源、46 目标和 H2 日志角色，合计 93 个角色、103 条路由。扩展后增加 CSV 源与目标、无统一档案的 HTTP 回执目标，合计 96 个角色、105 条路由。RabbitMQ 的队列源与目标按不同标识登记。与 022 的 47 组档案逐路径比对通过。

## PF-02 静态路径 / Static paths

|装配|源目标对|行级必要条件|流源专用|目标专用|目标无档案|三模式判断次数|
|---|---:|---:|---:|---:|---:|---:|
|主包|2116|1225|506|385|0|6348|
|含扩展|2256|1296|517|396|47|6768|

重叠情形先列无档案目标，再按流源、目标专用、行级分类。每对分别调用生产校验的仅全量、仅增量及全量接增量。NO_STATIC_REJECTION 仅指该检查没有拒绝。49 个产品或协议标识各有一个验收归属。清单负例覆盖漏项、重复、路径条件变化、归属和模式缺失。两次装配共享 022 档案和 027 归属表，没有复制第二份产品清单。

## PF-03 生产计划复现 / Synthetic catalog

两种装配各发现 20 个 FidelityProvider，普通任务可用的 Inspector 均为 0。以 sales.items 的主键 id 和独立唯一索引 uk_sku 为样本。未固定预览均返回 LEGACY 和 FIDELITY_INSPECTION_REQUIRED，占位引用均被同一错误阻断。以下为当前规划输出，未执行目标 DDL。

|产品|默认列|显式标量档案|业务唯一索引|源全部操作与同产品目标匹配|
|---|---|---|---|---|
|MySQL|BIGINT|INT|DOWNGRADE_UNIQUE|是|
|PostgreSQL|BIGINT|INTEGER|DOWNGRADE_UNIQUE|否|
|GaussDB|BIGINT|未指定|DOWNGRADE_UNIQUE|是|

PostgreSQL 的普通传输检查三种模式都未拒绝，但源操作集含 TRUNCATE，目标操作集不含该操作。PF-09 处理操作判断差异。默认类型、唯一性和核验器接入继续由后续任务处理。

## PF-04 预检诊断 / Diagnostics

复用 PipelineFidelity 的同一核验过程，移除预览中将所有校验失败归因于缺核验器的分支。Worker 在打开源连接前仍检查核验器。仅内部诊断向预览提供具体原因，外部异常内容不进入预览。未放宽已固定计划的失败条件。风险示例共 25 项，展示 16 项，标明省略 9 项。

核对调用入口、服务发现、计划引用及控制台渲染。未修改 SPI 注册、序列化计划、配置导入、旧备份恢复、路由、断点或写入路径，无数据迁移。026 与 027 共用范围及完成证据校验，保留 026 原摘要。

本批 Maven 相关测试 47 项、控制台测试 481 项、清单测试 3 项通过。

## PF-05 策略与任务来源 / Partial

新建向导和 YAML 导入在服务端识别来源，租户请求在解析连接引用之前保留来源。草稿显示每个目标的要求和引用是否固定。同产品要求严格，异产品要求无损。缺核验器时草稿显示未通过，允许保存未核验的导入草稿。现有未固定任务按原映射查看。普通编辑禁止删除或替换已固定引用，旧版恢复流程和配置指纹保持不变。

待完成独立复制来源识别、所有新任务启动入口的强制准入和逐项兼容例外确认与审计。当前装配缺生产核验器，预览要求尚未切换为所有未固定任务的运行策略。旧任务不自动改写。

## PF-06 完整检查范围 / Partial

用注入的单测核验器检查 65 张表，最后一张含 65 列。映射预览已截断，缺最后一列的声明仍阻止生成整单引用。此例只证明核验范围，不证明真实数据类型、索引目录、连接修订和身份绑定。生产核验器接入与真实索引状态区分待完成。

## PF-09 路由语义 / Partial

复制目录和保真预检复用单条路由的匹配条件。对声明受控范围的目标，行操作以外的源变更必须单独核验。PostgreSQL 的 TRUNCATE 需要独立证据，缺证时不能生成引用，快照不要求该项。Db2 仅快照排除纯日志路径，MariaDB 多条可选路径时遵循读取器绑定，不按声明顺序选择。仍需验证真实审批、流、别名和回执的独立执行与恢复。

## PF-10 物理目标表 / Partial

分片和合并的映射预览、目标预检和保真核验通过同一方法解析每个目标的物理表。保真检查要求额外的数据集路由证据。验证同目标两个物理分片的标识与 026 编译结果一致。多实例、跨目标和原生分区的端到端保真尚未验收。

### 本轮复测 / Follow-up checks

在 PF-01 的 Maven 测试列表追加 GlobalConfigurationTest、DatasetDeliveryTest、TaskAuthorizationTest、TaskRoleGrantsTest、PlatformConfigurationTest、ConfigurationDocumentsTest。后端 92 项、控制台 482 项通过。未部署，未连接业务库。

主包 SHA-256 为 `ff08b2bb62d5ee7f5bc366d85122f7dc52b4dcd1ad95f5d350cbf9850e3c21d1`。扩展摘要与 PF-01 相同。两种装配复测仍为 2,116 对和 2,256 对。MySQL、PostgreSQL 和 GaussDB 的新建草稿均要求 STRICT_NATIVE，缺核验器时 admitted 为 false。旧配置预览仍显示 LEGACY。

## PF-05 至 PF-08、PF-10 至 PF-12 · 本机 MySQL 8.4 / Local MySQL

本轮候选包 SHA-256 为 `80297d027af67626dec4b1ed70e94854d1e89cecca0276bd23f287789bfda605`，基线为 `ff08b2bb62d5ee7f5bc366d85122f7dc52b4dcd1ad95f5d350cbf9850e3c21d1`。扩展摘要同 PF-01。复测两个装配均发现 MysqlNativeTargetPairing 核验器。合成目录不具备打开的真实读取器，不能生成可执行引用。角色和路径数量同 PF-02。

### 复测方法 / Reproduction

使用 JDK 21、Docker 中已安装的 mysql:8.4.13 和独立的旧版应用包。每次创建两台随机命名的临时实例，只向本机回环地址发布随机端口。脚本结束时停止实例并销毁临时数据。基线包由测试人员提供，不能指向当前包。

```sh
python3 tests/fidelity/production/check.py
python3 -m unittest discover -s tests/fidelity/production
candidate=$(python3 build/runtime_artifact.py)
python3 tests/mysql-native-type-pairing.py --artifact "$candidate" --baseline-artifact "$baseline" \
  --extended --fidelity --snapshot-cuts --rollback-check --output target/production-fidelity/cuts.json
python3 tests/mysql-native-type-pairing.py --artifact "$candidate" --baseline-artifact "$baseline" \
  --extended --fidelity --rollback-check --output target/production-fidelity/upgrade.json
```

### 覆盖与边界 / Coverage

- 新建向导根据服务端公布的配对能力预检。通过后在保存请求中附带版本和摘要。配置或连接绑定变化后不得复用旧计划，迟到响应不得更新编辑器。服务端将新建、未指定旧档案且全部目标均支持原生计划的普通任务保留为待核验草稿。重启后仍拦截启动。首次固定引用不得夹带物理路由改变。旧注册记录、原生档案、冻结数据集不自动迁移。
- 通过已选源读取器、目标连接、版本、服务器标识、绑定修订及 InnoDB 对象标识核对目录。只接入 MySQL 8.4 独立主库与独立目标。需要读取相关目录，包括 INNODB_TABLES 和触发器可见性证据。权限不足、生成列、复杂索引、动态默认值、触发器及未覆盖类型不能作为严格等价证据。
- 65 张表各 65 列在 256 MB 堆下通过核验。最后一表的最后一列改为 TEXT 后整单拒绝，未生成引用。计划按有序 JSON 流式计算一次摘要。完整描述仅在核验后交给对应目标，配置保留版本化引用，不保存明文默认值、账号或核验器。
- 一源两目标分别自动建表、复用预建空表。核对 INT 主键、自增属性和显式零值、列默认值、BIT、ENUM、SET、DATETIME(6)、排序规则、业务唯一键与复合索引。验证增删改和事务内通过临时值交换唯一键，重复值被拒绝。两次强停分别在投递前及目标提交后，退出码为 81、82，快照 ID 相同。恢复并回读停机期间的写入。篡改引用、改变默认值及删除复合索引均被阻断。
- 复用 JdbcTargetPairings 装配、mysql-scalar-v2 类型转换、IndexPolicy 及既有日志和回执。已移除每条日志重新连接并核验完整目录的调用。新旧产品接口通过可选配对能力隔离，未添加第二条日志或写入链路。前端采用模拟 API 验证交互，实库使用打包应用的 check 和 run，不能替代完整的控制面到 Worker 实库验收。
- 当前未证明全部新建、复制及兼容例外审计流程，未持久化完整物理计划，未验证序列下一值、并发 DDL、通用依赖执行、旧任务显式迁移、多引擎或云端路径。本轮不据此关闭相关大项或提升其他连接器验证等级。
