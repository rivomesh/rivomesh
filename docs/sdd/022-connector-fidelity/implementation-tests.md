# RM-SDD-022 · 开发验收记录 / Local implementation checks

2026-12-29 · C3/C5/C6 · 本地单机、临时目录和隔离容器，合成数据。仅记录开发项，不跨构建合并发布证据，不变更产品验证等级。FD-30 仍要求同一候选包完整复跑。

|本地制品|SHA-256|用途|
|---|---|---|
|target/rivomesh-dev/db2-revision/app.jar|6bd595f517e666791cf7656df3a684d0efd8fddf0fa2615284323ba8cca48dc2|旧包创建配置及断点|
|target/fd-proof/current.jar (A)|64f84c4dc1147f2402d974742dfe6eed0adc0928391cc6523a17cdb12a13aafd|已有工作区协议回归|
|target/fd-proof/next.jar (B)|dcd046aafb764467a71a712f890e9ed4818eacaef9a94d36491fab9c3251ba30|升级、文档写入及目录复测|
|target/fd-proof/final.jar (C)|b9b96a2f0e0d22198fd351f2f99aef67a7181c5a27a78b35c4733fda29300a23|含导入预览，单元测试及打包|

## 计划与恢复

- FD-04 C6 PASS。PipelineFidelityTest 使用测试 Inspector 和实际转换器，在 orders.items.id BIGINT 同产品映射上得到 STRICT_NATIVE。两个 JVM 的 SHA-256 均为 `97a00c43c54f50056825a7b857aa0e46d2e17df521b2aeb2b5b1b552fd7dc74b`。缺 DECODE 声明、对象版本变化、目标不全、删除或 TRUNCATE 缺失、排序冲突、未知声明均阻断。FidelityPlanTest 和 FidelityPolicyTest 覆盖多目标求交，预检不激活写端。复核使用完整路由，独立于预览行数上限。
- FD-05 C3 PASS。FidelityCrashTest 在 H2 JDBC 上关闭并重开日志与目标，分别模拟持久化后以及提交未回执。连续两次恢复后核对原始字节、事务和回执。采用资源重开模拟崩溃，未杀系统进程。FidelityReplayTest 验证四种旧配置指纹及计划不兼容时拒绝启动。
- FD-05 B PASS。MySQL 8.4.13 与 PostgreSQL 17.12 单机，分别运行 `python3 tests/<mysql|postgres>-native-type-pairing.py --artifact B --baseline-artifact 旧包`，MySQL 另加 `--output target/fd-proof/next-mysql.json`。CLI 类型预览、旧包默认与整数配置、命名档案、精度、定长尾零、NULL、原生回读与强制重启续传通过。见 next-mysql.log、next-postgres.log。旧配置无新计划摘要。
- FD-28 C5/C6 PASS。PipelineEngine 的检查与映射预览共用 PipelineFidelity，Worker 复核同一引用。测试 Provider 下将预览序列化后与执行引用比对，伪造摘要及目标变化拒绝。Chrome 验证双语、双目标、列级缺证、修复建议和旧映射提示。向导新建与复制、配置编辑、管理员导入共用映射结果。导入预览不可用时提示错误，可保留原导入流程，固定计划执行仍须通过服务端复核。未授权的引用导入不增加元数据读取权限。
- 适用范围为通用实现。无 Inspector 的未固定任务沿用旧映射并提示缺核验，已固定任务缺核验时拒绝。各产品真实声明归各自任务，未声明全产品已启用严格模式。

## 工作区

在 tests/fixtures/workspace 下执行 `python3 <脚本>.py <本地 JAR> [参数]`。以下目录和工作区没有复制计划，摘要 N/A。日志在 target/fd-proof/ 同名 .log，前端单独使用当前源码。

|任务 / 路径|脚本与输入|预期和实际|
|---|---|---|
|FD-26 A|pg_grid_matrix POSTGRESQL、nosql，PostgreSQL、Redis 7.4.2、MongoDB 8.0|PASS 回滚、撤权、条件值和绝对 TTL、BSON 类型、截断、无 upsert|
|FD-26 B|mongo_changes 加 Chrome，elastic 8.17.4|PASS 外部修改、集合替换和过期删除均拒绝，新增、审批替换、直接删除及读回通过。初次超时及 HTTP 503，Docker 卷占用 96%，改挂 768 MiB 临时内存盘并加长初始化等待后通过，见 elastic-tmp.log|
|FD-26 C5|browser-fidelity、browser-key-value、workspace-writes|PASS 大数 9007199254740993、尾零、原始字节、脱敏与截断保护、数值导出、只读及条件编辑|
|FD-27 A Kafka 3.9.2|kafka|PASS 分区、组、lag、浏览前后位点、受控调整与发布独立回读|
|FD-27 A Pulsar 4.0.14|pulsar|PASS 命名空间、消息 ID、权限、超时、真实零、审批重放及独立回读|
|FD-27 A Redis Streams|streams、stream_publish|PASS 浏览不确认、撤权、审批及直接发布、重启重放|
|FD-27 A JetStream 2.11.8|jetstream|PASS 消费者指标、不投递或确认、过期尾位及发布回读|
|FD-27 A RabbitMQ 4.1 队列及 Stream|rabbit_queue|PASS 路由双向查询、空及非空位置、过期版本拒绝|
|FD-27 A EMQX 5.8.8|emqx_directory|PASS 节点、客户端、订阅、路由及指标，两个 HTTP 入口|
|FD-27 B ActiveMQ Classic 5.19.12、Artemis 2.57.0、RocketMQ 5.5.0|broker_directory 分别传 classic、artemis、rocket|PASS 原始指标、目录、详情、连接权限和过期版本。初次并行超时，改串行等待 25 秒，断言未变|
|FD-27 A IBM MQ|ibm_directory_check 加 allclient 9.4.4.0|PASS SDK 有无和 HTTP 兼容测试。未启动队列管理器，未做实机认证|

## 复现

JDK 23、release 21。C 共 89 通过、0 失败、1 跳过。WorkspaceReaderRolesTest 的跨库用例未配置 RIVOMESH_TEST_MULTI_DATABASE_PORT。报告在各模块 target/surefire-reports/unit。控制台选测 15 通过，工作区写入 22 通过，Chrome 159 两组通过，含基线 11 组消息目录模拟与零值、403、超时。

```sh
./build/maven -o -B -pl :rivomesh-app -am package -Dtest=TenantPreflightTest,WorkspaceGridProtocolTest,WorkspaceResultReferencesTest,WorkspaceMutationPlansTest,WorkspaceReaderRolesTest,PipelineFidelityTest,FidelityCrashTest,FanoutDispatcherTest,ProjectionPreviewTest,PipelineConfigTest,FidelityReplayTest,FidelityPlanTest,FidelityEvidenceTest,FidelityProviderTest,FidelityPolicyTest,ConnectorProtocolTest,NativeMessageTest,ReservedFidelityTest -Dsurefire.failIfNoSpecifiedTests=false
node --test --test-name-pattern='previews actual column|projection|mapping preview|message source workspaces|Redis CLI|stream publication previews|workspace loads indexes|YAML import|Ratis YAML|tenant.*import|edits.*task|cop(y|ies).*task' tests/ui/console.test.mjs
node --test tests/ui/workspace-writes.test.mjs
node tests/ui/browser-fidelity.mjs "$CHROME"
node tests/ui/browser-key-value.mjs "$CHROME"
```
