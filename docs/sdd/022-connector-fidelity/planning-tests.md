# RM-SDD-022 · 规划、恢复与能力目录 / Planning, recovery and catalog

2026-12-29 · Corretto 23.0.2 · release 21 · Maven 3.8.4 · 本地隔离合成契约 C6 及目录 C5 · 54 项通过

|任务|测试输入与断言|实际结果|
|---|---|---|
|FD-29|FidelityEvidenceTest。SOURCE 路径、单机版本 8、decimal / uuid 两个类型。版本 7、不同拓扑、不同制品、模拟和无反例均不能升级。保留旧矩阵和同路径已验证类型。|PASS 3/3。旧矩阵缺省无保真声明。增加 uuid 后 decimal 仍通过，uuid 缺实测。|
|FD-29|replication-console.cjs。将服务端结果送入中英文目录渲染函数，检查类型及缺反例提示。|PASS。复制状态保持独立。使用 DOM 替身，未做部署浏览器测试。|
|FD-04|FidelityPlanTest。两个目标，缺解码、删除、TRUNCATE 或键冲突分别阻断。顺序改变不影响摘要，同名资源重建拒绝复用。|PASS 2/2。提供检查项的模拟配对已验证。生产端仍需从真实元数据生成检查项，并与预览、转换、快照及增量执行共用。|
|FD-05|FidelityReplayTest 和 PipelineConfigTest。默认、整数、postgresql-scalar-v2、mysql-scalar-v1 旧配置往返，版本化计划与旧配置冲突，摘要变化、缺复核器、目标集合不全。|PASS 3/3 和 30/30。没有复核器的固定计划在启动前拒绝。尚未执行旧包升级和日志持久化后、提交未确认两个故障点。|
|回归|FD-02、03、17、25 及旧消息协议|PASS 16/16，输入同 [C6 记录](contract-tests.md)。|

## 证据绑定

现有固定摘要的矩阵允许每条 route 额外包含 fidelity。types 是本次声明的类型清单，reports 中每项提供 type、version、topology、artifactSha256、reportSha256、level、positive、negative、readback。只有与当前路由下版本、拓扑及运行制品完全匹配的单份 LIVE 报告同时具备正例、反例和原生回读才通过。未提供报告时保持无证据。历史和模拟报告只展示。测试未创建生产报告或改变产品等级。

本地夹具无外部驱动、实库或发布包。摘要使用编译类文件集合，计划测试使用合成资源与动态摘要，独立实库回读不适用于本次契约测试。原始报告位于 connector-api/target/surefire-reports 与 runtime/target/surefire-reports/unit。

```sh
./build/maven -o -B -pl :rivomesh-app -am test -Dtest=PipelineConfigTest,FidelityReplayTest,FidelityPlanTest,FidelityEvidenceTest,FidelityProviderTest,FidelityPolicyTest,ConnectorProtocolTest,NativeMessageTest,ReservedFidelityTest -Dsurefire.failIfNoSpecifiedTests=false
node --check runtime/src/main/resources/console/app.js
node tests/replication-console.cjs
```

按路径排序拼接 FidelityPlan、FidelityEvidence、PipelineConfig、PipelineEngine、BuildQualification、ReplicationEvidence 及内部类的 36 份 class 文件，SHA-256 为 `f4f754596d200242934b5f306d93568892b4eec846fb38d1e4a94643c54e11bc`。
