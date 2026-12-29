# 工作区验收补测 · 2026-12-23

应用 SHA-256 为 `a0ea8821544b0f5bfdc7dc0e65d6a7c892e128831e66ebbb90c044d4d653a52a`。本批独立保留[矩阵](ws50-oscar-20261223/matrix.csv)和[证据](ws50-oscar-20261223/evidence.csv)，没有移用[前批](release-20261223.md)或[原生采集检查](native-capture.md)的结果。

**发布检查未通过。** 47 个产品中有 36 个至少完成一项实测，11 个仅模拟，0 个无证据。470 个动作中有 89 个只读实测、98 个写入实测、28 个模拟、255 个未验证。

仅模拟产品包括 CLOUDBERRY、DORIS、GAUSSDB、GBASE_8A、HIVE、IBM_DB2、IBM_MQ、ORACLE、POLARDB、SAP_HANA、STARROCKS。

|动作|实测产品数|模拟产品数|未验证产品数|
|---|---:|---:|---:|
|query|35|10|2|
|preview|21|1|25|
|submit|21|1|25|
|approve|21|1|25|
|direct|23|6|18|
|cancel|6|1|40|
|readback|23|6|18|
|export|12|0|35|
|metrics|21|0|26|
|recovery|4|2|41|

## 回归范围

- Oscar 的旧驱动在设置网络超时时抛出 AbstractMethodError，目录请求返回 409。注册和浏览路径共用 JDBC 超时设置，保留语句超时和请求时限。使用 shentongdata/shentongdb 和 oscarJDBC16.jar 验证查询、预览、申请、独立审批、直接执行、回读，以及 Chrome 导出和指标。取消与故障恢复仍缺实测。
- Elasticsearch 分别校验指标和文档变更断言。覆盖创建、申请、审批后执行、过期删除拒绝、删除和回读。OpenSearch 校验模板操作集合，为隔离账号增加 fixture 索引统计读取，继续拒绝访问 privatefixture。OpenSearch 本批只计查询。
- NATS JetStream 在两批中重复运行，只保留一套证据。GaussDB 使用一次性单节点容器，不能证明分布式 CN 故障切换。所有模拟结果均保留 SIMULATED。

## 复核与回退

在仓库根目录设置 J 指向上述应用包，然后执行以下命令。缺证据时审计退出码为 1，输出完整矩阵。若驱动兼容处理导致回归，恢复上一版应用及其配套驱动，重新验证目录与超时。未修改业务库或迁移数据。

```sh
python3 tests/workspace-release-audit-test.py
python3 tests/workspace-release-audit.py "$J" docs/sdd/021-interactive-workspace/ws50-oscar-20261223 > /tmp/ws50-recheck.csv
```

## 后续构建的 Redis 补测

[三节点证据](ws50-redis-20261223/evidence.csv)绑定应用 `0c892e1ad8aac377c71c77efca13514f06ab939ca45e2316ce90f0cf406be625`。审批后停掉预览节点，通过其余节点执行，再恢复节点并调用 listPage 校验列表值、游标和下标。使用过期授权版本查询返回 403。共通过查询、预览、申请、审批、直接执行、取消、回读和恢复八项。该批独立审计，不并入上方历史矩阵。
