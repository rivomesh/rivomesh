# RM-SDD-022 · C6 本地契约测试 / Local contract tests

2026-12-29 · Corretto 23.0.2 · Java release 21 · Maven 3.8.4 · 单进程合成夹具 · PASS 16/16

本记录仅证明 SPI、判定函数和测试扩展。没有数据库或消息服务端、驱动、发布包、执行计划或实库回读，这些项对 C6 不适用。未改变产品验证等级和生产任务默认行为。制品标识使用本次被测类文件集合摘要，计划基线采用 [v0.1 范围摘要](scope.sha256)。

|任务 / C6|路径及对象|输入与预期|实际与复核|
|---|---|---|---|
|FD-02|FidelityProviderTest · description v1|嵌套缺失字段、重复头、精度与扩展值往返，拒绝错版本与资源，旧配对未知|PASS 2/2，Codec 往返相等，解码 AAEAAA==为 00 01 00 00，旧接口返回空声明|
|FD-03|FidelityPolicyTest · order.total|值相同但类型有损、仅可逆、缺解码证据、条件未证、无适用阶段、重复检查|PASS 3/3，有损与未知均不通过，只有可逆与精确通过无损条件，必需阶段不能声明跳过|
|FD-17|NativeMessageTest · original v1|字节键值、空载荷和墓碑、同名异型头、独立属性、Schema 引用、纳秒过期、确认点和回执|PASS 2/2，原件往返相等，到期即失效，源身份或游标不符的回执被拒绝|
|FD-25|ReservedFidelityTest · test provider|纳秒降毫秒、无键重试、隐藏字段当删除、遥测重放触发动作、计数重置当负增量|PASS 5/5，每组原契约通过、改变对应维度被拒绝。仅测试目录，无服务注册|
|回归|ConnectorProtocolTest|旧消息和采集协议原编码兼容|PASS 4/4|

## 复现

```sh
./build/maven -o -B -pl :rivomesh-app -am test -Dtest=FidelityProviderTest,FidelityPolicyTest,ConnectorProtocolTest,NativeMessageTest,ReservedFidelityTest -Dsurefire.failIfNoSpecifiedTests=false
```

报告见 connector-api 与 runtime 各自 target/surefire-reports 下同名测试 XML。按仓库相对路径排序，依次拼接下列类及其内部类的文件内容，计算 SHA-256。

```text
connector-api/target/classes/io/github/rivomesh/api/FidelityProvider$Check.class
connector-api/target/classes/io/github/rivomesh/api/FidelityProvider$Claim.class
connector-api/target/classes/io/github/rivomesh/api/FidelityProvider$Description.class
connector-api/target/classes/io/github/rivomesh/api/FidelityProvider$Descriptor.class
connector-api/target/classes/io/github/rivomesh/api/FidelityProvider$Grade.class
connector-api/target/classes/io/github/rivomesh/api/FidelityProvider$Scope.class
connector-api/target/classes/io/github/rivomesh/api/FidelityProvider.class
connector-api/target/classes/io/github/rivomesh/api/NativeMessage$Attribute.class
connector-api/target/classes/io/github/rivomesh/api/NativeMessage$Contract.class
connector-api/target/classes/io/github/rivomesh/api/NativeMessage$Delivery.class
connector-api/target/classes/io/github/rivomesh/api/NativeMessage$Octets.class
connector-api/target/classes/io/github/rivomesh/api/NativeMessage$Receipt.class
connector-api/target/classes/io/github/rivomesh/api/NativeMessage.class
connector-api/target/classes/io/github/rivomesh/api/NativeMessageRelay.class
runtime/target/classes/io/github/rivomesh/cdc/FidelityPolicy$Assessment.class
runtime/target/classes/io/github/rivomesh/cdc/FidelityPolicy$Decision.class
runtime/target/classes/io/github/rivomesh/cdc/FidelityPolicy$Requirement.class
runtime/target/classes/io/github/rivomesh/cdc/FidelityPolicy.class
SHA-256 cf0f859856c452b6261bc26c9fc2a6ecc8be66e24e6ca59977668d1066bf1b1f
```
