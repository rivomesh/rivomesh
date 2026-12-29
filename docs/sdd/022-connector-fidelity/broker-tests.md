# RM-SDD-022 · FD-19 同协议消息验收

2026-12-29，开发验收。每行用例 ID 为 FD-19 / 源 ID / MESSAGE_STREAM → STREAM_PUBLISH / C4。样例与反例固定在[清单](baseline.json)。RABBITMQ_QUEUE 的目标 ID 是 RABBITMQ，其余目标 ID 与源一致。所有输入均为合成数据。

应用包 SHA-256 为 `70888a4104a2c4f28923571e81a1afe9295981830e9f34c8aa24658774d8c6d8`，计划范围为 `8b9b5a7925a17fa9346e5f8860b906cec492d9b42dfdf82e14e81d25a0705c36`。JDK 23.0.2，Maven 定向测试 24 项通过，无跳过。测试从同一应用包调用产品内的原件适配器，经现有 NativeMessage 和 JSON 编解码后交给目标客户端。未修改核心路由、默认投递契约或已有任务配置。当前证据覆盖适配器与原生客户端，不等同于在线任务切换、完整 Worker 升级回退或所有协议特性的验收。

## 对照记录

除 Redis、RocketMQ 外均使用两个本机隔离实例，独立客户端读目标，不从平台事件反解。二进制样例为 00 FF 03 00。重投预期按至少一次投递核对两份，Redis 显式 ID 幂等为一份。目标生成的 ID、投递序号与源断点分开核对。

|源 ID|镜像版本 / 客户端|输入、反例与实际回读|结果|
|---|---|---|---|
|REDIS_STREAMS|7.4.2 / Jedis 8.0.2|单实例 DB0 → DB1，orders 5-0，重复二进制字段、空键值共三对。重读组内 pending 后 XRANGE 仍一条，逐字节保序，同 ID 异值拒绝，最后 XACK|PASS|
|NATS_JETSTREAM|2.11.8 / jnats 2.26.4|orders.new，重复 Color 与 Reply-To 头保持。源序号 1 经 NAK 后目标序号 1、2，检查时间和各自的 ACK 回复地址，拒绝不同去重窗口。仅保留应用回复头，投递 inbox 由目标生成，不搬运源确认地址|PASS|
|RABBITMQ_QUEUE|4.3.8 / AMQP 5.36.0|events → new → orders，NACK 后重取。类型化整数、字节头、优先级、时间、关联 ID 与回复地址一致。TTL 只使用可信截止时间，过期、未知截止时间、错误路由先拒绝|PASS|
|RABBITMQ_STREAM|4.3.8 / Stream 1.13.1|orders 物理分区偏移 0，两次独立重读，目标偏移 0、1。原始 AMQP 1.0 消息段和解码后的注解、属性、二进制、截止时间都一致。错分区、错序、过期拒绝|PASS|
|EMQX|5.8.8 / Paho 1.2.5|orders/new，QoS 1 手动确认前断开。持久会话恢复后同包号同内容再达，保留 retain、重复用户属性、响应主题及关联字节，剩余过期时间递减。客户端没有报告 DUP，以会话恢复、同包号和单次源发布核对重投|PASS|
|ACTIVEMQ_CLASSIC|5.19.12 / OpenWire 5.16.8|orders 事务回滚，文本含中文与零字符，BytesMessage、整型、布尔、关联 ID、优先级和过期点独立读回。对象正文读取前拒绝，未反序列化对象|PASS|
|ACTIVEMQ_ARTEMIS|2.57.0 / CORE 2.19.1|ANYCAST 和 MULTICAST 分别回滚重取，读取地址、路由、二进制、属性类型、优先级和过期点。路由切换、AMQP 类型冒充 CORE 被拒绝|PASS|
|IBM_MQ|9.4.5.1-r1 / allclient 9.4.4.0、JMS 2.0.1|FDSOURCE → FDTARGET，DEV.QUEUE.1，MQMD、RFH2、CCSID 1208、关联 ID。同步点回退后 backoutCount 递增，完整数据区逐字节相同，目标新 ID。隐式转换及过期拒绝|PASS|
|ROCKETMQ|5.5.0 / client 5.5.1|单 NameServer 与 Broker，OrdersIn → OrdersOut，队列 1。普通与一级延迟消息按序可见，第二条在提交消费进度前按原偏移重取，独立读回 Keys、Tags、用户属性和正文。错偏移与未到可见时间拒绝，消费已到期消息不再重复延迟|PASS|

## 复现

仓库根目录运行。默认运行八组，IBM 单独使用本地 SDK 与已接受许可的隔离镜像。环境变量 IBM_MQ_SDK_CLASSPATH 指向 allclient 与 JMS API 两个 JAR。测试入口为 [check.sh](../../../tests/fidelity/broker/check.sh)。报告即上表，运行日志位于本地 target/fd7 下的 core.log、jms.log、rfinal.log、ibmfinal.log。

```sh
jar=runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar
bash tests/fidelity/broker/check.sh "$jar"
# 仅在已阅读并接受 IBM Developer 许可的本地环境执行
ACCEPT_IBM_DEVELOPER_LICENSE=yes bash tests/fidelity/broker/check.sh "$jar" IBM_MQ
```

首次合跑 IBM MQ 使用同名队列管理器，关联或目标身份组合断言失败。复测使用不同管理器名称，拆分关联 ID 与新消息 ID 两项断言，二者都通过。测试镜像和 JAR 未变。

```text
PASS REDIS_STREAMS native readback and redelivery
PASS NATS_JETSTREAM native readback and redelivery
PASS RABBITMQ_QUEUE native readback and redelivery
PASS RABBITMQ_STREAM byte-for-byte sections, partition, expiry and replay
PASS EMQX MQTT5 QoS1 reconnect, retain, repeated user properties, binary and expiry
PASS ACTIVEMQ_CLASSIC JMS text, bytes, properties, expiry and transactional replay
PASS ACTIVEMQ_ARTEMIS CORE ANYCAST, MULTICAST, binary, expiry and rollback
PASS ROCKETMQ delayed visibility, queue order, keys, tags, properties and offset replay
PASS IBM_MQ MQMD RFH2 CCSID correlation, no conversion, syncpoint backout
```
