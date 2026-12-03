# Oracle、openGauss 与分布式 GaussDB

先验证保存连接和外部日志，再按数据库版本验证源端与目标端恢复。

## 商用 GaussDB 增量采集

| 档案 | 首次现场验证 | 验收边界 |
|---|---|---|
| openGauss 7.0.0-RC3 | 运行现有 PG 兼容模式的 pgoutput 夹具 | 验证 RivoMesh 快照、事件日志和原槽恢复 |
| GaussDB 混合云开发者版 | 保留 JDBC 全量、目录和目标验收 | 华为明确该版本禁用逻辑解码、主备及容灾 |
| 商用集中式 | 确认主 DN、准确版本、SSL、逻辑日志及复制账号权限。用独立测试槽观察 `mppdb_decoding` 的事务输出 | 搭建原生事件解码与全量切点，核对持久化、确认、主备切换和过期位点 |
| 商用分布式 | 优先按分布式 V2.0-10.x 文档直连主 DN。记录 GTM、透明多写模式、分片与可用的 SSL/API 入口 | 使用真实多 CN/DN 验证跨分片完整性、顺序、重放、主备切换和扩缩容 |

参考 [华为开发者版说明](https://www.huaweicloud.com/intl/zh-cn/product/gaussdb/download.html) · [集中式 SQL 解码](https://support.huaweicloud.com/centralized-devg-v10-gaussdb/gaussdb-42-0459.html) · [分布式 SQL 解码](https://support.huaweicloud.com/intl/zh-cn/distributed-devg-v10-gaussdb/gaussdb-12-0403.html) · [openGauss wal2json](https://docs.opengauss.org/en/docs/latest-lite/extension_reference/extension_reference/server/wal2json.html)

1. **确认原生协议。** 在一次性数据库和独占测试槽执行已提交和回滚的 INSERT、UPDATE、DELETE，记录事务边界、键值和旧像。重复 `pg_logical_slot_peek_changes`，交叉核对槽的确认位置。先记录已持久化的事务与结束坐标，再验证该版本的槽推进函数或流式确认。只在测试或任务独占的槽上执行推进和删除。 [逻辑复制函数](https://support.huaweicloud.com/intl/zh-cn/distributed-ref-v10-gaussdb/gaussdb-08-0075.html)
2. **实现原生位点。** `GAUSSDB` 继续用统一产品标识。复用 `SourceAdapter`、事务日志、目标回执与测试契约。解码器和位点按 GaussDB 版本、输出插件和拓扑实现。集中式绑定实例、数据库、槽和本地 LSN。直连多 DN 时保存稳定的分片身份和各槽的位点。跨 DN 事务只有在相关分片完整、且该版本提供可验证的排序条件时才进入提交队列。各 DN 的 LSN 各自比较。
3. **核实 CN 解码的准入。** 分布式 V2.0-10.x 文档将 CN 强一致解码列为默认关闭，对版本、GTM 及服务权限单独验收。若实例开放该能力，先测清创建和推进槽、CSN 顺序及故障后的恢复，仍按所用协议独立保存位点。 [分布式解码概述](https://support.huaweicloud.com/intl/zh-cn/distributed-devg-v10-gaussdb/gaussdb-12-0401.html) · [解码选项](https://support.huaweicloud.com/distributed-devg-v10-gaussdb/gaussdb-12-0402.html)
4. **完成原生验收。** 用带业务序号和跨分片约束的测试数据对账。覆盖全量与增量间的并发写入、分片无流量、回滚、跨 DN 多表事务、两个持久化/确认边界的进程中断、提交结果未知、DN/CN 中断、原槽恢复、槽丢失或 WAL 过期、拓扑变化和 DDL 协议边界。扩缩容按现场版本的槽处理规则单项认证。分片身份或日志连续性无法证明时暂停任务，进入有审计的恢复流程。

公有云开发者试用需先确认集中式或分布式形态、能否直连所需入口、开启逻辑日志以及获得复制权限。本阶段结项包括官方接口和验收设计，商用采集的实库验收由 OG-04 跟踪。

OG-11 已用文档记录格式验证集中式 SQL LSN 事务边界。模拟槽只有在日志持久化后才推进，槽确认丢失后复读到原提交 LSN 再继续。实库接入前需验证独占槽与实例身份、`confirmed_flush` 的实际推进结果、更新与删除的完整旧像，以及 NULL、生成列和 DDL 的输出边界。分布式 CSN、跨 DN 合并和全量切点单独验收。 [集中式逻辑复制函数](https://support.huaweicloud.com/intl/en-us/centralized-ref-v10-gaussdb/gaussdb-38-0076.html)
