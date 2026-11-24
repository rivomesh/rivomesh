# 验收清单

RM-SDD-002 · v0.1 · ff82b84

| 验收 | 通过条件 | 当前状态 |
|---|---|---|
| AC-EX-01 | CLI、导入、API、Worker 和向导统一使用显式 formatVersion: 1。旧 YAML 在任何写入前拒绝。删除仅旧执行路径可达的代码和夹具。保留现行内部位点、日志和回执契约的独立版本。 | DONE |
| AC-EX-02 | 分别验收 19c、21c XE 和 26ai Free 的 CDB/PDB 身份、同 SCN 快照、归档事务、原断点恢复和归档丢失。不同产品或版本使用对应的真实数据库。 | DONE |
| AC-EX-03 | 单 PDB 的预建目标用户和回执用户。验证自动建表、精确数值与字符语义、业务写入和回执原子提交、失败回滚、进程重启与原事务重试。 | DONE |
| AC-EX-04 | 验证 MPP 分布键变化、版本化写入、按提交标记可见、重复批次一致和原存储恢复。使用 8a 原生驱动和引擎核对故障语义。 | DONE |
| AC-EX-05 | 分别在 SQL Server 2017、2019、2022、2025 验收快照与 CDC LSN 交接、跨表提交顺序、更新前后镜像、断点重启和清理越界拒绝。 | DONE |
| AC-EX-06 | 分别在 SQL Server 2017、2019、2022、2025 验收建 schema 和表、精确映射、主键更新、多表事务及回执原子性、中断后的原事务恢复。 | DONE |

Oracle 19c 19.3.0.0.0、21c XE 和 26ai Free 均通过归档文件丢失和原 SCN 续传。19c 的端到端用例使用现有 Docker 开发容器中的独立 Controller 和 Worker。GBase 8a 9.5.3.28.12 FREE 已在双数据节点、双主分片及各一份副本的真实 MPP 集群上通过验收。 [证据](../../verification/first-release-connectors.json)

SQL Server 2017、2019、2022 和 2025 的源与目标均通过首版功能验收。实际运行环境为 ARM64 宿主机上的 Docker `linux/amd64` 模拟。 [逐版本证据](../../verification/first-release-connectors.json)
