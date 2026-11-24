# GBase 8a 分析目标

`GBASE_8A` 已验证 GBase 8a MPP Cluster 9.5.3.28.12 FREE 和 JDBC 9.5.0.7-build1。验收集群有两个协调节点、两个数据节点及两个主分片，各有一份副本。Agent 使用 JDK 21 和厂商 8a JDBC，连接协调节点。可填写 `gbase8a.expectedVersion` 指定所需补丁版本。业务数据库与元数据库分开预留，给写入账号授予创建数据库、建表、建视图和读写权限。 [任务示例](../../config/gbase8a-v1.yml) · [厂商安装包和 JDBC 手册](https://www.gbase.cn/download/gbase-8a?category=DOCUMENT)

目标使用追加历史表和只读业务视图。快照完成标记发布后，视图才读取该快照的行。增量提交要求业务事件和全部物理行已可读。主键变更追加旧行的删除标记和新行版本，视图随提交标记切换。恢复时核对原存储身份和确认记录。缺失阶段数据会拦截提交，可以在原历史上重试。业务索引由分析查询和分布策略决定。

首版投影支持整数、布尔、精确小数、文本、JSON 文本和无主键行。物理标识统一转小写。大小写折叠冲突、已有同名对象和需要迁移的数据类型会停在检查阶段或建表阶段。单条规范化消息上限为 32 KiB。当前历史保留对存储需求有直接影响，生产容量、跨宿主机故障切换和其他小版本仍需按部署验收。

Docker 开发实例已用 PostgreSQL 17.12 模型验证暂存不可见、重复批次、原存储重连、物理行缺失和主键迁移。跨两个命名空间的提交标记已经写入、应用尚未确认时，强制停止模型数据库并从原 Docker 数据卷重启，再打开原 JDBC 日志重放同一事务，两个视图都保留正确结果，确认位点只推进一次。真实 MPP 集群也通过提交标记可见性、分布键变更、物理暂存行缺失拒绝、原存储重连及原 JDBC 日志重放。测试在 ARM64 Docker 的 amd64 模拟环境运行了厂商引擎。 [实测记录](../verification/first-release-connectors.json) [Docker 验收脚本](../../deploy/development/verify-gbase8a.sh)

使用同一 Docker 制品运行 MySQL 8.4.13 → GBase 8a 任务，验证全量后正常接入增量。停止协调节点后提交一笔包含主键迁移和无主键删除的事务。原协调节点恢复后，同一个 Worker 继续投递，目标保留精确小数、中文和正确的重复行计数。

原生验收时，将厂商 JDBC 放入开发实例的驱动目录。通过 `RIVO_GBASE8A_URL`、`RIVO_GBASE8A_USER`、`RIVO_GBASE8A_PASSWORD` 指定从 Docker 网络可访问的专用测试集群，再执行 `deploy/development/verify-gbase8a.sh native`。用例会生成独立的 `rm8a_` 测试数据库，覆盖物理行缺失后拒绝发布、原存储重连及原日志重放。
