# 实现顺序

RM-SDD-002 · v0.1 · ff82b84

先收敛公开任务格式并清理旧入口，再复用共享契约实现新连接器。各档案用原生数据库验证业务行、同切点回执以及故障恢复。没有原生条件时记录具体阻碍与模型证据。

- Oracle 的 21c XE 可用于测试，19c ARM64 需要授权安装包或连接到已有实例。
- SQL Server 2017、2019、2022、2025 在本机 Docker 中运行真实的 `linux/amd64` 引擎。2026-11-22 确认 ARM64 宿主机上的模拟运行可用于首版功能验收。生产平台支持按 Microsoft 文档，性能以部署环境的测量值为准。
- GBase 8a 使用厂商 V9.5.3 FREE 或授权环境。验证独立的 MPP 回执，不套用事务库假设。

[Oracle container builds](https://github.com/oracle/docker-images/blob/main/OracleDatabase/SingleInstance/README.md) · [SQL Server containers](https://learn.microsoft.com/en-us/sql/linux/containers/deploy?view=sql-server-ver16) · [GBase 8a distribution](https://www.gbase.cn/download/gbase-8a?category=DOCUMENT)
