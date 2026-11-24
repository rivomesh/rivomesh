# Implementation order

RM-SDD-002 · v0.1 · ff82b84

Consolidate the public task format and remove legacy entry points first. Implement connectors on the common contracts. Verify business rows, receipts at the same cut and fault recovery on native databases. Record specific blockers and model evidence where the native environment is unavailable.

- Oracle 21c XE can run in a test environment. Oracle 19c ARM64 needs an authorized installer or existing instance.
- Run the actual `linux/amd64` SQL Server 2017, 2019, 2022 and 2025 engines in local Docker. The project accepted emulation on an ARM64 host for first-release functional qualification on 2026-11-22. Use Microsoft’s platform guidance for deployment and measure performance in the deployment environment.
- GBase 8a needs the vendor V9.5.3 FREE build or an authorized installation. Verify its own MPP receipts.

[Oracle container builds](https://github.com/oracle/docker-images/blob/main/OracleDatabase/SingleInstance/README.md) · [SQL Server containers](https://learn.microsoft.com/en-us/sql/linux/containers/deploy?view=sql-server-ver16) · [GBase 8a distribution](https://www.gbase.cn/download/gbase-8a?category=DOCUMENT)
