# RM-SDD-015 v0.1 · 任务

- [x] T-MF-01 文件管理、权限与版本
- [x] T-MF-02 连接串引用与修订
- [ ] T-MF-03 多数据库建连与任务执行
  - [x] Worker 使用固定版本，验证 PostgreSQL、openGauss、MySQL 和 SQL Server 的同步、Oracle 目标写入以及本机 Ratis 自动接管。
  - [x] 在隔离 Linux Docker 网络验收 Oracle Thin 23.26.4 与 Oracle Free。
  - [x] 在本机 Docker 模拟两个执行宿主机整机停机，验证双向接管、固定 CA 版本与原检查点。
  - [ ] 在两台物理宿主机上复验同一场景。
