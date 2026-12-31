# RM-SDD-027 · 生产任务保真与对象生命周期 · 任务

[规格](spec.md) · [计划](plan.md) · [任务](tasks.md) · [验收](acceptance.md)


## A · 基线与诊断

- [x] T-PF-01 装配基线 · P0 · DONE · 依赖 —
- [x] T-PF-02 路径检查及漏项检测 · P0 · DONE · 依赖 PF-01
- [x] T-PF-03 生产计划复现 · P0 · DONE · 依赖 PF-01
- [x] T-PF-04 诊断分流 · P0 · DONE · 依赖 PF-03

## B · 首条严格链路

- [ ] T-PF-05 策略与任务来源 · P0 · PARTIAL · 依赖 PF-02, PF-04
- [ ] T-PF-06 真实核验与完整范围 · P0 · PARTIAL · 依赖 PF-05
- [ ] T-PF-07 可执行计划 · P0 · PARTIAL · 依赖 PF-06
- [ ] T-PF-08 MySQL 首条严格链路 · P0 · PARTIAL · 依赖 PF-07

## C · 执行与升级

- [ ] T-PF-09 路由语义统一 · P0 · PARTIAL · 依赖 PF-07
- [ ] T-PF-10 目标隔离及数据集 · P0 · PARTIAL · 依赖 PF-08, PF-09
- [ ] T-PF-11 热路径和存量恢复 · P0 · PARTIAL · 依赖 PF-07
- [ ] T-PF-12 结构依赖与已有目标 · P0 · PARTIAL · 依赖 PF-07

## D · 关系库专项

- [ ] T-PF-13 PostgreSQL 静态保真 · P0 · NEW · 依赖 PF-09, PF-12
- [ ] T-PF-14 GaussDB 静态保真 · P0 · NEW · 依赖 PF-09, PF-12

## E · 动态对象与恢复

- [ ] T-PF-15 显式动态范围 · P0 · NEW · 依赖 PF-05
- [ ] T-PF-16 对象身份和纳入记录 · P0 · NEW · 依赖 PF-15, PF-07
- [ ] T-PF-17 新建数据库与空库 · P0 · NEW · 依赖 PF-16
- [ ] T-PF-18 库改名与迁移 · P0 · NEW · 依赖 PF-17
- [ ] T-PF-19 新建空 Schema · P0 · NEW · 依赖 PF-16
- [ ] T-PF-20 Schema 改名与移动 · P0 · NEW · 依赖 PF-19
- [ ] T-PF-21 新建表与首笔写入 · P0 · NEW · 依赖 PF-16, PF-11
- [ ] T-PF-22 表改名与跨库移动 · P0 · NEW · 依赖 PF-21
- [ ] T-PF-23 列与约束变更 · P0 · NEW · 依赖 PF-21, PF-12
- [ ] T-PF-24 独立索引生命周期 · P0 · NEW · 依赖 PF-21, PF-12
- [ ] T-PF-25 受控删除与同名重建 · P0 · NEW · 依赖 PF-18, PF-20, PF-22, PF-23, PF-24
- [ ] T-PF-26 DDL 顺序与恢复 · P0 · NEW · 依赖 PF-25, PF-13, PF-14
- [ ] T-PF-27 可见性与追平判定 · P0 · NEW · 依赖 PF-16, PF-21

## F · 逐产品验收与清理

- [ ] T-PF-28 其他关系数据库 · P1 · NEW · 依赖 PF-10, PF-26
- [ ] T-PF-29 分析数据库 · P1 · NEW · 依赖 PF-10, PF-26
- [ ] T-PF-30 文档、宽列与键值 · P1 · NEW · 依赖 PF-09, PF-16, PF-27
- [ ] T-PF-31 图、搜索与向量 · P1 · NEW · 依赖 PF-09, PF-16, PF-27
- [ ] T-PF-32 文件与湖仓 · P1 · NEW · 依赖 PF-10, PF-16
- [ ] T-PF-33 消息与 HTTP · P1 · NEW · 依赖 PF-09, PF-16, PF-27
- [ ] T-PF-34 合并实现及退役 · P0 · NEW · 依赖 PF-26, PF-27, PF-28, PF-29, PF-30, PF-31, PF-32, PF-33
- [ ] T-PF-35 发布验收 · P0 · NEW · 依赖 PF-34
