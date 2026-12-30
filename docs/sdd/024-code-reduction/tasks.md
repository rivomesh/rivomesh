# RM-SDD-024 · 生产代码精简与旧实现退役 · 任务清单

v0.1 · 已完成 · 16 项完成 · [首轮复核](verification.md) · [第二轮复核](verification-02.md) · [最终复核](verification-03.md)

[规格](spec.md) · [实施计划](plan.md) · [任务](tasks.md) · [验收](acceptance.md) · [baseline.json](baseline.json) · [requirements.json](requirements.json)

执行顺序遵循依赖，编号不表示串行。第 01 项先行。02–04 处理历史数据，05–14 处理独立代码，15–16 汇总交付。涉及存量的删除统一归属 04，禁止以其他编号绕过迁移。

| 范围 | 对照对象 |
|---|---|
| 05 | C01–C02 · 连接授权 |
| 07 | C03–C07 · 复制与恢复 |
| 08 | C08–C35 · JDBC、关系及分析型 |
| 09 | C36–C54 · 消息 |
| 10 | C55–C61 · 非 SQL 与跨产品 |

每行依次为任务、优先级、前置项和状态。

- [x] T-CR-01 固定工作树与验收口径 · P0 · — · DONE
- [x] T-CR-02 查明新旧版本实际读写方 · P0 · CR-01 · DONE
- [x] T-CR-03 先迁移并验证旧数据 · P0 · CR-02 · DONE
- [x] T-CR-04 移除旧实现及分派 · P0 · CR-03 · DONE
- [x] T-CR-05 收敛连接授权与凭据维护 · P0 · CR-01 · DONE
- [x] T-CR-06 清理任务配置和路由分支 · P0 · CR-01 · DONE
- [x] T-CR-07 合并账本校验和目标预检 · P0 · CR-01 · DONE
- [x] T-CR-08 精简关系与分析型适配器 · P1 · CR-01 · DONE
- [x] T-CR-09 精简消息采集与投递 · P1 · CR-01 · DONE
- [x] T-CR-10 精简非 SQL 和文件路径 · P1 · CR-01 · DONE
- [x] T-CR-11 清理控制台状态与资源 · P1 · CR-01 · DONE
- [x] T-CR-12 删除死代码和无效抽象 · P1 · CR-02 · DONE
- [x] T-CR-13 清理配置、SQL 和存储默认值 · P1 · CR-02 · DONE
- [x] T-CR-14 清理依赖、构建与部署 · P1 · CR-01 · DONE
- [x] T-CR-15 精简测试并同步手册 · P2 · CR-04–CR-14 · DONE
- [x] T-CR-16 验收实际删减与兼容性 · P0 · CR-01–CR-15 · DONE
