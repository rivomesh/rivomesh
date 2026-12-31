# Rivomesh Spec-Driven Development

以需求规格驱动设计、任务、实现与验收。先登记规格与差距，代码和文档变更再关联对应需求ID，最后用候选发布包的真实证据关闭条目。本目录使用可评审的Markdown/JSON，不依赖安装特定SDD工具。

Use specifications to drive design,tasks,implementation and acceptance. Record requirements/gaps first,link subsequent code/docs to requirement IDs,then close them with candidate-release evidence. Markdown/JSON keep this process tool-independent.

| 基线 / Baseline | 入口 / Entry | 状态 / State |
|---|---|---|
| RM-SDD-001 · 多节点、会话、恢复、连接器、Temurin 21 和文档 | [中文规格](001-control-recovery-compatibility/spec.md) / [English](001-control-recovery-compatibility/spec.en.md) | 实施中，进度见[验收](001-control-recovery-compatibility/acceptance.md) / In progress. See [acceptance](001-control-recovery-compatibility/acceptance.en.md). |
| RM-SDD-002 · 首版清理与 Oracle、GBase 8a、SQL Server | [中文规格](002-first-release-connectors/spec.md) / [English](002-first-release-connectors/spec.en.md) | [验收](002-first-release-connectors/acceptance.md) / [Acceptance](002-first-release-connectors/acceptance.en.md) |
| RM-SDD-003 · Ratis 控制面与全界面配置 | [中文规格](003-ratis-control/spec.md) / [English](003-ratis-control/spec.en.md) | [任务](003-ratis-control/tasks.md) / [Acceptance](003-ratis-control/acceptance.en.md) |
| RM-SDD-004 · 同步任务管理、操作与路由 | [中文规格](004-task-operations-and-routing/spec.md) / [English](004-task-operations-and-routing/spec.en.md) | [任务](004-task-operations-and-routing/tasks.md) / [Acceptance](004-task-operations-and-routing/acceptance.en.md) |
| RM-SDD-005 · 连接工作区与运维体验 | [中文规格](005-connection-workspace/spec.md) / [English](005-connection-workspace/spec.en.md) | [实施顺序](005-connection-workspace/plan.md) / [Acceptance](005-connection-workspace/acceptance.en.md) |
| RM-SDD-006 · 连接器架构与控制台操作 | [中文规格](006-connector-architecture-and-console/spec.md) / [English](006-connector-architecture-and-console/spec.en.md) | [任务](006-connector-architecture-and-console/tasks.md) / [Acceptance](006-connector-architecture-and-console/acceptance.en.md) |
| RM-SDD-007 · 数据工作台与消息源 | [中文规格](007-data-workspace-and-message-sources/spec.md) / [English](007-data-workspace-and-message-sources/spec.en.md) | [任务](007-data-workspace-and-message-sources/tasks.md) / [Acceptance](007-data-workspace-and-message-sources/acceptance.en.md) |
| RM-SDD-008 · 连接、任务与只读 SQL 工作区 | [中文规格](008-connection-first-console/spec.md) / [English](008-connection-first-console/spec.en.md) | [验收](008-connection-first-console/acceptance.md) / [Acceptance](008-connection-first-console/acceptance.en.md) |
| RM-SDD-009 · 原生 SQL 工作区 | [中文规格](009-native-sql-workspace/spec.md) / [English](009-native-sql-workspace/spec.en.md) | [验收](009-native-sql-workspace/acceptance.md) / [Acceptance](009-native-sql-workspace/acceptance.en.md) |
| RM-SDD-010 · 按连接配置同步任务 | [中文规格](010-connection-guided-wizard/spec.md) / [English](010-connection-guided-wizard/spec.en.md) | [任务](010-connection-guided-wizard/tasks.md) / [Acceptance](010-connection-guided-wizard/acceptance.en.md) |
| RM-SDD-011 · Oracle 和 Gauss 连接、采集与日志 | [中文规格](011-oracle-gauss-profiles/spec.md) / [English](011-oracle-gauss-profiles/spec.en.md) | [任务](011-oracle-gauss-profiles/tasks.md) / [Acceptance](011-oracle-gauss-profiles/acceptance.en.md) |
| RM-SDD-012 · 任务与节点诊断日志 | [中文规格](012-task-node-diagnostics/spec.md) / [English](012-task-node-diagnostics/spec.en.md) | [计划](012-task-node-diagnostics/plan.md) / [Acceptance](012-task-node-diagnostics/acceptance.en.md) |
| RM-SDD-013 · 数据工作区、连接授权与审计 | [中文规格](013-data-workspace-governance/spec.md) / [English](013-data-workspace-governance/spec.en.md) | [计划](013-data-workspace-governance/plan.md) / [Acceptance](013-data-workspace-governance/acceptance.en.md) |
| RM-SDD-014 · 同步性能与原生类型保真 | [中文规格](014-sync-performance/spec.md) / [English](014-sync-performance/spec.en.md) | [计划](014-sync-performance/plan.md) / [Acceptance](014-sync-performance/acceptance.en.md) |

| RM-SDD-015 · 文件管理与连接 CA | [中文规格](015-managed-connection-files/spec.md) / [English](015-managed-connection-files/spec.en.md) | [任务](015-managed-connection-files/tasks.md) / [Acceptance](015-managed-connection-files/acceptance.en.md) |
| RM-SDD-016 · 下游自主消费 | [中文规格](016-downstream-message-consumption/spec.md) / [English](016-downstream-message-consumption/spec.en.md) | [任务](016-downstream-message-consumption/tasks.md) / [Acceptance](016-downstream-message-consumption/acceptance.en.md) |
| RM-SDD-017 · 实时通道与通知 | [中文规格](017-realtime/spec.md) / [English](017-realtime/spec.en.md) | [任务](017-realtime/tasks.md) / [Acceptance](017-realtime/acceptance.en.md) |
| RM-SDD-018 · 多租户 | [中文规格](018-multi-tenancy/spec.md) / [English](018-multi-tenancy/spec.en.md) | [任务](018-multi-tenancy/tasks.md) / [Acceptance](018-multi-tenancy/acceptance.en.md) |
| RM-SDD-019 · 权限收敛 | [规格](019-role-consolidation/spec.md) | [任务](019-role-consolidation/tasks.md) |
| RM-SDD-020 · Ratis 集群租户与登录 | [规格](020-ratis-tenants/spec.md) / [English](020-ratis-tenants/spec.en.md) | [任务](020-ratis-tenants/tasks.md) / [验收](020-ratis-tenants/acceptance.md) |
| RM-SDD-021 · 交互式数据工作区 | [规格](021-interactive-workspace/spec.md) / [English](021-interactive-workspace/spec.en.md) | 评审草案 / Draft · [设计](021-interactive-workspace/plan.md) · [任务](021-interactive-workspace/tasks.md) · [验收](021-interactive-workspace/acceptance.md) |
| RM-SDD-022 · 全连接器原生类型与数据语义保真 | [规格](022-connector-fidelity/spec.md) / [English](022-connector-fidelity/spec.en.md) | 范围冻结 / Scope frozen · [交接与设计](022-connector-fidelity/plan.md) · [任务](022-connector-fidelity/tasks.md) · [验收](022-connector-fidelity/acceptance.md) · [基线](022-connector-fidelity/baseline.json) |
| RM-SDD-023 · 代码治理 / Code governance | [规格](023-code-governance/spec.md) / [English](023-code-governance/spec.en.md) | 已完成 / Complete · [计划](023-code-governance/plan.md) / [任务](023-code-governance/tasks.md) / [验收](023-code-governance/acceptance.md) |
| RM-SDD-024 · 生产代码精简与旧实现退役 / Code reduction and legacy retirement | [规格](024-code-reduction/spec.md) / [English](024-code-reduction/spec.en.md) | 已完成 / Complete · [计划](024-code-reduction/plan.md) / [任务](024-code-reduction/tasks.md) / [验收](024-code-reduction/acceptance.md) / [基线](024-code-reduction/baseline.json) |
| RM-SDD-025 · 连接器公共逻辑合并 / Shared connector logic | [规格](025-connector-consolidation/spec.md) / [English](025-connector-consolidation/spec.en.md) | [任务](025-connector-consolidation/tasks.md) / [验收](025-connector-consolidation/acceptance.md) |
| RM-SDD-026 · 数据集分片与合并 / Dataset sharding and merge | [规格](026-dataset-routing/spec.md) / [English](026-dataset-routing/spec.en.md) | [计划](026-dataset-routing/plan.md) / [任务](026-dataset-routing/tasks.md) / [验收](026-dataset-routing/acceptance.md) |
| RM-SDD-027 · 生产任务保真与对象生命周期 / Production fidelity and object lifecycle | [规格](027-production-fidelity/spec.md) / [English](027-production-fidelity/spec.en.md) | [计划](027-production-fidelity/plan.md) / [任务](027-production-fidelity/tasks.md) / [验收](027-production-fidelity/acceptance.md) / [证据](027-production-fidelity/verification.md) |

每包包括spec、plan、tasks、acceptance及机器可读requirements.json。NEW/PARTIAL/DONE是实现状态，P0/P1/P2是建议优先级；不能用“规划中”冒充“支持”。

Each package contains spec,plan,tasks,acceptance and requirements.json. NEW/PARTIAL/DONE are implementation states;P0/P1/P2 are proposed priorities. Planned capabilities are never presented as supported.
