# Rivomesh Spec-Driven Development

以需求规格驱动设计、任务、实现与验收。先登记规格与差距，代码和文档变更再关联对应需求ID，最后用候选发布包的真实证据关闭条目。本目录使用可评审的Markdown/JSON，不依赖安装特定SDD工具。

Use specifications to drive design,tasks,implementation and acceptance. Record requirements/gaps first,link subsequent code/docs to requirement IDs,then close them with candidate-release evidence. Markdown/JSON keep this process tool-independent.

| 基线 / Baseline | 入口 / Entry | 状态 / State |
|---|---|---|
| RM-SDD-001 · 多节点、会话、恢复、连接器、Temurin 21 和文档 | [中文规格](001-control-recovery-compatibility/spec.md) / [English](001-control-recovery-compatibility/spec.en.md) | 实施中，进度见[验收](001-control-recovery-compatibility/acceptance.md) / In progress. See [acceptance](001-control-recovery-compatibility/acceptance.en.md). |
| RM-SDD-002 · 首版清理与 Oracle、GBase 8a、SQL Server | [中文规格](002-first-release-connectors/spec.md) / [English](002-first-release-connectors/spec.en.md) | [验收](002-first-release-connectors/acceptance.md) / [Acceptance](002-first-release-connectors/acceptance.en.md) |
| RM-SDD-003 · Ratis 控制面与全界面配置 | [中文规格](003-ratis-control/spec.md) / [English](003-ratis-control/spec.en.md) | [任务](003-ratis-control/tasks.md) / [Acceptance](003-ratis-control/acceptance.en.md) |
| RM-SDD-004 · 同步任务管理、操作与路由 | [中文规格](004-task-operations-and-routing/spec.md) / [English](004-task-operations-and-routing/spec.en.md) | [任务](004-task-operations-and-routing/tasks.md) / [Acceptance](004-task-operations-and-routing/acceptance.en.md) |

每包包括spec、plan、tasks、acceptance及机器可读requirements.json。NEW/PARTIAL/DONE是实现状态，P0/P1/P2是建议优先级；不能用“规划中”冒充“支持”。

Each package contains spec,plan,tasks,acceptance and requirements.json. NEW/PARTIAL/DONE are implementation states;P0/P1/P2 are proposed priorities. Planned capabilities are never presented as supported.
