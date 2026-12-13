# RM-SDD-013 · 工作区变更审批、权限热更新与挂载文件

本次检查基于提交 820782a0 和当前 rivomesh-dev 单节点容器。已读取源码、Docker 挂载、文件连接记录路径和相关任务的 CSV 端点。结果补入 [实施设计](authorization-design.md)。首轮源码变更与验收见 [当前实施记录](authorization-change-plan.md#6-本轮候选实现与边界)。

## 1. 审计现状与补充设计

- 工作区已记录提交、批准、拒绝、取消和执行的开始及完成事件。提交和批准的业务动作分别为 PROPOSE_WORKSPACE_WRITE 和 APPROVE_WORKSPACE_WRITE。事件含操作者账号、角色、连接、执行节点、申请关联编号及结果码。PostgreSQL 的现有 Ratis 验收脚本按申请编号检查跨入口可见的批准审计。 [申请与审批实现](../../../runtime/src/main/java/io/github/rivomesh/platform/WorkspaceWrites.java#L238) · [审计落盘](../../../runtime/src/main/java/io/github/rivomesh/platform/TaskService.java#L1180) · [Ratis 验收脚本](../../../tests/workspace-write-postgres-native.py#L697)
- 安全审计的「只看 SQL 执行」只筛出带已完成 SQL 统计的事件，提交和审批没有执行 SQL。当前可从「操作」或「全部」查看。审计页面只有执行写入的可读标题，提交和审批会回落到内部动作名。新增「数据变更」筛选、双语动作名和可复制的申请编号，支持按操作者、连接、时间、动作、结果和申请编号查询。 [SQL 筛选](../../../runtime/src/main/java/io/github/rivomesh/platform/AuditSearch.java#L183) · [操作文案](../../../runtime/src/main/resources/console/audit.js#L132)
- 提交、批准和执行的数据变更事件使用同一申请编号。摘要包含操作时间、操作者 ID 与事件时名称、动作、审批决定或原因、目标连接及表、已批准行数、适用的档案版本、实际事务结果和执行节点。审批前保留请求引用及安全摘要。执行后，具备明细权限者可查原始 SQL、参数和数据库回执。拒绝、取消、权限不足、执行前冲突、回滚和结果待核对也有可检索的结果。
- 当前代码先写「请求开始」，然后持久化申请或执行结果，再追加「完成」审计。存储故障可发生在持久化和追加之间。新版用申请记录中同一持久化操作保存待发审计标记，按申请 ID、版本和阶段去重。审计短暂不可用时由原权威节点补发，并保留同一回执，避免重复写数据库。普通只读日志可导出摘要；原始参数、行值和 SQL 明细沿用已有的独立查看权限及加密存储。 [当前审计顺序](../../../runtime/src/main/java/io/github/rivomesh/platform/WorkspaceWrites.java#L337) · [执行结果与审计](../../../runtime/src/main/java/io/github/rivomesh/platform/WorkspaceWrites.java#L375)

## 2. 角色变更后免重新登录

当前角色保存和成员变更会更新整个授权目录的修订号。浏览器会话保存了旧修订。单机、共享 JDBC 和 Ratis 均存在按旧修订判定会话失效的入口。控制台收到 401 后直接跳回登录。保存操作有为当前管理员延续会话的特例，其他角色成员不会一起延续。旧申请和排队命令也可能因为无关账号更新触发授权冲突。 [目录修订](../../../runtime/src/main/java/io/github/rivomesh/platform/AccountDirectory.java#L590) · [会话检查](../../../runtime/src/main/java/io/github/rivomesh/platform/TaskService.java#L1462) · [共享 JDBC](../../../runtime/src/main/java/io/github/rivomesh/platform/SharedAccessStore.java#L207) · [Ratis](../../../runtime/src/main/java/io/github/rivomesh/platform/RatisBrowserSessions.java#L87) · [前端 401](../../../runtime/src/main/resources/console/app.js#L636)

目标行为是修改系统角色、角色成员关系、直接授权或资源范围后，认证仍有效的用户可保持原页面登录，菜单、按钮和可见数据自动刷新。

1. 分开目录并发修订、账号权限版本、凭据状态与浏览器全局撤销。权限变更时只更新实际受影响账号。保存与生效版本同一提交，姓名或无关角色编辑维持原会话。
2. 有效会话发现自己的权限版本变化时，使用已验证的账号身份后台更新会话 ID 和 CSRF。原 ID 原子失效，新 ID 继承原会话到期时间及身份源限制。由刷新入口拉取最新权限；应用请求每次按权威状态校验。被撤销的动作即时停止，旧权限下加载的结果和缓存同步移除。
3. 同一浏览器的多个标签或不同控制台入口并发刷新时只接受一次轮换，过渡中的应用请求先刷新状态。普通 401 继续用于确实失效的认证。到期、账号停用、凭据轮换、身份源退出或全局注销继续按原策略处理。拒绝自动重发可能已提交的写操作；先查询原请求回执。 [OWASP 会话管理指南](https://cheatsheetseries.owasp.org/cheatsheets/Session_Management_Cheat_Sheet.html#renew-the-session-id-after-any-privilege-level-change)
4. 待办绑定实际所需动作和对象。执行和提交事务前核对原申请人是否仍有提交与执行权限，审批人是否仍有审批权限，连接与档案是否仍有效。任何相关权利变化导致批准事实失效时提示重审。无关权限变更不使旧审批作废。用两用户两标签、三节点入口切换和撤权与执行并发覆盖回归。

## 3. 从提交到执行的流程

| 步骤 | 人或系统 | 状态和审计 |
| --- | --- | --- |
| 1. 准备连接 | 管理员 | 建立写入档案，指定连接、允许变更的表与字段、主键、执行节点和每次上限。赋予相同连接范围上的提交、审批及执行权限。档案启用和修改有独立审计。 |
| 2. 预览 | 有提交权限的申请人 | 选择 INSERT 或 UPDATE，再选定一条或多条记录。使用筛选时由系统生成确定的主键清单。查看表、旧值、新值和预计行数。已有凭据和档案由连接管理负责。 |
| 3. 提交 | 申请人与服务端 | 核对权限、记录范围、大小限制、表列与修订，保存不可变的申请内容和编号，进入待审批。记录「提交变更」及结果。批准后的内容有变化时重新提交。 |
| 4. 审批 | 同一连接上有审批权限的另一账号 | 查看申请摘要、授权范围、主键和变更明细。批准进入待执行，拒绝终止。申请人可按状态撤回。未具备执行资格的申请按设计提示并阻止误批准。记录批准、拒绝和撤回及其结果。 |
| 5. 执行 | 具有执行权限的原申请人 | 固定节点读取申请，校验双方当前权限、申请版本、期限、连接修订、执行节点及档案，把状态持久化为执行中。以参数化语句在同一事务中变更。更新逐条核对旧值及影响行数。 |
| 6. 落库与回执 | Provider 与审计服务 | 全部符合时提交。任一条冲突或失败时整批回滚。提交阶段结果不明确时进入待核对，不自动执行第二次。回执展示事务状态、计划行数、数据库影响行数和已提交行数，并关联该申请的全程审计。 |

PostgreSQL 的写入档案可设置每张申请最多 1 至 16 条记录，逐条指定新增或更新的主键和预期值。多记录申请共用一次审批和同一事务。UPDATE 也可使用档案字段的等值和空值条件生成主键清单。预览后变化的筛选列会导致整批回滚。openGauss 受控写入单独验收。 [变更权限及事务设计](authorization-design.md#32-多条记录的预览审批与执行)

## 4. CSV 连接不显示与实际路径

普通账号的工作区使用 GET /api/query-connections。其候选来自授权 JDBC 查询档案，或支持受限 JDBC 查询且符合已保存源账号条件的连接。CSV 的只读浏览、文件列表和预览属于挂载文件工作区。管理员的原生工作区有这条产品分支，普通成员的工作区列表目前没有对应入口。因此角色里的「数据工作区 · 只读」即使选中了 CSV，也不会把它加入普通账号的工作区连接列表。分配「提交变更」也无法读文件，CSV 当前没有写入审批 Provider。 [前端目录分流](../../../runtime/src/main/resources/console/sql-workspace.js#L428) · [成员可读连接](../../../runtime/src/main/java/io/github/rivomesh/platform/ConnectionQueryProfiles.java#L215) · [挂载文件预览](../../../runtime/src/main/java/io/github/rivomesh/platform/NativeDataWorkspace.java#L46)

| 检查项 | 当前 rivomesh-dev 结果 |
| --- | --- |
| 连接配置 | 发现 /app/data/controller/connections/csv-smoke-3e0456dfe8-file.connection。 |
| 任务端点 | 同名导入和导出任务使用 csv://local/smoke_3e0456dfe8。 |
| 数据根目录 | 容器进程工作目录是 /app。RIVOMESH_CSV_ROOT 未设置，使用默认 /app/data/csv。 |
| 数据集实际状态 | /app/data/csv 存在，/app/data/csv/smoke_3e0456dfe8 不存在。即使账号可从工作区选中该连接，当前也没有对应的文件目录可供读写。 |
| Docker 挂载 | /app/data 来自 rivomesh-dev_rivomesh-data 命名卷。CSV 和连接配置是该卷上的两类数据。仅凭本地检查无法确定目录此前是否被清理，或原测试文件是否在其他位置。 |

现已为 WORKSPACE_READ 接入挂载文件目录及预览。Ratis 页面列出同一构建中当前账号有权限访问的健康执行节点，有多个节点时由用户选择持有数据集的节点。请求携带连接 ID、修订和执行节点，最多预览 32 行。执行端再次校验授权、连接修订和节点租约，Provider 根据执行端的挂载根目录解析文件。执行端缺插件、挂载不可访问和节点离线分别显示。控制入口需要可识别连接的文件 Provider 或其已有产品档案。 [CSV 根目录解析](../../../connectors/products/lakehouse/csv/src/main/java/io/github/rivomesh/example/csv/MountedCsv.java#L46)

## 5. 多节点下各类数据存储

| 数据 | 现有位置或行为 |
| --- | --- |
| 连接定义和连接修订 | 托管 Ratis 模式使用加密的共享控制存储。单机或未使用 Ratis 连接目录的模式，保存在对应控制器数据目录的 connections 下。共享连接状态不会改变物理数据的位置。 [连接目录选择](../../../runtime/src/main/java/io/github/rivomesh/platform/NodeDirectory.java#L562) |
| CSV 文件 | Worker 导入或导出时，解析自己节点的 RIVOMESH_CSV_ROOT 或默认 data/csv，再拼接数据集名。Ratis 复制的是连接和控制信息，CSV 文件及隐藏发布回执在文件系统。连到另一台有同名路径的机器只能读到那台机器的内容。 [CSV Provider 说明](../../../connectors/products/lakehouse/csv/README.md) |
| 工作区文件预览 | 管理员原生浏览使用当前执行环境。普通角色在 Ratis 模式下选定文件执行节点后，目录和预览都发往该节点。站点间复制文件、自动切换到同名目录和持久记录文件归属另行实施。 [文件预览路由](../../../runtime/src/main/java/io/github/rivomesh/platform/NodeDirectory.java) |
| 审批单、写入档案和回执 | 当前放在固定执行节点的数据目录 workspace-writes 加密保存。Ratis 保存连接和执行节点归属，路由到该节点办理。节点不可用时应等待恢复或核对原数据卷。记录和配套密钥一起备份。 [执行节点绑定](../../../runtime/src/main/java/io/github/rivomesh/platform/NodeDirectory.java#L416) · [申请存储](../../../runtime/src/main/java/io/github/rivomesh/platform/WorkspaceWriteStore.java#L20) |
| 审计 | 单节点安全审计保存在控制器审计库。托管 Ratis 可读取集群安全事件摘要。原始 SQL 明细由保存事件的执行节点按权限和来源核验返回。 [审计读取路径](../../../runtime/src/main/java/io/github/rivomesh/platform/ConsoleServer.java#L475) |

多节点文件部署可以把文件连接和任务固定在拥有永久卷的一个节点；如果要求多个执行节点都能继续访问同一数据集，则把同一持久共享文件系统挂到这些节点，统一 CSV 根路径，并核验权限以及 CSV 发布所需的硬链接和目录同步。备份时保留数据集目录及隐藏的 .rivo_csv_* 发布记录。共享同步日志库只保存同步状态与回执，文件仍需挂载、备份和恢复。 [CSV 发布与续传](../../../connectors/products/lakehouse/csv/README.md#L44)

## 6. 验收范围

使用隔离 PostgreSQL、Ratis 和 CSV 夹具验收授权、审批和文件操作。现有开发环境的账号、数据卷和缺失 CSV 数据集保持现场状态。验收结论见 [变更计划与验收](authorization-change-plan.md#7-验收记录)。
