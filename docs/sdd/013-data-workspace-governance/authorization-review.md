# RM-SDD-013 · 权限全链路复核与变更计划

[权限实施设计](authorization-design.md) · [变更计划与验收](authorization-change-plan.md)

复核基线为 RivoMesh 提交 820782a0。覆盖内置角色、自定义角色、账号直接授权、创建者授权、资源范围、九个授权菜单、浏览器会话、组织登录和安全审计。以运行时代码为准。现有 AC-DW-06 总体验收仍标为 PARTIAL。单机、共享 JDBC 和 Ratis 的完整实际行为分别验收。 [当前验收](acceptance.md#L10)

## 缺陷与缺口

| 编号 | 优先级 | 现状与影响 | 代码依据 |
| --- | --- | --- | --- |
| F01 | P1 | 角色编辑器允许给任何连接分配单行写入权限，候选列表包含归档连接。使用时才按安装的写入 Provider、归档状态和执行节点过滤。当前 openGauss 有受限查询 Provider，单行审批写入由 PostgreSQL Provider 实现，因此 local-gauss 可以保存授权但无法受理单行申请。空列表也缺少原因。 | [授权选项](../../../runtime/src/main/resources/console/accounts.js#L246) · [可执行连接](../../../runtime/src/main/java/io/github/rivomesh/platform/ConnectionRegistry.java#L443) · [PostgreSQL 写入](../../../connectors/products/relational/postgresql/src/main/resources/META-INF/services/io.github.rivomesh.api.JdbcWorkspaceWriteProvider) · [openGauss 查询](../../../connectors/products/relational/opengauss/src/main/resources/META-INF/services/io.github.rivomesh.api.RestrictedJdbcQueryProvider) |
| F02 | P1 | 主「数据工作区」菜单和登录后的默认落点只判断 SQL 查询。提交、审批和执行使用另一个「受控数据写入」入口。只给写入相关权限时没有主工作区。追加只读权限只会打开 SQL 查询入口，连接的写入能力依旧由 Provider 和档案决定。 | [登录落点](../../../runtime/src/main/resources/console/app.js#L662) · [写入菜单](../../../runtime/src/main/resources/console/app.js#L1448) · [入口判定](../../../runtime/src/main/resources/console/app.js#L4436) |
| F03 | P1 | 申请人只有提交权限时可以提交并被审批，执行仍要求原申请人拥有提交及执行权限。执行单独授给另一人时，那个人无法接手。授权界面和审批界面缺少这条约束的说明。审批人需与申请人不同。 | [审批判定](../../../runtime/src/main/java/io/github/rivomesh/platform/WorkspaceWrites.java#L312) · [执行判定](../../../runtime/src/main/java/io/github/rivomesh/platform/WorkspaceWrites.java#L348) · [执行前复核](../../../runtime/src/main/java/io/github/rivomesh/platform/WorkspaceWrites.java#L410) |
| F04 | P1 | Viewer 和 Operator 可保存自定义授权，部分流程仍依赖旧导航分支。任务新建和连接新建要求进入新分支，这两个内置角色即使获授对应权限也不能走委派新建。连接状态在只有读取、改名或归档授权等组合下也可能走旧目录查询，缺少新版资源范围。页面可见性与 API 判断需要按动作逐项对齐。 | [角色分流](../../../runtime/src/main/java/io/github/rivomesh/platform/AccessControl.java#L65) · [创建准入](../../../runtime/src/main/java/io/github/rivomesh/platform/ConsoleServer.java#L2031) · [连接状态分流](../../../runtime/src/main/java/io/github/rivomesh/platform/ConsoleServer.java#L772) |
| F05 | P1 | 受保护的运维指引 API 要求管理员或指引权限，同一批手册仍有先于认证处理的 HTML 和 Markdown 静态路由。按当前九菜单授权要求，需要明确公开资料范围，其余手册使用受保护路由。静态路径差异来自代码检查。 | [静态手册路由](../../../runtime/src/main/java/io/github/rivomesh/platform/ConsoleServer.java#L221) · [受保护路由](../../../runtime/src/main/java/io/github/rivomesh/platform/ConsoleServer.java#L294) · [手册链接](../../../runtime/src/main/resources/console/app.js#L598) |
| F06 | P1 | 新建账号表单仍可同时选择自定义角色，创建 API 也原子写入角色成员，与「新建时只选系统角色，创建后分配自定义角色」的要求有差异。 | [创建表单](../../../runtime/src/main/resources/console/accounts.js#L675) · [创建提交](../../../runtime/src/main/java/io/github/rivomesh/platform/AccountDirectory.java#L530) |
| F07 | P1 | 目录修改递增共享授权修订号。其他浏览器会话在下次请求时可能整体失效，提交变更的管理员仅在特定条件下续期。待审批或待执行的申请保存参与人的目录修订，后端重新校验时旧修订会冲突。后续应明确无关授权、账号编辑和全量会话撤销分别是否应影响申请。 | [授权目录修订](../../../runtime/src/main/java/io/github/rivomesh/platform/AccountDirectory.java#L590) · [会话校验](../../../runtime/src/main/java/io/github/rivomesh/platform/TaskService.java#L1462) · [管理员续期](../../../runtime/src/main/java/io/github/rivomesh/platform/ConsoleServer.java#L1625) · [申请参与人核对](../../../runtime/src/main/java/io/github/rivomesh/platform/WorkspaceWrites.java#L429) · [当前身份复核](../../../runtime/src/main/java/io/github/rivomesh/platform/TaskService.java#L1922) |
| F08 | P2 | 账号卡片「合并后的范围」在前端汇总自定义角色和直接授权。系统角色、创建者授权、节点限制和产品可用性没有一起解释。默认角色卡片来自会话字段，管理员能力另用文字概括，难以和自定义角色逐项对照。部分全局授权还要求账号拥有全节点范围。 | [合并与角色展示](../../../runtime/src/main/resources/console/accounts.js#L402) · [默认角色](../../../runtime/src/main/java/io/github/rivomesh/platform/AccountDirectory.java#L268) · [节点条件](../../../runtime/src/main/java/io/github/rivomesh/platform/AccessControl.java#L63) |
| F09 | P2 | 安全审计列表已经展示显示名称，服务端按当前账号目录临时补齐。改名后历史行会用新名称。操作者筛选按稳定 ID 精确匹配。审计只读与原始 SQL 权限已拆开，链导出保持原链；如需按名称查找和追溯事发时名称，需增加账号搜索、写入时快照和历史记录的兼容说明。 | [名称查询](../../../runtime/src/main/java/io/github/rivomesh/platform/TaskService.java#L1374) · [显示与导出](../../../runtime/src/main/java/io/github/rivomesh/platform/ConsoleServer.java#L486) · [筛选](../../../runtime/src/main/java/io/github/rivomesh/platform/AuditSearch.java#L167) |
| F10 | P2 | 组织首登有零权限登记及删除账号的恢复通道。旧记录只有在能唯一确认归属时才可直接恢复，缺少恢复按钮时管理员需要看到具体状态。独立账号的密码管理入口目前依赖托管 Ratis。单机仍应作为明确的产品能力差异跟踪。 | [首登与名称更新](../../../runtime/src/main/java/io/github/rivomesh/platform/TaskService.java#L1437) · [旧记录恢复条件](../../../runtime/src/main/java/io/github/rivomesh/platform/AccountDirectory.java#L272) · [密码管理路由](../../../runtime/src/main/java/io/github/rivomesh/platform/ConsoleServer.java#L581) |

## 权限与页面覆盖

| 页面 | 现有可委派动作 | 范围和管理边界 |
| --- | --- | --- |
| 同步任务 | 读、操作、新建 | 读和操作按任务，控制限于允许的状态和动作。委派新建另查绑定连接使用权限和执行节点。高级恢复与配置单独检查。 |
| 节点目录 | 读、运行设置 | 按节点。设置可预检与发布，部署、日志清理及节点恢复另查管理员。 |
| 连接 | 查看状态、任务使用、测试、角色设置、连接控制、轮换凭据、归档恢复、新建 | 除新建外按连接。测试按执行节点和连接角色校验。使用权服务于任务绑定。工作区 SQL 自有授权。 |
| 数据工作区 | 受限查询、提交、审批、执行 | 按连接。组合检查产品档案、数据库对象、连接修订、执行节点及申请参与人。原生 SQL、写入档案和 DDL 有独立管理边界。 |
| 连接器能力 | 查看 | 全局。详情、Logo 和公开产品资料需要分别标明是否需要登录。 |
| 账号与授权 | 委派成员管理 | 可按自定义角色限定。账号创建、角色定义及直接授权由管理员管理。 |
| 安全审计 | 摘要、原始 SQL 明细 | 当前为全局动作。明细需要摘要资格和额外授权，执行节点复核。 |
| 系统设置 | 管理会话策略、全局撤销浏览器会话 | 两项全局权限独立。身份源配置由管理员管理，节点运行设置按节点权限检查。 |
| 运维指引 | 查看 | 全局。按选定的公开策略处理 HTML、Markdown 和从其他模块打开的链接。 |

以上 24 项来自授权枚举。原有系统角色、账号预设任务及节点范围和创建者授权仍参与有效权限。角色权限当前取并集，节点范围、资源状态和产品就绪条件在使用时继续校验。 [授权枚举](../../../runtime/src/main/java/io/github/rivomesh/platform/AccountGrants.java#L16) · [有效权限来源](../../../runtime/src/main/java/io/github/rivomesh/platform/AccessControl.java#L34)

## 用户故事与验收条件

| 用户故事 | 验收条件 |
| --- | --- |
| AUTH-01 · 管理员创建账号并分配权限 | 创建向导只选系统角色。账号详情再分配多选自定义角色或直接授权。系统与自定义角色统一展示权限名称、动作和范围。管理员可查看账号的授权来源和当前生效范围。全量范围明确包含未来资源，已保存但当前不可用的授权可查看、可撤销。覆盖 F06、F08。 |
| AUTH-02 · 成员只访问授权菜单和资源 | 覆盖同步任务、节点目录、连接、数据工作区、连接器能力、账号与授权、安全审计、系统设置、运维指引。每个菜单验证无权限、单权限及叠加权限，页面、详情、按钮、快捷入口、API 同时校验。保留现有内置角色的有效权限，叠加自定义权限时各动作可按范围使用。覆盖 F04、F05。 |
| AUTH-03 · 任务与连接的受委派操作 | 任务只读可看授权任务的状态、指标和已约定的诊断，运行控制与新建独立。连接分别验证查看、使用、测试、角色设置、配置元数据、轮换、归档恢复与新建。创建任务限定可用连接、固定修订和执行节点，创建者授权可单独撤销。非本资源的列表项、状态、回执、日志均不可见。 |
| AUTH-04 · 节点操作员和会话管理员只管理被委派的设置 | 节点只读无运行设置入口；节点操作员仅可预检及发布授权节点的允许字段。凭据、身份源、对外地址等管理操作按管理员权限核对。会话策略编辑和全局撤销分开，角色成员委派仅限授权范围及服务器允许的角色。 |
| AUTH-05 · 工作区用户在同一页面查询或处理申请 | 工作区按有效动作显示 SQL 查询、变更申请、审批或执行区域。只读用户在授权连接内沿用已保存账号及受限 SQL 检查，角色无需额外填写数据库凭据。只写、只审批的用户具有相应落点，保持查询历史、目录、取消和导出的范围一致。授权选择器标识产品、执行节点、归档和档案状态；空列表明确说明原因。覆盖 F01、F02。 |
| AUTH-06 · 申请人和审批人知道如何完成变更 | 第一阶段保留当前规则。提交页提前明确原申请人同时需要执行权限才能最终落库，审批页标识无法执行的申请及原因。执行前检查两人的当前粒度授权、资源、档案及连接版本，拒绝自审、越权、过期和重复写入。如需独立执行人，先定义允许接手的状态与审计语义，再实施。覆盖 F03、F07。 |
| AUTH-07 · 组织用户可以登记、停用并恢复登录 | 首登仅创建零权限账号，使用协议验证过的显示名称，管理员分配权限后生效。停用、解绑、删除、恢复分别展示状态和审计记录。已确认归属时从原卡片确认恢复即可。无法证明旧身份归属时展示管理员处理条件。覆盖现有七种协议的单节点和集群验收边界。 |
| AUTH-08 · 权限变更及时撤销访问，其他用户继续工作 | 修改某个账号或角色时，更新受影响用户的权限。撤权后拒绝旧会话权限和已排队的敏感动作。全局会话撤销、密码或令牌轮换、登出、组织身份撤销按各自作用范围验收。处理并发刷新、双管理员操作以及 Ratis 换入口。覆盖 F07。 |
| AUTH-09 · 审计员能查清谁做了什么 | 按人、时间、动作、对象、节点和结果筛选，按时间倒序分页。操作者展示名称和稳定 ID。摘要角色只能读摘要；明细角色单独获得受控的原始 SQL 和结果详情。验收原文访问留痕、事件清理、历史导出完整性、执行节点离线的提示。覆盖 F09。 |

## 变更顺序

1. **明确契约并补验收矩阵。** 在 T-DW-06 下补齐 24 个实际授权项的资源类型、适用角色、前置能力和支持的部署模式，列出九菜单对应动作与后端检查点。固定系统角色、创建者权限、全节点权限以及公开文档的边界。先记录现有账号的有效权限快照，升级和回退时对照。
2. **修复工作区、账号创建和指引入口。** 统一工作区入口，增加权限相关连接候选和不可用原因。用已支持的 PostgreSQL 跑通申请审批执行，用 openGauss 验证只读和不支持写入的提示。按要求移除创建时的自定义角色分配并保留创建后入口。运维指引的页面和直达路由按同一公开策略处理。关联 T-DW-06.2、06.3、06.5。
3. **统一有效权限与撤权。** 由服务端统一计算角色、直接授权、创建者权限与当前资源条件。API 按动作做最终检查，控制台据此显示导航、按钮和说明。分开目录写入版本、账号权限变化与全局会话撤销，明确申请参与人凭据变更的处理。在单机、共享 JDBC 和静态、动态 Ratis 验证授权迁移与回退。关联 T-DW-06.1、06.3、06.4、06.7。
4. **补齐身份与审计体验。** 更新主体恢复和用户限权提示，明确单机本地密码支持计划。增加审计操作者搜索及新事件的事发时显示名称，旧链继续按原格式验证。用真实 MaxKey 环境覆盖七协议回归。关联 T-DW-06.6、T-DW-07、T-DW-08、T-DW-09。
5. **单独交付 openGauss 受控变更。** 以产品 Provider 接入，明确支持版本、主键与类型、新增和更新的范围、事务和审计行为。在 openGauss 实库通过同一审批契约的提交、撤权、回滚和中断恢复后，才将可写状态提供给授权页面。

## 发布验收矩阵

- 身份与动作组合包括五个内置角色、零权限组织账号、自定义角色、直接授权、多个授权来源、撤权、新旧成员和资源创建者。工作区单列只读、仅提交、提交加执行、仅审批和不支持写入的连接。
- 资源组合包括全部和单项、跨连接跨任务、归档对象、失效修订、错误执行节点、当前节点与其他节点。每个敏感动作检查页面和认证 API，并覆盖执行节点的复核。采用每次请求校验与默认拒绝的原则。 [OWASP 授权指南](https://cheatsheetseries.owasp.org/cheatsheets/Authorization_Cheat_Sheet.html)
- 生命周期包括新建、编辑角色、撤权、删除、恢复、令牌轮换、全局注销、并发提交和请求重放。需要验证已提交变更的回执、重启后的有效授权和混合版本回退。
- 部署组合包括托管单机、共享 JDBC、静态及动态 Ratis。分别检查执行节点离线、迁移、三节点换入口、PostgreSQL 和 openGauss 实库以及真实 MaxKey。浏览器覆盖中英文，导航、按钮状态及空态与接口检查一起验收。

## 本轮验证范围

- 前端使用 Node 测试运行 console、workspace-writes、connection-query-workspace 的权限相关用例，111 项通过。
- 后端使用仓库的 build/maven 运行 TaskAuthorizationTest、WorkspaceReaderRolesTest、PlatformAuditTest，22 项通过。
- 当前环境的 local-gauss 为 openGauss，已核对产品能力元数据。尚未用账号 1111 复跑完整操作，也未重新验收三节点、真实 openGauss 单行写入或 MaxKey 全协议。本轮仅新增复核文档。
