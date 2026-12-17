# RM-SDD-013 · 权限变更计划与验收

基线为提交 820782a0。实施依据为 [权限实施设计](authorization-design.md) 和 [源码复核](authorization-review.md)。本稿使用 AUTH-P0 至 AUTH-P5 表示后续里程碑。各阶段按下方验收记录确认完成范围，已有 SDD 的验收记录继续保留。审计、免重新登录及 CSV 的实际问题见 [补充复核](workspace-change-and-file-review.md)。

新申请以 [统一 SQL 编辑器与变更流程](authorization-design.md#33-统一数据库对象sql-编辑器与变更流程) 为准。移除写入设置，执行复用连接已有的数据库账号，变更范围由人工审批。此前的结构化申请、写入档案和回执继续按原版本处理。

## 1. 实施任务

| 任务 | 优先级与依赖 | 改动 | 验收与交付 |
| --- | --- | --- | --- |
| AUTH-P0.1 权限和路由登记 | P1 · 首项 | 登记 24 项权限的归属、节点限制、适用部署、菜单、按钮、HTTP 方法和内部执行入口。登记旧别名、静态资料、健康检查、后台轮询、下载和跨节点回执。写出每个管理动作的最小主体验收夹具。 | 每项权限至少有允许和拒绝用例，每个管理路由都有归属，公共路由有允许清单。 |
| AUTH-P0.2 既有授权基线 | P1 · P0.1 | 在隔离环境读取配置型账号、已迁移和未迁移的托管目录。记录系统角色、直接授权、旧角色、查询档案、连接状态授权、执行节点限制和创建者权限的有效矩阵。复核主对象稳定实例标识。清点创建时提交 roleIds 的调用方。 | 生成限定于测试夹具的基线和差异准则。已知失效授权与预期修正单列，其他变化需有明确原因。 |
| AUTH-P1.1 工作区入口和连接候选 | P1 · P0 | 合并控制台入口并按权限呈现查询、申请、审批与执行。在工作区及授权选择器使用权限相关的候选与不可用原因。角色与工作区统一使用「提交变更」「审批变更」「执行变更」，复用 PostgreSQL 现有审批服务。同步修正只读写 SQL 的提示。 | 仅查询、仅提交、仅审批、提交加执行均有正确落点。local-gauss 查询可用且写入显示产品限制。PostgreSQL 既有一条记录的变更流程通过。覆盖 F01、F02。 |
| AUTH-P1.2 变更审批状态 | P1 · P1.1 | 标明缺执行权限的申请，审批接口也拒绝推进到已批准。使用当前申请版本、原执行者规则与审计记录。给历史阻塞申请明确的撤销和重提流程。 | 仅提交申请保留可见记录，授权补齐后可重新确认。独立审批、拒绝、取消、过期、幂等、并发执行用例通过。覆盖 F03。 |
| AUTH-P1.3 账号、角色与手册 | P1 · P0 | 移除新建账号中的自定义角色表单选项，提供保存后分配入口。核对旧 API 调用方后启用服务端校验。统一受保护手册的 HTML、Markdown、旧链接与菜单策略。 | 账号新建仅选系统角色，后续可以分配现有角色。按原链路验收公开帮助和有权限的手册。普通成员的未授权请求被拒绝。覆盖 F05、F06。 |
| AUTH-P1.4 同一申请处理多条记录 | P1 · P1.1、P1.2 | 为审批单增加版本化记录清单，支持选定主键及受限筛选预览。保存批准的范围和摘要，扩展 Provider 事务契约。旧连接档案默认保留原上限，管理员预览并确认后可启用多条记录。 | PostgreSQL 同一权限支持一条与多条记录。多条变更一次审批、一次事务。校验部分冲突整批回滚、范围变化重审、超过上限拒绝、旧记录读取及重试去重。 |
| AUTH-P1.5 变更全链审计 | P1 · P1.2，与 P1.4 集成 | 为提交、批准、拒绝、取消、执行和终态增加双语标签及申请编号筛选。记录范围、执行节点和实际结果。在持久化申请状态时保留待发审计标记并去重补发。 | 单节点及跨入口按同一申请编号找到每个动作，摘要与明细分别授权。模拟审计写入故障后能补发，业务写入仍只提交一次。 |
| AUTH-P2.1 统一权限计算与展示 | P1 · P0 | 复用 AccountGrants、AccessControl、AccountDirectory。按动作整合系统角色、直接授权、自定义角色、创建者和节点限制。ConsoleServer 的旧角色导航分支分批退役。服务端提供模块、对象动作和授权来源，控制台据此渲染。 | Viewer、Operator 等系统角色叠加授权可以使用相应资源动作；九菜单的页面、接口与执行结果一致。新旧矩阵中的已确认差异之外，原许可效果保持。覆盖 F04、F08。 |
| AUTH-P2.2 任务、连接和节点范围 | P1 · P2.1 | 归一任务、连接和节点列表及写操作的检查。完善分页、计数、搜索候选、导出、已绑定连接使用、拥有者访问和基本字段权限。完善回执及实例归属校验。 | 覆盖具体资源、所有资源、节点限制、创建失败、请求重放、归档恢复、ID 再使用、创建者撤权和跨节点操作。 |
| AUTH-P2.3 会话与待办证明 | P1 · P2.1 | 分开目录 CAS、账号权限版本、账号凭据版本和浏览器撤销。接入本地、共享 JDBC 和 Ratis 的身份与会话存储。实现有效身份下的会话安全轮换，工作区和任务命令使用新版证明，保留旧回执读取。 | 两个管理员可持续协作。相关已登录用户后台更新权限和会话，无需重新登录。撤权立即拒绝旧动作，认证失效按原规则处理。断网、重启和换入口后，待办等待或执行按最新权限判断。无关账号变更不打断审批。覆盖 F07。 |
| AUTH-P2.4 迁移和回退 | P1 · P2.2、P2.3 | 支持旧目录、会话、排队命令和申请的兼容读取及版本切换。提交阶段核对支持能力和权威成员。备份并复用原授权迁移预检和审计。 | 支持配置模式、托管单机、共享 JDBC、静态和动态 Ratis。兼容读写、重复迁移、混合版本阻断、回退、控制状态和审计锚点恢复通过。 |
| AUTH-P2.5 挂载文件的只读工作区 | P1 · P1.1、P2.1 | 让 CSV 等受支持挂载文件进入已授权成员的工作区。复用文件预览 Provider 与 WORKSPACE_READ，扩展绑定节点验证与只读路由。缺插件、节点离线、数据集缺失分别提示。 | 已授权用户只读指定数据集，其他连接和任意路径不可访问。单机及两个实际执行节点验证本地卷和同一共享挂载的行为。 |
| AUTH-P3.1 组织账号状态与登录恢复 | P2 · P2.3 | 补齐账号状态、组织身份可恢复原因、确认恢复与新登录提示。用稳定主体关联已验证姓名。保持现有七协议、身份源验签和管理员账号保护。单机本地密码单独评估存储、轮换与离线恢复。 | 组织首登、同主体并发登记、零权限、绑定变更、恢复和审计通过。无法证明旧记录归属时有明确提示。真实 MaxKey 按协议保留证据。覆盖 F10。 |
| AUTH-P3.2 审计可追溯性 | P2 · P2.1 | 添加事发时名称快照、名称搜索后使用稳定 ID、授权变更摘要和角色来源。保留事件发生时间倒序、详情独立授权、明细留痕与加密存储。 | 重命名前后事件可追溯，旧链验证一致。摘要、页面导出、连续链导出和原始 SQL 权限分别通过。覆盖 F09。 |
| AUTH-P4.1 openGauss Provider | P2 · P1.4 | 在 openGauss 产品模块注册写入 Provider。完成允许类型、表键、参数化 INSERT 和 UPDATE、整批事务、回执、超时和恢复。DELETE 作为后续变更动作另行验收。核对与 PostgreSQL Provider 可稳定复用的帮助代码。 | openGauss 测试实例通过实库审批、并发、撤权、故障和重启检查后广告写能力。后续运行时通过通用产品能力识别。 |
| AUTH-P5.1 联合验收和发布 | P1 · P2.4、P3 | 按发布组合验证 CLI、控制台、HTTP、执行节点、审计、权限基线与备份恢复。基础版本可先交付，P4 作为独立产品发布。 | 候选版本对账通过，测试结果、已知不适用的部署、尚缺外部环境的验收证据和回退记录均写入 acceptance.md。 |

P1 各项可以并行准备，先分离只读接口、UI 与审批服务的改动。P2 围绕同一套授权和迁移契约按依赖合并。P3 的审计名称工作可与组织登录验证并行。P4 的实库实验与基础权限迭代并行，发布开关以实库验收结果为准。

## 2. 预计修改位置

| 层 | 主要代码和测试 |
| --- | --- |
| 授权与账号 | [AccountGrants](../../../runtime/src/main/java/io/github/rivomesh/platform/AccountGrants.java)、[AccessControl](../../../runtime/src/main/java/io/github/rivomesh/platform/AccessControl.java)、[AccountDirectory](../../../runtime/src/main/java/io/github/rivomesh/platform/AccountDirectory.java)、[ConsoleServer](../../../runtime/src/main/java/io/github/rivomesh/platform/ConsoleServer.java)。用现有角色及任务授权测试补齐叠加与撤权。 |
| 任务、连接、节点 | [TaskService](../../../runtime/src/main/java/io/github/rivomesh/platform/TaskService.java)、[ConnectionRegistry](../../../runtime/src/main/java/io/github/rivomesh/platform/ConnectionRegistry.java)、[NodeDirectory](../../../runtime/src/main/java/io/github/rivomesh/platform/NodeDirectory.java)、[RatisTaskCommands](../../../runtime/src/main/java/io/github/rivomesh/platform/RatisTaskCommands.java)。 |
| 控制台 | [app.js](../../../runtime/src/main/resources/console/app.js)、[accounts.js](../../../runtime/src/main/resources/console/accounts.js)、[connections.js](../../../runtime/src/main/resources/console/connections.js)、[system-settings.js](../../../runtime/src/main/resources/console/system-settings.js)、[audit.js](../../../runtime/src/main/resources/console/audit.js)。覆盖九菜单、深链接、权限变更后界面刷新及中英文。 |
| 数据工作区 | [sql-workspace.js](../../../runtime/src/main/resources/console/sql-workspace.js)、[workspace-writes.js](../../../runtime/src/main/resources/console/workspace-writes.js)、[ConnectionQuery](../../../runtime/src/main/java/io/github/rivomesh/platform/ConnectionQuery.java)、[WorkspaceWrites](../../../runtime/src/main/java/io/github/rivomesh/platform/WorkspaceWrites.java)、[RatisWorkspaceWriteRoutes](../../../runtime/src/main/java/io/github/rivomesh/platform/RatisWorkspaceWriteRoutes.java)。 |
| 会话与兼容 | [BrowserSessions](../../../runtime/src/main/java/io/github/rivomesh/platform/BrowserSessions.java)、[LocalBrowserSessions](../../../runtime/src/main/java/io/github/rivomesh/platform/LocalBrowserSessions.java)、[RatisBrowserSessions](../../../runtime/src/main/java/io/github/rivomesh/platform/RatisBrowserSessions.java)、[SharedAccessStore](../../../runtime/src/main/java/io/github/rivomesh/platform/SharedAccessStore.java)、[RatisManagedAccess](../../../runtime/src/main/java/io/github/rivomesh/platform/RatisManagedAccess.java)。 |
| 审计和运维 | [AuditStore](../../../runtime/src/main/java/io/github/rivomesh/platform/AuditStore.java)、[AuditSearch](../../../runtime/src/main/java/io/github/rivomesh/platform/AuditSearch.java)、[OperationsManual](../../../runtime/src/main/java/io/github/rivomesh/platform/OperationsManual.java)。 |
| 产品扩展 | [openGauss 产品](../../../connectors/products/relational/opengauss/pom.xml)，增加实现、对应服务注册和实库验收，用现有产品发现机制公开能力。 |

## 3. 验收场景

| 编号 | 夹具与操作 | 期望 |
| --- | --- | --- |
| AC-AUTH-01 | 新建成员、内置角色与自定义角色；为现有成员分配两个角色及直接授权 | 新建仅选系统角色。账号详情准确显示每项来源、重复授权和有效范围。删除单个来源后，仅在没有其他来源时收回对应动作。 |
| AC-AUTH-02 | 对九菜单分别创建零权限、单独权限及系统角色叠加账号 | 每种账号验证菜单、首次落点、详情、直达、后台请求、下载和接口。无权限不泄露连接或任务名字、计数、回执、原文或结果。 |
| AC-AUTH-03 | 仅任务读、仅常规操作、受委派创建、未赋予绑定权限 | 列表和详情限于授权任务，控制动作与只读区分。生成配置前核对当前流程实际使用的各类绑定和节点。持久创建后才显示成功。已绑定任务的运行由服务身份维持。 |
| AC-AUTH-04 | 连接只读、仅绑定、仅测试、角色设置、凭据轮换、归档和创建者 | 角色与连接修订核对正确，连接凭据不进入受限视图，跨节点和跨连接请求被拒绝。归档和恢复按实例生效。 |
| AC-AUTH-05 | 节点只读、运行参数委派、会话策略、全局撤销 | 只读不能预检或发布。可委派字段与高影响设置边界一致。全局动作与节点约束冲突时有明确反馈。 |
| AC-AUTH-06 | PostgreSQL 与 openGauss，普通用户只有一个连接的工作区只读 | 只有该连接可查。目录、补全、查询、历史、取消、导出受同一范围限制。写语句已拒绝并产生明确记录。 |
| AC-AUTH-07 | PostgreSQL 仅提交、仅审批、提交加执行及直接 API | 统一入口按权限显示区块。申请、拒绝、取消、独立审批及原申请人执行均按状态进行。只有提交的申请不能被推进成无法执行的已批准状态。重复提交和回执重试最多落库一次。 |
| AC-AUTH-08 | 工作区候选同时存在不支持、已归档、缺档案、节点离线和可用连接 | 授权页和使用页都显示正确原因。历史授权仍可撤销。无权账号无法借候选查询读取对象细节。 |
| AC-AUTH-09 | 两个管理员、一个普通用户、一个待审批请求；在操作时改名、撤权、轮换令牌和全局注销 | 受影响的已登录用户自动看到授权变化且不重新登录。撤权即时生效。无关管理员和无关申请继续。轮换凭据及全局退出按原规则失效。执行节点重新检查请求。同一浏览器多标签、多个控制台入口并发时，已提交事务保持原结果。 |
| AC-AUTH-10 | 托管单机、共享 JDBC、三节点静态与动态 Ratis 两个登录入口 | 权威操作跨入口可见，混合版本不启用新写入格式。重启恢复同一有效权限和回执。主控或归属发生变化时拒绝旧执行证明。 |
| AC-AUTH-11 | 组织首登、身份方改名、禁用、解绑、删除、从卡片恢复 | 首登无额外权限。名称来源正确。恢复无需手输已知主体。归属不确定时显示受限状态，需管理员完成身份确认。实际回调、退出与撤销按七协议留证。 |
| AC-AUTH-12 | 审计摘要员、明细员、无审计权限成员及 SQL 执行 | 摘要、明细、导出、时间筛选及名称搜索相符。授权允许时查看实际 SQL 与结果，历史改名可追溯并保持连续审计链。 |
| AC-AUTH-13 | 运维指引直达 HTML、Markdown、公开登录帮助 | 站内手册所有入口一致。公开帮助可加载，保护页面通过浏览器和认证 API 验收。 |
| AC-AUTH-14 | openGauss 实库验证一条和多条记录的审批变更，模拟连接断开、重启和并发更新 | 支持范围内落库结果、正确回执和审计完整。受影响行数、期待值和事务结果匹配。结果未知的事务通过核对恢复。 |
| AC-AUTH-15 | 同一 PostgreSQL 角色与连接，对一条和多条记录提交 INSERT、UPDATE | 权限、菜单与表单一致。一张审批单固定记录集合与旧值。变更范围时审批失效。任一行冲突整批回滚，成功时记录计划和实际行数。 |
| AC-AUTH-16 | 旧单记录档案和待办、旧 Provider、混合版本、新档案上限、重复请求 | 旧格式申请和历史回执可读。旧档案保持原上限，同一授权在管理员确认启用后可处理多条。超限或不支持时拒绝。提交结果未知保留待核对，重复请求不会再次落库。 |
| AC-AUTH-17 | 审计按申请编号筛选，并模拟状态保存后审计暂不可写 | 提交、批准、拒绝、撤回、执行和事务结果都有可读事件，故障恢复后补发且去重，原始 SQL 仍按明细资格显示。 |
| AC-AUTH-18 | 两个执行节点、一个仅有特定 CSV 连接只读权限的账号 | 选中连接后路由到持有文件的节点。只有局部挂载时另一个本地目录不视为同一数据集。共用持久挂载可在受权节点上读取，缺失路径或执行节点不可用时显示具体状态。 |

优先复用 [控制台测试](../../../tests/ui/console.test.mjs)、[任务角色测试](../../../runtime/src/test/java/io/github/rivomesh/platform/TaskRoleGrantsTest.java)、[工作区测试](../../../runtime/src/test/java/io/github/rivomesh/platform/WorkspaceReaderRolesTest.java)、[审计测试](../../../runtime/src/test/java/io/github/rivomesh/platform/PlatformAuditTest.java)、[浏览器受控写入](../../../tests/ui/browser-workspace-writes.mjs)、[PostgreSQL 实库审批写入](../../../tests/workspace-write-postgres-native.py)、[openGauss 目录实库](../../../tests/connection-catalog-opengauss-native.py) 和 [Ratis 统一角色重启与冷恢复](../../../tests/ratis-authorization-migration-native.py)。真实 MaxKey 和商业数据库用指定测试环境验收，其结果与模拟器结果分别记录。

## 4. 发布、观测与回退

| 发布点 | 前置检查 | 验收及回退 |
| --- | --- | --- |
| R1 · 工作区和页面修复 | 阶段 P0、P1.1 至 P1.3 完成，并含 P1.5 的现有审批流程审计。保留目录持久格式，验证旧客户端及 API 行为。提前核对角色创建字段的使用方。 | 验证单节点 PostgreSQL 原审批流程、openGauss 只读、旧手册跳转和无权限请求。可回退到同格式版本。变更请求记录保留。 |
| R1.1 · 同一申请处理多条记录 | P1.4 完成。兼容读写版本上线，执行节点和 Provider 支持新版事务和回执，旧档案保持原上限。 | PostgreSQL 批次事务、回滚、重启和授权兼容通过后，由管理员按连接启用。回退前停止接受新格式申请并保留可读取新版回执的版本。 |
| R2 · 权限模型与会话迁移 | P2 完成。备份权威目录、会话相关状态、审计锚点、加密密钥、申请和回执。部署兼容读写版本，确认所有写入节点的版本后才启用新版格式。 | 导出迁移前后有效权限差异。复查最后管理员、已撤权账号、待办和已提交回执。优先回退至兼容读取新版格式的版本。必须使用旧快照时，按迁移后审计恢复合法操作、补核撤权和回执，再开放入口。 |
| R3 · 组织身份与审计 | P3 完成。确认显示名快照与旧审计链兼容。确认单机、集群和 MaxKey 的回调与会话实际结果。 | 检查登录拒绝因素、名称搜索、原始 SQL 和权限变化事件。回退前核对新增审计字段可被兼容版本读取。 |
| R4 · openGauss 受控变更 | P4 实库完成并确定发布的产品版本范围。确认变更申请、表键、独立写入凭据、回执核对及恢复。 | 使用独立测试连接验收。停用产品写能力后，已有待办和回执可被授权用户查询。按照真实事务结果处理中断或重试。 |

发布检查记录权限变更前后可见的资源数量和授权差异、无关会话失效数、鉴权错误分类、工作区空列表原因及审批失败状态。测试证据包含请求 ID、角色、节点和结果。日志和验收工件不保存访问令牌、数据库凭据或真实身份回调内容。未完成的环境组合在现有验收页保留 PARTIAL，并明确待验条件。

## 5. 已选设计与独立后续项

- 当前版保留两人审批，原申请人持执行权。允许第三位独立执行人的需求另行设计权限、状态机及审计。
- 基础授权依照现行全局能力。审计细化至单个任务或连接、限时授权，以及服务账号产品化作为独立需求评估。
- 单机本地密码管理列入产品差异评估。受支持的登录方式及当前启用状态在账号页展示，避免误认为所有模式均支持配置密码。
- 工作区查询复用现有已配置凭据及受限检查。现行写入档案的独立凭据保持。是否支持更多产品的任意写 SQL 通过各自能力与审批模型评估。

## 6. 本轮候选实现与边界

- 实现数据工作区统一入口、写入连接候选标识及新建账号仅选择系统角色的控制台流程。保留现有 API 调用方的创建请求兼容。运维手册从 HTML、Markdown 和旧直达入口使用同一授权。
- PostgreSQL 首版多记录申请沿用已有权限。管理员可把写入档案上限设为 1 至 16 行。普通用户填写每条主键和预期值，一次批准、一个事务，旧档案继续按一行。PostgreSQL 的 UPDATE 支持按等值和空值条件预览并冻结申请清单，openGauss 写入 Provider 单独验收。
- 实现安全审计的「数据变更」筛选和阶段中文文案。完成态审计与申请状态一同持久化，读取或重试原申请时补记尚未发布的事件。
- 浏览器认证和有效权限分别检查。角色或资源范围变化后，控制台使用现有浏览器认证刷新会话标识和 CSRF，原到期时间保留。发生轮换竞争时只有一次提交成功，落后的请求等待浏览器更新凭据。单机、共享 JDBC 和 Ratis 使用各自的原子替换机制。凭据轮换、账号禁用和显式会话撤销继续使用认证撤销规则。混合版本集群的轮换行为列为独立验证项。
- 普通角色凭 WORKSPACE_READ 读取挂载文件。Ratis 目录按连接授权展示文件连接，页面在已授权且健康的节点中选择执行位置。文件列表和预览固定使用同一选项，接收节点与执行节点分别检查当前权限及连接修订。节点不可用、Provider 缺失和数据集不可访问各有提示。持久文件归属和接管属于后续范围。当前 rivomesh-dev 中原测试 CSV 数据集仍待恢复。

## 7. 验收记录

本轮候选通过 388 项前端用例及 37 项 Java 用例，覆盖浏览器会话、角色撤权、任务权限、审计和运维手册。PostgreSQL 17.12 实库通过多记录批准、提交、预期旧值冲突的整批回滚、审计链及普通委派授权。共享 JDBC 实测通过目录迁移、跨控制器重放和联合审计恢复。三节点 Ratis 使用完整的容器 PostgreSQL 17.12 通过固定节点写入、跨入口审批、重启恢复、委派 CDC 和授权撤销。独立 CSV 夹具验证普通角色只读取获授的挂载连接，拒绝写语句和访问其他连接。其他环境验证以实际结果补录，原 SDD 的整体完成状态暂保持。本轮为本地构建及隔离验收。

后续候选使用同一核心 JAR `550117a92a5c…` 通过 389 项前端用例、37 项 Java 用例、PostgreSQL 17.12 实库验收和独立 CSV 夹具。三节点 Ratis 核对了跨入口预览、节点权限、连接修订、离线、挂载不可访问、缺插件和并发会话换发。共享 JDBC 核对了受影响会话跨入口换发、原到期时间保留及无关管理员继续操作。构建及验收输出位于 `target/governance-implementation/` 的 `continuation-build-final2.log`、`continuation-ui-verified.log`、`continuation-native-final.json` 和 `csv-governance-continuation/manifest.json`。

待验收项包括完整权限矩阵、混合版本节点的会话轮换、任务排队命令的权限证明、共享文件系统挂载和 openGauss 受控写入。开发环境仍使用原版本，`csv-smoke-3e0456dfe8-file` 对应的数据集目录缺失。

### 8. 滚动升级与 openGauss 只读复验

新版入口读取控制节点清单与构建指纹。混合构建期间，已有会话继续按当前权限认证，控制台暂缓换发会话。会写入新版会话字段的权限编辑返回 `ACCOUNT_PERMISSION_ROLLOUT_BLOCKED`，可在控制节点构建一致后重试。凭据撤销和账号停用继续执行各自的鉴权规则。旧版入口按旧版行为处理。升级完成并保存新权限后，回退至不认识新字段的构建需要从升级前的控制状态和审计备份一起恢复。

使用提交 `820782a0` 构建真实旧版 `d50b35e4a193…`，最终候选为 `7e6954964943…`。PostgreSQL 共享 JDBC 和三节点静态 Ratis 验收了旧会话跨入口读取、阻止新版写入不兼容权限字段及升级完成后恢复轮换。Ratis 验收了写入新版权限前回退单个控制器，已换发的凭据在旧版仍可读取。共享 JDBC 恢复升级前的权限目录和审计后，旧版可读取原授权。动态 Ratis 混合成员变更、Ratis 写入新版权限后的备份恢复和完整联合验收仍列在 [任务清单](tasks.md)。

最终候选通过 389 项前端测试、38 项 Java 测试及 37 项 PostgreSQL、Ratis 和 CSV 联合检查。隔离的 openGauss 7.0.0-RC3 通过 6 项检查，覆盖受限目录、复用已保存源端账号的参数化查询、拒绝数据变更语句及撤权。受控写入计划沿用审批单、事务回执与执行前复核，产品 Provider 仍需单独验证表结构、数据库权限和批事务。验收输出位于 `target/governance-implementation/` 下的 `rolling-final-build.log`、`rolling-ui.log`、`rolling-final-native.json` 和 `rolling-final-opengauss.json`。 [openGauss 实库验收脚本](../../../tests/connection-catalog-opengauss-native.py)

### 9. 任务控制待办与组织账号状态

共享 JDBC 与托管 Ratis 对同构建归属节点签发新版常规任务控制证明。命令复用现有加密记录和修订字段。归属节点启动、停止、暂停、恢复、检查及常规调参仍需核对原账号、当前凭据撤销代次、任务权限及节点范围。无关的角色或直接授权变化可以继续执行。读取历史回执沿用当前任务权限。管理动作的独立审批证明仍按各流程检查。旧构建或未知构建的归属节点继续接收旧证明。已有新版待办需在回退归属节点前处理。

CSV 节点选择保留用户意图。允许多个执行进程使用同一挂载，继续由有连接及节点权限的用户选定执行位置。档案仍按连接修订核对，执行端离线可选另一个已挂载同一数据集的节点。持久化文件归属、网络共享文件系统和自动接管继续单独验收。

组织账号卡片按当前服务端返回的恢复资格显示已绑定、未绑定、已停用、可确认恢复，以及需启用组织登录与首登登记等状态。管理员仍从原卡片确认恢复。真实外部身份源和审计事件发生时名称仍按任务清单推进。 [任务清单](tasks.md)

候选 `3cb5ecedaeac…` 通过 40 项 Java 测试、389 项前端测试及 37 项 PostgreSQL、Ratis 与 CSV 联合检查。单独运行的 8 项 Ratis 路由回归也通过。JDBC 单元测试复核了请求已绑定时撤权阻断执行，三节点实测覆盖归属节点离线期间入队、无关角色变更后继续、跨入口重放原回执、撤权拒绝。两个执行进程分别读取同一宿主机挂载的数据，原节点下线后可以手动切换并得到同样结果。记录位于 `target/governance-implementation/` 下的 `queued-control-final-build.log`、`queued-control-build.log`、`queued-control-ui.log` 和 `queued-control-native.json`。

### 高级恢复、委派创建和凭据代次复核

- 高级恢复的原审批将账号目录修订与账号写入持久任务操作。执行或提交前复核目录修订、账号可用性与管理员角色，并核对对应的配置、证据及日志边界。包括日志库迁移、拓扑风险、采集排除、DDL 恢复、修复、补偿和跳过事务。验证过常规任务的 `security-v1` 证明不能在这些入口使用。目录修订变化后，高级恢复需重审，已产生的结果按原回执读取。 [任务恢复与审批](../../../runtime/src/main/java/io/github/rivomesh/platform/TaskService.java) · [任务证明分流](../../../runtime/src/main/java/io/github/rivomesh/platform/TaskCommandAuthorization.java)
- 委派任务创建接收时检查任务新建权限、节点范围、两端连接使用权限及连接修订。执行端使用旧目录修订证明，重新校验当前主体和绑定，并将账号目录和绑定版本纳入放置提交。跨入口读取已完成回执时保留原请求身份与内容校验。当前实现会因等待期间的目录修订变化拒绝未执行的创建，重新发起需使用当前权限。 [委派调度和回执](../../../runtime/src/main/java/io/github/rivomesh/platform/RatisTaskCommands.java)
- 工作区审批落盘后复用双方的会话安全修订，执行时仍复核连接、原申请人的提交和执行权限，以及审批人的当前权限。现有纯授权变更保留安全修订，全局撤销和若干凭据操作可能刷新它。将两者拆分时，浏览器会话应同时绑定账号凭据代次和全局撤销代次，任务和审批证明应绑定各自所需的账号、动作、具体资源及修订。全局浏览器注销对既有证明是否继续撤销应按当前动作语义保留或显式迁移，历史证明和回执保持原校验格式。新证明仅在持有权威状态的节点全部支持后签发。需要分别验证密钥轮换、离线执行节点、跨入口撤权、账号停用及恢复备份。 [工作区审批授权](../../../runtime/src/main/java/io/github/rivomesh/platform/WorkspaceWrites.java) · [目录安全修订](../../../runtime/src/main/java/io/github/rivomesh/platform/AccountDirectory.java)

### CSV 共享文件验收条件

两个执行节点使用独立目录、文件名与连接均相同的夹具，返回各自数据。未选择执行节点时返回 `FILE_PREVIEW_EXECUTOR_REQUIRED`。切换到同一真实挂载目录时，两个进程读取相同结果，停掉其中一个后可以明确选另一个继续。后续双宿主机验收需在两台机器挂载同一数据集，核对写入权限、文件身份与发布回执的可见性。自动选主需要把连接修订、数据集身份和执行节点租约一起记录，并在接管时重新核对三者。当前的执行节点列表只证明节点状态和账号范围。

### 凭据代次和数据库连接 TLS

账号令牌、密码和组织绑定变更更新该账号的凭据代次。停用和恢复使用同样的账号隔离。浏览器会话和已签发的常规任务、工作区审批证明从全局撤销修订及账号凭据代次计算凭据校验值。未轮换的旧账号依旧接受原格式证明。全局会话撤销仍使相关旧凭据和证明失效，已确认回执仍可对账。混合构建期间，继续使用原版凭据轮换行为。引入新持久化字段之后降级应恢复与旧构建配套的目录及审计备份。

数据工作区使用功能和连接范围呈现提交、审批、执行。新的 SQL 变更按保存的连接决定凭据和 TLS 模式。启用证书校验时，可以通过连接的 `sslrootcert` 指定执行节点挂载的 PEM。旧申请按原档案保存的传输模式执行。 [部署配置](../../zh-CN/console-and-deployment.md#数据工作区的受控写入连接)
