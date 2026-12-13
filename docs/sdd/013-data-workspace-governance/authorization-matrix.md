# RM-SDD-013 · 功能、资源与接口权限矩阵

范围来自 `AccountGrants.Permission`。表中的入口针对自定义授权。管理员权限、内置角色、旧连接状态授权和创建者授权也参与有效范围计算。资源授权采用并集，节点、当前修订、资源状态和产品能力继续限制单次操作。列表只返回允许查看的对象，直接调用在路由或资源检查处返回 403 或 404。

| 权限 | 页面动作和范围 | API 与执行约束 |
| --- | --- | --- |
| `TASK_READ` | 同步任务查看状态、指标、时间线。全部或指定任务 | `GET /api/tasks`、任务详情、`metrics`、`diagnostics`。按任务与所属节点校验。技术诊断包由管理员导出。 |
| `TASK_CONTROL` | 同步任务常规控制，包含读取。全部或指定任务 | `POST /api/tasks/{id}/actions`、`PUT …/tuning`。拒绝非允许动作、超范围任务和错误执行节点。高级恢复另走管理员校验。 |
| `TASK_CREATE` | 新建同步任务。全局动作 | `GET /api/task-connection-options`、`POST /api/tasks/delegated`。同时需要源和目标的使用权、可执行节点和固定连接修订。成功后产生独立创建者授权。 |
| `NODE_READ` | 节点目录只读。全部或指定节点 | `GET /api/nodes` 只返回授权节点及运行摘要。运行设置与内部凭据无读取权限。 |
| `NODE_RUNTIME_MANAGE` | 节点目录查看、预检和发布运行参数。全部或指定节点 | `GET/PUT /api/nodes/{id}/settings`、`POST …/settings/validate`。校验节点、并发修订与参数边界。凭据、部署入口、投票成员、日志导出和节点恢复按管理员边界处理。 |
| `CONNECTION_READ` | 连接目录查看一项或全部连接的状态 | `GET /api/connection-status`。按连接及当前节点过滤返回字段。 |
| `CONNECTION_CREATE` | 新建连接。全局动作 | `GET /api/connection-products`、`POST /api/connections`。检查连接器及角色能力。成功后按连接授予创建者改名、测试与角色设置。 |
| `CONNECTION_USE` | 同步任务向导使用指定或全部连接 | `GET /api/task-connection-options`、`POST /api/tasks/delegated`。同时检查任务新建权限、源/目标档案、固定修订与节点。 |
| `CONNECTION_TEST` | 对选定连接或全部连接测试登录 | `POST /api/connections/{id}/test`。仅测试已保存角色连接，执行节点再次检查权限和连接修订。 |
| `CONNECTION_CONFIGURE` | 编辑选定或全部连接的角色设置 | `PUT /api/connections/{id}/role-settings`。使用当前连接与角色配置，地址与凭据更新有独立入口。 |
| `CONNECTION_CONTROL` | 改名、编辑选定或全部连接的元数据 | `PUT /api/connections/{id}/metadata`。检查当前连接、节点和修订。 |
| `CONNECTION_CREDENTIAL_ROTATE` | 轮换选定或全部连接的角色凭据 | `PUT /api/connections/{id}/credentials`。检查角色、原修订和节点，成功后创建新的连接修订。 |
| `CONNECTION_ARCHIVE` | 归档或恢复选定或全部连接 | `POST /api/connections/{id}/archive` 与 `…/restore`。检查连接和节点，归档连接在使用入口受状态约束。 |
| `WORKSPACE_READ` | 数据工作区受限查询。全部或指定连接 | `GET /api/query-connections`、受限查询与 `file-preview`。查询档案继续限制表、列和 SQL，挂载预览检查明确选择的节点。 |
| `WORKSPACE_WRITE_SUBMIT` | 数据工作区提交变更、执行自己已批准的变更。全部或指定连接 | `POST /api/v1/connections/{id}/write-intents` 提交，`…/write-intents/{intent}` 执行。执行复核提交人、审批人、连接修订与执行节点。继承同一数据库连接的受限查询。 |
| `WORKSPACE_WRITE_APPROVE` | 数据工作区审批变更。全部或指定连接 | `/api/v1/connections/{id}/write-intents/{intent}` 的审批动作。检查申请范围、当前档案，拒绝本人审批。 |
| `WORKSPACE_WRITE_DIRECT` | 数据工作区直接执行一条 INSERT、UPDATE 或 DELETE，包含同连接受限查询。全部或指定连接 | PostgreSQL、openGauss 使用 `POST /api/v1/connections/{id}/write-direct`。校验节点、当前凭据授权和连接修订，在事务提交前复核。相同请求标识返回原回执。 |
| `ACCOUNT_MEMBERSHIP_MANAGE` | 账号与授权管理角色成员。全部或指定自定义角色 | `GET /api/accounts`、`PUT /api/accounts/{id}/memberships`。检查可委派角色，保留权限范围外的成员关系。账号创建、角色定义和直接授权由管理员操作。 |
| `SESSION_POLICY_MANAGE` | 系统设置查看、修改登录与会话策略。全局且无节点限制 | `GET/PUT /api/session/settings`。组织身份源、对外地址、节点运行设置各有独立边界。 |
| `SESSION_REVOKE_ALL` | 系统设置检查及全局撤销浏览器会话。全局且无节点限制 | `GET/POST /api/session/revocation`。检查确认及当前修订。 |
| `AUDIT_READ` | 安全审计筛选、分页和导出摘要。全局且无节点限制 | `GET /api/audit`、`/api/cluster/audit` 及其 `/export`。 |
| `AUDIT_DETAIL_READ` | 安全审计查看编辑器提交原文、执行 SQL 和结果明细。全局且无节点限制 | `GET /api/audit/sql-details/{id}`、`GET /api/cluster/audit/sql-details/{sequence}`。同时需要审计摘要资格，跨节点返回前复核。 |
| `CONNECTORS_READ` | 连接器能力目录和详情。全局 | `GET /api/capabilities`。品牌资源用于公开页面及登录前加载，能力目录仍要求授权。 |
| `GUIDE_READ` | 运维指引。全局 | `GET /api/operations/…`，HTML 直达路径 `/operations/…` 使用同样的鉴权。 |

五个内置角色的对照以 `AccountDirectory.defaultRoles()` 与 `AccessControl.Principal` 为准。管理员拥有管理能力，操作员在既有任务范围内读写，查看者在既有范围内读取任务，审计员读取审计摘要，成员从无功能权限开始。历史任务成员与工作区读取者通过旧记录迁移保留原委派范围。受限工作区、角色直接授权和创建者权限叠加时，继续用各自资源范围做最终校验。登录用户可读取自己的会话，零权限成员进入欢迎页。登录、静态前端资源与健康探测有各自的公开入口。

## 核对证据

| 验收入口 | 已覆盖的正反例 |
| --- | --- |
| `TaskAuthorizationTest`、`WorkspaceReaderRolesTest` | 任务列表与详情隔离、直接进入任务 API、系统角色叠加、未授予连接拒绝访问、只读 SQL 和旧格式迁移。 |
| `PlatformAuditTest`、`OidcBrowserLoginTest`、`BrowserSessionsTest` | 摘要与原文分离、身份首登零权限、受保护指引、会话刷新、撤权和审计链。 |
| `tests/ui/console.test.mjs`、`tests/ui/workspace-writes.test.mjs` | 九个入口的能力判定、23 个编辑器权限标识、单项授权、隐藏敏感操作、原卡片恢复、仅提交与仅审批时的页面动作。 |
| `tests/workspace-write-postgres-native.py` | Ratis 与共享 JDBC 的读取、受控写入、目录与代表性委派操作，包含跨入口、绑定修订、请求重放与执行前复核。 |

### 三节点权限验收用例

使用三个托管 Ratis 控制器。授权、请求和结果读取分别通过不同入口。节点目录、连接器能力、运维指引等只读接口在入口校验，任务控制、连接登录测试、文件预览、审批执行和跨节点审计明细还覆盖所属执行节点。数据库和挂载文件均由夹具创建。

| 权限 | 允许用例 | 拒绝用例 |
| --- | --- | --- |
| `TASK_READ` | 只列出指定的远端任务并读取详情 | 同一任务的启动、撤权后的列表 |
| `TASK_CONTROL` | 已离线的所属节点恢复后执行排队控制 | 执行前撤销授权，复用请求编号时核对原回执 |
| `TASK_CREATE` | 创建授权节点上的任务并读取放置回执 | 仅有连接使用权、错误所属节点 |
| `NODE_READ` | 入口仅列出指定节点 | 读取该节点运行设置、撤权后的节点列表 |
| `NODE_RUNTIME_MANAGE` | 预检并发布指定节点运行参数 | 其他节点、对外地址、审计保留及撤权后的读取 |
| `CONNECTION_READ` | 指定连接分页只返回状态字段 | 改名、撤权后的目录 |
| `CONNECTION_CREATE` | 允许在获授权入口创建并跨入口重放 | 未授予创建权、错误节点、同请求不同内容 |
| `CONNECTION_USE` | 任务向导列出授权的源和目标并绑定成功 | 有创建权但缺连接使用权、使用未授权目标 |
| `CONNECTION_TEST` | 从入口请求获授权的远端节点登录测试 | 未授予测试权、其他连接、其他执行节点、过期修订 |
| `CONNECTION_CONFIGURE` | 修改授权连接的角色设置 | 仅有测试权限、试图同时修改端点、撤权后修改 |
| `CONNECTION_CONTROL` | 在另一入口改名并回读新名称 | 仅有连接读取权、其他连接、撤权后改名 |
| `CONNECTION_CREDENTIAL_ROTATE` | 轮换指定角色凭据并用新修订登录 | 其他连接、旧修订、撤权后轮换 |
| `CONNECTION_ARCHIVE` | 跨入口归档和恢复，保持原连接修订 | 其他连接、旧归档修订、撤权后归档 |
| `WORKSPACE_READ` | 授权连接使用当前节点的查询档案读真实数据 | 缺档案、其他无档案节点、写 SQL、直接提交变更及撤权后查询 |
| `WORKSPACE_WRITE_SUBMIT` | 通过另一入口提交到固定执行节点并读取回执 | 缺写入档案、仅有审批权、重复请求内容变化 |
| `WORKSPACE_WRITE_APPROVE` | 由异人经另一入口批准 | 申请人尝试审批、审批者缺执行节点范围 |
| 数据变更执行（沿用 `WORKSPACE_WRITE_SUBMIT`） | 原提交人执行一次，执行节点重启后读取原审批 | 其他账号尝试执行、提交权限或审批权限被撤销、重复执行 |
| `ACCOUNT_MEMBERSHIP_MANAGE` | 为普通账号分配可委派角色，跨入口读取结果 | 修改本人、管理高权限角色、轮换令牌 |
| `SESSION_POLICY_MANAGE` | 更新策略后各入口一致 | 账号目录、身份源、撤权后修改 |
| `SESSION_REVOKE_ALL` | 撤销后原浏览器凭据在其他入口失效 | 账号目录、会话策略、撤权后预检 |
| `AUDIT_READ` | 查询跨节点执行的审计摘要 | 零权限访问、仅有摘要权读取原文 |
| `AUDIT_DETAIL_READ` | 同时获摘要权后读取远端执行结果和参数 | 缺摘要权、撤销明细权后继续读取 |
| `CONNECTORS_READ` | 独立打开连接器能力目录 | 访问节点目录、移除权限后访问能力目录 |
| `GUIDE_READ` | 通过两个入口打开站内 HTML 指引和 API 路径 | 缺指引权的直接 URL 与 API 请求 |

[授权枚举](../../../runtime/src/main/java/io/github/rivomesh/platform/AccountGrants.java) · [生效权限](../../../runtime/src/main/java/io/github/rivomesh/platform/AccessControl.java) · [路由检查](../../../runtime/src/main/java/io/github/rivomesh/platform/ConsoleServer.java)
