# MT-01 · 归属清单 / Ownership inventory

以下是迁移边界，当前部署仍使用全局主体。平台 P，租户 T，混合入口 M 需拆分。路径省略 /api/。来源为 runtime 的 platform 包及连接器 SPI。

| 域 | 路由族 | 当前实现与持久状态 | 切换检查 |
|---|---|---|---|
| P | setup session oidc | BrowserSessions、LocalBrowserSessions、RatisBrowserSessions、OidcBrowserLogin、LocalOidcSettings、RatisOidcState | 密码、令牌、组织认证绑定全局身份，切换重验租户准入 |
| T | tenants | TenantDirectory、AccountDirectory.State | settings 复核管理权限；tasks 只读目录和 connections 核验认证、修订、归属和双重授权；managed-files 按归属与文件角色分权；query-connections、query-profile、query-catalog、query、query/history、query/cancel 核验当前租户与 JDBC 读取权限，query/preview 和 query/submit 另核验写授权及结果归属。query/native 复核按连接确认的能力和授权版本，仅提供受限原生数据、消息元数据或流名 |
| P | platform | TenantDirectory、AccountDirectory.State | 管理员编辑租户目录，session/tenants 按身份和认证来源筛选 |
| M | accounts | AccountDirectory.State、AccountGrants、SharedAccessStore、RatisManagedAccess | 全局身份与租户角色分开，导入角色及直接授权逐项核对 |
| P | capabilities connection-products operations | AdapterCatalog、OperationsManual | 产品和指南全局，不返回连接实例 |
| M | nodes cluster | NodeDirectory、RatisResourceAdmission、GlobalTaskStore | 节点配置、投票、恢复备份归平台，cluster/tasks 和 cluster/audit 分别按任务与事件归属过滤 |
| T | connections connection-status connection-access task-connection-options | ConnectionRegistry 的 connections/ 和 connection-status-access/，ControlStore | 绑定、状态、测试、密钥轮换、授权先查连接归属，节点可达性另验 |
| T | managed-files | ManagedFiles 的 managed-files/head/、content/、count | 版本与 CA 引用继承文件归属，归档检查反向引用 |
| T | query-connections workspace-write-connections v1/connections | NativeSqlWorkspace、WorkspaceWrites、WorkspaceWriteStore、RatisWorkspaceWriteRoutes | 兼顾 connections 下的 query、file-preview、history 和 cancel，单机租户路径复用写入流程并复核提交与审批凭证，共享路由待验证 |
| T | tasks v1/tasks | TaskService.Registry、ConfigurationVersions、GlobalTaskStore、RatisTaskCommands、RatisOwnerQueries | 委派、导入、导出、版本、指标、诊断、校验、跳过、订正和归档都绑定稳定任务 ID |
| M | audit | AuditStore、SharedAudit、RatisSecurityAudit、WorkspaceSqlDetail | 旧哈希不改，按历史映射过滤，再分页、取明细或导出 |
| M | realtime notifications | RatisInbox、浏览器会话、/notifications/read | 订阅和已读游标包含成员与租户，撤权后断开 |

- ConsoleServer 的 accountRoute 和 AccessControl.Principal 是入口检查。administers、ALL、withOwnedTasks 和 RatisTaskCreatorAccess 不能绕过归属。授权必须先于分页。不可将无节点限制解释为跨租户授权。
- LocalTaskPlane、RatisTaskCommands、RatisOwnerQueries 和 RatisTaskHandoff 均需复核租户、节点、授权版本和租约。共享控制状态位于 JdbcControlStore 或 RatisControlStore。本地 controller.json 不能代表整个集群。
- SourceDdlRoutes 和 MessageRecoveryHttp 动态解析任务路径。Worker、恢复作业、重试、消息发布、订阅及检查点继承任务归属，不改变物理冲突键、pipelineId、目标回执和槽。会话退出不停止任务。
- 下表是审核索引，不作为运行时授权规则。测试比对路由族和编译后的枚举。已有路由族内新增路径仍需人工审查。

| 来源 | 范围 | 操作 |
|---|---|---|
| TaskRequest.Kind | P | NODE_RECOVERY_BUNDLE NODE_METRICS NODE_DIAGNOSTICS NODE_DIAGNOSTICS_CLEANUP |
| TaskRequest.Kind | M | HANDOFF_ASSESS HANDOFF_LATEST HANDOFF_PROBE HANDOFF_PREPARE HANDOFF_PREPARATION HANDOFF_RELEASE HANDOFF_TARGET_FENCE HANDOFF_START_WORKER HANDOFF_STAGE HANDOFF_COMMIT_OWNER HANDOFF_FREEZE_ORIGINAL HANDOFF_CANCEL_FREEZE HANDOFF_OFFLINE_OWNER_COMMIT HANDOFF_OFFLINE_READY_RPC HANDOFF_FREEZE_ORIGINAL_RPC HANDOFF_CANCEL_FREEZE_RPC HANDOFF_CANDIDATE_PROBE HANDOFF_EVIDENCE_PROBE HANDOFF_CUSTODY_PROBE HANDOFF_STAGING_RPC HANDOFF_READINESS_RPC HANDOFF_RAW_HISTORY HANDOFF_FAILURE_HISTORY AUDIT_SQL_DETAIL |
| TaskRequest.Kind | T | LIST VIEW CREATE CONFIGURATION CONFIG_BACKUP CONFIG_HISTORY CONFIG_PREVIEW CONFIG_UPDATE ROUTE_CUTOVER MANAGED_REKEY TARGET_ADDITION RESTORE_PREVIEW RESTORE VALIDATION_REPORTS VALIDATION_REPORT VALIDATION_DIFFERENCES VALIDATION_STORAGE REPAIR_PLAN CAPTURE_RECOVERY SOURCE_DDL_REVIEW CAPTURE_EXCLUSIONS DIAGNOSTICS DIAGNOSTIC_BUNDLE STRUCTURE FAILURE_EVIDENCE_SUMMARY FAILURE_EVIDENCE_EVENTS SKIP_PLAN SKIP_PLANS GAPS GAP_VERIFICATION CORRECTION_SCHEMA CORRECTION_PREVIEW RECOVERY_RECEIPT AUTO_PLACEMENT_PROBE DESTINATION_RECEIPT MESSAGE_NOTICE_PLAN MESSAGE_NOTICE_APPROVAL MESSAGE_NOTICE_PREFLIGHT MESSAGE_NOTICE_DISPATCH MESSAGE_NOTICE_CATALOG_PROBE MESSAGE_PUBLICATION_RECEIPT TASK_METRICS CONNECTION_PROBE CONNECTION_BROWSE DRAFT_CONFIG_PREVIEW WORKSPACE_WRITE WORKSPACE_FILE_PREVIEW ACTION TASK_METRICS_FRAGMENT DIAGNOSTICS_CLEANUP |
| AccountGrants.Permission | P | NODE_READ NODE_RUNTIME_MANAGE SESSION_POLICY_MANAGE SESSION_REVOKE_ALL CONNECTORS_READ GUIDE_READ |
| AccountGrants.Permission | M | ACCOUNT_MEMBERSHIP_MANAGE AUDIT_READ AUDIT_DETAIL_READ |
| AccountGrants.Permission | T | TASK_READ TASK_CONTROL TASK_CREATE CONNECTION_CREATE CONNECTION_USE CONNECTION_TEST CONNECTION_CONFIGURE CONNECTION_CONTROL CONNECTION_CREDENTIAL_ROTATE CONNECTION_ARCHIVE WORKSPACE_READ WORKSPACE_WRITE_SUBMIT WORKSPACE_WRITE_APPROVE WORKSPACE_WRITE_DIRECT WORKSPACE_WRITE_EXECUTE CONNECTION_READ |
| WorkspaceWriteRequest.Kind | T | NOTICES PROFILE DDL_PROFILE PAGE INTENT SUBMIT SUBMIT_DDL DECIDE EXECUTE_DIRECT GRID_BIND GRID_PREVIEW GRID_SUBMIT |
| PlatformConfig.Role | M | VIEWER OPERATOR ADMIN WORKSPACE_READER AUDITOR TASK_MEMBER MEMBER |
