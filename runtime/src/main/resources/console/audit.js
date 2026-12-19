(()=>{'use strict';
const bridge=window.RivomeshConfiguration,$=id=>document.getElementById(id),t=key=>bridge.t(key);
bridge.register({auditHelp:'默认显示操作结果，按发生时间倒序。切换「全部事件」可查看轮询和请求开始记录。可单独导出原始审计链。',auditReload:'刷新保留窗口',auditExport:'导出当前页',auditNext:'下一页',auditChainExport:'导出最近 100 条审计链',auditWindow:'保留窗口',auditSequence:'发生时间',auditActor:'操作者',auditAction:'操作',auditTask:'操作对象',auditResult:'结果',auditCorrelation:'关联标识',AUDIT_UNAVAILABLE:'审计不可用，管理请求已阻止；已提交操作的结果会从持久待写记录恢复。',AUDIT_HISTORY_EXPIRED:'保留窗口已前移，请刷新；旧窗口不能作为完整导出。',AUDIT_HISTORY_CHANGED:'审计窗口已变化，请重新读取。'},
{auditHelp:'Operation results appear by default, newest first. Show all events to include polling and request starts. The original audit chain can be exported separately.',auditReload:'Refresh retained window',auditExport:'Export this page',auditNext:'Next page',auditChainExport:'Export last 100 chain records',auditWindow:'Retained window',auditSequence:'Event time',auditActor:'Actor',auditAction:'Operation',auditTask:'Target',auditResult:'Result',auditCorrelation:'Correlation',AUDIT_UNAVAILABLE:'Audit unavailable; management requests are blocked. Committed operation results recover from the durable outbox.',AUDIT_HISTORY_EXPIRED:'Retention advanced. Refresh; the old window cannot be a complete export.',AUDIT_HISTORY_CHANGED:'The audit window changed. Reload.'});
let state=null,generation=0,sqlDetailDialog=null,renderedEvents=null;
bridge.register({auditScope:'审计来源',auditCluster:'集群任务与安全事件',auditLocal:'本节点安全事件'},
 {auditScope:'Audit source',auditCluster:'Cluster task and security events',auditLocal:'Local node security events'});
function node(tag,value){const element=document.createElement(tag);element.textContent=value==null?'':String(value);return element;}
const scoped=()=>Boolean(bridge.session()?.platformOnly||bridge.session()?.tenantChoices);
bridge.register({auditPlatformHelp:'这里显示平台账号、租户管理和系统设置记录。查看任务、连接和 SQL 执行记录，请切换到对应租户。'},
 {auditPlatformHelp:'Platform events cover accounts, tenant administration and system settings. Switch to a tenant for tasks, connections and SQL executions.'});
bridge.register({auditScopedHelp:'仅显示当前权限范围内的操作摘要，可导出当前页。'},{auditScopedHelp:'Only authorized summaries are shown. You can export the current page.'});
function current(ticket){return state&&state.generation===ticket&&bridge.canReadAudit();}
function auditPath(){return state.scope==='cluster'?'/cluster/audit':'/audit';}
bridge.register({
 auditFilter:'筛选审计日志',auditFrom:'开始时间',auditTo:'结束时间',auditFilterActor:'账号 ID',
 auditFilterNode:'节点 ID',auditFilterTask:'任务 ID',auditFilterConnection:'连接 ID',auditFilterAction:'操作代码',
 auditFilterOutcome:'执行结果',auditFilterCode:'错误码',auditFilterRequest:'请求 ID 或关联 ID',
 auditApply:'应用筛选',auditClear:'清除筛选',auditFilteredExport:'导出本页筛选结果',
 auditSqlOnly:'只看 SQL 执行',auditWorkspaceChanges:'数据变更',auditWorkspaceTable:'变更表',auditWorkspacePlannedRows:'计划行数',auditContinueScan:'继续查找',auditSqlEmpty:'没有找到 SQL 执行记录。',
 auditSqlMore:'这一页未找到 SQL 执行记录。可以继续查找更早的记录。',
 auditSql:'已保存的脱敏 SQL 摘要',auditFilteredWindow:'筛选结果',auditPageCount:'本页条数',auditRetentionAdvanced:'保留窗口已前移，部分较早记录可能已清理。',auditSqlDatabase:'数据库',auditSqlReturned:'返回行数',
 auditSqlAffected:'影响行数',auditSqlTruncated:'结果已截断'
},{
 auditFilter:'Filter audit events',auditFrom:'Start time',auditTo:'End time',auditFilterActor:'Account ID',
 auditFilterNode:'Node ID',auditFilterTask:'Task ID',auditFilterConnection:'Connection ID',auditFilterAction:'Action code',
 auditFilterOutcome:'Outcome',auditFilterCode:'Error code',auditFilterRequest:'Request or correlation ID',
 auditApply:'Apply filters',auditClear:'Clear filters',auditFilteredExport:'Export filtered page',
 auditSqlOnly:'SQL executions only',auditWorkspaceChanges:'Data changes',auditWorkspaceTable:'Target table',auditWorkspacePlannedRows:'Planned rows',auditContinueScan:'Keep searching',auditSqlEmpty:'No SQL executions found.',
 auditSqlMore:'No SQL executions on this page. Keep searching to check older records.',
 auditSql:'Saved redacted SQL summary',auditFilteredWindow:'Filtered results',auditPageCount:'Events on this page',auditRetentionAdvanced:'Retention advanced. Some earlier events may have been removed.',auditSqlDatabase:'Database',auditSqlReturned:'Rows returned',
 auditSqlAffected:'Rows affected',auditSqlTruncated:'Results truncated'
});

bridge.register({
 auditAllEvents:'全部事件',auditOperations:'操作记录',auditNoEvents:'未找到操作记录。',
 auditMoreEvents:'本页没有匹配记录，可以继续查找更早的事件。',
 auditDetails:'技术详情',auditEventCode:'事件代码',auditOperationCode:'操作代码',auditResultCode:'结果代码',
 auditEventNumber:'事件序号',auditHttpCode:'HTTP 状态',auditEventNode:'执行节点',auditPeer:'客户端地址',
 auditRequestFingerprint:'请求摘要',auditNoActor:'未识别操作者',auditUnknownOperation:'其他操作',
 auditSubject_TASK:'任务',auditSubject_CONNECTION:'连接',auditSubject_ACCOUNT:'账号',auditSubject_ROLE:'角色',auditSubject_NODE:'节点',
 auditSubject_OTHER:'对象',auditHttpFailed:'请求失败',auditHttpDenied:'请求被拒绝',auditHttpAccepted:'已受理',
 auditHttpComplete:'请求完成',auditHttpRead:'已读取',auditRequestStarted:'请求开始',
 auditStatus_COMMITTED:'已提交',auditStatus_SUCCEEDED:'已成功',auditStatus_FAILED:'失败',auditStatus_REJECTED:'已拒绝',
 auditStatus_PROPOSED:'待审批',auditStatus_APPROVED:'已批准',
 auditStatus_PENDING:'处理中',auditStatus_QUEUED:'排队中',auditStatus_APPLIED:'已生效',auditStatus_READY:'就绪',
 auditStatus_RESTART_REQUIRED:'待重启',auditStatus_PUBLISHED:'已发布',auditStatus_CANCELLED:'已取消',auditStatus_DISPATCHED:'已派发'
},{
 auditAllEvents:'All events',auditOperations:'Operations',auditNoEvents:'No matching operations.',
 auditMoreEvents:'No matches on this page. Keep searching to check older events.',
 auditDetails:'Technical details',auditEventCode:'Event code',auditOperationCode:'Operation code',auditResultCode:'Outcome code',
 auditEventNumber:'Event sequence',auditHttpCode:'HTTP status',auditEventNode:'Execution node',auditPeer:'Client address',
 auditRequestFingerprint:'Request digest',auditNoActor:'Unidentified actor',auditUnknownOperation:'Other operation',
 auditSubject_TASK:'Task',auditSubject_CONNECTION:'Connection',auditSubject_ACCOUNT:'Account',auditSubject_ROLE:'Role',auditSubject_NODE:'Node',
 auditSubject_OTHER:'Object',auditHttpFailed:'Request failed',auditHttpDenied:'Request denied',auditHttpAccepted:'Accepted',
 auditHttpComplete:'Request completed',auditHttpRead:'Read completed',auditRequestStarted:'Request started',
 auditStatus_COMMITTED:'Committed',auditStatus_SUCCEEDED:'Succeeded',auditStatus_FAILED:'Failed',auditStatus_REJECTED:'Rejected',
 auditStatus_PROPOSED:'Awaiting approval',auditStatus_APPROVED:'Approved',
 auditStatus_PENDING:'Pending',auditStatus_QUEUED:'Queued',auditStatus_APPLIED:'Applied',auditStatus_READY:'Ready',
 auditStatus_RESTART_REQUIRED:'Restart required',auditStatus_PUBLISHED:'Published',auditStatus_CANCELLED:'Cancelled',auditStatus_DISPATCHED:'Dispatched'
});

bridge.register({
 auditOriginalSql:'原始 SQL 与执行结果',auditOriginalStatement:'原始 SQL',auditExecutionSummary:'执行摘要',auditReadPreview:'查询结果预览（最多 10 行）',
 auditPreviewLimited:'已达到预览上限，或工作区返回的结果已截断。',auditNull:'NULL',auditCloseSqlDetail:'关闭',
 auditNoSqlRows:'此次执行无可展示的结果行。',auditSubject_AUDIT_EVENT:'审计事件',
 auditExecutedStatement:'执行的 SQL',auditSqlParameters:'绑定参数',auditParameterIndex:'序号',
 auditParameterType:'类型',auditParameterValue:'值',auditTransactionOutcome:'事务结果',auditStatementRows:'语句返回的影响行数',
 auditStatus_ROLLED_BACK:'已回滚',auditStatus_OUTCOME_UNKNOWN:'提交结果未知',
 auditStatus_EXECUTED:'执行成功',auditStatus_READ:'查询成功',auditStatus_DATABASE_ERROR:'数据库执行失败',
 AUDIT_SQL_DETAIL_NOT_FOUND:'原始 SQL 详情不可用。可以查看已保存的执行摘要。',
 AUDIT_SQL_ORIGIN_UNAVAILABLE:'记录这条 SQL 的节点当前不可用。节点恢复后可重试。',
 AUDIT_SQL_ORIGIN_TIMEOUT:'读取执行节点的 SQL 详情超时，请重试。',
 AUDIT_SQL_DETAIL_BUSY:'正在读取执行节点的记录，请稍后重试。'
},{
 auditOriginalSql:'Original SQL and execution results',auditOriginalStatement:'Original SQL',auditExecutionSummary:'Execution summary',auditReadPreview:'Query preview (up to 10 rows)',
 auditPreviewLimited:'The preview limit was reached, or the workspace truncated the result.',auditNull:'NULL',auditCloseSqlDetail:'Close',
 auditNoSqlRows:'There are no result rows for this execution.',auditSubject_AUDIT_EVENT:'Audit event',
 auditExecutedStatement:'Executed SQL',auditSqlParameters:'Bound parameters',auditParameterIndex:'Position',
 auditParameterType:'Type',auditParameterValue:'Value',auditTransactionOutcome:'Transaction outcome',auditStatementRows:'Rows affected by the statement',
 auditStatus_ROLLED_BACK:'Rolled back',auditStatus_OUTCOME_UNKNOWN:'Commit outcome unknown',
 auditStatus_EXECUTED:'Executed',auditStatus_READ:'Query succeeded',auditStatus_DATABASE_ERROR:'Database execution failed',
 AUDIT_SQL_DETAIL_NOT_FOUND:'The original SQL detail is unavailable. The saved execution summary is available.',
 AUDIT_SQL_ORIGIN_UNAVAILABLE:'The node that recorded this SQL is unavailable. Retry when the node returns.',
 AUDIT_SQL_ORIGIN_TIMEOUT:'Reading the SQL detail from the execution node timed out. Retry the request.',
 AUDIT_SQL_DETAIL_BUSY:'A record is being read from the execution node. Retry shortly.'
});

const operations={
 POST_SESSION_LOGIN:['登录控制台','Sign in'],
 POST_SESSION_LOGOUT:['退出控制台','Sign out'],
 GET_OIDC_START:['开始组织登录','Start organization sign-in'],
 GET_OIDC_CALLBACK:['完成组织登录','Complete organization sign-in'],
 POST_OIDC_CALLBACK:['完成组织登录','Complete organization sign-in'],
 POST_OIDC_BACKCHANNEL_LOGOUT:['组织账号注销','Sign out organization account'],
 PUT_SESSION_POLICY:['修改会话策略','Change session policy'],
 GET_SESSION_POLICY:['读取会话策略','Read session policy'],
 ACCOUNT_ACTIVATE:['启用账号管理','Activate account management'],
 ACCOUNT_CREATE:['创建账号','Create account'],
 ACCOUNT_UPDATE:['修改账号','Update account'],
 ACCOUNT_DELETE:['删除账号','Delete account'],
 ACCOUNT_TOKEN:['轮换访问令牌','Rotate access token'],
 ACCOUNT_PASSWORD:['修改密码','Change password'],
 ACCOUNT_EXTERNAL_ENROLL:['组织账号首次登录登记','Enroll organization account on first sign-in'],
 ACCOUNT_EXTERNAL_BIND:['绑定组织账号','Bind organization identity'],
 ACCOUNT_RECOVER_ORGANIZATION_LOGIN:['允许组织身份重新登记','Allow organization identity to enroll again'],
 ACCOUNT_EXTERNAL_REVOKE:['解除组织账号绑定','Unbind organization identity'],
 ACCOUNT_ROLE_SAVE:['保存角色','Save role'],
 PUT_ACCOUNT_ROLE:['保存角色','Save role'],
 ACCOUNT_SYSTEM_MEMBERS_SAVE:['更新平台系统角色成员','Update built-in platform role members'],
 PUT_ACCOUNT_SYSTEM_ROLE:['更新平台系统角色成员','Update built-in platform role members'],
 ACCOUNT_MIGRATE_ROLES:['迁移旧版角色记录','Migrate legacy role records'],
 PUT_WORKSPACE_WRITE_OWNER:['固定工作区写入节点','Pin workspace write executor'],
 ACCOUNT_ROLE_DELETE:['删除角色','Delete role'],
 DELETE_ACCOUNT_ROLE:['删除角色','Delete role'],
 ACCOUNT_DIRECT_GRANTS_SAVE:['保存账号直接授权','Save direct account grants'],
 ACCOUNT_MEMBERSHIPS_SAVE:['分配账号角色','Assign account roles'],
 PUT_ACCOUNT_MEMBERSHIPS:['提交账号角色分配','Submit role assignment'],
 ACCOUNT_REVOKE_SESSIONS:['撤销会话','Revoke sessions'],
 ACCOUNT_OIDC_PROFILE:['修改组织登录设置','Change organization sign-in settings'],
 POST_ACCOUNTS:['提交账号操作','Submit account operation'],
 PUT_ACCOUNTS:['修改账号或角色','Update account or role'],
 DELETE_ACCOUNTS:['删除账号或角色','Delete account or role'],
 GET_ACCOUNTS:['查看账号和授权','View accounts and grants'],
 POST_CONNECTION_REGISTRY:['新增连接','Add connection'],
 PUT_CONNECTION_REGISTRY:['修改连接','Edit connection'],
 PUT_CONNECTION_METADATA:['修改连接显示名称','Rename connection'],
 REVOKE_CONNECTION_CREATOR_ACCESS:['撤销连接创建者权限','Revoke connection creator access'],
 GET_CONNECTION_REGISTRY:['读取连接目录','Read connection directory'],
 POST_CONNECTION_TEST:['测试连接','Test connection'],
 POST_CONNECTION_PREFLIGHT:['预检连接','Validate connection'],
 POST_CONNECTION_ARCHIVE:['归档连接','Archive connection'],
 POST_CONNECTION_RESTORE:['恢复已归档连接','Restore archived connection'],
 PUT_CONNECTION_STATUS_ACCESS:['修改连接状态授权','Change connection status grants'],
 PUT_CONNECTION_QUERY_READERS:['修改查询授权','Change query grants'],
 PUT_CONNECTION_QUERY_PROFILE:['保存只读查询档案','Save read-only query profile'],
 DELETE_CONNECTION_QUERY_PROFILE:['撤销只读查询档案','Revoke read-only query profile'],
 GET_CONNECTION_QUERY_CATALOG:['读取可查询对象','Read permitted database objects'],
 GET_CONNECTION_CATALOG:['浏览连接对象','Browse connection objects'],
 LIST_MANAGED_FILES:['查看文件和版本','List managed files and versions'],
 UPLOAD_MANAGED_FILE:['上传文件版本','Upload managed file version'],
 DOWNLOAD_MANAGED_FILE:['下载文件版本','Download managed file version'],
 ARCHIVE_MANAGED_FILE:['归档文件','Archive managed file'],
 EXECUTE_CONNECTION_QUERY:['执行受限查询','Run restricted query'],
 EXECUTE_NATIVE_SQL:['执行工作区 SQL','Run workspace SQL'],
 CANCEL_NATIVE_SQL:['取消 SQL 执行','Cancel SQL execution'],
 PREVIEW_FILTER_WORKSPACE_WRITE:['预览变更筛选','Preview change selection'],
 PROPOSE_WORKSPACE_WRITE:['提交变更','Submit change'],
 APPROVE_WORKSPACE_WRITE:['批准变更','Approve change'],
 REJECT_WORKSPACE_WRITE:['拒绝变更','Reject change'],
 CANCEL_WORKSPACE_WRITE:['撤回变更','Withdraw change'],
 EXECUTE_WORKSPACE_WRITE:['执行变更','Execute change'],
 EXECUTE_DIRECT_WORKSPACE_WRITE:['直接执行 SQL 变更','Execute SQL change directly'],
 PROPOSE_DDL_WORKSPACE_WRITE:['提交结构变更','Submit schema change'],
 APPROVE_DDL_WORKSPACE_WRITE:['批准结构变更','Approve schema change'],
 REJECT_DDL_WORKSPACE_WRITE:['拒绝结构变更','Reject schema change'],
 CANCEL_DDL_WORKSPACE_WRITE:['撤回结构变更','Withdraw schema change'],
 EXECUTE_DDL_WORKSPACE_WRITE:['执行工作区 DDL','Run workspace DDL'],
 POST_TASKS:['创建同步任务','Create synchronization task'],
 POST_REFERENCE_TASK_CREATE:['创建绑定连接的任务','Create task with saved connections'],
 POST_DELEGATED_TASK_CREATE:['创建受委派的同步任务','Create delegated sync task'],
 REVOKE_TASK_CREATOR_ACCESS:['撤销任务创建者权限','Revoke task creator access'],
 GET_TASKS:['读取任务列表','Read task list'],
 GET_TASK_READ:['查看任务','View task'],
 GET_CONFIGURATION:['查看任务配置','View task configuration'],
 CONFIGURATION:['查看任务配置','View task configuration'],
 CONFIG_PREVIEW:['预检任务配置','Validate task configuration'],
 CONFIG_UPDATE:['保存任务新版本','Save task configuration revision'],
 RESTORE:['恢复任务配置版本','Restore task configuration revision'],
 EXPORT_TASK_CONFIGURATION:['导出任务配置','Export task configuration'],
 ROUTE_CUTOVER:['调整表路由','Change table routing'],
 TARGET_ADDITION:['新增任务目标','Add task destination'],
 POST_TASK_ACTION:['提交任务操作','Submit task operation'],
 START:['启动任务','Start task'],
 STOP:['停止 Worker','Stop worker'],
 PAUSE:['暂停任务','Pause task'],
 RESUME:['修复后恢复任务','Resume task after repair'],
 RESUME_TARGET:['恢复目标同步','Resume destination synchronization'],
 CHECK:['检查任务连接与对象','Check task connections and objects'],
 ARCHIVE_TASK:['归档任务','Archive task'],
 RESTORE_ARCHIVED_TASK:['恢复已归档任务','Restore archived task'],
 DELETE_ARCHIVED_TASK:['删除已归档任务','Delete archived task'],
 VALIDATE:['校验数据','Validate data'],
 VALIDATION_REPORT:['查看校验报告','Read validation report'],
 REPAIR_PLAN:['生成修复方案','Create repair plan'],
 REPAIR_EXECUTE:['执行数据修复','Run data repair'],
 CAPTURE_EXCLUDE:['确认采集缺口并继续','Accept capture gap and continue'],
 GET_NODE_RUNTIME_SETTINGS:['读取节点运行设置','Read node runtime settings'],
 POST_NODE_RUNTIME_SETTINGS:['预检节点运行设置','Validate node runtime settings'],
 PUT_NODE_RUNTIME_SETTINGS:['保存节点运行设置','Save node runtime settings'],
 NODE_RUNTIME_SETTINGS:['保存节点运行设置','Save node runtime settings'],
 GET_RATIS_NODE_SETTINGS:['读取节点运行设置','Read node runtime settings'],
 POST_RATIS_NODE_SETTINGS:['预检节点运行设置','Validate node runtime settings'],
 PUT_RATIS_NODE_SETTINGS:['发布节点运行设置','Publish node runtime settings'],
 RATIS_NODE_SETTINGS:['发布节点运行设置','Publish node runtime settings'],
 GET_NODES:['查看节点目录','Read node directory'],
 READ_DIAGNOSTIC_LOGS:['查看诊断日志','Read diagnostics'],
 PRUNE_DIAGNOSTIC_LOGS:['清理历史诊断日志','Prune historical diagnostics'],
 GET_AUDIT_READ:['查看安全审计','Read security audit'],
 GET_AUDIT_SQL_DETAIL:['查看原始 SQL 与结果','View original SQL and results'],
 GET_AUDIT_EXPORT:['导出审计链','Export audit chain'],
 GET_CLUSTER_AUDIT:['查看集群安全审计','Read cluster security audit'],
 GET_CLUSTER_AUDIT_EXPORT:['导出集群审计链','Export cluster audit chain']
};
// Stored audits can still refer to role operations from older directory formats.
for(const kind of ['WORKSPACE','TASK']){
 operations['ACCOUNT_'+kind+'_ROLE_SAVE']=operations.ACCOUNT_ROLE_SAVE;
 operations['ACCOUNT_'+kind+'_ROLE_DELETE']=operations.ACCOUNT_ROLE_DELETE;
 operations['PUT_'+kind+'_ROLE']=operations.PUT_ACCOUNT_ROLE;
 operations['DELETE_'+kind+'_ROLE']=operations.DELETE_ACCOUNT_ROLE;
}

bridge.register(
 Object.fromEntries(Object.entries(operations).map(([code,labels])=>['auditOp_'+code,labels[0]])),
 Object.fromEntries(Object.entries(operations).map(([code,labels])=>['auditOp_'+code,labels[1]]))
);

function operationLabel(event){
 const action=event.action||'';
 const prefix='POST_TASK_ACTION_';
 const code=action.startsWith(prefix)?action.slice(prefix.length):action;
 return Object.hasOwn(operations,code)?t('auditOp_'+code):code||t('auditUnknownOperation');
}

function subject(event){
 if(event.taskId)return ['TASK',event.taskId];
 if(!event.subjectId)return null;
 const action=event.action||'';
 if(action==='GET_AUDIT_SQL_DETAIL')return ['AUDIT_EVENT',event.subjectId];
 if(action.includes('WORKSPACE_ROLE')||action.includes('TASK_ROLE'))return ['ROLE',event.subjectId];
 if(action.includes('ACCOUNT')||action.endsWith('CONNECTION_STATUS_ACCESS'))return ['ACCOUNT',event.subjectId];
 if(action.includes('NODE_SETTINGS')||action.includes('NODE_RUNTIME_SETTINGS')||action.endsWith('DIAGNOSTIC_LOGS'))return ['NODE',event.subjectId];
 if(action.includes('CONNECTION')||action.includes('NATIVE_SQL')||action.includes('WORKSPACE_WRITE'))
  return ['CONNECTION',event.subjectId];
 return ['OTHER',event.subjectId];
}

const workspaceDecisions = {
 WORKSPACE_WRITE_PROPOSED: 'PROPOSED', WORKSPACE_WRITE_APPROVED: 'APPROVED',
 WORKSPACE_WRITE_REJECTED: 'REJECTED', WORKSPACE_WRITE_CANCELLED: 'CANCELLED'
};

function outcome(event){
 if(event.kind==='HTTP_BEGIN')return ['auditRequestStarted',''];
 if(event.httpStatus>=500)return ['auditHttpFailed','bad'];
 if(event.httpStatus>=400)return ['auditHttpDenied','bad'];
 if(event.httpStatus===202)return ['auditHttpAccepted','warn'];
 if(event.httpStatus>=200&&event.httpStatus<400)
  return [event.action?.startsWith('GET_')?'auditHttpRead':'auditHttpComplete','good'];
 const status=event.sql?.outcome||(event.kind==='WORKSPACE_WRITE_FINISHED'&&workspaceDecisions[event.code])||event.status;
 if(!status)return [null,''];
 const signal=['FAILED','REJECTED','ROLLED_BACK'].includes(status)?'bad'
  :['OUTCOME_UNKNOWN','PROPOSED'].includes(status)?'warn':['SUCCEEDED','COMMITTED','APPROVED','APPLIED','READ'].includes(status)?'good':'';
 return ['auditStatus_'+status,signal];
}

function eventKey(event){
 return event.id||String(event.sequence);
}

bridge.register({
 auditActorName:'操作时的名称',auditCurrentName:'当前目录名称',auditFilterAccount:'按此账号筛选',
 auditAuthorization:'授权变更',auditAuthorizationRole:'角色授权',auditAuthorizationDirect:'直接授权',auditAuthorizationAccount:'账号与角色',
 auditTenantPermissions:'自定义角色权限',auditTenant:'租户',auditTenantStatus:'准入状态',auditTenantLogin:'登录方式',auditTenantRoles:'成员和角色',
 auditAdded:'新增',auditRemoved:'移除',auditGrantCount:'权限项',auditScopeALL:'全部',auditScopeNONE:'无授权',auditScopeSELECTED:'指定资源',
 auditSystemRole:'系统角色',auditAccountEnabled:'允许登录',auditTaskScope:'任务范围',auditNodeScope:'节点范围',
 auditRoleMembers:'角色成员',auditAccountRoles:'账号角色',auditAuthorizationMore:'部分权限仅列出名称',
 auditYes:'是',auditNo:'否'
},{
 auditActorName:'Name at event time',auditCurrentName:'Current directory name',auditFilterAccount:'Filter by this account',
 auditAuthorization:'Authorization change',auditAuthorizationRole:'Role grants',auditAuthorizationDirect:'Direct grants',auditAuthorizationAccount:'Account and roles',
 auditTenantPermissions:'Custom role permissions',auditTenant:'Tenant',auditTenantStatus:'Admission status',auditTenantLogin:'Sign-in methods',auditTenantRoles:'Members and roles',
 auditAdded:'Added',auditRemoved:'Removed',auditGrantCount:'Permissions',auditScopeALL:'All',auditScopeNONE:'No grant',auditScopeSELECTED:'Selected resources',
 auditSystemRole:'System role',auditAccountEnabled:'Sign-in allowed',auditTaskScope:'Task scope',auditNodeScope:'Node scope',
 auditRoleMembers:'Role members',auditAccountRoles:'Account roles',auditAuthorizationMore:'Some permissions are listed by name only',
 auditYes:'Yes',auditNo:'No'
});

function sampleLabel(sample){
 if(!sample)return '';
 const values=sample.ids?.join(', ')||'';
 return sample.count>(sample.ids?.length??0)?values+' ('+sample.count+')':values||String(sample.count);
}

function authorizationValue(value){
 if(Array.isArray(value))return value.map(authorizationValue).join(', ');
 if(value==null)return '—';
 if(typeof value==='boolean')return t(value?'auditYes':'auditNo');
 if(typeof value==='string')return labeled('ROLE_'+value,value);
 const label=labeled('auditScope'+value.scope,value.scope);
 return value.resources?label+' · '+sampleLabel(value.resources):label;
}

function authorizationDetails(change){
 const details=node('section','');
 details.append(node('h4',t('auditAuthorization')));
 const sources={SYSTEM_ROLE:'auditSystemRole',TENANT:'auditTenant',ACCOUNT:'auditAuthorizationAccount',DIRECT:'auditAuthorizationDirect',ROLE:'auditAuthorizationRole'};
 const summary=labeled(sources[change.source],change.source);
 details.append(node('p',summary+(change.tenantId?' · '+change.tenantId:'')+(change.roleName?' · '+change.roleName:'')));
 const lines=node('ul','');
 for(const [field,label] of [['tenantStatus','auditTenantStatus'],['loginMethods','auditTenantLogin'],['systemRole','auditSystemRole'],['systemRoles','auditSystemRole'],['enabled','auditAccountEnabled'],['taskScope','auditTaskScope'],['nodeScope','auditNodeScope']]){
  if(change[field])lines.append(node('li',t(label)+' · '+authorizationValue(change[field].before)+' → '+authorizationValue(change[field].after)));
 }
 for(const [field,label] of [['tenantPermissions','auditTenantPermissions'],['tenantRoles','auditTenantRoles'],['roles','auditAccountRoles'],['members','auditRoleMembers']]){
  if(!change[field])continue;
  const descriptions=['added','removed'].filter(key=>change[field][key]?.count)
   .map(key=>t(key==='added'?'auditAdded':'auditRemoved')+' '+sampleLabel(change[field][key]));
  lines.append(node('li',t(label)+' · '+descriptions.join(' · ')));
 }
 if(change.permissions?.length)lines.append(node('li',t('auditGrantCount')+' · '+change.permissions.join(', ')));
 for(const [permission,scope] of Object.entries(change.grantScopes??{})){
  lines.append(node('li',permission+' · '+authorizationValue(scope.before)+' → '+authorizationValue(scope.after)));
 }
 if(lines.childElementCount)details.append(lines);
 if(change.permissions?.length>Object.keys(change.grantScopes??{}).length)details.append(note(t('auditAuthorizationMore')));
 return details;
}

function filterAccount(id){
 if(!state||state.busy)return;
 $('audit-filters').elements.namedItem('actor').value=id;
 $('audit-filters').elements.namedItem('actorName').value='';
 $('audit-filter-panel').open=true;
 const filters={...state.filters,actor:id};
 delete filters.actorName;
 state.filters=filters;
 state.page=null;
 load();
}

function technicalDetails(event,expanded){
 const details=node('details','');details.className='audit-event-details';
 details.dataset.eventKey=eventKey(event);
 details.open=expanded;
 details.append(node('summary',t('auditDetails')));
 const fields=node('dl','');fields.className='audit-event-fields';
 const values=[
  ['auditEventNumber',event.sequence],['auditEventCode',event.kind],['auditOperationCode',event.action],
  ['auditResultCode',event.code||event.status],['auditHttpCode',event.httpStatus],
  ['auditEventNode',event.originNodeId||event.nodeId],['auditPeer',event.peer],
  ['auditWorkspaceTable',event.workspaceTable],['auditWorkspacePlannedRows',event.workspacePlannedRows],
  ['auditCorrelation',event.correlation||event.id],['auditRequestFingerprint',event.clientRequestHash]
 ];
 for(const [label,value] of values){
  if(value==null||value==='')continue;
  const field=node('dd','');field.append(node('code',value));fields.append(node('dt',t(label)),field);
 }
 details.append(fields);
 if(event.authorizationChange)details.append(authorizationDetails(event.authorizationChange));
 return details;
}

function auditRow(event,formatDate,expandSql,expandTechnical,expandStatement){
 const row=node('tr',''),when=node('td',''),time=node('time','');
 const at=new Date(event.at);
 time.dateTime=event.at||'';time.title=event.at||'';
 time.textContent=Number.isNaN(at.getTime())?(event.at||'—'):formatDate.format(at);
 when.append(time);
 const who=node('td',event.actorDisplayName||event.actorId||t('auditNoActor'));
 if(event.actorId&&event.actorNameSource==='CURRENT_DIRECTORY')who.append(note(t('auditCurrentName')));
 if(event.actorId&&state.filters.actorName){
  const filter=node('button',event.actorId);filter.type='button';filter.title=t('auditFilterAccount');
  filter.onclick=()=>filterAccount(event.actorId);who.append(filter);
 }else if(event.actorDisplayName&&event.actorId&&event.actorDisplayName!==event.actorId)who.append(note(event.actorId));
 if(event.actorRole)who.append(note(labeled('ROLE_'+event.actorRole,event.actorRole)));
 const operation=node('td',operationLabel(event));
 const selected=subject(event),target=node('td',selected?.[1]||'—');
 if(selected)target.append(note(labeled('auditSubject_'+selected[0],t('auditSubject_OTHER'))));
 const [resultCode,signal]=outcome(event),result=node('td','');
 if(resultCode){
  const badge=node('span',labeled(resultCode,event.sql?.outcome||event.status||t('auditHttpComplete')));
  badge.className='badge'+(signal?' '+signal:'');result.append(badge);
 }
 if(event.sql){
  const original=sqlDetailButton(event);
  if(original)result.append(original);
  const execution=sqlDetails(event.sql,expandSql,expandStatement);
  execution.dataset.sqlEventKey=eventKey(event);
  result.append(execution);
 }
 if(event.kind==='WORKSPACE_WRITE_FINISHED' && event.subjectId && event.correlation
    && (workspaceDecisions[event.code] || event.action?.startsWith('EXECUTE_'))
    && window.RivomeshWorkspaceWrites?.canReview()){
  const review=node('button',t(event.action==='EXECUTE_DIRECT_WORKSPACE_WRITE'?'writingViewResult':'writingReviewRequest'));
  review.type='button';
  review.setAttribute('aria-haspopup','dialog');
  review.onclick=()=>window.RivomeshWorkspaceWrites.openIntent(
   {id:event.subjectId,name:selected?.[1]||event.subjectId},event.correlation);
  result.append(review);
 }
 if(event.authorizationChange)result.append(note(t('auditAuthorization')));
 result.append(technicalDetails(event,expandTechnical));
 row.append(when,who,operation,target,result);
 return row;
}

function labeled(key,fallback){
 const label=t(key);
 return label===key?fallback:label;
}

function note(value){
 const element=node('small',value);element.className='audit-event-note';return element;
}

function redactedSql(statement){
 const details=node('details','');
 details.append(node('summary',t('auditSql')),node('pre',statement));
 return details;
}

function sqlDetails(sql,expanded,statementExpanded){
 const details=node('details','');
 details.open=expanded;
 details.append(node('summary',t('auditExecutionSummary')));
 const lines=[sql.executor,sql.role,sql.database?t('auditSqlDatabase')+' · '+sql.database:null,sql.outcome?labeled('auditStatus_'+sql.outcome,sql.outcome):null,sql.elapsedMillis==null?null:sql.elapsedMillis+' ms',
  sql.returnedRows==null?null:t('auditSqlReturned')+' · '+sql.returnedRows,
  sql.affectedRows==null?null:t('auditSqlAffected')+' · '+sql.affectedRows,
  sql.truncated?t('auditSqlTruncated'):null,sql.sqlState?'SQLSTATE '+sql.sqlState:null];
 details.append(node('p',lines.filter(Boolean).join(' · ')));
 if(sql.statement){
  const statement=redactedSql(sql.statement);
  statement.open=statementExpanded;
  details.append(statement);
 }
 return details;
}

function canReadSqlDetail(){
 return bridge.session()?.tenantChoices ? bridge.tenantAdministrator() : bridge.can('AUDIT_DETAIL_READ');
}
function sqlDetailButton(event){
 const proposal=event.action==='PROPOSE_WORKSPACE_WRITE'&&event.sql.outcome==='PROPOSED';
 const execution=event.sql.elapsedMillis!=null
  && ['EXECUTE_NATIVE_SQL','EXECUTE_CONNECTION_QUERY','EXECUTE_WORKSPACE_WRITE','EXECUTE_DIRECT_WORKSPACE_WRITE','EXECUTE_DDL_WORKSPACE_WRITE'].includes(event.action);
 if(!canReadSqlDetail()||!/^[a-f0-9-]{36}$/.test(event.id||'')||!event.sql.statement||!(proposal||execution))return null;
 const shared=state?.scope==='cluster';
 if(shared&&(!event.originNodeId||!Number.isSafeInteger(event.sequence)||event.sequence<1))return null;
 const locator=shared?event.sequence:Number.isSafeInteger(event.detailSequence)&&event.detailSequence>0
  ?'shared-'+event.detailSequence:event.id;
 const button=node('button',t(proposal?'auditOriginalStatement':'auditOriginalSql'));
 button.type='button';button.className='audit-original-sql';button.id='audit-sql-'+locator;
 button.onclick=()=>readSqlDetail(event,auditPath()+'/sql-details/'+locator);
 return button;
}

function closeSqlDetail(){
 const dialog=sqlDetailDialog;
 if(!dialog)return;
 sqlDetailDialog=null;
 dialog.close();
 dialog.remove();
}

function renderSqlResult(result){
 if(result.affectedRows!=null)return node('p',t('auditSqlAffected')+' · '+result.affectedRows);
 const block=node('div','');block.className='audit-sql-preview';
 if(!result.rows.length){block.append(node('p',t('auditNoSqlRows')));return block;}
 const table=node('table',''),head=node('thead',''),header=node('tr',''),body=node('tbody','');
 for(const label of result.columns){
  const cell=node('th',label);cell.scope='col';header.append(cell);
 }
 head.append(header);table.append(head,body);
 for(const values of result.rows){
  const row=node('tr','');
  for(const value of values)row.append(node('td',value ?? t('auditNull')));
  body.append(row);
 }
 block.append(table);
 return block;
}

function renderWriteResult(body,write){
 const outcome=labeled('auditStatus_'+write.outcome,write.outcome);
 const status=[outcome,write.code,!write.failure&&write.sqlState?'SQLSTATE '+write.sqlState:null].filter(Boolean);
 body.append(node('p',t('auditTransactionOutcome')+' · '+status.join(' · ')));
 if(write.failure)window.RivomeshWorkspaceWrites?.renderSqlFailure(body,write.failure);
 if(write.statementAffectedRows!=null)
  body.append(node('p',t('auditStatementRows')+' · '+write.statementAffectedRows));
 if(write.parameters.length){
  body.append(node('h3',t('auditSqlParameters')),renderSqlResult({
   columns:['auditParameterIndex','auditParameterType','auditParameterValue'].map(t),
   rows:write.parameters.map((parameter,index)=>[index+1,parameter.type,parameter.value])
  }));
 }
}

async function readSqlDetail(event,path){
 if(!state||!canReadSqlDetail())return;
 closeSqlDetail();
 const ticket=state.generation,dialog=node('dialog',''),heading=node('h2',t(event.action==='PROPOSE_WORKSPACE_WRITE'?'auditOriginalStatement':'auditOriginalSql'));
 heading.id='audit-original-sql-title';dialog.setAttribute('aria-labelledby',heading.id);
 dialog.className='audit-sql-detail-dialog';
 const button=node('button',t('auditCloseSqlDetail')),body=node('div',t('loading'));
 bridge.layoutDialog(dialog,heading,button,[body]);
 button.onclick=closeSqlDetail;
 dialog.addEventListener('close',()=>{
  if(sqlDetailDialog===dialog)sqlDetailDialog=null;
  dialog.remove();
 },{once:true});
 document.body.append(dialog);
 sqlDetailDialog=dialog;
 bridge.showManagedDialog(dialog);
 try{
  const detail=await bridge.resourceApi(path);
  if(!current(ticket)||!canReadSqlDetail()||sqlDetailDialog!==dialog)return;
  body.replaceChildren();
  if(detail.statement)body.append(node('h3',t(detail.write?'auditExecutedStatement':'auditOriginalStatement')),node('pre',detail.statement));
  if(detail.write)renderWriteResult(body,detail.write);
  for(const [index, statement] of (detail.batchStatements??[]).entries()){
   const row=node('details','');
   row.append(node('summary',t('auditExecutedStatement')+' · '+(index+1)),node('pre',statement.sql));
   renderWriteResult(row,{...detail.write,statementAffectedRows:statement.affectedRows,
    sqlState:statement.sqlState,parameters:statement.parameters,failure:null});
   body.append(row);
  }
  if(detail.results.some(result=>result.affectedRows==null))body.append(node('h3',t('auditReadPreview')));
  for(const result of detail.results)body.append(renderSqlResult(result));
  if(detail.previewLimited||detail.moreResults)body.append(note(t('auditPreviewLimited')));
 }catch(error){
  if(current(ticket)&&sqlDetailDialog===dialog){
   body.textContent=error.code?.startsWith('AUDIT_SQL_')?labeled(error.code,error.message):error.message;
   body.setAttribute('role','status');
   if(error.code==='AUDIT_SQL_DETAIL_NOT_FOUND'&&event.sql.statement)body.append(redactedSql(event.sql.statement));
  }
 }
}
function render(){
 if(!canReadSqlDetail())closeSqlDetail();
 $('audit-nav').disabled=!bridge.canReadAudit();if(!bridge.canReadAudit()&&state){bridge.openPage('tasks');return;}
 const platform=Boolean(bridge.session()?.platformOnly && !bridge.session()?.tenantChoices);
 const help=platform?'auditPlatformHelp':scoped()?'auditScopedHelp':'auditHelp';
 document.querySelectorAll('[data-audit-i18n]').forEach(element=>element.textContent=t(element.dataset.auditI18n==='auditHelp'?help:element.dataset.auditI18n));
 for(const key of ['task','connection']){
  const field=$('audit-filters').elements.namedItem(key);
  field.closest('label').classList.toggle('hidden',platform);
  field.disabled=platform;
 }
 const page=state?.page,busy=Boolean(state?.busy);$('audit-reload').disabled=busy||!state;$('audit-export').disabled=busy||!page?.events.length;$('audit-next').disabled=busy||page?.next==null;
 const onlySql=state?.mode==='SQL_EXECUTION',changes=state?.mode==='WORKSPACE_CHANGE',allEvents=state?.mode==='ALL';
 $('audit-sql-only').setAttribute('aria-pressed',String(onlySql));
 $('audit-sql-only').classList.toggle('primary',onlySql);
 $('audit-sql-only').disabled=busy||!state;
 $('audit-workspace-changes').setAttribute('aria-pressed',String(changes));
 $('audit-workspace-changes').classList.toggle('primary',changes);
 $('audit-workspace-changes').disabled=busy||!state;
 $('audit-all-events').setAttribute('aria-pressed',String(allEvents));
 $('audit-all-events').classList.toggle('primary',allEvents);
 $('audit-all-events').disabled=busy||!state;
 $('audit-next').textContent=t(page?.next!=null&&!page.events.length?'auditContinueScan':'auditNext');
 $('audit-scope-row').classList.toggle('hidden',!bridge.session()?.ratisTaskCommands);$('audit-scope').disabled=busy||!state;
 if(state)$('audit-scope').value=state.scope;
 for(const id of ['audit-sql-only','audit-workspace-changes'])$(id).classList.toggle('hidden',platform);
 $('audit-chain-export').classList.toggle('hidden',scoped());
 $('audit-chain-export').disabled=scoped()||busy||!page||page.through<=page.after;
 const refined=Boolean(state&&Object.keys(state.filters).length)||onlySql||changes;
 $('audit-export').textContent=t(refined?'auditFilteredExport':'auditExport');
 $('audit-window').textContent=page?t('auditPageCount')+' · '+page.events.length+' / '+t(refined?'auditFilteredWindow':allEvents?'auditWindow':'auditOperations')
  +(scoped()?'':' · #'+page.after+' → #'+page.through)+(page.retentionAdvanced?' · '+t('auditRetentionAdvanced'):''):'';
 renderEvents(page,onlySql);
}

function renderEvents(page,onlySql){
 const locale=document.documentElement.lang,detailAllowed=canReadSqlDetail();
 if(renderedEvents && renderedEvents.page===page && renderedEvents.locale===locale && renderedEvents.scope===state?.scope
    && renderedEvents.onlySql===onlySql && renderedEvents.detailAllowed===detailAllowed)return;
 const root=$('audit-events');
 const sameScope=renderedEvents?.scope===state?.scope;
 const open=new Set(sameScope?[...root.querySelectorAll('.audit-event-details[open]')].map(details=>details.dataset.eventKey):[]);
 const sqlOpen=new Map(sameScope?[...root.querySelectorAll('[data-sql-event-key]')].map(details=>
  [details.dataset.sqlEventKey,{summary:details.open,statement:details.querySelector('details')?.open===true}]):[]);
 renderedEvents={page,locale,scope:state?.scope,onlySql,detailAllowed};
 root.replaceChildren();
 if(!page)return;
 if(!page.events.length){
  root.append(node('p',t(page.next!=null?(onlySql?'auditSqlMore':'auditMoreEvents'):(onlySql?'auditSqlEmpty':'auditNoEvents')),'callout'));
  return;
 }
 const table=node('table',''),head=node('tr','');
 for(const label of ['auditSequence','auditActor','auditAction','auditTask','auditResult'])head.append(node('th',t(label)));
 const thead=node('thead',''),body=node('tbody','');
 const formatDate=new Intl.DateTimeFormat(locale,{dateStyle:'short',timeStyle:'medium'});
 thead.append(head);
 for(const event of page.events){
  const key=eventKey(event),sql=sqlOpen.get(key);
  body.append(auditRow(event,formatDate,sql?.summary??onlySql,open.has(key),sql?.statement??false));
 }
 table.append(thead,body);root.append(table);
}
function activeFilters(){
 return state.mode==='ALL'?state.filters:{type:state.mode,...state.filters};
}
async function load(next=false){
 if(!state||state.busy||!bridge.canReadAudit())return;const ticket=state.generation,previous=state.page;
 state.busy=true;$('audit-error').textContent='';render();
 try{
  const query=new URLSearchParams(activeFilters());
  query.set('order','desc');
  if(next)query.set('before',previous.next);
  query.set('limit','100');
  const page=await bridge.resourceApi(auditPath()+'?'+query);
  if(!current(ticket))return;
  state.page=page;state.query=query.toString();
 }
 catch(error){if(current(ticket))$('audit-error').textContent=error.message;}
 finally{if(current(ticket)){state.busy=false;render();}}
}
function close(){closeSqlDetail();generation++;state=null;renderedEvents=null;$('audit-filters').reset();$('audit-filter-panel').open=false;$('audit-events').replaceChildren();$('audit-window').textContent='';$('audit-error').textContent='';}
async function open(){
 if(!bridge.canReadAudit())return;
 bridge.openPage('audit');
 if(state)return;
 state={generation:++generation,page:null,busy:false,scope:bridge.session()?.ratisTaskCommands?'cluster':'local',mode:'OPERATION',filters:{}};
 await load();
}
function downloadAudit(data,filename){
 const blob=new Blob([JSON.stringify(data,null,2)+'\n'],{type:'application/json'});
 const url=URL.createObjectURL(blob),link=node('a','');
 link.href=url;link.download=filename;link.click();setTimeout(()=>URL.revokeObjectURL(url),0);
}
async function exportPage(){
 if(!state||state.busy||!state.page||!bridge.canReadAudit())return;
 const {storeId,through,events}=state.page;
 if(scoped()){
  const ticket=state.generation;
  state.busy=true;$('audit-error').textContent='';render();
  try{
   const exported=await bridge.resourceApi(auditPath()+'/export?'+state.query);
   if(!current(ticket))return;
   if(exported.events.length!==events.length||events.some((event,i)=>event.id!==exported.events[i].id))
    throw new Error(t('AUDIT_HISTORY_CHANGED'));
  }catch(error){if(current(ticket))$('audit-error').textContent=error.message;return;}
  finally{if(current(ticket)){state.busy=false;render();}}
 }
 downloadAudit({storeId,snapshotThrough:through,order:'EVENT_TIME_DESC',filters:activeFilters(),events},
  'rivomesh-audit-page-'+(events[0]?.sequence??through??events[0]?.id)+'.json');
}
async function exportChain(){
 if(scoped())return;
 if(!state||state.busy||!state.page||!bridge.canReadAudit())return;
 const {after,through,storeId}=state.page,ticket=state.generation;
 state.busy=true;$('audit-error').textContent='';render();
 try{
  const start=Math.max(after,through-100);
  const exported=await bridge.api(auditPath()+'/export?after='+start+'&through='+through+'&limit=100');
  if(!current(ticket))return;
  if(exported.storeId!==storeId||exported.after!==start||exported.through!==through)throw new Error(t('AUDIT_HISTORY_CHANGED'));
  downloadAudit(exported,'rivomesh-audit-chain-'+through+'.json');
 }catch(error){if(current(ticket))$('audit-error').textContent=error.message;}
 finally{if(current(ticket)){state.busy=false;render();}}
}
$('audit-nav').onclick=open;$('audit-reload').onclick=()=>load();$('audit-next').onclick=()=>load(true);$('audit-export').onclick=exportPage;
$('audit-chain-export').onclick=exportChain;
function toggleMode(mode){
 if(!state||state.busy)return;
 state.mode=state.mode===mode?'OPERATION':mode;
 state.page=null;
 load();
}
$('audit-sql-only').onclick=()=>toggleMode('SQL_EXECUTION');
$('audit-workspace-changes').onclick=()=>toggleMode('WORKSPACE_CHANGE');
$('audit-all-events').onclick=()=>toggleMode('ALL');
$('audit-scope').onchange=()=>{if(!state||state.busy)return;state={generation:++generation,page:null,busy:false,scope:$('audit-scope').value,mode:state.mode,filters:state.filters};load();};
$('audit-filters').onsubmit=event=>{
 event.preventDefault();
 if(!state||state.busy)return;
 const filters={};
 for(const [name,entered] of new FormData(event.currentTarget)){
  const value=entered.trim();
  if(value)filters[name]=name==='from'||name==='to'?new Date(value).toISOString():value;
 }
 state.filters=filters;
 state.page=null;
 load();
};
$('audit-clear-filters').onclick=()=>{
 if(!state||state.busy)return;
 $('audit-filters').reset();
 state.filters={};
 state.page=null;
 load();
};
window.RivomeshAudit={open,close,render,translate:render,refresh:()=>load()};render();
})();
