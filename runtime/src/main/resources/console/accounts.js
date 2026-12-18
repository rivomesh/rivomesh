(()=>{'use strict';
const bridge=window.RivomeshConfiguration,$=id=>document.getElementById(id),t=key=>bridge.t(key);
bridge.register({accountsRatisConfig:'集群使用配置文件中的账号。请在部署时配置 Ratis 共享账号管理。',accountsRatisLocal:'此节点使用本地账号目录。各节点的账号或会话可能不一致，请联系部署管理员核对。',accountsSharedMode:'共享账号与会话权威已启用，所有入口使用同一目录；账号变更会撤销全部共享会话。任务操作范围仍以任务控制档案为准。',accountNodeScope:'可访问节点',accountSelectedNodes:'指定节点',accountAllNodes:'所有当前及未来节点',accountNodeHelp:'指定列表为空时没有节点任务权限。选择所有节点会扩展可访问范围。',accountNoNodes:'没有节点任务权限',ACCOUNT_NODE_SCOPE_INVALID:'节点范围无效：请填写唯一、合法的节点ID，ADMIN不能限制节点。',accountNodes:'节点',accountsTitle:'账号与授权',accountsReload:'刷新账号',accountsNew:'新增账号',accountsConfigMode:'当前使用部署配置。启用界面管理后，持久账号目录成为权限来源，重启不会用旧配置覆盖。',accountsManagedMode:'界面管理已启用。请协调备份控制状态与审计库；丢失全部管理员令牌时使用离线恢复命令。',accountsActivateAck:'我已核对下方账号，并了解启用后由持久目录管理权限。',accountsActivate:'启用界面管理',accountId:'账号标识',accountEnabled:'允许登录',accountScope:'任务范围',accountSelected:'指定任务',accountAll:'所有当前及未来任务',accountScopeHelp:'指定任务列表为空时没有任务权限。ADMIN 必须拥有全局范围。',accountNewToken:'新访问令牌',accountGenerate:'生成随机令牌',accountShowToken:'显示 / 隐藏令牌',accountTokenHelp:'请在提交前保存新令牌；服务端只保存摘要，之后不能取回。轮换会立即使旧令牌失效。',accountTokenSaved:'我已保存新令牌',accountEdit:'编辑角色与范围',accountRotate:'轮换令牌',accountDelete:'删除账号',accountDeleteHelp:'删除后禁止登录并保留审计身份；此 ID 不能重新分配。最后一个可用管理员不能删除。',accountSave:'提交变更',accountDeleted:'已删除',accountDisabled:'已停用',accountEmpty:'尚无账号',accountSaveTokenFirst:'请先保存新令牌并勾选确认。',accountInvalid:'请检查账号、令牌及任务范围。',accountSaved:'账号变更已持久保存。',accountLostResponse:'结果尚未确认，请保留新令牌并使用同一请求重试。若轮换自己的令牌后旧令牌失效，请用已保存的新令牌登录。',ACCOUNTS_REVISION_CHANGED:'账号目录已被其他管理员修改，请刷新后重新核对。',AUTHORIZATION_CHANGED:'权限已变化，请刷新后重试。',ACCOUNT_MANAGEMENT_NOT_ENABLED:'请先核对并启用界面账号管理。',ACCOUNT_LAST_ADMIN:'必须保留至少一个可用的全局管理员。',ACCOUNT_EXISTS:'账号 ID 已使用或保留，不能重新分配。',ACCOUNT_DELETED:'账号已删除，不能重新启用。',ACCOUNT_TOKEN_COLLISION:'此令牌已分配给其他身份，请生成新令牌。',ACCOUNT_TOKEN_INVALID:'新令牌需要至少32个可见ASCII字符。',ACCOUNT_SCOPE_INVALID:'任务范围无效；不能使用通配符或限定ADMIN范围。',ACCOUNT_NOT_FOUND:'账号不存在。',ACCOUNT_LIMIT:'账号目录已达上限（含保留身份）。'},
{accountsRatisConfig:'Cluster accounts are configured at deployment. Configure Ratis shared access for account management.',accountsRatisLocal:'This node uses a local account directory. Accounts and sessions may differ between nodes. Contact the cluster administrator.',accountsSharedMode:'Shared identity/session authority is enabled. Every endpoint uses this directory; account changes revoke all shared sessions. Task routing still follows its control profile.',accountNodeScope:'Accessible nodes',accountSelectedNodes:'Selected nodes',accountAllNodes:'All current and future nodes',accountNodeHelp:'An empty selection grants no node-task access. Selecting all nodes extends access.',accountNoNodes:'No node-task access',ACCOUNT_NODE_SCOPE_INVALID:'Invalid node scope. Use unique valid IDs; ADMIN cannot be node-scoped.',accountNodes:'Nodes',accountsTitle:'Accounts and grants',accountsReload:'Reload accounts',accountsNew:'New account',accountsConfigMode:'Deployment configuration is authoritative. Activation makes the durable directory authoritative; restart will not overwrite it with old configuration.',accountsManagedMode:'Managed accounts are enabled. Coordinate controller/audit backups. If all administrator tokens are lost, use offline access recovery.',accountsActivateAck:'I reviewed these identities and understand that the durable directory will manage access.',accountsActivate:'Enable managed accounts',accountId:'Account ID',accountEnabled:'Allow sign-in',accountScope:'Task scope',accountSelected:'Selected tasks',accountAll:'All current and future tasks',accountScopeHelp:'An empty selected list grants no task access. ADMIN requires global scope.',accountNewToken:'New access token',accountGenerate:'Generate random token',accountShowToken:'Show / hide token',accountTokenHelp:'Save the token before submitting. The server stores only its digest and cannot retrieve it. Rotation immediately revokes the old token.',accountTokenSaved:'I saved the new token',accountEdit:'Edit role and grants',accountRotate:'Rotate token',accountDelete:'Delete account',accountDeleteHelp:'Sign-in is revoked and the audit identity is retained. This ID cannot be reassigned. The last enabled administrator cannot be deleted.',accountSave:'Apply change',accountDeleted:'Deleted',accountDisabled:'Disabled',accountEmpty:'No accounts',accountSaveTokenFirst:'Save the new token and acknowledge it first.',accountInvalid:'Check the account ID, token and task scope.',accountSaved:'Account change durably saved.',accountLostResponse:'Outcome is unconfirmed. Keep the new token and retry the same request. If your own rotation revoked the old token, sign in with the saved new one.',ACCOUNTS_REVISION_CHANGED:'Another administrator changed the directory. Reload and review again.',AUTHORIZATION_CHANGED:'Authorization changed. Refresh and retry.',ACCOUNT_MANAGEMENT_NOT_ENABLED:'Review and enable managed accounts first.',ACCOUNT_LAST_ADMIN:'Keep at least one enabled global administrator.',ACCOUNT_EXISTS:'This ID is used or retained and cannot be reassigned.',ACCOUNT_DELETED:'This identity was deleted and cannot be re-enabled.',ACCOUNT_TOKEN_COLLISION:'This token belongs to another identity. Generate a new one.',ACCOUNT_TOKEN_INVALID:'A new token needs at least32 visible ASCII characters.',ACCOUNT_SCOPE_INVALID:'Invalid scope. Wildcards and scoped ADMIN identities are not allowed.',ACCOUNT_NOT_FOUND:'Account not found.',ACCOUNT_LIMIT:'Account directory limit reached, including retained identities.'});
bridge.register({
 accountExternalBind:'绑定组织身份',accountExternalReplace:'替换组织身份',accountExternalRevoke:'撤销组织身份',
 accountExternalIssuer:'签发方（issuer）',accountExternalSubject:'主体标识（sub）',accountExternalDigest:'主体摘要（SHA-256）',
 accountExternalBindHelp:'填写所属协议验证后的用户标识，区分大小写。OIDC 和 JWT 使用 sub，OAuth 2.0 及签名 TokenBased 使用 userId，CAS 使用 cas:user，SAML 使用 NameID。提交后需重新登录。',
 accountExternalRevokeHelp:'撤销后不能用这个组织身份登录。本地令牌仍可使用，现有共享会话会失效。',
 accountExternalSubjectInvalid:'请填写 1 至 255 个可见 ASCII 字符。',
 accountExternalLostResponse:'结果尚未确认。仍在登录时可以原样重试。会话失效后，请重新登录并核对账号目录。',
 ACCOUNT_EXTERNAL_IDENTITY_CONFLICT:'该组织身份已绑定到其他账号。',ACCOUNT_EXTERNAL_ISSUER_UNTRUSTED:'当前入口的签发方配置已变化。请刷新账号后重试。',
 ACCOUNT_EXTERNAL_IDENTITY_INVALID:'组织身份格式无效。'
},{
 accountExternalBind:'Bind organization identity',accountExternalReplace:'Replace organization identity',accountExternalRevoke:'Revoke organization identity',
 accountExternalIssuer:'Issuer',accountExternalSubject:'Subject identifier (sub)',accountExternalDigest:'Subject digest (SHA-256)',
 accountExternalBindHelp:'Enter the case-sensitive verified identity. Use sub for OIDC and JWT, userId for OAuth 2.0 and signed TokenBased, cas:user for CAS, or NameID for SAML. Applying the change requires signing in again.',
 accountExternalRevokeHelp:'Revocation blocks sign-in with this organization identity. Local tokens stay valid and existing shared sessions expire.',
 accountExternalSubjectInvalid:'Enter 1 to 255 visible ASCII characters.',
 accountExternalLostResponse:'The outcome is unconfirmed. Retry unchanged while signed in. If your session expires, sign in and check the directory.',
 ACCOUNT_EXTERNAL_IDENTITY_CONFLICT:'This organization identity is already bound to another account.',ACCOUNT_EXTERNAL_ISSUER_UNTRUSTED:'This entry’s configured issuer changed. Reload the directory and review the binding.',
 ACCOUNT_EXTERNAL_IDENTITY_INVALID:'Invalid organization identity format.'
});
bridge.register({accountSetPassword:'设置密码',accountNewPassword:'新密码'},
 {accountSetPassword:'Set password',accountNewPassword:'New password'});
bridge.register({accountMembershipMode:'可为普通账号管理获授权的只读角色成员。',accountMembershipGrant:'账号与授权 · 管理只读角色成员'},
 {accountMembershipMode:'Manage members of the read-only roles assigned to you.',accountMembershipGrant:'Accounts and grants · Manage read-only role membership'});
bridge.register({
 accountOrganizationRecover:'恢复组织登录',
 accountOrganizationRecoveryRecord:'原账号记录',
 accountOrganizationRecoveryHelp:'该身份下次通过组织登录后将登记为零权限成员。原账号及其审计记录会保留。',
 accountOrganizationRecoveryConfirm:'确认恢复',
 accountOrganizationRecoverySaved:'已允许此组织身份重新登记。请让该用户重新发起组织登录。',
 accountOrganizationBound:'组织身份已绑定',
 accountOrganizationUnbound:'组织身份未绑定，可由管理员重新绑定。',
 accountOrganizationDisabled:'组织登录已停用。',
 accountOrganizationRecoveryReady:'这条记录支持直接确认恢复组织登录。',
 accountOrganizationRecoveryNeedsProvider:'这条记录支持恢复。启用组织登录和首登登记后可恢复。',
 accountOrganizationNoRecovery:'这条记录当前没有可确认的组织身份恢复项。',
 ACCOUNT_ORGANIZATION_RECOVERY_UNAVAILABLE:'请先启用组织登录和首次登录登记。',
 ACCOUNT_ORGANIZATION_RECOVERY_CONFIRMATION_REQUIRED:'请确认允许此身份重新登记。',
 ACCOUNT_ORGANIZATION_LOGIN_NOT_REVOKED:'无法从这条记录恢复组织登录。请刷新账号列表确认状态。'
},{
 accountOrganizationRecover:'Restore organization sign-in',
 accountOrganizationRecoveryRecord:'Original account record',
 accountOrganizationRecoveryHelp:'After its next successful organization sign-in, this identity will enroll as a member with no permissions. The original account and audit records are retained.',
 accountOrganizationRecoveryConfirm:'Confirm recovery',
 accountOrganizationRecoverySaved:'This organization identity can enroll again. Ask the user to start a new organization sign-in.',
 accountOrganizationBound:'Organization identity bound',
 accountOrganizationUnbound:'An administrator can bind an organization identity to this account.',
 accountOrganizationDisabled:'Organization sign-in is disabled.',
 accountOrganizationRecoveryReady:'You can confirm recovery for this organization sign-in record.',
 accountOrganizationRecoveryNeedsProvider:'Enable organization sign-in and first sign-in enrollment to restore this record.',
 accountOrganizationNoRecovery:'This record currently has no organization identity ready for recovery.',
 ACCOUNT_ORGANIZATION_RECOVERY_UNAVAILABLE:'Enable organization sign-in and first sign-in enrollment first.',
 ACCOUNT_ORGANIZATION_RECOVERY_CONFIRMATION_REQUIRED:'Confirm that this identity may enroll again.',
 ACCOUNT_ORGANIZATION_LOGIN_NOT_REVOKED:'Organization sign-in cannot be restored from this record. Refresh the account directory and check its status.'
});
let state=null,generation=0;
function node(tag,value){const element=document.createElement(tag);element.textContent=value==null?'':String(value);return element;}
const canOpen=()=>bridge.can('ACCOUNT_ADMIN')||bridge.can('ACCOUNT_MEMBERSHIP_MANAGE');
function current(ticket){return state&&state.ticket===ticket&&canOpen();}
function erase(){const input=$('account-token');input.value='';input.type='password';$('account-token-saved').checked=false;$('account-password').value='';$('account-external-subject').value='';$('account-external-issuer').value='';}
function cancel(){
 if(state)state.draft=null;
 erase();
 const dialog=$('account-dialog');
 if(dialog.open)dialog.close();
 $('account-preview-panel').open=false;
 for(const id of ['account-preview','account-error','account-task-options','account-node-options','account-platform-roles']){clearPickers($(id));$(id).replaceChildren();}
}
function close(){
 closeTenantSettings();cancel();closeFeatureDraft();generation++;state=null;
 for(const id of ['account-find','feature-role-find','account-id'])$(id).value='';
 for(const id of ['accounts-list','feature-role-list','tenant-directory','accounts-error','accounts-mode'])$(id).replaceChildren();
 $('account-directory-filter').value='ALL';$('accounts-activation-ack').checked=false;
}
function button(label,handler){const b=node('button',t(label));b.type='button';b.disabled=state.busy;b.onclick=handler;return b;}
bridge.register({
 sessionEffective:'当前登录策略',sessionRememberOn:'记住浏览器已开启',sessionRememberOff:'记住浏览器已关闭',
 oidcEligibility:'组织登录配置需要托管账号、浏览器会话和已配置的控制台地址。',
 oidcDeploymentEnabled:'当前组织登录由部署配置启用。',oidcBlocked_RATIS_MANAGED_ACCOUNTS:'启用 Ratis 托管账号',
 oidcBlocked_BROWSER_SESSIONS:'启用浏览器会话',oidcBlocked_LOCAL_MANAGED_ACCOUNTS:'启用本机账号管理',oidcBlocked_HTTPS_PUBLIC_ORIGIN:'配置固定的 HTTPS 地址，或在内网开发集群显式启用 HTTP',
 oidcMissingRequirements:'页面配置还需要'
},{
 sessionEffective:'Effective sign-in policy',sessionRememberOn:'Remember browser is on',sessionRememberOff:'Remember browser is off',
 oidcEligibility:'Organization sign-in settings require managed accounts, browser sessions and a configured console origin.',
 oidcDeploymentEnabled:'Organization sign-in is enabled by deployment configuration.',oidcBlocked_RATIS_MANAGED_ACCOUNTS:'enable Ratis-managed accounts',
 oidcBlocked_BROWSER_SESSIONS:'enable browser sessions',oidcBlocked_LOCAL_MANAGED_ACCOUNTS:'enable local account management',oidcBlocked_HTTPS_PUBLIC_ORIGIN:'configure HTTPS or explicitly enable HTTP for internal cluster development',
 oidcMissingRequirements:'Required for console configuration'
});

bridge.register({
 roleNew:'新增角色',roleId:'角色标识',roleMembers:'角色成员',roleSave:'保存',roleEdit:'编辑角色',
 roleDelete:'删除角色',dialogCancel:'取消'
},{
 roleNew:'New role',roleId:'Role ID',roleMembers:'Role members',roleSave:'Save',roleEdit:'Edit role',
 roleDelete:'Delete role',dialogCancel:'Cancel'
});
bridge.register({
 accountDirectoryTitle:'账号列表',accountDisplayName:'显示名称（可选）',
 accountOrganizationEnrolled:'组织账号 · 首登登记',accountFind:'搜索账号或显示名称',accountDirectoryFilter:'账号筛选',
 accountFilterAll:'全部账号',accountFilterOrganization:'组织首登账号',accountFilterPending:'待分配功能权限',
 accountNoMatches:'没有匹配的账号。',accountRoleMembership:'分配角色',accountEffectiveGrants:'自定义功能授权与来源',accountCombinedGrants:'合并后的范围',
 accountRoleSource:'角色',
 ACCOUNT_EXTERNAL_REVOCATION_LIMIT:'组织身份撤销记录已达到容量上限。可以先停用账号。',
 featureRolesTitle:'平台角色',featureRoleName:'角色名称',featureDirectGrants:'直接授权',
 featureGrantTasksRead:'同步任务 · 只读',featureGrantTasksControl:'同步任务 · 运行控制',
 featureGrantTasksCreate:'同步任务 · 新建',featureGrantConnectionsUse:'连接 · 用于新任务',
 featureGrantConnectionsCreate:'连接 · 新建',featureGrantConnectionsControl:'连接 · 修改显示名称',
 featureGrantWorkspaceRead:'数据工作区 · 只读',
 featureGrantWorkspaceSubmit:'数据工作区 · 提交变更（含同连接查询、执行自己已批准的变更）',featureGrantWorkspaceApprove:'数据工作区 · 审批变更',
 featureGrantWorkspaceDirect:'数据工作区 · 直接执行 SQL 变更（含同连接查询）',
 featureGrantAuditRead:'安全审计 · 查看和导出摘要',featureGrantAuditDetail:'安全审计 · 查看原始 SQL 和结果（需要摘要权限）',
 featureGrantConnectorsRead:'连接器能力 · 只读',featureGrantNodesRead:'节点目录 · 只读',featureGrantNodesManage:'节点目录 · 管理运行参数',featureGrantSessionPolicy:'系统设置 · 管理登录会话策略',featureGrantSessionRevocation:'系统设置 · 撤销全部浏览器会话',featureGrantCredentialRotation:'连接 · 轮换连接凭据',featureGrantConnectionTests:'连接 · 测试登录',featureGrantConnectionConfiguration:'连接 · 编辑角色设置',featureGrantConnectionsRead:'连接 · 查看状态',featureGrantConnectionsArchive:'连接 · 归档与恢复',featureGrantGuideRead:'运维指引 · 只读',featureScopeAll:'全部（包含后续新增）',
 featureScopeSelected:'选择多个',featureScopeSingle:'选择一个',featureRoleFind:'搜索角色',featureNoRoles:'没有匹配的角色。',
 featureRoleDelete:'删除此角色及其授权？',
 ACCOUNT_GRANTS_INVALID:'请检查角色名称、成员、权限和资源范围。',
 accountRoleIdUsed:'角色标识已使用。',ACCOUNT_ROLE_LIMIT:'角色数量已达到上限。',ACCOUNT_ROLE_NOT_FOUND:'角色已删除，请刷新目录。'
},{
 accountDirectoryTitle:'Accounts',accountDisplayName:'Display name (optional)',
 accountOrganizationEnrolled:'Organization account · First sign-in enrollment',
 accountFind:'Search account IDs or display names',accountDirectoryFilter:'Filter accounts',
 accountFilterAll:'All accounts',accountFilterOrganization:'Accounts enrolled through organization sign-in',
 accountFilterPending:'Awaiting feature grants',accountNoMatches:'No matching accounts.',
 accountRoleMembership:'Assign roles',accountEffectiveGrants:'Feature grants and their sources',accountCombinedGrants:'Combined scopes',
 accountRoleSource:'Role',
 ACCOUNT_EXTERNAL_REVOCATION_LIMIT:'The organization identity revocation limit has been reached. You can disable the account.',
 featureRolesTitle:'Platform roles',featureRoleName:'Role name',featureDirectGrants:'Direct grants',
 featureGrantTasksRead:'Sync tasks · Read',featureGrantTasksControl:'Sync tasks · Run control',
 featureGrantTasksCreate:'Sync tasks · Create',featureGrantConnectionsUse:'Connections · Bind to new tasks',
 featureGrantConnectionsCreate:'Connections · Create',featureGrantConnectionsControl:'Connections · Rename',
 featureGrantWorkspaceRead:'Data workspace · Read only',
 featureGrantWorkspaceSubmit:'Data workspace · Submit changes (includes querying this connection and executing your approved changes)',featureGrantWorkspaceApprove:'Data workspace · Review changes',
 featureGrantWorkspaceDirect:'Data workspace · Execute SQL changes directly (includes querying this connection)',
 featureGrantAuditRead:'Security audit · Read and export summaries',featureGrantAuditDetail:'Security audit · Read original SQL and results (requires summary access)',
 featureGrantConnectorsRead:'Connector capabilities · Read',featureGrantNodesRead:'Nodes · Read only',featureGrantNodesManage:'Nodes · Manage runtime settings',featureGrantSessionPolicy:'System settings · Manage browser session policy',featureGrantSessionRevocation:'System settings · Revoke all browser sessions',featureGrantCredentialRotation:'Connections · Rotate connection credentials',featureGrantConnectionTests:'Connections · Test sign-in',featureGrantConnectionConfiguration:'Connections · Edit role settings',featureGrantConnectionsRead:'Connections · Read status',featureGrantConnectionsArchive:'Connections · Archive and restore',featureGrantGuideRead:'Operations guide · Read',featureScopeAll:'All (including future resources)',
 featureScopeSelected:'Select multiple',featureScopeSingle:'Select one',featureRoleFind:'Search roles',featureNoRoles:'No matching roles.',
 featureRoleDelete:'Delete this role and revoke its grants?',
 ACCOUNT_GRANTS_INVALID:'Check the role name, members, permissions and resource scopes.',
 accountRoleIdUsed:'This role ID is already in use.',ACCOUNT_ROLE_LIMIT:'The role limit has been reached.',ACCOUNT_ROLE_NOT_FOUND:'This role was deleted. Refresh the directory.'
});
const featurePermissions={
 ACCOUNT_MEMBERSHIP_MANAGE:['accountMembershipGrant','roles'],SESSION_POLICY_MANAGE:['featureGrantSessionPolicy',false],SESSION_REVOKE_ALL:['featureGrantSessionRevocation',false],
 TASK_READ:['featureGrantTasksRead','tasks'],TASK_CONTROL:['featureGrantTasksControl','tasks'],TASK_CREATE:['featureGrantTasksCreate',false],
 WORKSPACE_READ:['featureGrantWorkspaceRead','connections'],
 WORKSPACE_WRITE_SUBMIT:['featureGrantWorkspaceSubmit','connections'],WORKSPACE_WRITE_APPROVE:['featureGrantWorkspaceApprove','connections'],
 WORKSPACE_WRITE_DIRECT:['featureGrantWorkspaceDirect','connections'],
 AUDIT_READ:['featureGrantAuditRead',false],AUDIT_DETAIL_READ:['featureGrantAuditDetail',false],
 CONNECTORS_READ:['featureGrantConnectorsRead',false],NODE_READ:['featureGrantNodesRead','nodes'],NODE_RUNTIME_MANAGE:['featureGrantNodesManage','nodes'],CONNECTION_READ:['featureGrantConnectionsRead','connections'],CONNECTION_CONTROL:['featureGrantConnectionsControl','connections'],CONNECTION_TEST:['featureGrantConnectionTests','connections'],CONNECTION_CONFIGURE:['featureGrantConnectionConfiguration','connections'],CONNECTION_ARCHIVE:['featureGrantConnectionsArchive','connections'],CONNECTION_CREDENTIAL_ROTATE:['featureGrantCredentialRotation','connections'],
 CONNECTION_CREATE:['featureGrantConnectionsCreate',false],CONNECTION_USE:['featureGrantConnectionsUse','connections'],GUIDE_READ:['featureGrantGuideRead',false]
};
bridge.register({
 accountWriteUnsupported:'此数据库产品暂不支持受控变更',accountSystemRole:'系统角色',accountCustomRoleType:'自定义角色',defaultRoleType:'系统角色',defaultRoleVIEWER:'查看者',defaultRoleOPERATOR:'操作员',defaultRoleADMIN:'管理员',
 defaultRoleAUDITOR:'审计员',defaultRoleMEMBER:'成员',defaultRoleNoGrants:'初始无功能权限，可通过角色或直接授权获得权限。',
 defaultRoleTaskConfig:'同步任务 · 配置',defaultRoleAccountAdmin:'账号与授权 · 管理',
 defaultRoleAdminExtra:'管理连接与系统设置，使用节点已启用的数据工作区和运维功能。',
 defaultRoleTaskScope:'账号配置可进一步限制任务范围。'
},{
 accountWriteUnsupported:'This database product does not support approved changes yet',accountSystemRole:'System role',accountCustomRoleType:'Custom role',defaultRoleType:'System role',defaultRoleVIEWER:'Viewer',defaultRoleOPERATOR:'Operator',defaultRoleADMIN:'Administrator',
 defaultRoleAUDITOR:'Auditor',defaultRoleMEMBER:'Member',defaultRoleNoGrants:'Starts with no feature grants. Access can be assigned through roles or direct grants.',
 defaultRoleTaskConfig:'Sync tasks · Configure',defaultRoleAccountAdmin:'Accounts and access · Manage',
 defaultRoleAdminExtra:'Manages connections and system settings, and can use enabled data workspace and operations features.',
 defaultRoleTaskScope:'Account settings can further restrict task access.'
});
bridge.register({
 accountPreview:'查看变更详情',accountResourceUnavailable:'目录中暂无此项',accountNoResources:'没有匹配的选项。',accountNarrowSearch:'仅显示前 60 项，可搜索其他选项。',
 accountSelectTasks:'搜索任务名称或标识',accountSelectNodes:'搜索节点名称或标识',
 accountSelectConnections:'搜索连接名称或标识',accountSelectUsers:'搜索账号或显示名称',accountSelectRoles:'搜索角色名称或标识',
 accountSelectedCount:'已选择',accountResourceLoading:'正在读取目录…',accountResourceRetry:'重试读取'
},{
 accountPreview:'View change details',accountResourceUnavailable:'Unavailable in the directory',accountNoResources:'No matching options.',accountNarrowSearch:'Showing the first 60 matches. Refine the search to find other options.',
 accountSelectTasks:'Search task names or IDs',accountSelectNodes:'Search node names or IDs',
 accountSelectConnections:'Search connection names or IDs',accountSelectUsers:'Search account IDs or display names',
 accountSelectRoles:'Search role names or IDs',accountSelectedCount:'Selected',accountResourceLoading:'Loading directory…',
 accountResourceRetry:'Retry loading'
});
const pickerLabels={tasks:'accountSelectTasks',nodes:'accountSelectNodes',connections:'accountSelectConnections',
 users:'accountSelectUsers',roles:'accountSelectRoles'};
const directories={tasks:'/tasks',nodes:'/nodes',connections:'/connections'};
let pickerSequence=0;

function roleChoices() {
 return Object.entries(state.page?.roles??{}).map(([id,role])=>({id,name:role.name}));
}
function userChoices() {
 return (state.page?.users??[]).filter(user=>!user.deleted)
  .map(user=>({id:user.id,name:user.displayName}));
}
function picker(kind,initial,options={}) {
 const root=node('div',''), search=node('input',''), chosen=node('div',''), list=node('div',''), status=node('div','');
 const selected=new Set(initial);
 const group='account-picker-'+(++pickerSequence);
 let single=options.single===true, catalog=options.catalog??null;
 root.hidden=options.hidden===true;
 root.className='account-picker';
 search.type='search';
 chosen.className='account-picker-selected';
 list.className='account-picker-options';
 list.setAttribute('role','group');
 status.className='account-picker-status';
 root.append(search,chosen,list,status);
 if(!catalog){
  catalog=state.catalogs[kind]??={items:[],loading:false,loaded:false,error:null,listeners:new Set()};
  catalog.listeners.add(draw);
 }
 function draw(){
  if(root.hidden)return;
  const label=t(options.searchLabel??pickerLabels[kind]);
  search.placeholder=label;
  search.setAttribute('aria-label',label);
  list.setAttribute('aria-label',label);
  const items=catalog.items??catalog;
  const archived=new Set(items.filter(item=>item.archivedAt||item.desired==='ARCHIVED').map(item=>item.id));
  const entries=new Map(items.filter(item=>!archived.has(item.id)).map(item=>[item.id,item.name||item.displayName||item.id]));
  const shownSelections=[...selected].filter(id=>!archived.has(id)
   && (!options.waitForCatalog||catalog.loaded||entries.has(id)));
  const unavailable=new Map();
  if(options.writeConnection)for(const item of items){
   if(item.workspaceWrites===false)unavailable.set(item.id,'accountWriteUnsupported');
  }
  const caption=id=>entries.has(id)?entries.get(id)+(entries.get(id)===id?'':' · '+id):id+' · '+t('accountResourceUnavailable');
  const display=id=>node('span',caption(id)+(unavailable.has(id)?' · '+t(unavailable.get(id)):''));
  const terms=search.value.trim().toLocaleLowerCase().split(/\s+/).filter(Boolean);
  const matches=[...new Set([...shownSelections,...entries.keys()])].filter(id=>{
   const text=(id+' '+(entries.get(id)??'')).toLocaleLowerCase();
   return terms.every(term=>text.includes(term));
  });
  const previous=document.activeElement;
  const focused=previous?.closest('.account-picker')===root?previous.dataset.pickerValue:undefined;
  let replacement=null;
  chosen.replaceChildren(node('small',t('accountSelectedCount')+' · '+shownSelections.length));
  for(const id of shownSelections){
   const remove=node('button',caption(id)+' ×');remove.type='button';remove.className='account-picker-chip';
   remove.onclick=()=>{selected.delete(id);draw();search.focus();options.change?.();};
   chosen.append(remove);
  }
  const rows=matches.slice(0,60).map(id=>{
   const item=node('label',''), input=node('input','');
   input.type=single?'radio':'checkbox';input.name=group;input.value=id;input.checked=selected.has(id)&&(!single||selected.size===1);input.dataset.pickerValue=id;
   input.disabled=unavailable.has(id)&&!selected.has(id);
   if(id===focused)replacement=input;
   input.onchange=()=>{
    if(single)selected.clear();
    if(input.checked)selected.add(id);else selected.delete(id);
    draw();options.change?.();
   };
   item.append(input,display(id));return item;
  });
  list.replaceChildren(...rows);
  status.replaceChildren();
  if(catalog.loading)status.append(node('span',t('accountResourceLoading')));
  else if(catalog.error){
   const retry=node('button',t('accountResourceRetry'));retry.type='button';retry.onclick=()=>loadPickerCatalog(kind);
   status.append(node('span',catalog.error),retry);
  }else if(!matches.length)status.append(node('span',t('accountNoResources')));
  else if(matches.length>60)status.append(node('span',t('accountNarrowSearch')));
  if(replacement)replacement.focus({preventScroll:true});
 }
 root.refreshPicker=draw;
 root.releasePicker=()=>catalog.listeners?.delete(draw);
 search.oninput=draw;
 draw();
 return {root,ids:()=>[...selected].sort(),show(visible,useSingle){
  single=useSingle;root.hidden=!visible;draw();
 }};
}

async function loadPickerCatalog(kind){
 const owner=state, catalog=owner?.catalogs[kind];
 if(!catalog||catalog.loading||catalog.loaded)return;
 const draw=()=>catalog.listeners.forEach(listener=>listener());
 catalog.loading=true;catalog.error=null;draw();
 try{
  let after='';
  const items=new Map();
  do{
   const query=new URLSearchParams({limit:'50'});
   if(after)query.set('after',after);
   if(kind==='connections')query.set('archive','ALL');
   const page=await bridge.api(directories[kind]+'?'+query);
   if(state!==owner)return;
   for(const item of page[kind]??[])items.set(item.id,item);
   catalog.items=[...items.values()];
   after=page.next||'';
   draw();
  }while(after);
  catalog.loaded=true;
 }catch(error){if(state===owner)catalog.error=error.message;}
 finally{catalog.loading=false;if(state===owner)draw();}
}

function clearPickers(root) {
 root.querySelectorAll('.account-picker').forEach(picker=>picker.releasePicker());
}

bridge.register({
 ACCOUNT_PERMISSION_ROLLOUT_BLOCKED:'权限变更正在等待集群控制节点完成升级。请检查节点目录中的构建版本后重试。',
},{
 ACCOUNT_PERMISSION_ROLLOUT_BLOCKED:'Permission changes are waiting for the controller upgrade to finish. Check the builds in the node directory and retry.',
});
let featureDraft=null;
function closeFeatureDraft(){
 featureDraft=null;
 const dialog=$('feature-grant-dialog');
 if(dialog.open)dialog.close();
 for(const id of ['feature-grant-scopes','feature-role-members','feature-grant-error']){
  clearPickers($(id));$(id).replaceChildren();
 }
}
function syncFeatureEditor(){
 $('feature-grant-fields').disabled=state.busy;
 $('feature-role-save').disabled=state.busy;
 if(!featureDraft)return;
 const title=featureDraft.membersOnly?'platformMembers':featureDraft.membership?(platformRoles()?'platformAssign':'accountRoleMembership'):featureDraft.account?'featureDirectGrants':
  featureDraft.role?'roleEdit':'roleNew';
 const subject=featureDraft.account??featureDraft.role?.name;
 $('feature-grant-heading').textContent=t(title)+(subject?' · '+subject:'');
}
function showFeatureEditor(){
 syncFeatureEditor();
 const dialog=$('feature-grant-dialog');
 bridge.showManagedDialog(dialog);
 $('feature-grant-heading').focus({preventScroll:true});
}
function editFeatureGrant(role,account){
 if(state.busy)return;
 cancel();closeFeatureDraft();
 featureDraft={role,account:account?.id,revision:state.page.revision,pending:null,pickers:new Map()};
 $('feature-role-identity').classList.toggle('hidden',Boolean(account));
 $('feature-role-members-section').classList.toggle('hidden',Boolean(account));
 $('feature-role-id').value=role?.id??'';
 $('feature-role-id').readOnly=Boolean(role);
 $('feature-role-name').value=role?.name??'';
 if(!account){
  const members=picker('users',role?.members??[],{catalog:userChoices()});
  featureDraft.members=members;
  $('feature-role-members').replaceChildren(members.root);
 }
 const current=account?.grants??role?.grants??[];
 const rows=[];
 for(const [permission,[label,kind]] of Object.entries(featurePermissions)){
  if(state.page.formatVersion===3&&state.page.tenantPermissions.includes(permission))continue;
  const grant=current.find(item=>item.permission===permission);
  const row=node('div',''), checkbox=node('input',''), title=node('label','');
  row.className='feature-grant-row';
  checkbox.type='checkbox';
  checkbox.dataset.featurePermission=permission;checkbox.checked=Boolean(grant);
  title.append(checkbox,node('span',t(label)));row.append(title);
  if(kind){
   const mode=node('select','');
   const ids=grant?.resourceIds??[];
   mode.dataset.grantScope='';
   mode.setAttribute('aria-label',t(label));
   mode.append(new Option(t('featureScopeAll'),'ALL'),new Option(t('featureScopeSingle'),'SINGLE'),
    new Option(t('featureScopeSelected'),'SELECTED'));
   mode.value=grant?.scope==='ALL'?'ALL':ids.length>1?'SELECTED':'SINGLE';
   const selection=picker(kind,ids,{hidden:true,catalog:kind==='roles'?roleChoices():null,
    waitForCatalog:kind==='tasks'||kind==='connections',writeConnection:permission.startsWith('WORKSPACE_WRITE_')});
   featureDraft.pickers.set(permission,selection);
   const update=()=>{
    mode.classList.toggle('hidden',!checkbox.checked);
    const visible=checkbox.checked&&mode.value!=='ALL';
    selection.show(visible,mode.value==='SINGLE');
    if(visible&&directories[kind])loadPickerCatalog(kind);
   };
   checkbox.onchange=mode.onchange=update;update();
   row.append(mode,selection.root);
  }
  rows.push(row);
 }
 $('feature-grant-scopes').replaceChildren(...rows);
 showFeatureEditor();
}
const platformRoles=()=>state.page?.formatVersion===3&&bridge.can('ACCOUNT_ADMIN');
const systemIds=user=>user?.systemRoles?.length?user.systemRoles:[user?.role??'MEMBER'];
const globalNodes=roles=>roles.some(role=>role==='ADMIN'||role==='AUDITOR');
function platformPicker(user,change){
 const root=node('section'),search=node('input'),groups=node('div');
 root.className='platform-role-picker';
 search.type='search';search.placeholder=t('accountSelectRoles');search.setAttribute('aria-label',search.placeholder);
 search.onkeydown=event=>{if(event.key==='Enter')event.preventDefault();};
 const builtins=state.page.defaultRoles??[],custom=directoryRoles();
 root.append(node('strong',t('featureRolesTitle')),search,groups,node('small',t('platformBase')));
 for(const [kind,items,title] of [['systemRoles',builtins,'platformBuiltin'],['roleIds',custom,'platformCustom']]){
  if(!items.length)continue;
  const group=node('fieldset');group.append(node('legend',t(title)));groups.append(group);
  for(const item of items){
   const label=node('label'),box=node('input');
   box.type='checkbox';box.value=item.id;box.dataset.platformKind=kind;
   box.checked=kind==='systemRoles'?systemIds(user).includes(item.id):item.members.includes(user?.id);
   box.onchange=change??null;
   const name=kind==='systemRoles'?t('platform'+item.id):item.name;
   label.append(box,node('span',name),node('small',item.id));
   const permissions=kind==='systemRoles'?item.permissions.map(permission=>({permission,scope:'ALL'})):item.grants;
   const row=node('div');row.append(label);group.append(row);
   if(permissions.length){
    const details=node('details');
    details.append(node('summary',t('platformViewPermissions')));
    for(const grant of permissions)details.append(node('p',describeGrant(grant)));
    row.append(details);
   }
  }
 }
 search.oninput=()=>{
  const term=search.value.trim().toLocaleLowerCase();
  for(const label of groups.querySelectorAll('label'))label.parentElement.hidden=!label.textContent.toLocaleLowerCase().includes(term);
 };
 const ids=kind=>[...groups.querySelectorAll('[data-platform-kind='+kind+']:checked')].map(input=>input.value);
 return {root,value:()=>({systemRoles:ids('systemRoles'),roleIds:ids('roleIds')})};
}
function editRoleMembers(role,system){
 if(state.busy)return;
 cancel();closeFeatureDraft();
 const members=picker('users',role.members,{catalog:userChoices()});
 featureDraft={role,system,membersOnly:true,members,revision:state.page.revision,pending:null};
 $('feature-role-identity').classList.add('hidden');
 $('feature-role-members-section').classList.remove('hidden');
 $('feature-role-members').replaceChildren(members.root);
 $('feature-grant-scopes').replaceChildren();
 showFeatureEditor();
}
function editMemberships(account){
 if(state.busy)return;
 cancel();closeFeatureDraft();
 const roles=platformRoles()?platformPicker(account):picker('roles',Object.entries(state.page.roles).filter(([,role])=>role.members.includes(account.id)).map(([id])=>id),
  {catalog:roleChoices()});
 featureDraft={account:account.id,membership:roles,revision:state.page.revision,pending:null};
 $('feature-role-identity').classList.add('hidden');
 $('feature-role-members-section').classList.add('hidden');
 $('feature-grant-scopes').replaceChildren(roles.root);
 showFeatureEditor();
}
function directoryRoles(){
 return Object.entries(state.page?.roles??{}).map(([id,role])=>({...role,id}));
}
function describeGrant(grant){
 const [label,scoped]=featurePermissions[grant.permission]??
  [{TASK_CONFIG:'defaultRoleTaskConfig',ACCOUNT_ADMIN:'defaultRoleAccountAdmin'}[grant.permission]??grant.permission,false];
 return t(label)+(grant.scope==='SELECTED'?' · '+grant.resourceIds.join(', '):scoped?' · '+t('featureScopeAll'):'');
}
const activeGrants=grants=>grants.filter(grant=>grant.permission!=='WORKSPACE_WRITE_EXECUTE');
function combinedScopes(grants){
 const combined=new Map();
 for(const grant of activeGrants(grants)){
  const previous=combined.get(grant.permission);
  if(previous?.scope==='ALL')continue;
  combined.set(grant.permission,grant.scope==='ALL'?grant:{
   ...grant,resourceIds:[...new Set([...(previous?.resourceIds??[]),...grant.resourceIds])].sort()
  });
 }
 return [...combined.values()];
}
function roleCard(name,id,grants,type){
 const card=node('section','');card.className='account-card subscription-card';
 const header=node('div','');header.className='account-card-heading';
 const badge=node('small',t(type));badge.className='account-badge';
 header.append(node('strong',name),badge);
 card.append(header);
 if(name!==id)card.append(node('code',id));
 for(const grant of activeGrants(grants))card.append(node('p',describeGrant(grant)));
 return card;
}
bridge.register({
 tenantRoleFiles:'文件权限',tenantRoleScope:'指定资源权限',tenantWhole:'租户全部资源',tenantScopeHelp:'上方勾选的权限覆盖整个租户。仅授予部分资源时，请在下方按操作选择任务或连接。',tenantScopeLimit:'灰色选项不可转授。审批变更可授权给整个租户，也可仅限指定连接。',
 tenantApplyPending:'已勾选的角色或资源还未添加。请先点击“添加角色”或“指定资源授权”。',tenantAffiliations:'所属租户',tenantPickRoles:'选择租户角色',tenantGrantHint:'指定授权只作用于勾选的资源。其他角色已授予的权限仍然有效。',
 platformADMIN:'平台管理员',platformMEMBER:'平台成员',platformAUDITOR:'平台审计员',platformAssign:'分配平台角色',
 platformViewPermissions:'查看权限',platformMembers:'管理成员',platformBuiltin:'系统内置 · 权限只读',platformCustom:'平台自定义角色',
 platformBase:'未选择系统角色时，账号保留平台成员身份。平台角色不授予租户业务权限。',
 ACCOUNT_SELF_GRANT:'不能给自己增加权限，请由其他平台管理员操作。',
 tenantNoMember:'暂无其他成员，请联系平台管理员邀请成员。',tenantNoRole:'暂无可分配的角色，请联系平台管理员。',tenantAllAssigned:'已拥有全部可分配角色',tenantSaveRoles:'添加或移除角色后，点击“提交变更”生效。每位成员须保留至少一个角色。',
 tenantSaved:'租户设置已保存。',tenantSettings:'租户设置',tenantGrantsPending:'请先添加当前选择，或清空勾选后切换账号。',tenantGrantScope:'按资源授权',tenantGrantRoles:'角色授权',tenantNoAssigned:'尚未分配角色',tenantManageMember:'管理权限',tenantAssigned:'已分配权限',tenantMemberSelect:'选择账号',tenantLimits:'配额',tenantBasics:'基本信息',tenantManageConnection:'连接 · 管理（测试、配置、改名、凭据和归档）',tenantRestricted:'不可分配的角色',tenantRestrictionHelp:'管理员身份由平台管理。其他受限角色包含不可转授的权限。',tenantPolicyHelp:'仅可调整现有成员、角色和登录准入。新增成员或变更管理员请联系平台管理员。',
 platformAdminSummary:'管理平台、账号与租户。进入租户后使用该租户授予的权限。',tenantSensitive:'本次保存将增加 SQL 直接执行或审批权限。请核对账号和资源范围后确认。',tenantLoading:'正在加载账号、租户和角色…',tenantRoleLabel:'租户角色',tenantRolePending:'请先添加该角色，或清空角色标识后保存。',tenantRoleEmpty:'请为该角色至少选择一项权限。',
 tenantCustom:'自定义角色',tenantRoleKey:'角色标识（小写字母、数字、短横线或下划线）',tenantDefine:'添加自定义角色',
 tenantQuotas:'租户配额（留空表示不单独限制）',
 quotaMEMBERS:'成员数',TENANT_QUOTA_MEMBERS:'成员数超出租户配额。',
 quotaCONNECTIONS:'连接数',TENANT_QUOTA_CONNECTIONS:'连接数超出租户配额。',
 quotaFILES:'文件数',TENANT_QUOTA_FILES:'文件数超出租户配额。',
 quotaFILE_BYTES:'所有版本文件总字节数',TENANT_QUOTA_FILE_BYTES:'所有版本文件总字节数超出租户配额。',
 quotaTASKS:'任务数',TENANT_QUOTA_TASKS:'任务数超出租户配额。',
 quotaCONCURRENT_QUERIES:'并发查询数（含目录查询）',TENANT_QUOTA_CONCURRENT_QUERIES:'租户并发查询数已达上限，请稍后重试。',
 quotaCONCURRENT_PROBES:'并发连接测试数',TENANT_QUOTA_CONCURRENT_PROBES:'租户并发连接测试数已达上限，请稍后重试。',
 quotaCONCURRENT_TASKS:'并发任务数',TENANT_QUOTA_CONCURRENT_TASKS:'并发任务数超出租户配额。',
 tenantRoleInUse:'请先移除成员的角色，再删除角色定义。',tenantRoleInvalid:'请输入未使用的角色标识，以小写字母或数字开头，最多 64 位。',
 tenantDirectory:'租户',tenantAdd:'新建租户',tenantEdit:'编辑租户',tenantId:'租户标识',tenantName:'租户名称',
 tenantHelp:'在此管理成员和登录准入。创建租户不会自动迁移业务资源。',
 tenantLogin:'允许的登录方式',tenantPASSWORD:'密码',tenantTOKEN:'访问令牌',tenantOIDC:'组织登录',
 tenantRemoteStop:'停用会阻止新操作并请求执行节点停止任务。恢复租户后，任务仍保持停止。',
 tenantRemotePending:'等待执行节点确认任务已停止并核对断点。请刷新查看状态。',
 tenantStatus:'状态',tenantACTIVE:'启用',tenantSUSPENDING:'已阻止新操作，正在停止任务并等待数据库操作结束',tenantStopped:'已停用',tenantSUSPENDED:'停用并停止任务',tenantARCHIVED:'已归档',
 tenantMembers:'成员与角色',tenantPickResources:'选择资源',tenantPermission:'资源权限',tenantResourceSearch:'搜索资源 ID',tenantTasks:'同步任务',tenantConnections:'连接',tenantWorkspace:'数据工作区',tenantAudit:'安全审计',tenantSelected:'指定资源授权',tenantAssign:'添加角色',tenantRemove:'移除',tenantCancel:'取消',tenantArchive:'归档（不可恢复）',
 tenantFILE_USER:'文件使用',tenantFILE_DOWNLOADER:'文件下载',tenantFILE_MANAGER:'上传文件、管理版本和归档',
 tenantTENANT_MEMBER:'租户成员（仅保留指定资源权限）',tenantTENANT_ADMIN:'租户管理员',tenantTENANT_VIEWER:'租户查看者',tenantTASK_OPERATOR:'任务运维',
 tenantDATA_READER:'数据查询',tenantDATA_WRITER:'提交变更',tenantCHANGE_APPROVER:'审批变更',
 tenantDATA_EXECUTOR:'直接执行',tenantDATA_DEVELOPER:'数据开发',tenantTASK_CREATOR:'任务创建者',tenantCONNECTION_CREATOR:'连接创建者',tenantCONNECTION_ADMIN:'连接管理员',tenantTENANT_AUDITOR:'租户审计员',
 TENANT_SELF_GRANT:'不能给自己新增角色。请由另一位平台管理员分配。',TENANT_INVALID:'检查租户标识、名称、成员和登录方式。标识 default 已预留。',TENANT_MEMBER_UNKNOWN:'请先移除租户成员关系，再删除账号。',
 tenantReactivate:'确认恢复租户访问？系统会核对任务配置和断点，已停止的任务需要手动启动。',
 TENANT_INACTIVE:'租户已停用或归档，无法执行任务操作。',TENANT_REACTIVATION_CONFIRMATION_REQUIRED:'恢复租户访问前需要确认。',
 TENANT_DRAIN_LIMIT:'Ratis 单次最多核验 200 个任务，租户状态未改变。',
 TENANT_DRAIN_PENDING:'任务或数据库操作尚未结束，请稍后刷新。',TENANT_CHECKPOINT_UNVERIFIED:'尚未核实停止后的断点，请检查任务日志后重试。',
 TENANT_TASK_UNAVAILABLE:'请核对租户任务配置和资源归属。',TENANT_REMOTE_DRAIN_REQUIRED:'集群任务需要先核实远端停止状态，暂无法切换租户状态。',
 TENANT_LAST_ADMIN:'请至少保留一位已启用且能以允许方式登录的租户管理员。',TENANT_ARCHIVED:'已归档的租户无法修改。'
},{
 tenantNoMember:'No other members. Ask a platform administrator to invite members.',tenantNoRole:'No roles available. Contact a platform administrator.',tenantAllAssigned:'All available roles assigned',tenantSaveRoles:'Submit changes to apply role updates. Each member must keep at least one role.',
 tenantSaved:'Tenant settings saved.',tenantSettings:'Tenant settings',tenantGrantsPending:'Add or clear your selection before switching accounts.',tenantGrantScope:'Resources',tenantGrantRoles:'Roles',tenantNoAssigned:'No roles assigned',tenantManageMember:'Manage access',tenantAssigned:'Assigned access',tenantMemberSelect:'Account',tenantLimits:'Quotas',tenantBasics:'General',tenantManageConnection:'Connections · Manage (test, configure, rename, credentials and archive)',tenantRestricted:'Restricted roles',tenantRestrictionHelp:'The platform manages administrators. Other restricted roles include permissions you cannot delegate.',tenantPolicyHelp:'Manage current members, roles and sign-in methods. Contact a platform administrator for invitations or administrator changes.',
 platformAdminSummary:'Manage the platform, accounts and tenants. Tenant access follows membership grants.',tenantSensitive:'This update grants SQL execution or approval. Confirm the accounts and resource scopes before saving.',tenantLoading:'Loading accounts, tenants and roles…',tenantRoleLabel:'Tenant role',tenantRolePending:'Add this role or clear the role ID before saving.',tenantRoleEmpty:'Select at least one permission for this role.',
 tenantCustom:'Custom roles',tenantRoleKey:'Role ID (lowercase letters, digits, hyphens or underscores)',tenantDefine:'Add custom role',
 tenantQuotas:'Tenant quotas (leave blank for no tenant limit)',
 quotaMEMBERS:'Members',TENANT_QUOTA_MEMBERS:'Members exceed the tenant quota.',
 quotaCONNECTIONS:'Connections',TENANT_QUOTA_CONNECTIONS:'Connections exceed the tenant quota.',
 quotaFILES:'Files',TENANT_QUOTA_FILES:'Files exceed the tenant quota.',
 quotaFILE_BYTES:'Bytes across all file versions',TENANT_QUOTA_FILE_BYTES:'Bytes across all file versions exceed the tenant quota.',
 quotaTASKS:'Tasks',TENANT_QUOTA_TASKS:'Tasks exceed the tenant quota.',
 quotaCONCURRENT_QUERIES:'Concurrent queries (including catalog reads)',TENANT_QUOTA_CONCURRENT_QUERIES:'Tenant query limit reached. Try again later.',
 quotaCONCURRENT_PROBES:'Concurrent connection tests',TENANT_QUOTA_CONCURRENT_PROBES:'Tenant connection test limit reached. Try again later.',
 quotaCONCURRENT_TASKS:'Concurrent tasks',TENANT_QUOTA_CONCURRENT_TASKS:'Concurrent tasks exceed the tenant quota.',
 tenantRoleInUse:'Unassign this role from all members before deleting it.',tenantRoleInvalid:'Enter a unique role ID starting with a lowercase letter or digit, up to 64 characters.',
 tenantRoleFiles:'File permissions',tenantRoleScope:'Selected resources',tenantWhole:'All tenant resources',tenantScopeHelp:'Permissions checked above apply tenant-wide. For limited access, select tasks or connections by action below.',tenantScopeLimit:'Disabled permissions cannot be delegated. Grant approval tenant-wide or for specific connections.',
 tenantApplyPending:'Add the selected roles or grant the selected resources before saving.',tenantAffiliations:'Tenant memberships',tenantPickRoles:'Select tenant roles',tenantGrantHint:'Selected grants apply only to the checked resources. Permissions from other roles still apply.',
 platformADMIN:'Platform administrator',platformMEMBER:'Platform member',platformAUDITOR:'Platform auditor',platformAssign:'Assign platform roles',
 platformViewPermissions:'View permissions',platformMembers:'Manage members',platformBuiltin:'Built-in · Read-only permissions',platformCustom:'Custom platform role',
 platformBase:'Accounts without a system role remain platform members. Platform roles do not grant tenant access.',
 ACCOUNT_SELF_GRANT:'Ask another platform administrator to grant you additional permissions.',
 tenantDirectory:'Tenants',tenantAdd:'New tenant',tenantEdit:'Edit tenant',tenantId:'Tenant ID',tenantName:'Tenant name',
 tenantHelp:'Manage memberships and sign-in policies here. Creating a tenant does not migrate business resources.',
 tenantLogin:'Allowed sign-in methods',tenantPASSWORD:'Password',tenantTOKEN:'Access token',tenantOIDC:'Organization login',
 tenantRemoteStop:'Suspension blocks new operations and requests a stop on each worker. Reactivation leaves tasks stopped.',
 tenantRemotePending:'Waiting for workers to confirm shutdown and verify checkpoints. Refresh to check progress.',
 tenantStatus:'Status',tenantACTIVE:'Active',tenantSUSPENDING:'New operations blocked, stopping tasks and waiting for database operations',tenantStopped:'Suspended',tenantSUSPENDED:'Suspend and stop tasks',tenantARCHIVED:'Archived',
 tenantMembers:'Members and roles',tenantPickResources:'Select resources',tenantPermission:'Resource permission',tenantResourceSearch:'Search resource IDs',tenantTasks:'Sync tasks',tenantConnections:'Connections',tenantWorkspace:'Data workspace',tenantAudit:'Security audit',tenantSelected:'Grant selected resources',tenantAssign:'Add role',tenantRemove:'Remove',tenantCancel:'Cancel',tenantArchive:'Archive permanently',
 tenantFILE_USER:'Use files',tenantFILE_DOWNLOADER:'Download files',tenantFILE_MANAGER:'Upload files, manage versions and archive',
 tenantTENANT_MEMBER:'Member (selected resources only)',tenantTENANT_ADMIN:'Tenant administrator',tenantTENANT_VIEWER:'Tenant viewer',tenantTASK_OPERATOR:'Task operator',
 tenantDATA_READER:'Data reader',tenantDATA_WRITER:'Change submitter',tenantCHANGE_APPROVER:'Change approver',
 tenantDATA_EXECUTOR:'Direct executor',tenantDATA_DEVELOPER:'Data developer',tenantTASK_CREATOR:'Task creator',tenantCONNECTION_CREATOR:'Connection creator',tenantCONNECTION_ADMIN:'Connection administrator',tenantTENANT_AUDITOR:'Tenant auditor',
 TENANT_SELF_GRANT:'Ask another platform administrator to grant you new roles.',TENANT_INVALID:'Check the tenant ID, name, members and login methods. The ID default is reserved.',TENANT_MEMBER_UNKNOWN:'Remove tenant memberships before deleting the account.',
 tenantReactivate:'Restore tenant access after checking task configurations and checkpoints? Stopped tasks must be started manually.',
 TENANT_INACTIVE:'This tenant is suspended or archived. Task commands are unavailable.',TENANT_REACTIVATION_CONFIRMATION_REQUIRED:'Confirm before restoring tenant access.',
 TENANT_DRAIN_LIMIT:'Ratis can verify up to 200 tasks at once. Tenant status is unchanged.',
 TENANT_DRAIN_PENDING:'Tasks or database operations are still active. Refresh shortly.',TENANT_CHECKPOINT_UNVERIFIED:'Stopped task checkpoints are not yet verified. Check the task logs and retry.',
 TENANT_TASK_UNAVAILABLE:'Check tenant task configuration and resource ownership.',TENANT_REMOTE_DRAIN_REQUIRED:'Remote task shutdown cannot be verified. Tenant status cannot change yet.',
 TENANT_LAST_ADMIN:'Keep an enabled tenant administrator with an allowed sign-in method.',TENANT_ARCHIVED:'Archived tenants cannot be changed.'
});
function editTenant(id,root,owner,delegated=false){
  const page=owner.page,errors=$(delegated?'tenant-settings-error':'accounts-error');
  const button=(label,action)=>{const el=node('button',t(label));el.type='button';el.onclick=action;return el;};
  const tenant=id?page.tenants[id]:null,form=node('form'),members=node('div'),draft={};
  const assigned=new Map(Object.entries(tenant?.members??{}).map(([key,values])=>[key,new Set(values)]));
  form.className='tenant-editor';
  if(delegated){
   form.addEventListener('input',event=>{if(event.target.matches('input'))form.dataset.dirty='true';});
  }
  members.className='tenant-members';
  const tabs=node('div'),panels=new Map();
  tabs.className='tenant-tabs';tabs.setAttribute('role','group');tabs.setAttribute('aria-label',t('tenantSettings'));
  const title=node('h3',id?bridge.tenantDisplayName(id,tenant.name):t('tenantAdd'));
  form.append(title,tabs);
  function activate(panel){
   for(const [section,tab] of panels){
    section.hidden=section!==panel;
    tab.setAttribute('aria-pressed',String(!section.hidden));
   }
  }
  function section(label){
   const panel=node('section'),tab=button(label,()=>activate(panel));
   panel.className='tenant-panel';panel.dataset.section=label;panel.setAttribute('aria-label',t(label));
   panels.set(panel,tab);tabs.append(tab);form.append(panel);
   return panel;
  }
  const general=section('tenantBasics'),access=section('tenantMembers');
  const basic=node('div');basic.className='tenant-basic';general.append(basic);
  form.addEventListener('invalid',event=>{
   const panel=event.target.closest('.tenant-panel');if(panel)activate(panel);
  },true);
  const field=(label,input,parent=basic)=>{
   const row=node('label');row.append(node('span',t(label)),input);parent.append(row);return input;
  };
  const key=field('tenantId',node('input')),name=field('tenantName',node('input'));
  key.id=delegated?'policy-id':'tenant-id';key.value=id??'';key.disabled=!!id;key.required=true;key.pattern='[a-z0-9][a-z0-9_-]{0,63}';
  name.id=delegated?'policy-name':'tenant-name';name.defaultValue=bridge.tenantDisplayName(id,tenant?.name??'');name.required=true;name.maxLength=80;
  const status=field('tenantStatus',node('select'));
  for(const value of !tenant?['ACTIVE']:tenant.status==='SUSPENDED'?['SUSPENDED','ACTIVE','ARCHIVED']:['ACTIVE','SUSPENDED'])
   status.append(new Option(t(value==='ARCHIVED'?'tenantArchive':'tenant'+value),value));
  const remote=page.authority==='SHARED'&&page.tenantsWithTasks?.includes(id);
  const draining=page.drainingTenants?.includes(id);
  status.disabled=delegated||!!draining;
  if(draining)general.append(node('p',t(remote?'tenantRemotePending':'TENANT_DRAIN_PENDING')));
  else if(remote)general.append(node('p',t('tenantRemoteStop')));
  const methods=node('fieldset');methods.className='tenant-methods';methods.append(node('legend',t('tenantLogin')));general.append(methods);
  for(const method of ['PASSWORD','TOKEN','OIDC']){
   const label=node('label'),check=node('input');check.type='checkbox';check.value=method;
   check.checked=(tenant?.loginMethods??[]).includes(method);label.append(check,node('span',t('tenant'+method)));methods.append(label);
  }
  const assignment=node('div'),modes=node('div');
  assignment.className='tenant-assignment';modes.className='tenant-modes';
  access.append(assignment,node('h3',t('tenantAssigned')),members);
  const who=node('select'),role=node('details'),toolbar=node('div');role.className='tenant-picker';toolbar.className='account-toolbar';
  who.setAttribute('aria-label',t('accountId'));role.setAttribute('aria-label',t('tenantRoleLabel'));
  const users=delegated?Object.keys(tenant.members).map(id=>({id,name:page.memberNames?.[id]})):userChoices();
  const names=new Map(users.map(user=>[user.id,user.name]));
  const recipients=new Set(users.filter(user=>!delegated||user.id!==bridge.session()?.id).map(user=>user.id));
  for(const user of users)if(recipients.has(user.id))who.append(new Option(user.name&&user.name!==user.id?user.name+' · '+user.id:user.id,user.id));
  const custom=new Map(Object.entries(tenant?.customRoles??{}).map(([id,permissions])=>[id,new Set(permissions)]));
  const scopes=new Map();
  function scopeFor(role){
   if(!scopes.has(role)){
    const saved=tenant?.roleScopes?.[role];
    scopes.set(role,{files:new Set(saved?.files),grants:new Map((saved?.grants??[]).map(g=>[g.permission,g.resourceIds]))});
   }
   return scopes.get(role);
  }
  const resourceIds=(p,kind)=>delegated?page.resourceChoices?.[p]??[]:page.tenantResources?.[id]?.[kind==='tasks'?'TASK':'CONNECTION']??[];
  // Keep asymmetric legacy grants separate so an edit never widens them implicitly.
  const management=['CONNECTION_CONFIGURE','CONNECTION_CONTROL','CONNECTION_ARCHIVE','CONNECTION_TEST','CONNECTION_CREDENTIAL_ROTATE'];
  function permissionGroups(permissions,scope){
   const fingerprint=p=>JSON.stringify([permissions?.has(p),scope?.grants.get(p)??[],
    delegated&&page.assignablePermissions?.includes(p),delegated&&page.resourceChoices?.[p]]);
   const bundle=management.every(p=>page.tenantPermissions.includes(p)&&fingerprint(p)===fingerprint(management[0]));
   return page.tenantPermissions.flatMap(p=>bundle&&management.includes(p)?p===management[0]?[management]:[]:[[p]]);
  }
  const permissionTitle=group=>group===management?t('tenantManageConnection'):featurePermissions[group[0]]?t(featurePermissions[group[0]][0]):group[0];
  const canDelegateScope=role=>{
   const scope=scopeFor(role);
   return [...scope.files].every(file=>page.assignableFiles?.includes(file))&&
    [...scope.grants].every(([p,ids])=>ids.every(id=>page.resourceChoices?.[p]?.includes(id)));
  };
  const roleName=value=>custom.has(value)?value:t('tenant'+value);
  const editable=value=>!delegated||!['TENANT_ADMIN','TENANT_MEMBER'].includes(value)&&
   (custom.has(value)?canDelegateScope(value)&&[...custom.get(value)].every(p=>page.assignablePermissions.includes(p)):page.tenantRoles.includes(value)||page.assignableFiles?.includes(value));
  let roleSelection,roleAccount,pendingResource;
  const addRole=button('tenantAssign',()=>{
   if(!who.value||!roleSelection.ids().length)return;
   if(!assigned.has(who.value))assigned.set(who.value,new Set());
   for(const value of roleSelection.ids())assigned.get(who.value).add(value);
   if(delegated)form.dataset.dirty='true';
   draw();
  });
  const roleHint=node('p');roleHint.className='subtle';roleHint.setAttribute('role','status');
  function selectAccount(){
   if(roleAccount!==who.value&&(roleSelection?.ids().length||pendingResource?.())){
    who.value=roleAccount;
    errors.textContent=t('tenantGrantsPending');return;
   }
   errors.textContent='';draw();
  }
  who.addEventListener('change',selectAccount);
  function options(){
   const available=[...new Set([...page.tenantRoles,...custom.keys(),...page.tenantFilePermissions??[]])].filter(editable);
   const choices=available.filter(value=>!assigned.get(who.value)?.has(value));
   if(delegated){
    toolbar.classList.toggle('hidden',!who.value);
    roleHint.textContent=t(!who.value?'tenantNoMember':!available.length?'tenantNoRole':'tenantSaveRoles');
   }
   const summary=node('summary');
   function update(){
    const count=roleSelection.ids().length;
    summary.textContent=count?t('accountSelectedCount')+' · '+count:t(choices.length?'tenantPickRoles':'tenantAllAssigned');
    addRole.disabled=!count||!who.value;
   }
   const kept=roleAccount===who.value?roleSelection.ids().filter(id=>choices.includes(id)):[];
   roleAccount=who.value;
   roleSelection=picker('roles',kept,{catalog:choices.map(id=>({id,name:roleName(id)})),change:update});
   roleSelection.root.querySelector('input[type=search]').onkeydown=event=>{if(event.key==='Enter')event.preventDefault();};
   role.replaceChildren(summary,roleSelection.root);update();
   if(delegated&&page.allTenantRoles){
    const restricted=[...new Set([...page.allTenantRoles,...page.tenantFilePermissions??[],...custom.keys()])].filter(id=>!editable(id));
    if(restricted.length){
     const section=node('details');section.className='tenant-restricted';
     section.append(node('summary',t('tenantRestricted')+' · '+restricted.length),node('small',t('tenantRestrictionHelp')));
     for(const id of restricted){
      const label=node('label'),check=node('input');check.type='checkbox';check.disabled=true;
      check.checked=!!assigned.get(who.value)?.has(id);label.append(check,node('span',roleName(id)));section.append(label);
     }
     role.append(section);
    }
   }
  }
  const selected=new Map(Object.entries(tenant?.selectedGrants??{}));
  let changed=false;
  function draw(){
   options();
   members.replaceChildren();
   if(!assigned.size)members.append(node('p',t('tenantNoAssigned')));
   for(const [user,roles] of assigned){
    const group=node('div'),entries=node('div');
    group.className='tenant-member';
    group.classList.toggle('current',who.value===user);
    const display=names.get(user),identity=node('strong',display||user);
    if(display&&display!==user)identity.append(node('small',user));
    if(user!==who.value&&recipients.has(user)){
     const manage=button('tenantManageMember',()=>{
      who.value=user;who.dispatchEvent(new Event('change'));who.focus();
     });
     manage.setAttribute('aria-label',t('tenantManageMember')+' · '+(display||user));identity.append(manage);
    }
    group.append(identity,entries);
    function entry(label,remove,ids=[],removeResource){
     const row=node('div'),content=node('div');
     row.className='tenant-grant';
     content.append(node('span',label));
     for(const id of ids){
      const chip=node('code',id);
      if(removeResource?.allowed(id)){
       const drop=node('button','×');drop.type='button';
       drop.setAttribute('aria-label',[t('tenantRemove'),user,label,id].join(' · '));
       drop.onclick=()=>removeResource.apply(id);chip.append(drop);
      }
      content.append(chip);
     }
     row.append(content);
     if(remove){
      const drop=button('tenantRemove',remove);
      drop.setAttribute('aria-label',t('tenantRemove')+' · '+user+' · '+label);
      row.append(drop);
     }
     entries.append(row);
    }
    for(const value of roles)entry(roleName(value),editable(value)&&(!delegated||roles.size>1&&user!==bridge.session()?.id)&&(()=>{
     if(value==='TENANT_MEMBER'&&selected.delete(user))changed=true;
     if(delegated)form.dataset.dirty='true';
     roles.delete(value);if(!roles.size)assigned.delete(user);draw();
    }));
    const rows=selected.get(user)??[];
    const bundled=management.map(p=>rows.find(row=>row.permission===p));
    const uniform=bundled.every(row=>row&&JSON.stringify(row.resourceIds)===JSON.stringify(bundled[0].resourceIds));
    for(const grant of rows){
     const merged=uniform&&bundled.includes(grant);
     if(merged&&grant!==bundled[0])continue;
     const grants=merged?bundled:[grant];
     const allowed=id=>user!==bridge.session()?.id&&(!delegated||grants.every(g=>page.resourceChoices?.[g.permission]?.includes(id)));
     const remove=id=>{
      const updated=rows.filter(row=>!grants.includes(row));
      for(const g of grants){
       const remaining=id?g.resourceIds.filter(value=>value!==id):[];
       if(remaining.length)updated.push({...g,resourceIds:remaining});
      }
      if(updated.length)selected.set(user,updated);else selected.delete(user);
      if(delegated)form.dataset.dirty='true';
      changed=true;draw();
     };
     entry(permissionTitle(merged?management:[grant.permission]),grant.resourceIds.every(allowed)&&(()=>remove()),
      grant.resourceIds,grant.resourceIds.length>1?{allowed,apply:remove}:null);
    }
    members.append(group);
   }
  }
  draw();
  const recipient=node('div');recipient.className='tenant-recipient';
  field('tenantMemberSelect',who,recipient);recipient.append(modes);
  toolbar.append(recipient,role,addRole);
  const save=node('button',t('accountSave'));save.type='submit';save.className='primary';
  assignment.append(toolbar);
  if(delegated)assignment.append(roleHint);
  role.open=true;
  const rolesMode=button('tenantGrantRoles',()=>showMode(false));
  const resourceMode=button('tenantGrantScope',()=>showMode(true));
  let resourceRow,grantHint;
  function showMode(resources){
   role.hidden=addRole.hidden=resources;
   rolesMode.setAttribute('aria-pressed',String(!resources));
   resourceMode.setAttribute('aria-pressed',String(resources));
   if(resourceRow)resourceRow.hidden=grantHint.hidden=!resources;
   if(delegated)roleHint.hidden=resources;
  }
  if(tenant&&(!delegated||who.value&&Object.keys(page.resourceChoices??{}).length)){
   const permission=node('select'),row=node('div'),choices=node('details'),summary=node('summary');
   row.className='tenant-resources';permission.id='tenant-selected-permission';
   choices.className='tenant-picker';
   field('tenantPermission',permission,row);
   const bundles=new Map();
   for(const group of permissionGroups()){
    const p=group[0];
    if((!delegated||page.resourceChoices?.[p]?.length)&&['connections','tasks'].includes(featurePermissions[p]?.[1])){
     permission.append(new Option(permissionTitle(group),p));bundles.set(p,group);
    }
   }
   let selection;
   const grant=button('tenantSelected',()=>{
    const user=who.value,p=permission.value,resources=selection.ids();
    if(user===bridge.session()?.id){errors.textContent=t('TENANT_SELF_GRANT');return;}
    if(!user||!p||!resources.length){errors.textContent=t('TENANT_INVALID');return;}
    if(!assigned.has(user))assigned.set(user,new Set());
    assigned.get(user).add('TENANT_MEMBER');
    for(const grantPermission of bundles.get(p)){
     const rows=selected.get(user)??[],prior=rows.find(g=>g.permission===grantPermission);
     selected.set(user,[...rows.filter(g=>g!==prior),{permission:grantPermission,scope:'SELECTED',
     resourceIds:[...new Set([...(prior?.resourceIds??[]),...resources])]}]);
    }
    if(delegated)form.dataset.dirty='true';
    errors.textContent='';changed=true;draw();resetPicker();
   });
   function resetPicker(){
    const kind=featurePermissions[permission.value][1];
    const ids=resourceIds(permission.value,kind);
    function update(){
     const count=selection.ids().length;
     summary.textContent=count?t('accountSelectedCount')+' · '+count:t('tenantPickResources');
     grant.disabled=!count||!who.value;
    }
    selection=picker(kind,[],{catalog:ids.map(id=>({id})),change:update,searchLabel:'tenantResourceSearch'});
    selection.root.querySelector('input[type=search]').onkeydown=event=>{
     if(event.key==='Enter')event.preventDefault();
    };
    choices.open=true;choices.replaceChildren(summary,selection.root);update();
   }
   if(permission.options.length){
    pendingResource=()=>selection.ids().length?grant:null;
    permission.onchange=resetPicker;
    who.onchange=()=>{if(!selection.ids().length)resetPicker();};
    resetPicker();row.append(choices,grant);resourceRow=row;grantHint=node('small',t('tenantGrantHint'));
    modes.append(rolesMode,resourceMode);assignment.append(row,grantHint);
   }
  }
  showMode(false);
  let customPanel;
  const definitions=node('div'),roleKey=node('input'),roleError=node('p');
  definitions.className='tenant-definitions';
  roleError.className='error';roleError.setAttribute('role','alert');
  function roleProblem(code,control){
   activate(customPanel);roleError.textContent=t(code);
   control.focus();
  }
  roleKey.oninput=()=>{roleError.textContent='';};
  roleKey.id=delegated?'policy-role-id':'tenant-role-id';roleKey.maxLength=64;roleKey.placeholder=t('tenantRoleKey');
  roleKey.setAttribute('aria-label',t('tenantRoleKey'));
  function renderDefinitions(){
   definitions.replaceChildren();
   for(const [id,permissions] of custom){
    const box=node('details');box.open=!permissions.size&&!tenant?.customRoles?.[id];box.dataset.role=id;
    box.append(node('summary',id));
    const groups=new Map(),scope=scopeFor(id),canEdit=editable(id);
    const limited=node('fieldset');
    limited.className='tenant-role-resources';
    limited.append(node('legend',t('tenantRoleScope')));
    if(page.formatVersion===3){
     if(delegated)box.append(node('p',t('tenantScopeLimit'),'subtle'));
     if(page.tenantFilePermissions?.length){
      const files=node('fieldset');files.append(node('legend',t('tenantRoleFiles')));
      for(const file of page.tenantFilePermissions){
       const label=node('label'),check=node('input');check.type='checkbox';check.value=file;
       check.checked=scope.files.has(file);
       check.disabled=!canEdit||delegated&&!page.assignableFiles?.includes(file);
       check.onchange=()=>{if(check.checked)scope.files.add(file);else scope.files.delete(file);roleError.textContent='';options();};
       label.append(check,node('span',t('tenant'+file)));files.append(label);
      }
      box.append(files);
     }
     box.append(node('strong',t('tenantWhole')));
    }
    for(const group of permissionGroups(permissions,scope)){
     const permission=group[0];
     const category=permission.split('_')[0];
     if(!groups.has(category)){
      const section=node('fieldset');
      const key={TASK:'tenantTasks',CONNECTION:'tenantConnections',WORKSPACE:'tenantWorkspace',AUDIT:'tenantAudit'}[category];
      section.append(node('legend',key?t(key):category));
      groups.set(category,section);box.append(section);
     }
     const label=node('label'),check=node('input');check.type='checkbox';check.value=permission;
     check.checked=permissions.has(permission);
     const restricted=!canEdit||delegated&&!page.assignablePermissions.includes(permission);
     check.disabled=restricted||scope.grants.has(permission);
     check.onchange=()=>{for(const p of group)if(check.checked)permissions.add(p);else permissions.delete(p);roleError.textContent='';options();};
     label.append(check,node('span',permissionTitle(group)));
     groups.get(category).append(label);
     const kind=featurePermissions[permission]?.[1];
     if(!tenant||page.formatVersion!==3||!['tasks','connections'].includes(kind))continue;
     const ids=resourceIds(permission,kind),initial=scope.grants.get(permission)??[];
     if(!ids.length&&!initial.length)continue;
     const detail=node('details'),summary=node('summary');
     detail.dataset.permission=permission;detail.className='tenant-picker';
     const caption=()=>{summary.textContent=permissionTitle(group)+' · '+(scope.grants.get(permission)?.length??0);};
     caption();detail.append(summary);limited.append(detail);
     detail.hidden=check.checked;
     check.addEventListener('change',()=>{detail.hidden=check.checked;});
     detail.ontoggle=()=>{
      if(!detail.open||detail.children.length>1)return;
      if(!canEdit){detail.append(node('p',initial.filter(id=>ids.includes(id)).join(', ')));return;}
      const selection=picker(kind,initial,{waitForCatalog:true,catalog:ids.map(id=>({id})),searchLabel:'tenantResourceSearch',change:()=>{
       const values=selection.ids();
       for(const p of group)if(values.length)scope.grants.set(p,values);else scope.grants.delete(p);
       check.disabled=restricted||!!values.length;
       if(delegated)form.dataset.dirty='true';
       roleError.textContent='';caption();options();
      }});
      selection.root.querySelector('input[type=search]').onkeydown=event=>{if(event.key==='Enter')event.preventDefault();};
      detail.append(selection.root);
     };
    }
    if(limited.children.length>1)box.append(node('p',t('tenantScopeHelp'),'subtle'),limited);
    if(editable(id))box.append(button('tenantRemove',()=>{
     if([...assigned.values()].some(roles=>roles.has(id))){return roleProblem('tenantRoleInUse',box.querySelector('summary'));}
     scopes.delete(id);custom.delete(id);roleError.textContent='';options();renderDefinitions();
    }));
    definitions.append(box);
   }
  }
  const canDefine=!delegated||page.assignablePermissions.length||page.assignableFiles?.length||Object.keys(page.resourceChoices??{}).length;
  if(page.tenantPermissions&&(canDefine||custom.size)){
   const create=node('div');create.className='tenant-create';
   customPanel=section('tenantCustom');customPanel.append(create,roleError,definitions);
   create.hidden=!canDefine;
   create.append(roleKey,button('tenantDefine',()=>{
    const id=roleKey.value.trim();
    if(!/^[a-z0-9][a-z0-9_-]{0,63}$/.test(id)||custom.has(id))return roleProblem('tenantRoleInvalid',roleKey);
    custom.set(id,new Set());roleKey.value='';roleError.textContent='';options();renderDefinitions();
   }));
   renderDefinitions();
  }
  const limits=new Map();
  if(!delegated){
   const panel=section('tenantLimits');panel.classList.add('tenant-quotas');panel.append(node('h3',t('tenantQuotas')));
   for(const kind of ['MEMBERS','CONNECTIONS','FILES','FILE_BYTES','TASKS','CONCURRENT_TASKS','CONCURRENT_QUERIES','CONCURRENT_PROBES']){
    const label=node('label'),input=node('input');input.type='number';input.min='0';input.max='9007199254740991';input.step='1';
    input.value=String(tenant?.quotas?.[kind]??'');input.id='tenant-quota-'+kind;
    limits.set(kind,input);label.append(node('span',t('quota'+kind)),input);panel.append(label);
   }
  }
  const restored=[...panels.keys()].find(panel=>panel.dataset.section===owner.restore?.section);
  activate(restored??(id?access:general));
  for(const box of definitions.children)if(owner.restore?.roles.includes(box.dataset.role))box.open=true;
  delete owner.restore;
  const actions=node('div');actions.className='tenant-actions';form.append(actions);
  actions.append(button('tenantCancel',()=>{if(delegated)cancelTenantSettings();else{owner.tenantForm=null;render();}}),save);
  owner.tenantForm={page,form,save};
  form.onsubmit=async event=>{
   event.preventDefault();
   if(owner.busy||page!==owner.page||(delegated?owner!==policy:owner!==state))return;
   if(!id&&Object.hasOwn(page.tenants,key.value)){activate(general);errors.textContent=t('TENANT_INVALID');return;}
   const body={expectedRevision:page.revision,name:tenant&&name.value===name.defaultValue?tenant.name:name.value.trim(),status:status.value,
    loginMethods:Array.from(methods.querySelectorAll('input:checked'),el=>el.value),
    members:Object.fromEntries(Array.from(assigned,([user,roles])=>[user,[...roles]]))};
   errors.textContent='';
   const pending=roleSelection.ids().length?addRole:pendingResource?.();
   if(pending){
    activate(access);showMode(pending!==addRole);errors.textContent=t('tenantApplyPending');pending.focus();return;
   }
   if(roleKey.value.trim())return roleProblem('tenantRolePending',roleKey);
   for(const box of definitions.children)if(!custom.get(box.dataset.role).size&&!scopeFor(box.dataset.role).files.size&&!scopeFor(box.dataset.role).grants.size){
    box.open=true;
    return roleProblem('tenantRoleEmpty',box.querySelector('summary'));
   }
   const roleScopes=Object.fromEntries([...scopes].filter(([,scope])=>scope.files.size||scope.grants.size)
    .map(([key,scope])=>[key,{files:[...scope.files],grants:[...scope.grants].map(([permission,resourceIds])=>({permission,scope:'SELECTED',resourceIds}))}]));
   if(tenant?.roleScopes||Object.keys(roleScopes).length)body.roleScopes=roleScopes;
   if(changed)body.selectedGrants=Object.fromEntries(selected);
   if(custom.size||tenant?.customRoles)body.customRoles=Object.fromEntries([...custom].map(([id,values])=>[id,[...values]]));
   if(!delegated && (tenant?.quotas||[...limits.values()].some(field=>field.value!=='')))
    body.quotas=Object.fromEntries([...limits].filter(([,field])=>field.value!=='').map(([kind,field])=>[kind,Number(field.value)]));
   if(draft.id!==key.value){draft.pending=null;draft.id=key.value;}
   if(!delegated&&tenant?.status==='SUSPENDED'&&body.status==='ACTIVE'){
    if(!window.confirm(t('tenantReactivate')))return;
    body.confirmed=true;
   }
   if(page.formatVersion===3){
    const sensitive=(policy,user,p)=>policy?.members?.[user]?.some(role=>
     role==='CHANGE_APPROVER'&&p==='WORKSPACE_WRITE_APPROVE'||policy.customRoles?.[role]?.includes(p));
    const newAdmin=Object.keys(body.members).some(user=>body.members[user].includes('TENANT_ADMIN')
     &&!tenant?.members?.[user]?.includes('TENANT_ADMIN'));
    const added=newAdmin||Object.keys(body.members).some(user=>['WORKSPACE_WRITE_DIRECT','WORKSPACE_WRITE_APPROVE'].some(p=>{
     if(sensitive(tenant,user,p))return false;
     const scoped=(policy,direct)=>[...(direct??[]),...(policy?.members?.[user]??[]).flatMap(role=>policy.roleScopes?.[role]?.grants??[])]
      .filter(g=>g.permission===p).flatMap(g=>g.resourceIds);
     const ids=new Set(scoped(tenant,tenant?.selectedGrants?.[user]));
     return sensitive(body,user,p)||scoped(body,selected.get(user)).some(id=>!ids.has(id));
    }));
    if(added){
     if(!window.confirm(t('tenantSensitive')))return;
     body.confirmed=true;
    }
   }
   if(!delegated)return saveFeatureGrant('/platform/tenants/'+key.value,'PUT',body,draft);
   const json=JSON.stringify(body);
   if(draft.pending?.json!==json)draft.pending={json,request:bridge.requestId()};
   owner.busy=save.disabled=true;
   try{
    await bridge.saveAccountMutation('/tenants/'+id+'/settings',{method:'PUT',body:json,
     headers:{'Content-Type':'application/json','X-Request-ID':draft.pending.request}});
    if(policy!==owner)return;
    owner.restore={section:[...panels.keys()].find(panel=>!panel.hidden)?.dataset.section,
     roles:Array.from(definitions.children).filter(box=>box.open).map(box=>box.dataset.role)};
    root.replaceChildren(node('p',t('pending')));
    bridge.notify(t('tenantSaved'));
    await bridge.accessChanged();
    if(policy===owner)await owner.select(id);
   }catch(error){if(policy===owner)errors.textContent=error.message;}
   finally{owner.busy=save.disabled=false;}
  };
  root.replaceChildren(form);
 }

let policy=null;
function closeTenantSettings(){
 policy=null;
 $('tenant-settings-body').replaceChildren();$('tenant-settings-error').textContent='';
}
function cancelTenantSettings(){
 closeTenantSettings();
 if(!$('tenant-settings-view').classList.contains('hidden'))$('tasks-nav').click();
}
function managedTenants(){
 const current=bridge.session(),rows=current?.managedTenants??[];
 return current?.tenantChoices?rows.filter(row=>row.id===$('tenant-select').value):rows;
}
$('tenant-settings-nav').onclick=()=>{
 const root=$('tenant-settings-body'),tenants=managedTenants();
 if(!tenants.length)return;
 bridge.openPage('tenant-settings');
 if(policy)return;
 const owner=policy={busy:false};
 async function select(id){
  owner.id=id;
  root.replaceChildren(node('p',t('pending')));
  try{
   const page=await bridge.api('/tenants/'+id+'/settings');
   if(policy!==owner)return;
   owner.page={...page,tenants:{[id]:page.tenant}};
   editTenant(id,root,owner,true);
  }catch(error){if(policy===owner)root.replaceChildren(node('p',error.message));}
 }
 owner.select=select;
 if(tenants.length===1)return select(tenants[0].id);
 for(const tenant of tenants){
  const pick=node('button',bridge.tenantDisplayName(tenant.id,tenant.name)+' · '+tenant.id);pick.type='button';pick.onclick=()=>select(tenant.id);root.append(pick);
 }
};
function renderTenants(available){
 const tab=$('account-section-tenants'),root=$('tenant-directory'),active=available&&state.section==='tenants';
 tab.hidden=!available;tab.setAttribute('aria-pressed',String(active));
 if(active&&state.tenantForm?.page===state.page&&root.contains(state.tenantForm.form)){
  state.tenantForm.save.disabled=state.busy;
  return true;
 }
 state.tenantForm=null;
 root.classList.toggle('hidden',!active);root.replaceChildren();
 if(!active)return false;
 const page=state.page;
 const edit=id=>editTenant(id,root,state);
 root.append(node('p',t('tenantHelp')),button('tenantAdd',()=>edit()));
 for(const [id,tenant] of Object.entries(page.tenants)){
  const row=node('div');row.className='account-navigation';
  const status=page.drainingTenants?.includes(id)?'SUSPENDING':tenant.status==='SUSPENDED'?'Stopped':tenant.status;
  row.append(node('strong',bridge.tenantDisplayName(id,tenant.name)),node('code',id),node('span',t('tenant'+status)),
   node('span',t('tenantMembers')+' · '+Object.keys(tenant.members).length));
  if(tenant.status!=='ARCHIVED')row.append(button('tenantEdit',()=>edit(id)));
  root.append(row);
 }
 return true;
}
function renderFeatureRoles(managed,busy){
 const available=state.page?.roles!==undefined;
 const active=available&&state.section==='roles';
 $('feature-roles').classList.toggle('hidden',!active);
 const tenants=renderTenants(managed&&bridge.can('ACCOUNT_ADMIN')&&!!state.page?.tenants);
 $('account-directory').classList.toggle('hidden',active||tenants);
 $('account-section-roles').hidden=!available;
 $('account-section-users').setAttribute('aria-pressed',String(!active&&!tenants));
 $('account-section-roles').setAttribute('aria-pressed',String(active));
 $('feature-role-new').hidden=!bridge.can('ACCOUNT_ADMIN');
 $('feature-role-new').disabled=busy||!managed;
 syncFeatureEditor();
 const list=$('feature-role-list');list.replaceChildren();
 const search=$('feature-role-find').value.trim().toLocaleLowerCase();
 const matches=(id,name)=>[id,name].some(value=>value.toLocaleLowerCase().includes(search));
 for(const {id,permissions} of state.page?.defaultRoles??[]){
  const name=t((platformRoles()?'platform':'defaultRole')+id);
  if(!matches(id,name))continue;
  const card=roleCard(name,id,permissions.map(permission=>({permission,scope:'ALL'})),platformRoles()?'platformBuiltin':'defaultRoleType');
  card.dataset.systemRole=id;
  if(platformRoles()){
   const members=state.page.users.filter(u=>!u.deleted&&systemIds(u).includes(id)).map(u=>u.id);
   card.append(node('p',t('roleMembers')+' · '+members.length));
   if(managed)card.append(button('platformMembers',()=>editRoleMembers({id,name,members},true)));
  }
  if(!permissions.length)card.append(node('p',t('defaultRoleNoGrants')));
  if(id==='ADMIN')card.append(node('p',t(state.page.formatVersion===3?'platformAdminSummary':'defaultRoleAdminExtra')));
  if(id==='VIEWER'||id==='OPERATOR')card.append(node('p',t('defaultRoleTaskScope')));
  list.append(card);
 }
 for(const role of directoryRoles()){
  if(!matches(role.id,role.name))continue;
  const card=roleCard(role.name,role.id,role.grants,platformRoles()?'platformCustom':'accountCustomRoleType');
  if(platformRoles())card.append(node('p',t('roleMembers')+' · '+role.members.length));
  else if(role.members.length)card.append(node('p',t('roleMembers')+' · '+role.members.join(', ')));
  if(managed&&bridge.can('ACCOUNT_ADMIN')){
   const actions=node('div','');actions.className='account-card-actions';
   if(platformRoles())actions.append(button('platformMembers',()=>editRoleMembers(role,false)));
   actions.append(button('roleEdit',()=>editFeatureGrant(role)),button('roleDelete',()=>{
    if(window.confirm(t('featureRoleDelete')))saveFeatureGrant('/accounts/roles/'+encodeURIComponent(role.id),'DELETE',{expectedRevision:state.page.revision},{});
   }));
   actions.lastElementChild.disabled=busy;
   card.append(actions);
  }
  list.append(card);
 }
 if(!list.children.length)list.append(node('p',t('featureNoRoles')));
}
async function saveFeatureGrant(path,method,body,draft){
 if(!state||state.busy)return;
 const json=JSON.stringify(body),ticket=state.ticket;
 if(draft.pending?.json!==json)draft.pending={json,request:bridge.requestId()};
 state.busy=true;render();
 try{
  const page=await bridge.saveAccountMutation(path,{method,body:json,headers:{'Content-Type':'application/json','X-Request-ID':draft.pending.request}});
  if(!current(ticket))return;
  state.page=page;closeFeatureDraft();await bridge.accessChanged();
 }catch(error){if(current(ticket))$(featureDraft?'feature-grant-error':'accounts-error').textContent=error.message;}
 finally{if(current(ticket)){state.busy=false;render();}}
}
$('feature-role-new').onclick=()=>editFeatureGrant();
for(const id of ['feature-role-cancel','feature-dialog-close'])
 $(id).onclick=()=>{if(!state?.busy)closeFeatureDraft();};
$('feature-grant-dialog').oncancel=event=>{event.preventDefault();if(!state?.busy)closeFeatureDraft();};
$('feature-role-find').oninput=render;
for(const [id,section] of [['account-section-users','users'],['account-section-roles','roles'],['account-section-tenants','tenants']])
 $(id).onclick=()=>{state.section=section;render();};
$('feature-grant-form').onsubmit=event=>{
 event.preventDefault();
 if(!featureDraft)return;
 if(featureDraft.membersOnly){
  const {role,system,revision,members}=featureDraft;
  const path=system?'/accounts/system-roles/':'/accounts/roles/';
  const definition=system?{}:{name:role.name,grants:role.grants};
  saveFeatureGrant(path+encodeURIComponent(role.id),'PUT',{expectedRevision:revision,...definition,members:members.ids()},featureDraft);
  return;
 }
 if(featureDraft.membership){
  const selection=featureDraft.membership.value?.()??{roleIds:featureDraft.membership.ids()};
  saveFeatureGrant('/accounts/'+encodeURIComponent(featureDraft.account)+'/memberships','PUT',
   {expectedRevision:featureDraft.revision,...selection},featureDraft);
  return;
 }
 const body={expectedRevision:featureDraft.revision,grants:[]};
 for(const item of $('feature-grant-scopes').querySelectorAll('[data-feature-permission]:checked')){
  const row=item.closest('.feature-grant-row'),mode=row.querySelector('[data-grant-scope]')?.value??'ALL';
  const scope=mode==='ALL'?'ALL':'SELECTED';
  const ids=scope==='SELECTED'?featureDraft.pickers.get(item.dataset.featurePermission).ids():[];
  if(scope==='SELECTED'&&(!ids.length||mode==='SINGLE'&&ids.length!==1)){$('feature-grant-error').textContent=t('ACCOUNT_GRANTS_INVALID');return;}
  body.grants.push({permission:item.dataset.featurePermission,scope,resourceIds:ids});
 }
 if(featureDraft.account){
  saveFeatureGrant('/accounts/'+encodeURIComponent(featureDraft.account)+'/grants','PUT',body,featureDraft);
  return;
 }
 const id=$('feature-role-id').value.trim();
 body.name=$('feature-role-name').value.trim();
 if(!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(id)||!body.name){
  $('feature-grant-error').textContent=t('ACCOUNT_GRANTS_INVALID');return;
 }
 if(!featureDraft.role&&Object.hasOwn(state.page.roles,id)){
  $('feature-grant-error').textContent=t('accountRoleIdUsed');return;
 }
 body.members=featureDraft.members.ids();
 saveFeatureGrant('/accounts/roles/'+encodeURIComponent(id),'PUT',body,featureDraft);
};

function render(){
 const tenants=managedTenants();
 $('tenant-settings-nav').classList.toggle('hidden',!tenants.length);
 if(policy&&(!tenants.length||policy.id&&!tenants.some(item=>item.id===policy.id)))closeTenantSettings();
 $('accounts-nav').textContent=t('accountsTitle');$('accounts-nav').disabled=!canOpen();if(!canOpen()&&state){bridge.openPage('tasks');return;}
 document.querySelectorAll('[data-accounts-i18n]').forEach(e=>e.textContent=t(e.dataset.accountsI18n));if(!state)return;
 const managed=state.page?.mode==='MANAGED',busy=state.busy;
 const full=bridge.can('ACCOUNT_ADMIN');
 $('accounts-new').hidden=!full;
 $('accounts-view').setAttribute('aria-busy',String(busy));
 if(!state.page){
  const platform=full&&bridge.session()?.platformOnly;
  for(const section of ['users','tenants','roles']){
   const tab=$('account-section-'+section);
   tab.hidden=section!=='users'&&!platform;
   tab.setAttribute('aria-pressed',String(state.section===section));
  }
  for(const id of ['account-directory','tenant-directory','feature-roles','accounts-activation'])$(id).classList.add('hidden');
  $('accounts-mode').textContent=busy?t(platform?'tenantLoading':'pending'):'';
  $('accounts-reload').disabled=busy;
  $('accounts-new').disabled=true;
  return;
 }
 const localRatis=state.page.ratisLocalAccess===true;
 const mode=!full?'accountMembershipMode':localRatis?(managed?'accountsRatisLocal':'accountsRatisConfig'):
  state.page.authority==='SHARED'?'accountsSharedMode':managed?'accountsManagedMode':'accountsConfigMode';
 $('accounts-mode').textContent=t(mode);
 $('accounts-reload').disabled=busy;
 $('accounts-new').disabled=busy||!managed;
 $('accounts-activation').classList.toggle('hidden',managed||localRatis);
 $('accounts-activate').disabled=busy||localRatis||!$('accounts-activation-ack').checked;
 $('accounts-activation-ack').disabled=busy||localRatis;
 $('account-fields').disabled=busy;
 $('account-save').disabled=busy;
 renderFeatureRoles(managed,busy);
 renderAccountList();
 if(state.draft){$('account-edit-title').textContent=t(state.draft.title);preview();}
 $('accounts-view').querySelectorAll('dialog[open] .account-picker').forEach(picker=>picker.refreshPicker());
}
function renderAccountList(){
 if(!state)return;
 const page=state.page,root=$('accounts-list');
 for(const details of root.querySelectorAll('[data-account-grants]')){
  if(details.open)state.expandedGrants.add(details.dataset.accountGrants);
  else state.expandedGrants.delete(details.dataset.accountGrants);
 }
 root.replaceChildren();
 const managed=page?.mode==='MANAGED',shared=page?.authority==='SHARED';
 const filter=$('account-directory-filter').value,search=$('account-find').value.trim().toLocaleLowerCase();
 const roles=directoryRoles();
 for(const user of page?.users??[]){
  if(search&&![user.id,user.displayName].some(value=>value?.toLocaleLowerCase().includes(search)))continue;
  if(filter!=='ALL'&&!user.organizationEnrolled)continue;
  const memberRoles=roles.filter(role=>role.members.includes(user.id));
  const configured=[...memberRoles.flatMap(role=>role.grants),...(user.grants??[])];
  const system=systemIds(user);
  const affiliations=platformRoles()?Object.entries(page.tenants??{}).filter(([,tenant])=>tenant.members?.[user.id]):[];
  if(filter==='PENDING'&&(!user.enabled||user.deleted||system.some(role=>role!=='MEMBER')||configured.length
    ||affiliations.some(([,tenant])=>tenant.status==='ACTIVE'&&(tenant.members[user.id].some(role=>role!=='TENANT_MEMBER')
     ||tenant.selectedGrants?.[user.id]?.length))))continue;
  const card=node('section','');
  card.className='account-card subscription-card';
  const header=node('div','');header.className='account-card-heading';
  const badge=node('small',t(user.deleted?'accountDeleted':user.enabled?'accountEnabled':'accountDisabled'));badge.className='account-badge';
  header.append(node('strong',user.displayName??user.id),badge);
  card.append(header);
  if(platformRoles()){
   const badges=node('div');badges.className='platform-role-badges';
   for(const name of [...systemIds(user).map(id=>t('platform'+id)),...memberRoles.map(role=>role.name)]){
    const badge=node('small',name);badge.className='account-badge';badges.append(badge);
   }
   card.append(badges);
   if(affiliations.length){
    const block=node('div');block.className='account-tenants';block.append(node('small',t('tenantAffiliations')));
    for(const [id,tenant] of affiliations){
     const roles=tenant.members[user.id].map(role=>Object.hasOwn(tenant.customRoles??{},role)?role:t('tenant'+role));
     const line=node('p');line.append(node('strong',bridge.tenantDisplayName(id,tenant.name)),document.createTextNode(' · '+roles.join(', ')));
     if(tenant.status!=='ACTIVE')line.append(node('small',' · '+t('tenant'+tenant.status)));
     block.append(line);
    }
    card.append(block);
   }
  }else card.append(node('p',t('defaultRole'+user.role)));
  if(user.displayName&&user.displayName!==user.id)card.append(node('p',user.id));
  if(!platformRoles()&&memberRoles.length)card.append(node('p',t('featureRolesTitle')+' · '+memberRoles.map(role=>role.name).join(', ')));
  if(configured.length){
   const details=node('details',''),scopes=node('ul',''),sources=node('ul','');
   details.dataset.accountGrants=user.id;
   details.open=state.expandedGrants.has(user.id);
   for(const grant of combinedScopes(configured))scopes.append(node('li',describeGrant(grant)));
   details.append(node('summary',t('accountEffectiveGrants')),node('p',t('accountCombinedGrants')),scopes,sources);
   for(const role of memberRoles)
    for(const grant of activeGrants(role.grants))sources.append(node('li',t('accountRoleSource')+' '+role.name+' · '+describeGrant(grant)));
   for(const grant of activeGrants(user.grants??[]))sources.append(node('li',t('featureDirectGrants')+' · '+describeGrant(grant)));
   card.append(details);
  }
  if(!platformRoles()&&!['AUDITOR','MEMBER'].includes(user.role))card.append(node('p',user.taskIds===null?t('accountAll'):user.taskIds.join(', ')));
  if(shared&&(!system.includes('AUDITOR')||system.includes('ADMIN')))card.append(node('p',Array.isArray(user.nodeIds)?user.nodeIds.length?t('accountNodes')+': '+user.nodeIds.join(', '):t('accountNoNodes'):t('accountAllNodes')));
  const binding=user.externalIdentity;
  const recoveryRecorded=managed&&user.organizationLoginRecovery&&bridge.can('ACCOUNT_ADMIN');
  const canRestore=recoveryRecorded&&page.organizationLoginRecoveryAvailable;
  if(user.organizationEnrolled){
   card.append(node('p',t('accountOrganizationEnrolled')));
   let status=binding?'accountOrganizationBound':'accountOrganizationUnbound';
   if(!user.enabled)status='accountOrganizationDisabled';
   if(user.deleted){
    status=recoveryRecorded?'accountOrganizationRecoveryNeedsProvider':'accountOrganizationNoRecovery';
    if(canRestore)status='accountOrganizationRecoveryReady';
   }
   const detail=node('p',t(status),'subtle');
   detail.dataset.organizationStatus=status;
   card.append(detail);
  }
  if(binding){
   const issuer=node('p',t('accountExternalIssuer')+' · '+binding.issuer);
   const digest=node('p',t('accountExternalDigest')+' · '+binding.subjectSha256);
   issuer.className=digest.className='account-external-identity';
   card.append(issuer,digest);
  }
  if(managed&&!user.deleted){
   const actions=node('div','');
   actions.className='account-card-actions';
   if(bridge.can('ACCOUNT_ADMIN'))actions.append(button('accountEdit',()=>edit('UPDATE',user)),button('accountRotate',()=>edit('TOKEN',user)),button('accountDelete',()=>edit('DELETE',user)));
   if(page.roles!==undefined){
    if(bridge.can('ACCOUNT_ADMIN'))actions.append(button('featureDirectGrants',()=>editFeatureGrant(null,user)));
    if(platformRoles()||Object.keys(page.roles).length)actions.append(button(platformRoles()?'platformAssign':'accountRoleMembership',()=>editMemberships(user)));
   }
   if(state.page.passwordManagement)actions.append(button('accountSetPassword',()=>edit('PASSWORD',user)));
   if(state.page.externalIdentityIssuer)actions.append(button(binding?'accountExternalReplace':'accountExternalBind',()=>edit('EXTERNAL_BIND',user)));
   if(binding)actions.append(button('accountExternalRevoke',()=>edit('EXTERNAL_REVOKE',user)));
   card.append(actions);
  }else if(canRestore){
   const actions=node('div','');
   actions.className='account-card-actions';
   const restore=button('accountOrganizationRecover',()=>edit('RECOVER_ORGANIZATION_LOGIN',user));
   restore.disabled=state.busy;
   actions.append(restore);
   card.append(actions);
  }
  root.append(card);
 }
 if(page&&!root.children.length)root.append(node('p',t(search||filter!=='ALL'?'accountNoMatches':'accountEmpty')));
}
$('account-find').oninput=renderAccountList;
$('account-directory-filter').onchange=renderAccountList;
function grants(){
 const editing=['CREATE','UPDATE'].includes(state?.draft?.action);
 const roles=state?.draft?.platform?.value().systemRoles??[$('account-role').value];
 const nodeScope=$('account-node-scope'),globalNode=globalNodes(roles);
 $('account-node-grants').classList.toggle('hidden',!editing||roles.includes('AUDITOR')&&!roles.includes('ADMIN')||state?.page?.authority!=='SHARED');
 if(globalNode)nodeScope.value='ALL';
 nodeScope.disabled=globalNode;
 $('account-node-options').hidden=nodeScope.value==='ALL';
 if(editing&&state.page.authority==='SHARED'&&nodeScope.value==='SELECTED')loadPickerCatalog('nodes');
 const scope=$('account-scope'),limitedTasks=roles.includes('VIEWER')||roles.includes('OPERATOR');
 if(!limitedTasks)scope.value='ALL';
 scope.disabled=!limitedTasks;
 $('account-grants').classList.toggle('hidden',!editing||!!state.draft.platform||roles.includes('AUDITOR')||roles.includes('MEMBER'));
 const selected=scope.value==='SELECTED';
 $('account-task-options').classList.toggle('hidden',!selected);
 if(editing&&limitedTasks&&selected)loadPickerCatalog('tasks');
}
function body(){
 const d=state.draft,result={expectedRevision:d.revision};if(d.action==='CREATE')result.id=$('account-id').value.trim();
 if(d.action==='CREATE'||d.action==='UPDATE'){
  if(d.platform)Object.assign(result,d.platform.value());
  else result.role=$('account-role').value;
  result.enabled=$('account-enabled').checked;
  result.taskIds=d.platform||$('account-scope').value==='ALL'?null:d.tasks.ids();
  const name=$('account-display-name').value.trim();
  if(name!==d.originalDisplayName)result.displayName=name||null;
 }
 if((d.action==='CREATE'||d.action==='UPDATE')&&state.page.authority==='SHARED')result.nodeIds=globalNodes(result.systemRoles??[result.role])||$('account-node-scope').value==='ALL'?null:d.nodes.ids();
 if(d.action==='CREATE'||d.action==='TOKEN')result.token=$('account-token').value;
 if(d.action==='PASSWORD')result.password=$('account-password').value;
 if(d.action==='EXTERNAL_BIND'){
  result.issuer=state.page.externalIdentityIssuer;
  result.subject=$('account-external-subject').value;
 }
 if(d.action==='RECOVER_ORGANIZATION_LOGIN')result.issuer=state.page.externalIdentityIssuer;
 return result;
}
function preview(){
 if(!state?.draft)return;
 const safe=body();
 if('token' in safe){safe.tokenChanged=Boolean(safe.token);delete safe.token;}
 if('password' in safe){safe.passwordChanged=Boolean(safe.password);delete safe.password;}
 if('subject' in safe){safe.subjectProvided=Boolean(safe.subject);delete safe.subject;}
 $('account-preview').textContent=JSON.stringify({action:state.draft.action,account:state.draft.id||safe.id,...safe},null,2);
}
function edit(action,user){
 if(state.busy)return;
 cancel();
 const titles={CREATE:'accountsNew',UPDATE:'accountEdit',TOKEN:'accountRotate',PASSWORD:'accountSetPassword',DELETE:'accountDelete',
               EXTERNAL_BIND:user?.externalIdentity?'accountExternalReplace':'accountExternalBind',EXTERNAL_REVOKE:'accountExternalRevoke',RECOVER_ORGANIZATION_LOGIN:'accountOrganizationRecover'};
 closeFeatureDraft();
 const originalDisplayName=user?.displayName??'';
 state.draft={action,title:titles[action],id:user?.id,revision:state.page.revision,pending:null,originalDisplayName};
 $('account-display-name').value=originalDisplayName;
 $('account-display-row').classList.toggle('hidden',!['CREATE','UPDATE'].includes(action));
 const recoverOrganization=action==='RECOVER_ORGANIZATION_LOGIN';
 $('account-external-bind').classList.toggle('hidden',action!=='EXTERNAL_BIND');
 $('account-external-revoke').classList.toggle('hidden',action!=='EXTERNAL_REVOKE');
 $('account-organization-recovery').classList.toggle('hidden',!recoverOrganization);
 $('account-organization-recovery-record').textContent=recoverOrganization?(user.displayName||user.id):'';
 $('account-id').parentElement.classList.toggle('hidden',recoverOrganization);
 if(action==='EXTERNAL_BIND')$('account-external-issuer').value=state.page.externalIdentityIssuer;
 $('account-id').value=user?.id||'';$('account-id').disabled=action!=='CREATE';
 if(!platformRoles())$('account-role').value=user?.role||(state.page.roles===undefined?'VIEWER':'MEMBER');
 $('account-enabled').checked=user?user.enabled:true;$('account-scope').value=user?.taskIds===null?'ALL':'SELECTED';
 $('account-node-scope').value=user?Array.isArray(user.nodeIds)?'SELECTED':'ALL':'SELECTED';
 const existingNodes=user?.nodeIds??(!user&&bridge.session()?.nodeId?[bridge.session().nodeId]:[]);
 const draft=state.draft;
 if(['CREATE','UPDATE'].includes(action)){
  if(platformRoles()){
   draft.platform=platformPicker(user,()=>{grants();preview();});
   $('account-platform-roles').append(draft.platform.root);
  }
  draft.tasks=picker('tasks',user?.taskIds??[],{change:preview});
  draft.nodes=picker('nodes',existingNodes,{change:preview});
  $('account-task-options').append(draft.tasks.root);
  $('account-node-options').append(draft.nodes.root);
 }
 $('account-grants').classList.toggle('hidden',!['CREATE','UPDATE'].includes(action));$('account-role').parentElement.classList.toggle('hidden',!!draft.platform||!['CREATE','UPDATE'].includes(action));$('account-enabled').parentElement.classList.toggle('hidden',!['CREATE','UPDATE'].includes(action));$('account-token-section').classList.toggle('hidden',!['CREATE','TOKEN'].includes(action));$('account-password-section').classList.toggle('hidden',action!=='PASSWORD');$('account-delete-help').classList.toggle('hidden',action!=='DELETE');grants();
  $('account-save').dataset.accountsI18n=recoverOrganization?'accountOrganizationRecoveryConfirm':'accountSave';
 $('account-save').textContent=t($('account-save').dataset.accountsI18n);
 $('account-save').disabled=false;
 $('account-edit-title').textContent=t(draft.title);preview();
 bridge.showManagedDialog($('account-dialog'));
 $('account-edit-title').focus({preventScroll:true});
}
async function load(){
 if(!state||state.busy)return;
 const ticket=state.ticket;
 state.busy=true;cancel();closeFeatureDraft();state.catalogs={};
 $('accounts-error').textContent='';render();
 try{
  const page=await bridge.api('/accounts');
  if(!current(ticket))return;
  state.page=page;
  if((state.section==='tenants'&&(!page.tenants||page.mode!=='MANAGED'))||
     (state.section==='roles'&&page.roles===undefined))state.section='users';
 }catch(e){
  if(current(ticket))$('accounts-error').textContent=e.message;
 }finally{
  if(current(ticket)){state.busy=false;render();}
 }
}
async function submit(event){
 event.preventDefault();if(!state?.draft||state.busy)return;const ticket=state.ticket,draft=state.draft,payload=body(),secret=payload.token,self=draft.id===bridge.session()?.id;
 if('password'in payload&&Array.from(payload.password.normalize('NFC')).length<15){$('account-error').textContent=t('ACCOUNT_PASSWORD_INVALID');return;}
 if('token'in payload&&!$('account-token-saved').checked){$('account-error').textContent=t('accountSaveTokenFirst');return;}
 if(draft.action==='RECOVER_ORGANIZATION_LOGIN')payload.confirmed=true;
 if('subject' in payload&&!/^[!-~]{1,255}$/.test(payload.subject)){$('account-error').textContent=t('accountExternalSubjectInvalid');return;}
 if(payload.id&&!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(payload.id)||payload.token!==undefined&&(payload.token.length<32||payload.token.length>4096||!/^[!-~]+$/.test(payload.token))||payload.taskIds?.some(id=>!/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/.test(id))||payload.nodeIds?.some(id=>!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(id))){$('account-error').textContent=t('accountInvalid');return;}
 const json=JSON.stringify(payload);if(!draft.pending||draft.pending.json!==json)draft.pending={json,key:bridge.requestId()};state.busy=true;$('account-error').textContent='';render();
 const recoverOrganization=draft.action==='RECOVER_ORGANIZATION_LOGIN';
 const external=draft.action==='EXTERNAL_BIND'||draft.action==='EXTERNAL_REVOKE';
 const method=recoverOrganization||['CREATE','TOKEN','PASSWORD'].includes(draft.action)?'POST':draft.action==='UPDATE'||draft.action==='EXTERNAL_BIND'?'PUT':'DELETE';
 const suffix=recoverOrganization?'/organization-login-recovery':external?'/external-identity':draft.action==='TOKEN'?'/token':draft.action==='PASSWORD'?'/password':'';
 const path=draft.action==='CREATE'?'/accounts':'/accounts/'+encodeURIComponent(draft.id)+suffix;
 try{const page=await bridge.saveAccountMutation(path,{method,headers:{'Content-Type':'application/json','X-Request-ID':draft.pending.key},body:json});if(!current(ticket))return;state.page=page;cancel();bridge.notify(t(recoverOrganization?'accountOrganizationRecoverySaved':'accountSaved'));if(self&&secret)await bridge.credential(secret);else if(self&&payload.password)await bridge.passwordCredential(draft.id,payload.password);else await bridge.accessChanged();}
 catch(e){if(current(ticket))$('account-error').textContent=e.code?e.message:t(external||recoverOrganization?'accountExternalLostResponse':'accountLostResponse');}
 finally{if(current(ticket)){state.busy=false;render();}}
}
async function activate(){if(!state||state.busy||!$('accounts-activation-ack').checked)return;const ticket=state.ticket,payload=JSON.stringify({expectedRevision:state.page.revision});if(!state.activation||state.activation.body!==payload)state.activation={body:payload,key:bridge.requestId()};state.busy=true;render();try{const page=await bridge.api('/accounts/activate',{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':state.activation.key},body:payload});if(current(ticket)){state.page=page;state.activation=null;}}catch(e){if(current(ticket))$('accounts-error').textContent=e.message;}finally{if(current(ticket)){state.busy=false;render();}}}
async function open(){
 if(!canOpen())return;
 bridge.openPage('accounts');
 if(state)return;
 state={ticket:++generation,page:null,draft:null,busy:false,expandedGrants:new Set(),section:bridge.session()?.platformOnly?'tenants':'users',catalogs:{}};
 await load();
}
$('accounts-nav').onclick=open;$('accounts-reload').onclick=load;$('accounts-new').onclick=()=>edit('CREATE');$('accounts-activate').onclick=activate;$('accounts-activation-ack').onchange=render;$('account-form').onsubmit=submit;for(const id of ['account-cancel','account-dialog-close'])$(id).onclick=()=>{if(!state?.busy)cancel();};
$('account-dialog').oncancel=event=>{event.preventDefault();if(!state?.busy)cancel();};
$('account-generate').onclick=()=>{$('account-token').value=Array.from(crypto.getRandomValues(new Uint8Array(32)),n=>n.toString(16).padStart(2,'0')).join('');$('account-token-saved').checked=false;preview();};$('account-show-token').onclick=()=>{$('account-token').type=$('account-token').type==='password'?'text':'password';};$('account-role').onchange=()=>{grants();preview();};$('account-scope').onchange=()=>{grants();preview();};$('account-node-scope').onchange=()=>{grants();preview();};for(const id of ['account-id','account-display-name','account-enabled','account-token','account-password','account-external-subject'])$(id).addEventListener('input',()=>{if(id==='account-token')$('account-token-saved').checked=false;preview();});
window.RivomeshAccounts={open,close,savingTenant:id=>policy?.id===id&&!!policy?.restore,closeTenantSettings,render,translate:render};render();
})();
