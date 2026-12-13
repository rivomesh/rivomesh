(()=>{'use strict';
const bridge=window.RivomeshConfiguration,$=id=>document.getElementById(id),t=key=>bridge.t(key);
bridge.register({accountsSharedMode:'共享账号与会话权威已启用，所有入口使用同一目录；账号变更会撤销全部共享会话。任务操作范围仍以任务控制档案为准。',accountNodeScope:'可访问节点',accountSelectedNodes:'指定节点',accountAllNodes:'所有当前及未来节点',accountNodeHelp:'指定列表为空时没有节点任务权限。选择所有节点会扩展可访问范围。',accountNoNodes:'没有节点任务权限',ACCOUNT_NODE_SCOPE_INVALID:'节点范围无效：请填写唯一、合法的节点ID，ADMIN不能限制节点。',accountNodes:'节点',accountsTitle:'账号与授权',accountsReload:'刷新账号',accountsNew:'新增账号',accountsConfigMode:'当前使用部署配置。启用界面管理后，持久账号目录成为权限来源，重启不会用旧配置覆盖。',accountsManagedMode:'界面管理已启用。请协调备份控制状态与审计库；丢失全部管理员令牌时使用离线恢复命令。',accountsActivateAck:'我已核对下方账号，并了解启用后由持久目录管理权限。',accountsActivate:'启用界面管理',accountId:'账号标识',accountRole:'角色',accountEnabled:'允许登录',accountScope:'任务范围',accountSelected:'指定任务',accountAll:'所有当前及未来任务',accountScopeHelp:'指定任务列表为空时没有任务权限。ADMIN 必须拥有全局范围。',accountNewToken:'新访问令牌',accountGenerate:'生成随机令牌',accountShowToken:'显示 / 隐藏令牌',accountTokenHelp:'请在提交前保存新令牌；服务端只保存摘要，之后不能取回。轮换会立即使旧令牌失效。',accountTokenSaved:'我已保存新令牌',accountEdit:'编辑角色与范围',accountRotate:'轮换令牌',accountDelete:'删除账号',accountDeleteHelp:'删除后禁止登录并保留审计身份；此 ID 不能重新分配。最后一个可用管理员不能删除。',accountSave:'提交变更',accountDeleted:'已删除',accountDisabled:'已停用',accountEmpty:'尚无账号',accountSaveTokenFirst:'请先保存新令牌并勾选确认。',accountInvalid:'请检查账号、令牌及任务范围。',accountSaved:'账号变更已持久保存。',accountLostResponse:'结果尚未确认，请保留新令牌并使用同一请求重试。若轮换自己的令牌后旧令牌失效，请用已保存的新令牌登录。',ACCOUNTS_REVISION_CHANGED:'账号目录已被其他管理员修改，请刷新后重新核对。',AUTHORIZATION_CHANGED:'权限已变化，请刷新后重试。',ACCOUNT_MANAGEMENT_NOT_ENABLED:'请先核对并启用界面账号管理。',ACCOUNT_LAST_ADMIN:'必须保留至少一个可用的全局管理员。',ACCOUNT_EXISTS:'账号 ID 已使用或保留，不能重新分配。',ACCOUNT_DELETED:'账号已删除，不能重新启用。',ACCOUNT_TOKEN_COLLISION:'此令牌已分配给其他身份，请生成新令牌。',ACCOUNT_TOKEN_INVALID:'新令牌需要至少32个可见ASCII字符。',ACCOUNT_SCOPE_INVALID:'任务范围无效；不能使用通配符或限定ADMIN范围。',ACCOUNT_NOT_FOUND:'账号不存在。',ACCOUNT_LIMIT:'账号目录已达上限（含保留身份）。'},
{accountsSharedMode:'Shared identity/session authority is enabled. Every endpoint uses this directory; account changes revoke all shared sessions. Task routing still follows its control profile.',accountNodeScope:'Accessible nodes',accountSelectedNodes:'Selected nodes',accountAllNodes:'All current and future nodes',accountNodeHelp:'An empty selection grants no node-task access. Selecting all nodes extends access.',accountNoNodes:'No node-task access',ACCOUNT_NODE_SCOPE_INVALID:'Invalid node scope. Use unique valid IDs; ADMIN cannot be node-scoped.',accountNodes:'Nodes',accountsTitle:'Accounts and grants',accountsReload:'Reload accounts',accountsNew:'New account',accountsConfigMode:'Deployment configuration is authoritative. Activation makes the durable directory authoritative; restart will not overwrite it with old configuration.',accountsManagedMode:'Managed accounts are enabled. Coordinate controller/audit backups. If all administrator tokens are lost, use offline access recovery.',accountsActivateAck:'I reviewed these identities and understand that the durable directory will manage access.',accountsActivate:'Enable managed accounts',accountId:'Account ID',accountRole:'Role',accountEnabled:'Allow sign-in',accountScope:'Task scope',accountSelected:'Selected tasks',accountAll:'All current and future tasks',accountScopeHelp:'An empty selected list grants no task access. ADMIN requires global scope.',accountNewToken:'New access token',accountGenerate:'Generate random token',accountShowToken:'Show / hide token',accountTokenHelp:'Save the token before submitting. The server stores only its digest and cannot retrieve it. Rotation immediately revokes the old token.',accountTokenSaved:'I saved the new token',accountEdit:'Edit role and grants',accountRotate:'Rotate token',accountDelete:'Delete account',accountDeleteHelp:'Sign-in is revoked and the audit identity is retained. This ID cannot be reassigned. The last enabled administrator cannot be deleted.',accountSave:'Apply change',accountDeleted:'Deleted',accountDisabled:'Disabled',accountEmpty:'No accounts',accountSaveTokenFirst:'Save the new token and acknowledge it first.',accountInvalid:'Check the account ID, token and task scope.',accountSaved:'Account change durably saved.',accountLostResponse:'Outcome is unconfirmed. Keep the new token and retry the same request. If your own rotation revoked the old token, sign in with the saved new one.',ACCOUNTS_REVISION_CHANGED:'Another administrator changed the directory. Reload and review again.',AUTHORIZATION_CHANGED:'Authorization changed. Refresh and retry.',ACCOUNT_MANAGEMENT_NOT_ENABLED:'Review and enable managed accounts first.',ACCOUNT_LAST_ADMIN:'Keep at least one enabled global administrator.',ACCOUNT_EXISTS:'This ID is used or retained and cannot be reassigned.',ACCOUNT_DELETED:'This identity was deleted and cannot be re-enabled.',ACCOUNT_TOKEN_COLLISION:'This token belongs to another identity. Generate a new one.',ACCOUNT_TOKEN_INVALID:'A new token needs at least32 visible ASCII characters.',ACCOUNT_SCOPE_INVALID:'Invalid scope. Wildcards and scoped ADMIN identities are not allowed.',ACCOUNT_NOT_FOUND:'Account not found.',ACCOUNT_LIMIT:'Account directory limit reached, including retained identities.'});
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
 for(const id of ['account-preview','account-error','account-task-options','account-node-options']){clearPickers($(id));$(id).replaceChildren();}
}
function close(){
 cancel();closeFeatureDraft();generation++;state=null;
 for(const id of ['account-find','feature-role-find','account-id'])$(id).value='';
 for(const id of ['accounts-list','feature-role-list','accounts-error','accounts-mode'])$(id).replaceChildren();
 $('account-directory-filter').value='ALL';$('accounts-activation-ack').checked=false;
}
function button(label,handler){const b=node('button',t(label));b.type='button';b.disabled=state.busy;b.onclick=handler;return b;}
bridge.register({
 sessionEffective:'当前登录策略',sessionRememberOn:'记住浏览器已开启',sessionRememberOff:'记住浏览器已关闭',
 oidcEligibility:'组织登录配置需要托管账号、浏览器会话和已配置的控制台地址。',
 oidcDeploymentEnabled:'当前组织登录由部署配置启用。',oidcBlocked_RATIS_MANAGED_ACCOUNTS:'启用 Ratis 托管账号',
 oidcBlocked_BROWSER_SESSIONS:'启用浏览器会话',oidcBlocked_LOCAL_MANAGED_ACCOUNTS:'启用本机账号管理',oidcBlocked_HTTPS_PUBLIC_ORIGIN:'配置 HTTPS 地址，或在单机开发环境使用本机 HTTP 地址',
 oidcMissingRequirements:'页面配置还需要'
},{
 sessionEffective:'Effective sign-in policy',sessionRememberOn:'Remember browser is on',sessionRememberOff:'Remember browser is off',
 oidcEligibility:'Organization sign-in settings require managed accounts, browser sessions and a configured console origin.',
 oidcDeploymentEnabled:'Organization sign-in is enabled by deployment configuration.',oidcBlocked_RATIS_MANAGED_ACCOUNTS:'enable Ratis-managed accounts',
 oidcBlocked_BROWSER_SESSIONS:'enable browser sessions',oidcBlocked_LOCAL_MANAGED_ACCOUNTS:'enable local account management',oidcBlocked_HTTPS_PUBLIC_ORIGIN:'configure an HTTPS origin or use loopback HTTP in standalone development',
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
 featureRolesTitle:'角色列表',featureRoleName:'角色名称',featureDirectGrants:'直接授权',
 featureGrantTasksRead:'同步任务 · 只读',featureGrantTasksControl:'同步任务 · 运行控制',
 featureGrantTasksCreate:'同步任务 · 新建',featureGrantConnectionsUse:'连接 · 用于新任务',
 featureGrantConnectionsCreate:'连接 · 新建',featureGrantConnectionsControl:'连接 · 修改显示名称',
 featureGrantWorkspaceRead:'数据工作区 · 只读',
 featureGrantWorkspaceSubmit:'数据工作区 · 提交变更（含同连接查询、执行自己已批准的变更）',featureGrantWorkspaceApprove:'数据工作区 · 审批变更',
 featureGrantWorkspaceDirect:'数据工作区 · 直接执行 SQL 变更（含同连接查询）',
 featureGrantAuditRead:'安全审计 · 查看和导出摘要',featureGrantAuditDetail:'安全审计 · 查看原始 SQL 和结果（需要摘要权限）',
 featureGrantConnectorsRead:'连接器能力 · 只读',featureGrantNodesRead:'节点目录 · 只读',featureGrantNodesManage:'节点目录 · 管理运行参数',featureGrantSessionPolicy:'系统设置 · 管理登录会话策略',featureGrantSessionRevocation:'系统设置 · 撤销全部浏览器会话',featureGrantCredentialRotation:'连接 · 轮换指定角色凭据',ACCOUNT_MIGRATION_REQUIRED:'请先升级集群授权目录，再修改角色。',featureGrantConnectionTests:'连接 · 测试登录',featureGrantConnectionConfiguration:'连接 · 编辑角色设置',featureGrantConnectionsRead:'连接 · 查看状态',featureGrantConnectionsArchive:'连接 · 归档与恢复',featureGrantGuideRead:'运维指引 · 只读',featureScopeAll:'全部（包含后续新增）',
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
 featureRolesTitle:'Roles',featureRoleName:'Role name',featureDirectGrants:'Direct grants',
 featureGrantTasksRead:'Sync tasks · Read',featureGrantTasksControl:'Sync tasks · Run control',
 featureGrantTasksCreate:'Sync tasks · Create',featureGrantConnectionsUse:'Connections · Bind to new tasks',
 featureGrantConnectionsCreate:'Connections · Create',featureGrantConnectionsControl:'Connections · Rename',
 featureGrantWorkspaceRead:'Data workspace · Read only',
 featureGrantWorkspaceSubmit:'Data workspace · Submit changes (includes querying this connection and executing your approved changes)',featureGrantWorkspaceApprove:'Data workspace · Review changes',
 featureGrantWorkspaceDirect:'Data workspace · Execute SQL changes directly (includes querying this connection)',
 featureGrantAuditRead:'Security audit · Read and export summaries',featureGrantAuditDetail:'Security audit · Read original SQL and results (requires summary access)',
 featureGrantConnectorsRead:'Connector capabilities · Read',featureGrantNodesRead:'Nodes · Read only',featureGrantNodesManage:'Nodes · Manage runtime settings',featureGrantSessionPolicy:'System settings · Manage browser session policy',featureGrantSessionRevocation:'System settings · Revoke all browser sessions',featureGrantCredentialRotation:'Connections · Rotate role credentials',ACCOUNT_MIGRATION_REQUIRED:'Upgrade the cluster authorization directory before editing roles.',featureGrantConnectionTests:'Connections · Test sign-in',featureGrantConnectionConfiguration:'Connections · Edit role settings',featureGrantConnectionsRead:'Connections · Read status',featureGrantConnectionsArchive:'Connections · Archive and restore',featureGrantGuideRead:'Operations guide · Read',featureScopeAll:'All (including future resources)',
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
 accountWriteUnsupported:'此数据库产品暂不支持受控变更',accountSystemRole:'系统角色',accountCustomRoles:'自定义角色',accountCustomRoleType:'自定义角色',defaultRoleType:'系统角色',defaultRoleVIEWER:'查看者',defaultRoleOPERATOR:'操作员',defaultRoleADMIN:'管理员',
 defaultRoleAUDITOR:'审计员',defaultRoleMEMBER:'成员',defaultRoleNoGrants:'初始无功能权限，可通过角色或直接授权获得权限。',
 defaultRoleTaskConfig:'同步任务 · 配置',defaultRoleAccountAdmin:'账号与授权 · 管理',
 defaultRoleAdminExtra:'管理连接与系统设置，使用节点已启用的数据工作区和运维功能。',
 defaultRoleTaskScope:'账号配置可进一步限制任务范围。'
},{
 accountWriteUnsupported:'This database product does not support approved changes yet',accountSystemRole:'System role',accountCustomRoles:'Custom roles',accountCustomRoleType:'Custom role',defaultRoleType:'System role',defaultRoleVIEWER:'Viewer',defaultRoleOPERATOR:'Operator',defaultRoleADMIN:'Administrator',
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
  const label=t(pickerLabels[kind]);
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
 accountDirectoryUpgrade:'升级授权目录',accountDirectoryUpgradeHelp:'集群授权目录需要升级后才能修改角色。',
 accountDirectoryUpgradeConfirm:'将授权合并到角色列表并保留成员和授权范围。升级会撤销现有浏览器会话。继续升级？',
 ACCOUNT_MIGRATION_NODE_LIST_REQUIRED:'部署配置缺少完整的集群节点清单。',
 ACCOUNT_MIGRATION_ARTIFACT_REQUIRED:'当前部署未报告构建校验值。',
 ACCOUNT_MIGRATION_MIXED_ARTIFACTS:'集群节点的构建版本不一致。请完成滚动升级后重试。',
 ACCOUNT_PERMISSION_ROLLOUT_BLOCKED:'权限变更正在等待集群控制节点完成升级。请检查节点目录中的构建版本后重试。',
 ACCOUNT_MIGRATION_NODE_UNAVAILABLE:'节点尚未全部就绪。',
 ACCOUNT_MIGRATION_VOTER_CONFIGURATION_CHANGED:'投票成员与确认的清单不一致，请核对当前成员后重试。'
},{
 accountDirectoryUpgrade:'Upgrade authorization directory',accountDirectoryUpgradeHelp:'Upgrade the cluster authorization directory before changing roles.',
 accountDirectoryUpgradeConfirm:'The upgrade combines grants in the role directory and keeps their members and scopes. Existing browser sessions will be revoked. Continue?',
 ACCOUNT_MIGRATION_NODE_LIST_REQUIRED:'The deployment configuration needs the complete cluster node list.',
 ACCOUNT_MIGRATION_ARTIFACT_REQUIRED:'This deployment did not report a build checksum.',
 ACCOUNT_MIGRATION_MIXED_ARTIFACTS:'Nodes are running different builds. Finish the rolling upgrade and retry.',
 ACCOUNT_PERMISSION_ROLLOUT_BLOCKED:'Permission changes are waiting for the controller upgrade to finish. Check the builds in the node directory and retry.',
 ACCOUNT_MIGRATION_NODE_UNAVAILABLE:'Some nodes are unavailable.',
 ACCOUNT_MIGRATION_VOTER_CONFIGURATION_CHANGED:'Check the confirmed voting members before retrying.'
});
const directoryUpgradeRequired=()=>Boolean(state?.page?.authority==='SHARED'&&state.page.roleDirectoryUpgradeRequired);

async function upgradeDirectory(){
 if(!state||state.busy)return;
 const ticket=state.ticket;
 state.busy=true;render();$('accounts-error').textContent='';
 try{
  const path='/accounts/authorization-migration', plan=await bridge.api(path);
  if(!current(ticket))return;
  if(!plan.eligible){
   $('accounts-error').textContent=plan.blocker?t(plan.blocker):t('ACCOUNTS_REVISION_CHANGED');
   return;
  }
  if(!window.confirm(t('accountDirectoryUpgradeConfirm')))return;
  const body=JSON.stringify({expectedRevision:plan.expectedRevision});
  if(state.upgrade?.body!==body)state.upgrade={body,id:bridge.requestId()};
  const page=await bridge.api(path,{method:'POST',body,
   headers:{'Content-Type':'application/json','X-Request-ID':state.upgrade.id}});
  if(!current(ticket))return;
  state.page=page;state.upgrade=null;
  await bridge.refresh();
 }catch(error){if(current(ticket))$('accounts-error').textContent=error.message;}
 finally{if(current(ticket)){state.busy=false;render();}}
}
$('account-directory-upgrade-action').onclick=upgradeDirectory;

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
 $('feature-role-save').disabled=state.busy||directoryUpgradeRequired();
 if(!featureDraft)return;
 const title=featureDraft.membership?'accountRoleMembership':featureDraft.account?'featureDirectGrants':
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
function editMemberships(account){
 if(state.busy)return;
 cancel();closeFeatureDraft();
 const roles=picker('roles',Object.entries(state.page.roles).filter(([,role])=>role.members.includes(account.id)).map(([id])=>id),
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
function renderFeatureRoles(managed,busy){
 const available=state.page?.roles!==undefined;
 const active=available&&state.section==='roles';
 $('feature-roles').classList.toggle('hidden',!active);
 $('account-directory').classList.toggle('hidden',active);
 $('account-section-roles').hidden=!available;
 $('account-section-users').setAttribute('aria-pressed',String(!active));
 $('account-section-roles').setAttribute('aria-pressed',String(active));
 $('feature-role-new').hidden=!bridge.can('ACCOUNT_ADMIN');
 $('feature-role-new').disabled=busy||!managed||directoryUpgradeRequired();
 syncFeatureEditor();
 const list=$('feature-role-list');list.replaceChildren();
 const search=$('feature-role-find').value.trim().toLocaleLowerCase();
 const matches=(id,name)=>[id,name].some(value=>value.toLocaleLowerCase().includes(search));
 for(const {id,permissions} of state.page?.defaultRoles??[]){
  const name=t('defaultRole'+id);
  if(!matches(id,name))continue;
  const card=roleCard(name,id,permissions.map(permission=>({permission,scope:'ALL'})),'defaultRoleType');
  card.dataset.systemRole=id;
  if(!permissions.length)card.append(node('p',t('defaultRoleNoGrants')));
  if(id==='ADMIN')card.append(node('p',t('defaultRoleAdminExtra')));
  if(id==='VIEWER'||id==='OPERATOR')card.append(node('p',t('defaultRoleTaskScope')));
  list.append(card);
 }
 for(const role of directoryRoles()){
  if(!matches(role.id,role.name))continue;
  const card=roleCard(role.name,role.id,role.grants,'accountCustomRoleType');
  if(role.members.length)card.append(node('p',t('roleMembers')+' · '+role.members.join(', ')));
  if(managed&&bridge.can('ACCOUNT_ADMIN')){
   const actions=node('div','');actions.className='account-card-actions';
   actions.append(button('roleEdit',()=>editFeatureGrant(role)),button('roleDelete',()=>{
    if(!directoryUpgradeRequired()&&window.confirm(t('featureRoleDelete')))saveFeatureGrant('/accounts/roles/'+encodeURIComponent(role.id),'DELETE',{expectedRevision:state.page.revision},{});
   }));
   actions.lastElementChild.disabled=busy||directoryUpgradeRequired();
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
for(const [id,section] of [['account-section-users','users'],['account-section-roles','roles']])
 $(id).onclick=()=>{state.section=section;render();};
$('feature-grant-form').onsubmit=event=>{
 event.preventDefault();
 if(!featureDraft)return;
 if(featureDraft.membership){
  const roleIds=featureDraft.membership.ids();
  saveFeatureGrant('/accounts/'+encodeURIComponent(featureDraft.account)+'/memberships','PUT',
   {expectedRevision:featureDraft.revision,roleIds},featureDraft);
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
 $('accounts-nav').textContent=t('accountsTitle');$('accounts-nav').disabled=!canOpen();if(!canOpen()&&state){bridge.openPage('tasks');return;}
 document.querySelectorAll('[data-accounts-i18n]').forEach(e=>e.textContent=t(e.dataset.accountsI18n));if(!state)return;
 const managed=state.page?.mode==='MANAGED',busy=state.busy;
 const full=bridge.can('ACCOUNT_ADMIN');
 $('accounts-new').hidden=!full;
 $('account-directory-upgrade').classList.toggle('hidden',!full||!directoryUpgradeRequired());
 $('account-directory-upgrade-action').disabled=busy;
 $('accounts-mode').textContent=t(!full?'accountMembershipMode':state.page?.authority==='SHARED'?'accountsSharedMode':managed?'accountsManagedMode':'accountsConfigMode');$('accounts-reload').disabled=busy;$('accounts-new').disabled=busy||!managed;$('accounts-activation').classList.toggle('hidden',managed||!state.page);$('accounts-activate').disabled=busy||!$('accounts-activation-ack').checked;$('accounts-activation-ack').disabled=busy;$('account-fields').disabled=busy;
 $('account-save').disabled=busy||state.draft?.action==='UPDATE'&&directoryUpgradeRequired();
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
  if(filter==='PENDING'&&(!user.enabled||user.deleted||user.role!=='MEMBER'||configured.length))continue;
  const card=node('section','');
  card.className='account-card subscription-card';
  const header=node('div','');header.className='account-card-heading';
  const badge=node('small',t(user.deleted?'accountDeleted':user.enabled?'accountEnabled':'accountDisabled'));badge.className='account-badge';
  header.append(node('strong',user.displayName??user.id),badge);
  card.append(header,node('p',t('defaultRole'+user.role)));
  if(user.displayName&&user.displayName!==user.id)card.append(node('p',user.id));
  if(memberRoles.length)card.append(node('p',t('featureRolesTitle')+' · '+memberRoles.map(role=>role.name).join(', ')));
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
  if(!['AUDITOR','MEMBER'].includes(user.role))card.append(node('p',user.taskIds===null?t('accountAll'):user.taskIds.join(', ')));
  if(shared&&user.role!=='AUDITOR')card.append(node('p',Array.isArray(user.nodeIds)?user.nodeIds.length?t('accountNodes')+': '+user.nodeIds.join(', '):t('accountNoNodes'):t('accountAllNodes')));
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
    if(Object.keys(page.roles).length)actions.append(button('accountRoleMembership',()=>editMemberships(user)));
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
 const role=$('account-role').value,editing=['CREATE','UPDATE'].includes(state?.draft?.action);
 const nodeScope=$('account-node-scope'),globalNode=['ADMIN','AUDITOR'].includes(role);
 $('account-node-grants').classList.toggle('hidden',!editing||role==='AUDITOR'||state?.page?.authority!=='SHARED');
 if(globalNode)nodeScope.value='ALL';
 nodeScope.disabled=globalNode;
 $('account-node-options').hidden=nodeScope.value==='ALL';
 if(editing&&state.page.authority==='SHARED'&&nodeScope.value==='SELECTED')loadPickerCatalog('nodes');
 const scope=$('account-scope'),limitedTasks=role==='VIEWER'||role==='OPERATOR';
 if(!limitedTasks)scope.value='ALL';
 scope.disabled=!limitedTasks;
 $('account-grants').classList.toggle('hidden',!editing||['AUDITOR','MEMBER'].includes(role));
 const selected=scope.value==='SELECTED';
 $('account-task-options').classList.toggle('hidden',!selected);
 if(editing&&limitedTasks&&selected)loadPickerCatalog('tasks');
}
function body(){
 const d=state.draft,result={expectedRevision:d.revision};if(d.action==='CREATE')result.id=$('account-id').value.trim();
 if(d.action==='CREATE'||d.action==='UPDATE'){
  result.role=$('account-role').value;result.enabled=$('account-enabled').checked;
  result.taskIds=['ADMIN','AUDITOR','MEMBER'].includes(result.role)||$('account-scope').value==='ALL'?null:d.tasks.ids();
 }
 if(d.action==='CREATE'||d.action==='UPDATE'){
  const name=$('account-display-name').value.trim();
  if(name!==d.originalDisplayName)result.displayName=name||null;
 }
 if((d.action==='CREATE'||d.action==='UPDATE')&&state.page.authority==='SHARED')result.nodeIds=['ADMIN','AUDITOR'].includes(result.role)||$('account-node-scope').value==='ALL'?null:d.nodes.ids();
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
 $('account-id').value=user?.id||'';$('account-id').disabled=action!=='CREATE';$('account-role').value=user?.role||(state.page.roles===undefined?'VIEWER':'MEMBER');$('account-enabled').checked=user?user.enabled:true;$('account-scope').value=user?.taskIds===null?'ALL':'SELECTED';
 $('account-node-scope').value=user?Array.isArray(user.nodeIds)?'SELECTED':'ALL':'SELECTED';
 const existingNodes=user?.nodeIds??(!user&&bridge.session()?.nodeId?[bridge.session().nodeId]:[]);
 const draft=state.draft;
 if(['CREATE','UPDATE'].includes(action)){
  draft.tasks=picker('tasks',user?.taskIds??[],{change:preview});
  draft.nodes=picker('nodes',existingNodes,{change:preview});
  $('account-task-options').append(draft.tasks.root);
  $('account-node-options').append(draft.nodes.root);
 }
 $('account-grants').classList.toggle('hidden',!['CREATE','UPDATE'].includes(action));$('account-role').parentElement.classList.toggle('hidden',!['CREATE','UPDATE'].includes(action));$('account-enabled').parentElement.classList.toggle('hidden',!['CREATE','UPDATE'].includes(action));$('account-token-section').classList.toggle('hidden',!['CREATE','TOKEN'].includes(action));$('account-password-section').classList.toggle('hidden',action!=='PASSWORD');$('account-delete-help').classList.toggle('hidden',action!=='DELETE');grants();
  $('account-save').dataset.accountsI18n=recoverOrganization?'accountOrganizationRecoveryConfirm':'accountSave';
 $('account-save').textContent=t($('account-save').dataset.accountsI18n);
 $('account-save').disabled=action==='UPDATE'&&directoryUpgradeRequired();
 $('account-edit-title').textContent=t(draft.title);preview();
 bridge.showManagedDialog($('account-dialog'));
 $('account-edit-title').focus({preventScroll:true});
}
async function load(){if(!state||state.busy)return;const ticket=state.ticket;state.busy=true;cancel();closeFeatureDraft();state.catalogs={};render();try{const page=await bridge.api('/accounts');if(!current(ticket))return;state.page=page;$('accounts-error').textContent='';}catch(e){if(current(ticket))$('accounts-error').textContent=e.message;}finally{if(current(ticket)){state.busy=false;render();}}}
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
 state={ticket:++generation,page:null,draft:null,busy:false,expandedGrants:new Set(),section:'users',catalogs:{}};
 await load();
}
$('accounts-nav').onclick=open;$('accounts-reload').onclick=load;$('accounts-new').onclick=()=>edit('CREATE');$('accounts-activate').onclick=activate;$('accounts-activation-ack').onchange=render;$('account-form').onsubmit=submit;for(const id of ['account-cancel','account-dialog-close'])$(id).onclick=()=>{if(!state?.busy)cancel();};
$('account-dialog').oncancel=event=>{event.preventDefault();if(!state?.busy)cancel();};
$('account-generate').onclick=()=>{$('account-token').value=Array.from(crypto.getRandomValues(new Uint8Array(32)),n=>n.toString(16).padStart(2,'0')).join('');$('account-token-saved').checked=false;preview();};$('account-show-token').onclick=()=>{$('account-token').type=$('account-token').type==='password'?'text':'password';};$('account-role').onchange=()=>{grants();preview();};$('account-scope').onchange=()=>{grants();preview();};$('account-node-scope').onchange=()=>{grants();preview();};for(const id of ['account-id','account-display-name','account-enabled','account-token','account-password','account-external-subject'])$(id).addEventListener('input',()=>{if(id==='account-token')$('account-token-saved').checked=false;preview();});
window.RivomeshAccounts={open,close,render,translate:render};render();
})();
