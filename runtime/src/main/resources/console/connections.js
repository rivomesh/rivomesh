(()=>{
'use strict';
const bridge=window.RivomeshConfiguration,$=id=>document.getElementById(id),t=bridge.t;
bridge.register({
 connectionRename:'修改显示名称',connectionRevokeCreator:'撤销创建者权限',
 connectionRevokeCreatorQuestion:'撤销创建者对此连接的默认权限？从其他角色获得的授权仍然有效。',
 connectionTenantCaHelp:'填写网络 JDBC 地址，可选择当前租户的 CA 版本。其他连接参数不受支持。',
 connectionDelegatedHelp:'填写数据库的网络 JDBC 地址，不带附加参数。选择此连接的用途后，管理员可单独授权任务绑定或数据工作区访问。',
 connectionOptionalCredential:'密码或令牌（可选）',connectionOptionalUsername:'数据库账号（可选）',
 CONNECTION_DELEGATED_ENDPOINT_INVALID:'请输入此产品的网络 JDBC 地址，包含主机和数据库名，且不附带连接参数。'
},{
 connectionRename:'Rename',connectionRevokeCreator:'Revoke creator access',
 connectionRevokeCreatorQuestion:'Revoke the default access granted to the creator? Grants from other roles stay active.',
 connectionTenantCaHelp:'Enter a network JDBC address and optionally select a CA version from this tenant. Other connection options are not supported.',
 connectionDelegatedHelp:'Enter a JDBC network address without additional parameters. Administrators can grant task binding or data workspace access separately.',
 connectionOptionalCredential:'Password or token (optional)',connectionOptionalUsername:'Database account (optional)',
 CONNECTION_DELEGATED_ENDPOINT_INVALID:'Enter a JDBC network address for this product with a host and database name. Omit connection parameters.'
});
bridge.register({
 connections:'连接',connectionOverview:'连接目录',connectionCreate:'添加连接',connectionEdit:'编辑',
 connectionId:'连接标识',connectionName:'显示名称',connectionProduct:'产品',connectionUsername:'账号',
 connectionEndpoint:'连接地址',connectionCredential:'密码或令牌',connectionClear:'清除已保存的凭据',
 connectionEditTitle:'编辑连接',connectionCancel:'取消',connectionIdFixed:'创建后不能修改。',
 connectionConfigureRole:'编辑角色设置',connectionRoleSettingsHelp:'留空清除对应默认设置。保存后生成连接修订，已有任务可通过连接修订流程应用。',
 connectionRotateCredential:'更新连接凭据',connectionCredentialRevisionHelp:'保存会生成新连接修订。已有任务需通过连接修订流程应用新凭据。',
 connectionCredentialHelp:'留空会沿用已保存的凭据。',
 connectionCredentialPresent:'已保存',
 connectionCredentialRemoving:'保存后将清除当前凭据。',
 connectionCredentialChanged:'地址或账号已修改，请重新填写凭据或勾选清除。',
 connectionUsage:'连接用途',connectionRoleHelp:'源端和目标端共用连接账号。支持数据工作区的连接可直接按账号权限使用，无需勾选同步用途。',
 connectionRoleEnabled:'已启用',connectionRoleDisabled:'未启用',connectionRoleRequired:'当前任务必需',
 connectionEnableSource:'作为同步源',connectionEnableSink:'作为同步目标',
 connectionSourceDatabase:'检查源数据库（可选）',
 connectionBusinessSchema:'默认目标 schema（可选）',connectionManagementSchema:'默认管理 schema（可选）',
 CONNECTION_ROLES_INVALID:'至少选择一种可用的连接用途，并核对该用途的参数。',
 CONNECTION_ROLE_DISABLED:'这个连接尚未启用所需的用途。请编辑连接后再试。',
 CONNECTION_ROLE_UNAVAILABLE:'这个产品的该用途暂不可用。请查看适配器能力。',
 connectionSave:'保存连接',connectionSaved:'连接已保存。',connectionReload:'刷新连接',connectionNext:'下一页',
 connectionPrevious:'上一页',connectionPages:'连接分页',
 connectionEmpty:'尚未添加连接。可以先保存连接地址及账号。',connectionClose:'关闭',
 connectionOpenSite:'访问产品官网',connectionBrandCredits:'产品标识来源与归属',

 connectionChooseSaved:'选择已保存的连接',
 connectionJournalChoice:'日志数据库连接',connectionWizardRetry:'重试加载连接',connectionWizardMore:'加载更多连接',
 connectionSourceChoice:'源连接',connectionTargetChoice:'目标连接',
 CONNECTION_BINDING_INVALID:'请核对连接标识、修订和目标映射。',
 CONNECTION_PRODUCT_MISMATCH:'所选连接与源或目标产品不匹配。',
 connection_UNTESTED:'待测试',connection_REACHABLE:'连接通过',connection_FAILED:'连接失败',
 connectionTest:'从当前节点测试',connectionTesting:'测试中',connectionTestNode:'测试节点',
 connection_JOURNAL:'日志库',connectionEnableJournal:'用于同步日志',connectionTestJournal:'测试日志库登录',
 connectionTestSource:'测试源端登录',connectionTestSink:'测试目标端登录',connectionTestShared:'共享登录',
 connectionTestRevision:'连接修订',connectionTestObservedAt:'测试时间',
 connectionProbeExecutor:'连接操作执行节点',connectionProbeCurrent:'当前控制台节点',connectionProbeMoreNodes:'加载更多节点',
 connectionTestIdentity:'检查数据库身份',connectionIdentityVerified:'数据库身份已验证',
 connectionIdentityOnly:'支持数据库身份检查。分布式写入待验证。',
 connectionHistory:'测试历史',connectionLatency:'测试耗时',
 connectionHistoryNode:'当前节点记录的测试耗时。',connectionDay:'最近 24 小时',
 connectionWeek:'最近 7 天',connectionMonth:'最近 30 天',
 CONNECTION_REACHABLE:'登录及连接通过',CONNECTION_TIMEOUT:'等待连接超时',
 CONNECTION_AUTHENTICATION_REJECTED:'源服务拒绝登录，请核对账号和凭据。',
 CONNECTION_NETWORK_UNAVAILABLE:'当前执行节点无法访问该地址。请检查主机和端口。同一 Docker 网络使用数据库服务名；Docker Desktop 访问宿主机端口时使用 host.docker.internal。',
 CONNECTION_DRIVER_UNAVAILABLE:'当前节点缺少对应的 JDBC 驱动。',
 CONNECTION_PROBE_FAILED:'连接初始化失败。请检查服务地址与连接参数。',
 CONNECTION_PROBE_BUSY:'本节点正在处理其他连接测试，请稍后重试。',
 CONNECTION_EXECUTOR_INVALID:'请选择有效的连接测试节点。',
 CONNECTION_EXECUTOR_UNAVAILABLE:'所选执行节点当前不可用，请刷新连接目录或另选节点。',
 CONNECTION_EXECUTOR_TIMEOUT:'所选执行节点未及时返回结果，请稍后重试。',
 CONNECTION_PROFILE_MISMATCH:'数据库实际身份与所选产品不匹配。请核对引擎和连接地址。',
 CONNECTION_ROLE_INVALID:'请选用该连接已经启用的用途。',
 CONNECTION_TEST_SUPERSEDED:'连接测试结果已变化，请重新测试。',
 connection_SOURCE:'源端',connection_SINK:'目标端',connection_SQL:'SQL 工作区',
 CONNECTION_EXISTS:'该连接标识已使用。',CONNECTION_ID_INVALID:'连接标识须以小写字母或数字开头。',
 CONNECTION_NOT_FOUND:'找不到连接。请刷新目录。',CONNECTION_REVISION_CHANGED:'连接已被修改。请重新打开后编辑。',
 CONNECTION_ENDPOINT_INVALID:'连接地址与产品不匹配。请将密码或令牌填在专用字段中。',
 CONNECTION_TLS_REJECTED:'TLS 连接未通过证书验证。请检查所选 CA 证书及版本、执行节点信任库与服务主机名。',
 CONNECTION_REENTER_CREDENTIAL:'连接地址、账号或安全相关配置已改变。请重新输入凭据后保存，或选择清除。',
 CONNECTION_REQUEST_INVALID:'请核对连接字段和长度。',CONNECTION_CREDENTIAL_INVALID:'凭据为空或超出长度限制。'
},{
 connections:'Connections',connectionOverview:'Connection directory',connectionCreate:'Add connection',connectionEdit:'Edit',
 connectionId:'Connection ID',connectionName:'Display name',connectionProduct:'Product',connectionUsername:'Account',
 connectionEndpoint:'Connection address',connectionCredential:'Password or token',connectionClear:'Clear the saved credential',
 connectionEditTitle:'Edit connection',connectionCancel:'Cancel',connectionIdFixed:'Fixed after creation.',
 connectionConfigureRole:'Edit role settings',connectionRoleSettingsHelp:'Leave a field blank to clear its default. Saving creates a revision that existing tasks can apply through the connection revision workflow.',
 connectionRotateCredential:'Rotate connection credential',connectionCredentialRevisionHelp:'Saving creates a connection revision. Apply the new credential to existing tasks through their connection revision workflow.',
 connectionCredentialHelp:'Leave blank to keep the saved credential.',
 connectionCredentialPresent:'Saved',
 connectionCredentialRemoving:'Saving will clear this credential.',
 connectionCredentialChanged:'The address or account changed. Enter the credential again or select Clear.',
 connectionUsage:'Connection roles',connectionRoleHelp:'Both roles share one account. Supported connections are available in the data workspace according to your permissions, even without a sync role.',
 connectionRoleEnabled:'Enabled',connectionRoleDisabled:'Disabled',connectionRoleRequired:'Required for this task',
 connectionEnableSource:'Use as a source',connectionEnableSink:'Use as a destination',
 connectionSourceDatabase:'Source database to check (optional)',
 connectionBusinessSchema:'Default destination schema (optional)',connectionManagementSchema:'Default management schema (optional)',
 CONNECTION_ROLES_INVALID:'Select at least one supported role and check its settings.',
 CONNECTION_ROLE_DISABLED:'This connection does not have the required role enabled. Edit the connection and try again.',
 CONNECTION_ROLE_UNAVAILABLE:'This product role is currently unavailable. Check the adapter capabilities.',
 connectionSave:'Save connection',connectionSaved:'Connection saved.',connectionReload:'Refresh connections',connectionNext:'Next page',
 connectionPrevious:'Previous page',connectionPages:'Connection pages',
 connectionEmpty:'No connections yet. Add a connection address and account to get started.',connectionClose:'Close',
 connectionOpenSite:'Open product website',connectionBrandCredits:'Logo sources and attribution',

 connectionChooseSaved:'Choose a saved connection',
 connectionJournalChoice:'Journal database connection', connectionWizardRetry:'Retry loading connections',connectionWizardMore:'Load more connections',
 connectionSourceChoice:'Source connection',connectionTargetChoice:'Destination connection',
 CONNECTION_BINDING_INVALID:'Check the connection ID, revision and destination mapping.',
 CONNECTION_PRODUCT_MISMATCH:'The connection product differs from the selected source or destination.',
 connection_UNTESTED:'Untested',connection_REACHABLE:'Connected',connection_FAILED:'Connection failed',
 connectionTest:'Test from this node',connectionTesting:'Testing',connectionTestNode:'Tested on',
 connection_JOURNAL:'Journal database',connectionEnableJournal:'Use for sync journal',connectionTestJournal:'Test journal database login',
 connectionTestSource:'Test source login',connectionTestSink:'Test destination login',connectionTestShared:'Shared login',
 connectionTestRevision:'Connection revision',connectionTestObservedAt:'Test time',
 connectionProbeExecutor:'Connection executor',connectionProbeCurrent:'Current console node',connectionProbeMoreNodes:'Load more nodes',
 connectionTestIdentity:'Check database identity',connectionIdentityVerified:'Database identity verified',
 connectionIdentityOnly:'Database identity checks are available. Distributed writes await qualification.',
 connectionHistory:'Test history',connectionLatency:'Test duration',
 connectionHistoryNode:'Test durations recorded by this node.',connectionDay:'Last 24 hours',
 connectionWeek:'Last 7 days',connectionMonth:'Last 30 days',
 CONNECTION_REACHABLE:'Connection and sign-in passed',CONNECTION_TIMEOUT:'Connection timed out',
 CONNECTION_AUTHENTICATION_REJECTED:'The service rejected sign-in. Check the account and credential.',
 CONNECTION_NETWORK_UNAVAILABLE:'This execution node cannot reach the address. Check the host and port. Use the service name on a shared Docker network, or host.docker.internal for a port published on a Docker Desktop host.',
 CONNECTION_DRIVER_UNAVAILABLE:'This node is missing the JDBC driver.',
 CONNECTION_PROBE_FAILED:'Connection initialization failed. Check the service address and connection settings.',
 CONNECTION_PROBE_BUSY:'This node is testing other connections. Try again shortly.',
 CONNECTION_EXECUTOR_INVALID:'Select a valid connection test node.',
 CONNECTION_EXECUTOR_UNAVAILABLE:'The selected executor is unavailable. Refresh connections or choose another node.',
 CONNECTION_EXECUTOR_TIMEOUT:'The selected executor did not respond in time. Retry shortly.',
 CONNECTION_PROFILE_MISMATCH:'The database identity differs from the selected product. Check the engine and address.',
 CONNECTION_ROLE_INVALID:'Select a role enabled for this connection.',
 CONNECTION_TEST_SUPERSEDED:'The last test result changed. Run the test again.',
 connection_SOURCE:'Source',connection_SINK:'Destination',connection_SQL:'SQL workspace',
 CONNECTION_EXISTS:'This connection ID is already in use.',CONNECTION_ID_INVALID:'Start the connection ID with a lowercase letter or number.',
 CONNECTION_NOT_FOUND:'Connection unavailable. Refresh the directory.',CONNECTION_REVISION_CHANGED:'This connection changed. Reopen it before editing.',
 CONNECTION_ENDPOINT_INVALID:'Use an address for the selected product. Enter passwords and tokens in their own field.',
 CONNECTION_TLS_REJECTED:'TLS certificate verification failed. Check the selected CA and version, executor trust store and server hostname.',
 CONNECTION_REENTER_CREDENTIAL:'The address, account or security settings changed. Re-enter the credential or select Clear.',
 CONNECTION_REQUEST_INVALID:'Check the connection fields and lengths.',CONNECTION_CREDENTIAL_INVALID:'The credential is empty or too long.'
});
bridge.register({connectionStatusAccess:'授权查看状态',connectionStatusAccount:'控制台账号',connectionStatusIds:'允许查看的连接 ID',
 connectionStatusHelp:'从连接卡片复制 ID，用逗号或空格分隔。清空并保存可撤销授权。账号可查看名称、用途和测试状态。',
 connectionStatusNoAccounts:'暂无可授权的启用账号。',connectionStatusSave:'保存授权',connectionStatusSaved:'状态授权已保存。',
 connectionStatusEmpty:'你还没有获准查看的连接。',connectionStatusNotObserved:'暂无可查看的测试结果',
 CONNECTION_STATUS_ACCESS_INVALID:'请核对连接 ID，最多填写 200 个且不能重复。',
 CONNECTION_STATUS_ACCESS_CHANGED:'授权已被其他操作修改。请重新打开并读取。'},
 {connectionStatusAccess:'Grant status access',connectionStatusAccount:'Console account',connectionStatusIds:'Allowed connection IDs',
 connectionStatusHelp:'Copy IDs from the connection cards and separate them with commas or spaces. Clear the list to revoke access. The account can view names, roles and test status.',
 connectionStatusNoAccounts:'There are no active accounts to grant access to.',connectionStatusSave:'Save access',connectionStatusSaved:'Status access saved.',
 connectionStatusEmpty:'No connections have been shared with you.',connectionStatusNotObserved:'No accessible test result',
 CONNECTION_STATUS_ACCESS_INVALID:'Use up to 200 distinct connection IDs.',
 CONNECTION_STATUS_ACCESS_CHANGED:'Access changed in another session. Reopen this dialog to reload it.'});
bridge.register({
 connectionExpectedVersion:'源版本约束（可选）',connectionExpectedVersionHelp:'例如 8.4 或 17。留空时采用连接器的默认兼容范围。',
 connectionDetectedVersion:'探测版本',connectionVersionNotObserved:'尚未探测数据库版本，可在连接页面测试。',
 CONNECTION_SOURCE_VERSION_INVALID:'版本格式与所选源产品不符。',
 CONNECTION_SOURCE_VERSION_MISMATCH:'任务声明的版本与连接版本约束不符。'
},{
 connectionExpectedVersion:'Source version policy (optional)',connectionExpectedVersionHelp:'For example, 8.4 or 17. Leave blank to use the connector’s default compatibility policy.',
 connectionDetectedVersion:'Detected version',connectionVersionNotObserved:'Database version has not been observed. Test the connection to detect it.',
 CONNECTION_SOURCE_VERSION_INVALID:'The version format is invalid for the selected source product.',
 CONNECTION_SOURCE_VERSION_MISMATCH:'The task version conflicts with the saved connection policy.'
});
bridge.register({
 wizardChooseDatabase:'选择现有数据库',wizardChooseSchema:'选择现有 Schema',wizardChooseTargetTable:'选择现有目标表',
 wizardChooseSourceDatabase:'选择源数据库',wizardChooseSourceSchema:'选择源 Schema',wizardChooseSourceTables:'选择源表',
 wizardChooseFence:'选择围栏表',wizardSelectedSourceSchemas:'源 Schema',wizardSelectSourceScope:'请从连接目录选择缺少的源端对象。',wizardSelectTargetScope:'请从连接目录选择目标数据库或 Schema。',
 wizardPickSourceValue:'从连接目录选择',wizardEmptySourceChoice:'请至少勾选一项。',
 wizardSourceSingleCatalog:'请为同一次选择使用同一个数据库。',
 wizardTargetExistingOrCreate:'可选择现有对象。使用已有结构时请在预览中检查匹配情况。需要创建新对象时，可关闭并直接填写名称。',
 wizardScopeChooseTables:'请从实时目录勾选至少一张表。'
},{
 wizardChooseDatabase:'Choose an existing database',wizardChooseSchema:'Choose an existing schema',wizardChooseTargetTable:'Choose an existing destination table',
 wizardChooseSourceDatabase:'Choose source database',wizardChooseSourceSchema:'Choose source schemas',wizardChooseSourceTables:'Choose source tables',
 wizardChooseFence:'Choose fence table',wizardSelectedSourceSchemas:'Source schemas',wizardSelectSourceScope:'Choose the missing source object from the connection catalog.',wizardSelectTargetScope:'Choose the destination database or schema from the connection catalog.',
 wizardPickSourceValue:'Select from the connection catalog',wizardEmptySourceChoice:'Select at least one item.',
 wizardSourceSingleCatalog:'Select objects from one database at a time.',
 wizardTargetExistingOrCreate:'Choose an existing object and review its structure in the preview, or close this dialog and type a name for a new object.',
 wizardScopeChooseTables:'Select at least one table in the live catalog.'
});
const jdbcProfile=product=>window.RivomeshLegacyJdbcProfiles?.[product];
const namedTableSource=product=>jdbcProfile(product)?.namedTableSource;
const versionedSource=product=>Boolean(jdbcProfile(product)?.versionedSource||jdbcWorkspace(product)?.sourceVersionPattern);
bridge.register({connectionSearchProducts:'筛选产品'}, {connectionSearchProducts:'Filter products'});
const brokerBrands=window.RivomeshLegacyMessages?.brands||{};
const legacyCatalogProfile=product=>window.RivomeshLegacyJdbcProfiles?.[product]?.legacyCatalog;
const legacyCatalogProfiles=Object.entries(window.RivomeshLegacyJdbcProfiles||{}).filter(([,profile])=>profile.legacyCatalog?.catalogSnapshot);
const legacyAnalytical=product=>window.RivomeshLegacyAnalytical?.[product];
const names={...Object.fromEntries(Object.entries(brokerBrands).map(([id, profile])=>[id, profile.name])),
 ...Object.fromEntries(legacyCatalogProfiles.map(([id, profile])=>[id, profile.legacyCatalog.name]))};
const marks={...Object.fromEntries(Object.entries(brokerBrands).map(([id, profile])=>[id, profile.mark])),
 ...Object.fromEntries(legacyCatalogProfiles.map(([id, profile])=>[id, profile.legacyCatalog.brand])),

};
const hints={...Object.fromEntries(Object.entries(window.RivomeshLegacyJdbcProfiles||{}).filter(([,profile])=>profile.savedEndpoint).map(([id,profile])=>[id,profile.savedEndpoint])),...Object.fromEntries(Object.entries(window.RivomeshLegacyAnalytical||{})
 .map(([id, profile])=>[id, profile.savedEndpoint])),...Object.fromEntries(Object.entries(brokerBrands).filter(([, profile])=>profile.endpointExample)
 .map(([id, profile])=>[id, profile.endpointExample])),
 ...Object.fromEntries(legacyCatalogProfiles.map(([id, profile])=>[id, profile.legacyCatalog.savedEndpoint])),
};
let catalog=null,entries=[],next=null,error='',visible=false,pending=false,pageGeneration=0,editorGeneration=0;
let connectionAfter='',connectionPages=[],connectionFilters={},connectionFilterOptions='';
let archivingConnections=new Set();
const connectionFilterForm=$('connection-filter');
bridge.register({
 connectionSearch:'搜索连接',connectionAllProducts:'全部产品',connectionApplyFilter:'筛选连接',
 connectionNoMatch:'未找到匹配的连接。',connectionArchive:'归档连接',connectionRestore:'恢复连接',
 CONNECTION_ARCHIVED:'连接已归档。恢复后可编辑和用于新任务。'
},{
 connectionSearch:'Search connections',connectionAllProducts:'All products',connectionApplyFilter:'Filter connections',
 connectionNoMatch:'No matching connections.',connectionArchive:'Archive connection',connectionRestore:'Restore connection',
 CONNECTION_ARCHIVED:'This connection is archived. Restore it to edit it or use it in a new task.'
});
let selected=null,saving=false,wizard=null,wizardEditor=null,sourceRepairEditor=null,history=null,statusDialog=null;
let probeNodes=[],probeNode='',probeNodesNext=null,probeNodesBusy=false,probeNodesError='',probeNodesVersion=0;
const testing=new Map();
const legacyMessages=window.RivomeshLegacyMessages?.products||{};
const brokerWizards=window.RivomeshLegacyMessages?.brokerWizards||{};
const fixedData=product=>window.RivomeshLegacyMessages?.dataProducts?.[product];
const legacyStream=product=>legacyMessages[product]?.source;
const explorerCaptions={};
function resourceCatalog(product,capability){
 const configured=brokerWizards[product]?.resourceCatalog;
 if(configured&&capability===configured.capability)return configured;
 if(capability&&capability===legacyStream(product)?.explorer)return {
  capability,caption:'explorerStreamsOpen',kind:'STREAM',sourceField:'streamSourceStream',targetField:'stream'
 };
 return null;
}
for(const {resourceCatalog} of Object.values(brokerWizards)){
 if(resourceCatalog)explorerCaptions[resourceCatalog.capability]=resourceCatalog.caption;
}
for(const {source} of Object.values(legacyMessages)){
 if(source)explorerCaptions[source.explorer]='explorerStreamsOpen';
}
function explorerCaption(product){
 const capability=product?.connectionExplorer;
 return typeof capability==='string'&&/^LOCAL_[A-Z0-9_]+$/.test(capability)?explorerCaptions[capability]||'explorerOpen':null;
}
const form=$('connection-form'),dialog=$('connection-dialog'),fields=form.elements;
const roleForms=[...form.querySelectorAll('[data-connection-role]')];
const extraRoleInputs=new Map();
for(const [product,profile] of Object.entries(brokerWizards))for(const option of [profile.savedRoleInput,profile.savedCaInput]){
 if(!option)continue;
 const label=text('label','','hidden'),caption=text('span'),input=text('input');
 caption.dataset.connectionsI18n=option.label;
 input.dataset.roleValue=option.field;
 input.maxLength=option.maxLength;
 input.autocomplete='off';
 label.append(caption,input);
 form.querySelector('[data-connection-role="'+option.role+'"] [data-role-fields]').append(label);
 extraRoleInputs.set(input,product);
}
const brokerRoleCa=new Map();
for(const role of ['SOURCE','SINK']){
 const label=text('label','','hidden'),title=text('span'),input=text('input');
 title.dataset.connectionsI18n='managedFileCa';
 input.autocomplete='off';
 input.maxLength=128;
 input.placeholder='rivomesh://files/…@1';
 label.append(title,input);
 form.querySelector('[data-connection-role="'+role+'"] [data-role-fields]').append(label);
 brokerRoleCa.set(role,input);
}
const savedSecurityProfiles=new Map();
for(const [product,{savedSecurity:profile}] of Object.entries(brokerWizards)){
 if(!profile)continue;
 const controls={SOURCE:{},SINK:{}};
 for(const [role,group] of Object.entries(controls)){
  for(const [key,caption,choices] of profile.fields){
   const label=text('label','','hidden'),title=text('span'),input=text(choices?'select':'input');
   title.dataset.connectionsI18n=caption;
   if(choices){
    if(role==='SINK'&&key==='securityProtocol'){
     const option=text('option',t(profile.taskSecurityLabel));option.value='';
     option.dataset.connectionsI18n=profile.taskSecurityLabel;input.append(option);
    }
    for(const value of choices){const option=text('option',value);option.value=value;input.append(option);}
   }else{input.autocomplete='off';input.maxLength=4096;}
   label.append(title,input);
   form.querySelector('[data-connection-role="'+role+'"] [data-role-fields]').append(label);
   group[key]=input;
  }
  group.securityProtocol.onchange=setInputs;
 }
 savedSecurityProfiles.set(product,{profile,controls});
}
const savedSourceMembers=Object.fromEntries(Object.entries(window.RivomeshLegacyJdbcProfiles||{})
 .filter(([,profile])=>profile.savedSourceMembers).map(([product,{savedSourceMembers:spec}])=>{
  const label=text('label','','hidden'),caption=text('span'),input=text('input');
  caption.dataset.connectionsI18n=spec.label;
  input.maxLength=4096;
  input.autocomplete='off';
  label.append(caption,input);
  form.querySelector('[data-connection-role="SOURCE"] [data-role-fields]').append(label);
  return [product,{...spec,label,input}];
 }));
const streamSourceLabel=text('label','','hidden'),streamSourceTitle=text('span'),streamSourceInput=text('input');
streamSourceTitle.dataset.connectionsI18n='streamSourceEndpoints';
streamSourceInput.maxLength=4096;
streamSourceInput.autocomplete='off';
streamSourceLabel.append(streamSourceTitle,streamSourceInput);
form.querySelector('[data-connection-role="SOURCE"] [data-role-fields]').append(streamSourceLabel);
const savedBrokerProfiles=Object.fromEntries(Object.entries(brokerWizards).filter(([,profile])=>profile.savedSource)
 .map(([product,{savedSource}])=>[product,{key:savedSource.key,fields:savedSource.fields.map(([key,caption,list,options])=>({key,caption,list,options:options||{}}))}]));
bridge.register({connectionSourceBrokerName:'Broker 名称'},
 {connectionSourceBrokerName:'Broker name'});
for(const profile of Object.values(savedBrokerProfiles))for(const setting of profile.fields){
 const {key,caption,list,options}=setting,label=text('label','','hidden'),title=text('span'),input=text('input');
 title.dataset.connectionsI18n=caption;
 input.required=options.required??!list;
 input.maxLength=options.maxLength??(key==='adminUrl'||list?4096:key==='brokerName'?128:127);
 input.autocomplete='off';
 label.append(title,input);
 form.querySelector('[data-connection-role="SOURCE"] [data-role-fields]').append(label);
 setting.input=input;
}
const brokerCaInputs=[
 ...brokerRoleCa.values(),
 ...Array.from(savedSecurityProfiles.values()).flatMap(({controls})=>Object.values(controls).map(group=>group.tlsTrustCertsFilePath)),
 ...Object.values(savedBrokerProfiles).flatMap(profile=>profile.fields.filter(field=>field.key==='tlsTrustCertsFilePath').map(field=>field.input)),
 ...Array.from(extraRoleInputs.keys()).filter(input=>input.dataset.roleValue==='tlsTrustCertsFilePath')
].filter(Boolean).map(input=>{
 const button=text('button');
 button.type='button';
 button.dataset.connectionsI18n='managedFileInsertCa';
 button.onclick=()=>window.RivomeshManagedFiles.chooseBrokerCa(input,button);
 input.closest('label').after(button);
 return {input,button};
});
function text(tag,value,className=''){
 const item=document.createElement(tag);item.textContent=value||'';if(className)item.className=className;return item;
}
bridge.register({
 connectionEndpointPlaceholder:'填写连接地址',
 connectionEndpointHelp:'请填写执行节点可访问的地址。账号和凭据请单独填写。',
 connectionLoopbackEndpointHelp:'此地址从执行节点访问。部署在 Docker 时，127.0.0.1 和 localhost 指向容器自身。访问宿主机的发布端口可使用 host.docker.internal（Docker Desktop）。',
},{
 connectionEndpointPlaceholder:'Enter the connection address',
 connectionEndpointHelp:'Enter an address reachable from the execution node. Provide the username and credentials separately.',
 connectionLoopbackEndpointHelp:'The execution node opens this address. In Docker, 127.0.0.1 and localhost point to the container. On Docker Desktop, use host.docker.internal for a port published on the host.',
});
function brokerProtocol(product){return brokerWizards[product]?.protocol||null;}
function productDetails(product){
 return catalog?.find(row=>row.id===product)?.productDetails||bridge.connectorProductDetails?.(product);
}
function productLabel(product){
 const provider=bridge.nativeSnapshot?.(product)||messageConnector(product)||jdbcConnector(product)||analyticalConnector(product)||fileConnector(product)||databaseSource(product)||messageSource(product)||dataConnector(product)||catalogSnapshot(product)||legacyAnalytical(product);
 if(provider?.name)return provider.name;
 const savedBrand=messageBrand(product);
 if(savedBrand?.name)return savedBrand.name;
 const key='connectionProduct_'+product,label=t(key);
 return label!==key?label:Object.hasOwn(names,product)?names[product]:productDetails(product)?.name||jdbcProfile(product)?.brandName||jdbcWorkspace(product)?.name||product;
}
function messageBrand(product){return catalog?.find(row=>row.id===product)?.messageBrand||legacyMessages[product]?.brand||fixedData(product)?.brand||catalogSnapshotBrand(product);}
function catalogSnapshotBrand(product){
 const registered=catalog?.find(row=>row.id===product);
 return registered?.catalogSnapshotBrand||window.RivomeshLegacyJdbcProfiles?.[product]?.workspace;
}
function jdbcWorkspace(product){return catalog?.find(row=>row.id===product)?.jdbcWorkspace||window.RivomeshLegacyJdbcProfiles?.[product]?.workspace;}
function jdbcConsoleText(product){
 return catalog?.find(row=>row.id===product)?.jdbcConsoleText||bridge.jdbcConsoleText?.(product);
}
function catalogSnapshot(product){return catalog?.find(row=>row.id===product)?.catalogSnapshot||bridge.catalogSnapshot?.(product);}
function messageConnector(product){return catalog?.find(row=>row.id===product)?.messageConnector;}
function jdbcConnector(product){return catalog?.find(row=>row.id===product)?.jdbcConnector;}
function analyticalConnector(product){return catalog?.find(row=>row.id===product)?.analyticalConnector;}
function fileConnector(product){return catalog?.find(row=>row.id===product)?.fileConnector;}
function messageSource(product){return catalog?.find(row=>row.id===product)?.messageSource||bridge.providedMessageSource?.(product);}
function databaseSource(product){return catalog?.find(row=>row.id===product)?.databaseSource||bridge.providedDatabaseSource?.(product);}
function dataConnector(product){return catalog?.find(row=>row.id===product)?.dataConnector;}
function journalConnector(product){return catalog?.find(row=>row.id===product)?.journalConnector;}
function journalReadiness(product){
 const registered=catalog?.find(row=>row.id===product);
 return registered?.journalReadiness??Boolean(registered?.journalConnection||registered?.journalConnector
  ||window.RivomeshLegacyJdbcProfiles?.[product]?.workspace?.journalConnection
  ||window.RivomeshLegacyJdbcProfiles?.[product]?.legacyJournalReadiness);
}
function journalOnly(product){return catalog?.find(row=>row.id===product)?.journalOnly===true;}
function providerProblem(product){return catalog?.find(row=>row.id===product)?.providerProblem;}
function providedFileProducts(){return (catalog||[]).filter(row=>row.fileConnector?.available
 ||row.dataConnector?.available&&!row.dataConnector.statefulTarget);}
function providedTargetProducts(){
 return (catalog||[]).filter(row=>row.fileConnector?.available||row.dataConnector?.available||[row.messageConnector,row.jdbcConnector].some(profile=>profile?.external&&profile.available)
    ||Boolean(row.analyticalConnector?.available&&(row.analyticalConnector.external||row.analyticalConnector.wizard)));
}
function endpointExample(product){
 const broker=brokerWizards[product];
 return jdbcConnector(product)?.endpointExample||databaseSource(product)?.hints?.endpointExample
  ||bridge.nativeSnapshotUi?.(product)?.endpointExample||catalogSnapshot(product)?.hints?.endpointExample
  ||fileConnector(product)?.endpointExample||dataConnector(product)?.endpointExample||fixedData(product)?.endpointExample
  ||jdbcWorkspace(product)?.endpointExample||hints[product]||broker?.protocol?.endpointExample||broker?.endpointExample
  ||broker?.target?.endpointExample||legacyMessages[product]?.source?.endpointExample
  ||legacyMessages[product]?.destination?.endpointExample||analyticalConnector(product)?.endpointExample
  ||analyticalConnector(product)?.wizard?.endpointExample
  ||(journalConnector(product)?.endpointPrefix ? journalConnector(product).endpointPrefix+'db.example.com/app' : '')
  ||t('connectionEndpointPlaceholder');
}
function endpointDescription(product,address){
 const broker=brokerWizards[product];
 const help=bridge.nativeLabel?.(product,'connectionHelp')||bridge.nativeLabel?.(product,'endpointHelp')
  ||fixedData(product)?.endpointHelp||legacyAnalytical(product)?.endpointHelp
  ||(fileConnector(product)?'mountedFileEndpointHelp':broker?.protocol?.endpointHelp||broker?.endpointHelp
   ||legacyCatalogProfile(product)?.endpointHelp||jdbcProfile(product)?.endpointHelp);
 const workspaceHint=jdbcWorkspace(product)?.endpointHelp?.[document.documentElement.lang==='zh-CN'?'zh':'en'];
 const description=help?t(help):workspaceHint||t('connectionEndpointHelp');
 const loopback=/(?:\/\/|@|,)\s*(?:127(?:\.\d{1,3}){3}|localhost|\[::1\])(?=[:/;,]|$)/i.test(address.trim());
 return loopback ? description+' '+t('connectionLoopbackEndpointHelp') : description;
}
bridge.register({
 connectionAuthToken:'认证 Token（可选）',connectionApiKey:'API 密钥（可选）',
 connectionPassword:'密码',connectionUserOptional:'账号（可选）',connectionPasswordOptional:'密码（可选）',
 connectionAccessKey:'AccessKey（可选）',connectionSecretKey:'SecretKey（与 AccessKey 配对）',
 connectionUserOrToken:'账号（使用 Token 时留空）',connectionSaslUser:'SASL 用户名',connectionSaslPassword:'SASL 密码'
},{
 connectionAuthToken:'Authentication token (optional)',connectionApiKey:'API key (optional)',
 connectionPassword:'Password',connectionUserOptional:'Username (optional)',connectionPasswordOptional:'Password (optional)',
 connectionAccessKey:'Access key (optional)',connectionSecretKey:'Secret key (pair with access key)',
 connectionUserOrToken:'Username (leave blank for a token)',connectionSaslUser:'SASL username',connectionSaslPassword:'SASL password'
});
const authFields={
 NONE:[],TOKEN:[null,'connectionAuthToken'],API_KEY:[null,'connectionApiKey'],
 PASSWORD:['connectionUsername','connectionPassword'],PASSWORD_REQUIRED:['connectionUsername','connectionPassword'],
 PASSWORD_OR_TOKEN:['connectionUserOrToken','connectionCredential'],
 OPTIONAL_USER:['connectionUserOptional','connectionPasswordOptional'],
 ACCESS_KEY_PAIR:['connectionAccessKey','connectionSecretKey'],SASL:['connectionSaslUser','connectionSaslPassword']
};
function connectionForm(product){
 const row=catalog?.find(item=>item.id===product);
 if(row?.connectionForm)return row.connectionForm;
 // Older catalogs have no field list. Use installed connector capabilities.
 const broker=brokerWizards[product];
 const mounted=Boolean(fileConnector(product));
 const sql=!mounted&&!brokers.has(product)&&!messageConnector(product)&&!messageSource(product)&&!dataConnector(product);
 return {authentication:mounted?'NONE':broker?.unboundToken?'TOKEN':'PASSWORD',roleFields:{
  SOURCE:[...(sql?['database']:[]),...(versionedSource(product)?['expectedVersion']:[])],
  SINK:sql&&!journalOnly(product)?['businessSchema','managementSchema']:[]
 }};
}
function activeAuth(product){
 const {authentication:mode,authenticationRoles}=connectionForm(product);
 const enabled=role=>roleForms.some(group=>group.dataset.connectionRole===role&&!group.classList.contains('hidden')
  &&group.querySelector('[data-role-enabled]').checked);
 if(authenticationRoles?.length&&!authenticationRoles.some(enabled))return 'NONE';
 if(mode==='SASL'){
  const profiles=savedSecurityProfiles.get(product)?.controls;
  if(profiles&&!Object.entries(profiles).some(([role,group])=>enabled(role)&&group.securityProtocol.value.startsWith('SASL_')))
   return 'NONE';
 }
 return mode;
}
function loginFields(mode, layout){
 const policy=layout?.authentication===mode?layout.loginFields:null;
 if(policy?.version===1)return policy;
 return {username:Boolean(authFields[mode]?.[0]),secret:Boolean(authFields[mode]?.[1]),
  required:mode==='PASSWORD_REQUIRED'||mode==='SASL',paired:mode==='ACCESS_KEY_PAIR'};
}
function showAuthentication(mode,username,credential,locked=false,existing=false,layout){
 const captions=authFields[mode]||authFields.PASSWORD;
 const policy=loginFields(mode,layout);
 for(const [index,input] of [username,credential].entries()){
  const label=input.closest('label'),caption=label.querySelector('span');
  const key=(index===0?policy.username:policy.secret)&&captions[index];
  label.hidden=!key;
  label.classList.toggle('hidden',!key);
  input.disabled=locked||!key;
  input.required=Boolean(key&&policy.required&&(index===0||!existing));
  if(key){caption.dataset.connectionsI18n=key;caption.textContent=t(key);}
 }
}
function caEnabled(product){
 const scheme=brokerWizards[product]?.savedCaScheme;
 return !scheme||fields.endpoint.value.trim().startsWith(scheme);
}
function endpointHelp(){
 const product=fields.product.value;
 window.RivomeshManagedFiles?.showConnectionTools(product);
 const field=$('connection-endpoint-help');
 field.textContent=endpointDescription(product,fields.endpoint.value);
 field.classList.remove('hidden');
}
fields.endpoint.addEventListener('input',()=>{
 if(brokerWizards[fields.product.value]?.savedCaScheme||bridge.session()?.managedBrokerCaSchemes?.[fields.product.value])setInputs();
 else endpointHelp();
});
function credentialFeedback(){
 const help=$('connection-credential-help'),hasSaved=selected?.credentialConfigured===true;
 const clear=hasSaved&&fields.clearCredential.checked;
 const endpointIdentity=window.RivomeshManagedFiles?.endpointWithoutCa??(value=>value);
 const identityChanged=hasSaved&&(endpointIdentity(fields.endpoint.value.trim())!==endpointIdentity(selected.endpoint)
  ||fields.username.value.trim()!==(selected.username||''));
 const needsCredential=identityChanged&&!fields.credential.value&&!clear;
 const mode=activeAuth(fields.product.value);
 const policy=loginFields(mode,connectionForm(fields.product.value));
 const usesSecret=policy.secret;
 fields.credential.disabled=saving||clear||!usesSecret;
 fields.credential.closest('.connection-credential-field').classList.toggle('hidden',!usesSecret&&!hasSaved);
 fields.credential.required=usesSecret&&!clear&&(!hasSaved||identityChanged)
  &&(policy.required||policy.paired&&Boolean(fields.username.value.trim()));
 if(policy.paired)fields.username.required=Boolean(fields.credential.value||hasSaved&&!clear);
 fields.credential.placeholder=hasSaved&&!identityChanged&&!clear?t('connectionCredentialPresent'):'';
 const key=clear?'connectionCredentialRemoving':needsCredential?'connectionCredentialChanged':
  hasSaved&&!identityChanged?'connectionCredentialHelp':null;
 const message=key?t(key):'';
 if(help.textContent!==message)help.textContent=message;
 help.hidden=!message;
 help.classList.toggle('connection-editor-attention',needsCredential);
}
for(const input of [fields.endpoint,fields.username,fields.credential])input.addEventListener('input',credentialFeedback);
fields.clearCredential.addEventListener('change',credentialFeedback);
function setInputs(){
 $('connection-title').textContent=t(selected?'connectionEditTitle':'connectionCreate');
 $('connection-close').setAttribute('aria-label',t('connectionClose'));
 const editName=$('connection-edit-name');
 editName.textContent=selected?.name||'';
 editName.hidden=!editName.textContent;
 $('connection-id-help').hidden=!selected;
 dialog.dataset.productFixed=String(Boolean(selected||wizardEditor||sourceRepairEditor));
 const layout=connectionForm(fields.product.value);
 fields.endpoint.placeholder=endpointExample(fields.product.value);
 endpointHelp();

 for(const control of fields){
  control.disabled=saving||control===fields.product&&Boolean(selected||wizardEditor||sourceRepairEditor);
 }
 fields.endpoint.readOnly=Boolean(sourceRepairEditor);
 decorateProduct(fields.product,{protocolProfiles:true});
 const roles=availableRoles(fields.product.value);
 $('connection-roles').classList.toggle('hidden',!roles.some(isSyncRole));
 for(const group of roleForms){
  const role=group.dataset.connectionRole,supported=roles.includes(role)&&(!sourceRepairEditor||role==='SOURCE'),enabled=group.querySelector('[data-role-enabled]');
  const required=roleRequiredByWizard(role)||Boolean(sourceRepairEditor&&role==='SOURCE');
  const journalRole=role==='SINK'&&journalOnly(fields.product.value);
  if(role==='SINK'){
   const legend=group.querySelector('legend'),label=enabled.nextElementSibling;
   legend.dataset.connectionsI18n=journalRole?'connection_JOURNAL':'connection_SINK';
   label.dataset.connectionsI18n=journalRole?'connectionEnableJournal':'connectionEnableSink';
   legend.textContent=t(legend.dataset.connectionsI18n);label.textContent=t(label.dataset.connectionsI18n);
  }
  enabled.disabled=saving||!supported||required;
  group.classList.toggle('hidden',!supported);
  group.dataset.enabled=String(enabled.checked);
  group.querySelector('[data-role-status]').textContent=t(required?'connectionRoleRequired':
   enabled.checked?'connectionRoleEnabled':'connectionRoleDisabled');
  const roleFields=group.querySelector('[data-role-fields]');
  roleFields.classList.toggle('hidden',!enabled.checked);
  for(const input of roleFields.querySelectorAll('input')){
   const key=input.dataset.roleValue;
   const standard=key&&!extraRoleInputs.has(input);
   const hiddenStandard=standard&&!layout.roleFields[role]?.includes(key);
   if(standard)input.closest('label').classList.toggle('hidden',Boolean(hiddenStandard));
   const extraRoleProduct=extraRoleInputs.get(input);
   const hiddenExtra=extraRoleProduct&&extraRoleProduct!==fields.product.value;
   if(extraRoleProduct)input.closest('label').classList.toggle('hidden',Boolean(hiddenExtra));
   input.disabled=saving||!supported||!enabled.checked||Boolean(hiddenStandard)||Boolean(hiddenExtra);
  }
 }
 for(const [product,{controls}] of savedSecurityProfiles)for(const [role,group] of Object.entries(controls)){
  const active=fields.product.value===product&&roleForms.find(form=>form.dataset.connectionRole===role)
   .querySelector('[data-role-enabled]').checked;
  const protocol=group.securityProtocol.value;
  for(const [key,input] of Object.entries(group)){
   const visible=active&&(key==='securityProtocol'||protocol&&(key==='saslMechanism'?protocol.startsWith('SASL_')
    :key==='tlsTrustCertsFilePath'?protocol.endsWith('SSL'):true));
   input.closest('label').classList.toggle('hidden',!visible);
   input.disabled=saving||!visible;
  }
 }
 const sourceEnabled=roleForms.find(group=>group.dataset.connectionRole==='SOURCE').querySelector('[data-role-enabled]').checked;
 for(const [product,profile] of Object.entries(savedBrokerProfiles))for(const {input} of profile.fields){
  const enabled=sourceEnabled&&(brokerWizards[fields.product.value]?.savedSourceAlias||fields.product.value)===product;
  input.disabled=saving||!enabled;input.closest('label').classList.toggle('hidden',!enabled);
 }
 const scheme=bridge.session()?.managedBrokerCaSchemes?.[fields.product.value];
 for(const input of brokerRoleCa.values()){
  const show=Boolean(scheme&&fields.endpoint.value.trim().startsWith(scheme));
  input.disabled=input.disabled||!show;
  input.closest('label').classList.toggle('hidden',!show);
 }
 for(const {input,button} of brokerCaInputs){
  const secure=caEnabled(fields.product.value);
  button.hidden=input.disabled||!secure||!(bridge.session()?.managedFilesAvailable||bridge.tenantAdministrator());
  if(!secure){input.disabled=true;input.closest('label').classList.add('hidden');}
 }
 const streamSource=legacyStream(fields.product.value)?.fallbackExample&&roleForms.find(group=>group.dataset.connectionRole==='SOURCE')
  .querySelector('[data-role-enabled]').checked;
 streamSourceLabel.classList.toggle('hidden',!streamSource);
 streamSourceInput.disabled=!streamSource||saving;
 for(const [product,{label,input}] of Object.entries(savedSourceMembers)){
  const active=sourceEnabled&&fields.product.value===product;
  label.classList.toggle('hidden',!active);
  input.disabled=!active||saving;
 }
 for(const group of roleForms){
  const panel=group.querySelector('[data-role-fields]');
  const visible=[...panel.querySelectorAll('label')].some(label=>!label.hidden&&!label.classList.contains('hidden'));
  panel.classList.toggle('hidden',!visible||!group.querySelector('[data-role-enabled]').checked);
 }
 showAuthentication(activeAuth(fields.product.value),fields.username,fields.credential,saving,selected?.credentialConfigured,connectionForm(fields.product.value));
 credentialFeedback();
}
const analyticalProduct=product=>Boolean(legacyAnalytical(product)||catalogSnapshot(product));
const brokers=new Set([...Object.keys(legacyMessages),...Object.keys(brokerWizards)]);
const isSyncRole=role=>role==='SOURCE'||role==='SINK';
function availableRoles(product){
 return [...new Set((catalog||[]).filter(row=>row.id===product)
  .flatMap(row=>row.roles?.map(capability=>capability.role)||[row.role]).filter(Boolean))];
}
function roleRequiredByWizard(role){
 return Boolean(wizardEditor&&wizardEditor.role===role);
}
function setRoleValues(entry){
 const roles=availableRoles(fields.product.value);
 for(const group of roleForms){
  const role=group.dataset.connectionRole,prior=entry?.roles?.[role];
  group.querySelector('[data-role-enabled]').checked=entry?.roles?Object.hasOwn(entry.roles,role)
   :entry?roles.includes(role):sourceRepairEditor?role==='SOURCE':wizardEditor?roleRequiredByWizard(role):role===roles[0];
  if(brokerRoleCa.has(role))brokerRoleCa.get(role).value=prior?.tlsTrustCertsFilePath||'';
  for(const input of group.querySelectorAll('[data-role-value]'))input.value=prior?.[input.dataset.roleValue]||'';
 }
 for(const {profile,controls} of savedSecurityProfiles.values())for(const [role,group] of Object.entries(controls)){
  const saved=entry?.roles?.[role]?.[profile.group];
  group[profile.brokerField].value=(saved?.[profile.brokerField]||[]).join(', ');
  group.securityProtocol.value=saved?.securityProtocol||(role==='SINK'?'':profile.sourceSecurity);
  group.saslMechanism.value=saved?.saslMechanism||'PLAIN';
  group.tlsTrustCertsFilePath.value=saved?.tlsTrustCertsFilePath||'';
 }
 for(const {group,field,input} of Object.values(savedSourceMembers))
  input.value=(entry?.roles?.SOURCE?.[group]?.[field]||[]).join(', ');
 streamSourceInput.value=(entry?.roles?.SOURCE?.[legacyStream(entry?.product)?.group]?.endpoints||[]).join(', ');
 for(const profile of Object.values(savedBrokerProfiles))for(const {key,list,input,options} of profile.fields){
  const value=entry?.roles?.SOURCE?.[profile.key]?.[key];
  input.value=list?(value||[]).join(', '):(value??options.initial??'');
 }
 setInputs();
}
function brandLink(file,website,name,layout,linked=true){
 const link=text(linked?'a':'span','','connection-mark');
 if(layout)link.classList.add(layout);
 if(linked){
  link.href=website;link.target='_blank';link.rel='noopener noreferrer';
  link.setAttribute('aria-label',t('connectionOpenSite')+' · '+name);
 }else link.dataset.website=website;
 const logo=text('img');logo.src=bridge.publicPath('/brand/connections/'+file);logo.alt='';
 link.append(logo);return link;
}
function providerImage(product,url,box,fallback){
 if(typeof url!=='string'||!/^\/connector-logo\/[A-Z][A-Z0-9_]{0,31}\/[a-f0-9]{64}\.png$/.test(url)
    ||!url.startsWith('/connector-logo/'+product+'/'))return null;
 const image=text('img');image.alt='';image.src=bridge.publicPath(url);
 image.addEventListener('error',()=>box.replaceWith(fallback()),{once:true});
 box.append(image);return box;
}
function snapshotBrand(product){
 return catalog?.find(row=>row.id===product&&row.nativeSnapshot)?.nativeSnapshot||bridge.nativeSnapshot?.(product);
}
function connectorLogo(product){
 return [catalog?.find(row=>row.id===product),snapshotBrand(product),bridge.nativeSnapshot?.(product),
  messageConnector(product),jdbcConnector(product),
  analyticalConnector(product),fileConnector(product),databaseSource(product),messageSource(product),dataConnector(product),catalogSnapshotBrand(product)]
  .map(profile=>profile?.logo).find(Boolean);
}
function brandMark(product,logo=connectorLogo(product),profile,linked=true){
 const officialSite=profile?.website||bridge.nativeSnapshot?.(product)?.website||messageBrand(product)?.website||productDetails(product)?.website;
 const hasSite=typeof officialSite==='string'&&officialSite.startsWith('https://');
 const ownLink=linked&&hasSite;
 const mark=text(ownLink?'a':'span','','connection-mark');
 if(ownLink){
  mark.href=officialSite;mark.target='_blank';mark.rel='noopener noreferrer';
  mark.setAttribute('aria-label',t('connectionOpenSite')+' · '+(profile?.name||productLabel(product)));
 }
 if(!linked&&hasSite)mark.dataset.website=officialSite;
 const provider=providerImage(product,logo,mark,()=>brandMark(product,'',profile,linked));
 if(provider)return provider;
 const brand=connectionBrand(product);
 if(!brand){
  const badge=mark;
  badge.classList.add('connection-mark-neutral');
  if(!ownLink)badge.setAttribute('aria-hidden','true');
  const ns='http://www.w3.org/2000/svg',icon=document.createElementNS(ns,'svg'),path=document.createElementNS(ns,'path');
  icon.setAttribute('viewBox','0 0 24 24');
  const shape=analyticalProduct(product)?'M3 19h18M6 16v-4m6 4V8m6 8V4'
   :brokers.has(product)||messageConnector(product)||messageSource(product)?'M4 6h16v12H4z M4 7l8 6 8-6'
   :'M5 6a7 3 0 1 0 14 0A7 3 0 1 0 5 6M5 6v12a7 3 0 0 0 14 0V6M5 12a7 3 0 0 0 14 0';
  path.setAttribute('d',shape);
  icon.append(path);badge.append(icon);return badge;
 }
 const [file,website,layout]=brand;
 return brandLink(file,website||officialSite,productLabel(product),layout,linked&&Boolean(website||hasSite));
}
const productPickers=new WeakMap();
let productPickerId=0;

function staticConnectorBrand(product){
 const message=messageBrand(product);
 const path=dataConnector(product)?.logoPath||message?.logoPath||snapshotBrand(product)?.logoPath
  ||jdbcWorkspace(product)?.logoPath||jdbcProfile(product)?.workspace?.logoPath;
 return path&&/^\/brand\/connections\/[a-z0-9-]{1,64}\.(png|svg)$/.test(path)?[path.split('/').at(-1),message?.website]:null;
}
function connectionBrand(product){
 return marks[product]||jdbcProfile(product)?.brand||legacyAnalytical(product)?.brand||staticConnectorBrand(product);
}
function productIcon(product,logo=connectorLogo(product)){
 const box=text('span','','connection-product-icon');
 box.setAttribute('aria-hidden','true');
 const provider=providerImage(product,logo,box,()=>productIcon(product,''));
 if(provider)return provider;
 const key=Object.keys(window.RivomeshLegacyJdbcProfiles||{}).find(id=>jdbcProfile(id).brandAliases?.includes(product))||product;
 const file=connectionBrand(key)?.[0];
 if(file){
  const image=text('img');
  image.src=bridge.publicPath('/brand/connections/'+file);image.alt='';
  box.append(image);
 }else{
  box.append(text('span',productLabel(product).slice(0,2)));
 }
 return box;
}

function productGroup(product){
 if(fileConnector(product))return 'adapterCategory_LAKEHOUSE';
 if(brokers.has(product)||messageConnector(product)||brokerWizards[product]?.protocol)return 'connectionMessagingProducts';
 if(dataConnector(product)?.category==='NOSQL'||fixedData(product))return 'adapterCategory_NOSQL';
 const category=productDetails(product)?.category||bridge.nativeSnapshot?.(product)?.category;
 if(category)return 'adapterCategory_'+category;
 return analyticalProduct(product)?'connectionAnalyticsProducts':'connectionDatabaseProducts';
}

function createProductPicker(select, settings={}){
 const productFor=option=>option?.dataset.product||option?.value||'';
 const optionName=option=>option?.dataset.pickerName||option?.textContent||'';
 const optionContext=option=>option?.dataset.pickerContext||'';
 const label=select.parentElement,caption=label.querySelector('span');
 const picker=text('div','','connection-product-picker');
 const toggle=text('button','','connection-product-toggle');
 const value=text('span','','connection-product-name');
 const context=text('span','','connection-product-context');
 const panel=text('div','','connection-product-panel');
 const search=text('input'),list=text('div','','connection-product-list');
 const protocolField=text('label','','connection-product-protocol');
 const protocolCaption=text('span'),protocolSelect=document.createElement('select');
 protocolField.append(protocolCaption,protocolSelect);
 protocolField.hidden=true;
 const profileFor=option=>settings.protocolProfiles?brokerProtocol(option?.value):null;
 const familyOptions=family=>[...select.options].filter(option=>!option.hidden&&profileFor(option)?.family===family);
 const id='product-picker-'+(++productPickerId);
 picker.classList.add('connection-product-field');
 if(settings.compact)picker.classList.add('connection-product-compact');
 caption.id=id+'-label';caption.classList.add('connection-product-caption');
 value.id=id+'-value';panel.id=id+'-options';
 toggle.type='button';toggle.setAttribute('aria-expanded','false');
 toggle.setAttribute('aria-labelledby',caption.id+' '+value.id);
 toggle.setAttribute('aria-controls',panel.id);
 search.type='search';search.autocomplete='off';
 search.enterKeyHint='done';
 const popover=typeof panel.showPopover==='function';
 if(popover)panel.setAttribute('popover','auto');
 else panel.hidden=true;
 label.replaceWith(picker);
 picker.append(caption,select,toggle,panel);
 if(settings.protocolProfiles)picker.append(protocolField);
 select.hidden=true;
 panel.append(search,list);

 const isOpen=()=>popover?panel.matches(':popover-open'):!panel.hidden;
 let observers;
 function close(){
  if(isOpen()){
   if(popover)panel.hidePopover();
   else panel.hidden=true;
  }
  toggle.setAttribute('aria-expanded','false');
  observers?.abort();
 }
 function position(){
  const trigger=toggle.getBoundingClientRect(),viewport=window.visualViewport;
  const top=viewport?.offsetTop??0, height=viewport?.height??document.documentElement.clientHeight;
  const below=top+height-trigger.bottom-12,above=trigger.top-top-12;
  const placeAbove=below<220&&above>below;
  const left=viewport?.offsetLeft??0, viewportWidth=viewport?.width??document.documentElement.clientWidth;
  const width=viewportWidth>24?Math.min(trigger.width,viewportWidth-24):trigger.width;
  const start=viewportWidth>24?Math.max(left+12,Math.min(trigger.left,left+viewportWidth-width-12)):trigger.left;
  panel.style.left=start+'px';
  panel.style.width=width+'px';
  panel.style.maxHeight=Math.max(0,Math.min(384,placeAbove?above:below))+'px';
  panel.style.top=placeAbove?'auto':trigger.bottom+6+'px';
  panel.style.bottom=placeAbove?document.documentElement.clientHeight-trigger.top+6+'px':'auto';
 }
 function choose(option){
  select.value=option.value;
  select.dispatchEvent(new Event('change',{bubbles:true}));
 }
 protocolSelect.onchange=()=>{
  const option=familyOptions(profileFor(select.selectedOptions[0])?.family)
   .find(option=>option.value===protocolSelect.value&&!option.disabled);
  if(option)choose(option);
 };
 function refreshOptions(){
  const filter=search.value.trim().toLowerCase();
  list.replaceChildren();
  const groups=new Map();
  const addedFamilies=new Set();
  for(const option of select.options){
   if(option.hidden||(settings.omitEmpty&&!option.value))continue;
   const family=profileFor(option)?.family;
   if(addedFamilies.has(family))continue;
   if(family)addedFamilies.add(family);
   const related=family?familyOptions(family):[];
   const familyName=family?productLabel(family):null;
   const names=family?[familyName,...related.flatMap(profile=>[profile.value,t(profileFor(profile).label)])]
    :[option.textContent,option.value,optionContext(option)];
   if(!names.some(name=>name.toLowerCase().includes(filter)))continue;
   const category=settings.compact?null:productGroup(productFor(option));
   if(category&&!groups.has(category)){
    const group=text('div');
    group.setAttribute('role','group');group.setAttribute('aria-label',t(category));
    group.append(text('p',t(category),'connection-product-group'));
    list.append(group);groups.set(category,group);
   }
   const item=text('button','','connection-product-option');
   const available=related.filter(profile=>!profile.disabled);
   item.type='button';item.disabled=family?!available.length:option.disabled;
   item.dataset.product=family?family:option.value;
   item.setAttribute('aria-pressed',String(family?profileFor(select.selectedOptions[0])?.family===family:option.selected));
   const identity=text('span','','connection-product-identity');
   identity.append(text('span',family?familyName:optionName(option),'connection-product-name'));
   if(settings.compact){
    if(optionContext(option))identity.append(text('span',optionContext(option),'connection-product-context'));
    item.title=option.textContent;
   }
   if(family){
    if(available.length)identity.append(text('small',available.map(profile=>t(profileFor(profile).label)).join(' · ')));
   }else if(select===$('connection-form')?.elements.product){
    const roles=availableRoles(option.value).filter(isSyncRole);
    if(roles.length)identity.append(text('small',roles.map(role=>t('connection_'+role)).join(' · ')));
   }
   item.append(productIcon(productFor(option)),identity);
   item.onclick=()=>{
    close();toggle.focus({preventScroll:true});
    if(family){
     const next=available.find(profile=>profile.selected)||available[0];
     if(next&&!next.selected)choose(next);
     if(available.length>1)protocolSelect.focus({preventScroll:true});
    }else choose(option);
   };
   (groups.get(category)||list).append(item);
  }
  if(!list.children.length){
   const empty=text('p',t(settings.emptyLabel||'connectionProductNoMatch'),'connection-product-empty');
   empty.setAttribute('role','status');list.append(empty);
  }
 }
 function open(){
  search.value='';refreshOptions();
  if(popover){
   position();
   panel.showPopover();
  }else panel.hidden=false;
  toggle.setAttribute('aria-expanded','true');
  observers=new AbortController();
  const signal=observers.signal;
  if(popover){
   window.addEventListener('resize',position,{signal});
   window.visualViewport?.addEventListener('resize',position,{signal});
   window.addEventListener('scroll',event=>{
    if(!(event.target instanceof Node)||!panel.contains(event.target))position();
   },{capture:true,signal});
  }else document.addEventListener('pointerdown',event=>{
   if(!picker.contains(event.target))close();
  },{signal});
  search.focus({preventScroll:true});
 }
 // WebKit may focus the dialog on mouse down rather than the option. Keep the search focused until click.
 list.addEventListener('mousedown',event=>{
  if(event.button===0&&event.target.closest('.connection-product-option:not(:disabled)'))event.preventDefault();
 });
 toggle.onclick=()=>isOpen()?close():open();
 panel.addEventListener('toggle',()=>{if(!isOpen())close();});
 picker.addEventListener('focusout',event=>{
  if(event.relatedTarget&&!picker.contains(event.relatedTarget))close();
 });
 picker.addEventListener('keydown',event=>{
  if(event.key==='ArrowDown'&&event.target===toggle&&!isOpen()){
   event.preventDefault();open();return;
  }
  if(!isOpen())return;
  if(event.key==='Escape'){
   event.preventDefault();event.stopPropagation();
   close();toggle.focus({preventScroll:true});return;
  }
  const choices=[...list.querySelectorAll('button:not(:disabled)')];
  if(event.target===search&&event.key==='Enter'){
   event.preventDefault();choices[0]?.click();return;
  }
  if(!['ArrowUp','ArrowDown','Home','End'].includes(event.key)||!choices.length)return;
  if(event.target===search&&['Home','End'].includes(event.key))return;
  event.preventDefault();
  const index=choices.indexOf(document.activeElement);
  const next=event.key==='Home'?0:event.key==='End'?choices.length-1:
   event.key==='ArrowDown'?Math.min(index+1,choices.length-1):index<=0?choices.length-1:index-1;
  choices[next].focus();
 });
 search.oninput=refreshOptions;
 return ()=>{
  toggle.disabled=select.disabled;
  const selected=select.selectedOptions[0], protocol=profileFor(selected);
  value.textContent=protocol?productLabel(protocol.family):optionName(selected)||caption.textContent;
  protocolField.hidden=!protocol;
  if(protocol){
   protocolCaption.textContent=t(protocol.caption);
   const profiles=familyOptions(protocol.family);
   protocolSelect.replaceChildren(...profiles.map(profile=>{
    const option=text('option',t(profileFor(profile).label));option.value=profile.value;
    option.disabled=profile.disabled;return option;
   }));
   protocolSelect.value=select.value;
   protocolSelect.disabled=select.disabled||profiles.filter(profile=>!profile.disabled).length===1;
  }
  if(settings.compact){
   const identity=text('span','','connection-product-identity');
   context.textContent=optionContext(selected);
   context.id=id+'-context';
   context.hidden=!context.textContent;
   identity.append(value,context);
   toggle.replaceChildren(productIcon(productFor(selected)),identity);
   toggle.setAttribute('aria-labelledby',[caption.id,value.id,...(context.hidden?[]:[context.id])].join(' '));
   toggle.title=selected?.textContent||'';
  }else toggle.replaceChildren(productIcon(productFor(selected)),value);
  search.placeholder=t(settings.searchLabel||'connectionSearchProducts');
  search.setAttribute('aria-label',search.placeholder);
  if(select.disabled)close();
  else if(isOpen())refreshOptions();
 };
}

function decorateProduct(select, settings){
 if(!productPickers.has(select))productPickers.set(select,createProductPicker(select,settings));
 productPickers.get(select)();
}

bridge.register({
 connectionProductNoMatch:'没有匹配的产品',connectionMessagingProducts:'消息系统',
 connectionAnalyticsProducts:'分析库',connectionDatabaseProducts:'关系数据库'
},{
 connectionProductNoMatch:'No matching products',connectionMessagingProducts:'Messaging',
 connectionAnalyticsProducts:'Analytics',connectionDatabaseProducts:'Relational databases'
});
bridge.register({connectionMoreActions:'更多',connectionActionUnavailable:'当前连接或账号无法执行此操作'},
 {connectionMoreActions:'More',connectionActionUnavailable:'This action is unavailable for the current connection or account'});
let openCardActions=null;
const expandedConnectionTests=new Set();
function setCardMenu(card,open){
 const trigger=card.querySelector('[data-connection-action="more"]');
 const items=card.querySelector('.saved-connection-menu');
 if(!trigger||!items)return;
 trigger.setAttribute('aria-expanded',String(open));
 items.hidden=!open;
 if(open&&card.isConnected)positionCardMenu(trigger,items);
}
function positionCardMenu(trigger,items){
 const rect=trigger.getBoundingClientRect(),panel=$('connections-view').getBoundingClientRect();
 const below=Math.min(window.innerHeight,panel.bottom)-rect.bottom-10;
 const above=rect.top-Math.max(0,panel.top)-10;
 const up=items.scrollHeight+2>below&&above>below;
 items.classList.toggle('opens-up',up);
 items.style.maxHeight=Math.max(0,up?above:below)+'px';
 const left=Math.max(0,panel.left)+6,right=Math.min(window.innerWidth,panel.right)-6;
 items.style.setProperty('--menu-space',Math.max(0,right-left)+'px');
 items.style.right=Math.min(rect.right-left-items.offsetWidth,Math.max(0,rect.right-right))+'px';
}
function repositionMenu(){
 if(openCardActions===null)return;
 const trigger=$('connection-list').querySelector('[data-connection-action="more"][aria-expanded="true"]');
 if(trigger)positionCardMenu(trigger,trigger.nextElementSibling);
}
window.addEventListener('resize',repositionMenu);
window.addEventListener('scroll',repositionMenu);
function closeCardMenus(){
 for(const card of $('connection-list').children)setCardMenu(card,false);
 openCardActions=null;
}
document.addEventListener('click',event=>{
 if(openCardActions!==null&&!event.target.closest('.saved-connection-overflow'))closeCardMenus();
});
document.addEventListener('keydown',event=>{
 if(event.key!=='Escape'||openCardActions===null)return;
 const card=[...$('connection-list').children].find(item=>item.dataset.connectionCard===openCardActions);
 if(!card?.contains(document.activeElement))return;
 event.preventDefault();
 closeCardMenus();
 card.querySelector('[data-connection-action="more"]')?.focus();
});
function replacementFor(opener){
 const previous=opener?.closest('[data-connection-card]');
 if(!visible||!previous)return null;
 const key=control=>control.dataset.connectionAction||control.dataset.connectionCheck||control.getAttribute('href');
 const action=key(opener);
 if(!action)return null;
 const card=[...$('connection-list').children].find(item=>item.dataset.connectionCard===previous.dataset.connectionCard);
 const replacement=card&&[...card.querySelectorAll('button:not(:disabled), a[href], summary')].find(control=>key(control)===action);
 return replacement?.closest('[hidden]')?card.querySelector('[data-connection-action="more"]'):
  replacement||card?.querySelector('button[data-connection-action="edit"]:not(:disabled)')||$('connections-nav');
}
function renderProbeNodes(){
 const panel=$('connection-probe-executors');
 if(!panel)return;
 const enabled=bridge.can('ACCOUNT_ADMIN')
  ?catalog?.some(product=>product.connectionProbeRouting==='RATIS_EXECUTOR'||product.connectionExplorerRouting==='RATIS_EXECUTOR')
  :probeNodes.length>0&&entries.some(entry=>entry.probeRoles?.length);
 panel.classList.toggle('hidden',!enabled);
 if(!enabled)return;
 const control=$('connection-probe-executor');
 const current=text('option',t('connectionProbeCurrent'));current.value='';
 control.replaceChildren(current,...probeNodes.map(node=>{
  const option=text('option',node.id);option.value=node.id;return option;
 }));
 control.value=probeNode;
 const more=$('connection-probe-next');more.hidden=!probeNodesNext;more.disabled=probeNodesBusy;
 $('connection-probe-node-status').textContent=probeNodesError||(probeNodesBusy?t('pending'):'');
}
async function loadProbeNodes(after=''){
 if(probeNodesBusy||!catalog?.some(product=>product.connectionProbeRouting==='RATIS_EXECUTOR'||product.connectionExplorerRouting==='RATIS_EXECUTOR'))return;
 const ticket=++probeNodesVersion;
 probeNodesBusy=true;probeNodesError='';renderProbeNodes();
 try{
  const page=await bridge.api('/nodes?limit=50'+(after?'&after='+encodeURIComponent(after):''));
  if(ticket!==probeNodesVersion)return;
  const scope=bridge.session()?.nodeScope;
  const eligible=page.nodes.filter(node=>node.state==='HEALTHY'&&node.id!==page.localNodeId
   &&['CONTROLLER_WORKER','AGENT'].includes(node.role)&&(!scope||scope.includes(node.id)));
  probeNodes=after?[...probeNodes,...eligible]:eligible;
  if(!probeNodes.some(node=>node.id===probeNode))probeNode='';
  probeNodesNext=page.next;
 }catch(cause){
  if(ticket===probeNodesVersion)probeNodesError=cause.message;
 }finally{
  if(ticket===probeNodesVersion){probeNodesBusy=false;renderProbeNodes();}
 }
}
function explorerRouting(product,entry){
 const routing={formats:product.connectionCatalogFormats,preview:product.connectionExplorerPreview,
  roles:product.connectionExplorerRoles,
  catalogGuidance:(entry.lastTest?.serverTopology==='DISTRIBUTED'||product.connectionExplorerPreview===false)
   ?jdbcProfile(entry.product)?.catalogGuidance:null};
 if(product.connectionExplorerRouting==='RATIS_EXECUTOR')
  Object.assign(routing,{nodes:probeNodes.map(node=>node.id),executor:probeNode});
 return routing;
}
function renderConnectionFilters(){
 const values=[...new Set([...Object.keys(names),...(catalog||[]).map(product=>product.id)])];
 values.sort((a,b)=>productLabel(a).localeCompare(productLabel(b)));
 const choices=[['',t('connectionAllProducts')],...values.map(id=>[id,productLabel(id)])];
 const signature=JSON.stringify(choices);
 if(signature===connectionFilterOptions)return;
 connectionFilterOptions=signature;
 const select=$('connection-filter-product'),value=select.value;
 select.replaceChildren(...choices.map(([id,label])=>{
  const option=text('option',label);option.value=id;return option;
 }));
 select.value=values.includes(value)?value:'';
}
function render(){
 const admin=bridge.can('ACCOUNT_ADMIN');
 $('connections-nav').textContent=t('connections');
 $('connections-nav').disabled=!admin&&!bridge.session?.()?.connectionStatusAvailable;
 document.querySelectorAll('[data-connections-i18n]').forEach(item=>item.textContent=t(item.dataset.connectionsI18n));
 $('connection-pagination').setAttribute('aria-label',t('connectionPages'));
 if(!visible)return;
 renderConnectionFilters();
 renderProbeNodes();
 $('connection-create').classList.toggle('hidden',!admin&&!canCreateConnection());
 $('connection-status-access').classList.toggle('hidden',!admin);
 $('connection-reload').disabled=pending;
 $('connection-create').disabled=pending||!catalog?.length;
 $('connection-next').disabled=pending||!next;
 $('connection-pagination').classList.toggle('hidden',!connectionPages.length&&!next);
 $('connection-first').classList.toggle('hidden',connectionPages.length<2);
 $('connection-first').disabled=pending||connectionPages.length<2;
 $('connection-previous').disabled=pending||!connectionPages.length;
 $('connection-page-status').textContent=pending?'':t('listPage').replace('{page}',connectionPages.length+1).replace('{count}',entries.length);
 const trademarks=[...new Set(entries.map(({product})=>legacyMessages[product]?.trademark||fixedData(product)?.trademark).filter(Boolean))];
 const trademarksNotice=$('connection-trademarks');
 trademarksNotice.textContent=trademarks.map(t).join(' ');
 trademarksNotice.classList.toggle('hidden',!trademarks.length);
 $('connection-message').textContent=error||(pending?t('pending'):entries.length?'':t(Object.keys(connectionFilters).length?'connectionNoMatch':admin?'connectionEmpty':'connectionStatusEmpty'));
 const root=$('connection-list');
 const focused=root.contains(document.activeElement)?document.activeElement:null;
 for(const evidence of root.querySelectorAll('.saved-connection-test')){
  const id=evidence.closest('[data-connection-card]').dataset.connectionCard;
  if(evidence.open)expandedConnectionTests.add(id);else expandedConnectionTests.delete(id);
 }
 root.replaceChildren();
 for(const entry of entries){
  const card=text('article','','saved-connection-card');
  const identity=text('header','','saved-connection-heading'),summary=text('div','','saved-connection-summary');
  const actions=text('div','','saved-connection-actions');
  card.append(identity,summary);
  card.dataset.connectionCard=entry.id;
  const logo=brandMark(entry.product);if(logo)identity.append(logo);
  const product=catalog?.find(row=>row.id===entry.product);
  const identityOnly=['LOCAL_IDENTITY','NATIVE_ENGINE_IDENTITY'].includes(product?.connectionProbe);
  if(product?.providerProblem)summary.append(text('p',t(product.providerProblem),'subtle'));
  if(entry.managedCa)summary.append(text('p',t('managedFileConnectionConfigured'),'subtle'));
  const roles=Array.isArray(entry.roles)?entry.roles:entry.roles?Object.keys(entry.roles):availableRoles(entry.product);
  const edit=text('button',t('connectionEdit'),'quiet');edit.type='button';edit.onclick=()=>openEditor(entry);
  edit.dataset.connectionAction='edit';
  const protocol=brokerProtocol(entry.product);
  const productCaption=protocol?[productLabel(protocol.family),t(protocol.label)]:[productLabel(entry.product)];
  const title=text('div','','saved-connection-name');
  const meta=text('div','','saved-connection-meta');
  meta.append(text('p',[...productCaption,
   ...roles.filter(isSyncRole).map(role=>t('connection_'+(role==='SINK'&&product?.journalOnly?'JOURNAL':role)))].join(' · ')),
   text('span',t(!admin&&entry.status==='UNTESTED'?'connectionStatusNotObserved':'connection_'+entry.status),'badge'));
  title.append(text('strong',entry.name),meta);
  identity.append(title);
  const manager=admin||bridge.tenantAdministrator()&&entry.canEdit===true;
  if(manager){
   const address=text('div','','saved-connection-address');
   address.append(text('code',entry.id),text('p',entry.endpoint,'route'));
   summary.append(address);
  }
  if(entry.archivedAt){
   const archiveState=text('div','','connection-archive-status');
   const time=text('time',new Date(entry.archivedAt).toLocaleString());time.dateTime=entry.archivedAt;
   archiveState.append(text('span',t('ARCHIVED'),'badge'),time);
   summary.append(archiveState);
  }
  if(admin||entry.archiveRevision){
   const archive=text('button',t(entry.archivedAt?'connectionRestore':'connectionArchive'),'quiet');
   archive.dataset.connectionAction=entry.archivedAt?'restore':'archive';
   archive.type='button';archive.disabled=pending||archivingConnections.has(entry.id)||testing.has(entry.id);
   archive.onclick=()=>changeConnectionArchive(entry);
   if(manager&&!entry.archivedAt)actions.append(edit);
   actions.append(archive);
  }
  if(!admin&&entry.canRename){
   const rename=text('button',t('connectionRename'),'quiet');
   rename.type='button';rename.dataset.connectionAction='rename';
   rename.onclick=()=>openDelegatedEditor(entry);
   actions.append(rename);
  }
  if(entry.configurationRevision&&Object.keys(entry.configurationRoles??{}).length){
   const settings=text('button',t('connectionConfigureRole'),'quiet');
   settings.type='button';settings.dataset.connectionAction='role-settings';
   settings.onclick=()=>openRoleSettings(entry);actions.append(settings);
  }
  if(entry.credentialRevision){
   const rotate=text('button',t('connectionRotateCredential'),'quiet');
   rotate.type='button';rotate.dataset.connectionAction='rotate-credential';
   rotate.onclick=()=>openCredentialRotation(entry);
   actions.append(rotate);
  }
  if(admin&&entry.creatorAccessActive){
   const revoke=text('button',t('connectionRevokeCreator'),'quiet');
   revoke.type='button';revoke.dataset.connectionAction='revoke-creator';
   revoke.onclick=async()=>{
    if(!window.confirm(t('connectionRevokeCreatorQuestion')))return;
    revoke.disabled=true;
    try{
     await bridge.api('/connections/'+encodeURIComponent(entry.id)+'/creator-access',{
      method:'DELETE',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
      body:JSON.stringify({expectedRevision:entry.revision})
     });
     await load();
    }catch(cause){error=cause.message;render();}
   };
   actions.append(revoke);
  }
  const catalogGuidance=jdbcProfile(entry.product)?.catalogGuidance;
  if(catalogGuidance){
   const scope=product?.connectionExplorer===catalogGuidance.capability?catalogGuidance.message:identityOnly?'connectionIdentityOnly':null;
   if(scope)summary.append(text('p',t(scope),'subtle'));
  }
  if(entry.lastTest){
   const last=entry.lastTest;
   const code=last.code==='CONNECTION_REACHABLE'
    ?fileConnector(entry.product)?'mountedFileReachable':identityOnly?'connectionIdentityVerified':last.code:last.code;
   const evidence=text('details','','saved-connection-test'),facts=text('dl');
   const field=(key,value)=>{
    if(value)facts.append(text('dt',t(key)),text('dd',value));
   };
   field('connectionTestObservedAt',new Date(last.observedAt).toLocaleString());
   field('connectionTestNode',last.nodeId);
   field('connectionTestRevision',last.revision);
   field('connectionDetectedVersion',last.serverVersion);
   const origin=[last.role?t('connection_'+last.role):t('connectionTestShared'),
    last.serverTopology?t((jdbcProfile(entry.product)?.topologyLabelPrefix||'topology_')+last.serverTopology):null].filter(Boolean);
   const toggle=text('summary',[t(code),...origin].join(' · '));
   toggle.dataset.connectionAction='test-evidence';
   evidence.open=expandedConnectionTests.has(entry.id);
   evidence.append(toggle,facts);
   summary.append(evidence);
  }
  if(entry.canReadMetrics)appendHistory(actions,entry);
  if(!manager||entry.archivedAt){
   for(const role of entry.probeRoles??[])appendProbeAction(actions,entry,role);
   appendCardActions(card,actions);root.append(card);continue;
  }
  const batch=admin&&window.RivomeshConnectionBatch?.button(entry.id);
  if(batch){batch.dataset.connectionAction='batch';actions.append(batch);}
  const browseCaption=explorerCaption(product);
  if(window.RivomeshConnectionExplorer&&browseCaption
    &&(!product.connectionExplorerRoles||roles.some(role=>product.connectionExplorerRoles.includes(role)))){
   const browse=text('button',t(browseCaption),'quiet');
   browse.dataset.connectionAction='browse';
   browse.type='button';browse.onclick=()=>window.RivomeshConnectionExplorer.open(entry,explorerRouting(product,entry));
   actions.append(browse);
  }
  const sourceProbe=typeof product?.connectionProbe==='string'&&product.connectionProbe.startsWith('LOCAL_')
   &&product.connectionProbe.endsWith('_SOURCE');
  const testRoles=!admin?(entry.probeRoles??[]):Array.isArray(product?.connectionProbeRoles)
   ?roles.filter(role=>product.connectionProbeRoles.includes(role))
   :identityOnly||['LOCAL_JDBC','LOCAL_DATA'].includes(product?.connectionProbe)?roles.length?roles:[null]
   :sourceProbe&&roles.includes('SOURCE')?['SOURCE']:[];
  if(testRoles.length){
   for(const role of testRoles)appendProbeAction(actions,entry,role,product,identityOnly);
   if(!entry.canReadMetrics)appendHistory(actions,entry);
  }
  if(window.RivomeshConnectionReadiness&&catalog?.some(row=>row.id===entry.product&&row.connectionPreflight==='LOCAL_JDBC')){
   const checks=text('div','','saved-connection-checks');
   for(const role of roles.filter(isSyncRole)){
    const check=text('button',t(role==='SOURCE'?'connectionCheckSource':product?.journalOnly?'connectionCheckJournal':'connectionCheckSink'),'quiet');
    check.type='button';check.dataset.connectionCheck=role;
    check.onclick=()=>window.RivomeshConnectionReadiness.open(entry,role,undefined,role==='SINK'&&product?.journalOnly);checks.append(check);
   }
   actions.append(checks);
  }
  const nativeWorkspace=admin?bridge.session()?.sqlWorkspaceAvailable:bridge.canOpenSqlWorkspace();
  const scopedWorkspace=bridge.session()?.connectionQueryAvailable&&bridge.can('WORKSPACE_READ');
  if(window.RivomeshSqlWorkspace&&(nativeWorkspace&&(product?.nativeSql||product?.connectionCatalogFormats?.length)
     ||!nativeWorkspace&&scopedWorkspace&&product?.connectionQuery==='LOCAL_SQL')){
   const query=text('button',t(nativeWorkspace?(((fixedData(entry.product)||dataConnector(entry.product))||bridge.nativeSnapshot?.(entry.product)?.dataWorkspaceButton)?'dataWorkspaceButton':'query-workspace'):'query-workspace'),'quiet');query.type='button';
   query.dataset.connectionAction='query';
   query.onclick=()=>window.RivomeshSqlWorkspace.open(entry);
   actions.append(query);
  }
  appendCardActions(card,actions);
  root.append(card);
 }
 repositionMenu();
 replacementFor(focused)?.focus({preventScroll:true});
 if(dialog.open)setInputs();
}
function appendCardActions(card,actions){
 const items=[...actions.querySelectorAll('button')];
 const primary=(keys,label)=>{
  const index=items.findIndex(item=>keys.includes(item.dataset.connectionAction));
  if(index>=0)return items.splice(index,1)[0];
  const button=text('button',t(label),'quiet');button.type='button';button.disabled=true;
  button.title=t('connectionActionUnavailable');
  button.dataset.connectionAction=keys[0];return button;
 };
 const edit=primary(['edit','rename'],'connectionEdit'),browse=primary(['browse'],'explorerOpen');
 for(const button of [edit,browse])if(!button.title)button.title=button.textContent;
 const more=text('button',t('connectionMoreActions')+' ▾','quiet');
 more.type='button';more.dataset.connectionAction='more';more.disabled=!items.length;
 const overflow=text('div','','saved-connection-overflow'),menu=text('div','','saved-connection-menu');
 menu.append(...items);overflow.append(more,menu);
 actions.replaceChildren(edit,browse,overflow);
 for(const item of items)item.addEventListener('click',closeCardMenus);
 more.onclick=()=>{
  const open=openCardActions!==card.dataset.connectionCard;
  closeCardMenus();
  if(open){openCardActions=card.dataset.connectionCard;setCardMenu(card,true);}
 };
 const paths={
  edit:'M4 15v5h5L20 9l-5-5L4 15zm9-9l5 5',
  rename:'M4 15v5h5L20 9l-5-5L4 15zm9-9l5 5',
  archive:'M4 8h16v12H4z M3 4h18v4H3z M9 12h6',
  restore:'M4 8h16v12H4z M12 16V4m-4 4l4-4 4 4',
  batch:'M8 3h12v14M4 7h12v14H4z M7 13h6m-3-3v6',
  browse:'M3 6h7l2 2h9v11H3z',
  history:'M3 12a9 9 0 1 1 3 6.7M3 7v5h5m4-4v5l3 2',
  query:'M3 5h18v14H3z M7 9l3 3-3 3m6 0h4',
  test:'M3 12h4l3-6 4 12 3-6h4',
  check:'M12 3l8 4v5c0 4-4 7-8 9-4-2-8-5-8-9V7zm-4 9l3 3 5-6'
 };
 for(const button of actions.querySelectorAll('button')){
  const action=button.dataset.connectionAction;
  const path=paths[button.dataset.connectionCheck?'check':action?.startsWith('test-')?'test':action];
  if(!path)continue;
  const ns='http://www.w3.org/2000/svg',icon=document.createElementNS(ns,'svg'),line=document.createElementNS(ns,'path');
  icon.setAttribute('viewBox','0 0 24 24');
  icon.setAttribute('aria-hidden','true');
  line.setAttribute('d',path);
  line.setAttribute('fill','none');line.setAttribute('stroke','currentColor');
  line.setAttribute('stroke-width','1.7');line.setAttribute('stroke-linecap','round');line.setAttribute('stroke-linejoin','round');
  icon.append(line);button.prepend(icon);
 }
 card.append(actions);
 setCardMenu(card,items.length>0&&openCardActions===card.dataset.connectionCard);
}
function closeHistory(){
 if(!history)return;
 const {dialog,content}=history;
 history=null;window.RivomeshConnectionMetrics?.clear(content);dialog.close();dialog.remove();
}
function appendHistory(actions,entry){
 if(!window.RivomeshConnectionMetrics)return;
 const trend=text('button',t('connectionHistory'),'quiet');
 trend.dataset.connectionAction='history';
 trend.type='button';trend.onclick=()=>openHistory(entry);actions.append(trend);
}
function openHistory(connection){
 closeHistory();
 const dialog=text('dialog','','failure-review-dialog'),content=text('section'),range=text('select');
 for(const [days,label] of [[1,'connectionDay'],[7,'connectionWeek'],[30,'connectionMonth']]){
  const option=text('option',t(label));option.value=days;range.append(option);
 }
 range.value='7';
 range.setAttribute('aria-label',t('connectionHistory'));
 const close=text('button',t('connectionClose'),'quiet'),title=text('h2',t('connectionHistory')+' · '+connection.name);
 close.onclick=closeHistory;
 dialog.setAttribute('aria-label',title.textContent);
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeHistory();});
 bridge.layoutDialog(dialog,title,close,[text('p',t('connectionHistoryNode'),'subtle'),range,content]);
 document.body.append(dialog);
 const current={dialog,content};
 history=current;
 bridge.showManagedDialog(dialog);
 let request=0;
 async function load(){
  const observed=++request;
  content.replaceChildren(text('p',t('pending'),'subtle'));
  try{
   const data=await bridge.resourceApi('/connections/'+encodeURIComponent(connection.id)+'/metrics?days='+range.value);
   if(history===current&&observed===request)
    window.RivomeshConnectionMetrics.render(content,data,{labelKey:'connectionLatency',quantity:'milliseconds',summary:true});
  }catch(error){
   if(history===current&&observed===request)content.replaceChildren(text('p',error.message,'callout warning'));
  }
 }
 range.onchange=load;load();
}
function appendProbeAction(actions,entry,role,product,identityOnly){
 const inProgress=testing.get(entry.id);
 const label=identityOnly?'connectionTestIdentity':role==='SOURCE'?'connectionTestSource':role==='SINK'
  ?(product?.journalOnly?'connectionTestJournal':'connectionTestSink'):'connectionTest';
 const button=text('button',t(inProgress?.role===role?'connectionTesting':label),'quiet');
 button.dataset.connectionAction='test-'+(role||'shared');
 button.dataset.connectionTest=role||'shared';
 button.type='button';button.disabled=Boolean(inProgress);
 button.onclick=()=>testConnection(entry,role);actions.append(button);
}
async function testConnection(entry,role){
 const admin=bridge.can('ACCOUNT_ADMIN');
 const revision=admin?entry.revision:entry.probeRevision;
 if(testing.has(entry.id)||!revision||!admin&&!entry.probeRoles?.includes(role))return;
 const request=bridge.requestId();
 const routed=admin?catalog?.some(product=>product.id===entry.product&&product.connectionProbeRouting==='RATIS_EXECUTOR'):probeNodes.length>0;
 const executorNodeId=routed?probeNode:'';
 const attempt={role};testing.set(entry.id,attempt);render();
 try{
  const result=await bridge.resourceApi('/connections/'+encodeURIComponent(entry.id)+'/test',
   {method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':request},
    body:JSON.stringify({expectedRevision:revision,...(role?{role}:{}),...(executorNodeId?{executorNodeId}:{})})});
  if(testing.get(entry.id)!==attempt)return;
  if(result?.id!==entry.id||result.revision!==revision||result.lastTest?.revision!==revision
   ||role&&result.lastTest.role!==role||executorNodeId&&result.lastTest.nodeId!==executorNodeId)
   throw new Error(t('CONNECTION_TEST_SUPERSEDED'));
  entries=entries.map(row=>row.id===entry.id&&(admin?row.revision:row.probeRevision)===revision
   ?admin?result:{...row,lastTest:result.lastTest,status:result.status}:row);
 }catch(cause){
  if(testing.get(entry.id)===attempt)bridge.notify(cause.message);
 }finally{
  if(testing.get(entry.id)===attempt){testing.delete(entry.id);render();}
 }
}
async function changeConnectionArchive(entry){
 const revision=bridge.can('ACCOUNT_ADMIN')?entry.revision:entry.archiveRevision;
 if(!revision||archivingConnections.has(entry.id))return;
 const operations=archivingConnections;operations.add(entry.id);error='';render();
 try{
  await bridge.resourceApi('/connections/'+encodeURIComponent(entry.id)+(entry.archivedAt?'/restore':'/archive'),{
   method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
   body:JSON.stringify({expectedRevision:revision})
  });
  if(operations===archivingConnections)await load();
 }catch(cause){if(operations===archivingConnections)error=cause.message;}
 finally{if(operations===archivingConnections){operations.delete(entry.id);render();}}
}
async function load(after=connectionAfter,pages=connectionPages,filters=connectionFilters){
 const admin=bridge.can('ACCOUNT_ADMIN');
 if(!visible||pending||!admin&&!bridge.session?.()?.connectionStatusAvailable)return;
 const ticket=++pageGeneration;
 pending=true;error='';render();
 const query=new URLSearchParams({limit:'20',...filters});
 if(after)query.set('after',after);
 const route=admin?'/connections':'/connection-status';
 try{
  let [products,page]=await Promise.all([
   !(admin||canCreateConnection())||catalog?Promise.resolve(catalog):bridge.resourceApi('/connection-products'),
   bridge.resourceApi(route+'?'+query)
  ]);
  if(ticket!==pageGeneration)return;
  if(after&&!page.connections.length){
   query.delete('after');page=await bridge.resourceApi(route+'?'+query);
   if(ticket!==pageGeneration)return;
   after='';pages=[];
  }
  connectionAfter=after;connectionPages=pages;connectionFilters=filters;
  catalog=products;entries=page.connections;next=page.next;
  if(admin&&!after)void loadProbeNodes();
  if(!admin){
   probeNodes=page.probeExecutors??[];
   probeNodesNext=null;
   if(!probeNodes.some(node=>node.id===probeNode))probeNode='';
  }
 }catch(cause){if(ticket===pageGeneration)error=cause.message;}
 finally{if(ticket===pageGeneration){pending=false;render();}}
}
function closeStatusAccess(){
 if(!statusDialog)return;
 const closing=statusDialog;statusDialog=null;closing.close();closing.remove();
}
async function openStatusAccess(){
 if(!bridge.can('ACCOUNT_ADMIN'))return;
 closeStatusAccess();
 const editor=text('dialog'),title=text('h2',t('connectionStatusAccess')),close=text('button','×','quiet');
 title.id='connection-status-access-title';editor.setAttribute('aria-labelledby',title.id);
 close.setAttribute('aria-label',t('connectionClose'));close.onclick=closeStatusAccess;
 const account=document.createElement('select'),ids=document.createElement('textarea');
 ids.rows=6;ids.maxLength=13000;ids.disabled=true;account.disabled=true;
 const accountLabel=text('label',t('connectionStatusAccount')),idsLabel=text('label',t('connectionStatusIds'));
 accountLabel.append(account);idsLabel.append(ids);
 const feedback=text('p',t('pending'),'subtle');feedback.setAttribute('role','status');
 const save=text('button',t('connectionStatusSave'),'primary');save.type='button';save.disabled=true;
 const footer=text('div');footer.append(save);
 bridge.layoutDialog(editor,title,close,[accountLabel,idsLabel,text('p',t('connectionStatusHelp'),'subtle'),feedback],footer);
 editor.addEventListener('cancel',event=>{event.preventDefault();closeStatusAccess();});
 document.body.append(editor);statusDialog=editor;bridge.showManagedDialog(editor);
 let revision=null,version=0;
 const active=()=>statusDialog===editor;
 const route=()=>'/connection-access/'+encodeURIComponent(account.value);
 async function read(){
  const current=++version;
  ids.value='';ids.disabled=true;save.disabled=true;feedback.textContent=t('pending');
  try{
   const value=await bridge.api(route());
   if(!active()||current!==version)return;
   revision=value.revision;ids.value=value.connections.join('\n');ids.disabled=false;save.disabled=false;feedback.textContent='';
  }catch(cause){if(active()&&current===version)feedback.textContent=cause.message;}
 }
 save.onclick=async()=>{
  if(save.disabled)return;
  account.disabled=true;ids.disabled=true;save.disabled=true;feedback.textContent=t('pending');
  const connections=ids.value.split(/[\s,]+/).filter(Boolean);
  try{
   const result=await bridge.api(route(),{method:'PUT',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
    body:JSON.stringify({expectedRevision:revision,connections})});
   if(!active())return;
   revision=result.revision;ids.value=result.connections.join('\n');feedback.textContent=t('connectionStatusSaved');
  }catch(cause){if(active())feedback.textContent=cause.message;}
  finally{if(active()){account.disabled=false;ids.disabled=false;save.disabled=false;}}
 };
 account.onchange=read;
 try{
  const page=await bridge.api('/accounts');
  if(!active())return;
  const readers=(page.users||[]).filter(user=>user.enabled&&!user.deleted&&user.role!=='ADMIN');
  for(const reader of readers){const option=text('option',reader.id);option.value=reader.id;account.append(option);}
  if(!readers.length){feedback.textContent=t('connectionStatusNoAccounts');return;}
  account.disabled=false;await read();
 }catch(cause){if(active())feedback.textContent=cause.message;}
}
function closeEditor(){
 editorGeneration++;saving=false;selected=null;wizardEditor=null;sourceRepairEditor=null;form.reset();
 $('connection-error').textContent='';if(dialog.open)dialog.close();
}
function openRoleSettings(entry){
 const dialog=text('dialog'),title=text('h2',t('connectionConfigureRole')),close=text('button','×','quiet');
 const form=text('form'),role=text('select'),fields=text('div','','form-grid'),feedback=text('p','','subtle');
 const save=text('button',t('connectionSave'),'primary'),footer=text('div');footer.append(save);
 title.id='connection-role-settings-title';dialog.setAttribute('aria-labelledby',title.id);
 close.type='button';close.setAttribute('aria-label',t('connectionClose'));close.onclick=()=>dialog.close();
 form.id='connection-role-settings-form';feedback.setAttribute('role','status');save.type='submit';save.setAttribute('form',form.id);
 const roleLabel=text('label',t('connectionUsage'));roleLabel.append(role);form.append(roleLabel,fields);
 for(const key of Object.keys(entry.configurationRoles)){
  const option=text('option',t('connection_'+key));option.value=key;role.append(option);
 }
 const labels={database:'connectionSourceDatabase',expectedVersion:'connectionExpectedVersion',
  businessSchema:'connectionBusinessSchema',managementSchema:'connectionManagementSchema'};
 function showFields(){
  fields.replaceChildren(...Object.entries(entry.configurationRoles[role.value]).map(([key,value])=>{
   const label=text('label',t(labels[key])),input=text('input');
   input.name=key;input.value=value;input.maxLength=key==='database'?128:63;label.append(input);return label;
  }));
 }
 role.onchange=showFields;showFields();
 form.append(text('p',t('connectionRoleSettingsHelp'),'subtle'),feedback);
 bridge.layoutDialog(dialog,title,close,[form],footer);
 dialog.addEventListener('close',()=>dialog.remove(),{once:true});
 form.onsubmit=async event=>{
  event.preventDefault();if(save.disabled)return;
  const settings=Object.fromEntries([...fields.querySelectorAll('input')]
   .map(input=>[input.name,input.value.trim()]).filter(([name,value])=>value!==entry.configurationRoles[role.value][name])
   .map(([name,value])=>[name,value||null]));
  if(!Object.keys(settings).length){dialog.close();return;}
  save.disabled=true;feedback.textContent='';
  try{
   await bridge.resourceApi('/connections/'+encodeURIComponent(entry.id)+'/role-settings',{
    method:'PUT',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
    body:JSON.stringify({expectedRevision:entry.configurationRevision,role:role.value,settings})
   });
   dialog.close();bridge.notify(t('connectionSaved'));await load();
  }catch(cause){feedback.textContent=cause.message;}
  finally{save.disabled=false;}
 };
 document.body.append(dialog);bridge.showManagedDialog(dialog);
}
function openCredentialRotation(entry){
 const editor=text('dialog'),title=text('h2',t('connectionRotateCredential')),close=text('button','×','quiet');
 const fieldset=text('form'),secret=text('input'),feedback=text('p','','subtle');
 title.id='connection-rotation-title';editor.setAttribute('aria-labelledby',title.id);
 close.type='button';close.setAttribute('aria-label',t('connectionClose'));close.onclick=()=>editor.close();
 fieldset.id='connection-rotation-form';feedback.setAttribute('role','status');
 secret.type='password';secret.required=true;secret.maxLength=4096;secret.autocomplete='new-password';
 const row=text('label',t('connectionCredential'));row.append(secret);fieldset.append(row);
 fieldset.append(text('p',t('connectionCredentialRevisionHelp'),'subtle'),feedback);
 const save=text('button',t('connectionSave'),'primary');
 save.type='submit';save.setAttribute('form',fieldset.id);
 bridge.layoutDialog(editor,title,close,[fieldset],save);
 editor.addEventListener('close',()=>{secret.value='';editor.remove();},{once:true});
 fieldset.onsubmit=async event=>{
  event.preventDefault();if(save.disabled)return;
  save.disabled=true;feedback.textContent='';
  try{
   await bridge.resourceApi('/connections/'+encodeURIComponent(entry.id)+'/credentials',{
    method:'PUT',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
    body:JSON.stringify({expectedRevision:entry.credentialRevision,credential:secret.value})
   });
   editor.close();bridge.notify(t('connectionSaved'));await load();
  }catch(cause){feedback.textContent=cause.message;}
  finally{save.disabled=false;}
 };
 document.body.append(editor);bridge.showManagedDialog(editor);
}
function canCreateConnection(){
 const session=bridge.session?.();
 return session?.tenantChoices ? session.tenantChoices.find(choice=>choice.id===$('tenant-select').value)?.connectionCreateAvailable
  : session?.connectionCreateAvailable;
}
function openDelegatedEditor(entry=null){
 const create=entry===null;
 if(create&&!canCreateConnection()||!create&&!entry.canRename)return;
 const editor=text('dialog'),title=text('h2',t(create?'connectionCreate':'connectionRename'));
 const close=text('button','×','quiet'),cancel=text('button',t('connectionCancel'),'quiet');
 const save=text('button',t('connectionSave'),'primary'),feedback=text('p','','subtle');
 feedback.setAttribute('role','status');
 title.id='connection-delegated-title';editor.setAttribute('aria-labelledby',title.id);
 close.setAttribute('aria-label',t('connectionClose'));
 const fields=text('form'),footer=text('div');
 fields.id='connection-delegated-form';
 save.type='submit';save.setAttribute('form',fields.id);
 cancel.type=close.type='button';footer.append(cancel,save);
 const name=text('input');name.required=true;name.maxLength=120;name.value=entry?.name||'';
 function label(key,input){const field=text('label');field.append(text('span',t(key)),input);fields.append(field);}
 label('connectionName',name);
 const product=text('select'),id=text('input'),endpoint=text('input'),username=text('input'),credential=text('input');
 const roles=text('section');
 let updateCa;
 if(create){
  const products=catalog.filter(row=>!row.providerProblem);
  if(!products.length)return;
  for(const row of products){
   const option=text('option',productLabel(row.id));option.value=row.id;product.append(option);
  }
  id.required=true;id.pattern='[a-z0-9][a-z0-9._\\-]{0,63}';label('connectionId',id);
  editor.classList.add('connection-create-dialog');
  fields.className='connection-editor-grid';
  label('connectionProduct',product);
  username.maxLength=256;username.autocomplete='off';label('connectionOptionalUsername',username);
  endpoint.required=true;endpoint.maxLength=4096;label('connectionEndpoint',endpoint);
  const description=text('small');
  description.className='connection-editor-help';description.id='connection-delegated-endpoint-help';
  endpoint.setAttribute('aria-describedby',description.id);
  endpoint.parentElement.append(description);
  endpoint.oninput=()=>{description.textContent=endpointDescription(product.value,endpoint.value);};
  endpoint.parentElement.className='connection-editor-span';
  credential.type='password';credential.autocomplete='new-password';label('connectionOptionalCredential',credential);
  const help=text('p',t('connectionDelegatedHelp'),'subtle');
  credential.parentElement.className='connection-editor-span';
  roles.className='connection-roles connection-editor-span';
  help.classList.add('connection-editor-span');
  fields.append(roles,help);
  function showRoles(){
   const layout=connectionForm(product.value);
   showAuthentication(layout.authentication,username,credential,false,false,layout);
   decorateProduct(product,{protocolProfiles:true});
   endpoint.placeholder=endpointExample(product.value);
   description.textContent=endpointDescription(product.value,endpoint.value);
   if(!id.value||id.value===id.dataset.suggestion){
    id.value=bridge.suggestedResourceId('conn',product.value);
    id.dataset.suggestion=id.value;
   }
   roles.replaceChildren(text('h3',t('connectionUsage')));
   for(const role of availableRoles(product.value).filter(isSyncRole)){
    const choice=text('input');choice.type='checkbox';choice.value=role;
    choice.checked=true;
    const group=text('fieldset','','connection-role'),heading=text('div','','connection-role-heading');
    const field=text('label','','connection-role-toggle'),status=text('span','','connection-role-status');
    field.append(choice,text('span',t(role==='SOURCE'?'connectionEnableSource':'connectionEnableSink')));
    heading.append(field,status);group.append(heading);roles.append(group);
    const scope=text('input');
    if(bridge.session()?.tenantChoices&&layout.roleFields[role]?.includes(role==='SOURCE'?'database':'businessSchema')){
     const source=role==='SOURCE',label=text('label');
     scope.name=source?'database':'businessSchema';
     scope.pattern='[A-Za-z_][A-Za-z0-9_]{0,62}';scope.maxLength=63;
     label.append(text('span',t(source?'connectionSourceDatabase':'connectionBusinessSchema')),scope);
     group.append(label);
    }
    choice.onchange=()=>{
     scope.disabled=!choice.checked;
     group.dataset.enabled=String(choice.checked);
     status.textContent=t(choice.checked?'connectionRoleEnabled':'connectionRoleDisabled');
    };
    choice.onchange();
   }
   roles.hidden=!roles.querySelector('input');
  }
  product.addEventListener('change',()=>{username.value='';credential.value='';showRoles();});showRoles();
  if(bridge.session()?.tenantChoices){
   product.name='product';endpoint.name='endpoint';
   const tools=window.RivomeshManagedFiles;
   updateCa=()=>{help.textContent=t(tools?.tenantCaTools(editor,fields,product.value)?'connectionTenantCaHelp':'connectionDelegatedHelp');};
   product.addEventListener('change',updateCa);
   editor.addEventListener('close',()=>tools?.releaseTenantTools(editor),{once:true});
  }
 }
 bridge.layoutDialog(editor,title,close,[fields,feedback],footer);
 if(create)fields.parentElement.classList.add('connection-editor-body');
 close.onclick=cancel.onclick=()=>editor.close();
 editor.addEventListener('close',()=>editor.remove(),{once:true});
 let requestId=bridge.requestId();
 fields.addEventListener('input',()=>{requestId=bridge.requestId();});
 product.addEventListener('change',()=>{requestId=bridge.requestId();});
 fields.onsubmit=async event=>{
  event.preventDefault();if(save.disabled)return;
  const payload=create?{name:name.value,id:id.value,product:product.value,endpoint:endpoint.value,username:username.disabled?'':username.value,
   roles:Object.fromEntries([...roles.querySelectorAll(':checked')].map(choice=>{
    const scope=choice.closest('fieldset').querySelector('input[name]');
    return [choice.value,scope?.value?{[scope.name]:scope.value}:{}];
   }))}
   :{name:name.value,expectedRevision:entry.metadataRevision};
  if(create&&!credential.disabled&&credential.value)payload.credential=credential.value;
  save.disabled=true;feedback.textContent='';
  try{
   await bridge.resourceApi(create?'/connections':'/connections/'+encodeURIComponent(entry.id)+'/metadata',{
    method:create?'POST':'PUT',headers:{'Content-Type':'application/json','X-Request-ID':requestId},body:JSON.stringify(payload)
   });
   editor.close();
   bridge.notify(t('connectionSaved'));
   await load();
  }catch(cause){feedback.textContent=cause.message;}
  finally{save.disabled=false;}
 };
 document.body.append(editor);bridge.showManagedDialog(editor);
 updateCa?.();
 name.focus({preventScroll:true});
}
function fullEditor(){return bridge.can('ACCOUNT_ADMIN')||bridge.tenantAdministrator();}
function fullWizard(){return bridge.can('TASK_CREATE')||bridge.tenantAdministrator();}
function openEditor(entry=null,fromWizard=null,sourceRepair=null){
 if(!fullEditor()||!catalog?.length)return;
 closeEditor();
 selected=entry;
 wizardEditor=fromWizard;
 sourceRepairEditor=sourceRepair;
 const products=new Set(catalog.filter(row=>!row.providerProblem).map(row=>row.id));
 const slotProduct=sourceRepair?.product||fromWizard?.slot.product;
 const alias=brokerWizards[slotProduct]?.savedConnectionAlias;
 const editorProduct=alias&&products.has(alias)?alias:slotProduct;
 for(const [product,profile] of Object.entries(brokerWizards)){
  if(profile.savedConnectionAlias&&products.has(profile.savedConnectionAlias))products.delete(product);
 }
 const priorAlias=brokerWizards[entry?.product]?.savedConnectionAlias;
 if(priorAlias)products.delete(priorAlias);
 if(entry)products.add(entry.product);
 fields.product.replaceChildren(...[...products].map(id=>{
  const option=text('option',productLabel(id));option.value=id;return option;
 }));
 fields.name.value=entry?.name||'';fields.product.value=entry?.product||editorProduct||catalog[0].id;
 fields.connectionId.readOnly=Boolean(entry);
 fields.connectionId.value=entry?.id||bridge.suggestedResourceId('conn',fields.product.value);
 fields.connectionId.dataset.suggestion=entry?'':fields.connectionId.value;
 fields.username.value=entry?.username||'';fields.endpoint.value=entry?.endpoint||sourceRepair?.endpoint||'';
 $('connection-clear-label').classList.toggle('hidden',entry?.credentialConfigured!==true);
 setRoleValues(entry);
 if(sourceRepair)roleForms.find(group=>group.dataset.connectionRole==='SOURCE')
  .querySelector('[data-role-value="database"]').value=sourceRepair.database||'';
 bridge.showManagedDialog(dialog);
 fields.name.focus({preventScroll:true});
}
async function openSourceRepair(product,endpoint,database,active,onSaved){
 if(!fullEditor())return;
 const products=catalog??await bridge.resourceApi('/connection-products');
 if(!active()||!fullEditor())return;
 catalog=products;
 if(!availableRoles(product).includes('SOURCE'))throw new Error(t('CONNECTION_ROLE_UNAVAILABLE'));
 openEditor(null,null,{product,endpoint,database,onSaved});
}
form.onsubmit=async event=>{
 event.preventDefault();
 if(saving||!fullEditor())return;
 const ticket=editorGeneration,prior=selected,fromWizard=wizardEditor,sourceRepair=sourceRepairEditor;
 const body={name:fields.name.value,endpoint:fields.endpoint.value,username:fields.username.disabled?'':fields.username.value,
  ...(prior?{expectedRevision:prior.revision}:{id:fields.connectionId.value,product:fields.product.value})};
 body.roles={};
 for(const group of roleForms){
  const role=group.dataset.connectionRole;
  if(!group.querySelector('[data-role-enabled]').checked||group.classList.contains('hidden'))continue;
  const config={};
  for(const input of group.querySelectorAll('[data-role-value]')){
   const key=input.dataset.roleValue;
   if(input.disabled){
    if(extraRoleInputs.get(input)===fields.product.value&&key==='tlsTrustCertsFilePath'&&prior?.roles?.[role]?.[key])
     config[key]=null;
    continue;
   }
   const value=input.value.trim();
   if(value)config[key]=value;
   else if(prior?.roles?.[role]?.[key]!=null)config[key]=null;
  }
  const ca=brokerRoleCa.get(role);
  if(ca&&bridge.session()?.managedBrokerCaSchemes?.[fields.product.value]){
   const value=ca.disabled?'':ca.value.trim();
   if(value||prior?.roles?.[role]?.tlsTrustCertsFilePath)config.tlsTrustCertsFilePath=value||null;
  }
  const security=savedSecurityProfiles.get(fields.product.value);
  if(security){
   const {profile,controls}=security,saved=controls[role],protocol=saved.securityProtocol.value;
   if(protocol){
    const brokers=saved[profile.brokerField].value.trim();
    config[profile.group]={[profile.brokerField]:brokers?brokers.split(',').map(value=>value.trim()):[],
     securityProtocol:protocol,
     saslMechanism:saved.saslMechanism.disabled?'PLAIN':saved.saslMechanism.value,
     tlsTrustCertsFilePath:saved.tlsTrustCertsFilePath.disabled?null:saved.tlsTrustCertsFilePath.value.trim()||null};
   }else if(prior?.roles?.[role]?.[profile.group])config[profile.group]=null;
  }
  const sourceMembers=role==='SOURCE'?savedSourceMembers[fields.product.value]:null;
  if(sourceMembers){
   const {group,field,input}=sourceMembers,members=input.value.trim();
   if(members)config[group]={[field]:members.split(',').map(value=>value.trim())};
   else if(prior?.roles?.SOURCE?.[group])config[group]=null;
  }
  if(role==='SOURCE'&&legacyStream(fields.product.value)?.fallbackExample){
   const candidates=streamSourceInput.value.trim();
   config[legacyStream(fields.product.value).group]={endpoints:candidates?candidates.split(',').map(value=>value.trim()):[]};
  }
  const product=fields.product.value;
  const brokerProfile=role==='SOURCE'?savedBrokerProfiles[brokerWizards[product]?.savedSourceAlias||product]:null;
  if(brokerProfile?.key){
   config[brokerProfile.key]={};
   for(const {key,list,input,options} of brokerProfile.fields){
    const value=key==='tlsTrustCertsFilePath'&&!caEnabled(fields.product.value)?'':input.value.trim();
    config[brokerProfile.key][key]=list?(value?value.split(',').map(item=>item.trim()):[]):value||(options.empty===null?null:'');
   }
  }
  body.roles[role]=config;
 }
 // Omission keeps the current secret. Only an explicit clear of an existing secret sends null.
 if(prior?.credentialConfigured&&fields.clearCredential.checked)body.credential=null;
 else if(!fields.credential.disabled&&fields.credential.value)body.credential=fields.credential.value;
 saving=true;setInputs();$('connection-error').textContent='';
 try{
  const saved=await bridge.resourceApi(prior?'/connections/'+encodeURIComponent(prior.id):'/connections',
   {method:prior?'PUT':'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
    body:JSON.stringify(body)});
  if(ticket!==editorGeneration)return;
  closeEditor();bridge.notify(t('connectionSaved'));
  sourceRepair?.onSaved(saved);
  if(fromWizard&&wizard===fromWizard.state&&wizard.slots.get(fromWizard.slot.key)===fromWizard.slot
   &&saved?.id===body.id&&saved.product===body.product&&saved.revision&&Object.hasOwn(saved.roles||{},fromWizard.role)){
   wizard.entries=[...wizard.entries.filter(row=>row.id!==saved.id),saved];
   selectWizardConnection(fromWizard.slot,saved);
   syncWizard();
   fromWizard.slot.label.querySelector('select').focus();
  }
  if(fromWizard&&bridge.tenantAdministrator())await loadWizardConnections();
  await load();
 }catch(cause){
  if(ticket===editorGeneration){saving=false;setInputs();$('connection-error').textContent=cause.message;}
 }
};
fields.product.onchange=()=>{
 if(!selected){fields.username.value='';fields.credential.value='';fields.clearCredential.checked=false;}
 if(!selected&&fields.connectionId.value===fields.connectionId.dataset.suggestion){
  fields.connectionId.value=bridge.suggestedResourceId('conn',fields.product.value);
  fields.connectionId.dataset.suggestion=fields.connectionId.value;
 }
 setRoleValues(null);
};
for(const group of roleForms){
 group.querySelector('[data-role-enabled]').onchange=setInputs;
}
$('connection-create').onclick=()=>fullEditor()?openEditor():openDelegatedEditor();
$('connection-status-access').onclick=openStatusAccess;
$('connection-close').onclick=closeEditor;
$('connection-cancel').onclick=closeEditor;
dialog.addEventListener('cancel',event=>{event.preventDefault();closeEditor();});
$('connection-reload').onclick=()=>load();
$('connection-next').onclick=()=>{if(next)load(next,[...connectionPages,connectionAfter]);};
$('connection-first').onclick=()=>load('',[]);
$('connection-previous').onclick=()=>{if(connectionPages.length)load(connectionPages.at(-1),connectionPages.slice(0,-1));};
connectionFilterForm.onsubmit=event=>{
 event.preventDefault();
 const fields=connectionFilterForm.elements,filters={};
 for(const name of ['q','product','role','status','archive']){
  const value=fields[name].value.trim();
  if(value&&(name!=='archive'||value!=='ACTIVE'))filters[name]=value;
 }
 void load('',[],filters);
};
$('connection-clear-filter').onclick=()=>{
 connectionFilterForm.reset();void load('',[],{});
 connectionFilterForm.elements.q.focus();
};
const probeSelector=$('connection-probe-executor');
if(probeSelector){
 probeSelector.onchange=()=>{probeNode=probeSelector.value;};
 $('connection-probe-next').onclick=()=>{if(probeNodesNext)loadProbeNodes(probeNodesNext);};
}
function setVisible(value){
 if(value===visible)return;
 visible=value;
 if(value)load();else{closeCardMenus();closeEditor();closeStatusAccess();window.RivomeshConnectionReadiness?.close();}
}
function beginWizard(){
 endWizard();
 wizard={entries:[],next:null,loading:false,error:'',slots:new Map(),sourceTables:[]};
 if(fullEditor())void loadWizardConnections();
 else syncWizard();
}
function endWizard(){
 if(!wizard)return;
 if(wizardEditor?.state===wizard)closeEditor();
 for(const slot of wizard.slots.values())showWizardInputs(slot);
 wizard=null;
 window.RivomeshConnectionExplorer?.closeInvalidPicker();
 $('wizard-source-connections').replaceChildren();
 $('wizard-target-connection').replaceChildren();
 $('wizard-journal-connection').replaceChildren();
}
function removeWizardSlot(key){
 const selected=wizard.slots.get(key);
 if(!selected)return;
 showWizardInputs(selected);
 if(key==='source'){
  wizard.sourceTables=[];
  for(const field of sourceCatalogFields(selected.product).filter(Boolean)){
   setupSourceCatalogField(field,false);
   field.value='';
  }
 }
 selected.group.remove();wizard.slots.delete(key);
}
function showWizardInputs(slot){
 for(const control of slot.controls){
  control.readOnly=true;
  control.closest('label')?.classList.add('wizard-connection-hidden');
 }
}
function slot(container,key,product,label,controls,fill,idField){
 const prior=wizard.slots.get(key);
 if(prior&&prior.product===product){
  refreshWizardSlot(prior);
  return;
 }
 removeWizardSlot(key);
 const caption=text('span',t(label)),group=text('div'),controlLabel=text('label');
 controlLabel.append(caption);group.append(controlLabel);
 const selection={key,group,label:controlLabel,caption,labelKey:label,product,controls,fill,idField,definition:null};
 wizard.slots.set(key,selection);
 container.append(group);container.classList.remove('hidden');
 refreshWizardSlot(selection);
}
function refreshWizardSlot(slot){
 slot.caption.textContent=t(slot.labelKey);
 const role=slot.idField?'SINK':'SOURCE';
 const choices=wizard.entries.filter(row=>(row.product===slot.product
   ||brokerWizards[slot.product]?.savedConnectionAlias===row.product
   ||brokerWizards[row.product]?.savedConnectionAlias===slot.product)
  &&(role!=='SINK'||slot.key==='journal'||!journalOnly(row.product))
  &&(!row.roles||Object.hasOwn(row.roles,role)));
 const select=slot.label.querySelector('select')||text('select');
 const hint=text('option',t('connectionChooseSaved'));
 hint.value='';hint.disabled=true;
 select.replaceChildren(hint);
 for(const connection of choices){
  const option=text('option',connection.name+' · '+connection.id);option.value=connection.id;select.append(option);
 }
 select.required=true;
 select.value=slot.definition?.id??'';
 showWizardInputs(slot);
 select.onchange=()=>{
  if(!select.isConnected||wizard?.slots.get(slot.key)!==slot)return;
  selectWizardConnection(slot,choices.find(connection=>connection.id===select.value)||null);
  wizardSourceValid();
  syncWizardChooser(slot);
  if(slot.key==='source'){renderWizardSourceVersion();syncSourceWizards();}
  syncWizardRouteChoosers();
  window.RivomeshConnectionExplorer?.closeInvalidPicker();
 };
 if(!select.isConnected)slot.label.append(select);
 let create=slot.group.querySelector('[data-wizard-create-connection]');
 if(fullEditor()&&catalog?.some(product=>product.id===slot.product)&&availableRoles(slot.product).includes(role)){
  if(!create){
   create=text('button','','quiet');create.type='button';create.dataset.wizardCreateConnection='';
   slot.group.append(create);
  }
  create.textContent=t('connectionCreate');
  create.onclick=()=>openEditor(null,{state:wizard,slot,role});
 }else create?.remove();
 slot.group.querySelector('[data-wizard-catalog-status]')?.remove();
 if(wizard.loading||wizard.error||wizard.next){
  const status=text('div');status.dataset.wizardCatalogStatus='';
  if(wizard.loading)status.append(text('p',t('pending'),'subtle'));
  if(wizard.error)status.append(text('p',wizard.error,'error'));
  if(!wizard.loading){
   const load=text('button',t(wizard.error?'connectionWizardRetry':'connectionWizardMore'),'quiet');
   load.type='button';load.onclick=()=>loadWizardConnections(wizard.next);status.append(load);
  }
  slot.group.append(status);
 }
 syncWizardChooser(slot);
}
function selectWizardConnection(slot,definition){
 if(slot.key==='source'&&slot.definition&&(slot.definition.id!==definition?.id||slot.definition.revision!==definition?.revision)){
  wizard.sourceTables=[];
  for(const field of sourceCatalogFields(slot.product).filter(Boolean))field.value='';
  renderSourceScope();
 }
 slot.definition=definition;
 showWizardInputs(slot);
 if(definition)slot.fill(definition);
}

async function loadWizardConnections(after=null){
 const state=wizard;
 if(!state||state.loading)return;
 state.loading=true;state.error='';syncWizard();
 try{
  const products=catalog?Promise.resolve(catalog):bridge.resourceApi('/connection-products').catch(()=>null);
  const [page,profiles]=await Promise.all([bridge.resourceApi((bridge.tenantAdministrator()?'/wizard-connections':'/connections')+'?limit=50'+(after?'&after='+encodeURIComponent(after):'')),products]);
  if(wizard===state){
   const fetched=Array.isArray(page.connections)?page.connections:[];
   state.entries=after?[...new Map([...state.entries,...fetched].map(row=>[row.id,row])).values()]:fetched;
   state.next=page.next||null;
   if(!catalog&&Array.isArray(profiles)){
    catalog=profiles;
    if(providedTargetProducts().length||catalog.some(row=>row.journalConnector))document.dispatchEvent(new Event('rivomesh-connector-catalog'));
   }
   if(catalog?.some(product=>product.connectionExplorerRouting==='RATIS_EXECUTOR'))void loadProbeNodes();
  }
 }catch(error){if(wizard===state)state.error=error.message;}
 finally{if(wizard===state){state.loading=false;syncWizard();wizardSourceValid();}}
}
function pickProfile(slot,role){
 if(!slot?.definition?.revision||!Object.hasOwn(slot.definition.roles||{},role)||!fullEditor()||
  !fullWizard()||!window.RivomeshConnectionExplorer)return null;
 const product=catalog?.find(row=>row.id===slot.product);
 return explorerCaption(product)&&(!product.connectionExplorerRoles||product.connectionExplorerRoles.includes(role))?product:null;
}
function pickWizardObject(slot,role,anchor,updates,help,multiple){
 const state=wizard,definition=slot.definition,product=pickProfile(slot,role);
 const current=()=>wizard===state&&state?.slots.get(slot.key)===slot&&slot.definition===definition&&anchor.isConnected&&
  !anchor.closest('.form-step')?.classList.contains('hidden')&&
  $('create-dialog').open&&fullWizard()&&fullEditor();
 if(product&&current())window.RivomeshConnectionExplorer.open(definition,explorerRouting(product,definition),{role,current,updates,help,...multiple});
}
function installPicker(container,caption,select,attribute='data-wizard-object-picker'){
 let button=container.querySelector(':scope > ['+attribute+']');
 if(!caption){button?.remove();return;}
 if(!button){
  button=text('button','','quiet');button.type='button';button.setAttribute(attribute,'');
  container.append(button);
 }
 button.textContent=t(caption);button.onclick=()=>select(button);
}
const validObject=value=>typeof value==='string'&&value.length>0&&value.trim()===value&&!value.includes('\0');
const splitValues=(input,separator)=>input.value.split(separator).map(value=>value.trim()).filter(Boolean);
function extendValues(input,value,separator,distinct=value=>value){
 const values=splitValues(input,separator);
 return values.some(prior=>distinct(prior)===distinct(value))?input.value:[...values,value].join(separator===','?', ':'\n');
}
const relationalSourceCatalogs=new Set(['LOCAL_JDBC','LOCAL_MOUNTED_FILES','LOCAL_DATABASE_SOURCE']);
const relationalCatalog=(product,capability)=>relationalSourceCatalogs.has(capability)
 ||Boolean(capability&&window.RivomeshLegacyJdbcProfiles?.[product]?.workspace?.browseCapability===capability)
 ||Boolean(capability&&jdbcProfile(product)?.catalogGuidance?.capability===capability)
 ||Boolean(capability&&legacyAnalytical(product)?.sourceCatalog===capability)
 ||Boolean(capability&&catalogSnapshot(product)?.browseProfile===capability)
 ||Boolean(nativeSnapshot(product)&&capability&&capability!=='UNAVAILABLE')
 ||Boolean((fileConnector(product)?.available||dataConnector(product)?.available)&&capability&&capability!=='UNAVAILABLE');
const catalogSnapshotProducts=new Set([...legacyCatalogProfiles.map(([product])=>product),...Object.keys(window.RivomeshLegacyJdbcProfiles||{}).filter(product=>jdbcProfile(product)?.catalogSnapshotSource),...Object.keys(window.RivomeshLegacyAnalytical||{}).filter(product=>legacyAnalytical(product).catalogSource)]);
const nativeSnapshot=product=>Boolean(bridge.nativeSnapshotPeer?.(product,'SOURCE'));
const isCatalogSnapshot=product=>catalogSnapshotProducts.has(product)||Boolean(catalogSnapshot(product)||fileConnector(product)?.available||databaseSource(product)?.available||!fixedData(product)&&dataConnector(product)?.available)||nativeSnapshot(product);
const sourceObjectScope=product=>bridge.sourceObjectScope?.(product);
const usesCatalogScope=product=>sourceObjectScope(product)?.level==='CATALOG'||jdbcProfile(product)?.defaultTaskSource||isCatalogSnapshot(product);
const sourceDatabaseField=(f,product)=>isCatalogSnapshot(product)?f.catalogSourceDatabases:f.sourceDatabase;
function sourceCatalogFields(product){
 const f=$('create-form').elements;
 if(usesCatalogScope(product))return [null,sourceDatabaseField(f,product)];
 if(sourceObjectScope(product)?.level==='SCHEMA')return [f.pgDatabase,f.pgSchemas];
 const named=namedTableSource(product);
 if(named)return [f[named.databaseField],f[named.tablesField],f[named.exclusiveTable?.field]];
 return [];
}
function setupSourceCatalogField(field,selectOnly){
 const label=field.closest('label');
 field.readOnly=selectOnly;
 if(field.dataset.wizardPlaceholder===undefined)field.dataset.wizardPlaceholder=field.placeholder;
 field.placeholder=selectOnly?t('wizardPickSourceValue'):field.dataset.wizardPlaceholder;
 if(field.name==='catalogSourceDatabases'){
  const caption=label.querySelector('span');
  const product=$('create-form').elements.sourceType.value;
  caption.dataset.i18n=bridge.nativeLabel?.(product,'sourceSelection')||(fileConnector(product)?'mountedFileSelected':'wizardSelectedSourceDatabases');
  caption.textContent=t(caption.dataset.i18n);
 }
 if(field.name==='pgSchemas'){
  const caption=label.querySelector('span');
  caption.dataset.i18n=selectOnly?'wizardSelectedSourceSchemas':'pgSchemas';
  caption.textContent=t(caption.dataset.i18n);
 }
 if(!selectOnly)installPicker(label,null);
}
function syncSourceCatalogPickers(slot,profile){
 const [database,objects,fence]=sourceCatalogFields(slot.product);
 if(!objects)return;
 const f=$('create-form').elements;
 const listed=catalog?.find(entry=>entry.id===slot.product);
 const useCatalog=jdbcProfile(slot.product)?.catalogGuidance?.preferSourceCatalog||Boolean(listed
  &&(nativeSnapshot(slot.product)||relationalCatalog(slot.product,listed.connectionExplorer))
  &&(!listed.connectionExplorerRoles||listed.connectionExplorerRoles.includes('SOURCE')));
 const tableMode=usesTableScope(slot.product)&&f.sourceScope.value==='TABLES';
 const tableList=tableMode||(Boolean(namedTableSource(slot.product)));
 const entireDatabase=sourceObjectScope(slot.product)?.wholeDatabase&&f.sourceScope.value==='DATABASE';
 if(objects.name==='pgSchemas')objects.closest('label').hidden=entireDatabase;
 for(const field of [database,objects,fence].filter(Boolean))setupSourceCatalogField(field,useCatalog);
 if(database)installPicker(database.closest('label'),useCatalog?'wizardChooseSourceDatabase':null,
  button=>pickSource(slot,button,database));
 const caption=fileConnector(slot.product)?'mountedFileSelected':tableList?'wizardChooseSourceTables':database?'wizardChooseSourceSchema':'wizardChooseSourceDatabase';
 installPicker(objects.closest('label'),useCatalog&&!entireDatabase?caption:null,button=>pickSource(slot,button,objects));
 if(fence)installPicker(fence.closest('label'),useCatalog?'wizardChooseFence':null,button=>pickSource(slot,button,fence));
 for(const field of [database,objects,fence].filter(Boolean)){
  const button=field.closest('label').querySelector('[data-wizard-object-picker]');
  if(button)button.disabled=!profile||Boolean(database&&field!==database&&!database.value.trim()&&!tableMode);
 }
}
function sourceSelection(product,kind,scope,item,route=null){
 const f=$('create-form').elements;
 if(!validObject(item.name))return null;
 if(route){
  if(kind!=='TABLE'||!baseTable(item,product))return null;
  const namespace=sourceTableNamespace(product,scope);
  const included=usesCatalogScope(product)?splitValues(sourceDatabaseField(f,product),',').includes(namespace)
   :sourceObjectScope(product)?.level==='SCHEMA'?f.pgDatabase.value.trim()===scope.catalog&&splitValues(f.pgSchemas,',').includes(namespace)
   :Boolean(namedTableSource(product))&&sourceCatalogFields(product)[0].value.trim()===scope.catalog
    &&splitValues(sourceCatalogFields(product)[1],/[,\n]/).includes(namespace+'.'+scope.table);
  return included?[[route.querySelector('[data-field=sourceDatabase]'),namespace],
   [route.querySelector('[data-field=sourceTable]'),scope.table]]:null;
 }
 const listName=value=>validObject(value)&&!/[\r\n,]/.test(value);
 if(usesCatalogScope(product)){
  const database=sourceDatabaseField(f,product);
  return kind==='CATALOG'&&listName(item.name)?[[database,extendValues(database,item.name,',')]]:null;
 }
 const [database, objects]=sourceCatalogFields(product);
 const named=namedTableSource(product);
 if(!database||!validObject(scope.catalog)||named?.databasePattern&&!new RegExp(named.databasePattern).test(scope.catalog))return null;
 if(kind==='CATALOG'){
  return [[database,scope.catalog]];
 }
 if(database.value.trim()&&database.value.trim()!==scope.catalog)return null;
 if(sourceObjectScope(product)?.level==='SCHEMA')return kind==='SCHEMA'&&listName(scope.schema)
  ?[[database,scope.catalog],[objects,extendValues(objects,scope.schema,',')]]:null;
 if(kind!=='TABLE'||!baseTable(item,product))return null;
 const name=scope.schema+'.'+scope.table,names=objects;
 if(!named||!new RegExp(named.tablePattern).test(name)||
  named.exclusiveTable&&name.toLowerCase()===f[named.exclusiveTable.field].value.trim().toLowerCase())return null;
 const value=extendValues(names,name,/[,\n]/,named.foldNames?name=>name.toLowerCase():undefined);
 return value.split(/[,\n]/).filter(value=>value.trim()).length<=200?[[database,scope.catalog],[names,value]]:null;
}
const usesTableScope=product=>sourceObjectScope(product)?.explicitTables??(jdbcProfile(product)?.defaultTaskSource||isCatalogSnapshot(product));
const catalogNamespaces=new Set([...catalogSnapshotProducts,...Object.keys(window.RivomeshLegacyJdbcProfiles||{}).filter(product=>jdbcProfile(product)?.databaseMapping)]);
const usesCatalogNamespace=product=>{
 const namespace=window.RivomeshConfiguration?.jdbcTargetProfile?.(product)?.targetNamespace;
 return namespace?namespace==='CATALOG':catalogNamespaces.has(product)||Boolean(catalogSnapshot(product)||databaseSource(product))||nativeSnapshot(product);
};
function baseTable(item,product){
 const pattern=catalogSnapshot(product)?.sourceTableTypePattern;
 return pattern?new RegExp(pattern).test(item.type||''):['BASE TABLE','TABLE','PARTITIONED TABLE'].includes(item.type);
}
function sourceTableNamespace(product,scope){return usesCatalogScope(product)?scope.catalog:scope.schema;}
function datasetOptions(){
 const source=wizard?.slots.get('source'),entry=source?.definition;
 if(!entry)return {};
 const extra=source.product==='MYSQL'&&fullWizard()?wizard.entries.filter(row=>row.id!==entry.id&&row.product===source.product
  &&row.roles?.SOURCE&&!row.archivedAt&&row.revision).map(({id,name,revision})=>({id,name,revision})):[];
 return {id:entry.id,revision:entry.revision,extra,browse:Boolean(sourceCatalogFields(source.product)[1]&&pickProfile(source,'SOURCE'))};
}
function pickDatasetTables(anchor,apply){
 const slot=wizard?.slots.get('source');
 if(!slot)return;
 const product=slot.product,[database,objects]=sourceCatalogFields(product);
 if(!objects)return;
 const chosen=wizardSelectedTables();
 const allowed=new Set(chosen?Object.keys(chosen):splitValues(objects,','));
 function eligible({kind,scope,item}){
  const db=sourceTableNamespace(product,scope);
  return kind==='TABLE'&&baseTable(item,product)&&allowed.has(db)&&validObject(item.name)
   &&!/[.\r\n]/.test(item.name)&&(!database?.value||database.value.trim()===scope.catalog)
   &&(!chosen||chosen[db]?.includes(item.name));
 }
 pickWizardObject(slot,'SOURCE',anchor,null,null,{selectionKind:'TABLE',glob:true,eligible,
  scope:database?.value?{catalog:database.value.trim()}:undefined,apply:entries=>{
   if(!entries.length||entries.some(e=>!eligible(e)))return 'wizardSelectSourceScope';
   return apply(entries.map(e=>sourceTableNamespace(product,e.scope)+'.'+e.item.name));
  }});
}
function wizardSelectedTables(){
 const f=$('create-form').elements;
 const sourceWizard=activeSourceWizard();
 if(sourceWizard?.bulkScope?.())return sourceWizard.selectedTables();
 if(!usesTableScope(f.sourceType.value)||f.sourceScope.value!=='TABLES')return null;
 const tables=new Map();
 for(const {scope,item} of wizard?.sourceTables||[]){
  const name=sourceTableNamespace(f.sourceType.value,scope);
  if(!tables.has(name))tables.set(name,[]);
  tables.get(name).push(item.name);
 }
 return Object.fromEntries(tables);
}
function renderSourceScope(){
 const f=$('create-form').elements;
 const allowed=usesTableScope(f.sourceType.value);
 const wholeScope=f.sourceScope.querySelector('option[value="NAMESPACE"]');
 const product=f.sourceType.value;
 wholeScope.dataset.i18n=bridge.nativeLabel?.(product,'wholeScope')||(isCatalogSnapshot(product)?'wizardWholeSourceDatabase':'wizardScopeNamespace');
 wholeScope.textContent=t(wholeScope.dataset.i18n);
 const tablesOnly=Boolean(fileConnector(product)||bridge.nativeSnapshotUi?.(product)?.tablesOnly);
 wholeScope.hidden=tablesOnly;
 wholeScope.disabled=tablesOnly;
 if(tablesOnly)f.sourceScope.value='TABLES';
 $('wizard-source-scope').hidden=!allowed;
 f.sourceScope.disabled=!allowed;
 const summary=$('wizard-source-tables');
 const tables=wizardSelectedTables();
 const sourceWizard=activeSourceWizard(),bulk=Boolean(sourceWizard?.bulkScope?.());
 summary.hidden=tables===null&&!bulk;
 if(bulk){
  summary.textContent=sourceWizard.scopeSummary(tables);
  return;
 }
 summary.textContent=tables?Object.entries(tables).flatMap(([schema,names])=>names.map(name=>schema+'.'+name)).join(' · ')||t('wizardScopeChooseTables'):'';
}
function pickSource(slot,anchor,field=null){
 const f=$('create-form').elements,product=slot.product;
 const [database,objects,fence]=sourceCatalogFields(product);
 if(sourceWizards[product]?.databasePickerOnly?.())field=database;
 const tableMode=usesTableScope(product)&&f.sourceScope.value==='TABLES';
 if(!objects)return;
 const selectedCatalog=database?.value.trim();
 const scope=field&&field!==database&&selectedCatalog?{catalog:selectedCatalog}:undefined;
 function updateCatalog(catalogName){
  if(!database||database.value===catalogName)return;
  if(database.value){
   wizard.sourceTables=[];
   objects.value='';
   if(fence)fence.value='';
  }
  database.value=catalogName;
  syncSourceCatalogPickers(slot,pickProfile(slot,'SOURCE'));
  renderSourceScope();
 }
 if(database&&field===database){
  pickWizardObject(slot,'SOURCE',anchor,(kind,scope,item)=>
   kind==='CATALOG'&&sourceSelection(product,kind,scope,item)?[[database,scope.catalog]]:null,
   null,{onChoose:(_kind,scope)=>{updateCatalog(scope.catalog);return anchor;}});
  return;
 }
 if(fence&&field===fence){
  pickWizardObject(slot,'SOURCE',anchor,(kind,scope,item)=>{
   const name=scope.schema+'.'+scope.table;
   return kind==='TABLE'&&baseTable(item)&&scope.catalog===selectedCatalog
    &&/^[A-Za-z_][A-Za-z0-9_]{0,127}\.[A-Za-z_][A-Za-z0-9_]{0,127}$/.test(name)
    &&!splitValues(objects,/[\n,]/).some(value=>value.toLowerCase()===name.toLowerCase())?[[fence,name]]:null;
  },null,{scope});
  return;
 }
 const directList=field===objects;
 const objectKind=usesCatalogScope(product)?'CATALOG': (Boolean(namedTableSource(product)))?'TABLE':'SCHEMA';
 const eligible=entry=>{
  if(!tableMode)return (!directList||entry.kind===objectKind)&&Boolean(sourceSelection(product,entry.kind,entry.scope,entry.item));
  const namespace=sourceTableNamespace(product,entry.scope);
  return entry.kind==='TABLE'&&baseTable(entry.item,product)&&validObject(entry.item.name)&&validObject(namespace)
   &&!/[\r\n,]/.test(namespace)&&(!selectedCatalog||selectedCatalog===entry.scope.catalog);
 };
 let selections=tableMode?wizard.sourceTables:[];
 if(directList&&!tableMode){
  const names=splitValues(objects,objectKind==='TABLE'?/[\n,]/:',');
  selections=names.map(name=>{
   if(objectKind==='CATALOG')return {kind:objectKind,scope:{catalog:name},item:{name}};
   const [schema,table]=objectKind==='TABLE'?name.split('.'):[name,null];
   return {kind:objectKind,scope:{catalog:selectedCatalog,schema,...(table?{table}:{})},
    item:{name:table||schema,type:table?'TABLE':null}};
  });
 }
 const selected=selections.map(entry=>[JSON.stringify([entry.kind,entry.scope]),entry]);
 pickWizardObject(slot,'SOURCE',anchor,null,tableMode?bridge.jdbcCaptureWizard?.(product)?.publicationScopeHelp:null,{
  scope,eligible,selected,allowEmpty:directList,selectionKind:tableMode?'TABLE':objectKind,apply:entries=>{
  if(!entries.length&&!directList)return 'wizardEmptySourceChoice';
  if(database&&new Set(entries.map(entry=>entry.scope.catalog)).size>1)return 'wizardSourceSingleCatalog';
  if(entries.some(entry=>!eligible(entry)))return 'wizardSelectSourceScope';
  if(tableMode){
   if(entries.length)updateCatalog(entries[0].scope.catalog);
   wizard.sourceTables=entries;
   objects.value=[...new Set(entries.map(entry=>sourceTableNamespace(product,entry.scope)))].join(', ');
  }else{
   if(database&&entries.length)updateCatalog(entries[0].scope.catalog);
   if(directList)objects.value='';
   for(const {kind,scope,item} of entries){
    const updates=sourceSelection(product,kind,scope,item);
    if(updates)for(const [input,value] of updates)input.value=value;
   }
  }
  objects.dispatchEvent(new Event('input',{bubbles:true}));
  renderSourceScope();
  return directList||tableMode?anchor:objects;
 }});
}
function targetNamespace(product,kind,scope){
 if(usesCatalogNamespace(product))return kind==='CATALOG'?scope.catalog:null;
 return kind==='SCHEMA'?scope.schema:null;
}
function targetMappingFields(slot){
 const card=slot.key instanceof HTMLElement?slot.key:null;
 const f=$('create-form').elements;
 return card?[...card.querySelectorAll('.mapping-fields input')]
  :[f.targetSchema,...$('first-extra-mappings').querySelectorAll('input')];
}
function targetUsesExisting(slot){
 const policy=slot.key instanceof HTMLElement?slot.key.querySelector('[data-field=businessStructurePolicy]')
  :$('create-form').elements.businessStructurePolicy;
 return !policy.disabled&&policy.value==='USE_EXISTING';
}
function installTargetNamespacePicker(slot,field,profile,existing=false){
 const caption=usesCatalogNamespace(slot.product)?'wizardChooseDatabase':'wizardChooseSchema';
 const enabled=profile&&!fileConnector(slot.product)&&!brokers.has(slot.product)&&!field.disabled;
 field.readOnly=Boolean(enabled&&existing);
 installPicker(field.closest('label'),enabled?caption:null,
  button=>pickWizardObject(slot,'SINK',button,(kind,scope)=>{
   const value=targetNamespace(slot.product,kind,scope);
   return validObject(value)?[[field,value]]:null;
  },existing?null:'wizardTargetExistingOrCreate'));
}
function syncTargetMappingPickers(slot,profile){
 const f=$('create-form').elements;
 if(slot.key==='journal'){
  installTargetNamespacePicker(slot,f.journalNamespace,profile);
  const canCheck=journalReadiness(slot.product)
   &&slot.definition&&fullEditor();
  installPicker(slot.group,canCheck?'connectionCheckJournal':null,()=>{
   if(f.journalNamespace.reportValidity())
    window.RivomeshConnectionReadiness?.open(slot.definition,'SINK',f.journalNamespace.value);
  },'data-wizard-check-journal');
  return;
 }
 const card=slot.key instanceof HTMLElement?slot.key:null;
 if(slot.key!=='destination'&&!card)return;
 const namespacePattern=bridge.dataSnapshot?.(slot.product)?.targetNamespacePattern;
 if(namespacePattern){
  const match=new RegExp(namespacePattern,'i').exec(slot.definition?.endpoint||'');
  let database='';
  if(match)try{database=decodeURIComponent(match[1]);}catch{ /* Backend validates the saved URI. */ }
  for(const field of targetMappingFields(slot)){
   field.readOnly=Boolean(database);
   field.value=database;
   installPicker(field.closest('label'),null);
  }
 }else for(const field of targetMappingFields(slot))installTargetNamespacePicker(slot,field,profile,targetUsesExisting(slot));
 const receipt=card?card.querySelector('[data-field=metadataSchema]'):f.metadataSchema;
 installTargetNamespacePicker(slot,receipt,namespacePattern?null:profile);
}
function syncWizardChooser(slot){
 const role=slot.idField?'SINK':'SOURCE',profile=pickProfile(slot,role);
 const explorer=profile?.connectionExplorer;
 if(slot.key==='source')syncSourceCatalogPickers(slot,profile);
 if(slot.key==='source'&&relationalCatalog(slot.product,explorer)){
  installPicker(slot.group,'explorerOpen',button=>pickSource(slot,button));
  return;
 }
 const catalog=resourceCatalog(slot.product,explorer);
 if(slot.key==='source'&&catalog?.sourceField){
  const input=$('create-form').elements[catalog.sourceField];
  installPicker(slot.group,catalog.caption,button=>pickWizardObject(slot,role,button,
   (kind,scope,item)=>kind===catalog.kind&&validObject(item.name)?[[input,item.name]]:null));
  return;
 }
 syncTargetMappingPickers(slot,profile);
 const field=catalog?.targetField;
 const target=slot.key==='destination'?$('primary-messaging'):slot.key instanceof HTMLElement?slot.key.querySelector('.messaging-settings'):null;
 if(field&&target){
  installPicker(slot.group,catalog.caption,button=>pickWizardObject(slot,role,button,(kind,scope,item)=>{
   const input=target.querySelector('[data-field='+field+']');
   return kind===field.toUpperCase()&&input&&!input.disabled&&validObject(item.name)?[[input,item.name]]:null;
  }));
 }else installPicker(slot.group,null);
}
function syncWizardRouteChooser(row){
 const source=wizard?.slots.get('source');
 const card=row.closest('.target-settings');
 const target=wizard?.slots.get(card||'destination');
 const visible=!row.closest('.table-routes').classList.contains('hidden');
 const available=relationalCatalog(source?.product,pickProfile(source,'SOURCE')?.connectionExplorer)&&visible;
 installPicker(row,available?'explorerOpen':null,button=>pickWizardObject(source,'SOURCE',button,
  (kind,scope,item)=>sourceSelection(source.product,kind,scope,item,row),'explorerRouteScope'));
 installPicker(row,visible&&pickProfile(target,'SINK')?'wizardChooseTargetTable':null,button=>
  pickWizardObject(target,'SINK',button,(kind,scope,item)=>{
   if(kind!=='TABLE'||!baseTable(item,target.product)||!validObject(scope.table))return null;
   const table=row.querySelector('[data-field=targetTable]'),namespace=row.querySelector('[data-field=targetNamespace]');
   const name=usesCatalogNamespace(target.product)?scope.catalog:scope.schema;
   return validObject(name)?[[namespace,name],[table,scope.table]]:null;
  },'wizardTargetExistingOrCreate'),'data-wizard-target-object-picker');
}
function syncWizardRouteChoosers(){
 for(const row of $('create-form').querySelectorAll('[data-table-route]'))syncWizardRouteChooser(row);
}
function destinationSlot(container,key,product,url,id){
 slot(container,key,product,'connectionTargetChoice',[url],definition=>{url.value=definition.endpoint;},id);
}
function changeWizardScope(){
 if(!wizard)return;
 activeSourceWizard()?.scopeChanged?.();
 syncWizard();
}
function wizardSourceVersion(){
 const entry=wizard?.slots.get('source')?.definition;
 if(!versionedSource(entry?.product))return {};
 const test=entry.lastTest?.revision===entry.revision?entry.lastTest:null;
 return {expected:entry.roles?.SOURCE?.expectedVersion,observed:test?.serverVersion,
  observedAt:test?.observedAt,topology:test?.serverTopology};
}
function renderWizardSourceVersion(){
 const state=$('wizard-source-version');
 const source=wizard?.slots.get('source');
 for(const wizard of Object.values(sourceWizards))wizard.updateReadiness?.(source);
 state.hidden=!source?.definition||!versionedSource(source.product);
 const {expected,observed,observedAt}=wizardSourceVersion();
 state.textContent=[observed?t('connectionDetectedVersion')+' · '+observed:null,
  observedAt&&observed?new Date(observedAt).toLocaleString():null,
  expected?t('connectionExpectedVersion')+' · '+expected:null].filter(Boolean).join(' · ')||t('connectionVersionNotObserved');
}
function syncWizard(){
 if(!wizard)return;
 const form=$('create-form').elements,source=$('wizard-source-connections'),destination=$('wizard-target-connection');
 const product=form.sourceType.value;
 const sourceWizard=activeSourceWizard();
 const sources={};
 if(namedTableSource(product))sources[product]=[form[namedTableSource(product).endpointField]];
 const brokerConnection=brokerWizards[product]?.taskConnection;
 if(brokerConnection)sources[product]=brokerConnection.fields.map(name=>form[name]);
 if(bridge.usesJdbcSourceFields(product))sources[product]=[form.pgUrl];
 if(fixedData(product)?.source)sources[product]=[form.fixedDataSourceUrl];
 if(legacyStream(product))sources[product]=legacyStream(product).fallbackExample
  ?[form.streamSourceUrl,form.streamSourceExtra]:[form.streamSourceUrl];
 const setSource=(controls,definition)=>{
  const [address]=controls;
  if(brokerConnection?.fill){
   brokerConnection.fill(controls,definition);
   return;
  }
  if(brokerConnection?.savedGroup){
   const options=definition.roles?.SOURCE?.[brokerConnection.savedGroup];
   address.value=definition.endpoint;
   for(const [index,key] of brokerConnection.options.entries())controls[index+1].value=options?.[key]||'';
   return;
  }
  if(sourceWizard?.fillConnection){
   sourceWizard.fillConnection(form,definition);
   return;
  }
  if(address)address.value=definition.endpoint;
  if(legacyStream(product)?.fallbackExample)
   form.streamSourceExtra.value=(definition.roles?.SOURCE?.[legacyStream(product).group]?.endpoints||[]).join(', ');
 };
 const savedBroker=(!brokerConnection&&Object.hasOwn(savedBrokerProfiles,product))||Boolean(messageSource(product));
 const controls=savedBroker?[]:isCatalogSnapshot(product)?[form.catalogSourceUrl]
  :sourceWizard?.connectionFields?.(form)||sources[product]||[];
 slot(source,'source',product,'connectionSourceChoice',controls,definition=>{if(!savedBroker)setSource(controls,definition);});
 const additional=namedTableSource(product)?.bindings?.additional;
 for(const profile of Object.values(window.RivomeshLegacyJdbcProfiles||{})){
  const prior=profile.namedTableSource?.bindings?.additional;
  if(prior&&prior.key!==additional?.key)removeWizardSlot(prior.key);
 }
 if(additional){
  const address=[form[additional.endpointField]];
  slot(source,additional.key,product,additional.wizardLabel,address,definition=>setSource(address,definition));
 }
 destinationSlot(destination,'destination',form.targetType.value,form.targetUrl,form.targetId);
 const cards=[...$('extra-targets').querySelectorAll('.target-settings')];
 for(const card of cards){
  const input=field=>card.querySelector('[data-field='+field+']');
  destinationSlot(card.querySelector('.wizard-target-slot'),card,input('product').value,input('url'),input('id'));
 }
 const journal=$('wizard-journal-connection');
 if(form.journalMode.value==='EXTERNAL')slot(journal,'journal',form.journalProduct.value,
  'connectionJournalChoice',[form.journalUrl],definition=>{
   form.journalUrl.value=definition.endpoint;
   if(jdbcProfile(definition.product)?.journalNamespaceFromAccount==='UPPERCASE')
    form.journalNamespace.value=(definition.username||'').toUpperCase();
  },form.journalNamespace);
 else{removeWizardSlot('journal');journal.classList.add('hidden');}
 for(const key of wizard.slots.keys())if(key instanceof HTMLElement&&!cards.includes(key))removeWizardSlot(key);
 renderSourceScope();
 renderWizardSourceVersion();
 syncSourceWizards();
 syncWizardRouteChoosers();
 window.RivomeshConnectionExplorer?.closeInvalidPicker();
}
function wizardSourceValid(check=false){
 const source=wizard?.slots.get('source'),pair=namedTableSource(source?.product)?.bindings;
 const root=pair&&wizard.slots.get(pair.additional.key);
 if(!source||!root)return true;
 const chosen=Boolean(source.definition||root.definition);
 const valid=!chosen||Boolean(source.definition&&root.definition&&source.definition.id!==root.definition.id);
 const select=source.label.querySelector('select');
 if(select){select.setCustomValidity(valid?'':t(pair.invalid));if(check&&!valid)select.reportValidity();}
 return valid;
}
function wizardSelectionsValid(role){
 if(!wizard)return true;
 for(const slot of wizard.slots.values()){
  if((slot.idField?'SINK':'SOURCE')===role&&!slot.label.querySelector('select').reportValidity())return false;
 }
 if(role==='SOURCE'){
  if(!wizardSourceValid(true))return false;
  const source=wizard.slots.get('source');
  const fields=sourceCatalogFields(source?.product).filter(field=>field&&!field.closest('label').hidden);
  const empty=fields.find(field=>field.readOnly&&!field.value.trim());
  if(empty){
   const error=$('wizard-source-scope').hidden?'create-error':'wizard-source-scope-error';
   $(error).textContent=t('wizardSelectSourceScope');
   (empty.closest('label').querySelector('button:not(:disabled)')||empty).focus();
   return false;
  }
 }else{
  for(const slot of wizard.slots.values()){
   if(slot.key!=='destination'&&!(slot.key instanceof HTMLElement))continue;
   const empty=targetMappingFields(slot).find(field=>field.readOnly&&!field.value.trim());
   if(empty){
    $('create-error').textContent=t('wizardSelectTargetScope');
    (empty.closest('label').querySelector('button:not(:disabled)')||empty).focus();
    return false;
   }
  }
 }
 return true;
}
function wizardBinding(){
 if(!wizard)return null;
 const bindings={};
 for(const selected of wizard.slots.values()){
  if(!selected.definition||selected.idField&&!selected.idField.isConnected)continue;
  const reference={id:selected.definition.id,revision:selected.definition.revision,role:selected.idField?'SINK':'SOURCE'};
  if(selected.key==='journal')bindings.journal=reference;
  else if(selected.idField)(bindings.targets??={})[selected.idField.value.trim()]=reference;
  else bindings[selected.key]=reference;
 }
 return Object.keys(bindings).length?bindings:null;
}
function clear(){
 pageGeneration++;visible=false;pending=false;catalog=null;entries=[];next=null;error='';testing.clear();
 connectionAfter='';connectionPages=[];connectionFilters={};archivingConnections=new Set();connectionFilterForm.reset();
 for(const id of ['connection-rotation-form','connection-delegated-form','connection-role-settings-form']){
  const form=$(id),dialog=form?.closest('dialog');
  if(dialog){window.RivomeshManagedFiles?.releaseTenantTools(dialog);form.reset();dialog.close();dialog.remove();}
 }
 openCardActions=null;expandedConnectionTests.clear();
 probeNodesVersion++;probeNodes=[];probeNode='';probeNodesNext=null;probeNodesBusy=false;probeNodesError='';
 closeEditor();closeStatusAccess();closeHistory();endWizard();window.RivomeshConnectionBatch?.close();window.RivomeshConnectionExplorer?.close();window.RivomeshConnectionReadiness?.close();
 $('connection-list').replaceChildren();$('connection-message').textContent='';
}
const sourceWizards=Object.fromEntries(Object.entries(window.RivomeshConnectionSourceWizards||{}).map(([product,factory])=>
 [product,factory({getWizard:()=>wizard,$,t,bridge,renderWizardSourceVersion,syncWizardChooser,
  wizardSelectionsValid,splitValues,validObject,baseTable,renderSourceScope})]));
function activeSourceWizard(){return sourceWizards[$('create-form').elements.sourceType.value];}
function syncSourceWizards(){
 for(const wizard of Object.values(sourceWizards))wizard.connectionChanged?.();
}
window.RivomeshConnections={render,setVisible,clear,brandMark,decorateProduct,replacementFor,productLabel,productIcon,brokerProtocol,openSourceRepair,
 messageConnector,jdbcConnector,jdbcWorkspace,jdbcConsoleText,analyticalConnector,fileConnector,providerProblem,providedFileProducts,providedTargetProducts,
 beginWizard,endWizard,syncWizard,syncWizardRouteChooser,wizardSourceVersion,sourceWizard:product=>sourceWizards[product],
 changeWizardScope,renderSourceScope,datasetOptions,pickDatasetTables,wizardSelectedTables,wizardBinding,wizardSelectionsValid};
render();
})();
