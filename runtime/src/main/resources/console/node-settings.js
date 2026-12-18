(()=>{
'use strict';
const bridge=window.RivomeshConfiguration,$=id=>document.getElementById(id),t=key=>bridge.t(key);
const dialog=$('node-settings-dialog'),frame=$('node-settings-frame'),fields=$('node-settings-fields');
const limits={maxTasks:[1,200],maxRunningTasks:[1,200],workerHeapMiB:[64,65536],controlThreads:[1,32],
 pollMillis:[100,Number.MAX_SAFE_INTEGER],validationRetentionMinimumDays:[0,3650],auditMaxEvents:[1000,10000000],
 autoStart:null,validationArchiveReclaim:null};
let selected=null,ticket=0,model=null,approved=null,pending=false,timer=null;
let credentialTicket=0,credentialBusy=false,credentialResult=null;
let deploymentTicket=0,deploymentBusy=false,deploymentApproval=null;

bridge.register({
 nodeSettingsEffective:'当前生效设置',nodeSettingsChange:'编辑运行参数',
 nodeSettingsVersion:'版本详情',nodeSettingsRevision:'设置版本',nodeSettingsOperation:'发布请求',
 nodeSettingsLocalHelp:'发布后，按部署流程重启 RivoMesh 以应用修改。',
 nodeSettingsBlocked:'保存的设置暂未生效',
 nodeSettingsLowerAdmission:'降低任务容量后，新建任务会按已保存的上限校验。',
 nodeSettingsActiveValue:'当前生效值',nodeSettingsOn:'开启',nodeSettingsOff:'关闭',
 nodeSettingsRegistered:'已登记任务',nodeSettingsAvailable:'可用 Worker 槽位',nodeSettingsProcessors:'可用 CPU 核数',
 nodeSettingsJvm:'Java 运行时',nodeSettingsControllerHeap:'控制器堆内存上限（MiB）',
 NODE_SETTINGS_INVALID:'请检查设置字段、类型和范围。',NODE_SETTINGS_CHANGED:'已保存的设置发生变化。请刷新后重新预检。',
 NODE_SETTINGS_UNCHANGED:'当前设置没有变化。',NODE_SETTINGS_REQUEST_REUSED:'此请求 ID 已用于其他设置。',
 NODE_SETTINGS_TASK_LIMIT:'任务容量小于本节点已登记的任务数。',
 NODE_SETTINGS_VALIDATION_ARCHIVE_REQUIRED:'启用清理前须在部署配置中设置校验归档目录。'
},{
 nodeSettingsEffective:'Effective settings',nodeSettingsChange:'Edit runtime settings',
 nodeSettingsVersion:'Version details',nodeSettingsRevision:'Settings revision',nodeSettingsOperation:'Publish request',
 nodeSettingsLocalHelp:'Publish the settings and restart RivoMesh through your deployment to apply the changes.',
 nodeSettingsBlocked:'Saved settings could not be applied',
 nodeSettingsLowerAdmission:'Once saved, new tasks are checked against the lower task limit.',
 nodeSettingsActiveValue:'Effective value',nodeSettingsOn:'On',nodeSettingsOff:'Off',
 nodeSettingsRegistered:'Registered tasks',nodeSettingsAvailable:'Available worker slots',nodeSettingsProcessors:'Available processors',
 nodeSettingsJvm:'Java runtime',nodeSettingsControllerHeap:'Controller heap limit (MiB)',
 NODE_SETTINGS_INVALID:'Check the setting fields, types and limits.',NODE_SETTINGS_CHANGED:'Saved settings changed. Refresh and validate again.',
 NODE_SETTINGS_UNCHANGED:'The settings have no changes.',NODE_SETTINGS_REQUEST_REUSED:'This request ID already belongs to another set of options.',
 NODE_SETTINGS_TASK_LIMIT:'The task capacity is below the number of tasks registered on this node.',
 NODE_SETTINGS_VALIDATION_ARCHIVE_REQUIRED:'Set the validation archive directory in the deployment before enabling reclaim.'
});

bridge.register({
 nodeSettingsTitle:'节点运行设置',nodeSettingsHelp:'设置发布后，由该节点保存到原卷。页面显示可以重启时，按部署流程重启该节点。重启后刷新核对。',
 nodeSettingsValidate:'预检',nodeSettingsPublish:'发布设置',nodeSettingsPublished:'已提交，等待节点保存',
 nodeSettingsStaged:'已保存，等待重启',nodeSettingsApplied:'已生效',nodeSettingsDefault:'使用部署配置',
 nodeSettingsWaiting:'等待读取节点状态',nodeSettingsReviewed:'预检通过',nodeSettingsRestart:'预检通过，需要重启',
 maxTasks:'任务容量',maxRunningTasks:'最大并行任务数',workerHeapMiB:'Worker 堆内存（MiB）',
 controlThreads:'控制并发线程数',pollMillis:'控制轮询间隔（毫秒）',validationRetentionMinimumDays:'校验报告最短保留天数',
 autoStart:'启动时运行新导入任务',auditMaxEvents:'本机审计保留事件数',validationArchiveReclaim:'允许清理已归档校验报告',
 nodeSettingsAuditRetention:'降低保留量后，新审计记录会触发本机历史清理。',RATIS_SETTINGS_VALIDATION_ARCHIVE_REQUIRED:'目标节点需先配置校验归档目录。',
 RATIS_SETTINGS_INVALID:'请检查设置字段、类型和范围。',
 RATIS_SETTINGS_CHANGED:'发布版本已变化。刷新并重新预检。',
 RATIS_SETTINGS_UNCHANGED:'当前设置没有变化。',
 RATIS_SETTINGS_REQUEST_REUSED:'此请求 ID 已用于其他设置。',
 RATIS_SETTINGS_TASK_LIMIT:'配置的容量小于该节点现有任务数。',
 RATIS_SETTINGS_OBSERVATION_REQUIRED:'节点尚未上报生效设置，稍后刷新。'
},{
 nodeSettingsTitle:'Node runtime settings',nodeSettingsHelp:'The node stages published settings on its original volume. Restart it through the deployment when the settings are staged, then refresh to verify them.',
 nodeSettingsValidate:'Validate',nodeSettingsPublish:'Publish settings',nodeSettingsPublished:'Committed, awaiting staging',
 nodeSettingsStaged:'Staged, restart required',nodeSettingsApplied:'Applied',nodeSettingsDefault:'Using deployment settings',
 nodeSettingsWaiting:'Waiting for current node settings',nodeSettingsReviewed:'Validation passed',nodeSettingsRestart:'Validation passed, restart required',
 maxTasks:'Task capacity',maxRunningTasks:'Maximum concurrent tasks',workerHeapMiB:'Worker heap (MiB)',
 controlThreads:'Control threads',pollMillis:'Control poll interval (ms)',validationRetentionMinimumDays:'Minimum report retention (days)',
 autoStart:'Start newly imported tasks at startup',auditMaxEvents:'Local audit event retention',validationArchiveReclaim:'Allow reclaiming archived validation reports',
 nodeSettingsAuditRetention:'New audit events will prune local history after lowering retention.',RATIS_SETTINGS_VALIDATION_ARCHIVE_REQUIRED:'Configure the validation archive directory on the target node first.',
 RATIS_SETTINGS_INVALID:'Check the setting fields, types and limits.',
 RATIS_SETTINGS_CHANGED:'The published revision changed. Refresh and validate again.',
 RATIS_SETTINGS_UNCHANGED:'The settings have no changes.',
 RATIS_SETTINGS_REQUEST_REUSED:'This request ID already belongs to another set of options.',
 RATIS_SETTINGS_TASK_LIMIT:'The configured capacity is below the number of existing tasks on this node.',
 RATIS_SETTINGS_OBSERVATION_REQUIRED:'The node has yet to report its active settings. Refresh shortly.'
});

bridge.register({
 nodeSettingRequired:'必填',nodeSettingOptional:'可选',
 maxTasksHelp:'登记在本节点的任务总数上限。可填 1 至 200，不能低于现有任务数。',
 maxRunningTasksHelp:'本节点同时运行的 Worker 上限。可填 1 至 200，不能高于任务容量。',
 workerHeapMiBHelp:'每个 Worker JVM 的最大堆内存。可填 64 至 65536 MiB。实际进程还会占用堆外内存。',
 controlThreadsHelp:'本节点处理控制请求的并发线程数。可填 1 至 32。',
 pollMillisHelp:'控制循环检查任务与节点状态的间隔，至少 100 毫秒。',
 validationRetentionMinimumDaysHelp:'校验报告可清理前必须保留的天数。可填 0 至 3650，0 表示无最低期限。',
 auditMaxEventsHelp:'本机审计最多保留 1,000 至 10,000,000 条事件。减少上限会使早期记录更早被清理。',
 autoStartHelp:'开启后在启动时运行符合条件的新导入任务。关闭后手动启动。',
 validationArchiveReclaimHelp:'开启后可清理已归档且超过保留期限的报告。需要先配置校验报告归档目录。',
 nodeDeploymentFileHelp:'必填。选择该节点完整的 YAML 或 JSON 部署档案，预检通过后可发布。',
 nodeCredentialsKeyHelp:'可选。只核对命令密钥时填写此项。',
 nodeCredentialsHostHelp:'仅在核对证书时必填。校验证书是否覆盖该主机名。',
 nodeCredentialsCertificateHelp:'只核对命令密钥时可留空。核对证书时，主机名、节点证书、CA 证书和私钥均必填。'
},{
 nodeSettingRequired:'Required',nodeSettingOptional:'Optional',
 maxTasksHelp:'Maximum number of tasks registered on this node. Enter 1 to 200 and at least the current task count.',
 maxRunningTasksHelp:'Maximum workers running at once on this node. Enter 1 to 200, up to task capacity.',
 workerHeapMiBHelp:'Maximum JVM heap for each worker. Enter 64 to 65536 MiB. Workers also use memory outside the heap.',
 controlThreadsHelp:'Concurrent threads handling control requests on this node. Enter 1 to 32.',
 pollMillisHelp:'Time between control loop checks for task and node state. Enter at least 100 milliseconds.',
 validationRetentionMinimumDaysHelp:'Minimum days to keep validation reports before reclaim. Enter 0 to 3650. Zero sets no minimum.',
 auditMaxEventsHelp:'Keep 1,000 to 10,000,000 local audit events. Lower limits allow older events to be pruned sooner.',
 autoStartHelp:'Run eligible newly imported tasks at startup. Leave off to start them manually.',
 validationArchiveReclaimHelp:'Allow reclaiming expired archived reports. Configure a validation report archive directory first.',
 nodeDeploymentFileHelp:'Required. Select the full YAML or JSON deployment profile for this node, then validate it before publishing.',
 nodeCredentialsKeyHelp:'Optional. Fill in this field to check the command key on its own.',
 nodeCredentialsHostHelp:'Required for a certificate check. Enter the hostname the node certificate must cover.',
 nodeCredentialsCertificateHelp:'Leave blank for a command key check. A certificate check requires the hostname, node certificate, CA certificate and private key.'
});

bridge.register({
 nodeCredentialsTitle:'证书与命令密钥',nodeCredentialsHelp:'核对本节点当前加载的指纹。可单独核对命令密钥，也可上传证书、CA 和未加密的 PKCS#8 私钥进行匹配检查。',
 nodeCredentialsKey:'命令密钥（32 字节 Base64）',nodeCredentialsHost:'证书中的 Raft 主机名',
 nodeCredentialsCertificate:'节点证书',nodeCredentialsCa:'CA 证书',nodeCredentialsPrivate:'节点私钥',
 nodeCredentialsCommandHash:'命令密钥 SHA-256',nodeCredentialsCertHash:'节点证书 SHA-256',nodeCredentialsCaHash:'CA 证书 SHA-256',
 nodeCredentialsValidUntil:'证书到期时间',nodeCredentialsKeyMatch:'命令密钥匹配',nodeCredentialsCertMatch:'节点证书匹配',
 nodeCredentialsCaMatch:'CA 匹配',nodeCredentialsSame:'匹配',nodeCredentialsDifferent:'不同',
 RATIS_SETTINGS_COMMAND_KEY_INVALID:'请输入合法的 32 字节 Base64 命令密钥。',
 RATIS_SETTINGS_CERTIFICATE_INVALID:'请检查 PEM 文件、证书有效期、签发 CA 与私钥匹配。',
 RATIS_SETTINGS_CERTIFICATE_HOST_MISMATCH:'证书 SAN 没有覆盖该 Raft 主机名。',
 RATIS_RECOVERY_PROFILE_FILES_CHANGED:'证书挂载文件已变化。按部署流程处理后重新导出。'
},{
 nodeCredentialsTitle:'Certificates and command key',nodeCredentialsHelp:'Compare fingerprints with the credentials loaded on the selected node. Check a command key alone or validate the certificate, CA and unencrypted PKCS#8 private key together.',
 nodeCredentialsKey:'Command key (32 bytes, Base64)',nodeCredentialsHost:'Raft hostname in the certificate',
 nodeCredentialsCertificate:'Node certificate',nodeCredentialsCa:'CA certificate',nodeCredentialsPrivate:'Node private key',
 nodeCredentialsCommandHash:'Command key SHA-256',nodeCredentialsCertHash:'Node certificate SHA-256',nodeCredentialsCaHash:'CA certificate SHA-256',
 nodeCredentialsValidUntil:'Certificate expires',nodeCredentialsKeyMatch:'Command key match',nodeCredentialsCertMatch:'Node certificate match',
 nodeCredentialsCaMatch:'CA match',nodeCredentialsSame:'Matches',nodeCredentialsDifferent:'Differs',
 RATIS_SETTINGS_COMMAND_KEY_INVALID:'Enter a valid Base64-encoded 32-byte command key.',
 RATIS_SETTINGS_CERTIFICATE_INVALID:'Check the PEM files, certificate validity, issuing CA and private key.',
 RATIS_SETTINGS_CERTIFICATE_HOST_MISMATCH:'The certificate SAN does not cover this Raft hostname.',
 RATIS_RECOVERY_PROFILE_FILES_CHANGED:'Mounted certificate files changed. Follow the deployment procedure and export again.'
});

bridge.register({
 nodeDeploymentTitle:'部署档案',nodeDeploymentHelp:'预检当前节点的完整 YAML 或 JSON，发布审核过的版本。用部署系统加载同一份文件，再核对已生效指纹。',
 nodeDeploymentFile:'部署档案文件',nodeDeploymentCurrent:'当前加载版本',nodeDeploymentWaiting:'已发布，等待部署加载',
 nodeDeploymentApplied:'已加载发布版本',nodeDeploymentReview:'已预检版本',nodeDeploymentUnchanged:'当前节点已经加载了这份档案。',
 RATIS_SETTINGS_DEPLOYMENT_INVALID:'请检查部署文件格式、字段值和文件大小。',
 RATIS_SETTINGS_DEPLOYMENT_CHANGED:'已加载或待部署版本发生变化。刷新后重新预检。',
 RATIS_SETTINGS_DEPLOYMENT_AUTHORITY_CHANGED:'档案改变了集群身份、控制密钥或成员规则。请使用相应的集群操作流程。'
},{
 nodeDeploymentTitle:'Deployment profile',nodeDeploymentHelp:'Validate the complete YAML or JSON for this node and publish the reviewed revision. Load the same file through the deployment and verify the active fingerprint.',
 nodeDeploymentFile:'Deployment profile file',nodeDeploymentCurrent:'Loaded revision',nodeDeploymentWaiting:'Published, waiting for deployment',
 nodeDeploymentApplied:'Published revision is loaded',nodeDeploymentReview:'Validated revision',nodeDeploymentUnchanged:'This node already uses this deployment profile.',
 RATIS_SETTINGS_DEPLOYMENT_INVALID:'Check the deployment file format, values and size.',
 RATIS_SETTINGS_DEPLOYMENT_CHANGED:'The active or published revision changed. Refresh and validate again.',
 RATIS_SETTINGS_DEPLOYMENT_AUTHORITY_CHANGED:'The profile changes cluster identity, command key or membership policy. Use the corresponding cluster procedure.'
});

bridge.register({
 nodeBrowserEntryTitle:'对外访问与浏览器会话',
 nodeBrowserEntryHelp:'发布后重启节点生效。域名解析和 HTTPS 反向代理由部署环境配置。集群统一配置对外地址，域名改变后更新 MaxKey 中已登记的回调地址。',
 nodePublicOrigin:'对外访问地址（publicOrigin）',
 nodePublicOriginHelp:'填写协议、域名或 IP、外部端口和可选路径，例如 https://mesh.example.com/rivo。使用组织登录或关闭 Secure Cookie 时必填。',
 nodeSecureCookie:'启用 Secure Cookie（secureCookie）',
 nodeSecureCookieHelp:'HTTPS 必须开启。单节点本地开发可填写明确的 HTTP 地址，例如 http://rivomesh.test:8080，并关闭此项。',
 nodeSecureCookieCluster:'集群默认启用 Secure Cookie。内网 HTTP 须在所有节点的部署配置中显式启用，浏览器流量不会加密。',
 nodeActiveBrowserEntry:'当前对外地址与 Cookie',
 nodeActiveCallback:'当前登录回调',
 nodePreviewCallback:'重启后登录回调',
 nodeBrowserEntryUnset:'未配置',
 nodeOriginPreviewNotice:'切换访问地址或 Cookie 策略后，请通过新地址重新登录。更新组织身份提供方登记的回调地址。',
 NODE_SETTINGS_BROWSER_ENTRY_INVALID:'请输入 HTTPS 对外地址，或在单节点本地开发时关闭 Secure Cookie 并填写 HTTP 地址。允许路径前缀，地址不能包含查询参数或片段。',
 NODE_SETTINGS_BROWSER_ENTRY_REQUIRED:'已配置组织登录，请填写对外访问地址。',
 RATIS_SETTINGS_BROWSER_ENTRY_INVALID:'请填写与集群部署协议一致的对外地址，可含端口和路径。HTTP 需在各节点显式启用。'
},{
 nodeBrowserEntryTitle:'Public address and browser sessions',
 nodeBrowserEntryHelp:'Restart the node after publishing. Configure DNS and the HTTPS reverse proxy in your deployment environment. Give cluster nodes the same public address and update the callbacks registered with MaxKey when the domain changes.',
 nodePublicOrigin:'Public origin (publicOrigin)',
 nodePublicOriginHelp:'Enter a scheme, domain or IP, external port and optional path, such as https://mesh.example.com/rivo. Required for organization sign-in or when Secure Cookie is off.',
 nodeSecureCookie:'Enable Secure Cookie (secureCookie)',
 nodeSecureCookieHelp:'Enable for HTTPS. For standalone development, enter an exact HTTP origin, such as http://rivomesh.test:8080, and turn this setting off.',
 nodeSecureCookieCluster:'Clusters default to HTTPS. Internal HTTP requires explicit deployment configuration on every peer and leaves browser traffic unencrypted.',
 nodeActiveBrowserEntry:'Active public address and cookie',
 nodeActiveCallback:'Active sign-in callback',
 nodePreviewCallback:'Sign-in callback after restart',
 nodeBrowserEntryUnset:'Unset',
 nodeOriginPreviewNotice:'Sign in again at the public address after changing the address or cookie policy. Update the callback registered with your organization identity provider.',
 NODE_SETTINGS_BROWSER_ENTRY_INVALID:'Enter an HTTPS origin, or turn off Secure Cookie and enter an HTTP origin for standalone development. Path prefixes are supported. Omit query parameters and fragments.',
 NODE_SETTINGS_BROWSER_ENTRY_REQUIRED:'Enter a public origin for the configured organization sign-in.',
 RATIS_SETTINGS_BROWSER_ENTRY_INVALID:'Use the deployed scheme and an external host, optional port and path. HTTP requires explicit opt-in on every peer.'
});

// The main script translates the page before this module registers the dialog labels.
for(const element of dialog.querySelectorAll('[data-i18n]'))element.textContent=t(element.dataset.i18n);

const identityFields={commandKeySha256:'nodeCredentialsCommandHash',certificateSha256:'nodeCredentialsCertHash',
 caSha256:'nodeCredentialsCaHash',validUntil:'nodeCredentialsValidUntil',matchesCommandKey:'nodeCredentialsKeyMatch',
 matchesCertificate:'nodeCredentialsCertMatch',matchesCa:'nodeCredentialsCaMatch'};
function showCredentials(element,data){
 element.replaceChildren();
 for(const [key,label] of Object.entries(identityFields)){
  const value=data?.[key];
  if(value==null)continue;
  const name=document.createElement('dt'),shown=document.createElement('dd');
  name.textContent=t(label);
  shown.textContent=typeof value==='boolean'?t(value?'nodeCredentialsSame':'nodeCredentialsDifferent'):value;
  element.append(name,shown);
 }
}

const status={APPLIED:'nodeSettingsApplied',RESTART_REQUIRED:'nodeSettingsStaged',PUBLISHED:'nodeSettingsPublished',BLOCKED:'nodeSettingsBlocked'};
const route=()=>'/nodes/'+encodeURIComponent(selected)+'/settings';
function renderRuntime(){
 const runtime=$('node-settings-runtime'),list=$('node-settings-runtime-values');
 runtime.classList.toggle('hidden',!model?.standalone);
 list.replaceChildren();
 if(!model?.standalone)return;
 const {effective,runtime:current}=model;
 const values={workerHeapMiB:effective.workerHeapMiB,maxRunningTasks:effective.maxRunningTasks,
  nodeSettingsRegistered:current.registeredTasks,nodeSettingsAvailable:current.availableWorkerSlots,
  nodeSettingsControllerHeap:current.controllerHeapMiB,nodeSettingsProcessors:current.processors,nodeSettingsJvm:current.javaVersion};
 for(const [label,value] of Object.entries(values)){
  const field=document.createElement('div'),name=document.createElement('dt'),entry=document.createElement('dd');
  field.className='node-field';name.textContent=t(label);entry.textContent=value;field.append(name,entry);list.append(field);
 }
}
const originInput=$('node-public-origin'),secureInput=$('node-secure-cookie');
function renderBrowserEntry(){
 const entry=model?.browserEntry;
 $('node-browser-entry').classList.toggle('hidden',!model?.active||!entry);
 if(!entry)return;
 originInput.disabled=pending;
 const pendingEntry=model.published?.browserEntry;
 const editing=!!pendingEntry||originInput.value.trim()!==(entry.publicOrigin??'')||model.standalone&&secureInput.checked!==entry.secureCookie;
 const originRequired=!model.standalone||!secureInput.checked;
 originInput.required=editing&&originRequired;
 $('node-public-origin-required').textContent=t(originRequired?'nodeSettingRequired':'nodeSettingOptional');
 secureInput.disabled=pending||!model.standalone;
 $('node-secure-cookie-help').textContent=t(model.standalone?'nodeSecureCookieHelp':'nodeSecureCookieCluster');
 $('node-active-browser-entry').textContent=[t('nodeActiveBrowserEntry'),entry.publicOrigin??t('nodeBrowserEntryUnset'),
  'Secure Cookie '+t(entry.secureCookie?'nodeSettingsOn':'nodeSettingsOff')].join(' · ');
 $('node-active-callback').textContent=t('nodeActiveCallback')+' · '+(model.callbackUrl??t('nodeBrowserEntryUnset'));
}
function changedSettings(){
 approved=null;$('node-settings-preview').textContent='';render();
}
originInput.oninput=secureInput.oninput=changedSettings;
function render(){
 if(!selected)return;
 $('node-settings-title').textContent=t('nodeSettingsTitle');
 $('node-settings-node').textContent=selected;
 $('node-settings-help').textContent=t(model?.standalone?'nodeSettingsLocalHelp':'nodeSettingsHelp');
 renderRuntime();
 renderBrowserEntry();
 const phase=model?.active?t(status[model.phase]??'nodeSettingsDefault'):t('nodeSettingsWaiting');
 $('node-settings-phase').textContent=phase;
 const problem=$('node-settings-problem');
 problem.textContent=model?.problem?bridge.explain(model.problem):'';
 problem.hidden=!model?.problem;
 $('node-settings-version').hidden=!model?.revision&&!model?.operation;
 $('node-settings-revision-row').hidden=!model?.revision;
 $('node-settings-operation-row').hidden=!model?.operation;
 $('node-settings-revision').textContent=model?.revision??'';
 $('node-settings-operation').textContent=model?.operation??'';
 $('node-settings-check').disabled=pending||!model?.active;
 $('node-settings-publish').disabled=pending||!approved;
 for(const control of fields.querySelectorAll('input'))control.disabled=pending||!model?.active
  ||!bridge.can('ACCOUNT_ADMIN')&&['auditMaxEvents','validationRetentionMinimumDays','validationArchiveReclaim'].includes(control.name)
  ||control.name==='validationArchiveReclaim'&&!model.validationArchiveConfigured;
 for(const label of fields.querySelectorAll('[data-setting-label]'))label.textContent=t(label.dataset.settingLabel);
 for(const detail of fields.querySelectorAll('[data-setting-detail]'))detail.textContent=t(detail.dataset.settingDetail);
 for(const message of fields.querySelectorAll('[data-setting-effective]')){
  const value=model.effective[message.dataset.settingEffective];
  message.textContent=t('nodeSettingsActiveValue')+' · '+(typeof value==='boolean'?t(value?'nodeSettingsOn':'nodeSettingsOff'):value);
 }
 $('node-credentials').classList.toggle('hidden',!model?.credentials);
 $('node-credentials-check').disabled=credentialBusy||!model?.active||!model?.credentials;
 showCredentials($('node-credentials-active'),model?.credentials);
 showCredentials($('node-credentials-result'),credentialResult);
 const deployment=model?.deployment;
 $('node-deployment').classList.toggle('hidden',!deployment);
 $('node-deployment-preview').disabled=deploymentBusy||!deployment;
 $('node-deployment-publish').disabled=deploymentBusy||!deploymentApproval;
 $('node-deployment-state').textContent=deployment?[
  t('nodeDeploymentCurrent'),deployment.activeDigest,
  deployment.phase?t(deployment.phase==='APPLIED'?'nodeDeploymentApplied':'nodeDeploymentWaiting'):'',
  deployment.publishedDigest,deployment.operation
 ].filter(Boolean).join(' · '):'';
}
function fill(){
 fields.replaceChildren();
 if(!model?.active)return;
 const values=model.published??model.effective,options=document.createElement('div');
 options.className='form-grid node-settings-options';
 for(const [name,bounds]of Object.entries(limits)){
  const label=document.createElement('label'),caption=document.createElement('span'),input=document.createElement('input');
  caption.dataset.settingLabel=name;input.name=name;
  if(bounds){input.type='number';input.min=bounds[0];input.max=bounds[1];input.required=true;input.value=values[name];}
  else{label.className='node-settings-toggle';input.type='checkbox';input.checked=values[name]===true;}
  input.oninput=changedSettings;
  const marker=document.createElement('span'),help=document.createElement('small');
  marker.className='setting-required';marker.dataset.settingDetail=bounds?'nodeSettingRequired':'nodeSettingOptional';
  help.className='setting-field-help subtle';help.id='node-setting-help-'+name;help.dataset.settingDetail=name+'Help';
  input.setAttribute('aria-describedby',help.id);
  if(bounds)label.append(caption,' ',marker,input,help);
  else label.append(input,caption,' ',marker,help);
  if(model.standalone&&values[name]!==model.effective[name]){
   const hint=document.createElement('small');hint.className='subtle';hint.dataset.settingEffective=name;label.append(hint);
  }
  if(bounds)fields.append(label);
  else options.append(label);
 }
 fields.append(options);
 const entry=model.published?.browserEntry??model.browserEntry;
 if(entry){
  originInput.value=entry.publicOrigin??'';
  secureInput.checked=entry.secureCookie===true;
 }
}
function close(){
 ticket++;selected=null;model=null;approved=null;pending=false;clearTimeout(timer);
 $('node-browser-entry').classList.add('hidden');
 fields.replaceChildren();$('node-settings-preview').textContent='';$('node-settings-error').textContent='';
 $('node-settings-version').open=false;
 credentialTicket++;credentialBusy=false;credentialResult=null;$('node-credentials-form').reset();
 $('node-credentials').open=false;$('node-credentials-error').textContent='';
 $('node-credentials-active').replaceChildren();$('node-credentials-result').replaceChildren();
 deploymentTicket++;deploymentBusy=false;deploymentApproval=null;$('node-deployment-form').reset();
 $('node-deployment-review').textContent='';$('node-deployment-error').textContent='';$('node-deployment').open=false;
 if(dialog.open)dialog.close();
 if(frame.parentElement!==dialog)dialog.append(frame);
 $('node-settings-close').classList.remove('hidden');
}
async function load(preserve=false){
 if(!selected||pending)return;
 clearTimeout(timer);
 const current=++ticket;
 pending=true;render();
 try{
  const update=await bridge.api(route());
  if(current!==ticket)return;
  const changed=model?.revision!==update.revision||model?.phase!==update.phase||model?.active!==update.active;
  const deploymentChanged=model?.deployment?.publishedDigest!==update.deployment?.publishedDigest
   ||model?.deployment?.activeDigest!==update.deployment?.activeDigest;
  model=update;
  if(deploymentChanged){deploymentTicket++;deploymentBusy=false;deploymentApproval=null;}
  if(changed||!preserve){approved=null;$('node-settings-preview').textContent='';fill();}
  if(changed){credentialTicket++;credentialBusy=false;credentialResult=null;}
  $('node-settings-error').textContent='';
  if(!model.active||model.phase==='PUBLISHED')timer=setTimeout(()=>load(true),3000);
 }catch(error){if(current===ticket)$('node-settings-error').textContent=error.message;}
 finally{if(current===ticket){pending=false;render();}}
}
function canOpen(node){
 const session=bridge.session?.();
 return bridge.can('ACCOUNT_ADMIN')||bridge.can('NODE_RUNTIME_MANAGE')
  &&(!session?.nodeScope||session.nodeScope.includes(node))
  &&(!session?.nodeRuntimeScope||session.nodeRuntimeScope.includes(node));
}
function open(node){
 if(!canOpen(node))return;
 close();selected=node;bridge.showManagedDialog(dialog);load();
}
function openInline(node,container){
 if(!bridge.can('ACCOUNT_ADMIN'))return;
 close();selected=node;container.append(frame);$('node-settings-close').classList.add('hidden');load();
}
function closeInline(){if(frame.parentElement!==dialog)close();}
async function review(){
 if(!model?.active||pending||!$('node-settings-form').reportValidity())return;
 const settings={};
 for(const [name,bounds]of Object.entries(limits)){
  const input=fields.querySelector('[name='+name+']');
  settings[name]=bounds?Number(input.value):input.checked;
 }
 const browser=model.browserEntry;
 if(browser){
  const publicOrigin=originInput.value.trim()||null;
  const changed=publicOrigin!==(browser.publicOrigin??null)||model.standalone&&secureInput.checked!==browser.secureCookie;
  if(model.published?.browserEntry||changed){
   settings.browserEntry={publicOrigin,secureCookie:model.standalone?secureInput.checked:browser.secureCookie};
  }
 }
 const current=++ticket,body={settings,expectedRevision:model.revision};
 approved=null;pending=true;render();
 $('node-settings-error').textContent='';
 try{
  const result=await bridge.api(route()+'/validate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
  if(current!==ticket)return;
  approved={body,requestId:bridge.requestId()};
  const reviewed=t(result.requiresRestart?'nodeSettingsRestart':'nodeSettingsReviewed');
  const retention=settings.auditMaxEvents<model.effective.auditMaxEvents?t('nodeSettingsAuditRetention'):'';
  const capacity=model.standalone&&settings.maxTasks<model.effective.maxTasks?t('nodeSettingsLowerAdmission'):'';
  const callback=Object.hasOwn(result,'callbackUrl')
   ? t('nodePreviewCallback')+' · '+(result.callbackUrl??t('nodeBrowserEntryUnset')) : '';
  const signInNotice=settings.browserEntry&&result.requiresRestart?t('nodeOriginPreviewNotice'):'';
  $('node-settings-preview').textContent=[reviewed,retention,capacity,callback,signInNotice].filter(Boolean).join(' ');
 }catch(error){if(current===ticket)$('node-settings-error').textContent=error.message;}
 finally{if(current===ticket){pending=false;render();}}
}
$('node-deployment-file').onchange=()=>{
 deploymentTicket++;deploymentBusy=false;deploymentApproval=null;$('node-deployment-review').textContent='';render();
};
$('node-deployment-preview').onclick=async()=>{
 const deployment=model?.deployment,file=$('node-deployment-file').files[0];
 if(!deployment||deploymentBusy)return;
 const current=++deploymentTicket;
 deploymentBusy=true;deploymentApproval=null;render();
 $('node-deployment-error').textContent='';$('node-deployment-review').textContent='';
 try{
  if(!file||file.size>384*1024)throw new Error(t('RATIS_SETTINGS_DEPLOYMENT_INVALID'));
  const payload={yaml:await file.text(),expectedDigest:deployment.activeDigest,
   expectedPublishedDigest:deployment.publishedDigest??''};
  if(current!==deploymentTicket)return;
  const result=await bridge.api(route()+'/deployment/validate',{method:'POST',
   headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});
  if(current!==deploymentTicket)return;
  if(!result.matchesActive)deploymentApproval={payload,requestId:bridge.requestId()};
  $('node-deployment-review').textContent=result.matchesActive?t('nodeDeploymentUnchanged'):
   [t('nodeDeploymentReview'),file.name,result.digest].join(' · ');
 }catch(error){if(current===deploymentTicket)$('node-deployment-error').textContent=error.message;}
 finally{if(current===deploymentTicket){deploymentBusy=false;render();}}
};
$('node-deployment-form').onsubmit=async event=>{
 event.preventDefault();
 if(!deploymentApproval||deploymentBusy)return;
 const current=++deploymentTicket,approved=deploymentApproval;
 deploymentBusy=true;render();$('node-deployment-error').textContent='';
 try{
  await bridge.api(route()+'/deployment',{method:'PUT',
   headers:{'Content-Type':'application/json','X-Request-ID':approved.requestId},body:JSON.stringify(approved.payload)});
  if(current===deploymentTicket){
   deploymentApproval=null;deploymentBusy=false;$('node-deployment-form').reset();
   await load();
  }
 }catch(error){if(current===deploymentTicket)$('node-deployment-error').textContent=error.message;}
 finally{if(current===deploymentTicket){deploymentBusy=false;render();}}
};
$('node-credentials-form').onsubmit=async event=>{
 event.preventDefault();
 if(credentialBusy||!model?.credentials)return;
 const current=++credentialTicket;
 const commandKey=$('node-credentials-command').value.trim(),peerHost=$('node-credentials-host').value.trim();
 const selections={certificate:$('node-credentials-certificate').files[0],caCertificate:$('node-credentials-ca').files[0],
  privateKey:$('node-credentials-private').files[0]};
 $('node-credentials-form').reset();
 credentialResult=null;credentialBusy=true;render();
 $('node-credentials-error').textContent='';
 try{
  const body={};
  if(commandKey)body.commandKey=commandKey;
  const files=Object.entries(selections);
  if(peerHost||files.some(([,file])=>file)){
   if(!peerHost||files.some(([,file])=>!file||file.size>128*1024))throw new Error(t('RATIS_SETTINGS_CERTIFICATE_INVALID'));
   body.peerHost=peerHost;
   for(const [name,file]of files)body[name]=await file.text();
  }
  if(!Object.keys(body).length)throw new Error(t('RATIS_SETTINGS_INVALID'));
  if(current!==credentialTicket)return;
  const result=await bridge.api(route()+'/credentials/validate',{method:'POST',headers:{'Content-Type':'application/json'},
   body:JSON.stringify(body)});
  if(current===credentialTicket)credentialResult=result;
 }catch(error){if(current===credentialTicket)$('node-credentials-error').textContent=error.message;}
 finally{if(current===credentialTicket){credentialBusy=false;render();}}
};
$('node-settings-form').onsubmit=async event=>{
 event.preventDefault();
 if(!approved||pending)return;
 const current=++ticket,request=approved;
 pending=true;render();
 $('node-settings-error').textContent='';
 try{
  await bridge.api(route(),{method:'PUT',headers:{'Content-Type':'application/json','X-Request-ID':request.requestId},body:JSON.stringify(request.body)});
  if(current===ticket){approved=null;pending=false;await load();}
 }catch(error){if(current===ticket)$('node-settings-error').textContent=error.message;}
 finally{if(current===ticket){pending=false;render();}}
};
$('node-settings-check').onclick=review;
$('node-settings-reload').onclick=()=>load();
$('node-settings-close').onclick=close;
dialog.addEventListener('cancel',close);
window.RivomeshNodeSettings={canOpen,open,openInline,close,closeInline,render};
})();
