(()=>{'use strict';
const bridge=window.RivomeshConfiguration,$=id=>document.getElementById(id),t=key=>bridge.t(key);
bridge.register({
 oidcBlocked_RATIS_MANAGED_ACCOUNTS:'启用 Ratis 托管账号',
 oidcBlocked_BROWSER_SESSIONS:'启用浏览器会话',oidcBlocked_LOCAL_MANAGED_ACCOUNTS:'启用本机账号管理',oidcBlocked_HTTPS_PUBLIC_ORIGIN:'配置固定的 HTTPS 地址，或在内网开发集群显式启用 HTTP',
},{
 oidcBlocked_RATIS_MANAGED_ACCOUNTS:'enable Ratis-managed accounts',
 oidcBlocked_BROWSER_SESSIONS:'enable browser sessions',oidcBlocked_LOCAL_MANAGED_ACCOUNTS:'enable local account management',oidcBlocked_HTTPS_PUBLIC_ORIGIN:'configure HTTPS or explicitly enable HTTP for internal cluster development',
});

bridge.register({
 oidcSettings:'组织登录设置',oidcEnabled:'允许组织登录',oidcAuthorizationEndpoint:'授权端点',oidcTokenEndpoint:'令牌端点',
 oidcClient:'客户端 ID',oidcClientSecret:'客户端密钥',oidcKeepSecret:'留空保留原密钥',oidcSigningId:'签名密钥 ID',
 oidcSigningKey:'RSA 公钥（DER Base64）',oidcBackChannelLogout:'接收组织身份提供方的退出通知',
 oidcApply:'应用组织登录设置',oidcApplied:'组织登录设置已应用，请重新登录。',oidcActive:'已应用',oidcOff:'已关闭',
 OIDC_CONFIG_INVALID:'请核对所选协议的必填字段、端点同源和公钥格式。本机 HTTP 仅用于单机开发。',OIDC_PROFILE_REVISION_CHANGED:'组织登录配置已变化，请重新打开设置。'
},{
 oidcSettings:'Organization sign-in settings',oidcEnabled:'Enable organization sign-in',oidcAuthorizationEndpoint:'Authorization endpoint',
 oidcTokenEndpoint:'Token endpoint',oidcClient:'Client ID',oidcClientSecret:'Client secret',oidcKeepSecret:'Leave blank to retain the secret',
 oidcSigningId:'Signing key ID',oidcSigningKey:'RSA public key (DER Base64)',oidcBackChannelLogout:'Accept identity provider logout notifications',
 oidcApply:'Apply organization sign-in settings',oidcApplied:'Organization sign-in settings applied. Sign in again.',
 oidcActive:'Applied',oidcOff:'Disabled',OIDC_CONFIG_INVALID:'Check the selected protocol’s required fields, same-origin endpoints and public key format. Use an explicit HTTP origin for standalone development.',
 OIDC_PROFILE_REVISION_CHANGED:'Organization sign-in settings changed. Reopen the settings.'
});
bridge.register({
 sessionSettings:'登录会话设置',sessionSettingsHelp:'这些设置用于下次登录。空闲期限按实际操作计算，最长有效期从登录时开始计算。',
 sessionRemember:'关闭浏览器后保留登录',sessionIdle:'空闲期限（秒）',sessionAbsolute:'最长有效期（秒）',
 sessionSave:'保存登录设置',sessionSaved:'登录设置已保存，对下一次登录生效。',
 sessionRevokeHelp:'撤销所有浏览器会话，包括当前管理员。账号密码和 API 令牌继续有效。',
 sessionRevokeConfirm:'我确认让所有已登录的浏览器重新登录。',sessionRevoke:'撤销全部会话',
 sessionRevoked:'浏览器会话已撤销，请重新登录。',
 SESSION_POLICY_DEPLOYMENT_ONLY:'当前会话模式通过部署配置维护。',
 SESSION_POLICY_CHANGED:'其他管理员已修改登录设置。请刷新设置后重新核对。',
 SESSION_LIMITS_INVALID:'空闲期限须为 30 到 86400 秒，最长有效期须大于等于空闲期限且至多 604800 秒。'
},{
 sessionSettings:'Browser sign-in settings',sessionSettingsHelp:'These settings apply on the next sign-in. The idle limit counts user activity. The absolute lifetime starts at sign-in.',
 sessionRemember:'Keep users signed in after closing the browser',sessionIdle:'Idle limit (seconds)',sessionAbsolute:'Absolute lifetime (seconds)',
 sessionSave:'Save sign-in settings',sessionSaved:'Sign-in settings saved for the next sign-in.',
 sessionRevokeHelp:'Revoke every browser session, including yours. Account passwords and API tokens stay valid.',
 sessionRevokeConfirm:'I confirm that all browsers must sign in again.',sessionRevoke:'Revoke all browser sessions',
 sessionRevoked:'Browser sessions revoked. Sign in again.',
 SESSION_POLICY_DEPLOYMENT_ONLY:'The current session mode uses deployment settings.',
 SESSION_POLICY_CHANGED:'Another administrator changed sign-in settings. Reload settings and review the latest values.',
 SESSION_LIMITS_INVALID:'Set an idle limit between 30 and 86400 seconds and a lifetime between that limit and 604800 seconds.'
});

bridge.register({
 requiredSetting:'（必填）',optionalSetting:'（可选）',
 settingsTabRuntime:'节点运行',settingsTabSession:'登录会话',settingsTabOrganization:'组织登录',
 organizationSettingsHelp:'选择一个身份提供方登录协议。启用后，成员可用已绑定的组织身份登录。',
 sessionRememberHelp:'可选。开启后会话可跨浏览器重启保留，仍受下面两个期限约束。',
 sessionIdleHelp:'30 至 86400 秒，无用户操作达到此期限后退出。',
 sessionAbsoluteHelp:'30 至 604800 秒，从登录时开始计算，须大于等于空闲期限。',
 oidcEnabledHelp:'可选。启用后登录页会提供组织登录。更改组织登录配置会撤销已有会话。',
 oidcIssuerHelp:'填写发现文档的 issuer 原值，包含完整路径。与账号绑定及令牌中的签发方一致。',
 oidcAuthorizationHelp:'填写身份源的授权端点。浏览器会跳转到这个地址。',
 oidcTokenHelp:'填写与签发方同源的令牌端点。控制节点必须能访问它。',
 oidcClientIdHelp:'填写身份源为 RivoMesh 注册的应用 ID。',
 oidcSecretHelp:'首次启用或更换协议、签发方、客户端、令牌端点时必填。沿用原配置时留空保留密钥。',
 oidcSigningIdHelp:'填写身份源公钥的 kid，也可以通过公开 JWKS 导入。',
 oidcPublicKeyHelp:'填写用于验签的 RSA 公钥。支持粘贴 Base64 DER 或从公开 JWKS 导入。',
 oidcLogoutHelp:'可选。标准后端退出需要身份源在 ID Token 中提供 sid，并向退出回调发送签名的 logout_token。RivoMesh 也能识别并核对 MaxKey 在线票据。'
},{
 requiredSetting:'(required)',optionalSetting:'(optional)',
 settingsTabRuntime:'Node runtime',settingsTabSession:'Browser sessions',settingsTabOrganization:'Organization sign-in',
 organizationSettingsHelp:'Choose an identity provider protocol. Once enabled, members can sign in with a linked organization identity.',
 sessionRememberHelp:'Optional. Persistent browser sessions still expire at either limit below.',
 sessionIdleHelp:'30 to 86400 seconds. A session ends after this much time without user activity.',
 sessionAbsoluteHelp:'30 to 604800 seconds from sign-in. Set it at least as high as the idle limit.',
 oidcEnabledHelp:'Optional. Enabling this adds organization sign-in to the login page. Changing the provider revokes existing sessions.',
 oidcIssuerHelp:'Use the exact issuer from discovery, including its path. It must match account bindings and the token issuer.',
 oidcAuthorizationHelp:'Enter the identity provider authorization URL. The browser opens it to sign in.',
 oidcTokenHelp:'Use a token endpoint with the same origin as the issuer. The controller must be able to reach it.',
 oidcClientIdHelp:'Enter the application ID registered for RivoMesh at the identity provider.',
 oidcSecretHelp:'Required when enabling for the first time or changing the protocol, issuer, client or token endpoint. Leave blank to keep the secret for the same configuration.',
 oidcSigningIdHelp:'Enter the signing public key kid or import it from a public JWKS.',
 oidcPublicKeyHelp:'Enter the RSA signing public key in DER Base64 format or import it from a public JWKS.',
 oidcLogoutHelp:'Optional. Standard back-channel logout requires the provider to include sid in ID tokens and send a signed logout_token to the callback. RivoMesh also recognizes and checks MaxKey online tickets.'
});
bridge.register({
 runtimeNode:'配置节点',runtimeNodeHelp:'运行参数仅发布到所选节点。对外地址在「对外访问」中统一配置。',
 runtimeNoNode:'没有可配置的在线节点，请在节点目录检查心跳和权限。',runtimeDiscard:'切换节点将丢弃未发布的修改，继续吗？'
},{
 runtimeNode:'Configure node',runtimeNodeHelp:'Changes apply only to the selected node. Use Public access for the shared address.',
 runtimeNoNode:'No eligible nodes are online. Check heartbeats and permissions in the node registry.',runtimeDiscard:'Discard unpublished changes and switch nodes?'
});
let state=null,generation=0;
bridge.register({
 accessDirect:'允许通过 IP 或 localhost 直接访问',accessDirectHelp:'直连使用根路径和主地址的协议，无需填写备用端口。代理须保留原始 Host。组织登录会跳转到主地址。',
 settingsTabAccess:'对外访问',accessHelp:'一次发布到整个集群。请等各节点保存后逐台重启，并同步更新身份提供方登记的回调地址。',
 accessLocal:'发布后重启服务生效。请同步更新身份提供方登记的回调地址。',
 accessHttp:'我确认允许使用明文 HTTP。登录凭据和会话可能被截获，仅限受信任的开发网络。',
 accessSecure:'使用 HTTPS 时保持开启。仅在明确使用 HTTP 时关闭。',
 accessState:'生效状态',accessDefault:'部署或原节点配置',accessOffline:'节点离线',accessRollout:'各节点生效状态',accessSaved:'已发布。重启后请核对生效状态。',accessHttpSaved:'已保存明文 HTTP 许可',accessUnchanged:'与已保存的设置一致，无需重复发布。',accessHttpMissing:'尚未确认明文 HTTP',accessScheme:'对外地址必须与 Secure Cookie 设置匹配。HTTP 请关闭，HTTPS 请开启。'
},{
 accessDirect:'Allow direct access via IP or localhost',accessDirectHelp:'Direct access uses the root path and the primary scheme on any reachable port. Preserve the original Host at the proxy. Organization sign-in opens the primary address.',
 settingsTabAccess:'Public access',accessHelp:'Publish once for the cluster. Wait for staging, then restart one node at a time. Update the registered identity provider callback.',
 accessLocal:'Restart the service after publishing and update the registered identity provider callback.',
 accessHttp:'Allow plaintext HTTP. Credentials and sessions may be intercepted. Use only on trusted development networks.',
 accessSecure:'Keep enabled for HTTPS. Disable only for HTTP.',
 accessState:'Status',accessDefault:'Deployment or previous node settings',accessOffline:'Offline',accessRollout:'Node rollout',accessSaved:'Published. Check the rollout after restarting.',accessHttpSaved:'Plaintext HTTP permission saved',accessUnchanged:'The saved settings match. No further publication is needed.',accessHttpMissing:'Plaintext HTTP not confirmed',accessScheme:'Match Secure Cookie to the public address. Disable it for HTTP and enable it for HTTPS.'
});
const directInput=$('access-direct');
const originInput=$('node-public-origin'),secureInput=$('node-secure-cookie'),httpInput=$('access-http');
function renderAccess(){
 const access=state?.access;
 $('node-browser-entry').classList.toggle('hidden',!access?.model);
 if(!access?.model)return;
 const {local,busy,model}=access;
 $('access-help').textContent=t(local?'accessLocal':'accessHelp');
 $('node-secure-cookie-help').textContent=t('accessSecure');
 originInput.required=!local||!secureInput.checked||directInput.checked;
 $('node-public-origin-required').textContent=t(originInput.required?'nodeSettingRequired':'nodeSettingOptional');
 $('access-warning').hidden=secureInput.checked;
 httpInput.required=!secureInput.checked;
 originInput.disabled=secureInput.disabled=httpInput.disabled=directInput.disabled=busy;
 $('access-check').disabled=busy||(!secureInput.checked&&!httpInput.checked);
 $('access-publish').disabled=busy||!access.approved;
 const entry=local?model.browserEntry:model.effective;
 $('node-active-browser-entry').textContent=[t('nodeActiveBrowserEntry'),entry.publicOrigin??t('nodeBrowserEntryUnset'),
  'Secure Cookie '+t(entry.secureCookie?'nodeSettingsOn':'nodeSettingsOff'),
  t('accessDirect')+' '+t(entry.allowDirectAccess?'nodeSettingsOn':'nodeSettingsOff')].join(' · ');
 $('node-active-callback').textContent=t('nodeActiveCallback')+' · '+(model.callbackUrl??t('nodeBrowserEntryUnset'));
 $('access-rollout').hidden=!!local;
 const phases={BLOCKED:'nodeSettingsBlocked',DEFAULT:'accessDefault',OFFLINE:'accessOffline',APPLIED:'nodeSettingsApplied',RESTART_REQUIRED:'nodeSettingsStaged',PUBLISHED:'nodeSettingsPublished'};
 $('access-rows').replaceChildren(...(model.nodes||[]).map(node=>{
  const row=document.createElement('tr');
  for(const value of [node.id,node.effective?.publicOrigin??'—',t(phases[node.phase])]){
   const cell=document.createElement('td');cell.textContent=value;row.append(cell);
  }
  return row;
 }));
 const published=local?model.published?.browserEntry:model.published;
 const configured=published??entry;
 $('access-local-phase').textContent=[local&&model.phase?t(phases[model.phase]):null,
  configured.secureCookie?null:t(configured.allowInsecureHttp?'accessHttpSaved':'accessHttpMissing')
 ].filter(Boolean).join(' · ');
}
async function loadAccess(saved=false){
 if(!state||state.access?.busy)return;
 const local=bridge.session().standaloneSettingsNode;
 const access=state.access={busy:true,local,route:local?'/nodes/'+encodeURIComponent(local)+'/settings':'/session/browser-entry'};
 $('access-error').textContent=$('access-local-phase').textContent='';
 $('access-preview').textContent=saved?t('accessSaved'):'';
 renderAccess();
 try{
  const model=await bridge.api(access.route);
  if(state?.access!==access)return;
  const entry=local?model.published?.browserEntry??model.browserEntry:model.published??model.effective;
  originInput.value=entry.publicOrigin??'';
  secureInput.checked=entry.secureCookie;
  directInput.checked=entry.allowDirectAccess===true;
  httpInput.checked=!entry.secureCookie&&entry.allowInsecureHttp===true;
  access.model=model;
 }catch(error){if(state?.access===access)$('access-error').textContent=error.message;}
 finally{if(state?.access===access){access.busy=false;renderAccess();}}
}
originInput.oninput=secureInput.oninput=directInput.oninput=httpInput.oninput=event=>{
 if(!state?.access)return;
 if(event.target!==httpInput)httpInput.checked=false;
 state.access.dirty=true;
 state.access.approved=null;
 $('access-preview').textContent=$('access-error').textContent='';
 renderAccess();
};
async function submitAccess(publish){
 const access=state?.access;
 if(!access?.model||access.busy||publish&&!access.approved||!secureInput.checked&&!httpInput.checked)return;
 const {model,local,route}=access;
 const entry={publicOrigin:originInput.value.trim()||null,secureCookie:secureInput.checked,allowDirectAccess:directInput.checked};
 if(!$('access-form').reportValidity())return;
 if(entry.publicOrigin&&!entry.publicOrigin.startsWith(entry.secureCookie?'https://':'http://')){
  $('access-error').textContent=t('accessScheme');return;
 }
 const localEntry=entry.secureCookie?entry:{...entry,allowInsecureHttp:httpInput.checked};
 const desired=local?{settings:{...(model.published??model.effective),browserEntry:localEntry}}
  :{...entry,allowInsecureHttp:!secureInput.checked&&httpInput.checked};
 const body=JSON.stringify({expectedRevision:model.revision,...desired});
 if(publish&&access.approved.body!==body)return;
 const headers={'Content-Type':'application/json'};
 if(publish)headers['X-Request-ID']=access.approved.requestId;
 else access.approved=null;
 access.busy=true;renderAccess();
 $('access-error').textContent='';
 try{
  const result=await bridge.api(route+(publish?'':'/validate'),{method:publish?'PUT':'POST',headers,body});
  if(state?.access!==access)return;
  if(publish){
   access.busy=false;
   if(local&&!window.RivomeshNodeSettings.dirty())showNode(local);
   await loadAccess(true);
  }else{
   access.approved={body,requestId:bridge.requestId()};
   $('access-preview').textContent=t('nodePreviewCallback')+' · '+(result.callbackUrl??t('nodeBrowserEntryUnset'))+' · '+t('nodeOriginPreviewNotice');
  }
 }catch(error){
  if(state?.access!==access)return;
  if(['NODE_SETTINGS_UNCHANGED','RATIS_SETTINGS_UNCHANGED'].includes(error.code)){
   access.approved=null;
   access.dirty=false;
   $('access-preview').textContent=t('accessUnchanged');
  }else $('access-error').textContent=error.message;
 }finally{if(state?.access===access){access.busy=false;renderAccess();}}
}
$('access-reload').onclick=()=>loadAccess();
$('access-check').onclick=()=>submitAccess(false);
$('access-form').onsubmit=event=>{event.preventDefault();void submitAccess(true);};
const nodePicker=$('runtime-node');
function showNode(id){
 state.node=id;
 window.RivomeshNodeSettings.openInline(id,$('system-settings-runtime'));
}
nodePicker.onchange=()=>{
 if(!state||nodePicker.disabled||!nodePicker.value||nodePicker.value===state.node)return;
 if(window.RivomeshNodeSettings.dirty()&&!window.confirm(t('runtimeDiscard'))){nodePicker.value=state.node;return;}
 showNode(nodePicker.value);
};
async function loadRuntimeNodes(ticket){
 const status=$('runtime-node-status');
 nodePicker.replaceChildren();
 nodePicker.disabled=true;
 status.textContent=t('nodesLoading');
 try{
  let cursor='';
  const seen=new Set(),options=[];
  do{
   const page=await bridge.api('/nodes?limit=20'+(cursor?'&after='+encodeURIComponent(cursor):''));
   if(!current(ticket))return;
   for(const node of page.nodes||[]){
    if(node.state==='HEALTHY'&&(node.runtimeSettings||page.ratisTaskCommands))
     options.push(new Option(node.id,node.id));
   }
   cursor=page.next;
   if(cursor&&seen.has(cursor))throw new Error(t('runtimeNoNode'));
   seen.add(cursor);
  }while(cursor);
  nodePicker.replaceChildren(...options);
  nodePicker.disabled=!options.length;
  status.textContent=options.length?'':t('runtimeNoNode');
  if(options.length)showNode(nodePicker.value);
 }catch(error){if(current(ticket))status.textContent=error.message;}
}
const canOpen=()=>bridge.can('ACCOUNT_ADMIN')||bridge.can('SESSION_POLICY_MANAGE')||bridge.can('SESSION_REVOKE_ALL');
function current(ticket){return state?.ticket===ticket&&canOpen();}
function close(){
 generation++;state=null;renderAccess();$('access-form').reset();$('access-rows').replaceChildren();
 $('accounts-sessions-form').reset();$('accounts-sessions-revoke').reset();
 $('accounts-sessions-result').textContent='';$('system-settings-error').textContent='';
 $('accounts-oidc-form').reset();$('accounts-oidc-jwks').open=false;
 for(const id of ['accounts-oidc-status','accounts-oidc-routes','accounts-oidc-error','accounts-oidc-jwks-result'])
  $(id).textContent='';
 window.RivomeshNodeSettings?.closeInline();
}
function render(){
 document.querySelectorAll('#system-settings-view [data-accounts-i18n]').forEach(e=>e.textContent=t(e.dataset.accountsI18n));
 $('system-settings-view').querySelector('[role=tablist]').setAttribute('aria-label',t('systemSettingsTitle'));
 const available=availableTabs();
 for(const tab of settingsTabs){
  tab.hidden=!available.includes(tab);
  tab.classList.toggle('hidden',tab.hidden);
 }
 if(!state)return;
 renderAccess();
 if(available.length&&!available.some(tab=>tab.getAttribute('aria-selected')==='true'))selectTab(available[0]);
 const revocation=state.revocation,busy=state.busy;
 for(const id of ['system-settings-reload','system-settings-organization-reload'])
  $(id).disabled=busy||state.sessionSettingsBusy||state.providerLoading;
 $('system-settings-error').classList.toggle('hidden',!$('system-settings-error').textContent);
 const policy=state.sessionPolicy;
 $('accounts-sessions').classList.toggle('hidden',!policy&&!revocation);
 $('accounts-session-effective').classList.toggle('hidden',!policy);
 $('accounts-sessions-form').classList.toggle('hidden',!policy);
 $('settings-panel-session').querySelector('[data-accounts-i18n=sessionSettingsHelp]').classList.toggle('hidden',!policy);
 $('accounts-sessions-fields').disabled=busy||state.sessionSettingsBusy||!policy?.editable;
 $('accounts-sessions-save').disabled=$('accounts-sessions-fields').disabled;
 $('accounts-sessions-revoke').classList.toggle('hidden',revocation?.editable!==true);
 $('accounts-sessions-revoke').querySelector('button').disabled=busy||state.sessionSettingsBusy;
 $('accounts-oidc').classList.toggle('hidden',state.page?.oidcConfiguration!==true);
 const oidcEligibility=$('accounts-oidc-eligibility');
 oidcEligibility.classList.toggle('hidden',!state.page||state.page.oidcConfiguration===true);
 const blockers=(state.page?.oidcConfigurationBlockers||[]).map(code=>t('oidcBlocked_'+code));
 oidcEligibility.textContent=[state.page?.oidcDeploymentEnabled?t('oidcDeploymentEnabled'):'',
  blockers.length?t('oidcMissingRequirements')+' · '+blockers.join(' / '):t('oidcEligibility')].filter(Boolean).join(' ');
 if(policy){
  const seconds=new Intl.NumberFormat(document.documentElement.lang,{style:'unit',unit:'second'});
  $('accounts-session-effective').textContent=[t('sessionEffective'),t(policy.rememberBrowser?'sessionRememberOn':'sessionRememberOff'),
   t('sessionIdle')+' · '+seconds.format(policy.idleSeconds),t('sessionAbsolute')+' · '+seconds.format(policy.absoluteSeconds)].join(' / ');
 }
 if(state.provider){$('accounts-oidc-status').textContent=t(state.provider.enabled?'oidcActive':'oidcOff');providerInputs();}

 $('system-settings-cluster').hidden=Boolean(bridge.session()?.standaloneSettingsNode);
}
async function load(refreshProvider=false){
 if(!state||state.busy||state.sessionSettingsBusy||state.providerLoading)return;
 const ticket=state.ticket;
 state.busy=true;render();
 try{
  if(!bridge.can('ACCOUNT_ADMIN')){
   const [policy,revocation]=await Promise.all([
    bridge.can('SESSION_POLICY_MANAGE')?bridge.api('/session/settings'):null,
    bridge.can('SESSION_REVOKE_ALL')?bridge.api('/session/revocation'):null
   ]);
   if(current(ticket)){
    state.page=null;state.revocation=revocation;populateSessionSettings(policy);
    $('system-settings-error').textContent='';
   }
   return;
  }
  const page=await bridge.api('/accounts');
  if(!current(ticket))return;
  state.page=page;state.revocation={editable:page.mode==='MANAGED',revision:page.revision};
  populateSessionSettings(page.browserSessionPolicy);
  $('system-settings-error').textContent='';
  if(page.oidcConfiguration===true&&(refreshProvider||!state.provider))void loadProvider();
 }catch(error){if(current(ticket))$('system-settings-error').textContent=error.message;}
 finally{if(current(ticket)){state.busy=false;render();}}
}
function open(){
 if(!canOpen()||state)return;
 state={ticket:++generation,page:null,busy:false};
 selectTab(availableTabs()[0]);
 const local=bridge.can('ACCOUNT_ADMIN')&&bridge.session()?.standaloneSettingsNode;
 if(local)window.RivomeshNodeSettings?.openInline(local,$('system-settings-runtime'));
 else if(bridge.can('ACCOUNT_ADMIN'))void loadRuntimeNodes(state.ticket);
 void load();
}
const settingsTabs=[...document.querySelectorAll('[data-settings-tab]')];
function availableTabs(){return settingsTabs.filter(tab=>bridge.can('ACCOUNT_ADMIN')
 ?tab.dataset.settingsTab!=='access'||bridge.session()?.standaloneSettingsNode||bridge.session()?.clusterBrowserEntry
 :tab.dataset.settingsTab==='session');}
function selectTab(selected){
 if(!availableTabs().includes(selected))return;
 if(selected.dataset.settingsTab==='access'&&!state?.access?.dirty)void loadAccess();
 for(const tab of settingsTabs){
  const active=tab===selected;
  tab.setAttribute('aria-selected',String(active));
  tab.tabIndex=active?0:-1;
  $(tab.getAttribute('aria-controls')).hidden=!active;
 }
}
for(const tab of settingsTabs){
 tab.onclick=()=>selectTab(tab);
 tab.onkeydown=event=>{
  const available=availableTabs(),index=available.indexOf(tab);
  if(index<0)return;
  const next={ArrowLeft:(index+available.length-1)%available.length,
   ArrowRight:(index+1)%available.length,Home:0,End:available.length-1}[event.key];
  if(next===undefined)return;
  event.preventDefault();selectTab(available[next]);available[next].focus();
 };
}
$('system-settings-reload').onclick=()=>load();
$('system-settings-organization-reload').onclick=()=>load(true);
$('system-settings-open-nodes').onclick=()=>$('nodes-nav').click();
function populateSessionSettings(policy){
 state.sessionPolicy=policy||null;
 if(!policy)return;
 const fields=$('accounts-sessions-form').elements;
 fields.rememberBrowser.checked=policy.rememberBrowser;
 fields.idleSeconds.value=policy.idleSeconds;
 fields.absoluteSeconds.value=policy.absoluteSeconds;
}
$('accounts-sessions-form').onsubmit=async event=>{
 event.preventDefault();
 const policy=state?.sessionPolicy;
 if(!policy?.editable||state.sessionSettingsBusy)return;
 const ticket=state.ticket,fields=event.currentTarget.elements,output=$('accounts-sessions-result');
 const body={expectedRevision:policy.revision,rememberBrowser:fields.rememberBrowser.checked,
  idleSeconds:fields.idleSeconds.valueAsNumber,absoluteSeconds:fields.absoluteSeconds.valueAsNumber};
 state.sessionSettingsBusy=true;output.textContent='';render();
 try{
  const saved=await bridge.api('/session/settings',{method:'PUT',headers:{'Content-Type':'application/json',
   'X-Request-ID':bridge.requestId()},body:JSON.stringify(body)});
  if(current(ticket)){populateSessionSettings(saved);output.textContent=t('sessionSaved');}
 }catch(error){if(current(ticket))output.textContent=error.message;}
 finally{if(current(ticket)){state.sessionSettingsBusy=false;render();}}
};
$('accounts-sessions-revoke').onsubmit=async event=>{
 event.preventDefault();
 if(!state?.revocation?.editable||state.sessionSettingsBusy||!event.currentTarget.elements.confirm.checked)return;
 const ticket=state.ticket,output=$('accounts-sessions-result');
 state.sessionSettingsBusy=true;output.textContent='';render();
 try{
  const endpoint=bridge.can('ACCOUNT_ADMIN')?'/accounts/revoke-sessions':'/session/revocation';
  await bridge.api(endpoint,{method:'POST',headers:{'Content-Type':'application/json',
   'X-Request-ID':bridge.requestId()},body:JSON.stringify({expectedRevision:state.revocation.revision})});
  if(current(ticket)){bridge.notify(t('sessionRevoked'));await bridge.refresh();}
 }catch(error){if(current(ticket))output.textContent=error.message;}
 finally{if(current(ticket)){state.sessionSettingsBusy=false;render();}}
};
bridge.register({
 oidcImportJwks:'从 JWKS 导入公钥',oidcJwksHelp:'粘贴可信身份源的公开 JWKS。有多个 RSA 签名公钥时，请先填写密钥 ID。',
 oidcJwksDocument:'公开 JWKS JSON',oidcJwksImport:'填入验签公钥',
 oidcJwksImported:'已填入公钥和密钥 ID。核对后应用设置。',
 oidcJwksInvalid:'请检查 JWKS JSON、密钥 ID 和 RSA 签名公钥。仅接受公开的 RS256 密钥。',
 oidcJwksSelectId:'有多个可用密钥。请填写要导入的密钥 ID。',
 oidcJwksUnavailable:'当前浏览器环境不支持导入，请手动填写公钥。'
},{
 oidcImportJwks:'Import a public key from JWKS',oidcJwksHelp:'Paste the public JWKS from your trusted identity provider. Enter the key ID first if it lists several RSA signing keys.',
 oidcJwksDocument:'Public JWKS JSON',oidcJwksImport:'Fill in the signing key',
 oidcJwksImported:'Signing key and key ID filled in. Review and apply the settings.',
 oidcJwksInvalid:'Check the JWKS JSON, key ID and RSA signing key. Use a public RS256 key.',
 oidcJwksSelectId:'Several keys match. Enter the key ID to import.',
 oidcJwksUnavailable:'Key import is unavailable in this browser environment. Enter the public key manually.'
});
bridge.register({
 organizationProtocol:'登录协议',organizationCallback:'登录回调地址',organizationLogoutCallback:'后端退出回调地址',
 organizationCallbackGet:'各协议共用此地址，当前协议通过 GET 回调。',
 organizationCallbackPost:'各协议共用此地址，当前协议通过 POST 回调。',
 organizationOidcUserInfoHelp:'可选。同一身份提供方的 OIDC UserInfo 地址。仅采信与 ID Token 的 sub 一致的个人资料。',organizationUserInfo:'用户信息端点',organizationUserInfoHelp:'填写 MaxKey 的 /sign/api/oauth/v20/me 地址。控制节点必须能访问。账号绑定使用返回的 userId。',
 organizationIssuerHelp:'OIDC、JWT 和签名 TokenBased 填令牌中的 iss。SAML 填 MaxKey 断言的 Issuer，须与登录端点同源。OAuth 2.0 和 CAS 填身份源的基准 URL。账号绑定使用同一个值。',
 organizationCasValidate:'服务票据校验端点',organizationCasValidateHelp:'填写 MaxKey CAS 3.0 的 /sign/authz/cas/p3/serviceValidate 地址。控制节点以登录回调地址校验票据。',
 organizationSamlClient:'SP Entity ID',organizationSamlClientHelp:'填写在 MaxKey 注册的服务提供方实体 URL。它也必须是断言中的 Audience。',
 organizationSamlKeyHelp:'粘贴签署 SAML 断言的 IdP RSA 公钥，格式为 DER Base64。',
 organizationJwtClient:'应用 ID（aud）',organizationJwtClientHelp:'填写凭据中 aud 的应用 ID，区分大小写。',
 organizationOidcHelp:'在 MaxKey 启用授权码、PKCE S256 和 RS256。账号绑定使用 id_token 的 sub。',
 organizationOauthHelp:'在 MaxKey 启用授权码、PKCE S256 和 read 作用域。使用 /me 返回的 userId 绑定账号。',
 organizationCasHelp:'在 MaxKey 注册下方回调地址作为 CAS service。账号绑定使用校验响应的 cas:user。',
 organizationSamlHelp:'填写应用专属的 SP 发起登录地址。启用 HTTP-Redirect 请求和 HTTP-POST 回调，用 RSA-SHA256 签署断言。账号绑定使用 NameID。',
 organizationJwtHelp:'注册下方回调地址，POST 字段名设为 jwt，签名选 RS256，关闭令牌加密，有效期最多 300 秒。账号绑定使用 sub。',
 organizationTokenHelp:'支持 RS256 签名 token。MaxKey 原生 TokenBased 应用使用 POST，由同源 OIDC 客户端确认用户和票据，账号绑定使用 MaxKey userId。',
 organizationEnroll:'首次登录时创建账号',
 organizationEnrollHelp:'验证身份后为首次登录的用户创建组织账号。新账号没有角色和权限，由管理员在「账号与授权」中分配。',
 organizationMaxKeyAuthorization:'用于确认身份的 OIDC 授权端点',
 organizationMaxKeyAuthorizationHelp:'MaxKey 原生 TokenBased 应用需填写此项。注册一个同源 OIDC 客户端，启用授权码、PKCE 和 openid profile 作用域，填写该客户端的授权端点。RS256 签名 token 可留空。',
 organizationMaxKeyTicket:'MaxKey 在线票据验证端点',
 organizationMaxKeyUserInfo:'MaxKey 用户信息端点',
 organizationMaxKeyUserInfoHelp:'使用 MaxKey 标准授权和令牌地址时可留空。自定义 MaxKey 路由须填写返回普通 JSON 的 UserInfo 地址，sub 应与 ID Token 一致。',
 organizationMaxKeyTicketHelp:'使用 MaxKey 标准授权和令牌地址时可留空。自定义 MaxKey 路由须填写在线票据验证地址，控制节点须能访问。',
 organizationMaxKeyTokenKey:'TokenBased 应用 AES 密钥',
 organizationMaxKeyTokenKeyHelp:'填写 MaxKey 专用 TokenBased 应用中配置的 16 位 AES 密钥。留空时沿用同一应用已保存的密钥。',
 organizationFormHelp:'在 MaxKey 把表单提交地址设为下方回调地址，字段名设为 username 和 password。使用普通 RivoMesh 账号的本地凭据，管理员账号不可用。'
},{
 organizationProtocol:'Sign-in protocol',organizationCallback:'Sign-in callback URL',organizationLogoutCallback:'Back-channel logout URL',
 organizationCallbackGet:'All protocols use this address. This protocol calls back using GET.',
 organizationCallbackPost:'All protocols use this address. This protocol calls back using POST.',
 organizationOidcUserInfoHelp:'Optional. Use the OIDC UserInfo endpoint from the same provider. Profile claims are used when its sub matches the ID token.',organizationUserInfo:'User information endpoint',organizationUserInfoHelp:'Enter the MaxKey /sign/api/oauth/v20/me URL. The controller must be able to reach it. Bind accounts using the returned userId.',
 organizationIssuerHelp:'For OIDC, JWT and signed TokenBased, enter the token iss. For SAML, enter the assertion Issuer. It must share the sign-in endpoint origin. For OAuth 2.0 and CAS, enter the provider base URL. Use the same value for account bindings.',
 organizationCasValidate:'Service ticket validation endpoint',organizationCasValidateHelp:'Enter the MaxKey CAS 3.0 /sign/authz/cas/p3/serviceValidate URL. The controller validates tickets against the sign-in callback.',
 organizationSamlClient:'SP Entity ID',organizationSamlClientHelp:'Enter the service provider entity URL registered with MaxKey. It must also match the assertion Audience.',
 organizationSamlKeyHelp:'Paste the IdP RSA public key used to sign the SAML assertion, in DER Base64 format.',
 organizationJwtClient:'Application ID (aud)',organizationJwtClientHelp:'Enter the case-sensitive application ID in the credential aud.',
 organizationOidcHelp:'Enable authorization code, PKCE S256 and RS256 in MaxKey. Bind accounts using the id_token sub.',
 organizationOauthHelp:'Enable authorization code, PKCE S256 and the read scope. Bind accounts using the userId returned by /me.',
 organizationCasHelp:'Register the callback below as the CAS service. Bind accounts using the validated cas:user.',
 organizationSamlHelp:'Enter the application-specific SP-initiated sign-in URL. Use HTTP-Redirect for the request and HTTP-POST for the callback. Sign the assertion with RSA-SHA256 and bind its NameID.',
 organizationJwtHelp:'Register the callback below, use the POST field jwt, select RS256, disable token encryption and set a lifetime of at most 300 seconds. Bind the sub.',
 organizationTokenHelp:'RS256 signed tokens are supported. A native MaxKey TokenBased application uses POST with a same-origin OIDC client to confirm the user and ticket. Bind the MaxKey userId.',
 organizationEnroll:'Create an account on first sign-in',
 organizationEnrollHelp:'After verifying their identity, create an organization account for a new user. The account starts with no roles or permissions. Assign access in Accounts and authorization.',
 organizationMaxKeyAuthorization:'OIDC authorization endpoint for confirmation',
 organizationMaxKeyAuthorizationHelp:'For native MaxKey TokenBased, register a same-origin OIDC client with authorization code, PKCE and openid profile scopes, and enter its authorization endpoint. Leave blank for RS256 signed tokens.',
 organizationMaxKeyTicket:'MaxKey online ticket validation endpoint',
 organizationMaxKeyUserInfo:'MaxKey UserInfo endpoint',
 organizationMaxKeyUserInfoHelp:'Leave blank for standard MaxKey authorization and token URLs. For custom MaxKey routes, enter the UserInfo URL returning normal JSON. Its sub must match the ID token.',
 organizationMaxKeyTicketHelp:'Leave blank for standard MaxKey authorization and token URLs. For custom MaxKey routes, enter the online ticket validation URL, reachable from the controller.',
 organizationMaxKeyTokenKey:'TokenBased application AES key',
 organizationMaxKeyTokenKeyHelp:'Enter the 16-character AES key for the dedicated MaxKey TokenBased application. Leave blank to retain the key saved for this application.',
 organizationFormHelp:'Set the form action to the callback below and the field names to username and password. Use local credentials for a non-administrator RivoMesh account.'
});

const protocols={
 OIDC:{fields:['tokenEndpoint','clientId','clientSecret','keyId','rsaPublicKey'],help:'organizationOidcHelp'},
 OAUTH2:{fields:['tokenEndpoint','userInfoEndpoint','clientId','clientSecret'],help:'organizationOauthHelp'},
 CAS:{fields:['tokenEndpoint'],help:'organizationCasHelp'},
 SAML:{fields:['clientId','rsaPublicKey'],help:'organizationSamlHelp'},
 JWT:{fields:['clientId','keyId','rsaPublicKey'],help:'organizationJwtHelp'},
 TOKEN_BASED:{fields:['clientId','keyId','rsaPublicKey'],help:'organizationTokenHelp'},
 FORM_BASED:{fields:[],help:'organizationFormHelp'}
};
const commonProviderFields=['issuer','authorizationEndpoint'];
const maxKeyFields=['maxKeyAuthorizationEndpoint','maxKeyTicketEndpoint','maxKeyTokenKey'];
const optionalProviderEndpoints=new Set(['userInfoEndpoint','maxKeyAuthorizationEndpoint','maxKeyTicketEndpoint']);
const providerFields=[...new Set([...commonProviderFields,...Object.values(protocols).flatMap(protocol=>protocol.fields),...maxKeyFields])];
$('accounts-oidc-jwks-import').onclick=async()=>{
 if(!state?.provider||state.providerLoading)return;
 const ticket=state.ticket,fields=$('accounts-oidc-form').elements;
 const input=$('accounts-oidc-jwks-input'),result=$('accounts-oidc-jwks-result');
 const source=input.value,id=fields.keyId.value.trim(),previousKey=fields.rsaPublicKey.value;
 if(!crypto.subtle){result.textContent=t('oidcJwksUnavailable');return;}
 try{
  const jwks=JSON.parse(source);
  if(!Array.isArray(jwks?.keys)||jwks.keys.length>64||source.length>49152
     ||jwks.keys.some(key=>key&&['d','p','q','dp','dq','qi','oth','k'].some(field=>Object.hasOwn(key,field))))
   throw new Error();
  const matches=jwks.keys.filter(key=>key?.kty==='RSA'&&(!key.alg||key.alg==='RS256')
   &&(!key.use||key.use==='sig')&&(!key.key_ops||Array.isArray(key.key_ops)&&key.key_ops.includes('verify'))
   &&typeof key.kid==='string'&&/^[A-Za-z0-9._~-]{1,128}$/.test(key.kid)
   &&(!id||key.kid===id));
  if(matches.length>1&&!id){result.textContent=t('oidcJwksSelectId');return;}
  if(matches.length!==1)throw new Error();
  const {kid,n,e}=matches[0];
  const imported=await crypto.subtle.importKey('jwk',{kty:'RSA',n,e},
   {name:'RSASSA-PKCS1-v1_5',hash:'SHA-256'},true,['verify']);
  if(imported.algorithm.modulusLength<2048||imported.algorithm.modulusLength>4096)throw new Error();
  const encoded=await crypto.subtle.exportKey('spki',imported);
  if(!current(ticket)||!fields.enabled.checked||state.providerLoading||input.value!==source
     ||fields.keyId.disabled||fields.keyId.value.trim()!==id||fields.rsaPublicKey.value!==previousKey)return;
  fields.keyId.value=kid;
  fields.rsaPublicKey.value=btoa(String.fromCharCode(...new Uint8Array(encoded)));
  input.value='';
  result.textContent=t('oidcJwksImported');
 }catch{
  if(current(ticket)&&input.value===source)result.textContent=t('oidcJwksInvalid');
 }
};
function providerInputs(){
 const fields=$('accounts-oidc-form').elements,mode=fields.protocol.value;
 const enabled=fields.enabled.checked;
 const nativeToken=mode==='TOKEN_BASED'&&Boolean(fields.maxKeyAuthorizationEndpoint.value.trim());
 const ticketEndpoints=mode==='OIDC'||nativeToken;
 const visible=new Set([...commonProviderFields,...protocols[mode].fields]);
 if(mode==='TOKEN_BASED')visible.add('maxKeyAuthorizationEndpoint');
 if(ticketEndpoints){visible.add('userInfoEndpoint');visible.add('maxKeyTicketEndpoint');}
 if(nativeToken)for(const field of ['tokenEndpoint','clientSecret','maxKeyTokenKey'])visible.add(field);
 for(const field of providerFields){
  fields[field].disabled=!enabled||!visible.has(field);
  fields[field].closest('label').classList.toggle('hidden',!visible.has(field));
 }
 const retainSecret=state?.provider?.secretConfigured&&(state.provider.protocol||'OIDC')===mode
  &&['issuer','clientId','tokenEndpoint'].every(field=>fields[field].value.trim()===state.provider[field]);
 fields.clientSecret.required=!retainSecret;
 fields.clientSecret.placeholder=retainSecret?t('oidcKeepSecret'):'';
 $('organization-secret-required').textContent=t(retainSecret?'optionalSetting':'requiredSetting');
 const retainKey=state?.provider?.maxKeyTokenKeyConfigured&&state.provider.protocol===mode
  &&['issuer','clientId','authorizationEndpoint','maxKeyAuthorizationEndpoint'].every(field=>fields[field].value.trim()===state.provider[field]);
 fields.maxKeyTokenKey.required=nativeToken&&!retainKey;
 fields.maxKeyTokenKey.placeholder=retainKey?t('oidcKeepSecret'):'';
 $('organization-maxkey-key-required').textContent=t(retainKey?'optionalSetting':'requiredSetting');
 const authorization=fields[nativeToken?'maxKeyAuthorizationEndpoint':'authorizationEndpoint'].value.trim();
 const standardRoutes=authorization.endsWith('/authz/oauth/v20/authorize')
  &&fields.tokenEndpoint.value.trim()===authorization.slice(0,-'/authorize'.length)+'/token';
 const needsTicketEndpoints=ticketEndpoints&&!standardRoutes
  &&(nativeToken||Boolean(fields.maxKeyTicketEndpoint.value.trim()));
 fields.userInfoEndpoint.required=mode==='OAUTH2'||needsTicketEndpoints;
 fields.maxKeyTicketEndpoint.required=needsTicketEndpoints;
 for(const field of ['userInfoEndpoint','maxKeyTicketEndpoint'])
  $(`organization-${field}-required`).textContent=t(fields[field].required?'requiredSetting':'optionalSetting');
 const maxKeyUserInfo=nativeToken||Boolean(fields.maxKeyTicketEndpoint.value.trim())||standardRoutes;
 fields.userInfoEndpoint.closest('label').querySelector('span').textContent=t(maxKeyUserInfo?'organizationMaxKeyUserInfo':'organizationUserInfo');
 $('setting-help-userInfoEndpoint').textContent=maxKeyUserInfo
  ?t('organizationMaxKeyUserInfoHelp'):t(mode==='OIDC'?'organizationOidcUserInfoHelp':'organizationUserInfoHelp');
 $('setting-help-protocol').textContent=t(protocols[mode].help);
 $('organization-callback-help').textContent=t(['SAML','JWT','TOKEN_BASED','FORM_BASED'].includes(mode)?'organizationCallbackPost':'organizationCallbackGet');
 $('setting-help-issuer').textContent=t('organizationIssuerHelp');
 fields.tokenEndpoint.closest('label').querySelector('span').textContent=t(mode==='CAS'?'organizationCasValidate':'oidcTokenEndpoint');
 $('setting-help-tokenEndpoint').textContent=t(mode==='CAS'?'organizationCasValidateHelp':'oidcTokenHelp');
 const signedToken=mode==='JWT'||mode==='TOKEN_BASED'&&!nativeToken;
 fields.clientId.closest('label').querySelector('span').textContent=t(mode==='SAML'?'organizationSamlClient':signedToken?'organizationJwtClient':'oidcClient');
 $('setting-help-clientId').textContent=t(mode==='SAML'?'organizationSamlClientHelp':signedToken?'organizationJwtClientHelp':'oidcClientIdHelp');
 $('setting-help-rsaPublicKey').textContent=t(mode==='SAML'?'organizationSamlKeyHelp':'oidcPublicKeyHelp');
 const logout=fields.backChannelLogout;
 const canLogout=mode==='OIDC'&&state?.provider?.supportsBackChannelLogout!==false;
 logout.disabled=!enabled||!canLogout;
 logout.closest('label').classList.toggle('hidden',!canLogout);
 $('organization-logout-route').classList.toggle('hidden',!enabled||!canLogout||!state?.provider?.backChannelLogoutUrl);
 $('organization-logout-route').querySelector('code').textContent=state?.provider?.backChannelLogoutUrl||'';
 const jwks=visible.has('keyId');
 $('accounts-oidc-jwks').classList.toggle('hidden',!jwks);
 $('accounts-oidc-jwks-import').disabled=!enabled||!jwks;
 const canEnroll=enabled&&mode!=='FORM_BASED';
 fields.enrollOnFirstSignIn.disabled=!canEnroll;
 fields.enrollOnFirstSignIn.closest('label').classList.toggle('hidden',!canEnroll);
 $('accounts-oidc-provider').classList.toggle('hidden',!enabled);
}
async function loadProvider(){
 if(state?.page?.oidcConfiguration!==true||state.providerLoading)return;
 $('accounts-oidc-jwks').open=false;
 $('accounts-oidc-jwks-input').value='';$('accounts-oidc-jwks-result').textContent='';
 const ticket=state.ticket;
 state.providerLoading=true;state.provider=null;$('accounts-oidc-fields').disabled=true;
 try{
  const profile=await bridge.api('/oidc/settings');
  if(!current(ticket))return;
  state.provider=profile;state.providerRequest=null;
  const fields=$('accounts-oidc-form').elements;
  fields.enabled.checked=profile.enabled;fields.backChannelLogout.checked=profile.backChannelLogout===true;
  fields.protocol.value=Object.hasOwn(protocols,profile.protocol)?profile.protocol:'OIDC';
  fields.enrollOnFirstSignIn.checked=profile.enrollOnFirstSignIn===true;
  for(const field of providerFields)fields[field].value=['clientSecret','maxKeyTokenKey'].includes(field)?'':profile[field]||'';
  $('accounts-oidc-routes').textContent=profile.callbackUrl||'';
  $('accounts-oidc-error').textContent='';providerInputs();render();
 }catch(error){if(current(ticket))$('accounts-oidc-error').textContent=error.message;}
 finally{if(current(ticket)){state.providerLoading=false;$('accounts-oidc-fields').disabled=!state.provider;render();}}
}
const organizationFields=$('accounts-oidc-form').elements;
organizationFields.enabled.onchange=providerInputs;
organizationFields.protocol.onchange=providerInputs;
for(const field of ['issuer','clientId','tokenEndpoint','authorizationEndpoint',...optionalProviderEndpoints])organizationFields[field].oninput=providerInputs;
$('accounts-oidc-form').onsubmit=async event=>{
 event.preventDefault();
 if(!state?.provider||state.providerLoading)return;
 const ticket=state.ticket,fields=event.currentTarget.elements;
 const payload={enabled:fields.enabled.checked,expectedRevision:state.provider.revision};
 if(payload.enabled){
  const mode=fields.protocol.value;
  if(mode!=='OIDC')payload.protocol=mode;
  for(const field of providerFields){
   if(fields[field].disabled)continue;
   if(['clientSecret','maxKeyTokenKey'].includes(field)){
    if(fields[field].value)payload[field]=fields[field].value;
   }else if(!optionalProviderEndpoints.has(field)||fields[field].value.trim())payload[field]=fields[field].value.trim();
  }
  if(!fields.enrollOnFirstSignIn.disabled&&fields.enrollOnFirstSignIn.checked)payload.enrollOnFirstSignIn=true;
  payload.backChannelLogout=mode==='OIDC'&&!fields.backChannelLogout.disabled&&fields.backChannelLogout.checked;
 }
 const body=JSON.stringify(payload);
 if(state.providerRequest?.body!==body)state.providerRequest={body,id:bridge.requestId()};
 state.providerLoading=true;$('accounts-oidc-fields').disabled=true;
 try{
  const profile=await bridge.api('/oidc/settings',{method:'PUT',
   headers:{'Content-Type':'application/json','X-Request-ID':state.providerRequest.id},body});
  if(!current(ticket))return;
  state.provider=profile;state.providerRequest=null;fields.clientSecret.value='';fields.maxKeyTokenKey.value='';
  bridge.notify(t('oidcApplied'));await bridge.refresh();
 }catch(error){if(current(ticket))$('accounts-oidc-error').textContent=error.message;}
 finally{if(current(ticket)){state.providerLoading=false;$('accounts-oidc-fields').disabled=false;render();}}
};

window.RivomeshSystemSettings={open,close,render};render();
})();
