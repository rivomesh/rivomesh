(()=>{
'use strict';
const bridge=window.RivomeshConfiguration,$=id=>document.getElementById(id),t=key=>bridge.t(key);
const dialog=$('node-settings-dialog'),fields=$('node-settings-fields');
const limits={maxTasks:[1,200],maxRunningTasks:[1,200],workerHeapMiB:[64,65536],controlThreads:[1,32],
 pollMillis:[100,Number.MAX_SAFE_INTEGER],validationRetentionMinimumDays:[0,3650],auditMaxEvents:[1000,10000000],
 autoStart:null,validationArchiveReclaim:null};
let selected=null,ticket=0,model=null,approved=null,pending=false,timer=null;
let credentialTicket=0,credentialBusy=false,credentialResult=null;
let deploymentTicket=0,deploymentBusy=false,deploymentApproval=null;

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

const status={APPLIED:'nodeSettingsApplied',RESTART_REQUIRED:'nodeSettingsStaged',PUBLISHED:'nodeSettingsPublished'};
const route=()=>'/nodes/'+encodeURIComponent(selected)+'/settings';
function render(){
 if(!selected)return;
 $('node-settings-title').textContent=t('nodeSettingsTitle')+' · '+selected;
 const phase=model?.active?t(status[model.phase]??'nodeSettingsDefault'):t('nodeSettingsWaiting');
 $('node-settings-phase').textContent=[phase,model?.revision,model?.operation,model?.problem?bridge.explain(model.problem):''].filter(Boolean).join(' · ');
 $('node-settings-check').disabled=pending||!model?.active;
 $('node-settings-publish').disabled=pending||!approved;
 for(const control of fields.querySelectorAll('input'))control.disabled=pending||!model?.active
  ||control.name==='validationArchiveReclaim'&&!model.validationArchiveConfigured;
 for(const label of fields.querySelectorAll('[data-setting-label]'))label.textContent=t(label.dataset.settingLabel);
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
 const values=model.published??model.effective;
 for(const [name,bounds]of Object.entries(limits)){
  const label=document.createElement('label'),caption=document.createElement('span'),input=document.createElement('input');
  caption.dataset.settingLabel=name;input.name=name;
  if(bounds){input.type='number';input.min=bounds[0];input.max=bounds[1];input.required=true;input.value=values[name];}
  else{input.type='checkbox';input.checked=values[name]===true;}
  input.oninput=()=>{approved=null;$('node-settings-preview').textContent='';render();};
  label.append(caption,input);fields.append(label);
 }
}
function close(){
 ticket++;selected=null;model=null;approved=null;pending=false;clearTimeout(timer);
 fields.replaceChildren();$('node-settings-preview').textContent='';$('node-settings-error').textContent='';
 credentialTicket++;credentialBusy=false;credentialResult=null;$('node-credentials-form').reset();
 $('node-credentials').open=false;$('node-credentials-error').textContent='';
 $('node-credentials-active').replaceChildren();$('node-credentials-result').replaceChildren();
 deploymentTicket++;deploymentBusy=false;deploymentApproval=null;$('node-deployment-form').reset();
 $('node-deployment-review').textContent='';$('node-deployment-error').textContent='';$('node-deployment').open=false;
 if(dialog.open)dialog.close();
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
function open(node){
 if(!bridge.can('ACCOUNT_ADMIN'))return;
 close();selected=node;bridge.showManagedDialog(dialog);load();
}
async function review(){
 if(!model?.active||pending||!$('node-settings-form').reportValidity())return;
 const settings={};
 for(const [name,bounds]of Object.entries(limits)){
  const input=fields.querySelector('[name='+name+']');
  settings[name]=bounds?Number(input.value):input.checked;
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
  $('node-settings-preview').textContent=[reviewed,retention].filter(Boolean).join(' ');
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
window.RivomeshNodeSettings={open,close,render};
})();
