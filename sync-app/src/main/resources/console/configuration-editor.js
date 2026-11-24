(()=>{
'use strict';
const bridge=window.RivomeshConfiguration;if(!bridge)return;
const {api,can,t,explain,notify,refresh,requestId}=bridge,$=id=>document.getElementById(id),dialog=$('configuration-dialog');
bridge.register({configuration:'配置和历史',configurationHelp:'已保存的凭据不会显示。先停止任务，预览变化后保存，再检查连接并显式启动或恢复。',configurationHistory:'已提交版本',previewConfiguration:'预览变化',saveConfiguration:'保存新版本',restoreConfiguration:'恢复为此版本',previewRestore:'查看恢复差异',moreVersions:'更多版本',reloadConfiguration:'放弃修改并重读',advancedConfiguration:'高级 JSON 配置',advancedConfigurationHelp:'保留凭据引用即可沿用原值。映射和日志位置等语义变化需要迁移；你本次输入的新凭据在高级配置中可见。',configurationSource:'源连接',configurationTarget:'目标连接',configurationUsername:'用户名',configurationPassword:'密码',configurationToken:'访问令牌',keepCredential:'保留当前值',replaceCredential:'替换',clearCredential:'清空',configurationChunk:'全量分块行数',configurationPoll:'增量轮询间隔（毫秒）',configurationRetry:'重试间隔（毫秒）',configurationReady:'此任务已停止或暂停，可保存配置；原同步断点保留。',configurationRunning:'可以查看和准备修改；保存前请先停止本地任务或完成暂停。',configurationSaved:'配置已提交。检查连接后再显式启动或恢复。',configurationRatisQueued:'配置变更正在等待所属节点应用。可在节点目录查询命令回执。',configurationRestoreSelected:'将恢复版本：',configurationNoChanges:'配置内容没有变化。',configurationNoHistory:'此任务尚无托管版本；首次保存会保留当前配置作为基线。',configurationChanges:'变化路径：',configurationCanApply:'可保留当前断点应用。',configurationMigration:'这些变化需要迁移计划，不能直接覆盖当前任务。',configurationJsonInvalid:'高级配置必须是合法的 JSON 对象。',configurationHistoryFailed:'版本历史暂不可读，可重读后重试。',CREATE:'创建',EDIT_CONFIG:'修改配置',RESTORE_CONFIG:'恢复配置',IMPORT_BASELINE:'导入原配置基线',CONFIG_UPDATED:'配置已更新',CONFIG_STOP_REQUIRED:'本地 Worker 仍在运行，请先停止或完成暂停。',TASK_BUSY:'控制器正在处理该任务，请稍后重试。',CONFIG_MIGRATION_REQUIRED:'同步身份或日志位置改变，需要迁移计划，原断点未重置。',CONFIG_TASK_ID_CHANGED:'当前任务ID不能直接更改，请建立独立迁移任务。',CONFIG_SECRET_REFERENCE_CHANGED:'凭据引用已失效或移位，请重新读取配置。',CONFIG_HISTORY_CHANGED:'版本历史或控制器会话已改变，请重新读取历史。',CONFIG_VERSION_CORRUPT:'已提交的配置版本损坏，请恢复正确的版本备份；任务不会回退到旧文件。',CONFIG_PROJECTION_PENDING:'配置已提交，任务文件投影等待修复；请检查持久目录空间与权限。',WORKER_STOP_UNCONFIRMED:'旧 Worker 尚未确认停止，配置更新和接管仍被阻止。'},
{configuration:'Configuration & history',configurationHelp:'Saved credentials remain hidden. Stop the task, preview changes, save, then check connections and explicitly start or resume.',configurationHistory:'Committed revisions',previewConfiguration:'Preview changes',saveConfiguration:'Save new revision',restoreConfiguration:'Restore this revision',previewRestore:'Review restore changes',moreVersions:'More revisions',reloadConfiguration:'Discard changes and reload',advancedConfiguration:'Advanced JSON configuration',advancedConfigurationHelp:'Keep credential references to retain current values. Mapping/journal identity changes require migration. Newly entered credentials are visible in advanced configuration.',configurationSource:'Source connection',configurationTarget:'Target connection',configurationUsername:'Username',configurationPassword:'Password',configurationToken:'Access token',keepCredential:'Keep current value',replaceCredential:'Replace',clearCredential:'Clear',configurationChunk:'Snapshot chunk rows',configurationPoll:'CDC poll interval (ms)',configurationRetry:'Retry delay (ms)',configurationReady:'Task stopped/paused. Changes can retain the current checkpoints.',configurationRunning:'You may inspect and prepare changes. Stop the local worker or complete pause before saving.',configurationSaved:'Configuration committed. Check connections, then explicitly start or resume.',configurationRatisQueued:'Configuration change is waiting for the owner. Check the command receipt in the node registry.',configurationRestoreSelected:'Restore revision: ',configurationNoChanges:'No configuration changes.',configurationNoHistory:'No managed revisions yet. The first save preserves the loaded configuration as a baseline.',configurationChanges:'Changed paths: ',configurationCanApply:'Can apply while retaining checkpoints.',configurationMigration:'These changes need a migration plan; the current task cannot be overwritten.',configurationJsonInvalid:'Advanced configuration must be a valid JSON object.',configurationHistoryFailed:'History is temporarily unavailable. Reload to retry.',CREATE:'Created',EDIT_CONFIG:'Edited configuration',RESTORE_CONFIG:'Restored configuration',IMPORT_BASELINE:'Imported baseline',CONFIG_UPDATED:'Configuration updated',CONFIG_STOP_REQUIRED:'The local worker is still running. Stop it or complete pause first.',TASK_BUSY:'The controller is processing this task. Retry shortly.',CONFIG_MIGRATION_REQUIRED:'Synchronization identity or journal location changed. A migration plan is required; checkpoints were not reset.',CONFIG_TASK_ID_CHANGED:'Task IDs cannot be changed in place. Create a separate migration task.',CONFIG_SECRET_REFERENCE_CHANGED:'Credential references expired or moved. Reload the configuration.',CONFIG_HISTORY_CHANGED:'History or the controller session changed. Reload history.',CONFIG_VERSION_CORRUPT:'The committed revision is damaged. Restore the correct backup; the task will not fall back to an older file.',CONFIG_PROJECTION_PENDING:'Configuration committed; file projections need repair. Check persistent storage space and permissions.',WORKER_STOP_UNCONFIRMED:'The previous worker has not confirmed stopping. Configuration updates/takeover remain blocked.'});
let state=null,generation=0;
const element=(tag,value,cls)=>{const node=document.createElement(tag);if(value!=null)node.textContent=value;if(cls)node.className=cls;return node;},clone=value=>value===undefined?undefined:JSON.parse(JSON.stringify(value));
function get(root,path){return path.reduce((value,key)=>value==null?undefined:value[key],root);}
function put(root,path,value){let node=root;for(const key of path.slice(0,-1)){if(node[key]==null||typeof node[key]!=='object')node[key]={};node=node[key];}if(value===undefined)delete node[path.at(-1)];else node[path.at(-1)]=value;}
bridge.register(
 {configurationImportFile:'导入任务 YAML 或 JSON',configurationImportPreview:'预检导入文件',
  configurationImportSelected:'待发布的文件',configurationImportInvalid:'请选择有效的任务配置文件（最大 512 KiB）。'},
 {configurationImportFile:'Import a task YAML or JSON file',configurationImportPreview:'Validate imported file',
  configurationImportSelected:'File to publish',configurationImportInvalid:'Choose a valid task configuration file (up to 512 KiB).'});
bridge.register({
  configurationExport:'导出 V1 YAML',configurationExportHelp:'导出当前已保存的配置。导入前在执行节点配置文件中的环境变量引用。',
  CONFIG_EXPORT_INLINE_CREDENTIALS:'此配置包含内嵌凭据。请将凭据移到专用密码或令牌字段后再导出。',
  CONFIG_EXPORT_TOO_LARGE:'导出的 YAML 超过导入大小限制。',
  CONFIG_EXPORT_INVALID:'服务端未返回有效的任务 YAML。'
},{
  configurationExport:'Export V1 YAML',configurationExportHelp:'Export the saved configuration. Set the environment variables from the file on the execution node before importing.',
  CONFIG_EXPORT_INLINE_CREDENTIALS:'This configuration contains inline credentials. Move them to dedicated password or token fields before exporting.',
  CONFIG_EXPORT_TOO_LARGE:'The exported YAML exceeds the import size limit.',
  CONFIG_EXPORT_INVALID:'The server did not return valid task YAML.'
});
function downloadFile(name,content,type){
 const url=URL.createObjectURL(new Blob([content],{type})),download=element('a');
 download.href=url;download.download=name;document.body.append(download);download.click();
 download.remove();setTimeout(()=>URL.revokeObjectURL(url),1000);
}
$('configuration-export').onclick=async()=>{
 if(!state?.document||state.saving||!can('TASK_CONFIG'))return;
 const g=state.generation,id=state.id;
 state.saving=true;refreshState();
 try{
  const exported=await api('/tasks/'+encodeURIComponent(id)+'/configuration/export');
  if(!current(g))return;
  if(typeof exported?.yaml!=='string'||!exported.yaml.trim())throw new Error(t('CONFIG_EXPORT_INVALID'));
  downloadFile(id+'-v1.yml',exported.yaml,'application/yaml');
 }catch(error){if(current(g))$('configuration-error').textContent=error.message;}
 finally{if(current(g)){state.saving=false;refreshState();}}
};
const current=g=>state&&state.generation===g;
function currentTask(){return state&&(state.task.ratisCatalog?state.task:bridge.task(state.id)||state.task);}
bridge.register(
 {configurationBackup:'加密配置备份',configurationBackupHelp:'使用独立的 32 字节 Base64 备份密钥。请分别保管密钥和备份文件。备份包含任务配置和已有凭据引用。',
  configurationBackupKey:'备份密钥',configurationBackupFile:'选择加密备份',configurationBackupExport:'下载加密备份',configurationBackupCheck:'预览导入',configurationBackupSelected:'从加密备份恢复配置',
  CONFIG_BACKUP_KEY_INVALID:'请输入合法的 32 字节 Base64 备份密钥。',CONFIG_BACKUP_INVALID:'备份格式无效，或备份属于其他任务。',
  CONFIG_BACKUP_AUTHENTICATION_FAILED:'无法验证备份，请检查密钥和文件。',CONFIG_BACKUP_REQUEST_INVALID:'请提供当前任务版本与完整的备份参数。',
  CONFIG_BACKUP_TOO_LARGE:'加密备份超过大小限制。'},
 {configurationBackup:'Encrypted configuration backup',configurationBackupHelp:'Use a separate Base64-encoded 32-byte backup key. Keep the key and backup in separate locations. The archive includes task configuration and existing credential references.',
  configurationBackupKey:'Backup key',configurationBackupFile:'Choose encrypted backup',configurationBackupExport:'Download encrypted backup',configurationBackupCheck:'Preview import',configurationBackupSelected:'Restore configuration from encrypted backup',
  CONFIG_BACKUP_KEY_INVALID:'Enter a valid Base64-encoded 32-byte backup key.',CONFIG_BACKUP_INVALID:'The archive format or task ID is invalid.',
  CONFIG_BACKUP_AUTHENTICATION_FAILED:'The archive could not be authenticated. Check the key and the file.',CONFIG_BACKUP_REQUEST_INVALID:'Supply the current task revision and complete backup inputs.',
  CONFIG_BACKUP_TOO_LARGE:'The encrypted archive exceeds the size limit.'});
function stopped(){const task=currentTask();return task&&!task.operations?.some(op=>op.status==='PENDING')&&['STOPPED','PAUSED'].includes(task.desired)&&['STOPPED','PAUSED'].includes(task.workerState);}
function refreshState(){if(!state)return;$('configuration-controls').disabled=state.saving||!state.document;$('configuration-state').textContent=t(stopped()?'configurationReady':'configurationRunning');$('configuration-save').disabled=!can('TASK_CONFIG')||!stopped()||!state.validated||state.migration||state.saving;$('configuration-check').disabled=state.saving||!state.document;$('configuration-reload').disabled=state.saving;}
function dirty(){if(!state)return;state.serial=(state.serial||0)+1;state.validated=false;state.restore=null;state.backup=null;state.imported=null;state.request=null;$('configuration-error').textContent='';$('configuration-preview').replaceChildren();$('configuration-preview').classList.add('hidden');$('configuration-save').textContent=t('saveConfiguration');refreshState();}
function synchronize(){if(!state)return;$('configuration-document').value=JSON.stringify(state.document,null,2);dirty();}
function caption(key){const span=element('span',t(key));span.dataset.configI18n=key;return span;}
function textField(root,label,path){const original=get(state.base,path),box=element('label'),input=document.createElement('input');box.append(caption(label),input);input.value=typeof original==='string'?original:'';input.dataset.configurationPath=path.join('.');input.autocomplete='off';input.oninput=()=>{if(!state||state.saving)return;put(state.document,path,input.value);synchronize();};root.append(box);}
function secretField(root,label,path){const original=clone(get(state.base,path)),box=element('label'),select=document.createElement('select'),input=document.createElement('input');box.append(caption(label));for(const[value,key]of [['KEEP','keepCredential'],['REPLACE','replaceCredential'],['CLEAR','clearCredential']]){const option=element('option',t(key));option.value=value;option.dataset.configI18n=key;select.append(option);}select.dataset.configurationPath=path.join('.');input.type='password';input.autocomplete='new-password';input.disabled=true;input.dataset.configurationSecret=path.join('.');const update=()=>{if(!state||state.saving)return;input.disabled=select.value!=='REPLACE';if(select.value!=='REPLACE')input.value='';put(state.document,path,select.value==='KEEP'?clone(original):select.value==='CLEAR'?null:input.value);synchronize();};select.onchange=update;input.oninput=update;box.append(select,input);root.append(box);}
function fields(){const root=$('configuration-fields');root.replaceChildren();if(!state)return;const source=element('h3');source.append(caption('configurationSource'));root.append(source);textField(root,'configurationUsername',['source','username']);secretField(root,'configurationPassword',['source','password']);const targets=Array.isArray(state.base.targets)?state.base.targets:[state.base.target];targets.forEach((target,index)=>{if(!target)return;const title=element('h3');title.dataset.configurationTarget=String(target.id||target.type||index+1);title.textContent=t('configurationTarget')+' · '+title.dataset.configurationTarget;root.append(title);const path=Array.isArray(state.base.targets)?['targets',index]:['target'];textField(root,'configurationUsername',[...path,'username']);secretField(root,'configurationPassword',[...path,'password']);if(target.messaging&&('token'in target.messaging||['NATS_JETSTREAM','PULSAR'].includes(target.product)))secretField(root,'configurationToken',[...path,'messaging','token']);});
 for(const[name,label,fallback,min,max]of [['chunkSize','configurationChunk',1000,1,state.base.formatVersion===1?10000:100000],['pollIntervalMillis','configurationPoll',state.base.formatVersion===1?200:1000,10,600000],['retryDelayMillis','configurationRetry',state.base.formatVersion===1?2000:5000,10,600000]]){const original=state.base[name],box=element('label'),input=document.createElement('input');box.append(caption(label),input);input.type='number';input.min=min;input.max=max;input.value=original??fallback;input.dataset.configurationNumber=name;input.oninput=()=>{if(!state||state.saving)return;put(state.document,[name],original===undefined&&input.value===String(fallback)?undefined:Number(input.value));synchronize();};root.append(box);}}
function showPreview(result){const root=$('configuration-preview');root.replaceChildren();root.classList.remove('hidden');if(state.restore)root.append(element('strong',t('configurationRestoreSelected')+state.restore.version));if(state.backup)root.append(element('strong',t('configurationBackupSelected')));if(state.imported)root.append(element('strong',t('configurationImportSelected')+' · '+state.imported.name));root.append(element('p',t(result.migrationRequired?'configurationMigration':'configurationCanApply')));const paths=result.changedPaths||[];if(!paths.length)root.append(element('p',t('configurationNoChanges')));else{root.append(element('strong',t('configurationChanges')));const list=element('ul');for(const path of paths)list.append(element('li',path));root.append(list);}state.migration=Boolean(result.migrationRequired);state.validated=true;state.request=requestId();$('configuration-save').textContent=t(state.restore||state.backup?'restoreConfiguration':'saveConfiguration');refreshState();}
function renderHistory(items,append){const root=$('configuration-history');if(!append)root.replaceChildren();if(!items.length&&!root.children.length)root.append(element('p',t('configurationNoHistory'),'subtle'));for(const version of items){const row=element('article',null,'configuration-version'),description=element('p',t(version.action)+' · '+(version.createdAt?new Date(version.createdAt).toLocaleString():'')+(version.actorId?' · '+version.actorId:'')),id=element('code',version.version),button=element('button',t('previewRestore'));button.type='button';button.dataset.configI18n='previewRestore';button.onclick=async()=>{if(!state||state.saving)return;const g=state.generation,serial=state.serial||0;try{const result=await api('/tasks/'+encodeURIComponent(state.id)+'/configuration/restore/validate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({reference:version.reference,expectedRevision:state.revision})});if(!current(g)||(state.serial||0)!==serial)return;state.restore=version;state.backup=null;state.imported=null;showPreview(result);}catch(error){if(current(g))$('configuration-error').textContent=error.message;}};if(version.active)row.append(element('strong',t('configurationActive'),'badge good'));if(version.desired)row.append(element('span',t('configurationDesired'),'badge'));row.append(description,id,button);root.append(row);}}
async function history(append=false){if(!state)return;const g=state.generation,cursor=append?state.cursor:null;try{const data=await api('/tasks/'+encodeURIComponent(state.id)+'/configuration/history'+(cursor?'?cursor='+encodeURIComponent(cursor):''));if(!current(g))return;state.cursor=data.nextCursor;renderHistory(data.versions||[],append);$('configuration-more').classList.toggle('hidden',!state.cursor);}catch(error){if(current(g))$('configuration-history').textContent=t('configurationHistoryFailed')+' '+error.message;}}
function clear(){state=null;generation++;$('configuration-backup-key').value='';$('configuration-backup-file').value='';$('configuration-import-file').value='';$('configuration-backup').open=false;$('configuration-document').value='';$('configuration-fields').replaceChildren();$('configuration-history').replaceChildren();$('configuration-preview').replaceChildren();$('configuration-error').textContent='';$('configuration-more').classList.add('hidden');$('configuration-preview').classList.add('hidden');$('configuration-controls').disabled=false;}
function close(){clear();dialog.close();}
async function open(task){if(!can('TASK_CONFIG'))return;clear();const g=++generation;state={id:task.id,task,generation:g,saving:false,validated:false};$('configuration-title').textContent=t('configuration')+' · '+task.id;bridge.showManagedDialog(dialog);translate();try{const data=await api('/tasks/'+encodeURIComponent(task.id)+'/configuration');if(!current(g))return;state.revision=data.revision;state.base=clone(data.config);state.document=clone(data.config);fields();$('configuration-document').value=JSON.stringify(state.document,null,2);refreshState();await history();}catch(error){if(current(g))$('configuration-error').textContent=error.message;}}
function translate(){dialog.querySelectorAll('[data-config-i18n]').forEach(node=>node.textContent=t(node.dataset.configI18n));dialog.querySelectorAll('[data-configuration-target]').forEach(node=>node.textContent=t('configurationTarget')+' · '+node.dataset.configurationTarget);if(state)$('configuration-title').textContent=t('configuration')+' · '+state.id;$('configuration-save').textContent=t(state?.restore||state?.backup?'restoreConfiguration':'saveConfiguration');refreshState();}
$('configuration-close').onclick=close;dialog.addEventListener('cancel',clear);$('configuration-reload').onclick=()=>{const task=currentTask();if(task)open(task);};$('configuration-more').onclick=()=>history(true);
$('configuration-document').addEventListener('input',()=>{if(!state||state.saving)return;dirty();try{const value=JSON.parse($('configuration-document').value);if(!value||typeof value!=='object'||Array.isArray(value))throw new Error();state.document=value;state.base=clone(value);fields();}catch(error){$('configuration-error').textContent=t('configurationJsonInvalid');$('configuration-fields').querySelectorAll('input,select').forEach(input=>input.disabled=true);}});
$('configuration-check').onclick=async()=>{if(!state?.document||state.saving)return;const g=state.generation,serial=state.serial||0;try{const value=JSON.parse($('configuration-document').value);if(!value||typeof value!=='object'||Array.isArray(value))throw new Error(t('configurationJsonInvalid'));const result=await api('/tasks/'+encodeURIComponent(state.id)+'/configuration/validate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({config:value,expectedRevision:state.revision})});if(!current(g)||(state.serial||0)!==serial)return;state.document=value;state.restore=null;state.backup=null;state.imported=null;showPreview(result);}catch(error){if(current(g))$('configuration-error').textContent=error.message;}};
$('configuration-import-file').onchange=()=>{if(state?.imported)dirty();};
$('configuration-import-preview').onclick=async()=>{
 if(!state?.document||state.saving||!can('TASK_CONFIG'))return;
 const g=state.generation,id=state.id;
 dirty();state.saving=true;refreshState();
 try{
  const file=$('configuration-import-file').files[0];
  if(!file||file.size>512*1024)throw new Error(t('configurationImportInvalid'));
  const yaml=await file.text();
  if(!current(g))return;
  const body={yaml,expectedRevision:state.revision};
  const result=await api('/tasks/'+encodeURIComponent(id)+'/configuration/validate',{
   method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
  if(!current(g))return;
  state.imported={body,name:file.name};
  showPreview(result);
 }catch(error){if(current(g))$('configuration-error').textContent=error.message;}
 finally{if(current(g)){state.saving=false;refreshState();}}
};
function backupKey(){
 const key=$('configuration-backup-key').value.trim();
 if(!/^[A-Za-z0-9+/]{43}=$/.test(key))throw new Error(t('CONFIG_BACKUP_KEY_INVALID'));
 return key;
}
$('configuration-backup-key').oninput=()=>{if(state?.backup)dirty();};
$('configuration-backup-file').onchange=()=>{if(state?.backup)dirty();};
$('configuration-backup-export').onclick=async()=>{
 if(!state?.revision||state.saving||!can('TASK_CONFIG'))return;
 const g=state.generation,id=state.id;
 state.saving=true;refreshState();
 try{
  const archive=await api('/tasks/'+encodeURIComponent(id)+'/configuration/backup',{
   method:'POST',headers:{'Content-Type':'application/json'},
   body:JSON.stringify({backupKey:backupKey(),expectedRevision:state.revision})});
  if(!current(g))return;
  if(archive?.type!=='RIVOMESH_TASK_CONFIGURATION'||archive.formatVersion!==1||archive.taskId!==id||!archive.encryptedYaml?.startsWith('v1.'))
   throw new Error(t('CONFIG_BACKUP_INVALID'));
  downloadFile(id+'.rivomesh-backup.json',JSON.stringify(archive,null,2),'application/json');
  $('configuration-backup-key').value='';
 }catch(error){if(current(g))$('configuration-error').textContent=error.message;}
 finally{if(current(g)){state.saving=false;refreshState();}}
};
$('configuration-backup-check').onclick=async()=>{
 if(!state?.revision||state.saving||!can('TASK_CONFIG'))return;
 const g=state.generation;
 dirty();state.saving=true;refreshState();
 try{
  const file=$('configuration-backup-file').files[0],key=backupKey();
  if(!file)throw new Error(t('CONFIG_BACKUP_INVALID'));
  if(file.size>768*1024)throw new Error(t('CONFIG_BACKUP_TOO_LARGE'));
  let archive;
  try{archive=JSON.parse(await file.text());}catch(error){throw new Error(t('CONFIG_BACKUP_INVALID'));}
  if(!current(g))return;
  const input={archive,backupKey:key,expectedRevision:state.revision};
  const result=await api('/tasks/'+encodeURIComponent(state.id)+'/configuration/backup/validate',{
   method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(input)});
  if(!current(g))return;
  state.backup=input;showPreview(result);
  $('configuration-backup-key').value='';
 }catch(error){if(current(g))$('configuration-error').textContent=error.message;}
 finally{if(current(g)){state.saving=false;refreshState();}}
};
$('configuration-form').onsubmit=async event=>{
 event.preventDefault();
 if(!state?.validated||state.migration||!stopped()||state.saving)return;
 const g=state.generation,model=state;
 state.saving=true;refreshState();
 try{
  const route='/tasks/'+encodeURIComponent(model.id)+'/configuration';
  const options={headers:{'Content-Type':'application/json','X-Request-ID':model.request}};
  const result=model.backup
   ?await api(route+'/backup',{...options,method:'PUT',body:JSON.stringify(model.backup)})
   :model.restore
    ?await api(route+'/restore',{...options,method:'POST',body:JSON.stringify({reference:model.restore.reference,expectedRevision:model.revision})})
    :await api(route,{...options,method:'PUT',body:JSON.stringify(model.imported?.body??{config:model.document,expectedRevision:model.revision})});
  if(!current(g))return;
  if(result.requestId&&result.phase&&!['QUEUED','ACCEPTED','SUCCEEDED'].includes(result.phase))throw new Error(explain(result.code));
  let outcome='configurationSaved';
  if(result.phase==='QUEUED'||result.phase==='ACCEPTED')outcome='configurationRatisQueued';
  else if(result.configurationPending)outcome='configurationAccepted';
  else if(result.configurationProjectionPending)outcome='CONFIG_PROJECTION_PENDING';
  close();notify(t(outcome));await refresh();
 }catch(error){if(current(g))$('configuration-error').textContent=error.message;}
 finally{if(current(g)){model.saving=false;refreshState();}}
};
window.RivomeshEditor={open,close,translate,refreshState};translate();bridge.render();
})();
