(()=>{
'use strict';
const bridge=window.RivomeshConfiguration;
const $=id=>document.getElementById(id);
const t=key=>bridge.t(key);
const root=$('node-recovery');
const exportButton=$('node-recovery-export'),previewButton=$('node-recovery-preview');
let backupSummary=null,offlineTask=null,request=0,busy=false;

bridge.register({
 nodeRecoveryTitle:'节点备份与恢复',nodeRecoverySteps:'查看恢复步骤',nodeRecoveryId:'要备份的节点',
 nodeRecoveryKey:'独立备份密钥（32 字节 Base64）',nodeRecoveryArchive:'加密的节点备份',
 nodeRecoveryExport:'下载节点备份',nodeRecoveryPreview:'核对备份',
 nodeRecoveryVolumeHelp:'恢复本地日志需要节点原控制卷的备份及任务配置卷。先核对下方的卷标识，再在停机节点用 restore-ratis-node-config 还原配置。',
 nodeRecoveryHandoffHelp:'原卷彻底丢失时，可从仍可用的外部日志评估受控接管。任务若只有本地日志且无备份，需要核对源与目标后重新初始化。',
 nodeRecoveryOffline:'节点不可用，请先核对任务日志与备份',nodeRecoveryDownloaded:'已下载加密备份',
 nodeRecoveryCluster:'集群',nodeRecoveryVolume:'原控制卷标识',nodeRecoveryIndex:'导出时的 Raft 应用索引',
 nodeRecoveryCaptured:'归档时间',nodeRecoveryCertificates:'证书文件数',nodeRecoverySecrets:'已归档的 Worker 密钥引用',
 RATIS_RECOVERY_BUNDLE_AUTHENTICATION_FAILED:'无法解密备份。请检查独立备份密钥与归档文件。',
 RATIS_RECOVERY_REQUEST_INVALID:'请选择节点或归档，并填写有效的独立备份密钥。',
 RATIS_RECOVERY_BACKUP_KEY_REUSED:'请生成独立的 32 字节备份密钥。',
 RATIS_RECOVERY_NODE_UNAVAILABLE:'该节点当前无有效租约。请从之前保存的备份恢复。',
 RATIS_RECOVERY_BUNDLE_INVALID:'节点备份的格式或内容无效。',
 RATIS_RECOVERY_BUNDLE_LIMIT:'节点配置超过了此备份接口的容量上限。'
},{
 nodeRecoveryTitle:'Node backup and recovery',nodeRecoverySteps:'View recovery steps',nodeRecoveryId:'Node to back up',
 nodeRecoveryKey:'Independent backup key (32 bytes, Base64)',nodeRecoveryArchive:'Encrypted node archive',
 nodeRecoveryExport:'Download node backup',nodeRecoveryPreview:'Verify backup',
 nodeRecoveryVolumeHelp:'Restoring a local journal needs a backup of the original controller volume and the task configuration volume. Verify the volume identity below, then recover the configuration on a stopped node with restore-ratis-node-config.',
 nodeRecoveryHandoffHelp:'If the volume is permanently lost, assess a controlled handoff using an available external journal. A local-only journal without a backup requires source and destination review before reinitializing.',
 nodeRecoveryOffline:'Node unavailable. Review the task journal and available backups',nodeRecoveryDownloaded:'Encrypted backup downloaded',
 nodeRecoveryCluster:'Cluster',nodeRecoveryVolume:'Original controller volume identity',nodeRecoveryIndex:'Raft applied index at export',
 nodeRecoveryCaptured:'Archive time',nodeRecoveryCertificates:'Certificate files',nodeRecoverySecrets:'Archived Worker secret references',
 RATIS_RECOVERY_BUNDLE_AUTHENTICATION_FAILED:'Backup decryption failed. Check the independent backup key and archive.',
 RATIS_RECOVERY_REQUEST_INVALID:'Choose a node or archive and enter a valid independent backup key.',
 RATIS_RECOVERY_BACKUP_KEY_REUSED:'Generate an independent 32-byte backup key.',
 RATIS_RECOVERY_NODE_UNAVAILABLE:'The node has no active lease. Recover from an earlier backup.',
 RATIS_RECOVERY_BUNDLE_INVALID:'The node backup has an invalid format or content.',
 RATIS_RECOVERY_BUNDLE_LIMIT:'The node configuration exceeds this backup endpoint’s size limit.'
});

function showSummary(){
 const result=$('node-recovery-summary');
 result.replaceChildren();
 if(!backupSummary)return;
 const fields={nodeId:'nodeRecoveryId',clusterId:'nodeRecoveryCluster',volumeOwner:'nodeRecoveryVolume',
  appliedIndex:'nodeRecoveryIndex',capturedAt:'nodeRecoveryCaptured',certificateFiles:'nodeRecoveryCertificates',
  workerSecretNames:'nodeRecoverySecrets'};
 for(const [field,label] of Object.entries(fields)){
  const term=document.createElement('dt'),value=document.createElement('dd');
  term.textContent=t(label);
  value.textContent=Array.isArray(backupSummary[field])?backupSummary[field].join(', '):backupSummary[field]??'';
  result.append(term,value);
 }
}

function render(page){
 root.classList.toggle('hidden',!bridge.can('ACCOUNT_ADMIN')||!page?.ratisTaskCommands);
 const list=$('node-recovery-live');list.replaceChildren();
 for(const node of page?.nodes??[]){
  if(node.state!=='HEALTHY')continue;
  const option=document.createElement('option');option.value=node.id;list.append(option);
 }
 $('node-recovery-owner').textContent=offlineTask?[offlineTask.id,offlineTask.ownerNodeId,t('nodeRecoveryOffline')].join(' · '):'';
 exportButton.disabled=busy;previewButton.disabled=busy;
 showSummary();
}

function reset(){
 request++;busy=false;backupSummary=null;offlineTask=null;root.open=false;
 for(const id of ['node-recovery-id','node-recovery-key','node-recovery-file'])$(id).value='';
 for(const id of ['node-recovery-owner','node-recovery-error','node-recovery-status'])$(id).textContent='';
 showSummary();
}

function open(task){
 offlineTask=task;root.open=true;$('node-recovery-id').value=task.ownerNodeId;
 $('node-recovery-owner').textContent=[task.id,task.ownerNodeId,t('nodeRecoveryOffline')].join(' · ');
 root.querySelector('summary').focus();
}

async function recovery(preview){
 if(busy||root.classList.contains('hidden'))return;
 const current=++request,key=$('node-recovery-key').value.trim(),node=$('node-recovery-id').value.trim();
 const status=$('node-recovery-status'),error=$('node-recovery-error');
 $('node-recovery-key').value='';
 error.textContent='';status.textContent='';backupSummary=null;showSummary();
 try{
  if(!/^[A-Za-z0-9+/]{43}=$/.test(key)||!preview&&!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(node)) {
   throw new Error(t('RATIS_RECOVERY_REQUEST_INVALID'));
  }
  busy=true;exportButton.disabled=previewButton.disabled=true;
  let body= {nodeId:node,backupKey:key};
  if(preview){
   const file=$('node-recovery-file').files[0];
   if(!file||file.size>170*1024)throw new Error(t('RATIS_RECOVERY_BUNDLE_INVALID'));
   try{body={bundle:JSON.parse(await file.text()),backupKey:key};}
   catch{throw new Error(t('RATIS_RECOVERY_BUNDLE_INVALID'));}
   if(current!==request)return;
  }
  const result=await bridge.api('/nodes/recovery-backup'+(preview?'/preview':''),{method:'POST',
   headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
  if(current!==request)return;
  if(preview){backupSummary=result;showSummary();}
  else{
   if(result.nodeId!==node||typeof result.encryptedProfile!=='string')throw new Error(t('RATIS_RECOVERY_BUNDLE_INVALID'));
   const url=URL.createObjectURL(new Blob([JSON.stringify(result)],{type:'application/json'}));
   const link=document.createElement('a');link.href=url;link.download=node+'.rivomesh-node-recovery.json';
   document.body.append(link);link.click();link.remove();setTimeout(()=>URL.revokeObjectURL(url),1000);
   status.textContent=t('nodeRecoveryDownloaded');
  }
 }catch(failure){if(current===request)error.textContent=failure.message;}
 finally{if(current===request){busy=false;exportButton.disabled=previewButton.disabled=false;}}
}

exportButton.onclick=()=>recovery(false);
previewButton.onclick=()=>recovery(true);
window.RivomeshNodeRecovery={render,reset,open};
})();
