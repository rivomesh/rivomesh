(()=>{
'use strict';
const bridge=window.RivomeshConfiguration;
if(!bridge)return;
const {api,can,t,requestId,layoutDialog,showManagedDialog}=bridge;
bridge.register({
 connectionBatch:'批量应用凭据修订',connectionBatchHelp:'选择已绑定此连接的任务。先检查全部所选任务，再逐个保存。每批最多 20 个任务。',
 connectionBatchScope:'请先停止任务或完成暂停。各任务分别保存，保存后需检查连接并手动启动或恢复。',
 connectionBatchTask:'任务 ID',connectionBatchAdd:'加入列表',connectionBatchPreview:'检查所选任务',
 connectionBatchApply:'应用已检查的修订',connectionBatchCheck:'核对保存结果',connectionBatchClose:'关闭',
 connectionBatchLimit:'请选择 1 至 20 个任务，并填写有效的任务 ID。',connectionBatchStale:'任务或所选连接的修订已变化。请重新打开并检查。',
 connectionBatchStop:'请先停止任务或完成暂停。',connectionBatchMissing:'此任务未绑定该连接。',
 connectionBatchMigration:'此变化涉及连接地址、产品或同步配置。请通过单个任务的配置页处理。',
 connectionBatchBusy:'任务节点正在处理命令，请等待回执。',connectionBatchReady:'检查通过',
 connectionBatchAlready:'已采用该修订',connectionBatchApplied:'已保存并核对绑定',connectionBatchQueued:'已受理，等待节点应用',
 connectionBatchPending:'正在核对',connectionBatchConflict:'冲突或检查未通过',connectionBatchUnknown:'结果待核对',
 connectionBatchNotSent:'尚未提交',connectionBatchRevision:'连接修订',connectionBatchPinned:'原已绑定修订',
 connectionBatchPrepared:'所选任务已全部检查。请确认后保存。',connectionBatchBlocked:'本批检查未通过。请处理提示后重新检查。',
 connectionBatchCheckHelp:'核对会读取绑定和已有命令回执。',connectionBatchReviewAgain:'重新检查后才能提交未应用的任务。'
},{
 connectionBatch:'Apply credential revision to tasks',connectionBatchHelp:'Select tasks already using this connection. Check every selected task before saving them individually. Select up to 20 tasks per batch.',
 connectionBatchScope:'Stop or fully pause the tasks first. Save each task individually, then check its connections and start or resume it explicitly.',
 connectionBatchTask:'Task ID',connectionBatchAdd:'Add to list',connectionBatchPreview:'Check selected tasks',
 connectionBatchApply:'Apply reviewed revision',connectionBatchCheck:'Check save results',connectionBatchClose:'Close',
 connectionBatchLimit:'Select 1 to 20 tasks and use valid task IDs.',connectionBatchStale:'A task or connection revision changed. Reopen the dialog and review it again.',
 connectionBatchStop:'Stop or fully pause the task first.',connectionBatchMissing:'This task does not use this connection.',
 connectionBatchMigration:'This change affects a connection address, product or sync configuration. Review it in the individual task editor.',
 connectionBatchBusy:'The task owner is processing a command. Wait for its receipt.',connectionBatchReady:'Check passed',
 connectionBatchAlready:'Already uses this revision',connectionBatchApplied:'Saved and confirmed',connectionBatchQueued:'Accepted, waiting for the owner',
 connectionBatchPending:'Checking',connectionBatchConflict:'Conflict or check failed',connectionBatchUnknown:'Result awaiting confirmation',
 connectionBatchNotSent:'Awaiting submission',connectionBatchRevision:'Connection revision',connectionBatchPinned:'Previously pinned revisions',
 connectionBatchPrepared:'All selected tasks passed their checks. Confirm to save.',connectionBatchBlocked:'Resolve the issues shown and check the batch again.',
 connectionBatchCheckHelp:'Checking results reads the bindings and existing command receipts.',connectionBatchReviewAgain:'Review again before submitting any tasks still awaiting a revision.'
});

const LIMIT=20;
const validId=value=>typeof value==='string'&&/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/.test(value);
const taskPath=id=>'/tasks/'+encodeURIComponent(id);
const connectionPath=id=>'/connections/'+encodeURIComponent(id);
const configPath=id=>taskPath(id)+'/configuration';
const receiptPath=(id,request)=>taskPath(id)+'/control-commands/'+encodeURIComponent(request);
const pending=phase=>['QUEUED','ACCEPTED','PENDING','DISPATCHED'].includes(phase);
function available(){
 const session=bridge.session?.();
 return can('ACCOUNT_ADMIN')&&can('TASK_CONFIG')&&(session?.taskControlScope!=='GLOBAL'||session.ratisTaskCommands===true);
}
const element=(tag,value)=>{const node=document.createElement(tag);if(value!=null)node.textContent=value;return node;};
const json=(method,body,id)=>({method,headers:{'Content-Type':'application/json',...(id?{'X-Request-ID':id}:{})},body:JSON.stringify(body)});
const error=key=>new Error(t(key));
let model;

function changes(config,entry){
 const pins=config?.connectionBindings;
 const bindings={},allowed=new Set(),old=new Set();
 let matched=0;
 function add(ref,role,key,fields,target){
  if(ref?.id!==entry.id)return;
  matched++;
  if(ref.role!==role||!entry.roles?.[role]||typeof ref.revision!=='string')throw error('connectionBatchMigration');
  if(ref.revision===entry.revision)return;
  old.add(ref.revision);
  const replacement={id:entry.id,revision:entry.revision,role};
  if(target===undefined)bindings[key]=replacement;
  else (bindings.targets??=Object.create(null))[target]=replacement;
  allowed.add('/connectionBindings/'+key+'/revision');
  for(const path of fields)allowed.add(path);
 }
 const named=window.RivomeshLegacyJdbcProfiles?.[String(config?.source?.type).toUpperCase()]?.namedTableSource;
 const pair=named?.bindings;
 const credentials=prefix=>[prefix+'/username',prefix+'/password'];
 add(pins?.source,'SOURCE','source',credentials(pair?'/source/'+named.group+'/'+pair.primary.segment:'/source'));
 if(pair){const key=pair.additional.key;add(pins?.[key],'SOURCE',key,credentials('/source/'+named.group+'/'+pair.additional.segment));}
 for(const [target,ref] of Object.entries(pins?.targets??{})){
  if(ref?.id!==entry.id)continue;
  const index=config.targets?.findIndex(item=>item.id===target);
  if(!validId(target)||!(index>=0))throw error('connectionBatchMigration');
  const path='/targets/'+index;
  add(ref,'SINK','targets/'+target,[...credentials(path),path+'/messaging/token'],target);
 }
 if(!matched)throw error('connectionBatchMissing');
 return {bindings,allowed,old:[...old]};
}

function sameEntry(active,entry){
 if(active?.id!==entry.id||active.revision!==entry.revision)throw error('connectionBatchStale');
}

async function readTask(row){
 const task=await api(taskPath(row.id));
 const config=await api(configPath(row.id));
 if(task?.id!==row.id||typeof task.revision!=='string'||task.revision!==config?.revision)throw error('connectionBatchStale');
 return {task,config};
}

async function checkIdle(task,m){
 const stopped=task?.desired==='STOPPED'&&task.workerState==='STOPPED';
 const paused=task?.desired==='PAUSED'&&task.workerState==='PAUSED';
 if(!(stopped||paused))throw error('connectionBatchStop');
 if(task.configurationPending||task.configurationProjectionPending||task.operations?.some(op=>pending(op.status)))
  throw error('connectionBatchBusy');
 if(m.ratis){
  try{
   const latest=await api(receiptPath(task.id,'latest'));
   if(!['SUCCEEDED','FAILED','REJECTED','CANCELLED'].includes(latest.phase))throw error('connectionBatchBusy');
  }catch(problem){if(problem.code!=='RATIS_COMMAND_RECEIPT_NOT_FOUND')throw problem;}
 }
}

async function preview(m){
 m.plan=null;m.message='';
 const selected=[...m.rows.values()].filter(row=>row.choice.checked);
 if(!selected.length||selected.length>LIMIT)throw error('connectionBatchLimit');
 for(const row of m.rows.values()){row.status='';row.detail='';row.old=[];row.body=null;}
 sameEntry(await api(connectionPath(m.entry.id)),m.entry);
 let blocked=false;
 const writable=[];
 for(const row of selected){
  if(model!==m)return;
  row.status='connectionBatchPending';render();
  try{
   const {task,config:data}=await readTask(row),patch=changes(data.config,m.entry);
   const body={expectedRevision:data.revision,bindings:patch.bindings};
   row.old=patch.old;
   if(Object.keys(patch.bindings).length===0){
    if(task.configurationPending||task.configurationProjectionPending)throw error('connectionBatchBusy');
    row.status='connectionBatchAlready';continue;
   }
   await checkIdle(task,m);
   const checked=await api(configPath(row.id)+'/connections/validate',json('POST',body));
   if(checked?.migrationRequired!==false||checked.stateStoreChanged!==false||!Array.isArray(checked.changedPaths)
      ||checked.changedPaths.length===0||checked.changedPaths.length>=200||checked.changedPaths.some(path=>!patch.allowed.has(path)))
    throw error('connectionBatchMigration');
   row.body=body;row.status='connectionBatchReady';writable.push(row);
  }catch(problem){row.status='connectionBatchConflict';row.detail=problem.message;blocked=true;}
 }
 sameEntry(await api(connectionPath(m.entry.id)),m.entry);
 if(!blocked&&writable.length)m.plan=writable;
 m.message=t(blocked?'connectionBatchBlocked':writable.length?'connectionBatchPrepared':'connectionBatchAlready');
}

async function confirmed(row){
 const {task,config:current}=await readTask(row);
 if(task.configurationPending||task.configurationProjectionPending)return false;
 const desired=row.body.bindings,pins=current.config?.connectionBindings;
 const matches=(a,b)=>a?.id===b.id&&a.revision===b.revision&&a.role===b.role;
 return current.revision!==row.body.expectedRevision
  &&Object.entries(desired).every(([key,binding])=>key==='targets'||matches(pins?.[key],binding))
  &&Object.entries(desired.targets??{}).every(([id,binding])=>matches(pins?.targets?.[id],binding));
}

async function reconcile(row,receipt){
 if(receipt){
  if(receipt.requestId!==row.request||receipt.taskId!==row.id||receipt.action!=='CONFIG_UPDATE'){
   row.status='connectionBatchUnknown';return;
  }
  if(pending(receipt.phase)){row.status='connectionBatchQueued';return;}
  if(receipt.phase!=='SUCCEEDED'){
   row.status=['FAILED','REJECTED','CANCELLED'].includes(receipt.phase)?'connectionBatchConflict':'connectionBatchUnknown';
   row.detail=bridge.explain(receipt.code);return;
  }
 }
 row.status=await confirmed(row)?'connectionBatchApplied':'connectionBatchUnknown';
}

async function recheck(row,m,problem){
 row.detail='';
 try{
  if(m.ratis){
   const receipt=await api(receiptPath(row.id,row.request));
   await reconcile(row,receipt);return;
  }
  await reconcile(row);
 }catch(failure){row.status='connectionBatchUnknown';row.detail=failure.message;}
 if(row.status==='connectionBatchUnknown'&&problem?.status>=400&&problem.status<500){
  row.status='connectionBatchConflict';row.detail=problem.message;
 }
}

async function apply(m){
 const plan=m.plan;m.plan=null;
 if(!plan?.length)return;
 sameEntry(await api(connectionPath(m.entry.id)),m.entry);
 let changed=false;
 for(const row of plan){
  if(model!==m)return;
  try{
   const {task,config}=await readTask(row);
   if(config.revision!==row.body.expectedRevision)throw error('connectionBatchStale');
   await checkIdle(task,m);
   row.status='connectionBatchNotSent';
  }catch(problem){row.status='connectionBatchConflict';row.detail=problem.message;changed=true;}
 }
 if(changed){m.message=t('connectionBatchBlocked');return;}
 sameEntry(await api(connectionPath(m.entry.id)),m.entry);
 for(const row of plan){
  if(model!==m||!available())return;
  row.request=requestId();row.status='connectionBatchPending';render();
  try{
   const receipt=await api(configPath(row.id)+'/connections',json('PUT',row.body,row.request));
   await reconcile(row,receipt?.phase?receipt:null);
  }catch(problem){await recheck(row,m,problem);}
  render();
  if(!['connectionBatchApplied','connectionBatchQueued'].includes(row.status))break;
 }
 m.message=t('connectionBatchReviewAgain');
 await bridge.refresh();
}

function translated(tag,key){const node=element(tag,t(key));node.dataset.batchLabel=key;return node;}
function control(key,handler){const node=translated('button',key);node.type='button';node.onclick=handler;return node;}
function close(){
 const m=model;if(!m)return;
 model=null;m.dialog.close();m.dialog.remove();
}
function render(){
 const m=model;if(!m)return;
 m.dialog.querySelectorAll('[data-batch-label]').forEach(node=>node.textContent=t(node.dataset.batchLabel));
 m.title.textContent=t('connectionBatch')+(m.entry?' · '+m.entry.id:'');
 m.revision.textContent=m.entry?t('connectionBatchRevision')+' '+m.entry.revision:'';
 m.notice.textContent=m.message;
 const selected=[...m.rows.values()].filter(row=>row.choice.checked).length;
 const outstanding=row=>row.request&&['connectionBatchQueued','connectionBatchUnknown'].includes(row.status);
 const unresolved=[...m.rows.values()].some(outstanding);
 m.close.disabled=m.busy;m.add.disabled=m.busy;m.taskId.disabled=m.busy;
 m.preview.disabled=m.busy||!m.entry||!available()||selected<1||selected>LIMIT||unresolved;
 m.apply.disabled=m.busy||!available()||!m.plan?.length;
 m.check.disabled=m.busy||!available()||!unresolved;
 for(const row of m.rows.values()){
  row.choice.disabled=m.busy||unresolved;
  const pinned=row.old?.length?' · '+t('connectionBatchPinned')+' '+row.old.join(', '):'';
  row.output.textContent=[row.status?t(row.status)+pinned:'',row.detail,row.request].filter(Boolean).join(' · ');
 }
}

function clearReview(m){
 m.plan=null;m.message='';
 for(const row of m.rows.values()){
  row.status='';row.detail='';row.body=null;row.old=[];row.request=null;
 }
 render();
}

function addRow(m,id){
 if(!validId(id)||m.rows.has(id))return;
 const item=element('li'),label=element('label'),choice=element('input'),output=element('span');
 choice.type='checkbox';choice.dataset.batchTask=id;
 choice.onchange=()=>clearReview(m);
 output.dataset.batchStatus=id;output.setAttribute('role','status');
 label.append(choice,document.createTextNode(' '+id));item.append(label,document.createTextNode(' '),output);
 m.list.append(item);m.rows.set(id,{id,choice,output});
}

async function perform(m,operation){
 if(model!==m||m.busy||!available())return;
 m.busy=true;render();
 try{await operation(m);}
 catch(problem){m.message=problem.message;}
 finally{if(model===m){m.busy=false;render();}}
}

function open(id,anchor){
 if(!available()||!validId(id))return;
 close();
 const dialog=element('dialog'),title=element('h2'),revision=element('p'),notice=element('p');
 const rows=new Map(),list=element('ul'),field=element('label'),taskId=element('input');
 dialog.id='connection-batch-dialog';title.id='connection-batch-title';
 dialog.setAttribute('aria-labelledby',title.id);notice.setAttribute('role','status');
 taskId.type='text';taskId.autocomplete='off';taskId.maxLength=128;taskId.dataset.batchTaskId='';
 field.append(translated('span','connectionBatchTask'),taskId);
 const m={dialog,title,revision,notice,list,rows,taskId,plan:null,message:'',entry:null,busy:false,
          ratis:bridge.session?.()?.ratisTaskCommands===true};
 m.close=control('connectionBatchClose',close);
 m.add=control('connectionBatchAdd',()=>{
  const id=taskId.value.trim();
  if(!validId(id)){m.message=t('connectionBatchLimit');render();return;}
  addRow(m,id);taskId.value='';render();
 });
 m.preview=control('connectionBatchPreview',()=>perform(m,preview));
 m.apply=control('connectionBatchApply',()=>perform(m,apply));
 m.check=control('connectionBatchCheck',()=>perform(m,async()=>{
  for(const row of m.rows.values()){
   if(model!==m)return;
   if(row.request&&['connectionBatchQueued','connectionBatchUnknown'].includes(row.status))await recheck(row,m);
  }
 }));
 dialog.addEventListener('cancel',event=>{event.preventDefault();if(!m.busy)close();});
 const taskControls=element('div'),actions=element('div');
 taskControls.append(field,m.add);actions.append(m.preview,m.apply,m.check);
 layoutDialog(dialog,title,m.close,[translated('p','connectionBatchHelp'),translated('p','connectionBatchScope'),
  revision,taskControls,list,notice,translated('p','connectionBatchCheckHelp')],actions);
 model=m;
 for(const task of new Set([anchor,...(bridge.tasks?.()??[])]))addRow(m,task);
 document.body.append(dialog);showManagedDialog(dialog);
 perform(m,async()=>{const entry=await api(connectionPath(id));if(entry?.id!==id||!entry.revision)throw error('connectionBatchStale');m.entry=entry;});
}

function button(id,anchor){
 if(!available()||!validId(id))return null;
 const action=control('connectionBatch',()=>open(id,anchor));action.classList.add('quiet');return action;
}

window.RivomeshConnectionBatch={button,close,translate:render};
})();
