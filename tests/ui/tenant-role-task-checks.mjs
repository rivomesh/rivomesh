import {resourceChecks} from './tenant-resource-checks.mjs';
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {waitFor} from './chromium.mjs';

// Use stopped tasks and loopback placeholders. A real replication slot is tested separately.
export async function taskChecks(base,tokens,switchEntry=()=>{}){
 const root=base+'/api/tenants/default/';
 const detail='tasks/orders_sync';
 async function scoped(id){
  const headers={Authorization:'Bearer '+tokens[id],'X-Rivomesh-Tenant':'default'};
  const context=await fetch(base+'/api/session/tenants/default',{headers});
  assert.equal(context.status,200,id);
  headers['X-Authorization-Revision']=(await context.json()).revision;
  return async(path,method='GET',body)=>{
   const requestId=randomUUID();
   const r=await fetch(root+path,{method,headers:{...headers,'Content-Type':'application/json',
     'X-Request-ID':requestId,Prefer:'return=minimal'},body:JSON.stringify(body)});
   const data=await r.json();
   assert(r.status<500,id+' '+path+' '+r.status+' '+data.code);
   return {status:r.status,data,requestId};
  };
 }
 const manage=await scoped('manager');
 for(const [id,product,endpoint,roles] of [
  ['orders','MYSQL','jdbc:mysql://127.0.0.1:1/orders',{SOURCE:{database:'orders'}}],
  ['secondary','POSTGRESQL','jdbc:postgresql://127.0.0.1:1/secondary',{SINK:{businessSchema:'public'}}],
  ['rotate_test','POSTGRESQL','jdbc:postgresql://127.0.0.1:1/rotate_test',{SINK:{businessSchema:'public'}}],
  ['owned','POSTGRESQL','jdbc:postgresql://127.0.0.1:1/reporting',{SINK:{businessSchema:'public'}}]
 ]){
  const saved=await manage('connections','POST',{id,name:id,product,endpoint,roles,username:'fixture',credential:randomUUID()});
  assert.equal(saved.status,201,'create '+id+' '+saved.data.code);
 }
 const pins=Object.fromEntries((await manage('connections')).data.connections.map(({id,revision})=>[id,{id,revision}]));
 const spec={id:'orders_sync',sourceScope:'orders',table:'invoice',
   targetScope:'public',source:pins.orders,target:pins.owned};
 const previewTask=await manage('tasks/import/preview','POST',spec);
 assert.equal(previewTask.status,200,previewTask.data.code);
 assert.equal(previewTask.data.taskId,spec.id);
 const created=await manage('tasks','POST',spec);
 assert.equal(created.status,201,'create task '+created.data.code);
 switchEntry();
 await resourceChecks(scoped,spec);
 const editorPath=detail+'/configuration/connections';
 const editor=await manage(editorPath);
 assert.equal(editor.status,200,'binding editor '+editor.data.code);
 const {revision:expectedRevision,config}=editor.data;
 assert.equal(config.connectionBindings.source.id,'orders');
 const patch={expectedRevision,bindings:{source:pins.orders}};
 const preview=await manage(editorPath+'/validate','POST',patch);
 assert.equal(preview.status,200,'binding preview '+preview.data.code);
 const denied=await (await scoped('customreader'))(editorPath);
 assert([403,404].includes(denied.status),'reader cannot edit bindings');
 const foreign={id:'foreign',revision:randomUUID()};
 const blocked=await manage(editorPath+'/validate','POST',{expectedRevision,bindings:{source:foreign}});
 assert([403,404].includes(blocked.status),'foreign source '+blocked.status+' '+blocked.data.code);
 const draft=structuredClone(config);
 draft.targets.push({...draft.targets[0],id:'second'});
 draft.connectionBindings.targets.second={...foreign,role:'SINK'};
 const invalid=await manage(detail+'/configuration/validate','POST',{config:draft,expectedRevision});
 assert([403,404].includes(invalid.status),'foreign target '+invalid.status+' '+invalid.data.code);
 draft.connectionBindings.targets.second={...pins.secondary,role:'SINK'};
 const review=await manage(detail+'/configuration/validate','POST',{config:draft,expectedRevision});
 assert.equal(review.status,200,'addition preview '+review.data.code);
 assert.equal(review.data.targetAdditionReview.targetId,'second');
 assert(!review.data.targetAdditionReview.clusterApproval,'no approval for uninitialized journal');
 const proposal={config:draft,expectedRevision,confirmOffline:true,approval:'ratis.'+'0'.repeat(64)+'.'+'1'.repeat(64)};
 const refused=await manage(detail+'/configuration/target-addition','POST',proposal);
 if(refused.status===202)await waitFor(async()=>{
  const receipt=await manage(detail+'/control-commands/'+refused.requestId);
  return receipt.data.phase==='REJECTED'&&receipt.data.code==='TARGET_ADDITION_APPROVAL_INVALID';
 },'reject unapproved addition');
 else assert.equal(refused.data.code,'TARGET_ADDITION_APPROVAL_INVALID');
 assert.equal((await manage(editorPath)).data.revision,expectedRevision);
 const saved=await manage(editorPath,'PUT',patch);
 assert([200,202].includes(saved.status),'rebind '+saved.status+' '+saved.data.code);
 if(saved.status===202)await waitFor(async()=>{
  const receipt=await manage(detail+'/control-commands/'+saved.requestId);
  return receipt.data.phase==='SUCCEEDED';
 },'connection rebind receipt');
 const rebound=(await manage(editorPath)).data.revision;
 assert.notEqual(rebound,expectedRevision);
 // A stale GaussDB approval must be fenced before consulting the fixture's source.
 const ddlPath=detail+'/gauss-ddl/apply';
 const approval={expectedRevision,failureGeneration:1,approvedSha256:'a'.repeat(64)};
 const forbidden=await (await scoped('customreader'))(ddlPath,'POST',approval);
 assert([403,404].includes(forbidden.status),'reader DDL approval');
 const stale=await manage(ddlPath,'POST',approval);
 if(stale.status===202)await waitFor(async()=>{
  const receipt=await manage(detail+'/control-commands/'+stale.requestId);
  return receipt.data.phase==='REJECTED'&&receipt.data.code==='REVISION_CHANGED';
 },'stale DDL approval receipt');
 else assert.equal(stale.data.code,'REVISION_CHANGED','stale DDL approval '+stale.status);
 assert.equal((await manage(editorPath)).data.revision,rebound);
 for(const id of ['operator','customreader','empty']){
  const member=await scoped(id);
  for(const action of ['VALIDATE','VALIDATE_RETRY','VALIDATE_CANCEL']){
   const body={action,expectedRevision:rebound};
   if(action==='VALIDATE')body.validation={targets:['target-1'],gateMillis:10000,sourceMillis:20000,targetMillis:20000};
   if(action==='VALIDATE_RETRY')body.validation={reportId:randomUUID()};
   const denied=await member(detail+'/actions','POST',body);
   assert([403,404].includes(denied.status),id+' '+action+' '+denied.status+' '+denied.data.code);
  }
 }
 assert.equal((await manage(detail+'/validations?limit=20')).status,200);
 const result={};
 for(const id of Object.keys(tokens)){
  const api=await scoped(id);
  const states={};
  for(const path of ['', '/configuration','/diagnostics','/validations?limit=20','/metrics?metric=pending_transactions&days=1','/capture-recovery']){
   const {status,data}=await api(detail+path);
   assert([200,403,404,409].includes(status),id+' '+path+' '+status);
   if(id==='manager'&&path==='/capture-recovery'){
    assert.equal(status,409);
    assert.equal(data.code,'SOURCE_REVIEW_REQUIRES_CAPTURE_ERROR');
   }
   states[path]=status===200?'allowed':status===409||data.code==='WORKSPACE_METRICS_NO_LOCAL_SERIES'
     ?data.code||'conflict':'denied';
   if(path===''&&status===200){
    const task=data.tasks[0];
    states.start=task.actions.includes('START');
    assert.equal(task.actions.includes('ARCHIVE_TASK'),id==='manager',id);
    states.diagnose=task.canDiagnose;
   }
  }
  const revision=(await manage(detail)).data.tasks[0].revision;
  const chunkSize=900+Object.keys(result).length;
  const write=await api(detail+'/tuning','PUT',{expectedRevision:revision,tuning:{chunkSize}});
  assert([200,202,403,404].includes(write.status),id+' tuning '+write.status+' '+write.data.code);
  states.write=write.status<300;
  if(write.status===202){
   // The new revision can be observed before the command releases the metrics fence.
   await waitFor(async()=>{
    const receipt=await api(detail+'/control-commands/'+write.requestId);
    return receipt.status===200&&receipt.data.phase==='SUCCEEDED';
   },'tuning receipt '+id);
  }
  if(states.write)await waitFor(async()=>(await manage(detail)).data.tasks[0].tuning?.chunkSize===chunkSize,'committed tuning '+id);
  else assert.equal((await manage(detail)).data.tasks[0].revision,revision,id);
  result[id]=states;
 }
 assert(result.manager.write&&result.manager.diagnose&&result.manager.start);
 assert.equal(result.customreader[''],'allowed');
 assert.equal(result.customreader.write,false);
 assert(!result.empty.write&&result.empty['']==='denied');
 for(const [action,desired] of [['ARCHIVE_TASK','ARCHIVED'],['RESTORE_ARCHIVED_TASK','STOPPED']]){
  const before=(await manage(detail)).data.tasks[0];
  assert(before.actions.includes(action),action);
  const body={action,expectedRevision:before.revision};
  for(const id of ['operator','customreader','empty']){
   const blocked=await (await scoped(id))(detail+'/actions','POST',body);
   assert([403,404].includes(blocked.status),id+' '+action+' '+blocked.status);
  }
  const accepted=await manage(detail+'/actions','POST',body);
  assert.equal(accepted.status,202,action+' '+accepted.data.code);
  if(accepted.data.phase)await waitFor(async()=>{
   const receipt=await manage(detail+'/control-commands/'+accepted.requestId);
   return receipt.data.phase==='SUCCEEDED';
  },action+' receipt');
  await waitFor(async()=>{
   const current=(await manage(detail)).data.tasks[0];
   return current.desired===desired&&current.revision!==before.revision;
  },action+' committed');
 }
 return result;
}
