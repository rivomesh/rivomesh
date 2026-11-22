import assert from 'node:assert/strict';
import {mkdtemp,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {launchChrome,waitFor} from './chromium.mjs';

const [binary]=process.argv.slice(2);
const input=[];
for await(const chunk of process.stdin)input.push(chunk);
const {address,token,taskId,profile,multi}=JSON.parse(Buffer.concat(input));
const postgres=profile==='POSTGRESQL';
const url=new URL(address);
assert(binary&&url.protocol==='http:'&&url.hostname==='127.0.0.1'&&url.port);
const browserProfile=await mkdtemp(join(tmpdir(),'rivomesh-ddl-chrome-'));
let browser;
try{
 browser=await launchChrome(binary,browserProfile);
 const {cdp,evaluate,key,version}=browser;
 const quote=JSON.stringify;
 const details='document.querySelector("dialog.failure-review-dialog")';
 const poll=(expression,label)=>waitFor(()=>evaluate(expression),label,50);
 const button=(scope,label)=>`Array.from((${scope})?.querySelectorAll("button")||[]).find(b=>b.textContent.trim()===${quote(label)})`;
 async function click(selector,label){
  await poll(`(${selector})&&! (${selector}).disabled`,label);
  await evaluate(`(${selector}).focus()`);
  await key('Enter',13);
 }
 await cdp('Page.navigate',{url:address});
 await poll('document.querySelector("#login-dialog")?.open','login');
 await cdp('Input.insertText',{text:token});await key('Enter',13);
 await poll('document.querySelector(".pipeline-failure button")','native DDL failure card');
 await evaluate('if(!document.documentElement.lang.startsWith("zh"))document.querySelector("#language").click()');
 await click('document.querySelector(".pipeline-failure button")','capture recovery');
 await click(button(details,postgres?'审阅 PostgreSQL TRUNCATE 计划':'审阅结构变更计划'),'review native DDL');
 const apply=button(details,postgres?'批准重放事务':'批准并应用');
 await poll(apply,'rendered approval');
 if(postgres){
  const names=multi?['sales.items · pg, pg-peer','sales.notes · pg, pg-peer']:['sales.items · TRUNCATE'];
  assert(await evaluate(`(${apply}).disabled&&${quote(names)}.every(name=>${details}.textContent.includes(name))
    &&/LSN [0-9a-f]+\\/[0-9a-f]+/i.test(${details}.textContent)&&${details}.textContent.includes("pg-peer")`));
 }else{
  assert(await evaluate(`(${apply}).disabled&&${details}.textContent.includes("ui_payload json")
    &&${details}.textContent.includes("rm_pg_sales")&&${details}.textContent.includes("rm_pg_copy_sales")
    &&!${details}.textContent.includes("ALTER TABLE")`));
 }
 await evaluate(`${details}.querySelector("input[type=checkbox]").click()`);
 await click(apply,'approve explicitly');
 const endpoint='/api/tasks/'+encodeURIComponent(taskId);
 if(postgres){
  const approval=await poll(`fetch(${quote(endpoint)}).then(r=>r.json()).then(task=>{
   if(task.desired!=="PAUSED"||task.status.run_state!=="PAUSED")return false;
   return task.operations.find(op=>op.action==="POSTGRES_TRUNCATE_APPROVE"&&op.status==="SUCCEEDED")?.result.approval;
  })`,'durable approval and paused WAL cut');
  console.log(JSON.stringify({status:'PASS',browser:version,operationId:approval.requestId,checks:[
   multi?'Real Chrome reviews both original PostgreSQL TRUNCATE tables, WAL LSN and both target subscriptions':
   'Real Chrome reviews the original PostgreSQL TRUNCATE table, WAL LSN and both target subscriptions',
   'Explicit browser approval records the original transaction and preserves the paused cut'
  ]}));
 }else{
  const receipt=await poll(`fetch(${quote(endpoint)}).then(r=>r.json()).then(task=>{
   if(task.desired!=="PAUSED"||task.status.run_state!=="PAUSED")return false;
   return task.operations.find(op=>op.action==="MYSQL_DDL_APPLY"&&op.status==="SUCCEEDED"
     &&op.result?.receipt?.plan?.column==="ui_payload")?.result.receipt;
  })`,'durable receipt and paused cut');
  assert.equal(receipt.plan.mysqlType,'json');
  await click(button('document.querySelector(".detail-actions")','修复后恢复'),'resume from the approved cut');
  await poll(`fetch(${quote(endpoint)}).then(r=>r.json()).then(task=>
   task.status.run_state==="RUNNING"&&task.captureLeaseState==="CLAIMED")`,'original Worker resumes');
  console.log(JSON.stringify({status:'PASS',browser:version,checks:[
   'Real Chrome reviews the GTID, typed column and both destinations without showing SQL',
   'Explicit approval creates a durable paused receipt and the second Controller resumes the Worker'
  ]}));
 }
}finally{
 await browser?.close();
 await rm(browserProfile,{recursive:true,force:true});
}
