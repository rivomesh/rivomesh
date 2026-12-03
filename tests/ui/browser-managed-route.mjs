import assert from 'node:assert/strict';
import {mkdtemp,rm} from 'node:fs/promises';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {launchChrome,waitFor} from './chromium.mjs';

const [binary,stage]=process.argv.slice(2);
assert(binary&&['approve','receipt','addition-approve','addition-receipt'].includes(stage));
const chunks=[];
for await(const chunk of process.stdin)chunks.push(chunk);
const fixture=JSON.parse(Buffer.concat(chunks));
const address=new URL(fixture.address);
assert(address.protocol==='http:'&&address.hostname==='127.0.0.1'&&address.port);
const addition=stage.startsWith('addition-');
const profile=await mkdtemp(join(tmpdir(),'rivomesh-route-chrome-'));
const quote=JSON.stringify;
const query=selector=>`document.querySelector(${quote(selector)})`;
let browser;

try{
 browser=await launchChrome(binary,profile);
 const {cdp,evaluate,key,version}=browser;
 const poll=(expression,label)=>waitFor(()=>evaluate(expression),label,35);
 async function activate(selector){
  const target=query(selector);
  await poll(`${target}&&!${target}.disabled`,selector);
  await evaluate(`${target}.focus()`);
  await key('Enter',13);
 }
 async function signIn(token,role){
  await poll('document.querySelector("#login-dialog")?.open','sign-in dialog');
  await evaluate('document.querySelector("#token").focus()');
  await cdp('Input.insertText',{text:token});
  await key('Enter',13);
  const authenticated=await poll(`(async()=>{
   const loginError=document.querySelector('#login-error').textContent;
   if(loginError)return {loginError};
   const response=await fetch('/api/session');
   if(!response.ok||document.querySelector('#login-dialog').open)return false;
   const data=await response.json();
   return data.authentication==='COOKIE'&&data.role===${quote(role)}
     &&(${addition}||data.nodeId==='voter');
  })()`,role+' signs in to the packaged console');
  assert.equal(authenticated,true,authenticated.loginError);
 }
 async function openTask(){
  if(!addition){
   await poll('document.querySelector("#cluster-task-catalog:not(.hidden)")','cluster task catalog');
   await evaluate(`(()=>{
    const catalog=document.querySelector('#cluster-task-catalog');
    catalog.open=true;
    const form=document.querySelector('#cluster-task-lookup');
    form.querySelector('input').value=${quote(fixture.taskId)};
    form.requestSubmit();
   })()`);
  }
  if(addition){
   await poll("Boolean(document.querySelector('.task-card.selected'))",'pipeline list');
   await evaluate("document.querySelector('.task-card.selected').click()");
  }
  await poll(`document.querySelector('#task-detail-page:not(.hidden) .detail-title h3')?.textContent===${quote(fixture.taskId)}`,'open managed task');
 }
 async function observeSubmission(action){
  await evaluate(`(()=>{
   const endpoint='/api/tasks/'+encodeURIComponent(${quote(fixture.taskId)})+'/configuration/'+${quote(action)};
   const original=window.fetch;
   window.fetch=async(input,options)=>{
    const response=await original(input,options);
    if(input===endpoint&&options?.method==='POST'){
     const body=JSON.parse(options.body),requestId=new Headers(options.headers).get('X-Request-ID');
     window.changeSubmission={body,requestId,status:response.status};
    }
    return response;
   };
  })()`);
 }
 async function readSubmission(){
  const submission=await poll('window.changeSubmission','browser sends the approved request');
  assert.equal(submission.status,202);
  assert.match(submission.requestId,/^ui_[a-f0-9]{32}$/);
  await poll('!document.querySelector("#configuration-dialog").open','accepted request closes configuration dialog');
  return submission;
 }
 const checks=[];
 await cdp('Emulation.setDeviceMetricsOverride',{width:1280,height:900,deviceScaleFactor:1,mobile:false});
 await cdp('Page.navigate',{url:address.href});
 if(stage==='approve'){
  for(const [role,token] of Object.entries(fixture.limited)){
   await signIn(token,role);
   await openTask();
   assert(await evaluate(`!document.querySelector('#task-review-routes')
      &&!document.querySelector('#task-add-destination')`));
   await evaluate('document.querySelector("#logout").click()');
   await poll('document.querySelector("#login-dialog")?.open','role signs out');
   checks.push(role+' can open the task but cannot access maintenance shortcuts');
  }
 }
 await signIn(fixture.admin,'ADMIN');
 await openTask();

 if(stage==='approve'){
  await activate('#task-review-routes');
  await poll(`document.querySelector('#configuration-dialog').open&&
   !document.querySelector('#configuration-route-guidance').hidden&&
   document.querySelector('#configuration-document').value&&
   document.querySelector('#configuration-history').children.length`,'route editor loads saved configuration and history');
  await evaluate(`(()=>{
   document.querySelector('#configuration-advanced').open=true;
   const field=document.querySelector('#configuration-document'),draft=JSON.parse(field.value);
   Object.assign(draft.targets[0],${quote(fixture.targetPatch)});
   field.value=JSON.stringify(draft);
   field.dispatchEvent(new Event('input',{bubbles:true}));
  })()`);
  const apply='[data-cross-route-apply]',confirm='[data-cross-route-confirm]';
  for(let attempt=0;attempt<3;attempt++){
   await activate('#configuration-cross-route-check');
   const review=await poll(`(function(){
    const error=document.querySelector('#configuration-cross-route-preview .error');
    return ${query(apply)} ? {completed:true} : error ? {
     capacity:error.textContent===window.RivomeshConfiguration.t('OWNER_QUERY_CAPACITY'),
     message:error.textContent
    } : null;
   })()`,'signed route preflight result');
   if(review.completed)break;
   assert(review.capacity&&attempt<2,review.message);
  }
  assert(await evaluate(`${query(apply)}.disabled&&!${query(confirm)}.checked`));
  checks.push('The shortcut opens the saved configuration and read-only preflight leaves approval disabled');
  await observeSubmission('route-cutover');
  await evaluate(`${query(confirm)}.click()`);
  await activate(apply);
  const submission=await readSubmission();
  assert(submission.body.crossDatabaseRoute.confirmOfflineExclusive);
  checks.push('Explicit confirmation enables one real route-cutover submission through the voting console');
  console.log(JSON.stringify({version,checks,submission}));
 }else if(stage==='receipt'){
  const completed=await poll(`[...document.querySelectorAll('#task-detail .history > div')].filter(row=>
    row.textContent.includes(${quote(fixture.operationId)})&&
    /跨库切换已完成|Cross-database cutover completed/.test(row.textContent)).length`,
    'reopened task shows the previously approved operation receipt');
  assert.equal(completed,1);
  await evaluate(`[...document.querySelectorAll('#task-detail .history > div')].find(row=>
   row.textContent.includes(${quote(fixture.operationId)})).querySelector('details summary').click()`);
  assert(await evaluate(`[...document.querySelectorAll('#task-detail .history details[open] pre')].some(pre=>
   JSON.parse(pre.textContent).operationId===${quote(fixture.operationId)})`));
  checks.push('After the owner restart, operation history exposes the same committed receipt once');
  console.log(JSON.stringify({version,checks}));
 }else if(stage==='addition-approve'){
  await activate('#task-add-destination');
  await poll(`document.querySelector('#configuration-advanced').open&&
   !document.querySelector('#configuration-addition-guidance').hidden&&
   document.querySelector('#configuration-document').value`,'addition opens the saved configuration and guidance');
  assert(await evaluate(`${query('#configuration-save')}.disabled`));
  await evaluate(`(()=>{
   const field=document.querySelector('#configuration-document'),draft=JSON.parse(field.value);
   draft.targets.push(${quote(fixture.target)});
   field.value=JSON.stringify(draft);
   field.dispatchEvent(new Event('input',{bubbles:true}));
  })()`);
  await activate('#configuration-check');
  await poll(`document.querySelector('[data-target-addition-status="READY"] code')?.textContent==='1'`,
    'native Redis preflight returns the exact starting sequence');
  await observeSubmission('target-addition');
  await activate('#configuration-save');
  const submission=await readSubmission();
  assert(submission.body.confirmOffline);
  assert.match(submission.body.approval,/^[a-f0-9]{64}\.[a-f0-9]{64}$/);
  checks.push('The standalone shortcut previews the native Redis start at 1 and submits the approved addition');
  console.log(JSON.stringify({version,checks,submission}));
 }else{
  const receipt=`[...document.querySelectorAll('#task-detail .history details pre')].filter(pre=>{
   const result=JSON.parse(pre.textContent);
   return Number(result.startSequence)===1;
  })`;
  await poll(`${receipt}.length===1`,'one persisted addition receipt after JVM restart');
  await evaluate(`${receipt}[0].closest('details').querySelector('summary').click()`);
  assert(await evaluate(`${receipt}[0].closest('details').open`));
  await activate('#task-add-destination');
  await poll(`JSON.parse(document.querySelector('#configuration-document').value).targets
    .some(target=>target.id===${quote(fixture.targetId)})`,'the recovered configuration includes the appended target');
  checks.push('The reopened console shows one receipt at start 1 and the original task includes the appended target');
  console.log(JSON.stringify({version,checks}));
 }
}finally{
 await browser?.close();
 await rm(profile,{recursive:true,force:true,maxRetries:3});
}
