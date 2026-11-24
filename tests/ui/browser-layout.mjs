import assert from 'node:assert/strict';
import {createServer} from 'node:http';
import {mkdtemp,readFile,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {extname,join,resolve,sep} from 'node:path';
import {launchChrome,waitFor} from './chromium.mjs';

const [binary]=process.argv.slice(2);
assert(binary,'Usage: node tests/ui/browser-layout.mjs <Chrome executable>');
const assets=resolve('sync-app/src/main/resources/console');
const profile=await mkdtemp(join(tmpdir(),'rivomesh-layout-'));
const session={id:'layout-admin',role:'ADMIN',nodeId:'layout-node',permissions:[
 'TASK_READ','TASK_CONTROL','TASK_CONFIG','TASK_CREATE','AUDIT_READ','ACCOUNT_ADMIN'
]};
const task={id:'layout',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',operations:[],
 statusAvailable:true,sourceDatabase:'sales',targetSchema:'sales_copy',
 destinations:[{id:'pg',product:'POSTGRESQL',consistency:'TRANSACTIONAL'}],
 status:{phase:'STREAMING',run_state:'RUNNING',captured_sequence:'1',normalized_sequence:'1',
  subscriptions:[{id:'pg',state:'RUNNING',acknowledged:'1'}]}};
const replies={
 '/api/session':session,'/api/tasks':{tasks:[task],invalidConfigs:[]},'/api/capabilities':[],
 '/api/setup':{managed:false,required:false},'/auth/oidc/available':{enabled:false},
 '/api/nodes':{mode:'STANDALONE',nodes:[],observedAt:'2026-11-23T10:00:00Z'}
};
const mime={'.html':'text/html','.js':'text/javascript','.css':'text/css','.svg':'image/svg+xml','.png':'image/png'};
const server=createServer(async(req,res)=>{
 const path=new URL(req.url,'http://localhost').pathname;
 if(Object.hasOwn(replies,path)){
  res.setHeader('Content-Type','application/json');
  res.end(JSON.stringify(replies[path]));return;
 }
 const file=resolve(assets,path==='/'?'index.html':path.slice(1));
 try{
  if(!file.startsWith(assets+sep))throw new Error('unexpected asset');
  res.setHeader('Content-Type',mime[extname(file)]||'application/octet-stream');
  res.end(await readFile(file));
 }catch{res.writeHead(404).end();}
});
await new Promise((done,reject)=>server.once('error',reject).listen(0,'127.0.0.1',done));
let chrome;
try{
 chrome=await launchChrome(binary,profile);
 const {cdp,evaluate,key}=chrome;
 await cdp('Page.navigate',{url:'http://127.0.0.1:'+server.address().port});
 await waitFor(()=>evaluate("!!document.querySelector('.task-flow')"),'authenticated workspace');
 const dialogs=['create-dialog','configuration-dialog','audit-dialog','node-settings-dialog','accounts-dialog','fixture-dialog'];
 for(const [width,height] of [[1280,760],[390,640]]){
  await cdp('Emulation.setDeviceMetricsOverride',{width,height,deviceScaleFactor:1,mobile:false});
  await evaluate(`document.documentElement.dataset.theme='${width<760?'dark':'light'}'`);
  for(const page of ['tasks','nodes','adapters']){
   const visible=await evaluate(`(() => {
    document.getElementById('${page}-nav').click();
    const section=document.getElementById('${page}-view');
    return !section.classList.contains('hidden')&&section.getBoundingClientRect().right<=innerWidth;
   })()`);
   assert.ok(visible,`${page} is visible within the viewport at ${width}px`);
  }
  for(const id of dialogs){
   const geometry=await evaluate(`(() => {
    let dialog=document.getElementById('${id}');
    const element=(tag,label)=>{const node=document.createElement(tag);node.textContent=label;return node;};
    if(!dialog){
     dialog=element('dialog','');dialog.id='${id}';
     const title=element('h2','Review'),close=element('button','Close'),actions=element('div','');
     close.onclick=()=>dialog.close();actions.append(element('button','Confirm'));
     window.RivomeshConfiguration.layoutDialog(dialog,title,close,[],actions);
     document.body.append(dialog);
    }
    const trigger=element('button','Open');trigger.id='layout-trigger';document.body.prepend(trigger);trigger.focus();
    const body=dialog.querySelector('.dialog-content'),filler=element('div','');
    filler.id='layout-filler';filler.style.height='1600px';body.append(filler);
    window.RivomeshConfiguration.showManagedDialog(dialog);
    const close=dialog.querySelector('.dialog-heading button'),footer=dialog.querySelector('.dialog-footer');
    const position=()=>[close.getBoundingClientRect().top,footer?.getBoundingClientRect().bottom??null];
    const before=position();body.scrollTop=body.scrollHeight;
    const bounds=close.getBoundingClientRect();
    return {before,after:position(),scroll:body.scrollTop,hit:close.contains(document.elementFromPoint(
      bounds.left+bounds.width/2,bounds.top+bounds.height/2))};
   })()`);
   assert.ok(geometry.scroll>0&&geometry.hit,id+' has scrollable content and an accessible close button');
   assert.deepEqual(geometry.before,geometry.after,id+' retains header and footer position');
   await key('Tab',9);
   assert.ok(await evaluate(`document.getElementById('${id}').contains(document.activeElement)`),
    id+' keeps keyboard focus inside the dialog');
   await key('Escape',27);
   assert.ok(await evaluate(`!document.getElementById('${id}').open && document.activeElement.id==='layout-trigger'`),
    id+' closes on Escape and returns focus');
   await evaluate("document.getElementById('layout-trigger').remove();document.getElementById('layout-filler').remove()");
  }
 }
 await evaluate("document.getElementById('tasks-nav').click()");
 await evaluate(`(() => {
  const opener=document.querySelector('.task-card.selected');
  opener.focus();
  window.RivomeshConfiguration.showManagedDialog(document.getElementById('fixture-dialog'));
  window.RivomeshConfiguration.render();
 })()`);
 await key('Escape',27);
 await waitFor(()=>evaluate("document.activeElement.matches('.task-card.selected')"),'focus follows a replaced task card');
 assert.ok(await evaluate(`(() => {
  const previous=document.activeElement;
  window.RivomeshConfiguration.render();
  return previous!==document.activeElement&&document.activeElement.dataset.taskId===previous.dataset.taskId;
 })()`),'status refresh keeps focus on the same task');
 for(const [preference,expected] of [['no-preference','flow-observed-down'],['reduce','none']]){
  await cdp('Emulation.setEmulatedMedia',{features:[{name:'prefers-reduced-motion',value:preference}]});
  const animation=await evaluate(`(() => {
   const status=window.RivomeshConfiguration.task('layout').status;
   status.captured_sequence=status.normalized_sequence=String(Number(status.captured_sequence)+1);
   status.subscriptions[0].acknowledged=status.captured_sequence;
   window.RivomeshConfiguration.render();
   return getComputedStyle(document.querySelector('[data-flow-target]'),'::after').animationName;
  })()`);
  assert.equal(animation,expected);
 }
 process.stdout.write('PASS workspace, six dialog layouts, focus and reduced motion in Chromium\n');
}finally{
 await chrome?.close();
 await new Promise(done=>server.close(done));
 await rm(profile,{recursive:true,force:true});
}
