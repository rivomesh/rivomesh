import assert from 'node:assert/strict';
import {createServer} from 'node:http';
import {mkdtemp,readFile,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {extname,join,resolve,sep} from 'node:path';
import {launchChrome,waitFor} from './chromium.mjs';

const [binary,consoleDirectory='runtime/target/classes/console']=process.argv.slice(2);
assert(binary,'Usage: node tests/ui/browser-layout.mjs <Chrome executable> [built console directory]');
const assets=resolve(consoleDirectory);
await readFile(join(assets,'index.html')).catch(error=>{
 throw new Error('Build the Maven runtime before running the Chromium layout check.',{cause:error});
});
const profile=await mkdtemp(join(tmpdir(),'rivomesh-layout-'));
const session={id:'layout-admin',role:'ADMIN',nodeId:'layout-node',permissions:[
 'TASK_READ','TASK_CONTROL','TASK_CONFIG','TASK_CREATE','AUDIT_READ','ACCOUNT_ADMIN'
]};
const task={id:'layout',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',operations:[],
 statusAvailable:true,sourceType:'MYSQL',sourceDatabase:'sales',targetSchema:'sales_copy',
 destinations:[{id:'pg',product:'POSTGRESQL',consistency:'TRANSACTIONAL'}],
 status:{phase:'STREAMING',run_state:'RUNNING',table_count:1,snapshot_rows:'2',pending_transactions:0,captured_sequence:'1',normalized_sequence:'1',
  subscriptions:[{id:'pg',state:'RUNNING',acknowledged:'1'}]}};
const replies={
 '/api/session':session,'/api/tasks':{tasks:[task],invalidConfigs:[]},'/api/capabilities':[],
 '/api/setup':{managed:false,required:false},'/auth/oidc/available':{enabled:false},
 '/api/nodes':{mode:'STANDALONE',nodes:[],observedAt:'2026-11-23T10:00:00Z'}
};
const mime={'.html':'text/html','.js':'text/javascript','.css':'text/css','.svg':'image/svg+xml','.png':'image/png'};
let failNextAuditScript=false,failNextWorkspace=false,holdAccounts;
const server=createServer(async(req,res)=>{
 const path=new URL(req.url,'http://localhost').pathname;
 if(path==='/sql-workspace.js'&&failNextWorkspace){
  failNextWorkspace=false;
  res.writeHead(503).end();return;
 }
 if(path==='/audit.js'&&failNextAuditScript){
  failNextAuditScript=false;
  res.writeHead(503).end();return;
 }
 if(path==='/api/accounts'&&holdAccounts)await holdAccounts;
 if(Object.hasOwn(replies,path)){
  res.setHeader('Content-Type','application/json');
  res.end(JSON.stringify(replies[path]));return;
 }
 const file=resolve(assets,path==='/'||path==='/t/default/tasks'?'index.html':path.slice(1));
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
 await waitFor(()=>evaluate("!!document.querySelector('.task-card.selected')"),'authenticated task list');
 assert.deepEqual(await evaluate(`performance.getEntriesByType('resource')
  .map(r=>new URL(r.name).pathname).filter(p=>/^\\/(accounts|audit|configuration-editor|sql-editor|sql-workspace)\\.js$/.test(p))`),[]);
 assert.ok(await evaluate(`performance.getEntriesByType('resource').find(r=>r.name.endsWith('/api/session')).startTime <
  performance.getEntriesByType('navigation')[0].domContentLoadedEventStart`),'session starts before deferred scripts finish');
 for(const width of [1280,1208,1100,390]){
  await cdp('Emulation.setDeviceMetricsOverride',{width,height:760,deviceScaleFactor:1,mobile:false});
  const geometry=await evaluate(`(() => {
   const row=document.querySelector('.task-card');
   const header=document.getElementById('task-list-columns');
   const bounds=selector=>row.querySelector(selector).getBoundingClientRect();
   const desktop=getComputedStyle(header).display!=='none';
   const aligned=(a,b)=>Math.abs(a-b)<1;
   const top=bounds('.task-list-identity strong').top;
   return {
    desktop,
    fits:row.scrollWidth===row.clientWidth&&document.documentElement.scrollWidth===innerWidth,
    lead:aligned(bounds('.task-status-badge').top,top)&&aligned(bounds('.task-list-arrow').top,top),
    columns:!desktop||[...header.children].every((label,index)=>
     aligned(label.getBoundingClientRect().left,row.children[index].getBoundingClientRect().left)),
    route:!desktop||[bounds('[data-task-endpoint=source]'),bounds('[data-task-endpoint=target]'),
     bounds('.task-list-progress strong')].every(box=>aligned(box.top,top)&&box.height===24),
    secondary:!desktop||aligned(bounds('.task-list-route > small').top,bounds('.task-list-progress > small').top)
   };
  })()`);
  assert.deepEqual(geometry,{desktop:width>=1208,fits:true,lead:true,columns:true,route:true,secondary:true},
   'pipeline row alignment at '+width+'px');
 }
 for(const width of [1324,1100,768,390]){
  await cdp('Emulation.setDeviceMetricsOverride',{width,height:760,deviceScaleFactor:1,mobile:false});
  for(const [view,selector] of [['tasks','#task-filter'],['connections','#connection-filter'],['adapters','.adapter-query']]){
   const geometry=await evaluate(`(() => {
    document.getElementById('${view}-nav').click();
    const filters=document.querySelector('${selector}');
    const visible=element=>element.getClientRects().length>0;
    const controls=[...filters.querySelectorAll('input,select,button')].filter(visible);
    const boxes=controls.map(control=>control.getBoundingClientRect());
    const fields=controls.filter(control=>control.matches('input,select'));
    const labels=fields.map(control=>control.closest('label').firstElementChild.getBoundingClientRect());
    return {
     enough:boxes.length>=4,
     heights:boxes.every(box=>Math.abs(box.height-boxes[0].height)<1),
     fits:document.documentElement.scrollWidth===innerWidth&&boxes.every(box=>box.left>=0&&box.right<=innerWidth),
     singleRow:boxes.every(box=>Math.abs(box.bottom-boxes[0].bottom)<1),
     labels:labels.every((label,index)=>labels.every((other,otherIndex)=>
      Math.abs(fields[index].getBoundingClientRect().top-fields[otherIndex].getBoundingClientRect().top)>1
       ||Math.abs(other.top-label.top)<1))
    };
   })()`);
   assert.ok(geometry.enough&&geometry.heights&&geometry.fits&&geometry.labels,
    `${view} filter controls align at ${width}px ${JSON.stringify(geometry)}`);
   if(width===1324)assert.ok(geometry.singleRow,
    `${view} filter actions stay on the input row at ${width}px`);
  }
 }
 const dialogs=['create-dialog','configuration-dialog','node-settings-dialog','fixture-dialog'];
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
   await evaluate(`(() => {
    const dialog=document.getElementById('${id}');
    delete dialog.dataset.layoutClosed;
    dialog.addEventListener('close',()=>dialog.dataset.layoutClosed='true',{once:true});
   })()`);
   await key('Escape',27);
   await waitFor(()=>evaluate(`document.getElementById('${id}').dataset.layoutClosed==='true'`),id+' close event');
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
 await waitFor(()=>evaluate("document.activeElement.matches('.task-card.selected')"),'dialog restores focus to the pipeline row');
 assert.ok(await evaluate(`(() => {
  const previous=document.activeElement;
  window.RivomeshConfiguration.render();
  return previous===document.activeElement;
 })()`),'status refresh keeps focus on the same task');
 for(const [preference,expected] of [['no-preference','task-live-pulse'],['reduce','none']]){
  await cdp('Emulation.setEmulatedMedia',{features:[{name:'prefers-reduced-motion',value:preference}]});
  assert.equal(await evaluate(`getComputedStyle(document.querySelector('.task-list-state .task-status-symbol')).animationName`),expected);
 }
 await evaluate(`(() => {
  window.RivomeshConfiguration.task('layout').status.run_state='ERROR';
  window.RivomeshConfiguration.render();
 })()`);
 for(const [preference,expected] of [['no-preference','task-fault-pulse'],['reduce','none']]){
  await cdp('Emulation.setEmulatedMedia',{features:[{name:'prefers-reduced-motion',value:preference}]});
  assert.deepEqual(await evaluate(`(() => {
   const row=document.querySelector('.task-card.selected');
   return [row.dataset.taskTone,getComputedStyle(row.querySelector('.task-progress-track'),'::after').animationName,
    getComputedStyle(row.querySelector('.task-status-symbol')).animationName];
  })()`),['blocked',expected,expected]);
 }
 await evaluate(`(() => {
  window.RivomeshConfiguration.task('layout').status.run_state='RUNNING';
  window.RivomeshConfiguration.render();
 })()`);
 await key('Enter',13);
 assert.equal(await evaluate("document.getElementById('task-list-page').classList.contains('hidden')"),true);
 assert.equal(await evaluate("document.activeElement.id"),'task-list-back');
 await key('Enter',13);
 assert.equal(await evaluate("document.activeElement.dataset.taskId"),'layout');
 await evaluate("document.querySelector('.task-card.selected').click()");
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
 const tenant={id:'default',name:'Default',revision:'r1',localOperations:true,auditAvailable:true,fileRoles:['FILE_MANAGER','FILE_USER']};
 replies['/api/session']={...session,permissions:['ACCOUNT_ADMIN','ACCOUNT_MEMBERSHIP_MANAGE','SESSION_POLICY_MANAGE','SESSION_REVOKE_ALL','AUDIT_READ','NODE_READ','CONNECTORS_READ','GUIDE_READ'],managedNavigation:true,platformOnly:true,realtime:true,platformTenants:[tenant]};
 replies['/api/accounts']={mode:'MANAGED',users:[],roles:{},tenants:{}};
 // Hold the request so polling cannot hide a missed transition after lazy script loading.
 let releaseAccounts;
 holdAccounts=new Promise(resolve=>{releaseAccounts=resolve;});
 await cdp('Page.reload');
 try{
  await waitFor(()=>evaluate("document.querySelector('#accounts-view')?.getAttribute('aria-busy')==='true'"),'platform account request');
  assert.ok(await evaluate("!!document.querySelector('#tenant-select option[value=default]') && document.querySelector('#accounts-view').getClientRects().length>0 && !document.body.classList.contains('session-pending')"),'platform shell visible before account response');
 }finally{releaseAccounts();holdAccounts=null;}
 await waitFor(()=>evaluate("document.querySelector('#accounts-view')?.getAttribute('aria-busy')==='false'"),'platform account directory');
 replies['/api/session']={...session,role:'MEMBER',permissions:[],managedNavigation:true,canReturnToPlatform:true,
  connectionStatusAvailable:true,realtime:true,tenantChoices:[{...tenant,tenantAdministrator:true}],managedTenants:[tenant]};
 replies['/api/tenants/default/tasks']={tenantId:'default',revision:'r1',tasks:[]};
 replies['/api/tenants/default/connections']={tenantId:'default',revision:'r1',connections:[]};
 replies['/api/tenants/default/settings']={formatVersion:3,revision:'r1',tenantRoles:['CHANGE_APPROVER'],tenantPermissions:['WORKSPACE_WRITE_APPROVE'],
  assignablePermissions:['WORKSPACE_WRITE_APPROVE'],tenantFilePermissions:['FILE_USER','FILE_MANAGER','FILE_DOWNLOADER'],
  assignableFiles:['FILE_USER','FILE_MANAGER','FILE_DOWNLOADER'],resourceChoices:{WORKSPACE_WRITE_APPROVE:['reporting']},
  tenant:{name:'Default',status:'ACTIVE',members:{'layout-admin':['TENANT_ADMIN'],reader:['TENANT_MEMBER']},loginMethods:['TOKEN']}};
 await cdp('Emulation.setDeviceMetricsOverride',{width:1324,height:760,deviceScaleFactor:1,mobile:false});
 await evaluate("document.querySelector('#tenant-trigger').click()");
 assert.ok(await evaluate(`(() => {
  const rect=id=>document.getElementById(id).getBoundingClientRect();
  const menu=rect('tenant-menu'),trigger=rect('tenant-trigger');
  return menu.bottom<=trigger.top&&menu.top>=0&&trigger.bottom<=innerHeight&&trigger.top>innerHeight/2&&trigger.left<30;
 })()`),'desktop tenant picker opens above the sidebar footer');
 assert.ok(await evaluate("document.querySelector('#tenant-menu').getClientRects().length>0 && !document.querySelector('#inbox-toggle').hidden"));
 await evaluate("document.querySelector('#tenant-menu button:last-child').click()");
 await waitFor(()=>evaluate("location.pathname==='/t/default/tasks'&&!!document.querySelector('#tenant-settings-nav:not(.hidden)')"),'tenant sidebar');
 assert.ok(await evaluate("!document.querySelector('#inbox-toggle').hidden && document.querySelector('#tenant-current').textContent==='默认租户'"));
 async function clickVisible(id){
  const point=await evaluate(`(() => {
   const el=document.getElementById('${id}');
   el.scrollIntoView({block:'center'});
   const box=el.getBoundingClientRect();
   return {x:box.left+box.width/2,y:box.top+box.height/2};
  })()`);
  for(const type of ['mousePressed','mouseReleased'])
   await cdp('Input.dispatchMouseEvent',{type,...point,button:'left',clickCount:1});
 }
 for(const id of ['tasks','connections','managed-files','query-workspace','adapters','operations','audit','tenant-settings']){
  assert.ok(await evaluate(`document.querySelector('#${id}-nav:not(.hidden):enabled')?.getClientRects().length>0`),id+' tenant admin menu');
 }
 replies['/api/tenants/default/capabilities']=[];
 replies['/api/tenants/default/files']={files:[]};
 replies['/api/tenants/default/audit']={items:[],events:[]};
 failNextAuditScript=true;
 for(const id of ['managed-files','adapters','audit']){
  await clickVisible(id+'-nav');
  if(id==='audit'){
   await waitFor(()=>evaluate("!!document.querySelector('#module-status:not([hidden]) button')"),'module retry');
   await evaluate("document.querySelector('#module-status button').click()");
  }
  await waitFor(()=>evaluate(`document.querySelector('#${id}-view').getClientRects().length>0`),id+' page');
  assert.ok(await evaluate("!document.querySelector('#inbox-toggle').hidden"),id+' keeps inbox');
 }
 await clickVisible('operations-nav');
 assert.ok(await evaluate("document.querySelector('#operations-view [data-operator-manual]').pathname.startsWith('/api/tenants/default/operations/')"));
 failNextWorkspace=true;
 await clickVisible('query-workspace-nav');
 await waitFor(()=>evaluate("!!document.querySelector('#module-status:not([hidden]) button')"),'workspace retry');
 assert.equal(failNextWorkspace,false);
 await evaluate("document.querySelector('#module-status button').click()");
 await waitFor(()=>evaluate("!!document.querySelector('#query-workspace-view:not(.hidden)') && !!window.RivomeshSqlEditor"),'administrator workspace');
 await clickVisible('connections-nav');
 assert.ok(await evaluate("document.querySelector('#connections-view').getClientRects().length>0"),'connections visible');
 async function checkSettingsNavigation(){
  await clickVisible('tenant-settings-nav');
  await waitFor(()=>evaluate("!!document.querySelector('#tenant-settings-view:not(.hidden) #policy-id')"),'tenant settings loaded');
  assert.ok(await evaluate("!document.querySelector('dialog[open]')"),'sidebar is not blocked');
  for(const width of [390,1324]){
   await cdp('Emulation.setDeviceMetricsOverride',{width,height:760,deviceScaleFactor:1,mobile:false});
   assert.ok(await evaluate(`(() => {
    const panel=document.querySelector('#tenant-settings-body');
    const options=[...panel.querySelectorAll('.account-toolbar [data-picker-value]')];
    return panel.scrollWidth<=panel.clientWidth+1&&options.length===4&&options.every(input=>!input.disabled&&input.getBoundingClientRect().height===16);
   })()`),'role picker fits and exposes approval and files at '+width);
  }
  await evaluate("document.querySelector('#tenant-settings-body .tenant-tabs button').click()");
  assert.ok(await evaluate(`(() => {
   const boxes=[...document.querySelectorAll('#tenant-settings-body .tenant-basic :is(input,select)')].map(e=>e.getBoundingClientRect());
   return boxes.length===3&&boxes.every(box=>box.height===40&&box.top===boxes[0].top);
  })()`),'tenant status and fields align');
  await clickVisible('connections-nav');
  assert.ok(await evaluate("document.querySelector('#connections-view').getClientRects().length>0"),'switch directly from settings');
 }
 await checkSettingsNavigation();
 await clickVisible('tasks-nav');
 assert.ok(await evaluate("document.querySelector('#tenant-view').getClientRects().length>0"),'tenant navigation after settings');
 // An organization member has no platform permissions or return-to-platform flag.
 replies['/api/session']={id:'org-member',displayName:'Tenant administrator',role:'MEMBER',permissions:[],
  connectionStatusAvailable:true,tenantChoices:[{...tenant,queryAvailable:true}],managedTenants:[{id:'default',name:'Default'}]};
 replies['/api/tenants/default/query-connections']={connections:[
  {id:'reports',name:'Reporting',revision:'r1',product:'OPENGAUSS'}]};
 replies['/api/tenants/default/connections/reports/query-profile']={profile:{state:'ACTIVE',usesConnectionCredential:true,
  executor:'local',connectionRevision:'r1',profileRevision:'r1'}};
 replies['/api/tenants/default/connections/reports/query-catalog']={database:'postgres',
  relations:[{schema:'sales',name:'orders',columns:[]}]};
 replies['/api/tenants/default/tasks'].canImport=true;
 replies['/api/tenants/default/tasks'].tasks=[{...task,revision:'r1',canDiagnose:true,actions:['CHECK','STOP','PAUSE'],
  connectionBindings:{source:{id:'orders-source'},targets:{pg:{id:'orders-target'}}}},
  {...task,id:'archived',desired:'ARCHIVED',workerState:'STOPPED'},
  {...task,id:'loading',status:{...task.status,phase:'TARGET_SNAPSHOT',table_count:4,snapshot_rows:'100',
   snapshotAcknowledgments:{pg:2},snapshotAcknowledgedRows:{pg:'50'}}}];
 replies['/api/tenants/default/task-connection-options']={connections:[
  {id:'orders-source',name:'Source',product:'POSTGRESQL',roles:['SOURCE'],revision:'v1'},
  {id:'orders-target',name:'Target',product:'POSTGRESQL',roles:['SINK'],revision:'v2'}]};
 await cdp('Page.navigate',{url:await evaluate("location.origin+'/'")});
 await waitFor(()=>evaluate("document.querySelector('#tenant-tasks')?.textContent.includes('orders-source → orders-target')"),'direct tenant login');
 for(const id of ['tasks','connections','managed-files','query-workspace','adapters','operations','audit','tenant-settings'])
  assert.ok(await evaluate(`document.querySelector('#${id}-nav:not(.hidden):enabled')?.getClientRects().length>0`),id+' direct tenant menu');
 for(const width of [390,1324]){
  await cdp('Emulation.setDeviceMetricsOverride',{width,height:760,deviceScaleFactor:1,mobile:false});
  assert.ok(await evaluate(`(() => {
   const row=document.querySelector('#tenant-tasks [data-task-id=layout]');
   const rect=selector=>row.querySelector(selector).getBoundingClientRect();
   return row.querySelector('details').open&&row.scrollWidth<=row.clientWidth+1
    &&row.textContent.split('orders-source → orders-target').length===2
    &&Math.abs(rect('summary').left-rect('.task-list-identity').left)<1
    &&Math.abs(rect('details > div').left-rect('summary').left)<1
    &&[...row.querySelectorAll('.tenant-task-controls button')].every(button=>{
     const box=button.getBoundingClientRect();
     return box.left>=rect('summary').left-1&&box.right<=rect('.task-list-arrow').right+1;
    })
    &&(innerWidth<819
     ?Math.abs(rect('.tenant-task-controls button').left-rect('summary').left)<1
     :Math.abs(rect('.tenant-task-controls button:last-child').right-rect('.task-list-arrow').right)<1);
  })()`),'tenant subscription and card alignment at '+width);
 }
 assert.ok(await evaluate("!!document.querySelector('#tenant-tasks [data-workspace-metrics=subscription]')"));
 assert.ok(await evaluate("!document.querySelector('#nodes-nav:not(.hidden),#accounts-nav:not(.hidden),#system-settings-nav:not(.hidden)')"));
 assert.ok(await evaluate("!!document.querySelector('#tenant-tasks .task-progress-track.flowing')"));
 assert.ok(await evaluate("['tenant-new','tenant-import'].every(id=>document.querySelector('#'+id+':enabled').getClientRects().length>0)"));
 assert.equal(await evaluate("document.querySelector('#tenant-tasks .measured .task-progress-fill').style.width"),'50%');
 assert.equal(await evaluate("document.querySelector('#total-count').textContent"),'2');
 await evaluate("const filter=document.querySelector('#task-filter');filter.elements.archive.value='ALL';filter.elements.q.value='ARCH';filter.requestSubmit()");
 assert.equal(await evaluate("document.querySelector('#tenant-tasks li:only-child')?.dataset.taskId"),'archived');
 await clickVisible('clear-task-filter');
 assert.equal(await evaluate("document.querySelectorAll('#tenant-tasks .task-status-badge').length"),2);
 // Check native modal focus and scroll restoration on a real, scrolled tenant list.
 const tenantRows=replies['/api/tenants/default/tasks'].tasks;
 const running=tenantRows[0];
 replies['/api/tenants/default/tasks/layout/actions']={taskId:'layout',action:'PAUSE',desired:'PAUSED'};
 for(const width of [390,1324]){
  await cdp('Emulation.setDeviceMetricsOverride',{width,height:640,deviceScaleFactor:1,mobile:false});
  const top=await evaluate(`(() => {
   const button=document.querySelector('#tenant-tasks [data-tenant-action=PAUSE]');
   button.scrollIntoView({block:'center'});button.focus({preventScroll:true});
   const top=scrollY;button.click();return top;
  })()`);
  assert.ok(top>0);
  assert.ok(await evaluate(`(() => {
   const dialog=document.querySelector('#task-confirm[open]');
   return dialog&&dialog.scrollWidth<=dialog.clientWidth+1&&dialog.contains(document.activeElement)
    &&dialog.querySelector('#task-confirm-apply').getBoundingClientRect().right<=innerWidth;
  })()`),'task confirmation fits at '+width);
  if(width===390)await clickVisible('task-confirm-cancel');
  else{
   tenantRows[0]={...running,revision:'r2',desired:'PAUSED',workerState:'STOPPED',
    status:{...running.status,run_state:'PAUSED'},actions:['RESUME','STOP']};
   await clickVisible('task-confirm-apply');
   await waitFor(()=>evaluate("!!document.querySelector('#tenant-tasks [data-tenant-action=RESUME]:enabled')"),'pause acknowledgement');
  }
  assert.ok(await evaluate("!document.getElementById('task-confirm')"));
  assert.equal(await evaluate('scrollY'),top,'task action keeps scroll position at '+width);
 }
 tenantRows[0]=running;
 await cdp('Emulation.setDeviceMetricsOverride',{width:1324,height:760,deviceScaleFactor:1,mobile:false});
 replies['/api/tenants/default/tasks/layout']={tenantId:'default',revision:'r1',tasks:[
  {...task,status:{...task.status,maxBytes:'4096',pendingBytes:'512',identityBytes:'128',snapshotBytes:'384'}}]};
 await evaluate("document.querySelector('#tenant-tasks [data-task-id=layout] .task-card').click()");
 await waitFor(()=>evaluate("document.querySelector('#tenant-detail progress[max=\"4096\"]')?.value===1024"),'journal storage');
 await clickVisible('tenant-list-back');
 await clickVisible('tenant-new');
 await waitFor(()=>evaluate("document.querySelector('#delegated-task-form select')?.value==='orders-source'"),'tenant source options');
 await key('Escape',27);
 await waitFor(()=>evaluate("!document.querySelector('dialog[open]')"),'task form dismissed');
 await checkSettingsNavigation();
 await clickVisible('query-workspace-nav');
 await waitFor(()=>evaluate("document.querySelector('#sql-object-tree').textContent.includes('sales')"),'tenant workspace catalog');
 assert.ok(await evaluate("document.querySelector('#sql-workspace-changes').hidden"),'read access does not enable writes');
 for(const width of [375,768,1280]){
  await cdp('Emulation.setDeviceMetricsOverride',{width,height:760,deviceScaleFactor:1,mobile:false});
  await evaluate('new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(()=>resolve(true))))');
  assert.ok(await evaluate("document.documentElement.scrollWidth<=innerWidth+1"),'workspace width '+width);
 }
 process.stdout.write('PASS workspace, dialog layouts, tenant navigation, focus and reduced motion in Chromium\n');
}finally{
 await chrome?.close();
 await new Promise(done=>server.close(done));
 await rm(profile,{recursive:true,force:true});
}
