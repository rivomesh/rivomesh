// Run against an isolated candidate jar. Only child JVMs created here may be killed.
import {taskChecks} from './tenant-role-task-checks.mjs';
import {standaloneFixture} from './standalone-tenant-fixture.mjs';
import assert from 'node:assert/strict';
import {spawn,spawnSync} from 'node:child_process';
import {createHash,randomBytes,randomUUID} from 'node:crypto';
import {once} from 'node:events';
import {mkdirSync,mkdtempSync,writeFileSync,rmSync,realpathSync} from 'node:fs';
import {createServer,request} from 'node:http';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {createInterface} from 'node:readline';
import {launchChrome,waitFor} from './chromium.mjs';

const jar=realpathSync(process.argv[2]);
assert(process.env.RIVOMESH_CHROME);
const root=mkdtempSync(join(tmpdir(),'rm-election-'));
const ids=['a','b','c'],children=new Map(),votes=new Map(),errors=new Set();
const originFor=port=>'http://127.0.0.1:'+port;
const setup=randomBytes(32).toString('base64url'),password=randomUUID();
const commandKey=randomBytes(32).toString('base64');
let entry,browser;
const proxy=createServer((req,res)=>{
 const upstream=request(entry+req.url,{method:req.method,headers:req.headers},reply=>{
  res.writeHead(reply.statusCode,reply.headers);
  reply.pipe(res);
 });
 upstream.on('error',()=>{if(!res.headersSent)res.writeHead(502);res.end();});
 res.on('close',()=>upstream.destroy());
 req.pipe(upstream);
});
async function listen(server){
 server.listen(0,'127.0.0.1');
 await once(server,'listening');
 return server.address().port;
}
function leader(live){
 const first=votes.get(live[0]);
 return first&&live.includes(first.id)&&live.every(id=>votes.get(id)?.term===first.term&&
     votes.get(id)?.id===first.id)?first:null;
}
async function stop(id){
 const child=children.get(id);
 if(!child||child.exitCode!==null||child.signalCode!==null)return;
 const exit=once(child,'exit');
 child.kill('SIGKILL');
 await exit;
}
try{
 const origin=originFor(await listen(proxy));
 const reservations=Array.from({length:7},()=>createServer());
 const ports=await Promise.all(reservations.map(listen));
 const map=fn=>Object.fromEntries(ids.map((id,i)=>[id,fn(i)]));
 const peers=map(i=>ports[i]),nodes=map(i=>originFor(ports[i+3]));
 await Promise.all(reservations.map(s=>new Promise(resolve=>s.close(resolve))));
 function start(id){
  const config=join(root,id+'.json');
  writeFileSync(config,JSON.stringify({bind:'127.0.0.1',port:Number(new URL(nodes[id]).port),
   accessMode:'MANAGED',tasksDirectory:join(root,id,'tasks'),dataDirectory:join(root,id,'control'),
   sessions:{publicOrigin:origin,secureCookie:false,allowInsecureHttp:true},
   cluster:{id:'election-test',nodeId:id,heartbeatMillis:350,leaseMillis:8000,
    tenantNodes:map(()=>['default']),ratis:{peers,commandKey,managedAccess:true,bootstrapTenant:true,
     bootstrapCodeSha256:createHash('sha256').update(setup).digest('hex')}}}),{mode:0o600});
  votes.delete(id);
  const child=spawn('java',['-Xmx240m','-XX:ActiveProcessorCount=2','-jar',jar,'serve',config],
      {stdio:['ignore','pipe','pipe']});
  children.set(id,child);
  for(const input of [child.stdout,child.stderr])createInterface({input}).on('line',line=>{
   const match=/change Leader from \S+ to (null|[abc]) at term (\d+)/.exec(line);
   if(match&&children.get(id)===child)votes.set(id,{id:match[1],term:Number(match[2])});
   const code=/Exception: ([A-Z][A-Z_]{4,60})\b/.exec(line);
   if(code)errors.add(code[1]);
  });
 }
 const ready=async id=>(await fetch(nodes[id]+'/readyz',{signal:AbortSignal.timeout(2000)})).ok;
 for(const id of ids)start(id);
 await waitFor(async()=>leader(ids)&&(await Promise.all(ids.map(ready))).every(Boolean),'initial majority',45);
 const initial=leader(ids);
 entry=nodes[initial.id];
 const claim=await fetch(origin+'/api/setup',{method:'POST',headers:{Origin:origin,'Content-Type':'application/json'},
    body:JSON.stringify({id:'initial-admin',code:setup,password})});
 assert.equal(claim.status,201);
 const roles={manager:'TENANT_ADMIN',viewer:'TENANT_VIEWER',operator:'TASK_OPERATOR',
  developer:'DATA_DEVELOPER',approver:'CHANGE_APPROVER',auditor:'TENANT_AUDITOR',
  downloader:'FILE_DOWNLOADER',uploader:'FILE_MANAGER',consumer:'FILE_USER',customreader:'read_tasks',empty:'TENANT_MEMBER'};
 const members={'initial-admin':['TENANT_ADMIN']},tokens={},sessions={};
 const login=await fetch(origin+'/api/session/password',{method:'POST',headers:{Origin:origin,
   'Content-Type':'application/json'},body:JSON.stringify({id:'initial-admin',password})});
 assert.equal(login.status,200);
 const admin={Origin:origin,Cookie:login.headers.get('set-cookie').split(';')[0],
   'X-CSRF-Token':(await login.json()).csrfToken,'Content-Type':'application/json'};
 async function checkNodeReads(peers){
  for(const id of peers){
   for(const path of ['diagnostics?limit=20','metrics?metric=running_workers&days=7']){
    const response=await fetch(origin+'/api/nodes/'+id+'/'+path,{headers:admin});
    const body=await response.json();
    assert.equal(response.status,200,id+' '+path+' '+(body.code??body.error));
    assert.equal(body.nodeId,id);
   }
  }
  console.log('PASS node diagnostics and metrics',peers.length);
 }
 await checkNodeReads(ids);
 async function grant(path,method,body,status,base=origin,auth=admin){
  const result=await fetch(base+'/api/accounts',{headers:auth});
  assert.equal(result.status,200);
  const expectedRevision=(await result.json()).revision;
  const response=await fetch(base+path,{method,headers:{...auth,'Content-Type':'application/json','X-Request-ID':randomUUID()},
    body:JSON.stringify({...body,expectedRevision})});
  if(response.status!==status){
   const error=await response.json();
   assert.fail(path+' '+response.status+' '+String(error.code??error.error).match(/^[A-Z_]+$/));
  }
  await response.body.cancel();
 }
 async function platformChecks(base,auth,peers,rounds=1){
  const id='policy-editor',token=randomUUID();
  await grant('/api/accounts','POST',{id,role:'MEMBER',enabled:true,token},201,base,auth);
  const role=members=>grant('/api/accounts/roles/policy-editor','PUT',{name:'Policy editor',members,
    grants:[{permission:'SESSION_POLICY_MANAGE',scope:'ALL',resourceIds:[]}]},200,base,auth);
  const read=async(peer,status,change)=>{
   const response=await fetch(peer+'/api/session/settings',{method:change?'PUT':'GET',
    headers:{Authorization:'Bearer '+token,'X-Request-ID':randomUUID(),'Content-Type':'application/json'},
    body:JSON.stringify(change)});
   assert.equal(response.status,status,'custom policy role '+status);
   return response.json();
  };
  for(let round=0;round<rounds;round++){
   await role([id]);
   const before=await read(peers[0],200);
   const update={expectedRevision:before.revision,idleSeconds:1800,absoluteSeconds:round%2?10800:7200,rememberBrowser:false};
   const saved=await read(peers[1],200,update);
   assert.notEqual(saved.revision,before.revision);
   assert.equal(saved.absoluteSeconds,update.absoluteSeconds);
   assert.deepEqual(await read(peers[2],200),saved);
   const denied=await fetch(peers[2]+'/api/accounts',{headers:{Authorization:'Bearer '+token}});
   assert.equal(denied.status,403);
   await denied.body.cancel();
   await role([]);
   for(const peer of new Set(peers))await read(peer,403,{...update,expectedRevision:saved.revision,idleSeconds:1200});
   const current=await fetch(base+'/api/session/settings',{headers:auth});
   assert.equal((await current.json()).revision,saved.revision);
   peers.push(peers.shift());
  }
  console.log('PASS custom platform role policy update, isolation and revocation',rounds);
 }
 for(const [id,role] of Object.entries(roles)){
  tokens[id]=randomUUID();
  await grant('/api/accounts','POST',{id,role:'MEMBER',enabled:true,token:tokens[id]},201);
  members[id]=[role];
 }
 const policy={name:'Default',status:'ACTIVE',confirmed:true,loginMethods:['TOKEN','PASSWORD'],customRoles:{read_tasks:['TASK_READ']},members};
 await grant('/api/platform/tenants/default','PUT',policy,200);
 for(const [id,token] of Object.entries(tokens)){
  const response=await fetch(origin+'/api/session',{method:'POST',headers:{Origin:origin,Authorization:'Bearer '+token}});
  assert.equal(response.status,200,id);
  sessions[id]=response.headers.get('set-cookie').split(';')[0];
  await response.body.cancel();
 }
 async function access(id,base=origin,auth={Cookie:sessions[id]}){
  const headers={...auth,'X-Rivomesh-Tenant':'default'};
  const session=await fetch(base+'/api/session',{headers});
  assert.equal(session.status,200,id);
  const identity=await session.json();
  assert.equal(identity.id,id);
  headers['X-Authorization-Revision']=identity.tenantChoices[0].revision;
  const statuses=[];
  for(const route of ['settings','tasks','connections','audit?limit=1']){
   const response=await fetch(base+'/api/tenants/default/'+route,{headers});
   assert([200,403].includes(response.status),id+' '+route+' '+response.status);
   statuses.push(response.status);
   await response.body.cancel();
  }
  assert.equal(statuses[0],id==='manager'?200:403,id);
  return statuses;
 }
 const baseline={};
 for(const id of Object.keys(roles))baseline[id]=await access(id);
 async function menus(base,profile){
  const instance=await launchChrome(process.env.RIVOMESH_CHROME,join(root,profile));
  const {cdp,evaluate}=instance;
  const result={};
  try{
   for(const [id,token] of Object.entries(tokens)){
    await cdp('Page.navigate',{url:'about:blank'});
    await waitFor(()=>evaluate("location.href==='about:blank'"),'unload '+id);
    await cdp('Network.clearBrowserCookies');
    await cdp('Storage.clearDataForOrigin',{origin:base,storageTypes:'all'});
    await cdp('Page.navigate',{url:base+'/'});
    await waitFor(()=>evaluate('document.getElementById("login-dialog")?.open'),'login dialog '+id);
    const status=await evaluate(`fetch('/api/session',{method:'POST',credentials:'same-origin',
      headers:{Authorization:'Bearer '+${JSON.stringify(token)}}}).then(r=>r.status)`);
    assert.equal(status,200,id);
    await evaluate('window.beforeReload=true');
    await cdp('Page.reload',{ignoreCache:true});
    await waitFor(()=>evaluate(`!window.beforeReload && document.getElementById("session-info")?.textContent.includes(${JSON.stringify(id)})`),'role '+id);
    result[id]=await evaluate(`[...document.querySelectorAll('button.nav')].filter(n=>n.getClientRects().length)
     .map(n=>[n.id,n.disabled])`);
    assert.equal(result[id].some(([name,disabled])=>name==='tenant-settings-nav'&&!disabled),id==='manager',id);
   }
  }finally{await instance.closeGracefully();}
  return result;
 }
 let expectedMenus,expectedTasks;
 await standaloneFixture(root,jar,ports[6],async(base,auth)=>{
  for(const id of Object.keys(roles))
   await grant('/api/accounts','POST',{id,role:'MEMBER',enabled:true,token:tokens[id]},201,base,auth);
  const localMembers={...members,'legacy-admin':['TENANT_ADMIN']};
  delete localMembers['initial-admin'];
  await grant('/api/platform/tenants/default','PUT',{...policy,members:localMembers,loginMethods:['TOKEN']},200,base,auth);
  for(const id of Object.keys(roles))
   assert.deepEqual(await access(id,base,{Authorization:'Bearer '+tokens[id]}),baseline[id],id);
  const dir=join(root,'exports');
  mkdirSync(dir,{mode:0o700});
  async function snapshot(index,url,headers){
   const response=await fetch(url+'/api/accounts',{headers});
   assert.equal(response.status,200);
   writeFileSync(join(dir,index+'.json'),await response.text(),{mode:0o600});
  }
  function check(expected){
   const result=spawnSync('python3',['tools/ratis-account-preflight.py',dir],{encoding:'utf8'});
   assert.equal(result.status,expected,'directory preflight');
  }
  for(const [index,id] of ids.entries())await snapshot(index,nodes[id],admin);
  check(0);
  await snapshot(1,base,auth);
  check(1);
  expectedTasks=await taskChecks(base,tokens);
  expectedMenus=await menus(base,'standalone-profile');
  await platformChecks(base,auth,[base,base,base]);
  console.log('PASS matched three shared exports and blocked mixed authority');
  console.log('PASS standalone and cluster role access',Object.keys(roles).length);
 });
 browser=await launchChrome(process.env.RIVOMESH_CHROME,join(root,'profile'));
 const {evaluate,cdp}=browser;
 await cdp('Page.navigate',{url:origin+'/'});
 await waitFor(()=>evaluate('document.getElementById("login-password-form")?.getClientRects().length'),'login');
 await evaluate(`document.getElementById("login-account").value="initial-admin";
   document.getElementById("login-password").value=${JSON.stringify(password)};
   document.getElementById("login-password-form").requestSubmit()`);
 await waitFor(()=>evaluate('document.getElementById("tenant-trigger")?.getClientRects().length'),'tenant selection');
 await evaluate('document.getElementById("tenant-trigger").click()');
 await waitFor(()=>evaluate('document.querySelector("#tenant-menu button:last-of-type")?.getClientRects().length'),'default tenant');
 await evaluate('document.querySelector("#tenant-menu button:last-of-type").click()');
 const active='document.getElementById("tenant-settings-nav")?.getClientRects().length';
 await waitFor(()=>evaluate(active),'tenant settings');
 const elected=leader(ids);
 assert(elected,'No agreed leader before shutdown');
 assert.equal(elected.id,initial.id);
 const live=ids.filter(id=>id!==initial.id);
 await stop(initial.id);
 entry=nodes[live[0]];
 await waitFor(async()=>leader(live)?.term>elected.term&&(await Promise.all(live.map(ready))).every(Boolean),'new majority',35);
 console.log('PASS elected',leader(live).id,'after killing',initial.id);
 await evaluate('window.beforeReload=true');
 await cdp('Page.reload',{ignoreCache:true});
 await waitFor(()=>evaluate('!window.beforeReload && '+active),'tenant after election',25);
 assert.equal(await evaluate('document.getElementById("login-dialog").open'),false);
 for(const id of Object.keys(roles))assert.deepEqual(await access(id),baseline[id],id);
 assert.deepEqual(await taskChecks(origin,tokens,()=>{entry=nodes[live[1]];}),expectedTasks);
 console.log('PASS role task operations after election');
 assert.deepEqual(await menus(origin,'elected-profile'),expectedMenus);
 console.log('PASS role menus and enabled states after election');
 console.log('PASS preserved role access across election',Object.keys(roles).length);
 const api=(path,options={})=>evaluate(`(async()=>{
   const session=await (await fetch('/api/session')).json();
   const opts=${JSON.stringify(options)};
   const headers={'X-CSRF-Token':session.csrfToken,'Content-Type':'application/json','X-Request-ID':crypto.randomUUID()};
   const response=await fetch(${JSON.stringify(path)},{...opts,headers});
   return response.status;
 })()`);
 const accounts="fetch('/api/accounts').then(r=>r.json())";
 const revision=await evaluate(accounts+'.then(a=>a.revision)');
 assert.equal(await api('/api/accounts',{method:'POST',body:JSON.stringify({id:'after-election',role:'MEMBER',
    enabled:true,token:randomUUID(),expectedRevision:revision})}),201);
 const saved=accounts+'.then(a=>a.users.some(u=>u.id==="after-election"))';
 entry=nodes[live[1]];
 assert.equal(await evaluate(saved),true);
 start(initial.id);
 await waitFor(()=>ready(initial.id),'former leader rejoins',45);
 entry=nodes[initial.id];
 await waitFor(()=>evaluate(saved),'replicated write after restart');
 await checkNodeReads(ids);
 const rounds=Number(process.env.RIVOMESH_ROLE_TEST_ROUNDS??1);
 assert(Number.isSafeInteger(rounds)&&rounds>=1&&rounds<=100);
 await platformChecks(origin,admin,ids.map(id=>nodes[id]),rounds);
 const auditHeaders={Authorization:'Bearer '+tokens.auditor,'X-Rivomesh-Tenant':'default'};
 const auditContext=await fetch(origin+'/api/session/tenants/default',{headers:auditHeaders});
 auditHeaders['X-Authorization-Revision']=(await auditContext.json()).revision;
 members.auditor=['TENANT_MEMBER'];
 members.manager=['TENANT_MEMBER'];
 assert.equal(await api('/api/platform/tenants/default',{method:'PUT',
   body:JSON.stringify({...policy,expectedRevision:await evaluate(accounts+'.then(a=>a.revision)')})}),200);
 for(const id of live){
  const revoked=await fetch(nodes[id]+'/api/tenants/default/settings',
    {headers:{Cookie:sessions.manager,'X-Rivomesh-Tenant':'default'}});
  assert([401,403].includes(revoked.status),'revoked admin access '+revoked.status);
  await revoked.body.cancel();
  const exported=await fetch(nodes[id]+'/api/tenants/default/audit/export?limit=10',{headers:auditHeaders});
  assert([401,403,409].includes(exported.status),'revoked export '+exported.status);
  assert.equal((await exported.json()).events,undefined);
 }
 console.log('PASS revoked tenant administrator on both surviving peers');
 assert.equal(await api('/api/session/logout',{method:'POST'}),200);
 for(const id of live){
  entry=nodes[id];
  assert.equal(await evaluate("fetch('/api/session').then(r=>r.status)"),401);
 }
 console.log('PASS same cookie, tenant navigation, replicated write, restart and logout');
} catch(error){
 console.error('Peer election observations',Object.fromEntries(votes),'codes',[...errors]);
 throw error;
} finally {
 await browser?.closeGracefully();
 proxy.close();proxy.closeAllConnections();
 await Promise.all(ids.map(stop));
 rmSync(root,{recursive:true,force:true});
}
