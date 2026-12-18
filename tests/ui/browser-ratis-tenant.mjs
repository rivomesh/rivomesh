// Launched by TenantPostgresRecoveryTest against three disposable loopback peers.
import {createServer,request} from 'node:http';
import {existsSync,writeFileSync} from 'node:fs';
import {once} from 'node:events';
import {launchChrome,waitFor} from './chromium.mjs';
import assert from 'node:assert/strict';

const [origin,profile,...nodes]=process.argv.slice(2);
assert.equal(nodes.length,3);
for(const url of [origin,...nodes])assert.match(url,/^http:\/\/127\.0\.0\.1:\d+$/);
let peer=0;
const proxy=createServer((incoming,response)=>{
 const upstream=request(nodes[peer]+incoming.url,{method:incoming.method,headers:incoming.headers},reply=>{
  response.writeHead(reply.statusCode,reply.headers);
  reply.pipe(response);
 });
 upstream.on('error',()=>{if(!response.headersSent)response.writeHead(502);response.end();});
 response.on('close',()=>upstream.destroy());
 incoming.pipe(upstream);
});
proxy.listen(Number(new URL(origin).port),'127.0.0.1');
await once(proxy,'listening');
try{
 const browser=await launchChrome(process.env.RIVOMESH_CHROME,profile);
 try{
  const {cdp,evaluate}=browser;
  const visible=id=>'!!document.getElementById('+JSON.stringify(id)+')?.getClientRects().length';
  const click=id=>evaluate('document.getElementById('+JSON.stringify(id)+').click()');
  await cdp('Page.navigate',{url:origin+'/'});
  await waitFor(()=>evaluate(visible('login-password-form')),'password login');
  await evaluate(`document.getElementById("login-account").value="initial-admin";
    document.getElementById("login-password").value=${JSON.stringify(process.env.TEST_PASSWORD)};
    document.getElementById("login-password-form").requestSubmit()`);
  await waitFor(()=>evaluate(visible('tenant-trigger')),'platform session');
  peer=1;
  await click('tenant-trigger');
  await waitFor(()=>evaluate(visible('tenant-menu')),'tenant menu');
  await evaluate('document.querySelector("#tenant-menu button:last-of-type").click()');
  const task='document.getElementById("tenant-tasks")?.textContent.includes("orders_recovery")';
  await waitFor(()=>evaluate(task),'tenant task on B');
  peer=2;
  await evaluate('window.beforeReload=true');
  await cdp('Page.reload',{ignoreCache:true});
  await waitFor(()=>evaluate('!window.beforeReload && '+task),'restored tenant session on C');
  for(const id of ['connections-nav','tenant-settings-nav','tasks-nav']){
   await waitFor(()=>evaluate(visible(id)),'navigation '+id);
   await click(id);
   await waitFor(()=>evaluate('document.getElementById('+JSON.stringify(id)+').classList.contains("active")'),'active '+id);
  }
  assert.equal(await evaluate('document.getElementById("login-dialog").open'),false);
  for(const identity of ['reader','empty','manager']){
   peer=0;
   await cdp('Page.navigate',{url:'about:blank'});
   await waitFor(()=>evaluate("location.href==='about:blank'"),'unload previous session');
   await cdp('Network.clearBrowserCookies');
   await cdp('Storage.clearDataForOrigin',{origin,storageTypes:'all'});
   await cdp('Page.navigate',{url:origin+'/'});
   await waitFor(()=>evaluate(visible('login-method-toggle')),'login methods '+identity);
   if(!await evaluate(visible('token')))await click('login-method-toggle');
   await waitFor(()=>evaluate(visible('token')),'token login '+identity);
   await evaluate(`document.getElementById('token').value=${JSON.stringify(process.env['TEST_'+identity])};
     document.getElementById('login-form').requestSubmit()`);
   await waitFor(()=>evaluate("document.getElementById('session-info')?.textContent.includes('"+identity+"')"),'session '+identity);
   peer=1;
   await evaluate('window.beforeReload=true');
   await cdp('Page.reload',{ignoreCache:true});
   await waitFor(()=>evaluate("!window.beforeReload && document.getElementById('session-info')?.textContent.includes('"+identity+"')"),'reload '+identity);
   if(identity!=='empty')await waitFor(()=>evaluate(task),'task visibility '+identity);
   assert.equal(await evaluate(visible('tenant-settings-nav')),identity==='manager');
   peer=2;
   const access=await evaluate(`(async()=>{
    const headers={'X-Rivomesh-Tenant':'default'};
    const context=await (await fetch('/api/session/tenants/default',{headers})).json();
    const get=path=>fetch('/api/tenants/default/tasks/orders_recovery'+path,
      {headers:{...headers,'X-Authorization-Revision':context.revision}});
    const detail=await get('');
    const config=await get('/configuration');
    const body=await detail.json();
    return [detail.status,config.status,body.tasks?.[0]?.actions?.includes('START')||false];
   })()`);
   // A member without task visibility cannot discover the configuration resource.
   assert.deepEqual(access,identity==='manager'?[200,200,true]:identity==='reader'?[200,403,false]:[403,404,false],identity);
  }
  // Keep the manager cookie and the same browser origin while B leaves the group.
  peer=1;
  assert.equal(await evaluate("fetch('/api/session').then(r=>r.status)"),200);
  peer=2;
  writeFileSync(profile+'.stop-b','',{flag:'wx'});
  await waitFor(()=>existsSync(profile+'.ready-ac'),'two surviving peers',45);
  await evaluate('window.beforeReload=true');
  await cdp('Page.reload',{ignoreCache:true});
  await waitFor(()=>evaluate('!window.beforeReload && '+task),'tasks after B shutdown',30);
  assert.equal(await evaluate(visible('tenant-settings-nav')),true);
  peer=0;
  assert.equal(await evaluate("fetch('/api/session').then(r=>r.status)"),200);
  console.log('PASS Chromium login A, tenant switch B, reload and navigation C, administrator, reader and ungranted member');
 }finally{await browser.closeGracefully();}
}finally{proxy.close();proxy.closeAllConnections();}
