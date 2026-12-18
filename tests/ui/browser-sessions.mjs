import assert from 'node:assert/strict';
import {createHash, randomBytes} from 'node:crypto';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {mkdir, mkdtemp, readFile, rm, writeFile} from 'node:fs/promises';
import {createServer} from 'node:net';
import {join, resolve} from 'node:path';
import {launchChrome, waitFor} from './chromium.mjs';

const [artifactPath, outputPath, executable]=process.argv.slice(2);
assert(artifactPath&&outputPath&&executable,
 'Usage: node tests/ui/browser-sessions.mjs <artifact> <output> <Chrome executable>');
const artifact=resolve(artifactPath),output=resolve(outputPath);
await mkdir(output,{recursive:true});
const fixture=await mkdtemp(join(output,'session-'));
const profile=join(fixture,'browser');
const config=join(fixture,'platform.json');
const auth=randomBytes(32).toString('hex');
const reservation=createServer();
await new Promise((done,reject)=>reservation.once('error',reject).listen(0,'127.0.0.1',done));
const port=reservation.address().port;
await new Promise(done=>reservation.close(done));
const url='http://127.0.0.1:'+port;
await writeFile(config,JSON.stringify({bind:'127.0.0.1',port,authToken:'${RM_TEST_TOKEN}',tasksDirectory:join(fixture,'tasks'),
 dataDirectory:join(fixture,'data'),sessions:{secureCookie:false},autoStart:false}),{mode:0o600});

let app,browser;
const report={status:'FAIL',artifactSha256:createHash('sha256').update(await readFile(artifact)).digest('hex'),checks:[]};
function accept(description){
 report.checks.push(description);
 console.log('PASS '+description);
}
async function start(){
 const java=process.env.JAVA_HOME?join(process.env.JAVA_HOME,'bin','java'):'java';
 app=spawn(java,['-Xmx192m','-jar',artifact,'serve',config],
  {env:{...process.env,RM_TEST_TOKEN:auth},stdio:'ignore'});
 await waitFor(async()=>(await fetch(url+'/readyz')).ok,'controller readiness');
}
async function stop(){
 if(app&&app.exitCode===null&&app.signalCode===null){
  app.kill('SIGTERM');
  await once(app,'exit');
 }
 app=null;
}
async function open(){
 await rm(join(profile,'DevToolsActivePort'),{force:true});
 browser=await launchChrome(executable,profile);
 report.browser=browser.version;
 await browser.cdp('Page.navigate',{url});
}
async function close(){
 if(!browser)return;
 await browser.closeGracefully();
 browser=null;
}
async function signIn(){
 await waitFor(()=>browser.evaluate('document.querySelector("#login-dialog")?.open'),'sign-in form');
 await browser.evaluate('document.querySelector("#token").focus()');
 await browser.cdp('Input.insertText',{text:auth});
 await browser.key('Enter',13);
 return waitFor(async()=>browser.evaluate(`(async()=>{
  if(document.querySelector('#login-dialog')?.open)return null;
  const response=await fetch((document.querySelector('meta[name=rivomesh-base-path]')?.content||'')+'/api/session');
  return response.ok?(await response.json()).csrfToken:null;
 })()`),'session after sign-in');
}

try {
 await start();
 await open();
 await signIn();
 await waitFor(()=>browser.evaluate('document.querySelector("#accounts-nav")?.disabled === false'),
  'signed-in management controls');
 await browser.evaluate('document.querySelector("#accounts-nav").click()');
 await browser.evaluate("document.querySelector('#system-settings-nav').click()");
 await waitFor(()=>browser.evaluate("!!document.querySelector('#node-settings-fields [name=workerHeapMiB]')"),
  'inline runtime settings');
 for(const width of [1280,390]){
  await browser.cdp('Emulation.setDeviceMetricsOverride',{width,height:860,deviceScaleFactor:1,mobile:false});
  const layout=await browser.evaluate(`(()=>{
   const panel=document.querySelector('#system-settings-runtime');
   const content=panel.querySelector('.node-settings-content');
   const metrics=panel.querySelector('#node-settings-runtime-values');
   const form=panel.querySelector('#node-settings-fields');
   const first=form.querySelector('label');
   const second=first.nextElementSibling;
   return {inset:parseFloat(getComputedStyle(content).paddingLeft),
    verticalGap:parseFloat(getComputedStyle(form).rowGap),
    sameRow:Math.abs(first.getBoundingClientRect().top-second.getBoundingClientRect().top)<1,
    fits:[panel,content,metrics,form].every(element=>element.scrollWidth<=element.clientWidth)};
  })()`);
  assert(layout.inset>=16&&layout.verticalGap>=16&&layout.fits);
  assert.equal(layout.sameRow,width===1280);
 }
 await browser.cdp('Emulation.clearDeviceMetricsOverride');
 accept('Inline node settings have panel padding and reflow on narrow screens');
 await browser.evaluate("document.querySelector('#settings-tab-organization').click()");
 await waitFor(()=>browser.evaluate('!document.querySelector("#accounts-sessions").classList.contains("hidden")'),
  'admin session settings');
 assert.deepEqual(await browser.evaluate(`fetch('/api/accounts').then(response=>response.json()).then(page=>page.oidcConfigurationBlockers)`),
  ['LOCAL_MANAGED_ACCOUNTS']);
 assert(await browser.evaluate(`(() => {
  const note=document.querySelector('#accounts-oidc-eligibility');
  return note.offsetWidth>0 && /本机|local|standalone/i.test(note.textContent) &&
   document.querySelector('#accounts-oidc').classList.contains('hidden');
 })()`));
 await browser.evaluate(`(()=>{
  document.querySelector('#settings-tab-session').click();
  const form=document.querySelector('#accounts-sessions-form');
  form.elements.rememberBrowser.checked=true;
  form.elements.idleSeconds.value='1200';
  form.elements.absoluteSeconds.value='21600';
  form.requestSubmit();
 })()`);
 await waitFor(()=>browser.evaluate('/已保存|settings saved/.test(document.querySelector("#accounts-sessions-result").textContent)'),
  'policy saved from the console');
 accept('Admin changes the browser retention and both time limits through the packaged console');
 await browser.evaluate("document.querySelector('#adapters-nav').click()");
 const productButton='[data-adapter-product=POSTGRESQL] .adapter-details-button';
 await waitFor(()=>browser.evaluate(`Boolean(document.querySelector('${productButton}'))`),'installed PostgreSQL card');
 for (const [width,language] of [[1280,'en'],[390,'zh-CN']]) {
  await browser.cdp('Emulation.setDeviceMetricsOverride',{width,height:720,deviceScaleFactor:1,mobile:false});
  await browser.evaluate(`if(document.documentElement.lang!==${JSON.stringify(language)})document.querySelector('#language').click()`);
  await browser.evaluate(`document.querySelector('${productButton}').focus()`);
  await browser.key('Enter',13);
  const dialog = await browser.evaluate(`(() => {
   const dialog=document.querySelector('.adapter-detail-dialog[open]'), bounds=dialog.getBoundingClientRect();
   const content=dialog.querySelector('.dialog-content');
   return {fits:bounds.left>=0&&bounds.right<=innerWidth&&content.scrollWidth===content.clientWidth,
    intro:dialog.querySelector('.adapter-product-overview p').textContent,
    support:dialog.querySelector('.adapter-product-support p').textContent,
    links:[...dialog.querySelectorAll('a')].map(link=>[link.href,link.target,link.rel]),
    onConsole:location.origin===${JSON.stringify(url)}};
  })()`);
  assert(dialog.fits&&dialog.onConsole);
  assert.match(dialog.intro,language==='en'?/logical replication/:/逻辑复制/);
  assert.match(dialog.support,language==='en'?/Independent companies/:/独立厂商/);
  assert.deepEqual(dialog.links,[
   ['https://www.postgresql.org/','_blank','noopener noreferrer'],
   ['https://www.postgresql.org/support/professional_support/','_blank','noopener noreferrer']
  ]);
  await browser.key('Escape',27);
  await waitFor(()=>browser.evaluate(`!document.querySelector('.adapter-detail-dialog[open]')&&document.activeElement.matches('${productButton}')`),
   'connector dialog returns focus');
 }
 await browser.cdp('Emulation.clearDeviceMetricsOverride');
 accept('Connector details show localized product and support information on desktop and mobile');
 await browser.evaluate('document.querySelector("#tasks-nav").click()');
 await browser.evaluate('document.querySelector("#logout").click()');
 await waitFor(()=>browser.evaluate('document.querySelector("#login-dialog")?.open'),'first logout');
 await waitFor(()=>browser.evaluate("(async()=> (await fetch('/api/session')).status===401)()"),
  'first logout revoked the session');
 const expected=await signIn();
 const {cookies}=await browser.cdp('Network.getCookies',{urls:[url]});
 assert(cookies.some(cookie=>cookie.name==='rivomesh-dev-session'&&cookie.httpOnly&&cookie.expires>Date.now()/1000));

 await close();
 await stop();
 await start();
 await open();
 await waitFor(()=>browser.evaluate(`(async()=>{
  const response=await fetch('/api/session');
  if(!response.ok)return false;
  const session=await response.json();
  return session.csrfToken===${JSON.stringify(expected)}&&!document.querySelector('#login-dialog')?.open;
 })()`),'remembered session after reopening Chrome and restarting the controller');
 accept('Chrome and the standalone controller restart with the same remembered session');
 await browser.evaluate('document.querySelector("#logout").click()');
 await waitFor(()=>browser.evaluate('document.querySelector("#login-dialog")?.open'),'second logout');
 await waitFor(async()=>browser.evaluate("(async()=> (await fetch('/api/session')).status===401)()"),
  'the controller confirms revocation');
 await close();
 await stop();
 await start();
 await open();
 await waitFor(()=>browser.evaluate('document.querySelector("#login-dialog")?.open'),'revocation after reopening');
 accept('Logout stays revoked after both restarts');

 await signIn();
 await browser.evaluate("document.querySelector('#system-settings-nav').click()");
 await browser.evaluate("document.querySelector('#settings-tab-access').click()");
 await waitFor(()=>browser.evaluate("document.querySelector('#node-browser-entry')?.offsetWidth>0"),
  'browser entry fields in node settings');
 const nextOrigin='http://localhost:'+port+'/rivomesh';
 const nextCallback=nextOrigin+'/auth/oidc/callback';
 await browser.evaluate(`(() => {
  const origin=document.querySelector('#node-public-origin');
  origin.value=${JSON.stringify(nextOrigin)};
  origin.dispatchEvent(new Event('input',{bubbles:true}));
  document.querySelector('#access-direct').click();
  document.querySelector('#access-http').click();
  document.querySelector('#access-check').click();
 })()`);
 await waitFor(()=>browser.evaluate(`document.querySelector('#access-preview').textContent.includes(${JSON.stringify(nextCallback)})`),
  'preflight shows the future callback');
 await browser.evaluate("document.querySelector('#access-publish').click()");
 await waitFor(()=>browser.evaluate("!!document.querySelector('#access-local-phase').textContent"),
  'public origin publication');
 assert(!await browser.evaluate(`document.querySelector('#node-active-callback').textContent.includes(${JSON.stringify(nextCallback)})`));
 await stop();
 await start();
 await browser.cdp('Page.navigate',{url:nextOrigin});
 await signIn();
 await browser.evaluate("document.querySelector('#system-settings-nav').click();document.querySelector('#settings-tab-access').click()");
 await waitFor(()=>browser.evaluate(`document.querySelector('#node-active-callback')?.textContent.includes(${JSON.stringify(nextCallback)})`),
  'new callback is effective after restart');
 accept('Browser entry preview and publication keep the current callback until controller restart');
 await browser.cdp('Page.navigate',{url});
 await signIn();
 assert.equal(await browser.evaluate("document.querySelector('meta[name=rivomesh-base-path]')?.content||''"),'');
 await browser.cdp('Page.navigate',{url:nextOrigin+'/'});
 await waitFor(()=>browser.evaluate("location.hostname==='localhost'&&document.querySelector('#system-settings-nav')?.getClientRects().length&&!document.querySelector('#login-dialog').open"),'primary login retained');
 assert.equal(await browser.evaluate("document.querySelector('meta[name=rivomesh-base-path]').content"),'/rivomesh');
 accept('The prefixed primary entry and direct IP root keep separate browser sessions');
 report.status='PASS';
} finally {
 await close();
 await stop();
 await rm(fixture,{recursive:true,force:true});
 await writeFile(join(output,'manifest.json'),JSON.stringify(report,null,2)+'\n',{mode:0o600});
}
