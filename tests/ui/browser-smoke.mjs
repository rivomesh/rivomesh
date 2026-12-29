import assert from 'node:assert/strict';
import {createHash, randomBytes} from 'node:crypto';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {mkdir, mkdtemp, readFile, rm, writeFile} from 'node:fs/promises';
import {createServer} from 'node:net';
import {join, resolve} from 'node:path';
import {setTimeout as delay} from 'node:timers/promises';
import {verifyAppearance} from './appearance-cases.mjs';

const [artifactInput, outputInput, chrome]=process.argv.slice(2);
assert(artifactInput&&outputInput&&chrome,'Usage: node tests/ui/browser-smoke.mjs <artifact> <output> <Chrome executable>');
const artifact=resolve(artifactInput);
const output=resolve(outputInput);
await mkdir(output,{recursive:true});
const fixture=await mkdtemp(join(output,'fixture-'));
const tasks=join(fixture,'tasks');
await mkdir(tasks);
const auth=randomBytes(32).toString('hex');
const binder=createServer();
await new Promise((done,reject)=>binder.once('error',reject).listen(0,'127.0.0.1',done));
const port=binder.address().port;
await new Promise(done=>binder.close(done));
const url='http://127.0.0.1:'+port;
const config=join(fixture,'platform.json');
await writeFile(config,JSON.stringify({bind:'127.0.0.1',port,authToken:'${RM_BROWSER_TOKEN}',tasksDirectory:tasks,
  dataDirectory:join(fixture,'data'),sessions:{secureCookie:false},autoStart:false,pollMillis:300}),{mode:0o600});
const children=[];
const manifest={artifactSha256:createHash('sha256').update(await readFile(artifact)).digest('hex'),status:'FAIL',checks:[]};
let socket;

function launch(binary,args,env=process.env){
  const child=spawn(binary,args,{stdio:'ignore',env});
  children.push(child);
  child.on('error',()=>{});
  return child;
}
async function waitFor(test,label){
  for(let i=0;i<100;i++){
    try{const result=await test();if(result)return result;}catch{}
    await delay(100);
  }
  throw new Error('Timed out: '+label);
}
function passed(label){manifest.checks.push(label);console.log('PASS '+label);}
async function accept(response){assert(response.ok,'Unexpected HTTP '+response.status);return response.json();}

try{
  launch(process.env.JAVA_HOME?join(process.env.JAVA_HOME,'bin','java'):'java',
         ['-Xmx256m','-jar',artifact,'serve',config],{...process.env,RM_BROWSER_TOKEN:auth});
  await waitFor(async()=>(await fetch(url+'/healthz')).ok,'actual console server');
  const createFixture=async(id,serverId)=>accept(await fetch(url+'/api/tasks',{method:'POST',headers:{Authorization:'Bearer '+auth,
    'Content-Type':'application/json','X-Request-ID':'create-'+id},body:JSON.stringify({config:{
      formatVersion:1,pipelineId:id,nodeId:id,databases:['demo'],
      source:{type:'MYSQL',clusterId:id+'-source',username:'fixture',serverId},
      targets:[{id:'warehouse',product:'POSTGRESQL',url:'jdbc:postgresql://fixture.invalid/warehouse',
                username:'fixture',mappings:{demo:'browser_copy_'+serverId}}]}})}));

  await createFixture('browser-smoke',910099);
  const profile=join(fixture,'chrome');
  launch(chrome,['--headless','--remote-debugging-port=0','--user-data-dir='+profile,'--no-first-run','about:blank']);
  const debugPort=(await waitFor(()=>readFile(join(profile,'DevToolsActivePort'),'utf8'),'Chrome DevTools')).split('\n')[0];
  const debug='http://127.0.0.1:'+debugPort;
  manifest.browser=(await accept(await fetch(debug+'/json/version'))).Browser;
  const pages=await accept(await fetch(debug+'/json/list'));
  socket=new WebSocket(pages.find(page=>page.type==='page').webSocketDebuggerUrl);
  await once(socket,'open');
  const pending=new Map(),requests=new Set();
  let sequence=0;
  socket.onmessage=message=>{
    const event=JSON.parse(message.data);
    if(event.method==='Network.requestWillBeSent')requests.add(event.params.request.url);
    const request=pending.get(event.id);
    if(!request)return;
    pending.delete(event.id);clearTimeout(request.timeout);
    if(event.error)request.reject(new Error(event.error.message));else request.done(event.result);
  };
  function cdp(method,params={}){
    const id=++sequence;
    return new Promise((done,reject)=>{
      const timeout=setTimeout(()=>{pending.delete(id);reject(new Error(method+' timed out'));},20000);
      pending.set(id,{done,reject,timeout});
      socket.send(JSON.stringify({id,method,params}));
    });
  }
  async function evaluate(expression){
    const {result,exceptionDetails}=await cdp('Runtime.evaluate',{expression,returnByValue:true,awaitPromise:true});
    assert(!exceptionDetails,exceptionDetails?.text);
    return result.value;
  }
  async function key(name,code){
    const params={key:name,code:name,windowsVirtualKeyCode:code};
    await cdp('Input.dispatchKeyEvent',name==='Enter'?{...params,type:'keyDown',text:'\r'}:{...params,type:'rawKeyDown'});
    await cdp('Input.dispatchKeyEvent',{...params,type:'keyUp'});
  }
  async function clickPointer(selector){
    const {x,y}=await evaluate(`(()=>{
      const item=document.querySelector(${JSON.stringify(selector)});
      item.scrollIntoView({block:'nearest'});
      const bounds=item.getBoundingClientRect();
      return {x:bounds.x+bounds.width/2,y:bounds.y+bounds.height/2};
    })()`);
    for(const type of ['mousePressed','mouseReleased'])
      await cdp('Input.dispatchMouseEvent',{type,x,y,button:'left',clickCount:1});
  }
  async function viewport(width,height){
    await cdp('Emulation.setDeviceMetricsOverride',{width,height,deviceScaleFactor:1,mobile:false});
  }
  async function screenshot(name){
    const {data}=await cdp('Page.captureScreenshot',{format:'png'});
    await writeFile(join(output,name+'.png'),Buffer.from(data,'base64'));
  }

  await viewport(1280,900);
  await cdp('Page.navigate',{url});
  await waitFor(()=>evaluate('document.querySelector("#login-dialog")?.open'),'login dialog');
  assert.equal(await evaluate('document.activeElement.id'),'token');
  await key('Tab',9);
  assert.equal(await evaluate('document.activeElement.type'),'submit');
  await key('Tab',9);
  assert.equal(await evaluate('document.activeElement.id'),'token');
  await key('Escape',27);
  assert(await evaluate('document.querySelector("#login-dialog").open'));
  passed('Native Tab navigation stays in the login dialog and Escape keeps login required');
  await cdp('Input.insertText',{text:auth});
  assert.equal(await evaluate("document.querySelector('#token').value.length"),auth.length);
  await key('Enter',13);
  await waitFor(()=>evaluate('!document.querySelector("#login-dialog")?.open && !!document.querySelector(".task-card")'),
                'native login and task data');
  const state=await evaluate(`(async()=>({
    cleared:document.querySelector('#token').value==='',
    hidden:!document.cookie.includes('rivomesh') &&
      !JSON.stringify([localStorage,sessionStorage]).includes(${JSON.stringify(auth)}),
    auth:(await (await fetch('/api/session')).json()).authentication
  }))()`);
  assert.deepEqual(state,{cleared:true,hidden:true,auth:'COOKIE'});
  await cdp('Page.reload');
  await waitFor(()=>evaluate('!!document.querySelector(".task-card") && !document.querySelector("#login-dialog")?.open'),
                'cookie session restored after reload');
  passed('Actual token sign-in issues a cookie, clears the form, and restores the task after reload');
  await waitFor(()=>evaluate('typeof lastFrame === "number" && lastFrame > 0 && busy === null'),'live console ready');
  assert(await evaluate('liveSocket?.readyState===WebSocket.OPEN'),'WebSocket handshake and authenticated first frame');
  await evaluate(`window.liveModes=[];const originalSend=liveSocket.send.bind(liveSocket);
    liveSocket.send=value=>{window.liveModes.push(value);originalSend(value)};
    document.querySelector('#nodes-nav').click();document.querySelector('#tasks-nav').click();`);
  await waitFor(()=>evaluate("window.liveModes.includes('alerts') && window.liveModes.at(-1)==='tasks' && busy===null"),'switch live subscription');
  await delay(2500);
  await evaluate("performance.clearResourceTimings()");
  await delay(6700);
  const idle=await evaluate(`performance.getEntriesByType('resource').map(r=>new URL(r.name).pathname)
    .filter(path=>['/api/session','/api/tasks'].includes(path))`);
  assert.deepEqual(idle,[]);
  await evaluate("document.querySelector('#inbox-toggle').click()");
  assert(await evaluate("document.querySelector('#inbox-dialog').open"),'change inbox opens');
  await key('Escape',27);
  await evaluate("window.savedWS=window.WebSocket;window.WebSocket=class {constructor(){throw Error('upgrade blocked')}};liveRequest.abort()");
  await waitFor(()=>evaluate('lastFrame > 0 && !liveRequest?.signal.aborted && liveSocket===null'),'SSE fallback');
  await evaluate('window.WebSocket=window.savedWS;delete window.savedWS;liveRequest.abort()');
  await waitFor(()=>evaluate('lastFrame > 0 && liveSocket?.readyState===WebSocket.OPEN'),'WebSocket reconnect');
  passed('An idle console skips two polling cycles and restores the stream after disconnect');

  assert(await evaluate('!!window.RivomeshHandoff&&!document.querySelector("[data-handoff-task]")'));
  passed('Packaged handoff assessment UI loads while its task action remains hidden in standalone mode');

  await cdp('Network.enable');
  await evaluate(`document.querySelector('[data-task-id="browser-smoke"]').click()`);
  await waitFor(()=>evaluate(`!!document.querySelector('[data-worker-diagnostics]')?.getClientRects().length`),
                'visible diagnostics action in the task detail');
  await evaluate('document.querySelector("[data-worker-diagnostics]").click()');
  await waitFor(()=>evaluate('document.querySelector(".worker-diagnostics[open] section")?.textContent.includes("任务已创建")'),
                'diagnostic dialog and the stored creation event');
  const ax=await cdp('Accessibility.getFullAXTree');
  assert(ax.nodes.some(node=>node.role?.value==='dialog'&&node.name?.value==='诊断记录 · browser-smoke'));
  assert(ax.nodes.some(node=>node.role?.value==='combobox'&&node.name?.value==='查看范围'));
  await evaluate(`(()=>{
    const scope=document.querySelector(".worker-diagnostics select");
    scope.value="warehouse";scope.dispatchEvent(new Event("change"));
  })()`);
  await waitFor(async()=>[...requests].some(url=>new URL(url).searchParams.get('subscriptionId')==='warehouse')
    && await evaluate('document.querySelector(".worker-diagnostics section")?.textContent.includes("暂无诊断记录")'),
    'native destination-specific diagnostics request completes');
  await screenshot('capture-diagnostics');
  await key('Escape',27);
  assert(await evaluate('!document.querySelector(".worker-diagnostics")'));
  passed('Diagnostics has an accessible dialog and destination selector, routes target reads, and works through Enter and Escape');

  await evaluate('document.querySelector("[data-validation-catalog]").click()');
  await waitFor(()=>evaluate('document.querySelector(".validation-panel")?.textContent.includes("暂无留存报告")'),
                'native validation report catalog');
  await evaluate('window.reportSearchBeforeRefresh=document.querySelector("[data-validation-search]");window.reportSearchBeforeRefresh.focus()');
  await createFixture('external-update',910100);
  await waitFor(()=>evaluate("!!document.querySelector('[data-task-id=external-update]')"),'external task appeared');
  passed('A task created outside the browser appears through the real-time channel');
  await waitFor(()=>evaluate('!window.reportSearchBeforeRefresh.isConnected'),'an external task event refreshes the focused report control');
  assert(await evaluate('document.activeElement===document.querySelector("[data-validation-search]")'));
  await key('Enter',13);
  await waitFor(()=>evaluate('document.querySelector(".validation-report-search")?.open'),'report ID lookup dialog');
  assert.equal(await evaluate('document.activeElement.name'),'reportId');
  const reportAx=await cdp('Accessibility.getFullAXTree');
  assert(reportAx.nodes.some(node=>node.role?.value==='dialog'&&node.name?.value==='按报告 ID 打开'));
  await cdp('Input.insertText',{text:'bad/report-id'});
  await key('Enter',13);
  await waitFor(()=>evaluate('document.querySelector(".validation-report-search [role=alert]")?.textContent.includes("有效的报告 ID")'),
                'invalid ID remains local to the lookup form');
  await key('Escape',27);
  assert(await evaluate('!document.querySelector(".validation-report-search")'));
  passed('Report lookup retains keyboard focus through a live update, has an accessible dialog, validates typed input and closes with Escape');
  await evaluate('[...document.querySelectorAll(".validation-catalog-actions button")].find(button=>button.textContent==="返回最新报告").click()');
  passed('The workbench opens the real stored validation report catalog and returns to recent jobs');

  await evaluate('document.querySelector("#adapters-nav").click()');
  await waitFor(()=>evaluate(`document.querySelector('#adapter-list [data-adapter-product="ORACLE"]')
      ?.textContent.includes('单 PDB Flashback')`),'Oracle capability description in Chinese');
  await evaluate('document.querySelector("#language").click()');
  assert.equal(await evaluate('document.documentElement.lang'),'en');
  await evaluate('document.querySelector("#adapters-nav").click()');
  assert(await evaluate(`(()=>{
    const card=id=>document.querySelector('#adapter-list [data-adapter-product="'+id+'"]');
    return card('POSTGRESQL').textContent.includes('Reviewed local transaction')
      && card('KAFKA').textContent.includes('Skip transaction · Unavailable')
      && card('CLICKHOUSE').textContent.includes('Plan a new baseline manually')
      && card('ORACLE').textContent.includes('single-PDB Flashback');
  })()`));
  await waitFor(()=>evaluate("!!document.querySelector('#adapter-list [data-adapter-status=ASSESSMENT]')"),'static candidates');
  assert(await evaluate(`(async()=>{
    const cards=()=>[...document.querySelectorAll('#adapter-list article')];
    const rows=await fetch('/api/capabilities').then(response=>response.json());
    const ids=new Set(rows.filter(row=>row.registered).map(row=>row.id.startsWith('RABBITMQ_')?'RABBITMQ':row.id));
    const list=cards(),products=list.map(card=>card.dataset.adapterProduct);
    if (new Set(products).size!==list.length || !products.slice(0,ids.size).every(id=>ids.has(id))) return false;
    if (list[ids.size]?.dataset.adapterStatus!=='ROADMAP'||list.at(-1)?.dataset.adapterStatus!=='ASSESSMENT')return false;
    const logo=list.at(-1).querySelector('img');
    if(!logo||!(await fetch(logo.src)).ok)return false;
    if (['APACHE_CASSANDRA','NEO4J','JSON_LINES_NDJSON'].some(id=>ids.has(id))) return false;
    const filter=document.querySelector('[data-adapter-filter=NOSQL]');
    filter.focus();filter.click();
    if (!cards().some(card=>card.dataset.adapterProduct==='HBASE') || document.activeElement!==filter) return false;
    document.querySelector('#adapter-clear-filters').click();
    const button=document.querySelector('[data-adapter-product=POSTGRESQL] .adapter-details-button');
    button.click();
    const dialog=document.querySelector('.adapter-detail-dialog');
    if (!dialog?.querySelector('.adapter-product-overview p')?.textContent.includes('object-relational')) return false;
    if (!dialog.querySelector('a[href="https://www.postgresql.org/support/professional_support/"]')) return false;
    dialog.querySelector('button').click();
    return (await fetch(document.querySelector('#adapter-roadmap-guide').href)).ok;
  })()`), 'Installed products precede static candidates without duplicates');
  passed('The capability page lists registered connectors and shows packaged product details');
  await evaluate('document.querySelector("#tasks-nav").click()');
  passed('The packaged console translates native capability scope and shows SQL and non-SQL recovery gates');
  assert(await evaluate(`(async()=>{
    const response=await fetch('/api/connection-products');
    if(!response.ok)return false;
    const products=await response.json(),gauss=products.find(product=>product.id==='GAUSSDB');
    return gauss?.connectionProbe==='LOCAL_JDBC' && gauss.connectionExplorer==='LOCAL_GAUSSDB' &&
      gauss.connectionExplorerPreview===true && gauss.connectionCatalogFormats.join(',')==='NATIVE,POSTGRESQL' &&
      ['SOURCE','SINK'].every(id=>gauss.roles.some(role=>role.role===id&&role.status==='AVAILABLE')) &&
      !products.some(product=>product.id==='GAUSSDB_DEVELOPER');
  })()`));
  passed('A single GaussDB product offers both the qualified snapshot source and destination');
  await evaluate(`(()=>{
    document.querySelector('#new-task').click();
    const f=document.querySelector('#create-form').elements;
    f.sourceType.value='GAUSSDB';f.sourceType.dispatchEvent(new Event('change'));
  })()`);
  assert(await evaluate(`(()=>{
    const f=document.querySelector('#create-form').elements;
    return f.sourceType.value==='GAUSSDB' && f.pgPublication.disabled &&
      f.pgSlotPrefix.disabled && f.syncMode.value==='SNAPSHOT_ONLY' &&
      [...f.syncMode.options].filter(option=>!option.disabled).length===1 &&
      [...f.targetType.options].filter(option=>option.value==='GAUSSDB').length===1 &&
      [...f.journalProduct.options].filter(option=>option.value==='GAUSSDB').length===1;
  })()`));
  await evaluate(`(()=>{
    const f=document.querySelector('#create-form').elements;
    f.sourceType.value='IBM_DB2';f.sourceType.dispatchEvent(new Event('change'));
  })()`);
  assert(await evaluate(`(()=>{
    const f=document.querySelector('#create-form').elements;
    return f.sourceType.value==='IBM_DB2' && !f.pgUrl.disabled && f.pgPublication.disabled
      && f.syncMode.value==='SNAPSHOT_ONLY'
      && [...f.targetType.options].some(option=>option.value==='IBM_DB2'&&!option.disabled)
      && [...f.journalProduct.options].some(option=>option.value==='IBM_DB2');
  })()`), 'Db2 is selectable as snapshot source, destination and external journal');
  passed('The wizard exposes the Db2 snapshot source, destination and external journal');
  await evaluate("document.querySelector('#close-create').click()");
  await screenshot('workspace-wide');
  await viewport(390,844);
  assert(await evaluate('document.documentElement.scrollWidth<=innerWidth'));
  await screenshot('workspace-narrow');
  passed('English workspace stays within the mobile viewport');

  const connectionHeaders = {Authorization:'Bearer '+auth,'Content-Type':'application/json'};
  for (const [id, product, endpoint, username, role] of [
    ['fixture-pg-source','POSTGRESQL','jdbc:postgresql://fixture.invalid:5432/accounts','fixture','SOURCE'],
    ['fixture-pg-target','POSTGRESQL','jdbc:postgresql://fixture.invalid:5432/warehouse','fixture','SINK'],
    ['fixture-oracle-cdb','ORACLE','jdbc:oracle:thin:@//fixture.invalid:1521/FREE','C##FIXTURE','SOURCE'],
    ['fixture-oracle-pdb','ORACLE','jdbc:oracle:thin:@//fixture.invalid:1521/FREEPDB1','FIXTURE','SOURCE']
  ]) {
    await accept(await fetch(url+'/api/connections',{method:'POST',headers:{...connectionHeaders,'X-Request-ID':'browser_fixture_'+id},
      body:JSON.stringify({id,name:id,product,endpoint,username,credential:'fixture-password',roles:{[role]:{}}})}));
  }
  assert(await evaluate("!document.querySelector('#metadata-collections-nav,#exchange-nav')"));
  for (const route of ['/api/v1/metadata-collections','/api/v1/exchange'])
    assert.equal((await fetch(url+route,{headers:connectionHeaders})).status,404);
  passed('Metadata collections and data exchange are absent from the packaged UI and API');

  async function chooseSaved(selector,id) {
    await waitFor(()=>evaluate(`!!document.querySelector(${JSON.stringify(selector+' option[value='+id+']')})`),'saved connection '+id);
    await evaluate(`(()=>{
      const field=document.querySelector(${JSON.stringify(selector)});
      field.value=${JSON.stringify(id)};field.dispatchEvent(new Event('change'));
    })()`);
  }
  async function fillSource(type,values){
    await evaluate(`(()=>{
      document.querySelector('#new-task').click();
      const f=document.querySelector('#create-form').elements;
      f.sourceType.value=${JSON.stringify(type)};
      f.sourceType.dispatchEvent(new Event('change'));
      for(const [name,value] of Object.entries(${JSON.stringify(values)})) f[name].value=value;
    })()`);
  }
  async function finishTask(id){
    await evaluate(`(()=>{
      document.querySelector('#next-step').click();
      const f=document.querySelector('#create-form').elements;
      f.targetType.value='POSTGRESQL';f.targetType.dispatchEvent(new Event('change'));
      f.targetSchema.value=${JSON.stringify(id.replaceAll('-','_')+'_copy')};
    })()`);
    await chooseSaved('#wizard-target-connection select','fixture-pg-target');
    await evaluate("document.querySelector('#next-step').click()");
    assert(await evaluate(`(()=>{
      const preview=document.querySelector('#plan-preview').textContent;
      return preview.includes(${JSON.stringify(id)})&&!preview.includes('fixture-private');
    })()`));
    await evaluate("document.querySelector('#save-task').focus()");
    await key('Enter',13);
    try {
      await waitFor(()=>evaluate(`!document.querySelector('#create-dialog').open&&
        Array.from(document.querySelectorAll('.task-card')).some(card=>card.textContent.includes(${JSON.stringify(id)}))`),
                    'actual API saves '+id+' as a stopped task');
    } catch (error) {
      const details=await evaluate(`({
        error:document.querySelector('#create-error').textContent,
        invalid:[...document.querySelectorAll('#create-form :invalid[name]')].map(field=>field.name)
      })`);
      throw new Error('Wizard save failed for '+id+' '+JSON.stringify(details),{cause:error});
    }
  }

  await fillSource('POSTGRESQL',{jobId:'browser-pg',clusterId:'browser-pg-source',pgUrl:'jdbc:postgresql://fixture.invalid/accounts',
    pgDatabase:'accounts',pgSchemas:'sales',pgPublication:'browser_pub'});
  assert(await evaluate("!document.querySelector('[name=pgUrl]').disabled&&document.querySelector('[name=sourceHost]').disabled"));
  assert(await evaluate(`['GAUSS','CLICKHOUSE','REDIS_STREAMS'].every(product =>
    document.querySelector('[name=targetType] option[value='+product+']:enabled'))`));
  await viewport(1280,900);
  await screenshot('postgresql-task-wizard');
  await chooseSaved('#wizard-source-connections select','fixture-pg-source');
  await finishTask('browser-pg');
  passed('PostgreSQL wizard offers relational, analytical and messaging targets and saves a stopped task via the real API');

  await viewport(390,844);
  await fillSource('ORACLE',{jobId:'browser-ora',clusterId:'browser-ora-source',oraclePdb:'FREEPDB1',
    oracleRootUrl:'jdbc:oracle:thin:@//fixture.invalid:1521/FREE',oraclePdbUrl:'jdbc:oracle:thin:@//fixture.invalid:1521/FREEPDB1',
    oracleTables:'SALES.ORDERS'});
  assert(await evaluate(`(()=>{
    const dialog=document.querySelector('#create-dialog'),bounds=dialog.getBoundingClientRect();
    return dialog.scrollWidth<=dialog.clientWidth&&bounds.left>=0&&bounds.right<=innerWidth&&
      document.querySelector('#next-step').getBoundingClientRect().bottom<=bounds.bottom&&
      !document.querySelector('[name=oracleVersion]')&&
      ['MYSQL','DORIS','KAFKA'].every(product =>
        document.querySelector('[name=targetType] option[value='+product+']:enabled'));
  })()`));
  await screenshot('oracle-task-wizard-narrow');
  await chooseSaved('#wizard-source-connections > div:first-child select','fixture-oracle-pdb');
  await chooseSaved('#wizard-source-connections > div:last-child select','fixture-oracle-cdb');
  await finishTask('browser-ora');
  passed('Oracle wizard fits the mobile viewport and saves separate CDB and PDB connection references through the real API');

  await verifyAppearance({cdp,evaluate,key,viewport,screenshot,waitFor,passed});

  await viewport(1280,900);
  await fillSource('MYSQL',{jobId:'browser-saved',clusterId:'browser-saved-source',sourceDatabase:'demo'});
  await waitFor(()=>evaluate('!!document.querySelector("#wizard-source-connections [data-wizard-create-connection]")'),
                'saved connection catalog loads automatically');
  await viewport(390,844);
  const sourcePicker = '#step-0 .connection-product-picker';
  await evaluate(`document.querySelector('${sourcePicker} .connection-product-toggle').click()`);
  const pickerState = await evaluate(`(()=>{
    const field=document.querySelector('${sourcePicker}'),toggle=field.querySelector('button'),panel=field.querySelector('[popover]');
    const logo=toggle.querySelector('img'),name=toggle.querySelector('.connection-product-name');
    const bounds=panel.getBoundingClientRect(),icon=logo.getBoundingClientRect(),label=name.getBoundingClientRect();
    const optionIcons=[...panel.querySelectorAll('.connection-product-option')].every(item=>item.querySelector('img'));
    const footer=document.querySelector('#create-dialog .dialog-footer');
    return {open:panel.matches(':popover-open'), fits:bounds.left>=0&&bounds.right<=innerWidth&&bounds.bottom<=innerHeight,
      aligned:icon.right<label.left&&label.height<toggle.getBoundingClientRect().height,
      optionIcons, footer:footer.getBoundingClientRect().bottom<=innerHeight, selectHidden:field.querySelector('select').hidden};
  })()`);
  assert(Object.values(pickerState).every(Boolean),JSON.stringify(pickerState));
  await screenshot('wizard-source-picker-narrow');
  await cdp('Input.insertText',{text:'PostgreSQL'});
  assert(await evaluate(`(()=>{
    const options=[...document.querySelectorAll('${sourcePicker} .connection-product-option')];
    return options.length===1 && options[0].dataset.product==='POSTGRESQL' && options[0].querySelector('img').src.toLowerCase().includes('postgresql');
  })()`));
  await key('ArrowDown',40);
  await key('Enter',13);
  assert(await evaluate(`document.querySelector('#create-dialog').open &&
    document.querySelector('[name=sourceType]').value==='POSTGRESQL' &&
    document.activeElement.matches('${sourcePicker} .connection-product-toggle')`));
  await evaluate(`document.querySelector('${sourcePicker} .connection-product-toggle').click()`);
  await key('Escape',27);
  assert(await evaluate(`document.querySelector('#create-dialog').open &&
    document.activeElement.matches('${sourcePicker} .connection-product-toggle') &&
    document.activeElement.getAttribute('aria-expanded')==='false'`));
  await evaluate(`(()=>{
    const source=document.querySelector('[name=sourceType]');
    source.value='MYSQL';source.dispatchEvent(new Event('change',{bubbles:true}));
  })()`);
  await evaluate(`document.querySelector('${sourcePicker} .connection-product-toggle').click()`);
  await clickPointer(`${sourcePicker} [data-product="POSTGRESQL"]`);
  assert.equal(await evaluate("document.querySelector('[name=sourceType]').value"),'POSTGRESQL');
  await evaluate(`(()=>{
    const source=document.querySelector('[name=sourceType]');
    source.value='MYSQL';source.dispatchEvent(new Event('change',{bubbles:true}));
  })()`);
  await viewport(1280,900);
  passed('The grouped source picker keeps logos and labels separate and supports pointer and keyboard selection on a narrow screen');
  await evaluate(`(()=>{
    document.querySelector('#wizard-source-connections [data-wizard-create-connection]').click();
    const f=document.querySelector('#connection-form').elements;
    f.connectionId.value='browser-source';f.name.value='Saved source';
    f.endpoint.value='jdbc:mysql://fixture.invalid:3306';f.username.value='fixture';
    f.credential.value='fixture-private-source';
    document.querySelector('#connection-form').requestSubmit();
  })()`);
  await waitFor(()=>evaluate(`!document.querySelector('#connection-dialog').open &&
    document.querySelector('#wizard-source-connections select').value==='browser-source'`),
    'real connection was saved and selected without leaving the wizard');
  assert(await evaluate("!document.querySelector('#create-form input[type=password]')"), "The wizard omits direct password inputs");
  await evaluate(`(()=>{
    const scope=document.querySelector('[name=sourceScope]');
    scope.value='TABLES';scope.dispatchEvent(new Event('change',{bubbles:true}));
    document.querySelector('#next-step').click();
  })()`);
  const tableScope=await evaluate(`(()=>({
    scope:document.querySelector('[name=sourceScope]').value,
    warning:document.querySelector('#wizard-source-scope-error').textContent,
    nextHidden:document.querySelector('#step-1').classList.contains('hidden'),
    invalid:[...document.querySelectorAll('#step-0 :invalid[name]')].map(field=>({name:field.name,message:field.validationMessage}))
  }))()`);
  assert(tableScope.scope==='TABLES'&&tableScope.nextHidden&&
    /missing source object|at least one table/.test(tableScope.warning), JSON.stringify(tableScope));
  await evaluate(`(()=>{
    const scope=document.querySelector('[name=sourceScope]');
    scope.value='NAMESPACE';scope.dispatchEvent(new Event('change',{bubbles:true}));
    document.querySelector('[name=sourceDatabase]').value='demo';
  })()`);
  assert.equal(await evaluate("document.querySelector('#wizard-source-scope-error').textContent"),'');
  await evaluate(`(()=>{
    document.querySelector('#next-step').click();
    const f=document.querySelector('#create-form').elements;
    f.chunkSize.value='512';
    f.targetType.value='POSTGRESQL';f.targetType.dispatchEvent(new Event('change'));
    f.targetSchema.value='saved_copy';
    if(document.querySelector('#step-1').classList.contains('hidden'))
      throw new Error(document.querySelector('#wizard-source-scope-error').textContent);
    document.querySelector('#wizard-target-connection [data-wizard-create-connection]').click();
    const editor=document.querySelector('#connection-form'),c=editor.elements;
    c.connectionId.value='browser-destination';c.name.value='Saved warehouse';
    c.endpoint.value='jdbc:postgresql://fixture.invalid:5432/warehouse';c.username.value='fixture';
    c.credential.value='fixture-private-destination';
    editor.requestSubmit();
  })()`);
  await waitFor(()=>evaluate(`!document.querySelector('#connection-dialog').open &&
    document.querySelector('#wizard-target-connection select').value==='browser-destination'`),'real destination binding selected');
  await evaluate(`(()=>{
    const form=document.querySelector('#create-form').elements;
    form.targetSchema.value='saved_copy';
    form.chunkSize.value='512';
    document.querySelector('#next-step').click();
  })()`);
  const savedPlan=await evaluate(`(()=>{
    const body=document.querySelector('#plan-preview').textContent;
    if(!body)return {error:document.querySelector('#create-error').textContent,
      invalid:[...document.querySelectorAll('#step-1 :invalid[name]')].map(field=>({name:field.name,message:field.validationMessage}))};
    const plan=JSON.parse(body);
    return {source:plan.connectionBindings?.source?.id, target:Object.values(plan.connectionBindings?.targets||{})[0]?.id,
      chunkSize:plan.chunkSize, jsonClosed:!document.querySelector('#wizard-plan-json').open,
      summary:document.querySelector('#wizard-plan-summary').textContent, redacted:!JSON.stringify(plan).includes('fixture-private')};
  })()`);
  assert(savedPlan.source==='browser-source'&&savedPlan.target==='browser-destination'&&savedPlan.chunkSize===512
    && savedPlan.jsonClosed&&savedPlan.summary.includes('512')&&savedPlan.redacted, JSON.stringify(savedPlan));
  await evaluate("document.querySelector('#save-task').click()");
  await waitFor(()=>evaluate(`!document.querySelector('#create-dialog').open&&
    document.querySelector('.task-card.selected')?.textContent.includes('browser-saved')`),'saved bindings create a stopped task');
  passed('Chrome creates role-specific saved connections within the wizard and saves both pinned bindings');

  await evaluate("document.querySelector('.task-card.selected').click(); document.querySelector('#task-connection-revisions').click()");
  await waitFor(()=>evaluate(`document.querySelector('#configuration-dialog').open &&
    document.querySelector('#configuration-bindings').open &&
    document.querySelector('.configuration-revisions')?.textContent.includes('browser-destination')`),
    'connection revisions open from the saved task');
  assert(await evaluate(`(()=>{
    const summary=document.querySelector('#configuration-plan-summary').textContent;
    return summary.includes('browser-source')&&summary.includes('saved_copy')&&summary.includes('PostgreSQL')&&
      !summary.includes('fixture-private')&&document.querySelector('.configuration-revisions').textContent.includes('browser-source');
  })()`));
  assert(await evaluate(`(()=>{
    const editor=document.querySelector('#configuration-document'),draft=JSON.parse(editor.value);
    draft.databases=['unsaved_other_database'];
    editor.value=JSON.stringify(draft);editor.dispatchEvent(new Event('input'));
    window.RivomeshEditor.translate();
    const summary=document.querySelector('#configuration-plan-summary').textContent;
    return summary.includes('saved_copy')&&!summary.includes('unsaved_other_database');
  })()`));
  passed('The saved task shows its configured scope and destination and opens the pinned connection revisions');
  await key('Escape',27);

  await evaluate("document.querySelector('#task-add-destination').click()");
  await waitFor(()=>evaluate(`document.querySelector('#configuration-dialog').open&&
    document.querySelector('#configuration-advanced').open&&
    !document.querySelector('#configuration-addition-guidance').hidden&&
    document.querySelector('#configuration-document').value.includes('browser-saved')`),'destination addition scope and configuration loaded');
  assert(await evaluate(`document.querySelectorAll('.configuration-bound-account').length===2 &&
    !document.querySelector('#configuration-fields [data-configuration-secret]') &&
    JSON.parse(document.querySelector('#configuration-document').value).chunkSize===512`));
  await key('Escape',27);
  await evaluate("document.querySelector('#task-review-routes').click()");
  await waitFor(()=>evaluate(`document.querySelector('#configuration-dialog').open&&
    !document.querySelector('#configuration-route-guidance').hidden&&
    !document.querySelector('#configuration-route-profile-limits').hidden`),'routing shortcut explains this profile restriction');
  assert(await evaluate(`fetch(document.querySelector('#configuration-route-manual').href).then(response=>response.ok)`));
  const downloadPath=join(fixture,'downloads');
  await mkdir(downloadPath);
  await cdp('Browser.setDownloadBehavior',{behavior:'allow',downloadPath});
  assert(await evaluate("!document.querySelector('#configuration-export-references').classList.contains('hidden')"));
  await evaluate("document.querySelector('#configuration-export-references').click()");
  const references=await waitFor(()=>readFile(join(downloadPath,'browser-saved-references-v1.yml'),'utf8'),'native reference-only YAML download');
  assert.match(references,/formatVersion:\s*1/);
  assert.match(references,/connectionBindings:[\s\S]*browser-source/);
  assert.doesNotMatch(references,/fixture-private|jdbc:|password:/);
  passed('The configuration editor downloads pinned connection references without addresses or passwords');
  await key('Escape',27);
  await evaluate("document.querySelector('#task-export-yaml').click()");
  const exported=await waitFor(()=>readFile(join(downloadPath,'browser-saved-v1.yml'),'utf8'),'native V1 task download');
  assert.match(exported,/formatVersion:\s*1/);
  assert.doesNotMatch(exported,/fixture-private/);
  passed('Task details expose destination addition, routing restrictions and credential-redacted V1 YAML download');

  await fillSource('ROCKETMQ',{jobId:'browser-rocket',clusterId:'browser-rocket-source',
    rocketSourceTopic:'orders',rocketSourceGroup:'browser-orders',rocketSourceStart:'LATEST'});
  await waitFor(()=>evaluate('!!document.querySelector("#wizard-source-connections [data-wizard-create-connection]")'),
    'RocketMQ source connection selector');
  assert(await evaluate(`(()=>{
    const form=document.querySelector('#create-form'),picker=form.querySelector('#wizard-source-connections select');
    return !picker.querySelector('[value=__manual]') && !form.checkValidity() &&
      form.elements.sourceType.closest('.connection-product-picker').querySelector('button img').src.toLowerCase().includes('rocketmq');
  })()`));
  await evaluate(`(()=>{
    document.querySelector('#wizard-source-connections [data-wizard-create-connection]').click();
    const dialog=document.querySelector('#connection-form'),f=dialog.elements;
    f.connectionId.value='browser-rocket-connection';f.name.value='Saved RocketMQ source';
    f.endpoint.value='rocketmq://fixture.invalid:9876';
    dialog.querySelector('[data-connections-i18n=rocketCluster]').nextElementSibling.value='cluster';
    dialog.querySelector('[data-connections-i18n=rocketBroker]').nextElementSibling.value='broker';
    dialog.requestSubmit();
  })()`);
  await waitFor(()=>evaluate(`!document.querySelector('#connection-dialog').open &&
    document.querySelector('#wizard-source-connections select').value==='browser-rocket-connection'`),
    'RocketMQ source profile saved and selected');
  await evaluate(`(()=>{
    document.querySelector('#next-step').click();
    const form=document.querySelector('#create-form'),select=form.querySelector('#wizard-target-connection select');
    form.elements.targetSchema.value='rocket_copy';
    select.value='browser-destination';select.dispatchEvent(new Event('change'));
    document.querySelector('#next-step').click();
  })()`);
  assert(await evaluate(`(()=>{
    const plan=JSON.parse(document.querySelector('#plan-preview').textContent);
    return plan.source.type==='ROCKETMQ' && plan.source.rocketmq.start==='LATEST' &&
      plan.targets[0].syncMode==='INCREMENTAL_ONLY' && plan.connectionBindings.source.id==='browser-rocket-connection' &&
      !JSON.stringify(plan.source).includes('fixture.invalid');
  })()`));
  await evaluate("document.querySelector('#save-task').click()");
  await waitFor(()=>evaluate(`!document.querySelector('#create-dialog').open &&
    document.querySelector('.task-card.selected')?.textContent.includes('browser-rocket')`),'RocketMQ reference task saved');
  passed('RocketMQ creates a saved NameServer profile and an incremental pipeline with consumption settings only');

  await evaluate("document.querySelector('#connections-nav').click()");
  await waitFor(()=>evaluate("!document.querySelector('#connection-create').disabled"),'saved connection form available');
  await evaluate("document.querySelector('#connection-create').click()");
  await waitFor(()=>evaluate("document.querySelector('#connection-dialog').open"),'connection creation dialog');
  await evaluate("document.querySelector('#connection-dialog .connection-product-toggle').click()");
  await waitFor(()=>evaluate(`(async()=>{
    const ids=['APACHE_AGE','HBASE','OPENSEARCH','ELASTICSEARCH','QDRANT'];
    const choices=await (await fetch('/api/connection-products')).json();
    const seen=new Set();
    for(const id of ids){
      const option=document.querySelector('#connection-dialog .connection-product-option[data-product="'+id+'"]');
      const img=option?.querySelector('img');
      const logo=choices.find(row=>row.id===id)?.logo;
      if(!img?.complete||!img.naturalWidth||!img.naturalHeight||img.getAttribute('src')!==logo||
         !logo?.startsWith('/connector-logo/'+id+'/')||img.naturalWidth/img.naturalHeight>1.5)return false;
      seen.add(logo.split('/').pop());
    }
    return seen.size===ids.length;
  })()`),'five distinct provider icons are decoded in the connection picker');
  passed('Connection product catalog and picker use the same AGE, HBase, OpenSearch, Elasticsearch and Qdrant icons');
  await evaluate("document.querySelector('#connection-dialog .connection-product-toggle').click()");

  assert(await evaluate(`(()=>{
    const address=document.querySelector('#connection-dialog input[name="endpoint"]');
    address.value='jdbc:postgresql://127.0.0.1:5432/postgres';
    address.dispatchEvent(new Event('input'));
    return document.querySelector('#connection-endpoint-help').textContent.includes('host.docker.internal');
  })()`));
  await evaluate("document.querySelector('#connection-dialog .connection-product-toggle').click()");
  await cdp('Input.insertText',{text:'PostgreSQL'});
  assert(await evaluate(`(()=>{
    const options=[...document.querySelectorAll('#connection-dialog .connection-product-option')];
    return options.length===1&&options[0].querySelector('img').src.toLowerCase().includes('postgresql')&&
      document.querySelector('#connection-dialog .connection-product-toggle').getAttribute('aria-expanded')==='true';
  })()`));
  await key('Escape',27);
  assert(await evaluate("document.querySelector('#connection-dialog').open && document.activeElement.matches('.connection-product-toggle')"));
  await key('Escape',27);
  passed('Connection product search shows per-option icons and returns keyboard focus');
  await evaluate("document.querySelector('#connection-create').click()");
  await waitFor(()=>evaluate("document.querySelector('#connection-dialog').open"),'Db2 connection editor');
  await evaluate("document.querySelector('#connection-dialog .connection-product-toggle').click()");
  await cdp('Input.insertText',{text:'Db2'});
  await waitFor(()=>evaluate("!!document.querySelector('#connection-dialog [data-product=IBM_DB2] img')"),'Db2 icon');
  await evaluate("document.querySelector('#connection-dialog [data-product=IBM_DB2]').click()");
  assert(await evaluate(`!document.querySelector('#connection-roles [data-connection-role=SQL]') &&
    !document.querySelector('#connection-roles input:checked')`), 'Db2 needs no sync roles for workspace access');
  await evaluate(`(()=>{
    const form=document.querySelector('#connection-form');
    form.elements.connectionId.value='browser-db2-workspace';
    form.elements.name.value='Db2 workspace';
    form.elements.endpoint.value='jdbc:db2://fixture.invalid:50000/APPDB';
    form.elements.username.value='sql_reader';
    form.requestSubmit();
  })()`);
  await waitFor(()=>evaluate("!!document.querySelector('[data-connection-card=browser-db2-workspace] [data-connection-action=query]')"),
    'Db2 connection saved and available in the SQL workspace');
  passed('The connection editor saves Db2 without a sync role');
  const query = '[data-connection-card="browser-destination"] [data-connection-action="query"]';
  await waitFor(()=>evaluate(`Boolean(document.querySelector(${JSON.stringify(query)}))`),'SQL workspace on a saved connection without a trust file');
  await evaluate(`document.querySelector(${JSON.stringify(query)}).click()`);
  await waitFor(()=>evaluate(`!document.querySelector('#query-workspace-view').classList.contains('hidden')
    && document.querySelector('#sql-connection').value==='browser-destination'
    && !document.querySelector('#sql-execute').disabled`),'SQL workspace opens without separate setup');
  assert(await evaluate(`!document.querySelector('dialog[open]') &&
    !document.querySelector('#query-workspace-view input[type=password]') &&
    document.querySelector('#query-workspace-nav').getAttribute('aria-current')==='page'`));
  assert(await evaluate(`document.querySelector('.sql-workspace-toolbar .connection-product-toggle img')
    ?.getAttribute('src').startsWith('/connector-logo/POSTGRESQL/')`));
  const sqlLayout = await evaluate(`(()=>{
    const view=document.querySelector('#query-workspace-view'),controls=[...view.querySelectorAll('.sql-workspace-toolbar select:not([hidden]),.sql-workspace-toolbar button:not(.connection-product-option)')].filter(control=>control.getClientRects().length);
    const labels=[...view.querySelectorAll('[data-sql-i18n]')];
    const panel=view.querySelector('form'),editor=panel.querySelector('textarea');
    return {labels:labels.every(label=>label.textContent && label.textContent!==label.dataset.sqlI18n),
      aligned:controls.every(control=>Math.abs(control.getBoundingClientRect().bottom-controls[0].getBoundingClientRect().bottom)<1),
      inset:editor.getBoundingClientRect().left-panel.getBoundingClientRect().left>=16};
  })()`);
  assert(Object.values(sqlLayout).every(Boolean),JSON.stringify(sqlLayout));
  const language = await evaluate('document.documentElement.lang');
  await evaluate('document.querySelector("#language").click()');
  assert.equal(await evaluate('document.querySelector("#sql-execute").textContent'),language==='en'?'执行 SQL':'Run SQL');
  await screenshot('sql-layout-wide');
  await viewport(320,740);
  assert(await evaluate(`(()=>{
    const view=document.querySelector('#query-workspace-view'),editor=view.querySelector('textarea');
    return document.documentElement.scrollWidth<=innerWidth &&
      editor.getBoundingClientRect().right<=innerWidth;
  })()`));
  await screenshot('sql-layout-narrow');
  await viewport(1280,900);
  passed('A saved connection opens the full SQL workspace without separate query settings');

  await evaluate('document.querySelector("#logout").click()');
  await waitFor(()=>evaluate('document.querySelector("#login-dialog").open'),'signed-out dialog');
  await waitFor(()=>evaluate("fetch('/api/session').then(response=>response.status===401)"),'server revokes cookie');
  passed('Actual sign-out revokes the browser session');
  manifest.status='PASS';
}finally{
  if(socket?.readyState===WebSocket.OPEN)socket.close();
  for(const child of children.reverse()){
    if(child.exitCode!==null||!child.pid)continue;
    child.kill('SIGTERM');
    await Promise.race([once(child,'exit').catch(()=>{}),delay(2000)]);
    if(child.exitCode===null&&child.signalCode===null)child.kill('SIGKILL');
  }
  await rm(fixture,{recursive:true,force:true,maxRetries:3});
  await writeFile(join(output,'manifest.json'),JSON.stringify(manifest,null,2)+'\n');
}
