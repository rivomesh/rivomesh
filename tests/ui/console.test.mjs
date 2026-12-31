import {registerGapVerificationTests} from './gap-verification-cases.mjs';
import {registerHandoffTests} from './handoff-cases.mjs';
import {registerRecoveryTests} from './recovery-cases.mjs';
import {test} from 'node:test';
import {generateKeyPairSync,webcrypto} from 'node:crypto';
import assert from 'node:assert/strict';
import {readFile,readdir} from 'node:fs/promises';
import {JSDOM} from 'jsdom';

const root=new URL('../../runtime/src/main/resources/console/',import.meta.url);
const html=await readFile(new URL('index.html',root),'utf8');
const script=await readFile(new URL('app.js',root),'utf8');
const sharedCatalog=new URL('../../build/connector-resources/console/',import.meta.url);
const productsRoot=new URL('../../connectors/products/',import.meta.url);
const directories=async root=>(await readdir(root,{withFileTypes:true})).filter(entry=>entry.isDirectory()).map(entry=>entry.name);
const productLocations=(await Promise.all((await directories(productsRoot)).map(async category=>{
 const categoryRoot=new URL(category+'/',productsRoot);
 return (await directories(categoryRoot)).map(name=>[name,new URL(name+'/',categoryRoot)]);
}))).flat().sort(([name, location],[other, otherLocation])=>name.localeCompare(other)
 || location.href.localeCompare(otherLocation.href));
const productDirectories=new Map(productLocations);
const compatibilityRoots=productLocations.map(([,location])=>new URL('compatibility/console/',location));
async function catalogFiles(path,encoding){
 const fragments=await Promise.all([sharedCatalog,...compatibilityRoots].map(location=>{
  return readFile(new URL(path,location),encoding).catch(error=>{
   if(error.code==='ENOENT')return null;
   throw error;
  });
 }));
 return fragments.filter(fragment=>fragment!==null);
}
const analyticalLegacyScript=(await catalogFiles('analytical-profiles.js','utf8')).join('\n');
const messageProfilesScript=(await catalogFiles('message-profiles.js','utf8')).join('\n');
const legacyJdbcProfiles=Object.assign({},...(await catalogFiles('jdbc-wizard-v1.json','utf8')).map(fragment=>JSON.parse(fragment)));
const jdbcProfilesScript='window.RivomeshLegacyJdbcProfiles='+JSON.stringify(legacyJdbcProfiles)+';\n'+
 (await catalogFiles('jdbc-profiles.js','utf8')).join('\n');
const providerDetails=Object.fromEntries((await Promise.all(productLocations.map(async ([name,location])=>{
 const resources=new URL((name==='kafka'?'protocol/':'')+'src/main/resources/META-INF/rivomesh/product-details/',location);
 const files=await readdir(resources).catch(error=>{if(error.code==='ENOENT')return [];throw error;});
 return Promise.all(files.map(async file=>[file.replace(/\.json$/,''),JSON.parse(await readFile(new URL(file,resources),'utf8'))]));
}))).flat());
const configurationScript=await readFile(new URL('configuration-editor.js',root),'utf8');
const auditScript=await readFile(new URL('audit.js',root),'utf8');
const accountsScript=await readFile(new URL('accounts.js',root),'utf8');
const systemSettingsScript=await readFile(new URL('system-settings.js',root),'utf8');
const managedFilesScript=await readFile(new URL('managed-files.js',root),'utf8');
const datasetScript=await readFile(new URL('dataset-routing.js',root),'utf8');
const connectionsScript=await readFile(new URL('connections.js',root),'utf8');
const readinessScript=await readFile(new URL('connection-readiness.js',root),'utf8');
const explorerScript=await readFile(new URL('connection-explorer.js',root),'utf8');
const sqlWorkspaceScript=(await Promise.all(['sql-editor.js','workspace-key-value.js','sql-workspace.js'].map(name=>readFile(new URL(name,root),'utf8')))).join('\n');
const voterScript=await readFile(new URL('voters.js',root),'utf8');
const nodeRecoveryScript=await readFile(new URL('node-recovery.js',root),'utf8');
const nodeSettingsScript=await readFile(new URL('node-settings.js',root),'utf8');
const validationScript=await readFile(new URL('validation.js',root),'utf8');
const recoveryScript=await readFile(new URL('recovery.js',root),'utf8');
const handoffScript=await readFile(new URL('handoff.js',root),'utf8');
const analyticalProfiles=Object.fromEntries(await Promise.all(['DORIS','CLICKHOUSE'].map(async id=>{
 const slug=id.toLowerCase();
 const wizard=JSON.parse(await readFile(new URL(
  `../../connectors/products/analytical/${slug}/src/main/resources/META-INF/rivomesh/${slug}/target-wizard.json`,import.meta.url),'utf8'));
 return [id,{available:true,name:id==='DORIS'?'Doris':'ClickHouse',endpointExample:wizard.endpointExample,
  external:false,receiptReview:true,wizard}];
})));
const analyticalTargets=Object.entries(analyticalProfiles).map(([id,analyticalConnector])=>({
 id,role:'SINK',status:'VERIFIED',analyticalConnector
}));
const postgresConsoleText=JSON.parse(await readFile(new URL(
 '../../connectors/products/relational/postgresql/src/main/resources/META-INF/rivomesh/postgresql/console-text.json',import.meta.url),'utf8'));
function fixtureCapabilities(caps){
 return caps.map(capability=>{
  const row={registered:!capability.providerProblem,productDetails:providerDetails[capability.id],...capability};
  if(row.id==='POSTGRESQL'&&!row.providerProblem&&row.status!=='PLANNED')
   return {...row,jdbcConsoleText:row.jdbcConsoleText||postgresConsoleText};
  const analyticalConnector=analyticalProfiles[row.id];
  if(!analyticalConnector||row.providerProblem||row.status==='PLANNED')return row;
  const operatorManual=row.operatorManual||row.id.toLowerCase();
  if(row.role==='SINK')return {...row,operatorManual,analyticalConnector:row.analyticalConnector||analyticalConnector};
  if(row.role!=='SOURCE')return row;
  const http=row.id==='CLICKHOUSE';
  return {...row,operatorManual,catalogSnapshot:{snapshotTarget:false,name:analyticalConnector.name,
   endpointPrefixes:http?['http://','https://']:['jdbc:mysql://'],
   hints:{endpointExample:analyticalConnector.endpointExample},browseProfile:http?'LOCAL_CLICKHOUSE':'LOCAL_DORIS',
   workspaceSyntax:'MYSQL',...(http?{sourceTableTypePattern:'MergeTree$'}:{}),...row.catalogSnapshot}};
 });
}
const token='test-console-token-at-least-24-bytes';
const flush=async()=>{for(let i=0;i<4;i++)await new Promise(setImmediate);};
function setup(initial=[],role='ADMIN',browser={authenticated:false}){
  const dom=new JSDOM(html,{url:'http://localhost:8080/',runScripts:'outside-only'}),w=dom.window;
  const calls=[],authCalls=[],setupCalls=[],tasks=[...initial];
  w.localStorage.setItem('rivomesh-language',browser.language??'zh');
  w.setInterval=()=>0;
  w.scrollTo=()=>{};
  browser.channels??=[];
  w.BroadcastChannel=class{
    constructor(){browser.channels.push(this);}
    postMessage(data){for(const peer of browser.channels)if(peer!==this)peer.onmessage?.({data});}
    close(){browser.channels=browser.channels.filter(peer=>peer!==this);}
  };
  w.HTMLDialogElement.prototype.showModal=function(){this.setAttribute('open','');};
  w.HTMLDialogElement.prototype.close=function(){this.removeAttribute('open');};
  w.fetch=async(path,options={})=>{
    if(path==='/auth/oidc/available'){
      assert.equal(options.credentials,'omit');
      return{ok:true,status:200,json:async()=>({enabled:browser.oidc===true})};
    }
    if(path==='/api/setup'){
      setupCalls.push({path,...options});
      if(options.method==='POST'){
        if(browser.managed!==true||browser.adminPassword)return{ok:false,status:409,json:async()=>({code:'RATIS_SETUP_ALREADY_CLAIMED'})};
        const input=JSON.parse(options.body);browser.adminPassword=input.password;
        return{ok:true,status:201,json:async()=>({status:'CLAIMED'})};
      }
      return{ok:true,status:200,json:async()=>({managed:browser.managed===true,required:browser.managed===true&&!browser.adminPassword})};
    }
    const authRoute=path==='/api/session'||path==='/api/session/logout'||path==='/api/session/password';
    (authRoute?authCalls:calls).push({path,...options});
    const denied=()=>({ok:false,status:401,json:async()=>({code:'UNAUTHORIZED'})});
    if(path==='/api/session'&&options.method==='POST'){
      if(options.headers.Authorization!=='Bearer '+(browser.token||token))return denied();
      browser.authenticated=true;
    }else if(path==='/api/session/password'&&options.method==='POST'){
      if(!browser.managed||!browser.adminPassword||JSON.parse(options.body).password!==browser.adminPassword)return denied();
      browser.authenticated=true;
    }else if(!browser.authenticated)return denied();
    if(path==='/connector-catalog.json')return {ok:true,json:async()=>browser.catalog??[]};
    if(options.headers.Authorization&&path!=='/api/session')throw new Error('Long-lived credential was reused');
    if(options.method&&options.method!=='GET'&&!(['/api/session','/api/session/password'].includes(path)&&options.method==='POST'))assert.equal(options.headers['X-CSRF-Token'],'test-csrf');
    if(path==='/api/session/logout'){browser.authenticated=false;return{ok:true,status:200,json:async()=>({status:'SIGNED_OUT'})};}
    let data;
    if(path==='/api/session'||path==='/api/session/password')data={id:'test-user',role,recoveryReview:Boolean(browser.recoveryReview),recoveryCommit:Boolean(browser.recoveryCommit),recoverySkip:Boolean(browser.recoverySkip),ratisTaskCommands:Boolean(browser.ratisTaskCommands),authentication:'COOKIE',csrfToken:'test-csrf',nodeId:'node-a',nodeRole:browser.nodeRole||'CONTROLLER_WORKER',taskControlScope:browser.taskControlScope||'LOCAL',nodeScope:browser.nodeIds??null,permissions:role==='AUDITOR'?['AUDIT_READ']:['TASK_READ',...(role!=='VIEWER'?['TASK_CONTROL']:[]),...(role==='ADMIN'?['TASK_CREATE','TASK_CONFIG','AUDIT_READ','AUDIT_DETAIL_READ','ACCOUNT_ADMIN']:[])]};
    else if(path==='/api/capabilities')data=fixtureCapabilities(browser.capabilities??[{id:'MYSQL',role:'SOURCE',status:'AVAILABLE',note:''},{id:'PULSAR',role:'SINK',status:'PLANNED',note:''},
      {id:'POSTGRESQL',role:'SINK',status:'VERIFIED'},...analyticalTargets]);
    else if(options.method==='POST'&&['/api/tasks','/api/v1/tasks'].includes(path)){
      const config=JSON.parse(options.body).config;
      const task={id:config.pipelineId,revision:'revision-1',formatVersion:config.formatVersion,desired:'STOPPED',workerState:'STOPPED',sourceDatabase:config.databases.join(', '),sourceCluster:config.source.clusterId,targetSchema:config.targets.length+' targets',status:{},statusAvailable:true,observedAt:null,operations:[]};tasks.push(task);data=task;
    }else if(options.method==='POST')data=tasks[0];
    else data={tasks,invalidConfigs:[]};
    return{ok:true,status:200,json:async()=>data};
  };
  w.eval(messageProfilesScript);w.eval(analyticalLegacyScript);w.eval(jdbcProfilesScript);w.eval(datasetScript);w.eval(script+'\nwindow.testTaskCreation=taskCreation;window.testConfigFromForm=configFromForm;window.testRenderFidelity=renderFidelity;window.testBlocksImport=blocksImport;');w.eval(configurationScript);w.eval(auditScript);w.eval(accountsScript);w.eval(systemSettingsScript);w.eval(connectionsScript);w.eval(managedFilesScript);w.eval(readinessScript);w.eval(explorerScript);w.eval(validationScript);w.eval(recoveryScript);w.eval(handoffScript);w.eval(voterScript);w.eval(nodeRecoveryScript);w.eval(nodeSettingsScript);return{dom,w,d:w.document,calls,authCalls,setupCalls,browser};
}
test('fidelity preview distinguishes binding conflicts, bounds risk details and hides unknown errors',async()=>{
 const {dom,w,d}=setup();
 try{
  await flush();
  const preview=info=>{
   const view=d.createElement('div');
   w.testRenderFidelity(view,{policy:'LEGACY',...info});
   return view.textContent;
  };
  assert.match(preview({reason:'FIDELITY_INSPECTION_AMBIGUOUS'}),/多个核验器/);
  assert.doesNotMatch(preview({reason:'secret'}),/secret/);
  const targets={out:{policy:'AUTO',riskCount:25,omittedRiskCount:9,risks:[]}};
  assert.match(preview({targets}),/共 25 项风险，已省略 9 项/);
  d.getElementById('language').click();
  assert.match(preview({targets}),/25 risks in total, 9 omitted/);
  assert.match(preview({reason:'FIDELITY_EMPTY_ROUTE'}),/No source table/);
 }finally{dom.window.close();}
});
test('fidelity distinguishes draft requirements from an executable plan in both locales',async()=>{
 const {dom,w,d}=setup();
 try{
  await flush();
  const draft={origin:'IMPORT',pinned:false,policy:'AUTO',reason:'FIDELITY_INSPECTION_REQUIRED',admitted:false,
   targets:{native:{policy:'STRICT_NATIVE',risks:[]},other:{policy:'LOSSLESS',risks:[]}}};
  const render=()=>{
   const view=d.createElement('div');
   w.testRenderFidelity(view,draft);
   return view.textContent;
  };
  assert.match(render(),/尚未固定执行计划.*native · 严格原生保真.*other · 可逆无损/);
  const blocked=fidelity=>w.testBlocksImport({projectionPreview:{fidelity}});
  assert.equal(blocked(draft),false);
  assert.equal(blocked({...draft,pinned:true}),true);
  assert.equal(blocked({...draft,reason:undefined}),true);
  assert.equal(blocked({admitted:false}),true);
  d.getElementById('language').click();
  assert.match(render(),/No execution plan has been pinned.*Strict native fidelity.*Lossless/);
 }finally{dom.window.close();}
});
test('translates Files labels and CA examples on first load and after changing language', async () => {
 const {dom,d}=setup();
 try {
  await flush();
  const label=key=>d.querySelector('[data-i18n="'+key+'"]').textContent;
  assert.equal(label('managedFiles'),'文件管理');
  assert.equal(label('managedFileReload'),'刷新');
  assert.equal(label('managedFileContent'),'文件（最多 1 MiB）');
  assert.equal(label('managedFileCa'),'CA 证书');
  assert.equal(label('managedFileUpload'),'上传文件');
  assert.equal(label('managedFileExamples'),'JDBC CA 引用示例');
  assert.deepEqual([...d.querySelectorAll('.workspace-nav button')].slice(0,2).map(button=>button.id),['nodes-nav','tasks-nav']);
  d.getElementById('language').click();
  assert.equal(label('managedFiles'),'Files');
  assert.equal(label('managedFileKind'),'File type');
  assert.equal(label('managedFileContent'),'File (up to 1 MiB)');
  assert.equal(label('managedFileExamples'),'JDBC CA reference examples');
 } finally {dom.window.close();}
});
async function login(ui){await flush();ui.d.getElementById('token').value=token;ui.d.getElementById('login-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();}
registerHandoffTests({setup,flush,login});
function detailFixture(role='ADMIN'){
 const task={id:'details',revision:'revision',formatVersion:1,desired:'PAUSED',workerState:'PAUSED',status:{run_state:'PAUSED'},destinations:[],operations:[{id:'check',action:'VALIDATE',status:'SUCCEEDED',code:'VALIDATION_DIFFERENCES',validation:{reportId:'report'}}]},ui=setup([task],role),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options={})=>{
  let data;
  if(path==='/api/tasks/details/validations/report')data={state:'COMPLETE',code:'VALIDATION_DIFFERENCES',sourceComplete:true,tables:[{id:'table',database:'db',name:'<img src=x>'}],results:{table:{target:'pg',tableId:'table',sourceRows:2,targetRows:2,missing:1,extra:1,changed:1}}};
  else if(path.endsWith('/differences')){ui.calls.push({path,...options});const body=JSON.parse(options.body);data={target:'pg',tableId:'table',columns:[{name:'note',type:'STRING'},{name:'optional',type:'STRING'}],items:body.after?[{identityHash:'c'.repeat(64),kind:'EXTRA'}]:[{identityHash:'a'.repeat(64),kind:'CHANGED'},{identityHash:'b'.repeat(64),kind:'MISSING'}],next:body.after?null:'b'.repeat(64)};}
  else if(path.endsWith('/values')){ui.calls.push({path,...options});const body=JSON.parse(options.body);data={columns:[{name:'<svg onload=alert(1)>',type:'STRING'},{name:'optional',type:'STRING'}],values:{expected:[{present:true,value:'before'},{present:true,value:null}],actual:body.identityHash.startsWith('b')?null:[{present:true,value:'<img src=x onerror=alert(1)>'},{present:true,value:'SQL NULL'}]}};}
  else return fallback(path,options);
  return{ok:true,status:200,json:async()=>data};
 };return ui;
}
test('admin reveals raw differences as text, distinguishes NULL, and sends page cursors',async()=>{
 const ui=detailFixture();try{
  await login(ui);ui.d.querySelector('[data-validation-report]').click();await flush();ui.d.querySelector('[data-validation-differences]').click();await flush();ui.d.querySelector('[data-validation-values]').click();await flush();
  const section=ui.d.querySelector('.validation-differences');assert.match(section.textContent,/<img src=x onerror=alert\(1\)>/);assert.equal(section.querySelectorAll('img,svg').length,0);assert.equal([...section.querySelectorAll('.badge')].filter(node=>node.textContent==='SQL NULL').length,1);assert.ok([...section.querySelectorAll('pre')].some(node=>node.textContent==='SQL NULL'));
  section.querySelectorAll('[data-validation-values]')[1].click();await flush();assert.match(ui.d.querySelector('.validation-differences').textContent,/不存在该行/);
  const next=[...ui.d.querySelectorAll('.validation-differences > button')].find(button=>button.textContent==='下一页');next.click();await flush();const pages=ui.calls.filter(call=>call.path.endsWith('/differences'));assert.equal(JSON.parse(pages[1].body).after,'b'.repeat(64));assert.ok(pages[1].headers['X-Request-ID']);assert.equal(ui.w.sessionStorage.length,0);
 }finally{ui.dom.window.close();}
});
test('summary readers do not receive raw-detail buttons',async()=>{
 for(const role of ['VIEWER','OPERATOR']){const ui=detailFixture(role);try{await login(ui);ui.d.querySelector('[data-validation-report]').click();await flush();assert.match(ui.d.getElementById('task-detail').textContent,/db\.<img src=x>/);assert.equal(ui.d.querySelector('[data-validation-differences]'),null);assert.equal(ui.d.querySelector('[data-validation-values]'),null);}finally{ui.dom.window.close();}}
});

test('historical validation reports can be discovered after their operations leave the task history',async()=>{
 const task={id:'archive',formatVersion:1,workerState:'STOPPED',operations:[],status:{},destinations:[]};
 const ui=setup([task],'VIEWER'),fetch=ui.w.fetch;
 const first={id:'archived-first',createdAt:'2026-11-17T07:00:00Z'};
 const second={id:'archived-second',createdAt:'2026-11-16T07:00:00Z'};
 ui.w.fetch=async(path,options)=>{
  if(path.startsWith('/api/tasks/archive/validations?')){
   const next=path.includes('&after=');
   return{ok:true,status:200,json:async()=>({reports:[next?second:first],nextCursor:next?null:'older-cursor'})};
  }
  if(path==='/api/tasks/archive/validations/'+second.id)
   return{ok:true,status:200,json:async()=>({id:second.id,state:'COMPLETE',code:'VALIDATION_MATCH',results:{}})};
  return fetch(path,options);
 };
 try{
  await login(ui);
  ui.d.querySelector('[data-validation-catalog]').click();await flush();
  assert.ok(ui.d.querySelector('[data-validation-report="'+first.id+'"]'));
  const next=[...ui.d.querySelectorAll('.validation-catalog-actions button')].find(button=>button.textContent==='下一页');
  next.click();await flush();
  ui.d.querySelector('[data-validation-report="'+second.id+'"]').click();await flush();
  assert.match(ui.d.querySelector('.validation-panel').textContent,/archived-second.*数据匹配/);
  assert.equal(ui.d.querySelector('[data-validation-values]'),null);
 }finally{ui.dom.window.close();}
});

test('opening a validation report by exact ID uses its scoped endpoint and preserves the prior directory page',async()=>{
 const task={id:'archive',formatVersion:1,workerState:'STOPPED',operations:[],status:{},destinations:[]};
 const ui=setup([task],'VIEWER'),fetch=ui.w.fetch,requests=[];
 const reportId='a4500000-1223-4abc-8abc-0123456789ab',olderId='a4500000-1223-4abc-8abc-0123456789ac';
 ui.w.fetch=async(path,options)=>{
  if(path.startsWith('/api/tasks/archive/validations?')){
   const older=path.includes('&after=');
   return{ok:true,status:200,json:async()=>({reports:[{id:older?olderId:'latest',createdAt:'2026-11-16T07:00:00Z'}],nextCursor:older?null:'older'})};
  }
  if(path.startsWith('/api/tasks/archive/validations/')){
   requests.push(path);
   return{ok:true,status:200,json:async()=>({id:reportId,state:'COMPLETE',code:'VALIDATION_MATCH',results:{}})};
  }
  return fetch(path,options);
 };
 try{
  await login(ui);ui.d.querySelector('[data-validation-catalog]').click();await flush();
  const button=name=>[...ui.d.querySelectorAll('.validation-catalog-actions button')].find(item=>item.textContent===name);
  button('下一页').click();await flush();
  assert.ok(ui.d.querySelector('[data-validation-report="'+olderId+'"]'));
  const search=ui.d.querySelector('[data-validation-search]');
  search.focus();ui.w.RivomeshConfiguration.render();
  assert(!search.isConnected);
  assert.equal(ui.d.activeElement,ui.d.querySelector('[data-validation-search]'));
  const logout=ui.d.getElementById('logout');
  ui.d.getElementById('session-info').click();
  logout.focus();ui.w.RivomeshConfiguration.render();
  assert.equal(ui.d.activeElement,logout);
  ui.d.querySelector('[data-validation-search]').click();
  const dialog=ui.d.querySelector('.validation-report-search'),input=dialog.querySelector('[name="reportId"]');
  const submit=()=>dialog.querySelector('form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  assert.equal(ui.d.activeElement,input);
  assert.equal(ui.d.getElementById(dialog.getAttribute('aria-labelledby')).textContent,'按报告 ID 打开');
  input.value='../other-task';submit();await flush();
  assert.equal(requests.length,0);assert.match(dialog.querySelector('[role="alert"]').textContent,/有效的报告 ID/);
  input.value=olderId;submit();await flush();
  assert.match(dialog.querySelector('[role="alert"]').textContent,/报告 ID 与输入不符/);
  assert.equal(ui.d.querySelector('[data-validation-report="'+reportId+'"]'),null);
  input.value=' '+reportId.toUpperCase()+' ';submit();await flush();
  assert.deepEqual(requests,[olderId,reportId].map(id=>'/api/tasks/archive/validations/'+id));
  assert.equal(ui.d.querySelector('.validation-report-search'),null);
  const card=ui.d.querySelector('[data-validation-report="'+reportId+'"]').closest('article');
  assert.equal(card.querySelector('strong').textContent,'校验报告');
  assert.equal(card.querySelector('details:not([open]) code').textContent,reportId);
  assert.match(card.textContent,/数据匹配/);assert.equal(card.querySelector('[data-validation-values]'),null);
  const disclosure=card.querySelector('details'),identifier=disclosure.querySelector('summary');
  disclosure.open=true;disclosure.dispatchEvent(new ui.w.Event('toggle'));identifier.focus();
  ui.w.RivomeshConfiguration.render();
  assert.equal(ui.d.activeElement.closest('details[open]').querySelector('code').textContent,reportId);
  button('返回历史目录').click();assert.ok(ui.d.querySelector('[data-validation-report="'+olderId+'"]'));
  button('上一页').click();await flush();assert.ok(ui.d.querySelector('[data-validation-report="latest"]'));
 }finally{ui.dom.window.close();}
});

test('the report storage view is read only and reports protection without showing unknown filenames',async()=>{
 const reportId='a4500000-1223-4abc-8abc-0123456789ab';
 const task={id:'report-storage',formatVersion:1,workerState:'STOPPED',operations:[],status:{},destinations:[]};
 const ui=setup([task]),fallback=ui.w.fetch;
 const calls=[];
 ui.w.fetch=async(path,options)=>{
  const base='/api/tasks/report-storage/validations';
  if(path.startsWith(base+'?'))return{ok:true,status:200,json:async()=>({reports:[{id:reportId}],nextCursor:null})};
  if(path===base+'/'+reportId+'/storage'){
   calls.push({path,options});
   return{ok:true,status:200,json:async()=>({id:reportId,activity:'PROTECTED_ACTIVE',observedAt:'2026-11-18T09:00:00Z',
    files:{'rows.mv.db':8192,'summary.json':1024,'private-source-name':1000}})};
  }
  return fallback(path,options);
 };
 try{
  await login(ui);
  ui.d.querySelector('[data-validation-catalog]').click();await flush();
  ui.d.querySelector('[data-validation-storage="'+reportId+'"]').click();await flush();
  const dialog=ui.d.querySelector('.validation-storage-dialog');
  assert.equal(ui.d.getElementById(dialog.getAttribute('aria-labelledby')).textContent,'报告存储检查');
  assert.match(dialog.textContent,/报告受保护/);
  assert.match(dialog.textContent,/8,192 字节/);
  assert.ok(!dialog.textContent.includes('private-source-name'));
  assert.equal(dialog.querySelectorAll('button').length,1);
  assert.equal(calls.length,1);assert.equal(calls[0].options.method,undefined);
 }finally{ui.dom.window.close();}
});

test('recovery receipt lookup reads earlier requests for the active task and withholds approval payloads',async()=>{
 const task={id:'recovery-archive',formatVersion:1,workerState:'STOPPED',operations:[],status:{},destinations:[]};
 const ui=setup([task],'ADMIN',{authenticated:false,taskControlScope:'GLOBAL',recoverySkip:false}),fallback=ui.w.fetch;
 const paths=[],id='original_correction_request';
 let mismatch=true;
 ui.w.fetch=async(path,options)=>{
  const endpoint='/api/tasks/recovery-archive/recovery-receipts/'+id;
  if(path!==endpoint)return fallback(path,options);
  paths.push(path);
  return{ok:true,status:200,json:async()=>({kind:'CONTROL_OPERATION',taskId:mismatch?'another-task':task.id,id,
   action:'CORRECTION_EXECUTE',status:'SUCCEEDED',code:'CORRECTION_COMPLETED',createdAt:'2026-11-18T09:00:00Z',
   ownerNodeId:'agent-a',actorId:'admin',subscriptionId:'warehouse',references:{failureEvidenceId:'evidence-id-001',reason:'private-reference'},
   correction:{importJson:'private values'},reason:'private reason',result:{rows:['private-row']}})};
 };
 try{
  await login(ui);
  ui.d.querySelector('[data-recovery-receipt-lookup]').click();
  const dialog=ui.d.querySelector('.recovery-dialog'),input=dialog.querySelector('[name=requestId]');
  const submit=()=>dialog.querySelector('form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  assert.equal(ui.d.activeElement,input);
  input.value='../other-task';submit();await flush();
  assert.equal(paths.length,0);assert.match(dialog.querySelector('[role=alert]').textContent,/有效的管理请求 ID/);
  input.value=id;submit();await flush();
  assert.match(dialog.querySelector('[role=alert]').textContent,/返回的回执与当前请求不符/);
  mismatch=false;submit();await flush();
  const result=dialog.querySelector('[data-recovery-receipt-result]');
  assert.match(result.textContent,/原始|手工修正/);
  assert.match(result.textContent,/agent-a.*warehouse.*evidence-id-001/s);
  assert.ok(!result.textContent.includes('private'));
  assert.equal(paths.length,2);
  dialog.dispatchEvent(new ui.w.Event('cancel',{cancelable:true}));
  assert(!dialog.isConnected);
 }finally{ui.dom.window.close();}
});

test('Kafka review submits a paused target and opens only the verified native receipt fields',async()=>{
 const action='REVIEW_KAFKA_RECEIPTS',id='verified_kafka_review',code='PRECEDING_KAFKA_RECEIPTS_VERIFIED';
 const task={id:'kafka-review',revision:'task-revision',formatVersion:1,workerState:'PAUSED',desired:'PAUSED',statusAvailable:true,
  status:{run_state:'PAUSED',subscriptions:[{id:'kafka',state:'PAUSED',errorGeneration:17,
   failurePhase:'TARGET_APPLY',acknowledged:6,failedSequence:7}]},destinations:[{id:'kafka',product:'KAFKA',mappings:{}}],
  operations:[{id,action,code,status:'SUCCEEDED'}]};
 const session={authenticated:false,taskControlScope:'GLOBAL',recoveryReview:true};
 const ui=setup([task],'ADMIN',session),fallback=ui.w.fetch;
 const submit='/api/tasks/'+task.id+'/actions',lookup='/api/tasks/'+task.id+'/recovery-receipts/'+id;
 let mismatchedTarget=true;
 ui.w.fetch=async(path,options)=>{
  if(path!==lookup)return fallback(path,options);
  return{ok:true,status:200,json:async()=>({kind:'CONTROL_OPERATION',taskId:task.id,id,action,code,status:'SUCCEEDED',
   subscriptionId:'kafka',kafkaReview:{status:code,target:mismatchedTarget?'other':'kafka',observedAt:'2026-11-18T09:00:00Z',
    epoch:'3',errorGeneration:'17',acknowledgedSequence:'6',failedSequence:'7',observedTopicIdentitySha256:'a'.repeat(64),
    nativeReceipts:[{namespace:'orders',offset:'31',payloadSha256:'b'.repeat(64),body:'hidden raw bytes'}]}})};
 };
 try{
  await login(ui);
  ui.d.querySelector('[data-kafka-receipt-review="kafka"]').click();await flush();
  const posted=ui.calls.find(call=>call.path===submit);
  assert.ok(posted.headers['X-Request-ID']);
  assert.deepEqual(JSON.parse(posted.body),{action,expectedRevision:'task-revision',errorCount:17,subscriptionId:'kafka'});
  ui.d.querySelector('[data-recovery-receipt-request="'+id+'"]').click();await flush();
  const dialog=ui.d.querySelector('.recovery-dialog');
  assert.match(dialog.querySelector('[role=alert]').textContent,/回执与当前请求不符/);
  mismatchedTarget=false;
  dialog.querySelector('form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const result=dialog.querySelector('[data-recovery-receipt-result]');
  assert.match(result.textContent,/orders · 位点 31/);
  assert.ok(result.textContent.includes('b'.repeat(64)));
  assert.ok(!result.textContent.includes('hidden raw bytes'));
 }finally{ui.dom.window.close();}
 for(const [role,model] of [['OPERATOR',task],['ADMIN',{...task,desired:'RUNNING'}]]){
  const blocked=setup([model],role,{authenticated:false,taskControlScope:'GLOBAL',recoveryReview:true});
  try{await login(blocked);assert.equal(blocked.d.querySelector('[data-kafka-receipt-review]'),null);}
  finally{blocked.dom.window.close();}
 }
});

test('Kafka notice preview is bound to the verified receipt and displays publication blocked',async()=>{
 const id='verified_notice_review',target='kafka',code='PRECEDING_KAFKA_RECEIPTS_VERIFIED';
 const version='4d8d04a0-d50d-400f-baa6-223864edbeb5',topicId='cKtKfC5KQGq-qM1RDCb_3w';
 const task={id:'notice-preview',revision:'task-revision',formatVersion:1,workerState:'PAUSED',desired:'PAUSED',statusAvailable:true,
  status:{run_state:'PAUSED'},destinations:[{id:target,product:'KAFKA',kafkaNoticePlanningAvailable:true}],
  operations:[{id,action:'REVIEW_KAFKA_RECEIPTS',code,status:'SUCCEEDED'}]};
 const ui=setup([task],'ADMIN',{authenticated:false,taskControlScope:'GLOBAL',recoveryReview:true}),fallback=ui.w.fetch;
 const base='/api/tasks/'+task.id,requests=[];
 let publishing=true;
 let coverage={status:'INCOMPLETE',code:'KAFKA_NOTICE_CATALOG_RETAINED_REVISION_MISSING'};
 let approvalScope=null;
 const approvalRequests=[];
 const preflightRequests=[];
 let preflightAuthorizes=true,fixedHistory=false;
 const dispatches=[];
 ui.w.fetch=async(path,options)=>{
  if(path===base+'/recovery-receipts/'+id)return{ok:true,status:200,json:async()=>({kind:'CONTROL_OPERATION',taskId:task.id,
   id,action:'REVIEW_KAFKA_RECEIPTS',status:'SUCCEEDED',code,subscriptionId:target,kafkaReview:{status:code,target,
    observedAt:'2026-11-18T09:00:00Z',epoch:'3',errorGeneration:'17',acknowledgedSequence:'6',failedSequence:'7',
    observedTopicIdentitySha256:'a'.repeat(64),originalFailure:{journalGeneration:'retained'},
    nativeReceipts:[{namespace:'orders',offset:'31',payloadSha256:'b'.repeat(64)}]}})};
  if(path===base+'/kafka-notice-approvals'){
   assert.equal(options.headers['X-CSRF-Token'],'test-csrf');
   const request={id:options.headers['X-Request-ID'],body:JSON.parse(options.body)};
   approvalRequests.push(request);
   if(approvalRequests.length===1)return{ok:false,status:503,json:async()=>({code:'CONTROL_STORE_UNAVAILABLE'})};
   return{ok:true,status:200,json:async()=>({id:request.id,taskId:task.id,status:fixedHistory?'RECORDED':'RECORDED_BLOCKED',
    executionAuthorized:false,approvalScopeSha256:approvalScope})};
  }
  if(path===base+'/kafka-notice-approvals/'+approvalRequests.at(-1)?.id+'/preflight'){
   assert.equal(options.headers['X-CSRF-Token'],'test-csrf');
   preflightRequests.push(JSON.parse(options.body));
   return{ok:true,status:200,json:async()=>({status:fixedHistory?'SENDER_READY':'SENDER_BLOCKED',executionAuthorized:preflightAuthorizes,
    approvalRequestId:approvalRequests.at(-1).id,approvalScopeSha256:approvalScope,controlTopicId:topicId,payloadSha256:'d'.repeat(64),
    task:{taskId:task.id,revision:task.revision,configurationVersion:version},failure:{failedSequence:'7',targetId:target},
    precedingPhysicalReceipt:{status:'VERIFIED',receiptSha256:'f'.repeat(64),signature:'private display fixture'},
    blockers:fixedHistory?[]:['KAFKA_NOTICE_HISTORICAL_OWNERSHIP_UNVERIFIED','KAFKA_NOTICE_TOPIC_ID_PRODUCE_REQUIRED']})};
  }
  if(path===base+'/kafka-notice-approvals/'+approvalRequests.at(-1)?.id+'/dispatch'){
   assert.equal(options.headers['X-CSRF-Token'],'test-csrf');
   const sent={id:options.headers['X-Request-ID'],body:JSON.parse(options.body)};
   dispatches.push(sent);
   if(dispatches.length===1)return{ok:false,status:503,json:async()=>({code:'CONTROL_STORE_UNAVAILABLE'})};
   return{ok:true,status:200,json:async()=>({kind:'KAFKA_NOTICE_DISPATCH',id:sent.id,taskId:task.id,status:'PENDING',
    approvalRequestId:approvalRequests.at(-1).id,approvalScopeSha256:approvalScope})};
  }
  if(path!==base+'/kafka-notice-plan')return fallback(path,options);
  assert.equal(options.headers['X-CSRF-Token'],'test-csrf');
  requests.push(JSON.parse(options.body));
  return{ok:true,status:200,json:async()=>({status:'KAFKA_NOTICE_PLAN_REVIEWED',executionAuthorized:publishing,
   publicationBlockCode:fixedHistory?'KAFKA_NOTICE_APPROVAL_REQUIRED':'KAFKA_NOTICE_GLOBAL_OWNERSHIP_UNVERIFIED',approvalSha256:'c'.repeat(64),
   catalogCoverage:coverage,
   approvalScopeSha256:approvalScope,approvalBlockers:fixedHistory?[]:['KAFKA_NOTICE_HISTORICAL_OWNERSHIP_UNVERIFIED'],
   writerEntitlement:{status:'VERIFIED_AT_REVIEW',code:'KAFKA_NOTICE_WRITER_EFFECTIVE_PERMISSIONS_VERIFIED'},
   plan:{task:{taskId:task.id,revision:task.revision,configurationVersion:version},predecessorRequestId:id,payloadSha256:'d'.repeat(64),failure:{failedSequence:'7'},
    controlTopic:{targetId:target,topicName:'control.events',topicId},credential:'not sent to the DOM'}})};
 };
 try{
  await login(ui);ui.d.querySelector('[data-recovery-receipt-request="'+id+'"]').click();await flush();
  const section=ui.d.querySelector('[data-kafka-notice-preview]'),button=section.querySelector('button');
  button.click();await flush();
  assert.match(section.textContent,/回执与当前请求不符/);
  publishing=false;button.click();await flush();
  assert.deepEqual(requests,[{expectedRevision:'task-revision',predecessorRequestId:id},{expectedRevision:'task-revision',predecessorRequestId:id}]);
  assert.match(section.textContent,/发布受阻.*control.events/s);
  assert.match(section.textContent,/历史配置仍需补齐物理 Topic 归属证据/);
  assert.match(section.textContent,/已核对独立 Kafka 写入身份/);
  assert.ok(section.textContent.includes('d'.repeat(64)));
  assert.ok(!section.textContent.includes('not sent to the DOM'));
  assert.equal(section.querySelectorAll('button').length,1);
  coverage={status:'VERIFIED_AT_REVIEW',code:'KAFKA_NOTICE_CATALOG_RESTORABLE_ROUTES_VERIFIED'};
  button.click();await flush();
  assert.match(section.textContent,/已核对生效和可回退配置当前指向的 Kafka Topic/);
  assert.match(section.textContent,/发布受阻/);
  assert.equal(section.querySelectorAll('button').length,1);
  approvalScope='e'.repeat(64);
  button.click();await flush();
  const approve=section.querySelectorAll('button')[1];
  assert.match(approve.textContent,/登记条件审批/);
  approve.click();await flush();
  assert.ok(!approve.disabled);
  approve.click();await flush();
  assert.equal(approvalRequests.length,2);
  assert.deepEqual(approvalRequests[0],approvalRequests[1]);
  assert.deepEqual(approvalRequests[0].body,{expectedRevision:'task-revision',predecessorRequestId:id,
   approvalScopeSha256:approvalScope});
  assert.match(section.textContent,/审批已登记，通知仍未获准发送/);
  assert.ok(approve.disabled);
  const preflight=section.querySelector('[data-kafka-notice-preflight]'),check=preflight.querySelector('button');
  check.click();await flush();
  assert.match(preflight.textContent,/回执与当前请求不符/);
  preflightAuthorizes=false;check.click();await flush();
  assert.match(preflight.textContent,/已核实本次故障的确切前序 ACK/);
  assert.match(preflight.textContent,/历史归属仍待核实，通知继续受阻/);
  assert.match(preflight.textContent,/发送端必须按已审批的物理 Topic UUID 写入/);
  assert.ok(!preflight.textContent.includes('private display fixture'));
  assert.equal(preflight.querySelectorAll('button').length,1);
  assert.deepEqual(preflightRequests,Array(2).fill({expectedRevision:task.revision,approvalScopeSha256:approvalScope}));
  assert.deepEqual(dispatches,[]);

  fixedHistory=true;approvalScope='f'.repeat(64);coverage.fixedHistorySha256='a'.repeat(64);
  button.click();await flush();
  const fixedApproval=section.querySelectorAll('button')[1];
  assert.equal(fixedApproval.textContent,'登记审批');
  fixedApproval.click();await flush();
  const verified=section.querySelector('[data-kafka-notice-preflight]');
  assert.equal(verified.querySelectorAll('button').length,1);
  verified.querySelector('button').click();await flush();
  const send=verified.querySelectorAll('button')[1];
  assert.equal(send.textContent,'发送缺口通知');
  send.click();await flush();
  assert.ok(!send.disabled);
  send.click();await flush();
  assert.deepEqual(dispatches[0],dispatches[1]);
  assert.deepEqual(dispatches[0].body,{expectedRevision:task.revision,approvalScopeSha256:approvalScope});
  assert.ok(send.disabled);
 }finally{ui.dom.window.close();}
});

test('Kafka terminal skip submits the exact reason only for the reviewed pre-send rejection',async()=>{
 const id='verified_skip_review',target='kafka',code='PRECEDING_KAFKA_RECEIPTS_VERIFIED';
 const task={id:'kafka-skip',revision:'task-revision',formatVersion:1,workerState:'PAUSED',desired:'PAUSED',statusAvailable:true,
  status:{run_state:'PAUSED'},destinations:[{id:target,product:'KAFKA',kafkaNoticePlanningAvailable:true,kafkaSkipAvailable:true}],
  operations:[{id,action:'REVIEW_KAFKA_RECEIPTS',code,status:'SUCCEEDED'}]};
 const ui=setup([task],'ADMIN',{authenticated:false,taskControlScope:'GLOBAL',recoveryReview:true}),fallback=ui.w.fetch;
 const base='/api/tasks/'+task.id,requests=[];
 const reason='Approved pre-send transaction gap';
 const approvalScopeSha256='e'.repeat(64);
 let attempt='SEND_ATTEMPTED';
 ui.w.fetch=async(path,options)=>{
  if(path===base+'/recovery-receipts/'+id)return{ok:true,status:200,json:async()=>({kind:'CONTROL_OPERATION',taskId:task.id,
   id,action:'REVIEW_KAFKA_RECEIPTS',status:'SUCCEEDED',code,subscriptionId:target,kafkaReview:{status:code,target,
    observedAt:'2026-11-21T12:00:00Z',epoch:'3',errorGeneration:'17',acknowledgedSequence:'6',failedSequence:'7',
    observedTopicIdentitySha256:'a'.repeat(64),originalFailure:{journalGeneration:'retained'},deliveryAttempt:attempt,
    nativeReceipts:[{namespace:'orders',offset:'31',payloadSha256:'b'.repeat(64)}]}})};
  if(path===base+'/kafka-notice-plan'){
   requests.push(JSON.parse(options.body));
   return{ok:true,status:200,json:async()=>({status:'KAFKA_NOTICE_PLAN_REVIEWED',executionAuthorized:false,
    publicationBlockCode:'KAFKA_NOTICE_APPROVAL_REQUIRED',approvalSha256:'c'.repeat(64),approvalScopeSha256,approvalBlockers:[],
    catalogCoverage:{fixedHistorySha256:'a'.repeat(64)},plan:{task:{taskId:task.id,revision:task.revision},
     predecessorRequestId:id,payloadSha256:'d'.repeat(64),failure:{failedSequence:'7'},terminal:{reason},
     controlTopic:{targetId:target,topicName:'control.events',topicId:'cKtKfC5KQGq-qM1RDCb_3w'}}})};
  }
  if(path===base+'/kafka-notice-approvals'){
   requests.push(JSON.parse(options.body));
   return{ok:true,status:200,json:async()=>({id:options.headers['X-Request-ID'],taskId:task.id,status:'RECORDED',
    executionAuthorized:false,approvalScopeSha256,plan:{terminal:{reason}}})};
  }
  return fallback(path,options);
 };
 try{
  await login(ui);
  const open=()=>ui.d.querySelector('[data-recovery-receipt-request="'+id+'"]').click();
  open();await flush();
  assert.equal(ui.d.querySelector('[data-recovery-label="kafkaSkip"]'),null);
  ui.d.querySelector('[data-recovery-label="recoveryClose"]').click();
  attempt='REJECTED_BEFORE_SEND';
  open();await flush();
  const field=ui.d.querySelector('[data-kafka-notice-preview] details input');
  field.value=reason;
  field.closest('form').dispatchEvent(new ui.w.Event('submit',{cancelable:true}));
  await flush();
  assert.match(ui.d.querySelector('[data-kafka-notice-preview]').textContent,/推进此订阅的断点/);
  ui.d.querySelector('[data-recovery-label="kafkaNoticeApproveFixed"]').click();await flush();
  const reviewed={expectedRevision:task.revision,predecessorRequestId:id,skipReason:reason};
  assert.deepEqual(requests,[reviewed,{...reviewed,approvalScopeSha256}]);
  assert.ok(ui.d.querySelector('[data-kafka-notice-preflight]'));
 }finally{ui.dom.window.close();}
});

for(const product of ['DORIS','REDIS_STREAMS','NATS_JETSTREAM','PULSAR','RABBITMQ']){
test(product+' destination receipt is scoped to a paused target and displays its exact digest',async()=>{
 const task={id:'analytics-receipt',revision:'current-revision',formatVersion:1,desired:'PAUSED',workerState:'PAUSED',
  statusAvailable:true,status:{run_state:'PAUSED',subscriptions:[
   {id:'dw',state:'PAUSED',errorGeneration:3,failurePhase:'TARGET_APPLY',acknowledged:7},
   {id:'pg',state:'PAUSED',errorGeneration:3,failurePhase:'TARGET_APPLY',acknowledged:8}]},
  destinations:[{id:'dw',product,rabbitReceiptReviewAvailable:product==='RABBITMQ'},{id:'pg',product:'RABBITMQ'}],operations:[]};
 const ui=setup([task],'ADMIN',{authenticated:false,taskControlScope:'GLOBAL',recoveryReview:true}),fallback=ui.w.fetch;
 const requests=[];
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/tasks/'+task.id+'/destination-receipt')return fallback(path,options);
  assert.equal(options.headers['X-CSRF-Token'],'test-csrf');
  requests.push(JSON.parse(options.body));
  return {ok:true,status:200,json:async()=>({status:'PRECEDING_RECEIPT_VERIFIED',target:'dw',product,
   errorGeneration:'3',acknowledgedSequence:'7',nativeReceiptSha256:'e'.repeat(64)})};
 };
 try{
  await login(ui);
  const buttons=ui.d.querySelectorAll('[data-materialized-receipt-review]');
  assert.equal(buttons.length,1);
  assert.equal(buttons[0].dataset.materializedReceiptReview,'dw');
  buttons[0].click();await flush();
  assert.deepEqual(requests,[{expectedRevision:task.revision,subscriptionId:'dw',errorGeneration:3}]);
  assert.match(buttons[0].parentElement.textContent,/已核对故障前最近一笔已确认回执/);
  assert.ok(buttons[0].parentElement.textContent.includes('e'.repeat(64)));
 }finally{ui.dom.window.close();}
});
}

for(const ratis of [false,true]){
test(`${ratis?'Ratis':'JDBC'} Kafka physical receipt shows only evidence for the current configuration and ACK`,async()=>{
 const id='physical_receipt_review',target='kafka',code='PRECEDING_KAFKA_RECEIPTS_VERIFIED';
 const version='f438d9a1-02ed-41c8-9c55-27eb804bd980';
 const task={id:'physical-receipt',revision:'task-revision',formatVersion:1,
  [ratis?'configurationVersion':'activeConfigurationVersion']:version,
  workerState:'PAUSED',desired:'PAUSED',statusAvailable:true,status:{run_state:'PAUSED'},
  destinations:[{id:target,product:'KAFKA'}],operations:[{id,action:'REVIEW_KAFKA_RECEIPTS',code,status:'SUCCEEDED'}]};
 const ui=setup([task],'ADMIN',{authenticated:false,taskControlScope:ratis?'LOCAL':'GLOBAL',recoveryReview:true}),fallback=ui.w.fetch;
 const base='/api/tasks/'+task.id,requests=[];
 const exact={targetId:target,configurationVersion:version,acknowledgedSequence:'6'};
 let reply={...exact,status:'MISSING',code:'KAFKA_PHYSICAL_RECEIPT_UNVERIFIED'};
 ui.w.fetch=async(path,options)=>{
  if(ratis&&path==='/api/session'){
   const response=await fallback(path,options);
   if(!response.ok)return response;
   const identity=await response.json();
   return {...response,json:async()=>({...identity,ratisTaskCommands:true})};
  }
  if(ratis&&path.startsWith('/api/cluster/tasks'))return {ok:true,status:200,json:async()=>({tasks:[],next:null})};
  if(path===base+'/recovery-receipts/'+id)return{ok:true,status:200,json:async()=>({kind:'CONTROL_OPERATION',taskId:task.id,
   id,action:'REVIEW_KAFKA_RECEIPTS',status:'SUCCEEDED',code,subscriptionId:target,kafkaReview:{status:code,target,
    observedAt:'2026-11-18T09:00:00Z',epoch:'3',errorGeneration:'17',acknowledgedSequence:'6',failedSequence:'7',
    observedTopicIdentitySha256:'a'.repeat(64),originalFailure:{journalGeneration:'retained'},
    nativeReceipts:[{namespace:'orders',offset:'31',payloadSha256:'b'.repeat(64)}]}})};
  if(path!==base+'/kafka-physical-receipt')return fallback(path,options);
  assert.equal(options.headers['X-CSRF-Token'],'test-csrf');
  requests.push(JSON.parse(options.body));
  return{ok:true,status:200,json:async()=>reply};
 };
 try{
  await login(ui);ui.d.querySelector('[data-recovery-receipt-request="'+id+'"]').click();await flush();
  const section=ui.d.querySelector('[data-kafka-physical-receipt]'),button=section.querySelector('button');
  assert.equal(ui.d.querySelector('[data-kafka-notice-preview]'),null);
  button.click();await flush();
  assert.match(section.textContent,/缺少可核实的物理收据/);
  reply={status:'UNREACHABLE',code:'OWNER_QUERY_UNAVAILABLE'};
  button.click();await flush();
  assert.match(section.textContent,/暂时无法读取物理收据/);
  reply={...exact,status:'VERIFIED',code:'KAFKA_PHYSICAL_RECEIPT_VERIFIED',configurationVersion:'older',
   receiptSha256:'d'.repeat(64),publishedAt:'2026-11-18T09:00:00Z',acknowledgedAt:'2026-11-18T09:00:01Z',
   signature:'private data should never render'};
  button.click();await flush();
  assert.match(section.textContent,/回执与当前请求不符/);
  reply.configurationVersion=version;
  button.click();await flush();
  assert.match(section.textContent,/已核实本次故障的确切前序 ACK/);
  assert.ok(section.textContent.includes('d'.repeat(64)));
  assert.ok(!section.textContent.includes('private data should never render'));
  assert.equal(section.querySelectorAll('button').length,1);
  assert.deepEqual(requests,Array(4).fill({expectedRevision:task.revision,predecessorRequestId:id}));
 }finally{ui.dom.window.close();}
});
}

test('retention review shows the existing hold, requires approval, and retries the identical request',async()=>{
 const reportId='a4500000-1223-4abc-8abc-0123456789ab';
 const task={id:'retention-review',revision:'task-revision',formatVersion:1,workerState:'STOPPED',status:{},destinations:[],
  operations:[{id:'validation_report_request',action:'VALIDATE',status:'SUCCEEDED',validation:{reportId}}]};
 const ui=setup([task]),fallback=ui.w.fetch,calls=[],base='/api/tasks/'+task.id+'/validations/'+reportId;
 ui.w.fetch=async(path,options)=>{
  if(path===base+'/storage')return{ok:true,status:200,json:async()=>({id:reportId,activity:'ACTIVITY_UNKNOWN',observedAt:'2026-11-18T09:00:00Z',
   retentionMinimumDays:30,retention:{reportId,requestId:'previous_review',minimumDays:60,actorId:'admin-a',
    minimumRetainUntil:'2027-01-17T09:00:00Z'},files:{'rows.mv.db':8192}})};
  if(path!==base+'/retention')return fallback(path,options);
  calls.push(options);
  if(calls.length===1)throw new Error('Temporary network error');
  return{ok:true,status:202,json:async()=>task};
 };
 try{
  await login(ui);
  ui.d.querySelector('[data-validation-storage]').click();await flush();
  const dialog=ui.d.querySelector('.validation-storage-dialog'),form=dialog.querySelector('form'),
   approval=form.querySelector('[name=approved]'),days=form.querySelector('[name=minimumDays]');
  assert.match(dialog.textContent,/admin-a/);assert.equal(days.min,'30');assert.equal(days.value,'60');
  const submit=()=>form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  submit();await flush();assert.equal(calls.length,0);
  days.value='90';approval.checked=true;submit();await flush();
  assert.equal(calls.length,1);
  assert.deepEqual(JSON.parse(calls[0].body),{minimumDays:90,approved:true,expectedRevision:'task-revision',expectedReviewId:'previous_review'});
  assert.equal(calls[0].headers['X-CSRF-Token'],'test-csrf');
  submit();await flush();assert.equal(calls.length,2);
  assert.equal(calls[1].body,calls[0].body);
  assert.equal(calls[1].headers['X-Request-ID'],calls[0].headers['X-Request-ID']);
  assert.ok(dialog.textContent.includes(calls[0].headers['X-Request-ID']));
 }finally{ui.dom.window.close();}
});

test('a Global viewer cannot open recovery or report-storage lookup controls',async()=>{
 const reportId='a4500000-1223-4abc-8abc-0123456789ab';
 const task={id:'restricted-receipt',formatVersion:1,workerState:'STOPPED',status:{},destinations:[],
  operations:[{id:'request_validated_001',action:'VALIDATE',status:'SUCCEEDED',validation:{reportId}}]};
 const ui=setup([task],'VIEWER',{authenticated:false,taskControlScope:'GLOBAL'});
 try{
  await login(ui);
  assert.ok(ui.d.querySelector('[data-validation-report]'));
  assert.equal(ui.d.querySelector('[data-validation-storage],[data-recovery-receipt-lookup],[data-recovery-receipt-request]'),null);
 }finally{ui.dom.window.close();}
});

test('capture recovery shows native header evidence as text and still requires retained event contents',async()=>{
 const task={id:'headers',formatVersion:1,workerState:'STOPPED',desired:'RUNNING',operations:[],destinations:[],
  status:{run_state:'ERROR',error_stage:'SOURCE_DECODE',error_code:'BINLOG_SCHEMA_WIDTH_CHANGED'}};
 const ui=setup([task]),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/tasks/headers/capture-recovery')return fallback(path,options);
  return {ok:true,status:200,json:async()=>({sourceAdmission:'SOURCE_CHECKPOINT_AVAILABLE',affectedSubscriptions:['warehouse'],
   actions:['PRESERVE_SOURCE_LOGS','REPAIR_CAPTURE_CAUSE'],nextTransactionHeaders:{scope:'BINLOG_HEADERS_ONLY',transactionId:'source-gtid',
    logFile:'mysql-bin.000042',startOffset:'1024',endOffset:'2048',tables:['sales.<img src=x>']}})};
 };
 try{
  await login(ui);ui.d.querySelector('.pipeline-failure button').click();await flush();
  const dialog=ui.d.querySelector('dialog.failure-review-dialog');
  assert.match(dialog.textContent,/原生 binlog 事务边界/);assert.match(dialog.textContent,/原始事件内容/);
  assert.match(dialog.textContent,/mysql-bin.000042.*1024–2048/);assert.match(dialog.textContent,/sales.<img src=x>/);
  assert.equal(dialog.querySelector('img'),null);assert.equal(dialog.querySelectorAll('button').length,1);
 }finally{ui.dom.window.close();}
});

test('admin explicitly retains current source bytes with a generation-bound durable request',async()=>{
 const task={id:'headers',revision:'source-revision',formatVersion:1,workerState:'STOPPED',desired:'RUNNING',captureLeaseState:'EXPIRED',operations:[],destinations:[],
  status:{run_state:'ERROR',error_stage:'SOURCE_DECODE',error_code:'BINLOG_SCHEMA_WIDTH_CHANGED'}};
 const ui=setup([task]),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/tasks/headers/capture-recovery')return fallback(path,options);
  return {ok:true,status:200,json:async()=>({sourceAdmission:'SOURCE_CHECKPOINT_AVAILABLE',affectedSubscriptions:['warehouse'],errorGeneration:4,
   actions:['PRESERVE_SOURCE_LOGS','REPAIR_CAPTURE_CAUSE'],nextTransactionHeaders:{scope:'BINLOG_HEADERS_ONLY',transactionId:'source-gtid',
    logFile:'mysql-bin.000042',startOffset:'1024',endOffset:'2048',tables:['sales.items'],boundaryHash:'a'.repeat(64)}})};
 };
 try{
  await login(ui);ui.d.querySelector('.pipeline-failure button').click();await flush();
  const retain=[...ui.d.querySelectorAll('dialog button')].find(button=>button.textContent==='留存原始事务');assert.ok(retain);
  assert.equal(ui.calls.filter(call=>call.path.endsWith('/actions')).length,0);
  retain.click();await flush();
  const sent=ui.calls.find(call=>call.path.endsWith('/actions'));assert.ok(sent.headers['X-Request-ID']);
  assert.deepEqual(JSON.parse(sent.body),{action:'CAPTURE_RETAIN',expectedRevision:'source-revision',errorCount:4,boundaryHash:'a'.repeat(64)});
  assert.equal(ui.d.querySelector('dialog.failure-review-dialog'),null);
 }finally{ui.dom.window.close();}
});

test('source exclusion requires the reviewed artifact and affirmative operator approval',async()=>{
 const plan={transactionId:'original-gtid',errorGeneration:4,boundaryHash:'a'.repeat(64),
  archiveSha256:'b'.repeat(64),planHash:'c'.repeat(64),affectedSubscriptions:{warehouse:['sales.items']}};
 const task={id:'exclusion',revision:'task-revision',formatVersion:1,statusAvailable:true,workerState:'STOPPED',desired:'RUNNING',
  operations:[{id:'retention_0001',action:'CAPTURE_RETAIN',status:'SUCCEEDED',result:{exclusionPlan:plan}}],
  status:{run_state:'ERROR',error_count:4,error_stage:'SOURCE_DECODE'}};
 const ui=setup([task]);
 try{
  await login(ui);
  [...ui.d.querySelectorAll('.history button')].find(button=>button.textContent==='审阅源事务跳过').click();
  const dialog=ui.d.querySelector('dialog.failure-review-dialog');
  assert.match(dialog.textContent,/original-gtid.*warehouse · sales.items/);
  const submit=[...dialog.querySelectorAll('button')].find(button=>button.textContent==='批准跳过并保持暂停');
  const reason=dialog.querySelector('textarea'),approval=dialog.querySelector('input[type=checkbox]');
  assert.equal(submit.disabled,true);
  reason.value='confirmed original transaction';
  reason.dispatchEvent(new ui.w.Event('input'));
  assert.equal(submit.disabled,true);
  approval.checked=true;
  approval.dispatchEvent(new ui.w.Event('change'));
  assert.equal(submit.disabled,false);
  submit.click();await flush();
  const call=ui.calls.find(call=>call.path.endsWith('/actions'));
  assert.ok(call.headers['X-Request-ID']);
  assert.deepEqual(JSON.parse(call.body),{action:'CAPTURE_EXCLUDE',expectedRevision:'task-revision',errorCount:4,
   captureExclusion:{planHash:plan.planHash,archiveSha256:plan.archiveSha256,boundaryHash:plan.boundaryHash,
    reason:reason.value,acceptDataLoss:true}});
 }finally{ui.dom.window.close();}
});

test('capture recovery explains a source gap without offering a target skip',async()=>{
 const task={id:'capture',formatVersion:1,workerState:'STOPPED',desired:'RUNNING',operations:[],destinations:[],
  status:{run_state:'ERROR',error_stage:'SOURCE_CONNECT',error_code:'SOURCE_LOG_GAP'}};
 for(const role of ['ADMIN','OPERATOR','VIEWER']){
  const ui=setup([task],role),fallback=ui.w.fetch;
  ui.w.fetch=async(path,options)=>{
   if(path!=='/api/tasks/capture/capture-recovery')return fallback(path,options);
   ui.calls.push({path,...options});
   return {ok:true,status:200,json:async()=>({sourceAdmission:'SOURCE_LOG_GAP',
    affectedSubscriptions:['warehouse','backup'],actions:['PRESERVE_SOURCE_LOGS','RESTORE_LOGS_OR_SELECT_ELIGIBLE_SOURCE','REVIEW_NEW_BASELINE']})};
  };
  try{
   await login(ui);
   const review=ui.d.querySelector('.pipeline-failure button');
   if(role!=='ADMIN'){assert.equal(review,null);continue;}
   review.click();await flush();
   const dialog=ui.d.querySelector('dialog.failure-review-dialog');
   assert.match(dialog.textContent,/尚未证明缺口/);
   assert.match(dialog.textContent,/warehouse, backup/);
   assert.match(dialog.textContent,/恢复所需日志/);
   assert.equal(dialog.querySelectorAll('button').length,1);
   assert.equal(ui.calls.find(call=>call.path.endsWith('/capture-recovery')).method,undefined);
   ui.d.getElementById('logout').click();await flush();
   assert.equal(ui.d.querySelector('dialog.failure-review-dialog'),null);
  }finally{ui.dom.window.close();}
 }
});

for(const scenario of [
 {name:'column',change:{column:'score',mysqlType:'bigint'},rendered:/sales\.orders · score bigint/},
 {name:'index',change:{index:{name:'uq_note',sourceUnique:true,columns:['note']}},
  projection:{targetName:'rm_uq_note',unique:false},rendered:/普通索引 rm_uq_note/},
 {name:'pending index drop',change:{index:{name:'uq_note',sourceUnique:true,columns:['note'],drop:true}},
  projection:{targetName:'rm_uq_note',unique:true},pending:true,rendered:/删除索引 · 唯一索引 uq_note/},
 {name:'index rename',change:{index:{name:'uq_note',sourceUnique:true,columns:['note'],renameTo:'uq_remarks'}},
  projection:{targetName:'rm_uq_note',unique:false},renamedIndex:{targetName:'rm_uq_remarks',unique:false},
  rendered:/重命名索引 · 唯一索引 uq_note → uq_remarks/}
]){
test(`reviewed MySQL ${scenario.name} DDL needs explicit approval and sends only the scoped digest`,async()=>{
 const revision='16b764f1-908c-4ff7-b5f4-ffa0096f4d19',sha256='a'.repeat(64);
 const task={id:'mysql-ddl',formatVersion:1,revision,workerState:'STOPPED',desired:'RUNNING',operations:[],destinations:[],
  status:{run_state:'ERROR',error_stage:'DDL',error_code:scenario.pending?'MYSQL_DDL_MIGRATION_PENDING':'DDL_PLAN_REQUIRED'}};
 const ui=setup([task]),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  let response;
  if(path.endsWith('/capture-recovery'))response={sourceAdmission:'SOURCE_CHECKPOINT_AVAILABLE',
   affectedSubscriptions:['warehouse'],actions:['REPAIR_CAPTURE_CAUSE'],errorGeneration:4,mysqlDdlReviewAvailable:true};
  else if(path.endsWith('/mysql-ddl/review'))response={sha256,commitInProgress:scenario.pending,plan:{failureGeneration:4,database:'sales',
   table:'orders',...scenario.change,sourceGtid:'source:12',destinations:{warehouse:{relation:'"copy"."orders"',
    ...(scenario.projection?{index:scenario.projection}:{}),...(scenario.renamedIndex?{renamedIndex:scenario.renamedIndex}:{})}}}};
  else if(path.endsWith('/mysql-ddl/apply'))response={};
  else return fallback(path,options);
  ui.calls.push({path,...options});
  return {ok:true,status:path.endsWith('/apply')?202:200,json:async()=>response};
 };
 try{
  await login(ui);
  ui.d.querySelector('.pipeline-failure button').click();await flush();
  const dialog=ui.d.querySelector('dialog.failure-review-dialog');
  [...dialog.querySelectorAll('button')].find(b=>b.textContent==='审阅结构变更计划').click();await flush();
  assert.match(dialog.textContent,scenario.rendered);
  if(scenario.renamedIndex)assert.match(dialog.textContent,/普通索引 rm_uq_note → rm_uq_remarks/);
  if(scenario.pending)assert.match(dialog.textContent,/全部目标提交后才推进源断点/);
  assert.match(dialog.textContent,/warehouse · "copy"\."orders"/);
  const submit=[...dialog.querySelectorAll('button')].find(b=>b.textContent==='批准并应用');
  assert.equal(submit.disabled,true);
  submit.click();
  assert.equal(ui.calls.some(call=>call.path.endsWith('/mysql-ddl/apply')),false);
  dialog.querySelector('input[type=checkbox]').click();
  submit.click();await flush();
  const review=ui.calls.find(call=>call.path.endsWith('/mysql-ddl/review'));
  const apply=ui.calls.find(call=>call.path.endsWith('/mysql-ddl/apply'));
  assert.deepEqual(JSON.parse(review.body),{expectedRevision:revision,failureGeneration:4});
  assert.deepEqual(JSON.parse(apply.body),{expectedRevision:revision,failureGeneration:4,approvedSha256:sha256});
  assert.match(apply.headers['X-Request-ID'],/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/);
 }finally{ui.dom.window.close();}
});

}

for(const [product,scope] of [
 ['MySQL', 'CURRENT_MYSQL_CATALOG_VS_JOURNAL'],
 ['PostgreSQL', 'CURRENT_POSTGRESQL_PUBLICATION_VS_JOURNAL'],
 ['Oracle PDB', 'CURRENT_ORACLE_PDB_CATALOG_VS_JOURNAL']]){
test(`the ${product} DDL review shows advisory recorded and current schema differences`,async()=>{
 const task={id:'ddl-review',formatVersion:1,workerState:'STOPPED',desired:'RUNNING',operations:[],destinations:[],
  status:{run_state:'ERROR',error_stage:'DDL',error_code:'DDL_PLAN_REQUIRED'}};
 const ui=setup([task]),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/tasks/ddl-review/capture-recovery')return fallback(path,options);
  ui.calls.push({path,...options});
  const blockedMysqlQueryEvent=product==='MySQL'?{
   state:'OBSERVED',fingerprint:'2'.repeat(64),event:{transactionId:'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:12',
    logFile:'binlog.000021',startOffset:110,endOffset:202,defaultDatabase:'<img src=x onerror=alert(1)>',
    decodedSqlSha256:'3'.repeat(64)}
  }:undefined;
  const blockedArchiveEvent=product==='Oracle PDB'?{
   state:'OBSERVED',fingerprint:'a'.repeat(64),
   event:{eventScn:'110',archiveStartScn:'80',archiveEndScnExclusive:'120',recordSetId:'0x000005.00000010.0010',
    statementSequence:'0',kind:'USER_DDL',decodedSqlSha256:'b'.repeat(64)}
  }:undefined;
  const blockedArchiveOperation=product==='Oracle PDB'?{
   state:'MATCHED',kind:'ADD_NULLABLE_NUMBER',owner:'RIVO_APP',table:'RIVO_ORDERS',column:'EXTRA',precision:12,scale:0
  }:undefined;
  const blockedRelationEvent=product==='PostgreSQL'?{
   state:'OBSERVED',fingerprint:'d'.repeat(64),
   event:{namespace:'sales',relation:'orders',transactionFinalLsn:'0/120',
    columns:[{name:'original_field',typeOid:1114,typeModifier:6},
     {name:'<img src=x onerror=alert(1)>',typeOid:25,typeModifier:-1}]}
  }:undefined;
  const blockedRelationCatalog=product==='PostgreSQL'?{state:'RELATION_REPLACED',currentRelationOid:71}:undefined;
 return {ok:true,status:200,json:async()=>({sourceAdmission:'SOURCE_CHECKPOINT_AVAILABLE',affectedSubscriptions:['warehouse'],blockedMysqlQueryEvent,blockedArchiveEvent,blockedArchiveOperation,blockedRelationEvent,blockedRelationCatalog,
   actions:['REPAIR_CAPTURE_CAUSE'],schemaDrift:{scope,state:'CHANGES_VISIBLE',
    changedTables:1,detailsLimited:false,tables:[{database:'sales',table:'orders',change:'TABLE_CHANGED',identityChanged:true,
     columnOrderChanged:true,indexesChanged:true,columns:{added:['planned_field','<img src=x onerror=alert(1)>'],removed:['old_field'],modified:[],
      addedCount:2,removedCount:1,modifiedCount:0}}]}})};
 };
 try{
  await login(ui);
  ui.d.querySelector('.pipeline-failure button').click();await flush();
  const dialog=ui.d.querySelector('dialog.failure-review-dialog');
  assert.match(dialog.textContent,new RegExp(product+' 结构差异'));
  assert.match(dialog.textContent,/当前目录可能包含后续 DDL/);
  assert.match(dialog.textContent,/sales.orders/);
  assert.match(dialog.textContent,/planned_field/);
  assert.match(dialog.textContent,/old_field/);
  assert.match(dialog.textContent,/行身份键已变化/);
  assert.match(dialog.textContent,/已有列的相对顺序已变化/);
  assert.match(dialog.textContent,/源目录索引定义已变化/);
  if(product==='MySQL'){
   assert.match(dialog.textContent,/MySQL 原始 binlog Query 事件/);
   assert.match(dialog.textContent,/binlog\.000021 · 110–202/);
   assert.match(dialog.textContent,new RegExp('3'.repeat(64)));
  }
  if(product==='PostgreSQL'){
   assert.match(dialog.textContent,/PostgreSQL 原始发布结构/);
   assert.match(dialog.textContent,/LSN 0\/120/);
   assert.match(dialog.textContent,/original_field · OID 1114 · typmod 6/);
   assert.match(dialog.textContent,/当前发布目录中存在同名对象，OID 已变化。 · OID 71/);
  }
  if(product==='Oracle PDB'){
   assert.match(dialog.textContent,/Oracle 归档故障指纹/);
   assert.match(dialog.textContent,/SCN 110/);
   assert.match(dialog.textContent,/\[80, 120\)/);
   assert.match(dialog.textContent,new RegExp('a'.repeat(64)));
   assert.match(dialog.textContent,/RIVO_APP\.RIVO_ORDERS\.EXTRA NUMBER\(12,0\)/);
  }
  assert.equal(dialog.querySelector('img'),null);
  assert.equal(dialog.querySelectorAll('button').length,1);
  assert.equal(ui.calls.find(call=>call.path.endsWith('/capture-recovery')).method,undefined);
 }finally{ui.dom.window.close();}
});
}

test('PostgreSQL truncate review shows the durable message and current publication independently',async()=>{
 const task={id:'truncate',formatVersion:1,workerState:'STOPPED',desired:'RUNNING',operations:[],destinations:[],
  status:{run_state:'ERROR',error_stage:'DDL',error_code:'POSTGRESQL_TRUNCATE_REQUIRES_PLAN'}};
 const ui=setup([task]);
 const invoke=ui.w.fetch;
 ui.w.fetch=async(input,options)=>{
  if(!String(input).endsWith('/capture-recovery'))return invoke(input,options);
  return {ok:true,status:200,json:async()=>({sourceAdmission:'SOURCE_CHECKPOINT_AVAILABLE',
   affectedSubscriptions:['pg'],actions:['PRESERVE_SOURCE_LOGS','REVIEW_NEW_BASELINE'],
   blockedTruncateEvent:{state:'OBSERVED',fingerprint:'7'.repeat(64),
    event:{transactionFinalLsn:'0/140',cascade:true,restartIdentity:true,relations:[
      {relationOid:31,recordedNamespace:'sales',recordedRelation:'<em>orders</em>'},{relationOid:32}
    ]}},
   blockedTruncateCatalog:{state:'CHECKED',scope:'CURRENT_POSTGRESQL_PUBLICATION',relations:[
    {relationOid:31,state:'RELATION_RENAMED',currentRelationOid:31,currentNamespace:'sales',currentRelation:'<em>renamed</em>'},
    {relationOid:32,state:'RELATION_NOT_PUBLISHED'}
   ]}})};
 };
 try{
  await login(ui);
  ui.d.querySelector('.pipeline-failure button').click();await flush();
  const dialog=ui.d.querySelector('dialog.failure-review-dialog');
  assert.match(dialog.textContent,/PostgreSQL 原始 TRUNCATE 消息/);
  assert.match(dialog.textContent,/LSN 0\/140 · CASCADE · RESTART IDENTITY/);
  assert.match(dialog.textContent,/sales\.<em>orders<\/em> · OID 31/);
  assert.match(dialog.textContent,/OID 32/);
  assert.match(dialog.textContent,/当前发布目录/);
  assert.match(dialog.textContent,/OID 31 · 原 OID 的对象在当前发布目录中已改名或移动。 · sales\.<em>renamed<\/em>/);
  assert.match(dialog.textContent,/OID 32 · 当前发布目录中找不到原对象。/);
  assert.equal(dialog.querySelector('em'),null);
  assert.equal(dialog.querySelectorAll('button').length,1);
 }finally{ui.dom.window.close();}
});

test('PostgreSQL truncate approval confirms the reviewed LSN, targets, digest and generation',async()=>{
 const task={id:'truncate',revision:'c8929b74-5992-49b3-9afc-9512d0aad56f',formatVersion:1,
  workerState:'STOPPED',desired:'RUNNING',operations:[],destinations:[],
  status:{run_state:'ERROR',error_stage:'DDL',error_code:'POSTGRESQL_TRUNCATE_REQUIRES_PLAN'}};
 const ui=setup([task]),invoke=ui.w.fetch;
 const event={transactionFinalLsn:'0/140',relations:[{recordedNamespace:'sales',recordedRelation:'items'}]};
 const sha256='7'.repeat(64),scope={expectedRevision:task.revision,failureGeneration:4};
 ui.w.fetch=async(path,options)=>{
  if(path.endsWith('/capture-recovery'))return {ok:true,status:200,json:async()=>({
   sourceAdmission:'SOURCE_CHECKPOINT_AVAILABLE',affectedSubscriptions:['pg','peer'],actions:[],
   errorGeneration:4,postgresTruncateReviewAvailable:true})};
  if(!path.includes('/postgres-truncate/'))return invoke(path,options);
  ui.calls.push({path,...options});
  return {ok:true,status:200,json:async()=>path.endsWith('/review')?{
   sha256,plan:{failureGeneration:4,event,destinations:{pg:'1'.repeat(64),peer:'2'.repeat(64)}}
  }:task};
 };
 try{
  await login(ui);
  ui.d.querySelector('.pipeline-failure button').click();await flush();
  const dialog=ui.d.querySelector('dialog.failure-review-dialog');
  [...dialog.querySelectorAll('button')].find(button=>button.textContent==='审阅 PostgreSQL TRUNCATE 计划').click();
  await flush();
  assert.match(dialog.textContent,/sales\.items · TRUNCATE/);
  assert.match(dialog.textContent,/LSN 0\/140/);
  assert.deepEqual([...dialog.querySelectorAll('li')].map(item=>item.textContent),['pg','peer']);
  const agree=dialog.querySelector('input[type=checkbox]');
  const approve=[...dialog.querySelectorAll('button')].find(button=>button.textContent==='批准重放事务');
  assert.equal(approve.disabled,true);
  agree.click();approve.click();await flush();
  const review=ui.calls.find(call=>call.path.endsWith('/postgres-truncate/review'));
  const submitted=ui.calls.find(call=>call.path.endsWith('/postgres-truncate/approve'));
  assert.deepEqual(JSON.parse(review.body),scope);
  assert.deepEqual(JSON.parse(submitted.body),{...scope,approvedSha256:sha256});
  assert.match(submitted.headers['X-Request-ID'],/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/);
  assert.equal(ui.d.querySelector('dialog.failure-review-dialog'),null);
 }finally{ui.dom.window.close();}
});

for(const oracleType of [undefined,'DATE','RAW(16)']){
test('Oracle '+(oracleType??'NUMBER')+' column approval checks the original SCN and destination plan before submitting',async()=>{
 const task={id:'oracle-ddl',revision:'c8929b74-5992-49b3-9afc-9512d0aad56f',formatVersion:1,
  workerState:'STOPPED',desired:'RUNNING',operations:[],destinations:[],
  status:{run_state:'ERROR',error_stage:'DDL',error_code:'ORACLE_REDO_DDL_REQUIRES_PLAN'}};
 const ui=setup([task]),original=ui.w.fetch,sha256='d'.repeat(64);
 const scope={expectedRevision:task.revision,failureGeneration:4};
 ui.w.fetch=async(path,options)=>{
  if(path.endsWith('/capture-recovery'))return {ok:true,status:200,json:async()=>({
   sourceAdmission:'SOURCE_CHECKPOINT_AVAILABLE',affectedSubscriptions:['pg','peer'],actions:[],
   errorGeneration:4,oracleColumnReviewAvailable:true})};
  if(!path.includes('/oracle-column/'))return original(path,options);
  ui.calls.push({path,...options});
  return {ok:true,status:200,json:async()=>path.endsWith('/review')?{
   sha256,plan:{failureGeneration:4,owner:'APP',table:'ORDERS',column:'EXTRA',precision:12,scale:0,oracleType,
    eventScn:'12345',closedScn:'12380',destinations:{pg:{relation:'copy.ORDERS'},peer:{relation:'peer.ORDERS'}}}
  }:task};
 };
 try{
  await login(ui);
  ui.d.querySelector('.pipeline-failure button').click();await flush();
  const dialog=ui.d.querySelector('dialog.failure-review-dialog');
  [...dialog.querySelectorAll('button')].find(button=>button.textContent==='审阅 Oracle 列新增').click();await flush();
  assert.ok(dialog.textContent.includes('APP.ORDERS · EXTRA '+(oracleType??'NUMBER(12,0)')));
  assert.match(dialog.textContent,/SCN 12345/);
  assert.match(dialog.textContent,/闭合归档 SCN 12380/);
  assert.match(dialog.textContent,/peer\.ORDERS/);
  const apply=[...dialog.querySelectorAll('button')].find(button=>button.textContent==='应用已审阅列新增');
  assert.equal(apply.disabled,true);
  dialog.querySelector('input[type=checkbox]').click();apply.click();await flush();
  const submitted=ui.calls.find(call=>call.path.endsWith('/oracle-column/apply'));
  assert.deepEqual(JSON.parse(submitted.body),{...scope,approvedSha256:sha256});
 }finally{ui.dom.window.close();}
});
}

for(const kind of ['index','add','setDefault','dropDefault','widen'])test('GaussDB DDL review pins the LSN for '+kind,async()=>{
 const task={id:'gauss-ddl',revision:'c8929b74-5992-49b3-9afc-9512d0aad56f',formatVersion:1,sourceType:'GAUSSDB',
  workerState:'ERROR',desired:'RUNNING',statusAvailable:true,operations:[],destinations:[],
  status:{run_state:'ERROR',error_stage:'DDL',error_code:'GAUSSDB_DDL_REQUIRES_PLAN'}};
 const ui=setup([task]),original=ui.w.fetch,sha256='b'.repeat(64);
 const scope={expectedRevision:task.revision,failureGeneration:4};
 const batch=kind!=='index';
 const defaultChange=kind==='setDefault'||kind==='dropDefault';
 const columnBatch=defaultChange?[{
  change:{schema:'demo_gateway',table:'tokenhub_api_key',column:'rpm',columnDefault:kind==='setDefault'?{integerValue:'10'}:{}},
  destination:{relation:'demo_gateway_2.tokenhub_api_key',defaultBeforeHash:'c'.repeat(64)}
 }]:kind==='widen'?[{
  change:{schema:'demo_gateway',table:'tokenhub_route',column:'route_code',width:100},
  destination:{relation:'demo_gateway_2.tokenhub_route',varcharBeforeHash:'c'.repeat(64)}
 }]:['demo_provider','tokenhub_route'].map((table,index)=>({
  change:{schema:'demo_gateway',table,column:'config_version',defaultInteger:'1',width:0},
  destination:{relation:'demo_gateway_2.'+table,constantRows:{count:index===0?2:9}}
 }));
 ui.w.fetch=async(path,options)=>{
  if(path.endsWith('/capture-recovery'))return {ok:true,status:200,json:async()=>({
   sourceAdmission:'SOURCE_CHECKPOINT_AVAILABLE',affectedSubscriptions:['pg'],actions:[],
   errorGeneration:4,gaussDdlReviewAvailable:true})};
  if(!path.includes('/gauss-ddl/'))return original(path,options);
  ui.calls.push({path,...options});
  return {ok:true,status:200,json:async()=>path.endsWith('/review')?{
   sha256,plan:{failureGeneration:4,checkpointBefore:'f02/c5936b0',checkpointAfter:'f02/c59a518',
    ...(batch?{destinations:{},columnBatch}:{change:{schema:'demo_gateway',table:'demo_provider',column:'provider_code_lower',width:50,formerConstraint:'uk_provider_code'},
     rows:{count:2},destinations:{pg:{relation:'demo_gateway_2.demo_provider',index:{targetName:'rm_lower',unique:false}}}})}
  }:task};
 };
 try{
  await login(ui);
  ui.d.querySelector('.pipeline-failure button').click();await flush();
  const dialog=ui.d.querySelector('dialog.failure-review-dialog');
  [...dialog.querySelectorAll('button')].find(button=>button.textContent==='审阅 GaussDB DDL').click();await flush();
  assert.match(dialog.textContent,/f02\/c5936b0 → f02\/c59a518/);
  if(defaultChange){
   assert.ok(dialog.textContent.includes('tokenhub_api_key · rpm '+(kind==='setDefault'?'设置默认值 10':'移除默认值')));
   assert.doesNotMatch(dialog.textContent,/核对的回填行数/);
  }else if(kind==='widen'){
   assert.match(dialog.textContent,/tokenhub_route · route_code 设置列类型为 VARCHAR\(100\)/);
  }else if(batch){
   assert.match(dialog.textContent,/demo_provider · config_version BIGINT NOT NULL DEFAULT 1/);
   assert.match(dialog.textContent,/tokenhub_route · config_version BIGINT NOT NULL DEFAULT 1/);
  }else{
   assert.match(dialog.textContent,/provider_code_lower VARCHAR\(50\) NOT NULL/);
   assert.match(dialog.textContent,/rm_lower/);
  }
  const apply=[...dialog.querySelectorAll('button')].find(button=>button.textContent==='应用已审阅 DDL');
  assert.equal(apply.disabled,true);
  dialog.querySelector('input[type=checkbox]').click();apply.click();await flush();
  const submitted=ui.calls.find(call=>call.path.endsWith('/gauss-ddl/apply'));
  assert.deepEqual(JSON.parse(submitted.body),{...scope,approvedSha256:sha256});
 }finally{ui.dom.window.close();}
});

test('a running worker and an expired capture lease remain separate in the console',async()=>{
 const task={id:'lease',formatVersion:1,workerState:'RUNNING',desired:'RUNNING',operations:[],destinations:[],
  status:{run_state:'RUNNING'},captureLeaseState:'EXPIRED',statusAvailable:true};
 const ui=setup([task]);
 try{
  await login(ui);
  const grid=ui.d.querySelector('.status-grid');
  const lease=[...grid.querySelectorAll('div')].find(section=>section.firstChild.textContent==='采集租约');
  assert.equal(lease.lastChild.textContent,'已过期');
  assert.match(grid.textContent,/运行中/);
 }finally{ui.dom.window.close();}
});

test('task status distinguishes desired state and stale execution observations',async()=>{
 const task={id:'stale-checkpoint',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'STOPPED',
  observedAt:'2026-11-23T08:30:00Z',statusAvailable:false,sourceDatabase:'sales',
  status:{phase:'STREAMING',run_state:'PAUSED',captured_sequence:'9007199254740993',pending_transactions:7},operations:[]};
 const ui=setup([task]);
 try{
  await login(ui);
  const field=key=>ui.d.querySelector('[data-task-status="'+key+'"]');
  assert.match(field('desiredTaskState').textContent,/期望状态/);
  assert.match(field('executionObservation').textContent,/观测已过期/);
  assert.equal(field('captureSequence').querySelector('strong').textContent,'9007199254740993');
  assert.match(ui.d.querySelector('.task-card').textContent,/观测已过期/);
 }finally{ui.dom.window.close();}
});

test('data flow animates observed progress and distinguishes destination receipts',async()=>{
 const task={id:'flow-example',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',
  statusAvailable:true,sourceDatabase:'sales',operations:[],destinations:[
   {id:'pg',consistency:'TRANSACTIONAL'},{id:'broker',consistency:'AT_LEAST_ONCE_EVENTS'},
   {id:'analytics',consistency:'VERSIONED_MATERIALIZATION'}],
  status:{phase:'STREAMING',run_state:'RUNNING',epoch:1,captured_sequence:'9007199254740993',
   normalized_sequence:'9007199254740993',subscriptions:[
    {id:'pg',state:'RUNNING',acknowledged:'9007199254740993'},
    {id:'broker',state:'RUNNING',acknowledged:'9007199254740993'},
    {id:'analytics',state:'RUNNING',acknowledged:'9007199254740993'}]}};
 const ui=setup([task]);
 try{
  await login(ui);
  const flow=()=>ui.d.querySelector('.task-flow');
  const target=id=>flow().querySelector('[data-flow-target="'+id+'"]');
  assert.equal(flow().querySelectorAll('[data-flow-state="flowMoving"]').length,0);
  assert.equal(target('pg').dataset.flowState,'flowCaughtUp');
  assert.match(target('pg').textContent,/数据库提交 · 9007199254740993/);
  assert.match(target('broker').textContent,/Broker 确认/);
  assert.match(target('analytics').textContent,/物化可见回执/);
  task.status.captured_sequence=task.status.normalized_sequence='9007199254740994';
  task.status.subscriptions[0].acknowledged='9007199254740994';
  task.status.subscriptions[2].errorCode='RETRY_TARGET';
  ui.w.RivomeshConfiguration.render();
  assert.equal(flow().querySelector('[data-flow-journal]').dataset.flowState,'flowMoving');
  assert.equal(target('pg').dataset.flowState,'flowMoving');
  assert.equal(target('broker').dataset.flowState,'flowBacklog');
  assert.equal(target('analytics').dataset.flowState,'flowRetries');
  ui.w.RivomeshConfiguration.render();
  assert.equal(flow().querySelectorAll('[data-flow-state="flowMoving"]').length,0);
  task.status.gapsBySubscription={pg:1};
  ui.w.RivomeshConfiguration.render();
  assert.equal(target('pg').dataset.flowState,'flowGaps');
  task.status.subscriptions[1].state='PAUSED';
  task.status.subscriptions[1].errorCode='FAILED_TARGET';
  ui.w.RivomeshConfiguration.render();
  assert.equal(target('broker').dataset.flowState,'flowBlocked');
  task.statusAvailable=false;
  ui.w.RivomeshConfiguration.render();
  assert.equal(flow().querySelectorAll('[data-flow-state="flowUnobserved"]').length,5);
  task.statusAvailable=true;
  task.status={phase:'SNAPSHOT',run_state:'RUNNING',epoch:2,captured_sequence:'0',table_count:2,
   completed_tables:0,tables:[{table:'sales.orders',copiedRows:20}],
   snapshotAcknowledgments:{},subscriptions:[{id:'pg',state:'RUNNING',acknowledged:'0'}]};
  ui.w.RivomeshConfiguration.render();
  assert.match(flow().querySelector('[data-flow-source]').textContent,/20/);
  assert.equal(target('pg').dataset.flowState,'flowBacklog');
  task.status.tables[0].copiedRows=25;
  task.status.completed_tables=1;
  task.status.snapshotAcknowledgments.pg=1;
  ui.w.RivomeshConfiguration.render();
  assert.equal(flow().querySelector('[data-flow-source]').dataset.flowState,'flowMoving');
  assert.equal(flow().querySelector('[data-flow-journal]').dataset.flowState,'flowMoving');
  assert.equal(target('pg').dataset.flowState,'flowMoving');
  assert.match(target('pg').textContent,/1 \/ 2/);
  task.status.phase='TARGET_SNAPSHOT';
  ui.w.RivomeshConfiguration.render();
  assert.equal(target('pg').dataset.flowState,'flowBacklog');
 }finally{ui.dom.window.close();}
});

test('task archival controls confirm the exact task ID and use the observed revision',async()=>{
 const task={id:'archivable',formatVersion:1,revision:'revision',desired:'STOPPED',workerState:'STOPPED',
  statusAvailable:true,status:{},operations:[],destinations:[]};
 const ui=setup([task]),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/tasks/archivable/actions'){
   const body=JSON.parse(options.body);
   if(body.action==='ARCHIVE_TASK'){task.desired='ARCHIVED';task.revision='archived-revision';}
   if(body.action==='DELETE_ARCHIVED_TASK')task.desired='DELETED';
  }
  if(path.startsWith('/api/tasks')&&task.desired==='DELETED'&&options.method!=='POST')
   return {ok:true,status:200,json:async()=>({tasks:[],invalidConfigs:[]})};
  return fallback(path,options);
 };
 try{
  await login(ui);
  const control=operation=>ui.d.querySelector('[data-task-archival="'+operation+'"]');
  assert.equal(control('DELETE_ARCHIVED_TASK'),null);
  control('ARCHIVE_TASK').click();ui.d.getElementById('task-confirm-apply').click();await flush();
  assert.equal(ui.d.querySelector('.task-card'),null);
  const filter=ui.d.getElementById('task-filter');
  filter.elements.archive.value='ARCHIVED';
  filter.requestSubmit();await flush();
  assert.match(ui.d.querySelector('.task-card').textContent,/已归档/);
  assert.ok(control('RESTORE_ARCHIVED_TASK'));
  control('DELETE_ARCHIVED_TASK').click();
  const dialog=ui.d.querySelector('[aria-labelledby="delete-task-heading"]');
  const form=dialog.querySelector('form'),input=form.querySelector('input'),submit=form.querySelector('button[type="submit"]');
  input.value='another-task';input.dispatchEvent(new ui.w.Event('input'));
  assert.ok(submit.disabled);
  input.value=task.id;input.dispatchEvent(new ui.w.Event('input'));
  assert.equal(submit.disabled,false);
  form.dispatchEvent(new ui.w.Event('submit',{cancelable:true}));await flush();
  const request=ui.calls.filter(call=>call.path.endsWith('/actions')).at(-1);
  assert.deepEqual(JSON.parse(request.body),{action:'DELETE_ARCHIVED_TASK',expectedRevision:'archived-revision',confirmedTaskId:'archivable'});
  assert.equal(ui.d.querySelector('.task-card'),null);
 }finally{ui.dom.window.close();}
});

for(const product of ['POSTGRES','MYSQL','LOCAL','GAUSS'])test(`stopped ${product} task exposes a journal migration confirmation bound to its revision`,async()=>{
 const action=`MIGRATE_${product}_JOURNAL`;
 const task={id:'legacy-journal',revision:'migration-revision',formatVersion:1,desired:'STOPPED',workerState:'STOPPED',
  statusAvailable:false,status:{},operations:[],destinations:[],journalMigrationAction:action,
  problem:'JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED'};
 const ui=setup([task]);
 try{
  await login(ui);
  const submit=ui.d.querySelector('[data-journal-migration]');
  assert.ok(submit);
  assert.equal(submit.closest('details').open,false);
  assert.equal(ui.calls.some(call=>call.path.endsWith('/actions')),false);
  submit.closest('details').open=true;
  submit.click();await flush();
  const request=ui.calls.find(call=>call.path==='/api/tasks/legacy-journal/actions');
  assert.equal(JSON.parse(request.body).action,action);
  assert.equal(JSON.parse(request.body).expectedRevision,task.revision);
 }finally{ui.dom.window.close();}
});

test('structure browser reports connection errors and timeouts, then retries without stale metadata',async()=>{
 const task={id:'offline',revision:'r1',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',
  statusAvailable:true,status:{},operations:[],destinations:[]};
 const ui=setup([task]),fallback=ui.w.fetch;
 let attempt=0,expire;
 const timer=ui.w.setTimeout.bind(ui.w);
 ui.w.setTimeout=(callback,delay,...args)=>{
  if(delay===15000){expire=callback;return;}
  return timer(callback,delay,...args);
 };
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/tasks/offline/structure')return fallback(path,options);
  const ok=data=>({ok:true,json:async()=>({revision:'r1',...data})});
  if(!JSON.parse(options.body).selection.namespace)
   return ok({configuration:{source:{namespaces:['sales'],product:'MYSQL',available:true},targets:[]}});
  if(++attempt===1)return {ok:false,status:422,json:async()=>({code:'SQL_08001_0'})};
  if(attempt===2)return new Promise((resolve,reject)=>options.signal.addEventListener('abort',()=>reject(new Error('aborted'))));
  return ok({tables:['orders','stock']});
 };
 try{
  await login(ui);
  ui.d.querySelector('[data-database-structure]').click();await flush();
  const dialog=ui.d.querySelector('.structure-browser'),refresh=dialog.querySelector('.structure-footer button');
  const alert=()=>dialog.querySelector('.structure-message[role=alert]');
  assert.match(alert().textContent,/无法连接数据库.*SQL_08001_0/);
  assert.ok(dialog.querySelector('.structure-layout').hidden);
  refresh.click();await flush();expire();await flush();
  assert.match(alert().textContent,/读取结构超时/);
  refresh.click();await flush();
  assert.equal(alert(),null);
  assert.match(dialog.querySelector('.structure-objects').textContent,/orders/);
 }finally{ui.w.close();}
});

test('structure browser distinguishes configured scope and live metadata and paginates on the owner',async()=>{
 const task={id:'catalog',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',
  statusAvailable:true,status:{},operations:[],destinations:[]};
 const ui=setup([task]),fallback=ui.w.fetch;
 const stock='stock_<unsafe>';
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/tasks/catalog/structure')return fallback(path,options);
  ui.calls.push({path,...options});
  const input=JSON.parse(options.body);
  assert.equal(input.expectedRevision,task.revision);
  const pick=input.selection;
  const page={revision:task.revision,ownerNodeId:'node-a',observedAt:'2026-11-26T01:00:00Z'};
  if(!pick.namespace)page.configuration={source:{namespaces:['sales'],product:'MYSQL',available:true},
   targets:[{id:'pg',product:'POSTGRESQL',namespaces:['replica'],available:true},
    {id:'events',product:'KAFKA',namespaces:['sales'],available:false}]};
  else if(pick.table)page.table={name:pick.table,type:'TABLE',columns:[{name:'id',type:'int8',nullable:'NO'}],
   primaryKeys:[{column:'id'}],foreignKeys:[],indexes:[],unavailable:[]};
  else if(pick.after)page.tables=[stock];
  else Object.assign(page,{tables:['first'],next:'first'});
  return {ok:true,status:200,json:async()=>page};
 };
 try{
  await login(ui);
  ui.d.querySelector('[data-database-structure]').click();await flush();
  const dialog=ui.d.querySelector('.structure-browser'),choose=dialog.querySelector('select');
  assert.match(dialog.textContent,/sales/);
  [...dialog.querySelectorAll('.dialog-footer button')].at(-1).click();await flush();
  assert.match(dialog.querySelector('.structure-page').textContent,/第 2 页/);
  const object=dialog.querySelector('.structure-objects button');
  assert.equal(object.textContent,stock);
  assert.ok(object.querySelector('.sql-kind-table'));
  const filter=dialog.querySelector('.structure-object-pane input[type=search]');
  assert.match(dialog.querySelector('.structure-controls .connection-product-toggle img').getAttribute('src'), /mysql.png$/);
  filter.value='other';filter.dispatchEvent(new ui.w.Event('input'));
  assert.equal(object.hidden,true);
  filter.value='stock';filter.dispatchEvent(new ui.w.Event('input'));
  assert.equal(object.hidden,false);
  object.click();await flush();
  assert.equal(object.getAttribute('aria-current'),'true');
  assert.match(dialog.textContent,/int8/);
  assert.match(dialog.querySelector('.structure-fields tbody').textContent,/否/);
  dialog.querySelector('[data-structure-group=primaryKeys]').click();
  assert.equal(dialog.querySelector('[data-structure-group=primaryKeys]').getAttribute('aria-pressed'),'true');
  assert.doesNotMatch(dialog.querySelector('.structure-fields tbody').textContent,/int8/);
  dialog.querySelector('.structure-paging button').click();await flush();
  assert.equal(dialog.querySelector('.structure-objects button').textContent,'first');
  assert.doesNotMatch(dialog.innerHTML,/<unsafe>/);
  choose.value='2';choose.dispatchEvent(new ui.w.Event('change'));
  assert.match(dialog.textContent,/当前目标协议未提供数据库结构/);
  assert.equal(dialog.querySelector('.structure-table'),null);
 }finally{ui.dom.window.close();}
});

test('a reserved ClickHouse cut is visible and blocks task start in both languages',async()=>{
 const task={id:'data-maintenance',revision:'revision',formatVersion:1,desired:'STOPPED',workerState:'STOPPED',
  statusAvailable:true,status:{run_state:'MAINTENANCE'},operations:[]};
 const ui=setup([task]);
 try{
  await login(ui);
  const detail=ui.d.getElementById('task-detail');
  assert.match(ui.d.getElementById('task-list').textContent,/维护锁定/);
  assert.match(detail.textContent,/核对封存文件和原回执/);
  assert.equal(detail.querySelector('.detail-actions button.primary').disabled,true);
  ui.d.getElementById('language').click();
  assert.match(detail.textContent,/Maintenance hold/);
  assert.match(detail.textContent,/Verify the sealed intent/);
 }finally{ui.dom.window.close();}
});

test('Dameng maintenance displays the original-plan recovery and blocks task start',async()=>{
 const task={id:'dm-maintenance',revision:'revision',formatVersion:1,desired:'STOPPED',workerState:'STOPPED',
  statusAvailable:true,status:{run_state:'MAINTENANCE',error_code:'DM_TARGET_MIGRATION_'+'a'.repeat(64)},operations:[]};
 const ui=setup([task]);
 try{
  await login(ui);
  const detail=ui.d.getElementById('task-detail');
  assert.match(detail.textContent,/使用原计划完成切换并核对回执/);
  assert.equal(detail.querySelector('.detail-actions button.primary').disabled,true);
  ui.d.getElementById('language').click();
  assert.match(detail.textContent,/Dameng migration is in progress.*original plan/);
 }finally{ui.dom.window.close();}
});

test('operations guide exposes offline manuals without enabling management actions',async()=>{
 const task={id:'held',formatVersion:1,desired:'STOPPED',workerState:'STOPPED',status:{run_state:'MAINTENANCE',
  error_code:'DM_TARGET_MIGRATION_'+'a'.repeat(64)},operations:[]};
 const ui=setup([task],'VIEWER');
 try{
  await login(ui);
  const guide=ui.d.getElementById('operations-view');
  assert.ok(ui.d.getElementById('nodes-nav').disabled);
  ui.d.getElementById('operations-nav').click();
  assert.equal(guide.classList.contains('hidden'),false);
  assert.equal(ui.d.activeElement,ui.d.querySelector('#operations-tasks summary'));
  assert.equal(guide.querySelector('[data-operator-manual=pipeline]').getAttribute('href'),'/operations/zh-CN/pipeline');
  const hiveManual=()=>guide.querySelectorAll('[data-operator-manual=hive]');
  assert.equal(hiveManual().length,1);
  assert.equal(hiveManual()[0].getAttribute('href'),'/operations/zh-CN/hive');
  ui.d.getElementById('tasks-nav').click();
  ui.d.getElementById('maintenance-operations').click();
  assert.ok(ui.d.getElementById('operations-migration').open);
  assert.match(ui.d.getElementById('operations-migration').textContent,/apply-dm-target-layout/);
  ui.d.getElementById('language').click();
  assert.equal(guide.querySelector('[data-operator-manual=dm]').getAttribute('href'),'/operations/en/dm');
  assert.equal(hiveManual().length,1);
  assert.equal(hiveManual()[0].getAttribute('href'),'/operations/en/hive');
  assert.equal(guide.querySelector('[data-operator-manual=dm]').textContent,'Dameng receipt and ownership migration');
  assert.equal(ui.calls.some(call=>call.method==='POST'||call.method==='PUT'),false);
  ui.d.getElementById('logout').click();
  assert.equal(guide.classList.contains('hidden'),true);
 }finally{ui.dom.window.close();}
});

test('task readers can page diagnostic events while technical actions require an administrator',async()=>{
 const task={id:'diagnose',formatVersion:1,workerState:'RUNNING',desired:'RUNNING',operations:[],destinations:[],
  status:{run_state:'RUNNING'}};
 for(const role of ['ADMIN','VIEWER']){
  const ui=setup([task],role),fallback=ui.w.fetch;
  const now='2026-11-18T04:00:00Z';
  ui.w.fetch=async(path,options)=>{
   if(!path.startsWith('/api/tasks/diagnose/diagnostics?'))return fallback(path,options);
   ui.calls.push({path,...options});
   const second=path.endsWith('&after=first');
   return {ok:true,status:200,json:async()=>({ownerNodeId:'agent-a',
    events:[{at:now,event:second?'CAPTURE_READY':'CAPTURE_FAILURE',phase:second?null:'SOURCE_CONNECT'}],
    nextCursor:second?null:'first'})};
  };
  try{
   await login(ui);
   const button=ui.d.querySelector('[data-worker-diagnostics]');
   assert.ok(button);
   button.click();await flush();
   const dialog=ui.d.querySelector('.worker-diagnostics');
   assert.equal(dialog.querySelectorAll('.dialog-footer button').length,role==='ADMIN'?2:1);
   assert.match(dialog.textContent,/agent-a/);
   assert.match(dialog.textContent,/采集失败 · 源库连接/);
   assert.match(dialog.querySelector('.diagnostic-reason').textContent,/具体原因未记录/);
   dialog.querySelector('section button').click();await flush();
   assert.match(dialog.textContent,/采集已启动/);
   ui.d.getElementById('logout').click();await flush();
   assert.equal(ui.d.querySelector('.worker-diagnostics'),null);
  }finally{ui.dom.window.close();}
 }
});

test('source discovery diagnostics show the failed column and a separate driver stack',async()=>{
 const task={id:'diagnose',formatVersion:1,sourceType:'GAUSSDB',workerState:'ERROR',desired:'RUNNING',
  operations:[],destinations:[],statusAvailable:true,
  status:{run_state:'ERROR',error_stage:'SOURCE_DISCOVERY',error_code:'GAUSSDB_CDC_COLUMN_TYPE_UNSUPPORTED'}};
 const ui=setup([task],'ADMIN'),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>path.startsWith('/api/tasks/diagnose/diagnostics?')
  ?{ok:true,status:200,json:async()=>({ownerNodeId:'agent-a',events:[],failureContexts:[{
   at:'2026-12-03T06:30:00Z',phase:'SOURCE_DISCOVERY',code:'GAUSSDB_CDC_COLUMN_TYPE_UNSUPPORTED',
   sourceColumn:{schema:'app',table:'orders',column:'org_codes',type:'text[]',oid:'1009'},
   causes:[{type:'java.sql.SQLException',sqlState:'42501',vendorCode:77,
    frames:[{type:'io.github.rivomesh.OpenGaussCdcSource',method:'describeTable',line:301}]}]
  }]})}:fallback(path,options);
 try{
  await login(ui);ui.d.querySelector('[data-worker-diagnostics]').click();await flush();
  const details=ui.d.querySelector('.diagnostics-failure-contexts');
  assert.equal(details.querySelector('details').open,true);
  assert.match(details.textContent,/app\.orders\.org_codes.*text\[\].*1009/s);
  assert.match(details.querySelector('pre').textContent,/SQLSTATE 42501.*describeTable:301/s);
 }finally{ui.dom.window.close();}
});

test('GaussDB running CN reports independent slice and WAL samples without opening recovery',async()=>{
 const task={id:'cn-progress',formatVersion:1,sourceType:'GAUSSDB',workerState:'RUNNING',desired:'RUNNING',
  operations:[],destinations:[],statusAvailable:true,status:{run_state:'RUNNING',
   sourcePosition:{payload:{profile:'DISTRIBUTED_CN_CSN_EXPERIMENTAL'}}}};
 const ui=setup([task],'ADMIN'),fallback=ui.w.fetch;
 let samples=0;
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/tasks/cn-progress/diagnostics?decodeProgress=true')return {ok:true,status:200,json:async()=>samples===3?{connectionUnavailable:true}:({
   observedAt:new Date(1700000000000+samples*1000).toISOString(),sent:samples===2?'0':'31107245107',confirmed:samples===2?'31107245107':'31107245035',receivers:1,
   decoders:{dn_scan:{readerLsn:['885/ABC','886/1','885/ABC'][samples],remainingBytes:samples?'3145728':'5242880',inputFull:'7',outputFull:samples?'32':'20'}},
   slices:[{slice:0,queued:255,connections:(++samples<3?1:2),received:'31107253672'},{slice:1,queued:0,connections:2,received:'31107245035'}],
   nodes:{dn_test:{active:false,walTime:''},dn_scan:{active:true,walTime:new Date(samples*1000).toISOString()}}})};
  return fallback(path,options);
 };
 try{
  await login(ui);
  ui.d.querySelector('[data-worker-diagnostics]').click();await flush();
  const panel=ui.d.querySelector('.diagnostics-gauss-review');
  assert.match(panel.textContent,/协调节点仍有分片消息待汇总/);
  assert.match(panel.textContent,/分布式解码进度.*31107245107.*255.*31107253672.*dn_test.*—/s);
  assert.doesNotMatch(panel.textContent,/解码 WAL 时间已推进/);
  panel.querySelector('button').click();await flush();assert.equal(samples,2);
  assert.match(panel.textContent,/解码 WAL 时间已推进.*dn_scan/);
  assert.match(panel.textContent,/以下分片队列为空.*1/s);
  assert.match(panel.textContent,/读取位置已推进.*dn_scan/s);
  assert.match(panel.textContent,/源端读取仍在推进.*读取速度.*距离变化/s);
  const row=()=>Array.from(panel.querySelectorAll('tr')).find(r=>r.textContent.includes('dn_scan885/')||r.textContent.includes('dn_scan886/'));
  assert.deepEqual(Array.from(row().children,c=>c.textContent).slice(2),['3','245,759.84','-2','7 (+0)','32 (+12)']);
  panel.querySelector('button').click();await flush();
  assert.match(panel.textContent,/本次连接尚无发送 CSN.*客户端已确认 CSN 31107245107.*接收线程.*1 \/ 2.*客户端确认位点已推进/s);
  assert.match(panel.textContent,/分片连接次数发生变化.*可能发生了重读.*dn_scan/s);
  assert.equal(row().children[3].textContent,'—');
  panel.querySelector('button').click();await flush();assert.match(panel.textContent,/源数据库的连接/);
  assert.doesNotMatch(panel.textContent,/31107253672/);
 }finally{ui.w.close();}
});

test('GaussDB WAL summary samples only open details and distinguishes partial data, zero and errors',async()=>{
 const task={id:'wal-test',formatVersion:1,sourceType:'GAUSSDB',workerState:'RUNNING',desired:'RUNNING',
  operations:[],destinations:[],statusAvailable:true,status:{run_state:'RUNNING',
   sourcePosition:{payload:{profile:'DISTRIBUTED_CN_CSN_EXPERIMENTAL'}}}};
 const ui=setup([task],'ADMIN'),fallback=ui.w.fetch;
 let calls=0;
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/tasks/wal-test/diagnostics?decodeProgress=true')return fallback(path,options);
  const decoders=[{dn1:{remainingBytes:'1073741824'},dn2:{remainingBytes:'536870912'}},
   {dn1:{remainingBytes:'0'}},{dn1:{remainingBytes:'0'},dn2:{remainingBytes:'0'}}][calls++];
  return {ok:true,json:async()=>decoders?{observedAt:new Date().toISOString(),nodes:{dn1:{},dn2:{}},decoders}:{connectionUnavailable:true}};
 };
 try{
  Object.defineProperty(ui.d,'hidden',{value:false,configurable:true});
  await login(ui);
  assert.equal(calls,0);
  ui.d.querySelector('#task-list .task-card').click();await flush();
  const panel=ui.d.querySelector('#task-detail .task-source-progress');
  assert.match(panel.textContent,/未读 WAL.*1.5 GiB.*dn1.*1 GiB.*dn2.*512 MiB/s);
  await ui.w.RivomeshConfiguration.refresh();
  assert.equal(calls,1);
  assert.ok(panel.isConnected);
  const refresh=async()=>{panel.querySelector('button').click();await flush();};
  await refresh();assert.match(panel.textContent,/已统计 0 B .*1\/2 DN.*dn2—/s);
  await refresh();assert.equal(panel.querySelector('strong').textContent,'0 B');
  await refresh();assert.equal(panel.querySelector('strong').textContent,'—');
  assert.match(panel.textContent,/源数据库的连接/);
 }finally{ui.w.close();}
});

test('GaussDB distinguishes stalled slices from read progress and unconfirmed sends',async()=>{
 const task={id:'cn-wait',formatVersion:1,sourceType:'GAUSSDB',workerState:'RUNNING',desired:'RUNNING',
  operations:[],destinations:[],statusAvailable:true,status:{run_state:'RUNNING',captureProfile:'DISTRIBUTED_CN_CSN_EXPERIMENTAL'}};
 const ui=setup([task],'ADMIN'),fallback=ui.w.fetch;
 let step=0;
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/tasks/cn-wait/diagnostics?decodeProgress=true')return {ok:true,status:200,json:async()=>({
   observedAt:new Date(1700000000000+step*120000).toISOString(),sent:step===3?'0':step>=2?'110':'100',confirmed:'100',nodes:step>=4?{dn:{active:true,confirmedCsn:String(100+step)}}:{},
   decoders:{dn:{readerLsn:step?'1/400010':'1/10',remainingBytes:step?'6291456':'8388608',transactions:String(step===2?1:10+Math.floor(step)),sentTransactions:'0',outputFull:String(Math.floor(step)),networkWait:'0',spillBytes:'0'}},
   slices:step>=4?[]:[{slice:0,queued:step===3?0:255,connections:1,received:'150'},{slice:1,queued:0,connections:1,received:'120'}]})};
  return fallback(path,options);
 };
 try{
  await login(ui);
  ui.d.querySelector('[data-worker-diagnostics]').click();await flush();
  const panel=ui.d.querySelector('.diagnostics-gauss-review');
  step=1;panel.querySelector('button').click();await flush();
  assert.match(panel.textContent,/输出队列曾满.*dn/s);
  const flowRow=()=>Array.from(panel.querySelectorAll('tr')).find(r=>r.children.length===8 && r.children[0].textContent==='dn');
  assert.deepEqual(Array.from(flowRow().children,c=>c.textContent),['dn','1','1','6','1','0','否','0']);
  step=1.5;panel.querySelector('button').click();await flush();
  assert.match(panel.textContent,/未观察到读取、发送或确认位置推进/);
  assert.equal(flowRow().children[3].textContent,'—');
  step=2;panel.querySelector('button').click();await flush();
  assert.equal(flowRow(),undefined);
  assert.match(panel.textContent,/分片消息正在汇总.*客户端确认未推进/s);
  assert.doesNotMatch(panel.textContent,/未观察到读取/);
  step=3;panel.querySelector('button').click();await flush();
  assert.match(panel.textContent,/分片队列暂时为空.*未读取的 WAL/s);
  step=4;panel.querySelector('button').click();await flush();
  assert.match(panel.textContent,/仍有主 DN 占用复制槽/);
  assert.doesNotMatch(panel.textContent,/以下主 DN 的确认位置已推进/);
  step=5;panel.querySelector('button').click();await flush();
  assert.match(panel.textContent,/以下主 DN 的确认位置已推进.*dn/s);
 }finally{ui.w.close();}
});

test('GaussDB diagnostics show the CN to DN authentication failure and endpoint',async()=>{
 const code='GAUSSDB_CDC_CN_DN_REPLICATION_AUTH_REQUIRED';
 const task={id:'internal-auth',formatVersion:1,sourceType:'GAUSSDB',workerState:'ERROR',desired:'RUNNING',
  operations:[],destinations:[],statusAvailable:true,
  status:{run_state:'ERROR',error_stage:'SOURCE_READ',error_code:code}};
 const ui=setup([task],'ADMIN'),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  if(path.startsWith('/api/tasks/internal-auth/diagnostics?'))return {ok:true,status:200,json:async()=>({
   events:[],failureContexts:[{at:'2026-12-07T05:17:21Z',phase:'SOURCE_READ',code,sqlState:'42809',
    gaussDnReplicationAccess:{node:'dn_test_1',port:30501}}]
  })};
  if(path==='/api/tasks/internal-auth/capture-recovery')return {ok:true,status:200,json:async()=>({
   phase:'SOURCE_READ',failureCode:code,sourceAdmission:code,gaussCnHbaLogin:'capture_reader',
   actions:['REPAIR_CAPTURE_CAUSE','RETRY_ORIGINAL_CHECKPOINT'],affectedSubscriptions:['target-1'],
   gaussCnRecovery:{slot:'rm_orders_cn',requiredCsn:'31106988763',observedAt:'2026-12-07T05:20:00Z',
    primaries:{expectedNodes:1,nodes:[{node:'dn_test_1',confirmedCsn:'31106988763',active:false}]},
    replication:{port:8001,state:'VERIFIED'}}
  })};
  return fallback(path,options);
 };
 try{
  await login(ui);
  assert.match(ui.d.querySelector('.pipeline-failure').textContent,/CN 到主 DN 复制认证失败.*trust 或 GSS/s);
  ui.d.querySelector('[data-worker-diagnostics]').click();await flush();
  const details=ui.d.querySelector('.diagnostics-failure-contexts');
  assert.match(details.textContent,/dn_test_1:30501/);
  const guide=ui.d.querySelector('.diagnostics-gauss-review .diagnostics-gauss-hba-example');
  const [worker,cn]=guide.querySelectorAll('input');
  worker.value='0.0.0.0/0';worker.dispatchEvent(new ui.w.Event('input'));
  cn.value='198.18.0.0/16';cn.dispatchEvent(new ui.w.Event('input'));
  assert.deepEqual(Array.from(guide.querySelectorAll('pre'),node=>node.textContent),[
   'host all capture_reader 0.0.0.0/0 sha256\nhost replication capture_reader 0.0.0.0/0 sha256',
   'host replication capture_reader 198.18.0.0/16 trust'
  ]);
  assert.match(guide.textContent,/通用 sha256 复制规则前面/);
  ui.d.querySelector('.worker-diagnostics .dialog-heading button').click();
  [...ui.d.querySelectorAll('.pipeline-failure button')].find(button=>button.textContent==='检查采集恢复').click();
  await flush();
  const recovery=ui.d.querySelector('.failure-review-dialog');
  assert.ok(recovery.querySelector('.diagnostics-gauss-hba-example'));
  assert.doesNotMatch(recovery.textContent,/尚未证明缺口|使用最新确认 CSN/);
 }finally{ui.dom.window.close();}
});

test('GaussDB slot diagnostics distinguish the Worker failure from a separate port timeout',async()=>{
 const code='GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL';
 const task={id:'diagnose',formatVersion:1,sourceType:'GAUSSDB',workerState:'ERROR',desired:'RUNNING',
  operations:[],destinations:[],statusAvailable:true,
  status:{run_state:'ERROR',error_stage:'SOURCE_CONNECT',error_code:code}};
 const ui=setup([task],'ADMIN'),fallback=ui.w.fetch;
 const position={slot:'rm_dedicated',node:'dn2',requiredCsn:'9223372036854775810',
  confirmedCsn:'9223372036854775811',configuredStart:true};
 let probeRequests=0;
 ui.w.fetch=async(path,options)=>{
  if(path.startsWith('/api/tasks/diagnose/diagnostics?'))return {ok:true,status:200,json:async()=>({
   events:[],failureContexts:[{at:'2026-12-03T07:12:14Z',phase:'SOURCE_CONNECT',code,gaussSlotPosition:position}]
  })};
  if(path==='/api/tasks/diagnose/capture-recovery'){
   assert.equal(options?.method??'GET','GET');
   probeRequests++;
   return {ok:true,status:200,json:async()=>({failureCode:code,gaussCnRecovery:{
    slot:position.slot,configuredStart:true,requiredCsn:position.requiredCsn,observedAt:'2026-12-03T07:20:00Z',
    primaries:{expectedNodes:2,nodes:[
     {node:'dn1',confirmedCsn:position.requiredCsn,active:false,restartLsn:'1/11'},
     {node:'dn2',confirmedCsn:position.confirmedCsn,active:false,restartLsn:'2/11',ahead:true}]},
    replication:{port:8001,state:'TIMEOUT',sqlState:'08001',code:'GAUSSDB_CDC_CN_REPLICATION_CONNECTION_UNAVAILABLE'}
   }})};
  }
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.querySelector('[data-worker-diagnostics]').click();await flush();
  const dialog=ui.d.querySelector('.worker-diagnostics'), historical=dialog.querySelector('.diagnostics-failure-contexts');
  const observation=dialog.querySelector('.diagnostics-gauss-review');
  assert.match(historical.textContent,/主 DN 槽位校验.*9223372036854775811/s);
  assert.doesNotMatch(historical.textContent,/08001/);
  assert.match(observation.textContent,/尚未连接 CN 复制端口/);
  assert.match(observation.querySelector('.gauss-slot-ahead').textContent,/dn2.*9223372036854775811.*超过任务要求的 CSN/s);
  assert.match(observation.textContent,/独立 CN 复制连接探测 · 8001.*复制连接探测超时 · SQLSTATE 08001/s);
  assert.equal(probeRequests,1);
  observation.querySelector('button').click();await flush();
  assert.equal(probeRequests,2);
 }finally{ui.dom.window.close();}
});

test('GaussDB snapshot startup recovery shows earlier primary CSNs and a missing replication rule separately',async()=>{
 const code='GAUSSDB_CDC_START_SLOT_MISMATCH';
 const task={id:'gauss-snapshot-start',formatVersion:1,sourceType:'GAUSSDB',workerState:'ERROR',desired:'RUNNING',
  operations:[],destinations:[],statusAvailable:true,status:{run_state:'ERROR',error_stage:'SOURCE_CONNECT',error_code:code}};
 const ui=setup([task],'ADMIN'),fallback=ui.w.fetch;
 const plan={planHash:'a'.repeat(64),tables:['bdp_hub.databasechangelog'],affectedSubscriptions:['target-1']};
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/tasks/gauss-snapshot-start/capture-recovery')return fallback(path,options);
  return {ok:true,status:200,json:async()=>({phase:'SOURCE_CONNECT',failureCode:code,
   sourceAdmission:'GAUSSDB_CDC_CN_PRIMARY_SLOTS_COVER_START',errorGeneration:4,
   actions:['RETRY_ORIGINAL_CHECKPOINT'],affectedSubscriptions:['target-1'],
   gaussBlockedSourceTable:{table:plan.tables[0],code:'GAUSSDB_CDC_KEYLESS_FULL_IDENTITY_REQUIRED',
    rowIdentity:{storage:'Astore',replicaIdentity:'d',primaryKey:false}},gaussKeylessRiskPlan:plan,gaussCnRecovery:{
    slot:'rm_snapshot',requiredCsn:'31104544677',configuredStart:true,observedAt:'2026-12-04T12:27:28Z',
    primaries:{expectedNodes:2,nodes:[
     {node:'dn1',confirmedCsn:'31104544674',active:false,restartLsn:'1/11'},
     {node:'dn2',confirmedCsn:'31104544677',active:false,restartLsn:'2/11'}]},
    replication:{port:8001,state:'FAILED',sqlState:'28000',code:'GAUSSDB_CDC_CN_REPLICATION_HBA_MISSING',
    hbaExample:'hostssl replication capture_user 192.0.2.17/32 sha256'},
    replicationRole:{login:'capture_user',canLogin:true,replicationAttribute:true,inheritsReplicationRole:false,
     checkSql:'SELECT r.rolreplication FROM pg_catalog.pg_roles r WHERE r.rolname = SESSION_USER;',
     grantSql:'ALTER USER "capture_user" WITH REPLICATION;'}
   }})};
 };
 try{
  await login(ui);
  [...ui.d.querySelectorAll('.pipeline-failure button')].find(b=>b.textContent==='检查采集恢复').click();
  await flush();
  const dialog=ui.d.querySelector('dialog.failure-review-dialog');
  assert.match(dialog.textContent,/各主 DN 槽位均覆盖原起点/);
  assert.match(dialog.textContent,/dn1.*31104544674.*早于任务要求的 CSN/s);
  assert.match(dialog.textContent,/复制连接探测失败 · SQLSTATE 28000.*CN 没有匹配此连接的复制访问规则.*gs_hba.conf/s);
  assert.doesNotMatch(dialog.textContent,/使用最新确认 CSN 并继续|直接把起点改成更大的 CSN|尚未证明缺口/);
  const guide=dialog.querySelector('a');
  assert.equal(guide.href,'https://support.huaweicloud.com/drs_faq/drs_16_1204.html');
  assert.match(guide.textContent,/华为云官方文档/);
  assert.equal(dialog.querySelector('.diagnostics-gauss-hba-example pre').textContent,
   'host all capture_user 192.0.2.17/32 sha256\nhostssl replication capture_user 192.0.2.17/32 sha256');
  assert.match(dialog.querySelector('.diagnostics-gauss-hba-example').textContent,/DN 的 gs_hba.conf/);
  const role=dialog.querySelector('.diagnostics-gauss-replication-role');
  assert.equal(role.open,true);
  assert.match(role.textContent,/capture_user.*直接拥有 REPLICATION · 是.*继承 gs_role_replication · 否/s);
  assert.match(role.textContent,/已有 REPLICATION 时无需重复授权/);
  assert.match(role.querySelector('pre').textContent,/pg_catalog.pg_roles/);
  assert.equal(role.querySelectorAll('pre')[1].textContent,'ALTER USER "capture_user" WITH REPLICATION;');
  assert.match(role.querySelector('a').href,/gaussdb-12-0516.html$/);
  assert.match([...dialog.querySelectorAll('pre')].find(node=>node.textContent.startsWith('ALTER TABLE')).textContent,/ALTER TABLE "bdp_hub"\."databasechangelog" REPLICA IDENTITY FULL/);
  [...dialog.querySelectorAll('button')].find(button=>button.textContent==='审核通过').click();
  const approval=ui.d.querySelector('dialog.failure-review-dialog');
  assert.match(approval.textContent,/bdp_hub.databasechangelog/);
  assert.match(approval.textContent,/CN 复制连接尚未验证通过/);
  assert.equal(approval.querySelector('button.danger').disabled,true);
  assert.equal(ui.calls.some(call=>call.path.endsWith('/actions')),false);
 }finally{ui.dom.window.close();}
});

test('GaussDB snapshot CSN failure reports the snapshot cut and replication access independently',async()=>{
 const code='GAUSSDB_CDC_SNAPSHOT_BEFORE_SLOT';
 const task={id:'gauss-csn-snapshot',formatVersion:1,sourceType:'GAUSSDB',workerState:'ERROR',desired:'RUNNING',
  operations:[],destinations:[],statusAvailable:true,status:{run_state:'ERROR',error_stage:'SOURCE_READ',error_code:code}};
 const ui=setup([task],'ADMIN'),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/tasks/gauss-csn-snapshot/capture-recovery')return fallback(path,options);
  return {ok:true,status:200,json:async()=>({phase:'SOURCE_READ',failureCode:code,
   sourceAdmission:'GAUSSDB_CDC_SNAPSHOT_CSN_VERIFIED',errorGeneration:1,
   actions:['PRESERVE_SOURCE_LOGS','RETRY_ORIGINAL_CHECKPOINT'],affectedSubscriptions:['target-1'],
   gaussCnSnapshot:{requiredCsn:'31104544677',visibleThroughCsn:'31106978885'},
   gaussCnRecovery:{slot:'rm_orders_cn',configuredStart:true,requiredCsn:'31104544677',observedAt:'2026-12-07T02:19:01Z',
    primaries:{expectedNodes:1,nodes:[{node:'dn1',confirmedCsn:'31104544677',active:false}]},
    replication:{port:8001,state:'FAILED',sqlState:'28000',code:'GAUSSDB_CDC_CN_REPLICATION_HBA_MISSING'}}
  })};
 };
 try{
  await login(ui);
  const fault=ui.d.querySelector('.pipeline-failure');
  assert.match(fault.textContent,/CN 一致性快照.*全量快照的可见位点早于/s);
  assert.doesNotMatch(fault.textContent,/binlog/);
  [...fault.querySelectorAll('button')].find(button=>button.textContent==='检查采集恢复').click();
  await flush();
  const dialog=ui.d.querySelector('dialog.failure-review-dialog');
  assert.match(dialog.textContent,/新的只读一致性快照已覆盖.*CN 一致性快照.*31104544677.*31106978885/s);
  assert.match(dialog.textContent,/独立 CN 复制连接探测 · 8001.*SQLSTATE 28000/s);
  assert.doesNotMatch(dialog.textContent,/尚未证明缺口|使用最新确认 CSN 并继续/);
 }finally{ui.dom.window.close();}
});

test('GaussDB replication recovery offers an audited later CSN and creates an isolated full rebuild draft',async()=>{
 const code='GAUSSDB_CDC_CN_REPLICATION_HBA_MISSING';
 const task={id:'gauss-rebuild',revision:'r1',formatVersion:1,sourceType:'GAUSSDB',workerState:'ERROR',desired:'RUNNING',
  destinations:[],operations:[],statusAvailable:true,status:{run_state:'ERROR',error_stage:'SOURCE_CONNECT',error_code:code}};
 const ui=setup([task],'ADMIN'),fallback=ui.w.fetch,submitted=[];
 const plan={planHash:'a'.repeat(64),slot:'rm_original',requiredCsn:'31106988763',resumeCsn:'31106990000',
  affectedSubscriptions:['target-1']};
 const config={formatVersion:1,pipelineId:task.id,nodeId:'console-worker',databases:['app'],sourceTables:{app:['orders']},
  source:{clusterId:'cluster',type:'GAUSSDB',database:'tenant',topology:'SINGLE',expectedVersion:'505.2.1.SPC0800',
   gaussdbCdc:{profile:'DISTRIBUTED_CN_CSN_EXPERIMENTAL',slot:'rm_original',startCsn:'31104544677'}},
  targets:[{id:'target-1',product:'POSTGRESQL',metadataSchema:'sync_meta',mappings:{app:'copy'}}],
  journal:{mode:'LOCAL',path:'/original/log',namespace:'sync_log'},
  connectionBindings:{source:{id:'source',revision:'s',role:'SOURCE'},targets:{'target-1':{id:'sink',revision:'t',role:'SINK'}}}};
 const ok=data=>({ok:true,status:200,json:async()=>data});
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/tasks/gauss-rebuild/capture-recovery')return ok({failureCode:code,phase:'SOURCE_CONNECT',
   sourceAdmission:'SOURCE_CHECKPOINT_AVAILABLE',errorGeneration:1,actions:['RETRY_ORIGINAL_CHECKPOINT'],
   affectedSubscriptions:plan.affectedSubscriptions,gaussCnGapPlan:plan,gaussCnRecovery:{slot:plan.slot,
    requiredCsn:plan.requiredCsn,observedAt:'2026-12-07T03:41:58Z',primaries:{expectedNodes:1,nodes:[]},
    replication:{port:8001,state:'VERIFIED'}}});
  if(path==='/api/tasks/gauss-rebuild/configuration')return ok({config});
  if(['/api/tasks/preview-mapping','/api/v1/tasks','/api/tasks/gauss-rebuild/actions'].includes(path)){
   submitted.push([path,JSON.parse(options.body)]);
   return ok(path.endsWith('preview-mapping')?{nodeId:'local',observedAt:'2026-12-07T03:41:58Z',
    projectionPreview:{wizardChecks:[]}}:{id:'gauss-replacement'});
  }
  return fallback(path,options);
 };
 const click=(root,label)=>[...root.querySelectorAll('button')].find(button=>button.textContent===label).click();
 try{
  await login(ui);
  click(ui.d.querySelector('.pipeline-failure'),'检查采集恢复');await flush();
  let dialog=ui.d.querySelector('dialog.failure-review-dialog');
  click(dialog,'对齐到新 CSN，仅继续增量');
  dialog=ui.d.querySelector('dialog.failure-review-dialog');
  assert.match(dialog.textContent,/31106988763.*31106990000/s);
  const reason=dialog.querySelector('textarea');reason.value='确认采用已核验的位点';reason.dispatchEvent(new ui.w.Event('input'));
  const agreement=dialog.querySelector('input[type=checkbox]');agreement.checked=true;agreement.dispatchEvent(new ui.w.Event('change'));
  click(dialog,'对齐到新 CSN，仅继续增量');await flush();
  assert.equal(submitted[0][1].captureExclusion.resumeCsn,'31106990000');
  click(ui.d.querySelector('.pipeline-failure'),'检查采集恢复');await flush();
  click(ui.d.querySelector('dialog.failure-review-dialog'),'从新全量基线重新同步');await flush();
  dialog=ui.d.querySelector('dialog.failure-review-dialog');
  const [newId,newSlot,csn]=dialog.querySelectorAll('input');
  assert.notEqual(newId.value,task.id);assert.notEqual(newSlot.value,plan.slot);
  csn.value='31106991000';csn.dispatchEvent(new ui.w.Event('input'));
  click(dialog,'预检全量重建');await flush();
  click(dialog,'创建恢复任务');await flush();
  assert.deepEqual(submitted[1][1],submitted[2][1]);
  assert.equal(submitted[2][0],'/api/v1/tasks');
  const saved=submitted[2][1].config;
  assert.equal(saved.targets[0].syncMode,'SNAPSHOT_AND_INCREMENTAL');
  assert.match(saved.targets[0].mappings.app,/^copy_rb_/);
  assert.equal(saved.journal.path,undefined);
  assert.equal(saved.source.gaussdbCdc.startCsn,'31106991000');
 }finally{ui.dom.window.close();}
});

test('GaussDB capture recovery confirms the exact latest CSN even when replication authentication fails',async()=>{
 const code='GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL';
 const task={id:'gauss-gap',revision:'task-revision',formatVersion:1,sourceType:'GAUSSDB',workerState:'ERROR',desired:'RUNNING',
  operations:[],destinations:[],statusAvailable:true,status:{run_state:'ERROR',error_stage:'SOURCE_CONNECT',error_code:code}};
 const ui=setup([task],'ADMIN'),fallback=ui.w.fetch;
 const plan={planHash:'e'.repeat(64),slot:'rm_dedicated',requiredCsn:'31104966577',resumeCsn:'31104966578',
  afterSequence:'0',startup:true,affectedSubscriptions:['target-1']};
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/tasks/gauss-gap/capture-recovery')return fallback(path,options);
  return {ok:true,status:200,json:async()=>({phase:'SOURCE_CONNECT',failureCode:code,sourceAdmission:code,errorGeneration:4,
   actions:['PRESERVE_SOURCE_LOGS'],affectedSubscriptions:plan.affectedSubscriptions,gaussCnGapPlan:plan,gaussCnRecovery:{
    slot:plan.slot,requiredCsn:plan.requiredCsn,configuredStart:true,observedAt:'2026-12-04T12:27:28Z',
    primaries:{expectedNodes:2,nodes:[
     {node:'dn1',confirmedCsn:plan.requiredCsn,active:false,restartLsn:'1/11'},
     {node:'dn2',confirmedCsn:plan.resumeCsn,active:false,restartLsn:'2/11',ahead:true}]},
    replication:{port:8001,state:'FAILED',sqlState:'28000',code:'SOURCE_AUTHENTICATION_FAILED'}
   }})};
 };
 try{
  await login(ui);
  [...ui.d.querySelectorAll('.pipeline-failure button')].find(b=>b.textContent==='检查采集恢复').click();
  await flush();
  let dialog=ui.d.querySelector('dialog.failure-review-dialog');
  assert.match(dialog.textContent,/8001.*SQLSTATE 28000/s);
  [...dialog.querySelectorAll('button')].find(b=>b.textContent==='使用最新确认 CSN 并继续').click();
  dialog=ui.d.querySelector('dialog.failure-review-dialog');
  assert.match(dialog.textContent,/31104966577 → 31104966578/);
  assert.match(dialog.textContent,/变更可能漏同步/);
  assert.match(dialog.textContent,/复制连接尚未验证通过/);
  const reason=dialog.querySelector('textarea'),consent=dialog.querySelector('input[type=checkbox]');
  const confirm=dialog.querySelector('button.danger');
  assert.equal(confirm.disabled,true);
  reason.value='确认可以承担此次采集缺口';
  reason.dispatchEvent(new ui.w.Event('input'));
  assert.equal(confirm.disabled,true);
  consent.click();
  assert.equal(confirm.disabled,false);
  confirm.click();await flush();
  const sent=ui.calls.find(call=>call.path.endsWith('/actions'));
  assert.deepEqual(JSON.parse(sent.body),{action:'CAPTURE_EXCLUDE',expectedRevision:task.revision,errorCount:4,
   captureExclusion:{scope:'GAUSS_CN_CSN_RANGE',planHash:plan.planHash,reason:reason.value,acceptDataLoss:true}});
 }finally{ui.dom.window.close();}
});

test('GaussDB keyless approval warns about source omissions and requires explicit consent to continue normal capture',async()=>{
 const code='GAUSSDB_CDC_KEYLESS_FULL_IDENTITY_REQUIRED';
 const task={id:'gauss-keyless',revision:'task-revision',formatVersion:1,sourceType:'GAUSSDB',workerState:'ERROR',desired:'RUNNING',
  operations:[],destinations:[],statusAvailable:true,status:{run_state:'ERROR',error_stage:'SOURCE_DISCOVERY',error_code:code}};
 const ui=setup([task],'ADMIN'),fallback=ui.w.fetch;
 const plan={planHash:'e'.repeat(64),tables:['irp_adapter.databasechangelog','irp_adapter.irp_sequence'],affectedSubscriptions:['target-1']};
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/tasks/gauss-keyless/capture-recovery')return fallback(path,options);
  return {ok:true,status:200,json:async()=>({phase:'SOURCE_DISCOVERY',failureCode:code,sourceAdmission:'SOURCE_POSITION_UNAVAILABLE',
   errorGeneration:3,actions:['PRESERVE_SOURCE_LOGS'],affectedSubscriptions:plan.affectedSubscriptions,
   gaussBlockedSourceTable:{table:plan.tables[0],code,rowIdentity:{storage:'Astore',replicaIdentity:'d',primaryKey:false}},
   gaussKeylessRiskPlan:plan})};
 };
 try{
  await login(ui);
  [...ui.d.querySelectorAll('.pipeline-failure button')].find(b=>b.textContent==='检查采集恢复').click();
  await flush();
  let dialog=ui.d.querySelector('dialog.failure-review-dialog');
  assert.match(dialog.textContent,/WAL 和槽位空间占用/);
  assert.match(dialog.querySelector('pre').textContent,/ALTER TABLE "irp_adapter"\."databasechangelog" REPLICA IDENTITY FULL/);
  assert.match(dialog.querySelector('pre').textContent,/ALTER TABLE "irp_adapter"\."irp_sequence" REPLICA IDENTITY FULL/);
  [...dialog.querySelectorAll('button')].find(b=>b.textContent==='审核通过').click();
  dialog=ui.d.querySelector('dialog.failure-review-dialog');
  assert.match(dialog.textContent,/按正常流程同步新增、更新和删除/);
  assert.match(dialog.textContent,/缺少可用于定位行的完整旧值/);
  assert.match(dialog.textContent,/irp_adapter.irp_sequence/);
  const reason=dialog.querySelector('textarea'),consent=dialog.querySelector('input[type=checkbox]');
  const confirm=dialog.querySelector('button.danger');
  reason.value='确认可以承担复制标识风险';
  reason.dispatchEvent(new ui.w.Event('input'));
  assert.equal(confirm.disabled,true);
  consent.click();
  assert.equal(confirm.disabled,false);
  confirm.click();await flush();
  const sent=ui.calls.find(call=>call.path.endsWith('/actions'));
  assert.deepEqual(JSON.parse(sent.body),{action:'CAPTURE_EXCLUDE',expectedRevision:task.revision,errorCount:3,
   captureExclusion:{scope:'GAUSS_KEYLESS_IDENTITY_RISK',planHash:plan.planHash,reason:reason.value,acceptDataLoss:true}});
 }finally{ui.dom.window.close();}
});

test('task diagnostics show the SQL Server endpoint and historical timeout alongside the current CDC result',async()=>{
 const event={id:'48d05a37-f773-45a2-b0b2-fc5596e680af',at:'2026-12-02T10:30:26Z',event:'CAPTURE_FAILURE',
  phase:'SOURCE_CONNECT',code:'SOURCE_CONNECTION_TIMEOUT'};
 const task={id:'diagnose',formatVersion:1,sourceType:'SQLSERVER',workerState:'ERROR',desired:'RUNNING',
  operations:[],destinations:[],statusAvailable:true,
  status:{run_state:'ERROR',error_stage:'SOURCE_CONNECT',error_code:event.code}};
 const endpoint={host:'sql-preview',port:1433,purpose:'SQL'};
 const frames=[{type:'io.github.rivomesh.SqlServerCdcSource',method:'requireHistory'}];
 const ui=setup([task],'ADMIN'),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  if(path.startsWith('/api/tasks/diagnose/diagnostics?'))return {ok:true,status:200,json:async()=>({
   sourceEndpoints:[endpoint],events:[event],sourceConnectionFailures:{[event.id]:{
    origin:'LEGACY_TERMINAL_STACK',causes:[{type:'java.sql.SQLTimeoutException',frames}]
   }}
  })};
  if(path==='/api/tasks/diagnose/capture-recovery')return {ok:true,status:200,json:async()=>({
   sourceEndpoints:[endpoint],sourceAdmission:'SQLSERVER_CDC_RETENTION_GAP',lastCapturedSequence:'564',
   sourceConnectionCheck:{at:'2026-12-03T07:42:00Z',causes:[{type:'java.lang.IllegalStateException',frames}],
    sqlServerRetention:{table:'dbo.orders',captureInstance:'dbo_orders',checkpointLsn:'00000000000000000001',
     nextLsn:'00000000000000000002',minimumLsn:'00000000000000000003'}}
  })};
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.querySelector('[data-worker-diagnostics]').click();await flush();
  const row=ui.d.querySelector('.worker-diagnostics .diagnostic-failed');
  assert.match(row.querySelector('.diagnostic-reason').textContent,/查询 SQL Server CDC 保留范围 · 超时 · sql-preview:1433/);
  assert.match(row.textContent,/原始记录未保存 SQLSTATE.*SQLTimeoutException/s);
  row.querySelector('button').click();await flush();
  const result=row.querySelector('.diagnostics-current-source');
  assert.match(result.textContent,/保留起点已超过任务断点/);
  assert.match(result.textContent,/任务下一条所需 LSN.*0x00000000000000000002.*当前最早保留 LSN.*0x00000000000000000003/s);
 }finally{ui.dom.window.close();}
});

test('task diagnostics downloads the current owner bundle as JSON',{timeout:5000},async()=>{
 const task={id:'diagnose',formatVersion:1,workerState:'ERROR',desired:'RUNNING',operations:[],destinations:[],
  status:{run_state:'ERROR'}};
 const ui=setup([task],'ADMIN'),fallback=ui.w.fetch;
 const bundle={formatVersion:1,taskId:'diagnose',ownerNodeId:'agent-a',failureContexts:[]};
 let saved,releaseUrl;
 const revoked=new Promise(resolve=>{releaseUrl=resolve;});
 ui.w.URL.createObjectURL=blob=>{saved=blob;return 'blob:diagnostics';};
 ui.w.URL.revokeObjectURL=releaseUrl;
 let filename;
 ui.w.HTMLAnchorElement.prototype.click=function(){filename=this.download;};
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/tasks/diagnose/diagnostic-bundle')return {ok:true,status:200,json:async()=>bundle};
  if(path.startsWith('/api/tasks/diagnose/diagnostics?'))
   return {ok:true,status:200,json:async()=>({ownerNodeId:'agent-a',events:[]})};
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.querySelector('[data-worker-diagnostics]').click();await flush();
  ui.d.querySelector('.worker-diagnostics .dialog-footer button').click();await flush();
  assert.equal(filename,'rivomesh-diagnose-diagnostics.json');
  assert.equal(saved.type,'application/json');
  assert.equal(await revoked,'blob:diagnostics');
 }finally{ui.dom.window.close();}
});

test('the task timeline interleaves durable operations and worker retries across pages',async()=>{
 const at=minute=>'2026-11-18T04:'+minute+':00Z';
 const task={id:'diagnose',createdAt:at('00'),createdBy:'creator',formatVersion:1,workerState:'RUNNING',
  desired:'RUNNING',status:{run_state:'RUNNING'},
  operations:[
   {action:'CHECK',actorId:'inspector',status:'FAILED',createdAt:at('01'),finishedAt:at('02'),code:'SQL_28000'},
   {action:'START',actorId:'operator',status:'SUCCEEDED',createdAt:at('03'),finishedAt:at('04'),code:'START_REQUESTED'},
  ]};
 const ui=setup([task]),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  if(!path.startsWith('/api/tasks/diagnose/diagnostics?'))return fallback(path,options);
  const older=path.endsWith('&after=first');
  const events=older?[{at:at('04'),event:'CAPTURE_READY'}]:[
   {at:at('10'),event:'CAPTURE_RECOVERED'},
   {at:at('09'),event:'WORKER_RESTARTING'},
   {at:at('08'),event:'WORKER_EXITED',exitCode:'17'},
   {id:'failure-07',at:at('07'),event:'CAPTURE_FAILURE',phase:'SOURCE_CONNECT',code:'SOURCE_AUTHENTICATION_FAILED'},
  ];
  return {ok:true,status:200,json:async()=>({events,nextCursor:older?null:'first',ownerNodeId:'executor'})};
 };
 try{
  await login(ui);ui.d.querySelector('[data-worker-diagnostics]').click();await flush();
  const timeline=ui.d.querySelector('.worker-diagnostics section');
  assert.match(timeline.textContent,/任务时间线/);
  assert.match(timeline.textContent,/源库拒绝登录/);
  assert.match(timeline.textContent,/退出码 17/);
  assert.match(timeline.querySelector('.diagnostic-ready').textContent,/采集已恢复/);
  assert.match(timeline.textContent,/正在自动重启执行进程/);
  const findFailureDetails=()=>[...timeline.querySelectorAll('details')].find(item=>item.textContent.includes('failure-07'));
  const failure=findFailureDetails();
  assert.equal(failure.querySelector('summary').textContent,'详情');
  assert.match(failure.textContent,/错误码SOURCE_AUTHENTICATION_FAILED/);
  assert.match(failure.textContent,/处理方法.*检查连接与对象/);
  failure.querySelector('summary').click();await flush();
  assert.equal(failure.open,true);
  assert.doesNotMatch(timeline.textContent,/任务已创建/);
  timeline.querySelector('button').click();await flush();
  assert.equal(findFailureDetails().open,true);
  const times=[...timeline.querySelectorAll('li time')].map(item=>item.dateTime);
  assert.deepEqual(times,[at('10'),at('09'),at('08'),at('07'),at('04'),at('04'),at('03'),at('02'),at('01'),at('00')]);
  assert.match(timeline.textContent,/已受理已保存启动意图 · operator/);
  assert.match(timeline.textContent,/检查连接与对象.*inspector/);
  const created=timeline.querySelector('.diagnostic-entry:last-child');
  assert.equal(created.querySelector('strong').textContent,'任务已创建');
  assert.equal(created.querySelector('p').textContent,'creator');
 }finally{ui.dom.window.close();}
});

test('retry details display their own journal lease reason and backoff',async()=>{
 const task={id:'diagnose',formatVersion:1,sourceType:'GAUSSDB',workerState:'RUNNING',
  desired:'RUNNING',status:{run_state:'RUNNING'},operations:[]};
 const ui=setup([task]),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>path.startsWith('/api/tasks/diagnose/diagnostics?')
  ?{ok:true,status:200,json:async()=>({events:[
    {id:'retry',at:'2026-12-02T08:00:02.578Z',event:'RETRY',phase:'JOURNAL_STORAGE',code:'JOURNAL_BUSY',retryDelayMillis:'2000'},
    {id:'failure',at:'2026-12-02T08:00:00Z',event:'CAPTURE_FAILURE',phase:'SOURCE_CONNECT',code:'SOURCE_CONNECTION_TIMEOUT'}
   ]})}:fallback(path,options);
 try{
  await login(ui);ui.d.querySelector('[data-worker-diagnostics]').click();await flush();
  const retry=ui.d.querySelector('.diagnostic-retrying');
  assert.match(retry.querySelector('.diagnostic-reason').textContent,/执行租约被占用/);
  retry.querySelector('summary').click();
  const details=retry.querySelector('details');
  assert.equal(details.open,true);
  assert.match(details.textContent,/退避时长2.*秒/);
  assert.match(details.textContent,/错误码JOURNAL_BUSY/);
  assert.match(details.textContent,/旧 Worker 仍占用日志租约/);
  assert.doesNotMatch(details.textContent,/相邻的失败事件|SOURCE_CONNECTION_TIMEOUT/);
 }finally{ui.dom.window.close();}
});

test('task diagnostics show an actionable startup blocker and distinguish real Worker capacity',async()=>{
 const code='GAUSSDB_SOURCE_TOPOLOGY_UNQUALIFIED';
 const task={id:'rip_flow',formatVersion:1,sourceType:'GAUSSDB',desired:'RUNNING',workerState:'START_BLOCKED',
  status:{worker_error_stage:'SOURCE_CONNECT',worker_error_code:code},operations:[
   {action:'CHECK',actorId:'operator',status:'FAILED',code,finishedAt:'2026-12-01T00:50:35Z',
    result:{checkExecution:{nodeId:'local'}}}
  ]};
 const ui=setup([task]),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>path.startsWith('/api/tasks/rip_flow/diagnostics?')
  ?{ok:true,status:200,json:async()=>({events:[],ownerNodeId:'local',observedAt:'2026-12-01T00:51:00Z'})}
  :fallback(path,options);
 try{
  await login(ui);
  const detail=ui.d.getElementById('task-detail');
  assert.match(detail.querySelector('.diagnostics-startup').textContent,/启动受阻.*通过 CN 运行仅全量.*主 DN 直连地址/);
  assert.match(detail.textContent,new RegExp(code));
  assert.doesNotMatch(detail.textContent,/等待资源/);
  detail.querySelector('[data-worker-diagnostics]').click();await flush();
  const dialog=ui.d.querySelector('.worker-diagnostics');
  assert.match(dialog.querySelector('h2').textContent,/诊断记录 · rip_flow/);
  assert.match(dialog.querySelector('.diagnostic-timeline code').textContent,new RegExp(code));
  assert.match(dialog.textContent,/当前筛选范围没有 Worker 事件/);
  [...dialog.querySelectorAll('button')].find(button=>button.textContent==='关闭').click();

  task.workerState='QUEUED';task.status={};task.workerCapacity={available:0,limit:2};
  ui.d.querySelector('.task-card').click();await flush();
  assert.match(detail.querySelector('.diagnostics-startup').textContent,/等待资源.*可用 Worker 槽位 · 0 \/ 2/);
 }finally{ui.dom.window.close();}
});

test('switching diagnostic destination drops old responses and keeps the target on older pages',async()=>{
 const task={id:'diagnose',formatVersion:1,workerState:'RUNNING',desired:'RUNNING',operations:[],
  destinations:[{id:'pg'},{id:'mysql'}],status:{run_state:'RUNNING'}};
 const ui=setup([task]),fallback=ui.w.fetch,now='2026-11-18T04:00:00Z';
 let finishPostgres;
 const reply=(event,nextCursor=null)=>({ok:true,status:200,json:async()=>({
  ownerNodeId:'agent-a',events:[{at:now,event}],nextCursor})});
 ui.w.fetch=async(path,options)=>{
  if(!path.startsWith('/api/tasks/diagnose/diagnostics?'))return fallback(path,options);
  ui.calls.push({path,...options});
  if(path.includes('subscriptionId=pg'))return new Promise(resolve=>{finishPostgres=resolve;});
  if(path.includes('subscriptionId=mysql'))return path.includes('after=older')
   ?reply('TARGET_RETRYING'):reply('TARGET_RETRY_CLEARED','older');
  return reply('CAPTURE_READY');
 };
 try{
  await login(ui);ui.d.querySelector('[data-worker-diagnostics]').click();await flush();
  const dialog=ui.d.querySelector('.worker-diagnostics'),scope=dialog.querySelector('select');
  scope.value='pg';scope.dispatchEvent(new ui.w.Event('change'));await flush();
  scope.value='mysql';scope.dispatchEvent(new ui.w.Event('change'));await flush();
  finishPostgres(reply('TARGET_PAUSED'));await flush();
  const results=dialog.querySelector('section');
  assert.match(results.textContent,/目标重试已结束/);
  assert.doesNotMatch(results.textContent,/目标因故障暂停/);
  const category=dialog.querySelector('[data-diagnostic-category]'),since=dialog.querySelector('[data-diagnostic-since]');
  category.value='TARGET_RETRYING';category.dispatchEvent(new ui.w.Event('change'));await flush();
  since.value='2026-11-17T12:00';since.dispatchEvent(new ui.w.Event('change'));await flush();
  dialog.querySelector('section button').click();await flush();
  const query=new URL(ui.calls.findLast(call=>call.path.includes('after=older')).path,'http://localhost').searchParams;
  assert.equal(query.get('subscriptionId'),'mysql');
  assert.equal(query.get('category'),'TARGET_RETRYING');
  assert.equal(query.get('since'),new Date(since.value).toISOString());
  assert.match(results.textContent,/目标正在重试/);
 }finally{ui.dom.window.close();}
});

test('last delivery delay shows uncertainty and outage history without suggesting health',async()=>{
 const observed={state:'OBSERVED',millis:'42',sequence:'7',sourceCommittedAt:'2026-11-18T04:00:00Z',
  targetCommitObservedAt:'2026-11-18T04:00:00.042Z'};
 const subscription=(id,lastDeliveryTiming,changes={})=>({id,state:'RUNNING',pendingTransactions:'0',
  progressSemantics:'SQL_COMMITTED',lastDeliveryTiming,...changes});
 const task={id:'delivery-clock',formatVersion:1,sourceType:'POSTGRESQL',workerState:'RUNNING',
  desired:'RUNNING',operations:[],statusAvailable:true,destinations:[],status:{run_state:'RUNNING',subscriptions:[
   subscription('active',observed),subscription('paused',observed,{state:'PAUSED',pendingTransactions:'1'}),
   subscription('future',{state:'CLOCK_SKEW'}),subscription('missing',{state:'UNKNOWN'})
  ]}};
 const ui=setup([task],'VIEWER');
 try{
  await login(ui);
  const labels=[...ui.d.querySelectorAll('[data-delivery-timing]')].map(node=>node.textContent);
  assert.match(labels[0],/上次提交至目标确认 · 42 毫秒 · 事务序号 7/);
  assert.match(labels[1],/历史确认样本 · 42 毫秒/);
  assert.match(labels[2],/请检查时间同步/);
  assert.match(labels[3],/暂无可核验样本/);
  task.statusAvailable=false;
  ui.d.querySelector('.task-card').click();await flush();
  assert.equal(ui.d.querySelector('[data-delivery-timing]'),null);
 }finally{ui.dom.window.close();}
});

test('validation submits explicit SQL targets and budgets without including messaging targets',async()=>{
 const task={id:'validate',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',status:{run_state:'RUNNING'},operations:[],destinations:[{id:'pg',product:'POSTGRESQL',consistency:'TRANSACTIONAL'},{id:'mq',product:'KAFKA',consistency:'AT_LEAST_ONCE_EVENTS'}]};const ui=setup([task]);try{
  await login(ui);assert.equal(ui.d.querySelectorAll('[data-validation-target]').length,1);const read=ui.d.querySelector('[data-validation-limit="read"]');read.value='7200';read.dispatchEvent(new ui.w.Event('input'));ui.d.querySelector('[data-validation-action="start"]').click();await flush();
  const call=ui.calls.find(call=>call.method==='POST'&&JSON.parse(call.body).action==='VALIDATE');assert.ok(call);const body=JSON.parse(call.body);assert.deepEqual(body.validation.targets,['pg']);assert.equal(body.validation.sourceMillis,7200000);assert.equal(body.validation.limits.maximumRowBytes,4194304);assert.equal(body.expectedRevision,'revision');assert.ok(call.headers['X-Request-ID']);
 }finally{ui.dom.window.close();}
});
test('viewer and operator can see validation history but cannot start or cancel jobs',async()=>{
 const task={id:'validate',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',status:{run_state:'RUNNING'},operations:[{id:'scan',action:'VALIDATE',status:'PENDING',validation:{reportId:'report-id'}}],destinations:[{id:'pg',product:'POSTGRESQL',consistency:'TRANSACTIONAL'}]};
 for(const role of ['VIEWER','OPERATOR']){const ui=setup([task],role);try{await login(ui);assert.equal(ui.d.querySelector('[data-validation-action="start"]'),null);assert.equal(ui.d.querySelector('[data-validation-action="cancel"]'),null);assert.match(ui.d.getElementById('task-detail').textContent,/report-id/);}finally{ui.dom.window.close();}}
});
test('validation cancellation carries the current revision and is separate from resuming',async()=>{
 const task={id:'validate',revision:'current-revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',status:{run_state:'PAUSED'},operations:[{id:'scan',action:'VALIDATE',status:'PENDING',validation:{reportId:'report-id'}}],destinations:[]};const ui=setup([task]);try{
  await login(ui);assert.equal(ui.d.querySelector('[data-validation-action="start"]').disabled,true);ui.d.querySelector('[data-validation-action="cancel"]').click();await flush();const call=ui.calls.find(call=>call.method==='POST');assert.equal(JSON.parse(call.body).action,'VALIDATE_CANCEL');assert.equal(JSON.parse(call.body).expectedRevision,'current-revision');
 }finally{ui.dom.window.close();}
});

test('login keeps the token out of persistent browser storage and renders availability honestly',async()=>{
  const ui=setup();try{
    await flush();assert.equal(ui.d.getElementById('login-dialog').open,true);await login(ui);
    assert.equal(ui.d.getElementById('login-dialog').open,false);
    assert.equal(ui.d.getElementById('token').value,'');
    assert.equal(ui.w.localStorage.length,1);assert.equal(ui.w.sessionStorage.length,0);
    ui.d.getElementById('adapters-nav').click();
    const pulsar=ui.d.querySelector('[data-adapter-product=PULSAR]');
    assert.match(pulsar.textContent,/Pulsar.*规划中/);
    assert.equal(ui.d.querySelectorAll('#adapter-list button:not(.adapter-details-button)').length,0);
    ui.d.getElementById('language').click();assert.match(ui.d.getElementById('adapter-list').textContent,/Planned/);
    assert.equal(ui.d.getElementById('page-title').textContent,'Adapter capabilities');
  }finally{ui.dom.window.close();}
});

test('target capabilities distinguish reviewed SQL recovery, manual rebuild and unsupported products',async()=>{
  const capabilities=[
    {id:'POSTGRESQL',role:'SINK',status:'AVAILABLE',transactionSkip:'REVIEWED_LOCAL_TRANSACTION',transactionCompensation:'REVIEWED_BEFORE_IMAGES',rebuildMode:'MANUAL_NEW_BASELINE'},
    {id:'POSTGRESQL',role:'SOURCE',status:'EXPERIMENTAL'},
    {id:'KAFKA',role:'SINK',status:'VERIFIED',verificationScope:'LOCAL_MULTI_CONTAINER',transactionSkip:'UNAVAILABLE',transactionCompensation:'UNAVAILABLE',rebuildMode:'MANUAL_NEW_BASELINE'},
    {id:'GBASE_8A',role:'SINK',status:'PLANNED',transactionSkip:'UNAVAILABLE',transactionCompensation:'UNAVAILABLE',rebuildMode:'UNAVAILABLE'},
    {id:'MYSQL',role:'SOURCE',status:'AVAILABLE'}
  ];
  const ui=setup([],'ADMIN',{capabilities});
  try{
    await login(ui);ui.d.getElementById('adapters-nav').click();
    const card=id=>ui.d.querySelector('[data-adapter-product='+id+']');
    assert.equal(ui.d.querySelectorAll('#adapter-list article:not(.planned):not([data-adapter-status=ASSESSMENT])').length,3);
    assert.equal(card('POSTGRESQL').querySelectorAll('.adapter-role').length,2);
    assert.match(card('POSTGRESQL').textContent,/跳过事务 · 需审阅的本地事务.*前镜像补偿 · 使用已审阅的前镜像/);
    assert.equal(card('KAFKA').querySelector('.badge').textContent,'已验证');
    assert.match(card('KAFKA').textContent,/本机多容器验收.*积压消息补发并可消费/);
    assert.match(card('KAFKA').textContent,/跳过事务 · 不可用.*前镜像补偿 · 不可用.*重建 · 人工规划新基线/);
    assert.match(card('GBASE_8A').textContent,/重建 · 不可用/);
    assert.doesNotMatch(card('MYSQL').textContent,/跳过事务|前镜像补偿|重建/);
    ui.d.getElementById('language').click();
    assert.equal(card('KAFKA').querySelector('.badge').textContent,'Verified');
    assert.match(card('KAFKA').textContent,/Local multi-container verification.*consumers receive the retained backlog/);
    assert.match(card('KAFKA').textContent,/Skip transaction · Unavailable.*Rebuild · Plan a new baseline manually/);
    assert.equal(ui.d.querySelectorAll('#adapter-list button:not(.adapter-details-button)').length,0);
  }finally{ui.dom.window.close();}
});

test('analytics capabilities distinguish a usable journal from use as the journal database', async()=>{
 const ui=setup();
 ui.browser.capabilities=[
  {id:'CLICKHOUSE',role:'SOURCE',status:'VERIFIED'},
  {id:'CLICKHOUSE',role:'SINK',status:'AVAILABLE',connectionSetup:'VERIFIED',
   sqlWorkspace:'VERIFIED',taskJournal:'AVAILABLE',externalJournal:'UNSUPPORTED'}
 ];
 try{
  await login(ui);ui.d.getElementById('adapters-nav').click();
  const card=ui.d.querySelector('[data-adapter-product="CLICKHOUSE"]');
  const statuses=()=>[...card.querySelectorAll('.adapter-operational dt,.adapter-operational dd')]
   .map(item=>item.textContent);
  assert.deepEqual(statuses(),['连接参数与测试','已验证','SQL 工作区','已验证','任务同步日志存储','可用','此产品作为日志库','不支持']);
  assert.match(card.textContent,/本地持久卷或受支持的独立事务日志库/);
 }finally{ui.dom.window.close();}
});

test('static catalog follows registered capabilities, supports search and never overrides an installed product',async()=>{
 const catalog=JSON.parse(await readFile(new URL('connector-catalog.json',root),'utf8'));
 const planned=catalog.filter(row=>row.track==='roadmap');
 const candidates=catalog.filter(row=>row.track==='assessment');
 const duplicate=planned[0].entry.id;
 const ui=setup([],'ADMIN',{catalog,capabilities:[{id:duplicate,role:'SOURCE',status:'AVAILABLE'}]});
 try{
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  const cards=()=>[...byId('adapter-list').querySelectorAll('article')];
  const change=(id,value,event='change')=>{
   byId(id).value=value;byId(id).dispatchEvent(new ui.w.Event(event,{bubbles:true}));
  };
  byId('adapters-nav').click();await flush();
  assert.equal(cards()[0].dataset.adapterProduct,duplicate);
  assert.equal(cards().filter(card=>card.dataset.adapterProduct===duplicate).length,1);
  assert.equal(cards()[1].dataset.adapterStatus,'ROADMAP');
  assert.equal(cards().filter(card=>card.dataset.adapterStatus==='ASSESSMENT').length,12);
  byId('adapter-list').querySelector('button.adapter-more').click();
  assert.equal(cards().length,catalog.length);
  byId('adapter-list').querySelector('button.adapter-more').click();
  change('adapter-search',candidates.at(-1).entry.id,'input');
  assert(cards().some(card=>card.dataset.adapterProduct===candidates.at(-1).entry.id));
  cards()[0].querySelector('button').click();
  assert(ui.d.querySelector('.adapter-detail-dialog a[href^="https://"]'));
  assert.equal(ui.d.querySelector('.adapter-detail-dialog .adapter-role'),null);
  ui.d.querySelector('.adapter-detail-dialog button').click();
  change('adapter-search','','input');
  change('adapter-status-filter','ROADMAP');
  assert.equal(cards().length,planned.length-1);
  change('adapter-role-filter','JOURNAL');
  assert.equal(cards().length,0);
  byId('adapter-clear-filters').click();
  byId('language').click();
  assert.match(byId('adapter-list').textContent,/Under evaluation/);
 }finally{ui.dom.window.close();}
});

test('pending live tests filter selects only the affected role and route',async()=>{
 const role=(role,routeId,passed)=>({
  id:'POLARDB',role,status:'AVAILABLE',
  replicationReview:{buildStatus:passed?'VERIFIED':'UNVERIFIED',
    routes:{[routeId]:{reports:[],buildScopes:passed?[{status:'VERIFIED',missing:[],checks:[]}]:[]}}},
  replicationProfiles:[{routeId,mechanism:role==='SOURCE'?routeId:null,capabilities:['SNAPSHOT'],
    operations:[],requirements:[],verification:'SIMULATED'}]
 });
 const ui=setup([],'ADMIN',{capabilities:[role('SOURCE','TRANSACTION_LOG',false),role('SINK','TARGET_APPLY',true)]});
 try{
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  byId('adapters-nav').click();
  const change=(id,value)=>{
   byId(id).value=value;
   byId(id).dispatchEvent(new ui.w.Event('change',{bubbles:true}));
  };
  change('adapter-status-filter','BUILD_PENDING');
  assert.equal(byId('adapter-status-filter').selectedOptions[0].textContent,'当前构建待实测');
  const card=byId('adapter-list').querySelector('[data-adapter-product=POLARDB]');
  assert.equal(card.querySelectorAll('.adapter-role').length,1);
  assert.match(card.textContent,/PolarDB MySQL 主库/);
  assert.doesNotMatch(card.textContent,/TARGET_APPLY/);
  change('adapter-role-filter','SINK');
  assert.equal(byId('adapter-list').querySelector('[data-adapter-product=POLARDB]'),null);
  change('adapter-status-filter','ALL');
  assert.ok(byId('adapter-list').querySelector('[data-adapter-product=POLARDB]'));
 }finally{ui.w.close();}
});

test('capability filters use registered products and roles',async()=>{
 const ui=setup([],'ADMIN',{capabilities:[
  {id:'MYSQL',role:'SOURCE',status:'AVAILABLE'},
  {id:'MYSQL',role:'SINK',status:'VERIFIED'},
  {id:'KAFKA',role:'SOURCE',status:'VERIFIED'},
  {id:'HBASE',role:'SOURCE',status:'EXPERIMENTAL'},
  {id:'HBASE',role:'SINK',status:'PLANNED',registered:false},
  {id:'DORIS',role:'SINK',status:'PLANNED',providerProblem:'ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED'},
  {id:'CUSTOM',role:'SINK',status:'PLANNED',name:'Custom connector'}
 ]});
 try{
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  byId('adapters-nav').click();
  const products=()=>[...byId('adapter-list').querySelectorAll('article')].map(card=>card.dataset.adapterProduct);
  assert.deepEqual(products(),['MYSQL','KAFKA','HBASE','CUSTOM']);
  assert.equal(ui.d.querySelectorAll('[data-adapter-product=HBASE] .adapter-role').length,1);
  const change=(id,value,event='change')=>{
   byId(id).value=value;
   byId(id).dispatchEvent(new ui.w.Event(event,{bubbles:true}));
  };
  change('adapter-search','事件流平台','input');
  assert.deepEqual(products(),['KAFKA']);
  change('adapter-search','','input');
  change('adapter-status-filter','VERIFIED');
  change('adapter-role-filter','SOURCE');
  assert.deepEqual(products(),['KAFKA']);
  change('adapter-role-filter','SINK');
  assert.deepEqual(products(),['MYSQL']);
  byId('adapter-clear-filters').click();
  change('adapter-category-select','NOSQL');
  assert.deepEqual(products(),['HBASE']);
  ui.d.querySelector('[data-adapter-filter=GRAPH]').click();
  assert.match(byId('adapter-list').textContent,/没有符合筛选条件/);
  byId('adapter-clear-filters').click();
  assert.equal(ui.d.activeElement,byId('adapter-search'));
  assert.equal(byId('adapter-category-select').value,'ALL');
  assert.equal(byId('adapter-roadmap-guide').getAttribute('href'),'/operations/zh-CN/connector-roadmap');
  byId('language').click();
  assert.equal(byId('adapter-roadmap-guide').getAttribute('href'),'/operations/en/connector-roadmap');
  ui.d.querySelector('[data-adapter-product=CUSTOM] .adapter-details-button').click();
  const dialog=ui.d.querySelector('.adapter-detail-dialog');
  assert.ok(dialog.open);
  assert.equal(dialog.querySelector('.adapter-product-overview'),null);
  assert.match(dialog.textContent,/Custom connector/);
 }finally{ui.dom.window.close();}
});

test('task controls follow execution scope and the current task state',async()=>{
 const cases=[
  {desired:'RUNNING',workerState:'RUNNING',journal:'RUNNING',available:['CHECK','STOP','PAUSE']},
  {desired:'STOPPED',workerState:'STOPPED',journal:'RUNNING',available:['CHECK','START','PAUSE']},
  {desired:'PAUSED',workerState:'PAUSED',journal:'PAUSED',available:['CHECK','STOP','RESUME']},
  {desired:'RUNNING',workerState:'BACKOFF',journal:'RUNNING',available:['CHECK','START','STOP','PAUSE']},
  {desired:'RUNNING',workerState:'STOPPED',journal:'ERROR',available:['CHECK','STOP','PAUSE','RESUME'],ratis:true}
 ];
 for(const sample of cases){
  const task={id:'scope-check',formatVersion:1,revision:'revision',desired:sample.desired,workerState:sample.workerState,
   status:{run_state:sample.journal},statusAvailable:true,operations:[]};
  const ui=setup([task],'ADMIN',{authenticated:false,ratisTaskCommands:sample.ratis});
  try{
   await login(ui);
   const controls=()=>[...ui.d.querySelectorAll('#task-detail [data-task-action]')];
   assert.deepEqual(controls().filter(button=>!button.disabled).map(button=>button.dataset.taskAction),sample.available);
   assert.equal(controls().find(button=>button.dataset.taskAction==='PAUSE').textContent,sample.ratis?'暂停共享任务':'暂停任务');
   assert.equal(controls().find(button=>button.dataset.taskAction==='STOP').textContent,sample.ratis?'停止所属节点 Worker':'停止本机 Worker');
   ui.d.getElementById('language').click();
   assert.equal(controls().find(button=>button.dataset.taskAction==='PAUSE').textContent,sample.ratis?'Pause shared task':'Pause task');
  }finally{ui.dom.window.close();}
 }
});

test('viewer and operator accounts show their role and cannot create pipelines',async()=>{
  const task={id:'restricted',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',status:{run_state:'RUNNING',subscriptions:[{id:'pg',state:'PAUSED',acknowledged:0,errorGeneration:1}]},statusAvailable:true,operations:[]};
  for(const role of ['VIEWER','OPERATOR']){
    const ui=setup([task],role);try{
      await login(ui);assert.equal(ui.d.getElementById('new-task').disabled,true);assert.equal(ui.d.getElementById('import-task').disabled,true);assert.match(ui.d.getElementById('session-info').textContent,role==='VIEWER'?/只读查看/:/任务运维/);
      for(const button of ui.d.querySelectorAll('#task-detail .detail-actions button')){
        const unavailable=['START','RESUME'].includes(button.dataset.taskAction)||button.textContent==='配置和历史';
        assert.equal(button.disabled,role==='VIEWER'||unavailable);
      }
      assert.equal(ui.d.querySelector('.subscription-card button').disabled,role==='VIEWER');
      ui.d.getElementById('new-task').click();assert.equal(ui.d.getElementById('create-dialog').open,false);assert.equal(ui.calls.some(c=>c.path==='/api/tasks'&&c.method==='POST'),false);
      ui.d.getElementById('logout').click();assert.equal(ui.d.getElementById('session-info').textContent,'');assert.equal(ui.d.getElementById('login-dialog').open,true);
    }finally{ui.dom.window.close();}
  }
});

test('an old unauthorized response cannot clear a newer authenticated session',async()=>{
  const task={id:'session-race',revision:'revision',desired:'RUNNING',workerState:'RUNNING',status:{run_state:'RUNNING'},statusAvailable:true,operations:[]};const ui=setup([task]);try{
    await login(ui);let complete;const original=ui.w.fetch;ui.w.fetch=(path,options)=>path.endsWith('/actions')?new Promise(resolve=>{complete=resolve;}):original(path,options);
    ui.d.querySelector('.detail-actions button').click();assert.ok(complete);ui.d.getElementById('logout').click();await login(ui);assert.equal(ui.d.getElementById('login-dialog').open,false);
    complete({ok:false,status:401,json:async()=>({code:'UNAUTHORIZED'})});await flush();assert.equal(ui.d.getElementById('login-dialog').open,false);assert.equal(ui.d.getElementById('new-task').disabled,false);assert.match(ui.d.getElementById('session-info').textContent,/管理员/);
  }finally{ui.dom.window.close();}
});

test('operation history and creation attribution use escaped authenticated identity text',async()=>{
  const actor='<img src=x onerror=alert(1)>',task={id:'attribution',revision:'revision',createdBy:'migration-admin',createdRole:'ADMIN',desired:'STOPPED',workerState:'STOPPED',status:{},statusAvailable:true,operations:[{id:'operation',action:'CHECK',status:'SUCCEEDED',code:'OK',actorId:actor,actorRole:'OPERATOR'}]};const ui=setup([task]);try{
    await login(ui);assert.match(ui.d.getElementById('task-detail').textContent,/migration-admin/);assert.match(ui.d.querySelector('.history').textContent,/任务运维/);assert.ok(ui.d.querySelector('.history').textContent.includes(actor));assert.equal(ui.d.querySelectorAll('#task-detail img').length,0);
  }finally{ui.dom.window.close();}
});

async function openBoundWizard(ui, overrides={}){
 const versions={MYSQL:'8.2.0',POSTGRESQL:'17.12',ORACLE:'23.26.4.0.0',SQLSERVER:'14',...overrides};
 const products=['MYSQL','POSTGRESQL','ORACLE','SQLSERVER','GAUSS','OPENGAUSS','OCEANBASE','KINGBASE','DM',
  'GBASE_8A','GBASE_8C','GBASE_8S','DORIS','HIVE','CLICKHOUSE','RABBITMQ','KAFKA','REDIS_STREAMS',
  'PULSAR','NATS_JETSTREAM','ROCKETMQ','ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC','IBM_MQ'];
 const endpoints={
  MYSQL:'jdbc:mysql://mysql:3306',POSTGRESQL:'jdbc:postgresql://pg:5432/sales',
  ORACLE:'jdbc:oracle:thin:@//oracle:1521/FREEPDB1',SQLSERVER:'jdbc:sqlserver://sqlserver:1433;databaseName=sales',
  IBM_MQ:'ibmmq://broker:1414/QM1/APP.SVRCONN',KAFKA:'kafka://kafka:9092',REDIS_STREAMS:'redis://redis:6379/0',PULSAR:'pulsar://pulsar:6650',
  NATS_JETSTREAM:'nats://nats:4222',GBASE_8S:'jdbc:gbasedbt-sqli://localhost:9088/rivosync:GBASEDBTSERVER=demo;',
 };
 const rows=products.map(product=>({
  id:'fixture-'+product.toLowerCase(),name:product,product,revision:'fixture-revision',
  endpoint:endpoints[product]||'jdbc:fixture://host/sales',roles:{SOURCE:{expectedVersion:versions[product]},SINK:{}},
 }));
 const mysql=rows[0],oracle=rows[2];
 rows.push({...mysql,id:'fixture-mysql-group',roles:{SOURCE:{...mysql.roles.SOURCE,mysqlGroup:{additionalMembers:['mysql-b:3306']}}}},
  {...oracle,id:'fixture-oracle-cdb',endpoint:'jdbc:oracle:thin:@//oracle:1521/FREE'});
 const fetch=ui.w.fetch;
 ui.w.fetch=(path,options)=>path==='/api/connections?limit=50'
  ?Promise.resolve({ok:true,status:200,json:async()=>({connections:rows})}):fetch(path,options);
 ui.d.getElementById('new-task').click();await flush();
 const form=ui.d.getElementById('create-form');
 ui.d.getElementById('next-step').addEventListener('click',()=>{
  const picks=[...form.querySelectorAll('#wizard-source-connections select,#wizard-target-connection select,#wizard-journal-connection select,#extra-targets label > select:required')]
   .filter(field=>field.options[0]?.value===''&&field.options[1]&&field.value==='');
  for(const picker of picks){
   const root=picker.closest('#wizard-source-connections');
   const oracleRoot=root&&picker===root.querySelectorAll('select')[1];
   const group=root&&form.elements.sourceType.value==='MYSQL'&&form.elements.mysqlTopology.value==='GROUP_REPLICATION';
   picker.value=oracleRoot?'fixture-oracle-cdb':group?'fixture-mysql-group':picker.options[1].value;
   picker.dispatchEvent(new ui.w.Event('change'));
  }
 },true);
}

test('wizard validates, masks its plan, creates a stopped task and never auto-starts',async()=>{
  const ui=setup();try{
    await login(ui);await openBoundWizard(ui);
    ui.d.getElementById('next-step').click();assert.equal(ui.d.getElementById('step-0').classList.contains('hidden'),false);
    const form=ui.d.getElementById('create-form');
    for(const [name,value]of Object.entries({jobId:'sales',clusterId:'sales-source',sourceDatabase:'orders'}))form.elements[name].value=value;
    ui.d.getElementById('next-step').click();assert.equal(ui.d.getElementById('step-1').classList.contains('hidden'),false);
    for(const [name,value]of Object.entries({targetType:'POSTGRESQL',targetSchema:'orders'}))form.elements[name].value=value;
    ui.d.getElementById('next-step').click();
    const preview=ui.d.getElementById('plan-preview').textContent;
    assert.doesNotMatch(preview,/source-private|target-private/);assert.match(preview,/connectionBindings/);
    form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
    const sent=ui.calls.find(c=>c.path==='/api/v1/tasks'&&c.method==='POST');assert.ok(sent);
    assert.equal(JSON.parse(sent.body).config.source.password,undefined);
    assert.equal(JSON.parse(sent.body).config.targets[0].product,'POSTGRESQL');
    assert.equal(JSON.parse(sent.body).config.journal.namespace,'sync_log');
    assert.equal(ui.d.getElementById('create-dialog').open,false);assert.match(ui.d.getElementById('task-list').textContent,/sales/);
    assert.equal(ui.calls.filter(c=>c.path.endsWith('/actions')).length,0);
  }finally{ui.dom.window.close();}
});

test('Ratis wizard enables automatic failover only for replicated MySQL to PostgreSQL tasks',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  if(path.startsWith('/api/cluster/tasks'))return {ok:true,status:200,json:async()=>({tasks:[],next:null})};
  if(path.startsWith('/api/nodes'))return {ok:true,status:200,json:async()=>({nodes:[{id:'node-a',state:'HEALTHY'}]})};
  const response=await fallback(path,options);
  if(path!=='/api/session'||!response.ok)return response;
  const identity=await response.json();
  return {...response,json:async()=>({...identity,ratisTaskCommands:true})};
 };
 try{
  await login(ui);
  await openBoundWizard(ui);
  const form=ui.d.getElementById('create-form'), f=form.elements;
  ui.d.getElementById('create-auto-placement').checked=true;
  for(const [name,value] of Object.entries({jobId:'recoverable',clusterId:'source',sourceDatabase:'sales'}))f[name].value=value;
  ui.d.getElementById('next-step').click();
  f.targetType.value='POSTGRESQL';f.targetType.dispatchEvent(new ui.w.Event('change'));
  f.targetSchema.value='replica';
  assert.equal(f.automaticFailover.disabled,false);
  f.automaticFailover.checked=true;
  f.syncMode.value='SNAPSHOT_ONLY';f.syncMode.dispatchEvent(new ui.w.Event('change',{bubbles:true}));
  assert.equal(f.automaticFailover.disabled,true);
  assert.equal(f.automaticFailover.checked,false);
  f.syncMode.value='SNAPSHOT_AND_INCREMENTAL';f.syncMode.dispatchEvent(new ui.w.Event('change',{bubbles:true}));
  f.automaticFailover.checked=true;
  ui.d.getElementById('next-step').click();
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const submitted=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body);
  assert.equal(submitted.config.journal.mode,'LOCAL');
  assert.equal(submitted.config.journal.replicateLocalJournal,true);
  assert.equal(submitted.config.journal.automaticFailover,true);
 }finally{ui.dom.window.close();}
});

test('PostgreSQL wizard binds an explicit LSN to a dedicated slot, system and timeline',async()=>{
 const capabilities=[...additionalSources,{id:'REDIS_STREAMS',role:'SINK',status:'VERIFIED'}];
 const ui=setup([],'ADMIN',{authenticated:false,capabilities});
 try{
  await login(ui);await openBoundWizard(ui);
  const form=ui.d.getElementById('create-form'),fields=form.elements;
  fields.sourceType.value='POSTGRESQL';fields.sourceType.dispatchEvent(new ui.w.Event('change'));
  for(const [key,value] of Object.entries({jobId:'postgres-history',clusterId:'source',pgUrl:'jdbc:postgresql://source:5432/sales',
   pgDatabase:'sales',pgSchemas:'public',pgPublication:'history_pub',pgStartLsn:'0/16B6E40'}))fields[key].value=value;
  ui.d.getElementById('next-step').click();
  assert.equal(ui.d.getElementById('step-0').classList.contains('hidden'),false);
  assert.match(fields.pgStartLsn.validationMessage,/复制槽/);
  Object.assign(fields.pgStartSlot,{value:'history_slot'});fields.pgStartSystemId.value='7651417602809248499';fields.pgStartTimeline.value='1';
  ui.d.getElementById('next-step').click();
  fields.targetType.value='POSTGRESQL';fields.targetType.dispatchEvent(new ui.w.Event('change'));
  fields.targetSchema.value='replica';
  ui.d.getElementById('next-step').click();
  assert.equal(ui.d.getElementById('step-1').classList.contains('hidden'),false);
  fields.targetType.value='REDIS_STREAMS';fields.targetType.dispatchEvent(new ui.w.Event('change'));fields.targetSchema.value='history';
  ui.d.getElementById('next-step').click();
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const submitted=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body).config;
  assert.equal(submitted.source.postgresql.startLsn,'0/16B6E40');
  assert.equal(submitted.source.postgresql.startSlot,'history_slot');
  assert.equal(submitted.source.postgresql.startSystemId,'7651417602809248499');
  assert.equal(submitted.source.postgresql.startTimeline,'1');
  assert.equal(submitted.targets[0].syncMode,'INCREMENTAL_ONLY');
 }finally{ui.dom.window.close();}
});

test('V1 wizard maps two databases to independent targets and masks every credential',async()=>{
  const ui=setup();try{
    await login(ui);await openBoundWizard(ui);const form=ui.d.getElementById('create-form');assert.equal(form.elements.formatVersion,undefined);
    for(const [name,value]of Object.entries({jobId:'fanout',clusterId:'source',sourceDatabase:'sales, inventory'}))form.elements[name].value=value;
    ui.d.getElementById('next-step').click();for(const [name,value]of Object.entries({targetSchema:'sales_copy'}))form.elements[name].value=value;
    ui.d.querySelector('#first-extra-mappings input').value='inventory_copy';ui.d.getElementById('add-target').click();const card=ui.d.querySelector('#extra-targets .target-settings');
    assert.equal(card.querySelector('[data-field=metadataSchema]').value,'sync_meta');
    card.querySelectorAll('.mapping-fields input').forEach(input=>input.value=input.dataset.database+'_other');
    form.elements.journalMode.value='EXTERNAL';form.elements.journalMode.dispatchEvent(new ui.w.Event('change'));
    for(const [name,value]of Object.entries({journalUrl:'jdbc:postgresql://journal/db?password=embedded-private'}))form.elements[name].value=value;
    ui.d.getElementById('next-step').click();const preview=ui.d.getElementById('plan-preview').textContent;assert.doesNotMatch(preview,/source-private|gauss-private|pg-private|journal-private|embedded-private/);
    form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();const request=ui.calls.find(c=>c.path==='/api/v1/tasks'&&c.method==='POST');assert.ok(request);const config=JSON.parse(request.body).config;
    assert.equal(config.formatVersion,1);assert.equal(config.source.type,'MYSQL');assert.equal(config.source.expectedVersion,'8.2.0');assert.deepEqual(config.databases,['sales','inventory']);assert.deepEqual(config.targets[0].mappings,{sales:'sales_copy',inventory:'inventory_copy'});assert.deepEqual(config.targets[1].mappings,{sales:'sales_other',inventory:'inventory_other'});assert.equal(config.journal.mode,'EXTERNAL');assert.equal(config.journal.password,undefined);assert.equal(JSON.parse(request.body).bindings.journal.id,'fixture-postgresql');assert.equal(ui.calls.filter(c=>c.path.endsWith('/actions')).length,0);
  }finally{ui.dom.window.close();}
});

const additionalSources=[
  {id:'MYSQL',role:'SOURCE',status:'AVAILABLE'},
  {id:'POSTGRESQL',role:'SOURCE',status:'VERIFIED'},
  {id:'ORACLE',role:'SOURCE',status:'EXPERIMENTAL'},
  ...analyticalTargets
];

test('the wizard honors capabilities reported by the installed JDBC source and target',async()=>{
 const capabilities=[
  {id:'MYSQL',role:'SOURCE',status:'AVAILABLE'},
  {id:'POSTGRESQL',role:'SOURCE',status:'VERIFIED',
   sourceObjectScope:{level:'SCHEMA',explicitTables:false,wholeDatabase:false,endpointPrefix:'jdbc:postgresql://'},
   legacyWizardTargets:['POSTGRESQL'],jdbcCaptureWizard:{
   optionGroup:'postgresql',publication:true,exactPublicationScope:true,failoverSlot:false,
   secondaryIndexes:true,historicalStart:false
  }},
  {id:'POSTGRESQL',role:'SINK',status:'VERIFIED',jdbcConnector:{
   available:true,external:false,existingStructure:false,recovery:[],
   wizard:{baselineSources:['MYSQL'],hashShardSources:['MYSQL'],automaticFailoverSources:['MYSQL']}
  }}
 ];
 const ui=setup([],'ADMIN',{authenticated:false,capabilities});
 try{
  await login(ui);await openBoundWizard(ui);
  const fields=ui.d.getElementById('create-form').elements;
  const change=(field,value)=>{
   field.value=value;field.dispatchEvent(new ui.w.Event('change',{bubbles:true}));
  };
  change(fields.sourceType,'POSTGRESQL');
  assert.equal(fields.pgPublication.disabled,false);
  assert.equal(fields.pgSecondaryIndexes.disabled,false);
  assert.equal(fields.pgFailoverSlot.disabled,true);
  assert.equal(fields.pgStartLsn.disabled,true);
  assert.equal(fields.sourceScope.disabled,true);
  assert.equal(fields.targetType.querySelector('[value=MYSQL]').disabled,true);
  change(fields.sourceType,'MYSQL');
  change(fields.targetType,'POSTGRESQL');
  assert.equal(fields.businessStructurePolicy.disabled,true);
  assert.equal(fields.syncMode.querySelector('[value=INCREMENTAL_ONLY]').disabled,true);
  ui.d.querySelector('#primary-table-routes [data-i18n=addTableRoute]').click();
  assert.equal(ui.d.querySelector('#primary-table-routes [data-field=shardKey]').disabled,true);
 }finally{ui.dom.window.close();}
});

test('verified PostgreSQL source remains selectable and submits a masked failover-slot task',async()=>{
  const ui=setup([],'ADMIN',{authenticated:false,capabilities:additionalSources});
  try{
    await login(ui);ui.d.getElementById('adapters-nav').click();
    const badge=()=>ui.d.querySelector('[data-adapter-product=POSTGRESQL] .badge');
    assert.equal(badge().textContent,'已验证');assert.ok(badge().classList.contains('good'));
    ui.d.getElementById('language').click();assert.equal(badge().textContent,'Verified');
    ui.d.getElementById('language').click();ui.d.getElementById('tasks-nav').click();await openBoundWizard(ui);
    const form=ui.d.getElementById('create-form'),f=form.elements;
    assert.equal(f.sourceType.querySelector('[value=POSTGRESQL]').disabled,false);
    f.sourceType.value='POSTGRESQL';f.sourceType.dispatchEvent(new ui.w.Event('change'));
    assert.match(ui.d.getElementById('source-requirements').textContent,/17\.12 和 18\.7 已验证/);
    assert.equal(f.sourceHost.disabled,true);assert.equal(f.oracleRootUrl.disabled,true);
    assert.equal(f.targetType.querySelector('[value=GAUSS]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=MYSQL]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=CLICKHOUSE]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=KINGBASE]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=DM]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=OCEANBASE]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=GBASE_8C]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=REDIS_STREAMS]').disabled,false);
    f.targetType.value='POSTGRESQL';f.targetType.dispatchEvent(new ui.w.Event('change'));
    for(const [name,value] of Object.entries({jobId:'web-pg',clusterId:'shared-pg',pgUrl:'jdbc:postgresql://writer:5432/accounts',pgDatabase:'accounts',pgSchemas:'sales, billing',pgPublication:'sales_pub'}))f[name].value=value;
    f.pgFailoverSlot.checked=true;
    f.pgSecondaryIndexes.checked=true;
    ui.d.getElementById('next-step').click();f.targetSchema.value='sales_copy';
    ui.d.querySelector('#first-extra-mappings input').value='billing_copy';
    ui.d.getElementById('add-target').click();
    const card=ui.d.querySelector('#extra-targets .target-settings');
    assert.equal(card.querySelector('option[value=HIVE]').disabled,false);
    assert.equal(card.querySelector('option[value=DORIS]').disabled,false);
    const product=card.querySelector('[data-field=product]');
    assert.equal(card.querySelector('option[value=KAFKA]').disabled,false);
    product.value='KAFKA';product.dispatchEvent(new ui.w.Event('change'));
    card.querySelectorAll('.mapping-fields input').forEach(input=>input.value=input.dataset.database+'_extra');
    ui.d.getElementById('next-step').click();
    assert.doesNotMatch(ui.d.getElementById('plan-preview').textContent,/PRIVATE_PG/);
    form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
    const config=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body).config;
    assert.deepEqual(config.source,{type:'POSTGRESQL',clusterId:'shared-pg',database:'accounts',topology:'SINGLE',expectedVersion:'17.12',postgresql:{publication:'sales_pub',slotPrefix:'rivomesh',failoverSlot:true,captureSecondaryIndexes:true}});
    assert.deepEqual(config.databases,['sales','billing']);
    assert.equal(config.targets[1].product,'KAFKA');
    assert.deepEqual(config.targets.map(target=>target.mappings),[{sales:'sales_copy',billing:'billing_copy'},{sales:'sales_extra',billing:'billing_extra'}]);
    assert.equal(ui.calls.filter(call=>call.path.endsWith('/actions')).length,0);
  }finally{ui.dom.window.close();}
});

test('Oracle source wizard derives owner mappings and keeps root and PDB credentials separate',async()=>{
  const ui=setup([],'ADMIN',{authenticated:false,capabilities:additionalSources});
  try{
    await login(ui);await openBoundWizard(ui);
    const form=ui.d.getElementById('create-form'),f=form.elements;
    f.sourceType.value='ORACLE';f.sourceType.dispatchEvent(new ui.w.Event('change'));
    assert.equal(f.targetType.querySelector('[value=MYSQL]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=OCEANBASE]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=GAUSS]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=GBASE_8C]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=REDIS_STREAMS]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=CLICKHOUSE]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=DORIS]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=HIVE]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=KINGBASE]').disabled,false);
    assert.equal(f.targetType.querySelector('[value=DM]').disabled,false);

    assert.equal(f.oracleVirtualNumeric.disabled,false);assert.equal(f.oracleVirtualNumeric.checked,false);
    f.oracleVirtualNumeric.checked=true;
    for(const [name,value] of Object.entries({jobId:'web-oracle',clusterId:'ora',oraclePdb:'FREEPDB1',oracleRootUrl:'jdbc:oracle:thin:@//ora:1521/FREE',oraclePdbUrl:'jdbc:oracle:thin:@//ora:1521/FREEPDB1',oracleTables:'owner.TABLE'}))f[name].value=value;
    ui.d.getElementById('next-step').click();assert.equal(f.oracleTables.validity.customError,true);
    f.oracleTables.value='SALES.ORDERS\nSALES.ITEMS\nBILLING.INVOICE';
    ui.d.getElementById('next-step').click();
    f.targetType.value='DM';f.targetType.dispatchEvent(new ui.w.Event('change'));
    f.targetSchema.value='sales_copy';
    ui.d.querySelector('#primary-messaging [data-field=jdbcAcknowledgement]').checked=true;
    const mapping=ui.d.querySelector('#first-extra-mappings input');assert.equal(mapping.dataset.database,'BILLING');mapping.value='billing_copy';
    ui.d.getElementById('next-step').click();assert.doesNotMatch(ui.d.getElementById('plan-preview').textContent,/PRIVATE_ROOT|PRIVATE_PDB/);
    form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
    const config=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body).config;
    assert.deepEqual(config.source,{type:'ORACLE',clusterId:'ora',database:'FREEPDB1',topology:'SINGLE',expectedVersion:'23.26.4.0.0',oracle:{allowVirtualNumericColumns:true,tables:['SALES.ORDERS','SALES.ITEMS','BILLING.INVOICE']}});
    assert.equal(config.targets[0].product,'DM');
    assert.equal(config.targets[0].dm.acknowledgeTextConversions,true);
    assert.deepEqual(config.targets[0].mappings,{SALES:'sales_copy',BILLING:'billing_copy'});
  }finally{ui.dom.window.close();}
});

test('Oracle historical wizard copies a prepared cut and requires a changes-only message destination',async()=>{
 const preparedCut='position-chunk.'+'a'.repeat(64);
 const task={id:'oracle-draft',revision:'draft',formatVersion:1,workerState:'STOPPED',desired:'STOPPED',
  status:{},destinations:[],operations:[{action:'CHECK',status:'SUCCEEDED',result:{oracleStartCut:{scn:'9000001',preparedCut}}}]};
 const ui=setup([task],'ADMIN',{authenticated:false,capabilities:additionalSources}), byId=id=>ui.d.getElementById(id);
 try{
  await login(ui);
  const ready=byId('task-detail').querySelector('textarea[readonly]');
  assert.equal(ready?.value,preparedCut);
  assert.match(byId('task-detail').textContent,/SCN 9000001/);
  await openBoundWizard(ui);
  const form=byId('create-form'),f=form.elements;
  f.sourceType.value='ORACLE';f.sourceType.dispatchEvent(new ui.w.Event('change'));
  for(const [name,value] of Object.entries({jobId:'oracle-history',clusterId:'ora',oraclePdb:'FREEPDB1',
   oracleRootUrl:'jdbc:oracle:thin:@//ora:1521/FREE',oraclePdbUrl:'jdbc:oracle:thin:@//ora:1521/FREEPDB1',oracleTables:'SALES.ORDERS',oracleStartCut:'9000001'}))f[name].value=value;
  byId('next-step').click();
  assert.equal(f.oracleStartCut.validity.customError,true);
  f.oracleStartCut.value=ready.value;
  f.oracleStartScn.value='9000020';
  byId('next-step').click();
  f.targetType.value='POSTGRESQL';f.targetType.dispatchEvent(new ui.w.Event('change'));
  f.targetSchema.value='replica';
  byId('next-step').click();
  assert.equal(f.targetType.validity.customError,true);
  f.targetType.value='REDIS_STREAMS';f.targetType.dispatchEvent(new ui.w.Event('change'));
  f.targetSchema.value='events';
  byId('next-step').click();
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const submitted=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body).config;
  assert.equal(submitted.source.oracle.startCut,preparedCut);
  assert.equal(submitted.source.oracle.startScn,'9000020');
  assert.equal(submitted.targets[0].syncMode,'INCREMENTAL_ONLY');
 }finally{ui.dom.window.close();}
});

test('SQL Server wizard writes V1, schema mappings and native capture settings',async()=>{
  const capabilities=[...additionalSources,{id:'SQLSERVER',role:'SOURCE',status:'VERIFIED'},
    {id:'SQLSERVER',role:'SINK',status:'VERIFIED'}];
  const ui=setup([],'ADMIN',{authenticated:false,capabilities});
  try{
    await login(ui);await openBoundWizard(ui);
    const form=ui.d.getElementById('create-form'),f=form.elements;
    f.sourceType.value='SQLSERVER';f.sourceType.dispatchEvent(new ui.w.Event('change'));
    assert.equal(f.sqlServerTables.disabled,false);assert.equal(f.pgUrl.disabled,true);
    for(const [name,value] of Object.entries({jobId:'web-sql',clusterId:'sales_sqlserver',sqlServerDatabase:'sales',
      sqlServerUrl:'jdbc:sqlserver://source:1433;databaseName=sales;encrypt=true',sqlServerTables:'dbo.orders, billing.invoices'}))f[name].value=value;
    ui.d.getElementById('next-step').click();
    f.targetType.value='SQLSERVER';f.targetType.dispatchEvent(new ui.w.Event('change'));
    f.targetSchema.value='orders_copy';
    const mapping=ui.d.querySelector('#first-extra-mappings input');
    assert.equal(mapping.dataset.database,'billing');mapping.value='billing_copy';
    ui.d.getElementById('next-step').click();
    assert.doesNotMatch(ui.d.getElementById('plan-preview').textContent,/PRIVATE_SQL/);
    form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
    const config=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body).config;
    assert.equal(config.formatVersion,1);
    assert.equal(config.source.type,'SQLSERVER');
    assert.equal(config.source.expectedVersion,'14');
    assert.deepEqual(config.source.sqlserver,{
      tables:['dbo.orders','billing.invoices'],fenceTable:'dbo.rivomesh_cdc_fence'});
    assert.equal(config.targets[0].product,'SQLSERVER');
    assert.deepEqual(config.targets[0].mappings,{dbo:'orders_copy',billing:'billing_copy'});
  }finally{ui.dom.window.close();}
});

test('SQL Server historical LSN requires the source GUID and creates an incremental message task',async()=>{
 const capabilities=[...additionalSources,{id:'SQLSERVER',role:'SOURCE',status:'VERIFIED'},
  {id:'REDIS_STREAMS',role:'SINK',status:'VERIFIED'}];
 const ui=setup([],'ADMIN',{authenticated:false,capabilities});
 try{
  await login(ui);await openBoundWizard(ui);
  const form=ui.d.getElementById('create-form'),f=form.elements;
  f.sourceType.value='SQLSERVER';f.sourceType.dispatchEvent(new ui.w.Event('change'));
  const startLsn='0x000000F10000000A001B',startDatabaseGuid='12345678-1234-1234-1234-123456789abc';
  for(const [name,value] of Object.entries({jobId:'sql-history',clusterId:'sales_sqlserver',sqlServerDatabase:'sales',
   sqlServerUrl:'jdbc:sqlserver://source:1433;databaseName=sales;encrypt=true',
   sqlServerTables:'dbo.orders',sqlServerStartLsn:startLsn}))f[name].value=value;
  ui.d.getElementById('next-step').click();assert.equal(ui.d.getElementById('step-1').classList.contains('hidden'),true);
  f.sqlServerStartDatabaseGuid.value=startDatabaseGuid;ui.d.getElementById('next-step').click();
  f.targetType.value='REDIS_STREAMS';f.targetType.dispatchEvent(new ui.w.Event('change'));
  f.targetUrl.value='redis://redis:6379/0';f.targetSchema.value='sales_events';
  ui.d.querySelector('#primary-messaging [data-field=stream]').value='orders_history';
  ui.d.getElementById('next-step').click();assert.equal(ui.d.getElementById('step-2').classList.contains('hidden'),false);
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const config=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body).config;
  assert.equal(config.source.sqlserver.startLsn,startLsn);assert.equal(config.source.sqlserver.startDatabaseGuid,startDatabaseGuid);
  assert.equal(config.targets[0].syncMode,'INCREMENTAL_ONLY');
 }finally{ui.dom.window.close();}
});

test('wizard gates source by advertised role and status',async()=>{
  const capabilities=[additionalSources[0],{id:'POSTGRESQL',role:'SINK',status:'AVAILABLE'},{id:'ORACLE',role:'SOURCE',status:'PLANNED'}];
  const ui=setup([],'ADMIN',{authenticated:false,capabilities});
  try{
    await login(ui);ui.d.getElementById('new-task').click();const f=ui.d.getElementById('create-form').elements;
    assert.equal(f.sourceType.querySelector('[value=POSTGRESQL]').disabled,true);
    assert.equal(f.sourceType.querySelector('[value=ORACLE]').disabled,true);
    assert.equal(f.sourceHost.disabled,false);assert.equal(f.pgUrl.disabled,true);
  }finally{ui.dom.window.close();}
});

test('Kafka wizard saves a dedicated partitioned topic',async()=>{
  const ui=setup();try{
    await login(ui);await openBoundWizard(ui);const form=ui.d.getElementById('create-form');
    for(const [name,value]of Object.entries({jobId:'kafka-events',clusterId:'source',sourceDatabase:'sales'}))form.elements[name].value=value;
    ui.d.getElementById('next-step').click();form.elements.targetType.value='KAFKA';form.elements.targetType.dispatchEvent(new ui.w.Event('change'));form.elements.targetSchema.value='sales';const topic=ui.d.querySelector('#primary-messaging [data-field=topic]');topic.value='sales.events';assert.equal(topic.disabled,false);const partitions=ui.d.querySelector('#primary-messaging [data-field=kafkaPartitions]');assert.equal(partitions.required,false);partitions.value='4';ui.d.querySelector('#primary-messaging [data-field=routeByKey]').checked=true;const security=ui.d.querySelector('#primary-messaging [data-field=securityProtocol]');security.value='SASL_SSL';security.dispatchEvent(new ui.w.Event('change'));ui.d.querySelector('#primary-messaging [data-field=saslMechanism]').value='SCRAM-SHA-512';
    ui.d.getElementById('next-step').click();assert.doesNotMatch(ui.d.getElementById('plan-preview').textContent,/private-sasl-password/);form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();const config=JSON.parse(ui.calls.find(c=>c.path==='/api/v1/tasks'&&c.method==='POST').body).config;assert.equal(config.targets[0].product,'KAFKA');assert.equal(config.targets[0].syncMode,'INCREMENTAL_ONLY');assert.equal(config.targets[0].messaging.topic,'sales.events');assert.equal(config.targets[0].messaging.kafkaPartitions,4);assert.equal(config.targets[0].messaging.routeByKey,true);assert.equal(config.targets[0].messaging.securityProtocol,'SASL_SSL');assert.equal(config.targets[0].messaging.saslMechanism,'SCRAM-SHA-512');
  }finally{ui.dom.window.close();}
});

test('source snapshot preparation is distinct from destination confirmation',async()=>{
  const task={id:'loading',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',sourceCluster:'source',sourceDatabase:'sales',targetSchema:'copy',status:{run_state:'RUNNING',phase:'TARGET_SNAPSHOT',table_count:2,completed_tables:2,lastSequence:0,subscriptions:[{id:'copy',state:'RUNNING',acknowledged:0,errorGeneration:0}],snapshotAcknowledgments:{copy:1},tables:[{table:'sales.items',copiedRows:12,done:true}]},statusAvailable:true,operations:[]};
  const ui=setup([task]);try{await login(ui);assert.match(ui.d.getElementById('task-detail').textContent,/目标全量投递中/);assert.match(ui.d.querySelector('.subscription-card').textContent,/已确认源快照: 1 \/ 2/);assert.match(ui.d.querySelector('table').textContent,/源快照行数/);assert.match(ui.d.getElementById('task-detail').textContent,/消息确认不代表下游消费完成/);}finally{ui.dom.window.close();}
});

test('Pulsar wizard saves persistent topic, cluster and admin endpoint with product-scoped credentials',async()=>{
  const ui=setup();try{
    await login(ui);await openBoundWizard(ui);const form=ui.d.getElementById('create-form');
    for(const [name,value]of Object.entries({jobId:'pulsar-events',clusterId:'source',sourceDatabase:'sales'}))form.elements[name].value=value;
    ui.d.getElementById('next-step').click();form.elements.targetType.value='NATS_JETSTREAM';form.elements.targetType.dispatchEvent(new ui.w.Event('change'));form.elements.targetType.value='PULSAR';form.elements.targetType.dispatchEvent(new ui.w.Event('change'));
    const field=name=>ui.d.querySelector('#primary-messaging [data-field='+name+']');assert.equal(form.elements.targetUrl.value,'pulsar://127.0.0.1:6650');assert.equal(field('topic').value,'persistent://public/default/rivomesh_events');assert.equal(field('cluster').value,'standalone');assert.equal(field('securityProtocol').disabled,true);
    form.elements.targetSchema.value='sales_events';field('adminUrl').value='http://pulsar:8080';field('replicas').value='2';field('pulsarPartitions').value='2';ui.d.getElementById('next-step').click();assert.doesNotMatch(ui.d.getElementById('plan-preview').textContent,/private-pulsar-token|old-nats-token|old-password/);
    ui.d.getElementById('previous-step').click();field('adminUrl').value='https://user:private-admin@broker:8443/?token=private-query';ui.d.getElementById('next-step').click();assert.doesNotMatch(ui.d.getElementById('plan-preview').textContent,/private-admin|private-query/);ui.d.getElementById('previous-step').click();field('adminUrl').value='http://pulsar:8080';ui.d.getElementById('next-step').click();
    form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();const target=JSON.parse(ui.calls.find(c=>c.path==='/api/v1/tasks'&&c.method==='POST').body).config.targets[0];assert.equal(target.product,'PULSAR');assert.equal(target.messaging.adminUrl,'http://pulsar:8080');assert.equal(target.messaging.cluster,'standalone');assert.equal(target.messaging.token,undefined);assert.equal(target.messaging.replicas,2);assert.equal(target.messaging.pulsarPartitions,2);assert.equal('securityProtocol' in target.messaging,false);
  }finally{ui.dom.window.close();}
});

test('Redis wizard saves a durable stream without leaking hidden fields from another broker',async()=>{
  const ui=setup();try{
    await login(ui);await openBoundWizard(ui);const form=ui.d.getElementById('create-form');
    for(const [name,value]of Object.entries({jobId:'redis-events',clusterId:'source',sourceDatabase:'sales'}))form.elements[name].value=value;
    ui.d.getElementById('next-step').click();form.elements.targetType.value='NATS_JETSTREAM';form.elements.targetType.dispatchEvent(new ui.w.Event('change'));
    form.elements.targetType.value='REDIS_STREAMS';form.elements.targetType.dispatchEvent(new ui.w.Event('change'));
    assert.equal(form.elements.targetUrl.value,'redis://127.0.0.1:6379/0');assert.equal(form.elements.metadataSchema.disabled,true);
    form.elements.targetSchema.value='sales_events';ui.d.querySelector('#primary-messaging [data-field=stream]').value='sales:events';
    ui.d.getElementById('next-step').click();assert.doesNotMatch(ui.d.getElementById('plan-preview').textContent,/hidden-nats-secret|redis-secret/);form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
    const config=JSON.parse(ui.calls.find(c=>c.path==='/api/v1/tasks'&&c.method==='POST').body).config,target=config.targets[0];assert.equal(target.product,'REDIS_STREAMS');assert.equal(target.messaging.stream,'sales:events');assert.equal(target.password,undefined);assert.equal('token' in target.messaging,false);assert.equal('topic' in target.messaging,false);
  }finally{ui.dom.window.close();}
});

test('destination recovery carries its own generation while global source errors stay distinct',async()=>{
  const task={id:'fanout',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',sourceCluster:'source',sourceDatabase:'sales, inventory',targetSchema:'2 targets',targetType:'MULTIPLE',status:{run_state:'RUNNING',error_count:2,lastSequence:8,subscriptions:[{id:'gauss',state:'PAUSED',acknowledged:4,errorGeneration:9,errorCode:'SQL_23514'},{id:'pg',state:'RUNNING',acknowledged:8,errorGeneration:0}]},statusAvailable:true,problem:null,operations:[]};
  const ui=setup([task]);try{
    await login(ui);assert.match(ui.d.getElementById('task-list').textContent,/部分目标暂停/);const button=[...ui.d.querySelectorAll('.subscription-card button')].find(b=>b.textContent==='恢复此目标');button.click();ui.d.getElementById('task-confirm-apply').click();await flush();const request=ui.calls.find(c=>c.path.endsWith('/actions'));assert.deepEqual(JSON.parse(request.body),{action:'RESUME_TARGET',expectedRevision:'revision',errorCount:9,subscriptionId:'gauss'});
    const globalResume=[...ui.d.querySelectorAll('.detail-actions button')].find(b=>b.textContent==='修复后恢复');assert.equal(globalResume.disabled,true);
  }finally{ui.dom.window.close();}
});

test('the pipeline list retains live progress and opens a separate detail view',async()=>{
 const complete={id:'full-only',formatVersion:1,desired:'RUNNING',workerState:'SNAPSHOT_DONE',workerSlotOccupied:false,
  sourceType:'GAUSSDB',destinations:[{id:'gauss',product:'OPENGAUSS'}],
  statusAvailable:true,status:{run_state:'RUNNING',phase:'SNAPSHOT_DONE',table_count:8,snapshot_rows:'75216'},operations:[]};
 const streaming={id:'full-and-cdc',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',workerSlotOccupied:true,statusAvailable:true,
  status:{run_state:'RUNNING',phase:'TARGET_SNAPSHOT',table_count:4,completed_tables:4,snapshot_rows:'1000',
   snapshotAcknowledgments:{pg:1},snapshotAcknowledgedRows:{pg:'100'},subscriptions:[{id:'pg',syncMode:'SNAPSHOT_AND_INCREMENTAL'}]},operations:[]};
 const blocked={id:'blocked',formatVersion:1,desired:'RUNNING',workerState:'ERROR',workerSlotOccupied:false,statusAvailable:true,
  status:{run_state:'ERROR',phase:'STREAMING',error_code:'SQLSERVER_CDC_RETENTION_GAP'},operations:[]};
 const ui=setup([complete,streaming,blocked]);
 try{
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  const row=id=>ui.d.querySelector(`[data-task-id="${id}"]`);
  assert.equal(byId('task-list-page').classList.contains('hidden'),false);
  assert.equal(byId('task-detail-page').classList.contains('hidden'),true);
  assert.equal(byId('running-count').textContent,'1');
  assert.match(row(complete.id).textContent,/全量已完成.*8 张表 · 75,216 行.*Worker 槽位已释放/);
  assert.match(row(blocked.id).textContent,/源端已阻断.*保留起点已超过任务断点.*Worker 槽位已释放/);
  assert.equal(row(blocked.id).dataset.taskTone,'blocked');
  assert.equal(row(blocked.id).querySelector('.task-progress-track').classList.contains('flowing'),false);
  const logos=[...row(complete.id).querySelectorAll('.task-products img')];
  assert.equal(logos.length,2);
  assert(logos.every(image=>image.getAttribute('src').startsWith('/brand/connections/')&&image.alt===''));
  assert.equal(row(complete.id).querySelector('[data-task-endpoint=source]').textContent,'GaussDB');
  assert.equal(row(complete.id).querySelector('[data-task-endpoint=target]').textContent,'openGauss');
  const progress=row(streaming.id).querySelector('.task-progress-fill');
  assert.equal(progress.style.width,'25%');
  assert.match(row(streaming.id).textContent,/正在写入全量.*1 \/ 4 张表已确认.*目标已确认 100 行/);
  streaming.status.snapshotAcknowledgments.pg=2;
  await ui.w.RivomeshConfiguration.refresh();
  assert.equal(row(streaming.id).querySelector('.task-progress-fill'),progress);
  assert.equal(progress.style.width,'50%');
  streaming.status.phase='STREAMING';
  streaming.status.pending_transactions=3;
  await ui.w.RivomeshConfiguration.refresh();
  assert.match(row(streaming.id).textContent,/全量完成 · 增量同步中.*3 笔待应用/);
  row(complete.id).click();
  assert.equal(byId('task-list-page').classList.contains('hidden'),true);
  assert.equal(byId('task-detail-page').classList.contains('hidden'),false);
  assert.match(byId('task-detail').textContent,/full-only/);
  assert.equal(byId('task-detail').querySelectorAll('.task-detail-products img').length,2);
  assert.equal(byId('task-detail').querySelector('[data-task-action=START]').disabled,true);
  byId('task-list-back').click();
  assert.equal(byId('task-list-page').classList.contains('hidden'),false);
  assert.equal(ui.d.activeElement,row(complete.id));
 }finally{ui.dom.window.close();}
});

test('each task state has a stable presentation and keeps measured progress during an interruption',async()=>{
 const cases=[
  ['RUNNING','active'],['SNAPSHOT_DONE','complete'],['ERROR','blocked'],['START_BLOCKED','blocked'],['CRASH_LOOP','blocked'],
  ['PARTIAL_FAILURE','partial'],['RETRYING','retry'],['BACKOFF','retry'],['WAITING_SOURCE','waiting'],
  ['QUEUED','waiting'],['WORKER_CAPACITY_WAIT','waiting'],['READY','waiting'],['OWNER_COMMAND_PENDING','waiting'],
  ['PAUSED','held'],['EXECUTION_HELD','held'],['MAINTENANCE','held'],['STOPPED','idle'],['ARCHIVED','idle'],
  ['UNKNOWN','unknown'],['STALE','unknown'],['FUTURE_STATE','unknown']
 ];
 const tasks=cases.map(([id])=>({id,workerState:id==='WORKER_CAPACITY_WAIT'?'QUEUED':id,
  workerCapacity:id==='WORKER_CAPACITY_WAIT'?{available:0}:undefined,workerSlotOccupied:id==='RUNNING',
  desired:id==='ARCHIVED'?'ARCHIVED':'RUNNING',status:{phase:'TARGET_SNAPSHOT',table_count:2,snapshotAcknowledgments:{pg:1},
    subscriptions:[{id:'pg',syncMode:'SNAPSHOT_AND_INCREMENTAL'}]},operations:[]}));
 const ui=setup(tasks);
 try{
  await login(ui);
  assert.equal(ui.d.querySelector('[data-task-id=ARCHIVED]'),null);
  for(const [id,tone] of cases.filter(([id])=>id!=='ARCHIVED')){
   const row=ui.d.querySelector(`[data-task-id="${id}"]`);
   assert.equal(row.dataset.taskTone,tone,id);
   assert.ok(row.querySelector('.task-status-badge').textContent,id);
   assert.equal(row.querySelector('.task-progress-track').hidden,false,id);
  }
  const blocked=ui.d.querySelector('[data-task-id=ERROR]');
  assert.equal(blocked.querySelector('.task-progress-fill').style.width,'50%');
  for(const id of ['STOPPED','PAUSED','BACKOFF','ERROR','WORKER_CAPACITY_WAIT']){
   const row=ui.d.querySelector(`[data-task-id="${id}"]`);
   assert.match(row.textContent,/历史进度 · 全量写入.*1 \/ 2 张表已确认/);
   assert.ok(row.querySelector('.task-progress-track.retained.measured:not(.flowing)'));
  }
  const filter=ui.d.getElementById('task-filter');
  filter.elements.archive.value='ARCHIVED';
  filter.requestSubmit();await flush();
  const archived=ui.d.querySelector('[data-task-id=ARCHIVED]');
  assert.equal(archived.dataset.taskTone,'idle');
  assert.match(archived.textContent,/历史进度 · 全量写入.*1 \/ 2 张表已确认/);
  assert.ok(archived.querySelector('.task-progress-track.retained.measured:not(.flowing)'));
  ui.d.getElementById('clear-task-filter').click();await flush();
  ui.d.querySelector('[data-task-id=STOPPED]').click();
  const detailProgress=ui.d.querySelector('.task-detail-progress');
  assert.match(detailProgress.textContent,/历史进度 · 全量写入.*1 \/ 2 张表已确认/);
  assert.equal(detailProgress.querySelector('.task-progress-fill').style.width,'50%');
  const stopped=tasks.find(task=>task.id==='STOPPED');
  stopped.status={phase:'CATCHUP',table_count:2,snapshot_rows:'12345',pending_transactions:3,captured_sequence:'9007199254740993'};
  await ui.w.RivomeshConfiguration.refresh();
  assert.equal(ui.d.querySelector('.task-detail-progress'),detailProgress);
  assert.match(detailProgress.textContent,/历史进度 · 增量追平.*12,345 行.*3 笔待应用.*9,007,199,254,740,993/);
  assert.equal(detailProgress.querySelector('.task-progress-fill').style.width,'100%');
  stopped.status={};
  await ui.w.RivomeshConfiguration.refresh();
  assert.match(detailProgress.textContent,/同步已停止.*暂无进度记录/);
  assert.equal(detailProgress.querySelector('.task-progress-track').classList.contains('retained'),false);
  const symbol=blocked.querySelector('.task-status-symbol');
  await ui.w.RivomeshConfiguration.refresh();
  assert.equal(blocked.querySelector('.task-status-symbol'),symbol);
  const running=tasks[0];
  running.statusAvailable=false;
  running.observedAt='2026-11-30T12:00:00Z';
  await ui.w.RivomeshConfiguration.refresh();
  assert.equal(ui.d.querySelector('[data-task-id=RUNNING]').dataset.taskTone,'unknown');
 }finally{ui.dom.window.close();}
});

test('source retries keep the Worker alive and show historical progress until capture recovers',async()=>{
 const task={id:'test222',revision:'revision',formatVersion:1,sourceType:'GAUSSDB',desired:'RUNNING',
  workerState:'RUNNING',workerSlotOccupied:true,statusAvailable:true,operations:[],
  destinations:[{id:'pg',product:'POSTGRESQL'}],status:{run_state:'RUNNING',phase:'STREAMING',
   worker_error_stage:'SOURCE_CONNECT',worker_error_code:'SOURCE_CONNECTION_UNAVAILABLE',
   table_count:9,snapshot_rows:'119',lastSequence:396,pending_transactions:0,
   subscriptions:[{id:'pg',state:'RUNNING',syncMode:'SNAPSHOT_AND_INCREMENTAL',acknowledged:396}]}};
 const ui=setup([task],'ADMIN');
 try{
  await login(ui);
  const row=ui.d.querySelector('[data-task-id=test222]');
  assert.match(row.querySelector('.task-status-badge').textContent,/源端重试中/);
  assert.match(row.querySelector('.task-list-progress').textContent,/历史进度.*396/);
  assert.equal(ui.d.getElementById('attention-count').textContent,'1');
  assert.equal(ui.d.getElementById('running-count').textContent,'1');
  row.click();
  const detail=ui.d.getElementById('task-detail');
  assert.equal(detail.querySelector('[data-flow-source]').dataset.flowState,'flowRetries');
  assert.equal(detail.querySelector('[data-flow-journal]').dataset.flowState,'flowWaiting');
  assert.match(detail.querySelector('[data-task-status=flowCapture]').textContent,/源端重试中/);
  assert.equal(detail.querySelector('[data-task-action=START]').disabled,true);
  assert.equal(detail.querySelector('[data-task-action=RESUME]').disabled,true);

  delete task.status.worker_error_stage;
  delete task.status.worker_error_code;
  task.status.lastSequence=397;
  await ui.w.RivomeshConfiguration.refresh();
  assert.match(row.querySelector('.task-status-badge').textContent,/运行中/);
  assert.match(row.querySelector('.task-list-progress').textContent,/增量同步中/);
  assert.equal(detail.querySelector('[data-flow-source]').dataset.flowState,'flowMoving');
 }finally{ui.dom.window.close();}
});

test('retryable destination failures remain automatic and visible without a manual resume action',async()=>{
  const task={id:'retrying',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',status:{run_state:'RUNNING',lastSequence:4,subscriptions:[{id:'redis',state:'RUNNING',acknowledged:3,errorGeneration:0,errorCode:'TARGET_CONNECTION_RETRY'}]},statusAvailable:true,operations:[]};
  const ui=setup([task]);try{await login(ui);assert.match(ui.d.getElementById('task-list').textContent,/正在重试/);assert.equal(ui.d.getElementById('attention-count').textContent,'1');const card=ui.d.querySelector('.subscription-card');assert.match(card.textContent,/自动重试/);assert.equal(card.querySelectorAll('button').length,0);assert.equal(card.querySelectorAll('.error').length,0);}finally{ui.dom.window.close();}
});

test('destination cards show consumer resources and delivery guarantees as escaped text',async()=>{
  const task={id:'consumer-setup',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',destinations:[{id:'pulsar',product:'PULSAR',consistency:'AT_LEAST_ONCE_EVENTS',resource:'persistent://public/default/sales',mappings:{'<img src=x onerror=alert(1)>':'sales_events'}}],status:{run_state:'RUNNING',lastSequence:3,subscriptions:[{id:'pulsar',state:'RUNNING',acknowledged:3,errorGeneration:0,errorCode:null}]},statusAvailable:true,operations:[]};
  const ui=setup([task]);try{await login(ui);const card=ui.d.querySelector('.subscription-card');assert.match(card.textContent,/persistent:\/\/public\/default\/sales/);assert.match(card.textContent,/下游需去重并确认业务完成/);assert.match(card.textContent,/sales_events/);assert.equal(card.querySelectorAll('img,script').length,0);ui.d.getElementById('language').click();assert.match(ui.d.querySelector('.subscription-card').textContent,/Physical topic \/ stream/);}finally{ui.dom.window.close();}
});

test('RabbitMQ wizard opts in to a retained receipt stream with the management address',async()=>{
 const ui=setup();
 try{
  await login(ui);await openBoundWizard(ui);
  const form=ui.d.getElementById('create-form');
  for(const [name,value] of Object.entries({jobId:'rabbit-receipt',clusterId:'source',sourceDatabase:'sales'}))
   form.elements[name].value=value;
  ui.d.getElementById('next-step').click();
  form.elements.targetType.value='RABBITMQ';
  form.elements.targetType.dispatchEvent(new ui.w.Event('change'));
  form.elements.targetSchema.value='sales_events';
  const root=ui.d.getElementById('primary-messaging');
  const option=root.querySelector('[data-field=rabbitReceiptStream]');
  const admin=root.querySelector('[data-field=adminUrl]');
  assert.equal(option.checked,false);
  assert.equal(option.required,false);
  assert.equal(admin.disabled,true);
  option.checked=true;option.dispatchEvent(new ui.w.Event('change'));
  assert.equal(admin.disabled,false);
  assert.equal(admin.required,true);

  admin.value='https://rabbit.example:15671';
  const exchange=root.querySelector('[data-field=rabbitExchange]');
  assert.equal(exchange.disabled,false);
  assert.equal(exchange.required,false);
  exchange.value='sales.events';

  ui.d.getElementById('next-step').click();
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const target=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body).config.targets[0];
  assert.equal(target.messaging.rabbitReceiptStream,true);
  assert.equal(target.messaging.adminUrl,'https://rabbit.example:15671');
  assert.equal(target.messaging.rabbitExchange,'sales.events');
 }finally{ui.dom.window.close();}
});

test('RocketMQ wizard collects its broker and retention profile and excludes unsupported credentials',async()=>{
  const ui=setup();try{
    await login(ui);await openBoundWizard(ui);const form=ui.d.getElementById('create-form');
    for(const [name,value]of Object.entries({jobId:'rocket',clusterId:'source',sourceDatabase:'sales'}))form.elements[name].value=value;
    ui.d.getElementById('next-step').click();form.elements.targetType.value='ROCKETMQ';form.elements.targetType.dispatchEvent(new ui.w.Event('change'));form.elements.targetSchema.value='sales_events';const root=ui.d.getElementById('primary-messaging');
    root.querySelector('[data-field=cluster]').value='Business';root.querySelector('[data-field=broker]').value='broker-a';root.querySelector('[data-field=minimumRetentionHours]').value='87600';
    root.querySelector('[data-field=rocketmqQueues]').value='2';
    assert.equal(root.querySelector('[data-field=replicas]').max,'1');assert.match(root.textContent,/专用 Topic 前缀/);
    ui.d.getElementById('next-step').click();form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();const target=JSON.parse(ui.calls.find(c=>c.path==='/api/v1/tasks'&&c.method==='POST').body).config.targets[0];
    assert.equal(target.product,'ROCKETMQ');assert.equal(target.url,undefined);assert.equal(target.messaging.topic,'rivomesh_events');assert.equal(target.messaging.cluster,'Business');assert.equal(target.messaging.broker,'broker-a');assert.equal(target.messaging.minimumRetentionHours,87600);assert.equal(target.messaging.rocketmqQueues,2);assert.equal('token' in target.messaging,false);assert.equal('adminUrl' in target.messaging,false);
  }finally{ui.dom.window.close();}
});

test('RocketMQ wizard requires explicit trusted Controller endpoints for the two-copy profile',async()=>{
 const ui=setup();try{
  await login(ui);await openBoundWizard(ui);
  const form=ui.d.getElementById('create-form');
  for(const [name,value]of Object.entries({jobId:'rocket-ha',clusterId:'source',sourceDatabase:'sales'}))form.elements[name].value=value;
  ui.d.getElementById('next-step').click();form.elements.targetType.value='ROCKETMQ';
  form.elements.targetType.dispatchEvent(new ui.w.Event('change'));form.elements.targetSchema.value='sales_events';
  const root=ui.d.getElementById('primary-messaging'),trusted=root.querySelector('[data-field=rocketmqControllerEndpoints]'),
        copies=root.querySelector('[data-field=replicas]');
  assert.equal(trusted.required,false);assert.equal(copies.value,'1');
  trusted.value='http://controller-1:9877';
  ui.d.getElementById('next-step').click();
  assert.equal(ui.d.getElementById('step-2').classList.contains('hidden'),true);
  assert.match(trusted.validationMessage,/带端口/);
  trusted.value='rocketmq://controller-1:9877, rocketmq://controller-2:9877';
  trusted.dispatchEvent(new ui.w.Event('input'));
  assert.equal(copies.value,'2');assert.equal(copies.readOnly,true);
  ui.d.getElementById('next-step').click();
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const config=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body).config;
  assert.equal(config.targets[0].messaging.replicas,2);
  assert.deepEqual(config.targets[0].messaging.rocketmqControllerEndpoints,['rocketmq://controller-1:9877','rocketmq://controller-2:9877']);
 }finally{ui.dom.window.close();}
});

test('IBM MQ wizard keeps the topic and private receipt queue separate',async()=>{
  const ui=setup();try{
    await login(ui);await openBoundWizard(ui);
    const form=ui.d.getElementById('create-form');
    for(const [name,value] of Object.entries({jobId:'mq',clusterId:'source',sourceDatabase:'sales'}))form.elements[name].value=value;
    ui.d.getElementById('next-step').click();
    form.elements.targetType.value='IBM_MQ';
    form.elements.targetType.dispatchEvent(new ui.w.Event('change'));
    form.elements.targetSchema.value='events';
    const root=ui.d.getElementById('primary-messaging');
    root.querySelector('[data-field=stream]').value='RM.PROOF';
    const topic=root.querySelector('[data-field=ibmTopic]');
    assert.equal(topic.required,false);
    topic.value='orders/events';
    ui.d.getElementById('next-step').click();
    form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
    await flush();
    const target=JSON.parse(ui.calls.find(c=>c.path==='/api/v1/tasks'&&c.method==='POST').body).config.targets[0];
    assert.equal(target.messaging.stream,'RM.PROOF');
    assert.equal(target.messaging.topic,'orders/events');
  }finally{ui.dom.window.close();}
});

test('Artemis wizard selects a named multicast address and keeps broker authentication enabled',async()=>{
  const ui=setup();try{
    await login(ui);await openBoundWizard(ui);const form=ui.d.getElementById('create-form');for(const [name,value]of Object.entries({jobId:'artemis',clusterId:'source',sourceDatabase:'sales'}))form.elements[name].value=value;
    ui.d.getElementById('next-step').click();form.elements.targetType.value='ACTIVEMQ_ARTEMIS';form.elements.targetType.dispatchEvent(new ui.w.Event('change'));form.elements.targetSchema.value='sales_events';const root=ui.d.getElementById('primary-messaging');assert.equal(root.querySelector('[data-field=broker]').required,false);assert.equal(root.querySelector('[data-field=stream]').value,'rivomesh');assert.match(root.textContent,/非破坏性单队列/);const address=root.querySelector('[data-field=artemisMulticastAddress]');assert.equal(address.required,false);address.value='rivomesh.sales';
    ui.d.getElementById('next-step').click();assert.doesNotMatch(ui.d.getElementById('plan-preview').textContent,/private-artemis-password/);form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();const target=JSON.parse(ui.calls.find(c=>c.path==='/api/v1/tasks'&&c.method==='POST').body).config.targets[0];assert.equal(target.product,'ACTIVEMQ_ARTEMIS');assert.equal(target.messaging.stream,'rivomesh');assert.equal(target.messaging.replicas,1);assert.equal(target.messaging.artemisMulticastAddress,'rivomesh.sales');assert.equal('token' in target.messaging,false);assert.equal('topic' in target.messaging,false);assert.equal(target.password,undefined);
  }finally{ui.dom.window.close();}
});

test('task wizard labels receipt storage separately from the journal',async()=>{
  const ui=setup();
  try{
    await login(ui);
    ui.d.getElementById('new-task').click();
    const {elements}=ui.d.getElementById('create-form');
    const receipt=elements.metadataSchema.previousElementSibling;
    const journal=elements.journalNamespace.previousElementSibling;
    assert.equal(receipt.textContent,'回执 schema');
    assert.equal(journal.textContent,'日志命名空间');
    elements.targetType.value='MYSQL';
    elements.targetType.dispatchEvent(new ui.w.Event('change'));
    assert.equal(receipt.textContent,'回执数据库');
    ui.d.getElementById('language').click();
    assert.equal(receipt.textContent,'Receipt database');
    assert.equal(journal.textContent,'Journal namespace');
    elements.targetType.value='KAFKA';
    elements.targetType.dispatchEvent(new ui.w.Event('change'));
    assert.equal(elements.metadataSchema.parentElement.classList.contains('hidden'),true);
  }finally{ui.dom.window.close();}
});

test('wizard saves per-target uniqueness and restricts analytical target strategies',async()=>{
  const ui=setup();
  try{
    await login(ui);
    const byId=id=>ui.d.getElementById(id);
    await openBoundWizard(ui);
    const form=byId('create-form'),fields=form.elements;
    for(const [name,value] of Object.entries({jobId:'indexes',clusterId:'source',sourceDatabase:'sales'}))
      fields[name].value=value;
    byId('next-step').click();

    assert.equal(fields.targetSchema.closest('label').querySelector('[data-wizard-target-namespace]').textContent,'目标 Schema');
    assert.equal(byId('primary-map-source').textContent,'sales');
    assert.equal(fields.targetSchema.closest('.wizard-target-mappings').querySelector('h3').textContent,'同步映射');
    assert.equal(fields.uniquePolicy.closest('details').open,false);
    fields.targetSchema.value='sales_copy';
    fields.uniquePolicy.value='PRESERVE';
    byId('add-target').click();
    const extra=ui.d.querySelector('#extra-targets .target-settings');
    const field=name=>extra.querySelector('[data-field="'+name+'"]');
    field('uniquePolicy').value='PRESERVE';
    field('product').value='CLICKHOUSE';
    field('product').dispatchEvent(new ui.w.Event('change'));
    assert.equal(extra.querySelector('[data-wizard-target-namespace]').textContent,'目标数据库');
    assert.equal(extra.querySelector('.table-routes').classList.contains('hidden'),false);
    assert.equal(field('uniquePolicy').value,'DOWNGRADE_BUSINESS');
    assert.equal(field('uniquePolicy').querySelector('[value="PRESERVE"]').disabled,true);

    field('syncMode').value='SNAPSHOT_ONLY';
    extra.querySelector('.mapping-fields input').value='warehouse';
    byId('next-step').click();
    form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
    await flush();
    const request=ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST');
    assert.ok(request,byId('create-error').textContent);
    assert.deepEqual(JSON.parse(request.body).config.targets.map(target=>target.uniquePolicy),['PRESERVE','DOWNGRADE_BUSINESS']);
    assert.deepEqual(JSON.parse(request.body).config.targets.map(target=>target.syncMode),[undefined,'SNAPSHOT_ONLY']);
  }finally{ui.dom.window.close();}
});

for(const group of [false,true])test(`wizard submits a historical MySQL ${group?'Group Replication':'standalone'} GTID only with a changes-only message target`,async()=>{
  const ui=setup(),byId=id=>ui.d.getElementById(id);
  try{
    await login(ui);
    await openBoundWizard(ui,{MYSQL:'8.4'});
    const form=byId('create-form'),f=form.elements;
    const gtid='08b4aaf0-1577-438e-81a2-fdb025556223:1-52'+(group?',b34aaf00-1577-438e-81a2-fdb025556223:1:1000001':'');
    for(const [key,value] of Object.entries({jobId:'old-events',clusterId:'source',sourceDatabase:'sales',mysqlStartGtidSet:gtid}))f[key].value=value;
    if(group){
      const picker=byId('wizard-source-connections').querySelector('select');
      picker.value='fixture-mysql-group';picker.dispatchEvent(new ui.w.Event('change'));
      assert.equal(f.sourceHost.disabled,true);
      assert.equal(f.mysqlGroupNodes.disabled,false);
      assert.equal(byId('wizard-source-connections').classList.contains('hidden'),false);
      assert.ok(f.mysqlGroupNodes.closest('label').classList.contains('wizard-connection-hidden'));
    }
    byId('next-step').click();
    f.targetSchema.value='sales_events';
    byId('next-step').click();
    assert.equal(byId('step-2').classList.contains('hidden'),true);
    f.targetType.value='REDIS_STREAMS';
    f.targetType.dispatchEvent(new ui.w.Event('change'));
    f.targetSchema.value='sales_events';
    assert.equal(f.syncMode.value,'INCREMENTAL_ONLY');
    byId('next-step').click();
    assert.match(byId('plan-preview').textContent,/08b4aaf0/);
    form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
    await flush();
    const request=ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST');
    assert.ok(request,byId('create-error').textContent);
    const {config}=JSON.parse(request.body);
    assert.equal(config.mysqlStartGtidSet,gtid);
    assert.equal(config.targets[0].syncMode,'INCREMENTAL_ONLY');
    assert.equal(config.source.nodes,undefined);
    assert.equal(JSON.parse(request.body).bindings.source.id,group?'fixture-mysql-group':'fixture-mysql');
  }finally{ui.dom.window.close();}
});

test('wizard offers ClickHouse changes-only with the single-server profile',async()=>{
  const ui=setup(),byId=id=>ui.d.getElementById(id);
  try{
    await login(ui);
    byId('new-task').click();
    const f=byId('create-form').elements;
    f.targetType.value='CLICKHOUSE';
    f.targetType.dispatchEvent(new ui.w.Event('change'));
    const option=[...f.syncMode.options].find(item=>item.value==='INCREMENTAL_ONLY');
    assert.equal(f.syncMode.value,'SNAPSHOT_AND_INCREMENTAL');
    assert.equal(option.disabled,false);
    f.syncMode.value='INCREMENTAL_ONLY';
    f.syncMode.dispatchEvent(new ui.w.Event('change'));
    const keeper=byId('primary-messaging').querySelector('[data-field=keeperReplicas]');
    keeper.value='3';
    keeper.dispatchEvent(new ui.w.Event('change'));
    assert.equal(option.disabled,true);
    assert.equal(f.syncMode.value,'SNAPSHOT_AND_INCREMENTAL');
  }finally{ui.dom.window.close();}
});

test('the wizard discovers available analytical roles independently of each other',async()=>{
 const capabilities=[{id:'CLICKHOUSE',role:'SOURCE',status:'VERIFIED'},
  {id:'CLICKHOUSE',role:'SINK',status:'PLANNED',providerProblem:'ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED'},
  {id:'DORIS',role:'SINK',status:'VERIFIED'}];
 const ui=setup([],'ADMIN',{capabilities});
 try{
  await login(ui);
  ui.d.getElementById('new-task').click();
  const fields=ui.d.getElementById('create-form').elements;
  assert.ok(fields.sourceType.querySelector('[value=CLICKHOUSE]'));
  assert.equal(fields.targetType.querySelector('[value=CLICKHOUSE]'),null);
  assert.ok(fields.targetType.querySelector('[value=DORIS]'));
  fields.targetType.value='DORIS';
  fields.targetType.dispatchEvent(new ui.w.Event('change'));
  assert.equal(fields.syncMode.value,'SNAPSHOT_AND_INCREMENTAL');
  assert.ok(ui.d.querySelector('[data-field=dorisReplicas]'));
  assert.equal(ui.d.querySelector('[data-field=keeperReplicas]'),null);
 }finally{ui.dom.window.close();}
});

test('the wizard falls back when the default target provider is missing',async()=>{
 const ui=setup([],'ADMIN',{capabilities:[{id:'MYSQL',role:'SOURCE',status:'VERIFIED'},
  {id:'POSTGRESQL',role:'SINK',status:'PLANNED',providerProblem:'JDBC_TARGET_PROVIDER_NOT_INSTALLED'},
  ...analyticalTargets]});
 try{
  await login(ui);
  ui.d.getElementById('new-task').click();
  const target=ui.d.getElementById('create-form').elements.targetType;
  target.value='POSTGRESQL';
  target.dispatchEvent(new ui.w.Event('change'));
  assert.equal(target.querySelector('[value=POSTGRESQL]').disabled,true);
  assert.notEqual(target.value,'POSTGRESQL');
  assert.equal(target.selectedOptions[0]?.disabled,false);
 }finally{ui.dom.window.close();}
});

test('ClickHouse changes-only wizard accepts a prepared backup only with one explicit route',async()=>{
 const ui=setup(),get=id=>ui.d.getElementById(id);
 try{
  await login(ui);
  await openBoundWizard(ui);
  const form=get('create-form'),fields=form.elements;
  for(const [name,value] of Object.entries({jobId:'clickhouse-baseline',clusterId:'source',sourceDatabase:'sales'}))
   fields[name].value=value;
  get('next-step').click();
  const select=(input,value)=>{input.value=value;input.dispatchEvent(new ui.w.Event('change'));};
  select(fields.targetType,'CLICKHOUSE');
  fields.targetSchema.value='warehouse';

  const option=name=>get('primary-messaging').querySelector('[data-field='+name+']');
  const toggle=option('clickHouseUseBaseline'),database=option('clickHouseBaselineDatabase');
  assert.equal(toggle.disabled,true);
  select(fields.syncMode,'INCREMENTAL_ONLY');
  assert.equal(toggle.disabled,false);
  assert.equal(database.disabled,true);
  toggle.click();
  assert.equal(database.disabled,false);
  database.value='archive';
  option('clickHouseBaselineTable').value='orders_backup';
  get('next-step').click();
  assert.equal(get('step-2').classList.contains('hidden'),true);
  const routes=get('primary-table-routes');
  routes.querySelector('[data-field=explicitTablesOnly]').checked=true;
  routes.querySelector('[data-i18n=addTableRoute]').click();
  for(const [name,value] of Object.entries({sourceTable:'orders',targetNamespace:'warehouse',targetTable:'orders_live'}))
   routes.querySelector('[data-field='+name+']').value=value;
  get('next-step').click();
  assert.equal(get('step-2').classList.contains('hidden'),false);
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  const target=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body).config.targets[0];
  assert.deepEqual(target.clickhouse,{secondaryIndexes:'NONE',backupBaseline:{database:'archive',table:'orders_backup'}});
  assert.equal(target.explicitTablesOnly,true);
 }finally{ui.dom.window.close();}
});

for(const product of ['POSTGRESQL','SQLSERVER','GAUSS','KINGBASE','GBASE_8C','OCEANBASE','ORACLE'])test(`${product} table routing keeps physical names in a changes-only task`,async()=>{
  const ui=setup(),byId=id=>ui.d.getElementById(id);
  try{
    await login(ui);
    await openBoundWizard(ui);
    const form=byId('create-form'),f=form.elements;
    for(const [key,value] of Object.entries({jobId:'routes',clusterId:'source',sourceDatabase:'sales'}))
      f[key].value=value;
    byId('next-step').click();
    f.targetType.value=product;
    f.targetType.dispatchEvent(new ui.w.Event('change'));

    f.targetSchema.value='fallback_copy';
    assert.equal(f.syncMode.value,'SNAPSHOT_AND_INCREMENTAL');
    assert.equal(f.syncMode.querySelector('[value=INCREMENTAL_ONLY]').disabled,false);
    f.syncMode.value='INCREMENTAL_ONLY';
    f.syncMode.dispatchEvent(new ui.w.Event('change'));
    assert.equal(f.uniquePolicy.querySelector('[value=PRESERVE]').disabled,true);
    const baselineHint=f.syncMode.parentElement.querySelector('[data-baseline-hint]');
    assert.equal(baselineHint.hidden,false);
    if(product==='GAUSS')assert.match(baselineHint.textContent,/openGauss/);
    if(product==='OCEANBASE')assert.match(baselineHint.textContent,/OceanBase/);
    if(product==='ORACLE')assert.match(baselineHint.textContent,/Oracle/);
    const root=byId('primary-table-routes');
    root.open=true;
    root.querySelector('[data-field=explicitTablesOnly]').checked=true;
    byId('next-step').click();
    assert.equal(byId('step-2').classList.contains('hidden'),true);
    root.querySelector('[data-i18n=addTableRoute]').click();
    const row=root.querySelector('[data-table-route]');
    for(const [key,value] of Object.entries({sourceTable:'orders',targetNamespace:'archive',targetTable:'history'}))
      row.querySelector('[data-field='+key+']').value=value;
    byId('next-step').click();
    assert.match(byId('plan-preview').textContent,/history/);
    form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
    await flush();
    const request=ui.calls.find(c=>c.path==='/api/v1/tasks'&&c.method==='POST');
    assert.ok(request,byId('create-error').textContent);
    const [target]=JSON.parse(request.body).config.targets;
    assert.equal(target.product,product);
    assert.equal(target.syncMode,'INCREMENTAL_ONLY');
    assert.equal(target.explicitTablesOnly,true);
    assert.deepEqual(target.tableRoutes,[{sourceDatabase:'sales',sourceTable:'orders',
      targetNamespace:'archive',targetTable:'history'}]);
  }finally{ui.dom.window.close();}
});

test('GBase 8s table renaming uses the connected logged database',async()=>{
  const ui=setup(),byId=id=>ui.d.getElementById(id);
  try{
    await login(ui);
    await openBoundWizard(ui);
    const form=byId('create-form'),f=form.elements;
    for(const [name,value] of Object.entries({jobId:'gbase-route',clusterId:'source',sourceDatabase:'sales'}))
      f[name].value=value;
    byId('next-step').click();
    f.targetType.value='GBASE_8S';
    f.targetType.dispatchEvent(new ui.w.Event('change'));
    f.targetUrl.value='jdbc:gbasedbt-sqli://localhost:9088/rivosync:GBASEDBTSERVER=demo;';

    f.targetSchema.value='rivosync';
    const root=byId('primary-table-routes');
    root.querySelector('[data-i18n=addTableRoute]').click();
    const row=root.querySelector('[data-table-route]');
    assert.equal(row.querySelector('[data-field=targetNamespace]').disabled,true);
    row.querySelector('[data-field=sourceTable]').value='orders';
    row.querySelector('[data-field=targetTable]').value='order_history';
    byId('next-step').click();
    assert.match(byId('plan-preview').textContent,/order_history/);
    form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
    await flush();
    const request=ui.calls.find(c=>c.path==='/api/v1/tasks'&&c.method==='POST');
    assert.ok(request,byId('create-error').textContent);
    const [target]=JSON.parse(request.body).config.targets;
    assert.equal(target.metadataSchema,'rivosync');
    assert.deepEqual(target.tableRoutes,[{sourceDatabase:'sales',sourceTable:'orders',targetNamespace:'rivosync',targetTable:'order_history'}]);
  }finally{ui.dom.window.close();}
});

test('table routes can include PostgreSQL hash partitions across schemas',async()=>{
  const ui=setup(),byId=id=>ui.d.getElementById(id);
  try{
    await login(ui);
    await openBoundWizard(ui);
    const form=byId('create-form'),f=form.elements;
    for(const [name,value] of Object.entries({jobId:'shards',clusterId:'source',sourceDatabase:'sales'}))
      f[name].value=value;
    byId('next-step').click();
    f.targetType.value='POSTGRESQL';
    f.targetType.dispatchEvent(new ui.w.Event('change'));

    f.targetSchema.value='curated';
    const root=byId('primary-table-routes');
    root.querySelector('[data-i18n=addTableRoute]').click();
    const row=root.querySelector('[data-table-route]');
    for(const [key,value] of Object.entries({sourceTable:'orders',targetNamespace:'curated',
      targetTable:'history',shardKey:'id',shardCount:2,shardSchemas:'curated, archive, extra'}))
      row.querySelector('[data-field='+key+']').value=value;
    byId('next-step').click();
    assert.equal(byId('step-2').classList.contains('hidden'),true);
    row.querySelector('[data-field=shardSchemas]').value='curated, archive';
    byId('next-step').click();
    assert.match(byId('plan-preview').textContent,/shardCount/);
    form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
    await flush();
    const request=ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST');
    assert.ok(request,byId('create-error').textContent);
    const route=JSON.parse(request.body).config.targets[0].tableRoutes[0];
    assert.equal(route.shardKey,'id');
    assert.equal(route.shardCount,2);
    assert.deepEqual(route.shardSchemas,['curated','archive']);
  }finally{ui.dom.window.close();}
});

test('connection check shows planned ordinary indexes and plan-required results as text',async()=>{
  const task={id:'index-preview',formatVersion:1,desired:'STOPPED',workerState:'STOPPED',status:{},
    operations:[{id:'check-indexes',action:'CHECK',status:'SUCCEEDED',result:{indexPlans:[
      {target:'pg',table:'sales.orders',sourceIndex:'<img src=x>',action:'DOWNGRADE_UNIQUE',unique:false},
      {target:'gauss',table:'sales.orders',sourceIndex:'unique_global',action:'REQUIRES_PLAN',unique:true}
    ],indexPlansTruncated:true}}]};
  const ui=setup([task]);
  try{
    await login(ui);
    const preview=[...ui.d.querySelectorAll('details')].find(node=>node.querySelector('summary')?.textContent==='预检索引转换');
    assert.match(preview.textContent,/<img src=x> · 转成普通索引/);
    assert.match(preview.textContent,/unique_global · 需要人工处理/);
    assert.match(preview.textContent,/结果已截断/);
    assert.equal(preview.querySelector('img'),null);
  }finally{ui.dom.window.close();}
});

test('connection check distinguishes observed GaussDB indexes from qualification gates in both languages',async()=>{
 const existing=[{name:'<img src=x>',kind:'GLOBAL_SECONDARY',unique:true,valid:false,ready:false},
  ...Array.from({length:8},(_,i)=>({name:'observed_extra_'+i,kind:'ORDINARY',unique:false,valid:true,ready:true}))];
 const table={schema:'archive',table:'orders',catalogState:'HASH_COLUMNS_OBSERVED',distributionColumns:['region','tenant'],
  identityCoverage:'HASH_COLUMNS_MISSING_FROM_KEY',updateAssessment:'DISTRIBUTION_KEY_ASSIGNMENT_REQUIRES_NATIVE_PLAN',
  schemaDdl:'GRANTS_MISSING',tableDml:'ROW_SECURITY_UNCONFIRMED',
  existing,proposed:[],indexesTruncated:true};
 const entry={targetId:'distributed-copy',state:'CATALOG_OBSERVED',writeGate:'GAUSSDB_TARGET_WRITE_UNQUALIFIED',
  recovery:'NATIVE_RECOVERY_UNQUALIFIED',review:{managementSchema:'sync_meta',managementDdl:'GRANTS_OBSERVED',
   receiptDml:'DISTRIBUTED_RECEIPT_LAYOUT_UNQUALIFIED',tables:[table],truncated:false}};
 const limited={targetId:'partial-copy',state:'CATALOG_OBSERVED',writeGate:entry.writeGate,recovery:entry.recovery,
  review:{tables:[{...table,table:'customer',existing:[],indexesTruncated:false}],truncated:true}};
 const task={id:'distributed-check',formatVersion:1,desired:'STOPPED',workerState:'STOPPED',status:{},
  operations:[{id:'native-catalog',action:'CHECK',status:'SUCCEEDED',result:{gaussDistributionReview:[entry,limited]}}]};
 const ui=setup([task]);
 try{
  await login(ui);
  const review=()=>ui.d.querySelector('.history .gauss-distribution-review');
  assert.equal(review().open,true);
  assert.match(review().querySelector('summary').textContent,/分布式 GaussDB 目标目录/);
  assert.match(review().textContent,/distributed-copy · 已读取目标目录/);
  assert.match(review().textContent,/生产写入 · 待实库验收，写入未开放/);
  assert.match(review().textContent,/故障恢复 · 待实库验收/);
  assert.match(review().textContent,/管理 Schema · sync_meta/);
  assert.match(review().textContent,/管理 Schema 建表权限 · 已观察到所需授权/);
  assert.match(review().textContent,/回执读写权限 · 分布式回执布局待实库验收/);
  assert.match(review().textContent,/archive.orders · 已观察到哈希分布/);
  assert.match(review().textContent,/分布列 · region, tenant/);
  assert.match(review().textContent,/行标识缺少部分哈希分布列/);
  assert.match(review().textContent,/目标 Schema 建表权限 · 目录显示缺少所需授权/);
  assert.match(review().textContent,/目标表读写权限 · 行级安全策略的影响未确认/);
  assert.match(review().textContent,/已观察到的索引 · 9/);
  assert.match(review().textContent,/<img src=x> · 全局二级索引 · 唯一 · 无效 · 未就绪/);
  assert.match(review().textContent,/结果已截断/);
  assert.match(review().textContent,/partial-copy · 已读取目标目录.*archive.customer/);
  assert.equal(review().querySelectorAll('li').length,8);
  assert.equal(review().querySelector('img'),null);
  assert.doesNotMatch(review().textContent,/observed_extra_7/);
  ui.d.getElementById('language').click();
  assert.match(review().querySelector('summary').textContent,/Distributed GaussDB target catalog/);
  assert.match(review().textContent,/Production writes · Writes disabled pending native qualification/);
  assert.match(review().textContent,/Failure recovery · Native qualification pending/);
  assert.match(review().textContent,/Receipt read and write privileges · Distributed receipt layout pending native qualification/);
  assert.match(review().textContent,/Target table read and write privileges · Row security effects unconfirmed/);
  assert.match(review().textContent,/Updates that assign a distribution key need a native plan/);
  assert.match(review().textContent,/Global secondary index · Unique · Invalid · Not ready/);
 }finally{ui.dom.window.close();}
});

test('message wizard exposes its delivery contract and masks tokens',async()=>{
  const ui=setup();try{
    await login(ui);await openBoundWizard(ui);const form=ui.d.getElementById('create-form');
    for(const [name,value]of Object.entries({jobId:'events',clusterId:'source',sourceDatabase:'sales'}))form.elements[name].value=value;
    ui.d.getElementById('next-step').click();form.elements.targetType.value='NATS_JETSTREAM';form.elements.targetType.dispatchEvent(new ui.w.Event('change'));form.elements.targetSchema.value='sales_events';
    assert.equal(form.elements.metadataSchema.disabled,true);assert.match(ui.d.getElementById('primary-messaging').textContent,/至少一次/);
    ui.d.querySelector('#primary-messaging [data-field=stream]').value='SALES';
    ui.d.getElementById('add-target').click();const card=ui.d.querySelector('#extra-targets .target-settings'),product=card.querySelector('[data-field=product]');product.value='RABBITMQ';product.dispatchEvent(new ui.w.Event('change'));
    card.querySelector('.mapping-fields input').value='rabbit_sales';
    ui.d.getElementById('next-step').click();assert.equal(ui.d.getElementById('step-2').classList.contains('hidden'),false);assert.doesNotMatch(ui.d.getElementById('plan-preview').textContent,/private-nats-token/);
    form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();const config=JSON.parse(ui.calls.find(c=>c.path==='/api/v1/tasks'&&c.method==='POST').body).config;
    assert.equal(config.targets[0].product,'NATS_JETSTREAM');assert.equal(config.targets[0].messaging.token,undefined);assert.equal(config.targets[0].messaging.stream,'SALES');assert.equal(config.targets[1].product,'RABBITMQ');assert.equal(config.targets[1].messaging.queueType,'quorum');
  }finally{ui.dom.window.close();}
});

test('resume carries the precise error generation and untrusted names remain text',async()=>{
  const task={id:'safe',revision:'current-revision',desired:'PAUSED',workerState:'PAUSED',sourceCluster:'source',sourceDatabase:'<img src=x onerror=alert(1)>',targetSchema:'target',status:{run_state:'PAUSED',error_count:7,phase:'STREAMING',tables:[{table:'<script>bad()</script>',copiedRows:10,done:true}]},statusAvailable:true,problem:null,operations:[]};
  const ui=setup([task]);try{
    await login(ui);assert.equal(ui.d.querySelectorAll('#task-list img, #task-detail script').length,0);
    const resume=[...ui.d.querySelectorAll('.detail-actions button')].find(b=>b.textContent==='修复后恢复');assert.ok(resume);resume.click();ui.d.getElementById('task-confirm-apply').click();await flush();
    const request=ui.calls.find(c=>c.path.endsWith('/actions'));
    assert.deepEqual(JSON.parse(request.body),{action:'RESUME',expectedRevision:'current-revision',errorCount:7});
    assert.match(request.headers['X-Request-ID'],/^ui_[a-f0-9]{32}$/);
  }finally{ui.dom.window.close();}
});


test('ClickHouse wizard exposes versioned visibility and keeps broker fields disabled',async()=>{
  const ui=setup();try{
    await login(ui);await openBoundWizard(ui);const form=ui.d.getElementById('create-form');for(const [name,value]of Object.entries({jobId:'analytics',clusterId:'source',sourceDatabase:'sales'}))form.elements[name].value=value;
    ui.d.getElementById('next-step').click();form.elements.targetType.value='CLICKHOUSE';form.elements.targetType.dispatchEvent(new ui.w.Event('change'));form.elements.targetSchema.value='sales_copy';const root=ui.d.getElementById('primary-messaging');assert.equal(form.elements.targetUrl.value,'http://127.0.0.1:8123');assert.equal(form.elements.metadataSchema.disabled,false);assert.equal(root.querySelector('[data-field=stream]').disabled,true);assert.equal(root.querySelector('[data-field=replicas]').parentElement.classList.contains('hidden'),true);assert.match(root.querySelector('p').textContent,/版本化/);assert.match(root.querySelector('p').textContent,/分批可见/);const replicas=root.querySelector('[data-field=keeperReplicas]');assert.equal(replicas.disabled,false);assert.equal(replicas.value,'0');replicas.value='3';
    ui.d.getElementById('next-step').click();assert.doesNotMatch(ui.d.getElementById('plan-preview').textContent,/private-clickhouse-password/);form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();const target=JSON.parse(ui.calls.find(c=>c.path==='/api/v1/tasks'&&c.method==='POST').body).config.targets[0];assert.equal(target.product,'CLICKHOUSE');assert.equal(target.clickhouse.secondaryIndexes,'DATA_SKIPPING');assert.equal(target.clickhouse.keeperReplicas,3);assert.equal('messaging' in target,false);assert.equal(target.password,undefined);
  }finally{ui.dom.window.close();}
});


test('operation results expose index decisions as safe text',async()=>{
  const task={id:'index-plan',revision:'r1',desired:'STOPPED',workerState:'STOPPED',sourceCluster:'source',sourceDatabase:'sales',targetSchema:'copy',status:{},operations:[{action:'CHECK',status:'SUCCEEDED',code:'OK',result:{clickhouseIndexPlans:[{table:'<img src=x onerror=bad()>',plan:{decisions:[{action:'REQUIRES_PLAN',reason:'EXPRESSION_PREFIX_OR_METHOD_UNSUPPORTED'}]}}],password:'private-should-be-masked'}}]};
  const ui=setup([task]);try{await login(ui);assert.match(ui.d.querySelector('.history').textContent,/检查结果与操作详情/);assert.match(ui.d.querySelector('.history pre').textContent,/REQUIRES_PLAN/);assert.equal(ui.d.querySelector('.history img'),null);assert.doesNotMatch(ui.d.querySelector('.history pre').textContent,/private-should-be-masked/);}finally{ui.dom.window.close();}
});

test('the wizard verifies installed native pairs before saving and never submits a refused plan',async()=>{
 const ui=setup([],'ADMIN',{capabilities:['SOURCE','SINK'].map(role=>({
  id:'MYSQL',role,status:'AVAILABLE',note:'',nativeFidelityTargets:['MYSQL']
 }))}),fallback=ui.w.fetch;
 const reference={version:1,digest:'e'.repeat(64)};
 let admitted=false,requests=0;
 ui.w.fetch=(path,options)=>{
  if(path!=='/api/tasks/preview-mapping')return fallback(path,options);
  requests++;
  assert.equal(JSON.parse(options.body).config.fidelityPlan,undefined);
  return Promise.resolve({ok:true,status:200,json:async()=>({nodeId:'local-1',observedAt:'2026-12-30T00:00:00Z',
   projectionPreview:{tables:[],fidelity:{origin:'CREATE',policy:'AUTO',pinned:false,admitted,
    reference:admitted?reference:undefined}}})});
 };
 try{
  await login(ui);await openBoundWizard(ui);
  const form=ui.d.getElementById('create-form'),fields=form.elements;
  for(const [name,value] of Object.entries({jobId:'strict',clusterId:'native',sourceDatabase:'sales'}))
   fields[name].value=value;
  ui.d.getElementById('next-step').click();
  fields.targetType.value='MYSQL';fields.targetType.dispatchEvent(new ui.w.Event('change'));
  fields.targetSchema.value='copy';
  ui.d.getElementById('next-step').click();
  const save=async()=>{form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();};
  const submitted=()=>ui.calls.filter(c=>c.path==='/api/v1/tasks'&&c.method==='POST');
  await save();
  assert.equal(requests,1);
  assert.equal(submitted().length,0);
  admitted=true;await save();
  assert.equal(requests,2);
  assert.equal(submitted().length,1);
  assert.deepEqual(JSON.parse(submitted()[0].body).config.fidelityPlan,reference);
 }finally{ui.dom.window.close();}
});

test('the wizard previews actual column mappings without creating a task',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 let input;
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/tasks/preview-mapping')return fallback(path,options);
  input=JSON.parse(options.body);
  return{ok:true,status:200,json:async()=>({nodeId:'local-1',observedAt:'2026-11-27T10:00:00Z',
   projectionPreview:{fidelity:{origin:'CREATE',pinned:false,policy:'AUTO',admitted:true,reference:{version:1,digest:'a'.repeat(64)}},tables:[{target:'target-1',sourceDatabase:'sales',sourceTable:'<img src=x>',targetNamespace:'copy',
    targetTable:'orders',columns:[{source:'id',sourceType:'integer',target:'id',targetType:'BIGINT',status:'PLANNED'}]}],truncated:false,
    gaussIndexReview:{entries:[{targetId:'gauss',targetProduct:'GAUSSDB',targetSchema:'archive',targetTable:'orders',
      sourceDatabase:'sales',sourceTable:'<img src=x>',sourceIndex:'email',action:'DOWNGRADE_UNIQUE'}]}}})};
 };
 try{
  await login(ui);await openBoundWizard(ui);
  const fields=ui.d.getElementById('create-form').elements;
  for(const [name,value] of Object.entries({jobId:'projection-only',clusterId:'native',sourceDatabase:'sales'}))
   fields[name].value=value;
  ui.d.getElementById('next-step').click();
  fields.targetType.value='POSTGRESQL';fields.targetType.dispatchEvent(new ui.w.Event('change'));
  fields.targetSchema.value='copy';
  ui.d.getElementById('next-step').click();
  ui.d.getElementById('preview-wizard-projection').click();await flush();
  assert.equal(input.config.pipelineId,'projection-only');
  const plan=ui.d.getElementById('wizard-projection');
  assert.match(plan.textContent,/sales\.<img src=x> → copy\.orders/);
  assert.match(plan.textContent,/integeridBIGINT/);
  assert.match(plan.textContent,/sales\.<img src=x> → archive\.orders · email · 转成普通索引/);
  assert.match(plan.textContent,/分布式 GaussDB 的索引结果基于源目录/);
  assert.match(plan.textContent,/保存时将固定/);
  assert.equal(ui.w.testTaskCreation().body.config.fidelityPlan.digest,'a'.repeat(64));
  fields.targetSchema.value='other';
  assert.throws(()=>ui.w.testTaskCreation(),/重新预检/);
  ui.d.getElementById('previous-step').click();
  assert.equal(ui.w.testTaskCreation().body.config.fidelityPlan,undefined);
  assert.equal(plan.querySelector('img'),null);
  assert.equal(ui.calls.some(call=>call.path==='/api/v1/tasks'&&call.method==='POST'),false);
 }finally{ui.dom.window.close();}
});


test('Classic wizard requires broker/admin URL and assembles a precreated Virtual Topic target',async()=>{
 const ui=setup();try{await login(ui);await openBoundWizard(ui);const form=ui.d.getElementById('create-form');for(const[name,value]of Object.entries({jobId:'classic-copy',clusterId:'source',sourceDatabase:'sales'}))form.elements[name].value=value;ui.d.getElementById('next-step').click();form.elements.targetType.value='ACTIVEMQ_CLASSIC';form.elements.targetType.dispatchEvent(new ui.w.Event('change'));form.elements.targetSchema.value='sales';const root=ui.d.getElementById('primary-messaging');assert.equal(form.elements.targetUrl.value,'activemq://127.0.0.1:61616');assert.match(root.querySelector('p').textContent,/EVENT/);assert.equal(root.querySelector('[data-field=broker]').required,true);assert.equal(root.querySelector('[data-field=adminUrl]').disabled,false);assert.equal(root.querySelector('[data-field=stream]').disabled,false);assert.equal(root.querySelector('[data-field=replicas]').max,'1');const virtualTopic=root.querySelector('[data-field=classicVirtualTopic]');assert.equal(virtualTopic.required,false);virtualTopic.value='VirtualTopic.sales';ui.d.getElementById('next-step').click();assert.doesNotMatch(ui.d.getElementById('plan-preview').textContent,/private-classic/);form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();const target=JSON.parse(ui.calls.find(c=>c.path==='/api/v1/tasks'&&c.method==='POST').body).config.targets[0];assert.equal(target.messaging.broker,'rivomesh-core');assert.equal(target.messaging.stream,'rivomesh');assert.equal(target.messaging.classicVirtualTopic,'VirtualTopic.sales');assert.equal(target.messaging.adminUrl,'http://127.0.0.1:8161/api/jolokia/');}finally{ui.dom.window.close();}
});


function setupConfiguration(role='ADMIN'){
 const task={id:'editable',revision:'revision-original',formatVersion:1,desired:'STOPPED',workerState:'STOPPED',sourceCluster:'source',sourceDatabase:'sales',targetSchema:'copy',status:{},operations:[]},ui=setup([task],role),baseFetch=ui.w.fetch;
 const document={jobId:'editable',source:{username:'reader',password:{$rivomeshSecret:'opaque-source'}},target:{type:'POSTGRESQL',username:'writer',password:{$rivomeshSecret:'opaque-target'},url:{$rivomeshSecret:'opaque-url'}},chunkSize:1000};
 const control={migration:false,failSave:false,queueSave:false,deferPreview:null,deferRead:null,restoreCalls:0};
 ui.w.fetch=async(path,options={})=>{
  if(!path.startsWith('/api/tasks/editable/configuration'))return baseFetch(path,options);ui.calls.push({path,...options});let data;
  if(path.endsWith('/restore/validate'))data={migrationRequired:false,changedPaths:['/source/password']};
  else if(path.endsWith('/restore')){control.restoreCalls++;task.revision='restored-revision';data=task;}
  else if(path.includes('/history'))data={versions:[{version:'old-version',reference:'signed-reference',action:'CREATE',createdAt:'2026-11-15T00:00:00Z',actorId:'<img src=x onerror=bad()>'}]};
  else if(path.endsWith('/validate')){if(control.deferPreview)return control.deferPreview();data={migrationRequired:control.migration,changedPaths:['/chunkSize','/source/password']};}
  else if(options.method==='PUT'){
   if(control.failSave){control.failSave=false;throw new Error('Lost response');}
   if(control.queueSave)return{ok:true,status:202,json:async()=>({requestId:options.headers['X-Request-ID'],phase:'QUEUED'})};
   task.revision='new-revision';data=task;
  }
  else{if(control.deferRead)return control.deferRead();data={revision:task.revision,config:structuredClone(document)};}
  return{ok:true,status:200,json:async()=>data};
 };
 return Object.assign(ui,{task,configuration:control});
}
async function openConfiguration(ui){await login(ui);[...ui.d.querySelectorAll('.detail-actions button')].find(button=>button.textContent==='配置和历史').click();await flush();}

test('configuration editor validates and saves only journal capacity',async()=>{
 const ui=setupConfiguration(),config={formatVersion:1,pipelineId:'editable',
  source:{type:'GAUSSDB'},targets:[{id:'target-1',product:'POSTGRESQL'}],
  journal:{mode:'LOCAL',namespace:'sync_log',maxBytes:1073741824}};
 ui.configuration.deferRead=async()=>({ok:true,status:200,json:async()=>({revision:ui.task.revision,config:structuredClone(config)})});
 try{
  await openConfiguration(ui);
  const field=ui.d.querySelector('[data-configuration-journal-capacity]');
  assert.equal(field.value,'1024');
  field.value='0';field.dispatchEvent(new ui.w.Event('input'));
  ui.d.getElementById('configuration-check').click();await flush();
  assert.equal(ui.calls.some(call=>call.path.endsWith('/configuration/validate')),false);
  field.value='2048';field.dispatchEvent(new ui.w.Event('input'));
  ui.d.getElementById('configuration-check').click();await flush();
  ui.d.getElementById('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const saved=JSON.parse(ui.calls.find(call=>call.method==='PUT').body).config;
  assert.deepEqual(saved,{...config,journal:{...config.journal,maxBytes:2147483648}});
 }finally{ui.dom.window.close();}
});

test('journal capacity preview keeps the draft while stopping a running task',async()=>{
 const ui=setupConfiguration(),fallback=ui.w.fetch;
 Object.assign(ui.task,{desired:'RUNNING',workerState:'RUNNING'});
 ui.configuration.deferRead=async()=>({ok:true,status:200,json:async()=>({revision:ui.task.revision,config:{
  formatVersion:1,pipelineId:'editable',source:{type:'GAUSSDB',password:{$rivomeshSecret:ui.task.revision}},
  targets:[{id:'target-1',product:'POSTGRESQL'}],journal:{mode:'LOCAL',maxBytes:1073741824}
 }})});
 ui.configuration.deferPreview=async()=>({ok:true,status:200,json:async()=>({
  migrationRequired:false,changedPaths:['/journal/maxBytes']
 })});
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/tasks/editable/actions')return fallback(path,options);
  assert.equal(JSON.parse(options.body).action,'STOP');
  Object.assign(ui.task,{desired:'STOPPED',workerState:'STOPPED',revision:'after-stop'});
  return {ok:true,status:200,json:async()=>ui.task};
 };
 try{
  await openConfiguration(ui);
  const capacity=()=>ui.d.querySelector('[data-configuration-journal-capacity]');
  const save=ui.d.getElementById('configuration-save');
  capacity().value='2048';capacity().dispatchEvent(new ui.w.Event('input'));
  ui.d.getElementById('configuration-check').click();await flush();
  assert.equal(save.disabled,true);
  const stop=[...ui.d.querySelectorAll('button')].find(button=>button.textContent==='停止任务并保留容量修改');
  assert.equal(stop.hidden,false);
  assert.equal(stop.nextElementSibling,save);
  stop.click();await flush();
  assert.equal(capacity().value,'2048');
  const previews=ui.calls.filter(call=>call.path.endsWith('/configuration/validate'));
  assert.equal(previews.length,2);
  const reviewed=JSON.parse(previews.at(-1).body);
  assert.equal(reviewed.expectedRevision,'after-stop');
  assert.equal(reviewed.config.source.password.$rivomeshSecret,'after-stop');
  assert.equal(reviewed.config.journal.maxBytes,2147483648);
  assert.equal(save.disabled,false);
  assert.equal(ui.calls.some(call=>call.method==='PUT'),false);
 }finally{ui.dom.window.close();}
});

test('configuration editor saves GaussDB SQL slot read timeouts without changing the start',async()=>{
 const ui=setupConfiguration();
 ui.configuration.deferRead=async()=>({ok:true,status:200,json:async()=>({revision:ui.task.revision,config:{
  formatVersion:1,pipelineId:'editable',source:{type:'GAUSSDB',gaussdbCdc:{
   profile:'CENTRALIZED_B_SQL_LSN_EXPERIMENTAL',slot:'rm_slot',startLsn:'1/23'}},targets:[{id:'target-1',product:'POSTGRESQL'}]
 }})});
 try{
  await openConfiguration(ui);
  const query=ui.d.querySelector('[data-capture-timeout=captureQueryTimeoutSeconds]');
  const socket=ui.d.querySelector('[data-capture-timeout=captureSocketTimeoutSeconds]');
  assert.equal(query.placeholder,'15');assert.equal(socket.placeholder,'30');
  query.value='60';query.dispatchEvent(new ui.w.Event('input'));
  ui.d.getElementById('configuration-check').click();await flush();
  assert.equal(ui.calls.some(call=>call.path.endsWith('/configuration/validate')),false);
  socket.value='90';socket.dispatchEvent(new ui.w.Event('input'));
  ui.d.getElementById('configuration-check').click();await flush();
  ui.d.getElementById('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const saved=JSON.parse(ui.calls.find(call=>call.method==='PUT').body).config.source.gaussdbCdc;
  assert.deepEqual(saved,{profile:'CENTRALIZED_B_SQL_LSN_EXPERIMENTAL',slot:'rm_slot',startLsn:'1/23',
   captureQueryTimeoutSeconds:60,captureSocketTimeoutSeconds:90});
 }finally{ui.dom.window.close();}
});

test('configuration mapping previews the unsaved draft and drops responses after an edit',async()=>{
 const ui=setupConfiguration(),fallback=ui.w.fetch,requests=[];
 const response={ok:true,status:200,json:async()=>({nodeId:'executor',observedAt:'2026-11-27T10:00:00Z',
  projectionPreview:{fidelity:{origin:'EDIT_DRAFT',pinned:false,policy:'AUTO',admitted:true,reference:{version:1,digest:'b'.repeat(64)}},
   tables:[{target:'warehouse',sourceDatabase:'sales',sourceTable:'orders',
   targetNamespace:'reporting',targetTable:'orders_review',columns:[]}],permissionReview:{checks:[{
    action:'CDC_SLOT',state:'UNCONFIRMED',evidence:'POSTGRESQL_RUNTIME_SLOT_NOT_BOUND'
   }]}}})};
 let previous;
 ui.w.fetch=(path,options)=>{
  if(!path.endsWith('/configuration/preview-mapping'))return fallback(path,options);
  requests.push(JSON.parse(options.body));
  return requests.length===1?new Promise(resolve=>previous=resolve):Promise.resolve(response);
 };
 try{
  await openConfiguration(ui);
  ui.d.getElementById('configuration-show-history').click();
  assert.equal(ui.d.activeElement.id,'configuration-history-heading');
  const button=ui.d.getElementById('configuration-mapping-check'),draft=ui.d.getElementById('configuration-document');
  const panel=ui.d.getElementById('configuration-mapping-preview');
  button.click();await flush();
  assert.equal(button.disabled,true);
  draft.value=JSON.stringify({...JSON.parse(draft.value),chunkSize:2000});
  draft.dispatchEvent(new ui.w.Event('input'));
  assert.equal(button.disabled,false);
  previous(response);await flush();
  assert.equal(panel.textContent,'');
  button.click();await flush();
  assert.equal(requests.length,2);
  assert.equal(requests[1].expectedRevision,'revision-original');
  assert.equal(requests[1].config.chunkSize,2000);
  assert.deepEqual(requests[1].config.source.password,{$rivomeshSecret:'opaque-source'});
  assert.match(panel.textContent,/executor.*reporting\.orders_review/);
  assert.match(panel.textContent,/运行时复制槽/);
  panel.querySelector('[data-config-i18n="pinFidelityPlan"]').click();
  assert.equal(JSON.parse(draft.value).fidelityPlan.digest,'b'.repeat(64));
  assert.equal(JSON.parse(draft.value).chunkSize,2000);
  assert.equal(ui.d.getElementById('configuration-save').disabled,true);
 }finally{ui.dom.window.close();}
});

test('mapping preview presents failed distributed GaussDB catalog reads without stale object evidence',async()=>{
 const ui=setupConfiguration(),fallback=ui.w.fetch;
 const gates={writeGate:'GAUSSDB_TARGET_WRITE_UNQUALIFIED',recovery:'NATIVE_RECOVERY_UNQUALIFIED'};
 ui.w.fetch=(path,options)=>{
  if(!path.endsWith('/configuration/preview-mapping'))return fallback(path,options);
  return Promise.resolve({ok:true,status:200,json:async()=>({nodeId:'executor',observedAt:'2026-11-27T10:00:00Z',
   projectionPreview:{gaussDistributionReview:[
    {targetId:'coordinator',state:'COORDINATOR_UNAVAILABLE',...gates,
     review:{tables:[{schema:'stale',table:'ignored-table',catalogState:'HASH_COLUMNS_OBSERVED'}]}},
    {targetId:'wrong-engine',state:'ENGINE_MISMATCH',...gates},
    {targetId:'catalog-unreadable',state:'CATALOG_UNAVAILABLE',...gates},
    {targetId:'review-exhausted',state:'REVIEW_LIMITED',...gates,review:null}
   ]}})});
 };
 try{
  await openConfiguration(ui);
  ui.d.getElementById('configuration-mapping-check').click();await flush();
  const panel=ui.d.getElementById('configuration-mapping-preview');
  const review=panel.querySelector('.gauss-distribution-review');
  assert.match(review.textContent,/coordinator · 无法确认分布式协调节点/);
  assert.match(review.textContent,/wrong-engine · 连接的引擎与配置的分布式 GaussDB 不符/);
  assert.match(review.textContent,/catalog-unreadable · 无法读取目标目录/);
  assert.match(review.textContent,/review-exhausted · 已达到目录检查上限/);
  assert.match(review.textContent,/生产写入 · 待实库验收，写入未开放/);
  assert.match(review.textContent,/故障恢复 · 待实库验收/);
  assert.equal(review.querySelector('.gauss-distribution-table'),null);
  assert.doesNotMatch(panel.textContent,/ignored-table|所选范围内没有可预览的同步表/);
 }finally{ui.dom.window.close();}
});

test('cross-database route review binds the unsaved candidate to its saved revision',async()=>{
 const ui=setupConfiguration(),fallback=ui.w.fetch,requests=[];
 const saved={formatVersion:1,pipelineId:'editable',source:{type:'MYSQL'},
  journal:{mode:'EXTERNAL',product:'POSTGRESQL'},targets:[{id:'warehouse',product:'POSTGRESQL',
   explicitTablesOnly:true,url:{$rivomeshSecret:'saved-url'},password:{$rivomeshSecret:'saved-secret'},
   tableRoutes:[{sourceDatabase:'sales',sourceTable:'orders',targetNamespace:'previous',targetTable:'orders'}]}]};
 const response={ok:true,status:200,json:async()=>({nodeId:'owner-b',observedAt:'2026-11-28T10:00:00Z',
  routeReview:{original:{schema:'previous',table:'orders'},candidate:{schema:'new',table:'<img src=x>'},
   verifiedRows:2,cut:{sequence:14},planSha256:'a'.repeat(64)},
  planDownload:{document:'{"operationId":"fixture"}',documentSha256:'b'.repeat(64)}})};
 let first, downloaded, blob;
 ui.w.URL.createObjectURL=value=>{blob=value;return 'blob:route-plan';};
 ui.w.URL.revokeObjectURL=()=>{};
 ui.w.HTMLAnchorElement.prototype.click=function(){downloaded=this.download;};
 ui.configuration.deferRead=async()=>({ok:true,status:200,json:async()=>({revision:'revision-original',config:saved})});
 ui.w.fetch=(path,options)=>{
  if(!path.endsWith('/configuration/review-cross-database-route'))return fallback(path,options);
  requests.push(JSON.parse(options.body));
  if(requests.length===1)return new Promise(resolve=>first=resolve);
  if(requests.length===3)return Promise.resolve({ok:false,status:409,json:async()=>({code:'CROSS_DATABASE_ROUTE_ROWS_MISMATCH'})});
  return Promise.resolve(response);
 };
 try{
  await login(ui);
  ui.d.getElementById('task-review-routes').click();await flush();
  const guide=ui.d.getElementById('configuration-route-guidance');
  assert.equal(guide.hidden,false);
  assert.equal(guide.open,false);
  guide.querySelector('summary').click();
  assert.equal(guide.open,true);
  assert.equal(ui.d.getElementById('configuration-route-profile-limits').hidden,true);
  assert.equal(ui.d.getElementById('configuration-route-manual').getAttribute('href'),'/operations/zh-CN/pipeline');
  const button=ui.d.getElementById('configuration-cross-route-check');
  const panel=ui.d.getElementById('configuration-cross-route-preview');
  const draft=ui.d.getElementById('configuration-document');
  assert.equal(button.classList.contains('hidden'),false);
  button.click();await flush();
  const schema=ui.d.querySelector('[data-configuration-path="targets.0.tableRoutes.0.targetNamespace"]');
  const url=ui.d.querySelector('[data-configuration-path="targets.0.url"]');
  assert.equal(url.value,'');
  schema.value='new';
  schema.dispatchEvent(new ui.w.Event('input'));
  url.value='jdbc:postgresql://replica.example/target';
  url.dispatchEvent(new ui.w.Event('input'));
  assert.equal(JSON.parse(draft.value).targets[0].url,url.value);
  first(response);await flush();
  assert.equal(panel.textContent,'');
  button.click();await flush();
  assert.equal(requests[1].expectedRevision,'revision-original');
  assert.equal(requests[1].config.targets[0].tableRoutes[0].targetNamespace,'new');
  assert.equal(requests[1].config.targets[0].url,url.value);
  assert.deepEqual(requests[1].config.targets[0].password,{$rivomeshSecret:'saved-secret'});
  assert.match(panel.textContent,/previous\.orders → new\.<img src=x>.*owner-b.*当前日志序号14.*已核对行数2/);
  assert.equal(panel.querySelector('img'),null);
  assert.match(panel.textContent,/计划文件摘要b{64}/);
  panel.querySelector('button').click();
  assert.equal(downloaded,'editable-postgres-route-plan.json');
  const downloadedText=await new Promise((resolve,reject)=>{
   const reader=new ui.w.FileReader();
   reader.onload=()=>resolve(reader.result);reader.onerror=reject;reader.readAsText(blob);
  });
  assert.equal(downloadedText,'{"operationId":"fixture"}');
  assert.equal(ui.d.getElementById('configuration-save').disabled,true);
  button.click();await flush();
  assert.match(panel.textContent,/两端表的数据不一致/);
 }finally{ui.dom.window.close();}
});

test('the route shortcut explains what to do when native route review is unavailable',async()=>{
 const ui=setupConfiguration();
 try{
  await login(ui);
  ui.d.getElementById('task-review-routes').click();await flush();
  const limits=ui.d.getElementById('configuration-route-profile-limits');
  assert.equal(limits.hidden,false);
  assert.match(limits.textContent,/原日志和目标同库/);
  assert.equal(ui.d.getElementById('configuration-cross-route-check').classList.contains('hidden'),true);
  assert.equal(ui.calls.some(call=>call.path.endsWith('/review-cross-database-route')),false);
 }finally{ui.dom.window.close();}
});

test('cross-database recovery shows native hints with no plan or apply action',async()=>{
 const ui=setupConfiguration(),fallback=ui.w.fetch;
 const config={formatVersion:1,pipelineId:'editable',source:{type:'MYSQL'},journal:{mode:'EXTERNAL'},
  targets:[{product:'POSTGRESQL',explicitTablesOnly:true,tableRoutes:[{sourceDatabase:'sales',sourceTable:'orders'}]}]};
 const reply=value=>({ok:true,status:200,json:async()=>value});
 ui.configuration.deferRead=async()=>reply({revision:'revision-original',config});
 ui.w.fetch=(path,options)=>path.endsWith('/review-cross-database-route')?Promise.resolve(reply({
  nodeId:'owner-b',observedAt:'2026-11-28T10:00:00Z',routeRecovery:{
   state:'NATIVE_RECOVERY_REVIEW_REQUIRED',operationId:'operation-id',
   original:{reservation:'PENDING',preparedTransactions:'OBSERVED_UNVERIFIED',commitWitness:'NONE_OBSERVED'},
   candidate:{reservation:'APPLIED',preparedTransactions:'NONE_OBSERVED',commitWitness:'OBSERVED_UNVERIFIED'}
  }
 })):fallback(path,options);
 try{
  await openConfiguration(ui);
  ui.d.getElementById('configuration-cross-route-check').click();await flush();
  const report=ui.d.getElementById('configuration-cross-route-preview');
  assert.match(report.textContent,/已有跨库切换需要核对.*owner-b.*原 PostgreSQL 库.*迁移进行中.*已观察，待核对.*候选 PostgreSQL 库.*数据库已登记应用/);
  assert.match(report.textContent,/原计划和持久决策目录/);
  assert.equal(report.querySelector('button'),null);
  assert.equal(ui.d.getElementById('configuration-save').disabled,true);
 }finally{ui.dom.window.close();}
});

test('managed cross-database route applies only the confirmed owner review and reuses the request after a lost reply',async()=>{
 const ui=setupConfiguration(),fallback=ui.w.fetch,requests=[];
 const response=value=>({ok:true,status:200,json:async()=>value});
 const config={formatVersion:1,pipelineId:'editable',source:{type:'MYSQL'},journal:{mode:'EXTERNAL'},
  targets:[{id:'pg',product:'POSTGRESQL',explicitTablesOnly:true,tableRoutes:[{sourceDatabase:'sales',sourceTable:'orders'}]}]};
 const download={document:'{"operationId":"fixture"}',documentSha256:'b'.repeat(64)};
 ui.configuration.deferRead=async()=>response({revision:'revision-original',config});
 ui.w.fetch=(path,options)=>{
  if(path.endsWith('/review-cross-database-route'))return Promise.resolve(response({
   nodeId:'owner-b',observedAt:'2026-11-28T10:00:00Z',managedReviewProof:'c'.repeat(64),planDownload:download,
   routeReview:{original:{schema:'previous',table:'orders'},candidate:{schema:'target',table:'orders'},
    verifiedRows:2,cut:{sequence:14},planSha256:'a'.repeat(64)}
  }));
  if(path.endsWith('/configuration/route-cutover')){
   requests.push(options);
   if(requests.length===1)return Promise.reject(new Error('lost reply'));
   return Promise.resolve(response({phase:'QUEUED',requestId:'route-request'}));
  }
  return fallback(path,options);
 };
 try{
  await openConfiguration(ui);
  const check=ui.d.getElementById('configuration-cross-route-check'),draft=ui.d.getElementById('configuration-document');
  check.click();await flush();
  const stale=ui.d.querySelector('[data-cross-route-apply]');
  assert.equal(stale.disabled,true);
  draft.dispatchEvent(new ui.w.Event('input'));
  stale.click();assert.equal(requests.length,0);
  check.click();await flush();
  const approve=ui.d.querySelector('[data-cross-route-confirm]'),apply=ui.d.querySelector('[data-cross-route-apply]');
  assert.equal(apply.disabled,true);approve.checked=true;approve.dispatchEvent(new ui.w.Event('change'));
  assert.equal(apply.disabled,false);apply.click();await flush();assert.equal(requests.length,1);
  apply.click();await flush();assert.equal(requests.length,2);
  assert.equal(requests[0].headers['X-Request-ID'],requests[1].headers['X-Request-ID']);
  assert.equal(requests[0].body,requests[1].body);
  assert.deepEqual(JSON.parse(requests[1].body),{config,expectedRevision:'revision-original',
   crossDatabaseRoute:{...download,reviewProof:'c'.repeat(64),confirmOfflineExclusive:true}});
  assert.equal(ui.d.getElementById('configuration-dialog').open,false);
 }finally{ui.dom.window.close();}
});

test('four-catalog PostgreSQL draft uses native review and sends the confirmed plan through Ratis',async()=>{
 const ui=setupConfiguration(),fallback=ui.w.fetch,requests=[];
 const response=value=>({ok:true,status:200,json:async()=>value});
 ui.w.RivomeshConfiguration.session=()=>({ratisTaskCommands:true});
 const target=(id,bucket,count)=>({id,product:'POSTGRESQL',explicitTablesOnly:true,
  tableRoutes:[{sourceDatabase:'sales',sourceTable:'orders',shardCount:count,shardKey:'id',shardBucket:bucket}]});
 const config={formatVersion:1,pipelineId:'editable',source:{type:'MYSQL'},journal:{mode:'EXTERNAL'},
  targets:[target('old0',0,2),target('old1',1,2)]};
 const download={document:'{"native":"approved"}',documentSha256:'b'.repeat(64)};
 ui.configuration.deferRead=async()=>response({revision:'revision-original',ownerNodeId:'owner-b',config});
 const reviewed=[];
 ui.w.fetch=(path,options)=>{
  if(path.endsWith('/review-cross-database-route')){
   reviewed.push(JSON.parse(options.body));
   return Promise.resolve(response({nodeId:'owner-b',observedAt:'2026-11-29T10:00:00Z',
    bucketExpansionReview:{sequence:1,candidateRows:16},planDownload:download,managedReviewProof:'c'.repeat(64)}));
  }
  if(path.endsWith('/configuration/route-cutover')){
   requests.push(options);
   if(requests.length===1)return Promise.reject(new Error('lost reply'));
   return Promise.resolve(response({phase:'QUEUED'}));
  }
  return fallback(path,options);
 };
 try{
  await openConfiguration(ui);
  const get=id=>ui.d.getElementById(id);
  assert.equal(get('configuration-bucket-expansion-help').hidden,false);
  assert.match(get('configuration-cross-route-check').textContent,/四库扩容/);
  const candidate={...config,targets:[target('old0',0,4),target('old1',1,4),target('new2',2,4),target('new3',3,4)]};
  const draft=get('configuration-document');
  draft.value=JSON.stringify(candidate);
  draft.dispatchEvent(new ui.w.Event('input'));
  get('configuration-cross-route-check').click();await flush();
  assert.deepEqual(reviewed,[{config:candidate,expectedRevision:'revision-original'}]);
  const confirm=ui.d.querySelector('[data-cross-route-confirm]'),apply=ui.d.querySelector('[data-cross-route-apply]');
  assert.equal(apply.disabled,true);
  confirm.checked=true;confirm.dispatchEvent(new ui.w.Event('change'));
  apply.click();await flush();apply.click();await flush();
  assert.equal(requests.length,2);
  assert.equal(requests[0].headers['X-Request-ID'],requests[1].headers['X-Request-ID']);
  assert.equal(requests[0].body,requests[1].body);
  assert.deepEqual(JSON.parse(requests[1].body),{config:candidate,expectedRevision:'revision-original',expectedOwnerNodeId:'owner-b',
   crossDatabaseRoute:{...download,reviewProof:'c'.repeat(64),confirmOfflineExclusive:true}});
 }finally{ui.dom.window.close();}
});

test('managed PostgreSQL rekey sends the approved candidate and retries with the identical request',async()=>{
 const ui=setupConfiguration(),fallback=ui.w.fetch,reviews=[],applies=[];
 const response=value=>({ok:true,status:200,json:async()=>value});
 const config={formatVersion:1,pipelineId:'editable',source:{type:'MYSQL'},journal:{mode:'EXTERNAL'},
  targets:[{id:'pg',product:'POSTGRESQL',explicitTablesOnly:true,
   tableRoutes:[{sourceDatabase:'sales',sourceTable:'orders',shardCount:2,shardKey:'tenant_id'}]}]};
 ui.configuration.deferRead=async()=>response({revision:'revision-original',ownerNodeId:'owner-b',postgresRekeyAvailable:true,config});
 ui.w.fetch=(path,options)=>{
  if(path.endsWith('/review-postgres-rekey')){
   reviews.push(options);
   const body=JSON.parse(options.body);
   return Promise.resolve(response({nodeId:'owner-b',reviewProof:'c'.repeat(64),
    rekeyPlan:{document:'{"fixture":"exact plan"}',sha256:'b'.repeat(64),operation:body.rekey.operation,rows:257,sequence:1}}));
  }
  if(path.endsWith('/configuration/postgres-rekey')){
   applies.push(options);
   if(applies.length===1)return Promise.reject(new Error('lost response'));
   return Promise.resolve(response({phase:'QUEUED'}));
  }
  return fallback(path,options);
 };
 try{
  await openConfiguration(ui);
  const get=id=>ui.d.getElementById(id);
  assert.equal(get('configuration-rekey').classList.contains('hidden'),false);
  for(const [key,value] of Object.entries({key:'customer_id',role:'owner_pg',reference:'PG_MAINTENANCE_PASSWORD'}))
   get('configuration-rekey-'+key).value=value;
  get('configuration-rekey-check').click();await flush();
  const stale=ui.d.querySelector('[data-rekey-apply]');
  assert.equal(stale.disabled,true);
  get('configuration-rekey-role').dispatchEvent(new ui.w.Event('input'));
  stale.click();assert.equal(applies.length,0);
  get('configuration-rekey-check').click();await flush();
  const confirm=ui.d.querySelector('[data-rekey-confirm]'),apply=ui.d.querySelector('[data-rekey-apply]');
  assert.equal(apply.disabled,true);
  confirm.checked=true;confirm.dispatchEvent(new ui.w.Event('change'));
  apply.click();await flush();apply.click();await flush();
  assert.equal(applies.length,2);
  assert.equal(applies[0].body,applies[1].body);
  const reviewed=JSON.parse(reviews[1].body),sent=JSON.parse(applies[1].body);
  assert.equal(reviewed.config.targets[0].tableRoutes[0].shardKey,'customer_id');
  assert.deepEqual(sent,{...reviewed,rekey:{...reviewed.rekey,document:'{"fixture":"exact plan"}',
   sha256:'b'.repeat(64),reviewProof:'c'.repeat(64),confirmOfflineExclusiveDatabase:true}});
  assert.equal(applies[1].headers['X-Request-ID'],reviewed.rekey.operation);
  assert.equal(sent.expectedOwnerNodeId,'owner-b');
  assert.equal(get('configuration-dialog').open,false);
 }finally{ui.dom.window.close();}
});

test('fixed Kafka topic readiness displays the observed cut and keeps saving unavailable',async()=>{
 const ui=setupConfiguration();
 let report={status:'OBSERVED',readOnly:true,targetId:'event-copy',
  code:'KAFKA_FIXED_TOPIC_PREREQUISITES_OBSERVED',observedStartSequence:14,
  earliestOffset:0,latestOffset:0,readinessSha256:'b'.repeat(64)};
 ui.configuration.deferPreview=async()=>({ok:true,status:200,json:async()=>({
  fixedKafkaReadiness:report
 })});
 try{
  await openConfiguration(ui);
  const check=ui.d.getElementById('configuration-check');
  const preview=ui.d.getElementById('configuration-preview');
  check.click();await flush();
  assert.match(preview.textContent,/固定 Kafka Topic 预检.*已核对 Topic 身份.*日志起点序号14.*分区最早位点0.*分区最新位点0/);
  assert.doesNotMatch(preview.textContent,/配置内容没有变化/);
  assert.ok(ui.d.getElementById('configuration-save').disabled);
  report={status:'BLOCKED',readOnly:true,targetId:'event-copy',code:'KAFKA_FIXED_TOPIC_OWNED'};
  check.click();await flush();
  assert.match(preview.textContent,/此 Topic 已有集群归属/);
  ui.d.getElementById('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  assert.equal(ui.calls.some(call=>call.method==='PUT'||call.path.endsWith('/target-addition')),false);
 }finally{ui.dom.window.close();}
});

test('task configuration exports the saved V1 YAML as a download',async()=>{
 const ui=setupConfiguration(),normal=ui.w.fetch;
 const yaml='formatVersion: 1\npipelineId: editable\n';
 let downloaded,blob;
 ui.w.URL.createObjectURL=value=>{blob=value;return 'blob:portable-yaml';};
 ui.w.URL.revokeObjectURL=()=>{};
 ui.w.HTMLAnchorElement.prototype.click=function(){downloaded=this.download;};
 ui.w.fetch=async(path,options={})=>path==='/api/tasks/editable/configuration/export'
   ?{ok:true,json:async()=>({yaml})}:normal(path,options);
 try{
  await login(ui);
  ui.d.getElementById('task-export-yaml').click();
  await flush();
  assert.equal(downloaded,'editable-v1.yml');
  assert.equal(ui.d.getElementById('configuration-dialog').open,false);
  downloaded=null;
  [...ui.d.querySelectorAll('#task-detail .detail-actions button')].find(button=>button.textContent==='配置和历史').click();
  await flush();
  ui.d.getElementById('configuration-export').click();
  await flush();
  assert.equal(downloaded,'editable-v1.yml');
  assert.equal(blob.type,'application/yaml');
  assert.equal(blob.size,yaml.length);
 }finally{ui.dom.window.close();}
});

test('an encrypted configuration backup can be downloaded and restored after a preview',async()=>{
 const ui=setupConfiguration(),normal=ui.w.fetch;
 const archive={formatVersion:1,type:'RIVOMESH_TASK_CONFIGURATION',taskId:'editable',encryptedYaml:'v1.test-ciphertext'};
 const backupKey='A'.repeat(43)+'=';
 let download,restored;
 ui.w.URL.createObjectURL=()=> 'blob:encrypted-fixture';
 ui.w.URL.revokeObjectURL=()=>{};
 ui.w.HTMLAnchorElement.prototype.click=function(){download=this.download;};
 ui.w.fetch=async(path,options={})=>{
  const route='/api/tasks/editable/configuration/backup';
  if(path===route&&options.method==='POST')return {ok:true,json:async()=>archive};
  if(path===route+'/validate')return {ok:true,json:async()=>({migrationRequired:false,changedPaths:['/chunkSize']})};
  if(path===route&&options.method==='PUT'){
   restored=JSON.parse(options.body);
   return {ok:true,json:async()=>({requestId:options.headers['X-Request-ID'],phase:'QUEUED'})};
  }
  return normal(path,options);
 };
 try{
  await openConfiguration(ui);
  const key=ui.d.getElementById('configuration-backup-key');
  key.value=backupKey;
  ui.d.getElementById('configuration-backup-export').click();await flush();
  assert.equal(download,'editable.rivomesh-backup.json');
  assert.equal(key.value,'');
  const file=ui.d.getElementById('configuration-backup-file');
  Object.defineProperty(file,'files',{get:()=>[{size:300,text:async()=>JSON.stringify(archive)}]});
  key.value=backupKey;
  ui.d.getElementById('configuration-backup-check').click();await flush();
  assert.equal(key.value,'');
  assert.match(ui.d.getElementById('configuration-preview').textContent,/从加密备份恢复配置/);
  assert.doesNotMatch(ui.d.getElementById('configuration-document').value,/test-ciphertext|AAAAAA/);
  assert.equal(ui.d.getElementById('configuration-save').disabled,false);
  ui.d.getElementById('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.deepEqual(restored,{archive,backupKey,expectedRevision:'revision-original'});
  assert.equal(ui.d.getElementById('configuration-dialog').open,false);
 }finally{ui.dom.window.close();}
});

test('configuration editing preserves opaque credentials and requires preview before save',async()=>{
 const ui=setupConfiguration();try{await openConfiguration(ui);assert.equal(ui.d.getElementById('configuration-dialog').open,true);const secret=ui.d.querySelector('[data-configuration-secret="source.password"]');assert.equal(secret.value,'');assert.equal(secret.disabled,true);assert.equal(ui.d.getElementById('configuration-save').disabled,true);const mode=ui.d.querySelector('select[data-configuration-path="source.password"]');mode.value='REPLACE';mode.dispatchEvent(new ui.w.Event('change'));secret.value='new-private-password';secret.dispatchEvent(new ui.w.Event('input'));const chunk=ui.d.querySelector('[data-configuration-number="chunkSize"]');chunk.value='41';chunk.dispatchEvent(new ui.w.Event('input'));ui.d.getElementById('configuration-check').click();await flush();assert.equal(ui.d.getElementById('configuration-save').disabled,false);assert.doesNotMatch(ui.d.getElementById('configuration-preview').textContent,/new-private-password/);ui.d.getElementById('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();const put=ui.calls.find(call=>call.method==='PUT');assert.ok(put);const body=JSON.parse(put.body);assert.equal(body.expectedRevision,'revision-original');assert.equal(body.config.source.password,'new-private-password');assert.equal(body.config.chunkSize,41);assert.equal(body.config.target.password.$rivomeshSecret,'opaque-target');assert.equal(body.config.target.url.$rivomeshSecret,'opaque-url');assert.equal(ui.d.getElementById('configuration-dialog').open,false);assert.equal(ui.d.getElementById('configuration-document').value,'');assert.equal(ui.d.querySelector('[data-configuration-secret]'),null);}finally{ui.dom.window.close();}
});

test('destination addition preview renders the exact cut and requires an approved offline apply',async()=>{
 const ui=setupConfiguration(),fallback=ui.w.fetch;
 const original={formatVersion:1,pipelineId:'editable',source:{username:'reader'},
  targets:[{id:'pg',product:'POSTGRESQL',username:'writer'}]};
 const candidate=structuredClone(original);
 candidate.targets.push({id:'new-destination',product:'NATS_JETSTREAM'});
 let review={status:'READY',code:'TARGET_ADDITION_REVIEW_READY',targetId:'new-destination',
  observedStartSequence:'9007199254740993'};
 let submission=null;
 ui.w.fetch=async(path,options={})=>{
  const url='/api/tasks/editable/configuration';
  if(path===url&&!options.method)return{ok:true,status:200,json:async()=>({revision:'revision-original',config:structuredClone(original)})};
  if(path===url+'/validate')return{ok:true,status:200,json:async()=>({migrationRequired:true,changedPaths:['/targets'],targetAdditionReview:review})};
  if(path===url+'/target-addition'){
   submission=options;
   return{ok:true,status:202,json:async()=>ui.task};
  }
  return fallback(path,options);
 };
 try{
  await login(ui);
  ui.task.desired='RUNNING';ui.task.workerState='RUNNING';
  ui.d.getElementById('task-add-destination').click();await flush();
  assert.equal(ui.d.getElementById('configuration-advanced').open,true);
  assert.match(ui.d.getElementById('configuration-addition-guidance').textContent,/Redis Streams/);
  assert.equal(ui.d.getElementById('configuration-addition-stop').hidden,false);
  ui.task.desired='STOPPED';ui.task.workerState='STOPPED';ui.w.RivomeshEditor.refreshState();
  assert.equal(ui.d.getElementById('configuration-addition-stop').hidden,true);
  const draft=ui.d.getElementById('configuration-document');
  draft.value=JSON.stringify(candidate);draft.dispatchEvent(new ui.w.Event('input'));
  const check=ui.d.getElementById('configuration-check'),save=ui.d.getElementById('configuration-save');
  const readPanel=()=>ui.d.querySelector('[data-target-addition-status]');
  check.click();await flush();
  assert.equal(readPanel().dataset.targetAdditionStatus,'READY');
  assert.match(readPanel().textContent,/9007199254740993/);
  assert.match(readPanel().textContent,/重新检查起点/);
  assert.equal(save.disabled,true);
  ui.d.getElementById('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();assert.equal(ui.calls.some(call=>call.method==='PUT'),false);
  for(const [status,code,copy] of [
   ['BLOCKED','TARGET_ADDITION_STOP_WORKER_REQUIRED',/完全退出/],
   ['ALREADY_APPLIED','TARGET_ADDITION_ALREADY_APPLIED',/已记录的起点/],
   ['UNSUPPORTED','TARGET_ADDITION_CONSOLE_STANDALONE_REQUIRED',/单机部署/]
  ]){
   review={status,code,targetId:'<img src=x onerror=bad()>'};
   check.click();await flush();assert.equal(readPanel().dataset.targetAdditionStatus,status);
   assert.match(readPanel().textContent,copy);assert.equal(readPanel().querySelector('img'),null);assert.equal(save.disabled,true);
  }
  review=undefined;
  check.click();await flush();assert.match(readPanel().textContent,/当前管理入口未提供/);
  const approval='a'.repeat(64)+'.'+'b'.repeat(64);
  review={status:'READY',code:'TARGET_ADDITION_REVIEW_READY',targetId:'new-destination',approval,readOnly:true};
  check.click();await flush();
  assert.match(readPanel().textContent,/任务所属节点完成的集群预检/);assert.equal(save.disabled,true);
  review={status:'READY',code:'TARGET_ADDITION_REVIEW_READY',targetId:'new-destination',approval};
  check.click();await flush();
  assert.equal(save.textContent,'应用新增目标');assert.equal(save.disabled,false);
  ui.task.desired='PAUSED';ui.task.workerState='PAUSED';ui.w.RivomeshEditor.refreshState();
  assert.equal(save.disabled,true);
  ui.task.desired='STOPPED';ui.task.workerState='STOPPED';ui.w.RivomeshEditor.refreshState();
  draft.value=JSON.stringify({...candidate,chunkSize:41});draft.dispatchEvent(new ui.w.Event('input'));
  assert.equal(save.disabled,true);assert.equal(submission,null);
  draft.value=JSON.stringify(candidate);draft.dispatchEvent(new ui.w.Event('input'));
  check.click();await flush();
  ui.d.getElementById('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  assert.equal(submission.method,'POST');
  assert.ok(submission.headers['X-Request-ID']);
  assert.deepEqual(JSON.parse(submission.body),{config:candidate,expectedRevision:'revision-original',approval,confirmOffline:true});
  assert.match(ui.d.getElementById('notice').textContent,/新增目标已进入处理队列/);
 }finally{ui.dom.window.close();}
});

test('Oracle credential editing can rotate one endpoint while retaining the other credential reference',async()=>{
 const ui=setupConfiguration();
 const rootReference={$rivomeshSecret:'opaque-root'},pdbReference={$rivomeshSecret:'opaque-pdb'};
 ui.configuration.deferRead=async()=>({ok:true,json:async()=>({revision:'revision-original',config:{
  formatVersion:1,pipelineId:'editable',source:{type:'ORACLE',oracle:{
   root:{username:'ROOT_READER',password:rootReference},pdb:{username:'PDB_READER',password:pdbReference}}},
  targets:[{id:'postgres',product:'POSTGRESQL',username:'writer'}]
 }})});
 try{
  await openConfiguration(ui);
  const findPath=(attribute,path)=>ui.d.querySelector(`[data-configuration-${attribute}="${path}"]`);
  assert.equal(findPath('secret','source.password'),null);
  assert.equal(findPath('path','source.oracle.root.username').value,'ROOT_READER');
  const selector=findPath('path','source.oracle.root.password'),replacement=findPath('secret','source.oracle.root.password');
  assert.equal(replacement.value,'');
  assert.equal(findPath('secret','source.oracle.pdb.password').value,'');
  selector.value='REPLACE';selector.dispatchEvent(new ui.w.Event('change'));
  replacement.value='new-root-credential';replacement.dispatchEvent(new ui.w.Event('input'));
  assert.equal(ui.d.getElementById('configuration-save').disabled,true);
  ui.d.getElementById('configuration-check').click();await flush();
  const preview=ui.calls.find(call=>call.path.endsWith('/configuration/validate')&&call.body);
  assert.ok(preview);
  ui.d.getElementById('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  const submission=ui.calls.find(call=>call.path.endsWith('/configuration')&&call.method==='PUT');
  for(const call of [preview,submission]){
   const payload=JSON.parse(call.body);
   assert.equal(payload.config.source.oracle.root.password,'new-root-credential');
   assert.deepEqual(payload.config.source.oracle.pdb.password,pdbReference);
   assert.equal(payload.config.source.password,undefined);
  }
  assert.doesNotMatch(ui.d.getElementById('configuration-preview').textContent,/new-root-credential/);
 }finally{ui.dom.window.close();}
});

test('a source login failure links task diagnostics and editable credentials',async()=>{
 const ui=setupConfiguration();
 Object.assign(ui.task,{formatVersion:1,sourceType:'ORACLE',workerState:'BACKOFF',workerErrorStage:'SOURCE_CONNECT',workerErrorCode:'SOURCE_AUTHENTICATION_FAILED'});
 try{
  await login(ui);
  const fault=ui.d.querySelector('.pipeline-failure');
  assert.match(fault.textContent,/源库拒绝登录/);
  assert.ok(fault.querySelector('[data-worker-diagnostics]'));
  assert.equal(ui.d.querySelectorAll('[data-worker-diagnostics]').length,1);
  const edit=[...fault.querySelectorAll('button')].find(button=>button.textContent==='更新源库凭据');
  assert.ok(edit);
  edit.click();await flush();
  assert.equal(ui.d.getElementById('configuration-dialog').open,true);
 }finally{ui.dom.window.close();}
});

test('GaussDB DN permission bypass requires explicit consent for the failed task revision',async()=>{
 const task={id:'gauss-csn',revision:'revision-csn',formatVersion:1,sourceType:'GAUSSDB',desired:'RUNNING',
  workerState:'ERROR',operations:[],destinations:[],statusAvailable:true,
  status:{run_state:'ERROR',error_stage:'SOURCE_CONNECT',error_code:'GAUSSDB_CDC_CN_DN_CHECK_DENIED',error_count:4},
  gaussDnRiskScope:{database:'source_db',slot:'orders_slot',resumeCsn:'42'}};
 for(const role of ['ADMIN','OPERATOR']){
  const ui=setup([task],role),fallback=ui.w.fetch,submitted=[];
  ui.w.fetch=async(path,options)=>{
   if(path==='/api/tasks/gauss-csn/actions'){
    submitted.push(JSON.parse(options.body));
    return {ok:true,status:202,json:async()=>({})};
   }
   return fallback(path,options);
  };
  try{
   await login(ui);
   const button=ui.d.querySelector('[data-gauss-dn-risk]');
   if(role==='OPERATOR'){assert.equal(button,null);continue;}
   button.click();
   const dialog=ui.d.querySelector('.gauss-dn-risk-dialog');
   assert.match(dialog.textContent,/orders_slot · CSN 42/);
   assert.match(dialog.textContent,/可能漏同步/);
   const submit=dialog.querySelector('.dialog-footer button');
   assert.equal(submit.disabled,true);submit.click();
   assert.equal(submitted.length,0);
   dialog.querySelector('input').click();submit.click();await flush();
   assert.equal(submitted.length,1);
   assert.deepEqual(submitted[0],{action:'ACCEPT_GAUSS_DN_RISK',expectedRevision:'revision-csn',errorCount:4,
    confirmedTaskId:'gauss-csn',acceptUnverifiedDnSlots:true});
  }finally{ui.dom.window.close();}
 }
});

for(const archived of [false,true])test(
 'GaussDB CN slot permission repair uses a new source revision after '+(archived?'restoring':'stopping')+' the task',
 async()=>{
 const ui=setupConfiguration(),fallback=ui.w.fetch,requests=[];
 const endpoint='jdbc:postgresql://cn.example:8000/irp';
 const pinned={id:'gauss-source',revision:'source-old',role:'SOURCE'};
 const source={...pinned,name:'Original',product:'GAUSSDB',endpoint,roles:{SOURCE:{}}};
 const config={pipelineId:'editable',formatVersion:1,source:{
  type:'GAUSSDB',database:'irp',postgresql:{url:endpoint},
  gaussdbCdc:{profile:'DISTRIBUTED_CN_CSN_EXPERIMENTAL',slot:'orders',startCsn:'42'}
 },targets:[{id:'target',product:'POSTGRESQL'}],connectionBindings:{source:pinned}};
 Object.assign(ui.task,{sourceType:'GAUSSDB',desired:archived?'ARCHIVED':'RUNNING',
  workerState:archived?'STOPPED':'START_BLOCKED',workerErrorCode:'WORKER_EXIT_1',
  status:{run_state:'ERROR',error_stage:'SOURCE_CONNECT',error_code:'GAUSSDB_CDC_CN_DN_CHECK_DENIED'}});
 const response=value=>({ok:true,status:200,json:async()=>value});
 ui.configuration.deferRead=async()=>response({revision:ui.task.revision,config});
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/tasks/editable/actions'){
   requests.push({path,body:JSON.parse(options.body)});
   Object.assign(ui.task,{desired:'STOPPED',workerState:'STOPPED',revision:'revision-stopped'});
   return response(ui.task);
  }
  if(path==='/api/connection-products')return response([{id:'GAUSSDB',roles:[{role:'SOURCE'},{role:'SINK'}]}]);
  if(path==='/api/connections/gauss-source')return response(source);
  if(path==='/api/connections?limit=50')return response({connections:[source,
   {...source,id:'eligible',revision:'eligible-1',name:'Eligible'},
   {...source,id:'other-cn',endpoint:endpoint.replace('cn.example','other.example')},
   {...source,id:'sink',roles:{SINK:{}}}
  ]});
  if(path==='/api/connections'&&options.method==='POST'){
   const body=JSON.parse(options.body);
   requests.push({path,body});
   const {credential,...saved}=body;
   return response({...saved,revision:'new-source'});
  }
  if(path.includes('/configuration/connections')){
   requests.push({path,body:JSON.parse(options.body)});
   return response({migrationRequired:false,changedPaths:['/connectionBindings/source/revision']});
  }
  return fallback(path,options);
 };
 try{
  await login(ui);
  if(archived){
   const listFilter=ui.d.getElementById('task-filter');
   listFilter.elements.archive.value='ARCHIVED';
   listFilter.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
   await flush();
  }
  const fault=ui.d.querySelector('.pipeline-failure');
  assert.match(fault.textContent,/主 DN 槽位核对受阻/);
  assert.match(fault.textContent,/MONADMIN/);
  assert.match(fault.querySelector('code').textContent,/EXECUTE DIRECT ON DATANODES/);
  const repair=[...fault.querySelectorAll('button')].find(button=>button.textContent==='修复源端连接');
  repair.click();await flush();
  const get=id=>ui.d.getElementById(id);
  const stop=get('configuration-repair-stop');
  const picker=()=>ui.d.querySelector('select[data-configuration-binding="source"]');
  assert.equal(picker().disabled,true);
  assert.equal(stop.hidden,false);
  if(archived)assert.match(get('configuration-state').textContent,/任务已归档/);
  stop.click();await flush();
  assert.equal(requests[0].body.action,archived?'RESTORE_ARCHIVED_TASK':'STOP');
  assert.equal(stop.hidden,true);
  assert.equal(picker().disabled,false);
  assert.deepEqual([...picker().options].map(option=>option.value),['','eligible']);
  assert.equal(ui.d.querySelector('select[data-configuration-binding="target"]'),null);
  ui.d.querySelector('[data-config-i18n="configurationSourceRepairCreate"]').click();await flush();
  assert.equal(get('connection-dialog').open,true);
  const form=get('connection-form'),fields=form.elements;
  assert.equal(fields.endpoint.value,endpoint);
  assert.equal(fields.endpoint.readOnly,true);
  assert.equal(fields.product.value,'GAUSSDB');
  assert.equal(fields.product.disabled,true);
  assert.equal(form.querySelector('[data-connection-role="SOURCE"] [data-role-value="database"]').value,'irp');
  fields.connectionId.value='gauss-reader';fields.name.value='Gauss reader';
  fields.username.value='new-reader';fields.credential.value='fixture-secret';
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.equal(get('connection-dialog').open,false);
  assert.equal(fields.credential.value,'');
  assert.equal(picker().value,'gauss-reader');
  assert.deepEqual(requests[1].body.roles,{SOURCE:{database:'irp'}});
  assert.equal(requests[1].body.credential,'fixture-secret');
  assert.equal(get('configuration-save').disabled,true);
  ui.d.querySelector('[data-config-i18n="configurationBindingReview"]').click();await flush();
  assert.equal(get('configuration-save').disabled,false);
  get('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const payload={expectedRevision:'revision-stopped',bindings:{
   source:{id:'gauss-reader',revision:'new-source',role:'SOURCE'}
  }};
  assert.deepEqual(requests.slice(2),[
   {path:'/api/tasks/editable/configuration/connections/validate',body:payload},
   {path:'/api/tasks/editable/configuration/connections',body:payload}
  ]);
 }finally{ui.dom.window.close();}
});

test('migration previews and running tasks cannot apply configuration',async()=>{
 const ui=setupConfiguration();try{await openConfiguration(ui);ui.configuration.migration=true;ui.d.getElementById('configuration-check').click();await flush();assert.equal(ui.d.getElementById('configuration-save').disabled,true);assert.match(ui.d.getElementById('configuration-preview').textContent,/迁移计划/);ui.configuration.migration=false;ui.task.desired='RUNNING';ui.task.workerState='RUNNING';ui.d.getElementById('configuration-check').click();await flush();assert.equal(ui.d.getElementById('configuration-save').disabled,true);ui.d.getElementById('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();assert.equal(ui.calls.some(call=>call.method==='PUT'),false);}finally{ui.dom.window.close();}
});
for(const remote of [false,true])test((remote?'Ratis':'local')+' route cutover preview uses explicit confirmation and the durable cutover endpoint',async()=>{
 const ui=setupConfiguration(),fallback=ui.w.fetch;
 if(remote)Object.assign(ui.task,{ratisRemote:true,ownerNodeId:'a'});
 ui.configuration.deferPreview=async()=>({ok:true,json:async()=>({migrationRequired:true,routeCutoverAvailable:true,
  changedPaths:['/targets/0/tableRoutes/0/targetTable']})});
 let staged;
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/tasks/editable/configuration/route-cutover')return fallback(path,options);
  staged={method:options.method,request:options.headers['X-Request-ID'],body:JSON.parse(options.body)};
  return {ok:true,status:202,json:async()=>remote?{requestId:staged.request,phase:'QUEUED'}:ui.task};
 };
 try{
  await openConfiguration(ui);assert.equal(ui.d.getElementById('configuration-save').disabled,true);
  ui.d.getElementById('configuration-check').click();await flush();
  assert.match(ui.d.getElementById('configuration-preview').textContent,/移动已有目标表/);
  assert.doesNotMatch(ui.d.getElementById('configuration-preview').textContent,/结束业务事务/);
  assert.equal(ui.d.getElementById('configuration-save').textContent,'切换目标表路由');
  ui.d.getElementById('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.equal(staged.method,'POST');assert.equal(staged.body.expectedRevision,'revision-original');
  assert.equal(staged.body.expectedOwnerNodeId,remote?'a':undefined);
  assert.match(staged.request,/^ui_[a-f0-9]{32}$/);
  assert.match(ui.d.getElementById('notice').textContent,remote?/等待所属节点应用/:/路由切换已受理/);
 }finally{ui.dom.window.close();}
});

test('hash reshape preview tells the operator to drain application transactions and reads',async()=>{
 const ui=setupConfiguration();
 ui.configuration.deferPreview=async()=>({ok:true,json:async()=>({migrationRequired:true,routeCutoverAvailable:true,
  changedPaths:['/targets/0/tableRoutes/0/shardCount','/targets/0/tableRoutes/0/shardSchemas']})});
 try{
  await openConfiguration(ui);
  ui.d.getElementById('configuration-check').click();await flush();
  const guidance=ui.d.querySelector('#configuration-preview .callout.warning');
  assert.match(guidance.textContent,/结束业务事务.*暂停目标库的业务读写/);
  assert.equal(ui.d.getElementById('configuration-save').disabled,false);
 }finally{ui.dom.window.close();}
});

test('configuration submission reports a queued Ratis change without claiming it was applied',async()=>{
 const ui=setupConfiguration();try{
  await openConfiguration(ui);ui.configuration.queueSave=true;
  ui.d.getElementById('configuration-check').click();await flush();
  ui.d.getElementById('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.match(ui.d.getElementById('notice').textContent,/等待所属节点应用/);
  assert.equal(ui.task.revision,'revision-original');
 }finally{ui.dom.window.close();}
});

test('old preview responses cannot overwrite a newer editor draft',async()=>{
 const ui=setupConfiguration();try{await openConfiguration(ui);let resolve;ui.configuration.deferPreview=()=>new Promise(done=>resolve=done);ui.d.getElementById('configuration-check').click();await flush();const chunk=ui.d.querySelector('[data-configuration-number="chunkSize"]');chunk.value='77';chunk.dispatchEvent(new ui.w.Event('input'));resolve({ok:true,status:200,json:async()=>({migrationRequired:false,changedPaths:['old']})});await flush();assert.equal(ui.d.getElementById('configuration-save').disabled,true);assert.equal(JSON.parse(ui.d.getElementById('configuration-document').value).chunkSize,77);}finally{ui.dom.window.close();}
});

test('save retries retain the same request identity and restore requires reviewing changes',async()=>{
 const ui=setupConfiguration();try{await openConfiguration(ui);ui.d.getElementById('configuration-check').click();await flush();ui.configuration.failSave=true;ui.d.getElementById('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();assert.equal(ui.d.getElementById('configuration-save').disabled,false);ui.d.getElementById('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();const puts=ui.calls.filter(call=>call.method==='PUT');assert.equal(puts.length,2);assert.equal(puts[0].headers['X-Request-ID'],puts[1].headers['X-Request-ID']);assert.equal(puts[0].body,puts[1].body);await openConfiguration(ui);assert.equal(ui.d.querySelector('#configuration-history img'),null);ui.d.querySelector('#configuration-history button').click();await flush();assert.equal(ui.configuration.restoreCalls,0);assert.match(ui.d.getElementById('configuration-preview').textContent,/old-version/);ui.d.getElementById('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();assert.equal(ui.configuration.restoreCalls,1);}finally{ui.dom.window.close();}
});

test('logout and close fence late configuration responses and erase drafts',async()=>{
 const ui=setupConfiguration();try{await login(ui);let resolve;ui.configuration.deferRead=()=>new Promise(done=>resolve=done);[...ui.d.querySelectorAll('.detail-actions button')].find(button=>button.textContent==='配置和历史').click();await flush();ui.d.getElementById('logout').click();resolve({ok:true,status:200,json:async()=>({revision:'old',config:{source:{password:'should-never-reappear'}}})});await flush();assert.equal(ui.d.getElementById('configuration-dialog').open,false);assert.equal(ui.d.getElementById('configuration-document').value,'');assert.equal(ui.d.getElementById('configuration-fields').children.length,0);}finally{ui.dom.window.close();}
});


function auditPage(after=0,through=2,next=1){return{after,through,next,anchorSequence:0,anchorHash:'0'.repeat(64),previousHash:'a'.repeat(64),throughHash:'b'.repeat(64),lastSequence:through,lastHash:'b'.repeat(64),retentionEvents:1000,events:[{sequence:after+1,at:'2026-11-15T00:00:00Z',id:'audit-event',kind:'HTTP_END',action:'GET_CONFIGURATION',actorId:'<img src=x onerror=alert(1)>',actorRole:'ADMIN',taskId:'task',httpStatus:403,status:'REJECTED',code:'FORBIDDEN',correlation:'request'}]};}
test('the audit dialog uses shared task audit and can switch to local security events',async()=>{
 const ui=setup(),fallback=ui.w.fetch,requests=[];
 const reply=data=>({ok:true,status:200,json:async()=>data});
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/session'){
   const original=await fallback(path,options),identity=await original.json();
   return reply({...identity,ratisTaskCommands:true,nodeId:'a'});
  }
  if(path.startsWith('/api/nodes'))return reply({nodes:[],next:null});
  if(path.startsWith('/api/cluster/audit')||path.startsWith('/api/audit')){
   requests.push(path);
   const page=auditPage();
   if(path.startsWith('/api/cluster/'))page.events[0].kind='RATIS_COMMAND_ADMITTED';
   return reply(page);
  }
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('audit-nav').click();await flush();
  assert.equal(requests.at(-1),'/api/cluster/audit?type=OPERATION&order=desc&limit=100');
  assert.match(ui.d.getElementById('audit-events').textContent,/RATIS_COMMAND_ADMITTED/);
  const scope=ui.d.getElementById('audit-scope');scope.value='local';scope.dispatchEvent(new ui.w.Event('change'));await flush();
  assert.equal(requests.at(-1),'/api/audit?type=OPERATION&order=desc&limit=100');
  assert.match(ui.d.getElementById('audit-events').textContent,/HTTP_END/);
 }finally{ui.dom.window.close();}
});
test('audit permission, safe rendering, fixed-window pagination and page export',async()=>{
 for(const role of ['VIEWER','OPERATOR']){const ui=setup([],role);try{await login(ui);assert.equal(ui.d.getElementById('audit-nav').disabled,true);ui.d.getElementById('audit-nav').click();assert.equal(ui.d.getElementById('audit-view').classList.contains('hidden'),true);}finally{ui.dom.window.close();}}
 const ui=setup();try{await login(ui);const original=ui.w.fetch;ui.w.fetch=async(path,options)=>{if(path.startsWith('/api/audit')){ui.calls.push({path,...options});return{ok:true,status:200,json:async()=>path.includes('before=cursor%7E2')||path.includes('/export?')?auditPage(0,2,null):auditPage(0,2,'cursor~2')};}return original(path,options);};
  ui.d.getElementById('audit-nav').click();await flush();assert.equal(ui.d.getElementById('audit-view').classList.contains('hidden'),false);assert.match(ui.d.getElementById('audit-events').textContent,/<img src=x/);assert.equal(ui.d.querySelector('#audit-events img'),null);
  ui.d.getElementById('audit-next').click();await flush();assert.ok(ui.calls.some(call=>call.path==='/api/audit?type=OPERATION&order=desc&before=cursor%7E2&limit=100'));assert.equal(ui.d.getElementById('audit-next').disabled,true);
  let blobs=0;ui.w.URL.createObjectURL=()=>{blobs++;return'blob:audit';};ui.w.URL.revokeObjectURL=()=>{};ui.w.HTMLAnchorElement.prototype.click=function(){};ui.d.getElementById('audit-export').click();await flush();assert.equal(blobs,1);assert.equal(ui.calls.some(call=>call.path.startsWith('/api/audit/export?')),false);
  ui.d.getElementById('audit-chain-export').click();await flush();assert.equal(blobs,2);assert.ok(ui.calls.some(call=>call.path==='/api/audit/export?after=0&through=2&limit=100'));
  ui.d.getElementById('language').click();assert.match(ui.d.getElementById('page-title').textContent,/Security audit/);
 }finally{ui.dom.window.close();}
});
test('late audit responses after logout cannot restore security records',async()=>{
 const ui=setup();try{await login(ui);const original=ui.w.fetch;let resolve;ui.w.fetch=(path,options)=>path.startsWith('/api/audit')?new Promise(done=>resolve=done):original(path,options);ui.d.getElementById('audit-nav').click();await flush();ui.d.getElementById('logout').click();resolve({ok:true,status:200,json:async()=>auditPage()});await flush();assert.equal(ui.d.getElementById('audit-view').classList.contains('hidden'),true);assert.equal(ui.d.getElementById('audit-events').textContent,'');assert.equal(ui.d.getElementById('audit-window').textContent,'');}finally{ui.dom.window.close();}
});
test('audit applies combined server filters and displays structured SQL without a chain proof',async()=>{
 const ui=setup(),fallback=ui.w.fetch,requests=[];
 ui.w.fetch=async(path,options)=>{
  if(!path.startsWith('/api/audit'))return fallback(path,options);
  requests.push(path);
  return {ok:true,status:200,json:async()=>path.includes('actor=alice')?{
   after:0,through:10,next:null,filtered:true,
   events:[{sequence:2,at:'2026-11-27T11:00:00Z',kind:'HTTP_END',actorId:'alice',action:'EXECUTE_NATIVE_SQL',
    sql:{statement:'SELECT * FROM ?',returnedRows:2,outcome:'EXECUTED',executor:'node-a'}}]
  }:auditPage()};
 };
 try{
  await login(ui);ui.d.getElementById('audit-nav').click();await flush();
  const filters=ui.d.getElementById('audit-filters');filters.elements.actor.value='alice';filters.elements.node.value='node-a';
  filters.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.match(requests.at(-1),/actor=alice&node=node-a/);
  assert.match(ui.d.getElementById('audit-window').textContent,/筛选结果/);
  assert.match(ui.d.getElementById('audit-events').textContent,/SELECT \* FROM \?/);
  assert.match(ui.d.getElementById('audit-events').textContent,/返回行数 · 2/);
 }finally{ui.dom.window.close();}
});

test('SQL audit toggle finds executions and shows their summaries immediately',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 const paths=[];
 ui.w.fetch=async(path,options)=>{
  if(!path.startsWith('/api/audit'))return fallback(path,options);
  paths.push(path);
  const template=auditPage(0,20,null);
  const page=path.includes('type=SQL_EXECUTION')?{...template,filtered:true,events:[{
   kind:'HTTP_END',action:'EXECUTE_NATIVE_SQL',subjectId:'reports',actorId:'test-user',
   sql:{statement:'SELECT ?',elapsedMillis:3,returnedRows:1},sequence:5,at:'2026-12-10T00:00:00Z'
  }]}:template;
  return {ok:true,status:200,json:async()=>page};
 };
 try{
  await login(ui);
  ui.d.getElementById('audit-nav').click();await flush();
  const toggle=ui.d.getElementById('audit-sql-only');
  assert.equal(toggle.textContent,'只看 SQL 执行');
  toggle.click();await flush();
  assert.equal(toggle.getAttribute('aria-pressed'),'true');
  assert.match(paths.at(-1),/type=SQL_EXECUTION/);
  const result=ui.d.getElementById('audit-events');
  assert.match(result.textContent,/reports/);
  assert.match(result.textContent,/SELECT \?/);
  assert.match(result.textContent,/返回行数 · 1/);
  assert.equal(result.querySelector('details').open,true);
  toggle.click();await flush();
  assert.match(paths.at(-1),/type=OPERATION/);
 }finally{ui.dom.window.close();}
});

test('an administrator opens the pending SQL request from data-change audit and approves it in the shared dialog',async()=>{
 const ui=setup(),fallback=ui.w.fetch,decisions=[];
 const reply=data=>({ok:true,status:200,json:async()=>data});
 let intent={id:'request-id',version:1,state:'PROPOSED',proposer:'member',canApprove:true,
  reviewedSql:{operation:'UPDATE',database:'postgres',sql:"UPDATE report SET status='ready'"}};
 ui.w.eval(await readFile(new URL('workspace-writes.js',root),'utf8'));
 ui.w.fetch=async(path,options)=>{
  if(path.startsWith('/api/audit?')){
   const events=[{sequence:10,at:'2026-12-13T00:00:00Z',kind:'WORKSPACE_WRITE_FINISHED',action:'PROPOSE_WORKSPACE_WRITE',
    code:'WORKSPACE_WRITE_PROPOSED',subjectId:'orders',correlation:'request-id',actorId:'member'}];
   if(decisions.length)events.unshift({sequence:11,at:'2026-12-13T00:00:01Z',kind:'WORKSPACE_WRITE_FINISHED',
    action:'APPROVE_WORKSPACE_WRITE',code:'WORKSPACE_WRITE_APPROVED',status:'FINISHED',
    subjectId:'orders',correlation:'request-id',actorId:'admin',actorDisplayName:'审批值班员'});
   return reply({...auditPage(0,11,null),events});
  }
  if(path==='/api/v1/connections/orders/write-intents/request-id'){
   if(options?.method==='POST'){
    decisions.push(JSON.parse(options.body));
    intent={...intent,version:2,state:'APPROVED',approver:'admin'};
   }
   return reply(intent);
  }
  const response=await fallback(path,options);
  if(path==='/api/session'&&response.ok)return reply({...await response.json(),workspaceWritesAvailable:true});
  return response;
 };
 try{
  await login(ui);
  ui.d.getElementById('audit-nav').click();await flush();
  ui.d.getElementById('audit-workspace-changes').click();await flush();
  const review=[...ui.d.querySelectorAll('#audit-events button')].find(button=>button.textContent==='打开变更申请');
  assert(review);
  review.click();await flush();
  const dialog=ui.d.getElementById('workspace-writes-panel').closest('dialog');
  assert(dialog.open);
  assert.equal(dialog.querySelector('pre').textContent,intent.reviewedSql.sql);
  assert.equal(dialog.querySelector('details').open,true);
  ui.w.confirm=()=>true;
  dialog.querySelector('[data-writing-label=writingApprove]').click();await flush();
  assert.deepEqual(decisions,[{expectedVersion:1,action:'APPROVE'}]);
  assert.match(dialog.textContent,/已批准/);
  assert.equal(dialog.querySelector('[data-writing-label=writingExecute]'),null);
  const approval=ui.d.querySelector('#audit-events tbody tr');
  assert.match(approval.textContent,/审批值班员.*批准变更.*已批准/s);
  assert(approval.querySelector('button[aria-haspopup=dialog]'));
 }finally{ui.dom.window.close();}
});

test('an auditor lands on security audit and sees only summaries and exports',async()=>{
 const ui=setup([],'AUDITOR',{ratisTaskCommands:true}),fallback=ui.w.fetch;
 const requests=[];
 ui.w.fetch=async(path,options)=>{
  requests.push(path);
  if(path.startsWith('/api/cluster/audit'))return {ok:true,status:200,json:async()=>({
   ...auditPage(0,20,null),events:[{id:'cd8de6f7-d5a8-49a7-9ec5-946435fbfdfa',sequence:20,kind:'HTTP_END',
    originNodeId:'node-b',action:'EXECUTE_NATIVE_SQL',actorId:'source-operator',at:'2026-12-10T00:00:00Z',
    sql:{statement:'SELECT ?',elapsedMillis:5,returnedRows:1}}]
  })};
  return fallback(path,options);
 };
 try{
  await login(ui);await flush();
  assert.equal(ui.d.getElementById('page-title').textContent,'安全审计');
  assert.equal(ui.d.getElementById('audit-view').classList.contains('hidden'),false);
  const visible=[...ui.d.querySelectorAll('nav .nav')].filter(button=>!button.classList.contains('hidden')).map(button=>button.id);
  assert.deepEqual(visible,['audit-nav']);
  assert.equal(ui.d.getElementById('new-task').classList.contains('hidden'),true);
  assert.equal(ui.d.getElementById('import-task').classList.contains('hidden'),true);
  assert.match(ui.d.getElementById('audit-events').textContent,/source-operator/);
  assert.equal(ui.d.querySelector('.audit-original-sql'),null);
  assert.equal(ui.d.getElementById('audit-export').disabled,false);
  assert.equal(ui.d.getElementById('audit-chain-export').disabled,false);
  assert(requests.some(path=>path.startsWith('/api/cluster/audit?')));
  assert(requests.every(path=>!/^\/api\/(?:tasks|connections|capabilities|nodes)/.test(path)));
 }finally{ui.dom.window.close();}
});

test('audit opens original SQL and execution results without putting values in the list',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 const id='cd8de6f7-d5a8-49a7-9ec5-946435fbfdfa';
 const statement="UPDATE reports SET label = '<b>literal</b>' RETURNING label";
 const requests=[];
 ui.w.fetch=async(path,options)=>{
  if(!path.startsWith('/api/audit'))return fallback(path,options);
  requests.push(path);
  if(path==='/api/audit/sql-details/'+id)return {ok:true,status:200,json:async()=>({
   statement,results:[{columns:['label','optional'],rows:[['<b>literal</b>',null]]},{columns:[],rows:[],affectedRows:2}],
   previewLimited:true,moreResults:false
  })};
  return {ok:true,status:200,json:async()=>({...auditPage(0,20,null),events:[{
   id,kind:'HTTP_END',action:'EXECUTE_NATIVE_SQL',subjectId:'reports',actorId:'test-user',httpStatus:200,
   sql:{statement:'UPDATE ? SET ? = ? RETURNING ?',elapsedMillis:5,returnedRows:1},sequence:5,at:'2026-12-10T00:00:00Z'
  }]})};
 };
 try{
  await login(ui);
  ui.d.getElementById('audit-nav').click();await flush();
  ui.d.getElementById('audit-sql-only').click();await flush();
  assert.doesNotMatch(ui.d.getElementById('audit-events').textContent,/literal/);
  assert.equal(requests.filter(path=>path.includes('sql-details')).length,0);
  const original=ui.d.querySelector('.audit-original-sql');
  assert.equal(original.closest('details'),null);
  assert.equal(ui.d.querySelector('#audit-events pre').closest('details').open,false);
  original.click();await flush();
  const dialog=ui.d.querySelector('.audit-sql-detail-dialog[open]');
  assert.equal(dialog.querySelector('pre').textContent,statement);
  assert.deepEqual([...dialog.querySelectorAll('tbody td')].map(cell=>cell.textContent),['<b>literal</b>','NULL']);
  assert.equal(dialog.querySelector('tbody b'),null);
  assert.match(dialog.textContent,/影响行数 · 2/);
  assert.match(dialog.textContent,/已达到预览上限/);
  dialog.querySelector('button').click();
  assert.equal(ui.d.querySelector('.audit-sql-detail-dialog'),null);
 }finally{ui.dom.window.close();}
});

test('audit opens the submitted SQL on a proposal with no execution duration',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 const id='4a90aa83-69aa-4265-8a66-28e99680762e';
 const statement="-- original draft\nDELETE FROM business.stock WHERE id=7 AND note='before';";
 const requests=[];
 ui.w.fetch=async(path,options)=>{
  if(!path.startsWith('/api/audit'))return fallback(path,options);
  requests.push(path);
  if(path==='/api/audit/sql-details/'+id)return {ok:true,status:200,json:async()=>({statement,results:[]})};
  return {ok:true,status:200,json:async()=>({...auditPage(0,20,null),events:[{
   id,kind:'WORKSPACE_WRITE_FINISHED',action:'PROPOSE_WORKSPACE_WRITE',code:'WORKSPACE_WRITE_PROPOSED',
   subjectId:'reports',actorId:'test-user',sql:{statement:'DELETE',outcome:'PROPOSED'},sequence:5,at:'2026-12-10T00:00:00Z'
  }]})};
 };
 try{
  await login(ui);
  ui.d.getElementById('audit-nav').click();await flush();
  assert.doesNotMatch(ui.d.getElementById('audit-events').textContent,/original draft/);
  assert(!requests.some(path=>path.includes('sql-details')));
  ui.d.querySelector('.audit-original-sql').click();await flush();
  const dialog=ui.d.querySelector('.audit-sql-detail-dialog[open]');
  assert.equal(dialog.querySelector('pre').textContent,statement);
  assert.doesNotMatch(dialog.textContent,/事务结果/);
 }finally{ui.dom.window.close();}
});

test('audit shows approved write parameters and separates the JDBC count from rollback',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 ui.w.eval(await readFile(new URL('workspace-writes.js',root),'utf8'));
 const id='181897f7-fa12-418a-a391-b19439889365';
 const statement='UPDATE ONLY "business"."stock" SET "note" = ?::pg_catalog.text';
 ui.w.fetch=async(path,options)=>{
  if(!path.startsWith('/api/audit'))return fallback(path,options);
  if(path==='/api/audit/sql-details/'+id)return {ok:true,status:200,json:async()=>({
   statement,results:[],previewLimited:false,moreResults:false,
   write:{outcome:'ROLLED_BACK',code:'WORKSPACE_WRITE_CONSTRAINT_FAILED',statementAffectedRows:1,
    failure:{sqlState:'23502',schema:'business',table:'stock',column:'note'},
    parameters:[{type:'BIGINT',value:'9223372036854775807'},{type:'TEXT',value:null}]}
  })};
  return {ok:true,status:200,json:async()=>({...auditPage(0,20,null),events:[{
   id,kind:'WORKSPACE_WRITE_FINISHED',action:'EXECUTE_WORKSPACE_WRITE',subjectId:'reports',actorId:'test-user',
   sql:{statement:'UPDATE ? SET ?',outcome:'ROLLED_BACK',elapsedMillis:5,affectedRows:0},sequence:5,at:'2026-12-10T00:00:00Z'
  }]})};
 };
 try{
  await login(ui);
  ui.d.getElementById('audit-nav').click();await flush();
  assert.equal(ui.d.querySelector('#audit-events .badge').textContent,'已回滚');
  ui.d.querySelector('.audit-original-sql').click();await flush();
  const dialog=ui.d.querySelector('.audit-sql-detail-dialog[open]');
  assert.equal(dialog.querySelector('pre').textContent,statement);
  assert.match(dialog.textContent,/事务结果 · 已回滚/);
  assert.match(dialog.textContent,/stock\.note 收到了 NULL，违反非空约束（SQLSTATE 23502）。.*SQLSTATE23502.*字段note/s);
  assert.match(dialog.textContent,/语句返回的影响行数 · 1/);
  assert.deepEqual([...dialog.querySelectorAll('tbody td')].map(cell=>cell.textContent),
   ['1','BIGINT','9223372036854775807','2','TEXT','NULL']);
 }finally{ui.dom.window.close();}
});

test('cluster audit opens original SQL using the shared event sequence',async()=>{
 const ui=setup([],'ADMIN',{ratisTaskCommands:true}),fallback=ui.w.fetch;
 const requests=[];
 const sequence=537;
 const statement="SELECT 'value from a different node'";
 const id='6b6f46f7-d5a8-49a7-9ec5-946435fbfdfa';
 ui.w.fetch=async(path,options)=>{
  if(!path.startsWith('/api/cluster/audit'))return fallback(path,options);
  requests.push(path);
  if(path==='/api/cluster/audit/sql-details/'+sequence)return {ok:true,status:200,json:async()=>({statement,results:[]})};
  return {ok:true,status:200,json:async()=>({...auditPage(0,sequence,null),events:[{
   id,sequence,originNodeId:'node-b',at:'2026-12-10T00:00:00Z',kind:'HTTP_END',action:'EXECUTE_NATIVE_SQL',
   actorId:'test-user',sql:{statement:'SELECT ?',elapsedMillis:2,returnedRows:1}
  }]})};
 };
 try{
  await login(ui);
  ui.d.getElementById('audit-nav').click();await flush();
  assert.match(ui.d.getElementById('audit-events').textContent,/SELECT \?/);
  ui.d.querySelector('.audit-original-sql').click();await flush();
  assert.equal(requests.at(-1),'/api/cluster/audit/sql-details/'+sequence);
  assert.equal(ui.d.querySelector('.audit-sql-detail-dialog pre').textContent,statement);
 }finally{ui.dom.window.close();}
});

test('ordinary audit reads as actor, action, target and result with technical detail available',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 const paths=[];
 ui.w.fetch=async(path,options)=>{
  if(!path.startsWith('/api/audit'))return fallback(path,options);
  paths.push(path);
  const events=[{
   kind:'HTTP_END',action:'POST_TASK_ACTION_PAUSE',taskId:'orders',actorId:'operator-a',actorDisplayName:'值班运维',actorRole:'OPERATOR',
   sequence:5,at:'2026-12-10T08:30:00Z',httpStatus:202,correlation:'request-42'
  },{
   kind:'ACCOUNT_COMMITTED',action:'ACCOUNT_UPDATE',subjectId:'reader-a',actorId:'admin-a',actorRole:'ADMIN',
   sequence:4,at:'2026-12-10T08:29:00Z',status:'COMMITTED'
  }];
  return {ok:true,status:200,json:async()=>({...auditPage(0,5,null),events})};
 };
 try{
  await login(ui);
  ui.d.getElementById('audit-nav').click();await flush();
  assert.match(paths.at(-1),/type=OPERATION/);
  const root=ui.d.getElementById('audit-events');
  const [pause,update]=root.querySelectorAll('tbody tr');
  assert.equal(pause.querySelector('time').dateTime,'2026-12-10T08:30:00Z');
  assert.match(pause.cells[1].textContent,/值班运维.*operator-a/);
  assert.match(update.cells[1].textContent,/admin-a/);
  assert.equal(pause.cells[2].textContent,'暂停任务');
  assert.match(pause.cells[3].textContent,/orders.*任务/);
  assert.equal(pause.cells[4].querySelector('.badge').textContent,'已受理');
  const details=pause.querySelector('details');
  assert.equal(details.open,false);
  assert.match(details.textContent,/request-42/);
  assert.match(details.textContent,/POST_TASK_ACTION_PAUSE/);
  details.open=true;
  ui.w.RivomeshAudit.render();
  assert.equal(root.querySelector('.audit-event-details'),details);
  assert.equal(details.open,true);
  ui.d.getElementById('audit-reload').click();await flush();
  assert.equal(root.querySelector('.audit-event-details').open,true);
  assert.equal(update.cells[2].textContent,'修改账号');
  assert.match(update.cells[3].textContent,/reader-a.*账号/);
  assert.equal(ui.d.getElementById('last-refresh'),null);
  ui.d.getElementById('audit-all-events').click();await flush();
  assert.doesNotMatch(paths.at(-1),/type=/);
  ui.d.getElementById('language').click();
  assert.equal(root.querySelector('tbody tr').cells[2].textContent,'Pause task');
 }finally{ui.dom.window.close();}
});

test('audit filters by an event-time name and switches to the stable account ID',async()=>{
 const ui=setup();try{
  await login(ui);
  const original=ui.w.fetch;
  const event={sequence:1,id:'named-audit',at:'2026-12-12T10:00:00Z',kind:'ACCOUNT_COMMITTED',
   action:'ACCOUNT_DIRECT_GRANTS_SAVE',subjectId:'reader-a',actorId:'admin-a',actorDisplayName:'原值班员',
   actorNameSource:'EVENT',status:'COMMITTED',authorizationChange:{source:'DIRECT',permissions:['WORKSPACE_READ'],
    grantScopes:{WORKSPACE_READ:{before:{scope:'NONE'},after:{scope:'SELECTED',resources:{count:1,ids:['orders']}}}}}};
  ui.w.fetch=async(path,options)=>{
   if(!path.startsWith('/api/audit?'))return original(path,options);
   ui.calls.push({path,...options});
   return {ok:true,status:200,json:async()=>({...auditPage(0,1,null),events:[event]})};
  };
  ui.d.getElementById('audit-nav').click();await flush();
  const form=ui.d.getElementById('audit-filters');
  form.elements.namedItem('actorName').value='原值班';
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const search=ui.calls.filter(call=>call.path.startsWith('/api/audit?')).at(-1).path;
  assert.equal(new URL(search,'https://example.test').searchParams.get('actorName'),'原值班');
  const result=ui.d.getElementById('audit-events');
  const account=[...result.querySelectorAll('button')].find(button=>button.textContent==='admin-a');
  assert.ok(account);
  assert.match(result.textContent,/原值班员/);
  assert.match(result.textContent,/直接授权/);
  assert.match(result.textContent,/WORKSPACE_READ.*orders/);
  account.click();await flush();
  const refilter=new URL(ui.calls.filter(call=>call.path.startsWith('/api/audit?')).at(-1).path,'https://example.test');
  assert.equal(refilter.searchParams.get('actor'),'admin-a');
  assert.equal(refilter.searchParams.has('actorName'),false);
  assert.equal(form.elements.namedItem('actorName').value,'');
 }finally{ui.dom.window.close();}
});

test('audit export refuses a changed retention boundary',async()=>{
 const ui=setup();try{await login(ui);const original=ui.w.fetch;ui.w.fetch=async(path,options)=>path.startsWith('/api/audit')?{ok:true,status:200,json:async()=>path.includes('/export')?{...auditPage(),after:1}:auditPage()}:original(path,options);ui.d.getElementById('audit-nav').click();await flush();let blobs=0;ui.w.URL.createObjectURL=()=>{blobs++;return'blob:bad';};ui.d.getElementById('audit-chain-export').click();await flush();assert.equal(blobs,0);assert.match(ui.d.getElementById('audit-error').textContent,/窗口已变化/);}finally{ui.dom.window.close();}
});


test('scoped session displays exact grant count and clears grants on logout',async()=>{
 const ui=setup([], 'OPERATOR');try{const original=ui.w.fetch;ui.w.fetch=async(path,options)=>{const response=await original(path,options);return path==='/api/session'&&response.ok?{...response,json:async()=>({...await response.json(),id:'scoped-user',taskScope:['sales-migration','orders-migration']})}:response;};await login(ui);assert.match(ui.d.getElementById('session-info').textContent,/限定任务数 2/);assert.match(ui.d.getElementById('task-list').textContent,/暂无可见任务/);assert.equal(ui.d.getElementById('session-info').title,'sales-migration, orders-migration');ui.d.getElementById('language').click();assert.match(ui.d.getElementById('session-info').textContent,/Granted tasks 2/);ui.d.getElementById('logout').click();assert.equal(ui.d.getElementById('session-info').title,'');assert.equal(ui.d.getElementById('session-info').textContent,'');}finally{ui.dom.window.close();}
});


test('Hive cache failure explains safe recovery in both languages',async()=>{
 const task={id:'hive-cache',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',sourceCluster:'source',sourceDatabase:'sales',targetSchema:'copy',status:{run_state:'RUNNING',lastSequence:4,subscriptions:[{id:'warehouse',state:'PAUSED',acknowledged:3,errorGeneration:1,errorCode:'HIVE_QUERY_CACHE_DISABLED_REQUIRED'}]},statusAvailable:true,operations:[]};
 const ui=setup([task]);try{await login(ui);assert.match(ui.d.querySelector('.subscription-card').textContent,/服务端默认和所有读取会话/);assert.match(ui.d.querySelector('.subscription-card').textContent,/不要重置断点/);ui.d.getElementById('language').click();assert.match(ui.d.querySelector('.subscription-card').textContent,/server default and every reader/);assert.match(ui.d.querySelector('.subscription-card').textContent,/Do not reset checkpoints/);ui.d.getElementById('new-task').click();const form=ui.d.getElementById('create-form');form.elements.targetType.value='HIVE';form.elements.targetType.dispatchEvent(new ui.w.Event('change'));assert.match(ui.d.getElementById('primary-messaging').querySelector('p').textContent,/hive.query.results.cache.enabled=false/);}finally{ui.dom.window.close();}
});

function setupAccounts(mode='MANAGED'){
 const ui=setup(),base=ui.w.fetch;let revision=1;const control={lose:false,defer:null,calls:0,invalidate:false,shared:false};let page={mode,revision:'accounts-1',version:1,users:[{id:'test-user',role:'ADMIN',enabled:true,deleted:false,taskIds:null},{id:'limited',role:'VIEWER',enabled:true,deleted:false,taskIds:['future-task']}]};
 ui.w.fetch=async(path,options={})=>{
  if(!path.startsWith('/api/accounts'))return base(path,options);ui.calls.push({path,...options});if(!options.method&&control.defer)return control.defer();
  if(options.method){
   control.calls++;
   if(control.lose){control.lose=false;throw new Error('Lost response');}
   if(control.reject)return{ok:false,status:409,json:async()=>({code:control.reject})};
   const body=JSON.parse(options.body);
   if(control.invalidate){ui.browser.authenticated=false;if(path.endsWith('/token'))ui.browser.token=body.token;}
   page={...page,mode:'MANAGED',revision:'accounts-'+(++revision),version:revision};
   if(path==='/api/accounts'&&options.method==='POST')page.users=[...page.users,{...body,token:undefined,enabled:true,deleted:false}];
   if(path.endsWith('/external-identity')){
    const user=page.users.find(user=>user.id===path.split('/')[3]);
    if(options.method==='PUT')user.externalIdentity={issuer:body.issuer,subjectSha256:'a'.repeat(64)};
    else delete user.externalIdentity;
   }
  }
  return{ok:true,status:200,json:async()=>structuredClone({...page,authority:control.shared?'SHARED':'LOCAL',
   externalIdentityIssuer:control.externalIssuer,organizationLoginRecoveryAvailable:control.recoverOrganization,users:[...page.users,...(control.extraUsers??[])].map(user=>user.id==='limited'&&control.nodeIds!==undefined?{...user,nodeIds:control.nodeIds}:user)})};
 };return Object.assign(ui,{accounts:control});
}
async function openAccounts(ui){await login(ui);ui.d.getElementById('accounts-nav').click();await flush();}
function accountAction(ui,label){
 const card=ui.d.querySelectorAll('#accounts-list .subscription-card')[1];
 return [...card.querySelectorAll('button')].find(button=>button.textContent===label);
}
function submitAccount(ui){ui.d.getElementById('account-form').dispatchEvent(new ui.w.Event('submit',{cancelable:true,bubbles:true}));}

test('an administrator can explicitly restore enrollment for a specific organization identity',async()=>{
 const ui=setupAccounts();
 try{
  ui.accounts.externalIssuer='https://identity.example.test';
  ui.accounts.recoverOrganization=true;
  ui.accounts.extraUsers=[
   {id:'org-deleted',displayName:'Former organization member',role:'MEMBER',enabled:false,deleted:true,organizationEnrolled:true,organizationLoginRecovery:true},
   {id:'org-unlinked',displayName:'Unknown historical identity',role:'MEMBER',enabled:false,deleted:true,organizationEnrolled:true},
   {id:'org-enabled',displayName:'Current organization member',role:'MEMBER',enabled:true,organizationEnrolled:true},
   {id:'org-disabled',displayName:'Disabled organization member',role:'MEMBER',enabled:false,organizationEnrolled:true},
   {id:'local-deleted',displayName:'Former local member',role:'MEMBER',enabled:false,deleted:true}
  ];
  await openAccounts(ui);
  const byId=id=>ui.d.getElementById(id);
  assert.ok(byId('accounts-list').querySelector('[data-organization-status=accountOrganizationNoRecovery]'));
  assert.ok(byId('accounts-list').querySelector('[data-organization-status=accountOrganizationUnbound]'));
  assert.ok(byId('accounts-list').querySelector('[data-organization-status=accountOrganizationDisabled]'));
  ui.accounts.recoverOrganization=false;
  byId('accounts-reload').click();await flush();
  assert.match(byId('accounts-list').querySelector('[data-organization-status=accountOrganizationRecoveryNeedsProvider]').textContent,
   /启用组织登录和首登登记后可恢复/);
  assert.equal([...byId('accounts-list').querySelectorAll('button')].some(button=>button.textContent==='恢复组织登录'),false);
  ui.accounts.recoverOrganization=true;
  byId('accounts-reload').click();await flush();
  const restore=[...byId('accounts-list').querySelectorAll('button')].filter(button=>button.textContent==='恢复组织登录');
  assert.equal(restore.length,1);
  assert.match(restore[0].closest('section').textContent,/Former organization member/);
  assert.match(restore[0].closest('section').textContent,/支持直接确认恢复/);
  assert.doesNotMatch(ui.d.querySelector('#account-directory .account-toolbar').textContent,/恢复组织登录/);
  restore[0].click();
  assert.equal(byId('account-dialog').open,true);
  assert.equal(byId('account-organization-recovery-record').textContent,'Former organization member');
  assert.equal(byId('account-external-bind').classList.contains('hidden'),true);
  assert.equal(byId('account-save').textContent,'确认恢复');
  assert.equal(ui.accounts.calls,0);
  submitAccount(ui);await flush();
  const request=ui.calls.find(call=>call.path==='/api/accounts/org-deleted/organization-login-recovery');
  assert.equal(request.method,'POST');
  assert.deepEqual(JSON.parse(request.body),{expectedRevision:'accounts-1',issuer:ui.accounts.externalIssuer,confirmed:true});
  assert.equal(byId('account-dialog').open,false);
 }finally{ui.dom.window.close();}
});

test('organization sign-in imports a selected public JWKS key without sending the pasted document',async()=>{
 const ui=setupAccounts(),fallback=ui.w.fetch;
 Object.defineProperty(ui.w.crypto,'subtle',{value:webcrypto.subtle});
 const reply=body=>({ok:true,status:200,json:async()=>body});
 const profile={enabled:true,revision:'provider-1',issuer:'https://identity.example.test',
  authorizationEndpoint:'https://identity.example.test/authorize',tokenEndpoint:'https://identity.example.test/token',
  clientId:'console',secretConfigured:true,supportsBackChannelLogout:false,
  callbackUrl:'https://console.example.test/auth/oidc/callback'};
 let posted;
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/oidc/settings'){
   if(options.method==='PUT')posted=JSON.parse(options.body);
   return reply(profile);
  }
  const response=await fallback(path,options);
  if(path==='/api/accounts'&&response.ok)return reply({...await response.json(),oidcConfiguration:true});
  return response;
 };
 const {publicKey,privateKey}=generateKeyPairSync('rsa',{modulusLength:2048});
 const key={...publicKey.export({format:'jwk'}),kid:'maxkey_sig',alg:'RS256',use:'sig'};
 const spki=publicKey.export({type:'spki',format:'der'}).toString('base64');
 try{
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  byId('system-settings-nav').click();await flush();
  assert.equal(byId('system-settings-view').classList.contains('hidden'),false);
  assert.equal(byId('accounts-view').contains(byId('accounts-oidc')),false);
  byId('settings-tab-session').click();
  assert.equal(byId('settings-panel-session').hidden,false);
  assert.equal(byId('settings-panel-organization').hidden,true);
  byId('settings-tab-session').dispatchEvent(new ui.w.KeyboardEvent('keydown',{key:'ArrowRight',bubbles:true,cancelable:true}));
  assert.equal(byId('settings-tab-organization').getAttribute('aria-selected'),'true');
  assert.equal(ui.d.activeElement,byId('settings-tab-organization'));
  assert.equal(byId('settings-panel-organization').hidden,false);
  assert.equal(byId('settings-panel-session').hidden,true);
  await flush();
  assert.equal(byId('system-settings-organization-reload').disabled,false);
  const form=byId('accounts-oidc-form'),fields=form.elements;
  const callback=byId('accounts-oidc-routes').textContent;
  assert.match(callback,/\/auth\/oidc\/callback$/);
  for(const [protocol,method] of [['OIDC','GET'],['OAUTH2','GET'],['CAS','GET'],['SAML','POST'],
   ['JWT','POST'],['TOKEN_BASED','POST'],['FORM_BASED','POST']]){
   fields.protocol.value=protocol;
   fields.protocol.dispatchEvent(new ui.w.Event('change'));
   assert.equal(byId('accounts-oidc-routes').textContent,callback);
   assert.match(byId('organization-callback-help').textContent,new RegExp(method));
   assert.equal(fields.enrollOnFirstSignIn.disabled,protocol==='FORM_BASED');
  }
  fields.protocol.value='OIDC';
  fields.protocol.dispatchEvent(new ui.w.Event('change'));
  const input=byId('accounts-oidc-jwks-input'),result=byId('accounts-oidc-jwks-result');
  const trigger=()=>byId('accounts-oidc-jwks-import').onclick();
  input.value=JSON.stringify({keys:[key,{...key,kid:'other_sig'}]});
  await trigger();
  assert.match(result.textContent,/多个可用密钥/);
  assert.equal(fields.rsaPublicKey.value,'');
  fields.keyId.value=key.kid;
  input.value=JSON.stringify({keys:[{...privateKey.export({format:'jwk'}),kid:key.kid}]});
  await trigger();
  assert.match(result.textContent,/仅接受公开/);
  assert.equal(fields.rsaPublicKey.value,'');
  input.value=JSON.stringify({keys:[key,{...key,kid:'other_sig'}]});
  await trigger();
  assert.equal(fields.keyId.value,key.kid);
  assert.equal(fields.rsaPublicKey.value,spki);
  assert.equal(input.value,'');
  assert.equal(posted,undefined);
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.deepEqual(posted,{enabled:true,expectedRevision:profile.revision,issuer:profile.issuer,
   authorizationEndpoint:profile.authorizationEndpoint,tokenEndpoint:profile.tokenEndpoint,
   clientId:profile.clientId,keyId:key.kid,rsaPublicKey:spki,backChannelLogout:false});
  profile.enrollOnFirstSignIn=true;
  byId('system-settings-organization-reload').click();await flush();
  assert.equal(fields.enrollOnFirstSignIn.checked,true);
  fields.enrollOnFirstSignIn.click();
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.equal('enrollOnFirstSignIn' in posted,false);
  fields.enrollOnFirstSignIn.click();
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.equal(posted.enrollOnFirstSignIn,true);
  fields.enrollOnFirstSignIn.checked=false;
  fields.protocol.value='CAS';fields.protocol.dispatchEvent(new ui.w.Event('change'));
  assert.equal(fields.clientId.disabled,true);
  assert.equal(fields.tokenEndpoint.required,true);
  assert.match(byId('setting-help-protocol').textContent,/CAS/);
  assert.match(byId('setting-help-tokenEndpoint').textContent,/serviceValidate/);
  fields.tokenEndpoint.value=profile.issuer+'/sign/authz/cas/p3/serviceValidate';
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.deepEqual(posted,{enabled:true,expectedRevision:profile.revision,protocol:'CAS',issuer:profile.issuer,
   authorizationEndpoint:profile.authorizationEndpoint,tokenEndpoint:profile.issuer+'/sign/authz/cas/p3/serviceValidate',
   backChannelLogout:false});
  fields.protocol.value='TOKEN_BASED';fields.protocol.dispatchEvent(new ui.w.Event('change'));
  assert.equal(fields.maxKeyTokenKey.disabled,true);
  assert.equal(form.querySelector('[name="maxKeyCompatibility"]'),null);
  assert.equal(fields.maxKeyAuthorizationEndpoint.required,false);
  assert.equal(fields.maxKeyTicketEndpoint.disabled,true);
  assert.equal(fields.userInfoEndpoint.disabled,true);
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.equal(posted.protocol,'TOKEN_BASED');
  assert.equal('maxKeyAuthorizationEndpoint' in posted,false);
  assert.equal('maxKeyTokenKey' in posted,false);
  fields.maxKeyAuthorizationEndpoint.value=profile.issuer+'/sign/authz/oauth/v20/authorize';
  fields.maxKeyAuthorizationEndpoint.dispatchEvent(new ui.w.Event('input'));
  assert.equal(fields.maxKeyTicketEndpoint.required,true);
  fields.tokenEndpoint.value=profile.issuer+'/sign/authz/oauth/v20/token';
  fields.tokenEndpoint.dispatchEvent(new ui.w.Event('input'));
  assert.equal(fields.maxKeyTokenKey.disabled,false);
  assert.equal(fields.maxKeyTokenKey.required,true);
  assert.equal(fields.maxKeyTicketEndpoint.required,false);
  assert.equal(fields.userInfoEndpoint.required,false);
  assert.match(byId('organization-callback-help').textContent,/POST/);
  fields.authorizationEndpoint.value=profile.issuer+'/sign/authz/tokenbased/fixture';
  fields.maxKeyAuthorizationEndpoint.value=profile.authorizationEndpoint;
  fields.tokenEndpoint.value=profile.tokenEndpoint;
  fields.maxKeyTicketEndpoint.value=profile.issuer+'/sign/onlineticket/validate';
  fields.userInfoEndpoint.value=profile.issuer+'/sign/api/connect/v10/userinfo';
  fields.maxKeyTokenKey.value='fixtureKey123456';
  fields.clientSecret.value='fixture-client-secret';
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.equal(posted.protocol,'TOKEN_BASED');
  assert.equal(posted.maxKeyTokenKey,'fixtureKey123456');
  assert.equal(posted.maxKeyTicketEndpoint,profile.issuer+'/sign/onlineticket/validate');
  assert.equal(posted.maxKeyAuthorizationEndpoint,profile.authorizationEndpoint);
  assert.equal(posted.backChannelLogout,false);
  assert.equal(fields.maxKeyTokenKey.value,'');
  fields.enabled.click();
  assert.equal(fields.enrollOnFirstSignIn.disabled,true);
 }finally{ui.dom.window.close();}
});

test('an administrator binds and revokes an organization identity with the current directory revision and CSRF',async()=>{
 const ui=setupAccounts();
 try{
  const issuer='https://identity.example.test/tenant',subject='department/Person:+Case';
  ui.accounts.shared=true;
  ui.accounts.externalIssuer=issuer;
  await openAccounts(ui);
  assert.equal(accountAction(ui,'撤销组织身份'),undefined);
  accountAction(ui,'绑定组织身份').click();
  const input=ui.d.getElementById('account-external-subject'),source=ui.d.getElementById('account-external-issuer');
  assert.equal(input.type,'password');
  assert.equal(source.readOnly,true);
  assert.equal(source.value,issuer);
  submitAccount(ui);
  assert.match(ui.d.getElementById('account-error').textContent,/1 至 255/);
  assert.equal(ui.accounts.calls,0);
  input.value=subject;
  input.dispatchEvent(new ui.w.Event('input'));
  const preview=JSON.parse(ui.d.getElementById('account-preview').textContent);
  assert.equal(preview.issuer,issuer);
  assert.equal(preview.subjectProvided,true);
  assert.equal('subject' in preview,false);
  ui.accounts.lose=true;
  submitAccount(ui);
  await flush();
  assert.match(ui.d.getElementById('account-error').textContent,/结果尚未确认/);
  submitAccount(ui);
  await flush();
  const requests=ui.calls.filter(req=>req.path.endsWith('/external-identity'));
  assert.equal(requests.length,2);
  for(const req of requests){
   assert.equal(req.method,'PUT');
   assert.equal(req.headers['X-CSRF-Token'],'test-csrf');
   assert.deepEqual(JSON.parse(req.body),{expectedRevision:'accounts-1',issuer,subject});
  }
  assert.equal(requests[0].headers['X-Request-ID'],requests[1].headers['X-Request-ID']);
  assert.equal(input.value,'');
  assert.equal(ui.d.getElementById('account-preview').textContent,'');
  assert.equal(ui.d.getElementById('accounts-list').textContent.includes(subject),false);
  const identities=[...ui.d.querySelectorAll('.account-external-identity')].map(node=>node.textContent);
  assert.equal(identities.length,2);
  assert.ok(identities[0].includes(issuer));
  assert.ok(identities[1].includes('a'.repeat(64)));
  assert.equal(ui.w.localStorage.length,1);
  assert.equal(ui.w.sessionStorage.length,0);
  ui.d.getElementById('language').click();
  assert.ok(accountAction(ui,'Replace organization identity'));
  accountAction(ui,'Revoke organization identity').click();
  assert.equal(ui.d.getElementById('account-external-bind').classList.contains('hidden'),true);
  assert.match(ui.d.getElementById('account-external-revoke').textContent,/Local tokens stay valid/);
  submitAccount(ui);
  await flush();
  const revoke=ui.calls.find(req=>req.method==='DELETE');
  assert.equal(revoke.path,'/api/accounts/limited/external-identity');
  assert.equal(revoke.headers['X-CSRF-Token'],'test-csrf');
  assert.deepEqual(JSON.parse(revoke.body),{expectedRevision:'accounts-2'});
  assert.notEqual(revoke.headers['X-Request-ID'],requests[1].headers['X-Request-ID']);
  assert.equal(ui.d.querySelectorAll('.account-external-identity').length,0);
  assert.ok(accountAction(ui,'Bind organization identity'));
 }finally{ui.dom.window.close();}
});
test('organization identity controls handle unavailable login, stale revision and global sign-out',async()=>{
 const ui=setupAccounts();
 try{
  await openAccounts(ui);
  assert.equal(accountAction(ui,'绑定组织身份'),undefined);
  ui.accounts.shared=true;
  ui.d.getElementById('accounts-reload').click();
  await flush();
  assert.equal(accountAction(ui,'绑定组织身份'),undefined);
  ui.accounts.externalIssuer='https://identity.example.test/tenant';
  ui.d.getElementById('accounts-reload').click();
  await flush();
  accountAction(ui,'绑定组织身份').click();
  const input=ui.d.getElementById('account-external-subject');
  input.value='fixture-operator';
  ui.accounts.reject='ACCOUNTS_REVISION_CHANGED';
  submitAccount(ui);
  await flush();
  assert.match(ui.d.getElementById('account-error').textContent,/账号目录已被其他管理员修改/);
  ui.d.getElementById('accounts-reload').click();
  await flush();
  assert.equal(input.value,'');
  delete ui.accounts.reject;
  accountAction(ui,'绑定组织身份').click();
  input.value='fixture-operator';
  submitAccount(ui);
  await flush();
  delete ui.accounts.externalIssuer;
  ui.d.getElementById('accounts-reload').click();
  await flush();
  assert.equal(accountAction(ui,'替换组织身份'),undefined);
  assert.ok(ui.d.querySelector('.account-external-identity'));
  accountAction(ui,'撤销组织身份').click();
  ui.accounts.invalidate=true;
  submitAccount(ui);
  for(let attempt=0;attempt<20&&!ui.d.getElementById('login-dialog').open;attempt++)
   await new Promise(resolve=>setTimeout(resolve,100));
  assert.equal(ui.d.getElementById('accounts-view').classList.contains('hidden'),true);
  assert.equal(ui.d.getElementById('accounts-list').textContent,'');
  assert.equal(input.value,'');
  assert.equal(ui.d.getElementById('login-dialog').open,true);
 }finally{ui.dom.window.close();}
});
test('connection and capability cards use local official artwork and category icons',async()=>{
 const brands=[
  ['RABBITMQ',[['rabbitmq.svg','https://www.rabbitmq.com/','RabbitMQ']]],
  ['REDIS_STREAMS',[['redis.png','https://redis.io/docs/latest/develop/data-types/streams/']]],
  ['CLICKHOUSE',[['clickhouse.svg','https://clickhouse.com/']]],
  ['DORIS',[['doris.png','https://doris.apache.org/']]],
  ['KINGBASE',[['kingbase.png','https://www.kingbase.com.cn/']]],
  ['MYSQL',[['mysql.png','https://www.mysql.com/']]],
  ['POSTGRESQL',[['postgresql.svg','https://www.postgresql.org/']]],
  ['ORACLE',[['oracle.png','https://www.oracle.com/database/']]],
  ['OPENGAUSS',[['opengauss.png','https://opengauss.org/','openGauss']]],
  ['GAUSSDB',[['gaussdb.png','https://www.huaweicloud.com/product/gaussdb','GaussDB']]],
  ['SQLSERVER',[['sql-server.svg','https://www.microsoft.com/en-us/sql-server/']]],
  ['DM',[['dameng.png','https://www.dameng.com/']]],
  ['OCEANBASE',[['oceanbase.png','https://www.oceanbase.com/']]],
  ...['GBASE_8A','GBASE_8C','GBASE_8S'].map(product=>[product,[['gbase.png','https://www.gbase.cn/']]])
 ];
 const products=[...brands.map(([id])=>id),'UNRECOGNIZED_CONNECTOR'];
 const moduleLogo=id=>'/connector-logo/'+id+'/'+ 'a'.repeat(64)+'.png';
 const moduleBrands=new Set(['CLICKHOUSE','DORIS','POSTGRESQL']);
 const capabilities=products.map(id=>{
  const row={id,role:'SINK',status:'AVAILABLE'};
  if(!moduleBrands.has(id))return row;
  const [,website]=brands.find(([product])=>product===id)[1][0];
  const name={CLICKHOUSE:'ClickHouse',DORIS:'Doris',POSTGRESQL:'PostgreSQL'}[id];
  const brand={name,website,category:id==='POSTGRESQL'?'RELATIONAL':'ANALYTICAL',logo:moduleLogo(id)};
  return {...row,...brand,catalogSnapshotBrand:brand};
 });
 const entries=products.map(product=>({id:product.toLowerCase(),name:product,product,status:'UNTESTED'}));
 const ui=setup([],'ADMIN',{capabilities}),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/connection-products')return{ok:true,status:200,json:async()=>capabilities};
  if(path.startsWith('/api/connections?'))return{ok:true,status:200,json:async()=>({connections:entries,next:null})};
  return fallback(path,options);
 };
 try{
  await login(ui);
  ui.d.getElementById('connections-nav').click();await flush();
  const verifyMarks=async (cards,catalog=false)=>{
   assert.equal(cards.length,products.length);
   for(const [index,[product,expected]] of brands.entries()){
    const marks=cards[index].querySelectorAll(catalog?'.connection-mark[data-website]':'a.connection-mark');
    assert.equal(marks.length,expected.length,product);
    for(const [position,[asset,homepage,name]] of expected.entries()){
     const mark=marks[position];
     assert.equal(catalog?mark.dataset.website:mark.href,homepage);
     assert.equal(mark.querySelector('img').getAttribute('src'),moduleBrands.has(product)?moduleLogo(product):'/brand/connections/'+asset);
     if(name&&!catalog)assert.equal(mark.getAttribute('aria-label'),'访问产品官网 · '+name);
     const module=moduleBrands.has(product)?product.toLowerCase():asset==='redis.png'?'redis':null;
     const assetUrl=module
      ?new URL('src/main/resources/META-INF/rivomesh/'+module+'/logo.png',productDirectories.get(module))
      :new URL('brand/connections/'+asset,root);
     const artwork=await readFile(assetUrl).catch(async error=>{
      if(error.code!=='ENOENT'||module)throw error;
      const [assetBody]=await catalogFiles('brand/connections/'+asset);
      return assetBody;
     });
     assert.ok(artwork?.length>0,asset);
    }
   }
   const fallbackCard=cards[brands.length];
   assert.equal(fallbackCard.querySelectorAll('a.connection-mark').length,0);
   assert.equal(fallbackCard.querySelector('.connection-mark-neutral').getAttribute('aria-hidden'),'true');
  };
  await verifyMarks([...ui.d.querySelectorAll('#connection-list article')]);
  assert.equal(ui.d.getElementById('connection-trademarks').classList.contains('hidden'),false);
  ui.d.getElementById('adapters-nav').click();
  const liveCards=ui.d.querySelectorAll('#adapter-list article[data-adapter-status=AVAILABLE]');
  assert.equal(liveCards.length,products.length);
  await verifyMarks(products.map(id=>ui.d.querySelector('[data-adapter-product='+id+']')),true);
  ui.d.querySelector('[data-adapter-product=POSTGRESQL] .adapter-details-button').click();
  const details=ui.d.querySelector('dialog.adapter-detail-dialog');
  assert.ok(details.open);
  assert.match(details.querySelector('.adapter-product-overview').textContent,/逻辑复制/);
  assert.match(details.querySelector('.adapter-product-support').textContent,/独立厂商/);
  assert.match(details.querySelector('.adapter-detail-capabilities').textContent,/RivoMesh 连接器能力/);
  assert.deepEqual([...details.querySelectorAll('a')].map(link=>link.href),
   ['https://www.postgresql.org/','https://www.postgresql.org/support/professional_support/']);
  details.querySelector('button').click();
  const attribution=ui.d.getElementById('adapter-trademarks');
  assert.equal(attribution.classList.contains('hidden'),false);
  ui.d.getElementById('language').click();
  assert.match(attribution.textContent,/Redis® is a registered trademark of Redis Ltd/);
 }finally{ui.dom.window.close();}
});

test('the connection workspace saves a reusable endpoint and clears the credential on close',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 let saved;
 ui.w.fetch=async(path,options)=>{
  const response=value=>({ok:true,status:200,json:async()=>value});
  if(path==='/api/connection-products')return response([{id:'MYSQL',role:'SOURCE'},{id:'MYSQL',role:'SINK'}]);
  if(path.startsWith('/api/connections?'))return response({connections:saved?[saved]:[],next:null});
  if(path==='/api/connections'&&options.method==='POST'){
   const body=JSON.parse(options.body);
   assert.equal(body.credential,'fixture-secret');
   saved={id:body.id,name:body.name,endpoint:body.endpoint,product:body.product,credentialConfigured:true,
    revision:'fixture',status:'UNTESTED'};
   return response(saved);
  }
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('connections-nav').click();await flush();
  ui.d.getElementById('connection-create').click();
  const form=ui.d.getElementById('connection-form'),fields=form.elements;
  assert.match(fields.endpoint.placeholder,/^jdbc:mysql:/);
  assert.ok(ui.d.getElementById('connection-endpoint-help').textContent);
  fields.connectionId.value='warehouse';
  fields.name.value='Warehouse';
  fields.endpoint.value='jdbc:mysql://mysql.example:3306';
  fields.credential.value='fixture-secret';
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.match(ui.d.getElementById('connection-list').textContent,/Warehouse.*待测试/);
  assert.equal(fields.credential.value,'');
  assert.doesNotMatch(ui.d.getElementById('connections-view').textContent,/fixture-secret/);
 }finally{ui.dom.window.close();}
});

test('the connection editor explains locked fields and preserves or explicitly clears saved credentials',async()=>{
 const ui=setup(),fallback=ui.w.fetch,writes=[];
 const entry={id:'warehouse',name:'Warehouse',product:'POSTGRESQL',revision:'r1',
  endpoint:'jdbc:postgresql://db.example:5432/warehouse',username:'app',credentialConfigured:true,
  roles:{SINK:{}}};
 ui.w.fetch=async(path,options)=>{
  const response=value=>({ok:true,status:200,json:async()=>value});
  if(path==='/api/connection-products')return response([{id:'POSTGRESQL',
   roles:[{role:'SOURCE'},{role:'SINK'}]}]);
  if(path.startsWith('/api/connections?'))return response({connections:[entry],next:null});
  if(path==='/api/connections/warehouse'&&options.method==='PUT'){
   const body=JSON.parse(options.body);writes.push(body);
   return response(entry);
  }
  return fallback(path,options);
 };
 try{
  const get=id=>ui.d.getElementById(id);
  await login(ui);get('connections-nav').click();await flush();
  const edit=()=>ui.d.querySelector('[data-connection-action=edit]').click();
  const form=get('connection-form'),fields=form.elements;
  const submit=()=>form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  edit();
  assert.match(get('connection-title').textContent,/编辑连接/);
  assert.equal(get('connection-edit-name').textContent,'Warehouse');
  assert.equal(fields.connectionId.readOnly,true);
  assert.equal(fields.product.disabled,true);
  assert.equal(get('connection-id-help').hidden,false);
  assert.equal(ui.d.activeElement,fields.name);
  assert.equal(fields.credential.value,'');
  assert.match(get('connection-credential-help').textContent,/沿用已保存/);
  submit();await flush();
  assert.equal(Object.hasOwn(writes[0],'credential'),false);
  assert.equal(Object.hasOwn(writes[0].roles.SINK,'credential'),false);

  edit();
  fields.endpoint.value='jdbc:postgresql://another.example:5432/warehouse';
  fields.endpoint.dispatchEvent(new ui.w.Event('input',{bubbles:true}));
  assert.match(get('connection-credential-help').textContent,/地址或账号已修改/);
  fields.clearCredential.click();
  assert.equal(fields.credential.disabled,true);
  assert.match(get('connection-credential-help').textContent,/保存后将清除/);
  const sink=form.querySelector('[data-connection-role=SINK]');
  assert.match(sink.querySelector('[data-role-status]').textContent,/已启用/);
  assert.equal(sink.querySelector('[data-role-enabled]').getAttribute('aria-controls'),'connection-sink-fields');
  assert.equal(sink.querySelector('[data-role-value=credential],[data-role-value=username]'),null);
  submit();await flush();
  assert.equal(writes[1].credential,null);
  assert.equal(writes[1].roles.SINK.credential,undefined);

  edit();fields.credential.value='discard-me';get('connection-cancel').click();
  assert.equal(fields.credential.value,'');
  assert.equal(get('connection-dialog').open,false);
  assert.equal(writes.length,2);
 }finally{ui.dom.window.close();}
});

test('the synchronization wizard pins a saved source and destination without reading the password',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 const rows=[
  {id:'orders',name:'Orders',product:'MYSQL',endpoint:'jdbc:mysql://db.example:3308',username:'capture',revision:'mysql-pinned',
   roles:{SOURCE:{}}},
  {id:'mysql-target-only',name:'Target',product:'MYSQL',roles:{SINK:{}}},
  {id:'warehouse',name:'Warehouse',product:'POSTGRESQL',endpoint:'jdbc:postgresql://pg.example:5432/wh',username:'writer',revision:'pg-pinned',
   roles:{SINK:{}}}
 ];
 ui.w.fetch=async(path,options)=>path==='/api/connections?limit=50'
  ?{ok:true,status:200,json:async()=>({connections:rows,next:null})}:fallback(path,options);
 try{
  await login(ui);ui.d.getElementById('new-task').click();
  await flush();
  const sourceSelect=ui.d.querySelector('#wizard-source-connections select');
  assert.equal(sourceSelect.value,'');
  assert.equal(sourceSelect.checkValidity(),false);
  assert.ok(ui.d.getElementById('create-form').elements.sourceHost.closest('label').classList.contains('wizard-connection-hidden'));
  const choose=(selector,id)=>{
   const select=ui.d.querySelector(selector);select.value=id;select.dispatchEvent(new ui.w.Event('change'));
  };
  choose('#wizard-source-connections select','orders');
  assert.equal(ui.d.querySelector('#wizard-source-connections option[value=mysql-target-only]'),null);
  const fields=ui.d.getElementById('create-form').elements;
  fields.targetType.value='POSTGRESQL';
  fields.targetType.dispatchEvent(new ui.w.Event('change'));
  choose('#wizard-target-connection select','warehouse');
  assert.equal(fields.sourceHost.value,'db.example');
  assert.equal(fields.sourcePort.value,'3308');
  assert.equal(fields.sourceUsername,undefined);
  assert.equal(fields.targetUrl.value,'jdbc:postgresql://pg.example:5432/wh');
  assert.equal(fields.targetUsername,undefined);
  assert.equal(fields.sourcePassword,undefined);
  assert.equal(fields.targetPassword,undefined);
  const bindings=JSON.parse(JSON.stringify(ui.w.RivomeshConnections.wizardBinding()));
  assert.deepEqual(bindings,{source:{id:'orders',revision:'mysql-pinned',role:'SOURCE'},
   targets:{'target-1':{id:'warehouse',revision:'pg-pinned',role:'SINK'}}});
  assert.equal(sourceSelect.querySelector('option[value="__manual"]'),null);
  assert.equal(fields.sourceHost.readOnly,true);
 }finally{ui.dom.window.close();}
});

test('the wizard binds an openGauss source and Oracle journal through saved roles',async()=>{
 const capabilities=[
  {id:'MYSQL',role:'SOURCE',status:'AVAILABLE'},{id:'POSTGRESQL',role:'SINK',status:'AVAILABLE'},
  {id:'OPENGAUSS',role:'SOURCE',status:'PARTIALLY_VERIFIED'},{id:'OPENGAUSS',role:'SINK',status:'PARTIALLY_VERIFIED'},
  {id:'ORACLE',role:'SINK',status:'PARTIALLY_VERIFIED'}
 ];
 const ui=setup([],'ADMIN',{capabilities}),fallback=ui.w.fetch;
 const rows=[
  {id:'capture',name:'Source',product:'OPENGAUSS',endpoint:'jdbc:postgresql://og:5432/sales',revision:'og-pin',
   roles:{SOURCE:{database:'sales',expectedVersion:'7.0.0-RC3'}}},
  {id:'pg',name:'Destination',product:'POSTGRESQL',endpoint:'jdbc:postgresql://pg:5432/warehouse',revision:'pg-pin',roles:{SINK:{}}},
  {id:'journal',name:'Journal',product:'ORACLE',endpoint:'jdbc:oracle:thin:@//oracle:1521/SYNC',revision:'ora-pin',
   username:'rm_journal',roles:{SINK:{}}}
 ];
 ui.w.fetch=async(path,options)=>path==='/api/connections?limit=50'
  ?{ok:true,status:200,json:async()=>({connections:rows,next:null})}:fallback(path,options);
 const choose=(input,value)=>{input.value=value;input.dispatchEvent(new ui.w.Event('change'));};
 try{
  await login(ui);ui.d.getElementById('new-task').click();await flush();
  const f=ui.d.getElementById('create-form').elements;
  choose(f.sourceType,'OPENGAUSS');
  choose(ui.d.querySelector('#wizard-source-connections select'),'capture');
  assert.equal(f.pgPublication.disabled,false);
  assert.equal(f.pgFailoverSlot.disabled,true);
  assert.equal(f.pgStartSlot.disabled,true);
  assert.equal(f.pgUrl.value,rows[0].endpoint);
  choose(f.targetType,'POSTGRESQL');
  choose(ui.d.querySelector('#wizard-target-connection select'),'pg');
  choose(f.journalMode,'EXTERNAL');
  choose(f.journalProduct,'ORACLE');
  choose(ui.d.querySelector('#wizard-journal-connection select'),'journal');
  assert.equal(f.journalNamespace.value,'RM_JOURNAL');
  assert.equal(f.journalUrl.value,rows[2].endpoint);
  const refs=JSON.parse(JSON.stringify(ui.w.RivomeshConnections.wizardBinding()));
  assert.deepEqual(refs.source,{id:'capture',revision:'og-pin',role:'SOURCE'});
  assert.deepEqual(refs.journal,{id:'journal',revision:'ora-pin',role:'SINK'});
 }finally{ui.dom.window.close();}
});

test('the wizard loads later saved connections and can add a connection for the selected role',async()=>{
 const ui=setup(),fallback=ui.w.fetch,response=data=>({ok:true,status:200,json:async()=>data});
 const saved={id:'new-postgres',name:'Warehouse',product:'POSTGRESQL',endpoint:'jdbc:postgresql://pg:5432/analytics',
  username:'writer',revision:'warehouse-pinned',roles:{SINK:{}}};
 let created=null;
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/connection-products')return response([
   {id:'MYSQL',roles:[{role:'SOURCE'}]},{id:'POSTGRESQL',roles:[{role:'SOURCE'},{role:'SINK'}]}]);
  if(path==='/api/connections?limit=50')return response({connections:[],next:'b/2'});
  if(path==='/api/connections?limit=50&after=b%2F2')return response({connections:[
   {id:'sales',name:'Sales',product:'MYSQL',endpoint:'jdbc:mysql://mysql',username:'reader',revision:'mysql-pinned',roles:{SOURCE:{}}}
  ]});
  if(path==='/api/connections'&&options.method==='POST'){created=JSON.parse(options.body);return response(saved);}
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('new-task').click();await flush();
  const source=ui.d.getElementById('wizard-source-connections'),destination=ui.d.getElementById('wizard-target-connection');
  const later=source.querySelector('[data-wizard-catalog-status] button');
  assert.match(later.textContent,/加载更多/);
  later.click();await flush();
  const sourceChoice=source.querySelector('select');
  assert.ok([...sourceChoice.options].some(option=>option.value==='sales'));
  sourceChoice.value='sales';sourceChoice.dispatchEvent(new ui.w.Event('change'));
  const draft=ui.d.getElementById('create-form').elements;
  assert.match(draft.jobId.value,/^task-[a-f0-9]{16}$/);
  Object.assign(draft.jobId,{value:'wizard-create-connection'});
  draft.clusterId.value='source';draft.sourceDatabase.value='sales';
  ui.d.getElementById('next-step').click();
  draft.targetType.value='POSTGRESQL';draft.targetType.dispatchEvent(new ui.w.Event('change'));
  destination.querySelector('[data-wizard-create-connection]').click();
  const editor=ui.d.getElementById('connection-form'),f=editor.elements;
  assert.equal(f.product.value,'POSTGRESQL');
  assert.match(f.connectionId.value,/^conn-postgresql-[a-f0-9]{16}$/);
  assert.equal(f.product.disabled,true);
  const sink=editor.querySelector('[data-connection-role=SINK] [data-role-enabled]');
  assert.equal(sink.checked,true);assert.equal(sink.disabled,true);
  assert.equal(editor.querySelector('[data-connection-role=SOURCE] [data-role-enabled]').checked,false);
  Object.assign(f.connectionId,{value:saved.id});f.name.value=saved.name;f.endpoint.value=saved.endpoint;
  f.username.value=saved.username;f.credential.value='fixture-password';
  editor.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.deepEqual(created.roles,{SINK:{}});
  assert.equal(ui.d.getElementById('connection-dialog').open,false);
  assert.equal(destination.querySelector('select').value,saved.id);
  assert.equal(draft.targetPassword,undefined);
  assert.equal(ui.w.RivomeshConnections.wizardBinding().targets['target-1'].revision,saved.revision);
 }finally{ui.dom.window.close();}
});

function wizardCatalogue(connections,profiles,browse,capabilities=additionalSources){
 const ui=setup([],'ADMIN',{authenticated:false,capabilities}),fallback=ui.w.fetch,requests=[];
 const response=data=>({ok:true,status:200,json:async()=>data});
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/connection-products')return response(profiles);
  if(['/api/connections?limit=50','/api/connections?limit=20'].includes(path))return response({connections});
  if(path.startsWith('/api/nodes?'))return response({localNodeId:'here',nodes:[
   {id:'there',state:'HEALTHY',role:'AGENT'},{id:'voter',state:'HEALTHY',role:'CONTROLLER'}]});
  const match=path.match(/^\/api\/connections\/([^/]+)\/browse\?/);
  if(match){
   const query=new URL(path,'http://localhost').searchParams;
   const request={id:match[1],...Object.fromEntries(query)};requests.push(request);
   return response({revision:query.get('revision'),nodeId:query.get('executorNodeId')||'here',
    observedAt:'2026-11-27T10:00:00Z',...await browse(request)});
  }
  return fallback(path,options);
 };
 const root=id=>ui.d.getElementById(id),change=(select,value)=>{
  select.value=value;select.dispatchEvent(new ui.w.Event('change'));
 },picker=async container=>{
  container.querySelector('[data-wizard-object-picker]').click();await flush();
  return ui.d.querySelector('.failure-review-dialog[open]');
 },navigate=async(dialog,name)=>{
  [...dialog.querySelectorAll('button')].find(button=>button.textContent===name).click();await flush();
 },choice=(dialog,name)=>[...dialog.querySelectorAll('button,[data-explorer-selection]')].find(button=>button.getAttribute('aria-label')==='使用此对象 · '+name);
 return {...ui,root,change,picker,navigate,choice,requests};
}

test('JDBC graph provider exposes bounded examples without executing or replacing a draft',async()=>{
 const graph={id:'graph',name:'Graph',product:'APACHE_AGE',revision:'r1',roles:{SOURCE:{}}};
 const example={label:{zh:'图与标签',en:'Graph labels'},query:'SELECT name FROM ag_catalog.ag_graph LIMIT 10'};
 const ui=wizardCatalogue([graph],[{id:'APACHE_AGE',nativeSql:true}],()=>({items:[]}),[
  ...additionalSources,{id:'APACHE_AGE',role:'SOURCE',status:'VERIFIED',nativeSnapshotUi:{hints:{},examples:[example]}}]);
 try{
  await login(ui);
  const fetch=ui.w.fetch;
  let executions=0;
  ui.w.fetch=(path,options)=>{
   if(path.includes('/sql-databases?'))return Promise.resolve({ok:true,status:200,json:async()=>({databases:[]})});
   if(path.endsWith('/sql')){
    executions++;
    return Promise.resolve({ok:true,status:200,json:async()=>({results:[{
     columns:['src','edge','dst'],rows:[['9007199254740993','<img src=x>','2'],['2','Knows','3']]
    }]})});
   }
   if(path==='/api/v1/connections?limit=50')return Promise.resolve({ok:true,status:200,json:async()=>({connections:[graph]})});
   return fetch(path,options);
  };
  ui.w.RivomeshConfiguration.session().sqlWorkspaceAvailable=true;
  ui.w.eval(sqlWorkspaceScript);ui.w.RivomeshSqlWorkspace.setVisible(true);await flush();
  const load=()=>ui.root('workspace-examples').querySelector('button');
  assert.equal(load().textContent,'图与标签');
  load().click();assert.equal(ui.root('sql-input').value,example.query);
  ui.root('sql-input').value='draft';load().click();
  assert.equal(ui.root('sql-input').value,'draft');assert.equal(executions,0);
  ui.w.eval(await readFile(new URL('workspace-json.js',root),'utf8'));
  const result=ui.root('sql-results');
  ui.root('sql-input').value='SELECT src,edge,dst FROM edges';
  ui.root('sql-execute').click();await flush();
  result.querySelector('[data-sql-i18n=sqlGraphView]').click();await flush();
  const neighbors=result.querySelector('[aria-live=polite]');
  assert.match(neighbors.textContent,/9007199254740993/);
  assert.equal(neighbors.querySelector('img'),null);
  assert.doesNotMatch(neighbors.textContent,/Knows/);
  const [focus,relation,target]=neighbors.parentElement.querySelectorAll('select');
  const pick=(input,value)=>{input.value=value;input.dispatchEvent(new ui.w.Event('change'));};
  pick(target,'3');
  assert.match(neighbors.textContent,/Knows/);
  assert.match(neighbors.textContent,/9007199254740993/);
  assert.equal(neighbors.querySelectorAll('button').length,3);
  pick(relation,'Knows');
  assert.equal(neighbors.querySelectorAll('button').length,0);
  pick(relation,'');
  pick(focus,'3');
  pick(target,'9007199254740993');
  assert.equal(neighbors.querySelectorAll('button').length,0);
  pick(focus,'9007199254740993');
  pick(target,'');
  neighbors.querySelector('button').click();
  assert.match(neighbors.textContent,/Knows/);
  assert.equal(executions,1);
  assert.throws(()=>ui.w.RivomeshGraphView({redactedColumns:[0],rows:[['1','secret','2']]},{}));
 }finally{ui.dom.window.close();}
});

test('Native snapshot wizard uses the advertised peer and only permits full loads',async()=>{
 const localized=(zh,en)=>({zh,en});
 const nativeSnapshotUi={errorPrefix:'OPENSEARCH',examples:[
  {label:localized('字段映射','Mapping'),query:'{"operation":"mapping","index":"demo"}'}],hints:{
  endpointExample:'https://replacement.example:9443',endpointPrefixes:['https://'],
  workspaceExample:'{ "operation": "indices" }',tablesOnly:true,mappingPattern:'[a-z][a-z0-9]{0,30}',mappingError:'OPENSEARCH_TARGET_PREFIX_REQUIRED',
  labels:{sourceEndpoint:localized('索引端点','Index endpoint'),sourceRequirements:localized('<b>目录检查</b>','Check indexes'),
   sourceSelection:localized('源索引范围','Source index scope'),targetMapping:localized('独立别名前缀','Dedicated alias prefix'),
   targetHelp:localized('按目标档案发布','Publish using the destination profile'),workspaceHelp:localized('查询目录里的索引','Query an index from the catalog')},
  errors:{OPENSEARCH_TARGET_PREFIX_REQUIRED:localized('只填写小写字母和数字','Use lowercase letters and digits')}
 }};
 const capabilities=[...additionalSources,
  {id:'OPENSEARCH',role:'SOURCE',status:'VERIFIED',snapshotPeer:'POSTGRESQL',nativeSnapshotUi,
   nativeSnapshot:{name:'Search provider',category:'SEARCH',legacy:true}},
  {id:'OPENSEARCH',role:'SINK',status:'VERIFIED',snapshotPeer:'POSTGRESQL'},
  {id:'QDRANT',role:'SINK',status:'PLANNED',snapshotPeer:'POSTGRESQL',providerProblem:'NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED'}];
 const postgres={id:'pg-source',name:'Postgres source',product:'POSTGRESQL',endpoint:'jdbc:postgresql://pg:5432/postgres',
  revision:'pg-pin',roles:{SOURCE:{}}};
 const search={id:'search',name:'Search target',product:'OPENSEARCH',endpoint:'https://replacement.example:9443',
  revision:'search-pin',roles:{SINK:{},SQL:{}}};
 const ui=wizardCatalogue([postgres,search],[{id:'POSTGRESQL'},{id:'OPENSEARCH',nativeSql:true,nativeData:true}],
  ()=>({items:[]}),capabilities);
 try {
  await login(ui);ui.root('new-task').click();await flush();
  const f=ui.root('create-form').elements;
  const target=product=>f.targetType.querySelector('option[value="'+product+'"]');
  ui.change(f.sourceType,'OPENSEARCH');
  assert.equal(f.catalogSourceUrl.disabled,false);
  assert.equal(f.catalogSourceUrl.placeholder,'https://replacement.example:9443');
  assert.equal(f.catalogSourceUrl.closest('label').querySelector('span').textContent,'索引端点');
  assert.equal(ui.root('source-requirements').textContent,'<b>目录检查</b>');
  assert.equal(ui.root('source-requirements').querySelector('b'),null);
  assert.equal(f.sourceScope.value,'TABLES');
  ui.root('language').click();
  assert.equal(ui.root('source-requirements').textContent,'Check indexes');
  ui.root('language').click();
  assert.equal(f.targetType.value,'POSTGRESQL');
  assert.equal(target('MYSQL').disabled,true);
  assert.equal(f.syncMode.value,'SNAPSHOT_ONLY');
  assert.equal(f.businessStructurePolicy.disabled,true);

  ui.change(f.sourceType,'POSTGRESQL');
  assert.equal(target('QDRANT').disabled,true);
  assert.equal(target('OPENSEARCH').disabled,false);
  ui.change(ui.root('wizard-source-connections').querySelector('select'),'pg-source');
  f.jobId.value='snapshot-ui';f.clusterId.value='snapshot-cluster';
  f.pgDatabase.value='postgres';f.pgSchemas.value='sales';f.pgUrl.value='jdbc:postgresql://pg:5432/postgres';
  f.pgPublication.value='snapshot_ui';
  ui.change(f.sourceScope,'NAMESPACE');
  await ui.root('next-step').onclick();
  assert.ok(ui.root('step-label-1').classList.contains('current'));
  ui.change(f.targetType,'OPENSEARCH');
  assert.equal(f.targetUrl.value,'https://replacement.example:9443');
  assert.equal(ui.d.querySelector('#step-1 [data-wizard-structure-note]').textContent,'按目标档案发布');
  assert.equal(ui.w.RivomeshConfiguration.explain('OPENSEARCH_TARGET_PREFIX_REQUIRED'),
   '只填写小写字母和数字');
  ui.change(ui.root('wizard-target-connection').querySelector('select'),'search');
  f.targetSchema.value='bad_name';
  ui.root('next-step').click();
  assert.equal(ui.root('create-error').textContent,'只填写小写字母和数字');
  assert.equal(f.syncMode.value,'SNAPSHOT_ONLY');
  assert.equal(f.syncMode.querySelector('option[value=INCREMENTAL_ONLY]').disabled,true);
  assert.equal(f.uniquePolicy.querySelector('option[value=PRESERVE]').disabled,true);
  assert.equal(f.uniquePolicy.value,'DOWNGRADE_BUSINESS');
  ui.change(f.sourceType,'MYSQL');
  assert.equal(target('OPENSEARCH').disabled,true);
  ui.root('close-create').click();

  const fetch=ui.w.fetch;
  ui.w.fetch=(path,options)=>path==='/api/v1/connections?limit=50'
   ?Promise.resolve({ok:true,status:200,json:async()=>({connections:[search]})}):fetch(path,options);
  ui.w.RivomeshConfiguration.session().sqlWorkspaceAvailable=true;
  ui.w.eval(sqlWorkspaceScript);ui.w.RivomeshSqlWorkspace.setVisible(true);await flush();
  assert.equal(ui.root('sql-input').placeholder,'{ "operation": "indices" }');
  assert.equal(ui.root('sql-execution-mode').textContent,'查询目录里的索引');
  const load=()=>ui.root('workspace-examples').querySelector('button');
  assert.equal(load().textContent,'字段映射');
  load().click();
  assert.equal(ui.root('sql-input').value,'{"operation":"mapping","index":"demo"}');
  ui.root('sql-input').value='unfinished draft';
  load().click();
  assert.equal(ui.root('sql-input').value,'unfinished draft');
 }finally{ui.dom.window.close();}
});

test('Native snapshot product metadata supplies the picker, logo fallback and option wire format',async()=>{
 const source={id:'pg-source',name:'Postgres source',product:'POSTGRESQL',endpoint:'jdbc:postgresql://pg:5432/postgres',
  revision:'pg-pin',roles:{SOURCE:{}}};
 const definitions=[
  {id:'QDRANT',name:'Legacy vectors',legacy:true,legacyOption:{group:'qdrant',field:'dimensions',key:'vectorDimensions'}},
  {id:'FRESH_SNAPSHOT',name:'Fresh snapshot product',legacy:false}
 ];
 const capabilities=[...additionalSources,...definitions.flatMap(profile=>{
  const nativeSnapshot={...profile,category:'VECTOR',integerOptions:[
   {key:'vectorDimensions',minimum:1,maximum:4096,label:{zh:'向量维度',en:'Vector dimensions'}}],
   logo:'/connector-logo/'+profile.id+'/'+ 'a'.repeat(64)+'.png'};
  return [{id:profile.id,role:'SOURCE',status:'AVAILABLE',snapshotPeer:'POSTGRESQL',nativeSnapshot},
   {id:profile.id,role:'SINK',status:'AVAILABLE',snapshotPeer:'POSTGRESQL'}];
 })];
 const connections=[source,...definitions.map(profile=>({id:profile.id.toLowerCase(),product:profile.id,name:profile.name,
  endpoint:'https://vector.example:443',revision:'native-pin',roles:{SINK:{}}}))];
 const ui=wizardCatalogue(connections,connections.map(connection=>({id:connection.product})),()=>({items:[]}),capabilities);
 try{
  await login(ui);
  for(const profile of definitions){
   ui.root('new-task').click();await flush();
   const f=ui.root('create-form').elements;
   assert.equal(f.sourceType.querySelector('option[value="'+profile.id+'"]').textContent,profile.name);
   ui.change(f.sourceType,'POSTGRESQL');
   ui.change(ui.root('wizard-source-connections').querySelector('select'),'pg-source');
   f.jobId.value='vector-task';f.clusterId.value='pg-cluster';f.pgDatabase.value='postgres';
   f.pgSchemas.value='sales';f.pgPublication.value='vector_pub';
   await ui.root('next-step').onclick();
   assert.ok(ui.root('step-label-1').classList.contains('current'));
   ui.change(f.targetType,profile.id);
   ui.change(ui.root('wizard-target-connection').querySelector('select'),profile.id.toLowerCase());
   f.targetSchema.value='archive';
   const dimension=ui.d.querySelector('[data-native-target-option="vectorDimensions"]');
   assert.equal(dimension.min,'1');assert.equal(dimension.max,'4096');
   assert.equal(dimension.previousElementSibling.textContent,'向量维度');
   dimension.value='3';
   await ui.root('next-step').onclick();
   assert.ok(ui.root('step-label-2').classList.contains('current'));
   const target=JSON.parse(ui.root('plan-preview').textContent).targets[0];
   assert.equal(target.product,profile.id);
   if(profile.legacy){
    assert.deepEqual(target.qdrant,{dimensions:3});
    assert.equal(target.connectorKind,undefined);
   }else{
    assert.deepEqual(target.connectorOptions,{vectorDimensions:'3'});
    assert.equal(target.connectorKind,'NATIVE_SNAPSHOT');
   }
   ui.root('close-create').click();
  }
  const mark=ui.w.RivomeshConnections.brandMark('FRESH_SNAPSHOT');
  ui.d.body.append(mark);
  const img=mark.querySelector('img');
  assert.match(img.getAttribute('src'),/^\/connector-logo\/FRESH_SNAPSHOT\//);
  img.dispatchEvent(new ui.w.Event('error'));
  assert.ok(ui.d.querySelector('.connection-mark-neutral'));
  assert.equal(mark.isConnected,false);
 }finally{ui.dom.window.close();}
});

const catalogFixtureProduct='CATALOG_FIXTURE';
const catalogFixtureDescriptor={
 product:catalogFixtureProduct,name:'Catalog snapshot fixture',browseProfile:'LOCAL_CATALOG_FIXTURE',
 external:true,snapshotTarget:true,
 endpointPrefix:'jdbc:mysql://',errorPrefix:catalogFixtureProduct,
 hints:{endpointExample:'jdbc:mysql://warehouse:9030/inventory',endpointPrefixes:['jdbc:mysql://'],tablesOnly:false,
  labels:{connectionHelp:{zh:'使用仓库 SQL 端口',en:'Use the warehouse SQL endpoint'},
   targetHelp:{zh:'使用仓库全量发布',en:'Use warehouse snapshot publication'}},errors:{}}
};
const catalogFixtureCapabilities=[...additionalSources,...['SOURCE','SINK'].map(role=>({
 id:catalogFixtureProduct,role,status:'VERIFIED',catalogSnapshot:catalogFixtureDescriptor
}))];
test('Catalog snapshot provider metadata activates connection, source scope and target wizard controls',async()=>{
 const product=catalogFixtureProduct,profile=catalogFixtureDescriptor;
 const source={id:'warehouse-source',name:'Warehouse source',product,
  endpoint:profile.hints.endpointExample,revision:'warehouse-pin',roles:{SOURCE:{}}};
 const postgres={id:'pg-source',name:'PostgreSQL source',product:'POSTGRESQL',
  endpoint:'jdbc:postgresql://pg:5432/postgres',revision:'pg-pin',roles:{SOURCE:{},SINK:{}}};
 const destination={...source,id:'warehouse-target',name:'Warehouse target',roles:{SINK:{}}};
 const ui=wizardCatalogue([source,postgres,destination],[
  {id:'POSTGRESQL'},{id:product,roles:[{role:'SOURCE'},{role:'SINK'}],catalogSnapshot:profile,
   connectionExplorer:profile.browseProfile}
 ],request=>request.catalog
  ?{kind:'TABLE',items:[{name:'events',type:'BASE TABLE'}]}
  :{kind:'CATALOG',items:[{name:'inventory'}]},catalogFixtureCapabilities);
 try{
  await login(ui);ui.root('new-task').click();await flush();
  const f=ui.root('create-form').elements,sourceContainer=ui.root('wizard-source-connections');
  const option=select=>select.querySelector('option[value="'+product+'"]');
  assert.equal(option(f.sourceType).textContent,profile.name);
  assert.equal(option(f.targetType).disabled,true);
  ui.change(f.sourceType,product);
  assert.equal(f.catalogSourceUrl.placeholder,profile.hints.endpointExample);
  assert.equal(f.syncMode.value,'SNAPSHOT_ONLY');
  sourceContainer.querySelector('[data-wizard-create-connection]').click();
  const editor=ui.root('connection-form');
  assert.equal(editor.elements.product.value,product);
  assert.equal(editor.elements.endpoint.placeholder,profile.hints.endpointExample);
  assert.equal(ui.root('connection-endpoint-help').textContent,'使用仓库 SQL 端口');
  ui.root('connection-close').click();
  ui.change(sourceContainer.querySelector('select'),source.id);
  assert.equal(f.catalogSourceDatabases.readOnly,true);
  assert.equal(f.sourceScope.querySelector('option[value=NAMESPACE]').disabled,false);
  ui.change(f.sourceScope,'TABLES');
  const dialog=await ui.picker(f.catalogSourceDatabases.closest('label'));
  await ui.navigate(dialog,'inventory');
  ui.choice(dialog,'events').click();
  await ui.navigate(dialog,'应用勾选');
  assert.deepEqual(JSON.parse(JSON.stringify(ui.w.RivomeshConnections.wizardSelectedTables())),{inventory:['events']});
  f.jobId.value='catalog-copy';f.clusterId.value='warehouse-cluster';
  await ui.root('next-step').onclick();
  assert.ok(ui.root('step-label-1').classList.contains('current'));
  ui.change(f.targetType,'POSTGRESQL');
  ui.change(ui.root('wizard-target-connection').querySelector('select'),postgres.id);
  f.targetSchema.value='published';
  await ui.root('next-step').onclick();
  assert.ok(ui.root('step-label-2').classList.contains('current'),ui.root('create-error').textContent
   ||[...ui.root('step-1').querySelectorAll(':invalid')].map(field=>field.name||field.dataset.field));
  const sourcePlan=JSON.parse(ui.root('plan-preview').textContent);
  assert.deepEqual(sourcePlan.source,{clusterId:'warehouse-cluster',type:product,topology:'SINGLE',jdbc:{},connectorKind:'CATALOG_SNAPSHOT'});
  assert.deepEqual(sourcePlan.sourceTables,{inventory:['events']});
  assert.equal(sourcePlan.connectionBindings.source.id,source.id);
  ui.root('close-create').click();
  ui.root('new-task').click();await flush();
  ui.change(f.sourceType,'POSTGRESQL');
  ui.change(sourceContainer.querySelector('select'),postgres.id);
  ui.change(f.sourceScope,'NAMESPACE');
  f.jobId.value='catalog-copy';f.clusterId.value='pg-cluster';f.pgDatabase.value='postgres';
  f.pgSchemas.value='sales';f.pgPublication.value='catalog_pub';
  await ui.root('next-step').onclick();
  assert.ok(ui.root('step-label-1').classList.contains('current'));
  assert.equal(option(f.targetType).disabled,false);
  ui.change(f.targetType,product);
  ui.change(ui.root('wizard-target-connection').querySelector('select'),destination.id);
  assert.equal(f.targetUrl.value,profile.hints.endpointExample);
  assert.equal(f.metadataSchema.disabled,false);
  assert.equal(f.syncMode.value,'SNAPSHOT_ONLY');
  assert.equal(f.uniquePolicy.closest('.wizard-target-index-policy').hidden,true);
  assert.equal(ui.d.querySelector('#step-1 [data-wizard-structure-note]').textContent,'使用仓库全量发布');
  f.targetSchema.value='published';
  await ui.root('next-step').onclick();
  assert.ok(ui.root('step-label-2').classList.contains('current'));
  const plan=JSON.parse(ui.root('plan-preview').textContent);
  assert.equal(plan.targets[0].product,product);
  assert.equal(plan.targets[0].connectorKind,'CATALOG_SNAPSHOT');
  assert.deepEqual(plan.targets[0].mappings,{sales:'published'});
  assert.equal(plan.connectionBindings.targets['target-1'].id,destination.id);
 }finally{ui.dom.window.close();}
});

test('Source Provider metadata drives bound message options and native database scope',async()=>{
 const message='EVENT_SOURCE_FIXTURE',database='DATA_SOURCE_FIXTURE';
 const messageSource={name:'Event collector',namespace:'events',available:true,options:[
  {key:'consumer',label:'Consumer',labelZh:'消费者',required:true},
  {key:'batch',label:'Batch size',labelZh:'批量',defaultValue:'100'}
 ]};
 const databaseSource={name:'Native store',available:true,peer:'POSTGRESQL',sourceChanges:false,
  hints:{endpointExample:'native://database:2048',endpointPrefixes:['native://']}};
 const events={id:'events-source',name:'Events',product:message,endpoint:'event://broker:8001',revision:'event-pin',roles:{SOURCE:{}}};
 const native={id:'data-source',name:'Store',product:database,endpoint:databaseSource.hints.endpointExample,revision:'data-pin',roles:{SOURCE:{}}};
 const sink={id:'sink',name:'Destination',product:'POSTGRESQL',endpoint:'jdbc:postgresql://pg:5432/postgres',revision:'pg-pin',roles:{SINK:{}}};
 const ui=wizardCatalogue([events,native,sink],[
  {id:message,roles:[{role:'SOURCE'}],messageSource,connectionExplorer:'LOCAL_MESSAGE_SOURCE'},
  {id:database,roles:[{role:'SOURCE'},{role:'SQL'}],databaseSource,connectionExplorer:'LOCAL_DATABASE_SOURCE'},
  {id:'POSTGRESQL',roles:[{role:'SINK'}]}
 ],request=>request.catalog?{kind:'TABLE',items:[{name:'items',type:'TABLE'}]}
  :{kind:'CATALOG',items:[{name:'inventory'}]},[...additionalSources,
  {id:message,role:'SOURCE',status:'AVAILABLE',messageSource},
  {id:database,role:'SOURCE',status:'AVAILABLE',databaseSource}]);
 try{
  await login(ui);ui.root('new-task').click();await flush();
  const f=ui.root('create-form').elements;
  const chooseSource=source=>{
   ui.change(f.sourceType,source.product);
   ui.change(ui.root('wizard-source-connections').querySelector('select'),source.id);
   f.jobId.value='source-task';f.clusterId.value='fixture-cluster';
  };
  const review=async mode=>{
   await ui.root('next-step').onclick();
   assert.ok(ui.root('step-label-1').classList.contains('current'),ui.root('create-error').textContent);
   ui.change(ui.root('wizard-target-connection').querySelector('select'),sink.id);
   assert.equal(f.syncMode.value,mode);
   f.targetSchema.value='archive';
   await ui.root('next-step').onclick();
   assert.ok(ui.root('step-label-2').classList.contains('current'),ui.root('create-error').textContent);
   return JSON.parse(ui.root('plan-preview').textContent);
  };
  chooseSource(events);
  const consumer=ui.d.querySelector('[data-source-option=consumer]');
  assert.equal(consumer.closest('label').textContent,'消费者');
  await ui.root('next-step').onclick();
  assert.ok(ui.root('step-label-0').classList.contains('current'));
  consumer.value='run-events';
  const eventPlan=await review('INCREMENTAL_ONLY');
  assert.deepEqual(eventPlan.source,{clusterId:'fixture-cluster',type:message,connectorKind:'MESSAGE_SOURCE',
   message:{options:{consumer:'run-events',batch:'100'}}});
  assert.deepEqual(eventPlan.databases,['events']);
  assert.equal(eventPlan.connectionBindings.source.revision,'event-pin');

  ui.root('close-create').click();ui.root('new-task').click();await flush();
  chooseSource(native);
  assert.equal(f.catalogSourceUrl.value,native.endpoint);
  assert.equal(ui.d.querySelector('[data-source-option=consumer]'),null);
  ui.change(f.sourceScope,'TABLES');
  const picker=await ui.picker(f.catalogSourceDatabases.closest('label'));
  await ui.navigate(picker,'inventory');
  ui.choice(picker,'items').click();
  await ui.navigate(picker,'应用勾选');
  const dataPlan=await review('SNAPSHOT_ONLY');
  assert.deepEqual(dataPlan.source,{clusterId:'fixture-cluster',type:database,topology:'SINGLE',
   connectorKind:'DATABASE_SOURCE',jdbc:{}});
  assert.deepEqual(dataPlan.sourceTables,{inventory:['items']});
  assert.equal(dataPlan.connectionBindings.source.revision,'data-pin');
 }finally{ui.dom.window.close();}
});

test('H2 appears as an installed connector and allows its qualified external journal in the wizard',async()=>{
 const product='H2_DATABASE',endpointExample='jdbc:h2:tcp://127.0.0.1:9092/database';
 const jdbcConnector={name:'H2 Database',available:true,external:true,options:[],endpointExample,
  externalJournalProducts:[product],
  taskProfile:{sourceProducts:['MYSQL',product],modes:['SNAPSHOT_AND_INCREMENTAL','SNAPSHOT_ONLY']}};
 const source={id:'mysql-source',name:'MySQL source',product:'MYSQL',
  endpoint:'jdbc:mysql://mysql:3306/fixture',revision:'source-pin',roles:{SOURCE:{}}};
 const ui=wizardCatalogue([source],[
  {id:'MYSQL',roles:[{role:'SOURCE'}]},
  {id:product,jdbcConnector,roles:[{role:'SOURCE'},{role:'SINK'},{role:'SQL'}]}
 ],()=>({items:[]}),[...additionalSources,
  {id:product,name:'H2 Database',role:'SOURCE',status:'AVAILABLE',sqlWorkspace:'AVAILABLE'},
  {id:product,name:'H2 Database',role:'SINK',status:'AVAILABLE',jdbcConnector},
  {id:product,name:'H2 Database',role:'JOURNAL',status:'AVAILABLE',journalConnection:'AVAILABLE'}
 ]);
 try{
  await login(ui);
  ui.root('adapters-nav').click();
  const card=ui.d.querySelector('[data-adapter-product=H2_DATABASE]');
  assert.equal(card.dataset.adapterStatus,'AVAILABLE');
  assert.match(card.querySelector('.adapter-product-description').textContent,/Java 关系数据库/);
  ui.root('tasks-nav').click();
  ui.root('new-task').click();await flush();
  const form=ui.root('create-form').elements;
  ui.change(form.targetType,product);
  assert.equal(form.targetType.value,product);
  assert.equal(form.journalMode.querySelector('option[value=EXTERNAL]').disabled,false);
  ui.change(form.journalMode,'EXTERNAL');
  assert.equal(form.journalProduct.value,product);
  assert.ok([...form.journalProduct.options].every(option=>option.value===product||option.disabled));
 }finally{ui.dom.window.close();}
});

test('A new configured JDBC product uses schema fields and the same declared target pairing as the runtime',async()=>{
 const product='NEW_SCHEMA_DATABASE', endpointExample='jdbc:h2:tcp://127.0.0.1:9092/source';
 const databaseSource={name:'Schema database',available:true,configuredJdbc:true,sourceChanges:false,
  hints:{endpointExample,endpointPrefixes:['jdbc:h2:tcp://']}};
 const jdbcConnector={name:'Schema database',available:true,external:true,options:[],endpointExample,
  taskPairing:{sourceProducts:[product],modes:['SNAPSHOT_ONLY'],externalJournalProducts:[product]}};
 const sourceObjectScope={level:'SCHEMA',explicitTables:true,wholeDatabase:false,endpointPrefix:'jdbc:h2:tcp://'};
 const source={id:'schema-source',name:'Schema source',product,endpoint:endpointExample,revision:'source-pin',roles:{SOURCE:{}}};
 const ui=wizardCatalogue([source],[
  {id:product,databaseSource,jdbcConnector,sourceObjectScope,roles:[{role:'SOURCE'},{role:'SINK'},{role:'SQL'}]}
 ],()=>({items:[]}),[...additionalSources,
  {id:product,role:'SOURCE',status:'AVAILABLE',databaseSource,sourceObjectScope},
  {id:product,role:'SINK',status:'AVAILABLE',jdbcConnector},
  {id:product,role:'JOURNAL',status:'AVAILABLE',journalConnection:'AVAILABLE'}
 ]);
 try{
  await login(ui);ui.root('new-task').click();await flush();
  const form=ui.root('create-form').elements;
  assert.equal(form.targetType.querySelector('option[value='+product+']').disabled,true);
  ui.change(form.sourceType,product);
  ui.change(ui.root('wizard-source-connections').querySelector('select'),source.id);
  ui.change(form.targetType,product);
  assert.equal(form.pgDatabase.disabled,false);
  assert.equal(form.catalogSourceDatabases.disabled,true);
  assert.equal(form.syncMode.value,'SNAPSHOT_ONLY');
  assert.ok([...form.syncMode.options].every(option=>option.value==='SNAPSHOT_ONLY'||option.disabled));
  ui.change(form.journalMode,'EXTERNAL');
  assert.equal(form.journalProduct.value,product);
  assert.ok([...form.journalProduct.options].every(option=>option.value===product||option.disabled));
 }finally{ui.dom.window.close();}
});

test('Mounted-file wizard only offers declared installed peers and builds both full-load directions',async()=>{
 const file='FILE_PAIR_FIXTURE',target='JDBC_FILE_FIXTURE',database='DB_FILE_FIXTURE',absent='JDBC_FILE_ABSENT';
 const fileConnector={name:'Mounted dataset',endpointExample:'fixture-file://dataset',namespace:'files',available:true,
  external:true,sourcePeers:[target,absent],sinkPeers:[database]};
 const jdbcConnector={name:'Import database',available:true,external:true,options:[],engine:'H2_MVSTORE',
  endpointExample:'jdbc:h2:tcp://127.0.0.1:9092/fixture',
  taskProfile:{sourceProducts:[file,database],modes:['SNAPSHOT_ONLY']}};
 const databaseSource={name:'Export database',available:true,peer:'POSTGRESQL',sourceChanges:false,
  hints:{endpointExample:'jdbc:postgresql://pg:5432/export_db',endpointPrefixes:['jdbc:postgresql://']}};
 const connections=[
  {id:'mounted',product:file,endpoint:fileConnector.endpointExample,roles:{SOURCE:{},SINK:{}}},
  {id:'import-db',product:target,endpoint:'jdbc:postgresql://pg:5432/import_db',roles:{SINK:{}}},
  {id:'export-db',product:database,endpoint:databaseSource.hints.endpointExample,roles:{SOURCE:{}}}
 ].map(connection=>({...connection,name:connection.id,revision:'pinned'}));
 const ui=wizardCatalogue(connections,[
  {id:file,fileConnector,connectionExplorer:'LOCAL_MOUNTED_FILES',roles:[{role:'SOURCE'},{role:'SINK'}]},
  {id:target,jdbcConnector,roles:[{role:'SINK'}]},
  {id:absent,jdbcConnector:{...jdbcConnector,name:'Missing database'},providerProblem:'JDBC_TARGET_PROVIDER_NOT_INSTALLED',roles:[{role:'SINK'}]},
  {id:database,databaseSource,connectionExplorer:'LOCAL_DATABASE_SOURCE',roles:[{role:'SOURCE'}]}
 ],request=>request.catalog?{kind:'TABLE',items:[{name:'orders',type:'TABLE'}]}
  :{kind:'CATALOG',items:[{name:request.id==='mounted'?'files':'sales'}]},[...additionalSources,
  {id:file,role:'SOURCE',status:'AVAILABLE'},{id:file,role:'SINK',status:'AVAILABLE'},
  {id:target,role:'SINK',status:'AVAILABLE'},{id:absent,role:'SINK',status:'PLANNED'},
  {id:database,role:'SOURCE',status:'AVAILABLE',databaseSource}
 ]);
 try{
  await login(ui);ui.root('new-task').click();await flush();
  const f=ui.root('create-form').elements;
  const option=id=>f.targetType.querySelector('option[value="'+id+'"]');
  const source=async (product,connection,namespace)=>{
   ui.change(f.sourceType,product);
   ui.change(ui.root('wizard-source-connections').querySelector('select'),connection);
   ui.change(f.sourceScope,'TABLES');
   const picker=await ui.picker(f.catalogSourceDatabases.closest('label'));
   await ui.navigate(picker,namespace);
   ui.choice(picker,'orders').click();
   await ui.navigate(picker,'应用勾选');
   f.jobId.value='file-copy';f.clusterId.value='fixture-cluster';
   await ui.root('next-step').onclick();
   assert.ok(ui.root('step-label-1').classList.contains('current'),ui.root('create-error').textContent);
  };
  const review=async (product,connection)=>{
   ui.change(f.targetType,product);
   ui.change(ui.root('wizard-target-connection').querySelector('select'),connection);
   assert.equal(f.syncMode.value,'SNAPSHOT_ONLY');
   assert.equal(f.syncMode.querySelector('option[value=INCREMENTAL_ONLY]').disabled,true);
   f.targetSchema.value='archive';
   await ui.root('next-step').onclick();
   assert.ok(ui.root('step-label-2').classList.contains('current'),ui.root('create-error').textContent);
   return JSON.parse(ui.root('plan-preview').textContent);
  };
  await source(file,'mounted','files');
  assert.equal(option(target).disabled,false);
  assert.equal(option('POSTGRESQL').disabled,true);
  assert.equal(option(absent).disabled,true);
  assert.equal(f.targetType.value,target);
  assert.equal(f.journalMode.querySelector('option[value=EXTERNAL]').disabled,true);
  const load=await review(target,'import-db');
  assert.equal(load.source.connectorKind,'FILE_SNAPSHOT');
  assert.equal(load.targets[0].connectorKind,'JDBC');
  assert.deepEqual(load.sourceTables,{files:['orders']});
  assert.equal(load.connectionBindings.targets['target-1'].id,'import-db');
  ui.root('close-create').click();ui.root('new-task').click();await flush();
  await source(database,'export-db','sales');
  assert.equal(option(file).disabled,false);
  assert.equal(option(target).disabled,false);
  const exportPlan=await review(file,'mounted');
  assert.equal(exportPlan.source.connectorKind,'DATABASE_SOURCE');
  assert.equal(exportPlan.targets[0].connectorKind,'FILE_SNAPSHOT');
  assert.deepEqual(exportPlan.targets[0].mappings,{sales:'archive'});
  assert.equal(f.journalMode.querySelector('option[value=EXTERNAL]').disabled,false);
 }finally{ui.dom.window.close();}
});

test('Data connector metadata supplies the wizard pairing, fixed catalog and receipt label',async()=>{
 const data='DOCUMENT_FIXTURE';
 const source={id:'pg-source',name:'Postgres source',product:'POSTGRESQL',endpoint:'jdbc:postgresql://pg:5432/postgres',
  revision:'pg-pin',roles:{SOURCE:{}}};
 const destination={id:'document-sink',name:'Documents',product:data,endpoint:'doc://data:27017/warehouse?authSource=admin',
  revision:'doc-pin',roles:{SINK:{}}};
 const profile={peer:'POSTGRESQL',sourceChanges:true,targetNamespacePattern:'^doc://[^/?#]+/([^/?#]+)'};
 const hints={endpointExample:destination.endpoint,endpointPrefixes:['doc://'],tablesOnly:true,
  labels:{targetReceipt:{zh:'回执集合',en:'Receipt collection'}},errors:{}};
 const capabilities=[...additionalSources,
  {id:data,role:'SOURCE',status:'VERIFIED',dataSnapshot:profile,dataWorkspaceUi:{hints,errorPrefix:data}},
  {id:data,role:'SINK',status:'VERIFIED'}];
 const products=[{id:'POSTGRESQL'},{id:data,dataConnector:{name:'Documents',category:'NOSQL',available:true}}];
 const ui=wizardCatalogue([source,destination],products,()=>({items:[]}),capabilities);
 try{
  await login(ui);
  ui.root('new-task').click();await flush();
  const f=ui.root('create-form').elements;
  assert.equal(f.sourceType.querySelector('option[value="'+data+'"]').textContent,'Documents');
  ui.change(f.sourceType,'POSTGRESQL');
  ui.change(ui.root('wizard-source-connections').querySelector('select'),source.id);
  f.jobId.value='document-task';f.clusterId.value='pg-cluster';f.pgDatabase.value='postgres';
  f.pgSchemas.value='sales';f.pgPublication.value='document_pub';
  await ui.root('next-step').onclick();
  assert.ok(ui.root('step-label-1').classList.contains('current'));
  ui.change(f.targetType,data);
  ui.change(ui.root('wizard-target-connection').querySelector('select'),destination.id);
  assert.equal(f.targetSchema.value,'warehouse');
  assert.equal(f.targetSchema.readOnly,true);
  assert.equal(f.metadataSchema.previousElementSibling.textContent,'回执集合');
  await ui.root('next-step').onclick();
  assert.ok(ui.root('step-label-2').classList.contains('current'));
  const target=JSON.parse(ui.root('plan-preview').textContent).targets[0];
  assert.equal(target.product,data);
  assert.equal(target.connectorKind,undefined);
  assert.deepEqual(target.mappings,{sales:'warehouse'});
 }finally{ui.dom.window.close();}
});

for(const journalProduct of ['TIDB','POLARDB','OCEANBASE','FIXTURE_JOURNAL'])test('Wizard selects source tables and binds a '+journalProduct+' journal independently',async()=>{
 const oceanBase=journalProduct==='OCEANBASE',provided=journalProduct==='FIXTURE_JOURNAL',sourceProduct=oceanBase?'OCEANBASE':'CLICKHOUSE';
 const journalEndpoint=provided?'jdbc:fixture-journal://journal-db:5432/store':'jdbc:mysql://journal-db:3306';
 const journalProfile=provided?{journalOnly:true,journalConnector:{profile:'TEST',endpointPrefix:'jdbc:fixture-journal://'}}:{};
 const ui=wizardCatalogue([
  {id:'analytical-source',name:sourceProduct+' source',product:sourceProduct,endpoint:oceanBase?'jdbc:mysql://ob:2881':'https://clickhouse:8443',
   revision:'ch-pin',roles:{SOURCE:{}}},
  {id:'warehouse',name:'PostgreSQL target',product:'POSTGRESQL',endpoint:'jdbc:postgresql://pg:5432/wh',
   revision:'pg-pin',roles:{SINK:{}}},
  {id:'journal',name:journalProduct+' journal',product:journalProduct,endpoint:journalEndpoint,
   revision:'db-pin',roles:{SINK:{}}}
 ],[
  {id:sourceProduct,connectionExplorer:oceanBase?'LOCAL_JDBC':'LOCAL_CLICKHOUSE'},
  {id:'POSTGRESQL'},...(oceanBase?[]:[{id:journalProduct,...journalProfile}])
 ],request=>request.catalog
  ?{kind:'TABLE',items:[{name:'events',type:oceanBase?'BASE TABLE':'MergeTree'},{name:'events_view',type:'View'}]}
  :{kind:'CATALOG',items:[{name:'warehouse'}]},[
  ...additionalSources,{id:sourceProduct,role:'SOURCE',status:'AVAILABLE'},
  ...(provided?[{id:journalProduct,role:'JOURNAL',status:'AVAILABLE',journalConnection:'AVAILABLE'}]:[])
 ]);
 try{
  await login(ui);ui.root('new-task').click();await flush();
  const form=ui.root('create-form'),f=form.elements,source=ui.root('wizard-source-connections');
  ui.change(f.sourceType,sourceProduct);await flush();
  ui.change(source.querySelector('select'),'analytical-source');
  assert.equal(f.catalogSourceDatabases.readOnly,true);
  assert.match(f.sourceScope.options[0].textContent,/整个数据库/);
  ui.change(f.sourceScope,'TABLES');await flush();
  f.jobId.value='analytical-copy';f.clusterId.value='analytics';
  const dialog=await ui.picker(f.catalogSourceDatabases.closest('label'));
  await ui.navigate(dialog,'warehouse');
  assert.equal(ui.choice(dialog,'events_view'),undefined);
  ui.choice(dialog,'events').click();
  await ui.navigate(dialog,'应用勾选');
  assert.deepEqual(JSON.parse(JSON.stringify(ui.w.RivomeshConnections.wizardSelectedTables())),{warehouse:['events']});
  ui.root('next-step').click();
  ui.change(f.targetType,'POSTGRESQL');
  ui.change(ui.root('wizard-target-connection').querySelector('select'),'warehouse');
  f.targetSchema.value='analytics_copy';
  assert.equal(f.syncMode.value,'SNAPSHOT_ONLY');
  assert.equal(f.syncMode.querySelector('[value=SNAPSHOT_AND_INCREMENTAL]').disabled,!oceanBase);
  ui.root('next-step').click();
  ui.change(f.journalMode,'EXTERNAL');
  if(provided){
   assert.ok([...f.journalProduct.options].some(option=>option.value===journalProduct&&!option.disabled));
   assert.ok([...f.targetType.options].every(option=>option.value!==journalProduct));
  }
  const journalPicker=ui.root('wizard-journal-connection');
  assert.match(f.journalProduct.closest('label').textContent,/日志数据库产品/);
  assert.ok(f.journalProduct.compareDocumentPosition(journalPicker)&ui.w.Node.DOCUMENT_POSITION_FOLLOWING);
  assert.ok(journalPicker.compareDocumentPosition(f.journalUrl)&ui.w.Node.DOCUMENT_POSITION_FOLLOWING);
  ui.change(f.journalProduct,journalProduct);
  ui.change(journalPicker.querySelector('select'),'journal');
  const binding=ui.w.RivomeshConnections.wizardBinding();
  assert.equal(binding.source.id,'analytical-source');
  assert.equal(binding.targets['target-1'].id,'warehouse');
  assert.equal(binding.journal.id,'journal');
  assert.equal(binding.journal.revision,'db-pin');
  assert.equal(f.journalUrl.value,journalEndpoint);
  const check=ui.root('wizard-journal-connection').querySelector('[data-wizard-check-journal]');
  if(journalProduct!=='TIDB'){
   const fallback=ui.w.fetch;
   let preflight;
   ui.w.fetch=async(path,options)=>{
    if(path!=='/api/connections/journal/preflight')return fallback(path,options);
    preflight=JSON.parse(options.body);
    return {ok:true,status:200,json:async()=>({revision:'db-pin',role:'SINK',journalNamespace:'task_log',
     nodeId:'here',observedAt:'2026-11-27T10:00:00Z',checks:[
      ...(oceanBase||provided?[]:[{id:'POLARDB_PRIMARY',status:'FAILED',evidence:'POLARDB_PRIMARY_ENDPOINT_REQUIRED'}]),
      {id:journalProduct+'_JOURNAL_DATABASE',status:'VERIFIED'},
      {id:journalProduct+'_JOURNAL_WRITE',status:'NOT_CHECKED'}
     ]})};
   };
   f.journalNamespace.value='task_log';
   check.click();await flush();
   assert.deepEqual(preflight,{expectedRevision:'db-pin',role:'SINK',journalNamespace:'task_log'});
   const readiness=[...ui.d.querySelectorAll('dialog[open]')].find(node=>node.querySelector('h2')?.textContent.startsWith('检查日志库条件'));
   assert.ok(readiness.textContent.includes(journalProduct+' journal · task_log'));
   assert.match(readiness.textContent,oceanBase||provided?/日志表写入和事务锁/:/POLARDB_PRIMARY_ENDPOINT_REQUIRED/);
  }else assert.equal(check,null);
 }finally{ui.dom.window.close();}
});

test('the analytical product profiles enable native source catalog selection',async()=>{
 for(const [product,connectionExplorer,endpoint] of [
  ['HIVE','LOCAL_HIVE','jdbc:hive2://hive:10000/default'],
  ['GBASE_8A','LOCAL_GBASE8A','jdbc:gbase://gbase:5258/default']
 ]){
  const ui=wizardCatalogue([
   {id:'analytical-source',name:product,product,endpoint,revision:'source-pin',roles:{SOURCE:{}}}
  ],[{id:product,connectionExplorer}],()=>({kind:'CATALOG',items:[{name:'warehouse'}]}),[
   ...additionalSources,{id:product,role:'SOURCE',status:'AVAILABLE'}
  ]);
  try{
   await login(ui);ui.root('new-task').click();await flush();
   const fields=ui.root('create-form').elements;
   ui.change(fields.sourceType,product);await flush();
   ui.change(ui.root('wizard-source-connections').querySelector('select'),'analytical-source');
   const databases=fields.catalogSourceDatabases;
   assert.equal(databases.readOnly,true,product);
   const dialog=await ui.picker(databases.closest('label'));
   ui.choice(dialog,'warehouse').click();
   await ui.navigate(dialog,'应用勾选');
   assert.equal(databases.value,'warehouse',product);
  }finally{ui.dom.window.close();}
 }
});

for (const [product,endpoint,databaseLabel,requirements] of [
 ['SAP_HANA','jdbc:sap://hana:30015','SAP HANA 租户数据库',/HANA Express 2[.]00[.]089[.]06 已验证/],
 ['OSCAR','jdbc:oscar://oscar:2003/OSRDB','神通数据库名',/业务事务需维护变更表/],
]) test(`${product} renders its source scope and limits destinations to PostgreSQL`,async()=>{
 const source={id:'fixture-source',name:'JDBC fixture',product,endpoint,username:'reader',revision:'jdbc-pin',roles:{SOURCE:{}}};
 const capabilities=[...additionalSources,{id:product,role:'SOURCE',status:'EXPERIMENTAL'}];
 const ui=wizardCatalogue([source],[{id:product,connectionExplorer:'LOCAL_JDBC'}],request=>request.catalog
  ?{kind:'SCHEMA',items:[{name:'BUSINESS'}]}
  :{kind:'CATALOG',items:[{name:'TENANT'}]},capabilities);
 try{
  await login(ui);ui.root('new-task').click();await flush();
  const fields=ui.root('create-form').elements;
  assert.ok(fields.sourceType.querySelector(`option[data-native-snapshot][value="${product}"]`));
  ui.change(fields.sourceType,product);await flush();
  ui.change(ui.root('wizard-source-connections').querySelector('select'),source.id);
  assert.equal(fields.pgUrl.value,source.endpoint);
  assert.equal(fields.pgUrl.disabled,false);
  assert.equal(fields.pgPublication.disabled,true);
  assert.equal(ui.root('wizard-pg-database-label').textContent,databaseLabel);
  assert.match(ui.root('source-requirements').textContent,requirements);
  assert.equal(fields.targetType.value,'POSTGRESQL');
  assert.equal(fields.targetType.querySelector('option[value="MYSQL"]').disabled,true);
  assert.equal(fields.syncMode.value,'SNAPSHOT_ONLY');
  assert.equal(fields.businessStructurePolicy.disabled,true);
 }finally{ui.dom.window.close();}
});

test('external stateful connector is a wizard destination and never a source',async()=>{
 const id='FIXTURE_STATEFUL';
 const statefulTarget={available:true,statefulTarget:true,name:'Fixture KV',profile:'FIXTURE_V1',peer:'POSTGRESQL',kind:'KEY_VALUE'};
 const ui=setup([],'ADMIN',{capabilities:[
  {id:'POSTGRESQL',role:'SOURCE',status:'VERIFIED'},{id:'POSTGRESQL',role:'SINK',status:'VERIFIED'},
  {id,role:'SINK',status:'AVAILABLE',statefulTarget}
 ]}),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options={})=>path==='/api/connection-products'
  ?{ok:true,status:200,json:async()=>[{id,roles:[{role:'SINK',status:'AVAILABLE'}],dataConnector:statefulTarget}]}
  :fallback(path,options);
 try{
  await login(ui);
  ui.d.getElementById('new-task').click();
  await flush();
  const form=ui.d.getElementById('create-form').elements;
  form.sourceType.value='POSTGRESQL';
  form.sourceType.dispatchEvent(new ui.w.Event('change'));
  assert.ok(!form.sourceType.querySelector(`option[value="${id}"]`));
  const destination=form.targetType.querySelector(`option[value="${id}"]`);
  assert.ok(destination&&!destination.disabled);
  assert.equal(destination.textContent,'Fixture KV');
 }finally{ui.dom.window.close();}
});

test('wizard catalogue selects MySQL source scope and routes a source table from the selected Ratis executor',async()=>{
 const ui=wizardCatalogue([
  {id:'fixture-pg-sink',name:'Warehouse',product:'POSTGRESQL',endpoint:'jdbc:postgresql://pg:5432/wh',revision:'pg-pin',roles:{SINK:{}}},{id:'orders',name:'Orders',product:'MYSQL',endpoint:'jdbc:mysql://mysql:3306',
  username:'capture',revision:'mysql-pinned',roles:{SOURCE:{},SINK:{}}}],
 [{id:'MYSQL',connectionExplorer:'LOCAL_JDBC',connectionExplorerRouting:'RATIS_EXECUTOR'}],request=>request.catalog
  ?{kind:'TABLE',items:[{name:'orders',type:'BASE TABLE'},{name:'orders_view',type:'VIEW'}]}
  :{kind:'CATALOG',items:[{name:'sales'}]});
 try{
  await login(ui);ui.root('new-task').click();
  const form=ui.root('create-form'),f=form.elements,source=ui.root('wizard-source-connections');
  Object.assign(f.jobId,{value:'browse-route'});f.clusterId.value='source';f.sourceDatabase.value='billing';
  await flush();
  ui.change(source.querySelector('select'),'orders');
  let dialog=await ui.picker(source);
  const [node]=dialog.querySelectorAll('select');
  assert.deepEqual([...node.options].map(option=>option.value),['','there']);
  ui.change(node,'there');await flush();
  assert.deepEqual(ui.requests.at(-1),{id:'orders',revision:'mysql-pinned',limit:'20',role:'SOURCE',executorNodeId:'there',businessOnly:'true'});
  ui.choice(dialog,'sales').click();
  assert.ok(dialog.querySelector('.catalog-object-row:has(input:checked)'));
  assert.ok(dialog.querySelector('.dialog-footer .primary'));
  await ui.navigate(dialog,'应用勾选');
  assert.equal(f.sourceDatabase.value,'billing, sales');
  assert.equal(ui.d.activeElement,f.sourceDatabase);
  const fallback=ui.w.fetch;
  let preview=null;
  ui.w.fetch=async(path,options)=>{
   if(path!=='/api/tasks/preview-mapping')return fallback(path,options);
   preview=JSON.parse(options.body);
   return {ok:true,status:200,json:async()=>({nodeId:'there',observedAt:'2026-11-27T10:00:00Z',projectionPreview:{
    wizardChecks:[
     {id:'MYSQL',scope:'SOURCE_PRIVILEGES',state:'OBSERVED',code:'WIZARD_CHECK_OBSERVED'},
     {id:'target-1',scope:'DESTINATION_PRIVILEGES',state:'BLOCKED',code:'WIZARD_DESTINATION_CHECK_FAILED'},
     {id:'target-2',scope:'DESTINATION_STRUCTURE',state:'UNCONFIRMED',code:'WIZARD_TARGET_CHECK_UNAVAILABLE'}
    ],permissionReview:{checks:[{action:'CDC_SLOT',state:'UNCONFIRMED',evidence:'POSTGRESQL_RUNTIME_SLOT_NOT_BOUND'}]}
   }})};
  };
  ui.root('next-step').click();
  ui.change(f.targetType,'POSTGRESQL');
  f.targetSchema.value='billing_copy';
  ui.change(ui.root('wizard-target-connection').querySelector('select'),'fixture-pg-sink');
  ui.root('first-extra-mappings').querySelector('input').value='sales_copy';
  const routing=ui.root('primary-table-routes');routing.open=true;
  routing.querySelector('[data-i18n=addTableRoute]').click();
  const row=routing.querySelector('[data-table-route]');
  row.querySelector('[data-field=targetNamespace]').value='archive';
  row.querySelector('[data-field=targetTable]').value='order_history';
  dialog=await ui.picker(row);
  await ui.navigate(dialog,'sales');
  assert.equal(ui.choice(dialog,'orders_view'),undefined);
  ui.choice(dialog,'orders').click();
  assert.equal(row.querySelector('[data-field=sourceDatabase]').value,'sales');
  assert.equal(row.querySelector('[data-field=sourceTable]').value,'orders');
  assert.equal(row.querySelector('[data-field=targetTable]').value,'order_history');
  ui.root('next-step').click();assert.match(ui.root('plan-preview').textContent,/order_history/);
  ui.root('preview-wizard-projection').click();await flush();
  assert.deepEqual(preview.bindings.source,{id:'orders',revision:'mysql-pinned',role:'SOURCE'});
  assert.match(ui.root('wizard-projection').textContent,/there.*权限/s);
  assert.deepEqual([...ui.root('wizard-projection').querySelectorAll('[data-preflight-state]')]
   .map(row=>row.dataset.preflightState),['OBSERVED','BLOCKED','UNCONFIRMED']);
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const payload=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body);
  assert.deepEqual(payload.config.databases,['billing','sales']);
  assert.deepEqual(payload.config.targets[0].tableRoutes,[{sourceDatabase:'sales',sourceTable:'orders',
   targetNamespace:'archive',targetTable:'order_history'}]);
  assert.deepEqual(payload.bindings.source,{id:'orders',revision:'mysql-pinned',role:'SOURCE'});
 }finally{ui.dom.window.close();}
});

test('wizard persists only checked source tables and chooses an existing destination schema',async()=>{
 const ui=wizardCatalogue([
  {id:'source-check',name:'Source',product:'MYSQL',endpoint:'jdbc:mysql://mysql:3306',revision:'source-pin',roles:{SOURCE:{expectedVersion:'8.4'}}},
  {id:'sink-check',name:'Destination',product:'POSTGRESQL',endpoint:'jdbc:postgresql://pg:5432/destination',revision:'sink-pin',roles:{SINK:{}}}
 ],[{id:'MYSQL',connectionExplorer:'LOCAL_JDBC'},{id:'POSTGRESQL',connectionExplorer:'LOCAL_JDBC'}],request=>{
  if(request.role==='SINK')return request.catalog?{kind:'SCHEMA',items:[{name:'destination_schema'}]}
   :{kind:'CATALOG',items:[{name:'destination'}]};
  if(!request.catalog)return {kind:'CATALOG',items:[{name:'sales'}]};
  return request.after?{kind:'TABLE',items:[{name:'items',type:'BASE TABLE'}]}
   :{kind:'TABLE',items:[{name:'orders',type:'BASE TABLE'},{name:'open_orders',type:'VIEW'}],next:'orders'};
 });
 try{
  await login(ui);ui.root('new-task').click();await flush();
  const form=ui.root('create-form'),f=form.elements,source=ui.root('wizard-source-connections');
  f.jobId.value='checked';f.clusterId.value='selected-source';
  ui.change(source.querySelector('select'),'source-check');
  assert.match(ui.root('wizard-source-version').textContent,/8[.]4/);
  ui.change(f.sourceScope,'TABLES');
  let dialog=await ui.picker(source);
  await ui.navigate(dialog,'sales');
  assert.equal(ui.choice(dialog,'open_orders'),undefined);
  ui.choice(dialog,'orders').click();await ui.navigate(dialog,'下一页');
  ui.choice(dialog,'items').click();await ui.navigate(dialog,'应用勾选');
  assert.equal(f.sourceDatabase.value,'sales');
  ui.root('next-step').click();
  ui.change(f.targetType,'POSTGRESQL');
  const slot=ui.root('wizard-target-connection');
  assert.ok(f.targetType.compareDocumentPosition(slot)&ui.w.Node.DOCUMENT_POSITION_FOLLOWING);
  assert.equal(f.targetId.type,'hidden');assert.equal(f.targetId.value,'target-1');
  ui.change(slot.querySelector('select'),'sink-check');
  dialog=await ui.picker(f.targetSchema.closest('label'));
  await ui.navigate(dialog,'destination');
  ui.choice(dialog,'destination_schema').click();
  assert.equal(f.targetSchema.value,'destination_schema');
  ui.root('next-step').click();
  const plan=JSON.parse(ui.root('plan-preview').textContent);
  assert.deepEqual(plan.sourceTables,{sales:['orders','items']});
  assert.equal(plan.targets[0].mappings.sales,'destination_schema');
 }finally{ui.dom.window.close();}
});

test('correcting the source scope clears its error and advanced runtime settings reach the saved draft',async()=>{
 const ui=setup();try{
  await login(ui);await openBoundWizard(ui);
  const form=ui.d.getElementById('create-form'),f=form.elements,byId=id=>ui.d.getElementById(id);
  const change=(control,value)=>{
   control.value=value;
   control.dispatchEvent(new ui.w.Event('change',{bubbles:true}));
  };
  f.jobId.value='scope-correction';f.clusterId.value='source';f.sourceDatabase.value='sales';
  change(f.sourceScope,'TABLES');
  byId('next-step').click();
  assert.match(byId('wizard-source-scope-error').textContent,/至少一张表/);
  assert.equal(byId('create-error').textContent,'');
  change(f.sourceScope,'NAMESPACE');
  assert.equal(byId('wizard-source-scope-error').textContent,'');
  byId('next-step').click();
  change(f.targetType,'SQLSERVER');
  assert.equal(f.businessStructurePolicy.disabled,true);
  assert.equal(f.businessStructurePolicy.closest('label').classList.contains('hidden'),false);
  assert.match(f.businessStructurePolicy.closest('label').textContent,/暂未开放/);
  change(f.targetType,'POSTGRESQL');
  assert.equal(f.businessStructurePolicy.disabled,false);
  change(f.businessStructurePolicy,'USE_EXISTING');
  f.targetSchema.value='archive';
  f.chunkSize.value='0';byId('next-step').click();
  assert.equal(byId('wizard-runtime-settings').open,true);
  assert.equal(byId('step-2').classList.contains('hidden'),true);
  f.chunkSize.value='41';f.pollIntervalMillis.value='300';f.retryDelayMillis.value='500';
  byId('next-step').click();
  assert.equal(byId('wizard-plan-json').open,false);
  assert.match(byId('wizard-plan-summary').textContent,/archive/);
  assert.match(byId('wizard-plan-summary').textContent,/全量分块行数 41/);
  const draft=JSON.parse(byId('plan-preview').textContent);
  assert.equal(draft.sourceTables,undefined);
  assert.equal(draft.targets[0].businessStructurePolicy,'USE_EXISTING');
  assert.deepEqual([draft.chunkSize,draft.pollIntervalMillis,draft.retryDelayMillis],[41,300,500]);
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const submitted=ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST');
  assert.ok(submitted);
  const {config}=JSON.parse(submitted.body);
  assert.deepEqual([config.chunkSize,config.pollIntervalMillis,config.retryDelayMillis],[41,300,500]);
 }finally{ui.dom.window.close();}
});

test('wizard catalogue selects PostgreSQL schemas and Oracle or SQL Server source tables from their saved role',async()=>{
 const cases=[['POSTGRESQL','jdbc:postgresql://db:5432/sales','sales','billing','orders','pgDatabase','pgSchemas','manual','manual, billing'],
  ['ORACLE','jdbc:oracle:thin:@//db:1521/APPPDB','APPPDB','APP','ORDERS','oraclePdb','oracleTables','APP.RETAINED','APP.RETAINED\nAPP.ORDERS'],
  ['SQLSERVER','jdbc:sqlserver://db:1433;databaseName=sales','sales','dbo','orders','sqlServerDatabase','sqlServerTables','dbo.retained','dbo.retained\ndbo.orders']];
 for(const [product,endpoint,database,schema,table,databaseField,scopeField,manual,expected] of cases){
  const ui=wizardCatalogue([{id:'source',name:'Source',product,endpoint,revision:'pinned',roles:{SOURCE:{},SINK:{}}}],
   [{id:product,connectionExplorer:'LOCAL_JDBC'}],request=>request.schema
    ?{kind:'TABLE',items:[{name:table,type:'TABLE'},{name:'NOT_CAPTURED',type:'VIEW'}]}
    :request.catalog?{kind:'SCHEMA',items:[{name:schema}]}:{kind:'CATALOG',items:[{name:database}]},
   [{id:'MYSQL',role:'SOURCE',status:'AVAILABLE'},{id:product,role:'SOURCE',status:'VERIFIED'}]);
  try{
   await login(ui);ui.root('new-task').click();
   const f=ui.root('create-form').elements,source=ui.root('wizard-source-connections');
   ui.change(f.sourceType,product);f[scopeField].value=manual;
   await flush();
   ui.change(source.querySelector('select'),'source');
   const dialog=await ui.picker(source);
   assert.equal(dialog.querySelector('select'),null);
   await ui.navigate(dialog,database);
   if(product==='POSTGRESQL')ui.choice(dialog,schema).click();
   else{
    await ui.navigate(dialog,schema);
    assert.equal(ui.choice(dialog,'NOT_CAPTURED'),undefined);
    ui.choice(dialog,table).click();
   }
   await ui.navigate(dialog,'应用勾选');
   assert.equal(f[databaseField].value,database);
   assert.equal(f[scopeField].value,expected);
   assert.ok(ui.requests.every(request=>request.role==='SOURCE'&&request.revision==='pinned'));
  }finally{ui.dom.window.close();}
 }
});

test('PostgreSQL target alone never enables the GaussDB source DDL policy',async()=>{
 const ui=setup([],'ADMIN',{capabilities:[
  ...['PULSAR','KAFKA','MYSQL'].map(id=>({id,role:'SOURCE',status:'VERIFIED'})),
  {id:'POSTGRESQL',role:'SINK',status:'VERIFIED'}
 ]});
 try{
  await login(ui);await openBoundWizard(ui);
  const f=ui.d.getElementById('create-form').elements,policy=ui.d.getElementById('gauss-ddl-policy-fields');
  for(const source of ['PULSAR','KAFKA','MYSQL']){
   f.sourceType.value=source;f.sourceType.dispatchEvent(new ui.w.Event('change'));await flush();
   f.targetType.value='POSTGRESQL';f.targetType.dispatchEvent(new ui.w.Event('change'));await flush();
   assert.equal(f.sourceType.value,source);
   assert.equal(f.targetType.value,'POSTGRESQL');
   assert.equal(policy.hidden,true);
   assert.equal(policy.classList.contains('hidden'),true);
   assert.equal(f.gaussDdlPolicy.disabled,true);
  }
 }finally{ui.dom.window.close();}
});

test('GaussDB wizard chooses a database and multiple schemas and scopes sink and journal pickers',async()=>{
 const ui=wizardCatalogue([
  {id:'source-a',name:'GaussDB A',product:'GAUSSDB',endpoint:'jdbc:postgresql://gauss:8000/business',revision:'a',roles:{SOURCE:{}}},
  {id:'source-b',name:'GaussDB B',product:'GAUSSDB',endpoint:'jdbc:postgresql://gauss:8000/alternate',revision:'b',roles:{SOURCE:{}}},
  {id:'target-pg',name:'Warehouse',product:'POSTGRESQL',endpoint:'jdbc:postgresql://pg/warehouse',revision:'sink',roles:{SINK:{}}},
  {id:'journal-pg',name:'Journal',product:'POSTGRESQL',endpoint:'jdbc:postgresql://pg/journal',revision:'journal',roles:{SINK:{}}}
 ],[{id:'GAUSSDB',connectionExplorer:'LOCAL_GAUSSDB'},{id:'POSTGRESQL',connectionExplorer:'LOCAL_JDBC'}],request=>{
  if(request.role==='SINK'){
   const journal=request.id==='journal-pg';
   return request.catalog?{kind:'SCHEMA',items:(journal?['task_log']:['migrated','reporting','receipts']).map(name=>({name}))}
    :{kind:'CATALOG',items:[{name:journal?'journal':'warehouse'}]};
  }
  if(request.schema)return {kind:'TABLE',items:[{name:'orders',type:'BASE TABLE'}]};
  const database=request.id==='source-a'?'business':'alternate';
  return request.catalog?(request.after?{kind:'SCHEMA',items:[{name:'sales'},{name:'billing'}]}
      :{kind:'SCHEMA',items:[],next:'system-cursor'})
   :{kind:'CATALOG',items:[{name:database}]};
 },[...additionalSources,{id:'GAUSSDB',role:'SOURCE',status:'PARTIALLY_VERIFIED'}]);
 try{
  await login(ui);ui.root('new-task').click();await flush();
  const f=ui.root('create-form').elements,source=ui.root('wizard-source-connections');
  ui.change(f.sourceType,'GAUSSDB');
  f.jobId.value='gauss-catalog-scope';f.clusterId.value='gauss-catalog';
  const databaseLabel=f.pgDatabase.closest('label'),schemaLabel=f.pgSchemas.closest('label');
  assert.equal(f.pgDatabase.readOnly,true);
  assert.equal(f.pgSchemas.readOnly,true);
  assert.match(schemaLabel.textContent,/源 Schema/);
  assert.doesNotMatch(schemaLabel.textContent,/逗号分隔/);
  ui.change(source.querySelector('select'),'source-a');
  assert.equal(schemaLabel.querySelector('button').disabled,true);
  ui.root('next-step').click();
  assert.match(ui.root('wizard-source-scope-error').textContent,/选择缺少的源端对象/);
  let dialog=await ui.picker(databaseLabel);ui.choice(dialog,'business').click();
  assert.equal(f.pgDatabase.value,'business');
  dialog=await ui.picker(schemaLabel);
  assert.equal(ui.requests.at(-1).catalog,'business');
  assert.equal(ui.requests.at(-1).businessOnly,'true');
  assert.equal(ui.requests.at(-1).after,'system-cursor');
  assert.equal(ui.requests.at(-1).role,'SOURCE');
  const footer=dialog.querySelector('.dialog-footer');
  const apply=footer.querySelector('button.primary');
  const reset=[...footer.querySelectorAll('button')].find(button=>button.textContent==='清空勾选');
  assert.equal(footer.hidden,false);
  assert.equal(apply.disabled,true);
  assert.equal(reset.disabled,true);
  await ui.navigate(dialog,'sales');
  assert.equal(dialog.querySelector('[data-explorer-selection]'),null);
  assert.equal(footer.hidden,true);
  assert.match(dialog.textContent,/返回 Schema 列表可勾选同步范围/);
  await ui.navigate(dialog,'返回上一级');
  ui.choice(dialog,'sales').click();
  await ui.navigate(dialog,'sales');
  assert.equal(footer.hidden,false);
  assert.equal(apply.disabled,false);
  await ui.navigate(dialog,'返回上一级');
  ui.choice(dialog,'billing').click();
  await ui.navigate(dialog,'应用勾选');
  assert.equal(f.pgSchemas.value,'sales, billing');
  dialog=await ui.picker(schemaLabel);
  assert.equal(ui.choice(dialog,'billing').checked,true);
  ui.choice(dialog,'billing').click();
  await ui.navigate(dialog,'应用勾选');
  assert.equal(f.pgSchemas.value,'sales');
  dialog=await ui.picker(schemaLabel);
  await ui.navigate(dialog,'清空勾选');
  await ui.navigate(dialog,'应用勾选');
  assert.equal(f.pgSchemas.value,'');
  ui.change(source.querySelector('select'),'source-b');
  assert.equal(f.pgDatabase.value,'');
  assert.equal(f.pgSchemas.value,'');
  dialog=await ui.picker(databaseLabel);ui.choice(dialog,'alternate').click();
  dialog=await ui.picker(schemaLabel);
  ui.choice(dialog,'sales').click();ui.choice(dialog,'billing').click();
  await ui.navigate(dialog,'应用勾选');
  ui.root('next-step').click();
  ui.change(f.targetType,'POSTGRESQL');
  ui.change(ui.root('wizard-target-connection').querySelector('select'),'target-pg');
  assert.equal(f.targetSchema.readOnly,false);
  ui.change(f.businessStructurePolicy,'USE_EXISTING');
  assert.equal(f.targetSchema.readOnly,true);
  const mappings=f.targetSchema.closest('.wizard-target-mappings');
  assert.deepEqual([...mappings.querySelectorAll('.wizard-mapping-source')].map(node=>node.textContent),['sales','billing']);
  assert.equal(mappings.contains(f.metadataSchema),false);
  for(const [input,name] of [[f.targetSchema,'migrated'],[ui.root('first-extra-mappings').querySelector('input'),'reporting'],[f.metadataSchema,'receipts']]){
   dialog=await ui.picker(input.closest('label'));
   await ui.navigate(dialog,'warehouse');
   ui.choice(dialog,name).click();
   assert.equal(input.value,name);
   assert.equal(ui.requests.at(-1).role,'SINK');
  }
  ui.change(f.journalMode,'EXTERNAL');
  ui.change(ui.root('wizard-journal-connection').querySelector('select'),'journal-pg');
  dialog=await ui.picker(f.journalNamespace.closest('label'));
  await ui.navigate(dialog,'journal');
  ui.choice(dialog,'task_log').click();
  assert.equal(ui.requests.at(-1).revision,'journal');
  ui.root('next-step').click();
  const draft=JSON.parse(ui.root('plan-preview').textContent);
  assert.equal(draft.source.database,'alternate');
  assert.deepEqual(draft.databases,['sales','billing']);
  assert.deepEqual(draft.targets[0].mappings,{sales:'migrated',billing:'reporting'});
  assert.equal(draft.targets[0].metadataSchema,'receipts');
  assert.equal(draft.journal.namespace,'task_log');
 }finally{ui.dom.window.close();}
});

test('GaussDB wizard detects topology, translates modes, and fills a dedicated slot and DN name', async()=>{
 for(const [topology,mode,scope,syncMode,product,manualReview] of [
  ['CENTRALIZED','INCREMENTAL','TABLES','INCREMENTAL_ONLY','POSTGRESQL'],
  ['CENTRALIZED','FULL_AND_INCREMENTAL','NAMESPACE','SNAPSHOT_AND_INCREMENTAL','POSTGRESQL'],
  ['CENTRALIZED','FULL_AND_INCREMENTAL','NAMESPACE','SNAPSHOT_AND_INCREMENTAL','POSTGRESQL',true],
  ['DISTRIBUTED','INCREMENTAL','TABLES','INCREMENTAL_ONLY','POSTGRESQL'],
  ['DISTRIBUTED','FULL_AND_INCREMENTAL','NAMESPACE','SNAPSHOT_AND_INCREMENTAL','POSTGRESQL'],
  ['DISTRIBUTED_DN','INCREMENTAL','DATABASE','INCREMENTAL_ONLY','REDIS_STREAMS']]){
  const distributed=topology==='DISTRIBUTED_DN',cluster=topology==='DISTRIBUTED';
  const ui=wizardCatalogue([
   {id:'gauss-cn',name:'Coordinator',product:'GAUSSDB',endpoint:'jdbc:postgresql://cn:8000/testdb',
    revision:'cn',roles:{SOURCE:{}}},
   {id:'gauss-main',name:'GaussDB',product:'GAUSSDB',endpoint:cluster?'jdbc:postgresql://gauss:8000,backup:8100/testdb':'jdbc:postgresql://gauss:8000/testdb',
    revision:'src',roles:{SOURCE:{}}},
   {id:'target',name:'Destination',product,endpoint:product==='POSTGRESQL'?'jdbc:postgresql://pg/dest':'redis://redis/0',
    revision:'dst',roles:{SINK:{}}}
  ],[{id:'GAUSSDB',connectionExplorer:'LOCAL_GAUSSDB'},{id:product}],request=>request.schema
    ?request.after?{kind:'TABLE',items:[{name:'line_items',type:'BASE TABLE'}]}
     :{kind:'TABLE',items:[{name:'orders',type:'BASE TABLE'},{name:'order_view',type:'VIEW'}],
       ...(scope==='DATABASE'?{next:'orders'}:{})}
    :request.catalog?{kind:'SCHEMA',items:[{name:'sales'}]}:{kind:'CATALOG',items:[{name:'testdb'}]},
  [...additionalSources,{id:'GAUSSDB',role:'SOURCE',status:'AVAILABLE'}]);
  const fallback=ui.w.fetch;
  let cnCsn;
  ui.w.fetch=async(path,options)=>{
   if(!path.endsWith('/gauss-source-options'))return fallback(path,options);
   const {expectedRevision:revision}=JSON.parse(options.body);
   const cn=revision==='cn';
   return {ok:true,status:200,json:async()=>({revision,topology:cn?'DISTRIBUTED':topology,database:'testdb',
    snapshot:cn||!distributed,incremental:!cn,fullAndIncremental:!cn&&!distributed,
    ...(!cn&&distributed?{nodeName:'dn_6001'}:{}),...(cluster?{sqlPort:8000,positionKind:'CSN',cnPinnedFirstAddress:true}:{}),
    slots:cn?[]:[{name:'rm_orders',...(cluster?cnCsn?{csn:cnCsn}:{observedCsn:'2099'}:{lsn:'0/100'})}]})};
  };
  try{
   await login(ui);ui.root('new-task').click();await flush();
   const form=ui.root('create-form'),f=form.elements,source=ui.root('wizard-source-connections');
   ui.change(f.sourceType,'GAUSSDB');
   assert.deepEqual([...f.gaussSourceProfile.options].map(option=>option.textContent),['仅全量','仅增量','全量和增量']);
   assert.equal(f.gaussSourceProfile.value,'SNAPSHOT');
   if(distributed){
    ui.change(source.querySelector('select'),'gauss-cn');await flush();
    assert.equal(ui.root('wizard-check-gauss-source').disabled,false);
    assert.equal(f.gaussSourceProfile.options[1].disabled,true);
    assert.match(ui.root('gauss-source-status').textContent,/协调节点.*CSN/);
   }
   ui.change(source.querySelector('select'),'gauss-main');await flush();
   const guide=ui.root('gauss-cn-guide');
   assert.equal(guide.hidden,!cluster);
   if(cluster){
    assert.equal(f.gaussSourceProfile.value,'SNAPSHOT');
    assert.equal(guide.open,false);
    guide.querySelector('summary').click();
    assert.equal(guide.open,true);
    assert.match(guide.textContent,/核对各主 DN 的查询权限/);
    assert.match(guide.textContent,/SHOW enable_nonsysadmin_execute_direct;/);
    assert.match(guide.textContent,/SHOW port;/);
    assert.match(ui.root('gauss-cn-guide-port').textContent,/SQL 端口为 8000/);
    assert.match(ui.root('gauss-cn-guide-port').textContent,/8001/);
    assert.equal(f.gaussReplicationPort.placeholder,'8001');
    assert.equal(f.gaussStartSlot.value,'rm_orders');
    assert.equal(f.gaussStartLsn.value,'');
    assert.match(ui.root('gauss-slot-status').textContent,/已找到此槽.*各主 DN/);
    assert.match(ui.root('gauss-slot-status').textContent,/CN 自己返回 2099/);
    assert.match(ui.root('gauss-source-status').textContent,/第一个地址/);
    assert.match(ui.root('gauss-position-help').textContent,/1 是输出顺序/);
    cnCsn='2014';
    ui.root('wizard-reload-gauss-source').click();await flush();
    assert.equal(f.gaussStartLsn.value,'2014');
    assert.match(ui.root('gauss-slot-status').textContent,/一致.*2014/);
    f.gaussDedicatedSlot.checked=true;
    cnCsn=undefined;
    ui.root('wizard-reload-gauss-source').click();await flush();
    assert.equal(f.gaussStartLsn.value,'');
    assert.equal(f.gaussDedicatedSlot.checked,false);
    cnCsn='2014';
    ui.root('wizard-reload-gauss-source').click();await flush();
    const query=ui.root('gauss-cn-dn-slot-sql');
    assert.match(query.textContent,/EXECUTE DIRECT ON DATANODES/);
    assert.match(query.textContent,/slot_name = ''rm_orders''/);
    const slot=f.gaussStartSlot;
    slot.value="bad'identifier";
    slot.dispatchEvent(new ui.w.Event('input'));
    assert.doesNotMatch(query.textContent,/bad'identifier|slot_name =/);
    slot.value='rm_orders';
    slot.dispatchEvent(new ui.w.Event('input'));
    let copied;
    Object.defineProperty(ui.w.navigator,'clipboard',{value:{writeText:async value=>{copied=value;}}});
    query.closest('.gauss-cn-command').querySelector('button').click();await flush();
    assert.equal(copied,query.textContent);
    assert.equal(query.closest('.gauss-cn-command').querySelector('output').textContent,'已复制。');
   }
   if(distributed){
    assert.equal(f.gaussSourceProfile.value,'INCREMENTAL');
    assert.equal(f.gaussSourceProfile.options[2].disabled,true);
    assert.match(ui.root('gauss-source-status').textContent,/dn_6001/);
   }
   ui.change(f.gaussSourceProfile,mode);
   ui.change(f.sourceScope,scope);
   f.jobId.value='gauss-cdc';f.clusterId.value='gauss-source';
   assert.equal(f.pgDatabase.value,'testdb');
   assert.equal(f.gaussStartSlot.value,'rm_orders');
   assert.equal(f.gaussStartLsn.value,cluster?'2014':'0/100');
   const fieldHelp=ui.root('gauss-field-help'),helpSql=ui.root('gauss-field-help-sql');
   const helpButton=name=>ui.d.querySelector(`[data-gauss-field-help="${name}"]`);
   const showHelp=name=>{
    helpButton(name).click();
    assert.equal(helpButton(name).getAttribute('aria-expanded'),'true');
    assert.equal(fieldHelp.hidden,false);
   };
   showHelp('slot');
   assert.match(helpSql.textContent,/pg_get_replication_slots/);
   assert.match(ui.root('gauss-field-help-text').textContent,/slot_name/);
   assert.equal(ui.root('gauss-field-help-slot-query').hidden,false);
   const createSlot=ui.root('gauss-field-help-slot-create');
   const createSql=ui.root('gauss-field-help-slot-create-sql');
   assert.equal(createSlot.hidden,false);
   assert.match(createSql.textContent,/pg_catalog\.pg_create_logical_replication_slot/);
   assert.match(createSql.textContent,cluster?/'rm_task_csn', 'mppdb_decoding', 1/:/'rm_task_lsn', 'mppdb_decoding', 0/);
   assert.match(ui.root('gauss-field-help-slot-create-text').textContent,cluster?/confirmed_csn/:/confirmed_flush/);
   if(!cluster){
    let copied;
    Object.defineProperty(ui.w.navigator,'clipboard',{value:{writeText:async value=>{copied=value;}}});
    createSlot.querySelector('button').click();await flush();
    assert.equal(copied,createSql.textContent);
   }
   showHelp('position');
   assert.equal(createSlot.hidden,true);
   assert.equal(helpButton('slot').getAttribute('aria-expanded'),'false');
   assert.match(helpButton('position').getAttribute('aria-label'),cluster?/初始 CSN/:/起点 LSN/);
   assert.match(helpSql.textContent,cluster?/EXECUTE DIRECT ON DATANODES/:/confirmed_flush/);
   if(cluster){
    assert.match(helpSql.textContent,/slot_name = ''rm_orders''/);
    showHelp('port');
    assert.equal(helpSql.textContent,'SHOW port;');
    assert.match(ui.root('gauss-field-help-text').textContent,/加 1/);
    assert.match(ui.root('gauss-field-help-note').textContent,/haPort/);
    helpButton('port').click();
   }else{
    assert.equal(ui.root('gauss-cs-port').hidden,true);
    helpButton('position').click();
   }
   assert.equal(fieldHelp.hidden,true);
   if(cluster){
    assert.match(ui.root('gauss-position-label').textContent,/CSN/);
    f.gaussReplicationPort.value='9001';
    f.gaussReplicationPort.dispatchEvent(new ui.w.Event('input'));
    assert.match(ui.root('gauss-cn-port-default').textContent,/9001/);
   }
   f.gaussDedicatedSlot.checked=true;
   if(scope==='DATABASE')assert.equal(f.pgSchemas.closest('label').hidden,true);
   else{
    const dialog=await ui.picker(f.pgSchemas.closest('label'));
    if(scope==='TABLES')await ui.navigate(dialog,'sales');
    ui.choice(dialog,scope==='TABLES'?'orders':'sales').click();await ui.navigate(dialog,'应用勾选');
   }
   if(cluster&&scope==='TABLES'){
    f.gaussStartLsn.value='1';
    ui.root('next-step').click();await flush();
    assert.equal(ui.root('step-1').classList.contains('hidden'),true);
    assert.match(f.gaussStartLsn.validationMessage,/2014/);
    f.gaussStartLsn.value='2014';
   }
   const cutoff=ui.requests.length;
   ui.root('next-step').click();await flush();
   assert.equal(ui.root('step-1').classList.contains('hidden'),false);
   assert.equal(f.targetType.value,product);
   assert.equal(f.syncMode.value,syncMode);
   const canSetPolicy=cluster||(topology==='CENTRALIZED'&&mode==='FULL_AND_INCREMENTAL');
   assert.equal(f.gaussDdlPolicy.disabled,!canSetPolicy);
   assert.equal(ui.root('gauss-ddl-policy-fields').classList.contains('hidden'),!canSetPolicy);
   if(canSetPolicy){
    assert.equal(f.gaussDdlPolicy.value,'AUTO');
    assert.equal(ui.root('gauss-ddl-policy-fields').hidden,false);
    if(manualReview)ui.change(f.gaussDdlPolicy,'REVIEW');
   }
   if(scope==='DATABASE'){
    assert.deepEqual(ui.requests.slice(cutoff).map(request=>[request.schema,request.after]),[
     [undefined,undefined],['sales',undefined],['sales','orders']]);
   }
   if(mode==='INCREMENTAL'&&!distributed)assert.equal(f.businessStructurePolicy.value,'USE_EXISTING');
   f.targetSchema.value='replica';
   ui.change(ui.root('wizard-target-connection').querySelector('select'),'target');
   ui.root('next-step').click();
   assert.equal(ui.root('step-2').classList.contains('hidden'),false);
   assert.match(ui.root('wizard-plan-summary').textContent,cluster?/rm_orders.*2014/:/rm_orders.*0\/100/);
   form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
   const payload=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body);
   assert.equal(payload.config.gaussDdlPolicy,canSetPolicy?(manualReview?'REVIEW':'AUTO'):undefined);
   assert.equal(payload.config.source.expectedVersion,'505.2.1.SPC0800');
   assert.deepEqual(payload.config.source.gaussdbCdc,{profile:cluster?'DISTRIBUTED_CN_CSN_EXPERIMENTAL':distributed
    ?'DISTRIBUTED_DN_SQL_LSN_EXPERIMENTAL':'CENTRALIZED_B_SQL_LSN_EXPERIMENTAL',slot:'rm_orders',
    ...(cluster?{startCsn:'2014',replicationPort:9001}:{startLsn:'0/100'}),
    ...(distributed?{nodeName:'dn_6001'}:{})});
   assert.deepEqual(payload.config.sourceTables,{sales:scope==='DATABASE'?['orders','line_items']:['orders']});
   assert.equal(payload.config.targets[0].syncMode||'SNAPSHOT_AND_INCREMENTAL',syncMode);
   assert.equal(payload.bindings.source.revision,'src');
  }finally{ui.dom.window.close();}
 }
});

test('GaussDB creates a dedicated slot on explicit request and offers the exact SQL after a permission failure',async()=>{
 for(const [topology,position,value,order] of [
  ['CENTRALIZED','lsn','EFF/3C1195A8',0],
  ['DISTRIBUTED','csn','31100712',1]
 ]){
  const ui=wizardCatalogue([
   {id:'gauss',name:'GaussDB',product:'GAUSSDB',endpoint:'jdbc:postgresql://gauss:8000/testdb',
    revision:'source-rev',roles:{SOURCE:{}}}
  ],[{id:'GAUSSDB',connectionExplorer:'LOCAL_GAUSSDB'}],()=>({kind:'CATALOG',items:[]}),
  [...additionalSources,{id:'GAUSSDB',role:'SOURCE',status:'AVAILABLE'}]);
  const fallback=ui.w.fetch,attempts=[];
  let denied=true;
  ui.w.fetch=async(path,options)=>{
   if(path.endsWith('/gauss-source-options'))return {ok:true,status:200,json:async()=>({
    revision:'source-rev',topology,database:'testdb',snapshot:true,incremental:true,fullAndIncremental:true,slots:[],
    ...(order?{slotCreatePermission:true,cnIssue:'GAUSSDB_CDC_CN_DN_CHECK_DENIED'}:{})
   })};
   if(path.endsWith('/gauss-replication-slot')){
    const request=JSON.parse(options.body);
    attempts.push(request);
    const slot='rm_'+request.requestId.slice(3);
    return {ok:true,status:200,json:async()=>denied
     ?{slot,issue:'GAUSSDB_SLOT_CREATE_PERMISSION_DENIED'}:{slot,[position]:value}};
   }
   return fallback(path,options);
  };
  try{
   await login(ui);ui.root('new-task').click();await flush();
   const f=ui.root('create-form').elements,button=ui.root('gauss-provision-slot');
   ui.change(f.sourceType,'GAUSSDB');
   ui.change(ui.root('wizard-source-connections').querySelector('select'),'gauss');await flush();
   assert.equal(ui.root('gauss-slot-provision').hidden,true);
   ui.change(f.gaussSourceProfile,'FULL_AND_INCREMENTAL');
   assert.equal(button.disabled,false);
   assert.equal(attempts.length,0);
   if(order)assert.match(ui.root('gauss-slot-provision-status').textContent,/无法通过 CN 核对各主 DN/);
   button.click();await flush();
   assert.equal(attempts.length,1);
   assert.equal(attempts[0].topology,topology);
   assert.equal(attempts[0].database,'testdb');
   const slot='rm_'+attempts[0].requestId.slice(3);
   assert.match(ui.root('gauss-slot-provision-status').textContent,new RegExp(slot+'.*没有建槽权限'));
   assert.equal(ui.root('gauss-field-help-slot-create').hidden,false);
   assert.match(ui.root('gauss-field-help-slot-create-sql').textContent,new RegExp("'"+slot+"', 'mppdb_decoding', "+order));
   assert.match(ui.root('gauss-field-help-slot-check-sql').textContent,new RegExp(slot));
   assert.match(ui.root('gauss-field-help-slot-check-sql').textContent,order?/EXECUTE DIRECT ON DATANODES/:/confirmed_flush/);
   assert.equal(f.gaussStartLsn.value,'');
   denied=false;button.click();await flush();
   assert.deepEqual(attempts[0],attempts[1]);
   assert.equal(f.gaussStartSlot.value,slot);
   assert.equal(f.gaussStartLsn.value,value);
   assert.equal(f.gaussDedicatedSlot.checked,true);
   assert.equal(button.hidden,true);
  }finally{ui.dom.window.close();}
 }
});

test('GaussDB wizard distinguishes slot format, activity, permissions and unsupported probes',async()=>{
 const ui=wizardCatalogue([
  {id:'source',name:'GaussDB',product:'GAUSSDB',endpoint:'jdbc:postgresql://gauss:8000/testdb',
   revision:'source-rev',roles:{SOURCE:{}}}
 ],[{id:'GAUSSDB',connectionExplorer:'LOCAL_GAUSSDB'}],()=>({kind:'CATALOG',items:[]}),
 [...additionalSources,{id:'GAUSSDB',role:'SOURCE',status:'AVAILABLE'}]);
 const fallback=ui.w.fetch;
 const base={revision:'source-rev',topology:'CENTRALIZED',snapshot:true,incremental:true,fullAndIncremental:true,slots:[]};
 let observation={...base,slotIssue:'GAUSSDB_SLOT_PROBE_ACTIVE',
  slotProblems:{foreign_slot:'GAUSSDB_SLOT_PROBE_FOUND_CSN',busy:'GAUSSDB_SLOT_PROBE_ACTIVE'}};
 let error;
 ui.w.fetch=async(path,options)=>path.endsWith('/gauss-source-options')
  ?{ok:!error,status:error?409:200,json:async()=>error?{code:error}:observation}:fallback(path,options);
 try{
  await login(ui);ui.root('new-task').click();await flush();
  const f=ui.root('create-form').elements,status=ui.root('gauss-slot-status');
  ui.change(f.sourceType,'GAUSSDB');
  ui.change(ui.root('wizard-source-connections').querySelector('select'),'source');await flush();
  assert.equal(f.gaussSourceProfile.value,'SNAPSHOT');
  assert.equal(status.hidden,false);
  assert.match(status.textContent,/正在被会话使用.*找到 CSN 槽.*需要空闲 LSN 槽/);
  assert.equal(ui.root('gauss-lsn-guide').hidden,false);
  assert.match(ui.root('gauss-lsn-guide').querySelector('code').textContent,/confirmed_flush/);
  ui.change(f.gaussSourceProfile,'INCREMENTAL');
  const reload=async()=>{ui.root('wizard-reload-gauss-source').click();await flush();};
  observation={...base,slots:[{name:'ready',lsn:'0/16'}],slotProblems:{busy:'GAUSSDB_SLOT_PROBE_ACTIVE'},
   captureRoleIssue:'GAUSSDB_REPLICATION_ATTRIBUTE_MISSING'};
  await reload();
  assert.equal(f.gaussStartLsn.value,'0/16');
  assert.match(ui.root('gauss-source-status').textContent,/缺少 REPLICATION 属性/);
  f.gaussStartSlot.value='busy';f.gaussStartSlot.dispatchEvent(new ui.w.Event('input'));
  assert.match(status.textContent,/正在被会话使用/);
  assert.equal(f.gaussStartLsn.value,'');
  observation={...base,slotError:'GAUSSDB_SLOT_PROBE_CATALOG_DENIED'};
  await reload();assert.match(status.textContent,/无权读取逻辑复制槽目录/);
  observation={...base,topology:'DISTRIBUTED',slots:[{name:'busy'}],slotProblems:{busy:'GAUSSDB_SLOT_PROBE_CSN_MISMATCH'}};
  await reload();assert.match(status.textContent,/探测到的 CSN 不一致/);
  observation={...base,incremental:false,fullAndIncremental:false,cnIssue:'GAUSSDB_SLOT_PROBE_LOGICAL_WAL_REQUIRED'};
  await reload();assert.match(ui.root('gauss-source-status').textContent,/wal_level/);
  assert.equal(status.hidden,true);
  error='CONNECTION_AUTHENTICATION_REJECTED';
  await reload();assert.match(ui.root('gauss-source-status').textContent,/源端账号登录被拒绝/);
 }finally{ui.dom.window.close();}
});

test('automatic refresh preserves opened task details and restores the viewport', async()=>{
 const task={id:'refresh-view',revision:'r',formatVersion:1,desired:'STOPPED',workerState:'STOPPED',
  status:{},operations:[{id:'one',action:'CHECK',status:'SUCCEEDED',result:{data:1}}]};
 const ui=setup([task]);
 try{
  await login(ui);ui.d.querySelector('[data-task-id=refresh-view]').click();
  const root=ui.d.getElementById('task-detail');
  root.querySelector('[data-task-operation=one] details').open=true;
  task.operations.push({id:'two',action:'CHECK',status:'SUCCEEDED',result:{data:2}});
  let scrollY=650,restored=0;
  Object.defineProperty(ui.w,'scrollY',{get:()=>scrollY});
  ui.w.scrollTo=({top})=>{restored=top;scrollY=top;};
  const replace=root.replaceChildren.bind(root);
  root.replaceChildren=(...children)=>{replace(...children);scrollY=315;};
  await ui.w.RivomeshConfiguration.refresh();
  assert.equal(root.querySelector('[data-task-operation=one] details').open,true);
  assert.equal(root.querySelector('[data-task-operation=two] details').open,false);
  assert.equal(restored,650);
 }finally{ui.dom.window.close();}
});

test('wizard catalogue uses the correct message destination and rejects stale results or controls',async()=>{
 let late=null,mismatch=true;
 const ui=wizardCatalogue([
  {id:'capture',name:'Capture',product:'MYSQL',endpoint:'jdbc:mysql://mysql',revision:'m-1',roles:{SOURCE:{}}},
  {id:'kafka',name:'Kafka',product:'KAFKA',endpoint:'kafka://broker:9092',revision:'k-1',roles:{SINK:{}}},
  {id:'redis',name:'Redis',product:'REDIS_STREAMS',endpoint:'redis://broker:6379/0',revision:'r-1',roles:{SINK:{}}}
 ],[{id:'KAFKA',connectionExplorer:'LOCAL_KAFKA_TOPICS'},{id:'REDIS_STREAMS',connectionExplorer:'LOCAL_REDIS_STREAMS'}],request=>{
  if(request.id==='redis')return {kind:'STREAM',items:[{name:'retained:events'}]};
  if(mismatch)return {revision:'new',kind:'TOPIC',items:[{name:'wrong.generation'}]};
  if(!request.after)return {kind:'TOPIC',items:[{name:'events.current'}],next:'events.current'};
  return new Promise(resolve=>late=resolve);
 });
 try{
  await login(ui);ui.root('new-task').click();
  const form=ui.root('create-form'),f=form.elements,source=ui.root('wizard-source-connections');
  Object.assign(f.jobId,{value:'messages'});f.clusterId.value='source';f.sourceDatabase.value='sales';
  await flush();ui.change(source.querySelector('select'),'capture');ui.root('next-step').click();
  const primary=ui.root('wizard-target-connection');
  ui.change(f.targetType,'KAFKA');f.targetSchema.value='events';ui.change(primary.querySelector('select'),'kafka');
  const topic=ui.root('primary-messaging').querySelector('[data-field=topic]');
  let dialog=await ui.picker(primary);
  assert.equal(ui.choice(dialog,'wrong.generation'),undefined);
  assert.match(dialog.textContent,/刷新后重试/);
  mismatch=false;await ui.navigate(dialog,'重新读取');
  const stale=ui.choice(dialog,'events.current');
  await ui.navigate(dialog,'下一页');
  assert.equal(ui.requests.at(-1).after,'events.current');
  stale.click();assert.equal(topic.value,'rivomesh.events');
  ui.change(primary.querySelector('select'),'');
  late({kind:'TOPIC',items:[{name:'stale.late'}]});await flush();
  assert.equal(dialog.isConnected,false);
  assert.equal(primary.querySelector('[data-wizard-object-picker]'),null);
  assert.equal(topic.value,'rivomesh.events');
  ui.change(primary.querySelector('select'),'kafka');
  dialog=await ui.picker(primary);ui.choice(dialog,'events.current').click();
  assert.equal(topic.value,'events.current');
  ui.root('add-target').click();
  const card=ui.d.querySelector('#extra-targets .target-settings');
  ui.change(card.querySelector('[data-field=product]'),'REDIS_STREAMS');
  const stream=card.querySelector('[data-field=stream]');
  card.querySelector('.mapping-fields input').value='downstream';
  const extra=card.querySelector('.wizard-target-slot');
  ui.change(extra.querySelector('select'),'redis');
  dialog=await ui.picker(extra);ui.choice(dialog,'retained:events').click();
  assert.equal(stream.value,'retained:events');
  assert.ok(ui.requests.every(request=>request.role==='SINK'));
  ui.root('next-step').click();
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const payload=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body);
  assert.equal(payload.config.targets[0].messaging.topic,'events.current');
  assert.equal(payload.config.targets[1].messaging.stream,'retained:events');
  assert.deepEqual(payload.bindings.targets,{'target-1':{id:'kafka',revision:'k-1',role:'SINK'},
   'target-2':{id:'redis',revision:'r-1',role:'SINK'}});
 }finally{ui.dom.window.close();}
});

test('key-value source wizard pins a saved connection and the configured snapshot scope',async()=>{
 const product='REDIS';
 const endpoint='redis://cache:6379/4';
 const ui=wizardCatalogue([
  {id:'cache',name:'Cache',product,endpoint,revision:'cache-1',roles:{SOURCE:{}}},
  {id:'warehouse',name:'Warehouse',product:'POSTGRESQL',endpoint:'jdbc:postgresql://warehouse/db',
   username:'writer',revision:'target-1',roles:{SINK:{}}}
 ],[{id:product,dataConnector:{name:'Redis',category:'NOSQL',available:true},roles:[{role:'SOURCE'}]},
    {id:'POSTGRESQL',connectionExplorer:'LOCAL_JDBC'}],
  ()=>({kind:'CATALOG',items:[]}),[...additionalSources,{id:product,role:'SOURCE',status:'VERIFIED'}]);
 const fetch=ui.w.fetch;
 let payload;
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/v1/tasks'&&options?.method==='POST'){
   payload=JSON.parse(options.body);
   return {ok:true,status:201,json:async()=>({id:'cache-load'})};
  }
  return fetch(path,options);
 };
 try{
  await login(ui);
  ui.root('new-task').click();
  const form=ui.root('create-form'),f=form.elements;
  f.jobId.value='cache-load';f.clusterId.value='saved-cache';
  ui.change(f.sourceType,product);
  await flush();
  ui.change(ui.root('wizard-source-connections').querySelector('select'),'cache');
  assert.equal(f.fixedDataSourceUrl.value,endpoint);
  ui.root('next-step').click();
  assert.equal(f.targetType.value,'POSTGRESQL');
  assert.equal(f.syncMode.value,'SNAPSHOT_ONLY');
  ui.change(ui.root('wizard-target-connection').querySelector('select'),'warehouse');
  f.targetSchema.value='cache_landing';
  ui.root('next-step').click();
  assert.equal(ui.root('step-2').classList.contains('hidden'),false);
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  assert.deepEqual(payload.config.databases,['redis']);
  assert.deepEqual(payload.config.source,{clusterId:'saved-cache',type:product,topology:'SINGLE',jdbc:{}});
  assert.deepEqual(payload.bindings.source,{id:'cache',revision:'cache-1',role:'SOURCE'});
 }finally{ui.dom.window.close();}
});

test('message source wizard uses a source-scoped picker and creates a credential-free task reference',async()=>{
 for(const [product,kind,endpoint,stream,scope,group] of [
  ['KAFKA','TOPIC','kafka://localhost','shipment.batch','kafka','durable-group'],
  ['REDIS_STREAMS','STREAM','redis://localhost:6379/0','shipment:batch','redis','durable-group']
 ]){
  const explorer=product==='KAFKA'?'LOCAL_KAFKA_TOPICS':'LOCAL_REDIS_STREAMS';
  const ui=wizardCatalogue([
   {id:'events',name:'Events',product,endpoint,username:'reader',revision:'source-pin',roles:{SOURCE:{}}},
   {id:'warehouse',name:'Warehouse',product:'POSTGRESQL',endpoint:'jdbc:postgresql://warehouse/db',
    username:'writer',revision:'target-pin',roles:{SINK:{}}},
   {id:'journal',name:'Journal',product:'POSTGRESQL',endpoint:'jdbc:postgresql://journal/db',
    username:'log-writer',revision:'journal-pin',roles:{SINK:{}}}
  ],[{id:product,connectionExplorer:explorer},{id:'POSTGRESQL',connectionExplorer:'LOCAL_JDBC'}],
   ()=>({kind,items:[{name:stream}]}),[...additionalSources,{id:product,role:'SOURCE',status:'PARTIALLY_VERIFIED'}]);
  const fetch=ui.w.fetch;
  let payload;
  ui.w.fetch=async(path,options)=>{
   if(path==='/api/v1/tasks'&&options?.method==='POST'){
    payload=JSON.parse(options.body);
    return {ok:true,status:201,json:async()=>({id:'bound-message'})};
   }
   return fetch(path,options);
  };
  try{
   await login(ui);
   ui.root('new-task').click();
   const form=ui.root('create-form'),f=form.elements,source=ui.root('wizard-source-connections');
   f.jobId.value='bound-message';f.clusterId.value='message-cluster';
   ui.change(f.sourceType,product);
   await flush();
   ui.change(source.querySelector('select'),'events');
   const dialog=await ui.picker(source);
   ui.choice(dialog,stream).click();
   assert.equal(ui.requests.at(-1).role,'SOURCE');
   (product==='KAFKA'?f.kafkaSourceGroup:f.streamSourceDurable).value=group;
   ui.root('next-step').click();
   assert.equal(f.targetType.value,'POSTGRESQL');
   assert.equal(f.syncMode.value,'INCREMENTAL_ONLY');
   assert.equal(f.syncMode.querySelector('[value=SNAPSHOT_ONLY]').disabled,true);
   assert.equal(f.targetType.querySelector('[value=REDIS_STREAMS]').disabled,true);
   ui.change(ui.root('wizard-target-connection').querySelector('select'),'warehouse');
   ui.change(f.journalMode,'EXTERNAL');
   ui.change(ui.root('wizard-journal-connection').querySelector('select'),'journal');
   f.targetSchema.value='message_landing';
   ui.root('next-step').click();
   assert.equal(ui.root('step-2').classList.contains('hidden'),false);
   form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
   await flush();
   assert.ok(payload);
   assert.deepEqual(payload.config.databases,[scope]);
   assert.deepEqual(payload.config.source[product==='KAFKA'?'kafka':'redisStreams'],
    {[product==='KAFKA'?'topic':'stream']:stream,groupId:group,start:'EARLIEST'});
   assert.deepEqual(payload.bindings.source,{id:'events',revision:'source-pin',role:'SOURCE'});
   assert.deepEqual(payload.bindings.targets['target-1'],{id:'warehouse',revision:'target-pin',role:'SINK'});
   assert.deepEqual(payload.bindings.journal,{id:'journal',revision:'journal-pin',role:'SINK'});
   assert.doesNotMatch(JSON.stringify(payload.config),/localhost|jdbc:|password|log-writer/);
  }finally{ui.dom.window.close();}
 }
});

test('EMQX target restricts MySQL tasks to incremental delivery and exposes the MQTT topic',async()=>{
 const ui=wizardCatalogue([],[{id:'EMQX',roles:[{role:'SINK'}]}],()=>assert.fail('Unexpected browse'),
  [...additionalSources,{id:'EMQX',role:'SOURCE',status:'PLANNED'},{id:'EMQX',role:'SINK',status:'VERIFIED'}]);
 try{
  await login(ui);
  ui.root('new-task').click();
  const wizard=ui.root('create-form').elements;
  ui.change(wizard.sourceType,'MYSQL');
  ui.change(wizard.targetType,'EMQX');
  assert.equal(wizard.targetType.value,'EMQX');
  assert.equal(wizard.syncMode.value,'INCREMENTAL_ONLY');
  assert.equal(wizard.syncMode.querySelector('[value=SNAPSHOT_ONLY]').disabled,true);
  assert.equal(wizard.metadataSchema.disabled,true);
  const destination=ui.root('primary-messaging');
  assert.equal(destination.querySelector('[data-field=topic]').disabled,false);
  assert.equal(destination.querySelector('[data-field=replicas]').disabled,true);
  ui.change(wizard.sourceType,'POSTGRESQL');
  assert.equal(wizard.targetType.querySelector('[value=EMQX]').disabled,true);
 }finally{ui.dom.window.close();}
});

test('RabbitMQ has one product control and keeps separate AMQP and Stream capabilities',async()=>{
 const rows=[
  {id:'RABBITMQ_QUEUE',role:'SOURCE',status:'VERIFIED'},
  {id:'RABBITMQ',role:'SINK',status:'VERIFIED'},
  {id:'RABBITMQ_STREAM',role:'SOURCE',status:'VERIFIED'},
  {id:'RABBITMQ_STREAM',role:'SINK',status:'VERIFIED'}
 ];
 const ui=wizardCatalogue([{id:'shared-amqp',name:'Shared AMQP',product:'RABBITMQ',
  endpoint:'amqps://rabbit:5671',revision:'amqp-rev',roles:{SOURCE:{},SINK:{}}}],
 [{id:'MYSQL',roles:[{role:'SOURCE'}]},{id:'RABBITMQ',roles:[{role:'SOURCE'},{role:'SINK'}]},
  {id:'RABBITMQ_QUEUE',roles:[{role:'SOURCE'}]},{id:'RABBITMQ_STREAM',roles:[{role:'SOURCE'},{role:'SINK'}]}],
 ()=>assert.fail('Unexpected browse'),[...additionalSources,...rows]);
 const rabbitChoices=picker=>[...picker.querySelectorAll('.connection-product-option')]
  .filter(item=>item.dataset.product.startsWith('RABBITMQ'));
 try{
  await login(ui);
  ui.root('adapters-nav').click();
  const cards=ui.root('adapter-list').querySelectorAll('[data-adapter-product^=RABBITMQ]');
  assert.equal(cards.length,1);
  assert.ok(cards[0].querySelector('.adapter-card-heading .badge.good'));
  assert.equal(cards[0].querySelectorAll('.adapter-role .badge.good').length,4);
  assert.deepEqual([...cards[0].querySelectorAll('.adapter-protocol')].map(group=>group.querySelectorAll('.adapter-role').length),[2,2]);

  ui.root('connections-nav').click();await flush();
  ui.root('connection-create').click();
  const form=ui.root('connection-form');
  const productPicker=form.elements.product.closest('.connection-product-picker');
  productPicker.querySelector('.connection-product-toggle').click();
  assert.deepEqual(rabbitChoices(productPicker).map(item=>item.dataset.product),['RABBITMQ']);
  rabbitChoices(productPicker)[0].click();
  assert.equal(form.elements.product.value,'RABBITMQ');
  const protocol=productPicker.querySelector('.connection-product-protocol select');
  assert.deepEqual([...protocol.options].map(option=>option.value),['RABBITMQ','RABBITMQ_STREAM']);
  assert.equal(form.querySelector('[data-connection-role=SOURCE]').classList.contains('hidden'),false);
  assert.equal(form.querySelector('[data-connection-role=SINK]').classList.contains('hidden'),false);
  ui.change(protocol,'RABBITMQ_STREAM');
  assert.match(form.elements.endpoint.placeholder,/rabbitmq-stream:/);
  ui.root('connection-close').click();
  ui.root('tasks-nav').click();
  ui.root('new-task').click();
  const task=ui.root('create-form').elements;
  const sourcePicker=task.sourceType.closest('.connection-product-picker');
  sourcePicker.querySelector('.connection-product-toggle').click();
  assert.equal(rabbitChoices(sourcePicker).length,1);
  rabbitChoices(sourcePicker)[0].click();
  await flush();
  assert.equal(task.sourceType.value,'RABBITMQ_QUEUE');
  assert.ok(ui.root('wizard-source-connections').querySelector('option[value=shared-amqp]'));
  const sourceProtocol=sourcePicker.querySelector('.connection-product-protocol select');
  ui.change(sourceProtocol,'RABBITMQ_STREAM');
  assert.equal(task.sourceType.value,'RABBITMQ_STREAM');
  assert.equal(task.rabbitStreamSourcePartitions.disabled,false);
  assert.equal(task.rabbitStreamSourcePartitions.min,'2');
  assert.equal(task.rabbitStreamSourcePartitions.max,'8');
  assert.equal(ui.root('wizard-source-connections').querySelector('option[value=shared-amqp]'),null);
  for(const source of ['MYSQL','POSTGRESQL','ORACLE','SQLSERVER']){
   ui.change(task.sourceType,source);
   const targetPicker=task.targetType.closest('.connection-product-picker');
   targetPicker.querySelector('.connection-product-toggle').click();
   assert.equal(rabbitChoices(targetPicker).length,1);
   rabbitChoices(targetPicker)[0].click();
   ui.change(targetPicker.querySelector('.connection-product-protocol select'),'RABBITMQ_STREAM');
   assert.equal(task.targetType.value,'RABBITMQ_STREAM');
   const partitions=ui.root('primary-messaging').querySelector('[data-field=superStreamPartitions]');
   assert.equal(partitions.disabled,false);
   assert.equal(partitions.required,false);
   assert.equal(partitions.closest('label').classList.contains('hidden'),false);
   assert.equal(task.syncMode.value,'INCREMENTAL_ONLY');
   assert.equal(task.syncMode.querySelector('[value=SNAPSHOT_ONLY]').disabled,true);
   assert.equal(task.syncMode.querySelector('[value=SNAPSHOT_AND_INCREMENTAL]').disabled,true);
  }
 }finally{ui.dom.window.close();}
});

test('additional broker sources select saved connections and send only consumption settings',async()=>{
 for(const profile of [
  {id:'IBM_MQ',key:'ibmMq',namespace:'ibmmq',endpoint:'ibmmq://broker:1414/QM1/APP.SVRCONN',
   fields:{ibmMqSourceQueue:'DEV.QUEUE.1',ibmMqSourceMaxKiB:'128'},
   settings:{queue:'DEV.QUEUE.1',maxMessageBytes:131072}},
  {id:'EMQX',key:'emqx',namespace:'emqx',endpoint:'mqtts://broker:8883',
   fields:{emqxSourceTopic:'orders/created',emqxSourceSessionExpiry:'7200',emqxSourceMaxKiB:'128'},
   settings:{topic:'orders/created',sessionExpirySeconds:7200,maxMessageBytes:131072}},
  {id:'RABBITMQ_QUEUE',key:'rabbitQueue',namespace:'rabbitmq',endpoint:'amqps://rabbit:5671/%2F',
   fields:{rabbitQueueSourceQueue:'orders.quorum'},settings:{queue:'orders.quorum'}},
  {id:'RABBITMQ_STREAM',key:'rabbitStream',namespace:'rabbitmq',endpoint:'rabbitmq-stream://rabbit:5552/%2F',
   fields:{rabbitStreamSourceStream:'orders',rabbitStreamSourceConsumer:'warehouse',rabbitStreamSourcePartitions:'3'},
   settings:{stream:'orders',consumer:'warehouse',superStreamPartitions:3,maxMessageBytes:262144}},
  {id:'ROCKETMQ',key:'rocketmq',namespace:'rocketmq',endpoint:'rocketmq://nameserver:9876',
   fields:{rocketSourceTopic:'orders',rocketSourceGroup:'warehouse',rocketSourceStart:'LATEST'},
   settings:{topic:'orders',groupId:'warehouse',start:'LATEST'}},
  {id:'ACTIVEMQ_ARTEMIS',key:'artemis',namespace:'artemis',endpoint:'artemis://broker:61616',
   fields:{artemisSourceQueue:'orders',artemisSourceMaxKiB:'192'},settings:{queue:'orders',maxMessageBytes:196608}},
  {id:'ACTIVEMQ_CLASSIC',key:'classic',namespace:'classic',endpoint:'activemq://broker:61616',
   fields:{classicSourceQueue:'orders',classicSourceMaxKiB:'128'},settings:{queue:'orders',maxMessageBytes:131072}}
 ]){
  const ui=wizardCatalogue([
   {id:'events',name:'Events',product:profile.id,endpoint:profile.endpoint,revision:'source-pin',roles:{SOURCE:{}}},
   {id:'warehouse',name:'Warehouse',product:'POSTGRESQL',endpoint:'jdbc:postgresql://warehouse/db',
    username:'writer',revision:'target-pin',roles:{SINK:{}}}
  ],[{id:profile.id,roles:[{role:'SOURCE'}]},{id:'POSTGRESQL',roles:[{role:'SINK'}]}],
   ()=>assert.fail('The profile has no object picker'),[...additionalSources,{id:profile.id,role:'SOURCE',status:'PARTIALLY_VERIFIED'}]);
  const fetch=ui.w.fetch;
  let payload;
  ui.w.fetch=async(path,options)=>{
   if(path==='/api/v1/tasks'&&options?.method==='POST'){
    payload=JSON.parse(options.body);
    return {ok:true,status:201,json:async()=>({id:'saved-broker'})};
   }
   return fetch(path,options);
  };
  try{
   await login(ui);ui.root('new-task').click();
   const form=ui.root('create-form'),f=form.elements;
   f.jobId.value='saved-broker';f.clusterId.value='orders';
   ui.change(f.sourceType,profile.id);
   await flush();
   const picker=ui.root('wizard-source-connections').querySelector('select');
   assert.deepEqual([...picker.options].map(option=>option.value),['','events']);
   for(const [field,value] of Object.entries(profile.fields))f[field].value=value;
   ui.root('next-step').click();
   assert.equal(ui.root('step-1').classList.contains('hidden'),true);
   ui.change(picker,'events');ui.root('next-step').click();
   assert.equal(f.targetType.value,'POSTGRESQL');
   assert.equal(f.syncMode.value,'INCREMENTAL_ONLY');
   assert.equal(f.targetType.querySelector('[value=KAFKA]').disabled,profile.id!=='ROCKETMQ');
   assert.equal(f.targetType.querySelector('[value=RABBITMQ_STREAM]').disabled,profile.id!=='ROCKETMQ');
   ui.change(ui.root('wizard-target-connection').querySelector('select'),'warehouse');
   f.targetSchema.value='orders_copy';
   ui.root('next-step').click();
   form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
   await flush();
   assert.deepEqual(payload.config.databases,[profile.namespace]);
   assert.deepEqual(payload.config.source,{type:profile.id,clusterId:'orders',[profile.key]:profile.settings});
   assert.deepEqual(payload.bindings.source,{id:'events',revision:'source-pin',role:'SOURCE'});
   assert.doesNotMatch(JSON.stringify(payload.config),/password|jdbc:|:\/\//);
  }finally{ui.dom.window.close();}
 }
});

test('connection role fields and preflight follow the enabled role without exposing credentials',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 let saved,request;
 ui.w.fetch=async(path,options)=>{
  const response=value=>({ok:true,status:200,json:async()=>value});
  if(path==='/api/connection-products')return response([{id:'MYSQL',
   roles:[{role:'SOURCE',status:'AVAILABLE'},{role:'SINK',status:'AVAILABLE'}],connectionPreflight:'LOCAL_JDBC'}]);
  if(path.startsWith('/api/connections?'))return response({connections:saved?[saved]:[],next:null});
  if(path==='/api/connections'&&options.method==='POST'){
   const body=JSON.parse(options.body);
   assert.equal(body.username,'writer');assert.equal(body.credential,'write-only');
   assert.deepEqual(body.roles,{SINK:{managementSchema:'receipts'}});
   saved={id:body.id,product:body.product,endpoint:body.endpoint,name:body.name,username:body.username,revision:'r1',
    status:'UNTESTED',roles:{SINK:{managementSchema:'receipts'}}};
   return response(saved);
  }
  if(path==='/api/connections/warehouse/preflight'){
   request=JSON.parse(options.body);
   return response({role:'SINK',nodeId:'executor-1',revision:'r1',observedAt:'2026-11-27T10:00:00Z',
    checks:[{id:'LOGIN',status:'VERIFIED'},{id:'DESTINATION_WRITE',status:'NOT_CHECKED'}]});
  }
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('connections-nav').click();await flush();
  ui.d.getElementById('connection-create').click();
  const form=ui.d.getElementById('connection-form'),fields=form.elements;
  fields.connectionId.value='warehouse';fields.name.value='Warehouse';
  fields.endpoint.value='jdbc:mysql://warehouse.example:3306';
  const source=form.querySelector('[data-connection-role=SOURCE]'),sink=form.querySelector('[data-connection-role=SINK]');
  assert.equal(source.querySelector('[data-role-enabled]').checked,true);
  assert.equal(sink.querySelector('[data-role-value=managementSchema]').disabled,true);
  sink.querySelector('[data-role-enabled]').click();
  source.querySelector('[data-role-value=database]').value='stale-source';
  source.querySelector('[data-role-enabled]').click();
  fields.username.value='writer';
  fields.credential.value='write-only';
  sink.querySelector('[data-role-value=managementSchema]').value='receipts';
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.equal(fields.credential.value,'');
  assert.equal(ui.d.querySelector('[data-connection-check=SOURCE]'),null);
  ui.d.querySelector('[data-connection-check=SINK]').click();await flush();
  assert.deepEqual(request,{expectedRevision:'r1',role:'SINK'});
  const result=ui.d.getElementById('connection-readiness-title').closest('dialog');
  assert.match(result.textContent,/执行.*executor-1|测试节点.*executor-1/);
  assert.match(result.textContent,/目标写入权限.*未执行/);
  assert.doesNotMatch(result.textContent,/write-only/);
 }finally{ui.dom.window.close();}
});

test('openGauss readiness shows separate verify and change instructions, then reruns the saved revision',async()=>{
 const ui=setup(),fallback=ui.w.fetch,requests=[];
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/connections/gauss/preflight')return fallback(path,options);
  requests.push(JSON.parse(options.body));
  const checks=requests.length===1?[
   {id:'OPENGAUSS_PRIMARY',status:'VERIFIED'},
   {id:'OPENGAUSS_PG_COMPATIBILITY',status:'FAILED',evidence:'OPENGAUSS_COMPATIBILITY_MISMATCH'},
   {id:'OPENGAUSS_SUBSCRIPTION',status:'FAILED',evidence:'OPENGAUSS_SUBSCRIPTION_DISABLED'},
   {id:'OPENGAUSS_LOGICAL_WAL',status:'UNKNOWN',evidence:'METADATA_ACCESS_DENIED'},
   {id:'SOURCE_CDC',status:'FAILED',evidence:'CAPTURE_PREREQUISITE_FAILED'}
  ]:[{id:'OPENGAUSS_SUBSCRIPTION',status:'VERIFIED'}];
  return {ok:true,status:200,json:async()=>({role:'SOURCE',nodeId:'local',revision:'r1',observedAt:'2026-11-27T10:00:00Z',checks})};
 };
 try{
  await login(ui);
  await ui.w.RivomeshConnectionReadiness.open({id:'gauss',name:'本地的 openGauss',revision:'r1'},'SOURCE');
  const dialog=ui.d.getElementById('connection-readiness-title').closest('dialog');
  const rows=[...dialog.querySelectorAll('li')];
  assert.match(rows[0].textContent,/主库已验证/);
  assert.equal(rows[0].querySelector('details'),null);
  assert.match(rows[1].textContent,/数据库管理员.*CREATE DATABASE/);
  assert.deepEqual([...rows[2].querySelectorAll('pre')].map(pre=>pre.textContent),
   ['SHOW enable_subscription;','enable_subscription = on']);
  assert.equal(rows[2].querySelector('details').open,true);
  assert.match(rows[3].textContent,/核对读取系统参数/);
  assert.deepEqual([...rows[3].querySelectorAll('pre')].map(pre=>pre.textContent),['SHOW wal_level;']);
  assert.match(rows[4].textContent,/处理上方未通过的检查项/);
  const retry=dialog.querySelector('.dialog-footer button');
  assert.equal(retry.textContent,'重新检查');
  retry.click();await flush();
  assert.equal(requests.length,2);
  assert.deepEqual(requests[1],{expectedRevision:'r1',role:'SOURCE'});
  assert.match(dialog.textContent,/逻辑订阅开关已验证/);
  assert.doesNotMatch(dialog.textContent,/enable_subscription = on/);
 }finally{ui.dom.window.close();}
});

for(const [product,endpoint] of Object.entries({
 KAFKA:'kafka://broker:9093',PULSAR:'pulsar+ssl://broker:6651',
 EMQX:'mqtts://broker:8883',REDIS_STREAMS:'rediss://broker:6379/0',NATS_JETSTREAM:'tls://broker:4222',
 RABBITMQ:'amqps://broker:5671/%2F',RABBITMQ_QUEUE:'amqps://broker:5671/%2F',
 RABBITMQ_STREAM:'rabbitmq-stream+tls://broker:5551/%2F',ACTIVEMQ_CLASSIC:'activemqs://broker:61617',
 ACTIVEMQ_ARTEMIS:'artemiss://broker:61616',IBM_MQ:'ibmmqs://broker:1414/QM1/APP.SVRCONN?cipherSuite=TLS_AES_128_GCM_SHA256&peerName=CN%3Dbroker'
}))test('connection UI pins a CA version without changing the '+product+' destination',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 const id='22222222-2222-4222-8222-222222222222';
 let saved;
 ui.w.fetch=async(path,options)=>{
  const response=value=>({ok:true,status:200,json:async()=>value});
  if(path==='/api/session'){
   const session=await fallback(path,options);
   return response({...await session.json(),managedFilesAvailable:true,managedBrokerCaSchemes:['KAFKA','PULSAR'].includes(product)?{}:{[product]:endpoint.split('://')[0]+'://'}});
  }
  if(path==='/api/managed-files')return response({files:[{id,kind:'CA',name:'root.pem'}]});
  if(path==='/api/managed-files/'+id+'/versions')return response([{version:2},{version:1}]);
  const entry={id:'mqtt',name:'Factory',product,revision:'r1',endpoint,
   status:'UNTESTED',username:'publisher',roles:{SINK:{}}};
  if(path==='/api/connection-products')return response([{id:product,roles:[{role:'SOURCE'},{role:'SINK'}]}]);
  if(path.startsWith('/api/connections?'))return response({connections:[entry]});
  if(path==='/api/connections/mqtt'){saved=JSON.parse(options.body);return response({...entry,revision:'r2',roles:saved.roles});}
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('connections-nav').click();await flush();
  ui.d.querySelector('[data-connection-action="edit"]').click();
  const role=ui.d.querySelector('[data-connection-role="SINK"]');
  if(product==='KAFKA'){
   const protocol=[...role.querySelectorAll('select')].find(select=>[...select.options].some(option=>option.value==='SASL_SSL'));
   protocol.value='SASL_SSL';protocol.dispatchEvent(new ui.w.Event('change',{bubbles:true}));
   ui.d.getElementById('connection-form').elements.credential.value='publisher-credential';
  }
  const button=role.querySelector('[data-connections-i18n="managedFileInsertCa"]:not([hidden])');
  assert.ok(button);button.click();await flush();
  ui.d.getElementById('connection-ca-version').value='1';
  ui.d.getElementById('connection-ca-insert').click();
  ui.d.getElementById('connection-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.equal((product==='KAFKA'?saved.roles.SINK.kafka:saved.roles.SINK).tlsTrustCertsFilePath,'rivomesh://files/'+id+'@1');
  assert.equal(saved.endpoint,endpoint);
  assert.equal(saved.roles.SOURCE,undefined);
 }finally{ui.dom.window.close();}
});

test('message connections can test the destination role and save independent Kafka TLS settings',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 let savedBody,testBody;
 ui.w.fetch=async(path,options)=>{
  const response=value=>({ok:true,status:200,json:async()=>value});
  const entry={id:'secure-kafka',name:'Secure Kafka',product:'KAFKA',revision:'r1',
   endpoint:'kafka://kafka.example:9093',status:'UNTESTED',username:'publisher',roles:{SINK:{}}};
  if(path==='/api/connection-products')return response([{id:'KAFKA',roles:[{role:'SOURCE'},{role:'SINK'}],
   connectionProbe:'LOCAL_KAFKA_SOURCE',connectionProbeRoles:['SOURCE','SINK']}]);
  if(path.startsWith('/api/connections?'))return response({connections:[entry]});
  if(path==='/api/connections/secure-kafka/test'){
   testBody=JSON.parse(options.body);
   return response({...entry,status:'REACHABLE',lastTest:{role:'SINK',revision:'r1',code:'CONNECTION_REACHABLE',
    nodeId:'local',observedAt:'2026-11-30T00:00:00Z'}});
  }
  if(path==='/api/connections/secure-kafka'){
   savedBody=JSON.parse(options.body);
   return response({...entry,revision:'r2',credentialConfigured:true,roles:{SINK:{kafka:savedBody.roles.SINK.kafka}}});
  }
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('connections-nav').click();await flush();
  assert.equal(ui.d.querySelector('[data-connection-test="SOURCE"]'),null);
  ui.d.querySelector('[data-connection-test="SINK"]').click();await flush();
  assert.deepEqual(testBody,{expectedRevision:'r1',role:'SINK'});
  ui.d.querySelector('[data-connection-action="edit"]').click();
  const role=ui.d.querySelector('[data-connection-role="SINK"]');
  const protocol=[...role.querySelectorAll('select')].find(select=>[...select.options].some(option=>option.value==='SASL_SSL'));
  protocol.value='SASL_SSL';protocol.dispatchEvent(new ui.w.Event('change',{bubbles:true}));
  const certificate=role.querySelector('[data-connections-i18n="kafkaSourceCa"]').parentElement.querySelector('input');
  certificate.value='/trust/broker.pem';
  ui.d.getElementById('connection-form').elements.credential.value='publisher-credential';
  ui.d.getElementById('connection-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.equal(savedBody.roles.SINK.kafka.securityProtocol,'SASL_SSL');
  assert.equal(savedBody.roles.SINK.kafka.tlsTrustCertsFilePath,'/trust/broker.pem');
  assert.equal(savedBody.credential,'publisher-credential');
  assert.equal(savedBody.roles.SOURCE,undefined);
 }finally{ui.dom.window.close();}
});

test('distributed GaussDB capture diagnosis is distinct from login and points to the DBA',async()=>{
 const ui=setup(),fallback=ui.w.fetch,requests=[];
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/connections/uat-gaussdb/preflight')return fallback(path,options);
  requests.push(JSON.parse(options.body));
  const hasReplication=requests.length>1;
  return {ok:true,status:200,json:async()=>({role:'SOURCE',nodeId:'local',revision:'r1',observedAt:'2026-11-30T03:53:36Z',
   checks:[{id:'LOGIN',status:'VERIFIED'},{id:'CONNECTION_DATABASE',status:'VERIFIED'},
    {id:'GAUSSDB_COORDINATOR',status:'VERIFIED',details:{kernel:'505.2.1.SPC0800',coordinators:'3',dataNodes:'3'},
     verificationSql:['SELECT pg_catalog.version()','SELECT count(*) FROM pg_catalog.pgxc_node']},
    {id:'GAUSSDB_SOURCE_MODE',status:'VERIFIED',evidence:'GAUSSDB_DISTRIBUTED_SNAPSHOT_SUPPORTED'},
    {id:'GAUSSDB_COORDINATOR_WAL',status:'VERIFIED',details:{walLevel:'logical',slots:'20',senders:'20'},
     verificationSql:["SELECT pg_catalog.current_setting('wal_level')"]},
    {id:'GAUSSDB_CAPTURE_ROLE',status:hasReplication?'VERIFIED':'FAILED',
     evidence:hasReplication?'GAUSSDB_REPLICATION_ATTRIBUTE_OBSERVED':'GAUSSDB_REPLICATION_ATTRIBUTE_MISSING',
     details:{canCreateSlot:String(hasReplication)},
     verificationSql:['SELECT rolreplication OR rolsystemadmin AS can_create_slot FROM pg_catalog.pg_roles WHERE rolname = SESSION_USER']},
    {id:'GAUSSDB_COORDINATOR_SLOTS',status:'UNKNOWN',evidence:'METADATA_ACCESS_DENIED',
     verificationSql:['SELECT count(*) FROM pg_catalog.pg_replication_slots']},
    {id:'SOURCE_CDC',status:'NOT_CHECKED',evidence:'GAUSSDB_DISTRIBUTED_CAPTURE_NOT_ATTEMPTED'}]})};
 };
 try{
  await login(ui);
  await ui.w.RivomeshConnectionReadiness.open({id:'uat-gaussdb',name:'uat-gaussdb',revision:'r1'},'SOURCE');
  const dialog=ui.d.getElementById('connection-readiness-title').closest('dialog');
  assert.match(dialog.textContent,/登录已验证/);
  assert.match(dialog.textContent,/数据库范围已验证/);
  assert.match(dialog.textContent,/GaussDB 源端全量模式已验证/);
  assert.match(dialog.textContent,/内核 505\.2\.1\.SPC0800 · CN 3 · DN 3/);
  assert.match(dialog.textContent,/CN 逻辑 WAL已验证/);
  assert.match(dialog.textContent,/此协调节点支持仅全量模式/);
  const rows=[...dialog.querySelectorAll('.connection-check-results > li')];
  const findRow=label=>rows.find(row=>row.querySelector('strong')?.textContent===label);
  const topology=findRow('GaussDB 分布式拓扑');
  assert.match(topology.textContent,/本次执行的只读 SQL.*SELECT pg_catalog.version/);
  assert.equal(topology.querySelector('details').open,false);
  const privilege=findRow('源端复制权限');
  assert.match(privilege.textContent,/查询结果 · 建槽权限 false/);
  assert.match(privilege.textContent,/更新连接的源端凭据/);
  assert.deepEqual([...privilege.querySelectorAll('pre')].map(pre=>pre.textContent),[
   'SELECT rolreplication OR rolsystemadmin AS can_create_slot FROM pg_catalog.pg_roles WHERE rolname = SESSION_USER',
   'ALTER USER rivomesh_capture WITH REPLICATION;']);
  assert.equal(privilege.querySelector('details').open,true);
  assert.match(findRow('CN 可见的当前库逻辑复制槽').textContent,/未取得查询结果/);
  assert.match(dialog.textContent,/读取增量日志未执行/);
  assert.doesNotMatch(dialog.textContent,/CAPTURE_PREREQUISITE_FAILED/);
  assert.doesNotMatch(dialog.textContent,/核对连接地址、数据库账号和凭据/);
  dialog.querySelector('.dialog-footer button').click();await flush();
  assert.deepEqual(requests,[{expectedRevision:'r1',role:'SOURCE'},{expectedRevision:'r1',role:'SOURCE'}]);
  assert.match(dialog.textContent,/查询结果 · 建槽权限 true/);
  assert.doesNotMatch(dialog.textContent,/ALTER USER|GAUSSDB_REPLICATION_ATTRIBUTE_MISSING/);
  assert.match(dialog.textContent,/GaussDB 源端全量模式已验证/);
 }finally{ui.dom.window.close();}
});

test('centralized GaussDB shows a verified login and topology separately from capture',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  if(path!=='/api/connections/central/preflight')return fallback(path,options);
  return {ok:true,status:200,json:async()=>({role:'SOURCE',nodeId:'local',revision:'r1',observedAt:'2026-12-01T03:30:12Z',
   checks:[
    {id:'LOGIN',status:'VERIFIED'},{id:'CONNECTION_PRODUCT_PROFILE',status:'VERIFIED'},
    {id:'CONNECTION_DATABASE',status:'VERIFIED'},
    {id:'GAUSSDB_TOPOLOGY',status:'VERIFIED',evidence:'GAUSSDB_CENTRALIZED_OBSERVED',
     details:{kernel:'505.2.1.SPC0800',coordinators:'0',dataNodes:'0'},
     verificationSql:['SELECT pg_catalog.version()']},
    {id:'GAUSSDB_SOURCE_MODE',status:'VERIFIED',evidence:'GAUSSDB_CENTRALIZED_SNAPSHOT_SUPPORTED'},
    {id:'SOURCE_CDC',status:'NOT_CHECKED',evidence:'GAUSSDB_CENTRALIZED_CAPTURE_NOT_ATTEMPTED'}
   ]})};
 };
 try{
  await login(ui);
  await ui.w.RivomeshConnectionReadiness.open({id:'central',name:'AI网关控制面数据库',revision:'r1'},'SOURCE');
  const dialog=ui.d.getElementById('connection-readiness-title').closest('dialog');
  assert.match(dialog.textContent,/登录已验证.*数据库产品已验证.*数据库范围已验证/);
  assert.match(dialog.textContent,/GaussDB 实例拓扑已验证.*已识别为集中式 GaussDB/);
  assert.match(dialog.textContent,/已确认源端支持仅全量.*读取增量日志未执行/);
  assert.doesNotMatch(dialog.textContent,/开发版|核对连接地址、数据库账号和凭据/);
 }finally{ui.dom.window.close();}
});

test('connection forms apply catalog fields and discard hidden values on product changes',async()=>{
 const ui=setup(),fallback=ui.w.fetch,writes=[];
 const product=(id,authentication,roleFields)=>({id,roles:Object.keys(roleFields).map(role=>({role})),
  connectionForm:{authentication,roleFields}});
 ui.w.fetch=async(path,options)=>{
  const reply=value=>({ok:true,status:200,json:async()=>value});
  if(path==='/api/connection-products')return reply([
   product('MYSQL','PASSWORD',{SOURCE:['database','expectedVersion'],SINK:['businessSchema','managementSchema']}),
   {...product('PULSAR','TOKEN',{SOURCE:[],SINK:[]}),connectionForm:{authentication:'TOKEN',
    roleFields:{SOURCE:[],SINK:[]},loginFields:{version:1,username:false,secret:true,required:false,paired:false}}},product('PARQUET','NONE',{SOURCE:[]}),
   {id:'ROCKETMQ',roles:[{role:'SINK'},{role:'SOURCE'}],connectionForm:{authentication:'ACCESS_KEY_PAIR',
    authenticationRoles:['SOURCE'],roleFields:{SOURCE:[],SINK:[]}}},
   product('QDRANT','API_KEY',{SINK:[]}),product('KAFKA','SASL',{SOURCE:[],SINK:[]})]);
  if(path.startsWith('/api/connections?'))return reply({connections:[],next:null});
  if(path==='/api/connections'){writes.push(JSON.parse(options.body));return reply({id:'events'});}
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('connections-nav').click();await flush();
  ui.d.getElementById('connection-create').click();
  const form=ui.d.getElementById('connection-form'),fields=form.elements;
  const choose=id=>{fields.product.value=id;fields.product.dispatchEvent(new ui.w.Event('change'));};
  const database=form.querySelector('[data-role-value=database]');
  choose('MYSQL');
  assert.equal(database.disabled,false);
  fields.username.value='old';fields.credential.value='old';database.value='old';
  choose('PARQUET');
  assert.equal(fields.username.disabled,true);assert.equal(fields.credential.disabled,true);
  assert.equal(fields.credential.value,'');assert.equal(fields.username.value,'');
  choose('QDRANT');
  assert.equal(fields.username.disabled,true);assert.equal(fields.credential.disabled,false);
  assert.equal(fields.credential.closest('label').querySelector('span').dataset.connectionsI18n,'connectionApiKey');
  choose('ROCKETMQ');
  assert.equal(fields.username.disabled,true);
  form.querySelector('[data-connection-role=SOURCE] [data-role-enabled]').click();
  assert.equal(fields.username.disabled,false);
  choose('KAFKA');
  assert.equal(fields.username.disabled,true);
  const protocol=form.querySelector('[data-connection-role=SOURCE] option[value=SASL_SSL]').parentElement;
  protocol.value='SASL_SSL';protocol.dispatchEvent(new ui.w.Event('change'));
  assert.equal(fields.username.required,true);assert.equal(fields.credential.required,true);
  choose('PULSAR');
  assert.equal(fields.username.closest('label').hidden,true);
  assert.equal(fields.credential.disabled,false);assert.equal(fields.credential.required,false);
  assert.equal(database.disabled,true);assert.equal(database.closest('label').classList.contains('hidden'),true);
  fields.connectionId.value='events';fields.name.value='Events';fields.endpoint.value='pulsar://broker.example:6650';
  database.value='stale';fields.username.value='stale';fields.credential.value='new-token';
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.equal(writes[0].username,'');assert.equal(writes[0].credential,'new-token');
  assert.equal(Object.hasOwn(writes[0].roles.SOURCE,'database'),false);
 }finally{ui.dom.window.close();}
});

test('the connection editor saves and clears the Pulsar destination listener name',async()=>{
 const ui=setup(),fallback=ui.w.fetch,writes=[];
 let saved;
 ui.w.fetch=async(path,options)=>{
  const response=value=>({ok:true,status:200,json:async()=>value});
  if(path==='/api/connection-products')return response([{id:'MYSQL',role:'SINK'},{id:'PULSAR',role:'SINK'}]);
  if(path.startsWith('/api/connections?'))return response({connections:saved?[saved]:[],next:null});
  if(path==='/api/connections'||path==='/api/connections/events'){
   const body=JSON.parse(options.body);writes.push(body);
   saved={...saved,...body,id:'events',product:'PULSAR',revision:`rev-${writes.length}`,status:'UNTESTED',
    credentialConfigured:body.credential===null?false:Boolean(body.credential||saved?.credentialConfigured)};
   delete saved.credential;
   return response(saved);
  }
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('connections-nav').click();await flush();
  ui.d.getElementById('connection-create').click();
  const form=ui.d.getElementById('connection-form'),fields=form.elements;
  const listener=form.querySelector('[data-role-value=listenerName]');
  assert.equal(listener.disabled,true);
  assert.equal(listener.closest('label').classList.contains('hidden'),true);
  fields.product.value='PULSAR';fields.product.dispatchEvent(new ui.w.Event('change'));
  assert.equal(listener.disabled,false);
  assert.equal(listener.closest('label').classList.contains('hidden'),false);
  fields.connectionId.value='events';fields.name.value='Event stream';fields.endpoint.value='pulsar://broker.example:6650';
  fields.credential.value='fixture-token';
  listener.value='custom:pulsar-fixture/vpc-fixture/subnet-fixture';
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.deepEqual(writes[0].roles,{SINK:{listenerName:'custom:pulsar-fixture/vpc-fixture/subnet-fixture'}});
  ui.d.querySelector('[data-connection-action=edit]').click();
  assert.equal(listener.value,'custom:pulsar-fixture/vpc-fixture/subnet-fixture');
  listener.value='';
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.deepEqual(writes[1].roles,{SINK:{listenerName:null}});
  assert.equal(writes[0].credential,'fixture-token');
  assert.equal(Object.hasOwn(writes[1],'credential'),false);
  ui.d.querySelector('[data-connection-action=edit]').click();
  assert.equal(fields.credential.value,'');
  fields.credential.value='replacement-token';
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.equal(writes[2].credential,'replacement-token');
  ui.d.querySelector('[data-connection-action=edit]').click();
  fields.clearCredential.click();
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.equal(writes[3].credential,null);
 }finally{ui.dom.window.close();}
});

test('task and subscription history select scoped metrics through the shared chart',async()=>{
 const task={id:'metrics-flow',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',operations:[],
  status:{subscriptions:[{id:'writer',state:'RUNNING',acknowledged:5}]},destinations:[]};
 const ui=setup([task]),fallback=ui.w.fetch,queries=[];
 ui.w.eval(await readFile(new URL('connection-metrics.js',root),'utf8'));
 ui.w.eval(await readFile(new URL('workspace-metrics.js',root),'utf8'));
 ui.w.fetch=async(path,options)=>{
  if(!path.startsWith('/api/tasks/metrics-flow/metrics?'))return fallback(path,options);
  const query=Object.fromEntries(new URL(path,'http://localhost').searchParams);queries.push(query);
  const seriesProvenance=query.metric==='delivery_latency_ms'?'LOCAL_DELIVERY':query.subscription?'LEGACY_UNBOUND':'OWNER_ASSIGNMENT';
  return{ok:true,status:200,json:async()=>({kind:'GAUGE',from:'2026-11-27T10:00:00Z',to:'2026-11-27T11:00:00Z',
   coverage:'OWNER_LOCAL',nodeId:'executor',seriesProvenance,
   buckets:[{start:'2026-11-27T10:00:00Z',sampleCount:1,average:5,minimum:5,maximum:5,latest:5}]})};
 };
 try{
  await login(ui);
  ui.d.querySelector('[data-workspace-metrics=flow]').click();await flush();
  assert.deepEqual(queries[0],{metric:'pending_transactions',days:'7'});
  assert.match(ui.d.getElementById('workspace-metrics-title').textContent,/metrics-flow/);
  assert.match(ui.d.querySelector('.workspace-metrics-scope').textContent,/本次分配期间/);
  ui.d.querySelector('[aria-labelledby=workspace-metrics-title] button').click();
  ui.d.querySelector('[data-workspace-metrics=subscription]').click();await flush();
  assert.equal(queries[1].subscription,'writer');
  const drawer=ui.d.querySelector('[aria-labelledby=workspace-metrics-title]');
  assert.match(drawer.querySelector('.workspace-metrics-scope').textContent,/本节点保留的早期采样/);
  const selector=drawer.querySelector('select');
  selector.value='delivery_latency_ms';selector.dispatchEvent(new ui.w.Event('change'));await flush();
  assert.deepEqual(queries[2],{subscription:'writer',metric:'delivery_latency_ms',days:'7'});
  assert.match(drawer.textContent,/目标确认耗时/);
  assert.match(drawer.querySelector('.workspace-metrics-scope').textContent,/目标确认耗时按采集节点保留/);
 }finally{ui.dom.window.close();}
});

test('task history selects one earlier assignment and preserves an offline gap',async()=>{
 const ui=setup([{id:'orders',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',operations:[],status:{}}]);
 const fallback=ui.w.fetch,requests=[],assignment='26613f17-16a1-4c70-80ce-88e4c8d82c91';
 let offline=false;
 ui.w.eval(await readFile(new URL('connection-metrics.js',root),'utf8'));
 ui.w.eval(await readFile(new URL('workspace-metrics.js',root),'utf8'));
 ui.w.fetch=async(path,options)=>{
  if(!path.startsWith('/api/tasks/orders/metrics?'))return fallback(path,options);
  const request=Object.fromEntries(new URL(path,'http://localhost').searchParams);requests.push(request);
  if(request.assignment&&offline)return {ok:false,status:503,json:async()=>({code:'WORKSPACE_METRICS_NODE_UNAVAILABLE'})};
  const base={kind:'GAUGE',from:'2026-11-27T10:00:00Z',to:'2026-11-27T11:00:00Z',buckets:[]};
  return {ok:true,status:200,json:async()=>request.assignment?{...base,coverage:'PRIOR_ASSIGNMENT',nodeId:'node-a'}:
   {...base,coverage:'OWNER_LOCAL',seriesProvenance:'OWNER_ASSIGNMENT',nodeId:'node-b',earlierAssignmentsOmitted:true,
    priorAssignments:[{id:assignment,nodeId:'node-a'}]}};
 };
 try{
  await login(ui);ui.d.querySelector('[data-workspace-metrics=flow]').click();await flush();
  const drawer=ui.d.querySelector('[aria-labelledby=workspace-metrics-title]');
  const [,days,selector]=drawer.querySelectorAll('select');
  const change=(select,value)=>{select.value=value;select.dispatchEvent(new ui.w.Event('change'));};
  assert.match(drawer.textContent,/有更早的分配无法从当前历史中核对/);
  assert.deepEqual([...selector.options].map(option=>option.value),['',assignment]);
  change(selector,assignment);await flush();
  assert.equal(requests.at(-1).assignment,assignment);
  assert.match(drawer.querySelector('.workspace-metrics-scope').textContent,/node-a.*所选历史分配/);
  offline=true;change(days,'1');await flush();
  assert.equal(selector.value,assignment);
  assert.match(drawer.textContent,/所选节点暂时无法提供历史指标/);
  change(selector,'');await flush();
  assert.equal(requests.at(-1).assignment,undefined);
  assert.match(drawer.querySelector('.workspace-metrics-scope').textContent,/node-b.*本次分配/);
 }finally{ui.dom.window.close();}
});

test('connection explorer navigates catalogs and renders row previews as text',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  const response=value=>({ok:true,status:200,json:async()=>value});
  if(path==='/api/connection-products')return response([{id:'MYSQL',role:'SOURCE',connectionExplorer:'LOCAL_JDBC',
   connectionCatalogFormats:['NATIVE','POSTGRESQL'],connectionExplorerPreview:true}]);
  if(path.startsWith('/api/connections?'))return response({connections:[{id:'orders',name:'Orders',product:'MYSQL',
   endpoint:'jdbc:mysql://db.example:3308',revision:'demo',status:'UNTESTED',roles:{SOURCE:{}}}],next:null});
  if(path.startsWith('/api/v1/connections/orders/relation?')){
   const scope=new URL(path,'http://localhost').searchParams;
   assert.equal(scope.get('role'),'SOURCE');
   assert.equal(scope.get('catalog'),'warehouse');
   assert.equal(scope.get('table'),'orders');
   const format=scope.get('format'),postgres=format==='POSTGRESQL';
   return response({nodeId:'executor',revision:'demo',observedAt:'2026-11-27T10:00:00Z',
    relation:{catalog:'warehouse',schema:postgres?'public':null,nativeSchema:null,table:'orders',format,
     columns:[{name:'note',nativeType:'text',nullable:true,comment:'<img src=x>',projection:postgres?
      {type:'text',status:'REVIEW_REQUIRED',reason:'CHECK_COLLATION'}:null}],
     constraintsAndIndexes:{indexes:[{name:'notes',column:'note',unique:false}]},unavailable:[]}});
  }
  if(path.startsWith('/api/connections/orders/')){
   const query=new URL(path,'http://localhost').searchParams;
   assert.equal(query.get('revision'),'demo');
   const base={nodeId:'executor',observedAt:'2026-11-27T10:00:00Z'};
   if(path.includes('/preview'))return response({...base,columns:['note'],rows:[['<script>never execute</script>']],truncated:false});
   if(query.has('table'))return response({...base,kind:'COLUMN',items:[{name:'note',type:'text'}]});
   if(query.has('catalog'))return response({...base,kind:'TABLE',items:[{name:'orders',type:'BASE TABLE'}]});
   return response({...base,kind:'CATALOG',items:[{name:'warehouse'}]});
  }
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('connections-nav').click();await flush();
  const choose=(root,label)=>[...root.querySelectorAll('button')].find(item=>item.textContent===label).click();
  choose(ui.d.getElementById('connections-view'),'浏览库表');await flush();
  const dialog=ui.d.querySelector('.failure-review-dialog[open]');
  assert.ok(dialog.querySelector('.catalog-object-list .sql-kind-database'));
  choose(dialog,'warehouse');await flush();
  assert.ok(dialog.querySelector('.catalog-object-list .sql-kind-table'));
  choose(dialog,'orders');await flush();
  assert.equal(dialog.querySelector('.catalog-location [aria-current]').textContent,'orders');
  assert.match(dialog.textContent,/note/);
  choose(dialog,'查看结构详情');await flush();
  assert.match(dialog.textContent,/<img src=x>/);
  assert.equal(dialog.querySelector('img'),null);
  choose(dialog,'PostgreSQL 风格');await flush();
  assert.match(dialog.textContent,/warehouse \/ public \/ orders/);
  assert.match(dialog.textContent,/核对字符集和排序规则/);
  choose(dialog,'查看字段');await flush();
  choose(dialog,'预览数据');await flush();
  assert.match(dialog.textContent,/<script>never execute<\/script>/);
  assert.equal(dialog.querySelector('script'),null);
 }finally{ui.dom.window.close();}
});

test('GaussDB exposes both read-only relation formats and distinguishes observed distribution and index kinds',async()=>{
 const ui=setup(),fallback=ui.w.fetch,requests=[];
 const response=data=>({ok:true,status:200,json:async()=>data});
 const metadata={nodeId:'console-1',revision:'gauss-catalog-v1',observedAt:'2026-11-29T05:12:00Z'};
 let distribution={state:'OBSERVED',locator:'H',columns:['tenant_id','<img src=x>']};
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/connection-products')return response([{id:'GAUSSDB',role:'SINK',connectionProbe:'LOCAL_IDENTITY',
   connectionExplorer:'LOCAL_GAUSSDB',connectionCatalogFormats:['NATIVE','POSTGRESQL'],connectionExplorerPreview:false,
   connectionExplorerRoles:['SINK']}]);
  if(path.startsWith('/api/connections?'))return response({connections:[{id:'gauss',name:'Warehouse',product:'GAUSSDB',
   endpoint:'jdbc:postgresql://gauss.example:5432/business',revision:metadata.revision,status:'UNTESTED',roles:{SINK:{}},
   lastTest:{code:'CONNECTION_REACHABLE',role:'SINK',...metadata}}]});
  if(path.includes('/connections/gauss/')){
   const request=new URL(path,'http://localhost'),query=request.searchParams;
   requests.push(request);
   assert.equal(query.get('revision'),metadata.revision);
   assert.equal(query.get('role'),'SINK');
   if(request.pathname.endsWith('/relation')){
    assert.equal(query.get('catalog'),'business');
    assert.equal(query.get('schema'),'sales');
    assert.equal(query.get('table'),'orders');
    const format=query.get('format'),postgres=format==='POSTGRESQL';
    return response({...metadata,relation:{catalog:'business',schema:'sales',nativeSchema:'sales',table:'orders',format,
     columns:[{name:'tenant_id',nativeType:'int8',nullable:false,projection:postgres?{type:'bigint',status:'MAPPED'}:null}],
     nativeAttributes:distribution?{distribution}:{},
     constraintsAndIndexes:{indexes:[
      {name:'idx_global',column:'tenant_id',position:1,unique:false,kind:'GLOBAL_SECONDARY'},
      {name:'idx_regular',column:'tenant_id',position:1,unique:false,kind:'ORDINARY'},
      {name:'idx_partition',column:'tenant_id',position:1,unique:false,kind:'PARTITION_INDEX'},
      {name:'idx_unknown',column:'tenant_id',position:1,unique:false,kind:'UNCONFIRMED'}
     ]},unavailable:distribution?[]:['distribution']}});
   }
   assert.equal(request.pathname,'/api/connections/gauss/browse');
   if(query.has('table'))return response({...metadata,kind:'COLUMN',items:[{name:'tenant_id',type:'int8'}]});
   if(query.has('schema'))return response({...metadata,kind:'TABLE',items:[{name:'orders',type:'BASE TABLE'}]});
   if(query.has('catalog'))return response({...metadata,kind:'SCHEMA',items:[{name:'sales'}]});
   return response({...metadata,kind:'CATALOG',items:[{name:'business'}]});
  }
  return fallback(path,options);
 };
 const root=()=>ui.d.querySelector('[data-connection-card=gauss]');
 const dialog=()=>ui.d.querySelector('.failure-review-dialog[open]');
 const click=async(root,label)=>{
  const button=[...root.querySelectorAll('button')].find(item=>item.textContent===label);
  assert.ok(button,label);button.click();await flush();
 };
 async function browse(caption){
  await click(root(),caption);
  for(const name of ['business','sales','orders'])await click(dialog(),name);
 }
 try{
  await login(ui);ui.d.getElementById('connections-nav').click();await flush();
  assert.match(root().textContent,/单机档案支持全量读取.*商用分布式档案可查看目录.*写入待实库验收/);
  assert.match(root().textContent,/检查数据库身份/);
  root().querySelector('.saved-connection-test').open=true;
  const more=()=>root().querySelector('[data-connection-action=more]');
  assert.equal(root().querySelector('.saved-connection-menu').hidden,true);
  const menu=root().querySelector('.saved-connection-menu');
  ui.d.getElementById('connections-view').getBoundingClientRect=()=>({top:10,bottom:500,left:0,right:600});
  more().getBoundingClientRect=()=>({top:430,bottom:470,right:310});
  Object.defineProperty(menu,'scrollHeight',{value:220});
  more().click();
  assert.equal(menu.hidden,false);
  assert.ok(menu.classList.contains('opens-up'));
  more().getBoundingClientRect=()=>({top:40,bottom:80,right:310});
  ui.w.dispatchEvent(new ui.w.Event('resize'));
  assert.ok(!menu.classList.contains('opens-up'));
  ui.w.RivomeshConnections.render();
  assert.equal(root().querySelector('.saved-connection-test').open,true);
  assert.equal(root().querySelector('.saved-connection-menu').hidden,false);
  more().focus();
  more().dispatchEvent(new ui.w.KeyboardEvent('keydown',{key:'Escape',bubbles:true}));
  assert.equal(root().querySelector('.saved-connection-menu').hidden,true);
  ui.d.getElementById('connection-reload').click();await flush();
  assert.equal(root().querySelector('.saved-connection-test').open,true);
  await browse('浏览库表');
  assert.ok(![...dialog().querySelectorAll('button')].some(button=>button.textContent==='预览数据'));
  await click(dialog(),'查看结构详情');
  assert.match(dialog().textContent,/表分布.*已从当前连接读取.*目录分布标记H.*分布键列tenant_id \/ <img src=x>/);
  assert.match(dialog().textContent,/全局二级索引（GSI）.*普通索引.*分区索引.*未确认/);
  assert.match(dialog().textContent,/写入待实库验收/);
  assert.equal(dialog().querySelector('img'),null);
  distribution={state:'DISTRIBUTION_RULE_UNCONFIRMED',columns:[]};
  await click(dialog(),'PostgreSQL 风格');
  assert.match(dialog().textContent,/分布规则未确认/);
  assert.match(dialog().textContent,/int8bigint/);
  assert.equal(requests.at(-1).searchParams.get('format'),'POSTGRESQL');
  await click(dialog(),'关闭');
  ui.d.getElementById('language').click();await flush();
  assert.equal(root().querySelector('.saved-connection-test').open,true);
  assert.match(root().textContent,/commercial distributed profile supports catalog browsing.*Pipeline writes await native qualification/);
  await browse('Browse database objects');
  distribution=null;
  await click(dialog(),'View object details');
  assert.match(dialog().textContent,/Details unavailable · Table distribution/);
  assert.match(dialog().textContent,/Global secondary index \(GSI\)/);
  await click(dialog(),'Close');
  ui.d.getElementById('tasks-nav').click();
  ui.d.getElementById('new-task').click();
  assert.equal(ui.d.querySelector('[name=targetType] option[value=GAUSSDB]').disabled,false);
  assert.ok(requests.every(request=>!request.pathname.endsWith('/preview')));
 }finally{ui.dom.window.close();}
});

test('Ratis connection explorer pins executor and role while row previews use the current console',async()=>{
 const ui=setup(),fallback=ui.w.fetch,browserRequests=[];
 let failPreview=false;
 ui.w.fetch=async(path,options)=>{
  const response=value=>({ok:true,status:200,json:async()=>value});
  if(path==='/api/connection-products')return response([{id:'MYSQL',connectionExplorer:'LOCAL_JDBC',
   connectionExplorerRouting:'RATIS_EXECUTOR',roles:[{role:'SOURCE'},{role:'SINK'}]}]);
  if(path.startsWith('/api/nodes?'))return response({localNodeId:'a',nodes:[
   {id:'a',role:'CONTROLLER_WORKER',state:'HEALTHY'},{id:'b',role:'AGENT',state:'HEALTHY'},
   {id:'c',role:'CONTROLLER',state:'HEALTHY'}]});
  if(path.startsWith('/api/connections?'))return response({connections:[{id:'orders',name:'Orders',product:'MYSQL',
   endpoint:'jdbc:mysql://db.example:3308',revision:'pinned',status:'UNTESTED',roles:{SOURCE:{},SINK:{}}}],next:null});
  if(path.startsWith('/api/connections/orders/')){
   const query=new URL(path,'http://localhost').searchParams,preview=path.includes('/preview');
   browserRequests.push({preview,...Object.fromEntries(query)});
   const page={nodeId:query.get('executorNodeId')||'a',observedAt:'2026-11-27T10:00:00Z'};
   if(preview&&failPreview)return {ok:false,status:409,json:async()=>({code:'CONNECTION_EXPLORER_TIMEOUT'})};
   if(preview)return response({...page,columns:['note'],rows:[['local']],truncated:false});
   if(query.has('table'))return response({...page,kind:'COLUMN',items:[{name:'note',type:'text'}],next:'1'});
   if(query.has('catalog'))return response({...page,kind:'TABLE',items:[{name:'orders',type:'BASE TABLE'}]});
   return response({...page,kind:'CATALOG',items:[{name:'warehouse'}]});
  }
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('connections-nav').click();await flush();
  const choose=(root,label)=>[...root.querySelectorAll('button')].find(item=>item.textContent===label).click();
  choose(ui.d.getElementById('connections-view'),'浏览库表');await flush();
  const dialog=ui.d.querySelector('.failure-review-dialog[open]'),[role,node]=dialog.querySelectorAll('select');
  assert.deepEqual([...node.options].map(option=>option.value),['','b']);
  const change=(select,value)=>{select.value=value;select.dispatchEvent(new ui.w.Event('change'));};
  change(role,'SINK');change(node,'b');await flush();
  assert.deepEqual(browserRequests.at(-1),{preview:false,revision:'pinned',limit:'20',role:'SINK',executorNodeId:'b'});
  choose(dialog,'warehouse');await flush();choose(dialog,'orders');await flush();choose(dialog,'下一页');await flush();
  assert.equal(browserRequests.at(-1).after,'1');assert.equal(browserRequests.at(-1).executorNodeId,'b');
  choose(dialog,'从当前控制台预览数据');await flush();
  assert.deepEqual(browserRequests.at(-1),{preview:true,revision:'pinned',catalog:'warehouse',table:'orders',limit:'10',role:'SINK'});
  assert.match(dialog.textContent,/业务行通过当前控制台连接读取/);
  choose(dialog,'查看字段');await flush();assert.equal(browserRequests.at(-1).executorNodeId,'b');
  failPreview=true;choose(dialog,'从当前控制台预览数据');await flush();
  assert.match(dialog.textContent,/读取超时/);
  choose(dialog,'查看字段');await flush();assert.equal(browserRequests.at(-1).executorNodeId,'b');
 }finally{ui.dom.window.close();}
});

test('account activation is explicit and newly generated tokens stay out of previews and storage',async()=>{
 const ui=setupAccounts('CONFIG');try{await openAccounts(ui);assert.equal(ui.d.getElementById('accounts-new').disabled,true);assert.equal(ui.d.getElementById('accounts-activate').disabled,true);ui.d.getElementById('accounts-activation-ack').checked=true;ui.d.getElementById('accounts-activation-ack').dispatchEvent(new ui.w.Event('change'));ui.d.getElementById('accounts-activate').click();await flush();assert.equal(ui.d.getElementById('accounts-new').disabled,false);ui.d.getElementById('accounts-new').click();ui.d.getElementById('account-id').value='new-viewer';ui.d.getElementById('account-generate').click();const secret=ui.d.getElementById('account-token').value;assert.match(secret,/^[a-f0-9]{64}$/);assert.equal(ui.d.getElementById('account-token').type,'password');assert.doesNotMatch(ui.d.getElementById('account-preview').textContent,new RegExp(secret));ui.d.getElementById('account-form').dispatchEvent(new ui.w.Event('submit',{cancelable:true,bubbles:true}));await flush();assert.equal(ui.calls.filter(c=>c.path==='/api/accounts'&&c.method==='POST').length,0);ui.d.getElementById('account-token-saved').checked=true;ui.d.getElementById('account-form').dispatchEvent(new ui.w.Event('submit',{cancelable:true,bubbles:true}));await flush();const call=ui.calls.find(c=>c.path==='/api/accounts'&&c.method==='POST');assert.equal(JSON.parse(call.body).token,secret);assert.deepEqual(JSON.parse(call.body).taskIds,[]);assert.equal(ui.d.getElementById('account-token').value,'');assert.equal(ui.w.localStorage.length,1);assert.equal(ui.w.sessionStorage.length,0);assert.doesNotMatch(ui.d.getElementById('accounts-list').textContent,new RegExp(secret));}finally{ui.dom.window.close();}
});
test('account grants retain unloaded IDs and lost-response retries retain the request identity',async()=>{
 const ui=setupAccounts();try{await openAccounts(ui);const cards=ui.d.querySelectorAll('#accounts-list .subscription-card');cards[1].querySelector('button').click();assert.equal(ui.d.getElementById('account-dialog').open,true);assert.match(ui.d.querySelector('#account-task-options .account-picker-chip').textContent,/future-task/);ui.accounts.lose=true;ui.d.getElementById('account-form').dispatchEvent(new ui.w.Event('submit',{cancelable:true,bubbles:true}));await flush();assert.match(ui.d.getElementById('account-error').textContent,/结果尚未确认/);ui.d.getElementById('account-form').dispatchEvent(new ui.w.Event('submit',{cancelable:true,bubbles:true}));await flush();const puts=ui.calls.filter(c=>c.method==='PUT');assert.equal(puts.length,2);assert.equal(puts[0].body,puts[1].body);assert.equal(puts[0].headers['X-Request-ID'],puts[1].headers['X-Request-ID']);assert.deepEqual(JSON.parse(puts[0].body).taskIds,['future-task']);assert.equal(ui.d.getElementById('account-dialog').open,false);}finally{ui.dom.window.close();}
});
test('accounts close clears credentials and old directory responses cannot reopen the view',async()=>{
 const ui=setupAccounts();try{await openAccounts(ui);ui.d.getElementById('accounts-new').click();ui.d.getElementById('account-generate').click();ui.d.getElementById('logout').click();assert.equal(ui.d.getElementById('account-token').value,'');assert.equal(ui.d.getElementById('accounts-list').textContent,'');assert.equal(ui.d.getElementById('accounts-view').classList.contains('hidden'),true);await login(ui);let resolve;ui.accounts.defer=()=>new Promise(done=>resolve=done);ui.d.getElementById('accounts-nav').click();await flush();ui.d.getElementById('tasks-nav').click();resolve({ok:true,status:200,json:async()=>({mode:'MANAGED',revision:'late',users:[{id:'late-user',role:'ADMIN',taskIds:null}]})});await flush();assert.equal(ui.d.getElementById('accounts-view').classList.contains('hidden'),true);assert.equal(ui.d.getElementById('accounts-list').textContent,'');}finally{ui.dom.window.close();}
});
test('only administrators see account controls and languages retain unsaved token masking',async()=>{
 const viewer=setup([],'VIEWER');try{await login(viewer);assert.equal(viewer.d.getElementById('accounts-nav').disabled,true);viewer.d.getElementById('accounts-nav').click();assert.equal(viewer.d.getElementById('accounts-view').classList.contains('hidden'),true);}finally{viewer.dom.window.close();}
 const ui=setupAccounts();try{await openAccounts(ui);ui.d.getElementById('accounts-new').click();ui.d.getElementById('account-generate').click();const secret=ui.d.getElementById('account-token').value;ui.d.getElementById('language').click();assert.match(ui.d.getElementById('page-title').textContent,/Accounts and grants/);assert.equal(ui.d.getElementById('account-token').value,secret);assert.doesNotMatch(ui.d.getElementById('accounts-view').textContent,new RegExp(secret));}finally{ui.dom.window.close();}
});

test('account changes show their subject in the audit view without interpreting markup',async()=>{
 const ui=setup();try{const base=ui.w.fetch;ui.w.fetch=async(path,options)=>path.startsWith('/api/audit')?{ok:true,status:200,json:async()=>({events:[{sequence:1,at:'2026-11-15',id:'event',kind:'ACCOUNT_COMMITTED',action:'ACCOUNT_UPDATE',actorId:'admin',subjectId:'<img src=x onerror=bad()>',status:'COMMITTED'}],after:0,through:1,next:null})}:base(path,options);await login(ui);ui.d.getElementById('audit-nav').click();await flush();assert.match(ui.d.getElementById('audit-events').textContent,/<img src=x onerror=bad\(\)>/);assert.equal(ui.d.querySelector('#audit-events img'),null);}finally{ui.dom.window.close();}
});


test('Kingbase wizard uses V1, uses the vendor URL and preserves explicit mappings',async()=>{
 const ui=setup();try{
  await login(ui);await openBoundWizard(ui);const form=ui.d.getElementById('create-form');
  for(const[name,value]of Object.entries({jobId:'kingbase-copy',clusterId:'source',sourceDatabase:'sales, billing'}))form.elements[name].value=value;
  ui.d.getElementById('next-step').click();form.elements.targetType.value='KINGBASE';form.elements.targetType.dispatchEvent(new ui.w.Event('change'));
  form.elements.targetSchema.value='sales_copy';
  const root=ui.d.getElementById('primary-messaging');assert.match(form.elements.targetUrl.value,/^jdbc:kingbase8:.*54321/);assert.equal(root.querySelector('[data-field=stream]').disabled,true);assert.match(root.querySelector('p').textContent,/PG.*实验/);
  ui.d.querySelector('#first-extra-mappings input').value='billing_copy';ui.d.getElementById('add-target').click();const extra=ui.d.querySelector('#extra-targets .target-settings'),select=extra.querySelector('[data-field=product]');select.value='KINGBASE';select.dispatchEvent(new ui.w.Event('change'));assert.match(extra.querySelector('[data-field=url]').value,/^jdbc:kingbase8:/);extra.remove();
  ui.d.getElementById('language').click();assert.match(root.querySelector('p').textContent,/Experimental Kingbase/);
  ui.d.getElementById('next-step').click();assert.doesNotMatch(ui.d.getElementById('plan-preview').textContent,/private-kingbase-password/);
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();const target=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body).config.targets[0];assert.equal(target.product,'KINGBASE');assert.deepEqual(target.mappings,{sales:'sales_copy',billing:'billing_copy'});assert.equal('messaging' in target,false);
 }finally{ui.dom.window.close();}
});

test('DM wizard exposes its lossless text plan and requires acknowledgement before submit',async()=>{
 const ui=setup();try{
  await login(ui);await openBoundWizard(ui);const form=ui.d.getElementById('create-form');
  for(const[name,value]of Object.entries({jobId:'dm-copy',clusterId:'source',sourceDatabase:'sales'}))form.elements[name].value=value;
  ui.d.getElementById('next-step').click();form.elements.targetType.value='DM';form.elements.targetType.dispatchEvent(new ui.w.Event('change'));form.elements.targetSchema.value='sales_copy';
  const root=ui.d.getElementById('primary-messaging'),ack=root.querySelector('[data-field=jdbcAcknowledgement]');assert.match(form.elements.targetUrl.value,/^jdbc:dm:.*5236/);assert.equal(ack.disabled,false);assert.equal(ack.checked,false);assert.equal(ack.required,true);assert.match(root.querySelector('p').textContent,/38位/);assert.equal(root.querySelector('[data-field=stream]').disabled,true);
  ui.d.getElementById('next-step').click();assert.equal(ui.d.getElementById('step-2').classList.contains('hidden'),true);ack.checked=true;ui.d.getElementById('language').click();assert.match(root.querySelector('p').textContent,/First DM profile/);
  ui.d.getElementById('next-step').click();assert.doesNotMatch(ui.d.getElementById('plan-preview').textContent,/private-dm-password/);form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();const target=JSON.parse(ui.calls.find(c=>c.path==='/api/v1/tasks'&&c.method==='POST').body).config.targets[0];assert.equal(target.product,'DM');assert.equal(target.dm.acknowledgeTextConversions,true);assert.equal('messaging'in target,false);
 }finally{ui.dom.window.close();}
});

test('Doris changes-only wizard validates and submits a read-only baseline for one routed table', async()=>{
 const ui=setup();
 try{
  await login(ui);
  const get=id=>ui.d.getElementById(id);
  await openBoundWizard(ui);
  const form=get('create-form'),fields=form.elements;
  for(const [name,value] of Object.entries({jobId:'doris-baseline',clusterId:'source',sourceDatabase:'sales'}))
   fields[name].value=value;
  get('next-step').click();
  const select=(input,value)=>{input.value=value;input.dispatchEvent(new ui.w.Event('change'));};
  select(fields.targetType,'DORIS');
  fields.targetSchema.value='warehouse';

  const root=get('primary-messaging'),option=name=>root.querySelector('[data-field='+name+']');
  const replicas=option('dorisReplicas'),buckets=option('dorisBuckets');
  const file=option('dorisBaselineFile'),backend=option('dorisBaselineBackend');
  assert.equal(file.disabled,true);
  buckets.value='6';
  select(fields.syncMode,'INCREMENTAL_ONLY');
  assert.deepEqual([replicas.value,buckets.value,replicas.readOnly,buckets.readOnly],['1','1',true,true]);
  assert.equal(file.disabled,false);
  select(fields.syncMode,'SNAPSHOT_AND_INCREMENTAL');
  assert.deepEqual([replicas.value,buckets.value,file.disabled],['3','6',true]);
  select(fields.syncMode,'INCREMENTAL_ONLY');
  file.value='retained.parquet';
  backend.value='10241';
  get('next-step').click();
  assert.equal(get('step-2').classList.contains('hidden'),true);
  const routes=get('primary-table-routes');
  assert.equal(routes.open,true);
  routes.querySelector('[data-field=explicitTablesOnly]').checked=true;
  routes.querySelector('[data-i18n=addTableRoute]').click();
  for(const [name,value] of Object.entries({sourceTable:'orders',targetNamespace:'warehouse',targetTable:'orders_live'}))
   routes.querySelector('[data-field='+name+']').value=value;
  file.value='../retained.parquet';
  get('next-step').click();
  assert.equal(get('step-2').classList.contains('hidden'),true);
  file.value='retained.parquet';
  get('next-step').click();
  assert.equal(get('step-2').classList.contains('hidden'),false);
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  const target=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body).config.targets[0];
  assert.equal(target.syncMode,'INCREMENTAL_ONLY');
  assert.equal(target.explicitTablesOnly,true);
  assert.deepEqual(target.doris.parquetBaseline,{file:'retained.parquet',backendId:10241});
  assert.deepEqual([target.doris.replicas,target.doris.buckets],[1,1]);
 }finally{ui.dom.window.close();}
});

test('GBase 8a wizard binds a sealed export to one routed table and a local journal',async()=>{
 const ui=setup(),get=id=>ui.d.getElementById(id);
 try{
  await login(ui);
  await openBoundWizard(ui);
  const form=get('create-form'),fields=form.elements;
  for(const [name,value] of Object.entries({jobId:'gbase-seed',clusterId:'source',sourceDatabase:'sales'}))
   fields[name].value=value;
  get('next-step').click();
  const select=(input,value)=>{input.value=value;input.dispatchEvent(new ui.w.Event('change'));};
  select(fields.targetType,'GBASE_8A');
  fields.targetSchema.value='warehouse';

  const root=get('primary-messaging'),option=name=>root.querySelector('[data-field='+name+']');
  assert.equal(option('gbase8aBaselineFile').disabled,true);
  select(fields.syncMode,'INCREMENTAL_ONLY');
  assert.equal(root.classList.contains('hidden'),false);
  option('gbase8aBaselineFile').value='retained.psv';
  option('gbase8aBaselineSha256').value='AB'.repeat(32);
  const routes=get('primary-table-routes');
  routes.querySelector('[data-field=explicitTablesOnly]').checked=true;
  routes.querySelector('[data-i18n=addTableRoute]').click();
  for(const [name,value] of Object.entries({sourceTable:'orders',targetNamespace:'warehouse',targetTable:'orders_live'}))
   routes.querySelector('[data-field='+name+']').value=value;
  select(fields.journalMode,'EXTERNAL');
  get('next-step').click();
  assert.equal(get('step-2').classList.contains('hidden'),true);
  assert.match(fields.journalMode.validationMessage,/本地持久日志/);
  select(fields.journalMode,'LOCAL');
  get('next-step').click();
  assert.equal(get('step-2').classList.contains('hidden'),false);
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  const config=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body).config;
  assert.equal(config.journal.mode,'LOCAL');
  assert.equal(config.targets[0].syncMode,'INCREMENTAL_ONLY');
  assert.deepEqual(config.targets[0].gbase8a.exportBaseline,{file:'retained.psv',sha256:'ab'.repeat(32)});
 }finally{ui.dom.window.close();}
});

test('Hive wizard validates the native read-only snapshot and serializes it only for changes-only mode',async()=>{
 const ui=setup(),get=id=>ui.d.getElementById(id);
 try{
  await login(ui);
  await openBoundWizard(ui);
  const form=get('create-form'),fields=form.elements;
  for(const [name,value] of Object.entries({jobId:'hive-baseline',clusterId:'source',sourceDatabase:'sales'}))
   fields[name].value=value;
  get('next-step').click();
  const select=(input,value)=>{input.value=value;input.dispatchEvent(new ui.w.Event('change'));};
  select(fields.targetType,'HIVE');
  fields.targetSchema.value='warehouse';

  const root=get('primary-messaging'),option=name=>root.querySelector('[data-field='+name+']');
  assert.equal(fields.syncMode.value,'SNAPSHOT_AND_INCREMENTAL');
  assert.equal(option('hiveBaselineTable').disabled,true);
  select(fields.syncMode,'INCREMENTAL_ONLY');
  for(const [name,value] of Object.entries({
   hiveBaselineDatabase:'staging',hiveBaselineTable:'orders_export',
   hiveBaselineLocation:'hdfs://namenode:8020/exports/.snapshot/cut/orders',
   hiveBaselineWebOrigin:'https://wrong-node:9871',
   hiveBaselineCertificate:'AB'.repeat(32),hiveBaselineReader:'hdfs_reader',hiveBaselineSnapshotId:'8'
  }))option(name).value=value;
  option('hiveAcknowledgement').checked=true;
  const routes=get('primary-table-routes');
  routes.querySelector('[data-field=explicitTablesOnly]').checked=true;
  routes.querySelector('[data-i18n=addTableRoute]').click();
  for(const [name,value] of Object.entries({sourceTable:'orders',targetNamespace:'warehouse',targetTable:'orders_live'}))
   routes.querySelector('[data-field='+name+']').value=value;
  get('next-step').click();
  assert.equal(option('hiveBaselineWebOrigin').validity.customError,true);
  assert.equal(get('step-2').classList.contains('hidden'),true);
  option('hiveBaselineWebOrigin').value='https://namenode:9871';
  option('hiveBaselineDatabase').value=fields.metadataSchema.value;
  get('next-step').click();
  assert.equal(option('hiveBaselineDatabase').validity.customError,true);
  option('hiveBaselineDatabase').value='staging';
  select(fields.journalMode,'EXTERNAL');
  get('next-step').click();
  assert.equal(fields.journalMode.validity.customError,true);
  select(fields.journalMode,'LOCAL');
  get('next-step').click();
  assert.equal(get('step-2').classList.contains('hidden'),false);
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  const target=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body).config.targets[0];
  assert.equal(target.syncMode,'INCREMENTAL_ONLY');
  assert.deepEqual(target.hive.hdfsBaseline,{
   database:'staging',table:'orders_export',location:'hdfs://namenode:8020/exports/.snapshot/cut/orders',
   webHdfsOrigin:'https://namenode:9871',namenodeCertificateSha256:'ab'.repeat(32),reader:'hdfs_reader',snapshotId:8
  });
 }finally{ui.dom.window.close();}
});

test('GBase 8s wizard maps one source to the connected database for data and receipts', async () => {
  const ui = setup();
  try {
    await login(ui);
    await openBoundWizard(ui);
    const form = ui.d.getElementById('create-form');
    for (const [name, value] of Object.entries({
      jobId: 'gbase8s-copy', clusterId: 'source', sourceDatabase: 'sales'
    })) form.elements[name].value = value;
    ui.d.getElementById('next-step').click();
    form.elements.targetType.value = 'GBASE_8S';
    form.elements.targetType.dispatchEvent(new ui.w.Event('change'));
    form.elements.targetSchema.value = 'rivosync';

    assert.match(form.elements.targetUrl.value, /^jdbc:gbasedbt-sqli:\/\//);
    assert.equal(form.elements.metadataSchema.disabled, true);
    ui.d.getElementById('next-step').click();
    form.dispatchEvent(new ui.w.Event('submit', { bubbles: true, cancelable: true }));
    await flush();
    const target = JSON.parse(ui.calls.find(c => c.path === '/api/v1/tasks' && c.method === 'POST').body).config.targets[0];
    assert.equal(target.product, 'GBASE_8S');
    assert.equal(target.metadataSchema, 'rivosync');
    assert.deepEqual(target.mappings, { sales: 'rivosync' });
  } finally {
    ui.dom.window.close();
  }
});

test('GBase 8c wizard uses V1, uses the vendor URL and preserves explicit mappings',async()=>{
 const ui=setup();try{
  await login(ui);await openBoundWizard(ui);const form=ui.d.getElementById('create-form');
  for(const[name,value]of Object.entries({jobId:'gbase8c-copy',clusterId:'source',sourceDatabase:'sales, billing'}))form.elements[name].value=value;
  ui.d.getElementById('next-step').click();form.elements.targetType.value='GBASE_8C';form.elements.targetType.dispatchEvent(new ui.w.Event('change'));
  form.elements.targetSchema.value='sales_copy';
  const root=ui.d.getElementById('primary-messaging');assert.match(form.elements.targetUrl.value,/^jdbc:gbase8c:.*5432/);assert.equal(root.querySelector('[data-field=stream]').disabled,true);assert.match(root.querySelector('p').textContent,/PG.*实验/);
  ui.d.querySelector('#first-extra-mappings input').value='billing_copy';ui.d.getElementById('add-target').click();const extra=ui.d.querySelector('#extra-targets .target-settings'),select=extra.querySelector('[data-field=product]');select.value='GBASE_8C';select.dispatchEvent(new ui.w.Event('change'));assert.match(extra.querySelector('[data-field=url]').value,/^jdbc:gbase8c:/);extra.remove();
  ui.d.getElementById('language').click();assert.match(root.querySelector('p').textContent,/Experimental GBase 8c/);
  ui.d.getElementById('next-step').click();assert.doesNotMatch(ui.d.getElementById('plan-preview').textContent,/private-gbase8c-password/);
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();const target=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body).config.targets[0];assert.equal(target.product,'GBASE_8C');assert.deepEqual(target.mappings,{sales:'sales_copy',billing:'billing_copy'});assert.equal('messaging' in target,false);
 }finally{ui.dom.window.close();}
});

function repairFixture(role='ADMIN'){
 const task={id:'repair-ui',revision:'current-revision',formatVersion:1,desired:'PAUSED',workerState:'PAUSED',status:{run_state:'PAUSED'},destinations:[{id:'pg',product:'POSTGRESQL',consistency:'TRANSACTIONAL'}],operations:[{id:'validate',action:'VALIDATE',status:'SUCCEEDED',code:'VALIDATION_DIFFERENCES',validation:{reportId:'report'}},{id:'plan',action:'REPAIR_PLAN',status:'SUCCEEDED',code:'REPAIR_PLAN_READY',repair:{reportId:'report',planId:'plan'}}]},ui=setup([task],role),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options={})=>{let data;
  if(path==='/api/tasks/repair-ui/validations/report')data={state:'COMPLETE',code:'VALIDATION_DIFFERENCES',sourceComplete:true,tables:[{id:'table',database:'db',name:'<img src=x>'}],results:{table:{target:'pg',tableId:'table',sourceRows:2,targetRows:2,missing:1,extra:1,changed:1}}};
  else if(path==='/api/tasks/repair-ui/validations/report/repairs/plan')data={id:'plan',reportId:'report',hash:'a'.repeat(64),createdBy:'<script>operator</script>',createdAt:'time',tables:{table:{target:'pg',tableId:'table',missing:1,extra:1,changed:1}},tableNames:{table:'db.<img src=x>'},maximumAffectedRows:100000,maximumProbeBytes:1048576,maximumMillis:600000};
  else return fallback(path,options);ui.calls.push({path,...options});return{ok:true,status:200,json:async()=>data};
 };return ui;
}
test('repair planning requires explicit scope and carries the current task revision',async()=>{
 const ui=repairFixture();try{await login(ui);ui.d.querySelector('[data-validation-report]').click();await flush();ui.d.querySelector('[data-repair-action="plan"]').click();await flush();assert.equal(ui.calls.filter(c=>c.method==='POST').length,0);const select=ui.d.querySelector('[data-repair-scope]');select.checked=true;select.dispatchEvent(new ui.w.Event('change'));ui.d.querySelector('[data-repair-action="plan"]').click();await flush();const call=ui.calls.find(c=>c.method==='POST');const body=JSON.parse(call.body);assert.equal(body.action,'REPAIR_PLAN');assert.deepEqual(body.repair.scope,['pg/table']);assert.equal(body.expectedRevision,'current-revision');assert.ok(call.headers['X-Request-ID']);}finally{ui.dom.window.close();}
});
test('repair execution requires a freshly reviewed plan and explicit confirmation without HTML execution',async()=>{
 const ui=repairFixture();try{await login(ui);assert.equal(ui.d.querySelector('[data-repair-action="execute"]'),null);ui.d.querySelector('[data-repair-plan]').click();await flush();assert.equal(ui.d.querySelector('[data-repair-action="execute"]').disabled,true);assert.equal(ui.d.querySelector('.repair-review').querySelectorAll('img,script').length,0);assert.match(ui.d.querySelector('.repair-review').textContent,/<script>operator<\/script>/);const confirm=ui.d.querySelector('[data-repair-confirm]');confirm.checked=true;confirm.dispatchEvent(new ui.w.Event('change'));assert.equal(ui.d.querySelector('[data-repair-action="execute"]').disabled,false);ui.d.querySelector('[data-repair-action="execute"]').click();await flush();const body=JSON.parse(ui.calls.find(c=>c.method==='POST').body);assert.equal(body.action,'REPAIR_EXECUTE');assert.equal(body.repair.approvedHash,'a'.repeat(64));assert.equal(body.repair.planId,'plan');assert.equal(body.expectedRevision,'current-revision');ui.d.getElementById('logout').click();await login(ui);assert.equal(ui.d.querySelector('.repair-review'),null);}finally{ui.dom.window.close();}
});
test('restricted roles cannot select, review, confirm or cancel a repair',async()=>{
 for(const role of ['VIEWER','OPERATOR']){const ui=repairFixture(role);try{await login(ui);ui.d.querySelector('[data-validation-report]').click();await flush();assert.equal(ui.d.querySelector('[data-repair-scope]'),null);assert.equal(ui.d.querySelector('[data-repair-plan]'),null);assert.equal(ui.d.querySelector('[data-repair-action]'),null);}finally{ui.dom.window.close();}}
});

test('refresh and another page restore a cookie session without resubmitting the access token',async()=>{
 const browser={authenticated:false},first=setup([], 'ADMIN',browser);try{
  await login(first);assert.equal(first.d.getElementById('login-dialog').open,false);
  assert.equal(first.authCalls.filter(c=>c.method==='POST'&&c.path==='/api/session').length,1);
  const restored=setup([], 'ADMIN',browser);try{
   await flush();assert.equal(restored.d.getElementById('login-dialog').open,false);assert.match(restored.d.getElementById('session-info').textContent,/管理员/);
   assert.equal(restored.authCalls.some(c=>c.method==='POST'),false);assert.equal(restored.calls.some(c=>c.headers.Authorization),false);
   assert.equal(restored.authCalls.filter(c=>c.path==='/api/session').length,1);
   assert.equal(restored.calls.filter(c=>c.path==='/api/tasks').length,1);
   assert.equal(restored.w.localStorage.length,1);assert.equal(restored.w.sessionStorage.length,0);
  }finally{restored.dom.window.close();}
 }finally{first.dom.window.close();}
});

test('session actions stay in the header across views and the task list offers the translated import action',async()=>{
 const ui=setup([], 'ADMIN',{authenticated:true}),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/connection-products')return{ok:true,status:200,json:async()=>[]};
  if(path.startsWith('/api/connections?'))return{ok:true,status:200,json:async()=>({connections:[],next:null})};
  return fallback(path,options);
 };
 try{
  await flush();
  const byId=id=>ui.d.getElementById(id);
  const button=byId('import-task');
  const sessionActions=()=>[...ui.d.querySelectorAll('.workspace-header button:not([hidden])')].filter(action=>!action.closest('[hidden]')).map(action=>action.id);
  for(const view of ['connections','adapters','nodes','tasks']){
   byId(view+'-nav').click();
   await flush();
   assert.deepEqual(sessionActions(),['language','session-info']);
   assert.equal(byId('tasks-view').classList.contains('hidden'),view!=='tasks');
  }
  for(const id of ['import-task','new-task'])assert.ok(byId(id).closest('.task-panel .panel-heading'));
  assert.equal(button.textContent,'导入任务');
  ui.d.getElementById('language').click();
  assert.equal(button.textContent,'Import pipeline');
  let pickerOpened=false;
  ui.d.getElementById('import-file').click=()=>{pickerOpened=true;};
  button.click();
  assert.equal(pickerOpened,true);
 }finally{ui.dom.window.close();}
});

test('organization sign-in is translated and offered only where the Controller enables it',async()=>{
 for(const [language,label] of [['zh','使用组织账号登录'],['en','Sign in with your organization']]){
  for(const enabled of [false,true]){
   const ui=setup([],'VIEWER',{authenticated:false,language,oidc:enabled});try{
    await flush();
    const link=ui.d.getElementById('login-oidc');
    assert.equal(link.getAttribute('href'),'/auth/oidc/start');
    assert.equal(link.classList.contains('hidden'),!enabled);
    assert.equal(link.textContent.trim(),label);
    assert.equal(link.querySelectorAll('[aria-hidden="true"]').length,2);
    assert.equal(ui.d.getElementById('login-dialog').open,true);
    assert.equal(ui.calls.length,0);
   }finally{ui.dom.window.close();}
  }
 }
});
test('an unclaimed Ratis console creates an administrator and enables password login',async()=>{
 const ui=setup([], 'ADMIN',{authenticated:false,managed:true});
 try{
  await flush();
  const form=ui.d.getElementById('login-claim-form');
  assert.equal(form.classList.contains('hidden'),false);
  assert.equal(ui.d.getElementById('login-form').classList.contains('hidden'),true);
  ui.d.getElementById('login-claim-id').value='test-user';
  ui.d.getElementById('login-claim-code').value='C'.repeat(43);
  ui.d.getElementById('login-claim-password').value='fixture-admin-password';
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  assert.equal(ui.d.getElementById('login-claim-code').value,'');
  assert.equal(ui.d.getElementById('login-claim-password').value,'');
  assert.equal(form.classList.contains('hidden'),true);
  assert.equal(ui.d.getElementById('login-password-form').classList.contains('hidden'),false);
  const claim=ui.setupCalls.find(call=>call.method==='POST');
  assert.equal(JSON.parse(claim.body).id,'test-user');
  assert.equal(claim.headers.Authorization,undefined);
  ui.d.getElementById('login-password').value='fixture-admin-password';
  ui.d.getElementById('login-password-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  assert.equal(ui.d.getElementById('login-password').value,'');
  assert.equal(ui.d.getElementById('login-dialog').open,false);
  assert.equal(ui.w.sessionStorage.length,0);
 }finally{ui.dom.window.close();}
});

test('an expired startup session shows login without sending control or creation requests',async()=>{
 const ui=setup();try{await flush();assert.equal(ui.d.getElementById('login-dialog').open,true);assert.equal(ui.d.getElementById('new-task').disabled,true);assert.equal(ui.calls.length,0);assert.equal(ui.authCalls.length,1);assert.equal(ui.authCalls[0].path,'/api/session');}finally{ui.dom.window.close();}
});

test('a leader election retries session reads without resubmitting credentials or waiting for visibility changes',async()=>{
 const ui=setup([],'ADMIN',{authenticated:true}),fetch=ui.w.fetch;
 let failures=0;
 ui.w.fetch=(path,options)=>{
  if(path==='/api/session'&&failures<2){
   assert.equal(options.method??'GET','GET');
   failures++;
   return Promise.resolve({ok:false,status:503,json:async()=>({code:'CONTROL_STORE_UNAVAILABLE'})});
  }
  return fetch(path,options);
 };
 try{
  await flush();
  assert.equal(failures,1);
  for(let i=0;i<40&&!ui.authCalls.length;i++)await new Promise(resolve=>setTimeout(resolve,50));
  await flush();
  assert.equal(failures,2);
  assert.equal(ui.d.getElementById('login-dialog').open,false);
  assert.match(ui.d.getElementById('session-info').textContent,/管理员/);
  assert.equal(ui.authCalls.some(c=>c.method==='POST'),false);
 }finally{ui.dom.window.close();}
});

test('a transient session bootstrap error retries a valid browser cookie without a login prompt',async()=>{
 const ui=setup([], 'ADMIN',{authenticated:true});
 try{
  Object.defineProperty(ui.d,'hidden',{configurable:true,value:false});
  const fetch=ui.w.fetch;
  let available=false;
  ui.w.fetch=(path,options)=>path==='/api/session'&&!available
   ?Promise.resolve({ok:false,status:503,json:async()=>({code:'SERVICE_UNAVAILABLE'})}):fetch(path,options);
  await flush();
  assert.equal(ui.d.getElementById('login-dialog').open,false);
  assert.equal(ui.d.getElementById('new-task').disabled,true);
  available=true;
  ui.d.dispatchEvent(new ui.w.Event('visibilitychange'));
  await flush();
  assert.equal(ui.d.getElementById('login-dialog').open,false);
  assert.match(ui.d.getElementById('session-info').textContent,/管理员/);
  assert.equal(ui.authCalls.some(c=>c.method==='POST'),false);
 }finally{ui.dom.window.close();}
});

test('normal requests use cookies and CSRF; logout revokes the server session before a new page restores',async()=>{
 const ui=setup();try{
  await login(ui);assert.ok(ui.calls.length>0);assert.ok(ui.calls.every(c=>c.credentials==='same-origin'&&!c.headers.Authorization));
  ui.d.getElementById('logout').click();assert.equal(ui.d.getElementById('session-info').textContent,'');await flush();assert.equal(ui.browser.authenticated,false);
  const logout=ui.authCalls.find(c=>c.path==='/api/session/logout');assert.equal(logout.headers['X-CSRF-Token'],'test-csrf');assert.equal(logout.credentials,'same-origin');
  const restored=setup([], 'ADMIN',ui.browser);try{await flush();assert.equal(restored.d.getElementById('login-dialog').open,true);}finally{restored.dom.window.close();}
 }finally{ui.dom.window.close();}
});

test('logout queues behind a delayed login and revokes its eventual cookie',async()=>{
 const ui=setup();try{
  await flush();let complete;const original=ui.w.fetch;ui.w.fetch=(path,options)=>path==='/api/session'&&options.method==='POST'?new Promise(resolve=>{complete=()=>original(path,options).then(resolve);}):original(path,options);
  ui.d.getElementById('token').value=token;ui.d.getElementById('login-form').dispatchEvent(new ui.w.Event('submit',{cancelable:true,bubbles:true}));await flush();assert.ok(complete);
  ui.d.getElementById('logout').click();assert.equal(ui.d.getElementById('login-dialog').open,true);complete();await flush();assert.equal(ui.browser.authenticated,false);assert.equal(ui.d.getElementById('session-info').textContent,'');assert.equal(ui.d.getElementById('new-task').disabled,true);
 }finally{ui.dom.window.close();}
});

test('a failed logout is visible and does not claim the server credential was revoked',async()=>{
 const ui=setup();try{
  await login(ui);const original=ui.w.fetch;ui.w.fetch=(path,options)=>path==='/api/session/logout'?Promise.resolve({ok:false,status:503,json:async()=>({code:'AUDIT_UNAVAILABLE'})}):original(path,options);
  ui.d.getElementById('logout').click();await flush();assert.equal(ui.browser.authenticated,true);assert.match(ui.d.getElementById('notice').textContent,/服务器未确认退出/);assert.equal(ui.d.getElementById('session-info').textContent,'');
 }finally{ui.dom.window.close();}
});

test('sign-out in another tab clears permissions and outstanding dialogs immediately',async()=>{
 const browser={authenticated:false},first=setup([], 'ADMIN',browser);let second;
 try{
  await login(first);second=setup([], 'ADMIN',browser);await flush();second.d.getElementById('new-task').click();assert.equal(second.d.getElementById('create-dialog').open,true);
  first.d.getElementById('logout').click();assert.equal(second.d.getElementById('session-info').textContent,'');assert.equal(second.d.getElementById('create-dialog').open,false);assert.equal(second.d.getElementById('login-dialog').open,true);await flush();assert.equal(browser.authenticated,false);
 }finally{first.dom.window.close();second?.dom.window.close();}
});

test('an outstanding refresh from an old session cannot block rendering a newer login',async()=>{
 const ui=setup();try{
  await login(ui);let complete;const original=ui.w.fetch;let delay=true;
  ui.w.fetch=(path,options)=>path==='/api/tasks'&&delay?new Promise(resolve=>{complete=()=>original(path,options).then(resolve);}):original(path,options);
  const old=ui.w.RivomeshConfiguration.refresh();await flush();assert.ok(complete);delay=false;
  ui.d.getElementById('logout').click();await flush();await login(ui);assert.equal(ui.d.getElementById('login-dialog').open,false);assert.equal(ui.d.getElementById('new-task').disabled,false);assert.match(ui.d.getElementById('session-info').textContent,/管理员/);
  complete();await old;assert.equal(ui.d.getElementById('new-task').disabled,false);
 }finally{ui.dom.window.close();}
});

test('self token rotation exchanges the saved new credential instead of reusing the revoked cookie',async()=>{
 const ui=setupAccounts();try{
  await openAccounts(ui);ui.accounts.invalidate=true;const card=ui.d.querySelector('#accounts-list .subscription-card');const rotate=[...card.querySelectorAll('button')].find(button=>button.textContent==='轮换令牌');assert.ok(rotate);rotate.click();ui.d.getElementById('account-generate').click();const fresh=ui.d.getElementById('account-token').value;ui.d.getElementById('account-token-saved').checked=true;
  ui.d.getElementById('account-form').dispatchEvent(new ui.w.Event('submit',{cancelable:true,bubbles:true}));await flush();
  const exchanges=ui.authCalls.filter(c=>c.path==='/api/session'&&c.method==='POST');assert.equal(exchanges.length,2);assert.equal(exchanges[1].headers.Authorization,'Bearer '+fresh);assert.equal(ui.d.getElementById('account-token').value,'');assert.equal(ui.d.getElementById('login-dialog').open,false);assert.equal(ui.d.getElementById('new-task').disabled,false);assert.equal(ui.w.localStorage.length,1);assert.equal(ui.w.sessionStorage.length,0);assert.equal(ui.w.token,ui.d.getElementById('token'));
 }finally{ui.dom.window.close();}
});

test('a different cookie session discovered during refresh clears the previous identity drafts',async()=>{
 const ui=setup();try{
  await login(ui);ui.d.getElementById('new-task').click();ui.d.getElementById('create-form').elements.jobId.value='previous-user-private';
  const original=ui.w.fetch;ui.w.fetch=async(path,options)=>{const response=await original(path,options);return path==='/api/session'&&response.ok?{...response,json:async()=>({...await response.json(),id:'another-user',csrfToken:'another-csrf'})}:response;};
  await ui.w.RivomeshConfiguration.refresh();assert.equal(ui.d.getElementById('create-dialog').open,false);assert.equal(ui.d.getElementById('create-form').elements.jobId.value,'');assert.match(ui.d.getElementById('session-info').textContent,/another-user/);
 }finally{ui.dom.window.close();}
});

function setupNodes(role='ADMIN'){
 const ui=setup([],role),base=ui.w.fetch;const control={fail:false,defer:null};
 ui.w.fetch=async(path,options)=>{
  if(!path.startsWith('/api/nodes'))return base(path,options);ui.calls.push({path,...options});if(control.defer)return control.defer();if(control.fail)return{ok:false,status:503,json:async()=>({code:'CONTROL_STORE_UNAVAILABLE'})};
  const next=path.includes('after=');return{ok:true,status:200,json:async()=>({clusterId:'migration',mode:'SHARED_REGISTRY',localNodeId:'node-a',observedAt:'2026-11-16T09:00:00Z',taskControlScope:'LOCAL',next:next?null:'node-b',nodes:[{id:next?'node-c':'node-a',epoch:2,state:next?'STALE':'HEALTHY',version:'0.1',artifactSha256:'a'.repeat(64),jvm:'25.0.1',architecture:'aarch64',processors:4,heapBytes:128*1048576,taskCapacity:20,runningCapacity:2,lastHeartbeat:'2026-11-16T08:59:59Z',leaseExpiresAt:'2026-11-16T09:00:14Z',tasks:[{id:'orders <img src=x>',workerState:'STOPPED',observedAt:'2026-11-16T08:59:58Z'}]}]})};
 };return Object.assign(ui,{nodes:control});
}
test('administrator sees shared node metadata and task observations without suggesting remote task control',async()=>{
 const ui=setupNodes();try{await login(ui);ui.d.getElementById('nodes-nav').click();await flush();assert.equal(ui.d.getElementById('nodes-view').classList.contains('hidden'),false);const content=ui.d.getElementById('nodes-list').textContent;assert.match(content,/node-a/);assert.match(content,/25.0.1.*aarch64/);assert.match(content,/orders <img src=x>/);assert.equal(ui.d.querySelector('#nodes-list img'),null);assert.match(ui.d.getElementById('nodes-state').textContent,/共享节点目录.*migration/);assert.equal(ui.d.querySelectorAll('#nodes-list button:not([data-node-focus$="/diagnostics"])').length,0);ui.d.getElementById('language').click();assert.match(ui.d.getElementById('page-title').textContent,/Node registry/);assert.match(ui.d.getElementById('nodes-list').textContent,/Heartbeat valid/);}finally{ui.dom.window.close();}
});
test('standalone overview shows readable times and preserves expanded technical details during refresh',async()=>{
 const ui=setupNodes(),fallback=ui.w.fetch;
 const timestamp='2026-11-30T00:28:26.534670424Z';
 const id='local-c0e66318-b684-4b18-90b3-1ba0afd982e8';
 ui.w.fetch=async(path,options)=>path.startsWith('/api/nodes?')
  ?{ok:true,status:200,json:async()=>({mode:'STANDALONE',localNodeId:id,observedAt:timestamp,nodes:[{
    id,role:'CONTROLLER_WORKER',state:'HEALTHY',version:'0.1',taskCapacity:20,runningCapacity:2,jvm:'21',architecture:'aarch64',
    processors:10,artifactSha256:'a'.repeat(64),lastHeartbeat:timestamp,tasks:[{id:'orders',workerState:'RUNNING',observedAt:timestamp}]
  }]})}:fallback(path,options);
 try{
  await login(ui);ui.d.getElementById('nodes-nav').click();await flush();
  assert.match(ui.d.getElementById('nodes-state').textContent,/单机模式/);
  assert.doesNotMatch(ui.d.getElementById('nodes-help').textContent,/共享/);
  const time=ui.d.querySelector('#nodes-state time');
  assert.equal(time.dateTime,timestamp);assert.doesNotMatch(time.textContent,/534670424|T00:/);
  assert.equal(ui.d.querySelector('.node-name h2').textContent,'本机节点');
  assert.match(ui.d.querySelector('.node-task-row').textContent,/orders.*运行中/);
  assert.equal(ui.d.querySelector('.node-task-row time'),null);
  const details=ui.d.querySelector('.node-technical');
  assert.equal(details.open,false);assert.match(details.textContent,new RegExp(id));
  assert.doesNotMatch(details.textContent,/租约到期/);
  details.open=true;details.querySelector('summary').focus();
  await ui.w.RivomeshConfiguration.refresh();
  const refreshed=ui.d.querySelector('.node-technical');
  assert.equal(refreshed.open,true);assert.equal(ui.d.activeElement,refreshed.querySelector('summary'));
 }finally{ui.dom.window.close();}
});

test('cluster diagnostics export recent events across pages with partial coverage and no task inventory',async()=>{
 const ui=setupNodes(),fallback=ui.w.fetch;
 let blob;
 ui.w.URL.createObjectURL=value=>{blob=value;return 'blob:cluster';};
 ui.w.URL.revokeObjectURL=()=>{};
 ui.w.HTMLAnchorElement.prototype.click=function(){};
 ui.w.fetch=async(path,options)=>{
  const reply=value=>({ok:true,status:200,json:async()=>value});
  if(path.startsWith('/api/nodes?')){
   const next=path.includes('after=');
   return reply({clusterId:'cluster',mode:'SHARED_REGISTRY',controlBackend:'RATIS',ratisNodeMetrics:true,
    raft:{voters:3,requiredQuorum:2,transport:'MTLS'},next:next?null:'a',
    nodes:[{id:next?'b':'a',role:'AGENT',state:'HEALTHY',tasks:[{id:'private-inventory'}]}]});
  }
  if(path.startsWith('/api/nodes/a/diagnostics'))return reply({nodeId:'a',nextCursor:'cursor',controlEvents:[{at:'2026-11-27T09:00:00Z',phase:'HEARTBEAT',code:'CONTROL_STORE_UNAVAILABLE'}],
   events:[{id:'event-id',event:'SNAPSHOT_COMPLETE',at:'2026-11-27T10:00:00Z',taskId:'orders'}]});
  if(path.startsWith('/api/nodes/b/diagnostics'))throw new Error('private-error');
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('nodes-nav').click();await flush();
  ui.d.querySelector('#nodes-state button').click();await flush();
  const dialog=ui.d.querySelector('dialog.worker-diagnostics');
  assert.match(dialog.textContent,/orders/);
  dialog.querySelector('.dialog-footer button').click();
  const raw=await new Promise(resolve=>{const r=new ui.w.FileReader();r.onload=()=>resolve(r.result);r.readAsText(blob);});
  assert.doesNotMatch(raw,/private-|cursor/);
  const report=JSON.parse(raw);
  assert.equal(report.raft.requiredQuorum,2);
  assert.equal(report.nodes[0].truncated,true);
  assert.match(dialog.textContent,/CONTROL_STORE_UNAVAILABLE/);
  assert.equal(report.nodes[0].controlEvents[0].phase,'HEARTBEAT');
  assert.equal(report.nodes[1].coverage,'UNAVAILABLE');
 }finally{ui.dom.window.close();}
});

test('node logs filter by task and keep cleanup scoped to the selected node',async()=>{
 const ui=setupNodes(),fallback=ui.w.fetch,requests=[];
 ui.w.fetch=async(path,options)=>{
  const reply=value=>({ok:true,status:200,json:async()=>value});
  if(path.startsWith('/api/nodes?'))return reply({controlBackend:'RATIS',mode:'SHARED_REGISTRY',
   ratisNodeMetrics:true,localNodeId:'node-a',observedAt:'2026-11-27T11:00:00Z',
   nodes:[{id:'node-a',state:'HEALTHY',role:'AGENT',tasks:[]},{id:'node-b',state:'HEALTHY',role:'AGENT',tasks:[]}]});
  if(path.startsWith('/api/nodes/node-b/diagnostics')){
   requests.push({path,method:options?.method,body:options?.body});
   if(options?.method==='POST')return reply({removedSegments:2});
   return reply({nodeId:'node-b',coverage:'NODE_LOCAL',observedAt:'2026-11-27T11:00:00Z',nextCursor:null,
    events:[{id:'event-id',event:'SNAPSHOT_COMPLETE',at:'2026-11-27T10:00:00Z',taskId:'orders'}]});
  }
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('nodes-nav').click();await flush();
  ui.d.querySelector('[data-node-focus="node-b/diagnostics"]').click();await flush();
  const dialog=ui.d.querySelector('dialog.worker-diagnostics');
  assert.match(dialog.textContent,/表快照已写入同步日志/);
  assert.match(dialog.textContent,/orders/);
  const form=dialog.querySelector('form');form.querySelector('input').value='orders';
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.ok(requests.at(-1).path.includes('taskId=orders'));
  dialog.querySelector('details select').value='7';
  dialog.querySelector('details select').closest('details').querySelector('button').click();await flush();
  assert.deepEqual(JSON.parse(requests.find(item=>item.method==='POST').body),{days:7});
  assert.match(dialog.textContent,/已清理日志段数 · 2/);
 }finally{ui.dom.window.close();}
});

test('Ratis node metrics identify the selected collector and report unavailable history',async()=>{
 const ui=setupNodes(),fallback=ui.w.fetch,paths=[];
 ui.w.eval(await readFile(new URL('connection-metrics.js',root),'utf8'));
 ui.w.eval(await readFile(new URL('workspace-metrics.js',root),'utf8'));
 let unavailable=false;
 ui.w.fetch=async(path,options)=>{
  if(path.startsWith('/api/nodes/node-b/metrics?')){
   paths.push(path);
   return unavailable?{ok:false,status:503,json:async()=>({code:'WORKSPACE_METRICS_NODE_UNAVAILABLE'})}:
    {ok:true,status:200,json:async()=>({nodeId:'node-b',coverage:'NODE_LOCAL',kind:'GAUGE',
     from:'2026-11-27T10:00:00Z',to:'2026-11-27T11:00:00Z',buckets:[]})};
  }
  if(path.startsWith('/api/nodes?'))return{ok:true,status:200,json:async()=>({controlBackend:'RATIS',
   mode:'SHARED_REGISTRY',ratisNodeMetrics:true,localNodeId:'node-a',observedAt:'2026-11-27T11:00:00Z',
   nodes:[{id:'node-a',state:'HEALTHY',tasks:[]},{id:'node-b',state:'HEALTHY',role:'CONTROLLER',tasks:[]},
    {id:'node-c',state:'STALE',tasks:[]}]})};
  return fallback(path,options);
 };
 const card=id=>[...ui.d.querySelectorAll('.node-card')].find(node=>node.querySelector('.node-name h2').textContent===id);
 try{
  await login(ui);ui.d.getElementById('nodes-nav').click();await flush();
  assert.equal(card('node-c').querySelector('[data-workspace-metrics]'),null);
  card('node-b').querySelector('[data-workspace-metrics=node]').click();await flush();
  assert.equal(paths[0],'/api/nodes/node-b/metrics?metric=running_workers&days=7');
  const dialog=ui.d.getElementById('workspace-metrics-title').closest('dialog');
  assert.equal(dialog.querySelector('.workspace-metrics-scope code').textContent,'node-b');
  assert.match(dialog.textContent,/该节点本地采集/);
  const metric=dialog.querySelector('select');unavailable=true;
  metric.value='heap_used_bytes';metric.dispatchEvent(new ui.w.Event('change'));await flush();
  assert.match(dialog.textContent,/所选节点暂时无法提供历史指标/);
 }finally{ui.dom.window.close();}
});
test('Ratis node controls submit a command to the displayed owner and read the replicated receipt',async()=>{
 const ui=setupNodes(),fallback=ui.w.fetch,revision='a1234567-aaaa-4abc-8abc-0123456789ab',sent=[];
 const reply=(data,status=200)=>({ok:status<400,status,json:async()=>data});
 ui.w.fetch=async(path,options={})=>{
  if(path.startsWith('/api/nodes'))return reply({clusterId:'routing',mode:'SHARED_REGISTRY',controlBackend:'RATIS',
   ratisTaskCommands:true,localNodeId:'b',observedAt:'2026-11-16T09:00:00Z',next:null,
   raft:{voters:3,requiredQuorum:2,transport:'MTLS'},
   nodes:[{id:'a',state:'STALE',tasks:[{id:'orders',desired:'RUNNING',workerState:'RUNNING',revision}]}]});
  if(path==='/api/tasks/orders/actions'){
   sent.push(options);
   return reply({requestId:options.headers['X-Request-ID'],phase:'QUEUED',code:'RATIS_COMMAND_QUEUED'},202);
  }
  if(path==='/api/tasks/orders/control-commands/'+sent[0]?.headers['X-Request-ID'])
   return reply({requestId:sent[0].headers['X-Request-ID'],phase:'SUCCEEDED',code:'LOCAL_STOPPED'});
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('nodes-nav').click();await flush();
  assert.match(ui.d.getElementById('nodes-state').textContent,/已提交投票节点 3.*写入所需多数派 2.*双向 TLS/);
  const stop=()=>ui.d.querySelector('[data-ratis-node-command="STOP"]');
  stop().click();ui.d.getElementById('task-confirm-apply').click();await flush();
  assert.deepEqual(JSON.parse(sent[0].body),{action:'STOP',expectedRevision:revision,expectedOwnerNodeId:'a'});
  assert.equal(sent[0].headers['X-CSRF-Token'],'test-csrf');
  assert.equal(stop().disabled,true);
  ui.d.querySelector('[data-ratis-node-receipt]').click();await flush();
  assert.equal(stop().disabled,false);
  ui.d.querySelector('[data-ratis-node-command="PAUSE"]').click();ui.d.getElementById('task-confirm-apply').click();await flush();
  assert.deepEqual(JSON.parse(sent[1].body),{action:'PAUSE',expectedRevision:revision,expectedOwnerNodeId:'a'});
 }finally{ui.dom.window.close();}
});
test('Ratis Nodes pauses one Worker node and stops the cluster using the policy revision',async()=>{
 const ui=setupNodes(),fallback=ui.w.fetch,commands=[];
 let policy={revision:'71',stopped:false,pausedNodes:[],clusterActionsAllowed:true,nodeActionsAllowed:true};
 const reply=(data,status=200)=>({ok:true,status,json:async()=>data});
 ui.w.fetch=async(path,options={})=>{
  if(path.startsWith('/api/nodes?'))return reply({clusterId:'fixture',mode:'SHARED_REGISTRY',controlBackend:'RATIS',
   localNodeId:'voter',observedAt:'2026-11-27T05:40:00Z',executionPolicy:policy,
   voterConfiguration:{members:['a','voter']},raft:{voters:2,requiredQuorum:2},
   nodes:[{id:'a',state:'HEALTHY',tasks:[],executionHold:policy.pausedNodes.length?'NODE_EXECUTION_PAUSED':null,
    executionQuiescent:true},{id:'voter',role:'CONTROLLER',state:'HEALTHY',tasks:[]}]});
  if(path==='/api/cluster/execution'){
   const command=JSON.parse(options.body);commands.push({command,headers:options.headers});
   policy={...policy,revision:String(Number(policy.revision)+1),
    pausedNodes:command.action==='PAUSE_NODE'?['a']:policy.pausedNodes,stopped:command.action==='STOP_ALL'};
   return reply({status:'COMMITTED',revision:policy.revision},202);
  }
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('nodes-nav').click();await flush();
  assert.ok(ui.d.querySelector('[data-execution-node="a"]'));
  assert.equal(ui.d.querySelector('[data-execution-node="voter"]'),null);
  ui.d.querySelector('[data-execution-node="a"]').click();await flush();
  assert.deepEqual(commands[0].command,{action:'PAUSE_NODE',expectedRevision:'71',nodeId:'a'});
  assert.equal(commands[0].headers['X-CSRF-Token'],'test-csrf');
  assert.match(ui.d.querySelector('.node-card').textContent,/Worker 已全部退出/);
  ui.d.querySelector('[data-cluster-execution]').click();await flush();
  assert.deepEqual(commands[1].command,{action:'STOP_ALL',expectedRevision:'72'});
  assert.match(ui.d.getElementById('nodes-execution-policy').textContent,/解除集群停止/);
  assert.match(ui.d.querySelector('[data-execution-node="a"]').textContent,/解除节点暂停/);
 }finally{ui.dom.window.close();}
});
test('the Ratis node console approves a pinned candidate and reads its committed receipt',async()=>{
 const ui=setup([], 'ADMIN', {authenticated:false}),fallback=ui.w.fetch;
 const records=[],credential='Q'.repeat(43),fingerprint='b'.repeat(64);
 const voters=[{id:'a',address:'a.local:19111'}];
 let receipt=null;
 const reply=data=>({ok:true,status:200,json:async()=>data});
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   if(!response.ok)return response;
   const identity=await response.json();
   return reply({...identity,ratisDynamicVoters:true});
  }
  if(path.startsWith('/api/nodes?'))return reply({mode:'SHARED_REGISTRY',controlBackend:'RATIS',nodes:[]});
  if(path==='/api/nodes/voters'&&options.method==='POST'){
   const body=JSON.parse(options.body);
   records.push(body);
   assert.equal(options.headers['X-CSRF-Token'],'test-csrf');
   const requestId=options.headers['X-Request-ID'];
   voters.push({id:body.nodeId,address:body.address});
   receipt={requestId,action:body.action,nodeId:body.nodeId,status:'JOINED'};
   return reply({...receipt,status:'PENDING'});
  }
  if(path==='/api/nodes/voters')return reply({revision:receipt?'16':'11',voters,retiredNodeIds:[]});
  if(path.startsWith('/api/nodes/voters/'))return reply(receipt);
  return fallback(path,options);
 };
 try{
  await login(ui);
  ui.d.getElementById('nodes-nav').click();await flush();
  const panel=ui.d.getElementById('voters-panel');
  assert.ok(!panel.classList.contains('hidden'));
  assert.match(panel.textContent,/a.local/);
  for(const [key,value] of Object.entries({node:'b',address:'b.local:19111',certificate:fingerprint,code:credential}))
   ui.d.getElementById('voters-'+key).value=value;
  const form=ui.d.getElementById('voters-form');
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.deepEqual(records,[{action:'JOIN',nodeId:'b',address:'b.local:19111',certificateSha256:fingerprint,
   pairingCode:credential,expectedRevision:'11'}]);
  assert.match(ui.d.getElementById('voters-status').textContent,/已加入并可投票/);
  assert.equal(ui.d.getElementById('voters-code').value,'');
  assert.ok(!panel.textContent.includes(credential));
 }finally{ui.dom.window.close();}
});

test('the Ratis task catalog shows the elected owner and follows the opaque pagination cursor',async()=>{
 const ui=setupNodes(),fallback=ui.w.fetch,requests=[];let checkedReceipt=false;
 const ok=data=>({ok:true,status:200,json:async()=>data});
 ui.w.fetch=async(path,options)=>{
  if(path.startsWith('/api/nodes'))return ok({mode:'SHARED_REGISTRY',controlBackend:'RATIS',ratisTaskCommands:true,nodes:[]});
  if(path.startsWith('/api/cluster/tasks')){
   requests.push(path);
   return ok(path.includes('after=')?{tasks:[{id:'invoices',ownerNodeId:'c',ownerState:'HEALTHY',workerState:'STOPPED',revision:'revision-c'}],next:null}
    :{tasks:[{id:'orders',ownerNodeId:'a',ownerState:'STALE',workerState:'RUNNING',desired:'RUNNING',revision:'revision-a'}],next:'v1.+/='});
  }
  if(path==='/api/tasks/orders/control-commands/latest'){
   checkedReceipt=true;
   return ok({requestId:'ratis_stop_orders',ownerNodeId:'a',phase:'QUEUED',code:'RATIS_COMMAND_QUEUED'});
  }
  if(path==='/api/tasks/orders/configuration')
   return ok({revision:'revision-a',ownerNodeId:'a',config:{source:{username:'reader'},target:{type:'POSTGRESQL'}}});
  if(path==='/api/tasks/orders/configuration/history')
   return ok({versions:[{version:'registered-owner-version',reference:'history-reference',action:'CREATE'}]});
  if(path==='/api/tasks/invoices')
   return ok({id:'invoices',ownerNodeId:'c',desired:'STOPPED',workerState:'STOPPED',sourceDatabase:'routed-sales',targetSchema:'warehouse',status:{},operations:[]});
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('nodes-nav').click();await flush();
  const catalog=ui.d.getElementById('cluster-task-catalog');assert.equal(catalog.classList.contains('hidden'),false);
  catalog.open=true;catalog.dispatchEvent(new ui.w.Event('toggle'));await flush();
  const list=ui.d.getElementById('cluster-task-list');
  assert.match(list.textContent,/orders.*a.*心跳过期/);assert.doesNotMatch(list.textContent,/运行中/);
  assert.ok(list.querySelector('[data-ratis-node-command="STOP"]'));
  list.querySelector('[data-ratis-node-receipt]').click();await flush();
  assert.equal(checkedReceipt,true);assert.equal(list.querySelector('[data-ratis-node-command="STOP"]').disabled,true);
  [...list.querySelectorAll('button')].find(button=>button.textContent==='配置和历史').click();await flush();
  assert.match(ui.d.getElementById('configuration-history').textContent,/registered-owner-version/);
  assert.equal(ui.d.getElementById('configuration-save').disabled,true);
  ui.d.getElementById('configuration-close').click();
  ui.d.getElementById('cluster-task-next').click();await flush();
  assert.equal(requests.at(-1),'/api/cluster/tasks?limit=20&after=v1.%2B%2F%3D');
  assert.match(list.textContent,/invoices.*c.*心跳有效/);
  [...list.querySelectorAll('button')].find(button=>button.textContent==='查看任务').click();await flush();
  assert.match(ui.d.getElementById('task-list').textContent,/invoices.*routed-sales/);
  assert.match(ui.d.getElementById('task-detail').textContent,/执行节点.*c/);
 }finally{ui.dom.window.close();}
});
test('a scoped Viewer opens a Ratis task by exact ID and loses the snapshot when access is removed',async()=>{
 const ui=setup([],'VIEWER'),fallback=ui.w.fetch;
 const task={id:'orders-elsewhere',ownerNodeId:'node-b',desired:'STOPPED',workerState:'STOPPED',
  sourceDatabase:'sales',targetSchema:'warehouse',revision:'revision-b',status:{},operations:[]};
 const ok=data=>({ok:true,status:200,json:async()=>data});
 const get=[];let resolveEarlier, status=200;
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   if(!response.ok)return response;
   return ok({...await response.json(),ratisTaskCommands:true});
  }
  if(path==='/api/tasks/earlier-request'){
   get.push(path);return new Promise(resolve=>{resolveEarlier=resolve;});
  }
  if(path==='/api/tasks/'+task.id){
   get.push(path);
   return status===200?ok(task):{ok:false,status,json:async()=>({code:status===404?'TASK_NOT_FOUND':'OWNER_QUERY_UNAVAILABLE'})};
  }
  return fallback(path,options);
 };
 try{
  await login(ui);
  const form=ui.d.getElementById('cluster-task-lookup'),input=form.elements.taskId;
  const lookup=id=>{
   input.value=id;input.dispatchEvent(new ui.w.Event('input',{bubbles:true}));
   form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  };
  assert.equal(form.closest('details').classList.contains('hidden'),false);
  lookup('../inaccessible');await flush();assert.equal(get.length,0);
  lookup('earlier-request');await flush();
  lookup(task.id);await flush();
  resolveEarlier(ok({...task,id:'earlier-request'}));await flush();
  assert.deepEqual(get,['/api/tasks/earlier-request','/api/tasks/orders-elsewhere']);
  assert.equal(ui.d.activeElement.id,'task-list-back');
  assert.match(ui.d.getElementById('task-detail').textContent,/执行节点.*node-b/);
  status=409;
  await ui.w.RivomeshConfiguration.refresh();
  assert.ok(ui.d.querySelector('[data-task-id=orders-elsewhere]'));
  status=404;
  await ui.w.RivomeshConfiguration.refresh();
  assert.equal(ui.d.querySelector('[data-task-id=orders-elsewhere]'),null);
  assert.doesNotMatch(ui.d.getElementById('task-detail').textContent,/node-b|orders-elsewhere/);
 }finally{ui.dom.window.close();}
});
test('restricted accounts cannot open the global node registry',async()=>{
 for(const role of ['VIEWER','OPERATOR']){const ui=setupNodes(role);try{await login(ui);assert.equal(ui.d.getElementById('nodes-nav').disabled,true);ui.d.getElementById('nodes-nav').click();await flush();assert.equal(ui.calls.some(call=>call.path.startsWith('/api/nodes')),false);}finally{ui.dom.window.close();}}
});
test('node pagination preserves server cursor and visibly marks stale leases',async()=>{
 const ui=setupNodes();try{await login(ui);ui.d.getElementById('nodes-nav').click();await flush();ui.d.getElementById('nodes-next').click();await flush();assert.equal(ui.calls.filter(call=>call.path.startsWith('/api/nodes'))[1].path,'/api/nodes?limit=20&after=node-b');assert.match(ui.d.getElementById('nodes-list').textContent,/node-c.*心跳过期/);assert.equal(ui.d.getElementById('nodes-next').classList.contains('hidden'),true);ui.d.getElementById('nodes-reload').click();await flush();assert.match(ui.d.getElementById('nodes-list').textContent,/node-a/);}finally{ui.dom.window.close();}
});
test('registry failure removes old healthy cards instead of presenting cached success',async()=>{
 const ui=setupNodes();try{await login(ui);ui.d.getElementById('nodes-nav').click();await flush();assert.ok(ui.d.querySelector('.node-card'));ui.nodes.fail=true;ui.d.getElementById('nodes-reload').click();await flush();assert.equal(ui.d.getElementById('nodes-list').textContent,'');assert.equal(ui.d.getElementById('nodes-state').textContent,'');assert.match(ui.d.getElementById('nodes-error').textContent,/共享控制库不可达/);}finally{ui.dom.window.close();}
});
test('late node responses cannot restore inventory after logout',async()=>{
 const ui=setupNodes();try{await login(ui);let resolve;ui.nodes.defer=()=>new Promise(done=>{resolve=done;});ui.d.getElementById('nodes-nav').click();await flush();ui.d.getElementById('logout').click();resolve({ok:true,status:200,json:async()=>({mode:'SHARED_REGISTRY',observedAt:'late',nodes:[{id:'should-not-return',tasks:[]} ]})});await flush();assert.equal(ui.d.getElementById('nodes-list').textContent,'');assert.equal(ui.d.getElementById('nodes-state').textContent,'');assert.equal(ui.d.getElementById('nodes-nav').disabled,true);}finally{ui.dom.window.close();}
});

test('shared identity mode explains cross-node revocation in both languages',async()=>{
 const ui=setupAccounts();try{ui.accounts.shared=true;await openAccounts(ui);assert.match(ui.d.getElementById('accounts-mode').textContent,/共享账号与会话权威/);ui.d.getElementById('language').click();assert.match(ui.d.getElementById('accounts-mode').textContent,/Shared identity\/session authority/);assert.equal(ui.d.getElementById('accounts-activation').classList.contains('hidden'),true);}finally{ui.dom.window.close();}
});

test('selecting the auditor role clears task and node grants in the account editor',async()=>{
 const ui=setupAccounts();
 try{
  ui.accounts.shared=true;
  ui.accounts.nodeIds=['node-a'];
  await openAccounts(ui);
  ui.d.querySelectorAll('#accounts-list .subscription-card')[1].querySelector('button').click();
  const role=ui.d.getElementById('account-role');
  role.value='AUDITOR';
  role.dispatchEvent(new ui.w.Event('change'));
  assert.equal(role.selectedOptions[0].textContent,'审计员');
  assert.equal(ui.d.getElementById('account-grants').classList.contains('hidden'),true);
  assert.match(ui.d.getElementById('account-node-notice').textContent,/解除原有节点限制/);
  submitAccount(ui);await flush();
  const update=ui.calls.find(call=>call.method==='PUT');
  assert.deepEqual(JSON.parse(update.body),{expectedRevision:'accounts-1',role:'AUDITOR',enabled:true,taskIds:null});
 }finally{ui.dom.window.close();}
});

test('account token errors identify short and invalid tokens before the save acknowledgement',async()=>{
 const ui=setupAccounts(),el=id=>ui.d.getElementById(id);
 try{
  await openAccounts(ui);
  el('accounts-new').click();
  el('account-id').value='11111';
  const token=el('account-token'),error=el('account-token-error');
  token.value='11111';
  token.dispatchEvent(new ui.w.Event('input'));
  assert.match(error.textContent,/32.*5/);
  assert.ok(!error.textContent.includes(token.value));
  submitAccount(ui);await flush();
  assert.equal(ui.d.activeElement,token);
  assert.equal(el('account-error').textContent,'');
  for(const suffix of [' ','${','字']){
   token.value='a'.repeat(32)+suffix;
   el('account-token-saved').checked=true;
   submitAccount(ui);await flush();
   assert.equal(token.getAttribute('aria-invalid'),'true');
   assert.equal(error.hidden,false);
  }
  assert.ok(!ui.calls.some(c=>c.method==='POST'&&c.path==='/api/accounts'));
  el('account-generate').click();
  assert.equal(error.hidden,true);
  assert.equal(token.value.length,64);
  assert.equal(el('account-token-saved').checked,false);
 }finally{ui.dom.window.close();}
});

test('shared account creation does not bind the user to the current node',async()=>{
 const ui=setupAccounts(),byId=id=>ui.d.getElementById(id);
 try{
  ui.accounts.shared=true;
  await openAccounts(ui);
  byId('accounts-new').click();
  assert.equal(byId('account-node-scope'),null);
  assert.equal(byId('account-node-notice').hidden,true);
  byId('account-id').value='new-member';
  byId('account-generate').click();
  byId('account-token-saved').checked=true;
  assert(!Object.hasOwn(JSON.parse(byId('account-preview').textContent),'nodeIds'));
  submitAccount(ui);await flush();
  const create=ui.calls.find(call=>call.method==='POST'&&call.path==='/api/accounts');
  assert(!Object.hasOwn(JSON.parse(create.body),'nodeIds'));
 }finally{ui.dom.window.close();}
});
test('shared account edits preserve legacy restrictions, including empty and offline node sets',async()=>{
 for(const ids of [[],['node-a','future-node']]){
  const ui=setupAccounts(),byId=id=>ui.d.getElementById(id);
  try{
   ui.accounts.shared=true;ui.accounts.nodeIds=ids;
   await openAccounts(ui);
   const card=ui.d.querySelectorAll('#accounts-list .subscription-card')[1];
   const description=ids.length?/node-a.*future-node/:/未授权任何节点/;
   assert.match(card.textContent,description);
   card.querySelector('button').click();
   assert.equal(byId('account-node-options'),null);
   const notice=byId('account-node-notice');
   assert.equal(notice.hidden,false);
   assert.match(notice.textContent,description);
   byId('language').click();
   assert.match(notice.textContent,/Existing node restrictions/);
   byId('language').click();
   for(const role of ['ADMIN','VIEWER']){
    byId('account-role').value=role;
    byId('account-role').dispatchEvent(new ui.w.Event('change'));
    assert.match(notice.textContent,role==='ADMIN'?/解除原有节点限制/:/保留原有节点限制/);
   }
   submitAccount(ui);await flush();
   const update=ui.calls.find(call=>call.method==='PUT');
   assert(!Object.hasOwn(JSON.parse(update.body),'nodeIds'));
  }finally{ui.dom.window.close();}
 }
});
test('session header explains node-limited access and clears it on logout',async()=>{
 const ui=setup([], 'VIEWER',{authenticated:false,nodeIds:['node-a']});try{await login(ui);assert.match(ui.d.getElementById('session-info').textContent,/限定节点数 1/);assert.match(ui.d.getElementById('session-info').title,/node-a/);ui.d.getElementById('logout').click();assert.equal(ui.d.getElementById('session-info').title,'');}finally{ui.dom.window.close();}
});

function globalFixture(overrides={},role='ADMIN'){
 const make=id=>({id,revision:'global-revision',formatVersion:1,ownerNodeId:'node-b',ownerState:'HEALTHY',sourceDatabase:'sales',sourceCluster:'mysql-main',targetSchema:'business',desired:'STOPPED',workerState:'STOPPED',status:{},statusAvailable:true,operations:[]}),first={...make('a-task'),...overrides},second=make('b-task'),ui=setup([],role,{taskControlScope:'GLOBAL',nodeIds:role==='ADMIN'?null:['node-b']}),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options={})=>{
  if(!ui.browser.authenticated||path==='/api/session'||path==='/api/session/logout'||path==='/api/capabilities')return fallback(path,options);
  let data;
  if(path.startsWith('/api/nodes?'))data=path.includes('after=')?{nodes:[{id:'node-b',state:'HEALTHY'}],next:null}:{nodes:[{id:'node-a',state:'HEALTHY'}],next:'node-a'};
  else if(path==='/api/tasks'&&options.method==='POST'){const body=JSON.parse(options.body);data={...make(body.config?.pipelineId||'imported'),ownerNodeId:body.ownerNodeId};}
  else if(path.startsWith('/api/tasks')&&!options.method)data=path.includes('after=')?{tasks:[second],invalidConfigs:[],total:2,next:null,authority:'SHARED'}:{tasks:[first],invalidConfigs:[],total:2,next:'a-task',authority:'SHARED'};
  else return fallback(path,options);
  ui.calls.push({path,...options});return{ok:true,status:200,json:async()=>data};
 };return ui;
}
test('global task pagination shows authorized total, owner and page metrics',async()=>{
 const ui=globalFixture();try{
  await login(ui);assert.equal(ui.d.getElementById('total-count').textContent,'2');assert.match(ui.d.querySelector('[data-i18n=running]').textContent,/当前页/);assert.match(ui.d.getElementById('task-list').textContent,/node-b/);assert.equal(ui.d.getElementById('task-pagination').classList.contains('hidden'),false);
  ui.d.getElementById('tasks-next').click();await flush();assert.match(ui.d.getElementById('task-list').textContent,/b-task/);assert.ok(ui.calls.some(call=>call.path.includes('after=a-task')));assert.equal(ui.d.getElementById('tasks-previous').disabled,false);ui.d.getElementById('tasks-previous').click();await flush();assert.match(ui.d.getElementById('task-list').textContent,/a-task/);assert.equal(ui.d.getElementById('tasks-first').disabled,true);
 }finally{ui.dom.window.close();}
});
test('global task filters send keyword, archive state and owner, reset pagination and clear on sign-out',async()=>{
 const ui=globalFixture({},'VIEWER');
 const fallback=ui.w.fetch;
 ui.w.fetch=async(path,options={})=>{
  if(path.startsWith('/api/tasks?')&&path.includes('ownerNodeId=')){
   ui.calls.push({path,...options});
   return {ok:true,status:200,json:async()=>({tasks:[],total:0,next:null})};
  }
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('tasks-next').click();await flush();
  const form=ui.d.getElementById('task-filter');
  form.elements.q.value='missing';form.elements.ownerNodeId.value='node-b';
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const page=ui.calls.find(call=>call.path.includes('ownerNodeId=node-b'));
  assert.ok(page.path.includes('q=missing'));assert.ok(page.path.includes('archive=ACTIVE'));assert.ok(!page.path.includes('after='));
  assert.match(ui.d.getElementById('task-list').textContent,/未找到匹配/);assert.equal(ui.d.getElementById('tasks-previous').disabled,true);
  ui.d.getElementById('clear-task-filter').click();await flush();assert.match(ui.d.getElementById('task-list').textContent,/a-task/);
  form.elements.q.value='old-scope';ui.d.getElementById('logout').click();
  assert.equal(form.elements.q.value,'');assert.equal(form.classList.contains('hidden'),true);
 }finally{ui.dom.window.close();}
});

test('local task search and pagination hide archived tasks until the archive filter is selected',async()=>{
 const rows=Array.from({length:25},(_,index)=>({
  id:'job-'+String(index).padStart(2,'0'),revision:'task-revision',sourceDatabase:index===24?'财务订单':'sales',
  desired:index===0?'ARCHIVED':index===24?'RUNNING':'STOPPED',workerState:'STOPPED',status:{},operations:[]
 }));
 const ui=setup(rows);
 try{
  await login(ui);
  const key=id=>ui.d.getElementById(id);
  const ids=()=>[...key('task-list').querySelectorAll('[data-task-id]')].map(row=>row.dataset.taskId);
  assert.equal(ids().length,20);
  assert.equal(ids()[0],'job-01');
  assert.equal(key('total-count').textContent,'24');
  key('tasks-next').click();await flush();
  assert.deepEqual(ids(),['job-21','job-22','job-23','job-24']);
  assert.match(key('task-page-status').textContent,/第 2 页/);
  const form=key('task-filter');
  const apply=async()=>{
   form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
   await flush();
  };
  form.elements.q.value='财务';form.elements.desired.value='RUNNING';
  await apply();
  assert.deepEqual(ids(),['job-24']);
  key('clear-task-filter').click();await flush();
  form.elements.archive.value='ARCHIVED';await apply();
  assert.deepEqual(ids(),['job-00']);
  assert.equal(key('total-count').textContent,'1');
 }finally{ui.dom.window.close();}
});

test('destination filter isolates status and displays only fresh exact backlog counts',async()=>{
 const task={id:'filter-targets',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',sourceCluster:'source',sourceDatabase:'sales',targetSchema:'copy',
  status:{run_state:'RUNNING',subscriptions:[{id:'warehouse',state:'PAUSED',pendingTransactions:'9007199254740993'},
   {id:'events',state:'RUNNING',pendingTransactions:'0'}]},statusAvailable:true,operations:[]};
 const ui=setup([task]);
 try{
  await login(ui);let select=ui.d.getElementById('destination-filter');
  assert.equal(ui.d.querySelectorAll('.subscription-card').length,2);
  select.value='warehouse';select.dispatchEvent(new ui.w.Event('change'));
  assert.equal(ui.d.querySelectorAll('.subscription-card').length,1);
  assert.match(ui.d.querySelector('.subscription-card').textContent,/待目标确认的日志事务 · 9007199254740993/);
  assert.doesNotMatch(ui.d.querySelector('.subscription-card').textContent,/events/);
  task.statusAvailable=false;ui.d.querySelector('.task-card').click();
  assert.doesNotMatch(ui.d.querySelector('.subscription-card').textContent,/待目标确认的日志事务/);
  select=ui.d.getElementById('destination-filter');select.value='';select.dispatchEvent(new ui.w.Event('change'));
  assert.equal(ui.d.querySelectorAll('.subscription-card').length,2);
 }finally{ui.dom.window.close();}
});

test('global wizard loads additional owner choices and submits the selected owner',async()=>{
 const ui=globalFixture();try{
  await login(ui);assert.equal(ui.d.getElementById('task-owner-control').classList.contains('hidden'),false);ui.d.getElementById('owners-more').click();await flush();assert.equal(ui.d.querySelectorAll('#owner-options option').length,2);
  await openBoundWizard(ui);const f=ui.d.getElementById('create-form').elements;
  for(const[name,value]of Object.entries({jobId:'global-created',clusterId:'production-mysql',sourceDatabase:'sales',targetSchema:'sales'}))f[name].value=value;
  ui.d.getElementById('create-owner').value='node-b';ui.d.getElementById('create-owner').dispatchEvent(new ui.w.Event('input'));ui.d.getElementById('next-step').click();ui.d.getElementById('next-step').click();const plan=JSON.parse(ui.d.getElementById('plan-preview').textContent);assert.equal(plan.ownerNodeId,'node-b');assert.ok(!ui.d.getElementById('plan-preview').textContent.includes('source-private'));
  ui.d.getElementById('create-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();const call=ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST');assert.ok(call);assert.equal(JSON.parse(call.body).ownerNodeId,'node-b');assert.equal(ui.d.getElementById('create-dialog').open,false);assert.match(ui.d.getElementById('notice').textContent,/已接收/);
 }finally{ui.dom.window.close();}
});
test('global YAML import uses placement and never submits a file after session replacement',async()=>{
 const ui=globalFixture();try{
  await login(ui);ui.d.getElementById('task-owner').value='node-b';let resolve;const file={size:24,text:()=>new Promise(done=>resolve=done)},input=ui.d.getElementById('import-file');Object.defineProperty(input,'files',{value:[file],configurable:true});input.dispatchEvent(new ui.w.Event('change'));assert.ok(resolve);ui.d.getElementById('logout').click();await login(ui);resolve('jobId: private-old-import');await flush();assert.equal(ui.calls.filter(call=>call.path==='/api/tasks'&&call.method==='POST').length,0);
  ui.d.getElementById('task-owner').value='node-b';Object.defineProperty(input,'files',{value:[{size:24,text:async()=>'jobId: imported'}],configurable:true});input.dispatchEvent(new ui.w.Event('change'));await flush();
  assert.equal(ui.calls.filter(call=>call.path==='/api/tasks'&&call.method==='POST').length,0);
  ui.d.querySelector('[data-import-review] button.primary').click();await flush();
  const call=ui.calls.find(call=>call.path==='/api/tasks'&&call.method==='POST');assert.equal(JSON.parse(call.body).ownerNodeId,'node-b');assert.equal(JSON.parse(call.body).yaml,'jobId: imported');
 }finally{ui.dom.window.close();}
});
test('Ratis YAML placement sends a chosen owner and exposes the shared creation receipt',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 const reply=(data,status=200)=>({ok:true,status,json:async()=>data});
 let requestId;
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const original=await fallback(path,options),data=await original.json();
   return reply({...data,nodeId:'a',nodeRole:'CONTROLLER_WORKER',taskControlScope:'LOCAL',ratisTaskCommands:true});
  }
  if(path.startsWith('/api/nodes'))return reply({nodes:[{id:'a',state:'HEALTHY'},{id:'c',state:'HEALTHY'}],next:null});
  if(path==='/api/tasks'&&options.method==='POST'){
   requestId=options.headers['X-Request-ID'];
   assert.deepEqual(JSON.parse(options.body),{yaml:'formatVersion: 1\npipelineId: placed',ownerNodeId:'c'});
   return reply({requestId,taskId:'placed',ownerNodeId:'c',action:'CREATE',phase:'QUEUED',code:'RATIS_COMMAND_QUEUED'},202);
  }
  if(path==='/api/tasks/placed/control-commands/'+requestId)
   return reply({requestId,taskId:'placed',ownerNodeId:'c',action:'CREATE',phase:'SUCCEEDED',code:'TASK_CREATED'});
  return fallback(path,options);
 };
 try{
  await login(ui);
  assert.equal(ui.d.getElementById('task-owner-control').classList.contains('hidden'),false);
  assert.equal(ui.d.getElementById('task-auto-placement').disabled,true);
  ui.d.getElementById('task-owner').value='c';
  const input=ui.d.getElementById('import-file');
  Object.defineProperty(input,'files',{value:[{size:80,text:async()=>'formatVersion: 1\npipelineId: placed'}]});
  input.dispatchEvent(new ui.w.Event('change'));await flush();
  ui.d.querySelector('[data-import-review] button.primary').click();await flush();
  assert.ok(requestId);assert.match(ui.d.getElementById('notice').textContent,/等待任务所属节点/);
  ui.d.querySelector('#notice button').click();await flush();
  assert.match(ui.d.getElementById('notice').textContent,/已创建任务/);
 }finally{ui.dom.window.close();}
});
test('automatic task placement disables manual ownership and sends a single assignment mode',async()=>{
 const ui=globalFixture();try{
  await login(ui);await openBoundWizard(ui);
  const form=ui.d.getElementById('create-form'),f=form.elements,automatic=ui.d.getElementById('create-auto-placement');
  for(const [name,value] of Object.entries({jobId:'placed',clusterId:'mysql',sourceDatabase:'sales',
   targetSchema:'sales'}))f[name].value=value;
  automatic.checked=true;automatic.dispatchEvent(new ui.w.Event('change'));
  assert.equal(ui.d.getElementById('create-owner').disabled,true);
  ui.d.getElementById('next-step').click();ui.d.getElementById('next-step').click();
  const preview=JSON.parse(ui.d.getElementById('plan-preview').textContent);
  assert.equal(preview.placement,'AUTO');assert.equal(preview.ownerNodeId,undefined);
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const body=JSON.parse(ui.calls.find(call=>call.path==='/api/v1/tasks'&&call.method==='POST').body);
  assert.equal(body.placement,'AUTO');assert.equal(body.ownerNodeId,undefined);
 }finally{ui.dom.window.close();}
});
test('a late global page cannot restore old data after sign-out and sign-in',async()=>{
 const ui=globalFixture();try{
  await login(ui);let resolve;const fallback=ui.w.fetch;ui.w.fetch=(path,options)=>path.includes('after=a-task')?new Promise(done=>resolve=done):fallback(path,options);ui.d.getElementById('tasks-next').click();assert.ok(resolve);ui.d.getElementById('logout').click();await login(ui);resolve({ok:true,status:200,json:async()=>({tasks:[{id:'private-stale-task'}],invalidConfigs:[],total:9,next:null})});await flush();assert.ok(!ui.d.getElementById('task-list').textContent.includes('private-stale-task'));assert.match(ui.d.getElementById('task-list').textContent,/a-task/);assert.equal(ui.d.getElementById('login-dialog').open,false);
 }finally{ui.dom.window.close();}
});
test('global pending configuration and uncertain delivery remain visible without local-control labels',async()=>{
 const ui=globalFixture({configurationPending:true,workerState:'UNKNOWN',ownerState:'STALE',operations:[{id:'uncertain',action:'STOP',status:'PENDING',deliveryStatus:'UNKNOWN',code:'OWNER_ACCEPTANCE_EVIDENCE_REQUIRED'}]});try{
  await login(ui);const detail=ui.d.getElementById('task-detail');assert.match(detail.textContent,/保留旧有效版本/);assert.match(detail.textContent,/停止所属节点/);assert.match(detail.textContent,/所属节点 Worker/);assert.match(detail.textContent,/自动跨节点迁移尚未提供/);assert.ok(detail.querySelectorAll('.history .badge').length>=2);assert.equal(ui.d.querySelector('[data-i18n=localControl]').textContent,'全局任务控制');
 }finally{ui.dom.window.close();}
});

test('controller-only entry skips controller pages and selects an execution Agent',async()=>{
 const ui=globalFixture(),base=ui.w.fetch;ui.browser.nodeRole='CONTROLLER';ui.w.fetch=async(path,options={})=>{
  if(path.startsWith('/api/nodes?')){ui.calls.push({path,...options});const data=path.includes('after=')?{nodes:[{id:'worker-b',role:'AGENT',state:'HEALTHY'}],next:null}:{nodes:[{id:'node-a',role:'CONTROLLER',state:'HEALTHY'}],next:'node-a'};return{ok:true,status:200,json:async()=>data};}return base(path,options);
 };try{await login(ui);assert.equal(ui.d.getElementById('task-owner').value,'worker-b');assert.deepEqual([...ui.d.querySelectorAll('#owner-options option')].map(node=>node.value),['worker-b']);assert.ok(ui.calls.some(call=>call.path.includes('after=node-a')));ui.d.getElementById('new-task').click();assert.equal(ui.d.getElementById('create-owner').value,'worker-b');}finally{ui.dom.window.close();}
});
test('controller-only entry with no Agent never defaults execution to itself',async()=>{
 const ui=globalFixture(),base=ui.w.fetch;ui.browser.nodeRole='CONTROLLER';ui.w.fetch=async(path,options={})=>path.startsWith('/api/nodes?')?{ok:true,status:200,json:async()=>({nodes:[{id:'node-a',role:'CONTROLLER',state:'HEALTHY'}],next:null})}:base(path,options);
 try{await login(ui);assert.equal(ui.d.getElementById('task-owner').value,'');assert.equal(ui.d.querySelectorAll('#owner-options option').length,0);ui.d.getElementById('new-task').click();assert.equal(ui.d.getElementById('create-owner').value,'');assert.equal(ui.d.getElementById('create-owner').required,true);}finally{ui.dom.window.close();}
});

test('node cards distinguish management, execution Agent and combined roles in both languages',async()=>{
 const ui=globalFixture(),base=ui.w.fetch;ui.browser.nodeRole='CONTROLLER';ui.w.fetch=async(path,options={})=>path.startsWith('/api/nodes?')?{ok:true,status:200,json:async()=>({mode:'SHARED_REGISTRY',clusterId:'migration',localNodeId:'node-a',nodes:[{id:'node-a',role:'CONTROLLER',state:'HEALTHY',tasks:[]},{id:'agent',role:'AGENT',state:'HEALTHY',tasks:[]},{id:'combined',role:'CONTROLLER_WORKER',state:'HEALTHY',tasks:[]}],next:null})}:base(path,options);
 try{await login(ui);ui.d.getElementById('nodes-nav').click();await flush();let content=ui.d.getElementById('nodes-list').textContent;assert.match(content,/管理入口/);assert.match(content,/执行 Agent/);assert.match(content,/控制器与 Worker/);ui.d.getElementById('language').click();content=ui.d.getElementById('nodes-list').textContent;assert.match(content,/Management entry/);assert.match(content,/Execution Agent/);assert.match(content,/Controller and Worker/);}finally{ui.dom.window.close();}
});

test('paused destinations show phase-specific recovery guidance in both languages without adding skip',async()=>{
  const task={id:'phase-review',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',status:{run_state:'RUNNING',lastSequence:8,subscriptions:[{id:'apply',state:'PAUSED',acknowledged:4,errorGeneration:2,errorCode:'SQL_23514',failurePhase:'TARGET_APPLY',failedSequence:5},{id:'activate',state:'PAUSED',acknowledged:0,errorGeneration:1,errorCode:'SQL_23514',failurePhase:'TARGET_ACTIVATE'},{id:'receipt',state:'PAUSED',acknowledged:6,errorGeneration:3,errorCode:'COMMITTED_SINK_CONTENT_MISMATCH',failurePhase:'RECONCILE',failedSequence:7}]},statusAvailable:true,operations:[]};
  const ui=setup([task]);try{
    await login(ui);let cards=[...ui.d.querySelectorAll('.subscription-card')];
    assert.match(cards[0].textContent,/应用目标事务/);assert.match(cards[0].textContent,/失败事务序号: 5/);assert.match(cards[0].textContent,/完整原事务/);
    assert.match(cards[1].textContent,/目标连接或元数据激活/);assert.doesNotMatch(cards[1].textContent,/失败事务序号/);assert.match(cards[2].textContent,/不要手工推进位点/);
    assert.equal(cards.flatMap(c=>[...c.querySelectorAll('button')]).length,3);
    ui.d.getElementById('language').click();cards=[...ui.d.querySelectorAll('.subscription-card')];assert.match(cards[0].textContent,/Destination transaction apply/);assert.match(cards[1].textContent,/metadata activation/);assert.match(cards[2].textContent,/Resume checks them first/);
  }finally{ui.dom.window.close();}
});

test('JetStream receipt loss gives original-stream recovery guidance in both languages',async()=>{
  const task={id:'jetstream-receipt',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',
    status:{run_state:'RUNNING',lastSequence:5,subscriptions:[{id:'jetstream',state:'PAUSED',acknowledged:4,
      errorGeneration:1,errorCode:'JETSTREAM_PRECEDING_RECEIPT_LOST',failurePhase:'TARGET_APPLY',failedSequence:5}]},
    statusAvailable:true,operations:[]};
  const ui=setup([task]);try{
    await login(ui);
    assert.match(ui.d.querySelector('.subscription-card').textContent,/核对原流存储和消费者位点/);
    ui.d.getElementById('language').click();
    assert.match(ui.d.querySelector('.subscription-card').textContent,/Verify the original stream storage and consumer positions/);
  }finally{ui.dom.window.close();}
});

test('missing or corrupt phase diagnostics remain unknown and render untrusted fields as text',async()=>{
  const task={id:'legacy-phase',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',status:{run_state:'RUNNING',lastSequence:1,subscriptions:[{id:'old',state:'PAUSED',acknowledged:0,errorGeneration:1,errorCode:'SQL_23514'},{id:'corrupt',state:'PAUSED',acknowledged:0,errorGeneration:2,errorCode:'SQL_23514',failurePhase:'<img src=x onerror=alert(1)>',failedSequence:'<script>bad()</script>',failureDiagnosticProblem:'untrusted value'}]},statusAvailable:true,operations:[]};
  const ui=setup([task]);try{
    await login(ui);const cards=[...ui.d.querySelectorAll('.subscription-card')];assert.match(cards[0].textContent,/未知（缺少可信阶段记录）/);assert.match(cards[0].textContent,/不会跳过数据/);assert.match(cards[1].textContent,/阶段记录无法验证/);assert.equal(cards[1].querySelectorAll('img,script').length,0);assert.doesNotMatch(cards[1].textContent,/失败事务序号/);
    ui.d.getElementById('language').click();assert.match(ui.d.querySelector('.subscription-card').textContent,/no trusted phase record/);
  }finally{ui.dom.window.close();}
});

test('initial preparation and snapshot faults have distinct guidance without an invented incremental sequence',async()=>{
  const task={id:'snapshot-phase',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',status:{run_state:'RUNNING',lastSequence:8,subscriptions:[{id:'ddl',state:'PAUSED',acknowledged:0,errorGeneration:1,errorCode:'SQL_42501',failurePhase:'TARGET_PREPARE'},{id:'copy',state:'PAUSED',acknowledged:0,errorGeneration:2,errorCode:'SQL_23514',failurePhase:'TARGET_SNAPSHOT'}]},statusAvailable:true,operations:[]};
  const ui=setup([task]);try{
    await login(ui);let cards=[...ui.d.querySelectorAll('.subscription-card')];assert.match(cards[0].textContent,/目标表结构准备/);assert.match(cards[0].textContent,/建表权限/);assert.match(cards[1].textContent,/全量快照投递/);assert.match(cards[1].textContent,/快照分块断点/);assert.doesNotMatch(cards[0].textContent+cards[1].textContent,/失败事务序号/);
    ui.d.getElementById('language').click();cards=[...ui.d.querySelectorAll('.subscription-card')];assert.match(cards[0].textContent,/Destination schema preparation/);assert.match(cards[1].textContent,/reconciles snapshot part checkpoints/);
  }finally{ui.dom.window.close();}
});

test('failure evidence creation uses the selected subscription generation and no raw values are loaded automatically',async()=>{
  const task={id:'review-job',revision:'review-revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',status:{run_state:'RUNNING',lastSequence:3,subscriptions:[{id:'pg',state:'PAUSED',acknowledged:1,errorGeneration:7,errorCode:'SQL_23514',failurePhase:'TARGET_APPLY'}]},operations:[]};
  const ui=setup([task],'ADMIN',{authenticated:false,recoveryReview:true});try{await login(ui);const button=[...ui.d.querySelectorAll('.subscription-card button')].find(b=>b.textContent==='保存事务审阅证据');assert.ok(button);button.click();await flush();const call=ui.calls.find(c=>c.path==='/api/tasks/review-job/actions');assert.deepEqual(JSON.parse(call.body),{action:'FAILURE_REVIEW',expectedRevision:'review-revision',errorCount:7,subscriptionId:'pg'});assert.equal(ui.calls.filter(c=>c.path.includes('/failure-evidence/')).length,0);}finally{ui.dom.window.close();}
});

test('evidence opens summary first,escapes raw events,pages with the retained hash and switches language',async()=>{
  const id='11111111-1111-1111-1111-111111111111',hash='a'.repeat(64),task={id:'review-job',revision:'revision',formatVersion:1,desired:'RUNNING',workerState:'RUNNING',status:{run_state:'RUNNING'},operations:[{id:'review_request',action:'FAILURE_REVIEW',status:'SUCCEEDED',failureEvidenceId:id,result:{id,hash}}]};
  const ui=setup([task],'ADMIN',{authenticated:false,recoveryReview:true});const original=ui.w.fetch;let rawCalls=0;ui.w.fetch=async(path,options={})=>{if(path.includes('/failure-evidence/')){ui.calls.push({path,...options});if(path.endsWith('/events')){rawCalls++;assert.equal(options.headers['X-CSRF-Token'],'test-csrf');const body=JSON.parse(options.body);return{ok:true,status:200,json:async()=>({id,hash,total:2,next:body.from===0?1:null,events:[{ordinal:body.from,event:{after:[{value:'<img src=x onerror=alert(1)>'}]}}]})};}return{ok:true,status:200,json:async()=>({id,hash,rawEvents:2,normalizedEvents:2})};}return original(path,options);};
  try{await login(ui);[...ui.d.querySelectorAll('.history button')].find(b=>b.textContent==='查看事务证据').click();await flush();let dialog=ui.d.querySelector('.failure-review-dialog');assert.ok(dialog);assert.equal(rawCalls,0);[...dialog.querySelectorAll('button')].find(b=>b.textContent==='显示原始事件').click();await flush();assert.equal(rawCalls,1);assert.match(dialog.textContent,/<img src=x onerror=alert\(1\)>/);assert.equal(dialog.querySelectorAll('img,script').length,0);[...dialog.querySelectorAll('button')].find(b=>b.textContent==='下一页事件').click();await flush();assert.equal(rawCalls,2);assert.equal(JSON.parse(ui.calls.filter(c=>c.path.endsWith('/events')).at(-1).body).from,1);ui.d.getElementById('language').click();assert.match(dialog.textContent,/Show raw events/);assert.match(dialog.textContent,/historical observation/);[...dialog.querySelectorAll('button')].find(b=>b.textContent==='Close review').click();assert.equal(ui.d.querySelector('.failure-review-dialog'),null);}finally{ui.dom.window.close();}
});

test('logout closes evidence and discards late raw responses',async()=>{
  const id='11111111-1111-1111-1111-111111111111',hash='a'.repeat(64),task={id:'review-job',revision:'revision',formatVersion:1,status:{},operations:[{id:'review_request',action:'FAILURE_REVIEW',status:'SUCCEEDED',failureEvidenceId:id}]};const browser={authenticated:false,recoveryReview:true},ui=setup([task],'ADMIN',browser);const original=ui.w.fetch;let release;
  ui.w.fetch=async(path,options={})=>{if(path.includes('/failure-evidence/')){if(path.endsWith('/events'))return new Promise(resolve=>{release=()=>resolve({ok:true,status:200,json:async()=>({id,hash,total:1,next:null,events:[{value:'late-private-value'}]})});});return{ok:true,status:200,json:async()=>({id,hash,rawEvents:1,normalizedEvents:null})};}return original(path,options);};
  try{await login(ui);[...ui.d.querySelectorAll('.history button')].find(b=>b.textContent==='查看事务证据').click();await flush();const dialog=ui.d.querySelector('.failure-review-dialog');[...dialog.querySelectorAll('button')].find(b=>b.textContent==='显示原始事件').click();await flush();assert.ok(release);ui.d.getElementById('logout').click();await flush();assert.equal(ui.d.querySelector('.failure-review-dialog'),null);release();await flush();assert.doesNotMatch(ui.d.body.textContent,/late-private-value/);}finally{ui.dom.window.close();}
});

test('retained historical columns render named typed images without conflating SQL NULL,JSON null and missing cells',async()=>{
  const id='11111111-1111-1111-1111-111111111111',hash='a'.repeat(64),task={id:'review-job',revision:'revision',formatVersion:1,status:{},operations:[{id:'review_request',action:'FAILURE_REVIEW',status:'SUCCEEDED',failureEvidenceId:id}]};const ui=setup([task],'ADMIN',{authenticated:false,recoveryReview:true});const original=ui.w.fetch;
  ui.w.fetch=async(path,options={})=>{if(path.includes('/failure-evidence/')){return{ok:true,status:200,json:async()=>path.endsWith('/events')?{id,hash,total:1,next:null,events:[{ordinal:0,table:'sales.items',columns:[{name:'email',type:'STRING',sourceType:'varchar(50)'},{name:'document',type:'JSON'},{name:'amount',type:'DECIMAL',precision:35,scale:15}],event:{eventId:'event-1',operation:'INSERT',before:null,after:[{present:true,value:null},{present:true,value:'null'},{present:false,value:null}]}}]}:{id,hash,rawEvents:1,normalizedEvents:null}};}return original(path,options);};
  try{await login(ui);[...ui.d.querySelectorAll('.history button')].find(b=>b.textContent==='查看事务证据').click();await flush();let dialog=ui.d.querySelector('.failure-review-dialog');[...dialog.querySelectorAll('button')].find(b=>b.textContent==='显示原始事件').click();await flush();const rows=[...dialog.querySelectorAll('table tr')];assert.match(dialog.textContent,/sales\.items/);assert.match(rows[1].textContent,/emailvarchar\(50\)不适用SQL NULL/);assert.match(rows[2].textContent,/documentJSON不适用null/);assert.match(rows[3].textContent,/amountDECIMAL\(35,15\)不适用未提供/);ui.d.getElementById('language').click();assert.match(dialog.querySelector('table').textContent,/Before image/);assert.match(dialog.querySelector('table').textContent,/Not provided/);}finally{ui.dom.window.close();}
});

test('checkpoint review binds historical commit observation to retained evidence and translates its limits',async()=>{
  const id='11111111-1111-1111-1111-111111111111',hash='a'.repeat(64),observation={evidenceId:id,evidenceHash:hash,observedAt:'2026-11-17T08:00:00Z',verdict:'COMMITTED_UNACKNOWLEDGED',targetFenceRequired:true,targetCheckpoint:{sequence:2}},task={id:'review-job',revision:'revision',formatVersion:1,status:{},operations:[{id:'review-request',action:'FAILURE_REVIEW',status:'SUCCEEDED',failureEvidenceId:id,result:{checkpointObservation:observation}}]};
  const ui=setup([task],'ADMIN',{authenticated:false,recoveryReview:true}),original=ui.w.fetch;
  ui.w.fetch=async(path,options={})=>path.includes('/failure-evidence/')?{ok:true,status:200,json:async()=>({id,hash,rawEvents:1})}:original(path,options);
  try{await login(ui);[...ui.d.querySelectorAll('.history button')].find(b=>b.textContent==='查看事务证据').click();await flush();const dialog=ui.d.querySelector('.failure-review-dialog');assert.match(dialog.querySelector('.failure-checkpoint').textContent,/目标已提交该事务/);assert.match(dialog.textContent,/不代表当前状态/);assert.match(dialog.textContent,/目标 epoch 落后/);assert.equal(dialog.querySelectorAll('.failure-checkpoint button').length,0);ui.d.getElementById('language').click();assert.match(dialog.textContent,/destination committed this transaction/);assert.match(dialog.textContent,/not current status/);assert.match(dialog.textContent,/epoch lags/);}finally{ui.dom.window.close();}
});

test('checkpoint review refuses mismatched evidence binding and handles older result fields',async()=>{
  const id='11111111-1111-1111-1111-111111111111',hash='a'.repeat(64),task={id:'review-job',revision:'revision',formatVersion:1,status:{},operations:[{id:'review-request',action:'FAILURE_REVIEW',status:'SUCCEEDED',failureEvidenceId:id,result:{checkpointObservation:{evidenceId:id,evidenceHash:'b'.repeat(64),verdict:'COMMITTED_UNACKNOWLEDGED'}}}]};
  const ui=setup([task],'ADMIN',{authenticated:false,recoveryReview:true}),original=ui.w.fetch;ui.w.fetch=async(path,options={})=>path.includes('/failure-evidence/')?{ok:true,status:200,json:async()=>({id,hash,rawEvents:1})}:original(path,options);
  try{await login(ui);const button=()=>[...ui.d.querySelectorAll('.history button')].find(b=>b.textContent==='查看事务证据');button().click();await flush();let section=ui.d.querySelector('.failure-checkpoint');assert.match(section.textContent,/证据内容无法验证/);assert.doesNotMatch(section.textContent,/目标已提交该事务/);[...ui.d.querySelectorAll('.failure-review-dialog button')].find(b=>b.textContent==='关闭审阅').click();task.operations[0].result={checkpointProblem:'<img src=x onerror=alert(1)>'};button().click();await flush();section=ui.d.querySelector('.failure-checkpoint');assert.match(section.textContent,/没有可用的断点核对结果/);assert.match(section.textContent,/<img/);assert.equal(section.querySelectorAll('img,script').length,0);}finally{ui.dom.window.close();}
});

test('commit confirmation requires a reason and review checkbox and sends evidence-bound action without resume',async()=>{
  const id='11111111-1111-1111-1111-111111111111',hash='a'.repeat(64),observation={evidenceId:id,evidenceHash:hash,verdict:'COMMITTED_UNACKNOWLEDGED',journalEpoch:4,errorGeneration:2,acknowledged:1,subscriptionId:'pg',targetFenceRequired:false},task={id:'review-job',revision:'paused-revision',formatVersion:1,desired:'PAUSED',status:{run_state:'PAUSED',epoch:4,subscriptions:[{id:'pg',state:'PAUSED',errorGeneration:2,acknowledged:1}]},operations:[{id:'review-request',action:'FAILURE_REVIEW',status:'SUCCEEDED',failureEvidenceId:id,result:{checkpointObservation:observation}}]};
  const ui=setup([task],'ADMIN',{authenticated:false,recoveryReview:true,recoveryCommit:true}),original=ui.w.fetch;ui.w.fetch=async(path,options={})=>path.includes('/failure-evidence/')?{ok:true,status:200,json:async()=>({id,hash,rawEvents:1})}:original(path,options);
  try{await login(ui);[...ui.d.querySelectorAll('.history button')].find(b=>b.textContent==='查看事务证据').click();await flush();const section=ui.d.querySelector('.failure-checkpoint'),button=[...section.querySelectorAll('button')].find(b=>b.textContent==='确认已提交事务');assert.ok(button.disabled);const reason=section.querySelector('textarea'),approval=section.querySelector('input[type=checkbox]');reason.value='Verified original transaction';reason.dispatchEvent(new ui.w.Event('input'));assert.ok(button.disabled);approval.checked=true;approval.dispatchEvent(new ui.w.Event('change'));assert.equal(button.disabled,false);button.click();await flush();const actions=ui.calls.filter(c=>c.path.endsWith('/actions'));assert.equal(actions.length,1);assert.deepEqual(JSON.parse(actions[0].body),{action:'CONFIRM_COMMIT',expectedRevision:'paused-revision',errorCount:2,subscriptionId:'pg',commit:{evidenceId:id,evidenceHash:hash,reason:'Verified original transaction'}});assert.equal(ui.d.querySelector('.failure-review-dialog'),null);}finally{ui.dom.window.close();}
});

test('running pipeline or stale checkpoint observation cannot expose a commit confirmation button',async()=>{
  for(const stale of [false,true]){
    const id='11111111-1111-1111-1111-111111111111',hash='a'.repeat(64),task={id:'review-job',revision:'revision',formatVersion:1,desired:stale?'PAUSED':'RUNNING',status:{run_state:stale?'PAUSED':'RUNNING',epoch:4,subscriptions:[{id:'pg',state:'PAUSED',errorGeneration:3,acknowledged:1}]},operations:[{id:'review-request',action:'FAILURE_REVIEW',status:'SUCCEEDED',failureEvidenceId:id,result:{checkpointObservation:{evidenceId:id,evidenceHash:hash,verdict:'COMMITTED_UNACKNOWLEDGED',journalEpoch:4,errorGeneration:2,acknowledged:1,subscriptionId:'pg'}}}]};
    const ui=setup([task],'ADMIN',{authenticated:false,recoveryReview:true,recoveryCommit:true}),original=ui.w.fetch;ui.w.fetch=async(path,options={})=>path.includes('/failure-evidence/')?{ok:true,status:200,json:async()=>({id,hash,rawEvents:1})}:original(path,options);
    try{await login(ui);[...ui.d.querySelectorAll('.history button')].find(b=>b.textContent==='查看事务证据').click();await flush();const section=ui.d.querySelector('.failure-checkpoint');assert.equal(section.querySelector('textarea'),null);assert.match(section.textContent,/先暂停整个任务/);}finally{ui.dom.window.close();}
  }
});

registerRecoveryTests({setup,flush,login});

registerGapVerificationTests({setup,flush,login});

test('Ratis node recovery downloads the selected node and previews only sanitized metadata',async()=>{
 const ui=setup([]),fallback=ui.w.fetch;
 const key='B'.repeat(43)+'=';
 const archive={nodeId:'node-b',clusterId:'test',encryptedProfile:'encrypted-fixture',formatVersion:1,type:'RIVOMESH_RATIS_NODE_RECOVERY'};
 let savedName,requests=[];
 ui.w.URL.createObjectURL=()=> 'blob:mock';
 ui.w.URL.revokeObjectURL=()=>{};
 ui.w.HTMLAnchorElement.prototype.click=function(){savedName=this.download;};
 ui.w.fetch=async(path,options={})=>{
  const reply=value=>({ok:true,status:200,json:async()=>value});
  if(path.startsWith('/api/nodes?'))return reply({controlBackend:'RATIS',ratisTaskCommands:true,mode:'CLUSTER',nodes:[
   {id:'node-b',state:'HEALTHY',tasks:[]},{id:'node-a',state:'STALE',tasks:[]}]});
  if(path.startsWith('/api/cluster/tasks?'))return reply({tasks:[
   {id:'orders',ownerNodeId:'node-a',ownerState:'STALE',revision:'task-revision'}]});
  if(path.startsWith('/api/nodes/recovery-backup')){
   requests.push(JSON.parse(options.body));
   return path.endsWith('/preview')?reply({nodeId:'node-b',clusterId:'test',volumeOwner:'<img src=x>',
    appliedIndex:'17',certificateFiles:3,workerSecretNames:['WORKER_PASSWORD']}):reply(archive);
  }
  return fallback(path,options);
 };
 await login(ui);
 const byId=id=>ui.d.getElementById(id);
 byId('nodes-nav').click();await flush();
 assert.equal(byId('node-recovery').classList.contains('hidden'),false);
 assert.deepEqual([...byId('node-recovery-live').children].map(row=>row.value),['node-b']);
 byId('node-recovery-id').value='node-b';byId('node-recovery-key').value=key;
 byId('node-recovery-export').click();await flush();
 assert.equal(savedName,'node-b.rivomesh-node-recovery.json');
 assert.deepEqual(requests[0],{nodeId:'node-b',backupKey:key});
 Object.defineProperty(byId('node-recovery-file'),'files',{value:[{size:180,text:async()=>JSON.stringify(archive)}]});
 byId('node-recovery-key').value=key;byId('node-recovery-preview').click();await flush();
 assert.deepEqual(requests[1],{bundle:archive,backupKey:key});
 assert.equal(byId('node-recovery-key').value,'');
 assert.match(byId('node-recovery-summary').textContent,/<img src=x>/);
 assert.equal(byId('node-recovery-summary').querySelector('img'),null);
 assert.equal(ui.d.body.textContent.includes(key),false);
 byId('cluster-task-refresh').click();await flush();
 [...byId('cluster-task-list').querySelectorAll('button')].find(button=>button.textContent==='查看恢复步骤').click();
 assert.match(byId('node-recovery-owner').textContent,/orders.*node-a/);
 assert.equal(byId('node-recovery').open,true);
 ui.w.close();
});

function featureRole(name,permission,resourceIds,members=[]){
 return {name,grants:[{permission,scope:'SELECTED',resourceIds}],members};
}

test('header reveals logout on hover and supports keyboard and touch dismissal',async()=>{
 const ui=setup();
 try{
  await login(ui);
  const menu=ui.d.getElementById('user-menu'),trigger=ui.d.getElementById('session-info'),actions=ui.d.getElementById('user-actions');
  assert.ok(menu.contains(trigger)&&actions.contains(ui.d.getElementById('logout')));
  assert.ok(actions.hidden);
  menu.dispatchEvent(new ui.w.PointerEvent('pointerenter',{pointerType:'mouse'}));
  assert.equal(actions.hidden,false);
  menu.dispatchEvent(new ui.w.PointerEvent('pointerleave',{pointerType:'mouse'}));
  assert.ok(actions.hidden);
  trigger.click();
  assert.equal(trigger.getAttribute('aria-expanded'),'true');
  trigger.dispatchEvent(new ui.w.KeyboardEvent('keydown',{key:'Escape',bubbles:true}));
  assert.ok(actions.hidden);
  assert.equal(ui.d.activeElement,trigger);
 }finally{ui.w.close();}
});

test('tenant directory handles zero, one and many memberships without fetching platform tasks',async()=>{
 const choices=[{id:'north',name:'North',revision:'n1'},{id:'south',name:'South',revision:'s1'}];
 for(const count of [0,1,2]){
  const ui=setup([],'MEMBER'),fallback=ui.w.fetch,requests=[];
  ui.w.fetch=async(path,options={})=>{
   if(path==='/api/session'){
    const reply=await fallback(path,options);
    return {...reply,json:async()=>({...await reply.json(),tenantChoices:choices.slice(0,count),permissions:[]})};
   }
   if(path.startsWith('/api/'))requests.push(path);
   if(path==='/api/tenants/north/tasks'){
    assert.equal(options.headers['X-Authorization-Revision'],'n1');
    return {ok:true,json:async()=>({tenantId:'north',revision:'n1',tasks:[{id:'north-order',desired:'RUNNING'}]})};
   }
   return fallback(path,options);
  };
  try{
   await login(ui);
   const el=id=>ui.d.getElementById(id);
   assert.equal(el('tenant-view').classList.contains('hidden'),false);
   assert.equal(el('tasks-view').classList.contains('hidden'),true);
   assert.equal(el('tenant-switcher').classList.contains('hidden'),count<2);
   if(count===1){
    assert.equal(ui.w.location.pathname,'/t/north/tasks');
    assert.equal(el('tenant-select').selectedOptions[0].text,'North');
    assert.equal(el('tenant-select').disabled,true);
    assert.match(el('tenant-tasks').textContent,/north-order/);
   }else assert.match(el('tenant-feedback').textContent,count?/选择租户/:/暂无可访问/);
   assert.deepEqual(requests.filter(path=>path!=='/api/setup'),count===1?['/api/tenants/north/tasks']:[]);
   el('language').click();
   assert.equal(el('tenant-refresh').textContent,'Refresh');
  }finally{ui.w.close();}
 }
});

test('tenant directory discards late responses and refuses mismatched task contexts',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 const el=id=>ui.d.getElementById(id);
 const choose=id=>{el('tenant-select').value=id;el('tenant-select').dispatchEvent(new ui.w.Event('change'));};
 let release,signal,mismatch=false;
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const reply=await fallback(path,options);
   return {...reply,json:async()=>({...await reply.json(),permissions:[],
    tenantChoices:['north','south'].map(id=>({id,name:id,revision:id+'-1'}))})};
  }
  if(path==='/api/tenants/north/tasks'){
   signal=options.signal;
   await new Promise(resolve=>release=resolve);
   return {ok:true,json:async()=>({tenantId:'north',revision:'north-1',tasks:[{id:'old-task'}]})};
  }
  if(path==='/api/tenants/south/tasks')
   return {ok:true,json:async()=>({tenantId:mismatch?'north':'south',revision:'south-1',tasks:[{id:'south-task',desired:'RUNNING'}]})};
  return fallback(path,options);
 };
 try{
  await login(ui);
  choose('north');await flush();
  choose('south');await flush();
  assert.equal(signal.aborted,true);
  release();await flush();
  assert.equal(ui.w.location.pathname,'/t/south/tasks');
  assert.match(el('tenant-tasks').textContent,/south-task/);
  assert.doesNotMatch(el('tenant-tasks').textContent,/old-task/);
  mismatch=true;el('tenant-refresh').click();await flush();
  assert.equal(el('tenant-tasks').textContent,'');
 }finally{ui.w.close();}
});

test('tenant directory keeps tab URLs distinct, guards drafts and clears a revoked selection',async()=>{
 const theme=await readFile(new URL('theme.js',root),'utf8');
 const tabs=['north','south'].map(id=>{
  const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
  ui.w.matchMedia=()=>({matches:false,addEventListener(){}});
  ui.w.eval(theme);
  ui.w.history.replaceState(null,'','/t/'+id+'/tasks');
  ui.choices=['north','south'].map(id=>({id,name:id,revision:'r-'+id}));
  ui.w.fetch=async(path,options={})=>{
   if(path==='/api/session'){
    const reply=await fallback(path,options);
    return {...reply,json:async()=>({...await reply.json(),permissions:[],tenantChoices:ui.choices,managedTenants:ui.choices})};
   }
   const match=/^\/api\/tenants\/(north|south)\/(tasks|settings)$/.exec(path);
   if(!match)return fallback(path,options);
   const tenantId=match[1];
   if(match[2]==='settings')return {ok:true,json:async()=>({revision:'directory',tenantRoles:[],assignablePermissions:[],
    tenant:{name:tenantId,status:'ACTIVE',loginMethods:['TOKEN'],members:{owner:['TENANT_ADMIN']}}})};
   assert.equal(options.headers['X-Authorization-Revision'],'r-'+tenantId);
   return {ok:true,json:async()=>({tenantId,revision:'r-'+tenantId,tasks:[{id:tenantId+'-task',desired:'RUNNING'}]})};
  };
  return ui;
 });
 try{
  await Promise.all(tabs.map(login));
  const [north,south]=tabs,el=id=>north.d.getElementById(id);
  assert.match(el('tenant-tasks').textContent,/north-task/);
  assert.match(south.d.getElementById('tenant-tasks').textContent,/south-task/);
  el('tenant-settings-nav').click();await flush();
  el('policy-name').value='Draft';
  const change=async accept=>{
   north.w.confirm=()=>accept;
   el('tenant-select').value='south';el('tenant-select').dispatchEvent(new north.w.Event('change'));await flush();
  };
  await change(false);
  assert.equal(el('policy-name').value,'Draft');
  assert.equal(north.w.location.pathname,'/t/north/tasks');
  assert.equal(el('tenant-select').value,'north');
  await change(true);
  assert.equal(el('tenant-settings-view').classList.contains('hidden'),true);
  assert.equal(el('policy-name'),null);
  assert.match(el('tenant-tasks').textContent,/south-task/);
  for(const [language,label] of [['zh','租户'],['en','Tenant']]){
   if(language==='en')el('language').click();
   assert.equal(el('tenant-switcher').querySelector('span').textContent,label);
   for(const [mode,target] of [['light','north'],['dark','south']]){
    if(north.d.documentElement.dataset.theme!==mode)el('theme-toggle').click();
    assert.equal(north.d.documentElement.dataset.theme,mode);
    el('tenant-select').value=target;
    el('tenant-select').dispatchEvent(new north.w.Event('change'));await flush();
    assert.equal(north.w.location.pathname,'/t/'+target+'/tasks');
    assert.equal(el('tenant-heading').textContent,target);
    assert.match(el('tenant-tasks').textContent,new RegExp(target+'-task'));
   }
  }
  north.w.history.pushState(null,'','/t/north/tasks');
  north.w.dispatchEvent(new north.w.PopStateEvent('popstate'));await flush();
  for (const [direction,target] of [['back','south'],['forward','north'],['back','south']]) {
   const moved=new Promise(resolve=>north.w.addEventListener('popstate',resolve,{once:true}));
   north.w.history[direction]();
   await moved;await flush();
   assert.equal(el('tenant-select').value,target);
   assert.match(el('tenant-tasks').textContent,new RegExp(target+'-task'));
  }
  north.choices=north.choices.slice(0,1);
  Object.defineProperty(north.d,"hidden",{value:false,configurable:true});
  north.d.dispatchEvent(new north.w.Event('visibilitychange'));await flush();
  assert.equal(el('tenant-tasks').textContent,'');
  assert.equal(el('tenant-settings-nav').classList.contains('hidden'),true);
  assert.match(south.d.getElementById('tenant-tasks').textContent,/south-task/);
 }finally{for(const tab of tabs)tab.w.close();}
});

test('tenant administrators execute native SQL through owned connections without platform permissions',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 const reply=data=>({ok:true,status:200,json:async()=>data});
 const sent=[];
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   if(!response.ok)return response;
   return reply({...await response.json(),permissions:[],tenantChoices:[
    {id:'north',name:'North',revision:'north-rev',queryAvailable:true,tenantAdministrator:true}]});
  }
  if(!path.startsWith('/api/tenants/'))return fallback(path,options);
  assert.equal(options.headers['X-Authorization-Revision'],'north-rev');
  if(path.endsWith('/tasks'))return reply({tenantId:'north',revision:'north-rev',tasks:[]});
  if(path.includes('/v1/connections?'))return reply({connections:[
   {id:'orders',name:'Orders',product:'MYSQL',nativeSql:true,sqlEstimate:true,revision:'r1',roles:{SOURCE:{}}}]});
  if(path.includes('/sql-databases?'))return reply({databases:['sales'],currentDatabase:'sales'});
  if(path.includes('/sql-catalog?'))return reply({kind:'SCHEMA',items:[]});
  if(path.includes('/sql/history?'))return reply({entries:[]});
  if(path.endsWith('/sql')){
   sent.push([path,JSON.parse(options.body).estimate || JSON.parse(options.body).sql]);
   return reply({elapsedMillis:1,results:[{columns:['id'],rows:[[1]]}]});
  }
  throw new Error(path);
 };
 try{
  ui.w.eval(sqlWorkspaceScript);await login(ui);
  el('tenant-select').value='north';el('tenant-select').dispatchEvent(new ui.w.Event('change'));await flush();
  el('query-workspace-nav').click();await flush();
  assert.match(el('sql-connection').textContent,/Orders/);
  el('sql-input').value='SELECT * FROM orders';
  el('sql-input').dispatchEvent(new ui.w.Event('input'));el('sql-execute').click();await flush();
  assert.deepEqual(sent,[['/api/tenants/north/v1/connections/orders/sql','SELECT * FROM orders']]);
  assert.equal(el('sql-estimate').hidden,false);
  el('sql-input').value='SELECT id FROM sales.orders';
  el('sql-estimate').click();await flush();
  assert.deepEqual(sent.at(-1),['/api/tenants/north/v1/connections/orders/sql',true]);
  el('sql-input').value='DELETE FROM sales.orders';
  el('sql-estimate').click();await flush();
  assert.equal(sent.length,2);
 }finally{ui.w.close();}
});

test('tenant directory clears SQL drafts, catalog, results and history when switching tenants',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 const reply=data=>({ok:true,status:200,json:async()=>data});
 const choices=['north','south'].map(id=>({id,name:id,revision:id+'-rev',queryAvailable:true,workspaceWritesAvailable:id==="north"}));
 const requests=[];
 let holdNorth=false,releaseNorth,holdCatalog=false,releaseCatalog;
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   if(!response.ok)return response;
   return reply({...await response.json(),permissions:[],tenantChoices:choices});
  }
  if(!path.startsWith('/api/tenants/'))return fallback(path,options);
  const tenantId=path.split('/')[3],revision=tenantId+'-rev';
  assert.equal(options.headers['X-Authorization-Revision'],revision);
  requests.push(path);
  if(path.endsWith('/tasks'))return reply({tenantId,revision,tasks:[]});
  if(path.includes('/workspace-write-connections?'))return reply({connections:path.includes('archive=')?[]:
   [{id:'reports',name:'Reports',revision,product:'OPENGAUSS',actions:['WORKSPACE_WRITE_SUBMIT'],workspaceWrites:true}]});
  if(path.includes('/write-intents?'))return reply({intents:[]});
  if(path.includes('/query-connections?'))return reply({unavailable:tenantId==='north'?[{name:'north extra',product:'MYSQL',reason:'PROFILE'}]:[],connections:[{id:'reports',name:tenantId+' database',revision,product:'OPENGAUSS'}]});
  if(path.includes('/query-profile?'))return reply({profile:{state:'ACTIVE',tableCount:0,usesConnectionCredential:true,
   executor:'local',connectionRevision:revision,profileRevision:revision}});
  if(path.includes('/query-catalog?')&&holdCatalog&&tenantId==='south')
   await new Promise(resolve=>{releaseCatalog=resolve;});
  if(path.includes('/query-catalog?'))return reply({database:'postgres',relations:[{schema:tenantId+'_schema',name:tenantId+'_table',columns:[]}]});
  if(path.includes('/query/history?'))return reply({entries:[]});
  if(path.endsWith('/query')&&tenantId==='north'&&holdNorth)
   await new Promise(resolve=>{releaseNorth=resolve;});
  if(path.endsWith('/query/preview')||path.includes('/query/submit?'))return reply(JSON.parse(options.body));
  if(path.endsWith('/query'))return reply({columns:[{name:'id'}],rows:[[tenantId+' result']],
   ...(tenantId==='north'?{references:{result:'north-ref',rows:['row']},origin:{database:'postgres',columns:[{writable:true}]}}:{})});
  throw new Error(path);
 };
 try{
  ui.w.eval(await readFile(new URL('workspace-writes.js',root),'utf8'));
  ui.w.eval(sqlWorkspaceScript);
  await login(ui);
  const select=async id=>{
   el('tenant-select').value=id;el('tenant-select').dispatchEvent(new ui.w.Event('change'));await flush();
   assert.equal(el('query-workspace-nav').classList.contains('hidden'),false);
   el('query-workspace-nav').click();await flush();
  };
  await select('north');
  assert.equal(el('sql-estimate').hidden,true);
  assert.equal(el('sql-workspace-changes').hidden,false);
  el('sql-workspace-changes').click();await flush();
  assert.ok(requests.some(path=>path.startsWith('/api/tenants/north/v1/connections/reports/write-intents?')));
  ui.w.RivomeshWorkspaceWrites.close();
  assert.match(el('sql-unavailable').textContent,/north extra.*只读/);
  assert.doesNotMatch(el('sql-connection').textContent,/north extra/);
  assert.match(el('sql-object-tree').textContent,/north_schema/);
  el('sql-input').value='SELECT id FROM north_schema.north_table';
  el('sql-input').dispatchEvent(new ui.w.Event('input'));
  el('sql-parameters').value='[]';
  el('sql-execute').click();await flush();
  assert.match(el('sql-results').textContent,/north result/);
  let editor;
  ui.w.RivomeshDraftDialog=(_result,options)=>{editor=options;return {open:false};};
  const buttons=[...el('sql-results').querySelectorAll('.sql-draft-toolbar button')];
  assert.deepEqual(buttons.map(b=>b.textContent),['新增行','编辑数据','选择行删除']);
  buttons[0].click();await flush();
  assert.equal(editor.initialAction,'INSERT');
  buttons[2].click();await flush();
  assert.equal(editor.initialAction,'DELETE');
  el('sql-results').querySelector('tbody td').dispatchEvent(new ui.w.Event('dblclick'));
  await flush();
  const plan=await editor.preview({result:'north-ref',changes:[]});
  assert.equal(plan.role,'QUERY');
  assert.equal(plan.database,'postgres');
  assert.equal(requests.at(-1),'/api/tenants/north/connections/reports/query/preview');
  await editor.submit({planId:'north-plan'},'request');
  assert.equal(requests.at(-1),'/api/tenants/north/connections/reports/query/submit?role=QUERY&revision=north-rev&database=postgres');
  el('sql-history').open=true;await flush();
  assert.ok(requests.some(path=>path.startsWith('/api/tenants/north/connections/reports/query/history?')));
  holdNorth=true;
  el('sql-execute').click();await flush();
  assert.equal(typeof releaseNorth,'function');
  ui.w.confirm=()=>true;
  await select('south');
  assert.equal(editor.signal.aborted,true);
  assert.equal(el('sql-workspace-changes').hidden,true);
  assert.ok(!requests.some(path=>path.startsWith('/api/tenants/south/workspace-write-connections')));
  assert.equal(el('sql-input').value,'');
  assert.doesNotMatch(el('sql-results').textContent,/north/);
  assert.doesNotMatch(el('sql-object-tree').textContent,/north/);
  assert.equal(el('sql-unavailable').hidden,true);
  assert.doesNotMatch(el('sql-unavailable').textContent,/north/);
  assert.match(el('sql-object-tree').textContent,/south_schema/);
  assert.match(el('sql-connection').textContent,/south database/);
  assert.ok(requests.some(path=>path.startsWith('/api/tenants/south/connections/reports/query/history?')));
  el('sql-input').value='SELECT id FROM south_schema.south_table';
  el('sql-input').dispatchEvent(new ui.w.Event('input'));
  el('sql-parameters').value='[]';
  el('sql-execute').click();await flush();
  assert.match(el('sql-results').textContent,/south result/);
  releaseNorth();await flush();
  assert.match(el('sql-results').textContent,/south result/);
  holdCatalog=true;
  el('sql-reload').click();await flush();
  assert.equal(typeof releaseCatalog,'function');
  await select('north');
  releaseCatalog();await flush();
  assert.match(el('sql-unavailable').textContent,/north extra.*只读/);
  assert.doesNotMatch(el('sql-connection').textContent,/north extra/);
  assert.match(el('sql-object-tree').textContent,/north_schema/);
  assert.doesNotMatch(el('sql-object-tree').textContent,/south_schema/);
  assert.doesNotMatch(el('sql-results').textContent,/north/);
  assert.equal(el('sql-execute').disabled,false);
  releaseCatalog=null;
  await select('south');
  assert.equal(typeof releaseCatalog,'function');
  choices.pop();
  Object.defineProperty(ui.d,'hidden',{value:false,configurable:true});
  ui.d.dispatchEvent(new ui.w.Event('visibilitychange'));await flush();
  releaseCatalog();await flush();
  assert.ok(el('query-workspace-nav').classList.contains('hidden'));
  assert.doesNotMatch(el('sql-object-tree').textContent,/south_schema/);
 }finally{ui.w.close();}
});

test('tenant directory creates with a pinned CA only through the active tenant',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 const tenantId='north',revision='north-grant';
 const reply=data=>({ok:true,status:200,json:async()=>data});
 let saved;
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   if(!response.ok)return response;
   return reply({...await response.json(),permissions:[],connectionStatusAvailable:true,managedCaParameters:{POSTGRESQL:'sslrootcert'},
    tenantChoices:[{id:tenantId,name:'North',revision,fileRoles:['FILE_USER'],connectionCreateAvailable:true}]});
  }
  if(!path.startsWith('/api/tenants/north/'))return fallback(path,options);
  assert.equal(options.headers['X-Authorization-Revision'],revision);
  if(path.endsWith('/tasks'))return reply({tenantId,revision,tasks:[]});
  if(path.endsWith('/connection-products'))return reply([{id:'POSTGRESQL',roles:[{role:'SINK'}]}]);
  if(path.endsWith('/managed-files'))return reply({files:[{id:'cert',kind:'CA',name:'north.crt',version:2}]});
  if(path.endsWith('/managed-files/cert/versions'))return reply([{version:2}]);
  if(path.endsWith('/connections')&&options.method==='POST'){
   assert.ok(options.headers['X-Request-ID']);
   saved=JSON.parse(options.body);return reply({id:saved.id});
  }
  return reply({tenantId,revision,connections:[]});
 };
 try{
  await login(ui);
  el('connections-nav').click();await flush();
  assert.equal(el('connection-create').classList.contains('hidden'),false);
  el('connection-create').click();await flush();
  const form=el('connection-delegated-form');
  form.elements.businessSchema.value='sales';
  form.elements.endpoint.value='jdbc:postgresql://db.example:5432/orders';
  assert.ok(form.contains(el('connection-ca-select')));
  el('connection-ca-select').click();await flush();
  assert.equal(el('connection-ca-new').hidden,true);
  el('connection-ca-insert').click();
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.deepEqual(saved.roles,{SINK:{businessSchema:'sales'}});
  assert.equal(saved.endpoint,'jdbc:postgresql://db.example:5432/orders?sslrootcert=rivomesh://files/cert@2');
  const dialog=form.closest('dialog');
  assert.equal(dialog.open,false);
  dialog.dispatchEvent(new ui.w.Event('close'));
  assert.ok(el('connection-form').contains(el('connection-ca-tools')));
 }finally{ui.w.close();}
});

test('tenant directory scopes connection cards and clears credentials before changing tenants',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,requests=[];
 const el=id=>ui.d.getElementById(id);
 const choices=['north','south'].map(id=>({id,name:id,revision:id+'-grant'}));
 const reply=data=>({ok:true,status:200,json:async()=>data});
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   if(!response.ok)return response;
   return reply({...await response.json(),permissions:[],connectionStatusAvailable:true,tenantChoices:choices});
  }
  if(path.startsWith('/api/tenants/')){
   const tenantId=path.split('/')[3],revision=tenantId+'-grant';
   assert.equal(options.headers['X-Authorization-Revision'],revision);
   if(path.endsWith('/tasks'))return reply({tenantId,revision,tasks:[]});
   requests.push(path);
   if(options.method==='PUT')return reply({id:'reporting'});
   return reply({tenantId,revision,connections:[{id:'reporting',name:tenantId+' database',product:'POSTGRESQL',
    roles:['SINK'],status:'UNTESTED',credentialRevision:'db-r1'}]});
  }
  return fallback(path,options);
 };
 try{
  await login(ui);
  const change=async id=>{
   el('tenant-select').value=id;el('tenant-select').dispatchEvent(new ui.w.Event('change'));await flush();
  };
  const edit=async()=>{
   el('connections-nav').click();await flush();
   ui.d.querySelector('[data-connection-action=rotate-credential]').click();
   return el('connection-rotation-form').querySelector('input');
  };
  await change('north');
  const secret=await edit();secret.value='draft-only';
  ui.w.confirm=()=>true;await change('south');
  assert.equal(secret.value,'');
  assert.equal(el('connection-rotation-form'),null);
  assert.doesNotMatch(el('connection-list').textContent,/north database/);
  const next=await edit();next.value='fixture-only';
  next.form.dispatchEvent(new ui.w.Event('submit',{cancelable:true,bubbles:true}));await flush();
  assert.deepEqual(requests.map(path=>path.split('?')[0]),['/api/tenants/north/connections','/api/tenants/south/connections',
   '/api/tenants/south/connections/reporting/credentials','/api/tenants/south/connections']);
 }finally{ui.w.close();}
});

test('tenant directory keeps file downloads, use and version management separate',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 const uploads=[];
 const choices=['USER','DOWNLOADER','MANAGER'].map(role=>({id:role.toLowerCase(),name:role,
  revision:role,fileRoles:['FILE_'+role]}));
 const reply=data=>({ok:true,status:200,json:async()=>data});
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   if(!response.ok)return response;
   return reply({...await response.json(),permissions:[],tenantChoices:choices});
  }
  if(!path.startsWith('/api/tenants/'))return fallback(path,options);
  const tenantId=path.split('/')[3],revision=tenantId.toUpperCase();
  assert.equal(options.headers['X-Authorization-Revision'],revision);
  if(path.endsWith('/tasks'))return reply({tenantId,revision,tasks:[]});
  if(path.endsWith('/managed-files')&&options.method==='POST'){
   uploads.push({path,request:options.headers['X-Request-ID'],name:JSON.parse(options.body).name});
   if(uploads.length===1)throw new Error('lost reply');
   return reply({id:'new-file'});
  }
  if(path.endsWith('/managed-files'))return reply({files:[{id:'file',kind:'CA',name:tenantId+'.crt',version:1}]});
  assert.equal(path,'/api/tenants/'+tenantId+'/managed-files/file/versions');
  return reply([{version:1,size:100}]);
 };
 try{
  await login(ui);
  for(const {id} of choices){
   el('tenant-select').value=id;
   el('tenant-select').dispatchEvent(new ui.w.Event('change'));await flush();
   el('managed-files-nav').click();await flush();
   assert.equal(el('managed-file-upload').classList.contains('hidden'),id!=='manager');
   const list=el('managed-files-list'),details=list.querySelector('details');
   assert.match(list.textContent,new RegExp(id+'[.]crt'));
   details.open=true;await details.ontoggle();
   assert.equal(!!details.querySelector('button'),id==='downloader');
   assert.equal(!!list.querySelector('input[type=file]'),id==='manager');
   assert.equal(list.querySelectorAll('details').length,1);
  }
  const form=el('managed-file-upload');
  Object.defineProperty(form.elements.file,'files',{value:[{name:'new.csv',size:4,
   arrayBuffer:async()=>new Uint8Array([97,44,98,10]).buffer}]});
  form.elements.kind.value='CSV';
  for(let i=0;i<2;i++){
   form.dispatchEvent(new ui.w.Event('submit',{cancelable:true}));await flush();
  }
  assert.equal(uploads.length,2);
  assert.equal(uploads[0].path,'/api/tenants/manager/managed-files');
  assert.match(uploads[0].request,/^ui_[a-f0-9]{32}$/);
  assert.equal(uploads[0].name,'new.csv');
  assert.deepEqual(uploads[1],uploads[0]);
 }finally{ui.w.close();}
});

test('tenant directory keeps platform tabs stable while the account request is pending',async()=>{
 const ui=setup(),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 let complete;
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?{ok:true,json:async()=>({...await response.json(),managedNavigation:true,platformOnly:true,platformTenants:[{id:'default',name:'Default'}],
    permissions:['ACCOUNT_ADMIN','ACCOUNT_MEMBERSHIP_MANAGE']})}:response;
  }
  if(path==='/api/accounts')return new Promise(resolve=>{complete=()=>resolve({ok:true,json:async()=>({
   mode:'MANAGED',revision:'r1',roles:{},tenants:{},users:[]})});});
  return fallback(path,options);
 };
 try{
  assert.ok(ui.d.body.classList.contains('session-pending'));
  await login(ui);
  assert.ok(!ui.d.body.classList.contains('session-pending'));
  assert.ok(el('tasks-nav').classList.contains('hidden'));
  assert.ok(!el('accounts-nav').classList.contains('hidden'));
  assert.ok(el('tenant-switcher').nextElementSibling.matches('.sidebar-foot'));
  assert.ok(el('tenant-switcher').closest('.sidebar'));
  assert.ok(el('inbox-toggle').closest('.workspace-header .header-actions'));
  assert.equal(el('tenant-select').options[1].text,'默认租户');
  assert.deepEqual(Array.from(el('tenant-select').options,o=>o.value),['','default']);
  assert.equal(el('tenant-select').disabled,false);
  assert.equal(el('tenant-select').value,'');
  for(const section of ['users','tenants','roles'])assert.equal(el('account-section-'+section).hidden,false);
  assert.match(el('accounts-mode').textContent,/正在加载/);
  assert.ok(el('account-directory').classList.contains('hidden'));
  el('account-section-roles').click();
  complete();await flush();
  assert.equal(el('account-section-roles').getAttribute('aria-pressed'),'true');
  assert.ok(!el('feature-roles').classList.contains('hidden'));
  assert.equal(el('accounts-view').getAttribute('aria-busy'),'false');
 }finally{ui.w.close();}
});

test('tenant directory opens platform administration without requesting business catalogs',async()=>{
 const ui=setup(),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 ui.w.eval(await readFile(new URL('connection-metrics.js',root),'utf8'));
 ui.w.eval(await readFile(new URL('workspace-metrics.js',root),'utf8'));
 const requested=[];
 ui.w.TextDecoderStream=TextDecoderStream;
 Object.defineProperty(ui.d,'hidden',{value:false});
 let stream;
 const reply=data=>({ok:true,status:200,json:async()=>data});
 ui.w.fetch=async(path,options)=>{
  requested.push(path);
  if(path==='/api/realtime')return new Response(new ReadableStream({start(controller){stream=controller;}}),
   {headers:{'Content-Type':'text/event-stream'}});
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),managedNavigation:true,platformOnly:true,realtime:true,webSocket:false,
    permissions:['ACCOUNT_ADMIN','ACCOUNT_MEMBERSHIP_MANAGE','SESSION_POLICY_MANAGE','SESSION_REVOKE_ALL','AUDIT_READ','NODE_READ','CONNECTORS_READ','GUIDE_READ']}):response;
  }
  if(path.startsWith('/api/nodes?'))return reply({mode:'STANDALONE',localNodeId:'here',
   nodes:[{id:'here',role:'CONTROLLER_WORKER',state:'HEALTHY',taskCount:7,runningWorkers:3}]});
  if(path==='/api/accounts')return reply({mode:'MANAGED',authority:'SHARED',revision:'r1',roles:{},tenantsWithTasks:['north','south'],drainingTenants:['north'],tenants:{
     north:{name:'North',status:'SUSPENDED',members:{}},south:{name:'South',status:'SUSPENDED',members:{}}},
    tenantRoles:['TENANT_ADMIN'],tenantPermissions:[],users:[]});
  return fallback(path,options);
 };
 try{
  await login(ui);
  stream.enqueue(new TextEncoder().encode('data: '+JSON.stringify({ready:true,offline:['worker-a'],faults:['hidden-task']})+'\n\n'));
  await flush();
  el('inbox-toggle').click();
  assert.match(el('inbox-items').textContent,/worker-a/);
  assert.doesNotMatch(el('inbox-items').textContent,/hidden-task/);
  assert.equal(el('inbox-items').querySelector('button'),null);
  assert.equal(el('accounts-view').classList.contains('hidden'),false);
  assert.equal(el('tenant-directory').classList.contains('hidden'),false);
  const rows=el('tenant-directory').querySelectorAll('.account-navigation');
  assert.match(rows[0].textContent,/正在停止任务|stopping tasks/i);
  assert.match(rows[1].textContent,/已停用|Suspended|Stopped/i);
  rows[0].querySelector('button').click();
  assert.equal(el('tenant-directory').querySelector('form select').disabled,true);
  assert.match(el('tenant-directory').textContent,/等待执行节点|Waiting for workers/);
  assert.equal(el('audit-nav').classList.contains('hidden'),false);
  for(const id of ['tasks','connections','managed-files','query-workspace'])
   assert.equal(el(id+'-nav').classList.contains('hidden'),true,id);
  assert.deepEqual(requested.filter(path=>/^\/api\/(?:v1\/)?(?:tasks|connections|audit|managed-files|nodes|query-connections)/.test(path)),[]);
  for(const id of ['nodes','adapters','operations'])assert.ok(!el(id+'-nav').classList.contains('hidden'),id);
  el('nodes-nav').click();await flush();
  const card=el('nodes-list');
  assert.match(card.textContent,/下载节点概况/);
  assert.match(card.textContent,/7/);
  assert.ok(card.querySelector('[data-settings-node=here]'));
  assert.ok(card.querySelector('[data-workspace-metrics=node]'));
  assert.ok(card.querySelector('[data-node-focus="here/diagnostics"]'));
  let snapshot,filename;
  ui.w.URL.createObjectURL=blob=>{snapshot=blob;return 'blob:node';};
  ui.w.URL.revokeObjectURL=()=>{};
  ui.w.HTMLAnchorElement.prototype.click=function(){filename=this.download;};
  card.querySelector('button').click();
  assert.equal(filename,'node-here.json');
  const report=JSON.parse(await new Promise(resolve=>{
   const reader=new ui.w.FileReader();reader.onload=()=>resolve(reader.result);reader.readAsText(snapshot);
  }));
  assert.equal(report.node.runningWorkers,3);
  assert.ok(!('tasks' in report.node));
  el('adapters-nav').click();await flush();
  assert.ok(requested.includes('/api/capabilities'));
 }finally{stream?.close();ui.w.close();}
});

test('tenant directory sends only explicit roles and login methods with the displayed revision',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 const accounts={mode:'MANAGED',authority:'LOCAL',formatVersion:3,tenantFilePermissions:['FILE_USER'],revision:'r1',roles:{},tenants:{},tenantRoles:['TENANT_ADMIN','TENANT_VIEWER'],tenantPermissions:['WORKSPACE_READ','TASK_READ','WORKSPACE_WRITE_SUBMIT','WORKSPACE_WRITE_APPROVE',
   'CONNECTION_CONFIGURE','CONNECTION_CONTROL','CONNECTION_TEST','CONNECTION_ARCHIVE','CONNECTION_CREDENTIAL_ROTATE'],
  tenantResources:{finance:{CONNECTION:['db1','db2'],TASK:['task1']},other:{CONNECTION:['outside']}},
  users:[{id:'alice',displayName:'Alice Wang',role:'MEMBER',enabled:true,taskIds:null}]};
 const reply=data=>({ok:true,status:200,json:async()=>data});
 let posted;
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/accounts')return reply(accounts);
  if(path==='/api/platform/tenants/finance'&&options.method==='PUT'){
   posted=JSON.parse(options.body);accounts.tenants.finance=posted;
   return reply({...accounts,revision:'r2'});
  }
  return fallback(path,options);
 };
 try{
  await openAccounts(ui);
  const root=ui.d.getElementById('tenant-directory');
  ui.d.getElementById('account-section-tenants').click();
  assert.match(root.textContent,/创建租户不会自动迁移业务资源/);
  root.querySelector('button').click();
  root.querySelector('#tenant-id').value='finance';
  root.querySelector('#tenant-name').value='Finance';
  root.querySelector('input[value=TOKEN]').checked=true;
  const pickRole=id=>root.querySelector('.account-toolbar [data-picker-value="'+id+'"]').click();
  assert.ok(root.querySelector('.account-toolbar [data-picker-value=FILE_USER]'));
  ui.w.confirm=message=>{assert.match(message,/SQL/);return true;};
  pickRole('TENANT_ADMIN');
  root.querySelector('.account-toolbar > button').click();
  root.querySelector('button[type=submit]').click();await flush();
  assert.deepEqual(posted,{confirmed:true,expectedRevision:'r1',name:'Finance',status:'ACTIVE',loginMethods:['TOKEN'],members:{alice:['TENANT_ADMIN']}});
  assert.match(root.textContent,/Finance/);
  root.querySelector('.account-navigation button').click();
  const key=root.querySelector('#tenant-role-id');
  key.value='reports';
  root.querySelector('button[type=submit]').click();
  assert.equal(ui.d.activeElement,key);
  assert.match(root.querySelector('[role=alert]').textContent,/先添加/);
  key.nextElementSibling.click();
  root.querySelector('button[type=submit]').click();
  assert.match(root.querySelector('[role=alert]').textContent,/至少选择/);
  root.querySelector('input[value=WORKSPACE_READ]').click();
  pickRole('reports');
  root.querySelector('.account-toolbar > button').click();
  root.querySelector('button[type=submit]').click();await flush();
  assert.deepEqual(posted.customRoles,{reports:['WORKSPACE_READ']});
  assert.deepEqual(posted.members.alice,['TENANT_ADMIN','reports']);
  root.querySelector('.account-navigation button').click();
  assert.equal(root.querySelector('.tenant-member strong').firstChild.textContent,'Alice Wang');
  assert.equal(root.querySelector('.tenant-member small').textContent,'alice');
  const row=root.querySelector('.tenant-resources'),select=row.querySelector('select'),grant=row.querySelector(':scope > button');
  assert.equal(row.querySelectorAll('option[value^=CONNECTION_]').length,1);
  const choices=()=>Array.from(row.querySelectorAll('[data-picker-value]'),item=>item.value);
  assert.deepEqual(choices(),['db1','db2']);
  row.querySelector('[value=db1]').click();
  select.value='TASK_READ';select.dispatchEvent(new ui.w.Event('change'));
  assert.deepEqual(choices(),['task1']);assert.ok(grant.disabled);
  select.value='WORKSPACE_READ';select.dispatchEvent(new ui.w.Event('change'));
  for(const id of choices())row.querySelector('[value='+id+']').click();
  grant.click();
  root.querySelector('button[type=submit]').click();await flush();
  assert.deepEqual(posted.selectedGrants,{alice:[{permission:'WORKSPACE_READ',scope:'SELECTED',resourceIds:['db1','db2']}]});
  assert.ok(posted.members.alice.includes('TENANT_MEMBER'));
  root.querySelector('.account-navigation button').click();
  const roleId=root.querySelector('#tenant-role-id');
  roleId.value='changes';roleId.nextElementSibling.click();
  const box=root.querySelector('[data-role=changes]');
  box.querySelector('input[value=FILE_USER]').click();
  for(const [permission,db] of [['WORKSPACE_WRITE_SUBMIT','db1'],['WORKSPACE_WRITE_APPROVE','db2']]){
   const detail=box.querySelector('[data-permission='+permission+']');
   detail.open=true;detail.dispatchEvent(new ui.w.Event('toggle'));
   assert.equal(detail.querySelector('[value=outside]'),null);
   detail.querySelector('[value='+db+']').click();
   assert.ok(box.querySelector('input[value='+permission+']').disabled);
  }
  pickRole('changes');root.querySelector('.account-toolbar > button').click();
  root.querySelector('button[type=submit]').click();await flush();
  assert.equal(posted.confirmed,true);
  assert.deepEqual(posted.customRoles.changes,[]);
  assert.deepEqual(posted.roleScopes.changes,{files:['FILE_USER'],grants:[
   {permission:'WORKSPACE_WRITE_SUBMIT',scope:'SELECTED',resourceIds:['db1']},
   {permission:'WORKSPACE_WRITE_APPROVE',scope:'SELECTED',resourceIds:['db2']}]});
 }finally{ui.w.close();}
});

test('workspace grants use a searchable single connection choice in the role editor',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 let posted;
 const role=featureRole('Reports readers','WORKSPACE_READ',['old-connection']);
 const users=[{id:'analyst',displayName:'Analyst',role:'MEMBER',enabled:true,taskIds:null},
  {id:'operator',role:'OPERATOR',enabled:true,taskIds:null}];
 const accounts={mode:'MANAGED',authority:'LOCAL',revision:'account-revision',users,roles:{'reports-read':role}};
 const reply=data=>({ok:true,status:200,json:async()=>data});
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/accounts')return reply(accounts);
  if(path.startsWith('/api/connections?limit=50'))return reply({connections:[{id:'reports',name:'Reporting DB'}]});
  if(path==='/api/accounts/roles/reports-read'&&options.method==='PUT'){
   posted=JSON.parse(options.body);
   return reply({...accounts,roles:{'reports-read':{...role,grants:posted.grants,members:posted.members}}});
  }
  return fallback(path,options);
 };
 try{
  await openAccounts(ui);
  const byId=id=>ui.d.getElementById(id);
  byId('account-section-roles').click();
  byId('feature-role-list').querySelector('button').click();await flush();
  assert.equal(byId('feature-grant-dialog').open,true);
  assert.deepEqual([...byId('feature-role-members').querySelectorAll('input[type=checkbox]')].map(input=>input.value),['analyst','operator']);
  const resources=byId('feature-grant-scopes').querySelector('[data-feature-permission=WORKSPACE_READ]').closest('.feature-grant-row').querySelector('.account-picker');
  const search=resources.querySelector('input[type=search]');
  search.value='reporting';search.dispatchEvent(new ui.w.Event('input'));
  assert.equal(resources.querySelectorAll('input[type=radio]').length,1);
  resources.querySelector('input[value=reports]').click();
  byId('feature-role-members').querySelector('input[value=analyst]').click();
  byId('feature-grant-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.deepEqual(posted,{expectedRevision:'account-revision',name:'Reports readers',members:['analyst'],
   grants:[{permission:'WORKSPACE_READ',scope:'SELECTED',resourceIds:['reports']}]});
 }finally{ui.dom.window.close();}
});

test('tenant custom role save retains the open role across authorization revision changes',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 let revision=1,roles={};
 ui.w.history.replaceState(null,'','/t/north/tasks');
 ui.w.fetch=async(path,options={})=>{
  const row={id:'north',name:'North',revision:'r'+revision};
  if(path==='/api/session'){
   const reply=await fallback(path,options);
   return {...reply,json:async()=>({...await reply.json(),id:'owner',permissions:[],tenantChoices:[row],managedTenants:[row]})};
  }
  if(path==='/api/tenants/north/tasks')return {ok:true,json:async()=>({tenantId:'north',revision:row.revision,tasks:[]})};
  if(path==='/api/tenants/north/settings'){
   if(options.method==='PUT'){
    const body=JSON.parse(options.body);
    assert.equal(body.expectedRevision,row.revision);
    roles=body.customRoles;revision++;
    return {ok:true,json:async()=>({revision:'r'+revision})};
   }
   return {ok:true,json:async()=>({revision:row.revision,formatVersion:3,tenantRoles:[],tenantPermissions:['WORKSPACE_READ'],
    assignablePermissions:['WORKSPACE_READ'],tenant:{name:'North',status:'ACTIVE',members:{owner:['TENANT_ADMIN']},
    loginMethods:['TOKEN'],customRoles:roles}})};
  }
  return fallback(path,options);
 };
 try{
  await login(ui);el('tenant-settings-nav').click();await flush();
  const settings=el('tenant-settings-view');
  settings.querySelectorAll('.tenant-tabs button')[2].click();
  settings.querySelector('.tenant-create input').value='readers';
  settings.querySelector('.tenant-create button').click();
  settings.querySelector('[data-role=readers] input[value=WORKSPACE_READ]').click();
  for(const expected of [2,3]){
   settings.querySelector('button[type=submit]').click();await flush();
   assert.equal(revision,expected);
   assert.equal(settings.classList.contains('hidden'),false);
   assert.equal(settings.querySelector('[data-section=tenantCustom]').hidden,false);
   assert.equal(settings.querySelector('[data-role=readers]').open,true);
   assert.equal(settings.querySelector('[data-role=readers] input[value=WORKSPACE_READ]').checked,true);
  }
  el('tasks-nav').click();
  assert.equal(settings.classList.contains('hidden'),true);
 }finally{ui.w.close();}
});

test('tenant administrator grants a tenant-wide role and selects individual tasks and connections',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 const permissions=['TASK_READ','TASK_CONTROL','TASK_CREATE','CONNECTION_CREATE','CONNECTION_USE','CONNECTION_READ',
  'CONNECTION_CONFIGURE','CONNECTION_CONTROL','CONNECTION_ARCHIVE','CONNECTION_TEST','CONNECTION_CREDENTIAL_ROTATE',
  'WORKSPACE_READ','WORKSPACE_WRITE_SUBMIT','WORKSPACE_WRITE_APPROVE','WORKSPACE_WRITE_DIRECT','AUDIT_READ'];
 const resourceChoices=Object.fromEntries(permissions.filter(p=>!p.endsWith('_CREATE')&&p!=='AUDIT_READ')
  .map(p=>[p,p.startsWith('TASK_')?['sync']:['warehouse']]));
 let posted;
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const reply=await fallback(path,options),session=await reply.json();
   return {...reply,json:async()=>({...session,id:'owner',managedNavigation:true,permissions:[],managedTenants:[{id:'north',name:'North'}]})};
  }
  if(path!=='/api/tenants/north/settings')return fallback(path,options);
  if(options.method==='PUT'){
   posted=JSON.parse(options.body);
   return {ok:true,status:200,json:async()=>({revision:'r2'})};
  }
  return {ok:true,status:200,json:async()=>({revision:'r1',formatVersion:3,tenantRoles:[],allTenantRoles:['TENANT_ADMIN'],
   tenantPermissions:permissions,assignablePermissions:permissions,resourceChoices,
   tenant:{name:'North',status:'ACTIVE',members:{owner:['TENANT_ADMIN'],reader:['ops']},customRoles:{ops:['TASK_READ']},loginMethods:['TOKEN']}})};
 };
 try{
  await login(ui);
  ui.d.getElementById('tenant-settings-nav').click();await flush();
  const settings=ui.d.getElementById('tenant-settings-view');
  const role=settings.querySelector('details[data-role=ops]');
  for(const id of ['TASK_CONTROL','TASK_CREATE','CONNECTION_CREATE','CONNECTION_CONFIGURE','WORKSPACE_WRITE_DIRECT','AUDIT_READ']){
   const input=role.querySelector('input[value='+id+']');
   assert.equal(input.disabled,false,id);
   input.click();
  }
  for(const id of ['TASK_CONTROL','CONNECTION_CONFIGURE','WORKSPACE_WRITE_DIRECT']){
   assert.ok(settings.querySelector('.tenant-resources option[value='+id+']'),id);
   assert.equal(role.querySelector('details[data-permission='+id+']').hidden,true);
  }
  ui.w.confirm=()=>true;
  settings.querySelector('button[type=submit]').click();await flush();
  assert.equal(posted.confirmed,true);
  assert.deepEqual(new Set(posted.customRoles.ops),new Set(permissions.filter(p=>
   !['CONNECTION_USE','CONNECTION_READ','WORKSPACE_READ','WORKSPACE_WRITE_SUBMIT','WORKSPACE_WRITE_APPROVE'].includes(p))));
 }finally{ui.w.close();}
});

test('tenant directory allows delegated settings without platform account access',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,requests=[];
 let posted;
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const reply=await fallback(path,options),session=await reply.json();
   return {...reply,json:async()=>({...session,id:"owner",managedNavigation:true,permissions:[],managedTenants:[{id:'north',name:'North'}]})};
  }
  requests.push(path);
  if(path==='/api/tenants/north/settings'){
   if(options.method==='PUT'){
    assert.equal(options.headers['X-CSRF-Token'],'test-csrf');
    posted=JSON.parse(options.body);
    return {ok:true,status:200,json:async()=>({revision:'r2',replayed:false})};
   }
   return {ok:true,status:200,json:async()=>({revision:'r1',formatVersion:3,tenantFilePermissions:['FILE_USER','FILE_MANAGER','FILE_DOWNLOADER'],assignableFiles:['FILE_USER','FILE_MANAGER','FILE_DOWNLOADER'],
    allTenantRoles:['TENANT_ADMIN','CHANGE_APPROVER','TENANT_VIEWER'],tenantRoles:['CHANGE_APPROVER','TENANT_VIEWER'],resourceChoices:{WORKSPACE_READ:['a','b']},
    tenantPermissions:['WORKSPACE_READ','WORKSPACE_WRITE_DIRECT'],assignablePermissions:['WORKSPACE_READ','WORKSPACE_WRITE_APPROVE'],
    memberNames:{owner:'North Owner'},tenant:{name:'North',status:'ACTIVE',members:{owner:['TENANT_ADMIN','CHANGE_APPROVER'],writer:['writers']},
     customRoles:{writers:['WORKSPACE_WRITE_DIRECT']},loginMethods:['TOKEN']}})};
  }
  return fallback(path,options);
 };
 try{
  await login(ui);
  const nav=ui.d.getElementById('tenant-settings-nav');
  assert.equal(nav.classList.contains('hidden'),false);nav.click();await flush();
  const settings=ui.d.getElementById('tenant-settings-view');
  assert.equal(settings.classList.contains('hidden'),false);
  assert.equal(settings.querySelector('#policy-id').disabled,true);
  assert.ok(settings.querySelector('.tenant-restricted input:disabled'));
  assert.match(settings.querySelector('.tenant-member strong').textContent,/North Owner/);
  assert.equal(settings.querySelector('[data-picker-value=TENANT_ADMIN]'),null);
  assert.equal(settings.querySelector('[data-picker-value=writers]'),null);
  assert.equal(settings.querySelector('details button'),null);
  assert.equal(settings.querySelector('details input[value=WORKSPACE_READ]').disabled,true);
  assert.equal(settings.querySelector('.account-navigation button'),null);
  const tabs=settings.querySelectorAll('.tenant-tabs button');
  assert.equal(tabs[1].getAttribute('aria-pressed'),'true');
  tabs[0].click();
  assert.equal(settings.querySelector('.tenant-basic').closest('section').hidden,false);
  settings.querySelector('input[value=PASSWORD]').click();
  tabs[1].click();
  const picks=settings.querySelectorAll('.account-toolbar select');
  assert.deepEqual(Array.from(picks[0].options,o=>o.value),['writer']);
  const choose=id=>settings.querySelector('[data-picker-value="'+id+'"]').click();
  choose('CHANGE_APPROVER');choose('TENANT_VIEWER');
  for(const file of ['FILE_USER','FILE_MANAGER','FILE_DOWNLOADER'])choose(file);
  tabs[2].click();
  settings.querySelector('button[type=submit]').click();await flush();
  assert.match(ui.d.getElementById('tenant-settings-error').textContent,/还未添加/);
  assert.equal(posted,undefined);
  settings.querySelector('.account-toolbar > button').click();
  assert.equal(settings.querySelector('.account-toolbar > button').disabled,true);
  assert.equal(settings.querySelector('.tenant-resources option[value=WORKSPACE_WRITE_DIRECT]'),null);
  assert.equal(settings.querySelector('.tenant-resources').hidden,true);
  settings.querySelector('.tenant-modes button:last-child').click();
  assert.equal(settings.querySelector('.tenant-resources').hidden,false);
  choose('a');choose('b');
  settings.querySelector('.tenant-resources > button').click();
  settings.querySelector('.tenant-grant code button').click();
  ui.w.confirm=()=>false;
  settings.querySelector('button[type=submit]').click();await flush();
  assert.ok(!posted);
  ui.w.confirm=()=>true;
  settings.querySelector('button[type=submit]').click();await flush();
  assert.deepEqual(posted,{expectedRevision:'r1',name:'North',status:'ACTIVE',loginMethods:['PASSWORD','TOKEN'],
   confirmed:true,members:{owner:['TENANT_ADMIN','CHANGE_APPROVER'],writer:['writers','CHANGE_APPROVER','FILE_DOWNLOADER','FILE_MANAGER','FILE_USER','TENANT_VIEWER','TENANT_MEMBER']},selectedGrants:{writer:[{permission:'WORKSPACE_READ',scope:'SELECTED',resourceIds:['b']}]},customRoles:{writers:['WORKSPACE_WRITE_DIRECT']}});
  assert.equal(settings.classList.contains('hidden'),false);
  assert.equal(requests.filter(path=>path==='/api/tenants/north/settings').length,3);
  assert.equal(requests.includes('/api/accounts'),false);
 }finally{ui.w.close();}
});

// WS-01b: pre-edit responses must remain usable without granting row edits.
async function assertLegacyGrid(ui, header, value) {
 const results=ui.d.getElementById('sql-results');
 const cell=results.querySelector('tbody td');
 cell.dispatchEvent(new ui.w.MouseEvent('dblclick',{bubbles:true}));
 cell.dispatchEvent(new ui.w.KeyboardEvent('keydown',{key:'F2',bubbles:true}));
 await flush();
 assert.equal(cell.textContent,value);
 assert.equal(results.querySelector('input,textarea,select,[contenteditable=true]'),null);
 const buttons=[...results.querySelectorAll('button')];
 assert.equal(buttons.some(button=>/新增|删除|保存变更/.test(button.textContent)&&!button.disabled),false);
 let blob;
 ui.w.URL.createObjectURL=file=>{blob=file;return 'blob:legacy-grid';};
 ui.w.URL.revokeObjectURL=()=>{};
 ui.w.HTMLAnchorElement.prototype.click=function(){assert.equal(this.download,'rivomesh-result.csv');};
 buttons.find(button=>button.textContent==='导出结果 CSV').click();
 const csv=await new Promise((resolve,reject)=>{
  const reader=new ui.w.FileReader();
  reader.onload=()=>resolve(reader.result);
  reader.onerror=()=>reject(reader.error);
  reader.readAsText(blob);
 });
 assert.equal(csv,'"'+header+'"\r\n"'+value+'"\r\n');
}

test('workspace readers only see their authorized connection picker',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 const requests=[];let execution;
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/session'){
   const reply=await fallback(path,options),session=await reply.json();
   return {...reply,json:async()=>({...session,managedNavigation:true,permissions:['WORKSPACE_READ'],connectionQueryAvailable:true})};
  }
  requests.push(path);
  if(path==='/api/query-connections?limit=20')
   return{ok:true,status:200,json:async()=>({connections:[{id:'reports',name:'Authorized reports',revision:'report-revision',product:'OPENGAUSS'}]})};
  if(path==='/api/connections/reports/query-profile?revision=report-revision')
   return{ok:true,status:200,json:async()=>({profile:{state:'ACTIVE',maxRows:200,tableCount:0,usesConnectionCredential:true,
    executor:'local',connectionRevision:'report-revision',profileRevision:'report-revision'}})};
  if(path.startsWith('/api/connections/reports/query-catalog'))
   return{ok:true,status:200,json:async()=>({database:'postgres',relations:[{schema:'public',name:'workspace_probe',columns:[]}]})};
  if(path==='/api/connections/reports/query'){
   execution=JSON.parse(options.body);
   if(execution.sql==='SELECT export_probe')return {ok:true,status:200,json:async()=> ({columns:[{name:'=header'},{name:'masked',redacted:true}],
    rows:[['9223372036854775807','PRIVATE_VALUE'],['\u200b=2+2','PRIVATE_VALUE'],['"quoted",text','PRIVATE_VALUE']]})};
   if(execution.sql.startsWith('UPDATE'))return {ok:false,status:403,json:async()=>({code:'CONNECTION_QUERY_READ_ONLY'})};
   return {ok:true,status:200,json:async()=>({columns:[{name:'id'}],rows:[['42']]})};
  }
  return fallback(path,options);
 };
 try{
  ui.w.eval(sqlWorkspaceScript);
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  for(const id of ['tasks','nodes','connections','adapters','accounts','audit','operations'])
   assert.equal(byId(id+'-nav').classList.contains('hidden'),true,id);
  assert.equal(byId('query-workspace-nav').classList.contains('hidden'),false);
  assert.equal(byId('query-workspace-view').classList.contains('hidden'),false);
  assert.equal(byId('query-workspace-nav').textContent,'数据工作区');
  assert.equal(byId('sql-account-field'),null);
  assert.match(byId('sql-connection').textContent,/Authorized reports/);
  assert.ok(requests.includes('/api/connections/reports/query-profile?revision=report-revision'));
  assert.ok(requests.includes('/api/connections/reports/query-catalog?revision=report-revision'));
  assert.equal(requests.some(path=>path.startsWith('/api/tasks')||path==='/api/capabilities'),false);
  assert.equal(ui.d.querySelector('dialog[aria-labelledby=connection-query-picker]'),null);
  byId('sql-input').value='SELECT id FROM public.workspace_probe WHERE id = ?';
  byId('sql-input').dispatchEvent(new ui.w.Event('input'));
  assert.equal(byId('sql-parameters-field').hidden,false);
  byId('sql-parameters').value='[42]';
  byId('sql-execute').click();await flush();
  assert.equal(execution.expectedRevision,'report-revision');
  assert.equal(execution.limit,200);
  assert.match(byId('sql-execution-mode').textContent,/200/);
  assert.deepEqual(execution.parameters,[42]);
  assert.match(byId('sql-results').textContent,/42/);
  await assertLegacyGrid(ui,'id','42');
  const pin=[...byId('sql-results').querySelectorAll('button')].find(button=>button.textContent==='固定本次结果');
  pin.click();
  assert.match(byId('sql-results').textContent,/清除对比基准/);
  byId('sql-input').value='SELECT export_probe';
  byId('sql-execute').click();await flush();
  const results=byId('sql-results');
  assert.doesNotMatch(results.textContent,/PRIVATE_VALUE/);
  let csvFile,downloadCount=0;
  ui.w.URL.createObjectURL=file=>{csvFile=file;downloadCount++;return 'blob:csv';};
  const exportButton=[...results.querySelectorAll('button')].find(button=>button.textContent==='导出结果 CSV');
  exportButton.click();
  const text=await new Promise((resolve,reject)=>{
   const reader=new ui.w.FileReader();
   reader.onload=()=>resolve(reader.result);
   reader.onerror=reject;
   reader.readAsText(csvFile);
  });
  assert.equal(text,'"\'=header","masked"\r\n"\'9223372036854775807","已遮蔽"\r\n"\'\u200b=2+2","已遮蔽"\r\n"""quoted"",text","已遮蔽"\r\n');
  byId('sql-input').value='UPDATE public.workspace_probe SET id = 5';
  byId('sql-execute').click();await flush();
  assert.match(byId('sql-error').textContent,/只有只读权限/);
  assert.equal(requests.some(path=>path.startsWith('/api/v1/connections')),false);
  byId('logout').click();await flush();
  exportButton.click();
  pin.click();
  assert.equal(downloadCount,1);
  assert.equal(byId('sql-input').value,'');
  assert.equal(byId('sql-results').textContent,'');
  assert.equal(byId('sql-completions').textContent,'');
  assert.equal(ui.d.querySelector('dialog[aria-labelledby=connection-query-picker]'),null);
  assert.equal(ui.d.getElementById('connection-query-title'),null);
 }finally{ui.dom.window.close();}
});

for(const local of [false,true])test((local?'standalone':'cluster')+' HTTP acknowledgement survives publishing and resets for a different address',async()=>{
 const ui=setup([]),fallback=ui.w.fetch,byId=id=>ui.d.getElementById(id);
 const route=local?'/api/nodes/local-member/settings':'/api/session/browser-entry';
 const reply=value=>({ok:true,status:200,json:async()=>value});
 const active={secureCookie:true,publicOrigin:'https://mesh.example.org'};
 const current={revision:'initial',...(local?{standalone:true,active:true,effective:{},runtime:{registeredTasks:0,availableWorkerSlots:2,controllerHeapMiB:512,processors:4,javaVersion:"21"},browserEntry:active}:{effective:active,nodes:[]})};
 let preview;
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session')return reply({...await (await fallback(path,options)).json(),
   ...(local?{standaloneSettingsNode:'local-member'}:{clusterBrowserEntry:true})});
  if(path===route+'/validate'){
   if(current.published)return {ok:false,status:409,json:async()=>({code:local?'NODE_SETTINGS_UNCHANGED':'RATIS_SETTINGS_UNCHANGED'})};
   preview=JSON.parse(options.body);return reply({requiresRestart:true});
  }
  if(path===route){
   if(options.method==='PUT'){
    const body=JSON.parse(options.body);
    assert.deepEqual(body,preview);
    current.published=local?body.settings:body;
    current.phase='RESTART_REQUIRED';
   }
   return reply(current);
  }
  return fallback(path,options);
 };
 try{
  await login(ui);byId('system-settings-nav').click();await flush();
  byId('settings-tab-access').click();await flush();
  const origin=byId('node-public-origin'),confirm=byId('access-http');
  origin.value='http://10.0.0.1:30196';origin.dispatchEvent(new ui.w.Event('input'));
  byId('node-secure-cookie').click();
  assert.equal(byId('access-check').disabled,true);
  confirm.click();byId('access-check').click();await flush();
  assert.equal((local?preview.settings.browserEntry:preview).allowInsecureHttp,true);
  byId('access-publish').click();await flush();
  byId('access-reload').click();await flush();
  assert.equal(confirm.checked,true);
  assert.match(byId('access-local-phase').textContent,/已保存明文 HTTP/);
  byId('access-check').click();await flush();
  assert.match(byId('access-preview').textContent,/无需重复发布/);
  assert.equal(byId('access-publish').disabled,true);
  assert.match(byId('node-active-browser-entry').textContent,/https:/);
  origin.value='http://10.0.0.2:30196';origin.dispatchEvent(new ui.w.Event('input'));
  assert.equal(confirm.checked,false);
  assert.equal(byId('access-check').disabled,true);
  assert.equal(byId('access-publish').disabled,true);
 }finally{ui.w.close();}
});

test('cluster system settings publish the public address once regardless of the runtime node',async()=>{
 const ui=setup([]),fallback=ui.w.fetch,byId=id=>ui.d.getElementById(id);
 const effective={maxTasks:20,maxRunningTasks:2,workerHeapMiB:256,controlThreads:4,pollMillis:3000,
  validationRetentionMinimumDays:0,auditMaxEvents:1000000,autoStart:false,validationArchiveReclaim:false};
 const reply=value=>({ok:true,status:200,json:async()=>value});
 const writes=[];
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session')return reply({...await (await fallback(path,options)).json(),clusterBrowserEntry:true});
  if(path.startsWith('/api/session/browser-entry')){
   if(options.body)writes.push([path,JSON.parse(options.body)]);
   if(path.endsWith('/validate'))return reply({callbackUrl:'https://mesh.example.org/rivo/auth/oidc/callback'});
   return reply({effective:{publicOrigin:'https://mesh.example.org',secureCookie:true},revision:'cluster',
    nodes:[{id:'a',phase:'RESTART_REQUIRED'},{id:'b',phase:'APPLIED'}]});
  }
  if(path==='/api/nodes?limit=20')return reply({nodes:[{id:'a',state:'HEALTHY',runtimeSettings:true},
   {id:'off',state:'OFFLINE',runtimeSettings:true}],next:'off'});
  if(path==='/api/nodes?limit=20&after=off')return reply({nodes:[{id:'b',state:'HEALTHY',runtimeSettings:true}]});
  if(path.startsWith('/api/nodes/')){
   if(options.body)writes.push([path,JSON.parse(options.body)]);
   if(path.endsWith('/validate'))return reply({requiresRestart:true,callbackUrl:'https://mesh.example.org/rivo/auth/oidc/callback'});
   return reply({active:true,effective,revision:path.split('/')[3],
    browserEntry:{publicOrigin:'https://mesh.example.org',secureCookie:true}});
  }
  return fallback(path,options);
 };
 try{
  await login(ui);
  byId('system-settings-nav').click();await flush();
  const picker=byId('runtime-node');
  assert.deepEqual([...picker.options].map(o=>o.value),['a','b']);
  assert.equal(byId('node-settings-node').textContent,'a');
  picker.value='b';picker.dispatchEvent(new ui.w.Event('change'));await flush();
  assert.equal(byId('node-settings-node').textContent,'b');
  byId('settings-tab-access').click();await flush();
  assert.equal(byId('settings-panel-runtime').hidden,true);
  assert.equal(byId('access-rows').children.length,2);
  const field=byId('node-public-origin');
  byId('node-secure-cookie').click();
  assert.equal(byId('access-check').disabled,true);
  byId('node-secure-cookie').click();
  field.value='https://mesh.example.org/rivo';field.dispatchEvent(new ui.w.Event('input',{bubbles:true}));
  byId('access-check').click();await flush();
  assert.match(byId('access-preview').textContent,/rivo\/auth\/oidc/);
  assert.equal(byId('access-direct').checked,false);
  byId('access-direct').click();
  assert.equal(byId('access-publish').disabled,true);
  byId('access-check').click();await flush();
  byId('access-publish').click();await flush();
  assert.deepEqual(writes.map(w=>w[0]),['/api/session/browser-entry/validate','/api/session/browser-entry/validate','/api/session/browser-entry']);
  assert.equal(writes[1][1].expectedRevision,'cluster');
  assert.deepEqual(writes[2][1],{expectedRevision:'cluster',allowDirectAccess:true,allowInsecureHttp:false,publicOrigin:'https://mesh.example.org/rivo',secureCookie:true});
 }finally{ui.w.close();}
});

test('standalone system settings show effective limits and a separate pending revision',async()=>{
 const ui=setup([]),fallback=ui.w.fetch;
 const settings={maxTasks:20,maxRunningTasks:2,workerHeapMiB:256,controlThreads:4,pollMillis:3000,
  validationRetentionMinimumDays:0,auditMaxEvents:1000000,autoStart:false,validationArchiveReclaim:false};
 const route='/api/nodes/local-member/settings',reply=value=>({ok:true,status:200,json:async()=>value});
 let reviewed;
 let current={standalone:true,active:true,effective:settings,revision:'',
  browserEntry:{publicOrigin:'http://127.0.0.1:8080',secureCookie:false},
  callbackUrl:'http://127.0.0.1:8080/auth/oidc/callback',
  runtime:{registeredTasks:6,availableWorkerSlots:1,controllerHeapMiB:1024,processors:4,javaVersion:'21'}};
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return reply({...await response.json(),standaloneSettingsNode:'local-member'});
  }
  if(path===route+'/validate'){
   reviewed=JSON.parse(options.body);
   return reply({requiresRestart:true,callbackUrl:'https://mesh.example.com/auth/oidc/callback'});
  }
  if(path===route&&options.method==='PUT'){
   current={...current,published:JSON.parse(options.body).settings,phase:'RESTART_REQUIRED',revision:'settings-revision'};
   return reply(current);
  }
  if(path===route)return reply(current);
  return fallback(path,options);
 };
 try{
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  assert.equal(byId('system-settings-nav').classList.contains('hidden'),false);
  assert.equal(byId('system-settings-nav').textContent,'系统设置');
  byId('system-settings-nav').click();await flush();
  const heading=byId('node-settings-runtime').querySelector('h3');
  const labels=()=>[heading.textContent,byId('node-settings-check').textContent,byId('node-settings-publish').textContent];
  assert.deepEqual(labels(),['当前生效设置','预检','发布设置']);
  byId('language').click();
  assert.equal(byId('system-settings-nav').textContent,'System settings');
  assert.deepEqual(labels(),['Effective settings','Validate','Publish settings']);
  byId('language').click();
  assert.deepEqual(labels(),['当前生效设置','预检','发布设置']);
  assert.equal(byId('system-settings-view').classList.contains('hidden'),false);
  assert.equal(byId('node-settings-dialog').open,false);
  assert.equal(byId('node-settings-title').textContent,'节点运行设置');
  assert.equal(byId('node-settings-node').textContent,'local-member');
  assert.equal(byId('node-settings-version').hidden,true);
  assert.match(byId('node-settings-runtime-values').textContent,/Worker 堆内存（MiB）256/);
  const input=ui.d.querySelector('#node-settings-fields [name=workerHeapMiB]');
  input.value='512';input.dispatchEvent(new ui.w.Event('input'));
  byId('node-settings-check').click();await flush();
  assert.equal(reviewed.settings.workerHeapMiB,512);
  assert.equal(reviewed.settings.browserEntry,undefined);
  byId('node-settings-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  byId('settings-tab-access').click();await flush();
  assert.match(byId('node-browser-entry').querySelector('h4').textContent,/对外访问/);
  const origin=byId('node-public-origin'),secure=byId('node-secure-cookie');
  assert.equal(origin.value,'http://127.0.0.1:8080');
  assert.equal(secure.checked,false);
  origin.value='https://mesh.example.com';origin.dispatchEvent(new ui.w.Event('input'));
  secure.click();byId('access-direct').click();
  byId('access-check').click();await flush();
  assert.deepEqual(reviewed.settings.browserEntry,{publicOrigin:'https://mesh.example.com',secureCookie:true,allowDirectAccess:true});
  assert.match(byId('access-preview').textContent,/https:\/\/mesh.example.com\/auth\/oidc\/callback/);
  byId('access-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.equal(byId('node-settings-phase').textContent,'已保存，等待重启');
  assert.equal(byId('node-settings-version').hidden,false);
  assert.match(byId('node-active-callback').textContent,/http:\/\/127\.0\.0\.1:8080/);
  assert.equal(origin.value,'https://mesh.example.com');
  assert.equal(byId('node-settings-revision').textContent,'settings-revision');
  assert.equal(ui.d.querySelector('#node-settings-fields [name=workerHeapMiB]').value,'512');
  assert.match(byId('node-settings-runtime-values').textContent,/Worker 堆内存（MiB）256/);
 }finally{ui.dom.window.close();}
});

test('node settings initialize their English labels before the first open',()=>{
 const ui=setup([],'ADMIN',{language:'en'});
 try{
  const dialog=ui.d.getElementById('node-settings-dialog');
  assert.equal(dialog.open,false);
  assert.deepEqual(['#node-settings-runtime h3','#node-settings-check','#node-settings-publish'].map(selector=>
   dialog.querySelector(selector).textContent),['Effective settings','Validate','Publish settings']);
 }finally{ui.dom.window.close();}
});

test('a node settings publication is tied to its latest preview and original node',async()=>{
 const ui=setup([]),fallback=ui.w.fetch;
 const settings={maxTasks:10,maxRunningTasks:2,workerHeapMiB:256,controlThreads:4,pollMillis:3000,
  validationRetentionMinimumDays:0,auditMaxEvents:1000000,autoStart:false,validationArchiveReclaim:false};
 const requestBody=[];
 let current={active:true,effective:settings,revision:''};
 ui.w.fetch=async(path,options={})=>{
  const reply=value=>({ok:true,status:200,json:async()=>value});
  if(path.startsWith('/api/nodes?'))return reply({controlBackend:'RATIS',ratisTaskCommands:true,mode:'CLUSTER',
   nodes:[{id:'node-b',state:'HEALTHY',tasks:[]}]});
  if(path==='/api/nodes/node-b/settings/validate'){
   requestBody.push(JSON.parse(options.body));return reply({phase:'VALIDATED',requiresRestart:true});
  }
  if(path==='/api/nodes/node-b/settings'&&options.method==='PUT'){
   assert.ok(options.headers['X-Request-ID']);requestBody.push(JSON.parse(options.body));
   current={...current,published:requestBody.at(-1).settings,phase:'RESTART_REQUIRED',
    revision:'799c16fd-b7ee-4bb7-944e-7793d51f657c'};
   return reply(current);
  }
  if(path==='/api/nodes/node-b/settings')return reply(current);
  return fallback(path,options);
 };
 await login(ui);
 const byId=id=>ui.d.getElementById(id);
 byId('nodes-nav').click();await flush();
 ui.d.querySelector('[data-settings-node="node-b"]').click();await flush();
 const input=ui.d.querySelector('[name=maxRunningTasks]');
 const change=value=>{input.value=value;input.dispatchEvent(new ui.w.Event('input'));};
 change(3);byId('node-settings-check').click();await flush();
 assert.equal(byId('node-settings-publish').disabled,false);
 change(4);assert.equal(byId('node-settings-publish').disabled,true);
 byId('node-settings-check').click();await flush();
 byId('node-settings-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
 assert.deepEqual(requestBody.map(body=>body.settings.maxRunningTasks),[3,4,4]);
 assert.match(byId('node-settings-phase').textContent,/已保存，等待重启/);
 ui.w.close();
});

test('delegated account navigation exposes only membership for the projected users and roles',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 const changes=[];
 let member=false;
 ui.w.fetch=async(path,options)=>{
  const reply=value=>({ok:true,status:200,json:async()=>value});
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),managedNavigation:true,permissions:['ACCOUNT_MEMBERSHIP_MANAGE']}):response;
  }
  if(path==='/api/accounts/ordinary-user/memberships'){
   changes.push(JSON.parse(options.body));member=true;
  }
  if(path.startsWith('/api/accounts'))return reply({mode:'MANAGED',membershipsOnly:true,revision:'account-r1',
   users:[{id:'ordinary-user',role:'MEMBER',displayName:'普通用户',enabled:true}],
   roles:{'report-reader':{name:'报表只读',members:member?['ordinary-user']:[],grants:[]}}});
  return fallback(path,options);
 };
 try{
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  assert(!byId('accounts-nav').classList.contains('hidden'));
  assert(byId('accounts-new').hidden);
  assert(byId('feature-role-new').hidden);
  const buttons=[...byId('accounts-list').querySelectorAll('button')];
  assert.equal(buttons.length,1);
  buttons[0].click();
  const memberBox=byId('feature-grant-scopes').querySelector('input[type=checkbox]');
  memberBox.click();
  byId('feature-grant-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  assert.deepEqual(changes,[{expectedRevision:'account-r1',roleIds:['report-reader']}]);
 }finally{ui.w.close();}
});

test('node operators see only the scoped runtime action and cannot edit retention or sign-in settings',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 const settings={maxTasks:10,maxRunningTasks:2,workerHeapMiB:256,controlThreads:4,pollMillis:3000,
  validationRetentionMinimumDays:0,auditMaxEvents:1000000,autoStart:false,validationArchiveReclaim:false};
 ui.w.fetch=async(path,options)=>{
  const reply=value=>({ok:true,status:200,json:async()=>value});
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),managedNavigation:true,permissions:['NODE_READ','NODE_RUNTIME_MANAGE'],
    nodeRuntimeScope:['node-b']}):response;
  }
  if(path.startsWith('/api/nodes?'))return reply({mode:'CLUSTER',nodes:[
   {id:'node-b',state:'HEALTHY',runtimeSettings:true},{id:'node-c',state:'HEALTHY'}
  ]});
  if(path==='/api/nodes/node-b/settings')return reply({active:true,effective:settings,revision:''});
  return fallback(path,options);
 };
 try{
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  byId('nodes-nav').click();await flush();
  assert.deepEqual([...ui.d.querySelectorAll('[data-settings-node]')].map(button=>button.dataset.settingsNode),['node-b']);
  ui.d.querySelector('[data-settings-node="node-b"]').click();await flush();
  assert.equal(ui.d.querySelector('[name=workerHeapMiB]').disabled,false);
  assert.equal(ui.d.querySelector('[name=auditMaxEvents]').disabled,true);
  assert.equal(ui.d.querySelector('[name=validationArchiveReclaim]').disabled,true);
  assert(byId('node-browser-entry').classList.contains('hidden'));
  assert(byId('accounts-nav').classList.contains('hidden'));
  assert(byId('system-settings-nav').classList.contains('hidden'));
 }finally{ui.w.close();}
});

test('advanced task YAML publishes exactly the file reviewed for the current revision',async()=>{
 const ui=setupConfiguration();
 try{
  await openConfiguration(ui);
  const text='formatVersion: 1\npipelineId: orders\nsource:\n  password: ${WORKER_DB_KEY}';
  const byId=id=>ui.d.getElementById(id);
  Object.defineProperty(byId('configuration-import-file'),'files',{value:[{name:'orders.yml',size:text.length,text:async()=>text}]});
  byId('configuration-import-preview').click();await flush();
  const preview=ui.calls.find(call=>call.path.endsWith('/configuration/validate'));
  assert.deepEqual(JSON.parse(preview.body),{yaml:text,expectedRevision:'revision-original'});
  assert.match(byId('configuration-preview').textContent,/orders[.]yml/);
  assert.equal(byId('configuration-preview').textContent.includes('WORKER_DB_KEY'),false);
  byId('configuration-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const published=ui.calls.find(call=>call.method==='PUT');
  assert.deepEqual(JSON.parse(published.body),JSON.parse(preview.body));
 }finally{ui.w.close();}
});

test('a deployment profile is reviewed and published with both expected revisions',async()=>{
 const ui=setup([]),fallback=ui.w.fetch;
 const effective={maxTasks:10,maxRunningTasks:2,workerHeapMiB:256,controlThreads:4,pollMillis:3000,
  validationRetentionMinimumDays:0,auditMaxEvents:1000000,autoStart:false,validationArchiveReclaim:false};
 const draft='cluster:\n  id: staging\n  ratis:\n    commandKey: ${RATIS_COMMAND_KEY}';
 const base='a'.repeat(43),approved='b'.repeat(43),requests=[];
 let deployment={activeDigest:base};
 ui.w.fetch=async(path,options={})=>{
  const reply=value=>({ok:true,status:200,json:async()=>value});
  if(path.startsWith('/api/nodes?'))return reply({controlBackend:'RATIS',ratisTaskCommands:true,mode:'CLUSTER',nodes:[
   {id:'node-b',state:'HEALTHY',tasks:[]}]});
  if(path==='/api/nodes/node-b/settings/deployment/validate'){
   requests.push(JSON.parse(options.body));return reply({digest:approved,matchesActive:false});
  }
  if(path==='/api/nodes/node-b/settings/deployment'){
   assert.ok(options.headers['X-Request-ID']);requests.push(JSON.parse(options.body));
   deployment={...deployment,publishedDigest:approved,phase:'PUBLISHED'};
   return reply(deployment);
  }
  if(path==='/api/nodes/node-b/settings')return reply({active:true,revision:'',effective,deployment});
  return fallback(path,options);
 };
 try{
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  byId('nodes-nav').click();await flush();
  ui.d.querySelector('[data-settings-node="node-b"]').click();await flush();
  assert.equal(byId('node-deployment').classList.contains('hidden'),false);
  Object.defineProperty(byId('node-deployment-file'),'files',{value:[{name:'candidate.yml',size:draft.length,text:async()=>draft}]});
  byId('node-deployment-preview').click();await flush();
  assert.equal(byId('node-deployment-publish').disabled,false);
  assert.match(byId('node-deployment-review').textContent,/candidate[.]yml/);
  assert.doesNotMatch(byId('node-deployment-review').textContent,/RATIS_COMMAND_KEY/);
  byId('node-deployment-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.deepEqual(requests,[{yaml:draft,expectedDigest:base,expectedPublishedDigest:''},{yaml:draft,expectedDigest:base,expectedPublishedDigest:''}]);
  assert.match(byId('node-deployment-state').textContent,/已发布，等待部署加载/);
 }finally{ui.w.close();}
});


test('SQL workspace shows connection marks and distinguishes generated fields, index and constraint metadata',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 const conn='workspace-saved',reply=value=>({ok:true,status:200,json:async()=>value});
 const directory={connections:[{
  id:conn,name:'Saved database',product:'POSTGRESQL',revision:'fixture-rev',username:'reader',roles:{SOURCE:{}}
 }]};
 let delayDirectory=false, completeDirectory;

 ui.w.fetch=async(path,options)=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),sqlWorkspaceAvailable:true}):response;
  }
  if(path==='/api/connection-products')return reply([{id:'POSTGRESQL',nativeSql:true}]);
  if(path==='/api/v1/connections?limit=50')return delayDirectory?
   new Promise(resolve=>{completeDirectory=()=>resolve(reply(directory));}):reply(directory);
  if(path.includes('/sql-databases?'))return reply({databases:['inventory']});
  if(path.includes('/sql-catalog?'))return reply(path.includes('schema=public')?
   {kind:'TABLE',items:[{name:'items',type:'BASE TABLE'}]}:{kind:'SCHEMA',items:[{name:'public'}]});
  if(path.includes('/sql-relation?'))return reply({relation:{catalog:'inventory',nativeSchema:'public',table:'items',type:'BASE TABLE',
   columns:[{name:'id',nativeType:'bigint',position:1,nullable:false},
    {name:'ticket',nativeType:'int',position:2,nullable:true,generatedExpression:'id + 10'}],
   constraintsAndIndexes:{primaryKeys:[{name:'items_pkey',column:'id'}],indexes:[{name:'items_search',column:'ticket'}],
    constraints:[{name:'items_check',type:'CHECK',definition:'CHECK (id >= 0)'}]},unavailable:['foreignKeys'],
   textTruncated:true,nativeAttributes:{distributionKey:'id'}}});
  return fallback(path,options);
 };
 try{
  ui.w.eval(sqlWorkspaceScript);
  await login(ui);ui.d.getElementById('query-workspace-nav').click();await flush();
  const picker=ui.d.querySelector('.sql-workspace-toolbar .connection-product-toggle');
  assert.match(picker.querySelector('img').src,/postgresql.svg$/);
  picker.click();
  assert.match(ui.d.querySelector('.sql-workspace-toolbar [data-product=workspace-saved] img').src,/postgresql.svg$/);
  assert.equal(ui.d.querySelectorAll('.sql-workspace-toolbar .connection-product-option').length,1);
  assert.equal(ui.d.querySelector('.sql-workspace-toolbar .connection-product-option .connection-product-name').textContent,'Saved database');
  const search=ui.d.querySelector('.sql-workspace-toolbar .connection-product-panel input');
  search.dispatchEvent(new ui.w.KeyboardEvent('keydown',{bubbles:true,key:'ArrowDown'}));
  assert.equal(ui.d.activeElement.dataset.product,conn);
  ui.d.activeElement.dispatchEvent(new ui.w.KeyboardEvent('keydown',{bubbles:true,key:'Escape'}));
  assert.equal(ui.d.activeElement,picker);
  const expand=async name=>{
   let branch;
   for(let attempt=0;attempt<30&&!branch;attempt++){
    branch=[...ui.d.querySelectorAll('#sql-object-tree details')].find(item=>item.dataset.sqlName===name);
    if(!branch)await new Promise(resolve=>setTimeout(resolve,10));
   }
   assert.ok(branch,name);branch.open=true;
   await new Promise(resolve=>setTimeout(resolve,15));await flush();
   return branch;
  };
  await expand('inventory');await expand('public');
  const hintInput=ui.d.getElementById('sql-input'), menu=ui.d.getElementById('sql-completions');
  const hint=async()=>{
   hintInput.value='SELECT a.t FROM public.items AS a';
   hintInput.setSelectionRange(10,10);
   hintInput.dispatchEvent(new ui.w.Event('input',{bubbles:true}));
   await flush();
  };
  const baseFetch=ui.w.fetch;
  let calls=0,finish;
  ui.w.fetch=async(path,options)=>{
   if(path.includes('/sql-relation?')){
    calls++;
    await new Promise(resolve=>{finish=resolve;});
   }
   return baseFetch(path,options);
  };
  for (const [projection,expected] of [['id AS total',['total']],['*',[]]]) {
   const prefix='WITH items AS (SELECT '+projection+' FROM public.items) SELECT a.';
   hintInput.value=prefix+' FROM items a';
   hintInput.setSelectionRange(prefix.length,prefix.length);
   hintInput.dispatchEvent(new ui.w.Event('input',{bubbles:true}));
   await flush();
   assert.deepEqual([...menu.children].map(row=>row.textContent),expected);
   assert.equal(calls,0);
  }
  await hint();
  assert.equal(calls,1);
  hintInput.dispatchEvent(new ui.w.Event('blur'));
  finish();await flush();
  assert.equal(menu.hidden,true);
  await hint();
  assert.equal(calls,1);
  assert.deepEqual([...menu.children].map(item=>item.textContent),['ticket']);
  hintInput.dispatchEvent(new ui.w.Event('blur'));
  hintInput.value='';
  ui.w.fetch=baseFetch;
  const table=await expand('items');
  assert.ok(table.querySelector('summary .sql-kind-table'));
  assert.equal(table.querySelector('[data-sql-item=id] .sql-key-tag').textContent,'PK');
  assert.ok(table.querySelector('[data-sql-item=items_search] .sql-kind-index'));
  assert.ok(table.querySelector('[data-sql-item=items_check] .sql-kind-key'));
  table.querySelector('[data-sql-item=items_check]').click();
  assert.equal(ui.d.querySelector('[data-sql-property=constraints]').open,true);
  const details=ui.d.getElementById('sql-relation').textContent;
  assert.match(details,/生成表达式.*id \+ 10/);
  assert.match(details,/当前连接未返回.*外键/);
  assert.match(details,/部分元数据文本已截断/);
  assert.match(details,/产品属性/);
  ui.d.getElementById('sql-generate').click();
  assert.equal(ui.d.getElementById('sql-input').value,'SELECT * FROM "public"."items"');
  delayDirectory=true;
  ui.d.getElementById('tasks-nav').click();
  ui.d.getElementById('query-workspace-nav').click();
  await flush();
  assert.equal(ui.d.getElementById('sql-execute').disabled,true);
  completeDirectory();await flush();
  assert.equal(ui.d.getElementById('sql-execute').disabled,false);
 }finally{ui.dom.window.close();}
});

test('a submit-only connection explains a rejected or stale query directory in the object tree',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 const connection={id:'pg-target',name:'PG destination',revision:'r2',product:'POSTGRESQL'};
 const reply=(data,status=200)=>({ok:status<400,status,json:async()=>data});
 let queryDirectory=reply({code:'FORBIDDEN'},403);
 let catalogRequests=0;
 ui.w.eval(sqlWorkspaceScript);
 ui.w.eval(await readFile(new URL('workspace-writes.js',root),'utf8'));
 ui.w.fetch=async(path,options)=>{
  if(path.startsWith('/api/workspace-write-connections'))
   return reply({connections:[{...connection,actions:['WORKSPACE_WRITE_SUBMIT']}]});
  if(path.startsWith('/api/query-connections'))return queryDirectory;
  if(path.includes('/query-profile?')||path.includes('/query-catalog?'))catalogRequests++;
  const response=await fallback(path,options);
  if(path==='/api/session'&&response.ok)return reply({...await response.json(),managedNavigation:true,
   permissions:['WORKSPACE_WRITE_SUBMIT','WORKSPACE_READ'],connectionQueryAvailable:true,workspaceWritesAvailable:true});
  return response;
 };
 try{
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  const tree=byId('sql-object-tree');
  assert.equal(byId('sql-connection').value,'pg-target');
  assert.match(tree.textContent,/当前账号没有执行此操作的权限/);
  assert.equal(byId('sql-workspace-status').textContent,'');
  assert.equal(byId('sql-workspace-changes').hidden,false);

  queryDirectory=reply({connections:[{...connection,revision:'r1'}]});
  byId('sql-reload').click();await flush();
  assert.match(tree.textContent,/查询配置已被修改/);

  queryDirectory=reply({connections:[]});
  byId('sql-reload').click();await flush();
  assert.match(tree.textContent,/查询目录暂不可用/);
  assert.equal(catalogRequests,0);
 }finally{ui.dom.window.close();}
});

test('GaussDB read-only workspace keeps catalogs and execution scoped to the selected database',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 const connection={id:'gauss',name:'Gauss',revision:'r1',product:'GAUSSDB'};
 const reply=data=>({ok:true,status:200,json:async()=>data});
 const queries=[],pages=[];
 ui.w.eval(sqlWorkspaceScript);
 ui.w.fetch=async(path,options)=>{
  if(path.startsWith('/api/query-connections'))return reply({connections:[connection]});
  if(path.startsWith('/api/connections/gauss/query-profile?'))
   return reply({profile:{state:'ACTIVE',tablePageSize:50,maxColumns:32,connectionRevision:'r1',profileRevision:'r1'}});
  if(path.startsWith('/api/connections/gauss/query-catalog?')){
   const params=new URL(path,'http://localhost').searchParams;
   const database=params.get('database')||'db_dsjpteq';
   if(params.has('table'))return reply({database,type:'TABLE',columns:[
    ...Array.from({length:12},(_,i)=>({name:'field'+i,type:'text'})),
    {name:'restricted',type:'text',queryable:false},{name:'id',type:'bigint'}]});
   if(params.has('schema'))return reply({database,relations:[{schema:'public',name:database+'_report',columns:[]}]});
   return reply({database,databases:['another','db_dsjpteq'],schemas:['public'],relations:[]});
  }
  if(path==='/api/connections/gauss/query'){
   const request=JSON.parse(options.body);
   if(request.table){
    pages.push(request);
    return reply({columns:[{name:'id'}],rows:Array.from({length:request.start?3:50},(_,i)=>[String(i+1)]),
     pageToken:'s1',totalLoaded:53,start:request.start||0});
   }
   queries.push(JSON.parse(options.body));
   return reply({columns:[{name:'id'}],rows:[['2']]});
  }
  const response=await fallback(path,options);
  if(path==='/api/session'&&response.ok)return reply({...await response.json(),managedNavigation:true,
   permissions:['WORKSPACE_READ'],connectionQueryAvailable:true});
  return response;
 };
 try{
  await login(ui);
  const el=id=>ui.d.getElementById(id),database=el('sql-database');
  assert.equal(database.disabled,false);
  assert.equal(database.value,'db_dsjpteq');
  assert.equal(database.options.length,2);
  for(const name of ['another','db_dsjpteq']){
   database.value=name;
   database.dispatchEvent(new ui.w.Event('change'));
   await flush();
   const root=el('sql-object-tree').querySelector('[data-sql-name='+name+']');
   const schema=root.querySelector('[data-sql-kind=SCHEMA]');
   schema.open=true;
   schema.dispatchEvent(new ui.w.Event('toggle'));
   await flush();
   const report=root.querySelector('[data-sql-name='+name+'_report]');
   assert.ok(report);
   const filter=el('sql-object-filter');
   filter.value='not_loaded_anywhere';
   filter.dispatchEvent(new ui.w.Event('input'));
   assert.ok(report.hidden && root.hidden && schema.hidden);
   assert.ok(el('sql-object-tree').querySelector('.sql-no-matches'));
   filter.value=name.toUpperCase()+'_REPORT';
   filter.dispatchEvent(new ui.w.Event('input'));
   assert.ok(!report.hidden && !root.hidden && !schema.hidden);
   assert.equal(report.open,false);
   filter.value='';
   filter.dispatchEvent(new ui.w.Event('input'));
   report.open=true;
   report.dispatchEvent(new ui.w.Event('toggle'));
   await flush();
   el('sql-generate').click();
   assert.match(el('sql-input').value,/field11, id FROM public/);
   assert.doesNotMatch(el('sql-input').value,/restricted/);
   el('sql-input').value='SELECT id FROM public.report';
   if(name==='another'){
    ui.d.querySelector('[data-browse-table]').click();
    await flush();
    ui.d.querySelector('[data-server-page] button:last-child').click();
    await flush();
    assert.equal(el('sql-input').value,'SELECT id FROM public.report');
    assert.equal(pages.length,2);
    assert.deepEqual(pages[1],{expectedRevision:'r1',schema:'public',table:'another_report',
     database:'another',pageToken:'s1',start:50});
   }
   el('sql-execute').click();
   await flush();
  }
  assert.deepEqual(queries.map(item=>item.database),['another',undefined]);
 }finally{ui.dom.window.close();}
});

test('the PostgreSQL workspace loads tables independently for every discovered schema',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 const connection={id:'pg-target',name:'PG destination',revision:'revision',product:'POSTGRESQL'};
 const reply=data=>({ok:true,status:200,json:async()=>data});
 const loaded=[];
 ui.w.eval(sqlWorkspaceScript);
 ui.w.fetch=async(path,options)=>{
  if(path.startsWith('/api/query-connections'))return reply({connections:[connection]});
  if(path.startsWith('/api/connections/pg-target/query-profile?'))
   return reply({profile:{state:'ACTIVE',connectionRevision:'revision',profileRevision:'query-revision'}});
  if(path.startsWith('/api/connections/pg-target/query-catalog?')){
   const schema=new URL(path,'http://localhost').searchParams.get('schema');
   if(!schema)return reply({database:'inventory',schemas:['demo_mysql','sales'],relations:[]});
   loaded.push(schema);
   return reply({database:'inventory',relations:[{schema,name:schema+'_items',columns:[{name:'id',type:'BIGINT'}]},
    {schema,name:'shared_table',columns:[{name:'secret_field',redacted:true}]}]});
  }
  const response=await fallback(path,options);
  if(path==='/api/session'&&response.ok)return reply({...await response.json(),managedNavigation:true,
   permissions:['WORKSPACE_READ','WORKSPACE_WRITE_SUBMIT'],connectionQueryAvailable:true});
  return response;
 };
 try{
  await login(ui);
  const tree=ui.d.getElementById('sql-object-tree');
  assert.deepEqual([...tree.querySelectorAll('[data-sql-kind=SCHEMA]')].map(branch=>branch.dataset.sqlName),['demo_mysql','sales']);
  assert.deepEqual(loaded,[]);
  for(const schema of ['sales','demo_mysql']){
   const branch=tree.querySelector(`[data-sql-name=${schema}]`);
   branch.open=true;
   branch.dispatchEvent(new ui.w.Event('toggle'));
   await flush();
   assert.ok(branch.querySelector(`[data-sql-name=${schema}_items]`));
  }
  assert.deepEqual(loaded,['sales','demo_mysql']);
  const editor=ui.d.getElementById('sql-input'),list=ui.d.getElementById('sql-completions');
  function complete(text){
   editor.value=text;
   editor.setSelectionRange(text.length,text.length);
   editor.dispatchEvent(new ui.w.Event('input',{bubbles:true}));
  }
  complete('SELECT * FROM shared_');
  assert.deepEqual([...list.children].map(row=>row.textContent),['shared_table · sales','shared_table · demo_mysql']);
  for(const [table,expected] of [['sales.sales_items',['id']],['shared_table',[]],['sales.shared_table',[]],['unknown',[]]]){
   editor.value='SELECT a. FROM '+table+' a';
   editor.setSelectionRange(9,9);
   editor.dispatchEvent(new ui.w.Event('input',{bubbles:true}));
   assert.deepEqual([...list.children].map(row=>row.textContent),expected);
  }
  assert.deepEqual(loaded,['sales','demo_mysql']);
  complete('SELECT secret_');
  assert.equal(list.hidden,true);
  complete('SELECT * FROM shared_');
  ui.w.RivomeshSqlWorkspace.clear();
  assert.equal(list.hidden,true);
  assert.equal(list.childElementCount,0);
 }finally{ui.dom.window.close();}
});

test('a SQL workspace session poll preserves editor focus and selection',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  if(path.startsWith('/api/query-connections'))return {ok:true,status:200,json:async()=>({connections:[]})};
  const response=await fallback(path,options);
  if(path!=='/api/session'||!response.ok)return response;
  const session=await response.json();
  return {...response,json:async()=>({...session,managedNavigation:true,connectionQueryAvailable:true,
   permissions:['WORKSPACE_READ'],workspaceAccessVersion:'same-grants'})};
 };
 try{
  ui.w.eval(sqlWorkspaceScript);
  await login(ui);
  assert.equal(ui.d.activeElement.id,'main-content');
  const editor=ui.d.getElementById('sql-input');
  editor.value='SELECT customer_id FROM orders';
  editor.focus();
  editor.setSelectionRange(7,18);
  const reads=ui.authCalls.length;
  await ui.w.RivomeshConfiguration.refresh();
  assert.equal(ui.authCalls.length,reads+1);
  assert.equal(ui.d.activeElement,editor);
  assert.equal(editor.value,'SELECT customer_id FROM orders');
  assert.deepEqual([editor.selectionStart,editor.selectionEnd],[7,18]);
 }finally{ui.dom.window.close();}
});

test('SQL workspace qualifies and escapes catalog snapshot tables using the provider JDBC profile',async()=>{
 const ui=setup([],'ADMIN',{authenticated:false,capabilities:catalogFixtureCapabilities}),fallback=ui.w.fetch;
 const reply=value=>({ok:true,status:200,json:async()=>value});
 const catalog='warehouse`2026',table='audit`events';
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),sqlWorkspaceAvailable:true}):response;
  }
  if(path==='/api/connection-products')return reply([{
   id:catalogFixtureProduct,nativeSql:true,catalogSnapshot:catalogFixtureDescriptor
  }]);
  if(path==='/api/v1/connections?limit=50')return reply({connections:[{
   id:'warehouse',name:'Warehouse',product:catalogFixtureProduct,revision:'catalog-pin',username:'reader',roles:{SQL:{}}
  }]});
  if(path.includes('/sql-databases?'))return reply({databases:[catalog]});
  if(path.includes('/sql-catalog?'))return reply({kind:'TABLE',items:[{name:table,type:'BASE TABLE'}]});
  if(path.includes('/sql-relation?'))return reply({relation:{catalog,table,type:'BASE TABLE',columns:[{name:'order`key'},{name:'amount'},{name:'hidden',queryable:false}]}});
  return fallback(path,options);
 };
 try{
  ui.w.eval(sqlWorkspaceScript);
  const byId=id=>ui.d.getElementById(id);
  await login(ui);byId('query-workspace-nav').click();await flush();
  let branch;
  for(let attempt=0;attempt<30&&!branch;attempt++){
   branch=ui.d.querySelector('[data-sql-kind=TABLE]');
   if(!branch)await new Promise(resolve=>setTimeout(resolve,10));
  }
  assert.ok(branch);branch.open=true;
  await new Promise(resolve=>setTimeout(resolve,15));await flush();
  const columns=byId('sql-relation').querySelectorAll('input[type=checkbox]');
  assert.equal(columns.length,2);
  columns[1].click();columns[0].click();
  assert.equal(byId('sql-relation').querySelector('.sql-relation-actions code').textContent,
    'SELECT `order``key`, `amount` FROM `warehouse``2026`.`audit``events`');
  assert.equal(byId('sql-input').value,'');
  byId('sql-generate').click();
  assert.equal(byId('sql-input').value,'SELECT * FROM `warehouse``2026`.`audit``events`');
 }finally{ui.dom.window.close();}
});

test('a scoped mounted-file workspace uses the selected executor for both catalog and preview',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 const reply=body=>({ok:true,status:200,json:async()=>body});
 const base='/api/connections/mounted-reports/file-preview';
 const requests=[];
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),managedNavigation:true,connectionQueryAvailable:true,
    permissions:['WORKSPACE_READ'],taskScope:[]}):response;
  }
  if(path.startsWith('/api/query-connections'))return reply({filePreviewRouting:true,connections:[
   {id:'mounted-reports',name:'Mounted reports',product:'CSV',revision:'mount-revision',filePreview:true}
  ]});
  if(path.startsWith(base+'/executors?'))return reply({executors:[{id:'node-a'},{id:'node-b'}]});
  if(path.startsWith(base)){
   requests.push({path,body:options.body&&JSON.parse(options.body)});
   return reply(options.method==='POST'?{columns:['description'],rows:[['mounted in B']]}:
    {columns:['file'],rows:[['orders']]});
  }
  return fallback(path,options);
 };
 try{
  ui.w.eval(sqlWorkspaceScript);
  await login(ui);await flush();
  const byId=id=>ui.d.getElementById(id);
  const selector=byId('sql-file-executor'),run=byId('sql-execute');
  assert.equal(byId('sql-file-executor-field').hidden,false);
  assert.equal(selector.value,'');
  assert.equal(run.disabled,true);
  assert.deepEqual(requests,[]);
  selector.value='node-b';
  selector.dispatchEvent(new ui.w.Event('change'));
  await flush();
  byId('sql-object-tree').querySelector('button').click();
  run.click();
  await flush();
  assert.deepEqual(requests,[
   {path:base+'?revision=mount-revision&executor=node-b',body:undefined},
   {path:base,body:{revision:'mount-revision',sql:'SELECT * FROM "orders"',executor:'node-b'}}
  ]);
  assert.match(byId('sql-results').textContent,/mounted in B/);
  byId('sql-object-tree').querySelectorAll('button')[1].click();
  run.click();
  await flush();
  assert.deepEqual(requests.at(-1).body,{revision:'mount-revision',sql:'DESCRIBE "orders"',executor:'node-b'});
 }finally{ui.dom.window.close();}
});

for(const leave of [false,true])test(leave?'SQL workspace discards delayed JSON on tenant reset':
 'SQL workspace lists discovered databases for each saved account and executes in the selected database',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 const observedCatalog=[],executions=[];
 const reply=value=>({ok:true,status:200,json:async()=>value});
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),sqlWorkspaceAvailable:true}):response;
  }
  if(path==='/api/connection-products')return reply([{id:'GAUSSDB',nativeSql:true,
   sqlCompletion:{version:leave?2:1,identifierQuote:'`',catalogPageSize:12,keywords:[],functions:['CUSTOM_FN','INVALID();']}}]);
  if(path==='/api/v1/connections?limit=50')return reply({connections:[{
   id:'workspace-saved',name:'Saved GaussDB',product:'GAUSSDB',revision:'fixture-rev',
   username:'reader',roles:{SOURCE:{},SINK:{}}
  }]});
  const params=new URL(path,'https://example.com').searchParams;
  if(path.includes('/sql-databases?'))return reply(params.get('role')==='SOURCE'
   ?{databases:['data warehouse','postgres'],currentDatabase:'postgres'}
   :{databases:['reporting'],currentDatabase:'reporting'});
  if(path.includes('/sql-catalog?')){
   observedCatalog.push([params.get('role'),params.get('catalog'),params.get('limit')]);
   return reply({kind:'SCHEMA',items:[{name:'public'}]});
  }
  if(path.endsWith('/sql')){
   const execution=JSON.parse(options.body);
   executions.push(execution);
   if(executions.length===3)return reply({elapsedMillis:2,results:[{columns:['current_database'],rows:[['new value']]}]});
   if(executions.length===2)return reply({elapsedMillis:2,editActions:[{action:'UPDATE',denial:'RESOURCE'}],
     results:[{view:'https://invalid.example/script.js',columns:['db'],rows:[[execution.database]]},
              {view:'JSON',columns:['db'],rows:[[execution.database]]},
              {view:'JSON',columns:['db'],rows:[[execution.database]]}]});
   return reply({elapsedMillis:2,results:[{columns:['current_database'],rows:[[execution.database]]}]});
  }
  return fallback(path,options);
 };
 try{
  ui.w.eval(sqlWorkspaceScript);
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  byId('query-workspace-nav').click();await flush();
  const database=byId('sql-database'),role=byId('sql-role');
  const names=()=>[...database.options].map(option=>option.value);
  assert.deepEqual(names(),['data warehouse','postgres']);
  assert.equal(database.value,'postgres');
  assert.ok(byId('sql-object-tree').querySelector('[data-sql-name=postgres]').open);
  const editor=byId('sql-input');
  editor.value='SEL';
  editor.setSelectionRange(3,3);
  editor.dispatchEvent(new ui.w.Event('input',{bubbles:true}));
  assert.equal(byId('sql-completions').querySelector('[role=option]').textContent,'SELECT');
  editor.dispatchEvent(new ui.w.KeyboardEvent('keydown',{key:'Tab',bubbles:true,cancelable:true}));
  assert.equal(editor.value,'SELECT');
  assert.equal(byId('sql-completions').hidden,true);
  editor.value='CUSTOM_';
  editor.setSelectionRange(7,7);
  editor.dispatchEvent(new ui.w.Event('input',{bubbles:true}));
  if(leave)assert.equal(byId('sql-completions').hidden,true);
  else{
   assert.equal(byId('sql-completions').querySelector('[role=option]').textContent,'CUSTOM_FN()');
   editor.dispatchEvent(new ui.w.KeyboardEvent('keydown',{key:'Tab',bubbles:true,cancelable:true}));
   assert.equal(editor.value,'CUSTOM_FN()');
  }

  database.value='data warehouse';
  database.dispatchEvent(new ui.w.Event('change',{bubbles:true}));
  await new Promise(resolve=>setTimeout(resolve,15));await flush();
  assert.ok(observedCatalog.some(request=>request.join('/')==='SOURCE/data warehouse/'+(leave?'50':'12')));
  editor.value='SELECT * FROM pub';
  editor.setSelectionRange(editor.value.length,editor.value.length);
  editor.dispatchEvent(new ui.w.Event('input',{bubbles:true}));
  editor.dispatchEvent(new ui.w.KeyboardEvent('keydown',{key:'Tab',bubbles:true,cancelable:true}));
  assert.equal(editor.value,leave?'SELECT * FROM "public"':'SELECT * FROM `public`');
  byId('sql-input').value='SELECT current_database()';
  byId('sql-input').dispatchEvent(new ui.w.Event('input',{bubbles:true}));
  byId('sql-favorite').click();
  assert.equal(byId('sql-favorites-list').childElementCount,1);
  byId('sql-input').value='';
  byId('sql-input').dispatchEvent(new ui.w.Event('input',{bubbles:true}));
  byId('sql-favorites-list').querySelector('button').click();
  assert.equal(byId('sql-input').value,'SELECT current_database()');
  assert.equal(executions.length,0);
  byId('sql-workspace-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  assert.equal(executions[0].role,'SOURCE');
  assert.equal(executions[0].database,'data warehouse');
  assert.equal(byId('sql-results').querySelector('td').textContent,'data warehouse');

  await assertLegacyGrid(ui,'current_database','data warehouse');
  assert.equal(executions.length,1);
  const previous=byId('sql-results').querySelector('td');
  byId('sql-results').querySelector('[data-sql-i18n=sqlPinRows]').click();
  let attempts=0,release;
  const jsonView=await readFile(new URL('workspace-json.js',root),'utf8');
  ui.w.RivomeshLoadJsonView=async()=>{
   if(++attempts===1)throw Error('offline');
   if(leave)await new Promise(resolve=>{release=resolve;});
   ui.w.eval(jsonView);
  };
  byId('sql-workspace-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  assert.equal(previous.isConnected,false);
  const result=byId('sql-results');
  assert.match(result.textContent,/当前权限仅允许查看结果/);
  assert.match(result.textContent,/此视图不可用/);
  assert.equal(result.querySelector('td').textContent,'data warehouse');
  assert.equal(attempts,1);
  assert.equal(result.querySelector('pre'),null);
  byId('language').click();await flush();
  assert.match(result.textContent,/View unavailable/);
  const retries=result.querySelectorAll('[data-sql-i18n=sqlRetryView]');
  assert.equal(retries.length,2);
  assert.equal(retries[0].textContent,'Retry view');
  retries[0].click();retries[1].click();await flush();
  assert.equal(attempts,2);
  if(leave){
   ui.w.RivomeshSqlWorkspace.clear();
   release();await flush();
   assert.equal(byId('sql-favorites-list').childElementCount,0);
   assert.equal(result.childElementCount,0);
   assert.equal(byId('sql-input').value,'');
   return;
  }
  assert.equal(result.querySelectorAll('pre').length,2);
  assert.equal(JSON.parse(result.querySelector('pre').textContent).rows[0][0],'data warehouse');
  assert.equal(ui.d.querySelector('script[src*="invalid.example"]'),null);
  byId('sql-workspace-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  result.querySelector('[data-sql-i18n=sqlCompareRows]').click();
  assert.match(result.textContent,/data warehouse/);
  assert.match(result.textContent,/new value/);
  result.querySelector('[data-sql-i18n=sqlForgetRows]').click();
  assert.doesNotMatch(result.textContent,/Previous value/);
  assert.equal(result.querySelector('[data-sql-i18n=sqlCompareRows]'),null);
  assert.equal(role,null);
 }finally{ui.dom.window.close();}
});

test('SQL results collapse large values and format JSON details without changing original tokens',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 const json="{\"id\":9007199254740993,\"id\":1e999,\"nested\":[{},{\"text\":\"\\\"<b>line</b>\"}]}";
 const plain='line one\n'+ '界'.repeat(110)+'\nline three';
 const clipped='{"missing":'+'x'.repeat(100)+'…';
 const copied=[];
 Object.defineProperty(ui.w.navigator,'clipboard',{value:{writeText:async value=>copied.push(value)}});
 const reply=value=>({ok:true,status:200,json:async()=>value});
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),sqlWorkspaceAvailable:true}):response;
  }
  if(path==='/api/connection-products')return reply([{id:'POSTGRESQL',nativeSql:true}]);
  if(path==='/api/v1/connections?limit=50')return reply({connections:[{
   id:'workspace-saved',name:'Saved database',product:'POSTGRESQL',revision:'fixture-rev',username:'reader',roles:{SOURCE:{}}
  }]});
  if(path.includes('/sql-databases?'))return reply({databases:['inventory']});
  if(path.includes('/sql-catalog?'))return reply({kind:'SCHEMA',items:[{name:'public'}]});
  if(path.endsWith('/sql'))return reply({elapsedMillis:2,results:[{
   columns:['payload','note','partial','count'],rows:[[json,plain,clipped,'42']],
   detailColumns:[0,1,2], truncatedCells:[{row:0,column:2}]
  }]});
  return fallback(path,options);
 };
 try{
  ui.w.eval(sqlWorkspaceScript);
  await login(ui);
  ui.d.getElementById('query-workspace-nav').click();await flush();
  ui.d.getElementById('sql-input').value='SELECT payload, note, partial, count FROM items';
  ui.d.getElementById('sql-workspace-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  const cells=ui.d.querySelectorAll('#sql-results td');
  assert.equal(cells[3].textContent,'42');
  const buttons=ui.d.querySelectorAll('#sql-results button.sql-cell-value');
  assert.equal(buttons.length,3);
  assert.equal([...buttons[1].querySelector('.sql-cell-preview').textContent].length,65);
  assert.equal(buttons[0].getAttribute('aria-haspopup'),'dialog');
  const openCell=button=>{
   button.click();
   const dialog=ui.d.querySelector('.sql-cell-dialog[open]');
   assert.ok(dialog);
   return dialog;
  };
  const closeCell=dialog=>{
   dialog.querySelector('.dialog-heading button').click();
   dialog.dispatchEvent(new ui.w.Event('close'));
  };
  let dialog=openCell(buttons[0]);
  const formatted=dialog.querySelector('.sql-cell-full code').textContent;
  assert.match(formatted,/\n  "id": 9007199254740993,\n  "id": 1e999,/);
  assert.ok(formatted.includes("\"text\": \"\\\"<b>line</b>\""));
  assert.match(formatted,/"nested": \[\n    \{\},\n    \{/);
  assert.equal(dialog.querySelector('.sql-cell-full b'),null);
  dialog.querySelector('.dialog-footer button').click();await flush();
  assert.deepEqual(copied,[json]);
  closeCell(dialog);
  dialog=openCell(buttons[1]);
  assert.equal(dialog.querySelector('.sql-cell-full').textContent,plain);
  closeCell(dialog);
  dialog=openCell(buttons[2]);
  assert.equal(dialog.querySelector('.sql-cell-full').textContent,clipped);
  assert.ok(dialog.querySelector('[data-sql-i18n=sqlCellTruncated]'));
  assert.equal(dialog.querySelector('.sql-cell-full code'),null);
 }finally{ui.dom.window.close();}
});

test('task role members see the task menu and can control only explicitly granted tasks',async()=>{
 const tasks=['reports','orders'].map(id=>({id,revision:'revision',formatVersion:1,desired:'STOPPED',
  workerState:'STOPPED',status:{},operations:[],destinations:[]}));
 const ui=setup(tasks,'MEMBER'),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options)=>{
  const response=await fallback(path,options);
  return path==='/api/session'&&response.ok?{...response,json:async()=>({...await response.json(),
   managedNavigation:true,taskScope:['orders','reports'],taskControlIds:['orders']})}:response;
 };
 try{
  await login(ui);
  const visible=[...ui.d.querySelectorAll('nav .nav')].filter(button=>!button.classList.contains('hidden')).map(button=>button.id);
  assert.deepEqual(visible,['tasks-nav']);
  assert.equal(ui.d.getElementById('new-task').classList.contains('hidden'),true);
  assert.equal(ui.d.getElementById('import-task').classList.contains('hidden'),true);
  const cards=[...ui.d.querySelectorAll('#task-list .task-card')];
  cards.find(card=>card.textContent.includes('reports')).click();
  assert.equal(ui.d.querySelector('[data-task-action=START]').disabled,true);
  cards.find(card=>card.textContent.includes('orders')).click();
  assert.equal(ui.d.querySelector('[data-task-action=START]').disabled,false);
  assert.ok(ui.calls.every(call=>!/^\/api\/(nodes|connections|audit|accounts)\b/.test(call.path)));
 }finally{ui.dom.window.close();}
});

test('unified role editor searches all task pages and keeps selections across searches',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 let posted;
 const accounts={mode:'MANAGED',authority:'LOCAL',revision:'account-revision',users:[],roles:{}};
 const reply=data=>({ok:true,status:200,json:async()=>data});
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/accounts')return reply(accounts);
  if(path==='/api/tasks?limit=50')return reply({tasks:[{id:'orders',name:'Order sync'}],next:'second'});
  if(path==='/api/tasks?limit=50&after=second')return reply({tasks:[{id:'remote-inventory',name:'Warehouse sync'}]});
  if(path==='/api/accounts/roles/ops'&&options.method==='PUT'){
   posted=JSON.parse(options.body);return reply(accounts);
  }
  return fallback(path,options);
 };
 try{
  await openAccounts(ui);
  const byId=id=>ui.d.getElementById(id);
  byId('account-section-roles').click();
  byId('feature-role-new').click();
  byId('feature-role-id').value='ops';byId('feature-role-name').value='Operators';
  const grant=byId('feature-grant-scopes').querySelector('[data-feature-permission=TASK_CONTROL]');
  grant.click();
  const row=grant.closest('.feature-grant-row'),mode=row.querySelector('select'),search=row.querySelector('input[type=search]');
  mode.value='SELECTED';mode.dispatchEvent(new ui.w.Event('change'));await flush();
  const find=name=>{search.value=name;search.dispatchEvent(new ui.w.Event('input'));};
  find('order');row.querySelector('input[value=orders]').click();
  find('warehouse');row.querySelector('input[value=remote-inventory]').click();
  assert.equal(row.querySelectorAll('input[data-picker-value]').length,1);
  assert.equal(row.querySelectorAll('.account-picker-chip').length,2);
  byId('feature-grant-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.deepEqual(posted,{expectedRevision:'account-revision',name:'Operators',members:[],
   grants:[{permission:'TASK_CONTROL',scope:'SELECTED',resourceIds:['orders','remote-inventory']}]});
 }finally{ui.dom.window.close();}
});

test('role editor hides archived resources and preserves existing grants when saving',async()=>{
 const ui=setup(),fallback=ui.w.fetch;
 const reply=data=>({ok:true,status:200,json:async()=>data});
 const grants=[
  {permission:'WORKSPACE_WRITE_SUBMIT',scope:'SELECTED',resourceIds:['old-postgres','opengauss']},
  {permission:'CONNECTION_READ',scope:'SELECTED',resourceIds:['old-postgres','opengauss']},
  {permission:'TASK_READ',scope:'SELECTED',resourceIds:['active-task','archived-task']}
 ];
 const accounts={mode:'MANAGED',authority:'LOCAL',revision:'revision',users:[],
  roles:{ops:{name:'Operators',members:[],
   grants:[...grants,{permission:'WORKSPACE_WRITE_EXECUTE',scope:'ALL',resourceIds:[]}]}}};
 let saved;
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/accounts')return reply(accounts);
  if(path==='/api/accounts/roles/ops'&&options.method==='PUT'){
   saved=JSON.parse(options.body).grants;return reply(accounts);
  }
  if(path==='/api/tasks?limit=50')return reply({tasks:[
   {id:'active-task',desired:'STOPPED'},{id:'archived-task',desired:'ARCHIVED'}
  ]});
  if(path==='/api/connections?limit=50&archive=ALL')return reply({connections:[
   {id:'mysql',name:'MySQL',workspaceWrites:false},
   {id:'old-postgres',name:'Old PostgreSQL',archivedAt:'2026-12-13T00:00:00Z',workspaceWrites:true},
   {id:'opengauss',name:'openGauss',workspaceWrites:true}
  ]});
  return fallback(path,options);
 };
 try{
  await openAccounts(ui);
  const byId=id=>ui.d.getElementById(id);
  byId('account-section-roles').click();
  byId('feature-role-list').querySelector('.account-card-actions button').click();
  await flush();
  const row=permission=>ui.d.querySelector(`[data-feature-permission=${permission}]`).closest('.feature-grant-row');
  const write=row('WORKSPACE_WRITE_SUBMIT');
  assert.match(write.textContent,/执行自己已批准的变更/);
  assert.equal(ui.d.querySelector('[data-feature-permission=WORKSPACE_WRITE_EXECUTE]'),null);
  assert.doesNotMatch(byId('feature-role-list').textContent,/WORKSPACE_WRITE_EXECUTE/);
  const option=(container,id)=>container.querySelector(`input[data-picker-value="${id}"]`);
  assert.equal(option(write,'mysql').disabled,true);
  assert.match(option(write,'mysql').parentElement.textContent,/此数据库产品暂不支持受控变更/);
  assert.equal(option(write,'opengauss').checked,true);
  assert.equal(option(row('CONNECTION_READ'),'opengauss').checked,true);
  assert.equal(option(row('TASK_READ'),'active-task').checked,true);
  assert.doesNotMatch(byId('feature-grant-dialog').textContent,/old-postgres|Old PostgreSQL|archived-task/);
  assert.equal(ui.d.querySelector('[data-picker-value="old-postgres"],[data-picker-value="archived-task"]'),null);
  byId('language').click();await flush();
  assert.match(option(write,'mysql').parentElement.textContent,/product does not support approved changes/);
  byId('feature-grant-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.deepEqual(Object.fromEntries(saved.map(grant=>[grant.permission,grant.resourceIds])),
   Object.fromEntries(grants.map(grant=>[grant.permission,grant.resourceIds])));
 }finally{ui.dom.window.close();}
});

test('feature roles select individual functions and save without a connection identifier',async()=>{
 const ui=setup([]),fallback=ui.w.fetch;
 let posted;
 const accounts={mode:'MANAGED',authority:'LOCAL',revision:'feature-revision',
  users:[{id:'member',displayName:'值班',role:'MEMBER',enabled:true,taskIds:null}],roles:{},
  defaultRoles:[{id:'VIEWER',permissions:['TASK_READ']},{id:'MEMBER',permissions:[]}]};
 const reply=data=>({ok:true,status:200,json:async()=>data});
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/accounts')return reply(accounts);
  if(path==='/api/accounts/roles/ops'&&options.method==='PUT'){
   posted=JSON.parse(options.body);
   return reply({...accounts,roles:{ops:{name:posted.name,grants:posted.grants,members:posted.members}}});
  }
  return fallback(path,options);
 };
 try{
  await openAccounts(ui);
  const byId=id=>ui.d.getElementById(id);
  byId('account-section-roles').click();
  assert.match(byId('feature-role-list').querySelector('[data-system-role=VIEWER]').textContent,/查看者.*VIEWER.*同步任务/s);
  assert.match(byId('feature-role-list').querySelector('[data-system-role=MEMBER]').textContent,/成员.*初始无功能权限/s);
  assert.equal(byId('feature-role-list').querySelector('[data-system-role] button'),null);
  byId('feature-role-new').click();
  byId('feature-role-id').value='ops';
  byId('feature-role-name').value='当班审计';
  byId('feature-grant-scopes').querySelector('[data-feature-permission=AUDIT_READ]').click();
  byId('feature-role-members').querySelector('input[type=checkbox]').click();
  byId('feature-grant-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.deepEqual(posted,{expectedRevision:'feature-revision',name:'当班审计',members:['member'],
   grants:[{permission:'AUDIT_READ',scope:'ALL',resourceIds:[]}]});
  assert.match(byId('feature-role-list').textContent,/当班审计.*安全审计.*member/s);
  byId('account-section-users').click();
  byId('accounts-new').click();
  assert.deepEqual([...byId('account-role').options].map(option=>option.textContent),
   ['查看者','操作员','管理员','审计员','成员']);
  assert.equal(byId('account-create-role-options'),null);
  assert.equal(JSON.parse(byId('account-preview').textContent).roleIds,undefined);

 }finally{ui.dom.window.close();}
});

test('account filters and role assignment preserve role scopes and direct grants',async()=>{
 const ui=setup([]),fallback=ui.w.fetch;
 let posted;
 const pending={id:'org-1',displayName:'林新版',role:'MEMBER',enabled:true,taskIds:null,organizationEnrolled:true};
 const active={id:'org-2',displayName:'相邻账号',role:'MEMBER',enabled:true,taskIds:null,organizationEnrolled:true};
 const local={id:'local-1',displayName:'已有本地账号',role:'VIEWER',enabled:true,taskIds:null};
 const roles={audit:{name:'现场审计',members:[active.id],grants:[{permission:'AUDIT_READ',scope:'ALL',resourceIds:[]}]},
  detail:{name:'原文组',members:[],grants:[{permission:'AUDIT_DETAIL_READ',scope:'ALL',resourceIds:[]}]}};
 const accounts={mode:'MANAGED',authority:'LOCAL',revision:'account-membership-revision',users:[pending,active,local],roles};
 const reply=data=>({ok:true,status:200,json:async()=>data});
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/accounts')return reply(accounts);
  if(path==='/api/accounts/org-1/memberships'&&options.method==='PUT'){
   posted=JSON.parse(options.body);
   roles.audit.members.push(pending.id);
   roles.detail.members.push(pending.id);
   return reply(accounts);
  }
  return fallback(path,options);
 };
 try{
  await openAccounts(ui);
  const byId=id=>ui.d.getElementById(id),list=byId('accounts-list'),filter=byId('account-directory-filter');
  filter.value='PENDING';filter.dispatchEvent(new ui.w.Event('change'));
  assert.match(list.textContent,/林新版/);
  assert.doesNotMatch(list.textContent,/已有本地账号|相邻账号/);
  const search=byId('account-find');
  search.value='ORG-1';search.dispatchEvent(new ui.w.Event('input'));
  assert.match(list.textContent,/林新版/);
  [...list.querySelectorAll('button')].find(button=>button.textContent==='分配角色').click();
  for(const id of ['audit','detail'])byId('feature-grant-scopes').querySelector('input[value='+id+']').click();
  byId('feature-grant-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
  await flush();
  assert.deepEqual(posted,{expectedRevision:'account-membership-revision',roleIds:['audit','detail']});
  assert.match(list.textContent,/没有匹配的账号/);
  filter.value='ORGANIZATION';filter.dispatchEvent(new ui.w.Event('change'));
  assert.match(list.textContent,/现场审计.*原文组/s);
  assert.match(list.textContent,/合并后的范围.*查看原始 SQL 和结果.*角色 现场审计/s);
 }finally{ui.dom.window.close();}
});

test('a zero-permission member sees the welcome page and makes no data requests',async()=>{
 const ui=setup([]),fallback=ui.w.fetch;
 const attempted=[];
 ui.w.fetch=async(path,options)=>{
  if(path.startsWith('/api/')&&!['/api/session','/api/setup'].includes(path))attempted.push(path);
  const response=await fallback(path,options);
  if(path==='/api/session'&&response.ok){
   const session=await response.json();
   return {...response,json:async()=>({...session,id:'pending',displayName:'待授权账号',role:'MEMBER',managedNavigation:true,
    permissions:[],taskScope:[]})};
  }
  return response;
 };
 try{
  await login(ui);
  for(const menu of ['tasks','nodes','connections','query-workspace','adapters','accounts','audit','system-settings','operations'])
   assert(ui.d.getElementById(menu+'-nav').classList.contains('hidden'));
  assert(!ui.d.getElementById('access-welcome-view').classList.contains('hidden'));
  assert.match(ui.d.getElementById('session-info').textContent,/待授权账号/);
  assert.deepEqual(attempted,[]);
 }finally{ui.dom.window.close();}
});

test('a submit-only member can query and submit from the same editor while retaining the object tree',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 let intent=null;
 const submitted=[], queries=[], writeRequests=[];
 const connection={id:'local-gauss',name:'Local openGauss',workspaceWrites:true,revision:'r1',product:'OPENGAUSS'};
 const reply=(data,status=200)=>({ok:true,status,json:async()=>data});
 ui.w.eval(sqlWorkspaceScript);
 ui.w.eval(await readFile(new URL('workspace-writes.js',root),'utf8'));
 ui.w.fetch=async(path,options)=>{
  if(path.startsWith('/api/workspace-write-connections'))
   return reply({connections:[{...connection,actions:['WORKSPACE_WRITE_SUBMIT']}]});
  if(path.startsWith('/api/query-connections'))return reply({connections:[connection]});
  if(path.startsWith('/api/connections/local-gauss/query-profile?'))
   return reply({profile:{state:'ACTIVE',connectionRevision:'r1',profileRevision:'read-r1'}});
  if(path.startsWith('/api/connections/local-gauss/query-catalog?'))
   return reply({database:'postgres',relations:[{schema:'public',name:'stock',columns:[{name:'note',type:'TEXT'}]}]});
  if(path==='/api/connections/local-gauss/query'){
   queries.push(JSON.parse(options.body));
   return reply({columns:[{name:'note'}],rows:[['old']]});
  }
  if(path.startsWith('/api/v1/connections/local-gauss/write-target?'))
   return reply({database:'postgres',role:'SINK',username:'saved_account'});
  if(path.includes('/write-'))writeRequests.push(path);
  if(path==='/api/v1/connections/local-gauss/write-intents/intent')return reply(intent);
  if(path==='/api/v1/connections/local-gauss/write-intents?limit=20')return reply({intents:intent?[intent]:[]});
  if(path==='/api/v1/connections/local-gauss/write-intents'&&options?.method==='POST'){
   submitted.push(options.body);
   intent={id:'intent',version:1,proposer:'submitter',canApprove:true,state:'PROPOSED',
    reviewedSql:{operation:'UPDATE',database:'postgres',sql:JSON.parse(options.body).sql}};
   return reply(intent,201);
  }
  const response=await fallback(path,options);
  if(path==='/api/session'&&response.ok){
   const session=await response.json();
   return reply({...session,id:'submitter',role:'MEMBER',managedNavigation:true,
    permissions:['WORKSPACE_WRITE_SUBMIT','WORKSPACE_READ'],connectionQueryAvailable:true,workspaceWritesAvailable:true,taskScope:[]});
  }
  return response;
 };
 try{
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  assert(!byId('query-workspace-view').classList.contains('hidden'));
  assert.equal(byId('workspace-writes-panel'),null);
  const editor=byId('sql-input'), workspace=byId('sql-query-workspace');
  assert.equal(editor.closest('#sql-query-workspace'),workspace);
  assert.equal(byId('sql-connection').value,'local-gauss');
  const schema=byId('sql-object-tree').querySelector('[data-sql-kind=SCHEMA]');
  schema.open=true;
  schema.dispatchEvent(new ui.w.Event('toggle'));
  await flush();
  assert.match(byId('sql-object-tree').textContent,/stock/);
  assert.equal(byId('sql-write-settings'),null);
  assert.equal(byId('sql-workspace-changes').hidden,false);
  assert.equal(byId('sql-workspace-changes').textContent,'变更记录');
  editor.value='SELECT note FROM public.stock';
  byId('sql-execute').click();await flush();
  assert.equal(queries[0].sql,editor.value);
  assert.match(byId('sql-results').textContent,/old/);
  const draft="UPDATE public.stock SET note='new' WHERE id=9223372036854775807 AND note='old'";
  editor.value=draft;
  editor.focus();
  editor.setSelectionRange(3,7);
  await ui.w.RivomeshConfiguration.refresh();
  assert.equal(ui.d.activeElement,editor);
  assert.deepEqual([editor.selectionStart,editor.selectionEnd],[3,7]);
  editor.setSelectionRange(editor.value.length,editor.value.length);
  byId('sql-execute').click();await flush();
  const preview=ui.d.querySelector('.workspace-editor-preview');
  assert(preview.open);
  assert.equal(preview.querySelector('pre').textContent,draft);
  assert.match(preview.textContent,/Local openGauss.*postgres/s);
  assert.equal(submitted.length,0);
  preview.querySelector('[data-writing-label=writingClose]').click();await flush();
  assert.equal(submitted.length,0);
  assert.equal(editor.value,draft);
  byId('sql-execute').click();await flush();
  ui.d.querySelector('.workspace-editor-preview [data-writing-label=writingSubmit]').click();await flush();
  assert.deepEqual(submitted.map(JSON.parse),[{expectedRevision:'r1',sql:draft,database:'postgres'}]);
  assert.deepEqual(writeRequests,['/api/v1/connections/local-gauss/write-intents']);
  assert.match(byId('sql-change-status').textContent,/已提交审批.*intent/);
  const view=byId('sql-change-status').querySelector('button');
  assert.equal(view.textContent,'查看申请');
  view.click();await flush();
  const panel=byId('workspace-writes-panel');
  assert(panel.closest('dialog').open);
  assert.equal(panel.querySelector('details').open,true);
  assert.match(panel.textContent,/待审批/);
  assert.equal(panel.querySelector('pre').textContent,draft);
  assert.equal(panel.querySelector('[data-writing-label=writingApprove],[data-writing-label=writingExecute]'),null);
  assert.equal(writeRequests.at(-1),'/api/v1/connections/local-gauss/write-intents/intent');
  panel.closest('dialog').querySelector('[data-writing-label=writingClose]').click();
  byId('sql-workspace-changes').click();await flush();
  assert.match(byId('workspace-writes-panel').textContent,/待审批/);
  assert.equal(editor.closest('#sql-query-workspace'),workspace);
  assert.equal(queries.length,1);
 }finally{ui.dom.window.close();}
});

for (const native of [true,false]) test('administrators can open change records with '
  + (native ? 'native SQL' : 'only write routing'),async()=>{
 const ui=setup([]),fallback=ui.w.fetch;
 const connection={id:'orders',name:'Orders',product:'POSTGRESQL',workspaceWrites:true,revision:'r1',roles:{SOURCE:{}}};
 const reply=data=>({ok:true,status:200,json:async()=>data});
 ui.w.eval(sqlWorkspaceScript);
 ui.w.eval(await readFile(new URL('workspace-writes.js',root),'utf8'));
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/connection-products')return reply([{id:'POSTGRESQL',nativeSql:true}]);
  if(path.startsWith(native?'/api/v1/connections?':'/api/connections?'))return reply({connections:[connection]});
  if(path.startsWith('/api/v1/connections/orders/sql-databases?'))return reply({databases:[]});
  if(path.startsWith('/api/v1/connections/orders/write-intents?'))return reply({intents:[]});
  const response=await fallback(path,options);
  if(path==='/api/session'&&response.ok)return reply({...await response.json(),sqlWorkspaceAvailable:native,workspaceWritesAvailable:true});
  return response;
 };
 try{
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  byId('query-workspace-nav').click();await flush();
  const editor=byId('sql-input');
  editor.value='SELECT 1';
  assert.equal(editor.closest('.sql-workspace-layout').classList.contains('hidden'),false);
  assert.equal(byId('sql-workspace-changes').hidden,false);
  assert.equal(byId('sql-write-settings'),null);
  byId('sql-workspace-changes').click();await flush();
  assert.equal(byId('workspace-writes-title').textContent,'变更记录');
  assert.equal(byId('workspace-writes-panel').querySelector('[data-writing-label=writingProfile]'),null);
  byId('workspace-writes-panel').closest('dialog').querySelector('[data-writing-label=writingClose]').click();
  assert.equal(editor.value,'SELECT 1');
  assert.equal(editor.closest('#sql-query-workspace'),byId('sql-query-workspace'));
 }finally{ui.dom.window.close();}
});

for(const cluster of [false,true])test('delegated task and connection creation use scoped controls ('+(cluster?'Ratis':'standalone')+')',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 const posts=[];
 ui.w.fetch=async(path,options={})=>{
  const reply=data=>({ok:true,status:200,json:async()=>data});
  if(path==='/api/session'){
   const response=await fallback(path,options);
   if(!response.ok)return response;
   return reply({...await response.json(),managedNavigation:true,permissions:[],taskScope:[],
    delegatedTaskCreateAvailable:true,delegatedTaskCluster:cluster,connectionStatusAvailable:true,connectionCreateAvailable:true});
  }
  if(path.startsWith('/api/task-connection-options'))return reply({connections:[
   {id:'orders',name:'Orders',product:cluster?'POSTGRESQL':'MYSQL',revision:'source-revision',roles:['SOURCE'],publicationRequired:cluster,
    ...(cluster?{streamingTargets:{POSTGRESQL:['SNAPSHOT_AND_INCREMENTAL','INCREMENTAL_ONLY']}}:{})},
   {id:'warehouse',name:'Warehouse',product:'POSTGRESQL',revision:'sink-revision',roles:['SINK']}
  ],next:null,...(cluster?{executors:[{id:'node-b'}]}:{})});
  if(path==='/api/connection-products')return reply([{id:'POSTGRESQL',roles:[{role:'SINK'}]}]);
  if(path.startsWith('/api/connection-status'))return reply({connections:[],next:null});
  if(options.method==='POST'&&['/api/tasks/delegated','/api/connections'].includes(path)){
   posts.push({path,body:JSON.parse(options.body),header:options.headers['X-Request-ID']});
   return reply({id:posts.at(-1).body.id});
  }
  return fallback(path,options);
 };
 try{
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  assert(!byId('tasks-nav').classList.contains('hidden'));
  assert(!byId('connections-nav').classList.contains('hidden'));
  assert(byId('import-task').classList.contains('hidden'));
  assert(byId('query-workspace-nav').classList.contains('hidden'));
  assert(!byId('new-task').disabled);
  byId('new-task').click();await flush();
  const taskForm=byId('delegated-task-form');
  const [id,sourceScope,publication,targetScope]=taskForm.querySelectorAll('input:not([type=search])');
  const {tables,syncMode}=taskForm.elements;
  assert.equal(publication.disabled,!cluster);
  assert.equal(syncMode.options.length,cluster?3:1);
  if(cluster){
   publication.value='reporting_stock';
   syncMode.value='INCREMENTAL_ONLY';
   syncMode.dispatchEvent(new ui.w.Event('change',{bubbles:true}));
   const baseline=[...taskForm.querySelectorAll('p')].find(node=>node.textContent.includes('核对基线'));
   assert.ok(baseline&&!baseline.hidden);
   tables.value='invoice\ninvoice';
   taskForm.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
   assert.equal(posts.length,0);
   syncMode.value='SNAPSHOT_AND_INCREMENTAL';
  }
  [id.value,sourceScope.value,tables.value,targetScope.value]=['orders_daily','orders',cluster?'invoice\nshipment':'invoice','reporting'];
  {
   const wizard=taskForm,next=wizard.closest('dialog').querySelector('.dialog-footer .primary');
   assert.equal(wizard.querySelectorAll('.connection-product-toggle').length,2);
   next.click();next.click();
   assert.match(wizard.querySelector('.wizard-plan-summary').textContent,/orders/i);
   assert.equal(wizard.querySelector('[aria-current=step]'),wizard.querySelector('.steps').lastChild);
  }
  taskForm.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  byId('connections-nav').click();await flush();
  assert(!byId('connection-create').disabled);
  byId('connection-create').click();await flush();
  const connectionForm=byId('connection-delegated-form');
  const [name,connectionId,,endpoint]=connectionForm.querySelectorAll('input:not([type=search])');
  [name.value,connectionId.value,endpoint.value]=['Reporting','reporting','jdbc:postgresql://db.example/reporting'];
  connectionForm.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.deepEqual(posts.map(({path,body})=>({path,body})),[
   {path:'/api/tasks/delegated',body:{id:'orders_daily',source:{id:'orders',revision:'source-revision'},
    target:{id:'warehouse',revision:'sink-revision'},sourceScope:'orders',targetScope:'reporting',
    ...(cluster?{ownerNodeId:'node-b',sourcePublication:'reporting_stock',tables:['invoice','shipment'],syncMode:'SNAPSHOT_AND_INCREMENTAL'}:{table:'invoice'})}},
   {path:'/api/connections',body:{id:'reporting',name:'Reporting',product:'POSTGRESQL',
    endpoint:'jdbc:postgresql://db.example/reporting',username:'',roles:{SINK:{}}}}
  ]);
  assert(posts.every(row=>typeof row.header==='string'&&row.header.length>=8));
 }finally{ui.dom.window.close();}
});

test('session policy managers see only the browser session settings tab',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 const reads=[];
 ui.w.fetch=async(path,options={})=>{
  const reply=data=>({ok:true,status:200,json:async()=>data});
  if(path==='/api/session'){
   const response=await fallback(path,options);
   if(!response.ok)return response;
   return reply({...await response.json(),managedNavigation:true,permissions:['SESSION_POLICY_MANAGE'],taskScope:[]});
  }
  reads.push(path);
  if(path==='/api/session/settings')return reply({revision:'fixture',rememberBrowser:true,idleSeconds:900,
   absoluteSeconds:3600,editable:true});
  return fallback(path,options);
 };
 try{
  await login(ui);await flush();
  const byId=id=>ui.d.getElementById(id);
  assert(!byId('system-settings-nav').classList.contains('hidden'));
  for(const section of ['accounts','nodes','audit','connections','tasks','query-workspace'])
   assert(byId(section+'-nav').classList.contains('hidden'));
  assert(byId('settings-tab-runtime').hidden);
  assert(byId('settings-tab-organization').hidden);
  assert.equal(byId('settings-tab-session').getAttribute('aria-selected'),'true');
  assert.equal(byId('accounts-sessions-form').elements.idleSeconds.value,'900');
  assert(byId('accounts-sessions-revoke').classList.contains('hidden'));
  assert(reads.includes('/api/session/settings'));
  assert(!reads.some(path=>path.startsWith('/api/accounts')||path.startsWith('/api/oidc/settings')));
 }finally{ui.dom.window.close();}
});

test('a session revoker opens only the revoke form and submits the checked directory revision',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,requests=[];
 const reply=body=>({ok:true,status:200,json:async()=>body});
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   if(!response.ok)return response;
   return reply({...await response.json(),managedNavigation:true,permissions:['SESSION_REVOKE_ALL'],taskScope:[]});
  }
  requests.push({path,...options});
  if(path==='/api/session/revocation')return reply(options.method==='POST'?{status:'REVOKED'}:{editable:true,revision:'directory-r1'});
  return fallback(path,options);
 };
 try{
  await login(ui);await flush();
  const form=ui.d.getElementById('accounts-sessions-revoke');
  assert(!form.classList.contains('hidden'));
  assert(ui.d.getElementById('accounts-sessions-form').classList.contains('hidden'));
  assert(ui.d.getElementById('settings-tab-organization').hidden);
  form.elements.confirm.checked=true;
  form.dispatchEvent(new ui.w.Event('submit',{cancelable:true,bubbles:true}));await flush();
  const posted=requests.find(row=>row.method==='POST');
  assert.equal(posted.path,'/api/session/revocation');
  assert.deepEqual(JSON.parse(posted.body),{expectedRevision:'directory-r1'});
  assert(!requests.some(row=>row.path.startsWith('/api/accounts')||row.path==='/api/session/settings'));
 }finally{ui.dom.window.close();}
});

test('stopped task controls submit only changed tuning fields through the scoped route',async()=>{
 const task={id:'scoped-tuning',formatVersion:1,revision:'task-r1',desired:'STOPPED',workerState:'STOPPED',
  status:{},operations:[],destinations:[],tuning:{chunkSize:1000,pollIntervalMillis:200,journalMaxBytes:1073741824}};
 for(const role of ['VIEWER','OPERATOR']){
  const ui=setup([task],role),fallback=ui.w.fetch,writes=[];
  ui.w.fetch=async(path,options={})=>{
   if(path==='/api/tasks/scoped-tuning/tuning'){
    writes.push(JSON.parse(options.body));return{ok:true,status:200,json:async()=>task};
   }
   return fallback(path,options);
  };
  try{
   await login(ui);
   const button=ui.d.querySelector('[data-task-tuning]');
   assert.equal(Boolean(button),role==='OPERATOR');
   if(!button)continue;
   button.click();
   const form=ui.d.getElementById('task-tuning-form');
   form.querySelector('input').value='512';
   form.dispatchEvent(new ui.w.Event('submit',{cancelable:true,bubbles:true}));await flush();
   assert.deepEqual(writes,[{expectedRevision:'task-r1',tuning:{chunkSize:512}}]);
  }finally{ui.dom.window.close();}
 }
});

test('account and role directories have one creation entry each and create an account in a dialog',async()=>{
 const ui=setupAccounts(),fallback=ui.w.fetch;
 ui.w.fetch=async(path,options={})=>{
  const result=await fallback(path,options);
  if(path!=='/api/accounts'||options.method)return result;
  return {...result,json:async()=>({...await result.json(),roles:{
   ops:featureRole('Tasks','TASK_READ',['orders']), analyst:featureRole('Reports','WORKSPACE_READ',['reports'])
  }})};
 };
 try{
  await openAccounts(ui);
  const byId=id=>ui.d.getElementById(id);
  byId('accounts-new').click();
  assert.equal(byId('account-dialog').open,true);
  assert.equal(byId('account-dialog').contains(byId('account-form')),true);
  byId('account-generate').click();
  byId('account-dialog').dispatchEvent(new ui.w.Event('cancel',{cancelable:true}));
  assert.equal(byId('account-dialog').open,false);
  assert.equal(byId('account-token').value,'');
  byId('account-section-roles').click();
  assert.equal(byId('account-directory').classList.contains('hidden'),true);
  assert.equal(byId('feature-roles').classList.contains('hidden'),false);
  assert.equal(byId('task-role-new'),null);
  assert.equal(byId('workspace-role-new'),null);
  assert.equal(byId('feature-role-list').querySelectorAll('.account-card').length,2);
  assert.equal(byId('feature-role-new').disabled,false);
 }finally{ui.dom.window.close();}
});

test('credential rotation uses the granted JDBC role and redacted revision',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,requests=[];
 const reply=body=>({ok:true,status:200,json:async()=>body});
 const entry={id:'reporting',name:'Reporting',product:'POSTGRESQL',roles:['SOURCE','SINK'],
  status:'UNTESTED',credentialRevision:'connection-r1'};
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   if(!response.ok)return response;
   return reply({...await response.json(),managedNavigation:true,permissions:[],taskScope:[],connectionStatusAvailable:true});
  }
  if(path.startsWith('/api/connection-status'))return reply({connections:[entry],next:null});
  if(path==='/api/connections/reporting/credentials'){
   requests.push({method:options.method,body:JSON.parse(options.body)});return reply(entry);
  }
  return fallback(path,options);
 };
 try{
  await login(ui);await flush();
  ui.d.querySelector('[data-connection-action=rotate-credential]').click();
  const form=ui.d.getElementById('connection-rotation-form');
  assert.equal(form.querySelector('select'),null);
  const password=form.querySelector('input');
  assert.equal(password.type,'password');
  password.value='test-only-rotation';
  form.dispatchEvent(new ui.w.Event('submit',{cancelable:true,bubbles:true}));await flush();
  assert.deepEqual(requests,[{method:'PUT',body:{expectedRevision:'connection-r1',credential:'test-only-rotation'}}]);
 }finally{ui.dom.window.close();}
});

test('connection delegates can test from an authorized node and patch only role defaults',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,requests=[];
 const reply=body=>({ok:true,status:200,json:async()=>body});
 const entry={id:'reports',name:'Reports',product:'POSTGRESQL',roles:['SOURCE','SINK'],status:'UNTESTED',
  probeRevision:'revision-1',probeRoles:['SINK'],configurationRevision:'revision-1',
  configurationRoles:{SINK:{businessSchema:'reporting',managementSchema:''}}};
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   if(!response.ok)return response;
   return reply({...await response.json(),managedNavigation:true,permissions:[],taskScope:[],connectionStatusAvailable:true});
  }
  if(path.startsWith('/api/connection-status'))return reply({connections:[entry],next:null,probeExecutors:[{id:'node-b'}]});
  if(path.startsWith('/api/connections/reports/')){
   requests.push({path,method:options.method,body:JSON.parse(options.body)});
   return reply({...entry,revision:'revision-1',status:'REACHABLE',lastTest:{revision:'revision-1',role:'SINK',
    nodeId:'node-b',status:'REACHABLE',code:'CONNECTION_REACHABLE',observedAt:'2026-12-01T01:02:03Z'}});
  }
  return fallback(path,options);
 };
 try{
  await login(ui);await flush();
  const selector=ui.d.getElementById('connection-probe-executor');
  selector.value='node-b';
  selector.dispatchEvent(new ui.w.Event('change',{bubbles:true}));
  ui.d.querySelector('[data-connection-action=test-SINK]').click();await flush();
  ui.d.querySelector('[data-connection-action=role-settings]').click();
  const form=ui.d.getElementById('connection-role-settings-form');
  form.elements.businessSchema.value='';
  form.elements.managementSchema.value='receipt_data';
  form.dispatchEvent(new ui.w.Event('submit',{cancelable:true,bubbles:true}));await flush();
  assert.deepEqual(requests,[
   {path:'/api/connections/reports/test',method:'POST',body:{expectedRevision:'revision-1',role:'SINK',executorNodeId:'node-b'}},
   {path:'/api/connections/reports/role-settings',method:'PUT',body:{expectedRevision:'revision-1',role:'SINK',
    settings:{businessSchema:null,managementSchema:'receipt_data'}}}
  ]);
  assert.equal(ui.d.querySelector('[data-connection-action=browse]').disabled,true);
  assert.equal(ui.d.querySelector('[data-connection-action=edit]').disabled,true);
 }finally{ui.dom.window.close();}
});

test('the unified role form preserves retained task IDs outside the current catalog',async()=>{
 const ui=setupAccounts(),fallback=ui.w.fetch,writes=[];
 const role=featureRole('Imported role','TASK_READ',['orders']);
 ui.w.fetch=async(path,options={})=>{
  if(options.method==='PUT')writes.push({path,body:JSON.parse(options.body)});
  const result=await fallback(path,options);
  if(!path.startsWith('/api/accounts'))return result;
  return {...result,json:async()=>({...await result.json(),formatVersion:2,roles:{imported:role}})};
 };
 try{
  await openAccounts(ui);
  ui.d.getElementById('account-section-roles').click();
  ui.d.querySelector('#feature-role-list button').click();
  ui.d.getElementById('feature-grant-form').dispatchEvent(new ui.w.Event('submit',{cancelable:true,bubbles:true}));
  await flush();
  assert.deepEqual(writes,[{path:'/api/accounts/roles/imported',body:{expectedRevision:'accounts-1',name:'Imported role',members:[],
   grants:[{permission:'TASK_READ',scope:'SELECTED',resourceIds:['orders']}]}}]);
 }finally{ui.dom.window.close();}
});

test('each single feature grant opens just the matching console menu',async()=>{
 const menus=[
  ['tasks-nav','TASK_READ'],['nodes-nav','NODE_READ'],['connections-nav','CONNECTION_READ'],
  ['query-workspace-nav','WORKSPACE_READ'],['query-workspace-nav','WORKSPACE_WRITE_DIRECT'],
  ['adapters-nav','CONNECTORS_READ'],['accounts-nav','ACCOUNT_MEMBERSHIP_MANAGE'],
  ['audit-nav','AUDIT_READ'],['system-settings-nav','SESSION_POLICY_MANAGE'],['operations-nav','GUIDE_READ'],
 ];
 for(const [expected,permission] of menus){
  const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
  ui.w.fetch=async(path,options)=>{
   if(path.startsWith('/api/connection-status')||path.startsWith('/api/query-connections'))
    return {ok:true,status:200,json:async()=>({connections:[],next:null})};
   if(path.startsWith('/api/audit'))return {ok:true,status:200,json:async()=>auditPage(0,0,null)};
   const reply=await fallback(path,options);
   if(path!=='/api/session'||!reply.ok)return reply;
   const session=await reply.json();
   return {ok:true,status:200,json:async()=>({...session,managedNavigation:true,permissions:[permission],
    connectionStatusAvailable:expected==='connections-nav',connectionQueryAvailable:permission==='WORKSPACE_READ',
    workspaceWritesAvailable:permission==='WORKSPACE_WRITE_DIRECT'})};
  };
  try{
   await login(ui);
   const visible=[...new Set(menus.map(([id])=>id))].filter(id=>!ui.d.getElementById(id).classList.contains('hidden'));
   assert.deepEqual(visible,[expected],permission);
  }finally{ui.w.close();}
 }
});

test('tenant home translates workspace navigation before the SQL module loads',async()=>{
 const ui=setup([],'MEMBER'),original=ui.w.fetch,el=id=>ui.d.getElementById(id);
 let taskRequests=0;
 const reply=data=>({ok:true,status:200,json:async()=>data});
 try{
  ui.w.fetch=async(path,options)=>{
   if(path==='/api/tenants/default/tasks'){taskRequests++;return reply({tenantId:'default',revision:'rev',tasks:[]});}
   const result=await original(path,options);
   if(path!=='/api/session'||!result.ok)return result;
   return reply({...await result.json(),permissions:[],connectionStatusAvailable:true,tenantChoices:[{id:'default',name:'Default',revision:'rev',queryAvailable:true,taskMenuAvailable:false,connectionMenuAvailable:false}]});
  };
  await login(ui);
  assert.equal(taskRequests,0);
  for(const id of ['tasks-nav','connections-nav']){
   assert.ok(el(id).classList.contains('hidden'));
   el(id).click();
  }
  assert.equal(el('query-workspace-view').classList.contains('hidden'),false);
  const nav=el('query-workspace-nav');
  assert.equal(nav.classList.contains('hidden'),false);
  assert.equal(nav.textContent,'数据工作区');
  el('language').click();
  assert.equal(nav.textContent,'Data workspace');
  el('language').click();
  assert.equal(nav.textContent,'数据工作区');
 }finally{ui.w.close();}
});

test('tenant directory replaces live subscriptions and rejects late notices from the previous tenant',async()=>{
 const ui=setup([],'MEMBER'),original=ui.w.fetch,el=id=>ui.d.getElementById(id);
 const streams=new Map(),read=[];
 const reply=data=>({ok:true,status:200,json:async()=>data});
 const choices=['north','south'].map(id=>({id,name:id,revision:id+'-rev',workspaceWritesAvailable:id==='south'}));
 try{
  ui.w.TextDecoderStream=TextDecoderStream;
  Object.defineProperty(ui.d,'hidden',{value:false});
  ui.w.confirm=()=>true;
  ui.w.RivomeshWorkspaceWrites={stateLabel:state=>state,reset(){},close(){},render(){}};
  ui.w.fetch=async(path,options={})=>{
   if(path==='/api/session'){
    const result=await original(path,options);
    return result.ok?reply({...await result.json(),permissions:[],realtime:true,webSocket:false,tenantChoices:choices}):result;
   }
   if(!path.startsWith('/api/tenants/'))return original(path,options);
   const tenantId=path.split('/')[3],revision=tenantId+'-rev';
   if(path.endsWith('/realtime?revision='+revision)){
    return new Response(new ReadableStream({start(controller){streams.set(tenantId,{controller,signal:options.signal});}}),
     {headers:{'Content-Type':'text/event-stream'}});
   }
   assert.equal(options.headers['X-Authorization-Revision'],revision);
   if(path.endsWith('/tasks'))return reply({tenantId,revision,tasks:[]});
   if(path.endsWith('/notifications/read')){
    read.push(tenantId);
    return reply({seen:JSON.parse(options.body).keys});
   }
   throw Error(path);
  };
  await login(ui);
  const select=async id=>{el('tenant-select').value=id;el('tenant-select').dispatchEvent(new ui.w.Event('change'));await flush();};
  const frame=async id=>{
   const inbox=[{connectionId:id,id:'change',proposer:id,state:'PROPOSED',proposedAt:'2026-01-01T00:00:00Z'}];
   streams.get(id).controller.enqueue(new TextEncoder().encode('data: '+JSON.stringify({inbox,seen:[]})+'\n\n'));await flush();
  };
  assert.equal(streams.size,0);
  el('tenant-trigger').click();
  assert.equal(el('tenant-menu').hidden,false);
  el('tenant-menu').firstChild.click();await flush();
  assert.equal(el('tenant-menu').hidden,true);
  assert.equal(el('tenant-current').textContent,'north');
  assert.equal(el('inbox-toggle').hidden,false);
  await frame('north');
  el('inbox-toggle').click();el('inbox-read').click();await flush();
  assert.deepEqual(read,['north']);
  await select('south');
  assert.equal(streams.get('north').signal.aborted,true);
  assert.equal(el('inbox-toggle').hidden,false);
  assert.equal(el('inbox-toggle').textContent,'消息通知');
  assert.equal(el('inbox-dialog').open,false);
  await frame('south');await frame('north');
  assert.equal(el('inbox-toggle').textContent,'消息通知 · 1');
  el('inbox-toggle').click();
  assert.match(el('inbox-items').textContent,/south/);
  assert.doesNotMatch(el('inbox-items').textContent,/north/);
 }finally{for(const stream of streams.values())stream.controller.close();ui.w.close();}
});

test('live approval inbox deduplicates frames, resolves the authorized connection and clears handled items',async()=>{
 const ui=setup(),original=ui.w.fetch;
 let stream,opened;
 try{
  ui.w.TextDecoderStream=TextDecoderStream;
  Object.defineProperty(ui.d,'hidden',{value:false});
  ui.w.RivomeshWorkspaceWrites={stateLabel:state=>state,openIntent:(entry,id)=>{opened=[entry.name,id];},render(){},reset(){}};
  ui.w.fetch=async(path,options)=>{
   if(path==='/api/realtime'){
    assert.equal(options.headers['X-CSRF-Token'],'test-csrf');
    return new Response(new ReadableStream({start(controller){stream=controller;}}),{headers:{'Content-Type':'text/event-stream'}});
   }
   if(path==='/api/notifications/read'){
    assert.equal(options.method,'POST');
    assert.deepEqual(JSON.parse(options.body),{keys:['change@PROPOSED']});
    return {ok:true,json:async()=>({seen:['change@PROPOSED']})};
   }
   if(path.startsWith('/api/workspace-write-connections?'))return{ok:true,json:async()=>({connections:[{id:'orders',name:'Warehouse'}]})};
   const reply=await original(path,options);
   return path==='/api/session'&&reply.ok?{...reply,json:async()=>({...await reply.json(),workspaceWritesAvailable:true,realtime:true})}:reply;
  };
  await login(ui);
  const frame=(inbox,seen=[],faults=[],offline=[],certificates=[])=>stream.enqueue(new TextEncoder().encode('data: '+JSON.stringify({inbox,seen,faults,offline,certificates})+'\n\n'));
  const notice={connectionId:'orders',id:'change',proposer:'other',state:'PROPOSED',proposedAt:'2026-01-01T00:00:00Z'};
  frame([notice]);frame([notice]);await flush();
  const toggle=ui.d.querySelector('#inbox-toggle');
  assert.equal(toggle.textContent,'消息通知 · 1');
  toggle.click();
  assert.equal(ui.d.querySelectorAll('#inbox-items button').length,1);
  ui.d.querySelector('#inbox-items button').click();await flush();
  assert.deepEqual(opened,['Warehouse','change']);
  frame([notice],['change@PROPOSED']);await flush();assert.equal(toggle.textContent,'消息通知');
  frame([],[],['sync-1']);await flush();toggle.click();
  assert.equal(ui.d.querySelector('#inbox-items button').textContent,'任务异常 · sync-1');
  frame([],[],[],['worker-b'],[{name:'root.crt',version:1,expiresAt:'2020-01-01'}]);await flush();
  assert.match(ui.d.querySelector('#inbox-items').textContent,/节点离线 · worker-b.*CA 已过期 · root.crt/);
  frame([]);await flush();
  assert.equal(ui.d.querySelector('#inbox-items').textContent,'暂无通知');
 }finally{stream?.close();ui.dom.window.close();}
});

test('automatic DDL recovery displays row verification and prevents duplicate resume',async()=>{
 const task={id:'recover',revision:'rev',desired:'RUNNING',workerState:'ERROR',workerSlotOccupied:false,
  status:{run_state:'ERROR',error_count:7,error_code:'GAUSSDB_DDL_REQUIRES_PLAN'},operations:[],
  schemaReplay:{state:'ACTIVE',stage:'VERIFY_ROWS',attempt:2,startedAt:Date.now()-61000}};
 const ui=setup([task]);try{
  await login(ui);
  const detail=ui.d.querySelector('#task-detail');
  assert.match(detail.textContent,/自动恢复中/);
  assert.match(detail.textContent,/核对订阅范围内的行变更 · 第 2 次/);
  assert.doesNotMatch(detail.textContent,/Worker 槽位已释放|源端已阻断/);
  assert.ok(detail.querySelector('[data-task-action="RESUME"]').disabled);
  assert.ok(detail.querySelector('.task-progress-track.flowing:not(.measured)'));
 }finally{ui.dom.window.close();}
});

test('blocked automatic recovery shows the verification failure and releases resume',async()=>{
 const task={id:'blocked',revision:'rev',desired:'RUNNING',workerState:'ERROR',workerSlotOccupied:false,
  status:{run_state:'ERROR',error_count:7,error_code:'GAUSSDB_DDL_REQUIRES_PLAN'},operations:[],
  schemaReplay:{state:'BLOCKED',code:'GAUSSDB_DDL_ROW_XID_MISMATCH',stages:[{stage:'READ_DDL',start:1000},{stage:'VERIFY_ROWS',start:3100}],finishedAt:5200}};
 const ui=setup([task]);try{
  await login(ui);
  const detail=ui.d.querySelector('#task-detail');
  assert.match(detail.textContent,/自动恢复受阻/);
  assert.match(detail.textContent,/GAUSSDB_DDL_ROW_XID_MISMATCH/);
  assert.match(detail.textContent,/读取源端结构变更 2.1s → 核对订阅范围内的行变更 2.1s/);
  assert.equal(detail.querySelector('[data-task-action="RESUME"]').disabled,false);
  assert.equal(detail.querySelector('[data-replay-start]'),null);
 }finally{ui.dom.window.close();}
});

test('tenant recovery and validation use the selected tenant, subscription and generation',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,requests=[];
 const prefix='/api/tenants/north/tasks',reply=data=>({ok:true,json:async()=>data});
 const task={id:'orders',sourceType:'MYSQL',formatVersion:1,desired:'PAUSED',workerState:'STOPPED',
  connectionBindings:{source:{id:'source'},targets:{pg:{id:'sink'}}},revision:'r1',canDiagnose:true,statusAvailable:true,operations:[],
  destinations:[{id:'pg',product:'POSTGRESQL',consistency:'TRANSACTIONAL'}],
  status:{run_state:'PAUSED',subscriptions:[{id:'pg',state:'PAUSED',errorGeneration:17,failurePhase:'TARGET_APPLY'}]}};
 ui.w.confirm=()=>true;
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return reply({...await response.json(),permissions:[],recoveryReview:true,recoverySkip:true,
    tenantChoices:[{id:'north',name:'North',revision:'n1',tenantAdministrator:true}]});
  }
  if(!path.includes('/tasks'))return fallback(path,options);
  requests.push({path,options});
  assert.equal(options.headers['X-Authorization-Revision'],'n1');
  if(path===prefix||path===prefix+'/orders')return reply({tenantId:'north',revision:'n1',tasks:[task]});
  if(path===prefix+'/orders/validations?limit=20')return reply({reports:[]});
  if(path===prefix+'/orders/actions')return reply({});
  throw new Error('Unexpected route '+path);
 };
 try{
  await login(ui);ui.d.querySelector('#tenant-tasks .task-card').click();await flush();
  const root=ui.d.querySelector('#tenant-detail');
  assert.ok(root.querySelector('.recovery-ledger'));
  root.querySelector('[data-validation-catalog=open]').click();await flush();
  assert.ok(requests.some(row=>row.path===prefix+'/orders/validations?limit=20'));
  root.querySelector('[data-resume-target=pg]').click();ui.d.getElementById('task-confirm-apply').click();await flush();
  const call=requests.find(row=>row.path===prefix+'/orders/actions');
  assert.deepEqual(JSON.parse(call.options.body),{action:'RESUME_TARGET',expectedRevision:'r1',subscriptionId:'pg',errorCount:17});
  assert.ok(requests.every(row=>row.path.startsWith(prefix)));
 }finally{ui.w.close();}
});

test('tenant admin opens configuration, history and DDL approval inside the owning tenant',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,requests=[];
 const prefix='/api/tenants/north/tasks',reply=data=>({ok:true,json:async()=>data});
 const task={id:'orders',sourceType:'GAUSSDB',formatVersion:1,desired:'RUNNING',workerState:'ERROR',
  connectionBindings:{source:{id:'source'},targets:{pg:{id:'sink'}}},revision:'r1',canDiagnose:true,statusAvailable:true,operations:[],destinations:[],
  status:{run_state:'ERROR',error_stage:'SOURCE_DDL',error_code:'GAUSSDB_DDL_REQUIRES_PLAN'}};
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return reply({...await response.json(),permissions:[],
    tenantChoices:[{id:'north',name:'North',revision:'n1',tenantAdministrator:true}]});
  }
  if(path==='/api/tenants/north/wizard-connections?limit=50')return reply({connections:[
   {id:'events',name:'Events',product:'KAFKA',roles:{SINK:{}},revision:'v2'}]});
  if(!path.includes('/tasks'))return fallback(path,options);
  requests.push({path,options});
  assert.equal(options.headers['X-Authorization-Revision'],'n1');
  if(path===prefix||path===prefix+'/orders')return reply({tenantId:'north',revision:'n1',tasks:[task]});
  if(path===prefix+'/orders/configuration/validate')return reply({changedPaths:['/chunkSize'],migrationRequired:false});
  if(path===prefix+'/orders/configuration'||path===prefix+'/orders/configuration/connections')return reply({revision:'r1',versions:[{version:'v42',actorId:'owner'}],
   config:{formatVersion:1,pipelineId:'orders',connectionBindings:task.connectionBindings,source:{type:'GAUSSDB'},targets:[{id:'pg',product:'POSTGRESQL'}],chunkSize:500}});
  if(path===prefix+'/orders/capture-recovery')return reply({actions:[],affectedSubscriptions:['pg'],
   sourceAdmission:'GAUSSDB_SOURCE_PROBE_DEFERRED',errorGeneration:4,gaussDdlReviewAvailable:true});
  if(path===prefix+'/orders/gauss-ddl/review'&&requests.filter(r=>r.path===path).length===1)
   return reply({reviewPending:true});
  if(path===prefix+'/orders/gauss-ddl/review')return reply({sha256:'b'.repeat(64),plan:{failureGeneration:4,
   checkpointBefore:'30',checkpointAfter:'31',startupReceiptDigest:'c'.repeat(64),intervalDigest:'e'.repeat(64),destinations:{},
   columnBatch:[{change:{schema:'sales',table:'orders',column:'period_key',nullableType:'nvarchar2',width:20,
    additionalColumns:[{column:'credits',nullableType:'numeric(18,6)'},{column:'alert_time',nullableType:'timestamp'}]},
    destination:{relation:'sales.orders',actionBeforeHash:'a'.repeat(64)}},
    {change:{schema:'sales',table:'states',column:'state',binaryConstraint:'ck_states',defaultInteger:'0'},
     destination:{relation:'sales.states',constantRows:{count:3}}},
    {change:{schema:'sales',table:'items',column:'tenant_no',nullableType:'nvarchar2',width:64,
     filteredIndex:{name:'idx_tenant',columns:['tenant_no','code'],flag:'deleted'}},
     destination:{relation:'sales.items',actionBeforeHash:'a'.repeat(64)}},
    {change:{schema:'sales',table:'quota',column:'year',dropColumn:true,dropRename:{from:'annual_limit',to:'total_limit'}},
     destination:{relation:'sales.quota',dropBeforeHash:'d'.repeat(64)}}]}});
  if(path===prefix+'/orders/gauss-ddl/apply')return reply({});
  throw new Error('Unexpected route '+path);
 };
 try{
  await login(ui);
  ui.d.querySelector('#tenant-tasks .task-card').click();await flush();
  const root=ui.d.querySelector('#tenant-detail');
  assert.ok(root.querySelector('[data-database-structure]'));
  for(const id of ['task-add-destination','task-review-routes','task-connection-revisions']){
   root.querySelector('#'+id).click();await flush();
   assert.equal(requests.at(-1).path,prefix+'/orders/configuration'+(id==='task-connection-revisions'?'/connections':''));
   assert.equal(ui.d.getElementById('configuration-check').hidden,id==='task-connection-revisions');
   if(id==='task-add-destination'){
    const input=ui.d.getElementById('configuration-document'),draft=JSON.parse(input.value);
    draft.targets.push({id:'more',product:'KAFKA'});
    input.value=JSON.stringify(draft);
    const picker=ui.d.querySelector('[data-addition-pin] select');
    picker.value='events';picker.dispatchEvent(new ui.w.Event('change'));
    assert.deepEqual(JSON.parse(input.value).connectionBindings.targets,{pg:{id:'sink'},more:{id:'events',revision:'v2',role:'SINK'}});
   }
   ui.d.getElementById('configuration-close').click();await flush();
  }
  root.querySelector('[data-tenant-configuration]').click();await flush();
  const config=ui.d.querySelector('#configuration-dialog[open]');
  assert.match(config.textContent,/v42/);
  assert.equal(config.querySelector('#configuration-backup-export').hidden,true);
  assert.equal(config.querySelector('#configuration-backup').hidden,false);
  assert.equal(config.querySelector('#configuration-import-file').closest('details').hidden,false);
  const draft=config.querySelector('#configuration-document');
  draft.value=JSON.stringify({...JSON.parse(draft.value),chunkSize:600});
  draft.dispatchEvent(new ui.w.Event('input'));
  config.querySelector('#configuration-check').click();await flush();
  assert.ok(requests.find(r=>r.path.endsWith('/configuration/validate')));
  assert.equal(config.querySelector('#configuration-save').disabled,true);
  config.querySelector('#configuration-close').click();await flush();
  const before={desired:task.desired,workerState:task.workerState,status:task.status};
  Object.assign(task,{desired:'STOPPED',workerState:'STOPPED',status:{}});
  const reopen=async()=>{
   ui.d.querySelector('#tenant-list-back').click();
   ui.d.querySelector('#tenant-tasks .task-card').click();await flush();
  };
  await reopen();
  root.querySelector('[data-tenant-configuration]').click();await flush();
  draft.value=JSON.stringify({...JSON.parse(draft.value),chunkSize:601});
  draft.dispatchEvent(new ui.w.Event('input'));
  config.querySelector('#configuration-check').click();await flush();
  const save=config.querySelector('#configuration-save');
  assert.equal(save.disabled,false);
  save.click();await flush();
  const saved=requests.find(r=>r.path.endsWith('/configuration')&&r.options.method==='PUT');
  assert.equal(JSON.parse(saved.options.body).config.chunkSize,601);
  assert.equal(JSON.parse(saved.options.body).expectedRevision,'r1');
  Object.assign(task,before,{schemaReplay:{state:'BLOCKED'}});await reopen();
  const byText=(element,label)=>[...element.querySelectorAll('button')].find(button=>button.textContent===label);
  const fault=root.querySelector('.pipeline-failure');
  const review=byText(fault,'检查采集恢复');
  assert.equal(review.nextElementSibling,fault.querySelector('[data-worker-diagnostics]'));
  assert.equal(byText(root.querySelector('.tenant-task-controls'),'检查采集恢复'),undefined);
  review.click();await flush();
  const dialog=ui.d.querySelector('dialog.failure-review-dialog[open]');
  assert.equal(requests.at(-1).options.headers.Prefer,'return=minimal');
  assert.ok(byText(dialog,'核对源位置和结构差异'));
  let poll;
  const timer=ui.w.setTimeout.bind(ui.w);
  ui.w.setTimeout=(callback,ms,...args)=>ms===1500?(poll=callback,1):timer(callback,ms,...args);
  byText(dialog,'审阅 GaussDB DDL').click();await flush();
  assert.match(dialog.textContent,/正在从原断点核对/);
  assert.equal(byText(dialog,'审阅 GaussDB DDL').disabled,true);
  poll();await flush();
  ui.w.setTimeout=timer;
  assert.equal(requests.at(-1).options.headers.Prefer,'respond-async');
  assert.ok(dialog.textContent.includes('period_key NVARCHAR2(20), credits NUMERIC(18,6), alert_time TIMESTAMP'));
  assert.match(dialog.textContent,/全量快照前已批准/);
  assert.match(dialog.textContent,/事务 ID 不同/);
  assert.match(dialog.textContent,/永久删除/);
  assert.ok(dialog.textContent.includes('ck_states CHECK (state IN (0, 1))'));
  assert.ok(dialog.textContent.includes('CREATE INDEX idx_tenant USING btree (tenant_no, code) WHERE deleted = 0'));
  assert.match(dialog.textContent,/删除列 year .*annual_limit → total_limit/);
  const apply=byText(dialog,'应用已审阅 DDL');
  assert.ok(apply.disabled);
  dialog.querySelector('input[type=checkbox]').click();apply.click();await flush();
  task.schemaReplay={state:'ACTIVE',stage:'VERIFY_ROWS',attempt:2,startedAt:Date.now()-61000};
  task.actions=['RESUME'];
  ui.d.querySelector('#tenant-list-back').click();
  ui.d.querySelector('#tenant-tasks .task-card').click();await flush();
  assert.match(root.textContent,/核对订阅范围内的行变更 · 第 2 次/);
  assert.ok(byText(root,'检查采集恢复').disabled);
  assert.equal(root.querySelector('[data-tenant-action="RESUME"]'),null);
  const approved=requests.find(request=>request.path===prefix+'/orders/gauss-ddl/apply');
  assert.deepEqual(JSON.parse(approved.options.body),{expectedRevision:'r1',failureGeneration:4,approvedSha256:'b'.repeat(64)});
 }finally{ui.w.close();}
});

test('tenant admin can inspect failed CN ordering and per-DN progress without a platform request',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 const prefix='/api/tenants/north/tasks',reply=data=>({ok:true,json:async()=>data});
 const task={id:'orders',sourceType:'GAUSSDB',formatVersion:1,desired:'RUNNING',workerState:'ERROR',
  canDiagnose:true,statusAvailable:true,operations:[],destinations:[],
  status:{run_state:'ERROR',captureProfile:'DISTRIBUTED_CN_CSN_EXPERIMENTAL',
   error_stage:'SOURCE_DECODE',error_code:'GAUSSDB_CDC_CSN_ORDER_INVALID'}};
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return reply({...await response.json(),permissions:[],
    tenantChoices:[{id:'north',name:'North',revision:'n1',tenantAdministrator:true}]});
  }
  if(!path.includes('/tasks'))return fallback(path,options);
  assert.equal(options.headers['X-Authorization-Revision'],'n1');
  if(path===prefix||path===prefix+'/orders')return reply({tenantId:'north',revision:'n1',tasks:[task]});
  if(path===prefix+'/orders/diagnostics?decodeProgress=true')return reply({observedAt:new Date().toISOString(),
   slices:[],nodes:{dn_test:{active:false,walTime:'',confirmedCsn:'321',restartLsn:'B/FF'}}});
  if(path.startsWith(prefix+'/orders/diagnostics?limit='))return reply({events:[],failureContexts:[{
   at:new Date().toISOString(),phase:'SOURCE_DECODE',code:task.status.error_code,
   gaussCnOrder:{kind:'REGRESSED_CSN',lastCsn:'324',currentCsn:'0',nextCsn:'323',wirePosition:'323'}},
   {at:new Date().toISOString(),phase:'SOURCE_DECODE',code:task.status.error_code,
    gaussCnOrder:{kind:'NESTED_BEGIN',lastCsn:'322',currentCsn:'323',nextCsn:'324',wirePosition:'0',openRows:'3',openDdlFrames:'0',replayFailure:'MISMATCH',replayFrame:'BEGIN',expectedCsn:'322',observedCsn:'323'}},
   {at:new Date().toISOString(),phase:'DDL',code:'GAUSSDB_DDL_PROOF_TIMEOUT',
    gaussProofTimeout:{stream:'DDL',cut:'321',packets:'24',commits:'0',empty:'0',lastCsn:'0',elapsedSeconds:'420',readerAdvances:'4'}}]});
  throw new Error('Unexpected route '+path);
 };
 try{
  Object.defineProperty(ui.d,'hidden',{value:false,configurable:true});
  await login(ui);
  ui.d.querySelector('#tenant-tasks .task-card').click();await flush();
  assert.match(ui.d.querySelector('#tenant-detail .task-source-progress').textContent,/未读 WAL—.*dn_test—/s);
  ui.d.querySelector('#tenant-detail .pipeline-failure [data-worker-diagnostics]').click();await flush();
  assert.match(ui.d.querySelector('.diagnostics-gauss-review').textContent,/dn_test.*321.*B\/FF/s);
  assert.match(ui.d.querySelector('.diagnostics-failure-contexts').textContent,/REGRESSED_CSN.*324.*323/s);
  assert.match(ui.d.querySelector('.diagnostics-failure-contexts').textContent,/重读的事务内容或提交顺序/);
  assert.match(ui.d.querySelector('.diagnostics-failure-contexts').textContent,/NESTED_BEGIN.*openRows=3.*openDDL=0/s);
  assert.match(ui.d.querySelector('.diagnostics-failure-contexts').textContent,/BEGIN · 预期 CSN 322 · 实际 CSN 323/);
  assert.match(ui.d.querySelector('.diagnostics-failure-contexts').textContent,/已等待 420 s.*采样次数 4.*cut=321.*commits=0/s);
 }finally{ui.w.close();}
});

test('tenant directory scopes task controls, diagnostics and charts to the authorized tenant',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,requests=[];
 ui.w.eval(await readFile(new URL('connection-metrics.js',root),'utf8'));
 ui.w.eval(await readFile(new URL('workspace-metrics.js',root),'utf8'));
 const prefix='/api/tenants/north/tasks',reply=data=>({ok:true,json:async()=>data});
 const tasks=[{id:'reader',desired:'RUNNING',actions:[]},
  {id:'orders',desired:'PAUSED',revision:'r9',actions:['RESUME'],errorCount:4,canDiagnose:true,canCleanupDiagnostics:true}];
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return {...response,json:async()=>({...await response.json(),permissions:[],tenantChoices:[{id:'north',name:'North',revision:'n1'}]})};
  }
  if(!path.includes('/tasks'))return fallback(path,options);
  requests.push({path,options});
  if(path===prefix)return reply({tenantId:'north',revision:'n1',tasks});
  if(path===prefix+'/orders')return reply({tenantId:'north',revision:'n1',tasks:[{...tasks[1],formatVersion:1,statusAvailable:true,
   destinations:[{id:'target-1',product:'POSTGRESQL'}],
   sourceType:'GAUSSDB',workerState:'ERROR',status:{run_state:'ERROR',error_stage:'SOURCE_DECODE',error_code:'GAUSSDB_CDC_CSN_ORDER_INVALID',
    maxBytes:'2048',pendingBytes:'256',snapshotBytes:'128',identityBytes:'64',captured_sequence:'99',
    tables:[{table:'sales.orders',copiedRows:42,done:true}],subscriptions:[{id:'target-1',acknowledged:97}]},
   operations:[{action:'CHECK',status:'SUCCEEDED'}]}]});
  if(path===prefix+'/orders/diagnostic-bundle')return reply({events:[]});
  if(path===prefix+'/orders/diagnostics')return reply({removedSegments:3});
  if(path===prefix+'/orders/actions')return {...reply({}),status:202};
  if(path.startsWith(prefix+'/orders/metrics?'))return reply({kind:'GAUGE',sampleState:'MISSING',buckets:[]});
  if(path.startsWith(prefix+'/orders/diagnostics?'))return reply({events:[]});
  throw new Error('Unexpected route '+path);
 };
 try{
  await login(ui);
  const rows=ui.d.querySelectorAll('#tenant-tasks li');
  assert.equal(rows[0].querySelectorAll('[data-tenant-action]').length,0);
  const card=rows[1].querySelector('button.task-card');
  card.click();
  await flush();
  assert.equal(requests.at(-1).path,prefix+'/orders');
  assert.ok(ui.d.getElementById('tenant-tasks').closest('.task-panel').classList.contains('hidden'));
  const detail=ui.d.getElementById('tenant-detail');
  assert.match(detail.textContent,/r9/);
  assert.equal(detail.querySelector('.callout progress').value,448);
  assert.equal(detail.querySelector('.callout progress').max,2048);
  assert.ok(detail.querySelector('[data-flow-target="target-1"]'));
  assert.match(detail.textContent,/sales.orders/);
  assert.match(detail.querySelector('.pipeline-failure').textContent,/GAUSSDB_CDC_CSN_ORDER_INVALID/);
  assert.ok(detail.querySelector('.pipeline-failure [data-worker-diagnostics]'));
  assert.ok(detail.querySelector('.history'));
  assert.ok(detail.querySelector('[data-workspace-metrics]'));
  assert.ok(detail.querySelector('[data-tenant-action="RESUME"]'));
  ui.d.getElementById('tenant-list-back').click();
  assert.ok(ui.d.getElementById('tenant-detail-page').classList.contains('hidden'));
  assert.equal(rows[1].querySelectorAll('[data-tenant-action]').length,1);
  rows[1].querySelector('[data-workspace-metrics]').click();await flush();
  assert.ok(requests.at(-1).path.startsWith(prefix+'/orders/metrics?'));
  ui.d.querySelector('[aria-labelledby=workspace-metrics-title] button').click();
  rows[1].querySelector('[data-worker-diagnostics]').click();await flush();
  assert.ok(requests.at(-1).path.startsWith(prefix+'/orders/diagnostics?'));
  let download;
  ui.w.URL.createObjectURL=()=> 'blob:diagnostics';
  ui.w.URL.revokeObjectURL=()=>{};
  ui.w.HTMLAnchorElement.prototype.click=function(){download=this.download;};
  ui.d.querySelector('.worker-diagnostics .dialog-footer button').click();await flush();
  assert.equal(requests.at(-1).path,prefix+'/orders/diagnostic-bundle');
  assert.equal(download,'rivomesh-orders-diagnostics.json');
  const prune=ui.d.querySelector('.worker-diagnostics details.diagnostic-details button');
  prune.click();ui.d.getElementById('task-confirm-cancel').click();await flush();
  assert.equal(requests.length,5);
  prune.click();ui.d.getElementById('task-confirm-apply').click();await flush();
  assert.equal(requests[5].path,prefix+'/orders/diagnostics');
  assert.equal(requests[5].options.method,'POST');
  assert.deepEqual(JSON.parse(requests[5].options.body),{days:14});
  ui.d.querySelector('.worker-diagnostics button').click();
  const button=rows[1].querySelector('[data-tenant-action=RESUME]');
  button.click();ui.d.getElementById('task-confirm-cancel').click();await flush();
  assert.equal(requests.length,7);
  button.click();button.click();ui.d.getElementById('task-confirm-apply').click();await flush();
  assert.deepEqual(requests.slice(7).map(r=>r.path),[prefix+'/orders/actions',prefix]);
  const {options}=requests[7];
  assert.equal(options.method,'POST');
  assert.ok(options.headers['X-Request-ID']);
  assert.deepEqual(JSON.parse(options.body),{action:'RESUME',expectedRevision:'r9',errorCount:4});
  assert.ok(requests.every(r=>r.options.headers['X-Authorization-Revision']==='n1'));
 }finally{ui.w.close();}
});

test('tenant refresh keeps cards mounted and the GaussDB wizard probes the owned connection',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,reply=data=>({ok:true,json:async()=>data});
 const prefix='/api/tenants/north/',el=id=>ui.d.getElementById(id);
 let release,refreshing=false,probe;
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return reply({...await response.json(),permissions:[],managedTenants:[{id:'north',name:'North'}],tenantChoices:[{id:'north',name:'North',revision:'n1',tenantAdministrator:true}]});
  }
  if(!path.startsWith(prefix))return fallback(path,options);
  if(path===prefix+'capabilities')return reply([...additionalSources,{id:'GAUSSDB',role:'SOURCE',status:'EXPERIMENTAL'}]);
  if(path===prefix+'tasks'){
   if(refreshing)await new Promise(resolve=>release=resolve);
   return reply({tenantId:'north',revision:'n1',canImport:true,tasks:[{id:'orders',desired:'RUNNING',status:{subscriptions:[{id:'pg',acknowledged:2}]}}]});
  }
  if(path===prefix+'connection-products')return reply([{id:'GAUSSDB',connectionExplorer:'LOCAL_GAUSSDB',roles:[{role:'SOURCE'}]}]);
  if(path.startsWith(prefix+'wizard-connections?'))return reply({connections:[
   {id:'cn',name:'Coordinator',endpoint:'jdbc:postgresql://db:8000/app',product:'GAUSSDB',roles:{SOURCE:{}},revision:'v1'}]});
  if(path===prefix+'connections/cn/gauss-source-options'){
   probe=options;
   return reply({revision:'v1',database:'app',topology:'DISTRIBUTED',snapshot:true,incremental:true,positionKind:'CSN',slots:[]});
  }
  throw new Error(path);
 };
 try{
  await login(ui);
  const details=el('tenant-tasks').querySelector('details');
  assert.ok(details.open);
  details.open=false;
  refreshing=true;el('tenant-refresh').click();await flush();
  assert.ok(details.isConnected);
  release();await flush();
  assert.ok(details.isConnected&&!details.open);
  el('tenant-new').click();await flush();
  const choose=(select,value)=>{select.value=value;select.dispatchEvent(new ui.w.Event('change'));};
  choose(el('create-form').elements.sourceType,'GAUSSDB');
  choose(el('wizard-source-connections').querySelector('select'),'cn');await flush();
  assert.equal(probe?.headers['X-Authorization-Revision'],'n1');
  assert.equal(JSON.parse(probe.body).expectedRevision,'v1');
  assert.match(el('gauss-source-status').textContent,/协调节点.*CSN/);
 }finally{ui.w.close();}
});

test('tenant create uses only scoped connection options and posts the selected revisions',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,reply=data=>({ok:true,json:async()=>data});
 const prefix='/api/tenants/north/',requests=[];
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return {...response,json:async()=>({...await response.json(),permissions:[],tenantChoices:[{id:'north',name:'North',revision:'n1',tenantAdministrator:true}]})};
  }
  if(!path.startsWith(prefix))return fallback(path,options);
  requests.push({path,options});
  if(path.startsWith(prefix+'connections/db1/browse?')){
   assert.equal(new URL(path,'http://localhost').searchParams.get('role'),'SOURCE');
   return reply({revision:'v1',kind:'CATALOG',items:[{name:'sales'}]});
  }
  if(path===prefix+'connection-products')return reply([{id:'MYSQL',connectionExplorer:'LOCAL_JDBC',roles:[{role:'SOURCE'}]},
    {id:'POSTGRESQL',connectionExplorer:'LOCAL_JDBC',roles:[{role:'SINK'}]}]);
  if(path.startsWith(prefix+'wizard-connections?'))return reply({connections:[
   {id:'db1',name:'Source',endpoint:'jdbc:mysql://db:3306/sales',product:'MYSQL',roles:{SOURCE:{}},revision:'v1'},
   {id:'db2',name:'Target',endpoint:'jdbc:postgresql://db:5432/app',product:'POSTGRESQL',roles:{SINK:{}},revision:'v2'}]});
  return reply({tenantId:'north',revision:'n1',canImport:true,tasks:[]});
 };
 try{
  await login(ui);
  ui.d.getElementById('tenant-new').click();await flush();
  const form=ui.d.getElementById('create-form'),f=form.elements;
  assert.ok(ui.d.getElementById('create-dialog').open);
  const choose=(select,value)=>{select.value=value;select.dispatchEvent(new ui.w.Event('change'));};
  choose(form.querySelector('#wizard-source-connections select'),'db1');
  assert.equal(f.sourceHost.value,'db');
  form.querySelector('[data-wizard-object-picker]').click();await flush();
  assert.ok(requests.some(r=>r.path.startsWith(prefix+'connections/db1/browse?')));
  ui.w.RivomeshConnectionExplorer.close();
  f.jobId.value='orders';f.clusterId.value='sales-source';f.sourceDatabase.value='sales';
  ui.d.getElementById('next-step').click();
  choose(f.targetType,'POSTGRESQL');
  choose(form.querySelector('#wizard-target-connection select'),'db2');
  assert.ok(f.syncMode.options.length>=2);
  assert.ok(form.querySelector('#extra-targets'));
  f.targetSchema.value='copy';ui.d.getElementById('next-step').click();
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const post=requests.find(row=>row.options.method==='POST');
  assert.equal(post?.path,prefix+'tasks');
  const sent=JSON.parse(post.options.body);
  assert.equal(sent.bindings.targets['target-1'].revision,'v2');
  assert.equal(sent.bindings.source.revision,'v1');
  assert.deepEqual(sent.config.targets[0].mappings,{sales:'copy'});
  assert.ok(requests.every(r=>r.options.headers['X-Authorization-Revision']==='n1'));
 }finally{ui.w.close();}
});

test('tenant directory previews a pinned import before creation and refreshes authorization for archive and restore',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,requests=[];
 const prefix='/api/tenants/north/tasks',reply=data=>({ok:true,json:async()=>data});
 const task={id:'orders',source:{id:'db1',revision:'11111111-1111-4111-8111-111111111111'},
  target:{id:'db2',revision:'22222222-2222-4222-8222-222222222222'},sourceScope:'public',targetScope:'replica',table:'orders'};
 let revision='n1',desired='STOPPED';
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return {...response,json:async()=>({...await response.json(),permissions:[],tenantChoices:[{id:'north',name:'North',revision}]})};
  }
  if(!path.includes('/tasks'))return fallback(path,options);
  if(path===prefix&&!options.method)return reply({tenantId:'north',revision,canImport:true,tasks:revision==='n1'?[]:
   [{id:task.id,revision:'r1',desired,canTune:desired==='STOPPED',
    tuning:{chunkSize:1000,pollIntervalMillis:200,journalMaxBytes:1048576},actions:[desired==='STOPPED'?'ARCHIVE_TASK':'RESTORE_ARCHIVED_TASK']}]});
  requests.push({path,body:JSON.parse(options.body),headers:options.headers});
  if(path===prefix)revision='n2';
  if(path===prefix+'/orders/actions')desired=desired==='STOPPED'?'ARCHIVED':'STOPPED';
  return reply({taskId:task.id,desired});
 };
 try{
  await login(ui);
  const open=ui.d.getElementById('tenant-import');
  assert.equal(open.classList.contains('hidden'),false);
  open.click();
  const file=ui.d.querySelector('dialog[open] input[type=file]'),dialog=file.closest('dialog');
  const save=dialog.querySelector('.dialog-footer button');
  async function choose(value,size=320){
   Object.defineProperty(file,'files',{configurable:true,value:[{size,text:async()=>value}]});
   await file.onchange();
  }
  await choose('{}',65537);
  await choose(JSON.stringify({...task,source:{...task.source,password:'forbidden'}}));
  assert.equal(save.disabled,true);
  assert.equal(requests.length,0);
  await choose(JSON.stringify(task));
  assert.equal(save.disabled,false);
  assert.deepEqual(JSON.parse(dialog.querySelector('pre').textContent),task);
  assert.equal(requests.length,1);
  await choose('invalid JSON');
  assert.equal(save.disabled,true);
  await choose(JSON.stringify(task));
  save.click();await flush();
  assert.deepEqual(requests.map(r=>r.path),[prefix+'/import/preview',prefix+'/import/preview',prefix]);
  assert.deepEqual(requests[2].body,task);
  assert.ok(requests.every(r=>r.headers['X-Authorization-Revision']==='n1'));
  ui.d.querySelector('[data-task-tuning]').click();
  const form=ui.d.getElementById('task-tuning-form');
  form.querySelector('input').value='512';
  form.dispatchEvent(new ui.w.Event('submit',{cancelable:true,bubbles:true}));await flush();
  assert.equal(requests.at(-1).path,prefix+'/orders/tuning');
  assert.deepEqual(requests.at(-1).body,{expectedRevision:'r1',tuning:{chunkSize:512}});
  ui.w.confirm=()=>true;
  for(const action of ['ARCHIVE_TASK','RESTORE_ARCHIVED_TASK']){
   if(action==='RESTORE_ARCHIVED_TASK'){
    const filter=ui.d.getElementById('task-filter');
    assert.equal(ui.d.querySelector('#tenant-tasks li'),null);
    filter.elements.archive.value='ARCHIVED';
    filter.requestSubmit();
    assert.equal(ui.d.querySelector('#tenant-tasks .task-card').dataset.taskTone,'idle');
   }
   ui.d.querySelector('[data-tenant-action='+action+']').click();ui.d.getElementById('task-confirm-apply').click();await flush();
   assert.deepEqual(requests.at(-1).body,{action,expectedRevision:'r1'});
   assert.equal(requests.at(-1).headers['X-Authorization-Revision'],'n2');
  }
 }finally{ui.w.close();}
});

test('platform audit filters only apply to platform events',async()=>{
 const ui=setup(),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 const reply=data=>({ok:true,status:200,json:async()=>data});
 const requests=[];
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),managedNavigation:true,platformOnly:true,permissions:['AUDIT_READ']}):response;
  }
  if(path.startsWith('/api/audit?')){requests.push(path);return reply({events:[]});}
  return fallback(path,options);
 };
 try{
  await login(ui);el('audit-nav').click();await flush();
  const form=el('audit-filters');
  assert.ok(form.elements.task.disabled&&form.elements.connection.disabled);
  assert.ok(el('audit-sql-only').classList.contains('hidden'));
  form.elements.actor.value='admin';form.elements.connection.value='other';
  form.dispatchEvent(new ui.w.Event('submit',{cancelable:true}));await flush();
  assert.match(requests.at(-1),/actor=admin/);
  assert.doesNotMatch(requests.at(-1),/connection=/);
 }finally{ui.w.close();}
});

test('tenant directory limits audit summaries to the selected tenant and clears them on switch',async()=>{
 const ui=setup(),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 const reply=data=>({ok:true,status:200,json:async()=>data});
 const choices=[{id:'north',name:'North',revision:'north-1',auditAvailable:true,tenantAdministrator:true},{id:'south',name:'South',revision:'south-1'}];
 const requests=[];
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return {...response,json:async()=>({...await response.json(),permissions:[],tenantChoices:choices})};
  }
  for(const choice of choices)if(path==='/api/tenants/'+choice.id+'/tasks')return reply({tenantId:choice.id,revision:choice.revision,tasks:[]});
  if(path.includes('/audit')){
   requests.push({path,options});
   if(path.includes('/sql-details/'))return reply({statement:'SELECT 42',results:[]});
   if(path.includes('type=SQL_EXECUTION'))return reply({events:[{id:'11111111-1111-4111-8111-111111111111',
    at:'2026-01-01T00:00:00Z',actorId:'north-user',action:'EXECUTE_NATIVE_SQL',sql:{statement:'SELECT ?',outcome:'SUCCESS',elapsedMillis:8}}]});
   if(path.includes('/export?'))return reply({events:[]});
   return reply({events:[{id:'audit-north',at:'2026-01-01T00:00:00Z',actorId:'north-user',action:'READ',status:'OK'}]});
  }
  return fallback(path,options);
 };
 try{
  await login(ui);
  const select=el('tenant-select');
  select.value='north';select.dispatchEvent(new ui.w.Event('change'));await flush();
  el('audit-nav').click();await flush();
  assert.equal(requests.length,1);
  assert.ok(requests[0].path.startsWith('/api/tenants/north/audit?'));
  assert.equal(requests[0].options.headers['X-Authorization-Revision'],'north-1');
  assert.ok(el('audit-chain-export').classList.contains('hidden'));
  assert.match(el('audit-events').textContent,/north-user/);
  el('audit-export').click();await flush();
  assert.equal(requests[1].path,requests[0].path.replace('/audit?','/audit/export?'));
  assert.ok(el('audit-error').textContent);
  assert.equal(el('audit-filters').elements.connection.disabled,false);
  el('audit-sql-only').click();await flush();
  assert.match(el('audit-events').textContent,/SELECT \?/);
  el('audit-events').querySelector('.audit-original-sql').click();await flush();
  assert.match(requests.at(-1).path,/^\/api\/tenants\/north\/audit\/sql-details\//);
  assert.equal(requests.at(-1).options.headers['X-Authorization-Revision'],'north-1');
  assert.match(ui.d.querySelector('dialog[open]').textContent,/SELECT 42/);
  ui.d.querySelector('dialog[open]').close();await flush();
  select.value='south';select.dispatchEvent(new ui.w.Event('change'));await flush();
  assert.ok(el('audit-nav').classList.contains('hidden'));
  assert.equal(el('audit-events').textContent,'');
 }finally{ui.w.close();}
});

test('tenant directory explains unavailable cluster operations without probing local task routes',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 const requests=[];
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return {...response,json:async()=>({...await response.json(),permissions:[],connectionStatusAvailable:false,
    tenantChoices:[{id:'north',name:'North',revision:'r1',localOperations:false}]})};
  }
  if(path.startsWith('/api/tenants/'))requests.push(path);
  return fallback(path,options);
 };
 try{
  await login(ui);
  el('tenant-select').value='north';el('tenant-select').dispatchEvent(new ui.w.Event('change'));await flush();
  assert.match(el('tenant-feedback').textContent,/此入口未启用当前租户的资源操作/);
  for(const id of ['connections-nav','managed-files-nav','query-workspace-nav'])assert.ok(el(id).classList.contains('hidden'));
  assert.ok(el('tenant-refresh').hidden);
  assert.deepEqual(requests,[]);
 }finally{ui.w.close();}
});

test('tenant administrator uses full broker editor and saves only through current tenant',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,prefix='/api/tenants/north/',get=id=>ui.d.getElementById(id);
 const reply=data=>({ok:true,status:200,json:async()=>data});
 let saved;
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return reply({...await response.json(),permissions:[],connectionStatusAvailable:true,
    tenantChoices:[{id:'north',name:'North',revision:'n1',connectionCreateAvailable:true,tenantAdministrator:true}]});
  }
  if(!path.startsWith(prefix))return fallback(path,options);
  assert.equal(options.headers['X-Authorization-Revision'],'n1');
  if(path===prefix+'connection-products')return reply(['KAFKA','REDIS_STREAMS','MONGODB'].map(id=>({id,roles:[{role:'SINK'}]})));
  if(path.startsWith(prefix+'connections?'))return reply({tenantId:'north',revision:'n1',connections:saved?[{...saved,canEdit:true,
   revision:'v1',archiveRevision:'a1',status:'UNTESTED'}]:[]});
  if(path===prefix+'connections/events'&&options.method==='PUT'){
   saved=JSON.parse(options.body);return reply({id:'events',revision:'v2'});
  }
  if(path===prefix+'connections'&&options.method==='POST'){
   saved=JSON.parse(options.body);return reply({id:saved.id});
  }
  return reply({tenantId:'north',revision:'n1',tasks:[]});
 };
 try{
  await login(ui);get('connections-nav').click();await flush();
  get('connection-create').click();
  const form=get('connection-form'),fields=form.elements;
  assert.ok(form.closest('dialog').open);
  assert.deepEqual([...fields.product.options].map(o=>o.value),['KAFKA','REDIS_STREAMS','MONGODB']);
  fields.connectionId.value='events';fields.name.value='Events';fields.endpoint.value='kafka://broker:9092';
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.equal(saved?.product,'KAFKA');
  assert.ok(saved.roles.SINK);
  ui.d.querySelector('[data-connection-action=edit]').click();
  assert.equal(fields.endpoint.value,'kafka://broker:9092');
  fields.name.value='Edited';
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  assert.equal(saved.expectedRevision,'v1');
  assert.equal(saved.name,'Edited');
 }finally{ui.w.close();}
});

test('platform roles are multi-select in account forms and built-in permissions stay read-only',async()=>{
 const ui=setup(),fallback=ui.w.fetch,posted=[];
 const accounts={mode:'MANAGED',formatVersion:3,authority:'SHARED',revision:'r1',tenantPermissions:[],
  tenants:{default:{name:'Default',status:'ACTIVE',members:{analyst:['TENANT_VIEWER','reports']},customRoles:{reports:['TASK_READ']}}},
  users:[{id:'analyst',enabled:true,role:'MEMBER',systemRoles:['MEMBER'],taskIds:null}],
  defaultRoles:[{id:'MEMBER',permissions:[]},{id:'AUDITOR',permissions:['AUDIT_READ']},{id:'ADMIN',permissions:['ACCOUNT_ADMIN']}],
  roles:{guides:{name:'Docs',members:[],grants:[{permission:'GUIDE_READ',scope:'ALL',resourceIds:[]}]}}};
 const reply=()=>({ok:true,status:200,json:async()=>accounts});
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/accounts')return reply();
  if(path.startsWith('/api/accounts/')&&options.method==='PUT'){
   posted.push({path,body:JSON.parse(options.body)});return reply();
  }
  return fallback(path,options);
 };
 try{
  await openAccounts(ui);
  const el=id=>ui.d.getElementById(id);
  const pick=(root,id)=>root.querySelector('input[value="'+id+'"]').click();
  const apply=async()=>{el('feature-role-save').click();await flush();};
  assert.equal(el('account-section-roles').textContent,'平台角色');
  assert.match(el('accounts-list').querySelector('.account-tenants').textContent,/默认租户.*租户查看者.*reports/);
  for(const button of [el('accounts-new'),el('accounts-list').querySelector('button')]){
   button.click();await flush();
   const form=el('account-platform-roles');
   assert.equal(el('account-node-scope'),null);
   assert(!Object.hasOwn(JSON.parse(el('account-preview').textContent),'nodeIds'));
   pick(form,'AUDITOR');pick(form,'guides');
   const preview=JSON.parse(el('account-preview').textContent);
   assert.deepEqual(preview.systemRoles,['MEMBER','AUDITOR']);
   assert.equal(Object.hasOwn(preview,'role'),false);
   assert.ok(el('account-grants').classList.contains('hidden'));
   assert.deepEqual(preview.roleIds,['guides']);
   el('account-cancel').click();
  }
  const assign=[...el('accounts-list').querySelectorAll('button')].find(b=>b.textContent==='分配平台角色');
  assign.click();
  pick(el('feature-grant-dialog'),'AUDITOR');pick(el('feature-grant-dialog'),'guides');
  await apply();
  assert.deepEqual(posted[0].body,{expectedRevision:'r1',roleIds:['guides'],systemRoles:['MEMBER','AUDITOR']});
  el('account-section-roles').click();
  const card=el('feature-role-list').querySelector('[data-system-role=AUDITOR]');
  assert.equal(card.querySelectorAll('button').length,1);
  card.querySelector('button').click();
  assert.equal(el('feature-grant-scopes').childElementCount,0);
  pick(el('feature-role-members'),'analyst');await apply();
  assert.deepEqual(posted[1],{path:'/api/accounts/system-roles/AUDITOR',body:{expectedRevision:'r1',members:['analyst']}});
  el('account-section-roles').click();
  el('language').click();await flush();
  assert.equal(el('account-section-roles').textContent,'Platform roles');
  assert.match(el('feature-role-list').textContent,/Platform auditor/);
  const custom=el('feature-role-list').querySelector('.account-card:not([data-system-role])');
  const manage=[...custom.querySelectorAll('button')].find(b=>b.textContent==='Manage members');
  manage.click();pick(el('feature-role-members'),'analyst');await apply();
  assert.equal(posted[2].path,'/api/accounts/roles/guides');
  assert.deepEqual(posted[2].body.members,['analyst']);
  assert.deepEqual(posted[2].body.grants,accounts.roles.guides.grants);
  el('account-section-roles').click();
  el('feature-role-new').click();
  for(const permission of ['NODE_READ','NODE_RUNTIME_MANAGE']){
   const toggle=el('feature-grant-scopes').querySelector('[data-feature-permission='+permission+']');
   toggle.click();
   const scope=toggle.closest('.feature-grant-row').querySelector('[data-grant-scope]');
   assert(!scope.classList.contains('hidden'));
   assert.deepEqual([...scope.options].map(option=>option.value),['ALL','SINGLE','SELECTED']);
  }
 }finally{ui.w.close();}
});

test('tenant member selects only tables from authorized, revision-matched query catalogs',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,reply=data=>({ok:true,json:async()=>data});
 const prefix='/api/tenants/north/',paths=[];
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return reply({...await response.json(),permissions:[],tenantChoices:[{id:'north',name:'North',revision:'n1',queryAvailable:true}]});
  }
  if(!path.startsWith(prefix))return fallback(path,options);
  paths.push(path);
  if(path.startsWith(prefix+'task-connection-options?'))return reply({connections:[
   {id:'db1',name:'Orders',product:'POSTGRESQL',revision:'r1',sourceLevel:'SCHEMA',roles:['SOURCE']},
   {id:'db2',name:'Warehouse',product:'POSTGRESQL',revision:'r2',roles:['SINK']}]});
  if(path.startsWith(prefix+'query-connections?'))return reply({connections:[{id:'db1',revision:'r1'},{id:'db2',revision:'old'}]});
  if(path.startsWith(prefix+'connections/db1/query-catalog?revision=r1'))return reply({database:'orders',relations:[{schema:'sales',name:'invoice'}]});
  return reply({tenantId:'north',revision:'n1',canImport:true,tasks:[]});
 };
 try{
  await login(ui);
  ui.d.getElementById('tenant-new').click();await flush();
  const buttons=ui.d.querySelectorAll('[data-wizard-object-picker]');
  assert.equal(buttons.length,3);
  assert.equal(buttons[2].hidden,true);
  assert.equal(buttons[1].hidden,false);
  buttons[1].click();await flush();
  for(const expected of ['orders','sales']){
   const item=ui.d.querySelector('.catalog-object-name');
   assert.equal(item?.textContent,expected);
   item.click();await flush();
  }
  assert.ok(ui.d.querySelector('[data-explorer-selection]'));
  assert.ok(!paths.some(path=>path.includes('/v1/')||path.includes('/browse?')));
 }finally{ui.w.close();}
});

test('tenant member pins multiple destinations and uses the intersection of supported modes',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,reply=data=>({ok:true,json:async()=>data});
 const prefix='/api/tenants/north/';
 let saved,preview;
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return reply({...await response.json(),permissions:[],tenantChoices:[{id:'north',name:'North',revision:'n1'}]});
  }
  if(!path.startsWith(prefix))return fallback(path,options);
  if(path.startsWith(prefix+'task-connection-options?'))return reply({connections:[
   {id:'db1',name:'Orders',product:'MYSQL',revision:'r1',roles:['SOURCE'],streamingTargets:{
    POSTGRESQL:['SNAPSHOT_AND_INCREMENTAL','INCREMENTAL_ONLY'],MYSQL:['SNAPSHOT_AND_INCREMENTAL']}},
   {id:'db2',name:'Warehouse',product:'POSTGRESQL',revision:'r2',roles:['SINK']},
   {id:'db3',name:'Replica',product:'MYSQL',revision:'r3',roles:['SINK']}]});
  if(path===prefix+'tasks/import/preview'){
   preview=JSON.parse(options.body);
   return reply({taskId:preview.id});
  }
  if(path===prefix+'tasks'&&options.method==='POST'){
   saved=JSON.parse(options.body);
   assert.equal(options.headers['X-Authorization-Revision'],'n1');
   return reply({taskId:saved.id});
  }
  return reply({tenantId:'north',revision:'n1',canImport:true,tasks:[]});
 };
 try{
  await login(ui);
  ui.d.getElementById('tenant-new').click();await flush();
  const form=ui.d.getElementById('delegated-task-form'),next=form.closest('dialog').querySelector('.dialog-footer .primary');
  const {sourceScope,targetScope,tables,syncMode}=form.elements;
  sourceScope.value='sales';tables.value='invoice';targetScope.value='reporting';
  next.click();
  assert.equal(syncMode.options.length,3);
  const add=form.querySelector('[data-delegated-add-target]');
  add.click();
  assert.equal(syncMode.options.length,2);
  assert.equal(add.disabled,true);
  const panel=add.previousElementSibling;
  const select=panel.querySelector('select');
  assert.equal(select.value,'db3');
  select.value='db2';select.dispatchEvent(new ui.w.Event('change'));
  const scope=panel.querySelector('input[pattern]');
  scope.value='replica';next.click();
  assert.match(form.textContent,/不同的连接/);
  select.value='db3';select.dispatchEvent(new ui.w.Event('change'));
  assert.equal(scope.value,'');
  scope.value='replica';syncMode.value='SNAPSHOT_AND_INCREMENTAL';next.click();await flush();
  assert.ok(preview&&!saved);
  assert.match(form.querySelector('.wizard-plan-summary').textContent,/replica/);
  form.requestSubmit();await flush();
  assert.deepEqual(saved,preview);
  assert.deepEqual(saved.additionalTargets,[{target:{id:'db3',revision:'r3'},targetScope:'replica'}]);
  assert.equal(saved.syncMode,'SNAPSHOT_AND_INCREMENTAL');
 }finally{ui.w.close();}
});

test('tenant check preserves disabled controls and displays outcomes in list and detail',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 const prefix='/api/tenants/north/tasks',reply=data=>({ok:true,json:async()=>data});
 const task={id:'orders',formatVersion:1,commonCutSupported:false,sourceType:'GAUSSDB',desired:'RUNNING',
  workerState:'RUNNING',connectionBindings:{source:{id:'source'}},revision:'r1',actions:['CHECK','PAUSE'],status:{run_state:'RUNNING',hasSourceExclusions:true,gaussKeylessIdentityRiskTables:['app.no_key']}};
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session')return reply({...await (await fallback(path,options)).json(),permissions:[],
   tenantChoices:[{id:'north',name:'North',revision:'n1',tenantAdministrator:true}]});
  if(path===prefix+'/orders/actions'){
   assert.equal(JSON.parse(options.body).action,'CHECK');
   task.actions=[];task.lastCheck={status:'PENDING'};return reply({});
  }
  if(path===prefix||path===prefix+'/orders')return reply({tenantId:'north',revision:'n1',tasks:[task]});
  return fallback(path,options);
 };
 try{
  await login(ui);
  for(const root of ['#tenant-tasks','#tenant-detail']){
   if(root==='#tenant-detail'){
    ui.d.querySelector('#tenant-tasks .task-card').click();await flush();
    assert.match(ui.d.querySelector('#tenant-detail').textContent,/app\.no_key/);
    assert.equal(ui.d.querySelector('[data-validation-action=start]'),null);
    assert.ok(ui.d.querySelector('[data-validation-catalog=open]'));
   }
   const find=q=>ui.d.querySelector(root+' '+q);
   find('[data-tenant-action=CHECK]').click();await flush();
   assert.ok(find('[data-tenant-action=PAUSE]').disabled);
   assert.equal(find('[data-tenant-action=CHECK]').getAttribute('aria-busy'),'true');
   task.actions=['CHECK','PAUSE'];
   task.lastCheck=root==='#tenant-tasks'?{status:'SUCCEEDED'}:{status:'FAILED',code:'SQL_55P03_0'};
   ui.d.querySelector('#tenant-refresh').click();await flush();
   assert.equal(find('[data-tenant-action=PAUSE]').disabled,false);
   assert.match(find('.tenant-check-result').textContent,root==='#tenant-tasks'?/通过|passed/:/55P03/);
  }
 }finally{ui.w.close();}
});

test('tenant pause stays on the same list or detail, rejects stale confirmations and observes the worker',async()=>{
 for(const detail of [false,true]){
  const ui=setup([],'MEMBER'),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
  const prefix='/api/tenants/north/tasks',reply=value=>({ok:true,status:200,json:async()=>structuredClone(value)});
  const task={id:'orders',revision:'r1',desired:'RUNNING',workerState:'RUNNING',actions:['PAUSE','STOP'],
   status:{run_state:'RUNNING',subscriptions:[{id:'sink',state:'RUNNING',acknowledged:1}]}};
  const other={...task,id:'orders2'},calls=[];
  let release;
  ui.w.confirm=()=>assert.fail('unexpected browser confirmation');
  ui.w.fetch=async(path,options={})=>{
   if(path==='/api/session')return reply({...await (await fallback(path,options)).json(),permissions:[],
    tenantChoices:[{id:'north',name:'North',revision:'n1'}]});
   if(path===prefix||path===prefix+'/orders')return reply({tenantId:'north',revision:'n1',tasks:[task,other]});
   if(path===prefix+'/orders/actions'){
    calls.push(JSON.parse(options.body));
    if(calls.length===1)return {ok:false,status:409,json:async()=>({code:'CONNECTION_REVISION_CHANGED'})};
    await new Promise(done=>release=done);
    return reply({action:'PAUSE',desired:'PAUSED'});
   }
   return fallback(path,options);
  };
  try{
   await login(ui);
   if(detail){ui.d.querySelector('#tenant-tasks .task-card').click();await flush();}
   const root=el(detail?'tenant-detail':'tenant-tasks'),pause=()=>root.querySelector('[data-tenant-action=PAUSE]');
   const neighbor=el('tenant-tasks').lastChild.querySelector('[data-tenant-action=PAUSE]');
   const url=ui.w.location.href;
   ui.w.scrollY=560;
   const scroll=[];ui.w.scrollTo=(...args)=>scroll.push(args);
   root.querySelector('details').open=false;
   pause().click();
   assert.match(el('task-confirm').textContent,/orders/);
   el('task-confirm').dispatchEvent(new ui.w.Event('cancel',{cancelable:true}));await flush();
   assert.equal(calls.length,0);
   pause().click();task.revision='r2';el('tenant-refresh').click();await flush();
   el('task-confirm-apply').click();await flush();
   assert.equal(calls.length,0);
   pause().click();el('task-confirm-apply').click();await flush();
   assert.equal(el('tenant-tasks').children.length,2);
   assert.match(el('task-feedback').textContent,/连接修订|connection revisions/);
   pause().click();const apply=el('task-confirm-apply');apply.click();apply.click();await flush();
   assert.equal(calls.length,2);assert.deepEqual(calls[1],{action:'PAUSE',expectedRevision:'r2'});
   assert.ok(pause().disabled);assert.ok(neighbor.isConnected);assert.equal(neighbor.disabled,false);
   release();await flush();
   assert.ok(pause().disabled);
   Object.assign(task,{revision:'r3',workerState:'STOPPED',desired:'PAUSED',actions:['RESUME'],errorCount:0});
   task.status.run_state='PAUSED';el('tenant-refresh').click();await flush();
   assert.match(root.querySelector('.task-status-badge').textContent,/已暂停/);
   assert.equal(root.querySelector('[data-tenant-action=RESUME]').disabled,false);
   assert.equal(root.querySelector('details').open,false);
   assert.equal(el('tenant-detail-page').classList.contains('hidden'),!detail);
   assert.deepEqual(scroll,[]);assert.equal(ui.w.location.href,url);
  }finally{ui.w.close();}
 }
});

test('tenant pause follows the cluster receipt without resubmitting or claiming success on rejection',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch;
 const prefix='/api/tenants/north/tasks',reply=value=>({ok:true,json:async()=>value});
 const task={id:'orders',revision:'r1',desired:'RUNNING',workerState:'RUNNING',actions:['PAUSE'],status:{run_state:'RUNNING'}};
 let posts=0,reads=0,receipt;
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session')return reply({...await (await fallback(path,options)).json(),permissions:[],
   tenantChoices:[{id:'north',name:'North',revision:'n1'}]});
  if(path===prefix)return reply({tenantId:'north',revision:'n1',tasks:[task]});
  if(path===prefix+'/orders/actions'){
   posts++;receipt={requestId:options.headers['X-Request-ID'],action:'PAUSE',taskId:'orders',phase:'QUEUED'};
   return reply(receipt);
  }
  if(path===prefix+'/orders/control-commands/'+receipt?.requestId){
   reads++;
   return reply(reads===1?{...receipt,phase:'ACCEPTED'}:{...receipt,phase:'REJECTED',code:'REVISION_CHANGED'});
  }
  return fallback(path,options);
 };
 try{
  await login(ui);
  const pause=()=>ui.d.querySelector('#tenant-tasks [data-tenant-action=PAUSE]');
  pause().click();ui.d.getElementById('task-confirm-apply').click();await flush();
  assert.equal(pause().disabled,true);
  ui.d.getElementById('tenant-refresh').click();await flush();
  assert.equal(pause().disabled,false);
  assert.equal(posts,1);assert.equal(reads,2);
  assert.match(ui.d.querySelector('#task-feedback.error').textContent,/刷新/);
  assert.match(ui.d.querySelector('#tenant-tasks .task-status-badge').textContent,/运行中/);
 }finally{ui.w.close();}
});

for(const [product,authentication,endpoint] of [
 ['CLICKHOUSE','PASSWORD','jdbc:clickhouse://one.example:21426,two.example:21426/warehouse?ssl=true&sslmode=none'],
 ['KAFKA','SASL','kafka://one.example:9092,two.example:9092'],
 ['PULSAR','TOKEN','pulsar://broker.example:6650']
])test('workspace form round trip and revision-only probe '+product,async()=>{
 const ui=setup(),fallback=ui.w.fetch,writes=[];
 let saved,probe;
 const reply=value=>({ok:true,status:200,json:async()=>value});
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/connection-products')return reply([{id:product,roles:[{role:'SINK'}],
   connectionProbe:'LOCAL_JDBC',connectionProbeRoles:['SINK'],
   connectionForm:{authentication,roleFields:{SINK:[]}}}]);
  if(path.startsWith('/api/connections?'))return reply({connections:saved?[saved]:[],next:null});
  if(path==='/api/connections/sample/test'){
   probe=JSON.parse(options.body);
   return reply({...saved,status:'REACHABLE'});
  }
  if(path==='/api/connections'||path==='/api/connections/sample'){
   const body=JSON.parse(options.body);
   writes.push(body);
   saved={...saved,...body,revision:'rev'+writes.length,status:'UNTESTED',credentialConfigured:Boolean(body.credential||saved?.credentialConfigured)};
   delete saved.credential;
   return reply(saved);
  }
  return fallback(path,options);
 };
 try{
  await login(ui);ui.d.getElementById('connections-nav').click();await flush();
  ui.d.getElementById('connection-create').click();
  const form=ui.d.getElementById('connection-form'),fields=form.elements;
  fields.product.value=product;fields.product.dispatchEvent(new ui.w.Event('change'));
  fields.connectionId.value='sample';fields.name.value='Sample';fields.endpoint.value=endpoint;
  if(authentication==='PASSWORD')fields.username.value='reader';
  if(authentication!=='SASL')fields.credential.value='fixture-only';
  else assert.ok(fields.credential.disabled&&fields.username.disabled);
  const submit=async()=>{form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();};
  await submit();
  assert.equal(writes[0].endpoint,endpoint);
  assert.equal(writes[0].username,authentication==='PASSWORD'?'reader':'');
  assert.equal(writes[0].credential,authentication==='SASL'?undefined:'fixture-only');
  ui.d.querySelector('[data-connection-action=edit]').click();
  assert.equal(fields.endpoint.value,endpoint);
  assert.equal(fields.credential.value,'');
  fields.name.value='Renamed';
  await submit();
  assert.equal(writes[1].expectedRevision,'rev1');
  assert.equal(writes[1].endpoint,endpoint);
  assert.ok(!Object.hasOwn(writes[1],'credential'));
  ui.d.querySelector('[data-connection-test=SINK]').click();await flush();
  assert.deepEqual(probe,{expectedRevision:'rev2',role:'SINK'});
 }finally{ui.dom.window.close();}
});

test('SQL tabs isolate reversed completions, database, draft and session cleanup',async()=>{
 const ui=setup(),fallback=ui.w.fetch,pending=new Map(),ids=new Map(),cancelled=[];
 const reply=data=>({ok:true,status:200,json:async()=>data});
 const get=id=>ui.d.getElementById(id);
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),sqlWorkspaceAvailable:true}):response;
  }
  if(path==='/api/connection-products')return reply([{id:'H2',nativeSql:true,nativeSqlCancel:true}]);
  if(path==='/api/v1/connections?limit=50')return reply({connections:[{
   id:'tabs',name:'Example',product:'H2',revision:'rev',username:'reader',roles:{SQL:{}}
  }]});
  if(path.includes('/sql-databases?'))return reply({databases:['first','second'],currentDatabase:'first'});
  if(path.includes('/sql-catalog?'))return reply({kind:'SCHEMA',items:[]});
  if(path.endsWith('/sql/cancel')){
   cancelled.push(JSON.parse(options.body).executionId);
   return reply({requested:true});
  }
  if(path.endsWith('/sql')){
   const {database,executionId}=JSON.parse(options.body);
   ids.set(database,executionId);
   return new Promise(resolve=>pending.set(database,()=>resolve(reply({elapsedMillis:1,
    results:[{columns:['name'],rows:[[database]]}]}))));
  }
  return fallback(path,options);
 };
 try{
  ui.w.eval(sqlWorkspaceScript);await login(ui);
  get('query-workspace-nav').click();await flush();
  const run=async database=>{
   get('sql-database').value=database;
   get('sql-database').dispatchEvent(new ui.w.Event('change'));
   get('sql-input').value='SELECT name FROM shared_table';
   get('sql-workspace-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));
   await flush();
  };
  await run('first');
  get('sql-add-tab').click();await flush();
  assert.equal(get('sql-input').value,'');
  await run('second');
  assert.equal(pending.size,2);
  get('sql-tab-1').click();
  get('sql-cancel').click();await flush();
  assert.ok(ids.get('first'));
  assert.deepEqual(cancelled,[ids.get('first')]);
  get('sql-tab-2').click();
  pending.get('second')();await flush();
  pending.get('first')();await flush();
  assert.equal(get('sql-results').querySelector('td').textContent,'second');
  get('sql-tab-1').click();
  assert.equal(get('sql-database').value,'first');
  assert.equal(get('sql-results').querySelector('td').textContent,'first');
  assert.equal(ui.d.querySelectorAll('#sql-input').length,1);
  for(const database of ['second','first']){
   get('sql-database').value=database;
   get('sql-database').dispatchEvent(new ui.w.Event('change'));
   assert.equal(get('sql-input').value,database==='first'?'SELECT name FROM shared_table':'');
  }
  get('sql-reload').click();await flush();
  assert.equal(get('sql-input').value,'SELECT name FROM shared_table');
  get('sql-tab-1').nextElementSibling.click();
  assert.ok(get('sql-discard-tab'));
  get('sql-discard-tab').click();await flush();
  assert.equal(get('sql-results').querySelector('td').textContent,'second');
  ui.w.RivomeshSqlWorkspace.clear();
  assert.equal(get('sql-input').value,'');
  assert.equal(get('sql-results').childElementCount,0);
  assert.equal(ui.w.RivomeshSqlWorkspace.hasDrafts(),false);
 }finally{ui.dom.window.close();}
});

test('message source workspaces send a bounded cursor without SQL, group or subscription',async()=>{
 let streamSample=0;
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 const reply=data=>({ok:true,status:200,json:async()=>data});
 let samples=0;
 const sent=[],cursor={topic:'events',partition:1,position:'20',limit:10};
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   if(!response.ok)return response;
   return reply({...await response.json(),permissions:[],tenantChoices:[
    {id:'north',name:'North',revision:'north-rev',queryAvailable:true,tenantAdministrator:true}]});
  }
  if(!path.startsWith('/api/tenants/'))return fallback(path,options);
  assert.equal(options.headers['X-Authorization-Revision'],'north-rev');
  if(path.endsWith('/tasks'))return reply({tenantId:'north',revision:'north-rev',tasks:[]});
  if(path.includes('/v1/connections?'))return reply({connections:[
   {id:'events',name:'Events',product:'BROKER',messageCursor:cursor,messageDirectory:true,revision:'r1',roles:{SOURCE:{}}},
   {id:'inquiry',name:'Inquiry',product:'INQUIRY_PROVIDER',messageDirectory:true,revision:'r5',roles:{SOURCE:{}}},
   {id:'lookup',name:'Lookup',product:'LOOKUP_PROVIDER',messageDirectory:true,revision:'r4',roles:{SOURCE:{}}},
   {id:'queues',name:'Queues',product:'QUEUE_PROVIDER',messageDirectory:true,revision:'r3',roles:{SOURCE:{}}},
   {id:'streams',name:'Streams',product:'STREAM_PROVIDER',streamCatalog:true,groupProgress:true,revision:'r2',roles:{SOURCE:{}}},
   {id:'positioned',name:'Positioned stream',product:'STREAM_CURSOR_PROVIDER',streamCatalog:true,groupProgress:true,messageCursor:cursor,revision:'r2',roles:{SOURCE:{}}},
   {id:'output',name:'Output',product:'BROKER',revision:'r1',roles:{SINK:{}}}]});
  const input=JSON.parse(options.body);
  if(path.endsWith('/inquiry/messages')){
   if(input.resource.kind==='ROOT')return reply({observedAt:new Date().toISOString(),items:[{kind:'QUEUE_LOOKUP',name:'queue',fields:{}}]});
   assert.deepEqual(input,{revision:'r5',resource:{kind:'QUEUE',name:'SALES',offset:0}});
   return reply({observedAt:new Date().toISOString(),items:[{kind:'QUEUE',name:'SALES',fields:{maxDepth:'5000'}}]});
  }
  if(path.endsWith('/lookup/messages')){
   if(input.resource.kind==='ROOT')return reply({observedAt:new Date().toISOString(),items:[{kind:'STREAM_LOOKUP',name:'stream',fields:{}}]});
   assert.deepEqual(input,{revision:'r4',resource:{kind:'STREAM',name:'events',offset:0}});
   return reply({observedAt:new Date().toISOString(),items:[{kind:'STREAM',name:'events',fields:{committedOffset:'9007199254740993'}}]});
  }
  if(path.endsWith('/queues/messages')){
   if(input.resource.kind==='QUEUE'){
    assert.equal(input.resource.name,'inbox');
    return reply({observedAt:new Date().toISOString(),items:[{kind:'BINDING',name:'sales',fields:{routingKey:'order.*'}}]});
   }
   assert.deepEqual(input,{revision:'r3',resource:{kind:'ROOT',name:'',offset:0}});
   return reply({observedAt:new Date().toISOString(),items:[{kind:'QUEUE',name:'inbox',expandable:true,fields:{messages_ready:'0'}}]});
  }
  if(path.endsWith('/streams/messages') || path.endsWith('/positioned/messages')){
   if(input.resource){
    const tick=++streamSample;
    assert.deepEqual(input.resource,{kind:'STREAM',name:'orders-stream',offset:0});
    return reply({observedAt:tick===1?'2026-01-01T00:00:00Z':'2026-01-01T00:00:02Z',items:[{kind:'CONSUMER_GROUP',name:'existing',
     expandable:false,fields:{pendingEntries:'1',streamLag:'0',entriesRead:String(tick*3)}}]});
   }
   assert.deepEqual(input,{revision:'r2',after:null});
   return reply({observedAt:'2026-01-01T00:00:00Z',items:[{name:'orders-stream'}]});
  }
  if(input.resource) {
   assert.equal(path,'/api/tenants/north/v1/connections/events/messages');
   if(input.resource.kind==='TOPIC')samples++;
   return reply({observedAt:samples>1?'2026-01-01T00:00:02Z':'2026-01-01T00:00:00Z',items:input.resource.kind==='ROOT'
    ?[{kind:'TOPIC',name:'orders.events',expandable:true,fields:{}}]
    :[{kind:'PARTITION',name:'0',expandable:false,fields:{endOffset:samples>1?'9007199254740994':'9007199254740993',earliestOffset:'TIMEOUT',leader:'FORBIDDEN',isr:'0'}}]});
  }
  sent.push([path,input]);
  return reply({elapsedMillis:1,results:[{columns:['position'],rows:[['position-20']]}]});
 };
 try{
  ui.w.eval(sqlWorkspaceScript);await login(ui);
  el('tenant-select').value='north';el('tenant-select').dispatchEvent(new ui.w.Event('change'));await flush();
  el('query-workspace-nav').click();await flush();
  assert.equal(el('sql-connection').value,'events');
  assert.doesNotMatch(el('sql-connection').textContent,/Output/);
  const topic=ui.d.querySelector('[data-sql-name="orders.events"]');
  assert.ok(topic);
  topic.open=true;
  topic.dispatchEvent(new ui.w.Event('toggle'));
  await flush();
  assert.match(topic.textContent,/9007199254740993/);
  assert.match(topic.textContent,/读取超时|Timed out/);
  assert.match(topic.textContent,/无权查看|Access denied/);
  assert.match(topic.textContent,/同步副本数 · 0|In-sync replicas · 0/);
  assert.match(topic.textContent,/采样已超过|Sample older/);
  assert.match(topic.textContent,/刷新对比|second sample/);
  [...topic.querySelectorAll('button')].find(button=>!button.dataset.topicCursor).click();await flush();
  assert.match(topic.textContent,/0\.50/);
  const fill=topic.querySelector('[data-topic-cursor]');
  fill.click();
  assert.equal(JSON.parse(el('sql-input').value).topic,'orders.events');
  assert.ok(fill.disabled);
  el('sql-input').value='';
  el('sql-input').dispatchEvent(new ui.w.Event('input'));
  assert.ok(!fill.disabled);
  assert.equal(el('sql-estimate').hidden,true);
  el('workspace-examples').querySelector('button').click();
  assert.deepEqual(JSON.parse(el('sql-input').value),cursor);
  el('sql-execute').click();await flush();
  assert.deepEqual(sent,[['/api/tenants/north/v1/connections/events/messages',{revision:'r1',cursor}]]);
  assert.match(el('sql-results').textContent,/position-20/);
  el('workspace-examples').querySelector('[data-cursor-form]').click();
  const form=ui.d.querySelector('dialog.sql-cell-dialog form');
  assert.equal(form.elements.maskedSample.checked,false);
  form.elements.maskedSample.checked=true;
  form.elements.limit.value='26';
  form.requestSubmit();await flush();
  assert.equal(sent.length,1);
  form.elements.limit.value='2';
  form.elements.position.value='9223372036854775807';
  form.requestSubmit();await flush();
  assert.deepEqual(sent.at(-1)[1],{revision:'r1',sample:'MASKED',cursor:{...cursor,position:'9223372036854775807',limit:2}});
  assert.deepEqual(JSON.parse(el('sql-input').value),cursor);
  el('sql-connection').value='streams';
  el('sql-connection').dispatchEvent(new ui.w.Event('change'));await flush();
  assert.ok(el('sql-workspace-form').hidden);
  assert.ok(el('sql-execute').disabled);
  const stream=ui.d.querySelector('[data-sql-name="orders-stream"]');
  stream.open=true;
  stream.dispatchEvent(new ui.w.Event('toggle'));await flush();
  assert.match(stream.textContent,/existing/);
  assert.match(stream.textContent,/(尚未投递（条）|Undelivered entries) · 0/);
  assert.match(stream.textContent,/(已投递待确认（条）|Pending entries) · 1/);
  stream.querySelector('button').click();await flush();
  assert.match(stream.textContent,/(已读增量（条.秒）|Entries read.s) · 1\.50/);
  el('sql-connection').value='positioned';
  el('sql-connection').dispatchEvent(new ui.w.Event('change'));await flush();
  assert.equal(el('sql-workspace-form').hidden,false);
  const positioned=ui.d.querySelector('[data-sql-name="orders-stream"]');
  positioned.open=true;
  positioned.dispatchEvent(new ui.w.Event('toggle'));await flush();
  positioned.querySelector('[data-topic-cursor]').click();
  assert.equal(JSON.parse(el('sql-input').value).topic,'orders-stream');
  el('sql-connection').value='queues';
  el('sql-connection').dispatchEvent(new ui.w.Event('change'));await flush();
  assert.ok(el('sql-workspace-form').hidden && el('sql-execute').disabled);
  assert.match(ui.d.querySelector('[data-sql-name="inbox"]').textContent,/(待投递|Ready) · 0/);
  const inbox=ui.d.querySelector('[data-sql-name="inbox"]');
  inbox.open=true;inbox.dispatchEvent(new ui.w.Event('toggle'));await flush();
  assert.match(inbox.textContent,/order\.\*/);
  assert.match(inbox.textContent,/(待投递|Ready) · 0/);
  el('sql-connection').value='lookup';
  el('sql-connection').dispatchEvent(new ui.w.Event('change'));await flush();
  const streamName=ui.d.querySelector('[data-stream-lookup]');
  streamName.value='events';
  streamName.dispatchEvent(new ui.w.KeyboardEvent('keydown',{key:'Enter'}));await flush();
  assert.match(ui.d.querySelector('[data-sql-name="events"]').textContent,/9007199254740993/);
  el('sql-connection').value='inquiry';
  el('sql-connection').dispatchEvent(new ui.w.Event('change'));await flush();
  const inquiry=ui.d.querySelector('[data-queue-lookup]');
  inquiry.value='SALES';
  inquiry.dispatchEvent(new ui.w.KeyboardEvent('keydown',{key:'Enter'}));await flush();
  assert.match(ui.d.querySelector('[data-sql-name="SALES"]').textContent,/(最大队列深度|Maximum depth) · 5000/);
 }finally{ui.w.close();}
});

test('additional database grants require an explicit selection and preserve grant revisions',async()=>{
 const ui=setup(),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 const reply=value=>({ok:true,status:200,json:async()=>value});
 const writes=[];
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),sqlWorkspaceAvailable:true}):response;
  }
  if(path==='/api/connection-products')return reply([{id:'POSTGRESQL',nativeSql:true,databaseGrants:true}]);
  if(path==='/api/v1/connections?limit=50')return reply({connections:[
   {id:'orders',name:'Orders',product:'POSTGRESQL',revision:'r1',roles:{SOURCE:{}}}]});
  if(path.includes('/sql-databases?'))return reply({databases:['main','extra'],currentDatabase:'main'});
  if(path.includes('/sql-catalog?'))return reply({kind:'SCHEMA',items:[]});
  if(path.includes('/write-database?'))return reply({parent:'r1',revision:'g1',rights:{approve:['reviewer']}});
  if(path.endsWith('/write-database')){writes.push(JSON.parse(options.body));return reply({revision:'g2'});}
  return fallback(path,options);
 };
 try{
  ui.w.eval(sqlWorkspaceScript);await login(ui);el('query-workspace-nav').click();await flush();
  assert.equal(ui.d.querySelector('[data-grant-editor]'),null);
  el('sql-database').value='extra';el('sql-database').dispatchEvent(new ui.w.Event('change'));await flush();
  ui.d.querySelector('[data-grant-editor]').click();await flush();
  const form=ui.d.querySelector('dialog[open] [data-database-grants]');
  assert.equal(form.querySelector('[name=approve]').value,'reviewer');
  form.querySelector('[name=submit]').value='alice, bob';
  assert.equal(writes.length,0);
  ui.d.querySelector('dialog[open] [data-grant-save]').click();await flush();
  assert.deepEqual(writes,[{expectedRevision:'r1',expectedGrantRevision:'g1',
   database:'extra',rights:{submit:['alice','bob'],approve:['reviewer'],direct:[]}}]);
 }finally{ui.dom.window.close();}
});

for (const replacementPreview of [false,true]) test(replacementPreview?'scalar preview binds the saved connection and clears a stale plan':'member uses only the confirmed native reader and never the administrator SQL route',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 const reply=data=>({ok:true,status:200,json:async()=>data});
 const reads=[];
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),managedNavigation:true,connectionQueryAvailable:true,
    permissions:replacementPreview?['WORKSPACE_READ','WORKSPACE_WRITE_SUBMIT']:['WORKSPACE_READ'],taskScope:[]}):response;
  }
  if(path.startsWith('/api/query-connections'))return reply({connections:[
   {id:'cache',name:'Cache',product:'REDIS',revision:'c2',nativeRead:{version:'a1',replacementPreview,memberPreview:replacementPreview,nativeSql:true,nativeData:true}},
   {id:'events',name:'Events',product:'KAFKA',revision:'c1',nativeRead:{version:'a2',nativeData:true,
    messageCursor:{topic:'orders',partition:0,position:'0',limit:5},messageDirectory:true}},
   {id:'directory',name:'Directory',product:'KAFKA',revision:'c3',nativeRead:{version:'a3',nativeData:true,messageDirectory:true}},
   {id:'cursor',name:'Cursor',product:'KAFKA',revision:'c4',nativeRead:{version:'a4',nativeData:true,
    messageCursor:{topic:'orders',partition:0,position:'0',limit:5}}}
  ]});
  if(path.includes('/connections/')){
   reads.push([path,options.body&&JSON.parse(options.body)]);
   if(path.endsWith('/replacement-preview'))return reply({id:'plan-1',preview:'SET <key>',paths:['SUBMIT']});
   if(path.endsWith('/write-scalar'))return reply({state:'PROPOSED'});
   if(path.includes('/events/')||path.includes('/directory/'))return reply({observedAt:'2026-01-01T00:00:00Z',items:[
     {kind:'TOPIC',name:'orders',expandable:true,fields:{}}]});
   return reply({elapsedMillis:2,results:[{columns:['value'],rows:[['visible']]}]});
  }
  return fallback(path,options);
 };
 try{
  ui.w.eval(sqlWorkspaceScript);await login(ui);await flush();
  assert.deepEqual(reads.shift(),['/api/connections/cache/query/native',
   {revision:'c2',accessVersion:'a1',query:'{"operation":"databases"}'}]);
  assert.deepEqual(reads.shift(),['/api/connections/cache/query/native',
   {revision:'c2',accessVersion:'a1',query:'{"operation":"scan","cursor":"0","pattern":"*"}'}]);
  const query='{"operation":"get","key":"fixture:1"}';
  el('sql-input').value=query;
  el('sql-input').dispatchEvent(new ui.w.Event('input'));
  assert.equal(el('sql-execute').disabled,false);
  el('sql-execute').click();await flush();
  assert.match(el('sql-results').textContent,/visible/);
  const panel=el('sql-results').querySelector('details textarea')?.closest('details') ?? null;
  if(replacementPreview){
   assert.ok(panel);
   panel.querySelector('input').value='fixture:1';
   const [original,replacement]=panel.querySelectorAll('textarea');
   original.value='visible'; replacement.value='next';
   panel.querySelector('button').click();await flush();
   assert.deepEqual(reads.at(-1),['/api/connections/cache/query/replacement-preview',
    {revision:'c2',accessVersion:'a1',resource:'fixture:1',original:'visible',replacement:'next'}]);
   assert.match(panel.textContent,/SET <key>/);
   panel.querySelectorAll('button')[1].click();
   assert.equal(reads.length,2);
   panel.querySelectorAll('button')[1].click();await flush();
   assert.deepEqual(reads.at(-1),['/api/v1/connections/cache/write-scalar',{operation:'SUBMIT',id:'plan-1'}]);
   replacement.dispatchEvent(new ui.w.Event('input'));
   assert.doesNotMatch(panel.textContent,/SET <key>/);
   const edit=el('sql-results').querySelector('[data-member-preview]');
   edit.querySelectorAll('input')[0].value='lookup';
   edit.querySelectorAll('input')[1].value='field';
   edit.querySelectorAll('textarea')[0].value='A';
   edit.querySelectorAll('textarea')[1].value='B';
   edit.querySelector('button').click();await flush();
   assert.deepEqual(reads.at(-1)[1],{revision:'c2',accessVersion:'a1',member:true,resource:'lookup',
    original:'["hash","field","A"]',replacement:'["hash","field","B"]'});
   return;
  }
  assert.equal(panel,null);
  el('sql-connection').value='events';
  el('sql-connection').dispatchEvent(new ui.w.Event('change'));await flush();
  assert.ok(ui.d.querySelector('[data-sql-name=orders]'));
  assert.deepEqual(reads,[
   ['/api/connections/cache/query/native',{revision:'c2',accessVersion:'a1',query}],
   ['/api/connections/events/query/native',{revision:'c1',accessVersion:'a2',resource:{kind:'ROOT',name:'',offset:0}}]
  ]);
  el('sql-connection').value='directory';
  el('sql-connection').dispatchEvent(new ui.w.Event('change'));await flush();
  assert.ok(ui.d.querySelector('[data-sql-name=orders]'));
  assert.equal(el('sql-workspace-form').hidden,true);
  assert.equal(reads.at(-1)[1].accessVersion,'a3');
  el('sql-connection').value='cursor';
  el('sql-connection').dispatchEvent(new ui.w.Event('change'));await flush();
  assert.equal(el('sql-workspace-form').hidden,false);
  assert.equal(reads.length,3);
 }finally{ui.w.close();}
});

test('Redis CLI shortcuts use bounded scan pages and Pulsar accepts a known tenant after failed listing',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 const reply=data=>({ok:true,status:200,json:async()=>data});
 const calls=[];
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),managedNavigation:true,connectionQueryAvailable:true,
    permissions:['WORKSPACE_READ'],taskScope:[]}):response;
  }
  if(path.startsWith('/api/query-connections'))return reply({connections:[
   {id:'cache',name:'Cache',product:'REDIS',revision:'c2',nativeRead:{version:'a1',nativeSql:true,nativeData:true,readSurfaces:['INSTANCE_METRICS_V1','LOGICAL_DATABASES_V1']}},
   {id:'events',name:'Events',product:'PULSAR',revision:'c1',nativeRead:{version:'a2',nativeData:true,
    messageCursor:{topic:'persistent://public/default/topic'},messageDirectory:true}}
  ]});
  if(path.endsWith('/query/native')){
   const body=JSON.parse(options.body);calls.push(body);
   if(body.resource?.kind==='ROOT')return {...reply({code:'MESSAGE_DIRECTORY_AUTHORIZATION'}),ok:false,status:409};
   if(body.resource)return reply({observedAt:new Date().toISOString(),items:[{kind:'NAMESPACE',name:'public/default',expandable:true,fields:{partitions:'17'}}]});
   const request=JSON.parse(body.query);
   if(request.operation==='databases')return reply({elapsedMillis:2,results:[{columns:['database','scope'],rows:[['0','standalone'],['2','standalone']]}]});
   if(request.operation==='metrics')return reply({elapsedMillis:2,results:[{columns:['time','memory','clients','percent'],rows:[['now','120','3',null]]}]});
   if(request.operation!=='scan')return reply({elapsedMillis:2,results:[{columns:['key','value'],rows:[[request.key,'string']]}]});
   const rows=request.cursor==='42'?[['53',null]]:request.cursor==='53'?[['0','sample-key'],['0','a:b:two words']]:[['42','sample-key']];
   return reply({elapsedMillis:2,results:[{columns:['cursor','key'],rows}]});
  }
  return fallback(path,options);
 };
 try{
  ui.w.eval(sqlWorkspaceScript);await flush();
  const registry=ui.w.RivomeshWorkspaceViews,load=registry.get('REDIS');
  registry.set('REDIS',async()=>{throw new Error('unavailable');});
  await login(ui);await flush();
  const editor=el('sql-input'),tree=el('sql-object-tree');
  assert.equal(el('sql-execute').disabled,true);
  registry.set('REDIS',load);
  tree.querySelector('button').click();await flush();
  assert.equal(el('sql-execute').disabled,false);
  assert.equal(JSON.parse(calls.shift().query).operation,'databases');
  assert.equal(JSON.parse(calls.shift().query).operation,'scan');
  const inspector=ui.d.querySelector('.kv-inspector');
  inspector.querySelectorAll('.kv-heading button')[2].click();
  editor.value='keys *';editor.dispatchEvent(new ui.w.Event('input'));
  el('sql-execute').click();await flush();
  assert.deepEqual(JSON.parse(calls[0].query),{operation:'scan',cursor:'0',pattern:'*'});
  assert.match(tree.textContent,/sample-key/);
  tree.querySelector('.kv-footer button').click();await flush();
  assert.equal(JSON.parse(calls[1].query).cursor,'42');
  tree.querySelector('.kv-footer button').click();await flush();
  assert.equal(JSON.parse(calls[2].query).cursor,'53');
  const group=tree.querySelector('input[type=checkbox]');
  group.click();
  assert.equal(tree.querySelectorAll('[data-sql-item]').length,2);
  assert.equal(tree.querySelectorAll('.sql-tree-branch').length,2);
  const item=tree.querySelector('[data-sql-item="a:b:two words"]');
  item.click();await flush();
  assert.deepEqual(JSON.parse(calls[3].query),{operation:'type',key:'a:b:two words'});
  assert.equal(JSON.parse(calls[4].query).operation,'get');
  assert.equal(inspector.querySelector('.kv-content').textContent,'string');
  assert.doesNotMatch(item.textContent,/HLEN/);
  tree.querySelector('input').value='session:*';
  tree.querySelector('.kv-filters button').click();await flush();
  assert.deepEqual(JSON.parse(calls[5].query),{operation:'scan',cursor:'0',pattern:'session:*'});
  assert.equal(tree.querySelectorAll('[data-sql-item]').length,1);
  assert.equal(editor.value,'keys *');
  const suggestions=el('sql-completions');
  const typeText=text=>{
   editor.value=text;
   editor.dispatchEvent(new ui.w.Event('input'));
  };
  typeText('ge');
  assert.equal(suggestions.textContent,'GET');
  typeText('GET sam');
  assert.equal(suggestions.textContent,'sample-key');
  typeText('DEL sam');
  assert.equal(suggestions.hidden,true);
  typeText('{"operation":"ge');
  assert.equal(suggestions.hidden,true);
  assert.doesNotMatch(el('query-workspace-view').textContent,/connector\.REDIS\.workspaceHelp/);
  inspector.querySelector('button').click();await flush();
  assert.match(inspector.textContent,/120 B/);
  assert.match(inspector.textContent,/暂无数据|Unavailable/);
  inspector.querySelectorAll('button')[1].click();await flush();
  const db=tree.querySelector('select');
  db.value='2';db.dispatchEvent(new ui.w.Event('change'));await flush();
  assert.equal(editor.value,'');
  assert.equal(JSON.parse(calls.at(-1).query).database,'2');
  assert.equal(inspector.querySelector('.kv-content'),null);
  typeText('get sample-key');
  el('sql-execute').click();await flush();
  assert.deepEqual(JSON.parse(calls.at(-1).query),{operation:'get',key:'sample-key',database:'2'});
  const n=calls.length;
  typeText('{"operation":"get","database":"3","key":"sample-key"}');
  el('sql-execute').click();await flush();
  assert.equal(calls.length,n);
  db.value='';db.dispatchEvent(new ui.w.Event('change'));await flush();
  assert.equal(editor.value,'{"operation":"ge');
  el('sql-connection').value='events';el('sql-connection').dispatchEvent(new ui.w.Event('change'));await flush();
  assert.match(tree.textContent,/权限|permissions/);
  tree.querySelector('input').value='public';
  tree.querySelector('button').click();await flush();
  assert.deepEqual(calls.at(-1).resource,{kind:'TENANT',name:'public',offset:0});
  assert.match(tree.textContent,/public\/default/);
  const watch=tree.querySelector('[data-observe-metrics]');
  watch.click();await flush();
  assert.match(tree.textContent,/PULSAR · public/);
  assert.match(tree.querySelector('[data-observation]').textContent,/17/);
  for(const shape of ['SERIES','PAGE','RECORD','POINT','EVENTS']){
    const container=ui.d.createElement('div');
    const sample={id:'a',series:'load',value:'<img src=x>',unit:'ms',quality:'GOOD',source:'test',time:0};
    ui.w.RivomeshObservationView.render(container,shape,{items:[sample,sample],gap:true,dropped:3});
    assert.equal(container.querySelectorAll('tr').length,1);
    assert.equal(container.querySelector('img'),null);
    assert.match(container.textContent,/msGOODtest/);
  }
  watch.click();await flush();
  assert.doesNotMatch(tree.textContent,/PULSAR · public/);
  assert.equal(watch.disabled,true);
  tree.querySelector('button').click();await flush();
  tree.querySelector('[data-observe-metrics]').click();await flush();
  assert.ok(tree.querySelector('[data-observation]'));
  ui.w.dispatchEvent(new ui.w.Event('offline'));await flush();
  assert.equal(tree.querySelector('[data-observation]'),null);
 }finally{ui.w.close();}
});

test('scalar reviewer can inspect and approve without query access',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,requests=[];
 const reply=data=>({ok:true,status:200,json:async()=>data});
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),managedNavigation:true,workspaceWritesAvailable:true,
    permissions:['WORKSPACE_WRITE_APPROVE'],taskScope:[]}):response;
  }
  if(path.startsWith('/api/workspace-write-connections'))return reply({connections:[
    {id:'cache',name:'Cache',product:'REDIS',revision:'c2',workspaceWrites:false,scalarChanges:true}]});
  if(path.endsWith('/write-scalar')){
    requests.push(JSON.parse(options.body));
    return reply({items:[{id:'p1',resource:'k',actor:'tester',original:'old',replacement:'new',
      state:'PROPOSED',mine:false,expiresAt:'2026-12-17T01:00:00Z'}],state:'APPROVED'});
  }
  return fallback(path,options);
 };
 try{
  ui.w.eval(sqlWorkspaceScript);await login(ui);await flush();
  const panel=ui.d.querySelector('[data-sql-i18n=scalarInbox]')?.parentElement;
  assert.ok(panel&&!panel.hidden);
  panel.querySelector('button').click();await flush();
  assert.match(panel.textContent,/old/);
  panel.querySelector('details').querySelector('button').click();
  assert.equal(requests.length,1);
  panel.querySelector('details').querySelector('button').click();await flush();
  assert.deepEqual(requests,[{operation:'LIST'},{operation:'APPROVE',id:'p1'}]);
 }finally{ui.w.close();}
});

for(const product of ['GAUSSDB','APACHE_AGE'])
test(product+' empty keyed tables distinguish grid denial reasons',async()=>{
 let denial, previewDatabase;
 const ui=setup(),fallback=ui.w.fetch;
 const observedCatalog=[];
 const reply=value=>({ok:true,status:200,json:async()=>value});
 ui.w.fetch=async(path,options)=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),sqlWorkspaceAvailable:true}):response;
  }
  if(path==='/api/connection-products')return reply([{id:product,nativeSql:true,
   sqlCompletion:{version:1,identifierQuote:'`',catalogPageSize:12,keywords:[],functions:['CUSTOM_FN','INVALID();']}}]);
  if(path==='/api/v1/connections?limit=50')return reply({connections:[{
   id:'workspace-saved',name:'Saved '+product,product,revision:'fixture-rev',
   username:'reader',roles:{SOURCE:{},SINK:{}}
  }]});
  const params=new URL(path,'https://example.com').searchParams;
  if(path.includes('/sql-databases?'))return reply(params.get('role')==='SOURCE'
   ?{databases:['data warehouse','postgres'],currentDatabase:'postgres'}
   :{databases:['reporting'],currentDatabase:'reporting'});
  if(path.includes('/sql-catalog?')){
   observedCatalog.push([params.get('role'),params.get('catalog'),params.get('limit')]);
   return reply({kind:'SCHEMA',items:[{name:'public'}]});
  }
  if(path.endsWith('/sql/preview')){
   previewDatabase=JSON.parse(options.body).database;
   return reply({});
  }
  if(path.endsWith('/sql')){
   if(denial==='EDIT'||denial==='EMPTY'||denial==='CLIPPED'||denial==='MISSING_REF'){
    if(denial==='CLIPPED'||denial==='MISSING_REF')return reply({elapsedMillis:1,results:[{
     columns:['note'],rows:[['one']],truncated:true,moreRows:true,clipped:denial==='CLIPPED',
     references:{result:'ticket',rows:denial==='CLIPPED'?['r']:[]},
     origin:{database:'postgres',schema:'public',table:'orders',columns:[{writable:true}]}}]});
    const rows=Array.from({length:denial==='EDIT'?53:0},(_,i)=>[String(i+1)]);
    return reply({elapsedMillis:1,results:[{columns:['note'],rows,truncated:denial==='EDIT',moreRows:denial==='EDIT',
     references:{result:'ticket',rows:rows.map(r=>'row-'+r[0]),routeHints:['SUBMIT']},
     origin:{database:'postgres',schema:'public',table:'orders',columns:[{writable:true}]}}]});
   }
   if(denial==='PAGE')return reply({elapsedMillis:1,results:[{columns:['id'],rows:Array.from({length:53},(_,i)=>[String(i+1)]),
    truncatedCells:[{row:50,column:0}],truncated:true}]});
   return reply({elapsedMillis:1,results:[{columns:['id','note'],rows:[],origin:{denial,unsupportedColumn:'note (bytea)'}}]});
  }
  return fallback(path,options);
 };
 try{
  ui.w.eval(sqlWorkspaceScript);
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  byId('query-workspace-nav').click();await flush();
  byId('sql-input').value='SELECT * FROM "bdp_hub"."access_grant"';
  byId('sql-input').dispatchEvent(new ui.w.Event('input',{bubbles:true}));
  for(const [code,key] of Object.entries({UNVERIFIED_RESULT:'sqlGridOrigin',PROJECTION:'sqlGridProjection',
      INCOMPLETE_ROW:'sqlGridIncomplete',UNSUPPORTED_COLUMN:'sqlGridColumn',UNSUPPORTED_TABLE:'sqlGridStructure',
      PRIMARY_KEY:'sqlResultNoKey',UNSUPPORTED_SELECT:'sqlGridShape'})){
   denial=code;
   byId('sql-workspace-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true}));
   await flush();
   assert.ok(byId('sql-results').querySelector('[data-sql-i18n='+key+']'),code);
   assert.equal(byId('sql-results').textContent.includes('note (bytea)'),code==='UNSUPPORTED_COLUMN');
  }
  for(denial of ['CLIPPED','MISSING_REF']){
   byId('sql-workspace-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true}));
   await flush();
   assert.equal(byId('sql-results').querySelector('.sql-draft-toolbar'),null);
   assert.equal(byId('sql-results').querySelector('tbody td').textContent,'one');
  }
  denial='PAGE';
  byId('sql-workspace-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true}));
  await flush();
  const profile=byId('sql-results').querySelector('.sql-result-profile');
  profile.open=true;
  profile.dispatchEvent(new ui.w.Event('toggle'));
  assert.deepEqual([...profile.querySelectorAll('strong')].map(el=>el.textContent),['53','0','0','52','2','1']);
  const [back,next]=byId('sql-results').querySelectorAll('[data-result-pager] button');
  assert.equal(back.disabled,true);
  assert.equal(byId('sql-results').querySelectorAll('tbody tr').length,50);
  next.click();await flush();
  assert.equal(next.disabled,true);
  assert.equal(byId('sql-results').querySelectorAll('tbody tr').length,3);
  assert.match(byId('sql-results').querySelector('tbody td button').textContent,/51/);
  back.click();await flush();
  assert.equal(byId('sql-results').querySelector('tbody td').textContent,'1');
  assert.equal(byId('sql-input').value,'SELECT * FROM "bdp_hub"."access_grant"');
  let dialog;
  ui.w.RivomeshDraftDialog=(result,options)=>{dialog={result,options};return {open:false};};
  byId('sql-database').value='';
  for(denial of ['EMPTY','EDIT']){
   byId('sql-workspace-form').dispatchEvent(new ui.w.Event('submit',{bubbles:true}));
   await flush();
   const access=byId('sql-results').querySelector('[data-grid-access]');
   assert.match(access.textContent,/提交审批/);
   assert.match(byId('sql-results').textContent,/public\.orders.*同步管理表可能影响断点/);
   assert.doesNotMatch(access.textContent,/直接执行/);
   if(denial==='EMPTY'){
    byId('sql-results').querySelector('.sql-draft-toolbar button').click();await flush();
    assert.equal(dialog.options.initialAction,'INSERT');
    await dialog.options.preview({result:'ticket',changes:[]});
    assert.equal(previewDatabase,'postgres');
   }else{
    byId('sql-results').querySelector('[data-result-pager] button:last-child').click();await flush();
    byId('sql-results').querySelector('tbody td').dispatchEvent(new ui.w.Event('dblclick'));await flush();
    assert.equal(dialog.result.references.rows[dialog.options.row],'row-51');
   }
  }
 }finally{ui.w.close();}
});

test('EMQX directory uses the granted source, translates metrics and keeps filters inert',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 const reply=data=>({ok:true,status:200,json:async()=>data});
 const sections=[
  ['NODES','NODE',{version:'5.8.8'},'版本'],
  ['METRICS','METRICS',{'messages.received':'12'},'接收消息'],
  ['CLIENTS','CLIENT',{subscriptions_cnt:'51'},'订阅数'],
  ['SUBSCRIPTIONS','SUBSCRIPTION',{clientid:'probe',qos:'1'},'客户端标识'],
  ['ROUTES','ROUTE',{node:'node1'},'节点']
 ];
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),managedNavigation:true,connectionQueryAvailable:true,
    permissions:['WORKSPACE_READ'],taskScope:[]}):response;
  }
  if(path.startsWith('/api/query-connections'))return reply({connections:[
   {id:'broker',name:'Broker',product:'EMQX',revision:'c1',nativeRead:{version:'a2',messageDirectory:true}}
  ]});
  if(path.endsWith('/query/native')){
   const {resource,revision,accessVersion}=JSON.parse(options.body);
   assert.equal(path,'/api/connections/broker/query/native');
   assert.equal(revision,'c1');assert.equal(accessVersion,'a2');
   const section=sections.find(([key])=>key===resource.kind);
   const items=resource.kind==='ROOT'?sections.map(([kind])=>({kind,name:kind.toLowerCase(),expandable:true,fields:{}})):
    [{kind:section[1],name:'<script>filter</script>',expandable:false,fields:section[2]}];
   return reply({observedAt:new Date().toISOString(),items});
  }
  return fallback(path,options);
 };
 try{
  ui.w.eval(sqlWorkspaceScript);await login(ui);await flush();
  assert.equal(el('sql-workspace-form').hidden,true);
  const tree=el('sql-object-tree');
  for(const [kind,,,label] of sections){
   const branch=tree.querySelector('[data-sql-name="'+kind.toLowerCase()+'"]');
   branch.open=true;await flush();
   assert.ok(branch.textContent.includes(label),branch.textContent);
   assert.doesNotMatch(branch.textContent,/metric_|directory_/);
  }
  assert.equal(tree.querySelector('script'),null);
 }finally{ui.w.close();}
});

for(const [subject,partition,pulsar=false] of [[false,false],[true,false],[false,true],[false,true,true]])
test((pulsar?'Pulsar ':partition?'Kafka ':subject?'JetStream ':'Redis ')+'stream publication previews the exact fields and requires confirmation before submit',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,requests=[];
 const reply=data=>({ok:true,status:200,json:async()=>data});
 const entry={id:'events',name:'Orders',product:pulsar?'PULSAR':partition?'KAFKA':subject?'NATS_JETSTREAM':'REDIS_STREAMS',revision:'v1'};
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),managedNavigation:true,connectionQueryAvailable:true,workspaceWritesAvailable:true,
    permissions:['WORKSPACE_READ','WORKSPACE_WRITE_SUBMIT'],taskScope:[]}):response;
  }
  if(path.startsWith('/api/workspace-write-connections'))return reply({connections:[{...entry,scalarChanges:true}]});
  if(path.startsWith('/api/query-connections'))return reply({connections:[{...entry,nativeRead:{
   version:'g1',nativeData:true,streamCatalog:!partition,groupProgress:!pulsar,publishPreview:true,publishSubject:subject,publishPartition:partition,offsetPreview:partition&&!pulsar,
   messageCursor:{topic:'orders',position:'0-0',partition:0,limit:10}}}]});
  if(path.endsWith('/query/native'))return reply({items:[],observedAt:new Date().toISOString()});
  if(path.endsWith('/replacement-preview')){
   requests.push(JSON.parse(options.body));return reply({id:'plan',preview:partition?'PRODUCE partition 1':subject?'PUB orders':'XADD',paths:['SUBMIT']});
  }
  if(path.endsWith('/write-scalar')){
   requests.push(JSON.parse(options.body));return reply({state:'PROPOSED'});
  }
  return fallback(path,options);
 };
 try{
  ui.w.eval(sqlWorkspaceScript);await login(ui);await flush();
  if(pulsar)assert.equal(ui.d.querySelector('[data-offset-preview]'),null);
  if(partition&&!pulsar){
   const offsets=ui.d.querySelector('[data-offset-preview]');
   assert.ok(offsets);
   const [topic,group,part,old,next]=offsets.querySelectorAll('input');
   topic.value='orders';group.value='reporting';part.value='3';
   old.value='9007199254740993';next.value='9007199254740992';
   offsets.querySelector('button').click();await flush();
   assert.deepEqual(requests.pop(),{revision:'v1',accessVersion:'g1',offsetChange:true,resource:'orders',
     original:'reporting:3:9007199254740993',replacement:'9007199254740992'});
   assert.match(offsets.textContent,/重复消费|duplicate processing/);
   next.dispatchEvent(new ui.w.Event('input'));
   assert.equal(offsets.querySelector('[data-scalar-action=SUBMIT]'),null);
  }
  const panel=ui.d.querySelector('[data-publish-preview]');
  assert.ok(panel);
  panel.open=true;
  const [stream,field]=panel.querySelectorAll('input'),body=panel.querySelector('textarea');
  assert.equal(field.value,partition?'0':subject?'':'message');
  stream.value=pulsar?'persistent://public/default/orders':'orders';field.value=partition?'1':subject?'orders':'note';body.value='测试消息';
  panel.querySelector('button').click();await flush();
  assert.equal(requests[0].publish,true);
  assert.equal(requests[0].resource,stream.value);
  assert.equal(requests[0].original,field.value);
  assert.match(panel.textContent,/测试消息/);
  assert.equal(panel.querySelector('[data-scalar-action=DIRECT]'),null);
  panel.querySelector('[data-scalar-action=SUBMIT]').click();
  assert.equal(requests.length,1);
  body.dispatchEvent(new ui.w.Event('input'));
  assert.equal(panel.querySelector('[data-confirm-scalar=SUBMIT]'),null);
  panel.querySelector('button').click();await flush();
  panel.querySelector('[data-scalar-action=SUBMIT]').click();
  panel.querySelector('[data-confirm-scalar=SUBMIT]').click();await flush();
  assert.deepEqual(requests.at(-1),{operation:'SUBMIT',id:'plan'});
 }finally{ui.w.close();}
});

for(const product of ['ELASTICSEARCH','OPENSEARCH']) test(product+' workspace loads indexes and browses through the scoped reader',async()=>{
 const ui=setup([],'MEMBER'),fallback=ui.w.fetch,el=id=>ui.d.getElementById(id);
 const reply=data=>({ok:true,status:200,json:async()=>data});
 const reads=[];
 ui.w.fetch=async(path,options={})=>{
  if(path==='/api/session'){
   const response=await fallback(path,options);
   return response.ok?reply({...await response.json(),managedNavigation:true,connectionQueryAvailable:true,
    permissions:product==='ELASTICSEARCH'?['WORKSPACE_READ','WORKSPACE_WRITE_DIRECT']:['WORKSPACE_READ'],taskScope:[]}):response;
  }
  if(path.startsWith('/api/query-connections'))return reply({connections:[
   {id:'search',name:'Search',product,revision:'c2',nativeRead:{version:'a1',nativeSql:true,nativeData:true,replacementPreview:product==='ELASTICSEARCH'}}]});
  if(path.endsWith('/connections/search/query/replacement-preview')){
   reads.push(JSON.parse(options.body));return reply({preview:'CREATE document',paths:['DIRECT']});
  }
  if(path.endsWith('/connections/search/query/native')){
   reads.push(JSON.parse(options.body));
   const q=JSON.parse(reads.at(-1).query);
   if(q.operation==='aggregate')return reply({elapsedMillis:2,results:[{columns:['key','doc_count'],rows:[['active','4']]}]});
   if(q.operation==='stats')return reply({elapsedMillis:2,results:[{columns:['metric','value'],rows:[['primaries/docs/count','12']]}]});
   if(q.operation==='search'&&q.size)return reply({elapsedMillis:2,results:[{columns:['_id','_source'],rows:Array.from({length:20},(_,i)=>[String(i),'{"user":{"id":9007199254740993,"score":1.20}}']),truncated:true}]});
   return reply({elapsedMillis:2,results:[{columns:['index'],rows:[[q.after?'users':'orders']],truncated:q.operation==='indices'&&!q.after}]});
  }
  return fallback(path,options);
 };
 try{
  ui.w.eval(await readFile(new URL('workspace-search.js',root),'utf8'));
  ui.w.eval(sqlWorkspaceScript);await login(ui);await flush();
  assert.deepEqual(reads.shift(),{revision:'c2',accessVersion:'a1',query:'{"operation":"indices"}'});
  assert.ok(el('sql-database').parentElement.hidden);
  ui.d.querySelector('.search-index-row + button').click();await flush();
  assert.deepEqual(JSON.parse(reads.shift().query),{operation:'indices',after:'orders'});
  assert.equal(ui.d.querySelectorAll('.search-index-row').length,2);
  const editor=ui.d.querySelector('.search-change');
  assert.equal(Boolean(editor),product==='ELASTICSEARCH');
  if(editor){
   editor.open=true;
   const resource=editor.querySelector('input');
   resource.value='orders/123';
   resource.dispatchEvent(new ui.w.Event('input'));
   editor.querySelectorAll('textarea')[1].value='{"name":"new"}';
   editor.querySelector('button:not([hidden])').click();await flush();
   assert.deepEqual(reads.shift(),{revision:'c2',accessVersion:'a1',resource:'orders/123',original:'',replacement:'{"name":"new"}'});
   assert.match(editor.textContent,/CREATE document/);
  }
  ui.d.querySelector('.search-index-row button:nth-child(2)').click();await flush();
  assert.deepEqual(JSON.parse(reads.shift().query),{operation:'stats',index:'orders'});
  assert.doesNotMatch(el('sql-execution-mode').textContent,/dataWorkspace_|searchHelp/);
  ui.d.querySelector('.search-index-row button').click();await flush();
  assert.deepEqual(JSON.parse(reads.shift().query),{operation:'search',index:'orders'});
  const fields=ui.d.querySelectorAll('.search-filters input');
  fields[0].value='status.keyword';fields[1].value='active';fields[2].value='created';
  ui.d.querySelector('.search-tools button').click();await flush();
  assert.deepEqual(JSON.parse(reads.shift().query),{operation:'search',index:'orders',size:20,
   term:{'status.keyword':'active'},sort:{created:'desc'}});
  fields[1].value='unapplied';
  ui.d.querySelectorAll('.search-tools button')[3].click();await flush();
  assert.deepEqual(JSON.parse(reads.shift().query),{operation:'search',index:'orders',size:20,
   term:{'status.keyword':'active'},sort:{created:'desc'},from:20});
  const picks=ui.d.querySelectorAll('.search-field-list input');
  assert.equal(picks.length,2);
  picks[0].click();picks[1].click();
  const projection=ui.d.querySelector('.search-columns').parentElement.lastElementChild;
  assert.match(projection.textContent,/user.id/);
  assert.match(projection.textContent,/9007199254740993/);
  assert.match(projection.textContent,/1\.20/);
  ui.d.querySelectorAll('.search-tools button')[5].click();
  assert.match(el('sql-input').value,/^GET \/orders\/_search/);
  el('sql-execute').click();await flush();
  assert.deepEqual(JSON.parse(reads.shift().query),{operation:'search',index:'orders',size:20,
   term:{'status.keyword':'unapplied'},sort:{created:'desc'}});
  const summary=ui.d.querySelector('.search-analysis');
  summary.open=true;
  summary.querySelector('input').value='category.keyword';
  summary.querySelector('button').click();await flush();
  assert.deepEqual(JSON.parse(reads.shift().query),{operation:'aggregate',index:'orders',kind:'terms',
   field:'category.keyword',term:{'status.keyword':'unapplied'}});
  assert.equal(el('sql-results').querySelector('meter').value,4);
  const monitor=ui.d.querySelector('.search-monitor');
  Object.defineProperty(ui.d,'hidden',{value:false,configurable:true});
  monitor.open=true;
  monitor.querySelector('button').click();await flush();
  assert.deepEqual(JSON.parse(reads.shift().query),{operation:'stats',index:'orders'});
  assert.equal(monitor.querySelector('meter').value,12);
  el('sql-input').value='POST /orders/_search\n{"query":{"script":{}}}';
  el('sql-execute').click();await flush();assert.equal(reads.length,0);


 }finally{ui.dom.window.close();}
});

test('search DSL accepts a bounded filter subset and preserves exact numeric display',async()=>{
 const dom=new JSDOM('<body></body>',{runScripts:'outside-only'});
 try{
  const w=dom.window;
  for(const name of ['workspace-search.js','workspace-json.js'])
   w.eval(await readFile(new URL(name,root),'utf8'));
  const view=w.RivomeshSearchView({});
  const request=view.scopeQuery('POST /orders/_search\n{"query":{"bool":{"filter":[{"term":{"status":"ok"}},{"range":{"created":{"gte":1000}}}]}},"sort":[{"created":"asc"}]}');
  assert.deepEqual(JSON.parse(request),{operation:'search',index:'orders',sort:{created:'asc'},term:{status:'ok'},range:{created:{gte:1000}}});
  for(const invalid of ['GET /_cluster/settings','GET /*/_search','GET /a/_search\n{"script_fields":{}}',
    'GET /a/_search\n{"query":{"term":{"id":9007199254740993}}}','GET /a/_search\n{"query":{"bool":{"must":[]}}}'])
   assert.equal(view.scopeQuery(invalid),null);
  const script='GET /orders/_search\n{"qu';
  const range=view.completionRange(script,script.length);
  assert.ok(view.completionChoices(range).some(item=>item.label==='query'));
  const tree=w.RivomeshTreeView({columns:['_source'],rows:[['{"id":9007199254740993,"price":1.20}']]},'');
  for(let i=0;i<2;i++){
   const detail=tree.querySelector('details:not([open])');
   detail.open=true;detail.ontoggle();
  }
  assert.match(tree.textContent,/9007199254740993/);
  assert.match(tree.textContent,/1\.20/);
 }finally{dom.window.close();}
});

test('capture selector only offers installed routes and clears a previous product selection',async()=>{
 const routes=['TRANSACTION_LOG','TRANSACTIONAL_OUTBOX','TRIGGER'].map(routeId=>({
  routeId,mechanism:routeId,verification:'PARTIALLY_VERIFIED',handoff:'ONLINE',
  requirements:['PRIMARY_KEY'],operations:['INSERT','UPDATE','DELETE'],capabilities:['INCREMENTAL']
 }));
 const capabilities=additionalSources.map(item=>item.id==='MYSQL'&&item.role==='SOURCE'
  ?{...item,replicationProfiles:routes,selectableCaptureRoutes:routes.slice(0,2).map(r=>r.routeId)}:item);
 const ui=wizardCatalogue([],[],()=>({items:[]}),capabilities);
 try{
  await login(ui);ui.root('new-task').click();await flush();
  const f=ui.root('create-form').elements;
  ui.change(f.sourceType,'MYSQL');
  assert.deepEqual([...f.captureRouteId.options].map(o=>o.value),['','TRANSACTION_LOG','TRANSACTIONAL_OUTBOX']);
  ui.change(f.captureRouteId,'TRANSACTION_LOG');
  assert.match(ui.root('capture-route-hint').textContent,/INSERT/);
  f.syncMode.value='SNAPSHOT_AND_INCREMENTAL';
  assert.equal(ui.w.testConfigFromForm().source.captureRouteId,'TRANSACTION_LOG');
  f.syncMode.value='SNAPSHOT_ONLY';
  assert.equal(ui.w.testConfigFromForm().source.captureRouteId,undefined);
  f.syncMode.value='SNAPSHOT_AND_INCREMENTAL';
  assert.equal(ui.w.testConfigFromForm().source.captureRouteId,'TRANSACTION_LOG');
  ui.root('language').click();
  assert.equal(f.captureRouteId.value,'TRANSACTION_LOG');
  ui.change(f.sourceType,'POSTGRESQL');
  assert.equal(f.captureRouteId.disabled,true);
  ui.change(f.sourceType,'MYSQL');
  assert.equal(f.captureRouteId.value,'');
 }finally{ui.w.close();}
});

if(process.env.RIVOMESH_TEST_CATALOG) test('installed inventory pending routes',async()=>{
 const capabilities=JSON.parse(await readFile(process.env.RIVOMESH_TEST_CATALOG,'utf8'));
 const ui=setup([],'ADMIN',{capabilities});
 try {
  await login(ui);
  const byId=id=>ui.d.getElementById(id);
  byId('adapters-nav').click();
  const change=(id,value)=>{byId(id).value=value;byId(id).dispatchEvent(new ui.w.Event('change',{bubbles:true}));};
  const list=byId('adapter-list');
  for(const filter of ['BUILD_PENDING','BUILD_VERIFIED','VERIFIED','PARTIALLY_VERIFIED','UNVERIFIED']){
   change('adapter-status-filter',filter);
   for(const role of ['ALL','SINK','SOURCE']){
    change('adapter-role-filter',role);
    const expected=capabilities.filter(a=>{
     if(role!=='ALL'&&a.role!==role)return false;
     const scopes=a.replicationProfiles.map(r=>a.replicationReview.routes[r.routeId].buildScopes);
     const complete=scopes.every(group=>group.length&&group.every(s=>s.status==='VERIFIED'&&!s.missing.length));
     if(filter==='BUILD_VERIFIED')return complete;
     const past=Object.values(a.replicationReview.routes).map(info=>info.reports.filter(r=>r.level==='LIVE'&&r.report.startsWith('review-')).map(r=>r.artifactSha256));
     const historical=!scopes.flat().some(s=>s.missing.length)&&past[0]?.some(sha=>past.every(group=>group.includes(sha)));
     const grade=complete||historical?'VERIFIED':scopes.some(group=>group.length)?'PARTIALLY_VERIFIED':'UNVERIFIED';
     return filter==='BUILD_PENDING'?!complete:filter===grade;
    });
    // Several broker protocols share a product card. Check each connector and role.
    const actual=Array.from(list.querySelectorAll('.adapter-role'),s=>s.dataset.connectorId+':'+s.dataset.connectorRole);
    assert.deepEqual(actual.sort(),expected.map(a=>a.id+':'+a.role).sort(),filter+'/'+role);
   }
  }
 }finally{ui.w.close();}
});

test('visible GaussDB source activity is separate from isolated verification and sink grades',async()=>{
 const task={id:'observed',sourceType:'GAUSSDB',desired:'RUNNING',workerState:'RUNNING',captureLeaseState:'CLAIMED',
  statusAvailable:true,formatVersion:1,destinations:[{id:'one',product:'POSTGRESQL'}],status:{phase:'STREAMING',run_state:'RUNNING',table_count:9,
   completed_tables:9,covered_sequence:'2809',captured_sequence:'2809',pending_transactions:0,
   snapshot_rows:'119',snapshotAcknowledgments:{one:9},snapshotAcknowledgedRows:{one:'119'},
   subscriptions:[{id:'one',state:'RUNNING',syncMode:'SNAPSHOT_AND_INCREMENTAL',acknowledged:2809}]}};
 const capabilities=['SOURCE','SINK'].map(role=>{
  const source=role==='SOURCE',routeId=source?'LOGICAL_REPLICATION':'TARGET_APPLY';
  return {id:'GAUSSDB',role,status:'AVAILABLE',replicationReview:{buildStatus:source?'UNVERIFIED':'VERIFIED',
    routes:{[routeId]:{reports:[{level:'LIVE',artifactSha256:'a'.repeat(64),operations:['SNAPSHOT']}],buildScopes:source?[]:[{status:'VERIFIED',missing:[],checks:[]}]}}},
   replicationProfiles:[{routeId,mechanism:source?routeId:null,capabilities:['SNAPSHOT'],operations:[],requirements:[],verification:'EXPERIMENTAL'}]};
 });
 const incomplete=[{snapshotAcknowledgedRows:{one:'118'}},{hasSourceExclusions:true},
    {pending_transactions:1},{subscriptions:[]},{subscriptions:[...task.status.subscriptions,
     {...task.status.subscriptions[0],id:'two',acknowledged:2808}]}].map((delta,i)=>({...task,id:'incomplete'+i,status:{...task.status,...delta}}));
 incomplete.push({...task,id:'missingTarget',destinations:[...task.destinations,{id:'two',product:'MYSQL'}]});
 const ui=setup([task,...incomplete,{...task,id:'gap',status:{...task.status,hasOpenGaps:true}},
  {...task,id:'paused',workerState:'PAUSED'}],'ADMIN',{capabilities});
 try{
  await login(ui);
  ui.d.getElementById('adapters-nav').click();
  const source=ui.d.querySelector('[data-connector-role=SOURCE]');
  assert.match(source.textContent,/增量运行中 7 · 已完成全量 7 · 已有目标回执 7/);
  assert.match(source.textContent,/全量行数与所有目标回执一致，增量已追平 · 1 个任务/);
  assert.match(source.textContent,/待隔离验收/);
  assert.match(source.querySelector('.adapter-historical-evidence').textContent,/历史实测通过 · aaaaaaaa.*本版待复测/);
  assert.equal(ui.d.querySelector('[data-connector-role=SINK] .adapter-historical-evidence'),null);
  assert.equal(ui.d.querySelector('[data-connector-role=SINK] .adapter-runtime-evidence'),null);
  assert.doesNotMatch(source.textContent,/observed/);
  assert.match(ui.d.querySelector('.adapter-role-summary [data-role=SINK]').textContent,/已验证/);
  const filter=ui.d.getElementById('adapter-role-filter');
  filter.value='SINK';
  filter.dispatchEvent(new ui.w.Event('change'));
  assert.equal(ui.d.querySelector('[data-connector-role=SOURCE]'),null);
  assert.match(ui.d.querySelector('[data-connector-role=SINK]').textContent,/已验证/);
 }finally{ui.w.close();}
});

test('managed tenant catalog uses its own visible streaming tasks with no global task permission',async()=>{
 const ui=setup([],'ADMIN'),original=ui.w.fetch;
 const reply=data=>({ok:true,status:200,json:async()=>data});
 try{
  ui.w.fetch=async(path,options)=>{
   if(path==='/api/tenants/default/tasks')return reply({tenantId:'default',revision:'rev',tasks:[
    {id:'local',desired:'RUNNING',workerState:'RUNNING',sourceType:'GAUSSDB',destinations:[],statusAvailable:true,
     status:{phase:'STREAMING',run_state:'RUNNING',completed_tables:9,table_count:9,covered_sequence:'2809'}}]});
   if(path==='/api/tenants/default/capabilities')return reply([{id:'GAUSSDB',name:'GaussDB',role:'SOURCE',registered:true,status:'AVAILABLE'}]);
   const result=await original(path,options);
   if(path!=='/api/session'||!result.ok)return result;
   const entry={id:'default',name:'Default',revision:'rev',taskMenuAvailable:true};
   return reply({...await result.json(),permissions:[],tenantChoices:[entry],managedTenants:[entry]});
  };
  await login(ui);
  ui.d.getElementById('adapters-nav').click();
  await new Promise(resolve=>setTimeout(resolve,20));
  assert.match(ui.d.getElementById('adapter-list').textContent,/增量运行中 1 · 已完成全量 1 · 已有目标回执 1/);
 }finally{ui.w.close();}
});

test('catalog distinguishes historical coverage, missing routes and current test gaps',async()=>{
 const make=(id,hashes,live=false)=>{
  const routes={},profiles=[];
  hashes.forEach((hash,index)=>{
   const routeId='path'+index;
   profiles.push({routeId,capabilities:['SNAPSHOT'],operations:[],requirements:[],verification:'SIMULATED'});
   routes[routeId]={reports:hash?[{level:'LIVE',product:id,role:'SOURCE',routeId,artifactSha256:hash.repeat(64),
     operations:['REAL_INSTANCE','TASK','READBACK','RESTART','SNAPSHOT'],report:'review-'+hash.repeat(8)+'.md'}]:[],
    buildScopes:live?[{status:'PARTIALLY_VERIFIED',checks:[],missing:['READBACK']}]:[]};
  });
  return {id,role:'SOURCE',status:'AVAILABLE',replicationReview:{routes,buildStatus:live?'PARTIALLY_VERIFIED':'UNVERIFIED'},replicationProfiles:profiles};
 };
 const capabilities=[make('MYSQL',['a','a']),make('IBM_DB2',['a',null]),make('POLARDB',['a','b']),make('GAUSSDB',['a'],true)];
 const ui=setup([],'ADMIN',{capabilities});
 try{
  await login(ui);
  ui.d.getElementById('adapters-nav').click();
  const filter=ui.d.getElementById('adapter-status-filter');
  const select=value=>{
   filter.value=value;filter.dispatchEvent(new ui.w.Event('change'));
   return [...ui.d.querySelectorAll('#adapter-list .adapter-role')].map(el=>el.dataset.connectorId).sort();
  };
  assert.deepEqual(select('VERIFIED'),['MYSQL']);
  assert.equal(ui.d.querySelector('#adapter-list .adapter-role .badge').textContent,'已验证');
  assert.deepEqual(select('BUILD_VERIFIED'),[]);
  assert.deepEqual(select('BUILD_PENDING'),['GAUSSDB','IBM_DB2','MYSQL','POLARDB']);
  assert.deepEqual(select('PARTIALLY_VERIFIED'),['GAUSSDB']);
 }finally{ui.w.close();}
});

test('advanced dataset routing is opt-in and preserves the draft across target changes',async()=>{
 const ui=setup(),byId=id=>ui.d.getElementById(id);
 try{
  await login(ui);await openBoundWizard(ui);
  const form=byId('create-form'),f=form.elements;
  for(const [key,value] of Object.entries({jobId:'routes',clusterId:'source',sourceDatabase:'sales'}))f[key].value=value;
  byId('next-step').click();
  const choose=product=>{f.targetType.value=product;f.targetType.dispatchEvent(new ui.w.Event('change'));};
  choose('POSTGRESQL');
  f.targetSchema.value='ods';
  const root=byId('primary-table-routes'),panel=root.querySelector('[data-route-editor]');
  const input=key=>root.querySelector('[data-dataset-field='+key+']');
  assert.equal(panel.open,false);
  assert.equal(input('enabled').checked,false);
  assert.equal(input('id').disabled,true);
  input('enabled').click();
  input('id').value='orders';
  input('inputs').value='sales.orders_0\nsales.orders_1';
  input('type').value='HASH_MOD';input('type').dispatchEvent(new ui.w.Event('change',{bubbles:true}));
  input('fields').value='tenant,id';
  choose('SQLSERVER');choose('POSTGRESQL');
  f.targetSchema.value='ods';
  assert.equal(input('fields').value,'tenant,id');
  byId('next-step').click();
  assert.match(byId('plan-preview').textContent,/orders_1/);
  form.dispatchEvent(new ui.w.Event('submit',{bubbles:true,cancelable:true}));await flush();
  const call=ui.calls.find(c=>c.path==='/api/v1/tasks'&&c.method==='POST');
  assert.ok(call,byId('create-error').textContent);
  const config=JSON.parse(call.body).config;
  assert.deepEqual(config.sourceTables,{sales:['orders_0','orders_1']});
  assert.deepEqual(config.datasetRouting.dataset.rule.parameters,{fields:['tenant','id'],buckets:2});
  assert.deepEqual(config.datasetRouting.bindings.map(x=>x.location.object),['orders_0','orders_1']);
 }finally{ui.dom.window.close();}
});

async function datasetWizard(ui){
 const byId=id=>ui.d.getElementById(id);
 await login(ui);await openBoundWizard(ui);
 const f=byId('create-form').elements;
 for(const [key,value] of Object.entries({jobId:'route-ui',clusterId:'east',sourceDatabase:'sales'}))f[key].value=value;
 byId('next-step').click();
 f.targetType.value='POSTGRESQL';f.targetType.dispatchEvent(new ui.w.Event('change'));f.targetSchema.value='ods';
 const root=byId('primary-table-routes'),panel=root.querySelector('[data-route-editor]');
 const input=key=>root.querySelector('[data-dataset-field='+key+']');
 const set=(field,value)=>{
  if(typeof field==='string')field=input(field);
  field.value=value;field.dispatchEvent(new ui.w.Event(field.tagName==='SELECT'?'change':'input',{bubbles:true}));
 };
 input('enabled').click();set('id','orders');set('inputs','sales.orders_0\nsales.orders_1\nsales.other');
 return {byId,panel,input,set,config:()=>ui.w.testConfigFromForm().datasetRouting};
}
test('dataset visual routing filters concrete tables, pins additional sources and previews names',async()=>{
 const ui=setup();try{
  const {byId,panel,input,set,config}=await datasetWizard(ui);
  const action=i=>panel.querySelectorAll('.ds-actions button')[i].click();
  set('pattern','other');action(1);assert.equal(config().dataset.inputs.length,2);
  set('pattern','orders_?');action(1);assert.throws(config);
  action(0);assert.equal(config().dataset.inputs.length,2);
  set('type','MODULO');set('fields','tenant');set('template','ods_{dataset}_{1}');
  assert.match(panel.querySelector('.ds-flow').textContent,/ods_orders_1/);
  set('template','same');assert.throws(config);set('template','{dataset}_{path}');
  const extra=panel.querySelector('.ds-members input');
  assert.ok(extra);extra.click();
  assert.equal(config().dataset.inputs.length,4);
  assert.equal(config().dataset.inputs[2].sourceId,extra.value);
  byId('next-step').click();
  const plan=JSON.parse(byId('plan-preview').textContent);
  const task=plan.config||plan;
  assert.equal(task.connectionBindings['datasetSource_'+extra.value].id,extra.value);
  assert.equal(task.connectionBindings['datasetSource_'+extra.value].role,'SOURCE');
  input('enabled').click();assert.equal(config(),undefined);
 }finally{ui.dom.window.close();}
});
test('dataset visual routing builds ranges, lists, calendar windows and composed paths',async()=>{
 const ui=setup();try{
  const {panel,set,config,input}=await datasetWizard(ui);
  const fields=()=>[...panel.querySelectorAll('.ds-rules input,.ds-rules select,.ds-rules textarea')];
  set('type','RANGE');let row=fields();set(row[0],'tenant');set(row[1],'east');set(row[2],'0');set(row[4],'100');set(row.at(-1),'rest');
  const interval=config().dataset.rule.parameters.intervals[0];
  assert.equal(interval.lower.inclusive,true);assert.equal(interval.upper.inclusive,false);
  assert.equal(config().bindings[1].location.object,'orders_rest');
  set('type','LIST');row=fields();set(row[0],'region');set(row[1],'a');set(row[2],'HK\nTW');
  assert.equal(config().dataset.rule.parameters.groups[0].values.length,2);
  set('type','TIME_WINDOW');row=fields();set(row[0],'created');set(row[4],'2026-02-02');
  assert.equal(config().bindings[0].location.object,'orders_2026_02');
  set(row[2],'Pacific/Kiritimati');set(row[3],'TIMESTAMP');set(row[4],'2026-02-28');
  assert.equal(config().bindings[0].location.object,'orders_2026_02');
  input('advanced').click();assert.equal(input('parameters').disabled,false);
  assert.equal(JSON.parse(input('parameters').value).zone,'Pacific/Kiritimati');
  input('advanced').click();assert.equal(input('parameters').disabled,true);
  set('type','PIPELINE');
  const steps=()=>[...panel.querySelectorAll('.ds-rules>.ds-items>.ds-row')];
  set(steps()[0].querySelector('select'),'TIME_WINDOW');
  set(steps()[0].querySelector('input[type=text]'),'created');
  set(steps()[0].querySelector('input[type=date]'),'2026-02-02');
  set(steps()[1].querySelector('input[type=text]'),'tenant');
  assert.equal(config().bindings[1].location.object,'orders_2026_02_1');
  set('type','FIRST_MATCH');
  for(const [i,step] of steps().entries()){
   const a=step.querySelectorAll('input[type=text],textarea');set(a[0],'region');set(a[1],'part'+i);set(a[2],String(i));
  }
  assert.equal(config().dataset.rule.parameters.branches[1].priority,2);
  set(steps()[1].querySelector('input[type=number]'),'1');assert.throws(config);
  set('type','RANGE');assert.equal(config().bindings.length,2);
 }finally{ui.dom.window.close();}
});

test('dataset routing browses the saved source and freezes just matched base tables',async()=>{
 const ui=wizardCatalogue([
  {id:'fixture-pg-sink',name:'Warehouse',product:'POSTGRESQL',endpoint:'jdbc:postgresql://pg:5432/wh',revision:'pg-pin',roles:{SINK:{}}},
  {id:'orders',name:'Orders',product:'MYSQL',endpoint:'jdbc:mysql://mysql:3306',revision:'mysql-pinned',roles:{SOURCE:{}}}],
 [{id:'MYSQL',connectionExplorer:'LOCAL_JDBC'}],request=>request.catalog
  ?{kind:'TABLE',items:[{name:'orders_1',type:'BASE TABLE'},{name:'audit',type:'BASE TABLE'},{name:'orders_v',type:'VIEW'}]}
  :{kind:'CATALOG',items:[{name:'sales'}]});
 try{
  await login(ui);ui.root('new-task').click();await flush();
  const f=ui.root('create-form').elements;
  ui.change(ui.root('wizard-source-connections').querySelector('select'),'orders');
  f.jobId.value='dataset-browse';f.clusterId.value='source';f.sourceDatabase.value='sales';
  ui.root('next-step').click();ui.change(f.targetType,'POSTGRESQL');f.targetSchema.value='sales_copy';
  const routing=ui.root('primary-table-routes');routing.open=true;
  const panel=routing.querySelector('[data-route-editor]');panel.open=true;
  panel.querySelector('[data-dataset-field=enabled]').click();
  const browse=panel.querySelector('.ds-section button');
  assert.equal(browse.hidden,false);browse.click();await flush();
  const dialog=ui.d.querySelector('.failure-review-dialog[open]');
  await ui.navigate(dialog,'sales');
  assert.equal(ui.choice(dialog,'orders_v'),undefined);
  const filter=dialog.querySelector('.catalog-filter input');
  filter.value='orders_?';filter.dispatchEvent(new ui.w.Event('input'));
  dialog.querySelector('.catalog-filter button').click();
  assert.equal(ui.choice(dialog,'orders_1').checked,true);
  assert.equal(ui.choice(dialog,'audit').checked,false);
  await ui.navigate(dialog,'应用勾选');
  assert.equal(panel.querySelector('[data-dataset-field=inputs]').value,'sales.orders_1');
 }finally{ui.dom.window.close();}
});
