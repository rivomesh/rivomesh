import assert from 'node:assert/strict';
import {mkdtemp,readFile,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {launchChrome} from './chromium.mjs';

const profile=await mkdtemp(join(tmpdir(),'fidelity-'));
const code=name=>readFile(new URL('../../runtime/src/main/resources/console/'+name+'.js',import.meta.url),'utf8');
const sql=await code('sql-workspace');
function section(start,end){
 const a=sql.indexOf(start),b=sql.indexOf(end,a);
 assert.ok(a>=0&&b>a);
 return sql.slice(a,b);
}
const baseline=JSON.parse(await readFile(new URL('../../docs/sdd/022-connector-fidelity/baseline.json',import.meta.url)));
const messaging=baseline.pairs.filter(p=>['FD-18','FD-19'].includes(p.owner));
assert.equal(messaging.length,11);
const app=await code('app');
const projection=app.slice(app.indexOf('function renderFidelity('),app.indexOf('function renderMappingPreview('));
let browser;
try {
 browser=await launchChrome(process.argv[2],profile);
 await browser.evaluate(sql);
 for(const script of ['workspace-document','workspace-search','workspace-drafts','workspace-json'])
  await browser.evaluate(await code(script));
 const checks=await browser.evaluate(`(async()=>{
 const check=(ok,name)=>{if(!ok)throw Error(name);};
 const node=(tag,value)=>{const el=document.createElement(tag);el.textContent=value??'';return el;};
 const action=(title,handler)=>{const b=node('button',title);b.onclick=handler;return b;};
 const t=key=>key,label=node,text=node;
 ${projection}
 let lang;
 for(const locale of ['zh','en']){
  lang=locale;
  const tables=['warehouse','archive'].map((target,i)=>({target,conversionPlanSha256:String(i).repeat(64),
   columns:[{source:'id',sourceType:'bigint',target:'id',targetType:'numeric'}]}));
  const risk={check:{fieldPath:'t/id',stage:'DECODE',dimension:'TYPE'},
   result:{grade:'UNKNOWN',reason:'FIDELITY_MISSING_CLAIM',remedy:'PROVIDE_STAGE_EVIDENCE'}};
  const fidelity={policy:'AUTO',digest:'a'.repeat(64),admitted:false,
   targets:{warehouse:{policy:'STRICT_NATIVE',risks:[risk]},archive:{policy:'LOSSLESS',risks:[]}}};
  const panel=renderProjection({projectionPreview:{tables,fidelity}});
  for(const part of [fidelity.digest,...tables.flatMap(x=>[x.target,x.conversionPlanSha256]),
   risk.check.fieldPath,risk.result.reason,lang==='zh'?'核对该阶段':'Check stage support',
   lang==='zh'?'保真检查未通过':'Resolve fidelity differences'])
   check(panel.textContent.includes(part),'projection '+part);
  const old=renderProjection({projectionPreview:{tables,fidelity:{policy:'LEGACY',reason:'FIDELITY_INSPECTION_REQUIRED'}}});
  check(old.textContent.includes(lang==='zh'?'沿用原映射':'Existing mapping'),'legacy');
 }
 const number='9007199254740993';
 const raw='{"version":{"$numberLong":"9007199254740993"},"n":9007199254740993,"price":1.230000}';
 for(const mongo of [true,false]){
  const panel=node('details');
  panel.append(node('summary'),node('p'));document.body.append(panel);
  const field=(name,tag='input')=>{
   const wrap=node('label'),input=node(tag);wrap.append(node('span',name),input);panel.append(wrap);return input;
  };
  const resource=field('key'),original=field('old','textarea'),replacement=field('new','textarea');
  const data={rows:[mongo?[raw]:['orders','x','123','','',raw]]};
  const view=(mongo?RivomeshDocumentView:RivomeshSearchView)({node,action,t,readNative:async()=>data});
  view.configureReplacement({panel,resource,original,replacement,field});
  const op=panel.querySelector('select');op.value='searchReplace';op.onchange();
  resource.value='orders/123';
  const load=panel.querySelector('button');
  await load.onclick();
  check(original.value===raw&&replacement.value.includes(number)&&replacement.value.includes('1.230000'),'document precision');
  if(mongo)check(replacement.value.includes('9007199254740994'),'version');
  for(const key of ['truncatedCells','redactedColumns','truncated']){
   data[key]=key==='truncated'?true:[0];await load.onclick();
   check(!original.value&&!replacement.value,'unsafe replacement '+key);
   delete data[key];
  }
 }
 const result={references:{result:'r',rows:['id']},origin:{columns:[{ordinal:0,jdbcType:-5,writable:true}]},
  columns:['bigint'],redactedColumns:[],rows:[['1']]};
 const draft=RivomeshWorkspaceDraft(result);
 draft.set('id',0,number);
 check(draft.snapshot().changes[0].fields[0].value===number,'bigint');
 let refused=false;try{draft.set('id',0,Number(number));}catch{refused=true;}
 check(refused,'rounded input');
 check(!RivomeshJsonView({...result,redactedColumns:[0],rows:[[number]]},'hidden').textContent.includes(number),'redaction');
 ${section('const downloads=new Set()', 'const nativeEditors=new Map()')}
 let blob;URL.createObjectURL=b=>{blob=b;return 'blob:test';};HTMLAnchorElement.prototype.click=()=>{};
 exportCsv(['n'],[[number]]);check((await blob.text()).includes("'"+number),'csv');
 const controls={tree:node('div')},current=()=>true,filterTree=()=>{},bridge={requestId:()=>1};
 const route=x=>x,selectedProduct=()=>({}),selected={revision:7},publishHost={hidden:true};
 const inspectorGrant=null;
 let calls=[],page;
 const api=async(path,options)=>{calls.push([path,JSON.parse(options.body)]);return page;};
 ${section('const progressSamples=new WeakMap()', 'async function refreshCatalog()')}
 check(directoryFailure({status:403})==='metric_FORBIDDEN'&&directoryFailure({name:'TimeoutError'})==='metric_TIMEOUT','errors');
 const fixtures=${JSON.stringify(messaging.map(p=>p.source))};
 for(const name of fixtures){
  const kind=({PULSAR:'TENANT',RABBITMQ_QUEUE:'QUEUE',RABBITMQ_STREAM:'STREAM',REDIS_STREAMS:'STREAM',
   NATS_JETSTREAM:'STREAM',IBM_MQ:'QUEUE',ACTIVEMQ_CLASSIC:'QUEUE',ACTIVEMQ_ARTEMIS:'QUEUE',EMQX:'NODES'})[name]||'TOPIC';
  page={observedAt:new Date().toISOString(),items:[{name,kind,expandable:true,fields:{
   endOffset:'0',storageBytes:'0',statistics:'FORBIDDEN',committedOffset:'TIMEOUT',offsetLag:'UNAVAILABLE'}}]};
  const root=node('div');controls.tree.append(root);
  await browseDirectory(root,1);
  const value=root.textContent;
  check(value.includes(name)&&value.includes('0 B')&&value.includes('metric_FORBIDDEN')&&value.includes('metric_TIMEOUT')&&value.includes('metric_UNAVAILABLE'),name+' metrics '+value);
  page={observedAt:new Date().toISOString(),items:[]};
  root.querySelector('details').open=true;
  await new Promise(resolve=>setTimeout(resolve,10));
  check(calls.at(-1)[1].resource.name===name,name+' lookup');
 }
 check(calls.length===22&&calls.every(([path,body])=>path==='messages'&&body.revision===7),'directory only');
 return fixtures.length;
 })()`);
 assert.equal(checks,11);
 console.log('PASS document, search, grid, CSV and 11 directory fixtures',browser.version);
} finally {
 await browser?.closeGracefully();
 await rm(profile,{recursive:true,force:true});
}
