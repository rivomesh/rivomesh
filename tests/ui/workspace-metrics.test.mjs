import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {test} from 'node:test';
import {JSDOM} from 'jsdom';

const consoleRoot = new URL('../../runtime/src/main/resources/console/', import.meta.url);
const script = await readFile(new URL('workspace-metrics.js', consoleRoot), 'utf8');
const chart = await readFile(new URL('connection-metrics.js', consoleRoot), 'utf8');
const date = '2026-11-27T10:15:00Z';
const settle = () => new Promise(setImmediate);

test('runtime metrics expose role choices, lifecycle counts and stale or missing samples', async () => {
 const dom = new JSDOM('', {url:'http://localhost/',runScripts:'outside-only'});
 const {window} = dom, {document} = window, requests = [], messages = {};
 const t = key => messages[key] || key;
 window.HTMLDialogElement.prototype.showModal = function(){this.open=true;};
 window.HTMLDialogElement.prototype.close = function(){this.open=false;};
 window.RivomeshConfiguration = {
  text:(tag,value='',className='')=>Object.assign(document.createElement(tag),{textContent:value,className}),
  t,register:(_zh,en)=>Object.assign(messages,en),
  showManagedDialog:dialog=>dialog.showModal(),
  layoutDialog:(dialog,title,exit,children)=>dialog.append(title,exit,...children),
  resourceApi:async path=>{
   requests.push(path);
   const metric = new URL(path,'http://localhost').searchParams.get('metric');
   if(metric==='worker_lifecycle')return {
    kind:'LIFECYCLE',role:'WORKER',nodeId:'node-a',coverage:'NODE_LOCAL',moreEvents:true,
    totals:{START_ATTEMPT:14,START_FAILED:2,READY:11,EXITED:9,RESTARTED:3},
    events:[{event:'EXITED',observedAt:date,taskId:'orders',exitCode:23}]
   };
   const stale = metric==='controller_threads';
   return {kind:'GAUGE',sampleState:stale?'STALE':'MISSING',...(stale?{lastSampleAt:date}:{}),buckets:[]};
  }
 };
 window.eval(chart);
 window.eval(script);
 const button = window.RivomeshWorkspaceMetrics.button('/nodes/node-a/metrics',{},'node-a','node');
 document.body.append(button);
 try{
  button.click();await settle();
  const dialog = document.querySelector('dialog');
  const selector = dialog.querySelector('select');
  const choose = async metric => {
   selector.value=metric;selector.dispatchEvent(new window.Event('change'));await settle();
  };
  await choose('worker_lifecycle');
  assert.equal(requests.at(-1),'/nodes/node-a/metrics?metric=worker_lifecycle&days=7');
  assert.deepEqual([...dialog.querySelectorAll('dd')].map(item=>item.textContent),['14','2','11','9','3']);
  assert.match(dialog.querySelector('tbody').textContent,/Exitsorders23/);
  assert.match(dialog.textContent,/50 most recent events/);
  await choose('controller_threads');
  assert.match(dialog.textContent,/Last sample/);
  assert.match(dialog.textContent,/No sample in the last 3 minutes/);
  await choose('agent_heap_used_bytes');
  assert.match(dialog.textContent,/No samples in this time range/);
 }finally{dom.window.close();}
});
