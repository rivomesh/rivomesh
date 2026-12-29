import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {createServer} from 'node:net';
import {mkdtemp, writeFile, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {launchChrome, waitFor} from './chromium.mjs';

const [chrome, jar] = process.argv.slice(2);
const socket = createServer().listen(0, '127.0.0.1');
await once(socket, 'listening');
const {port} = socket.address();
socket.close();
const root = await mkdtemp(join(tmpdir(), 'workspace-cold-'));
const url = 'http://127.0.0.1:' + port;
const token = crypto.randomUUID();
const config = join(root, 'platform.json');
let browser, child;
try {
  await writeFile(config, JSON.stringify({bind:'127.0.0.1', port, authToken:token,
    dataDirectory:join(root,'data'), tasksDirectory:join(root,'tasks'),
    sessions:{enabled:true, publicOrigin:url, secureCookie:false, allowInsecureHttp:true}}), {mode:0o600});
  child = spawn('java', ['-jar', jar, 'serve', config], {stdio:'ignore'});
  await waitFor(async () => (await fetch(url+'/readyz')).ok, 'startup', 30);
  browser = await launchChrome(chrome, join(root,'profile'));
  const {cdp, evaluate} = browser;
  await cdp('Page.enable');
  await cdp('Page.navigate', {url});
  await waitFor(() => evaluate("document.querySelector('#login-dialog')?.open"), 'login');
  await evaluate(`document.querySelector('#token').value=${JSON.stringify(token)};
    document.querySelector('#login-form').requestSubmit();`);
  await waitFor(() => evaluate("document.querySelector('#query-workspace-nav')?.offsetWidth>0"), 'navigation');
  console.log(await evaluate(`(async () => {
    const modules = ['sql-editor','sql-workspace','workspace-drafts','workspace-json']
      .map(id=>document.getElementById('module-'+id).href);
    const eager = performance.getEntriesByType('resource').filter(r=>modules.includes(r.name));
    if(eager.length)throw Error('Workspace modules loaded before entry');
    const start = performance.now();
    document.querySelector('#query-workspace-nav').click();
    const view = document.querySelector('#query-workspace-view');
    while (!view.offsetWidth && performance.now()-start<10000) await new Promise(requestAnimationFrame);
    if (!view.offsetWidth) throw Error('Workspace did not open');
    await new Promise(requestAnimationFrame);
    const js = performance.getEntriesByType('resource').filter(r=>r.initiatorType==='script');
    const loadMs=performance.getEntriesByType('navigation')[0].loadEventEnd,openMs=performance.now()-start;
    if(loadMs>4000 || openMs>2000)throw Error('Cold load budget exceeded '+JSON.stringify({loadMs,openMs}));
    return {eagerModules:eager.length,loadMs,openMs, scripts:js.length, bytes:js.reduce((n,r)=>n+r.encodedBodySize,0)};
  })()`));
  if(process.argv.includes('--interactive'))console.log(await evaluate(`(async()=>{
    const get=id=>document.getElementById(id);
    const frame=()=>new Promise(requestAnimationFrame);
    const wait=async predicate=>{
      const start=performance.now();
      while(!predicate()){if(performance.now()-start>7000)throw Error('fixture timeout: '+predicate);await frame();}
    };
    const p95=samples=>samples.sort((a,b)=>a-b)[Math.ceil(samples.length*.95)-1];
    await wait(()=>get('sql-add-tab'));
    for(let i=0;i<4;i++)get('sql-add-tab').click();
    if(document.querySelectorAll('.sql-tab').length!==5)throw Error('tab count');
    await window.RivomeshLoadDraftView();
    const columns=Array.from({length:20},(_,i)=>'col'+i);
    const rows=Array.from({length:100},(_,i)=>columns.map((_,j)=>String(i+j)));
    const result={columns,rows,references:{result:'fixture',rows:rows.map((_,i)=>String(i))},
      origin:{database:'demo',schema:'public',table:'sample',columns:columns.map((name,ordinal)=>
        ({ordinal,name,jdbcType:4,key:ordinal===0,writable:ordinal>0}))}};
    const dialog=window.RivomeshDraftDialog(result,{show:d=>d.showModal(),signal:new AbortController().signal});
    const firstCell=()=>dialog.querySelector('tbody').rows[0].cells[2];
    const second=dialog.querySelector('tbody').rows[1];
    firstCell().focus();
    firstCell().dispatchEvent(new KeyboardEvent('keydown',{key:'F2'}));
    const editor=firstCell().querySelector('input');
    if(!editor||document.activeElement!==editor||!editor.getAttribute('aria-label'))throw Error('F2 inaccessible');
    editor.dispatchEvent(new KeyboardEvent('keydown',{key:'Escape'}));
    if(document.activeElement!==firstCell())throw Error('cancel focus lost');
    const feedback=[];
    for(let i=0;i<25;i++){
      const cell=dialog.querySelector('tbody').rows[0].cells[2];
      cell.dispatchEvent(new MouseEvent('dblclick'));
      const input=cell.querySelector('input');
      input.value=String(i+2);
      const start=performance.now();
      input.dispatchEvent(new KeyboardEvent('keydown',{key:'Enter'}));
      await frame();
      feedback.push(performance.now()-start);
      if(second!==dialog.querySelector('tbody').rows[1] || second.querySelector('input').disabled)
        throw Error('unrelated row replaced or locked');
      if(document.activeElement!==firstCell())throw Error('edit focus lost');
    }
    const grid=dialog.querySelector('.sql-grid-scroll');
    const span=grid.scrollWidth-grid.clientWidth;
    if(span<=0)throw Error('Grid does not overflow');
    const scrolling=[];
    for(let i=0;i<25;i++){
      const start=performance.now();
      grid.scrollLeft=i%2?0:span;
      await frame();
      if(Math.abs(grid.scrollLeft-(i%2?0:span))>1)throw Error('Grid lost horizontal position');
      scrolling.push(performance.now()-start);
    }
    dialog.close();
    const tree=get('sql-object-tree'),filter=get('sql-object-filter');
    const fragment=document.createDocumentFragment();
    for(let i=0;i<2000;i++){
      const item=document.createElement('details');
      item.className='sql-tree-branch';
      item.dataset.sqlName='demo_table_'+i;
      item.innerHTML='<summary>'+item.dataset.sqlName+'</summary><div></div>';
      fragment.append(item);
    }
    tree.replaceChildren(fragment);
    filter.disabled=false;
    const filtering=[];
    for(let i=0;i<25;i++){
      const start=performance.now();
      filter.value=i%2?'':'demo_table_1999';
      filter.dispatchEvent(new Event('input'));
      await frame();
      if(tree.querySelectorAll('details:not([hidden])').length!==(i%2?2000:1))throw Error('Unexpanded tree filter mismatch');
      filtering.push(performance.now()-start);
    }
    filter.value='';filter.dispatchEvent(new Event('input'));tree.replaceChildren();
    const objects=Array.from({length:10000},(_,i)=>({identifier:true,label:'table_'+i,value:'table_'+i}));
    const field=document.createElement('textarea'),menu=document.createElement('ul');
    document.body.append(field,menu);
    const hints=window.RivomeshSqlEditor.attachCompletion(field,menu,{
      enabled:()=>true,options:()=>({dialect:'POSTGRESQL'}),choices:()=>objects
    });
    field.focus();
    const completion=[];
    for(let i=0;i<25;i++){
      field.value='SELECT * FROM table_'+i;
      field.setSelectionRange(field.value.length,field.value.length);
      const start=performance.now();
      field.dispatchEvent(new Event('input'));
      await frame();
      if(menu.hidden||!menu.children.length)throw Error('no suggestions');
      completion.push(performance.now()-start);
    }
    hints.hide();field.remove();menu.remove();
    const timings={feedbackP95:p95(feedback),completionP95:p95(completion),
      horizontalScrollP95:p95(scrolling),filterP95:p95(filtering)};
    if(timings.feedbackP95>150 || timings.completionP95>100 || timings.horizontalScrollP95>100 || timings.filterP95>250)
      throw Error('Workspace budget exceeded '+JSON.stringify(timings));
    return {browser:navigator.userAgent,tabs:5,treeNodes:2000,objects:objects.length,rows:rows.length,columns:columns.length,
      samples:feedback.length,...timings};
  })()`));
} finally {
  try { await browser?.closeGracefully(); } finally {
    if (child && child.exitCode===null && child.signalCode===null) {
      const exited = once(child,'exit');
      child.kill();
      await exited;
    }
    await rm(root, {recursive:true, force:true});
  }
}
