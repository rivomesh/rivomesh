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
    const start = performance.now();
    document.querySelector('#query-workspace-nav').click();
    const view = document.querySelector('#query-workspace-view');
    while (!view.offsetWidth && performance.now()-start<10000) await new Promise(requestAnimationFrame);
    if (!view.offsetWidth) throw Error('Workspace did not open');
    await new Promise(requestAnimationFrame);
    const js = performance.getEntriesByType('resource').filter(r=>r.initiatorType==='script');
    return {loadMs:performance.getEntriesByType('navigation')[0].loadEventEnd,
      openMs:performance.now()-start, scripts:js.length, bytes:js.reduce((n,r)=>n+r.encodedBodySize,0)};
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
    }
    dialog.close();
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
    return {browser:navigator.userAgent,tabs:5,objects:objects.length,rows:rows.length,columns:columns.length,
      samples:feedback.length,feedbackP95:p95(feedback),completionP95:p95(completion)};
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
