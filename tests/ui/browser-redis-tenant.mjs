import {mkdtemp,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {launchChrome,waitFor} from './chromium.mjs';

const [, , chrome, url]=process.argv;
if(!/^http:\/\/127\.0\.0\.1:\d+$/.test(url))throw Error('Loopback fixture required');
const profile=await mkdtemp(join(tmpdir(),'native-workspace-'));
let browser;
try {
  browser=await launchChrome(chrome,profile);
  const {evaluate,cdp}=browser;
  const wait=(expr,label)=>waitFor(()=>evaluate(expr),label);
  await cdp('Page.navigate',{url:url+'/t/default/tasks'});
  await wait("document.querySelector('#login-dialog')?.open",'login');
  await evaluate(`document.querySelector('#token').value=${JSON.stringify(process.env.FIXTURE_TOKEN)};
    document.querySelector('#login-form').requestSubmit()`);
  if(process.argv[4]!=='routed') {
    await wait("document.getElementById('tenant-select').options.length>1","tenant choices");await evaluate("document.getElementById('tenant-trigger').click();document.getElementById('tenant-menu').lastElementChild.click()");
  }
  await wait("document.querySelector('#query-workspace-nav')?.offsetWidth>0 || document.querySelector('#query-workspace-view')?.offsetWidth>0",'navigation');
  await evaluate(`document.querySelector('#query-workspace-nav').click();
    window.command=text=>{document.querySelector('#sql-input').value=text;document.querySelector('#sql-workspace-form').requestSubmit()}`);
  await wait("!!document.querySelector('[data-create]')&&!!document.querySelector('[data-sql-item=pages]')",'create');
  if(await evaluate("!!document.querySelector('[data-enable-workspace]')"))throw Error('Unexpected opt-in');
  await evaluate("document.querySelector('[data-metrics]').click()");
  await wait("!!document.querySelector('[data-watch]')",'metrics');
  await evaluate("document.querySelector('[data-watch]').click()");
  await wait("document.querySelectorAll('.kv-trend i').length>=12",'live samples');
  await evaluate("document.querySelector('[data-watch]').click()");
  await wait("!!document.querySelector('[data-sql-item=pages]')",'list key');
  await evaluate("document.querySelector('[data-sql-item=pages]').click()");
  await wait("!!document.querySelector('[data-seek]')",'search');
  await evaluate("document.querySelector('.kv-find input').value='needle-final';document.querySelector('[data-seek]').click()");
  await wait("document.querySelector('.kv-body tbody tr:not([hidden])')?.textContent.includes('needle-final')",'multi-page match');
  await wait("document.querySelectorAll('.kv-body tbody tr:not([hidden])').length===1",'filter');
  console.log('PASS live metrics and cross-page collection search');
  for(const invalid of ['DEL a b','EXPIRE a 0','RENAME a a']){
    await evaluate(`command('${invalid}')`);
    await wait("document.querySelector('#sql-error').textContent.includes('EXPIRE')&&!document.querySelector('.kv-editor details[open]')",'invalid command');
  }
  for(const invalid of ['ZADD scores 3 member','ZADD scores NX Infinity member','SADD items a b','HSETNX hash missing']){
    await evaluate(`command('${invalid}')`);
    await wait("document.querySelector('#sql-error').textContent.includes('HSETNX')&&!document.querySelector('.kv-editor details[open]')",'invalid member command');
  }
  await evaluate("command('HSETNX pages field value')");
  await wait("document.querySelector('.kv-body').textContent.includes('list → hash')&&!document.querySelector('.kv-editor details[open]')",'wrong type');
  for(const [cmd,op] of [
    ['HSETNX hash1 alpha one','CREATE'],['HSETNX hash1 beta two','ADD'],['HDEL hash1 beta','REMOVE'],
    ['SADD set1 first','CREATE'],['SADD set1 second','ADD'],['SREM set1 second','REMOVE'],
    ['ZADD zset1 NX 2.5 first','CREATE'],['ZADD zset1 NX 4 second','ADD'],['ZREM zset1 second','REMOVE'],
    ['RPUSH pages added','ADD'],['set a a','CREATE'],['expire a 300','EXPIRE'],['persist a','PERSIST'],['expire a 600','EXPIRE'],['rename a renamed','RENAME'],['del renamed','DELETE']]){
    await evaluate(`command('${cmd}')`);
    await wait(`document.querySelector('.kv-editor details[open] select')?.value==='${op}'`,op);
    await evaluate("document.querySelector('.kv-editor details[open] button').click()");
    await wait("!!document.querySelector('.kv-editor [data-scalar-action=DIRECT]')",'preview '+op);
    await evaluate("document.querySelector('.kv-editor [data-scalar-action=DIRECT]').click()");
    if(op==='DELETE')break;
    await evaluate("document.querySelector('.kv-editor [data-confirm-scalar=DIRECT]').click()");
    await wait("!document.querySelector('.kv-editor details[open]')",'applied '+op);
  }
}finally{await browser?.closeGracefully();await rm(profile,{recursive:true,force:true});}
