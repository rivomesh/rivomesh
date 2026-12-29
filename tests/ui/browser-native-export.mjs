import assert from 'node:assert/strict';
import {mkdtemp,readFile,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {launchChrome,waitFor} from './chromium.mjs';

const [chrome,url,product]=process.argv.slice(2);
assert.match(url,/^http:\/\/127\.0\.0\.1:\d+$/);
const profile=await mkdtemp(join(tmpdir(),'rm-export-'));
const {command,columns,rows}=JSON.parse(process.env.FIXTURE_EXPORT);
assert.ok(rows.length && columns.length);
let browser;
try {
  browser=await launchChrome(chrome,profile);
  const {evaluate,cdp}=browser;
  const wait=(expr,label)=>waitFor(()=>evaluate(expr),label);
  await cdp('Page.navigate',{url:url+'/t/default/tasks'});
  await wait("document.querySelector('#login-dialog')?.open",'login');
  await evaluate(`document.querySelector('#token').value=${JSON.stringify(process.env.FIXTURE_TOKEN)};
    document.querySelector('#login-form').requestSubmit()`);
  await wait("document.querySelector('#query-workspace-nav')?.offsetWidth>0",'workspace');
  await evaluate("document.querySelector('#query-workspace-nav').click()");
  await wait("document.querySelector('#sql-connection').value && !document.querySelector('#sql-input').disabled",'connection');
  if(product==='REDIS')await wait("!!document.querySelector('[data-sql-item=sample]')",'Redis catalog');
  await evaluate(`{
    const e=document.querySelector('#sql-input');
    e.value=${JSON.stringify(command)};
    e.dispatchEvent(new Event('input',{bubbles:true}));
    document.querySelector('#sql-execute').click();
  }`);
  await wait("[...document.querySelectorAll('#sql-results button')].some(b=>b.textContent.includes('CSV'))",'CSV action');
  await cdp('Browser.setDownloadBehavior',{behavior:'allow',downloadPath:profile});
  await evaluate("Array.from(document.querySelectorAll('#sql-results button')).find(b=>b.textContent.includes('CSV')).click()");
  const csv=await waitFor(()=>readFile(join(profile,'rivomesh-result.csv'),'utf8'),'CSV download');
  const quote=v=>'"'+String(v).replaceAll('"','""')+'"';
  assert.equal(csv,'\ufeff'+[columns,...rows].map(row=>row.map(quote).join(',')).join('\r\n')+'\r\n');
  console.log('PASS exact native CSV download',product);
  if(product==='REDIS'){
    await evaluate("document.querySelector('.kv-heading button').click()");
    await wait("document.querySelectorAll('.kv-stats strong').length===15",'instance statistics');
    console.log('PASS native instance statistics REDIS');
  }
} finally {
  await browser?.closeGracefully();
  await rm(profile,{recursive:true,force:true});
}
