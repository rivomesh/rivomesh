import {mkdtemp,readFile,rm} from 'node:fs/promises';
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
  await wait("document.getElementById('tenant-select').options.length>1","tenant choices");await evaluate("document.getElementById('tenant-trigger').click();document.getElementById('tenant-menu').lastElementChild.click()");
  await wait("document.querySelector('#query-workspace-nav')?.offsetWidth>0 || document.querySelector('#query-workspace-view')?.offsetWidth>0",'navigation');
  await evaluate("document.querySelector('#query-workspace-nav').click()");
  const fn=process.argv[4], marker=process.argv[5];
  await wait("document.querySelector('#sql-input')?.offsetWidth>0 && !document.querySelector('#sql-input').disabled",'editor');
  const enter=async text=>evaluate(`{
    const el=document.querySelector('#sql-input');
    el.focus();el.value=${JSON.stringify(text)};el.setSelectionRange(el.value.length,el.value.length);
    el.dispatchEvent(new Event('input',{bubbles:true}));
  }`);
  await wait("document.querySelector('#sql-connection').value && !document.querySelector('#sql-history').hidden",'catalog');
  const keyword=fn==='SELECT';
  await enter(keyword?'SEL':'SELECT '+fn.slice(0,-2));
  const option=JSON.stringify(keyword?fn:fn+'()');
  await wait(`Array.from(document.querySelectorAll('#sql-completions [role=option]')).some(x=>x.textContent===${option})`,'function '+fn);
  await evaluate(`Array.from(document.querySelectorAll('#sql-completions [role=option]')).find(x=>x.textContent===${option}).click()`);
  await wait(`document.querySelector('#sql-input').value.trim().endsWith(${option})`,'function insertion');
  await evaluate(`{
    const el=document.querySelector('#sql-input');
    if(${keyword}){
      if(el.value.trim()!=='SELECT')throw Error('Unexpected keyword');
      el.value='SELECT '+${JSON.stringify(process.argv[6])};
    }else{
    if(el.value!=='SELECT '+${option})throw Error('Unexpected inserted SQL');
    el.setRangeText(${JSON.stringify(process.argv[6])},el.value.length-1,el.value.length-1,'end');
    }
    el.dispatchEvent(new Event('input',{bubbles:true}));
    document.querySelector('#sql-workspace-form').requestSubmit();
  }`);
  await wait(`document.querySelector('#sql-results')?.textContent.includes(${JSON.stringify(marker)})`,'live result '+fn);
  await evaluate("document.querySelector('.sql-result-profile summary').click()");
  await wait("document.querySelector('.sql-result-profile strong')?.textContent==='1'",'result statistics');
  await cdp('Browser.setDownloadBehavior',{behavior:'allow',downloadPath:profile});
  await evaluate(`Array.from(document.querySelectorAll('#sql-results button')).find(b=>b.textContent.includes('CSV')).click()`);
  const csv=await waitFor(()=>readFile(join(profile,'rivomesh-result.csv'),'utf8'),'CSV download');
  const lines=csv.split('\r\n');
  if(!csv.startsWith('\ufeff')||lines.length!==3||!lines[1].includes(marker)||lines[2]!=='')
    throw Error('CSV differs from one-row live result');
  console.log('PASS downloaded CSV and single-row statistics',fn);
  if(fn!=='toStartOfDay' && process.argv[7]!=='export-only'){
    await enter('SELECT id FROM business.orders LIMIT 2');
    await evaluate("document.querySelector('#sql-estimate').click()");
    await wait("document.querySelector('#sql-results').textContent.toLowerCase().includes('orders')",'estimated plan');
    console.log('PASS estimated plan and statistics',fn);
  }
  console.log('PASS tenant completion, insertion and live result',fn);
}finally{await browser?.closeGracefully();await rm(profile,{recursive:true,force:true});}
