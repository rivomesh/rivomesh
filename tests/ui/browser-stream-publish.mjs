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
  await wait("document.getElementById('tenant-select').options.length>1","tenant choices");await evaluate("document.getElementById('tenant-trigger').click();document.getElementById('tenant-menu').lastElementChild.click()");
  await wait("document.querySelector('#query-workspace-nav')?.offsetWidth>0 || document.querySelector('#query-workspace-view')?.offsetWidth>0",'navigation');
  await evaluate("document.querySelector('#query-workspace-nav').click()");
  await wait("!!document.querySelector('[data-publish-preview]')",'publication form');
  await evaluate(`window.form=document.querySelector('[data-publish-preview]');
    form.open=true;
    form.querySelector('input').value='orders';
    form.querySelector('textarea').value='browser-check';
    form.querySelector('textarea').dispatchEvent(new Event('input'));
    form.querySelector('button').click()`);
  await wait("!!form.querySelector('[data-scalar-action=DIRECT]')",'preview');
  if(!await evaluate("form.textContent.includes('XADD')&&form.textContent.includes('browser-check')"))
    throw Error('Missing publication details');
  await evaluate("form.querySelector('[data-scalar-action=DIRECT]').click()");
  await evaluate("form.querySelector('[data-confirm-scalar=DIRECT]').click()");
  await wait("!!form.querySelector('[role=status] [role=status]')?.textContent",'receipt');
}finally{await browser?.closeGracefully();await rm(profile,{recursive:true,force:true});}
