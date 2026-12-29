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
  await cdp('Page.navigate',{url});
  await wait("document.querySelector('#login-dialog')?.open",'login');
  await evaluate(`document.querySelector('#token').value=${JSON.stringify(process.env.FIXTURE_TOKEN)};
    document.querySelector('#login-form').requestSubmit()`);
  await wait("document.querySelector('#query-workspace-nav')?.offsetWidth>0 || document.querySelector('#query-workspace-view')?.offsetWidth>0",'navigation');
  await evaluate(`document.querySelector('#query-workspace-nav').click();
    window.tree=document.querySelector('#sql-object-tree');
    window.result=document.querySelector('#sql-results');
    window.run=()=>{const e=document.querySelector('#sql-input');e.value='GET fixture:1';
      e.dispatchEvent(new Event('input'));document.querySelector('#sql-execute').click()}`);
  const decision=process.env.FIXTURE_DECISION;
  if(decision==='DOCUMENT'){
    await wait("!!document.querySelector('[data-document-change]')",'document editor');
    await evaluate(`window.editor=document.querySelector('[data-document-change]');
      editor.open=true;
      const op=editor.querySelector('select');
      op.value='searchCreate';op.dispatchEvent(new Event('change'));
      const input=editor.querySelector('input');
      input.value='orders/123';input.dispatchEvent(new Event('input'));
      editor.querySelector('button').click()`);
    await wait("editor.querySelectorAll('textarea')[1].value.includes('$numberInt')",'Int32 template');
    await evaluate("editor.querySelectorAll('button')[1].click()");
    await wait("!!editor.querySelector('[data-scalar-action=DIRECT]')",'create preview');
    await evaluate("editor.querySelector('[data-scalar-action=DIRECT]').click()");
    await wait("!!editor.querySelector('[data-confirm-scalar=DIRECT]')",'create confirmation');
    await evaluate("editor.querySelector('[data-confirm-scalar=DIRECT]').click()");
    await wait("!!editor.querySelector('table')",'read after MongoDB insert');
    await evaluate(`{const op=editor.querySelector('select');op.value='searchReplace';
      op.dispatchEvent(new Event('change'));editor.querySelector('button').click()}`);
    await wait("editor.querySelectorAll('textarea')[1].value.includes('$numberLong')",'replacement template');
    if(!await evaluate("JSON.parse(editor.querySelectorAll('textarea')[1].value).version.$numberLong==='2'"))throw Error('version increment');
    console.log('PASS MongoDB browser Int32 insert, readback and version increment');
  }else if(decision==='APPROVE'||decision==='EXECUTE'){
    const before=decision==='APPROVE'?'PROPOSED':'APPROVED';
    const after=decision==='APPROVE'?'APPROVED':'APPLIED';
    await wait("!!document.querySelector('.scalar-inbox:not([hidden])')",'inbox');
    await evaluate("window.inbox=document.querySelector('.scalar-inbox');inbox.open=true");
    await wait(`inbox.querySelectorAll('[data-state=${before}]').length===2`,'two requests awaiting '+decision);
    if(decision==='APPROVE'&&await evaluate("!!tree.querySelector('.kv-key')"))throw Error('Reviewer acquired read access');
    await evaluate(`for(const row of inbox.querySelectorAll('[data-state=${before}]')){
      row.open=true;
      if(!row.textContent.includes('PERSIST'))throw Error('Missing proposal');
      row.querySelector('input').click();
    }`);
    await evaluate(`inbox.querySelector('[data-batch-decision=${decision}]').click()`);
    await evaluate(`inbox.querySelector('[data-confirm=${decision}]').click()`);
    await wait(`inbox.querySelectorAll('[data-state=${after}]').length===2`,'receipt '+decision);
    console.log('PASS Redis browser',decision);
  }else if(process.env.FIXTURE_MEMBERS||decision==='SUBMIT'){
    if(!decision){
    await wait("!!tree.querySelector('[data-sql-item=lookup]')",'Redis directory');
    await evaluate(`document.querySelector('#sql-input').value='set created-browser created';
      document.querySelector('#sql-workspace-form').requestSubmit()`);
    await wait("document.querySelector('.kv-editor details[open] textarea')?.value==='created'",'SET draft');
    await evaluate(`window.manage=document.querySelector('.kv-editor details');
      if(manage.querySelector('input').value!=='created-browser')throw Error('wrong draft key');
      manage.querySelector('button').click();`);
    await wait("!!manage.querySelector('[data-scalar-action=DIRECT]')",'create preview');
    await evaluate("manage.querySelector('[data-scalar-action=DIRECT]').click()");
    await wait("!!manage.querySelector('[data-confirm-scalar=DIRECT]')",'confirm creation');
    await evaluate("manage.querySelector('[data-confirm-scalar=DIRECT]').click()");
    await wait("document.querySelector('.kv-content')?.textContent==='created'",'read after creation');
    await evaluate(`document.querySelector('#sql-input').value='SET created-browser proposed';
      document.querySelector('#sql-workspace-form').requestSubmit()`);
    await wait("document.querySelector('.kv-detail details[open] textarea')?.value==='created' && document.querySelectorAll('.kv-detail details[open] textarea')[1]?.value==='proposed'",'existing string draft');
    await evaluate("document.querySelector('.kv-detail details').open=false");
    console.log('PASS Redis create via browser and conditional replacement draft');
    await evaluate("window.result=document.querySelector('.kv-detail')");
    for(const fields of [['lookup','hash','field','member-value','new'],['items','list','0','old','new'],
                         ['users','set','a','0','1'],['rank','zset','a','1','2']]){
      await evaluate(`tree.querySelector('[data-sql-item="${fields[0]}"]').click()`);
      await wait("!!result.querySelector('[data-member-preview]')",'member editor');
      if(fields[1]==='hash'){
        await wait("!!result.querySelector('tbody tr')?.ondblclick",'member double click');
        await evaluate("result.querySelector('tbody tr').dispatchEvent(new MouseEvent('dblclick'))");
      }
      await evaluate(`{
        window.editor=result.querySelector('[data-member-preview]');
        editor.open=true;
        const fields=${JSON.stringify(fields)};
        editor.querySelectorAll('label input,label select,label textarea').forEach((el,i)=>{
          if(fields[1]==='hash'&&i<4&&el.value!==fields[i])throw Error('Incorrect member binding');
          el.value=fields[i]; el.dispatchEvent(new Event('input',{bubbles:true}));
        });
        editor.querySelector('button').click();
      }`);
      await wait("!!editor.querySelector('[role=status] button')",'preview '+fields[1]);
      await evaluate("editor.querySelector('[role=status] button').click()");
      await wait("editor.querySelectorAll('[role=status] button').length===2",'confirm');
      await evaluate("editor.querySelector('[role=status] button').click()");
      await wait("/已写入|Applied/.test(editor.querySelector('[role=status] [role=status]')?.textContent)",'apply '+fields[1]);
      console.log('PASS Redis edit',fields[1]);
    }
    }
    await wait("!!tree.querySelector('[data-sql-item=rank]')",'batch keys');
    await evaluate(`{
      document.querySelector('[data-batch]').click();
      for(const key of ['items','rank']) tree.querySelector('[data-sql-item="'+key+'"]').previousElementSibling.click();
      window.multi=document.querySelector('.kv-multi');
      if(${Boolean(decision)}){
        const op=multi.querySelector('select');op.value='PERSIST';op.dispatchEvent(new Event('change'));
      }
      const ttl=multi.querySelector('input');
      ttl.value='600';ttl.dispatchEvent(new Event('input'));
      multi.querySelector('.kv-tools button:last-child').click();
    }`);
    await wait("multi.querySelectorAll('.kv-plan').length===2&&!!multi.querySelector('.kv-tools ~ div .kv-tools button')",'batch preview');
    await evaluate("multi.querySelector('.kv-tools ~ div .kv-tools button').click()");
    await wait("multi.querySelectorAll('.kv-tools ~ div .kv-tools button').length===2",'batch confirm');
    await evaluate("multi.querySelector('.kv-tools ~ div .kv-tools button').click()");
    if(decision){
      await wait("[...multi.querySelectorAll('.kv-plan small')].filter(el=>/等待审批|Pending approval/.test(el.textContent)).length===2",'batch submission');
      console.log('PASS Redis browser SUBMIT');
    }else{
    await wait("[...multi.querySelectorAll('.kv-plan small')].filter(el=>/已写入|Applied/.test(el.textContent)).length===2",'batch receipt');
    console.log('PASS Redis two-key expiry preview and direct execution');
    }
  }else if(process.env.FIXTURE_CURSOR){
    const cursor=JSON.parse(process.env.FIXTURE_CURSOR);
    await wait("!!document.querySelector('[data-cursor-form]:enabled')",'message position control');
    await wait("!!tree.querySelector('[data-sql-name]')",'message root');
    const path=cursor.topic.startsWith('persistent://')?['public','public/default',cursor.topic]:[cursor.topic];
    for(const name of path){
      await wait(`[...tree.querySelectorAll('details')].some(e=>e.dataset.sqlName===${JSON.stringify(name)})`,'directory '+name);
      await evaluate(`window.branch=[...tree.querySelectorAll('details')].find(e=>e.dataset.sqlName===${JSON.stringify(name)});branch.open=true`);
    }
    await wait("!!branch.querySelector('[data-topic-cursor]')",'topic');
    if(cursor.topic==='fixture'){
      await evaluate(`window.lookup=branch.querySelector('[data-group-lookup]');
        const field=lookup.querySelector('input');field.value='verification';
        field.dispatchEvent(new Event('input'));lookup.querySelector('button').click()`);
      await wait("lookup.textContent.includes('积压（位点差） · 1')||lookup.textContent.includes('Lag (offsets) · 1')",'group lag');
    }
    await evaluate(`branch.querySelector('[data-topic-cursor]').click();
      document.querySelector('[data-cursor-form]').click();
      window.positionForm=document.querySelector('dialog.sql-cell-dialog form')`);
    if(await evaluate("positionForm.elements.topic.value")!==cursor.topic)throw Error('Wrong topic');
    await evaluate(`positionForm.elements.position.value=${JSON.stringify(cursor.position)};
      positionForm.elements.limit.value=${cursor.limit};positionForm.requestSubmit()`);
    await wait("result.textContent.includes('timestamp_ms') && !!result.querySelector('tbody tr')",'metadata');
    const sizes=await evaluate("[...result.querySelectorAll('tbody tr')].map(row=>Number(row.cells[3].textContent))");
    if(JSON.stringify(sizes)!==process.env.FIXTURE_SIZES)throw Error('Unexpected message sizes');
    console.log('PASS Message directory, topic selection, position form and metadata',browser.version);
  }else{
    await wait("!!tree.querySelector('[data-sql-item=lookup]')",'Redis directory');
    await evaluate(`{
      document.querySelector('#sql-input').value='set blocked value';
      document.querySelector('#sql-workspace-form').requestSubmit();
      if(!document.querySelector('#sql-error').textContent||document.querySelector('.kv-editor details'))throw Error('Missing SET permission guidance');
      document.querySelector('#sql-input').value='';
      const search=document.querySelector('#sql-object-filter'), group=tree.querySelector('.kv-options input');
      search.value='FIXTURE';search.dispatchEvent(new Event('input'));
      if(tree.querySelector('[data-sql-item=lookup]').offsetWidth)throw Error('Local filter not applied');
      group.click();
      const title=tree.querySelector('.kv-list summary span');
      if(!title||title.offsetWidth<60||title.offsetHeight>32)throw Error('Narrow group label');
      group.click();search.value='';search.dispatchEvent(new Event('input'));
      if(!tree.querySelector('[data-sql-item=lookup]').offsetWidth)throw Error('Filter not cleared');
    }`);
    await evaluate("tree.querySelector('[data-sql-item=events]').click()");
    await wait("document.querySelector('.kv-detail tbody')?.textContent.includes('stream-test')",'Stream entries');
    await evaluate("document.querySelector('[data-memory]').click()");
    await wait("document.querySelectorAll('.kv-sample').length===3",'memory sample');
    if(await evaluate("!!document.querySelector('[data-batch]')"))throw Error('Batch exposed to reader');
    await evaluate("document.querySelector('[data-slow]').click()");
    await wait("!!document.querySelector('.kv-report tbody tr')",'slow log');
    if(await evaluate("/fixture:1|first-db|member-value|127[.]0[.]0[.]1/.test(document.querySelector('.kv-report').textContent)"))throw Error('Slow log leaked arguments');
    console.log('PASS Redis memory sample, slow log redaction and read-only controls');
    await evaluate("{const select=tree.querySelector('.kv-filters select');select.value='string';select.dispatchEvent(new Event('change'))}");
    await wait("tree.querySelectorAll('.kv-key').length===1&&tree.querySelector('.kv-key').dataset.sqlItem==='fixture:1'",'type filter');
    await evaluate("window.tools=document.querySelector('.kv-heading'); tools.querySelector('button').click()");
    await wait("!!document.querySelector('.kv-stats strong')",'metrics');
    await wait("document.querySelectorAll('.kv-stats strong').length===15",'expanded metrics');
    await wait("tree.querySelector('option[value=\"2\"]')!=null",'databases');
    for(const [id,value] of [['2','second-db'],['','first-db']]){
      await evaluate(`{const s=tree.querySelector('select');s.value='${id}';s.dispatchEvent(new Event('change'))}`);
      await wait("!!tree.querySelector('.kv-key')",'ready');
      await evaluate("tree.querySelector('[data-sql-item=\"fixture:1\"]').click()");
      await wait(`document.querySelector('.kv-content')?.textContent==='${value}'`,'database '+id);
    }
    await evaluate("tree.querySelector('[data-sql-item=lookup]').click()");
    await wait("document.querySelector('.kv-detail').textContent.includes('member-value')",'hash contents');
    if(process.env.KV_SHOT){
      await cdp('Emulation.setDeviceMetricsOverride',{width:1440,height:980,deviceScaleFactor:1,mobile:false});
      await evaluate("document.querySelector('.kv-layout').scrollIntoView()");
      const shot=await cdp('Page.captureScreenshot',{format:'png'});
      await (await import('node:fs/promises')).writeFile(process.env.KV_SHOT,Buffer.from(shot.data,'base64'));
    }
    console.log('PASS Redis read-only browser, metrics, DB 2, configured DB, hash',browser.version);
    await evaluate(`{const c=document.querySelector('#sql-connection');c.value='docs';c.dispatchEvent(new Event('change'))}`);
    await wait("tree.querySelectorAll('button').length===1&&!tree.textContent.includes('fixture:1')",'document view');
    await evaluate("tree.querySelector('button').click()");
    await wait("!!tree.querySelector('[data-sql-item=visible]')&&!tree.textContent.includes('privateData')",'authorized collections');
    await evaluate("window.doc=tree.querySelector('[data-sql-item=visible]');doc.open=true");
    await wait("doc.querySelectorAll('button').length===3",'document actions');
    await evaluate(`{const fields=doc.querySelectorAll('input');
      fields[0].value='category';fields[1].value='demo';fields[2].value='n';fields[3].value='category';
      doc.querySelector('button').click()}`);
    await wait("!!result.querySelector('.sql-cell-value')",'document row');
    await evaluate("result.querySelector('.sql-cell-value').click()");
    await wait("document.querySelector('.sql-cell-full')?.textContent.includes('9223372036854775807')&&!document.querySelector('.sql-cell-full').textContent.includes('omitted')",'canonical projection');
    await evaluate("document.querySelector('.sql-cell-dialog').close()");
    await evaluate("doc.querySelectorAll('button')[1].click()");
    await wait("result.textContent.includes('_id_')",'indexes');
    await evaluate("doc.querySelectorAll('button')[2].click()");
    await wait("result.textContent.includes('count_first_500')&&result.textContent.includes('demo')",'grouping');
    console.log('PASS MongoDB restricted collections, BSON projection, indexes, group counts');
  }
} catch(error) {
  if(browser)console.error(await browser.evaluate("document.body.innerText.slice(-500)"));
  throw error;
} finally {
  await browser?.closeGracefully();
  await rm(profile,{recursive:true,force:true});
}
