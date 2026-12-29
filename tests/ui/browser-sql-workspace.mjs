import assert from 'node:assert/strict';
import {mkdtemp, readFile, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {launchChrome, waitFor} from './chromium.mjs';

const [chrome, url] = process.argv.slice(2);
const token = process.env.RIVOMESH_NATIVE_BROWSER_TOKEN;
assert(chrome && url && token, 'A Chrome executable and an authenticated test controller are required');
const profile = await mkdtemp(join(tmpdir(), 'rivomesh-native-sql-chrome-'));
let browser;
try {
  browser = await launchChrome(chrome, profile);
  const {cdp, evaluate, key} = browser;
  await cdp('Page.enable');
  await cdp('Browser.setDownloadBehavior', {behavior: 'allow', downloadPath: profile});
  await cdp('Page.navigate', {url});
  await waitFor(() => evaluate("document.querySelector('#login-dialog')?.open"), 'login form');
  await evaluate(`document.querySelector('#token').value=${JSON.stringify(token)};
    document.querySelector('#login-form').requestSubmit();`);
  await waitFor(() => evaluate("!document.querySelector('#query-workspace-nav').classList.contains('hidden')"), 'SQL navigation');
  await evaluate("document.querySelector('#query-workspace-nav').click()");
  await waitFor(() => evaluate("!!document.querySelector('#sql-connection option[value=workspace-native]')"), 'saved workspace connection');
  assert(await evaluate(`!document.querySelector('#query-workspace-view').classList.contains('hidden') &&
    !document.querySelector('[data-connection-action=queryAccess]') &&
    !document.querySelector('dialog[open]')`));

  async function select(id, value) {
    await evaluate(`(() => {
      const field=document.getElementById(${JSON.stringify(id)});
      field.value=${JSON.stringify(value)};
      field.dispatchEvent(new Event('change'));
    })()`);
  }
  async function database(name) {
    await waitFor(() => evaluate(`[...document.querySelector('#sql-database').options].some(option=>option.value===${JSON.stringify(name)})`),
      'selectable database '+name);
    await select('sql-database', name);
  }
  async function run(sql, observed) {
    await evaluate(`document.querySelector('#sql-input').value=${JSON.stringify(sql)};
      document.querySelector('#sql-workspace-form').requestSubmit();`);
    await waitFor(() => evaluate(observed), sql.split(' ', 1)[0] + ' outcome');
  }
  async function expand(name, databaseName) {
    const open = `[...document.querySelectorAll('#sql-object-tree details')].find(branch=>
      branch.dataset.sqlName===${JSON.stringify(name)} && (${!databaseName} ||
      branch.parentElement.closest('[data-sql-kind=DATABASE]')?.dataset.sqlName===${JSON.stringify(databaseName)}))`;
    await waitFor(() => evaluate(`Boolean(${open})`), 'catalog node '+name);
    await evaluate(`${open}.open=true`);
  }

  await select('sql-connection', 'workspace-native');
  await waitFor(() => evaluate(`(() => {
    const picker = document.getElementById('sql-database');
    const names = [...picker.options].map(option => option.value);
    return picker.value==='postgres' && names.includes('workspace peer') && !names.includes('') &&
      !names.includes('workspace private') && !names.includes('template1');
  })()`), 'source database discovery');
  await database('workspace peer');
  await waitFor(() => evaluate(`(() => {
    const field = document.getElementById('sql-database');
    const branch = [...document.querySelectorAll('#sql-object-tree details')]
      .find(item => item.dataset.sqlName==='workspace peer');
    return [...field.options].some(option => option.value==='workspace private') && branch?.open;
  })()`), 'writer databases and selected tree branch');
  await run("INSERT INTO public.items VALUES (99, 'browser committed')",
    "document.querySelector('#sql-results').textContent.includes('1')");
  await run('SELECT note FROM public.items WHERE id=99',
    "document.querySelector('#sql-results td')?.textContent==='browser committed'");
  await evaluate(`[...document.querySelectorAll('#sql-results button')].find(button=>
    ['Export results as CSV','导出结果 CSV'].includes(button.textContent)).click()`);
  const csv = await waitFor(() => readFile(join(profile,'rivomesh-result.csv'),'utf8'), 'downloaded PostgreSQL result CSV');
  assert.equal(csv, '\ufeff"note"\r\n"browser committed"\r\n');
  await run("SELECT n FROM generate_series(1,150) n ORDER BY n -- native default",
    "document.querySelectorAll('#sql-results tbody tr').length===100");
  await run("SELECT n FROM generate_series(1,150) n ORDER BY n LIMIT 120",
    "document.querySelectorAll('#sql-results tbody tr').length===120");
  await run(`SELECT jsonb_build_object('id',9007199254740993,'label','<b>data</b>','wide',repeat('文',4000)) AS payload,
    repeat('文',17000) AS note, 42 AS tail`,
    "document.querySelectorAll('#sql-results .sql-cell-value').length===2");
  const contained = `(() => {
    const row = document.querySelector('#sql-results tbody tr');
    const [payload, note, tail] = row.cells;
    return tail.textContent==='42' && [payload,note].every(cell => {
      const button = cell.querySelector('.sql-cell-value');
      const preview = button.querySelector('.sql-cell-preview');
      return button.getBoundingClientRect().right <= cell.getBoundingClientRect().right &&
        preview.scrollWidth > preview.clientWidth;
    });
  })()`;
  assert(await evaluate(contained));
  await evaluate("document.querySelector('#sql-results .sql-cell-value').focus();");
  await key('Enter', 13);
  await waitFor(() => evaluate("document.querySelector('.sql-cell-dialog')?.open"), 'JSON details');
  assert(await evaluate(`(() => {
    const code = document.querySelector('.sql-cell-full code');
    return code.textContent.split(String.fromCharCode(10)).length > 3 &&
      code.textContent.includes('9007199254740993') && code.textContent.includes('<b>data</b>') &&
      !code.querySelector('b');
  })()`));
  await key('Escape', 27);
  await waitFor(() => evaluate("!document.querySelector('.sql-cell-dialog')"), 'JSON details closed');
  assert(await evaluate("document.activeElement.matches('.sql-cell-value')"));
  await evaluate("document.querySelectorAll('#sql-results .sql-cell-value')[1].click()");
  assert(await evaluate(`document.querySelector('.sql-cell-full').textContent.length===16385 &&
    !!document.querySelector('.sql-cell-dialog [data-sql-i18n=sqlCellTruncated]')`));
  await evaluate("document.querySelector('.sql-cell-dialog .dialog-heading button').click()");
  await cdp('Emulation.setDeviceMetricsOverride', {width: 390, height: 844, deviceScaleFactor: 1, mobile: true});
  assert(await evaluate(contained));
  assert(await evaluate(`(() => {
    const grid = document.querySelector('#sql-results .sql-grid-scroll');
    grid.scrollLeft = grid.scrollWidth;
    return grid.scrollLeft > 0 && document.querySelector('#sql-results tbody td:last-child').getBoundingClientRect().right <=
      grid.getBoundingClientRect().right && document.documentElement.scrollWidth <= innerWidth;
  })()`));
  await cdp('Emulation.clearDeviceMetricsOverride');
  await expand('workspace peer');
  await expand('public', 'workspace peer');
  await expand('items', 'workspace peer');
  await waitFor(() => evaluate("document.querySelector('#sql-relation').textContent.includes('items_pkey')"),
    'table columns and indexes');
  await evaluate("document.querySelector('#sql-generate').click()");
  assert(await evaluate("document.querySelector('#sql-input').value==='SELECT * FROM \"public\".\"items\"'"));
  await evaluate(`(() => {
    const code = document.querySelector('#sql-input');
    code.value = 'SELECT ';
    code.setSelectionRange(code.value.length, code.value.length);
    const items = [...document.querySelectorAll('#sql-object-tree details')].find(branch => branch.dataset.sqlName === 'items');
    [...items.querySelectorAll('button')].find(button => button.textContent.startsWith('id ·')).click();
  })()`);
  assert(await evaluate("document.querySelector('#sql-input').value==='SELECT \"id\"'"));

  await evaluate(`(() => {
    const editor=document.querySelector('#sql-input');
    editor.value='SELECT "i';
    editor.scrollIntoView({block:'center'});
    editor.focus({preventScroll:true});
    editor.setSelectionRange(editor.value.length,editor.value.length);
    editor.dispatchEvent(new Event('input',{bubbles:true}));
  })()`);
  await waitFor(() => evaluate("!document.querySelector('#sql-completions').hidden && document.querySelector('#sql-completions li')?.textContent==='id'"),
    'quoted PostgreSQL column completion');
  await key('Tab',9);
  assert.equal(await evaluate("document.querySelector('#sql-input').value"),'SELECT "id"');

  await select('sql-connection', 'workspace-native-reader');
  await database('postgres');
  await expand('postgres');
  await expand('commerce', 'postgres');
  await expand('Visible view', 'postgres');
  await waitFor(() => evaluate("document.querySelector('#sql-relation pre')?.textContent.includes('SELECT')"),
    'view definition');
  await run('DELETE FROM commerce."Orders & mail"', "document.querySelector('#sql-error').textContent.includes('permission denied')");

  await cdp('Emulation.setDeviceMetricsOverride', {width: 390, height: 844, deviceScaleFactor: 1, mobile: true});
  assert(await evaluate('document.documentElement.scrollWidth<=innerWidth'));
  await cdp('Emulation.clearDeviceMetricsOverride');
  await evaluate(`(() => {
    const editor=document.querySelector('#sql-input');
    editor.value="SELECT 'a;b'; SELECT 42";
    editor.setSelectionRange(editor.value.length,editor.value.length);
    document.querySelector('#sql-execute-current').click();
  })()`);
  await waitFor(()=>evaluate("document.querySelector('#sql-results tbody td')?.textContent==='42'"),'current statement');
  assert(await evaluate("!document.querySelector('#sql-history').hidden"));
  await evaluate("document.querySelector('#sql-history summary').click()");
  await waitFor(() => evaluate("document.querySelector('#sql-history-list li code')?.textContent==='SELECT ?'"),
    'redacted SQL in the query history');

  const sqlWithQuotes = "SELECT $copy$<b>FROM; WHERE</b>$copy$ AS label /* outer /* inner ; */ tail */ FROM (SELECT 1) data WHERE true";
  const formatted = sqlWithQuotes.replace(' */ FROM (', ' */\nFROM (').replace(' data WHERE ', ' data\nWHERE ');
  await evaluate(`(() => {
    const editor=document.querySelector('#sql-input');
    editor.value=${JSON.stringify(sqlWithQuotes)};
    editor.dispatchEvent(new Event('input'));
    document.querySelector('#sql-format').click();
  })()`);
  assert(await evaluate(`(() => {
    const editor=document.querySelector('#sql-input'), highlight=document.querySelector('#sql-highlight');
    return editor.value===${JSON.stringify(formatted)}
      && highlight.textContent===editor.value+'\\n'
      && highlight.querySelector('.sql-token-literal').textContent==='$copy$<b>FROM; WHERE</b>$copy$'
      && highlight.querySelector('.sql-token-comment').textContent.includes('/* inner ; */')
      && getComputedStyle(highlight).position==='absolute' && !highlight.querySelector('b');
  })()`));
  await run(formatted,"document.querySelector('#sql-results tbody td')?.textContent==='<b>FROM; WHERE</b>'");
  await evaluate(`(() => {
    const editor=document.querySelector('#sql-input');
    editor.value="SELECT 'unterminated FROM";
    document.querySelector('#sql-format').click();
  })()`);
  assert(await evaluate(`document.querySelector('#sql-input').value==="SELECT 'unterminated FROM"
    && document.querySelector('#sql-error').textContent.length>0`));

  const suggestions = await evaluate(`(() => {
    const editor=document.querySelector('#sql-input');
    editor.scrollIntoView({block:'center',behavior:'instant'});
    editor.focus({preventScroll:true});editor.value='SEL';editor.setSelectionRange(3,3);
    editor.dispatchEvent(new Event('input',{bubbles:true}));
    const menu=document.querySelector('#sql-completions');
    return {hidden:menu.hidden,visibility:getComputedStyle(menu).visibility,items:[...menu.children].map(item=>item.textContent),
      disabled:document.querySelector('#sql-execute').disabled};
  })()`);
  assert(!suggestions.hidden&&suggestions.visibility==='visible'&&suggestions.items.includes('SELECT'),JSON.stringify(suggestions));
  await key('ArrowDown',40);
  assert(await evaluate("document.querySelector('#sql-input').hasAttribute('aria-activedescendant')"));
  await key('Tab',9);
  assert(await evaluate("document.querySelector('#sql-input').value==='SELECT' && document.querySelector('#sql-completions').hidden"));
  assert(await evaluate(`(() => {
    const editor=document.querySelector('#sql-input');
    editor.value="SELECT 'SEL";editor.setSelectionRange(editor.value.length,editor.value.length);
    editor.dispatchEvent(new Event('input',{bubbles:true}));
    return document.querySelector('#sql-completions').hidden;
  })()`));

  const completionLayout = `(() => {
    const editor=document.querySelector('#sql-input'), menu=document.querySelector('#sql-completions');
    return {field:editor.getBoundingClientRect().toJSON(), menu:menu.getBoundingClientRect().toJSON(),
      visible:!menu.hidden&&getComputedStyle(menu).visibility==='visible', scroll:editor.scrollTop,
      lineHeight:parseFloat(getComputedStyle(editor).lineHeight), viewportWidth:innerWidth};
  })()`;
  async function typeCompletion(sql, scrollToEnd=false) {
    await evaluate(`(() => {
      const editor=document.querySelector('#sql-input');
      editor.focus({preventScroll:true});
      editor.value=${JSON.stringify(sql)};
      editor.setSelectionRange(editor.value.length,editor.value.length);
      editor.scrollTop=${scrollToEnd?'editor.scrollHeight':'0'};
      editor.dispatchEvent(new Event('input',{bubbles:true}));
    })()`);
    return evaluate(completionLayout);
  }
  for (const width of [1280,390]) {
    await cdp('Emulation.setDeviceMetricsOverride',{width,height:820,deviceScaleFactor:1,mobile:false});
    await evaluate("document.querySelector('#sql-input').scrollIntoView({block:'center',behavior:'instant'})");
    const first=await typeCompletion('SEL');
    const second=await typeCompletion('-- comment\n        SEL');
    assert(first.visible&&second.visible&&first.menu.top<first.field.bottom&&second.menu.top<second.field.bottom,
      `Suggestions appear within the editor at ${width}px`);
    assert(Math.abs(second.menu.top-first.menu.top-first.lineHeight)<2,`Suggestions follow the SQL line at ${width}px`);
    assert(second.menu.right<=second.viewportWidth&&second.menu.left>=0,`Suggestions fit ${width}px`);
    if(width===1280) assert(second.menu.left>first.menu.left+25,'Suggestions follow the horizontal caret');
  }
  await cdp('Emulation.setDeviceMetricsOverride',{width:1280,height:820,deviceScaleFactor:1,mobile:false});
  await evaluate("document.querySelector('#sql-input').scrollIntoView({block:'center',behavior:'instant'})");
  const scrolled=await typeCompletion('-- comment\n'.repeat(30)+'SEL',true);
  assert(scrolled.visible&&scrolled.scroll>0&&scrolled.menu.top>scrolled.field.top+4*scrolled.lineHeight,
    `Suggestions follow the caret after scrolling inside the textarea ${JSON.stringify(scrolled)}`);
  await evaluate("document.querySelector('#sql-input').scrollTop=0");
  await waitFor(async()=>!(await evaluate(completionLayout)).visible,'offscreen cursor closes the visible menu');
  await evaluate(`(() => {
    const editor=document.querySelector('#sql-input');
    editor.form.style.marginTop='500px';
    editor.scrollIntoView({block:'end',behavior:'instant'});
  })()`);
  const edge=await typeCompletion('-- comment\n'.repeat(30)+'SEL',true);
  assert(edge.visible&&edge.menu.bottom<edge.field.bottom-10&&edge.menu.top>=0,
    `Suggestions flip above the caret near the bottom of the window ${JSON.stringify(edge)}`);
  await cdp('Emulation.clearDeviceMetricsOverride');

  await cdp('Page.reload', {ignoreCache:true});
  await waitFor(() => evaluate("performance.getEntriesByType('navigation')[0]?.type==='reload' && document.querySelector('#query-workspace-nav')?.getBoundingClientRect().width>0"),
    'workspace navigation after reload');
  await evaluate("document.querySelector('#query-workspace-nav').click()");
  await waitFor(() => evaluate("!!document.querySelector('#sql-connection option[value=workspace-native]')"),
    'saved workspace connection after reload');
  await select('sql-connection','workspace-native');
  await waitFor(() => evaluate("!document.querySelector('#sql-history').hidden"),'history for the selected database');
  await evaluate("document.querySelector('#sql-history summary').click()");
  await waitFor(() => evaluate("Array.from(document.querySelectorAll('#sql-history-list code')).some(line=>line.textContent==='SELECT ?')"),
    'history is available after reloading the console');

  await evaluate("if(document.documentElement.lang==='zh-CN') document.querySelector('#language').click()");
  await evaluate("document.querySelector('#connections-nav').click()");
  await waitFor(()=>evaluate("!document.querySelector('#connection-create').disabled"),'add connection');
  await waitFor(()=>evaluate("!!document.querySelector('.saved-connection-address')"),'connection cards');
  for(const width of [1280,390]){
    await cdp('Emulation.setDeviceMetricsOverride',{width,height:820,deviceScaleFactor:1,mobile:false});
    assert(await evaluate(`(() => {
      const card=document.querySelector('.saved-connection-card');
      const address=card.querySelector('.saved-connection-address');
      const id=address.querySelector('code').getBoundingClientRect();
      const endpoint=address.querySelector('p').getBoundingClientRect();
      const actions=[...card.querySelectorAll('.saved-connection-actions button')];
      return getComputedStyle(card.querySelector('.saved-connection-summary')).display==='grid' &&
        endpoint.top>id.top && Math.abs(endpoint.left-id.left)<1 && endpoint.width>=address.clientWidth-1 &&
        card.scrollWidth===card.clientWidth && document.documentElement.scrollWidth<=innerWidth &&
        actions.length>0 && actions.every(button=>button.getBoundingClientRect().height<=42 &&
          button.querySelector('svg[aria-hidden=true]') && button.textContent.trim().length>0);
    })()`),`stacked connection details and compact icon actions at ${width}px`);
  }
  await cdp('Emulation.clearDeviceMetricsOverride');
  const picker='#connection-form .connection-product-toggle';
  for(const language of ['en','zh-CN']){
    await evaluate(`if(document.documentElement.lang!==${JSON.stringify(language)}) document.querySelector('#language').click()`);
    await evaluate("document.querySelector('#connection-create').click()");
    await waitFor(()=>evaluate(`document.querySelector(${JSON.stringify(picker)})?.getBoundingClientRect().width>0`),`${language} product selector`);
    for(const [width,height] of [[1280,820],[960,540],[390,820]]){
      await cdp('Emulation.setDeviceMetricsOverride',{width,height,deviceScaleFactor:1,mobile:false});
      await evaluate(`document.querySelector(${JSON.stringify(picker)}).click()`);
      await waitFor(()=>evaluate("!!document.querySelector('#connection-form .connection-product-panel:popover-open')"),'open product list');
      assert(await evaluate(`(() => {
        const toggle=document.querySelector('#connection-form .connection-product-toggle').getBoundingClientRect();
        const panel=document.querySelector('#connection-form .connection-product-panel:popover-open').getBoundingClientRect();
        return Math.abs(toggle.left-panel.left)<16&&Math.abs(toggle.width-panel.width)<16
          &&panel.left>=0&&panel.right<=innerWidth&&panel.top>=0&&panel.bottom<=innerHeight;
      })()`),`${language} product dropdown at ${width}px`);
      for(const product of ['APACHE_AGE','HBASE','OSCAR','OPENSEARCH','QDRANT']){
        const layout=await evaluate(`(() => {
          const search=document.querySelector('#connection-form .connection-product-panel input');
          search.value=${JSON.stringify(product)};
          search.dispatchEvent(new Event('input',{bubbles:true}));
          const row=document.querySelector('#connection-form .connection-product-option[data-product=${product}]');
          const name=row.querySelector('.connection-product-name'), roles=row.querySelector('small');
          const range=document.createRange();range.selectNodeContents(name);
          return {name:name.textContent,roles:roles.textContent,lines:range.getClientRects().length,
            vertical:roles.getBoundingClientRect().top>=name.getBoundingClientRect().bottom-1,
            aligned:Math.abs(roles.getBoundingClientRect().left-name.getBoundingClientRect().left)<1,
            bounded:row.scrollWidth===row.clientWidth};
        })()`);
        await waitFor(()=>evaluate(`(() => {
          const image=document.querySelector('#connection-form .connection-product-option[data-product=${product}] img');
          return image?.complete && image.naturalWidth>0 && image.getBoundingClientRect().width>0;
        })()`),`${language} ${product} connection icon`);
        assert(layout.lines===1&&layout.vertical&&layout.aligned&&layout.bounded&&layout.roles,
          `${language} ${product} option row at ${width}×${height}: ${JSON.stringify(layout)}`);
      }
      await evaluate(`document.querySelector(${JSON.stringify(picker)}).click()`);
    }
    await key('Escape',27);
    await waitFor(()=>evaluate("!document.getElementById('connection-dialog').open"),'close add connection');
  }
  await cdp('Emulation.clearDeviceMetricsOverride');
  console.log('PASS Chrome runs native SQL as the saved account, exposes database objects and fits the mobile viewport');
} finally {
  if (browser) await browser.closeGracefully();
  await rm(profile, {recursive: true, force: true});
}
