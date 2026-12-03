import assert from 'node:assert/strict';
import {mkdtemp, rm} from 'node:fs/promises';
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
  async function database(role, name) {
    await select('sql-role', role);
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
  await database('SINK', 'workspace peer');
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

  await database('SOURCE', 'postgres');
  await expand('postgres');
  await expand('commerce', 'postgres');
  await expand('Visible view', 'postgres');
  await waitFor(() => evaluate("document.querySelector('#sql-relation pre')?.textContent.includes('SELECT')"),
    'view definition');
  await run('DELETE FROM commerce."Orders & mail"', "document.querySelector('#sql-error').textContent.includes('permission denied')");

  await cdp('Emulation.setDeviceMetricsOverride', {width: 390, height: 844, deviceScaleFactor: 1, mobile: true});
  assert(await evaluate('document.documentElement.scrollWidth<=innerWidth'));
  console.log('PASS Chrome runs native SQL as the saved role, exposes database objects and fits the mobile viewport');
} finally {
  if (browser) await browser.closeGracefully();
  await rm(profile, {recursive: true, force: true});
}
