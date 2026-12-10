import assert from 'node:assert/strict';
import {mkdtemp, readFile, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {launchChrome, waitFor} from './chromium.mjs';

const [chrome, url, engine, connection, revision] = process.argv.slice(2);
const token = process.env.RIVOMESH_NATIVE_BROWSER_TOKEN;
const dialects = {
  mysql: {
    "name": "MySQL",
    "database": "sales",
    "table": "Sales `Q1",
    "column": "Item Value",
    "prefixTable": "SELECT * FROM `Sales ``Q",
    "completedTable": "SELECT * FROM `Sales ``Q1`",
    "prefixColumn": "SELECT `Item V",
    "completedColumn": "SELECT `Item Value`",
    "leading": "SELECT 'different; value'; # the first statement ends here\n",
    "selectRow": "SELECT `Item Value` FROM `Sales ``Q1` WHERE `Item Value`='quoted result'",
    "runningSql": "SELECT 1 FROM native_workspace WHERE SLEEP(30)=0",
    "probeSql": "SHOW PROCESSLIST",
    "activeText": "SLEEP(30)",
    "recovery": "SELECT 42 AS recovered"
  },
  sqlserver: {
    "name": "SQL Server",
    "database": "query_fixture",
    "schema": "dbo",
    "table": "Sales ]Q1",
    "column": "Item Value",
    "prefixTable": "SELECT * FROM [Sales ]]Q",
    "completedTable": "SELECT * FROM [Sales ]]Q1]",
    "prefixColumn": "SELECT [Item V",
    "completedColumn": "SELECT [Item Value]",
    "leading": "SELECT 'different; value' AS [Item Value];\nGO -- separate T-SQL batches\nDECLARE @value nvarchar(40)='quoted result';\n",
    "selectRow": "SELECT [Item Value] FROM dbo.[Sales ]]Q1] WHERE [Item Value]=@value;",
    "runningSql": "WAITFOR DELAY '00:00:30'; SELECT 1",
    "probeSql": "SELECT command FROM sys.dm_exec_requests WHERE session_id<>@@SPID AND command='WAITFOR'",
    "activeText": "WAITFOR",
    "recovery": "SELECT 42 AS recovered"
  },
  oracle: {
    "name": "Oracle",
    "database": "FREEPDB1",
    "schema": "RM_FIXTURE",
    "table": "Sales Q1",
    "column": "Item Value",
    "prefixTable": "SELECT * FROM \"Sales Q",
    "completedTable": "SELECT * FROM \"Sales Q1\"",
    "prefixColumn": "SELECT \"Item V",
    "completedColumn": "SELECT \"Item Value\"",
    "leading": "SELECT q'[don't; execute this row]' AS \"Item Value\"\nFROM dual;\n",
    "selectRow": "SELECT \"Item Value\" FROM RM_FIXTURE.\"Sales Q1\" WHERE \"Item Value\"=q'[quoted result]'",
    "runningSql": "SELECT /* DW03_CANCEL */ SUM(MOD(LEVEL,7)) FROM dual CONNECT BY LEVEL <= 500000000",
    "probeSql": "SELECT q.sql_text FROM V$SESSION s JOIN V$SQL q ON q.sql_id=s.sql_id AND q.child_number=s.sql_child_number WHERE s.username=USER AND s.status='ACTIVE' AND q.sql_text LIKE 'SELECT /* DW03_CANCEL */%'",
    "activeText": "SELECT /* DW03_CANCEL */",
    "recovery": "SELECT 42 AS recovered FROM dual"
  }
};
const dialect = dialects[engine];
assert(chrome && url && dialect && connection && revision && token, 'Chrome and an authenticated test connection are required');
const profile = await mkdtemp(join(tmpdir(), 'rivomesh-sql-editor-'));
const {table, column, database, schema, leading, selectRow} = dialect;
let browser;
try {
  browser = await launchChrome(chrome, profile);
  const {cdp, evaluate, key} = browser;
  await cdp('Browser.setDownloadBehavior', {behavior: 'allow', downloadPath: profile});
  await cdp('Page.navigate', {url});
  await waitFor(() => evaluate("document.querySelector('#login-dialog').open"), 'login form');
  await evaluate(`document.querySelector('#token').value=${JSON.stringify(token)};
    document.querySelector('#login-form').requestSubmit();`);
  await waitFor(() => evaluate("!document.querySelector('#query-workspace-nav').classList.contains('hidden')"), 'workspace navigation');
  await evaluate(`if(document.documentElement.lang!=='en') document.querySelector('#language').click();
    document.querySelector('#query-workspace-nav').click();`);
  await waitFor(() => evaluate(`[...document.querySelectorAll('#sql-connection option')].some(option=>option.value===${JSON.stringify(connection)})`),
    'saved '+dialect.name+' connection');

  async function select(id, value) {
    await evaluate(`(() => {
      const field=document.getElementById(${JSON.stringify(id)});
      field.value=${JSON.stringify(value)};
      field.dispatchEvent(new Event('change'));
    })()`);
  }

  async function type(text) {
    await evaluate(`(() => {
      const editor=document.querySelector('#sql-input');
      editor.scrollIntoView({block:'center'});
      editor.focus({preventScroll:true});
      editor.value=${JSON.stringify(text)};
      editor.setSelectionRange(editor.value.length,editor.value.length);
      editor.dispatchEvent(new Event('input',{bubbles:true}));
    })()`);
  }

  async function accept(label, expected) {
    await waitFor(() => evaluate(`(() => {
      const list=document.querySelector('#sql-completions');
      return !list.hidden && getComputedStyle(list).visibility==='visible'
        && list.firstElementChild?.textContent===${JSON.stringify(label)};
    })()`), 'quoted completion for '+label);
    await key('Tab',9);
    assert.equal(await evaluate("document.querySelector('#sql-input').value"), expected);
  }

  await select('sql-connection', connection);
  await select('sql-role', 'SINK');
  await waitFor(() => evaluate(`[...document.querySelector('#sql-database').options].some(option=>option.value===${JSON.stringify(database)})`),
    'workspace database');
  await select('sql-database', database);
  const treeItem = (name, kind) => `[...document.querySelectorAll('#sql-object-tree [data-sql-kind="${kind}"]')]
    .find(item=>item.dataset.sqlName===${JSON.stringify(name)})`;
  if (schema) {
    const schemaBranch = treeItem(schema, 'SCHEMA');
    await waitFor(() => evaluate(`Boolean(${schemaBranch})`), 'fixture schema');
    await evaluate(`${schemaBranch}.open=true`);
  }
  const relation = treeItem(table, 'TABLE');
  await waitFor(() => evaluate(`Boolean(${relation})`), 'quoted table in the catalog');
  await evaluate(`${relation}.open=true`);
  await waitFor(() => evaluate(`(() => {
    if (document.querySelector('#sql-relation').textContent.includes(${JSON.stringify(column)})) return true;
    const branch=${relation};
    branch?.querySelector('.sql-metadata-retry button')?.click();
    return false;
  })()`), 'catalog columns');

  await type(dialect.prefixTable);
  await accept(table, dialect.completedTable);
  await type(dialect.prefixColumn);
  await accept(column, dialect.completedColumn);

  const sql = leading + selectRow;
  await type(sql);
  await evaluate("document.querySelector('#sql-format').click()");
  const formatted = selectRow.replace(' FROM', '\nFROM').replace(' WHERE', '\nWHERE');
  assert.equal(await evaluate("document.querySelector('#sql-input').value"), sql.replace(selectRow, formatted));
  assert(await evaluate(`(() => {
    const editor=document.querySelector('#sql-input');
    return editor.selectionStart===editor.value.length && editor.selectionEnd===editor.selectionStart;
  })()`), 'formatting keeps the caret in the second statement');
  await evaluate("document.querySelector('#sql-execute-current').click()");
  await waitFor(() => evaluate("document.querySelector('#sql-results tbody td')?.textContent==='quoted result'"), 'selected statement result');

  await evaluate("[...document.querySelectorAll('#sql-results button')].find(button=>button.textContent==='Export results as CSV').click()");
  const csv = await waitFor(() => readFile(join(profile, 'rivomesh-result.csv'), 'utf8'), 'downloaded SQL result CSV');
  assert.equal(csv, '\ufeff"Item Value"\r\n"quoted result"\r\n');

  await evaluate("document.querySelector('#sql-history').open=true");
  await waitFor(() => evaluate(`(() => {
    const sql=document.querySelector('#sql-history-list li code')?.textContent;
    return sql?.includes('SELECT ?') && !sql.includes('quoted result');
  })()`), 'redacted history');

  await type(dialect.runningSql);
  await evaluate("document.querySelector('#sql-workspace-form').requestSubmit()");
  await waitFor(() => evaluate(`(async () => {
    const bridge=window.RivomeshConfiguration;
    const output=await bridge.api(${JSON.stringify('/v1/connections/'+connection+'/sql')},{
      method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
      body:JSON.stringify({revision:${JSON.stringify(revision)},role:'SINK',database:${JSON.stringify(database)},limit:25,sql:${JSON.stringify(dialect.probeSql)}})
    });
    return output.results[0].rows.some(row=>row.some(cell=>cell?.includes(${JSON.stringify(dialect.activeText)})));
  })()`), 'database sees the running query');
  await evaluate("document.querySelector('#sql-cancel').click()");
  await waitFor(() => evaluate("document.querySelector('#sql-cancel').hidden"), 'cancellation response');
  const cancellationMessage = await evaluate("document.querySelector('#sql-error').textContent");
  assert.equal(cancellationMessage, 'Execution was cancelled.',
    await evaluate("document.querySelector('#sql-history-list').textContent"));
  await waitFor(() => evaluate(`[...document.querySelectorAll('#sql-history-list li')].some(li=>li.textContent.includes('cancelled'))`),
    'cancelled query history');
  await type(dialect.recovery);
  await evaluate("document.querySelector('#sql-workspace-form').requestSubmit()");
  await waitFor(() => evaluate("document.querySelector('#sql-results tbody td')?.textContent==='42'"), 'query after cancellation');
  console.log('PASS '+dialect.name+' editor completion, formatting, current execution, CSV export and cancellation history');
} finally {
  if (browser) await browser.closeGracefully();
  await rm(profile, {recursive: true, force: true});
}
