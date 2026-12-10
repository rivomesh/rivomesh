import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {test} from 'node:test';
import {JSDOM} from 'jsdom';

const file = new URL('../../runtime/src/main/resources/console/connection-query-workspace.js', import.meta.url);
const script = await readFile(file, 'utf8');
const editorScript=await readFile(new URL('sql-editor.js',file),'utf8');
const productProfiles = Object.assign({}, ...await Promise.all(['mysql', 'sqlserver'].map(async product =>
  JSON.parse(await readFile(new URL(
    `../../connectors/products/relational/${product}/compatibility/console/jdbc-wizard-v1.json`, import.meta.url), 'utf8')))));
const endpoint = '/connections/orders';
const entry = {id: 'orders', product: 'POSTGRESQL', name: 'Orders', revision: 'connection-revision', restrictedQuery: true};
const activeProfile = {profileRevision: 'profile-revision', state: 'ACTIVE', tableCount: 1,
  connectionRevision: entry.revision, executor: 'executor-a'};
const deferred = () => {
  let resolve;
  const promise = new Promise(done => { resolve = done; });
  return {promise, resolve};
};

function setup(context, handler, admin = true, reader = false) {
  const dom = new JSDOM('<html lang="en"><body></body></html>', {runScripts: 'outside-only', url: 'http://localhost:8080/'});
  const {window} = dom, {document} = window;
  const calls = [], translations = {en: {}, 'zh-CN': {}};
  window.RivomeshLegacyJdbcProfiles = productProfiles;
  for (const profile of Object.values(productProfiles)) {
    Object.assign(translations.en, profile.consoleText?.en);
    Object.assign(translations['zh-CN'], profile.consoleText?.zh);
  }
  window.HTMLDialogElement.prototype.close = function () { this.removeAttribute('open'); };
  window.RivomeshConfiguration = {
    api: async (path, options = {}) => {
      const request = {path, method: options.method ?? 'GET', raw: options.body,
        body: options.body ? JSON.parse(options.body) : undefined};
      calls.push(request);
      if (path.includes('/query-catalog')) {
        if (path.includes('table=')) return {type:'TABLE',comment:'Orders comment',columns:[
          {name:'id',nativeType:'bigint',nullable:false},{name:'note',nativeType:'text',nullable:true}
        ],indexes:{orders_pkey:['id']}};
        return {database:'business',relations:[{schema:'public',name:'orders',columns:[{name:'id'},{name:'note'}]}]};
      }
      return handler(request);
    },
    can: permission => admin && permission === 'ACCOUNT_ADMIN' || reader && permission === 'TASK_READ',
    t: key => translations[document.documentElement.lang][key] ?? key,
    explain: key => translations[document.documentElement.lang][key] ?? key,
    requestId: () => 'request-receipt',
    register: (zh, en) => { Object.assign(translations['zh-CN'], zh); Object.assign(translations.en, en); },
    layoutDialog: (dialog, title, exit, sections, actions) => dialog.append(title, exit, ...sections, ...(actions ? [actions] : [])),
    showManagedDialog: dialog => dialog.setAttribute('open', '')
  };
  window.eval(editorScript);window.eval(script);
  context.after(() => window.close());
  const view = window.RivomeshConnectionQueryWorkspace;
  return {window, document, view, calls};
}

const labelled = (ui, key) => ui.document.querySelector(`[data-query-workspace-i18n="${key}"]`);
const field = (ui, key) => labelled(ui, key).parentElement.querySelector('input,select,textarea');
const check = async condition => {
  for (let i = 0; i < 30; i++) {
    if (condition()) return;
    await new Promise(resolve => setTimeout(resolve, 5));
  }
  assert.fail('Timed out waiting for query workspace');
};

function query(ui, parameters = '') {
  field(ui, 'queryWorkspaceSql').value = parameters
    ? 'SELECT id, secret, note FROM public.orders WHERE id = ?'
    : 'SELECT id, secret, note FROM public.orders';
  field(ui, 'queryWorkspaceParameters').value = parameters;
  labelled(ui, 'queryWorkspaceRun').click();
}

test('provisions an executor-local profile with typed redaction and clears the write-only password', async context => {
  const saving = deferred();
  const ui = setup(context, request => {
    if (request.method === 'GET') return {profile: null};
    assert.equal(request.path, endpoint + '/query-profile');
    assert.equal(request.method, 'PUT');
    return saving.promise;
  });
  ui.view.open({...entry, product: 'ORACLE', restrictedQuery: false});
  assert.equal(ui.calls.length, 0);
  ui.view.open(entry,true);
  await check(() => ui.document.body.textContent.includes('This executor has no query profile.'));
  assert.equal(ui.calls[0].path, endpoint + '/query-profile?revision=connection-revision');
  assert.equal(labelled(ui, 'queryWorkspaceRun'), null);
  assert.match(ui.document.body.textContent, /TLS trust files are optional/);
  field(ui, 'queryWorkspaceLogin').value = 'reader';
  const password = field(ui, 'queryWorkspaceCredential');
  assert.equal(password.type, 'password');
  password.value = 'new-query-password';
  field(ui, 'queryWorkspaceSchema').value = 'public';
  field(ui, 'queryWorkspaceTableName').value = 'orders';
  field(ui, 'queryWorkspaceColumn').value = 'id';
  field(ui, 'queryWorkspaceType').value = 'BIGINT';
  labelled(ui, 'queryWorkspaceAddColumn').click();
  const columns = [...ui.document.querySelectorAll('[data-query-workspace-column]')];
  columns[1].value = 'secret';
  const checkbox = columns[1].closest('.form-grid').querySelector('input[type="checkbox"]');
  checkbox.checked = true;

  labelled(ui, 'queryWorkspaceSave').click();
  await check(() => ui.calls.length === 2);
  assert.equal(password.value, '');
  assert.deepEqual(ui.calls[1].body, {expectedRevision: entry.revision, expectedProfileRevision: null,
    login: 'reader', credential: 'new-query-password', tables: [{schema: 'public', table: 'orders', columns: [
      {name: 'id', type: 'BIGINT', redacted: false}, {name: 'secret', type: 'TEXT', redacted: true}
    ]}]});
  assert.doesNotMatch(ui.document.body.textContent, /new-query-password/);
  assert.equal(ui.window.localStorage.length, 0);
  assert.equal(ui.window.sessionStorage.length, 0);
  saving.resolve({profile: activeProfile});
  await check(() => ui.document.body.textContent.includes('Query profile saved'));
});

test('renders bounded query results as text and forwards exact BIGINT parameters', async context => {
  const ui = setup(context, request => request.method === 'GET' ? {profile: activeProfile} : ({
    queryId: request.body.queryId, revision: entry.revision, executor: activeProfile.executor, observedAt: '2026-11-27T15:00:00Z',
    columns: [{name: '<b>id</b>', redacted: false}, {name: 'secret', redacted: true}, {name: 'note', redacted: false}],
    rows: [['<img src=x onerror=alert(1)>', 'should-never-render', null], ['2', null, '']], truncated: true
  }));
  ui.view.open(entry);
  await check(() => !labelled(ui, 'queryWorkspaceRun').disabled);
  query(ui, '[9223372036854775807]');
  await check(() => ui.document.querySelector('table'));
  const request = ui.calls.find(call => call.path === endpoint + '/query');
  assert.match(request.raw, /"parameters":\[9223372036854775807\]/);
  assert.match(request.body.queryId, /^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/);
  assert.equal(request.body.expectedRevision, entry.revision);
  assert.equal(request.body.limit, 20);
  assert.deepEqual([...ui.document.querySelectorAll('tbody tr:first-child td')].map(cell => cell.textContent),
    ['<img src=x onerror=alert(1)>', 'Redacted', 'NULL']);
  assert.equal(ui.document.querySelector('img,b'), null);
  assert.doesNotMatch(ui.document.body.textContent, /should-never-render/);
  assert.match(ui.document.body.textContent, /row or value-length limit/);
  ui.document.documentElement.lang = 'zh-CN';
  ui.view.render();
  assert.match(ui.document.body.textContent, /只读数据工作区.*已遮蔽/s);
});

test('opens a MySQL profile and exports only the bounded result with spreadsheet-safe text', async context => {
  const ui = setup(context, request => request.method === 'GET' ? {profile: activeProfile} : ({
    queryId: request.body.queryId, revision: entry.revision, executor: activeProfile.executor,
    columns: [{name: 'name', redacted: false}, {name: 'token', redacted: true}, {name: 'count', redacted: false}],
    rows: [['=1+1', 'private-value', '2'], ['a,b"c', null, null]],
    truncated: false
  }));
  ui.view.open({...entry, product: 'MYSQL', restrictedQuery: undefined});
  await check(() => !labelled(ui, 'queryWorkspaceRun').disabled);
  query(ui);
  await check(() => labelled(ui, 'queryWorkspaceDownload'));
  let csv;
  ui.window.URL.createObjectURL = file => {
    assert.equal(file.type, 'text/csv;charset=utf-8');
    const reader = new ui.window.FileReader();
    reader.onload = () => { csv = reader.result; };
    reader.readAsText(file);
    return 'blob:query-result';
  };
  ui.window.URL.revokeObjectURL = () => {};
  ui.window.HTMLAnchorElement.prototype.click = function () {
    assert.equal(this.download, 'rivomesh-query.csv');
  };
  labelled(ui, 'queryWorkspaceDownload').click();
  await check(() => csv);
  assert.equal(csv, `"name","token","count"\r\n"'=1+1","","2"\r\n"a,b""c","",""\r\n`);
  assert.doesNotMatch(csv, /private-value/);
});

test('opens the SQL Server connection profile with dedicated-login instructions', async context => {
  const ui = setup(context, () => ({profile: activeProfile}));
  ui.view.open({...entry, product: 'SQLSERVER', restrictedQuery: undefined},true);
  await check(() => !labelled(ui, 'queryWorkspaceSave').disabled);
  assert.match(ui.document.body.textContent, /dedicated SQL Server login and matching database user/);
  assert.equal(ui.calls[0].path, endpoint + '/query-profile?revision=connection-revision');
});

test('cancels the matching attempt and discards its late response', async context => {
  const running = deferred();
  const ui = setup(context, request => {
    if (request.method === 'GET') return {profile: activeProfile};
    if (request.path.endsWith('/cancel')) return {cancelled: true};
    return running.promise;
  });
  ui.view.open(entry);
  await check(() => !labelled(ui, 'queryWorkspaceRun').disabled);
  query(ui);
  const execute = ui.calls.find(call => call.path === endpoint + '/query');
  labelled(ui, 'queryWorkspaceCancel').click();
  await check(() => ui.document.body.textContent.includes('Query cancelled.'));
  const cancel = ui.calls.find(call => call.path === endpoint + '/query/cancel');
  assert.deepEqual(cancel.body, {expectedRevision: entry.revision, queryId: execute.body.queryId});
  running.resolve({queryId: execute.body.queryId, revision: entry.revision, executor: activeProfile.executor,
    columns: [{name: 'id', redacted: false}], rows: [['late result marker']]});
  await check(() => !labelled(ui, 'queryWorkspaceRun').disabled);
  assert.doesNotMatch(ui.document.body.textContent, /late result marker/);
  assert.equal(ui.document.querySelector('table'), null);
});

test('disables queries for stale profiles and only revokes after confirmation', async context => {
  const ui = setup(context, request => {
    if (request.method === 'GET') return {profile: {...activeProfile, state: 'STALE', connectionRevision: 'old-revision'}};
    assert.equal(request.method, 'DELETE');
    return {profile: null};
  });
  ui.view.open(entry,true);
  await check(() => ui.document.body.textContent.includes('The connection revision changed.'));
  assert.equal(labelled(ui, 'queryWorkspaceRun'), null);
  labelled(ui, 'queryWorkspaceRevoke').click();
  assert.equal(ui.calls.length, 1);
  labelled(ui, 'queryWorkspaceConfirmRevoke').click();
  await check(() => ui.document.body.textContent.includes('Query profile revoked.'));
  assert.deepEqual(ui.calls[1].body, {expectedRevision: entry.revision, expectedProfileRevision: activeProfile.profileRevision});
  assert.equal(labelled(ui, 'queryWorkspaceRun'), null);

  const unauthorized = setup(context, () => assert.fail('Unauthorized request reached the API'), false);
  unauthorized.view.open(entry);
  assert.equal(unauthorized.document.querySelector('dialog'), null);
});


test('query workspace discovers authorized objects and generates a bounded SELECT without credential fields', async context => {
  const ui = setup(context, () => ({profile: activeProfile}));
  ui.view.open(entry);
  await check(() => ui.document.querySelector('.query-catalog li button'));
  assert.equal(ui.document.querySelector('input[type=password]'), null);
  ui.document.querySelector('.query-catalog li button').click();
  await check(() => labelled(ui, 'queryWorkspaceGenerate'));
  assert.match(ui.document.querySelector('.query-catalog').textContent, /orders_pkey · id/);
  labelled(ui, 'queryWorkspaceGenerate').click();
  assert.equal(field(ui, 'queryWorkspaceSql').value, 'SELECT id, note FROM public.orders');
  const sql = field(ui, 'queryWorkspaceSql');
  sql.value = 'SELECT no';
  sql.setSelectionRange(sql.value.length, sql.value.length);
  sql.dispatchEvent(new ui.window.Event('input',{bubbles:true}));
  const choice=ui.document.querySelector('#restricted-sql-completions [role=option]');
  assert.equal(choice.textContent,'note');
  sql.dispatchEvent(new ui.window.KeyboardEvent('keydown',{key:'Tab',bubbles:true,cancelable:true}));
  assert.equal(sql.value, 'SELECT note');
  assert.equal(ui.calls[2].path, endpoint+'/query-catalog?revision=connection-revision&schema=public&table=orders');
});

test('read-only users load only scoped query history and a denied refresh clears the displayed history', async context => {
  let revoked = false;
  const path = endpoint + '/query/history?revision=connection-revision&profileRevision=profile-revision';
  const ui = setup(context, request => {
    if (request.path === path) {
      if (revoked) throw Object.assign(new Error('Forbidden'), {code: 'FORBIDDEN'});
      return {entries: [{at: '2026-12-09T01:02:03Z', statement: 'SELECT ? FROM ?', outcome: 'READ',
        elapsedMillis: 17, returnedRows: 2}]};
    }
    assert.equal(request.path, endpoint + '/query-profile?revision=connection-revision');
    return {profile: activeProfile};
  }, false, true);
  ui.view.open(entry);
  await check(() => !labelled(ui, 'queryWorkspaceRun').disabled);
  const history = ui.document.querySelector('.restricted-query-history');
  assert.equal(ui.calls.some(call => call.path === path), false);
  labelled(ui, 'queryWorkspaceHistory').click();
  await check(() => history.querySelector('code')?.textContent === 'SELECT ? FROM ?');
  assert.match(history.textContent, /17 ms/);
  revoked = true;
  labelled(ui, 'queryWorkspaceHistoryRefresh').click();
  await check(() => history.hidden && labelled(ui, 'queryWorkspaceRun').disabled);
  assert.equal(history.querySelector('code'), null);
});
