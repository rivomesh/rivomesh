import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {test} from 'node:test';
import {JSDOM} from 'jsdom';

const resources = new URL('../../runtime/src/main/resources/console/', import.meta.url);
const [html, script, ...jdbcProfiles] = await Promise.all([
  readFile(new URL('index.html', resources), 'utf8'),
  readFile(new URL('configuration-editor.js', resources), 'utf8'),
  ...['mysql', 'postgresql', 'tidb', 'oracle', 'opengauss', 'gaussdb'].map(product => readFile(new URL(
    '../../connectors/products/relational/' + product + '/compatibility/console/jdbc-wizard-v1.json', import.meta.url), 'utf8'))
]);
const configuration = '/tasks/editable/configuration';
const bindings = configuration + '/connections';
const firstPage = '/connections?limit=50';

function entry(id, product, roles, revision = 'rev-' + id) {
  return {id, revision, name: id, product, credentialConfigured: true, roles: Object.fromEntries(roles.map(role => [role, {}]))};
}

function fixture(context, taskConfig, catalog, options = {}) {
  const dom = new JSDOM(html, {runScripts: 'outside-only'});
  const {window} = dom;
  const {document} = window;
  const dictionaries = {en: {}, zh: {}};
  const calls = [];
  const notices = [];
  const task = {id: 'editable', desired: options.running ? 'RUNNING' : 'STOPPED',
    workerState: options.running ? 'RUNNING' : 'STOPPED'};
  const ui = {window, document, calls, notices, task, language: 'en'};
  let request = 0;
  window.HTMLDialogElement.prototype.close = function () { this.removeAttribute('open'); };
  window.RivomeshConfiguration = {
    publicPath: path => path,
    api: async (path, args = {}) => {
      const method = args.method || 'GET';
      calls.push({path, method, headers: args.headers, body: args.body && JSON.parse(args.body)});
      if (path === configuration && method === 'GET') return {revision: 'task-revision', config: taskConfig};
      if (path === configuration + '/history') return {versions: []};
      if (Object.hasOwn(options.current ?? {}, path)) return options.current[path];
      if (path === firstPage) return {connections: catalog, next: options.next ? 'cursor & 2' : null};
      if (path === firstPage + '&after=cursor%20%26%202') return {connections: options.next};
      if (path === bindings + '/validate') return options.preview?.() ?? {changedPaths: ['/connectionBindings/targets']};
      if (path === bindings && method === 'PUT') return options.save?.() ?? {};
      if (path === configuration + '/validate') return options.configurationPreview ?? {changedPaths: ['/chunkSize']};
      if (path === configuration && method === 'PUT') return {};
      throw new Error(`Unexpected request ${method} ${path}`);
    },
    can: permission => permission === 'TASK_CONFIG' || permission === 'ACCOUNT_ADMIN' && !options.operator,
    t: key => dictionaries[ui.language][key] ?? key,
    explain: code => code,
    notify: value => notices.push(value),
    refresh: async () => {},
    requestId: () => 'request-' + ++request,
    task: () => task,
    catalogSnapshot: product => options.catalogProfiles?.[product],
    register: (zh, en) => { Object.assign(dictionaries.zh, zh); Object.assign(dictionaries.en, en); },
    showManagedDialog: dialog => dialog.setAttribute('open', ''),
    render: () => {}
  };
  window.RivomeshLegacyJdbcProfiles = Object.assign({}, ...jdbcProfiles.map(profile => JSON.parse(profile)));
  for (const profile of Object.values(window.RivomeshLegacyJdbcProfiles)) {
    window.RivomeshConfiguration.register(profile.consoleText?.zh, profile.consoleText?.en);
  }
  window.eval(script);
  context.after(() => window.close());
  return ui;
}

const binding = (id, revision, role) => ({id, revision, role});
const button = (ui, key) => ui.document.querySelector(`[data-config-i18n="${key}"]`);
const section = ui => ui.document.getElementById('configuration-bindings');
const select = (ui, key, subscription) => ui.document.querySelector(`select[data-configuration-binding="${key}"]${subscription ? `[data-configuration-subscription="${subscription}"]` : ''}`);
const choices = select => [...select.options].map(option => option.value);
const save = ui => ui.document.getElementById('configuration-save');
const poll = async check => {
  for (let i = 0; i < 40; i++) {
    if (check()) return;
    await new Promise(resolve => setTimeout(resolve, 5));
  }
  assert.fail('Timed out waiting for configuration editor');
};

function choose(ui, field, value) {
  field.value = value;
  field.dispatchEvent(new ui.window.Event('change'));
}

async function openBindings(ui) {
  await ui.window.RivomeshEditor.open(ui.task);
  assert.equal(ui.calls.some(call => call.path === firstPage), false);
  section(ui).open = true;
  await poll(() => ui.calls.some(call => call.path === firstPage));
}

test('shows the route-specific migration blocker and keeps applying disabled', async context => {
  const ui = fixture(context, {jobId: 'editable', formatVersion: 1, source: {type: 'MYSQL'}, targets: []}, [], {
    configurationPreview: {migrationRequired: true, routeCutoverBlocker: 'ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED',
      changedPaths: ['/targets/0/tableRoutes']}
  });
  await ui.window.RivomeshEditor.open(ui.task);
  ui.document.getElementById('configuration-check').click();
  await poll(() => ui.document.querySelector('#configuration-preview .callout.warning'));
  assert.equal(ui.document.querySelector('#configuration-preview .callout.warning').textContent,
    'ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED');
  assert.equal(save(ui).disabled, true);
});

test('lists matching roles and products without credentials and submits only the selected target', async context => {
  const ui = fixture(context, {
    formatVersion: 1, source: {type: 'MYSQL', password: {$rivomeshSecret: 'opaque'}},
    targets: [{id: 'one', product: 'POSTGRESQL'}, {id: 'two', product: 'OPENGAUSS'}],
    connectionBindings: {
      source: binding('retained-source', 'original-rev', 'SOURCE'),
      targets: {two: binding('retained-gauss', 'original-gauss-rev', 'SINK')}
    }
  }, [entry('mysql-source', 'MYSQL', ['SOURCE']), entry('mysql-sink', 'MYSQL', ['SINK']),
    {...entry('pg-sink', 'POSTGRESQL', ['SINK']), name: '<img src=x>', credential: 'should-not-render'},
    entry('pg-source', 'POSTGRESQL', ['SOURCE']), entry('gauss-target', 'OPENGAUSS', ['SINK']),
    entry('different-gauss-engine', 'GAUSSDB', ['SINK'])],
  {next: [entry('second-pg-sink', 'POSTGRESQL', ['SINK'])], save: () => ({requestId: 'receipt', phase: 'QUEUED'})});
  await openBindings(ui);
  assert.deepEqual(choices(select(ui, 'source')), ['', 'mysql-source']);
  assert.deepEqual(choices(select(ui, 'target', 'one')), ['', 'pg-sink']);
  assert.deepEqual(choices(select(ui, 'target', 'two')), ['', 'gauss-target']);
  assert.match(section(ui).textContent, /Current binding · retained-source · Source · Revision original-rev/);
  assert.match(section(ui).textContent, /Current binding · retained-gauss · Destination · Revision original-gauss-rev/);
  assert.match(section(ui).textContent, /<img src=x>/);
  assert.equal(section(ui).querySelector('img'), null);
  assert.doesNotMatch(section(ui).textContent, /opaque|should-not-render/);

  button(ui, 'configurationBindingMore').click();
  const target = select(ui, 'target', 'one');
  await poll(() => choices(target).includes('second-pg-sink'));
  choose(ui, target, 'second-pg-sink');
  assert.equal(save(ui).disabled, true);
  button(ui, 'configurationBindingReview').click();
  await poll(() => !save(ui).disabled);
  assert.match(save(ui).textContent, /Save connection bindings/);
  assert.match(ui.document.getElementById('configuration-preview').textContent, /\/connectionBindings\/targets/);
  save(ui).click();
  await poll(() => ui.notices.length === 1);
  const requests = ui.calls.filter(call => call.path.startsWith(bindings));
  assert.deepEqual(requests.map(call => call.method), ['POST', 'PUT']);
  assert.deepEqual(requests[0].body, {expectedRevision: 'task-revision', bindings: {
    targets: {one: binding('second-pg-sink', 'rev-second-pg-sink', 'SINK')}
  }});
  assert.deepEqual(requests[1].body, requests[0].body);
  assert.match(requests[1].headers['X-Request-ID'], /^request-/);
  assert.match(ui.notices[0], /waiting for the owner/);
});

test('requires distinct Oracle source records for an initial binding and blocks a migration-required save', async context => {
  const ui = fixture(context, {formatVersion: 1, source: {type: 'ORACLE'}, targets: []}, [
    entry('root-a', 'ORACLE', ['SOURCE']), entry('pdb-a', 'ORACLE', ['SOURCE']), entry('target-a', 'ORACLE', ['SINK'])
  ], {preview: () => ({migrationRequired: true, routeCutoverAvailable: true, changedPaths: ['/source/oracle']})});
  await openBindings(ui);
  const root = select(ui, 'oracleRoot'), pdb = select(ui, 'source');
  assert.deepEqual(choices(root), ['', 'root-a', 'pdb-a']);
  choose(ui, root, 'root-a');
  assert.equal(button(ui, 'configurationBindingReview').disabled, true);
  assert.match(section(ui).textContent, /Choose two distinct Oracle source connections/);
  choose(ui, pdb, 'root-a');
  assert.equal(button(ui, 'configurationBindingReview').disabled, true);
  choose(ui, pdb, 'pdb-a');
  assert.equal(button(ui, 'configurationBindingReview').disabled, false);
  button(ui, 'configurationBindingReview').click();
  await poll(() => /migration plan/.test(ui.document.getElementById('configuration-preview').textContent));
  assert.equal(save(ui).disabled, true);
  assert.deepEqual(ui.calls.find(call => call.path === bindings + '/validate').body.bindings, {
    source: binding('pdb-a', 'rev-pdb-a', 'SOURCE'), oracleRoot: binding('root-a', 'rev-root-a', 'SOURCE')
  });
  assert.equal(ui.calls.some(call => call.method === 'PUT'), false);
});

test('offers an explicit openGauss profile only for the existing destination URL', async context => {
  const endpoint = 'jdbc:postgresql://gauss.example:5432/current';
  const ui = fixture(context, {formatVersion: 1, source: {type: 'MYSQL'}, targets: [
    {id: 'gauss', product: 'GAUSS', url: endpoint, metadataSchema: 'control'}
  ]}, [
    {...entry('current', 'OPENGAUSS', ['SINK']), endpoint},
    {...entry('other-db', 'OPENGAUSS', ['SINK']), endpoint: endpoint + '-other'},
    {...entry('distributed', 'GAUSSDB', ['SINK']), endpoint},
    {...entry('disabled-role', 'OPENGAUSS', ['SOURCE']), endpoint},
  ], {preview: () => ({changedPaths: ['/targets/0/product', '/connectionBindings/targets/gauss']})});

  await openBindings(ui);
  const target = select(ui, 'target', 'gauss');
  assert.deepEqual(choices(target), ['', 'current']);
  assert.match(target.options[1].textContent, /Switch to the openGauss profile/);
  choose(ui, target, 'current');
  assert.equal(save(ui).disabled, true);
  button(ui, 'configurationBindingReview').click();
  await poll(() => !save(ui).disabled);
  assert.match(ui.document.getElementById('configuration-preview').textContent, /openGauss engine verified/);
  save(ui).click();
  await poll(() => ui.notices.length === 1);
  const requests = ui.calls.filter(call => call.path.startsWith(bindings));
  assert.deepEqual(requests.map(call => call.method), ['POST', 'PUT']);
  assert.deepEqual(requests[0].body, {expectedRevision: 'task-revision', bindings: {
    targets: {gauss: binding('current', 'rev-current', 'SINK')}
  }});
  assert.deepEqual(requests[1].body, requests[0].body);
});

test('catalog sources and MySQL-compatible journal bindings can be selected independently', async context => {
  const ui = fixture(context, {
    formatVersion: 1, source: {type: 'CLICKHOUSE'}, targets: [],
    journal: {mode: 'EXTERNAL', product: 'TIDB', namespace: 'pipeline_log'},
    connectionBindings: {source: binding('old-source', 'source-pin', 'SOURCE'),
      journal: binding('old-journal', 'journal-pin', 'SINK')}
  }, [entry('new-source', 'CLICKHOUSE', ['SOURCE']), entry('clickhouse-sink', 'CLICKHOUSE', ['SINK']),
    entry('tidb-query', 'TIDB', ['SQL']), entry('new-journal', 'TIDB', ['SINK'])],
  {catalogProfiles: {CLICKHOUSE: {browseProfile: 'LOCAL_CLICKHOUSE', endpointPrefix: 'https://'}}});

  await openBindings(ui);
  const source = select(ui, 'source'), journal = select(ui, 'journal');
  assert.deepEqual(choices(source), ['', 'new-source']);
  assert.deepEqual(choices(journal), ['', 'new-journal']);
  choose(ui, source, 'new-source');
  choose(ui, journal, 'new-journal');
  button(ui, 'configurationBindingReview').click();
  await poll(() => !save(ui).disabled);
  assert.deepEqual(ui.calls.find(call => call.path === bindings + '/validate').body.bindings, {
    source: binding('new-source', 'rev-new-source', 'SOURCE'),
    journal: binding('new-journal', 'rev-new-journal', 'SINK')
  });
});

test('an Oracle source replacement retains the existing root reference and can be re-previewed independently', async context => {
  const ui = fixture(context, {formatVersion: 1, source: {type: 'ORACLE'}, targets: [], connectionBindings: {
    source: binding('pdb-old', 'old-pdb-revision', 'SOURCE'), oracleRoot: binding('root-retained', 'old-root-revision', 'SOURCE')
  }}, [entry('root-retained', 'ORACLE', ['SOURCE']), entry('pdb-new', 'ORACLE', ['SOURCE'])]);
  await openBindings(ui);
  const pdb = select(ui, 'source');
  choose(ui, pdb, 'root-retained');
  assert.equal(button(ui, 'configurationBindingReview').disabled, true);
  choose(ui, pdb, 'pdb-new');
  button(ui, 'configurationBindingReview').click();
  await poll(() => !save(ui).disabled);
  assert.deepEqual(ui.calls.find(call => call.path === bindings + '/validate').body.bindings, {
    source: binding('pdb-new', 'rev-pdb-new', 'SOURCE')
  });

  const chunk = ui.document.querySelector('[data-configuration-number=chunkSize]');
  chunk.value = '101';
  chunk.dispatchEvent(new ui.window.Event('input'));
  assert.equal(pdb.disabled, true);
  assert.equal(save(ui).disabled, true);
  assert.match(section(ui).textContent, /Save or discard the current task configuration edits/);
  ui.document.getElementById('configuration-check').click();
  await poll(() => !save(ui).disabled);
  assert.equal(save(ui).textContent, 'Save new revision');
  save(ui).click();
  await poll(() => ui.notices.length === 1);
  const put = ui.calls.find(call => call.method === 'PUT');
  assert.equal(put.path, configuration);
  assert.equal(put.body.config.chunkSize, 101);
  assert.equal(put.body.config.connectionBindings.oracleRoot.revision, 'old-root-revision');
});

test('connection controls require administer access and a stopped or paused Worker', async context => {
  const config = {formatVersion: 1, source: {type: 'MYSQL'}, targets: []};
  const unauthorized = fixture(context, config, [], {operator: true});
  await unauthorized.window.RivomeshEditor.open(unauthorized.task);
  assert.equal(section(unauthorized).classList.contains('hidden'), true);
  assert.equal(unauthorized.calls.some(call => call.path === firstPage), false);

  const running = fixture(context, config, [entry('mysql-source', 'MYSQL', ['SOURCE'])], {running: true});
  await running.window.RivomeshEditor.open(running.task);
  section(running).open = true;
  assert.equal(button(running, 'configurationBindingLoad').disabled, true);
  assert.equal(select(running, 'source').disabled, true);
  running.task.desired = 'PAUSED';
  running.task.workerState = 'PAUSED';
  running.language = 'zh';
  running.window.RivomeshEditor.translate();
  assert.equal(button(running, 'configurationBindingLoad').disabled, false);
  button(running, 'configurationBindingLoad').click();
  await poll(() => !select(running, 'source').disabled);
  assert.match(section(running).querySelector('summary').textContent, /已保存的连接/);
  assert.match(select(running, 'source').textContent, /源 · 修订 rev-mysql-source/);
});

test('bound source and broker credentials stay out of the task form while runtime edits preserve references',async context=>{
 const original={formatVersion:1,source:{type:'ORACLE',oracle:{
  root:{username:'capture-admin',password:{$rivomeshSecret:'root-reference'}},
  pdb:{username:'capture-app',password:{$rivomeshSecret:'pdb-reference'}}
 }}, targets:[{id:'sink',product:'PULSAR',username:'saved-broker',messaging:{token:{$rivomeshSecret:'token-reference'}}}],
 connectionBindings:{source:binding('oracle-pdb','r1','SOURCE'),oracleRoot:binding('oracle-root','r2','SOURCE'),
  targets:{sink:binding('pulsar-sink','r3','SINK')}}};
 const ui=fixture(context,original,[]);
 await ui.window.RivomeshEditor.open(ui.task);
 const fields=ui.document.getElementById('configuration-fields');
 assert.equal(fields.querySelector('[data-configuration-secret], [data-configuration-path$=".username"]'),null);
 assert.deepEqual([...fields.querySelectorAll('.configuration-bound-account code')].map(node=>node.textContent),
  ['oracle-root','oracle-pdb','pulsar-sink']);
 const chunk=fields.querySelector('[data-configuration-number=chunkSize]');
 chunk.value='512';chunk.dispatchEvent(new ui.window.Event('input'));
 ui.document.getElementById('configuration-check').click();
 await poll(()=>!save(ui).disabled);
 const submitted=ui.calls.find(call=>call.path===configuration+'/validate').body.config;
 assert.deepEqual(submitted.connectionBindings,original.connectionBindings);
 assert.deepEqual(submitted.targets[0].messaging.token,original.targets[0].messaging.token);
 assert.equal(submitted.chunkSize,512);
});


test('compares pinned and current revisions and reviews a newer binding without saving it', async context => {
  const config = {formatVersion: 1, source: {type: 'MYSQL'}, targets: [{id: 'warehouse', product: 'POSTGRESQL'}],
    connectionBindings: {source: binding('mysql', 'source-pin', 'SOURCE'),
      targets: {warehouse: binding('pg', 'older-target-pin', 'SINK')}}};
  const current = {'/connections/mysql': entry('mysql', 'MYSQL', ['SOURCE'], 'source-pin'),
    '/connections/pg': entry('pg', 'POSTGRESQL', ['SINK'], 'newer-target-pin')};
  const ui = fixture(context, config, Object.values(current), {current});
  await ui.window.RivomeshEditor.open(ui.task, 'bindings');
  await poll(() => !ui.document.querySelector('[data-preview-connection-revision=warehouse]').disabled);
  const details = ui.document.querySelector('.configuration-revisions');
  assert.match(details.textContent, /older-target-pin/);
  assert.match(details.textContent, /newer-target-pin/);
  assert.equal(details.querySelectorAll('[data-preview-connection-revision]').length, 1);
  ui.document.querySelector('[data-preview-connection-revision=warehouse]').click();
  await poll(() => !save(ui).disabled);
  const requests = ui.calls.filter(call => call.path.startsWith(bindings));
  assert.deepEqual(requests.map(call => call.method), ['POST']);
  assert.deepEqual(requests[0].body, {expectedRevision: 'task-revision',
    bindings: {targets: {warehouse: binding('pg', 'newer-target-pin', 'SINK')}}});
  assert.equal(config.connectionBindings.targets.warehouse.revision, 'older-target-pin');

  const running = fixture(context, config, Object.values(current), {current, running: true});
  await running.window.RivomeshEditor.open(running.task, 'bindings');
  const runningAction = running.document.querySelector('[data-preview-connection-revision=warehouse]');
  assert.equal(runningAction.disabled, true);
  assert.match(runningAction.title, /Stop or pause/);
  assert.match(runningAction.parentElement.textContent, /Stop or pause/);
  assert.equal(running.calls.some(call => call.path.startsWith(bindings)), false);
});
