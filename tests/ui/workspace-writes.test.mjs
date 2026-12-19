import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {test} from 'node:test';
import {JSDOM} from 'jsdom';

const script = await readFile(new URL('../../runtime/src/main/resources/console/workspace-writes.js', import.meta.url), 'utf8');
const connection = {id: 'orders', name: 'Reporting PostgreSQL', product: 'POSTGRESQL', revision: 'r1', workspaceWrites: true};
const table = {name: {schema: 'business', name: 'stock'}, key: 'id', keyType: 'BIGINT', fields: {note: 'TEXT'}};

function setup(context, properties = {}, entries = null) {
  const entry = {...connection, ...properties};
  const dom = new JSDOM('<html lang="en"><body></body></html>', {runScripts: 'outside-only'});
  const {window} = dom, {document} = window;
  const translations = {}, requests = [];
  let actor = 'writer', intent, can = true, actions = [];
  const byConnection = new Map();
  let archivedConnections = [];
  let requestSequence = 0, failNextProposal = false, directState = 'COMMITTED';
  window.confirm = () => true;
  window.HTMLDialogElement.prototype.close = function close() { this.open = false; };
  window.RivomeshConfiguration = {
    can: () => can, session: () => ({id: actor}),
    workspaceWritesAvailable: () => can || actions.length > 0,
    t: key => translations[key] ?? key, explain: key => translations[key] ?? key,
    layoutDialog: (dialog, heading, close, content, actions) => {
      dialog.append(heading, close, ...content);
      if (actions) dialog.append(actions);
    },
    showManagedDialog: dialog => { dialog.open = true; },
    requestId: () => 'fixture-request-' + ++requestSequence,
    resourceApi: async (path, options) => {
      const request = {path, method: options?.method ?? 'GET', raw: options?.body, id: options?.headers?.['X-Request-ID']};
      requests.push(request);
      if (request.method === 'GET') {
        if (path.includes('/write-target?')) return {database: 'postgres', role: 'SINK', username: 'saved_account'};
        if (path.startsWith('/workspace-write-connections?')) return {connections: archivedConnections};
        assert.match(path, /\/write-intents\?/);
        const [, connectionId, query] = path.match(/\/connections\/([^/]+)\/write-intents\?(.*)$/);
        const records = byConnection.get(connectionId) ?? (intent ? [intent] : []);
        const params = new URLSearchParams(query);
        const offset = params.has('after') ? records.findIndex(record => record.id === params.get('after')) + 1 : 0;
        const intents = records.slice(offset, offset + Number(params.get('limit')));
        const next = offset + intents.length < records.length ? intents.at(-1).id : null;
        return {intents, next};
      }
      if (path.endsWith('/write-direct')) {
        const {sql, database} = JSON.parse(options.body);
        return intent = {id: 'direct1', state: directState, version: 2, proposer: actor, direct: true, affectedRows: 3,
          reviewedSql: {operation: 'UPDATE', sql, database}};
      }
      if (path.endsWith('/write-intents')) {
        if (failNextProposal) { failNextProposal = false; throw Object.assign(new Error(), {code: 'WORKSPACE_WRITE_ROUTING_TIMEOUT'}); }
        const {sql,database} = JSON.parse(options.body);
        intent = {id: 'intent1', state: 'PROPOSED', version: 1, proposer: actor,
          reviewedSql: {operation: 'UPDATE', sql, database}};
        return intent;
      }
      const {action} = JSON.parse(options.body);
      if (action === 'APPROVE') return intent = {...intent, version: 2, approver: actor, state: 'APPROVED'};
      if (action === 'EXECUTE') return intent = {...intent, version: 4, state: 'COMMITTED', affectedRows: 22};
      assert.fail('Unexpected API request');
    },
    register: (_zh, en) => Object.assign(translations, en)
  };
  window.eval(script);
  context.after(() => window.close());
  return {window, document, requests, view: window.RivomeshWorkspaceWrites,
    open: () => window.RivomeshWorkspaceWrites.open(entries ?? [{...entry, actions}]),
    history: (connectionId, records) => byConnection.set(connectionId, records),
    withArchives: entries => { archivedConnections = entries; },
    reviewSql: (sql, database) => window.RivomeshWorkspaceWrites.reviewSql({...entry, actions}, sql, database),
    grant: value => { can = value; }, user: value => { actor = value; },
    loseNextResponse: () => { failNextProposal = true; },
    submit: () => { can = false; actions = ['WORKSPACE_WRITE_SUBMIT']; },
    direct: (alsoSubmit = false) => {
      can = false;
      actions = alsoSubmit ? ['WORKSPACE_WRITE_DIRECT', 'WORKSPACE_WRITE_SUBMIT'] : ['WORKSPACE_WRITE_DIRECT'];
    },
    directState: state => { directState = state; },
    historicalFailure: () => {
      intent = {id: 'intent1', state: 'ROLLED_BACK', version: 4, proposer: 'writer',
        reviewedSql: {operation: 'INSERT', sql: 'INSERT INTO stock DEFAULT VALUES', database: 'postgres'},
        code: 'WORKSPACE_WRITE_CONSTRAINT_FAILED',
        failure: {sqlState: '23502', schema: 'public', table: 'stock', column: '<img src=x>'}};
    },
    historicalSchemaChange: () => {
      intent = {id: 'intent1', state: 'COMMITTED', version: 4, proposer: 'writer', table,
        change: {operation: 'ADD_COLUMN', key: 'legacy_flag', expected: {}, values: {legacy_flag: 'BOOLEAN'}}};
    },
    review: () => {
      can = false; actor = 'reviewer'; actions = ['WORKSPACE_WRITE_APPROVE'];
      intent = {id: 'intent1', state: 'PROPOSED', version: 1, proposer: 'writer', table,
        change: {operation: 'UPDATE', key: '1', expected: {note: 'old'}, values: {note: 'new'}}};
    }};
}

const label = (ui, key) => ui.document.querySelector(`[data-writing-label="${key}"]`);
const field = (ui, key) => label(ui, key).parentElement.querySelector('select, input');
const change = (ui, node, value) => { node.value = value; node.dispatchEvent(new ui.window.Event('change')); };
async function ready(predicate) {
  for (let attempt = 0; attempt < 40; attempt++) {
    if (predicate()) return;
    await new Promise(resolve => setTimeout(resolve, 5));
  }
  assert.fail('Controlled write panel did not reach expected state');
}

test('direct and approval paths are explicit and only the selected path runs', async context => {
  const ui = setup(context);
  ui.direct(true);
  const change = ui.reviewSql('UPDATE public.stock SET note = \'new\'');
  await ready(() => label(ui, 'writingDirect'));
  assert(label(ui, 'writingSubmit'));
  assert.match(ui.document.querySelector('.workspace-editor-preview').textContent, /saved_account/);
  assert.equal(ui.requests.filter(request => request.method === 'POST').length, 0);
  label(ui, 'writingDirect').click();
  const receipt = await change;
  assert.equal(receipt.direct, true);
  assert.equal(receipt.affectedRows, 3);
  assert.deepEqual(ui.requests.filter(request => request.method === 'POST').map(request => request.path),
    ['/v1/connections/orders/write-direct']);
  ui.open();
  await ready(() => ui.document.querySelector('[data-change-id="direct1"]'));
  assert.equal(label(ui, 'writingApprove'), null);
  assert.equal(label(ui, 'writingExecute'), null);
});

test('confirming the same direct SQL keeps its request ID while the outcome is unknown', async context => {
  const ui = setup(context);
  ui.direct();
  ui.directState('OUTCOME_UNKNOWN');
  for (let attempt = 0; attempt < 2; attempt++) {
    const result = ui.reviewSql("UPDATE public.stock SET note = 'new'");
    await ready(() => label(ui, 'writingDirect'));
    label(ui, 'writingDirect').click();
    assert.equal((await result).state, 'OUTCOME_UNKNOWN');
  }
  const executions = ui.requests.filter(request => request.path.endsWith('/write-direct'));
  assert.equal(executions.length, 2);
  assert.equal(executions[0].id, executions[1].id);
});

test('reviews exact SQL and lets the proposer execute it after a distinct approval', async context => {
  const ui = setup(context);
  ui.submit();
  const statement = "UPDATE business.stock SET note = '<b>new</b>' WHERE id <= 9223372036854775807";
  const submission = ui.reviewSql(statement, 'postgres');
  await ready(() => label(ui, 'writingSubmit'));
  assert.equal(ui.document.querySelector('pre').textContent, statement);
  assert.equal(ui.document.querySelector('pre b'), null);
  assert.equal(ui.requests.filter(request => request.method === 'POST').length, 0);
  label(ui, 'writingSubmit').click();
  await submission;
  ui.open();
  await ready(() => ui.document.body.textContent.includes('Awaiting approval'));
  assert.deepEqual(JSON.parse(ui.requests.find(request => request.method === 'POST').raw),
    {expectedRevision: 'r1', sql: statement, database: 'postgres'});
  assert.equal(label(ui, 'writingApprove'), null);
  assert.equal(label(ui, 'writingExecute'), null);

  ui.user('reviewer');
  ui.grant(true);
  ui.open();
  await ready(() => label(ui, 'writingApprove') !== null);
  label(ui, 'writingApprove').click();
  await ready(() => ui.document.body.textContent.includes('Approved for execution by proposer'));
  assert.equal(label(ui, 'writingExecute'), null);

  ui.user('writer');
  ui.submit();
  ui.open();
  await ready(() => label(ui, 'writingExecute') !== null);
  label(ui, 'writingExecute').click();
  await ready(() => ui.document.body.textContent.includes('Committed'));
  assert.match(ui.document.body.textContent, /Affected rows · 22/);
  assert.deepEqual(ui.requests.filter(request => request.path.endsWith('/intent1')).map(request => JSON.parse(request.raw)),
    [{expectedVersion: 1, action: 'APPROVE'}, {expectedVersion: 2, action: 'EXECUTE'}]);
});

test('legacy committed SQL receipts reopen from history without replaying the change', async context => {
  const ui = setup(context);
  ui.submit();
  const sql = 'UPDATE business.stock SET note = NULL WHERE id = 42';
  ui.history(connection.id, [{id: 'old1', proposer: 'writer', approver: 'reviewer', version: 4,
    state: 'COMMITTED', affectedRows: 1, reviewedSql: {operation: 'UPDATE', database: 'postgres', sql}}]);
  for (let visit = 1; visit <= 2; visit++) {
    ui.open();
    await ready(() => ui.document.querySelector('[data-change-id="old1"]'));
    const card = ui.document.querySelector('[data-change-id="old1"]');
    card.open = true;
    assert.equal(card.querySelector('pre').textContent, sql);
    assert.match(card.textContent, /Affected rows · 1/);
    assert.equal(label(ui, 'writingExecute'), null);
    ui.view.close();
    assert.equal(card.isConnected, false);
  }
  assert.equal(ui.requests.filter(request => request.path.includes('/write-intents?')).length, 2);
  assert.ok(ui.requests.every(request => request.method === 'GET'));
});

test('a rolled-back request shows its cause in the collapsed row and structured database details when opened', async context => {
  const ui = setup(context);
  ui.historicalFailure();
  ui.open();
  await ready(() => ui.document.querySelector('.workspace-change-error'));
  const card = ui.document.querySelector('.workspace-change-card');
  assert.match(card.querySelector('summary').textContent, /Rolled back.*A required column is null/s);
  assert.equal(card.open, false);
  card.open = true;
  const diagnostic = card.querySelector('.workspace-change-error');
  assert.match(diagnostic.textContent, /SQLSTATE23502.*Table.*stock.*Column.*<img src=x>/s);
  assert.match(diagnostic.textContent, /stock\.<img src=x> received NULL, violating a NOT NULL constraint \(SQLSTATE 23502\)/);
  assert.equal(diagnostic.querySelector('img'), null);
  assert(card.querySelector('.workspace-change-body pre'));
  const toolbar = ui.document.querySelector('.workspace-change-toolbar');
  assert(toolbar.querySelector('select') && toolbar.querySelector('[data-writing-label=writingRefresh]'));
});

test('shows historical schema changes inline without a separate new change form', async context => {
  const ui = setup(context);
  ui.historicalSchemaChange();
  ui.open();
  await ready(() => ui.document.body.textContent.includes('Committed · Reporting PostgreSQL · Schema change'));
  assert.match(ui.document.body.textContent, /legacy_flag · BOOLEAN · Allows NULL/);
  assert.equal(label(ui, 'writingKind'), null);
  assert.equal(ui.document.querySelector('#workspace-writes-panel').hidden, false);
  assert.equal(ui.document.querySelector('dialog').open, true);
  const card = ui.document.querySelector('[data-change-id="intent1"]');
  const summary = card.querySelector('summary');
  card.open = true;
  summary.focus();
  ui.view.render();
  assert.equal(ui.document.querySelector('[data-change-id="intent1"]'), card);
  assert.equal(card.open, true);
  assert.equal(ui.document.activeElement, summary);
  assert.ok(!ui.requests.some(request => request.path.includes('/write-ddl-')));
  ui.view.close();
  assert.equal(ui.document.querySelector('#workspace-writes-panel'), null);
});

test('limited accounts cannot open the write workspace', context => {
  const ui = setup(context);
  ui.grant(false);
  ui.open();
  assert.equal(ui.document.querySelector('#workspace-writes-panel'), null);
  assert.equal(ui.requests.length, 0);
});

test('an assigned reviewer sees only a scoped directory and can review without profile or execute controls', async context => {
  const ui = setup(context);
  ui.review();
  ui.open();
  await ready(() => label(ui, 'writingApprove') !== null);
  assert.equal(label(ui, 'writingProfile'), null);
  assert.equal(label(ui, 'writingFieldForm'), null);
  assert.equal(label(ui, 'writingKind'), null);
  assert.equal(label(ui, 'writingExecute'), null);
  label(ui, 'writingApprove').click();
  await ready(() => ui.document.body.textContent.includes('Approved for execution by proposer'));
  assert.equal(label(ui, 'writingExecute'), null);
  assert.equal(ui.requests.filter(request => request.method === 'PUT').length, 0);
});

test('a retry with the same SQL after a lost response keeps the request ID', async context => {
  const ui = setup(context);
  ui.loseNextResponse();
  ui.submit();
  const statement = "UPDATE stock SET note = 'retry-content'";
  const initial = ui.reviewSql(statement);
  await ready(() => label(ui, 'writingSubmit'));
  label(ui, 'writingSubmit').click();
  await assert.rejects(initial, {code:'WORKSPACE_WRITE_ROUTING_TIMEOUT'});
  const retry = ui.reviewSql(statement);
  await ready(() => label(ui, 'writingSubmit'));
  label(ui, 'writingSubmit').click();
  await retry;
  const attempts = ui.requests.filter(request => request.path.endsWith('/write-intents') && request.method === 'POST');
  assert.equal(attempts.length, 2);
  assert.equal(attempts[0].id, attempts[1].id);
});

test('an openGauss submitter can view records with no per-connection setup', async context => {
  const ui = setup(context, {product: 'OPENGAUSS', workspaceDdlWrites: false});
  ui.submit();
  ui.open();
  await ready(() => !field(ui, 'writingConnection').disabled);
  assert.equal(ui.document.querySelector('[role=alert]').textContent, '');
  assert.match(ui.document.body.textContent, /No change records match the filters/);
  assert.deepEqual(ui.requests.map(request => request.path), [
    '/workspace-write-connections?limit=50&archive=ARCHIVED', '/v1/connections/orders/write-intents?limit=20'
  ]);
});

test('a submission-only member can see why a granted connection does not support approved writes', async context => {
  const ui = setup(context, {workspaceWrites: false, problem: 'WORKSPACE_WRITE_PRODUCT_UNAVAILABLE'});
  ui.submit();
  ui.open();
  await ready(() => !field(ui, 'writingConnection').disabled);
  change(ui, field(ui, 'writingConnection'), 'orders');
  await ready(() => ui.document.body.textContent.includes('This connection product does not support approved writes'));
  assert.equal(label(ui, 'writingFieldForm'), null);
});

test('records open across active and archived connections in descending time order, then filter by connection', async context => {
  const other = {...connection, id: 'other', name: 'Destination'};
  const archived = {...connection, id: 'archived', name: 'Archived reporting', archivedAt: '2026-12-13'};
  const ui = setup(context, {}, [connection, other]);
  const record = (id, proposedAt, state = 'COMMITTED') => ({id, version: 1, proposedAt, state,
    proposer: 'writer', reviewedSql: {operation: 'UPDATE', database: 'postgres', sql: 'UPDATE stock SET note = 1'}});
  ui.withArchives([archived]);
  ui.history('orders', [
    record('awaiting-execution', '2026-12-13T09:00:00.000000002Z', 'APPROVED'),
    record('earliest', '2026-12-13T09:00:00Z')
  ]);
  ui.history('other', [record('latest', '2026-12-13T10:00:00Z')]);
  ui.history('archived', [record('older-archive', '2026-12-13T09:00:00.000000001Z')]);
  const ids = () => [...ui.document.querySelectorAll('[data-change-id]')].map(row => row.dataset.changeId);
  ui.open();
  await ready(() => !field(ui, 'writingConnection').disabled);
  assert.equal(field(ui, 'writingConnection').value, '');
  assert.deepEqual(ids(), ['latest', 'awaiting-execution', 'older-archive', 'earliest']);
  assert.match(ui.document.querySelector('[data-change-id="latest"] summary').textContent, /Destination/);
  change(ui, field(ui, 'writingConnection'), 'other');
  await ready(() => !field(ui, 'writingConnection').disabled);
  assert.deepEqual(ids(), ['latest']);
  change(ui, field(ui, 'writingConnection'), '');
  await ready(() => !field(ui, 'writingConnection').disabled);
  assert.deepEqual(ids(), ['latest', 'awaiting-execution', 'older-archive', 'earliest']);
});

test('the next chronological page refills only the connection whose buffer ran out', async context => {
  const ui = setup(context, {}, [connection, {...connection, id: 'other'}]);
  const record = (id, second) => ({id, proposedAt: `2026-12-13T00:00:${String(second).padStart(2, '0')}Z`,
    state: 'COMMITTED', reviewedSql: {operation: 'UPDATE', database: 'postgres', sql: 'UPDATE stock SET note = 1'}});
  ui.history('orders', Array.from({length: 22}, (_, i) => record('orders-' + i, 52 - i)));
  ui.history('other', [record('other-1', 33), record('other-2', 30)]);
  const ids = () => [...ui.document.querySelectorAll('[data-change-id]')].map(row => row.dataset.changeId);
  ui.open();
  await ready(() => !field(ui, 'writingConnection').disabled);
  assert.equal(ids().length, 20);
  label(ui, 'writingMoreIntents').click();
  await ready(() => !field(ui, 'writingConnection').disabled);
  assert.deepEqual(ids().slice(19), ['orders-19', 'other-1', 'orders-20', 'orders-21', 'other-2']);
  assert.equal(label(ui, 'writingMoreIntents').hidden, true);
  assert.equal(ui.requests.filter(request => request.path.includes('after=')).length, 1);
});
