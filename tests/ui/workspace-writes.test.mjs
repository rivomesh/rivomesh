import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {test} from 'node:test';
import {JSDOM} from 'jsdom';

const script = await readFile(new URL('../../runtime/src/main/resources/console/workspace-writes.js', import.meta.url), 'utf8');
const connection = {id: 'orders', name: 'Reporting PostgreSQL', product: 'POSTGRESQL', revision: 'r1', workspaceWrites: true};
const table = {name: {schema: 'business', name: 'stock'}, key: 'id', keyType: 'BIGINT', fields: {note: 'TEXT'}};

function setup(context) {
  const dom = new JSDOM('<html lang="en"><body></body></html>', {runScripts: 'outside-only'});
  const {window} = dom, {document} = window;
  const translations = {}, requests = [];
  let actor = 'writer', profile, schemaProfile, intent, can = true;
  window.confirm = () => true;
  window.HTMLDialogElement.prototype.close = function () { this.removeAttribute('open'); };
  window.RivomeshConfiguration = {
    can: () => can, session: () => ({id: actor}),
    t: key => translations[key] ?? key, explain: key => translations[key] ?? key,
    requestId: () => 'fixture-request',
    api: async (path, options) => {
      const request = {path, method: options?.method ?? 'GET', raw: options?.body};
      requests.push(request);
      if (path.startsWith('/connections')) return {connections: [connection]};
      if (request.method === 'GET' && path.includes('/write-profile')) return profile ?? null;
      if (request.method === 'GET' && path.includes('/write-ddl-profile')) return schemaProfile ?? null;
      if (request.method === 'GET') return {intents: intent ? [intent] : []};
      if (request.method === 'PUT' && path.endsWith('/write-ddl-profile')) {
        const {column} = JSON.parse(options.body);
        return schemaProfile = {active: true, profileRevision: 'schema1', connectionRevision: 'r1', table, ddlColumn: column};
      }
      if (request.method === 'PUT') {
        profile = {active: true, profileRevision: 'p1', connectionRevision: 'r1', table};
        return profile;
      }
      if (path.endsWith('/write-ddl-intents')) {
        const column = schemaProfile.ddlColumn;
        intent = {id: 'schema-intent', state: 'PROPOSED', version: 1, proposer: actor, table,
          change: {operation: 'ADD_COLUMN', key: column.name, expected: {}, values: {[column.name]: column.type}}};
        return intent;
      }
      if (path.endsWith('/write-intents')) {
        intent = {id: 'intent1', state: 'PROPOSED', version: 1, proposer: actor, table,
          change: {operation: 'UPDATE', key: '9223372036854775807', expected: {note: 'old'}, values: {note: 'new'}}};
        return intent;
      }
      const {action} = JSON.parse(options.body);
      if (action === 'APPROVE') return intent = {...intent, version: 2, approver: actor, state: 'APPROVED'};
      if (action === 'EXECUTE') return intent = {...intent, version: 4, state: 'COMMITTED'};
      assert.fail('Unexpected API request');
    },
    register: (_zh, en) => Object.assign(translations, en),
    layoutDialog: (dialog, heading, close, sections) => dialog.append(heading, close, ...sections),
    showManagedDialog: dialog => dialog.setAttribute('open', '')
  };
  window.eval(script);
  context.after(() => window.close());
  return {window, document, requests, view: window.RivomeshWorkspaceWrites,
    grant: value => { can = value; }, user: value => { actor = value; }};
}

const label = (ui, key) => ui.document.querySelector(`[data-writing-label="${key}"]`);
const field = (ui, key) => label(ui, key).parentElement.querySelector('select, input');
const change = (ui, node, value) => { node.value = value; node.dispatchEvent(new ui.window.Event('change')); };
async function ready(predicate) {
  for (let attempt = 0; attempt < 40; attempt++) {
    if (predicate()) return;
    await new Promise(resolve => setTimeout(resolve, 5));
  }
  assert.fail('Controlled write dialog did not reach expected state');
}

test('profiles a dedicated login and lets distinct admins review and execute an exact bigint update', async context => {
  const ui = setup(context);
  ui.view.open();
  await ready(() => field(ui, 'writingConnection').options.length === 2);
  change(ui, field(ui, 'writingConnection'), 'orders');
  await ready(() => !field(ui, 'writingConnection').disabled);
  field(ui, 'writingSchema').value = 'business';
  field(ui, 'writingTable').value = 'stock';
  field(ui, 'writingKey').value = 'id';
  field(ui, 'writingColumn').value = 'note';
  field(ui, 'writingLogin').value = 'dedicated_writer';
  const password = field(ui, 'writingPassword');
  password.value = 'transient-credential';
  label(ui, 'writingSave').click();
  await ready(() => ui.document.body.textContent.includes('Writer profile ready'));
  assert.equal(password.value, '');
  assert.equal(password.type, 'password');
  assert.doesNotMatch(ui.document.body.textContent, /transient-credential/);
  assert.deepEqual(JSON.parse(ui.requests.find(request => request.method === 'PUT').raw), {
    expectedRevision: 'r1', expectedProfileRevision: null, login: 'dedicated_writer', credential: 'transient-credential',
    table: {schema: 'business', table: 'stock', key: 'id', keyType: 'BIGINT', fields: {note: 'TEXT'}}
  });

  change(ui, field(ui, 'writingOperation'), 'UPDATE');
  field(ui, 'writingInclude').click();
  field(ui, 'writingKeyValue').value = '9223372036854775807';
  field(ui, 'writingNewValue').value = 'new';
  field(ui, 'writingOldValue').value = 'old';
  label(ui, 'writingSubmit').click();
  await ready(() => ui.document.body.textContent.includes('Awaiting approval'));
  assert.match(ui.requests.find(request => request.method === 'POST').raw, /"key":9223372036854775807,/);
  assert.equal(label(ui, 'writingApprove'), null);
  assert.equal(label(ui, 'writingExecute'), null);

  ui.user('reviewer');
  ui.view.render();
  label(ui, 'writingApprove').click();
  await ready(() => ui.document.body.textContent.includes('Approved for execution by proposer'));
  assert.equal(label(ui, 'writingExecute'), null);

  ui.user('writer');
  ui.view.render();
  label(ui, 'writingExecute').click();
  await ready(() => ui.document.body.textContent.includes('Committed'));
  assert.deepEqual(ui.requests.filter(request => request.path.endsWith('/intent1')).map(request => JSON.parse(request.raw)),
    [{expectedVersion: 1, action: 'APPROVE'}, {expectedVersion: 2, action: 'EXECUTE'}]);
});

test('configures an independent schema owner and submits only the existing nullable-column profile for approval', async context => {
  const ui = setup(context);
  ui.view.open();
  await ready(() => field(ui, 'writingConnection').options.length === 2);
  change(ui, field(ui, 'writingConnection'), 'orders');
  await ready(() => !field(ui, 'writingConnection').disabled);
  change(ui, field(ui, 'writingKind'), 'DDL');
  await ready(() => !field(ui, 'writingKind').disabled);
  field(ui, 'writingSchema').value = 'business';
  field(ui, 'writingTable').value = 'stock';
  field(ui, 'writingKey').value = 'id';
  field(ui, 'writingColumn').value = 'note';
  field(ui, 'writingDdlColumn').value = 'approved_flag';
  field(ui, 'writingDdlType').value = 'BOOLEAN';
  field(ui, 'writingLogin').value = 'schema_owner';
  field(ui, 'writingPassword').value = 'schema-credential';
  label(ui, 'writingSave').click();
  await ready(() => ui.document.body.textContent.includes('Writer profile ready'));
  const profile = ui.requests.find(request => request.method === 'PUT');
  assert.match(profile.path, /write-ddl-profile$/);
  assert.deepEqual(JSON.parse(profile.raw).column, {name: 'approved_flag', type: 'BOOLEAN'});
  assert.match(ui.document.body.textContent, /approved_flag · BOOLEAN · Allows NULL/);
  label(ui, 'writingSubmit').click();
  await ready(() => ui.document.body.textContent.includes('Awaiting approval'));
  const proposal = ui.requests.find(request => request.method === 'POST');
  assert.match(proposal.path, /write-ddl-intents$/);
  assert.deepEqual(JSON.parse(proposal.raw), {expectedRevision: 'r1', expectedProfileRevision: 'schema1'});
  assert.equal(label(ui, 'writingApprove'), null);
  ui.user('reviewer');
  ui.view.render();
  label(ui, 'writingApprove').click();
  await ready(() => ui.document.body.textContent.includes('Approved for execution by proposer'));
  ui.user('writer');
  ui.view.render();
  label(ui, 'writingExecute').click();
  await ready(() => ui.document.body.textContent.includes('Committed'));
});

test('limited accounts cannot open the write workspace', context => {
  const ui = setup(context);
  ui.grant(false);
  ui.view.open();
  assert.equal(ui.document.querySelector('dialog'), null);
  assert.equal(ui.requests.length, 0);
});
