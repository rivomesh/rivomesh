import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {test} from 'node:test';
import {JSDOM} from 'jsdom';

const script = await readFile(new URL('../../runtime/src/main/resources/console/connection-batch.js', import.meta.url), 'utf8');
const reference = (id, revision, role) => ({id, revision, role});
const retained = reference('retained', 'other-rev', 'SINK');

function error(status, code) {
  return Object.assign(new Error(code), {status, code});
}

function flow(id, profile = 'source', desired = 'STOPPED') {
  const pins = profile === 'source' ? {source: reference('shared', 'old', 'SOURCE'), targets: {retained}}
    : {targets: {selected: reference('shared', 'old', 'SINK'), retained}};
  return {id, desired, workerState: desired, operations: [], revision: id + '-r1',
    config: {source: {type: 'MYSQL'}, targets: [{id: 'selected'}, {id: 'retained'}], connectionBindings: pins}};
}

function fixture(context, tasks, options = {}) {
  const dom = new JSDOM('<!doctype html><body></body>', {runScripts: 'outside-only'});
  const {window} = dom;
  const document = window.document;
  const calls = [], messages = {}, receipts = new Map();
  const active = {id: 'shared', revision: 'latest', roles: {SOURCE: {}, SINK: {}}};
  const flows = new Map(tasks.map(task => [task.id, task]));
  let counter = 0;
  window.HTMLDialogElement.prototype.close = function () { this.removeAttribute('open'); };
  window.RivomeshConfiguration = {
    can: () => !options.viewer, t: key => messages[key] ?? key, explain: code => code,
    register: (_, en) => Object.assign(messages, en), tasks: () => options.listed ?? [...flows.keys()],
    session: () => ({ratisTaskCommands: Boolean(options.ratis)}), requestId: () => 'request-' + ++counter,
    layoutDialog: (dialog, heading, close, elements, actions) => dialog.append(heading, close, ...elements, actions),
    showManagedDialog: dialog => dialog.setAttribute('open', ''), refresh: async () => {},
    api: async (path, args = {}) => {
      const method = args.method ?? 'GET';
      const call = {path, method, request: args.headers?.['X-Request-ID'], body: args.body && JSON.parse(args.body)};
      calls.push(call);
      if (path === '/connections/shared') return structuredClone(active);
      const [, id, end] = path.match(/^\/tasks\/([^/]+)(.*)$/) ?? [];
      const task = flows.get(id);
      if (!task) throw error(404, 'TASK_NOT_FOUND');
      if (end === '') return structuredClone(task);
      if (end === '/configuration') return {revision: task.revision, config: structuredClone(task.config)};
      if (end.startsWith('/control-commands/')) {
        const request = end.split('/').at(-1);
        const receipt = request === 'latest' ? [...receipts.values()].reverse().find(item => item.taskId === id) : receipts.get(request);
        if (!receipt) throw error(404, 'RATIS_COMMAND_RECEIPT_NOT_FOUND');
        return {...receipt};
      }
      assert.equal(call.body.expectedRevision, task.revision);
      if (end === '/configuration/connections/validate') {
        const changedPaths = call.body.bindings.source
          ? ['/connectionBindings/source/revision', '/source/password']
          : ['/connectionBindings/targets/selected/revision', '/targets/0/password'];
        return {migrationRequired: false, stateStoreChanged: false, changedPaths: options.paths?.(task) ?? changedPaths};
      }
      if (end === '/configuration/connections' && method === 'PUT') {
        if (options.ratis) {
          const receipt = {requestId: call.request, taskId: id, action: 'CONFIG_UPDATE', phase: 'QUEUED'};
          receipts.set(call.request, receipt);
          if (options.lost) throw new TypeError('Disconnected after submitting');
          return receipt;
        }
        apply(task, call);
        return task;
      }
      throw new Error('Unexpected request ' + path);
    }
  };
  window.eval(script);
  context.after(() => window.close());
  const button = key => document.querySelector(`#connection-batch-dialog [data-batch-label="connectionBatch${key}"]`);
  const status = id => document.querySelector(`[data-batch-status="${id}"]`).textContent;
  const choose = id => document.querySelector(`[data-batch-task="${id}"]`).click();
  const open = () => window.RivomeshConnectionBatch.button('shared').click();
  return {window, document, calls, flows, active, receipts, open, button, status, choose};
}

function apply(task, call) {
  const current = task.config.connectionBindings;
  for (const key of ['source', 'oracleRoot']) {
    if (call.body.bindings[key]) current[key] = call.body.bindings[key];
  }
  if (call.body.bindings.targets) Object.assign(current.targets, call.body.bindings.targets);
  task.revision += '-applied';
}

async function poll(predicate) {
  for (let i = 0; i < 60; i++) {
    if (predicate()) return;
    await new Promise(resolve => setTimeout(resolve, 3));
  }
  assert.fail('Timed out waiting for the batch controls');
}

async function select(ui, ...ids) {
  ui.open();
  await poll(() => !ui.button('Add').disabled);
  for (const id of ids) ui.choose(id);
  await poll(() => !ui.button('Preview').disabled);
}

test('previews every selected task before any writes and confirms each exact revision', async context => {
  const ui = fixture(context, [flow('first'), flow('second', 'sink', 'PAUSED'), flow('ignored')]);
  await select(ui, 'first', 'second');
  ui.button('Preview').click();
  await poll(() => !ui.button('Apply').disabled);
  assert.equal(ui.calls.some(call => call.method === 'PUT'), false);
  assert.deepEqual(ui.calls.filter(call => call.path.endsWith('/validate')).map(call => call.path), [
    '/tasks/first/configuration/connections/validate', '/tasks/second/configuration/connections/validate'
  ]);
  ui.button('Apply').click();
  await poll(() => /Saved and confirmed/.test(ui.status('second')));
  const writes = ui.calls.filter(call => call.method === 'PUT');
  assert.deepEqual(writes.map(call => call.body), [
    {expectedRevision: 'first-r1', bindings: {source: reference('shared', 'latest', 'SOURCE')}},
    {expectedRevision: 'second-r1', bindings: {targets: {selected: reference('shared', 'latest', 'SINK')}}}
  ]);
  assert.notEqual(writes[0].request, writes[1].request);
  assert.equal(ui.calls.some(call => call.path.includes('/ignored') || call.path.endsWith('/actions')), false);
  assert.deepEqual(ui.flows.get('second').config.connectionBindings.targets.retained, retained);
  ui.button('Close').click();
  ui.flows.get('first').desired = ui.flows.get('first').workerState = 'RUNNING';
  await select(ui, 'first', 'second');
  ui.button('Preview').click();
  await poll(() => /Already uses this revision/.test(ui.status('second')));
  assert.match(ui.status('first'), /Already uses this revision/);
  assert.equal(ui.button('Apply').disabled, true);
  assert.equal(ui.calls.filter(call => call.method === 'PUT').length, 2);
});

test('blocks the batch if a selected task is running or the diff changes anything besides credentials', async context => {
  const ui = fixture(context, [flow('good'), flow('running', 'source', 'RUNNING'), flow('moved')],
    {paths: task => task.id === 'moved' ? ['/source/password', '/source/postgresql/url'] : undefined});
  await select(ui, 'good', 'running', 'moved');
  ui.button('Preview').click();
  await poll(() => /connection address/.test(ui.status('moved')));
  assert.match(ui.status('good'), /Check passed/);
  assert.match(ui.status('running'), /Stop or fully pause/);
  assert.equal(ui.button('Apply').disabled, true);
  assert.equal(ui.calls.some(call => call.method === 'PUT'), false);
});

test('checks all reviewed task revisions again before sending the first write', async context => {
  const ui = fixture(context, [flow('first'), flow('second')]);
  await select(ui, 'first', 'second');
  ui.button('Preview').click();
  await poll(() => !ui.button('Apply').disabled);
  ui.flows.get('second').revision = 'new-concurrent-revision';
  ui.button('Apply').click();
  await poll(() => /revision changed/.test(ui.status('second')));
  assert.equal(ui.calls.some(call => call.method === 'PUT'), false);
});

test('reconciles Ratis acceptance after a lost response using the exact command receipt', async context => {
  const ui = fixture(context, [flow('remote')], {ratis: true, lost: true});
  await select(ui, 'remote');
  ui.button('Preview').click();
  await poll(() => !ui.button('Apply').disabled);
  ui.button('Apply').click();
  await poll(() => !ui.button('Check').disabled);
  assert.match(ui.status('remote'), /Accepted, waiting for the owner/);
  assert.equal(ui.button('Preview').disabled, true);
  const write = ui.calls.find(call => call.method === 'PUT');
  assert.ok(ui.calls.some(call => call.path === '/tasks/remote/control-commands/' + write.request));
  apply(ui.flows.get('remote'), write);
  ui.receipts.get(write.request).phase = 'SUCCEEDED';
  ui.button('Check').click();
  await poll(() => /Saved and confirmed/.test(ui.status('remote')));
  assert.equal(ui.calls.filter(call => call.method === 'PUT').length, 1);
});

test('reopens a queued Ratis task without a replay and recognizes its applied revision', async context => {
  const ui = fixture(context, [flow('remote')], {ratis: true});
  await select(ui, 'remote');
  ui.button('Preview').click();
  await poll(() => !ui.button('Apply').disabled);
  ui.button('Apply').click();
  await poll(() => !ui.button('Check').disabled);
  const write = ui.calls.find(call => call.method === 'PUT');
  ui.button('Close').click();

  await select(ui, 'remote');
  ui.button('Preview').click();
  await poll(() => /Wait for its receipt/.test(ui.status('remote')));
  assert.equal(ui.button('Apply').disabled, true);
  assert.equal(ui.calls.filter(call => call.method === 'PUT').length, 1);
  apply(ui.flows.get('remote'), write);
  ui.receipts.get(write.request).phase = 'SUCCEEDED';
  ui.button('Preview').click();
  await poll(() => /Already uses this revision/.test(ui.status('remote')));
  assert.equal(ui.calls.filter(call => call.method === 'PUT').length, 1);
});

test('requires admin and allows an explicit task ID from another page', async context => {
  const viewer = fixture(context, [flow('editable')], {viewer: true});
  assert.equal(viewer.window.RivomeshConnectionBatch.button('shared'), null);
  const ui = fixture(context, [flow('off-page')], {listed: []});
  ui.open();
  await poll(() => !ui.button('Add').disabled);
  const input = ui.document.querySelector('[data-batch-task-id]');
  input.value = 'off-page';
  ui.button('Add').click();
  assert.equal(ui.document.querySelector('[data-batch-task=off-page]').checked, false);
  ui.choose('off-page');
  ui.button('Preview').click();
  await poll(() => !ui.button('Apply').disabled);
});
