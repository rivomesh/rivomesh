import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {test} from 'node:test';
import {JSDOM} from 'jsdom';

const script = await readFile(new URL('../../runtime/src/main/resources/console/workspace-advice.js', import.meta.url), 'utf8');
const source = {id: 'source-db', name: 'Application DB', product: 'MYSQL', revision: 'r1', roles: {SOURCE: {}},
  endpoint: 'jdbc:mysql://sensitive.internal/sensitive_db', credential: 'hidden-value'};
const sink = {id: 'sink-db', name: 'Reporting DB', product: 'POSTGRESQL', revision: 'r2', roles: {SINK: {}}};
const draft = {syncMode: 'SNAPSHOT_AND_INCREMENTAL', businessStructurePolicy: 'USE_EXISTING'};
const adviceRoute = '/v1/workspace/advice';

function setup(context, provider, available = true) {
  const dom = new JSDOM('<html lang="en"><body></body></html>', {runScripts: 'outside-only'});
  const {window} = dom, {document} = window;
  const translations = {}, requests = [];
  window.HTMLDialogElement.prototype.close = function () { this.removeAttribute('open'); };
  window.RivomeshConfiguration = {
    can: () => true,
    t: key => translations[key] ?? key, explain: key => translations[key] ?? key,
    api: async (path, options) => {
      requests.push({path, body: options?.body && JSON.parse(options.body)});
      if (path.startsWith('/connections')) return {connections: [source, sink]};
      if (!options) return {available};
      return provider();
    },
    register: (_zh, en) => Object.assign(translations, en),
    layoutDialog: (dialog, heading, close, sections, footer) => dialog.append(heading, close, ...sections, footer),
    showManagedDialog: dialog => dialog.setAttribute('open', '')
  };
  window.eval(script);
  context.after(() => window.close());
  return {view: window.RivomeshWorkspaceAdvice, document, requests};
}

const byKey = (ui, key) => ui.document.querySelector(`[data-advice-label="${key}"]`);
const field = (ui, key) => byKey(ui, key).parentElement.querySelector('select, input');
async function ready(predicate) {
  for (let attempt = 0; attempt < 40; attempt++) {
    if (predicate()) return;
    await new Promise(resolve => setTimeout(resolve, 5));
  }
  assert.fail('Advice dialog did not reach the expected state');
}

test('requires explicit consent to request a minimized draft, and confirmation to fill a form', async context => {
  const ui = setup(context, () => ({intent: 'DRAFT', draft, tips: ['RUN_TASK_PREFLIGHT'], diagnostics: []}));
  let filled;
  ui.view.open({source, sink, applyDraft: update => { filled = update; }});
  await ready(() => field(ui, 'adviceSource').value === 'source-db');
  const generate = byKey(ui, 'adviceGenerate');
  assert.equal(generate.disabled, true);
  generate.click();
  assert.equal(ui.requests.length, 2);

  field(ui, 'adviceStructure').value = 'EXISTING';
  field(ui, 'adviceConsent').click();
  assert.equal(generate.disabled, false);
  generate.click();
  await ready(() => !byKey(ui, 'adviceApply').hidden);
  assert.equal(filled, undefined);
  assert.equal(generate.disabled, true);
  assert.deepEqual(ui.requests[2], {path: adviceRoute, body: {
    consent: true, intent: 'DRAFT', source: {id: 'source-db', revision: 'r1'}, sink: {id: 'sink-db', revision: 'r2'},
    destinationStructure: 'EXISTING'
  }});
  assert.doesNotMatch(ui.document.body.textContent, /sensitive\.internal|hidden-value/);
  assert.match(ui.document.body.textContent, /Snapshot then continue with changes/);

  byKey(ui, 'adviceApply').click();
  assert.deepEqual(JSON.parse(JSON.stringify(filled)), {source: {id: 'source-db', revision: 'r1'},
    sink: {id: 'sink-db', revision: 'r2'}, draft});
  assert.equal(ui.document.querySelector('dialog'), null);
});

test('shows model errors and clears consent, allowing a fresh request', async context => {
  const ui = setup(context, () => { throw Object.assign(new Error('provider output'), {code: 'WORKSPACE_ADVICE_MODEL_UNAVAILABLE'}); });
  ui.view.open();
  await ready(() => field(ui, 'adviceSource').options.length === 2);
  field(ui, 'adviceSource').value = source.id;
  field(ui, 'adviceSink').value = sink.id;
  field(ui, 'adviceConsent').click();
  byKey(ui, 'adviceGenerate').click();
  await ready(() => /model is unavailable/.test(ui.document.querySelector('[role="alert"]').textContent));
  assert.equal(byKey(ui, 'adviceGenerate').disabled, true);
  assert.equal(byKey(ui, 'adviceCopy').hidden, true);
  assert.doesNotMatch(ui.document.body.textContent, /provider output/);
});

test('disables forms and skips connection loading if no model is configured', async context => {
  const ui = setup(context, () => assert.fail('Model called'), false);
  ui.view.open();
  await ready(() => /disabled/.test(ui.document.querySelector('[role="status"]').textContent));
  assert.equal(ui.requests.length, 1);
  assert.equal(ui.document.querySelector('fieldset').hidden, true);
  assert.equal(byKey(ui, 'adviceGenerate').disabled, true);
});
