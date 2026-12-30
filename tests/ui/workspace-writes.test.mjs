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
    assert.match(card.textContent, /retry only the read/);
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

test('row drafts use stable handles, merge edits, preserve NULL, undo and drop transient inserts',async()=>{
 const dom=new JSDOM('',{runScripts:'outside-only'});
 try{
  const w=dom.window;
  w.eval(await readFile(new URL('../../runtime/src/main/resources/console/workspace-drafts.js',import.meta.url),'utf8'));
  const input={references:{result:'r',rows:['first','second']},origin:{columns:[
   {ordinal:0,jdbcType:-5,key:true,writable:false},{ordinal:1,jdbcType:12,writable:true}
  ]},rows:[['9223372036854775807','a'],['2','b']]};
  const draft=w.RivomeshWorkspaceDraft(input);
  const restricted=w.RivomeshWorkspaceDraft({...input,origin:{columns:[
    input.origin.columns[0],{ordinal:1,jdbcType:12,writable:false,insertOnly:true}
  ]}});
  assert.throws(()=>restricted.set('first',1,'forbidden'));
  const inserted=restricted.insert();
  restricted.set(inserted,1,'allowed');
  assert.equal(restricted.read(inserted,1),'allowed');
  input.rows.reverse();
  draft.set('first',1,null);
  assert.equal(draft.read('first',1),null);
  draft.set('first',1,'');
  assert.equal(draft.snapshot().changes.length,1);
  draft.remove('first');
  assert.equal(draft.snapshot().changes[0].action,'DELETE');
  draft.undo();
  assert.equal(draft.read('first',1),'');
  draft.set('first',1,'a');
  assert.equal(draft.snapshot().changes.length,0);
  assert.throws(()=>draft.set('first',0,'3'));
  assert.throws(()=>draft.set('forged',1,'x'));
  const id=draft.insert();
  assert.equal(draft.read(id,1),undefined);
  draft.set(id,0,'9223372036854775807');
  assert.equal(draft.read(id,0),'9223372036854775807');
  assert.throws(()=>draft.set(id,0,'9223372036854775808'));
  draft.remove(id);
  assert.equal(draft.snapshot().changes.length,0);
  draft.undo();
  assert.equal(draft.snapshot().changes[0].temporaryId,id);
  for(let i=1;i<16;i++)draft.insert();
  const full=draft.snapshot();
  assert.throws(()=>draft.insert());
  assert.throws(()=>draft.removeMany(['first','second',id]));
  assert.deepEqual(draft.snapshot(),full);
  draft.removeMany(['first',id]);
  assert.equal(draft.snapshot().changes.length,16);
  assert.equal(draft.snapshot().changes.at(-1).action,'DELETE');
  draft.undo();
  assert.deepEqual(draft.snapshot().changes,full.changes);
  const limited={...input,truncated:true,moreRows:true};
  assert.doesNotThrow(()=>w.RivomeshWorkspaceDraft(limited));
  for(const unsafe of [{moreRows:false},{clipped:true},{truncatedCells:[{row:0,column:1}]},{redactedColumns:[1]}])
   assert.throws(()=>w.RivomeshWorkspaceDraft({...limited,...unsafe}));
  assert.throws(()=>w.RivomeshWorkspaceDraft({...input,truncated:true}));
  assert.throws(()=>w.RivomeshWorkspaceDraft({...input,truncatedCells:[{row:0,column:1}]}));
  assert.throws(()=>w.RivomeshWorkspaceDraft({...input,redactedColumns:[1]}));
  for(const incomplete of [['2'],['2',undefined],['2',,],['2',3]]){
   assert.throws(()=>w.RivomeshWorkspaceDraft({...input,rows:[incomplete,input.rows[1]]}));
  }
  const blank=w.RivomeshWorkspaceDraft(input);
  const temp=blank.insert();
  blank.set(temp,0,'7');
  for(const value of ['',null,undefined]){
   blank.set(temp,1,value);
   const fields=JSON.parse(JSON.stringify(blank.snapshot())).changes[0].fields;
   assert.equal(fields.length,value===undefined?1:2);
   assert.equal(fields.find(item=>item.ordinal===1)?.value,value);
   assert.equal(blank.read(temp,1),value);
  }
  const typed=w.RivomeshWorkspaceDraft({references:{result:'r',rows:['first']},
   rows:[['1','{}','创建人']],origin:{columns:[input.origin.columns[0],
    {ordinal:1,jdbcType:-1,writable:true},{ordinal:2,jdbcType:-9,writable:true}]}});
  assert.throws(()=>typed.set('first',1,'{bad'));
  typed.set('first',1,'{"id":9223372036854775807}');
  typed.set('first',2,'修改人');
  assert.equal(typed.read('first',1),'{"id":9223372036854775807}');
  assert.equal(typed.read('first',2),'修改人');
  const decimal=w.RivomeshWorkspaceDraft({...input,origin:{columns:[input.origin.columns[0],
   {ordinal:1,jdbcType:3,writable:true}]}});
  assert.throws(()=>decimal.set('first',1,'1000000000000000.000000001'));
 }finally{dom.window.close();}
});

test('draft dialog previews parameters, invalidates a late preview and clears on revocation',async()=>{
 const dom=new JSDOM('<html lang="en"><body></body></html>',{runScripts:'outside-only'});
 try{
  const w=dom.window;
  w.eval(await readFile(new URL('../../runtime/src/main/resources/console/workspace-drafts.js',import.meta.url),'utf8'));
  const input={references:{result:'r',rows:['row','other']},origin:{columns:[
   {ordinal:0,name:'id',jdbcType:-5,key:true,writable:false},{ordinal:1,name:'note',jdbcType:12,writable:true}
  ]},columns:['id','note'],rows:[['9223372036854775807','old'],['9223372036854775806','earlier']]};
  const controller=new w.AbortController();
  let finish,payload;
  const dialog=w.RivomeshDraftDialog(input,{signal:controller.signal,row:0,column:1,
   show:d=>{d.open=true;d.close=()=>{d.open=false;d.onclose();};},
   preview:batch=>new Promise(resolve=>{payload=batch;finish=()=>resolve({lines:[{...batch.changes[0],
    before:[],after:batch.changes[0].fields,statement:{template:'UPDATE ONLY',parameters:batch.changes[0].fields}}]});})});
  const click=label=>[...dialog.querySelectorAll('button')].find(b=>b.textContent===label).click();
  dialog.querySelector('[aria-label=note]').value='new';
  click('Apply');click('Save and preview SQL');
  assert.equal(payload.changes[0].row,'row');
  click('Undo');finish();await Promise.resolve();await Promise.resolve();
  assert.doesNotMatch(dialog.textContent,/UPDATE ONLY/);
  const copied=new w.Event('copy',{cancelable:true});
  let plain;
  copied.clipboardData={setData:(type,value)=>{plain=value;}};
  dialog.querySelectorAll('tbody td')[2].dispatchEvent(copied);
  assert.equal(plain,'old');
  click('id');
  assert.equal(dialog.querySelectorAll('tbody td')[1].textContent,'"9223372036854775806"');
  dialog.querySelectorAll('tbody td')[2].dispatchEvent(new w.MouseEvent('dblclick',{bubbles:true}));
  assert.ok(dialog.querySelector('[aria-label=note]'));
  click('Cancel');
  dialog.querySelectorAll('tbody td')[2].dispatchEvent(new w.KeyboardEvent('keydown',{key:'F2'}));
  click('NULL');click('Save and preview SQL');finish();await new Promise(resolve=>setTimeout(resolve,0));
  assert.match(dialog.textContent,/UPDATE ONLY/);
  assert.equal(payload.changes[0].fields[0].value,null);
  assert.equal(payload.changes[0].row,'other');
  click('Paste rows');
  const area=dialog.querySelector('textarea');
  area.value='1\talpha\n1\tbeta';
  click('Add to draft');
  assert.match(dialog.textContent,/Row 2/);
  click('Close');click('Keep editing');
  assert.equal(dialog.querySelector('textarea').value,'1\talpha\n1\tbeta');
  assert.equal(dialog.querySelectorAll('tbody tr').length,2);
  area.value='1\talpha\n2\tbeta';
  click('Add to draft');
  assert.equal(dialog.querySelectorAll('tbody tr').length,4);
  dialog.querySelector('tbody input').click();
  const filter=dialog.querySelector('[type=search]');
  filter.value='beta';filter.dispatchEvent(new w.Event('input'));
  assert.match(dialog.textContent,/1 \/ 4 rows · all changes 3/);
  click('Delete selected');
  click('Undo');
  assert.match(dialog.textContent,/0 \/ 2 rows · all changes 1/);
  controller.abort();
  assert.equal(dialog.isConnected,false);
 }finally{dom.window.close();}
});

test('tabular paste validates every row before changing drafts and undo removes the entire paste',async()=>{
 const dom=new JSDOM('',{runScripts:'outside-only'});
 try{
  const w=dom.window;
  w.eval(await readFile(new URL('../../runtime/src/main/resources/console/workspace-drafts.js',import.meta.url),'utf8'));
  const model=w.RivomeshWorkspaceDraft({references:{result:'result',rows:['first']},rows:[['1','a']],
    origin:{columns:[{ordinal:0,key:true,jdbcType:-5},{ordinal:1,writable:true,jdbcType:12}]}});
  model.set('first',1,'keep');
  const state=JSON.stringify(model.snapshot());
  for(const text of ['2\ta\ninvalid\tbad','2\ta\n2\tb','2\ta\n1\tb','2\ta\n3','2\ta\n9223372036854775808\tb']){
   assert.throws(()=>model.paste(text),e=>e.row===2);
   assert.equal(JSON.stringify(model.snapshot()),state);
  }
  assert.throws(()=>model.paste(Array.from({length:200},(_,n)=>(2+n)+'\tx').join('\n')));
  model.paste('2\t\r\n9223372036854775807\tNULL\r\n');
  const lines=model.snapshot().changes;
  assert.equal(lines.length,3);
  assert.equal(lines[1].fields[1].value,'');
  assert.equal(lines[2].fields[1].value,'NULL');
  model.undo();
  assert.equal(model.snapshot().changes.length,1);
  assert.equal(model.read('first',1),'keep');
 }finally{dom.window.close();}
});

test('plan history shows the database, immutable version and literal reason', async context => {
  const ui = setup(context);
  const row = {operation:'INSERT',key:'1',values:{note:'abc'},expected:{}};
  ui.history(connection.id,[{id:'grid1',version:1,proposer:'writer',state:'COMMITTED',change:row,rows:[row],
    table:{name:{schema:'business',name:'stock'}},plan:{database:'orders_db',planId:'plan-1',version:3,reason:'<em>approved</em>'}}]);
  ui.open();
  await ready(()=>ui.document.querySelector('[data-change-id="grid1"]'));
  const card=ui.document.querySelector('[data-change-id="grid1"]');
  assert.match(card.textContent,/orders_db · plan-1 · v3/);
  assert.match(card.textContent,/Reason · <em>approved<\/em>/);
  assert.equal(card.querySelector('em'),null);
});

test('read-only document tree expands lazily and keeps redaction, text safety and integer precision',async()=>{
  const dom=new JSDOM('',{runScripts:'outside-only'});
  try {
    const w=dom.window;
    w.eval(await readFile(new URL('../../runtime/src/main/resources/console/workspace-json.js',import.meta.url),'utf8'));
    const tree=w.RivomeshTreeView({columns:['doc','restricted','raw','partial'],redactedColumns:[1],
      rows:[['{"n":{"$numberLong":"9223372036854775807"},"label":"<img>"}','secret','{"id":9223372036854775807}','{"a":']]},'hidden');
    assert.equal(tree.textContent,'#1');
    const expand=node=>{node.open=true;node.ontoggle();};
    const row=tree.querySelector('details');
    expand(row);
    assert.doesNotMatch(tree.textContent,/secret/);
    assert.match(tree.textContent,/hidden/);
    // Engines with lossless JSON support defer raw.id until that branch opens.
    const raw=[...row.querySelectorAll('details')].find(d=>d.firstElementChild.textContent==='raw (1)');
    if(raw){
      assert.doesNotMatch(tree.textContent,/9223372036854775807/);
      expand(raw);
      assert.equal(raw.querySelector('pre').textContent,'id · 9223372036854775807');
    }else{
      assert.match(tree.textContent,/9223372036854775807/);
    }
    assert.doesNotMatch(tree.textContent,/9223372036854776000/);
    expand(row.querySelector('details'));
    expand(row.querySelector('details').querySelector('details'));
    assert.match(tree.textContent,/\$numberLong/);
    assert.equal(tree.querySelector('img'),null);
    row.open=false;row.ontoggle();
    assert.equal(tree.textContent,'#1');
  }finally{dom.window.close();}
});

test('plan review only sends the allowed decision and freezes unknown outcomes',async()=>{
  const dom=new JSDOM('<html lang="en"><body></body></html>',{runScripts:'outside-only'});
  try {
    const w=dom.window;
    w.eval(await readFile(new URL('../../runtime/src/main/resources/console/workspace-drafts.js',import.meta.url),'utf8'));
    const input={references:{result:'r',rows:['row']},origin:{columns:[
      {ordinal:0,name:'id',jdbcType:-5,key:true},{ordinal:1,name:'note',jdbcType:12,writable:true}
    ]},columns:['id','note'],rows:[['1','old']]};
    const calls=[];
    const dialog=w.RivomeshDraftDialog(input,{signal:new w.AbortController().signal,row:0,column:1,
      show:d=>{d.open=true;}, requestId:()=> 'fixed_request',
      preview:async()=>({planId:'p',version:2,availableActions:['SUBMIT'],expiresAt:Date.now()+60000,lines:[
        {action:'UPDATE',before:[],after:[],statement:{template:'UPDATE ONLY',parameters:[]}}]}),
      submit:async(...args)=>{calls.push(args);throw Error('timeout');}});
    const get=text=>[...dialog.querySelectorAll('button')].find(b=>b.textContent===text);
    dialog.querySelector('[aria-label=note]').value='new';
    get('Apply').click();get('Save and preview SQL').click();
    await new Promise(resolve=>setTimeout(resolve,0));
    assert.equal(get('Execute directly'),undefined);
    const reason=dialog.querySelector('[aria-label="Reason"]');
    const confirm=get('Submit for approval');
    confirm.click();assert.equal(calls.length,0);
    reason.value='ticket';reason.dispatchEvent(new w.Event('input'));
    confirm.click();confirm.click();
    await new Promise(resolve=>setTimeout(resolve,0));
    assert.deepEqual(JSON.parse(JSON.stringify(calls)),[[{planId:'p',version:2,action:'SUBMIT',reason:'ticket'},'fixed_request']]);
    assert.match(dialog.textContent,/fixed_request/);
    assert.equal(get('Save and preview SQL').disabled,true);
    assert.equal(get('Undo').disabled,true);
    dialog.querySelectorAll('tbody td')[2].dispatchEvent(new w.MouseEvent('dblclick'));
    assert.equal(dialog.querySelector('[aria-label=note]'),null);
  }finally{dom.window.close();}
});

test('grid pages retain row identity and filter only loaded rows',async()=>{
 const dom=new JSDOM('<html lang="en"><body></body></html>',{runScripts:'outside-only'});
 try{
  const w=dom.window;
  w.eval(await readFile(new URL('../../runtime/src/main/resources/console/workspace-drafts.js',import.meta.url),'utf8'));
  const rows=Array.from({length:101},(_,i)=>[String(i),'same']);
  const input={references:{result:'r',rows:rows.map(([key])=>'row'+key)},origin:{columns:[
   {ordinal:0,name:'id',jdbcType:-5,key:true,writable:false},{ordinal:1,name:'note',jdbcType:12,writable:true}
  ]},columns:['id','note'],rows};
  const dialog=w.RivomeshDraftDialog(input,{signal:new w.AbortController().signal,row:100,column:1,
   show:d=>{d.open=true;},preview:()=>{throw Error('unexpected query');}});
  const click=name=>[...dialog.querySelectorAll('button')].find(b=>b.textContent===name).click();
  const visible=()=>dialog.querySelectorAll('tbody tr');
  assert.equal(visible().length,1);
  dialog.querySelector('[aria-label=note]').value='changed';
  click('Apply');click('Previous page');
  assert.equal(visible().length,100);
  click('note');click('note ↑');click('Next page');
  assert.match(visible()[0].textContent,/changed/);
  const filter=dialog.querySelector('input[type=search]');
  filter.value='changed';filter.dispatchEvent(new w.Event('input'));
  assert.equal(visible().length,1);
  assert.match(visible()[0].textContent,/100/);
 }finally{dom.window.close();}
});

test('grid toolbar starts a new row on an empty result and deletion waits for review',async()=>{
  const dom=new JSDOM('<html lang="en"><body></body></html>',{runScripts:'outside-only'});
  try {
    const w=dom.window;
    w.eval(await readFile(new URL('../../runtime/src/main/resources/console/workspace-drafts.js',import.meta.url),'utf8'));
    const origin={columns:[{ordinal:0,name:'id',jdbcType:-5,key:true},{ordinal:1,name:'note',jdbcType:12,writable:true}]};
    const options={signal:new w.AbortController().signal,show:d=>{d.open=true;},requestId:()=> 'id',
      submit:()=>assert.fail('Unexpected execution')};
    const empty=w.RivomeshDraftDialog({origin,columns:['id','note'],references:{result:'result',rows:[]},rows:[]},
      {...options,initialAction:'INSERT'});
    assert.equal(empty.querySelectorAll('tbody tr').length,1);
    const calls=[];
    const dialog=w.RivomeshDraftDialog({origin,columns:['id','note'],references:{result:'result',rows:['key']},rows:[['1','a']]},
      {...options,initialAction:'DELETE',preview:async draft=>{calls.push(draft);return {lines:[],availableActions:[]};}});
    const get=text=>[...dialog.querySelectorAll('button')].find(b=>b.textContent===text);
    assert.equal(get('Delete selected').disabled,true);
    dialog.querySelector('tbody input[type=checkbox]').click();
    get('Delete selected').click();
    assert.equal(calls.length,0);
    get('Save and preview SQL').click();
    await new Promise(resolve=>setTimeout(resolve,0));
    assert.equal(calls[0].changes[0].action,'DELETE');
    assert.match(dialog.textContent,/Preview only/);
    assert.equal(get('Execute directly'),undefined);
  } finally {dom.window.close();}
});

test('empty grid accepts a timestamp without timezone and enforces SMALLINT range',async()=>{
 const dom=new JSDOM('',{runScripts:'outside-only'});
 try{
  const w=dom.window;
  w.eval(await readFile(new URL('../../runtime/src/main/resources/console/workspace-drafts.js',import.meta.url),'utf8'));
  const draft=w.RivomeshWorkspaceDraft({references:{result:'r',rows:[]},rows:[],origin:{columns:[
   {ordinal:0,jdbcType:-5,key:true},{ordinal:1,jdbcType:93,writable:true},{ordinal:2,jdbcType:5,writable:true}
  ]}});
  const row=draft.insert();
  draft.set(row,0,'1');
  draft.set(row,1,'2026-12-20 11:30:00.123456');
  draft.set(row,2,'-32768');
  assert.throws(()=>draft.set(row,1,'2026-12-20T11:30:00Z'));
  assert.throws(()=>draft.set(row,2,'32768'));
  assert.equal(draft.snapshot().changes[0].fields.length,3);
 }finally{dom.window.close();}
});

test('grid drafts validate normalized scalar types for edits and paste without rewriting values',async()=>{
 const dom=new JSDOM('',{runScripts:'outside-only'});
 try{
  const w=dom.window;
  w.eval(await readFile(new URL('../../runtime/src/main/resources/console/workspace-drafts.js',import.meta.url),'utf8'));
  const cases=[
   [-6,'255','256'],[2,'9007199254740993.2100','1e5'],[16,'true','yes'],
   [91,'2024-02-29','2025-02-29'],[92,'23:59:59.123456','24:00:00'],
   [93,'2026-12-30 11:12:13.1234567','2026-02-30 11:12:13'],
   [2014,'2026-12-30 11:12:13+08:00','2026-12-30 11:12:13'],
   [7,'2.1e-2','1e40'],[8,'-1E+50','Infinity'],[1111,'ddeb27fb-d9a0-4624-be4d-4615062daed4','bad'],
   [-16,'{"n":9007199254740993}','{'],[-1,'[1,2]','oops'],[2003,'{"foo","bar"}'],[2005,'一段文字'],[1,'A ']
  ];
  const columns=[{ordinal:0,jdbcType:4,key:true},...cases.map(([jdbcType],i)=>({ordinal:i+1,jdbcType,writable:true}))];
  const draft=w.RivomeshWorkspaceDraft({references:{result:'r',rows:['first']},origin:{columns},
   rows:[['1',...cases.map(()=>null)]]});
  const values=cases.map(([,value])=>value);
  for(const [i,[,value,bad]] of cases.entries()){
   draft.set('first',i+1,value);
   if(bad)assert.throws(()=>draft.set('first',i+1,bad));
  }
  assert.throws(()=>draft.paste(['2',...values].join('\t')+'\n'+['3','-1',...values.slice(1)].join('\t')));
  draft.paste(['2',...values].join('\t'));
  const [update,insert]=draft.snapshot().changes;
  assert.deepEqual(Array.from(update.fields,f=>f.value),values);
  assert.deepEqual(Array.from(insert.fields,f=>f.value),['2',...values]);
 }finally{dom.window.close();}
});
