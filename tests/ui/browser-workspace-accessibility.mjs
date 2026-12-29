import assert from 'node:assert/strict';
import {createServer} from 'node:http';
import {mkdtemp, readFile, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {extname, join, resolve, sep} from 'node:path';
import {launchChrome, waitFor} from './chromium.mjs';

const [binary] = process.argv.slice(2);
assert(binary, 'Usage: node tests/ui/browser-workspace-accessibility.mjs <Chrome executable>');
const assets = resolve('runtime/target/classes/console');
const profile = await mkdtemp(join(tmpdir(), 'rivomesh-workspace-a11y-'));
const route = '/api/connections/orders';
const revision = 'b9bc6d85-bc92-4316-8bd9-3d3d9784a985';
const longName = 'orders_' + 'reference_'.repeat(10) + '2026';
const longObject = 'operational_inventory_' + 'q'.repeat(38);
const longNode = 'layout-' + 'n'.repeat(56);
const statusTime = '2026-11-27T14:45:00Z';
const remoteId = 'remote-orders';
const priorAssignment = '96d90b0c-1d58-4ed9-8a84-b40797f52306';
const config = {formatVersion: 1, source: {type: 'POSTGRESQL'}, targets: [{id: longName, product: 'POSTGRESQL'}],
  connectionBindings: {source: {id: 'orders', revision, role: 'SOURCE'}}};
const entry = {id: 'orders', revision, product: 'POSTGRESQL', name: longName, status: 'UNTESTED',
  endpoint: 'jdbc:postgresql://postgres.example:5432/orders', roles: {SOURCE: {}, SINK: {}}};
const gauss = {id: 'gauss', revision, product: 'GAUSSDB', name: 'Distributed GaussDB', status: 'UNTESTED',
  endpoint: 'jdbc:postgresql://gauss.example:5432/orders', roles: {SINK: {}}};
const probeRequests = [];
const accessRequests = [];
const browseRequests = [];
const remoteMetricRequests = [];
const mappingRequests = [];
const requestedRoutes = [];
const gaussTarget = {id: 'distributed-warehouse', product: 'GAUSSDB', metadataSchema: 'sync_meta_' + 'm'.repeat(45),
  mappings: {orders: longObject}, tableRoutes: [
    {sourceDatabase: 'orders', sourceTable: 'orders', targetNamespace: longObject, targetTable: longObject}
  ]};
const distributionReview = {targetId: gaussTarget.id, state: 'CATALOG_OBSERVED',
  writeGate: 'GAUSSDB_TARGET_WRITE_UNQUALIFIED', recovery: 'NATIVE_RECOVERY_UNQUALIFIED',
  review: {managementSchema: gaussTarget.metadataSchema, managementDdl: 'GRANTS_OBSERVED',
    receiptDml: 'DISTRIBUTED_RECEIPT_LAYOUT_UNQUALIFIED', truncated: false, tables: [{
      schema: longObject, table: longObject, catalogState: 'HASH_COLUMNS_OBSERVED',
      distributionColumns: [longObject, 'tenant_id'], identityCoverage: 'HASH_COLUMNS_MISSING_FROM_KEY',
      updateAssessment: 'DISTRIBUTION_KEY_ASSIGNMENT_REQUIRES_NATIVE_PLAN',
      schemaDdl: 'GRANTS_OBSERVED', tableDml: 'ROW_SECURITY_UNCONFIRMED',
      existing: [{name: 'global_' + 'i'.repeat(54), kind: 'GLOBAL_SECONDARY', unique: true, valid: false, ready: false}],
      proposed: [], indexesTruncated: false
    }]}};
const sharedRoleProducts = ['MYSQL', 'POSTGRESQL', 'ORACLE', 'SQLSERVER'];
const destinationProducts = ['OPENGAUSS', 'GAUSSDB', 'KINGBASE', 'DM', 'OCEANBASE', 'GBASE_8A', 'GBASE_8C', 'GBASE_8S',
  'HIVE', 'DORIS', 'CLICKHOUSE', 'KAFKA', 'RABBITMQ', 'PULSAR', 'NATS_JETSTREAM', 'REDIS_STREAMS', 'ROCKETMQ',
  'ACTIVEMQ_CLASSIC', 'ACTIVEMQ_ARTEMIS'];
const productIds = [...sharedRoleProducts, ...destinationProducts];
const task = {id: longName, revision, formatVersion: 1, desired: 'STOPPED', workerState: 'STOPPED', statusAvailable: true,
  sourceType: 'POSTGRESQL', sourceDatabase: 'orders', targetSchema: 'sales_copy',
  destinations: [{id: longName, product: 'POSTGRESQL', consistency: 'TRANSACTIONAL'}],
  status: {phase: 'STREAMING', run_state: 'STOPPED', subscriptions: [{id: longName, state: 'PAUSED', acknowledged: '4'}]},
  operations: [{id: 'projection', action: 'CHECK', status: 'SUCCEEDED', result: {checkExecution: {nodeId: longNode, observedAt: statusTime}, permissionReview: {checks: [{
    target: longName, object: longObject, action: 'TARGET_DML', state: 'UNCONFIRMED', evidence: 'ROW_SECURITY_ENABLED'
  }]}, projectionPreview: {tables: [{
    target: longName, sourceDatabase: 'orders', sourceSchema: longObject, sourceTable: longObject,
    targetNamespace: longObject, targetTable: longObject, columns: Array.from({length: 10}, (_, index) => ({
      source: `${longObject}_${index}`, sourceType: 'character varying(128)', target: `${longObject}_${index}`,
      targetType: 'character varying(128)'
    }))
  }]}}}]};
const metrics = {kind: 'GAUGE', from: '2026-11-26T14:00:00Z', to: statusTime,
  buckets: [{start: '2026-11-27T14:00:00Z', latestAt: statusTime, sampleCount: 2, average: 500, minimum: 400,
    maximum: 600, latest: 600}]};
const ready = {revision, role: 'SOURCE', nodeId: longNode, observedAt: statusTime,
  checks: [{id: 'LOGIN', status: 'VERIFIED'}, {id: 'SOURCE_READ', status: 'UNKNOWN', evidence: longObject}]};
const oracleCapability = {registered: true, id: 'ORACLE', role: 'SOURCE', status: 'EXPERIMENTAL',
  sourceCapture: 'CDC', nativeProfiles: '19c / SINGLE_PDB / SNAPSHOT,INCREMENTAL',
  note: 'Oracle 19c, 21c XE and 26ai Free single-PDB archive capture resumes from the original SCN.',
  noteZh: 'Oracle 19c、21c XE 和 26ai Free 单 PDB 归档采集可从原 SCN 续传。'};
const replies = new Map(Object.entries({
  '/api/session': {id: 'layout-admin', role: 'ADMIN', nodeId: 'layout-node', taskControlScope: 'LOCAL', sqlWorkspaceAvailable: true,
    permissions: ['TASK_READ', 'TASK_CONTROL', 'TASK_CONFIG', 'TASK_CREATE', 'AUDIT_READ', 'ACCOUNT_ADMIN']},
  '/api/tasks': {tasks: [task], invalidConfigs: []},
  ['/api/tasks/' + task.id + '/configuration']: {revision, config},
  ['/api/tasks/' + task.id + '/configuration/history']: {versions: []},
  ['/api/tasks/' + task.id + '/diagnostics']: {events: [], observedAt: statusTime},
  ['/api/tasks/' + task.id + '/configuration/preview-mapping']: {
    ...task.operations[0].result, nodeId: longNode, observedAt: statusTime
  },
  ['/api/tasks/' + task.id + '/configuration/review-cross-database-route']: {
    nodeId: longNode, observedAt: statusTime, routeReview: {
      original: {schema: longObject, table: longObject}, candidate: {schema: 'reporting', table: longObject},
      cut: {sequence: 4}, verifiedRows: 32, planSha256: 'ab'.repeat(32)
    }, planDownload: {document: '{"operationId":"fixture"}', documentSha256: 'c1'.repeat(32)}
  },
  ['/api/tasks/' + task.id + '/configuration/validate']: {fixedKafkaReadiness: {
    status: 'OBSERVED', readOnly: true, targetId: longName, code: 'KAFKA_FIXED_TOPIC_PREREQUISITES_OBSERVED',
    observedStartSequence: '4', earliestOffset: '0', latestOffset: '0', readinessSha256: 'cd'.repeat(32)
  }},
  ['/api/tasks/' + task.id + '/metrics']: {...metrics, nodeId: longNode, coverage: 'OWNER_LOCAL'},
  '/api/cluster/tasks': {tasks: [{id: remoteId, revision, ownerNodeId: 'remote-worker', ownerState: 'HEALTHY',
    workerState: 'STOPPED', desired: 'STOPPED'}]},
  ['/api/tasks/' + remoteId]: {...task, id: remoteId, ownerNodeId: 'remote-worker', ownerState: 'HEALTHY'},
  '/api/connection-products': [{id: 'POSTGRESQL', roles: [{role: 'SOURCE'}, {role: 'SINK'}], connectionProbe: 'LOCAL_JDBC',
    connectionProbeRouting: 'RATIS_EXECUTOR',
    connectionExplorer: 'LOCAL_JDBC', connectionExplorerRouting: 'RATIS_EXECUTOR',
    connectionPreflight: 'LOCAL_JDBC', nativeSql: true}, {id: 'GAUSSDB', connectionProbe: 'LOCAL_IDENTITY',
    roles: [{role: 'SINK', status: 'PLANNED', connectionProbe: 'NATIVE_ENGINE_IDENTITY'}]},
    ...productIds.filter(id => id !== 'POSTGRESQL' && id !== 'GAUSSDB').map(id => ({id,
      roles: (sharedRoleProducts.includes(id) ? ['SOURCE', 'SINK'] : ['SINK']).map(role => ({role}))}))],
  '/api/connections': {connections: [entry, gauss]},
  '/api/v1/connections': {connections: [entry, gauss]},
  '/api/v1/connections/orders/sql-databases': {databases: ['orders'], truncated: false},
  '/api/v1/connections/orders/sql-catalog': {revision, kind: 'SCHEMA', items: [{name: 'public'}]},
  [route]: entry,
  '/api/accounts': {mode: 'MANAGED', oidcConfiguration: true, revision,
    browserSessionPolicy: {rememberBrowser: true, idleSeconds: 3600, absoluteSeconds: 86400, editable: true},
    users: [{id: 'layout-viewer', role: 'VIEWER', enabled: true, taskIds: null}]},
  '/api/oidc/settings': {enabled: false, callbackUrl: 'https://rivomesh.example/auth/oidc/callback'},
  '/api/audit': {events: [{sequence: 1, at: statusTime, actorId: longName, actorRole: 'VIEWER',
    kind: 'CONNECTION_QUERY_FINISHED', action: 'EXECUTE_CONNECTION_QUERY', subjectId: 'orders', correlation: revision}],
    after: 0, through: 1, next: null, lastSequence: 1, retentionEvents: 1000},
  '/api/connection-access/layout-viewer': {revision: null, connections: []},
  '/api/connection-status': {connections: [{id: entry.id, name: entry.name, product: entry.product, status: 'UNTESTED', roles: ['SINK']}]},
  '/api/query-connections': {connections: [{id: entry.id, name: entry.name, product: entry.product, revision}]},
  [route + '/preflight']: ready,
  [route + '/metrics']: metrics,
  [route + '/query-profile']: {profile: {profileRevision: revision, state: 'ACTIVE', tableCount: 1,
    connectionRevision: revision, executor: 'layout-node'}},
  '/api/capabilities': [{registered: true, id: 'POSTGRESQL', role: 'SOURCE', status: 'AVAILABLE', note: ''}, oracleCapability],
  '/api/setup': {managed: false, required: false}, '/auth/oidc/available': {enabled: false},
  '/api/nodes': {mode: 'SHARED_REGISTRY', localNodeId: 'layout-node', observedAt: statusTime,
    nodes: [{id: 'layout-node', lastHeartbeat: statusTime, role: 'CONTROLLER_WORKER', state: 'HEALTHY', tasks: []},
      {id: 'remote-worker', lastHeartbeat: statusTime, role: 'AGENT', state: 'HEALTHY', tasks: []},
      {id: 'vote-only', lastHeartbeat: statusTime, role: 'CONTROLLER', state: 'HEALTHY', tasks: []},
      {id: 'stale-worker', lastHeartbeat: statusTime, role: 'AGENT', state: 'STALE', tasks: []}]}
}));
const localAudit = replies.get('/api/audit');
replies.set('/api/cluster/audit', {...localAudit, events: localAudit.events.map(event =>
  ({...event, originNodeId: 'remote-worker', originSequence: 1}))});
const mime = {'.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8',
  '.svg': 'image/svg+xml', '.png': 'image/png'};

const server = createServer(async (req, res) => {
  const {pathname: path, searchParams} = new URL(req.url, 'http://localhost');
  if (path.startsWith('/api/')) requestedRoutes.push(path);
  const json = value => { res.setHeader('Content-Type', 'application/json'); res.end(JSON.stringify(value)); };
  if (path === '/api/tasks/' + task.id + '/configuration/preview-mapping' && req.method === 'POST') {
    let body = '';
    for await (const chunk of req) body += chunk;
    const submitted = JSON.parse(body);
    mappingRequests.push(submitted);
    const projection = replies.get(path);
    const distributed = submitted.config?.targets?.some(target =>
      target.id === gaussTarget.id && target.product === gaussTarget.product);
    json(distributed ? {...projection, projectionPreview: {...projection.projectionPreview,
      gaussDistributionReview: [distributionReview]}} : projection);
    return;
  }
  if (path === '/api/tasks/' + remoteId + '/metrics') {
    const query = Object.fromEntries(searchParams);
    remoteMetricRequests.push(query);
    if (query.assignment) {
      res.statusCode = 503;
      json({code: 'WORKSPACE_METRICS_NODE_UNAVAILABLE'});
      return;
    }
    json({...metrics, nodeId: 'remote-worker', coverage: 'OWNER_LOCAL', seriesProvenance: 'OWNER_ASSIGNMENT',
      priorAssignments: [{id: priorAssignment, nodeId: 'prior-worker'}]});
    return;
  }
  if (path === route + '/test') {
    let body = '';
    for await (const chunk of req) body += chunk;
    const request = JSON.parse(body);
    probeRequests.push(request);
    json({...entry, status: 'REACHABLE', lastTest: {status: 'REACHABLE', code: 'CONNECTION_REACHABLE', role: request.role,
      nodeId: request.executorNodeId || longNode, revision, observedAt: statusTime}});
    return;
  }
  if (path === route + '/browse') {
    browseRequests.push(Object.fromEntries(searchParams));
    const scoped = searchParams.has('catalog');
    json({revision, nodeId: searchParams.get('executorNodeId') || 'layout-node', observedAt: statusTime,
      kind: scoped ? 'SCHEMA' : 'CATALOG', items: [{name: scoped ? 'reporting' : 'orders'}]});
    return;
  }
  if (path === '/api/connections' && searchParams.get('limit') === '50') {
    json({connections: [{...entry, username: 'reader', roles: {SOURCE: {}, SINK: {}}}]});
    return;
  }
  if (path === '/api/v1/connections/orders/sql' && req.method === 'POST') {
    let body = '';
    for await (const chunk of req) body += chunk;
    assert.equal(JSON.parse(body).sql, 'SELECT id FROM public.orders');
    const columns = Array.from({length: 12}, (_, index) => `${longObject}_${index}`);
    json({elapsedMillis: 42, results: [{columns, rows: Array.from({length: 32}, () => columns), truncated: true}]});
    return;
  }
  if (path === '/api/connection-access/layout-viewer' && req.method === 'PUT') {
    let body = '';
    for await (const chunk of req) body += chunk;
    const request = JSON.parse(body);
    accessRequests.push(request);
    json({revision, connections: request.connections});
    return;
  }
  if (replies.has(path)) { json(replies.get(path)); return; }
  const manual = path.match(/^\/operations\/(en|zh-CN)\/([a-z-]+)$/);
  if (manual) {
    try {
      const content = await readFile(resolve('docs', manual[1], manual[2] + '.md'));
      res.setHeader('Content-Type', 'text/plain; charset=utf-8');
      res.end(content);
    } catch { res.writeHead(404).end(); }
    return;
  }
  const file = resolve(assets, path === '/' ? 'index.html' : path.slice(1));
  try {
    if (!file.startsWith(assets + sep)) throw new Error('Unexpected asset');
    res.setHeader('Content-Type', mime[extname(file)] || 'application/octet-stream');
    res.setHeader('Content-Security-Policy', "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:");
    res.end(await readFile(file));
  } catch { res.writeHead(404).end(); }
});
await new Promise((done, reject) => server.once('error', reject).listen(0, '127.0.0.1', done));

let chrome;
try {
  chrome = await launchChrome(binary, profile);
  const {cdp, evaluate, key} = chrome;
  await cdp('Page.addScriptToEvaluateOnNewDocument', {source: 'window.setInterval = () => 0;'});
  await cdp('Page.navigate', {url: `http://127.0.0.1:${server.address().port}`});
  await waitFor(() => evaluate("Boolean(document.querySelector('.task-card.selected'))"), 'task view');

  async function click(selector) {
    await evaluate(`(() => { const node = document.querySelector(${JSON.stringify(selector)}); node.focus(); node.click(); })()`);
  }

  async function activate(selector) {
    await evaluate(`document.querySelector(${JSON.stringify(selector)}).focus()`);
    await key('Enter', 13);
  }

  async function appearance(width, height, language, theme) {
    await cdp('Emulation.setDeviceMetricsOverride', {width, height, deviceScaleFactor: 1, mobile: false});
    if (await evaluate('document.documentElement.lang') !== language) await activate('#language');
    if (await evaluate('document.documentElement.dataset.theme') !== theme) await activate('#theme-toggle');
    assert.deepEqual(await evaluate(`[
      document.documentElement.lang,
      document.documentElement.dataset.theme,
      document.getElementById('theme-toggle').getAttribute('aria-pressed')
    ]`), [language, theme, String(theme === 'dark')], 'language and theme controls apply the requested appearance');
  }

  async function clickText(root, label) {
    await evaluate(`(() => {
      const node = [...document.querySelectorAll(${JSON.stringify(root + ' button')})]
        .find(button => button.textContent.trim() === ${JSON.stringify(label)});
      if (!node) throw new Error('Missing button');
      node.focus(); node.click();
    })()`);
  }

  async function withinViewport(selector, description) {
    const geometry = await evaluate(`(() => {
      const node = document.querySelector(${JSON.stringify(selector)});
      const rect = node.getBoundingClientRect();
      const body = node.querySelector('.dialog-content');
      return {width: window.innerWidth, left: rect.left, right: rect.right, wide: document.documentElement.scrollWidth,
        bodyWidth: body?.clientWidth, bodyScrollWidth: body?.scrollWidth};
    })()`);
    assert.ok(geometry.left >= 0 && geometry.right <= geometry.width && geometry.wide <= geometry.width,
      `${description} exceeds the viewport: ${JSON.stringify(geometry)}`);
    if (geometry.bodyWidth !== undefined) assert.ok(geometry.bodyScrollWidth <= geometry.bodyWidth,
      `${description} scrolls the entire dialog sideways: ${JSON.stringify(geometry)}`);
  }

  async function checkedDialog(selector, description) {
    await waitFor(() => evaluate(`Boolean(document.querySelector(${JSON.stringify(selector)}))`), description);
    await withinViewport(selector, description);
    const positions = await evaluate(`(() => {
      const dialog = document.querySelector(${JSON.stringify(selector)}), body = dialog.querySelector('.dialog-content');
      const close = dialog.querySelector('.dialog-heading button'), footer = dialog.querySelector('.dialog-footer');
      const positions = () => [close.getBoundingClientRect().top, footer?.getBoundingClientRect().bottom ?? null];
      const before = positions(); body.scrollTop = body.scrollHeight;
      return {before, after: positions(), scroll: body.scrollTop, top: dialog.getBoundingClientRect().top,
        bottom: dialog.getBoundingClientRect().bottom};
    })()`);
    assert.deepEqual(positions.before, positions.after, `${description} header/footer remain visible while scrolling`);
    assert.ok(positions.before[0] >= positions.top, `${description} close is inside the dialog`);
    if (positions.before[1] !== null) assert.ok(positions.before[1] <= positions.bottom, `${description} footer is inside the dialog`);
    return positions;
  }

  for (const [width, height, language, theme] of [[320, 500, 'en', 'light'], [390, 640, 'zh-CN', 'dark'], [1280, 760, 'en', 'light']]) {
    await appearance(width, height, language, theme);

    for (const view of ['tasks', 'nodes', 'connections', 'adapters']) {
      await click(`#${view}-nav`);
      await waitFor(() => evaluate(`!document.getElementById('${view}-view').classList.contains('hidden')`), view);
      await withinViewport(`#${view}-view`, `${view} at ${width}px`);
    }
    const titleSpacing = await evaluate(`(() => {
      const title = document.querySelector('.adapter-card-identity .adapter-details-button');
      const label = title.parentElement.querySelector('.adapter-category-label');
      return label.getBoundingClientRect().top - title.getBoundingClientRect().bottom;
    })()`);
    assert.ok(titleSpacing >= 4, 'product title is separated from the category');
    await evaluate("document.querySelector('#operations-nav').focus()");
    await key('Enter', 13);
    const guide = '#operations-view:not(.hidden)';
    await waitFor(() => evaluate("document.activeElement.matches('#operations-tasks summary')"), 'operations keyboard focus');
    await click('#operations-deployment summary');
    await click('#operations-migration summary');
    await click('#operations-analytical summary');
    await withinViewport(guide, 'operations guide page');
    const manual = await evaluate(`(() => {
      const link = document.querySelector('#operations-migration [data-operator-manual=dm]');
      return [link.getAttribute('href'), getComputedStyle(link).color, link.textContent];
    })()`);
    assert.equal(manual[0], '/operations/' + language + '/dm');
    assert.equal(manual[1], theme === 'dark' ? 'rgb(148, 188, 250)' : 'rgb(40, 89, 166)');
    assert.match(manual[2], language === 'en' ? /Dameng receipt/ : /达梦回执/);
    assert.ok(await evaluate(`fetch(${JSON.stringify(manual[0])}).then(r => r.text()).then(text => text.includes('apply-dm-target-layout'))`));
    await click('#accounts-nav');
    await waitFor(() => evaluate("Boolean(document.querySelector('#accounts-list .subscription-card'))"), 'account directory');
    await withinViewport('#accounts-view:not(.hidden)', 'account directory page');
    await click('#system-settings-nav');
    await waitFor(() => evaluate("!document.querySelector('#accounts-sessions').classList.contains('hidden')"), 'session settings');
    await click('#settings-tab-session');
    await withinViewport('#settings-panel-session:not([hidden])', 'browser session settings');
    await click('#settings-tab-organization');
    await waitFor(() => evaluate("document.querySelector('#accounts-oidc-routes').textContent.includes('/auth/oidc/callback')"),
      'OIDC settings');
    await withinViewport('#settings-panel-organization:not([hidden])', 'organization login settings');
    await withinViewport('#system-settings-view:not(.hidden)', 'system settings tabs');

    await click('#audit-nav');
    await waitFor(() => evaluate("Boolean(document.querySelector('#audit-events table'))"), 'audit history');
    await withinViewport('#audit-view:not(.hidden)', 'audit history page');

    await click('#connections-nav');
    await waitFor(() => evaluate("Boolean(document.querySelector('#connection-list article'))"), 'connection card');
    await waitFor(() => evaluate("Boolean(document.querySelector('#connection-page-status').textContent)"), 'connection page count');
    await withinViewport('.connection-list-footer', 'connection directory footer');
    const footerLayout = await evaluate(`(() => {
      const footer = document.querySelector('.connection-list-footer');
      const status = footer.querySelector('#connection-page-status'), refresh = footer.querySelector('#connection-reload');
      const statusBox = status.getBoundingClientRect(), refreshBox = refresh.getBoundingClientRect();
      return {status: status.textContent, pagination: getComputedStyle(footer.querySelector('#connection-pagination')).display,
        aligned: Math.abs(statusBox.top + statusBox.height / 2 - refreshBox.top - refreshBox.height / 2) < 2};
    })()`);
    assert.match(footerLayout.status, /1/);
    assert.equal(footerLayout.pagination, 'none');
    if (width === 1280) {
      assert.ok(footerLayout.aligned, 'single-page status and refresh share a row on desktop');
      await click('#connection-create');
      const generatedId = await evaluate(`document.querySelector('#connection-form').elements.connectionId.value`);
      assert.match(generatedId, /^conn-[a-z0-9-]+-[a-f0-9]{16}$/);
      const available = await evaluate(`(() => {
        const form = document.querySelector('#connection-form'), selection = form.elements.product;
        return [...selection.options].map(({value}) => {
          selection.value = value;
          selection.dispatchEvent(new Event('change', {bubbles:true}));
          const roles = [...form.querySelectorAll('[data-connection-role]:not(.hidden)')].map(node => node.dataset.connectionRole);
          return [value, roles];
        });
      })()`);
      assert.deepEqual(available.map(([id]) => id).sort(), [...productIds].sort());
      for (const [id, roles] of available) {
        assert.deepEqual(roles, sharedRoleProducts.includes(id) ? ['SOURCE', 'SINK'] : ['SINK'], id);
      }
      await key('Escape', 27);
    }
    await click('#connection-status-access');
    const access = 'dialog[aria-labelledby="connection-status-access-title"][open]';
    await waitFor(() => evaluate(`document.querySelector('${access} textarea')?.disabled === false`), 'status access form');
    await evaluate(`document.querySelector('${access} textarea').value='orders'`);
    await click(`${access} .dialog-footer button`);
    await waitFor(() => evaluate(`document.querySelector('${access} .dialog-footer button')?.disabled === false`), 'status access saved');
    assert.deepEqual(accessRequests.at(-1), {expectedRevision: null, connections: ['orders']});
    await checkedDialog(access, 'connection access editor');
    await key('Escape', 27);
    await click('[data-connection-card="orders"] [data-connection-action="batch"]');
    await waitFor(() => evaluate("document.querySelector('#connection-batch-title')?.textContent.includes('orders')"), 'connection batch revision');
    await checkedDialog('#connection-batch-dialog[open]', 'connection batch');
    await key('Escape', 27);
    const executor = '#connection-probe-executor';
    await evaluate(`(() => {const select=document.querySelector('${executor}'); select.value='';
      select.dispatchEvent(new Event('change', {bubbles:true}));})()`);
    for (const role of ['SOURCE', 'SINK']) {
      const card = '[data-connection-card="orders"]';
      await click(`${card} [data-connection-test="${role}"]`);
      const name = language === 'en' ? {SOURCE: 'Source', SINK: 'Destination'}[role] : {SOURCE: '源端', SINK: '目标端'}[role];
      await waitFor(() => evaluate(`(() => {
        const buttons = document.querySelectorAll('${card} [data-connection-test]');
        const evidence = document.querySelector('${card} .saved-connection-test');
        const facts = [...(evidence?.querySelectorAll('dd') || [])].map(value => value.textContent);
        return buttons.length === 2 && [...buttons].every(button => !button.disabled)
          && evidence?.querySelector('summary').textContent.split(' · ').includes(${JSON.stringify(name)})
          && [new Date('${statusTime}').toLocaleString(), '${longNode}', '${revision}'].every(value => facts.includes(value));
      })()`), `${role} probe records its scope, node, revision and time`);
      assert.deepEqual(probeRequests.at(-1), {expectedRevision: revision, role});
    }
    await waitFor(() => evaluate(`document.querySelector('${executor}')?.options.length === 2`), 'eligible probe executors');
    assert.deepEqual(await evaluate(`[...document.querySelector('${executor}').options].map(option=>option.value)`), ['', 'remote-worker']);
    await evaluate(`(() => {const select=document.querySelector('${executor}'); select.value='remote-worker';
      select.dispatchEvent(new Event('change', {bubbles:true}));})()`);
    await click('[data-connection-card="orders"] [data-connection-test="SOURCE"]');
    await waitFor(() => evaluate(`[...document.querySelectorAll('[data-connection-card="orders"] .saved-connection-test dd')].some(value=>value.textContent==='remote-worker')`),
      'probe reports the chosen remote executor');
    assert.deepEqual(probeRequests.at(-1), {expectedRevision: revision, role: 'SOURCE', executorNodeId: 'remote-worker'});
    assert.equal(await evaluate(`document.querySelector('[data-connection-card="gauss"] [data-connection-test="SINK"]').textContent`),
      language === 'en' ? 'Check database identity' : '检查数据库身份');
    await clickText('#connection-list', language === 'en' ? 'Edit' : '编辑');
    const role = await checkedDialog('#connection-dialog[open]', 'connection role editor');
    if (width < 760) assert.ok(role.scroll > 0, 'connection role editor body scrolls on mobile');
    await evaluate('window.RivomeshConfiguration.render()');
    await key('Escape', 27);
    await waitFor(() => evaluate("!document.querySelector('#connection-dialog').open"), 'role editor Escape');
    await waitFor(() => evaluate(`document.activeElement.closest('#connection-list')&&document.activeElement.textContent===${JSON.stringify(language === 'en' ? 'Edit' : '编辑')}`),
      'focus returns to the rebuilt connection editor button');
    assert.ok(await evaluate(`(() => {
      const previous = document.activeElement;
      window.RivomeshConfiguration.render();
      return previous !== document.activeElement && document.activeElement.closest('[data-connection-card]')?.dataset.connectionCard === 'orders'
        && previous.textContent === document.activeElement.textContent;
    })()`), 'connection refresh keeps the focused action');

    await click('#connection-list [data-connection-check="SOURCE"]');
    await waitFor(() => evaluate("Boolean(document.querySelector('.connection-check-results'))"), 'source readiness');
    await checkedDialog('[aria-labelledby="connection-readiness-title"][open]', 'source readiness drawer');
    await key('Escape', 27);

    await click('#connection-list [data-connection-card="orders"] [data-connection-action="query"]');
    await waitFor(() => evaluate("document.querySelector('#sql-connection').value==='orders' && !document.querySelector('#sql-execute').disabled"),
      'native workspace uses the saved connection');
    await evaluate("document.querySelector('#sql-input').value='SELECT id FROM public.orders'");
    await activate('#sql-execute');
    await waitFor(() => evaluate("Boolean(document.querySelector('#sql-results table'))"), 'native SQL result grid');
    await withinViewport('#query-workspace-view', 'native SQL workspace');
    assert(await evaluate("document.querySelector('#sql-results .sql-grid-scroll').scrollWidth > document.querySelector('#sql-results .sql-grid-scroll').clientWidth"),
      'wide results scroll within the grid');
    await click('#tasks-nav');
    await click('#new-task');
    await evaluate(`(() => {const control=document.querySelector('#create-form').elements.sourceType;
      control.value='POSTGRESQL'; control.dispatchEvent(new Event('change',{bubbles:true}));})()`);
    await waitFor(() => evaluate("Boolean(document.querySelector('#wizard-source-connections option[value=orders]'))"), 'saved source');
    await evaluate(`(() => {const control=document.querySelector('#wizard-source-connections select');
      control.value='orders'; control.dispatchEvent(new Event('change',{bubbles:true}));})()`);
    await click('#wizard-source-connections [data-wizard-object-picker]');
    const picker = 'dialog.failure-review-dialog[open]';
    await waitFor(() => evaluate(`Boolean(document.querySelector('${picker} li button'))`), 'wizard catalogs');
    await checkedDialog(picker, 'wizard catalog picker');
    await evaluate(`(() => {const control=document.querySelector('${picker} select');
      control.value='remote-worker'; control.dispatchEvent(new Event('change',{bubbles:true}));})()`);
    await waitFor(() => evaluate(`Boolean(document.querySelector('${picker} li button'))`), 'remote wizard catalogs');
    await clickText(picker, 'orders');
    const useSchema = `${picker} [aria-label="${language === 'en' ? 'Use this object' : '使用此对象'} · reporting"]`;
    await waitFor(() => evaluate(`Boolean(document.querySelector(${JSON.stringify(useSchema)}))`), 'schema choice');
    await click(useSchema);
    assert.deepEqual(browseRequests.at(-1), {catalog: 'orders', executorNodeId: 'remote-worker', limit: '20', revision, role: 'SOURCE', businessOnly: 'true'});
    await clickText(picker, language === 'en' ? 'Apply selection' : '应用勾选');
    assert.ok(await evaluate(`document.querySelector('#create-dialog').open && !document.querySelector('${picker}')
      && document.activeElement.name === 'pgSchemas'
      && document.activeElement.value.split(',').map(value => value.trim()).includes('reporting')`),
      'Applying the selected schema closes the object picker and restores focus');
    await key('Escape', 27);
    await waitFor(() => evaluate("!document.querySelector('#create-dialog').open"), 'wizard Escape');
    const subscriptionsFit = await evaluate(`(() => {
      const cards = [...document.querySelectorAll('#task-detail .subscription-card')];
      return cards.length > 0 && cards.every(card => card.scrollWidth <= card.clientWidth);
    })()`);
    assert.ok(subscriptionsFit, 'A long subscription name keeps task controls within the card');
    const configPath = '/api/tasks/' + task.id + '/configuration';
    replies.set(configPath, {revision, config: {...config, targets: [...config.targets, gaussTarget]}});
    await activate('.task-card.selected');
    await clickText('#task-detail', language === 'en' ? 'Configuration & history' : '配置和历史');
    await waitFor(() => evaluate("!document.querySelector('#configuration-bindings').classList.contains('hidden')"), 'saved connection bindings');
    await click('#configuration-bindings > summary');
    await waitFor(() => evaluate("document.querySelector('[data-configuration-binding=source]').options.length === 2"), 'saved connection choices');
    const binding = await checkedDialog('#configuration-dialog[open]', 'configuration editor');
    if (width < 760) assert.ok(binding.scroll > 0, 'configuration binding form body scrolls on mobile');
    await evaluate("document.querySelector('#configuration-mapping-check').focus()");
    await key('Enter', 13);
    await waitFor(() => evaluate("Boolean(document.querySelector('#configuration-mapping-preview details[open]'))"),
      'unsaved configuration mapping');
    await checkedDialog('#configuration-dialog[open]', 'configuration mapping layout');
    assert.equal(mappingRequests.at(-1).expectedRevision, revision);
    assert.deepEqual(mappingRequests.at(-1).config.targets.find(target => target.product === 'GAUSSDB'), gaussTarget);
    const distribution = '#configuration-mapping-preview .gauss-distribution-review';
    const distributionSummary = distribution + ' > summary';
    const tableSummary = distribution + ' .gauss-distribution-table > summary';
    await waitFor(() => evaluate(`document.querySelector('${distribution}')?.open`), 'GaussDB target catalog evidence');
    const report = await evaluate(`document.querySelector('${distribution}').textContent`);
    assert.match(report, language === 'en' ? /Distributed GaussDB target catalog/ : /分布式 GaussDB 目标目录/);
    assert.match(report, language === 'en' ? /Production writes · Writes disabled pending native qualification/
      : /生产写入 · 待实库验收，写入未开放/);
    assert.match(report, language === 'en' ? /Failure recovery · Native qualification pending/ : /故障恢复 · 待实库验收/);
    assert.ok(report.includes(gaussTarget.id) && report.includes(longObject + '.' + longObject));
    const mappedScope = language === 'en' ? 'Distribution columns' : '分布列';
    assert.ok(report.includes(`${mappedScope} · ${longObject}, tenant_id`));
    assert.match(report, language === 'en' ? /Global secondary index · Unique · Invalid · Not ready/
      : /全局二级索引 · 唯一 · 无效 · 未就绪/);
    await evaluate(`document.querySelector('${distributionSummary}').focus()`);
    await key('Tab', 9);
    assert.ok(await evaluate(`document.activeElement.matches('${tableSummary}')`),
      'GaussDB table evidence is reachable from the report by Tab');
    await key('Enter', 13);
    assert.ok(await evaluate(`document.querySelector('${tableSummary}').parentElement.open
      && document.activeElement.matches('${tableSummary}')`), 'GaussDB table opens with Enter and keeps keyboard focus');
    await withinViewport(distribution, `GaussDB report at ${width}px`);
    assert.ok(await evaluate(`(() => {
      const report=document.querySelector('${distribution}');
      return report.scrollWidth<=report.clientWidth;
    })()`), `GaussDB report keeps long catalog names inside its panel at ${width}px`);
    await checkedDialog('#configuration-dialog[open]', 'expanded GaussDB catalog layout');
    await key('Escape', 27);
    replies.set(configPath, {revision, config: {formatVersion: 1, source: {type: 'MYSQL'},
      journal: {mode: 'EXTERNAL'}, targets: [{id: 'postgres-warehouse', product: 'POSTGRESQL', explicitTablesOnly: true,
        url: {$rivomeshSecret: 'masked-endpoint'}, tableRoutes: [{sourceDatabase: 'orders', sourceTable: 'orders',
          targetNamespace: longObject, targetTable: longObject}]}]}});
    try {
      await clickText('#task-detail', language === 'en' ? 'Configuration & history' : '配置和历史');
      await waitFor(() => evaluate("!document.querySelector('#configuration-cross-route-check').disabled"), 'cross-database review');
      assert.equal(await evaluate("document.querySelector('[data-configuration-path=\"targets.0.url\"]').value"), '');
      await click('#configuration-cross-route-check');
      await waitFor(() => evaluate("Boolean(document.querySelector('#configuration-cross-route-preview dl'))"), 'cross-database evidence');
      await checkedDialog('#configuration-dialog[open]', 'cross-database review layout');
      assert.ok(await evaluate("document.querySelector('#configuration-cross-route-preview button')?.type==='button'"));
      assert.ok(await evaluate("document.querySelector('#configuration-save').disabled"));
      await click('#configuration-check');
      await waitFor(() => evaluate("Boolean(document.querySelector('#configuration-preview dl'))"), 'fixed Kafka topic readiness');
      await checkedDialog('#configuration-dialog[open]', 'fixed Kafka topic readiness layout');
      assert.ok(await evaluate("document.querySelector('#configuration-save').disabled"));
      await key('Escape', 27);
    } finally {
      replies.set(configPath, {revision, config});
    }

    await click('#task-detail [data-workspace-metrics="flow"]');
    const metric = '[aria-labelledby="workspace-metrics-title"][open]';
    await waitFor(() => evaluate("Boolean(document.querySelector('.connection-metrics-table'))"), 'historical metrics');
    assert.equal(await evaluate("document.querySelector('.workspace-metrics-scope code')?.textContent"), longNode);
    await click('.connection-metrics-table > summary');
    await click('.connection-metrics-table-scroll');
    await evaluate('window.RivomeshWorkspaceMetrics.render()');
    assert.ok(await evaluate(`document.querySelector('.connection-metrics-table').open
      && document.activeElement.matches('.connection-metrics-table-scroll')`), 'metrics rerender keeps the table open and focused');
    await checkedDialog(metric, 'metrics drawer');
    await evaluate("document.querySelector('.connection-metrics-table > summary').focus()");
    await key('Tab', 9);
    assert.ok(await evaluate("document.activeElement.matches('.connection-metrics-table-scroll')"), 'metrics table is reachable by keyboard');
    await key('Escape', 27);

    await evaluate(`for (const details of document.querySelectorAll('.history details')) details.open = true;`);
    await waitFor(() => evaluate("Boolean(document.querySelector('.history .structure-table table'))"), 'projection details');
    const permission = await evaluate("document.querySelector('.history .projection-preview li')?.textContent");
    assert.match(permission, language === 'en' ? /Unconfirmed.*row security/ : /待确认.*行级安全/);
    await withinViewport('#task-detail', 'task operation projection');
    const widths = await evaluate(`(() => {
      const table = document.querySelector('.history .structure-table');
      return [table.getBoundingClientRect().width, table.closest('.history').getBoundingClientRect().width];
    })()`);
    assert.ok(widths[0] >= widths[1] - 2, `Projection table does not fit the operation row at ${width}px: ${widths}`);
    assert.ok(await evaluate(`(() => {
      const viewport = document.querySelector('.history .structure-table');
      return viewport.tabIndex === 0 && viewport.getAttribute('role') === 'region' && viewport.getAttribute('aria-label');
    })()`), 'projection table viewport has keyboard focus and an accessible name');
  }
  const initialTasks = replies.get('/api/tasks'), initialNodes = replies.get('/api/nodes');
  const adminPermissions = replies.get('/api/session').permissions;
  const paused = {...task, desired: 'PAUSED', workerState: 'PAUSED', status: {
    ...task.status, run_state: 'PAUSED', subscriptions: [{
      ...task.status.subscriptions[0], errorGeneration: 2, failedSequence: '5', failurePhase: 'TARGET_APPLY'
    }]
  }};
  replies.set('/api/tasks', {...initialTasks, tasks: [paused]});
  const roleChecks = [];
  for (const ratis of [false, true]) {
    replies.set('/api/nodes', {...initialNodes,
      ...(ratis ? {controlBackend: 'RATIS', ratisTaskCommands: true, raft: {voters: 3, requiredQuorum: 2}}
        : {mode: 'STANDALONE', nodes: initialNodes.nodes.slice(0, 1)})
    });
    for (const role of ['ADMIN', 'OPERATOR', 'VIEWER']) {
      const admin = role === 'ADMIN', mode = ratis ? 'Ratis' : 'standalone';
      const id = 'pe06-' + mode.toLowerCase() + '-' + role.toLowerCase();
      const permissions = admin ? adminPermissions : ['TASK_READ', ...(role === 'OPERATOR' ? ['TASK_CONTROL'] : [])];
      const requestOffset = requestedRoutes.length;
      replies.set('/api/session', {id, role, permissions, nodeId: 'layout-node', nodeRole: 'CONTROLLER_WORKER',
        taskControlScope: 'LOCAL', ...(ratis ? {ratisTaskCommands: true} : {}), recoveryReview: true, recoverySkip: true,
        connectionStatusAvailable: true, sqlWorkspaceAvailable: true});
      await cdp('Page.reload');
      await waitFor(() => evaluate(`document.querySelector('#session-info')?.textContent.startsWith(${JSON.stringify(id)})
        && Boolean(document.querySelector('.task-card.selected'))`), id);
      for (const [width, height, language, theme] of [[390, 640, 'zh-CN', 'dark'], [1280, 760, 'en', 'light']]) {
        const caseName = mode + ' ' + role + ' ' + language + ' ' + theme;
        await appearance(width, height, language, theme);
        await activate('.skip-link');
        assert.equal(await evaluate('document.activeElement.id'), 'main-content', caseName + ' skip link focuses main');
        const available = await evaluate(`['nodes', 'accounts', 'audit', 'operations'].map(name =>
          !document.querySelector('#' + name + '-nav').disabled)`);
        assert.deepEqual(available, [admin, admin, admin, true], caseName + ' sidebar permissions');
        assert.equal(await evaluate("document.querySelector('#query-workspace-nav').classList.contains('hidden')"),
          !admin, caseName + ' SQL workspace follows connection administration access');
        for (const view of ['tasks', 'connections', 'adapters', ...(admin ? ['nodes'] : [])]) {
          await activate('#' + view + '-nav');
          await waitFor(() => evaluate(`!document.querySelector('#${view}-view').classList.contains('hidden')`), view);
          assert.deepEqual(await evaluate(`[...document.querySelectorAll('.workspace-nav [aria-current=page]')]
            .map(item => [item.id, item.textContent.trim()])`),
          [[view + '-nav', await evaluate("document.getElementById('page-title').textContent.trim()")]], caseName + ' current page');
          await withinViewport('#' + view + '-view', caseName + ' ' + view);
          if (view === 'adapters') {
            const capability = await evaluate(`document.querySelector('#adapter-list [data-adapter-product="ORACLE"]')?.textContent`);
            const own = language === 'en' ? 'note' : 'noteZh', other = language === 'en' ? 'noteZh' : 'note';
            assert.ok(capability?.includes(own === 'noteZh' ? '全量 · 增量（CDC）' : 'Snapshot · Change data capture')
              && capability.includes(oracleCapability.nativeProfiles), caseName + ' separates capture from tested profiles');
            assert.ok(capability?.includes(oracleCapability[own]) && !capability.includes(oracleCapability[other]),
              caseName + ' uses the localized version and recovery evidence');
          }
        }
        if (admin) {
          await waitFor(() => evaluate("Boolean(document.querySelector('.node-card'))"), caseName + ' node cards');
          assert.equal(await evaluate("document.querySelectorAll('.node-card').length"), ratis ? initialNodes.nodes.length : 1);
          const nodeSummary = await evaluate("document.getElementById('nodes-state').textContent");
          assert.match(nodeSummary, ratis ? /Apache Ratis/ : language === 'en' ? /Standalone/ : /单机模式/);
        }
        await activate('#tasks-nav');
        await activate('.task-card.selected');
        const actions = await evaluate(`(() => {
          const detail = document.getElementById('task-detail');
          return {
            catalog: !document.getElementById('cluster-task-catalog').classList.contains('hidden'),
            resume: !detail.querySelector('[data-task-action=RESUME]').disabled,
            diagnostics: Boolean(detail.querySelector('[data-worker-diagnostics]')),
            evidence: [...detail.querySelectorAll('.subscription-card button')]
              .some(button => button.textContent === (document.documentElement.lang === 'en' ? 'Retain transaction evidence' : '保存事务审阅证据'))
          };
        })()`);
        assert.deepEqual(actions, {catalog: ratis, resume: role !== 'VIEWER', diagnostics: permissions.includes('TASK_READ'), evidence: admin},
          caseName + ' scoped task and recovery actions');
        const scope = await evaluate("document.getElementById('task-detail').textContent");
        assert.match(scope, ratis ? /Actions run on the execution node|操作在任务所属节点执行/
          : /Stop affects the local worker|停止只影响本机执行进程/);
        if (admin) {
          for (const [id, content] of [['accounts', '#accounts-list .subscription-card'], ['audit', '#audit-events table']]) {
            await activate('#' + id + '-nav');
            await waitFor(() => evaluate(`Boolean(document.querySelector(${JSON.stringify(content)}))`), caseName + ' ' + id);
            await withinViewport('#' + id + '-view:not(.hidden)', caseName + ' ' + id + ' page');
            if (id === 'audit') {
              assert.equal(requestedRoutes.at(-1), ratis ? '/api/cluster/audit' : '/api/audit');
              assert.equal(await evaluate("document.querySelector('#audit-scope-row').classList.contains('hidden')"), !ratis);
            }
            assert(await evaluate(`document.getElementById('${id}-nav').getAttribute('aria-current')==='page'`));
          }
          await activate('#tasks-nav');
          await activate('.task-card.selected');
          await activate('[data-worker-diagnostics]');
          await waitFor(() => evaluate("Boolean(document.querySelector('.worker-diagnostics[open] .dialog-content h3'))"),
            caseName + ' diagnostics timeline');
          await checkedDialog('.worker-diagnostics[open]', caseName + ' diagnostics dialog');
          await key('Escape', 27);
          await waitFor(() => evaluate("!document.querySelector('.worker-diagnostics[open]')"), caseName + ' diagnostics Escape');
        }
        await activate('#operations-nav');
        await waitFor(() => evaluate("document.activeElement.matches('#operations-tasks summary')"), caseName + ' keyboard help');
        await withinViewport('#operations-view:not(.hidden)', caseName + ' operations guide page');
        if (admin) {
          await activate('#query-workspace-nav');
          await waitFor(() => evaluate("!document.querySelector('#query-workspace-view').classList.contains('hidden')"),
            caseName + ' opens the SQL workspace page');
          await withinViewport('#query-workspace-view', caseName + ' SQL workspace layout');
          assert(await evaluate("!document.querySelector('#query-workspace-view input[type=password]')"));
          await activate('#tasks-nav');
        }
        roleChecks.push(caseName);
      }
      if (admin) {
        await evaluate(`(() => {
          const active = window.RivomeshConfiguration.task(${JSON.stringify(task.id)});
          active.workerState = active.desired = active.status.run_state = 'RUNNING';
          active.status.captured_sequence = active.status.normalized_sequence = '4';
          active.status.subscriptions[0].state = 'RUNNING';
          window.RivomeshConfiguration.render();
        })()`);
        for (const [preference, animation] of [['no-preference', 'flow-observed'], ['reduce', 'none']]) {
          await cdp('Emulation.setEmulatedMedia', {features: [{name: 'prefers-reduced-motion', value: preference}]});
          const flow = await evaluate(`(() => {
            const {status} = window.RivomeshConfiguration.task(${JSON.stringify(task.id)});
            const sequence = String(Number(status.captured_sequence) + 1);
            status.captured_sequence = status.normalized_sequence = status.subscriptions[0].acknowledged = sequence;
            window.RivomeshConfiguration.render();
            const edge = document.querySelector('[data-flow-target]');
            return [edge.dataset.flowState, getComputedStyle(edge, '::after').animationName,
              getComputedStyle(document.getElementById('theme-toggle')).transitionDuration];
          })()`);
          assert.deepEqual(flow.slice(0, 2), ['flowMoving', animation], mode + ' flow semantics under ' + preference);
          if (preference === 'reduce') assert.equal(flow[2], '0s', mode + ' button motion respects reduced motion');
        }
        await cdp('Emulation.setEmulatedMedia', {features: []});
      } else {
        const forbidden = requestedRoutes.slice(requestOffset).filter(path =>
          ['/api/nodes', '/api/accounts', '/api/audit', '/api/cluster/audit', '/api/connections', '/api/v1/connections'].includes(path));
        assert.deepEqual(forbidden, [], mode + ' ' + role + ' never fetches management directories');
      }
    }
  }
  replies.set('/api/tasks', initialTasks);
  replies.set('/api/nodes', initialNodes);
  replies.set('/api/session', {id: 'layout-viewer', role: 'VIEWER', connectionStatusAvailable: true,
    permissions: ['TASK_READ'], taskControlScope: 'LOCAL', ratisTaskCommands: true, nodeId: 'layout-node'});
  await cdp('Page.reload');
  await waitFor(() => evaluate("Boolean(document.querySelector('#tasks-view #cluster-task-catalog:not(.hidden)'))"),
    'cluster pipeline catalog in the viewer workspace');
  assert.match(await evaluate("document.querySelector('[data-i18n=localControl]').textContent"), /Ratis cluster task control/);
  await cdp('Emulation.setDeviceMetricsOverride', {width: 390, height: 640, deviceScaleFactor: 1, mobile: false});
  await click('#cluster-task-catalog > summary');
  await waitFor(() => evaluate("Boolean(document.querySelector('#cluster-task-list button'))"), 'authorized remote pipeline');
  await withinViewport('#cluster-task-lookup', 'exact task ID lookup at 390px');
  assert.equal(await evaluate("document.querySelector('#nodes-nav').disabled"), true);
  assert.equal(await evaluate("document.querySelectorAll('#cluster-task-list button').length"), 1);
  assert.equal(await evaluate(`(() => {
    const field=document.querySelector('#cluster-task-lookup input');
    field.value=${JSON.stringify(remoteId)};field.focus();return field.checkValidity();
  })()`), true);
  await key('Enter', 13);
  await waitFor(() => evaluate("Boolean(document.querySelector('.selected[data-task-id=remote-orders]'))"), 'routed pipeline detail');
  assert.equal(await evaluate('document.activeElement.id'), 'task-list-back');
  assert.equal(await evaluate("document.querySelector('.check-observation code').textContent"), longNode);
  assert.equal(await evaluate("document.querySelector('.check-observation time').dateTime"), statusTime);
  assert.equal(await evaluate("Boolean(document.querySelector('#task-detail [data-database-structure]'))"), false);
  for (const scope of ['flow', 'subscription']) {
    await click(`#task-detail [data-workspace-metrics="${scope}"]`);
    await waitFor(() => evaluate("document.querySelector('.workspace-metrics-scope code')?.textContent === 'remote-worker'"),
      'remote ' + scope + ' metrics');
    assert.equal(remoteMetricRequests.at(-1).subscription, scope === 'subscription' ? longName : undefined);
    if (scope === 'subscription') {
      await evaluate(`(() => {
        const select = document.querySelector('#workspace-metrics-title').closest('dialog').querySelectorAll('select')[2];
        select.value = '${priorAssignment}';
        select.dispatchEvent(new Event('change'));
      })()`);
      await waitFor(() => evaluate("document.querySelector('.managed-dialog[open] [role=status]')?.textContent.includes('cannot serve')"),
        'prior execution node unavailable');
      assert.equal(remoteMetricRequests.at(-1).assignment, priorAssignment);
      assert.equal(remoteMetricRequests.at(-1).subscription, longName);
    }
    await key('Escape', 27);
  }
  await waitFor(() => evaluate("document.querySelector('#connections-nav')?.disabled === false"), 'viewer connection navigation');
  await click('#connections-nav');
  await waitFor(() => evaluate("Boolean(document.querySelector('[data-connection-card=orders]'))"), 'viewer connection card');
  assert.deepEqual(await evaluate(`[
    document.querySelector('#connection-create').classList.contains('hidden'),
    document.querySelector('#connection-status-access').classList.contains('hidden'),
    !document.querySelector('[data-connection-card=orders] button:not(:disabled)'),
    !document.querySelector('[data-connection-card=orders]').textContent.includes('jdbc:')]`),
  [true, true, true, true], 'viewer connection controls');
  process.stdout.write(`PASS ${roleChecks.length} standalone/Ratis role, language and theme combinations; keyboard and reduced motion verified\n`);
  process.stdout.write(`PASS core views, accounts, audit, wizard selection, role, permission, readiness, SQL, binding, routed metrics and projection layouts in ${chrome.version}\n`);
} finally {
  if (chrome) {
    await chrome.cdp('Browser.close').catch(() => {});
    await chrome.close();
  }
  await new Promise(done => server.close(done));
  await rm(profile, {recursive: true, force: true, maxRetries: 5});
}
