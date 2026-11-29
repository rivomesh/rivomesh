(() => {
  'use strict';
  const bridge = window.RivomeshConfiguration;
  if (!bridge) return;
  const {api, can, t} = bridge;
  const $ = id => document.getElementById(id);
  const databaseQualified = new Set(['MYSQL', 'OCEANBASE', 'DORIS', 'GBASE_8A', 'CLICKHOUSE', 'HIVE']);
  const controls = {
    connection: $('sql-connection'), role: $('sql-role'), database: $('sql-database'),
    tree: $('sql-object-tree'), input: $('sql-input'), error: $('sql-error'), filter: $('sql-object-filter'),
    relation: $('sql-relation'), results: $('sql-results'), execute: $('sql-execute'),
    status: $('sql-workspace-status')
  };
  if (!controls.connection) return;

  bridge.register({
    'query-workspace': 'SQL 工作区', sqlConnection: '连接', sqlAccount: '数据库账号',
    sqlDatabase: '数据库', sqlRefresh: '刷新目录', sqlObjects: '数据库对象', sqlFilter: '筛选已加载对象',
    sqlEditor: 'SQL 编辑器', sqlRun: '执行 SQL', sqlResults: '执行结果', sqlStructure: '对象结构',
    sqlGenerate: '生成 SELECT', sqlSchemas: 'Schema', sqlTables: '表', sqlViews: '视图', sqlFields: '字段',
    sqlIndexes: '索引', sqlKeys: '键和约束', sqlEmpty: '暂无对象', sqlSelect: '选择连接',
    sqlMore: '加载更多', sqlNoConnections: '请先在连接页面添加数据库连接。',
    sqlDefaultDatabase: '连接默认数据库', sqlNoResults: '执行完成，未返回结果。',
    sqlAffected: '受影响行数', sqlTruncated: '仅显示部分结果', sqlCatalogOnly: '此产品支持结构浏览。',
    sqlNativeMode: '使用所选数据库账号执行。每次执行使用新会话，变更由数据库提交。',
    sqlResultWaiting: '执行中…', sqlName: '名称', sqlType: '类型', sqlNullable: '可为空',
    sqlDefault: '默认值', sqlComment: '注释', sqlViewDefinition: '视图定义',
    sqlRoleSource: '源端账号', sqlRoleSink: '目标端账号',
    SQL_WORKSPACE_INVALID: '请检查连接、数据库和 SQL。',
    SQL_WORKSPACE_BUSY: '执行节点正在处理其他 SQL，请稍后重试。',
    SQL_WORKSPACE_RESPONSE_LIMIT: '返回数据过大，请缩小查询范围或添加 LIMIT。',
    SQL_WORKSPACE_FORMAT_UNSUPPORTED: '请使用默认结果格式或指定 FORMAT JSONCompact。',
    SQL_WORKSPACE_TIMEOUT: '数据库操作超时。若执行了写入，请先核对数据库状态。',
    SQL_WORKSPACE_DATABASE_ERROR: '数据库拒绝了这次执行。',
    SQL_WORKSPACE_CONNECTION_FAILED: '数据库连接失败，请核对连接、账号和网络。',
    SQL_WORKSPACE_DATABASE_UNSUPPORTED: '此连接无法切换到所选数据库。'
  }, {
    'query-workspace': 'SQL workspace', sqlConnection: 'Connection', sqlAccount: 'Database account',
    sqlDatabase: 'Database', sqlRefresh: 'Refresh catalog', sqlObjects: 'Database objects', sqlFilter: 'Filter loaded objects',
    sqlEditor: 'SQL editor', sqlRun: 'Run SQL', sqlResults: 'Results', sqlStructure: 'Object properties',
    sqlGenerate: 'Generate SELECT', sqlSchemas: 'Schemas', sqlTables: 'Tables', sqlViews: 'Views', sqlFields: 'Columns',
    sqlIndexes: 'Indexes', sqlKeys: 'Keys and constraints', sqlEmpty: 'No objects', sqlSelect: 'Choose a connection',
    sqlMore: 'Load more', sqlNoConnections: 'Add a database connection on the Connections page.',
    sqlDefaultDatabase: 'Connection default', sqlNoResults: 'Execution completed without a result set.',
    sqlAffected: 'Affected rows', sqlTruncated: 'Only part of the result is shown', sqlCatalogOnly: 'Catalog browsing is available for this product.',
    sqlNativeMode: 'Runs as the selected database account. Each execution opens a session and the database commits changes.',
    sqlResultWaiting: 'Running…', sqlName: 'Name', sqlType: 'Type', sqlNullable: 'Nullable',
    sqlDefault: 'Default', sqlComment: 'Comment', sqlViewDefinition: 'View definition',
    sqlRoleSource: 'Source account', sqlRoleSink: 'Destination account',
    SQL_WORKSPACE_INVALID: 'Check the connection, database and SQL.',
    SQL_WORKSPACE_BUSY: 'This node is handling other SQL requests. Try again shortly.',
    SQL_WORKSPACE_RESPONSE_LIMIT: 'The result exceeds the response size limit. Narrow the query or add LIMIT.',
    SQL_WORKSPACE_FORMAT_UNSUPPORTED: 'Use the default output format or specify FORMAT JSONCompact.',
    SQL_WORKSPACE_TIMEOUT: 'The database operation timed out. Check the database before retrying a write.',
    SQL_WORKSPACE_DATABASE_ERROR: 'The database rejected this execution.',
    SQL_WORKSPACE_CONNECTION_FAILED: 'The database connection failed. Check the saved account and network.',
    SQL_WORKSPACE_DATABASE_UNSUPPORTED: 'This connection cannot switch to the selected database.'
  });

  let visible = false;
  let directory = new Map();
  let products = new Map();
  let selected = null;
  let targetId = '';
  let currentScope = null;
  let generation = 0;
  let catalogGeneration = 0;
  let detailGeneration = 0;
  let running = false;

  function node(tag, value, style) {
    const child = document.createElement(tag);
    if (value != null) child.textContent = value;
    if (style) child.className = style;
    return child;
  }

  function setLabel(element, key) {
    element.dataset.sqlI18n = key;
    element.textContent = t(key);
    return element;
  }

  function label(tag, key, style) {
    return setLabel(node(tag, null, style), key);
  }

  function action(label, callback) {
    const button = node('button', label, 'quiet');
    button.type = 'button';
    button.onclick = callback;
    return button;
  }

  function option(value, label) {
    const item = node('option', label);
    item.value = value;
    return item;
  }

  function route(suffix) {
    return '/v1/connections/' + encodeURIComponent(selected.id) + '/' + suffix;
  }

  function params(scope = {}, extra = {}) {
    return new URLSearchParams({revision: selected.revision, role: controls.role.value, ...scope, ...extra});
  }

  function current(ticket) {
    return visible && ticket === catalogGeneration;
  }

  function translateLabels() {
    for (const element of $('query-workspace-view').querySelectorAll('[data-sql-i18n]'))
      element.textContent = t(element.dataset.sqlI18n);
  }

  function renderControls() {
    const product = products.get(selected?.product);
    controls.execute.disabled = running || !product?.nativeSql;
    controls.connection.disabled = running || !directory.size;
    controls.role.disabled = running || !selected;
    controls.database.disabled = running || !selected;
    const mode = $('sql-execution-mode');
    mode.textContent = product ? t(product.nativeSql ? 'sqlNativeMode' : 'sqlCatalogOnly') : '';
  }

  function clearResult() {
    controls.error.textContent = '';
    controls.results.replaceChildren();
    $('sql-elapsed').textContent = '';
    delete $('sql-elapsed').dataset.sqlI18n;
  }

  function clearRelation() {
    currentScope = null;
    ++detailGeneration;
    $('sql-relation-panel').hidden = true;
    controls.relation.replaceChildren();
  }

  async function refreshDirectory() {
    const ticket = ++generation;
    ++catalogGeneration;
    setLabel(controls.status, 'pending');
    try {
      const [supported, first] = await Promise.all([api('/connection-products'), api('/v1/connections?limit=50')]);
      if (!visible || ticket !== generation) return;
      products = new Map(supported.map(product => [product.id, product]));
      const entries = [...first.connections];
      let cursor = first.next;
      while (cursor) {
        const page = await api('/v1/connections?limit=50&after=' + encodeURIComponent(cursor));
        if (!visible || ticket !== generation) return;
        entries.push(...page.connections);
        cursor = page.next;
      }
      directory = new Map(entries.filter(entry => {
        const product = products.get(entry.product);
        return product && (product.nativeSql || product.connectionCatalogFormats?.length);
      }).map(entry => [entry.id, entry]));
      controls.connection.replaceChildren(option('', t('sqlSelect')));
      for (const entry of directory.values()) controls.connection.append(option(entry.id, entry.name + ' · ' + entry.product));
      controls.connection.value = directory.has(targetId) ? targetId : directory.keys().next().value || '';
      if (directory.size) controls.status.textContent = '';
      else setLabel(controls.status, 'sqlNoConnections');
      changeConnection();
    } catch (error) {
      if (visible && ticket === generation) controls.status.textContent = error.message;
    } finally {
      if (visible && ticket === generation && controls.status.dataset.sqlI18n === 'pending')
        delete controls.status.dataset.sqlI18n;
    }
  }

  function accountLabel(role) {
    const name = selected.roles[role]?.username ?? selected.username;
    const label = t(role === 'SOURCE' ? 'sqlRoleSource' : 'sqlRoleSink');
    return name ? label + ' · ' + name : label;
  }

  function changeConnection() {
    const previous = selected;
    const previousRole = controls.role.value;
    selected = directory.get(controls.connection.value) || null;
    targetId = selected?.id ?? '';
    const roles = ['SOURCE', 'SINK'].filter(role => Object.hasOwn(selected?.roles || {}, role));
    controls.role.replaceChildren(...roles.map(role => option(role, accountLabel(role))));
    if (previous?.id === selected?.id && roles.includes(previousRole)) controls.role.value = previousRole;
    refreshCatalog();
  }

  async function refreshCatalog() {
    const ticket = ++catalogGeneration;
    clearRelation();
    clearResult();
    const previousDatabase = controls.database.value;
    controls.database.replaceChildren(option('', t('sqlDefaultDatabase')));
    controls.tree.replaceChildren();
    renderControls();
    if (!selected || !controls.role.value) return;
    controls.tree.append(label('p', 'pending', 'subtle'));
    try {
      const listing = await api(route('sql-databases') + '?' + params());
      if (!current(ticket)) return;
      const databases = listing.databases || [];
      for (const database of databases) controls.database.append(option(database, database));
      controls.database.value = databases.includes(previousDatabase) ? previousDatabase :
        databases.length === 1 ? databases[0] : '';
      controls.tree.replaceChildren();
      for (const database of databases) {
        const branch = addBranch(controls.tree, database, {catalog: database}, ticket, false);
        if (databases.length === 1) branch.open = true;
      }
      if (!databases.length) controls.tree.append(label('p', 'sqlEmpty', 'subtle'));
      if (listing.truncated) controls.tree.append(label('p', 'sqlTruncated', 'subtle'));
      renderControls();
      filterTree();
    } catch (error) {
      if (current(ticket)) controls.tree.replaceChildren(node('p', error.message, 'error'));
    }
  }

  function addBranch(parent, caption, scope, ticket, leaf) {
    const branch = node('details', null, 'sql-tree-branch');
    const heading = node('summary', caption);
    const content = node('div', null, 'sql-tree-content');
    branch.dataset.sqlName = caption;
    branch.dataset.sqlLeaf = String(leaf);
    branch.append(heading, content);
    parent.append(branch);
    branch.addEventListener('toggle', () => {
      if (!branch.open || !current(ticket)) return;
      if (leaf) {
        if (!content.childElementCount) void loadRelation(scope, ticket, content);
        else void loadRelation(scope, ticket);
      } else if (!content.childElementCount) {
        void loadChildren(scope, ticket, content);
      }
    });
    return branch;
  }

  async function loadChildren(scope, ticket, content, after) {
    if (!after) content.replaceChildren(label('p', 'pending', 'subtle'));
    try {
      const page = await api(route('sql-catalog') + '?' + params(scope, after ? {after, limit: '50'} : {limit: '50'}));
      if (!current(ticket) || !content.isConnected) return;
      if (!after) content.replaceChildren();
      if (page.kind === 'SCHEMA') {
        if (!after) content.append(label('p', 'sqlSchemas', 'sql-tree-group'));
        for (const item of page.items) addBranch(content, item.name, {...scope, schema: item.name}, ticket, false);
      } else if (page.kind === 'TABLE') {
        for (const [key, match] of [['sqlTables', false], ['sqlViews', true]]) {
          const relations = page.items.filter(item => String(item.type).toUpperCase().includes('VIEW') === match);
          if (!relations.length) continue;
          let group = content.querySelector('[data-sql-group="' + key + '"]');
          if (!group) {
            group = node('div');
            group.dataset.sqlGroup = key;
            group.append(label('p', key, 'sql-tree-group'));
            content.append(group);
          }
          for (const item of relations) addBranch(group, item.name, {...scope, table: item.name}, ticket, true);
        }
      }
      if (!page.items.length && !after) content.append(label('p', 'sqlEmpty', 'subtle'));
      if (page.next) content.append(action(t('sqlMore'), event => {
        event.currentTarget.remove();
        void loadChildren(scope, ticket, content, page.next);
      }));
      filterTree();
    } catch (error) {
      if (current(ticket) && content.isConnected) content.append(node('p', error.message, 'error'));
    }
  }

  async function loadRelation(scope, ticket, branch) {
    const detailTicket = ++detailGeneration;
    const currentDetail = () => current(ticket) && detailTicket === detailGeneration;
    if (branch) branch.replaceChildren(label('p', 'pending', 'subtle'));
    try {
      const result = await api(route('sql-relation') + '?' + params(scope));
      if (!current(ticket)) return;
      const relation = result.relation;
      if (branch) {
        branch.replaceChildren(label('p', 'sqlFields', 'sql-tree-group'));
        for (const column of relation.columns) branch.append(action(column.name + ' · ' + column.nativeType, () => {
          controls.input.setRangeText(quote(column.name), controls.input.selectionStart, controls.input.selectionEnd, 'end');
          controls.input.focus();
        }));
        const indexes = relation.constraintsAndIndexes?.indexes || [];
        if (indexes.length) branch.append(label('p', 'sqlIndexes', 'sql-tree-group'),
          ...[...new Set(indexes.map(index => index.name).filter(Boolean))].map(name => node('div', name)));
      }
      if (!currentDetail()) return;
      currentScope = scope;
      if (!running) controls.database.value = scope.catalog;
      renderControls();
      renderRelation(relation);
    } catch (error) {
      if (current(ticket) && branch) branch.replaceChildren(node('p', error.message, 'error'));
      if (currentDetail()) {
        controls.relation.replaceChildren(node('p', error.message, 'error'));
        $('sql-relation-panel').hidden = false;
        $('sql-generate').disabled = true;
      }
    }
  }

  function grid(headers, rows) {
    const scroll = node('div', null, 'sql-grid-scroll');
    scroll.tabIndex = 0;
    const table = node('table', null, 'sql-result-grid');
    const head = table.createTHead().insertRow();
    for (const name of headers) {
      const cell = node('th', name);cell.scope = 'col';head.append(cell);
    }
    const body = table.createTBody();
    for (const values of rows) {
      const row = body.insertRow();
      for (const value of values) row.insertCell().textContent = value == null ? 'NULL' : String(value);
    }
    scroll.append(table);
    return scroll;
  }

  function renderRelation(relation) {
    $('sql-relation-panel').hidden = false;
    $('sql-generate').disabled = !products.get(selected.product)?.nativeSql;
    const name = [relation.catalog, relation.nativeSchema, relation.table].filter(Boolean).join('.');
    controls.relation.replaceChildren(node('h3', name + ' · ' + relation.type),
      grid([t('sqlName'), t('sqlType'), t('sqlNullable'), t('sqlDefault'), t('sqlComment')],
        relation.columns.map(column => [column.name, column.nativeType, column.nullable, column.defaultExpression, column.comment])));
    if (relation.comment) controls.relation.append(node('p', relation.comment, 'subtle'));
    for (const [kind, values] of Object.entries(relation.constraintsAndIndexes || {})) {
      if (!Array.isArray(values) || !values.length) continue;
      const title = kind === 'indexes' ? t('sqlIndexes') : kind;
      const columns = [...new Set(values.flatMap(value => Object.keys(value)))];
      controls.relation.append(node('h4', title), grid(columns, values.map(value => columns.map(key =>
        typeof value[key] === 'object' ? JSON.stringify(value[key]) : value[key]))));
    }
    if (relation.viewDefinition) controls.relation.append(label('h4', 'sqlViewDefinition'), node('pre', relation.viewDefinition));
  }

  function filterTree() {
    const filter = controls.filter.value.trim().toLowerCase();
    const branches = [...controls.tree.querySelectorAll('.sql-tree-branch')].reverse();
    for (const branch of branches) branch.hidden = Boolean(filter)
      && !branch.dataset.sqlName.toLowerCase().includes(filter)
      && ![...branch.querySelectorAll('.sql-tree-branch')].some(child => !child.hidden)
      && (branch.dataset.sqlLeaf === 'true' || branch.open);
  }

  function quote(identifier) {
    if (selected.product === 'SQLSERVER') return '[' + identifier.replaceAll(']', ']]') + ']';
    const delimiter = databaseQualified.has(selected.product) ? '`' : '"';
    return delimiter + identifier.replaceAll(delimiter, delimiter + delimiter) + delimiter;
  }

  function generate() {
    if (!currentScope || !selected) return;
    const names = [currentScope.schema || (databaseQualified.has(selected.product)
      ? currentScope.catalog : null), currentScope.table];
    const from = names.filter(Boolean).map(quote).join('.');
    controls.input.value = 'SELECT * FROM ' + from;
    controls.input.focus();
  }

  async function execute() {
    if (!visible || running || !selected || controls.execute.disabled) return;
    const sql = (controls.input.value.slice(controls.input.selectionStart, controls.input.selectionEnd)
      || controls.input.value).trim();
    if (!sql) { controls.input.focus(); return; }
    const ticket = generation;
    const payload = {revision: selected.revision, role: controls.role.value, sql, limit: 100};
    if (controls.database.value) payload.database = controls.database.value;
    running = true;
    clearResult();
    renderControls();
    setLabel($('sql-elapsed'), 'sqlResultWaiting');
    try {
      const output = await api(route('sql'), {method: 'POST', headers: {
        'Content-Type': 'application/json', 'X-Request-ID': bridge.requestId()
      }, body: JSON.stringify(payload)});
      if (!visible || ticket !== generation) return;
      $('sql-elapsed').textContent = window.RivomeshConnectionMetrics?.formatQuantity(output.elapsedMillis, 'milliseconds')
        ?? output.elapsedMillis + ' ms';
      if (!output.results.length) controls.results.append(label('p', 'sqlNoResults', 'subtle'));
      for (const result of output.results) {
        if (result.affectedRows != null) controls.results.append(node('p', t('sqlAffected') + ' · ' + result.affectedRows));
        else controls.results.append(grid(result.columns, result.rows));
        if (result.truncated) controls.results.append(label('p', 'sqlTruncated', 'subtle'));
      }
      if (output.moreResults) controls.results.append(label('p', 'sqlTruncated', 'subtle'));
    } catch (error) {
      if (!visible || ticket !== generation) return;
      $('sql-elapsed').textContent = '';
      controls.error.textContent = [error.message, error.detail].filter(Boolean).join(' ');
    } finally {
      delete $('sql-elapsed').dataset.sqlI18n;
      running = false;
      if (visible) renderControls();
    }
  }

  function setVisible(value) {
    if (visible === value) return;
    visible = value;
    if (value) void refreshDirectory();
    else {
      ++generation;
      ++catalogGeneration;
      clearRelation();
      clearResult();
    }
  }

  function open(entry) {
    if (running) return;
    targetId = entry?.id ?? targetId;
    bridge.openSqlWorkspace();
    if (visible && entry?.id && directory.has(entry.id) && controls.connection.value !== entry.id) {
      controls.connection.value = entry.id;
      changeConnection();
    }
  }

  function clear() {
    setVisible(false);
    directory.clear();
    products.clear();
    selected = null;
    targetId = '';
    controls.input.value = '';
    controls.tree.replaceChildren();
    controls.connection.replaceChildren();
    controls.role.replaceChildren();
    controls.database.replaceChildren();
    controls.filter.value = '';
  }

  controls.connection.onchange = changeConnection;
  controls.role.onchange = refreshCatalog;
  controls.database.onchange = renderControls;
  controls.filter.oninput = filterTree;
  $('sql-reload').onclick = () => { if (!running) void refreshDirectory(); };
  $('sql-generate').onclick = generate;
  $('sql-workspace-form').onsubmit = event => { event.preventDefault(); void execute(); };
  controls.input.addEventListener('keydown', event => {
    if (event.key === 'Enter' && (event.ctrlKey || event.metaKey)) {
      event.preventDefault();
      void execute();
    }
  });

  function render() {
    translateLabels();
    const connectionPlaceholder = controls.connection.querySelector('option[value=""]');
    const databasePlaceholder = controls.database.querySelector('option[value=""]');
    if (connectionPlaceholder) connectionPlaceholder.textContent = t('sqlSelect');
    if (databasePlaceholder) databasePlaceholder.textContent = t('sqlDefaultDatabase');
    for (const option of controls.role.options) option.textContent = accountLabel(option.value);
    renderControls();
  }

  translateLabels();
  window.RivomeshSqlWorkspace = {open, clear, setVisible, render};
})();
