(() => {
  'use strict';

  const bridge = window.RivomeshConfiguration;
  if (!bridge) return;
  const {t} = bridge;
  const types = ['BOOLEAN', 'INTEGER', 'BIGINT', 'TEXT'];
  const identifier = '[a-z_][a-z0-9_]{0,62}';
  const identifierPattern = new RegExp(`^${identifier}$`);
  const maxTables = 32;
  const maxColumns = 32;
  const maxProfileColumns = 256;
  const maxRows = 32;

  bridge.register({
    queryIdentity: '配置查询权限', queryWorkspaceObjects: '可查询的对象',
    queryWorkspaceObjectDetails: '对象结构', queryWorkspaceGenerate: '生成 SELECT',
    queryWorkspaceSuggestions: 'SQL 候选', queryWorkspaceIndexes: '索引',
    queryWorkspaceConfigureConnection: '请在连接详情中配置只读账号与查询权限。',
    connectionQueryWorkspace: '只读数据工作区', queryWorkspaceClose: '关闭', queryWorkspaceReload: '重新读取配置',
    queryWorkspaceReaders: '获准查询的账号', queryWorkspaceReaderHint: '输入账号 ID，用逗号或空格分开。留空并保存会撤销委派。替换查询档案后请重新授权。',
    queryWorkspaceSaveReaders: '保存查询授权', queryWorkspaceReadersSaved: '查询授权已保存。',
    queryWorkspaceNoGrants: '此节点没有可查询的连接。', CONNECTION_QUERY_READER_INVALID: '请核对账号 ID。账号须已启用且每个只填写一次。',
    queryWorkspaceProfile: '配置只读账号', queryWorkspaceSave: '保存查询配置', queryWorkspaceRevoke: '撤销查询配置',
    queryWorkspaceConfirmRevoke: '确认撤销', queryWorkspaceKeepProfile: '保留配置',
    queryWorkspaceRevokeHelp: '撤销会删除此执行节点上的查询配置。重新运行查询前需要重新配置。',
    queryWorkspaceProfileHelp: '使用独立账号，只授予下方批准的表和列读取权限。保存会替换整个读取范围。',
    queryWorkspaceTrust: 'TLS 信任文件可按需配置。请按连接和数据库的传输设置使用工作区。',
    queryWorkspaceProfileNone: '此执行节点尚无查询配置。', queryWorkspaceProfileActive: '查询配置已启用',
    queryWorkspaceProfileStale: '连接修订已改变。请为当前修订重新配置或撤销原有查询配置。',
    queryWorkspaceProfileSaved: '查询配置已保存。', queryWorkspaceProfileRevoked: '查询配置已撤销。',
    queryWorkspaceConnectionStale: '连接目录已更新。请关闭工作区、刷新连接目录后重新打开。',
    queryWorkspaceExecutor: '执行节点', queryWorkspaceRevision: '连接修订', queryWorkspaceProfileRevision: '查询配置修订',
    queryWorkspaceTableCount: '已批准的表数', queryWorkspaceLogin: '只读账号', queryWorkspaceCredential: '只读账号密码',
    queryWorkspaceTable: '批准的表', queryWorkspaceSchema: 'Schema', queryWorkspaceDatabase: '数据库', queryWorkspaceTableName: '表名',
    queryWorkspaceColumn: '列名', queryWorkspaceType: '数据类型', queryWorkspaceRedact: '遮蔽此列',
    queryWorkspaceAddTable: '添加表', queryWorkspaceRemoveTable: '移除表',
    queryWorkspaceAddColumn: '添加列', queryWorkspaceRemoveColumn: '移除列',
    queryWorkspaceRun: '运行查询', queryWorkspaceCancel: '取消查询', queryWorkspaceExecuting: '正在执行查询…',
    queryWorkspaceCancelling: '正在取消查询…', queryWorkspaceCancelled: '查询已取消。',
    queryWorkspaceNothingToCancel: '当前没有可取消的执行。',
    queryWorkspaceSql: 'SQL', queryWorkspaceParameters: '筛选参数（JSON 数组）', queryWorkspaceLimit: '最大行数（1–32）',
    queryWorkspaceSqlHelp: '选择批准的一张表并列出列名。可用等值筛选，按问号顺序在 JSON 数组中输入参数。查询最多显示 32 行。',
    queryWorkspaceResult: '查询结果', queryWorkspaceDownload: '下载结果 CSV', queryWorkspaceRows: '返回行数', queryWorkspaceNoRows: '未返回任何行。',
    queryWorkspaceTruncated: '结果达到行数或字段长度限制，部分内容已截断。',
    queryWorkspaceRedacted: '已遮蔽', queryWorkspaceNull: 'NULL', queryWorkspaceObserved: '执行时间',
    queryWorkspaceHistory: '查询历史', queryWorkspaceHistoryRefresh: '刷新历史',
    queryWorkspaceHistoryEmpty: '当前查询档案暂无记录。', queryWorkspaceHistoryUnavailable: '无法读取查询历史。',
    CONNECTION_QUERY_INVALID: '请核对 SELECT 语句、筛选参数和最大行数。',
    CONNECTION_QUERY_FORBIDDEN: '此账号或查询配置不允许读取选定的表、列或筛选值。',
    CONNECTION_QUERY_PROFILE_UNAVAILABLE: '当前执行节点的查询配置已不可用。请重新读取配置。',
    CONNECTION_QUERY_PROFILE_REJECTED: '数据库未通过只读账号、权限或表结构检查。',
    CONNECTION_QUERY_ALREADY_RUNNING: '此查询正在运行。', CONNECTION_QUERY_BUSY: '执行节点正在处理其它查询，请稍后再试。',
    CONNECTION_QUERY_TIMEOUT: '查询超时。请缩小筛选范围后重试。',
    CONNECTION_QUERY_AUDIT_UNAVAILABLE: '审计不可用，查询未能完成。', CONNECTION_QUERY_FAILED: '无法完成查询工作区请求。',
    CONNECTION_QUERY_PROFILE_INVALID: '请检查批准的表、列和类型，避免重复名称和系统 Schema。',
    CONNECTION_QUERY_PROFILE_CA_REQUIRED: '执行节点需要系统管理员安装可信 CA。',
    CONNECTION_QUERY_PROFILE_CHANGED: '查询配置已被修改。请重新读取后再操作。',
    CONNECTION_QUERY_PROFILE_CREDENTIALS_INVALID: '请输入独立的只读账号和新密码。',
    CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED: '查询工作区需要单地址连接，地址须包含数据库名称且不能附带连接参数。',
    CONNECTION_QUERY_PROFILE_PRODUCT_UNAVAILABLE: '此连接不支持查询工作区。'
  }, {
    queryIdentity: 'Configure query access', queryWorkspaceObjects: 'Authorized objects',
    queryWorkspaceObjectDetails: 'Object details', queryWorkspaceGenerate: 'Generate SELECT',
    queryWorkspaceSuggestions: 'SQL suggestions', queryWorkspaceIndexes: 'Indexes',
    queryWorkspaceConfigureConnection: 'Configure the read-only account and query access on the saved connection.',
    connectionQueryWorkspace: 'Read-only data workspace', queryWorkspaceClose: 'Close', queryWorkspaceReload: 'Reload profile',
    queryWorkspaceReaders: 'Accounts allowed to query', queryWorkspaceReaderHint: 'Enter account IDs separated by commas or spaces. Save an empty list to revoke access. Grant access again after replacing a query profile.',
    queryWorkspaceSaveReaders: 'Save query access', queryWorkspaceReadersSaved: 'Query access saved.',
    queryWorkspaceNoGrants: 'There are no query connections granted on this node.', CONNECTION_QUERY_READER_INVALID: 'Use distinct account IDs for enabled accounts.',
    queryWorkspaceProfile: 'Configure read-only access', queryWorkspaceSave: 'Save query profile', queryWorkspaceRevoke: 'Revoke query profile',
    queryWorkspaceConfirmRevoke: 'Confirm revocation', queryWorkspaceKeepProfile: 'Keep profile',
    queryWorkspaceRevokeHelp: 'Revoking deletes the query profile from this executor. Set up a profile again before running queries.',
    queryWorkspaceProfileHelp: 'Use a dedicated login with SELECT access to the approved tables and columns below. Saving replaces the full allowlist.',
    queryWorkspaceTrust: 'TLS trust files are optional. The workspace follows the connection and database transport settings.',
    queryWorkspaceProfileNone: 'This executor has no query profile.', queryWorkspaceProfileActive: 'Query profile active',
    queryWorkspaceProfileStale: 'The connection revision changed. Configure access for the current revision or revoke the existing profile.',
    queryWorkspaceProfileSaved: 'Query profile saved.', queryWorkspaceProfileRevoked: 'Query profile revoked.',
    queryWorkspaceConnectionStale: 'The connection changed. Close the workspace, refresh the connection directory, and reopen it.',
    queryWorkspaceExecutor: 'Executor', queryWorkspaceRevision: 'Connection revision', queryWorkspaceProfileRevision: 'Profile revision',
    queryWorkspaceTableCount: 'Approved tables', queryWorkspaceLogin: 'Read-only login', queryWorkspaceCredential: 'Read-only password',
    queryWorkspaceTable: 'Approved table', queryWorkspaceSchema: 'Schema', queryWorkspaceDatabase: 'Database', queryWorkspaceTableName: 'Table name',
    queryWorkspaceColumn: 'Column name', queryWorkspaceType: 'Data type', queryWorkspaceRedact: 'Redact this column',
    queryWorkspaceAddTable: 'Add table', queryWorkspaceRemoveTable: 'Remove table',
    queryWorkspaceAddColumn: 'Add column', queryWorkspaceRemoveColumn: 'Remove column',
    queryWorkspaceRun: 'Run query', queryWorkspaceCancel: 'Cancel query', queryWorkspaceExecuting: 'Running query…',
    queryWorkspaceCancelling: 'Cancelling query…', queryWorkspaceCancelled: 'Query cancelled.',
    queryWorkspaceNothingToCancel: 'No execution is available to cancel.',
    queryWorkspaceSql: 'SQL', queryWorkspaceParameters: 'Filter parameters (JSON array)', queryWorkspaceLimit: 'Maximum rows (1–32)',
    queryWorkspaceSqlHelp: 'List columns from one approved table. For equality filters, enter parameter values in question-mark order. Queries show up to 32 rows.',
    queryWorkspaceResult: 'Query results', queryWorkspaceDownload: 'Download results as CSV', queryWorkspaceRows: 'Returned rows', queryWorkspaceNoRows: 'The query returned zero rows.',
    queryWorkspaceTruncated: 'The results reached a row or value-length limit and were truncated.',
    queryWorkspaceRedacted: 'Redacted', queryWorkspaceNull: 'NULL', queryWorkspaceObserved: 'Observed at',
    queryWorkspaceHistory: 'Query history', queryWorkspaceHistoryRefresh: 'Refresh history',
    queryWorkspaceHistoryEmpty: 'No entries for this query profile.', queryWorkspaceHistoryUnavailable: 'Query history is unavailable.',
    CONNECTION_QUERY_INVALID: 'Check the SELECT statement, filter parameters, and row limit.',
    CONNECTION_QUERY_FORBIDDEN: 'The account or query profile does not allow the selected table, columns, or filters.',
    CONNECTION_QUERY_PROFILE_UNAVAILABLE: 'This executor’s query profile is no longer available. Reload the profile.',
    CONNECTION_QUERY_PROFILE_REJECTED: 'The database rejected the read-only login, permissions, or table structure.',
    CONNECTION_QUERY_ALREADY_RUNNING: 'This query is already running.', CONNECTION_QUERY_BUSY: 'The executor is handling other queries. Try again shortly.',
    CONNECTION_QUERY_TIMEOUT: 'The query timed out. Try a narrower filter.',
    CONNECTION_QUERY_AUDIT_UNAVAILABLE: 'Audit is unavailable. The query could not complete.', CONNECTION_QUERY_FAILED: 'The query workspace request failed.',
    CONNECTION_QUERY_PROFILE_INVALID: 'Check the approved tables, columns, and types. Use unique names and application schemas.',
    CONNECTION_QUERY_PROFILE_CA_REQUIRED: 'A system administrator must install the trusted CA on the executor.',
    CONNECTION_QUERY_PROFILE_CHANGED: 'The query profile changed. Reload the profile before continuing.',
    CONNECTION_QUERY_PROFILE_CREDENTIALS_INVALID: 'Enter a separate read-only login and password.',
    CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED: 'Use a single-address connection with a database name and no URL parameters.',
    CONNECTION_QUERY_PROFILE_PRODUCT_UNAVAILABLE: 'The query workspace is unavailable for this connection.'
  });

  let active = null;

  function element(tag, value, className) {
    const node = document.createElement(tag);
    if (value != null) node.textContent = value;
    if (className) node.className = className;
    return node;
  }

  function caption(tag, key, className) {
    const node = element(tag, t(key), className);
    node.dataset.queryWorkspaceI18n = key;
    return node;
  }

  function button(key, click, className = 'quiet') {
    const node = caption('button', key, className);
    node.type = 'button';
    if (click) node.onclick = click;
    return node;
  }

  function input(type, attributes = {}) {
    const node = element('input');
    node.type = type;
    for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
    return node;
  }

  function nameInput() {
    return input('text', {pattern: identifier, maxlength: 63, autocomplete: 'off', required: ''});
  }

  function label(key, control) {
    const node = element('label');
    node.append(caption('span', key), control);
    return node;
  }

  function live(node, role = 'status') {
    node.setAttribute('role', role);
    return node;
  }

  function json(method, value) {
    const headers = {'Content-Type': 'application/json'};
    if (bridge.requestId) headers['X-Request-ID'] = bridge.requestId();
    return {method, headers, body: typeof value === 'string' ? value : JSON.stringify(value)};
  }

  function failure(code) {
    return Object.assign(new Error(code), {code});
  }

  function handleFailure(state, error) {
    const code = typeof error?.code === 'string' && /^[A-Z][A-Z0-9_]{0,90}$/.test(error.code)
      ? error.code : 'CONNECTION_QUERY_FAILED';
    state.error = code;
    if (code === 'CONNECTION_REVISION_CHANGED') state.connectionStale = true;
    if (state.connectionStale || ['FORBIDDEN', 'CONNECTION_QUERY_PROFILE_CHANGED', 'CONNECTION_QUERY_PROFILE_UNAVAILABLE'].includes(code)) {
      state.profileKnown = false;
      state.result = null;
      resetHistory(state);
      state.credential.value = '';
      state.revokeConfirmation.hidden = true;
    }
  }

  function profileMetadata(result) {
    const profile = result?.profile;
    if (profile === null) return null;
    if (!profile || !['ACTIVE', 'STALE'].includes(profile.state) || typeof profile.profileRevision !== 'string'
        || typeof profile.connectionRevision !== 'string' || typeof profile.executor !== 'string'
        || !Number.isInteger(profile.tableCount) || profile.tableCount < 1 || profile.tableCount > maxTables) {
      throw failure('CONNECTION_QUERY_FAILED');
    }
    return {state: profile.state, profileRevision: profile.profileRevision, connectionRevision: profile.connectionRevision,
      executor: profile.executor, tableCount: profile.tableCount, readers: Array.isArray(profile.readers) ? profile.readers : []};
  }

  function applyProfile(state, result) {
    const profile = profileMetadata(result);
    if (profile?.profileRevision !== state.profile?.profileRevision || profile?.state !== 'ACTIVE') {
      state.result = null;
      resetHistory(state);
    }
    state.profile = profile;
    state.completion.hide();
    state.authorizedRelations=[];
    state.readers.value = profile?.readers.join(', ') ?? '';
    state.profileKnown = true;
    state.revokeConfirmation.hidden = true;
    state.profileEditor.open = !profile || profile.state === 'STALE' || profile.connectionRevision !== state.entry.revision;
    if (!state.manage && profile?.state === 'ACTIVE') void loadCatalog(state);
    else state.catalog?.replaceChildren();
  }

  async function loadCatalog(state) {
    const revision = state.profile.profileRevision;
    const request = ++state.catalogRequest;
    const current = () => active === state && state.catalogRequest === request && state.profile?.profileRevision === revision;
    state.catalog.replaceChildren(caption('p', 'pending', 'subtle'));
    const query = new URLSearchParams({revision: state.entry.revision});
    try {
      const response = await bridge.api(`${state.route}/query-catalog?${query}`);
      if (!current()) return;
      state.authorizedRelations=response.relations.filter(table=>identifierPattern.test(table.schema)&&identifierPattern.test(table.name));
      const objects = element('section'), list = element('ul'), details = element('section');
      const groups = new Map();
      for (const table of state.authorizedRelations) {
        if (!groups.has(table.schema)) {
          const group = element('li'), branch = element('details'), children = element('ul');
          branch.open = true;branch.append(element('summary', table.schema),children);group.append(branch);list.append(group);
          groups.set(table.schema, children);
        }
        const row = element('li'), qualified = `${table.schema}.${table.name}`;
        const choose = element('button', table.name, 'quiet');choose.type = 'button';
        choose.onclick = async () => {
          const ticket = ++state.relationRequest;
          details.replaceChildren(caption('p', 'pending', 'subtle'));
          try {
            const parameters = new URLSearchParams(query);
            parameters.set('schema', table.schema);parameters.set('table', table.name);
            const relation = await bridge.api(`${state.route}/query-catalog?${parameters}`);
            if (!current() || ticket !== state.relationRequest) return;
            details.replaceChildren(element('h4', qualified + ' · ' + relation.type));
            if (relation.comment) details.append(element('p', relation.comment, 'subtle'));
            const columns = element('ul');
            for (const column of relation.columns) {
              if (identifierPattern.test(column.name)) columns.append(element('li',
                [column.name, column.nativeType, column.comment].filter(Boolean).join(' · ')));
            }
            details.append(columns);
            if (Object.keys(relation.indexes).length) {
              const indexes = element('ul');
              for (const [name, fields] of Object.entries(relation.indexes)) indexes.append(element('li', name + ' · ' + fields.join(', ')));
              details.append(caption('h5', 'queryWorkspaceIndexes'), indexes);
            }
            const fields = relation.columns.filter(column => column.queryable !== false)
              .map(column => column.name).filter(name => identifierPattern.test(name));
            if (relation.type === 'TABLE' && fields.length) details.append(button('queryWorkspaceGenerate', () => {
              state.sql.value = `SELECT ${fields.join(', ')} FROM ${qualified}`;
              state.completion.hide();
              state.parameters.value = '';state.sql.focus();
            }));
          } catch (error) {
            if (current() && ticket === state.relationRequest) details.replaceChildren(element('p', error.message, 'error'));
          }
        };
        row.append(choose);groups.get(table.schema).append(row);
      }
      objects.append(caption('h3', 'queryWorkspaceObjects'),element('p', response.database, 'subtle'),list);
      details.append(caption('h3','queryWorkspaceObjectDetails'));
      state.catalog.replaceChildren(objects,details);
    } catch (error) {
      if (current()) state.catalog.replaceChildren(element('p',error.message,'error'));
    }
  }

  function profileLocked(state) {
    return state.profileBusy || Boolean(state.query) || state.connectionStale || !state.profileKnown;
  }

  function queryReady(state) {
    return !profileLocked(state) && state.profile?.state === 'ACTIVE'
      && state.profile.connectionRevision === state.entry.revision;
  }

  function queryCompletions(state, range, script) {
    const schema=/([a-z_][a-z0-9_]*)\.$/i.exec(script.slice(0,range.start))?.[1];
    if (schema) return state.authorizedRelations.filter(table=>table.schema===schema)
      .map(table=>({label:table.name,value:table.name}));
    const fields=state.authorizedRelations.flatMap(table=>(table.columns||[]).map(column=>column.name)
      .filter(name=>identifierPattern.test(name)));
    return [...state.authorizedRelations.map(table=>({label:table.name,value:table.schema+'.'+table.name})),
      ...[...fields,'SELECT','FROM','WHERE','AND'].map(value=>({label:value,value}))];
  }

  function resetHistory(state) {
    ++state.historyRequest;
    state.historyEntries = null;
    state.historyLoading = false;
    state.historyFailed = false;
    state.history.open = false;
  }

  async function loadHistory(state) {
    if (active !== state || !queryReady(state) || !canQuery()) return;
    const profileRevision = state.profile.profileRevision, ticket = ++state.historyRequest;
    const current = () => active === state && state.historyRequest === ticket && state.profile?.profileRevision === profileRevision;
    const params = new URLSearchParams({revision: state.entry.revision, profileRevision});
    state.historyLoading = true;
    state.historyFailed = false;
    renderHistory(state);
    try {
      const page = await bridge.api(`${state.route}/query/history?${params}`);
      if (current()) state.historyEntries = page.entries;
    } catch (error) {
      if (current()) {
        state.historyEntries = null;
        state.historyFailed = true;
        if (['FORBIDDEN', 'CONNECTION_QUERY_FORBIDDEN', 'CONNECTION_QUERY_PROFILE_CHANGED',
          'CONNECTION_QUERY_PROFILE_UNAVAILABLE', 'CONNECTION_REVISION_CHANGED'].includes(error?.code)) {
          state.profileKnown = false;
          state.result = null;
          resetHistory(state);
          handleFailure(state, error);
          render();
        }
      }
    } finally {
      if (current()) {
        state.historyLoading = false;
        renderHistory(state);
      }
    }
  }

  function renderHistory(state) {
    state.history.hidden = state.manage || !state.profileKnown || state.profile?.state !== 'ACTIVE' || state.connectionStale;
    state.historyRefresh.disabled = state.historyLoading || !queryReady(state);
    state.historyStatus.textContent = state.historyLoading ? t('pending')
      : state.historyFailed ? t('queryWorkspaceHistoryUnavailable')
      : state.historyEntries?.length === 0 ? t('queryWorkspaceHistoryEmpty') : '';
    state.historyList.replaceChildren(...(state.history.hidden ? [] : state.historyEntries || []).map(entry => {
      const line = element('li'), at = new Date(entry.at);
      const outcome = entry.outcome === 'READ' ? t('SUCCEEDED') : bridge.explain(`CONNECTION_QUERY_${entry.outcome}`);
      const summary = [outcome, entry.elapsedMillis == null ? null : `${entry.elapsedMillis} ms`,
        entry.returnedRows == null ? null : `${t('queryWorkspaceRows')} · ${entry.returnedRows}`,
        entry.truncated ? t('queryWorkspaceTruncated') : null].filter(Boolean);
      line.append(element('time', at.toLocaleString()), element('span', ' · ' + summary.join(' · '), 'subtle'));
      if (entry.statement) line.append(element('code', entry.statement));
      return line;
    }));
  }

  async function loadProfile(state) {
    if (active !== state || state.profileBusy || state.query || state.connectionStale) return;
    state.profileBusy = true;
    state.profileKnown = false;
    state.error = null;
    state.profileNotice = null;
    state.credential.value = '';
    render();
    try {
      const result = await bridge.api(`${state.route}/query-profile?${new URLSearchParams({revision: state.entry.revision})}`);
      if (active === state) applyProfile(state, result);
    } catch (error) {
      if (active === state) handleFailure(state, error);
    } finally {
      if (active === state) { state.profileBusy = false; render(); }
    }
  }

  function columnCount(state) {
    return state.tables.reduce((total, table) => total + table.columns.length, 0);
  }

  function addColumn(state, table) {
    if (table.columns.length >= maxColumns || columnCount(state) >= maxProfileColumns) return;
    const row = element('div', null, 'form-grid'), name = nameInput(), type = element('select');
    name.dataset.queryWorkspaceColumn = '';
    for (const value of types) {
      const option = element('option', value); option.value = value; type.append(option);
    }
    type.value = 'TEXT';
    const redacted = input('checkbox');
    const column = {row, name, type, redacted};
    column.remove = button('queryWorkspaceRemoveColumn', () => {
      if (profileLocked(state) || table.columns.length === 1) return;
      table.columns = table.columns.filter(item => item !== column);
      row.remove(); render();
    });
    row.append(label('queryWorkspaceColumn', name), label('queryWorkspaceType', type),
      label('queryWorkspaceRedact', redacted), column.remove);
    table.columns.push(column); table.columnList.append(row);
  }

  function addTable(state) {
    if (state.tables.length >= maxTables || columnCount(state) >= maxProfileColumns) return;
    const block = element('fieldset', null, 'target-settings');
    const fields = element('div', null, 'form-grid');
    const schema = nameInput(), name = nameInput(), columnList = element('div');
    schema.dataset.queryWorkspaceSchema = ''; name.dataset.queryWorkspaceTable = '';
    const table = {block, schema, name, columnList, columns: []};
    const actions = element('div', null, 'detail-actions');
    table.add = button('queryWorkspaceAddColumn', () => {
      if (profileLocked(state)) return;
      addColumn(state, table); render();
    });
    table.remove = button('queryWorkspaceRemoveTable', () => {
      if (profileLocked(state) || state.tables.length === 1) return;
      state.tables = state.tables.filter(item => item !== table);
      block.remove(); render();
    });
    const namespace = window.RivomeshLegacyJdbcProfiles?.[state.entry.product]?.restrictedQueryNamespace;
    const qualifier = namespace === 'DATABASE' ? 'queryWorkspaceDatabase' : 'queryWorkspaceSchema';
    fields.append(label(qualifier, schema), label('queryWorkspaceTableName', name));
    actions.append(table.add, table.remove);
    block.append(caption('legend', 'queryWorkspaceTable'), fields, columnList, actions);
    state.tables.push(table); state.tableList.append(block); addColumn(state, table);
  }

  function provisionPayload(state) {
    const login = state.login.value;
    const credential = state.credential.value;
    if (!identifierPattern.test(login) || !credential || credential.length > 4096) {
      throw failure('CONNECTION_QUERY_PROFILE_CREDENTIALS_INVALID');
    }
    const seenTables = new Set();
    const tables = state.tables.map(table => {
      const schema = table.schema.value, name = table.name.value;
      if (!identifierPattern.test(schema) || !identifierPattern.test(name) || schema.startsWith('pg_')
          || schema === 'information_schema' || seenTables.has(`${schema}.${name}`)) {
        throw failure('CONNECTION_QUERY_PROFILE_INVALID');
      }
      seenTables.add(`${schema}.${name}`);
      const seenColumns = new Set();
      const columns = table.columns.map(column => {
        const name = column.name.value, type = column.type.value;
        if (!identifierPattern.test(name) || !types.includes(type) || seenColumns.has(name)) {
          throw failure('CONNECTION_QUERY_PROFILE_INVALID');
        }
        seenColumns.add(name);
        return {name, type, redacted: column.redacted.checked};
      });
      return {schema, table: name, columns};
    });
    return {expectedRevision: state.entry.revision, expectedProfileRevision: state.profile?.profileRevision ?? null,
      login, credential, tables};
  }

  async function mutateProfile(state, method) {
    if (active !== state || profileLocked(state) || !bridge.can('ACCOUNT_ADMIN')) return;
    if (method === 'DELETE' && (!state.profile || state.revokeConfirmation.hidden)) return;
    state.error = null;
    state.profileNotice = null;
    let request;
    try {
      request = json(method, method === 'PUT' ? provisionPayload(state) : {
        expectedRevision: state.entry.revision, expectedProfileRevision: state.profile.profileRevision
      });
    } catch (error) {
      handleFailure(state, error); render(); return;
    }
    state.credential.value = '';
    state.profileBusy = true;
    state.result = null;
    render();
    try {
      const result = await bridge.api(`${state.route}/query-profile`, request);
      if (active !== state) return;
      applyProfile(state, result);
      state.profileNotice = method === 'PUT' ? 'queryWorkspaceProfileSaved' : 'queryWorkspaceProfileRevoked';
    } catch (error) {
      if (active === state) handleFailure(state, error);
    } finally {
      if (active === state) { state.profileBusy = false; render(); }
    }
  }

  async function saveReaders(state) {
    if (active !== state || !queryReady(state) || !bridge.can('ACCOUNT_ADMIN')) return;
    state.error = null;
    state.profileNotice = null;
    state.profileBusy = true;
    const readers = state.readers.value.split(/[\s,]+/).filter(Boolean);
    render();
    try {
      const result = await bridge.api(`${state.route}/query-profile/readers`, json('PUT', {
        expectedRevision: state.entry.revision, expectedProfileRevision: state.profile.profileRevision, readers
      }));
      if (active !== state) return;
      applyProfile(state, result);
      state.profileNotice = 'queryWorkspaceReadersSaved';
    } catch (error) {
      if (active === state) handleFailure(state, error);
    } finally {
      if (active === state) { state.profileBusy = false; render(); }
    }
  }

  function canQuery() { return bridge.can('ACCOUNT_ADMIN') || bridge.can('TASK_READ'); }

  function queryId() {
    const bytes = crypto.getRandomValues(new Uint8Array(16));
    bytes[6] = (bytes[6] & 15) | 64;
    bytes[8] = (bytes[8] & 63) | 128;
    const hex = Array.from(bytes, byte => byte.toString(16).padStart(2, '0')).join('');
    return [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join('-');
  }

  function queryPayload(state, id) {
    const sql = state.sql.value.trim(), limit = Number(state.limit.value);
    const parameters = state.parameters.value.trim() || '[]';
    let decoded;
    try { decoded = JSON.parse(parameters); }
    catch { throw failure('CONNECTION_QUERY_INVALID'); }
    if (!sql || sql.length > 4096 || !Number.isInteger(limit) || limit < 1 || limit > maxRows
        || parameters.length > 8192 || !Array.isArray(decoded) || decoded.length > 8 || decoded.some(value =>
          !(typeof value === 'boolean' || Number.isInteger(value) || typeof value === 'string' && Array.from(value).length <= 128))) {
      throw failure('CONNECTION_QUERY_INVALID');
    }
    // Forward the validated JSON array verbatim so BIGINT values keep their original digits.
    const prefix = JSON.stringify({expectedRevision: state.entry.revision, queryId: id, sql, limit});
    return `${prefix.slice(0, -1)},"parameters":${parameters}}`;
  }

  async function execute(state) {
    if (active !== state || !queryReady(state) || !canQuery()) return;
    state.error = null;
    state.result = null;
    state.queryNotice = null;
    const attempt = {id: queryId(), cancelling: false, cancelled: false};
    let payload;
    try { payload = queryPayload(state, attempt.id); }
    catch (error) { handleFailure(state, error); render(); return; }
    const usingRunButton = document.activeElement === state.run;
    state.query = attempt;
    render();
    if (usingRunButton) state.cancel.focus({preventScroll: true});
    try {
      const result = await bridge.api(`${state.route}/query`, json('POST', payload));
      if (active !== state || attempt.cancelled) return;
      if (result?.queryId !== attempt.id || result.revision !== state.entry.revision || result.executor !== state.profile.executor
          || !Array.isArray(result.columns) || result.columns.length < 1 || result.columns.length > 12
          || !Array.isArray(result.rows) || result.rows.length > maxRows) {
        throw failure('CONNECTION_QUERY_FAILED');
      }
      state.queryNotice = null;
      state.result = result;
    } catch (error) {
      if (active !== state) return;
      if (error?.code === 'CONNECTION_QUERY_CANCELLED' || attempt.cancelled) state.queryNotice = 'queryWorkspaceCancelled';
      else handleFailure(state, error);
    } finally {
      if (active === state) {
        const focused = document.activeElement;
        state.query = null;
        state.historyEntries = null;
        render();
        if (state.history.open) void loadHistory(state);
        if (focused === state.cancel && !state.run.disabled) state.run.focus({preventScroll: true});
      }
    }
  }

  function cancelRequest(state, attempt) {
    return bridge.api(`${state.route}/query/cancel`, json('POST', {
      expectedRevision: state.entry.revision, queryId: attempt.id
    }));
  }

  async function cancel(state) {
    const attempt = state.query;
    if (active !== state || !attempt || attempt.cancelling || attempt.cancelled || !canQuery()) return;
    attempt.cancelling = true;
    state.error = null;
    state.queryNotice = null;
    render();
    try {
      const result = await cancelRequest(state, attempt);
      if (active !== state || state.query !== attempt) return;
      if (typeof result?.cancelled !== 'boolean') throw failure('CONNECTION_QUERY_FAILED');
      attempt.cancelled = result.cancelled;
      state.queryNotice = result.cancelled ? 'queryWorkspaceCancelled' : 'queryWorkspaceNothingToCancel';
    } catch (error) {
      if (active === state && state.query === attempt) handleFailure(state, error);
    } finally {
      attempt.cancelling = false;
      if (active === state) render();
    }
  }

  function resultTable(result) {
    const scroller = element('div', null, 'structure-table');
    scroller.tabIndex = 0;
    scroller.setAttribute('role', 'region');
    scroller.setAttribute('aria-label', t('queryWorkspaceResult'));
    const table = element('table'), head = element('thead'), heading = element('tr'), body = element('tbody');
    table.append(element('caption', t('queryWorkspaceResult'), 'sr-only'));
    for (const column of result.columns) {
      const cell = element('th', typeof column?.name === 'string' ? column.name : '');
      cell.scope = 'col'; heading.append(cell);
    }
    head.append(heading);
    for (const values of result.rows) {
      const row = element('tr');
      for (let index = 0; index < result.columns.length; index++) {
        const value = typeof values?.[index] === 'string' ? values[index] : null;
        const redacted = result.columns[index]?.redacted === true;
        const field = redacted ? t('queryWorkspaceRedacted') : value === null ? t('queryWorkspaceNull') : value;
        row.append(element('td', field, redacted || value === null ? 'subtle' : ''));
      }
      body.append(row);
    }
    table.append(head, body); scroller.append(table);
    return scroller;
  }

  function csvCell(value) {
    let text = typeof value === 'string' ? value : '';
    // Keep formula-like text inert when a spreadsheet opens the CSV.
    if (/^[\s\p{Cc}\p{Cf}]*[=+\-@＝＋－＠]/u.test(text) || /^[\t\r\n]/.test(text)) text = "'" + text;
    return '"' + text.replaceAll('"', '""') + '"';
  }

  function downloadResult(state, result) {
    if (active !== state || state.result !== result || !queryReady(state) || !canQuery()) return;
    const headings = result.columns.map(column => csvCell(column?.name)).join(',');
    const lines = result.rows.map(row => result.columns.map((column, index) =>
      csvCell(column?.redacted === true ? null : row?.[index])).join(','));
    const file = new Blob(['\ufeff' + [headings, ...lines].join('\r\n') + '\r\n'], {type: 'text/csv;charset=utf-8'});
    const objectUrl = URL.createObjectURL(file);
    const link = element('a');
    link.href = objectUrl;
    link.download = 'rivomesh-query.csv';
    document.body.append(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(objectUrl), 1000);
  }

  function renderResults(state) {
    const locale = document.documentElement.lang;
    if (state.renderedResult === state.result && state.resultLocale === locale) return;
    state.renderedResult = state.result;
    state.resultLocale = locale;
    state.output.replaceChildren();
    if (!state.result) return;
    const result = state.result;
    const date = new Date(result.observedAt);
    const summary = [`${t('queryWorkspaceExecutor')} · ${result.executor}`,
      `${t('queryWorkspaceRevision')} · ${result.revision}`];
    if (Number.isFinite(date.getTime())) summary.push(`${t('queryWorkspaceObserved')} · ${date.toLocaleString(locale || undefined)}`);
    state.output.append(element('p', summary.join(' / '), 'subtle'),
      button('queryWorkspaceDownload', () => downloadResult(state, result)));
    if (result.truncated) state.output.append(element('p', t('queryWorkspaceTruncated'), 'callout'));
    if (result.rows.length) state.output.append(resultTable(result));
  }

  function render() {
    const state = active;
    if (!state) return;
    if (!canQuery() || state.manage && !bridge.can('ACCOUNT_ADMIN')) { close(); return; }
    state.title.textContent = `${t(state.manage ? 'queryIdentity' : 'connectionQueryWorkspace')} · ${state.entry.name || state.entry.id}`;
    state.exit.setAttribute('aria-label', t('queryWorkspaceClose'));
    for (const node of state.dialog.querySelectorAll('[data-query-workspace-i18n]')) node.textContent = t(node.dataset.queryWorkspaceI18n);
    const {profile, profileBusy, profileKnown, connectionStale, query} = state;
    const stale = profile && (profile.state === 'STALE' || profile.connectionRevision !== state.entry.revision);
    const label = connectionStale ? 'queryWorkspaceConnectionStale' : profileBusy ? 'pending' : !profileKnown ? null
      : state.profileNotice ?? (stale ? 'queryWorkspaceProfileStale' : profile ? 'queryWorkspaceProfileActive'
        : state.manage ? 'queryWorkspaceProfileNone' : 'queryWorkspaceConfigureConnection');
    state.profileStatus.textContent = label ? t(label) : '';
    state.profileMetadata.textContent = profile ? [
      `${t('queryWorkspaceExecutor')} · ${profile.executor}`, `${t('queryWorkspaceRevision')} · ${profile.connectionRevision}`,
      `${t('queryWorkspaceProfileRevision')} · ${profile.profileRevision}`, `${t('queryWorkspaceTableCount')} · ${profile.tableCount}`
    ].join(' / ') : '';
    state.reload.disabled = profileBusy || Boolean(query) || connectionStale;
    state.profileFields.disabled = profileLocked(state);
    state.revoke.disabled = state.profileFields.disabled || !profile;
    state.confirm.disabled = state.revoke.disabled;
    state.saveReaders.disabled = !queryReady(state);
    state.readers.disabled = state.saveReaders.disabled;
    const total = columnCount(state);
    state.add.disabled = state.tables.length >= maxTables || total >= maxProfileColumns;
    for (const table of state.tables) {
      table.add.disabled = table.columns.length >= maxColumns || total >= maxProfileColumns;
      table.remove.disabled = state.tables.length === 1;
      for (const column of table.columns) column.remove.disabled = table.columns.length === 1;
    }
    state.queryFields.disabled = !queryReady(state);
    state.suggestions.setAttribute('aria-label', t('queryWorkspaceSuggestions'));
    if (state.queryFields.disabled) state.completion.hide();
    state.run.disabled = state.queryFields.disabled;
    state.cancel.disabled = !query || query.cancelling || query.cancelled;
    state.queryStatus.textContent = query?.cancelling ? t('queryWorkspaceCancelling')
      : state.queryNotice ? t(state.queryNotice) : query ? t('queryWorkspaceExecuting')
      : state.result?.rows.length === 0 ? t('queryWorkspaceNoRows')
      : state.result ? `${t('queryWorkspaceRows')} · ${state.result.rows.length}` : '';
    state.errorNode.textContent = state.error && !connectionStale ? bridge.explain(state.error) : '';
    renderResults(state);
    renderHistory(state);
  }

  function close() {
    closePicker();
    const state = active;
    if (!state) return;
    active = null;
    if (state.query && !state.query.cancelling && !state.query.cancelled && canQuery()) {
      void cancelRequest(state, state.query).catch(() => {});
    }
    state.credential.value = '';
    state.parameters.value = '';
    state.sql.value = '';
    state.result = null;
    state.output.replaceChildren();
    state.completion.hide();
    state.dialog.close(); state.dialog.remove();
  }

  function open(entry, manage = false) {
    const profile = window.RivomeshLegacyJdbcProfiles?.[entry?.product];
    if (!canQuery() || !(entry?.restrictedQuery ?? (Boolean(profile?.restrictedQueryHelp) || profile?.workspace?.restrictedQuery))
        || typeof entry.id !== 'string' || typeof entry.revision !== 'string') return;
    if (manage && !bridge.can('ACCOUNT_ADMIN')) return;
    close();
    const dialog = element('dialog'), title = element('h2'), exit = element('button', '×', 'quiet');
    title.id = 'connection-query-title'; dialog.setAttribute('aria-labelledby', title.id);
    exit.type = 'button'; exit.onclick = close;
    dialog.addEventListener('cancel', event => { event.preventDefault(); close(); });
    const state = {entry: {id: entry.id, name: entry.name, revision: entry.revision, product: entry.product}, route: `/connections/${encodeURIComponent(entry.id)}`,
      dialog, title, exit, manage, catalogRequest: 0, relationRequest: 0, tables: [], profileBusy: false,
      profileKnown: false, profile: null, query: null, result: null, historyRequest: 0,
      historyEntries: null, historyLoading: false, historyFailed: false, authorizedRelations: []};

    const profilePanel = element('section');
    state.profileStatus = live(element('p', null, 'callout'));
    state.profileMetadata = element('p', null, 'subtle');
    state.reload = button('queryWorkspaceReload', () => loadProfile(state));
    state.revoke = button('queryWorkspaceRevoke', () => { state.revokeConfirmation.hidden = false; });
    const profileActions = element('div', null, 'detail-actions'); profileActions.append(state.reload, state.revoke);
    state.revokeConfirmation = element('section', null, 'callout'); state.revokeConfirmation.hidden = true;
    state.confirm = button('queryWorkspaceConfirmRevoke', () => mutateProfile(state, 'DELETE'));
    const keep = button('queryWorkspaceKeepProfile', () => { state.revokeConfirmation.hidden = true; });
    state.revokeConfirmation.append(caption('p', 'queryWorkspaceRevokeHelp'), state.confirm, keep);

    const profileForm = element('form'), credentials = element('div', null, 'form-grid');
    state.profileEditor = element('details'); state.profileFields = element('fieldset');
    state.login = nameInput(); state.credential = input('password', {required: '', maxlength: 4096, autocomplete: 'new-password'});
    credentials.append(label('queryWorkspaceLogin', state.login), label('queryWorkspaceCredential', state.credential));
    state.tableList = element('div');
    state.add = button('queryWorkspaceAddTable', () => { if (!profileLocked(state)) { addTable(state); render(); } });
    const provision = button('queryWorkspaceSave', null, 'primary'); provision.type = 'submit';
    const provisionActions = element('div', null, 'detail-actions'); provisionActions.append(state.add, provision);
    state.profileFields.append(credentials, state.tableList, provisionActions);
    profileForm.append(state.profileFields);
    profileForm.onsubmit = event => { event.preventDefault(); mutateProfile(state, 'PUT'); };
    const profileHelp = profile?.restrictedQueryHelp || 'queryWorkspaceProfileHelp';
    state.profileEditor.append(caption('summary', 'queryWorkspaceProfile'), caption('p', profileHelp, 'subtle'),
      caption('p', 'queryWorkspaceTrust', 'subtle'), profileForm);
    state.readers = input('text', {maxlength: 13000, autocomplete: 'off'});
    state.saveReaders = button('queryWorkspaceSaveReaders', () => saveReaders(state));
    const grants = element('details');
    grants.append(caption('summary', 'queryWorkspaceReaders'), label('queryWorkspaceReaders', state.readers),
      caption('p', 'queryWorkspaceReaderHint', 'subtle'), state.saveReaders);
    if (!manage) state.revoke.remove();
    profilePanel.append(state.profileStatus, state.profileMetadata, profileActions);
    if (manage) profilePanel.append(state.revokeConfirmation,state.profileEditor,grants);

    const queryForm = element('form'); queryForm.id = 'connection-query-form';
    state.queryFields = element('fieldset');
    state.sql = element('textarea'); state.sql.rows = 4; state.sql.maxLength = 4096; state.sql.required = true; state.sql.spellcheck = false;
    state.sql.placeholder = 'SELECT column_name FROM schema_name.table_name WHERE filter_column = ?';
    state.suggestions=element('ul',null,'sql-suggestions');
    state.suggestions.id='restricted-sql-completions';
    state.suggestions.hidden=true;
    state.suggestions.setAttribute('role','listbox');
    const editor=element('div',null,'sql-editor-input');
    editor.append(label('queryWorkspaceSql',state.sql),state.suggestions);
    state.completion=window.RivomeshSqlEditor.attachCompletion(state.sql,state.suggestions,{
      enabled:()=>active===state&&queryReady(state)&&canQuery(),
      options:()=>({}),choices:(range,script)=>queryCompletions(state,range,script)
    });
    state.parameters = element('textarea'); state.parameters.rows = 2; state.parameters.maxLength = 8192; state.parameters.placeholder = '[]';
    state.limit = input('number', {min: 1, max: maxRows, step: 1, value: 20, required: ''});
    state.queryFields.append(caption('p', 'queryWorkspaceSqlHelp', 'subtle'), editor,
      label('queryWorkspaceParameters', state.parameters), label('queryWorkspaceLimit', state.limit));
    state.run = button('queryWorkspaceRun', null, 'primary'); state.run.type = 'submit';
    state.run.setAttribute('form', queryForm.id);
    state.cancel = button('queryWorkspaceCancel', () => cancel(state));
    state.queryStatus = live(element('p', null, 'subtle'));
    const actions = element('div', null, 'query-workspace-actions');
    actions.append(state.queryStatus, state.run, state.cancel);
    state.errorNode = live(element('p', null, 'error'), 'alert');
    state.output = element('section');
    state.catalog = element('section',null,'query-catalog');
    state.history = element('details', null, 'restricted-query-history');
    state.historyRefresh = button('queryWorkspaceHistoryRefresh', () => loadHistory(state));
    state.historyStatus = live(element('p', null, 'subtle'));
    state.historyList = element('ol');
    state.history.append(caption('summary', 'queryWorkspaceHistory'), state.historyRefresh, state.historyStatus, state.historyList);
    state.history.ontoggle = () => {
      if (state.history.open && state.historyEntries === null && !state.historyLoading) void loadHistory(state);
    };
    queryForm.append(state.queryFields);
    queryForm.onsubmit = event => { event.preventDefault(); execute(state); };

    addTable(state);
    bridge.layoutDialog(dialog, title, exit, manage ? [profilePanel,state.errorNode]
      : [profilePanel,state.catalog,queryForm,state.errorNode,state.output,state.history], manage ? null : actions);
    document.body.append(dialog);
    active = state;
    render(); bridge.showManagedDialog(dialog); loadProfile(state);
  }

  let picker = null;
  function closePicker() {
    if (!picker) return;
    const {dialog} = picker;
    picker = null;
    dialog.close();
    dialog.remove();
  }

  function openPicker() {
    if (!canQuery()) return;
    close();
    const dialog = element('dialog'), title = element('h2', t('connectionQueryWorkspace'));
    const exit = element('button', '×', 'quiet'), results = element('div');
    exit.type = 'button';
    exit.setAttribute('aria-label', t('queryWorkspaceClose'));
    exit.onclick = closePicker;
    title.id = 'connection-query-picker';
    dialog.setAttribute('aria-labelledby', title.id);
    dialog.addEventListener('cancel', event => { event.preventDefault(); closePicker(); });
    bridge.layoutDialog(dialog, title, exit, [results]);
    document.body.append(dialog);
    const selected = {dialog};
    picker = selected;
    bridge.showManagedDialog(dialog);
    async function load(after) {
      results.replaceChildren(element('p', t('pending'), 'subtle'));
      try {
        const params = new URLSearchParams({limit: '20', ...(after ? {after} : {})});
        const page = await bridge.api('/query-connections?' + params);
        if (picker !== selected) return;
        results.replaceChildren();
        for (const entry of page.connections) {
          const option = element('button', entry.name);
          option.type = 'button'; option.onclick = () => open(entry); results.append(option);
        }
        if (!page.connections.length) results.append(element('p', t('queryWorkspaceNoGrants')));
        if (page.next) results.append(button('connectionNext', () => load(page.next)));
      } catch (error) {
        if (picker === selected) results.replaceChildren(element('p', error.message, 'error'));
      }
    }
    load();
  }

  window.RivomeshConnectionQueryWorkspace = {open, openPicker, close, render};
})();
