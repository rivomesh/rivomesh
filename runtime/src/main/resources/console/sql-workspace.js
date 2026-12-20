(() => {
  'use strict';
  const bridge = window.RivomeshConfiguration;
  if (!bridge) return;
  const {can, t} = bridge;

  const panel = document.getElementById('sql-query-workspace');
  if (!panel) return;
  const template = panel.cloneNode(true);
  const tabs = [];
  let serial = 0, active, showing = false, prompt;
  const bar = document.createElement('div');
  bar.className = 'sql-tabs';
  const list = document.createElement('div');
  list.className = 'sql-tabs-list';
  list.setAttribute('role', 'tablist');
  const add = document.createElement('button');
  add.type = 'button';
  add.className = 'quiet';
  add.id = 'sql-add-tab';
  bar.append(list, add);
  panel.before(bar);
  bridge.register({
    sqlTab:'查询', sqlAddTab:'新建查询', sqlCloseTab:'关闭查询', sqlDraftDiscard:'放弃未保存的查询内容？',
    sqlDraftReturn:'返回编辑', sqlDraftDrop:'放弃并关闭', sqlDraftNote:'关闭后无法恢复本标签中的 SQL 和参数。'
  },{
    sqlTab:'Query', sqlAddTab:'New query', sqlCloseTab:'Close query', sqlDraftDiscard:'Discard this unsaved query?',
    sqlDraftReturn:'Keep editing', sqlDraftDrop:'Discard and close', sqlDraftNote:'Closing removes the SQL and parameters from this tab.'
  });

  function refreshBar() {
    list.setAttribute('aria-label', t('sqlTab'));
    add.textContent = '+ '+t('sqlAddTab');
    for (const tab of tabs) {
      const label = t('sqlTab')+' '+tab.id;
      const context = tab.context();
      const dirty = tab.dirty();
      tab.pick.textContent = label+(dirty?' •':'');
      tab.pick.title = [label, ...context].filter(Boolean).join(' · ');
      tab.pick.setAttribute('aria-label',tab.pick.title);
      tab.pick.setAttribute('aria-selected',String(tab===active));
      tab.pick.tabIndex = tab===active?0:-1;
      tab.close.setAttribute('aria-label',t('sqlCloseTab')+' '+tab.id);
      tab.close.disabled = tab.busy() || (tabs.length===1 && !dirty);
    }
  }

  function activate(tab) {
    if (tab===active) return;
    if (active) {
      active.blur();
      active.root.replaceWith(tab.root);
    }
    active=tab;
    tab.root.setAttribute('role','tabpanel');
    tab.root.setAttribute('aria-labelledby',tab.pick.id);
    tab.render();
    if (showing) tab.setVisible(true);
    refreshBar();
  }

  function discard(tab) {
    const index=tabs.indexOf(tab);
    if (index<0 || tab.busy()) return;
    tab.clear();
    if (tabs.length===1) {
      if (showing) tab.setVisible(true);
    } else {
      tabs.splice(index,1);
      tab.pick.parentElement.remove();
      if (active===tab) activate(tabs[Math.min(index,tabs.length-1)]);
    }
    refreshBar();
    active.pick.focus();
  }

  function closeTab(tab) {
    if (tab.busy() || prompt) return;
    if (!tab.dirty()) return discard(tab);
    const dialog=document.createElement('dialog');
    prompt=dialog;
    const heading=document.createElement('h2');
    heading.id='sql-discard-title';
    heading.textContent=t('sqlDraftDiscard');
    dialog.setAttribute('aria-labelledby',heading.id);
    const note=document.createElement('p');
    note.textContent=tab.pick.title+' · '+t('sqlDraftNote');
    const back=document.createElement('button'),drop=document.createElement('button');
    back.type=drop.type='button';
    back.textContent=t('sqlDraftReturn');
    drop.textContent=t('sqlDraftDrop');
    drop.className='danger';
    drop.id='sql-discard-tab';
    back.onclick=()=>dialog.close();
    drop.onclick=()=>{dialog.close();discard(tab);};
    dialog.append(heading,note,back,drop);
    dialog.addEventListener('close',()=>{dialog.remove();if(prompt===dialog)prompt=null;},{once:true});
    document.body.append(dialog);
    bridge.showManagedDialog(dialog);
    back.focus();
  }

  function create(root) {
    const id=++serial;
    const item=document.createElement('div'),pick=document.createElement('button'),close=document.createElement('button');
    item.className='sql-tab';
    pick.type=close.type='button';
    pick.id='sql-tab-'+id;
    pick.setAttribute('role','tab');
    close.textContent='×';
    item.append(pick,close);
    list.append(item);
    const tab={id,root,pick,close,...createWorkspace(root)};
    pick.onclick=()=>activate(tab);
    close.onclick=()=>closeTab(tab);
    pick.onkeydown=event=>{
      const index=tabs.indexOf(tab);
      const next={ArrowLeft:(index+tabs.length-1)%tabs.length,ArrowRight:(index+1)%tabs.length,
        Home:0,End:tabs.length-1}[event.key];
      if (!Number.isInteger(next)) return;
      event.preventDefault();
      activate(tabs[next]);
      active.pick.focus();
    };
    root.addEventListener('input',refreshBar);
    root.addEventListener('change',refreshBar);
    tabs.push(tab);
    activate(tab);
  }

  function createWorkspace(root) {
  // Each tab retains its own DOM and request generations. Only the active tree is attached.
  let requests = new AbortController();
  function api(path, options={}) {
    return bridge.resourceApi(path, {...options,signal:requests.signal});
  }
  const fields = new Map([...root.querySelectorAll('[id]')].map(field=>[field.id,field]));
  const $ = id => id==='query-workspace-view' ? root : fields.get(id) ?? document.getElementById(id);

  const fileExample = '{ "operation": "files" }';
  const catalogSnapshot = product => products.get(product)?.catalogSnapshot || bridge.catalogSnapshot?.(product);
  const usesBacktickIdentifiers = product => {
    const profile = window.RivomeshLegacyJdbcProfiles?.[product];
    const catalog = catalogSnapshot(product);
    const legacy = catalog && window.RivomeshLegacyCatalogIdentifierRules?.find(rule =>
      rule.workspaceSyntax === catalog.workspaceSyntax || rule.endpointPrefix === catalog.endpointPrefix);
    const quote = catalog?.identifierQuote || profile?.identifierQuote
      || profile?.legacyCatalog?.identifierQuote || window.RivomeshLegacyAnalytical?.[product]?.identifierQuote
      || legacy?.identifierQuote;
    return quote === '`';
  };
  const controls = {
    connection: $('sql-connection'), database: $('sql-database'), fileExecutor: $('sql-file-executor'),
    tree: $('sql-object-tree'), input: $('sql-input'), error: $('sql-error'), filter: $('sql-object-filter'),
    relation: $('sql-relation'), results: $('sql-results'), execute: $('sql-execute'),
    status: $('sql-workspace-status')
  };
  if (!controls.connection) return;

  bridge.register({
    sqlReasonNATIVE:'该连接器不支持原生 SQL', sqlUnavailable:'暂不可查询的连接', sqlReasonPRODUCT:'连接器不支持受限查询', sqlReasonTRUST:'证书或信任配置不可用',
    sqlReasonSTALE:'连接或查询配置已变更，请刷新并核对版本', sqlReasonPROFILE:'需要独立的只读查询配置',
    sqlReasonDRIVER:'执行节点的查询驱动不可用，请联系管理员检查驱动及依赖',
    sqlReasonLOGIN:'请检查已保存的数据库用户名是否为空或格式不受支持',
    sqlReasonCREDENTIAL:'缺少有效的已保存凭据，请联系连接管理员',
    sqlReasonENDPOINT:'只读查询不支持此连接地址、库名或 JDBC 参数，请联系连接管理员核对',
    sqlReasonSETTINGS:'请核对连接地址、数据库和已保存的账号凭据',
    queryWorkspaceNoGrants: '此节点没有可查询的连接。',
    queryWorkspaceParameters: '筛选参数（JSON 数组）',
    queryWorkspaceRedacted: '已遮蔽',
    CONNECTION_QUERY_READER_INVALID: '请核对账号 ID。账号须已启用且每个只填写一次。',
    CONNECTION_QUERY_INVALID: '请核对 SELECT 语句、筛选参数和最大行数。',
    CONNECTION_QUERY_FORBIDDEN: '此账号或查询配置不允许读取选定的表、列或筛选值。',
    CONNECTION_QUERY_PROFILE_UNAVAILABLE: '当前执行节点的查询配置已不可用。请重新读取配置。',
    CONNECTION_QUERY_PROFILE_REJECTED: '数据库未通过只读账号、权限或表结构检查。',
    CONNECTION_QUERY_TRUST_REJECTED: '托管 CA 无法加载，或数据库证书未通过校验。',
    CONNECTION_QUERY_ALREADY_RUNNING: '此查询正在运行。',
    CONNECTION_QUERY_BUSY: '执行节点正在处理其它查询，请稍后再试。',
    CONNECTION_QUERY_TIMEOUT: '查询超时。请缩小筛选范围后重试。',
    CONNECTION_QUERY_AUDIT_UNAVAILABLE: '审计不可用，查询未能完成。',
    CONNECTION_QUERY_FAILED: '无法完成查询工作区请求。',
    CONNECTION_QUERY_PROFILE_INVALID: '请检查批准的表、列和类型，避免重复名称和系统 Schema。',
    CONNECTION_QUERY_PROFILE_CA_REQUIRED: '执行节点需要系统管理员安装可信 CA。',
    CONNECTION_QUERY_PROFILE_CHANGED: '查询配置已被修改。请重新读取后再操作。',
    CONNECTION_QUERY_PROFILE_CREDENTIALS_INVALID: '请输入独立的只读账号和新密码。',
    CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED: '查询工作区需要单地址连接，地址须包含数据库名称且不能附带连接参数。',
    CONNECTION_QUERY_PROFILE_PRODUCT_UNAVAILABLE: '此连接不支持查询工作区。',
    sqlScopedRead: '仅查询授权表，最多返回 {rows} 行。', sqlConnection: '连接',
    sqlDatabase: '数据库', sqlRefresh: '刷新目录', sqlObjects: '数据库对象', sqlFilter: '筛选已加载对象',
    sqlEditor: 'SQL 编辑器', sqlRun: '执行 SQL', sqlResults: '执行结果', sqlStructure: '对象结构',
    sqlGenerate: '生成 SELECT', sqlSchemas: 'Schema', sqlTables: '表', sqlViews: '视图', sqlFields: '字段',
    sqlIndexes: '索引', sqlKeys: '键和约束', sqlEmpty: '暂无对象', sqlSelect: '选择连接',
    sqlMore: '加载更多', sqlNoConnections: '没有已保存且支持 SQL 或结构浏览的数据库连接。',
    sqlManageConnections: '前往连接',
    sqlResultNoKey: '无法验证结果行的来源或唯一标识，仅可查看。', sqlResultNoGrant: '当前权限仅允许查看结果。',
    sqlFavorite:'收藏查询', sqlFavorites:'本标签收藏', sqlFavoriteHelp:'本标签内最多收藏 10 条语句，不保存参数。清空编辑器后可载入，关闭标签后清除。', sqlForgetQuery:'移除',
    sqlPinRows:'固定本次结果', sqlForgetRows:'清除对比基准', sqlCompareRows:'按行号对比',
    sqlCompareHint:'仅对比当前标签中相同列的结果，按返回顺序匹配。最多展示前 100 处差异。', sqlBefore:'上次值', sqlAfter:'本次值', sqlNoDiff:'结果相同', sqlMissing:'缺失', sqlPosition:'行 / 列',
    sqlTreeView:'树形视图', sqlTableView:'表格视图', sqlDraftPreview:'编辑预览', sqlResultUnavailable: '此结果不支持编辑。', sqlRetryView: '重新加载视图', sqlViewFallback: '此视图不可用，已切换为表格。',
    sqlDefaultDatabase: '连接默认数据库', sqlNoResults: '执行完成，未返回结果。',
    sqlAffected: '受影响行数', sqlTruncated: '仅显示部分结果', sqlCatalogOnly: '此产品支持结构浏览。',
    sqlNativeMode: '使用所选数据库账号执行。每次执行使用新会话，变更由数据库提交。',
    sqlResultWaiting: '执行中…', sqlName: '名称', sqlType: '类型', sqlNullable: '可为空',
    sqlDefault: '默认值', sqlComment: '注释', sqlViewDefinition: '视图定义',
    WORKSPACE_RESULT_INVALID: '查询结果已过期或与当前会话不匹配，请重新查询。',
    WORKSPACE_BATCH_INVALID: '请检查变更行数、主键、字段和数据类型。',
    SQL_WORKSPACE_INVALID: '请检查连接、数据库和 SQL。',
    SQL_WORKSPACE_BUSY: '执行节点正在处理其他 SQL，请稍后重试。',
    SQL_WORKSPACE_RESPONSE_LIMIT: '返回数据过大，请缩小查询范围或添加 LIMIT。',
    SQL_WORKSPACE_FORMAT_UNSUPPORTED: '请使用默认结果格式或指定 FORMAT JSONCompact。',
    SQL_WORKSPACE_TIMEOUT: '数据库操作超时。若执行了写入，请先核对数据库状态。',
    SQL_WORKSPACE_DATABASE_ERROR: '数据库拒绝了这次执行。',
    SQL_WORKSPACE_CONNECTION_FAILED: '数据库连接失败，请核对连接、账号和网络。',
    SQL_WORKSPACE_DATABASE_UNSUPPORTED: '此连接无法切换到所选数据库。'
  }, {
    sqlReasonNATIVE:'This connector does not support native SQL', sqlUnavailable:'Connections unavailable for queries', sqlReasonPRODUCT:'Restricted queries are unsupported', sqlReasonTRUST:'Certificate or trust configuration unavailable',
    sqlReasonSTALE:'Connection or query profile changed. Refresh and check the revision.', sqlReasonPROFILE:'A separate read-only query profile is required',
    sqlReasonDRIVER:'Ask the administrator to check the query driver and dependencies on the execution node',
    sqlReasonLOGIN:'Check for a missing or unsupported database username',
    sqlReasonCREDENTIAL:'Ask the connection administrator to check the saved credential',
    sqlReasonENDPOINT:'Ask the connection administrator to check the endpoint, database name and JDBC options for read-only queries',
    sqlReasonSETTINGS:'Check the endpoint, database and saved credentials',
    queryWorkspaceNoGrants: 'There are no query connections granted on this node.',
    queryWorkspaceParameters: 'Filter parameters (JSON array)',
    queryWorkspaceRedacted: 'Redacted',
    CONNECTION_QUERY_READER_INVALID: 'Use distinct account IDs for enabled accounts.',
    CONNECTION_QUERY_INVALID: 'Check the SELECT statement, filter parameters, and row limit.',
    CONNECTION_QUERY_FORBIDDEN: 'The account or query profile does not allow the selected table, columns, or filters.',
    CONNECTION_QUERY_PROFILE_UNAVAILABLE: 'This executor’s query profile is no longer available. Reload the profile.',
    CONNECTION_QUERY_PROFILE_REJECTED: 'The database rejected the read-only login, permissions, or table structure.',
    CONNECTION_QUERY_TRUST_REJECTED: 'The managed CA could not be loaded or the database certificate failed verification.',
    CONNECTION_QUERY_ALREADY_RUNNING: 'This query is already running.',
    CONNECTION_QUERY_BUSY: 'The executor is handling other queries. Try again shortly.',
    CONNECTION_QUERY_TIMEOUT: 'The query timed out. Try a narrower filter.',
    CONNECTION_QUERY_AUDIT_UNAVAILABLE: 'Audit is unavailable. The query could not complete.',
    CONNECTION_QUERY_FAILED: 'The query workspace request failed.',
    CONNECTION_QUERY_PROFILE_INVALID: 'Check the approved tables, columns, and types. Use unique names and application schemas.',
    CONNECTION_QUERY_PROFILE_CA_REQUIRED: 'A system administrator must install the trusted CA on the executor.',
    CONNECTION_QUERY_PROFILE_CHANGED: 'The query profile changed. Reload the profile before continuing.',
    CONNECTION_QUERY_PROFILE_CREDENTIALS_INVALID: 'Enter a separate read-only login and password.',
    CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED: 'Use a single-address connection with a database name and no URL parameters.',
    CONNECTION_QUERY_PROFILE_PRODUCT_UNAVAILABLE: 'The query workspace is unavailable for this connection.',
    sqlScopedRead: 'Read authorized tables only. Up to {rows} rows are returned.', sqlConnection: 'Connection',
    sqlDatabase: 'Database', sqlRefresh: 'Refresh catalog', sqlObjects: 'Database objects', sqlFilter: 'Filter loaded objects',
    sqlEditor: 'SQL editor', sqlRun: 'Run SQL', sqlResults: 'Results', sqlStructure: 'Object properties',
    sqlGenerate: 'Generate SELECT', sqlSchemas: 'Schemas', sqlTables: 'Tables', sqlViews: 'Views', sqlFields: 'Columns',
    sqlIndexes: 'Indexes', sqlKeys: 'Keys and constraints', sqlEmpty: 'No objects', sqlSelect: 'Choose a connection',
    sqlMore: 'Load more', sqlNoConnections: 'No saved database connections support SQL or catalog browsing.',
    sqlManageConnections: 'Open Connections',
    sqlResultNoKey: 'Row origin or identity could not be verified. This result is read-only.',
    sqlResultNoGrant: 'Your permissions only allow viewing this result.',
    sqlFavorite:'Save query', sqlFavorites:'Tab favorites', sqlFavoriteHelp:'Up to 10 queries in this tab. Parameters are excluded. Clear the editor to load a query. Closing this tab removes favorites.', sqlForgetQuery:'Remove',
    sqlPinRows:'Pin result', sqlForgetRows:'Clear baseline', sqlCompareRows:'Compare by row number',
    sqlCompareHint:'Compare results with identical columns in this tab by returned order. Showing up to 100 differences.', sqlBefore:'Previous value', sqlAfter:'Current value', sqlNoDiff:'Identical results', sqlMissing:'Missing', sqlPosition:'Row / column',
    sqlTreeView:'Tree view', sqlTableView:'Table view', sqlDraftPreview:'Edit preview', sqlResultUnavailable: 'Editing is unavailable for this result.', sqlRetryView: 'Retry view', sqlViewFallback: 'View unavailable. Showing a table.',
    sqlDefaultDatabase: 'Connection default', sqlNoResults: 'Execution completed without a result set.',
    sqlAffected: 'Affected rows', sqlTruncated: 'Only part of the result is shown', sqlCatalogOnly: 'Catalog browsing is available for this product.',
    sqlNativeMode: 'Runs as the selected database account. Each execution opens a session and the database commits changes.',
    sqlResultWaiting: 'Running…', sqlName: 'Name', sqlType: 'Type', sqlNullable: 'Nullable',
    sqlDefault: 'Default', sqlComment: 'Comment', sqlViewDefinition: 'View definition',
    WORKSPACE_RESULT_INVALID: 'The result expired or belongs to a different session. Run the query again.',
    WORKSPACE_BATCH_INVALID: 'Check the row count, keys, columns and data types.',
    SQL_WORKSPACE_INVALID: 'Check the connection, database and SQL.',
    SQL_WORKSPACE_BUSY: 'This node is handling other SQL requests. Try again shortly.',
    SQL_WORKSPACE_RESPONSE_LIMIT: 'The result exceeds the response size limit. Narrow the query or add LIMIT.',
    SQL_WORKSPACE_FORMAT_UNSUPPORTED: 'Use the default output format or specify FORMAT JSONCompact.',
    SQL_WORKSPACE_TIMEOUT: 'The database operation timed out. Check the database before retrying a write.',
    SQL_WORKSPACE_DATABASE_ERROR: 'The database rejected this execution.',
    SQL_WORKSPACE_CONNECTION_FAILED: 'The database connection failed. Check the saved account and network.',
    SQL_WORKSPACE_DATABASE_UNSUPPORTED: 'This connection cannot switch to the selected database.'
  });

  bridge.register({
    sqlFilterHint:'例如 orders、id 或索引名称', sqlNoMatches:'已加载的对象中没有匹配项。',
    sqlCopyName:'复制对象名', sqlCopied:'已复制。', sqlCopyFailed:'无法访问剪贴板，请选中文字后复制。',
    sqlCopyView:'复制视图 SQL', sqlStructureUnavailable:'当前连接未返回', sqlStructureTruncated:'部分元数据文本已截断。',
    sqlNativeAttributes:'产品属性', sqlPosition:'序号', sqlGenerated:'生成表达式', sqlAttributes:'属性',
    sqlYes:'是', sqlNo:'否', sqlPrimaryKeys:'主键', sqlForeignKeys:'外键', sqlConstraints:'约束',
    sqlInsertColumn:'将字段名插入编辑器', sqlIndexDetails:'查看索引详情', sqlConstraintDetails:'查看约束详情',
    sqlObject_DATABASE:'数据库', sqlObject_SCHEMA:'Schema', sqlObject_TABLE:'表', sqlObject_VIEW:'视图',
    sqlObject_MATERIALIZED_VIEW:'物化视图', sqlEmptyRelation:'当前对象没有返回字段信息。',
    sqlResultsScope:'执行上下文', sqlRetryMetadata:'重试读取', sqlDefinition:'定义',
    sqlUnique:'唯一', sqlReferencedSchema:'引用 Schema', sqlReferencedTable:'引用表', sqlReferencedColumn:'引用字段',
    sqlDirection:'排序方向', sqlColumn:'字段'
  }, {
    sqlFilterHint:'Try orders, id or an index name', sqlNoMatches:'No matches among loaded objects.',
    sqlCopyName:'Copy object name', sqlCopied:'Copied.', sqlCopyFailed:'Clipboard unavailable. Select and copy the text.',
    sqlCopyView:'Copy view SQL', sqlStructureUnavailable:'Metadata not returned', sqlStructureTruncated:'Some metadata text was truncated.',
    sqlNativeAttributes:'Product attributes', sqlPosition:'Position', sqlGenerated:'Generated expression', sqlAttributes:'Attributes',
    sqlYes:'Yes', sqlNo:'No', sqlPrimaryKeys:'Primary keys', sqlForeignKeys:'Foreign keys', sqlConstraints:'Constraints',
    sqlInsertColumn:'Insert column name in editor', sqlIndexDetails:'View index details', sqlConstraintDetails:'View constraint details',
    sqlObject_DATABASE:'Database', sqlObject_SCHEMA:'Schema', sqlObject_TABLE:'Table', sqlObject_VIEW:'View',
    sqlObject_MATERIALIZED_VIEW:'Materialized view', sqlEmptyRelation:'The catalog returned no fields for this object.',
    sqlResultsScope:'Execution context', sqlRetryMetadata:'Retry metadata', sqlDefinition:'Definition',
    sqlUnique:'Unique', sqlReferencedSchema:'Referenced schema', sqlReferencedTable:'Referenced table',
    sqlReferencedColumn:'Referenced column', sqlDirection:'Sort direction', sqlColumn:'Column'
  });

  bridge.register({
    sqlEmptyCatalogPage:'本页没有业务对象，可继续加载下一页。',
    sqlAutomaticLimit:'已自动限制查询行数', sqlCellDetails:'查看字段内容', sqlCellClose:'关闭',
    sqlCellCopy:'复制内容', sqlCellCopyRaw:'复制原值', sqlCellJson:'格式化 JSON',
    sqlCellEmpty:'空字符串', sqlCellTruncated:'此字段超过了结果大小限制，当前显示可返回的部分。'
  },{
    sqlEmptyCatalogPage:'No business objects on this page. Load more to continue.',
    sqlAutomaticLimit:'Automatic query row limit', sqlCellDetails:'View cell value', sqlCellClose:'Close',
    sqlCellCopy:'Copy value', sqlCellCopyRaw:'Copy original', sqlCellJson:'Formatted JSON',
    sqlCellEmpty:'Empty string', sqlCellTruncated:'The value exceeds the result size limit. Only the returned portion is shown.'
  });

  const metadataLabels = {
    primaryKeys:'sqlPrimaryKeys', foreignKeys:'sqlForeignKeys', constraints:'sqlConstraints',
    indexes:'sqlIndexes', columns:'sqlFields', viewDefinition:'sqlViewDefinition', comment:'sqlComment',
    defaultExpressions:'sqlDefault', generatedExpressions:'sqlGenerated', identityAttributes:'sqlAttributes',
    name:'sqlName', type:'sqlType', column:'sqlColumn', position:'sqlPosition', definition:'sqlDefinition',
    unique:'sqlUnique', referencedSchema:'sqlReferencedSchema', referencedTable:'sqlReferencedTable',
    referencedColumn:'sqlReferencedColumn', direction:'sqlDirection'
  };

  const nativeWorkspace = () => bridge.tenantAdministrator() || can('ACCOUNT_ADMIN') && bridge.session()?.sqlWorkspaceAvailable;
  const restricted = () => !nativeWorkspace();
  const canReadWorkspace = () => bridge.session()?.tenantChoices ? bridge.canOpenSqlWorkspace()
    : bridge.session()?.connectionQueryAvailable && can('WORKSPACE_READ');
  const writesAvailable = () => bridge.workspaceWritesAvailable();
  const maySubmit = entry => !can('ACCOUNT_ADMIN') && Boolean(entry?.write?.actions?.includes('WORKSPACE_WRITE_SUBMIT'));
  const mayExecuteDirect = entry => Boolean(entry?.write && (can('ACCOUNT_ADMIN')
    || entry.write.actions?.includes('WORKSPACE_WRITE_DIRECT')));
  const mayWrite = entry => maySubmit(entry) || mayExecuteDirect(entry);
  const simpleIdentifier = /^[a-z_][a-z0-9_]{0,62}$/i;
  let queryProfile, restrictedDefault;
  const readCatalogs = new Map(), columnHints = new Map();
  function readDatabase(database) {
    return database && database !== restrictedDefault ? {database} : {};
  }
  let visible = false;
  let directory = new Map();
  let products = new Map();
  let selected = null;
  let filePreviewRouting = false;
  let fileCatalogReady = false;
  let targetId = '';
  let currentScope = null;
  let currentRelation = null;
  let databasePin = '';
  let nativeDefaultDatabase = '';
  let refreshDraft = null;
  const drafts = new Map();
  let draftKey = null;

  const favorites=[];
  function renderFavorites(){
    const save=$('sql-favorite'), items=$('sql-favorites-list');
    const available=favorites.filter(item=>item.scope===draftKey);
    const source=controls.input.value;
    save.hidden=!draftKey || $('sql-format').hidden;
    save.disabled=controls.execute.disabled || !source.trim() || favorites.length>=10
      || available.some(item=>item.sql===source);
    $('sql-favorites').hidden=save.hidden || !available.length;
    items.replaceChildren();
    if(save.hidden)return;
    for(const item of available){
      const entry=node('li');
      const load=action(item.sql.slice(0,80)+(item.sql.length>80?'…':''),()=>{
        if(item.scope!==draftKey || controls.input.value || $('sql-parameters').value || controls.execute.disabled)return;
        controls.input.value=item.sql;
        controls.input.dispatchEvent(new Event('input',{bubbles:true}));
        controls.input.focus();
      });
      load.disabled=Boolean(source || $('sql-parameters').value || controls.execute.disabled);
      const remove=action(t('sqlForgetQuery'),()=>{
        const i=favorites.indexOf(item);
        if(i>=0)favorites.splice(i,1);
        renderFavorites();
        refreshBar();
      });
      entry.append(load,remove);
      items.append(entry);
    }
  }
  $('sql-favorite').onclick=()=>{
    if(!draftKey || $('sql-favorite').disabled || !controls.input.value.trim() || favorites.length>=10
        || favorites.some(item=>item.scope===draftKey && item.sql===controls.input.value))return;
    favorites.push({scope:draftKey,sql:controls.input.value});
    renderFavorites();
    refreshBar();
  };
  $('sql-parameters').addEventListener('input',renderFavorites);

  function rememberDraft() {
    if (!draftKey) return;
    const input=controls.input, parameters=$('sql-parameters').value;
    if (input.value || parameters) drafts.set(draftKey, {
      sql:input.value,parameters,start:input.selectionStart,end:input.selectionEnd
    });
    else drafts.delete(draftKey);
  }

  function bindDraft() {
    const key = selected ? JSON.stringify([selected.id,selected.revision,workspaceRole(),
      controls.database.value,controls.fileExecutor.value]) : null;
    if (key===draftKey) return;
    rememberDraft();
    draftKey=key;
    const saved=drafts.get(key);
    drafts.delete(key);
    controls.input.value=saved?.sql??'';
    $('sql-parameters').value=saved?.parameters??'';
    if (saved) controls.input.setSelectionRange(saved.start,saved.end);
    renderHighlight();
  }

  let generation = 0;
  let catalogGeneration = 0;
  let detailGeneration = 0;
  let running = false;
  let execution = null;
  let directoryLoading = false;
  let catalogLoading = false;
  let cellDialog = null;
  const workspaceLayout = $('query-workspace-view').querySelector('.sql-workspace-layout');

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

  function restrictedFile() {
    return restricted() && selected?.filePreview === true;
  }

  function route(suffix) {
    return (restricted() ? '/connections/' : '/v1/connections/') + encodeURIComponent(selected.id) + '/' + suffix;
  }

  function params(scope = {}, extra = {}) {
    return new URLSearchParams({revision: selected.revision, role: workspaceRole(), ...scope, ...extra});
  }

  function current(ticket) {
    return visible && ticket === catalogGeneration;
  }

  function translateLabels() {
    for (const element of $('query-workspace-view').querySelectorAll('[data-sql-i18n]'))
      element.textContent = t(element.dataset.sqlI18n);
  }

  bridge.register({

                                     dataWorkspaceEditor:'原生查询', dataWorkspaceRun:'执行查询',
    dataWorkspaceReadOnly:'此工作区仅支持只读查询。',

    dataWorkspaceMountedFiles:'使用 {"operation":"files"} 列出挂载文件，或执行 SELECT * FROM 文件名 LIMIT 100。FROM 中省略文件扩展名。',
    sqlFileReadOnly:'从对象列表选取文件，执行 SELECT * FROM 文件名，最多预览 32 行。',
    sqlFileExecutor:'文件执行节点', sqlSelectFileExecutor:'选择挂载该数据集的节点', sqlAutomaticFileExecutor:'自动选择共享挂载',
    FILE_PREVIEW_SHARED_DATASET_UNAVAILABLE:'授权范围内暂时没有可访问此共享数据集的节点。请检查挂载和数据集标识。',
    SNAPSHOT_FILE_DATASET_ID_MISMATCH:'该节点的挂载缺少匹配的数据集标识。',
    FILE_PREVIEW_EXECUTOR_REQUIRED:'请选择挂载该数据集的执行节点。',
    FILE_PREVIEW_EXECUTOR_UNAVAILABLE:'文件执行节点不可用。请刷新目录后选择挂载该数据集的节点。',
    FILE_PREVIEW_EXECUTOR_TIMEOUT:'读取文件的执行节点响应超时，请稍后重试。',
    FILE_PREVIEW_BUSY:'执行节点正在处理其他请求，请稍后重试。',
    DATA_WORKSPACE_REQUEST_INVALID:'查询格式无效，请使用当前产品支持的 JSON 操作。',
    DATA_WORKSPACE_QUERY_FAILED:'查询失败，请检查账号权限、查询对象和连接状态。',
    DATA_WORKSPACE_OBJECT_NOT_FOUND:'未找到指定的表或行。'
  }, {

                                     dataWorkspaceEditor:'Native query', dataWorkspaceRun:'Run query',
    dataWorkspaceReadOnly:'This workspace accepts read-only queries.',

    dataWorkspaceMountedFiles:'Use the files operation to list mounted files, or run SELECT * FROM filename LIMIT 100. Omit the file extension.',
    sqlFileReadOnly:'Choose a file and run SELECT * FROM filename to preview up to 32 rows.',
    sqlFileExecutor:'File executor', sqlSelectFileExecutor:'Select the node with the dataset mounted', sqlAutomaticFileExecutor:'Select a shared mount automatically',
    FILE_PREVIEW_SHARED_DATASET_UNAVAILABLE:'No authorized node can read this shared dataset. Check the mounts and dataset ID.',
    SNAPSHOT_FILE_DATASET_ID_MISMATCH:'This node does not have a matching dataset ID on its mount.',
    FILE_PREVIEW_EXECUTOR_REQUIRED:'Select the executor where this dataset is mounted.',
    FILE_PREVIEW_EXECUTOR_UNAVAILABLE:'The file executor is unavailable. Refresh the catalog and select a node with this dataset mounted.',
    FILE_PREVIEW_EXECUTOR_TIMEOUT:'The file executor timed out. Try again later.',
    FILE_PREVIEW_BUSY:'The executor is handling another request. Try again later.',
    DATA_WORKSPACE_REQUEST_INVALID:'Invalid query. Use a JSON operation supported by this product.',
    DATA_WORKSPACE_QUERY_FAILED:'Query failed. Check permissions, the object name and the connection.',
    DATA_WORKSPACE_OBJECT_NOT_FOUND:'The table or row was not found.'
  });

  bridge.register({
    sqlRunCurrent:'执行当前语句',sqlRunBatch:'执行当前批次',sqlSuggestions:'SQL 候选',
    sqlClientCommand:'请选择要执行的 SQL 部分，或使用「执行当前批次」处理单独一行的 GO。',sqlHistory:'查询历史',
    sqlHistoryEmpty:'当前连接、账号和数据库暂无查询记录。',
    sqlHistoryUnavailable:'无法读取查询历史。',sqlHistoryRefresh:'刷新历史',
    sqlHistoryReturned:'返回行数',sqlHistoryAffected:'影响行数',
    sqlExportCsv:'导出结果 CSV',sqlSelectStatement:'请选择需要执行的完整语句。',
    sqlCancel:'请求取消',
    sqlFormat:'格式化 SQL',sqlFormatUnavailable:'当前 SQL 无法安全格式化。请检查引号、注释或客户端批处理分隔符。',
    sqlCancelRequested:'已向数据库请求取消。写入结果以数据库状态为准。',
    sqlCancelNotRunning:'执行已结束或还未开始。',
    SQL_WORKSPACE_CANCELLED:'已取消本次执行。',SQL_WORKSPACE_CANCEL_UNAVAILABLE:'驱动未能接受取消请求。'
  },{
    sqlRunCurrent:'Run current statement',sqlRunBatch:'Run current batch',sqlSuggestions:'SQL suggestions',
    sqlClientCommand:'Select the SQL to run, or use Run current batch for a script with standalone GO separators.',sqlHistory:'Query history',
    sqlHistoryEmpty:'No queries for this connection, role and database.',
    sqlHistoryUnavailable:'Query history is unavailable.',sqlHistoryRefresh:'Refresh history',
    sqlHistoryReturned:'Rows returned',sqlHistoryAffected:'Rows affected',
    sqlExportCsv:'Export results as CSV',sqlSelectStatement:'Select a complete statement to run.',
    sqlCancel:'Request cancellation',
    sqlFormat:'Format SQL',sqlFormatUnavailable:'This SQL cannot be formatted safely. Check quotes, comments, or client batch delimiters.',
    sqlCancelRequested:'Cancellation was requested. Check the database for the outcome of writes.',
    sqlCancelNotRunning:'Execution has already ended or has yet to start.',
    SQL_WORKSPACE_CANCELLED:'Execution was cancelled.',SQL_WORKSPACE_CANCEL_UNAVAILABLE:'The driver could not accept cancellation.'
  });
  let historyRoute='', historyRequest=0, historyLoading=false, historyFailed=false, historyEntries=null;
  const editorKeywords=['SELECT','FROM','WHERE','JOIN','ON','GROUP BY','ORDER BY','LIMIT','UPDATE',
    'INSERT INTO','DELETE FROM','VALUES','WITH','HAVING','DISTINCT','NULL','EXPLAIN'];
  const sqlEditor=window.RivomeshSqlEditor;

  function completionProfile() {
    const hints = products.get(selected?.product)?.sqlCompletion;
    if (hints?.version !== 1 || !['"', '`', '['].includes(hints.identifierQuote)
        || !Array.isArray(hints.keywords) || !Array.isArray(hints.functions)
        || hints.keywords.length + hints.functions.length > 512) return null;
    return hints;
  }

  function editorOptions() {
    const product=selected?.product;
    const dialect=products.get(product)?.sqlEditorDialect;
    const style=window.RivomeshLegacyJdbcProfiles?.[product]?.identifierStyle;
    const backticks=dialect==='MYSQL'||style==='BACKTICK'||usesBacktickIdentifiers(product);
    const identifierQuote=completionProfile()?.identifierQuote ??
      (dialect==='SQL_SERVER'||style==='BRACKET'?'[':backticks?'`':'"');
    return {dialect,backticks:identifierQuote==='`',identifierQuote};
  }

  function syncHighlightScroll() {
    const highlight=$('sql-highlight');
    highlight.scrollTop=controls.input.scrollTop;
    highlight.scrollLeft=controls.input.scrollLeft;
  }

  function renderHighlight() {
    const highlight=$('sql-highlight');
    const enabled=!$('sql-format').hidden;
    highlight.hidden=!enabled;
    controls.input.classList.toggle('sql-highlighted',enabled);
    if(!enabled){highlight.replaceChildren();return;}
    const {tokens}=sqlEditor.lex(controls.input.value,editorOptions());
    const content=document.createDocumentFragment();
    let plain='';
    for(const token of tokens){
      if(token.kind==='keyword'||token.kind==='literal'||token.kind==='comment'){
        if(plain){content.append(document.createTextNode(plain));plain='';}
        content.append(node('span',token.value,'sql-token-'+token.kind));
      }else plain+=token.value;
    }
    content.append(document.createTextNode(plain+'\n'));
    highlight.replaceChildren(content);
    syncHighlightScroll();
  }

  function completionChoices(range, script) {
    const database=controls.database.value;
    const before=script?.slice(0,range.start).trimEnd()??'';
    const qualified=before.endsWith('.');
    const authorizedRelations = readCatalogs.get(database)?.relations ?? [];
    const source=qualified && sqlEditor.completionSource(script,range.start,editorOptions());
    const matches=(schema,table)=>table?.toLowerCase()===source.table.toLowerCase()
      && (!source.schema || schema?.toLowerCase()===source.schema.toLowerCase());
    const columns=relation=>(relation?.columns??[]).filter(c=>!c.redacted && (!restricted()||simpleIdentifier.test(c.name)))
      .map(({name})=>({label:name,value:restricted()?name:quote(name),identifier:true}));
    if (restricted() && source) {
      const tables=authorizedRelations.filter(t=>matches(t.schema,t.name));
      return tables.length===1?columns(tables[0]):[];
    }
    if (restricted()) return [
      ...authorizedRelations.filter(table => simpleIdentifier.test(table.schema) && simpleIdentifier.test(table.name))
        .map(table => ({label: table.name+' · '+table.schema, value: qualified ? table.name : table.schema + '.' + table.name})),
      ...[...new Set(authorizedRelations.flatMap(table => (table.columns??[]).filter(column=>!column.redacted).map(column => column.name)))]
        .filter(name => simpleIdentifier.test(name)).map(value => ({label: value, value})),
      ...['SELECT', 'FROM', 'WHERE', 'AND'].map(value => ({label: value, value}))
    ];
    const loaded=[...controls.tree.querySelectorAll('[data-sql-kind="SCHEMA"],[data-sql-leaf="true"]')]
      .filter(item=>item.closest('[data-sql-kind="DATABASE"]')?.dataset.sqlName===database);
    if (source) {
      const scopes=loaded.filter(item=>item.dataset.sqlScope).map(item=>JSON.parse(item.dataset.sqlScope))
        .filter(scope=>matches(scope.schema,scope.table));
      if (scopes.length!==1) return [];
      const scope=scopes[0], key=route('sql-relation')+'?'+params(scope);
      if (currentScope?.catalog===scope.catalog && currentScope?.schema===scope.schema
          && currentScope?.table===scope.table && currentRelation) return columns(currentRelation);
      if (!columnHints.has(key)) {
        if (columnHints.size>=32) columnHints.delete(columnHints.keys().next().value);
        columnHints.set(key,api(key).then(result=>columns(result.relation)).catch(()=>[]));
      }
      return columnHints.get(key);
    }
    const hints=completionProfile();
    const keywords=[...editorKeywords,...(hints?.keywords??[]).filter(k=>typeof k==='string'&&/^[A-Za-z][A-Za-z0-9_ ]{0,63}$/.test(k))];
    const functions=(hints?.functions??[]).filter(f=>typeof f==='string'&&/^[A-Za-z][A-Za-z0-9_]{0,63}$/.test(f));
    return [
      ...(currentRelation?.columns??[]).map(({name})=>({label:name,value:quote(name),identifier:true})),
      ...loaded.map(item=>{
        const name=item.dataset.sqlName;
        const schema=qualified ? null
          : item.parentElement.closest('[data-sql-kind="SCHEMA"]')?.dataset.sqlName;
        return {label:schema?name+' · '+schema:name, value:schema?quote(schema)+'.'+quote(name):quote(name),identifier:true};
      }),
      ...keywords.map(value=>({label:value,value})),
      ...functions.map(name=>({label:name+'()',value:name+'()'}))
    ];
  }

  function renderExecutionHistory() {
    const panel=$('sql-history'), list=$('sql-history-list'), status=$('sql-history-status');
    let context = '';
    if (visible && selected && !catalogLoading && workspaceRole() && products.get(selected.product)?.nativeSql) {
      if (!restricted()) context = route('sql/history') + '?' + params(controls.database.value ? {database: controls.database.value} : {});
      else if (queryProfile) context = route('query/history') + '?' + new URLSearchParams({
        revision: selected.revision, profileRevision: queryProfile.profileRevision
      });
    }
    if(context!==historyRoute){
      historyRoute=context;
      ++historyRequest;
      historyLoading=false;
      historyFailed=false;
      historyEntries=null;
      if(context&&panel.open)void refreshExecutionHistory();
    }
    panel.hidden=!context;
    $('sql-history-refresh').disabled=historyLoading;
    status.textContent=historyLoading?t('pending'):historyFailed?t('sqlHistoryUnavailable')
      :historyEntries?.length===0?t('sqlHistoryEmpty'):'';
    list.replaceChildren(...(historyEntries||[]).map(entry=>{
      const line=node('li');
      const outcome=['EXECUTED','READ'].includes(entry.outcome)?t('SUCCEEDED'):entry.outcome==='CANCELLED'?t('SQL_WORKSPACE_CANCELLED'):t('FAILED');
      const summary=[outcome,entry.elapsedMillis==null?null:entry.elapsedMillis+' ms',
        entry.returnedRows==null?null:t('sqlHistoryReturned')+' '+entry.returnedRows,
        entry.affectedRows==null?null:t('sqlHistoryAffected')+' '+entry.affectedRows,
        entry.sqlState, entry.truncated?t('sqlTruncated'):null].filter(Boolean);
      line.append(node('time',new Date(entry.at).toLocaleString()),node('span',' · '+summary.join(' · '),'subtle'));
      if(entry.statement)line.append(node('code',entry.statement));
      return line;
    }));
  }

  async function refreshExecutionHistory() {
    if(!historyRoute)return;
    const ticket=++historyRequest;
    historyLoading=true;
    historyFailed=false;
    renderExecutionHistory();
    try{
      const page=await api(historyRoute);
      if(ticket===historyRequest)historyEntries=page.entries;
    }catch(error){
      if(ticket===historyRequest){
        historyEntries=null;
        historyFailed=true;
      }
    }finally{
      if(ticket===historyRequest){
        historyLoading=false;
        renderExecutionHistory();
      }
    }
  }

  function exportCsv(columns,rows) {
    const csvCell=value=>{
      let str=String(value??'');
      if (/^[\t\r\n]|^\s*[=+@-]/.test(str))str="'"+str;
      return '"'+str.replaceAll('"','""')+'"';
    };
    const data=[columns,...rows].map(row=>row.map(csvCell).join(',')).join('\r\n');
    const url=URL.createObjectURL(new Blob(['\ufeff'+data+'\r\n'],{type:'text/csv;charset=utf-8'}));
    const anchor=node('a');anchor.href=url;anchor.download='rivomesh-result.csv';anchor.click();
    setTimeout(()=>URL.revokeObjectURL(url),1000);
  }

  function renderControls() {
    refreshBar();
    const product = products.get(selected?.product);
    const nativeData = Boolean(product?.nativeData);
    const editorLabel = $('query-workspace-view').querySelector('[data-sql-i18n=sqlEditor],[data-sql-i18n=dataWorkspaceEditor]');
    if (editorLabel) {
      editorLabel.dataset.sqlI18n = nativeData ? 'dataWorkspaceEditor' : 'sqlEditor';
      editorLabel.textContent = t(editorLabel.dataset.sqlI18n);
    }
    controls.execute.dataset.sqlI18n = nativeData ? 'dataWorkspaceRun' : 'sqlRun';
    controls.execute.textContent = t(controls.execute.dataset.sqlI18n);
    const native=bridge.nativeSnapshotUi?.(selected?.product);
    const examples=$('workspace-examples');
    examples.replaceChildren();
    if(nativeData && Array.isArray(native?.examples)) {
      const key=draftKey;
      for(const item of native.examples.slice(0,8)){
        const title=document.documentElement.lang.startsWith('en')?item.label?.en:item.label?.zh;
        if(!title || typeof item.query!=='string' || item.query.length>4096)continue;
        const load=action(title,()=>{
          if(key!==draftKey || running || controls.input.value || controls.input.disabled)return;
          controls.input.value=item.query;
          controls.input.dispatchEvent(new Event('input',{bubbles:true}));
          controls.input.focus();
        });
        load.disabled=Boolean(controls.input.value||running||directoryLoading);
        examples.append(load);
      }
    }
    examples.hidden=!examples.childElementCount;
    controls.input.placeholder = !nativeData ? '' : product.fileConnector ? native?.workspaceExample ?? fileExample
      : native?.workspaceExample ?? window.RivomeshLegacyMessages?.dataProducts?.[selected.product]?.workspaceExample ?? '';
    const changingContext = running || directoryLoading;
    const waitingForDatabase = changingContext || catalogLoading;
    const submit = maySubmit(selected);
    const direct = mayExecuteDirect(selected);
    const write = submit || direct;
    const executionReady = product?.nativeSql && (!restricted() || (restrictedFile() ? fileCatalogReady : queryProfile));
    workspaceLayout.classList.toggle('hidden', Boolean(selected && !selected.query && !write));
    $('sql-workspace-changes').hidden = !writesAvailable();
    $('sql-workspace-changes').disabled = changingContext;
    const readOnly = restricted();
    const file = restrictedFile();
    const routedFile = file && filePreviewRouting;
    controls.input.maxLength = readOnly ? (write ? 8192 : 4096) : 16384;
    const parameters = $('sql-parameters');
    $('sql-parameters-field').hidden = !readOnly || !controls.input.value.includes('?') && !parameters.value;
    parameters.disabled = waitingForDatabase;
    controls.execute.disabled = waitingForDatabase || !(write || executionReady);
    controls.database.parentElement.hidden = file;
    controls.fileExecutor.parentElement.hidden = !routedFile;
    controls.fileExecutor.disabled = waitingForDatabase || !selected;
    if (file) controls.input.placeholder = 'SELECT * FROM filename';
    setLabel($('sql-execute-current'), product?.sqlEditorDialect==='SQL_SERVER'?'sqlRunBatch':'sqlRunCurrent');
    for(const button of [$('sql-execute-current'),$('sql-format')]){
      button.hidden=nativeData||(!product?.nativeSql&&!write);
      button.disabled=controls.execute.disabled;
    }
    renderFavorites();
    $('sql-completions').setAttribute('aria-label',t('sqlSuggestions'));
    if (controls.execute.disabled) completion.hide();
    renderHighlight();
    $('sql-cancel').hidden=!execution;
    $('sql-cancel').disabled=Boolean(execution?.cancelling);
    renderExecutionHistory();
    $('sql-generate').disabled = controls.execute.disabled || !currentScope || nativeData || Boolean(readOnly && !queryFields().length);
    controls.connection.disabled = changingContext || !directory.size;
    controls.database.disabled = waitingForDatabase || !selected || (readOnly && controls.database.options.length < 2);
    $('sql-reload').disabled = changingContext;
    window.RivomeshConnections?.decorateProduct(controls.connection, {
      compact: true, omitEmpty: true, searchLabel: 'sqlSearchConnections', emptyLabel: 'sqlNoMatchingConnections'
    });
    const mode = $('sql-execution-mode');
    const dataHelp=bridge.nativeLabel?.(selected?.product,'workspaceHelp')
      ||window.RivomeshLegacyMessages?.dataProducts?.[selected?.product]?.workspaceHelp
      ||(bridge.nativeSnapshotPeer?.(selected?.product,'SOURCE')?'dataWorkspaceReadOnly':'dataWorkspace_'+selected?.product);
    mode.textContent = write ? t(submit && direct ? 'writingBothModes' : direct ? 'writingDirectMode' : 'writingSharedMode')
      : product ? t(file ? 'sqlFileReadOnly' : readOnly ? 'sqlScopedRead' : nativeData ? product.fileConnector ? bridge.nativeLabel?.(selected.product,'workspaceHelp') || 'dataWorkspaceMountedFiles' : dataHelp : product.nativeSql ? 'sqlNativeMode' : 'sqlCatalogOnly') : '';
    if (readOnly && !file && !write) mode.textContent = mode.textContent.replace('{rows}', queryProfile?.maxRows ?? 32);
  }

  // Only application-owned factories can be selected. Server values are never module URLs.
  const resultViews = new Map([
    ['TABLE', () => result => grid(result.columns, result.rows, result)],
    ['TREE', async () => {
      if (!window.RivomeshTreeView) await window.RivomeshLoadJsonView();
      if (typeof window.RivomeshTreeView !== 'function') throw new Error('MISSING_VIEW');
      return result => window.RivomeshTreeView(result, t('queryWorkspaceRedacted'));
    }],
    ['JSON', async () => {
      if (!window.RivomeshJsonView) await window.RivomeshLoadJsonView();
      if (typeof window.RivomeshJsonView !== 'function') throw new Error('MISSING_VIEW');
      return result => window.RivomeshJsonView(result, t('queryWorkspaceRedacted'));
    }]
  ]);
  const loadedViews = new Map();
  const mountedViews = new Set();

  function loadView(key) {
    if (!resultViews.has(key)) return Promise.reject(new Error('UNSUPPORTED_VIEW'));
    if (!loadedViews.has(key)) {
      const pending = Promise.resolve().then(resultViews.get(key)).catch(error => {
        loadedViews.delete(key);
        throw error;
      });
      loadedViews.set(key, pending);
    }
    return loadedViews.get(key);
  }

  function attachDraft(host,result,signal) {
    const endpoint=route('sql/preview'),submission=route('sql/submit');
    const context={role:workspaceRole(),revision:selected.revision,database:controls.database.value};
    let loading=false,dialog;
    const open=async(row,column)=>{
      if(loading||dialog?.open||signal.aborted)return;
      loading=true;
      try{
        if(!window.RivomeshDraftDialog)await window.RivomeshLoadDraftView();
        if(signal.aborted||!host.isConnected||!visible)return;
        dialog=window.RivomeshDraftDialog(result,{row,column,signal,show:bridge.showManagedDialog,
          requestId:()=>bridge.requestId(),
          submit:(plan,id)=>api(submission+'?'+new URLSearchParams(context),{method:'POST',
            headers:{'Content-Type':'application/json','X-Request-ID':id},body:JSON.stringify(plan)}),
          preview:batch=>api(endpoint,{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
            body:JSON.stringify({...context,...batch})})});
      }catch{if(!signal.aborted)controls.error.textContent=t('sqlResultUnavailable');}
      finally{loading=false;}
    };
    host.prepend(action(t('sqlDraftPreview'),()=>open()));
    for(const cell of host.querySelectorAll('tbody td')){
      if(!result.origin.columns[cell.cellIndex]?.writable)continue;
      cell.tabIndex=0;
      const edit=()=>open(cell.parentElement.sectionRowIndex,cell.cellIndex);
      cell.ondblclick=edit;
      cell.onkeydown=event=>{if(event.key==='F2'){event.preventDefault();edit();}};
    }
  }

  function mountView(result) {
    const host = node('div');
    const lifetime = new AbortController();
    let revision = 0;
    const view = {
      async update(model) {
        const current = ++revision;
        const key = model.view ?? 'TABLE';
        let render;
        try { render = await loadView(key); }
        catch { render = null; }
        if (lifetime.signal.aborted || current !== revision) return;
        if (render) {
          host.replaceChildren(render(model,lifetime.signal));
          if (key==='TABLE' && model.references && model.origin && !model.origin.denial && !model.truncated
              && !model.redactedColumns?.length) attachDraft(host,model,lifetime.signal);
        }
        else {
          host.replaceChildren(label('p', 'sqlViewFallback', 'subtle'), grid(model.columns, model.rows, model));
          if (resultViews.has(key)) {
            const retry = label('button', 'sqlRetryView', 'quiet');
            retry.type = 'button';
            retry.addEventListener('click', () => view.update(model), {once:true, signal:lifetime.signal});
            host.append(retry);
          }
        }
      },
      destroy() {
        lifetime.abort();
        host.replaceChildren();
        host.remove();
        mountedViews.delete(view);
      }
    };
    if (products.get(selected?.product)?.nativeData && !result.references && result.rows.length) {
      const toolbar = node('div', null, 'detail-actions');
      for (const [key, name] of [['TABLE','sqlTableView'],['TREE','sqlTreeView']]) {
        const control = label('button', name, 'quiet');
        control.type = 'button';
        control.addEventListener('click', () => view.update({...result,view:key}), {signal:lifetime.signal});
        toolbar.append(control);
      }
      controls.results.append(toolbar);
    }
    mountedViews.add(view);
    controls.results.append(host);
    return view.update(result);
  }

  let baseline;
  function comparison(result) {
    if (!result.columns.length || result.affectedRows!=null || result.truncated || result.truncatedCells?.length
        || result.redactedColumns?.length || result.rows.length>200 || result.columns.length>64) return;
    const scope=JSON.stringify([selected?.id,selected?.revision,workspaceRole(),controls.database.value,result.columns]);
    const toolbar=node('div',null,'detail-actions'),output=node('div');
    output.setAttribute('aria-live','polite');
    function control(name,run) {
      const item=label('button',name,'quiet');
      item.type='button';
      item.onclick=run;
      toolbar.append(item);
    }
    function show() {
      const differences=[];
      const display=value=>value===undefined?t('sqlMissing'):JSON.stringify(value);
      for(let i=0;i<Math.max(baseline.rows.length,result.rows.length)&&differences.length<100;i++){
        for(let j=0;j<result.columns.length&&differences.length<100;j++){
          const before=baseline.rows[i]?.[j],after=result.rows[i]?.[j];
          if(before!==after)differences.push([(i+1)+' / '+(j+1)+' · '+result.columns[j],display(before),display(after)]);
        }
      }
      output.replaceChildren(label('p','sqlCompareHint','subtle'),differences.length
        ?grid([t('sqlPosition'),t('sqlBefore'),t('sqlAfter')],differences):label('p','sqlNoDiff'));
    }
    function update(){
      toolbar.replaceChildren();
      output.replaceChildren();
      if(!baseline)control('sqlPinRows',()=>{baseline={scope,rows:result.rows};update();});
      else {
        if(baseline.scope===scope && baseline.rows!==result.rows)control('sqlCompareRows',show);
        control('sqlForgetRows',()=>{baseline=null;update();});
      }
    }
    update();
    controls.results.append(toolbar,output);
  }

  function clearResult(keepBaseline=false) {
    if(!keepBaseline)baseline=null;
    for (const view of mountedViews) view.destroy();
    cellDialog?.close();
    controls.error.textContent = '';
    controls.results.replaceChildren();
    $('sql-results-panel').hidden = true;
    $('sql-elapsed').textContent = '';
    delete $('sql-elapsed').dataset.sqlI18n;
  }

  function clearRelation() {
    currentScope = null;
    currentRelation = null;
    ++detailGeneration;
    controls.tree.querySelector('[aria-current="true"]')?.removeAttribute('aria-current');
    $('sql-relation-panel').hidden = true;
    controls.relation.replaceChildren();
  }

  async function connectionPages(path, ticket) {
    const first = await api(path);
    const connections = [...first.connections];
    const unavailable = [...(first.unavailable ?? [])];
    let cursor = first.next;
    while (cursor && visible && ticket === generation) {
      const page = await api(path + '&after=' + encodeURIComponent(cursor));
      connections.push(...page.connections);
      unavailable.push(...(page.unavailable ?? []));
      cursor = page.next;
    }
    return {...first, connections, unavailable};
  }

  function showUnavailable(rows = []) {
    const section = $('sql-unavailable');
    section.hidden = !rows.length;
    section.querySelector('ul').replaceChildren(...rows.map(row => {
      const item = node('li', row.name + ' · ' + row.product + ' — ');
      item.append(label('span', 'sqlReason' + row.reason));
      return item;
    }));
  }

  async function refreshDirectory() {
    const ticket = ++generation;
    ++catalogGeneration;
    directoryLoading = true;
    catalogLoading = false;
    showUnavailable();
    $('sql-manage-connections').hidden = true;
    renderControls();
    setLabel(controls.status, 'pending');
    try {
      const native = nativeWorkspace();
      const administrator = can('ACCOUNT_ADMIN');
      const catalogPath = native ? '/v1/connections?limit=50'
        : administrator && writesAvailable() ? '/connections?limit=50'
        : canReadWorkspace() ? '/query-connections?limit=20' : '';
      const [supported, queryPage, writePage] = await Promise.allSettled([
        native && administrator ? api('/connection-products') : [],
        catalogPath ? connectionPages(catalogPath, ticket) : {connections: []},
        !administrator && writesAvailable() ? connectionPages('/workspace-write-connections?limit=50', ticket) : {connections: []}
      ]);
      if (!visible || ticket !== generation) return;
      if (supported.status === 'rejected') throw supported.reason;
      products = new Map(supported.value.map(product => [product.id, product]));
      filePreviewRouting = queryPage.value?.filePreviewRouting === true;
      const entries = new Map();
      const unavailable = queryPage.value?.unavailable ?? [];
      for (const entry of queryPage.value?.connections ?? []) {
        if (native && !administrator) {
          if (!entry.nativeSql) {
            unavailable.push({...entry, reason:'NATIVE'});
            continue;
          }
          products.set(entry.product, entry);
        } else if (!administrator) products.set(entry.product, {nativeSql: true, nativeData: entry.filePreview, fileConnector: entry.filePreview});
        const product = products.get(entry.product);
        const query = Boolean(product && (product.nativeSql || product.connectionCatalogFormats?.length));
        const write = administrator && !entry.archivedAt && writesAvailable() && (entry.workspaceWrites
          ?? window.RivomeshLegacyJdbcProfiles?.[entry.product]?.workspace?.workspaceWrites) ? entry : undefined;
        if (query || write) entries.set(entry.id, {...entry, query, write});
      }
      for (const entry of writePage.value?.connections ?? []) {
        if (entry.workspaceWrites === false || entry.problem) continue;
        const existing = entries.get(entry.id);
        if (!existing || existing.revision !== entry.revision) {
          const queryError = queryPage.status === 'rejected' ? queryPage.reason : null;
          entries.set(entry.id, {...entry, query: false, write: entry,
            queryError, queryRevisionChanged: Boolean(existing)});
        } else existing.write = entry;
      }
      showUnavailable(unavailable);
      $('sql-unavailable').open = !entries.size && unavailable.length > 0;
      directory = entries;
      controls.connection.replaceChildren(option('', t('sqlSelect')));
      for (const entry of directory.values()) {
        const product = window.RivomeshConnections?.productLabel(entry.product) || entry.product;
        const choice = option(entry.id, entry.name + ' · ' + product);
        choice.dataset.product = entry.product;
        choice.dataset.pickerName = entry.name;
        choice.dataset.pickerContext = product;
        controls.connection.append(choice);
      }
      controls.connection.value = directory.has(targetId) ? targetId : directory.keys().next().value || '';
      const directoryIssue = queryPage.status === 'rejected' && !directory.size ? queryPage : writePage;
      if (directoryIssue.status === 'rejected') controls.status.textContent = directoryIssue.reason.message;
      else if (directory.size) controls.status.textContent = '';
      else {
        setLabel(controls.status, native ? 'sqlNoConnections' : 'queryWorkspaceNoGrants');
        $('sql-manage-connections').hidden = !can('ACCOUNT_ADMIN');
      }
      changeConnection();
      if (refreshDraft) {
        const draft = refreshDraft;
        refreshDraft = null;
        if (selected?.id === draft.connection && selected.revision === draft.revision && (selected.query || mayWrite(selected))) {
          const key=JSON.stringify([selected.id,selected.revision,workspaceRole(),draft.database??'',draft.executor??'']);
          drafts.set(key,{...draft,parameters:''});
          if (draftKey===key) { draftKey=null;bindDraft(); }
        }
      }
    } catch (error) {
      if (visible && ticket === generation) controls.status.textContent = error.message;
    } finally {
      if (visible && ticket === generation) {
        directoryLoading = false;
        if (controls.status.dataset.sqlI18n === 'pending') delete controls.status.dataset.sqlI18n;
        renderControls();
      }
    }
  }

  function workspaceRole() {
    if (restricted() && selected?.query) return 'QUERY';
    return ['SOURCE', 'SINK', 'SQL'].find(role => Object.hasOwn(selected?.roles || {}, role)) || '';
  }

  function changeConnection() {
    const previous = selected;
    selected = directory.get(controls.connection.value) || null;
    if (previous?.id !== selected?.id || previous?.revision !== selected?.revision) {
      controls.fileExecutor.replaceChildren();
      if (previous) {
        rememberDraft();
        draftKey=null;
        controls.input.value='';
        if (previous.id===selected?.id || !directory.has(previous.id)) {
          for(let i=favorites.length-1;i>=0;i--)if(JSON.parse(favorites[i].scope)[0]===previous.id)favorites.splice(i,1);
          for (const key of drafts.keys()) if (JSON.parse(key)[0]===previous.id) drafts.delete(key);
        }
      }
      controls.error.textContent = '';
      showChangeReceipt();
    }
    targetId = selected?.id ?? '';
    refreshCatalog();
  }

  async function refreshCatalog() {
    completion.hide();
    rememberDraft();
    draftKey=null;
    const ticket = ++catalogGeneration;
    nativeDefaultDatabase = '';
    fileCatalogReady = false;
    queryProfile = null;
    readCatalogs.clear();
    columnHints.clear();
    restrictedDefault = null;
    $('sql-parameters').value = '';
    clearRelation();
    clearResult();
    const pin = JSON.stringify([selected?.id, selected?.revision, workspaceRole()]);
    const previousDatabase = refreshDraft && refreshDraft.connection===selected?.id && refreshDraft.revision===selected?.revision
      ? refreshDraft.database : pin === databasePin ? controls.database.value : '';
    databasePin = pin;
    controls.database.replaceChildren(option('', t('sqlDefaultDatabase')));
    controls.tree.replaceChildren();
    catalogLoading = Boolean(selected?.query && workspaceRole());
    renderControls();
    if (!catalogLoading) {
      bindDraft();
      if (selected?.queryError) controls.tree.append(node('p', selected.queryError.message, 'error'));
      else if (selected?.queryRevisionChanged)
        controls.tree.append(label('p', 'CONNECTION_QUERY_PROFILE_CHANGED', 'subtle'));
      else if (selected && !selected.query) controls.tree.append(label('p', 'writingQueryUnavailable', 'subtle'));
      return;
    }
    controls.tree.append(label('p', 'pending', 'subtle'));
    try {
      const readOnly = restricted();
      if (restrictedFile()) {
        const scope = new URLSearchParams({revision: selected.revision});
        if (filePreviewRouting) {
          const previousExecutor = controls.fileExecutor.value;
          const {executors, automatic} = await api(route('file-preview/executors') + '?' + scope);
          if (!current(ticket)) return;
          const ids = executors.map(node => node.id);
          const placeholder = option('', t(automatic ? 'sqlAutomaticFileExecutor' : 'sqlSelectFileExecutor'));
          placeholder.dataset.sqlAutomatic = String(automatic === true);
          controls.fileExecutor.replaceChildren(placeholder, ...ids.map(id => option(id, id)));
          controls.fileExecutor.value = ids.includes(previousExecutor) ? previousExecutor : !automatic && ids.length === 1 ? ids[0] : '';
          if (!controls.fileExecutor.value && !automatic) {
            controls.tree.replaceChildren(label('p', ids.length ? 'FILE_PREVIEW_EXECUTOR_REQUIRED' : 'FILE_PREVIEW_EXECUTOR_UNAVAILABLE', 'subtle'));
            return;
          }
          if (controls.fileExecutor.value) scope.set('executor', controls.fileExecutor.value);
        }
        const result = await api(route('file-preview') + '?' + scope);
        if (!current(ticket)) return;
        fileCatalogReady = true;
        controls.tree.replaceChildren();
        for (const [file] of result.rows) {
          controls.tree.append(action(file, () => {
            controls.input.value = 'SELECT * FROM "' + file.replaceAll('"', '""') + '"';
            controls.input.focus();
          }));
        }
        if (!result.rows.length) controls.tree.append(label('p', 'sqlEmpty', 'subtle'));
        if (result.truncated) controls.tree.append(label('p', 'sqlTruncated', 'subtle'));
        return;
      }
      let listing;
      if (readOnly) {
        const scope = new URLSearchParams({revision: selected.revision});
        const {profile} = await api(route('query-profile') + '?' + scope);
        if (!current(ticket)) return;
        if (profile?.state !== 'ACTIVE' || profile.connectionRevision !== selected.revision) {
          controls.tree.replaceChildren(label('p', 'CONNECTION_QUERY_PROFILE_UNAVAILABLE', 'subtle'));
          return;
        }
        const catalog = await api(route('query-catalog') + '?' + scope);
        if (!current(ticket)) return;
        queryProfile = profile;
        restrictedDefault = catalog.database;
        readCatalogs.set(catalog.database, catalog);
        listing = {currentDatabase: catalog.database,
          databases: [...new Set([catalog.database, ...(catalog.databases ?? [])].filter(Boolean))]};
      } else {
        listing = await api(route('sql-databases') + '?' + params());
      }
      if (!current(ticket)) return;
      if (!readOnly) nativeDefaultDatabase = listing.currentDatabase || '';
      const databases = listing.databases || [];
      if (databases.length) {
        controls.database.replaceChildren(...databases.map(database => option(database, database)));
        controls.database.value = databases.includes(previousDatabase) ? previousDatabase
          : databases.includes(listing.currentDatabase) ? listing.currentDatabase : databases[0];
      }
      controls.tree.replaceChildren();
      for (const database of databases) {
        const branch = addBranch(controls.tree, database, {catalog: database}, ticket, 'DATABASE');
        if (database === controls.database.value) branch.open = true;
      }
      if (!databases.length) controls.tree.append(label('p', 'sqlEmpty', 'subtle'));
      if (listing.truncated) controls.tree.append(label('p', 'sqlTruncated', 'subtle'));
      renderControls();
      filterTree();
    } catch (error) {
      if (current(ticket)) controls.tree.replaceChildren(node('p', error.message, 'error'));
    } finally {
      if (current(ticket)) {
        catalogLoading = false;
        bindDraft();
        renderControls();
      }
    }
  }

  function changeDatabase() {
    columnHints.clear();
    completion.hide();
    bindDraft();
    clearRelation();
    clearResult();
    const branch = [...controls.tree.children]
      .find(item => item.dataset.sqlKind === 'DATABASE' && item.dataset.sqlName === controls.database.value);
    if (branch) branch.open = true;
    renderControls();
  }

  function addBranch(parent, caption, scope, ticket, kind) {
    const branch = node('details', null, 'sql-tree-branch');
    const heading = node('summary', null, 'sql-tree-heading');
    heading.append(bridge.catalogObjectIcon(kind), node('span', caption));
    const leaf = kind === 'TABLE' || kind === 'VIEW';
    const content = node('div', null, 'sql-tree-content');
    branch.dataset.sqlName = caption;
    if (leaf) branch.dataset.sqlScope = JSON.stringify(scope);
    branch.dataset.sqlLeaf = String(leaf);
    branch.dataset.sqlKind = kind;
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

  async function restrictedChildren(scope, ticket) {
    const query = new URLSearchParams({revision: selected.revision, ...readDatabase(scope.catalog)});
    let catalog = readCatalogs.get(scope.catalog);
    if (!catalog) {
      catalog = await api(route('query-catalog') + '?' + query);
      if (!current(ticket)) return;
      readCatalogs.set(scope.catalog, catalog);
    }
    if (!scope.schema) {
      const schemas = catalog.schemas ?? [...new Set(catalog.relations.map(table => table.schema))];
      return {kind: 'SCHEMA', items: schemas.map(name => ({name}))};
    }
    if (!catalog.schemas)
      return {kind: 'TABLE', items: catalog.relations.filter(table => table.schema === scope.schema)};
    query.set('schema', scope.schema);
    const {relations} = await api(route('query-catalog') + '?' + query);
    if (current(ticket)) catalog.relations.push(...relations);
    return {kind: 'TABLE', items: relations};
  }

  async function loadChildren(scope, ticket, content, after) {
    if (!after) content.replaceChildren(label('p', 'pending', 'subtle'));
    try {
      const hint = completionProfile()?.catalogPageSize;
      const limit = Number.isInteger(hint) && hint >= 1 && hint <= 50 ? String(hint) : '50';
      const page = restricted()
        ? await restrictedChildren(scope, ticket)
        : await api(route('sql-catalog') + '?' + params(scope, after ? {after, limit} : {limit}));
      if (!current(ticket) || !root.contains(content)) return;
      if (!after) content.replaceChildren();
      content.querySelector('.sql-catalog-empty')?.remove();
      if (page.kind === 'SCHEMA') {
        if (page.items.length && !content.querySelector('.sql-tree-group'))
          content.append(label('p', 'sqlSchemas', 'sql-tree-group'));
        for (const item of page.items) addBranch(content, item.name, {...scope, schema: item.name}, ticket, 'SCHEMA');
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
          for (const item of relations) addBranch(group, item.name, {...scope, table: item.name}, ticket, match ? 'VIEW' : 'TABLE');
        }
      }
      if (!content.querySelector('[data-sql-name]'))
        content.append(label('p', page.next ? 'sqlEmptyCatalogPage' : 'sqlEmpty', 'subtle sql-catalog-empty'));
      if (page.next) content.append(action(t('sqlMore'), event => {
        event.currentTarget.remove();
        void loadChildren(scope, ticket, content, page.next);
      }));
      filterTree();
    } catch (error) {
      if (current(ticket) && root.contains(content)) {
        if (!after) content.replaceChildren();
        showMetadataRetry(content, error, () => void loadChildren(scope, ticket, content, after));
      }
    }
  }

  async function loadRelation(scope, ticket, branch, property) {
    const detailTicket = ++detailGeneration;
    const currentDetail = () => current(ticket) && detailTicket === detailGeneration;
    if (branch) branch.replaceChildren(label('p', 'pending', 'subtle'));
    try {
      let relation;
      if (restricted()) {
        const query = new URLSearchParams({revision: selected.revision, ...readDatabase(scope.catalog), schema: scope.schema, table: scope.table});
        const metadata = await api(route('query-catalog') + '?' + query);
        relation = {...metadata, catalog: scope.catalog, nativeSchema: scope.schema, table: scope.table,
          columns: metadata.columns.map((column, index) => ({...column, position: index + 1})),
          constraintsAndIndexes: {indexes: Object.entries(metadata.indexes || {}).flatMap(([name, fields]) =>
            fields.map((column, index) => ({name, column, position: index + 1})))}};
      } else {
        ({relation} = await api(route('sql-relation') + '?' + params(scope)));
      }
      if (!current(ticket)) return;
      if (branch) renderTreeProperties(branch, relation, scope, ticket);
      filterTree();
      if (!currentDetail()) return;
      if (running && controls.database.value !== scope.catalog) return;
      currentScope = scope;
      currentRelation = relation;
      if (controls.database.value !== scope.catalog) {
        controls.database.value = scope.catalog;
        clearResult();
      }
      for (const heading of controls.tree.querySelectorAll('[aria-current]')) heading.removeAttribute('aria-current');
      const match = [...controls.tree.querySelectorAll('.sql-tree-branch[data-sql-leaf=true]')]
        .find(item => item.dataset.sqlScope === JSON.stringify(scope));
      match?.firstElementChild.setAttribute('aria-current', 'true');
      renderControls();
      renderRelation(relation, property ? [property] : undefined);
      if (property) revealProperty(property);
    } catch (error) {
      if (current(ticket) && branch) {
        branch.replaceChildren();
        showMetadataRetry(branch, error, () => void loadRelation(scope, ticket, branch));
      }
      if (currentDetail()) {
        currentScope = null;
        currentRelation = null;
        controls.relation.replaceChildren(node('p', error.message, 'error'));
        $('sql-relation-panel').hidden = false;
        $('sql-generate').disabled = true;
        $('sql-copy-object').disabled = true;
      }
    }
  }

  function showMetadataRetry(content, error, retry) {
    const feedback = node('div', null, 'sql-metadata-retry');
    feedback.append(node('p', error.message, 'error'), action(t('sqlRetryMetadata'), () => {
      feedback.remove();retry();
    }));
    content.append(feedback);
  }

  function formatJson(value) {
    if (!/^[{\[]/.test(value.trimStart())) return null;
    try { JSON.parse(value); } catch { return null; }
    // Format the original tokens so large numbers, duplicate keys and string escapes survive.
    const tokens = value.match(/"(?:\\.|[^"\\])*"|[{}\[\]:,]|[^ \r\n\t{}\[\]:,"]+/g);
    const output = [];
    let depth = 0;
    const nextLine = () => '\n' + '  '.repeat(Math.min(depth, 32));
    for (const [index, token] of tokens.entries()) {
      if (token === '{' || token === '[') {
        output.push(token);
        ++depth;
        if (tokens[index + 1] !== (token === '{' ? '}' : ']')) output.push(nextLine());
      } else if (token === '}' || token === ']') {
        --depth;
        if (tokens[index - 1] !== (token === '}' ? '{' : '[')) output.push(nextLine());
        output.push(token);
      } else if (token === ',') output.push(',', nextLine());
      else output.push(token === ':' ? ': ' : token);
    }
    return output.join('');
  }

  function showCellValue(column, value, clipped) {
    if (cellDialog?.open) return;
    const dialog = node('dialog', null, 'sql-cell-dialog');
    const heading = node('h2', t('sqlCellDetails') + ' · ' + column);
    heading.id = 'sql-cell-dialog-title';
    dialog.setAttribute('aria-labelledby', heading.id);
    const close = action(t('sqlCellClose'), () => dialog.close());
    const formatted = clipped ? null : formatJson(value);
    const valueView = node('pre', null, 'sql-cell-full');
    valueView.tabIndex = 0;
    if (formatted === null) {
      valueView.textContent = value;
      valueView.setAttribute('aria-label', t('sqlCellDetails'));
    } else {
      valueView.append(node('code', formatted));
      valueView.setAttribute('aria-label', t('sqlCellJson'));
    }
    const content = [valueView];
    if (clipped) content.unshift(label('p', 'sqlCellTruncated', 'subtle'));
    const footer = node('div');
    footer.append(action(t(formatted === null ? 'sqlCellCopy' : 'sqlCellCopyRaw'), () => void copy(value)));
    bridge.layoutDialog(dialog, heading, close, content, footer);
    dialog.addEventListener('close', () => {
      if (cellDialog === dialog) cellDialog = null;
      dialog.remove();
    }, {once: true});
    cellDialog = dialog;
    document.body.append(dialog);
    bridge.showManagedDialog(dialog);
  }

  function grid(headers, rows, results) {
    const scroll = node('div', null, 'sql-grid-scroll');
    scroll.tabIndex = 0;
    const table = node('table', null, 'sql-result-grid');
    const head = table.createTHead().insertRow();
    for (const name of headers) {
      const cell = node('th', name);cell.scope = 'col';head.append(cell);
    }
    const detailColumns = new Set(results?.detailColumns || []);
    const redactedColumns = new Set(results?.redactedColumns || []);
    const clipped = new Set((results?.truncatedCells || []).map(cell => cell.row + ':' + cell.column));
    const body = table.createTBody();
    for (const [index, values] of rows.entries()) {
      const row = body.insertRow();
      for (const [column, value] of values.entries()) {
        const cell = row.insertCell();
        const content = redactedColumns.has(column) ? t('queryWorkspaceRedacted') : value == null ? 'NULL' : String(value);
        const truncated = clipped.has(index + ':' + column);
        if (!results || value == null || !(detailColumns.has(column) || truncated
            || content.length > 80 || /[\r\n]/.test(content) || /^[{\[]/.test(content.trimStart()))) {
          cell.textContent = content;
          continue;
        }
        const line = Array.from(content.replace(/\s+/g, ' '));
        const summary = line.slice(0, 64).join('') + (line.length > 64 ? '…' : '');
        const button = action('', () => showCellValue(headers[column], content, truncated));
        button.classList.add('sql-cell-value');
        button.append(node('span', summary || t('sqlCellEmpty'), 'sql-cell-preview'));
        button.setAttribute('aria-label', t('sqlCellDetails') + ' · ' + headers[column] + ' · ' + (index + 1));
        button.setAttribute('aria-haspopup', 'dialog');
        cell.append(button);
      }
    }
    scroll.append(table);
    return scroll;
  }

  function renderTreeProperties(branch, relation, scope, ticket) {
    branch.replaceChildren();
    const constraints = relation.constraintsAndIndexes || {};
    const primary = new Set((constraints.primaryKeys || []).map(key => key.column));
    const objectProperties = (labelKey, items, kind, title, activate) => {
      if (!items.length) return;
      const group = node('div', null, 'sql-tree-property-group');
      group.append(label('p', labelKey, 'sql-tree-group'));
      for (const item of items) {
        const button = action('', () => { if (current(ticket)) activate(item); });
        button.classList.add('sql-tree-item');
        button.dataset.sqlItem = item.name;
        button.title = t(title);
        const descriptor = item.nativeType ? ' · ' + item.nativeType : '';
        button.append(bridge.catalogObjectIcon(kind), node('span', item.name + descriptor));
        if (kind === 'COLUMN' && primary.has(item.name)) button.append(node('small', 'PK', 'sql-key-tag'));
        group.append(button);
      }
      branch.append(group);
    };
    objectProperties('sqlFields', relation.columns || [], 'COLUMN', 'sqlInsertColumn', column => {
      controls.input.setRangeText(quote(column.name), controls.input.selectionStart, controls.input.selectionEnd, 'end');
      controls.input.focus();
    });
    const show = key => {
      if (JSON.stringify(currentScope) === JSON.stringify(scope)) revealProperty(key);
      else void loadRelation(scope, ticket, undefined, key);
    };
    objectProperties('sqlIndexes', objectNames(constraints.indexes), 'INDEX', 'sqlIndexDetails', () => show('indexes'));
    for (const key of ['primaryKeys', 'foreignKeys', 'constraints'])
      objectProperties(metadataLabels[key], objectNames(constraints[key]), 'KEY', 'sqlConstraintDetails', () => show(key));
    if (!branch.childElementCount) branch.append(label('p', 'sqlEmptyRelation', 'subtle'));
  }

  function objectNames(items) {
    return [...new Set((items || []).map(item => item.name || item.column).filter(Boolean))]
      .map(name => ({name}));
  }

  function revealProperty(key) {
    const section = [...controls.relation.querySelectorAll('[data-sql-property]')]
      .find(item => item.dataset.sqlProperty === key);
    if (!section) return;
    section.open = true;
    section.scrollIntoView?.({block:'nearest'});
    section.firstElementChild.focus?.({preventScroll:true});
  }

  function metadataName(key) {
    return metadataLabels[key] ? t(metadataLabels[key]) :
      key.replace(/([a-z0-9])([A-Z])/g, '$1 $2').replace(/^./, value => value.toUpperCase());
  }

  function propertySection(key, title, content, open) {
    const section = node('details', null, 'sql-property');
    section.dataset.sqlProperty = key;
    section.open = open.includes(key);
    section.append(node('summary', title), content);
    return section;
  }

  function metadataCell(value) {
    if (value == null || value === '') return '—';
    if (typeof value === 'boolean') return t(value ? 'sqlYes' : 'sqlNo');
    return typeof value === 'object' ? JSON.stringify(value) : value;
  }

  function renderRelation(relation, open = ['columns','viewDefinition']) {
    $('sql-relation-panel').hidden = false;
    $('sql-copy-object').disabled = false;
    const path = [relation.catalog, relation.nativeSchema, relation.table].filter(Boolean).join('.');
    const type = String(relation.type || '').toUpperCase();
    const kind = type === 'MATERIALIZED VIEW' ? 'MATERIALIZED_VIEW' : type.includes('VIEW') ? 'VIEW' : 'TABLE';
    const title = node('div', null, 'sql-object-identity');
    title.append(bridge.catalogObjectIcon(kind === 'TABLE' ? 'TABLE' : 'VIEW'), node('h3', path), node('span', t('sqlObject_' + kind), 'badge'));
    controls.relation.replaceChildren(title);
    if (relation.comment) controls.relation.append(node('p', relation.comment, 'subtle sql-object-comment'));
    if (relation.unavailable?.length || relation.textTruncated) {
      const notice = node('div', null, 'sql-metadata-note subtle');
      if (relation.unavailable?.length) notice.append(node('p', t('sqlStructureUnavailable') + ' · ' +
        relation.unavailable.map(metadataName).join(' · ')));
      if (relation.textTruncated) notice.append(label('p', 'sqlStructureTruncated'));
      controls.relation.append(notice);
    }
    if (relation.columns?.length) {
      const fields = [['sqlPosition','position'],['sqlName','name'],['sqlType','nativeType'],['sqlNullable','nullable'],
        ['sqlDefault','defaultExpression'],['sqlGenerated','generatedExpression'],
        ['sqlAttributes','attributes'],['sqlComment','comment']]
        .filter(([, property]) => relation.columns.some(column => column[property] != null && column[property] !== ''));
      controls.relation.append(propertySection('columns', t('sqlFields') + ' · ' + relation.columns.length,
        grid(fields.map(([key]) => t(key)), relation.columns.map(column =>
          fields.map(([, property]) => metadataCell(column[property])))), open));
    } else controls.relation.append(label('p', 'sqlEmptyRelation', 'subtle'));
    const properties = Object.entries(relation.constraintsAndIndexes || {});
    for (const [key, values] of properties) {
      if (!Array.isArray(values) || !values.length) continue;
      const rows = values.map(value => value && typeof value === 'object' ? value : {name:value});
      const fields = [...new Set(rows.flatMap(value => Object.keys(value)))];
      controls.relation.append(propertySection(key, metadataName(key) + ' · ' + rows.length,
        grid(fields.map(metadataName), rows.map(value => fields.map(field => metadataCell(value[field])))), open));
    }
    if (relation.viewDefinition) {
      const body = node('div');
      body.append(action(t('sqlCopyView'), () => void copy(relation.viewDefinition)), node('pre', relation.viewDefinition));
      controls.relation.append(propertySection('viewDefinition', t('sqlViewDefinition'), body, open));
    }
    const extras = Object.entries(relation.nativeAttributes || {});
    if (extras.length) controls.relation.append(propertySection('attributes', t('sqlNativeAttributes'),
      grid([t('sqlName'),t('sqlAttributes')], extras.map(([key,value]) => [metadataName(key),metadataCell(value)])), open));
  }

  function filterTree() {
    const filter = controls.filter.value.trim().toLowerCase();
    controls.tree.querySelector('.sql-no-matches')?.remove();
    if (!filter) {
      for (const item of controls.tree.querySelectorAll('[data-sql-name], [data-sql-item]')) item.hidden = false;
      return;
    }
    const matching = element => String(element.dataset.sqlName || element.dataset.sqlItem || '').toLowerCase().includes(filter);
    for (const item of controls.tree.querySelectorAll('[data-sql-item]'))
      item.hidden = !matching(item) && !matching(item.closest('[data-sql-name]'));
    const branches = [...controls.tree.querySelectorAll('.sql-tree-branch')].reverse();
    for (const branch of branches) branch.hidden = !matching(branch)
      && ![...branch.querySelectorAll('[data-sql-name], [data-sql-item]')].some(child => !child.hidden)
      && branch.firstElementChild.nextElementSibling.childElementCount > 0;
    if (branches.length && branches.every(branch => branch.hidden))
      controls.tree.append(label('p', 'sqlNoMatches', 'subtle sql-no-matches'));
  }

  function quote(identifier) {
    const open=editorOptions().identifierQuote;
    const close=open==='['?']':open;
    if (restricted() && simpleIdentifier.test(identifier)) return identifier;
    return open+identifier.replaceAll(close,close+close)+close;
  }

  function qualifiedObject() {
    const useCatalog = usesBacktickIdentifiers(selected.product) || Boolean(catalogSnapshot(selected.product));
    const names = [currentScope.schema || (useCatalog
      ? currentScope.catalog : null), currentScope.table];
    return names.filter(Boolean).map(quote).join('.');
  }

  function queryFields() {
    if (!currentScope || currentRelation?.type !== 'TABLE'
        || ![currentScope.schema, currentScope.table].every(name => simpleIdentifier.test(name))) return [];
    return currentRelation.columns.filter(column => column.queryable !== false && simpleIdentifier.test(column.name))
      .slice(0, 12).map(column => column.name);
  }

  function generate() {
    if (!currentScope || !selected || running) return;
    controls.database.value = currentScope.catalog;
    bindDraft();
    const columns = restricted() ? queryFields().join(', ') : '*';
    if (!columns) return;
    controls.input.value = 'SELECT ' + columns + ' FROM ' + qualifiedObject();
    $('sql-parameters').value = '';
    $('sql-parameters-field').hidden = true;
    renderHighlight();
    controls.input.focus();
  }

  async function copy(value) {
    try {
      await navigator.clipboard.writeText(value);
      bridge.notify(t('sqlCopied'));
    } catch {
      bridge.notify(t('sqlCopyFailed'));
    }
  }

  function showChangeReceipt(receipt, connection) {
    const status = $('sql-change-status');
    status.replaceChildren();
    if (!receipt) return;
    const state = t(receipt.direct ? 'writingState_' + receipt.state : 'writingSubmitted');
    status.append(node('span', state + ' · ' + receipt.id));
    if (receipt.direct && receipt.affectedRows != null) {
      status.append(node('p', t('sqlAffected') + ' · ' + receipt.affectedRows));
    }
    if (receipt.direct && ['ROLLED_BACK', 'OUTCOME_UNKNOWN'].includes(receipt.state)) {
      const error = node('div', '', 'workspace-change-error');
      error.append(node('p', bridge.explain(receipt.code)));
      window.RivomeshWorkspaceWrites.renderSqlFailure(error, receipt.failure);
      status.append(error);
    }
    const view = label('button', receipt.direct ? 'writingViewResult' : 'writingViewRequest', 'quiet');
    view.type = 'button';
    view.setAttribute('aria-haspopup', 'dialog');
    view.onclick = () => window.RivomeshWorkspaceWrites.openIntent(connection, receipt.id);
    status.append(view);
  }

  async function execute(currentOnly=false) {
    if (!visible || running || !selected || controls.execute.disabled) return;
    const selection=controls.input.value.slice(controls.input.selectionStart,controls.input.selectionEnd);
    const inSql=!products.get(selected.product)?.nativeData;
    const source=selection||(currentOnly&&inSql
      ?sqlEditor.currentStatement(controls.input.value,controls.input.selectionStart,editorOptions())
      :controls.input.value);
    const sql=source.trim();
    if(!sql){
      if(currentOnly&&controls.input.value.trim())controls.error.textContent=t('sqlSelectStatement');
      controls.input.focus();return;
    }
    if(inSql&&sqlEditor.hasClientCommands(sql,editorOptions())){
      controls.error.textContent=t('sqlClientCommand');
      controls.input.focus();return;
    }
    const ticket = generation;
    const tokens = inSql ? sqlEditor.lex(sql, editorOptions()).tokens.filter(token => !['space', 'comment'].includes(token.kind)) : [];
    const command = tokens[0]?.value.toUpperCase();
    const needsNativeSql = !restricted() && (
      Boolean(nativeDefaultDatabase && controls.database.value && controls.database.value !== nativeDefaultDatabase)
      || tokens.some((token, index) => token.value === ';' && index < tokens.length - 1 || token.value.toUpperCase() === 'RETURNING'));
    if (!needsNativeSql && ['INSERT','UPDATE','DELETE'].includes(command) && mayWrite(selected)) {
      if (selected.write.problem) controls.error.textContent = bridge.explain(selected.write.problem);
      else {
        running = true;
        controls.error.textContent = '';
        showChangeReceipt();
        renderControls();
        const connection = selected.write;
        try {
          const receipt = await window.RivomeshWorkspaceWrites.reviewSql(connection, source, controls.database.value,
            can('ACCOUNT_ADMIN') ? workspaceRole() : null);
          if (receipt && visible && ticket === generation) showChangeReceipt(receipt, connection);
        } catch (error) {
          if (visible && ticket === generation) controls.error.textContent = error.message;
        } finally {
          running = false;
          if (visible) renderControls();
        }
      }
      return;
    }
    if (!selected.query || restricted() && !(restrictedFile() ? fileCatalogReady : queryProfile)) {
      controls.error.textContent = t('writingQueryUnavailable');
      return;
    }
    showChangeReceipt();
    const payload = {revision: selected.revision, role: workspaceRole(), sql, limit: 200};
    if (controls.database.value) payload.database = controls.database.value;
    const readOnly = restricted();
    let body;
    const filePreview = restrictedFile();
    if (filePreview) {
      const executor = filePreviewRouting ? controls.fileExecutor.value || undefined : undefined;
      body = JSON.stringify({revision: selected.revision, sql, executor});
    } else if (readOnly) {
      const parameters = $('sql-parameters').value.trim() || '[]';
      try {
        if (!Array.isArray(JSON.parse(parameters))) throw new Error();
      } catch {
        controls.error.textContent = t('CONNECTION_QUERY_INVALID');
        return;
      }
      const hex = bridge.requestId().slice(3);
      const queryId = hex.replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/, '$1-$2-$3-$4-$5');
      const selection = readDatabase(controls.database.value);
      execution = {id: queryId, ...selection, route: route('query/cancel'), revision: selected.revision, cancelling: false};
      const query = JSON.stringify({expectedRevision: selected.revision, ...selection, queryId, sql, limit: queryProfile.maxRows ?? 32});
      body = query.slice(0, -1) + ',"parameters":' + parameters + '}';
    } else if(products.get(selected.product)?.nativeSqlCancel){
      payload.executionId=bridge.requestId();
      execution={id:payload.executionId,route:route('sql')+'/cancel',cancelling:false};
    }
    const activeExecution=execution;
    running = true;
    clearResult(true);
    $('sql-results-panel').hidden = false;
    renderControls();
    setLabel($('sql-elapsed'), 'sqlResultWaiting');
    try {
      const started = performance.now();
      const result = await api(route(filePreview ? 'file-preview' : readOnly ? 'query' : 'sql'), {method: 'POST', headers: {
        'Content-Type': 'application/json', 'X-Request-ID': bridge.requestId()
      }, body: body ?? JSON.stringify(payload)});
      if (!visible || ticket !== generation) return;
      const output = filePreview ? {elapsedMillis: Math.round(performance.now() - started), results: [result]} : readOnly ? {elapsedMillis: Math.round(performance.now() - started),
        results: [{...result, columns: result.columns.map(column => column.name),
          redactedColumns: result.columns.flatMap((column, index) => column.redacted ? [index] : [])}]} : result;
      $('sql-elapsed').textContent = window.RivomeshConnectionMetrics?.formatQuantity(output.elapsedMillis, 'milliseconds')
        ?? output.elapsedMillis + ' ms';
      const scope = [selected.name, selected.username, payload.database,
        filePreview && filePreviewRouting ? (result.executorNodeId || controls.fileExecutor.value) : ''].filter(Boolean).join(' · ');
      controls.results.append(node('p', t('sqlResultsScope') + ' · ' + scope, 'subtle sql-result-scope'));
      if (output.automaticLimit != null)
        controls.results.append(node('p', t('sqlAutomaticLimit') + ' · ' + output.automaticLimit, 'subtle'));
      if (!output.results.length) controls.results.append(label('p', 'sqlNoResults', 'subtle'));
      if (output.editActions?.length && output.editActions.every(item => item.denial)) {
        const reasons = new Set(output.editActions.map(item => item.denial));
        const message = output.results.some(r=>r.references)?null:reasons.has('RESOURCE') || reasons.has('IDENTITY') ? 'sqlResultNoGrant'
          : reasons.has('OBJECT') ? 'sqlResultNoKey' : 'sqlResultUnavailable';
        if(message)controls.results.append(label('p', message, 'subtle'));
      }
      const renders = [];
      for (const result of output.results) {
        if (result.affectedRows != null) controls.results.append(node('p', t('sqlAffected') + ' · ' + result.affectedRows));
        else {
          renders.push(mountView(result));
          if(output.results.length===1 && !output.moreResults && !filePreview)comparison(result);
          if(result.columns.length)controls.results.append(action(t('sqlExportCsv'),()=>exportCsv(result.columns,result.rows)));
        }
        if (result.truncated) controls.results.append(label('p', 'sqlTruncated', 'subtle'));
      }
      if (output.moreResults) controls.results.append(label('p', 'sqlTruncated', 'subtle'));
      await Promise.all(renders);
    } catch (error) {
      if (!visible || ticket !== generation) return;
      $('sql-elapsed').textContent = '';
      $('sql-results-panel').hidden = true;
      controls.error.textContent = [error.message, error.detail].filter(Boolean).join(' ');
    } finally {
      if(execution!==activeExecution)return;
      delete $('sql-elapsed').dataset.sqlI18n;
      running = false;
      execution=null;
      if (visible) {
        renderControls();
        if(ticket===generation&&$('sql-history').open)void refreshExecutionHistory();
        else if(ticket===generation)historyEntries=null;
      }
    }
  }

  function setVisible(value) {
    if (visible === value) return;
    visible = value;
    if (value) void refreshDirectory();
    else {
      ++generation;
      ++catalogGeneration;
      directoryLoading = false;
      catalogLoading = false;
      clearRelation();
      clearResult();
      renderExecutionHistory();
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
    requests.abort();
    requests=new AbortController();
    execution = null;
    running = false;
    clearRelation();
    clearResult();
    renderExecutionHistory();
    directory.clear();
    products.clear();
    selected = null;
    targetId = '';
    databasePin = '';
    refreshDraft = null;
    favorites.length=0;
    drafts.clear();
    draftKey=null;
    controls.input.value = '';
    showChangeReceipt();
    $('sql-parameters').value = '';
    queryProfile = null;
    readCatalogs.clear();
    columnHints.clear();
    restrictedDefault = null;
    completion.hide();
    $('sql-format').hidden=true;
    renderFavorites();
    renderHighlight();
    controls.tree.replaceChildren();
    controls.connection.replaceChildren();
    controls.database.replaceChildren();
    controls.filter.value = '';
    showUnavailable();
    $('sql-manage-connections').hidden = true;
  }

  function currentDraft() {
    return visible && selected && controls.input.value
      ? {connection: selected.id, revision: selected.revision, sql: controls.input.value,
        database:controls.database.value,executor:controls.fileExecutor.value,
        start: controls.input.selectionStart, end: controls.input.selectionEnd} : null;
  }

  function restoreDraft(draft) {
    if (!draft) return;
    targetId = draft.connection;
    refreshDraft = draft;
  }

  $('sql-workspace-changes').onclick = () => {
    const entries = [...directory.values()].flatMap(entry => entry.write ? [entry.write] : []);
    window.RivomeshWorkspaceWrites?.open(entries);
  };
  controls.connection.onchange = changeConnection;
  controls.fileExecutor.onchange = refreshCatalog;
  controls.database.onchange = changeDatabase;
  controls.filter.oninput = filterTree;
  $('sql-reload').onclick = () => { if (!running) void refreshDirectory(); };
  $('sql-manage-connections').onclick = () => {
    $('connections-nav').click();
    $('connection-create').focus();
  };
  $('sql-generate').onclick = generate;
  $('sql-copy-object').onclick = () => { if (currentScope && selected) void copy(qualifiedObject()); };
  $('sql-workspace-form').onsubmit = event => { event.preventDefault(); void execute(); };
  $('sql-history').ontoggle=()=>{
    if($('sql-history').open&&historyEntries===null&&!historyLoading)void refreshExecutionHistory();
  };
  $('sql-history-refresh').onclick=()=>void refreshExecutionHistory();
  $('sql-cancel').onclick=async()=>{
    const attempt=execution;
    if(!attempt||attempt.cancelling)return;
    attempt.cancelling=true;
    renderControls();
    try{
      const result=await api(attempt.route,{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
        body:JSON.stringify(attempt.revision ? {expectedRevision: attempt.revision, database: attempt.database, queryId: attempt.id} : {executionId:attempt.id})});
      if(execution===attempt)setLabel($('sql-elapsed'),(result.requested??result.cancelled)?'sqlCancelRequested':'sqlCancelNotRunning');
    }catch(error){if(execution===attempt)controls.error.textContent=error.message;}
    finally{if(execution===attempt){attempt.cancelling=false;renderControls();}}
  };
  $('sql-execute-current').onclick=()=>void execute(true);
  const completion=sqlEditor.attachCompletion(controls.input,$('sql-completions'),{
    enabled:()=>visible&&Boolean(selected)&&!controls.execute.disabled&&!$('sql-format').hidden,
    options:editorOptions,choices:completionChoices
  });
  $('sql-format').onclick=()=>{
    if(!sqlEditor.formatInput(controls.input,editorOptions())){
      controls.error.textContent=t('sqlFormatUnavailable');
      return;
    }
    controls.error.textContent='';
    completion.hide();
    renderHighlight();
    controls.input.focus();
  };
  controls.input.addEventListener('input', () => {
    renderFavorites();
    $('sql-parameters-field').hidden = !restricted() || !controls.input.value.includes('?') && !$('sql-parameters').value;
    renderHighlight();
  });
  controls.input.addEventListener('scroll',syncHighlightScroll);
  controls.input.addEventListener('keydown',event=>{
    if(event.key==='Enter'&&(event.ctrlKey||event.metaKey)){
      event.preventDefault();void execute(true);
    }
  });

  function render() {
    translateLabels();
    controls.filter.placeholder = t('sqlFilterHint');
    if(currentRelation) renderRelation(currentRelation, [...controls.relation.querySelectorAll('[data-sql-property][open]')]
      .map(section => section.dataset.sqlProperty));
    const connectionPlaceholder = controls.connection.querySelector('option[value=""]');
    const databasePlaceholder = controls.database.querySelector('option[value=""]');
    const executorPlaceholder = controls.fileExecutor.querySelector('option[value=""]');
    if (connectionPlaceholder) connectionPlaceholder.textContent = t('sqlSelect');
    if (databasePlaceholder) databasePlaceholder.textContent = t('sqlDefaultDatabase');
    if (executorPlaceholder) executorPlaceholder.textContent = t(executorPlaceholder.dataset.sqlAutomatic === 'true'
      ? 'sqlAutomaticFileExecutor' : 'sqlSelectFileExecutor');
    if (controls.status.dataset.sqlI18n) controls.status.textContent = t(controls.status.dataset.sqlI18n);
    renderControls();
  }

  return {open,clear,setVisible,render,currentDraft,restoreDraft,
    context:()=>[selected?.name,controls.database.value],
    busy:()=>running,
    dirty:()=>Boolean(favorites.length || drafts.size || controls.input.value || $('sql-parameters').value),
    blur:()=>{completion.hide();cellDialog?.close();}
  };
  }

  create(panel);
  add.onclick=()=>{create(template.cloneNode(true));active.pick.focus();};
  window.RivomeshSqlWorkspace={
    open:entry=>active.open(entry),
    currentDraft:()=>active.currentDraft(),
    restoreDraft:draft=>active.restoreDraft(draft),
    hasDrafts:()=>tabs.some(tab=>tab.dirty()),
    render(){active.render();refreshBar();},
    setVisible(value){
      if (showing===value)return;
      showing=value;
      if(value)active.setVisible(true);
      else for(const tab of tabs)tab.setVisible(false);
    },
    clear(){
      showing=false;
      prompt?.close();
      prompt=null;
      for(const tab of tabs)tab.clear();
      const first=tabs[0];
      activate(first);
      for(const tab of tabs.splice(1))tab.pick.parentElement.remove();
      refreshBar();
    }
  };
})();
