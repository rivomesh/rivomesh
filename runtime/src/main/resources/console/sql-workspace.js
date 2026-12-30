(() => {
  'use strict';
  const bridge = window.RivomeshConfiguration;
  if (!bridge) return;
  const {can, t} = bridge;

  // Only adapter-projected text reaches the DOM. No raw HTML or executable templates.
  function renderSamples(target,shape,batch) {
    if(!['SERIES','PAGE','RECORD','POINT','EVENTS'].includes(shape)||batch.items.length>1800)
      throw new Error('OBSERVATION_VIEW');
    const table=document.createElement('table');
    table.dataset.observation=shape;
    const seen=new Set();
    for(const sample of batch.items){
      if(seen.has(sample.id))continue;
      seen.add(sample.id);
      if(Object.keys(sample.labels??{}).length>16)throw new Error('OBSERVATION_LABELS');
      const row=table.insertRow();
      const details=Object.entries(sample.labels??{}).map(([k,v])=>k+'='+v).join(' · ');
      const values=[sample.series,sample.value,sample.unit,sample.quality,sample.source,
        new Date(sample.time).toLocaleString(),details];
      for(const value of values)row.insertCell().textContent=value??'—';
    }
    target.replaceChildren(table);
    if(batch.gap||batch.dropped){
      const gap=document.createElement('p');
      gap.textContent=t('observeGap')+' · '+(batch.dropped??0);
      target.append(gap);
    }
  }
  window.RivomeshObservationView=Object.freeze({render:renderSamples});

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
    return bridge.resourceApi(path, {...options,signal:options.signal?AbortSignal.any([requests.signal,options.signal]):requests.signal});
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
    sqlGridUnsupported:'此连接器暂不支持直接编辑查询结果。',
    sqlGridPartial:'结果存在截断或脱敏，无法编辑。请缩小查询范围后重试。',
    sqlGridDatabase:'请先选择数据库，再重新执行单表查询。',
    sqlGridColumn:'结果包含编辑器暂不支持的字段类型，仅可查看。',
    sqlGridStructure:'此表未通过编辑检查，请核对索引、约束、默认值及分布方式。',
    sqlGridReadDraft:'可查看和编辑草稿',sqlGridSubmit:'提交审批',sqlGridDirect:'直接执行',
    sqlGridPreviewOnly:'仅可预览，请核对当前库的写入授权和节点版本。',
    sqlGridSyncRisk:'若此表正在同步，源端写入可能传播至目标，目标端修改可能被覆盖。修改同步管理表可能影响断点。',
    sqlGridSyncActive:'此连接正在用于同步，请核对表路由',
    sqlGridRecheck:'保存前将重新校验变更权限。',
    sqlPageProjection:'仅展示可查询且名称受支持的字段，最多显示以下列数',
    sqlBrowseTable:'浏览表数据',sqlBeyondPage:'本次查询已达到行数上限，请使用筛选条件缩小范围。',
    CONNECTION_QUERY_PAGE_EXPIRED:'本次浏览已失效，请重新浏览表数据。',
    sqlProfile:'已加载结果统计',sqlProfileColumn:'统计列',sqlDistinct:'不同值（按显示文本）',sqlBlank:'空字符串',
    sqlLongest:'最长字符数',sqlExcluded:'已排除截断值',sqlSnapshot:'统计基于查询返回的数据，不含未保存的修改。',
    sqlPageBack:'上一页',sqlPageNext:'下一页',sqlPageLoaded:'已加载行',sqlPageClipped:'部分字段内容被截断，仅可查看。',
    sqlGridOrigin:'数据库驱动未能确认结果来自哪张表，当前结果仅可查看。',
    sqlGridProjection:'结果列与原表字段无法一一对应，请检查别名、重复列和表达式。',
    sqlGridIncomplete:'结果未包含原表的全部字段，请检查查询投影和可读取的字段范围。',
    sqlGridShape:'编辑器无法识别这条查询，请使用带有架构名和表名的单表查询。',
    sqlResultNoKey: '无法验证结果行的来源或唯一标识，仅可查看。', sqlResultNoGrant: '当前权限仅允许查看结果。',
    sqlFavorite:'收藏查询', sqlFavorites:'本标签收藏', sqlFavoriteHelp:'本标签内最多收藏 10 条语句，不保存参数。清空编辑器后可载入，关闭标签后清除。', sqlForgetQuery:'移除',
    sqlPinRows:'固定本次结果', sqlForgetRows:'清除对比基准', sqlCompareRows:'按行号对比',
    sqlCompareHint:'仅对比当前标签中相同列的结果，按返回顺序匹配。最多展示前 100 处差异。', sqlBefore:'上次值', sqlAfter:'本次值', sqlNoDiff:'结果相同', sqlMissing:'缺失', sqlPosition:'行 / 列',
    sqlGraphView:'关系视图',sqlGraphFocus:'中心节点',sqlGraphRelation:'关系类型',sqlGraphAll:'全部关系',sqlGraphTarget:'路径终点',sqlGraphNearby:'一跳邻居',sqlGraphMissing:'当前结果及筛选范围内没有到达该终点的有向路径。',sqlGraphPath:'最短有向路径 · 跳数',sqlGraphScope:'仅使用本次查询结果。选择终点查看有向路径，点击节点切换中心。',
    sqlTreeView:'树形视图', sqlTableView:'表格视图', sqlDraftPreview:'编辑数据', sqlDraftAdd:'新增行', sqlDraftDelete:'选择行删除', sqlResultUnavailable: '此结果不支持编辑。', sqlRetryView: '重新加载视图', sqlViewFallback: '此视图不可用，已切换为表格。',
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
    sqlGridUnsupported:'This connector does not support editing query results.',
    sqlGridPartial:'Truncated or masked results cannot be edited. Narrow your query and retry.',
    sqlGridDatabase:'Select a database and run the single-table query again.',
    sqlGridColumn:'The result contains a column type the editor does not support.',
    sqlGridStructure:'Table checks failed. Check indexes, constraints, defaults and distribution.',
    sqlGridReadDraft:'View and edit drafts',sqlGridSubmit:'Submit for approval',sqlGridDirect:'Execute directly',
    sqlGridPreviewOnly:'Preview only. Check database grants and node versions.',
    sqlGridSyncRisk:'Source writes may propagate and destination edits may be overwritten. Editing synchronization metadata can affect checkpoints.',
    sqlGridSyncActive:'Active tasks on this connection. Check table routing',
    sqlGridRecheck:'Permissions are checked again before saving.',
    sqlPageProjection:'Only readable columns with supported names are shown. Column limit',
    sqlBrowseTable:'Browse table',sqlBeyondPage:'Query row limit reached. Narrow the selection with filters.',
    CONNECTION_QUERY_PAGE_EXPIRED:'This snapshot expired. Browse the table again.',
    sqlProfile:'Loaded result statistics',sqlProfileColumn:'Column to profile',sqlDistinct:'Distinct displayed values',sqlBlank:'Empty strings',
    sqlLongest:'Longest value (characters)',sqlExcluded:'Clipped values excluded',sqlSnapshot:'Based on the query response, excluding unsaved changes.',
    sqlPageBack:'Previous page',sqlPageNext:'Next page',sqlPageLoaded:'Loaded rows',sqlPageClipped:'Some fields were clipped. This result is read-only.',
    sqlGridOrigin:'The driver could not verify the source table. This result is read-only.',
    sqlGridProjection:'Result columns do not match the source. Check aliases, duplicate columns and expressions.',
    sqlGridIncomplete:'Some source fields are missing. Check the projection and readable field scope.',
    sqlGridShape:'The editor could not identify this query. Use a schema-qualified single-table query.',
    sqlResultNoKey: 'Row origin or identity could not be verified. This result is read-only.',
    sqlResultNoGrant: 'Your permissions only allow viewing this result.',
    sqlFavorite:'Save query', sqlFavorites:'Tab favorites', sqlFavoriteHelp:'Up to 10 queries in this tab. Parameters are excluded. Clear the editor to load a query. Closing this tab removes favorites.', sqlForgetQuery:'Remove',
    sqlPinRows:'Pin result', sqlForgetRows:'Clear baseline', sqlCompareRows:'Compare by row number',
    sqlCompareHint:'Compare results with identical columns in this tab by returned order. Showing up to 100 differences.', sqlBefore:'Previous value', sqlAfter:'Current value', sqlNoDiff:'Identical results', sqlMissing:'Missing', sqlPosition:'Row / column',
    sqlGraphView:'Relationships',sqlGraphFocus:'Focus node',sqlGraphRelation:'Relationship type',sqlGraphAll:'All relationships',sqlGraphTarget:'Path destination',sqlGraphNearby:'Immediate neighbors',sqlGraphMissing:'No directed path in the filtered result.',sqlGraphPath:'Shortest directed path · hops',sqlGraphScope:'Only this result is searched. Select a destination for a directed path or a node to change focus.',
    sqlTreeView:'Tree view', sqlTableView:'Table view', sqlDraftPreview:'Edit data', sqlDraftAdd:'Add row', sqlDraftDelete:'Select rows to delete', sqlResultUnavailable: 'Editing is unavailable for this result.', sqlRetryView: 'Retry view', sqlViewFallback: 'View unavailable. Showing a table.',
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
    sqlProjection:'勾选字段生成查询', sqlCopyProjection:'复制查询', sqlCopyCount:'复制行数查询', sqlCopyView:'复制视图 SQL', sqlStructureUnavailable:'当前连接未返回', sqlStructureTruncated:'部分元数据文本已截断。',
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
    sqlProjection:'Select columns to build a query', sqlCopyProjection:'Copy query', sqlCopyCount:'Copy row count query', sqlCopyView:'Copy view SQL', sqlStructureUnavailable:'Metadata not returned', sqlStructureTruncated:'Some metadata text was truncated.',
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
  const mayWrite = entry => !entry?.write?.gridOnly && (maySubmit(entry) || mayExecuteDirect(entry));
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
  const selectedProduct = () => selected?.nativeRead ?? products.get(selected?.product);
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
    const key = selected ? JSON.stringify([selected.id,selected.revision,workspaceRole(),selected.nativeRead?.version,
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
    streamSelector:'字段名、发布主题或分区',partitionHint:'仅向已有主题的指定分区追加一条 UTF-8 消息，最多 6000 字节。非分区主题填 0。执行前复核末尾位点，并发发布可能改变最终位点。',publishTopic:'主题',publishPartition:'分区编号',streamSubject:'发布主题',subjectHint:'请输入流已明确绑定的主题，不支持通配符。正文最多 6000 字节，审批人可见。流尾变化后需重新预览。',
    offsetTitle:'调整消费组位点',offsetGroup:'消费组',offsetBefore:'当前已提交位点',offsetAfter:'新位点',offsetCheck:'预览位点变更',
    offsetHint:'先停止该消费组，并核对分区的已提交位点。新位点是恢复消费时读取的下一条位置。',offsetInvalid:'请检查消费组是否已停止、分区和旧位点是否正确，以及新位点是否在保留范围内。',
    offsetReplay:'向后回退可能导致重复消费。',offsetSkip:'向前移动会跳过中间的消息。',
    streamPublish:'发布消息',streamKey:'流名称',streamField:'字段名',streamBody:'消息正文',streamCheck:'预览发布',
    streamHint:'仅向已有流追加一个 UTF-8 字段（正文最多 6000 字节）。提交后审批人可查看正文。流尾变化需重新预览。',streamInvalid:'请检查流名称、字段名或主题和正文长度，并确认流存在且连接账号有权限。',
    scalarInbox:'变更申请与审批',scalarGuide:'展开核对变更后可勾选同一阶段的申请。审批通过后，由申请人在到期前执行。',scalarChoose:'选中此变更',scalarMine:'我的申请',scalarReview:'待我审批',
    scalarNext:'下一页',
    scalarRefresh:'刷新变更',
    scalarEmpty:'暂无有效变更',
    scalarApprove:'通过申请',
    scalarReject:'拒绝申请',
    scalarExecute:'执行已批准变更',
    scalarCancel:'撤销申请',
    scalarConfirm:'确认',
    scalarBack:'返回',
    scalarExpiry:'有效期至',
    scalarUncertain:'操作结果未确认，请刷新变更并核对审计记录，勿重复提交。',
    scalarStatePROPOSED:'等待审批',
    scalarStateAPPROVED:'已批准，等待申请人执行',
    scalarStateREJECTED:'已拒绝或原值已变化',
    scalarStateCANCELLED:'已撤销',
    scalarStateAPPLIED:'已写入',
    scalarStateUNKNOWN:'结果未知，请核对原值及审计记录',
    scalarStateIN_FLIGHT:'执行中',
    directoryPath:'租户、命名空间或完整主题名',directoryOpen:'打开路径',directoryRoot:'全部租户',
    messageDirectoryTitle:'消息目录',
    messageFilter:'筛选租户、命名空间或主题',
    kvRole:'当前账号需要该连接的变更申请或直接执行权限。',kvOtherDb:'其他逻辑库仅支持读取，请切回默认库。',kvAccess:'管理连接',kvDb:'逻辑库',kvDbError:'无法列出逻辑库，请检查 INFO 权限。',kvKeys:'键',kvExpiring:'有过期时间',kvAvg:'平均剩余 TTL',kvOps:'每秒操作',kvHits:'命中',kvMisses:'未命中',kvExpired:'累计过期',kvEvicted:'累计驱逐',kvBlocked:'阻塞客户端',kvPeak:'内存峰值',kvRss:'常驻内存',kvMax:'内存上限',kvIn:'累计入站',kvOut:'累计出站',kvCommands:'累计命令',kvUnlimited:'无限制',kvModify:'修改键',
    kvSeek:'查找后续 10 页',kvSearching:'正在查找',kvSearchEnd:'已到末页，未找到匹配项',kvSeekMore:'未匹配，可继续向后查找',kvWrongKind:'键类型与命令不符',kvLive:'每 5 秒刷新',kvPause:'暂停刷新',kvCloseMetrics:'关闭指标',kvMemberHelp:'支持单成员 HSETNX key field value、HDEL key field、SADD/SREM/RPUSH key value、ZADD key NX score member、ZREM key member。',
    keyDirectory:'键目录',kvLocal:'即时筛选已加载的键',kvRemote:'在 Redis 中按模式扫描，例如 user:*',kvSetHelp:'用法 SET key value、EXPIRE key 秒数（1–999999999）、PERSIST key、RENAME key 新键名、DEL key。仅支持单个无空格键名和值，复杂内容请使用键详情。',kvSetType:'仅支持新建或修改字符串，不能覆盖其他类型。',kvDraft:'已生成变更草稿，请核对后预览。已有键保留原过期时间。',kvBusy:'请先关闭已打开的变更草稿。',

    searchDslError:'仅支持单条 GET 或 POST /索引/_search，可用 match_all、term、range、bool.filter 和单字段排序。',searchHealth:'集群健康',searchStats:'统计',searchChange:'新增、替换或删除文档',searchKey:'具体索引名/文档 ID，例如 orders/123',searchLoad:'读取原文档',searchAction:'操作',searchCreate:'新增',searchReplace:'完整替换',searchDelete:'删除',searchInvalid:'请检查索引、ID、原文档与 JSON。写入需要 Elasticsearch 7.x 或 8.x 的文档版本支持和写权限。',searchGuide:'仅限 Elasticsearch 7.x 或 8.x 的具体索引。替换或删除前先读取原文档。预览后按权限申请或执行。',searchIndexes:'索引与别名',searchHint:'筛选已加载的索引或别名',searchHelp:'点击索引浏览文档，或执行 JSON 查询。',searchMapping:'字段映射',searchResolve:'解析别名',searchEmpty:'未找到可见的索引或别名。',searchError:'无法加载索引，请检查 REST 版本、账号权限和连接状态。',searchPartial:'仅显示首批索引，可在查询框中指定索引名。',
    docChange:'新增、修改或删除文档',docResource:'集合名 / 文档 ID，例如 orders/123',
    docChangeGuide:'支持 Int32 或 ObjectId 主键。使用规范扩展 JSON，version 为 Int64，新建从 1 开始，修改时加 1。删除前请核对完整原文档。',
    docChangeInvalid:'请检查集合与主键、原文档、版本号及权限。仅可编辑完整的版本化文档。',docLoadOriginal:'读取原文档',docTemplate:'填入新文档模板',
    docCollections:'文档集合',docLoad:'加载集合',docFilter:'筛选已加载集合',docHelp:'加载并展开集合，按字段筛选。结果使用扩展 JSON 保留 BSON 类型。',
    docColumn:'等值筛选字段（可选）',docType:'值类型',doc_string:'文本',doc_integer:'整数',doc_true:'真',doc_false:'假',doc_null:'空值',
    docEquals:'匹配值',docProjection:'返回字段（逗号分隔，默认全部）',docFind:'查询文档',docIndexes:'查看索引',docGroupField:'分组字段',docGroup:'统计前 500 条匹配文档',docEmpty:'暂无可见集合',
    docInvalidField:'请检查字段名及重复项。投影和分组仅支持顶层字段。',docInvalidNumber:'该整数无法精确输入，请改用原生查询。',
    keyScopeError:'请使用逻辑库选择器切库，查询中不能指定其他库。',keyMetrics:'实例指标',keyDatabases:'列出逻辑库',keyDatabaseScope:'仅列出 DB 0 和有键的逻辑库，切库后仅可读取',keyDbZero:'集群模式或无法确认单机模式，仅使用连接默认库',
    keyMemory:'已用内存',keyClients:'连接数',keyHitRate:'累计命中率',keyNode:'当前 Redis 节点',keyUnknown:'暂无数据',
    kvManage:'键管理',kvCREATE:'新增键',kvDELETE:'删除键',kvRENAME:'重命名',kvEXPIRE:'设置过期时间（秒）',kvPERSIST:'移除过期时间',kvADD:'添加成员',kvREMOVE:'移除成员',kvField:'字段或成员',kvValue:'值、分数、新键名或秒数',kvScope:'扫描范围',kvDrift:'拓扑变化，请重新扫描',kvPartial:'仅当前节点，结果可能不完整',
    keyPick:'从结果载入成员', keyPersistent:'永久', keyMissing:'键不存在', keyFilter:'筛选已加载键名', keyPattern:'扫描模式，例如 user:*', keyGroup:'按冒号分组', keyLoaded:'已加载键数', keyLimit:'已达显示上限，请缩小扫描范围', keyUnsafe:'键名超过 512 字符、含控制字符或无法无损解码，仅可查看',
    kvfield:'字段',kvvalue:'值',kvmember:'成员',kvindex:'序号',kvscore:'分数',kvSearch:'筛选当前页',kvReadOnly:'只读',kvRescan:'重新扫描',kvPattern:'匹配模式',
    kvSlow:'慢查询',kvSlowHelp:'当前节点最近 20 条，不包含命令参数',kvTime:'时间',kvCommand:'命令',kvDuration:'耗时 (μs)',kvNoSlow:'暂无慢查询记录',kvAnalyze:'内存分析',kvSample:'按内存降序，最多取当前可见的 20 个键，仅为样本',kvTotal:'样本合计',kvNA:'不可用',kvBatch:'批量管理',kvSelectVisible:'选择可见键（最多 20 个）',kvSelected:'已选',kvWarning:'逐键执行，部分成功不会回滚。遇到失败立即停止。',kvSkipped:'未执行',kvPreview:'预览变更',kvSlowFail:'慢查询读取失败，请检查 SLOWLOG GET 权限',kvClear:'清空选择',kvNoKeys:'没有可分析的键',kvSeconds:'过期秒数',
    kvDetail:'键详情',kvSelect:'选择一个键',kvHint:'点击左侧键名查看内容，或输入完整键名直接打开。',kvOpen:'打开',kvCli:'命令行',kvRefresh:'刷新',kvCopyKey:'复制键名',kvCopyValue:'复制值',kvCopied:'已复制',kvCopyFail:'复制失败，请手动复制',kvEmpty:'没有匹配的键',kvMore:'本页无匹配，可继续扫描',kventryId:'消息 ID',kvfields:'消息字段',kvStreamHint:'按消息 ID 浏览，不改变消费位点。',kvCopyPage:'复制本页 JSON',kvPage:'页',kvScanError:'扫描失败，检查 SCAN、TYPE 权限和连接后重试。',kvReadError:'读取失败，请重新加载并检查键类型和读取权限。',kvText:'文本',kvFormat:'选择格式',kvEdit:'编辑',kvGone:'键已过期或不存在',kvRetry:'重试',kvClipped:'已截断，仅供查看',kvPrev:'上一页',kvNext:'下一页',kvName:'键名',kvCancel:'取消',kvLength:'集合长度',kvRestricted:'请确认连接已开启工作区授权，且账号有变更申请或直接执行权限。仅支持连接默认库。',kvFilter:'扫描',kvType:'类型',
    keyScan:'扫描首页',
    keyContinue:'扫描下一页',
    keyAllTypes:'全部键类型', keyContents:'查看集合内容', keyHelp:'SET、EXPIRE、PERSIST、RENAME、DEL 和集合命令（HSETNX、HDEL、SADD、SREM、RPUSH、ZADD NX、ZREM）只打开草稿，预览后再确认。HMGET 省略字段时分页浏览。支持 GET key、HEX key、TTL key、HGET key field、HMGET key field1 field2、HSCAN key 0、SSCAN key 0、SCAN 0 MATCH * 和 JSON 查询。KEYS * 仅扫描一页，不执行全库 KEYS。',
    MESSAGE_DIRECTORY_SDK_UNAVAILABLE:'当前节点缺少消息客户端 SDK，请联系管理员安装。',
    directoryQueueLookup:'输入队列名称',directoryQueueRead:'查看队列指标',metric_maxDepth:'最大队列深度',metric_inputHandles:'输入句柄数',metric_outputHandles:'输出句柄数',
    MESSAGE_DIRECTORY_AUTHENTICATION:'消息管理端认证失败，请核对保存的凭据。',
    MESSAGE_DIRECTORY_AUTHORIZATION:'当前账号无权列出此级目录，请核对管理端的目录权限。',
    MESSAGE_DIRECTORY_TIMEOUT:'读取消息目录超时，请检查服务地址和网络。',
    MESSAGE_DIRECTORY_UNREACHABLE:'无法连接消息服务，请核对地址及网络。',
    MESSAGE_DIRECTORY_TLS:'消息服务 TLS 校验失败，请核对证书。',
    MESSAGE_DIRECTORY_ADMIN_ENDPOINT:'管理接口不存在，请核对 Admin URL 及代理路径。',
    MESSAGE_DIRECTORY_UNAVAILABLE:'消息目录暂不可用，请核对管理接口和服务状态。',
    memberTitle:'变更集合成员',memberType:'集合类型',memberLocator:'字段、下标或成员',
    memberHint:'Hash 修改已有字段，List 按下标修改，Set 用 0 和 1 表示不存在和存在，ZSet 修改已有成员的分数。保存时将核对类型、原值与到期时间。',
    scalarTitle:'预览字符串替换',scalarKey:'键名',scalarBefore:'完整原值',scalarAfter:'新值',
    scalarCheck:'核对并预览',scalarHint:'仅核对原值和过期时间，不提交、不写入。',
    scalarFailed:'无法预览，请核对完整原值、键类型及当前授权。',scalarPaths:'可用变更路径',
    dataWorkspaceReadOnly:'此工作区仅支持只读查询。',

    dataWorkspaceMountedFiles:'使用 {"operation":"files"} 列出挂载文件，或执行 SELECT * FROM 文件名 LIMIT 100。FROM 中省略文件扩展名。',
    sqlFilePartitions:'查看分区',sqlFileDescribe:'查看结构',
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
    streamSelector:'Field, subject or partition',partitionHint:'Append one UTF-8 record to an existing topic partition (6000 bytes max). Use 0 for unpartitioned topics. Concurrent sends may change the offset after the preflight check.',publishTopic:'Topic',publishPartition:'Partition number',streamSubject:'Subject',subjectHint:'Use an explicit subject bound to this stream. No wildcards. Reviewers can see the payload (6000 bytes maximum). Preview again if the stream advances.',
    offsetTitle:'Change consumer offset',offsetGroup:'Consumer group',offsetBefore:'Current committed offset',offsetAfter:'New offset',offsetCheck:'Preview offset change',
    offsetHint:'Stop the consumer group and verify its current offset first. The new offset determines where consumption resumes.',offsetInvalid:'Check that the group is stopped, the partition and current offset match, and the new offset is retained.',
    offsetReplay:'Rewinding may cause duplicate processing.',offsetSkip:'Moving forward skips intervening messages.',
    streamPublish:'Publish message',streamKey:'Stream',streamField:'Field',streamBody:'Payload',streamCheck:'Preview publication',
    streamHint:'Append one UTF-8 field to an existing stream (6000 payload bytes maximum). Reviewers can see submitted content. Preview again if the stream advances.',streamInvalid:'Check the stream, field or subject, payload size and account permissions.',
    scalarInbox:'Change requests and approvals',scalarGuide:'Review each change before selecting requests at the same stage. After approval the applicant executes before expiry.',scalarChoose:'Select change',scalarMine:'My request',scalarReview:'Needs my review',
    scalarNext:'Next page',
    scalarRefresh:'Refresh changes',
    scalarEmpty:'No active changes',
    scalarApprove:'Approve',
    scalarReject:'Reject',
    scalarExecute:'Execute approved change',
    scalarCancel:'Withdraw',
    scalarConfirm:'Confirm',
    scalarBack:'Back',
    scalarExpiry:'Expires',
    scalarUncertain:'Outcome unconfirmed. Refresh changes and check the audit before retrying.',
    scalarStatePROPOSED:'Pending approval',
    scalarStateAPPROVED:'Approved, awaiting applicant',
    scalarStateREJECTED:'Rejected or value changed',
    scalarStateCANCELLED:'Withdrawn',
    scalarStateAPPLIED:'Applied',
    scalarStateUNKNOWN:'Unknown outcome. Check data and audit.',
    scalarStateIN_FLIGHT:'Executing',
    directoryPath:'Tenant, namespace or full topic name',directoryOpen:'Open path',directoryRoot:'All tenants',
    messageDirectoryTitle:'Message directory',
    messageFilter:'Filter tenants, namespaces or topics',
    kvRole:'Submit or direct execution permission is required.',kvOtherDb:'Switch back to the configured database to make changes.',kvAccess:'Manage connections',kvDb:'Logical database',kvDbError:'Cannot list databases. Check INFO permission.',kvKeys:'Keys',kvExpiring:'Expiring',kvAvg:'Average TTL',kvOps:'Ops/sec',kvHits:'Hits',kvMisses:'Misses',kvExpired:'Expired',kvEvicted:'Evicted',kvBlocked:'Blocked clients',kvPeak:'Peak memory',kvRss:'RSS',kvMax:'Memory limit',kvIn:'Total input',kvOut:'Total output',kvCommands:'Total commands',kvUnlimited:'Unlimited',kvModify:'Manage key',
    kvSeek:'Search next 10 pages',kvSearching:'Searching',kvSearchEnd:'End of results, no match',kvSeekMore:'No match yet, continue searching',kvWrongKind:'Key type mismatch',kvLive:'Refresh every 5 s',kvPause:'Pause',kvCloseMetrics:'Close metrics',kvMemberHelp:'Single member only: HSETNX key field value, HDEL key field, SADD/SREM/RPUSH key value, ZADD key NX score member, ZREM key member.',
    keyDirectory:'Key directory',kvLocal:'Filter loaded keys instantly',kvRemote:'Scan Redis by pattern, e.g. user:*',kvSetHelp:'Use SET key value, EXPIRE key seconds (1–999999999), PERSIST key, RENAME key newKey or DEL key. Use key details for spaces or quoted values.',kvSetType:'Only new or existing strings are supported.',kvDraft:'Review the draft before previewing. Existing expiry is preserved.',kvBusy:'Close the open change draft first.',

    searchDslError:'Use one GET or POST /index/_search with match_all, term, range, bool.filter and one sort field.',searchHealth:'Cluster health',searchStats:'Stats',searchChange:'Create, replace or delete a document',searchKey:'Concrete index/document ID, e.g. orders/123',searchLoad:'Load document',searchAction:'Operation',searchCreate:'Create',searchReplace:'Full replacement',searchDelete:'Delete',searchInvalid:'Check index, ID, source and JSON. Writes require version checks and write access on Elasticsearch 7.x or 8.x.',searchGuide:'Concrete indexes on Elasticsearch 7.x and 8.x only. Load the document before replacement or deletion. Preview before submitting or executing.',searchIndexes:'Indexes and aliases',searchHint:'Filter loaded indexes or aliases',searchHelp:'Select an index to browse documents or run a JSON query.',searchMapping:'Mapping',searchResolve:'Resolve alias',searchEmpty:'No visible indexes or aliases.',searchError:'Check REST version, credentials and index permissions.',searchPartial:'First page only. Specify an index in your query.',
    docChange:'Create, edit or delete a document',docResource:'Collection / document ID, e.g. orders/123',
    docChangeGuide:'Use an Int32 or ObjectId key and canonical Extended JSON. The Int64 version starts at 1 and increases by 1 on replacement. Check the full original before deletion.',
    docChangeInvalid:'Check the collection, ID, original document, version and access. Only complete versioned documents can be edited.',docLoadOriginal:'Load original',docTemplate:'Insert document template',
    docCollections:'Document collections',docLoad:'Load collections',docFilter:'Filter loaded collections',docHelp:'Expand a collection to filter documents. Extended JSON preserves BSON types.',
    docColumn:'Equality field (optional)',docType:'Value type',doc_string:'Text',doc_integer:'Integer',doc_true:'True',doc_false:'False',doc_null:'Null',
    docEquals:'Match value',docProjection:'Fields (comma-separated, default all)',docFind:'Find documents',docIndexes:'Show indexes',docGroupField:'Group by',docGroup:'Group first 500 matches',docEmpty:'No visible collections',
    docInvalidField:'Check field names and duplicates. Project and group by top-level fields only.',docInvalidNumber:'Use a native query for an exact integer of this size.',
    keyScopeError:'Select the database from the list. The query cannot override it.',keyMetrics:'Instance metrics',keyDatabases:'List logical databases',keyDatabaseScope:'DB 0 and populated databases only. Read-only after switching.',keyDbZero:'Cluster or unknown mode. Only the configured database is available.',
    keyMemory:'Used memory',keyClients:'Connected clients',keyHitRate:'Cumulative hit rate',keyNode:'Current Redis node',keyUnknown:'Unavailable',
    kvManage:'Key management',kvCREATE:'Create key',kvDELETE:'Delete key',kvRENAME:'Rename',kvEXPIRE:'Set expiry (seconds)',kvPERSIST:'Remove expiry',kvADD:'Add member',kvREMOVE:'Remove member',kvField:'Field or member',kvValue:'Value, score, new name or seconds',kvScope:'Scan scope',kvDrift:'Topology changed. Restart scan',kvPartial:'Current node only, possibly incomplete',
    keyPick:'Load member from result', keyPersistent:'Persistent', keyMissing:'Key missing', keyFilter:'Filter loaded keys', keyPattern:'Scan pattern, e.g. user:*', keyGroup:'Group by colon', keyLoaded:'Loaded keys', keyLimit:'Display limit reached. Narrow the scan.', keyUnsafe:'Key exceeds 512 characters, contains control characters or cannot be decoded safely',
    kvfield:'Field',kvvalue:'Value',kvmember:'Member',kvindex:'Index',kvscore:'Score',kvSearch:'Filter',kvReadOnly:'Read-only',kvRescan:'Rescan',kvPattern:'Pattern',
    kvSlow:'Slow log',kvSlowHelp:'Latest 20 on this node, arguments omitted',kvTime:'Time',kvCommand:'Command',kvDuration:'Time (μs)',kvNoSlow:'No slow commands',kvAnalyze:'Memory',kvSample:'Sample of up to 20 visible keys, ordered by size',kvTotal:'Sample total',kvNA:'Unavailable',kvBatch:'Batch',kvSelectVisible:'Select visible keys (up to 20)',kvSelected:'Selected',kvWarning:'Separate operations. Stops on failure without undoing earlier changes.',kvSkipped:'Not run',kvPreview:'Preview changes',kvSlowFail:'Check SLOWLOG GET permission',kvClear:'Clear selection',kvNoKeys:'No keys to analyze',kvSeconds:'Expiry in seconds',
    kvDetail:'Key details',kvSelect:'Select a key',kvHint:'Click a key or enter its exact name to open it.',kvOpen:'Open',kvCli:'CLI',kvRefresh:'Refresh',kvCopyKey:'Copy key',kvCopyValue:'Copy value',kvCopied:'Copied',kvCopyFail:'Copy failed, copy manually',kvEmpty:'No matching keys',kvMore:'No matches on this page. Continue scanning.',kventryId:'Entry ID',kvfields:'Fields',kvStreamHint:'Browsing does not advance consumer offsets.',kvCopyPage:'Copy page JSON',kvPage:'Page',kvScanError:'Scan failed. Check SCAN and TYPE permissions and retry.',kvReadError:'Read failed. Reload and check the type and read permissions.',kvText:'Text',kvFormat:'Format',kvEdit:'Edit',kvGone:'Expired or missing key',kvRetry:'Retry',kvClipped:'Truncated, read only',kvPrev:'Previous',kvNext:'Next',kvName:'Key name',kvCancel:'Cancel',kvLength:'Collection length',kvRestricted:'Check workspace access and submit or direct execution permission on the configured database.',kvFilter:'Scan',kvType:'Type',
    keyScan:'Scan first page',
    keyContinue:'Scan next page',
    keyAllTypes:'All key types', keyContents:'Browse members', keyHelp:'SET, EXPIRE, PERSIST, RENAME, DEL, HSETNX, HDEL, SADD, SREM, RPUSH, ZADD NX and ZREM open drafts for review. Without fields HMGET browses a page. Use GET key, HEX key, TTL key, HGET key field, HMGET key field1 field2, HSCAN key 0, SSCAN key 0, SCAN 0 MATCH * or JSON. KEYS * runs one bounded SCAN page only.',
    MESSAGE_DIRECTORY_SDK_UNAVAILABLE:'The messaging SDK is missing on this node. Contact your administrator.',
    directoryQueueLookup:'Queue name',directoryQueueRead:'Inspect queue metrics',metric_maxDepth:'Maximum depth',metric_inputHandles:'Input handles',metric_outputHandles:'Output handles',
    MESSAGE_DIRECTORY_AUTHENTICATION:'Authentication failed. Check saved credentials.',
    MESSAGE_DIRECTORY_AUTHORIZATION:'The account cannot list this directory. Check administrative permissions.',
    MESSAGE_DIRECTORY_TIMEOUT:'Message directory timed out. Check the address and network.',
    MESSAGE_DIRECTORY_UNREACHABLE:'Cannot reach the message service. Check address and network.',
    MESSAGE_DIRECTORY_TLS:'TLS verification failed. Check certificates.',
    MESSAGE_DIRECTORY_ADMIN_ENDPOINT:'Check the Admin URL and proxy path.',
    MESSAGE_DIRECTORY_UNAVAILABLE:'Message directory unavailable. Check the admin endpoint and service status.',
    memberTitle:'Change collection member',memberType:'Collection type',memberLocator:'Field, index or member',
    memberHint:'Edit an existing hash field, list index or sorted set score. Use 0 and 1 for set membership. Type, original value and expiry are checked again.',
    scalarTitle:'Preview string replacement',scalarKey:'Key',scalarBefore:'Full original value',scalarAfter:'New value',
    scalarCheck:'Check and preview',scalarHint:'Checks the original value and expiry only. No submission or write.',
    scalarFailed:'Preview unavailable. Check the full original value, key type and access.',scalarPaths:'Available change paths',
    dataWorkspaceReadOnly:'This workspace accepts read-only queries.',

    dataWorkspaceMountedFiles:'Use the files operation to list mounted files, or run SELECT * FROM filename LIMIT 100. Omit the file extension.',
    sqlFilePartitions:'View partitions',sqlFileDescribe:'View schema',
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
    metric_address:'地址',metric_routingType:'路由类型',metric_enqueued:'累计入队',metric_dequeued:'累计出队',metric_expired:'累计过期',
    metric_brokerName:'代理名称',metric_clusterName:'集群名称',metric_readQueues:'读队列数',metric_writeQueues:'写队列数',
    'directory_NODES':'节点列表',
    'directory_NODE':'节点',
    'directory_CLIENTS':'客户端列表',
    'directory_CLIENT':'客户端',
    'directory_SUBSCRIPTIONS':'订阅列表',
    'directory_ROUTES':'路由列表',
    'directory_ROUTE':'路由',
    'directory_METRICS':'消息指标',
    'metric_version':'版本',
    'metric_node_status':'节点状态',
    'metric_uptime':'运行时间（毫秒）',
    'metric_connections':'连接数',
    'metric_live_connections':'活跃连接',
    'metric_memory_used':'已用内存',
    'metric_memory_total':'总内存',
    'metric_connected':'在线',
    'metric_clean_start':'清理会话',
    'metric_connected_at':'连接时间',
    'metric_subscriptions_cnt':'订阅数',
    'metric_inflight_cnt':'传输中',
    'metric_mqueue_len':'队列长度',
    'metric_recv_msg':'接收消息',
    'metric_send_msg':'发送消息',
    'metric_send_msg.dropped':'发送丢弃',
    'metric_clientid':'客户端标识',
    'metric_qos':'服务质量（QoS）',
    'metric_nl':'不接收自身消息',
    'metric_rap':'保留发布标记',
    'metric_rh':'保留消息处理',
    'metric_node':'节点',
    'metric_messages.received':'接收消息',
    'metric_messages.sent':'发送消息',
    'metric_messages.dropped':'丢弃消息',
    'metric_delivery.dropped':'投递丢弃',
    'metric_client.connected':'累计连接',
    'metric_client.disconnected':'累计断开',
    directory_EXCHANGES:'交换机列表',directory_EXCHANGE:'交换机',directory_BINDING:'绑定',directoryLookup:'输入流名称',directoryRead:'查看流位点',
    metric_exchangeName:'源交换机',metric_destinationName:'目标名称',metric_destinationType:'目标类型',metric_routingKey:'路由键',
    metric_auto_delete:'自动删除',metric_internal:'内部交换机',
    directory_QUEUE:'队列',metric_vhost:'虚拟主机',metric_type:'类型',metric_publish_in:'发布进入',metric_publish_out:'路由发出',metric_committedChunkId:'已提交块编号',metric_durable:'持久化',
    metric_messages:'消息总数',metric_messages_ready:'待投递',metric_messages_unacknowledged:'未确认',metric_message_bytes:'消息字节数',
    directory_TENANT:'租户',directory_NAMESPACE:'命名空间',directory_TOPIC:'主题',directory_PARTITION:'分区',
    directory_SUBSCRIPTION:'订阅',directory_STREAM:'流',directory_cursor:'填入此主题的定位示例',
    metric_MISSING:'暂无数据',metric_FORBIDDEN:'无权查看',metric_TIMEOUT:'读取超时',metric_UNAVAILABLE:'暂不可用',
    observeStart:'观察指标（每 10 秒）',observeStop:'停止观察',observeGap:'仅显示本页，后续数据未采样',
    metric_stale:'采样已超过 1 分钟，请刷新',metric_sample:'采样时间',metric_statistics:'统计状态',
    directory_CONSUMER:'消费者',metric_waitingPulls:'等待拉取的请求数',metric_redelivered:'重投消息数',
    directory_CONSUMER_GROUP:'消费组',metric_pendingEntries:'已投递待确认（条）',metric_lastDeliveredId:'最后投递 ID',metric_streamLag:'尚未投递（条）',
    groupLookup:'查询消费组积压',groupName:'消费组 ID',groupHint:'位点差为末端位点减已提交位点，不等于精确消息数。只读取当前主题，不加入消费组。',
    metric_entriesRead:'消费组已读条数',metric_readRate:'已读增量（条/秒）',metric_deliveryRate:'投递速率（次/秒）',
    metric_deliverySequence:'消费者投递序号',metric_streamSequence:'最后投递的流序号',metric_ackFloor:'连续确认的流序号',
    metric_endRate:'末端推进（位点/秒）',metric_commitRate:'提交推进（位点/秒）',metric_WAIT_SAMPLE:'请在 1 分钟内刷新对比',
    metric_committedOffset:'已提交位点',metric_offsetLag:'积压（位点差）',metric_OUT_OF_RANGE:'提交位点超出保留范围',
    metric_leader:'主副本',metric_isr:'同步副本数',metric_replicas:'副本数',metric_offsets:'位点',
    metric_earliestOffset:'起始位点',metric_endOffset:'末端位点',metric_partitions:'分区数',
    metric_messagesInPerSecond:'流入（条/秒）',metric_messagesOutPerSecond:'流出（条/秒）',
    metric_bytesInPerSecond:'流入（字节/秒）',metric_bytesOutPerSecond:'流出（字节/秒）',metric_storageBytes:'存储（字节）',
    metric_backlog:'积压',metric_unacked:'未确认',metric_consumers:'消费者数',metric_redeliveryPerSecond:'重投（条/秒）',
    cursorForm:'按位点查询',cursorTopic:'主题',cursorPartition:'分区',cursorPosition:'起始位点',cursorLimit:'条数（1–25）',
    maskedSample:'本次抽样查看脱敏结构（每条最多 6000 字节）',messageCursorHelp:'默认只查看位置、时间和大小。抽样隐藏字段名与值，不提交消费位点。',messageCursorExample:'填入消息定位示例',
    MESSAGE_CURSOR_INVALID:'请检查主题、分区、位置和条数（1 至 25）。',
    dbGrantTitle:'当前库写入授权',dbGrantHelp:'仅对当前连接修订和所选库生效。填写账号标识，多个账号用逗号分隔。账号还需具备对应连接权限。',
    dbGrantSubmit:'提交变更',dbGrantApprove:'审批变更',dbGrantDirect:'直接执行',dbGrantSave:'保存授权',
    dbGrantRevoke:'撤销此库授权',dbGrantConfirm:'确认撤销',dbGrantError:'无法读取或保存授权。请核对连接修订和所属节点，重新打开后再试。',
    sqlEstimate:'查看预估计划',sqlEstimateHelp:'仅支持单表查询，请使用 SELECT 列名 FROM 模式名.表名，可加 LIMIT。',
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
    metric_address:'Address',metric_routingType:'Routing type',metric_enqueued:'Enqueued',metric_dequeued:'Dequeued',metric_expired:'Expired',
    metric_brokerName:'Broker',metric_clusterName:'Cluster',metric_readQueues:'Read queues',metric_writeQueues:'Write queues',
    'directory_NODES':'Nodes',
    'directory_NODE':'Node',
    'directory_CLIENTS':'Clients',
    'directory_CLIENT':'Client',
    'directory_SUBSCRIPTIONS':'Subscriptions',
    'directory_ROUTES':'Routes',
    'directory_ROUTE':'Route',
    'directory_METRICS':'Message metrics',
    'metric_version':'Version',
    'metric_node_status':'Node status',
    'metric_uptime':'Uptime (ms)',
    'metric_connections':'Connections',
    'metric_live_connections':'Live connections',
    'metric_memory_used':'Memory used',
    'metric_memory_total':'Total memory',
    'metric_connected':'Connected',
    'metric_clean_start':'Clean start',
    'metric_connected_at':'Connected at',
    'metric_subscriptions_cnt':'Subscriptions',
    'metric_inflight_cnt':'In flight',
    'metric_mqueue_len':'Queue depth',
    'metric_recv_msg':'Received',
    'metric_send_msg':'Sent',
    'metric_send_msg.dropped':'Outbound drops',
    'metric_clientid':'Client ID',
    'metric_qos':'QoS',
    'metric_nl':'No local',
    'metric_rap':'Retain as published',
    'metric_rh':'Retain handling',
    'metric_node':'Node',
    'metric_messages.received':'Received messages',
    'metric_messages.sent':'Sent messages',
    'metric_messages.dropped':'Dropped messages',
    'metric_delivery.dropped':'Dropped deliveries',
    'metric_client.connected':'Client connects',
    'metric_client.disconnected':'Client disconnects',
    directory_EXCHANGES:'Exchanges',directory_EXCHANGE:'Exchange',directory_BINDING:'Binding',directoryLookup:'Stream name',directoryRead:'Inspect stream offsets',
    metric_exchangeName:'Source exchange',metric_destinationName:'Destination',metric_destinationType:'Destination type',metric_routingKey:'Routing key',
    metric_auto_delete:'Auto delete',metric_internal:'Internal exchange',
    directory_QUEUE:'Queue',metric_vhost:'Virtual host',metric_type:'Type',metric_publish_in:'Published in',metric_publish_out:'Routed out',metric_committedChunkId:'Committed chunk ID',metric_durable:'Durable',
    metric_messages:'Messages',metric_messages_ready:'Ready',metric_messages_unacknowledged:'Unacknowledged',metric_message_bytes:'Message bytes',
    directory_TENANT:'Tenant',directory_NAMESPACE:'Namespace',directory_TOPIC:'Topic',directory_PARTITION:'Partition',
    directory_SUBSCRIPTION:'Subscription',directory_STREAM:'Stream',directory_cursor:'Insert example for this topic',
    metric_MISSING:'No data',metric_FORBIDDEN:'Access denied',metric_TIMEOUT:'Timed out',metric_UNAVAILABLE:'Unavailable',
    observeStart:'Watch metrics (10 s)',observeStop:'Stop watching',observeGap:'Only this page was sampled',
    metric_stale:'Sample older than 1 minute. Refresh to update.',metric_sample:'Sampled at',metric_statistics:'Statistics',
    directory_CONSUMER:'Consumer',metric_waitingPulls:'Waiting pull requests',metric_redelivered:'Redelivered messages',
    directory_CONSUMER_GROUP:'Consumer group',metric_pendingEntries:'Pending entries',metric_lastDeliveredId:'Last delivered ID',metric_streamLag:'Undelivered entries',
    groupLookup:'Check group lag',groupName:'Consumer group ID',groupHint:'Lag is the end offset minus the committed offset. It may differ from the message count. Reads this topic without joining the group.',
    metric_entriesRead:'Group entries read',metric_readRate:'Entries read/s',metric_deliveryRate:'Deliveries/s',
    metric_deliverySequence:'Consumer delivery sequence',metric_streamSequence:'Last delivered stream sequence',metric_ackFloor:'Acknowledged stream floor',
    metric_endRate:'End offset change/s',metric_commitRate:'Commit change/s',metric_WAIT_SAMPLE:'Refresh within one minute for a second sample',
    metric_committedOffset:'Committed offset',metric_offsetLag:'Lag (offsets)',metric_OUT_OF_RANGE:'Commit outside retained range',
    metric_leader:'Leader',metric_isr:'In-sync replicas',metric_replicas:'Replicas',metric_offsets:'Offsets',
    metric_earliestOffset:'Earliest offset',metric_endOffset:'End offset',metric_partitions:'Partitions',
    metric_messagesInPerSecond:'Messages in/s',metric_messagesOutPerSecond:'Messages out/s',
    metric_bytesInPerSecond:'Bytes in/s',metric_bytesOutPerSecond:'Bytes out/s',metric_storageBytes:'Storage (bytes)',
    metric_backlog:'Backlog',metric_unacked:'Unacknowledged',metric_consumers:'Consumers',metric_redeliveryPerSecond:'Redeliveries/s',
    cursorForm:'Read by position',cursorTopic:'Topic',cursorPartition:'Partition',cursorPosition:'Starting position',cursorLimit:'Count (1–25)',
    maskedSample:'Sample masked structure once (6000 bytes per record)',messageCursorHelp:'Metadata by default. Samples hide names and values. No offsets are committed.',messageCursorExample:'Insert message cursor',
    MESSAGE_CURSOR_INVALID:'Check the topic, partition, position and limit (1 to 25).',
    dbGrantTitle:'Database write access',dbGrantHelp:'Applies only to this database and connection revision. Enter comma-separated account IDs. Connection permissions are still required.',
    dbGrantSubmit:'Submit',dbGrantApprove:'Approve',dbGrantDirect:'Execute directly',dbGrantSave:'Save access',
    dbGrantRevoke:'Revoke database access',dbGrantConfirm:'Confirm revocation',dbGrantError:'Check the connection revision and owner node, then reopen this dialog.',
    sqlEstimate:'View estimated plan',sqlEstimateHelp:'Use SELECT columns FROM schema.table with an optional LIMIT.',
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
    const hints = selectedProduct()?.sqlCompletion;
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
    if (source?.localColumns) return source.localColumns.filter(item=>!restricted()||simpleIdentifier.test(item.value));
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
    if (visible && selected && !catalogLoading && workspaceRole() && selectedProduct()?.nativeSql) {
      if (!restricted()) context = route('sql/history') + '?' + params(controls.database.value ? {database: controls.database.value} : {});
      else if (queryProfile) context = route('query/history') + '?' + new URLSearchParams({
        revision: selected.revision, profileRevision: queryProfile.profileRevision, ...readDatabase(controls.database.value)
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

  const downloads=new Set();
  function revokeDownload(url) {
    if(downloads.delete(url))URL.revokeObjectURL(url);
  }

  function exportCsv(columns,rows) {
    const csvCell=value=>{
      let str=String(value??'');
      // Keep spreadsheet imports from evaluating formulas or rounding long numeric identifiers.
      if (/^[\t\r\n]|^[\s\p{Cc}\p{Cf}]*[=+@＝＋＠－-]/u.test(str)
          || /^\d+(?:\.\d+)?$/.test(str) && str.replace('.','').length>15)str="'"+str;
      return '"'+str.replaceAll('"','""')+'"';
    };
    const data=[columns,...rows].map(row=>row.map(csvCell).join(',')).join('\r\n');
    const url=URL.createObjectURL(new Blob(['\ufeff'+data+'\r\n'],{type:'text/csv;charset=utf-8'}));
    downloads.add(url);
    const anchor=node('a');anchor.href=url;anchor.download='rivomesh-result.csv';anchor.click();
    setTimeout(()=>revokeDownload(url),1000);
  }

  const nativeEditors=new Map();
  const nativeEditor=()=>nativeEditors.get(selected?.product);
  let closeBrowser,inspectorGrant;
  const grantedRoute=suffix=>'/connections/'+encodeURIComponent(selected.id)+'/query/'+suffix;
  const browserTools=node('div');
  $('workspace-examples').after(browserTools);
  const viewHost={browserTools,node,action,t,formatJson,tree:controls.tree,filterTree,grid,
    fillQuery(text){
      if(running||controls.input.disabled||controls.input.value.trim())return false;
      controls.input.value=text;
      controls.input.dispatchEvent(new Event('input',{bubbles:true}));
      controls.input.focus();
      return true;
    },
    mountInspector(panel,onClose){
      const form=$('sql-workspace-form');
      form.before(panel);
      workspaceLayout.classList.remove('show-cli');
      closeBrowser=()=>{panel.remove();onClose();workspaceLayout.classList.remove('show-cli');};
      return ()=>{
        if(workspaceLayout.classList.toggle('show-cli'))controls.input.focus();
      };
    },
    async readNative(query,signal){
      const binding={revision:selected.revision,accessVersion:selected.nativeRead?.version};
      const sql=JSON.stringify(query);
      const payload=selected.nativeRead?{...binding,query:sql}:{revision:selected.revision,role:workspaceRole(),sql,limit:200};
      const output=await api(route(selected.nativeRead?'query/native':'sql'),{method:'POST',signal,
        headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},body:JSON.stringify(payload)});
      const result=output.results?.[0];
      if(!Array.isArray(result?.rows)||(!result.rows.length&&!['slowlog','indices'].includes(query.operation))||result.redactedColumns?.length)throw Error(t('kvReadError'));
      return result;
    },
    writeReason:()=>t(controls.database.value?'kvOtherDb':inspectorGrant?'kvRole':'kvRestricted'),
    canReplaceString:()=>Boolean(inspectorGrant?.replacementPreview&&!controls.database.value),
    valueEditor(member,drafts){
      if(controls.database.value||!(member?inspectorGrant?.memberPreview:inspectorGrant?.replacementPreview))return null;
      return replacementPreview({revision:selected.revision,accessVersion:inspectorGrant.version},member,drafts);
    },
    canManageKeys:()=>Boolean(inspectorGrant?.keyLifecycle&&!controls.database.value),
    async planKey(change){
      if(!visible||!viewHost.canManageKeys())throw Error();
      return api(grantedRoute('replacement-preview'),{method:'POST',
          headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
          body:JSON.stringify({revision:selected.revision,accessVersion:inspectorGrant.version,lifecycle:true,...change})});
    },
    applyKey(operation,id){
      if(!visible||!viewHost.canManageKeys()||!['SUBMIT','DIRECT'].includes(operation))throw Error();
      return scalarRequest(selected.id,operation,id);
    },
    async previewKey(host,change,applied){
      const connection=selected.id;
      if(!viewHost.canManageKeys())return;
      host.replaceChildren(label('p','pending'));
      try{
        const plan=await viewHost.planKey(change);
        if(!host.isConnected||!visible||selected?.id!==connection||!viewHost.canManageKeys())return;
        host.replaceChildren(node('pre',plan.preview),node('p',t('scalarPaths')+' · '+plan.paths.map(
          path=>t(path==='DIRECT'?'sqlGridDirect':'sqlGridSubmit')).join(' / ')));
        if(plan.id)scalarActions(host,plan.id,plan.paths,applied);
      }catch{host.replaceChildren(label('p','scalarFailed'));}
    },
    changeScope:value=>{
      if(running || !visible || directoryLoading || catalogLoading)return false;
      completion.hide();
      clearResult();
      controls.filter.value='';
      controls.database.replaceChildren(option(value,value));
      bindDraft();
      renderControls();
      return true;
    },
    submit:query=>void execute(false,false,null,query)};

  function renderControls() {
    refreshBar();
    const product = selectedProduct();
    const nativeData = Boolean(product?.nativeData);
    const directoryMode=product?.messageDirectory || product?.messageCursor || product?.streamCatalog;
    setLabel($('sql-objects-title'),nativeEditor()?.title??(directoryMode?'messageDirectoryTitle':'sqlObjects'));
    controls.filter.placeholder=t(nativeEditor()?.hint??(directoryMode?'messageFilter':'sqlFilterHint'));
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
    if(product?.databaseGrants && can('ACCOUNT_ADMIN') && !restricted() && nativeDefaultDatabase
        && controls.database.value && controls.database.value!==nativeDefaultDatabase){
      const access=action(t('dbGrantTitle'),openDatabaseGrants);
      access.dataset.grantEditor='';
      access.disabled=running||directoryLoading||catalogLoading;
      examples.append(access);
    }
    if(product?.messageCursor){
      const key=draftKey;
      const load=action(t('messageCursorExample'),()=>{
        if(key!==draftKey||running||controls.input.value||controls.input.disabled)return;
        controls.input.value=JSON.stringify(product.messageCursor,null,2);
        controls.input.dispatchEvent(new Event('input',{bubbles:true}));
        controls.input.focus();
      });
      load.disabled=Boolean(controls.input.value||running||directoryLoading);
      const locate=action(t('cursorForm'),()=>openCursorForm(product.messageCursor));
      locate.disabled=Boolean(running||directoryLoading||catalogLoading);
      locate.dataset.cursorForm='';
      examples.append(load,locate);
    } else if((nativeData || product?.nativeSql) && Array.isArray(native?.examples)) {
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
    controls.input.placeholder = nativeEditor()?.example ?? (!nativeData ? '' : product.fileConnector ? native?.workspaceExample ?? fileExample
      : native?.workspaceExample ?? window.RivomeshLegacyMessages?.dataProducts?.[selected.product]?.workspaceExample ?? '');
    const changingContext = running || directoryLoading;
    const waitingForDatabase = changingContext || catalogLoading;
    const submit = maySubmit(selected);
    const direct = mayExecuteDirect(selected);
    const write = submit || direct;
    updateTopicActions();
    const catalogOnly=(product?.streamCatalog || product?.messageDirectory) && !product?.messageCursor;
    $('sql-workspace-form').hidden=Boolean(catalogOnly);
    const executionReady = Boolean(selected?.nativeRead && !catalogOnly) || Boolean(product?.messageCursor) || product?.nativeSql && (!restricted() || (restrictedFile() ? fileCatalogReady : queryProfile));
    workspaceLayout.classList.toggle('kv-layout',!!nativeEditor()?.keyBrowser);
    controls.filter.previousElementSibling.textContent=t(nativeEditor()?.keyBrowser?'kvLocal':'sqlFilter');
    workspaceLayout.classList.toggle('hidden', Boolean(selected && !selected.query && !write));
    $('sql-workspace-changes').hidden = !writesAvailable();
    $('sql-workspace-changes').disabled = changingContext;
    const readOnly = restricted();
    const file = restrictedFile();
    const routedFile = file && filePreviewRouting;
    controls.input.maxLength = readOnly ? (write ? 8192 : 4096) : 16384;
    const parameters = $('sql-parameters');
    $('sql-parameters-field').hidden = !readOnly || Boolean(selected?.nativeRead) || !controls.input.value.includes('?') && !parameters.value;
    parameters.disabled = waitingForDatabase;
    controls.execute.disabled = Boolean(window.RivomeshWorkspaceViews?.has(selected?.product) && !nativeEditor()) || waitingForDatabase || !(write || executionReady);
    controls.database.parentElement.hidden = Boolean(nativeEditor()) || file || Boolean(selected?.nativeRead || product?.messageCursor || product?.streamCatalog || product?.messageDirectory);
    controls.fileExecutor.parentElement.hidden = !routedFile;
    controls.fileExecutor.disabled = waitingForDatabase || !selected;
    if (file) controls.input.placeholder = 'SELECT * FROM filename';
    setLabel($('sql-execute-current'), product?.sqlEditorDialect==='SQL_SERVER'?'sqlRunBatch':'sqlRunCurrent');
    for(const button of [$('sql-execute-current'),$('sql-format')]){
      button.hidden=nativeData||(!product?.nativeSql&&!write);
      button.disabled=controls.execute.disabled;
    }
    $('sql-estimate').hidden=readOnly||nativeData||!product?.sqlEstimate||!selected?.query;
    $('sql-estimate').disabled=controls.execute.disabled;
    $('sql-estimate').title=t('sqlEstimateHelp');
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
    const dataHelp=nativeEditor()?.help || (product?.messageCursor?'messageCursorHelp':bridge.nativeLabel?.(selected?.product,'workspaceHelp')
      ||window.RivomeshLegacyMessages?.dataProducts?.[selected?.product]?.workspaceHelp
      ||(bridge.nativeSnapshotPeer?.(selected?.product,'SOURCE')?'dataWorkspaceReadOnly':'dataWorkspace_'+selected?.product));
    mode.textContent = write ? t(submit && direct ? 'writingBothModes' : direct ? 'writingDirectMode' : 'writingSharedMode')
      : product ? t(file ? 'sqlFileReadOnly' : readOnly && !selected?.nativeRead ? 'sqlScopedRead' : nativeData ? product.fileConnector ? bridge.nativeLabel?.(selected.product,'workspaceHelp') || 'dataWorkspaceMountedFiles' : dataHelp : product.nativeSql ? 'sqlNativeMode' : 'sqlCatalogOnly') : '';
    if (readOnly && !file && !write) mode.textContent = mode.textContent.replace('{rows}', queryProfile?.maxRows ?? 32);
  }

  // Only application-owned factories can be selected. Server values are never module URLs.
  const resultViews = new Map([
    ['TABLE', () => result => grid(result.columns, result.rows, result)],
    ['GRAPH', async () => {
      if (!window.RivomeshGraphView) await window.RivomeshLoadJsonView();
      if (typeof window.RivomeshGraphView !== 'function') throw new Error('MISSING_VIEW');
      return result => window.RivomeshGraphView(result,{focus:t('sqlGraphFocus'),scope:t('sqlGraphScope'),relation:t('sqlGraphRelation'),all:t('sqlGraphAll'),target:t('sqlGraphTarget'),nearby:t('sqlGraphNearby'),missing:t('sqlGraphMissing'),path:t('sqlGraphPath')});
    }],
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

  const scalarInbox=node('details',null,'panel scalar-inbox');
  scalarInbox.hidden=true;
  const publishHost=node('div');
  publishHost.hidden=true;
  workspaceLayout.before(scalarInbox,publishHost);

  function scalarRequest(connection,operation,id,after) {
    return api('/v1/connections/'+encodeURIComponent(connection)+'/write-scalar',{
      method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
      body:JSON.stringify({operation,id,after})});
  }

  function scalarActions(host,id,operations,applied,completed) {
    const connection=selected.id;
    const names={DIRECT:'sqlGridDirect',SUBMIT:'sqlGridSubmit',APPROVE:'scalarApprove',
      REJECT:'scalarReject',EXECUTE:'scalarExecute',CANCEL:'scalarCancel'};
    const actions=node('div'),status=node('p',null,'subtle');
    status.setAttribute('role','status');
    function options() {
      actions.replaceChildren();
      for(const operation of operations.filter(op=>Object.hasOwn(names,op))){
        const name=t(names[operation]);
        actions.append(action(name,()=>{
          actions.replaceChildren(action(t('scalarConfirm')+' · '+name,async()=>{
            if(!visible||!host.isConnected||connection!==selected?.id)return;
            actions.replaceChildren();
            status.textContent=t('pending');
            try {
              const receipt=await scalarRequest(connection,operation,id);
              status.textContent=t('scalarState'+receipt.state);
              if(host.isConnected)completed?.(receipt.state);
              if(receipt.state==='APPLIED'&&host.isConnected&&visible&&connection===selected?.id)applied?.();
            } catch {
              status.textContent=t('scalarUncertain');
            }
          }),action(t('scalarBack'),options));
          actions.firstElementChild.dataset.confirmScalar=operation;
        }));
        actions.lastElementChild.dataset.scalarAction=operation;
      }
    }
    options();
    host.append(actions,status);
  }

  function mountScalarInbox() {
    scalarInbox.ontoggle=null;
    scalarInbox.replaceChildren();
    scalarInbox.open=false;
    scalarInbox.hidden=!selected?.scalarChanges;
    if(scalarInbox.hidden)return;
    const connection=selected.id,body=node('div');
    const refresh=action(t('scalarRefresh'),()=>load());
    async function load(after){
      refresh.disabled=true;
      body.replaceChildren(label('p','pending'));
      try {
        const page=await scalarRequest(connection,'LIST',undefined,after);
        if(!body.isConnected||!visible||connection!==selected?.id)return;
        body.replaceChildren();
        if(!page.items.length)body.append(label('p','scalarEmpty','subtle'));
        const choices=new Set(),buttons=node('div',null,'kv-tools');
        const outcomes={APPROVE:'APPROVED',REJECT:'REJECTED',CANCEL:'CANCELLED',EXECUTE:'APPLIED'};
        const names={APPROVE:'scalarApprove',REJECT:'scalarReject',CANCEL:'scalarCancel',EXECUTE:'scalarExecute'};
        let busy=false;
        function draw(){
          if(busy)return;
          buttons.replaceChildren();
          const group=[...choices];
          if(!group.length)return;
          for(const op of group[0].ops){
            const title=t(names[op])+' · '+group.length;
            const button=action(title,()=>{
              const confirm=action(t('scalarConfirm')+' · '+title,async()=>{
                if(busy||!confirm.isConnected)return;
                busy=true;
                refresh.disabled=true;
                buttons.replaceChildren();
                for(const control of body.querySelectorAll('input,button'))control.disabled=true;
                for(const entry of group){
                  if(!body.isConnected||!entry.row.isConnected||connection!==selected?.id||!visible)break;
                  try{
                    const receipt=await scalarRequest(connection,op,entry.item.id);
                    entry.finish(receipt.state);
                    if(receipt.state!==outcomes[op])break;
                  }catch{entry.row.append(label('p','scalarUncertain'));break;}
                }
                refresh.disabled=false;
                buttons.append(action(t('scalarRefresh'),()=>load()));
              });
              confirm.dataset.confirm=op;
              buttons.replaceChildren(node('p',t('kvWarning'),'subtle'),node('pre',group.map(e=>JSON.stringify(e.item.resource)+' · '+e.item.actor).join('\n')),confirm,action(t('scalarBack'),draw));
            });
            button.dataset.batchDecision=op;
            buttons.append(button);
          }
        }
        if(page.items.length)body.append(label('p','scalarGuide','subtle'),buttons);
        for(const item of page.items){
          const row=node('details'),summary=node('summary');
          function status(state){
            summary.textContent=t(item.mine?'scalarMine':'scalarReview')+' · '+item.actor+' · '+JSON.stringify(item.resource)+' · '+t('scalarState'+state);
            row.dataset.state=state;
          }
          status(item.state);
          row.append(summary);
          if(item.capability==='STREAM_OFFSET_V1' && /^\d+$/.test(item.replacement))
            row.append(label('p',BigInt(item.replacement)<BigInt(item.original.split(':').at(-1))?'offsetReplay':'offsetSkip','error'));
          if(item.command)row.append(node('pre',item.command));
          const publication=item.capability==='STREAM_PUBLISH_V1';
          row.append(node('pre',t(publication?'streamSelector':'scalarBefore')+' '+JSON.stringify(item.original)+'\n'+
            t(publication?'streamBody':'scalarAfter')+' '+JSON.stringify(item.replacement)));
          row.append(node('p',t('scalarExpiry')+' '+new Date(item.expiresAt).toLocaleString(),'subtle'));
          const ops=item.state==='PROPOSED'?(item.mine?['CANCEL']:['APPROVE','REJECT']):
            item.mine&&item.state==='APPROVED'?['EXECUTE']:[];
          if(ops.length){
            const check=node('input'),wrap=node('label'),individual=node('div');
            check.type='checkbox';
            const entry={row,item,ops,finish(state){
              status(state);choices.delete(entry);wrap.remove();individual.remove();draw();
            }};
            check.onchange=()=>{
              if(check.checked){
                if(choices.size&&![...choices][0].ops.includes(ops[0])){
                  check.checked=false;return;
                }
                choices.add(entry);
              }else choices.delete(entry);
              individual.hidden=check.checked;
              draw();
            };
            wrap.append(check,t('scalarChoose'));
            row.append(wrap,individual);
            scalarActions(individual,item.id,ops,null,entry.finish);
          }
          body.append(row);
        }
        if(page.next)body.append(action(t('scalarNext'),()=>load(page.next)));
      } catch {body.replaceChildren(label('p','scalarFailed'));}
      finally {refresh.disabled=false;}
    }
    scalarInbox.append(label('summary','scalarInbox'),refresh,body);
    scalarInbox.ontoggle=()=>{if(scalarInbox.open)refresh.click();else body.replaceChildren();};
  }

  function offsetPreview(binding) {
    const panel=node('details',null,'panel'), output=node('div');
    panel.dataset.offsetPreview='';
    output.setAttribute('role','status');
    panel.append(label('summary','offsetTitle'),label('p','offsetHint','subtle'));
    let revision=0;
    function input(key) {
      const wrap=node('label'), control=node('input');
      control.autocomplete='off';
      control.addEventListener('input',()=>{revision++;output.replaceChildren();});
      wrap.append(label('span',key),control);
      panel.append(wrap);
      return control;
    }
    const topic=input('publishTopic'),group=input('offsetGroup'),partition=input('publishPartition'),
      before=input('offsetBefore'),after=input('offsetAfter');
    partition.value='0';
    const endpoint=grantedRoute('replacement-preview');
    const button=action(t('offsetCheck'),async()=>{
      const ticket=++revision;
      output.replaceChildren();
      if(!topic.value || !/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/.test(group.value) ||
          ![partition,before,after].every(c=>/^(0|[1-9][0-9]{0,18})$/.test(c.value)) ||
          before.value===after.value) {
        output.append(label('p','offsetInvalid','error'));return;
      }
      button.disabled=true;
      try {
        const plan=await api(endpoint,{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
          body:JSON.stringify({...binding,offsetChange:true,resource:topic.value,
            original:[group.value,partition.value,before.value].join(':'),replacement:after.value})});
        if(ticket!==revision||!panel.isConnected||!visible)return;
        output.append(label('p',BigInt(after.value)<BigInt(before.value)?'offsetReplay':'offsetSkip','error'),
          node('pre',topic.value+'\n'+plan.preview));
        if(plan.id)scalarActions(output,plan.id,plan.paths);
      }catch{
        if(ticket===revision)output.replaceChildren(label('p','offsetInvalid','error'));
      }finally{button.disabled=false;}
    });
    panel.append(button,output);
    return panel;
  }

  function replacementPreview(binding,member=false,drafts=[],publish=false) {
    const connection=selected.id;
    const panel=node('details'), output=node('div'), endpoint=grantedRoute('replacement-preview');
    output.setAttribute('role','status');
    panel.append(label('summary',publish?'streamPublish':member?'memberTitle':'scalarTitle'),label('p',publish?(inspectorGrant?.publishPartition?'partitionHint':inspectorGrant?.publishSubject?'subjectHint':'streamHint'):member?'memberHint':'scalarHint','subtle'));
    let revision=0;
    function field(key,tag) {
      const wrap=node('label'), input=node(tag);
      input.autocomplete='off';
      input.spellcheck=false;
      input.addEventListener('input',()=>{revision++;output.replaceChildren();});
      wrap.append(label('span',key),input);
      panel.append(wrap);
      return input;
    }
    const resource=field(publish?(inspectorGrant?.publishPartition?'publishTopic':'streamKey'):'scalarKey','input');
    let type,locator;
    if(member){
      panel.dataset.memberPreview='';
      type=field('memberType','select');
      for(const name of ['hash','list','set','zset'])type.append(option(name,name));
      locator=field('memberLocator','input');
    }
    const original=field(publish?(inspectorGrant?.publishPartition?'publishPartition':inspectorGrant?.publishSubject?'streamSubject':'streamField'):'scalarBefore',publish?'input':'textarea');
    const replacement=field(publish?'streamBody':'scalarAfter','textarea');
    if(publish){
      panel.className='panel';
      panel.dataset.publishPreview='';
      original.value=inspectorGrant?.publishPartition?'0':inspectorGrant?.publishSubject?'':'message';
      const count=node('small','0 / 6000 B');
      replacement.after(count);
      replacement.oninput=()=>{count.textContent=new Blob([replacement.value]).size+' / 6000 B';};
    }else if(!member)panel.dataset.valuePreview='';
    const custom=member||publish?null:nativeEditor()?.configureReplacement?.({panel,resource,original,replacement,field});
    if(member && drafts.length){
      const pick=node('select');
      pick.dataset.memberPick='';
      pick.setAttribute('aria-label',t('keyPick'));
      pick.append(option('',t('keyPick')));
      drafts.forEach((draft,index)=>pick.append(option(String(index),draft.locator)));
      pick.onchange=()=>{
        if(!pick.value || !panel.isConnected || connection!==selected?.id)return;
        const draft=drafts[Number(pick.value)];
        pick.value='';
        resource.value=draft.key;
        type.value=draft.type;
        locator.value=draft.locator;
        original.value=draft.original;
        replacement.value=draft.type==='set'?'0':draft.original;
        revision++;
        output.replaceChildren();
        replacement.focus();
        replacement.select();
      };
      panel.querySelector('summary').after(pick);
    }
    const encode=value=>member?JSON.stringify([type.value,locator.value,value]):value;
    const button=action(t(publish?'streamCheck':'scalarCheck'),async()=>{
      if(publish && (!resource.value || !original.value || new Blob([replacement.value]).size>6000)){
        output.replaceChildren(label('p','streamInvalid','error'));
        return;
      }
      const current=++revision;
      button.disabled=true;
      output.replaceChildren(label('p','sqlResultWaiting'));
      try {
        custom?.validate();
        const plan=await api(endpoint,{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
          body:JSON.stringify({...binding,...(member?{member:true}:publish?{publish:true}:{}),resource:resource.value,original:encode(original.value),replacement:encode(replacement.value)})});
        if(current!==revision||!panel.isConnected||!visible||connection!==selected?.id)return;
        const paths=plan.paths.map(path=>({SUBMIT:t('sqlGridSubmit'),DIRECT:t('sqlGridDirect')})[path]).filter(Boolean);
        output.replaceChildren(node('pre',plan.preview),node('p',t('scalarPaths')+' · '+paths.join(' / ')));
        if(publish||custom)output.append(node('pre',JSON.stringify([resource.value,original.value,replacement.value])));
        if(plan.id)scalarActions(output,plan.id,plan.paths,async()=>{
          const query=nativeEditor()?.readAfterChange?.(resource.value,type?.value,locator?.value);
          if(!query)return;
          const status=node('div');
          output.append(status);
          try{
            const data=await api(grantedRoute('native'),{method:'POST',
              headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
              body:JSON.stringify({...binding,query:JSON.stringify(query)})});
            const result=data.results?.[0];
            if(result&&!result.redactedColumns?.length)status.append(grid(result.columns,result.rows,result));
          }catch{status.append(label('p','keyUnknown'));}
        });
      } catch {
        if(current===revision)output.replaceChildren(label('p',custom?.failure??(publish?'streamInvalid':'scalarFailed')));
      } finally {button.disabled=false;}
    });
    panel.append(setLabel(button,publish?'streamCheck':'scalarCheck'),output);
    return panel;
  }

  function incompleteGrid(result) {
    return (result.truncated && result.moreRows!==true) || result.clipped
      || result.truncatedCells?.length || result.redactedColumns?.length;
  }

  function attachDraft(host,result,signal,offset) {
    const base=restricted()?'query':'sql';
    const endpoint=route(base+'/preview'),submission=route(base+'/submit');
    const context={role:workspaceRole(),revision:selected.revision,database:restricted()?result.origin.database:(controls.database.value||result.origin.database)};
    let loading=false,dialog;
    const open=async(row,column,initialAction)=>{
      if(loading||dialog?.open||signal.aborted)return;
      loading=true;
      try{
        if(!window.RivomeshDraftDialog)await window.RivomeshLoadDraftView();
        if(signal.aborted||!host.isConnected||!visible)return;
        dialog=window.RivomeshDraftDialog(result,{row,column,initialAction,signal,show:bridge.showManagedDialog,
          requestId:()=>bridge.requestId(),
          submit:(plan,id)=>api(submission+'?'+new URLSearchParams(context),{method:'POST',
            headers:{'Content-Type':'application/json','X-Request-ID':id},body:JSON.stringify(plan)}),
          preview:batch=>api(endpoint,{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
            body:JSON.stringify({...context,...batch})})});
      }catch{if(!signal.aborted)controls.error.textContent=t('sqlResultUnavailable');}
      finally{loading=false;}
    };
    const toolbar=node('div',null,'sql-draft-toolbar');
    toolbar.append(action(t('sqlDraftAdd'),()=>open(null,null,'INSERT')));
    if(result.rows.length)toolbar.append(action(t('sqlDraftPreview'),()=>open()),
      action(t('sqlDraftDelete'),()=>open(null,null,'DELETE')));
    host.prepend(toolbar);
    const routes=result.references.routeHints??[];
    const access=node('p',null,'subtle');
    access.dataset.gridAccess='true';
    access.append(label('span','sqlGridReadDraft'));
    for(const [key,name] of [['SUBMIT','sqlGridSubmit'],['DIRECT','sqlGridDirect']]){
      if(routes.includes(key))access.append(' · ',label('span',name));
    }
    access.append(' · ',label('span',routes.length?'sqlGridRecheck':'sqlGridPreviewOnly'));
    const warning=label('p','sqlGridSyncRisk','warning');
    const objectName=[result.origin.database,result.origin.schema,result.origin.table].filter(Boolean).join('.');
    if(result.origin.table)warning.prepend(node('strong',objectName+' · '));
    const tasks=bridge.workspaceSyncUsers?.(selected.id)??[];
    if(tasks.length)warning.prepend(node('strong',t('sqlGridSyncActive')+' · '+tasks.join(', ')+' '));
    toolbar.after(access,warning);
    for(const cell of host.querySelectorAll('tbody td')){
      if(!result.origin.columns[cell.cellIndex]?.writable)continue;
      cell.tabIndex=0;
      const edit=()=>open(offset+cell.parentElement.sectionRowIndex,cell.cellIndex);
      cell.ondblclick=edit;
      cell.onkeydown=event=>{if(event.key==='F2'){event.preventDefault();edit();}};
    }
  }

  function resultProfile(result) {
    if (!result.rows.length || result.affectedRows!=null || selectedProduct()?.nativeData) return;
    const hidden=new Set(result.redactedColumns??[]);
    const picker=node('select');
    picker.setAttribute('aria-label',t('sqlProfileColumn'));
    result.columns.forEach((name,index)=>{
      if (!hidden.has(index)) picker.add(new Option((index+1)+' · '+name,String(index)));
    });
    if (!picker.length) return;
    const panel=node('details',null,'sql-result-profile');
    const values=node('div',null,'detail-actions');
    values.setAttribute('role','status');
    function render(){
      values.replaceChildren();
      if (!panel.open) return;
      const column=Number(picker.value);
      const clipped=new Set((result.truncatedCells??[]).filter(c=>c.column===column).map(c=>c.row));
      let nulls=0,empty=0,longest=0;
      const distinct=new Set();
      result.rows.forEach((row,index)=>{
        if (clipped.has(index)) return;
        if (row[column]==null) { nulls++; return; }
        const text=String(row[column]);
        if (!text.length) empty++;
        distinct.add(text);
        let length=0;
        for (const character of text) length++;
        longest=Math.max(longest,length);
      });
      for(const [label,value] of [[t('sqlPageLoaded'),result.rows.length],['NULL',nulls],
          [t('sqlBlank'),empty],[t('sqlDistinct'),distinct.size],[t('sqlLongest'),longest],
          [t('sqlExcluded'),clipped.size]]) {
        const item=node('span',label+' · ','subtle');
        item.append(node('strong',String(value)));
        values.append(item);
      }
    }
    const summary=label('summary','sqlProfile');
    panel.append(summary);
    panel.ontoggle=()=>{
      if (!panel.open) { panel.replaceChildren(summary); return; }
      panel.append(picker,values,label('p','sqlSnapshot','subtle'));
      render();
    };
    picker.onchange=render;
    controls.results.append(panel);
  }

  function mountView(result,bindRows) {
    const host = node('div');
    const lifetime = new AbortController();
    // Page only within this response. Never re-run SQL or reorder the original row tickets.
    const pageSize=50;
    let offset=0;
    const pager=node('div',null,'sql-relation-actions');
    const range=node('span',null,'subtle');
    const previous=action(t('sqlPageBack'),()=>move(-pageSize));
    const next=action(t('sqlPageNext'),()=>move(pageSize));
    function move(delta){
      if(lifetime.signal.aborted || offset+delta<0 || offset+delta>=result.rows.length)return;
      offset+=delta;
      void view.update(result);
    }
    function page(model){
      const end=Math.min(model.rows.length,offset+pageSize);
      previous.disabled=offset===0;
      next.disabled=end===model.rows.length;
      range.textContent=t('sqlPageLoaded')+' '+(offset+1)+'–'+end+' / '+model.rows.length;
      return {...model,rows:model.rows.slice(offset,end),
        truncatedCells:(model.truncatedCells??[]).filter(cell=>cell.row>=offset && cell.row<end)
          .map(cell=>({...cell,row:cell.row-offset}))};
    }
    let revision = 0;
    const view = {
      async update(model) {
        const current = ++revision;
        const key = model.view ?? 'TABLE';
        let render;
        try { render = await loadView(key); }
        catch { render = null; }
        if (lifetime.signal.aborted || current !== revision) return;
        pager.hidden=key!=='TABLE'||model.rows.length<=pageSize;
        const visibleRows=pager.hidden?model:page(model);
        if (render) {
          host.replaceChildren(render(visibleRows,lifetime.signal));
          bindRows?.(host,offset);
          if (key==='TABLE' && model.references && model.origin && !model.origin.denial && !incompleteGrid(model))
            attachDraft(host,model,lifetime.signal,offset);
        }
        else {
          host.replaceChildren(label('p', 'sqlViewFallback', 'subtle'), grid(model.columns, visibleRows.rows, visibleRows));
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
        pager.remove();
        mountedViews.delete(view);
      }
    };
    const graph = result.columns.length===3 && result.columns.join(',')==='src,edge,dst'
      && !result.redactedColumns?.length && !result.truncatedCells?.length && result.rows.length<=100
      && result.rows.every(row=>row.length===3 && row.every(v=>typeof v==='string' && v.length && v.length<=128));
    if ((selectedProduct()?.nativeData || graph) && !result.references && result.rows.length) {
      const toolbar = node('div', null, 'detail-actions');
      const views=[['TABLE','sqlTableView']];
      if(selectedProduct()?.nativeData)views.push(['TREE','sqlTreeView']);
      if(graph)views.push(['GRAPH','sqlGraphView']);
      for (const [key, name] of views) {
        const control = label('button', name, 'quiet');
        control.type = 'button';
        control.addEventListener('click', () => view.update({...result,view:key}), {signal:lifetime.signal});
        toolbar.append(control);
      }
      controls.results.append(toolbar);
    }
    if(result.rows.length>pageSize){
      pager.dataset.resultPager='true';
      pager.hidden=true;
      pager.append(previous,range,next);
      controls.results.append(pager);
    }
    resultProfile(result);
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
    const ticket=generation;
    function control(name,run) {
      const item=label('button',name,'quiet');
      item.type='button';
      item.onclick=()=>{
        if(visible && generation===ticket && controls.results.contains(item))run();
      };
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
    for(const url of downloads)revokeDownload(url);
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
    stopObservation();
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
        writesAvailable() && (!administrator||native) ? connectionPages('/workspace-write-connections?limit=50', ticket) : {connections: []}
      ]);
      if (!visible || ticket !== generation) return;
      if (supported.status === 'rejected') throw supported.reason;
      products = new Map(supported.value.map(product => [product.id, product]));
      filePreviewRouting = queryPage.value?.filePreviewRouting === true;
      const entries = new Map();
      const unavailable = queryPage.value?.unavailable ?? [];
      for (const entry of queryPage.value?.connections ?? []) {
        if (native && !administrator) {
          if (!entry.nativeSql && !entry.messageCursor && !entry.streamCatalog && !entry.messageDirectory) {
            unavailable.push({...entry, reason:'NATIVE'});
            continue;
          }
          products.set(entry.product, entry);
        } else if (!administrator && !entry.nativeRead) products.set(entry.product, {nativeSql: true, nativeData: entry.filePreview, fileConnector: entry.filePreview});
        const product = entry.nativeRead ?? products.get(entry.product);
        const cursor = (native || entry.nativeRead) && product?.messageCursor;
        if(cursor || product?.streamCatalog || product?.messageDirectory){
          if((!entry.nativeRead && !entry.roles?.SOURCE) || entry.archivedAt)continue;
          if(!entry.nativeRead)products.set(entry.product,{...product,nativeData:true,messageCursor:cursor});
        }
        const query = Boolean(cursor || product && (product.messageDirectory || product.streamCatalog || product.nativeSql || product.connectionCatalogFormats?.length));
        const write = administrator && !entry.archivedAt && writesAvailable() && (entry.workspaceWrites
          ?? window.RivomeshLegacyJdbcProfiles?.[entry.product]?.workspace?.workspaceWrites) ? entry : undefined;
        if (query || write) entries.set(entry.id, {...entry, query, write});
      }
      for (const entry of writePage.value?.connections ?? []) {
        if(entry.scalarChanges){
          const existing=entries.get(entry.id);
          if(!existing&&!administrator)entries.set(entry.id,{...entry,query:false});
          else if(existing?.revision===entry.revision)existing.scalarChanges=true;
          continue;
        }
        if (administrator || entry.workspaceWrites === false || entry.problem) continue;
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
          const key=JSON.stringify([selected.id,selected.revision,workspaceRole(),selected.nativeRead?.version,draft.database??'',draft.executor??'']);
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
    mountScalarInbox();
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

  // A directory is optional. A failed metadata request must leave the cursor editor usable.
  function updateTopicActions() {
    for(const button of controls.tree.querySelectorAll('[data-topic-cursor]'))
      button.disabled=Boolean(controls.input.value||running);
  }

  function mountDirectory(ticket) {
    let target=controls.tree;
    const example=selectedProduct()?.messageCursor?.topic;
    if(selectedProduct()?.messageDirectory && example?.startsWith('persistent://')){
      const path=node('input'),wrap=node('label'),listing=node('div');
      path.placeholder='public/default';
      wrap.append(label('span','directoryPath'),path);
      const load=(kind,name)=>{
        if(!current(ticket)||!listing.isConnected)return;
        listing.replaceChildren();
        void browseDirectory(listing,ticket,kind,name);
      };
      const open=()=>{
        const name=path.value.trim();
        if(!name)return;
        load(name.startsWith('persistent://')?'TOPIC':name.includes('/')?'NAMESPACE':'TENANT',name);
      };
      path.addEventListener('keydown',e=>{if(e.key==='Enter'){e.preventDefault();open();}});
      controls.tree.append(wrap,action(t('directoryOpen'),open),action(t('directoryRoot'),()=>load('ROOT','')),listing);
      target=listing;
    }
    void browseDirectory(target,ticket);
  }

  // Scope samples to one mounted topic or group and one page. Offsets are 64-bit strings.
  const progressSamples=new WeakMap();
  const rateMetrics=[['endOffset','endRate'],['committedOffset','commitRate'],
    ['entriesRead','readRate'],['deliverySequence','deliveryRate']];
  function progressRates(parent,offset,group,sampled,items){
    const rates=new Map();
    if(!Number.isFinite(sampled))return rates;
    const pages=progressSamples.get(parent)??new Map();
    const previous=pages.get(offset);
    const millis=sampled-previous?.sampled;
    const values=new Map();
    for(const item of items){
      const metrics=rateMetrics.filter(([key])=>item.fields?.[key]!=null);
      if(!metrics.length)continue;
      values.set(item.name,item.fields);
      const prior=previous?.group===group?previous?.values.get(item.name):null;
      const rate=key=>{
        const current=item.fields[key],old=prior?.[key];
        if(!/^\d{1,20}$/.test(current))return current;
        if(!/^\d{1,20}$/.test(old)||!(millis>=1000&&millis<=60000))return 'WAIT_SAMPLE';
        const delta=BigInt(current)-BigInt(old);
        if(delta<0n)return 'WAIT_SAMPLE';
        const hundredths=(delta*100000n+BigInt(Math.floor(millis/2)))/BigInt(millis);
        return String(hundredths/100n)+'.'+String(hundredths%100n).padStart(2,'0');
      };
      rates.set(item,metrics.map(([key,label])=>[label,rate(key)]));
    }
    if(values.size){
      pages.delete(offset);
      pages.set(offset,{group,sampled,values});
      if(pages.size>10)pages.delete(pages.keys().next().value);
      progressSamples.set(parent,pages);
    }
    return rates;
  }

  function groupLookup(parent,ticket,name){
    const wrapper=node('div'),input=node('input'),result=node('div');
    input.maxLength=255;
    input.placeholder=t('groupName');
    input.setAttribute('aria-label',t('groupName'));
    const check=action(t('groupLookup'),()=>{
      const group=input.value;
      if(!current(ticket)||!wrapper.isConnected||!group.trim())return;
      result.replaceChildren();
      void browseDirectory(result,ticket,'TOPIC',name,0,group);
    });
    check.disabled=true;
    input.oninput=()=>{check.disabled=!input.value.trim();progressSamples.delete(result);result.replaceChildren();};
    input.onkeydown=e=>{if(e.key==='Enter'){e.preventDefault();check.click();}};
    wrapper.dataset.groupLookup='';
    wrapper.append(input,check,node('p',t('groupHint'),'subtle'),result);
    parent.append(wrapper);
  }

  // Each pull is a fresh authorized metadata request. No consumer or durable subscription.
  let observation=null;
  const stopObservation=()=>observation?.stop();

  function directoryMetric(key) {
    return !['version','node_status','connected','clean_start','connected_at','clientid','node','nl','rap','rh','address','routingType','brokerName','clusterName','type','vhost','auto_delete','internal','durable','routingKey','exchangeName','destinationName','destinationType'].includes(key);
  }
  function directoryValue(key,value) {
    const missing=directoryMetric(key)&&(value==null||value==='');
    const state=missing?'MISSING':value;
    const status=directoryMetric(key)&&['MISSING','FORBIDDEN','TIMEOUT','UNAVAILABLE','OUT_OF_RANGE','WAIT_SAMPLE'].includes(state);
    return {value:status?'—':String(value??'—'),quality:status?t('metric_'+state):null};
  }
  function directoryFailure(error) {
    if(error?.status===403||error?.code==='MESSAGE_DIRECTORY_AUTHORIZATION')return 'metric_FORBIDDEN';
    if(error?.code==='MESSAGE_DIRECTORY_TIMEOUT'||error?.name==='TimeoutError')return 'metric_TIMEOUT';
    return 'metric_UNAVAILABLE';
  }
  function metricUnit(key) {
    if(key==='storageBytes'||key==='message_bytes')return 'B';
    if(/^bytes.*PerSecond$/.test(key))return 'B/s';
    if(['commitRate','endRate'].includes(key))return 'offset/s';
    if(/Rate$|PerSecond$/.test(key))return '1/s';
    if(/Offset$|offsetLag/.test(key))return 'offset';
    if(/Id$|Sequence$|leader|statistics|ackFloor/.test(key))return '—';
    return '×1';
  }
  function observeButton(parent,ticket,body) {
    const view=node('div');
    let earliest=0;
    const button=action(t('observeStart'),()=>{
      if(observation?.button===button){stopObservation();return;}
      if(!current(ticket)||!button.isConnected||Date.now()<earliest)return;
      stopObservation();
      const controller=new AbortController();
      const path=route(selected.nativeRead?'query/native':'messages');
      const source=selected.product;
      let timer,deadline,last=-Infinity;
      const live=()=>current(ticket)&&button.isConnected&&!controller.signal.aborted;
      const stop=()=>{
        if(observation?.button!==button)return;
        observation=null;
        clearTimeout(timer);clearTimeout(deadline);
        observer.disconnect();
        controller.abort();view.replaceChildren();
        button.textContent=t('observeStart');
        if(earliest>Date.now()){
          button.disabled=true;
          setTimeout(()=>{button.disabled=false;},earliest-Date.now())?.unref?.();
        }
      };
      const observer=new MutationObserver(()=>{if(!live())stop();});
      observer.observe(controls.tree,{subtree:true,childList:true});
      window.addEventListener('pagehide',stop,{signal:controller.signal});
      window.addEventListener('offline',stop,{signal:controller.signal});
      controls.tree.addEventListener('toggle',()=>{
        if(button.closest('details:not([open])'))stop();
      },{capture:true,signal:controller.signal});
      document.addEventListener('visibilitychange',()=>{if(document.hidden)stop();},{signal:controller.signal});
      observation={stop,button};
      button.textContent=t('observeStop');
      const pull=async()=>{
        if(!live()||button.closest('details:not([open])'))return stop();
        earliest=Date.now()+10000;
        deadline=setTimeout(()=>{stop();view.append(label('p','metric_TIMEOUT','error'));},8000);
        try {
          const page=await bridge.resourceApi(path,{method:'POST',signal:controller.signal,
            headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},body:JSON.stringify(body)});
          if(!live())return stop();
          const sample=Date.parse(page.observedAt);
          if(!Number.isFinite(sample)||page.items.length>50)throw new Error();
          if(sample>last){
            last=sample;
            view.replaceChildren(node('p',source+' · '+body.resource.name+' · '+new Date(sample).toLocaleString(),'subtle'));
            const rates=progressRates(view,0,body.resource.consumerGroup,sample,page.items);
            const samples=[];
            for(const item of page.items){
              const fields=Object.entries(item.fields??{});
              if(fields.length>32)throw new Error();
              for(const [key,value] of [...fields,...(rates.get(item)??[])]){
                const point=directoryValue(key,value);
                if(!directoryMetric(key))continue;
                samples.push({id:JSON.stringify([item.kind,item.name,key]),series:item.name+' · '+t('metric_'+key),
                  value:point.value,unit:metricUnit(key),source,time:sample,
                  quality:point.quality??(Date.now()-sample>=60000?t('metric_stale'):'✓')});
              }
            }
            const output=node('div',null,'table-scroll');
            output.style.overflowX='auto';
            renderSamples(output,'POINT',{items:samples,gap:page.next!=null});
            view.append(output);
          }
          timer=setTimeout(pull,10000);
        } catch(error) {
          if(live()){stop();view.append(label('p',directoryFailure(error),'error'));}
        } finally {clearTimeout(deadline);}
      };
      void pull();
    });
    button.dataset.observeMetrics='';
    parent.append(button,view);
  }

  async function browseDirectory(parent,ticket,kind='ROOT',name='',offset=0,group=null) {
    const pending=label('p','pending','subtle');
    parent.append(pending);
    const live=()=>current(ticket)&&controls.tree.contains(pending);
    try {
      const progressEnabled=selected.nativeRead?.groupProgress||selected.groupProgress;
      const streams=selectedProduct()?.streamCatalog && kind==='ROOT';
      const body=streams?{revision:selected.revision,after:offset||null}:{revision:selected.revision,resource:{kind,name,offset}};
      if(group!==null)body.resource.consumerGroup=group;
      if(selected.nativeRead)body.accessVersion=selected.nativeRead.version;
      const page=await api(route(selected.nativeRead?'query/native':'messages'),{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
        body:JSON.stringify(body)});
      if(!live())return;
      pending.remove();
      if(!offset) {
        const refresh=action(t('sqlRefresh'),()=>{
          if(!current(ticket))return;
          parent.replaceChildren();
          void browseDirectory(parent,ticket,kind,name,0,group);
        });
        if(kind==='TOPIC' && group===null && progressEnabled)
          groupLookup(parent,ticket,name);
        if((kind==='TOPIC' || kind==='STREAM') && group===null && selectedProduct()?.messageCursor) {
          const fill=action(t('directory_cursor'),()=>{
            if(!current(ticket)||running||controls.input.value)return;
            controls.input.value=JSON.stringify({...selectedProduct().messageCursor,topic:name},null,2);
            controls.input.dispatchEvent(new Event('input',{bubbles:true}));
            controls.input.focus();
          });
          fill.dataset.topicCursor='true';
          fill.disabled=Boolean(controls.input.value||running);
          parent.append(fill);
        }
        if((kind==='STREAM'||kind==='TOPIC'&&group===null&&inspectorGrant?.publishPartition)&&!publishHost.hidden){
          parent.append(action(t('streamPublish'),()=>{
            const panel=publishHost.querySelector('details'),input=panel?.querySelector('input');
            if(!input || !current(ticket))return;
            panel.open=true;
            if(!input.value){input.value=name;input.dispatchEvent(new Event('input'));}
            input.focus();
          }));
        }
        parent.append(refresh);
        if(!streams && page.items.some(item=>Object.keys(item.fields??{}).some(directoryMetric)))
          observeButton(parent,ticket,body);
      }
      const sampled=new Date(page.observedAt);
      const rates=progressRates(parent,offset,group,sampled.getTime(),page.items);
      const stamp=node('p',t('metric_sample')+' · '+sampled.toLocaleString(),'subtle');
      parent.append(stamp);
      const age=Date.now()-sampled.getTime();
      const expire=()=>{
        if(current(ticket)&&controls.tree.contains(stamp))stamp.append(node('span',' · '+t('metric_stale'),'warning'));
      };
      if(age>=60000)expire();
      else if(Number.isFinite(age))setTimeout(expire,Math.min(60000,60000-age))?.unref?.();
      for(const entry of page.items){
        const item=streams?{...entry,kind:'STREAM',expandable:true}:entry;
        if(item.kind==='STREAM_LOOKUP'||item.kind==='QUEUE_LOOKUP'){
          const queue=item.kind==='QUEUE_LOOKUP';
          const input=node('input'),result=node('div'),wrap=node('label');
          input.maxLength=queue?48:255;
          input.dataset[queue?'queueLookup':'streamLookup']='true';
          wrap.append(label('span',queue?'directoryQueueLookup':'directoryLookup'),input);
          const inspect=()=>{
            if(!current(ticket)||!input.isConnected||!input.value.trim())return;
            result.replaceChildren();
            void browseDirectory(result,ticket,queue?'QUEUE':'STREAM',input.value.trim());
          };
          input.addEventListener('keydown',event=>{
            if(event.key==='Enter'){event.preventDefault();inspect();}
          });
          parent.append(wrap,action(t(queue?'directoryQueueRead':'directoryRead'),inspect),result);
          continue;
        }
        if(streams && !progressEnabled) {
          const row=node('p',t('directory_STREAM')+' · '+item.name);
          row.dataset.sqlItem=item.name;
          row.dataset.sqlName=item.name;
          parent.append(row);
          continue;
        }
        const branch=node('details',null,'sql-tree-branch');
        const title=node('summary',null,'sql-tree-heading');
        const content=node('div',null,'sql-tree-content');
        branch.dataset.sqlName=item.name;
        title.append(node('span',t('directory_'+item.kind)+' · '+item.name));
        title.title=item.name;
        branch.append(title,content);
        parent.append(branch);
        if(item.expandable) {
          const children=node('div');
          branch.addEventListener('toggle',()=>{
            if(branch.open&&current(ticket)&&!children.childElementCount)
              void browseDirectory(children,ticket,item.kind,item.name);
          });
          branch.append(children);
        }
        if(!item.expandable || Object.keys(item.fields??{}).length) {
          const rows=[...Object.entries(item.fields),...(rates.get(item)??[])];
          for(const [key,value] of rows){
            const point=directoryValue(key,value);
            const unit=directoryMetric(key)?metricUnit(key):'—';
            const caption=t('metric_'+key);
            const formatted=point.quality??(point.value+(['—','×1'].includes(unit)||caption.endsWith(' ('+unit+')')?'':' '+unit));
            content.append(node('p',(caption==='metric_'+key?key:caption)+' · '+formatted,'subtle'));
          }
          branch.open=group!==null || kind==='TOPIC'&&item.kind==='TOPIC' || kind==='STREAM'&&item.kind==='STREAM' || kind==='QUEUE'&&item.kind==='QUEUE';
        }
      }
      if(!page.items.length)parent.append(label('p','sqlEmpty','subtle'));
      if(streams ? page.next && page.next!==offset : Number.isInteger(page.next)&&page.next>offset){
        const more=action(t('sqlMore'),()=>{
          if(!current(ticket))return;
          more.remove();
          void browseDirectory(parent,ticket,kind,name,page.next,group);
        });
        parent.append(more);
      }
      filterTree();
    } catch(error) {
      if(!live())return;
      const retry=node('div');
      retry.append(node('p',error.code?.startsWith('MESSAGE_DIRECTORY_')?t(error.code):error.message,'error'),action(t('sqlRetryMetadata'),()=>{
        if(!current(ticket))return;
        if(!offset)parent.replaceChildren();
        else retry.remove();
        void browseDirectory(parent,ticket,kind,name,offset,group);
      }));
      pending.replaceWith(retry);
    }
  }

  async function refreshCatalog() {
    completion.hide();
    rememberDraft();
    draftKey=null;
    stopObservation();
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
    closeBrowser?.();closeBrowser=null;
    browserTools.replaceChildren();publishHost.replaceChildren();publishHost.hidden=true;
    controls.tree.replaceChildren();
    const productId=selected?.product;
    const loader=window.RivomeshWorkspaceViews?.get(productId);
    if(loader && !nativeEditor()){
      catalogLoading=true;
      renderControls();
      try {
        const factory=await loader();
        if(!current(ticket))return;
        nativeEditors.set(productId,factory(viewHost));
      } catch {
        if(!current(ticket))return;
        controls.tree.replaceChildren(action(t('sqlRetryView'),()=>void refreshCatalog()));
        catalogLoading=false;
        renderControls();
        return;
      }
    }
    inspectorGrant=selected?.nativeRead??selected?.inspectorGrant;
    if((nativeEditor()?.keyBrowser || nativeEditor()?.configureReplacement || (selectedProduct()?.streamCatalog || selectedProduct()?.messageDirectory) && selected?.scalarChanges)&&!inspectorGrant){
      // The native catalog alone never confers a mutation grant.
      const id=selected.id,revision=selected.revision;
      try{
        const grants=await connectionPages('/query-connections?limit=20',generation);
        if(!current(ticket))return;
        inspectorGrant=grants.connections.find(entry=>entry.id===id&&entry.revision===revision)?.nativeRead;
      }catch{if(!current(ticket))return;}
    }
    if(inspectorGrant?.replacementPreview && nativeEditor()?.configureReplacement){
      publishHost.hidden=false;
      publishHost.append(replacementPreview({revision:selected.revision,accessVersion:inspectorGrant.version}));
    }
    if(inspectorGrant?.publishPreview && selected?.scalarChanges){
      publishHost.hidden=false;
      publishHost.append(replacementPreview({revision:selected.revision,accessVersion:inspectorGrant.version},false,[],true));
    }
    if(inspectorGrant?.offsetPreview && selected?.scalarChanges){
      publishHost.hidden=false;
      publishHost.append(offsetPreview({revision:selected.revision,accessVersion:inspectorGrant.version}));
    }
    const cursor=selectedProduct()?.messageCursor;
    const streams=selectedProduct()?.streamCatalog;
    catalogLoading = Boolean(!nativeEditor() && !selected?.nativeRead && !streams && !cursor && !selectedProduct()?.messageDirectory && selected?.query && workspaceRole());
    renderControls();
    if (!catalogLoading) {
      bindDraft();
      if(nativeEditor() && (selected?.query || selected?.nativeRead))nativeEditor().browse(controls.tree,
        selected.nativeRead?.readSurfaces ?? selected.readSurfaces ?? []);
      else if(streams || selectedProduct()?.messageDirectory)mountDirectory(ticket);
      else if(cursor)controls.tree.append(node('pre',JSON.stringify(cursor,null,2),'subtle'));
      else if (selected?.nativeRead)controls.tree.append(node('p',controls.input.placeholder || t('dataWorkspaceReadOnly'),'subtle'));
      else if (selected?.queryError) controls.tree.append(node('p', selected.queryError.message, 'error'));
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
          appendFileChoices(controls.tree,file);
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

  function appendFileChoices(parent,file) {
    const quoted = '"' + file.replaceAll('"', '""') + '"';
    const fill = prefix => {
      controls.input.value = prefix + quoted;
      controls.input.dispatchEvent(new Event('input'));
      controls.input.focus();
    };
    parent.append(action(file, () => fill('SELECT * FROM ')),
      action(t('sqlFileDescribe'), () => fill('DESCRIBE ')));
    if(/^[a-z][a-z0-9_]*__part_[a-z0-9_]+$/.test(file))
      parent.append(action(t('sqlFilePartitions'), () => fill('SHOW PARTITIONS FROM ')));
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
        if (selectedProduct()?.fileConnector) {
          if (!content.childElementCount) appendFileChoices(content,scope.table);
          return;
        }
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

  function openCursorForm(example){
    if(cellDialog?.open || !selected || running || !visible)return;
    const key=draftKey, ticket=generation;
    let initial=example;
    try{
      const input=JSON.parse(controls.input.value);
      if(typeof input?.topic==='string' && typeof input.position==='string')initial=input;
    }catch{/* A separate query must not overwrite an unfinished editor draft. */}
    const dialog=node('dialog',null,'sql-cell-dialog');
    const title=node('h2',t('cursorForm')+' · '+selected.name);
    dialog.setAttribute('aria-label',title.textContent);
    const close=action(t('sqlCellClose'),()=>dialog.close());
    const form=node('form'),footer=node('div');
    function field(name,labelKey,maxLength){
      const label=node('label',t(labelKey)),input=node('input');
      input.name=name;
      input.required=true;
      input.maxLength=maxLength;
      input.value=String(initial[name]??example[name]??'');
      label.append(input);
      form.append(label);
      return input;
    }
    const topic=field('topic','cursorTopic',512),partition=field('partition','cursorPartition',10);
    const position=field('position','cursorPosition',256),limit=field('limit','cursorLimit',2);
    partition.inputMode=limit.inputMode='numeric';
    const sample=node('input'),sampleLabel=node('label');
    sample.name='maskedSample';sample.type='checkbox';
    sampleLabel.append(sample,t('maskedSample'));
    form.append(sampleLabel);
    const error=node('p','','error');
    error.setAttribute('role','alert');
    form.append(error);
    const run=action(t('dataWorkspaceRun'),()=>form.requestSubmit());
    footer.append(run);
    form.onsubmit=event=>{
      event.preventDefault();
      if(!dialog.open || !visible || ticket!==generation || key!==draftKey || running)return;
      if(!topic.value.trim() || !position.value.trim() || !/^\d{1,10}$/.test(partition.value)
          || Number(partition.value)>2147483647 || !/^\d{1,2}$/.test(limit.value)
          || Number(limit.value)<1 || Number(limit.value)>25){
        error.textContent=t('MESSAGE_CURSOR_INVALID');return;
      }
      const cursor={topic:topic.value.trim(),partition:Number(partition.value),
        position:position.value.trim(),limit:Number(limit.value)};
      dialog.close();
      void execute(false,false,null,JSON.stringify(cursor),sample.checked);
    };
    bridge.layoutDialog(dialog,title,close,[node('p',t('messageCursorHelp'),'subtle'),form],footer);
    cellDialog=dialog;
    dialog.addEventListener('close',()=>{if(cellDialog===dialog)cellDialog=null;dialog.remove();},{once:true});
    document.body.append(dialog);
    bridge.showManagedDialog(dialog);
  }

  async function openDatabaseGrants(){
    if(cellDialog?.open || !selected)return;
    const database=controls.database.value,revision=selected.revision,path=route('write-database');
    const dialog=node('dialog',null,'sql-cell-dialog');
    const title=node('h2',t('dbGrantTitle')+' · '+selected.name+' / '+database);
    dialog.setAttribute('aria-label',title.textContent);
    const close=action(t('sqlCellClose'),()=>dialog.close());
    const form=node('div'),footer=node('div'),notice=node('p',t('dbGrantHelp'),'subtle');
    form.dataset.databaseGrants='';
    notice.setAttribute('role','status');
    bridge.layoutDialog(dialog,title,close,[notice,form],footer);
    cellDialog=dialog;
    dialog.addEventListener('close',()=>{if(cellDialog===dialog)cellDialog=null;dialog.remove();},{once:true});
    document.body.append(dialog);
    bridge.showManagedDialog(dialog);
    const current=()=>dialog.open && visible && selected?.revision===revision && controls.database.value===database
      && path===route('write-database');
    try{
      const access=await api(path+'?'+new URLSearchParams({revision,database}));
      if(!current())return;
      const inputs=new Map();
      for(const [name,key] of [['submit','dbGrantSubmit'],['approve','dbGrantApprove'],['direct','dbGrantDirect']]){
        const label=node('label',t(key)),field=node('input');
        field.name=name;
        field.autocomplete='off';
        field.value=(access.rights?.[name]||[]).join(', ');
        inputs.set(name,field);
        label.append(field);
        form.append(label);
      }
      const submit=async method=>{
        if(!current())return;
        const body={expectedRevision:revision,
          expectedGrantRevision:access.revision??null,database};
        if(method==='PUT')body.rights=Object.fromEntries([...inputs].map(([name,field])=>
          [name,field.value.split(',').map(v=>v.trim()).filter(Boolean)]));
        for(const control of dialog.querySelectorAll('input,button'))if(control!==close)control.disabled=true;
        try{
          await api(path,{method,headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},body:JSON.stringify(body)});
          if(current())dialog.close();
        }catch{notice.textContent=t('dbGrantError');}
      };
      const save=action(t('dbGrantSave'),()=>submit('PUT'));
      save.dataset.grantSave='';
      footer.append(save);
      if(access.revision){
        const revoke=action(t('dbGrantRevoke'),()=>{
          revoke.textContent=t('dbGrantConfirm');
          revoke.onclick=()=>submit('DELETE');
        });
        footer.append(revoke);
      }
    }catch{notice.textContent=t('dbGrantError');}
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

  // Use the resolved relation and dialect. Building a projection never changes or runs the editor draft.
  function projectionTools(table,columns,target) {
    const panel=node('div',null,'sql-relation-actions');
    const output=node('code');
    const buttons=action(t('sqlCopyProjection'),()=>void copy(output.textContent));
    const count=action(t('sqlCopyCount'),()=>void copy('SELECT COUNT(*) FROM '+target));
    const options=[];
    const refresh=()=>{
      const names=options.filter(item=>item.box.checked).map(item=>item.identifier);
      buttons.disabled=!names.length;
      output.textContent=names.length?'SELECT '+names.join(', ')+' FROM '+target:'';
    };
    table.tHead.rows[0].prepend(node('th',t('sqlProjection')));
    columns.forEach((column,index)=>{
      const cell=node('td');
      if(column.queryable!==false && column.name) {
        const box=node('input');
        box.type='checkbox';
        box.setAttribute('aria-label',t('sqlProjection')+' · '+column.name);
        box.onchange=refresh;
        options.push({box,identifier:quote(column.name)});
        cell.append(box);
      }
      table.tBodies[0].rows[index].prepend(cell);
    });
    panel.append(buttons,count,output);
    refresh();
    return panel;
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
      const table=grid(fields.map(([key]) => t(key)), relation.columns.map(column =>
        fields.map(([, property]) => metadataCell(column[property]))));
      const body=node('div');
      if(!restricted() && currentScope && selectedProduct()?.nativeSql
          && !selectedProduct()?.nativeData) {
        body.append(projectionTools(table.querySelector('table'),relation.columns,qualifiedObject()));
      }
      if(restricted() && queryProfile?.tablePageSize && queryFields().length
          && [currentScope.schema,currentScope.table].every(name=>/^[a-z_][a-z0-9_]{0,62}$/.test(name))){
        const tableScope={schema:currentScope.schema,table:currentScope.table,catalog:currentScope.catalog};
        const browse=action(t('sqlBrowseTable'),()=>void execute(false,false,tableScope));
        browse.dataset.browseTable='true';
        body.append(browse);
      }
      body.append(table);
      controls.relation.append(propertySection('columns', t('sqlFields') + ' · ' + relation.columns.length,body,open));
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
    const list=controls.tree.querySelector('.kv-list');
    if(list)list.closest('.kv-directory').scrollTop=0;
    const filter = controls.filter.value.trim().toLowerCase();
    controls.tree.querySelector('.sql-no-matches')?.remove();
    if (!filter) {
      for (const item of controls.tree.querySelectorAll('[data-sql-name][hidden], [data-sql-item][hidden]')) item.hidden = false;
      return;
    }
    // Visit each loaded node once, including closed tables with no loaded children.
    const visibleParents = new Set();
    const items = controls.tree.querySelectorAll('.sql-tree-branch, [data-sql-item]');
    let found = false;
    for (let index=items.length-1;index>=0;index--) {
      const item=items[index];
      const parent=item.parentElement.closest('.sql-tree-branch');
      const matches=String(item.dataset.sqlName || item.dataset.sqlItem || '').toLowerCase().includes(filter);
      const visible=matches || visibleParents.has(item)
        || (item.hasAttribute('data-sql-item') && Boolean(parent?.dataset.sqlName?.toLowerCase().includes(filter)));
      if(item.hidden===visible)item.hidden=!visible;
      if(visible){
        found=true;
        if(parent)visibleParents.add(parent);
      }
    }
    if(items.length && !found)(list||controls.tree).append(label('p','sqlNoMatches','subtle sql-no-matches'));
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
      .slice(0, Number.isInteger(queryProfile?.maxColumns) ? Math.min(32, Math.max(0, queryProfile.maxColumns)) : 12)
      .map(column => column.name);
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

  async function execute(currentOnly=false,estimate=false,browse=null,nativeQuery=null,maskedSample=false) {
    if (!visible || running || !selected || controls.execute.disabled) return;
    if(browse && (!restricted() || selected.nativeRead || restrictedFile() || controls.database.value!==browse.catalog))return;
    const selection=controls.input.value.slice(controls.input.selectionStart,controls.input.selectionEnd);
    const inSql=!selectedProduct()?.nativeData;
    const source=selection||(currentOnly&&inSql
      ?sqlEditor.currentStatement(controls.input.value,controls.input.selectionStart,editorOptions())
      :controls.input.value);
    const sql=nativeQuery??(browse ? 'SELECT' : source.trim());
    if(!sql){
      if(currentOnly&&controls.input.value.trim())controls.error.textContent=t('sqlSelectStatement');
      controls.input.focus();return;
    }
    if(!inSql && nativeEditor()?.draftCommand?.(sql,controls.error))return;
    if(inSql&&sqlEditor.hasClientCommands(sql,editorOptions())){
      controls.error.textContent=t('sqlClientCommand');
      controls.input.focus();return;
    }
    const ticket = generation;
    const tokens = inSql ? sqlEditor.lex(sql, editorOptions()).tokens.filter(token => !['space', 'comment'].includes(token.kind)) : [];
    const command = tokens[0]?.value.toUpperCase();
    if(estimate && ($('sql-estimate').hidden || command!=='SELECT')){
      controls.error.textContent=t('sqlEstimateHelp');
      return;
    }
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
    if (!selected.query || restricted() && !selected.nativeRead && !(restrictedFile() ? fileCatalogReady : queryProfile)) {
      controls.error.textContent = t('writingQueryUnavailable');
      return;
    }
    showChangeReceipt();
    const normalized=nativeEditor()?.normalize(sql)??sql;
    const editor=nativeEditor();
    const queryText=editor?.scopeQuery ? editor.scopeQuery(normalized,controls.database.value) : normalized;
    if(queryText==null){controls.error.textContent=t(editor.scopeError);return;}
    const payload = {revision: selected.revision, role: workspaceRole(), sql:queryText, limit: 200};
    if(estimate)payload.estimate=true;
    if (controls.database.value && !nativeEditor()?.scopeQuery) payload.database = controls.database.value;
    const readOnly = restricted() && !selected.nativeRead;
    let body;
    const filePreview = restrictedFile();
    const messages = selectedProduct()?.messageCursor;
    const binding={revision:selected.revision,accessVersion:selected.nativeRead?.version};
    if (messages) {
      try { body=JSON.stringify({...binding,cursor:JSON.parse(sql),sample:maskedSample?"MASKED":undefined}); }
      catch { controls.error.textContent=t('MESSAGE_CURSOR_INVALID');return; }
    } else if (selected.nativeRead) {
      if(!selected.nativeRead.nativeSql)return;
      body=JSON.stringify({...binding,query:queryText});
    } else if (filePreview) {
      const executor = filePreviewRouting ? controls.fileExecutor.value || undefined : undefined;
      body = JSON.stringify({revision: selected.revision, sql, executor});
    } else if (readOnly) {
      const parameters = browse ? '[]' : $('sql-parameters').value.trim() || '[]';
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
      if(browse){
        const page=browse.pageToken ? {pageToken:browse.pageToken,start:browse.start} : {queryId};
        body=JSON.stringify({expectedRevision:selected.revision,...selection,schema:browse.schema,table:browse.table,...page});
        if(browse.pageToken)execution=null;
      }else{
      const query = JSON.stringify({expectedRevision: selected.revision, ...selection, queryId, sql, limit: queryProfile.maxRows ?? 32});
      body = query.slice(0, -1) + ',"parameters":' + parameters + '}';
      }
    } else if(selectedProduct()?.nativeSqlCancel){
      payload.executionId=bridge.requestId();
      execution={id:payload.executionId,route:route('sql')+'/cancel',cancelling:false};
    }
    if(editor?.keyBrowser && typeof AbortSignal.any==='function')execution={controller:new AbortController()};
    const activeExecution=execution;
    running = true;
    clearResult(true);
    $('sql-results-panel').hidden = false;
    renderControls();
    setLabel($('sql-elapsed'), 'sqlResultWaiting');
    try {
      const started = performance.now();
      const result = await api(route(selected.nativeRead ? 'query/native' : messages ? 'messages' : filePreview ? 'file-preview' : readOnly ? 'query' : 'sql'), {method: 'POST', headers: {
        'Content-Type': 'application/json', 'X-Request-ID': bridge.requestId()
      }, signal:activeExecution?.controller?.signal,body: body ?? JSON.stringify(payload)});
      if (!visible || ticket !== generation) return;
      const output = filePreview ? {elapsedMillis: Math.round(performance.now() - started), results: [result]} : readOnly ? {elapsedMillis: Math.round(performance.now() - started),
        results: [{...result, columns: result.columns.map(column => column.name),
          redactedColumns: result.columns.flatMap((column, index) => column.redacted ? [index] : [])}]} : result;
      $('sql-elapsed').textContent = window.RivomeshConnectionMetrics?.formatQuantity(output.elapsedMillis, 'milliseconds')
        ?? output.elapsedMillis + ' ms';
      const scope = [selected.name, selected.username, nativeEditor()?.scopeQuery ? controls.database.value : payload.database,
        filePreview && filePreviewRouting ? (result.executorNodeId || controls.fileExecutor.value) : ''].filter(Boolean).join(' · ');
      controls.results.append(node('p', t('sqlResultsScope') + ' · ' + scope, 'subtle sql-result-scope'));
      nativeEditor()?.result(queryText,output.results[0]);
      if (selected.nativeRead?.replacementPreview && !nativeEditor()?.configureReplacement && !controls.database.value) controls.results.append(replacementPreview(binding));
      if (selected.nativeRead?.memberPreview && !controls.database.value) controls.results.append(
        replacementPreview(binding,true,nativeEditor()?.editableMembers?.(queryText,output.results[0])));
      if (output.automaticLimit != null)
        controls.results.append(node('p', t('sqlAutomaticLimit') + ' · ' + output.automaticLimit, 'subtle'));
      if (!output.results.length) controls.results.append(label('p', 'sqlNoResults', 'subtle'));
      if(browse){
        controls.results.append(node('p',t('sqlPageProjection')+' · '+queryProfile.maxColumns,'subtle'));
        if(result.moreRows)controls.results.append(label('p','sqlBeyondPage','subtle'));
        if(result.clipped)controls.results.append(label('p','sqlPageClipped','subtle'));
        if(result.pageToken){
          const pager=node('div',null,'sql-relation-actions');
          const go=start=>{if(ticket===generation && pager.isConnected)
            void execute(false,false,{...browse,pageToken:result.pageToken,start});};
          const back=action(t('sqlPageBack'),()=>go(result.start-queryProfile.tablePageSize));
          const next=action(t('sqlPageNext'),()=>go(result.start+queryProfile.tablePageSize));
          back.disabled=!result.start;
          next.disabled=result.start+result.rows.length>=result.totalLoaded;
          pager.dataset.serverPage='true';
          pager.append(back,node('span',t('sqlPageLoaded')+' '+(result.start+1)+'–'+
            (result.start+result.rows.length)+' / '+result.totalLoaded,'subtle'),next);
          controls.results.append(pager);
        }
      }
      const tables=output.results.filter(r=>r.affectedRows==null && r.columns?.length);
      if(!nativeEditor() && tables.length && !tables.some(r=>r.references) && !filePreview && !messages){
        const reasons=new Set((output.editActions??[]).map(item=>item.denial));
        const partial=tables.some(incompleteGrid);
        const origin=tables[0].origin;
        const message=reasons.has('RESOURCE') || reasons.has('IDENTITY') ? 'sqlResultNoGrant'
          : partial ? 'sqlGridPartial'
          : origin?.denial==='PRIMARY_KEY' ? 'sqlResultNoKey'
          : origin?.denial==='UNSUPPORTED_COLUMN' ? 'sqlGridColumn'
          : origin?.denial==='UNSUPPORTED_TABLE' ? 'sqlGridStructure'
          : origin?.denial==='PROJECTION' ? 'sqlGridProjection'
          : origin?.denial==='INCOMPLETE_ROW' ? 'sqlGridIncomplete'
          : origin?.denial==='UNSUPPORTED_SELECT' ? 'sqlGridShape'
          : origin?.denial ? 'sqlGridOrigin'
          : origin && !readOnly && !payload.database ? 'sqlGridDatabase'
          : reasons.has('OBJECT') ? 'sqlResultNoKey'
          : readOnly && !selected.write ? 'sqlResultNoGrant'
          : !output.editActions?.length && !origin ? 'sqlGridUnsupported' : 'sqlResultUnavailable';
        const notice=label('p',message,'subtle');
        controls.results.append(notice);
        if(message==='sqlGridColumn' && origin.unsupportedColumn)
          controls.results.append(node('code',origin.unsupportedColumn));
      }
      const renders = [];
      for (const result of output.results) {
        if (result.affectedRows != null) controls.results.append(node('p', t('sqlAffected') + ' · ' + result.affectedRows));
        else {
          if(result.redactedColumns?.length){
            const masked=new Set(result.redactedColumns);
            result.rows=result.rows.map(row=>row.map((value,i)=>masked.has(i)?t('queryWorkspaceRedacted'):value));
          }
          renders.push(mountView(result,output.results.length===1 && !controls.database.value
            ? (host,offset)=>nativeEditor()?.bindRows?.(host,offset,queryText,result,controls.results) : null));
          if(output.results.length===1 && !output.moreResults && !filePreview)comparison(result);
          if(result.columns.length){
            const download=action(t('sqlExportCsv'),()=>{
              if(visible && ticket===generation && controls.results.contains(download))
                exportCsv(result.columns,result.rows);
            });
            controls.results.append(download);
          }
        }
        if (result.truncatedCells?.length) controls.results.append(label('p','sqlPageClipped','subtle'));
        if (!browse && result.truncated) controls.results.append(label('p', result.moreRows?'sqlBeyondPage':'sqlTruncated', 'subtle'));
      }
      if (output.moreResults) controls.results.append(label('p', 'sqlTruncated', 'subtle'));
      await Promise.all(renders);
    } catch (error) {
      if (!visible || ticket !== generation) return;
      $('sql-elapsed').textContent = '';
      $('sql-results-panel').hidden = true;
      controls.error.textContent = activeExecution?.controller?.signal.aborted?'':[error.message, error.detail].filter(Boolean).join(' ');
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
    if (!visible) {browserTools.replaceChildren();publishHost.replaceChildren();publishHost.hidden=true;scalarInbox.replaceChildren();scalarInbox.hidden=true;}
    if (value) void refreshDirectory();
    else {
      stopObservation();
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
    mountScalarInbox();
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
    $('sql-estimate').hidden=true;
    renderFavorites();
    renderHighlight();
    closeBrowser?.();closeBrowser=null;
    browserTools.replaceChildren();publishHost.replaceChildren();publishHost.hidden=true;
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
    if(attempt.controller){attempt.controller.abort();return;}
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
  $('sql-estimate').onclick=()=>void execute(true,true);
  const completion=sqlEditor.attachCompletion(controls.input,$('sql-completions'),{
    enabled:()=>visible&&Boolean(selected)&&!controls.execute.disabled&&
      (Boolean(nativeEditor()?.completionRange)||!$('sql-format').hidden),
    options:editorOptions,
    rangeFor:(...args)=>nativeEditor()?.completionRange
      ? nativeEditor().completionRange(...args) : sqlEditor.completionRange(...args),
    choices:(...args)=>nativeEditor()?.completionChoices
      ? nativeEditor().completionChoices(...args) : completionChoices(...args)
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
    updateTopicActions();
    $('sql-parameters-field').hidden = !restricted() || Boolean(selected?.nativeRead) || !controls.input.value.includes('?') && !$('sql-parameters').value;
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
    blur:()=>{stopObservation();completion.hide();cellDialog?.close();}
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
