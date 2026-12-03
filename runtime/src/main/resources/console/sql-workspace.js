(() => {
  'use strict';
  const bridge = window.RivomeshConfiguration;
  if (!bridge) return;
  const {api, can, t} = bridge;
  const $ = id => document.getElementById(id);
  const dataOperations = {
    REDIS: '{ "operation": "scan", "cursor": "0" }',
    MONGODB: '{ "operation": "collections" }',
    HBASE: '{ "operation": "tables" }',
    OPENSEARCH: '{ "operation": "indices" }',
    QDRANT: '{ "operation": "collections" }',
    PARQUET: '{ "operation": "files" }'
  };
  const databaseQualified = new Set(['MYSQL', 'POLARDB', 'MARIADB', 'PERCONA_SERVER', 'TIDB', 'OCEANBASE', 'DORIS', 'GBASE_8A', 'CLICKHOUSE', 'HIVE', 'STARROCKS']);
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
    sqlMore: '加载更多', sqlNoConnections: '没有已保存且支持 SQL 或结构浏览的数据库连接。',
    sqlManageConnections: '前往连接',
    sqlDefaultDatabase: '连接默认数据库', sqlNoResults: '执行完成，未返回结果。',
    sqlAffected: '受影响行数', sqlTruncated: '仅显示部分结果', sqlCatalogOnly: '此产品支持结构浏览。',
    sqlNativeMode: '使用所选数据库账号执行。每次执行使用新会话，变更由数据库提交。',
    sqlResultWaiting: '执行中…', sqlName: '名称', sqlType: '类型', sqlNullable: '可为空',
    sqlDefault: '默认值', sqlComment: '注释', sqlViewDefinition: '视图定义',
    sqlRoleSource: '源端账号', sqlRoleSink: '目标端账号', sqlRoleSql: 'SQL 工作区账号',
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
    sqlMore: 'Load more', sqlNoConnections: 'No saved database connections support SQL or catalog browsing.',
    sqlManageConnections: 'Open Connections',
    sqlDefaultDatabase: 'Connection default', sqlNoResults: 'Execution completed without a result set.',
    sqlAffected: 'Affected rows', sqlTruncated: 'Only part of the result is shown', sqlCatalogOnly: 'Catalog browsing is available for this product.',
    sqlNativeMode: 'Runs as the selected database account. Each execution opens a session and the database commits changes.',
    sqlResultWaiting: 'Running…', sqlName: 'Name', sqlType: 'Type', sqlNullable: 'Nullable',
    sqlDefault: 'Default', sqlComment: 'Comment', sqlViewDefinition: 'View definition',
    sqlRoleSource: 'Source account', sqlRoleSink: 'Destination account', sqlRoleSql: 'SQL workspace account',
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
    sqlSearchConnections:'搜索已保存的连接', sqlNoMatchingConnections:'没有匹配的数据库连接。',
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
    sqlSearchConnections:'Search saved connections', sqlNoMatchingConnections:'No database connections match.',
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

  let visible = false;
  let directory = new Map();
  let products = new Map();
  let selected = null;
  let targetId = '';
  let currentScope = null;
  let currentRelation = null;
  let databasePin = '';
  let generation = 0;
  let catalogGeneration = 0;
  let detailGeneration = 0;
  let running = false;
  let directoryLoading = false;
  let catalogLoading = false;
  let cellDialog = null;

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

  bridge.register({
    mongoSourceRequirements:'从 MongoDB 副本集选择集合。目标使用 PostgreSQL，文档以扩展 JSON 保存。增量要求 MongoDB 8.0，并为每个集合启用变更前后镜像。',
    MONGODB_SOURCE_EXPLICIT_COLLECTIONS_REQUIRED:'请使用连接内的数据库并至少选择一个集合。',
    MONGODB_SOURCE_REPLICA_SET_REQUIRED:'请使用 MongoDB 5.0 或更高版本的副本集连接。',
    MONGODB_CDC_REPLICA_SET_8_REQUIRED:'增量需要 MongoDB 8.0 副本集，请使用副本集主节点可达的连接地址。',
    MONGODB_CDC_PRIMARY_UNAVAILABLE:'当前连接没有到达副本集主节点，请检查连接地址和主节点可达性。',
    MONGODB_SOURCE_BASELINE_REQUIRED:'请先选择「全量和增量」，任务会在一致性全量完成后衔接增量。',
    MONGODB_CDC_TRANSACTION_LIMIT:'已提交的源事务超过采集限制。请保留当前日志与位点，并用新的全量基线恢复。',
    MONGODB_CDC_IMAGES_REQUIRED:'请让 MongoDB 管理员为每个选中的集合开启 changeStreamPreAndPostImages，再重新检查连接。',
    MONGODB_CDC_DOCUMENT_IMAGE_UNAVAILABLE:'变更前或变更后的文档镜像已不可用。请核对镜像保留时间，并使用新的全量基线恢复。',
    MONGODB_CDC_COLLECTION_OPTIONS_CHANGED:'采集期间集合配置发生了变化。请检查前后镜像设置和任务的恢复位点。',
    MONGODB_SOURCE_IDENTITY_CHANGED:'副本集或选定集合的标识已变化。请核对连接和集合，重建集合后需要重新做全量。',
    MONGODB_CDC_HISTORY_EXPIRED:'MongoDB 已清理恢复位点所需的 oplog。请使用新的全量基线恢复。',
    MONGODB_CDC_SNAPSHOT_HISTORY_EXPIRED:'MongoDB 已清理全量起点所需的快照历史。请使用新的全量基线恢复。',
    REDIS_TARGET_DURABILITY_REQUIRED:'请将目标 Redis 配置为 appendonly yes、appendfsync always、no-appendfsync-on-rewrite no 和 maxmemory-policy noeviction。',
    REDIS_TARGET_PERMISSION_DENIED:'请核对 Redis 账号的只读配置检查与目标前缀读写权限。',
    REDIS_TARGET_NAMESPACE_IN_USE:'目标键前缀已有数据。请选择独立前缀，或核对原任务的回执。',
    REDIS_TARGET_ORIGIN_CHANGED:'Redis 回执归属已变化。请检查原连接、逻辑库与目标键前缀。',
    REDIS_TARGET_RECEIPT_MISSING:'Redis 目标回执缺失。请核对目标逻辑库的数据与 AOF。',
    REDIS_TARGET_BATCH_LIMIT:'同步批次超过限制。全量请减小每批行数，已提交的大事务需要新的全量基线。',
    REDIS_TARGET_KEYED_TABLE_REQUIRED:'请选择带主键且表名可用于键前缀的表。',
    MONGODB_TARGET_DATABASE_MAPPING_REQUIRED:'请将一个源 Schema 映射到连接地址内的数据库，并填写回执集合名称。',
    MONGODB_TARGET_TABLE_PROFILE_UNSUPPORTED:'请选择有主键的源表，表名必须可用作目标集合，且与回执集合名称不同。',
    MONGODB_TARGET_COLLECTION_IN_USE:'目标集合已存在或归属无法确认。请核对任务的回执集合，或选择独立的目标数据库。',
    MONGODB_TARGET_COLLECTION_REPLACED:'目标集合的标识发生变化。请恢复原集合，或选择新目标后重新进行全量。',
    MONGODB_TARGET_RECEIPT_MISSING:'目标回执缺失。请核对原回执集合与日志。',
    MONGODB_TARGET_PERMISSION_DENIED:'请核对账号是否可以列出、创建和读写目标数据库内的集合。',
    MONGODB_TARGET_REPLICA_SET_8_REQUIRED:'目标端需要 MongoDB 8.0 副本集。',
    MONGODB_SOURCE_PERMISSION_DENIED:'请检查连接账号对源数据库的 listCollections、find 和 changeStream 权限。',
    dataWorkspaceButton:'数据查询', dataWorkspaceEditor:'原生查询', dataWorkspaceRun:'执行查询',
    dataWorkspace_REDIS:'只读 Redis 命令。使用 JSON 提交 scan、get、type、ttl、exists 或长度查询。扫描下一页时使用返回的 cursor。',
    dataWorkspace_MONGODB:'只读 MongoDB 查询。使用 collections 列出集合，或提交 {"operation":"find","collection":"名称","equals":{}} 查询文档。',
    dataWorkspaceMountedFiles:'使用 {"operation":"files"} 列出挂载文件，或执行 SELECT * FROM 文件名 LIMIT 100。FROM 中省略文件扩展名。',
    dataWorkspace_PARQUET:'使用 files 列出挂载文件，或执行 SELECT record_id, "document" FROM 文件名。FROM 中省略 .parquet 扩展名。',
    dataWorkspace_QDRANT:'使用 collections 列出向量集合或别名，使用 {"operation":"scroll","collection":"名称"} 预览向量和载荷，下一页可带上 next_offset。',
    dataWorkspace_OPENSEARCH:'OpenSearch 支持单个索引的只读 SELECT。也可用 indices 列出索引和别名，或提交 {"operation":"search","index":"索引名"} 预览文档。',
    dataWorkspace_HBASE:'只读 HBase REST。使用 tables 列出表，或提交 {"operation":"get","table":"名称","row":"键"} 查询行。列和值以 Base64 显示。',
    DATA_WORKSPACE_REQUEST_INVALID:'查询格式无效，请使用当前产品支持的 JSON 操作。',
    DATA_WORKSPACE_QUERY_FAILED:'查询失败，请检查账号权限、查询对象和连接状态。',
    DATA_WORKSPACE_OBJECT_NOT_FOUND:'未找到指定的表或行。'
  }, {
    mongoSourceRequirements:'Select collections in a MongoDB replica set to copy to PostgreSQL as Extended JSON. Change capture requires MongoDB 8.0 and pre- and post-images on every selected collection.',
    MONGODB_SOURCE_EXPLICIT_COLLECTIONS_REQUIRED:'Select at least one collection from the database in the saved connection.',
    MONGODB_SOURCE_REPLICA_SET_REQUIRED:'Use a MongoDB replica set running version 5.0 or newer.',
    MONGODB_CDC_REPLICA_SET_8_REQUIRED:'Change capture requires MongoDB 8.0 and a connection that can reach the replica-set primary.',
    MONGODB_CDC_PRIMARY_UNAVAILABLE:'This connection did not reach the replica-set primary. Check the address and primary availability.',
    MONGODB_SOURCE_BASELINE_REQUIRED:'Choose snapshot and changes to take a consistent baseline before capturing changes.',
    MONGODB_CDC_TRANSACTION_LIMIT:'A committed source transaction exceeded the capture limit. Keep the current journal and recover from a new snapshot baseline.',
    MONGODB_CDC_IMAGES_REQUIRED:'Ask the MongoDB administrator to enable changeStreamPreAndPostImages for each selected collection, then check the connection again.',
    MONGODB_CDC_DOCUMENT_IMAGE_UNAVAILABLE:'A required document image is unavailable. Check image retention and recover from a new snapshot baseline.',
    MONGODB_CDC_COLLECTION_OPTIONS_CHANGED:'Collection options changed during capture. Check image settings and the saved resume position.',
    MONGODB_SOURCE_IDENTITY_CHANGED:'The replica set or selected collection identity changed. Verify the connection and use a new snapshot if the collection was recreated.',
    MONGODB_CDC_HISTORY_EXPIRED:'The oplog history required by this resume position expired. Recover from a new snapshot baseline.',
    MONGODB_CDC_SNAPSHOT_HISTORY_EXPIRED:'The history required by this snapshot expired. Recover from a new snapshot baseline.',
    REDIS_TARGET_DURABILITY_REQUIRED:'Configure appendonly yes, appendfsync always, no-appendfsync-on-rewrite no and maxmemory-policy noeviction on the destination.',
    REDIS_TARGET_PERMISSION_DENIED:'Check read-only Redis configuration and write permissions on the destination key prefix.',
    REDIS_TARGET_NAMESPACE_IN_USE:'The Redis key prefix is occupied. Use a dedicated prefix or verify the original receipt.',
    REDIS_TARGET_ORIGIN_CHANGED:'The Redis receipt origin changed. Verify the original connection, logical database and key prefix.',
    REDIS_TARGET_RECEIPT_MISSING:'The Redis destination receipt is missing. Check the logical database and its AOF.',
    REDIS_TARGET_BATCH_LIMIT:'The batch exceeded the limit. Reduce the snapshot chunk size. Recover an oversized committed transaction from a new baseline.',
    REDIS_TARGET_KEYED_TABLE_REQUIRED:'Choose tables with primary keys and names that can be used in Redis keys.',
    MONGODB_TARGET_DATABASE_MAPPING_REQUIRED:'Map one source schema to the database in the saved connection and name the receipt collection.',
    MONGODB_TARGET_TABLE_PROFILE_UNSUPPORTED:'Select tables with primary keys and valid collection names distinct from the receipt collection.',
    MONGODB_TARGET_COLLECTION_IN_USE:'A target collection already exists or its ownership is unverified. Check the receipt collection or choose a dedicated database.',
    MONGODB_TARGET_COLLECTION_REPLACED:'The target collection identity changed. Restore the original collection or take a fresh snapshot to a new destination.',
    MONGODB_TARGET_RECEIPT_MISSING:'The target receipt is missing. Check the original receipt collection and journal.',
    MONGODB_TARGET_PERMISSION_DENIED:'Check collection list, create, read and write permissions on the destination database.',
    MONGODB_TARGET_REPLICA_SET_8_REQUIRED:'The destination requires a MongoDB 8.0 replica set.',
    MONGODB_SOURCE_PERMISSION_DENIED:'Check listCollections, find and changeStream privileges on the source database.',
    dataWorkspaceButton:'Data query', dataWorkspaceEditor:'Native query', dataWorkspaceRun:'Run query',
    dataWorkspace_REDIS:'Read-only Redis commands. Submit scan, get, type, ttl, exists or a length command in JSON. Use the returned cursor to continue scanning.',
    dataWorkspace_MONGODB:'Read-only MongoDB queries. Use collections to list collections or submit {"operation":"find","collection":"name","equals":{}} to query documents.',
    dataWorkspaceMountedFiles:'Use the files operation to list mounted files, or run SELECT * FROM filename LIMIT 100. Omit the file extension.',
    dataWorkspace_PARQUET:'Use files to list mounted files, or SELECT record_id, "document" FROM filename without the .parquet extension.',
    dataWorkspace_QDRANT:'Use collections to list collections and aliases. Preview vectors and payloads with {"operation":"scroll","collection":"name"}, and use next_offset for the next page.',
    dataWorkspace_OPENSEARCH:'OpenSearch supports read-only SELECT against one index. Use indices to list indexes and aliases, or submit {"operation":"search","index":"name"} to preview documents.',
    dataWorkspace_HBASE:'Read-only HBase REST. Use tables to list tables or submit {"operation":"get","table":"name","row":"key"} to query a row. Columns and values use Base64.',
    DATA_WORKSPACE_REQUEST_INVALID:'Invalid query. Use a JSON operation supported by this product.',
    DATA_WORKSPACE_QUERY_FAILED:'Query failed. Check permissions, the object name and the connection.',
    DATA_WORKSPACE_OBJECT_NOT_FOUND:'The table or row was not found.'
  });

  function renderControls() {
    const product = products.get(selected?.product);
    const nativeData = Boolean(product?.nativeData);
    const editorLabel = $('query-workspace-view').querySelector('[data-sql-i18n=sqlEditor],[data-sql-i18n=dataWorkspaceEditor]');
    if (editorLabel) {
      editorLabel.dataset.sqlI18n = nativeData ? 'dataWorkspaceEditor' : 'sqlEditor';
      editorLabel.textContent = t(editorLabel.dataset.sqlI18n);
    }
    controls.execute.dataset.sqlI18n = nativeData ? 'dataWorkspaceRun' : 'sqlRun';
    controls.execute.textContent = t(controls.execute.dataset.sqlI18n);
    controls.input.placeholder = !nativeData ? '' : product.fileConnector ? dataOperations.PARQUET : dataOperations[selected.product];
    const changingContext = running || directoryLoading;
    const waitingForDatabase = changingContext || catalogLoading;
    controls.execute.disabled = waitingForDatabase || !product?.nativeSql;
    $('sql-generate').disabled = waitingForDatabase || !currentScope || !product?.nativeSql || nativeData;
    controls.connection.disabled = changingContext || !directory.size;
    controls.role.disabled = changingContext || !selected;
    controls.database.disabled = waitingForDatabase || !selected;
    $('sql-reload').disabled = changingContext;
    window.RivomeshConnections?.decorateProduct(controls.connection, {
      compact: true, omitEmpty: true, searchLabel: 'sqlSearchConnections', emptyLabel: 'sqlNoMatchingConnections'
    });
    const mode = $('sql-execution-mode');
    mode.textContent = product ? t(nativeData ? product.fileConnector ? 'dataWorkspaceMountedFiles' : 'dataWorkspace_'+selected.product : product.nativeSql ? 'sqlNativeMode' : 'sqlCatalogOnly') : '';
  }

  function clearResult() {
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

  async function refreshDirectory() {
    const ticket = ++generation;
    ++catalogGeneration;
    directoryLoading = true;
    catalogLoading = false;
    $('sql-manage-connections').hidden = true;
    renderControls();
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
      for (const entry of directory.values()) {
        const product = window.RivomeshConnections?.productLabel(entry.product) || entry.product;
        const choice = option(entry.id, entry.name + ' · ' + product);
        choice.dataset.product = entry.product;
        choice.dataset.pickerName = entry.name;
        choice.dataset.pickerContext = product;
        controls.connection.append(choice);
      }
      controls.connection.value = directory.has(targetId) ? targetId : directory.keys().next().value || '';
      if (directory.size) controls.status.textContent = '';
      else {
        setLabel(controls.status, 'sqlNoConnections');
        $('sql-manage-connections').hidden = false;
      }
      changeConnection();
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

  function accountLabel(role) {
    const name = selected.roles[role]?.username ?? selected.username;
    const label = t(role === 'SQL' ? 'sqlRoleSql' : role === 'SOURCE' ? 'sqlRoleSource' : 'sqlRoleSink');
    return name ? label + ' · ' + name : label;
  }

  function changeConnection() {
    const previous = selected;
    const previousRole = controls.role.value;
    selected = directory.get(controls.connection.value) || null;
    targetId = selected?.id ?? '';
    const roles = ['SOURCE', 'SINK', 'SQL'].filter(role => Object.hasOwn(selected?.roles || {}, role));
    controls.role.replaceChildren(...roles.map(role => option(role, accountLabel(role))));
    if (previous?.id === selected?.id && roles.includes(previousRole)) controls.role.value = previousRole;
    refreshCatalog();
  }

  async function refreshCatalog() {
    const ticket = ++catalogGeneration;
    clearRelation();
    clearResult();
    const pin = JSON.stringify([selected?.id, selected?.revision, controls.role.value]);
    const previousDatabase = pin === databasePin ? controls.database.value : '';
    databasePin = pin;
    controls.database.replaceChildren(option('', t('sqlDefaultDatabase')));
    controls.tree.replaceChildren();
    catalogLoading = Boolean(selected && controls.role.value);
    renderControls();
    if (!catalogLoading) return;
    controls.tree.append(label('p', 'pending', 'subtle'));
    try {
      const listing = await api(route('sql-databases') + '?' + params());
      if (!current(ticket)) return;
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
        renderControls();
      }
    }
  }

  function changeDatabase() {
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

  async function loadChildren(scope, ticket, content, after) {
    if (!after) content.replaceChildren(label('p', 'pending', 'subtle'));
    try {
      const page = await api(route('sql-catalog') + '?' + params(scope, after ? {after, limit: '50'} : {limit: '50'}));
      if (!current(ticket) || !content.isConnected) return;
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
      if (current(ticket) && content.isConnected) {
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
      const result = await api(route('sql-relation') + '?' + params(scope));
      if (!current(ticket)) return;
      const relation = result.relation;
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
    const clipped = new Set((results?.truncatedCells || []).map(cell => cell.row + ':' + cell.column));
    const body = table.createTBody();
    for (const [index, values] of rows.entries()) {
      const row = body.insertRow();
      for (const [column, value] of values.entries()) {
        const cell = row.insertCell();
        const content = value == null ? 'NULL' : String(value);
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
    if (selected.product === 'SQLSERVER') return '[' + identifier.replaceAll(']', ']]') + ']';
    const delimiter = databaseQualified.has(selected.product) ? '`' : '"';
    return delimiter + identifier.replaceAll(delimiter, delimiter + delimiter) + delimiter;
  }

  function qualifiedObject() {
    const names = [currentScope.schema || (databaseQualified.has(selected.product)
      ? currentScope.catalog : null), currentScope.table];
    return names.filter(Boolean).map(quote).join('.');
  }

  function generate() {
    if (!currentScope || !selected || running) return;
    controls.database.value = currentScope.catalog;
    controls.input.value = 'SELECT * FROM ' + qualifiedObject();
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

  async function execute() {
    if (!visible || running || !selected || controls.execute.disabled) return;
    const sql = (controls.input.value.slice(controls.input.selectionStart, controls.input.selectionEnd)
      || controls.input.value).trim();
    if (!sql) { controls.input.focus(); return; }
    const ticket = generation;
    const payload = {revision: selected.revision, role: controls.role.value, sql, limit: 200};
    if (controls.database.value) payload.database = controls.database.value;
    running = true;
    clearResult();
    $('sql-results-panel').hidden = false;
    renderControls();
    setLabel($('sql-elapsed'), 'sqlResultWaiting');
    try {
      const output = await api(route('sql'), {method: 'POST', headers: {
        'Content-Type': 'application/json', 'X-Request-ID': bridge.requestId()
      }, body: JSON.stringify(payload)});
      if (!visible || ticket !== generation) return;
      $('sql-elapsed').textContent = window.RivomeshConnectionMetrics?.formatQuantity(output.elapsedMillis, 'milliseconds')
        ?? output.elapsedMillis + ' ms';
      const scope = [selected.name, accountLabel(controls.role.value), payload.database].filter(Boolean).join(' · ');
      controls.results.append(node('p', t('sqlResultsScope') + ' · ' + scope, 'subtle sql-result-scope'));
      if (output.automaticLimit != null)
        controls.results.append(node('p', t('sqlAutomaticLimit') + ' · ' + output.automaticLimit, 'subtle'));
      if (!output.results.length) controls.results.append(label('p', 'sqlNoResults', 'subtle'));
      for (const result of output.results) {
        if (result.affectedRows != null) controls.results.append(node('p', t('sqlAffected') + ' · ' + result.affectedRows));
        else controls.results.append(grid(result.columns, result.rows, result));
        if (result.truncated) controls.results.append(label('p', 'sqlTruncated', 'subtle'));
      }
      if (output.moreResults) controls.results.append(label('p', 'sqlTruncated', 'subtle'));
    } catch (error) {
      if (!visible || ticket !== generation) return;
      $('sql-elapsed').textContent = '';
      $('sql-results-panel').hidden = true;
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
      directoryLoading = false;
      catalogLoading = false;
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
    databasePin = '';
    controls.input.value = '';
    controls.tree.replaceChildren();
    controls.connection.replaceChildren();
    controls.role.replaceChildren();
    controls.database.replaceChildren();
    controls.filter.value = '';
    $('sql-manage-connections').hidden = true;
  }

  controls.connection.onchange = changeConnection;
  controls.role.onchange = refreshCatalog;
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
  controls.input.addEventListener('keydown', event => {
    if (event.key === 'Enter' && (event.ctrlKey || event.metaKey)) {
      event.preventDefault();
      void execute();
    }
  });

  function render() {
    translateLabels();
    controls.filter.placeholder = t('sqlFilterHint');
    if(currentRelation) renderRelation(currentRelation, [...controls.relation.querySelectorAll('[data-sql-property][open]')]
      .map(section => section.dataset.sqlProperty));
    const connectionPlaceholder = controls.connection.querySelector('option[value=""]');
    const databasePlaceholder = controls.database.querySelector('option[value=""]');
    if (connectionPlaceholder) connectionPlaceholder.textContent = t('sqlSelect');
    if (databasePlaceholder) databasePlaceholder.textContent = t('sqlDefaultDatabase');
    if (controls.status.dataset.sqlI18n) controls.status.textContent = t(controls.status.dataset.sqlI18n);
    for (const option of controls.role.options) option.textContent = accountLabel(option.value);
    renderControls();
  }

  render();
  window.RivomeshSqlWorkspace = {open, clear, setVisible, render};
})();
