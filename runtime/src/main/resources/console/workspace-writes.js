(() => {
  'use strict';

  const bridge = window.RivomeshConfiguration;
  if (!bridge) return;
  function t(key) {
    const product = current?.connection?.product ?? bridge.defaultJdbcWorkspace;
    const nativeText = window.RivomeshConnections?.jdbcConsoleText?.(product) || bridge.jdbcConsoleText?.(product);
    return nativeText?.labels?.[key]?.[document.documentElement.lang === 'en' ? 1 : 0] || bridge.t(key);
  }
  const labels = {
    WORKSPACE_WRITE_CONNECTION_ACCOUNT_REQUIRED: ['请检查连接中保存的数据库账号和密码。', 'Check the database account and password saved on this connection.'],
    WORKSPACE_WRITE_CONNECTION_PERMISSION_DENIED: ['连接的数据库账号没有执行此 SQL 的权限。', 'The saved database account cannot execute this SQL.'],
    WORKSPACE_WRITE_SQL_SYNTAX: ['数据库报告 SQL 语法有误，变更已回滚。', 'The database reported a SQL syntax error and the change rolled back.'],
    WORKSPACE_WRITE_FAILED: ['数据库拒绝了此次变更，变更已回滚。可在安全审计查看 SQL 状态。', 'The database rejected the change and it rolled back. See the SQL state in the audit log.'],
    writingFailureSchema: ['Schema', 'Schema'],
    writingFailureTable: ['表', 'Table'],
    writingFailureColumn: ['字段', 'Column'],
    writingFailureConstraint: ['约束', 'Constraint'],
    writingFailurePosition: ['SQL 字符位置', 'SQL character position'],
    writingSqlState_23502: ['必填字段为空', 'A required column is null'],
    writingFailureNotNull: ['{field} 收到了 NULL，违反非空约束（SQLSTATE 23502）。', '{field} received NULL, violating a NOT NULL constraint (SQLSTATE 23502).'],
    writingSqlState_23505: ['主键或唯一键值重复', 'Duplicate primary or unique key'],
    writingSqlState_23503: ['违反外键约束，请检查引用的记录是否存在或仍被引用', 'Foreign key violation. Check whether the referenced row exists or is still in use.'],
    writingSqlState_23514: ['字段值不符合 CHECK 约束', 'A value does not satisfy the CHECK constraint'],
    writingSqlState_23P01: ['数据与现有记录违反排斥约束', 'A value conflicts with an existing row under an exclusion constraint'],
    writingSqlState_22001: ['字段值超过允许长度', 'A value exceeds the permitted length'],
    writingSqlState_22003: ['数值超出字段范围', 'A number exceeds the column range'],
    writingSqlState_22P02: ['值的格式与字段类型不匹配', 'A value has the wrong format for its data type'],
    writingSqlState_42804: ['字段与表达式的类型不匹配', 'The column and expression data types do not match'],
    writingSqlState_42601: ['SQL 语法错误', 'SQL syntax error'],
    writingSqlState_42P01: ['找不到目标表，或当前账号看不到该表', 'The target table cannot be found or is unavailable to the database account'],
    writingSqlState_42703: ['SQL 引用了不存在的字段', 'The SQL references a nonexistent column'],
    writingSqlState_42501: ['连接账号缺少执行此 SQL 所需的数据库权限', 'The saved database account lacks permission to execute this SQL'],
    writingSqlState_55P03: ['数据库未能及时获得锁', 'The database could not acquire a lock in time'],
    writingSqlState_57014: ['数据库取消了语句，可能是执行超时', 'The database canceled the statement. It may have timed out.'],
    writingSqlState_40P01: ['数据库检测到事务死锁', 'The database detected a transaction deadlock'],
    writingSqlState_40001: ['并发事务冲突', 'The change conflicted with a concurrent transaction'],
    writingClose: ['关闭', 'Close'],
    writingSubmitted: ['已提交审批', 'Submitted for review'],
    writingSharedMode: ['查询直接运行。数据变更先核对 SQL，再提交审批。', 'Queries run directly. Review data change SQL before submitting it for approval.'],
    writingDirectMode: ['写入前请核对 SQL 和目标，然后确认执行。', 'Review the SQL and its target before confirming a write.'],
    writingBothModes: ['写入时可选择提交审批或直接执行。', 'Choose whether to submit a write for review or execute it directly.'],
    writingDirect: ['直接执行', 'Execute directly'],
    writingViewResult: ['查看执行记录', 'View execution record'],
    writingExecutionTarget: ['执行账号', 'Execution account'],
    writingSqlTargetMismatch: ['当前数据库与保存的写入目标不同。请选择连接的默认数据库后重试。', 'The selected database differs from the saved write target. Select the default database and retry.'],
    writingSyncImpact: ['源端变更可能同步到目标，目标端修改可能被覆盖。修改同步管理表可能影响断点。','Source changes may propagate and destination edits may be overwritten. Editing synchronization metadata can affect checkpoints.'],
    writingCheckScope: ['请核对目标连接、表、字段和影响范围。', 'Check the target connection, table, columns and scope.'],
    writingHistoryView: ['记录范围', 'Record scope'],
    writingHistoryAll: ['全部可见记录', 'All visible records'],
    writingHistoryMine: ['我的变更', 'My changes'],
    writingHistoryApprove: ['待我审批', 'Awaiting my review'],
    writingHistoryExecute: ['待我执行', 'Awaiting my execution'],
    writingArchived: ['已归档', 'Archived'],
    writingArchiveUnavailable: ['暂时无法读取归档连接。', 'Archived connections could not be loaded.'],
    writingHistoryUnavailable: ['以下连接的变更记录暂不可用，刷新后可重试。', 'Change records for these connections could not be loaded. Refresh to retry.'],
    WORKSPACE_WRITE_UPGRADE_REQUIRED: ['请完成集群节点升级后启用直接执行。', 'Finish upgrading the cluster before enabling direct execution.'],
    writingDelete: ['删除记录', 'Delete records'],
    writingEditorPreview: ['确认 SQL 变更', 'Review SQL change'],
    writingEditorPreviewHelp: ['请核对目标连接、表、字段和影响范围。审批后，提交者执行以下 SQL。', 'Check the target connection, table, columns and scope. The proposer can run the SQL shown after approval.'],
    writingViewRequest: ['查看申请', 'View request'],
    writingReviewRequest: ['打开变更申请', 'Open change request'],
    writingProposerIneligible: ['提交人已无此连接的提交权限，或账号已失效。', 'The proposer lost submit access to this connection or no longer has an eligible account.'],
    writingQueryUnavailable: ['此连接的查询目录暂不可用。', 'The query catalog is unavailable for this connection.'],
    writingApprovedPermission: ['此变更已批准。请联系管理员授予该连接的提交变更权限。', 'This change is approved. Ask an administrator for permission to submit changes on this connection.'],
    writingConnection: ['连接筛选', 'Filter by connection'],
    writingAllConnections: ['全部连接', 'All connections'],
    WORKSPACE_WRITE_ROUTING_DISABLED: ['此连接已固定执行节点，请通过已启用集群写入路由的入口访问。', 'Use a controller with workspace write routing enabled for this pinned connection.'],
    WORKSPACE_WRITE_EXECUTOR_UNAVAILABLE: ['写入执行节点不可用。原记录仍由该节点保管。', 'The write executor is unavailable. The records stay with that node.'],
    WORKSPACE_WRITE_ROUTING_TIMEOUT: ['等待执行节点响应超时。请刷新原申请记录核对结果。', 'Reading the executor response timed out. Refresh the original request to verify its outcome.'],
    writingSchemaChange: ['结构变更', 'Schema change'],
    writingDdlNullable: ['允许 NULL', 'Allows NULL'],
    writingConfirmDdl: ['确认执行已批准的结构变更？', 'Execute the approved schema change?'],
    writingInsert: ['新增记录', 'Insert records'],
    writingUpdate: ['更新记录', 'Update records'],
    writingRowOperation: ['操作', 'Operation'],
    writingKeyValue: ['主键值', 'Primary key value'],
    writingNewValue: ['新值', 'New value'],
    writingOldValue: ['预期旧值', 'Expected current value'],
    writingSubmit: ['提交审批', 'Submit for review'],
    writingRefresh: ['刷新状态', 'Refresh'],
    writingMoreIntents: ['加载更多变更', 'Load more requests'],
    writingNoIntents: ['没有符合条件的变更记录。', 'No change records match the filters.'],
    writingProposer: ['提交者', 'Proposer'],
    writingApprover: ['批准者', 'Approver'],
    writingExpires: ['审批有效期', 'Expires at'],
    writingApprove: ['批准这条变更', 'Approve this request'],
    writingReject: ['拒绝该变更', 'Reject request'],
    writingCancel: ['撤回申请', 'Withdraw request'],
    writingExecute: ['执行已批准变更', 'Execute approved change'],
    writingConfirmApprove: ['确认批准此变更？', 'Approve this change?'],
    writingConfirmExecute: ['确认执行已批准的变更？', 'Execute the approved change?'],
    writingState_PROPOSED: ['待审批', 'Awaiting approval'],
    writingState_APPROVED: ['已批准，可由提交者执行', 'Approved for execution by proposer'],
    writingState_REJECTED: ['已拒绝', 'Rejected'],
    writingState_CANCELLED: ['已撤回', 'Withdrawn'],
    writingState_EXPIRED: ['已过期', 'Expired'],
    writingState_EXECUTING: ['执行中', 'Executing'],
    writingPlan: ['变更计划', 'Change plan'],
    writingReason: ['变更原因', 'Reason'],
    writingRefreshOnly: ['数据库已提交。请重新查询以查看最新值，查询失败时只重试读取。', 'Committed. Refresh the query for current values. If refresh fails, retry only the read.'],
    writingState_COMMITTED: ['已提交到数据库', 'Committed'],
    writingState_ROLLED_BACK: ['已回滚', 'Rolled back'],
    writingState_OUTCOME_UNKNOWN: ['结果待核对', 'Outcome requires review'],
    WORKSPACE_WRITE_REQUEST_INVALID: ['请核对 SQL 内容和所选连接。', 'Check the SQL and selected connection.'],
    WORKSPACE_WRITE_PROFILE_UNAVAILABLE: ['此节点未启用受控写入。', 'Approved writes are unavailable on this node.'],
    WORKSPACE_WRITE_TRUST_REQUIRED: ['此连接启用了数据库证书校验，但执行节点找不到可用的 CA。请核对连接的 sslrootcert 和执行节点的证书挂载。',
      'This connection verifies the database certificate, but the executor cannot load a trusted CA. Check sslrootcert and the certificate mount.'],
    WORKSPACE_WRITE_TLS_MODE_MISMATCH: ['连接配置了 sslrootcert，请同时选择 verify-ca 或 verify-full。',
      'The connection specifies sslrootcert. Select verify-ca or verify-full.'],
    WORKSPACE_WRITE_PRODUCT_UNAVAILABLE: ['此连接的产品暂不支持受控写入。', 'This connection product does not support approved writes.'],
    writingUnavailable: ['暂不可提交', 'Submission unavailable'],
    WORKSPACE_WRITE_PROFILE_REJECTED: ['数据库账号权限或表结构未通过核验。请核对工作区部署说明。', 'The database rejected the login grants or table shape. Check the workspace deployment guide.'],
    WORKSPACE_WRITE_PROFILE_CHANGED: ['旧申请使用的写入档案已变化。请从 SQL 编辑器重新提交。', 'The profile used by this legacy request changed. Submit a new request in the SQL editor.'],
    WORKSPACE_WRITE_INTENT_CHANGED: ['变更状态或审批已更新。请刷新记录。', 'The request or approval changed. Refresh the requests.'],
    WORKSPACE_WRITE_ROW_CHANGED: ['主键对应的行已变更或不存在。数据库未提交。', 'The row changed or is missing. The database did not commit.'],
    WORKSPACE_WRITE_CONSTRAINT_FAILED: ['数据库约束未通过，变更已回滚。', 'A database constraint failed and the change rolled back.'],
    WORKSPACE_WRITE_REAUTHORIZATION_FAILED: ['审批、权限或连接已变化。变更已回滚。', 'Authorization or the connection changed. The change rolled back.'],
    WORKSPACE_WRITE_DESTINATION_CHANGED: ['目标表已变化。请重新查询并核对后再提交。', 'The target table changed. Query it again and review before submitting.'],
    WORKSPACE_WRITE_TIMEOUT: ['数据库暂时无法获得写入锁或操作超时。此次变更未提交。', 'The lock or statement deadline elapsed. The change did not commit.'],
    WORKSPACE_WRITE_DISTINCT_REVIEWER_REQUIRED: ['需要另一位有审批权限的账号批准。', 'Another account with review permission must approve this request.'],
    WORKSPACE_WRITE_OUTCOME_UNKNOWN: ['请核对数据库中的执行结果，系统不会自动重试。', 'Check the result in the database. RivoMesh will not retry automatically.'],
    writingDatabase: ['目标数据库', 'Target database'],
    writingQueuedRows: ['变更行数', 'Rows'],
    writingExecutor: ['写入执行节点', 'Write executor'],
    writingAffectedRows: ['影响行数', 'Affected rows'],
    WORKSPACE_WRITE_SQL_UNSUPPORTED: ['每次提交一条 INSERT、UPDATE 或 DELETE 语句。', 'Submit one INSERT, UPDATE or DELETE statement at a time.'],
    WORKSPACE_WRITE_DATABASE_MISMATCH: ['当前选择的数据库与连接的默认数据库不一致，请刷新目录后重试。', 'The selected database differs from the saved connection database. Refresh the catalog and try again.'],
  };
  bridge.register(...[0, 1].map(index => Object.fromEntries(Object.entries(labels).map(([key, words]) => [key, words[index]]))));

  let current;
  const element = (tag, text, className) => {
    const node = document.createElement(tag);
    if (text != null) node.textContent = text;
    if (className) node.className = className;
    return node;
  };
  function caption(tag, key) {
    const node = element(tag, t(key));
    node.dataset.writingLabel = key;
    return node;
  }
  function button(key, action) {
    const node = caption('button', key);
    node.type = 'button';
    node.onclick = action;
    return node;
  }
  function label(key, field) {
    const box = element('label');
    box.append(caption('span', key), field);
    return box;
  }
  function select(values) {
    const node = element('select');
    for (const [value, key] of values) {
      const option = key ? caption('option', key) : element('option', value);
      option.value = value;
      node.append(option);
    }
    return node;
  }
  const connectionRoute = connectionId => '/v1/connections/' + encodeURIComponent(connectionId);
  const currentActor = () => bridge.session()?.id;
  const administrator = () => bridge.can('ACCOUNT_ADMIN');
  const api = bridge.resourceApi;
  const available = () => bridge.workspaceWritesAvailable();
  const may = (connection, action) => administrator() || connection?.actions?.includes('WORKSPACE_WRITE_' + action);
  const json = (method, payload) => ({method, headers: {'Content-Type': 'application/json', 'X-Request-ID': bridge.requestId()},
    body: JSON.stringify(payload)});

  async function operate(state, operation) {
    if (current !== state || state.busy) return;
    state.busy = true;
    state.error = null;
    render(state);
    try {
      await operation();
    } catch (error) {
      if (current === state) state.error = error?.code ?? 'WORKSPACE_WRITE_REQUEST_INVALID';
    } finally {
      state.busy = false;
      if (current === state) render(state);
    }
  }

  const historyPageSize = 20;

  function historyTimestamp(intent) {
    return (intent.proposedAt || '').replace(/(?:\.(\d+))?Z$/, (_, fraction = '') => '.' + fraction.padEnd(9, '0') + 'Z');
  }

  function newer(first, second) {
    const left = historyTimestamp(first), right = historyTimestamp(second);
    return left === right ? first.id < second.id : left > right;
  }

  async function readHistoryPage(state, source) {
    const scope = new URLSearchParams({limit: String(historyPageSize)});
    if (source.next) scope.set('after', source.next);
    if (state.history?.value && state.history.value !== 'ALL') scope.set('view', state.history.value);
    try {
      const page = await api(connectionRoute(source.id) + '/write-intents?' + scope);
      source.rows = page.intents.map(intent => ({...intent, connectionId: source.id}));
      source.next = page.next || '';
    } catch (error) {
      source.next = '';
      state.historyErrors.set(source.id, error.code || 'WORKSPACE_WRITE_REQUEST_INVALID');
    }
  }

  async function load(state, more = false) {
    if (state.detail) {
      const {connection, intentId} = state.detail;
      const intent = await api(connectionRoute(connection.id) + '/write-intents/' + encodeURIComponent(intentId));
      if (current !== state) return;
      state.intents.set(intent.id, {...intent, connectionId: connection.id});
      state.intentsDirty = true;
      return;
    }
    if (!more) {
      state.intents.clear();
      state.historyErrors.clear();
      await loadArchives(state);
      if (current !== state) return;
      const ids = state.select.value ? [state.select.value] : [...state.connections.keys()];
      state.sources = ids.map(id => ({id, rows: [], next: null}));
    }
    const pending = state.sources.filter(source => !source.rows.length && source.next !== '');
    for (let offset = 0; offset < pending.length; offset += 5) {
      await Promise.all(pending.slice(offset, offset + 5).map(source => readHistoryPage(state, source)));
      if (current !== state) return;
    }
    for (let count = 0; count < historyPageSize; count++) {
      // Each source is already sorted by the execution node. Refill an exhausted source before comparing heads.
      const source = state.sources.reduce((best, candidate) =>
        candidate.rows.length && (!best || newer(candidate.rows[0], best.rows[0])) ? candidate : best, null);
      if (!source) break;
      const intent = source.rows.shift();
      state.intents.set(intent.id, intent);
      if (!source.rows.length && source.next && count + 1 < historyPageSize) {
        await readHistoryPage(state, source);
        if (current !== state) return;
      }
    }
    state.hasMore = state.sources.some(source => source.rows.length || source.next);
    state.intentsDirty = true;
  }

  function operationLabel(operation) {
    return t({INSERT:'writingInsert', UPDATE:'writingUpdate', DELETE:'writingDelete', ADD_COLUMN:'writingSchemaChange'}[operation]);
  }

  async function sendSqlChange(base, route, payload, attempt) {
    const url = base + '/' + route;
    const request = json('POST', payload);
    const key = url + '\n' + request.body;
    if (attempt.has(key)) request.headers['X-Request-ID'] = attempt.get(key);
    else attempt.set(key, request.headers['X-Request-ID']);
    const receipt = await api(url, request);
    if (!['EXECUTING', 'OUTCOME_UNKNOWN'].includes(receipt.state)) attempt.delete(key);
    return receipt;
  }

  let cancelEditorPreview;
  function confirmEditorPreview(connection, sql, target, {submit, direct}) {
    return new Promise(resolve => {
      const dialog = element('dialog');
      dialog.className = 'workspace-editor-preview';
      const heading = caption('h2', 'writingEditorPreview');
      heading.id = 'workspace-editor-preview-title';
      dialog.setAttribute('aria-labelledby', heading.id);
      const body = element('div');
      body.append(element('p', connection.name || connection.id));
      const roleLabel = {SOURCE: 'sqlRoleSource', SINK: 'sqlRoleSink', SQL: 'sqlRoleSql'}[target.role];
      body.append(element('p', t('writingDatabase') + ' · ' + target.database, 'subtle'));
      if (roleLabel) body.append(element('p', [t('writingExecutionTarget'), t(roleLabel), target.username].filter(Boolean).join(' · '), 'subtle'));
      const warning=caption('p','writingSyncImpact');
      warning.className='warning';
      const tasks=bridge.workspaceSyncUsers?.(connection.id)??[];
      if(tasks.length)warning.append(element('strong',' · '+tasks.join(', ')));
      body.append(warning);
      body.append(caption('p', direct ? 'writingCheckScope' : 'writingEditorPreviewHelp'), element('pre', sql, 'workspace-reviewed-sql'));
      const finish = accepted => {
        if (cancelEditorPreview !== cancel) return;
        cancelEditorPreview = null;
        dialog.close();
        dialog.remove();
        resolve(accepted);
      };
      const cancel = () => finish(null);
      cancelEditorPreview = cancel;
      dialog.addEventListener('cancel', event => { event.preventDefault(); cancel(); });
      dialog.addEventListener('close', cancel);
      const actions = element('div');
      if (submit) {
        const proposal = button('writingSubmit', () => finish('write-intents'));
        proposal.classList.add('primary');
        actions.append(proposal);
      }
      if (direct) {
        const execute = button('writingDirect', () => finish('write-direct'));
        if (!submit) execute.classList.add('primary');
        actions.append(execute);
      }
      bridge.layoutDialog(dialog, heading, button('writingClose', cancel), [body], actions);
      document.body.append(dialog);
      bridge.showManagedDialog(dialog);
    });
  }

  let sqlAttempt = new Map();
  let editorPreviewRevision = 0;
  async function reviewSql(connection, sql, database, role) {
    const attempt = sqlAttempt;
    const revision = editorPreviewRevision;
    const submit = !administrator() && may(connection, 'SUBMIT');
    const direct = may(connection, 'DIRECT');
    if (!available() || !(submit || direct)) {
      throw Object.assign(new Error(bridge.explain('FORBIDDEN')), {code: 'FORBIDDEN'});
    }
    const base = '/v1/connections/' + encodeURIComponent(connection.id);
    const query = new URLSearchParams({revision: connection.revision});
    if (role) query.set('role', role);
    const target = await api(base + '/write-target?' + query);
    if (revision !== editorPreviewRevision) return;
    if (database && database !== target.database) throw new Error(t('writingSqlTargetMismatch'));
    const route = await confirmEditorPreview(connection, sql, target, {submit, direct});
    if (!route || revision !== editorPreviewRevision) return;
    const payload = {expectedRevision: connection.revision, sql, database: target.database};
    if (role && route === 'write-direct') payload.role = role;
    return sendSqlChange(base, route, payload, attempt);
  }

  const operation = intent => intent.reviewedSql?.operation ?? intent.change?.operation;

  function decide(state, intent, action) {
    return operate(state, async () => {
      if (action === 'APPROVE' && !window.confirm(t('writingConfirmApprove'))) return;
      if (action === 'EXECUTE' && !window.confirm(t(operation(intent) === 'ADD_COLUMN' ? 'writingConfirmDdl' : 'writingConfirmExecute'))) return;
      const receipt = await api(connectionRoute(intent.connectionId) + '/write-intents/' + encodeURIComponent(intent.id),
        json('POST', {expectedVersion: intent.version, action}));
      if (current === state) {
        const filter = state.history?.value;
        if (filter === 'TO_APPROVE' && receipt.state !== 'PROPOSED' || filter === 'TO_EXECUTE' && receipt.state !== 'APPROVED') {
          state.intents.delete(intent.id);
        } else {
          state.intents.set(intent.id, {...receipt, connectionId: intent.connectionId});
        }
        state.intentsDirty = true;
      }
      window.RivomeshAudit?.refresh();
    });
  }

  function failureCause(failure) {
    if (!failure?.sqlState) return '';
    const key = 'writingSqlState_' + failure.sqlState;
    const cause = t(key);
    return cause === key ? '' : cause;
  }

  function failureFields(failure) {
    const fields = element('dl', null, 'workspace-change-error-fields');
    const values = [
      ['SQLSTATE', failure.sqlState],
      [t('writingFailureSchema'), failure.schema],
      [t('writingFailureTable'), failure.table],
      [t('writingFailureColumn'), failure.column],
      [t('writingFailureConstraint'), failure.constraint],
      [t('writingFailurePosition'), failure.position],
    ];
    for (const [name, value] of values) {
      if (value != null) fields.append(element('dt', name), element('dd', value));
    }
    return fields.childElementCount ? fields : null;
  }

  function renderSqlFailure(container, failure) {
    if (!failure) return;
    const cause = failure.sqlState === '23502' && failure.table && failure.column
      ? t('writingFailureNotNull').replace('{field}', () => failure.table + '.' + failure.column)
      : failureCause(failure);
    if (cause) container.append(element('p', cause));
    const fields = failureFields(failure);
    if (fields) container.append(fields);
  }

  function showIntents(state) {
    const rows = [...state.intents.values()];
    for (const card of state.list.querySelectorAll('[data-change-id]')) {
      if (card.open && state.intents.has(card.dataset.changeId)) state.expanded.add(card.dataset.changeId);
      else if (state.intents.has(card.dataset.changeId)) state.expanded.delete(card.dataset.changeId);
    }
    state.list.replaceChildren();
    if (!rows.length && !state.busy) state.list.append(caption('p', 'writingNoIntents'));
    for (const intent of rows) {
      const card = element('details', null, 'workspace-change-card'), summary = element('summary');
      const change = intent.change;
      const connection = state.connections.get(intent.connectionId);
      card.dataset.changeId = intent.id;
      card.open = state.expanded.has(intent.id);
      const kind = operation(intent);
      const ddl = kind === 'ADD_COLUMN';
      const target = intent.reviewedSql ? intent.reviewedSql.database ?? '' : intent.rows?.length
        ? t('writingQueuedRows') + ' ' + intent.rows.length : change.key;
      const status = element('span', t('writingState_' + intent.state), 'badge');
      const failed = ['ROLLED_BACK', 'OUTCOME_UNKNOWN'].includes(intent.state);
      if (failed) status.classList.add(intent.state === 'ROLLED_BACK' ? 'bad' : 'warn');
      else if (intent.state === 'COMMITTED') status.classList.add('good');
      const summaryMain = element('span', null, 'workspace-change-summary-main');
      summaryMain.append(status, element('span', ' · ' + [connection?.name || intent.connectionId,
        intent.direct && t('writingDirect'), intent.rows?.length
          ? [...new Set(intent.rows.map(row=>operationLabel(row.operation??kind)))].join(' / ') : operationLabel(kind), target].filter(Boolean).join(' · ')));
      summary.append(summaryMain);
      const submitted = new Date(intent.proposedAt);
      if (Number.isFinite(submitted.getTime()))
        summary.append(element('time', submitted.toLocaleString(), 'subtle workspace-change-time'));
      if (failed && intent.code) {
        const cause = failureCause(intent.failure);
        const caption = intent.state === 'ROLLED_BACK' && cause ? cause : bridge.explain(intent.code);
        summary.append(element('span', caption, 'workspace-change-error-summary'));
      }
      const scope = element('p', intent.table ? [intent.table.name.schema + '.' + intent.table.name.name, intent.id].join(' · ')
        : intent.id, 'subtle');
      const approvals = element('p', t('writingProposer') + ' · ' + intent.proposer
        + (intent.approver ? ' / ' + t('writingApprover') + ' · ' + intent.approver : ''), 'subtle');
      const expiration = new Date(intent.expiresAt);
      const expires = Number.isFinite(expiration.getTime()) ? element('p', t('writingExpires') + ' · ' + expiration.toLocaleString(), 'subtle') : null;
      const values = intent.reviewedSql ? element('pre', intent.reviewedSql.sql, 'workspace-reviewed-sql') : ddl ? element('p', change.key + ' · ' + change.values[change.key] + ' · ' + t('writingDdlNullable'))
        : element('pre', JSON.stringify(intent.rows?.map(row => ({
          [t('writingRowOperation')]: operationLabel(row.operation??kind),
          [t('writingKeyValue')]: row.key, [t('writingOldValue')]: row.expected, [t('writingNewValue')]: row.values
        })) ?? {[t('writingOldValue')]: change.expected, [t('writingNewValue')]: change.values}, null, 2));
      const body = element('div', null, 'workspace-change-body');
      if (intent.executor) body.append(element('p', t('writingExecutor') + ' · ' + intent.executor, 'subtle'));
      if (failed && intent.code) {
        const error = element('div', null, 'workspace-change-error');
        const detailedRollback = intent.state === 'ROLLED_BACK' && failureCause(intent.failure);
        if (!detailedRollback) error.append(element('p', bridge.explain(intent.code)));
        renderSqlFailure(error, intent.failure);
        body.append(error);
      }
      body.append(scope, approvals);
      if (intent.plan) {
        const {database, planId, version, reason} = intent.plan;
        body.append(element('p', [t('writingPlan'), database, planId, 'v' + version].join(' · '), 'subtle'),
          element('p', t('writingReason') + ' · ' + reason));
      }
      if (expires) body.append(expires);
      body.append(values);
      if (!ddl && intent.state === 'COMMITTED') body.append(caption('p', 'writingRefreshOnly'));
      if (intent.affectedRows != null && intent.state === 'COMMITTED')
        body.append(element('p', t('writingAffectedRows') + ' · ' + intent.affectedRows, 'subtle'));
      const actions = element('div', null, 'detail-actions');
      const action = (label, decision) => {
        const control = button(label, () => decide(state, intent, decision));
        control.disabled = state.busy;
        actions.append(control);
      };
      const isProposer = currentActor() === intent.proposer;
      const mayAct = permission => !connection?.archivedAt && (ddl ? administrator() : may(connection, permission));
      if (intent.state === 'PROPOSED' && !isProposer && mayAct('APPROVE')) {
        if (intent.canApprove !== false) action('writingApprove', 'APPROVE');
        else body.append(caption('p', 'writingProposerIneligible'));
        action('writingReject', 'REJECT');
      } else if (intent.state === 'APPROVED' && isProposer && !connection?.archivedAt) {
        if (mayAct('SUBMIT')) action('writingExecute', 'EXECUTE');
        else body.append(caption('p', 'writingApprovedPermission'));
      }
      if (isProposer && mayAct('SUBMIT') && ['PROPOSED', 'APPROVED'].includes(intent.state)) action('writingCancel', 'CANCEL');
      if (actions.childElementCount) body.append(actions);
      card.append(summary, body);
      state.list.append(card);
    }
  }

  function render(state = current) {
    if (!state) return;
    if (!available()) { close(); return; }
    if (state.select) state.select.disabled = state.busy;
    if (state.history) state.history.disabled = state.busy;
    const unavailable = [...state.historyErrors].map(([id, code]) =>
      (state.connections.get(id)?.name || id) + ' · ' + bridge.explain(code));
    const selected = state.connections.get(state.select?.value);
    const selectedProblem = selected?.problem && !state.historyErrors.has(selected.id) ? bridge.explain(selected.problem) : '';
    state.historyNotice.textContent = [
      state.archiveUnavailable && t('writingArchiveUnavailable'),
      selectedProblem,
      unavailable.length && [t('writingHistoryUnavailable'), ...unavailable].join(' ')
    ].filter(Boolean).join(' ');
    state.moreIntents.hidden = !state.hasMore;
    state.moreIntents.disabled = state.busy;
    state.refresh.disabled = state.busy;
    state.errorNode.textContent = state.error ? bridge.explain(state.error) : '';
    state.busyMessage.textContent = state.busy ? t('pending') : '';
    const language = document.documentElement.lang;
    if (state.intentsDirty || state.renderedLanguage !== language || state.renderedActor !== currentActor()) {
      showIntents(state);
      state.intentsDirty = false;
      state.renderedLanguage = language;
      state.renderedActor = currentActor();
    }
    for (const button of state.list.querySelectorAll('.detail-actions button')) button.disabled = state.busy;
    for (const node of state.dialog.querySelectorAll('[data-writing-label]')) node.textContent = t(node.dataset.writingLabel);
    if (state.select) window.RivomeshConnections?.decorateProduct(state.select, {
      compact: true, searchLabel: 'sqlSearchConnections', emptyLabel: 'sqlNoMatchingConnections'
    });
  }

  function close() {
    editorPreviewRevision++;
    cancelEditorPreview?.();
    if (!current) return;
    const {dialog} = current;
    current = null;
    dialog.close();
    dialog.remove();
  }

  function reset() {
    close();
    sqlAttempt = new Map();
  }

  function addConnectionOption(control, entry) {
    const name = entry.name || entry.id;
    const product = window.RivomeshConnections?.productLabel(entry.product) || entry.product;
    const context = [product, entry.archivedAt && t('writingArchived'), entry.problem && t('writingUnavailable')].filter(Boolean).join(' · ');
    const option = element('option', [name, context].filter(Boolean).join(' · '));
    option.value = entry.id;
    option.dataset.product = entry.product || '';
    option.dataset.pickerName = name;
    option.dataset.pickerContext = context;
    control.append(option);
  }

  async function loadArchives(state) {
    if (state.archivesLoaded) return;
    const base = '/workspace-write-connections?limit=50&archive=ARCHIVED';
    try {
      let cursor = '';
      do {
        const page = await api(base + (cursor ? '&after=' + encodeURIComponent(cursor) : ''));
        if (current !== state) return;
        for (const entry of page.connections) {
          if (!state.connections.has(entry.id)) addConnectionOption(state.select, entry);
          state.connections.set(entry.id, entry);
        }
        cursor = page.next;
      } while (cursor);
      state.archivesLoaded = true;
      state.archiveUnavailable = false;
    } catch {
      state.archiveUnavailable = true;
    }
  }

  function open(entries, detail = null) {
    if (!available()) return;
    close();
    const dialog = element('dialog');
    dialog.className = 'workspace-changes-dialog';
    const panel = element('section');
    panel.id = 'workspace-writes-panel';
    const heading = caption('h2', detail ? 'writingReviewRequest' : 'workspaceChanges');
    heading.id = 'workspace-writes-title';
    dialog.setAttribute('aria-labelledby', heading.id);
    dialog.addEventListener('cancel', event => { event.preventDefault(); close(); });
    const state = {dialog, detail, connections: new Map(entries.map(entry => [entry.id, entry])),
      intents: new Map(), historyErrors: new Map(), expanded: new Set(detail ? [detail.intentId] : []), intentsDirty: true};
    state.errorNode = element('p', null, 'error'); state.errorNode.setAttribute('role', 'alert');
    state.historyNotice = element('p', null, 'subtle'); state.historyNotice.setAttribute('role', 'status');
    state.busyMessage = element('p', null, 'subtle'); state.busyMessage.setAttribute('role', 'status');
    state.content = element('section');
    state.list = element('div', null, 'workspace-change-list');
    state.moreIntents = button('writingMoreIntents', () => operate(state, () => load(state, true)));
    state.refresh = button('writingRefresh', () => operate(state, () => load(state)));
    state.content.append(state.list, state.moreIntents);
    const toolbar = element('div', null, 'workspace-change-toolbar');
    if (!detail) {
      state.select = select([['', 'writingAllConnections']]);
      for (const entry of entries) addConnectionOption(state.select, entry);
      state.select.onchange = () => operate(state, () => load(state));
      state.history = select([['ALL', 'writingHistoryAll'], ['MINE', 'writingHistoryMine'],
        ['TO_APPROVE', 'writingHistoryApprove'], ['TO_EXECUTE', 'writingHistoryExecute']]);
      state.history.onchange = () => operate(state, () => load(state));
      toolbar.append(label('writingConnection', state.select), label('writingHistoryView', state.history));
    }
    toolbar.append(state.refresh);
    panel.append(toolbar, state.busyMessage, state.errorNode, state.historyNotice, state.content);
    bridge.layoutDialog(dialog, heading, button('writingClose', close), [panel]);
    document.body.append(dialog);
    current = state;
    bridge.showManagedDialog(dialog);
    void operate(state, () => load(state));
  }

  function openIntent(connection, intentId) {
    open([connection], {connection, intentId});
  }

  function canReview() {
    return available() && administrator();
  }

  window.RivomeshWorkspaceWrites = {open, openIntent, stateLabel: state => t('writingState_' + state), canReview, close, reset, render, reviewSql, renderSqlFailure};
})();
