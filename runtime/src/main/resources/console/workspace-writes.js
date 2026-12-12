(() => {
  'use strict';

  const bridge = window.RivomeshConfiguration;
  if (!bridge) return;
  function t(key) {
    const product = current?.connection?.product ?? bridge.defaultJdbcWorkspace;
    const nativeText = window.RivomeshConnections?.jdbcConsoleText?.(product) || bridge.jdbcConsoleText?.(product);
    return nativeText?.labels?.[key]?.[document.documentElement.lang === 'en' ? 1 : 0] || bridge.t(key);
  }
  const types = ['TEXT', 'BOOLEAN', 'INTEGER', 'BIGINT'];
  const identifier = /^[a-z_][a-z0-9_]{0,62}$/;
  const labels = {
    workspaceWrites: ['受控数据写入', 'Approved data writes'],
    writingConnection: ['数据库连接', 'Database connection'],
    writingChoose: ['选择连接', 'Choose a connection'],
    writingMoreConnections: ['加载更多连接', 'Load more connections'],
    writingBindExecutor: ['固定到当前节点', 'Pin to this node'],
    writingConfirmExecutor: ['确认由当前节点保管此连接的写入档案和变更记录？请在原记录所在的节点操作。', 'Pin this connection to the current node? Use the node holding any existing write records.'],
    writingExecutor: ['写入执行节点', 'Write executor'],
    writingOwnerMissing: ['请在保存原有写入记录的节点固定此连接。', 'Pin this connection on the node that holds its existing write records.'],
    writingOwnerRemote: ['请在该节点维护写入档案。', 'Manage the write profile on that node.'],
    WORKSPACE_WRITE_OWNER_REQUIRED: ['此连接尚未绑定写入执行节点。', 'This connection has no assigned write executor.'],
    WORKSPACE_WRITE_ROUTING_DISABLED: ['此连接已固定执行节点，请通过已启用集群写入路由的入口访问。', 'Use a controller with workspace write routing enabled for this pinned connection.'],
    WORKSPACE_WRITE_OWNER_ALREADY_BOUND: ['此连接已绑定其他写入执行节点。请刷新查看。', 'This connection is already pinned to another executor. Refresh the view.'],
    WORKSPACE_WRITE_PROFILE_LOCAL_REQUIRED: ['写入档案需在固定的执行节点维护。', 'Manage the write profile on the pinned executor.'],
    WORKSPACE_WRITE_EXECUTOR_UNAVAILABLE: ['写入执行节点不可用。原记录仍由该节点保管。', 'The write executor is unavailable. The records stay with that node.'],
    WORKSPACE_WRITE_ROUTING_TIMEOUT: ['等待执行节点响应超时。请刷新原申请记录核对结果。', 'Reading the executor response timed out. Refresh the original request to verify its outcome.'],

    writingProfile: ['写入账号和授权表', 'Writer account and table'],
    writingKind: ['操作类别', 'Operation category'],
    writingDml: ['修改数据', 'Data changes'],
    writingDdl: ['新增可空列', 'Add a nullable column'],
    writingDdlHelp: ['使用独立的表所有者账号，填写原表结构及唯一获准新增的字段。新增列允许 NULL，采用所选的内置类型。', 'Use the dedicated table owner. Enter the existing table structure and the single approved new column. Its chosen built-in type allows NULL.'],
    writingDdlProposeHelp: ['提交档案中固定的新增列。另一位管理员批准后，由提交者执行。', 'Submit the exact column in the schema profile. A second administrator must approve it before the proposer can execute it.'],
    writingDdlColumn: ['新增列名称', 'New column name'],
    writingDdlType: ['新增列类型', 'New column type'],
    writingDdlNullable: ['允许 NULL', 'Allows NULL'],
    writingConfirmDdl: ['确认新增获准的可空列？', 'Add the approved nullable column?'],
    writingProfileHelp: ['使用专用数据库账号。填写一张普通表、整数主键和其余字段。更换账号或表规则后，需重新提交待审批的变更。', 'Use a dedicated database account. Enter one plain table, its integer primary key and its remaining columns. A new profile requires new proposals for pending changes.'],
    writingProfileReady: ['写入档案可用', 'Writer profile ready'],
    writingProfileMissing: ['请先配置此连接的写入档案。', 'Configure a writer profile for this connection.'],
    writingProfileStale: ['连接已更新，请重新配置写入档案。', 'The connection changed. Reconfigure the writer profile.'],
    writingLogin: ['写入账号', 'Writer login'], writingPassword: ['写入密码', 'Writer password'],
    writingSchema: ['表所在 Schema', 'Table schema'], writingTable: ['表名', 'Table name'],
    writingKey: ['主键字段', 'Primary key column'], writingKeyType: ['主键类型', 'Primary key type'],
    writingColumn: ['字段名称', 'Column name'], writingType: ['字段类型', 'Column type'],
    writingAddColumn: ['添加字段', 'Add column'], writingRemoveColumn: ['移除此字段', 'Remove column'],
    writingSave: ['验证并保存账号', 'Verify and save profile'], writingRevoke: ['撤销写入档案', 'Revoke writer profile'],
    writingConfirmRevoke: ['撤销后，此档案下已批准的变更也无法执行。', 'Revoking access blocks execution of every proposal under this profile.'],
    writingIntent: ['提交单行变更', 'Propose a one-row change'],
    writingProposalHelp: ['先提交变更，另一位有审批权限的账号批准后，由有执行权限的原提交者执行。更新时要提供将被修改字段的旧值。', 'Submit a change for another account with review permission to approve. Only the proposer with execute permission can run it. For updates, enter the current value of every changed column.'],
    writingOperation: ['变更类型', 'Change type'],
    writingInsert: ['新增一行', 'Insert one row'], writingUpdate: ['更新一行', 'Update one row'],
    writingKeyValue: ['主键值', 'Primary key value'], writingInclude: ['修改此字段', 'Change this column'],
    writingNewValue: ['新值', 'New value'], writingOldValue: ['预期旧值', 'Expected current value'],
    writingNull: ['设为 NULL', 'Use NULL'], writingTrue: ['是 / true', 'True'], writingFalse: ['否 / false', 'False'],
    writingSubmit: ['提交审批', 'Submit for review'], writingRefresh: ['刷新状态', 'Refresh'],
    writingList: ['变更记录', 'Change requests'], writingMoreIntents: ['加载更多变更', 'Load more requests'],
    writingNoIntents: ['当前连接没有变更记录。', 'There are no requests for this connection.'],
    writingProposer: ['提交者', 'Proposer'], writingApprover: ['批准者', 'Approver'], writingExpires: ['审批有效期', 'Expires at'],
    writingApprove: ['批准这条变更', 'Approve this request'], writingReject: ['拒绝该变更', 'Reject request'],
    writingCancel: ['撤回申请', 'Withdraw request'], writingExecute: ['执行已批准变更', 'Execute approved change'],
    writingConfirmApprove: ['确认以上主键及字段值，并批准该变更？', 'Approve the exact key and values shown?'],
    writingConfirmExecute: ['确认执行已批准的单行变更？', 'Execute the approved one-row change?'],
    writingState_PROPOSED: ['待审批', 'Awaiting approval'], writingState_APPROVED: ['已批准，可由提交者执行', 'Approved for execution by proposer'],
    writingState_REJECTED: ['已拒绝', 'Rejected'], writingState_CANCELLED: ['已撤回', 'Withdrawn'], writingState_EXPIRED: ['已过期', 'Expired'],
    writingState_EXECUTING: ['执行中', 'Executing'], writingState_COMMITTED: ['已提交到数据库', 'Committed'],
    writingState_ROLLED_BACK: ['已回滚', 'Rolled back'], writingState_OUTCOME_UNKNOWN: ['结果待核对', 'Outcome requires review'],
    WORKSPACE_WRITE_REQUEST_INVALID: ['请核对主键、字段类型和值。数字字段请输入完整整数。', 'Check the key, column types and values. Use exact whole numbers for numeric fields.'],
    WORKSPACE_WRITE_PROFILE_UNAVAILABLE: ['此节点未启用受控写入。', 'Approved writes are unavailable on this node.'],
    WORKSPACE_WRITE_PROFILE_REJECTED: ['数据库账号权限或表结构未通过核验。请核对工作区部署说明。', 'The database rejected the login grants or table shape. Check the workspace deployment guide.'],
    WORKSPACE_WRITE_CREDENTIALS_INVALID: ['请使用与同步及只读查询均独立的账号和密码。', 'Use a login and password separate from sync and read-only queries.'],
    WORKSPACE_WRITE_PROFILE_CHANGED: ['写入档案已变化。刷新后重新提交变更。', 'The writer profile changed. Refresh and submit a new request.'],
    WORKSPACE_WRITE_INTENT_CHANGED: ['变更状态或审批已更新。请刷新记录。', 'The request or approval changed. Refresh the requests.'],
    WORKSPACE_WRITE_ROW_CHANGED: ['主键对应的行已变更或不存在。数据库未提交。', 'The row changed or is missing. The database did not commit.'],
    WORKSPACE_WRITE_CONSTRAINT_FAILED: ['数据库约束未通过，变更已回滚。', 'A database constraint failed and the change rolled back.'],
    WORKSPACE_WRITE_REAUTHORIZATION_FAILED: ['审批、权限或连接已变化。变更已回滚。', 'Authorization or the connection changed. The change rolled back.'],
    WORKSPACE_WRITE_DESTINATION_CHANGED: ['目标物理表已变更。请重新验证并配置写入档案。', 'The physical target table changed. Verify it and configure a new profile.'],
    WORKSPACE_WRITE_TIMEOUT: ['数据库暂时无法获得写入锁或操作超时。此次变更未提交。', 'The lock or statement deadline elapsed. The change did not commit.'],
    WORKSPACE_WRITE_DISTINCT_REVIEWER_REQUIRED: ['需要另一位有审批权限的账号批准。', 'Another account with review permission must approve this request.'],
    WORKSPACE_WRITE_OUTCOME_UNKNOWN: ['请先按主键核对记录。系统不会自动重试。', 'Check the row by its key before taking further action. RivoMesh will not retry automatically.']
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
  function input(type = 'text', value = '') {
    const node = element('input');
    node.type = type;
    node.value = value;
    if (type === 'password') node.autocomplete = 'new-password';
    return node;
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
  const datatype = values => select(values.map(value => [value]));
  const connectionRoute = state => '/v1/connections/' + encodeURIComponent(state.connection.id);
  const isDdl = state => state.kind.value === 'DDL';
  const profileRoute = state => connectionRoute(state) + (isDdl(state) ? '/write-ddl-profile' : '/write-profile');
  const currentActor = () => bridge.session()?.id;
  const canManageProfiles = () => bridge.can('ACCOUNT_ADMIN');
  const available = () => bridge.session()?.workspaceWritesAvailable === true;
  const routed = () => bridge.session()?.workspaceWritesRouted === true;
  const may = (state, action) => canManageProfiles() || state.connection?.actions?.includes('WORKSPACE_WRITE_' + action);
  const fail = () => Object.assign(new Error(), {code: 'WORKSPACE_WRITE_REQUEST_INVALID'});
  const json = (method, payload) => ({method, headers: {'Content-Type': 'application/json', 'X-Request-ID': bridge.requestId()},
    body: typeof payload === 'string' ? payload : JSON.stringify(payload)});

  function invalidate(state) {
    if (current !== state) return;
    render(state);
  }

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
      invalidate(state);
    }
  }

  async function directory(state, after = '') {
    const directoryRoute = canManageProfiles() ? '/connections' : '/workspace-write-connections';
    const page = await bridge.api(directoryRoute + '?limit=50' + (after ? '&after=' + encodeURIComponent(after) : ''));
    if (current !== state) return;
    for (const entry of Array.isArray(page.connections) ? page.connections : []) {
      if (!(entry.workspaceWrites ?? window.RivomeshLegacyJdbcProfiles?.[entry.product]?.workspace?.workspaceWrites)) continue;
      state.connections.set(entry.id, entry);
    }
    state.moreConnections.hidden = !page.next;
    state.directoryCursor = page.next || '';
    const saved = state.select.value;
    const blank = caption('option', 'writingChoose'); blank.value = '';
    state.select.replaceChildren(blank);
    for (const entry of state.connections.values()) {
      const option = element('option', entry.name || entry.id);
      option.value = entry.id;
      state.select.append(option);
    }
    state.select.value = state.connections.has(saved) ? saved : '';
  }

  function profileColumn(state, name = '', type = 'TEXT') {
    const remove = button('writingRemoveColumn', () => {
      state.columns = state.columns.filter(column => column.row !== row);
      row.remove();
      render(state);
    });
    const row = element('div', null, 'form-grid');
    const field = input('text', name), format = datatype(types);
    format.value = type;
    row.append(label('writingColumn', field), label('writingType', format), remove);
    state.columns.push({row, field, format, remove});
    state.fields.append(row);
  }

  function profileForm(state) {
    const active = state.profile?.table;
    state.schema.value = active?.name?.schema ?? '';
    state.table.value = active?.name?.name ?? '';
    state.key.value = active?.key ?? '';
    state.keyType.value = active?.keyType ?? 'BIGINT';
    state.login.value = state.password.value = '';
    state.ddlName.value = state.profile?.ddlColumn?.name ?? '';
    state.ddlType.value = state.profile?.ddlColumn?.type ?? 'TEXT';
    state.columns = [];
    state.fields.replaceChildren();
    for (const [name, type] of Object.entries(active?.fields ?? {})) profileColumn(state, name, type);
    if (!state.columns.length) profileColumn(state);
    state.profilePanel.open = !state.profile?.active;
  }

  async function load(state, after = '') {
    const base = connectionRoute(state);
    if (!after && routed() && canManageProfiles()) {
      const owner = await bridge.api(base + '/write-owner');
      if (current !== state) return;
      state.owner = owner;
      if (!state.owner) {
        state.profile = null;
        state.intents.clear();
        state.intentCursor = '';
        return;
      }
    }
    const value = after ? state.profile
      : await bridge.api(profileRoute(state) + '?revision=' + encodeURIComponent(state.connection.revision));
    if (current !== state) return;
    const page = await bridge.api(base + '/write-intents?limit=20' + (after ? '&after=' + encodeURIComponent(after) : ''));
    if (current !== state) return;
    state.profile = value && Object.hasOwn(value, 'profile') ? value.profile : value;
    if (!after) {
      state.intents.clear();
      profileForm(state);
      intentFields(state);
    }
    for (const item of page.intents ?? []) state.intents.set(item.id, item);
    state.intentCursor = page.next || '';
  }

  async function saveProfile(state) {
    try {
      const fields = Object.fromEntries(state.columns.map(({field, format}) => [field.value.trim(), format.value]));
      const table = {schema: state.schema.value.trim(), table: state.table.value.trim(), key: state.key.value.trim(),
        keyType: state.keyType.value, fields};
      const login = state.login.value.trim(), credential = state.password.value;
      if (![table.schema, table.table, table.key, login, ...Object.keys(fields)].every(value => identifier.test(value))
          || Object.keys(fields).length !== state.columns.length || !credential) throw fail();
      const expectedProfileRevision = state.profile?.profileRevision ?? null;
      const proposal = {expectedRevision: state.connection.revision, expectedProfileRevision, login, credential, table};
      if (isDdl(state)) {
        const name = state.ddlName.value.trim();
        if (!identifier.test(name) || name === table.key || Object.hasOwn(fields, name)) throw fail();
        proposal.column = {name, type: state.ddlType.value};
      }
      await bridge.api(profileRoute(state), json('PUT', proposal));
      await load(state);
    } finally {
      state.password.value = '';
    }
  }

  function scalar(control, type, nullable) {
    if (nullable?.checked) return 'null';
    const raw = control.value;
    if (type === 'TEXT') {
      if (Array.from(raw).length > 128) throw fail();
      return JSON.stringify(raw);
    }
    if (type === 'BOOLEAN') {
      if (!['true', 'false'].includes(raw)) throw fail();
      return raw;
    }
    if (!/^-?(?:0|[1-9][0-9]{0,18})$/.test(raw.trim())) throw fail();
    const value = BigInt(raw.trim());
    const bits = type === 'BIGINT' ? 63n : 31n;
    const boundary = 1n << bits;
    if (value < -boundary || value >= boundary) throw fail();
    return value.toString();
  }

  function dataInput(type) {
    const field = type === 'BOOLEAN' ? select([['true', 'writingTrue'], ['false', 'writingFalse']]) : input();
    if (type === 'TEXT') field.maxLength = 256;
    else if (type !== 'BOOLEAN') { field.maxLength = 20; field.inputMode = 'numeric'; }
    return field;
  }

  function intentFields(state) {
    state.newValues.replaceChildren();
    state.intentFields = [];
    state.keyValue.value = '';
    if (isDdl(state)) return;
    const isUpdate = state.operation.value === 'UPDATE';
    for (const [name, type] of Object.entries(state.profile?.table?.fields ?? {})) {
      const row = element('fieldset', null, 'target-settings');
      const heading = element('legend', name);
      const included = input('checkbox');
      included.checked = !isUpdate;
      const next = dataInput(type), expected = dataInput(type);
      const nextNull = input('checkbox'), expectedNull = input('checkbox');
      const data = element('div', null, 'form-grid');
      const include = label('writingInclude', included); include.hidden = !isUpdate;
      const old = label('writingOldValue', expected), oldNull = label('writingNull', expectedNull);
      old.hidden = oldNull.hidden = !isUpdate;
      const enable = () => {
        next.disabled = !included.checked || nextNull.checked;
        expected.disabled = !included.checked || expectedNull.checked;
        nextNull.disabled = expectedNull.disabled = !included.checked;
      };
      included.onchange = nextNull.onchange = expectedNull.onchange = enable;
      enable();
      data.append(label('writingNewValue', next), label('writingNull', nextNull), old, oldNull);
      row.append(heading, include, data);
      state.intentFields.push({name, type, included, next, expected, nextNull, expectedNull});
      state.newValues.append(row);
    }
  }

  function dmlProposal(state) {
    const operation = state.operation.value;
    const values = [], expected = [];
    for (const field of state.intentFields.filter(field => field.included.checked)) {
      const name = JSON.stringify(field.name);
      values.push(name + ':' + scalar(field.next, field.type, field.nextNull));
      if (operation === 'UPDATE') expected.push(name + ':' + scalar(field.expected, field.type, field.expectedNull));
    }
    if (!values.length) throw fail();
    const meta = JSON.stringify({expectedRevision: state.connection.revision,
      expectedProfileRevision: state.profile.profileRevision, operation});
    const key = scalar(state.keyValue, state.profile.table.keyType);
    return meta.slice(0, -1) + ',"key":' + key + ',"values":{' + values.join(',') + '},"expected":{' + expected.join(',') + '}}';
  }

  async function propose(state) {
    const ddl = isDdl(state);
    const payload = ddl ? {expectedRevision: state.connection.revision, expectedProfileRevision: state.profile.profileRevision}
      : dmlProposal(state);
    const path = ddl ? '/write-ddl-intents' : '/write-intents';
    const url = connectionRoute(state) + path;
    const request = json('POST', payload);
    if (routed()) {
      const pending = state.pendingProposal;
      if (pending?.url === url && pending.body === request.body) request.headers['X-Request-ID'] = pending.id;
      else state.pendingProposal = {url, body: request.body, id: request.headers['X-Request-ID']};
    }
    const receipt = await bridge.api(url, request);
    if (current !== state) return;
    state.pendingProposal = null;
    state.intents.set(receipt.id, receipt);
    state.expanded.add(receipt.id);
    intentFields(state);
  }

  function decide(state, intent, action) {
    return operate(state, async () => {
      if (action === 'APPROVE' && !window.confirm(t('writingConfirmApprove'))) return;
      if (action === 'EXECUTE' && !window.confirm(t(intent.change.operation === 'ADD_COLUMN' ? 'writingConfirmDdl' : 'writingConfirmExecute'))) return;
      const receipt = await bridge.api(connectionRoute(state) + '/write-intents/' + encodeURIComponent(intent.id),
        json('POST', {expectedVersion: intent.version, action}));
      if (current === state) state.intents.set(receipt.id, receipt);
    });
  }

  function showIntents(state) {
    const rows = [...state.intents.values()].sort((first, second) => String(second.proposedAt).localeCompare(String(first.proposedAt)));
    state.list.replaceChildren();
    if (!rows.length) state.list.append(caption('p', 'writingNoIntents'));
    for (const intent of rows) {
      const card = element('details', null, 'target-settings'), summary = element('summary');
      const change = intent.change;
      card.open = state.expanded.has(intent.id);
      card.ontoggle = () => card.open ? state.expanded.add(intent.id) : state.expanded.delete(intent.id);
      const ddl = change.operation === 'ADD_COLUMN';
      summary.textContent = t('writingState_' + intent.state) + ' · ' + (ddl ? t('writingDdl') : change.operation) + ' · ' + change.key;
      const scope = element('p', [intent.table.name.schema, intent.table.name.name].join('.') + ' · ' + intent.id, 'subtle');
      const approvals = element('p', t('writingProposer') + ' · ' + intent.proposer
        + (intent.approver ? ' / ' + t('writingApprover') + ' · ' + intent.approver : ''), 'subtle');
      const expiration = new Date(intent.expiresAt);
      const expires = Number.isFinite(expiration.getTime()) ? element('p', t('writingExpires') + ' · ' + expiration.toLocaleString(), 'subtle') : null;
      const values = ddl ? element('p', change.key + ' · ' + change.values[change.key] + ' · ' + t('writingDdlNullable'))
        : element('pre', JSON.stringify({[t('writingOldValue')]: change.expected, [t('writingNewValue')]: change.values}, null, 2));
      card.append(summary, scope, approvals);
      if (expires) card.append(expires);
      card.append(values);
      if (['ROLLED_BACK', 'OUTCOME_UNKNOWN'].includes(intent.state) && intent.code) {
        card.append(element('p', bridge.explain(intent.code), 'error'));
      }
      const actions = element('div', null, 'detail-actions');
      const action = (label, decision) => {
        const control = button(label, () => decide(state, intent, decision));
        control.disabled = state.busy;
        actions.append(control);
      };
      const isProposer = currentActor() === intent.proposer;
      if (intent.state === 'PROPOSED' && !isProposer && may(state, 'APPROVE')) {
        action('writingApprove', 'APPROVE'); action('writingReject', 'REJECT');
      } else if (intent.state === 'APPROVED' && isProposer && may(state, 'EXECUTE')) action('writingExecute', 'EXECUTE');
      if (isProposer && may(state, 'SUBMIT') && ['PROPOSED', 'APPROVED'].includes(intent.state)) action('writingCancel', 'CANCEL');
      if (actions.childElementCount) card.append(actions);
      state.list.append(card);
    }
  }

  function render(state = current) {
    if (!state) return;
    if (!available()) { close(); return; }
    state.content.hidden = !state.connection;
    state.select.disabled = state.kind.disabled = state.busy;
    const ddl = isDdl(state);
    state.ddlFields.hidden = state.ddlHelp.hidden = state.ddlProposal.hidden = !ddl;
    state.dmlHelp.hidden = state.dmlProposal.hidden = ddl;
    const column = state.profile?.ddlColumn;
    state.ddlDetails.textContent = column ? column.name + ' · ' + column.type + ' · ' + t('writingDdlNullable') : '';
    const executor = state.owner?.nodeId ?? state.profile?.executor;
    const localProfile = !routed() || state.owner?.nodeId === bridge.session()?.nodeId;
    const unassigned = routed() && canManageProfiles() && !state.owner;
    state.ownerPanel.hidden = !routed();
    state.ownerStatus.textContent = executor
      ? t('writingExecutor') + ' · ' + executor + (canManageProfiles() && !localProfile ? ' · ' + t('writingOwnerRemote') : '')
      : unassigned ? t('writingOwnerMissing') : '';
    state.bindExecutor.hidden = !unassigned;
    state.bindExecutor.disabled = state.busy;
    state.profileControls.disabled = state.busy || !localProfile;
    state.intentControls.disabled = state.busy;
    state.intentPanel.hidden = !state.profile?.active || !may(state, 'SUBMIT');
    state.profilePanel.hidden = state.kindLabel.hidden = !canManageProfiles() || unassigned;
    state.moreIntents.hidden = !state.intentCursor;
    state.moreIntents.disabled = state.moreConnections.disabled = state.busy;
    state.addColumn.disabled = state.columns.length >= 8;
    for (const column of state.columns) column.remove.disabled = state.columns.length <= 1;
    state.revoke.disabled = state.busy || !state.profile;
    state.refresh.disabled = state.busy;
    state.errorNode.textContent = state.error ? bridge.explain(state.error) : '';
    state.busyMessage.textContent = state.busy ? t('pending') : '';
    state.profileStatus.textContent = t(!state.profile ? 'writingProfileMissing'
      : state.profile.active ? 'writingProfileReady' : 'writingProfileStale');
    state.delegatedProfileStatus.hidden = canManageProfiles();
    const table = state.profile?.table?.name;
    state.delegatedProfileStatus.textContent = state.profileStatus.textContent
      + (table ? ' · ' + table.schema + '.' + table.name : '');
    showIntents(state);
    for (const node of state.dialog.querySelectorAll('[data-writing-label]')) node.textContent = t(node.dataset.writingLabel);
  }

  function close() {
    if (!current) return;
    current.password.value = '';
    const {dialog} = current;
    current = null;
    dialog.close();
    dialog.remove();
  }

  function open() {
    if (!available()) return;
    close();
    const dialog = element('dialog');
    const heading = caption('h2', 'workspaceWrites');
    heading.id = 'workspace-writes-title';
    dialog.setAttribute('aria-labelledby', heading.id);
    const exit = button('close', close);
    dialog.addEventListener('cancel', event => { event.preventDefault(); close(); });
    const state = {dialog, connections: new Map(), intents: new Map(), expanded: new Set(), columns: []};
    state.select = select([]);
    state.kind = select([['DML', 'writingDml'], ['DDL', 'writingDdl']]);
    state.kindLabel = label('writingKind', state.kind);
    state.kind.onchange = () => operate(state, async () => {
      state.profile = null;
      state.password.value = '';
      if (state.connection) await load(state);
    });
    state.moreConnections = button('writingMoreConnections', () => operate(state, () => directory(state, state.directoryCursor)));
    state.moreConnections.hidden = true;
    state.errorNode = element('p', null, 'error'); state.errorNode.setAttribute('role', 'alert');
    state.busyMessage = element('p', null, 'subtle'); state.busyMessage.setAttribute('role', 'status');
    state.content = element('section');
    state.ownerPanel = element('div', null, 'detail-actions');
    state.ownerStatus = element('p', null, 'subtle');
    state.bindExecutor = button('writingBindExecutor', () => operate(state, async () => {
      if (!window.confirm(t('writingConfirmExecutor'))) return;
      await bridge.api(connectionRoute(state) + '/write-owner', json('PUT', {expectedRevision: state.connection.revision}));
      await load(state);
    }));
    state.ownerPanel.append(state.ownerStatus, state.bindExecutor);
    state.profilePanel = element('details');
    state.profileStatus = element('p', null, 'subtle');
    state.profileControls = element('fieldset');
    state.schema = input(); state.table = input(); state.key = input();
    state.keyType = datatype(['BIGINT', 'INTEGER']); state.login = input(); state.password = input('password');
    const profileGrid = element('div', null, 'form-grid');
    profileGrid.append(label('writingSchema', state.schema), label('writingTable', state.table), label('writingKey', state.key),
      label('writingKeyType', state.keyType), label('writingLogin', state.login), label('writingPassword', state.password));
    state.fields = element('div');
    state.ddlFields = element('div', null, 'form-grid');
    state.ddlName = input();
    state.ddlType = datatype(types);
    state.ddlFields.append(label('writingDdlColumn', state.ddlName), label('writingDdlType', state.ddlType));
    state.dmlHelp = caption('p', 'writingProfileHelp');
    state.ddlHelp = caption('p', 'writingDdlHelp');
    state.addColumn = button('writingAddColumn', () => { if (state.columns.length < 8) profileColumn(state); render(state); });
    state.revoke = button('writingRevoke', () => operate(state, async () => {
      if (!window.confirm(t('writingConfirmRevoke'))) return;
      await bridge.api(profileRoute(state), json('DELETE', {expectedRevision: state.connection.revision,
        expectedProfileRevision: state.profile.profileRevision}));
      await load(state);
    }));
    const save = button('writingSave', () => operate(state, () => saveProfile(state)));
    state.profileControls.append(state.dmlHelp, state.ddlHelp, profileGrid, state.fields, state.addColumn,
      state.ddlFields, state.revoke, save);
    state.profilePanel.append(caption('summary', 'writingProfile'), state.profileStatus, state.profileControls);

    state.intentPanel = element('details'); state.intentPanel.open = true;
    state.intentControls = element('fieldset');
    state.operation = select([['INSERT', 'writingInsert'], ['UPDATE', 'writingUpdate']]);
    state.operation.onchange = () => { intentFields(state); render(state); };
    state.keyValue = input(); state.keyValue.inputMode = 'numeric'; state.keyValue.maxLength = 20;
    state.newValues = element('div');
    state.dmlProposal = element('section');
    state.dmlProposal.append(caption('p', 'writingProposalHelp'), label('writingOperation', state.operation),
      label('writingKeyValue', state.keyValue), state.newValues);
    state.ddlProposal = element('section');
    state.ddlDetails = element('p');
    state.ddlProposal.append(caption('p', 'writingDdlProposeHelp'), state.ddlDetails);
    state.intentControls.append(state.dmlProposal, state.ddlProposal, button('writingSubmit', () => operate(state, () => propose(state))));
    state.intentPanel.append(caption('summary', 'writingIntent'), state.intentControls);

    state.list = element('div');
    state.moreIntents = button('writingMoreIntents', () => operate(state, () => load(state, state.intentCursor)));
    state.refresh = button('writingRefresh', () => operate(state, () => load(state)));
    state.delegatedProfileStatus = element('p', null, 'subtle');
    state.content.append(state.ownerPanel, state.kindLabel, state.profilePanel, state.delegatedProfileStatus, state.intentPanel, caption('h3', 'writingList'), state.refresh, state.list, state.moreIntents);
    state.select.onchange = () => operate(state, async () => {
      state.connection = state.connections.get(state.select.value);
      state.owner = null;
      state.kind.value = 'DML';
      state.profile = null;
      state.intentCursor = '';
      state.password.value = '';
      state.intents.clear();
      state.expanded.clear();
      render(state);
      if (state.connection) await load(state);
    });
    bridge.layoutDialog(dialog, heading, exit, [label('writingConnection', state.select), state.moreConnections,
      state.busyMessage, state.errorNode, state.content]);
    document.body.append(dialog);
    current = state;
    render(state);
    bridge.showManagedDialog(dialog);
    void operate(state, () => directory(state));
  }

  window.RivomeshWorkspaceWrites = {open, close, render};
})();
