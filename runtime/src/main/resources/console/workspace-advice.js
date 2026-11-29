(() => {
  'use strict';

  const bridge = window.RivomeshConfiguration;
  if (!bridge) return;
  const {t} = bridge;
  const route = '/v1/workspace/advice';
  const modes = ['SNAPSHOT_AND_INCREMENTAL', 'SNAPSHOT_ONLY', 'INCREMENTAL_ONLY'];
  const policies = ['CREATE_IF_MISSING', 'USE_EXISTING'];
  const tips = ['REVIEW_SOURCE_ACCESS', 'REVIEW_DESTINATION_ACCESS', 'REVIEW_CAPTURE_CONFIGURATION',
    'REVIEW_EXISTING_STRUCTURE', 'REVIEW_MESSAGE_FORMAT', 'RUN_TASK_PREFLIGHT'];
  const statuses = ['VERIFIED', 'FAILED', 'UNKNOWN', 'NOT_CHECKED'];

  bridge.register({
    workspaceAdvice: 'AI 同步建议',
    adviceSource: '源连接', adviceSink: '目标连接', adviceChoose: '选择已保存的连接',
    advicePurpose: '建议用途', adviceIntent_DRAFT: '生成同步草稿', adviceIntent_DIAGNOSE: '检查连接条件',
    adviceStructure: '目标业务表', adviceStructure_NEW: '需要创建', adviceStructure_EXISTING: '已经创建',
    adviceStructure_UNKNOWN: '暂不确定', adviceConsent: '允许将所选连接的产品、同步能力和检查结果代码发送给已配置的模型。',
    advicePrivacy: '数据库地址、凭据、库表名称和行数据不会发送给模型。',
    adviceGenerate: '获取建议', advicePending: '正在获取建议…', adviceMore: '加载更多连接',
    adviceMode: '同步方式', advicePolicy: '初始化表结构',
    adviceMode_SNAPSHOT_AND_INCREMENTAL: '全量后继续增量', adviceMode_SNAPSHOT_ONLY: '仅全量',
    adviceMode_INCREMENTAL_ONLY: '仅增量', advicePolicy_CREATE_IF_MISSING: '缺少表时创建',
    advicePolicy_USE_EXISTING: '使用已有表', adviceApply: '填入当前表单', adviceCopy: '复制草稿',
    adviceApplied: '已填入表单。请填写剩余必填项并运行任务预检。',
    adviceCopied: '草稿已复制。请确认参数并运行任务预检。',
    adviceCopyFailed: '无法写入剪贴板。请核对上面显示的草稿。',
    adviceDiagnostic: '连接预检', adviceNoDiagnostic: '这组连接没有可显示的预检结果。',
    adviceUnavailable: '此节点未启用 AI 建议。',
    adviceTip_REVIEW_SOURCE_ACCESS: '核对源账号的读取权限和数据库范围。',
    adviceTip_REVIEW_DESTINATION_ACCESS: '核对目标账号的写入权限和业务范围。',
    adviceTip_REVIEW_CAPTURE_CONFIGURATION: '核对源端增量采集配置和日志保留。',
    adviceTip_REVIEW_EXISTING_STRUCTURE: '核对已有表列、键和类型是否与映射匹配。',
    adviceTip_REVIEW_MESSAGE_FORMAT: '核对目标消息格式、主题或队列和消费行为。',
    adviceTip_RUN_TASK_PREFLIGHT: '创建任务前运行预检，确认所选对象、类型转换及权限。',
    WORKSPACE_ADVICE_REQUEST_INVALID: '请检查连接和建议用途后再试。',
    WORKSPACE_ADVICE_CONSENT_REQUIRED: '请先确认可发送规定的元数据。',
    WORKSPACE_ADVICE_BUSY: '此节点正在处理其他建议，请稍后再试。',
    WORKSPACE_ADVICE_MODEL_UNAVAILABLE: '模型暂不可用。请检查服务配置或稍后再试。',
    WORKSPACE_ADVICE_MODEL_INVALID: '模型返回的建议无效。请重试或手动检视预检结果。'
  }, {
    workspaceAdvice: 'AI sync advice',
    adviceSource: 'Source connection', adviceSink: 'Destination connection', adviceChoose: 'Select a saved connection',
    advicePurpose: 'Purpose', adviceIntent_DRAFT: 'Draft a data flow', adviceIntent_DIAGNOSE: 'Review connection readiness',
    adviceStructure: 'Destination tables', adviceStructure_NEW: 'Need to create tables',
    adviceStructure_EXISTING: 'Tables already exist', adviceStructure_UNKNOWN: 'Unsure',
    adviceConsent: 'Allow the selected products, sync capabilities and check result codes to be sent to the configured model.',
    advicePrivacy: 'Database addresses, credentials, database and table names, and row values stay in RivoMesh.',
    adviceGenerate: 'Get advice', advicePending: 'Getting advice…', adviceMore: 'Load more connections',
    adviceMode: 'Sync mode', advicePolicy: 'Table initialization',
    adviceMode_SNAPSHOT_AND_INCREMENTAL: 'Snapshot then continue with changes', adviceMode_SNAPSHOT_ONLY: 'Snapshot only',
    adviceMode_INCREMENTAL_ONLY: 'Changes only', advicePolicy_CREATE_IF_MISSING: 'Create tables when missing',
    advicePolicy_USE_EXISTING: 'Use existing tables', adviceApply: 'Fill current form', adviceCopy: 'Copy draft',
    adviceApplied: 'Settings added to the form. Complete the remaining fields and run task preflight.',
    adviceCopied: 'Draft copied. Review the settings and run task preflight.',
    adviceCopyFailed: 'The clipboard is unavailable. Review the draft shown above.',
    adviceDiagnostic: 'Connection readiness', adviceNoDiagnostic: 'No readiness results are available for these connections.',
    adviceUnavailable: 'AI advice is disabled on this node.',
    adviceTip_REVIEW_SOURCE_ACCESS: 'Review the source account’s read access and database scope.',
    adviceTip_REVIEW_DESTINATION_ACCESS: 'Review the destination account’s write access and scope.',
    adviceTip_REVIEW_CAPTURE_CONFIGURATION: 'Review the source’s change capture settings and log retention.',
    adviceTip_REVIEW_EXISTING_STRUCTURE: 'Check that the existing table columns, keys and types match the mapping.',
    adviceTip_REVIEW_MESSAGE_FORMAT: 'Review the message format, topic or queue, and consumer behavior.',
    adviceTip_RUN_TASK_PREFLIGHT: 'Run task preflight to verify the objects, type conversions and privileges before creating the task.',
    WORKSPACE_ADVICE_REQUEST_INVALID: 'Check the selected connections and purpose.',
    WORKSPACE_ADVICE_CONSENT_REQUIRED: 'Confirm that RivoMesh can send the listed metadata.',
    WORKSPACE_ADVICE_BUSY: 'This node is handling other advice requests. Try again shortly.',
    WORKSPACE_ADVICE_MODEL_UNAVAILABLE: 'The model is unavailable. Check the service configuration or try again later.',
    WORKSPACE_ADVICE_MODEL_INVALID: 'The model returned an invalid suggestion. Try again or review the preflight checks manually.'
  });

  let current;
  function element(tag, value, className) {
    const node = document.createElement(tag);
    if (value) node.textContent = value;
    if (className) node.className = className;
    return node;
  }

  function caption(tag, key) {
    const node = element(tag, t(key));
    node.dataset.adviceLabel = key;
    return node;
  }

  function button(key, action) {
    const node = caption('button', key);
    node.type = 'button';
    node.onclick = action;
    return node;
  }

  function labelled(key, field) {
    const node = element('label');
    node.append(caption('span', key), field);
    return node;
  }

  function choice(options, prefix) {
    const select = element('select');
    for (const value of options) {
      const option = caption('option', prefix + value);
      option.value = value;
      select.append(option);
    }
    return select;
  }

  function selected(state, field) {
    const definition = state.connections.get(field.value);
    return definition && {id: definition.id, revision: definition.revision};
  }

  function setOptions(state, select, role, preset) {
    const prior = select.value;
    const blank = caption('option', 'adviceChoose');
    blank.value = '';
    select.replaceChildren(blank);
    for (const entry of state.connections.values()) {
      if (!Object.hasOwn(entry.roles, role)) continue;
      const product = window.RivomeshConnections?.productLabel(entry.product) ?? entry.product;
      const item = element('option', `${entry.name} · ${product}`);
      item.value = entry.id;
      select.append(item);
    }
    if (prior) select.value = prior;
    else if (preset && state.connections.get(preset.id)?.revision === preset.revision) select.value = preset.id;
    if (!select.value) select.selectedIndex = 0;
  }

  function selectedMark(state, field, marker) {
    marker.replaceChildren();
    const entry = state.connections.get(field.value);
    if (entry) {
      const brand = window.RivomeshConnections?.brandMark(entry.product);
      if (brand) marker.append(brand);
    }
  }

  function resultMatches(value, intent) {
    if (value?.intent !== intent || !Array.isArray(value.tips) || value.tips.length > tips.length
        || value.tips.some(tip => !tips.includes(tip)) || !Array.isArray(value.diagnostics) || value.diagnostics.length > 60) return false;
    if (intent === 'DIAGNOSE') return value.draft == null;
    return modes.includes(value.draft?.syncMode) && policies.includes(value.draft?.businessStructurePolicy);
  }

  async function accept(state) {
    if (current !== state || !state.result?.draft || !state.request || !bridge.can('TASK_CREATE')) return;
    const payload = {source: state.request.source, sink: state.request.sink, draft: state.result.draft};
    if (state.options.applyDraft) {
      if (state.options.applyDraft(payload) === false) return;
      bridge.notify?.(t('adviceApplied'));
      close();
      return;
    }
    try {
      await navigator.clipboard.writeText(JSON.stringify(payload, null, 2));
      if (current === state) state.notice.dataset.adviceLabel = 'adviceCopied';
    } catch {
      if (current === state) state.notice.dataset.adviceLabel = 'adviceCopyFailed';
    }
    render();
  }

  function renderResult(state) {
    const result = state.result;
    state.output.replaceChildren();
    if (!result) return;
    if (result.draft) {
      const list = element('dl');
      const mode = element('dd', t('adviceMode_' + result.draft.syncMode));
      const policy = element('dd', t('advicePolicy_' + result.draft.businessStructurePolicy));
      list.append(caption('dt', 'adviceMode'), mode, caption('dt', 'advicePolicy'), policy);
      state.output.append(list);
    }
    if (result.intent === 'DIAGNOSE') {
      state.output.append(caption('h3', 'adviceDiagnostic'));
      if (!result.diagnostics.length) state.output.append(caption('p', 'adviceNoDiagnostic'));
      for (const check of result.diagnostics) {
        if (!['SOURCE', 'SINK'].includes(check?.role) || !statuses.includes(check?.status)
            || typeof check.checkId !== 'string' || !/^[A-Z][A-Z0-9_]{0,47}$/.test(check.checkId)) continue;
        const side = t(check.role === 'SOURCE' ? 'adviceSource' : 'adviceSink');
        const diagnostic = t('connectionCheck_' + check.checkId);
        const status = t('connectionCheck_' + check.status);
        state.output.append(element('p', `${side} · ${diagnostic} · ${status}`));
      }
    }
    if (result.tips.length) {
      const list = element('ul');
      for (const tip of result.tips) list.append(caption('li', 'adviceTip_' + tip));
      state.output.append(list);
    }
  }

  function render() {
    const state = current;
    if (!state) return;
    if (!bridge.can('TASK_CREATE') || !bridge.can('ACCOUNT_ADMIN')) { close(); return; }
    state.fields.hidden = !state.available;
    state.fields.disabled = state.loading || state.pending;
    state.more.hidden = !state.next;
    state.generate.disabled = state.fields.disabled || !state.available || !state.consent.checked
      || !selected(state, state.source) || !selected(state, state.sink);
    state.accept.hidden = !state.result?.draft;
    state.error.textContent = state.problem ? bridge.explain(state.problem) : '';
    state.busy.textContent = state.pending ? t('advicePending')
      : state.loading ? t('pending') : state.available === false ? t('adviceUnavailable') : '';
    selectedMark(state, state.source, state.sourceMark);
    selectedMark(state, state.sink, state.sinkMark);
    renderResult(state);
    for (const node of state.dialog.querySelectorAll('[data-advice-label]')) node.textContent = t(node.dataset.adviceLabel);
  }

  function remember(state, entry) {
    if (typeof entry?.id !== 'string' || typeof entry?.revision !== 'string' || typeof entry?.name !== 'string'
        || typeof entry?.product !== 'string' || !entry.roles || typeof entry.roles !== 'object') return;
    const roles = {};
    for (const side of ['SOURCE', 'SINK']) if (Object.hasOwn(entry.roles, side)) roles[side] = true;
    state.connections.set(entry.id, {id: entry.id, revision: entry.revision, name: entry.name, product: entry.product, roles});
  }

  async function load(state, after) {
    if (current !== state || state.loading) return;
    state.loading = true;
    state.problem = null;
    render();
    try {
      if (state.available == null) {
        const status = await bridge.api(route);
        if (current !== state) return;
        state.available = status?.available === true;
      }
      if (!state.available) return;
      const page = await bridge.api('/connections?limit=50' + (after ? '&after=' + encodeURIComponent(after) : ''));
      if (current !== state) return;
      for (const entry of Array.isArray(page.connections) ? page.connections : []) remember(state, entry);
      if (!after) {
        const missing = [...new Set([state.options.source?.id, state.options.sink?.id])]
          .filter(id => typeof id === 'string' && !state.connections.has(id));
        const loaded = await Promise.all(missing.map(id => bridge.api('/connections/' + encodeURIComponent(id))));
        if (current !== state) return;
        for (const entry of loaded) remember(state, entry);
      }
      state.next = typeof page.next === 'string' ? page.next : null;
      setOptions(state, state.source, 'SOURCE', state.options.source);
      setOptions(state, state.sink, 'SINK', state.options.sink);
    } catch (error) {
      if (current === state) state.problem = error?.code ?? 'WORKSPACE_ADVICE_REQUEST_INVALID';
    } finally {
      if (current === state) { state.loading = false; render(); }
    }
  }

  function reset(state) {
    state.consent.checked = false;
    state.request = null;
    state.result = null;
    state.problem = null;
    delete state.notice.dataset.adviceLabel;
    state.notice.textContent = '';
    render();
  }

  async function generate(state) {
    if (current !== state || state.generate.disabled) return;
    const request = {consent: true, intent: state.intent.value, source: selected(state, state.source),
      sink: selected(state, state.sink), destinationStructure: state.structure.value};
    reset(state);
    state.pending = true;
    render();
    try {
      const result = await bridge.api(route, {method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(request)});
      if (current !== state) return;
      if (!resultMatches(result, request.intent)) { state.problem = 'WORKSPACE_ADVICE_MODEL_INVALID'; return; }
      state.request = request;
      state.result = result;
    } catch (error) {
      if (current === state) state.problem = error?.code ?? 'WORKSPACE_ADVICE_MODEL_UNAVAILABLE';
    } finally {
      if (current === state) { state.pending = false; render(); }
    }
  }

  function close() {
    if (!current) return;
    const {dialog} = current;
    current = null;
    dialog.close();
    dialog.remove();
  }

  function open(options = {}) {
    if (!bridge.can('TASK_CREATE') || !bridge.can('ACCOUNT_ADMIN')) return;
    close();
    const dialog = element('dialog');
    const heading = caption('h2', 'workspaceAdvice');
    heading.id = 'workspace-advice-title';
    dialog.setAttribute('aria-labelledby', heading.id);
    const exit = button('close', close);
    dialog.addEventListener('cancel', event => { event.preventDefault(); close(); });
    const fields = element('fieldset');
    const source = element('select'), sink = element('select');
    source.disabled = sink.disabled = Boolean(options.applyDraft);
    const sourceMark = element('span'), sinkMark = element('span');
    const intent = choice(['DRAFT', 'DIAGNOSE'], 'adviceIntent_');
    const structure = choice(['UNKNOWN', 'NEW', 'EXISTING'], 'adviceStructure_');
    const consent = element('input'); consent.type = 'checkbox';
    const rows = element('div', null, 'form-grid');
    rows.append(labelled('adviceSource', source), sourceMark, labelled('adviceSink', sink), sinkMark,
      labelled('advicePurpose', intent), labelled('adviceStructure', structure));
    const busy = element('p', null, 'subtle'), error = element('p', null, 'error'), notice = element('p', null, 'subtle');
    busy.setAttribute('role', 'status'); error.setAttribute('role', 'alert'); notice.setAttribute('role', 'status');
    const output = element('section');
    const footer = element('div');
    const state = {dialog, fields, source, sink, intent, structure, consent, sourceMark, sinkMark, busy, error, notice, output,
      connections: new Map(), options};
    state.more = button('adviceMore', () => load(state, state.next));
    state.generate = button('adviceGenerate', () => generate(state));
    state.accept = button(options.applyDraft ? 'adviceApply' : 'adviceCopy', () => accept(state));
    footer.append(state.generate, state.accept);
    fields.append(rows, state.more, caption('p', 'advicePrivacy'), labelled('adviceConsent', consent));
    for (const input of [source, sink, intent, structure]) input.onchange = () => reset(state);
    consent.onchange = render;
    bridge.layoutDialog(dialog, heading, exit, [fields, busy, error, output, notice], footer);
    document.body.append(dialog);
    current = state;
    render();
    bridge.showManagedDialog(dialog);
    void load(state);
  }

  window.RivomeshWorkspaceAdvice = {open, close, render};
})();
