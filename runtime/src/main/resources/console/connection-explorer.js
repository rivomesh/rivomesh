(()=>{
'use strict';
const bridge=window.RivomeshConfiguration,t=bridge.t;
const projectedViews=Object.values(window.RivomeshLegacyJdbcProfiles||{}).flatMap(profile=>profile.catalogViews||[]);
const relationViews=[{format:'NATIVE',caption:'explorerNative'},...projectedViews];
bridge.register({
 explorerOpen:'浏览库表',explorerStreamsOpen:'浏览消息流',explorerTopicsOpen:'浏览主题',explorerClose:'关闭',explorerBack:'返回上一级',explorerNext:'下一页',explorerRefresh:'重新读取',
 explorerPreview:'预览数据',explorerColumns:'查看字段',explorerEmpty:'当前账号在此范围内没有可见对象。',
 explorerExecutor:'目录读取节点',explorerLocalPreview:'从当前控制台预览数据',explorerPreviewScope:'业务行通过当前控制台连接读取。',
 explorerLimited:'预览按行数、列数和字段大小限制。',explorerNull:'NULL',explorerNode:'读取节点',
 explorerRelation:'查看结构详情',explorerNative:'原生格式',
 explorerNativeType:'原生类型',explorerComment:'注释',explorerDefault:'默认值',
 explorerGeneration:'生成表达式',explorerAttributes:'属性',explorerNullable:'可为空',explorerViewDefinition:'视图定义',
 explorerPrimaryKeys:'主键',explorerForeignKeys:'外键',explorerConstraints:'约束',explorerIndexes:'索引',
 explorerDetailUnavailable:'以下内容当前不可读取',explorerTextTruncated:'部分说明超过长度限制，已截断。',
 explorerProjection_NATIVE:'原生类型',explorerProjection_MAPPED:'已映射',explorerProjection_REVIEW_REQUIRED:'需核对',
 explorerProjection_UNMAPPED:'未映射',
 explorerReason_CHECK_NATIVE_PRECISION:'核对原始数值精度',explorerReason_CHECK_COLLATION:'核对字符集和排序规则',
 explorerReason_CHECK_ALLOWED_VALUES:'核对原有枚举约束',explorerReason_CHECK_JSON_REPRESENTATION:'核对 JSON 表示',
 explorerReason_CHECK_ZERO_DATE:'核对源端零日期',explorerReason_CHECK_SOURCE_TIME_ZONE:'核对源端时区',
 explorerReason_NATIVE_TYPE_UNAVAILABLE:'无法读取原生类型',explorerReason_NO_SAFE_NATIVE_MAPPING:'需要自定义转换',
 explorerYes:'是',explorerNo:'否',explorerMeta_name:'名称',explorerMeta_type:'类型',explorerMeta_column:'字段',
 explorerMeta_definition:'定义',explorerMeta_position:'序号',explorerMeta_direction:'排序',explorerMeta_unique:'唯一',
 explorerMeta_referencedSchema:'引用 Schema',explorerMeta_referencedTable:'引用表',explorerMeta_referencedColumn:'引用字段',
 explorerMeta_viewDefinition:'视图定义',explorerMeta_columns:'字段',explorerMeta_primaryKeys:'主键',
 explorerMeta_foreignKeys:'外键',explorerMeta_constraints:'约束',explorerMeta_indexes:'索引',
 CONNECTION_CATALOG_RELATION_UNAVAILABLE:'此产品暂未开放结构详情。',
 explorer_CATALOG:'数据库',explorer_SCHEMA:'Schema',explorer_TABLE:'表',explorer_COLUMN:'字段',explorer_STREAM:'消息流',explorerChoose:'使用此对象',explorerRouteScope:'在源端步骤选好同步范围后，可在这里选择该范围内的源表。',
 CONNECTION_EXPLORER_REQUEST_INVALID:'目录请求中的库、Schema、表或分页参数无效。',
 CONNECTION_EXPLORER_SELECTION_INVALID:'目录请求中的库、Schema、表或分页参数无效。',
 CONNECTION_EXPLORER_UNAVAILABLE:'此产品暂不提供目录浏览。',
 CONNECTION_EXPLORER_BUSY:'当前节点正在读取其他连接，请稍后重试。',
 CONNECTION_EXPLORER_TIMEOUT:'读取超时。请核对当前节点到连接地址的访问。',
 CONNECTION_EXPLORER_NETWORK_UNAVAILABLE:'RivoMesh 执行节点无法访问数据库。请检查地址和端口。同一 Docker 网络使用数据库服务名；Docker Desktop 访问宿主机端口时使用 host.docker.internal。',
 CONNECTION_EXPLORER_AUTHENTICATION_REJECTED:'数据库拒绝登录。请在「连接」中核对使用的账号和密码。',
 CONNECTION_EXPLORER_DRIVER_UNAVAILABLE:'执行节点缺少此产品的 JDBC 驱动。',
 CONNECTION_EXPLORER_TABLE_NOT_VISIBLE:'该对象已删除，或当前账号无法查看。请刷新目录并检查权限。',
 CONNECTION_EXPLORER_FORBIDDEN:'连接账号缺少浏览权限。请核对目录读取权限。',
 CONNECTION_EXPLORER_PROFILE_MISMATCH:'连接地址或服务类型与选择的产品不匹配。',
 CONNECTION_EXPLORER_RESPONSE_TOO_LARGE:'目录页超过执行节点回包上限。',
 CONNECTION_EXPLORER_NAMESPACE_TOO_LARGE:'当前消息系统超出浏览范围。可在任务配置中直接填写名称。'
},{
 explorerOpen:'Browse database objects',explorerStreamsOpen:'Browse streams',explorerTopicsOpen:'Browse topics',explorerClose:'Close',explorerBack:'Back',explorerNext:'Next page',
 explorerRefresh:'Refresh',explorerPreview:'Preview rows',explorerColumns:'Columns',
 explorerEmpty:'This account has no visible objects in the selected scope.',
 explorerExecutor:'Catalog executor',explorerLocalPreview:'Preview rows here',explorerPreviewScope:'Row previews use the current console node.',
 explorerLimited:'Row, column and value limits apply.',explorerNull:'NULL',explorerNode:'Read from',
 explorerRelation:'View object details',explorerNative:'Native format',
 explorerNativeType:'Native type',explorerComment:'Comment',explorerDefault:'Default',
 explorerGeneration:'Generated expression',explorerAttributes:'Attributes',explorerNullable:'Nullable',explorerViewDefinition:'View definition',
 explorerPrimaryKeys:'Primary keys',explorerForeignKeys:'Foreign keys',explorerConstraints:'Constraints',explorerIndexes:'Indexes',
 explorerDetailUnavailable:'Details unavailable',explorerTextTruncated:'Some text exceeded the length limit and was truncated.',
 explorerProjection_NATIVE:'Native type',explorerProjection_MAPPED:'Mapped',explorerProjection_REVIEW_REQUIRED:'Review required',
 explorerProjection_UNMAPPED:'Unmapped',
 explorerReason_CHECK_NATIVE_PRECISION:'Review native precision',explorerReason_CHECK_COLLATION:'Review character set and collation',
 explorerReason_CHECK_ALLOWED_VALUES:'Review native allowed values',explorerReason_CHECK_JSON_REPRESENTATION:'Review JSON representation',
 explorerReason_CHECK_ZERO_DATE:'Review source zero dates',explorerReason_CHECK_SOURCE_TIME_ZONE:'Review the source time zone',
 explorerReason_NATIVE_TYPE_UNAVAILABLE:'Native type unavailable',explorerReason_NO_SAFE_NATIVE_MAPPING:'Custom conversion required',
 explorerYes:'Yes',explorerNo:'No',explorerMeta_name:'Name',explorerMeta_type:'Type',explorerMeta_column:'Column',
 explorerMeta_definition:'Definition',explorerMeta_position:'Position',explorerMeta_direction:'Direction',explorerMeta_unique:'Unique',
 explorerMeta_referencedSchema:'Referenced schema',explorerMeta_referencedTable:'Referenced table',
 explorerMeta_referencedColumn:'Referenced column',explorerMeta_viewDefinition:'View definition',
 explorerMeta_columns:'Columns',explorerMeta_primaryKeys:'Primary keys',explorerMeta_foreignKeys:'Foreign keys',
 explorerMeta_constraints:'Constraints',explorerMeta_indexes:'Indexes',
 CONNECTION_CATALOG_RELATION_UNAVAILABLE:'Object details are unavailable for this product.',
 explorer_CATALOG:'Databases',explorer_SCHEMA:'Schemas',explorer_TABLE:'Tables',explorer_COLUMN:'Columns',explorer_STREAM:'Message streams',explorerChoose:'Use this object',explorerRouteScope:'Choose the source scope in the Source step to make its tables available here.',
 CONNECTION_EXPLORER_REQUEST_INVALID:'Check the database, schema, table and paging fields.',
 CONNECTION_EXPLORER_SELECTION_INVALID:'Check the database, schema, table and paging fields.',
 CONNECTION_EXPLORER_UNAVAILABLE:'Catalog browsing is unavailable for this product.',
 CONNECTION_EXPLORER_BUSY:'This node is reading other connections. Try again shortly.',
 CONNECTION_EXPLORER_TIMEOUT:'The read timed out. Check network access from this node.',
 CONNECTION_EXPLORER_NETWORK_UNAVAILABLE:'The RivoMesh execution node cannot reach the database. Check the address and port. Use the service name on a shared Docker network, or host.docker.internal for a port published on a Docker Desktop host.',
 CONNECTION_EXPLORER_AUTHENTICATION_REJECTED:'The database rejected the login. Check the account and password in Connections.',
 CONNECTION_EXPLORER_DRIVER_UNAVAILABLE:'The execution node is missing the JDBC driver for this product.',
 CONNECTION_EXPLORER_TABLE_NOT_VISIBLE:'This object was removed or is unavailable to the selected account. Refresh the catalog and check permissions.',
 CONNECTION_EXPLORER_FORBIDDEN:'The connection account lacks permission. Check its catalog read permissions.',
 CONNECTION_EXPLORER_PROFILE_MISMATCH:'Check that the endpoint and server type match the selected product.',
 CONNECTION_EXPLORER_RESPONSE_TOO_LARGE:'The catalogue page exceeds the executor response limit.',
 CONNECTION_EXPLORER_NAMESPACE_TOO_LARGE:'This message service exceeds the browsing limit. Enter the name directly in the task configuration.'
});
bridge.register({
 explorerPartitionColumns:'分区列',explorerMeta_model:'模型',explorerSortingKey:'排序键',explorerPartitionKey:'分区键',
 explorerMeta_distribution:'表分布',explorerMeta_locator:'目录分布标记',explorerMeta_distributionColumns:'分布键列',
 explorerMeta_distributionState:'目录读取结果',explorerDistribution_OBSERVED:'已从当前连接读取',
 explorerDistribution_CATALOG_UNAVAILABLE:'无法读取分布目录',explorerDistribution_DISTRIBUTION_RULE_UNCONFIRMED:'分布规则未确认',
 explorerMeta_kind:'索引种类',explorerIndex_ORDINARY:'普通索引',explorerIndex_GLOBAL_SECONDARY:'全局二级索引（GSI）',
 explorerIndex_PARTITION_INDEX:'分区索引',explorerIndex_UNCONFIRMED:'未确认',
 explorerReason_CHECK_UNSIGNED_RANGE:'核对原生无符号取值范围',
 explorerReason_CHECK_XML_REPRESENTATION:'核对 XML 表示与约束',
 explorerReason_CHECK_COLLATION_AND_EMPTY_STRING_SEMANTICS:'核对排序规则和空字符串语义',
 explorerReason_CHECK_SQL_COMPATIBILITY_MODE:'核对数据库兼容模式',
 explorerReason_CHECK_NATIVE_BINARY_SEMANTICS:'核对原生二进制语义'
},{
 explorerPartitionColumns:'Partition columns',explorerMeta_model:'Model',explorerSortingKey:'Sorting key',explorerPartitionKey:'Partition key',
 explorerMeta_distribution:'Table distribution',explorerMeta_locator:'Catalog distribution marker',explorerMeta_distributionColumns:'Distribution key columns',
 explorerMeta_distributionState:'Catalog observation',explorerDistribution_OBSERVED:'Read from the current connection',
 explorerDistribution_CATALOG_UNAVAILABLE:'Distribution catalog unavailable',explorerDistribution_DISTRIBUTION_RULE_UNCONFIRMED:'Distribution rule unconfirmed',
 explorerMeta_kind:'Index kind',explorerIndex_ORDINARY:'Ordinary index',explorerIndex_GLOBAL_SECONDARY:'Global secondary index (GSI)',
 explorerIndex_PARTITION_INDEX:'Partition index',explorerIndex_UNCONFIRMED:'Unconfirmed',
 explorerReason_CHECK_UNSIGNED_RANGE:'Review the native unsigned range',
 explorerReason_CHECK_XML_REPRESENTATION:'Review XML representation and constraints',
 explorerReason_CHECK_COLLATION_AND_EMPTY_STRING_SEMANTICS:'Review collation and empty-string semantics',
 explorerReason_CHECK_SQL_COMPATIBILITY_MODE:'Review the database compatibility mode',
 explorerReason_CHECK_NATIVE_BINARY_SEMANTICS:'Review native binary semantics'
});
bridge.register({
 explorerLocation:'对象路径',explorerFilterPage:'筛选本页对象',explorerApplySelection:'应用勾选',explorerSelected:'已选对象',
 explorerClearSelection:'清空勾选',explorerSelectSchemaLevel:'返回 Schema 列表可勾选同步范围。',
 explorerOpenForTables:'打开数据库或 Schema 后，勾选要同步的表。',
 explorerNoSelectionHere:'此页没有可勾选的对象。',explorerNoPageMatch:'本页没有匹配对象，可继续浏览下一页。'
},{
 explorerLocation:'Object path',explorerFilterPage:'Filter this page',explorerApplySelection:'Apply selection',explorerSelected:'Selected objects',
 explorerClearSelection:'Clear selection',explorerSelectSchemaLevel:'Return to the schema list to select the synchronization scope.',
 explorerOpenForTables:'Open a database or schema to select tables.',
 explorerNoSelectionHere:'This page has no selectable objects.',explorerNoPageMatch:'No matches on this page. Browse the next page for more objects.'
});
const titles={};
for(const [product,{resourceCatalog}] of Object.entries(window.RivomeshLegacyMessages?.brokerWizards||{})){
 if(resourceCatalog)titles[product]=resourceCatalog.caption;
}
for(const [product,{source}] of Object.entries(window.RivomeshLegacyMessages?.products||{})){
 if(source)titles[product]='explorerStreamsOpen';
}
let active=null;
function text(tag,value,className){
 const node=document.createElement(tag);node.textContent=value||'';
 if(className)node.className=className;
 return node;
}
function button(label,action){
 const control=text('button',t(label),'quiet');control.type='button';control.onclick=action;return control;
}
function close(){
 if(!active)return;
 const dialog=active.dialog;active=null;dialog.close();dialog.remove();
}
function allowed(picker){
 if(bridge.tenantAdministrator())return !picker||picker.current();
 if(picker?.tenantCatalog)return bridge.canOpenSqlWorkspace()&&picker.current();
 return bridge.can('ACCOUNT_ADMIN')&&(!picker||picker.current());
}
function open(connection,routing=null,picker=null){
 if(!allowed(picker))return;
 const roles=['SOURCE','SINK','SQL'].filter(role=>Object.hasOwn(connection.roles||{},role)
  &&(!routing?.roles||routing.roles.includes(role)));
 if(picker&&!roles.includes(picker.role))return;
 close();
 const dialog=text('dialog','','failure-review-dialog connection-object-dialog');
 const content=text('section','','catalog-browser-content'),controls=text('div','','detail-actions catalog-browser-actions');
 const state={dialog,connection,content,controls,picker,scope:{...picker?.scope},selected:new Map(picker?.selected||[]),preview:false,format:null,sequence:0,
  role:picker?.role||roles[0],executor:routing?.executor||'',formats:routing?.formats||[],
  canPreview:routing?.preview!==false&&routing?.catalogGuidance?.preview!==false};
 active=state;
 const title=text('h2',t(titles[connection.product]||'explorerOpen')+' · '+connection.name);
 dialog.setAttribute('aria-label',title.textContent);
 const exit=button('explorerClose',close);
 dialog.addEventListener('cancel',event=>{event.preventDefault();close();});
 const selectors=text('div','','form-grid');
 function select(field,caption,choices){
  const label=text('label'),control=text('select');
  for(const [value,name] of choices){const option=text('option',name);option.value=value;control.append(option);}
  control.value=state[field];
  control.onchange=()=>{state[field]=control.value;state.preview=false;state.format=null;state.scope={...picker?.scope};state.selected.clear();state.updateSelection?.();load(state);};
  label.append(text('span',t(caption)),control);selectors.append(label);
 }
 if(roles.length>1&&!picker)select('role','connectionUsage',roles.map(role=>[role,t('connection_'+role)]));
 if(routing?.nodes&&roles.length)select('executor','explorerExecutor',[['',t('connectionProbeCurrent')],...routing.nodes.map(id=>[id,id])]);
 const actions=text('div','','detail-actions');
 if(picker?.apply){
  const selection=text('span','','subtle'),error=text('span','','error');
  const canClearSavedSelection=picker.allowEmpty&&state.selected.size>0;
  error.setAttribute('role','alert');
  const apply=button('explorerApplySelection',()=>{
   if(apply.disabled||!picker.current())return;
   const focus=picker.apply([...state.selected.values()]);
   if(focus===false)return;
   if(typeof focus==='string'){error.textContent=t(focus);return;}
   close();
   focus?.focus();
  });
  apply.className='primary';
  const reset=button('explorerClearSelection',()=>{
   state.selected.clear();state.updateSelection();
   for(const check of content.querySelectorAll('[data-explorer-selection]'))check.checked=false;
  });
  selection.setAttribute('aria-live','polite');
  state.updateSelection=(selectable=state.selectableOnPage)=>{
   state.selectableOnPage=selectable;
   const count=state.selected.size;
   actions.hidden=!selectable&&!count&&!canClearSavedSelection;
   reset.disabled=count===0;
   apply.disabled=count===0&&!canClearSavedSelection;
   selection.textContent=t('explorerSelected')+' · '+count;
   error.textContent='';
  };
  state.updateSelection();
  actions.append(selection,reset,apply,error);
 }
 bridge.layoutDialog(dialog,title,exit,[...(selectors.childElementCount?[selectors]:[]),
  ...(routing?.catalogGuidance?.message?[text('p',t(routing.catalogGuidance.message),'callout')]:[]),
  ...(picker?.help?[text('p',t(picker.help),'subtle')]:[]),controls,content],picker?.apply?actions:undefined);
 document.body.append(dialog);
 bridge.showManagedDialog(dialog);
 load(state);
}
function browseScope(state,scope){
 state.preview=false;state.format=null;state.scope=scope;load(state,null,true);
}
function showLocation(state,scope,names){
 const path=text('nav','','catalog-location');
 path.setAttribute('aria-label',t('explorerLocation'));
 const root=buttonForScope(state,state.connection.name,{},'DATABASE',!names.length);
 path.append(root);
 const partial={};
 for(const [field,kind] of [['catalog','DATABASE'],['schema','SCHEMA'],['table','TABLE']]){
  if(!scope[field])continue;
  partial[field]=scope[field];
  path.append(text('span','/','subtle'),buttonForScope(state,scope[field],{...partial},kind,
   Object.keys(partial).length===names.length));
 }
 return path;
}
function buttonForScope(state,caption,scope,kind,current){
 const item=text(current?'span':'button','','catalog-crumb');
 item.append(bridge.catalogObjectIcon(kind),text('span',caption));
 if(current)item.setAttribute('aria-current','location');
 else {item.type='button';item.onclick=()=>browseScope(state,scope);}
 return item;
}
function ancestor(scope){
 const parent={...scope},key=['table','schema','catalog'].find(field=>field in scope);
 if(key)delete parent[key];
 return parent;
}
function deeper(scope,kind,name){
 const field={CATALOG:'catalog',SCHEMA:'schema',TABLE:'table',STREAM:'stream',TOPIC:'topic'}[kind];
 return {...scope,[field]:name};
}
function current(state,sequence){
 return active===state&&sequence===state.sequence&&allowed(state.picker);
}
function closeInvalidPicker(){
 if(active?.picker&&!active.picker.current())close();
}
function rowTable(headers,rows){
 const viewport=text('div','','structure-table'),table=text('table'),head=text('thead'),body=text('tbody'),title=text('tr');
 for(const heading of headers)title.append(text('th',heading));
 head.append(title);
 for(const values of rows){
  const row=text('tr');
  for(const value of values)row.append(text('td',value==null?t('explorerNull'):value));
  body.append(row);
 }
 table.append(head,body);viewport.append(table);
 return viewport;
}
function renderRelation(content,relation,product){
 const nativeSections=(bridge.catalogSnapshot?.(product)?.catalogSections||[]).map(({field,caption,columns})=>
  [field,bridge.nativeLabel?.(product,caption)||caption,[...columns]]);
 if(relation.schema!==relation.nativeSchema)
  content.append(text('p',relation.catalog+' / '+relation.schema+' / '+relation.table+' · '+t('explorerProjectedNamespace'),'callout'));
 if(relation.comment)content.append(text('p',relation.comment));
 const storage=relation.constraintsAndIndexes?.storage;
 if(storage){
  const fields=[['engine','connectionProduct'],['primaryKeyExpression','explorerPrimaryKeys'],
   ['sortingKey','explorerSortingKey'],['partitionKey','explorerPartitionKey']];
  const entries=fields.filter(([field])=>storage[field]);
  if(entries.length)content.append(rowTable([t('explorerAttributes'),t('explorerNative')],
   entries.map(([field,caption])=>[t(caption),storage[field]])));
 }
 const distribution=relation.nativeAttributes?.distribution;
 if(distribution){
  content.append(text('h4',t('explorerMeta_distribution')));
  const entries=[[t('explorerMeta_distributionState'),t('explorerDistribution_'+distribution.state)]];
  if(distribution.locator)entries.push([t('explorerMeta_locator'),distribution.locator]);
  if(distribution.columns?.length)entries.push([t('explorerMeta_distributionColumns'),distribution.columns.join(' / ')]);
  content.append(rowTable([t('explorerAttributes'),t('explorerNative')],entries));
 }
 if(relation.textTruncated)content.append(text('p',t('explorerTextTruncated'),'subtle'));
 if(relation.viewDefinition){
  const definition=text('details');
  definition.append(text('summary',t('explorerViewDefinition')),text('pre',relation.viewDefinition));
  content.append(definition);
 }
 const projected=projectedViews.some(view=>view.format===relation.format);
 const headings=['explorer_COLUMN','explorerNativeType',...(projected?['explorerProjection']:[]),
  'explorerNullable','explorerComment','explorerDefault','explorerGeneration','explorerAttributes'].map(t);
 content.append(rowTable(headings,relation.columns.map(column=>{
  const mapping=column.projection;
  const projection=mapping&&[mapping.type,t('explorerProjection_'+mapping.status),
   mapping.reason&&t('explorerReason_'+mapping.reason)].filter(Boolean).join(' · ');
  return [column.name,column.nativeType,...(projected?[projection]:[]),relation.unavailable.includes('nullability')?null:t(column.nullable?'explorerYes':'explorerNo'),
   column.comment,column.defaultExpression,column.generatedExpression,column.attributes];
 })));
 for(const [field,caption,columns] of [
  ['primaryKeys','explorerPrimaryKeys',['name','column','position']],
  ...nativeSections,
  ['partitionKeys','explorerPartitionColumns',['column','position']],
  ['foreignKeys','explorerForeignKeys',['name','column','referencedSchema','referencedTable','referencedColumn']],
  ['constraints','explorerConstraints',['name','type','definition']],
  ['indexes','explorerIndexes',['name','column','position','direction','unique']]
 ]){
  const entries=relation.constraintsAndIndexes[field];
  if(!entries?.length)continue;
  if(field==='indexes'&&entries.some(entry=>entry.kind))columns.push('kind');
  const section=text('details','','catalog-property');
  const heading=text('summary',t(caption));
  heading.prepend(bridge.catalogObjectIcon(field==='indexes'?'INDEX':'KEY'));
  section.append(heading,rowTable(columns.map(key=>t('explorerMeta_'+key)),
   entries.map(entry=>columns.map(key=>{
    const value=entry[key];
    if(typeof value==='boolean')return t(value?'explorerYes':'explorerNo');
    return key==='kind'&&value?t('explorerIndex_'+value):value;
   }))));
  content.append(section);
 }
 const unavailable=relation.unavailable.filter(key=>key&&(key!=='distribution'||!distribution));
 if(unavailable.length)content.append(text('p',t('explorerDetailUnavailable')+' · '+
  unavailable.map(key=>t('explorerMeta_'+key)).join(' / '),'callout warning'));
}
async function restrictedPage({connection,scope}){
 const query=new URLSearchParams({revision:connection.revision});
 const path='/connections/'+encodeURIComponent(connection.id)+'/query-catalog?';
 const root=await bridge.resourceApi(path+query);
 const page=(kind,items)=>({kind,items,revision:connection.revision});
 if(!scope.catalog&&root.database)return page('CATALOG',[{name:root.database}]);
 if(scope.catalog&&scope.catalog!==root.database)throw new Error(t('REVISION_CHANGED'));
 if(!scope.schema){
  const names=root.schemas??[...new Set(root.relations.map(table=>table.schema))];
  return page('SCHEMA',names.map(name=>({name})));
 }
 let tables=root.relations;
 if(root.schemas){
  if(!root.schemas.includes(scope.schema))throw new Error(t('REVISION_CHANGED'));
  query.set('schema',scope.schema);
  tables=(await bridge.resourceApi(path+query)).relations;
 }
 const rows=tables.filter(table=>table.schema===scope.schema);
 if(!scope.table)return page('TABLE',rows);
 return page('COLUMN',rows.find(table=>table.name===scope.table)?.columns||[]);
}
async function load(state,after=null,focusLocation=false){
 const sequence=++state.sequence,{scope,preview,format,connection,content,controls}=state;
 if(!current(state,sequence))return;
 const params=new URLSearchParams({revision:connection.revision,...scope,limit:preview?'10':'20'});
 if(format){params.delete('limit');params.set('format',format);}
 if(state.role)params.set('role',state.role);
 if(state.executor&&!preview)params.set('executorNodeId',state.executor);
 if(after)params.set('after',after);
 if(state.picker&&!preview&&!format)params.set('businessOnly','true');
 content.replaceChildren(text('p',t('pending'),'subtle'));
 controls.replaceChildren();
 state.updateSelection?.(false);
 try{
  const base=(format?'/v1/connections/':'/connections/')+encodeURIComponent(connection.id);
  const requestPath=base+(format?'/relation?':preview?'/preview?':'/browse?');
  let page;
  for(let read=0;read<5;read++){
   if(state.picker?.tenantCatalog){
    if(preview||format||state.executor)return;
    page=await restrictedPage(state);
   }else if(bridge.tenantAdministrator()){
    if(preview||state.executor)return;
    page=await bridge.resourceApi(requestPath.replace(/^\/v1\//,'/')+params);
   }else page=await bridge.api(requestPath+params);
   if(!current(state,sequence))return;
   if((state.picker||format)&&page.revision!==connection.revision)throw new Error(t('REVISION_CHANGED'));
   if(!state.picker||preview||format||page.items.length||!page.next)break;
   params.set('after',page.next);
  }
  const names=[scope.catalog,scope.schema,scope.table].filter(Boolean);
  const details=state.picker?.tenantCatalog?text('p',connection.name,'subtle'):text('p',t('explorerNode')+' · '+page.nodeId+' · '+new Date(page.observedAt).toLocaleString(),'subtle catalog-observation');
  controls.append(button('explorerRefresh',()=>load(state)));
  if(names.length)controls.append(button('explorerBack',()=>browseScope(state,ancestor(scope))));
  if(scope.table&&!bridge.tenantAdministrator()&&(format||state.canPreview))controls.append(button(preview||format?'explorerColumns':state.executor?'explorerLocalPreview':'explorerPreview',
   ()=>{state.preview=!preview&&!format;state.format=null;load(state);}));
  if(scope.table&&!state.picker&&state.role&&state.formats.includes('NATIVE')){
   if(!format)controls.append(button('explorerRelation',()=>{state.preview=false;state.format='NATIVE';load(state);}));
   else for(const {format:value,caption:label} of relationViews){
    if(!state.formats.includes(value))continue;
    const option=button(label,()=>{state.format=value;load(state);});
    option.setAttribute('aria-pressed',String(value===format));controls.append(option);
   }
  }
  const path=showLocation(state,scope,names);
  content.replaceChildren(path,details);
  if(focusLocation){path.tabIndex=-1;path.focus({preventScroll:true});}
  if(format){renderRelation(content,page.relation,connection.product);return;}
  if(preview){
   if(state.executor)content.append(text('p',t('explorerPreviewScope'),'subtle'));
   if(page.truncated)content.append(text('p',t('explorerLimited'),'subtle'));
   content.append(rowTable(page.columns,page.rows));
   return;
  }
  const title=text('h3',t('explorer_'+page.kind),'catalog-section-title');
  title.prepend(bridge.catalogObjectIcon(bridge.catalogObjectKind(page.kind)));
  content.append(title);
  if(!page.items.length)content.append(text('p',t('explorerEmpty'),'subtle'));
  else if(page.kind==='COLUMN'){
   content.append(rowTable([t('explorerMeta_name'),t('explorerNativeType')],
    page.items.map(item=>[item.name,item.type])));
 }else{
   const list=text('ul','','catalog-object-list');
   const message=page.kind==='STREAM'||page.kind==='TOPIC';
   for(const item of page.items){
    const row=text('li','','catalog-object-row'),selection=deeper(scope,page.kind,item.name);
    const object=text(message?'span':'button','','catalog-object-name');
    object.append(bridge.catalogObjectIcon(bridge.catalogObjectKind(page.kind,item.type)),text('span',item.name));
    if(!message){
     object.type='button';object.onclick=()=>{
      if(current(state,sequence))browseScope(state,selection);
     };
    }
    row.append(object);
    if(item.type)row.append(text('span',item.type,'catalog-object-type'));
    const entry={kind:page.kind,scope:selection,item};
    if(state.picker?.apply&&state.picker.eligible(entry)){
     const key=JSON.stringify([page.kind,selection]);
     const check=text('input');check.type='checkbox';check.dataset.explorerSelection='';
     check.checked=state.selected.has(key);
     check.setAttribute('aria-label',t('explorerChoose')+' · '+item.name);
     check.onchange=()=>{
      if(!current(state,sequence))return;
      if(check.checked)state.selected.set(key,entry);
      else state.selected.delete(key);
      state.updateSelection();
     };
     row.prepend(check);
    }else if(!state.picker?.apply&&state.picker?.updates(page.kind,selection,item)){
     const choose=button('explorerChoose',()=>{
      if(!current(state,sequence))return;
      const updates=state.picker.updates(page.kind,selection,item);
      if(!updates)return;
      const onChoose=state.picker.onChoose;
      if(!onChoose)for(const [input,value] of updates)input.value=value;
      const focus=onChoose?onChoose(page.kind,selection,item):updates.at(-1)[0];
      close();
      focus?.focus();
     });
     choose.setAttribute('aria-label',t('explorerChoose')+' · '+item.name);
     row.append(choose);
    }
    list.append(row);
   }
   const selectable=()=>Boolean(list.querySelector('.catalog-object-row:not([hidden]) [data-explorer-selection]'));
   state.updateSelection?.(selectable());
   if(state.picker?.apply&&!state.selectableOnPage){
    const kind=state.picker.selectionKind;
    const hint=kind==='SCHEMA'&&page.kind==='TABLE'?'explorerSelectSchemaLevel'
     :kind==='TABLE'&&['CATALOG','SCHEMA'].includes(page.kind)?'explorerOpenForTables':'explorerNoSelectionHere';
    content.append(text('p',t(hint),'subtle'));
   }
   const search=text('input'),caption=text('span',t('explorerFilterPage')),label=text('label','','catalog-filter');
   const empty=text('p',t('explorerNoPageMatch'),'subtle');empty.hidden=true;
   search.type='search';search.autocomplete='off';label.append(caption,search);
   search.oninput=()=>{
    const query=search.value.trim().toLowerCase();
    let matched=false;
    for(const [index,row] of [...list.children].entries()){
     const name=page.items[index].name.toLowerCase();
     row.hidden=state.picker?.glob&&/[*?]/.test(query)?!window.RivomeshDatasetEditor.matches(query,name):!name.includes(query);
     if(!row.hidden)matched=true;
    }
    empty.hidden=matched;
    state.updateSelection?.(selectable());
   };
   if(state.picker?.glob&&state.selectableOnPage){
    search.placeholder='orders_*';
    const select=text('button',document.documentElement.lang.startsWith('zh')?'勾选本页匹配':'Select page matches','quiet');
    select.type='button';select.onclick=()=>{
     for(const check of list.querySelectorAll('.catalog-object-row:not([hidden]) [data-explorer-selection]:not(:checked)'))check.click();
    };
    label.append(select);
   }
   content.append(label,list,empty);
  }
  if(page.next)content.append(button('explorerNext',()=>load(state,page.next,true)));
 }catch(error){
  if(!current(state,sequence))return;
  content.replaceChildren(text('p',error.message,'callout warning'));
  if(preview&&state.executor)content.append(text('p',t('explorerPreviewScope'),'subtle'));
  controls.append(button('explorerRefresh',()=>load(state)));
  if(preview||format)controls.append(button('explorerColumns',()=>{state.preview=false;state.format=null;load(state);}));
  if(Object.keys(scope).length)controls.append(button('explorerBack',()=>browseScope(state,ancestor(scope))));
 }
}
window.RivomeshConnectionExplorer={open,close,closeInvalidPicker};
})();
