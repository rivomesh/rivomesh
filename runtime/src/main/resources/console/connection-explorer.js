(()=>{
'use strict';
const bridge=window.RivomeshConfiguration,t=bridge.t;
bridge.register({
 explorerOpen:'浏览库表',explorerStreamsOpen:'浏览消息流',explorerTopicsOpen:'浏览主题',explorerClose:'关闭',explorerBack:'返回上一级',explorerNext:'下一页',explorerRefresh:'重新读取',
 explorerPreview:'预览数据',explorerColumns:'查看字段',explorerEmpty:'当前账号在此范围内没有可见对象。',
 explorerExecutor:'目录读取节点',explorerLocalPreview:'从当前控制台预览数据',explorerPreviewScope:'业务行通过当前控制台连接读取。',
 explorerLimited:'预览按行数、列数和字段大小限制。',explorerNull:'NULL',explorerNode:'读取节点',
 explorerRelation:'查看结构详情',explorerNative:'原生格式',explorerPostgres:'PostgreSQL 风格',
 explorerNativeType:'原生类型',explorerProjection:'PostgreSQL 类型',explorerComment:'注释',explorerDefault:'默认值',
 explorerGeneration:'生成表达式',explorerAttributes:'属性',explorerNullable:'可为空',explorerViewDefinition:'视图定义',
 explorerPrimaryKeys:'主键',explorerForeignKeys:'外键',explorerConstraints:'约束',explorerIndexes:'索引',
 explorerDetailUnavailable:'以下内容当前不可读取',explorerTextTruncated:'部分说明超过长度限制，已截断。',
 explorerProjectedNamespace:'PG 风格 Schema 为展示映射，访问对象时仍使用原生路径。',
 explorerProjection_NATIVE:'原生类型',explorerProjection_MAPPED:'已映射',explorerProjection_REVIEW_REQUIRED:'需核对',
 explorerProjection_UNMAPPED:'未映射',
 explorerReason_CHECK_NATIVE_PRECISION:'核对原始数值精度',explorerReason_CHECK_COLLATION:'核对字符集和排序规则',
 explorerReason_CHECK_ALLOWED_VALUES:'核对原有枚举约束',explorerReason_CHECK_JSON_REPRESENTATION:'核对 JSON 表示',
 explorerReason_CHECK_ZERO_DATE:'核对源端零日期',explorerReason_CHECK_SOURCE_TIME_ZONE:'核对源端时区',
 explorerReason_MYSQL_TIME_IS_SIGNED_DURATION:'保留 MySQL 的有符号时长语义',
 explorerReason_NATIVE_TYPE_UNAVAILABLE:'无法读取原生类型',explorerReason_NO_SAFE_NATIVE_MAPPING:'需要自定义转换',
 explorerYes:'是',explorerNo:'否',explorerMeta_name:'名称',explorerMeta_type:'类型',explorerMeta_column:'字段',
 explorerMeta_position:'序号',explorerMeta_direction:'排序',explorerMeta_unique:'唯一',
 explorerMeta_referencedSchema:'引用 Schema',explorerMeta_referencedTable:'引用表',explorerMeta_referencedColumn:'引用字段',
 explorerMeta_viewDefinition:'视图定义',explorerMeta_columns:'字段',explorerMeta_primaryKeys:'主键',
 explorerMeta_foreignKeys:'外键',explorerMeta_constraints:'约束',explorerMeta_indexes:'索引',
 CONNECTION_CATALOG_RELATION_UNAVAILABLE:'此产品暂未开放结构详情。',
 explorer_CATALOG:'数据库',explorer_SCHEMA:'Schema',explorer_TABLE:'表',explorer_COLUMN:'字段',explorer_STREAM:'Redis 消息流',explorer_TOPIC:'Kafka 主题',
 explorerChoose:'使用此对象',explorerRouteScope:'在源端步骤选好同步范围后，可在这里选择该范围内的源表。',
 CONNECTION_EXPLORER_REQUEST_INVALID:'目录请求中的库、Schema、表或分页参数无效。',
 CONNECTION_EXPLORER_SELECTION_INVALID:'目录请求中的库、Schema、表或分页参数无效。',
 CONNECTION_EXPLORER_UNAVAILABLE:'此产品暂不提供目录浏览。',
 CONNECTION_EXPLORER_BUSY:'当前节点正在读取其他连接，请稍后重试。',
 CONNECTION_EXPLORER_TIMEOUT:'读取超时。请核对当前节点到连接地址的访问。',
 CONNECTION_EXPLORER_FORBIDDEN:'连接账号缺少浏览权限。请核对目录读取权限。',
 CONNECTION_EXPLORER_PROFILE_MISMATCH:'连接地址或服务类型与选择的产品不匹配。',
 CONNECTION_EXPLORER_RESPONSE_TOO_LARGE:'目录页超过执行节点回包上限。',
 CONNECTION_EXPLORER_NAMESPACE_TOO_LARGE:'当前消息系统超出浏览范围。可在任务配置中直接填写名称。',
 CONNECTION_EXPLORER_KAFKA_SECURITY_UNAVAILABLE:'Kafka 主题浏览仅支持无需凭据的明文连接。可在任务配置中直接填写主题名称。'
},{
 explorerOpen:'Browse database objects',explorerStreamsOpen:'Browse streams',explorerTopicsOpen:'Browse topics',explorerClose:'Close',explorerBack:'Back',explorerNext:'Next page',
 explorerRefresh:'Refresh',explorerPreview:'Preview rows',explorerColumns:'Columns',
 explorerEmpty:'This account has no visible objects in the selected scope.',
 explorerExecutor:'Catalog executor',explorerLocalPreview:'Preview rows here',explorerPreviewScope:'Row previews use the current console node.',
 explorerLimited:'Row, column and value limits apply.',explorerNull:'NULL',explorerNode:'Read from',
 explorerRelation:'View object details',explorerNative:'Native format',explorerPostgres:'PostgreSQL view',
 explorerNativeType:'Native type',explorerProjection:'PostgreSQL type',explorerComment:'Comment',explorerDefault:'Default',
 explorerGeneration:'Generated expression',explorerAttributes:'Attributes',explorerNullable:'Nullable',explorerViewDefinition:'View definition',
 explorerPrimaryKeys:'Primary keys',explorerForeignKeys:'Foreign keys',explorerConstraints:'Constraints',explorerIndexes:'Indexes',
 explorerDetailUnavailable:'Details unavailable',explorerTextTruncated:'Some text exceeded the length limit and was truncated.',
 explorerProjectedNamespace:'The PostgreSQL schema is a display mapping. Object access uses the native path.',
 explorerProjection_NATIVE:'Native type',explorerProjection_MAPPED:'Mapped',explorerProjection_REVIEW_REQUIRED:'Review required',
 explorerProjection_UNMAPPED:'Unmapped',
 explorerReason_CHECK_NATIVE_PRECISION:'Review native precision',explorerReason_CHECK_COLLATION:'Review character set and collation',
 explorerReason_CHECK_ALLOWED_VALUES:'Review native allowed values',explorerReason_CHECK_JSON_REPRESENTATION:'Review JSON representation',
 explorerReason_CHECK_ZERO_DATE:'Review source zero dates',explorerReason_CHECK_SOURCE_TIME_ZONE:'Review the source time zone',
 explorerReason_MYSQL_TIME_IS_SIGNED_DURATION:'Preserve MySQL signed-duration semantics',
 explorerReason_NATIVE_TYPE_UNAVAILABLE:'Native type unavailable',explorerReason_NO_SAFE_NATIVE_MAPPING:'Custom conversion required',
 explorerYes:'Yes',explorerNo:'No',explorerMeta_name:'Name',explorerMeta_type:'Type',explorerMeta_column:'Column',
 explorerMeta_position:'Position',explorerMeta_direction:'Direction',explorerMeta_unique:'Unique',
 explorerMeta_referencedSchema:'Referenced schema',explorerMeta_referencedTable:'Referenced table',
 explorerMeta_referencedColumn:'Referenced column',explorerMeta_viewDefinition:'View definition',
 explorerMeta_columns:'Columns',explorerMeta_primaryKeys:'Primary keys',explorerMeta_foreignKeys:'Foreign keys',
 explorerMeta_constraints:'Constraints',explorerMeta_indexes:'Indexes',
 CONNECTION_CATALOG_RELATION_UNAVAILABLE:'Object details are unavailable for this product.',
 explorer_CATALOG:'Databases',explorer_SCHEMA:'Schemas',explorer_TABLE:'Tables',explorer_COLUMN:'Columns',explorer_STREAM:'Redis streams',explorer_TOPIC:'Kafka topics',
 explorerChoose:'Use this object',explorerRouteScope:'Choose the source scope in the Source step to make its tables available here.',
 CONNECTION_EXPLORER_REQUEST_INVALID:'Check the database, schema, table and paging fields.',
 CONNECTION_EXPLORER_SELECTION_INVALID:'Check the database, schema, table and paging fields.',
 CONNECTION_EXPLORER_UNAVAILABLE:'Catalog browsing is unavailable for this product.',
 CONNECTION_EXPLORER_BUSY:'This node is reading other connections. Try again shortly.',
 CONNECTION_EXPLORER_TIMEOUT:'The read timed out. Check network access from this node.',
 CONNECTION_EXPLORER_FORBIDDEN:'The connection account lacks permission. Check its catalog read permissions.',
 CONNECTION_EXPLORER_PROFILE_MISMATCH:'Check that the endpoint and server type match the selected product.',
 CONNECTION_EXPLORER_RESPONSE_TOO_LARGE:'The catalogue page exceeds the executor response limit.',
 CONNECTION_EXPLORER_NAMESPACE_TOO_LARGE:'This message service exceeds the browsing limit. Enter the name directly in the task configuration.',
 CONNECTION_EXPLORER_KAFKA_SECURITY_UNAVAILABLE:'Kafka browsing supports credential-free PLAINTEXT connections. Enter the topic name directly in the task configuration.'
});
bridge.register({
 explorerPartitionColumns:'分区列',explorerDorisKeys:'Doris 键模型',explorerMeta_model:'模型',explorerSortingKey:'排序键',explorerPartitionKey:'分区键',
 explorerMeta_distribution:'表分布',explorerMeta_locator:'目录分布标记',explorerMeta_distributionColumns:'分布键列',
 explorerMeta_distributionState:'目录读取结果',explorerDistribution_OBSERVED:'已从当前连接读取',
 explorerDistribution_CATALOG_UNAVAILABLE:'无法读取分布目录',explorerDistribution_DISTRIBUTION_RULE_UNCONFIRMED:'分布规则未确认',
 explorerMeta_kind:'索引种类',explorerIndex_ORDINARY:'普通索引',explorerIndex_GLOBAL_SECONDARY:'全局二级索引（GSI）',
 explorerIndex_PARTITION_INDEX:'分区索引',explorerIndex_UNCONFIRMED:'未确认',
 explorerReason_CHECK_UNSIGNED_RANGE:'核对原生无符号取值范围',
 explorerReason_ORACLE_DATE_INCLUDES_TIME:'Oracle DATE 包含时分秒',
 explorerReason_CHECK_XML_REPRESENTATION:'核对 XML 表示与约束',
 explorerReason_CHECK_COLLATION_AND_EMPTY_STRING_SEMANTICS:'核对排序规则和空字符串语义',
 explorerReason_CHECK_SQL_COMPATIBILITY_MODE:'核对数据库兼容模式',
 explorerReason_CHECK_NATIVE_BINARY_SEMANTICS:'核对原生二进制语义'
},{
 explorerPartitionColumns:'Partition columns',explorerDorisKeys:'Doris key model',explorerMeta_model:'Model',explorerSortingKey:'Sorting key',explorerPartitionKey:'Partition key',
 explorerMeta_distribution:'Table distribution',explorerMeta_locator:'Catalog distribution marker',explorerMeta_distributionColumns:'Distribution key columns',
 explorerMeta_distributionState:'Catalog observation',explorerDistribution_OBSERVED:'Read from the current connection',
 explorerDistribution_CATALOG_UNAVAILABLE:'Distribution catalog unavailable',explorerDistribution_DISTRIBUTION_RULE_UNCONFIRMED:'Distribution rule unconfirmed',
 explorerMeta_kind:'Index kind',explorerIndex_ORDINARY:'Ordinary index',explorerIndex_GLOBAL_SECONDARY:'Global secondary index (GSI)',
 explorerIndex_PARTITION_INDEX:'Partition index',explorerIndex_UNCONFIRMED:'Unconfirmed',
 explorerReason_CHECK_UNSIGNED_RANGE:'Review the native unsigned range',
 explorerReason_ORACLE_DATE_INCLUDES_TIME:'Oracle DATE includes time of day',
 explorerReason_CHECK_XML_REPRESENTATION:'Review XML representation and constraints',
 explorerReason_CHECK_COLLATION_AND_EMPTY_STRING_SEMANTICS:'Review collation and empty-string semantics',
 explorerReason_CHECK_SQL_COMPATIBILITY_MODE:'Review the database compatibility mode',
 explorerReason_CHECK_NATIVE_BINARY_SEMANTICS:'Review native binary semantics'
});
bridge.register({
 explorerFilterPage:'筛选本页对象',explorerApplySelection:'应用勾选',explorerSelected:'已选对象',
 explorerClearSelection:'清空勾选',explorerNoPageMatch:'本页没有匹配对象，可继续浏览下一页。'
},{
 explorerFilterPage:'Filter this page',explorerApplySelection:'Apply selection',explorerSelected:'Selected objects',
 explorerClearSelection:'Clear selection',explorerNoPageMatch:'No matches on this page. Browse the next page for more objects.'
});
const titles={REDIS_STREAMS:'explorerStreamsOpen',KAFKA:'explorerTopicsOpen'};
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
function open(connection,routing=null,picker=null){
 if(!bridge.can('ACCOUNT_ADMIN')||picker&&!picker.current())return;
 const roles=['SOURCE','SINK'].filter(role=>Object.hasOwn(connection.roles||{},role)
  &&(!routing?.roles||routing.roles.includes(role)));
 if(picker&&!roles.includes(picker.role))return;
 close();
 const dialog=text('dialog','','failure-review-dialog'),content=text('section'),controls=text('div','','detail-actions');
 const state={dialog,connection,content,controls,picker,scope:{},selected:new Map(picker?.selected||[]),preview:false,format:null,sequence:0,
  role:picker?.role||roles[0],executor:routing?.executor||'',formats:routing?.formats||[],
  canPreview:routing?.preview!==false&&!routing?.gaussCatalog};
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
  control.onchange=()=>{state[field]=control.value;state.preview=false;state.format=null;state.scope={};state.selected.clear();load(state);};
  label.append(text('span',t(caption)),control);selectors.append(label);
 }
 if(roles.length>1&&!picker)select('role','connectionUsage',roles.map(role=>[role,t('connection_'+role)]));
 if(routing?.nodes&&roles.length)select('executor','explorerExecutor',[['',t('connectionProbeCurrent')],...routing.nodes.map(id=>[id,id])]);
 const actions=text('div','','detail-actions');
 if(picker?.apply){
  const selection=text('span','','subtle'),apply=button('explorerApplySelection',()=>{
   if(!picker.current())return;
   const focus=picker.apply([...state.selected.values()]);
   if(focus===false)return;
   close();
   focus?.focus();
  });
  const reset=button('explorerClearSelection',()=>{
   state.selected.clear();state.updateSelection();
   for(const check of content.querySelectorAll('[data-explorer-selection]'))check.checked=false;
  });
  state.updateSelection=()=>{selection.textContent=t('explorerSelected')+' · '+state.selected.size;};
  state.updateSelection();
  actions.append(selection,reset,apply);
 }
 bridge.layoutDialog(dialog,title,exit,[...(selectors.childElementCount?[selectors]:[]),
  ...(routing?.gaussCatalog?[text('p',t('connectionGaussCatalogScope'),'callout')]:[]),
  ...(picker?.help?[text('p',t(picker.help),'subtle')]:[]),controls,
  ...(picker?.apply?[actions]:[]),content]);
 document.body.append(dialog);
 bridge.showManagedDialog(dialog);
 load(state);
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
 return active===state&&sequence===state.sequence&&bridge.can('ACCOUNT_ADMIN')&&(!state.picker||state.picker.current());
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
function renderRelation(content,relation){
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
 const projected=relation.format==='POSTGRESQL';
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
  ['dorisKeys','explorerDorisKeys',['model','column','position']],
  ['partitionKeys','explorerPartitionColumns',['column','position']],
  ['foreignKeys','explorerForeignKeys',['name','column','referencedSchema','referencedTable','referencedColumn']],
  ['constraints','explorerConstraints',['name','type']],
  ['indexes','explorerIndexes',['name','column','position','direction','unique']]
 ]){
  const entries=relation.constraintsAndIndexes[field];
  if(!entries?.length)continue;
  if(field==='indexes'&&entries.some(entry=>entry.kind))columns.push('kind');
  const section=text('details');
  section.append(text('summary',t(caption)),rowTable(columns.map(key=>t('explorerMeta_'+key)),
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
async function load(state,after=null){
 const sequence=++state.sequence,{scope,preview,format,connection,content,controls}=state;
 if(!current(state,sequence))return;
 const params=new URLSearchParams({revision:connection.revision,...scope,limit:preview?'10':'20'});
 if(format){params.delete('limit');params.set('format',format);}
 if(state.role)params.set('role',state.role);
 if(state.executor&&!preview)params.set('executorNodeId',state.executor);
 if(after)params.set('after',after);
 content.replaceChildren(text('p',t('pending'),'subtle'));
 controls.replaceChildren();
 try{
  const base=(format?'/v1/connections/':'/connections/')+encodeURIComponent(connection.id);
  const page=await bridge.api(base+(format?'/relation?':preview?'/preview?':'/browse?')+params);
  if(!current(state,sequence))return;
  if((state.picker||format)&&page.revision!==connection.revision)throw new Error(t('REVISION_CHANGED'));
  const names=[scope.catalog,scope.schema,scope.table].filter(Boolean);
  const location=names.length?names.join(' / '):connection.name;
  const details=text('p',t('explorerNode')+' · '+page.nodeId+' · '+new Date(page.observedAt).toLocaleString(),'subtle');
  controls.append(button('explorerRefresh',()=>load(state)));
  if(names.length)controls.append(button('explorerBack',()=>{state.preview=false;state.format=null;state.scope=ancestor(scope);load(state);}));
  if(scope.table&&(format||state.canPreview))controls.append(button(preview||format?'explorerColumns':state.executor?'explorerLocalPreview':'explorerPreview',
   ()=>{state.preview=!preview&&!format;state.format=null;load(state);}));
  if(scope.table&&!state.picker&&state.role&&state.formats.includes('NATIVE')){
   if(!format)controls.append(button('explorerRelation',()=>{state.preview=false;state.format='NATIVE';load(state);}));
   else for(const [value,label] of [['NATIVE','explorerNative'],['POSTGRESQL','explorerPostgres']]){
    if(!state.formats.includes(value))continue;
    const option=button(label,()=>{state.format=value;load(state);});
    option.setAttribute('aria-pressed',String(value===format));controls.append(option);
   }
  }
  content.replaceChildren(text('h3',location),details);
  if(format){renderRelation(content,page.relation);return;}
  if(preview){
   if(state.executor)content.append(text('p',t('explorerPreviewScope'),'subtle'));
   if(page.truncated)content.append(text('p',t('explorerLimited'),'subtle'));
   content.append(rowTable(page.columns,page.rows));
   return;
  }
  content.append(text('h4',t('explorer_'+page.kind)));
  if(!page.items.length)content.append(text('p',t('explorerEmpty'),'subtle'));
  else if(page.kind==='COLUMN'){
   content.append(rowTable([t('explorer_COLUMN'),t('connectionProduct')],
    page.items.map(item=>[item.name,item.type])));
 }else{
   const list=text('ul');
   const message=page.kind==='STREAM'||page.kind==='TOPIC';
   for(const item of page.items){
    const row=text('li'),selection=deeper(scope,page.kind,item.name);
    if(message)row.append(text('span',item.name));
    else{
     const navigate=text('button',item.name,'quiet');
     navigate.type='button';navigate.onclick=()=>{
      if(!current(state,sequence))return;
      state.scope=selection;load(state);
     };
     row.append(navigate);
    }
    if(item.type)row.append(text('span',' · '+item.type,'subtle'));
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
     row.prepend(check);row.classList.add('explorer-check-row');
    }else if(!state.picker?.apply&&state.picker?.updates(page.kind,selection,item)){
     const choose=button('explorerChoose',()=>{
      if(!current(state,sequence))return;
      const updates=state.picker.updates(page.kind,selection,item);
      if(!updates)return;
      for(const [input,value] of updates)input.value=value;
      close();
      updates.at(-1)[0].focus();
     });
     choose.setAttribute('aria-label',t('explorerChoose')+' · '+item.name);
     row.append(' ',choose);
    }
    list.append(row);
   }
   if(state.picker){
    const search=text('input'),caption=text('span',t('explorerFilterPage')),label=text('label');
    const empty=text('p',t('explorerNoPageMatch'),'subtle');empty.hidden=true;
    search.type='search';search.autocomplete='off';label.append(caption,search);
    search.oninput=()=>{
     const query=search.value.trim().toLowerCase();
     for(const [index,row] of [...list.children].entries())row.hidden=!page.items[index].name.toLowerCase().includes(query);
     empty.hidden=[...list.children].some(row=>!row.hidden);
    };
    content.append(label,list,empty);
   }else content.append(list);
  }
  if(page.next)content.append(button('explorerNext',()=>load(state,page.next)));
 }catch(error){
  if(!current(state,sequence))return;
  content.replaceChildren(text('p',error.message,'callout warning'));
  if(preview&&state.executor)content.append(text('p',t('explorerPreviewScope'),'subtle'));
  controls.append(button('explorerRefresh',()=>load(state)));
  if(preview||format)controls.append(button('explorerColumns',()=>{state.preview=false;state.format=null;load(state);}));
  if(Object.keys(scope).length)controls.append(button('explorerBack',()=>{state.preview=false;state.format=null;state.scope=ancestor(scope);load(state);}));
 }
}
window.RivomeshConnectionExplorer={open,close,closeInvalidPicker};
})();
