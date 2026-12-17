(()=>{
'use strict';
const views=window.RivomeshSourceRecoveryViews??=Object.create(null);
function showMysqlQueryEvent(content,review,{text,t}){
 if(!review)return;
 const section=text('section','','callout');
 section.append(text('h3',t('mysqlQueryEvent')));
 if(review.state==='OBSERVED'&&review.event){
  const event=review.event;
  section.append(text('p',event.transactionId),text('p',`${event.logFile} · ${event.startOffset}–${event.endOffset}`));
  if(event.defaultDatabase)section.append(text('p',event.defaultDatabase));
  section.append(text('code',review.fingerprint),text('p',t('mysqlQueryDigest')+' · '+event.decodedSqlSha256));
 }else{
  section.append(text('p',t('mysqlQueryUnavailable')),text('code',review.code||''));
 }
 content.append(section);
}
views.MYSQL={
 review(content,report,ui){showMysqlQueryEvent(content,report.blockedMysqlQueryEvent,ui);}
};
})();

(window.RivomeshRelationalText??=Object.create(null)).mysql={
 "zh": {
  "MYSQL_BINLOG_REQUIRED": "请在源库启用 binlog。",
  "MYSQL_ROW_BINLOG_REQUIRED": "源库 binlog 必须使用 ROW 格式。",
  "MYSQL_FULL_ROW_IMAGE_REQUIRED": "源库 binlog 必须使用 FULL 行镜像。",
  "MYSQL_PARTIAL_JSON_UNSUPPORTED": "请关闭源库的部分 JSON 行镜像，并处理仍需读取的历史 binlog。",
  "MYSQL_COMPRESSED_TX_UNSUPPORTED": "请关闭源库的事务压缩，并处理仍需读取的历史 binlog。",
  "MYSQL_TAGGED_GTID_UNSUPPORTED": "源端包含带标签 GTID。请核对所需日志和受支持的源档案。",
  "MYSQL_GTID_REQUIRED": "请使用完整 GTID 模式并启用 GTID 一致性。",
  "MYSQL_REPLICA_UPDATES_REQUIRED": "请启用副本更新写入 binlog。",
  "MYSQL_VERSION_PROFILE_MISMATCH": "实际 MySQL 版本与配置的预期版本不符。",
  "MYSQL_BINLOG_CONTENT_REVIEW_UNAVAILABLE": "原始事务内容暂时无法读取。请核对原 binlog 和采集租约。",
  "mysqlQueryEvent": "MySQL 原始 binlog Query 事件",
  "mysqlQueryUnavailable": "当前无可核对的原始 Query 事件。",
  "mysqlQueryDigest": "解码 SQL 文本摘要",
  "mysqlDdlReview": "审阅结构变更计划",
  "mysqlDdlApply": "批准并应用",
  "mysqlDdlConfirm": "我已核对源 GTID、变更内容和目标表。",
  "mysqlDdlIndexAdd": "新增索引",
  "mysqlDdlIndexDrop": "删除索引",
  "mysqlDdlIndexRename": "重命名索引",
  "mysqlDdlPending": "已批准的分库结构变更正在恢复。已提交目标会重新核验，全部目标提交后才推进源断点。",
  "MYSQL_DDL_SOURCE_EXCLUSION": "当前订阅有采集排除记录。即使待应用为零，也无法证明结构变更前的数据完整。请核对排除记录和源目标数据，再审阅新基线。",
  "MYSQL_DDL_MIGRATION_PENDING": "请完成已批准的结构变更，再恢复同步。",
  "mysqlDdlPlanChanged": "故障代次已变化，请重新打开采集恢复。",
  "MYSQL_DDL_MIGRATION_APPLIED": "已应用审批结构变更。任务已暂停，可从操作回执中的代次恢复采集。",
  "MYSQL_DDL_OPERATION_REQUIRES_PLAN": "原事件超出审批结构变更的支持范围。",
  "MYSQL_DDL_SOURCE_HEAD_CHANGED": "源已有后续事务，无法核对原 DDL 切点。",
  "MYSQL_DDL_APPROVED_PLAN_CHANGED": "计划内容已变化，请重新审阅。",
  "mysqlDdlUnique": "唯一索引",
  "mysqlDdlOrdinary": "普通索引",
  "mysqlSourceRequirements": "支持有主键和无主键 InnoDB 表、JSON 和受支持的生成列。请启用 GTID 和 ROW/FULL，并为全量快照授予短时读锁权限。"
 },
 "en": {
  "MYSQL_BINLOG_REQUIRED": "Enable binary logging on the source.",
  "MYSQL_ROW_BINLOG_REQUIRED": "The source binary log must use ROW format.",
  "MYSQL_FULL_ROW_IMAGE_REQUIRED": "The source binary log must use FULL row images.",
  "MYSQL_PARTIAL_JSON_UNSUPPORTED": "Disable partial JSON row images and review the retained logs still needed for capture.",
  "MYSQL_COMPRESSED_TX_UNSUPPORTED": "Disable transaction compression and review the retained logs still needed for capture.",
  "MYSQL_TAGGED_GTID_UNSUPPORTED": "The source contains tagged GTIDs. Review the required logs and supported source profile.",
  "MYSQL_GTID_REQUIRED": "Enable full GTID mode and GTID consistency.",
  "MYSQL_REPLICA_UPDATES_REQUIRED": "Enable logging of replica updates.",
  "MYSQL_VERSION_PROFILE_MISMATCH": "The MySQL instance version differs from the configured version.",
  "MYSQL_BINLOG_CONTENT_REVIEW_UNAVAILABLE": "The original transaction is unavailable. Check the source binlog and capture lease.",
  "mysqlQueryEvent": "Original MySQL binlog Query event",
  "mysqlQueryUnavailable": "The original Query event is unavailable.",
  "mysqlQueryDigest": "Decoded SQL text digest",
  "mysqlDdlReview": "Review schema change",
  "mysqlDdlApply": "Approve and apply",
  "mysqlDdlConfirm": "I verified the source GTID, proposed change and destination tables.",
  "mysqlDdlIndexAdd": "Add index",
  "mysqlDdlIndexDrop": "Drop index",
  "mysqlDdlIndexRename": "Rename index",
  "mysqlDdlPending": "Resume the approved change. Rivomesh checks committed destinations and advances capture after all destinations commit.",
  "MYSQL_DDL_SOURCE_EXCLUSION": "This subscription has capture exclusions. Zero pending transactions cannot prove data completeness before the schema change. Check the exclusion history and compare source and target data before reviewing a new baseline.",
  "MYSQL_DDL_MIGRATION_PENDING": "Complete the approved schema change before resuming synchronization.",
  "mysqlDdlPlanChanged": "The failure generation has changed. Reopen capture recovery.",
  "MYSQL_DDL_MIGRATION_APPLIED": "The approved schema change was applied. The task is paused at the resume generation in the receipt.",
  "MYSQL_DDL_OPERATION_REQUIRES_PLAN": "The original event is outside the reviewed schema-change profile.",
  "MYSQL_DDL_SOURCE_HEAD_CHANGED": "Later source transactions prevent verification of the original DDL cut.",
  "MYSQL_DDL_APPROVED_PLAN_CHANGED": "The plan has changed. Review it again.",
  "mysqlDdlUnique": "Unique index",
  "mysqlDdlOrdinary": "Ordinary index",
  "mysqlSourceRequirements": "Keyed and keyless InnoDB tables, JSON and supported generated columns are accepted. Enable GTID and ROW/FULL, and grant short snapshot-lock privileges."
 }
};

(window.RivomeshDdlReviewPlans??=Object.create(null)).TRANSACTION=(plan,profile,{t,presentDdlDestinations})=>{
 if(!plan.destinations)return null;
 const index=plan.index;
 const change=index?t(index.renameTo?'mysqlDdlIndexRename':index.drop?'mysqlDdlIndexDrop':'mysqlDdlIndexAdd')+' · '
  +t(index.sourceUnique?'mysqlDdlUnique':'mysqlDdlOrdinary')+' '+index.name
  +(index.renameTo?' → '+index.renameTo:'')+' ('+index.columns.join(', ')+')'
  :plan.column+' '+plan.mysqlType;
 return {
  title:plan.database+'.'+plan.table+' · '+change,position:plan.sourceGtid,
  destinations:presentDdlDestinations(plan.destinations),pending:'mysqlDdlPending'
 };
};

(()=>{
'use strict';
const source='MYSQL';
const wizardFactories=window.RivomeshCaptureWizards??=Object.create(null);
const connectionFactories=window.RivomeshConnectionSourceWizards??=Object.create(null);
wizardFactories[source]=({$,t,wizardSource,sourceMode})=>{
 const form=$('create-form');
 function insert(selector,markup){
  const anchor=form.querySelector(selector);
  if(anchor){anchor.innerHTML=markup;anchor.replaceWith(anchor.content);}
 }
 insert('[data-flat-source-connection]', `
  <label data-wizard-source="MYSQL"><span data-i18n="sourceHost"></span><input name="sourceHost" required value="127.0.0.1"></label>
  <label data-wizard-source="MYSQL"><span data-i18n="mysqlTopology"></span><select name="mysqlTopology"><option value="AUTO" data-i18n="mysqlAutomaticTopology"></option><option value="GROUP_REPLICATION" data-i18n="mysqlGroupTopology"></option></select></label>
  <label data-wizard-source="MYSQL" class="hidden"><span data-i18n="mysqlGroupNodes"></span><textarea name="mysqlGroupNodes" rows="3" maxlength="4096" autocomplete="off" spellcheck="false" aria-describedby="mysql-group-nodes-hint" disabled></textarea><small id="mysql-group-nodes-hint" data-i18n="mysqlGroupNodesHint"></small></label>
 `);
 insert('[data-flat-source-scope]', `
  <label data-wizard-source="MYSQL"><span data-i18n="port"></span><input name="sourcePort" type="number" required min="1" max="65535" value="3306"></label>
  <label data-wizard-source="MYSQL"><span data-i18n="sourceDatabase"></span><input name="sourceDatabase" required placeholder="business"></label>
  <label data-wizard-source="MYSQL"><span data-i18n="replicationId"></span><input name="serverId" type="number" required min="1" max="4294967295" value="910001"></label>
 `);
 function groupMode(fields){return wizardSource()===source&&fields.mysqlTopology.value==='GROUP_REPLICATION';}
function configure(input,fields){Object.assign(input,{type:source,serverId:Number(fields.serverId.value)});}
function mysqlGroupMembers(value){
 const entries=value.trim().split(/[\n,]+/).map(entry=>entry.trim()).filter(Boolean);
 const members=entries.map(entry=>{
  const match=/^(\[[a-f0-9:.]+\]|[a-z0-9][a-z0-9._-]*):([0-9]{1,5})$/i.exec(entry);
  const port=Number(match?.[2]);
  return match&&port>=1&&port<=65535?{host:match[1].toLowerCase(),port}:null;
 });
 if(members.length<2||members.some(member=>member===null)
   ||new Set(members.map(member=>member.host+':'+member.port)).size!==members.length)return null;
 return members;
}
 return {
  freeFormClusterId:true,configure,requirements:()=> 'mysqlSourceRequirements',
  fields(){
   const fields=form.elements,group=groupMode(fields),active=wizardSource()===source;
   fields.mysqlGroupNodes.disabled=!group;
   fields.mysqlGroupNodes.parentElement.classList.toggle('hidden',!group);
   for(const field of [fields.sourceHost,fields.sourcePort]){
    field.parentElement.classList.toggle('hidden',!active||group);
    field.disabled=!active||group;
   }
  },
  validatePosition(fields){
   fields.mysqlGroupNodes.setCustomValidity(!groupMode(fields)||mysqlGroupMembers(fields.mysqlGroupNodes.value)
    ?'':t('mysqlGroupNodesInvalid'));
  },
  install(){
   form.elements.mysqlTopology.onchange=()=>{sourceMode();window.RivomeshConnections?.syncWizard();};
  },
  clear(){},
  reset(){form.elements.serverId.value=crypto.getRandomValues(new Uint32Array(1))[0]||910001;}
 };
};
connectionFactories[source]=()=>{
 return {
  connectionFields:form=>[form.sourceHost,form.sourcePort,form.mysqlTopology,form.mysqlGroupNodes],
  fillConnection(form,definition){
   try{
    const uri=new URL(definition.endpoint.slice(5)),port=uri.port||3306;
    form.sourceHost.value=uri.hostname;form.sourcePort.value=port;
    const additional=definition.roles?.SOURCE?.mysqlGroup?.additionalMembers||[];
    form.mysqlTopology.value=additional.length?'GROUP_REPLICATION':'AUTO';
    form.mysqlGroupNodes.value=additional.length?[uri.hostname+':'+port,...additional].join(', '):'';
   }catch{form.sourceHost.value='';}
   form.mysqlTopology.onchange();
  }
 };
};
})();

(window.RivomeshLegacyCatalogIdentifierRules??=[]).push({
 workspaceSyntax:'MYSQL',endpointPrefix:'jdbc:mysql://',identifierQuote:'`'
});
