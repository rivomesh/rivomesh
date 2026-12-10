(()=>{'use strict';
const bridge=window.RivomeshConfiguration,$=id=>document.getElementById(id),t=key=>bridge.t(key);
bridge.register({auditTitle:'安全审计',auditHelp:'按序号从旧到新查看；每页100条。导出当前页包含链校验信息。完整流式导出可使用审计工具。SQL 记录包含脱敏语句与结果摘要。审计不保存配置正文、凭据或数据行。',auditReload:'刷新保留窗口',auditExport:'导出当前页',auditNext:'下一页',auditProof:'校验与保留边界',auditWindow:'当前页 / 保留窗口',auditSequence:'序号 / 时间',auditActor:'身份 / 角色',auditAction:'事件 / 操作',auditTask:'任务 / 账号',auditResult:'结果',auditCorrelation:'关联标识',auditRetained:'保留上限',auditUnavailable:'审计存储不可用，管理请求已阻止。检查持久目录、容量及备份。',AUDIT_UNAVAILABLE:'审计不可用，管理请求已阻止；已提交操作的结果会从持久待写记录恢复。',AUDIT_HISTORY_EXPIRED:'保留窗口已前移，请刷新；旧窗口不能作为完整导出。',AUDIT_HISTORY_CHANGED:'审计窗口已变化，请重新读取。'},
{auditTitle:'Security audit',auditHelp:'Oldest first, 100 events per page. Page exports include chain proofs; use the audit tool for a streaming full export. Events exclude configuration bodies, credentials and data rows.',auditReload:'Refresh retained window',auditExport:'Export this page',auditNext:'Next page',auditProof:'Integrity and retention boundary',auditWindow:'Page / retained window',auditSequence:'Sequence / time',auditActor:'Identity / role',auditAction:'Event / action',auditTask:'Task / account',auditResult:'Result',auditCorrelation:'Correlation',auditRetained:'Retention limit',auditUnavailable:'Audit storage is unavailable; management requests are blocked. Check persistent storage, capacity and backups.',AUDIT_UNAVAILABLE:'Audit unavailable; management requests are blocked. Committed operation results recover from the durable outbox.',AUDIT_HISTORY_EXPIRED:'Retention advanced. Refresh; the old window cannot be a complete export.',AUDIT_HISTORY_CHANGED:'The audit window changed. Reload.'});
let state=null,generation=0;
bridge.register({auditScope:'审计来源',auditCluster:'集群任务与安全事件',auditLocal:'本节点安全事件'},
 {auditScope:'Audit source',auditCluster:'Cluster task and security events',auditLocal:'Local node security events'});
function node(tag,value){const element=document.createElement(tag);element.textContent=value==null?'':String(value);return element;}
function current(ticket){return state&&state.generation===ticket&&bridge.can('AUDIT_READ');}
function auditPath(){return state.scope==='cluster'?'/cluster/audit':'/audit';}
bridge.register({
 auditFilter:'筛选审计日志',auditFrom:'开始时间',auditTo:'结束时间',auditFilterActor:'账号 ID',
 auditFilterNode:'节点 ID',auditFilterTask:'任务 ID',auditFilterConnection:'连接 ID',auditFilterAction:'操作代码',
 auditFilterOutcome:'执行结果',auditFilterCode:'错误码',auditFilterRequest:'请求 ID 或关联 ID',
 auditApply:'应用筛选',auditClear:'清除筛选',auditFilteredExport:'导出本页筛选结果',
 auditSql:'脱敏 SQL 与执行摘要',auditFilteredWindow:'筛选结果',auditSqlReturned:'返回行数',
 auditSqlAffected:'影响行数',auditSqlTruncated:'结果已截断'
},{
 auditFilter:'Filter audit events',auditFrom:'Start time',auditTo:'End time',auditFilterActor:'Account ID',
 auditFilterNode:'Node ID',auditFilterTask:'Task ID',auditFilterConnection:'Connection ID',auditFilterAction:'Action code',
 auditFilterOutcome:'Outcome',auditFilterCode:'Error code',auditFilterRequest:'Request or correlation ID',
 auditApply:'Apply filters',auditClear:'Clear filters',auditFilteredExport:'Export filtered page',
 auditSql:'Redacted SQL and execution summary',auditFilteredWindow:'Filtered results',auditSqlReturned:'Rows returned',
 auditSqlAffected:'Rows affected',auditSqlTruncated:'Results truncated'
});

function sqlDetails(sql){
 const details=node('details','');
 details.append(node('summary',t('auditSql')));
 if(sql.statement)details.append(node('pre',sql.statement));
 const lines=[sql.executor,sql.role,sql.outcome,sql.elapsedMillis==null?null:sql.elapsedMillis+' ms',
  sql.returnedRows==null?null:t('auditSqlReturned')+' · '+sql.returnedRows,
  sql.affectedRows==null?null:t('auditSqlAffected')+' · '+sql.affectedRows,
  sql.truncated?t('auditSqlTruncated'):null,sql.sqlState?'SQLSTATE '+sql.sqlState:null];
 details.append(node('p',lines.filter(Boolean).join(' · ')));
 return details;
}
function render(){
 $('audit-nav').disabled=!bridge.can('AUDIT_READ');if(!bridge.can('AUDIT_READ')&&state){bridge.openPage('tasks');return;}
 document.querySelectorAll('[data-audit-i18n]').forEach(element=>element.textContent=t(element.dataset.auditI18n));
 const page=state?.page,busy=Boolean(state?.busy);$('audit-reload').disabled=busy||!state;$('audit-export').disabled=busy||!page;$('audit-next').disabled=busy||page?.next==null;
 $('audit-scope-row').classList.toggle('hidden',!bridge.session()?.ratisTaskCommands);$('audit-scope').disabled=busy||!state;
 if(state)$('audit-scope').value=state.scope;
 $('audit-proof-panel').hidden=!page||page.filtered===true;
 $('audit-export').textContent=t(page?.filtered?'auditFilteredExport':'auditExport');
 $('audit-window').textContent=page?t(page.filtered?'auditFilteredWindow':'auditWindow')+' · '+page.after+' → '+page.through+(page.retentionEvents==null?'':' · '+t('auditRetained')+': '+page.retentionEvents):'';
 $('audit-proof').textContent=page?JSON.stringify({storeId:page.storeId,anchorSequence:page.anchorSequence,anchorHash:page.anchorHash,after:page.after,previousHash:page.previousHash,through:page.through,throughHash:page.throughHash,lastSequence:page.lastSequence,lastHash:page.lastHash,next:page.next},null,2):'';
 const root=$('audit-events');root.replaceChildren();if(!page)return;
 const table=node('table',''),head=node('tr','');['auditSequence','auditActor','auditAction','auditTask','auditResult','auditCorrelation'].forEach(label=>head.append(node('th',t(label))));const thead=node('thead','');thead.append(head);table.append(thead);const body=node('tbody','');
 for(const event of page.events){const row=node('tr','');const origin=event.originNodeId?'\n'+event.originNodeId+' #'+event.originSequence:'';const values=[event.sequence+'\n'+event.at+origin,[event.actorId||'—',event.actorRole||''].join('\n'),[event.kind,event.action||''].join('\n'),event.taskId||event.subjectId||'—',[event.status||'',event.httpStatus||'',event.code||''].filter(Boolean).join('\n'),event.correlation||event.operationHash||event.id];for(const [index,value] of values.entries()){const cell=node('td',value);if(index===4&&event.sql)cell.append(sqlDetails(event.sql));row.append(cell);}body.append(row);}table.append(body);root.append(table);
}
async function load(next=false){
 if(!state||state.busy||!bridge.can('AUDIT_READ'))return;const ticket=state.generation,previous=state.page;
 state.busy=true;$('audit-error').textContent='';render();
 try{
  const query=new URLSearchParams(state.filters);
  if(next){query.set('after',previous.next);query.set('through',previous.through);}
  query.set('limit','100');
  const page=await bridge.api(auditPath()+'?'+query);
  if(!current(ticket))return;
  state.page=page;
 }
 catch(error){if(current(ticket))$('audit-error').textContent=error.message;}
 finally{if(current(ticket)){state.busy=false;render();}}
}
function close(){generation++;state=null;$('audit-filters').reset();$('audit-filter-panel').open=false;$('audit-events').replaceChildren();$('audit-proof').textContent='';$('audit-window').textContent='';$('audit-error').textContent='';$('audit-proof-panel').open=false;$('audit-proof-panel').hidden=true;}
async function open(){
 if(!bridge.can('AUDIT_READ'))return;
 bridge.openPage('audit');
 if(state)return;
 state={generation:++generation,page:null,busy:false,scope:bridge.session()?.ratisTaskCommands?'cluster':'local',filters:{}};
 await load();
}
async function exportPage(){
 if(!state||state.busy||!state.page||!bridge.can('AUDIT_READ'))return;const ticket=state.generation,page=state.page;state.busy=true;render();$('audit-error').textContent='';
 try{const exported=page.filtered?{...page,filters:state.filters}:await bridge.api(auditPath()+'/export?after='+page.after+'&through='+page.through+'&limit=100');if(!current(ticket))return;
  if(exported.storeId!==page.storeId||exported.after!==page.after||exported.through!==page.through||exported.previousHash!==page.previousHash||exported.throughHash!==page.throughHash)throw new Error(t('AUDIT_HISTORY_CHANGED'));
  const blob=new Blob([JSON.stringify(exported,null,2)+'\n'],{type:'application/json'}),url=URL.createObjectURL(blob),link=node('a','');link.href=url;link.download='rivomesh-audit-'+(page.filtered?'filtered-':'')+page.after+'-'+(page.events.at(-1)?.sequence||page.after)+'.json';link.click();setTimeout(()=>URL.revokeObjectURL(url),0);
 }catch(error){if(current(ticket))$('audit-error').textContent=error.message;}
 finally{if(current(ticket)){state.busy=false;render();}}
}
$('audit-nav').onclick=open;$('audit-reload').onclick=()=>load();$('audit-next').onclick=()=>load(true);$('audit-export').onclick=exportPage;
$('audit-scope').onchange=()=>{if(!state||state.busy)return;state={generation:++generation,page:null,busy:false,scope:$('audit-scope').value,filters:state.filters};load();};
$('audit-filters').onsubmit=event=>{
 event.preventDefault();
 if(!state||state.busy)return;
 const filters={};
 for(const [name,entered] of new FormData(event.currentTarget)){
  const value=entered.trim();
  if(value)filters[name]=name==='from'||name==='to'?new Date(value).toISOString():value;
 }
 state.filters=filters;
 state.page=null;
 load();
};
$('audit-clear-filters').onclick=()=>{
 if(!state||state.busy)return;
 $('audit-filters').reset();
 state.filters={};
 state.page=null;
 load();
};
window.RivomeshAudit={close,render,translate:render};render();
})();
