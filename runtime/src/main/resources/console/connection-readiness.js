(()=>{
'use strict';
const bridge=window.RivomeshConfiguration,t=bridge.t;
const productProfiles=Object.values(window.RivomeshLegacyJdbcProfiles||{});
const profileMap=key=>Object.assign({},...productProfiles.map(profile=>profile[key]));
const profileValues=key=>new Set(productProfiles.flatMap(profile=>profile[key]||[]));
const items={
 ...profileMap('readiness'),
 LOGIN:['登录','Sign-in','请连接管理员核对连接地址、数据库账号和凭据，在「连接」编辑后重新检查。','Ask the connection administrator to verify the endpoint, database account and credential, then edit the saved connection and rerun the check.'],
 CONNECTION_PRODUCT_PROFILE:['数据库产品','Database product','请连接管理员对照配置选择的数据库产品和实例实际引擎。可用同一个账号执行下方 SQL 确认。','Ask the connection administrator to compare the configured product with the actual engine. Run the SQL below with the same account to verify.'],
 JOURNAL_PROFILE:['日志库档案','Journal database profile','请核对档案要求的数据库版本、可写入口和日志对象。','Check the database version, writable endpoint and journal objects required by this profile.'],
 MPP_JOURNAL_DATABASE:['日志 Schema 可见性','Journal schema visibility','请核对日志库名与账号的可见权限。新日志库可先由 DBA 创建。','Check the journal database name and account visibility. The DBA can pre-create a new journal database.'],
 JOURNAL_DATABASE:['日志命名空间可见性','Journal namespace visibility','请核对日志命名空间及该账号的目录权限。','Check the journal namespace and this account’s catalog privileges.'],
 JOURNAL_WRITE:['日志表写入和事务锁','Journal writes and transaction locks','此项由任务实际打开日志时验证。','The pipeline verifies this when opening its journal.'],
 CONNECTION_DATABASE:['数据库范围','Database scope','请连接管理员核对 JDBC 地址中的目标库名或服务名，并与此连接的源或目标配置保持一致。','Ask the connection administrator to match the database or service name in the JDBC endpoint to the source or destination settings.'],
 SOURCE_READ:['源表读取','Source table reads','在数据流中选择源表后验证读取权限。','Check read access after choosing the source tables in a data flow.'],
 SOURCE_CDC:['读取增量日志','Change capture','选择源表和增量方式后，在同步任务中验证实际采集。','Select the source tables and incremental mode, then verify capture in the synchronization task.'],
 DESTINATION_CATALOG:['目标端目录','Destination catalog','核对写入账号的数据库目录访问权限。','Check catalog access for the writer account.'],
 DESTINATION_BUSINESS_SCHEMA:['目标业务 schema','Destination business schema','在连接中填写业务 schema，并检查写入账号的权限。','Set the business schema on the connection and check the writer account’s privileges.'],
 DESTINATION_MANAGED_SCHEMA:['目标管理 schema','Destination management schema','在连接中填写管理 schema，并检查写入账号的权限。','Set the management schema on the connection and check the writer account’s privileges.'],
 DESTINATION_DDL:['目标建表权限','Destination DDL','在选定目标对象后验证建表权限。','Check DDL privileges against the selected destination objects.'],
 DESTINATION_WRITE:['目标写入权限','Destination writes','在选定目标对象后验证写入权限。','Check write privileges for the selected destination objects.'],
 DESTINATION_RECEIPT:['目标回执权限','Destination receipts','按管理 schema 检查回执表的权限。','Check receipt-table privileges in the management schema.']
};
const fixes={
 ...profileMap('readinessRepairs'),
};
for(const [alias,key] of Object.entries(profileMap('readinessRepairAliases'))){
 if(fixes[key])fixes[alias]=fixes[key];
}
const readinessText=lang=>Object.assign({},...productProfiles.map(profile=>profile.readinessText?.[lang]));
const zh={
 ...readinessText('zh'),
 connectionCheckJdbcOutbox:'全量可直接读取。增量需选择一张有主键的表，并在同一业务事务中维护变更表。此处未检查变更表。',
 connectionCheckJdbcSnapshotOnly:'此源支持仅全量。创建同步任务时，将所有目标的同步模式设为「仅全量」，再选择并检查源表。',
 connectionCheckExpectedProduct:'配置的产品',
 connectionCheckSource:'检查源端条件',connectionCheckSink:'检查目标端条件',connectionCheckJournal:'检查日志库条件',
 connectionCheckDetail_serverVersion:'内核版本',
 connectionCheckHelp:'检查只读取连接和数据库配置。未执行的步骤会单独标记。',
 connectionCheck_VERIFIED:'已验证',connectionCheck_FAILED:'未通过',connectionCheck_UNKNOWN:'无法确认',connectionCheck_NOT_CHECKED:'未执行',
 connectionCheckHow:'处理方法',connectionCheckVerify:'验证 SQL',connectionCheckChange:'修改示例（由管理员执行）',
 connectionCheckRetry:'重新检查',connectionCheckAfterFailures:'处理上方未通过的检查项，重新检查后，再在同步任务中验证增量采集。',
 connectionCheckNeedAccess:'请数据库管理员使用此连接的账号执行下方验证 SQL，核对读取系统参数或目录所需权限。',
 connectionCheckNeedReachability:'请 RivoMesh 运维在显示的执行节点核对到数据库的网络、连接超时和数据库响应后重试。',
 connectionCheckNeedDriver:'请 RivoMesh 运维在显示的执行节点安装本产品的 JDBC 驱动，重启 RivoMesh 节点后重试。',
 connectionCheckExecutedSql:'本次执行的只读 SQL',
 connectionCheckReadOnlySql:'只读验证 SQL',
 connectionCheckNoQueryResult:'未取得查询结果。',
 connectionCheckSqlResult:'查询结果',
 connectionCheckDetail_kernel:'内核',
 connectionCheckDetail_coordinators:'CN',
 connectionCheckDetail_dataNodes:'DN',
 connectionCheckDetail_dataNode:'节点名',
 connectionCheckDetail_walLevel:'wal_level',
 connectionCheckDetail_roleReplication:'rolreplication',
 connectionCheckDetail_canCreateSlot:'建槽权限',
 connectionCheckDetail_slots:'复制槽上限',
 connectionCheckDetail_senders:'WAL 发送进程上限',
 connectionCheckDetail_logicalSlots:'可见槽数',
 connectionCheckNeedTls:'请连接管理员和数据库管理员核对 TLS 模式、连接地址、证书链和服务名。',
 CONNECTION_ROLE_PROFILE_UNAVAILABLE:'此产品暂无对应的权限检查。'
};
const en={
 ...readinessText('en'),
 connectionCheckJdbcOutbox:'For incremental sync, select one primary-key table and maintain an outbox in each business transaction. This check does not inspect the outbox.',
 connectionCheckJdbcSnapshotOnly:'Set every destination to Snapshot only, then select and check the source tables.',
 connectionCheckExpectedProduct:'Configured product',
 connectionCheckSource:'Check source readiness',connectionCheckSink:'Check destination readiness',connectionCheckJournal:'Check journal database readiness',
 connectionCheckDetail_serverVersion:'Kernel version',
 connectionCheckHelp:'This check reads connection and database settings. Steps that did not run are marked individually.',
 connectionCheck_VERIFIED:'Verified',connectionCheck_FAILED:'Failed',connectionCheck_UNKNOWN:'Unconfirmed',connectionCheck_NOT_CHECKED:'Not run',
 connectionCheckHow:'How to resolve',connectionCheckVerify:'Verification SQL',connectionCheckChange:'Example change for administrators',
 connectionCheckRetry:'Run checks again',connectionCheckAfterFailures:'Resolve the failed checks above, rerun them, then verify change capture in the synchronization task.',
 connectionCheckNeedAccess:'Ask the DBA to run the verification SQL below as the connection account and check its permissions to read system settings or catalogs.',
 connectionCheckNeedReachability:'Ask RivoMesh operations to check database reachability, timeouts and server response from the node shown, then retry.',
 connectionCheckNeedDriver:'Ask RivoMesh operations to install the product JDBC driver on the node shown, restart that RivoMesh node and retry.',
 connectionCheckExecutedSql:'Read-only SQL run by this check',
 connectionCheckReadOnlySql:'Read-only verification SQL',
 connectionCheckNoQueryResult:'No query result was available.',
 connectionCheckSqlResult:'Query result',
 connectionCheckDetail_kernel:'Kernel',
 connectionCheckDetail_coordinators:'CNs',
 connectionCheckDetail_dataNodes:'DNs',
 connectionCheckDetail_dataNode:'Node name',
 connectionCheckDetail_walLevel:'wal_level',
 connectionCheckDetail_roleReplication:'rolreplication',
 connectionCheckDetail_canCreateSlot:'Slot creation privilege',
 connectionCheckDetail_slots:'Replication slot limit',
 connectionCheckDetail_senders:'WAL sender limit',
 connectionCheckDetail_logicalSlots:'Visible slots',
 connectionCheckNeedTls:'Ask the connection administrator and DBA to verify TLS mode, endpoint, certificate chain and service name.',
 CONNECTION_ROLE_PROFILE_UNAVAILABLE:'Readiness checks are unavailable for this product.'
};
for(const [id,[labelZh,labelEn,hintZh,hintEn]] of Object.entries(items)){
 zh['connectionCheck_'+id]=labelZh;en['connectionCheck_'+id]=labelEn;
 if(hintZh){zh['connectionHint_'+id]=hintZh;en['connectionHint_'+id]=hintEn;}
}
for(const [id,[fixZh,fixEn]] of Object.entries(fixes)){
 zh['connectionFix_'+id]=fixZh;en['connectionFix_'+id]=fixEn;
}
bridge.register(zh,en);
const evidenceHints={
 ...profileMap('readinessHints'),
 JDBC_TRANSACTIONAL_OUTBOX:'connectionCheckJdbcOutbox',
 JDBC_SOURCE_SNAPSHOT_ONLY:'connectionCheckJdbcSnapshotOnly',
 METADATA_ACCESS_DENIED:'connectionCheckNeedAccess',
 METADATA_DEADLINE_EXCEEDED:'connectionCheckNeedReachability',
 METADATA_CONNECTION_UNAVAILABLE:'connectionCheckNeedReachability',
 CONNECTION_TIMEOUT:'connectionCheckNeedReachability',
 CONNECTION_NETWORK_UNAVAILABLE:'connectionCheckNeedReachability',
 CONNECTION_DRIVER_UNAVAILABLE:'connectionCheckNeedDriver',
 CONNECTION_TLS_REJECTED:'connectionCheckNeedTls',
};
const expandedChecks=profileValues('readinessExpanded');
const verifiedNotes=profileMap('readinessVerifiedNotes');
const alwaysHint=profileValues('readinessAlwaysHint');
const verdictClasses={VERIFIED:'good',FAILED:'bad',UNKNOWN:'warn'};
let current=null;
function text(tag,value='',className=''){
 const node=document.createElement(tag);node.textContent=value;if(className)node.className=className;return node;
}
function close(){
 if(!current)return;
 const {dialog}=current;current=null;dialog.close();dialog.remove();
}
function languageIndex(){return document.documentElement.lang==='en'?1:0;}
function productText(){
 return current?.observation?.jdbcConsoleText||window.RivomeshConnections?.jdbcConsoleText?.(current?.entry.product)
  ||bridge.jdbcConsoleText?.(current?.entry.product);
}
function checkType(check){
 const product=current?.entry.product;
 if(items[check.id]||!product)return check.id;
 if(window.RivomeshLegacyAnalytical?.[product]?.mpp){
  if(check.id===product+'_JOURNAL_DATABASE')return 'MPP_JOURNAL_DATABASE';
  if(check.id===product+'_JOURNAL_WRITE')return 'JOURNAL_WRITE';
 }
 if(!(current.journalNamespace||current.journalOnly))return check.id;
 return ['JOURNAL_PROFILE','JOURNAL_DATABASE','JOURNAL_WRITE'].find(type=>check.id===product+'_'+type)||check.id;
}
function guidance(check, needsHelp){
 const type=checkType(check);
 const detail=text('details','','connection-check-guidance');
 detail.open=check.status==='FAILED'||needsHelp&&expandedChecks.has(check.id);
 const hasResult=Object.keys(check.details||{}).some(key=>key!=='expectedProduct');
 const queryLabel=hasResult?'connectionCheckExecutedSql':'connectionCheckReadOnlySql';
 detail.append(text('summary',t(needsHelp?'connectionCheckHow':queryLabel)));
 const nativeFix=productText()?.repairs?.[check.id],fix=nativeFix||fixes[check.id];
 if(needsHelp){
  const hintKey=evidenceHints[check.evidence]||(check.id==='SOURCE_CDC'?'connectionCheckAfterFailures':
   fix?'connectionFix_'+check.id:'connectionHint_'+type);
  if(zh[hintKey])detail.append(text('p',t(hintKey)));
  else {
   const hint=nativeFix?.[languageIndex()]||productText()?.checks?.[check.id]?.[2+languageIndex()];
   if(hint)detail.append(text('p',hint));
  }
 }
 if(check.verificationSql?.length){
  if(needsHelp)detail.append(text('p',t(queryLabel),'subtle'));
  for(const sql of check.verificationSql)detail.append(text('pre',sql.trim()));
  if(!hasResult)detail.append(text('p',t('connectionCheckNoQueryResult'),'subtle'));
 }else if(fix?.[2]){
  detail.append(text('p',t('connectionCheckVerify'),'subtle'),text('pre',fix[2]));
 }
 if(fix?.[3]&&check.status==='FAILED')detail.append(text('p',t('connectionCheckChange'),'subtle'),text('pre',fix[3]));
 return detail;
}
function render(){
 if(!current)return;
 const {title,content,description,cancel,retry,entry,role,journalNamespace,journalOnly,observation,error}=current;
 title.textContent=t(journalNamespace||journalOnly?'connectionCheckJournal':role==='SOURCE'?'connectionCheckSource':'connectionCheckSink')+' · '+entry.name;
 if(journalNamespace)title.textContent+=' · '+journalNamespace;
 cancel.setAttribute('aria-label',t('connectionClose'));
 description.textContent=t('connectionCheckHelp');
 retry.textContent=t('connectionCheckRetry');
 retry.disabled=!error&&!observation;
 content.replaceChildren();
 if(error){content.append(text('p',error,'error'));return;}
 if(!observation){content.append(text('p',t('pending'),'subtle'));return;}
 content.append(text('p',t('connectionTestNode')+' · '+observation.nodeId+' · '+new Date(observation.observedAt).toLocaleString(),'subtle'));
 const results=text('ul','','connection-check-results');
 for(const check of observation.checks){
  const nativeLabel=productText()?.checks?.[check.id]?.[languageIndex()],type=checkType(check);
  const row=text('li'),label=text('strong',nativeLabel||(items[type]?t('connectionCheck_'+type):check.id));
  const verdict=text('span',t('connectionCheck_'+check.status),'badge '+(verdictClasses[check.status]||''));
  row.append(label,verdict);
  if(check.details?.expectedProduct){
   const product=window.RivomeshConnections?.productLabel(check.details.expectedProduct)||check.details.expectedProduct;
   row.append(text('p',t('connectionCheckExpectedProduct')+' · '+product,'subtle'));
  }
  const details=['serverVersion','kernel','coordinators','dataNodes','dataNode','walLevel','slots','senders','canCreateSlot','roleReplication','logicalSlots']
   .filter(key=>check.details?.[key]!=null)
   .map(key=>t('connectionCheckDetail_'+key)+' '+check.details[key]);
  if(details.length)row.append(text('p',t('connectionCheckSqlResult')+' · '+details.join(' · '),'subtle'));
  if(verifiedNotes[check.id]&&check.status==='VERIFIED'){
   row.append(text('p',t(verifiedNotes[check.id]),'subtle'));
  }
  const hint=evidenceHints[check.evidence]||'connectionHint_'+type;
  if((check.status==='NOT_CHECKED'||alwaysHint.has(check.evidence))&&zh[hint])row.append(text('p',t(hint),'subtle'));
  const needsHelp=check.status==='FAILED'||check.status==='UNKNOWN';
  if(needsHelp&&check.evidence)row.append(text('code',check.evidence,'connection-check-evidence subtle'));
  if((needsHelp&&(items[type]||nativeLabel))||check.verificationSql?.length)row.append(guidance(check,needsHelp));
  results.append(row);
 }
 content.append(results);
}
function open(entry,role,journalNamespace,journalOnly=false){
 if(!bridge.can('ACCOUNT_ADMIN')&&!bridge.tenantAdministrator())return;
 close();
 const dialog=text('dialog','','managed-dialog'),content=text('section'),title=text('h2'),description=text('p','','subtle');
 const cancel=text('button','×','quiet'),retry=text('button','','quiet'),actions=text('div');cancel.type='button';cancel.onclick=close;
 retry.type='button';
 actions.append(retry);
 title.id='connection-readiness-title';dialog.setAttribute('aria-labelledby',title.id);
 dialog.addEventListener('cancel',event=>{event.preventDefault();close();});
 content.setAttribute('aria-live','polite');
 bridge.layoutDialog(dialog,title,cancel,[description,content],actions);
 document.body.append(dialog);
 const selected={dialog,title,description,content,cancel,retry,entry,role,journalNamespace,journalOnly};
 retry.onclick=()=>inspect(selected);
 current=selected;render();bridge.showManagedDialog(dialog);
 return inspect(selected);
}
async function inspect(selected){
 const {entry,role,journalNamespace}=selected;
 selected.error=null;selected.observation=null;render();
 try{
  const result=await bridge.resourceApi('/connections/'+encodeURIComponent(entry.id)+'/preflight',{
   method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
   body:JSON.stringify({expectedRevision:entry.revision,role,...(journalNamespace?{journalNamespace}:{})})
  });
  if(current===selected&&result.revision===entry.revision&&result.role===role&&result.journalNamespace===journalNamespace)selected.observation=result;
  else if(current===selected)selected.error=t('CONNECTION_REVISION_CHANGED');
 }catch(error){if(current===selected)selected.error=error.message;}
 if(current===selected)render();
}
window.RivomeshConnectionReadiness={open,close,render};
})();
