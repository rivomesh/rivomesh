(()=>{
'use strict';
const bridge=window.RivomeshConfiguration,t=bridge.t;
const items={
 LOGIN:['登录','Sign-in','核对连接地址、账号和凭据。','Check the connection address, account and credential.'],
 CONNECTION_DATABASE:['数据库范围','Database scope','核对连接地址中的数据库名或 Oracle 服务。','Check the database name or Oracle service in the address.'],
 SOURCE_READ:['源表读取','Source table reads','在数据流中选择源表后验证读取权限。','Check read access after choosing the source tables in a data flow.'],
 SOURCE_CDC:['读取增量日志','Change capture','核对下方条件，并在数据流中验证实际采集。','Review the prerequisites below and verify capture in a data flow.'],
 MYSQL_BINARY_LOG:['MySQL binlog','MySQL binlog','核对 MySQL 的 binlog 开关。','Check whether binary logging is enabled.'],
 MYSQL_ROW_FORMAT:['MySQL 行日志格式','MySQL row logging','将 binlog_format 配置为 ROW。','Set binlog_format to ROW.'],
 MYSQL_FULL_ROW_IMAGE:['MySQL 完整行镜像','MySQL full row image','将 binlog_row_image 配置为 FULL。','Set binlog_row_image to FULL.'],
 MYSQL_GTID:['MySQL GTID','MySQL GTID','核对 GTID 与一致性配置。','Check GTID mode and GTID consistency.'],
 POSTGRESQL_LOGICAL_WAL:['PostgreSQL 逻辑 WAL','PostgreSQL logical WAL','将 wal_level 配置为 logical。','Set wal_level to logical.'],
 POSTGRESQL_PRIMARY:['PostgreSQL 主库','PostgreSQL primary','连接当前主库。','Connect to the current primary.'],
 POSTGRESQL_REPLICATION_ROLE:['PostgreSQL 复制权限','PostgreSQL replication privilege','核对采集账号是否具备 REPLICATION 权限。','Check the capture account’s REPLICATION privilege.'],
 POSTGRESQL_SOURCE_VERSION:['PostgreSQL 源端版本','PostgreSQL source version','核对兼容性矩阵中的源端版本。','Check the source version against the compatibility matrix.'],
 POSTGRESQL_UTF8:['PostgreSQL 数据库编码','PostgreSQL database encoding','选择 UTF8 编码的数据库。','Select a UTF8 database.'],
 ORACLE_CDB_ROOT:['Oracle 根容器','Oracle root container','LogMiner 检查使用根库连接，PDB 连接用于读取业务表。','Use the root connection for LogMiner checks and the PDB connection for business tables.'],
 ORACLE_ARCHIVELOG_PRIMARY:['Oracle 主库归档','Oracle primary archive logging','核对主库角色、打开方式和 ARCHIVELOG 模式。','Check the primary role, open mode and ARCHIVELOG mode.'],
 ORACLE_FORCE_SUPPLEMENTAL_LOGGING:['Oracle 强制和补充日志','Oracle force and supplemental logging','核对强制日志和补充日志配置。','Check force logging and supplemental logging.'],
 ORACLE_LOGMINER_PRIVILEGE:['Oracle LogMiner 权限','Oracle LogMiner privilege','核对采集账号的 LOGMINING 权限。','Check LOGMINING for the capture account.'],
 ORACLE_LOGMINER_METADATA:['Oracle LogMiner 接口','Oracle LogMiner interface','核对采集账号能否看到 LogMiner 接口。','Check visibility of the LogMiner interface for the capture account.'],
 ORACLE_ARCHIVE_METADATA:['Oracle 归档日志可见性','Oracle archive visibility','核对归档日志保留和目录权限。','Check archive retention and catalog access.'],
 SQLSERVER_DATABASE_CDC:['SQL Server 数据库 CDC','SQL Server database CDC','检查选定数据库是否启用 CDC。','Check whether CDC is enabled for the selected database.'],
 SQLSERVER_SNAPSHOT_ISOLATION:['SQL Server 快照隔离','SQL Server snapshot isolation','检查选定数据库的快照隔离配置。','Check snapshot isolation for the selected database.'],
 SQLSERVER_WRITABLE_DATABASE:['SQL Server 读写状态','SQL Server read/write status','检查选定的数据库是否可读写。','Check that the selected database is read/write.'],
 DESTINATION_CATALOG:['目标端目录','Destination catalog','核对写入账号的数据库目录访问权限。','Check catalog access for the writer account.'],
 DESTINATION_BUSINESS_SCHEMA:['目标业务 schema','Destination business schema','在连接中填写业务 schema，并检查写入账号的权限。','Set the business schema on the connection and check the writer account’s privileges.'],
 DESTINATION_MANAGED_SCHEMA:['目标管理 schema','Destination management schema','在连接中填写管理 schema，并检查写入账号的权限。','Set the management schema on the connection and check the writer account’s privileges.'],
 DESTINATION_DDL:['目标建表权限','Destination DDL','在选定目标对象后验证建表权限。','Check DDL privileges against the selected destination objects.'],
 DESTINATION_WRITE:['目标写入权限','Destination writes','在选定目标对象后验证写入权限。','Check write privileges for the selected destination objects.'],
 DESTINATION_RECEIPT:['目标回执权限','Destination receipts','按管理 schema 检查回执表的权限。','Check receipt-table privileges in the management schema.']
};
const zh={
 connectionCheckSource:'检查源端条件',connectionCheckSink:'检查目标端条件',
 connectionCheckHelp:'检查只读取连接和数据库配置。未执行的步骤会单独标记。',
 connectionCheck_VERIFIED:'已验证',connectionCheck_FAILED:'未通过',connectionCheck_UNKNOWN:'无法确认',connectionCheck_NOT_CHECKED:'未执行',
 CONNECTION_ROLE_PROFILE_UNAVAILABLE:'此产品暂无对应的权限检查。'
};
const en={
 connectionCheckSource:'Check source readiness',connectionCheckSink:'Check destination readiness',
 connectionCheckHelp:'This check reads connection and database settings. Steps that did not run are marked individually.',
 connectionCheck_VERIFIED:'Verified',connectionCheck_FAILED:'Failed',connectionCheck_UNKNOWN:'Unconfirmed',connectionCheck_NOT_CHECKED:'Not run',
 CONNECTION_ROLE_PROFILE_UNAVAILABLE:'Readiness checks are unavailable for this product.'
};
for(const [id,[labelZh,labelEn,hintZh,hintEn]] of Object.entries(items)){
 zh['connectionCheck_'+id]=labelZh;en['connectionCheck_'+id]=labelEn;
 zh['connectionHint_'+id]=hintZh;en['connectionHint_'+id]=hintEn;
}
bridge.register(zh,en);
let current=null;
function text(tag,value='',className=''){
 const node=document.createElement(tag);node.textContent=value;if(className)node.className=className;return node;
}
function close(){
 if(!current)return;
 const {dialog}=current;current=null;dialog.close();dialog.remove();
}
function render(){
 if(!current)return;
 const {title,content,description,cancel,entry,role,observation,error}=current;
 title.textContent=t(role==='SOURCE'?'connectionCheckSource':'connectionCheckSink')+' · '+entry.name;
 cancel.setAttribute('aria-label',t('connectionClose'));
 description.textContent=t('connectionCheckHelp');
 content.replaceChildren();
 if(error){content.append(text('p',error,'error'));return;}
 if(!observation){content.append(text('p',t('pending'),'subtle'));return;}
 content.append(text('p',t('connectionTestNode')+' · '+observation.nodeId+' · '+new Date(observation.observedAt).toLocaleString(),'subtle'));
 const results=text('ul','','connection-check-results');
 for(const check of observation.checks){
  const row=text('li'),label=text('strong',items[check.id]?t('connectionCheck_'+check.id):check.id);
  const verdict=text('span',t('connectionCheck_'+check.status),'badge');
  row.append(label,verdict);
  if(check.status!=='VERIFIED'&&items[check.id])row.append(text('p',t('connectionHint_'+check.id),'subtle'));
  if(check.status==='FAILED'||check.status==='UNKNOWN')row.append(text('code',check.evidence,'subtle'));
  results.append(row);
 }
 content.append(results);
}
async function open(entry,role){
 if(!bridge.can('ACCOUNT_ADMIN'))return;
 close();
 const dialog=text('dialog','','managed-dialog'),content=text('section'),title=text('h2'),description=text('p','','subtle');
 const cancel=text('button','×','quiet');cancel.type='button';cancel.onclick=close;
 title.id='connection-readiness-title';dialog.setAttribute('aria-labelledby',title.id);
 dialog.addEventListener('cancel',event=>{event.preventDefault();close();});
 content.setAttribute('aria-live','polite');
 bridge.layoutDialog(dialog,title,cancel,[description,content]);
 document.body.append(dialog);
 const selected={dialog,title,description,content,cancel,entry,role};
 current=selected;render();bridge.showManagedDialog(dialog);
 try{
  const result=await bridge.api('/connections/'+encodeURIComponent(entry.id)+'/preflight',{
   method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
   body:JSON.stringify({expectedRevision:entry.revision,role})
  });
  if(current===selected&&result.revision===entry.revision&&result.role===role)selected.observation=result;
  else if(current===selected)selected.error=t('CONNECTION_REVISION_CHANGED');
 }catch(error){if(current===selected)selected.error=error.message;}
 if(current===selected)render();
}
window.RivomeshConnectionReadiness={open,close,render};
})();
