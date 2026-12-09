(() => {
 const profiles=window.RivomeshLegacyAnalytical??={};
 profiles.HIVE=(() => {
 const zh={
  HIVE_SOURCE_TRANSACTIONAL_TABLE_REQUIRED:'请选择已启用事务的 Hive 表。',
  HIVE_RECEIPT_MIGRATION_REQUIRED:'检测到旧的 Hive 回执表。停止任务并迁移回执表后再启动。'
 };
 const en={
  HIVE_SOURCE_TRANSACTIONAL_TABLE_REQUIRED:'Select a Hive table with transactions enabled.',
  HIVE_RECEIPT_MIGRATION_REQUIRED:'A legacy Hive receipt table was found. Stop the task and migrate its receipt table before restarting.'
 };
Object.assign(zh,{hiveAcknowledgement:"我已了解：Hive不创建普通BTREE/业务UNIQUE/GSI索引，接管业务前需单独评估",hiveTimeout:"Hive 单次操作超时（秒）",hiveHelp:"Hive 使用 ACID ORC 历史表和最新版本视图，跨表事务可能分批可见。38位以上小数、JSON、日期时间保留文本，二进制为base64。保留源行身份，但不创建业务索引或唯一约束。需要Hive事务管理器及持久仓库；首批支持直接二进制HiveServer2连接。服务端默认及所有读取会话必须关闭查询结果缓存（hive.query.results.cache.enabled=false），避免读取旧结果。此目标用于数仓，不自动当作OLTP接管库。",HIVE_INDEX_PLAN_REQUIRED:"请先确认Hive索引省略计划，业务索引不会自动创建。",HIVE_ACID_CONFIGURATION_REQUIRED:"Hive需要启用DbTxnManager和并发事务，请由数据库管理员配置后重试。",HIVE_CONNECTION_RETRY:"Hive连接暂时不可用，保留断点并重试。",HIVE_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:"Hive持久回执缺失，需核验仓库/元数据备份后制定重建计划。",HIVE_IDENTIFIER_PLAN_REQUIRED:"当前Hive目标名称需要转换计划，请使用兼容名称或先调整映射。"});
Object.assign(en,{hiveAcknowledgement:"I understand: no ordinary BTREE/business UNIQUE/GSI indexes are created; application takeover needs separate assessment",hiveTimeout:"Hive operation timeout (seconds)",hiveHelp:"Hive uses ACID ORC history and latest-version views; cross-table transactions may appear in batches. Decimals wider than38 digits, JSON and temporal values remain text; binary is base64. Source row identity is retained, but business indexes/unique constraints are not created. Requires a transaction manager and durable warehouse. The first profile uses direct binary HiveServer2. Disable query-results cache on the server default and every reader (hive.query.results.cache.enabled=false) to avoid stale reads. This is a warehouse destination, not automatic OLTP takeover.",HIVE_INDEX_PLAN_REQUIRED:"Confirm the Hive index-omission plan first; business indexes are not automatically created.",HIVE_ACID_CONFIGURATION_REQUIRED:"Hive requires DbTxnManager and concurrency. Ask the database administrator to configure them before retrying.",HIVE_CONNECTION_RETRY:"Hive is temporarily unavailable; retaining progress and retrying.",HIVE_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED:"A durable Hive receipt is missing. Verify warehouse/metastore backups and plan a rebuild.",HIVE_IDENTIFIER_PLAN_REQUIRED:"This Hive name needs a conversion plan. Use a compatible name or adjust its mapping first."});

Object.assign(zh,{
 hiveBaselineDatabase:'导出表所在 Hive 数据库',
 hiveBaselineTable:'导出表名',
 hiveBaselineLocation:'HDFS 快照目录',
 hiveBaselineWebOrigin:'NameNode HTTPS 地址',
 hiveBaselineCertificate:'NameNode 证书 SHA-256',
 hiveBaselineReader:'HDFS 只读账号',
 hiveBaselineSnapshotId:'HDFS 快照 ID',
 hiveBaselineHelp:'请向 Hive 管理员获取只读快照的路径、原生 ID 和 NameNode 证书摘要。核对通过后，任务发布新查询视图。',
 targetHiveBaselineHint:'仅选一张有主键且未分片的 MySQL 表。继续使用执行节点的本地持久日志。',
 hiveBaselineDatabaseInvalid:'填入独立的 Hive 导出数据库，名称用字母、数字或下划线，不能用数字开头。',
 hiveBaselineTableInvalid:'填入 Hive 导出表名，使用字母、数字或下划线，不能用数字开头。',
 hiveBaselineLocationInvalid:'填入含端口和快照名的 HDFS 地址，例如 hdfs://namenode:8020/exports/.snapshot/savepoint/orders。',
 hiveBaselineWebOriginInvalid:'填入与 HDFS 地址使用同一主机的 HTTPS 地址和端口，例如 https://namenode:9871。',
 hiveBaselineCertificateInvalid:'填入 NameNode 证书的 64 位十六进制 SHA-256 摘要。',
 hiveBaselineReaderInvalid:'填入以字母开头的 HDFS 只读账号，最多 32 个字符。',
 hiveBaselineSnapshotIdInvalid:'填入 HDFS 返回的非负快照 ID。',
 hiveBaselineLocalJournal:'Hive 快照基线需要本地持久日志。请选择本地日志并关闭自动故障转移。',
 HIVE_HDFS_BASELINE_PROFILE_UNSUPPORTED:'在表级路由中勾选仅同步已列出的表，并配置一张未分片源表。',
 HIVE_HDFS_BASELINE_SNAPSHOT_AUTHORITY_CHANGED:'NameNode 的证书、实例标识或 RPC 地址与登记信息不符。请核对原 NameNode 和连接配置。',
 HIVE_HDFS_BASELINE_SNAPSHOT_ID_CHANGED:'快照的原生 ID 与登记信息不符。请恢复原快照后重试。',
 HIVE_HDFS_BASELINE_OPEN_FILE_CAPTURE_UNCONFIRMED:'请让 HDFS 管理员确认 NameNode 已开启快照捕获打开文件的选项。',
 HIVE_HDFS_BASELINE_SNAPSHOT_CATALOG_UNAVAILABLE:'暂时无法读取 NameNode 的 HTTPS 快照目录。请检查网络、证书和只读权限。',
 HIVE_HDFS_BASELINE_CONTENT_MISMATCH:'冻结导出数据与 MySQL 起点数据不一致。请核对原采集切点及该切点的导出。',
 HIVE_HDFS_BASELINE_RECEIPT_LOST:'Hive 基线回执缺失。请先核对 Hive 目录、仓库及任务日志的配对备份。'
});
Object.assign(en,{
 hiveBaselineDatabase:'Hive database containing the export',
 hiveBaselineTable:'Export table',
 hiveBaselineLocation:'HDFS snapshot directory',
 hiveBaselineWebOrigin:'NameNode HTTPS address',
 hiveBaselineCertificate:'NameNode certificate SHA-256',
 hiveBaselineReader:'Read-only HDFS account',
 hiveBaselineSnapshotId:'HDFS snapshot ID',
 hiveBaselineHelp:'Ask your Hive administrator for the read-only snapshot path, native ID and NameNode certificate digest. Verification publishes a new view.',
 targetHiveBaselineHint:'Select one unsharded MySQL table with a primary key and use a local persistent journal on the execution node.',
 hiveBaselineDatabaseInvalid:'Enter the separate Hive database containing the export. Start with a letter or underscore and use letters, digits or underscores.',
 hiveBaselineTableInvalid:'Enter the Hive export table name. Start with a letter or underscore and use letters, digits or underscores.',
 hiveBaselineLocationInvalid:'Enter the HDFS address with the port and snapshot name, such as hdfs://namenode:8020/exports/.snapshot/savepoint/orders.',
 hiveBaselineWebOriginInvalid:'Enter the HTTPS address and port for the same host, such as https://namenode:9871.',
 hiveBaselineCertificateInvalid:'Enter the 64-character hexadecimal SHA-256 digest of the NameNode certificate.',
 hiveBaselineReaderInvalid:'Enter a read-only HDFS account starting with a letter and at most 32 characters long.',
 hiveBaselineSnapshotIdInvalid:'Enter the nonnegative snapshot ID returned by HDFS.',
 hiveBaselineLocalJournal:'Hive snapshot baselines require a persistent local journal. Select the local journal and disable automatic failover.',
 HIVE_HDFS_BASELINE_PROFILE_UNSUPPORTED:'Enable the explicit table list in Table routing and configure one unsharded source table.',
 HIVE_HDFS_BASELINE_SNAPSHOT_AUTHORITY_CHANGED:'The NameNode certificate, instance identity or RPC address differs. Check the original NameNode and connection settings.',
 HIVE_HDFS_BASELINE_SNAPSHOT_ID_CHANGED:'The native snapshot ID differs from the registered ID. Restore the original snapshot and retry.',
 HIVE_HDFS_BASELINE_OPEN_FILE_CAPTURE_UNCONFIRMED:'Ask the HDFS administrator to check that the NameNode captures open files in snapshots.',
 HIVE_HDFS_BASELINE_SNAPSHOT_CATALOG_UNAVAILABLE:'The NameNode HTTPS snapshot catalog is unavailable. Check the network, certificate and read permissions.',
 HIVE_HDFS_BASELINE_CONTENT_MISMATCH:'The frozen export differs from the MySQL starting data. Check the original capture position and the export for that position.',
 HIVE_HDFS_BASELINE_RECEIPT_LOST:'The Hive baseline receipt is missing. Check the paired Hive catalog, warehouse and journal backups.'
});
Object.assign(zh,{HIVE_QUERY_CACHE_DISABLED_REQUIRED:"Hive查询结果缓存可能返回旧数据。请管理员将服务端默认和所有读取会话的 hive.query.results.cache.enabled 设为 false，再检查并恢复本目标；不要重置断点或据旧计数手工补数据。"});
Object.assign(en,{HIVE_QUERY_CACHE_DISABLED_REQUIRED:"Hive query-results cache can return stale data. Ask the administrator to set hive.query.results.cache.enabled=false on the server default and every reader, then check and resume this destination. Do not reset checkpoints or add rows based on stale counts."});
const hiveBaselineFields={
 database:'hiveBaselineDatabase',table:'hiveBaselineTable',location:'hiveBaselineLocation',
 webHdfsOrigin:'hiveBaselineWebOrigin',namenodeCertificateSha256:'hiveBaselineCertificate',reader:'hiveBaselineReader',
 snapshotId:'hiveBaselineSnapshotId'
};

function validateBaseline(root,reservedNamespaces,t){
 const id=/^[A-Za-z_][A-Za-z0-9_]{0,127}$/, reader=/^[A-Za-z][A-Za-z0-9_-]{0,31}$/;
 const input=key=>root.querySelector('[data-field='+hiveBaselineFields[key]+']');
 const configured=key=>input(key).value.trim();
 const validate=(key,valid,message)=>input(key).setCustomValidity(valid?'':t(message));
 const database=configured('database'), location=configured('location'), origin=configured('webHdfsOrigin');
 const idValue=configured('snapshotId');
 validate('database',id.test(database)&&!reservedNamespaces.some(name=>name.toLowerCase()===database.toLowerCase()),'hiveBaselineDatabaseInvalid');
 validate('table',id.test(configured('table')),'hiveBaselineTableInvalid');
 validate('reader',reader.test(configured('reader')),'hiveBaselineReaderInvalid');
 validate('namenodeCertificateSha256',/^[a-f0-9]{64}$/i.test(configured('namenodeCertificateSha256')),'hiveBaselineCertificateInvalid');
 validate('snapshotId',/^[0-9]+$/.test(idValue)&&Number.isSafeInteger(Number(idValue)),'hiveBaselineSnapshotIdInvalid');
 const hdfs=/^hdfs:\/\/([^/?#@]+):([0-9]+)(\/[A-Za-z0-9._/-]+)$/.exec(location);
 const web=/^https:\/\/([^/?#@]+):([0-9]+)$/.exec(origin);
 const portValid=match=>Boolean(match&&Number(match[2])>=1&&Number(match[2])<=65535);
 validate('location',portValid(hdfs)&&/^(\/[A-Za-z0-9_-]{1,64}){1,8}\/\.snapshot\/[A-Za-z0-9_-]{1,64}\/[A-Za-z0-9_-]{1,64}$/.test(hdfs[3]),
  'hiveBaselineLocationInvalid');
 validate('webHdfsOrigin',portValid(web)&&Boolean(hdfs&&web[1].toLowerCase()===hdfs[1].toLowerCase()),'hiveBaselineWebOriginInvalid');
}


 return {
  name:'Hive',targetLabel:'Apache Hive',brand:['hive.svg','https://hive.apache.org/'],operatorManual:'hive',
  endpointPrefix:'jdbc:hive2://',endpointExample:'jdbc:hive2://127.0.0.1:10000/default',
  savedEndpoint:'jdbc:hive2://hive.example:10000/default',catalogSource:true,sourceCatalog:'LOCAL_HIVE',databaseMapping:true,
  identifierQuote:'`',receiptReview:true,extraOrder:140,translations:{zh,en},
  wizard:{optionGroup:'hive',help:'hiveHelp',
   fields:[
    {name:'hiveAcknowledgement',option:'acknowledgeIndexOmission',type:'CHECKBOX',label:'hiveAcknowledgement'},
    {name:'hiveTimeout',option:'queryTimeoutSeconds',type:'INTEGER',label:'hiveTimeout',initial:'300',minimum:1,maximum:1800},
    {name:'hiveMaxKiB',option:'maxMessageBytes',type:'KIBIBYTES',label:'messageMaxKiB',initial:'1024',minimum:1,maximum:16384},
    ...Object.entries(hiveBaselineFields).map(([option,name])=>({name,option,label:name,
     type:option==='snapshotId'?'INTEGER':'TEXT',inputMode:option==='snapshotId'?'numeric':null,
     lowercase:option==='namenodeCertificateSha256'}))
   ],
   baseline:{optionGroup:'hdfsBaseline',sourceProducts:['MYSQL'],fields:Object.values(hiveBaselineFields),
    help:'hiveBaselineHelp',hint:'targetHiveBaselineHint',localJournal:'hiveBaselineLocalJournal',
    routeError:'HIVE_HDFS_BASELINE_PROFILE_UNSUPPORTED',validate:validateBaseline}
  }
 };
})();
})();
