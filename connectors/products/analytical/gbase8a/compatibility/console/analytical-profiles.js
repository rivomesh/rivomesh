(() => {
 const profiles=window.RivomeshLegacyAnalytical??={};
 profiles.GBASE_8A=(() => {
 const zh={},en={};
Object.assign(zh,{
 gbase8aBaselineFile:'只读 PSV 导出文件名',
 gbase8aBaselineSha256:'导出文件 SHA-256',
 gbase8aBaselineHelp:'请由管理员把核对过的导出文件只读挂载到执行节点。核验后会生成新查询视图。',
 targetGbase8aBaselineHint:'仅选择一张未分片且有主键的源表。使用执行节点本机日志，最多核对 4,096 行。',
 gbase8aBaselineFileInvalid:'输入文件名，例如 retained.psv。文件名只能包含字母、数字和下划线。',
 gbase8aBaselineShaInvalid:'输入该 PSV 文件的 64 位十六进制 SHA-256 摘要。',
 gbase8aBaselineLocalJournal:'GBase 8a 的只读导出基线使用本地持久日志。请选择本地日志并关闭自动故障转移。',
 GBASE8A_SEALED_EXPORT_PROFILE_UNSUPPORTED:'在表级路由中勾选仅同步已列出的表，并配置一张未分片源表。',
 GBASE8A_SEALED_EXPORT_SEED_DIRECTORY_REQUIRED:'执行节点未配置只读种子目录。请让管理员挂载导出文件并设置种子目录环境变量。',
 GBASE8A_SEALED_EXPORT_FILE_CHANGED:'文件内容与已填写的 SHA-256 摘要不同。请核对原始导出文件。'
});
Object.assign(en,{
 gbase8aBaselineFile:'Read-only PSV export file name',
 gbase8aBaselineSha256:'Export file SHA-256',
 gbase8aBaselineHelp:'Ask an administrator to mount the verified export read-only on the execution node. A successful check publishes a new view.',
 targetGbase8aBaselineHint:'Select one unsharded source table with a primary key. Use a local journal on the execution node. The check covers up to 4,096 rows.',
 gbase8aBaselineFileInvalid:'Enter a file name such as retained.psv. Use letters, digits and underscores in the name.',
 gbase8aBaselineShaInvalid:'Enter the 64-character hexadecimal SHA-256 digest of the PSV export.',
 gbase8aBaselineLocalJournal:'GBase 8a export baselines require a persistent local journal. Select the local journal and disable automatic failover.',
 GBASE8A_SEALED_EXPORT_PROFILE_UNSUPPORTED:'Enable the explicit table list in Table routing and configure one unsharded source table.',
 GBASE8A_SEALED_EXPORT_SEED_DIRECTORY_REQUIRED:'The execution node has no read-only seed directory. Ask an administrator to mount the export and configure its directory.',
 GBASE8A_SEALED_EXPORT_FILE_CHANGED:'The file contents differ from the entered SHA-256. Check the original export.'
});
 return {
  name:'GBase 8a',targetLabel:'GBase 8a (MPP)',brand:['gbase.png','https://www.gbase.cn/'],
  endpointPrefix:'jdbc:gbase://',endpointExample:'jdbc:gbase://127.0.0.1:5258/warehouse',
  savedEndpoint:'jdbc:gbase://gbase8a.example:5258/warehouse?vcName=vc1',
  catalogSource:true,sourceCatalog:'LOCAL_GBASE8A',databaseMapping:true,identifierQuote:'`',changesOnlySnapshotProgress:true,extraOrder:70,
  translations:{zh,en},
  wizard:{optionGroup:'gbase8a',showOnlyBaseline:true,
   fields:[
    {name:'gbase8aBaselineFile',option:'file',type:'TEXT',label:'gbase8aBaselineFile',pattern:'[A-Za-z0-9_]{1,64}\\.psv',error:'gbase8aBaselineFileInvalid'},
    {name:'gbase8aBaselineSha256',option:'sha256',type:'TEXT',label:'gbase8aBaselineSha256',pattern:'[A-Fa-f0-9]{64}',error:'gbase8aBaselineShaInvalid',lowercase:true}
   ],
   baseline:{optionGroup:'exportBaseline',sourceProducts:['MYSQL'],fields:['gbase8aBaselineFile','gbase8aBaselineSha256'],
    help:'gbase8aBaselineHelp',hint:'targetGbase8aBaselineHint',localJournal:'gbase8aBaselineLocalJournal',
    routeError:'GBASE8A_SEALED_EXPORT_PROFILE_UNSUPPORTED'}
  }
 };
})();
})();
