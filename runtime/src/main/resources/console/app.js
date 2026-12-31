'use strict';
const messages={
zh:{workspace:'工作空间',tasks:'同步任务',adapters:'连接器能力',localControl:'本机控制节点',logout:'退出',newTask:'+ 新建任务',importTask:'导入任务',totalTasks:'全部任务',running:'运行中的 Worker',attention:'需要关注',pendingTransactions:'待应用事务',pipelines:'数据流',refresh:'每 3 秒更新',footer:'独立任务 · 持久断点 · 故障恢复',loginTitle:'连接你的工作空间',accessToken:'访问令牌',connect:'连接',createTitle:'创建同步任务',taskId:'任务标识',sourceCluster:'逻辑源集群标识',sourceHost:'源端地址',port:'端口',replicationId:'复制客户端 serverId',username:'用户名',password:'密码',sourceRequirements:'需要 GTID、ROW/FULL 日志及受支持的有主键 InnoDB 表。新对象支持正在开发中。',passwordHelp:'支持 ${ENV_NAME} 密码引用；任务配置保存在服务端私有文件中。页面不会返回已存密码。',planHelp:'创建后先执行检查，再启动同步。只有启动才会创建缺失表和写入数据。',previous:'上一步',next:'下一步',saveTask:'保存任务',step0:'01 · 源库',targetType:'目标产品',step2:'03 · 检查计划',emptyTitle:'让第一条数据流开始流动',emptyHelp:'连接源端和目标端，先检查，再开始迁移。',selectTask:'选择一个任务查看运行状态',start:'启动 / 重试',stop:'停止本机 Worker',pause:'暂停共享任务',resume:'修复后恢复',check:'检查连接与对象',phase:'同步阶段',sharedState:'共享运行状态',worker:'本机 Worker',copied:'已复制行数',table:'表',snapshot:'全量状态',complete:'完成',pending:'处理中',observed:'上次成功读取',history:'操作记录',position:'源断点与故障详情',scope:'停止只影响本机执行进程。暂停会写入同步日志，恢复后从原位点继续。',uninitialized:'任务尚未初始化。可以先检查，再启动。',stale:'当前状态读取失败；以下可能是上次成功读取的结果。',invalid:'未加载的配置文件',created:'任务已保存。建议先检查，然后启动。',accepted:'操作已接收，可在操作记录中查看执行结果。',UNAUTHORIZED:'令牌不正确或已失效。',REVISION_CHANGED:'任务刚被其他操作更新，请刷新后重试。',OPERATION_PENDING:'该任务还有正在执行的操作。',DESTINATION_OVERLAP:'目标业务 schema 与其他任务重叠，请使用独立 schema。',REPLICATION_SERVER_ID_COLLISION:'同一源上的任务必须使用不同的复制客户端 serverId。',TASK_EXISTS:'任务标识已经存在。',CONFIG_FILE_EXISTS:'同名配置文件已存在。',TASK_PAUSED_USE_RESUME:'任务已暂停。请修复原因后选择“修复后恢复”。',ERROR_GENERATION_CHANGED:'故障已经变化，旧恢复请求未执行。请检查最新错误。',CONFIG_INVALID:'配置格式或字段无效，请检查配置。',REQUEST_INVALID:'请求字段无效。',NOT_INITIALIZED:'尚未初始化',SHARED_PAUSED:'共享任务已暂停',LOCAL_PAUSED_NOT_INITIALIZED:'仅暂停本机：共享任务尚未初始化',LOCAL_STOPPED:'本机 Worker 已停止',RESUME_REQUESTED:'已允许恢复原失败事务',START_REQUESTED:'已保存启动意图',SQL:'数据库操作未完成，请检查连接、权限及错误码。',UNKNOWN:'操作未完成，请查看错误码与部署日志。'},
en:{workspace:'WORKSPACE',tasks:'Pipelines',adapters:'Adapter capabilities',localControl:'Local control node',logout:'Sign out',newTask:'+ New pipeline',importTask:'Import pipeline',totalTasks:'Total pipelines',running:'Running workers',attention:'Needs attention',pendingTransactions:'Pending transactions',pipelines:'Your pipelines',refresh:'UPDATES EVERY 3s',footer:'Isolated tasks · Durable checkpoints · Recovery',loginTitle:'Connect your workspace',accessToken:'Access token',connect:'Connect',createTitle:'Create a pipeline',taskId:'Task ID',sourceCluster:'Logical source cluster ID',sourceHost:'Source host',port:'Port',replicationId:'Replication client serverId',username:'Username',password:'Password',sourceRequirements:'Requires GTID, ROW/FULL logging, and supported InnoDB tables with primary keys. New object support is in development.',passwordHelp:'${ENV_NAME} password references are supported. Configurations use private server files; stored passwords are never returned.',planHelp:'Check the configuration before starting. Only start creates missing tables and writes data.',previous:'Back',next:'Continue',saveTask:'Save pipeline',step0:'01 · Source',targetType:'Target product',step2:'03 · Review plan',emptyTitle:'Start your first data flow',emptyHelp:'Connect a source and target, check the plan, then start.',selectTask:'Select a pipeline to inspect its progress',start:'Start / retry',stop:'Stop local worker',pause:'Pause shared task',resume:'Resume after repair',check:'Check connections & objects',phase:'Replication phase',sharedState:'Shared run state',worker:'Local worker',copied:'Copied rows',table:'Table',snapshot:'Snapshot',complete:'Complete',pending:'In progress',observed:'Last successful read',history:'Operations',position:'Source position & error details',scope:'Stop affects the local worker. Pause records the task state in the journal so it resumes from the original checkpoint.',uninitialized:'Not initialized yet. Check connections, then start.',stale:'Status read failed; displayed data may be from the last successful read.',invalid:'Configurations not loaded',created:'Pipeline saved. Check it before starting.',accepted:'Operation accepted. Follow its result in operation history.',UNAUTHORIZED:'The token is incorrect or expired.',REVISION_CHANGED:'The task changed. Refresh and retry.',OPERATION_PENDING:'Another operation is pending.',DESTINATION_OVERLAP:'Business schemas overlap another task. Use an independent schema.',REPLICATION_SERVER_ID_COLLISION:'Tasks on the same source need distinct replication client serverIds.',TASK_EXISTS:'Task ID already exists.',CONFIG_FILE_EXISTS:'A configuration file already uses this name.',TASK_PAUSED_USE_RESUME:'The task is paused. Repair it and choose Resume after repair.',ERROR_GENERATION_CHANGED:'A newer failure exists. The old resume request was rejected.',CONFIG_INVALID:'Invalid configuration or fields.',REQUEST_INVALID:'Invalid request fields.',NOT_INITIALIZED:'Not initialized',SHARED_PAUSED:'Shared task paused',LOCAL_PAUSED_NOT_INITIALIZED:'Local pause only: shared task is not initialized',LOCAL_STOPPED:'Local worker stopped',RESUME_REQUESTED:'Original failed transaction may resume',START_REQUESTED:'Start intent saved',SQL:'Database operation failed. Check connection, privileges, and error codes.',UNKNOWN:'Operation failed. Inspect the error code and deployment logs.'}
};
for(const dictionary of Object.values(window.RivomeshRelationalText||{})){
 for(const language of ['zh','en'])Object.assign(messages[language],dictionary[language]);
}
Object.assign(messages.zh,{OK:'检查通过',RUNNING:'运行中',STOPPED:'已停止',PAUSED:'已暂停',READY:'等待执行',PENDING:'进行中',SUCCEEDED:'成功',FAILED:'失败',SNAPSHOT:'全量同步',CATCHUP:'增量追平',STREAMING:'持续增量',RETRYING:'正在重试',WAITING_SOURCE:'等待源恢复',CRASH_LOOP:'反复退出',BACKOFF:'等待重启',QUEUED:'等待调度',AVAILABLE:'可用',VERIFIED:'已验证',PARTIALLY_VERIFIED:'部分验证',EXPERIMENTAL:'实验性',PLANNED:'规划中',SOURCE:'源端',SINK:'目标端',JOURNAL:'日志库',OPERATOR_PAUSED:'操作员已暂停',CONTROL_FAILED:'操作失败，请检查部署日志',STORAGE_ERROR:'持久目录读写失败，请检查磁盘和权限'});
Object.assign(messages.en,{OK:'Check passed',RUNNING:'Running',STOPPED:'Stopped',PAUSED:'Paused',READY:'Ready',PENDING:'Pending',SUCCEEDED:'Succeeded',FAILED:'Failed',SNAPSHOT:'Snapshot',CATCHUP:'Catch-up',STREAMING:'Streaming',RETRYING:'Retrying',WAITING_SOURCE:'Waiting for source',CRASH_LOOP:'Crash loop',BACKOFF:'Restart backoff',QUEUED:'Awaiting scheduling',AVAILABLE:'Available',VERIFIED:'Verified',PARTIALLY_VERIFIED:'Partially verified',EXPERIMENTAL:'Experimental',PLANNED:'Planned',SOURCE:'Source',SINK:'Target',JOURNAL:'Journal database',OPERATOR_PAUSED:'Paused by operator',CONTROL_FAILED:'Operation failed; inspect deployment logs',STORAGE_ERROR:'Cannot write persistent storage; check disk and permissions'});
Object.assign(messages.zh,{syncMode:'同步模式',mode_SNAPSHOT_AND_INCREMENTAL:'全量和增量',mode_SNAPSHOT_ONLY:'仅全量',mode_INCREMENTAL_ONLY:'仅增量',targetStartPosition:'增量起点',targetBeforeStart:'起点前已处理的日志序号',
 targetAnalyticalChangesHint:'从已保存的源端起点建立新表，表中只出现起点之后写入或更新的行。',
 CAPTURE_ROUTE_UNAVAILABLE:'指定的采集路径不可用，请检查连接器安装和源端配置。',CAPTURE_ROUTE_REQUIRES_CHANGES:'仅全量任务不能指定增量采集路径。',
 CAPTURE_ROUTE_CHANGED:'采集路径与原位点不一致，请恢复原配置或重新建立基线。',CAPTURE_ROUTE_REQUIRED:'源端未标识当前采集路径。',CAPTURE_ROUTE_UNDECLARED:'当前采集路径未在连接器中声明。',
 SOURCE_COMMON_ROUTE_REQUIRED:'所有目标必须共用一条支持所需同步阶段的源端路径。',SOURCE_CAPTURE_PRIMARY_KEY_REQUIRED:'当前增量采集方式要求所有源表具有主键。',
 SOURCE_SNAPSHOT_CAPTURE_UNSUPPORTED:'源端没有声明全量读取能力。',SOURCE_INCREMENTAL_CAPTURE_UNSUPPORTED:'源端没有声明增量采集能力。',
 TARGET_SNAPSHOT_APPLY_UNSUPPORTED:'目标端不支持全量写入。',TARGET_INCREMENTAL_APPLY_UNSUPPORTED:'目标端不支持增量写入，请选择仅全量。',
 REPLICATION_ROUTE_INCOMPATIBLE:'源端和目标端没有同时满足同步模式和变更操作的路径。',
 TARGET_INCREMENTAL_MODE_UNSUPPORTED_PROFILE:'此目标档案暂不支持仅增量。',SNAPSHOT_DONE:'全量已完成',TARGET_SYNC_MODE_UNSUPPORTED_PROFILE:'当前任务档案需要持续增量，不能使用仅全量。'});
Object.assign(messages.en,{syncMode:'Sync mode',mode_SNAPSHOT_AND_INCREMENTAL:'Snapshot and changes',mode_SNAPSHOT_ONLY:'Snapshot only',mode_INCREMENTAL_ONLY:'Changes only',targetStartPosition:'Start position',targetBeforeStart:'Journal sequence processed before start',
 targetAnalyticalChangesHint:'Create a new table from the saved source cut. It includes rows inserted or updated after that cut.',
 CAPTURE_ROUTE_UNAVAILABLE:'Check the installed connector and source configuration for this capture route.',CAPTURE_ROUTE_REQUIRES_CHANGES:'Snapshot-only tasks cannot pin a change capture route.',
 CAPTURE_ROUTE_CHANGED:'Capture route changed. Restore the original configuration or establish a new baseline.',CAPTURE_ROUTE_REQUIRED:'The source did not identify a capture route.',CAPTURE_ROUTE_UNDECLARED:'The active capture route is not declared.',
 SOURCE_COMMON_ROUTE_REQUIRED:'All targets must share a source route supporting the required phases.',SOURCE_CAPTURE_PRIMARY_KEY_REQUIRED:'The capture route requires a primary key on each source table.',
 SOURCE_SNAPSHOT_CAPTURE_UNSUPPORTED:'The source does not declare snapshot support.',SOURCE_INCREMENTAL_CAPTURE_UNSUPPORTED:'The source does not declare change capture support.',
 TARGET_SNAPSHOT_APPLY_UNSUPPORTED:'The target does not support snapshot loading.',TARGET_INCREMENTAL_APPLY_UNSUPPORTED:'The target does not support incremental apply. Choose snapshot only.',
 REPLICATION_ROUTE_INCOMPATIBLE:'No source and target route supports the selected mode and operations.',
 TARGET_INCREMENTAL_MODE_UNSUPPORTED_PROFILE:'This target profile does not support changes only.',SNAPSHOT_DONE:'Snapshot complete',TARGET_SYNC_MODE_UNSUPPORTED_PROFILE:'This task profile requires continuous change capture.'});
messages.zh.close='关闭';messages.en.close='Close';
messages.zh.workspaceChanges='变更记录';messages.en.workspaceChanges='Change records';
Object.assign(messages.zh,{
 nodeScope:'限定节点数',nodes:'节点目录',nodesReload:'刷新目录',nodesNext:'下一页节点',nodesShared:'共享节点目录',nodesLocal:'当前入口',
 nodesVoters:'已提交投票节点',nodesQuorum:'写入所需多数派',nodesTransportTls:'双向 TLS',nodesTransportLocal:'回环网络',
 nodesCertificatesPinned:'已绑定节点证书',nodesHeartbeat:'最近心跳',nodesExpires:'租约到期',nodesEpoch:'注册代次',
 nodesUnknown:'未知',nodesVersion:'版本',nodesRole:'控制器与 Worker',HEALTHY:'心跳有效',STALE:'心跳过期',
 CONTROL_STORE_UNAVAILABLE:'共享控制库不可达，无法确认节点状态。',NODE_REGISTRATION_FENCED:'当前节点注册已被其他进程替代，请检查重复 nodeId。'
});
Object.assign(messages.en,{
 nodeScope:'Granted nodes',nodes:'Node registry',nodesReload:'Refresh registry',nodesNext:'Next nodes',nodesShared:'Shared node registry',nodesLocal:'Current endpoint',
 nodesVoters:'Committed voters',nodesQuorum:'Quorum required for writes',nodesTransportTls:'Mutual TLS',nodesTransportLocal:'Loopback',
 nodesCertificatesPinned:'Pinned peer certificates',nodesHeartbeat:'Last heartbeat',nodesExpires:'Lease expiry',nodesEpoch:'Registration epoch',
 nodesUnknown:'Unknown',nodesVersion:'Version',nodesRole:'Controller and Worker',HEALTHY:'Heartbeat valid',STALE:'Heartbeat expired',
 CONTROL_STORE_UNAVAILABLE:'The shared control store is unavailable; node health cannot be confirmed.',NODE_REGISTRATION_FENCED:'This registration was replaced. Check duplicate nodeId settings.'
});
messages.zh.RATIS_TASK_OWNER_MISMATCH='此任务已归属另一节点或原数据目录。请在原节点使用原数据目录运行。';
messages.en.RATIS_TASK_OWNER_MISMATCH='This task already belongs to another node or its original data directory. Run it on the owner with the original directory.';
messages.zh.JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED='此任务仍在使用旧版日志对象。停止 Worker，按日志类型完成迁移后再启动。';
messages.en.JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED='This task uses legacy journal objects. Stop the Worker and migrate its journal before starting.';
messages.zh.JOURNAL_NAMESPACE_MIGRATION_REQUIRED='检测到此任务的已有日志。先核对并在任务配置中填写原日志命名空间。';
messages.en.JOURNAL_NAMESPACE_MIGRATION_REQUIRED='An existing journal was found for this task. Verify and specify its original namespace in the task configuration.';
Object.assign(messages.zh,{
 targetBaselineHint:'用源端快照核验已有目标表。核验通过后才应用增量，保留已有业务行。',
 targetBaselineAcknowledged:'基线已核验',
 TARGET_BASELINE_TABLE_MISSING:'目标缺少需要核验的表。建立目标表并装载原基线后恢复。',
 TARGET_BASELINE_PRIMARY_KEY_REQUIRED:'参与基线核验的源表需要主键。',
 TARGET_BASELINE_ROW_COUNT_MISMATCH:'目标行数与已保存的源端基线不同。修复目标基线后恢复。',
 TARGET_BASELINE_ROW_MISMATCH:'目标行与已保存的源端基线不同。修复目标基线后恢复。',
 TARGET_BASELINE_UNSUPPORTED_TABLE:'目标表的主键、生成列、约束或存储类型需要另行处理。',
});
Object.assign(messages.en,{
 targetBaselineHint:'Verify existing target tables against the captured source snapshot. Changes start after verification and keep the existing business rows.',
 targetBaselineAcknowledged:'Baselines verified',
 TARGET_BASELINE_TABLE_MISSING:'A target table is missing. Provision the table and load the original baseline before resuming.',
 TARGET_BASELINE_PRIMARY_KEY_REQUIRED:'Each source table in the baseline check requires a primary key.',
 TARGET_BASELINE_ROW_COUNT_MISMATCH:'The target row count differs from the saved source baseline. Correct the target baseline before resuming.',
 TARGET_BASELINE_ROW_MISMATCH:'Target rows differ from the saved source baseline. Correct the target baseline before resuming.',
 TARGET_BASELINE_UNSUPPORTED_TABLE:'The target table’s primary key, generated columns, constraints or storage type require a separate plan.',
});
let nodePage=null,nodeAfter='',nodeLoading=false,nodeTicket=0;
let clusterTaskPage=null,clusterTaskLoading=false,clusterTaskTicket=0;
let clusterTaskOpenTicket=0;
Object.assign(messages.zh,{OBSERVATION_STALE:'观察已过期',REGISTERING:'正在完成登记',UNOBSERVED:'等待首次观察',TASK_CONFIGURATION_NOT_APPLIED:'配置尚未在所属节点应用，请先处理创建或配置操作的错误。',OWNER_WAITING_LOCAL_OPERATION:'所属节点正在处理其他操作，稍后自动继续。',configurationActive:'当前有效',configurationDesired:'目标版本'});
Object.assign(messages.en,{OBSERVATION_STALE:'Observation expired',REGISTERING:'Admission in progress',UNOBSERVED:'Awaiting first observation',TASK_CONFIGURATION_NOT_APPLIED:'Configuration is not active on the owner; resolve the creation/configuration error first.',OWNER_WAITING_LOCAL_OPERATION:'Waiting for another local operation; retry continues automatically.',configurationActive:'Currently active',configurationDesired:'Desired version'});
Object.assign(messages.zh,{globalControl:'全局任务控制',ownerNode:'执行节点',ownerHelp:'新建和导入任务将交给所选节点。可选择建议节点或输入已登记的节点ID；离线节点的命令会等待。',ownerRequired:'请选择有效的执行节点。',tasksFirst:'首页',tasksNext:'下一页任务',taskPage:'当前页 / 可见任务总数',pageRunning:'当前页运行中的 Worker',pageAttention:'当前页需要关注',pagePending:'当前页待应用事务',globalTotal:'可见任务总数',globalScope:'操作交给所属节点执行；离线命令等待，未知结果需要核对。自动跨节点迁移尚未提供。',ownerObserved:'节点观察发布于',configurationPending:'目标配置尚未成为有效配置，请查看操作结果；拒绝提案会保留旧有效版本。',configurationAccepted:'配置提案已接受，等待所属节点应用。',globalNodesHelp:'所有入口读取同一任务权威并控制所属节点。节点失联显示未知；节点心跳不等于已经完成执行接管。',globalStop:'停止所属节点 Worker',globalWorker:'所属节点 Worker',DISPATCHED:'正在交付节点',ACCEPTED:'节点已持久接受',REJECTED:'已拒绝',CANCELLED:'已取消',OWNER_QUERY_UNAVAILABLE:'所属节点不在线或尚未完成注册，请稍后重试。',AGENT_NOT_REGISTERED:'执行节点尚未登记，请先启动该节点。',AGENT_DIRECTORY_CHANGED:'节点的数据目录身份不符，请恢复原目录并检查部署。',GLOBAL_TASK_IMPORT_REQUIRED:'已有本机任务需要先完成导入方案，不能直接切换全局模式。',GLOBAL_TASK_QUIESCENCE_REQUIRED:'切换全局协议前需正常停止旧成员，失联或心跳过期不能替代正常停止。',CONTROL_KEY_MISMATCH:'共享任务密钥不匹配，请检查各节点配置。',OWNER_COMMAND_EVIDENCE_REQUIRED:'本机操作回执缺失，需核对原状态后恢复。'});
Object.assign(messages.en,{globalControl:'Global task control',ownerNode:'Execution node',ownerHelp:'New/imported tasks run on the selected node. Choose a suggestion or enter a registered node ID; offline commands wait.',ownerRequired:'Choose a valid execution node.',tasksFirst:'First page',tasksNext:'Next tasks',taskPage:'This page / visible total',pageRunning:'Running workers on this page',pageAttention:'Attention on this page',pagePending:'Pending transactions on this page',globalTotal:'Visible task total',globalScope:'Actions execute on the owner. Offline commands wait; unknown results need reconciliation. Automatic node relocation is not available.',ownerObserved:'Owner observation published',configurationPending:'The proposed configuration is not active. Check the operation outcome; rejected proposals retain the previous active version.',configurationAccepted:'Configuration proposal accepted; waiting for the owner to apply it.',globalNodesHelp:'Every entry reads the same task authority and controls the owner. Offline state is unknown; heartbeats do not establish execution takeover.',globalStop:'Stop owner worker',globalWorker:'Owner worker',DISPATCHED:'Dispatching to owner',ACCEPTED:'Durably accepted by owner',REJECTED:'Rejected',CANCELLED:'Cancelled',OWNER_QUERY_UNAVAILABLE:'The owner is offline or not admitted yet; retry later.',AGENT_NOT_REGISTERED:'Start/register the execution node first.',AGENT_DIRECTORY_CHANGED:'The node directory identity differs; restore the original directory and review deployment.',GLOBAL_TASK_IMPORT_REQUIRED:'Existing local tasks need a reviewed import before enabling global mode.',GLOBAL_TASK_QUIESCENCE_REQUIRED:'Stop old members normally before upgrading; expiry/offline state is insufficient.',CONTROL_KEY_MISMATCH:'The shared task key differs; check member configuration.',OWNER_COMMAND_EVIDENCE_REQUIRED:'A local operation receipt is missing; reconcile original state before recovery.'});
let taskAfter='',taskHistory=[],taskTicket=0,taskLoading=false,ownerChoices=[],ownerNext=null,ownerLoaded=false,ownerLoading=false,ownerTicket=0;
let taskFilters={archive:'ACTIVE'},selectedDestination='';
let remoteTask=null;
Object.assign(messages.zh,{filterOwner:'执行节点 ID',taskSearch:'搜索任务',taskDesiredFilter:'期望状态',listArchive:'归档状态',listActive:'未归档',listAll:'全部',listPage:'第 {page} 页 · 本页 {count} 条',applyTaskFilter:'筛选任务',clearTaskFilter:'清除筛选',filteredTotal:'匹配的任务',noTaskMatch:'未找到匹配的任务',allTargets:'全部目标',targetBacklog:'待目标确认的日志事务'});
Object.assign(messages.en,{filterOwner:'Execution node ID',taskSearch:'Search tasks',taskDesiredFilter:'Desired state',listArchive:'Archive status',listActive:'Unarchived',listAll:'All',listPage:'Page {page} · {count} on this page',applyTaskFilter:'Filter tasks',clearTaskFilter:'Clear filters',filteredTotal:'Matching tasks',noTaskMatch:'No matching tasks',allTargets:'All destinations',targetBacklog:'Journal transactions awaiting destination acknowledgment'});

Object.assign(messages.zh,{nodeController:'管理入口',nodeAgent:'执行 Agent',OWNER_ROLE_REQUIRED:'所选节点只负责管理，不能执行任务，请选择执行 Agent。',TASK_OWNER_REQUIRED:'请指定执行 Agent。',CONTROLLER_OWNS_TASKS:'该节点仍拥有执行任务，请保留原节点和目录作为 Agent。',CONTROLLER_EXECUTION_DIRECTORY_NOT_EMPTY:'含执行任务的目录不能作为纯管理入口打开。'});
Object.assign(messages.en,{nodeController:'Management entry',nodeAgent:'Execution Agent',OWNER_ROLE_REQUIRED:'This node only serves management. Choose an execution Agent.',TASK_OWNER_REQUIRED:'Select an execution Agent.',CONTROLLER_OWNS_TASKS:'This node still owns tasks. Keep its original identity/directory as an Agent.',CONTROLLER_EXECUTION_DIRECTORY_NOT_EMPTY:'A directory with execution tasks cannot open as a controller-only entry.'});
Object.assign(messages.zh,{automaticPlacement:'自动分配执行 Agent',AGENT_PLACEMENT_UNAVAILABLE:'没有符合任务条件的在线 Agent。请检查任务槽、Worker 运行环境和日志库连通。',TASK_PLACEMENT_INVALID:'请选择自动分配或指定节点。'});
Object.assign(messages.en,{automaticPlacement:'Assign an Agent automatically',AGENT_PLACEMENT_UNAVAILABLE:'No online Agent qualified for this task. Check task capacity, the Worker runtime, and journal access.',TASK_PLACEMENT_INVALID:'Choose automatic assignment or select a node.'});
function globalTasks(){return session?.taskControlScope==='GLOBAL';}
function taskPlacementEnabled(){return globalTasks()||Boolean(session?.ratisTaskCommands);}
function clearTaskPages(){taskTicket++;taskAfter='';taskHistory=[];taskLoading=false;}
function clearTaskFilters(){taskFilters={archive:'ACTIVE'};selectedDestination='';$('task-filter').reset();}
function filteredTasks(){return Boolean(taskFilters.q||taskFilters.ownerNodeId||taskFilters.desired||taskFilters.archive!=='ACTIVE');}

function clearOwners(){
 ownerTicket++;ownerChoices=[];ownerNext=null;ownerLoaded=false;ownerLoading=false;
 $('task-owner').value='';$('create-owner').value='';
 $('task-auto-placement').checked=false;$('create-auto-placement').checked=false;
 $('owner-options').replaceChildren();
}
function renderOwners(){
 const enabled=taskPlacementEnabled()&&can('TASK_CREATE'),automatic=enabled&&globalTasks();
 $('task-owner-control').classList.toggle('hidden',!enabled);
 $('create-owner-row').classList.toggle('hidden',!enabled);
 $('create-placement-row').classList.toggle('hidden',!automatic);
 const globalOption=$('task-auto-placement'),wizardOption=$('create-auto-placement');
 globalOption.closest('label').classList.toggle('hidden',!automatic);
 globalOption.disabled=!automatic;wizardOption.disabled=!automatic;
 if(!automatic){globalOption.checked=false;wizardOption.checked=false;}
 const globalInput=$('task-owner'),wizardInput=$('create-owner');
 globalInput.disabled=!enabled||globalOption.checked;wizardInput.disabled=!enabled||wizardOption.checked;
 wizardInput.required=enabled&&!wizardOption.checked;
 $('owners-reload').disabled=ownerLoading;$('owners-more').disabled=ownerLoading;
 $('owners-more').classList.toggle('hidden',!ownerNext);
 if(enabled){
  if(session.nodeRole==='CONTROLLER'&&globalInput.value===session.nodeId)globalInput.value='';
  if(!globalInput.value){
   const choice=ownerChoices.find(node=>node.state==='HEALTHY')||ownerChoices[0];
   const preferred=session.nodeRole==='CONTROLLER'?choice?.id:session.nodeId;
   globalInput.value=preferred||'';
   if(!wizardInput.value)wizardInput.value=preferred||'';
  }
 }
 const options=$('owner-options');options.replaceChildren();
 for(const node of ownerChoices){
  const option=document.createElement('option');
  option.value=node.id;option.label=node.id+' · '+t(node.state||'UNKNOWN');
  options.append(option);
 }
}
async function loadOwners(after='',hops=0){
 if(!taskPlacementEnabled()||!can('TASK_CREATE')||ownerLoading)return;const ticket=++ownerTicket;ownerLoading=true;renderOwners();
 try{const page=await api('/nodes?limit=20'+(after?'&after='+encodeURIComponent(after):''));if(ticket!==ownerTicket)return;const nodes=after?[...ownerChoices]:[];for(const node of page.nodes||[])if((!node.role||['CONTROLLER_WORKER','AGENT'].includes(node.role))&&!nodes.some(value=>value.id===node.id))nodes.push(node);ownerChoices=nodes;ownerNext=page.next;ownerLoaded=true;}
 catch(error){if(ticket===ownerTicket)notify(error.message);}finally{if(ticket===ownerTicket){ownerLoading=false;renderOwners();}}
 if(ticket===ownerTicket&&!ownerChoices.length&&ownerNext&&ownerNext!==after&&hops<500)await loadOwners(ownerNext,hops+1);
}
function ownerSelection(){
 if(!taskPlacementEnabled())return{};
 const wizard=$('create-dialog').open;
 if($(wizard?'create-auto-placement':'task-auto-placement').checked)return{placement:'AUTO'};
 const id=$(wizard?'create-owner':'task-owner').value.trim();
 if(!/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/.test(id))throw new Error(t('ownerRequired'));
 return{ownerNodeId:id};
}
function localTaskPage(page,after,filters){
 const terms=(filters.q||'').toLowerCase().split(/\s+/).filter(Boolean);
 const rows=(page.tasks||[]).filter(task=>{
  const archived=task.desired==='ARCHIVED';
  if(filters.archive==='ACTIVE'&&archived||filters.archive==='ARCHIVED'&&!archived
     ||filters.desired&&task.desired!==filters.desired)return false;
  const text=[task.id,task.ownerNodeId,task.sourceDatabase,task.sourceCluster,task.targetSchema,task.sourceType,task.targetType]
   .filter(Boolean).join(' ').toLowerCase();
  return terms.every(term=>text.includes(term));
 }).sort((a,b)=>a.id<b.id?-1:a.id>b.id?1:0);
 const slice=rows.filter(task=>task.id>after).slice(0,21);
 return {...page,total:rows.length,tasks:slice.slice(0,20),next:slice.length>20?slice[19].id:null};
}
async function loadTaskPage(after=taskAfter,filters=taskFilters){
 const ticket=++taskTicket;taskLoading=true;
 const query=new URLSearchParams({limit:'20'});
 if(after)query.set('after',after);
 for(const [name,value] of Object.entries(filters))if(value)query.set(name,value);
 try{
  const result=await api('/tasks'+(globalTasks()?'?'+query:''));
  if(ticket!==taskTicket)return false;
  const global=globalTasks();
  let page=global?result:localTaskPage(result,after,filters);
  if(after&&!page.tasks?.length){
   query.delete('after');
   page=global?await api('/tasks?'+query):localTaskPage(result,'',filters);
   if(ticket!==taskTicket)return false;
   after='';taskHistory=[];
  }
  let visible=page.tasks||[];
  const remote=remoteTask;
  if(remote){
   try{
    const snapshot=await api('/tasks/'+encodeURIComponent(remote.id));
    if(ticket!==taskTicket||remote!==remoteTask)return false;
    remote.snapshot={...snapshot,ratisRemote:Boolean(snapshot.ownerNodeId&&snapshot.ownerNodeId!==session?.nodeId)};
   }catch(error){
    if(ticket!==taskTicket||remote!==remoteTask)return false;
    if([403,404].includes(error.status)){
     remoteTask=null;
     visible=visible.filter(task=>task.id!==remote.id);
     if(selected===remote.id){
      selected='';selectedDestination='';closeTaskDialogs();
     }
    }else remote.snapshot={...remote.snapshot,workerState:'UNKNOWN',statusAvailable:false,problem:error.code||'OWNER_QUERY_UNAVAILABLE'};
   }
   if(remoteTask===remote)visible=[...visible.filter(task=>task.id!==remote.id),remote.snapshot];
  }
  taskAfter=after;taskFilters=filters;latest={...page,tasks:visible,invalidConfigs:page.invalidConfigs||[]};return true;
 }finally{if(ticket===taskTicket)taskLoading=false;}
}
async function applyTaskFilters(filters){
 if(session?.tenantChoices){taskFilters=filters;renderTenant();return;}
 try{if(await loadTaskPage('',filters)){taskHistory=[];render();}}catch(error){render();notify(error.message);}
}
async function taskPage(direction){if(taskLoading)return;const before=taskAfter,history=[...taskHistory],after=direction==='first'?'':direction==='previous'?history.at(-1)||'':latest.next;if(after==null)return;
 try{if(await loadTaskPage(after)){taskHistory=!taskAfter||direction==='first'?[]:direction==='previous'?history.slice(0,-1):[...history,before];render();}}catch(error){render();notify(error.message);}
}
let activeView='tasks';
let taskDetailOpen=false,taskListScroll=0;
Object.assign(messages.zh,{systemSettingsTitle:'系统设置',systemSettingsReload:'刷新设置',ROLE_AUDITOR:'审计只读'});
Object.assign(messages.en,{systemSettingsTitle:'System settings',systemSettingsReload:'Reload settings',ROLE_AUDITOR:'Read-only auditor'});
Object.assign(messages.zh,{ROLE_MEMBER:'成员',accessWelcomeTitle:'欢迎使用 RivoMesh',
 accessWelcomeDescription:'在这里管理同步任务、连接并查询数据。',
 accessWelcomeHelp:'你的账号正在等待授权。联系管理员为你开通所需功能。'});
Object.assign(messages.en,{ROLE_MEMBER:'Member',accessWelcomeTitle:'Welcome to RivoMesh',
 accessWelcomeDescription:'Manage synchronization tasks, connections and data queries here.',
 accessWelcomeHelp:'Your account is awaiting access. Contact an administrator to request the features you need.'});
const viewTitleKeys={tenant:'tasks','tenant-settings':'tenantSettings','managed-files':'managedFiles','system-settings':'systemSettingsTitle',accounts:'accountsTitle',audit:'auditTitle',operations:'operationsGuide'};
Object.assign(messages.zh,{skipToContent:'跳到主要内容',darkTheme:'深色外观',loginOidc:'使用组织账号登录'});
Object.assign(messages.en,{skipToContent:'Skip to main content',darkTheme:'Dark theme',loginOidc:'Sign in with your organization'});
Object.assign(messages.zh,{
 operationsGuide:'运维指引',
 operationsTasks:'配置和检查同步任务',
 operationsTasksHelp:'在「连接」检查账号、目录和权限。在「同步任务」新建或导入任务。编辑已有任务时，从「配置和历史」预览映射、替换连接并查看版本。',
 operationsTaskManual:'配置、导出和恢复',
 operationsPipelineManual:'数据流与同步起点',
 operationsAdministration:'管理账号、节点与执行位置',
 operationsAdministrationHelp:'从「账号」设置用户、会话和组织登录。从「节点」检查成员、暂停执行或调整节点配置。任务卡片显示当前归属及历史指标。',
 operationsAccountsManual:'账号和权限手册',
 operationsNodesManual:'节点登记及恢复',
 operationsExecutionManual:'任务执行与状态',
 operationsRecovery:'诊断和恢复同步',
 operationsRecoveryHelp:'从任务详情打开「诊断」，核对故障阶段和原位点，再选择可用的恢复操作。数据核对、事务跳过及修补以任务权限和故障证据为准。',
 operationsRecoveryManual:'采集故障恢复',
 operationsFailuresManual:'失败事务的处理',
 operationsValidationManual:'数据校验与差异',
 operationsDeployment:'安装、升级和查看日志',
 operationsDeploymentHelp:'用部署手册选择单机、Docker、Linux 服务或 Kubernetes。Kubernetes 分别给出 Helm 和原生 YAML 命令。使用 Java 21 并保留原持久卷。',
 operationsDeploymentManual:'启动、日志和部署命令',
 operationsReleaseManual:'制品及外置 JDBC 驱动',
 operationsMigration:'离线迁移与已有目标接管',
 wizardJournalProduct:'日志数据库产品',
 operationsAdoptionManual:'接管既有目标及恢复约束',
 operationsAnalytical:'分析库对象与回执维护',
 operationsAnalyticalHelp:'从对应产品手册选择已验证的检查或迁移档案。记录原回执，在维护窗口使用同一份计划核对中断阶段。',
 operationsEvidence:'导出审计和核对消息回执',
 operationsEvidenceHelp:'在「安全审计」查看和导出当前页。全量审计和链校验从审计手册进入。消息回执和发布确认使用对应 Broker 的流程。',
 operationsAuditManual:'审计导出和校验',
 operationsMessagingManual:'消息目标与回执恢复'
});
Object.assign(messages.en,{
 operationsGuide:'Operations guide',
 operationsTasks:'Configure and check a task',
 operationsTasksHelp:'Use Connections to check accounts, catalogs and permissions. Create or import a pipeline from Pipelines. Use Configuration & history to review mappings, replace connections and inspect revisions.',
 operationsTaskManual:'Configuration, export and restore',
 operationsPipelineManual:'Pipelines and synchronization positions',
 operationsAdministration:'Manage accounts, nodes and execution',
 operationsAdministrationHelp:'Use Accounts for users, sessions and organization sign-in. Use Nodes to inspect members, hold execution and edit node settings. Task cards show ownership and historical metrics.',
 operationsAccountsManual:'Accounts and permissions',
 operationsNodesManual:'Node registration and recovery',
 operationsExecutionManual:'Task execution and states',
 operationsRecovery:'Diagnose and recover synchronization',
 operationsRecoveryHelp:'Open Diagnostics on the task to review the failure and original position. Task permissions and recorded evidence determine the available validation, transaction skip and repair actions.',
 operationsRecoveryManual:'Source capture recovery',
 operationsFailuresManual:'Failed transaction handling',
 operationsValidationManual:'Data validation and differences',
 operationsDeployment:'Install, upgrade and read logs',
 operationsDeploymentHelp:'Use the deployment guide for standalone, Docker, Linux services and Kubernetes. It has separate Helm and native YAML commands. Use Java 21 and retain existing persistent volumes.',
 operationsDeploymentManual:'Startup, logs and deployment commands',
 operationsReleaseManual:'Artifacts and external JDBC drivers',
 operationsMigration:'Offline migration and existing destination adoption',
 operationsAdoptionManual:'Existing destination adoption and constraints',
 wizardJournalProduct:'Journal database product',
 operationsAnalytical:'Maintain analytics objects and receipts',
 operationsAnalyticalHelp:'Choose a verified review or migration profile from the product guide. Record the original receipt and use the same plan to identify an interrupted phase.',
 operationsEvidence:'Export audits and check broker receipts',
 operationsEvidenceHelp:'Use Security audit to inspect and export the current page. Use the audit guide for full export and chain verification. Inspect message receipts using the broker-specific procedure.',
 operationsAuditManual:'Audit export and verification',
 operationsMessagingManual:'Messaging destinations and receipt recovery'
});
let lang=localStorage.getItem('rivomesh-language')||(navigator.language.startsWith('zh')?'zh':'en'),selected='',latest={tasks:[],invalidConfigs:[]},capabilities=[],session=null,sessionGeneration=0,busy=null,step=0;
let failureDialog=null,failureTicket=0,taskDeleteDialog=null,structureDialog=null;
const nativeSnapshotText=new Map();
const $=id=>document.getElementById(id),message=key=>messages[lang][key]||nativeSnapshotText.get(key)?.[lang],t=key=>message(key)||key;
function nativeSnapshot(product){
 return capabilities.find(row=>row.id===product&&row.nativeSnapshot)?.nativeSnapshot;
}
function catalogSnapshot(product){
 return capabilities.find(row=>row.id===product&&row.catalogSnapshot)?.catalogSnapshot;
}
function catalogSnapshotTarget(product){
 const profile=catalogSnapshot(product);
 return Boolean(profile&&profile.snapshotTarget!==false);
}
function analyticalConnector(product){
 return capabilities.find(row=>row.id===product&&row.role==='SINK'&&row.analyticalConnector?.available)?.analyticalConnector
  ||window.RivomeshConnections?.analyticalConnector(product);
}
const legacyAnalyticalProfiles=window.RivomeshLegacyAnalytical||{};
const legacyAnalytical=product=>legacyAnalyticalProfiles[product];
const analyticalProducts=(feature)=>Object.keys(legacyAnalyticalProfiles).filter(id=>legacyAnalytical(id)[feature]);
function analyticalWizard(product){return analyticalConnector(product)?.wizard||legacyAnalytical(product)?.wizard;}
function analyticalLabel(product,key){
 return analyticalWizard(product)?.messages?.[key]?'analytical.'+product+'.'+key:key;
}
function nativeSnapshotUi(product){
 const row=capabilities.find(row=>row.id===product&&(row.nativeSnapshotUi||row.fileSnapshotUi||row.dataWorkspaceUi||row.catalogSnapshot?.hints));
 const ui=row?.nativeSnapshotUi||row?.fileSnapshotUi||row?.dataWorkspaceUi||row?.catalogSnapshot;
 return ui?.examples?.length ? {...ui.hints,examples:ui.examples} : ui?.hints;
}
function nativeLabel(product,field){
 return nativeSnapshotUi(product)?.labels?.[field]?'connector.'+product+'.'+field:null;
}
function loadNativeSnapshotText(){
 nativeSnapshotText.clear();
 for(const {id,nativeSnapshotUi,fileSnapshotUi,dataWorkspaceUi,catalogSnapshot,nativeSnapshot:profile} of capabilities){
  const ui=nativeSnapshotUi||fileSnapshotUi||dataWorkspaceUi||catalogSnapshot;
  for(const option of profile?.integerOptions||[])
   nativeSnapshotText.set('connector.'+id+'.option.'+option.key,option.label);
  if(!ui?.hints)continue;
  for(const [key,value] of Object.entries(ui.hints.labels||{}))nativeSnapshotText.set('connector.'+id+'.'+key,value);
  for(const [code,value] of Object.entries(ui.hints.errors||{})){
   if(code.startsWith(ui.errorPrefix+'_')&&/^[A-Z][A-Z0-9_]{1,127}$/.test(code))nativeSnapshotText.set(code,value);
  }
 }
 for(const row of capabilities){
  for(const [key,labels] of Object.entries(row.jdbcConsoleText?.labels||{})){
   if(/^[A-Za-z][A-Za-z0-9_]{0,127}$/.test(key)
      &&typeof labels?.[0]==='string'&&typeof labels?.[1]==='string')
    nativeSnapshotText.set(key,{zh:labels[0],en:labels[1]});
  }
  const wizard=row.analyticalConnector?.wizard;
  if(!wizard||row.role!=='SINK')continue;
  for(const [key,value] of Object.entries(wizard.messages||{})){
   if(!/^[A-Za-z][A-Za-z0-9_]{0,127}$/.test(key))continue;
   nativeSnapshotText.set('analytical.'+row.id+'.'+key,value);
   if(key.startsWith(row.id+'_'))nativeSnapshotText.set(key,value);
  }
 }
}

const can=permission=>Boolean(session?.permissions?.includes(permission));
const auditOnly=()=>session?.role==='AUDITOR';
const canControlTask=id=>can('TASK_CONTROL')&&(!Array.isArray(session?.taskControlIds)||session.taskControlIds.includes(id));
function closeTaskDialogs(){
 $('task-confirm-cancel')?.click();$('task-feedback')?.remove();
 window.RivomeshWorkspaceMetrics?.close();taskDeleteDialog?.close();structureDialog?.close();
 for(const source of Object.values(sourceRecoveryViews))source.close?.();
 closeFailureEvidence();closeCaptureRecovery();closeWorkerDiagnostics();
 window.RivomeshRecovery?.close();window.RivomeshHandoff?.close();window.RivomeshValidation?.close();window.RivomeshEditor?.close();
}
const legacyJdbcProfiles=window.RivomeshLegacyJdbcProfiles||{};
const defaultTaskSource=Object.keys(legacyJdbcProfiles).find(product=>legacyJdbcProfiles[product].defaultTaskSource);
const historicalTask=product=>legacyJdbcProfiles[product]?.historicalTask;
const binlogFaultLabels=product=>Boolean(legacyJdbcProfiles[product]?.binlogFaultLabels);
const supportsSqlReceiptRecovery=product=>Boolean(historicalTask(product)?.receiptRecovery||jdbcWorkspaceProfile(product)?.reviewedTransactions);
for(const option of document.querySelectorAll('[data-historical-jdbc-target]')){
 const product=Object.keys(legacyJdbcProfiles).find(id=>legacyJdbcProfiles[id].historicalTask);
 option.value=product||'';
 option.textContent=legacyJdbcProfiles[product]?.brandName||'';
}
for(const option of document.querySelectorAll('[data-default-task-source]')){
 option.value=defaultTaskSource||'';
 option.textContent=legacyJdbcProfiles[defaultTaskSource]?.brandName||'';
}
const sourceRecoveryViews=window.RivomeshSourceRecoveryViews||{};
for(const marker of document.querySelectorAll('[data-catalog-target-options],[data-catalog-journal-options]')){
 for(const [id,profile] of Object.entries(legacyJdbcProfiles)){
  const include=marker.hasAttribute('data-catalog-target-options')?profile.catalogTargetOption:profile.catalogJournalOption;
  if(!include)continue;
  const option=document.createElement('option');option.value=id;option.textContent=profile.brandName;marker.before(option);
 }
 marker.remove();
}
const defaultJournalProfile=Object.values(legacyJdbcProfiles).find(profile=>profile.workspace?.journalEndpointExample);
if(defaultJournalProfile)$('create-form').elements.journalUrl.placeholder=defaultJournalProfile.workspace.journalEndpointExample;
const scopeOptions=Object.values(legacyJdbcProfiles).find(profile=>profile.databaseScopeLabel);
if(scopeOptions)$('create-form').querySelector('[name=sourceScope] [value=DATABASE]').dataset.i18n=scopeOptions.databaseScopeLabel;
const ddlReviewPlans=window.RivomeshDdlReviewPlans||{};
const legacyCatalogProfile=product=>legacyJdbcProfiles[product]?.legacyCatalog;
const legacyCatalogProfiles=Object.entries(legacyJdbcProfiles)
 .filter(([,profile])=>profile.legacyCatalog?.catalogSnapshot)
 .sort(([,left],[,right])=>left.legacyCatalog.wizardOrder-right.legacyCatalog.wizardOrder);
for(const marker of document.querySelectorAll('[data-legacy-catalog-options]')){
 for(const [product,profile] of legacyCatalogProfiles){
  const option=document.createElement('option');
  option.textContent=profile.legacyCatalog.name;
  option.value=product;marker.before(option);
 }
 marker.remove();
}
const jdbcSnapshotWizard=product=>legacyJdbcProfiles[product]?.snapshotWizard;
const jdbcLegacyTarget=product=>legacyJdbcProfiles[product]?.target;
const jdbcProductsWith=feature=>Object.keys(legacyJdbcProfiles).filter(product=>legacyJdbcProfiles[product][feature]);
const namedTableSource=product=>legacyJdbcProfiles[product]?.namedTableSource;
const flatHistory=product=>legacyJdbcProfiles[product]?.flatHistoricalStart;
const flatHistoryValue=(product,form)=>form[flatHistory(product)?.property]?.value.trim();
for(const marker of document.querySelectorAll('[data-jdbc-flat-history]')){
 for(const [product,{flatHistoricalStart:profile}] of Object.entries(legacyJdbcProfiles)){
  if(!profile)continue;
  const label=document.createElement('label'), caption=document.createElement('span');
  const input=document.createElement('textarea'), help=document.createElement('small');
  label.dataset.wizardSource=product;
  caption.dataset.i18n=profile.label;
  input.name=profile.property;
  input.rows=2;
  input.maxLength=profile.maxLength;
  input.autocomplete='off';
  input.spellcheck=false;
  help.id='wizard-history-'+product.toLowerCase();
  help.dataset.i18n=profile.help;
  input.setAttribute('aria-describedby',help.id);
  label.append(caption,input,help);
  marker.before(label);
 }
 marker.remove();
}
function validateFlatHistory(product,form){
 const profile=flatHistory(product);
 if(!profile)return;
 const input=form[profile.property], value=flatHistoryValue(product,form);
 const alternate=profile.alternate;
 const rule=alternate&&form[alternate.field]?.value===alternate.value?alternate:profile;
 const observed=window.RivomeshConnections?.wizardSourceVersion();
 const version=observed?.expected||observed?.observed||'';
 const normalized=rule.ignoreWhitespace?value.replace(/\s+/g,''):value;
 input.setCustomValidity(!value?'':!new RegExp(profile.versionPattern).test(version)?t(profile.unsupported)
  :new RegExp(rule.pattern,'i').test(normalized)?'':t(rule.invalid));
}
const namedTableValues=(form,profile)=>form[profile.tablesField].value.split(/[,\n]/).map(name=>name.trim()).filter(Boolean);
const diagnosticDisplays=Object.values(legacyJdbcProfiles).flatMap(profile=>profile.failureDisplay||[]);
const formTemplate=document.querySelector('[data-jdbc-named-source]');
for(const [product,{namedTableSource:profile}] of Object.entries(legacyJdbcProfiles)){
 if(!profile)continue;
 const section=document.createElement('div');
 section.className=profile.bindings?'hidden':'hidden form-grid';
 section.dataset.wizardSource=product;
 const groups=new Map();
 for(const field of profile.fields){
  const caption=document.createElement('span'),label=document.createElement('label');
  caption.dataset.i18n=field.label;
  const input=document.createElement(field.rows?'textarea':'input');
  input.name=field.name;input.required=Boolean(field.required);input.disabled=true;
  if(field.rows)input.rows=field.rows;
  if(field.type)input.type=field.type;
  if(field.value!==undefined){input.value=field.value;input.defaultValue=field.value;}
  if(field.placeholder)input.placeholder=field.placeholder;
  for(const attribute of ['pattern','maxLength','inputMode','spellcheck'])if(field[attribute]!==undefined)input[attribute]=field[attribute];
  label.append(...(field.type==='checkbox'?[input,caption]:[caption,input]));
  const groupName=field.fieldset||field.details;
  if(groupName&&!groups.has(groupName)){
   const container=document.createElement(field.details?'details':'fieldset');
   const heading=document.createElement(field.details?'summary':'legend');
   heading.dataset.i18n=groupName;container.append(heading);
   if(field.details)container.className='source-history';
   if(field.help){const help=document.createElement('p');help.className='subtle';help.dataset.i18n=field.help;container.append(help);}
   groups.set(groupName,container);section.append(container);
  }
  (groups.get(groupName)||section).append(label);
 }
 formTemplate.before(section);
}
formTemplate.remove();
const singleConnectedDatabase=product=>Boolean(jdbcLegacyTarget(product)?.singleConnectedDatabase);
const jdbcProductsFor=role=>Object.entries(legacyJdbcProfiles).filter(([,profile])=>profile.wizardLabels?.[role]);
for(const marker of document.querySelectorAll('[data-jdbc-v1-option]')){
 for(const [product,profile] of jdbcProductsFor(marker.dataset.jdbcV1Option)){
  if(marker.dataset.jdbcV1Option==='SINK'&&profile.legacyTargetId){
   const alias=document.createElement('option');
   alias.value=profile.legacyTargetId;alias.textContent=profile.legacyTargetLabel;alias.hidden=true;
   marker.before(alias);
  }
  const option=document.createElement('option');
  option.textContent=profile.wizardLabels[marker.dataset.jdbcV1Option];
  option.defaultSelected=profile.defaultWizardRoles?.includes(marker.dataset.jdbcV1Option)??false;
  option.value=product;marker.before(option);
 }
 marker.remove();
}
for(const profile of Object.values(legacyJdbcProfiles)){
 for(const locale of ['zh','en'])Object.assign(messages[locale],profile.snapshotWizard?.text?.[locale],profile.consoleText?.[locale]);
}
function jdbcWorkspaceProfile(product){
 return capabilities.find(row=>row.id===product)?.jdbcWorkspace||legacyJdbcProfiles[product]?.workspace;
}
function jdbcConsoleText(product){
 return capabilities.find(row=>row.id===product&&row.jdbcConsoleText)?.jdbcConsoleText;
}
function jdbcCaptureWizard(product){
 const row=capabilities.find(capability=>capability.id===product&&capability.role==='SOURCE');
 if(row?.providerProblem)return null;
 return row?.jdbcCaptureWizard||legacyJdbcProfiles[product]?.capture;
}
function sourceObjectScope(product){
 const row=capabilities.find(capability=>capability.id===product&&capability.role==='SOURCE');
 if(row?.providerProblem)return null;
 return row?.sourceObjectScope||legacyJdbcProfiles[product]?.objectScope;
}
function legacyRelationalPeer(product,role){
 const row=capabilities.find(capability=>capability.id===product&&capability.role===role);
 if(row?.providerProblem)return false;
 return row?.legacyRelationalPeer??legacyJdbcProfiles[product]?.workspace?.legacyRelationalPeer??false;
}
function usesJdbcSourceFields(product){
 return Boolean(jdbcCaptureWizard(product)||sourceObjectScope(product)?.level==='SCHEMA');
}
function legacyWizardTargets(product){
 const row=capabilities.find(capability=>capability.id===product&&capability.role==='SOURCE');
 return row?.legacyWizardTargets||((legacyJdbcProfiles[product]?.legacySourcePeer||legacyRelationalPeer(product,'SOURCE'))
  ?Object.keys(legacyJdbcProfiles).filter(id=>legacyJdbcProfiles[id].legacyTarget):null);
}
function jdbcTargetProfile(product){
 const row=capabilities.find(capability=>capability.id===product&&capability.role==='SINK');
 if(row?.providerProblem)return null;
 return row?.jdbcConnector||window.RivomeshConnections?.jdbcConnector(product)||legacyJdbcProfiles[product]?.target;
}
const defaultJdbcWorkspace=Object.keys(legacyJdbcProfiles).find(product=>legacyJdbcProfiles[product].workspace?.reviewedTransactions);
for(const option of document.querySelectorAll('[data-default-jdbc-workspace]')){
 option.value=defaultJdbcWorkspace||'';
 option.textContent=legacyJdbcProfiles[defaultJdbcWorkspace]?.workspace?.name||'';
}
function showUserActions(open){
 $('user-actions').hidden=!open;
 $('session-info').setAttribute('aria-expanded',String(open));
}
const userMenu=$('user-menu');
userMenu.onpointerenter=e=>{if(e.pointerType==='mouse')showUserActions(true);};
userMenu.onpointerleave=e=>{if(e.pointerType==='mouse'&&document.activeElement!==$('logout'))showUserActions(false);};
$('session-info').onclick=()=>showUserActions($('user-actions').hidden);
userMenu.onfocusout=e=>{if(!userMenu.contains(e.relatedTarget))showUserActions(false);};
userMenu.onkeydown=e=>{
 if(e.key==='Escape'&&!$('user-actions').hidden){
  e.stopPropagation();showUserActions(false);$('session-info').focus();
 }
};
document.addEventListener('pointerdown',e=>{if(!$('user-actions').hidden&&!userMenu.contains(e.target))showUserActions(false);});
function forgetSession(){cancelModuleRequest();showUserActions(false);document.body.classList.add('session-pending');resetTenant();stopRealtime();closeAdapterDetails();if(activeView!=='tasks')view('tasks');window.RivomeshConnections?.clear();window.RivomeshSqlWorkspace?.clear();closeTaskDialogs();taskDetailOpen=false;taskListScroll=0;selected='';selectedDestination='';remoteTask=null;clearTaskFilters();window.RivomeshAccounts?.close();window.RivomeshAudit?.close();window.RivomeshWorkspaceWrites?.reset();sessionGeneration++;session=null;busy=null;clearTaskPages();clearOwners();clearNodes();clearDraft();$('create-dialog').close();capabilities=[];nativeSnapshotText.clear();latest={tasks:[],invalidConfigs:[]};render();renderAdapters();}
const text=(tag,value,cls)=>{const e=document.createElement(tag);e.textContent=value;if(cls)e.className=cls;return e;};
const catalogObjectPaths = {
  DATABASE:'M3 5c0-4 14-4 14 0s-14 4-14 0Zm0 0v10c0 4 14 4 14 0V5M3 10c0 4 14 4 14 0',
  SCHEMA:'M2.5 5.5h6l2 2h7v9h-15z',
  TABLE:'M3 4h14v12H3zM3 8h14M8 8v8M3 12h14',
  VIEW:'M2 10s3.4-5 8-5 8 5 8 5-3.4 5-8 5-8-5-8-5zm10 0a2 2 0 1 1-4 0 2 2 0 0 1 4 0',
  COLUMN:'M4 4h12v12H4zM8 4v12M12 4v12',
  INDEX:'M3 5h2m3 0h9M3 10h2m3 0h9M3 15h2m3 0h9',
  STREAM:'M2 6h11l-2-2m2 2-2 2m-5 6h12l-2-2m2 2-2 2',
  KEY:'M10.5 8a3.5 3.5 0 1 1 2.1 3.2L7 17H3v-3l5.3-5.3'
};
function catalogObjectIcon(kind) {
  const ns = 'http://www.w3.org/2000/svg';
  const svg = document.createElementNS(ns, 'svg'), path = document.createElementNS(ns, 'path');
  svg.setAttribute('viewBox', '0 0 20 20');
  svg.setAttribute('aria-hidden', 'true');
  svg.setAttribute('class', 'sql-kind-icon sql-kind-' + kind.toLowerCase());
  path.setAttribute('d', catalogObjectPaths[kind] || catalogObjectPaths.TABLE);
  svg.append(path);
  return svg;
}

function catalogObjectKind(kind,type) {
 if(kind==='CATALOG')return 'DATABASE';
 if(kind==='TABLE'&&String(type).toUpperCase().includes('VIEW'))return 'VIEW';
 return kind==='TOPIC'?'STREAM':kind;
}
function layoutDialog(dialog,heading,close,content,actions,frame=text('div')){
 const header=text('div','','dialog-heading'),body=text('div','','dialog-content');
 close.type='button';
 header.append(heading,close);
 body.append(...content);
 frame.classList.add('dialog-frame');
 frame.append(header,body);
 if(actions){
  actions.classList.add('dialog-actions','dialog-footer');
  frame.append(actions);
 }
 dialog.classList.add('managed-dialog');
 dialog.append(frame);
}
function showManagedDialog(dialog){
 const opener=document.activeElement;
 dialog.addEventListener('close',()=>{
  if(opener?.isConnected||document.querySelector('dialog[open]'))return;
  const rebuilt=window.RivomeshConnections?.replacementFor?.(opener);
  if(rebuilt){
   rebuilt.focus({preventScroll:true});
   return;
  }
  const active=document.activeElement;
  if(active!==document.body&&!dialog.contains(active))return;
  const replacement=(opener?.id&&$(opener.id))
   ||(taskDetailOpen?$('task-list-back'):document.querySelector('#task-list .task-card.selected'))||$('tasks-nav');
  replacement.focus();
 },{once:true});
 dialog.showModal();
}
function managedTenantPath(){
 return tenantPage?.id&&session?.managedTenants?.some(row=>row.id===tenantPage.id)?'/tenants/'+tenantPage.id:'';
}
function openOperationsGuide(section){
 if(!session||!managedTenantPath()&&session.managedNavigation&&!can('GUIDE_READ'))return;
 translateOperationsManuals();view('operations');
 const guide=$('operations-view');
 if(section){
  for(const topic of guide.querySelectorAll('details'))topic.open=topic.id===section;
  $(section).querySelector('summary').focus();
 }
}
$('operations-nav').onclick=()=>openOperationsGuide('operations-tasks');
function translateOperationsManuals(){
 const language=lang==='zh'?'zh-CN':'en';
 const manuals=$('analytical-operator-manuals');
 if(manuals){
  const guides=new Map();
  for(const row of capabilities){
   if(!/^[a-z0-9-]{1,64}$/.test(row.operatorManual||''))continue;
   guides.set(row.operatorManual,row.analyticalConnector?.name||row.catalogSnapshot?.name||row.name||row.id);
  }
  for(const {operatorManual,name} of Object.values(legacyAnalyticalProfiles)){
   if(/^[a-z0-9-]{1,64}$/.test(operatorManual||'')&&!guides.has(operatorManual))guides.set(operatorManual,name);
  }
  const links=document.createDocumentFragment();
  for(const [manual,name] of guides){
   const item=text('li'),link=text('a',name);
   link.dataset.operatorManual=manual;link.target='_blank';link.rel='noopener';
   item.append(link);links.append(item);
  }
  manuals.replaceChildren(links);
 }
 const productManuals=$('jdbc-operator-manuals');
 if(productManuals)productManuals.replaceChildren(...Object.values(legacyJdbcProfiles).flatMap(({receiptMigration})=>{
  if(!/^[a-z0-9-]{1,64}$/.test(receiptMigration?.manual||''))return [];
  const item=text('li'),link=text('a',t(receiptMigration.manualLabel));
  link.dataset.operatorManual=receiptMigration.manual;link.target='_blank';link.rel='noopener';
  item.append(link);
  if(receiptMigration.operatingHint)item.append(text('p',t(receiptMigration.operatingHint),'subtle'));
  return [item];
 }));
 const tenant=managedTenantPath(),prefix=tenant||session?.managedNavigation?'/api'+tenant:'';
 for(const manual of $('operations-view').querySelectorAll('[data-operator-manual]'))
  manual.href=publicPath(prefix+'/operations/'+language+'/'+manual.dataset.operatorManual);
}
function translate(){translateOperationsManuals();if(failureDialog){failureDialog.querySelectorAll('[data-failure-label]').forEach(e=>e.textContent=t(e.dataset.failureLabel));const events=failureDialog.querySelector('.failure-event-list');if(events?._failureEvents)renderFailureEvents(events,events._failureEvents);}document.documentElement.lang=lang==='zh'?'zh-CN':'en';document.querySelectorAll('[data-i18n]').forEach(e=>e.textContent=t(e.dataset.i18n));$('language').textContent=lang==='zh'?'English':'中文';[0,1,2].forEach(i=>$('step-label-'+i).textContent=t('step'+i));render();renderAdapters();renderNodes();$('page-title').textContent=viewTitle(activeView);if($('create-dialog').open)wizardMode();window.RivomeshEditor?.translate();window.RivomeshAudit?.translate();window.RivomeshAccounts?.translate();window.RivomeshRecovery?.translate();window.RivomeshNodeSettings?.render();window.RivomeshWorkspaceMetrics?.render();window.RivomeshSqlWorkspace?.render();window.RivomeshWorkspaceWrites?.render();window.RivomeshManagedFiles?.render();}
Object.assign(messages.zh,{
 JDBC_DRIVER_UNAVAILABLE:'驱动无法加载。检查执行节点的驱动文件和 classpath。',
 JDBC_DRIVER_JAVA_VERSION_UNSUPPORTED:'驱动要求更新的 Java。请提供与 Temurin 21 兼容的驱动。',
 JDBC_DRIVER_LINKAGE_INVALID:'驱动依赖不完整或冲突。请检查执行节点上的驱动和依赖版本。'
});
Object.assign(messages.en,{
 JDBC_DRIVER_UNAVAILABLE:'The driver failed to load. Check the execution node driver file and classpath.',
 JDBC_DRIVER_JAVA_VERSION_UNSUPPORTED:'The driver needs a newer Java version. Supply a Temurin 21-compatible driver.',
 JDBC_DRIVER_LINKAGE_INVALID:'Driver dependencies are missing or conflicting. Check their versions on the execution node.'
});
Object.assign(messages.zh,{
  MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED:'已初始化的消息目标缺失。请核对入口和原存储，再恢复原资源或审阅重建计划。',
  MESSAGE_DESTINATION_CHANGED_REBUILD_REQUIRED:'消息流身份已变化。请恢复原流或审阅重建及消费缺口计划。',
});
Object.assign(messages.en,{
  MESSAGE_DESTINATION_MISSING_REBUILD_REQUIRED:'The initialized message destination is missing. Verify the endpoint and original storage, then restore the resource or review a rebuild plan.',
  MESSAGE_DESTINATION_CHANGED_REBUILD_REQUIRED:'The message stream identity changed. Restore the original stream or review a rebuild and consumer gap plan.',
});
const legacyMessages=window.RivomeshLegacyMessages||{};
const fixedDataProfiles=legacyMessages.dataProducts||{};
const fixedData=product=>fixedDataProfiles[product];
const legacyMessageProfiles=legacyMessages.products||{};
const brokerWizards=legacyMessages.brokerWizards||{};
const legacyMessage=product=>legacyMessageProfiles[product];
for(const language of ['zh','en'])Object.assign(messages[language],legacyMessages.messages?.[language]);
function explain(code){return message(code)||(code&&code.startsWith('SQL_')?t('SQL'):t('UNKNOWN'))+(code?' ['+code+']':'');}
function notify(message){$('notice').textContent=message;$('notice').classList.remove('hidden');}
function requestId(){return 'ui_'+Array.from(crypto.getRandomValues(new Uint8Array(16)),v=>v.toString(16).padStart(2,'0')).join('');}
function suggestedResourceId(prefix, qualifier=''){
 const slug=qualifier.toLowerCase().replace(/[^a-z0-9]+/g,'-').slice(0,32).replace(/^-+|-+$/g,'');
 const suffix=requestId().slice(3,19);
 return [prefix,slug,suffix].filter(Boolean).join('-');
}
const browserBasePath=document.querySelector('meta[name=rivomesh-base-path]')?.content||'';
const publicPath=path=>browserBasePath+path;
async function api(path,options={},initialRead=null){
 const generation=sessionGeneration;
 const sessionRead=path==='/session'&&(!options.method||options.method==='GET');
 const readOptions={...options,credentials:'same-origin',headers:{
  ...(sessionRead?{'X-Rivomesh-Session-Refresh':'1'}:{}),
  ...(sessionRead&&selectedTenant()||session?.canReturnToPlatform&&path.startsWith('/tenants/')?
    {'X-Rivomesh-Tenant':selectedTenant()}:{}),
  ...(options.method&&options.method!=='GET'&&session?.csrfToken?{'X-CSRF-Token':session.csrfToken}:{}),...options.headers}};
 for(const delay of [0,120,350,700]){
  if(delay)await new Promise(resolve=>setTimeout(resolve,delay));
  if(generation!==sessionGeneration)throw new Error(t('SESSION_CHANGED'));
  const early=sessionRead&&!delay&&initialRead?.tenant===selectedTenant()?await initialRead.response:null;
  const r=early??await fetch(publicPath('/api'+path),readOptions);
  const data=await r.json();
  if(generation!==sessionGeneration)throw new Error(t('SESSION_CHANGED'));
  if(r.ok)return data;
  const needsRefresh=data.code==='SESSION_REFRESH_REQUIRED'||data.code==='CSRF_REJECTED'||r.status===401;
  if(sessionRead&&delay!==700){
   if(r.status===503&&data.code==='CONTROL_STORE_UNAVAILABLE')continue;
   if(needsRefresh&&(session||r.status===409))continue;
  }
  if(r.status===401&&(sessionRead||!session)){forgetSession();showLogin();}
  else if(needsRefresh&&session)setTimeout(()=>{if(generation===sessionGeneration)refresh();},0);
  const error=new Error(explain(data.code));error.code=data.code;error.status=r.status;
  if(typeof data.detail==='string')error.detail=data.detail;
  throw error;
 }
}
Object.assign(messages.zh,{platformContext:'平台管理',tenantLabel:'租户',tenantChoose:'选择租户',tenantWorkspaceGrant:'此租户没有可用的数据工作区授权。请联系授权管理员为账号分配指定连接的查询或变更权限。',tenantWaiting:'暂无可访问的租户，请联系管理员确认邀请和登录方式。',
 tenantRevision:'配置版本',tenantSource:'源连接',tenantTarget:'目标连接',tenantPick:'请在侧栏选择租户。',tenantReload:'刷新',tenantProgress:'订阅确认序号',tenantEmpty:'当前租户没有可查看的任务。',tenantTaskList:'任务操作取决于当前租户授权和任务状态。',
 tenantYamlInvalid:'请选择不超过 512 KiB 的引用式 YAML 文件。',
 tenantYamlHelp:'也可选择不超过 512 KiB 的引用式 YAML，仅使用本租户连接，不要包含凭据。',
 tenantImportHelp:'选择不超过 64 KiB 的任务 JSON。source 和 target 只填写当前租户的连接 id 和 revision，不要包含凭据。预览通过后确认导入。',
 tenantImportInvalid:'请选择 64 KiB 以内的有效任务 JSON 文件。',tenantImportConfirm:'确认导入',
 tenantDiscard:'切换租户会清空 SQL 草稿和未保存的修改，是否继续？',TENANT_LOCAL_REQUIRED:'此入口未启用当前租户的资源操作。请联系平台管理员检查共享账号和节点分配。',tenantUnavailable:'当前登录方式无法访问此租户，请重新选择。'});
Object.assign(messages.en,{platformContext:'Platform management',tenantLabel:'Tenant',tenantChoose:'Select a tenant',tenantWorkspaceGrant:'No workspace access is available in this tenant. Ask an administrator for query or change access to a specific connection.',tenantWaiting:'No tenant is available. Ask an administrator to check your invitation and sign-in method.',
 tenantRevision:'Configuration revision',tenantSource:'Source connection',tenantTarget:'Target connection',tenantPick:'Select a tenant in the sidebar.',tenantReload:'Refresh',tenantProgress:'Subscription acknowledgements',tenantEmpty:'No tasks are visible in this tenant.',tenantTaskList:'Available actions depend on tenant permissions and task state.',
 tenantYamlInvalid:'Select a reference-only YAML file up to 512 KiB.',
 tenantYamlHelp:'You can also select reference-only YAML up to 512 KiB. Use connections from this tenant and omit credentials.',
 tenantImportHelp:'Select a task JSON file up to 64 KiB. Use only connection id and revision from this tenant for source and target. Do not include credentials. Review before importing.',
 tenantImportInvalid:'Select a valid task JSON file up to 64 KiB.',tenantImportConfirm:'Confirm import',
 tenantDiscard:'Switch tenants and discard SQL drafts and unsaved changes?',TENANT_LOCAL_REQUIRED:'Tenant operations are unavailable here. Ask the platform administrator to check shared accounts and node assignments.',tenantUnavailable:'This tenant is unavailable for this sign-in. Select another tenant.'});
let tenantPage=null;
function resetTenant(keepSettings=false){
 if(tenantPage){
  clearTaskFilters();
  $('task-cluster-catalog-slot').before($('task-filter'));
  $('task-list').before($('task-list-columns'));
  $('task-counts').classList.remove('hidden');
  $('task-list-page').prepend($('task-counts'));
  $('task-filter').elements.q.setAttribute('aria-controls','task-list');
 }
 if(tenantPage){stopRealtime();closeTaskDialogs();$('create-dialog').close();clearDraft();window.RivomeshWorkspaceMetrics?.close();}
 if(tenantPage){window.RivomeshAudit?.close();window.RivomeshWorkspaceWrites?.reset();window.RivomeshSqlWorkspace?.clear();window.RivomeshConnections?.clear();window.RivomeshManagedFiles?.setVisible(false);}
 tenantPage?.controller.abort();tenantPage=null;
 if(!keepSettings)window.RivomeshAccounts?.closeTenantSettings();
 $('tenant-detail').replaceChildren();$('tenant-detail-page').classList.add('hidden');
 $('tenant-tasks').replaceChildren();$('tenant-select').replaceChildren();$('tenant-select').removeAttribute('title');
 closeTenantMenu();
 $('tenant-menu').replaceChildren();$('tenant-current').textContent='';$('tenant-trigger').removeAttribute('title');
 $('tenant-switcher').hidden=true;
 $('tenant-switcher').classList.add('hidden');
 flowObservation=null;
 $('tenant-heading').textContent=$('tenant-feedback').textContent='';
}
function tenantPath(id){return publicPath(id?'/t/'+id+'/tasks':'/');}
function selectedTenant(){
 const path=location.pathname.slice(browserBasePath.length);
 return /^\/t\/([a-z0-9][a-z0-9_-]{0,63})\/tasks$/.exec(path)?.[1]??'';
}
function tenantDisplayName(id,name){
 return lang==='zh'&&id==='default'&&name==='Default'?'默认租户':name;
}
function closeTenantMenu(){
 $('tenant-menu').hidden=true;
 $('tenant-trigger').setAttribute('aria-expanded','false');
}
function toggleTenantMenu(){
 const trigger=$('tenant-trigger'),menu=$('tenant-menu'),select=$('tenant-select');
 if(!menu.hidden)return closeTenantMenu();
 menu.replaceChildren();
 for(const option of select.options){
  if(!option.value&&!session.platformOnly&&!session.canReturnToPlatform)continue;
  const item=text('button',option.textContent,'quiet');
  item.type='button';
  if(option.selected)item.setAttribute('aria-current','true');
  item.onclick=()=>{
   closeTenantMenu();trigger.focus();
   if(select.value!==option.value)switchTenant(option.value);
  };
  menu.append(item);
 }
 trigger.setAttribute('aria-expanded','true');menu.hidden=false;
 const current=menu.querySelector('[aria-current]')||menu.firstChild;
 current?.focus({preventScroll:true});
 if(current)menu.scrollTop=Math.max(0,current.offsetTop-(menu.clientHeight-current.offsetHeight)/2);
}
$('tenant-trigger').onclick=toggleTenantMenu;
$('tenant-switcher').onkeydown=event=>{
 const menu=$('tenant-menu');
 if(event.key==='Escape'){closeTenantMenu();$('tenant-trigger').focus();return;}
 if(!['ArrowUp','ArrowDown'].includes(event.key))return;
 event.preventDefault();
 if(menu.hidden)return toggleTenantMenu();
 const item=document.activeElement;
 if(!menu.contains(item)){menu.firstChild?.focus();return;}
 (event.key==='ArrowDown'?item.nextElementSibling||menu.firstChild:item.previousElementSibling||menu.lastChild)?.focus();
};
document.addEventListener('pointerdown',event=>{if(!$('tenant-switcher').contains(event.target))closeTenantMenu();});
$('tenant-switcher').onfocusout=event=>{if(event.relatedTarget&&!$('tenant-switcher').contains(event.relatedTarget))closeTenantMenu();};
function renderTenantPicker(choices,page){
 choices=choices.map(row=>({...row,label:tenantDisplayName(row.id,row.name)}));
 const picker=$('tenant-select'),platform=session.platformOnly||session.canReturnToPlatform;
 const current=choices.find(row=>row.id===page?.id);
 const names=new Map();
 for(const row of choices){
  const key=row.label.toLowerCase();
  names.set(key,(names.get(key)??0)+1);
 }
 picker.replaceChildren(...choices.map(row=>{
  const key=row.label.toLowerCase();
  const short=names.get(key)===1&&row.name.toLowerCase()===row.id.toLowerCase();
  const label=short?row.label:row.label+' · '+row.id;
  return new Option(label,row.id);
 }));
 picker.title=current?current.label+' · '+current.id:t('tenantChoose');
 if(platform)picker.prepend(new Option(t('platformContext'),''));
 else if(!current)picker.prepend(new Option(t('tenantChoose'),''));
 picker.value=current?.id??'';
 picker.disabled=picker.options.length<=1;
 $('tenant-switcher').hidden=picker.disabled;
 $('tenant-switcher').classList.toggle('hidden',picker.disabled);
 $('tenant-current').textContent=picker.selectedOptions[0]?.textContent||'';
 $('tenant-trigger').title=current?picker.title:$('tenant-current').textContent;
 if(picker.disabled)closeTenantMenu();
 return current;
}
function tenantResourcesAvailable(choice){
 return !!choice&&(choice.localOperations!==false||choice.sharedResources===true);
}
function renderTenant(){
 const before=window.scrollY,detail=tenantPage?.detailId;
 renderTenantPage();
 if(activeView==='tenant'&&detail===tenantPage?.detailId&&window.scrollY!==before)
  window.scrollTo({left:window.scrollX,top:before,behavior:'instant'});
}
function renderTenantPage(){
 const page=tenantPage,current=renderTenantPicker(session.tenantChoices,page);
 for(const nav of document.querySelectorAll('.workspace-nav .nav'))nav.classList.add('hidden');
 if(current){
  $('tasks-nav').classList.toggle('hidden',current.taskMenuAvailable===false);
  $('tasks-nav').classList.toggle('active',activeView==='tenant');
  if(activeView==='tenant')$('tasks-nav').setAttribute('aria-current','page');
  if(session.connectionStatusAvailable&&tenantResourcesAvailable(current)&&current.connectionMenuAvailable!==false)$('connections-nav').classList.remove('hidden');
  if(current.auditAvailable){$('audit-nav').classList.remove('hidden');window.RivomeshAudit?.render();}
  if(current.fileRoles?.length)$('managed-files-nav').classList.remove('hidden');
  const manages=!!managedTenantPath();
  if(manages)for(const id of ['adapters-nav','operations-nav']){
   $(id).classList.remove('hidden');$(id).disabled=false;
  }
  if(current.queryAvailable||current.workspaceWritesAvailable||tenantResourcesAvailable(current)&&current.tenantAdministrator){
   const nav=$('query-workspace-nav');
   nav.textContent=t('query-workspace');
   nav.classList.remove('hidden');
   nav.disabled=false;
   window.RivomeshSqlWorkspace?.render();
  }
 }
 window.RivomeshConnections?.render();
 window.RivomeshManagedFiles?.render();
 window.RivomeshAccounts?.render();
 document.body.classList.remove('session-pending');
 $('session-info').textContent=session.displayName??session.id;
 $('session-info').title='';
 syncRealtime();
 $('tenant-heading').textContent=current?.label??t('tenantLabel');
 $('tenant-feedback').textContent=page?.error||t(page?.status??'pending');
 $('tenant-refresh').hidden=!tenantResourcesAvailable(current);
 $('tenant-refresh').disabled=page?.status==='pending';
 for(const id of ['tenant-import','tenant-new']){
  $(id).classList.toggle('hidden',!page?.canImport);
  $(id).disabled=!page?.canImport||page.status==='pending';
 }
 const list=$('tenant-tasks');
 const existing=new Map([...list.children].map(row=>[row.dataset.taskId,row]));
 const filter=$('task-filter'),columns=$('task-list-columns'),counts=$('task-counts');
 if(filter.parentElement!==list.parentElement){
  $('tenant-view').prepend(counts);
  $('tenant-feedback').before(filter);
  list.before(columns);
  filter.elements.q.setAttribute('aria-controls',list.id);
 }
 const selectedRow=page?.rows?.find(task=>task.id===page.detailId);
 if(page&&!selectedRow)page.detailId=null;
 $('tenant-detail-page').classList.toggle('hidden',!selectedRow);
 list.closest('.task-panel').classList.toggle('hidden',!!selectedRow);
 if(selectedRow)renderTenantDetail(page,selectedRow);
 else $('tenant-detail').replaceChildren();
 const available=tenantResourcesAvailable(current)&&!selectedRow;
 filter.classList.toggle('hidden',!available);
 counts.classList.toggle('hidden',!available);
 $('task-filter-owner').classList.add('hidden');
 const {q,archive,desired}=taskFilters;
 const rows=(page?.rows??[]).filter(task=>
  (archive==='ALL'||(task.desired==='ARCHIVED')===(archive==='ARCHIVED'))&&
  (!desired||task.desired===desired)&&(!q||task.id.toLowerCase().includes(q.toLowerCase())));
 columns.classList.toggle('hidden',!rows.length);
 renderTaskCounts(rows);
 if(!rows.length&&page?.rows?.length&&!page.error)$('tenant-feedback').textContent=t('noTaskMatch');
 rows.forEach((task,index)=>{
  const row=existing.get(task.id)||text('li');
  row.dataset.taskId=task.id;
  const busy=tenantTaskBusy(page,task);
  if(row.renderedTask===task&&row.renderedLang===lang&&row.renderedBusy===busy){
   if(list.children[index]!==row)list.insertBefore(row,list.children[index]||null);
   existing.delete(task.id);
   return;
  }
  row.renderedTask=task;row.renderedLang=lang;row.renderedBusy=busy;
  if(!row.firstChild){
   const card=text('button','','task-card');
   card.type='button';
   row.append(card);
  }
  row.firstChild.onclick=()=>openTenantDetail(page,task.id);
  row.firstChild.title=t('taskDetailTitle');
  renderTaskCard(row.firstChild,task,true);
  const expanded=row.querySelector('details')?.open??true;
  while(row.lastChild!==row.firstChild)row.lastChild.remove();
  renderTenantControls(page,task,row,expanded);
  if(list.children[index]!==row)list.insertBefore(row,list.children[index]||null);
  existing.delete(task.id);
 });
 for(const row of existing.values())row.remove();
}
function tenantTaskRow(task,old){
 const next={status:{},...task};
 const prior=old?.checkControls??old?.actions;
 if(next.lastCheck?.status==='PENDING'&&!next.actions?.length&&prior?.includes('CHECK'))
  next.checkControls=prior;
 return next;
}
async function openTenantDetail(page,id){
 if(page!==tenantPage)return;
 page.detailId=id;
 page.detailScroll=window.scrollY;
 page.detailError='';
 renderTenant();
 $('tenant-list-back').focus();
 window.scrollTo(0,0);
 const rows=page.rows;
 try{
  const result=await resourceApi('/tasks/'+encodeURIComponent(id));
  if(page!==tenantPage||page.detailId!==id||rows!==page.rows)return;
  const task=result.tasks?.[0];
  if(result.tenantId!==page.id||result.revision!==page.revision||task?.id!==id)throw new Error(t('SESSION_CHANGED'));
  page.rows=rows.map(row=>row.id===id?tenantTaskRow(task,row):row);
 }catch(error){
  if(page!==tenantPage||page.detailId!==id||rows!==page.rows)return;
  if(error.status===403||error.status===409){
   page.rows=[];page.detailId=null;page.error=error.message;
  }else page.detailError=error.message;
 }
 renderTenant();
}
function closeTenantDetail(){
 const page=tenantPage;
 if(!page?.detailId)return;
 const id=page.detailId;
 page.detailId=null;
 renderTenant();
 const row=[...$('tenant-tasks').children].find(item=>item.dataset.taskId===id);
 row?.firstChild.focus();
 window.scrollTo(0,page.detailScroll||0);
}
$('tenant-list-back').onclick=closeTenantDetail;
function appendSourceProgress(root,body,task,page=null){
 if(page ? activeView!=='tenant'||!tenantAdministrator()||!task.canDiagnose||!task.status?.captureProfile
         : activeView!=='tasks'||!taskDetailOpen||session?.tenantChoices||!can('ACCOUNT_ADMIN'))return;
 const create=sourceRecoveryViews[task.sourceType]?.detailProgress;
 if(!create)return;
 const key=JSON.stringify([sessionGeneration,page?.id,page?.revision,task.id,task.revision,task.workerState,lang,
  task.status?.captureProfile,task.status?.sourcePosition?.payload?.profile]);
 const previous=root.querySelector('.task-source-progress');
 const panel=previous?.progressKey===key?previous:create(task,{text,t,api:page?resourceApi:api});
 if(!panel)return;
 panel.progressKey=key;
 body.append(panel);
 if(!document.hidden)panel.refreshIfDue();
}
function renderTenantDetail(page,task){
 const root=$('tenant-detail'),body=text('div','','detail-body tenant-task-detail');
 const title=text('div','','detail-title'),heading=text('div'),products=text('div','','task-products task-detail-products');
 renderTaskProducts(products,task);
 heading.append(products,text('h3',task.id));
 const indicator=text('span','','task-status-badge'),key=taskStatusKey(task);
 renderTaskBadge(indicator,key);
 title.append(heading,indicator);
 const progress=taskProgressElement('task-detail-progress');
 renderTaskProgress(progress,task,key);
 body.append(title,progress);
 appendSourceProgress(root,body,task,page);
 if(page.error||page.detailError)body.append(text('p',page.error||page.detailError,'error'));
 const sections=root.dataset.renderedTask===task.id
  ?new Map(taskDetailSections(root).map(({section,key})=>[key,section.open])):new Map();
 root.dataset.renderedTask=task.id;
 const expanded=sections.size?root.querySelector('details').open:true;
 const recovering=['AUTO_REPLAY','REPLAY_WAIT','RESUME_PENDING'].includes(key);
 if(task.archivedAt)body.append(text('p',t('archivedAt')+' · '+new Date(task.archivedAt).toLocaleString(),'subtle'));
 if(task.schemaReplay?.stages?.length)body.append(text('p',replayTimings(task.schemaReplay),'subtle'));
 if(recovering)body.append(text('div',t(key==='RESUME_PENDING'?'replayQueue':'replayBusy'),'callout'));
 const startup=task.desired!=='ARCHIVED'&&workerStartupNotice(task);
 if(startup)body.append(startupNoticeCard(startup));
 if(!recovering&&(task.status?.run_state==='ERROR'||task.workerState==='ERROR'||task.workerErrorStage)){
  if(!renderPipelineFault(body,task)){
   const card=text('section','','callout warning pipeline-failure');
   card.append(text('strong',task.status?.error_code||task.status?.worker_error_code||t('ERROR')));
   if(task.canDiagnose)card.append(workerDiagnosticsButton(task));
   body.append(card);
  }
 }
 renderTenantControls(page,task,body,expanded);
 const facts=text('dl');
 const fact=(label,value)=>{
  if(value==null)return;
  const pair=text('div');
  pair.append(text('dt',label),text('dd',String(value)));facts.append(pair);
 };
 renderTaskObservations(body,task);
 fact(t('tenantRevision'),task.revision);

 const pins=task.connectionBindings;
 if(pins){
  fact(t('tenantSource'),pins.source?.id);
  for(const [id,pin] of Object.entries(pins.targets??{}))fact(t('tenantTarget')+' · '+id,pin.id);
  fact(t('journal'),pins.journal?.id);
 }
 body.append(facts);
 const position=text('details');
 position.append(text('summary',t('position')),text('pre',JSON.stringify(task.status,null,2)));
 body.append(position);
 if(task.operations?.length){
  body.append(text('h2',t('history')));
  renderTaskHistory(body,task,tenantTaskBusy(page,task));
 }
 const restoreFocus=window.RivomeshValidation?.rememberFocus?.(root,task.id);
 if(tenantAdministrator()&&task.connectionBindings&&task.desired!=='ARCHIVED'){
  const detail={...task,operations:task.operations??[]};
  window.RivomeshValidation?.render(body,detail,tenantTaskBusy(page,task)||detail.operations.some(op=>op.status==='PENDING'));
  window.RivomeshRecovery?.render(body,detail);
 }
 for(const {section,key} of taskDetailSections(body)){
  if(sections.has(key))section.open=sections.get(key);
 }
 root.replaceChildren(body);restoreFocus?.();
 window.RivomeshEditor?.refreshState();
}
Object.assign(messages.zh,{checkBusy:'正在检查连接与对象…',checkOk:'连接与对象检查通过',checkFailed:'连接与对象检查失败'});
Object.assign(messages.en,{checkBusy:'Checking connections and objects…',checkOk:'Connection and object check passed',checkFailed:'Connection and object check failed'});
function renderTenantControls(page,task,row,expanded){
  const check=task.lastCheck,checking=page.sending?.get(task.id)==='CHECK'||check?.status==='PENDING';
  const controls=text('div','','tenant-task-controls'),stats=task.status;
  if(stats?.subscriptions?.length){
   const progress=text('details');
   progress.open=expanded;
   progress.append(text('summary',t('tenantProgress')));
   for(const sub of stats.subscriptions){
    const line=text('div',[sub.id,sub.state&&t(sub.state),sub.syncMode&&t('mode_'+sub.syncMode),sub.acknowledged].filter(v=>v!=null).join(' · ')+' ');
    if(sub.errorCode)line.append(text('span',explain(sub.errorCode)+' · '+sub.errorCode,'warning'));
    const history=task.canDiagnose&&taskMetricsButton(task,sub.id);
    if(history)line.append(history);
    if(tenantAdministrator()&&task.desired!=='ARCHIVED'&&sub.state==='PAUSED'&&Number.isSafeInteger(sub.errorGeneration)){
     const resume=text('button',t('resume_target'),'quiet');
     resume.type='button';resume.dataset.resumeTarget=sub.id;
     resume.disabled=tenantTaskBusy(page,task)||task.operations?.some(op=>op.status==='PENDING');
     resume.onclick=()=>runTenantAction(page,task,'RESUME_TARGET',t('resume_target')+' · '+sub.id,sub);
     if(task.connectionBindings)renderFailureActions(line,task,sub,resume.disabled);
     line.append(resume);
    }
    progress.append(line);
   }
   row.append(progress);
  }
  if(task.canDiagnose){
   const metrics=taskMetricsButton(task);
   if(metrics)controls.append(metrics);
   controls.append(workerDiagnosticsButton(task));
  }
  if(row.classList.contains('tenant-task-detail')&&tenantAdministrator()&&task.revision&&task.connectionBindings){
   const add=(key,action)=>{
    const button=text('button',t(key),'quiet');
    button.type='button';button.onclick=action;controls.append(button);
    return button;
   };
   appendCaptureExclusions(row,task);
   add('structureBrowser',()=>openDatabaseStructure(task)).dataset.databaseStructure='';
   add('configuration',()=>window.RivomeshEditor.open(task)).dataset.tenantConfiguration='';
   if(task.desired!=='ARCHIVED'&&task.formatVersion===1)appendTopologyActions(controls,task);
   const download=add('configurationExport',()=>window.RivomeshEditor.downloadSaved(task,download));
   const stage=task.status?.error_stage||task.status?.worker_error_stage||task.workerErrorStage||'';
   if(task.status?.run_state==='ERROR'&&task.desired!=='ARCHIVED'&&/^(SOURCE_|DDL$|NORMALIZE$)/.test(stage)){
    const review=add('reviewSource',()=>openCaptureRecovery(task));
    review.disabled=tenantTaskBusy(page,task)||task.workerSlotOccupied||['ACTIVE','WAITING'].includes(task.schemaReplay?.state)||task.operations?.some(op=>op.status==='PENDING');
    if(review.disabled)review.title=t('replayBusy');
    const fault=row.querySelector('.pipeline-failure');
    if(fault)fault.insertBefore(review,fault.querySelector('[data-worker-diagnostics]'));
   }
  }
  if(task.canTune&&task.tuning){
   const tune=text('button',t('taskRuntimeTuning'),'quiet');
   tune.dataset.taskTuning='';tune.disabled=tenantTaskBusy(page,task);
   tune.onclick=()=>openTaskTuning(task,page);controls.append(tune);
  }
  const pendingAction=page.sending?.get(task.id)||page.waiting?.get(task.id)?.action;
  for(const [action,label] of Object.entries({CHECK:'check',START:'start',STOP:'taskStopIntent',PAUSE:'localPause',RESUME:'resume',
    ARCHIVE_TASK:'archive_task',RESTORE_ARCHIVED_TASK:'restore_archived_task'})){
   if(action!==pendingAction&&!(task.checkControls??task.actions)?.includes(action))continue;
   if(action==='RESUME'&&['AUTO_REPLAY','REPLAY_WAIT','RESUME_PENDING'].includes(taskStatusKey(task)))continue;
   const button=text('button',t(label),'quiet');
   button.type='button';button.dataset.tenantAction=action;
   if(action!=='CHECK')button.setAttribute('aria-haspopup','dialog');
   button.disabled=checking||tenantTaskBusy(page,task);
   if(action===pendingAction||action==='CHECK'&&checking){
    button.setAttribute('aria-busy','true');
    button.textContent+='…';
   }
   button.onclick=()=>runTenantAction(page,task,action,t(label));
   controls.append(button);
  }
  if(controls.childElementCount)row.append(controls);
  if(checking||check){
   const failed=!checking&&check.status!=='SUCCEEDED';
   const result=text('div',t(checking?'checkBusy':failed?'checkFailed':'checkOk'),'tenant-check-result subtle');
   result.setAttribute('role','status');
   if(failed&&check.code)result.append(' · '+explain(check.code));
   if(!checking&&check.finishedAt)result.append(' · '+new Date(check.finishedAt).toLocaleString());
   row.append(result);
  }
}
$('tenant-new').onclick=async()=>{
 const page=tenantPage;
 if(!page?.canImport)return;
 if(!tenantAdministrator())return openDelegatedTask();
 try{
  if(!capabilities.length&&managedTenantPath()){
   const rows=await resourceApi('/capabilities');
   if(page!==tenantPage)return;
   capabilities=reviewedCatalog(rows);loadNativeSnapshotText();translateOperationsManuals();
  }
  openCreate();
 }catch(error){if(page===tenantPage)notify(error.message);}
};
$('tenant-import').onclick=()=>{
 const page=tenantPage;
 if(!page?.canImport||page.status==='pending')return;
 const dialog=text('dialog'),title=text('h2',t('importTask')+' · '+page.id),close=text('button',t('diagnosticsClose'),'quiet');
 const file=text('input'),feedback=text('p'),preview=text('pre'),save=text('button',t('tenantImportConfirm'),'primary');
 const mapping=text('section'),footer=text('div');footer.append(save);save.disabled=true;
 file.type='file';file.accept=tenantAdministrator()?'.json,.yaml,.yml':'.json';file.setAttribute('aria-label',t('importTask'));
 feedback.setAttribute('role','status');preview.hidden=true;dialog.setAttribute('aria-label',title.textContent);
 const dismiss=()=>dialog.close(),signal=page.controller.signal;
 close.onclick=dismiss;signal.addEventListener('abort',dismiss,{once:true});
 dialog.addEventListener('close',()=>{signal.removeEventListener('abort',dismiss);dialog.remove();},{once:true});
 const current=()=>dialog.open&&page===tenantPage&&page.canImport;
 const post=(path,body,id)=>resourceApi(path,{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':id},body});
 let body,request,sequence=0;
 file.onchange=async()=>{
  const turn=++sequence,input=file.files[0];
  save.disabled=true;preview.hidden=true;feedback.textContent='';mapping.replaceChildren();
  if(!input)return;
  feedback.textContent=t('pending');
  try{
   const yaml=tenantAdministrator()&&/\.ya?ml$/i.test(input.name);
   if(input.size>(yaml?524288:65536))throw new Error(t(yaml?'tenantYamlInvalid':'tenantImportInvalid'));
   const source=await input.text();
   const task=yaml?{yaml:source}:JSON.parse(source);
   if(!current()||sequence!==turn)return;
   // Never forward an exported full configuration or inline credentials for a reference-only import.
   const fields=['id','source','target','sourceScope','targetScope','table','tables','syncMode','sourcePublication','additionalTargets'];
   const invalidPin=ref=>!ref||typeof ref.id!=='string'||typeof ref.revision!=='string'||Object.keys(ref).length!==2;
   if(!yaml&&(!task||Object.keys(task).some(key=>!fields.includes(key))
      ||invalidPin(task.source)||invalidPin(task.target)
      ||'additionalTargets' in task&&(!Array.isArray(task.additionalTargets)||task.additionalTargets.some(
       item=>!item||invalidPin(item.target)||typeof item.targetScope!=='string'||Object.keys(item).length!==2))))
    throw new Error(t('tenantImportInvalid'));
   const data=JSON.stringify(task);
   const result=await post('/tasks/import/preview',data,requestId());
   if(!current()||sequence!==turn)return;
   if(!result.taskId||(!yaml&&result.taskId!==task.id))throw new Error(t('SESSION_CHANGED'));
   feedback.textContent=result.taskId+' · '+(message(result.desired)||result.desired);
   preview.textContent=yaml?source:JSON.stringify(task,null,2);preview.hidden=false;
   if(tenantAdministrator()){
    mapping.append(text('p',t('pending')));
    try{
     const review=await post('/tasks/import/preview-mapping',data,requestId());
     if(!current()||sequence!==turn)return;
     renderMappingPreview(mapping,review);
     if(blocksImport(review))return;
    }catch(error){
     if(!current()||sequence!==turn)return;
     mapping.replaceChildren(text('p',error.message,'error'));
    }
   }
   body=data;request=requestId();save.disabled=false;
  }catch(error){
   if(current()&&sequence===turn)feedback.textContent=error instanceof SyntaxError?t('tenantImportInvalid'):error.message;
  }
 };
 save.onclick=async()=>{
  if(save.disabled||!current())return;
  save.disabled=true;file.disabled=true;feedback.textContent=t('pending');
  try{
   await post('/tasks',body,request);
   if(page!==tenantPage)return;
   dismiss();await refresh();
   if(page===tenantPage)await loadTenantTasks(page);
  }catch(error){
   if(current()){feedback.textContent=error.message;file.disabled=false;save.disabled=error.status===403||error.status===409;}
  }
 };
 layoutDialog(dialog,title,close,[text('p',t('tenantImportHelp')+(tenantAdministrator()?' '+t('tenantYamlHelp'):''),'subtle'),file,feedback,mapping,preview],footer);
 document.body.append(dialog);showManagedDialog(dialog);
};
Object.assign(messages.zh,{
 taskConnectionChanged:'任务绑定的连接版本已变更。请在任务详情的“连接修订”中核对并更新绑定后重试。',
 taskCancel:'取消',taskRequestSent:'操作已提交，正在等待任务状态更新。',taskStateChanged:'任务状态已变化，请核对后重新操作。',
 taskAwaiting:'尚未确认执行结果，请查看诊断记录。',taskActionFailed:'操作失败，请查看诊断记录。',
 taskHint_PAUSE:'暂停整个任务的采集和写入，保留同步断点。恢复后从断点继续。',
 taskHint_STOP:'停止运行并保留任务配置。需要时可重新启动。',
 taskHint_START:'启动任务后，将按当前配置向目标端同步数据。',
 taskHint_RESUME:'从当前断点继续运行，待处理的数据将写入目标端。',
 taskHint_RESUME_TARGET:'仅恢复所选订阅，其他订阅不受影响。',
 taskHint_ARCHIVE_TASK:'归档后，任务将移至已归档列表。',
 taskHint_RESTORE_ARCHIVED_TASK:'恢复后，任务将重新出现在未归档列表。'
});
Object.assign(messages.en,{
 taskCancel:'Cancel',taskRequestSent:'Request accepted. Waiting for the task status to update.',
 taskConnectionChanged:'A pinned connection changed. Review and update the connection revisions in task details before retrying.',
 taskStateChanged:'Task state changed. Review the current state before retrying.',
 taskAwaiting:'Result not confirmed. Check task diagnostics.',taskActionFailed:'Action failed. Check task diagnostics.',
 taskHint_PAUSE:'Pause capture and delivery for the entire task. Resume from the saved checkpoint later.',
 taskHint_STOP:'Stop execution and keep the configuration for a later start.',
 taskHint_START:'Start syncing data to the destinations using the current configuration.',
 taskHint_RESUME:'Continue from the checkpoint and deliver pending data.',
 taskHint_RESUME_TARGET:'Resume only this subscription. Other subscriptions are unaffected.',
 taskHint_ARCHIVE_TASK:'Move this task to the archived list.',
 taskHint_RESTORE_ARCHIVED_TASK:'Return this task to the unarchived list.'
});
function confirmTaskAction(label,id,description){
 if($('task-confirm'))return Promise.resolve(false);
 return new Promise(resolve=>{
  const dialog=text('dialog','','task-confirm'),heading=text('h2',label),close=text('button','×','quiet');
  const cancel=text('button',t('taskCancel'),'quiet'),apply=text('button',label,'primary'),footer=text('div');
  const hint=text('p',description,'subtle'),content=id?[text('strong',id),hint]:[hint];
  dialog.id='task-confirm';heading.id='task-confirm-title';hint.id='task-confirm-hint';
  dialog.setAttribute('aria-labelledby',heading.id);dialog.setAttribute('aria-describedby',hint.id);
  close.setAttribute('aria-label',t('close'));cancel.type=apply.type='button';cancel.autofocus=true;
  cancel.id='task-confirm-cancel';apply.id='task-confirm-apply';
  footer.append(cancel,apply);layoutDialog(dialog,heading,close,content,footer);
  const generation=sessionGeneration,context=tenantPage,opener=document.activeElement;
  function finish(accepted){
   if(!dialog.isConnected)return;
   const current=generation===sessionGeneration&&context===tenantPage;
   dialog.close();dialog.remove();
   if(current&&opener?.isConnected)opener.focus({preventScroll:true});
   resolve(accepted&&current);
  }
  dialog.oncancel=event=>{event.preventDefault();finish(false);};
  dialog.onclose=()=>finish(false);
  cancel.onclick=close.onclick=()=>finish(false);
  apply.onclick=()=>finish(true);
  document.body.append(dialog);dialog.showModal();
 });
}
function taskFeedback(id,message,failed=false){
 const banner=$('task-feedback')||text('div','','task-feedback');
 banner.id='task-feedback';banner.setAttribute('role',failed?'alert':'status');
 banner.classList.toggle('error',failed);
 banner.textContent=id+' · '+message;
 if(!banner.isConnected)document.body.append(banner);
 clearTimeout(banner.timer);banner.timer=setTimeout(()=>banner.remove(),failed?9000:4500);
}
function tenantTaskBusy(page,task){
 return page.status==='pending'||page.sending?.has(task.id)||page.waiting?.has(task.id)||false;
}
async function refreshTaskReceipts(page){
 const checks=[];
 for(const [id,request] of page.waiting||[]){
  if(!['QUEUED','ACCEPTED'].includes(request.receipt?.phase)||request.reading)continue;
  const key=request.receipt.requestId;
  if(!key)continue;
  request.reading=true;
  checks.push(resourceApi('/tasks/'+encodeURIComponent(id)+'/control-commands/'+encodeURIComponent(key))
   .then(result=>{
    if(result.requestId===key&&result.taskId===id&&result.action===request.action)request.receipt=result;
   })
   // A missed observation must not resubmit the command. Retry on the next refresh.
   .catch(()=>{}).finally(()=>{request.reading=false;}));
 }
 await Promise.all(checks);
}
function reconcileTaskActions(page,rows){
 for(const [id,request] of page.waiting||[]){
  const task=rows.find(row=>row.id===id);
  const op=task?.operations?.at(-1),receipt=request.receipt;
  const rejected=['FAILED','REJECTED'].includes(receipt?.phase);
  const failed=rejected||op?.action===request.action&&op.status==='FAILED'&&task.revision!==request.revision;
  const pending=['QUEUED','ACCEPTED'].includes(receipt?.phase)||task?.operations?.some(item=>item.status==='PENDING');
  const run=task?.status?.run_state;
  const done=!pending&&task?.desired===request.desired&&(
   request.desired==='PAUSED'?run==='PAUSED'||task.workerState==='PAUSED':
   request.desired==='STOPPED'?task.workerState==='STOPPED':
   task.workerState==='RUNNING'&&!['ERROR','PAUSED'].includes(run));
  if(task&&!failed&&!done&&Date.now()<request.deadline)continue;
  page.waiting.delete(id);
  if(!task)continue;
  if(failed)taskFeedback(id,rejected&&receipt.code?taskActionError(receipt.code):t('taskActionFailed'),true);
  else if(!done)taskFeedback(id,t('taskAwaiting'),true);
  else taskFeedback(id,t(task.desired));
 }
}
function taskActionError(code,message){
 return code==='CONNECTION_REVISION_CHANGED'?t('taskConnectionChanged'):message||explain(code);
}
async function runTenantAction(page,task,action,label,sub){
 if(page!==tenantPage||tenantTaskBusy(page,task)||!page.rows.includes(task)||task.revision==null)return;
 if(action!=='CHECK'){
  if(!await confirmTaskAction(label,task.id,t('taskHint_'+action))||page!==tenantPage)return;
  const current=page.rows.find(row=>row.id===task.id);
  const allowed=sub?current?.status?.subscriptions?.some(s=>s.id===sub.id&&s.state==='PAUSED'&&s.errorGeneration===sub.errorGeneration)
   :current?.actions?.includes(action);
  if(!allowed||current.revision!==task.revision||current.desired!==task.desired||tenantTaskBusy(page,current)
   ||current.operations?.some(op=>op.status==='PENDING')||action==='RESUME'&&current.errorCount!==task.errorCount){
   taskFeedback(task.id,t('taskStateChanged'),true);return;
  }
 }
 (page.sending??=new Map()).set(task.id,action);
 page.loading=null;
 page.error='';renderTenant();
 try{
  const body={action,expectedRevision:task.revision};
  if(action==='RESUME')body.errorCount=task.errorCount;
  if(sub){body.subscriptionId=sub.id;body.errorCount=sub.errorGeneration;}
  const receipt=await resourceApi('/tasks/'+encodeURIComponent(task.id)+'/actions',{method:'POST',
   headers:{'Content-Type':'application/json','X-Request-ID':requestId()},body:JSON.stringify(body)});
  if(page!==tenantPage)return;
  const desired=({PAUSE:'PAUSED',STOP:'STOPPED',START:'RUNNING',RESUME:'RUNNING'})[action];
  if(desired){
   (page.waiting??=new Map()).set(task.id,{desired,action,receipt,revision:task.revision,deadline:Date.now()+30000});
  }
  if(action!=='CHECK')taskFeedback(task.id,t(desired?'taskRequestSent':'accepted'));
 }catch(error){
  if(page!==tenantPage)return;
  taskFeedback(task.id,taskActionError(error.code,error.message),true);
  if(error.status===403){page.rows=[];page.detailId=null;}
 }finally{
  page.sending.delete(task.id);
  if(page===tenantPage){
   renderTenant();
   await loadTenantTasks(page);
  }
 }
}
async function openTenant(force=false){
 const choices=session.tenantChoices,route=selectedTenant();
 const current=route?choices.find(row=>row.id===route):choices.length===1?choices[0]:null;
 if(!route&&current)history.replaceState(null,'',tenantPath(current.id));
 const savingSettings=activeView==='tenant-settings'&&current&&current.id===tenantPage?.id
  &&session.managedTenants?.some(row=>row.id===current.id)&&window.RivomeshAccounts?.savingTenant(current.id);
 if(!savingSettings&&activeView!=='tenant'&&(!['connections','managed-files','query-workspace','audit','adapters','operations','tenant-settings','access-welcome'].includes(activeView)||!current||current.id!==tenantPage?.id
     ||current.revision!==tenantPage.revision))view('tenant');
 const directory=JSON.stringify(choices);
 if(!force&&tenantPage?.route===selectedTenant()&&tenantPage.directory===directory){syncRealtime();return;}
 if(current&&tenantPage?.id===current.id&&tenantPage.revision===current.revision&&tenantResourcesAvailable(current)){
  tenantPage.directory=directory;
  if(force)return loadTenantTasks(tenantPage);
  renderTenant();return;
 }
 if(tenantPage?.id!==current?.id||tenantPage?.revision!==current?.revision)resetTenant(!!savingSettings);
 tenantPage?.controller.abort();
 const page=tenantPage={directory,id:current?.id,revision:current?.revision,route:selectedTenant(),controller:new AbortController(),
  taskMenuAvailable:current?.taskMenuAvailable,connectionMenuAvailable:current?.connectionMenuAvailable,
  status:current?'pending':!choices.length?'tenantWaiting':route?'tenantUnavailable':'tenantPick'};
 renderTenant();
 if(current&&!tenantResourcesAvailable(current)){
  page.status='TENANT_LOCAL_REQUIRED';renderTenant();
 }else if(current?.taskMenuAvailable===false){
  if(canOpenWorkspace())view('query-workspace');
  else if(current.connectionMenuAvailable&&session.connectionStatusAvailable)view('connections');
  else if(current.fileRoles?.length)view('managed-files');
  else if(current.auditAvailable)window.RivomeshAudit?.open();
  else view('access-welcome');
 }else if(current)await loadTenantTasks(page);
}
async function loadTenantTasks(page){
 if(!page||page.taskMenuAvailable===false)return;
 const request=page.loading=Symbol();
 try{
  if(!page.revision)throw new Error(t('SESSION_CHANGED'));
  const [result]=await Promise.all([resourceApi('/tasks'),refreshTaskReceipts(page)]);
  if(page!==tenantPage||page.loading!==request)return;
  page.detailError='';
  if(result.tenantId!==page.id||result.revision!==page.revision||!Array.isArray(result.tasks))throw new Error(t('SESSION_CHANGED'));
  // A cluster heartbeat only carries a summary. Refresh the open detail from its owner.
  const detailId=page.detailId;
  const index=detailId?result.tasks.findIndex(row=>row.id===detailId&&row.ownerNodeId):-1;
  if(index>=0){
   const detail=await resourceApi('/tasks/'+encodeURIComponent(detailId));
   if(page!==tenantPage||page.loading!==request||page.detailId!==detailId)return;
   if(detail.tenantId!==page.id||detail.revision!==page.revision||detail.tasks?.[0]?.id!==detailId)
    throw new Error(t('SESSION_CHANGED'));
   result.tasks[index]=detail.tasks[0];
  }
  const previous=new Map((page.rows||[]).map(row=>[row.id,row]));
  const rows=result.tasks.map(task=>{
   const old=previous.get(task.id),next=tenantTaskRow(task,old);
   // The list uses observation availability, not the timestamp of each poll.
   if(old&&!!old.observedAt===!!next.observedAt&&JSON.stringify({...old,observedAt:next.observedAt})===JSON.stringify(next)){
    old.observedAt=next.observedAt;
    return old;
   }
   return next;
  });
  if(!page.waiting?.size&&!page.detailId&&page.status==='tenantTaskList'&&!page.error&&page.canImport===(result.canImport===true)
   &&page.rows?.length===rows.length&&rows.every((row,i)=>row===page.rows[i]))return;
  reconcileTaskActions(page,rows);
  page.error='';page.canImport=result.canImport===true;page.rows=rows;page.status=rows.length?'tenantTaskList':'tenantEmpty';
 }catch(error){
  if(page!==tenantPage||page.loading!==request)return;
  if(page.status==='tenantTaskList'&&page.rows?.length&&(error.status>=500||error.name==='TypeError')){
   $('tenant-feedback').textContent=error.message;
   page.error=error.message;
   return;
  }
  page.canImport=false;page.rows=[];page.status=error.code==='TENANT_LOCAL_REQUIRED'?error.code:'tenantUnavailable';
  if(error.status!==403&&error.status!==409)page.error=error.message;
 }finally{if(page.loading===request)page.loading=null;}
 renderTenant();
}
async function resourceApi(path,options={}){
 if(!session?.tenantChoices)return api(path,options);
 const page=tenantPage;
 if(!page?.id||!page.revision)throw new Error(t('tenantUnavailable'));
 const scoped=path.replace(/^\/connection-status(?=\?|$)/,'/connections');
 const signal=options.signal?AbortSignal.any([options.signal,page.controller.signal]):page.controller.signal;
 const result=await api('/tenants/'+page.id+scoped,{...options,signal,
  headers:{...options.headers,'X-Authorization-Revision':page.revision}});
 if(page!==tenantPage||path.startsWith('/connection-status')&&(result.tenantId!==page.id||result.revision!==page.revision))
  throw new Error(t('SESSION_CHANGED'));
 return result;
}
function switchTenant(id){
 if(!session?.tenantChoices&&!session?.platformOnly)return;
 const settings=$('tenant-settings-body').querySelector('form');
 const dirty=settings&&(settings.dataset.dirty||$('policy-name')?.value!==$('policy-name')?.defaultValue);
 if((document.querySelector('dialog[open]:not(#inbox-dialog)')||dirty||window.RivomeshSqlWorkspace?.hasDrafts?.()||$('sql-input')?.value)&&!window.confirm(t('tenantDiscard'))){
  $('tenant-select').value=tenantPage?.id??'';
  history.replaceState(null,'',tenantPath(tenantPage?.id));return;
 }
 if(session.platformOnly||session.canReturnToPlatform&&!id){
  stopRealtime();renderInbox();location.assign(tenantPath(id));return;
 }
 history.replaceState(null,'',tenantPath(id));void openTenant();
}
$('tenant-select').onchange=event=>switchTenant(event.target.value);
window.addEventListener('popstate',()=>switchTenant(selectedTenant()));
$('tenant-refresh').onclick=()=>{if(session?.tenantChoices)void openTenant(true);};
let pendingSessionVerification=null,accountMutations=0;
async function refresh(sessionVerified=false){
 let generation=sessionGeneration;
 if(!session||busy===generation||accountMutations)return;
 busy=generation;
 try{
  if(!sessionVerified){
   const verification=api('/session');
   pendingSessionVerification=verification;
   let recovered;
   try{recovered=await verification;}
   finally{if(pendingSessionVerification===verification)pendingSessionVerification=null;}
   const currentView=activeView;
   const sameLogin=session?.id===recovered.id&&session?.expiresAt===recovered.expiresAt;
   const workspaceChanged=sameLogin&&session.workspaceAccessVersion!==recovered.workspaceAccessVersion;
   const csrfChanged=session?.csrfToken&&session.csrfToken!==recovered.csrfToken;
   const draft=sameLogin&&currentView==='query-workspace'&&(csrfChanged||workspaceChanged)
    ?window.RivomeshSqlWorkspace?.currentDraft():null;
   if(csrfChanged){
    forgetSession();
    generation=sessionGeneration;
    busy=generation;
   }
   session=recovered;
   if(workspaceChanged){
    window.RivomeshSqlWorkspace?.clear();
    window.RivomeshWorkspaceWrites?.reset();
   }
   if(sameLogin&&currentView==='query-workspace'&&canOpenWorkspace()){
    window.RivomeshSqlWorkspace?.restoreDraft(draft);
    view(currentView);
   }
  }
  if(session.tenantChoices){await openTenant();return;}
  if(activeView==='tenant'){resetTenant();view('tasks');}
  if(activeView==='accounts'&&can('ACCOUNT_ADMIN')){render();return;}
  if(session.managedNavigation){
   if((can('TASK_READ')||session.delegatedTaskCreateAvailable)&&!taskLoading)await loadTaskPage();
   if(generation!==sessionGeneration)return;
   if(can('CONNECTORS_READ')&&!capabilities.length&&!session.platformOnly){
    const rows=await api('/capabilities');
    if(generation!==sessionGeneration)return;
    capabilities=reviewedCatalog(rows);loadNativeSnapshotText();
   }
   const views=[(can('TASK_READ')||session.delegatedTaskCreateAvailable)&&'tasks',canOpenWorkspace()&&'query-workspace',
    can('AUDIT_READ')&&'audit',can('CONNECTORS_READ')&&'adapters',can('NODE_READ')&&'nodes',session.connectionStatusAvailable&&'connections',session.managedFilesAvailable&&'managed-files',can('GUIDE_READ')&&'operations',can('ACCOUNT_MEMBERSHIP_MANAGE')&&'accounts',(can('SESSION_POLICY_MANAGE')||can('SESSION_REVOKE_ALL'))&&'system-settings'].filter(Boolean);
   if(activeView==='tenant-settings'&&session.managedTenants?.length)views.push('tenant-settings');
   if(!views.includes(activeView)){
    if(session.platformOnly&&views.includes('accounts')){
     const opening=window.RivomeshAccounts?.open();
     render();
     await opening;
     return;
    }
    else if(views[0]==='audit')await window.RivomeshAudit?.open();
    else if(views[0]==='nodes'){view('nodes');await loadNodes('');}
    else if(views[0]==='accounts')await window.RivomeshAccounts?.open();
    else if(views[0]==='operations')openOperationsGuide();
    else view(views[0]??'access-welcome');
   }
   if(can('GUIDE_READ'))translateOperationsManuals();
   render();renderAdapters();
   return;
  }
  if(auditOnly()){
   render();
   if(activeView!=='audit')await window.RivomeshAudit?.open();
   return;
  }
  if(window.location.hash==='#operations'){
   window.history.replaceState(null,'',window.location.pathname+window.location.search);
   openOperationsGuide('operations-tasks');
  }
  if(!taskLoading)await loadTaskPage();
  if(generation!==sessionGeneration)return;
  if(!capabilities.length){
   const advertised=await api('/capabilities');
   if(generation!==sessionGeneration)return;
   capabilities=reviewedCatalog(advertised);loadNativeSnapshotText();translateOperationsManuals();
  }
  if(taskPlacementEnabled()&&can('TASK_CREATE')&&!ownerLoaded)await loadOwners();
  if(generation!==sessionGeneration)return;
  const taskOnScreen=activeView==='tasks'?selected:null,scrollBefore=window.scrollY;
  render();renderAdapters();
  if(taskOnScreen!==null&&selected===taskOnScreen&&window.scrollY!==scrollBefore)
   window.scrollTo({left:window.scrollX,top:scrollBefore,behavior:'instant'});
  if(activeView==='nodes')await loadNodes();
 }catch(error){
  if(generation===sessionGeneration)notify(error.message);
 }finally{
  if(busy===generation)busy=null;
 }
}
let authQueue=Promise.resolve();
let restoringSession=false;
const sessionChannel=typeof BroadcastChannel==='function'?new BroadcastChannel('rivomesh-session'):null;
function queueAuth(work){const result=authQueue.then(work);authQueue=result.catch(()=>{});return result;}
Object.assign(messages.zh,{
 loginAccountId:'账号',loginNewPassword:'新密码',loginSetupCode:'一次性认领码',
 loginClaim:'创建初始管理员',loginClaimHelp:'输入部署时生成的认领码，并为管理员设置至少 15 个字符的密码。',
 loginClaimed:'管理员已创建，请登录。',loginWithPassword:'改用密码登录',loginWithToken:'改用访问令牌登录',
 RATIS_SETUP_ALREADY_CLAIMED:'初始管理员已经创建，请登录。',
 ACCOUNT_PASSWORD_INVALID:'密码需至少 15 个字符。',
 ACCOUNT_PASSWORD_RATE_LIMITED:'尝试过多，请稍后再试。',
 RATIS_SETUP_REQUEST_INVALID:'请填写完整的认领或登录信息。'
});
Object.assign(messages.en,{
 loginAccountId:'Account',loginNewPassword:'New password',loginSetupCode:'One-time setup code',
 loginClaim:'Create initial administrator',loginClaimHelp:'Enter the setup code generated at deployment and choose a password of at least 15 characters.',
 loginClaimed:'Administrator created. Sign in to continue.',loginWithPassword:'Sign in with a password',loginWithToken:'Sign in with an access token',
 RATIS_SETUP_ALREADY_CLAIMED:'The initial administrator has already been created. Sign in to continue.',
 ACCOUNT_PASSWORD_INVALID:'Use at least 15 characters for the password.',
 ACCOUNT_PASSWORD_RATE_LIMITED:'Too many attempts. Try again later.',
 RATIS_SETUP_REQUEST_INVALID:'Fill in all setup or sign-in fields.'
});
let accessSetup=null,accessSetupLoading=false,passwordLogin=true;
function renderAccessSetup(){
 const managed=accessSetup?.managed===true,claim=managed&&accessSetup.required===true;
 $('login-form').classList.toggle('hidden',claim||managed&&passwordLogin);
 $('login-password-form').classList.toggle('hidden',claim||!managed||!passwordLogin);
 $('login-claim-form').classList.toggle('hidden',!claim);
 $('login-method-toggle').classList.toggle('hidden',!managed||claim);
 $('login-method-toggle').textContent=t(passwordLogin?'loginWithToken':'loginWithPassword');
}
async function loadAccessSetup(){
 if(accessSetupLoading)return;
 accessSetupLoading=true;
 try{
  const response=await fetch(publicPath('/api/setup'),{credentials:'same-origin'});
  if(!response.ok)return;
  const profile=await response.json();
  if(typeof profile?.managed!=='boolean'||typeof profile.required!=='boolean')return;
  accessSetup=profile;renderAccessSetup();
 }catch{}finally{accessSetupLoading=false;}
}
function showLogin(){
 if(!$('login-dialog').open)$('login-dialog').showModal();
 loadAccessSetup();loadOrganizationLogin();
}
messages.zh.loginAccessChanged='账号或角色已保存，请重新登录以使用最新权限。';
messages.en.loginAccessChanged='Account or role changes were saved. Sign in again to use the updated permissions.';
async function accessChanged(){
 const generation=sessionGeneration;
 try{
  const current=await api('/session');
  if(generation===sessionGeneration){session=current;await refresh(true);}
 }catch(error){
  if(error.status===401&&!session)$('login-error').textContent=t('loginAccessChanged');
  else if(generation===sessionGeneration)notify(error.message);
 }
}
async function saveAccountMutation(path,options){
 accountMutations++;
 const generation=sessionGeneration;
 try{
  if(pendingSessionVerification)await pendingSessionVerification;
  if(generation!==sessionGeneration)throw new Error(t('SESSION_CHANGED'));
  return await api(path,options);
 }finally{accountMutations--;}
}
if(sessionChannel)sessionChannel.onmessage=e=>{if(e.data?.type==='signed-out'){forgetSession();showLogin();queueAuth(revokeBrowserSession).catch(error=>notify(error.message));}};
function restoreSession(){
 if(restoringSession)return;
 const generation=sessionGeneration;
 restoringSession=true;
 queueAuth(async()=>{
  if(generation!==sessionGeneration)return;
  try{
   const initial=window.rivomeshInitialSession;
   delete window.rivomeshInitialSession;
   session=await api('/session',{},generation===0?initial:null);
   $('login-dialog').close();
   await refresh(true);
  }catch(error){
   if(generation===sessionGeneration)notify(error.message);
  }
 }).finally(()=>{restoringSession=false;});
}
function pollConsole(){
 if(document.hidden)return;
 if(session)refresh();
 else if(!$('login-dialog').open)restoreSession();
 else if(!accessSetup)loadAccessSetup();
}
async function revokeBrowserSession(){
 // Serialize behind an outstanding login: a delayed Set-Cookie must also be revoked.
 if(pendingSessionVerification)await pendingSessionVerification.catch(()=>{});
 const response=await fetch(publicPath('/api/session'),{credentials:'same-origin',headers:{},keepalive:true});
 if(response.status===401)return;
 if(!response.ok)throw new Error(t('SESSION_LOGOUT_FAILED'));
 const current=await response.json();
 const revoked=await fetch(publicPath('/api/session/logout'),{method:'POST',credentials:'same-origin',keepalive:true,headers:{'X-CSRF-Token':current.csrfToken,'X-Request-ID':requestId()}});
 if(!revoked.ok&&revoked.status!==401)throw new Error(t('SESSION_LOGOUT_FAILED'));
}

Object.assign(messages.zh,{
 ratisNodeCommands:'在节点目录可以向已登记的任务提交启动、暂停或停止命令。任务所属节点离线时，命令等待节点恢复。',
 ratisNodeCommandReceipt:'查询命令回执',
 RATIS_COMMAND_QUEUED:'命令已提交，等待任务所属节点处理。',
 RATIS_COMMAND_RECEIPT_NOT_FOUND:'暂无共享命令回执。',
 RATIS_COMMAND_AUTHORITY_MOVED:'任务归属已切换，原节点的操作结果无法核实。',
 RATIS_TASK_COMMANDS_REQUIRED:'当前节点没有启用 Ratis 任务命令。',
 RATIS_COMMAND_KEY_REQUIRED:'节点缺少集群任务密钥。请恢复同一密钥后重启节点。',
 RATIS_COMMAND_POLICY_MISMATCH:'节点的任务密钥或命令队列容量与集群记录不符。',
 OWNER_QUERY_CAPACITY:'当前入口或任务正在处理查询，请稍后重试。',
 OWNER_QUERY_TIMEOUT:'任务所属节点未能及时返回查询，请稍后重试。',
 ratisOpenTask:'查看任务',ratisControl:'Ratis 集群任务控制',ratisTaskScope:'操作在任务所属节点执行。节点离线时可查询共享回执。',
 ratisTaskCatalog:'已登记的集群任务',ratisTaskReload:'刷新任务目录',ratisTaskEmpty:'本页暂无可见任务。',
 ratisTaskLookupId:'按完整任务 ID 查找',ratisTaskLookupInvalid:'请输入有效的任务 ID。',
 ratisPlacementPending:'等待执行节点导入配置',TASK_CREATED:'已创建任务，可以检查连接或启动。',
 HANDOFF_TASK_OWNER_REQUIRED:'任务尚未登记归属，请先在任务所在节点启动一次。'
});
Object.assign(messages.en,{
 ratisNodeCommands:'Send start, pause, or stop commands for registered tasks from the node registry. Commands wait while the task owner is offline.',
 ratisNodeCommandReceipt:'Check command receipt',
 RATIS_COMMAND_QUEUED:'The command is committed and waiting for the task owner.',
 RATIS_COMMAND_RECEIPT_NOT_FOUND:'There is no shared command receipt yet.',
 RATIS_COMMAND_AUTHORITY_MOVED:'Task ownership moved and the old command outcome is unconfirmed.',
 RATIS_TASK_COMMANDS_REQUIRED:'Ratis task commands are disabled on this node.',
 RATIS_COMMAND_KEY_REQUIRED:'The node is missing the cluster task key. Restore the shared key and restart the node.',
 RATIS_COMMAND_POLICY_MISMATCH:'The node task key or command queue capacity differs from the committed cluster policy.',
 OWNER_QUERY_CAPACITY:'An entry or task is already handling a query. Retry shortly.',
 OWNER_QUERY_TIMEOUT:'The task owner did not return the result in time. Retry shortly.',
 ratisOpenTask:'View pipeline',ratisControl:'Ratis cluster task control',ratisTaskScope:'Actions run on the execution node. Shared receipts are available while the owner is offline.',
 ratisTaskCatalog:'Registered cluster tasks',ratisTaskReload:'Refresh task catalog',ratisTaskEmpty:'No visible tasks on this page.',
 ratisTaskLookupId:'Find by exact task ID',ratisTaskLookupInvalid:'Enter a valid task ID.',
 ratisPlacementPending:'Waiting for the execution node to import the configuration',TASK_CREATED:'Pipeline created. Check connections or start it.',
 HANDOFF_TASK_OWNER_REQUIRED:'Start the task on its own node to register ownership first.'
});

const nodeCommandReceipts=new Map();
function routedTaskCatalogEnabled(){
 return can('TASK_READ')&&Boolean(session?.ratisTaskCommands||nodePage?.ratisTaskCommands);
}
function nodeTaskControls(row,node,task){
 if(!routedTaskCatalogEnabled()||!canControlTask(task.id))return;
 const key=node.id+'/'+task.id, saved=nodeCommandReceipts.get(key);
 if(task.revision&&!task.placementPending&&task.desired!=='ARCHIVED'){
  const actions=task.desired==='RUNNING'?['PAUSE','STOP']:task.desired==='PAUSED'?['STOP']:['START'];
  for(const action of actions){
   const button=text('button',t(action.toLowerCase()),'quiet');
   button.type='button';button.dataset.ratisNodeCommand=action;button.dataset.nodeFocus=key+'/'+action;
   button.disabled=Boolean(saved&&(!saved.ownerNodeId||saved.ownerNodeId===node.id)&&['QUEUED','ACCEPTED'].includes(saved.phase));
   button.setAttribute('aria-haspopup','dialog');
   button.onclick=async()=>{
    if(!await confirmTaskAction(button.textContent,task.id,t('taskHint_'+action)))return;
    button.disabled=true;
    const id=requestId(),endpoint='/tasks/'+encodeURIComponent(task.id)+'/actions';
    try{
     const receipt=await api(endpoint,{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':id},
      body:JSON.stringify({action,expectedRevision:task.revision,expectedOwnerNodeId:node.id})});
     nodeCommandReceipts.set(key,receipt);
     if(nodeCommandReceipts.size>50)nodeCommandReceipts.delete(nodeCommandReceipts.keys().next().value);
     renderNodes();
    }catch(error){notify(error.message);button.disabled=false;}
   };
   row.append(' ',button);
  }
 }
 const receipt=text('button',t('ratisNodeCommandReceipt'),'quiet');
 receipt.type='button';receipt.dataset.ratisNodeReceipt='';receipt.dataset.nodeFocus=key+'/receipt';
 receipt.onclick=async()=>{
  try{
   const latest=await api('/tasks/'+encodeURIComponent(task.id)+'/control-commands/'+encodeURIComponent(saved?.requestId||'latest'));
   nodeCommandReceipts.set(key,latest);renderNodes();
  }catch(error){notify(error.message);}
 };
 row.append(' ',receipt);
 if(saved)row.append(text('span',explain(saved.code),'subtle'));
}

function mountClusterTaskCatalog(){
 const catalog=$('cluster-task-catalog'),slot=$(activeView==='nodes'?'node-cluster-catalog-slot':'task-cluster-catalog-slot');
 if(catalog.parentElement!==slot)slot.append(catalog);
 catalog.classList.toggle('hidden',!routedTaskCatalogEnabled());
}
function renderClusterTasks(){
 mountClusterTaskCatalog();
 const root=$('cluster-task-list');
 root.replaceChildren();$('cluster-task-refresh').disabled=clusterTaskLoading;
 $('cluster-task-next').disabled=clusterTaskLoading;$('cluster-task-next').classList.toggle('hidden',!clusterTaskPage?.next);
 if(!routedTaskCatalogEnabled()||!clusterTaskPage)return;
 if(!clusterTaskPage.tasks.length)root.append(text('li',t('ratisTaskEmpty'),'subtle'));
 for(const task of clusterTaskPage.tasks){
  const row=text('li',task.id+' · '+task.ownerNodeId+' · ');
  row.append(badge(task.ownerState));
  if(task.placementPending)row.append(text('span',' · '+t('ratisPlacementPending')));
  else if(task.ownerState==='HEALTHY')row.append(text('span',' · '+t(task.workerState)));
  if(task.ownerState!=='HEALTHY'&&task.revision&&!task.placementPending&&can('ACCOUNT_ADMIN')){
   const recovery=text('button',t('nodeRecoverySteps'),'quiet');
   recovery.type='button';recovery.onclick=()=>window.RivomeshNodeRecovery?.open(task);
   row.append(' ',recovery);
  }
  if(!task.handoffPending){
   nodeTaskControls(row,{id:task.ownerNodeId},task);
   if(task.revision&&task.ownerState==='HEALTHY'){
    const details=text('button',t('ratisOpenTask'),'quiet');
    details.type='button';details.onclick=()=>openRatisTask(task.id);
    row.append(' ',details);
   }
   if(task.revision&&!task.placementPending&&can('TASK_CONFIG')){
    const configuration=text('button',t('configuration'),'quiet');
    configuration.type='button';configuration.onclick=()=>window.RivomeshEditor?.open({...task,ratisCatalog:true});
    row.append(' ',configuration);
   }
  }
  root.append(row);
 }
}
async function openRatisTask(id,report=message=>{if(message)notify(message);}){
 const ticket=++clusterTaskOpenTicket;
 try{
  const snapshot=await api('/tasks/'+encodeURIComponent(id));
  if(ticket!==clusterTaskOpenTicket)return;
  if(snapshot.id!==id)throw new Error(t('TASK_NOT_FOUND'));
  const task={...snapshot,ratisRemote:Boolean(snapshot.ownerNodeId&&snapshot.ownerNodeId!==session?.nodeId)};
  const previousId=remoteTask?.id;
  remoteTask=task.ratisRemote?{id,snapshot:task}:null;
  latest={...latest,tasks:[...latest.tasks.filter(existing=>existing.id!==id&&(existing.id!==previousId||!existing.ratisRemote)),task]};
  report('');openTaskDetail(id);
 }catch(error){if(ticket===clusterTaskOpenTicket)report(error.message);}
}
async function loadClusterTasks(after=''){
 if(!routedTaskCatalogEnabled()||clusterTaskLoading)return;
 const ticket=++clusterTaskTicket;clusterTaskLoading=true;renderClusterTasks();
 try{
  const page=await api('/cluster/tasks?limit=20'+(after?'&after='+encodeURIComponent(after):''));
  if(ticket!==clusterTaskTicket)return;
  clusterTaskPage=page;$('cluster-task-error').textContent='';
 }catch(error){if(ticket===clusterTaskTicket){clusterTaskPage=null;$('cluster-task-error').textContent=error.message;}}
 finally{if(ticket===clusterTaskTicket){clusterTaskLoading=false;renderClusterTasks();}}
}
function clearNodes(){window.RivomeshNodeSettings?.close();window.RivomeshVoters?.reset();window.RivomeshNodeRecovery?.reset();nodeCommandReceipts.clear();nodeTicket++;nodePage=null;nodeAfter='';nodeLoading=false;$('nodes-list').replaceChildren();$('nodes-state').replaceChildren();$('nodes-help').textContent='';$('nodes-loading').classList.add('hidden');$('nodes-error').textContent='';$('nodes-next').classList.add('hidden');clusterTaskTicket++;clusterTaskOpenTicket++;clusterTaskPage=null;clusterTaskLoading=false;$('cluster-task-error').textContent='';$('cluster-task-lookup').reset();$('cluster-task-lookup-result').textContent='';$('cluster-task-catalog').open=false;renderClusterTasks();}
Object.assign(messages.zh,{
 platformNodesHelp:'查看节点运行指标、调整运行参数或下载脱敏日志。日志不包含租户任务标识。',nodeSnapshot:'下载节点概况',
 nodesOverview:'运行概况',nodesLoading:'正在读取节点状态',nodesStandalone:'单机模式',nodesRefreshed:'状态采集时间',
 nodesStandaloneHelp:'此节点管理并执行同步任务。',nodesLocalTitle:'本机节点',nodesAvailable:'运行正常',
 nodesHelp:'通过共享目录查看各节点的心跳和任务状态。任务由所属节点执行。',
 nodesTaskLimit:'可登记任务上限',nodesRunningLimit:'可并行运行任务',nodesHeap:'JVM 堆上限',
 nodesTechnical:'技术详情',nodesNodeId:'节点 ID',nodesJava:'Java 运行时',nodesCpu:'CPU 架构和可用核心',
 nodesTasks:'本节点任务',nodesNoTasks:'此节点暂无任务。',nodesEmpty:'当前没有可显示的节点。'
});
Object.assign(messages.en,{
 nodesOverview:'Overview',nodesLoading:'Loading node status',nodesStandalone:'Standalone',nodesRefreshed:'Status collected',
 nodesStandaloneHelp:'This node manages and runs synchronization tasks.',nodesLocalTitle:'Local node',nodesAvailable:'Operational',
 nodesHelp:'The shared registry shows node heartbeats and task status. Tasks run on their assigned nodes.',
 nodesTaskLimit:'Task registration limit',nodesRunningLimit:'Concurrent tasks',nodesHeap:'JVM heap limit',
 nodesTechnical:'Technical details',nodesNodeId:'Node ID',nodesJava:'Java runtime',nodesCpu:'CPU architecture and cores',
 nodesTasks:'Tasks on this node',nodesNoTasks:'There are no tasks on this node.',nodesEmpty:'There are no nodes to display.'
});
Object.assign(messages.zh,{executionPolicyTitle:'集群任务执行',nodeVoterOnly:'纯投票节点',stopClusterTasks:'停止全部任务',resumeClusterTasks:'解除集群停止',
 pauseNodeTasks:'暂停此节点的任务',resumeNodeTasks:'解除节点暂停',executionPolicyCommitted:'已提交。请在节点状态中确认执行结果。',
 executionPolicyHelp:'停止策略会保留各任务原先的运行、暂停或停止状态。解除策略后，原先应运行的任务会恢复。',
 executionDraining:'正在停止 Worker',executionQuiescent:'Worker 已全部退出',executionAllowed:'允许执行',
 CLUSTER_EXECUTION_STOPPED:'集群已请求停止',NODE_EXECUTION_PAUSED:'节点已请求暂停',EXECUTION_HELD:'执行已暂停',
 EXECUTION_POLICY_UNCONFIRMED:'正在确认集群执行策略',EXECUTION_POLICY_REVISION_CHANGED:'执行策略已变化，请刷新后重试。',
 EXECUTION_POLICY_NODE_NOT_MEMBER:'此节点已不在当前投票组内。'});
Object.assign(messages.en,{executionPolicyTitle:'Cluster execution',nodeVoterOnly:'Voting only',stopClusterTasks:'Stop all tasks',resumeClusterTasks:'Release cluster stop',
 pauseNodeTasks:'Pause tasks on this node',resumeNodeTasks:'Release node pause',executionPolicyCommitted:'Committed. Check the node status to confirm execution has stopped.',
 executionPolicyHelp:'Holds preserve each task’s desired state. Releasing a hold lets tasks configured to run resume.',
 executionDraining:'Stopping Workers',executionQuiescent:'All Workers have exited',executionAllowed:'Execution allowed',
 CLUSTER_EXECUTION_STOPPED:'Cluster stop requested',NODE_EXECUTION_PAUSED:'Node pause requested',EXECUTION_HELD:'Execution held',
 EXECUTION_POLICY_UNCONFIRMED:'Confirming cluster execution policy',EXECUTION_POLICY_REVISION_CHANGED:'The execution policy changed. Refresh and retry.',
 EXECUTION_POLICY_NODE_NOT_MEMBER:'This node is no longer a voting member.'});
let executionPolicyBusy=false;
async function changeExecutionPolicy(action,nodeId){
 const policy=nodePage?.executionPolicy;if(!policy||executionPolicyBusy)return;
 executionPolicyBusy=true;renderNodes();
 try{
  const body={action,expectedRevision:policy.revision,...(nodeId?{nodeId}:{})};
  await api('/cluster/execution',{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},body:JSON.stringify(body)});
  notify(t('executionPolicyCommitted'));
 }catch(error){notify(error.message);}
 finally{executionPolicyBusy=false;await loadNodes();}
}
function renderExecutionPolicy(){
 const root=$('nodes-execution-policy'),policy=nodePage?.executionPolicy;
 root.replaceChildren();if(!policy)return;
 const panel=text('section','','callout'+(policy.stopped?' warning':''));
 panel.append(text('strong',t('executionPolicyTitle')),text('p',t(policy.stopped?'CLUSTER_EXECUTION_STOPPED':'executionAllowed')),
  text('p',t('executionPolicyHelp'),'subtle'));
 if(policy.clusterActionsAllowed){
  const action=text('button',t(policy.stopped?'resumeClusterTasks':'stopClusterTasks'),'quiet');
  action.type='button';action.disabled=executionPolicyBusy||nodeLoading;action.dataset.clusterExecution='';
  action.onclick=()=>changeExecutionPolicy(policy.stopped?'RESUME_ALL':'STOP_ALL');panel.append(action);
 }
 root.append(panel);
}
function nodeTime(value,timezone=false){
 const date=new Date(value||'');
 if(!Number.isFinite(date.getTime()))return text('span',t('nodesUnknown'));
 const formatted=new Intl.DateTimeFormat(lang==='zh'?'zh-CN':'en',{
  year:'numeric',month:'short',day:'numeric',hour:'2-digit',minute:'2-digit',second:'2-digit',hourCycle:'h23',
  ...(timezone?{timeZoneName:'short'}:{})
 }).format(date);
 const time=text('time',formatted);
 time.dateTime=value;time.title=value;
 return time;
}
function nodeValueList(className,fields){
 const list=text('dl','',className);
 for(const [label,value] of fields){
  const group=text('div','','node-field'),description=text('dd','');
  description.append(value??t('nodesUnknown'));
  group.append(text('dt',label),description);
  list.append(group);
 }
 return list;
}
Object.assign(messages.en,{platformNodesHelp:'View node metrics, edit runtime settings or download logs without tenant task identifiers.',nodeSnapshot:'Download node summary'});
function renderNodeOverview(standalone,ratis){
 const root=$('nodes-state'),raft=nodePage.raft,members=nodePage.voterConfiguration;
 const line=text('div','','nodes-overview-indicators');
 line.append(text('strong',t(standalone?'nodesStandalone':'nodesShared')));
 if(nodePage.clusterId)line.append(text('span',nodePage.clusterId,'badge'));
 if(ratis)line.append(text('span','Apache Ratis','badge'));
 if(ratis&&Number.isInteger(raft?.voters)&&Number.isInteger(raft?.requiredQuorum)){
  line.append(text('span',t('nodesVoters')+' '+raft.voters,'badge'),
   text('span',t('nodesQuorum')+' '+raft.requiredQuorum,'badge'));
  if(raft.transport==='MTLS'||raft.transport==='LOOPBACK')
   line.append(text('span',t(raft.transport==='MTLS'?'nodesTransportTls':'nodesTransportLocal'),'badge'));
  if(members?.certificatePins===true)line.append(text('span',t('nodesCertificatesPinned'),'badge'));
 }
 const collected=text('p','','subtle nodes-collected');
 collected.append(t('nodesRefreshed')+' · ',nodeTime(nodePage.observedAt,true));
 if(!standalone&&can('ACCOUNT_ADMIN')){
  const button=text('button',t('clusterLogs'),'quiet');button.type='button';
  button.onclick=openClusterDiagnostics;line.append(button);
 }
 root.replaceChildren(line,collected);
 const help=standalone?'nodesStandaloneHelp':nodePage.ratisTaskCommands?'ratisNodeCommands':globalTasks()?'globalNodesHelp':'nodesHelp';
 $('nodes-help').textContent=session?.platformOnly?t('platformNodesHelp'):t(help);
}
function renderNodeTasks(node,card){
 const tasks=text('section','','node-tasks');
 tasks.append(text('h3',t('nodesTasks')));
 if(!node.tasks?.length)tasks.append(text('p',t('nodesNoTasks'),'subtle'));
 else{
  const list=text('ul','','node-task-list');
  for(const task of node.tasks){
   const row=text('li','','node-task-row'),state=text('div','','node-task-status');
   state.append(badge(task.workerState||'UNKNOWN'));
   row.append(text('span',task.id,'node-task-id'),state);
   const actions=text('div','','node-task-actions');
   nodeTaskControls(actions,node,task);
   if(actions.childNodes.length)row.append(actions);
   list.append(row);
  }
  tasks.append(list);
 }
 card.append(tasks);
}
function renderNodeCard(node,{standalone,ratis,expanded}){
 const current=node.id===nodePage.localNodeId&&(!nodePage.localNodeEpoch||node.epoch===nodePage.localNodeEpoch);
 const card=text('article','','panel node-card'),header=text('header','','node-card-header');
 const identity=text('div','','node-identity'),name=standalone&&current?t('nodesLocalTitle'):node.id;
 const title=text('div','','node-name');
 const health=badge(node.state||'UNKNOWN');
 if(standalone&&node.state==='HEALTHY')health.textContent=t('nodesAvailable');
 title.append(text('h2',name),health);identity.append(title);
 const role=node.role==='CONTROLLER'?(ratis?'nodeVoterOnly':'nodeController'):node.role==='AGENT'?'nodeAgent':'nodesRole';
 const meta=text('p',t(role)+(current&&!standalone?' · '+t('nodesLocal'):''),'subtle node-meta');
 if(!standalone&&node.lastHeartbeat)meta.append(' · '+t('nodesHeartbeat')+' ',nodeTime(node.lastHeartbeat));
 identity.append(meta);
 header.append(identity);card.append(header);
 const allowed=!session?.nodeScope||session.nodeScope.includes(node.id);
 const actions=text('div','','node-card-actions');
 if(session?.platformOnly){
  const download=text('button',t('nodeSnapshot'),'quiet');
  download.type='button';
  download.onclick=()=>downloadDiagnosticJson('node-'+node.id+'.json',{observedAt:nodePage.observedAt,mode:nodePage.mode,raft:nodePage.raft,node});
  actions.append(download);
 }
 const routedHistory=ratis&&nodePage.ratisNodeMetrics&&node.state==='HEALTHY';
 if((current||routedHistory)&&allowed){
  const history=window.RivomeshWorkspaceMetrics?.button('/nodes/'+encodeURIComponent(node.id)+'/metrics',{},node.id,'node');
  if(history){history.dataset.nodeFocus=node.id+'/metrics';actions.append(history);}
 }
 if((current||routedHistory)&&allowed&&can('ACCOUNT_ADMIN')&&node.role!=='CONTROLLER'){
  const logs=text('button',t('nodeDiagnostics'),'quiet');
  logs.type='button';logs.dataset.nodeFocus=node.id+'/diagnostics';
  logs.onclick=()=>openNodeDiagnostics(node.id);actions.append(logs);
 }
 const policy=nodePage.executionPolicy;
 if(!session?.platformOnly&&policy?.nodeActionsAllowed&&node.role!=='CONTROLLER'&&nodePage.voterConfiguration?.members?.includes(node.id)&&allowed){
  const paused=policy.pausedNodes.includes(node.id),action=text('button',t(paused?'resumeNodeTasks':'pauseNodeTasks'),'quiet');
  action.type='button';action.disabled=executionPolicyBusy||nodeLoading;action.dataset.executionNode=node.id;
  action.dataset.nodeFocus=node.id+'/execute';
  action.onclick=()=>changeExecutionPolicy(paused?'RESUME_NODE':'PAUSE_NODE',node.id);actions.append(action);
 }
 const managesRuntime=node.runtimeSettings===true||(nodePage.ratisTaskCommands||standalone&&current)&&can('ACCOUNT_ADMIN');
 if(managesRuntime&&node.state==='HEALTHY'&&allowed){
  const settings=text('button',t('nodeSettingsTitle'),'quiet');
  settings.type='button';settings.dataset.settingsNode=node.id;settings.dataset.nodeFocus=node.id+'/settings';
  settings.onclick=()=>window.RivomeshNodeSettings?.open(node.id);actions.append(settings);
 }
 if(actions.childNodes.length)header.append(actions);
 if(policy&&node.executionHold){
  const observed=node.state==='HEALTHY'?' · '+t(node.executionQuiescent?'executionQuiescent':'executionDraining'):'';
  card.append(text('p',t(node.executionHold)+observed,'callout warning node-hold'));
 }
 const limits=[];
 if(node.role!=='CONTROLLER'){
  if(Number.isInteger(node.taskCount))limits.push([t('totalTasks'),String(node.taskCount)]);
  if(Number.isInteger(node.runningWorkers))limits.push([t('running'),String(node.runningWorkers)]);
  if(Number.isInteger(node.taskCapacity))limits.push([t('nodesTaskLimit'),String(node.taskCapacity)]);
  if(Number.isInteger(node.runningCapacity))limits.push([t('nodesRunningLimit'),String(node.runningCapacity)]);
 }
 if(Number.isFinite(node.heapBytes)&&node.heapBytes>0)
  limits.push([t('nodesHeap'),window.RivomeshConnectionMetrics?.formatQuantity(node.heapBytes,'bytes')||formatStorage(node.heapBytes)]);
 if(limits.length)card.append(nodeValueList('node-limits',limits));
 if(Array.isArray(node.tasks)&&(node.role!=='CONTROLLER'||node.tasks.length))renderNodeTasks(node,card);
 const details=text('details','','node-technical'),summary=text('summary',t('nodesTechnical'));
 details.dataset.nodeTechnical=node.id;details.open=expanded.has(node.id);summary.dataset.nodeFocus=node.id+'/details';
 const fields=[[t('nodesNodeId'),text('code',node.id)],[t('nodesVersion'),node.version],[t('nodesJava'),node.jvm],
  [t('nodesCpu'),[node.architecture,Number.isInteger(node.processors)?node.processors:null].filter(value=>value!=null).join(' · ')||null]];
 if(!standalone)fields.push([t('nodesEpoch'),node.epoch==null?null:String(node.epoch)],
  [t('nodesExpires'),nodeTime(node.leaseExpiresAt)]);
 fields.push(['SHA256',node.artifactSha256?text('code',node.artifactSha256):null]);
 details.append(summary,nodeValueList('node-technical-fields',fields));card.append(details);
 return card;
}
function renderNodes(){
 window.RivomeshVoters?.render();
 window.RivomeshNodeRecovery?.render(nodePage);
 const root=$('nodes-list'),active=document.activeElement;
 const focus=root.contains(active)?active.dataset.nodeFocus:null;
 const expanded=new Set([...root.querySelectorAll('details[open][data-node-technical]')].map(details=>details.dataset.nodeTechnical));
 $('nodes-reload').disabled=nodeLoading||!can('ACCOUNT_ADMIN')&&!can('NODE_READ');$('nodes-next').disabled=nodeLoading;
 $('nodes-loading').classList.toggle('hidden',!nodeLoading||Boolean(nodePage));
 renderClusterTasks();renderExecutionPolicy();
 $('nodes-next').classList.toggle('hidden',!nodePage?.next);
 if(!nodePage){
  root.replaceChildren();$('nodes-state').replaceChildren();$('nodes-help').textContent='';
  return;
 }
 const standalone=nodePage.mode==='STANDALONE',ratis=nodePage.controlBackend==='RATIS';
 renderNodeOverview(standalone,ratis);
 const cards=(nodePage.nodes||[]).map(node=>renderNodeCard(node,{standalone,ratis,expanded}));
 root.replaceChildren(...(cards.length?cards:[text('p',t('nodesEmpty'),'subtle nodes-empty')]));
 if(focus)[...root.querySelectorAll('[data-node-focus]')].find(control=>control.dataset.nodeFocus===focus)?.focus({preventScroll:true});
 if(nodePage.localProblem)$('nodes-error').textContent=explain(nodePage.localProblem);
}
async function loadNodes(after=nodeAfter){
 if(!can('ACCOUNT_ADMIN')&&!can('NODE_READ')||nodeLoading)return;const ticket=++nodeTicket;nodeLoading=true;
 if(nodePage){$('nodes-reload').disabled=true;$('nodes-next').disabled=true;}
 else renderNodes();
 try{const page=await api('/nodes?limit=20'+(after?'&after='+encodeURIComponent(after):''));if(ticket!==nodeTicket)return;nodeAfter=after;nodePage=page;$('nodes-error').textContent='';}
 catch(error){if(ticket!==nodeTicket)return;nodePage=null;$('nodes-state').textContent='';$('nodes-error').textContent=error.message;}
 finally{if(ticket===nodeTicket){nodeLoading=false;renderNodes();}}
}
Object.assign(messages.zh,{"MAINTENANCE":"维护锁定"});
Object.assign(messages.en,{"MAINTENANCE":"Maintenance hold"});
function sourceCaptureRetrying(task){
 const observed=task.status;
 return task.statusAvailable===true&&task.desired==='RUNNING'&&task.workerState==='RUNNING'
  &&observed.run_state==='RUNNING'&&observed.worker_error_stage?.startsWith('SOURCE_')&&Boolean(observed.worker_error_code);
}
function status(task){
 if(task.desired==='ARCHIVED')return 'ARCHIVED';
 if(task.status.run_state==='MAINTENANCE')return 'MAINTENANCE';
 if(task.workerState==='QUEUED'&&task.workerCapacity?.available===0)return 'WORKER_CAPACITY_WAIT';
 if(task.desired==='PAUSED'&&task.workerState==='STOPPED'&&task.status.run_state==='PAUSED')return 'PAUSED';
 if(task.workerState!=='RUNNING')return task.workerState;
 if(sourceCaptureRetrying(task))return 'SOURCE_RETRYING';
 if(task.status.run_state==='RUNNING'&&task.status.subscriptions?.some(s=>s.state==='PAUSED'))return 'PARTIAL_FAILURE';
 if(task.status.run_state==='RUNNING'&&task.status.subscriptions?.some(s=>s.state==='RUNNING'&&s.errorCode))return 'RETRYING';
 return task.status.run_state||task.workerState;
}
function badge(value){return text('span',t(value),'badge '+(['RUNNING','STREAMING','SNAPSHOT_DONE','SUCCEEDED','AVAILABLE','VERIFIED','HEALTHY'].includes(value)?'good':['PAUSED','START_BLOCKED','CRASH_LOOP','FAILED','ERROR','PARTIAL_FAILURE','STALE'].includes(value)?'bad':['PENDING','MAINTENANCE','BACKOFF','WAITING_SOURCE','WORKER_CAPACITY_WAIT','RETRYING','SOURCE_RETRYING','PARTIALLY_VERIFIED','EXPERIMENTAL'].includes(value)?'warn':''));}
Object.assign(messages.zh,{
 taskListName:'任务名称',taskListRoute:'源端 → 目标端',taskListProgress:'同步进度',taskListState:'状态',
 taskListBack:'返回任务列表',taskDetailTitle:'同步任务详情',taskFullReading:'正在读取全量',taskFullWriting:'正在写入全量',
 taskFullAndStreaming:'全量完成 · 增量同步中',taskChangeStreaming:'增量同步中',taskChangeOnly:'仅增量',
 taskReadRows:'已读取 {rows} 行',taskConfirmedRows:'目标已确认 {rows} 行',taskSlowestRows:'最慢目标已确认 {rows} 行',
 taskTablesReady:'{done} 张表已读取',taskTablesComplete:'{done} / {total} 张表已确认',
 taskCountAndRows:'{tables} 张表 · {rows} 行',taskPendingCount:'{count} 笔待应用',
 taskSlotReleased:'Worker 槽位已释放',taskStopIntent:'设为停止状态',
 taskSyncBlocked:'同步受阻',taskStartBlocked:'同步未启动',taskSyncWaiting:'等待执行',taskSyncRetry:'准备重试',
 taskSyncHeld:'同步暂挂',taskSyncIdle:'同步已停止',taskSyncArchived:'历史进度',taskSyncUnknown:'等待状态更新',
 taskNoProgress:'暂无进度记录',taskReadPhase:'全量读取',taskWritePhase:'全量写入',
 taskFullAndChanges:'全量完成 · 增量',taskChangePhase:'增量同步',taskCapturedCount:'已采集至事务 {count}',
 taskSyncPartial:'部分目标受影响',SOURCE_RETRYING:'源端重试中',OWNER_COMMAND_PENDING:'等待节点处理命令',TARGET_WRITER:'迁移写入中'
});
Object.assign(messages.en,{
 taskListName:'Pipeline',taskListRoute:'Source → destination',taskListProgress:'Progress',taskListState:'Status',
 taskListBack:'Back to pipelines',taskDetailTitle:'Pipeline details',taskFullReading:'Reading snapshot',taskFullWriting:'Writing snapshot',
 taskFullAndStreaming:'Snapshot complete · Streaming changes',taskChangeStreaming:'Streaming changes',taskChangeOnly:'Changes only',
 taskReadRows:'{rows} rows read',taskConfirmedRows:'{rows} rows confirmed by target',taskSlowestRows:'{rows} rows confirmed by slowest target',
 taskTablesReady:'{done} tables read',taskTablesComplete:'{done} / {total} tables confirmed',
 taskCountAndRows:'{tables} tables · {rows} rows',taskPendingCount:'{count} transactions pending',
 taskSlotReleased:'Worker slot released',taskStopIntent:'Set as stopped',
 taskSyncBlocked:'Sync blocked',taskStartBlocked:'Sync has not started',taskSyncWaiting:'Awaiting execution',taskSyncRetry:'Preparing to retry',
 taskSyncHeld:'Sync on hold',taskSyncIdle:'Sync stopped',taskSyncArchived:'Last recorded progress',taskSyncUnknown:'Awaiting status',
 taskNoProgress:'No progress recorded',taskReadPhase:'Snapshot read',taskWritePhase:'Snapshot delivery',
 taskFullAndChanges:'Snapshot complete · Changes',taskChangePhase:'Change stream',taskCapturedCount:'Captured through transaction {count}',
 taskSyncPartial:'Some targets affected',SOURCE_RETRYING:'Source retrying',OWNER_COMMAND_PENDING:'Awaiting node command',TARGET_WRITER:'Migration writer active'
});
function taskCount(value){
 return /^(0|[1-9][0-9]*)$/.test(String(value))?BigInt(value):null;
}
function taskListMessage(key,values){
 const number=new Intl.NumberFormat(lang==='zh'?'zh-CN':'en');
 return t(key).replace(/\{(\w+)\}/g,(_,name)=>number.format(values[name]));
}
function taskSlotOccupied(task){return task.workerSlotOccupied??(task.workerState==='RUNNING');}
const taskStatusStyles = {
 AUTO_REPLAY:['active','↻'], REPLAY_WAIT:['waiting','…'], RESUME_PENDING:['waiting','…'], REPLAY_BLOCKED:['blocked','!'],
 RUNNING:['active','•'], STREAMING:['active','•'], DISCOVERY:['active','•'], SNAPSHOT:['active','•'],
 TARGET_SNAPSHOT:['active','•'], CATCHUP:['active','•'],
 SNAPSHOT_DONE:['complete','✓'], SUCCEEDED:['complete','✓'],
 ERROR:['blocked','!','taskSyncBlocked'], FAILED:['blocked','!','taskSyncBlocked'],
 START_BLOCKED:['blocked','!','taskStartBlocked'], CRASH_LOOP:['blocked','!','taskSyncBlocked'],
 PARTIAL_FAILURE:['partial','!','taskSyncPartial'],
 RETRYING:['retry','↻','taskSyncRetry'], SOURCE_RETRYING:['retry','↻','SOURCE_RETRYING'], BACKOFF:['retry','↻','taskSyncRetry'],
 WAITING_SOURCE:['waiting','…','taskSyncWaiting'], WORKER_CAPACITY_WAIT:['waiting','…','taskSyncWaiting'],
 QUEUED:['waiting','…','taskSyncWaiting'], OWNER_COMMAND_PENDING:['waiting','…','taskSyncWaiting'],
 READY:['waiting','…','taskSyncWaiting'], PENDING:['waiting','…','taskSyncWaiting'], REGISTERING:['waiting','…','taskSyncWaiting'],
 PAUSED:['held','Ⅱ','taskSyncHeld'], EXECUTION_HELD:['held','Ⅱ','taskSyncHeld'],
 MAINTENANCE:['held','Ⅱ','taskSyncHeld'], TARGET_WRITER:['held','Ⅱ','taskSyncHeld'],
 STOPPED:['idle','■','taskSyncIdle'], ARCHIVED:['idle','▣','taskSyncArchived'],
 UNKNOWN:['unknown','?','taskSyncUnknown'], STALE:['unknown','?','taskSyncUnknown'],
 OBSERVATION_STALE:['unknown','?','taskSyncUnknown'], UNOBSERVED:['unknown','?','taskSyncUnknown']
};
Object.assign(messages.zh,{
 AUTO_REPLAY:'自动恢复中',REPLAY_WAIT:'等待自动重试',RESUME_PENDING:'恢复请求已排队',REPLAY_BLOCKED:'自动恢复受阻',
 CHECK_POSITION:'核对原断点',WAIT_TASK_LOCK:'等待采集任务锁释放',WAIT_DDL_SLOT:'等待复制槽释放并核对断点',READ_DDL:'读取源端结构变更',VERIFY_ROWS:'核对订阅范围内的行变更',VERIFY_PLAN:'校验结构变更方案',APPLY_PLAN:'应用并校验变更方案',
 replayBusy:'请勿重复恢复。核验通过后将自动继续同步。',replayQueue:'等待当前操作完成，请勿重复提交。'
});
Object.assign(messages.en,{
 AUTO_REPLAY:'Recovering automatically',REPLAY_WAIT:'Waiting to retry',RESUME_PENDING:'Resume queued',REPLAY_BLOCKED:'Automatic recovery blocked',
 CHECK_POSITION:'Checking checkpoint',WAIT_TASK_LOCK:'Waiting for the capture lock',WAIT_DDL_SLOT:'Waiting for slot release and checking the checkpoint',READ_DDL:'Reading source DDL',VERIFY_ROWS:'Verifying subscribed row changes',VERIFY_PLAN:'Validating schema plan',APPLY_PLAN:'Applying and verifying schema plan',
 replayBusy:'Sync will continue after verification. Do not resume again.',replayQueue:'Waiting for the current operation. Do not resubmit.'
});
function replayElapsed(start){
 const seconds=Math.max(0,Math.floor((Date.now()-start)/1000));
 return (lang==='zh'?'已用时 ':'Elapsed ')+Math.floor(seconds/60)+':'+String(seconds%60).padStart(2,'0');
}
function replayTimings(r){
 return (r.stages||[]).map(({stage,start},i)=>{
  const end=r.stages[i+1]?.start??r.finishedAt;
  return t(stage)+' '+(end?Math.max(0,(end-start)/1000).toFixed(1)+'s':'…');
 }).join(' → ');
}
function taskStatusKey(task){
 const current=status(task);
 if(task.statusAvailable===false&&task.observedAt)return 'OBSERVATION_STALE';
 if(task.schemaReplay?.state==='ACTIVE')return 'AUTO_REPLAY';
 if(task.operations?.some(op=>op.action==='RESUME'&&op.status==='PENDING'))return 'RESUME_PENDING';
 if(task.schemaReplay?.state==='WAITING')return 'REPLAY_WAIT';
 if(task.schemaReplay?.state==='BLOCKED')return 'REPLAY_BLOCKED';
 if(current==='UNKNOWN'&&Object.hasOwn(taskStatusStyles,task.ownerState))return task.ownerState;
 return Object.hasOwn(taskStatusStyles,current)?current:'UNKNOWN';
}
function renderTaskProducts(route,task){
 const products=[...new Set((task.destinations||[]).map(target=>target.product).filter(Boolean))];
 if(!products.length&&task.targetType)products.push(task.targetType);
 const connectors=window.RivomeshConnections;
 const signature=JSON.stringify([lang,task.sourceType,products,Boolean(connectors)]);
 if(route.dataset.products===signature)return;
 route.dataset.products=signature;
 function endpoint(product,side){
  const group=text('span','','task-product');
  group.dataset.taskEndpoint=side;
  const icon=connectors?.productIcon(product);
  if(icon)group.append(icon);
  group.append(text('span',connectors?.productLabel(product)||product));
  return group;
 }
 const content=[];
 if(task.sourceType)content.push(endpoint(task.sourceType,'source'));
 if(products.length){
  const destination=text('span','','task-product-destination');
  if(task.sourceType)destination.append(text('span','→','task-product-arrow'));
  const targets=text('span','','task-product-targets');
  for(const product of products)targets.append(endpoint(product,'target'));
  destination.append(targets);
  content.push(destination);
 }
 route.replaceChildren(...content);
}
function taskActivity(task,tone,caption){
 const s=task.status;
 const rows=taskCount(s.snapshot_rows),tables=taskCount(s.table_count),read=taskCount(s.completed_tables);
 const targets=(s.subscriptions||[]).filter(sub=>sub.syncMode!=='INCREMENTAL_ONLY');
 const changesOnly=Boolean(s.subscriptions?.length)&&targets.length===0;
 const phase=s.phase,finished=phase==='SNAPSHOT_DONE'||task.workerState==='SNAPSHOT_DONE';
 const moving=(tone==='active'||tone==='partial')&&taskSlotOccupied(task)&&!finished;
 const historical=!moving&&tone!=='complete';
 const values=[];
 let label=phase?t(phase):'', percent=null;
 if(finished){
  label=t('SNAPSHOT_DONE');
  if(rows!==null&&tables!==null)values.push(taskListMessage('taskCountAndRows',{tables,rows}));
  percent=100;
 }else if(phase==='SNAPSHOT'&&!changesOnly){
  label=t(historical?'taskReadPhase':'taskFullReading');
  if(rows!==null)values.push(taskListMessage('taskReadRows',{rows}));
  if(read!==null){
   values.push(taskListMessage('taskTablesReady',{done:read}));
   if(tables>0n)percent=Number((read<tables?read:tables)*100n/tables);
  }
 }else if(phase==='TARGET_SNAPSHOT'&&!changesOnly){
  label=t(historical?'taskWritePhase':'taskFullWriting');
  if(tables>0n&&targets.length&&s.snapshotAcknowledgments){
   const done=targets.reduce((lowest,sub)=>{
    const n=taskCount(s.snapshotAcknowledgments[sub.id])??0n;
    return n<lowest?n:lowest;
   },tables);
   values.push(taskListMessage('taskTablesComplete',{done,total:tables}));
   percent=Number(done*100n/tables);
   if(rows!==null && s.snapshotAcknowledgedRows){
    const confirmed=targets.reduce((lowest,sub)=>{
     const n=taskCount(s.snapshotAcknowledgedRows[sub.id])??0n;
     return n<lowest?n:lowest;
    },rows);
    values.push(taskListMessage(targets.length===1?'taskConfirmedRows':'taskSlowestRows',{rows:confirmed}));
   }
  }else if(rows!==null)values.push(taskListMessage('taskReadRows',{rows}));
 }else if(phase==='STREAMING'||phase==='CATCHUP'){
  const full=tables>0n&&!changesOnly;
  if(phase==='STREAMING')label=t(full?(historical?'taskFullAndChanges':'taskFullAndStreaming')
   :(historical?'taskChangePhase':'taskChangeStreaming'));
  if(full){
   if(rows!==null)values.push(taskListMessage('taskCountAndRows',{tables,rows}));
   if(historical)percent=100;
  }
  if(changesOnly)values.push(t('taskChangeOnly'));
  const pending=taskCount(s.pending_transactions);
  if(pending!==null)values.push(taskListMessage('taskPendingCount',{count:pending}));
 }else if(rows>0n)values.push(taskListMessage('taskReadRows',{rows}));
 if(historical){
  const captured=taskCount(s.captured_sequence??s.lastSequence);
  if(captured>0n)values.push(taskListMessage('taskCapturedCount',{count:captured}));
 }
 const retained=historical&&(finished||percent!==null||rows>0n||values.length>0);
 label=retained?[t('taskSyncArchived'),label].filter(Boolean).join(' · '):caption?t(caption):label||t('taskSyncUnknown');
 return {label,values:values.join(' · ')||(!moving&&!finished?t('taskNoProgress'):''),percent,moving,retained};
}
function taskProgressElement(className){
 const progress=text('span','',className),track=text('span','','task-progress-track');
 track.setAttribute('aria-hidden','true');
 track.append(text('span','','task-progress-fill'));
 progress.append(text('strong'),text('small'),track);
 return progress;
}
function renderTaskProgress(progress,task,statusKey){
 const [tone,,caption]=taskStatusStyles[statusKey],track=progress.lastChild,r=task.schemaReplay;
 const active=statusKey==='AUTO_REPLAY',queued=statusKey==='RESUME_PENDING';
 const activity=active||queued||statusKey==='REPLAY_WAIT'||statusKey==='REPLAY_BLOCKED'?
  {label:active?t(r.stage)+(r.attempt?(lang==='zh'?' · 第 '+r.attempt+' 次':' · Attempt '+r.attempt):''):t(statusKey),
   values:active?replayElapsed(r.startedAt):queued?t('replayQueue'):explain(r.code)+' ['+r.code+']'+(statusKey==='REPLAY_WAIT'?' · '+new Date(r.retryAt).toLocaleTimeString():''),
   moving:active,percent:null,retained:false}:taskActivity(task,tone,caption);
 if(active)progress.children[1].dataset.replayStart=r.startedAt;
 else delete progress.children[1].dataset.replayStart;
 progress.firstChild.textContent=activity.label;
 progress.children[1].textContent=activity.values;
 progress.dataset.taskTone=tone;
 track.classList.toggle('measured',activity.percent!==null);
 track.classList.toggle('flowing',activity.moving);
 track.classList.toggle('retained',activity.retained);
 const fill=activity.percent===null?'':activity.percent+'%';
 track.style.setProperty('--task-progress',fill);
 track.firstChild.style.width=fill;
}
function renderTaskBadge(indicator,statusKey){
 const [tone,mark]=taskStatusStyles[statusKey],label=t(statusKey),presentation=JSON.stringify([tone,mark,label]);
 indicator.dataset.taskTone=tone;
 if(indicator.dataset.presentation===presentation)return;
 indicator.dataset.presentation=presentation;
 const symbol=text('span',mark,'task-status-symbol');
 symbol.setAttribute('aria-hidden','true');
 indicator.replaceChildren(symbol,text('span',label));
}
function updateTaskPage(){
 $('task-list-page').classList.toggle('hidden',taskDetailOpen);
 $('task-detail-page').classList.toggle('hidden',!taskDetailOpen);
 $('task-detail-page').setAttribute('aria-label',t('taskDetailTitle'));
}
function openTaskDetail(id){
 if(!taskDetailOpen)taskListScroll=activeView==='tasks'?window.scrollY:0;
 if(selected!==id)selectedDestination='';
 selected=id;taskDetailOpen=true;
 view('tasks');render();
 $('task-list-back').focus();
 window.scrollTo(0,0);
}
function showTaskList(){
 const wasOpen=taskDetailOpen;taskDetailOpen=false;
 view('tasks');updateTaskPage();
 if(wasOpen){
  const card=[...$('task-list').children].find(row=>row.dataset.taskId===selected);
  (card||$('task-list-title')).focus({preventScroll:true});
  window.scrollTo(0,taskListScroll);
 }
}
function renderTaskCounts(tasks,total=tasks.length){
 $('task-counts').querySelector('[data-i18n="totalTasks"]').textContent=t(filteredTasks()?'filteredTotal':globalTasks()?'globalTotal':'totalTasks');
 $('total-count').textContent=total;$('running-count').textContent=tasks.filter(taskSlotOccupied).length;$('attention-count').textContent=tasks.filter(x=>['PAUSED','START_BLOCKED','CRASH_LOOP','RETRYING','SOURCE_RETRYING','WAITING_SOURCE','ERROR','PARTIAL_FAILURE'].includes(status(x))||(x.problem&&x.problem!=='NOT_INITIALIZED')).length;$('pending-count').textContent=tasks.reduce((n,x)=>n+(Number(x.status.pending_transactions)||0),0).toLocaleString();
}
function renderTaskCard(card,task,tenant){
  if(!card.children.length){
   const ident=text('span','','task-list-identity'),route=text('span','','task-list-route');
   ident.append(text('strong'),text('small'));
   route.append(text('strong','','task-products'),text('small'));
   const progress=taskProgressElement('task-list-progress');
   const state=text('span','','task-list-state');state.append(text('span','','task-status-badge'),text('small'),text('small'));
   const arrow=text('span','›','task-list-arrow');arrow.setAttribute('aria-hidden','true');
   card.append(ident,route,progress,state,arrow);

  }
  card.classList.toggle('selected',!tenant&&task.id===selected);
  const [ident,route,progress,state]=card.children;
  ident.firstChild.textContent=task.id;ident.lastChild.textContent=task.ownerNodeId?t('ownerNode')+' · '+task.ownerNodeId:'';
  renderTaskProducts(route.firstChild,task);
  const targetNames=[...new Set((task.destinations||[]).flatMap(target=>Object.values(target.mappings||{})))];
  const destination=targetNames.length===1?targetNames[0]:targetNames.length>1||task.targetCount>1?t('targetInstances')+' '+task.targetCount:task.targetSchema;
  route.lastChild.textContent=[task.sourceDatabase,destination].filter(Boolean).join(' → ');
  if(tenant){
   ident.lastChild.textContent=t('desiredTaskState')+' · '+(message(task.desired)||task.desired);
   const pins=task.connectionBindings;
   if(pins?.source?.id&&pins.targets)route.lastChild.textContent=pins.source.id+' → '+Object.values(pins.targets).map(pin=>pin.id).join(', ');
  }
  const current=status(task);
  const statusKey=taskStatusKey(task);
  renderTaskProgress(progress,task,statusKey);
  card.dataset.taskTone=progress.dataset.taskTone;
  renderTaskBadge(state.firstChild,statusKey);
  const s=task.status;
  const fault=s.error_code||s.worker_error_code||task.workerErrorCode||s.subscriptions?.find(sub=>sub.errorCode)?.errorCode;
  const stale=task.statusAvailable===false&&task.observedAt;
  state.children[1].textContent=stale?t('staleTaskObservation'):task.schemaReplay||statusKey==='RESUME_PENDING'?'':fault?explain(fault):'';
  state.lastChild.textContent=!task.schemaReplay&&statusKey!=='RESUME_PENDING'&&['SNAPSHOT_DONE','ERROR','START_BLOCKED'].includes(current)&&task.workerSlotOccupied===false?t('taskSlotReleased'):'';
}
function renderTaskList(){
 const list=$('task-list'),tasks=latest.tasks;
 $('task-list-columns').classList.toggle('hidden',!tasks.length);
 if(!tasks.length){
  const empty=text('div','','empty'),emptyKey=filteredTasks()?'noTaskMatch':(Array.isArray(session?.taskScope)||Array.isArray(session?.nodeScope))?'noGrantedTasks':'emptyTitle';
  const helpKey=emptyKey==='emptyTitle'?'emptyHelp':emptyKey+'Help';
  empty.append(text('h2',t(emptyKey)),text('p',t(helpKey)));
  const button=text('button',t('newTask'),'primary');button.disabled=!can('TASK_CREATE')&&!session?.delegatedTaskCreateAvailable;button.onclick=()=>session?.delegatedTaskCreateAvailable?openDelegatedTask():openCreate();
  empty.append(button);list.replaceChildren(empty);return;
 }
 const existing=new Map([...list.children].map(row=>[row.dataset.taskId,row]));
 tasks.forEach((task,index)=>{
  let card=existing.get(task.id);
  if(!card){
   card=text('button','','task-card');card.type='button';card.dataset.taskId=task.id;
  }
  renderTaskCard(card,task,false);
  card.onclick=()=>{
   if(task.ratisRemote&&task.statusAvailable===undefined){void openRatisTask(task.id);return;}
   clusterTaskOpenTicket++;$('cluster-task-lookup-result').textContent='';
   if(remoteTask&&remoteTask.id!==task.id){
    latest={...latest,tasks:latest.tasks.filter(row=>row.id!==remoteTask.id||!row.ratisRemote)};
    remoteTask=null;
   }
   openTaskDetail(task.id);
  };
  if(list.children[index]!==card)list.insertBefore(card,list.children[index]||null);
  existing.delete(task.id);
 });
 for(const card of existing.values())card.remove();
}
$('task-list-back').onclick=showTaskList;
function render(){
 if(session?.tenantChoices){renderTenant();return;}
 if(session?.platformOnly)renderTenantPicker(session.platformTenants??[],null);
 syncRealtime();
 window.RivomeshAudit?.render();window.RivomeshAccounts?.render();window.RivomeshConnections?.render();
 mountClusterTaskCatalog();
 const managedNavigation=session?.managedNavigation===true;
 const auditReader=auditOnly();
 $('tasks-nav').classList.toggle('hidden',auditReader);
 for(const id of ['nodes','connections','adapters','accounts','operations'])
  $(id+'-nav').classList.toggle('hidden',auditReader);
 $('audit-nav').classList.remove('hidden');
 for(const id of ['new-task','import-task'])$(id).classList.toggle('hidden',auditReader);
 $('managed-files-nav').classList.toggle('hidden',!session?.managedFilesAvailable);
 const sqlNavigation=$('query-workspace-nav');
 sqlNavigation.textContent=t('query-workspace');
 sqlNavigation.classList.toggle('hidden',!canOpenWorkspace());
 if(managedNavigation){
  for(const [id,permission] of Object.entries({tasks:'TASK_READ',adapters:'CONNECTORS_READ',audit:'AUDIT_READ',nodes:'NODE_READ'}))
   $(id+'-nav').classList.toggle('hidden',!can(permission));
  $('tasks-nav').classList.toggle('hidden',!can('TASK_READ')&&!session.delegatedTaskCreateAvailable);
  $('connections-nav').classList.toggle('hidden',!session.connectionStatusAvailable);
  $('operations-nav').classList.toggle('hidden',!can('GUIDE_READ'));
  $('accounts-nav').classList.toggle('hidden',!can('ACCOUNT_MEMBERSHIP_MANAGE'));
  $('import-task').classList.add('hidden');
  $('new-task').classList.toggle('hidden',!session.delegatedTaskCreateAvailable);
 }
 renderOwners();const global=globalTasks();document.querySelector('[data-i18n=localControl]').textContent=t(session?.ratisTaskCommands?'ratisControl':global?'globalControl':'localControl');
 $('task-filter').classList.toggle('hidden',!session);
 $('task-filter-owner').classList.toggle('hidden',!global);
 const paged=global||Boolean(latest.next)||taskHistory.length>0;
 for(const [key,pageLabel]of [['running',paged?'pageRunning':'running'],['attention',paged?'pageAttention':'attention'],['pendingTransactions',paged?'pagePending':'pendingTransactions']])document.querySelector('[data-i18n='+key+']').textContent=t(pageLabel);
 $('task-pagination').classList.toggle('hidden',!session||!paged);
 $('tasks-first').disabled=taskLoading||!taskHistory.length;$('tasks-previous').disabled=taskLoading||!taskHistory.length;$('tasks-next').disabled=taskLoading||!latest.next;
 $('task-page-status').textContent=t('listPage').replace('{page}',taskHistory.length+1).replace('{count}',latest.tasks.length);
 $('operations-nav').disabled=!session;
 $('system-settings-nav').classList.toggle('hidden',!can('ACCOUNT_ADMIN')&&!can('SESSION_POLICY_MANAGE')&&!can('SESSION_REVOKE_ALL'));
 window.RivomeshSystemSettings?.render();
 syncSessionVisibility();
 $('nodes-nav').disabled=!can('ACCOUNT_ADMIN')&&!can('NODE_READ');$('new-task').disabled=!can('TASK_CREATE')&&!session?.delegatedTaskCreateAvailable;$('import-task').disabled=!can('TASK_CREATE');$('session-info').textContent=session?(session.displayName??session.id)+' · '+t('ROLE_'+session.role)+(Array.isArray(session.taskScope)?' · '+t('taskScope')+' '+session.taskScope.length:'')+(Array.isArray(session.nodeScope)?' · '+t('nodeScope')+' '+session.nodeScope.length:''):'';$('session-info').title=[Array.isArray(session?.taskScope)?session.taskScope.join(', '):'',Array.isArray(session?.nodeScope)?t('nodeScope')+': '+session.nodeScope.join(', '):''].filter(Boolean).join(' | ');
 renderTaskCounts(latest.tasks,latest.total);
 if(!latest.tasks.some(task=>task.id===selected)){
  selected=latest.tasks[0]?.id||'';selectedDestination='';taskDetailOpen=false;
 }
 renderTaskList();updateTaskPage();
 const task=latest.tasks.find(x=>x.id===selected),detail=$('task-detail');
 const restoreFocus=window.RivomeshValidation?.rememberFocus?.(detail,task?.id)
  ||window.RivomeshHandoff?.rememberFocus(detail,task?.id)
  ||window.RivomeshRecovery?.rememberReceiptFocus?.(detail,task?.id);
 renderDetail(task);restoreFocus?.();window.RivomeshHandoff?.sync();
 window.RivomeshEditor?.refreshState();const invalid=$('invalid-configs');invalid.replaceChildren();invalid.classList.toggle('hidden',!latest.invalidConfigs.length);if(latest.invalidConfigs.length){invalid.append(text('h2',t('invalid')));latest.invalidConfigs.forEach(x=>invalid.append(text('p',x.file+' · '+explain(x.code),'error')));}
}
Object.assign(messages.zh,{
 SOURCE_ADAPTER_UNAVAILABLE:'该源类型尚未开放。',
 SOURCE_VERSION_PROFILE_INVALID:'请输入主版本和次版本，可加补丁号。'});
Object.assign(messages.en,{
 SOURCE_ADAPTER_UNAVAILABLE:'This source type is unavailable.',
 SOURCE_VERSION_PROFILE_INVALID:'Enter the major and minor version, with an optional patch number.'});
messages.zh.captureLsn='已采集 LSN';messages.en.captureLsn='Captured LSN';
messages.zh.captureScn='已采集 SCN';messages.en.captureScn='Captured SCN';
Object.assign(messages.zh,{ownerControlLease:'执行节点控制租约',captureLease:'采集租约',lease_CLAIMED:'已持有',lease_EXPIRED:'已过期',lease_UNCLAIMED:'未持有',lease_UNKNOWN:'未知'});
Object.assign(messages.en,{ownerControlLease:'Execution node control lease',captureLease:'Capture lease',lease_CLAIMED:'Claimed',lease_EXPIRED:'Expired',lease_UNCLAIMED:'Unclaimed',lease_UNKNOWN:'Unknown'});

const pipelineFaultStages=new Set(['SOURCE_CONNECT','SOURCE_DISCOVERY','SOURCE_READ','SOURCE_DECODE',
 'SOURCE_SNAPSHOT','DDL','NORMALIZE','JOURNAL_STORAGE','JOURNAL_ACK']);
let captureRecoveryDialog;
function closeCaptureRecovery(){
 if(!captureRecoveryDialog)return;
 const dialog=captureRecoveryDialog;captureRecoveryDialog=null;
 dialog.close();dialog.remove();
}
Object.assign(messages.zh,{decodeBoundary:'原生 binlog 事务边界',decodeBoundaryScope:'仅核对到提交标记及受影响表，仍需原始事件内容才能审阅跳过。',retainCapture:'留存原始事务',capture_retain:'留存源证据',CAPTURE_EVIDENCE_RETAINED:'已留存原始源事务'});
Object.assign(messages.en,{decodeBoundary:'Native binlog transaction boundary',decodeBoundaryScope:'The commit marker and affected tables are available. Reviewing a skip still requires the original event contents.',retainCapture:'Retain original transaction',capture_retain:'Retain source evidence',CAPTURE_EVIDENCE_RETAINED:'Original source transaction retained'});
Object.assign(messages.zh,{
 reviewCaptureExclusion:'审阅源事务跳过',capture_exclude:'源事务跳过',submitCaptureExclusion:'批准跳过并保持暂停',
 captureExclusionImpact:'跳过后，这笔事务的变更不会写入以下目标。请补齐数据并核对共同点后再接管。',
 captureExclusionAgreement:'我已核对这些表和目标，并接受这笔事务暂不投递。',
 captureExclusionReason:'跳过原因（至少 8 字）',
 CAPTURE_TRANSACTION_EXCLUDED:'源事务已跳过，任务仍暂停',CAPTURE_EXCLUSION_PROFILE_UNSUPPORTED:'当前表或目标类型需要人工重建方案。',
 CAPTURE_EXCLUSION_APPROVAL_REQUIRED:'请选择风险确认并填写跳过原因。',
 CAPTURE_EXCLUSION_APPROVAL_STALE:'审阅内容已变更，请刷新并重新留存证据。',
 CAPTURE_EXCLUSION_BOUNDARY_UNAVAILABLE:'源日志中无法重新验证该事务，请恢复原日志。',
 CAPTURE_EXCLUSION_ARCHIVE_REQUIRED:'请先留存原始事务。',
 SCHEMA_REPLAY_IN_PROGRESS:'正在自动核对结构变更，任务会在核对通过后继续。请稍后刷新，无需手动恢复。',
 sourceExclusionOpen:'任务存在未补核的源事务缺口。接管前请检查受影响表并补齐数据。',
 firstSourceExclusion:'首次源事务跳过在此序号之后',viewCaptureExclusions:'查看源事务缺口',captureExclusionsNext:'下一页源事务缺口'
});
Object.assign(messages.en,{
 reviewCaptureExclusion:'Review source transaction skip',capture_exclude:'Skip source transaction',submitCaptureExclusion:'Approve skip and keep paused',
 captureExclusionImpact:'The following destinations will miss the changes in this transaction. Repair and verify the data before cutover.',
 captureExclusionAgreement:'I reviewed these tables and destinations and accept that this transaction will be omitted.',
 captureExclusionReason:'Reason for the skip (at least 8 characters)',
 CAPTURE_TRANSACTION_EXCLUDED:'Source transaction skipped. The task remains paused.',
 CAPTURE_EXCLUSION_PROFILE_UNSUPPORTED:'These table or destination types need a rebuild plan.',
 CAPTURE_EXCLUSION_APPROVAL_REQUIRED:'Confirm the impact and enter a reason.',
 CAPTURE_EXCLUSION_APPROVAL_STALE:'The reviewed evidence changed. Refresh and retain the evidence again.',
 CAPTURE_EXCLUSION_BOUNDARY_UNAVAILABLE:'The transaction could not be verified in the source logs. Recover the original log.',
 CAPTURE_EXCLUSION_ARCHIVE_REQUIRED:'Retain the original transaction first.',
 SCHEMA_REPLAY_IN_PROGRESS:'Automatic schema verification is in progress. The task will resume after verification. Refresh later without manually resuming.',
 sourceExclusionOpen:'This pipeline has an unreconciled source gap. Review and repair affected tables before cutover.',
 firstSourceExclusion:'First source transaction skip after sequence',viewCaptureExclusions:'View source gaps',captureExclusionsNext:'Next source gaps'
});
Object.assign(messages.zh,{
 schemaDriftScope:'当前源目录与日志中记录的结构对比。当前目录可能包含后续 DDL。',
 ddlUniqueIndex:'唯一索引',ddlOrdinaryIndex:'普通索引',schemaDriftCount:'变化的表',schemaDriftLimited:'仅显示前 64 张变化表。',
 schemaDriftNew:'新增表',schemaDriftMissing:'当前目录缺少',schemaDriftChanged:'结构变化',
 schemaDriftAdded:'新增列',schemaDriftRemoved:'移除列',schemaDriftModified:'修改列',
 schemaDriftIdentity:'行身份键已变化',schemaDriftOrder:'已有列的相对顺序已变化',schemaDriftIndexes:'源目录索引定义已变化',schemaDriftSame:'当前目录未见结构差异。',
 schemaDriftNoHistory:'日志中没有可用于对比的结构记录。',schemaDriftUnavailable:'当前无法核对结构差异。'});
Object.assign(messages.en,{
 schemaDriftScope:'The current source catalog is compared with recorded journal schemas. It can include later DDL.',
 ddlUniqueIndex:'Unique index',ddlOrdinaryIndex:'Ordinary index',schemaDriftCount:'Changed tables',schemaDriftLimited:'Showing the first 64 changed tables.',
 schemaDriftNew:'New table',schemaDriftMissing:'Missing from current catalog',schemaDriftChanged:'Changed definition',
 schemaDriftAdded:'Added columns',schemaDriftRemoved:'Removed columns',schemaDriftModified:'Modified columns',
 schemaDriftIdentity:'Row identity changed',schemaDriftOrder:'Existing column order changed',schemaDriftIndexes:'Source index definitions changed',schemaDriftSame:'The current catalog has no visible structural differences.',
 schemaDriftNoHistory:'The journal has no recorded schema to compare.',schemaDriftUnavailable:'Schema differences are currently unavailable.'});
function showSourceSchemaDrift(content,review){
 const titles=Object.assign({},...Object.values(legacyJdbcProfiles).map(profile=>profile.schemaDrift));
 if(!Object.hasOwn(titles,review?.scope))return;
 const title=titles[review.scope];
 const section=text('section','','callout');
 section.append(text('h3',t(title)),text('p',t('schemaDriftScope')));
 if(review.state==='CHANGES_VISIBLE'){
  const tableLabels={TABLE_ADDED:'schemaDriftNew',TABLE_MISSING:'schemaDriftMissing',TABLE_CHANGED:'schemaDriftChanged'};
  const tables=text('ul');
  section.append(text('p',t('schemaDriftCount')+' · '+review.changedTables),tables);
  for(const row of review.tables.slice(0,64)){
   const detail=text('li',row.database+'.'+row.table+' · '+t(tableLabels[row.change]));
   const columns=text('ul');
   for(const [key,label] of [['added','schemaDriftAdded'],['removed','schemaDriftRemoved'],['modified','schemaDriftModified']]){
    const count=row.columns[key+'Count'];
    if(count>0)columns.append(text('li',t(label)+' ('+count+') · '+row.columns[key].slice(0,32).join(', ')));
   }
   if(row.identityChanged)columns.append(text('li',t('schemaDriftIdentity')));
   if(row.columnOrderChanged)columns.append(text('li',t('schemaDriftOrder')));
   if(row.indexesChanged)columns.append(text('li',t('schemaDriftIndexes')));
   if(columns.children.length)detail.append(columns);
   tables.append(detail);
  }
  if(review.detailsLimited)section.append(text('p',t('schemaDriftLimited')));
 }else{
  const labels={NO_VISIBLE_CHANGE:'schemaDriftSame',NO_JOURNAL_SCHEMA:'schemaDriftNoHistory',UNAVAILABLE:'schemaDriftUnavailable'};
  section.append(text('p',t(labels[review.state]||'schemaDriftUnavailable')));
 }
 content.append(section);
}
function archivedColumnType(column,profile){
 return column[profile.typeField]??'NUMBER('+column.precision+','+column.scale+')';
}
function showArchivedDdlEvent(content,report){
 const profile=Object.values(legacyJdbcProfiles).map(product=>product.archiveEvidence).find(spec=>spec&&report[spec.entry]);
 if(!profile)return;
 const review=report[profile.entry],operation=report[profile.operation];
 const section=text('section','','callout');
 section.append(text('h3',t(profile.title)));
 if(review.state==='OBSERVED'&&review.event){
  const event=review.event;
  section.append(text('p',`${profile.unit} ${event.eventScn} · ${event.kind} · ${event.recordSetId} / ${event.statementSequence}`),
   text('p',t(profile.window)+` · [${event.archiveStartScn}, ${event.archiveEndScnExclusive})`),
   text('code',review.fingerprint),
   text('p',t(profile.digest)+' · '+event.decodedSqlSha256));
  if(operation?.state==='MATCHED'&&profile.operationKinds.includes(operation.kind)){
   section.append(text('p',t(profile.match)+' · '+operation.owner+'.'+operation.table+'.'+operation.column
    +' '+archivedColumnType(operation,profile)));
  }else if(operation?.state==='UNAVAILABLE'){
   section.append(text('p',t(profile.operationUnavailable)),text('code',operation.code||''));
  }
 }else{
  section.append(text('p',t(profile.entryUnavailable)),text('code',review.code||''));
 }
 content.append(section);
}
function presentDdlDestinations(destinations){
 return Object.entries(destinations).map(([id,target])=>{
  const index=target.index;
  const projection=index?' · '+t(index.unique?'ddlUniqueIndex':'ddlOrdinaryIndex')+' '+index.targetName
   +(target.renamedIndex?' → '+target.renamedIndex.targetName:''):'';
  return id+' · '+target.relation+projection;
 });
}
function renderArchivedDdlPlan(plan,profile,{t}){
 if(!plan.destinations||!/^[1-9][0-9]{0,19}$/.test(plan.eventScn)||!/^[1-9][0-9]{0,19}$/.test(plan.closedScn)
    ||BigInt(plan.eventScn)>BigInt(plan.closedScn))return null;
 return {
  title:plan.owner+'.'+plan.table+' · '+plan.column+' '+archivedColumnType(plan,profile),
  position:profile.unit+' '+plan.eventScn+' · '+t(profile.end)+' '+plan.closedScn,
  destinations:presentDdlDestinations(plan.destinations)
 };
}
function showDdlApproval(content,dialog,task,report){
 const profiles=Object.values(legacyJdbcProfiles).map(profile=>profile.ddlReview).filter(Boolean);
 const profile=['TRUNCATE','ARCHIVED_COLUMN','DECODED','TRANSACTION']
  .map(kind=>profiles.find(candidate=>candidate.kind===kind&&report[candidate.availability])).find(Boolean);
 if(!profile||!(session?.tenantChoices?tenantAdministrator():can('TASK_CONFIG'))||task.operations?.some(op=>op.status==='PENDING')
    ||!Number.isSafeInteger(report.errorGeneration)||!task.revision)return;
 const renderPlan=ddlReviewPlans[profile.kind]||(profile.kind==='ARCHIVED_COLUMN'?renderArchivedDdlPlan:null);
 if(!renderPlan)return;
 const section=text('section','','callout'),review=text('button',t(profile.review),'quiet'),details=text('div');
 const endpoint='/tasks/'+encodeURIComponent(task.id)+'/'+profile.endpoint+'/';
 const scope={expectedRevision:task.revision,failureGeneration:report.errorGeneration};
 const headers={'Content-Type':'application/json'};
 section.append(review,details);
 review.onclick=async()=>{
  review.disabled=true;
  details.replaceChildren(text('p',t('pending')));
  try{
   const background=!!(session?.tenantChoices&&profile.kind==='DECODED');
   const options={method:'POST',headers:background?{...headers,Prefer:'respond-async'}:headers,body:JSON.stringify(scope)};
   const started=Date.now(),page=tenantPage;
   let response=await resourceApi(endpoint+'review',options);
   while(background&&response.reviewPending){
    if(captureRecoveryDialog!==dialog||page!==tenantPage)return;
    details.replaceChildren(text('p',t('gaussReviewRunning')+' · '+Math.floor((Date.now()-started)/1000)+' s'));
    await new Promise(resolve=>setTimeout(resolve,1500));
    if(captureRecoveryDialog!==dialog||page!==tenantPage)return;
    response=await resourceApi(endpoint+'review',options);
   }
   const {plan,sha256,commitInProgress}=response;
   if(captureRecoveryDialog!==dialog)return;
   if(plan?.failureGeneration!==scope.failureGeneration||!(/^[0-9a-f]{64}$/).test(sha256))
    throw new Error(t(profile.planChanged||'SOURCE_DDL_REVIEW_UNAVAILABLE'));
   const presentation=renderPlan(plan,profile,{t,presentDdlDestinations});
   if(!presentation)throw new Error(t(profile.planChanged||'SOURCE_DDL_REVIEW_UNAVAILABLE'));
   const destinations=text('ul');
   for(const destination of presentation.destinations)destinations.append(text('li',destination));
   const agree=document.createElement('input'),label=text('label');
   const apply=text('button',t(profile.apply),'primary');
   agree.type='checkbox';
   label.append(agree,document.createTextNode(t(profile.confirm)));
   apply.disabled=true;
   agree.onchange=()=>{apply.disabled=!agree.checked;};
   const uuid=requestId().slice(3).replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/,'$1-$2-$3-$4-$5');
   apply.onclick=async()=>{
    if(!agree.checked)return;
    apply.disabled=true;agree.disabled=true;
    try{
     await resourceApi(endpoint+profile.approval,{method:'POST',headers:{...headers,'X-Request-ID':uuid},
      body:JSON.stringify({...scope,approvedSha256:sha256})});
     if(captureRecoveryDialog!==dialog)return;
     closeCaptureRecovery();
     notify(t('accepted'));
     if(session?.tenantChoices)await loadTenantTasks(tenantPage);else await refresh();
    }catch(error){if(captureRecoveryDialog===dialog){notify(error.message);agree.disabled=false;apply.disabled=!agree.checked;}}
   };
   details.replaceChildren(text('p',presentation.title),text('p',presentation.position),
    ...(presentation.notes||[]).map(note=>text('p',note)),destinations,text('code',sha256),label,apply);
   if(commitInProgress)details.prepend(text('p',t(presentation.pending||'pending'),'warning'));
  }catch(error){
   if(captureRecoveryDialog===dialog){details.replaceChildren(text('p',error.message,'warning'));review.disabled=false;}
  }
 };
 content.append(section);
}
async function openCaptureRecovery(task,live=false){
 closeCaptureRecovery();
 const dialog=text('dialog','','failure-review-dialog'),content=text('section'),close=text('button',t('closeFailureEvidence'));
 captureRecoveryDialog=dialog;dialog.setAttribute('aria-label',t('reviewSource'));
 close.onclick=()=>closeCaptureRecovery();
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeCaptureRecovery();});
 layoutDialog(dialog,text('h2',t('reviewSource')),close,[content]);
 content.append(text('p',t('pending')));document.body.append(dialog);showManagedDialog(dialog);
 try{
  const report=await resourceApi('/tasks/'+encodeURIComponent(task.id)+'/capture-recovery',
   session?.tenantChoices&&!live?{headers:{Prefer:'return=minimal'}}:{});
  if(captureRecoveryDialog!==dialog)return;
  const steps=text('ul');
  for(const action of report.actions)steps.append(text('li',t(action)));
  content.replaceChildren(text('p',t('sourceAdmission')+' · '+explain(report.sourceAdmission)),
   text('p',t('affectedSubscriptions')+' · '+report.affectedSubscriptions.join(', ')));
  if(report.sourceAdmission==='GAUSSDB_SOURCE_PROBE_DEFERRED'){
   const inspect=text('button',t('gaussLiveProbe'),'quiet');
   inspect.onclick=()=>openCaptureRecovery(task,true);
   content.append(inspect);
  }
  const views=Object.values(sourceRecoveryViews);
  if(!views.some(view=>view.hasPositionGuidance?.(report)))content.prepend(text('p',t('UNPROVEN_SOURCE_RANGE')));
  const context={text,t,explain,can:key=>key==='TASK_CONFIG'?canManageCapture():can(key),api:resourceApi,layoutDialog,showManagedDialog,requestId,renderMappingPreview,
   closeCaptureRecovery,openCaptureExclusion,appendDiagnosticSourceColumn,
   setDialog:next=>{captureRecoveryDialog=next;},isCurrent:current=>captureRecoveryDialog===current,
   async taskCreated(result){
    selected=result.id||result.taskId;
    closeCaptureRecovery();clearTaskPages();notifyPlacement(result);await refresh();
   },
   recheck:()=>openCaptureRecovery(latest?.tasks.find(item=>item.id===task.id)||task)};
  const hasProtocol=views.map(view=>view.recoveryActions?.(content,task,report,context)).some(Boolean);
  if(!hasProtocol&&report.phase==='SOURCE_CONNECT')content.append(sourceConnectionObservation(report));
  for(const view of views)view.recoveryDetails?.(content,task,report,context);
  showSourceSchemaDrift(content,report.schemaDrift);
  showArchivedDdlEvent(content,report);
  for(const view of Object.values(sourceRecoveryViews))view.review(content,report,{text,t,explain});
  showDdlApproval(content,dialog,task,report);
  const boundary=report.nextTransactionHeaders;
  if(boundary?.scope==='BINLOG_HEADERS_ONLY'){
   const evidence=text('section','','callout');
   evidence.append(text('strong',t('decodeBoundary')),text('p',t('decodeBoundaryScope')),
    text('p',boundary.transactionId),text('p',`${boundary.logFile} · ${boundary.startOffset}–${boundary.endOffset}`),
    text('p',boundary.tables.join(', ')));
   if(canManageCapture()&&task.captureLeaseState!=='CLAIMED'&&Number.isSafeInteger(report.errorGeneration)
      &&report.errorGeneration>=0&&/^[a-f0-9]{64}$/.test(boundary.boundaryHash||'')){
    const retain=text('button',t('retainCapture'),'quiet'),request=requestId();
    retain.onclick=async()=>{
     retain.disabled=true;
     try{
      await resourceApi('/tasks/'+encodeURIComponent(task.id)+'/actions',{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':request},
       body:JSON.stringify({action:'CAPTURE_RETAIN',expectedRevision:task.revision,errorCount:report.errorGeneration,boundaryHash:boundary.boundaryHash})});
      closeCaptureRecovery();notify(t('accepted'));await (tenantAdministrator()?loadTenantTasks(tenantPage):refresh());
     }catch(error){notify(error.message);retain.disabled=false;}
    };
    evidence.append(retain);
   }
   content.append(evidence);
  }
  content.append(steps);
 }catch(error){content.replaceChildren(text('p',error.message,'callout warning'));}
}
function openCaptureExclusion(task,plan){
 closeCaptureRecovery();
 const dialog=text('dialog','','failure-review-dialog'),impact=text('ul'),reason=document.createElement('textarea');
 const review=Object.values(sourceRecoveryViews).map(view=>view.exclusionReview?.(plan,{text,t})).find(Boolean);
 const title=t(review?.title||'reviewCaptureExclusion');
 const agreement=document.createElement('input'),submit=text('button',t(review?.submit||'submitCaptureExclusion'),'danger');
 const close=text('button',t('closeFailureEvidence'),'quiet'),request=requestId();
 captureRecoveryDialog=dialog;
 dialog.setAttribute('aria-label',title);
 appendExclusionImpact(impact,plan.affectedSubscriptions);
 reason.maxLength=1000;
 agreement.type='checkbox';
 const reasonLabel=text('label',t('captureExclusionReason')),agreementLabel=text('label');
 reasonLabel.append(reason);
 agreementLabel.append(agreement,text('span',t(review?.agreement||'captureExclusionAgreement')));
 const update=()=>{submit.disabled=!agreement.checked||reason.value.trim().length<8;};
 reason.oninput=update;agreement.onchange=update;update();
 close.onclick=()=>closeCaptureRecovery();
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeCaptureRecovery();});
 submit.onclick=async()=>{
  submit.disabled=true;
  try{
   await resourceApi('/tasks/'+encodeURIComponent(task.id)+'/actions',{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':request},
    body:JSON.stringify({action:'CAPTURE_EXCLUDE',expectedRevision:task.revision,errorCount:plan.errorGeneration,
     captureExclusion:{scope:plan.scope,planHash:plan.planHash,archiveSha256:plan.archiveSha256,boundaryHash:plan.boundaryHash,
      ...review?.fields,acceptDataLoss:agreement.checked,reason:reason.value.trim()}})});
   closeCaptureRecovery();notify(t('accepted'));await (tenantAdministrator()?loadTenantTasks(tenantPage):refresh());
  }catch(error){notify(error.message);update();}
 };
 const actions=text('div');actions.append(submit);
 const explanation=review?.explanation||[text('p',plan.transactionId),text('p',t('captureExclusionImpact'))];
 layoutDialog(dialog,text('h2',title),close,[...explanation,impact,reasonLabel,agreementLabel],actions);
 document.body.append(dialog);showManagedDialog(dialog);
}
function appendExclusionImpact(parent,subscriptions){
 const labels=Array.isArray(subscriptions)?subscriptions:
  Object.entries(subscriptions).map(([target,tables])=>target+' · '+tables.join(', '));
 for(const label of labels)parent.append(text('li',label));
}
async function openCaptureExclusions(task){
 closeCaptureRecovery();
 const dialog=text('dialog','','failure-review-dialog'),content=text('section');
 const close=text('button',t('closeFailureEvidence'),'quiet');
 captureRecoveryDialog=dialog;dialog.setAttribute('aria-label',t('viewCaptureExclusions'));
 close.onclick=()=>closeCaptureRecovery();
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeCaptureRecovery();});
 layoutDialog(dialog,text('h2',t('viewCaptureExclusions')),close,[content]);
 document.body.append(dialog);showManagedDialog(dialog);
 async function load(after=''){
  content.replaceChildren(text('p',t('pending')));
  try{
   const page=await resourceApi('/tasks/'+encodeURIComponent(task.id)+'/capture-exclusions?limit=20'
    +(after?'&after='+encodeURIComponent(after):''));
   if(captureRecoveryDialog!==dialog)return;
   content.replaceChildren();
   for(const gap of page.exclusions){
    const record=text('article','','callout'),impact=text('ul');
    appendExclusionImpact(impact,gap.affectedSubscriptions);
    const history=Object.values(sourceRecoveryViews).map(view=>view.exclusionHistory?.(gap,{text,t})).find(Boolean);
    record.append(text('strong',history?.title||gap.transactionId),text('p',gap.reason),impact);
    if(history?.details)record.append(history.details);
    content.append(record);
   }
   if(page.nextCursor){
    const next=text('button',t('captureExclusionsNext'),'quiet');
    next.onclick=()=>load(page.nextCursor);content.append(next);
   }
  }catch(error){if(captureRecoveryDialog===dialog)content.replaceChildren(text('p',error.message,'callout warning'));}
 }
 await load();
}
Object.assign(messages.zh,{
 workerDiagnostics:'诊断记录',diagnosticsRefresh:'刷新记录',diagnosticsClose:'关闭',diagnosticsDownload:'下载诊断日志',
 START_BLOCKED:'启动受阻',WORKER_CAPACITY_WAIT:'等待资源',
 diagnosticsStartBlockedHelp:'控制器已停止自动重试。处理下方提示后，重新检查连接和对象，再启动任务。',
 diagnosticsCapacityHelp:'本节点的 Worker 运行槽位已用完。现有任务释放槽位后，控制器会再次尝试启动。',
 diagnosticsCapacityCounts:'可用 Worker 槽位',
 diagnosticsSchedulingHelp:'启动请求已提交，正在等待控制器调度。可刷新记录查看后续 Worker 事件。',
 diagnosticsRetryAt:'下一次可重试时间',
 diagnosticsRetryHelp:'Worker 启动或运行失败，控制器将在退避结束后重试。请查看下方失败代码。',
 diagnosticsCrashLoopHelp:'多次启动失败，自动重试已停止。请查看失败记录，排除原因后再手动启动。',
 diagnosticsNoWorkerEvents:'当前筛选范围没有 Worker 事件。',
 diagnosticsCapture:'任务与采集',diagnosticsScope:'查看范围',
 diagnosticsTimeline:'任务时间线',diagnosticsSubmitted:'已提交',diagnosticsAccepted:'已受理',
 diagnosticsTaskCreated:'任务已创建',diagnosticsExitCode:'退出码',diagnosticsDetails:'详情',
 diagnosticsRemedy:'处理方法',diagnosticsErrorCode:'错误码',diagnosticsEventId:'事件 ID',
 diagnosticsEventTime:'事件时间（UTC）',diagnosticsOperator:'操作人',diagnosticsDestination:'同步目标',
 diagnosticsCauseUnavailable:'这条记录只保存了故障阶段或状态，具体原因未记录。',
 diagnosticsConnectCheck:'在任务上运行「检查连接与对象」，核对执行节点到源库的网络、源库状态和任务绑定的源端连接。',
 diagnosticsTargetCheck:'检查目标连接、目标对象权限和最近的提交回执。',
 diagnosticsWorkerCheck:'在执行节点检查 Worker 的部署日志和可用资源。',
 diagnosticsRetryReasonUnavailable:'这次重试的具体原因未记录。',
 diagnosticsRetryDelay:'退避时长',
 diagnosticsLeaseCheck:'如果持续重试，请核对任务的执行节点及是否有旧 Worker 仍占用日志租约。',
 diagnosticsPauseCheck:'需要继续同步时，请在任务详情中恢复任务。',
 LOCAL_JOURNAL_CHECKPOINT_DAMAGED:'本地同步日志中的采集断点无法读取。',
 LOCAL_JOURNAL_RECOVERY_UNVERIFIED:'无法同时确认源端复制槽、本地日志和目标回执的恢复边界。请保留日志和专用槽，核对最后一笔已提交事务。',
 diagnostic_JOURNAL_CHECKPOINT_RECOVERED:'已自动恢复采集断点',
 diagnosticsCheckpointRecoveredDetail:'已备份本地日志，并根据源端复制槽和目标回执恢复断点。Worker 将从恢复位置继续采集。',
 JOURNAL_BUSY:'同步日志的执行租约被占用，Worker 会在退避后重新申请。',
 JOURNAL_LEASE_LOST:'Worker 失去了同步日志的执行租约，正在重新申请。',
 PIPELINE_PAUSED:'任务处于持久暂停状态，Worker 正在等待恢复。',
 diagnosticsRestartedDetail:'控制器正在启动新的 Worker 进程。重新就绪和启动失败都会记录在这里。',
 diagnosticsReadyDetail:'Worker 已完成启动或重连，并进入采集循环。同步进度可在任务详情查看。',
 diagnosticsJournalDetail:'持久日志空间达到限制。检查日志存储容量和目标积压。',
 diagnosticsJournalClearedDetail:'持久日志已恢复接收事务。',
 diagnosticsTargetClearedDetail:'目标的自动重试已结束。',
 diagnosticsReadLog:'读取源端日志',diagnosticsDecodeLog:'解码源端日志',
 diagnosticsReadLogHelp:'检查源端连接及日志保留范围，保留当前采集位点。',
 diagnosticsDecodeLogHelp:'核对源端日志格式和行镜像，保留失败位点以便复核。',
 SOURCE_CONNECTION_UNAVAILABLE:'执行节点与源数据库的连接未能建立或已中断。检查网络、源库主节点和连接入口。',
 SOURCE_CONNECTION_TIMEOUT:'源库连接或连接检查超时。检查执行节点到源库的网络延迟和数据库负载。',
 SOURCE_QUERY_INTERRUPTED:'源数据库取消了连接检查查询。检查数据库语句超时和查询运行时间。',
 SOURCE_CONNECTION_PERMISSION_DENIED:'源端账号缺少连接检查所需权限。使用任务绑定的账号执行检查，并让 DBA 核对被拒绝的对象权限。',
 SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN:'源表结构已变化。核对故障表和采集位点，再审阅结构变更方案。',
 BEFORE_IMAGE_OCCURRENCE_MISSING:'日志中的旧行与已记录的无主键行身份无法匹配。核对全量基线和变更日志。',
 TARGET_PREPARE_ERROR:'准备目标表或回执结构失败。检查目标对象和账号权限。',
 TARGET_WRITE_FAILED:'写入目标失败。检查目标账号权限、约束和提交回执。',
 diagnostic_WORKER_EXITED:'执行进程异常退出',diagnostic_WORKER_START_FAILED:'执行进程启动失败',
 diagnostic_WORKER_RESTARTING:'正在自动重启执行进程',
 diagnosticsFailureContexts:'近期故障细节',diagnosticsSourceColumn:'源端列',diagnosticsColumnType:'源端数据类型',
 diagnosticsDecodedType:'解码数据类型',diagnosticsTypeOid:'类型 OID',diagnosticsException:'异常与代码位置',
 diagnosticsOriginalColumnFailure:'旧版报错列（按当前目录复核）',
 diagnosticsSourceCatalogRechecked:'使用当前版本只读验证了同步范围内的源表结构。',

 diagnosticsPhaseFilter:'采集故障阶段',diagnosticsEventFilter:'目标事件',diagnosticsAll:'全部',
 diagnosticsSince:'起始时间（可选）',diagnosticsObservedAt:'日志读取时间',
 diagnosticsEmpty:'暂无诊断记录',diagnosticsOlder:'查看更早记录',
 DIAGNOSTICS_CURSOR_EXPIRED:'这页记录已轮换，请重新打开诊断。',
 DIAGNOSTICS_RATE_LIMITED:'该 Agent 的诊断读取繁忙，请等一秒再试。',
 DIAGNOSTICS_TARGET_UNKNOWN:'当前配置中没有这个目标，请刷新任务后重试。',
 diagnostic_CAPTURE_READY:'采集已启动',diagnostic_CAPTURE_FAILURE:'采集失败',diagnostic_RETRY:'准备重试',
 diagnostic_BACKPRESSURE:'日志空间受限',diagnostic_BACKPRESSURE_CLEARED:'日志空间已恢复',
 diagnostic_TARGET_PAUSED:'目标因故障暂停',diagnostic_TARGET_RETRYING:'目标正在重试',
 diagnostic_TARGET_RETRY_CLEARED:'目标重试已结束'
});
Object.assign(messages.en,{
 workerDiagnostics:'Diagnostics',diagnosticsRefresh:'Refresh events',diagnosticsClose:'Close',diagnosticsDownload:'Download diagnostics',
 START_BLOCKED:'Start blocked',WORKER_CAPACITY_WAIT:'Waiting for capacity',
 diagnosticsStartBlockedHelp:'The controller stopped automatic retries. Resolve the issue below, check the connections and objects, then start the task.',
 diagnosticsCapacityHelp:'All local Worker slots are in use. The controller will try to start the pipeline again when a slot becomes available.',
 diagnosticsCapacityCounts:'Available Worker slots',
 diagnosticsSchedulingHelp:'The controller has accepted the start request and is scheduling it. Refresh events to see subsequent Worker activity.',
 diagnosticsRetryAt:'Earliest retry time',
 diagnosticsRetryHelp:'The Worker failed to start or run. The controller retries after the backoff period. See the failure code below.',
 diagnosticsCrashLoopHelp:'Automatic retries stopped after repeated failures. Review the failure events and resolve the cause before starting again.',
 diagnosticsNoWorkerEvents:'There are no Worker events in this view.',
 diagnosticsCapture:'Task and capture',diagnosticsScope:'View events for',
 diagnosticsTimeline:'Task timeline',diagnosticsSubmitted:'Submitted',diagnosticsAccepted:'Accepted',
 diagnosticsTaskCreated:'Pipeline created',diagnosticsExitCode:'Exit code',diagnosticsDetails:'Details',
 diagnosticsRemedy:'What to check',diagnosticsErrorCode:'Error code',diagnosticsEventId:'Event ID',
 diagnosticsEventTime:'Event time (UTC)',diagnosticsOperator:'Actor',diagnosticsDestination:'Destination',
 diagnosticsCauseUnavailable:'This event recorded only a phase or status. A specific cause was not recorded.',
 diagnosticsConnectCheck:'Run Check connections and objects. Verify network access from the execution node, database availability, and the task’s source connection.',
 diagnosticsTargetCheck:'Check the destination connection, object permissions, and latest commit receipt.',
 diagnosticsWorkerCheck:'Check the Worker deployment logs and available resources on the execution node.',
 diagnosticsRetryReasonUnavailable:'This retry did not record a specific cause.',
 diagnosticsRetryDelay:'Backoff duration',
 diagnosticsLeaseCheck:'If retries continue, check the assigned node and whether a previous Worker still holds the journal lease.',
 diagnosticsPauseCheck:'To continue synchronization, resume the task from its details.',
 LOCAL_JOURNAL_CHECKPOINT_DAMAGED:'The capture checkpoint in the local journal could not be read.',
 LOCAL_JOURNAL_RECOVERY_UNVERIFIED:'The source slot, local journal, and destination receipt could not be reconciled. Keep the journal and slot, and verify the last committed transaction.',
 diagnostic_JOURNAL_CHECKPOINT_RECOVERED:'Capture checkpoint recovered automatically',
 diagnosticsCheckpointRecoveredDetail:'The local journal was backed up and the checkpoint was recovered using the source slot and destination receipt. The Worker will resume from the recovered position.',
 JOURNAL_BUSY:'The journal execution lease is held. The Worker will request it again after the backoff.',
 JOURNAL_LEASE_LOST:'The Worker lost the journal execution lease and will request it again.',
 PIPELINE_PAUSED:'The task is durably paused. The Worker is waiting for it to resume.',
 diagnosticsRestartedDetail:'The controller is starting a new Worker. This timeline records readiness or startup failure.',
 diagnosticsReadyDetail:'The Worker started or reconnected and entered the capture loop. Task details show sync progress.',
 diagnosticsJournalDetail:'The journal has reached its storage limit. Check available journal space and destination backlog.',
 diagnosticsJournalClearedDetail:'The journal is accepting transactions again.',
 diagnosticsTargetClearedDetail:'Automatic destination retries have ended.',
 diagnosticsReadLog:'Read source log',diagnosticsDecodeLog:'Decode source log',
 diagnosticsReadLogHelp:'Check source connectivity and log retention. Retain the current capture position.',
 diagnosticsDecodeLogHelp:'Verify the source log format and row images. Retain the failure position for review.',
 SOURCE_CONNECTION_UNAVAILABLE:'The execution node could not establish or lost its connection to the source database. Check the network, primary, and connection endpoint.',
 SOURCE_CONNECTION_TIMEOUT:'The source connection or its readiness check timed out. Check execution-node network latency and source load.',
 SOURCE_QUERY_INTERRUPTED:'The source database cancelled a connection check query. Check statement timeouts and query duration.',
 SOURCE_CONNECTION_PERMISSION_DENIED:'The source account lacks permissions required by the connection check. Repeat the check with the task’s account and ask the DBA to verify the relevant grants.',
 SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN:'The source table schema changed. Review the affected table, capture position, and schema change plan.',
 BEFORE_IMAGE_OCCURRENCE_MISSING:'The old row from the log did not match a recorded keyless row identity. Review the snapshot baseline and change log.',
 TARGET_PREPARE_ERROR:'Preparing destination tables or receipts failed. Check destination objects and account privileges.',
 TARGET_WRITE_FAILED:'Writing to the destination failed. Check grants, constraints, and the commit receipt.',
 diagnostic_WORKER_EXITED:'Worker exited with an error',diagnostic_WORKER_START_FAILED:'Worker could not start',
 diagnostic_WORKER_RESTARTING:'Restarting Worker automatically',
 diagnosticsFailureContexts:'Recent failure details',diagnosticsSourceColumn:'Source column',diagnosticsColumnType:'Source data type',
 diagnosticsDecodedType:'Decoded data type',diagnosticsTypeOid:'Type OID',diagnosticsException:'Exception and code location',
 diagnosticsOriginalColumnFailure:'Column from the earlier failure (checked against the current catalog)',
 diagnosticsSourceCatalogRechecked:'The current version checked the source table structure with a read-only catalog query.',

 diagnosticsPhaseFilter:'Capture failure phase',diagnosticsEventFilter:'Target event',diagnosticsAll:'All',
 diagnosticsSince:'Start time (optional)',diagnosticsObservedAt:'Log read time',
 diagnosticsEmpty:'No diagnostics recorded',diagnosticsOlder:'Older events',
 DIAGNOSTICS_CURSOR_EXPIRED:'This page has rotated. Reopen diagnostics.',
 DIAGNOSTICS_RATE_LIMITED:'This Agent is busy serving diagnostics. Try again in one second.',
 DIAGNOSTICS_TARGET_UNKNOWN:'This destination is unavailable in the current configuration. Refresh the task and retry.',
 diagnostic_CAPTURE_READY:'Capture started',diagnostic_CAPTURE_FAILURE:'Capture failed',diagnostic_RETRY:'Retry scheduled',
 diagnostic_BACKPRESSURE:'Journal backpressure',diagnostic_BACKPRESSURE_CLEARED:'Journal backpressure cleared',
 diagnostic_TARGET_PAUSED:'Destination paused on failure',diagnostic_TARGET_RETRYING:'Destination retrying',
 diagnostic_TARGET_RETRY_CLEARED:'Destination retry cleared'
});
function diagnosticOperationEntries(task){
 const entries=[];
 if(task.createdAt)entries.push({at:task.createdAt,label:t('diagnosticsTaskCreated'),actor:task.createdBy});
 for(const op of task.operations||[]){
  const diagnostics=sourceRecoveryViews[task.sourceType]?.operationDiagnostics;
  if(!['CHECK','START','RESUME','STOP','PAUSE'].includes(op.action)&&op.action!==diagnostics?.action)continue;
  const action=t(op.action.toLowerCase()),at=op.finishedAt||op.createdAt;
  if(op.createdAt&&(op.finishedAt||op.status==='PENDING'))
   entries.push({at:op.createdAt,label:action,state:'diagnosticsSubmitted',actor:op.actorId});
  if(at&&op.status!=='PENDING'){
   const state=op.status==='SUCCEEDED'&&(['START_REQUESTED','RESUME_REQUESTED'].includes(op.code)||op.code===diagnostics?.acceptedCode)
    ?'diagnosticsAccepted':op.status;
   entries.push({at,label:action,state,code:op.code,actor:op.actorId,owner:op.result?.checkExecution?.nodeId});
  }
 }
 return entries;
}

function diagnosticPhaseLabel(phase,sourceType){
 if(!binlogFaultLabels(sourceType)){
  if(phase==='SOURCE_READ')return t('diagnosticsReadLog');
  if(phase==='SOURCE_DECODE')return t('diagnosticsDecodeLog');
 }
 return t('fault_'+phase);
}
function diagnosticTimeline(events,pipeline,since,nextCursor,owner,task,subscription){
 const entries=events.map(item=>{
  const phase=sourceRecoveryViews[task.sourceType]?.diagnosticPhase?.(item)??item.phase;
  let label=t('diagnostic_'+item.event)+(phase?' · '+diagnosticPhaseLabel(phase,task.sourceType):'');
  if(item.code==='SOURCE_AUTHENTICATION_FAILED')label+=' · '+t('sourceLoginRejectedTitle');
  if(item.exitCode!==undefined)label+=' · '+t('diagnosticsExitCode')+' '+item.exitCode;
  const state=['CAPTURE_FAILURE','WORKER_EXITED','WORKER_START_FAILED','TARGET_PAUSED'].includes(item.event)||sourceRecoveryViews[task.sourceType]?.failedDiagnostic?.(item.event)?'FAILED':
   ['RETRY','WORKER_RESTARTING','TARGET_RETRYING'].includes(item.event)?'RETRYING':null;
  return {...item,label,state,owner,subscription:subscription||item.subscriptionId,sourceType:task.sourceType};
 });
 if(pipeline){
  const lowerBound=nextCursor&&events.length?Date.parse(events.at(-1).at):-Infinity;
  for(const entry of diagnosticOperationEntries(pipeline)){
   if(Date.parse(entry.at)>=Math.max(lowerBound,since))entries.push(entry);
  }
 }
 return entries.sort((left,right)=>Date.parse(right.at)-Date.parse(left.at));
}

function workerStartupNotice(task){
 const state=status(task);
 const failure=task.workerErrorCode||task.status.worker_error_code||task.status.error_code;
 if(state==='START_BLOCKED')return {state,help:'diagnosticsStartBlockedHelp',code:failure||sourceRecoveryViews[task.sourceType]?.startupRefusal};
 if(state==='WORKER_CAPACITY_WAIT')return {state,help:'diagnosticsCapacityHelp',
  detail:t('diagnosticsCapacityCounts')+' · '+task.workerCapacity.available+' / '+task.workerCapacity.limit};
 if(state==='QUEUED')return {state,help:'diagnosticsSchedulingHelp',code:failure||task.problem};
 if(state==='BACKOFF'||state==='CRASH_LOOP')return {state,
  help:state==='BACKOFF'?'diagnosticsRetryHelp':'diagnosticsCrashLoopHelp',code:failure||task.problem,
  detail:task.workerRetryAt?t('diagnosticsRetryAt')+' · '+new Date(task.workerRetryAt).toLocaleString():null};
 return null;
}

function startupNoticeCard(notice){
 const card=text('div','','callout warning diagnostics-startup');
 card.append(text('strong',t(notice.state)),text('p',t(notice.help)));
 if(message(notice.code))card.append(text('p',t(notice.code)));
 if(notice.detail)card.append(text('p',notice.detail,'subtle'));
 if(notice.code&&notice.code!=='NOT_INITIALIZED')card.append(text('code',notice.code));
 return card;
}

function diagnosticFailureHelp(item){
 if(['JOURNAL_BUSY','JOURNAL_LEASE_LOST'].includes(item.code))return t('diagnosticsLeaseCheck');
 if(item.code==='PIPELINE_PAUSED')return t('diagnosticsPauseCheck');
 if(journalCapacityFaults.has(item.code))return t('journalCapacityRecoveryHelp');
 const connectorHelp=sourceRecoveryViews[item.sourceType]?.diagnosticHelp?.(item);
 if(connectorHelp)return t(connectorHelp);
 if(item.phase==='SOURCE_CONNECT')return t('diagnosticsConnectCheck');
 if(!binlogFaultLabels(item.sourceType)){
  if(item.phase==='SOURCE_READ')return t('diagnosticsReadLogHelp');
  if(item.phase==='SOURCE_DECODE')return t('diagnosticsDecodeLogHelp');
 }
 if(item.phase)return t('faultHelp_'+item.phase);
 if(item.subscription)return t('diagnosticsTargetCheck');
 if(item.event?.startsWith('WORKER_'))return t('diagnosticsWorkerCheck');
 return null;
}

Object.assign(messages.zh,{
 diagnosticsBoundEndpoint:'当前任务绑定的源端地址',
 diagnosticsEndpointUnavailable:'配置中没有可显示的主机和端口',
 diagnosticsDynamicPort:'实际端口未记录',
 diagnosticsConnectionStep:'失败步骤',

 diagnosticsConnectionLogin:'建立数据库连接或登录',
 diagnosticsTimedOut:'超时',
 diagnosticsConnectionFailureType:'异常类型',
 diagnosticsMissingSqlState:'该事件的原始记录未保存 SQLSTATE。',
 diagnosticsCheckSourceNow:'现在复查源端',
 diagnosticsCurrentSourceCheck:'当前只读复查',
 diagnosticsCurrentSourceAt:'复查时间',
 diagnosticsCapturedSequence:'任务日志序号',
 diagnosticsOperationCode:'结果代码',




 SOURCE_CONNECTION_CHECK_PASSED:'源库登录和 CDC 元数据检查通过。任务尚无保存的采集断点。'
});
Object.assign(messages.en,{
 diagnosticsBoundEndpoint:'Currently configured source endpoint',
 diagnosticsEndpointUnavailable:'No displayable host and port in the configuration',
 diagnosticsDynamicPort:'Effective port was not recorded',
 diagnosticsConnectionStep:'Failed step',

 diagnosticsConnectionLogin:'Open the database connection or log in',
 diagnosticsTimedOut:'Timed out',
 diagnosticsConnectionFailureType:'Exception type',
 diagnosticsMissingSqlState:'The original event did not record a SQLSTATE.',
 diagnosticsCheckSourceNow:'Recheck the source',
 diagnosticsCurrentSourceCheck:'Current read-only check',
 diagnosticsCurrentSourceAt:'Checked at',
 diagnosticsCapturedSequence:'Task journal sequence',
 diagnosticsOperationCode:'Result code',




 SOURCE_CONNECTION_CHECK_PASSED:'Source login and CDC metadata checks passed. The task has no saved capture checkpoint.'
});

function diagnosticEndpointText(endpoints){
 return (endpoints||[]).map(({host,port,instance})=>
  [host+(instance?' · '+instance:''),port!=null?':'+port:' · '+t('diagnosticsDynamicPort')].join('')).join(' / ');
}

function diagnosticConnectionStep(evidence){
 const frames=(evidence?.causes||[]).flatMap(cause=>cause.frames||[]);
 const display=diagnosticDisplays.find(({step})=>step&&frames.some(frame=>frame.type===step.type&&frame.method===step.method));
 if(display)return t(display.step.label);
 if(frames.some(frame=>frame.type==='io.github.rivomesh.JdbcConnections'&&frame.method==='open'))
  return t('diagnosticsConnectionLogin');
 return null;
}

function diagnosticDriverFacts(evidence,field){
 if(!evidence)return;
 const causes=evidence.causes||[];
 const states=[...new Set(causes.filter(cause=>cause.sqlState).map(cause=>
  cause.sqlState+(cause.vendorCode?(' / '+cause.vendorCode):'')))];
 const types=causes.map(cause=>cause.type).filter(type=>type&&type!=='io.github.rivomesh.cdc.PipelineFailure');
 field('diagnosticsConnectionStep',diagnosticConnectionStep(evidence));
 field('diagnosticsConnectionFailureType',[...new Set(types)].join(' · '),true);
 if(states.length)field('SQLSTATE',states.join(' · '),true);
 for(const display of diagnosticDisplays){
  const facts=evidence[display.key];
  if(!facts)continue;
  for(const item of display.fields){
   const values=item.names.map(name=>facts[name]);
   if(values.every(value=>typeof value==='string'))field(item.label,(item.prefix||'')+values.join(item.separator||''),true);
  }
 }
}

function diagnosticConnectionStack(evidence){
 const frames=(evidence?.causes||[]).flatMap(cause=>[
  [cause.type,cause.sqlState?'SQLSTATE '+cause.sqlState:null].filter(Boolean).join(' · '),
  ...(cause.frames||[]).map(frame=>[frame.type,frame.method].filter(Boolean).join('.')
   +(frame.line>0?':'+frame.line:''))
 ]).filter(Boolean);
 if(!frames.length)return null;
 const details=text('details'),pre=text('pre');pre.append(text('code',frames.join('\n')));
 details.append(text('summary',t('diagnosticsException')),pre);
 return details;
}

function sourceConnectionObservation(report){
 const section=text('section','','callout diagnostics-current-source'),data=text('dl','','diagnostic-source-column');
 const field=(key,value,asCode=false)=>{
  if(value==null||value==='')return;
  const item=text('dd');item.append(asCode?text('code',value):document.createTextNode(value));
  data.append(text('dt',t(key)),item);
 };
 section.append(text('h3',t('diagnosticsCurrentSourceCheck')),
  text('p',explain(report.sourceAdmission),'diagnostic-reason'));
 field('diagnosticsBoundEndpoint',diagnosticEndpointText(report.sourceEndpoints),true);
 const evidence=report.sourceConnectionCheck;
 if(evidence?.at)field('diagnosticsCurrentSourceAt',new Date(evidence.at).toLocaleString());
 diagnosticDriverFacts(evidence,field);
 if(report.lastCapturedSequence!=null)field('diagnosticsCapturedSequence',report.lastCapturedSequence);
 if(data.children.length)section.append(data);
 const stack=diagnosticConnectionStack(evidence);
 if(stack)section.append(stack);
 return section;
}

function diagnosticRow(item,expanded){
 const row=text('li','','diagnostic-entry'),date=text('time',new Date(item.at).toLocaleString(),'diagnostic-date');
 date.dateTime=item.at;
 if(item.state==='FAILED')row.classList.add('diagnostic-failed');
 if(item.state==='RETRYING')row.classList.add('diagnostic-retrying');
 if(['CAPTURE_READY','CAPTURE_RECOVERED','SNAPSHOT_COMPLETE','TARGET_SNAPSHOT_DELIVERED','JOURNAL_CHECKPOINT_RECOVERED'].includes(item.event)||sourceRecoveryViews[item.sourceType]?.readyDiagnostic?.(item.event))row.classList.add('diagnostic-ready');
 const body=text('div','','diagnostic-entry-body'),heading=text('div','','diagnostic-entry-heading');
 heading.append(text('strong',item.label));
 if(item.state)heading.append(badge(item.state));
 body.append(heading);
 const failure=item.state==='FAILED';
 const knownMessage=item.code==='SOURCE_AUTHENTICATION_FAILED'?t('sourceLoginRejected'):message(item.code);
 const description=knownMessage||(item.code?explain(item.code):failure?t('diagnosticsCauseUnavailable')
  :item.event==='RETRY'?t('diagnosticsRetryReasonUnavailable'):null);
 const sourceConnection=failure&&item.event==='CAPTURE_FAILURE'&&item.phase==='SOURCE_CONNECT';
 const failedStep=sourceConnection?diagnosticConnectionStep(item.connectionEvidence):null;
 const address=sourceConnection?diagnosticEndpointText(item.sourceEndpoints):null;
 const primary=failedStep&&item.code==='SOURCE_CONNECTION_TIMEOUT'?failedStep+' · '+t('diagnosticsTimedOut'):description;
 const summary=[primary,address,item.actor,item.taskId].filter(Boolean).join(' · ');
 if(summary)body.append(text('p',summary,'diagnostic-reason'));
 const eventNotes={
  CAPTURE_READY:'diagnosticsReadyDetail',CAPTURE_RECOVERED:'diagnosticsReadyDetail',WORKER_RESTARTING:'diagnosticsRestartedDetail',
  JOURNAL_CHECKPOINT_RECOVERED:'diagnosticsCheckpointRecoveredDetail',
  BACKPRESSURE:'diagnosticsJournalDetail',BACKPRESSURE_CLEARED:'diagnosticsJournalClearedDetail',
  TARGET_RETRY_CLEARED:'diagnosticsTargetClearedDetail'
 };
 const note=eventNotes[item.event];
 const remedy=failure||item.state==='RETRYING'?diagnosticFailureHelp(item):null;
 const details=text('details','','diagnostic-details');
 details.append(text('summary',t('diagnosticsDetails')));
 const data=text('dl');
 const field=(key,value,code=false)=>{
  if(value===undefined||value===null||value==='')return;
  const definition=text('dd');
  definition.append(code?text('code',String(value),'diagnostic-code'):document.createTextNode(value));
  data.append(text('dt',t(key)),definition);
 };
 field('diagnosticsRemedy',remedy);
 field(failure||item.event==='RETRY'?'diagnosticsErrorCode':'diagnosticsOperationCode',item.code,true);
 if(item.retryDelayMillis!=null)field('diagnosticsRetryDelay',
  new Intl.NumberFormat(lang==='zh'?'zh-CN':'en',{style:'unit',unit:'second'}).format(Number(item.retryDelayMillis)/1000));
 field('diagnosticsPhaseFilter',item.phase?diagnosticPhaseLabel(item.phase,item.sourceType):null);
 field('diagnosticsExitCode',item.exitCode);
 field('diagnosticsDestination',item.subscription);
 field('diagnosticsOperator',item.actor);
 field('ownerNode',item.owner);
 field('diagnosticsTaskId',item.taskId,true);
 field('diagnosticsSnapshotTable',item.tableReference,true);
 field('diagnosticsSnapshotRows',item.snapshotRows);
 field('diagnosticsEventTime',item.at);
 field('diagnosticsEventId',item.id,true);
 if(sourceConnection){
  field('diagnosticsBoundEndpoint',diagnosticEndpointText(item.sourceEndpoints)||t('diagnosticsEndpointUnavailable'),true);
  diagnosticDriverFacts(item.connectionEvidence,field);
  if(item.connectionEvidence?.origin==='LEGACY_TERMINAL_STACK'
   &&!item.connectionEvidence.causes.some(cause=>cause.sqlState))
   details.append(text('p',t('diagnosticsMissingSqlState'),'subtle'));
 }
 if(note)details.append(text('p',t(note)));
 details.append(data);
 if(sourceConnection){
  const stack=diagnosticConnectionStack(item.connectionEvidence);
  if(stack)details.append(stack);
  if(item.recheckSource){
   const run=text('button',t('diagnosticsCheckSourceNow'),'quiet'),output=text('div','','diagnostic-recheck');
   output.setAttribute('aria-live','polite');run.type='button';
   run.onclick=async()=>{
    run.disabled=true;output.replaceChildren(text('p',t('pending')));
    try{output.replaceChildren(sourceConnectionObservation(await item.recheckSource()));}
    catch(error){output.replaceChildren(text('p',error.message,'callout warning'));}
    finally{run.disabled=false;}
   };
   details.append(run,output);
  }
 }
 if(item.id){
  details.open=expanded.has(item.id);
  details.addEventListener('toggle',()=>details.open?expanded.add(item.id):expanded.delete(item.id));
 }
 body.append(details);
 row.append(date,body);
 return row;
}

function appendDiagnosticSourceColumn(root,column){
 const data=text('dl','','diagnostic-source-column');
 const relation=[column.schema,column.table,column.column].filter(Boolean).join('.');
 for(const [key,value] of [['diagnosticsSourceColumn',relation],['diagnosticsColumnType',column.type],
  ['diagnosticsTypeOid',column.oid],['diagnosticsDecodedType',column.decodedType]]){
  if(value){const item=text('dd');item.append(text('code',value));data.append(text('dt',t(key)),item);}
 }
 root.append(data);
}




const journalCapacityFaults=new Set(['TRANSACTION_EXCEEDS_JOURNAL_QUOTA','JOURNAL_WORKSPACE_REQUIRES_QUOTA_PLAN']);


function renderCaptureProtocolReview(report){
 for(const view of Object.values(sourceRecoveryViews)){
  const review=view.captureProtocol?.(report,{text,t,explain});
  if(review)return review;
 }
 return null;
}

function diagnosticFailureContexts(contexts,sourceType){
 const section=text('section','','callout diagnostics-failure-contexts');
 section.append(text('h3',t('diagnosticsFailureContexts')));
 for(const [index,item] of contexts.entries()){
  const details=text('details','','diagnostic-details');
  details.open=index===0;
  const connectorLabel=sourceRecoveryViews[sourceType]?.diagnosticLabel?.(item);
  const phase=connectorLabel?t(connectorLabel)
   :messages[lang]['fault_'+item.phase]?diagnosticPhaseLabel(item.phase,sourceType):item.phase;
  details.append(text('summary',[new Date(item.at).toLocaleString(),phase,item.code].filter(Boolean).join(' · ')));
  if(item.code&&message(item.code))details.append(text('p',t(item.code)));
  if(item.sourceColumn)appendDiagnosticSourceColumn(details,item.sourceColumn);
  else if(item.sourceTable)details.append(text('p',item.sourceTable));
  sourceRecoveryViews[sourceType]?.diagnostic?.(details,item,{text,t,explain});
  const sqlStates=[...new Set((item.causes||[]).map(cause=>cause.sqlState).filter(Boolean))];
  if(sqlStates.length)details.append(text('p',sqlStates.map(state=>'SQLSTATE '+state).join(' · '),'diagnostics-probe-result'));
  const frames=(item.causes||[]).flatMap((cause,i)=>[
   ['['+i+']',cause.relation?cause.relation+' ['+cause.parent+']':null,cause.category,cause.type,cause.sqlState?'SQLSTATE '+cause.sqlState:null,cause.vendorCode!==undefined?'#'+cause.vendorCode:null].filter(Boolean).join(' · '),
   ...(cause.frames||[]).map(frame=>[frame.type,frame.method].filter(Boolean).join('.')+(frame.line>0?':'+frame.line:''))
  ]).filter(Boolean);
  if(frames.length){
   const stack=text('details'),output=text('pre');
   output.append(text('code',frames.join('\n')));
   stack.append(text('summary',t('diagnosticsException')),output);details.append(stack);
  }
  section.append(details);
 }
 return section;
}

Object.assign(messages.zh,{
 clusterLogs:'集群诊断',clusterLogsHelp:'每个可访问节点最多显示最近 25 条任务事件和本次进程的 25 条心跳、投票成员状态变化。下载前请核对节点和任务标识，分享给 AI 前请按需脱敏。',clusterLogsMore:'更多记录请查看节点日志',clusterLogsStatus:'仅节点状态',
 nodeDiagnostics:'节点日志',diagnosticsTaskId:'任务 ID',diagnosticsDownloadHistory:'导出筛选后的日志',
 diagnosticsPrune:'清理历史日志',diagnosticsPruneDays:'保留天数',
 diagnosticsPruneHelp:'仅删除早于所选保留期限且已轮转的诊断日志段。运行中的日志、同步断点和安全审计会保留。',
 diagnosticsPruneResult:'已清理日志段数',diagnostic_CAPTURE_RECOVERED:'采集已恢复',
 diagnostic_SNAPSHOT_STARTED:'开始读取表快照',diagnostic_SNAPSHOT_COMPLETE:'表快照已写入同步日志',
 diagnostic_TARGET_SNAPSHOT_DELIVERED:'目标已应用表快照',diagnosticsSnapshotTable:'快照表指纹',diagnosticsSnapshotRows:'快照行数',
 DIAGNOSTICS_NODE_UNAVAILABLE:'无法读取所选节点的诊断日志。请核对节点状态和访问范围。',
 DIAGNOSTICS_PAGE_INVALID:'诊断筛选条件或保留期限无效。'
});
Object.assign(messages.en,{
 clusterLogs:'Cluster diagnostics',clusterLogsHelp:'Up to 25 recent task events and 25 heartbeat or voter transitions since process start per accessible node. Review node and task identifiers and redact as needed before sharing with AI.',clusterLogsMore:'See node logs for older events',clusterLogsStatus:'Node status only',
 nodeDiagnostics:'Node logs',diagnosticsTaskId:'Task ID',diagnosticsDownloadHistory:'Export filtered logs',
 diagnosticsPrune:'Clean up logs',diagnosticsPruneDays:'Days to retain',
 diagnosticsPruneHelp:'Remove rotated diagnostic segments older than this period. Active logs, sync checkpoints, and security audit are retained.',
 diagnosticsPruneResult:'Log segments removed',diagnostic_CAPTURE_RECOVERED:'Capture recovered',
 diagnostic_SNAPSHOT_STARTED:'Started reading table snapshot',diagnostic_SNAPSHOT_COMPLETE:'Table snapshot written to the sync journal',
 diagnostic_TARGET_SNAPSHOT_DELIVERED:'Target applied table snapshots',diagnosticsSnapshotTable:'Snapshot table fingerprint',diagnosticsSnapshotRows:'Snapshot rows',
 DIAGNOSTICS_NODE_UNAVAILABLE:'Diagnostics for this node are unavailable. Check node health and access.',
 DIAGNOSTICS_PAGE_INVALID:'The diagnostics filter or retention period is invalid.'
});

function downloadDiagnosticJson(filename,report){
 const url=URL.createObjectURL(new Blob([JSON.stringify(report,null,2)+'\n'],{type:'application/json'}));
 const link=text('a');link.href=url;link.download=filename;link.click();
 setTimeout(()=>URL.revokeObjectURL(url),0);
}

function diagnosticHistoryButton(dialog,filename,route,query,error){
 const button=text('button',t('diagnosticsDownloadHistory'),'quiet');button.type='button';
 button.onclick=async()=>{
  button.disabled=true;error.hidden=true;
  try{
   const filters=query(),params=new URLSearchParams(filters);params.set('limit','25');
   const events=[],failureContexts=[],sourceConnectionFailures={};
   let cursor='',nodeId,observedAt,sourceEndpoints;
   const seenCursors=new Set();
   const isOpen=()=>workerDiagnosticsDialog===dialog;
   do{
    if(cursor)params.set('after',cursor);
    const page=await resourceApi(route+'?'+params);
    if(!isOpen())return;
    nodeId=page.nodeId||page.ownerNodeId;
    observedAt=page.observedAt;
    sourceEndpoints=page.sourceEndpoints||sourceEndpoints;
    events.push(...page.events);failureContexts.push(...(page.failureContexts||[]));
    Object.assign(sourceConnectionFailures,page.sourceConnectionFailures||{});
    cursor=page.nextCursor;
    if(seenCursors.has(cursor))throw new Error(t('DIAGNOSTICS_CURSOR_EXPIRED'));
    if(cursor){seenCursors.add(cursor);await new Promise(resolve=>setTimeout(resolve,130));}
   }while(cursor&&isOpen());
   if(isOpen())downloadDiagnosticJson(filename,{formatVersion:1,nodeId,observedAt,filters,events,
    failureContexts,sourceEndpoints,sourceConnectionFailures});
  }catch(failure){if(workerDiagnosticsDialog===dialog){error.textContent=failure.message;error.hidden=false;}}
  finally{button.disabled=false;}
 };
 return button;
}

function diagnosticCleanup(dialog,route,refresh){
 const container=text('details','','diagnostic-details');
 container.append(text('summary',t('diagnosticsPrune')),text('p',t('diagnosticsPruneHelp'),'subtle'));
 const label=text('label'),days=text('select');
 for(const value of [14,7,3,1]){
  const option=text('option',String(value));option.value=value;days.append(option);
 }
 label.append(text('span',t('diagnosticsPruneDays')),days);
 const submit=text('button',t('diagnosticsPrune'),'quiet'),result=text('p','','subtle');
 result.setAttribute('role','status');submit.type='button';
 submit.onclick=async()=>{
  submit.disabled=true;
  try{
   if(session?.tenantChoices&&(!await confirmTaskAction(t('diagnosticsPrune'),t('diagnosticsPruneDays')+' · '+days.value,
      t('diagnosticsPruneHelp'))||workerDiagnosticsDialog!==dialog))return;
   const cleaned=await resourceApi(route,{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},
    body:JSON.stringify({days:Number(days.value)})});
   if(workerDiagnosticsDialog!==dialog)return;
   result.textContent=t('diagnosticsPruneResult')+' · '+cleaned.removedSegments;
   await refresh();
  }catch(failure){if(workerDiagnosticsDialog===dialog)result.textContent=failure.message;}
  finally{submit.disabled=false;}
 };
 container.append(label,submit,result);return container;
}

async function openClusterDiagnostics(){
 closeWorkerDiagnostics();
 const dialog=text('dialog','','failure-review-dialog worker-diagnostics'),content=text('section');
 const close=text('button',t('diagnosticsClose')),download=text('button',t('diagnosticsDownload'),'quiet');
 close.type=download.type='button';close.onclick=closeWorkerDiagnostics;download.disabled=true;
 dialog.setAttribute('aria-label',t('clusterLogs'));
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeWorkerDiagnostics();});
 const actions=text('div');actions.append(download);
 layoutDialog(dialog,text('h2',t('clusterLogs')),close,[text('p',t('clusterLogsHelp'),'subtle'),content],actions);
 workerDiagnosticsDialog=dialog;document.body.append(dialog);showManagedDialog(dialog);
 const report={formatVersion:1,exportedAt:new Date().toISOString(),limitPerNode:25,nodes:[]};
 const seen=new Set();
 let cursor='';
 content.append(text('p',t('pending')));
 try{
  do{
   const page=await api('/nodes?limit=20'+(cursor?'&after='+encodeURIComponent(cursor):''));
   if(workerDiagnosticsDialog!==dialog)return;
   if(!cursor){
    const {clusterId,controlBackend,observedAt,raft,voterConfiguration}=page;
    Object.assign(report,{clusterId,controlBackend,observedAt});
    content.replaceChildren(text('p',[clusterId,controlBackend,observedAt].filter(Boolean).join(' · '),'subtle'));
    if(raft){
     const {voters,requiredQuorum,transport}=raft;
     report.raft={voters,requiredQuorum,transport,configurationIndex:voterConfiguration?.index};
     content.append(text('p',t('nodesVoters')+' '+voters+' · '+t('nodesQuorum')+' '+requiredQuorum+' · '+transport));
    }
   }else if(page.clusterId!==report.clusterId)throw new Error(t('DIAGNOSTICS_CURSOR_EXPIRED'));
   for(const node of page.nodes){
    const {id,role,state,epoch,lastHeartbeat,version,artifactSha256}=node;
    if(session?.nodeScope&&!session.nodeScope.includes(id))continue;
    const row={id,role,state,epoch,lastHeartbeat,version,artifactSha256,coverage:'STATUS_ONLY'};
    report.nodes.push(row);
    const section=text('details','','diagnostic-details'),heading=text('summary',[id,role,state,version,lastHeartbeat].filter(Boolean).join(' · '));
    section.append(heading);content.append(section);
    if(id!==page.localNodeId&&!(page.ratisNodeMetrics&&state==='HEALTHY')){
     heading.append(' · '+t('clusterLogsStatus'));continue;
    }
    try{
     const logs=await api('/nodes/'+encodeURIComponent(id)+'/diagnostics?limit=25');
     if(workerDiagnosticsDialog!==dialog)return;
     if(logs.nodeId!==id)throw new Error();
     const list=text('ol','','diagnostic-timeline'),expanded=new Set();
     for(const item of diagnosticTimeline(logs.events,null,-Infinity,logs.nextCursor,id,{},null))
      list.append(diagnosticRow(item,expanded));
     Object.assign(row,{coverage:'RECENT_EVENTS',observedAt:logs.observedAt,events:logs.events,truncated:!!logs.nextCursor});
     row.controlEvents=logs.controlEvents;
     heading.append(' · '+row.events.length);
     for(const event of row.controlEvents||[])
      section.append(text('p',[event.at,event.phase,event.code,event.epoch].filter(Boolean).join(' · '),event.code==='OK'?'subtle':'callout warning'));
     section.append(row.events.length?list:text('p',t('diagnosticsEmpty')));
     if(row.truncated)section.append(text('p',t('clusterLogsMore'),'subtle'));
    }catch{
     if(workerDiagnosticsDialog!==dialog)return;
     row.coverage='UNAVAILABLE';heading.append(' · '+t('DIAGNOSTICS_NODE_UNAVAILABLE'));
    }
   }
   cursor=page.next;
   if(cursor&&seen.has(cursor))throw new Error(t('DIAGNOSTICS_CURSOR_EXPIRED'));
   seen.add(cursor);
  }while(cursor);
 }catch(error){
  if(workerDiagnosticsDialog!==dialog)return;
  report.directoryIncomplete=true;content.append(text('p',error.message,'callout warning'));
 }
 download.disabled=!report.nodes.length;
 download.onclick=()=>downloadDiagnosticJson('rivomesh-cluster-diagnostics.json',report);
}

function openNodeDiagnostics(nodeId){
 closeWorkerDiagnostics();
 const dialog=text('dialog','','failure-review-dialog worker-diagnostics'),content=text('section');
 const close=text('button',t('diagnosticsClose')),title=t('nodeDiagnostics')+' · '+nodeId;
 const route='/nodes/'+encodeURIComponent(nodeId)+'/diagnostics';
 const filters=text('form','','diagnostic-filters'),taskId=text('input'),since=text('input');
 const taskLabel=text('label'),sinceLabel=text('label'),refresh=text('button',t('diagnosticsRefresh'),'quiet');
 const error=text('p','','callout warning'),actions=text('div');
 error.hidden=true;error.setAttribute('role','alert');
 taskId.maxLength=128;since.type='datetime-local';
 taskLabel.append(text('span',t('diagnosticsTaskId')),taskId);
 sinceLabel.append(text('span',t('diagnosticsSince')),since);
 if(!session?.platformOnly)filters.append(taskLabel);
 filters.append(sinceLabel,refresh);
 const query=()=>{
  const values={};
  if(taskId.value.trim())values.taskId=taskId.value.trim();
  if(since.value)values.since=new Date(since.value).toISOString();
  return values;
 };
 let loaded=[],sequence=0,applied={};
 async function load(cursor=''){
  const ticket=++sequence;
  if(!cursor){loaded=[];applied=query();}
  const params=new URLSearchParams({...applied,limit:20});
  if(cursor)params.set('after',cursor);
  content.replaceChildren(text('p',t('pending')));
  try{
   const page=await api(route+'?'+params);
   if(workerDiagnosticsDialog!==dialog||ticket!==sequence)return;
   loaded.push(...page.events);
   const list=text('ol','','diagnostic-timeline'),expanded=new Set();
   const rows=diagnosticTimeline(loaded,null,-Infinity,page.nextCursor,page.nodeId,{},null);
   list.append(...rows.map(item=>diagnosticRow(item,expanded)));
   content.replaceChildren(text('p',t('diagnosticsObservedAt')+' · '+new Date(page.observedAt).toLocaleString(),'subtle'),
    loaded.length?list:text('p',t('diagnosticsEmpty'),'subtle'));
   if(page.nextCursor){
    const more=text('button',t('diagnosticsOlder'),'quiet');
    more.type='button';more.onclick=()=>load(page.nextCursor);content.append(more);
   }
  }catch(failure){if(workerDiagnosticsDialog===dialog&&ticket===sequence)content.replaceChildren(text('p',failure.message,'callout warning'));}
 }
 filters.onsubmit=event=>{event.preventDefault();load();};
 close.type='button';close.onclick=closeWorkerDiagnostics;
 dialog.setAttribute('aria-label',title);
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeWorkerDiagnostics();});
 actions.append(diagnosticHistoryButton(dialog,'rivomesh-'+nodeId+'-logs.json',route,query,error));
 const body=[filters,error,content];
 if(!session?.platformOnly&&!session?.taskScope)body.push(diagnosticCleanup(dialog,route,load));
 layoutDialog(dialog,text('h2',title),close,body,actions);
 workerDiagnosticsDialog=dialog;
 document.body.append(dialog);showManagedDialog(dialog);load();
}
let workerDiagnosticsDialog;
function closeWorkerDiagnostics(){
 if(!workerDiagnosticsDialog)return;
 const dialog=workerDiagnosticsDialog;workerDiagnosticsDialog=null;
 dialog.close();dialog.remove();
}
function openWorkerDiagnostics(task){
 closeWorkerDiagnostics();
 const dialog=text('dialog','','failure-review-dialog worker-diagnostics'),content=text('section'),close=text('button',t('diagnosticsClose'));
 const summary=text('div','','diagnostics-summary');
 const currentTask=session?.tenantChoices?task:latest?.tasks.find(item=>item.id===task.id)||task;
 const technicalAccess=!session?.tenantChoices&&can('ACCOUNT_ADMIN');
 const tenantProgress=tenantAdministrator()&&task.canDiagnose&&task.status?.captureProfile;
 const connectorDiagnostics=technicalAccess||tenantProgress?sourceRecoveryViews[currentTask.sourceType]?.diagnosticPanel?.(currentTask,
  {text,t,api:tenantProgress?resourceApi:api,progressOnly:!!tenantProgress,renderCaptureProtocolReview,isCurrent:()=>workerDiagnosticsDialog===dialog}):null;
 const title=t('workerDiagnostics')+' · '+task.id;
 const scope=text('select'),source=text('option',t('diagnosticsCapture'));
 let requestSequence=0,loadedEvents=[],failureContexts=[],sourceEndpoints=[],sourceConnectionFailures={};
 const expanded=new Set();
 source.value='';scope.append(source);
 for(const destination of task.destinations||[]){
  const option=text('option',destination.id);option.value=destination.id;scope.append(option);
 }
 workerDiagnosticsDialog=dialog;
 dialog.setAttribute('aria-label',title);
 close.onclick=closeWorkerDiagnostics;
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeWorkerDiagnostics();});
 const filters=text('div','','diagnostic-filters');
 if(scope.options.length>1){
  const label=text('label');label.append(text('span',t('diagnosticsScope')),scope);filters.append(label);
 }
 const category=text('select'),categoryCaption=text('span'),categoryLabel=text('label'),
  since=text('input'),sinceLabel=text('label');
 category.dataset.diagnosticCategory='';since.dataset.diagnosticSince='';since.type='datetime-local';
 categoryLabel.append(categoryCaption,category);
 sinceLabel.append(text('span',t('diagnosticsSince')),since);
 const refreshLog=text('button',t('diagnosticsRefresh'),'quiet');
 refreshLog.type='button';refreshLog.onclick=()=>load();
 filters.append(categoryLabel,sinceLabel,refreshLog);
 const exportActions=text('div'),download=text('button',t('diagnosticsDownload'),'quiet');
 const downloadError=text('p','','callout warning');downloadError.hidden=true;downloadError.setAttribute('role','alert');
 download.type='button';
 download.onclick=async()=>{
  download.disabled=true;downloadError.hidden=true;
  try{
   const bundle=await resourceApi('/tasks/'+encodeURIComponent(task.id)+'/diagnostic-bundle');
   if(workerDiagnosticsDialog!==dialog)return;
   if(connectorDiagnostics?.decodeProgress)bundle.decodeProgress=connectorDiagnostics.decodeProgress;
   downloadDiagnosticJson('rivomesh-'+task.id+'-diagnostics.json',bundle);
  }catch(error){downloadError.textContent=error.message;downloadError.hidden=false;}
  finally{download.disabled=false;}
 };
 const taskDiagnosticRoute='/tasks/'+encodeURIComponent(task.id)+'/diagnostics';
 if(technicalAccess||task.canDiagnose)exportActions.append(download);
 exportActions.append(diagnosticHistoryButton(dialog,'rivomesh-'+task.id+'-logs.json',taskDiagnosticRoute,()=>{
  const values={};
  if(scope.value)values.subscriptionId=scope.value;
  if(category.value)values.category=category.value;
  if(since.value)values.since=new Date(since.value).toISOString();
  return values;
 },downloadError));
 function updateCategories(){
  const target=Boolean(scope.value);
  categoryCaption.textContent=t(target?'diagnosticsEventFilter':'diagnosticsPhaseFilter');
  const all=text('option',t('diagnosticsAll'));all.value='';category.replaceChildren(all);
  const categories=target?['TARGET_PAUSED','TARGET_RETRYING','TARGET_RETRY_CLEARED','TARGET_SNAPSHOT_DELIVERED']:pipelineFaultStages;
  for(const value of categories){
   const option=text('option',target?t('diagnostic_'+value):diagnosticPhaseLabel(value,task.sourceType));
   option.value=value;category.append(option);
  }
 }
 scope.onchange=()=>{updateCategories();load();};
 category.onchange=()=>load();since.onchange=()=>load();
 updateCategories();
 const sections=[summary,filters,downloadError,...(connectorDiagnostics?[connectorDiagnostics.element]:[]),content];
 if(technicalAccess||task.canCleanupDiagnostics)sections.push(diagnosticCleanup(dialog,taskDiagnosticRoute,load));
 layoutDialog(dialog,text('h2',title),close,sections,exportActions);
 document.body.append(dialog);showManagedDialog(dialog);
 connectorDiagnostics?.load();
 async function load(cursor=''){
  const sequence=++requestSequence,target=scope.value,categoryValue=category.value,sinceValue=since.value;
  const merged=!target&&!categoryValue;
  const current=session?.tenantChoices?task:latest?.tasks.find(item=>item.id===task.id)||task;
  const notice=current.status&&workerStartupNotice(current);
  summary.replaceChildren(...(notice?[startupNoticeCard(notice)]:[]));
  summary.hidden=!notice;
  const pipeline=merged&&current.status?current:null;
  const earliest=sinceValue?Date.parse(sinceValue):-Infinity;
  if(!cursor){loadedEvents=[];failureContexts=[];sourceConnectionFailures={};}
  content.replaceChildren(text('p',t('pending')));
  function draw(events,nextCursor,observedAt,owner,error){
   const entries=diagnosticTimeline(events,pipeline,earliest,nextCursor,owner,current,target);
   const list=text('ol','','diagnostic-timeline');
   const currentFailure=target?null:entries.find(item=>item.event==='CAPTURE_FAILURE'&&item.phase==='SOURCE_CONNECT'
    &&item.code===current.status?.error_code);
   if(technicalAccess&&currentFailure&&current.statusAvailable&&current.status?.run_state==='ERROR'&&!connectorDiagnostics)
    currentFailure.recheckSource=()=>api('/tasks/'+encodeURIComponent(task.id)+'/capture-recovery');
   list.append(...entries.map(item=>diagnosticRow({...item,sourceEndpoints,
    connectionEvidence:sourceConnectionFailures[item.id]},expanded)));
   content.replaceChildren();
   const observed=[owner?t('ownerNode')+' · '+owner:null,
    observedAt?t('diagnosticsObservedAt')+' · '+new Date(observedAt).toLocaleString():null].filter(Boolean);
   if(observed.length)content.append(text('p',observed.join('  /  '),'subtle'));
   if(failureContexts.length)content.append(diagnosticFailureContexts(failureContexts,current.sourceType));
   if(merged)content.append(text('h3',t('diagnosticsTimeline')));
   if(error)content.append(text('p',error.message,'callout warning'));
   else if(!events.length&&entries.length)content.append(text('p',t('diagnosticsNoWorkerEvents'),'subtle'));
   if(entries.length)content.append(list);
   else if(!error)content.append(text('p',t('diagnosticsEmpty')));
   if(nextCursor){
    const more=text('button',t('diagnosticsOlder'),'quiet');
    more.onclick=()=>load(nextCursor);content.append(more);
   }
  }
  try{
   const page=await resourceApi('/tasks/'+encodeURIComponent(task.id)+'/diagnostics?limit=20'
    +(target?'&subscriptionId='+encodeURIComponent(target):'')
    +(categoryValue?'&category='+encodeURIComponent(categoryValue):'')
    +(sinceValue?'&since='+encodeURIComponent(new Date(sinceValue).toISOString()):'')
    +(cursor?'&after='+encodeURIComponent(cursor):''));
   if(workerDiagnosticsDialog!==dialog||sequence!==requestSequence)return;
   if(!cursor)failureContexts=page.failureContexts||[];
   sourceEndpoints=page.sourceEndpoints||[];
   Object.assign(sourceConnectionFailures,page.sourceConnectionFailures||{});
   loadedEvents.push(...page.events);
   draw(loadedEvents,page.nextCursor,page.observedAt,page.ownerNodeId);
  }catch(error){
   if(workerDiagnosticsDialog===dialog&&sequence===requestSequence)draw(loadedEvents,cursor,null,null,error);
  }
 }
 load();
}
function workerDiagnosticsButton(task){
 const button=text('button',t('workerDiagnostics'),'quiet');
 button.dataset.workerDiagnostics='';
 button.onclick=()=>openWorkerDiagnostics(task);
 return button;
}
Object.assign(messages.zh,{
 sourceLoginRejectedTitle:'源库拒绝登录',
 sourceLoginRejected:'源库拒绝登录。核对账号状态和密码。更新凭据后先检查连接，再启动任务。',
 sourceConnectHelp:'核对源库地址、账号、密码及执行节点到源库的网络。',
 editSourceCredentials:'更新源库凭据'
});
Object.assign(messages.en,{
 sourceLoginRejectedTitle:'Source sign-in rejected',
 sourceLoginRejected:'The source rejected sign-in. Check the account and password. After saving new credentials, check connectivity before starting the task.',
 sourceConnectHelp:'Check the address, account, password and network access from the executor.',
 editSourceCredentials:'Update source credentials'
});
function hasPrioritySourceFault(task){
 return Boolean(sourceRecoveryViews[task.sourceType]?.prioritizeFault?.(task));
}
function renderPipelineFault(root,task){
 if(task.formatVersion!==1)return false;
 const status=task.status||{};
 const view=sourceRecoveryViews[task.sourceType];
 const originalStage=task.workerErrorStage||status.error_stage||status.worker_error_stage;
 const originalCode=task.workerErrorCode||status.error_code||status.worker_error_code;
 const fault=view?.fault?.(task,originalStage,originalCode);
 const stage=fault?.stage??(originalStage==='SOURCE_DDL'?'DDL':originalStage),code=fault?.code??originalCode;
 if(!pipelineFaultStages.has(stage))return false;
 const rejected=stage==='SOURCE_CONNECT'&&code==='SOURCE_AUTHENTICATION_FAILED';
 const capacity=journalCapacityFaults.has(code);
 const nativeSourceRead=stage==='SOURCE_READ'&&task.sourceType&&!binlogFaultLabels(task.sourceType);
 const help=fault?.help||(capacity?'journalCapacityRecoveryHelp':rejected?'sourceLoginRejected'
  :stage==='SOURCE_CONNECT'&&task.sourceType&&!binlogFaultLabels(task.sourceType)?'sourceConnectHelp'
  :nativeSourceRead?'diagnosticsReadLogHelp':'faultHelp_'+stage);
 const card=text('section','','callout warning pipeline-failure');
 const title=fault?.title||(capacity?'journalCapacityFaultTitle':nativeSourceRead?'diagnosticsReadLog':'fault_'+stage);
 card.append(text('strong',t(title)),text('p',t(help)));
 const faultUi={text,t,explain,can,api,requestId,layoutDialog,notify,refresh,showManagedDialog,
  editSource:window.RivomeshEditor?(reason=>window.RivomeshEditor.open(task,reason)):null};
 view?.faultDetails?.(card,task,fault,stage,code,faultUi);
 const accessGuide=view?.accessGuide?.(code,{text,t,explain});
 if(accessGuide)card.append(accessGuide);
 if(code){
  const label=fault?.rawCode||help===code?code:explain(code);
  card.append(text('span',session?.tenantChoices&&!label.includes(code)?label+' · '+code:label,'subtle'));
 }
 if(session?.tenantChoices){
  if(task.canDiagnose)card.append(workerDiagnosticsButton(task));
 }else if(can('TASK_CONFIG')){
  view?.faultActions?.(card,task,fault,faultUi);
  if(task.desired!=='ARCHIVED'&&status.run_state==='ERROR'&&(stage.startsWith('SOURCE_')||['DDL','NORMALIZE'].includes(stage))){
   const review=text('button',t('reviewSource'),'quiet');
   review.onclick=()=>openCaptureRecovery(task);card.append(review);
  }
  view?.faultRepair?.(card,task,fault,faultUi);
  if(capacity&&task.desired!=='ARCHIVED'&&task.revision&&window.RivomeshEditor){
   const resize=text('button',t('journalCapacityConfigure'),'quiet');
   resize.type='button';
   resize.onclick=()=>window.RivomeshEditor.open(task,'quota');
   card.append(resize);
  }
  if(rejected&&task.revision&&window.RivomeshEditor){
   const edit=text('button',t('editSourceCredentials'),'quiet');
   edit.onclick=()=>window.RivomeshEditor.open(task);card.append(edit);
  }
  card.append(workerDiagnosticsButton(task));
 }
 root.append(card);
 return true;
}
Object.assign(messages.zh,{
 journalCapacityFaultTitle:'同步日志容量不足',
 journalCapacityRecoveryHelp:'全量快照、待应用日志或当前写入批次需要更多逻辑容量。在「配置和历史」调整上限，保存后从原断点恢复。',
 journalCapacityConfigure:'调整日志容量'});
Object.assign(messages.en,{
 journalCapacityFaultTitle:'Sync journal capacity reached',
 journalCapacityRecoveryHelp:'The snapshot, pending journal data, or the current batch requires more logical capacity. Adjust the quota in Configuration & history, save it, and resume from the saved checkpoint.',
 journalCapacityConfigure:'Adjust journal capacity'});
Object.assign(messages.zh,{
 reviewSource:'检查采集恢复',sourceAdmission:'源位置检查',affectedSubscriptions:'可能受影响的订阅',
 UNPROVEN_SOURCE_RANGE:'尚未证明缺口的事务边界及内容。请保留原始日志和当前断点。',
 SOURCE_CHECKPOINT_AVAILABLE:'合格源仍能读取原断点',
 SOURCE_POSITION_UNAVAILABLE:'尚无持久采集断点',
 SOURCE_REVIEW_REQUIRES_CAPTURE_ERROR:'仅在采集错误暂停后检查',SOURCE_REVIEW_STALE:'检查期间任务已变更，请刷新后重新检查',
 PRESERVE_SOURCE_LOGS:'保留原始日志和故障位置。',RETRY_ORIGINAL_CHECKPOINT:'修复后从原断点重试。',
 REPAIR_CAPTURE_CAUSE:'先处理解码、结构或快照故障。',
 RESTORE_LOGS_OR_SELECT_ELIGIBLE_SOURCE:'恢复所需日志，或切换到持有完整日志的合格源。',
 REVIEW_NEW_BASELINE:'无法恢复日志时，审阅新基线及受影响的订阅。',
 fault_SOURCE_CONNECT:'源库连接',faultHelp_SOURCE_CONNECT:'检查源库地址、认证和可用主库。主库切换后需保留所需 GTID 历史。',
 fault_SOURCE_DISCOVERY:'源表发现',faultHelp_SOURCE_DISCOVERY:'检查数据库映射、表权限和源表结构。',
 fault_SOURCE_READ:'读取 binlog',faultHelp_SOURCE_READ:'确认源端读取连接和 binlog 保留范围。需要时恢复日志或切换到保有历史的合格源。',
 fault_SOURCE_DECODE:'解码 binlog',faultHelp_SOURCE_DECODE:'保留故障日志，检查行镜像及事件兼容性。修复后恢复原采集位置。',
 fault_SOURCE_SNAPSHOT:'读取源快照',faultHelp_SOURCE_SNAPSHOT:'检查源表读权限、快照锁和连接，恢复后从可用分块继续。',
 fault_DDL:'源表结构变更',faultHelp_DDL:'核对源表结构和失败位置，审阅 DDL 处理方案后再恢复。',
 fault_NORMALIZE:'转换源事务',faultHelp_NORMALIZE:'检查历史结构、字段类型和无主键行标识，保留原事务用于复核。',
 fault_JOURNAL_STORAGE:'日志存储',faultHelp_JOURNAL_STORAGE:'检查日志库连接、存储容量与元数据，然后核对最后的采集位置。',
 fault_JOURNAL_ACK:'写入同步确认',faultHelp_JOURNAL_ACK:'核对目标库的提交回执和日志中的确认位置。恢复日志写入后继续核对。'
});
Object.assign(messages.en,{
 reviewSource:'Review capture recovery',sourceAdmission:'Source position check',affectedSubscriptions:'Potentially affected subscriptions',
 UNPROVEN_SOURCE_RANGE:'The gap boundaries and transaction contents remain unverified. Retain the source logs and checkpoint.',
 SOURCE_CHECKPOINT_AVAILABLE:'An eligible source still has the original checkpoint',
 SOURCE_POSITION_UNAVAILABLE:'There is no durable capture checkpoint',
 SOURCE_REVIEW_REQUIRES_CAPTURE_ERROR:'Review requires a capture error',SOURCE_REVIEW_STALE:'The task changed during review. Refresh and try again.',
 PRESERVE_SOURCE_LOGS:'Retain the original logs and failure position.',RETRY_ORIGINAL_CHECKPOINT:'Retry from the original checkpoint after recovery.',
 REPAIR_CAPTURE_CAUSE:'Correct the decoding, schema or snapshot failure first.',
 RESTORE_LOGS_OR_SELECT_ELIGIBLE_SOURCE:'Restore the required logs or select an eligible source with complete history.',
 REVIEW_NEW_BASELINE:'Review a new baseline and affected subscriptions if the logs cannot be recovered.',
 fault_SOURCE_CONNECT:'Source connection',faultHelp_SOURCE_CONNECT:'Check addresses, authentication and primary availability. Preserve the required GTID history during promotion.',
 fault_SOURCE_DISCOVERY:'Source table discovery',faultHelp_SOURCE_DISCOVERY:'Check database mappings, table permissions and source schemas.',
 fault_SOURCE_READ:'Read binlog',faultHelp_SOURCE_READ:'Check the source read session and retained binlog range. Restore logs or choose an eligible source with the required history.',
 fault_SOURCE_DECODE:'Decode binlog',faultHelp_SOURCE_DECODE:'Retain the failing logs and check row images and event support. Resume from the original capture position after correcting the fault.',
 fault_SOURCE_SNAPSHOT:'Read source snapshot',faultHelp_SOURCE_SNAPSHOT:'Check source permissions, snapshot locks and connections. Continue from available chunks after recovery.',
 fault_DDL:'Source schema change',faultHelp_DDL:'Review the source schema, the failing position and the DDL plan before resuming.',
 fault_NORMALIZE:'Normalize source transaction',faultHelp_NORMALIZE:'Check the historical schema, column types and keyless row identities. Retain the original transaction for review.',
 fault_JOURNAL_STORAGE:'Journal storage',faultHelp_JOURNAL_STORAGE:'Check log storage connectivity, capacity and metadata. Verify the latest captured position.',
 fault_JOURNAL_ACK:'Persist delivery acknowledgment',faultHelp_JOURNAL_ACK:'Compare the destination commit receipt with the journal acknowledgment. Restore journal writes and resume reconciliation.'
});
Object.assign(messages.zh,{
 desiredTaskState:'期望状态',captureSequence:'已采集事务序号',executionObservation:'观测状态',
 currentObservation:'当前可用',staleTaskObservation:'观测已过期',noTaskObservation:'暂无观测'
});
Object.assign(messages.en,{
 desiredTaskState:'Desired state',captureSequence:'Captured transaction sequence',executionObservation:'Observation status',
 currentObservation:'Current',staleTaskObservation:'Stale',noTaskObservation:'Unavailable'
});
Object.assign(messages.zh,{
 taskFlow:'数据流',flowCapture:'源采集',flowJournal:'持久日志',flowTargets:'同步目标',
 flowMoving:'进度推进',flowWaiting:'等待进度',flowCaughtUp:'已追平已采集位置',flowBacklog:'有待投递数据',
 flowBlocked:'阻塞',flowRetries:'重试中',flowUnobserved:'暂无最新观测',flowPaused:'已暂停',
 flowStopped:'已停止',flowGaps:'存在数据缺口',flowSequence:'事务序号',
 flowSqlReceipt:'数据库提交',flowBrokerReceipt:'Broker 确认',flowMaterializedReceipt:'物化可见回执',
 flowSnapshot:'全量进度'
});
Object.assign(messages.en,{
 taskFlow:'Data flow',flowCapture:'Source capture',flowJournal:'Durable journal',flowTargets:'Destinations',
 flowMoving:'Progress observed',flowWaiting:'Waiting for progress',flowCaughtUp:'Caught up to capture',flowBacklog:'Delivery backlog',
 flowBlocked:'Blocked',flowRetries:'Retrying',flowUnobserved:'No current observation',flowPaused:'Paused',
 flowStopped:'Stopped',flowGaps:'Data gaps remain',flowSequence:'Transaction sequence',
 flowSqlReceipt:'Database commit',flowBrokerReceipt:'Broker acknowledgment',flowMaterializedReceipt:'Materialization visibility receipt',
 flowSnapshot:'Snapshot progress'
});
let flowObservation=null;

function flowCount(value){
 if(Number.isSafeInteger(value)&&value>=0)return BigInt(value);
 return typeof value==='string'&&/^(0|[1-9][0-9]{0,18})$/.test(value)?BigInt(value):null;
}
function flowAdvanced(current,previous){
 return current.some((value,index)=>value!=null&&previous?.[index]!=null&&value>previous[index]);
}
function flowStage(title,state,receipt,counters,snapshotLabel){
 const stage=text('div','','flow-stage');
 stage.dataset.flowState=state;
 stage.append(text('strong',title),text('span',t(state),'flow-state'));
 if(counters[0]!=null)stage.append(text('span',t(receipt)+' · '+counters[0],'flow-position'));
 if(snapshotLabel&&counters[1]!=null)stage.append(text('span',t('flowSnapshot')+' · '+snapshotLabel,'flow-position'));
 return stage;
}
function renderTaskFlow(body,task){
 const status=task.status,observed=task.statusAvailable===true;
 if(status.datasetRouting){
  const route=status.datasetRouting,detail=text('details');
  detail.append(text('summary',t('datasetRouting')+' · '+route.rule+' · v'+route.revision));
  detail.append(text('p',t('datasetBacklog')+' · '+route.pending+(route.sampled?' · '+t('datasetLimited'):'')));
  for(const [source,count] of Object.entries(route.pendingBySource))detail.append(text('div',source+' · '+count));
  if(route.blockedAt)detail.append(text('p',t('datasetBlocked')+' · '+route.blockedAt));
  body.append(detail);
 }
 const identity=JSON.stringify([task.id,status.epoch??null,task.configurationVersion??null]);
 const prior=observed&&flowObservation?.identity===identity?flowObservation:null;
 const capture=[flowCount(status.captured_sequence??status.lastSequence),null];
 const snapshotActive=['SNAPSHOT','TARGET_SNAPSHOT'].includes(status.phase);
 if(snapshotActive&&status.tables?.length)
  capture[1]=status.tables.reduce((total,table)=>total+(flowCount(table.copiedRows)??0n),0n);
 const journal=[flowCount(status.normalized_sequence)??capture[0],flowCount(status.completed_tables)];
 const subscriptions=new Map((status.subscriptions||[]).map(sub=>[sub.id,sub]));
 const destinations=task.destinations?.length?task.destinations:[...subscriptions.keys()].map(id=>({id}));
 const positions=new Map();
 let common='flowWaiting';
 if(!observed)common='flowUnobserved';
 else if(task.desired==='ARCHIVED')common='flowStopped';
 else if(status.run_state==='ERROR'||['ERROR','CRASH_LOOP'].includes(task.workerState))common='flowBlocked';
 else if(task.desired==='PAUSED'||status.run_state==='PAUSED')common='flowPaused';
 else if(task.workerState!=='RUNNING')common='flowStopped';
 const captureState=sourceCaptureRetrying(task)?'flowRetries':common==='flowWaiting'&&flowAdvanced(capture,prior?.capture)?'flowMoving':common;
 const journalState=common==='flowWaiting'&&flowAdvanced(journal,prior?.journal)?'flowMoving':common;
 const flow=text('section','','task-flow'),heading=text('h2',t('taskFlow')),grid=text('div','','flow-grid');
 heading.id='task-flow-title';flow.setAttribute('aria-labelledby',heading.id);
 const source=flowStage(t('flowCapture'),captureState,'flowSequence',capture,capture[1]?.toString());
 source.dataset.flowSource='';
 const log=flowStage(t('flowJournal'),journalState,'flowSequence',journal,snapshotActive?journal[1]?.toString():null);
 log.dataset.flowJournal='';log.classList.add('flow-edge');
 const targets=text('div','','flow-targets');
 const expectedSnapshots=flowCount(status.table_count);
 for(const target of destinations){
  const sub=subscriptions.get(target.id);
  const snapshotOnly=sub?.syncMode==='SNAPSHOT_ONLY';
  const acknowledged=snapshotOnly?null:flowCount(sub?.acknowledged);
  const safe=flowCount(sub?.contiguousDeliveredSequence)??acknowledged;
  const usesSnapshot=sub&&(sub.syncMode!=='INCREMENTAL_ONLY'||(jdbcBaselineProgress(target.product)||(historicalTask(target.product)?.changesOnlyProgress||[...jdbcProductsWith('legacyBaselineProgress'),...analyticalProducts('changesOnlySnapshotProgress')].includes(target.product))||analyticalWizard(target.product)?.changesOnlySnapshotProgress));
  const snapshots=snapshotActive&&usesSnapshot?flowCount(status.snapshotAcknowledgments?.[target.id]??0):null;
  const counters=[acknowledged,snapshots];
  positions.set(target.id,[safe,snapshots]);
  let state=common;
  if(observed&&sub?.state==='SNAPSHOT_DONE')state='SNAPSHOT_DONE';
  else if(common==='flowWaiting'&&sub?.state==='PAUSED')state=sub.errorCode?'flowBlocked':'flowPaused';
  else if(common==='flowWaiting'&&sub?.state==='RUNNING'){
   const gaps=flowCount(status.gapsBySubscription?.[target.id]);
   const incomplete=snapshotActive&&usesSnapshot&&(expectedSnapshots==null||snapshots==null||snapshots<expectedSnapshots);
   if(sub.errorCode)state='flowRetries';
   else if(gaps>0n)state='flowGaps';
   else if(flowAdvanced([safe,snapshots],prior?.positions.get(target.id)))state='flowMoving';
   else if(incomplete||acknowledged!=null&&capture[0]!=null&&acknowledged<capture[0])state='flowBacklog';
   else if(status.phase==='STREAMING'&&acknowledged!=null&&capture[0]!=null&&acknowledged>=capture[0])state='flowCaughtUp';
  }
  const receipt=target.consistency==='AT_LEAST_ONCE_EVENTS'?'flowBrokerReceipt'
   :target.consistency==='VERSIONED_MATERIALIZATION'?'flowMaterializedReceipt'
   :target.consistency==='ATOMIC_FILE_PUBLICATION'?'flowFileReceipt':'flowSqlReceipt';
  const stage=flowStage(target.id,state,receipt,counters,snapshotActive&&expectedSnapshots!=null
   &&snapshots!=null?snapshots+' / '+expectedSnapshots:null);
  stage.classList.add('flow-edge');stage.dataset.flowTarget=target.id;targets.append(stage);
 }
 flowObservation=observed?{identity,capture,journal,positions}:null;
 if(!targets.children.length)targets.append(flowStage(t('flowTargets'),common,'flowSqlReceipt',[null,null]));
 grid.append(source,log,targets);flow.append(heading,grid);body.append(flow);
}
Object.assign(messages.zh,{
 indexPreview:'预检索引转换',indexPreviewLimited:'结果已截断。按更小范围预检可查看其余对象。',
 indexPlan_CREATE_UNIQUE:'保留唯一索引',indexPlan_CREATE:'创建普通索引',indexPlan_DOWNGRADE_UNIQUE:'转成普通索引',
 indexPlan_REPLACE_GSI:'全局索引转成普通索引',indexPlan_REQUIRES_PLAN:'需要人工处理'
});
Object.assign(messages.en,{
 indexPreview:'Index conversion preview',indexPreviewLimited:'The preview is truncated. Check a smaller scope to review the remaining objects.',
 indexPlan_CREATE_UNIQUE:'Preserve unique index',indexPlan_CREATE:'Create ordinary index',indexPlan_DOWNGRADE_UNIQUE:'Convert to ordinary index',
 indexPlan_REPLACE_GSI:'Convert global index to ordinary index',indexPlan_REQUIRES_PLAN:'Manual plan required'
});
Object.assign(messages.zh,{
 tableRouting:'表级路由',tableRoutingSource:'源库或 Schema',tableRoutingTable:'源表',
 tableRoutingNamespace:'目标库或 Schema',tableRoutingDestination:'目标表',
 hashShardOptions:'按行分片',hashShardKey:'分片键',hashShardCount:'分片数（2–32）',hashShardSchemas:'分片 Schema（按顺序，逗号分隔）',hashShardBucket:'分库余数（可选，从 0 开始）',hashShardBucketInvalid:'分库余数须小于分片数，且分库时不填写分片 Schema。',hashShardSchemasInvalid:'分片 Schema 的数量必须与分片数一致。',hashShardInvalid:'请同时填写分片键和 2 到 32 的整数分片数。',
 HASH_SHARD_PRIMARY_KEY_REQUIRED:'分片键必须属于源表主键。',HASH_SHARD_INTEGER_KEY_REQUIRED:'分片键必须为非空有符号整数。',
 HASH_SHARD_TARGET_ALREADY_EXISTS:'分片目标已存在。请使用新建目标表。',HASH_SHARD_LAYOUT_CHANGED:'分区定义或身份已变化，任务已暂停。',
 addTableRoute:'添加表路由',removeTableRoute:'删除表路由',explicitTablesOnly:'仅同步已列出的表',
 tableRoutePreview:'表路由预检',TABLE_ROUTES_REQUIRED:'请添加至少一条表路由。',
 TABLE_ROUTE_SOURCE_INVALID:'源库或 Schema 必须在当前目标的库级映射中。',
 TABLE_ROUTE_SOURCE_NOT_FOUND:'在源目录中找不到指定的表路由。',
 TABLE_ROUTE_SOURCE_DUPLICATE:'同一目标中的每张源表只能配置一次。',
 TABLE_ROUTE_COLLISION:'多张源表会写入同一个目标表。',
 TABLE_ROUTE_DESTINATION_RESERVED:'路由使用了保留的管理命名空间或表名。'
});
Object.assign(messages.en,{
 tableRouting:'Table routing',tableRoutingSource:'Source database or schema',tableRoutingTable:'Source table',
 tableRoutingNamespace:'Target database or schema',tableRoutingDestination:'Target table',
 hashShardOptions:'Row sharding',hashShardKey:'Shard key',hashShardCount:'Partitions (2–32)',hashShardSchemas:'Partition schemas (comma-separated, in order)',hashShardBucket:'Database bucket (optional, zero-based)',hashShardBucketInvalid:'Use a bucket smaller than the partition count and leave partition schemas blank for database sharding.',hashShardSchemasInvalid:'Enter one schema per partition.',hashShardInvalid:'Enter both a partition key and an integer partition count from 2 to 32.',
 HASH_SHARD_PRIMARY_KEY_REQUIRED:'The partition key must be part of the source primary key.',HASH_SHARD_INTEGER_KEY_REQUIRED:'The partition key must be a non-null signed integer.',
 HASH_SHARD_TARGET_ALREADY_EXISTS:'The partitioned destination already exists. Choose a new destination table.',HASH_SHARD_LAYOUT_CHANGED:'The partition definition or identity changed and the subscription is paused.',
 addTableRoute:'Add table route',removeTableRoute:'Remove table route',explicitTablesOnly:'Sync only the listed tables',
 tableRoutePreview:'Table routing preview',TABLE_ROUTES_REQUIRED:'Add at least one table route.',
 TABLE_ROUTE_SOURCE_INVALID:'The source database or schema must be in this target’s database mappings.',
 TABLE_ROUTE_SOURCE_NOT_FOUND:'A routed table is missing from the source catalog.',
 TABLE_ROUTE_SOURCE_DUPLICATE:'Each source table can appear only once per destination.',
 TABLE_ROUTE_COLLISION:'Multiple source tables resolve to the same destination table.',
 TABLE_ROUTE_DESTINATION_RESERVED:'A route uses a reserved management namespace or table name.'
});
function renderTableRoutes(result){
 if(result?.datasetRouting){
  const route=result.datasetRouting,details=text('details'),list=text('ul');
  details.append(text('summary',t('datasetRouting')+' · '+route.reference.digest.slice(0,12)));
  for(const input of route.sources)list.append(text('li',[input.sourceId,input.database,input.namespace,input.table].filter(Boolean).join('.')));
  if(route.sample)list.append(text('li',t('datasetSample')+' · '+route.sample.total+' · '+t('datasetMiss')+' '+route.sample.unmatched,'subtle'));
  for(const [i,{path,location}] of route.bindings.entries()){
   const line=text('li',path.join(' / ')+' → '+location.targetId+' · '+location.namespace+'.'+location.object);
   if(route.sample){
    const bar=text('meter');bar.max=route.sample.total;bar.value=route.sample.hits[i];
    line.append(' ',bar,' '+bar.value+' / '+bar.max);
   }
   list.append(line);
  }
  details.append(list);return details;
 }
 if(!Array.isArray(result?.tableRoutes)||!result.tableRoutes.length)return null;
 const details=text('details'),list=text('ul');
 details.append(text('summary',t('tableRoutePreview')));
 for(const route of result.tableRoutes)list.append(text('li',route.target+' · '+tableRouteLabel(route)));
 details.append(list);
 if(result.tableRoutesTruncated)details.append(text('p',t('indexPreviewLimited'),'subtle'));
 return details;
}
function tableRouteLabel(route){
 const relation=route.sourceDatabase+'.'+route.sourceTable+' → '+route.targetNamespace+'.'+route.targetTable;
 if(!route.shardCount)return relation;
 return relation+' · '+route.shardKey+' × '+route.shardCount+(Number.isInteger(route.shardBucket)?' ['+route.shardBucket+']':'');
}
Object.assign(messages.zh,{
 projectionPreview:'同步映射预览',previewWizardProjection:'预检源端、目标与映射',
 projectionPreviewEmpty:'所选范围内没有可预览的同步表。',
 MAPPING_PREVIEW_BUSY:'当前节点正在处理其他映射预览，请稍后重试。',
 MAPPING_PREVIEW_TIMEOUT:'读取源端结构超时，请检查连接后重试。',
 projectionPlanScope:'这里显示计划使用的映射。目标现有结构、建表和写入权限需要单独检查。',
 projectionColumn:'字段',projectionSourceType:'源端类型',projectionTarget:'目标字段',projectionTargetType:'目标类型',
 projectionUnavailable:'待确认',projectionMessageFormat:'消息格式',projectionEventFields:'事件字段',
 projectionChangeFields:'行变更字段',projectionCellFields:'字段值结构',projectionPermissions:'所选对象的权限',
 permissionScope:'此处检查登录角色、目录授权及受支持的语句计划。实际写入和采集请单独验收。',
 permission_CDC:'增量捕获',permission_SOURCE_READ:'源表读取',permission_SOURCE_FENCE:'写入快照边界',permission_TARGET_DDL:'目标建表',
 permission_TARGET_DML:'目标表写入',permission_RECEIPT_DML:'同步回执写入',
 permission_OBSERVED:'已观察授权',permission_BLOCKED:'缺少授权',permission_UNCONFIRMED:'待确认',permission_NOT_ATTEMPTED:'未执行',
 permission_IDENTIFY_SYSTEM_OBSERVED:'复制会话可识别数据库。请单独验证复制槽、日志保留及续传。',
 permission_CDC_PUBLICATION:'逻辑发布范围',permission_CDC_SLOT:'逻辑复制槽',
 permission_CDC_POSITION:'CDC 位点范围',
 permission_REVIEW_SOURCE_SELECT:'核对采集账号是否能读取选中的每张表和每一列。',
 permission_REVIEW_TARGET_DML:'核对写入账号对对应表及列的读、插入、更新和删除权限。',
 permission_REVIEW_SCHEMA_GRANTS:'请 DBA 核对目标命名空间及对象创建权限。',
 permission_PROVISION_SCHEMA:'请先创建目标命名空间，或授予写入账号创建它的权限。',
 permission_REVIEW_CATALOG:'核对配置中的库、Schema 和对象名称，并确认账号在目录中能看到它。',
 permission_REVIEW_ROW_SECURITY:'使用任务账号验证行级策略允许访问并写入预期的数据范围。',
 permission_VERIFY_SLOT_AND_RESUME:'用测试任务确认复制槽、所需 WAL 和保存位点，再恢复同步。',
 permission_VERIFY_BINLOG_AND_RESUME:'确认账号可读保留的 binlog，并在测试任务中验证从保存位点续传。',
 permission_DATABASE_CREATE_GRANTED:'数据库允许连接账号创建 schema。',permission_DATABASE_CREATE_MISSING:'请提前创建目标 schema 或授权创建。',
 permission_SCHEMA_USAGE_CREATE_GRANTED:'schema 允许访问及创建对象。',permission_SCHEMA_USAGE_CREATE_MISSING:'请核对 schema 的 USAGE 和 CREATE 授权。',
 permission_RELATION_MISSING_OR_UNSUPPORTED:'未观察到对应关系。请核对映射、目标是否已创建及对象类型。',
 permission_RELATION_GRANTS_MISSING:'请核对 schema 及对应表的读取或写入授权。',
 permission_RECEIPT_ROW_LOCK_GRANT_MISSING:'请为回执或归属登记授予获取行锁所需的 UPDATE 权限，并保留相应的读取权限。',
 permission_ROW_SECURITY_ENABLED:'表启用了行级安全，需验证登录角色可读或可写的数据范围。',
 permission_ROW_SECURITY_POLICY_PRESENT:'表存在行级安全策略，请核对当前账号实际可读写的数据范围。',
 permission_TARGET_LAYOUT:'目标回执布局',
 permission_RELATION_GRANTS_OBSERVED:'对应 schema 和表列的权限已观察到。',permission_CATALOG_UNAVAILABLE:'暂时无法确认目录权限，请检查连接后重试。'
});
Object.assign(messages.en,{
 projectionPreview:'Synchronization mapping preview',previewWizardProjection:'Check source, destinations and mappings',
 projectionPreviewEmpty:'There are no matching tables to preview.',
 MAPPING_PREVIEW_BUSY:'This node is handling other mapping previews. Try again shortly.',
 MAPPING_PREVIEW_TIMEOUT:'Reading the source structure timed out. Check the connection and try again.',
 projectionPlanScope:'These are the planned mappings. Check the installed target structure, DDL and write privileges separately.',
 projectionColumn:'Field',projectionSourceType:'Source type',projectionTarget:'Destination field',projectionTargetType:'Destination type',
 projectionUnavailable:'Unconfirmed',projectionMessageFormat:'Message format',projectionEventFields:'Event fields',
 projectionChangeFields:'Row-change fields',projectionCellFields:'Cell shape',projectionPermissions:'Privileges for selected objects',
 permissionScope:'This checks the login role, catalog grants and supported statement plans. Verify runtime writes and change capture separately.',
 permission_CDC:'Change capture',permission_SOURCE_READ:'Source table reads',permission_SOURCE_FENCE:'Write snapshot boundary',permission_TARGET_DDL:'Target table creation',
 permission_TARGET_DML:'Target table writes',permission_RECEIPT_DML:'Sync receipt writes',
 permission_OBSERVED:'Grants observed',permission_BLOCKED:'Missing grants',permission_UNCONFIRMED:'Unconfirmed',permission_NOT_ATTEMPTED:'Not exercised',
 permission_IDENTIFY_SYSTEM_OBSERVED:'The replication session identified the database. Verify the slot, log retention and restart separately.',
 permission_CDC_PUBLICATION:'Logical publication scope',permission_CDC_SLOT:'Logical replication slot',
 permission_CDC_POSITION:'CDC position range',
 permission_REVIEW_SOURCE_SELECT:'Verify that the capture account can read each selected table and column.',
 permission_REVIEW_TARGET_DML:'Review the writer’s read, insert, update and delete permissions on the corresponding tables and columns.',
 permission_REVIEW_SCHEMA_GRANTS:'Ask the DBA to check access to the destination namespace and the privileges to create objects.',
 permission_PROVISION_SCHEMA:'Provision the destination namespace or grant the writer permission to create it.',
 permission_REVIEW_CATALOG:'Check the configured database, schema and object name, and verify that the account can see it in the catalog.',
 permission_REVIEW_ROW_SECURITY:'Use the task account to verify that the row policy allows access to the intended rows.',
 permission_VERIFY_SLOT_AND_RESUME:'Use a test flow to verify the slot, required WAL and saved position before resuming.',
 permission_VERIFY_BINLOG_AND_RESUME:'Verify that the account can read the retained binlog and test recovery from the saved position.',
 permission_DATABASE_CREATE_GRANTED:'The login role can create a schema in this database.',permission_DATABASE_CREATE_MISSING:'Provision the target schema or grant permission to create it.',
 permission_SCHEMA_USAGE_CREATE_GRANTED:'The login role can access and create objects in this schema.',permission_SCHEMA_USAGE_CREATE_MISSING:'Review the schema USAGE and CREATE grants.',
 permission_RELATION_MISSING_OR_UNSUPPORTED:'The relation could not be verified. Review the mapping, object type and whether the table exists.',
 permission_RELATION_GRANTS_MISSING:'Review schema access and the relevant table read or write grants.',
 permission_RECEIPT_ROW_LOCK_GRANT_MISSING:'Grant the UPDATE privilege needed to lock the receipt or ownership row, and retain the corresponding read privilege.',
 permission_ROW_SECURITY_ENABLED:'The table enables row security. Verify which rows the login role can read or write.',
 permission_ROW_SECURITY_POLICY_PRESENT:'A row-security policy exists. Verify which rows the login role can read or write.',
 permission_TARGET_LAYOUT:'Destination receipt layout',
 permission_RELATION_GRANTS_OBSERVED:'The corresponding schema and relation grants were observed.',permission_CATALOG_UNAVAILABLE:'Catalog grants could not be verified. Check the connection and retry.'
});
function blocksImport(review){
 const info=review.projectionPreview?.fidelity;
 // An uninspected import can still be saved as a stopped draft. Keep actual denials blocking.
 return info?.admitted===false&&!(info.origin==='IMPORT'&&info.pinned===false&&info.reason);
}
function renderFidelity(view,info){
 if(!info)return;
 const zh=lang==='zh';
 const policy=name=>({
  LEGACY:zh?'沿用原映射':'Existing mapping',
  AUTO:zh?'自动判定':'Automatic',
  STRICT_NATIVE:zh?'严格原生保真':'Strict native fidelity',
  LOSSLESS:zh?'可逆无损':'Lossless'
 })[name]||name;
 const title=zh?'类型保真':'Type fidelity';
 const block=text('div','','projection-fidelity');
 const draft=info.pinned===false&&['IMPORT','CREATE'].includes(info.origin);
 block.append(text('strong',title+' · '+policy(info.policy)));
 if(draft&&info.admitted&&info.reference&&info.origin==='CREATE')
  block.append(text('p',zh?'保存时将固定本次核验的执行计划，启动时会复核源端和目标端。':'Saving pins this plan. Both endpoints are verified again at startup.','subtle'));
 else if(draft)block.append(text('p',zh?'以下为各目标的保真要求，尚未固定执行计划。':'Target requirements only. No execution plan has been pinned.','subtle'));
 if(info.reason){
  const reasons={
   FIDELITY_LEGACY_PROFILE_CONFLICT:zh?'沿用原生类型档案。切换到严格计划前请先迁移旧档案。':'Existing native profile retained. Migrate the profile before pinning a strict plan.',
   FIDELITY_INSPECTION_REQUIRED:zh?'缺少原生类型核验。请逐列核对目标类型及精度。':'Native inspection unavailable. Check target types and precision column by column.',
   FIDELITY_INSPECTION_AMBIGUOUS:zh?'多个核验器同时匹配，请检查连接器装配。':'Multiple inspectors matched. Check installed connectors.',
   FIDELITY_ROUTE_REQUIRED:zh?'无法确定唯一采集路由，请核对源端采集方式。':'Cannot identify one capture route. Check the source capture method.',
   FIDELITY_EMPTY_ROUTE:zh?'目标没有匹配的源表，请核对选表范围和映射。':'No source table maps to this destination. Check selection and mappings.',
   FIDELITY_SCOPE_MISMATCH:zh?'核验范围与所选源端或目标端不符。':'Inspection scope differs from the selected source or destination.',
   FIDELITY_TRANSFER_UNSUPPORTED:zh?'当前路径不支持所选同步模式或变更操作。':'The route does not support the selected mode or change operations.'
  };
  block.append(text('p',Object.hasOwn(reasons,info.reason)?reasons[info.reason]:
   (zh?'保真核验失败，请检查连接和配置后重试。':'Fidelity inspection failed. Check connections and configuration and retry.'),'subtle'));
 }
 if(info.digest)block.append(text('code','SHA-256 '+info.digest));
 for(const [target,result] of Object.entries(info.targets||{})){
  block.append(text('p',target+' · '+policy(result.policy)));
  if(result.omittedRiskCount>0)block.append(text('p',zh?
   '共 '+result.riskCount+' 项风险，已省略 '+result.omittedRiskCount+' 项。':
   result.riskCount+' risks in total, '+result.omittedRiskCount+' omitted.','subtle'));
  for(const risk of result.risks){
   const {fieldPath,stage,dimension}=risk.check;
   const {grade,reason,remedy}=risk.result;
   const fix=remedy==='CHECK_NATIVE_DEFINITION'?(zh?'检查原生表定义、索引、默认值及目录读取权限':'Check native definitions, indexes, defaults and catalog privileges'):
    remedy==='PROVIDE_STAGE_EVIDENCE'?(zh?'核对该阶段的类型支持和验证记录':'Check stage support and evidence'):
    remedy==='REQUIRE_TARGET_OPERATION'?(zh?'选择支持此操作的目标':'Choose a destination supporting this operation'):remedy;
   block.append(text('p',[fieldPath,stage,dimension,grade,reason,fix].filter(Boolean).join(' · '),'subtle'));
  }
 }
 if(info.admitted===false&&!info.reason)block.append(text('p',zh?'保真检查未通过，请修复差异后重新预检。':'Resolve fidelity differences and repeat preflight.','error'));
 view.append(block);
}
function renderProjection(result){
 const preview=result?.projectionPreview;
 const tables=Array.isArray(preview?.tables)?preview.tables:[];
 const permissions=result?.permissionReview||preview?.permissionReview;
 if(!tables.length&&!permissions?.checks?.length&&!preview?.fidelity)return null;
 const details=text('details','','projection-preview'),plans=text('div');
 details.append(text('summary',t('projectionPreview')),text('p',t(preview?.wizardChecks
  ?'wizardReadOnlyScope':'projectionPlanScope'),'subtle'));
 if(preview?.datasetRouting)details.append(renderTableRoutes(preview));
 renderFidelity(details,preview?.fidelity);
 if(permissions?.checks?.length){
  const review=text('details'),list=text('ul');
  review.append(text('summary',t('projectionPermissions')),text('p',t('permissionScope'),'subtle'));
  for(const check of permissions.checks){
   const label=[t('permission_'+check.action),check.target,check.object,t('permission_'+check.state)].filter(Boolean).join(' · ');
   const row=text('li');row.append(text('strong',label),text('p',t('permission_'+check.evidence),'subtle'));
   const remedyKey=check.remedy&&'permission_'+check.remedy;
   const remedy=remedyKey&&t(remedyKey);
   if(remedy&&remedy!==remedyKey)row.append(text('p',remedy,'subtle'));
   list.append(row);
  }
  review.append(list);if(permissions.truncated)review.append(text('p',t('indexPreviewLimited'),'subtle'));details.append(review);
 }
 if(preview?.messageEnvelope){
  const envelope=preview.messageEnvelope,message=text('details');
  message.append(text('summary',t('projectionMessageFormat')+' · '+envelope.version));
  for(const [field,label] of [['eventFields','projectionEventFields'],['changeFields','projectionChangeFields'],['cellFields','projectionCellFields']]){
   if(Array.isArray(envelope[field]))message.append(text('p',t(label)+' · '+envelope[field].join(', ')));
  }
  details.append(message);
 }
 for(const item of tables){
  const plan=text('details'),source=[item.sourceDatabase,item.sourceSchema,item.sourceTable].filter(Boolean).join('.');
  const destination=item.channel||[item.targetNamespace,item.targetTable].filter(Boolean).join('.');
  plan.append(text('summary',item.target+' · '+source+' → '+destination));
  if(item.conversionPlanSha256)plan.append(text('code','SHA-256 '+item.conversionPlanSha256));
  const viewport=text('div','','structure-table'),table=text('table'),head=text('thead'),header=text('tr'),body=text('tbody');
  viewport.tabIndex=0;
  viewport.setAttribute('role','region');viewport.setAttribute('aria-label',t('projectionPreview')+' · '+item.target);
  for(const title of ['projectionColumn','projectionSourceType','projectionTarget','projectionTargetType']){
   const cell=text('th',t(title));cell.scope='col';header.append(cell);
  }
  head.append(header);
  for(const field of item.columns||[]){
   const row=text('tr');
   const type=field.targetType||t('projectionUnavailable')+(field.reason?' · '+field.reason:'');
   for(const value of [field.source,field.sourceType,field.target,type])row.append(text('td',String(value??'—')));
   if(field.reason)row.lastElementChild.append(text('small',lang==='zh'?' · 修改目标映射后重新预检':' · Revise the target mapping and check again'));
   else if(field.sourceType!==field.targetType&&preview?.fidelity?.policy==='LEGACY')
    row.lastElementChild.append(text('small',lang==='zh'?' · 核对类型与精度':' · Check type and precision','subtle'));
   body.append(row);
  }
  table.append(head,body);viewport.append(table);plan.append(viewport);
  if(item.columnsTruncated)plan.append(text('p',t('indexPreviewLimited'),'subtle'));
  plans.append(plan);
 }
 details.append(plans);
 if(preview?.truncated)details.append(text('p',t('indexPreviewLimited'),'subtle'));
 return details;
}
function renderMappingPreview(root,result){
 const panel=renderProjection(result);
 if(panel)panel.open=true;
 const native=renderTargetProtocolReview(result);
 root.replaceChildren(text('p',result.nodeId+' · '+new Date(result.observedAt).toLocaleString(),'subtle'));
 if(result.placementScope==='AUTO_SAMPLE')root.append(text('p',t('wizardAutoPreflight'),'callout'));
 const checks=result.projectionPreview?.wizardChecks;
 if(Array.isArray(checks)&&checks.length){
  const list=text('ul','','wizard-checks');
  for(const row of checks){
   const state=row.state==='OBSERVED'?'OBSERVED':row.state==='BLOCKED'?'BLOCKED':'UNCONFIRMED';
   const item=text('li','','wizard-check'),label=text('div','','wizard-check-label');
   item.dataset.preflightState=state;
   const status=text('span',t('wizardCheckState_'+state),'badge '+(state==='OBSERVED'?'good':state==='BLOCKED'?'bad':''));
   label.append(text('strong',[row.id,t('wizardCheck_'+row.scope),row.object].filter(Boolean).join(' · ')),status);
   const key='permission_'+row.code;
   const evidence=t(key);
   item.append(label,text('p',evidence===key?explain(row.code):evidence,'subtle'));
   const remedy=row.remedy&&t('permission_'+row.remedy);
   if(remedy&&remedy!=='permission_'+row.remedy)item.append(text('p',remedy,'subtle'));
   list.append(item);
  }
  root.append(text('h3',t('wizardChecks')),list);
 }
 if(panel)root.append(panel);
 if(native)root.append(native);
 else if(!panel&&!checks?.length)root.append(text('p',t('projectionPreviewEmpty'),'subtle'));
 const indexes=renderIndexPreview(result);
 if(indexes)root.append(indexes);
}
Object.assign(messages.zh,{
 CATALOG_SNAPSHOT_PROVIDER_NOT_INSTALLED:'缺少此产品的源端目录与全量采集连接器。请安装对应 JAR 后重启。',
 CATALOG_SNAPSHOT_TARGET_PROVIDER_NOT_INSTALLED:'缺少此产品的全量目标连接器。请安装对应 JAR 后重启。',
 JOURNAL_STORE_PROVIDER_NOT_INSTALLED:'缺少此日志数据库的连接器。请安装对应 JAR 后重启。',
 JOURNAL_CONNECTION_PROFILE_UNAVAILABLE:'日志库连接器缺少有效的 JDBC 连接档案。',
 JOURNAL_TRANSACTION_DIALECT_UNAVAILABLE:'日志库连接器缺少事务方言。',
 SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP:'源库与日志库或目标库指向同一个数据库。请选择独立的日志库或目标库。',
 SOURCE_JOURNAL_IDENTITY_UNAVAILABLE:'当前源端档案无法核对新日志库的数据库身份。请使用支持此校验的源端连接器，或选择原有日志库档案。',
 SOURCE_TARGET_IDENTITY_UNAVAILABLE:'当前源端档案无法核对外部 JDBC 目标的物理身份。请使用支持此校验的源端连接器。',
 DATA_WORKSPACE_PROVIDER_NOT_INSTALLED:'缺少此产品的数据工作区连接器。请安装对应 JAR 后重启。',
 STATEFUL_TARGET_PROVIDER_NOT_INSTALLED:'缺少文档或键值目标连接器。请核对控制端和执行节点的制品。',
 STATEFUL_TARGET_DEPENDENCY_UNAVAILABLE:'文档或键值目标连接器缺少兼容的依赖，请核对执行节点的制品。',
 HISTORICAL_START_PROVIDER_NOT_INSTALLED:'缺少执行历史起点核对所需的源端连接器，请核对执行节点的制品。',
 ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED:'缺少分析目标连接器。请在控制端和执行节点安装对应 JAR 后重启。',
 ANALYTICAL_TARGET_PROFILE_UNSUPPORTED:'此分析目标档案要求合格的源端、本地同步日志，并从全量开始。',
 ANALYTICAL_TARGET_DEPENDENCY_UNAVAILABLE:'分析目标连接器缺少兼容的依赖。',
 JDBC_TARGET_PROVIDER_NOT_INSTALLED:'缺少 JDBC 目标连接器。请在控制端和执行节点安装对应 JAR 后重启。',
 JDBC_TARGET_ENGINE_PROVIDER_NOT_INSTALLED:'缺少此 JDBC 档案所依赖的写入引擎。请在控制端和执行节点安装对应的引擎连接器 JAR 后重启。',
 JDBC_TARGET_PROFILE_UNSUPPORTED:'当前 JDBC 档案支持本地日志下的全量或全量加增量。',
 JDBC_TARGET_OPTION_INVALID:'请检查目标连接器的专有配置字段。',
 MESSAGE_CONNECTOR_NOT_INSTALLED:'任务需要的消息目标连接器未安装。请将对应 JAR 加入控制端和执行节点的 classpath，然后重启。',
 MESSAGE_CONNECTOR_DEPENDENCY_UNAVAILABLE:'消息目标连接器缺少兼容的依赖。请核对其 SDK 版本与执行节点的 classpath。',
 CONNECTOR_SPI_VERSION_UNSUPPORTED:'连接器与当前核心版本不兼容。请安装兼容的连接器版本。',

 wizardMessageReview:'可直接填写资源名称。消费组、订阅或队列应供此任务专用。进入检查计划后，可预检已选资源并查看消息落库或转发格式。',
 wizardCheckState_OBSERVED:'已验证',wizardCheckState_BLOCKED:'阻断',wizardCheckState_UNCONFIRMED:'待验证',
 wizardCheck_SOURCE_PRIVILEGES:'源权限',wizardCheck_MAPPING:'同步映射',wizardAutoPreflight:'自动分配将在保存时决定执行节点。本次只验证上方所示节点。',
 wizardReadOnlyScope:'预检按节点和账号读取元数据或执行只读检查，未验证的项目会单独标出。',
 WIZARD_PERMISSION_CHECK_PENDING:'无法完整确认该范围的权限，请查看所选对象及账号。',
 WIZARD_TARGET_CHECK_UNAVAILABLE:'当前连接器未提供这项检查，请核对目标对象和权限。',
 WIZARD_PREREQUISITE_PENDING:'请先解决源端或映射的阻断项。',SOURCE_FAILED:'无法读取源对象，请检查连接和同步范围。',
 wizardChecks:'任务预检',wizardCheck_SOURCE_RESOURCE:'源对象',wizardCheck_DESTINATION_RESOURCE:'目标消息资源',
 wizardCheck_DESTINATION_STRUCTURE:'目标已有结构',wizardCheck_DESTINATION_PRIVILEGES:'目标权限',
 WIZARD_RESOURCE_OBSERVED:'已核查所配置的源资源。',WIZARD_CHECK_OBSERVED:'已完成读取检查。',
 WIZARD_DESTINATION_CHECK_FAILED:'无法核查目标。请检查连接、资源和权限。'
});
Object.assign(messages.en,{
 CATALOG_SNAPSHOT_PROVIDER_NOT_INSTALLED:'Install the product provider for source catalog and snapshots, then restart.',
 CATALOG_SNAPSHOT_TARGET_PROVIDER_NOT_INSTALLED:'Install the product provider for snapshot delivery, then restart.',
 JOURNAL_STORE_PROVIDER_NOT_INSTALLED:'Install the provider for this journal database, then restart.',
 JOURNAL_CONNECTION_PROFILE_UNAVAILABLE:'The journal connector needs a valid JDBC connection profile.',
 JOURNAL_TRANSACTION_DIALECT_UNAVAILABLE:'The journal connector needs a transaction dialect.',
 SOURCE_JOURNAL_OR_TARGET_FEEDBACK_LOOP:'The source and journal or destination point to the same database. Choose a separate journal or destination database.',
 SOURCE_JOURNAL_IDENTITY_UNAVAILABLE:'The source profile cannot verify this journal database. Use a source connector that supports the check, or select a legacy journal profile.',
 SOURCE_TARGET_IDENTITY_UNAVAILABLE:'The source profile cannot verify the external JDBC destination. Use a source connector that supports this check.',
 DATA_WORKSPACE_PROVIDER_NOT_INSTALLED:'Install the product provider for the data workspace, then restart.',
 STATEFUL_TARGET_PROVIDER_NOT_INSTALLED:'Check that the controller and executor include the required document or key-value target provider.',
 STATEFUL_TARGET_DEPENDENCY_UNAVAILABLE:'Check the executor artifact for the document or key-value target provider’s required dependency.',
 HISTORICAL_START_PROVIDER_NOT_INSTALLED:'Check that the executor includes the source provider required to verify a historical start.',
 ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED:'Install the required analytical destination provider on the controller and executor, then restart.',
 ANALYTICAL_TARGET_PROFILE_UNSUPPORTED:'This analytical profile requires a compatible source, a local journal and a task starting with a snapshot.',
 ANALYTICAL_TARGET_DEPENDENCY_UNAVAILABLE:'The installed analytical connector needs a compatible dependency.',
 JDBC_TARGET_PROVIDER_NOT_INSTALLED:'Install the required JDBC destination provider on the controller and executor, then restart.',
 JDBC_TARGET_ENGINE_PROVIDER_NOT_INSTALLED:'Install the JDBC writer engine required by this profile on the controller and executor, then restart.',
 JDBC_TARGET_PROFILE_UNSUPPORTED:'This JDBC profile supports a snapshot with optional incremental changes and a local journal.',
 JDBC_TARGET_OPTION_INVALID:'Check the product-specific destination options.',
 MESSAGE_CONNECTOR_NOT_INSTALLED:'This task requires a message connector that is missing. Add its JAR to the controller and executor classpaths, then restart.',
 MESSAGE_CONNECTOR_DEPENDENCY_UNAVAILABLE:'The message connector needs a compatible dependency. Verify its SDK version and the executor classpath.',
 CONNECTOR_SPI_VERSION_UNSUPPORTED:'The connector requires a different core SPI version. Install a compatible connector version.',

 wizardMessageReview:'You can enter resource names directly. Use a group, subscription, or queue dedicated to this task. The review step can check the selected resources and show the destination record or forwarding format.',
 wizardCheckState_OBSERVED:'Verified',wizardCheckState_BLOCKED:'Blocked',wizardCheckState_UNCONFIRMED:'Pending verification',
 wizardCheck_SOURCE_PRIVILEGES:'Source privileges',wizardCheck_MAPPING:'Synchronization mappings',
 wizardAutoPreflight:'Automatic placement chooses an executor when the task is saved. This preview covers the node shown above.',
 wizardReadOnlyScope:'Preflight inspects metadata and runs read-only checks with the selected accounts. Pending checks are shown individually.',
 WIZARD_PERMISSION_CHECK_PENDING:'This scope could not be fully checked. Review the account and selected objects.',
 WIZARD_TARGET_CHECK_UNAVAILABLE:'This connector does not provide this check. Review destination objects and permissions.',
 WIZARD_PREREQUISITE_PENDING:'Resolve the source or mapping blocker first.',SOURCE_FAILED:'The source objects could not be read. Review the connection and synchronization scope.',
 wizardChecks:'Task preflight',wizardCheck_SOURCE_RESOURCE:'Source resource',wizardCheck_DESTINATION_RESOURCE:'Destination resource',
 wizardCheck_DESTINATION_STRUCTURE:'Existing destination structure',wizardCheck_DESTINATION_PRIVILEGES:'Destination privileges',
 WIZARD_RESOURCE_OBSERVED:'The configured source resource was checked.',WIZARD_CHECK_OBSERVED:'Read-only check completed.',
 WIZARD_DESTINATION_CHECK_FAILED:'The destination could not be checked. Verify the connection, resource and permissions.'
});
function renderTargetProtocolReview(result){
 for(const view of Object.values(sourceRecoveryViews)){
  const evidence=view.targetPreflight?.(result,{text,t});
  if(evidence)return evidence;
 }
 return null;
}
function renderIndexPreview(result){
 const reviews=Object.values(window.RivomeshTargetIndexReviews||{}).map(read=>read(result)).filter(Boolean);
 const plans=[...(Array.isArray(result?.indexPlans)?result.indexPlans:[]),...reviews.flatMap(review=>review.entries||[])];
 const notices=reviews.flatMap(review=>review.notices||[]);
 if(!plans.length&&!notices.length)return null;
 const details=text('details'),list=text('ul');
 details.append(text('summary',t('indexPreview')));
 for(const plan of plans){
  const action=plan.action==='CREATE'&&(plan.unique||plan.targetUnique)?'CREATE_UNIQUE':plan.action;
  const table=plan.table||[plan.sourceDatabase,plan.sourceSchema,plan.sourceTable].filter(Boolean).join('.');
  const routed=plan.targetSchema&&plan.targetTable?table+' → '+plan.targetSchema+'.'+plan.targetTable:table;
  list.append(text('li',[plan.target||plan.targetId,routed,plan.sourceIndex,t('indexPlan_'+action)].join(' · ')));
 }
 if(list.children.length)details.append(list);
 for(const notice of notices)details.append(text('p',t(notice),'subtle'));
 if(result.indexPlansTruncated||reviews.some(review=>review.truncated))details.append(text('p',t('indexPreviewLimited'),'subtle'));
 return details;
}
function renderTaskStatus(body,task){
 const status=task.status,global=globalTasks(),grid=text('div','','status-grid');
 const finished=task.workerState==='SNAPSHOT_DONE';
 const key=taskStatusKey(task),recovering=['AUTO_REPLAY','REPLAY_WAIT','RESUME_PENDING'].includes(key);
 const rows=[
  ...(finished?[]:[['desiredTaskState',task.desired],['sharedState',recovering?key:status.run_state]]),['phase',status.phase],
  ...(recovering?[]:[[global||task.ratisRemote?'globalWorker':'worker',task.workerState]]),
  ...(sourceCaptureRetrying(task)?[['flowCapture','SOURCE_RETRYING']]:[]),
  ['captureSequence',status.captured_sequence??status.lastSequence],
  ['pendingTransactions',status.pending_transactions],
  ['executionObservation',task.statusAvailable?'currentObservation':task.observedAt?'staleTaskObservation':'noTaskObservation'],
  ['observed',task.observedAt?new Date(task.observedAt).toLocaleString():'—']
 ];
 if(global&&task.ownerControlState)rows.push(['ownerControlLease',task.ownerControlState]);
 if(!task.ownerNodeId&&session?.nodeId)rows.push(['ownerNode',session.nodeId]);
 if(task.formatVersion===1||global&&task.captureLeaseState)rows.push(['captureLease','lease_'+(task.captureLeaseState||'UNKNOWN')]);
 if(status.capture_lsn)rows.push(['captureLsn',status.capture_lsn]);
 if(status.capture_scn)rows.push(['captureScn',status.capture_scn]);
 for(const [key,value] of rows){
  const item=text('div');item.dataset.taskStatus=key;
  item.append(text('span',t(key)),text('strong',value==null?'—':t(String(value))));
  grid.append(item);
 }
 body.append(grid);
}
Object.assign(messages.zh,{
 ARCHIVED:'已归档',archive_task:'归档任务',restore_archived_task:'恢复归档任务',archivedAt:'归档时间',archivedBy:'归档人',
 TASK_ARCHIVED:'任务已归档，原配置和断点已保留。',TASK_ARCHIVE_RESTORED:'已恢复为停止状态，可从原断点启动。',
 TASK_ARCHIVE_STOP_REQUIRED:'停止任务并等待执行进程退出后，再归档。',TASK_NOT_ARCHIVED:'任务当前处于活动列表。',
 delete_archived_task:'删除归档任务',taskDeleteConfirmation:'输入任务 ID 确认',taskDeleteHelp:'任务将从列表移除。目标数据、日志和审计记录将保留，任务 ID 不可再次使用。',
 TASK_DELETE_CONFIRMATION_REQUIRED:'请输入一致的任务 ID。',TASK_DELETED:'归档任务已删除。'
});
Object.assign(messages.en,{
 ARCHIVED:'Archived',archive_task:'Archive task',restore_archived_task:'Restore archived task',archivedAt:'Archived at',archivedBy:'Archived by',
 TASK_ARCHIVED:'The task is archived. Its configuration and checkpoints are retained.',
 TASK_ARCHIVE_RESTORED:'The task is stopped and can start from its existing checkpoint.',
 TASK_ARCHIVE_STOP_REQUIRED:'Stop the task and wait for its Worker to exit before archiving.',
 TASK_NOT_ARCHIVED:'The task is currently in the active task list.',
 delete_archived_task:'Delete archived task',taskDeleteConfirmation:'Enter the task ID to confirm',taskDeleteHelp:'The task leaves the list. Target data, journals and audit records are retained, and the task ID is reserved.',
 TASK_DELETE_CONFIRMATION_REQUIRED:'Enter the matching task ID.',TASK_DELETED:'The archived task was deleted.'
});
function taskCreatorAccessAction(actions,task){
 if(!can('ACCOUNT_ADMIN')||!task.creatorAccessActive||globalTasks())return;
 const revoke=text('button',t('revokeTaskCreatorAccess'),'quiet');
 revoke.type='button';
 revoke.onclick=async()=>{
  if(!await confirmTaskAction(t('revokeTaskCreatorAccess'),task.id,t('revokeTaskCreatorHelp')))return;
  revoke.disabled=true;
  try{
   await api('/tasks/'+encodeURIComponent(task.id)+'/creator-access',{
    method:'DELETE',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},
    body:JSON.stringify({expectedRevision:task.creatorAccessRevision??task.revision})
   });
   await refresh();
  }catch(error){notify(error.message);}
  finally{revoke.disabled=false;}
 };
 actions.append(revoke);
}
function renderTaskArchival(actions,task,pending){
 if(globalTasks()||!can('TASK_CONFIG')||!task.revision||!['STOPPED','ARCHIVED'].includes(task.desired))return;
 const action=task.desired==='ARCHIVED'?'RESTORE_ARCHIVED_TASK':'ARCHIVE_TASK';
 const button=text('button',t(action.toLowerCase()),'quiet');
 button.dataset.taskArchival=action;
 button.disabled=pending||task.workerState!=='STOPPED';
 bindDetailAction(button,task,action);
 actions.append(button);
 if(action==='RESTORE_ARCHIVED_TASK'){
  const remove=text('button',t('delete_archived_task'),'quiet');
  remove.dataset.taskArchival='DELETE_ARCHIVED_TASK';remove.disabled=button.disabled;
  remove.onclick=()=>openTaskDelete(task);
  actions.append(remove);
 }
}
function openTaskDelete(task){
 taskDeleteDialog?.close();
 const operationId=requestId();
 const dialog=text('dialog'),form=text('form'),title=text('h2',t('delete_archived_task')),close=text('button',t('close'),'quiet');
 const label=text('label'),input=text('input'),id=text('code',task.id),message=text('p','','error');
 const footer=text('div'),submit=text('button',t('delete_archived_task'));
 submit.type='submit';submit.disabled=true;
 input.autocomplete='off';input.spellcheck=false;input.required=true;
 input.oninput=()=>{submit.disabled=input.value!==task.id;};
 label.append(text('span',t('taskDeleteConfirmation')),input);
 footer.append(submit);
 title.id='delete-task-heading';dialog.setAttribute('aria-labelledby',title.id);
 close.onclick=()=>dialog.close();
 dialog.addEventListener('close',()=>{dialog.remove();if(taskDeleteDialog===dialog)taskDeleteDialog=null;},{once:true});
 layoutDialog(dialog,title,close,[text('p',t('taskDeleteHelp')),id,label,message],footer,form);
 form.onsubmit=async event=>{
  event.preventDefault();
  if(submit.disabled||input.value!==task.id)return;
  submit.disabled=true;input.disabled=true;message.textContent='';
  try{
   const result=await api('/tasks/'+encodeURIComponent(task.id)+'/actions',{method:'POST',
    headers:{'Content-Type':'application/json','X-Request-ID':operationId},
    body:JSON.stringify({action:'DELETE_ARCHIVED_TASK',expectedRevision:task.revision,confirmedTaskId:input.value,
     ...(task.ownerNodeId?{expectedOwnerNodeId:task.ownerNodeId}:{})})});
   dialog.close();notify(t(result.desired==='DELETED'?'TASK_DELETED':'accepted'));await refresh();
  }catch(error){if(dialog.open){message.textContent=error.message;input.disabled=false;submit.disabled=false;}}
 };
 document.body.append(dialog);taskDeleteDialog=dialog;showManagedDialog(dialog);input.focus();
}
Object.assign(messages.zh,{
 structureBrowser:'查看数据库结构',structureEntry:'连接',structureSource:'源库',structureNamespace:'配置的库或 Schema',
 structureInstalled:'数据库实际结构',structureRefresh:'刷新结构',structureNext:'下一页',structurePrevious:'上一页',structurePage:'第 {page} 页',
 structureFindConnection:'搜索源或目标连接',structureNoConnectionMatch:'没有匹配的连接。',
 structureTableList:'同步范围内的表',structureFilter:'筛选本页表',structureNoMatch:'本页没有匹配的表。',
 structureSelectTable:'选择一张表查看字段、索引和约束。',structureColumns:'字段',structurePrimary:'主键',structureForeign:'外键',structureConstraints:'其他约束',structureIndexes:'索引',structureObserved:'读取时间',
 structureName:'名称',structureType:'类型',structureNullable:'允许空值',structureGenerated:'生成列',structurePosition:'顺序',
 structureSize:'长度或精度',structureScale:'小数位',structureColumn:'列名',structureReferencedCatalog:'引用库',structureReferencedSchema:'引用 Schema',
 structureReferencedTable:'引用表',structureReferencedColumn:'引用列',structureUnique:'唯一',structureDirection:'方向',
 structureUnavailable:'当前目标协议未提供数据库结构。',structureEmpty:'当前范围没有可见对象。',
 structureYes:'是',structureNo:'否',structureAscending:'升序',structureDescending:'降序',
 structureTable:'表',structureView:'视图',structureMaterializedView:'物化视图',
 structurePartial:'驱动未提供部分结构信息。',structureReading:'正在读取结构…',
 structureTimeout:'读取结构超时（15 秒）。请检查执行节点到数据库的网络和数据库状态，再刷新结构。',
 structureFailed:'读取结构失败。',structureConnectFailed:'无法连接数据库，请检查执行节点到数据库的网络和连接配置。',
 STRUCTURE_READ_BUSY:'执行节点正在读取其他结构。请稍后刷新。',
 STRUCTURE_NAMESPACE_NOT_CONFIGURED:'此库或 Schema 不在任务配置范围内。',
 STRUCTURE_NAMESPACE_NOT_VISIBLE:'已连接的数据库与任务中配置的数据库不同。',
 STRUCTURE_TABLE_NOT_CONFIGURED:'此表不在任务配置范围内。',STRUCTURE_TARGET_UNKNOWN:'此任务没有配置该目标。',
 STRUCTURE_PROFILE_UNSUPPORTED:'此连接档案暂不提供结构浏览。',STRUCTURE_TABLE_NOT_VISIBLE:'表不可见，可能已删除或读取权限已变更。',
 STRUCTURE_DETAIL_LIMIT:'此表的结构超过浏览器当前可显示的条目数。'
});
Object.assign(messages.en,{
 structureBrowser:'Browse database structure',structureEntry:'Connection',structureSource:'Source database',structureNamespace:'Configured database or schema',
 structureInstalled:'Live database structure',structureRefresh:'Refresh structure',structureNext:'Next page',
 structurePrevious:'Previous page',structurePage:'Page {page}',
 structureFindConnection:'Find a source or destination',structureNoConnectionMatch:'No connections match.',
 structureTableList:'Tables in scope',structureFilter:'Filter tables on this page',structureNoMatch:'No tables match on this page.',
 structureSelectTable:'Choose a table to see its columns, indexes and constraints.',structureColumns:'Columns',structurePrimary:'Primary key',structureForeign:'Foreign keys',structureConstraints:'Other constraints',structureIndexes:'Indexes',structureObserved:'Read at',
 structureName:'Name',structureType:'Type',structureNullable:'Nullable',structureGenerated:'Generated',structurePosition:'Position',
 structureSize:'Size or precision',structureScale:'Scale',structureColumn:'Column',structureReferencedCatalog:'Referenced database',structureReferencedSchema:'Referenced schema',
 structureReferencedTable:'Referenced table',structureReferencedColumn:'Referenced column',structureUnique:'Unique',structureDirection:'Direction',
 structureUnavailable:'This destination protocol does not expose database structure.',structureEmpty:'No visible objects in this scope.',
 structureYes:'Yes',structureNo:'No',structureAscending:'Ascending',structureDescending:'Descending',
 structureTable:'Table',structureView:'View',structureMaterializedView:'Materialized view',
 structurePartial:'The driver omitted some structure metadata.',structureReading:'Reading structure…',
 structureTimeout:'Reading metadata timed out after 15 seconds. Check the database and network from the execution node, then refresh.',
 structureFailed:'Failed to read metadata.',structureConnectFailed:'Cannot connect to the database. Check the connection settings and network from the execution node.',
 STRUCTURE_READ_BUSY:'The execution node is reading other structures. Refresh shortly.',
 STRUCTURE_NAMESPACE_NOT_CONFIGURED:'This database or schema is outside the configured task scope.',
 STRUCTURE_NAMESPACE_NOT_VISIBLE:'The connection is using a different database from the one configured for this task.',
 STRUCTURE_TABLE_NOT_CONFIGURED:'This table is outside the configured task scope.',
 STRUCTURE_TARGET_UNKNOWN:'This task has no destination with that ID.',
 STRUCTURE_PROFILE_UNSUPPORTED:'Structure browsing is unavailable for this connection profile.',
 STRUCTURE_TABLE_NOT_VISIBLE:'The table is not visible. It may have been removed or its read permissions may have changed.',
 STRUCTURE_DETAIL_LIMIT:'The table has more metadata entries than this browser can display.'
});
function renderStructureTable(section,title,rows,fields){
 if(!rows.length){section.append(text('p',t('structureEmpty'),'subtle'));return;}
 const table=text('table'),head=text('thead'),heading=text('tr'),body=text('tbody');
 for(const field of fields){
  const header=text('th',t('structure'+field[0].toUpperCase()+field.slice(1)));
  header.scope='col';heading.append(header);
 }
 for(const row of rows){
  const item=text('tr');
  for(const field of fields){
   let value=row[field];
   if(['nullable','generated','unique'].includes(field)){
    if(value===true||value==='YES')value=t('structureYes');
    else if(value===false||value==='NO')value=t('structureNo');
   }else if(field==='direction'){
    if(value==='A'||value==='ASC')value=t('structureAscending');
    else if(value==='D'||value==='DESC')value=t('structureDescending');
   }
   item.append(text('td',value==null||value===''?'—':String(value)));
  }
  body.append(item);
 }
 head.append(heading);table.append(head,body);
 table.setAttribute('aria-label',t(title));
 const wrapper=text('div','','structure-table');
 wrapper.tabIndex=0;wrapper.setAttribute('role','region');wrapper.setAttribute('aria-label',t(title));
 wrapper.append(table);section.append(wrapper);
}
function openDatabaseStructure(task){
 structureDialog?.close();
 const dialog=text('dialog','','structure-browser'),title=text('h2',t('structureBrowser'));
 const close=text('button',t('close'),'quiet'),entry=text('select'),namespace=text('select');
 const entryLabel=text('label'),namespaceLabel=text('label'),controls=text('div','','structure-controls');
 const section=text('section','','structure-selected'),observed=text('p','','subtle catalog-observation');
 const message=text('p','','subtle structure-message'),actions=text('div','','structure-footer'),paging=text('div','','structure-paging');
 const layout=text('div','','structure-layout'),objects=text('section','','structure-object-pane');
 const refresh=text('button',t('structureRefresh'),'quiet'),next=text('button',t('structureNext'),'quiet');
 const previous=text('button',t('structurePrevious'),'quiet'),pageStatus=text('span','','subtle structure-page');
 const list=text('div','','structure-objects'),filter=text('input'),filterLabel=text('label','','catalog-filter');
 const noMatch=text('p',t('structureNoMatch'),'subtle');noMatch.hidden=true;
 const listHeading=text('h3',t('structureTableList'),'catalog-section-title');
 listHeading.prepend(catalogObjectIcon('TABLE'));
 filter.type='search';filter.autocomplete='off';filterLabel.append(text('span',t('structureFilter')),filter);
 objects.append(listHeading,filterLabel,list,noMatch);layout.append(objects,section);
 section.append(text('p',t('structureSelectTable'),'subtle structure-empty'));
 filter.oninput=()=>{
  const query=filter.value.trim().toLowerCase();
  for(const button of list.children)button.hidden=!button.textContent.toLowerCase().includes(query);
  noMatch.hidden=!list.children.length||[...list.children].some(button=>!button.hidden);
 };
 let choices=[],sequence=0,cursor=null,table=null,offsets=[null],activePage=0,activeGroup='columns';
 title.id='database-structure-heading';dialog.setAttribute('aria-labelledby',title.id);
 observed.setAttribute('aria-live','polite');message.setAttribute('role','status');
 entryLabel.append(text('span',t('structureEntry')),entry);namespaceLabel.append(text('span',t('structureNamespace')),namespace);
 controls.append(entryLabel,namespaceLabel);
 pageStatus.setAttribute('role','status');
 paging.hidden=true;
 paging.append(pageStatus,previous,next);actions.append(refresh,paging);
 layoutDialog(dialog,title,close,[controls,observed,message,layout],actions);
 close.onclick=()=>dialog.close();
 let request;
 dialog.addEventListener('close',()=>{request?.abort();dialog.remove();if(structureDialog===dialog)structureDialog=null;},{once:true});
 refresh.disabled=previous.disabled=next.disabled=true;
 const option=(name,value)=>{const item=text('option',name);item.value=value;return item;};
 function showDetails(found){
  const heading=text('h3',found.name,'catalog-section-title structure-name');
  heading.prepend(catalogObjectIcon(catalogObjectKind('TABLE',found.type)));
  const typeLabel={'TABLE':'structureTable','BASE TABLE':'structureTable','VIEW':'structureView',
    'MATERIALIZED VIEW':'structureMaterializedView'}[String(found.type).toUpperCase()];
  const identity=text('div','','structure-identity');
  identity.append(heading,text('span',typeLabel?t(typeLabel):found.type||'','structure-type'));
  section.replaceChildren(identity);
  const groups=[
   ['columns','structureColumns',['name','type','nullable','size','scale','generated','position'],'COLUMN'],
   ['primaryKeys','structurePrimary',['name','column','position'],'KEY'],
   ['foreignKeys','structureForeign',['name','column','position','referencedCatalog','referencedSchema','referencedTable','referencedColumn'],'KEY'],
   ['constraints','structureConstraints',['name','type'],'KEY'],
   ['indexes','structureIndexes',['name','column','type','position','unique','direction'],'INDEX']
  ].filter(([group])=>group==='columns'||found[group]?.length);
  const navigation=text('div','','structure-properties'),fields=text('div','','structure-fields');
  navigation.setAttribute('role','group');navigation.setAttribute('aria-label',t('structureInstalled'));
  function display(group){
   const [key,label,keys]=group;
   activeGroup=key;
   for(const item of navigation.children)item.setAttribute('aria-pressed',String(item.dataset.structureGroup===key));
   fields.replaceChildren();
   renderStructureTable(fields,label,found[key]||[],keys);
  }
  for(const group of groups){
   const [key,label,,icon]=group,button=text('button','','quiet');
   button.type='button';button.dataset.structureGroup=key;
   button.append(catalogObjectIcon(icon),text('span',t(label)));
   button.onclick=()=>display(group);
   navigation.append(button);
  }
  section.append(navigation,fields);
  display(groups.find(([key])=>key===activeGroup)||groups[0]);
  if(found.unavailable?.length)section.append(text('p',t('structurePartial'),'subtle structure-limit-note'));
 }
 async function load(selection,draw){
  const ticket=++sequence;refresh.disabled=previous.disabled=next.disabled=true;
  request?.abort();
  const current=request=new AbortController();
  const timeout=setTimeout(()=>current.abort(),15000);
  message.className='subtle structure-message';message.setAttribute('role','status');
  observed.textContent='';
  message.textContent=t('structureReading');
  try{
   const result=await resourceApi('/tasks/'+encodeURIComponent(task.id)+'/structure',{method:'POST',signal:current.signal,
    headers:{'Content-Type':'application/json'},body:JSON.stringify({expectedRevision:task.revision,selection})});
   if(!dialog.open||ticket!==sequence)return;
   if(result.revision!==task.revision)throw new Error(explain('REVISION_CHANGED'));
   message.textContent='';
   if(result.observedAt)observed.textContent=[result.catalog,result.schema,result.ownerNodeId,
    t('structureObserved')+' · '+new Date(result.observedAt).toLocaleString()].filter(Boolean).join(' · ');
   draw(result);
  }catch(error){
   if(!dialog.open||ticket!==sequence)return;
   const connection=/^(SQL_08|SOURCE_CONNECTION_UNAVAILABLE|STRUCTURE_CONNECTION_FAILED)/.test(error.code||'');
   message.className='callout warning structure-message';message.setAttribute('role','alert');
   message.textContent=current.signal.aborted?t('structureTimeout'):connection
    ?t('structureConnectFailed')+' ['+error.code+']'
    :[t('structureFailed'),error.code?error.message:''].filter(Boolean).join(' ');
   section.replaceChildren();
   if(!selection.table){layout.hidden=true;paging.hidden=true;}
  }finally{
   clearTimeout(timeout);
   if(dialog.open&&ticket===sequence){
    refresh.disabled=choices.length>0&&(!choices[Number(entry.value)]?.available||!namespace.value);
    previous.disabled=activePage===0||refresh.disabled;
    next.disabled=!cursor||refresh.disabled;
   }
  }
 }
 function selection(){return {target:choices[Number(entry.value)]?.id,namespace:namespace.value};}
 function readTable(button,name){
  table=name;activeGroup='columns';
  section.replaceChildren();
  list.querySelector('[aria-current]')?.removeAttribute('aria-current');
  button.setAttribute('aria-current','true');
  load({...selection(),table:name},detail=>showDetails(detail.table));
 }
 function page(index,offset,focus=false){
  ++sequence;table=null;request?.abort();
  message.className='subtle structure-message';message.setAttribute('role','status');
  section.replaceChildren(text('p',t('structureSelectTable'),'subtle structure-empty'));list.replaceChildren();
  noMatch.hidden=true;filter.value='';
  layout.hidden=false;
  const available=choices[Number(entry.value)]?.available;
  if(!available||!namespace.value){
   message.textContent=t(available?'structureEmpty':'structureUnavailable');
   layout.hidden=true;pageStatus.textContent='';paging.hidden=true;
   previous.disabled=next.disabled=refresh.disabled=true;
   return;
  }
  load({...selection(),after:offset},result=>{
   activePage=index;offsets[index]=offset;cursor=result.next||null;
   pageStatus.textContent=t('structurePage').replace('{page}',String(index+1));
   paging.hidden=index===0&&!cursor;
   for(const name of result.tables){
    const button=text('button','','catalog-object-name');button.type='button';
    button.append(catalogObjectIcon('TABLE'),text('span',name));
    button.onclick=()=>readTable(button,name);
    list.append(button);
   }
   if(!result.tables.length)section.replaceChildren(text('p',t('structureEmpty'),'subtle structure-empty'));
   if(focus)filter.focus({preventScroll:true});
   if(index===0&&!cursor&&result.tables.length===1)readTable(list.firstElementChild,result.tables[0]);
  });
 }
 function resetPage(){
  cursor=null;activePage=0;offsets=[null];pageStatus.textContent='';paging.hidden=true;
  page(0,null);
 }
 function setNamespaces(){
  observed.textContent='';
  const scopes=choices[Number(entry.value)]?.namespaces||[];
  namespace.replaceChildren(...scopes.map(name=>option(name,name)));
  namespace.disabled=!scopes.length;
  resetPage();
 }
 const decorateEntry=()=>window.RivomeshConnections?.decorateProduct(entry,{
  compact:true,searchLabel:'structureFindConnection',emptyLabel:'structureNoConnectionMatch'
 });
 entry.onchange=()=>{decorateEntry();setNamespaces();};
 namespace.onchange=()=>{observed.textContent='';resetPage();};
 refresh.onclick=()=>{
  if(!choices.length)loadConfiguration();
  else if(table===null)page(activePage,offsets[activePage]);
  else load({...selection(),table},result=>showDetails(result.table));
 };
 next.onclick=()=>{if(cursor)page(activePage+1,cursor,true);};
 previous.onclick=()=>{if(activePage>0)page(activePage-1,offsets[activePage-1],true);};
 document.body.append(dialog);structureDialog=dialog;showManagedDialog(dialog);
 loadConfiguration();
 function loadConfiguration(){
 load({},result=>{
   choices=[result.configuration.source,...result.configuration.targets];
   entry.replaceChildren(...choices.map((choice,index)=>{
    const name=choice.id||t('structureSource');
    const product=window.RivomeshConnections?.productLabel(choice.product)||choice.product;
    const item=option(name+' · '+product,String(index));
    item.dataset.product=choice.product;
    item.dataset.pickerName=name;item.dataset.pickerContext=product;
    return item;
   }));
   decorateEntry();
   setNamespaces();
  });
 }
}

Object.assign(messages.zh,{migrate_local_journal:'迁移本地日志',
 localJournalMigrationApply:'迁移并保留原文件',localJournalMigrationOffline:'停止使用此日志的 Worker。迁移会保留原文件和确认位点，任务保持停止。',
 LOCAL_JOURNAL_MIGRATION_APPLIED:'本地日志已迁移，原文件和确认位点已保留。',
 LOCAL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED:'等待使用此日志的进程释放文件后再试。',
 journalMigrationOffline:'先备份日志并停止连接此 Schema 的 Worker。迁移保留原确认位点，任务保持停止。',
 journalMigrationApply:'日志已备份，执行迁移',
 JOURNAL_OBJECT_MIGRATION_STOP_WORKER_REQUIRED:'先停止任务，并等待其 Worker 退出。'});
Object.assign(messages.en,{migrate_local_journal:'Migrate the local journal',
 localJournalMigrationApply:'Migrate and keep the original file',localJournalMigrationOffline:'Stop Workers using this journal. Migration preserves the original file and checkpoints and leaves the task stopped.',
 LOCAL_JOURNAL_MIGRATION_APPLIED:'The local journal has been migrated. The original file and checkpoints are retained.',
 LOCAL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED:'Wait for all processes using this journal to release the file and retry.',
 journalMigrationOffline:'Back up the journal and stop Workers using this schema. Migration preserves the checkpoints and leaves the task stopped.',
 journalMigrationApply:'Journal backed up, apply migration',
 JOURNAL_OBJECT_MIGRATION_STOP_WORKER_REQUIRED:'Stop the task and wait for its Worker to exit.'});
function taskMetricsButton(task,subscription){
 const remote=task.ratisRemote||task.ownerNodeId&&session?.nodeId&&task.ownerNodeId!==session.nodeId;
 if(remote&&!session?.ratisTaskCommands)return null;
 const path='/tasks/'+encodeURIComponent(task.id)+'/metrics';
 return window.RivomeshWorkspaceMetrics?.button(path,subscription?{subscription}:{},
  subscription?task.id+' · '+subscription:task.id,subscription?'subscription':'flow');
}
function taskDetailSections(root){
 const counts=new Map();
 return [...root.querySelectorAll('details')].map(section=>{
  const label=section.querySelector(':scope > summary')?.textContent||'';
  const scope=section.closest('[data-task-operation]')?.dataset.taskOperation||'';
  const key=JSON.stringify([scope,label]),position=counts.get(key)||0;
  counts.set(key,position+1);
  return {section,key:JSON.stringify([key,position])};
 });
}
Object.assign(messages.zh,{
 taskRuntimeTuning:'调整运行参数',taskRuntimeTuningHelp:'保存后在下次启动任务时生效。',
 taskTuningSaved:'运行参数已保存。',taskJournalBytes:'同步日志容量上限（字节）',TASK_TUNING:'调整运行参数',
 TASK_TUNING_INVALID:'请核对批次大小、轮询间隔和同步日志容量。'
});
Object.assign(messages.en,{
 taskRuntimeTuning:'Adjust runtime settings',taskRuntimeTuningHelp:'Changes apply the next time the task starts.',
 taskTuningSaved:'Runtime settings saved.',taskJournalBytes:'Journal capacity (bytes)',TASK_TUNING:'Adjust runtime settings',
 TASK_TUNING_INVALID:'Check the batch size, polling interval and journal capacity.'
});
function openTaskTuning(task,page){
 if(!task.tuning||(page?page!==tenantPage||!task.canTune:!canControlTask(task.id)))return;
 const dialog=text('dialog'),title=text('h2',t('taskRuntimeTuning')),close=text('button','×','quiet');
 const form=text('form'),feedback=text('p','','subtle'),save=text('button',t('saveTask'),'primary');
 title.id='task-tuning-title';dialog.setAttribute('aria-labelledby',title.id);
 close.type='button';close.setAttribute('aria-label',t('connectionClose'));close.onclick=()=>dialog.close();
 form.id='task-tuning-form';save.type='submit';save.setAttribute('form',form.id);
 feedback.setAttribute('role','status');form.append(text('p',t('taskRuntimeTuningHelp'),'subtle'));
 const fields=new Map();
 for(const [key,label,min,max] of [
  ['chunkSize','configurationChunk',1,10000],['pollIntervalMillis','configurationPoll',10,Number.MAX_SAFE_INTEGER],
  ['journalMaxBytes','taskJournalBytes',1,Number.MAX_SAFE_INTEGER]
 ]){
  const row=text('label',t(label)),input=text('input');
  input.type='number';input.step='1';input.min=min;input.max=max;input.required=true;input.value=task.tuning[key];
  row.append(input);form.append(row);fields.set(key,input);
 }
 let id=requestId();
 form.addEventListener('input',()=>{id=requestId();});
 form.onsubmit=async event=>{
  event.preventDefault();if(save.disabled||page&&page!==tenantPage)return;
  const entries=[...fields].map(([key,input])=>[key,input.valueAsNumber]).filter(([key,value])=>value!==task.tuning[key]);
  if(!entries.length){dialog.close();return;}
  save.disabled=true;feedback.textContent='';
  try{
   const receipt=await resourceApi('/tasks/'+encodeURIComponent(task.id)+'/tuning',{
    method:'PUT',headers:{'Content-Type':'application/json','X-Request-ID':id},
    body:JSON.stringify({expectedRevision:task.revision,tuning:Object.fromEntries(entries)})
   });
   dialog.close();
   if(receipt.requestId)notifyPlacement(receipt);
   else notify(t('taskTuningSaved'));
   if(page)await loadTenantTasks(page);else await refresh();
  }catch(error){feedback.textContent=error.message;}
  finally{save.disabled=false;}
 };
 layoutDialog(dialog,title,close,[form,feedback],save);
 const dismiss=()=>dialog.close();
 page?.controller.signal.addEventListener('abort',dismiss,{once:true});
 dialog.addEventListener('close',()=>{page?.controller.signal.removeEventListener('abort',dismiss);dialog.remove();},{once:true});
 document.body.append(dialog);showManagedDialog(dialog);
}
function appendTopologyActions(actions,task){
 for(const [section,key,id] of [['addition','configurationAddDestination','task-add-destination'],
  ['routes','configurationReviewRoutes','task-review-routes'],['bindings','configurationRevisionReview','task-connection-revisions']]){
  const button=text('button',t(key),'quiet');
  button.id=id;button.type='button';button.onclick=()=>window.RivomeshEditor.open(task,section);
  actions.append(button);
 }
}
function canManageCapture(){
 return session?.tenantChoices?tenantAdministrator():can('TASK_CONFIG');
}
function appendCaptureExclusions(body,task){
 if(task.status?.hasSourceExclusions){
  const gap=text('section','','callout warning');
  gap.append(text('p',t('sourceExclusionOpen')));
  sourceRecoveryViews[task.sourceType]?.exclusionNotice?.(gap,task,{text,t});
  if(canManageCapture()){
   const view=text('button',t('viewCaptureExclusions'),'quiet');
   view.onclick=()=>openCaptureExclusions(task);
   gap.append(view);
  }
  body.append(gap);
 }
}
function renderDetail(task){
 const root=$('task-detail');
 if(!task){delete root.dataset.renderedTask;root.replaceChildren(text('div',t('selectTask'),'empty'));return;}
 const sections=root.dataset.renderedTask===task.id
  ?new Map(taskDetailSections(root).map(({section,key})=>[key,section.open])):new Map();
 const sameTask=root.dataset.renderedTask===task.id;
 root.dataset.renderedTask=task.id;
 const body=text('div','','detail-body'),title=text('div','','detail-title'),heading=text('div');const products=text('div','','task-products task-detail-products');renderTaskProducts(products,task);if(products.childElementCount)heading.append(products);heading.append(text('h3',task.id),text('p',task.sourceCluster,'subtle'));if(task.createdBy)heading.append(text('p',t('createdBy')+': '+task.createdBy+' ('+t('ROLE_'+task.createdRole)+')','subtle'));
 const indicator=(sameTask&&root.querySelector('.detail-title > .task-status-badge'))||text('span','','task-status-badge');
 const progress=(sameTask&&root.querySelector('.task-detail-progress'))||taskProgressElement('task-detail-progress');
 const statusKey=taskStatusKey(task);
 renderTaskBadge(indicator,statusKey);renderTaskProgress(progress,task,statusKey);
 title.append(heading,indicator);body.append(title,progress);
 appendSourceProgress(root,body,task);
 const actions=text('div','','detail-actions'),pending=task.operations.some(x=>x.status==='PENDING');
 const archived=task.desired==='ARCHIVED';
 const journalState=task.status.run_state;
 const maintenance=journalState==='MAINTENANCE';
 const clusterTask=globalTasks()||task.ratisRemote||session?.ratisTaskCommands;
 const requiresResume=['PAUSED','ERROR'].includes(journalState);
 const running=task.desired==='RUNNING'&&task.workerState==='RUNNING';
 const stopped=task.desired==='STOPPED'&&task.workerState==='STOPPED';
 const finished=task.workerState==='SNAPSHOT_DONE';
 const primary=requiresResume?'RESUME':running?'PAUSE':finished?null:'START';
 const recovering=['AUTO_REPLAY','REPLAY_WAIT','RESUME_PENDING'].includes(statusKey);
 const blocked={START:finished||maintenance||running||requiresResume,STOP:stopped,
  PAUSE:finished||maintenance||task.desired==='PAUSED'||journalState==='PAUSED',
  RESUME:recovering||task.statusAvailable===false||!requiresResume};
 if(archived&&task.archivedAt)body.append(text('p',t('archivedAt')+' · '+new Date(task.archivedAt).toLocaleString()+'  '+t('archivedBy')+' · '+task.archivedBy,'subtle'));
 if(!task.configurationReadOnly)renderTaskArchival(actions,task,pending);
 taskCreatorAccessAction(actions,task);
 const metricsHistory=taskMetricsButton(task);if(metricsHistory)actions.append(metricsHistory);
 if(!task.configurationReadOnly&&task.formatVersion===1&&task.revision&&can('TASK_CONFIG')&&(!globalTasks()||session?.ratisTaskCommands)){
  const structure=text('button',t('structureBrowser'),'quiet');
  structure.dataset.databaseStructure='';structure.onclick=()=>openDatabaseStructure(task);actions.append(structure);
 }
 if(!archived)for(const action of ['CHECK','START','STOP','PAUSE','RESUME']){
  const label=action==='STOP'&&task.workerSlotOccupied===false&&(finished||requiresResume||task.workerState==='START_BLOCKED')?'taskStopIntent':action==='STOP'&&clusterTask?'globalStop':action==='PAUSE'&&!clusterTask?'localPause':action.toLowerCase();
  const button=text('button',t(label),action===primary?'primary':'');
  button.dataset.taskAction=action;
  if(action==='RESUME'&&recovering)button.title=t(statusKey==='RESUME_PENDING'?'replayQueue':'replayBusy');
  button.disabled=Boolean(task.configurationReadOnly)||!canControlTask(task.id)||pending||Boolean(blocked[action]);
  bindDetailAction(button,task,action);
  actions.append(button);
 }
 if(task.tuning&&canControlTask(task.id)&&!task.configurationReadOnly){
  const tune=text('button',t('taskRuntimeTuning'),'quiet');
  tune.type='button';tune.dataset.taskTuning='';tune.disabled=pending;
  tune.onclick=()=>openTaskTuning(task);actions.append(tune);
 }
 const configure=text('button',t('configuration'),'quiet');
 configure.disabled=!can('TASK_CONFIG')||!window.RivomeshEditor;
 configure.onclick=()=>window.RivomeshEditor.open(task);
 actions.append(configure);
 if(!task.configurationReadOnly&&!configure.disabled&&task.revision){
  const exportYaml=text('button',t('configurationExport'),'quiet');
  exportYaml.id='task-export-yaml';
  exportYaml.onclick=()=>window.RivomeshEditor.downloadSaved(task,exportYaml);
  actions.append(exportYaml);
  if(!archived&&task.formatVersion===1&&can('ACCOUNT_ADMIN')){
   appendTopologyActions(actions,task);
  }
 }
 const handoff=archived?null:window.RivomeshHandoff?.button(task);
 if(handoff)actions.append(handoff);
 const released=task.workerSlotOccupied===false&&(finished||requiresResume||task.workerState==='START_BLOCKED');
 const scope=released?'taskSlotReleased':task.ratisRemote||session?.ratisTaskCommands?'ratisTaskScope':globalTasks()?'globalScope':'scope';
 if(task.schemaReplay?.stages?.length)body.append(text('p',replayTimings(task.schemaReplay),'subtle'));
 body.append(actions,text('div',t(recovering?(statusKey==='RESUME_PENDING'?'replayQueue':'replayBusy'):scope),'callout'));
 if(task.ownerNodeId)body.append(text('p',t('ownerNode')+': '+task.ownerNodeId+' · '+t(task.ownerState||'UNKNOWN'),'callout'));
 if(task.ownerObservedAt)body.append(text('p',t('ownerObserved')+': '+new Date(task.ownerObservedAt).toLocaleString(),'subtle'));
 if(task.configurationPending)body.append(text('p',t('configurationPending'),'callout warning'));
 if(task.configurationProjectionPending)body.append(text('p',t('CONFIG_PROJECTION_PENDING'),'callout warning'));
 sourceRecoveryViews[task.sourceType]?.taskNotice?.(body,task,{text,t});
 if(maintenance){
  const held=task.status.error_code;
  const codes=capabilities.flatMap(row=>row.analyticalConnector?.wizard?.maintenanceCode||[]);
  const hold=codes.find(code=>held?.startsWith(code+'_'))||(!held?codes[0]:null);
  const jdbcHold=Object.values(legacyJdbcProfiles).find(profile=>profile.receiptMigration?.maintenanceCode&&held?.startsWith(profile.receiptMigration.maintenanceCode+'_'));
  const prefix=jdbcHold?.receiptMigration.maintenanceCode||hold;
  const code=prefix?prefix+'_ACTIVE':'MAINTENANCE';
  const guidance=text('div','','callout warning');
  const instructions=text('button',t('operationsGuide'),'quiet');
  instructions.type='button';
  instructions.id='maintenance-operations';
  instructions.onclick=()=>openOperationsGuide(jdbcHold?'operations-migration':'operations-analytical');
  guidance.append(text('p',t(code)),instructions);
  body.append(guidance);
 }
 const startup=!archived&&workerStartupNotice(task);
 if(startup)body.append(startupNoticeCard(startup));
 const faultShown=!recovering&&(hasPrioritySourceFault(task)||!archived&&startup?.state!=='START_BLOCKED')&&renderPipelineFault(body,task);
 if(task.formatVersion===1&&can('TASK_READ')&&(!faultShown||!can('ACCOUNT_ADMIN')))body.append(workerDiagnosticsButton(task));
 appendCaptureExclusions(body,task);
 if(task.problem)body.append(text('div',task.problem==='NOT_INITIALIZED'?t('uninitialized'):(task.statusAvailable?'':t('stale')+' ')+explain(task.problem),'callout warning'));
 if(task.journalMigrationAction&&can('TASK_CONFIG')){
  const migration=text('details','','callout warning');
  const local=task.journalMigrationAction==='MIGRATE_LOCAL_JOURNAL';
  const apply=text('button',t(local?'localJournalMigrationApply':'journalMigrationApply'),'quiet');
  apply.dataset.journalMigration='';apply.disabled=pending;
  apply.onclick=()=>command(task,task.journalMigrationAction);
  migration.append(text('summary',t(task.journalMigrationAction.toLowerCase())),text('p',t(local?'localJournalMigrationOffline':'journalMigrationOffline')),apply);
  body.append(migration);
 }
 renderTaskObservations(body,task);
 renderSubscriptions(body,task,pending||archived);
 if(can('TASK_CONFIG'))renderPreparedSourceCut(body,task);
 const details=text('details');
 details.append(text('summary',t('position')),text('pre',JSON.stringify(task.status,null,2)));
 body.append(details,text('h2',t('history')));
 renderTaskHistory(body,task,pending);
 if(!archived){window.RivomeshValidation?.render(body,task,pending);window.RivomeshRecovery?.render(body,task);}
 for(const {section,key} of taskDetailSections(body)){
  if(sections.has(key))section.open=sections.get(key);
 }
 root.replaceChildren(body);
}

Object.assign(messages.zh,{checkDetailsNode:'核查节点'});
Object.assign(messages.en,{checkDetailsNode:'Checking node'});
function renderTaskObservations(body,task){
 renderTaskStatus(body,task);
 const {status}=task,v1=task.formatVersion===1;
 if(v1)renderTaskFlow(body,task);
 const quota=Number(status.maxBytes);
 if(v1&&quota>0){
  const used=Number(status.pendingBytes||0)+Number(status.snapshotBytes||0)+Number(status.identityBytes||0);
  const storage=text('section','','callout'+(used/quota>.8?' warning':''));
  const progress=document.createElement('progress');
  progress.max=quota;progress.value=used;progress.setAttribute('aria-label',t('journal'));
  storage.append(text('strong',t('journal')+': '+formatStorage(used)+' / '+formatStorage(quota)),progress,text('p',t('journalUsageHelp')));
  body.append(storage);
 }
 if(!status.tables?.length)return;
 const table=text('table'),head=text('tr');
 for(const label of ['table',v1?'sourceSnapshotRows':'copied','snapshot'])head.append(text('th',t(label)));
 table.append(head);
 for(const row of status.tables){
  const tr=text('tr');
  tr.append(text('td',row.table),text('td',Number(row.copiedRows).toLocaleString()),text('td',t(row.done?'complete':'pending')));
  table.append(tr);
 }
 if(v1)body.append(text('p',t('sourceSnapshotHelp'),'subtle'));
 body.append(table);
 if(Number(status.table_count)>status.tables.length)
  body.append(text('p',t('tablePreview')+status.tables.length+' / '+status.table_count,'subtle'));
}
function formatStorage(bytes){
 return window.RivomeshConnectionMetrics?.formatQuantity(bytes,'bytes')||bytes+' B';
}
function renderTaskHistory(body,task,pending){
 const history=text('div','','history');
 for(const op of task.operations.slice(-8).reverse()){
  const row=text('div');if(op.id)row.dataset.taskOperation=op.id;
  const actor=op.actorId?' · '+op.actorId+' ('+t('ROLE_'+op.actorRole)+')':'';
  row.append(text('span',t(op.action.toLowerCase())+' · '+(op.code?explain(op.code):op.status)+actor),badge(op.status));
  if(op.deliveryStatus&&op.deliveryStatus!==op.status)row.append(badge(op.deliveryStatus));
  const check=op.result?.checkExecution;
  if(op.action==='CHECK'&&check?.nodeId&&check.observedAt){
   const time=text('time',new Date(check.observedAt).toLocaleString());
   time.dateTime=check.observedAt;
   const observation=text('div','','subtle check-observation');
   observation.append(t('checkDetailsNode')+' · ',text('code',check.nodeId),' · ',time);
   row.append(observation);
  }
  for(const detail of [window.RivomeshRecovery?.receiptAction?.(task,op),renderIndexPreview(op.result),renderTargetProtocolReview(op.result),
   renderTableRoutes(op.result),renderProjection(op.result)])if(detail)row.append(detail);
  if(op.result&&Object.keys(op.result).length){
   const details=text('details');
   details.append(text('summary',t('operationDetails')),text('pre',JSON.stringify(maskPlan(op.result),null,2)));
   row.append(details);
  }
  const plan=op.result?.exclusionPlan;
  if(plan&&op.action==='CAPTURE_RETAIN'&&op.status==='SUCCEEDED'&&task.statusAvailable&&task.status.run_state==='ERROR'
   &&task.status.error_count===plan.errorGeneration&&!pending&&canManageCapture()){
   const review=text('button',t('reviewCaptureExclusion'),'quiet');
   review.onclick=()=>openCaptureExclusion(task,plan);
   row.append(review);
  }
  if(op.failureEvidenceId&&op.status==='SUCCEEDED'&&session?.recoveryReview&&(tenantAdministrator()||can('TASK_CONFIG'))){
   const review=text('button',t('viewFailureEvidence'),'quiet');
   review.onclick=()=>openFailureEvidence(task,op.failureEvidenceId);
   row.append(review);
  }
  history.append(row);
 }
 body.append(history);
}
function bindDetailAction(button,task,action,subscription){
 button.type='button';
 if(action!=='CHECK')button.setAttribute('aria-haspopup','dialog');
 button.onclick=async()=>{
  const id=subscription?task.id+' · '+subscription.id:task.id;
  if(action!=='CHECK'&&!await confirmTaskAction(button.textContent,id,t('taskHint_'+action)))return;
  const current=latest.tasks.find(row=>row.id===task.id);
  if(!current||selected!==task.id||current.revision!==task.revision||current.desired!==task.desired
   ||current.operations?.some(op=>op.status==='PENDING')
   ||action==='RESUME'&&current.status.error_count!==task.status.error_count
   ||subscription&&!current.status.subscriptions?.some(s=>s.id===subscription.id&&s.state==='PAUSED'
     &&s.errorGeneration===subscription.errorGeneration)){
   taskFeedback(task.id,t('taskStateChanged'),true);return;
  }
  button.disabled=true;
  try{await command(task,action,subscription,true);}finally{button.disabled=false;}
 };
}
async function command(task,action,subscription,inline=false){
 try{
  const result=await api('/tasks/'+encodeURIComponent(task.id)+'/actions',{
   method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},
   body:JSON.stringify({action,expectedRevision:task.revision,
    errorCount:subscription?subscription.errorGeneration:(task.status.error_count??-1),
    ...(subscription?{subscriptionId:subscription.id}:{}),
    ...(task.ratisRemote&&task.ownerNodeId?{expectedOwnerNodeId:task.ownerNodeId}:{})})
  });
  if(inline)taskFeedback(task.id,t('accepted'));else notify(t('accepted'));
  await refresh();
  return result;
 }catch(error){
  if(inline)taskFeedback(task.id,taskActionError(error.code,error.message),true);else notify(error.message);
  await refresh();
 }
}
Object.assign(messages.zh,{adapterRecoverySkip:'跳过事务',adapterRecoveryCompensation:'前镜像补偿',adapterRecoveryRebuild:'重建',adapterRecovery_REVIEWED_LOCAL_TRANSACTION:'需审阅的本地事务',adapterRecovery_REVIEWED_BEFORE_IMAGES:'使用已审阅的前镜像',adapterRecovery_MANUAL_NEW_BASELINE:'人工规划新基线',adapterRecovery_UNAVAILABLE:'不可用'});
Object.assign(messages.en,{adapterRecoverySkip:'Skip transaction',adapterRecoveryCompensation:'Compensation',adapterRecoveryRebuild:'Rebuild',adapterRecovery_REVIEWED_LOCAL_TRANSACTION:'Reviewed local transaction',adapterRecovery_REVIEWED_BEFORE_IMAGES:'Reviewed before-images',adapterRecovery_MANUAL_NEW_BASELINE:'Plan a new baseline manually',adapterRecovery_UNAVAILABLE:'Unavailable'});
Object.assign(messages.zh,{
 adapterVerification_LOCAL_MULTI_CONTAINER:'本机多容器验收。使用原持久化数据恢复后，积压消息补发并可消费。',
 adapterVerification_LOCAL_DOCKER_AMD64:'首版功能已通过本机 Docker linux/amd64 验收。宿主机为 ARM64，容器以模拟方式运行。',
 adapterRecoveryReceipt:'故障回执',adapterRecoveryNotice:'缺口通知',
 adapterRecovery_NATIVE_MATERIALIZED_PRECEDING_COMMIT:'分析目标原生前序 COMMIT',
 adapterRecovery_NATIVE_BROKER_PRECEDING_COMMIT:'消息代理原生前序 COMMIT',
 reviewMaterializedReceipt:'核对目标回执',materializedReceiptVerified:'已核对故障前最近一笔已确认回执。',
 publicationRejectedBeforeSend:'当前发布日志记录了发送前拒绝。',
 publicationSendAttempted:'当前发布日志记录了发送尝试。需核对 Broker 的实际状态。',
 publicationNoAttemptEvidence:'当前发布日志没有这笔事务的发送阶段记录。',
 materializedReceiptSequence:'已确认序列',materializedReceiptDigest:'原生回执摘要'
});
Object.assign(messages.en,{
 adapterVerification_LOCAL_MULTI_CONTAINER:'Local multi-container verification. After recovery with the original data, consumers receive the retained backlog.',
 adapterVerification_LOCAL_DOCKER_AMD64:'First-release functional verification in local Docker. The ARM64 host ran linux/amd64 containers under emulation.',
 adapterRecoveryReceipt:'Failure receipt',adapterRecoveryNotice:'Gap notice',
 adapterRecovery_NATIVE_MATERIALIZED_PRECEDING_COMMIT:'Native analytical preceding COMMIT',
 adapterRecovery_NATIVE_BROKER_PRECEDING_COMMIT:'Native broker preceding COMMIT',
 reviewMaterializedReceipt:'Check destination receipt',materializedReceiptVerified:'Verified the exact receipt preceding the failure.',
 publicationRejectedBeforeSend:'The publication journal records a rejection before send.',
 publicationSendAttempted:'The publication journal records a send attempt. Check the actual broker state.',
 publicationNoAttemptEvidence:'The publication journal has no send stage recorded for this transaction.',
 materializedReceiptSequence:'Acknowledged sequence',materializedReceiptDigest:'Native receipt digest'
});
const legacyCatalogProducts=legacyCatalogProfiles.map(([product])=>product);
const catalogSnapshotProducts=new Set([...legacyCatalogProducts,...jdbcProductsWith('catalogSnapshotSource'),...analyticalProducts('catalogSource')]);
const changeProtocol=product=>legacyJdbcProfiles[product]?.changeProtocol||capabilities.find(row=>row.id===product&&row.role==='SOURCE')?.changeProtocol;
const nativeSnapshotPeer=(product,role)=>capabilities.find(entry=>entry.id===product&&entry.role===role)?.snapshotPeer;
const dataSnapshot=product=>capabilities.find(row=>row.id===product&&row.dataSnapshot)?.dataSnapshot;
const providedStatefulTarget=product=>capabilities.find(row=>row.id===product&&row.role==='SINK')?.statefulTarget;
const providedMessageSource=product=>capabilities.find(row=>row.id===product&&row.role==='SOURCE'&&row.messageSource?.available)?.messageSource;
const connectorProductDetails=product=>capabilities.find(row=>row.id===product&&row.productDetails)?.productDetails;
const providedDatabaseSource=product=>capabilities.find(row=>row.id===product&&row.role==='SOURCE'&&row.databaseSource?.available)?.databaseSource;
const catalogSnapshotProduct=product=>catalogSnapshotProducts.has(product)||Boolean(catalogSnapshot(product)||providedFile(product)||dataSnapshot(product)
 ||providedDatabaseSource(product)&&!providedDatabaseSource(product).configuredJdbc||nativeSnapshotPeer(product,'SOURCE'));
const mppTargets=new Set(analyticalProducts('mpp'));
Object.assign(messages.zh,{
 providedMessageSourceRequirements:'选择已保存的源端连接，填写采集参数。此源端仅支持增量同步。',
 MESSAGE_SOURCE_PROVIDER_NOT_INSTALLED:'请在控制器和执行节点安装此消息源连接器并重启。',
 DATABASE_SOURCE_PROVIDER_NOT_INSTALLED:'请在控制器和执行节点安装此数据库源连接器并重启。',
 MESSAGE_SOURCE_OPTION_INVALID:'请检查消息源采集参数。',
 MESSAGE_SOURCE_TARGET_PROFILE_UNAVAILABLE:'此消息源要求所有目标使用仅增量模式。请核对连接器支持的目标。',
 mountedFileReachable:'数据集可访问',mountedFileEndpoint:'挂载数据集地址',mountedFileEndpointHelp:'使用示例地址格式，并核对数据集目录已挂载到执行节点。无需账号或凭据。',
 mountedFileSelected:'源文件范围',mountedFileSourceHelp:'在挂载目录中勾选要同步的文件。同步模式为仅全量，源文件在任务期间须保持原样。',
 mountedFileTargetPrefix:'文件名前缀',mountedFileTargetHelp:'选择要导出的源表。每张表的全量文件完成后发布。',
 NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED:'请在控制器和执行节点安装原生全量连接器，再重启相应进程。',
 SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED:'请在控制器和执行节点安装此文件连接器并重启。',
 SNAPSHOT_FILE_PEER_UNSUPPORTED:'此文件连接器仅支持与其声明的数据库产品配对，并使用仅全量模式。请检查源端、目标端及插件安装状态。',
 providedJdbcLocalJournal:'所选目标使用本地同步日志。',
 SNAPSHOT_FILE_CREDENTIAL_UNSUPPORTED:'挂载文件连接无需填写账号或凭据。',
 SNAPSHOT_FILE_TARGET_PREFIX_REQUIRED:'请选择一个源 Schema，并输入以小写字母开头的文件名前缀。',
 SNAPSHOT_FILE_VERSION_CHANGED:'文件版本已变化，请重新查看结构并核对 SHA-256。',
 SNAPSHOT_FILE_WORKSPACE_SELECT_REQUIRED:'请输入对单个文件的 SELECT * FROM 文件名，或用 files 操作列出文件。',
 flowFileReceipt:'文件发布回执',ATOMIC_FILE_PUBLICATION:'全量文件原子发布',
 SNAPSHOT_FILE_ENDPOINT_INVALID:'请按示例填写执行节点挂载的数据集地址。',
 SNAPSHOT_FILE_DATASET_NOT_ACCESSIBLE:'无法访问数据集目录。请检查执行节点的挂载路径和目录读写权限。',
 SNAPSHOT_FILE_FILE_NOT_VISIBLE:'当前数据集目录中找不到该文件。请核对原文件和挂载路径。',
 SNAPSHOT_FILE_SOURCE_FILE_CHANGED:'源文件内容已变化。请恢复任务读取的原文件后重试。',
 SNAPSHOT_FILE_TARGET_FILE_EXISTS:'目标文件已存在。新任务请选用不同的文件名前缀。',
 SNAPSHOT_FILE_TARGET_FILE_CHANGED:'目标文件内容与回执不一致。请检查挂载目录并恢复原文件。',
 SNAPSHOT_FILE_TARGET_PRIMARY_KEY_REQUIRED:'请选择带主键的源表再导出。',
 progress_FILE_PUBLISHED:'目标文件已发布并记录回执。'
});
Object.assign(messages.en,{
 providedMessageSourceRequirements:'Choose a saved source connection and enter the capture settings. This source supports changes only.',
 MESSAGE_SOURCE_PROVIDER_NOT_INSTALLED:'Install this message source connector on the controller and execution nodes, then restart them.',
 DATABASE_SOURCE_PROVIDER_NOT_INSTALLED:'Install this database source connector on the controller and execution nodes, then restart them.',
 MESSAGE_SOURCE_OPTION_INVALID:'Check the message source capture settings.',
 MESSAGE_SOURCE_TARGET_PROFILE_UNAVAILABLE:'Set every destination to Changes only and check the destinations supported by the connector.',
 mountedFileReachable:'Dataset accessible',mountedFileEndpoint:'Mounted dataset address',mountedFileEndpointHelp:'Follow the example address and verify that the dataset directory is mounted on the executor. Leave credentials blank.',
 mountedFileSelected:'Source files',mountedFileSourceHelp:'Select files in the mounted dataset. This is a full snapshot, so keep the original files unchanged during the task.',
 mountedFileTargetPrefix:'Filename prefix',mountedFileTargetHelp:'Select the source tables to export. Each file is published after its full snapshot completes.',
 NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED:'Install the native snapshot connector on the controller and execution node, then restart those processes.',
 SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED:'Install this file connector on the controller and execution node, then restart.',
 SNAPSHOT_FILE_PEER_UNSUPPORTED:'This file connector supports full snapshots with the database products it declares. Check the source, destination, and installed plugins.',
 providedJdbcLocalJournal:'The selected destinations use a local journal.',
 SNAPSHOT_FILE_CREDENTIAL_UNSUPPORTED:'Mounted file connections use no credentials.',
 SNAPSHOT_FILE_TARGET_PREFIX_REQUIRED:'Choose one source schema and enter a filename prefix beginning with a lowercase letter.',
 SNAPSHOT_FILE_VERSION_CHANGED:'The file changed. Inspect the schema again and verify SHA-256.',
 SNAPSHOT_FILE_WORKSPACE_SELECT_REQUIRED:'Enter SELECT * FROM filename against a single file or use the files operation.',
 flowFileReceipt:'File publication receipt',ATOMIC_FILE_PUBLICATION:'Atomic file publication',
 SNAPSHOT_FILE_ENDPOINT_INVALID:'Use the example address format for a dataset mounted on the executor.',
 SNAPSHOT_FILE_DATASET_NOT_ACCESSIBLE:'The dataset directory is inaccessible. Check the mount and directory permissions on the executor.',
 SNAPSHOT_FILE_FILE_NOT_VISIBLE:'The dataset does not contain this file. Check the original file and mount.',
 SNAPSHOT_FILE_SOURCE_FILE_CHANGED:'The source file changed. Restore the original file and retry.',
 SNAPSHOT_FILE_TARGET_FILE_EXISTS:'The destination file already exists. Use a distinct filename prefix for a new task.',
 SNAPSHOT_FILE_TARGET_FILE_CHANGED:'The destination file differs from its receipt. Check the mount and restore the original file.',
 SNAPSHOT_FILE_TARGET_PRIMARY_KEY_REQUIRED:'Select source tables with primary keys for export.',
 progress_FILE_PUBLISHED:'The destination file was published and acknowledged.'
});
Object.assign(messages.zh,{
 MPP_WRITABLE_UTF8_COORDINATOR_REQUIRED:'请选择支持写入的 UTF-8 协调节点连接。',
 MPP_WRITER_VERSION_UNSUPPORTED:'当前版本未通过目标端或日志库验证。请在连接器能力中核对已验收版本。',
});
Object.assign(messages.en,{
 MPP_WRITABLE_UTF8_COORDINATOR_REQUIRED:'Use a writable UTF-8 coordinator connection.',
 MPP_WRITER_VERSION_UNSUPPORTED:'This version has not been verified for the destination or journal role. Check the verified versions in Connector capabilities.',
});

const analyticalAdapter=product=>Boolean(legacyAnalytical(product)||catalogSnapshot(product)||analyticalConnector(product));
const messagingAdapters=new Set([...Object.keys(legacyMessageProfiles), ...Object.keys(legacyMessages.brands||{})]);
let adapterCategory='ALL';
let renderedAdapterView=[];
Object.assign(messages.zh,{SIMULATED:'模拟验证',UNVERIFIED:'未验证'});
Object.assign(messages.en,{SIMULATED:'Simulated',UNVERIFIED:'Unverified'});
const adapterStatusOrder=['SIMULATED','UNVERIFIED','AVAILABLE','VERIFIED','PARTIALLY_VERIFIED','EXPERIMENTAL','PLANNED'];
function adapterCategoryOf(id){
 if(nativeSnapshot(id)?.category)return nativeSnapshot(id).category;
 if(analyticalAdapter(id))return 'ANALYTICAL';
 if(fixedData(id))return fixedData(id).category;
 if(messagingAdapters.has(id))return 'MESSAGING';
 return 'RELATIONAL';
}
Object.assign(messages.zh,{adapterDetails:'连接器详情',adapterProductOverview:'产品简介',adapterProductSupport:'商业支持',
 adapterOpenProduct:'产品资料',adapterOpenSupport:'查看支持信息',adapterRivomeshCapabilities:'RivoMesh 连接器能力'});
Object.assign(messages.en,{adapterDetails:'Connector details',adapterProductOverview:'Product overview',adapterProductSupport:'Commercial support',
 adapterOpenProduct:'Product information',adapterOpenSupport:'View support information',adapterRivomeshCapabilities:'RivoMesh connector capabilities'});

let adapterDetailDialog;
function closeAdapterDetails(){
 adapterDetailDialog?.close();
 adapterDetailDialog?.remove();
 adapterDetailDialog=null;
}

function adapterDetailsLink(label,website){
 if(typeof website!=='string'||!website.startsWith('https://'))return null;
 const link=text('a',t(label),'quiet');
 link.href=website;link.target='_blank';link.rel='noopener noreferrer';
 return link;
}

function openAdapterDetails(card,name,heading,product,website){
 closeAdapterDetails();
 const dialog=text('dialog','','failure-review-dialog adapter-detail-dialog'),body=text('section','','adapter-detail-body');
 const title=name+' · '+t('adapterDetails'),close=text('button',t('diagnosticsClose'),'quiet');
 close.onclick=closeAdapterDetails;
 dialog.setAttribute('aria-label',title);
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeAdapterDetails();});
 const description=(lang==='zh'?product?.descriptionZh:null)||product?.description;
 const support=(lang==='zh'?product?.commercialSupportZh:null)||product?.commercialSupport;
 if(description){
  const overview=text('section','','adapter-product-overview');
  overview.append(text('h3',t('adapterProductOverview')),text('p',description));
  body.append(overview);
 }
 const capabilitiesSection=text('section','','adapter-detail-capabilities');
 for(const child of card.children){
  if(child!==heading&&!child.classList.contains('adapter-product-description'))capabilitiesSection.append(child.cloneNode(true));
 }
 if(support){
  const supportSection=text('section','','adapter-product-support');
  supportSection.append(text('h3',t('adapterProductSupport')),text('p',support));
  body.append(supportSection);
 }
 if(capabilitiesSection.children.length){
  if(!card.querySelector('.adapter-candidate'))capabilitiesSection.prepend(text('h3',t('adapterRivomeshCapabilities')));
  body.append(capabilitiesSection);
 }
 const footer=text('div');
 for(const link of [adapterDetailsLink('adapterOpenProduct',website),adapterDetailsLink('adapterOpenSupport',product?.supportWebsite)]){
  if(link)footer.append(link);
 }
 layoutDialog(dialog,text('h2',title),close,[body],footer.children.length?footer:null);
 adapterDetailDialog=dialog;
 document.body.append(dialog);
 showManagedDialog(dialog);
}

function selectAdapterCategory(category){
 adapterCategory=category;
 $('adapter-category-select').value=category;
 for(const button of $('adapter-category-filter').querySelectorAll('button'))
  button.setAttribute('aria-pressed',String(button.dataset.adapterFilter===category));
}
for(const button of $('adapter-category-filter').querySelectorAll('button')){
 const option=document.createElement('option');
 option.value=button.dataset.adapterFilter;
 option.dataset.i18n=button.dataset.i18n;
 $('adapter-category-select').append(option);
}
$('adapter-category-select').addEventListener('change',event=>{
 selectAdapterCategory(event.target.value);
 renderAdapters();
});
$('adapter-category-filter').addEventListener('click',event=>{
 const filter=event.target.closest('button[data-adapter-filter]');
 if(!filter||filter.dataset.adapterFilter===adapterCategory)return;
 selectAdapterCategory(filter.dataset.adapterFilter);
 renderAdapters();
});
$('adapter-search').addEventListener('input',()=>renderAdapters());
for(const [value,key] of [['BUILD_VERIFIED','adapterBuildVerified'],['BUILD_PENDING','adapterBuildPending']]){
 const option=new Option('',value);
 option.dataset.i18n=key;
 $('adapter-status-filter').add(option,1);
}
$('adapter-status-filter').addEventListener('change',()=>renderAdapters());
$('adapter-role-filter').addEventListener('change',()=>renderAdapters());
$('adapter-clear-filters').addEventListener('click',()=>{
 selectAdapterCategory('ALL');
 $('adapter-search').value='';
 $('adapter-status-filter').value='ALL';
 $('adapter-role-filter').value='ALL';
 renderAdapters();
 $('adapter-search').focus();
});
Object.assign(messages.zh,{
 adapterCategory:'产品分类',adapterCategory_ALL:'全部',adapterCategory_RELATIONAL:'关系数据库',
 adapterCategory_ANALYTICAL:'分析数据库',adapterCategory_NOSQL:'NoSQL 数据库',adapterCategory_MESSAGING:'消息系统',
 adapterCategory_GRAPH:'图数据库',adapterCategory_SEARCH:'搜索与索引',adapterCategory_VECTOR:'向量与 AI 存储',adapterCategory_LAKEHOUSE:'湖仓与文件',
 adapterCategory_TIMESERIES:'时序数据库',adapterCategory_API:'API 与网络协议',adapterCategory_SAAS:'企业应用与 SaaS',
 adapterCategory_IOT:'工业互联网与物联网',adapterCategory_OBSERVABILITY:'日志与可观测性',
 adapterSearch:'搜索连接器',adapterStatus:'状态',adapterRole:'角色',adapterAllStatuses:'全部状态',adapterBuildPending:'当前构建待实测',adapterBuildVerified:'当前构建已验证',adapterAllRoles:'全部角色',
 adapterClearFilters:'清除筛选',adapterNoMatch:'没有符合筛选条件的连接器。',
 adapterCount:'连接器数',adapterRoadmapGuide:'连接器评估说明',
 adapterSqlWorkspace:'SQL 工作区',
 adapterUnsupported:'不支持'
});
Object.assign(messages.en,{
 adapterCategory:'Product category',adapterCategory_ALL:'All',adapterCategory_RELATIONAL:'Relational databases',
 adapterCategory_ANALYTICAL:'Analytics databases',adapterCategory_NOSQL:'NoSQL databases',adapterCategory_MESSAGING:'Messaging',
 adapterCategory_GRAPH:'Graph databases',adapterCategory_SEARCH:'Search and indexing',adapterCategory_VECTOR:'Vector and AI storage',adapterCategory_LAKEHOUSE:'Lakehouse and files',
 adapterCategory_TIMESERIES:'Time-series databases',adapterCategory_API:'APIs and network protocols',adapterCategory_SAAS:'Enterprise applications and SaaS',
 adapterCategory_IOT:'Industrial IoT',adapterCategory_OBSERVABILITY:'Logs and observability',
 adapterSearch:'Search connectors',adapterStatus:'Status',adapterRole:'Role',adapterAllStatuses:'All statuses',adapterBuildPending:'Pending live tests for this build',adapterBuildVerified:'Verified on this build',adapterAllRoles:'All roles',
 adapterClearFilters:'Clear filters',adapterNoMatch:'No connectors match your filters.',
 adapterCount:'Connectors',adapterRoadmapGuide:'Connector evaluation notes',
 adapterSqlWorkspace:'SQL workspace',
 adapterExternalJournal:'This product as the journal database',adapterExternalJournalUnavailable:'Choose a local persistent volume or a separate transactional journal database when configuring the task.',adapterUnsupported:'Unsupported'
});
Object.assign(messages.zh,{
 adapterConnectionSetup:'连接参数与测试',adapterTaskJournal:'任务同步日志存储',adapterExternalJournal:'此产品作为日志库',
 adapterVerification_LOCAL_DATABASES:'已在本地原生数据库环境验收。',
 adapterExternalJournalUnavailable:'此任务可选本地持久卷或受支持的独立事务日志库。',
});
Object.assign(messages.en,{
 adapterConnectionSetup:'Connection settings and test',adapterTaskJournal:'Task sync journal storage',
 adapterVerification_LOCAL_DATABASES:'Verified with native database engines in a local environment.',
});
Object.assign(messages.zh,{adapterJournalConnection:'独立日志库连接'});
Object.assign(messages.en,{adapterJournalConnection:'Separate journal database connection'});
Object.assign(messages.zh,{adapterInstalled:'已支持',adapterPlannedRole:'角色规划中',adapterRoadmap:'待规划',adapterAssessment:'待评估',
 adapterMore:'展开更多',adapterLess:'收起',adapterCredits:'候选产品图标来源',adapterRetry:'候选目录加载失败，点击重试',
 adapterPlanHint:'拟支持的方向，尚未提供对应连接器。',adapterAssessHint:'正在评估适配可行性。'});
Object.assign(messages.en,{adapterInstalled:'Supported',adapterPlannedRole:'Planned role',adapterRoadmap:'Planned products',adapterAssessment:'Under evaluation',
 adapterMore:'Show more',adapterLess:'Show less',adapterCredits:'Candidate logo credits',adapterRetry:'Candidate catalog unavailable. Retry',
 adapterPlanHint:'Proposed integration scope. No connector is available yet.',adapterAssessHint:'Integration feasibility is under evaluation.'});
Object.assign(messages.zh,{
 adapterCapture_SNAPSHOT_ONLY:'仅全量',
 adapterCapture_CDC:'全量 · 增量（CDC）',
 adapterCapture_EXPERIMENTAL_CDC:'全量 · 实验性增量（CDC）',
 adapterCapture_DM_LOG_OR_OUTBOX:'全量 · 同事务变更表或实验性单表归档日志（需保留起始归档）',
 adapterCapture_SQLI_CDC_OR_OUTBOX:'全量 · 同事务变更表或实验性 syscdcv1 单表采集（快照期间暂停写入）',
 adapterCapture_OBCDC_OR_OUTBOX:'全量 · 同事务变更表，或实验性单表 libobcdc 日志与 SCN 快照',
 adapterCapture_TICDC_OR_OUTBOX:'全量 · TiCDC Open Protocol（专用 Kafka 主题）或同事务变更表',
 adapterCapture_BINLOG_OR_OUTBOX:'全量 · 原生 Binlog（配置 rm_binlog_config）或同事务变更表',
 adapterCapture_TRANSACTIONAL_OUTBOX_V1:'全量 · 增量（同事务变更表）',
 adapterCapture_DOCUMENT_FEED_V1:'全量 · 上游发布增删改',
 adapterCapture_PUBLISHED_BATCH_V1:'全量 · 上游发布增删改',
 adapterCapture_PUBLISHED_APPEND_V1:'全量 · 增删改（上游发布完整镜像）',
 adapterCapture_HBASE_ORDERED_FEED_V1:'全量 · 增量（WAL 插件或有序变更表）',
 adapterCapture_MESSAGE:'增量消费 · 不提供表快照',
 adapterEvidenceProfiles:'已验证版本与拓扑'
});
Object.assign(messages.en,{
 adapterCapture_SNAPSHOT_ONLY:'Snapshot only',
 adapterCapture_CDC:'Snapshot · Change data capture',
 adapterCapture_EXPERIMENTAL_CDC:'Snapshot · Experimental CDC',
 adapterCapture_DM_LOG_OR_OUTBOX:'Snapshot · transactional outbox or experimental single-table archive mining with retained baseline',
 adapterCapture_SQLI_CDC_OR_OUTBOX:'Snapshot · transactional outbox or experimental single-table syscdcv1 with writes paused during snapshot',
 adapterCapture_OBCDC_OR_OUTBOX:'Snapshot · transactional outbox or experimental single-table libobcdc with SCN snapshot',
 adapterCapture_TICDC_OR_OUTBOX:'Snapshot · TiCDC Open Protocol via dedicated Kafka topic or transactional outbox',
 adapterCapture_BINLOG_OR_OUTBOX:'Snapshot · Native Binlog via rm_binlog_config or transactional outbox',
 adapterCapture_TRANSACTIONAL_OUTBOX_V1:'Snapshot · Transactional outbox',
 adapterCapture_DOCUMENT_FEED_V1:'Snapshot · Published inserts, updates and deletes',
 adapterCapture_PUBLISHED_BATCH_V1:'Snapshot · Published inserts, updates and deletes',
 adapterCapture_PUBLISHED_APPEND_V1:'Snapshot · Published inserts, updates and deletes',
 adapterCapture_HBASE_ORDERED_FEED_V1:'Snapshot · WAL plugin or ordered change feed',
 adapterCapture_MESSAGE:'Message consumption · No table snapshot',
 adapterEvidenceProfiles:'Verified versions and topologies'
});
function workspaceFeatureLabels(adapter){
 const labels={
  BOUNDED_SQL_V1:['受限 SQL','Bounded SQL'],GRID_CHANGES_V1:['表格变更','Grid changes'],
  GRID_DELETE_V1:['行删除','Row deletion'],GRID_DDL_V1:['结构变更','Schema changes'],
  FILE_PREVIEW_V1:['挂载文件预览','Mounted file preview'],
  DATA_V1:adapter.id==='MONGODB'?['集合与等值查询','Collections and equality filters']:['原生查询','Native queries'],
  COLLECTION_VALUES_V1:['集合内容','Collection values'],INSTANCE_METRICS_V1:['实例指标','Instance metrics'],
  LOGICAL_DATABASES_V1:['逻辑库','Logical databases'],SLOW_LOG_V1:['慢查询','Slow log'],
  DOCUMENT_INDEXES_V1:['索引','Indexes'],DOCUMENT_GROUPS_V1:['样本分组','Sample grouping'],
  SCALAR_REPLACE_V1:['MONGODB','ELASTICSEARCH'].includes(adapter.id)?['文档新增、条件替换与删除','Document creation, conditional replacement and deletion']:['条件替换','Conditional replacement'],MEMBER_REPLACE_V1:['成员变更','Member changes'],
  KEY_LIFECYCLE_V1:['键管理','Key management'],MESSAGE_DIRECTORY_V1:['消息目录','Message directory'],
  MESSAGE_POSITION_V1:['位置与元数据','Positions and metadata'],MESSAGE_GROUP_PROGRESS_V1:['消费进度','Consumer progress'],
  STREAM_PUBLISH_V1:['受控发布','Controlled publication'],STREAM_OFFSET_V1:['位点调整','Offset changes']
 };
 const features=adapter.workspaceFeatures||[];
 const result=features.map(key=>labels[key]?.[lang==='zh'?0:1]).filter(Boolean);
 if(features.includes('MESSAGE_DIRECTORY_V1'))result.push(lang==='zh'?'不展示正文':'No payload preview');
 if(features.includes('DATA_V1')&&!features.some(key=>['SCALAR_REPLACE_V1','MEMBER_REPLACE_V1','KEY_LIFECYCLE_V1'].includes(key)))
  result.push(lang==='zh'?'仅查询':'Queries only');
 return result;
}
function replicationLabel(value){
 const zh=lang==='zh';
 const names={
  TABLE_READ_LOCK:'全量期间持有表读锁',ONLINE:'在线衔接',QUIESCED:'停写衔接',PROVIDER_MANAGED:'连接器管理衔接',SNAPSHOT:'全量',INCREMENTAL:'增量',SNAPSHOT_AND_INCREMENTAL:'全量接增量',TARGET_APPLY:'目标写入',SNAPSHOT_APPLY:'全量写入',INCREMENTAL_APPLY:'增量写入',
  STREAM_CONSUME:'消息消费',STREAM_PUBLISH:'消息发布',TRANSACTION_LOG:'事务日志',LOGICAL_REPLICATION:'逻辑复制',
  DATABASE_CDC:'数据库 CDC',CHANGE_STREAM:'变更流',TRANSACTIONAL_OUTBOX:'同事务变更表',TRIGGER:'触发器',
  WAL_REPLICATION:'WAL 复制',APPEND_FEED:'上游发布变更',FILE_DISCOVERY:'文件发现',MESSAGE_STREAM:'消息流',
  PRIMARY_KEY:'主键',BUSINESS_COOPERATION:'业务配合',REPLICATION_PRIVILEGE:'复制权限',SUPPLEMENTAL_LOGGING:'补充日志',
  DEDICATED_SLOT:'独立复制槽',QUIESCED_SNAPSHOT:'冻结全量基线',SINGLE_TABLE:'单表或单对象',FULL_ROW_IMAGE:'完整行镜像',
  SINGLE_REGION:'单 Region',REPLICA_SET:'副本集',UNVERIFIED:'未验证',SIMULATED:'模拟验证',EXPERIMENTAL:'实验性',
  PARTIALLY_VERIFIED:'部分验证',VERIFIED:'已验证',AVAILABLE:'可用'
 };
 return zh&&names[value]||value.replaceAll('_',' ');
}
function replicationRouteLabel(route){
 const names={DB2_READ_LOG_V1:'Db2 db2ReadLog (LUW)',DM_LOGMNR_V1:'DM DBMS_LOGMNR',GBASE8S_CDC_V66:'GBase 8s syscdcv1 v66',OBCDC_V1:'OceanBase libobcdc',KINGBASE_DECODERBUFS_V1:'KingbaseES decoderbufs',GBASE8C_MPPDB_V1:'GBase 8c mppdb_decoding',AGE_PGOUTPUT_V1:'Apache AGE pgoutput',REDIS_PSYNC_V1:'Redis PSYNC',TICDC_OPEN_V1:'TiCDC Open Protocol · Kafka'};
 return names[route.routeId]||replicationLabel(route.mechanism||'SNAPSHOT');
}
// A partial matrix applies to the entire catalog. Do not fill its gaps with older grades.
function reviewedCatalog(rows){
 const hasEvidence=rows.some(a=>Object.values(a.replicationReview?.routes||{}).some(r=>r.buildScopes?.length));
 if(!hasEvidence)return rows;
 return rows.map(a=>a.replicationReview?
  {...a,replicationReview:{...a.replicationReview,currentBuild:true}}:a);
}
function routeVerification(route,review){
 const scopes=review?.routes?.[route.routeId]?.buildScopes;
 if(!scopes?.length)return review?.currentBuild?'UNVERIFIED':route.verification;
 return scopes.every(scope=>scope.status==='VERIFIED'&&!scope.missing?.length)?'VERIFIED':'PARTIALLY_VERIFIED';
}
function replicationStatus(adapter){
 const build=adapter.replicationReview?.buildStatus;
 if(['AVAILABLE','VERIFIED'].includes(adapter.status)&&['VERIFIED','PARTIALLY_VERIFIED'].includes(build))return build;
 if(adapter.replicationReview?.currentBuild&&build==='UNVERIFIED'&&['AVAILABLE','VERIFIED'].includes(adapter.status))return build;
 if(adapter.replicationReview?.displayStatus)return adapter.replicationReview.displayStatus;
 const routes=adapter.replicationProfiles;
 if(!routes?.length||!['VERIFIED','AVAILABLE'].includes(adapter.status))return adapter.status;
 const states=new Set(routes.map(route=>route.verification));
 if(states.size>1)return 'PARTIALLY_VERIFIED';
 const [state]=states;
 return state==='VERIFIED'?adapter.status:state;
}
function pendingBuildRoutes(adapter){
 if(adapter.status==='PLANNED'||adapter.registered===false)return [];
 return (adapter.replicationProfiles||[]).filter(route=>{
  const scopes=adapter.replicationReview?.routes?.[route.routeId]?.buildScopes;
  return !scopes?.length||scopes.some(scope=>scope.status!=='VERIFIED'||scope.missing?.length);
 });
}
function routeQualificationHint(product,route){
 const zh=lang==='zh';
 const hints={
  GAUSSDB:{
   LOGICAL_REPLICATION:['隔离验收需在支持逻辑解码的 GaussDB 实例测试快照衔接、回滚、断档和重启恢复。本机开发版不支持创建逻辑复制槽。',
    'Use a GaussDB instance with logical decoding. The developer edition can test snapshots but cannot verify slots and incremental recovery.']},
  IBM_DB2:{
   DB2_READ_LOG_V1:['需在运行中的 Db2 实例读取真实日志，验证回滚、日志断档和重启续读。SDK 模拟不计入实测。',
    'Verify rollback, log gaps and restart against live Db2 logs. SDK simulations do not qualify.'],
   TRANSACTIONAL_OUTBOX:['需在 Db2 实库验证全量衔接变更表、断点恢复和目标回读。此路径不验证日志读取。',
    'Verify snapshot handoff to the outbox, recovery and target readback on Db2. This does not qualify the log reader.'],
   TARGET_APPLY:['需在 Db2 目标库验证写入、更新、删除、重复投递和重启回读。',
    'Verify inserts, updates, deletes, replay and readback after restarting delivery to Db2.']},
  POLARDB:{
   TRANSACTION_LOG:['需在 PolarDB MySQL 主库验证快照与 Binlog 衔接及断点恢复。普通 MySQL 兼容测试不计入实测。',
    'Verify snapshot to binlog handoff and recovery on a PolarDB MySQL primary. MySQL compatibility tests do not qualify.'],
   TARGET_APPLY:['需在 PolarDB MySQL 可写主库验证全量写入、增量增删改和重启回读。',
    'Verify snapshot writes, incremental changes and restart readback on a writable PolarDB MySQL primary.']}
 };
 return hints[product]?.[route.routeId]?.[zh?0:1]||'';
}
function independentCaptureNote(adapter){
 if(adapter.role!=='SOURCE'||adapter.replicationProfiles?.some(r=>r.mechanism!=='TRANSACTIONAL_OUTBOX'&&r.capabilities?.includes('INCREMENTAL')))return '';
 const zh=lang==='zh';
 switch(adapter.id){
  case 'OSCAR':return zh?'独立测试 · Oscar V8.0.251217 的 CREATE CDC 已验证小表锁定读取和恢复。只改主键可能漏报，尚未接入任务。':
   'Isolated test · Oscar V8.0.251217 CREATE CDC passed small-table locked reads and recovery. Key-only updates may be missed. Not selectable for tasks.';
  case 'SAP_HANA':return zh?'独立测试 · HXE 远程订阅已登记。尚需配置数据预配代理并验证增量交付。':
   'Isolated test · HXE remote subscription registration passed. Agent configuration and incremental delivery remain unverified.';
  case 'GREENPLUM':case 'CLOUDBERRY':return zh?'独立测试 · 已验证两个主分片的 WAL 逆序提交和断点恢复。连续采集和分片迁移尚未验证，任务暂不可选。':
   'Isolated test · Two-primary WAL passed reverse commit and recovery checks. Continuous capture and shard migration remain unverified. Not selectable for tasks.';
  default:return '';
 }
}
function replicationDetails(routes,review,product){
 const zh=lang==='zh',label=replicationLabel;
 const detail=text('details','','subtle');
 detail.append(text('summary',zh?'复制方式与验证范围':'Replication and verification scope'));
 if(review?.roleStatus&&review?.displayStatus){
  detail.append(text('p',(zh?'角色登记 · ':'Role registration · ')+label(review.roleStatus)+
   (zh?' ｜ 路径声明 · ':' | Declared routes · ')+label(review.displayStatus)));
 }
 for(const route of routes){
  const handoff=route.handoff==='NOT_APPLICABLE'?null:route.handoff;
  const title=[route.mechanism,...route.capabilities,handoff,routeVerification(route,review)].filter(Boolean).map(label);
  if(route.mechanism&&replicationRouteLabel(route)!==label(route.mechanism))title.unshift(replicationRouteLabel(route));
  detail.append(text('p',title.join(' · ')));
  const info=review?.routes?.[route.routeId];
  if(info){
   detail.append(text('p',(zh?'路径标识 · ':'Route ID · ')+route.routeId));
   const fidelity=info.fidelity;
   if(fidelity){
    const title=zh?'原生类型保真':'Native type fidelity';
    const gaps=zh?{LIVE_REPORT:'缺少同版本、拓扑和构建的实测',AMBIGUOUS_REPORT:'报告冲突',POSITIVE:'缺正例',NEGATIVE:'缺反例',READBACK:'缺原生回读'}:
     {LIVE_REPORT:'Missing matching live report',AMBIGUOUS_REPORT:'Conflicting reports',POSITIVE:'Missing positive case',NEGATIVE:'Missing negative case',READBACK:'Missing native readback'};
    if(!fidelity.results.length)detail.append(text('p',[title,zh?'当前构建暂无证据':'No current build evidence',...fidelity.types].join(' · ')));
    for(const row of fidelity.results)detail.append(text('p',[title,row.type,row.version,row.topology,label(row.status),
     ...row.missing.map(key=>gaps[key]||key)].join(' · ')));
    for(const report of fidelity.reports){
     const proof=text('code',[report.artifactSha256,report.reportSha256].join(' / '));
     detail.append(text('p',[zh?'保真报告':'Fidelity report',report.type,report.version,report.topology,
      report.level==='LIVE'?(zh?'实测':'Live'):(zh?'模拟':'Simulated')].join(' · ')),proof);
    }
   }
   for(const scope of info.buildScopes||[]){
    detail.append(text('p',[zh?'当前构建实测':'Current build test',label(scope.status),scope.version,scope.topology].join(' · ')));
    detail.append(text('p',(zh?'通过 · ':'Passed · ')+scope.checks.map(label).join(' / ')));
    if(scope.missing.length)detail.append(text('p',(zh?'待验证 · ':'Pending · ')+scope.missing.map(label).join(' / ')));
    detail.append(text('code','SHA-256 '+scope.artifactSha256));
   }
   if(!info.buildScopes?.length){
    const hint=routeQualificationHint(product,route);
    detail.append(text('p',[(zh?'当前构建尚未关联此路径的实测报告。':'No live report for this build and route.'),hint].filter(Boolean).join(' ')));
   }
   for(const report of info.reports){
    const level=report.level==='LIVE'?(zh?'历史实测':'Historical live test'):(zh?'历史模拟':'Historical simulation');
    detail.append(text('p',[level,report.version,report.topology,report.operations.join(' / '),report.report].join(' · ')));
    detail.append(text('code','SHA-256 '+report.artifactSha256));
   }
  }
  if(route.operations.length)detail.append(text('p',(zh?'增量操作 · ':'Change operations · ')+route.operations.join(' / ')));
  if(route.requirements.length)detail.append(text('p',(zh?'所需条件 · ':'Requirements · ')+route.requirements.map(label).join(' · ')));
 }
 return detail;
}
function captureSummary(adapter){
 const zh=lang==='zh',profiles=adapter.replicationProfiles||[];
 const fallback=profiles.find(r=>r.mechanism==='TRANSACTIONAL_OUTBOX');
 if(adapter.role!=='SOURCE'||!fallback)return '';
 const alternatives=profiles.filter(r=>r!==fallback&&r.capabilities?.includes('INCREMENTAL')&&
  adapter.replicationReview?.routes?.[r.routeId]?.selectionPolicy!=='LEGACY_COMPATIBLE');
 if(!alternatives.length&&profiles.length>1)return '';
 if(!alternatives.length&&['H2_DATABASE','SAP_HANA','OSCAR'].includes(adapter.id)){
  const extension=adapter.id==='H2_DATABASE'?'H2Capture':'managed_trigger.py';
  return zh?'可选安装 '+extension+'，由行级触发器写入同事务变更表。未安装时需业务同步写入。':
   'Optional '+extension+' row triggers populate the transactional outbox. Without them, application writes are required.';
 }
 if(!alternatives.length)return zh?'增量仅支持同事务变更表，需业务同步写入变更记录':'Incremental via transactional outbox only. Application writes required.';
 const labels=alternatives.map(route=>{
  const name=adapter.id==='MARIADB'&&route.routeId==='TRANSACTION_LOG'?'MariaDB Binlog':replicationRouteLabel(route);
  const available=adapter.selectableCaptureRoutes?.includes(route.routeId);
  const preferred=available&&route.routeId===adapter.preferredCaptureRoute;
  const mode=!available?(zh?'当前未开放选择':'Unavailable for selection'):preferred?
   (zh?'新任务优先':'Preferred for new tasks'):(zh?'需手动选择':'Select explicitly');
  const scope=route.capabilities.includes('SNAPSHOT_AND_INCREMENTAL')?replicationLabel('SNAPSHOT_AND_INCREMENTAL'):(zh?'仅增量':'Incremental only');
  const status=routeVerification(route,adapter.replicationReview);
  const risk=['SIMULATED','EXPERIMENTAL','UNVERIFIED'].includes(status)?replicationLabel(status):'';
  return [name,mode,scope,risk].filter(Boolean).join(' · ');
 });
 return (zh?'原生 CDC · ':'Native CDC · ')+labels.join(' / ')+(zh?' ｜ 兼容方式 · 同事务变更表':' | Compatibility · Transactional outbox');
}
function adapterCaptureLabel(adapter){
 const summary=captureSummary(adapter);
 if(summary)return summary;
 if(adapter.role==='SOURCE'&&adapter.replicationProfiles?.length>1)
  return adapter.replicationProfiles.map(replicationRouteLabel).join(' / ');
 const key='adapterCapture_'+adapter.sourceCapture;
 return adapter.role==='SOURCE'&&Object.hasOwn(messages.en,key)?t(key):'';
}
let adapterCatalog,expandedAssessments=false;
async function loadAdapterCatalog(){
 if(adapterCatalog!==undefined&&adapterCatalog!==null)return;
 adapterCatalog=[];
 try{
  const response=await fetch(publicPath('/connector-catalog.json'));
  if(!response.ok)throw Error();
  const catalog=await response.json();
  if(!Array.isArray(catalog))throw Error();
  adapterCatalog=catalog;
 }catch{adapterCatalog=null;}
 renderAdapters();
}
// Tenant-visible task observations are operational evidence, never release grades.
function hasCompleteSourceReceipts(task){
 const s=task.status;
 const seq=String(s.captured_sequence);
 const targets=new Set(task.destinations?.map(dst=>dst.id));
 if(!targets.size||targets.size!==task.destinations.length||!Array.isArray(s.subscriptions)||
    targets.size!==s.subscriptions.length)return false;
 return task.captureLeaseState==='CLAIMED'&&s.run_state==='RUNNING'&&!s.error_code&&!s.hasSourceExclusions&&
  s.pending_transactions===0&&Number.isSafeInteger(s.table_count)&&s.table_count>0&&s.completed_tables===s.table_count&&
  /^[1-9][0-9]*$/.test(seq)&&Number.isSafeInteger(Number(seq))&&String(s.covered_sequence)===seq&&
  /^[0-9]+$/.test(s.snapshot_rows)&&
  s.subscriptions.every(sub=>sub?.id&&targets.delete(sub.id)&&sub.state==='RUNNING'&&sub.syncMode==='SNAPSHOT_AND_INCREMENTAL'&&
   String(sub.acknowledged)===seq&&s.snapshotAcknowledgments?.[sub.id]===s.table_count&&
   String(s.snapshotAcknowledgedRows?.[sub.id])===String(s.snapshot_rows));
}
function runningSources(){
 const rows=session?.tenantChoices
  ?(tenantPage?.status==='tenantTaskList'&&!tenantPage.error?tenantPage.rows:[])
  :can('TASK_READ')&&!session?.platformOnly?latest.tasks:[];
 const result=new Map();
 for(const task of rows||[]){
  const state=task.status;
  if(!task.sourceType||task.desired!=='RUNNING'||task.workerState!=='RUNNING'||
     task.statusAvailable===false||task.archivedAt||state?.phase!=='STREAMING'||
     task.captureLeaseState==='UNCLAIMED'||state.hasOpenGaps)continue;
  const key=task.sourceType;
  const stats=result.get(key)||{count:0,snapshots:0,delivered:0,caughtUp:0};
  stats.count++;
  if(state.table_count>0&&state.completed_tables===state.table_count)stats.snapshots++;
  if(/^[1-9][0-9]*$/.test(state.covered_sequence))stats.delivered++;
  if(hasCompleteSourceReceipts(task))stats.caughtUp++;
  result.set(key,stats);
 }
 return result;
}
// Catalog only. Never substitute archived evidence in task admission or build qualification.
function historicalRoleBuild(adapter){
 const review=adapter.replicationReview;
 if(!['AVAILABLE','VERIFIED'].includes(adapter.status)||!review||review.buildStatus==='VERIFIED'
    ||!adapter.replicationProfiles?.length)return null;
 let common;
 for(const route of adapter.replicationProfiles){
  const info=review.routes?.[route.routeId];
  if(!info||info.buildScopes?.some(s=>s.status!=='VERIFIED'||s.missing?.length))return null;
  const required=['REAL_INSTANCE','TASK','READBACK','RESTART',...(route.capabilities||[]),...(route.operations||[])];
  const builds=new Set();
  for(const r of info.reports||[]){
   if(r.level==='LIVE'&&r.product===adapter.id&&r.role===adapter.role&&r.routeId===route.routeId
      &&/^[a-f0-9]{64}$/.test(r.artifactSha256)&&r.report==='review-'+r.artifactSha256.slice(0,8)+'.md'
      &&required.every(check=>r.operations?.includes(check)))builds.add(r.artifactSha256);
  }
  common=common?common.filter(sha=>builds.has(sha)):[...builds];
  if(!common.length)return null;
 }
 return common[common.length-1];
}
function capabilityGradeLabel(adapter){
 return replicationLabel(adapter.status);
}
function renderAdapters(){
 window.RivomeshConnectionReadiness?.render();
 const query=$('adapter-search').value.trim().toLowerCase();
 const statusFilter=$('adapter-status-filter').value,roleFilter=$('adapter-role-filter').value;
 const running=runningSources();
 const inputs=[JSON.stringify([...running]),capabilities,window.RivomeshConnections,lang,adapterCategory,query,statusFilter,roleFilter,adapterCatalog,expandedAssessments];
 if(inputs.every((value,index)=>value===renderedAdapterView[index]))return;
 renderedAdapterView=inputs;
 const root=$('adapter-list'),fragment=document.createDocumentFragment();
 const products=new Map();
 for(const adapter of capabilities){
  if(adapter.registered!==true)continue;
  const id=brokerWizards[adapter.id]?.protocol?.family||adapter.id;
  if(!products.has(id))products.set(id,[]);
  const historicalBuild=historicalRoleBuild(adapter);
  products.get(id).push({...adapter,historicalBuild,status:historicalBuild?'VERIFIED':replicationStatus(adapter)});
 }
 const visibleProducts=[];
 const terms=query.split(/\s+/).filter(Boolean);
 for(const [id,roles] of products){
  const product=connectorProductDetails(id)||roles.find(role=>role.productDetails)?.productDetails;
  const category=product?.category||roles.find(role=>role.category)?.category||adapterCategoryOf(id);
  if(adapterCategory!=='ALL'&&adapterCategory!==category)continue;
  const matches=roles.filter(adapter=>(statusFilter==='ALL'||adapter.status===statusFilter
    ||statusFilter==='BUILD_VERIFIED'&&adapter.replicationReview?.buildStatus==='VERIFIED'
    ||statusFilter==='BUILD_PENDING'&&pendingBuildRoutes(adapter).length)
    &&(roleFilter==='ALL'||adapter.role===roleFilter));
  if(!matches.length)continue;
  const productLabel=window.RivomeshConnections?.productLabel(id);
  const name=product?.name||roles.find(role=>role.name)?.name||productLabel||id;
  const searchText=[name,id,productLabel,t('adapterCategory_'+category),product?.description,product?.descriptionZh,
   ...roles.flatMap(adapter=>[adapter.role,t(adapter.role),capabilityGradeLabel(adapter),adapter.note,adapter.noteZh,adapterCaptureLabel(adapter),independentCaptureNote(adapter),...pendingBuildRoutes(adapter).map(r=>r.routeId),adapter.nativeProfiles,...workspaceFeatureLabels(adapter),adapter.preferredCaptureRoute])]
   .filter(Boolean).join(' ').toLowerCase();
  if(!terms.every(term=>searchText.includes(term)))continue;
  const status=adapterStatusOrder.find(value=>matches.some(adapter=>adapter.status===value));
  visibleProducts.push({id,name,category,status,roles:matches,product});
 }
 const byName=new Intl.Collator(lang==='zh'?'zh-CN':'en',{numeric:true,sensitivity:'base'});
 visibleProducts.sort((a,b)=>adapterStatusOrder.indexOf(a.status)-adapterStatusOrder.indexOf(b.status)
  ||byName.compare(a.name,b.name)||byName.compare(a.id,b.id));
 $('adapter-roadmap-guide').href=publicPath('/operations/'+(lang==='zh'?'zh-CN':'en')+'/connector-roadmap');
 const trademarks=[...new Set(visibleProducts.map(({id})=>legacyMessage(id)?.trademark||fixedData(id)?.trademark).filter(Boolean))];
 const trademarksNotice=$('adapter-trademarks');
 trademarksNotice.textContent=trademarks.map(t).join(' ');
 trademarksNotice.classList.toggle('hidden',!trademarks.length);
 const planned=[],assessments=[];
 for(const {track,entry:product} of adapterCatalog||[]){
  const {id,category}=product;
  if(products.has(id)||adapterCategory!=='ALL'&&category!==adapterCategory)continue;
  const roadmap=track==='roadmap',status=roadmap?'ROADMAP':'ASSESSMENT';
  if(statusFilter!=='ALL'&&statusFilter!==status)continue;
  const notes=lang==='zh'?product.zh:product.en;
  const scope=['SOURCE','SINK'].filter((role,i)=>notes?.[i]&&(roleFilter==='ALL'||roleFilter===role));
  if(roleFilter!=='ALL'&&!scope.length)continue;
  const name=lang==='zh'&&product.nameZh||product.name;
  const search=[id,name,product.name,product.nameZh,t('adapterCategory_'+category),product.description,
   product.descriptionZh,...(product.zh||[]),...(product.en||[])].join(' ').toLowerCase();
  if(!terms.every(term=>search.includes(term)))continue;
  (roadmap?planned:assessments).push({id,name,category,status,product,roles:[],scope,notes});
 }
 const count=visibleProducts.length+planned.length+assessments.length;
 for(const [label,group,hint] of [['adapterInstalled',visibleProducts],['adapterRoadmap',planned,'adapterPlanHint'],['adapterAssessment',assessments,'adapterAssessHint']]){
  if(!group.length)continue;
  const title=text('h3',t(label)+' · '+group.length,'adapter-group');
  if(hint)title.append(text('small',t(hint),'subtle'));
  fragment.append(title);
  const collapsible=group===assessments&&!terms.length&&group.length>12;
  for(const {id,name,category,status,roles,product,scope,notes} of collapsible&&!expandedAssessments?group.slice(0,12):group){
   const box=text('article','',scope||roles.every(role=>role.status==='PLANNED')?'planned':'');
   box.dataset.adapterProduct=id;box.dataset.adapterCategory=category;box.dataset.adapterStatus=status;
   const brand=roles.find(role=>role.logo);
   const mark=scope?text('span','','connection-mark'):window.RivomeshConnections?.brandMark(id,brand?.logo,brand,false);
   if(scope){
    const image=document.createElement('img');
    image.loading='lazy';image.alt='';image.src=publicPath('/brand/'+product.icon);
    mark.classList.toggle('connection-mark-wide',!!product.wide);
    mark.classList.toggle('adapter-dark-logo',!!product.onDark);
    image.onerror=()=>{mark.textContent=product.mark||name.slice(0,2);};
    mark.append(image);
    box.append(text('span',t(label),'adapter-candidate'));
    for(const role of scope)box.append(text('p',t(role)+' · '+notes[role==='SOURCE'?0:1]));
   }
   const heading=text('div','','adapter-card-heading'),identity=text('div','','adapter-card-identity');
   const details=text('button',name,'adapter-details-button');
   details.type='button';details.setAttribute('aria-haspopup','dialog');
   const showDetails=()=>{
    details.focus({preventScroll:true});
    openAdapterDetails(box,name,heading,product,product?.website||brand?.website||mark?.dataset.website);
   };
   details.onclick=showDetails;
   box.onclick=event=>{if(!event.target.closest('button,a,input,select,details'))showDetails();};
   identity.append(details,text('span',t('adapterCategory_'+category),'adapter-category-label'));
   if(mark)heading.append(mark);
   heading.append(identity);
   if(!scope&&roles.length>1&&new Set(roles.map(capabilityGradeLabel)).size>1){
    const summary=text('div','','adapter-role-summary');
    for(const role of roles){
     const item=text('span',t(role.role)+' · '+capabilityGradeLabel(role));
     item.dataset.role=role.role;
     summary.append(item);
    }
    identity.append(summary);
   }
   const description=(lang==='zh'?product?.descriptionZh:null)||product?.description;
   box.prepend(heading);
   if(description)heading.after(text('p',description,'adapter-product-description'));
   if(brokerWizards[id]?.capabilityGroup?.verifiedRoles
       .every(profile=>roles.some(role=>role.id+':'+role.role===profile&&!role.historicalBuild&&role.status==='VERIFIED')))
    heading.append(badge('VERIFIED'));
   const protocols=new Map(),workspaceProducts=new Set();
   for(const adapter of roles){
    const protocol=window.RivomeshConnections?.brokerProtocol(adapter.id);
    let profile=box;
    if(protocol){
     if(!protocols.has(protocol.id)){
      const group=text('div','','adapter-protocol');
      group.append(text('h3',t(protocol.label)));
      box.append(group);protocols.set(protocol.id,group);
     }
     profile=protocols.get(protocol.id);
    }
    const section=text('section','','adapter-role');
    section.dataset.connectorId=adapter.id;
    section.dataset.connectorRole=adapter.role;
    const note=(lang==='zh'?adapter.noteZh:null)||adapter.note;
    const capture=adapterCaptureLabel(adapter);
    const review=adapter.replicationReview,zh=lang==='zh';
    const observed=adapter.role==='SOURCE'&&running.get(adapter.id);
    if(observed){
     section.append(badge('STREAMING'),text('p',zh?
      '当前可见任务 · 增量运行中 '+observed.count+' · 已完成全量 '+observed.snapshots+' · 已有目标回执 '+observed.delivered:
      'Visible tasks · Streaming '+observed.count+' · Snapshot complete '+observed.snapshots+' · Target acknowledged '+observed.delivered,
      'adapter-runtime-evidence'));
     if(observed.caughtUp)section.append(text('p',zh?
      '全量行数与所有目标回执一致，增量已追平 · '+observed.caughtUp+' 个任务':
      'Snapshot row counts match all targets and incremental delivery is caught up · '+observed.caughtUp+' task(s)',
      'adapter-runtime-receipts'));
    }
    if(adapter.historicalBuild){
     section.dataset.historicalBuild=adapter.historicalBuild;
     section.append(badge(adapter.status));
    }else if(!observed||adapter.status!=='UNVERIFIED')section.append(badge(adapter.status));
    section.append(text('p',t(adapter.role)+(capture?' · '+capture:'')));
    const prior=Object.values(review?.routes||{}).filter(r=>!r.buildScopes?.length)
     .flatMap(r=>r.reports||[]).filter(r=>r.level==='LIVE'&&r.artifactSha256);
    if(prior.length){
     const builds=adapter.historicalBuild?[adapter.historicalBuild.slice(0,8)]:[...new Set(prior.map(r=>r.artifactSha256.slice(0,8)))];
     section.append(text('p',(zh?'历史实测通过 · ':'Historical live tests passed · ')+builds.join(', ')+
      (zh?' ｜ 对应路径本版待复测':' | Corresponding routes pending retest on this build'),'adapter-historical-evidence'));
    }
    if(review?.buildStatus&&(review.currentBuild||review.buildStatus!=='UNVERIFIED')){
     const versions=[...new Set(Object.values(review.routes||{}).flatMap(r=>(r.buildScopes||[]).map(s=>s.version)))];
     const buildLabel=adapter.historicalBuild&&review.buildStatus==='UNVERIFIED'
      ?t('adapterBuildPending'):observed&&review.buildStatus==='UNVERIFIED'
      ?(zh?'当前构建待隔离验收 · 运行记录不覆盖故障恢复测试':'Pending isolated tests · Running tasks do not prove fault recovery')
      :(zh?'当前构建实测 · ':'Current build tests · ')+replicationLabel(review.buildStatus);
     section.append(text('p',[buildLabel,
      ...versions].join(' · '),'subtle'));
    }
    if(adapter.preferredCaptureRoute&&!captureSummary(adapter))section.append(text('p',(zh?'新任务优先采集 · ':'Preferred for new tasks · ')+adapter.preferredCaptureRoute));
    const workspace=workspaceFeatureLabels(adapter);
    if(workspace.length&&!workspaceProducts.has(adapter.id)){
     workspaceProducts.add(adapter.id);
     section.append(text('p',(zh?'工作区（按连接权限） · ':'Workspace (subject to access) · ')+workspace.join(' / ')));
    }
    if(note)section.append(text('p',note));
    const diagnostic=independentCaptureNote(adapter);
    if(diagnostic)section.append(text('p',diagnostic,'subtle'));
    const routes=statusFilter==='BUILD_PENDING'?pendingBuildRoutes(adapter):adapter.replicationProfiles;
    if(routes?.length)section.append(replicationDetails(routes,review,adapter.id));
    if(adapter.nativeProfiles){
     const evidence=text('details','','subtle');
     evidence.append(text('summary',t('adapterEvidenceProfiles')));
     for(const line of adapter.nativeProfiles.split('; '))evidence.append(text('p',line));
     section.append(evidence);
    }
    if(adapter.verificationScope)section.append(text('p',t('adapterVerification_'+
     (adapter.verificationScope==='LOCAL_MULTI_CONTAINER'&&(catalogSnapshot(id)||mppTargets.has(id)||fixedData(id)||dataSnapshot(id))
      ?'LOCAL_DATABASES':adapter.verificationScope)),'subtle'));
    if(adapter.role==='SINK'){
     const recovery=[['transactionSkip','adapterRecoverySkip'],['transactionCompensation','adapterRecoveryCompensation'],['rebuildMode','adapterRecoveryRebuild'],
      ['failureReceiptReview','adapterRecoveryReceipt'],['gapNotification','adapterRecoveryNotice']]
      .filter(([field])=>adapter[field]!=null)
      .map(([field,label])=>t(label)+' · '+t('adapterRecovery_'+adapter[field]));
     if(recovery.length)section.append(text('p',recovery.join(' / '),'subtle'));
    }
    profile.append(section);
   }
   const operational=roles.find(role=>role.connectionSetup);
   if(operational){
    const list=text('dl','','adapter-operational');
    for(const [field,key] of [['connectionSetup','adapterConnectionSetup'],['sqlWorkspace','adapterSqlWorkspace'],
     ['taskJournal','adapterTaskJournal'],['journalConnection','adapterJournalConnection'],['externalJournal','adapterExternalJournal']]){
     const status=operational[field];
     if(!status)continue;
     const row=text('div'),value=text('dd');
     value.append(badge(status==='UNSUPPORTED'?'adapterUnsupported':status));
     row.append(text('dt',t(field==='sqlWorkspace'&&((fixedData(id)||dataSnapshot(id))||nativeSnapshot(id)?.dataWorkspaceButton)?'dataWorkspaceButton':key)),value);
     list.append(row);
    }
    box.append(list);
    if(operational.externalJournal==='UNSUPPORTED')
     box.append(text('p',t(operational.taskJournal==='VERIFIED'?'adapterExternalJournalVerified':'adapterExternalJournalUnavailable'),'subtle'));
   }
   fragment.append(box);
  }
  if(collapsible){
   const more=text('button',t(expandedAssessments?'adapterLess':'adapterMore'),'quiet adapter-more');
   more.setAttribute('aria-expanded',String(expandedAssessments));
   more.onclick=()=>{expandedAssessments=!expandedAssessments;renderAdapters();};
   fragment.append(more);
  }
 }
 if(planned.length||assessments.length){
  const credits=text('a',t('adapterCredits'),'adapter-more');
  credits.href=publicPath('/brand/catalog/attribution.txt');credits.target='_blank';credits.rel='noopener noreferrer';
  fragment.append(credits);
 }
 if(adapterCatalog===null){
  const retry=text('button',t('adapterRetry'),'quiet adapter-more');
  retry.onclick=loadAdapterCatalog;fragment.append(retry);
 }
 $('adapter-count').textContent=t('adapterCount')+' · '+count;
 if(!count&&adapterCatalog!==null)fragment.append(text('p',t('adapterNoMatch'),'subtle'));
 root.replaceChildren(fragment);
}
function renderPreparedSourceCut(root,task){
 const histories=Object.values(legacyJdbcProfiles).map(profile=>profile.namedTableSource?.history).filter(history=>history?.prepared);
 for(const history of histories){
  const spec=history.prepared;
  const cut=[...(task.operations||[])].reverse().find(op=>op.action==='CHECK'&&op.status==='SUCCEEDED'&&op.result?.[spec.result])?.result?.[spec.result];
  const value=cut?.[spec.value],position=cut?.[spec.position];
  if(typeof value!=='string'||!new RegExp(history.pattern).test(value)||!/^\d{1,20}$/.test(position))continue;
  const section=text('details','','callout'),label=text('label'),input=document.createElement('textarea');
  input.readOnly=true;input.rows=3;input.spellcheck=false;input.value=value;
  label.append(text('span',t(spec.label)),input);
  section.append(text('summary',t(spec.label)+' · '+spec.unit+' '+position),text('p',t(spec.hint)),label);
  root.append(section);
 }
}

function openCreate(){if(!can('TASK_CREATE')&&!tenantAdministrator())return;step=0;$('create-form').reset();delete $('create-form').elements.captureRouteId.dataset.source;$('create-form').elements.jobId.value=suggestedResourceId('task');delete $('create-form').elements.targetSchema.dataset.database;$('create-owner').value=$('task-owner').value;$('create-auto-placement').checked=$('task-auto-placement').checked;renderOwners();$('extra-targets').replaceChildren();$('first-extra-mappings').replaceChildren();$('primary-messaging').replaceChildren();extraTargetCounter=1;delete $('create-form').elements.targetType.dataset.configuredProduct;$('primary-target-change').hidden=true;$('wizard-runtime-settings').open=false;for(const controls of Object.values(captureWizardControls))controls.reset();$('wizard-plan-json').open=false;$('step-1').querySelector('.wizard-target-index-policy').open=false;window.RivomeshConnections?.beginWizard();clearWizardErrors();wizardMode();showStep();showManagedDialog($('create-dialog'));}
function updateBrokerSourceFields(form){
 const profile=brokerWizards[wizardSource()]?.source;
 for(const field of profile?.fields||[]){
  if(!field.conditional)continue;
  const input=form[field.name],rule=field.conditional,value=form[rule.field].value;
  const enabled=rule.prefix?value.startsWith(rule.prefix):value.endsWith(rule.suffix);
  input.disabled=!enabled;
  input.closest('label').classList.toggle('hidden',!enabled);
 }
}
function brokerSourceOptions(form,profile){
 const options={};
 for(const [key,option] of Object.entries(profile.fields)){
  const field=typeof option==='string'?option:option.input;
  const value=form[field].value.trim();
  if(value||!profile.optional?.includes(key))options[key]=typeof option==='string'?value:Number(value)*option.scale;
 }
 return options;
}
function sourceConfiguration(f){
 const type=wizardSource(),source={clusterId:f.clusterId.value.trim()},capture=jdbcCaptureWizard(type);
 const version=window.RivomeshConnections?.wizardSourceVersion().expected;
 if(providedMessageSource(type)){
  const options=Object.fromEntries([...$('provided-message-source-fields').querySelectorAll('input')]
   .filter(input=>input.value!=='').map(input=>[input.dataset.sourceOption,input.value]));
  Object.assign(source,{type,connectorKind:'MESSAGE_SOURCE',message:{options}});
 }else if(providedDatabaseSource(type)){
  Object.assign(source,{type,topology:'SINGLE',connectorKind:'DATABASE_SOURCE',jdbc:{}});
  if(providedDatabaseSource(type).configuredJdbc)source.database=f.pgDatabase.value.trim();
 }else if(providedFile(type)){
  Object.assign(source,{type,topology:'SINGLE',jdbc:{}});
  if(providedFile(type).external)source.connectorKind='FILE_SNAPSHOT';
 }else if((jdbcSnapshotWizard(type)||mppTargets.has(type))){
  Object.assign(source,{type,database:f.pgDatabase.value.trim(),topology:'SINGLE',[jdbcSnapshotWizard(type)?.optionsGroup||'jdbc']:{}});
 }else if(fixedData(type)||catalogSnapshotProduct(type)){
  Object.assign(source,{type,topology:'SINGLE',jdbc:{}});
  if(legacyCatalogProfile(type)?.capture)source.serverId=Number(f.serverId.value);
  if(nativeSnapshot(type)?.legacy===false)source.connectorKind='NATIVE_SNAPSHOT';
  if(catalogSnapshot(type)?.external)source.connectorKind='CATALOG_SNAPSHOT';
 }else if(captureWizardControls[type]){
  captureWizardControls[type].configure(source,f);
 }else if(capture){
  const options={publication:f.pgPublication.value.trim(),slotPrefix:f.pgSlotPrefix.value.trim(),
   failoverSlot:!f.pgFailoverSlot.disabled&&f.pgFailoverSlot.checked};
  Object.assign(source,{type,database:f.pgDatabase.value.trim(),topology:'SINGLE',[capture.optionGroup]:options});
  if(!f.pgSecondaryIndexes.disabled&&f.pgSecondaryIndexes.checked)options.captureSecondaryIndexes=true;
  const history=capture.history?.fields;
  if(history?.length&&!f[history[0][0]].disabled&&f[history[0][0]].value.trim())
   for(const [field,option] of history)options[option]=f[field].value.trim();
 }else if(namedTableSource(type)){
  const profile=namedTableSource(type),options={tables:namedTableValues(f,profile)};
  Object.assign(source,{type,database:f[profile.databaseField].value.trim(),topology:'SINGLE',[profile.group]:options});
  const exclusive=profile.exclusiveTable,history=profile.history;
  if(exclusive)options[exclusive.option]=f[exclusive.field].value.trim();
  for(const [key,field] of Object.entries(profile.flags||{}))if(f[field].checked)options[key]=true;
  if(history&&f[history.field].value.trim()){
   options[history.option]=f[history.field].value.trim();
   const second=f[history.otherField].value.trim();
   if(second||!history.otherOptional)options[history.otherOption]=second;
  }
 }else if(brokerWizards[type]?.source?.configuration){
  const profile=brokerWizards[type].source.configuration;
  Object.assign(source,{type,[profile.group]:brokerSourceOptions(f,profile)});
 }else if(legacyMessage(type)?.source){
  const profile=legacyMessage(type).source;
  Object.assign(source,{type,[profile.group]:{
   stream:f.streamSourceStream.value.trim(),[profile.consumerOption]:f.streamSourceDurable.value.trim(),start:f.streamSourceStart.value}});
 }else{
  source.type=type;
 }
 if(version&&!source.expectedVersion)source.expectedVersion=version;
 return source;
}
Object.assign(messages.zh,{
 messageQueue:'队列名称',brokerSourceLimit:'每条消息大小上限（KiB）',
 messageSourceStart:'首次读取位置',messageStartEarliest:'最早保留的消息',messageStartLatest:'从此刻的新消息开始',
 businessStructurePolicy:'目标业务表结构',structurePolicy_CREATE_IF_MISSING:'缺失时创建',
 structurePolicy_USE_EXISTING:'使用已有结构',
 TARGET_EXISTING_STRUCTURE_REQUIRED:'请在目标端创建兼容的业务表，然后从原位点恢复。',
 TARGET_EXISTING_STRUCTURE_PROFILE_UNSUPPORTED:'只有支持已有结构的事务型目标可以复用非分片表。'
});
Object.assign(messages.en,{
 messageQueue:'Queue name',brokerSourceLimit:'Maximum message size (KiB)',
 messageSourceStart:'Initial position',messageStartEarliest:'Earliest retained message',messageStartLatest:'New messages only',
 businessStructurePolicy:'Destination business table structure',structurePolicy_CREATE_IF_MISSING:'Create if missing',
 structurePolicy_USE_EXISTING:'Use existing structure',
 TARGET_EXISTING_STRUCTURE_REQUIRED:'Create a compatible business table on the destination, then resume from the saved checkpoint.',
 TARGET_EXISTING_STRUCTURE_PROFILE_UNSUPPORTED:'Reuse of existing structure requires a supported transactional target and non-sharded tables.'
});
const pipelineRuntimeDefaults={chunkSize:1000,pollIntervalMillis:200,retryDelayMillis:2000};
function wizardRuntimeSettings(fields){
 return Object.fromEntries(Object.entries(pipelineRuntimeDefaults)
  .map(([key])=>[key,fields[key].valueAsNumber])
  .filter(([key,value])=>Number.isInteger(value)&&value!==pipelineRuntimeDefaults[key]));
}
function nativeTargetOptions(target,root){
 const profile=nativeSnapshot(target.product);
 if(!profile)return;
 if(!profile.legacy)target.connectorKind='NATIVE_SNAPSHOT';
 const options={};
 for(const input of root.querySelectorAll('[data-native-target-option]')){
  if(!Number.isInteger(input.valueAsNumber))continue;
  const legacy=profile.legacyOption;
  if(legacy?.key===input.dataset.nativeTargetOption)target[legacy.group]={[legacy.field]:input.valueAsNumber};
  else if(!profile.legacy)options[input.dataset.nativeTargetOption]=String(input.valueAsNumber);
 }
 if(Object.keys(options).length)target.connectorOptions=options;
}
function configFromForm(){const f=$('create-form').elements,source=sourceConfiguration(f);
 const target={type:f.targetType.value,schema:f.targetSchema.value.trim(),metadataSchema:f.metadataSchema.value.trim()};
 const dbs=sourceDatabases(),mappings={};if(dbs.length)mappings[dbs[0]]=target.schema;$('first-extra-mappings').querySelectorAll('input').forEach(input=>mappings[input.dataset.database]=input.value.trim());
 const targets=[{id:f.targetId.value.trim(),product:target.type,metadataSchema:target.metadataSchema,mappings,uniquePolicy:f.uniquePolicy.value}];
 if(f.syncMode.value!=='SNAPSHOT_AND_INCREMENTAL')targets[0].syncMode=f.syncMode.value;
 if(!f.businessStructurePolicy.disabled&&f.businessStructurePolicy.value==='USE_EXISTING')targets[0].businessStructurePolicy='USE_EXISTING';
 Object.assign(targets[0],tableRoutesFromForm($('primary-table-routes'),mappings));
 document.querySelectorAll('#extra-targets .target-settings').forEach(card=>{const value=field=>card.querySelector('[data-field="'+field+'"]').value,rows={};card.querySelectorAll('.mapping-fields input').forEach(input=>rows[input.dataset.database]=input.value.trim());targets.push({id:value('id').trim(),product:value('product'),metadataSchema:value('metadataSchema').trim(),mappings:rows,uniquePolicy:value('uniquePolicy')});if(value('syncMode')!=='SNAPSHOT_AND_INCREMENTAL')targets.at(-1).syncMode=value('syncMode');if(value('businessStructurePolicy')==='USE_EXISTING')targets.at(-1).businessStructurePolicy='USE_EXISTING';Object.assign(targets.at(-1),tableRoutesFromForm(card.querySelector('.table-routes'),rows));});
 targets.forEach((target,index)=>{if(singleConnectedDatabase(target.product))target.metadataSchema=Object.values(target.mappings)[0];const acknowledgement=jdbcLegacyTarget(target.product)?.acknowledgement;if(acknowledgement){const root=index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1];target[acknowledgement.group]={[acknowledgement.field]:targetField(root,'jdbcAcknowledgement').checked};}const nativeRoot=index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1];nativeTargetOptions(target,nativeRoot);applyAnalyticalWizardOptions(target,nativeRoot);if(messagingProduct(target.product)||providedJdbc(target.product)||providedAnalytical(target.product)){
  const root=index===0?$('primary-messaging'):document.querySelectorAll('#extra-targets .messaging-settings')[index-1];
  if(messagingProduct(target.product))target.messaging=messageSettings(root,target.product);
  if(providedJdbc(target.product))target.connectorKind='JDBC';
  if(providedAnalytical(target.product))target.connectorKind='ANALYTICAL';
  if(providedMessage(target.product)||providedJdbc(target.product)||providedAnalytical(target.product))target.connectorOptions=Object.fromEntries(
   [...root.querySelectorAll('[data-connector-option]')].filter(field=>field.value.trim())
    .map(field=>[field.dataset.connectorOption,field.value.trim()]));
 }});
 for(const target of targets){
  if(providedFile(target.product)?.external)target.connectorKind='FILE_SNAPSHOT';
  if(providedStatefulTarget(target.product))target.connectorKind='STATEFUL';
  const snapshot=catalogSnapshot(target.product);
  if(snapshot?.external&&snapshot.snapshotTarget)target.connectorKind='CATALOG_SNAPSHOT';
 }
 if(!f.captureRouteId.disabled&&f.captureRouteId.value&&targets.some(t=>t.syncMode!=='SNAPSHOT_ONLY'))
  source.captureRouteId=f.captureRouteId.value;
 const journal={mode:f.journalMode.value,maxBytes:Number(f.journalMaxMiB.value)*1024*1024,namespace:'sync_log'};if(journal.mode==='EXTERNAL')Object.assign(journal,{product:f.journalProduct.value,namespace:f.journalNamespace.value.trim()});
 if(f.automaticFailover.checked&&automaticFailoverAvailable())
  Object.assign(journal,{replicateLocalJournal:true,automaticFailover:true});
 const history=flatHistory(source.type), historyValue=flatHistoryValue(source.type,f);
 const sourceTables=window.RivomeshConnections?.wizardSelectedTables();
 return {formatVersion:1,pipelineId:f.jobId.value.trim(),nodeId:'console-worker',source,databases:dbs,targets,journal,...wizardRuntimeSettings(f),
         ...(captureWizardControls[wizardSource()]?.taskOptions?.()??{}),
         ...(sourceTables&&Object.keys(sourceTables).length?{sourceTables}:{}),
         ...datasetFromForm(source,sourceTables,targets),
         ...(historyValue?{[history.property]:historyValue}:{})};}
function connectionBindingsForCreate(){
 const bindings=window.RivomeshConnections?.wizardBinding();
 const panel=$('primary-table-routes').querySelector('[data-route-editor]');
 return bindings?{bindings:{...bindings,...panel?.pins()}}:{};
}
Object.assign(messages.zh,{
 FIDELITY_PLAN_REQUIRED:'请先预检并保存保真计划，再启动任务。',
 CONNECTION_TASK_REFERENCES_REQUIRED:'请选择源、每个目标和所需日志的已保存连接。',
 CONNECTION_TASK_INLINE_CREDENTIAL:'请在连接详情维护账号和凭证。',
 CONNECTION_TASK_INLINE_ENDPOINT:'请在连接详情维护连接地址。'
});
Object.assign(messages.en,{
 FIDELITY_PLAN_REQUIRED:'Run preflight and save the fidelity plan before starting.',
 CONNECTION_TASK_REFERENCES_REQUIRED:'Choose saved connections for the source, each destination and any external journal.',
 CONNECTION_TASK_INLINE_CREDENTIAL:'Manage accounts and credentials on saved connections.',
 CONNECTION_TASK_INLINE_ENDPOINT:'Manage endpoints on saved connections.'
});
function wizardRequest(){
 return {config:configFromForm(),...connectionBindingsForCreate(),...ownerSelection()};
}
let reviewedPlan=null;
function taskCreation(){
 const body=wizardRequest();
 if(reviewedPlan){
  if(reviewedPlan.input!==JSON.stringify(body))
   throw new Error(lang==='zh'?'配置已变更，请重新预检。':'Configuration changed. Run preflight again.');
  body.config.fidelityPlan=reviewedPlan.reference;
 }
 return {route:tenantAdministrator()?'/tasks':'/v1/tasks',body};
}
function connectionBindingPreview(){const value=connectionBindingsForCreate().bindings;return value?{connectionBindings:value}:{};}
let projectionPreviewGeneration=0;
function resetWizardProjection(){
 reviewedPlan=null;
 projectionPreviewGeneration++;
 $('wizard-projection').replaceChildren();
 $('preview-wizard-projection').disabled=false;
}
function needsWizardPlan(config){
 const targets=capabilities.find(c=>c.role==='SOURCE'&&c.id===config.source.type)?.nativeFidelityTargets;
 return !config.datasetRouting&&targets?.length&&config.targets.every(t=>targets.includes(t.product));
}
$('preview-wizard-projection').onclick=async()=>{
 if(step!==2||!$('create-dialog').open||!can('TASK_CREATE')&&!tenantAdministrator())return;
 const generation=++projectionPreviewGeneration,button=$('preview-wizard-projection'),root=$('wizard-projection');
 reviewedPlan=null;
 button.disabled=true;root.replaceChildren(text('p',t('pending'),'subtle'));
 try{
  const input=JSON.stringify(wizardRequest());
  const result=await resourceApi(tenantAdministrator()?'/tasks/import/preview-mapping':'/tasks/preview-mapping',{method:'POST',
   headers:{'Content-Type':'application/json','X-Request-ID':requestId()},
   body:input});
  if(generation!==projectionPreviewGeneration||step!==2||!$('create-dialog').open)return;
  const info=result.projectionPreview?.fidelity;
  if(info?.origin==='CREATE'&&info.admitted&&info.reference)
   reviewedPlan={input,reference:info.reference};
  renderMappingPreview(root,result);
 }catch(error){
  if(generation===projectionPreviewGeneration&&step===2&&$('create-dialog').open)
   root.replaceChildren(text('p',error.message,'error'));
 }finally{if(generation===projectionPreviewGeneration)button.disabled=false;}
};
function clearWizardErrors(){
 $('create-error').textContent='';
 $('wizard-source-scope-error').textContent='';
}
function renderTaskPlan(root,config,bindings,includeRuntime=false){
 const source=config.source||{},product=id=>window.RivomeshConnections?.productLabel(id)||id;
 const type=source.type||defaultTaskSource;
 const lines=[];
 const scope=config.sourceTables&&Object.keys(config.sourceTables).length
  ?Object.entries(config.sourceTables).flatMap(([namespace,tables])=>tables.map(table=>namespace+'.'+table))
  :source[namedTableSource(type)?.group]?.tables?.length?source[namedTableSource(type).group].tables
  :config.databases||[];
 const message=source[brokerWizards[type]?.source?.configuration?.group||legacyMessage(type)?.source?.group];
 const resource=message&&(message.topic||message.stream||message.queue);
 const consumer=message&&(message.groupId||message.durable||message.subscription||message.consumer);
 const capturePlan=captureWizardControls[type]?.planSummary?.(config,scope);
 const sourceScope=capturePlan?.scope??scope;
 lines.push([t('sourceEngine'),[...new Set([product(type),bindings?.source?.id,source.database,resource,consumer,...sourceScope].filter(Boolean))].join(' · ')]);
 const named=namedTableSource(type),history=named?.history,options=source[named?.group];
 const jdbcCapture=jdbcCaptureWizard(type);
 const start=config[flatHistory(type)?.property]||capturePlan?.start||source[jdbcCapture?.optionGroup]?.startLsn
  ||options?.[history?.otherOptional?history.otherOption:history?.option];
 const startLabel=start||(history?.otherOptional&&options?.[history.option]?t('wizardSavedSourceCut')
  :message?.start?t(message.start==='EARLIEST'?'wizardStartEarliest':'wizardStartLatest')
  :brokerWizards[type]?.source?.startLabel?t(brokerWizards[type].source.startLabel)
  :message?t('wizardStartQueue'):t('wizardStartDefault'));
 lines.push([t('wizardStartupPosition'),capturePlan?.slot?capturePlan.slot+' · '+startLabel:startLabel]);
 lines.push(...(capturePlan?.details??[]));
 const route=config.datasetRouting;
 if(route){
  const d=route.dataset;
  lines.push([t('datasetRouting'),[d.id,d.merge,route.conflict,route.alignment,d.rule?.type].filter(Boolean).join(' · ')]);
  for(const b of route.bindings)lines.push([b.path.join(' / ')||d.id,b.location.targetId+' · '+b.location.namespace+'.'+b.location.object]);
 }
 for(const target of config.targets||[config.target].filter(Boolean)){
  const id=target.product||target.type||'';
  const details=[product(id),bindings?.targets?.[target.id]?.id,t('mode_'+(target.syncMode||'SNAPSHOT_AND_INCREMENTAL'))];
  for(const [sourceName,namespace] of Object.entries(target.mappings||{}))details.push(sourceName+' → '+namespace);
  if(target.schema)details.push(target.schema);
  if(!messagingProduct(id)){
   details.push(t('structurePolicy_'+(target.businessStructurePolicy||'CREATE_IF_MISSING')));
   for(const route of target.tableRoutes||[]){
    let mapping=route.sourceDatabase+'.'+route.sourceTable+' → '+route.targetNamespace+'.'+route.targetTable;
    if(route.shardKey&&route.shardCount){
     const bucket=route.shardBucket==null?'':', '+t('wizardRouteShardBucket')+' '+route.shardBucket;
     mapping+=' ('+t('wizardRouteShard')+' '+route.shardKey+' × '+route.shardCount+bucket+')';
    }
    if(route.shardSchemas?.length)mapping+=' · '+route.shardSchemas.join(', ');
    details.push(mapping);
   }
  }else{
   const destination=target.messaging;
   if(destination)details.push(destination.topic||destination.stream||destination.physicalTopic?.topicId);
  }
  lines.push([t('targetInstance')+(target.id?' · '+target.id:''),details.filter(Boolean).join(' · ')]);
 }
 if(includeRuntime)lines.push([t('wizardRuntimeSettings'),Object.entries(pipelineRuntimeDefaults).map(([key,fallback])=>
  t(({chunkSize:'configurationChunk',pollIntervalMillis:'configurationPoll',retryDelayMillis:'configurationRetry'})[key])
   +' '+(config[key]??fallback)).join(' · ')]);
 const summary=text('dl','');
 for(const [label,value] of lines){
  const row=text('div','');row.append(text('dt',label),text('dd',value));summary.append(row);
 }
 root.replaceChildren(summary);
}
function renderWizardPlan(config){
 renderTaskPlan($('wizard-plan-summary'),config,connectionBindingsForCreate().bindings,true);
}
function showStep(){updateCapturePolicies();resetWizardProjection();$('create-dialog-body').scrollTop=0;[0,1,2].forEach(i=>{$('step-'+i).classList.toggle('hidden',i!==step);$('step-label-'+i).classList.toggle('current',i===step);});$('previous-step').disabled=step===0;$('next-step').classList.toggle('hidden',step===2);$('save-task').classList.toggle('hidden',step!==2);if(step===1){mappingFields();window.RivomeshConnections?.syncWizard();}if(step===2){const config=configFromForm();renderWizardPlan(config);const plan=maskPlan({...config,...connectionBindingPreview()});$('plan-preview').textContent=JSON.stringify(taskPlacementEnabled()?{...ownerSelection(),config:plan}:plan,null,2);}}
function notifyPlacement(task){
 if(!['CREATE','DELEGATED_CREATE','TASK_TUNING'].includes(task.action)||!task.requestId){notify(t(globalTasks()?'accepted':'created'));return;}
 const page=tenantPage;
 const message=$('notice'),receipt=text('button',t('ratisNodeCommandReceipt'),'quiet');
 receipt.type='button';
 receipt.onclick=async()=>{
  try{
   if(page!==tenantPage)return;
   const latest=await resourceApi('/tasks/'+encodeURIComponent(task.taskId)+'/control-commands/'+encodeURIComponent(task.requestId));
   notifyPlacement(latest);
   if(latest.phase==='SUCCEEDED')await refresh();
  }catch(error){notify(error.message);}
 };
 notify(explain(task.code));message.append(' ',receipt);
}
Object.assign(messages.zh,{
 delegatedDuplicate:'请为每个目标选择不同的连接。',
 delegatedTaskHelp:'选择获授权的连接、同步模式和源表。保存后可以检查任务再启动。',
 delegatedTableScope:'一次只能选择同一个库或 Schema 下的表，最多 100 张。',delegatedTargetStep:'02 · 目标与同步模式',delegatedSourceScope:'源数据库或 Schema',delegatedTargetScope:'目标数据库或 Schema',
 delegatedTaskTable:'源表（每行一个，最多 100 张）',delegatedTaskPublication:'源端 Publication（仅包含所选表）',
 delegatedTaskInvalidTables:'请输入 1 到 100 个不同的表名，每行一个。表名可包含字母、数字和下划线，并以字母或下划线开头。',
 delegatedTaskExistingBaseline:'仅增量要求目标已有与源端一致的表结构和数据。启动时会核对基线，匹配后继续同步后续变更。',
 DELEGATED_TASK_MODE_UNAVAILABLE:'当前源连接和目标连接的组合未开放此同步模式。',
 DELEGATED_TASK_PUBLICATION_REQUIRED:'请输入源端已有的 Publication，且只包含所选表。',
 delegatedTaskNoBindings:'请让管理员授权符合要求的源连接和目标连接。',
 revokeTaskCreatorAccess:'撤销创建者权限',revokeTaskCreatorHelp:'撤销创建者对此任务的默认权限？从其他角色获得的授权仍然有效。',
 DELEGATED_TASK_REQUEST_INVALID:'请核对任务标识、连接修订和表的数据库或 Schema。',
 DELEGATED_TASK_PAIRING_UNAVAILABLE:'所选连接暂不支持通过委派创建单表全量任务。'
});
Object.assign(messages.en,{
 delegatedDuplicate:'Choose a different connection for each destination.',
 delegatedTaskHelp:'Choose authorized connections, a sync mode and the source tables. Save the task before checking and starting it.',
 delegatedTableScope:'Select up to 100 tables from one database or schema.',delegatedTargetStep:'02 · Target and sync mode',delegatedSourceScope:'Source database or schema',delegatedTargetScope:'Destination database or schema',
 delegatedTaskTable:'Source tables (one per line, up to 100)',delegatedTaskPublication:'Existing source publication (selected tables only)',
 delegatedTaskInvalidTables:'Enter 1 to 100 distinct table names, one per line. Names can contain letters, digits and underscores and must begin with a letter or underscore.',
 delegatedTaskExistingBaseline:'Changes only requires matching tables and data on the destination. Startup verifies the baseline before applying subsequent changes.',
 DELEGATED_TASK_MODE_UNAVAILABLE:'This source and destination pair does not offer the selected sync mode.',
 DELEGATED_TASK_PUBLICATION_REQUIRED:'Enter an existing publication that contains only the selected source tables.',
 delegatedTaskNoBindings:'Ask an administrator to grant use of an eligible source and destination connection.',
 revokeTaskCreatorAccess:'Revoke creator access',revokeTaskCreatorHelp:'Revoke the default access granted to the creator? Grants from other roles stay active.',
 DELEGATED_TASK_REQUEST_INVALID:'Check the task ID, connection revisions, and database or schema names.',
 DELEGATED_TASK_PAIRING_UNAVAILABLE:'The selected connections do not support delegated one-table snapshot tasks.'
});
function openDelegatedTask(){
 const tenant=tenantPage;
 const dialog=text('dialog'),title=text('h2',t('createTitle')),close=text('button','×','quiet');
 const form=text('form'),fields=text('section','','form-grid'),footer=text('div');
 const feedback=text('p','','subtle'),help=text('p',t('delegatedTaskHelp'),'subtle');
 const more=text('button',t('connectionWizardMore'),'quiet'),save=text('button',t('saveTask'),'primary');
 title.id='delegated-task-title';dialog.setAttribute('aria-labelledby',title.id);
 close.setAttribute('aria-label',t('connectionClose'));close.onclick=()=>dialog.close();
 form.id='delegated-task-form';save.type='submit';save.setAttribute('form',form.id);save.disabled=true;
 more.type='button';more.hidden=true;feedback.setAttribute('role','status');
 const source=text('select'),target=text('select');
 function field(label,input){const row=text('label');input.required=true;row.append(text('span',t(label)),input);fields.append(row);return input;}
 function name(label){const input=text('input');input.pattern='[A-Za-z_][A-Za-z0-9_]{0,62}';return field(label,input);}
 const id=field('taskId',text('input'));id.pattern='[A-Za-z0-9][A-Za-z0-9._\\-]{0,127}';
 id.value=suggestedResourceId('sync','snapshot');
 const owner=session?.delegatedTaskCluster?field('ownerNode',text('select')):null;
 field('connectionSourceChoice',source);field('connectionTargetChoice',target);
 const mode=field('syncMode',text('select'));mode.name='syncMode';
 const sourceScope=name('delegatedSourceScope');sourceScope.name='sourceScope';
 const tables=field('delegatedTaskTable',text('textarea'));tables.name='tables';tables.rows=3;tables.maxLength=6500;
 const targetScope=name('delegatedTargetScope');targetScope.name='targetScope';
 const baseline=text('p',t('delegatedTaskExistingBaseline'),'subtle');baseline.hidden=true;
 const publication=field('delegatedTaskPublication',text('input'));
 publication.pattern='[a-z_][a-z0-9_]{0,30}';publication.maxLength=31;
 const destination=text('section','','form-grid'),review=text('section','','wizard-plan-summary');
 destination.append(target.parentElement,targetScope.parentElement,mode.parentElement);
 fields.append(sourceScope.parentElement,publication.parentElement,tables.parentElement);
 tables.parentElement.className='connection-editor-span';
 const steps=text('div','','steps'),panels=[fields,destination,review];
 const previous=text('button',t('previous'),'quiet'),next=text('button',t('next'),'primary');
 previous.type=next.type='button';form.noValidate=true;
 for(const key of ['step0','delegatedTargetStep','step2'])steps.append(text('span',t(key)));
 const options=new Map();
 let stage=0;
 dialog.classList.add('task-create-dialog');
 const mapping=text('section','','wizard-target-mappings connection-editor-span');
 const route=text('div','','wizard-target-mapping'),origin=text('div','','wizard-mapping-source');
 route.append(origin,targetScope.parentElement);
 mapping.append(text('h3',t('tableRouting')),route);
 destination.append(mapping);
 const readable=new Map(),pickers=[],extra=[];
 const targets=()=>[target,...extra.map(item=>item.select)];
 const add=text('button',t('addTarget'),'quiet');
 add.type='button';add.dataset.delegatedAddTarget='';
 if(tenant)destination.append(add);
 function updateAdd(){
  add.disabled=target.options.length<=targets().length;
 }
 function decorate(select){
  window.RivomeshConnections.decorateProduct(select,{
   compact:true,searchLabel:'structureFindConnection',emptyLabel:'structureNoConnectionMatch'
  });
 }
 add.onclick=()=>{
  if(add.disabled||stage!==1)return;
  const panel=text('section','','wizard-target-mappings connection-editor-span');
  const select=text('select'),scope=text('input'),remove=text('button',t('removeTarget'),'quiet');
  remove.type='button';scope.pattern=targetScope.pattern;select.required=scope.required=true;
  const used=new Set(targets().map(control=>control.value));
  for(const option of target.options)select.append(option.cloneNode(true));
  select.value=[...select.options].find(option=>!used.has(option.value)).value;
  const row={select,scope};
  extra.push(row);
  const connection=text('label'),mapping=text('label');
  connection.append(text('span',t('connectionTargetChoice')),select);
  mapping.append(text('span',t('delegatedTargetScope')),scope);
  const grid=text('div','','form-grid');grid.append(connection,mapping);
  panel.append(grid,remove);add.before(panel);
  if(chooseScope)chooseScope(scope,'wizardPickSourceValue',select);
  function changed(){
   request=requestId();syncPickers();syncModes();updateAdd();
  }
  select.onchange=()=>{scope.value='';decorate(select);changed();};
  remove.onclick=()=>{
   const index=pickers.findIndex(([,control])=>control===select);
   if(index>=0)pickers.splice(index,1);
   extra.splice(extra.indexOf(row),1);panel.remove();changed();
  };
  decorate(select);changed();scope.focus();
 };
 let chooseScope;
 function syncPickers(){
  for(const [button,select] of pickers){
   const row=options.get(select.value);
   button.hidden=!row||readable.get(row.id)!==row.revision;
  }
 }
 async function loadReadable(){
  if(!pickers.length)return;
  let cursor;
  try{
   do{
    const query=new URLSearchParams({limit:'50',...(cursor?{after:cursor}:{})});
    const page=await resourceApi('/query-connections?'+query);
    if(!dialog.open||tenant!==tenantPage)return;
    for(const row of page.connections)if(!row.filePreview)readable.set(row.id,row.revision);
    syncPickers();
    cursor=page.next;
   }while(cursor);
  }catch(error){if(dialog.open&&tenant===tenantPage)feedback.textContent=error.message;}
 }
 if(tenant&&canOpenSqlWorkspace()&&window.RivomeshConnectionExplorer){
  const valid=value=>/^[A-Za-z_][A-Za-z0-9_]{0,62}$/.test(value);
  function catalogButton(control,caption,select,multiple=false){
   const button=text('button',t(caption),'quiet');
   button.type='button';button.dataset.wizardObjectPicker='';
   const container=text('div','','task-object-choice');
   const field=control.parentElement;
   field.replaceWith(container);container.append(field,button);
   button.hidden=true;pickers.push([button,select]);
   if(multiple)container.classList.add('connection-editor-span');
   button.onclick=()=>{
    const row=options.get(select.value);
    if(!row||readable.get(row.id)!==row.revision)return;
    const role=select===source?'SOURCE':'SINK',level=select===source?row.sourceLevel:'SCHEMA';
    const namespace=entry=>level==='CATALOG'?entry.scope.catalog:entry.scope.schema;
    const current=()=>tenant===tenantPage&&dialog.open&&select.value===row.id&&button.isConnected;
    const write=(input,value)=>{input.value=value;input.dispatchEvent(new Event('input',{bubbles:true}));};
    const picker={role,current,tenantCatalog:true,selectionKind:multiple?'TABLE':level};
    if(multiple){
     picker.eligible=entry=>entry.kind==='TABLE'&&valid(entry.item.name)&&valid(namespace(entry))&&!/VIEW/i.test(entry.item.type||'');
     picker.apply=entries=>{
      const names=new Set(entries.map(entry=>entry.item.name));
      if(!entries.length||entries.length>100||names.size!==entries.length||new Set(entries.map(namespace)).size!==1
         ||new Set(entries.map(entry=>entry.scope.catalog)).size!==1)
       return 'delegatedTableScope';
      write(sourceScope,namespace(entries[0]));write(tables,[...names].join('\n'));return button;
     };
    }else{
     picker.updates=(kind,scope,item)=>kind===level&&valid(item.name);
     picker.onChoose=(kind,scope,item)=>{write(control,item.name);return button;};
    }
    window.RivomeshConnectionExplorer.open({...row,roles:{[role]:{}}},{preview:false},picker);
   };
  }
  chooseScope=catalogButton;
  catalogButton(sourceScope,'wizardPickSourceValue',source);
  catalogButton(tables,'wizardChooseSourceTables',source,true);
  catalogButton(targetScope,'wizardPickSourceValue',target);
 }
 function show(index){
  stage=index;
  origin.textContent=sourceScope.value;
  panels.forEach((panel,i)=>{
   panel.classList.toggle('hidden',i!==index);
   steps.children[i].classList.toggle('current',i===index);
   if(i===index)steps.children[i].setAttribute('aria-current','step');
   else steps.children[i].removeAttribute('aria-current');
  });
  previous.disabled=!index;next.hidden=index===2;save.hidden=index!==2;
  help.hidden=index!==0;baseline.hidden=index!==1||mode.value!=='INCREMENTAL_ONLY';
  more.hidden=index===2||!after&&!retry;
  feedback.textContent='';
  if(index===2){
   const list=text('dl');
   for(const control of [id,owner,source,sourceScope,tables,publication,target,targetScope,...extra.flatMap(row=>[row.select,row.scope]),mode]){
    if(!control||control.disabled)continue;
    const item=text('div');
    item.append(text('dt',control.parentElement.firstElementChild.textContent),
     text('dd',control.selectedOptions?.[0]?.textContent??control.value.trim().split(/\r?\n/).join(', ')));
    list.append(item);
   }
   review.replaceChildren(list,text('p',t('delegatedTaskHelp'),'callout'));
  }
  const body=form.closest('.dialog-content');
  if(body){body.scrollTop=0;steps.children[index].tabIndex=-1;steps.children[index].focus({preventScroll:true});}
 }
 previous.onclick=()=>show(stage-1);
 next.onclick=()=>form.requestSubmit();
 const requirePublication=()=>options.get(source.value)?.publicationRequired===true;
 function syncPublication(){
  publication.disabled=!requirePublication();
  publication.closest('label').classList.toggle('hidden',publication.disabled);
 }
 function showModeHelp(){baseline.hidden=mode.value!=='INCREMENTAL_ONLY';}
 function syncModes(){
  const selected=mode.value;
  const supported=options.get(source.value)?.streamingTargets??{};
  const modes=targets().map(control=>supported[options.get(control.value)?.product]??[]);
  const available=modes[0].filter(value=>modes.every(list=>list.includes(value)));
  mode.replaceChildren(...['SNAPSHOT_ONLY',...available].map(value=>{
   const option=text('option',t('mode_'+value));option.value=value;return option;
  }));
  if([...mode.options].some(option=>option.value===selected))mode.value=selected;
  showModeHelp();
 }
 for(const control of [source,target])control.addEventListener('change',()=>{
  syncPickers();window.RivomeshConnections.decorateProduct(control);
  if(control===source){sourceScope.value='';tables.value='';}
  else targetScope.value='';
  request=requestId();
 });
 source.onchange=()=>{publication.value='';syncPublication();syncModes();};
 target.onchange=syncModes;mode.onchange=showModeHelp;
 syncPublication();syncModes();
 let after='',loading=false,retry=false,request=requestId();
 async function load(){
  if(loading)return;
  loading=true;more.disabled=true;next.disabled=true;feedback.textContent=t('pending');
  try{
   const page=await resourceApi('/task-connection-options?'+new URLSearchParams({limit:'20',...(after?{after}:{})}));
   if(owner){
    const selectedOwner=owner.value;
    owner.replaceChildren(...(page.executors??[]).map(node=>{
     const option=text('option',node.id);option.value=node.id;return option;
    }));
    if([...owner.options].some(option=>option.value===selectedOwner))owner.value=selectedOwner;
   }
   for(const row of page.connections){
    if(options.has(row.id))continue;
    options.set(row.id,row);
    for(const select of [source,...targets()]){
     if(!row.roles.includes(select===source?'SOURCE':'SINK'))continue;
     const option=text('option',row.name+' · '+row.id);option.value=row.id;
     Object.assign(option.dataset,{product:row.product,pickerName:row.name,pickerContext:row.product+' · '+row.id});
     select.append(option);
    }
   }
   for(const select of [source,...targets()])decorate(select);
   updateAdd();
   retry=false;after=page.next;more.hidden=!after;more.textContent=t('connectionWizardMore');
   syncPickers();syncPublication();syncModes();
   save.disabled=!source.value||!target.value||Boolean(owner&&!owner.value);
   feedback.textContent=save.disabled?t('delegatedTaskNoBindings'):'';
  }catch(error){retry=true;feedback.textContent=error.message;more.hidden=false;more.textContent=t('connectionWizardRetry');}
  finally{loading=false;more.disabled=false;next.disabled=save.disabled;}
 }
 more.onclick=load;
 form.addEventListener('input',()=>{request=requestId();});
 form.onsubmit=async event=>{
  event.preventDefault();if(save.disabled)return;
  for(let i=0;i<=Math.min(stage,1);i++){
   const invalid=panels[i].querySelector(':invalid');
   if(invalid){show(i);invalid.reportValidity();return;}
  }
  const selectedTables=tables.value.split(/\r?\n/).map(name=>name.trim()).filter(Boolean);
  if(!selectedTables.length||selectedTables.length>100||new Set(selectedTables).size!==selectedTables.length
     ||selectedTables.some(name=>!/^[A-Za-z_][A-Za-z0-9_]{0,62}$/.test(name))){
   show(0);feedback.textContent=t('delegatedTaskInvalidTables');tables.focus();return;
  }
  if(stage>0&&new Set(targets().map(control=>control.value)).size!==targets().length){
   show(1);feedback.textContent=t('delegatedDuplicate');return;
  }
  if(stage===0||stage===1&&!tenant){show(stage+1);return;}
  const pin=select=>({id:select.value,revision:options.get(select.value).revision});
  const body=JSON.stringify({id:id.value,source:pin(source),target:pin(target),sourceScope:sourceScope.value,
     ...(extra.length?{additionalTargets:extra.map(row=>({target:pin(row.select),targetScope:row.scope.value}))}:{}),
     targetScope:targetScope.value,...(selectedTables.length===1?{table:selectedTables[0]}:{tables:selectedTables}),
     ...(mode.value==='SNAPSHOT_ONLY'?{}:{syncMode:mode.value}),...(owner?{ownerNodeId:owner.value}:{}),
     ...(requirePublication()?{sourcePublication:publication.value}:{})});
  previous.disabled=save.disabled=next.disabled=more.disabled=true;
  feedback.textContent=t('pending');
  const submitted=request;
  try{
   if(tenant!==tenantPage)return;
   const preview=stage===1;
   const path=preview?'/tasks/import/preview':tenant?'/tasks':'/tasks/delegated';
   const receipt=await resourceApi(path,{method:'POST',headers:{'Content-Type':'application/json',
    'X-Request-ID':preview?requestId():submitted},body});
   if(tenant!==tenantPage||!dialog.open)return;
   if(preview){
    if(request!==submitted||receipt.taskId!==id.value)throw new Error(t('SESSION_CHANGED'));
    show(2);return;
   }
   dialog.close();if(owner)notifyPlacement(receipt);
   await refresh();
   if(!tenant)showTaskList();
   else if(tenant===tenantPage)await loadTenantTasks(tenant);
  }catch(error){feedback.textContent=error.message;}
  finally{previous.disabled=save.disabled=next.disabled=more.disabled=false;}
 };
 form.append(steps,help,fields,destination,baseline,review,feedback,more);
 footer.append(previous,next,save);next.disabled=true;
 layoutDialog(dialog,title,close,[form],footer);show(0);
 dialog.addEventListener('close',()=>dialog.remove(),{once:true});
 document.body.append(dialog);showManagedDialog(dialog);void load();void loadReadable();
}
$('next-step').onclick=async()=>{
 clearWizardErrors();
 const controls=captureWizardControls[wizardSource()];
 const preparation=step===0?controls?.prepareNext?.():null;
 if(preparation&&await preparation===false)return;
 if(!validateStep(step))return;
 step++;showStep();
};$('previous-step').onclick=()=>{clearWizardErrors();step=Math.max(0,step-1);showStep();};$('new-task').onclick=()=>session?.delegatedTaskCreateAvailable?openDelegatedTask():openCreate();$('close-create').onclick=()=>{$('create-dialog').close();clearDraft();};
$('create-form').addEventListener('submit',async e=>{e.preventDefault();if(step!==2)return;clearWizardErrors();for(let i=0;i<2;i++)if(!validateStep(i)){step=i;showStep();if($('wizard-source-scope-error').textContent)$('create-form').elements.sourceScope.focus();return;}const button=$('save-task');button.disabled=true;try{
 if(!reviewedPlan&&needsWizardPlan(configFromForm())){
  const preview=$('preview-wizard-projection');
  if(preview.disabled)return;
  await preview.onclick();
  if(!reviewedPlan||step!==2||!$('create-dialog').open)return;
 }
 const {route,body}=taskCreation();const task=await resourceApi(route,{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},body:JSON.stringify(body)});selected=task.id||task.taskId;$('create-dialog').close();clearDraft();clearTaskPages();notifyPlacement(task);if(tenantPage)await loadTenantTasks(tenantPage);else await refresh();}catch(error){$('create-error').textContent=error.message;}finally{button.disabled=false;}});
function establishSession(path,options){
 forgetSession();const generation=sessionGeneration;
 return queueAuth(async()=>{if(generation!==sessionGeneration)return;try{
  session=await api(path,options);
  $('login-dialog').close();$('login-error').textContent='';
  await refresh(true);
 }catch(error){if(generation===sessionGeneration||error.code==='UNAUTHORIZED')$('login-error').textContent=error.message;showLogin();throw error;}});
}
function signIn(credential){
 return establishSession('/session',{method:'POST',headers:{Authorization:'Bearer '+credential}});
}
function signInPassword(id,password){
 return establishSession('/session/password',loginOptions({id,password}));
}
function loginOptions(body){
 return {method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},body:JSON.stringify(body)};
}
function canReadAudit(){
 if(!session?.tenantChoices)return can('AUDIT_READ');
 return !!session.tenantChoices.find(row=>row.id===tenantPage?.id&&row.revision===tenantPage.revision)?.auditAvailable;
}
function tenantAdministrator(){
 return !!session?.tenantChoices?.find(row=>row.id===tenantPage?.id&&row.revision===tenantPage.revision)?.tenantAdministrator;
}
function canOpenSqlWorkspace(){
 if(session?.tenantChoices)return tenantAdministrator()||!!session.tenantChoices.find(row=>row.id===tenantPage?.id&&row.revision===tenantPage.revision)?.queryAvailable;
 return Boolean(session?.sqlWorkspaceAvailable&&can('ACCOUNT_ADMIN')||session?.connectionQueryAvailable&&can('WORKSPACE_READ'));
}
function workspaceWritesAvailable(){
 if(!session?.tenantChoices)return Boolean(session?.workspaceWritesAvailable);
 return !!session.tenantChoices.find(row=>row.id===tenantPage?.id&&row.revision===tenantPage.revision)?.workspaceWritesAvailable;
}
function canOpenWorkspace(){return canOpenSqlWorkspace()||workspaceWritesAvailable();}
$('query-workspace-nav').onclick=()=>{
 if(canOpenWorkspace())view('query-workspace');
 else if(session?.tenantChoices)notify(t('tenantWorkspaceGrant'));
};
$('login-method-toggle').onclick=()=>{passwordLogin=!passwordLogin;$('login-error').textContent='';renderAccessSetup();};
$('login-password-form').onsubmit=event=>{
 event.preventDefault();
 const password=$('login-password').value;
 $('login-password').value='';
 signInPassword($('login-account').value,password).catch(()=>{});
};
$('login-claim-form').onsubmit=async event=>{
 event.preventDefault();
 const form=event.currentTarget,button=form.querySelector('button');
 if(button.disabled)return;
 const body={id:$('login-claim-id').value,password:$('login-claim-password').value,code:$('login-claim-code').value};
 $('login-claim-code').value='';$('login-claim-password').value='';
 button.disabled=true;$('login-error').textContent='';
 try{
  await queueAuth(()=>api('/setup',loginOptions(body)));
  accessSetup={managed:true,required:false};passwordLogin=true;
  $('login-account').value=body.id;renderAccessSetup();
  $('login-error').textContent=t('loginClaimed');$('login-password').focus();
 }catch(error){
  $('login-error').textContent=error.message;
  if(error.code==='RATIS_SETUP_ALREADY_CLAIMED')loadAccessSetup();
 }finally{button.disabled=false;}
};
$('login-form').addEventListener('submit',e=>{
 e.preventDefault();const credential=$('token').value;$('token').value='';signIn(credential).catch(()=>{});
});
$('login-dialog').addEventListener('cancel',e=>e.preventDefault());$('logout').onclick=()=>{if(selectedTenant())history.replaceState(null,'',tenantPath(''));forgetSession();showLogin();sessionChannel?.postMessage({type:'signed-out'});queueAuth(revokeBrowserSession).catch(error=>notify(error.message));};$('language').onclick=()=>{lang=lang==='zh'?'en':'zh';localStorage.setItem('rivomesh-language',lang);translate();renderAccessSetup();};
function viewTitle(name){return t(name==='access-welcome'?'accessWelcomeTitle':viewTitleKeys[name]||name);}
// Lazy modules may select the first authorized view after the initial render.
function syncSessionVisibility(){
 document.body.classList.toggle('session-pending',!session||(session.platformOnly===true&&activeView==='tasks'));
}
function view(name){
 cancelModuleRequest();
 const changed=name!==activeView;
 if(changed){
  clusterTaskOpenTicket++;$('cluster-task-lookup-result').textContent='';
  if(activeView==='accounts')window.RivomeshAccounts?.close();
  if(activeView==='system-settings')window.RivomeshSystemSettings?.close();
  if(activeView==='audit')window.RivomeshAudit?.close();
 }
 activeView=name;
 syncSessionVisibility();
 if(name==='adapters'){renderAdapters();void loadAdapterCatalog();}
 updateSubscription();
 for(const item of ['tasks','adapters','nodes','connections','managed-files','query-workspace','accounts','audit','operations','system-settings','tenant-settings']){
  const current=name===item, navigation=$(item+'-nav');
  $(item+'-view').classList.toggle('hidden',!current);
  const active=current||name==='tenant'&&item==='tasks';
  navigation.classList.toggle('active',active);
  if(active)navigation.setAttribute('aria-current','page');
  else navigation.removeAttribute('aria-current');
 }
 $('tenant-view').classList.toggle('hidden',name!=='tenant');
 $('access-welcome-view').classList.toggle('hidden',name!=='access-welcome');
 $('page-title').textContent=viewTitle(name);
 mountClusterTaskCatalog();
 window.RivomeshVoters?.setVisible(name==='nodes');
 window.RivomeshConnections?.setVisible(name==='connections');
 window.RivomeshManagedFiles?.setVisible(name==='managed-files');
 window.RivomeshSqlWorkspace?.setVisible(name==='query-workspace'&&canOpenWorkspace());
 if(name!=='query-workspace')window.RivomeshWorkspaceWrites?.close();
 if(name==='system-settings')window.RivomeshSystemSettings?.open();
 if(changed&&name==='query-workspace')$('main-content').focus();
 else if(changed&&Object.hasOwn(viewTitleKeys,name))$('page-title').focus();
}

Object.assign(messages.zh,{runtime:'运行核心',targetId:'目标标识',addTarget:'+ 添加目标实例',removeTarget:'移除此目标',journal:'持久日志',journalMode:'同步日志存储',journalLocal:'本地持久卷（默认）',journalExternal:'外部数据库（可选）',journalHelp:'任务日志保存快照和增量事件。Ratis 控制集群使用独立存储。本地模式从原持久卷续传。需要在原卷丢失后续传时，可为已配置数据组的事务型任务导入内置日志复制配置，也可选择外部数据库。',journalQuota:'逻辑负载配额（MiB）',subscriptions:'目标投递状态',acknowledged:'已确认事务序号',resume_target:'恢复此目标',TARGET_RESUME_REQUESTED:'已允许该目标重试原事务。',PARTIAL_FAILURE:'部分目标暂停',ERROR:'源端已阻断',DISCOVERY:'发现对象',PAUSE_PENDING_TARGET_FENCE:'共享暂停已保存，部分目标的隔离尚未确认。',LOCAL_JOURNAL_MIGRATION_REQUIRED:'本机日志只能使用控制台托管目录。导入旧 CLI 日志需要迁移计划；新建任务请删除 journal.path，外部日志不受此限制。',databaseListInvalid:'请使用逗号分隔不同的 database；每项不能为空。',sourceDatabase:'源数据库（多个用逗号分隔）',currentLimit:'各目标独立投递和恢复。使用已有目标表前，请检查结构和空表要求。业务唯一索引按目标策略处理，接管前请校验并恢复所需约束。',step1:'02 · 目标与日志'});
Object.assign(messages.en,{runtime:'Runtime',targetId:'Target ID',addTarget:'+ Add target instance',removeTarget:'Remove target',journal:'Durable journal',journalMode:'Synchronization journal storage',journalLocal:'Local persistent volume (default)',journalExternal:'External database (optional)',journalHelp:'The task journal stores snapshots and change events. The Ratis control cluster uses separate storage. Local journals resume from the original volume. To recover after volume loss, import a built-in journal replication profile for a transactional task on a configured data group, or choose an external database.',journalQuota:'Logical payload quota (MiB)',subscriptions:'Target deliveries',acknowledged:'Acknowledged transaction sequence',resume_target:'Resume this target',TARGET_RESUME_REQUESTED:'This target may retry its original transaction.',PARTIAL_FAILURE:'Target paused',ERROR:'Source blocked',DISCOVERY:'Discovering objects',PAUSE_PENDING_TARGET_FENCE:'Shared pause saved; some target fences remain unconfirmed.',LOCAL_JOURNAL_MIGRATION_REQUIRED:'Local journals must use the console-managed directory. Existing CLI journals need a migration plan; omit journal.path for new tasks. External journals are unaffected.',databaseListInvalid:'Use comma-separated, distinct, nonempty database names.',sourceDatabase:'Source databases (comma-separated)',currentLimit:'Targets deliver and recover independently. Check structure and empty-table requirements before using existing tables. Review business indexes and restore required constraints before takeover.',step1:'02 · Targets & journal'});
let extraTargetCounter=1;
Object.assign(messages.zh,{
 sourceEngine:'源产品',sourceJdbc:'源 JDBC URL',sourceCatalogDatabase:'数据库',pgSchemas:'源 Schema（逗号分隔）',


 uniqueIndexPolicy:'业务唯一索引策略',uniquePolicy_DOWNGRADE_BUSINESS:'转成普通索引（默认）',uniquePolicy_PRESERVE:'按目标能力保留唯一约束',
 targetReceiptSchema:'回执 schema',targetReceiptDatabase:'回执数据库',journalNamespaceLabel:'日志命名空间',






 sourceJdbcInvalid:'请填写该源数据库的 JDBC URL。'
});
Object.assign(messages.en,{
 sourceEngine:'Source product',sourceJdbc:'Source JDBC URL',sourceCatalogDatabase:'Database',pgSchemas:'Source schemas (comma-separated)',


 uniqueIndexPolicy:'Business unique index policy',uniquePolicy_DOWNGRADE_BUSINESS:'Convert to ordinary indexes (default)',uniquePolicy_PRESERVE:'Preserve supported unique constraints',
 targetReceiptSchema:'Receipt schema',targetReceiptDatabase:'Receipt database',journalNamespaceLabel:'Journal namespace',






 sourceJdbcInvalid:'Enter a JDBC URL for this source engine.'
});
function wizardSource(){return $('create-form').elements.sourceType.value;}
const captureWizardControls=Object.fromEntries(Object.entries(window.RivomeshCaptureWizards||{}).map(
 ([id,factory])=>[id,factory({$,t,text,can,explain,wizardSource,clearWizardErrors,wizardMode,sourceMode,targetMode,jdbcTargetProfile})]));
function updateCapturePolicies(){
 for(const controls of Object.values(captureWizardControls))controls.updatePolicy?.();
}
const messageSourceCatalog=Object.fromEntries(Object.entries(brokerWizards).filter(([,profile])=>profile.source)
 .map(([product,{source}])=>[product,[source.namespace,source.requirements]]));
function brokerOptions(role,order='order'){
 return Object.entries(brokerWizards).filter(([,profile])=>profile[role])
  .sort(([,left],[,right])=>left[role][order]-right[role][order]);
}
function installBrokerOptions(select,role){
 const marker=select.querySelector('[data-broker-options]');
 if(!marker)return;
 marker.replaceWith(...brokerOptions(role).map(([product,profile])=>{
  const option=text('option',profile[role].label);option.value=product;
  return option;
 }));
}
for(const [product,profile] of Object.entries(legacyMessageProfiles)){
 if(profile.source)messageSourceCatalog[product]=[profile.source.namespace,profile.source.requirements];
}
function messageSource(type=wizardSource()){return Boolean(providedMessageSource(type))||Object.hasOwn(messageSourceCatalog,type);}
function legacyMessageOptions(select,role){
 for(const [product,profile] of Object.entries({...legacyMessageProfiles,...fixedDataProfiles})){
  if(!profile[role]||[...select.options].some(option=>option.value===product))continue;
  const option=text('option',profile.name);
  option.value=product;select.add(option);
 }
}

function sourceDatabases(){
 const f=$('create-form').elements,type=wizardSource();
 if(messageSource(type))return [providedMessageSource(type)?.namespace||messageSourceCatalog[type][0]];
 if(fixedData(type)?.source)return [fixedData(type).source.namespace];
 if(namedTableSource(type))return [...new Set(namedTableValues(f,namedTableSource(type)).map(table=>table.split('.')[0]))];
 return (catalogSnapshotProduct(type)?f.catalogSourceDatabases:sourceObjectScope(type)?.level==='SCHEMA'?f.pgSchemas:f.sourceDatabase).value.split(',').map(name=>name.trim()).filter(Boolean);
}
function clearDraft(){delete $('primary-table-routes').savedDataset;window.RivomeshConnections?.endWizard();for(const controls of Object.values(captureWizardControls))controls.clear();$('create-form').reset();$('extra-targets').replaceChildren();$('first-extra-mappings').replaceChildren();$('primary-messaging').replaceChildren();$('primary-table-routes').replaceChildren();$('primary-table-routes').open=false;}
function nativeProductOptions(select,role){
 const choices=capabilities.filter(row=>row.role===role&&(row.snapshotPeer||role==='SOURCE'&&jdbcSnapshotWizard(row.id)||row.catalogSnapshot&&(role!=='SINK'||catalogSnapshotTarget(row.id))
  ||row.analyticalConnector?.available||row.statefulTarget?.available||row.messageSource?.available||row.databaseSource?.available));
 for(const option of [...select.options]){
  if(option.dataset.nativeSnapshot&&!choices.some(row=>row.id===option.value))option.remove();
 }
 for(const row of choices){
  if([...select.options].some(option=>option.value===row.id))continue;
  const option=text('option',nativeSnapshot(row.id)?.name||row.catalogSnapshot?.name||row.analyticalConnector?.name||row.statefulTarget?.name||row.messageSource?.name||row.databaseSource?.name||row.name||row.id);
  option.value=row.id;option.dataset.nativeSnapshot='true';select.append(option);
 }
}
function renderProvidedMessageSourceOptions(product,profile){
 const fields=$('provided-message-source-fields');
 const selected=profile?product:'';
 if(fields.dataset.product!==selected){
  fields.dataset.product=selected;
  const labels=(profile?.options||[]).map(option=>{
   const label=text('label'),input=text('input');
   input.dataset.sourceOption=option.key;
   input.defaultValue=option.defaultValue??'';
   input.required=option.required;
   input.maxLength=2048;
   label.append(text('span'),input);
   return label;
  });
  fields.replaceChildren(...labels);
 }
 for(const [index,option] of (profile?.options||[]).entries())
  fields.children[index].firstChild.textContent=lang==='zh'?option.labelZh:option.label;
}
function captureRouteOptions(type){
 const row=$('capture-route-row'),select=$('create-form').elements.captureRouteId;
 const provider=capabilities.find(x=>x.role==='SOURCE'&&x.id===type);
 const routes=(provider?.replicationProfiles||[]).filter(x=>provider.selectableCaptureRoutes?.includes(x.routeId));
 const prior=select.dataset.source===type&&!select.disabled?select.value:provider?.preferredCaptureRoute;
 select.dataset.source=type;
 select.disabled=routes.length<2;
 row.classList.toggle('hidden',select.disabled);
 select.replaceChildren();
 if(select.disabled)return;
 const zh=lang==='zh';
 $('capture-route-label').textContent=zh?'增量采集方式':'Change capture';
 select.add(new Option(zh?'自动识别（兼容已有配置）':'Detect from existing configuration',''));
 for(const route of routes){
  const recommended=route.routeId===provider.preferredCaptureRoute;
  const prefix=recommended?(zh?'推荐 · ':'Recommended · '):'';
  select.add(new Option(prefix+replicationRouteLabel(route)+' · '+replicationLabel(routeVerification(route,provider.replicationReview)),route.routeId));
 }
 select.value=routes.some(x=>x.routeId===prior)?prior:'';
 select.onchange=()=>{
  const current=routes.find(x=>x.routeId===select.value);
  const hint=$('capture-route-hint');
  hint.replaceChildren();
  if(current){
   hint.append(text('span',zh?'仅在目标启用增量时生效。条件不满足时停止采集。':'For incremental targets only. Stops if requirements are unmet.'));
   const details=replicationDetails([current],provider.replicationReview);
   details.open=true;
   hint.append(details);
  }else hint.textContent=zh?'使用源端已有配置识别采集方式。':'Use the existing source configuration.';
 };
 select.onchange();
}
function sourceMode(){
 const f=$('create-form').elements;
 const select=f.sourceType;
 legacyMessageOptions(select,'source');
 nativeProductOptions(select,'SOURCE');
 const providers=window.RivomeshConnections?.providedFileProducts()||[];
 for(const option of [...select.options])if(option.dataset.fileProvider&&!providers.some(row=>row.id===option.value))option.remove();
 for(const row of providers){
  if([...select.options].some(option=>option.value===row.id))continue;
  const option=text('option',(row.fileConnector||row.dataConnector).name);
  option.value=row.id;option.dataset.fileProvider='true';select.append(option);
 }
 for(const option of select.options){
  option.disabled=option.value!==defaultTaskSource&&!capabilities.some(entry=>entry.role==='SOURCE'&&entry.id===option.value&&['AVAILABLE','VERIFIED','EXPERIMENTAL','PARTIALLY_VERIFIED'].includes(entry.status));
  if(providedFile(option.value)?.sourcePeers?.length===0)option.disabled=true;
 }
 if(!f.sourceType.value||f.sourceType.selectedOptions[0]?.disabled)f.sourceType.value=defaultTaskSource||'';
 window.RivomeshConnections?.decorateProduct(f.sourceType,{protocolProfiles:true});
 const type=wizardSource(),streamSource=legacyMessage(type)?.source,messageProfile=providedMessageSource(type);
 const capture=jdbcCaptureWizard(type);
 renderProvidedMessageSourceOptions(type,messageProfile);
 if(streamSource){
  f.streamSourceUrl.placeholder=streamSource.endpointExample;
  f.streamSourceExtra.placeholder=streamSource.fallbackExample||'';
  f.streamSourceStream.maxLength=streamSource.streamLength||63;
  f.streamSourceStream.pattern=streamSource.streamPattern||String.raw`[A-Za-z][A-Za-z0-9_\-]{0,62}`;
  f.streamSourceDurable.pattern=streamSource.consumerPattern||String.raw`[A-Za-z][A-Za-z0-9_\-]{0,62}`;
  const label=f.streamSourceDurable.previousElementSibling;
  label.dataset.i18n=streamSource.consumerLabel;
  label.textContent=t(streamSource.consumerLabel);
 }
 if(captureWizardControls[type]?.freeFormClusterId)f.clusterId.removeAttribute('pattern');
 else f.clusterId.pattern='[A-Za-z0-9][A-Za-z0-9._-]{0,127}';
 document.querySelectorAll('[data-wizard-source]').forEach(section=>{
  const active=section.dataset.wizardSource==='FIXED_DATA'&&fixedData(type)?.source||section.dataset.wizardSource===type||section.dataset.wizardSource==='PROVIDED_MESSAGE_SOURCE'&&messageProfile||section.dataset.wizardSource==='LEGACY_STREAM'&&legacyMessage(type)?.source||section.dataset.wizardSource==='CATALOG_SNAPSHOT'&&catalogSnapshotProduct(type)||section.dataset.wizardSource==='JDBC_SCHEMA'&&usesJdbcSourceFields(type);
  section.classList.toggle('hidden',!active);
  section.querySelectorAll('input,textarea,select').forEach(input=>input.disabled=!active);
 });
 f.streamSourceExtra.disabled=!streamSource?.fallbackExample;
 f.streamSourceExtra.closest('label').hidden=f.streamSourceExtra.disabled;
 for(const section of document.querySelectorAll('[data-jdbc-capture-feature]')){
  const visible=Boolean(capture?.[section.dataset.jdbcCaptureFeature]);
  section.hidden=!visible;
  section.querySelectorAll('input').forEach(input=>input.disabled=!visible);
 }
 f.fixedDataSourceUrl.placeholder=fixedData(type)?.endpointExample||'';
 f.catalogSourceUrl.placeholder=providedDatabaseSource(type)?.hints?.endpointExample||catalogSnapshot(type)?.hints?.endpointExample||defaultUrl(type);
 const addressCaption=f.catalogSourceUrl.closest('label').querySelector('span');
 addressCaption.dataset.i18n=nativeLabel(type,'sourceEndpoint')||(providedFile(type)?'mountedFileEndpoint':'sourceJdbc');
 addressCaption.textContent=t(addressCaption.dataset.i18n);
 for(const controls of Object.values(captureWizardControls))controls.fields();
 for(const field of [f.pgPublication,f.pgSlotPrefix]){
  field.disabled=!capture?.publication;
  field.closest('label').hidden=field.disabled;
 }
 const databaseLabel=$('wizard-pg-database-label');
 databaseLabel.dataset.i18n=jdbcSnapshotWizard(type)?.databaseLabel||legacyJdbcProfiles[type]?.capture?.databaseLabel||captureWizardControls[type]?.databaseLabel||'sourceCatalogDatabase';
 databaseLabel.textContent=t(databaseLabel.dataset.i18n);
 f.pgUrl.placeholder=capture?.sourceEndpointExample||defaultUrl(type);
 updateBrokerSourceFields(f);
 captureRouteOptions(type);
 const requirements=$('source-requirements');
 $('wizard-message-review').hidden=!messageSource(type);
 requirements.dataset.i18n=legacyJdbcProfiles[type]?.changeRequirements||namedTableSource(type)?.requirements||jdbcSnapshotWizard(type)?.requirements||nativeLabel(type,'sourceRequirements')||fixedData(type)?.source?.requirements||(messageProfile?'providedMessageSourceRequirements':null)||(providedFile(type)?'mountedFileSourceHelp':catalogSnapshotProduct(type)?(legacyCatalogProfile(type)?.sourceRequirements||'catalogSnapshotRequirements'):messageSourceCatalog[type]?.[1])||legacyJdbcProfiles[type]?.capture?.requirements||captureWizardControls[type]?.requirements?.()||'sourceRequirements';
 requirements.textContent=t(requirements.dataset.i18n);
}
function wizardMode(){
 sourceMode();
 targetMode();
 document.querySelectorAll('#extra-targets .target-settings').forEach(card=>targetMode(card));
 journalMode();
 window.RivomeshConnections?.syncWizard();
}
function providedJournal(product){
 return capabilities.find(row=>row.id===product&&row.role==='JOURNAL'&&['AVAILABLE','VERIFIED'].includes(row.journalConnection));
}
function journalMode(){
 const f=$('create-form').elements;
 const targets=[f.targetType,...document.querySelectorAll('#extra-targets [data-field=product]')];
 const journalRestrictions=targets.map(select=>providedMessage(select.value)||providedJdbc(select.value)||providedAnalytical(select.value))
  .filter(Boolean).map(target=>target.taskPairing?.externalJournalProducts||target.externalJournalProducts||[]);
 for(const option of [...f.journalProduct.options])
  if(option.dataset.providedJournal&&!providedJournal(option.value))option.remove();
 for(const row of capabilities){
  if(row.role!=='JOURNAL'||!providedJournal(row.id)||[...f.journalProduct.options].some(option=>option.value===row.id))continue;
  const option=text('option',row.name||row.id);
  option.value=row.id;option.dataset.providedJournal='true';
  f.journalProduct.append(option);
 }
 for(const option of f.journalProduct.options){
  const rows=capabilities.filter(row=>row.id===option.value);
  option.disabled=journalRestrictions.some(products=>!products.includes(option.value))
   ||rows.some(row=>row.providerProblem)&&!rows.some(row=>['AVAILABLE','VERIFIED'].includes(row.journalConnection));
 }
 const localRequired=journalRestrictions.length>0&&![...f.journalProduct.options].some(option=>!option.disabled);
 f.journalMode.querySelector('option[value=EXTERNAL]').disabled=localRequired;
 $('provided-jdbc-journal-help').hidden=!localRequired;
 if(localRequired)f.journalMode.value='LOCAL';
 const external=f.journalMode.value==='EXTERNAL';
 if(external&&(!f.journalProduct.value||f.journalProduct.selectedOptions[0]?.disabled))
  f.journalProduct.value=[...f.journalProduct.options].find(option=>!option.disabled)?.value||'';
 f.journalProduct.setCustomValidity(external&&!f.journalProduct.value?t('JOURNAL_STORE_PROVIDER_NOT_INSTALLED'):'');
 $('external-journal').classList.toggle('hidden',!external);
 for(const input of [f.journalProduct,f.journalUrl,f.journalNamespace])input.disabled=!external;
 window.RivomeshConnections?.syncWizard();
 updateAutomaticFailover();
}
$('create-form').elements.journalProduct.onchange=()=>{
 $('create-form').elements.journalNamespace.value='sync_log';
 window.RivomeshConnections?.syncWizard();
};
function jdbcBaselineProgress(product){
 return jdbcTargetProfile(product)?.incrementalBaselineProgress
  ??legacyJdbcProfiles[product]?.target?.incrementalBaselineProgress??false;
}
function automaticFailoverAvailable(){
 const form=$('create-form').elements,source=wizardSource();
 const eligible=(product,mode)=>{
  const target=jdbcTargetProfile(product);
  return mode==='SNAPSHOT_AND_INCREMENTAL'&&target?.recovery?.includes('AUTOMATIC_FAILOVER')
   &&target.wizard?.automaticFailoverSources?.includes(source);
 };
 return Boolean(session?.ratisTaskCommands)&&form.journalMode.value==='LOCAL'
  &&eligible(form.targetType.value,form.syncMode.value)
  &&Array.from(document.querySelectorAll('#extra-targets .target-settings')).every(card=>
   eligible(card.querySelector('[data-field=product]').value,card.querySelector('[data-field=syncMode]').value));
}
function updateAutomaticFailover(){
 updateCapturePolicies();
 const available=automaticFailoverAvailable(),field=$('create-form').elements.automaticFailover;
 $('automatic-failover-options').classList.toggle('hidden',!available);
 field.disabled=!available;
 if(!available)field.checked=false;
}
function makeInput(label,field,value,type='text'){const box=text('label'),span=text('span',t(label));span.dataset.i18n=label;const input=document.createElement('input');input.dataset.field=field;input.value=value||'';input.type=type;input.required=type!=='password';if(type==='password')input.autocomplete='new-password';box.append(span,input);return box;}
const routeFields={sourceDatabase:'tableRoutingSource',sourceTable:'tableRoutingTable',
 targetNamespace:'tableRoutingNamespace',targetTable:'tableRoutingDestination'};
Object.assign(messages.zh,{
 datasetBacklog:'待投递事务',datasetLimited:'仅列出部分积压',datasetBlocked:'阻断位置',datasetSample:'合成样本分布（不代表实际数据）',datasetMiss:'未命中',datasetRouting:'高级分片与合并',datasetEnable:'启用数据集路由',datasetName:'数据集名称（默认目标表名）',
 datasetInputs:'来源表（每行一个 库.表，留空沿用上一步选表）',datasetMerge:'合并方式',datasetConflict:'主键冲突',
 datasetAlignment:'字段对齐',datasetRank:'比较字段',datasetIndex:'保留主键行像，用于补全旧值',
 datasetRule:'分片规则',datasetFields:'分片字段（复合键用逗号分隔）',datasetBuckets:'桶数',datasetOptions:'规则参数 JSON',
 datasetBindings:'自定义布局 JSON（可选）',datasetRename:'按来源顺序填写改名映射 JSON',
 datasetHint:'单目标默认写入首个映射，分桶表名后缀为 _0、_1 等。多目标和自定义规则需填写完整布局。来源顺序决定优先级。',
 datasetInvalid:'请检查来源表、目标映射、桶数和 JSON 格式。高级路由不能与普通表规则同时启用。',
 datasetUnsupported:'当前产品不支持该路由。请切回兼容产品或关闭高级分片与合并。',
 datasetLabels:['仅分片','保留全部行（仅全量）','合并当前行','追加变更记录','来源和主键','全局键，冲突拒绝','来源优先级','版本最大','事件时间最新','严格同型','缺列补空','显式改名','不分片','哈希取模','整数取模','范围','列表','时间窗口','顺序组合','按优先级命中']
});
Object.assign(messages.en,{
 datasetBacklog:'Pending transactions',datasetLimited:'Partial backlog',datasetBlocked:'Blocked at',datasetSample:'Synthetic sample distribution (not production data)',datasetMiss:'Unmatched',datasetRouting:'Advanced sharding and merge',datasetEnable:'Enable dataset routing',datasetName:'Dataset and default output name',
 datasetInputs:'Input tables (database.table per line, blank uses selected tables)',datasetMerge:'Merge',datasetConflict:'Key conflicts',
 datasetAlignment:'Columns',datasetRank:'Ranking field',datasetIndex:'Keep keyed row images for incomplete before values',
 datasetRule:'Sharding rule',datasetFields:'Fields (comma-separated for composite keys)',datasetBuckets:'Buckets',datasetOptions:'Rule parameters in JSON',
 datasetBindings:'Custom layout in JSON (optional)',datasetRename:'Column name maps in source order (JSON)',
 datasetHint:'A single destination uses its first mapping with bucket suffixes _0, _1, etc. Specify a full layout for multiple targets or custom rules. Input order determines priority.',
 datasetInvalid:'Check the input tables, mappings, bucket count and JSON. Remove ordinary table rules before enabling dataset routing.',
 datasetUnsupported:'Unsupported destination. Switch back or disable dataset routing.',
 datasetLabels:['No merge','Keep all rows (snapshot only)','Current rows','Change history','Source and key','Reject global duplicates','Source priority','Highest version','Latest event time','Strict','Fill missing with null','Rename columns','No sharding','Hash','Integer modulo','Range','List','Time window','Pipeline','First match']
});
function datasetEditor(){
 return window.RivomeshDatasetEditor.editor({text,t,zh:()=>lang==='zh',config:configFromForm,databases:sourceDatabases});
}
function datasetFromForm(source,selected,targets){
 return $('primary-table-routes').querySelector('[data-route-editor]')?.read(source,selected,targets)||{};
}
function refreshDatasetPreview(event){
 if(step!==1||event.target.closest('[data-route-editor]'))return;
 const panel=$('primary-table-routes').querySelector('[data-route-editor]');
 if(panel?.querySelector('[data-dataset-field=enabled]').checked)panel.refresh();
}
function configureTableRoutes(root,product){
 const target=jdbcTargetProfile(product);
 const sharding=Boolean(target?.recovery?.includes('HASH_PARTITIONS')&&target.wizard?.hashShardSources?.includes(wizardSource()));
 const supported=!messageSource()&&(sharding||Boolean(analyticalWizard(product))
  ||historicalTask(product)?.routes||legacyJdbcProfiles[product]?.legacyTarget||jdbcLegacyTarget(product)?.supportsRouting||legacyRelationalPeer(product,'SINK')||[...jdbcProductsWith('legacyTarget'),...legacyCatalogProducts,...jdbcProductsWith('databaseMapping'),...analyticalProducts('databaseMapping')].includes(product));
 const primary=root.id==='primary-table-routes',advanced=primary&&!messageSource()&&!analyticalWizard(product)&&(supported||Boolean(providedFile(product)?.mergedSnapshot));
 const saved=primary?(root.querySelector('[data-route-editor]')||root.savedDataset):null;
 root.classList.toggle('hidden',!supported&&!advanced&&!saved?.querySelector('input')?.checked);
 if((supported||advanced||saved)&&!root.children.length){
  const summary=text('summary',t('tableRouting'));summary.dataset.i18n='tableRouting';
  const mode=makeInput('explicitTablesOnly','explicitTablesOnly','','checkbox');
  mode.querySelector('input').required=false;
  const list=text('div');list.dataset.tableRouteList='';
  const add=text('button',t('addTableRoute'),'quiet');add.type='button';add.dataset.i18n='addTableRoute';
  add.onclick=()=>{
   const row=text('div','','form-grid table-route-row');
   row.dataset.tableRoute='';
   for(const [key,label] of Object.entries(routeFields))row.append(makeInput(label,key,key==='sourceDatabase'?sourceDatabases()[0]:''));
   const shardSettings=text('details','','hash-shard-settings');
   shardSettings.dataset.hashShard='';
   const summary=text('summary',t('hashShardOptions'));
   summary.dataset.i18n='hashShardOptions';
   const shardFields=text('div','','form-grid');
   for(const [key,label,type] of [['shardKey','hashShardKey','text'],['shardCount','hashShardCount','number'],['shardSchemas','hashShardSchemas','text'],['shardBucket','hashShardBucket','number']]){
    const field=makeInput(label,key,'',type),input=field.querySelector('input');
    input.required=false;
    if(type==='number'){input.min=key==='shardBucket'?'0':'2';input.max=key==='shardBucket'?'31':'32';input.step='1';}
    shardFields.append(field);
   }
   shardSettings.append(summary,shardFields);
   const remove=text('button',t('removeTableRoute'),'quiet');remove.type='button';remove.dataset.i18n='removeTableRoute';
   remove.onclick=()=>row.remove();
   row.append(remove,shardSettings);list.append(row);
   configureTableRoutes(root,root.dataset.product);
   row.querySelector('[data-field=sourceTable]').focus();
  };
  root.append(summary,mode,list,add);
  if(primary)root.append(saved||datasetEditor());
  delete root.savedDataset;
 }
 root.dataset.product=product;
 for(const input of root.querySelectorAll('input,button'))input.disabled=!supported;
 for(const input of root.querySelectorAll('[data-field=targetNamespace]')){
  input.disabled=!supported||singleConnectedDatabase(product);
  input.parentElement.classList.toggle('hidden',singleConnectedDatabase(product));
 }
 for(const field of root.querySelectorAll('[data-hash-shard]')){
  field.classList.toggle('hidden',!sharding);
  for(const input of field.querySelectorAll('input'))input.disabled=!sharding;
 }
 const panel=root.querySelector('[data-route-editor]');
 if(panel){
  panel.dataset.supported=String(advanced);
  panel.refresh();
  for(const child of root.children)if(child!==panel&&child.tagName!=='SUMMARY')child.hidden=!supported;
 }
 for(const row of root.querySelectorAll('[data-table-route]'))window.RivomeshConnections?.syncWizardRouteChooser(row);
}
function tableRoutesFromForm(root,mappings){
 if(root.classList.contains('hidden'))return {};
 const tableRoutes=[...root.querySelectorAll('[data-table-route]')].map(row=>{
  const rule=Object.fromEntries(Object.keys(routeFields).map(key=>[key,row.querySelector('[data-field='+key+']').value.trim()]));
  if(singleConnectedDatabase(root.dataset.product))rule.targetNamespace=mappings[rule.sourceDatabase];
  const key=row.querySelector('[data-field=shardKey]'),count=row.querySelector('[data-field=shardCount]');
  if(!key.disabled&&key.value.trim()){
   rule.shardKey=key.value.trim();rule.shardCount=Number(count.value);
   const schemas=row.querySelector('[data-field=shardSchemas]').value.trim();
   if(schemas)rule.shardSchemas=schemas.split(',').map(schema=>schema.trim());
   const bucket=row.querySelector('[data-field=shardBucket]').value;
   if(bucket!=='')rule.shardBucket=Number(bucket);
  }
  return rule;
 });
 if(!tableRoutes.length)return {};
 return {tableRoutes,explicitTablesOnly:root.querySelector('[data-field=explicitTablesOnly]').checked};
}
function tableRoutesValid(){
 const enabled=$('primary-table-routes').querySelector('[data-dataset-field=enabled]');
 if(enabled?.checked){
  enabled.setCustomValidity('');
  try{configFromForm();}catch(error){
   $('primary-table-routes').open=true;
   enabled.closest('details').open=true;
   enabled.setCustomValidity(error.message);
   enabled.reportValidity();return false;
  }
 }
 for(const root of $('step-1').querySelectorAll('.table-routes:not(.hidden)')){
  const mode=root.querySelector('[data-field=explicitTablesOnly]');
  mode.setCustomValidity(mode.checked&&!root.querySelector('[data-table-route]')?t('TABLE_ROUTES_REQUIRED'):'');
  for(const row of root.querySelectorAll('[data-table-route]')){
   const source=row.querySelector('[data-field=sourceDatabase]');
   source.setCustomValidity(sourceDatabases().includes(source.value.trim())?'':t('TABLE_ROUTE_SOURCE_INVALID'));
   const key=row.querySelector('[data-field=shardKey]'),count=row.querySelector('[data-field=shardCount]');
   key.setCustomValidity(!key.disabled&&Boolean(key.value.trim())!==Boolean(count.value)?t('hashShardInvalid'):'');
   const schemas=row.querySelector('[data-field=shardSchemas]'),names=schemas.value.trim()?schemas.value.split(',').map(name=>name.trim()):[];
   schemas.setCustomValidity(!schemas.disabled&&names.length&&(names.length!==Number(count.value)||names.some(name=>!name))
     ?t('hashShardSchemasInvalid'):'');
   const bucket=row.querySelector('[data-field=shardBucket]');
   bucket.setCustomValidity(!bucket.disabled&&bucket.value!==''&&(!key.value.trim()||Number(bucket.value)>=Number(count.value)||names.length)
     ?t('hashShardBucketInvalid'):'');
  }
  for(const field of root.querySelectorAll('input'))if(!field.checkValidity()){
   root.open=true;
   const settings=field.closest('details[data-hash-shard]');
   if(settings)settings.open=true;
   field.reportValidity();return false;
  }
 }
 return true;
}
const databaseMappingProducts=new Set([...legacyCatalogProducts,...jdbcProductsWith('databaseMapping'),...analyticalProducts('databaseMapping')]);
const usesDatabaseMapping=product=>jdbcTargetProfile(product)?.targetNamespace
 ?jdbcTargetProfile(product).targetNamespace==='CATALOG'
 :databaseMappingProducts.has(product)||Boolean(catalogSnapshot(product)||analyticalWizard(product));
function targetNamespaceCaption(product){
 const nativeMapping=nativeLabel(product,'targetMapping');
 if(nativeMapping)return nativeMapping;
 if(fixedData(product)?.destination)return fixedData(product).destination.mappingLabel;
 if(providedFile(product))return 'mountedFileTargetPrefix';
 if(messagingProduct(product))return 'targetMappingMessage';
 return usesDatabaseMapping(product)||dataSnapshot(product)||providedStatefulTarget(product)?'targetMappingDatabase':'targetMappingSchema';
}
function mappingRows(root,databases,product,values=new Map([...root.querySelectorAll('input')]
 .map(input=>[input.dataset.database,input.value]))){
 root.replaceChildren();
 const key=targetNamespaceCaption(product);
 for(const database of databases){
  const box=text('label','','wizard-target-mapping');
  const caption=text('span',t(key),'sr-only'),source=text('span',database,'wizard-mapping-source');
  caption.dataset.wizardTargetNamespace='';caption.dataset.i18n=key;
  const input=document.createElement('input');
  input.required=true;input.dataset.database=database;input.value=values.get(database)||'';
  box.append(source,caption,input);root.append(box);
 }
}
function mappingFields(){
 const primary=$('create-form').elements.targetSchema;
 const dbs=sourceDatabases(),product=$('create-form').elements.targetType.value;
 const first=$('primary-map-source'),extra=$('first-extra-mappings');
 const values=new Map([...extra.querySelectorAll('input')].map(input=>[input.dataset.database,input.value]));
 if(primary.dataset.database){
  values.set(primary.dataset.database,primary.value);
  primary.value=values.get(dbs[0])||'';
 }
 primary.dataset.database=dbs[0]||'';
 first.textContent=dbs[0]||'';
 mappingRows(extra,dbs.slice(1),product,values);
 for(const card of $('extra-targets').querySelectorAll('.target-settings'))
  mappingRows(card.querySelector('.mapping-fields'),dbs,card.querySelector('[data-field=product]').value);
}
function defaultUrl(product){const legacy=legacyMessage(product)?.destination;if(legacy)return legacy.endpointExample;const broker=brokerWizards[product]?.target;if(broker)return broker.endpointExample;const workspaceEndpoint=jdbcWorkspaceProfile(product)?.targetEndpointExample;if(workspaceEndpoint)return workspaceEndpoint;const analyticalEndpoint=analyticalConnector(product)?.endpointExample;if(analyticalEndpoint)return analyticalEndpoint;const nativeEndpoint=fixedData(product)?.destination?.endpointExample||nativeSnapshotUi(product)?.endpointExample;if(nativeEndpoint)return nativeEndpoint;if(providedStatefulTarget(product))return providedStatefulTarget(product).endpointExample||'';if(providedFile(product))return providedFile(product).endpointExample;if(providedJdbc(product))return providedJdbc(product).endpointExample||'';if(legacyAnalytical(product))return legacyAnalytical(product).endpointExample;if(legacyCatalogProfile(product)?.endpointExample)return legacyCatalogProfile(product).endpointExample;if(legacyJdbcProfiles[product]?.targetEndpoint)return legacyJdbcProfiles[product].targetEndpoint;return Object.values(legacyJdbcProfiles).find(profile=>profile.defaultLegacyTargetEndpoint)?.defaultLegacyTargetEndpoint||'';}
function addTarget(){
 const card=text('section','','target-settings'),header=text('header');
 const remove=text('button',t('removeTarget'),'quiet');
 remove.type='button';remove.dataset.i18n='removeTarget';
 const number=++extraTargetCounter;
 header.append(text('h3',t('targetInstance')+' '+number),remove);
 remove.onclick=()=>{card.remove();journalMode();};
 const id=document.createElement('input');
 id.type='hidden';id.dataset.field='id';id.value='target-'+number;
 const typeLabel=text('label'),caption=text('span',t('targetType')),select=document.createElement('select');
 caption.dataset.i18n='targetType';select.dataset.field='product';
 for(const product of [defaultJdbcWorkspace,...jdbcProductsWith('catalogTargetOption'),...jdbcProductsWith('historicalTask'),...legacyCatalogProducts,
  ...jdbcProductsFor('SINK').map(([id])=>id),...brokerOptions('target','extraOrder').map(([product])=>product),...Object.keys(legacyAnalyticalProfiles).sort((a,b)=>legacyAnalytical(a).extraOrder-legacyAnalytical(b).extraOrder)]){
  const option=text('option',window.RivomeshConnections?.productLabel(product)||product);
  option.value=product;select.append(option);
 }
 typeLabel.append(caption,select);
 const slot=text('div','','wizard-target-slot'),picker=text('div','','wizard-target-picker-grid');
 picker.append(typeLabel,slot);
 const reset=text('p','','subtle');
 reset.dataset.targetChange='';reset.hidden=true;reset.setAttribute('role','status');
 card.append(header,id,picker,reset,makeInput('jdbcUrl','url',defaultUrl(defaultJdbcWorkspace)));
 select.onchange=()=>{
  card.querySelector('[data-field=url]').value=defaultUrl(select.value);
  targetMode(card);journalMode();
 };
 const mappings=text('div','','mapping-fields');
 const mappingGroup=text('section','','wizard-target-mappings'),mappingHeading=text('h3',t('targetMappingsHeading'));
 mappingHeading.dataset.i18n='targetMappingsHeading';
 const mappingColumns=$('primary-mappings-heading').nextElementSibling.cloneNode(true);
 mappingGroup.append(mappingHeading,mappingColumns,mappings);
 mappingRows(mappings,sourceDatabases(),select.value);
 const fields=text('div','','form-grid wizard-target-fields'),
  unique=makeSelect('uniqueIndexPolicy','uniquePolicy',['DOWNGRADE_BUSINESS','PRESERVE']);
 fields.append(makeInput('metadataSchema','metadataSchema','sync_meta'),
  makeSelect('syncMode','syncMode',['SNAPSHOT_AND_INCREMENTAL','SNAPSHOT_ONLY','INCREMENTAL_ONLY']),
  makeSelect('businessStructurePolicy','businessStructurePolicy',['CREATE_IF_MISSING','USE_EXISTING']));
 const indexPolicy=text('details','','wizard-target-index-policy'),summary=text('summary',t('uniqueIndexPolicy'));
 summary.dataset.i18n='uniqueIndexPolicy';
 unique.firstElementChild.classList.add('sr-only');
 indexPolicy.append(summary,unique);
 card.append(mappingGroup,fields,indexPolicy,text('div','','messaging-settings hidden'),text('details','','table-routes hidden'));
 $('extra-targets').append(card);
 targetMode(card);journalMode();
}
Object.assign(messages.zh,{targetSchema:'目标 schema / database / 消息命名空间',jdbcUrl:'连接地址 / JDBC URL',messageStream:'持久 Stream 名称',messageReplicas:'Broker 副本数',messageMaxKiB:'单条消息上限（KiB）',routeByKey:'按业务键路由（需多个分区或队列，跨键事务需重组）',messageHelp:'消息目标使用确认后至少一次投递。消费者必须按事件 ID 去重，按事务边界与计数重组；暂停不能撤回在途消息。',previewScope:'数据库迁移与同步',BROKER_AUTHENTICATION_REJECTED:'Broker 拒绝认证，请检查凭据。'});
Object.assign(messages.en,{targetSchema:'Target schema / database / message namespace',jdbcUrl:'Connection / JDBC URL',messageStream:'Durable stream name',messageReplicas:'Broker replicas',messageMaxKiB:'Maximum message size (KiB)',routeByKey:'Route by row key (multiple partitions or queues required, reassemble cross-key transactions)',messageHelp:'Confirmed at-least-once events. Consumers must deduplicate event IDs and assemble transaction boundaries/counts. Pause cannot retract in-flight messages.',previewScope:'Database migration and synchronization',BROKER_AUTHENTICATION_REJECTED:'Broker authentication was rejected. Check credentials.'});
function makeSelect(label,field,values){const box=text('label'),span=text('span',t(label)),select=document.createElement('select');span.dataset.i18n=label;select.dataset.field=field;values.forEach(value=>{const option=text('option',value);option.value=value;select.append(option);});box.append(span,select);return box;}
function providedMessage(product){const profile=window.RivomeshConnections?.messageConnector(product);return profile?.external&&profile.available?profile:null;}
function providedJdbc(product){const profile=jdbcTargetProfile(product);return profile?.external&&profile.available?profile:null;}
function declaredPairing(profile){return profile?.taskPairing||profile?.taskProfile;}
function targetSourceAllowed(profile,source,mode){
 const task=declaredPairing(profile);
 return !task||task.sourceProducts.includes(source)&&(!mode||task.modes.includes(mode));
}
function providedAnalytical(product){const profile=analyticalConnector(product);return profile?.external&&profile.available?profile:null;}
function providedFile(product){const profile=window.RivomeshConnections?.fileConnector(product);return profile?.available?profile:null;}
function messagingProduct(product){return Boolean(providedMessage(product)||legacyMessage(product)?.destination||brokerWizards[product]?.target);}
const brokerTargetForm=product=>brokerWizards[product]?.target?.form;
const targetField=(root,name)=>root.querySelector('[data-field='+name+']');
const brokerTargetControls=Object.values(brokerWizards).flatMap(profile=>profile.target?.form?.controls||[]);
brokerTargetControls.push({order:12,name:'routeByKey',label:'routeByKey',type:'checkbox',value:'',optional:true});
const messageTargetControls=[
 ...brokerTargetControls,
 {order:13,name:'replicas',label:'messageReplicas',value:'1',type:'number'},
 {order:14,name:'maxKiB',label:'messageMaxKiB',value:'1024',type:'number',min:1},
 {order:15,name:'jdbcAcknowledgement',label:'',type:'checkbox'}
].sort((a,b)=>a.order-b.order);
function messageSettings(root,product){
 const field=name=>targetField(root,name);
 const value=name=>field(name).value;
 const maxMessageBytes=Number(value('maxKiB'))*1024;
 if(providedMessage(product))return {maxMessageBytes};
 const form=brokerTargetForm(product);
 const result={replicas:Number(value('replicas')),maxMessageBytes,autoCreate:!brokerWizards[wizardSource()]?.source?.staticDestination,...form?.fixed};
 if(legacyMessage(product)?.destination?.stream)result.stream=value('stream').trim();
 for(const name of form?.text||[])result[name]=value(name).trim();
 for(const name of form?.raw||[])result[name]=value(name);
 for(const name of form?.number||[])result[name]=Number(value(name));
 for(const name of form?.optionalText||[])if(value(name).trim())result[name]=value(name).trim();
 for(const name of form?.optionalNumber||[])if(value(name))result[name]=Number(value(name));
 for(const [name,fields] of Object.entries(form?.whenChecked||{})){
  if(!field(name).checked)continue;
  result[name]=true;
  for(const related of fields)result[related]=value(related).trim();
 }
 form?.settings?.(field,result);
 return result;
}

function setupMessageTargetControls(root,product,card,messaging){
 const field=name=>targetField(root,name);
 if(!root.children.length){
  root.append(text('p',t('messageHelp'),'callout'));
  for(const control of messageTargetControls){
   const label=control.choices?makeSelect(control.label,control.name,control.choices)
    :makeInput(control.label,control.name,control.value,control.type);
   const input=label.querySelector('[data-field]');
   for(const name of ['min','max','maxLength'])if(control[name]!=null)input[name]=control[name];
   if(control.refresh)input.onchange=()=>targetMode(card);
   root.append(label);
  }
 }
 const form=brokerTargetForm(product);
 if(root.dataset.product&&root.dataset.product!==product){
  for(const [name,value] of Object.entries(form?.reset||{})){
   if(typeof value==='boolean')field(name).checked=value;
   else field(name).value=value;
  }
 }
 root.dataset.product=product;
 for(const [name,rule] of Object.entries(form?.adjust||{})){
  const input=field(name);
  if(rule.requirePrefix&&!input.value.startsWith(rule.requirePrefix)
   ||rule.rejectPrefix&&input.value.startsWith(rule.rejectPrefix)
   ||rule.pattern&&!new RegExp(rule.pattern).test(input.value))input.value=rule.value;
 }
 const replicas=field('replicas'),maximum=field('maxKiB'),acknowledgement=field('jdbcAcknowledgement');
 const acknowledgementLabel=jdbcLegacyTarget(product)?.acknowledgement?.label;
 acknowledgement.previousElementSibling.dataset.i18n=acknowledgementLabel||'';
 acknowledgement.previousElementSibling.textContent=acknowledgementLabel?t(acknowledgementLabel):'';
 replicas.min=1;replicas.max=form?.replicaLimit||5;replicas.readOnly=Boolean(form?.replicaReadOnly);
 if(form?.fixed?.replicas||form?.replicaLimit)replicas.value='1';
 maximum.max=form?.maxKiB||16384;
 if(form?.maxKiB&&Number(maximum.value)>form.maxKiB)maximum.value=form.maxKiB;
 for(const control of brokerTargetControls){
  const input=field(control.name),caption=input.previousElementSibling;
  caption.dataset.i18n=form?.labels?.[control.name]||control.label;
  caption.textContent=t(caption.dataset.i18n);
  const pattern=form?.patterns?.[control.name];
  if(pattern)input.pattern=pattern;
  else input.removeAttribute('pattern');
  const conditional=form?.conditional?.[control.name];
  const visible=Boolean(form?.visible?.includes(control.name)
   ||control.name==='stream'&&legacyMessage(product)?.destination?.stream
   ||conditional&&(conditional.checked?field(conditional.field).checked:field(conditional.field).value.startsWith(conditional.prefix)));
  input.required=input.tagName==='INPUT'&&visible&&!control.optional&&!form?.optionalControls?.includes(control.name);
  input.disabled=!visible;input.parentElement.classList.toggle('hidden',!visible);
 }
 const replicasCaption=replicas.previousElementSibling;
 replicasCaption.dataset.i18n=form?.labels?.replicas||'messageReplicas';
 replicasCaption.textContent=t(replicasCaption.dataset.i18n);
 for(const [input,visible] of [[replicas,messaging&&!providedMessage(product)&&!form?.hideReplicas],[maximum,messaging],[acknowledgement,Boolean(acknowledgementLabel)]]){
  input.disabled=!visible;
  input.parentElement.classList.toggle('hidden',!visible);
 }
 if(form?.validateOnInput)field(form.validateOnInput).oninput=()=>form.validate(field,t);
 form?.validate?.(field,t);
}

function analyticalField(root,name){return root.querySelector('[data-analytical-wizard] [data-field="'+name+'"]');}
function renderAnalyticalFields(root,product,wizard,onChange){
 let fields=root.querySelector('[data-analytical-wizard]');
 if(fields?.dataset.product!==product){fields?.remove();fields=null;}
 if(!wizard||fields)return;
 fields=text('div');
 fields.dataset.analyticalWizard='';fields.dataset.product=product;
 for(const option of wizard.fields){
  const label=analyticalLabel(product,option.label);
  const type=option.type==='CHECKBOX'?'checkbox':['INTEGER','KIBIBYTES'].includes(option.type)?'number':'text';
  const choices=option.choices||[];
  const box=choices.length?makeSelect(label,option.name,choices.map(choice=>choice.value))
   :makeInput(label,option.name,option.initial,type);
  const input=box.querySelector('input,select');
  input.value=option.initial??'';
  input.required=!option.optional&&type!=='checkbox';
  if(option.placeholder!=null)input.placeholder=option.placeholder;
  if(option.minimum!=null)input.min=option.minimum;
  if(option.maximum!=null)input.max=option.maximum;
  if(option.maxLength!=null)input.maxLength=option.maxLength;
  if(option.inputMode)input.inputMode=option.inputMode;
  for(const choice of choices){
   if(!choice.label)continue;
   const item=[...input.options].find(value=>value.value===choice.value);
   item.dataset.i18n=analyticalLabel(product,choice.label);
   item.textContent=t(item.dataset.i18n);
  }
  if(wizard.baseline?.toggleField===option.name||Object.hasOwn(wizard.baseline?.when||{},option.name))
   input.onchange=onChange;
  fields.append(box);
 }
 root.querySelector('p').after(fields);
}
function analyticalBaselineAllows(wizard,root,source){
 return Boolean(wizard?.baseline?.sourceProducts.includes(source))
  &&Object.entries(wizard.baseline.when||{}).every(([name,value])=>analyticalField(root,name)?.value===value);
}
function selectedAnalyticalBaseline(wizard,root,enabled){
 const toggle=wizard?.baseline?.toggleField;
 return Boolean(wizard?.baseline&&enabled&&(!toggle||analyticalField(root,toggle)?.checked));
}
function configureAnalyticalBaseline(wizard,root,enabled){
 if(!wizard?.baseline)return false;
 const {toggleField,fields,lockedFields}=wizard.baseline;
 const selected=selectedAnalyticalBaseline(wizard,root,enabled);
 if(toggleField){
  const toggle=analyticalField(root,toggleField);
  toggle.disabled=!enabled;
  toggle.parentElement.classList.toggle('hidden',!enabled);
 }
 for(const name of fields){
  const input=analyticalField(root,name);
  input.disabled=!selected;
  input.parentElement.classList.toggle('hidden',!selected);
  if(!selected)input.setCustomValidity('');
 }
 for(const [name,value] of Object.entries(lockedFields||{})){
  const input=analyticalField(root,name);
  if(selected&&!input.readOnly){input.dataset.beforeBaseline=input.value;input.value=value;}
  if(!selected&&input.dataset.beforeBaseline!==undefined){input.value=input.dataset.beforeBaseline;delete input.dataset.beforeBaseline;}
  input.readOnly=selected;
 }
 return selected;
}
function applyAnalyticalWizardOptions(target,root){
 const wizard=analyticalWizard(target.product);
 if(!wizard)return;
 const selected=selectedAnalyticalBaseline(wizard,root,target.syncMode==='INCREMENTAL_ONLY'
  &&analyticalBaselineAllows(wizard,root,wizardSource()));
 if(wizard.showOnlyBaseline&&!selected)return;
 const options={...wizard.fixedOptions,...(selected?wizard.baseline.fixedOptions:{})};
 const baseline={},baselineFields=wizard.baseline?.fields||[];
 for(const field of wizard.fields){
  const input=analyticalField(root,field.name);
  if(!field.option||!input||input.disabled)continue;
  const raw=input.value.trim();
  const value=field.type==='CHECKBOX'?input.checked
   :field.lowercase?raw.toLowerCase()
   :field.type==='CSV'?raw.split(',').map(value=>value.trim()).filter(Boolean)
   :field.type==='KIBIBYTES'?Number(raw)*1024
   :['INTEGER','INTEGER_ENUM','POSITIVE_SAFE_INTEGER'].includes(field.type)?Number(raw):raw;
  if(field.omitZero&&value===0)continue;
  (baselineFields.includes(field.name)?baseline:options)[field.option]=value;
 }
 if(selected)options[wizard.baseline.optionGroup]=baseline;
 target[wizard.optionGroup]=options;
}
function validateAnalyticalBaseline(product,wizard,root){
 for(const field of wizard.fields){
  if(!wizard.baseline.fields.includes(field.name)||!field.error)continue;
  const input=analyticalField(root,field.name),value=input.value.trim();
  const valid=(!field.pattern||new RegExp('^(?:'+field.pattern+')$').test(value))
   &&(field.type!=='POSITIVE_SAFE_INTEGER'||Number.isSafeInteger(Number(value))&&Number(value)>0);
  input.setCustomValidity(valid?'':t(analyticalLabel(product,field.error)));
 }
}

function resetTargetDraft(card,form,root){
 const mappings=card?card.querySelector('.mapping-fields'):$('first-extra-mappings');
 const routes=card?card.querySelector('.table-routes'):$('primary-table-routes');
 const notice=card?card.querySelector('[data-target-change]'):$('primary-target-change');
 if(!card)form.targetSchema.value='';
 for(const mapping of mappings.querySelectorAll('input'))mapping.value='';
 if(!card)routes.savedDataset=routes.querySelector('[data-route-editor]');
 routes.replaceChildren();routes.open=false;
 root.replaceChildren();
 const policy=card?card.querySelector('[data-field=businessStructurePolicy]'):form.businessStructurePolicy;
 const mode=card?card.querySelector('[data-field=syncMode]'):form.syncMode;
 policy.value='CREATE_IF_MISSING';mode.value='SNAPSHOT_AND_INCREMENTAL';
 notice.textContent=t('targetProductChanged');notice.hidden=false;
}
Object.assign(messages.zh,{
 configurationChunk:'全量分块行数',configurationPoll:'增量轮询间隔（毫秒）',configurationRetry:'重试间隔（毫秒）',
 targetMappingSchema:'目标 Schema',targetMappingDatabase:'目标数据库',targetMappingMessage:'消息命名空间',targetMappingsHeading:'同步映射',targetMappingSource:'源端',
 wizardRuntimeSettings:'高级运行参数',wizardRuntimeSettingsHelp:'通常可保留默认值。分块行数用于全量，轮询与重试间隔单位为毫秒。',
 wizardRouteShard:'分片键',wizardRouteShardBucket:'桶',
 wizardStartupPosition:'配置的起点',wizardStartDefault:'由同步方式确定',wizardStartEarliest:'最早保留消息',
 wizardStartLatest:'最新消息',wizardStartQueue:'队列当前可消费消息',wizardSavedSourceCut:'已配置的来源切点',
 wizardPlanJson:'查看配置 JSON',wizardStructureConnectorPolicy:'此产品暂未开放使用已有结构。',
 wizardStructurePolicyHelp:'已有匹配表时可选择使用已有结构，并在下一步预检。',
 wizardScope:'同步对象范围',wizardScopeNamespace:'整个库或 Schema',wizardScopeTables:'仅同步勾选的表',
 SOURCE_TABLE_SELECTION_INVALID:'请为每个源库或 Schema 勾选至少一张表。',
 SOURCE_SELECTED_TABLE_NOT_VISIBLE:'源端存在无法访问的已选表，请检查对象名称和账号权限。'
});
Object.assign(messages.en,{
 configurationChunk:'Snapshot chunk rows',configurationPoll:'Polling interval (ms)',configurationRetry:'Retry interval (ms)',
 targetMappingSchema:'Target schema',targetMappingDatabase:'Target database',targetMappingMessage:'Message namespace',targetMappingsHeading:'Sync mappings',targetMappingSource:'Source',
 wizardRuntimeSettings:'Advanced runtime settings',wizardRuntimeSettingsHelp:'The defaults suit most tasks. Chunk rows apply to the snapshot. Poll and retry intervals are in milliseconds.',
 wizardRouteShard:'Shard key',wizardRouteShardBucket:'bucket',
 wizardStartupPosition:'Configured starting position',wizardStartDefault:'Follows the synchronization mode',
 wizardStartEarliest:'Earliest retained message',wizardStartLatest:'Latest message',wizardStartQueue:'Messages available in the queue',
 wizardSavedSourceCut:'Configured source cut',wizardPlanJson:'View configuration JSON',wizardStructureConnectorPolicy:'Reusing existing table structures is unavailable for this connector.',
 wizardStructurePolicyHelp:'If matching tables already exist, select Use existing structure and check them in the review step.',
 wizardScope:'Synchronization scope',wizardScopeNamespace:'Entire database or schema',wizardScopeTables:'Selected tables only',
 SOURCE_TABLE_SELECTION_INVALID:'Select at least one table for each source database or schema.',
 SOURCE_SELECTED_TABLE_NOT_VISIBLE:'A selected table is missing or inaccessible. Check the name and account permissions.'
});
Object.assign(messages.zh,{targetInstance:'目标',targetProductChanged:'目标产品已切换，请重新选择连接和目标映射。'});
Object.assign(messages.en,{targetInstance:'Destination',targetProductChanged:'Destination product changed. Select a connection and mappings for this destination.'});


document.addEventListener('rivomesh-connector-catalog',()=>{if($('create-dialog').open)wizardMode();});
function targetMode(card){
 const f=$('create-form').elements,select=card?card.querySelector('[data-field=product]'):f.targetType;
 legacyMessageOptions(select,'destination');
 nativeProductOptions(select,'SINK');
 for(const row of window.RivomeshConnections?.providedTargetProducts()||[]){
  if([...select.options].some(option=>option.value===row.id))continue;
  const option=text('option',(row.messageConnector||row.jdbcConnector||row.analyticalConnector||row.fileConnector||row.dataConnector).name);
  option.value=row.id;select.append(option);
 }
 const type=wizardSource(),nativeSourcePeer=nativeSnapshotPeer(type,'SOURCE');
 const capturePolicy=captureWizardControls[type]?.targetPolicy?.();
 const requiredMode=capturePolicy?.requiredMode;
 const fullCapture=requiredMode==='SNAPSHOT_AND_INCREMENTAL';
 const catalogSource=catalogSnapshot(type),fileSource=providedFile(type);
 const sourceSnapshotOnly=Boolean(fileSource||nativeSourcePeer&&!changeProtocol(type)||fixedData(type)?.source)||Boolean(jdbcSnapshotWizard(type)&&!changeProtocol(type))
   ||Boolean(providedDatabaseSource(type)?.configuredJdbc&&!providedDatabaseSource(type).sourceChanges&&!changeProtocol(type))
  ||!requiredMode&&(mppTargets.has(type)&&!changeProtocol(type)||capturePolicy?.snapshotOnly
   ||catalogSnapshotProduct(type)&&!legacyCatalogProfile(type)?.capture&&!changeProtocol(type)&&!dataSnapshot(type)?.sourceChanges&&!providedDatabaseSource(type)?.sourceChanges);
 const allowed=legacyWizardTargets(type);
 const legacyPeerSource=legacyRelationalPeer(type,'SOURCE');
 for(const option of select.options){
  const advertisedTarget=capabilities.find(entry=>entry.id===option.value&&entry.role==='SINK');
  if(window.RivomeshConnections?.providerProblem?.(option.value)||advertisedTarget?.providerProblem){option.disabled=true;continue;}
  const jdbcSnapshotTargets=jdbcSnapshotWizard(type)?.targetProducts;
  if(jdbcSnapshotTargets){option.disabled=!jdbcSnapshotTargets.includes(option.value);continue;}
  const fileTarget=providedFile(option.value);
  const jdbcProfile=jdbcTargetProfile(option.value),jdbcTarget=providedJdbc(option.value),supportsCapture=capturePolicy?.jdbcAllowed(jdbcProfile);
  if(fileSource||fileTarget){
   const installed=advertisedTarget&&['AVAILABLE','VERIFIED','EXPERIMENTAL','PARTIALLY_VERIFIED'].includes(advertisedTarget.status);
   const paired=fileSource?fileSource.sourcePeers?.includes(option.value):fileTarget.sinkPeers?.includes(type);
   option.disabled=!(installed&&paired&&targetSourceAllowed(jdbcTarget,type,'SNAPSHOT_ONLY'));
   continue;
  }
  if(jdbcProfile&&requiredMode){
   option.disabled=!supportsCapture;
   continue;
  }
  if(declaredPairing(jdbcTarget)){
   const compatible=(!nativeSourcePeer||nativeSourcePeer===option.value)&&!messageSource(type)&&!requiredMode;
   option.disabled=!(compatible&&targetSourceAllowed(jdbcTarget,type,sourceSnapshotOnly?'SNAPSHOT_ONLY':null));
   continue;
  }
  const legacyPeerTarget=legacyRelationalPeer(option.value,'SINK');
  const brokerTarget=brokerWizards[option.value]?.target;
  const brokerSource=brokerWizards[type]?.source;
  const sharedMessaging=messagingProduct(option.value);
  const fromData=dataSnapshot(type)||providedDatabaseSource(type),toData=dataSnapshot(option.value);
  if(fromData?.peer){option.disabled=option.value!==fromData.peer;continue;}
  if(toData){
   option.disabled=type!==toData.peer;
   continue;
  }
  const nativeTarget=advertisedTarget?.snapshotPeer?advertisedTarget:null;
  const stateful=advertisedTarget?.statefulTarget;
  if(stateful){option.disabled=stateful.peer?type!==stateful.peer:!legacyPeerSource;continue;}
  if(nativeSourcePeer||nativeTarget){
   option.disabled=nativeSourcePeer?option.value!==nativeSourcePeer:type!==nativeTarget.snapshotPeer;
   continue;
  }
  const analyticalTarget=providedAnalytical(option.value),messageTarget=providedMessage(option.value);
  if(declaredPairing(analyticalTarget)||declaredPairing(messageTarget)){
   const mode=requiredMode||(sourceSnapshotOnly?'SNAPSHOT_ONLY':null);
   option.disabled=!targetSourceAllowed(analyticalTarget||messageTarget,type,mode);
   continue;
  }
  if(analyticalTarget){option.disabled=!historicalTask(type)?.externalSourcePairing;continue;}
  if(messageTarget||jdbcTarget){option.disabled=!historicalTask(type)?.externalSourcePairing&&!legacyPeerSource;continue;}
  option.disabled=mppTargets.has(option.value)||catalogSnapshotTarget(option.value)||fixedData(option.value)?.destination?!legacyPeerSource:catalogSource&&(analyticalAdapter(option.value)||sharedMessaging)?true:requiredMode?!(supportsCapture||capturePolicy.messageAllowed(brokerTarget)||capturePolicy.messageAllowed(legacyMessage(option.value)?.destination)):legacyJdbcProfiles[option.value]?.pairedSources?!legacyPeerSource&&!legacyJdbcProfiles[option.value].pairedSources.includes(type):jdbcSnapshotWizard(type)?.pairedTargets?!legacyPeerTarget&&!jdbcSnapshotWizard(type).pairedTargets.includes(option.value):fixedData(type)?.source?!legacyPeerTarget:brokerTarget?.sourceProducts?!brokerTarget.sourceProducts.includes(type)&&!(type===defaultJdbcWorkspace&&brokerTarget.sourceProducts.includes('@jdbcWorkspace')):messageSource(type)?!legacyPeerTarget&&(!(brokerSource?.nativeRelay||legacyMessage(type)?.source?.nativeRelay)||!brokerTarget?.physicalReceiptReview)
   :legacyJdbcProfiles[type]?.compatibilityTargetPeers?!legacyPeerTarget&&!legacyJdbcProfiles[type].compatibilityTargetPeers.includes(option.value)
   :legacyJdbcProfiles[option.value]?.guardedLegacyPairing&&!historicalTask(type)?.externalSourcePairing&&!legacyPeerSource||Boolean(allowed&&!allowed.includes(option.value)&&!sharedMessaging&&!analyticalWizard(option.value));
 }
 if(!select.value||select.selectedOptions[0]?.disabled){
  const preferred=capturePolicy?.preferMessageTarget?
   Object.keys(legacyMessageProfiles).find(product=>capturePolicy.preferMessage(legacyMessage(product).destination))
   ||Object.keys(brokerWizards).find(product=>capturePolicy.preferMessage(brokerWizards[product].target)):defaultJdbcWorkspace;
  const available=[...select.options].filter(option=>option.value&&!option.disabled&&!option.hidden);
  select.value=(available.find(option=>option.value===preferred)||available[0])?.value||'';
  const url=card?card.querySelector('[data-field=url]'):f.targetUrl;
  url.value=select.value?defaultUrl(select.value):'';
 }
 window.RivomeshConnections?.decorateProduct(select,{protocolProfiles:true});
 const product=select.value,nativeTarget=Boolean(nativeSnapshotPeer(product,'SINK'));
 const catalogTarget=catalogSnapshotTarget(product);
 const messaging=messagingProduct(product),fileProvider=providedFile(product),jdbcProvider=providedJdbc(product),analyticalProvider=providedAnalytical(product),wizard=analyticalWizard(product),root=card?card.querySelector('.messaging-settings'):$('primary-messaging');
 if(select.dataset.configuredProduct&&select.dataset.configuredProduct!==product)resetTargetDraft(card,f,root);
 select.dataset.configuredProduct=product;
 const targetFields=card||$('step-1');
 const mappingCaption=targetNamespaceCaption(product);
 for(const label of targetFields.querySelectorAll('[data-wizard-target-namespace]')){
  if(!card&&label.closest('#extra-targets'))continue;
  label.dataset.i18n=mappingCaption;label.textContent=t(mappingCaption);
 }
 const metadata=card?card.querySelector('[data-field=metadataSchema]'):f.metadataSchema;
 setupMessageTargetControls(root,product,card,messaging);
 const help=root.querySelector('p');
 help.dataset.i18n=wizard?.help?analyticalLabel(product,wizard.help):jdbcLegacyTarget(product)?.help||brokerTargetForm(product)?.help||'messageHelp';
 help.textContent=t(help.dataset.i18n);
 root.classList.toggle('hidden',!messaging&&!jdbcProvider&&!analyticalProvider&&(!wizard||wizard.showOnlyBaseline)&&!jdbcLegacyTarget(product)?.help&&!(nativeSnapshot(product)?.integerOptions?.length));
 help.hidden=Boolean(nativeTarget||jdbcProvider||analyticalProvider);
 renderAnalyticalFields(root,product,wizard,()=>targetMode(card));
 let nativeFields=root.querySelector('[data-native-target-options]');
 if(nativeFields?.dataset.product!==product){nativeFields?.remove();nativeFields=null;}
 const integerOptions=nativeSnapshot(product)?.integerOptions||[];
 if(integerOptions.length&&!nativeFields){
  nativeFields=text('div');
  nativeFields.dataset.nativeTargetOptions='';nativeFields.dataset.product=product;
  for(const option of integerOptions){
   const label=text('label'),input=text('input'),key='connector.'+product+'.option.'+option.key;
   const title=text('span',t(key));
   title.dataset.i18n=key;
   input.type='number';input.min=option.minimum;input.max=option.maximum;input.required=true;
   input.dataset.nativeTargetOption=option.key;
   label.append(title,input);nativeFields.append(label);
  }
  root.append(nativeFields);
 }
 const provider=providedMessage(product)||jdbcProvider||analyticalProvider;
 let providerFields=root.querySelector('[data-message-connector-options]');
 if(providerFields?.dataset.product!==product){providerFields?.remove();providerFields=null;}
 if(provider&&!providerFields){
  providerFields=text('div');
  providerFields.dataset.messageConnectorOptions='';
  providerFields.dataset.product=product;
  for(const option of provider.options||[]){
   const input=text('input');
   input.dataset.connectorOption=option.key;
   input.value=option.defaultValue??'';
   input.required=option.required;input.maxLength=2048;
   const label=text('label');
   label.append(text('span',lang==='zh'?option.labelZh:option.label),input);
   providerFields.append(label);
  }
  root.append(providerFields);
 }
 metadata.disabled=Boolean(fileProvider)||nativeTarget||messaging||singleConnectedDatabase(product)||Boolean(fixedData(product)?.destination?.metadataNamespace);
 if(fileProvider||nativeTarget||fixedData(product)?.destination?.metadataNamespace)
  metadata.value=fixedData(product)?.destination?.metadataNamespace||'sync_meta';
 metadata.parentElement.classList.toggle('hidden',metadata.disabled);
 const caption=metadata.previousElementSibling;
 caption.dataset.i18n=nativeLabel(product,'targetReceipt')||(usesDatabaseMapping(product)?'targetReceiptDatabase':'targetReceiptSchema');
 caption.textContent=t(caption.dataset.i18n);
 configureTableRoutes(card?card.querySelector('.table-routes'):$('primary-table-routes'),product);
 const syncMode=card?card.querySelector('[data-field=syncMode]'):f.syncMode;
 const businessStructure=card?card.querySelector('[data-field=businessStructurePolicy]'):f.businessStructurePolicy;
 const jdbcTarget=jdbcTargetProfile(product);
 const captureNeedsExisting=Boolean(capturePolicy?.existingStructure(jdbcTarget));
 businessStructure.disabled=Boolean(providedFile(type)||nativeSourcePeer)||(fixedData(type)?.source||Boolean(jdbcSnapshotWizard(type)&&!jdbcSnapshotWizard(type).reuseBusinessStructure))
  ||!(jdbcTarget?.existingStructure||historicalTask(product)?.existingStructure)||Boolean(jdbcProvider&&!captureNeedsExisting);
 businessStructure.onchange=()=>window.RivomeshConnections?.syncWizard();
 const structureField=businessStructure.closest('label');
 structureField.classList.toggle('hidden',messaging);
 if(businessStructure.disabled)businessStructure.value='CREATE_IF_MISSING';
 businessStructure.querySelector('option[value=CREATE_IF_MISSING]').disabled=captureNeedsExisting;
 if(captureNeedsExisting){
  if(!businessStructure.dataset.beforeCaptureMode)businessStructure.dataset.beforeCaptureMode=businessStructure.value;
  businessStructure.value='USE_EXISTING';
 }else if(businessStructure.dataset.beforeCaptureMode){
  if(!businessStructure.disabled)businessStructure.value=businessStructure.dataset.beforeCaptureMode;
  delete businessStructure.dataset.beforeCaptureMode;
 }
 let policyNote=structureField.querySelector('[data-wizard-structure-note]');
 if(!policyNote){
  policyNote=text('small','','subtle');policyNote.dataset.wizardStructureNote='';
  structureField.append(policyNote);
 }
 policyNote.dataset.i18n=nativeLabel(product,'targetHelp')||(fileProvider?'mountedFileTargetHelp':fixedData(product)?.destination?.help?fixedData(product).destination.help:captureNeedsExisting?capturePolicy.existingStructureHint:businessStructure.disabled?'wizardStructureConnectorPolicy':'wizardStructurePolicyHelp');
 policyNote.textContent=t(policyNote.dataset.i18n);
 for(const option of businessStructure.options){
  option.dataset.i18n='structurePolicy_'+option.value;
  option.textContent=t(option.dataset.i18n);
 }
 const source=wizardSource();
 const verifiedBaselineSupported=jdbcTarget?.recovery?.includes('VERIFIED_BASELINE')
  &&(captureNeedsExisting||jdbcTarget.wizard?.baselineSources?.includes(source))
  ||jdbcLegacyTarget(product)?.baselineSources?.includes(source)
  ||historicalTask(source)?.baselineTargets?.includes(product);
 const providerChanges=analyticalBaselineAllows(wizard,root,source);
 const changesOnlySupported=messageSource(source)||messaging||verifiedBaselineSupported||providerChanges;
 if(syncMode.dataset.product!==product||syncMode.dataset.sourceProduct!==source){
  syncMode.dataset.sourceProduct=source;
  syncMode.dataset.product=product;
  if(changeProtocol(source)||nativeTarget)syncMode.value='SNAPSHOT_ONLY';
  else if(syncMode.value!=='SNAPSHOT_ONLY')syncMode.value=messaging?'INCREMENTAL_ONLY':'SNAPSHOT_AND_INCREMENTAL';
 }
 const changesOnlyRequired=requiredMode==='INCREMENTAL_ONLY'||messageSource(source)||brokerWizards[product]?.target?.changesOnly;
 const nativeChanges=(nativeTarget||catalogTarget)&&capabilities.some(row=>row.id===product&&row.role==='SINK'&&row.sinkChangeProtocol);
 const snapshotOnly=Boolean(fileProvider)||((nativeTarget||catalogTarget)&&!nativeChanges)||sourceSnapshotOnly;
 if(providedMessage(product))syncMode.value='SNAPSHOT_AND_INCREMENTAL';
 else if(snapshotOnly)syncMode.value='SNAPSHOT_ONLY';
 else if(fullCapture)syncMode.value='SNAPSHOT_AND_INCREMENTAL';
 else if(changesOnlyRequired)syncMode.value='INCREMENTAL_ONLY';
 else if(!changesOnlySupported&&syncMode.value==='INCREMENTAL_ONLY')syncMode.value='SNAPSHOT_AND_INCREMENTAL';
 const declaredModes=declaredPairing(provider)?.modes;
 if(declaredModes&&!declaredModes.includes(syncMode.value)&&!snapshotOnly)syncMode.value=declaredModes[0];
 for(const option of syncMode.options){
  option.disabled=Boolean(declaredModes&&!declaredModes.includes(option.value))|| (providedMessage(product)?option.value!=='SNAPSHOT_AND_INCREMENTAL':snapshotOnly?option.value!=='SNAPSHOT_ONLY':fullCapture?option.value!=='SNAPSHOT_AND_INCREMENTAL':changesOnlyRequired?option.value!=='INCREMENTAL_ONLY':option.value==='INCREMENTAL_ONLY'&&!changesOnlySupported);
  option.dataset.i18n='mode_'+option.value;
  option.textContent=t(option.dataset.i18n);
 }
 syncMode.onchange=()=>targetMode(card);
 const baseline=verifiedBaselineSupported&&syncMode.value==='INCREMENTAL_ONLY';
 const analyticalChanges=providerChanges&&syncMode.value==='INCREMENTAL_ONLY';
 const providerBaseline=configureAnalyticalBaseline(wizard,root,analyticalChanges);
 if(providerBaseline&&wizard.baseline.help){
  root.classList.remove('hidden');
  help.dataset.i18n=analyticalLabel(product,wizard.baseline.help);
  help.textContent=t(help.dataset.i18n);
 }
 const modeLabel=syncMode.parentElement;
 let hint=modeLabel.querySelector('[data-baseline-hint]');
 if((baseline||analyticalChanges)&&!hint){hint=text('span','','subtle');hint.dataset.baselineHint='';modeLabel.append(hint);}
 if(hint){
  hint.hidden=!baseline&&!analyticalChanges;
  hint.textContent=t(captureNeedsExisting?capturePolicy.baselineHint:providerBaseline?analyticalLabel(product,wizard.baseline.hint):
   analyticalChanges?'targetAnalyticalChangesHint':
   jdbcLegacyTarget(product)?.baselineHint||
   (Object.values(legacyJdbcProfiles).find(profile=>profile.legacyTargetId===product)?.target?.baselineHint||'targetBaselineHint'));
 }
 const uniquePolicy=card?card.querySelector('[data-field=uniquePolicy]'):f.uniquePolicy;
 const fixed=Boolean(fileProvider||dataSnapshot(product)||providedStatefulTarget(product))||nativeTarget||catalogTarget||baseline||messaging||mppTargets.has(product)||Boolean(fixedData(product)?.destination)||Boolean(wizard);
 for(const option of uniquePolicy.options){
  option.dataset.i18n='uniquePolicy_'+option.value;option.textContent=t(option.dataset.i18n);
  option.disabled=fixed&&option.value==='PRESERVE';
 }
 if(fixed)uniquePolicy.value='DOWNGRADE_BUSINESS';
 uniquePolicy.disabled=messaging;
 const indexPolicy=uniquePolicy.closest('.wizard-target-index-policy');
 indexPolicy.hidden=Boolean(fileProvider||dataSnapshot(product)||providedStatefulTarget(product))||nativeTarget||catalogTarget||messaging||Boolean(fixedData(product)?.destination);
 if(indexPolicy.hidden)indexPolicy.open=false;
}

function maskPlan(value){if(Array.isArray(value))return value.map(maskPlan);if(value&&typeof value==='object'){const result={};Object.entries(value).forEach(([key,item])=>result[key]=/password|token|secret/i.test(key)?'••••':/url$/i.test(key)&&typeof item==='string'?item.replace(/\/\/[^/@]+@/,'//••••@').replace(/([?&;](?:password|sslpassword|token|access_token|secret)=)[^&]*/ig,'$1••••'):maskPlan(item));return result;}return value;}
function validateStep(index){const f=$('create-form').elements;
 const controls=captureWizardControls[wizardSource()];
 if(index===0&&controls?.sourceReady?.()===false)return false;
 if(window.RivomeshConnections?.wizardSelectionsValid(index===0?'SOURCE':'SINK')===false)return false;
 if(index===0&&controls?.validateMode?.(f)===false)return false;
 if(index===0){
  const type=wizardSource();
  const validateBrokerSource=brokerWizards[type]?.source?.validate;
  if(validateBrokerSource){
   validateBrokerSource(f,t);
  }else if(fixedData(type)?.source){
   const address=f.fixedDataSourceUrl;
   const endpoint=address.value.trim();
   const profile=fixedData(type).source;
   address.setCustomValidity(new RegExp(profile.endpointPattern,'i').test(endpoint)?'':t(profile.endpointError));
  }else if(legacyMessage(type)?.source){
   const profile=legacyMessage(type),source=profile.source;
   const primary=f.streamSourceUrl.value.trim();
   const extra=source.fallbackExample?f.streamSourceExtra.value.trim():'';
   const prefix=primary.split('://')[0];
   const candidates=[primary,...(extra?extra.split(',').map(value=>value.trim()):[])];
   const address=source.databasePath
    ?/^(?:\[[a-f0-9:.]+\]|[a-z0-9][a-z0-9._-]*)(?::[0-9]{1,5})?(?:\/[0-9]+)?$/i
    :/^(?:\[[a-f0-9:.]+\]|[a-z0-9][a-z0-9._-]*)(?::[0-9]{1,5})?$/i;
   const valid=profile.schemes.includes(prefix)&&candidates.every(value=>value.startsWith(prefix+'://')
    &&address.test(value.slice(prefix.length+3)));
   f.streamSourceUrl.setCustomValidity(valid?'':t(source.endpointError||'CONNECTION_ENDPOINT_INVALID'));
  }else if(namedTableSource(type)){
   const profile=namedTableSource(type),tables=namedTableValues(f,profile);
   const exclusive=profile.exclusiveTable,fence=exclusive?f[exclusive.field].value.trim():null;
   const validName=new RegExp(profile.tablePattern),names=(fence==null?tables:[fence,...tables])
    .map(name=>profile.foldNames?name.toLowerCase():name);
   f[profile.tablesField].setCustomValidity(tables.length>0&&tables.length<=200
    &&new Set(names).size===names.length&&tables.every(name=>validName.test(name))?'':t(profile.fieldError));
   if(exclusive)f[exclusive.field].setCustomValidity(validName.test(fence)?'':t(profile.fieldError));
   for(const name of [profile.endpointField,profile.bindings?.additional?.endpointField].filter(Boolean)){
    const endpoint=f[name];
    endpoint.setCustomValidity(endpoint.value.trim().startsWith(profile.endpointPrefix)?'':t('sourceJdbcInvalid'));
   }
   const history=profile.history;
   if(history){
    const position=f[history.field].value.trim(),identity=f[history.otherField].value.trim();
    const flags=history.exactPatternCase?'':'i';
    const valid=!position&&!identity||new RegExp(history.pattern,flags).test(position)
     &&(history.otherOptional&&!identity||new RegExp(history.otherPattern,flags).test(identity));
    f[history.field].setCustomValidity(valid?'':t(history.error));
   }
  }else if(!messageSource(type)){
   const names=catalogSnapshotProduct(type)?f.catalogSourceDatabases:sourceObjectScope(type)?.level==='SCHEMA'?f.pgSchemas:f.sourceDatabase,parts=names.value.split(',').map(name=>name.trim());
   names.setCustomValidity(parts.some(name=>!name)||new Set(parts).size!==parts.length?t('databaseListInvalid'):'');
   validateFlatHistory(type,f);
   if(sourceObjectScope(type)?.level==='SCHEMA'){
    const prefix=sourceObjectScope(type).endpointPrefix;
    f.pgUrl.setCustomValidity(!prefix||f.pgUrl.value.trim().startsWith(prefix)?'':t('sourceJdbcInvalid'));
    const history=jdbcCaptureWizard(type)?.history;
    if(history){
     const values=history.fields.map(([name])=>f[name].value.trim());
     const valid=values.every(value=>!value)||history.fields.every(([, ,pattern],index)=>new RegExp(pattern).test(values[index]));
     f[history.fields[0][0]].setCustomValidity(valid?'':t(history.error));
    }
   }
  }
 }
 if(index===0&&catalogSnapshotProduct(wizardSource())){
  const type=wizardSource(),address=f.catalogSourceUrl.value.trim();
  const catalogSource=catalogSnapshot(type);
  const catalogPrefixes=catalogSource?.endpointPrefixes||[catalogSource?.endpointPrefix].filter(Boolean);
  const hintedPrefixes=providedDatabaseSource(type)?.hints?.endpointPrefixes||nativeSnapshotUi(type)?.endpointPrefixes;
  const nativePrefixes=hintedPrefixes?.length?hintedPrefixes:catalogPrefixes;
  const valid=providedFile(type)||dataSnapshot(type)||providedDatabaseSource(type)||nativeSnapshotPeer(type,'SOURCE')||catalogSource
   ?Boolean(address)&&(!nativePrefixes?.length||nativePrefixes.some(prefix=>address.startsWith(prefix)))
   :Boolean(address)&&[legacyAnalytical(type)?.endpointPrefix||legacyCatalogProfile(type)?.endpointPrefix]
    .filter(Boolean).some(prefix=>address.startsWith(prefix));
  f.catalogSourceUrl.setCustomValidity(valid?'':t('sourceJdbcInvalid'));
 }
 if(index===0&&controls?.validatePosition?.(f)===false)return false;
 if(index===0){
  const selected=window.RivomeshConnections?.wizardSelectedTables();
  if(selected){
   const names=sourceDatabases();
   if(!names.length||names.some(name=>!selected[name]?.length)||names.length!==Object.keys(selected).length){
    $('wizard-source-scope-error').textContent=t('SOURCE_TABLE_SELECTION_INVALID');
    f.sourceScope.focus();
    return false;
   }
  }
 }
 if(index===1){
  if(!tableRoutesValid())return false;
  const historical=flatHistoryValue(wizardSource(),f)?wizardSource()
   :namedTableSource(wizardSource())?.history&&f[namedTableSource(wizardSource()).history.field].value.trim()?wizardSource()
   :jdbcCaptureWizard(wizardSource())?.historicalStart&&f.pgStartLsn.value.trim()?wizardSource()
   :null;
  let localJournalMessage=null;
  for(const input of [f.targetType,...document.querySelectorAll('#extra-targets [data-field=product]')]){
   const card=input===f.targetType?null:input.closest('.target-settings');
   const mode=card?card.querySelector('[data-field=syncMode]'):f.syncMode;
   const root=card?card.querySelector('.messaging-settings'):$('primary-messaging');
   const wizard=analyticalWizard(input.value);
   const providerBaseline=selectedAnalyticalBaseline(wizard,root,mode.value==='INCREMENTAL_ONLY'
    &&analyticalBaselineAllows(wizard,root,wizardSource()));
   const routes=card?card.querySelector('.table-routes'):$('primary-table-routes');
   const directRoute=routes.querySelector('[data-field=explicitTablesOnly]')?.checked&&routes.querySelectorAll('[data-table-route]').length===1;
   const product=input.value,native=nativeSnapshotUi(product);
   const mapping=(card?card.querySelector('.mapping-fields input')?.value:f.targetSchema.value)?.trim()||'';
   const wrongMapping=native?.mappingPattern&&native.mappingError
    &&(sourceDatabases().length!==1||!new RegExp('^(?:'+native.mappingPattern+')$').test(mapping));
   const error=historical&&(!messagingProduct(product)||mode.value!=='INCREMENTAL_ONLY')
    ?(flatHistory(historical)?.unsupported||namedTableSource(historical)?.history?.unsupported||historical+'_HISTORICAL_START_UNSUPPORTED_PROFILE')
    :singleConnectedDatabase(product)&&sourceDatabases().length!==1?jdbcLegacyTarget(product).singleDatabaseError
    :wrongMapping?native.mappingError
    :providedFile(product)&&(sourceDatabases().length!==1
     ||!/^[a-z][a-z0-9_]{0,30}$/.test(mapping))?'SNAPSHOT_FILE_TARGET_PREFIX_REQUIRED'
    :providerBaseline&&!directRoute?wizard.baseline.routeError:'';
   input.setCustomValidity(error?t(error):'');
   if(providerBaseline&&!directRoute)routes.open=true;
   if(error){
    $('create-error').textContent=t(error);
    input.closest('.connection-product-picker')?.querySelector('button').focus();
    return false;
   }
   if(providerBaseline){
    validateAnalyticalBaseline(product,wizard,root);
    if(wizard.baseline.localJournal)localJournalMessage=wizard.baseline.localJournal;
    if(wizard.baseline.validate){
     const metadata=card?card.querySelector('[data-field=metadataSchema]'):f.metadataSchema;
     const mappings=card?card.querySelectorAll('.mapping-fields input'):[f.targetSchema,...$('first-extra-mappings').querySelectorAll('input')];
     const namespaces=[metadata,...mappings,...routes.querySelectorAll('[data-field=targetNamespace]')].map(field=>field.value.trim());
     wizard.baseline.validate(root,namespaces,t);
    }
   }
  }
  f.journalMode.setCustomValidity(localJournalMessage&&(f.journalMode.value!=='LOCAL'||f.automaticFailover.checked)
   ?t(localJournalMessage):'');
  for(const root of $('step-1').querySelectorAll('.messaging-settings[data-product]'))
   brokerTargetForm(root.dataset.product)?.validate?.(name=>targetField(root,name),t);
 }
 for(const field of $('step-'+index).querySelectorAll('input,select,textarea')){
  if(field.checkValidity())continue;
  const details=field.closest('details');
  if(details)details.open=true;
  field.reportValidity();return false;
 }
 return true;
}
function renderFailureDiagnostic(card,sub){
 const phases=['TARGET_ACTIVATE','TARGET_PREPARE','TARGET_SNAPSHOT','JOURNAL_READ','NORMALIZE','PROJECT','RECONCILE','TARGET_APPLY','JOURNAL_ACK'],phase=phases.includes(sub.failurePhase)?sub.failurePhase:'UNKNOWN';
 card.append(text('p',t('failurePhase')+': '+t('failurePhase_'+phase),'subtle'));
 if(/^[1-9][0-9]*$/.test(String(sub.failedSequence||'')))card.append(text('p',t('failedSequence')+': '+sub.failedSequence,'subtle'));
 const hint=['TARGET_ACTIVATE','TARGET_PREPARE','TARGET_SNAPSHOT','TARGET_APPLY','RECONCILE','PROJECT'].includes(phase)?phase:'UNKNOWN';card.append(text('p',t('recoveryHint_'+hint),'callout'));
 if(sub.failureDiagnosticProblem)card.append(text('p',t('FAILURE_DIAGNOSTIC_UNAVAILABLE'),'error'));
}
Object.assign(messages.zh,{
 deliveryTiming:'上次提交至目标确认',deliveryTimingHistorical:'历史确认样本',
 deliveryTimingUnavailable:'暂无可核验样本',deliveryTimingClockSkew:'源库和 Worker 的时钟存在偏差，请检查时间同步',
 deliveryTimingMilliseconds:'毫秒',deliveryTimingSequence:'事务序号'
});
Object.assign(messages.en,{
 deliveryTiming:'Last commit-to-confirmation delay',deliveryTimingHistorical:'Historical confirmation sample',
 deliveryTimingUnavailable:'No verifiable sample yet',deliveryTimingClockSkew:'Check clock synchronization between the source and Worker',
 deliveryTimingMilliseconds:'ms',deliveryTimingSequence:'Transaction sequence'
});
function renderDeliveryTiming(card,task,sub){
 const sample=sub.lastDeliveryTiming;
 if(!sample||!task.statusAvailable)return;
 const historical=task.workerState!=='RUNNING'||task.status.run_state!=='RUNNING'||sourceCaptureRetrying(task)
  ||sub.state!=='RUNNING'||sub.errorCode||sub.pendingTransactions!=='0';
 const caption=t(historical?'deliveryTimingHistorical':'deliveryTiming');
 let detail=t('deliveryTimingUnavailable');
 if(sample.state==='CLOCK_SKEW')detail=t('deliveryTimingClockSkew');
 if(sample.state==='OBSERVED'&&typeof sample.millis==='string'&&/^(0|[1-9][0-9]{0,15})$/.test(sample.millis)
  &&typeof sample.sequence==='string'&&/^[1-9][0-9]{0,18}$/.test(sample.sequence)){
  const observed=new Date(sample.targetCommitObservedAt);
  if(Number.isFinite(observed.getTime()))
   detail=sample.millis+' '+t('deliveryTimingMilliseconds')+' · '+t('deliveryTimingSequence')+' '+sample.sequence
    +' · '+observed.toLocaleString();
 }
 const label=text('p',caption+' · '+detail,'subtle');label.dataset.deliveryTiming='';card.append(label);
}
function appendMaterializedReceipt(card,task,sub,destination,pending){
 const supported=legacyMessage(destination?.product)?.destination?.retainedReview||analyticalConnector(destination?.product)?.receiptReview||legacyAnalytical(destination?.product)?.receiptReview||brokerWizards[destination?.product]?.target?.retainedReview
  ||destination?.[brokerWizards[destination?.product]?.target?.retainedReviewFlag]===true;
 if(!supported||task.formatVersion!==1||task.statusAvailable===false
  ||task.desired!=='PAUSED'||task.status?.run_state!=='PAUSED'||sub.failurePhase!=='TARGET_APPLY'
  ||!session?.recoveryReview||!can('TASK_CONFIG')||!Number.isSafeInteger(sub.errorGeneration)||sub.errorGeneration<1)return;
 const check=text('button',t('reviewMaterializedReceipt'),'quiet'),result=text('div');
 check.dataset.materializedReceiptReview=sub.id;check.disabled=pending;result.setAttribute('aria-live','polite');
 const sameScope=()=>{
  const current=latest.tasks.find(item=>item.id===task.id);
  return card.isConnected&&current?.revision===task.revision&&can('TASK_CONFIG');
 };
 check.onclick=async()=>{
  if(check.disabled||!sameScope())return;
  check.disabled=true;result.replaceChildren();
  try{
   const receipt=await api('/tasks/'+encodeURIComponent(task.id)+'/destination-receipt',{
    method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({expectedRevision:task.revision,subscriptionId:sub.id,errorGeneration:sub.errorGeneration})});
   if(!sameScope())return;
   if(receipt?.status!=='PRECEDING_RECEIPT_VERIFIED'||receipt.target!==sub.id||receipt.product!==destination.product
    ||receipt.errorGeneration!==String(sub.errorGeneration)||!/^[0-9a-f]{64}$/.test(receipt.nativeReceiptSha256||'')
    ||!/^[1-9][0-9]{0,18}$/.test(receipt.acknowledgedSequence||''))throw new Error(t('receiptMismatch'));
   result.append(text('p',t('materializedReceiptVerified')),text('p',t('materializedReceiptSequence')+' · '+receipt.acknowledgedSequence),
    text('p',t('materializedReceiptDigest')+' · '+receipt.nativeReceiptSha256));
   if(receipt.deliveryAttempt==='REJECTED_BEFORE_SEND')result.append(text('p',t('publicationRejectedBeforeSend')));
   if(receipt.deliveryAttempt==='SEND_ATTEMPTED')result.append(text('p',t('publicationSendAttempted'),'warning'));
   if(receipt.deliveryAttempt==='IDLE')result.append(text('p',t('publicationNoAttemptEvidence'),'warning'));
  }catch(error){if(sameScope())result.append(text('p',error.message,'error'));}
  finally{check.disabled=false;}
 };
 card.append(check,result);
}
function renderSubscriptions(root,task,pending){
 const subscriptions=task.status.subscriptions||[];
 if(!subscriptions.length)return;
 const list=text('section','','subscription-list');list.append(text('h2',t('subscriptions')));
 if(!subscriptions.some(sub=>sub.id===selectedDestination))selectedDestination='';
 if(subscriptions.length>1){
  const label=text('label'),select=text('select');select.id='destination-filter';
  label.append(text('span',t('targetInstances')),select);
  const all=text('option',t('allTargets'));all.value='';select.append(all);
  for(const sub of subscriptions){const option=text('option',sub.id);option.value=sub.id;select.append(option);}
  select.value=selectedDestination;
  select.onchange=()=>{selectedDestination=select.value;renderDetail(task);$('destination-filter')?.focus();};
  list.append(label);
 }
 subscriptions.filter(sub=>!selectedDestination||sub.id===selectedDestination).forEach(sub=>{
  const card=text('article','','subscription-card'),title=text('div');
  title.append(text('strong',sub.id),badge(sub.state==='RUNNING'&&sub.errorCode?'RETRYING':sub.state));
  const history=taskMetricsButton(task,sub.id);if(history)title.append(history);
  card.append(title);
  const destination=task.destinations?.find(output=>output.id===sub.id);
  if(destination){
   card.append(text('p',destination.product+' · '+t(destination.consistency),'subtle'));
   if(destination.resource)card.append(text('p',t('physicalResource')+': '+destination.resource));
   if(!destination.explicitTablesOnly)Object.entries(destination.mappings||{}).forEach(([source,target])=>card.append(text('p',source+' → '+target,'subtle')));
   for(const route of destination.tableRoutes||[])card.append(text('p',tableRouteLabel(route),'subtle'));
  }
  if(sub.syncMode==='SNAPSHOT_ONLY'){
   card.append(text('p',t('mode_SNAPSHOT_ONLY'),'subtle'));
  }else if(sub.safeCoveredSequence!=null){
   card.append(text('p',t('safeCoveredSequence')+': '+sub.safeCoveredSequence+' / '+(task.status.captured_sequence??'—')),
    text('p',t(['SQL_COMMITTED','DOCUMENT_COMMITTED','KEY_VALUE_COMMITTED'].includes(sub.progressSemantics)?'contiguousAppliedSequence':'contiguousDeliveredSequence')+': '+sub.contiguousDeliveredSequence),
    text('p',t('progress_'+sub.progressSemantics),'subtle'));
   if(sub.firstSkippedSequence!=null)card.append(text('p',t('firstSkippedSequence')+': '+sub.firstSkippedSequence,'subtle'));
   if(sub.firstSourceExclusionAfterSequence!=null)card.append(text('p',t('firstSourceExclusion')+' · '+sub.firstSourceExclusionAfterSequence,'error'));
  }else card.append(text('p',t('acknowledged')+': '+sub.acknowledged+' / '+(task.status.lastSequence??'—')));
  if(sub.syncMode!=='SNAPSHOT_ONLY'&&task.statusAvailable&&typeof sub.pendingTransactions==='string'&&/^(0|[1-9][0-9]{0,18})$/.test(sub.pendingTransactions))
   card.append(text('p',t('targetBacklog')+' · '+sub.pendingTransactions,'subtle'));
  if(sub.syncMode!=='SNAPSHOT_ONLY')renderDeliveryTiming(card,task,sub);
  if(sub.syncMode==='INCREMENTAL_ONLY'){
   card.append(text('p',t('mode_INCREMENTAL_ONLY'),'subtle'));
   const start=sub.startPosition?.payload;
   const nativePosition=start?.gtidSet||start?.lsn||start?.scn;
   if(typeof nativePosition==='string')card.append(text('p',t('targetStartPosition')+' · '+nativePosition,'subtle'));
   if(typeof sub.excludedBeforeStartThrough==='string'&&sub.excludedBeforeStartThrough!=='0')
    card.append(text('p',t('targetBeforeStart')+' · '+sub.excludedBeforeStartThrough,'subtle'));
  }
  if(Number(task.status.table_count)>0&&(sub.syncMode!=='INCREMENTAL_ONLY'||(jdbcBaselineProgress(destination?.product)||(historicalTask(destination?.product)?.changesOnlyProgress||[...jdbcProductsWith('legacyBaselineProgress'),...analyticalProducts('changesOnlySnapshotProgress')].includes(destination?.product))||analyticalWizard(destination?.product)?.changesOnlySnapshotProgress)))
   card.append(text('p',t(sub.syncMode==='INCREMENTAL_ONLY'?'targetBaselineAcknowledged':'snapshotAcknowledged')+': '+(task.status.snapshotAcknowledgments?.[sub.id]||0)+' / '+task.status.table_count));
  if(sub.errorCode)card.append(text('p',explain(sub.errorCode),sub.state==='PAUSED'?'error':'subtle'));
  if(sub.state==='PAUSED'){
   renderFailureDiagnostic(card,sub);renderFailureActions(card,task,sub,pending);
   const receiptReview=brokerWizards[destination?.product]?.target?.physicalReceiptReview;
   if(receiptReview&&task.formatVersion===1&&task.statusAvailable
    &&task.desired==='PAUSED'&&task.status.run_state==='PAUSED'&&sub.failurePhase==='TARGET_APPLY'
    &&(session?.taskControlScope==='GLOBAL'||session?.ratisTaskCommands)&&session.recoveryReview&&can('TASK_CONFIG')
    &&Number.isSafeInteger(sub.errorGeneration)&&sub.errorGeneration>=0){
    const review=text('button',t(receiptReview.label),'quiet');
    review.dataset[receiptReview.datasetKey]=sub.id;review.disabled=pending;
    review.onclick=()=>{review.disabled=true;command(task,receiptReview.action,sub);};
    card.append(review);
   }
   appendMaterializedReceipt(card,task,sub,destination,pending);
   const button=text('button',t('resume_target'));button.disabled=!canControlTask(task.id)||pending;
   bindDetailAction(button,task,'RESUME_TARGET',sub);card.append(button);
  }
  list.append(card);
 });
 root.append(list);
}
Object.assign(messages.zh,{automaticFailover:'启用任务自动接管',automaticFailoverHelp:'候选执行节点需配置同一数据复制组。保留控制与数据多数派时，任务可从原位点迁移。',
 localPause:'暂停任务',
 AUTOMATIC_FAILOVER_RATIS_REQUIRED:'自动接管需要启用 Ratis 跨节点任务命令的执行节点。',
 AUTOMATIC_FAILOVER_PROFILE_IMMUTABLE:'自动接管选项在创建任务时确定。'});
Object.assign(messages.en,{automaticFailover:'Enable automatic task failover',automaticFailoverHelp:'Eligible executors need the same data replication group. Control and data quorums allow the task to resume at its original checkpoint.',
 localPause:'Pause task',
 AUTOMATIC_FAILOVER_RATIS_REQUIRED:'Automatic failover requires a Ratis executor with routed task commands.',
 AUTOMATIC_FAILOVER_PROFILE_IMMUTABLE:'The automatic failover setting is selected when the task is created.'});
Object.assign(messages.zh,{
 pgStartLsn:'起点 LSN',pgStartSlot:'专用复制槽',pgStartSystemId:'系统标识',pgStartTimeline:'时间线'});
Object.assign(messages.en,{
 pgStartLsn:'Start LSN',pgStartSlot:'Dedicated replication slot',pgStartSystemId:'System identifier',pgStartTimeline:'Timeline'});
$('create-form').addEventListener('change',updateAutomaticFailover);
$('create-form').addEventListener('change',clearWizardErrors);
$('create-form').addEventListener('input',clearWizardErrors);
$('create-form').addEventListener('input',refreshDatasetPreview);
$('create-form').addEventListener('change',refreshDatasetPreview);
$('create-form').elements.journalMode.onchange=journalMode;$('add-target').onclick=addTarget;
for(const select of document.querySelectorAll('#create-form select[data-analytical-role]')){
 const role=select.dataset.analyticalRole;
 for(const [product,profile] of Object.entries(legacyAnalyticalProfiles).sort(([,a],[,b])=>a.extraOrder-b.extraOrder)){
  if(role==='journal'&&!profile.journal)continue;
  const option=text('option',role==='target'?profile.targetLabel||profile.name:profile.name);
  option.value=product;select.add(option);
 }
}
function installBrokerSourceFields(){
 const container=$('broker-source-wizard-fields');
 for(const [product,wizard] of Object.entries(brokerWizards)){
  if(!wizard.source?.fields)continue;
  const section=document.createElement('div');
  section.className='hidden form-grid';
  section.dataset.wizardSource=product;
  for(const field of wizard.source.fields){
   const label=document.createElement('label'),caption=document.createElement('span');
   caption.dataset.i18n=field.label;
   const input=document.createElement(field.choices?'select':'input');
   input.name=field.name;
   input.disabled=true;
   for(const [name,value] of Object.entries(field.attributes||{}))input.setAttribute(name,value===true?'':value);
   for(const choice of field.choices||[]){
    const option=document.createElement('option');
    option.value=choice.value;
    if(choice.label)option.dataset.i18n=choice.label;else option.textContent=choice.value;
    input.add(option);
   }
   if(field.refresh)input.onchange=()=>updateBrokerSourceFields(input.form.elements);
   label.append(caption,input);
   if(field.hint){
    const hint=document.createElement('small');
    hint.id=field.hint.id;hint.dataset.i18n=field.hint.label;
    label.append(hint);
   }
   section.append(label);
  }
  container.append(section);
 }
}
installBrokerSourceFields();
installBrokerOptions($('create-form').elements.sourceType,'source');
installBrokerOptions($('create-form').elements.targetType,'target');
$('create-form').elements.targetType.onchange=()=>{$('create-form').elements.targetUrl.value=defaultUrl($('create-form').elements.targetType.value);targetMode();journalMode();};
$('create-form').elements.sourceType.onchange=wizardMode;
for(const controls of Object.values(captureWizardControls))controls.install();
$('create-form').elements.sourceScope.onchange=()=>{clearWizardErrors();window.RivomeshConnections?.changeWizardScope();};
for(const name of ['sourceDatabase','pgSchemas','pgUrl','pgStartLsn',...Object.values(legacyJdbcProfiles).flatMap(profile=>{const source=profile.namedTableSource;return source?[source.tablesField,source.exclusiveTable?.field,source.endpointField,source.bindings?.additional?.endpointField].filter(Boolean):[];})])
 $('create-form').elements[name].oninput=e=>e.target.setCustomValidity('');

Object.assign(messages.zh,{targetInstances:'目标实例',journalUsageHelp:'逻辑负载包含日志、快照、无主键身份和标准化预留；物理磁盘、索引及 WAL 空间另外计算。',DDL_PLAN_REQUIRED:'源端遇到 DDL，需要结构演进计划；普通恢复不会跳过它。',DESTINATION_ALREADY_OWNED:'目标表已被其他任务或目标订阅占用。请检查地址别名和映射，先完成迁移计划。',TARGET_TABLE_MISSING_REBUILD_REQUIRED:'已同步目标表丢失，需要重建计划，不能从旧断点自动建空表继续。',TARGET_SNAPSHOT_INCOMPLETE:'目标全量尚未完成。',INDEX_CONVERSION_REQUIRES_PLAN:'该索引需要单独转换计划，未静默省略。'});
Object.assign(messages.en,{targetInstances:'Target instances',journalUsageHelp:'Logical payload includes events, snapshots, keyless identities and normalization reservations. Physical disk, indexes and WAL need additional space.',DDL_PLAN_REQUIRED:'Source DDL needs a schema-evolution plan; ordinary resume does not skip it.',DESTINATION_ALREADY_OWNED:'Another pipeline/subscription owns this target table. Check URL aliases/mappings and create a migration plan.',TARGET_TABLE_MISSING_REBUILD_REQUIRED:'An initialized target table is missing. A rebuild plan is required; resuming into an empty replacement is unsafe.',TARGET_SNAPSHOT_INCOMPLETE:'The target snapshot is not complete.',INDEX_CONVERSION_REQUIRES_PLAN:'This index needs a conversion plan; it was not silently omitted.'});
Object.assign(messages.zh,{TARGET_SNAPSHOT:'目标全量投递中',sourceSnapshotRows:'源快照行数',snapshotAcknowledged:'已确认源快照',sourceSnapshotHelp:'这里显示源快照准备进度；各目标的全量确认另列。消息确认不代表下游消费完成。',TRANSACTION_EXCEEDS_JOURNAL_QUOTA:'单个事务及标准化空间超过日志配额。停止 Worker、扩容并重载配置后，按当前错误版本恢复。源断点未跳过。',JOURNAL_WORKSPACE_REQUIRES_QUOTA_PLAN:'快照、身份或旧日志的标准化空间不足，需要扩容计划。不要删除日志或快照分片。',BROKER_IDENTITY_CHANGED:'连接到了不同的 Broker 集群，不能沿用原断点。请恢复正确入口或制定重建计划。'});
Object.assign(messages.en,{TARGET_SNAPSHOT:'Delivering snapshots',sourceSnapshotRows:'Source snapshot rows',snapshotAcknowledged:'Source snapshots confirmed',sourceSnapshotHelp:'This shows source snapshot preparation. Each destination reports its own confirmations; message confirmation is not consumer completion.',TRANSACTION_EXCEEDS_JOURNAL_QUOTA:'One transaction and its workspace exceed the journal quota. Stop workers, expand/reload configuration, and resume the current error generation. The source position was not skipped.',JOURNAL_WORKSPACE_REQUIRES_QUOTA_PLAN:'Snapshot, identity or old-log normalization needs a capacity plan. Do not delete journal/snapshot parts.',BROKER_IDENTITY_CHANGED:'A different broker cluster was reached. Restore the correct endpoint or create a rebuild plan before reusing checkpoints.'});
$('task-filter').addEventListener('submit',event=>{
 event.preventDefault();
 const fields=event.currentTarget.elements;
 applyTaskFilters({q:fields.q.value.trim(),desired:fields.desired.value,archive:fields.archive.value,
  ...(globalTasks()?{ownerNodeId:fields.ownerNodeId.value.trim()}:{})});
});
$('clear-task-filter').onclick=()=>{
 $('task-filter').reset();applyTaskFilters({archive:'ACTIVE'});
};
$('system-settings-nav').onclick=()=>{
 if(can('ACCOUNT_ADMIN')||can('SESSION_POLICY_MANAGE')||can('SESSION_REVOKE_ALL'))view('system-settings');
};
$('nodes-nav').onclick=()=>{if(!can('ACCOUNT_ADMIN')&&!can('NODE_READ'))return;view('nodes');loadNodes();};$('nodes-reload').onclick=()=>{loadNodes('');window.RivomeshVoters?.load();};$('nodes-next').onclick=()=>{if(nodePage?.next)loadNodes(nodePage.next);};$('tasks-nav').onclick=()=>{
 if(!session?.tenantChoices)return showTaskList();
 if(tenantPage?.taskMenuAvailable===false)return;
 view('tenant');if(tenantPage?.detailId)closeTenantDetail();else renderTenant();
};
$('connections-nav').onclick=()=>{
 if(session?.tenantChoices&&(!tenantPage?.id||tenantPage.connectionMenuAvailable===false)){renderInbox();return;}
 if(can('ACCOUNT_ADMIN')||session?.connectionStatusAvailable)view('connections');
};
$('adapters-nav').onclick=async()=>{
 view('adapters');
 const prefix=managedTenantPath();
 if(capabilities.length||!prefix&&(!session?.platformOnly||!can('CONNECTORS_READ')))return;
 const generation=sessionGeneration;
 try{
  const rows=await api(prefix+'/capabilities');
  if(generation!==sessionGeneration||prefix!==managedTenantPath())return;
  capabilities=reviewedCatalog(rows);loadNativeSnapshotText();
  translateOperationsManuals();renderAdapters();
 }catch(error){if(generation===sessionGeneration)notify(error.message);}
};
$('cluster-task-catalog').addEventListener('toggle',()=>{if($('cluster-task-catalog').open&&!clusterTaskPage)loadClusterTasks();});
$('cluster-task-lookup').oninput=()=>{clusterTaskOpenTicket++;$('cluster-task-lookup-result').textContent='';};
$('cluster-task-lookup').onsubmit=event=>{
 event.preventDefault();
 if(!routedTaskCatalogEnabled())return;
 const id=event.currentTarget.elements.taskId.value.trim();
 const result=$('cluster-task-lookup-result');
 if(!/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/.test(id)){result.textContent=t('ratisTaskLookupInvalid');return;}
 result.textContent=t('pending');
 openRatisTask(id,message=>{result.textContent=message;});
};
$('cluster-task-refresh').onclick=()=>loadClusterTasks();
$('cluster-task-next').onclick=()=>{if(clusterTaskPage?.next)loadClusterTasks(clusterTaskPage.next);};

function loadOrganizationLogin(){
 return fetch(publicPath('/auth/oidc/available'),{credentials:'omit'})
  .then(response=>response.ok?response.json():null)
  .then(profile=>$('login-oidc').classList.toggle('hidden',profile?.enabled!==true))
  .catch(()=>{});
}
let liveSocket,liveRequest,liveToken,liveRetry=0,nextRetry=0,lastFrame=0,taskDirty=false;
let offlineNodes=[],inboxUnavailable=false,certificates=[],taskFaults=[],inboxItems=[],seenNotices=new Set();
const noticeKey=item=>item.id+'@'+item.state;

function stopRealtime(){
 liveRequest?.abort();liveRequest=null;liveToken=null;lastFrame=nextRetry=liveRetry=0;
 taskDirty=false;offlineNodes=[];inboxUnavailable=false;certificates=[];taskFaults=[];inboxItems=[];seenNotices.clear();
 if($('inbox-dialog').open)$('inbox-dialog').close();
 $('inbox-toggle').hidden=true;
}
async function markRead(items){
 const page=tenantPage,token=liveToken,keys=items.map(noticeKey).filter(key=>!seenNotices.has(key));
 if(!keys.length)return;
 try{
  const result=await resourceApi('/notifications/read',{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},body:JSON.stringify({keys})});
  if(page!==tenantPage||token!==liveToken)return;
  for(const key of result.seen)seenNotices.add(key);
  renderInbox();
 }catch(error){if(page===tenantPage&&token===liveToken)notify(error.message);}
}
function renderInbox(){
 const toggle=$('inbox-toggle'),zh=lang==='zh';
 const warnings=taskFaults.length+certificates.length+offlineNodes.length+Number(inboxUnavailable);
 toggle.hidden=!session?.realtime;
 toggle.disabled=!!session?.tenantChoices&&!tenantPage?.id;
 if(toggle.hidden)return;
 const unread=inboxItems.filter(item=>!seenNotices.has(noticeKey(item))).length;
 const title=zh?'消息通知':'Notifications';
 toggle.textContent=title+(unread?' · '+unread:'')+(warnings?' ⚠ '+warnings:'');
 if(!$('inbox-dialog').open)return;
 $('inbox-title').textContent=title;
 $('inbox-read').textContent=zh?'全部标为已读':'Mark all read';
 $('inbox-read').disabled=!unread;
 $('inbox-close').textContent=zh?'关闭':'Close';
 const list=$('inbox-items');list.replaceChildren();
 if(!lastFrame)list.append(text('p',zh?'正在重新连接…':'Reconnecting…','subtle'));
 else if(!inboxItems.length&&!warnings)list.append(text('p',zh?'暂无通知':'No notifications','subtle'));
 if(inboxUnavailable)list.append(text('p',zh?'审批状态暂不可用，正在重试。':'Approval status unavailable. Retrying.','subtle'));
 for(const id of offlineNodes){
  if(session.platformOnly){list.append(text('p',(zh?'节点离线':'Node offline')+' · '+id,'callout'));continue;}
  const row=text('button',(zh?'节点离线':'Node offline')+' · '+id,'quiet');
  row.onclick=()=>{$('inbox-dialog').close();$('nodes-nav').click();};
  list.append(row);
 }
 for(const file of certificates){
  const expiry=new Date(file.expiresAt),expired=expiry<=new Date();
  const title=expired?(zh?'CA 已过期':'CA expired'):(zh?'CA 即将到期':'CA expiring');
  const row=text('button',title+' · '+file.name+' v'+file.version+' · '+expiry.toLocaleDateString(),'quiet');
  row.onclick=()=>{$('inbox-dialog').close();$('managed-files-nav').click();};
  list.append(row);
 }
 for(const id of taskFaults){
  const alert=text('button',(zh?'任务异常':'Task failure')+' · '+id,'quiet');
  alert.onclick=async()=>{
   $('inbox-dialog').close();
   const page=tenantPage,token=liveToken;
   try{
    if(session?.tenantChoices){
     clearTaskFilters();taskFilters.q=$('task-filter').elements.q.value=id;
     view('tenant');
     if(page?.rows?.some(row=>row.id===id))await openTenantDetail(page,id);
     else await openTenant(true);
     return;
    }
    clearTaskPages();clearTaskFilters();
    $('task-filter').elements.q.value=id;
    if(await loadTaskPage('',{archive:'ACTIVE',q:id})&&token===liveToken){
     if(latest.tasks.some(task=>task.id===id))openTaskDetail(id);
     else showTaskList();
    }
   }catch(error){if(page===tenantPage&&token===liveToken)notify(error.message);}
  };
  list.append(alert);
 }
 for(const item of inboxItems){
  const row=text('button','','quiet');
  row.append(text('strong',(seenNotices.has(noticeKey(item))?'':'● ')+window.RivomeshWorkspaceWrites.stateLabel(item.state)),
    text('span',[item.connectionId,item.proposer,new Date(item.proposedAt).toLocaleString()].join(' · '),'subtle'));
  row.onclick=()=>{
   markRead([item]);$('inbox-dialog').close();
   void openNotice(item);
  };
  list.append(row);
 }
}
async function openNotice(item){
 const generation=sessionGeneration;
 try{
  for(const suffix of ['', '&archive=ARCHIVED']){
   let cursor='';
   do{
    const page=await resourceApi('/workspace-write-connections?limit=50'+suffix+(cursor?'&after='+encodeURIComponent(cursor):''));
    if(generation!==sessionGeneration)return;
    const entry=page.connections.find(row=>row.id===item.connectionId);
    if(entry){window.RivomeshWorkspaceWrites.openIntent(entry,item.id);return;}
    cursor=page.next;
   }while(cursor);
  }
  notify(lang==='zh'?'当前账号无法访问此连接。':'Connection unavailable to this account.');
 }catch(error){if(generation===sessionGeneration)notify(error.message);}
}
$('inbox-toggle').onclick=()=>{showManagedDialog($('inbox-dialog'));renderInbox();};
$('inbox-close').onclick=()=>$('inbox-dialog').close();
$('inbox-read').onclick=()=>markRead(inboxItems);

function realtimePath(){
 return publicPath(session?.tenantChoices?'/api/tenants/'+tenantPage.id+'/realtime?revision='+encodeURIComponent(tenantPage.revision):'/api/realtime');
}
function realtimeSupported(){
 if(session?.tenantChoices&&!tenantResourcesAvailable(session.tenantChoices.find(row=>row.id===tenantPage?.id)))return false;
 return session?.realtime&&(window.TextDecoderStream||session.webSocket&&window.WebSocket);
}
function syncRealtime(){
 if(session?.tenantChoices&&!tenantPage?.id){renderInbox();return;}
 if(!realtimeSupported()||!session.csrfToken){
  if(liveToken)stopRealtime();
  renderInbox();return;
 }
 if(liveToken!==session.csrfToken){
  stopRealtime();liveToken=session.csrfToken;

 }
 renderInbox();
 if(!liveRequest&&Date.now()>=nextRetry&&!document.hidden)void connectRealtime();
}
function updateSubscription(){
 if(liveSocket?.readyState===1)liveSocket.send((activeView==='tasks'||activeView==='tenant')&&!document.hidden?'tasks':'alerts');
}
document.addEventListener('visibilitychange',updateSubscription);
function openLiveSocket(request,receive){
 return new Promise(resolve=>{
  const url=new URL(realtimePath(),location.origin);
  url.protocol=location.protocol==='https:'?'wss:':'ws:';
  let socket,ready=false;
  try{socket=liveSocket=new WebSocket(url);}catch{return resolve(false);}
  const timer=setTimeout(()=>{if(!ready)socket.close();},5000);
  request.signal.addEventListener('abort',()=>socket.close(),{once:true});
  socket.onopen=()=>{
   if(request!==liveRequest||request.signal.aborted)return socket.close();
   socket.send(liveToken);updateSubscription();
  };
  socket.onmessage=message=>{
   if(request!==liveRequest||request.signal.aborted)return;
   try{ready=true;receive(JSON.parse(message.data));}catch{socket.close();}
  };
  socket.onclose=()=>{
   clearTimeout(timer);
   if(liveSocket===socket)liveSocket=null;
   resolve(ready);
  };
 });
}
async function connectRealtime(){
 const request=liveRequest=new AbortController();
 const timeout=setTimeout(()=>request.abort(),15000);
 let reauth=false;
 function receive(event){
    if(event.reauth){reauth=true;request.abort();return;}
    clearTimeout(timeout);lastFrame=Date.now();liveRetry=0;
    if(event.offline&&!session?.tenantChoices)offlineNodes=event.offline;
    if(session?.platformOnly){if(event.nodes&&activeView==='nodes')void loadNodes();renderInbox();return;}
    if(event.nodes&&activeView==='nodes')void loadNodes();
    if(event.inboxUnavailable||event.inbox)inboxUnavailable=!!event.inboxUnavailable;
    if(event.certificates)certificates=event.certificates;
    if(event.faults)taskFaults=event.faults;
    if(event.inbox){inboxItems=event.inbox;seenNotices=new Set(event.seen);}
    if(event.ready||event.offline||event.inboxUnavailable||event.certificates||event.faults||event.inbox)renderInbox();
    if(event.tasks||event.ready&&!session?.tenantChoices)taskDirty=true;
    flushLiveTasks();
 }
 try{
  if(session.webSocket&&window.WebSocket&&await openLiveSocket(request,receive))return;
  if(request.signal.aborted||!window.TextDecoderStream)return;
  const response=await fetch(realtimePath(),{credentials:'same-origin',signal:request.signal,
   headers:{'X-CSRF-Token':liveToken,Accept:'text/event-stream'}});
  if(!response.ok||!response.headers.get('content-type')?.startsWith('text/event-stream')){
   reauth=[401,403,409].includes(response.status);return;
  }
  const reader=response.body.pipeThrough(new TextDecoderStream()).getReader();
  let buffer='';
  while(liveRequest===request){
   const {done,value}=await reader.read();
   if(done||liveRequest!==request)break;
   const frames=(buffer+value).split('\n\n');buffer=frames.pop();
   for(const frame of frames){
    receive(JSON.parse(frame.slice(6)));
   }
  }
 }catch{
  // A broken stream falls back to authenticated snapshots until reconnect.
 }finally{
  clearTimeout(timeout);request.abort();
  if(liveRequest===request){
   liveRequest=null;lastFrame=0;
   nextRetry=Date.now()+Math.min(30000,1000*2**liveRetry++);
   if(reauth){inboxItems=[];offlineNodes=[];inboxUnavailable=false;certificates=[];taskFaults=[];void refresh();}
   renderInbox();
  }
 }
}
function flushLiveTasks(){
 if(session?.tenantChoices){
  if(tenantPage?.rows?.some(task=>task.lastCheck?.status==='PENDING'))taskDirty=true;
  if(!taskDirty||activeView!=='tenant'||document.hidden||!tenantPage?.id||tenantPage.loading||tenantPage.status==='pending')return;
  taskDirty=false;void loadTenantTasks(tenantPage);return;
 }
 if(!taskDirty||activeView!=='tasks'||document.hidden||busy!==null||taskLoading||accountMutations)return;
 taskDirty=false;void refresh(true);
}
setInterval(()=>{
 for(const clock of document.querySelectorAll('[data-replay-start]'))clock.textContent=replayElapsed(Number(clock.dataset.replayStart));
 if(tenantPage?.waiting?.size&&activeView==='tenant'&&!document.hidden&&!tenantPage.loading){
  taskDirty=false;void loadTenantTasks(tenantPage);
 }
 if(!realtimeSupported()){pollConsole();return;}
 if(lastFrame&&Date.now()-lastFrame>30000)liveRequest?.abort();
 if(!lastFrame&&Date.now()>=nextRetry)pollConsole();
 if(!liveRequest)syncRealtime();
 flushLiveTasks();
},3000);
document.addEventListener('visibilitychange',pollConsole);

let activitySession,lastActivitySent=0;
function observeBrowserActivity(event){
 if(!event.isTrusted||event.repeat||document.hidden||!session?.csrfToken)return;
 const now=performance.now(),token=session.csrfToken;
 if(activitySession===token&&now-lastActivitySent<10000)return;
 activitySession=token;lastActivitySent=now;
 api('/session/activity',{method:'POST'}).catch(()=>{});
}
document.addEventListener('pointerdown',observeBrowserActivity,{passive:true});
document.addEventListener('keydown',observeBrowserActivity);

$('import-task').onclick=()=>{if(can('TASK_CREATE'))$('import-file').click();};
$('import-file').addEventListener('change',async e=>{
 const file=e.target.files[0],generation=sessionGeneration;
 if(!file||!can('TASK_CREATE'))return;
 const current=()=>generation===sessionGeneration&&can('TASK_CREATE');
 try{
  if(file.size>512*1024)throw new Error(lang==='zh'?'配置文件不能超过 512 KiB':'Configuration exceeds 512 KiB');
  const placement=ownerSelection(),yaml=await file.text();
  if(!current())return;
  const body=JSON.stringify({yaml,...placement});
  const post=path=>api(path,{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},body});
  const dialog=text('dialog'),close=text('button',t('taskCancel'),'quiet'),mapping=text('section');
  const save=text('button',t('tenantImportConfirm'),'primary');
  save.disabled=true;
  mapping.append(text('p',t('pending')));
  const footer=text('div');footer.append(save);
  layoutDialog(dialog,text('h2',t('importTask')),close,[mapping],footer);
  dialog.dataset.importReview='true';
  close.onclick=()=>dialog.close();
  dialog.addEventListener('close',()=>dialog.remove(),{once:true});
  document.body.append(dialog);showManagedDialog(dialog);
  try{
   const review=await post('/tasks/preview-mapping');
   if(!current()||!dialog.open)return;
   renderMappingPreview(mapping,review);
   if(blocksImport(review))return;
  }catch(error){
   if(!current()||!dialog.open)return;
   mapping.replaceChildren(text('p',error.message,'error'));
  }
  save.disabled=false;
  save.onclick=async()=>{
   if(!current()||!dialog.open||save.disabled)return;
   save.disabled=true;dialog.close();
   try{
    const task=await post('/tasks');
    if(!current())return;
    selected=task.id||task.taskId;clearTaskPages();notifyPlacement(task);await refresh();
   }catch(error){if(current())notify(error.message);}
  };
 }catch(error){if(current())notify(error.message);}
 finally{e.target.value='';}
});
for(const [source,target] of [['task-auto-placement','create-auto-placement'],['create-auto-placement','task-auto-placement']]){
 $(source).onchange=()=>{$(target).checked=$(source).checked;renderOwners();};
}
$('task-owner').addEventListener('input',()=>{$('create-owner').value=$('task-owner').value;});$('create-owner').addEventListener('input',()=>{$('task-owner').value=$('create-owner').value;});$('owners-reload').onclick=()=>loadOwners('');$('owners-more').onclick=()=>{if(ownerNext)loadOwners(ownerNext);};$('tasks-first').onclick=()=>taskPage('first');$('tasks-previous').onclick=()=>taskPage('previous');$('tasks-next').onclick=()=>taskPage('next');

Object.assign(messages.zh,{TARGET_CONNECTION_RETRY:'目标连接暂不可用，保留断点并自动重试；无需手动恢复。'});
Object.assign(messages.en,{TARGET_CONNECTION_RETRY:'Destination connection is temporarily unavailable. Checkpoints are retained and retry is automatic.'});

Object.assign(messages.zh,{messageTopic:'专用 Topic',messageToken:'访问令牌（可选）'});
Object.assign(messages.en,{messageTopic:'Dedicated topic',messageToken:'Access token (optional)'});

Object.assign(messages.zh,{physicalResource:'物理 Topic / Stream',TRANSACTIONAL:'数据与断点在本目标事务中提交',AT_LEAST_ONCE_EVENTS:'确认后至少一次；下游需去重并确认业务完成'});
Object.assign(messages.en,{physicalResource:'Physical topic / stream',TRANSACTIONAL:'Data and checkpoint commit in this destination transaction',AT_LEAST_ONCE_EVENTS:'Confirmed at-least-once; downstream deduplication and business completion required'});







Object.assign(messages.zh,{ROLE_VIEWER:'只读查看',ROLE_OPERATOR:'任务运维',ROLE_ADMIN:'管理员',FORBIDDEN:'当前账号没有执行此操作的权限。',CONNECTION_QUERY_READ_ONLY:'当前账号对此连接只有只读权限。写入或修改结构的 SQL 已被拒绝。'});
Object.assign(messages.en,{ROLE_VIEWER:'Viewer',ROLE_OPERATOR:'Operator',ROLE_ADMIN:'Administrator',FORBIDDEN:'Your account does not have permission for this operation.',CONNECTION_QUERY_READ_ONLY:'Your account has read-only access to this connection. SQL that writes data or changes the schema was denied.'});

Object.assign(messages.zh,{SESSION_CHANGED:'登录状态已改变，已忽略旧请求。'});Object.assign(messages.en,{SESSION_CHANGED:'Session changed; the previous request was ignored.'});
Object.assign(messages.zh,{SESSION_REFRESH_REQUIRED:'权限已变更。正在刷新会话，请稍后重新操作。'});
Object.assign(messages.en,{SESSION_REFRESH_REQUIRED:'Your permissions changed. The session is refreshing. Try the action again shortly.'});

Object.assign(messages.zh,{REQUEST_IDENTITY_CHANGED:'该请求标识属于另一身份或角色，请刷新并使用新的请求标识。'});Object.assign(messages.en,{REQUEST_IDENTITY_CHANGED:'This request ID belongs to a different identity or role; refresh and use a new request ID.'});

Object.assign(messages.zh,{createdBy:'配置创建者'});Object.assign(messages.en,{createdBy:'Configuration created by'});



Object.assign(messages.zh,{PUBLICATION_TRANSPORT_UPGRADE_REQUIRES_PLAN:'已投递目标缺少原生确认回执，需要迁移或重建计划；不能清空回执后继续。',PUBLICATION_TRANSPORT_PROGRESS_CHANGED:'原生回执发生并发改变，请核验 Worker 租约和元数据。'});
Object.assign(messages.en,{PUBLICATION_TRANSPORT_UPGRADE_REQUIRES_PLAN:'An established destination lacks native confirmation receipts. A migration/rebuild plan is required; do not clear receipts to continue.',PUBLICATION_TRANSPORT_PROGRESS_CHANGED:'Native receipts changed concurrently; verify worker leases and metadata.'});




Object.assign(messages.zh,{VERSIONED_MATERIALIZATION:'版本化数据物化',UNCONFIRMED_IN_FLIGHT_MATERIALIZATION:'暂停不能撤回已进入目标的物化请求；业务接管前需要确认在途请求已结束。',operationDetails:'检查结果与操作详情',metadataSchema:'元数据 schema / database'});
Object.assign(messages.en,{VERSIONED_MATERIALIZATION:'Versioned materialization',UNCONFIRMED_IN_FLIGHT_MATERIALIZATION:'Pause cannot retract target requests already in flight; confirm quiescence before business takeover.',operationDetails:'Check results and operation details',metadataSchema:'Metadata schema / database'});

Object.assign(messages.zh,{targetHelp:'选择目标产品并逐库显式映射，可添加多个目标实例。版本和验收范围见能力目录；高级连接设置可导入 YAML。'});
Object.assign(messages.en,{targetHelp:'Select products and explicitly map each database; add independent destinations. See the capability catalog for versions and acceptance scope. Import YAML for advanced connection settings.'});

function workspaceSyncUsers(connection){
 const rows=tenantPage?.rows??latest?.tasks??[];
 return rows.filter(task=>{
  const pins=task.connectionBindings;
  return task.desired==='RUNNING'&&task.workerState==='RUNNING'&&pins&&
   [pins.source,pins.journal,...Object.values(pins.targets??{})].some(pin=>pin?.id===connection);
 }).slice(0,5).map(task=>task.id);
}
window.RivomeshConfiguration={text,renderTenant,workspaceSyncUsers,tenantTask:id=>tenantPage?.rows?.find(row=>row.id===id),
 refreshTenantTasks:()=>loadTenantTasks(tenantPage),tenantDisplayName,api,resourceApi,canReadAudit,tenantAdministrator,canOpenSqlWorkspace,workspaceWritesAvailable,publicPath,can,canControlTask,t,jdbcTargetProfile,supportsSqlReceiptRecovery,historicalTask,defaultTaskSource,legacyRelationalPeer,usesJdbcSourceFields,explain,notify,catalogSnapshot,connectorProductDetails,jdbcWorkspaceProfile,jdbcConsoleText,jdbcCaptureWizard,sourceObjectScope,defaultJdbcWorkspace,nativeSnapshot,nativeSnapshotUi,nativeSnapshotPeer,nativeLabel,dataSnapshot,providedMessageSource,providedDatabaseSource,providedJournal,refresh,accessChanged,saveAccountMutation,requestId,render,command,suggestedResourceId,canRestoreArchivedTask:()=>!globalTasks(),renderMappingPreview,renderTaskPlan,layoutDialog,showManagedDialog,catalogObjectIcon,catalogObjectKind,openPage:view,openSqlWorkspace:()=>{if(canOpenSqlWorkspace())view('query-workspace');},session:()=>session,reviewEvidence:(task,id)=>openFailureEvidence(task,id),tasks:()=>latest.tasks.map(task=>task.id),credential:signIn,passwordCredential:signInPassword,register:(zh,en)=>{Object.assign(messages.zh,zh);Object.assign(messages.en,en);},task:id=>latest.tasks.find(task=>task.id===id)};

Object.assign(messages.zh,{taskScope:"限定任务数",TASK_NOT_FOUND:"任务不存在或当前账号无权访问。"});
Object.assign(messages.en,{taskScope:"Granted tasks",TASK_NOT_FOUND:"Task unavailable or not granted to this account."});

Object.assign(messages.zh,{noGrantedTasks:"暂无可见任务"});
Object.assign(messages.en,{noGrantedTasks:"No granted pipelines"});


for(const {translations} of Object.values(legacyAnalyticalProfiles)){
 if(translations)for(const locale of ['zh','en'])Object.assign(messages[locale],translations[locale]);
}













Object.assign(messages.zh,{loginHelp:'输入访问令牌以建立短期安全会话，刷新页面可继续使用。',SESSION_LOGOUT_FAILED:'服务器未确认退出。请重试退出，或关闭页面并联系管理员撤销会话。',CSRF_REJECTED:'页面安全凭证已失效，请刷新后重试。',ORIGIN_REJECTED:'站点地址与会话安全配置不符，请管理员检查 publicOrigin 和 HTTPS 设置。',AUTHENTICATION_CONFLICT:'浏览器会话与 API 令牌属于不同账号，请先退出当前会话。',SESSION_CAPACITY_REACHED:'当前登录会话已达上限，请稍后重试或联系管理员。',BROWSER_SESSIONS_DISABLED:'此部署关闭了浏览器会话，请管理员启用 sessions.enabled。'});
Object.assign(messages.en,{loginHelp:'Enter an access token to establish a short-lived session that survives page reload.',SESSION_LOGOUT_FAILED:'The server did not confirm sign-out. Retry, or close the page and ask an administrator to revoke the session.',CSRF_REJECTED:'The page security credential is stale. Reload and retry.',ORIGIN_REJECTED:'The site address does not match session security settings. Check publicOrigin and HTTPS.',AUTHENTICATION_CONFLICT:'The browser session and API token belong to different accounts. Sign out first.',SESSION_CAPACITY_REACHED:'The session limit has been reached. Retry later or contact an administrator.',BROWSER_SESSIONS_DISABLED:'Browser sessions are disabled. Ask an administrator to enable sessions.enabled.'});

Object.assign(messages.zh,{SHARED_ACCESS_POLICY_MISMATCH:'共享会话策略不一致，请核对所有节点的期限、容量、Cookie及审计保留设置。',ACCOUNT_DIRECTORY_CAPACITY:'共享账号目录已达容量上限，请减少授权列表或联系管理员评估容量。'});
Object.assign(messages.en,{SHARED_ACCESS_POLICY_MISMATCH:'Shared session policies differ. Align expiry,capacity,cookies and audit retention across nodes.',ACCOUNT_DIRECTORY_CAPACITY:'The shared account directory reached its size limit. Reduce grant lists or review capacity.'});

Object.assign(messages.zh,{WORKER_ENVIRONMENT_DENIED:'任务不能引用管理令牌或共享控制库凭据，请使用任务专用的环境变量。'});
Object.assign(messages.en,{WORKER_ENVIRONMENT_DENIED:'Tasks cannot reference management tokens or control-store credentials. Use task-specific environment variables.'});

Object.assign(messages.zh,{failurePhase:'故障阶段',failedSequence:'失败事务序号',failurePhase_UNKNOWN:'未知（缺少可信阶段记录）',failurePhase_TARGET_ACTIVATE:'目标连接或元数据激活',failurePhase_JOURNAL_READ:'读取持久日志',failurePhase_NORMALIZE:'规范化源事务',failurePhase_PROJECT:'目标映射与历史表结构',failurePhase_RECONCILE:'核对目标提交与日志确认',failurePhase_TARGET_APPLY:'应用目标事务',failurePhase_JOURNAL_ACK:'持久化日志确认',recoveryHint_TARGET_ACTIVATE:'检查目标连接、权限及元数据。修复后恢复会重试原事务。',recoveryHint_TARGET_APPLY:'核对约束、类型和目标数据。修复后恢复会重试完整原事务。',recoveryHint_RECONCILE:'需要核对目标提交凭据与日志确认。恢复会先核对，不要手工推进位点。',recoveryHint_PROJECT:'检查映射和历史表结构；修改配置前先查看预览。恢复仍重试原事务。',recoveryHint_UNKNOWN:'先检查诊断及日志。恢复仅重试原事务，不会跳过数据。',FAILURE_DIAGNOSTIC_UNAVAILABLE:'阶段记录无法验证；请检查日志存储，不能据此批准跳过或补偿。'});
Object.assign(messages.en,{failurePhase:'Failure phase',failedSequence:'Failed transaction sequence',failurePhase_UNKNOWN:'Unknown (no trusted phase record)',failurePhase_TARGET_ACTIVATE:'Destination connection or metadata activation',failurePhase_JOURNAL_READ:'Durable journal read',failurePhase_NORMALIZE:'Source transaction normalization',failurePhase_PROJECT:'Destination mapping and historical schema',failurePhase_RECONCILE:'Destination commit and journal ACK reconciliation',failurePhase_TARGET_APPLY:'Destination transaction apply',failurePhase_JOURNAL_ACK:'Durable journal acknowledgement',recoveryHint_TARGET_ACTIVATE:'Check destination connectivity,permissions and metadata. Resume retries the original transaction.',recoveryHint_TARGET_APPLY:'Check constraints,types and destination data. Resume retries the complete original transaction.',recoveryHint_RECONCILE:'Destination receipts and journal ACKs require reconciliation. Resume checks them first; do not advance positions manually.',recoveryHint_PROJECT:'Check mappings and historical schemas; preview configuration edits first. Resume still retries the original transaction.',recoveryHint_UNKNOWN:'Inspect diagnostics and logs first. Resume only retries the original transaction; it does not skip data.',FAILURE_DIAGNOSTIC_UNAVAILABLE:'The phase record could not be verified. Check journal storage; this cannot authorize skip or compensation.'});

Object.assign(messages.zh,{failurePhase_TARGET_PREPARE:'目标表结构准备',failurePhase_TARGET_SNAPSHOT:'目标全量快照投递',recoveryHint_TARGET_PREPARE:'检查目标建表权限、既有表结构和索引。修复后恢复会继续准备，不会跳过增量事务。',recoveryHint_TARGET_SNAPSHOT:'检查快照写入约束和目标状态。修复后恢复会核对快照分块断点，不会直接推进增量位点。'});
Object.assign(messages.en,{failurePhase_TARGET_PREPARE:'Destination schema preparation',failurePhase_TARGET_SNAPSHOT:'Destination snapshot delivery',recoveryHint_TARGET_PREPARE:'Check DDL permissions,existing schemas and indexes. Resume retries preparation; it does not skip incremental transactions.',recoveryHint_TARGET_SNAPSHOT:'Check snapshot write constraints and destination state. Resume reconciles snapshot part checkpoints; it does not advance incremental positions.'});

function closeFailureEvidence(){failureTicket++;if(failureDialog){const events=failureDialog.querySelector('.failure-event-list');if(events){events._failureEvents=null;events.replaceChildren();}failureDialog.close();failureDialog.replaceChildren();failureDialog.remove();failureDialog=null;}}
function failureLabel(tag,key){const element=text(tag,t(key));element.dataset.failureLabel=key;return element;}
function renderFailureActions(card,task,sub,pending){
 if(!tenantAdministrator()&&!can('TASK_CONFIG'))return;
 window.RivomeshRecovery?.renderSkipHint(card,task,sub);
 if(!session?.recoveryReview){card.append(text('p',t('failureReviewUnavailable'),'subtle'));return;}
 const review=text('button',t('createFailureEvidence'),'quiet');review.disabled=pending||['TARGET_PREPARE','TARGET_SNAPSHOT'].includes(sub.failurePhase);review.onclick=()=>tenantAdministrator()?runTenantAction(tenantPage,task,'FAILURE_REVIEW',review.textContent+' · '+sub.id,sub):command(task,'FAILURE_REVIEW',sub);card.append(review);
}
async function openFailureEvidence(task,id){
 closeFailureEvidence();const ticket=++failureTicket,dialog=document.createElement('dialog');failureDialog=dialog;dialog.className='failure-review-dialog';dialog.setAttribute('aria-label',t('viewFailureEvidence'));const heading=failureLabel('h2','viewFailureEvidence'),close=failureLabel('button','closeFailureEvidence'),content=text('div',t('loading'));close.onclick=closeFailureEvidence;dialog.addEventListener('cancel',event=>{event.preventDefault();closeFailureEvidence();});layoutDialog(dialog,heading,close,[content]);document.body.append(dialog);showManagedDialog(dialog);
 const current=()=>ticket===failureTicket&&dialog.isConnected;
 try{
  const base='/tasks/'+encodeURIComponent(task.id)+'/failure-evidence/'+encodeURIComponent(id),summary=await resourceApi(base);if(!current())return;
  if(summary.id!==id||!/^[0-9a-f]{64}$/.test(summary.hash||''))throw new Error(t('FAILURE_EVIDENCE_CONTENT_CHANGED'));
  content.replaceChildren(failureLabel('p','failureEvidenceReadOnly'),text('pre',JSON.stringify(summary,null,2)));renderFailureCheckpoint(content,task,id,summary.hash,summary);const controls=text('div','','detail-actions'),raw=failureLabel('button','rawFailureEvents'),normalized=failureLabel('button','normalizedFailureEvents'),previous=failureLabel('button','previousFailureEvents'),next=failureLabel('button','nextFailureEvents'),rows=text('div','','failure-event-list'),range=text('p','','subtle');controls.append(raw,normalized,previous,next);content.append(controls,range,rows);previous.disabled=true;next.disabled=true;normalized.disabled=summary.normalizedEvents==null;let view='RAW',from=0,nextFrom=null,history=[],pageGeneration=0;
  const page=async(selected,start,back=false)=>{
   const generation=++pageGeneration;raw.disabled=true;normalized.disabled=true;previous.disabled=true;next.disabled=true;rows.textContent=t('loading');
   try{const response=await resourceApi(base+'/events',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({view:selected,from:start,limit:20})});if(!current()||generation!==pageGeneration)return;if(response.id!==id||response.hash!==summary.hash)throw new Error(t('FAILURE_EVIDENCE_CONTENT_CHANGED'));
    if(selected!==view){history=[];}else if(back){history.pop();}else if(start!==from){history.push(from);}view=selected;from=start;nextFrom=Number.isSafeInteger(response.next)&&response.next>from?response.next:null;renderFailureEvents(rows,response.events||[]);range.textContent=((response.events||[]).length?from+1:0)+' / '+Number(response.total||0);
   }catch(error){if(current()&&generation===pageGeneration)rows.textContent=error.message;}
   finally{if(current()&&generation===pageGeneration){raw.disabled=false;normalized.disabled=summary.normalizedEvents==null;previous.disabled=!history.length;next.disabled=nextFrom==null;}}
  };
  raw.onclick=()=>{history=[];from=0;page('RAW',0);};normalized.onclick=()=>{history=[];from=0;page('NORMALIZED',0);};previous.onclick=()=>{if(history.length)page(view,history[history.length-1],true);};next.onclick=()=>{if(nextFrom!=null)page(view,nextFrom);};
 }catch(error){if(current())content.textContent=error.message;}
}
Object.assign(messages.zh,{createFailureEvidence:'保存事务审阅证据',viewFailureEvidence:'查看事务证据',closeFailureEvidence:'关闭审阅',rawFailureEvents:'显示原始事件',normalizedFailureEvents:'显示规范化事件',previousFailureEvents:'上一页事件',nextFailureEvents:'下一页事件',failureEvidenceReadOnly:'这是已保存的历史观察。查看事件不会跳过、补偿或恢复任务，也不能据此判断目标是否已提交。',failureReviewUnavailable:'此部署尚未启用事务审阅，请联系管理员。',failure_review:'事务审阅',FAILURE_EVIDENCE_READY:'事务证据已保存，可以打开审阅。',FAILURE_REVIEW_DISABLED:'此集群尚未启用事务审阅。',FAILURE_REVIEW_REQUIRES_PAUSED:'请先定位已暂停的目标及其错误版本。',FAILURE_REVIEW_REQUIRES_INCREMENTAL_FAILURE:'结构准备或全量快照失败不能作为增量事务审阅。',FAILURE_TRANSACTION_UNAVAILABLE:'目前没有可审阅的完整增量事务。',FAILURE_EVIDENCE_CONTENT_CHANGED:'证据内容无法验证，请检查原执行节点的证据目录。',FAILURE_EVIDENCE_CAPACITY:'证据目录已满，旧证据已保留。请管理员检查容量。',FAILURE_EVIDENCE_EVENT_TOO_LARGE:'单个事件超过本页读取限额，未返回截断镜像。',FAILURE_EVIDENCE_NOT_NORMALIZED:'此事务尚无已保存的规范化内容。'});
Object.assign(messages.en,{createFailureEvidence:'Retain transaction evidence',viewFailureEvidence:'Review transaction evidence',closeFailureEvidence:'Close review',rawFailureEvents:'Show raw events',normalizedFailureEvents:'Show normalized events',previousFailureEvents:'Previous events',nextFailureEvents:'Next events',failureEvidenceReadOnly:'This is a retained historical observation. Reading events does not skip,compensate or resume and cannot establish destination commit status.',failureReviewUnavailable:'Transaction review is not enabled for this deployment. Contact an administrator.',failure_review:'Transaction review',FAILURE_EVIDENCE_READY:'Transaction evidence is retained and ready to review.',FAILURE_REVIEW_DISABLED:'Transaction review is not enabled for this cluster.',FAILURE_REVIEW_REQUIRES_PAUSED:'Select a paused destination and its error generation.',FAILURE_REVIEW_REQUIRES_INCREMENTAL_FAILURE:'Preparation or snapshot faults cannot be reviewed as incremental transactions.',FAILURE_TRANSACTION_UNAVAILABLE:'No complete incremental transaction is currently available for review.',FAILURE_EVIDENCE_CONTENT_CHANGED:'Evidence verification failed. Check the original execution node evidence directory.',FAILURE_EVIDENCE_CAPACITY:'Evidence storage is full. Existing records were preserved;ask an administrator to review capacity.',FAILURE_EVIDENCE_EVENT_TOO_LARGE:'One event exceeds the page budget. No truncated image was returned.',FAILURE_EVIDENCE_NOT_NORMALIZED:'This transaction has no retained normalized content.'});

function renderFailureCheckpoint(root,task,id,hash,summary){
 const operation=(task.operations||[]).find(op=>op.failureEvidenceId===id&&op.status==='SUCCEEDED'),result=operation?.result,observation=result?.checkpointObservation,section=text('section','','failure-checkpoint');section.append(failureLabel('h3','failureCheckpointTitle'),failureLabel('p','failureCheckpointHistorical'));
 if(observation){
  if(observation.evidenceId!==id||observation.evidenceHash!==hash||!['CHECKPOINT_NOT_ADVANCED','COMMITTED_UNACKNOWLEDGED'].includes(observation.verdict)){section.append(failureLabel('p','FAILURE_EVIDENCE_CONTENT_CHANGED'));}
  else{section.append(failureLabel('p','checkpoint_'+observation.verdict),text('pre',JSON.stringify(observation,null,2)));if(observation.targetFenceRequired)section.append(failureLabel('p','failureCheckpointNeedsFence'));renderCommitConfirmation(section,task,observation);window.RivomeshRecovery?.renderSkipApproval(section,task,id,hash,summary,observation,closeFailureEvidence);window.RivomeshRecovery?.renderCompensationPreview(section,task,id,hash,summary,observation,closeFailureEvidence);window.RivomeshRecovery?.renderCorrection(section,task,id,hash,summary,observation,closeFailureEvidence);}
 }else{
  section.append(failureLabel('p','failureCheckpointUnavailable'));
  if(result?.checkpointProblem)section.append(text('code',String(result.checkpointProblem)));
  window.RivomeshRecovery?.renderSkipApproval(section,task,id,hash,summary,undefined,closeFailureEvidence);
 }
 root.append(section);
}
Object.assign(messages.zh,{failureCheckpointTitle:'目标断点核对',failureCheckpointHistorical:'以下为保存事务证据时的观察，不代表当前状态，也不是跳过或补偿授权。重新保存事务证据可重新核对。',checkpoint_CHECKPOINT_NOT_ADVANCED:'目标原生断点未前进。此结果不能证明业务数据不存在。',checkpoint_COMMITTED_UNACKNOWLEDGED:'目标已提交该事务，日志尚未确认。应先恢复确认，不能当作未应用事务跳过或再次补偿。',failureCheckpointNeedsFence:'目标 epoch 落后，后续写操作前必须先完成围栏。',failureCheckpointUnavailable:'本次没有可用的断点核对结果。目标可能不支持核对、日志已经变化，或执行节点版本较旧。'});
Object.assign(messages.en,{failureCheckpointTitle:'Destination checkpoint comparison',failureCheckpointHistorical:'This observation was made while retaining evidence. It is not current status or skip/compensation approval. Retain new evidence to compare again.',checkpoint_CHECKPOINT_NOT_ADVANCED:'The native destination checkpoint has not advanced. This does not prove business data is absent.',checkpoint_COMMITTED_UNACKNOWLEDGED:'The destination committed this transaction but the journal has not acknowledged it. Reconcile acknowledgment before any skip or compensation.',failureCheckpointNeedsFence:'The destination epoch lags. Fence it before a later mutation.',failureCheckpointUnavailable:'No checkpoint comparison is available. The target may be unsupported, the journal may have changed, or the execution member may use an older version.'});

function renderCommitConfirmation(root,task,observation){
 if(!session?.recoveryCommit||!tenantAdministrator()&&!can('TASK_CONFIG')||observation.verdict!=='COMMITTED_UNACKNOWLEDGED')return;
 const sub=task.status?.subscriptions?.find(item=>item.id===observation.subscriptionId);
 if(task.desired!=='PAUSED'||task.status?.run_state!=='PAUSED'||task.status?.epoch!==observation.journalEpoch||sub?.state!=='PAUSED'||sub?.errorGeneration!==observation.errorGeneration||sub?.acknowledged!==observation.acknowledged||observation.targetFenceRequired){root.append(failureLabel('p','failureCommitPauseFirst'));return;}
 const reason=document.createElement('textarea');reason.maxLength=1000;reason.rows=3;reason.setAttribute('aria-label',t('failureCommitReason'));const label=text('label');label.append(failureLabel('span','failureCommitReason'),reason);const approval=document.createElement('input');approval.type='checkbox';const acknowledgment=text('label');acknowledgment.append(approval,failureLabel('span','failureCommitApproval'));const button=failureLabel('button','confirmCommittedTransaction');button.disabled=true;const update=()=>button.disabled=!approval.checked||reason.value.trim().length<8;reason.oninput=update;approval.onchange=update;
 button.onclick=async()=>{if(button.disabled)return;button.disabled=true;try{await resourceApi('/tasks/'+encodeURIComponent(task.id)+'/actions',{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},body:JSON.stringify({action:'CONFIRM_COMMIT',expectedRevision:task.revision,errorCount:observation.errorGeneration,subscriptionId:observation.subscriptionId,commit:{evidenceId:observation.evidenceId,evidenceHash:observation.evidenceHash,reason:reason.value}})});closeFailureEvidence();notify(t('accepted'));await (tenantAdministrator()?loadTenantTasks(tenantPage):refresh());}catch(error){notify(error.message);update();}};
 root.append(failureLabel('p','failureCommitLeavesPaused'),label,acknowledgment,button);
}
Object.assign(messages.zh,{failureCommitPauseFirst:'请先暂停整个任务、确认目标围栏，并重新保存事务证据。当前观察或暂停状态不满足确认条件。',failureCommitReason:'确认原因（至少8个字符）',failureCommitApproval:'我已核对事务和目标提交结果，确认仅恢复这一事务的日志确认。',confirmCommittedTransaction:'确认已提交事务',failureCommitLeavesPaused:'此操作只确认已提交事务的日志 ACK，保持任务和目标暂停。不会重写业务行，也不会跳过未提交事务。',confirm_commit:'确认已提交事务',FAILURE_ACK_CONFIRMED:'已恢复该事务的日志确认；任务和目标保持暂停。',FAILURE_ACK_DISABLED:'集群尚未启用人工提交确认。',FAILURE_ACK_REQUIRES_PIPELINE_PAUSED:'请先暂停整个任务并保存新证据。',FAILURE_ACK_TARGET_FENCE_REQUIRED:'请重试暂停流程以确认目标围栏，再保存新证据。',FAILURE_ACK_COMMIT_NOT_PROVEN:'目标提交内容无法证明与证据一致，已拒绝推进 ACK。'});
Object.assign(messages.en,{failureCommitPauseFirst:'Pause the whole task,confirm destination fencing,and retain fresh evidence. The current observation or pause state cannot authorize confirmation.',failureCommitReason:'Confirmation reason (at least 8 characters)',failureCommitApproval:'I reviewed the transaction and destination commit,and confirm restoring only this transaction acknowledgment.',confirmCommittedTransaction:'Confirm committed transaction',failureCommitLeavesPaused:'Only restore journal ACK for this proven commit. Keep the task and destination paused;do not rewrite rows or skip an uncommitted transaction.',confirm_commit:'Confirm committed transaction',FAILURE_ACK_CONFIRMED:'Journal acknowledgment restored;task and destination remain paused.',FAILURE_ACK_DISABLED:'Manual commit confirmation is not enabled for this cluster.',FAILURE_ACK_REQUIRES_PIPELINE_PAUSED:'Pause the whole task and retain fresh evidence first.',FAILURE_ACK_TARGET_FENCE_REQUIRED:'Retry pause to confirm destination fencing,then retain fresh evidence.',FAILURE_ACK_COMMIT_NOT_PROVEN:'The destination commit does not match the evidence. ACK was not advanced.'});

function renderFailureEvents(root,events){
 root._failureEvents=events;root.replaceChildren();if(!events.length){root.append(text('p',t('noFailureEvents'),'subtle'));return;}
 const cell=(image,index)=>image==null?t('imageNotApplicable'):!image[index]?.present?t('imageNotProvided'):image[index].value===null?'SQL NULL':String(image[index].value);
 for(const item of events){const event=item.event||{},article=text('article'),heading=text('h3',String(Number(item.ordinal||0)+1)+' · '+(item.table||event.tableId||'')+' · '+t('failureOperation_'+event.operation));article.append(heading,text('p',String(event.eventId||''),'subtle'));
  if(Array.isArray(item.columns)&&item.columns.length){const table=text('table'),header=text('tr');for(const key of ['failureColumn','failureType','failureBefore','failureAfter'])header.append(text('th',t(key)));table.append(header);item.columns.forEach((column,index)=>{const row=text('tr');row.append(text('td',column.name+(column.generationKind?' · '+column.generationKind:'')),text('td',column.sourceType||column.type+(column.type==='DECIMAL'&&column.precision?'('+column.precision+','+column.scale+')':'')),text('td',cell(event.before,index)),text('td',cell(event.after,index)));table.append(row);});article.append(table);}
  const detail=text('details');detail.append(text('summary',t('failureRawDetails')),text('pre',JSON.stringify(item,null,2)));article.append(detail);root.append(article);
 }
}
Object.assign(messages.zh,{failureColumn:'源列',failureType:'类型',failureBefore:'前镜像',failureAfter:'后镜像',imageNotApplicable:'不适用',imageNotProvided:'未提供',noFailureEvents:'本页没有事件',failureRawDetails:'原始事件详情',failureOperation_INSERT:'插入',failureOperation_UPDATE:'更新',failureOperation_DELETE:'删除',failureOperation_SNAPSHOT:'全量行',failureOperation_DDL:'结构事件',failureOperation_BARRIER:'屏障'});
Object.assign(messages.en,{failureColumn:'Source column',failureType:'Type',failureBefore:'Before image',failureAfter:'After image',imageNotApplicable:'Not applicable',imageNotProvided:'Not provided',noFailureEvents:'No events on this page',failureRawDetails:'Raw event details',failureOperation_INSERT:'Insert',failureOperation_UPDATE:'Update',failureOperation_DELETE:'Delete',failureOperation_SNAPSHOT:'Snapshot row',failureOperation_DDL:'Schema event',failureOperation_BARRIER:'Barrier'});

Object.assign(messages.zh,{safeCoveredSequence:'安全覆盖序号（含显式跳过）',contiguousAppliedSequence:'连续已应用序号（遇跳过停止）',contiguousDeliveredSequence:'连续未跳过投递序号',firstSkippedSequence:'首次显式跳过序号',progress_KEY_VALUE_COMMITTED:'键值已提交',progress_DOCUMENT_COMMITTED:'目标文档已提交',progress_SQL_COMMITTED:'SQL目标已提交；共同点核验不会改写原事务为已应用。',progress_BROKER_ACCEPTED:'Broker已确认接收，不代表下游消费者已完成处理。',progress_MATERIALIZER_ACKNOWLEDGED:'物化协议已确认，不代表所有副本已对外可见。'});
Object.assign(messages.en,{safeCoveredSequence:'Safe coverage (includes explicit skips)',contiguousAppliedSequence:'Contiguous applied sequence (stops before a skip)',contiguousDeliveredSequence:'Contiguous delivery without skips',firstSkippedSequence:'First explicitly skipped sequence',progress_KEY_VALUE_COMMITTED:'Key-value entries committed',progress_DOCUMENT_COMMITTED:'Destination documents committed',progress_SQL_COMMITTED:'SQL destination committed;common-cut verification does not relabel the original transaction as applied.',progress_BROKER_ACCEPTED:'Broker acknowledged receipt,not downstream consumer completion.',progress_MATERIALIZER_ACKNOWLEDGED:'Materialization protocol acknowledged,not proof of visibility on every replica.'});











Object.assign(messages.zh,{
 accountExternalIssuer:'签发方（issuer）',
 accountsTitle:'账号与授权',
 'query-workspace': '数据工作区',
 tenantSettings:'租户设置',
 tenantStatus:'状态',
 sessionEffective:'当前登录策略',
 sessionRememberOn:'记住浏览器已开启',
 sessionRememberOff:'记住浏览器已关闭',
 oidcEligibility:'组织登录配置需要托管账号、浏览器会话和已配置的控制台地址。',
 oidcDeploymentEnabled:'当前组织登录由部署配置启用。',
 oidcMissingRequirements:'页面配置还需要',
 auditTitle:'安全审计',
 dataWorkspaceButton:'数据查询',
 sqlNoMatchingConnections:'没有匹配的数据库连接。',
 sqlSearchConnections:'搜索已保存的连接',
 configuration:'配置和历史',
 CONFIG_PROJECTION_PENDING:'配置已提交，任务文件投影等待修复；请检查持久目录空间与权限。',
 configurationExport:'导出 V1 YAML',
 configurationAddDestination:'新增目标',
 configurationReviewRoutes:'调整表路由',
 configurationRevisionReview:'连接修订'
});
Object.assign(messages.en,{
 accountExternalIssuer:'Issuer',
 accountsTitle:'Accounts and grants',
 'query-workspace': 'Data workspace',
 tenantSettings:'Tenant settings',
 tenantStatus:'Status',
 sessionEffective:'Effective sign-in policy',
 sessionRememberOn:'Remember browser is on',
 sessionRememberOff:'Remember browser is off',
 oidcEligibility:'Organization sign-in settings require managed accounts, browser sessions and a configured console origin.',
 oidcDeploymentEnabled:'Organization sign-in is enabled by deployment configuration.',
 oidcMissingRequirements:'Required for console configuration',
 auditTitle:'Security audit',
 dataWorkspaceButton:'Data query',
 sqlNoMatchingConnections:'No database connections match.',
 sqlSearchConnections:'Search saved connections',
 configuration:'Configuration & history',
 CONFIG_PROJECTION_PENDING:'Configuration committed; file projections need repair. Check persistent storage space and permissions.',
 configurationExport:'Export V1 YAML',
 configurationAddDestination:'Add destination',
 configurationReviewRoutes:'Change table routing',
 configurationRevisionReview:'Connection revisions'
});

let moduleRequest=0;
function cancelModuleRequest(){
 moduleRequest++;
 const status=$('module-status');
 status.hidden=true;
 status.replaceChildren();
}
function installDeferredModules(){
 const downloads=new Map();
 const searchView=async()=>{
   if(!window.RivomeshSearchView)await load('workspace-search');
   return window.RivomeshSearchView;
 };
 window.RivomeshWorkspaceViews=new Map([
  ['ELASTICSEARCH',searchView],['OPENSEARCH',searchView],
  ['MONGODB',async()=>{
   if(!window.RivomeshDocumentView)await load('workspace-document');
   return window.RivomeshDocumentView;
  }],
  ['REDIS',async()=>{
   if(!window.RivomeshKeyValueView)await load('workspace-key-value');
   return window.RivomeshKeyValueView;
  }]
 ]);
 window.RivomeshLoadDraftView=()=>load('workspace-drafts');
 window.RivomeshLoadJsonView=()=>load('workspace-json');
 function load(name){
  if(!downloads.has(name)){
   const script=document.createElement('script');
   script.src=$('module-'+name).href;
   script.async=false;
   const ready=new Promise((resolve,reject)=>{
    script.onload=resolve;
    script.onerror=()=>{downloads.delete(name);script.remove();reject(new Error(name));};
   });
   downloads.set(name,ready);
   document.head.append(script);
  }
  return downloads.get(name);
 }
 const status=$('module-status');
 async function activate(name,action){
  const request=++moduleRequest,generation=sessionGeneration,page=tenantPage;
  const current=()=>{
   if(request!==moduleRequest)return false;
   if(generation===sessionGeneration&&page===tenantPage)return true;
   cancelModuleRequest();
   return false;
  };
  status.hidden=false;
  status.textContent=t('pending');
  try{
   if(name==='sql-workspace')await load('sql-editor');
   await load(name);
  }catch{
   if(!current())return;
   const retry=document.createElement('button');
   retry.textContent=lang==='zh'?'模块加载失败，点击重试':'Module failed to load. Retry';
   retry.onclick=()=>{if(current())activate(name,action);};
   status.replaceChildren(retry);
   return;
  }
  if(!current())return;
  cancelModuleRequest();
  return action();
 }
 const noop=()=>{};
 if(!window.RivomeshAccounts){
  const renderNav=()=>{
   $('accounts-nav').textContent=t('accountsTitle');
   $('accounts-nav').disabled=!can('ACCOUNT_ADMIN')&&!can('ACCOUNT_MEMBERSHIP_MANAGE');
   $('tenant-settings-nav').textContent=t('tenantSettings');
   $('tenant-settings-nav').classList.toggle('hidden',!session?.managedTenants?.some(row=>
    !session.tenantChoices||row.id===$('tenant-select').value));
  };
  const open=()=>activate('accounts',()=>window.RivomeshAccounts.open());
  $('accounts-nav').onclick=open;
  $('tenant-settings-nav').onclick=()=>activate('accounts',()=>$('tenant-settings-nav').click());
  window.RivomeshAccounts={render:renderNav,translate:renderNav,open,close:noop,closeTenantSettings:noop,savingTenant:()=>false};
 }
 if(!window.RivomeshAudit){
  const renderNav=()=>{
   $('audit-nav').textContent=t('auditTitle');
   $('audit-nav').disabled=!canReadAudit();
  };
  const open=()=>activate('audit',()=>window.RivomeshAudit.open());
  $('audit-nav').onclick=open;
  window.RivomeshAudit={render:renderNav,translate:renderNav,open,close:noop,refresh:noop};
 }
 if(!window.RivomeshEditor){
  const invoke=method=>(...args)=>activate('configuration-editor',()=>window.RivomeshEditor[method](...args));
  window.RivomeshEditor={open:invoke('open'),downloadSaved:invoke('downloadSaved'),translate:noop,close:noop,refreshState:noop};
 }
 if(!window.RivomeshSqlWorkspace){
  window.RivomeshSqlWorkspace={
   open:entry=>activate('sql-workspace',()=>window.RivomeshSqlWorkspace.open(entry)),
   setVisible:visible=>{if(visible)activate('sql-workspace',()=>window.RivomeshSqlWorkspace.setVisible(canOpenWorkspace()));},
   render:noop,clear:noop,currentDraft:noop,restoreDraft:noop
  };
 }
}

document.addEventListener('DOMContentLoaded',()=>{
 if(window.rivomeshStartupFailed)return;
 installDeferredModules();
 translate();
 restoreSession();
},{once:true});

Object.assign(messages.zh,{
 wizardSelectedSourceDatabases:'源数据库',wizardWholeSourceDatabase:'整个数据库',
 wizardSourceDatabase:'源数据库',
 jdbcOutboxRequirements:'增量需选择一个有主键的表，并在业务事务中维护变更表。未记录的写入不会同步。',
 catalogSnapshotRequirements:'从连接目录选择整个业务库或指定表。该源端使用仅全量模式。',
 wizardJournalStorageHelp:'分析目标可搭配本地日志或独立事务数据库。目标回执保存在目标端。',
 DB2_SDK_READER_REQUIRED:'请启用 Db2 SDK 容器或配置本机读取器。',
 DB2_SDK_UNAVAILABLE:'无法访问 Db2 SDK 服务，请检查容器健康状态及共享套接字。',
 DB2_SDK_RUNTIME:'Db2 客户端初始化失败，请检查 SDK 安装。',
 DB2_SDK_CONNECT:'Db2 SDK 连接失败，请检查服务地址、账号及 TLS 配置。',
 DB2_SDK_ACCESS:'请检查 Db2 账号的日志读取和系统目录权限。',
 DB2_SDK_LOG:'Db2 日志读取失败，请检查归档配置及日志保留范围。',
 DB2_SDK_CAPTURE_REQUIRED:'请确认表存在，并已开启 DATA CAPTURE CHANGES。',
 DB2_SDK_VERSION:'请核对 Db2 LUW 版本，当前适配 11.5.9。',
 DB2_SDK_TIMEOUT:'Db2 SDK 读取超时。',
 DB2_SDK_PAGE_INVALID:'Db2 日志内容或位点不匹配，已停止读取。',
 CATALOG_CHANGE_TABLE_REQUIRED:'增量同步请选择单库单表，并配置同事务变更表。',
 CATALOG_SOURCE_SNAPSHOT_ONLY:'请选择仅全量模式。',
 CATALOG_SOURCE_SCOPE_UNAVAILABLE:'请核对业务库、选中的表及源端账号的读取权限。',
 CATALOG_SOURCE_TABLE_ENGINE_UNSUPPORTED:'源表引擎不在全量支持范围内。请在源端按表选择可读取的表。',
 CATALOG_SOURCE_IDENTITY_CHANGED:'连接后端和全量快照记录的后端不同。请核对源端地址后重试。'
});
Object.assign(messages.en,{
 wizardSelectedSourceDatabases:'Source databases',wizardWholeSourceDatabase:'Whole database',
 wizardSourceDatabase:'Source database',
 jdbcOutboxRequirements:'Incremental sync requires one primary-key table and a transactional outbox. Unlogged writes are not captured.',
 catalogSnapshotRequirements:'Select whole business databases or individual tables from the saved connection. This source supports full loads.',
 wizardJournalStorageHelp:'Use local storage or a separate transactional database for analytical tasks. Destination receipts stay on the destination.',
 DB2_SDK_READER_REQUIRED:'Enable the Db2 SDK service or configure a local reader.',
 DB2_SDK_UNAVAILABLE:'Check the Db2 SDK service health and shared socket.',
 DB2_SDK_RUNTIME:'Db2 client initialization failed. Check the SDK installation.',
 DB2_SDK_CONNECT:'Check the Db2 SDK endpoint, credentials and TLS settings.',
 DB2_SDK_ACCESS:'Check the Db2 log and catalog permissions.',
 DB2_SDK_LOG:'Check Db2 archive configuration and log retention.',
 DB2_SDK_CAPTURE_REQUIRED:'Check that the table exists and has DATA CAPTURE CHANGES enabled.',
 DB2_SDK_VERSION:'Check the Db2 LUW version. The reader targets 11.5.9.',
 DB2_SDK_TIMEOUT:'The Db2 SDK read timed out.',
 DB2_SDK_PAGE_INVALID:'Db2 log content or position mismatch. Capture stopped.',
 CATALOG_CHANGE_TABLE_REQUIRED:'Select one table in one database and configure a transactional outbox.',
 CATALOG_SOURCE_SNAPSHOT_ONLY:'Select snapshot only.',
 CATALOG_SOURCE_SCOPE_UNAVAILABLE:'Check the databases, selected tables, and source read permissions.',
 CATALOG_SOURCE_TABLE_ENGINE_UNSUPPORTED:'The table engine is unavailable for full loads. Select supported source tables.',
 CATALOG_SOURCE_IDENTITY_CHANGED:'The source endpoint reached a different server than the recorded snapshot. Check the endpoint before retrying.'
});
