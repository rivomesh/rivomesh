(()=>{
'use strict';
const bridge=window.RivomeshConfiguration;if(!bridge)return;
const legacyJdbcProfiles=window.RivomeshLegacyJdbcProfiles||{};
const defaultJdbcWorkspace=bridge.defaultJdbcWorkspace??Object.keys(legacyJdbcProfiles).find(product=>legacyJdbcProfiles[product].workspace?.reviewedTransactions);
const defaultTaskSource=Object.keys(legacyJdbcProfiles).find(product=>legacyJdbcProfiles[product].defaultTaskSource);
const historicalTask=product=>legacyJdbcProfiles[product]?.historicalTask;
const supportsSqlReceiptRecovery=product=>Boolean(historicalTask(product)?.receiptRecovery||product===defaultJdbcWorkspace);
const tenantEditor=()=>Boolean(bridge.tenantAdministrator?.());
const can=permission=>permission==='TASK_CONFIG'&&tenantEditor()||bridge.can(permission);
const canManageBindings=()=>tenantEditor()||can('ACCOUNT_ADMIN');
const refresh=()=>tenantEditor()?bridge.refreshTenantTasks():bridge.refresh();
function api(path,options){
 if(!tenantEditor())return bridge.api(path,options);
 return bridge.resourceApi(path.replace(/^\/v1\//,'/').replace(/\/configuration\/export$/,'/configuration')
  .replace(/\/configuration\/history(?:\?cursor=(.*))?$/,(_,cursor)=>'/configuration'+(cursor?'?after='+cursor:''))
  .replace(/\/configuration\/restore(\/validate)?$/,(_,validate)=>'/configuration'+(validate||'')),
  options&&path.endsWith('/restore')?{...options,method:'PUT'}:options);
}
const {t,explain,notify,requestId}=bridge,$=id=>document.getElementById(id),dialog=$('configuration-dialog');
bridge.register({configurationHistory:'已提交版本',previewConfiguration:'预览变化',saveConfiguration:'保存新版本',restoreConfiguration:'恢复为此版本',previewRestore:'查看恢复差异',moreVersions:'更多版本',reloadConfiguration:'放弃修改并重读',advancedConfiguration:'高级 JSON 配置',advancedConfigurationHelp:'保留凭据引用即可沿用原值。映射和日志位置等语义变化需要迁移；你本次输入的新凭据在高级配置中可见。',configurationSource:'源连接',configurationTarget:'目标连接',configurationUsername:'用户名',configurationPassword:'密码',configurationToken:'访问令牌',keepCredential:'保留当前值',replaceCredential:'替换',clearCredential:'清空',configurationChunk:'全量分块行数',configurationPoll:'增量轮询间隔（毫秒）',configurationRetry:'重试间隔（毫秒）',configurationReady:'此任务已停止或暂停，可保存配置；原同步断点保留。',configurationRunning:'可以查看和准备修改；保存前请先停止本地任务或完成暂停。',configurationSaved:'配置已提交。检查连接后再显式启动或恢复。',configurationRatisQueued:'配置变更正在等待所属节点应用。可在节点目录查询命令回执。',configurationRestoreSelected:'将恢复版本：',configurationNoChanges:'配置内容没有变化。',configurationNoHistory:'此任务尚无托管版本；首次保存会保留当前配置作为基线。',configurationChanges:'变化路径：',configurationCanApply:'可保留当前断点应用。',configurationMigration:'这些变化需要迁移计划，不能直接覆盖当前任务。',configurationJsonInvalid:'高级配置必须是合法的 JSON 对象。',configurationHistoryFailed:'版本历史暂不可读，可重读后重试。',CREATE:'创建',EDIT_CONFIG:'修改配置',RESTORE_CONFIG:'恢复配置',IMPORT_BASELINE:'导入原配置基线',CONFIG_UPDATED:'配置已更新',CONFIG_STOP_REQUIRED:'本地 Worker 仍在运行，请先停止或完成暂停。',TASK_BUSY:'控制器正在处理该任务，请稍后重试。',CONFIG_MIGRATION_REQUIRED:'同步身份或日志位置改变，需要迁移计划，原断点未重置。',CONFIG_TASK_ID_CHANGED:'当前任务ID不能直接更改，请建立独立迁移任务。',CONFIG_SECRET_REFERENCE_CHANGED:'凭据引用已失效或移位，请重新读取配置。',CONFIG_HISTORY_CHANGED:'版本历史或控制器会话已改变，请重新读取历史。',CONFIG_VERSION_CORRUPT:'已提交的配置版本损坏，请恢复正确的版本备份；任务不会回退到旧文件。',WORKER_STOP_UNCONFIRMED:'旧 Worker 尚未确认停止，配置更新和接管仍被阻止。'},
{configurationHistory:'Committed revisions',previewConfiguration:'Preview changes',saveConfiguration:'Save new revision',restoreConfiguration:'Restore this revision',previewRestore:'Review restore changes',moreVersions:'More revisions',reloadConfiguration:'Discard changes and reload',advancedConfiguration:'Advanced JSON configuration',advancedConfigurationHelp:'Keep credential references to retain current values. Mapping/journal identity changes require migration. Newly entered credentials are visible in advanced configuration.',configurationSource:'Source connection',configurationTarget:'Target connection',configurationUsername:'Username',configurationPassword:'Password',configurationToken:'Access token',keepCredential:'Keep current value',replaceCredential:'Replace',clearCredential:'Clear',configurationChunk:'Snapshot chunk rows',configurationPoll:'CDC poll interval (ms)',configurationRetry:'Retry delay (ms)',configurationReady:'Task stopped/paused. Changes can retain the current checkpoints.',configurationRunning:'You may inspect and prepare changes. Stop the local worker or complete pause before saving.',configurationSaved:'Configuration committed. Check connections, then explicitly start or resume.',configurationRatisQueued:'Configuration change is waiting for the owner. Check the command receipt in the node registry.',configurationRestoreSelected:'Restore revision: ',configurationNoChanges:'No configuration changes.',configurationNoHistory:'No managed revisions yet. The first save preserves the loaded configuration as a baseline.',configurationChanges:'Changed paths: ',configurationCanApply:'Can apply while retaining checkpoints.',configurationMigration:'These changes need a migration plan; the current task cannot be overwritten.',configurationJsonInvalid:'Advanced configuration must be a valid JSON object.',configurationHistoryFailed:'History is temporarily unavailable. Reload to retry.',CREATE:'Created',EDIT_CONFIG:'Edited configuration',RESTORE_CONFIG:'Restored configuration',IMPORT_BASELINE:'Imported baseline',CONFIG_UPDATED:'Configuration updated',CONFIG_STOP_REQUIRED:'The local worker is still running. Stop it or complete pause first.',TASK_BUSY:'The controller is processing this task. Retry shortly.',CONFIG_MIGRATION_REQUIRED:'Synchronization identity or journal location changed. A migration plan is required; checkpoints were not reset.',CONFIG_TASK_ID_CHANGED:'Task IDs cannot be changed in place. Create a separate migration task.',CONFIG_SECRET_REFERENCE_CHANGED:'Credential references expired or moved. Reload the configuration.',CONFIG_HISTORY_CHANGED:'History or the controller session changed. Reload history.',CONFIG_VERSION_CORRUPT:'The committed revision is damaged. Restore the correct backup; the task will not fall back to an older file.',WORKER_STOP_UNCONFIRMED:'The previous worker has not confirmed stopping. Configuration updates/takeover remain blocked.'});
bridge.register({applyRouteCutover:'切换目标表路由',configurationRouteQueued:'路由切换已受理。请在任务详情核对结果。',
 configurationRouteHelp:'此操作会移动已有目标表并保留同步位点。切换后任务保持停止。',
 configurationHashReshapeDrain:'调整分区前请结束业务事务，暂停目标库的业务读写和结构变更，直到切换完成。',
 ROUTE_CUTOVER_APPLIED:'目标表路由已切换。',ROUTE_CUTOVER_ALREADY_APPLIED:'已核对切换结果。',
 ROUTE_CUTOVER_RECHECK_PENDING:'正在核对数据库提交结果。',
 ROUTE_CUTOVER_STOP_WORKER_REQUIRED:'先停止任务，并等待 Worker 退出，再预览切换。',
 ROUTE_CUTOVER_PROFILE_UNSUPPORTED:'当前部署或连接器组合不支持直接移动已有表。请检查路由迁移档案。',
 ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED:'变更现有分片布局或跨分片存储迁移时，需要单独制定迁移计划。',
 ROUTE_CUTOVER_RESHAPE_DEPENDENCY_UNSUPPORTED:'现有对象或字段类型超出分区调整范围。请检查叶分区的视图、发布、约束、权限和字段定义。',
 ROUTE_CUTOVER_RESHAPE_COPY_LIMIT:'现有表超过分区调整的复制上限。单次最多 100,000 行、64 列、256 MiB 分区存储及 128 MiB 核对数据，单行最多 256 KiB。请使用单独的迁移计划。',
 ROUTE_CUTOVER_RESHAPE_RELATION_BUSY:'父表或叶分区仍有读取或写入会话。请等待这些会话结束后重新提交。',
 ROUTE_CUTOVER_RESHAPE_SCHEMA_OWNERSHIP:'分片目标 Schema 或其归属表不属于当前连接账号，或包含额外的规则。请使用该账号拥有的专用 Schema。',
 ROUTE_CUTOVER_RESHAPE_EVIDENCE_CHANGED:'分区布局、数据或切换回执与已记录的状态不符。请保持任务停止并核对两份配置和数据库状态。',
 ROUTE_CUTOVER_TABLE_SCOPE_CHANGED:'本次切换应保留同步表范围。请撤回表范围修改，再预览路由。',
 ROUTE_CUTOVER_CONFIG_SCOPE_CHANGED:'请保留原连接和同步配置，只调整一张表的目标地址。',
 ROUTE_CUTOVER_ONE_TABLE_REQUIRED:'一次切换需要实际移动一张目标表。请检查目标表名和同时修改的路由。'},
 {applyRouteCutover:'Switch target table route',configurationRouteQueued:'Route cutover accepted. Check the result in the task details.',
 configurationRouteHelp:'This operation moves the existing target table and preserves its checkpoints. The task stays stopped.',
 configurationHashReshapeDrain:'Before resizing partitions, end open application transactions and pause application reads, writes and schema changes in the target database until the cutover finishes.',
 ROUTE_CUTOVER_APPLIED:'Target table route switched.',ROUTE_CUTOVER_ALREADY_APPLIED:'The completed cutover was verified.',
 ROUTE_CUTOVER_RECHECK_PENDING:'Checking whether the database committed the cutover.',
 ROUTE_CUTOVER_STOP_WORKER_REQUIRED:'Stop the task and wait for the Worker to exit before reviewing the cutover.',
 ROUTE_CUTOVER_PROFILE_UNSUPPORTED:'This deployment or connector combination cannot move the existing table in place. Check the documented route migration profiles.',
 ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED:'Changing an existing shard layout or moving shards across stores requires a separate migration plan.',
 ROUTE_CUTOVER_RESHAPE_DEPENDENCY_UNSUPPORTED:'The table has objects or column types outside the partition split profile. Review its views, publications, constraints, permissions and columns.',
 ROUTE_CUTOVER_RESHAPE_COPY_LIMIT:'The table exceeds a partition resize limit: 100,000 rows, 64 columns, 256 MiB of partition storage, 128 MiB of data to verify, or 256 KiB per row. Use a separate migration plan.',
 ROUTE_CUTOVER_RESHAPE_RELATION_BUSY:'A session is still using the parent table or a leaf. Wait for those sessions to finish and retry.',
 ROUTE_CUTOVER_RESHAPE_SCHEMA_OWNERSHIP:'The connection account must own the new leaf schema and its ownership table. Use a schema with the standard ownership table.',
 ROUTE_CUTOVER_RESHAPE_EVIDENCE_CHANGED:'The partition layout, rows or cutover receipt differs from the recorded state. Keep the task stopped and verify both configurations and the database.',
 ROUTE_CUTOVER_TABLE_SCOPE_CHANGED:'Keep the set of synchronized tables unchanged. Revert the scope edit and review the route again.',
 ROUTE_CUTOVER_CONFIG_SCOPE_CHANGED:'Keep the existing connections and synchronization settings. Change only the destination of one table.',
 ROUTE_CUTOVER_ONE_TABLE_REQUIRED:'A cutover moves one target table. Check the destination name and the routes changed in this draft.'});
bridge.register({
 configurationAdditionReady:'新增目标的离线预检通过',
 configurationAdditionBlocked:'暂时无法新增目标',
 configurationAdditionApplied:'已找到该目标的新增记录',
 configurationAdditionUnsupported:'当前配置不支持离线新增目标预检',
 configurationAdditionSequence:'新增目标的日志起点序号',
 configurationAdditionOwnerReadOnly:'这是由任务所属节点完成的集群预检。',
 TARGET_ADDITION_REVIEW_READY:'请保持任务停止。正式应用前会重新检查起点，新增目标启动时会检查消息系统。',
 applyTargetAddition:'应用新增目标',
 configurationAdditionQueued:'新增目标已进入处理队列。请在任务详情查看结果，完成后任务仍保持停止。',
 TARGET_ADDITION:'新增目标',
 TARGET_ADDITION_RATIS_PROFILE_UNSUPPORTED:'此目标无法从集群界面直接追加。请核对产品和部署档案中的离线追加方法。',
 TARGET_ADDITION_APPROVAL_INVALID:'预检与当前配置或账号不匹配，请重新预检。',
 TARGET_ADDITION_PREVIEW_STALE:'同步日志的起点已变化，请重新预检。',
 TARGET_ADDITION_CONFIRM_OFFLINE_REQUIRED:'请在预检后确认离线新增目标。',
 TARGET_ADDITION_REQUEST_INVALID:'新增目标申请不完整，请重新预检后提交。',
 TARGET_ADDITION_APPLIED:'新增目标已应用。请检查任务配置后显式启动任务。',
 TARGET_ADDITION_RECHECK_PENDING:'系统正在确认数据库提交结果，任务保持停止。',
 TARGET_ADDITION_STAGED_CONFIG_CHANGED:'待发布配置的状态发生变化，请检查控制器存储。',
 TARGET_ADDITION_ALREADY_APPLIED:'请核对已应用的候选配置。此处显示的是已记录的起点。',
 TARGET_ADDITION_CONSOLE_STANDALONE_REQUIRED:'通过控制台应用新增目标目前适用于单机部署。',
 TARGET_ADDITION_OWNER_REVIEW_UNAVAILABLE:'任务所属节点暂时无法完成预检。请稍后重试。',
 TARGET_ADDITION_REVIEW_UNAVAILABLE:'当前管理入口未提供这项预检。',
 TARGET_ADDITION_STOP_WORKER_REQUIRED:'停止任务，等执行进程完全退出后再预检。',
 TARGET_ADDITION_DRAIN_REQUIRED:'等待旧目标处理完积压数据并完成全量同步，然后停止任务再预检。',
 TARGET_ADDITION_HEALTHY_TASK_REQUIRED:'先处理任务错误，恢复正常同步，然后停止任务再预检。',
 TARGET_ADDITION_REVIEW_BUSY:'系统正在执行预检或等待数据库，请稍后重试。',
 TARGET_ADDITION_JOURNAL_PROFILE_UNSUPPORTED:'此任务的日志类型暂不支持离线新增目标。',
 TARGET_ADDITION_NEW_TARGET_UNSUPPORTED:'请使用支持自动创建的增量档案。请核对消息产品的部署档案和保留要求。',
 TARGET_ADDITION_CONFIG_SCOPE_CHANGED:'保留原任务的其它配置，一次只新增一个目标。',
 TARGET_ADDITION_SCOPE_EMPTY:'请选择任务已经同步的至少一张源表。',
 TARGET_ADDITION_SNAPSHOT_AHEAD_OF_CUT:'请让源日志追上全量同步结束的位置，并等待旧目标完成投递。',
 TARGET_ADDITION_GAP_REQUIRES_PLAN:'请检查历史跳过事务并补齐旧目标数据，再尝试新增。',
 TARGET_ADDITION_READ_PERMISSION_REQUIRED:'请检查任务账号是否可以读取日志、目标管理数据和业务表。',
 TARGET_ADDITION_METADATA_MISSING:'请核对现有日志和目标的管理 Schema，按要求完成版本迁移。',
 TARGET_ADDITION_PROVENANCE_MISSING:'请检查此前新增目标留下的记录。',
 TARGET_ADDITION_START_CHANGED:'新增目标的起点记录与当前进度不符，请核对历史操作。',
 TARGET_ADDITION_REVIEW_FAILED:'请检查日志和目标管理数据，再执行预检。',
 configurationAdditionJournalIdentity:'请核对原任务配置与现有日志库的身份和订阅记录。',
 configurationAdditionReconcile:'请核对旧目标的同步断点、表归属和表结构，修复后再执行预检。',
},{
 configurationAdditionReady:'Destination addition review passed',
 configurationAdditionBlocked:'Destination addition is blocked',
 configurationAdditionApplied:'Destination addition already recorded',
 configurationAdditionUnsupported:'Destination addition review is unavailable for this configuration',
 configurationAdditionSequence:'Journal starting sequence',
 configurationAdditionOwnerReadOnly:'The task owner performed this read-only cluster review.',
 TARGET_ADDITION_REVIEW_READY:'Keep the task stopped. The controller rechecks the starting sequence before applying, and the destination checks the broker at startup.',
 applyTargetAddition:'Apply destination addition',
 configurationAdditionQueued:'Destination addition queued. Check the task details for the result. The task will stay stopped.',
 TARGET_ADDITION:'Add destination',
 TARGET_ADDITION_RATIS_PROFILE_UNSUPPORTED:'The cluster cannot apply this destination from the console. Check the offline addition procedure for your product and deployment.',
 TARGET_ADDITION_APPROVAL_INVALID:'This review does not match the current configuration or account. Review the change again.',
 TARGET_ADDITION_PREVIEW_STALE:'The journal starting sequence changed. Review the change again.',
 TARGET_ADDITION_CONFIRM_OFFLINE_REQUIRED:'Confirm the offline destination addition after reviewing the change.',
 TARGET_ADDITION_REQUEST_INVALID:'The destination addition request is incomplete. Review the change again before submitting.',
 TARGET_ADDITION_APPLIED:'Destination addition applied. Check the task configuration before explicitly starting the task.',
 TARGET_ADDITION_RECHECK_PENDING:'The controller is checking the database commit. The task stays stopped.',
 TARGET_ADDITION_STAGED_CONFIG_CHANGED:'The staged configuration changed. Check the controller storage.',
 TARGET_ADDITION_ALREADY_APPLIED:'Check the applied candidate configuration against the recorded starting sequence shown here.',
 TARGET_ADDITION_CONSOLE_STANDALONE_REQUIRED:'The console can apply offline destination addition in standalone mode.',
 TARGET_ADDITION_OWNER_REVIEW_UNAVAILABLE:'The task owner could not finish the review. Try again shortly.',
 TARGET_ADDITION_REVIEW_UNAVAILABLE:'This management endpoint does not provide the review.',
 TARGET_ADDITION_STOP_WORKER_REQUIRED:'Stop the task and wait for the worker to exit before reviewing again.',
 TARGET_ADDITION_DRAIN_REQUIRED:'Let the original destinations finish the snapshot and pending deliveries, then stop the task and review again.',
 TARGET_ADDITION_HEALTHY_TASK_REQUIRED:'Resolve the task error, resume healthy synchronization, then stop the task and review again.',
 TARGET_ADDITION_REVIEW_BUSY:'Another review is active or waiting for the database. Try again shortly.',
 TARGET_ADDITION_JOURNAL_PROFILE_UNSUPPORTED:'This journal profile does not support offline destination addition.',
 TARGET_ADDITION_NEW_TARGET_UNSUPPORTED:'Use an incremental profile with automatic creation. Check the broker deployment profile and retention requirements.',
 TARGET_ADDITION_CONFIG_SCOPE_CHANGED:'Keep the original task settings and add one destination at a time.',
 TARGET_ADDITION_SCOPE_EMPTY:'Select at least one source table already synchronized by the task.',
 TARGET_ADDITION_SNAPSHOT_AHEAD_OF_CUT:'Let capture catch up to the snapshot and wait for all existing destinations to finish delivery.',
 TARGET_ADDITION_GAP_REQUIRES_PLAN:'Review previously skipped transactions and reconcile the original destinations before proceeding.',
 TARGET_ADDITION_READ_PERMISSION_REQUIRED:'Check whether the task account can read the journal, target metadata and business tables.',
 TARGET_ADDITION_METADATA_MISSING:'Check the existing journal and target management schemas and complete the required migration.',
 TARGET_ADDITION_PROVENANCE_MISSING:'Inspect the records from the earlier destination addition.',
 TARGET_ADDITION_START_CHANGED:'The stored starting sequence disagrees with the task progress. Review the earlier operation.',
 TARGET_ADDITION_REVIEW_FAILED:'Check the journal and target metadata before reviewing again.',
 configurationAdditionJournalIdentity:'Check the original task configuration against the journal identity and subscriptions.',
 configurationAdditionReconcile:'Reconcile the original destination checkpoints, table ownership and structure before reviewing again.',
});
bridge.register({
 configurationCrossRouteKeepUrl:'留空沿用已保存地址',
 configurationCrossRouteNamespace:'新表 Schema',
 configurationCrossRouteTable:'新表名称',
 configurationCrossRouteManagement:'新数据库的管理 Schema',
 configurationCrossRouteReady:'目标预复制表与当前同步位点已核对',
 configurationCrossRouteHelp:'此结果仅用于迁移评审。核对期间任务保持停止，配置和同步位点保留。',
 configurationCrossRouteEvidence:'核对节点与时间',
 configurationCrossRouteSequence:'当前日志序号',
 configurationCrossRouteRows:'已核对行数',
 configurationCrossRoutePlan:'预检摘要',
 configurationCrossRouteFileDigest:'计划文件摘要',
 configurationCrossRouteDownload:'导出跨库预检计划',
 CROSS_DATABASE_ROUTE_STOP_WORKER_REQUIRED:'停止任务并等待同步进程退出，然后重新预检。',
 CROSS_DATABASE_ROUTE_CANDIDATE_NOT_ISOLATED:'新表已登记了同步元数据。请选择未接管的预复制表。',
 CROSS_DATABASE_ROUTE_ROWS_MISMATCH:'两端表的数据不一致。以原表为准核对预复制结果，然后重新预检。',
 CROSS_DATABASE_ROUTE_TARGET_CATALOG_MISMATCH:'两端表的结构或索引不一致。修正新表结构后重新预检。',
 CROSS_DATABASE_ROUTE_REVIEW_STALE:'两次读取间的表、数据或位点发生变化。保持任务停止并重新预检。',
 CROSS_DATABASE_ROUTE_REVIEW_TIMEOUT:'本次核对超时。检查两个数据库的响应时间和锁等待后重试。',
 configurationCrossRouteDrain:'先处理任务错误、跳过记录与待处理的数据，完成同步后停止任务，再重新预检。',
 configurationCrossRouteRead:'核对目标表和管理表是否存在，并检查数据库连接、读取权限和锁等待。',
 configurationCrossRouteLimit:'本次超出可核对的数据或目录范围。请使用迁移文档中的命令和适用范围核对。'
},{
 configurationCrossRouteKeepUrl:'Leave blank to use the saved address',
 configurationCrossRouteNamespace:'New table schema',
 configurationCrossRouteTable:'New table name',
 configurationCrossRouteManagement:'Management schema in the new database',
 configurationCrossRouteReady:'Pre-copied table and current synchronization position verified',
 configurationCrossRouteHelp:'Use this result to review the migration. The task stays stopped, and its configuration and synchronization position are retained.',
 configurationCrossRouteEvidence:'Reviewed by and at',
 configurationCrossRouteSequence:'Current journal sequence',
 configurationCrossRouteRows:'Verified rows',
 configurationCrossRoutePlan:'Review digest',
 configurationCrossRouteFileDigest:'Plan file digest',
 configurationCrossRouteDownload:'Export route review plan',
 CROSS_DATABASE_ROUTE_STOP_WORKER_REQUIRED:'Stop the task, wait for its worker to exit, and run the review again.',
 CROSS_DATABASE_ROUTE_CANDIDATE_NOT_ISOLATED:'The new table is already registered for synchronization. Select a pre-copied table with no owner.',
 CROSS_DATABASE_ROUTE_ROWS_MISMATCH:'The tables contain different data. Reconcile the pre-copied table against the original and run the review again.',
 CROSS_DATABASE_ROUTE_TARGET_CATALOG_MISMATCH:'The table structures or indexes differ. Fix the new table and run the review again.',
 CROSS_DATABASE_ROUTE_REVIEW_STALE:'The table, data, or position changed between reads. Keep the task stopped and run the review again.',
 CROSS_DATABASE_ROUTE_REVIEW_TIMEOUT:'The review timed out. Check response times and lock waits on both databases, then retry.',
 configurationCrossRouteDrain:'Resolve task errors, skipped transactions, and pending deliveries. Let synchronization catch up, stop the task, and run the review again.',
 configurationCrossRouteRead:'Check that the destination and management tables exist, and verify connection settings, read access, and lock waits.',
 configurationCrossRouteLimit:'The review reached its data or catalog limit. Check the documented command and its supported limits.'
});
const productReadinessProfiles=Object.values(window.RivomeshLegacyMessages?.brokerWizards||{})
 .map(profile=>profile.target?.configurationReadiness).filter(Boolean);
for(const profile of productReadinessProfiles)profile.register?.(bridge);
bridge.register({
 configurationRouteRecoveryOperation:'迁移操作标识',
 configurationRouteRecoveryReservation:'占用状态',
 configurationRouteRecoveryPrepared:'预备事务线索',
 configurationRouteRecoveryWitness:'提交凭证线索',
 configurationRouteRecoveryHelp:'这些目录信息用于定位中断阶段。恢复时，在原单机执行环境使用原计划和持久决策目录。',
 routeRecovery_NATIVE_RECOVERY_REVIEW_REQUIRED:'已有跨库切换需要核对',
 routeRecovery_NATIVE_SCOPE_CONFLICT:'候选库已有其他迁移占用',
 routeRecovery_NATIVE_EVIDENCE_CONFLICT:'数据库迁移证据不一致',
 routeRecovery_NATIVE_OBSERVATION_CHANGED:'核对期间迁移状态发生变化，请重试',
 routeRecovery_NATIVE_OBSERVATION_UNAVAILABLE:'暂时无法读到完整的迁移状态',
 routeRecovery_NONE:'未发现占用',
 routeRecovery_PENDING:'迁移进行中',
 routeRecovery_APPLIED:'数据库已登记应用',
 routeRecovery_ABORTED:'数据库已登记取消',
 routeRecovery_FOREIGN:'属于其他迁移',
 routeRecovery_UNAVAILABLE:'暂时无法读取',
 routeRecovery_OBSERVED_UNVERIFIED:'已观察，待核对',
 routeRecovery_NONE_OBSERVED:'未观察到',
 routeRecovery_NOT_SCOPED:'当前范围无法核对',
 routeRecovery_CONFLICT:'证据冲突'
},{
 configurationRouteRecoveryOperation:'Migration operation ID',
 configurationRouteRecoveryReservation:'Reservation state',
 configurationRouteRecoveryPrepared:'Prepared transaction evidence',
 configurationRouteRecoveryWitness:'Commit witness evidence',
 configurationRouteRecoveryHelp:'Use these catalog observations to locate the interruption. Resume on the original standalone executor using its plan and durable decision directory.',
 routeRecovery_NATIVE_RECOVERY_REVIEW_REQUIRED:'An existing cross-database move needs review',
 routeRecovery_NATIVE_SCOPE_CONFLICT:'Another migration has reserved the candidate database',
 routeRecovery_NATIVE_EVIDENCE_CONFLICT:'Database migration evidence conflicts',
 routeRecovery_NATIVE_OBSERVATION_CHANGED:'The migration state changed during the review. Retry the review.',
 routeRecovery_NATIVE_OBSERVATION_UNAVAILABLE:'The migration state could not be fully read',
 routeRecovery_NONE:'No reservation found',
 routeRecovery_PENDING:'Move in progress',
 routeRecovery_APPLIED:'Database recorded apply',
 routeRecovery_ABORTED:'Database recorded abort',
 routeRecovery_FOREIGN:'Reserved by another migration',
 routeRecovery_UNAVAILABLE:'Temporarily unavailable',
 routeRecovery_OBSERVED_UNVERIFIED:'Observed, awaiting verification',
 routeRecovery_NONE_OBSERVED:'None observed',
 routeRecovery_NOT_SCOPED:'Outside this review scope',
 routeRecovery_CONFLICT:'Conflicting evidence'
});
const crossRouteReasons={
 ...Object.assign({},...Object.values(legacyJdbcProfiles).map(profile=>profile.maintenanceReasonGroups?.crossRouteReasons)),
 CROSS_DATABASE_ROUTE_DRAIN_REQUIRED:'configurationCrossRouteDrain',
 CROSS_DATABASE_ROUTE_GAPS_REQUIRE_PLAN:'configurationCrossRouteDrain',
 CROSS_DATABASE_ROUTE_HEALTHY_CUT_REQUIRED:'configurationCrossRouteDrain',
 CROSS_DATABASE_ROUTE_CUT_UNVERIFIED:'configurationCrossRouteDrain',
 CROSS_DATABASE_ROUTE_SNAPSHOT_UNVERIFIED:'configurationCrossRouteDrain',
 CROSS_DATABASE_ROUTE_CONFIG_SCOPE_CHANGED:'configurationCrossRouteScope',
 CROSS_DATABASE_ROUTE_ORIGINAL_JOURNAL_NOT_COLOCATED:'configurationCrossRouteScope',
 CROSS_DATABASE_ROUTE_PROFILE_UNSUPPORTED:'configurationCrossRouteScope',
 CROSS_DATABASE_ROUTE_TABLE_SCOPE_UNSUPPORTED:'configurationCrossRouteScope',
 CROSS_DATABASE_ROUTE_RELATION_UNSUPPORTED:'configurationCrossRouteScope',
 CROSS_DATABASE_ROUTE_RELATION_MISSING:'configurationCrossRouteRead',
 CROSS_DATABASE_ROUTE_READ_BUSY:'configurationCrossRouteRead',
 CROSS_DATABASE_ROUTE_READ_DENIED:'configurationCrossRouteRead',
 CROSS_DATABASE_ROUTE_READ_UNAVAILABLE:'configurationCrossRouteRead',
 CROSS_DATABASE_ROUTE_CATALOG_LIMIT:'configurationCrossRouteLimit',
 CROSS_DATABASE_ROUTE_RECEIPT_LIMIT:'configurationCrossRouteLimit',
 CROSS_DATABASE_ROUTE_SCAN_LIMIT:'configurationCrossRouteLimit'
};
const additionReasonGroups={
 ...Object.assign({},...Object.values(legacyJdbcProfiles).map(profile=>profile.maintenanceReasonGroups?.additionReasonGroups)),
 JOURNAL_IDENTITY_MISMATCH:'configurationAdditionJournalIdentity',
 JOURNAL_NOT_INITIALIZED:'configurationAdditionJournalIdentity',
 SUBSCRIPTION_MIGRATION_REQUIRED:'configurationAdditionJournalIdentity',
 WRITER_ASSIGNMENT_TARGET_CHECKPOINT_CHANGED:'configurationAdditionReconcile',
 WRITER_ASSIGNMENT_TARGET_SNAPSHOT_CHANGED:'configurationAdditionReconcile',
 DESTINATION_ALREADY_OWNED:'configurationAdditionReconcile',
 SINK_IDENTITY_MISMATCH:'configurationAdditionReconcile',
 SINK_SCHEMA_NOT_PREPARED:'configurationAdditionReconcile',
 SINK_SCHEMA_MIGRATION_REQUIRED:'configurationAdditionReconcile',
 SINK_RECOVERY_METADATA_INCOMPLETE:'configurationAdditionReconcile',
 SINK_SKIP_CHECKPOINT_INVALID:'configurationAdditionReconcile',
 TARGET_PRIMARY_KEY_MISMATCH:'configurationAdditionReconcile',
 TARGET_FOREIGN_KEYS_REQUIRE_PLAN:'configurationAdditionReconcile',
 TARGET_TRIGGERS_REQUIRE_PLAN:'configurationAdditionReconcile',
 REPAIR_TIMED_OUT:'TARGET_ADDITION_REVIEW_BUSY',
 REPAIR_INTERRUPTED:'TARGET_ADDITION_REVIEW_BUSY'
};
bridge.register({
 configurationBoundAccount:'在连接页面维护账号和凭证',
 configurationPlanHeading:'当前配置',configurationShowHistory:'查看版本历史',configurationScopeMigration:'更改已运行任务的范围、映射或起点前，请先预览变化并按迁移流程验证已有位点。',
 configurationRevisions:'任务使用的连接修订',
 configurationRevisionCurrent:'任务使用',configurationRevisionLatest:'连接当前修订',
 configurationRevisionIds:'修订标识',configurationRevisionMatches:'已使用当前修订',
 configurationRevisionChanged:'有新修订',
 configurationRevisionUnavailable:'无法核查最新修订',configurationRevisionIncompatible:'当前连接修订的产品或角色不符',
 configurationRevisionMissing:'当前连接已不可用',configurationRevisionReviewLatest:'预览改绑到新修订',
 configurationRevisionStopFirst:'请先在任务详情暂停或停止任务，等待执行节点停止后，重新打开“连接修订”并预览改绑。',
 configurationBindings:'已保存的连接',configurationBindingHelp:'选择要更换的连接。其它连接沿用当前配置。',
 configurationBindingKeep:'沿用当前配置',configurationBindingCurrent:'当前绑定',configurationBindingChange:'待更换',
 configurationBindingNoCurrent:'当前使用任务内配置',configurationBindingRevision:'修订',
 configurationBindingSourceRole:'源',configurationBindingSinkRole:'目标',
 configurationBindingLoad:'读取已保存的连接',configurationBindingMore:'更多已保存的连接',
 configurationBindingNoMatch:'当前没有适用于此角色和产品的已保存连接。',
 configurationBindingReview:'预览连接变更',configurationBindingSave:'保存连接绑定',
 configurationBindingReset:'清除待更换的选择',configurationBindingManualPending:'请先保存或放弃当前任务配置的修改，再更换已保存的连接。',
 configurationSourceRepairHelp:'选择 JDBC 地址与当前连接相同的 源连接，或手动填写 DBA 提供的采集账号和密码。保存连接绑定后，先检查连接与对象，再恢复任务。',
 configurationSourceRepairCreate:'手动填写新采集账号',
 configurationSourceRepairSelected:'新连接已保存并选中。请预览连接变更，再保存到任务。',
 configurationSourceRepairArchived:'任务已归档。请先恢复为停止状态，再配置源端连接。',
},{
 configurationBoundAccount:'Manage the account and credentials on the Connections page',
 configurationPlanHeading:'Current configuration',configurationShowHistory:'View revision history',configurationScopeMigration:'Before changing scope, mappings or start positions on an existing task, preview the change and validate its checkpoints through the migration workflow.',
 configurationRevisions:'Pinned connection revisions',
 configurationRevisionCurrent:'Task uses',configurationRevisionLatest:'Current saved revision',
 configurationRevisionIds:'Revision IDs',configurationRevisionMatches:'Using current revision',
 configurationRevisionChanged:'New revision available',
 configurationRevisionUnavailable:'Latest revision could not be checked',configurationRevisionIncompatible:'The saved revision has an incompatible product or role',
 configurationRevisionMissing:'The saved connection is unavailable',configurationRevisionReviewLatest:'Review binding to the newer revision',
 configurationRevisionStopFirst:'Stop or pause the task in task details. Wait for the worker to stop, then reopen Connection revisions.',
 configurationBindings:'Saved connections',configurationBindingHelp:'Choose the connections to change. Other connections retain their current configuration.',
 configurationBindingKeep:'Keep current configuration',configurationBindingCurrent:'Current binding',configurationBindingChange:'Selected replacement',
 configurationBindingNoCurrent:'Uses the task configuration',configurationBindingRevision:'Revision',
 configurationBindingSourceRole:'Source',configurationBindingSinkRole:'Destination',
 configurationBindingLoad:'Load saved connections',configurationBindingMore:'More saved connections',
 configurationBindingNoMatch:'No saved connections match this product and role.',
 configurationBindingReview:'Preview connection changes',configurationBindingSave:'Save connection bindings',
 configurationBindingReset:'Clear pending selections',configurationBindingManualPending:'Save or discard the current task configuration edits before changing saved connections.',
 configurationSourceRepairHelp:'Choose a source connection with the current JDBC address, or enter the capture account and password from your DBA. After saving the binding, check connections and objects before resuming.',
 configurationSourceRepairCreate:'Enter new capture credentials',
 configurationSourceRepairSelected:'The new connection is saved and selected. Preview the binding change and save it to the pipeline.',
 configurationSourceRepairArchived:'The pipeline is archived. Restore it to the stopped state before configuring its source connection.',
});
let state=null,generation=0;
const element=(tag,value,cls)=>{const node=document.createElement(tag);if(value!=null)node.textContent=value;if(cls)node.className=cls;return node;},clone=value=>value===undefined?undefined:JSON.parse(JSON.stringify(value));
function get(root,path){return path.reduce((value,key)=>value==null?undefined:value[key],root);}
function put(root,path,value){let node=root;for(const key of path.slice(0,-1)){if(node[key]==null||typeof node[key]!=='object')node[key]={};node=node[key];}if(value===undefined)delete node[path.at(-1)];else node[path.at(-1)]=value;}
bridge.register(
 {configurationImportFile:'导入任务 YAML 或 JSON',configurationImportPreview:'预检导入文件',
  configurationImportSelected:'待发布的文件',configurationImportInvalid:'请选择有效的任务配置文件（最大 512 KiB）。'},
 {configurationImportFile:'Import a task YAML or JSON file',configurationImportPreview:'Validate imported file',
  configurationImportSelected:'File to publish',configurationImportInvalid:'Choose a valid task configuration file (up to 512 KiB).'});
bridge.register({
  configurationExportReferences:'导出连接引用 YAML',configurationExportHelp:'导出当前已保存的配置。导入前在执行节点配置文件中的环境变量引用。',
  additionPin:'选择并绑定新目标的连接',
  additionPinHelp:'在高级 JSON 的 targets 末尾追加一个目标后，在此选择同类型连接。系统会填入连接 ID 和修订号，原有绑定保持不变。',
  additionPinInvalid:'请先追加一个标识唯一、类型与连接一致的目标。',
  configurationAdditionInstructions:'保留原有源、日志和目标。在高级 JSON 的 targets 中追加一个仅增量消息目标，点击「预览变化」检查起点和限制。应用前停止任务，并确认原目标的快照和待投递事务已处理完毕。',

  configurationAdditionStopFirst:'当前任务尚未停止。请先停止，等待 Worker 退出，然后重新预检。',
  configurationRouteGuide:'表路由迁移指引',
  configurationRouteInstructions:'先处理积压、失败事务和待核对的跳过记录，再停止任务。在目标的表路由中填写新位置，预检数据和位点。确认后从操作历史核对提交结果。',
  configurationRouteManual:'查看表路由和迁移档案',
  CONFIG_EXPORT_INLINE_CREDENTIALS:'此配置包含内嵌凭据。请将凭据移到专用密码或令牌字段后再导出。',
  CONFIG_EXPORT_TOO_LARGE:'导出的 YAML 超过导入大小限制。',
  CONFIG_EXPORT_INVALID:'服务端未返回有效的任务 YAML。'
},{
  configurationExportReferences:'Export connection references',configurationExportHelp:'Export the saved configuration. Set the environment variables from the file on the execution node before importing.',
  additionPin:'Select a connection for the new destination',
  additionPinHelp:'Append one destination to targets in Advanced JSON, then choose its connection here. Only the new binding will be filled in.',
  additionPinInvalid:'Append one destination with a unique ID and a product matching the connection.',
  configurationAdditionInstructions:'Keep the original source, journal and destinations. Append one changes-only messaging destination to targets in Advanced JSON and select Preview changes to check its starting point and restrictions. Before applying, stop the task and make sure the original snapshots and pending deliveries are finished.',

  configurationAdditionStopFirst:'The task is not fully stopped. Stop it, wait for the Worker to exit, then run the preview again.',
  configurationRouteGuide:'Table route migration guide',
  configurationRouteInstructions:'Resolve pending delivery, failed transactions and gaps awaiting verification before stopping the task. Set the new location in the destination table route. Review the data and its checkpoint, then use operation history to verify the result after applying.',
  configurationRouteManual:'Read the table routing and migration profiles',
  CONFIG_EXPORT_INLINE_CREDENTIALS:'This configuration contains inline credentials. Move them to dedicated password or token fields before exporting.',
  CONFIG_EXPORT_TOO_LARGE:'The exported YAML exceeds the import size limit.',
  CONFIG_EXPORT_INVALID:'The server did not return valid task YAML.'
});
function downloadFile(name,content,type){
 const url=URL.createObjectURL(new Blob([content],{type})),download=element('a');
 download.href=url;download.download=name;document.body.append(download);download.click();
 download.remove();setTimeout(()=>URL.revokeObjectURL(url),1000);
}
async function exportSaved(id,active,references=false){
 const exported=await api((references?'/v1/tasks/':'/tasks/')+encodeURIComponent(id)+'/configuration/export');
 if(!active())return;
 if(typeof exported?.yaml!=='string'||!exported.yaml.trim())throw new Error(t('CONFIG_EXPORT_INVALID'));
 downloadFile(id+(references?'-references-v1.yml':'-v1.yml'),exported.yaml,'application/yaml');
}
async function downloadSaved(task,button){
 if(!can('TASK_CONFIG')||button.disabled)return;
 const csrf=bridge.session()?.csrfToken,active=()=>bridge.session()?.csrfToken===csrf&&can('TASK_CONFIG');
 button.disabled=true;
 try{await exportSaved(task.id,active);}
 catch(error){if(active())notify(error.message);}
 finally{button.disabled=false;}
}
const namedSource=product=>window.RivomeshLegacyJdbcProfiles?.[String(product||'').toUpperCase()]?.namedTableSource;

function referenceExportAvailable(){
 const config=state?.document,bindings=config?.connectionBindings;
 return can('ACCOUNT_ADMIN')&&Boolean(bindings?.source)
  &&(!namedSource(config.source.type)?.bindings||bindings[namedSource(config.source.type).bindings.additional.key])
  &&Array.isArray(config.targets)&&config.targets.every(target=>bindings.targets?.[target.id])
  &&(config.journal?.mode!=='EXTERNAL'||bindings.journal);
}
async function exportConfiguration(references=false){
 if(!state?.document||state.saving||!can('TASK_CONFIG')||references&&!referenceExportAvailable())return;
 const g=state.generation,id=state.id;
 state.saving=true;refreshState();
 try{
  await exportSaved(id,()=>current(g),references);
 }catch(error){if(current(g))$('configuration-error').textContent=error.message;}
 finally{if(current(g)){state.saving=false;refreshState();}}
}
$('configuration-export').onclick=()=>exportConfiguration();
$('configuration-export-references').onclick=()=>exportConfiguration(true);
const current=g=>state&&state.generation===g;
function currentTask(){if(tenantEditor())return state&&(bridge.tenantTask(state.id)||state.task);return state&&(state.task.ratisCatalog?state.task:bridge.task(state.id)||state.task);}
bridge.register(
 {configurationBackup:'加密配置备份',configurationBackupHelp:'使用独立的 32 字节 Base64 备份密钥。请分别保管密钥和备份文件。备份包含任务配置和已有凭据引用。',
  configurationBackupKey:'备份密钥',configurationBackupFile:'选择加密备份',configurationBackupExport:'下载加密备份',configurationBackupCheck:'预览导入',configurationBackupSelected:'从加密备份恢复配置',
  CONFIG_BACKUP_KEY_INVALID:'请输入合法的 32 字节 Base64 备份密钥。',CONFIG_BACKUP_INVALID:'备份格式无效，或备份属于其他任务。',
  CONFIG_BACKUP_AUTHENTICATION_FAILED:'无法验证备份，请检查密钥和文件。',CONFIG_BACKUP_REQUEST_INVALID:'请提供当前任务版本与完整的备份参数。',
  CONFIG_BACKUP_TOO_LARGE:'加密备份超过大小限制。'},
 {configurationBackup:'Encrypted configuration backup',configurationBackupHelp:'Use a separate Base64-encoded 32-byte backup key. Keep the key and backup in separate locations. The archive includes task configuration and existing credential references.',
  configurationBackupKey:'Backup key',configurationBackupFile:'Choose encrypted backup',configurationBackupExport:'Download encrypted backup',configurationBackupCheck:'Preview import',configurationBackupSelected:'Restore configuration from encrypted backup',
  CONFIG_BACKUP_KEY_INVALID:'Enter a valid Base64-encoded 32-byte backup key.',CONFIG_BACKUP_INVALID:'The archive format or task ID is invalid.',
  CONFIG_BACKUP_AUTHENTICATION_FAILED:'The archive could not be authenticated. Check the key and the file.',CONFIG_BACKUP_REQUEST_INVALID:'Supply the current task revision and complete backup inputs.',
  CONFIG_BACKUP_TOO_LARGE:'The encrypted archive exceeds the size limit.'});
function crossRouteProfile(config){
 const [target]=config.targets||[];
 return historicalTask(config.source?.type??defaultTaskSource)?.externalSourcePairing
  &&config.journal?.mode==='EXTERNAL'&&(config.journal.product??defaultJdbcWorkspace)===defaultJdbcWorkspace
  &&config.targets?.length===1&&target.product===defaultJdbcWorkspace&&target.explicitTablesOnly===true
  &&target.tableRoutes?.length===1;
}
function bucketExpansionProfile(config){
 const targets=config.targets??[];
 return targets.length===2&&targets.every(target=>crossRouteProfile({...config,targets:[target]})
  &&target.tableRoutes[0].shardCount===2&&[0,1].includes(target.tableRoutes[0].shardBucket))
  &&targets[0].tableRoutes[0].shardBucket!==targets[1].tableRoutes[0].shardBucket;
}
function stopped(){const task=currentTask();return task&&!task.operations?.some(op=>op.status==='PENDING')&&['STOPPED','PAUSED'].includes(task.desired)&&['STOPPED','PAUSED'].includes(task.workerState);}
function mayApplyAddition(){const task=currentTask();return Boolean(state?.additionApproval)&&canManageBindings()&&stopped()&&task.desired==='STOPPED'&&task.workerState==='STOPPED';}
function refreshState(){
 if(!state)return;
 if(state.readOnly){
  $('configuration-controls').disabled=true;
  $('configuration-save').disabled=true;
  $('configuration-check').disabled=true;
  $('configuration-state').textContent=t(state.problem);
  return;
 }
 const ready=stopped();
 $('configuration-backup-export').hidden=tenantEditor();
 const busy=state.saving||state.stopping;
 $('configuration-controls').disabled=busy||!state.document;
 $('configuration-state').textContent=t(ready?'configurationReady':
  state.quotaPreviewed?'configurationQuotaStopRequired':'configurationRunning');
 $('configuration-save').disabled=!can('TASK_CONFIG')||!ready||!state.validated||busy
  ||state.migration&&!state.routeCutover&&!mayApplyAddition()||Boolean(state.bindingChange)&&!mayEditBindings();
 $('configuration-check').disabled=busy||!state.document;
 $('configuration-reload').disabled=busy;
 refreshBindingState();
 $('configuration-export-references').classList.toggle('hidden',!referenceExportAvailable());
 const task=currentTask();
 if(state.section==='source-repair'||state.section==='quota'||state.quotaPreviewed){
  const archived=task.desired==='ARCHIVED';
  if(archived)$('configuration-state').textContent=t('configurationSourceRepairArchived');
  sourceRepairStop.dataset.configI18n=archived?'restore_archived_task':
   state.quotaPreviewed?'configurationQuotaStop':'taskStopIntent';
  sourceRepairStop.textContent=t(sourceRepairStop.dataset.configI18n);
  const stopAnchor=$(state.quotaPreviewed?'configuration-save':'configuration-state');
  if(sourceRepairStop.parentElement!==stopAnchor.parentElement){
   if(state.quotaPreviewed)stopAnchor.before(sourceRepairStop);
   else stopAnchor.after(sourceRepairStop);
  }
  sourceRepairStop.hidden=tenantEditor()||ready||!bridge.canControlTask(task.id)||(archived&&!bridge.canRestoreArchivedTask?.());
  sourceRepairStop.disabled=busy||Boolean(task.operations?.some(op=>op.status==='PENDING'))
   ||archived&&task.workerState!=='STOPPED';
  const editor=state.bindingEditor;
  if(editor&&!state.stopping&&ready&&!editor.loaded&&!editor.loading&&!editor.error)void loadBindingCatalog();
 }else sourceRepairStop.hidden=true;
 $('configuration-addition-stop').hidden=state.section!=='addition'||task.desired==='STOPPED'&&task.workerState==='STOPPED';
 const readPending=state.saving||state.mappingPending||!state.revision;
 $('configuration-mapping-check').disabled=readPending;
 const routeReview=$('configuration-cross-route-check');
 const canReviewRoute=!tenantEditor()&&(state.crossRouteProfile||state.bucketExpansionProfile);
 $('configuration-route-profile-limits').hidden=!state.document||Boolean(canReviewRoute);
 routeReview.classList.toggle('hidden',!canReviewRoute);
 routeReview.dataset.configI18n=state.bucketExpansionProfile?'configurationBucketExpansionCheck':'configurationCrossRouteCheck';
 routeReview.textContent=t(routeReview.dataset.configI18n);
 routeReview.disabled=readPending||!canReviewRoute;
 $('configuration-bucket-expansion-help').hidden=!state.bucketExpansionProfile;
 const apply=$('configuration-cross-route-preview').querySelector('[data-cross-route-apply]');
 if(apply)apply.disabled=readPending||!mayApplyCrossRoute($('configuration-cross-route-preview').querySelector('[data-cross-route-confirm]'));
 refreshRekeyState(readPending);
}
function dirty(){if(!state)return;clearRekeyPreview();state.serial=(state.serial||0)+1;state.validated=false;state.quotaPreviewed=false;state.routeCutover=false;state.additionApproval=null;state.restore=null;state.backup=null;state.imported=null;state.bindingChange=null;state.request=null;state.mappingPending=false;$('configuration-mapping-preview').replaceChildren();$('configuration-cross-route-preview').replaceChildren();$('configuration-error').textContent='';$('configuration-preview').replaceChildren();$('configuration-preview').classList.add('hidden');$('configuration-save').textContent=t('saveConfiguration');refreshState();}
function synchronize(){if(!state)return;$('configuration-document').value=JSON.stringify(state.document,null,2);dirty();}
function caption(key){const span=element('span',t(key));span.dataset.configI18n=key;return span;}
function textField(root,label,path,{keepBlank=false}={}){
 const original=get(state.base,path),box=element('label'),input=document.createElement('input');
 box.append(caption(label),input);
 input.value=typeof original==='string'?original:'';
 input.dataset.configurationPath=path.join('.');
 input.autocomplete='off';
 if(keepBlank){
  input.dataset.configPlaceholder='configurationCrossRouteKeepUrl';
  input.placeholder=t(input.dataset.configPlaceholder);
 }
 input.oninput=()=>{
  if(!state||state.saving)return;
  put(state.document,path,keepBlank&&!input.value.trim()?clone(original):input.value);
  synchronize();
 };
 root.append(box);
}
function secretField(root,label,path){const original=clone(get(state.base,path)),box=element('label'),select=document.createElement('select'),input=document.createElement('input');box.append(caption(label));for(const[value,key]of [['KEEP','keepCredential'],['REPLACE','replaceCredential'],['CLEAR','clearCredential']]){const option=element('option',t(key));option.value=value;option.dataset.configI18n=key;select.append(option);}select.dataset.configurationPath=path.join('.');input.type='password';input.autocomplete='new-password';input.disabled=true;input.dataset.configurationSecret=path.join('.');const update=()=>{if(!state||state.saving)return;input.disabled=select.value!=='REPLACE';if(select.value!=='REPLACE')input.value='';put(state.document,path,select.value==='KEEP'?clone(original):select.value==='CLEAR'?null:input.value);synchronize();};select.onchange=update;input.oninput=update;box.append(select,input);root.append(box);}
function credentials(root,path){
 textField(root,'configurationUsername',[...path,'username']);
 secretField(root,'configurationPassword',[...path,'password']);
}
function connectionAccountFields(root,path,reference){
 if(!reference?.id){
  credentials(root,path);
  return;
 }
 const note=element('p',null,'subtle configuration-bound-account');
 note.append(caption('configurationBoundAccount'),' · ',element('code',reference.id));
 root.append(note);
}
function captureTimeoutFields(root){
 const source=state.base.source,spec=legacyJdbcProfiles[source?.type]?.captureTimeouts;
 const capture=source?.[spec?.settings];
 if(!spec||!capture?.[spec.position]||capture[spec.enabledField]===spec.disabledProfile)return;
 const path=['source',spec.settings];
 const heading=element('h4'),help=element('p',null,'subtle');
 heading.append(caption(spec.heading));help.append(caption(spec.help));
 root.append(heading);
 const inputs=[];
 for(const [name,label,fallback,min] of spec.fields){
  const input=element('input'),box=element('label');
  input.type='number';input.min=min;input.max=2147483;input.step=1;
  input.value=capture[name]??'';input.placeholder=fallback;
  input.dataset.captureTimeout=name;
  input.oninput=()=>{
   if(!state||state.saving)return;
   inputs[1].setCustomValidity('');
   put(state.document,[...path,name],input.value===''?undefined:input.valueAsNumber);
   synchronize();
  };
  box.append(caption(label),input);root.append(box);inputs.push(input);
 }
 root.append(help);
}

function validCaptureTimeouts(){
 const [query,socket]=$('configuration-fields').querySelectorAll('[data-capture-timeout]');
 if(!socket)return true;
 const spec=legacyJdbcProfiles[state.base.source?.type]?.captureTimeouts;
 socket.setCustomValidity(Number(socket.value||spec.fields[1][2])>Number(query.value||spec.fields[0][2])?'':t(spec.invalidCode));
 return query.reportValidity()&&socket.reportValidity();
}

const journalMiB=1024*1024;
function journalCapacityField(root){
 const original=state.base.journal?.maxBytes;
 const box=element('label'),input=document.createElement('input'),help=element('small',null,'subtle');
 input.type='number';
 input.step='any';
 input.required=true;
 input.value=(original??1024*journalMiB)/journalMiB;
 input.dataset.configurationJournalCapacity='';
 help.append(caption('configurationJournalCapacityHelp'));
 box.append(caption('configurationJournalCapacity'),input,help);
 input.oninput=()=>{
  if(!state||state.saving)return;
  const bytes=input.valueAsNumber*journalMiB;
  input.setCustomValidity(Number.isSafeInteger(bytes)&&bytes>0?'':t('configurationJournalCapacityInvalid'));
  if(!input.validity.valid){dirty();return;}
  put(state.document,['journal','maxBytes'],original===undefined&&bytes===1024*journalMiB?undefined:bytes);
  synchronize();
 };
 root.append(box);
}
bridge.register({
 configurationJournalCapacity:'同步日志容量上限（MiB）',
 configurationJournalCapacityHelp:'调整同步日志的逻辑容量。任务停止或暂停后可保存新版本，现有断点和回执会保留。',
 configurationJournalCapacityInvalid:'请输入大于零、可精确换算为字节的容量。',
 configurationQuotaStopRequired:'容量变更已通过预览。请先让 Worker 停止，再保存新版本。',
 configurationQuotaStop:'停止任务并保留容量修改'
},{
 configurationJournalCapacity:'Sync journal capacity (MiB)',
 configurationJournalCapacityHelp:'Adjust the logical journal quota. Save after stopping or pausing the task to retain its checkpoints and receipts.',
 configurationJournalCapacityInvalid:'Enter a positive capacity that can be expressed as an exact number of bytes.',
 configurationQuotaStopRequired:'The capacity change passed preview. Stop the Worker before saving the new revision.',
 configurationQuotaStop:'Stop task and keep capacity change'
});
function validJournalCapacity(){
 return $('configuration-fields').querySelector('[data-configuration-journal-capacity]')?.reportValidity()??true;
}

function fields(){
 const root=$('configuration-fields');root.replaceChildren();
 if(!state)return;
 const bindings=state.base.connectionBindings??state.connectionBindings??{};
 const source=element('h3');source.append(caption('configurationSource'));root.append(source);
 const named=namedSource(state.base.source?.type);
 if(named?.bindings){
  const {primary,additional}=named.bindings;
  for(const account of [additional,primary]){
   const heading=element('h4');heading.append(caption(account.label));root.append(heading);
   connectionAccountFields(root,['source',named.group,account.segment],bindings[account.key||'source']);
  }
 }else connectionAccountFields(root,['source'],bindings.source);
 captureTimeoutFields(root);
 const targets=Array.isArray(state.base.targets)?state.base.targets:[state.base.target];
 targets.forEach((target,index)=>{
  if(!target)return;
  const title=element('h3');title.dataset.configurationTarget=String(target.id||target.type||index+1);
  title.textContent=t('configurationTarget')+' · '+title.dataset.configurationTarget;root.append(title);
  const path=Array.isArray(state.base.targets)?['targets',index]:['target'];
  const binding=bindings.targets?.[target.id];
  connectionAccountFields(root,path,binding);
  if(supportsSqlReceiptRecovery(target.product)){
   const label=element('label'),choice=element('select');
   label.append(caption('businessStructurePolicy'),choice);
   for(const value of ['CREATE_IF_MISSING','USE_EXISTING']){
    const option=element('option',t('structurePolicy_'+value));
    option.value=value;option.dataset.configI18n='structurePolicy_'+value;choice.append(option);
   }
   choice.value=target.businessStructurePolicy??'CREATE_IF_MISSING';
   choice.onchange=()=>{
    if(!state||state.saving)return;
    put(state.document,[...path,'businessStructurePolicy'],choice.value==='USE_EXISTING'?choice.value:undefined);
    synchronize();
   };
   root.append(label);
  }
  if(state.crossRouteProfile&&index===0&&target.tableRoutes?.length===1){
   textField(root,'configurationCrossRouteUrl',[...path,'url'],{keepBlank:true});
   textField(root,'configurationCrossRouteNamespace',[...path,'tableRoutes',0,'targetNamespace']);
   textField(root,'configurationCrossRouteTable',[...path,'tableRoutes',0,'targetTable']);
   textField(root,'configurationCrossRouteManagement',[...path,'metadataSchema']);
  }
  if(!binding?.id&&target.messaging&&('token'in target.messaging||(window.RivomeshLegacyMessages?.products?.[target.product]?.destination?.tokenWithoutUsername||window.RivomeshLegacyMessages?.brokerWizards?.[target.product]?.unboundToken)))
   secretField(root,'configurationToken',[...path,'messaging','token']);
 });
 if(state.base.formatVersion===1)journalCapacityField(root);
 for(const[name,label,fallback,min,max]of [['chunkSize','configurationChunk',1000,1,state.base.formatVersion===1?10000:100000],['pollIntervalMillis','configurationPoll',state.base.formatVersion===1?200:1000,10,600000],['retryDelayMillis','configurationRetry',state.base.formatVersion===1?2000:5000,10,600000]]){const original=state.base[name],box=element('label'),input=document.createElement('input');box.append(caption(label),input);input.type='number';input.min=min;input.max=max;input.value=original??fallback;input.dataset.configurationNumber=name;input.oninput=()=>{if(!state||state.saving)return;put(state.document,[name],original===undefined&&input.value===String(fallback)?undefined:Number(input.value));synchronize();};root.append(box);}}

const revisionPanel=element('section',null,'configuration-revisions');
revisionPanel.hidden=true;
$('configuration-fields').before(revisionPanel);
const bindingSection=element('details',null,'hidden');
bindingSection.id='configuration-bindings';
const bindingHeading=element('summary');bindingHeading.append(caption('configurationBindings'));
const bindingHelp=element('p',null,'subtle');bindingHelp.append(caption('configurationBindingHelp'));
const bindingFields=element('div',null,'form-grid'),bindingActions=element('div',null,'detail-actions');
const bindingNote=element('p',null,'subtle'),bindingError=element('p',null,'error');
bindingNote.setAttribute('role','status');bindingError.setAttribute('role','alert');
function bindingButton(key){const button=element('button',t(key),'quiet');button.type='button';button.dataset.configI18n=key;return button;}
const bindingLoad=bindingButton('configurationBindingLoad'),bindingReview=bindingButton('configurationBindingReview');
const bindingReset=bindingButton('configurationBindingReset');
bindingActions.append(bindingLoad,bindingReview,bindingReset);
bindingSection.append(bindingHeading,bindingHelp,bindingFields,bindingNote,bindingActions,bindingError);
revisionPanel.after(bindingSection);
const sourceRepairStop=bindingButton('taskStopIntent');
sourceRepairStop.id='configuration-repair-stop';
sourceRepairStop.hidden=true;
$('configuration-state').after(sourceRepairStop);
const sourceRepairCreate=bindingButton('configurationSourceRepairCreate');
sourceRepairCreate.hidden=true;
bindingActions.prepend(sourceRepairCreate);
sourceRepairStop.onclick=async()=>{
 if(!state||sourceRepairStop.hidden||sourceRepairStop.disabled)return;
 const model=state,task=currentTask();
 const quota=model.quotaPreviewed?model.document.journal.maxBytes:undefined;
 model.stopping=true;refreshState();
 try{
  const result=await bridge.command(task,task.desired==='ARCHIVED'?'RESTORE_ARCHIVED_TASK':'STOP');
  if(result&&state===model){
   const updated=result.id===task.id&&result.revision?result:currentTask();
   await open(updated,model.section,quota);
  }
 }finally{
  if(state===model){model.stopping=false;refreshState();}
 }
};
sourceRepairCreate.onclick=async()=>{
 if(state?.section!=='source-repair'||sourceRepairCreate.disabled)return;
 const model=state,editor=model.bindingEditor,slot=editor.slots[0];
 editor.error='';editor.openingSource=true;refreshBindingState();
 try{
  await window.RivomeshConnections.openSourceRepair(slot.product,slot.endpoint,model.document.source.database,
   ()=>state===model, saved=>{
    if(state!==model)return;
    const entry=connectionEntry(saved);
    if(!matchesBinding(slot,entry))return;
    editor.catalog.set(entry.id,entry);editor.loaded=true;
    slot.selection=bindingReference(entry,slot.role);
    editor.sourceCreated=true;
    dirty();renderBindingOptions();slot.select.focus();
   });
 }catch(error){
  if(state===model)editor.error=error.message;
 }finally{
  if(state===model){editor.openingSource=false;refreshBindingState();}
 }
};

function mayEditBindings(){return Boolean(state?.bindingEditor)&&!state.stopping&&can('TASK_CONFIG')&&canManageBindings()&&stopped();}
function hasManualDraft(){return $('configuration-document').value!==state.initialDocument||state.restore||state.backup||state.imported;}
function bindingReference(value,role){
 if(!value||typeof value.id!=='string'||!value.id||typeof value.revision!=='string'||!value.revision
    ||value.role&&value.role!==role)return null;
 return {id:value.id,revision:value.revision,role};
}
function bindingUpgrade(slot,entry){
 const profile=window.RivomeshLegacyJdbcProfiles?.[entry?.product]?.bindingUpgrade;
 return profile?.from===slot.product&&(!profile.equalEndpoint||slot.endpoint&&entry.endpoint===slot.endpoint)
  ?profile:null;
}
function matchesBinding(slot,entry){
 return entry?.roles.includes(slot.role)&&(entry.product===slot.product||bindingUpgrade(slot,entry))
  &&(!slot.sourceRepair||!slot.endpoint||slot.endpoint===entry.endpoint);
}
function newBindingSlot(editor,key,label,product,role,prior,subscription=null,endpoint=null){
 const group=element('div'),field=element('label'),title=element('span'),select=element('select');
 const details=element('p',null,'subtle');details.id='configuration-binding-info-'+editor.slots.length;
 select.dataset.configurationBinding=key;
 if(subscription!==null)select.dataset.configurationSubscription=subscription;
 select.setAttribute('aria-describedby',details.id);
 const slot={key,label,product,role,prior:bindingReference(prior,role),selection:null,subscription,endpoint,title,select,details};
 select.onchange=()=>{
  if(state?.bindingEditor!==editor||!mayEditBindings()||state.saving||hasManualDraft())return;
  const selected=editor.catalog.get(select.value);
  slot.selection=matchesBinding(slot,selected)?bindingReference(selected,role):null;
  editor.sourceCreated=false;
  dirty();renderBindingOptions();
 };
 field.append(title,select);group.append(field,details);
 const batch=window.RivomeshConnectionBatch?.button(slot.prior?.id,state.id);
 if(batch){slot.batch=batch;group.append(batch);}
 bindingFields.append(group);editor.slots.push(slot);
}
function initializeBindings(data){
 if(!canManageBindings())return;
 const config=data.config;
 if(!Array.isArray(config?.targets)||!config.source)return;
 const prior=config.connectionBindings??data.connectionBindings??{};
 const editor={slots:[],catalog:new Map(),pinned:new Map(),loaded:false,loading:false,next:null,error:''};
 const source=String(config.source.type??defaultTaskSource).toUpperCase();
 const sourceRepair=state.section==='source-repair';
 const sourceProfile=window.RivomeshLegacyJdbcProfiles?.[source];
 const binding=sourceProfile?.sourceBinding;
 if(sourceRepair&&!binding?.repair)return;
 if(binding?.enabled||sourceProfile?.legacyCatalog||sourceProfile?.namedTableSource||window.RivomeshLegacyMessages?.brokerWizards?.[source]?.revisionSource||bridge.catalogSnapshot?.(source)||window.RivomeshLegacyMessages?.products?.[source]?.source){
  const url=binding?.endpointGroup?config.source[binding.endpointGroup]?.url:null;
  const endpoint=typeof url==='string'&&url.startsWith('jdbc:')?url:null;
  const pair=namedSource(source)?.bindings;
  editor.sourcePair=pair;
  newBindingSlot(editor,'source',pair?.primary.label||'configurationSource',source,'SOURCE',prior.source,null,endpoint);
  editor.slots.at(-1).sourceRepair=sourceRepair;
  if(pair){const additional=pair.additional;newBindingSlot(editor,additional.key,additional.label,source,'SOURCE',prior[additional.key]);}
 }
 for(const target of sourceRepair?[]:config.targets){
  if(typeof target?.id!=='string'||typeof target.product!=='string')continue;
  newBindingSlot(editor,'target','configurationTarget',target.product,'SINK',prior.targets?.[target.id],target.id,
   typeof target.url==='string'?target.url:null);
 }
 const journalProduct=config.journal?.product??defaultJdbcWorkspace;
 if(!sourceRepair&&config.journal?.mode==='EXTERNAL'&&
    ((supportsSqlReceiptRecovery(journalProduct)||window.RivomeshLegacyJdbcProfiles?.[journalProduct]?.legacyCatalog)||bridge.providedJournal?.(journalProduct))){
  newBindingSlot(editor,'journal','connectionJournalChoice',journalProduct,'SINK',prior.journal);
 }
 if(!editor.slots.length)return;
 state.bindingEditor=editor;
 bindingSection.classList.remove('hidden');
 if(sourceRepair){
  $('configuration-plan').before(bindingSection);
  bindingHeading.firstElementChild.dataset.configI18n='configurationSource';
  bindingHelp.firstElementChild.dataset.configI18n='configurationSourceRepairHelp';
  translate();
 }
 if(sourceRepair||state.section==='bindings')bindingSection.open=true;
 renderBindingOptions();
 if(tenantEditor())void loadTenantCatalog(editor);
 else if(!sourceRepair)void loadPinnedRevisions(editor);
}
function connectionEntry(row){
 if(typeof row?.id!=='string'||typeof row.revision!=='string'||typeof row.product!=='string')return null;
 return {id:row.id,revision:row.revision,product:row.product,endpoint:row.endpoint,
  name:typeof row.name==='string'?row.name:row.id,roles:Object.keys(row.roles??{})};
}
function renderAdditionPicker(editor){
 if(state.section!=='addition')return;
 const label=element('label'),select=element('select');
 label.dataset.additionPin='';
 select.append(new Option(t('additionPin'),''));
 for(const row of editor.catalog.values()){
  if(row.roles.includes('SINK'))select.append(new Option(row.name+' · '+row.product+' · '+row.id,row.id));
 }
 label.append(element('span',t('additionPinHelp')),select);
 $('configuration-addition-guidance').append(label);
 select.onchange=()=>{
  const row=editor.catalog.get(select.value);
  if(!row||state?.bindingEditor!==editor||state.saving)return;
  const input=$('configuration-document');
  try{
   const draft=JSON.parse(input.value),prior=state.originalTargetIds,target=draft.targets.at(-1);
   if(draft.targets.length!==prior.length+1||!prior.every((id,i)=>draft.targets[i].id===id)||
      !target.id||prior.includes(target.id)||target.product!==row.product)throw new Error();
   const pins=draft.connectionBindings;
   pins.targets={...pins.targets,[target.id]:{id:row.id,revision:row.revision,role:'SINK'}};
   input.value=JSON.stringify(draft,null,2);
   input.dispatchEvent(new Event('input',{bubbles:true}));
  }catch{
   select.value='';
   $('configuration-error').textContent=t('additionPinInvalid');
  }
 };
}
async function loadTenantCatalog(editor){
 editor.loading=true;
 try{
  let after='';
  do{
   const result=await api('/wizard-connections?limit=50'+(after?'&after='+encodeURIComponent(after):''));
   if(state?.bindingEditor!==editor)return;
   for(const row of result.connections){
    const entry=connectionEntry(row);
    if(entry)editor.catalog.set(entry.id,entry);
   }
   after=result.next&&result.next!==after?result.next:'';
  }while(after);
  for(const slot of editor.slots)if(slot.prior)
   editor.pinned.set(slot.prior.id,dataRevisionResult(slot.prior.id,editor.catalog.get(slot.prior.id)));
  editor.loaded=true;
  renderAdditionPicker(editor);
 }catch(error){editor.error=error.message;}
 finally{if(state?.bindingEditor===editor){editor.loading=false;renderBindingOptions();}}
}
async function loadPinnedRevisions(editor){
 const g=state.generation;
 const ids=[...new Set(editor.slots.filter(slot=>slot.prior).map(slot=>slot.prior.id))];
 for(let i=0;i<ids.length;i+=4){
  await Promise.all(ids.slice(i,i+4).map(async id=>{
   try{
    const entry=connectionEntry(await api('/connections/'+encodeURIComponent(id)));
    if(current(g))editor.pinned.set(id,dataRevisionResult(id,entry));
   }catch(error){
    if(current(g))editor.pinned.set(id,{error:error.status===404?'configurationRevisionMissing':'configurationRevisionUnavailable'});
   }
  }));
  if(!current(g))return;
  renderConnectionRevisions();
 }
}
function dataRevisionResult(id,entry){
 return entry?.id===id?{entry}:{error:'configurationRevisionUnavailable'};
}
function renderConnectionRevisions(){
 const editor=state?.bindingEditor;
 const slots=editor?.slots.filter(slot=>slot.prior)||[];
 revisionPanel.hidden=!slots.length;
 if(!slots.length){revisionPanel.replaceChildren();return;}
 const title=element('h3');title.append(caption('configurationRevisions'));
 const list=element('ul');
 const expanded=new Set([...revisionPanel.querySelectorAll('details[open]')].map(row=>row.dataset.revisionSlot));
 for(const slot of slots){
  const result=editor.pinned.get(slot.prior.id),entry=result?.entry;
  const usable=matchesBinding(slot,entry),changed=usable&&entry.revision!==slot.prior.revision;
  const item=element('li'),key=element('strong',t(slot.label)+(slot.subscription===null?'':' · '+slot.subscription));
  const head=element('div',null,'configuration-revision-heading');
  const status=!entry?result?.error||'pending':!usable?'configurationRevisionIncompatible'
   :changed?'configurationRevisionChanged':'configurationRevisionMatches';
  head.append(key,element('span',t(status),usable&&!changed?'badge good':'badge'));
  item.append(head,element('p',entry?.name||slot.prior.id,'subtle'));

  const details=element('details',null,'configuration-revision-ids');
  details.dataset.revisionSlot=slot.subscription===null?slot.key:slot.key+':'+slot.subscription;
  details.open=expanded.has(details.dataset.revisionSlot);
  const current=element('p',t('configurationRevisionCurrent')+' · ','subtle');
  current.append(element('code',slot.prior.id+' · '+slot.prior.revision));
  details.append(element('summary',t('configurationRevisionIds')),current);
  if(entry&&entry.revision!==slot.prior.revision){
   const latest=element('p',t('configurationRevisionLatest')+' · ','subtle');
   latest.append(element('code',entry.revision));
   details.append(latest);
  }
  item.append(details);
  if(changed){
   const action=bindingButton('configurationRevisionReviewLatest');
   action.dataset.previewConnectionRevision=slot.subscription||slot.key;
   action.disabled=!mayEditBindings()||state.saving||editor.loading||hasManualDraft();
   if(!stopped())action.title=t('configurationRevisionStopFirst');
   else if(hasManualDraft())action.title=t('configurationBindingManualPending');
   action.onclick=()=>{
    if(state?.bindingEditor!==editor||action.disabled)return;
    editor.catalog.set(entry.id,entry);
    slot.selection=bindingReference(entry,slot.role);
    bindingSection.open=true;
    dirty();renderBindingOptions();
    bindingReview.click();
    bindingSection.scrollIntoView?.({block:'nearest'});
   };
   item.append(action);
   if(action.title)item.append(element('p',action.title,'subtle'));
  }
  list.append(item);
 }
 revisionPanel.replaceChildren(title,list);
}
function renderBindingOptions(){
 const editor=state?.bindingEditor;if(!editor)return;
 const revision=t('configurationBindingRevision');
 for(const slot of editor.slots){
  const role=t(slot.role==='SOURCE'?'configurationBindingSourceRole':'configurationBindingSinkRole');
  slot.title.textContent=t(slot.label)+(slot.subscription===null?'':' · '+slot.subscription);
  const entries=[...editor.catalog.values()].filter(entry=>matchesBinding(slot,entry)
   &&(!slot.sourceRepair||entry.id!==slot.prior?.id||entry.revision!==slot.prior.revision));
  const keep=element('option',t('configurationBindingKeep'));keep.value='';
  const options=entries.map(entry=>{
   const upgrade=bindingUpgrade(slot,entry);
   const profile=upgrade?.label?` · ${t(upgrade.label)}`:'';
   const item=element('option',`${entry.name} · ${entry.id} · ${role} · ${revision} ${entry.revision}${profile}`);
   item.value=entry.id;return item;
  });
  slot.select.replaceChildren(keep,...options);slot.select.value=slot.selection?.id??'';
  const badge=ref=>`${ref.id} · ${role} · ${revision} ${ref.revision}`;
  const initial=slot.prior?`${t('configurationBindingCurrent')} · ${badge(slot.prior)}`:`${t('configurationBindingNoCurrent')} · ${role}`;
  const pending=slot.selection?` · ${t('configurationBindingChange')} · ${badge(slot.selection)}`:'';
  const empty=editor.loaded&&entries.length===0?` · ${t('configurationBindingNoMatch')}`:'';
  const upgrade=Object.values(window.RivomeshLegacyJdbcProfiles||{}).map(profile=>profile.bindingUpgrade).find(profile=>profile?.from===slot.product&&profile.help);
  const conversion=upgrade&&slot.endpoint?` ${t(upgrade.help)}`:'';
  slot.details.textContent=initial+pending+empty+conversion;
  if(slot.batch)slot.batch.textContent=t('connectionBatch');
 }
 refreshBindingState();
}
function bindingPatch(editor){
 const changed={};
 for(const slot of editor.slots){
  const ref=slot.selection;
  if(!ref||ref.id===slot.prior?.id&&ref.revision===slot.prior.revision)continue;
  if(slot.key==='target') (changed.targets??=Object.create(null))[slot.subscription]=ref;
  else changed[slot.key]=ref;
 }
 return changed;
}
function validBindingPair(editor,patch){
 const key=editor.sourcePair?.additional.key;
 const root=editor.slots.find(slot=>slot.key===key);
 if(!root||!patch.source&&!patch[key])return true;
 const source=editor.slots.find(slot=>slot.key==='source');
 const left=patch.source??source.prior,right=patch[key]??root.prior;
 return Boolean(left&&right&&left.id!==right.id);
}
function refreshBindingState(){
 const editor=state?.bindingEditor;if(!editor)return;
 const draft=hasManualDraft(),allowed=mayEditBindings()&&!state.saving&&!draft;
 const patch=bindingPatch(editor),pending=Object.keys(patch).length>0,valid=validBindingPair(editor,patch);
 for(const slot of editor.slots){
  slot.select.disabled=!allowed||!editor.loaded||editor.loading;
  if(slot.batch)slot.batch.disabled=!allowed||pending||editor.loading;
 }
 bindingLoad.dataset.configI18n=editor.loading?'pending':editor.loaded?'configurationBindingMore':'configurationBindingLoad';
 bindingLoad.textContent=t(bindingLoad.dataset.configI18n);
 bindingLoad.classList.toggle('hidden',editor.loaded&&!editor.next);
 bindingLoad.disabled=!allowed||editor.loading;
 bindingReview.disabled=!allowed||!pending||!valid||editor.loading;
 bindingReset.disabled=!allowed||!editor.slots.some(slot=>slot.selection)||editor.loading;
 sourceRepairCreate.hidden=state.section!=='source-repair'||!editor.slots[0].endpoint||!window.RivomeshConnections?.openSourceRepair;
 sourceRepairCreate.disabled=!allowed||editor.loading||editor.openingSource;
 bindingNote.textContent=draft?t('configurationBindingManualPending')
  :!valid?t(editor.sourcePair.editorInvalid):editor.sourceCreated&&pending?t('configurationSourceRepairSelected'):'';
 bindingError.textContent=editor.error;
 renderConnectionRevisions();
}
async function loadBindingCatalog(){
 const editor=state?.bindingEditor;
 if(!editor||editor.loading||editor.loaded&&!editor.next||!mayEditBindings()||state.saving||hasManualDraft())return;
 if(tenantEditor())return loadTenantCatalog(editor);
 const g=state.generation,after=editor.next;
 editor.loading=true;editor.error='';refreshBindingState();
 try{
  const result=await api('/connections?limit=50'+(after?'&after='+encodeURIComponent(after):''));
  if(!current(g))return;
  for(const row of Array.isArray(result?.connections)?result.connections:[]){
   const entry=connectionEntry(row);
   if(!entry)continue;
   editor.catalog.set(entry.id,entry);
   if(editor.pinned.has(entry.id))editor.pinned.set(entry.id,{entry});
  }
  editor.loaded=true;editor.next=typeof result?.next==='string'&&result.next!==after?result.next:null;
 }catch(error){if(current(g))editor.error=error.message;}
 finally{if(current(g)){editor.loading=false;renderBindingOptions();}}
}
bindingSection.ontoggle=()=>{if(bindingSection.open&&!state?.bindingEditor?.loaded)loadBindingCatalog();};
bindingLoad.onclick=loadBindingCatalog;
bindingReset.onclick=()=>{
 if(!mayEditBindings()||state.saving||hasManualDraft())return;
 for(const slot of state.bindingEditor.slots)slot.selection=null;
 dirty();renderBindingOptions();
};
bindingReview.onclick=async()=>{
 if(!mayEditBindings()||state.saving||hasManualDraft())return;
 const editor=state.bindingEditor,bindings=bindingPatch(editor);
 if(editor.loading||!Object.keys(bindings).length||!validBindingPair(editor,bindings))return;
 const g=state.generation,body={expectedRevision:state.revision,bindings};
 dirty();state.saving=true;refreshState();
 try{
  const result=await api('/tasks/'+encodeURIComponent(state.id)+'/configuration/connections/validate',{
   method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
  if(!current(g))return;
  state.bindingChange=body;showPreview(result);
 }catch(error){if(current(g))$('configuration-error').textContent=error.message;}
 finally{if(current(g)){state.saving=false;refreshState();}}
};

function saveLabel(){return state?.bindingChange?'configurationBindingSave':state?.additionApproval?'applyTargetAddition':state?.routeCutover?'applyRouteCutover':state?.restore||state?.backup?'restoreConfiguration':'saveConfiguration';}
function additionReview(result){
 if(result.targetAdditionReview)return result.targetAdditionReview;
 if(state.restore||state.backup||state.bindingChange||state.imported)return null;
 const before=state.originalTargetIds,next=state.document?.targets;
 if(!before||!Array.isArray(next)||next.length!==before.length+1||!before.every((id,i)=>id===next[i]?.id))return null;
 return {status:'UNSUPPORTED',code:'TARGET_ADDITION_REVIEW_UNAVAILABLE',targetId:next.at(-1)?.id};
}
function showAdditionReview(root,review){
 const labels={READY:'configurationAdditionReady',BLOCKED:'configurationAdditionBlocked',
  ALREADY_APPLIED:'configurationAdditionApplied',UNSUPPORTED:'configurationAdditionUnsupported'};
 const panel=element('section',null,review.status==='READY'||review.status==='ALREADY_APPLIED'?'callout':'callout warning');
 panel.dataset.targetAdditionStatus=review.status;
 const heading=element('strong');
 heading.append(caption(labels[review.status]||'configurationAdditionBlocked'));
 if(review.targetId)heading.append(' · '+review.targetId);
 panel.append(heading);
 const reason=additionReasonGroups[review.code]||review.code,localized=reason&&t(reason);
 const detail=element('p',localized&&localized!==reason?localized:review.nextAction||explain(review.code));
 if(localized&&localized!==reason)detail.dataset.configI18n=reason;
 panel.append(detail);
 if(review.observedStartSequence!=null){
  const sequence=element('p');
  sequence.append(caption('configurationAdditionSequence'),' ',element('code',review.observedStartSequence));
  panel.append(sequence);
 }
 if(review.readOnly){
  const scope=element('p',null,'subtle');scope.append(caption('configurationAdditionOwnerReadOnly'));panel.append(scope);
 }
 root.append(panel);
}
function showProductReadiness(root,review,profile){
 const panel=element('section',null,review.status==='OBSERVED'?'callout':'callout warning');
 const heading=element('strong');
 heading.append(caption(profile.heading));
 if(review.targetId)heading.append(' · '+review.targetId);
 const reason=additionReasonGroups[review.code]||review.code;
 const localized=reason&&t(reason);
 const detail=element('p',localized&&localized!==reason?localized:review.nextAction||explain(review.code));
 if(localized&&localized!==reason)detail.dataset.configI18n=reason;
 const evidence=element('dl');
 for(const [field,key] of profile.facts)if(review[field]!=null){
  const value=review[field];
  const label=element('dt');label.append(caption(key));
  evidence.append(label,element('dd',String(value)));
 }
 panel.append(heading,detail);
 if(evidence.children.length)panel.append(evidence);
 const scope=element('p',null,'subtle');
 scope.append(caption(profile.scope));
 panel.append(scope);
 root.append(panel);
}
function showPreview(result){
 const root=$('configuration-preview');root.replaceChildren();root.classList.remove('hidden');
 if(state.restore)root.append(element('strong',t('configurationRestoreSelected')+state.restore.version));
 if(state.backup)root.append(element('strong',t('configurationBackupSelected')));
 if(state.imported)root.append(element('strong',t('configurationImportSelected')+' · '+state.imported.name));
 const readinessProfile=productReadinessProfiles.find(profile=>result[profile.key]);
 const readiness=readinessProfile?result[readinessProfile.key]:null;
 const paths=result.changedPaths||[];
 const addition=readiness?null:additionReview(result);
 const proof=addition?.readOnly?addition.clusterApproval:addition?.approval;
 const proofPattern=addition?.readOnly?/^ratis\.[a-f0-9]{64}\.[a-f0-9]{64}$/:/^[a-f0-9]{64}\.[a-f0-9]{64}$/;
 state.additionApproval=addition?.status==='READY'&&typeof proof==='string'&&proofPattern.test(proof)
  &&!state.restore&&!state.backup&&!state.bindingChange?proof:null;
 state.routeCutover=Boolean(result.routeCutoverAvailable)&&!state.restore&&!state.backup&&!state.bindingChange&&!addition&&!readiness;
 if(readiness)showProductReadiness(root,readiness,readinessProfile);
 else if(addition)showAdditionReview(root,addition);
 else root.append(element('p',t(state.routeCutover?'configurationRouteHelp':result.migrationRequired?'configurationMigration':'configurationCanApply')));
 if(state.routeCutover&&paths.some(path=>/^\/targets\/\d+\/tableRoutes\/\d+\/shardCount$/.test(path)))
  root.append(element('p',t('configurationHashReshapeDrain'),'callout warning'));
 if(result.routeCutoverBlocker)root.append(element('p',explain(result.routeCutoverBlocker),'callout warning'));
 const upgraded=state.bindingChange&&!result.migrationRequired&&state.bindingEditor.slots
  .map(slot=>slot.selection&&bindingUpgrade(slot,state.bindingEditor.catalog.get(slot.selection.id))).find(Boolean);
 if(upgraded?.verified)root.append(element('p',t(upgraded.verified),'subtle'));
 if(!paths.length&&!readiness)root.append(element('p',t('configurationNoChanges')));
 else if(paths.length){
  const list=element('ul');for(const path of paths)list.append(element('li',path));
  root.append(element('strong',t('configurationChanges')),list);
 }
 state.migration=Boolean(result.migrationRequired)||Boolean(addition)||Boolean(readiness);state.validated=true;state.request=requestId();
 state.quotaPreviewed=!state.migration&&!state.restore&&!state.backup&&!state.imported&&!state.bindingChange
  &&paths.length===1&&paths[0]==='/journal/maxBytes'&&Number.isSafeInteger(state.document.journal?.maxBytes);
 $('configuration-save').textContent=t(saveLabel());refreshState();
}
function renderHistory(items,append){const root=$('configuration-history');if(!append)root.replaceChildren();if(!items.length&&!root.children.length)root.append(element('p',t('configurationNoHistory'),'subtle'));for(const version of items){const row=element('article',null,'configuration-version'),description=element('p',t(version.action)+' · '+(version.createdAt?new Date(version.createdAt).toLocaleString():'')+(version.actorId?' · '+version.actorId:'')),id=element('code',version.version),button=element('button',t('previewRestore'));button.type='button';button.dataset.configI18n='previewRestore';button.onclick=async()=>{if(!state||state.saving)return;if(state.bindingChange)dirty();const g=state.generation,serial=state.serial||0;try{const result=await api('/tasks/'+encodeURIComponent(state.id)+'/configuration/restore/validate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({reference:version.reference,expectedRevision:state.revision})});if(!current(g)||(state.serial||0)!==serial)return;state.restore=version;state.backup=null;state.imported=null;showPreview(result);}catch(error){if(current(g))$('configuration-error').textContent=error.message;}};if(version.active)row.append(element('strong',t('configurationActive'),'badge good'));if(version.desired)row.append(element('span',t('configurationDesired'),'badge'));row.append(description,id,button);root.append(row);}}
async function history(append=false){if(!state)return;const g=state.generation,cursor=append?state.cursor:null;try{const data=await api('/tasks/'+encodeURIComponent(state.id)+'/configuration/history'+(cursor?'?cursor='+encodeURIComponent(cursor):''));if(!current(g))return;state.cursor=data.nextCursor;renderHistory(data.versions||[],append);$('configuration-more').classList.toggle('hidden',!state.cursor);}catch(error){if(current(g))$('configuration-history').textContent=t('configurationHistoryFailed')+' '+error.message;}}
function clear(){
 $('configuration-advanced').hidden=false;
 $('configuration-fields').classList.remove('configuration-read-only');
 state=null;generation++;
 delete dialog.dataset.sourceRepair;
 sourceRepairStop.hidden=true;
 sourceRepairCreate.hidden=true;
 bindingHeading.firstElementChild.dataset.configI18n='configurationBindings';
 bindingHelp.firstElementChild.dataset.configI18n='configurationBindingHelp';
 revisionPanel.after(bindingSection);
 $('configuration-check').hidden=false;
 $('configuration-fields').hidden=false;
 $('configuration-history-heading').hidden=false;
 if(!$('configuration-addition-guidance').hidden)$('configuration-advanced').open=false;
 $('configuration-addition-guidance').hidden=true;
 const routeGuide=$('configuration-route-guidance');
 routeGuide.hidden=true;
 routeGuide.open=false;
 rekeyPanel.open=false;rekeyPanel.classList.add('hidden');$('configuration-bucket-expansion-help').hidden=true;rekeyFields.forEach(input=>input.value='');clearRekeyPreview();bindingSection.open=false;bindingSection.classList.add('hidden');revisionPanel.hidden=true;revisionPanel.replaceChildren();$('configuration-plan').hidden=true;$('configuration-plan-summary').replaceChildren();bindingFields.replaceChildren();bindingNote.textContent='';bindingError.textContent='';$('configuration-backup-key').value='';$('configuration-backup-file').value='';$('configuration-import-file').value='';$('configuration-backup').open=false;$('configuration-document').value='';$('configuration-fields').replaceChildren();$('configuration-history').replaceChildren();$('configuration-preview').replaceChildren();$('configuration-mapping-preview').replaceChildren();$('configuration-cross-route-preview').replaceChildren();$('configuration-mapping-check').disabled=true;$('configuration-cross-route-check').disabled=true;$('configuration-cross-route-check').classList.add('hidden');$('configuration-error').textContent='';$('configuration-more').classList.add('hidden');$('configuration-preview').classList.add('hidden');$('configuration-controls').disabled=false;}
function close(){window.RivomeshConnectionBatch?.close();clear();dialog.close();}
async function open(task,section=null,quota){
 if(!can('TASK_CONFIG')||section&&section!=='quota'&&!canManageBindings())return;
 clear();
 const g=++generation;
 state={id:task.id,task,generation:g,saving:false,validated:false,section};
 $('configuration-title').textContent=t(section==='source-repair'?'editSourceCredentials':'configuration')+' · '+task.id;
 const bindingsOnly=tenantEditor()&&section==='bindings';
 $('configuration-check').hidden=section==='source-repair'||bindingsOnly;
 $('configuration-fields').hidden=bindingsOnly;
 $('configuration-advanced').hidden=bindingsOnly;
 $('configuration-history-heading').hidden=bindingsOnly;
 if(section==='source-repair')dialog.dataset.sourceRepair='';
 refreshState();
 $('configuration-addition-guidance').querySelector('[data-addition-pin]')?.remove();
 $('configuration-addition-guidance').hidden=section!=='addition';
 $('configuration-route-guidance').hidden=section!=='routes';
 if(section==='addition')$('configuration-advanced').open=true;
 bridge.showManagedDialog(dialog);
 translate();
 try{
  const data=await api('/tasks/'+encodeURIComponent(task.id)+'/configuration'+(tenantEditor()&&section==='bindings'?'/connections':''));
  if(!current(g))return;
  state.revision=data.revision;
  state.rekeyProfile=legacyJdbcProfiles[data.config?.targets?.[0]?.product]?.managedRekey;
  state.rekeyAvailable=Boolean(state.rekeyProfile&&data[state.rekeyProfile.available]===true);
  state.reviewOwner=data.ownerNodeId||task.ownerNodeId;
  state.savedConfig=clone(data.config);state.base=state.savedConfig;state.document=clone(data.config);
  if(data.readOnly){
   state.readOnly=true;
   state.problem=data.problem||'NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED';
   $('configuration-advanced').hidden=true;
   const contents=$('configuration-fields');
   contents.classList.add('configuration-read-only');
   contents.replaceChildren(element('pre',JSON.stringify(data.config,null,2)));
   renderSavedPlan();
   refreshState();
   return;
  }
  state.connectionBindings=data.connectionBindings;
  state.originalTargetIds=data.config.targets?.map(target=>target.id);
  state.crossRouteProfile=crossRouteProfile(data.config);
  state.bucketExpansionProfile=Boolean(bridge.session?.()?.ratisTaskCommands)&&can('ACCOUNT_ADMIN')&&bucketExpansionProfile(data.config);
  fields();renderSavedPlan();
  state.initialDocument=JSON.stringify(state.document,null,2);
  $('configuration-document').value=state.initialDocument;
  initializeBindings(data);
  refreshState();
  const capacity=$('configuration-fields').querySelector('[data-configuration-journal-capacity]');
  if(quota!==undefined&&capacity&&state.document.journal?.maxBytes!==quota){
   capacity.value=quota/journalMiB;
   capacity.dispatchEvent(new Event('input'));
   $('configuration-check').click();
  }
  if(section!=='source-repair'&&!(tenantEditor()&&section==='bindings'))await history();
 }catch(error){if(current(g))$('configuration-error').textContent=error.message;}
}
function renderSavedPlan(){
 const saved=state?.savedConfig;
 if(!saved||!bridge.renderTaskPlan)return;
 $('configuration-plan').hidden=false;
 bridge.renderTaskPlan($('configuration-plan-summary'),saved,saved.connectionBindings??state.connectionBindings);
}
function translate(){$('configuration-route-manual').href=bridge.publicPath('/operations/'+document.documentElement.lang+'/pipeline');dialog.querySelectorAll('[data-config-i18n]').forEach(node=>node.textContent=t(node.dataset.configI18n));dialog.querySelectorAll('[data-config-placeholder]').forEach(node=>node.placeholder=t(node.dataset.configPlaceholder));dialog.querySelectorAll('[data-configuration-target]').forEach(node=>node.textContent=t('configurationTarget')+' · '+node.dataset.configurationTarget);if(state)$('configuration-title').textContent=t('configuration')+' · '+state.id;$('configuration-save').textContent=t(saveLabel());renderSavedPlan();renderBindingOptions();refreshState();window.RivomeshConnectionBatch?.translate();}
$('configuration-close').onclick=close;dialog.addEventListener('cancel',clear);$('configuration-reload').onclick=()=>{const task=currentTask();if(task)open(task,state.section);};$('configuration-more').onclick=()=>history(true);
$('configuration-show-history').onclick=()=>{
 const heading=$('configuration-history-heading');
 heading.focus({preventScroll:true});
 heading.scrollIntoView?.({block:'start'});
};
$('configuration-document').addEventListener('input',()=>{if(!state||state.saving)return;dirty();try{const value=JSON.parse($('configuration-document').value);if(!value||typeof value!=='object'||Array.isArray(value))throw new Error();state.document=value;state.base=clone(value);fields();}catch(error){$('configuration-error').textContent=t('configurationJsonInvalid');$('configuration-fields').querySelectorAll('input,select').forEach(input=>input.disabled=true);}});
$('configuration-check').onclick=async()=>{if(!state?.document||state.saving||!validCaptureTimeouts()||!validJournalCapacity())return;if(state.bindingChange)dirty();const g=state.generation,serial=state.serial||0;try{const value=JSON.parse($('configuration-document').value);if(!value||typeof value!=='object'||Array.isArray(value))throw new Error(t('configurationJsonInvalid'));const result=await api('/tasks/'+encodeURIComponent(state.id)+'/configuration/validate',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({config:value,expectedRevision:state.revision})});if(!current(g)||(state.serial||0)!==serial)return;state.document=value;state.restore=null;state.backup=null;state.imported=null;showPreview(result);}catch(error){if(current(g))$('configuration-error').textContent=error.message;}};
bridge.register({pinFidelityPlan:'将已核验计划填入草稿'},{pinFidelityPlan:'Apply verified plan to draft'});
async function runDraftReview(path,root,render){
 if(!state?.revision||state.saving||state.mappingPending||!can('TASK_CONFIG'))return;
 const draft=state,serial=draft.serial;
 const stillCurrent=()=>current(draft.generation)&&draft.serial===serial;
 draft.mappingPending=true;refreshState();root.replaceChildren(element('p',t('pending'),'subtle'));
 try{
  const config=JSON.parse($('configuration-document').value);
  if(!config||typeof config!=='object'||Array.isArray(config))throw new Error(t('configurationJsonInvalid'));
  const result=await api('/tasks/'+encodeURIComponent(draft.id)+'/configuration/'+path,{
   method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},
   body:JSON.stringify({config,expectedRevision:draft.revision})});
  if(!stillCurrent())return;
  render(root,result);
  const info=result.projectionPreview?.fidelity;
  if(path==='preview-mapping'&&info?.origin==='EDIT_DRAFT'&&info.admitted&&!info.pinned&&info.reference){
   const apply=bindingButton('pinFidelityPlan');
   apply.onclick=()=>{
    if(!stillCurrent())return;
    draft.document={...config,fidelityPlan:info.reference};
    synchronize();
   };
   root.append(apply);
  }
 }catch(error){
  const reason=path==='review-cross-database-route'?crossRouteReasons[error.code]:null;
  if(stillCurrent())root.replaceChildren(element('p',reason?t(reason)
   :error instanceof SyntaxError?t('configurationJsonInvalid'):error.message,'error'));
 }finally{if(stillCurrent()){draft.mappingPending=false;refreshState();}}
}
function renderCrossRouteRecovery(root,result){
 const recovery=result.routeRecovery;
 const panel=element('section',null,'callout warning');
 const headline=element('strong');
 headline.append(caption('routeRecovery_'+recovery.state));
 panel.append(headline,element('p',result.nodeId+' · '+result.observedAt,'subtle'));
 if(recovery.operationId){
  const operation=element('p');
  operation.append(caption('configurationRouteRecoveryOperation'),' ',element('code',recovery.operationId));
  panel.append(operation);
 }
 for(const [side,title] of [['original','configurationRouteRecoveryOriginal'],['candidate','configurationRouteRecoveryCandidate']]){
  const details=element('dl');
  const heading=element('h4');
  heading.append(caption(title));
  for(const [field,label] of [['reservation','configurationRouteRecoveryReservation'],
     ['preparedTransactions','configurationRouteRecoveryPrepared'],['commitWitness','configurationRouteRecoveryWitness']]){
   const term=element('dt'),value=element('dd');
   term.append(caption(label));
   value.append(caption('routeRecovery_'+(recovery[side]?.[field]??'UNAVAILABLE')));
   details.append(term,value);
  }
  panel.append(heading,details);
 }
 const help=element('p');
 help.append(caption('configurationRouteRecoveryHelp'));
 panel.append(help);
 root.replaceChildren(panel);
}
function renderCrossRouteReview(root,result){
 if(result.routeRecovery){renderCrossRouteRecovery(root,result);return;}
 if(result.bucketExpansionReview){renderBucketExpansionReview(root,result);return;}
 const {routeReview:review,nodeId,observedAt,planDownload}=result;
 const mayDownload=typeof planDownload?.document==='string'&&/^[a-f0-9]{64}$/.test(planDownload.documentSha256);
 const relations=[review.original,review.candidate].map(relation=>relation.schema+'.'+relation.table);
 const details=element('dl');
 for(const [key,value] of [
  ['configurationCrossRouteEvidence',nodeId+' · '+observedAt],
  ['configurationCrossRouteSequence',review.cut.sequence],
  ['configurationCrossRouteRows',review.verifiedRows],
  mayDownload?['configurationCrossRouteFileDigest',planDownload.documentSha256]
   :['configurationCrossRoutePlan',review.planSha256]
 ]){
  const label=element('dt');label.append(caption(key));
  details.append(label,element('dd',String(value)));
 }
 const summary=element('div',null,'callout');
 summary.append(element('strong',t('configurationCrossRouteReady')),element('p',relations.join(' → ')),
  details,element('p',t('configurationCrossRouteHelp'),'subtle'));
 if(mayDownload){
  const profile=legacyJdbcProfiles[state.base?.targets?.[0]?.product];
  const filename=state.id+(profile?.crossRoutePlanSuffix||'-route-plan.json');
  const download=element('button',t('configurationCrossRouteDownload'),'quiet');
  download.type='button';
  download.dataset.configI18n='configurationCrossRouteDownload';
  download.onclick=()=>downloadFile(filename,planDownload.document,'application/json');
  summary.append(download);
 }
 if(mayDownload&&/^[a-f0-9]{64}$/.test(result.managedReviewProof||''))
  summary.append(managedCrossRouteControls(root,result));
 root.replaceChildren(summary);
}
bridge.register({
 configurationBucketExpansionConfirm:'确认四个目标库的应用读写已暂停，扩容完成前保持暂停',
 configurationBucketExpansionApply:'提交四库扩容',
 configurationBucketExpansionManagedHelp:'通过操作历史跟踪同一请求。原执行节点退出后，符合条件的节点可以接手。',
 BUCKET_EXPANSION_APPLIED:'四库扩容已完成',
 BUCKET_EXPANSION_ALREADY_APPLIED:'已核对四库扩容回执'
},{
 configurationBucketExpansionConfirm:'Application access to all four databases is suspended until the expansion finishes',
 configurationBucketExpansionApply:'Submit the four-database expansion',
 configurationBucketExpansionManagedHelp:'Follow the same request in operation history. An eligible executor can recover it if the original executor exits.',
 BUCKET_EXPANSION_APPLIED:'Four-database expansion completed',
 BUCKET_EXPANSION_ALREADY_APPLIED:'Four-database expansion receipt verified'
});
function renderBucketExpansionReview(root,result){
 const {bucketExpansionReview:review,planDownload}=result;
 const summary=element('div',null,'callout'),title=element('strong'),details=element('dl');
 title.append(caption('configurationBucketExpansionReady'));
 for(const [key,value] of [['configurationCrossRouteEvidence',result.nodeId+' · '+result.observedAt],
  ['configurationCrossRouteSequence',review.sequence],['configurationCrossRouteRows',review.candidateRows]]){
  const term=element('dt');term.append(caption(key));details.append(term,element('dd',String(value)));
 }
 summary.append(title,details);
 if(typeof planDownload?.document==='string'&&/^[a-f0-9]{64}$/.test(planDownload.documentSha256)
   &&/^[a-f0-9]{64}$/.test(result.managedReviewProof||''))summary.append(managedCrossRouteControls(root,result));
 root.replaceChildren(summary);
}
bridge.register({configurationCrossRouteConfirm:'确认两端都已停止其他写入，切换完成前保持停写',
 configurationCrossRouteApply:'执行跨库切换',configurationCrossRouteManagedHelp:'切换中断后，保持两端停止业务写入，并在操作记录查看同一请求。Ratis 有多数派时，其他符合条件的执行节点可接手。单机使用原数据目录重启。',
 CROSS_DATABASE_ROUTE_APPROVAL_CHANGED:'审核结果已失效，请重新审核跨库切换。',
 CROSS_DATABASE_ROUTE_RECHECK_PENDING:'等待原任务节点重新核对两个数据库的切换状态。',
 CROSS_DATABASE_ROUTE_APPLIED:'跨库切换已完成',CROSS_DATABASE_ROUTE_ABORTED:'跨库切换已回滚'},
 {configurationCrossRouteConfirm:'Both databases are protected from other writers until the cutover finishes',
 configurationCrossRouteApply:'Apply cross-database cutover',configurationCrossRouteManagedHelp:'If interrupted, keep application writes stopped on both databases and follow the same request in operation history. An eligible Ratis execution node can take over with a quorum. On a standalone server, restart with its original data directory.',
 CROSS_DATABASE_ROUTE_APPROVAL_CHANGED:'The approval expired. Review the cross-database cutover again.',
 CROSS_DATABASE_ROUTE_RECHECK_PENDING:'Waiting for the original task owner to verify the state of both databases.',
 CROSS_DATABASE_ROUTE_APPLIED:'Cross-database cutover completed',CROSS_DATABASE_ROUTE_ABORTED:'Cross-database cutover rolled back'});
function managedCrossRouteControls(root,result){
 const model=state,serial=model.serial,request=requestId();
 const expansion=Boolean(result.bucketExpansionReview);
 const panel=element('div'),label=element('label'),confirm=element('input'),apply=element('button');
 confirm.type='checkbox';confirm.dataset.crossRouteConfirm='';
 apply.type='button';apply.dataset.crossRouteApply='';
 apply.dataset.configI18n=expansion?'configurationBucketExpansionApply':'configurationCrossRouteApply';
 apply.textContent=t(apply.dataset.configI18n);
 label.append(confirm,caption(expansion?'configurationBucketExpansionConfirm':'configurationCrossRouteConfirm'));
 const recoveryHelp=expansion?'configurationBucketExpansionManagedHelp':'configurationCrossRouteManagedHelp';
 panel.append(element('p',t(recoveryHelp),'subtle'),label,apply);
 confirm.onchange=refreshState;
 apply.onclick=async()=>{
  const stillCurrent=()=>current(model.generation)&&model.serial===serial&&root.contains(apply);
  if(!stillCurrent()||!mayApplyCrossRoute(confirm)||model.saving)return;
  model.saving=true;refreshState();
  try{
   const body={config:JSON.parse($('configuration-document').value),expectedRevision:model.revision,
    crossDatabaseRoute:{...result.planDownload,reviewProof:result.managedReviewProof,confirmOfflineExclusive:true}};
   const owner=expansion?model.reviewOwner:model.task.ownerNodeId;
   if(owner)body.expectedOwnerNodeId=owner;
   const receipt=await api('/tasks/'+encodeURIComponent(model.id)+'/configuration/route-cutover',{
    method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':request},body:JSON.stringify(body)});
   if(!stillCurrent())return;
   if(receipt.phase&&!['QUEUED','ACCEPTED','SUCCEEDED'].includes(receipt.phase))throw new Error(explain(receipt.code));
   close();notify(t(receipt.phase==='QUEUED'||receipt.phase==='ACCEPTED'?'configurationRatisQueued':'configurationRouteQueued'));
   await refresh();
  }catch(error){if(stillCurrent())$('configuration-error').textContent=error.message;}
  finally{if(stillCurrent()){model.saving=false;refreshState();}}
 };
 return panel;
}
function mayApplyCrossRoute(confirm){
 const task=currentTask();
 return confirm?.checked&&!tenantEditor()&&can('ACCOUNT_ADMIN')&&stopped()&&task.desired==='STOPPED'&&task.workerState==='STOPPED';
}
const rekeyFields=['key','role','reference','previous'].map(name=>$('configuration-rekey-'+name));
const rekeyPanel=$('configuration-rekey'),rekeyPreview=$('configuration-rekey-preview');
const rekeyCheck=$('configuration-rekey-check');
function refreshRekeyState(readPending){
 const visible=state?.rekeyAvailable&&state.reviewOwner&&can('ACCOUNT_ADMIN');
 rekeyPanel.classList.toggle('hidden',!visible);
 rekeyCheck.disabled=readPending||!visible||!mayApplyCrossRoute({checked:true});
 rekeyFields.forEach(field=>field.disabled=readPending);
 const apply=rekeyPreview.querySelector('[data-rekey-apply]');
 if(apply)apply.disabled=readPending||!visible||!mayApplyCrossRoute(rekeyPreview.querySelector('[data-rekey-confirm]'));
}
function clearRekeyPreview(){rekeyPreview.replaceChildren();}
for(const input of rekeyFields)input.oninput=clearRekeyPreview;
rekeyCheck.onclick=async()=>{
 const model=state,serial=model?.serial;
 const stillCurrent=()=>current(model.generation)&&model.serial===serial;
 if(!model||rekeyCheck.disabled)return;
 let body;
 try{
  const config=JSON.parse($('configuration-document').value);
  const rule=config?.targets?.[0]?.tableRoutes?.[0];
  const [key,role,passwordReference,previousOperation]=rekeyFields.map(input=>input.value.trim());
  const name=/^[A-Za-z_][A-Za-z0-9_]{0,62}$/;
  if(!rule?.shardKey||key===rule.shardKey||!name.test(key)||!name.test(role)
    ||!/^[A-Za-z_][A-Za-z0-9_]{0,127}$/.test(passwordReference)
    ||previousOperation&&!/^[A-Za-z0-9_-]{1,128}$/.test(previousOperation))throw new Error(t('configurationRekeyInvalid'));
  rule.shardKey=key;
  body={config,expectedRevision:model.revision,expectedOwnerNodeId:model.reviewOwner,
   rekey:{role,passwordReference,operation:requestId(),...(previousOperation?{previousOperation}:{})}};
 }catch(error){
  rekeyPreview.replaceChildren(element('p',error instanceof SyntaxError?t('configurationJsonInvalid'):error.message,'error'));
  return;
 }
 model.mappingPending=true;
 refreshState();
 rekeyPreview.replaceChildren(element('p',t('pending'),'subtle'));
 const endpoint='/tasks/'+encodeURIComponent(model.id)+'/configuration/';
 const options={method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':body.rekey.operation}};
 try{
  const review=await api(endpoint+model.rekeyProfile.review,{...options,body:JSON.stringify(body)});
  if(!stillCurrent())return;
  const plan=review?.rekeyPlan,proof=review?.reviewProof;
  if(plan?.operation!==body.rekey.operation||typeof plan.document!=='string'
   ||!/^[a-f0-9]{64}$/.test(plan.sha256)||!/^[a-f0-9]{64}$/.test(proof))throw new Error(t('configurationRekeyInvalid'));
  const label=element('label'),confirm=element('input'),apply=element('button');
  confirm.type='checkbox';confirm.dataset.rekeyConfirm='';
  apply.type='button';apply.dataset.rekeyApply='';apply.dataset.configI18n='configurationRekeyApply';
  apply.textContent=t('configurationRekeyApply');
  label.append(confirm,caption('configurationRekeyConfirm'));
  confirm.onchange=refreshState;
  apply.onclick=async()=>{
   if(!stillCurrent()||apply.disabled||!rekeyPreview.contains(apply))return;
   model.saving=true;refreshState();
   try{
    const rekey={...body.rekey,document:plan.document,sha256:plan.sha256,reviewProof:proof,confirmOfflineExclusiveDatabase:true};
    const receipt=await api(endpoint+model.rekeyProfile.apply,{...options,body:JSON.stringify({...body,rekey})});
    if(!stillCurrent())return;
    if(receipt.phase&&!['QUEUED','ACCEPTED','SUCCEEDED'].includes(receipt.phase))throw new Error(explain(receipt.code));
    close();notify(t(receipt.phase==='SUCCEEDED'?model.rekeyProfile.applied:'configurationRatisQueued'));await refresh();
   }catch(error){if(stillCurrent())$('configuration-error').textContent=error.message;}
   finally{if(stillCurrent()){model.saving=false;refreshState();}}
  };
  const facts=element('dl');
  for(const [key,value] of [['configurationRekeyNewKey',body.config.targets[0].tableRoutes[0].shardKey],
   ['configurationCrossRouteSequence',plan.sequence],['configurationCrossRouteRows',plan.rows]]){
   const term=element('dt');term.append(caption(key));facts.append(term,element('dd',String(value)));
  }
  rekeyPreview.replaceChildren(caption('configurationRekeyReady'),facts,label,apply);
 }catch(error){if(stillCurrent())rekeyPreview.replaceChildren(element('p',error.message,'error'));}
 finally{if(stillCurrent()){model.mappingPending=false;refreshState();}}
};
$('configuration-mapping-check').onclick=()=>runDraftReview('preview-mapping',
 $('configuration-mapping-preview'),bridge.renderMappingPreview);
$('configuration-cross-route-check').onclick=()=>runDraftReview('review-cross-database-route',
 $('configuration-cross-route-preview'),renderCrossRouteReview);
$('configuration-import-file').onchange=()=>{if(state?.imported)dirty();};
$('configuration-import-preview').onclick=async()=>{
 if(!state?.document||state.saving||!can('TASK_CONFIG'))return;
 const g=state.generation,id=state.id;
 dirty();state.saving=true;refreshState();
 try{
  const file=$('configuration-import-file').files[0];
  if(!file||file.size>512*1024)throw new Error(t('configurationImportInvalid'));
  const yaml=await file.text();
  if(!current(g))return;
  const body={yaml,expectedRevision:state.revision};
  const result=await api('/tasks/'+encodeURIComponent(id)+'/configuration/validate',{
   method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
  if(!current(g))return;
  state.imported={body,name:file.name};
  showPreview(result);
 }catch(error){if(current(g))$('configuration-error').textContent=error.message;}
 finally{if(current(g)){state.saving=false;refreshState();}}
};
function backupKey(){
 const key=$('configuration-backup-key').value.trim();
 if(!/^[A-Za-z0-9+/]{43}=$/.test(key))throw new Error(t('CONFIG_BACKUP_KEY_INVALID'));
 return key;
}
$('configuration-backup-key').oninput=()=>{if(state?.backup)dirty();};
$('configuration-backup-file').onchange=()=>{if(state?.backup)dirty();};
$('configuration-backup-export').onclick=async()=>{
 if(!state?.revision||state.saving||!can('TASK_CONFIG'))return;
 const g=state.generation,id=state.id;
 state.saving=true;refreshState();
 try{
  const archive=await api('/tasks/'+encodeURIComponent(id)+'/configuration/backup',{
   method:'POST',headers:{'Content-Type':'application/json'},
   body:JSON.stringify({backupKey:backupKey(),expectedRevision:state.revision})});
  if(!current(g))return;
  if(archive?.type!=='RIVOMESH_TASK_CONFIGURATION'||archive.formatVersion!==1||archive.taskId!==id||!archive.encryptedYaml?.startsWith('v1.'))
   throw new Error(t('CONFIG_BACKUP_INVALID'));
  downloadFile(id+'.rivomesh-backup.json',JSON.stringify(archive,null,2),'application/json');
  $('configuration-backup-key').value='';
 }catch(error){if(current(g))$('configuration-error').textContent=error.message;}
 finally{if(current(g)){state.saving=false;refreshState();}}
};
$('configuration-backup-check').onclick=async()=>{
 if(!state?.revision||state.saving||!can('TASK_CONFIG'))return;
 const g=state.generation;
 dirty();state.saving=true;refreshState();
 try{
  const file=$('configuration-backup-file').files[0],key=backupKey();
  if(!file)throw new Error(t('CONFIG_BACKUP_INVALID'));
  if(file.size>768*1024)throw new Error(t('CONFIG_BACKUP_TOO_LARGE'));
  let archive;
  try{archive=JSON.parse(await file.text());}catch(error){throw new Error(t('CONFIG_BACKUP_INVALID'));}
  if(!current(g))return;
  const input={archive,backupKey:key,expectedRevision:state.revision};
  const result=await api('/tasks/'+encodeURIComponent(state.id)+'/configuration/backup/validate',{
   method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(input)});
  if(!current(g))return;
  state.backup=input;showPreview(result);
  $('configuration-backup-key').value='';
 }catch(error){if(current(g))$('configuration-error').textContent=error.message;}
 finally{if(current(g)){state.saving=false;refreshState();}}
};
$('configuration-form').onsubmit=async event=>{
 event.preventDefault();
 if(!state?.validated||!can('TASK_CONFIG')||state.migration&&!state.routeCutover&&!mayApplyAddition()||!stopped()||state.saving||state.stopping||state.bindingChange&&!mayEditBindings())return;
 const g=state.generation,model=state;
 state.saving=true;refreshState();
 try{
  const route='/tasks/'+encodeURIComponent(model.id)+'/configuration';
  const options={headers:{'Content-Type':'application/json','X-Request-ID':model.request}};
  const result=model.bindingChange
   ?await api(route+'/connections',{...options,method:'PUT',body:JSON.stringify(model.bindingChange)})
   :model.additionApproval
   ?await api(route+'/target-addition',{...options,method:'POST',body:JSON.stringify({
    ...(model.imported?.body??{config:model.document,expectedRevision:model.revision}),
    approval:model.additionApproval,confirmOffline:true,
    ...(model.additionApproval.startsWith('ratis.')&&model.task.ownerNodeId?{expectedOwnerNodeId:model.task.ownerNodeId}:{})
   })})
   :model.routeCutover
   ?await api(route+'/route-cutover',{...options,method:'POST',body:JSON.stringify({
    ...(model.imported?.body??{config:model.document,expectedRevision:model.revision}),
    ...(model.task.ratisRemote&&model.task.ownerNodeId?{expectedOwnerNodeId:model.task.ownerNodeId}:{})
   })})
   :model.backup
   ?await api(route+'/backup',{...options,method:'PUT',body:JSON.stringify(model.backup)})
   :model.restore
    ?await api(route+'/restore',{...options,method:'POST',body:JSON.stringify({reference:model.restore.reference,expectedRevision:model.revision})})
    :await api(route,{...options,method:'PUT',body:JSON.stringify(model.imported?.body??{config:model.document,expectedRevision:model.revision})});
  if(!current(g))return;
  if(result.requestId&&result.phase&&!['QUEUED','ACCEPTED','SUCCEEDED'].includes(result.phase))throw new Error(explain(result.code));
  let outcome=model.additionApproval?'configurationAdditionQueued':model.routeCutover?'configurationRouteQueued':'configurationSaved';
  if(result.phase==='QUEUED'||result.phase==='ACCEPTED')outcome='configurationRatisQueued';
  else if(result.configurationPending)outcome='configurationAccepted';
  else if(result.configurationProjectionPending)outcome='CONFIG_PROJECTION_PENDING';
  close();notify(t(outcome));await refresh();
 }catch(error){if(current(g))$('configuration-error').textContent=error.message;}
 finally{if(current(g)){model.saving=false;refreshState();}}
};
window.RivomeshEditor={open,downloadSaved,close,translate,refreshState};translate();bridge.render();
})();
