(()=>{
'use strict';
const bridge=window.RivomeshConfiguration,$=id=>document.getElementById(id),t=bridge.t;
bridge.register({
 connections:'连接',connectionOverview:'连接目录',connectionCreate:'添加连接',connectionEdit:'编辑',
 connectionId:'连接标识',connectionName:'显示名称',connectionProduct:'产品',connectionUsername:'账号',
 connectionEndpoint:'连接地址',connectionCredential:'密码或令牌',connectionClear:'清除已保存的凭据',
 connectionCredentialHelp:'保留空白会沿用当前凭据。地址或账号变化时，请重新输入凭据，或明确清除它。',
 connectionUsage:'连接用途',connectionRoleHelp:'选择此连接在数据流中的用途。默认使用上方账号和凭据，也可以为每种用途单独填写。',
 connectionEnableSource:'作为同步源',connectionEnableSink:'作为同步目标',
 connectionRoleUser:'独立账号（可选）',connectionRoleCredential:'独立密码或令牌（可选）',
 connectionUseSharedCredential:'清除独立凭据，使用共享凭据',connectionSourceDatabase:'检查源数据库（可选）',
 connectionBusinessSchema:'默认目标 schema（可选）',connectionManagementSchema:'默认管理 schema（可选）',
 connectionKafkaSourceBrokers:'其他 Broker 地址（主机:端口，逗号分隔）',
 CONNECTION_KAFKA_PROFILE_INVALID:'核对 Kafka 源的 Broker 地址、协议、认证和 CA 路径。',
 connectionPulsarListener:'Pulsar 监听器名称（可选）',
 CONNECTION_PULSAR_LISTENER_NAME_INVALID:'请输入 Broker 已配置的监听器名称，首字符须为字母或数字。',
 CONNECTION_ROLES_INVALID:'至少选择一种可用的连接用途，并核对该用途的参数。',
 CONNECTION_ROLE_DISABLED:'这个连接尚未启用所需的用途。请编辑连接后再试。',
 CONNECTION_ROLE_UNAVAILABLE:'这个产品的该用途暂不可用。请查看适配器能力。',
 connectionSave:'保存连接',connectionSaved:'连接已保存。',connectionReload:'刷新连接',connectionNext:'下一页',
 connectionEmpty:'尚未添加连接。可以先保存连接地址及账号。',connectionClose:'关闭',
 connectionOpenSite:'访问产品官网',connectionBrandCredits:'产品标识来源与归属',
 connectionRedisTrademark:'Redis® 是 Redis Ltd. 的注册商标，相关权利归 Redis Ltd. 所有。RivoMesh 与 Redis Ltd. 无隶属关系。',
 connectionChooseSaved:'选择已保存的连接',
 connectionJournalChoice:'日志数据库连接',connectionWizardRetry:'重试加载连接',connectionWizardMore:'加载更多连接',
 connectionSourceChoice:'源连接',connectionOracleRootChoice:'Oracle 根库连接',connectionTargetChoice:'目标连接',
 connectionOraclePair:'请同时选择两个不同的连接，分别用于 Oracle 根库和 PDB。',
 CONNECTION_BINDING_INVALID:'请核对连接标识、修订和目标映射。',
 CONNECTION_PRODUCT_MISMATCH:'所选连接与源或目标产品不匹配。',
 CONNECTION_ORACLE_ROOT_REQUIRED:'Oracle 同步需要一个独立的根库连接。',
 connectionMysqlGroupMembers:'其他 MySQL Group Replication 成员（主机:端口，逗号分隔）',
 CONNECTION_MYSQL_GROUP_INVALID:'请使用不同的组成员地址，并将首选地址填写在连接地址中。',
 CONNECTION_MYSQL_GROUP_PROFILE_REQUIRED:'为此任务选择保存了全部候选成员的 MySQL 源连接。',
 CONNECTION_MYSQL_CAPTURE_TLS_MISMATCH:'当前任务的 binlog TLS 模式与连接不同。请先核对并更新任务的 TLS 配置。',
 CONNECTION_MYSQL_CAPTURE_TLS_INVALID:'请核对 MySQL 地址中的 TLS 参数。',
 CONNECTION_MYSQL_CAPTURE_TLS_PROFILE_REQUIRED:'请使用执行节点的 JVM 信任库。JDBC 专用证书配置不能直接用于 binlog 连接。',
 CONNECTION_MYSQL_SINGLE_ADDRESS_REQUIRED:'此绑定需要单地址 MySQL。多地址请在任务配置中设置。',
 connection_UNTESTED:'待测试',connection_REACHABLE:'连接通过',connection_FAILED:'连接失败',
 connectionTest:'从当前节点测试',connectionTesting:'测试中',connectionTestNode:'测试节点',
 connectionTestSource:'测试源端登录',connectionTestSink:'测试目标端登录',connectionTestShared:'共享登录',
 connectionTestRevision:'连接修订',connectionTestObservedAt:'测试时间',
 connectionProbeExecutor:'连接操作执行节点',connectionProbeCurrent:'当前控制台节点',connectionProbeMoreNodes:'加载更多节点',
 connectionTestIdentity:'检查数据库身份',connectionIdentityVerified:'数据库身份已验证',
 connectionIdentityOnly:'支持数据库身份检查。分布式写入待验证。',
 connectionGaussCatalogScope:'可查看只读目录。商用分布式 GaussDB 尚未实库验收，任务写入不可用。',
 connectionHistory:'测试历史',connectionLatency:'测试耗时',
 connectionHistoryNode:'当前节点记录的测试耗时。',connectionDay:'最近 24 小时',
 connectionWeek:'最近 7 天',connectionMonth:'最近 30 天',
 CONNECTION_REACHABLE:'登录及连接通过',CONNECTION_TIMEOUT:'等待连接超时',
 CONNECTION_AUTHENTICATION_REJECTED:'源服务拒绝登录，请核对账号和凭据。',
 CONNECTION_NETWORK_UNAVAILABLE:'无法从此节点访问该地址。',
 CONNECTION_DRIVER_UNAVAILABLE:'当前节点缺少对应的 JDBC 驱动。',
 CONNECTION_PROBE_FAILED:'连接初始化失败。请检查数据库配置。',
 CONNECTION_PROBE_BUSY:'本节点正在处理其他连接测试，请稍后重试。',
 CONNECTION_EXECUTOR_INVALID:'请选择有效的连接测试节点。',
 CONNECTION_EXECUTOR_UNAVAILABLE:'所选执行节点当前不可用，请刷新连接目录或另选节点。',
 CONNECTION_EXECUTOR_TIMEOUT:'所选执行节点未及时返回结果，请稍后重试。',
 CONNECTION_PROFILE_MISMATCH:'数据库实际身份与所选产品不匹配。请核对引擎和连接地址。',
 CONNECTION_ORACLE_TCPS_DESTINATION_ONLY:'此 TCPS 地址只用于 Oracle 同步目标。请在连接用途里只启用目标端。',
 CONNECTION_ROLE_INVALID:'请选用该连接已经启用的用途。',
 CONNECTION_TEST_SUPERSEDED:'连接测试结果已变化，请重新测试。',
 connection_SOURCE:'源端',connection_SINK:'目标端',
 CONNECTION_EXISTS:'该连接标识已使用。',CONNECTION_ID_INVALID:'连接标识须以小写字母或数字开头。',
 CONNECTION_NOT_FOUND:'找不到连接。请刷新目录。',CONNECTION_REVISION_CHANGED:'连接已被修改。请重新打开后编辑。',
 CONNECTION_ENDPOINT_INVALID:'连接地址与产品不匹配。请将密码或令牌填在专用字段中。',
 CONNECTION_ORACLE_SERVICE_REQUIRED:'Oracle 连接地址需包含服务名或 SID。',
 CONNECTION_ORACLE_TCPS_OPTIONS_UNSUPPORTED:'请输入单个 DNS 主机、端口和服务名，例如 jdbc:oracle:thin:@tcps://oracle.example:2484/FREEPDB1。身份校验由系统自动启用。',
 CONNECTION_TLS_REJECTED:'TLS 连接未通过证书验证。请检查执行节点信任库与服务主机名。',
 CONNECTION_REENTER_CREDENTIAL:'地址或账号已改变。请输入该地址所用的凭据，或选择清除。',
 CONNECTION_REQUEST_INVALID:'请核对连接字段和长度。',CONNECTION_CREDENTIAL_INVALID:'凭据为空或超出长度限制。'
},{
 connections:'Connections',connectionOverview:'Connection directory',connectionCreate:'Add connection',connectionEdit:'Edit',
 connectionId:'Connection ID',connectionName:'Display name',connectionProduct:'Product',connectionUsername:'Account',
 connectionEndpoint:'Connection address',connectionCredential:'Password or token',connectionClear:'Clear the saved credential',
 connectionCredentialHelp:'Leave blank to keep the current credential. If you change the address or account, enter the credential again or explicitly clear it.',
 connectionUsage:'Connection roles',connectionRoleHelp:'Choose how this connection is used in a data flow. Each role can use the shared account and credential above or supply its own.',
 connectionEnableSource:'Use as a source',connectionEnableSink:'Use as a destination',
 connectionRoleUser:'Separate account (optional)',connectionRoleCredential:'Separate password or token (optional)',
 connectionUseSharedCredential:'Clear the separate credential and use the shared one',connectionSourceDatabase:'Source database to check (optional)',
 connectionBusinessSchema:'Default destination schema (optional)',connectionManagementSchema:'Default management schema (optional)',
 connectionKafkaSourceBrokers:'Additional broker addresses (host:port, comma-separated)',
 CONNECTION_KAFKA_PROFILE_INVALID:'Check Kafka source brokers, protocol, authentication and CA path.',
 connectionPulsarListener:'Pulsar listener name (optional)',
 CONNECTION_PULSAR_LISTENER_NAME_INVALID:'Enter a broker listener name that starts with a letter or number.',
 CONNECTION_ROLES_INVALID:'Select at least one supported role and check its settings.',
 CONNECTION_ROLE_DISABLED:'This connection does not have the required role enabled. Edit the connection and try again.',
 CONNECTION_ROLE_UNAVAILABLE:'This product role is currently unavailable. Check the adapter capabilities.',
 connectionSave:'Save connection',connectionSaved:'Connection saved.',connectionReload:'Refresh connections',connectionNext:'Next page',
 connectionEmpty:'No connections yet. Add a connection address and account to get started.',connectionClose:'Close',
 connectionOpenSite:'Open product website',connectionBrandCredits:'Logo sources and attribution',
 connectionRedisTrademark:'Redis® is a registered trademark of Redis Ltd. All rights therein are reserved to Redis Ltd. RivoMesh is independent of Redis Ltd.',
 connectionChooseSaved:'Choose a saved connection',
 connectionJournalChoice:'Journal database connection', connectionWizardRetry:'Retry loading connections',connectionWizardMore:'Load more connections',
 connectionSourceChoice:'Source connection',connectionOracleRootChoice:'Oracle root connection',connectionTargetChoice:'Destination connection',
 connectionOraclePair:'Choose two distinct connections for the Oracle root and the PDB.',
 CONNECTION_BINDING_INVALID:'Check the connection ID, revision and destination mapping.',
 CONNECTION_PRODUCT_MISMATCH:'The connection product differs from the selected source or destination.',
 CONNECTION_ORACLE_ROOT_REQUIRED:'Oracle synchronization needs a separate root connection.',
 connectionMysqlGroupMembers:'Additional MySQL Group Replication members (host:port, comma-separated)',
 CONNECTION_MYSQL_GROUP_INVALID:'Use distinct group members. Enter the preferred member as the connection endpoint.',
 CONNECTION_MYSQL_GROUP_PROFILE_REQUIRED:'Choose a saved MySQL source with the group members configured.',
 CONNECTION_MYSQL_CAPTURE_TLS_MISMATCH:'The current binlog TLS mode differs from the saved connection. Review and update the task TLS settings first.',
 CONNECTION_MYSQL_CAPTURE_TLS_INVALID:'Review the TLS options in the MySQL endpoint.',
 CONNECTION_MYSQL_CAPTURE_TLS_PROFILE_REQUIRED:'Use the worker JVM trust store. JDBC-specific certificate settings cannot be applied to binlog sessions.',
 CONNECTION_MYSQL_SINGLE_ADDRESS_REQUIRED:'This binding uses one MySQL address. Set multiple addresses in the task configuration.',
 connection_UNTESTED:'Untested',connection_REACHABLE:'Connected',connection_FAILED:'Connection failed',
 connectionTest:'Test from this node',connectionTesting:'Testing',connectionTestNode:'Tested on',
 connectionTestSource:'Test source login',connectionTestSink:'Test destination login',connectionTestShared:'Shared login',
 connectionTestRevision:'Connection revision',connectionTestObservedAt:'Test time',
 connectionProbeExecutor:'Connection executor',connectionProbeCurrent:'Current console node',connectionProbeMoreNodes:'Load more nodes',
 connectionTestIdentity:'Check database identity',connectionIdentityVerified:'Database identity verified',
 connectionIdentityOnly:'Database identity checks are available. Distributed writes await qualification.',
 connectionGaussCatalogScope:'Read-only catalog browsing is available. The commercial distributed GaussDB profile awaits native qualification. Pipeline writes are disabled.',
 connectionHistory:'Test history',connectionLatency:'Test duration',
 connectionHistoryNode:'Test durations recorded by this node.',connectionDay:'Last 24 hours',
 connectionWeek:'Last 7 days',connectionMonth:'Last 30 days',
 CONNECTION_REACHABLE:'Connection and sign-in passed',CONNECTION_TIMEOUT:'Connection timed out',
 CONNECTION_AUTHENTICATION_REJECTED:'The service rejected sign-in. Check the account and credential.',
 CONNECTION_NETWORK_UNAVAILABLE:'This node could not reach the address.',
 CONNECTION_DRIVER_UNAVAILABLE:'This node is missing the JDBC driver.',
 CONNECTION_PROBE_FAILED:'Connection initialization failed. Check the database configuration.',
 CONNECTION_PROBE_BUSY:'This node is testing other connections. Try again shortly.',
 CONNECTION_EXECUTOR_INVALID:'Select a valid connection test node.',
 CONNECTION_EXECUTOR_UNAVAILABLE:'The selected executor is unavailable. Refresh connections or choose another node.',
 CONNECTION_EXECUTOR_TIMEOUT:'The selected executor did not respond in time. Retry shortly.',
 CONNECTION_PROFILE_MISMATCH:'The database identity differs from the selected product. Check the engine and address.',
 CONNECTION_ORACLE_TCPS_DESTINATION_ONLY:'Use this Oracle TCPS address as a destination. Enable only the destination role on this connection.',
 CONNECTION_ROLE_INVALID:'Select a role enabled for this connection.',
 CONNECTION_TEST_SUPERSEDED:'The last test result changed. Run the test again.',
 connection_SOURCE:'Source',connection_SINK:'Destination',
 CONNECTION_EXISTS:'This connection ID is already in use.',CONNECTION_ID_INVALID:'Start the connection ID with a lowercase letter or number.',
 CONNECTION_NOT_FOUND:'Connection unavailable. Refresh the directory.',CONNECTION_REVISION_CHANGED:'This connection changed. Reopen it before editing.',
 CONNECTION_ENDPOINT_INVALID:'Use an address for the selected product. Enter passwords and tokens in their own field.',
 CONNECTION_ORACLE_SERVICE_REQUIRED:'Include an Oracle service name or SID.',
 CONNECTION_ORACLE_TCPS_OPTIONS_UNSUPPORTED:'Enter one DNS hostname, port and service name, for example jdbc:oracle:thin:@tcps://oracle.example:2484/FREEPDB1. Identity verification is enabled automatically.',
 CONNECTION_TLS_REJECTED:'TLS certificate verification failed. Check the executor trust store and the server hostname.',
 CONNECTION_REENTER_CREDENTIAL:'The address or account changed. Enter its credential or select Clear.',
 CONNECTION_REQUEST_INVALID:'Check the connection fields and lengths.',CONNECTION_CREDENTIAL_INVALID:'The credential is empty or too long.'
});
bridge.register({connectionStatusAccess:'授权查看状态',connectionStatusAccount:'控制台账号',connectionStatusIds:'允许查看的连接 ID',
 connectionStatusHelp:'从连接卡片复制 ID，用逗号或空格分隔。清空并保存可撤销授权。账号可查看名称、用途和测试状态。',
 connectionStatusNoAccounts:'暂无可授权的启用账号。',connectionStatusSave:'保存授权',connectionStatusSaved:'状态授权已保存。',
 connectionStatusEmpty:'你还没有获准查看的连接。',connectionStatusNotObserved:'暂无可查看的测试结果',
 CONNECTION_STATUS_ACCESS_INVALID:'请核对连接 ID，最多填写 200 个且不能重复。',
 CONNECTION_STATUS_ACCESS_CHANGED:'授权已被其他操作修改。请重新打开并读取。'},
 {connectionStatusAccess:'Grant status access',connectionStatusAccount:'Console account',connectionStatusIds:'Allowed connection IDs',
 connectionStatusHelp:'Copy IDs from the connection cards and separate them with commas or spaces. Clear the list to revoke access. The account can view names, roles and test status.',
 connectionStatusNoAccounts:'There are no active accounts to grant access to.',connectionStatusSave:'Save access',connectionStatusSaved:'Status access saved.',
 connectionStatusEmpty:'No connections have been shared with you.',connectionStatusNotObserved:'No accessible test result',
 CONNECTION_STATUS_ACCESS_INVALID:'Use up to 200 distinct connection IDs.',
 CONNECTION_STATUS_ACCESS_CHANGED:'Access changed in another session. Reopen this dialog to reload it.'});
bridge.register({
 connectionExpectedVersion:'源版本约束（可选）',connectionExpectedVersionHelp:'例如 MySQL 8.4、PostgreSQL 17、Oracle 19 或 SQL Server 16。留空时采用连接器的默认兼容范围。',
 connectionDetectedVersion:'探测版本',connectionVersionNotObserved:'尚未探测数据库版本，可在连接页面测试。',
 CONNECTION_SOURCE_VERSION_INVALID:'版本格式与所选源产品不符。',
 CONNECTION_SOURCE_VERSION_MISMATCH:'任务声明的版本与连接版本约束不符。'
},{
 connectionExpectedVersion:'Source version policy (optional)',connectionExpectedVersionHelp:'For example, MySQL 8.4, PostgreSQL 17, Oracle 19 or SQL Server 16. Leave blank to use the connector’s default compatibility policy.',
 connectionDetectedVersion:'Detected version',connectionVersionNotObserved:'Database version has not been observed. Test the connection to detect it.',
 CONNECTION_SOURCE_VERSION_INVALID:'The version format is invalid for the selected source product.',
 CONNECTION_SOURCE_VERSION_MISMATCH:'The task version conflicts with the saved connection policy.'
});
bridge.register({
 wizardChooseNamespace:'选择现有目标库或 Schema',wizardChooseTargetTable:'选择现有目标表',
 wizardTargetExistingOrCreate:'可选择现有对象。使用已有结构时请在预览中检查匹配情况。需要创建新对象时，可关闭并直接填写名称。',
 wizardScopeChooseTables:'请从实时目录勾选至少一张表。',wizardPublicationMatch:'PostgreSQL 发布必须与所选表完全一致。'
},{
 wizardChooseNamespace:'Choose an existing destination database or schema',wizardChooseTargetTable:'Choose an existing destination table',
 wizardTargetExistingOrCreate:'Choose an existing object and review its structure in the preview, or close this dialog and type a name for a new object.',
 wizardScopeChooseTables:'Select at least one table in the live catalog.',wizardPublicationMatch:'The PostgreSQL publication must contain exactly the selected tables.'
});
const versionedSources=new Set(['MYSQL','POSTGRESQL','ORACLE','SQLSERVER']);
bridge.register({connectionSearchProducts:'筛选产品'}, {connectionSearchProducts:'Filter products'});
const names={POSTGRESQL:'PostgreSQL',MYSQL:'MySQL',ORACLE:'Oracle',
 OPENGAUSS:'openGauss',GAUSSDB:'GaussDB',
 SQLSERVER:'SQL Server',DM:'DM',KINGBASE:'Kingbase',CLICKHOUSE:'ClickHouse',DORIS:'Doris',HIVE:'Hive',
 OCEANBASE:'OceanBase',GBASE_8A:'GBase 8a',GBASE_8C:'GBase 8c',GBASE_8S:'GBase 8s',KAFKA:'Kafka',
 RABBITMQ:'RabbitMQ',RABBITMQ_QUEUE:'RabbitMQ Queue',RABBITMQ_STREAM:'RabbitMQ Stream',
 REDIS_STREAMS:'Redis® Streams',NATS_JETSTREAM:'NATS JetStream',PULSAR:'Pulsar',ROCKETMQ:'RocketMQ',
 ACTIVEMQ_CLASSIC:'ActiveMQ Classic',ACTIVEMQ_ARTEMIS:'ActiveMQ Artemis'};
const gbaseMark=['gbase.png','https://www.gbase.cn/'];
const rabbitMark=['rabbitmq.svg','https://www.rabbitmq.com/'];
const marks={
 OPENGAUSS:['opengauss.png','https://opengauss.org/'],GAUSSDB:['gaussdb.png','https://www.huaweicloud.com/product/gaussdb'],
 MYSQL:['mysql.png','https://www.mysql.com/'],POSTGRESQL:['postgresql.svg','https://www.postgresql.org/'],
 ORACLE:['oracle.png','https://www.oracle.com/database/'],
 SQLSERVER:['sql-server.svg','https://www.microsoft.com/en-us/sql-server/'],
 DM:['dameng.png','https://www.dameng.com/'],OCEANBASE:['oceanbase.png','https://www.oceanbase.com/'],
 GBASE_8A:gbaseMark,GBASE_8C:gbaseMark,GBASE_8S:gbaseMark,
 CLICKHOUSE:['clickhouse.svg','https://clickhouse.com/'],
 DORIS:['doris.png','https://doris.apache.org/'],HIVE:['hive.svg','https://hive.apache.org/'],
 KINGBASE:['kingbase.png','https://www.kingbase.com.cn/','connection-mark-wide'],
 KAFKA:['kafka.png','https://kafka.apache.org/'],PULSAR:['pulsar.png','https://pulsar.apache.org/'],
 RABBITMQ:rabbitMark,RABBITMQ_QUEUE:rabbitMark,RABBITMQ_STREAM:rabbitMark,
 REDIS_STREAMS:['redis.png','https://redis.io/docs/latest/develop/data-types/streams/'],
 ROCKETMQ:['rocketmq.png','https://rocketmq.apache.org/'],
 ACTIVEMQ_CLASSIC:['activemq-classic.png','https://activemq.apache.org/'],
 ACTIVEMQ_ARTEMIS:['artemis.png','https://artemis.apache.org/'],NATS_JETSTREAM:['nats.png','https://nats.io/']
};
const hints={MYSQL:'jdbc:mysql://mysql.example:3306',POSTGRESQL:'jdbc:postgresql://pg.example:5432/database',
 ORACLE:'jdbc:oracle:thin:@//oracle.example:1521/service',SQLSERVER:'jdbc:sqlserver://sql.example:1433;databaseName=database',
 OPENGAUSS:'jdbc:postgresql://opengauss.example:5432/database',GAUSSDB:'jdbc:postgresql://gaussdb.example:5432/database',
 KAFKA:'kafka://broker.example:9092',RABBITMQ:'amqps://broker.example:5671',
 RABBITMQ_QUEUE:'amqps://broker.example:5671/%2F',RABBITMQ_STREAM:'rabbitmq-stream://broker.example:5552/%2F',
 ACTIVEMQ_ARTEMIS:'artemis://broker.example:61616',ACTIVEMQ_CLASSIC:'activemq://broker.example:61616',
 ROCKETMQ:'rocketmq://nameserver.example:9876',
 CLICKHOUSE:'https://clickhouse.example:8443',DORIS:'jdbc:mysql://doris.example:9030'};
let catalog=null,entries=[],next=null,error='',visible=false,pending=false,pageGeneration=0,editorGeneration=0;
let selected=null,saving=false,wizard=null,wizardEditor=null,history=null,statusDialog=null;
let probeNodes=[],probeNode='',probeNodesNext=null,probeNodesBusy=false,probeNodesError='',probeNodesVersion=0;
const testing=new Map();
const explorerCaptions={LOCAL_REDIS_STREAMS:'explorerStreamsOpen',LOCAL_KAFKA_TOPICS:'explorerTopicsOpen',LOCAL_NATS_STREAMS:'explorerStreamsOpen'};
function explorerCaption(product){
 const capability=product?.connectionExplorer;
 return typeof capability==='string'&&/^LOCAL_[A-Z0-9_]+$/.test(capability)?explorerCaptions[capability]||'explorerOpen':null;
}
const form=$('connection-form'),dialog=$('connection-dialog'),fields=form.elements;
const roleForms=[...form.querySelectorAll('[data-connection-role]')];
const pulsarListenerLabel=document.createElement('label'),pulsarListenerCaption=document.createElement('span');
const pulsarListener=document.createElement('input');
pulsarListenerLabel.classList.add('hidden');
pulsarListenerCaption.dataset.connectionsI18n='connectionPulsarListener';
pulsarListener.dataset.roleValue='listenerName';
pulsarListener.maxLength=128;
pulsarListener.pattern='[A-Za-z0-9][A-Za-z0-9._\\-]{0,127}';
pulsarListener.autocomplete='off';
pulsarListenerLabel.append(pulsarListenerCaption,pulsarListener);
form.querySelector('[data-connection-role="SINK"] [data-role-fields]').append(pulsarListenerLabel);
const kafkaFields={};
for(const [key,caption,choices] of [
 ['additionalBootstrapServers','connectionKafkaSourceBrokers',null],
 ['securityProtocol','kafkaSecurity',['PLAINTEXT','SSL','SASL_PLAINTEXT','SASL_SSL']],
 ['saslMechanism','kafkaMechanism',['PLAIN','SCRAM-SHA-256','SCRAM-SHA-512']],
 ['tlsTrustCertsFilePath','kafkaSourceCa',null]
]){
 const label=text('label','','hidden'),title=text('span'),input=text(choices?'select':'input');
 title.dataset.connectionsI18n=caption;
 if(choices)for(const value of choices){const option=text('option',value);option.value=value;input.append(option);}
 else{input.autocomplete='off';input.maxLength=4096;}
 label.append(title,input);
 form.querySelector('[data-connection-role="SOURCE"] [data-role-fields]').append(label);
 kafkaFields[key]=input;
}
kafkaFields.securityProtocol.onchange=setInputs;
const mysqlGroupLabel=text('label','','hidden'),mysqlGroupTitle=text('span'),mysqlGroupInput=text('input');
mysqlGroupTitle.dataset.connectionsI18n='connectionMysqlGroupMembers';
mysqlGroupInput.maxLength=4096;
mysqlGroupInput.autocomplete='off';
mysqlGroupLabel.append(mysqlGroupTitle,mysqlGroupInput);
form.querySelector('[data-connection-role="SOURCE"] [data-role-fields]').append(mysqlGroupLabel);
const natsSourceLabel=text('label','','hidden'),natsSourceTitle=text('span'),natsSourceInput=text('input');
natsSourceTitle.dataset.connectionsI18n='natsSourceEndpoints';
natsSourceInput.maxLength=4096;
natsSourceInput.autocomplete='off';
natsSourceLabel.append(natsSourceTitle,natsSourceInput);
form.querySelector('[data-connection-role="SOURCE"] [data-role-fields]').append(natsSourceLabel);
const pulsarSourceFields={};
for(const [key,caption] of [['adminUrl','pulsarAdmin'],['cluster','pulsarCluster'],['listenerName','connectionPulsarListener'],
 ['tlsTrustCertsFilePath','kafkaSourceCa']]){
 const label=text('label','','hidden'),title=text('span'),input=text('input');
 title.dataset.connectionsI18n=caption;
 input.autocomplete='off';
 input.maxLength=['adminUrl','tlsTrustCertsFilePath'].includes(key)?4096:128;
 input.required=['adminUrl','cluster'].includes(key);
 label.append(title,input);
 form.querySelector('[data-connection-role="SOURCE"] [data-role-fields]').append(label);
 pulsarSourceFields[key]=input;
}
const savedBrokerProfiles={
 RABBITMQ_QUEUE:{key:'rabbitQueue',fields:[['adminUrl','rabbitAdmin']]},
 RABBITMQ_STREAM:{fields:[]},
 ACTIVEMQ_ARTEMIS:{key:'artemis',fields:[['brokerName','connectionSourceBrokerName']]},
 ACTIVEMQ_CLASSIC:{key:'classic',fields:[['brokerName','connectionSourceBrokerName'],['adminUrl','classicAdmin']]},
 ROCKETMQ:{key:'rocketmq',fields:[['cluster','rocketCluster'],['broker','rocketBroker'],['endpoints','rocketSourceEndpoints',true]]}
};
bridge.register({rocketSourceEndpoints:'其他 NameServer（可选，逗号分隔）',connectionSourceBrokerName:'Broker 名称'},
 {rocketSourceEndpoints:'Additional NameServers (optional, comma-separated)',connectionSourceBrokerName:'Broker name'});
for(const profile of Object.values(savedBrokerProfiles))for(const setting of profile.fields){
 const [key,caption,list]=setting,label=text('label','','hidden'),title=text('span'),input=text('input');
 title.dataset.connectionsI18n=caption;
 input.required=!list;input.maxLength=key==='adminUrl'||list?4096:key==='brokerName'?128:127;input.autocomplete='off';
 label.append(title,input);
 form.querySelector('[data-connection-role="SOURCE"] [data-role-fields]').append(label);
 setting[3]=input;
}
function text(tag,value,className=''){
 const item=document.createElement(tag);item.textContent=value||'';if(className)item.className=className;return item;
}
function setInputs(){
 $('connection-title').textContent=t(selected?'connectionEdit':'connectionCreate');
 $('connection-close').setAttribute('aria-label',t('connectionClose'));
 fields.endpoint.placeholder=hints[fields.product.value]||'';
 for(const control of fields){control.disabled=saving||control===fields.product&&Boolean(selected||wizardEditor);}
 decorateProduct(fields.product);
 const pulsar=fields.product.value==='PULSAR';
 pulsarListenerLabel.classList.toggle('hidden',!pulsar);
 const kafka=fields.product.value==='KAFKA'&&roleForms.find(group=>group.dataset.connectionRole==='SOURCE').querySelector('[data-role-enabled]').checked;
 const protocol=kafkaFields.securityProtocol.value;
 const pulsarSource=pulsar&&roleForms.find(group=>group.dataset.connectionRole==='SOURCE').querySelector('[data-role-enabled]').checked;
 for(const [key,input] of Object.entries(kafkaFields)){
  const active=kafka&&(key==='saslMechanism'?protocol.startsWith('SASL_')
   :key==='tlsTrustCertsFilePath'?protocol.endsWith('SSL'):true);
  input.closest('label').classList.toggle('hidden',!active);
 }
 const roles=availableRoles(fields.product.value);
 for(const group of roleForms){
  const supported=roles.includes(group.dataset.connectionRole),enabled=group.querySelector('[data-role-enabled]');
  enabled.disabled=saving||!supported||roleRequiredByWizard(group.dataset.connectionRole);
  group.classList.toggle('hidden',!supported);
  const roleFields=group.querySelector('[data-role-fields]');
  roleFields.classList.toggle('hidden',!enabled.checked);
  const clear=group.querySelector('[data-role-clear]');
  for(const input of roleFields.querySelectorAll('input')){
   const schema=input.closest('[data-sql-role]');
   const messageRole=schema&&brokers.has(fields.product.value);
   const versionField=input.closest('[data-source-version]');
   const unsupportedVersion=versionField&&!versionedSources.has(fields.product.value);
   if(versionField)versionField.classList.toggle('hidden',Boolean(unsupportedVersion));
   const anonymousSource=group.dataset.connectionRole==='SOURCE'&&fields.product.value==='ROCKETMQ'&&
    ['username','credential'].includes(input.dataset.roleValue);
   if(schema)schema.classList.toggle('hidden',messageRole);
   if(input.dataset.roleValue==='username'||input.dataset.roleValue==='credential')input.closest('label').classList.toggle('hidden',anonymousSource);
   input.disabled=saving||!supported||!enabled.checked||Boolean(messageRole)||Boolean(unsupportedVersion)||anonymousSource||input===pulsarListener&&!pulsar
    ||input.dataset.roleValue==='credential'&&clear.checked;
  }
 }
 for(const input of Object.values(kafkaFields))input.disabled=saving||input.closest('label').classList.contains('hidden');
 for(const input of Object.values(pulsarSourceFields)){
  input.disabled=saving||!pulsarSource;
  input.closest('label').classList.toggle('hidden',!pulsarSource);
 }
 const sourceEnabled=roleForms.find(group=>group.dataset.connectionRole==='SOURCE').querySelector('[data-role-enabled]').checked;
 for(const [product,profile] of Object.entries(savedBrokerProfiles))for(const [,,,input] of profile.fields){
  const enabled=sourceEnabled&&fields.product.value===product;
  input.disabled=saving||!enabled;input.closest('label').classList.toggle('hidden',!enabled);
 }
 const natsSource=fields.product.value==='NATS_JETSTREAM'&&roleForms.find(group=>group.dataset.connectionRole==='SOURCE')
  .querySelector('[data-role-enabled]').checked;
 natsSourceLabel.classList.toggle('hidden',!natsSource);
 natsSourceInput.disabled=!natsSource||saving;
 const mysqlSource=fields.product.value==='MYSQL'&&roleForms.find(group=>group.dataset.connectionRole==='SOURCE')
  .querySelector('[data-role-enabled]').checked;
 mysqlGroupLabel.classList.toggle('hidden',!mysqlSource);
 mysqlGroupInput.disabled=!mysqlSource||saving;
}
const analytics=new Set(['CLICKHOUSE','DORIS','HIVE','GBASE_8A']);
const brokers=new Set(['ACTIVEMQ_ARTEMIS','ACTIVEMQ_CLASSIC','KAFKA','NATS_JETSTREAM','PULSAR',
 'RABBITMQ','REDIS_STREAMS',...Object.keys(savedBrokerProfiles)]);
function availableRoles(product){
 return [...new Set((catalog||[]).filter(row=>row.id===product)
  .flatMap(row=>row.roles?.map(capability=>capability.role)||[row.role]).filter(Boolean))];
}
function roleRequiredByWizard(role){
 return Boolean(wizardEditor&&wizardEditor.role===role);
}
function setRoleValues(entry){
 const roles=availableRoles(fields.product.value);
 for(const group of roleForms){
  const role=group.dataset.connectionRole,prior=entry?.roles?.[role];
  group.querySelector('[data-role-enabled]').checked=entry?.roles?Object.hasOwn(entry.roles,role)
   :entry?roles.includes(role):wizardEditor?roleRequiredByWizard(role):role===roles[0];
  for(const input of group.querySelectorAll('[data-role-value]'))input.value=prior?.[input.dataset.roleValue]||'';
  const clear=group.querySelector('[data-role-clear]');
  clear.checked=false;
  group.querySelector('[data-role-clear-label]').classList.toggle('hidden',!prior?.credentialOverride);
 }
 const kafka=entry?.roles?.SOURCE?.kafka;
 kafkaFields.additionalBootstrapServers.value=(kafka?.additionalBootstrapServers||[]).join(', ');
 kafkaFields.securityProtocol.value=kafka?.securityProtocol||'PLAINTEXT';
 kafkaFields.saslMechanism.value=kafka?.saslMechanism||'PLAIN';
 kafkaFields.tlsTrustCertsFilePath.value=kafka?.tlsTrustCertsFilePath||'';
 mysqlGroupInput.value=(entry?.roles?.SOURCE?.mysqlGroup?.additionalMembers||[]).join(', ');
 natsSourceInput.value=(entry?.roles?.SOURCE?.natsJetStream?.endpoints||[]).join(', ');
 const pulsar=entry?.roles?.SOURCE?.pulsar;
 for(const [key,input] of Object.entries(pulsarSourceFields))input.value=pulsar?.[key]??(key==='cluster'?'standalone':'');
 for(const profile of Object.values(savedBrokerProfiles))for(const [key,,list,input] of profile.fields){
  const value=entry?.roles?.SOURCE?.[profile.key]?.[key];
  input.value=list?(value||[]).join(', '):(value||'');
 }
 setInputs();
}
function brandLink(file,website,name,layout){
 const link=text('a','','connection-mark');
 if(layout)link.classList.add(layout);
 link.href=website;link.target='_blank';link.rel='noopener noreferrer';
 link.setAttribute('aria-label',t('connectionOpenSite')+' · '+name);
 const logo=text('img');logo.src='/brand/connections/'+file;logo.alt='';
 link.append(logo);return link;
}
function brandMark(product){
 if(!Object.hasOwn(marks,product)){
  const badge=text('span','','connection-mark connection-mark-neutral');
  badge.setAttribute('aria-hidden','true');
  const ns='http://www.w3.org/2000/svg',icon=document.createElementNS(ns,'svg'),path=document.createElementNS(ns,'path');
  icon.setAttribute('viewBox','0 0 24 24');
  const shape=analytics.has(product)?'M3 19h18M6 16v-4m6 4V8m6 8V4'
   :brokers.has(product)?'M4 6h16v12H4z M4 7l8 6 8-6'
   :'M5 6a7 3 0 1 0 14 0A7 3 0 1 0 5 6M5 6v12a7 3 0 0 0 14 0V6M5 12a7 3 0 0 0 14 0';
  path.setAttribute('d',shape);
  icon.append(path);badge.append(icon);return badge;
 }
 const [file,website,layout]=marks[product];
 return brandLink(file,website,names[product]||product,layout);
}
const productPickers=new WeakMap();
let productPickerId=0;

function productIcon(product){
 const box=text('span','','connection-product-icon');
 box.setAttribute('aria-hidden','true');
 const file=marks[product==='GAUSS'?'OPENGAUSS':product]?.[0];
 if(file){
  const image=text('img');
  image.src='/brand/connections/'+file;image.alt='';
  box.append(image);
 }else{
  box.append(text('span',(names[product]||product).slice(0,2)));
 }
 return box;
}

function productGroup(product){
 if(brokers.has(product)||product.startsWith('RABBITMQ_'))return 'connectionMessagingProducts';
 return analytics.has(product)?'connectionAnalyticsProducts':'connectionDatabaseProducts';
}

function createProductPicker(select){
 const label=select.parentElement,caption=label.querySelector('span');
 const picker=text('div','','connection-product-picker');
 const toggle=text('button','','connection-product-toggle');
 const value=text('span','','connection-product-name');
 const panel=text('div','','connection-product-panel');
 const search=text('input'),list=text('div','','connection-product-list');
 const id='product-picker-'+(++productPickerId);
 picker.classList.add('connection-product-field');
 caption.id=id+'-label';caption.classList.add('connection-product-caption');
 value.id=id+'-value';panel.id=id+'-options';
 toggle.type='button';toggle.setAttribute('aria-expanded','false');
 toggle.setAttribute('aria-labelledby',caption.id+' '+value.id);
 toggle.setAttribute('aria-controls',panel.id);
 search.type='search';search.autocomplete='off';
 search.enterKeyHint='done';
 const popover=typeof panel.showPopover==='function';
 if(popover)panel.setAttribute('popover','auto');
 else panel.hidden=true;
 label.replaceWith(picker);
 picker.append(caption,select,toggle,panel);
 select.hidden=true;
 panel.append(search,list);

 const isOpen=()=>popover?panel.matches(':popover-open'):!panel.hidden;
 let observers;
 function close(){
  if(isOpen()){
   if(popover)panel.hidePopover();
   else panel.hidden=true;
  }
  toggle.setAttribute('aria-expanded','false');
  observers?.abort();
 }
 function position(){
  const trigger=toggle.getBoundingClientRect(),viewport=window.visualViewport;
  const top=viewport?.offsetTop??0, height=viewport?.height??document.documentElement.clientHeight;
  const below=top+height-trigger.bottom-12,above=trigger.top-top-12;
  const placeAbove=below<220&&above>below;
  panel.style.left=trigger.left+'px';
  panel.style.width=trigger.width+'px';
  panel.style.maxHeight=Math.max(0,Math.min(384,placeAbove?above:below))+'px';
  panel.style.top=placeAbove?'auto':trigger.bottom+6+'px';
  panel.style.bottom=placeAbove?document.documentElement.clientHeight-trigger.top+6+'px':'auto';
 }
 function refreshOptions(){
  const filter=search.value.trim().toLowerCase();
  list.replaceChildren();
  const groups=new Map();
  for(const option of select.options){
   if(![option.textContent,option.value].some(name=>name.toLowerCase().includes(filter)))continue;
   const category=productGroup(option.value);
   if(!groups.has(category)){
    const group=text('div');
    group.setAttribute('role','group');group.setAttribute('aria-label',t(category));
    group.append(text('p',t(category),'connection-product-group'));
    list.append(group);groups.set(category,group);
   }
   const item=text('button','','connection-product-option');
   item.type='button';item.disabled=option.disabled;item.dataset.product=option.value;
   item.setAttribute('aria-pressed',String(option.selected));
   item.append(productIcon(option.value),text('span',option.textContent,'connection-product-name'));
   if(select===$('connection-form')?.elements.product){
    const roles=availableRoles(option.value);
    if(roles.length)item.append(text('small',roles.map(role=>t('connection_'+role)).join(' · ')));
   }
   item.onclick=()=>{
    close();toggle.focus({preventScroll:true});
    select.value=option.value;
    select.dispatchEvent(new Event('change',{bubbles:true}));
   };
   groups.get(category).append(item);
  }
  if(!list.children.length){
   const empty=text('p',t('connectionProductNoMatch'),'connection-product-empty');
   empty.setAttribute('role','status');list.append(empty);
  }
 }
 function open(){
  search.value='';refreshOptions();
  if(popover){
   position();
   panel.showPopover();
  }else panel.hidden=false;
  toggle.setAttribute('aria-expanded','true');
  observers=new AbortController();
  const signal=observers.signal;
  if(popover){
   window.addEventListener('resize',position,{signal});
   window.visualViewport?.addEventListener('resize',position,{signal});
   window.addEventListener('scroll',event=>{
    if(!(event.target instanceof Node)||!panel.contains(event.target))position();
   },{capture:true,signal});
  }else document.addEventListener('pointerdown',event=>{
   if(!picker.contains(event.target))close();
  },{signal});
  search.focus({preventScroll:true});
 }
 // WebKit may focus the dialog on mouse down rather than the option. Keep the search focused until click.
 list.addEventListener('mousedown',event=>{
  if(event.button===0&&event.target.closest('.connection-product-option:not(:disabled)'))event.preventDefault();
 });
 toggle.onclick=()=>isOpen()?close():open();
 panel.addEventListener('toggle',()=>{if(!isOpen())close();});
 picker.addEventListener('focusout',event=>{
  if(event.relatedTarget&&!picker.contains(event.relatedTarget))close();
 });
 picker.addEventListener('keydown',event=>{
  if(event.key==='ArrowDown'&&event.target===toggle&&!isOpen()){
   event.preventDefault();open();return;
  }
  if(!isOpen())return;
  if(event.key==='Escape'){
   event.preventDefault();event.stopPropagation();
   close();toggle.focus({preventScroll:true});return;
  }
  const choices=[...list.querySelectorAll('button:not(:disabled)')];
  if(event.target===search&&event.key==='Enter'){
   event.preventDefault();choices[0]?.click();return;
  }
  if(!['ArrowUp','ArrowDown','Home','End'].includes(event.key)||!choices.length)return;
  if(event.target===search&&['Home','End'].includes(event.key))return;
  event.preventDefault();
  const index=choices.indexOf(document.activeElement);
  const next=event.key==='Home'?0:event.key==='End'?choices.length-1:
   event.key==='ArrowDown'?Math.min(index+1,choices.length-1):index<=0?choices.length-1:index-1;
  choices[next].focus();
 });
 search.oninput=refreshOptions;
 return ()=>{
  toggle.disabled=select.disabled;
  value.textContent=select.selectedOptions[0]?.textContent||caption.textContent;
  toggle.replaceChildren(productIcon(select.value),value);
  search.placeholder=t('connectionSearchProducts');
  search.setAttribute('aria-label',search.placeholder);
  if(select.disabled)close();
  else if(isOpen())refreshOptions();
 };
}

function decorateProduct(select){
 if(!productPickers.has(select))productPickers.set(select,createProductPicker(select));
 productPickers.get(select)();
}

bridge.register({
 connectionProductNoMatch:'没有匹配的产品',connectionMessagingProducts:'消息系统',
 connectionAnalyticsProducts:'分析库',connectionDatabaseProducts:'关系数据库'
},{
 connectionProductNoMatch:'No matching products',connectionMessagingProducts:'Messaging',
 connectionAnalyticsProducts:'Analytics',connectionDatabaseProducts:'Relational databases'
});
function replacementFor(opener){
 const previous=opener?.closest('[data-connection-card]');
 if(!visible||!previous)return null;
 const key=control=>control.dataset.connectionAction||control.dataset.connectionCheck||control.getAttribute('href');
 const action=key(opener);
 if(!action)return null;
 const card=[...$('connection-list').children].find(item=>item.dataset.connectionCard===previous.dataset.connectionCard);
 const replacement=card&&[...card.querySelectorAll('button:not(:disabled), a[href]')].find(control=>key(control)===action);
 return replacement||card?.querySelector('button[data-connection-action="edit"]')||$('connections-nav');
}
function renderProbeNodes(){
 const panel=$('connection-probe-executors');
 if(!panel)return;
 const enabled=catalog?.some(product=>product.connectionProbeRouting==='RATIS_EXECUTOR'||product.connectionExplorerRouting==='RATIS_EXECUTOR');
 panel.classList.toggle('hidden',!enabled);
 if(!enabled)return;
 const control=$('connection-probe-executor');
 const current=text('option',t('connectionProbeCurrent'));current.value='';
 control.replaceChildren(current,...probeNodes.map(node=>{
  const option=text('option',node.id);option.value=node.id;return option;
 }));
 control.value=probeNode;
 const more=$('connection-probe-next');more.hidden=!probeNodesNext;more.disabled=probeNodesBusy;
 $('connection-probe-node-status').textContent=probeNodesError||(probeNodesBusy?t('pending'):'');
}
async function loadProbeNodes(after=''){
 if(probeNodesBusy||!catalog?.some(product=>product.connectionProbeRouting==='RATIS_EXECUTOR'||product.connectionExplorerRouting==='RATIS_EXECUTOR'))return;
 const ticket=++probeNodesVersion;
 probeNodesBusy=true;probeNodesError='';renderProbeNodes();
 try{
  const page=await bridge.api('/nodes?limit=50'+(after?'&after='+encodeURIComponent(after):''));
  if(ticket!==probeNodesVersion)return;
  const scope=bridge.session()?.nodeScope;
  const eligible=page.nodes.filter(node=>node.state==='HEALTHY'&&node.id!==page.localNodeId
   &&['CONTROLLER_WORKER','AGENT'].includes(node.role)&&(!scope||scope.includes(node.id)));
  probeNodes=after?[...probeNodes,...eligible]:eligible;
  if(!probeNodes.some(node=>node.id===probeNode))probeNode='';
  probeNodesNext=page.next;
 }catch(cause){
  if(ticket===probeNodesVersion)probeNodesError=cause.message;
 }finally{
  if(ticket===probeNodesVersion){probeNodesBusy=false;renderProbeNodes();}
 }
}
function explorerRouting(product){
 const routing={formats:product.connectionCatalogFormats,preview:product.connectionExplorerPreview,
  roles:product.connectionExplorerRoles,gaussCatalog:product.connectionExplorer==='LOCAL_GAUSSDB'};
 if(product.connectionExplorerRouting==='RATIS_EXECUTOR')
  Object.assign(routing,{nodes:probeNodes.map(node=>node.id),executor:probeNode});
 return routing;
}
function render(){
 const admin=bridge.can('ACCOUNT_ADMIN');
 $('connections-nav').textContent=t('connections');
 $('connections-nav').disabled=!admin&&!bridge.session?.()?.connectionStatusAvailable;
 document.querySelectorAll('[data-connections-i18n]').forEach(item=>item.textContent=t(item.dataset.connectionsI18n));
 if(!visible)return;
 renderProbeNodes();
 $('connection-create').classList.toggle('hidden',!admin);
 $('connection-status-access').classList.toggle('hidden',!admin);
 $('connection-reload').disabled=pending;
 $('connection-create').disabled=pending||!catalog?.length;
 $('connection-next').disabled=pending||!next;
 $('connection-redis-trademark').classList.toggle('hidden',!entries.some(entry=>entry.product==='REDIS_STREAMS'));
 $('connection-message').textContent=error||(pending?t('pending'):entries.length?'':t(admin?'connectionEmpty':'connectionStatusEmpty'));
 const root=$('connection-list');
 const focused=root.contains(document.activeElement)?document.activeElement:null;
 root.replaceChildren();
 for(const entry of entries){
  const card=text('article','','subscription-card');
  card.dataset.connectionCard=entry.id;
  const logo=brandMark(entry.product);if(logo)card.append(logo);
  const product=catalog?.find(row=>row.id===entry.product);
  const identityOnly=['LOCAL_IDENTITY','NATIVE_ENGINE_IDENTITY'].includes(product?.connectionProbe)
   ||entry.product==='GAUSSDB'&&product?.connectionProbe==='LOCAL_JDBC';
  const roles=Array.isArray(entry.roles)?entry.roles:entry.roles?Object.keys(entry.roles):availableRoles(entry.product);
  const edit=text('button',t('connectionEdit'),'quiet');edit.type='button';edit.onclick=()=>openEditor(entry);
  edit.dataset.connectionAction='edit';
  card.append(text('strong',entry.name),text('p',[names[entry.product]||entry.product,...roles.map(role=>t('connection_'+role))].join(' · ')),
   text('span',t(!admin&&entry.status==='UNTESTED'?'connectionStatusNotObserved':'connection_'+entry.status),'badge'));
  if(admin)card.append(text('code',entry.id),text('p',entry.endpoint,'route'),edit);
  if(entry.product==='GAUSSDB'){
   const scope=product?.connectionExplorer==='LOCAL_GAUSSDB'?'connectionGaussCatalogScope':identityOnly?'connectionIdentityOnly':null;
   if(scope)card.append(text('p',t(scope),'subtle'));
  }
  if(entry.lastTest){
   const last=entry.lastTest;
   const code=identityOnly&&last.code==='CONNECTION_REACHABLE'?'connectionIdentityVerified':last.code;
   const evidence=text('p',[
    last.role?t('connection_'+last.role):t('connectionTestShared'),
    `${t('connectionTestNode')} ${last.nodeId}`,
    `${t('connectionTestRevision')} ${last.revision}`,
    t('connectionTestObservedAt')
   ].join(' · ')+' ','subtle');
   const time=text('time',new Date(last.observedAt).toLocaleString());time.dateTime=last.observedAt;
   evidence.append(time);card.append(text('p',t(code),'subtle'),evidence);
   if(last.serverVersion)card.append(text('p',t('connectionDetectedVersion')+' · '+last.serverVersion,'subtle'));
  }
  if(!admin){root.append(card);continue;}
  const batch=window.RivomeshConnectionBatch?.button(entry.id);
  if(batch){batch.dataset.connectionAction='batch';card.append(batch);}
  const browseCaption=explorerCaption(product);
  if(window.RivomeshConnectionExplorer&&browseCaption
    &&(!product.connectionExplorerRoles||roles.some(role=>product.connectionExplorerRoles.includes(role)))){
   const browse=text('button',t(browseCaption),'quiet');
   browse.dataset.connectionAction='browse';
   browse.type='button';browse.onclick=()=>window.RivomeshConnectionExplorer.open(entry,explorerRouting(product));
   card.append(browse);
  }
  const sourceProbe=typeof product?.connectionProbe==='string'&&product.connectionProbe.startsWith('LOCAL_')
   &&product.connectionProbe.endsWith('_SOURCE');
  if(identityOnly||product?.connectionProbe==='LOCAL_JDBC'||sourceProbe&&roles.includes('SOURCE')){
   const inProgress=testing.get(entry.id),testRoles=sourceProbe?['SOURCE']:roles.length?roles:[null];
   for(const role of testRoles){
    const label=identityOnly?'connectionTestIdentity':role==='SOURCE'?'connectionTestSource':role==='SINK'?'connectionTestSink':'connectionTest';
    const test=text('button',t(inProgress?.role===role?'connectionTesting':label),'quiet');
    test.dataset.connectionAction='test-'+(role||'shared');
    test.dataset.connectionTest=role||'shared';
    test.type='button';test.disabled=Boolean(inProgress);
    test.onclick=()=>testConnection(entry,role);card.append(test);
   }
   if(window.RivomeshConnectionMetrics){
    const trend=text('button',t('connectionHistory'),'quiet');
    trend.dataset.connectionAction='history';
    trend.type='button';trend.onclick=()=>openHistory(entry);card.append(trend);
   }
  }
  if(window.RivomeshConnectionReadiness&&catalog?.some(row=>row.id===entry.product&&row.connectionPreflight==='LOCAL_JDBC')){
   const actions=text('section','','detail-actions');
   for(const role of roles){
    const check=text('button',t(role==='SOURCE'?'connectionCheckSource':'connectionCheckSink'),'quiet');
    check.type='button';check.dataset.connectionCheck=role;
    check.onclick=()=>window.RivomeshConnectionReadiness.open(entry,role);actions.append(check);
   }
   card.append(actions);
  }
  const nativeWorkspace=bridge.session()?.sqlWorkspaceAvailable&&window.RivomeshSqlWorkspace;
  if(nativeWorkspace&&(product?.nativeSql||product?.connectionCatalogFormats?.length)
     ||!nativeWorkspace&&window.RivomeshConnectionQueryWorkspace&&product?.connectionQuery==='LOCAL_SQL'){
   const query=text('button',t(nativeWorkspace?'query-workspace':'connectionQueryWorkspace'),'quiet');query.type='button';
   query.dataset.connectionAction='query';
   query.onclick=()=>nativeWorkspace?window.RivomeshSqlWorkspace.open(entry):window.RivomeshConnectionQueryWorkspace.open(entry);
   card.append(query);
  }
  root.append(card);
 }
 replacementFor(focused)?.focus({preventScroll:true});
 if(dialog.open)setInputs();
}
function closeHistory(){
 if(!history)return;
 const {dialog,content}=history;
 history=null;window.RivomeshConnectionMetrics?.clear(content);dialog.close();dialog.remove();
}
function openHistory(connection){
 closeHistory();
 const dialog=text('dialog','','failure-review-dialog'),content=text('section'),range=text('select');
 for(const [days,label] of [[1,'connectionDay'],[7,'connectionWeek'],[30,'connectionMonth']]){
  const option=text('option',t(label));option.value=days;range.append(option);
 }
 range.value='7';
 range.setAttribute('aria-label',t('connectionHistory'));
 const close=text('button',t('connectionClose'),'quiet'),title=text('h2',t('connectionHistory')+' · '+connection.name);
 close.onclick=closeHistory;
 dialog.setAttribute('aria-label',title.textContent);
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeHistory();});
 bridge.layoutDialog(dialog,title,close,[text('p',t('connectionHistoryNode'),'subtle'),range,content]);
 document.body.append(dialog);
 const current={dialog,content};
 history=current;
 bridge.showManagedDialog(dialog);
 let request=0;
 async function load(){
  const observed=++request;
  content.replaceChildren(text('p',t('pending'),'subtle'));
  try{
   const data=await bridge.api('/connections/'+encodeURIComponent(connection.id)+'/metrics?days='+range.value);
   if(history===current&&observed===request)
    window.RivomeshConnectionMetrics.render(content,data,{labelKey:'connectionLatency',quantity:'milliseconds',summary:true});
  }catch(error){
   if(history===current&&observed===request)content.replaceChildren(text('p',error.message,'callout warning'));
  }
 }
 range.onchange=load;load();
}
async function testConnection(entry,role){
 if(testing.has(entry.id)||!bridge.can('ACCOUNT_ADMIN'))return;
 const request=bridge.requestId();
 const executorNodeId=catalog?.some(product=>product.id===entry.product&&product.connectionProbeRouting==='RATIS_EXECUTOR')?probeNode:'';
 const attempt={role};testing.set(entry.id,attempt);render();
 try{
  const result=await bridge.api('/connections/'+encodeURIComponent(entry.id)+'/test',
   {method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':request},
    body:JSON.stringify({expectedRevision:entry.revision,...(role?{role}:{}),...(executorNodeId?{executorNodeId}:{})})});
  if(testing.get(entry.id)!==attempt)return;
  if(result?.id!==entry.id||result.revision!==entry.revision||result.lastTest?.revision!==entry.revision
   ||role&&result.lastTest.role!==role||executorNodeId&&result.lastTest.nodeId!==executorNodeId)
   throw new Error(t('CONNECTION_TEST_SUPERSEDED'));
  entries=entries.map(row=>row.id===entry.id&&row.revision===entry.revision?result:row);
 }catch(cause){
  if(testing.get(entry.id)===attempt)bridge.notify(cause.message);
 }finally{
  if(testing.get(entry.id)===attempt){testing.delete(entry.id);render();}
 }
}
async function load(after=''){
 const admin=bridge.can('ACCOUNT_ADMIN');
 if(!visible||pending||!admin&&!bridge.session?.()?.connectionStatusAvailable)return;
 const ticket=++pageGeneration;
 pending=true;error='';render();
 try{
  const [products,page]=await Promise.all([
   !admin||catalog?Promise.resolve(catalog):bridge.api('/connection-products'),
   bridge.api((admin?'/connections':'/connection-status')+'?limit=20'+(after?'&after='+encodeURIComponent(after):''))
  ]);
  if(ticket!==pageGeneration)return;
  catalog=products;entries=page.connections;next=page.next;
  if(admin&&!after)void loadProbeNodes();
 }catch(cause){if(ticket===pageGeneration)error=cause.message;}
 finally{if(ticket===pageGeneration){pending=false;render();}}
}
function closeStatusAccess(){
 if(!statusDialog)return;
 const closing=statusDialog;statusDialog=null;closing.close();closing.remove();
}
async function openStatusAccess(){
 if(!bridge.can('ACCOUNT_ADMIN'))return;
 closeStatusAccess();
 const editor=text('dialog'),title=text('h2',t('connectionStatusAccess')),close=text('button','×','quiet');
 title.id='connection-status-access-title';editor.setAttribute('aria-labelledby',title.id);
 close.setAttribute('aria-label',t('connectionClose'));close.onclick=closeStatusAccess;
 const account=document.createElement('select'),ids=document.createElement('textarea');
 ids.rows=6;ids.maxLength=13000;ids.disabled=true;account.disabled=true;
 const accountLabel=text('label',t('connectionStatusAccount')),idsLabel=text('label',t('connectionStatusIds'));
 accountLabel.append(account);idsLabel.append(ids);
 const feedback=text('p',t('pending'),'subtle');feedback.setAttribute('role','status');
 const save=text('button',t('connectionStatusSave'),'primary');save.type='button';save.disabled=true;
 const footer=text('div');footer.append(save);
 bridge.layoutDialog(editor,title,close,[accountLabel,idsLabel,text('p',t('connectionStatusHelp'),'subtle'),feedback],footer);
 editor.addEventListener('cancel',event=>{event.preventDefault();closeStatusAccess();});
 document.body.append(editor);statusDialog=editor;bridge.showManagedDialog(editor);
 let revision=null,version=0;
 const active=()=>statusDialog===editor;
 const route=()=>'/connection-access/'+encodeURIComponent(account.value);
 async function read(){
  const current=++version;
  ids.value='';ids.disabled=true;save.disabled=true;feedback.textContent=t('pending');
  try{
   const value=await bridge.api(route());
   if(!active()||current!==version)return;
   revision=value.revision;ids.value=value.connections.join('\n');ids.disabled=false;save.disabled=false;feedback.textContent='';
  }catch(cause){if(active()&&current===version)feedback.textContent=cause.message;}
 }
 save.onclick=async()=>{
  if(save.disabled)return;
  account.disabled=true;ids.disabled=true;save.disabled=true;feedback.textContent=t('pending');
  const connections=ids.value.split(/[\s,]+/).filter(Boolean);
  try{
   const result=await bridge.api(route(),{method:'PUT',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
    body:JSON.stringify({expectedRevision:revision,connections})});
   if(!active())return;
   revision=result.revision;ids.value=result.connections.join('\n');feedback.textContent=t('connectionStatusSaved');
  }catch(cause){if(active())feedback.textContent=cause.message;}
  finally{if(active()){account.disabled=false;ids.disabled=false;save.disabled=false;}}
 };
 account.onchange=read;
 try{
  const page=await bridge.api('/accounts');
  if(!active())return;
  const readers=(page.users||[]).filter(user=>user.enabled&&!user.deleted&&user.role!=='ADMIN');
  for(const reader of readers){const option=text('option',reader.id);option.value=reader.id;account.append(option);}
  if(!readers.length){feedback.textContent=t('connectionStatusNoAccounts');return;}
  account.disabled=false;await read();
 }catch(cause){if(active())feedback.textContent=cause.message;}
}
function closeEditor(){
 editorGeneration++;saving=false;selected=null;wizardEditor=null;form.reset();
 $('connection-error').textContent='';if(dialog.open)dialog.close();
}
function openEditor(entry=null,fromWizard=null){
 if(!bridge.can('ACCOUNT_ADMIN')||!catalog?.length)return;
 closeEditor();
 selected=entry;
 wizardEditor=fromWizard;
 const products=new Set(catalog.map(row=>row.id));
 if(entry)products.add(entry.product);
 fields.product.replaceChildren(...[...products].map(id=>{
  const option=text('option',names[id]||id);option.value=id;return option;
 }));
 fields.connectionId.value=entry?.id||'';fields.connectionId.readOnly=Boolean(entry);
 fields.name.value=entry?.name||'';fields.product.value=entry?.product||fromWizard?.slot.product||catalog[0].id;
 fields.username.value=entry?.username||'';fields.endpoint.value=entry?.endpoint||'';
 $('connection-clear-label').classList.toggle('hidden',entry?.credentialConfigured!==true);
 setRoleValues(entry);
 bridge.showManagedDialog(dialog);
}
form.onsubmit=async event=>{
 event.preventDefault();
 if(saving||!bridge.can('ACCOUNT_ADMIN'))return;
 const ticket=editorGeneration,prior=selected,fromWizard=wizardEditor;
 const body={name:fields.name.value,endpoint:fields.endpoint.value,username:fields.username.value,
  ...(prior?{expectedRevision:prior.revision}:{id:fields.connectionId.value,product:fields.product.value})};
 body.roles={};
 for(const group of roleForms){
  const role=group.dataset.connectionRole;
  if(!group.querySelector('[data-role-enabled]').checked||group.classList.contains('hidden'))continue;
  const config={};
  for(const input of group.querySelectorAll('[data-role-value]')){
   if(input.disabled)continue;
   const key=input.dataset.roleValue,value=key==='credential'?input.value:input.value.trim();
   if(value)config[key]=value;
   else if(key!=='credential'&&prior?.roles?.[role]?.[key]!=null)config[key]=null;
  }
  if(group.querySelector('[data-role-clear]').checked)config.credential=null;
  if(role==='SOURCE'&&fields.product.value==='KAFKA'){
   const brokers=kafkaFields.additionalBootstrapServers.value.trim();
   config.kafka={additionalBootstrapServers:brokers?brokers.split(',').map(value=>value.trim()):[],
    securityProtocol:kafkaFields.securityProtocol.value,
    saslMechanism:kafkaFields.saslMechanism.disabled?'PLAIN':kafkaFields.saslMechanism.value,
    tlsTrustCertsFilePath:kafkaFields.tlsTrustCertsFilePath.disabled?null:kafkaFields.tlsTrustCertsFilePath.value.trim()||null};
  }
  if(role==='SOURCE'&&fields.product.value==='MYSQL'){
   const members=mysqlGroupInput.value.trim();
   if(members)config.mysqlGroup={additionalMembers:members.split(',').map(value=>value.trim())};
   else if(prior?.roles?.SOURCE?.mysqlGroup)config.mysqlGroup=null;
  }
  if(role==='SOURCE'&&fields.product.value==='NATS_JETSTREAM'){
   const candidates=natsSourceInput.value.trim();
   config.natsJetStream={endpoints:candidates?candidates.split(',').map(value=>value.trim()):[]};
  }
  if(role==='SOURCE'&&fields.product.value==='PULSAR'){
   config.pulsar={};
   for(const [key,input] of Object.entries(pulsarSourceFields))config.pulsar[key]=input.value.trim()||null;
  }
  const brokerProfile=role==='SOURCE'?savedBrokerProfiles[fields.product.value]:null;
  if(brokerProfile?.key){
   config[brokerProfile.key]={};
   for(const [key,,list,input] of brokerProfile.fields){
    const value=input.value.trim();
    config[brokerProfile.key][key]=list?(value?value.split(',').map(item=>item.trim()):[]):value;
   }
  }
  body.roles[role]=config;
 }
 if(!Object.keys(body.roles).length){
  $('connection-error').textContent=t('CONNECTION_ROLES_INVALID');return;
 }
 if(fields.clearCredential.checked)body.credential=null;
 else if(fields.credential.value)body.credential=fields.credential.value;
 saving=true;setInputs();$('connection-error').textContent='';
 try{
  const saved=await bridge.api(prior?'/connections/'+encodeURIComponent(prior.id):'/connections',
   {method:prior?'PUT':'POST',headers:{'Content-Type':'application/json','X-Request-ID':bridge.requestId()},
    body:JSON.stringify(body)});
  if(ticket!==editorGeneration)return;
  closeEditor();bridge.notify(t('connectionSaved'));
  if(fromWizard&&wizard===fromWizard.state&&wizard.slots.get(fromWizard.slot.key)===fromWizard.slot
   &&saved?.id===body.id&&saved.product===body.product&&saved.revision&&Object.hasOwn(saved.roles||{},fromWizard.role)){
   wizard.entries=[...wizard.entries.filter(row=>row.id!==saved.id),saved];
   selectWizardConnection(fromWizard.slot,saved);
   syncWizard();
   fromWizard.slot.label.querySelector('select').focus();
  }
  await load();
 }catch(cause){
  if(ticket===editorGeneration){saving=false;setInputs();$('connection-error').textContent=cause.message;}
 }
};
fields.product.onchange=()=>setRoleValues(null);
for(const group of roleForms){
 group.querySelector('[data-role-enabled]').onchange=setInputs;
 group.querySelector('[data-role-clear]').onchange=setInputs;
}
$('connection-create').onclick=()=>openEditor();
$('connection-status-access').onclick=openStatusAccess;
$('connection-close').onclick=closeEditor;
dialog.addEventListener('cancel',event=>{event.preventDefault();closeEditor();});
$('connection-reload').onclick=()=>load();
$('connection-next').onclick=()=>{if(next)load(next);};
const probeSelector=$('connection-probe-executor');
if(probeSelector){
 probeSelector.onchange=()=>{probeNode=probeSelector.value;};
 $('connection-probe-next').onclick=()=>{if(probeNodesNext)loadProbeNodes(probeNodesNext);};
}
function setVisible(value){
 if(value===visible)return;
 visible=value;
 if(value)load();else{closeEditor();closeStatusAccess();window.RivomeshConnectionReadiness?.close();window.RivomeshConnectionQueryWorkspace?.close();}
}
function beginWizard(){
 endWizard();
 wizard={entries:[],next:null,loading:false,error:'',slots:new Map(),sourceTables:[]};
 if(bridge.can('ACCOUNT_ADMIN'))void loadWizardConnections();
 else syncWizard();
}
function endWizard(){
 if(!wizard)return;
 if(wizardEditor?.state===wizard)closeEditor();
 for(const slot of wizard.slots.values())showWizardInputs(slot);
 wizard=null;
 window.RivomeshConnectionExplorer?.closeInvalidPicker();
 $('wizard-source-connections').replaceChildren();
 $('wizard-target-connection').replaceChildren();
 $('wizard-journal-connection').replaceChildren();
}
function removeWizardSlot(key){
 const selected=wizard.slots.get(key);
 if(!selected)return;
 showWizardInputs(selected);
 if(key==='source')wizard.sourceTables=[];
 selected.group.remove();wizard.slots.delete(key);
}
function showWizardInputs(slot){
 for(const control of slot.controls){
  control.readOnly=true;
  control.closest('label')?.classList.add('wizard-connection-hidden');
 }
}
function slot(container,key,product,label,controls,fill,idField){
 const prior=wizard.slots.get(key);
 if(prior&&prior.product===product){
  refreshWizardSlot(prior);
  return;
 }
 removeWizardSlot(key);
 const caption=text('span',t(label)),group=text('div'),controlLabel=text('label');
 controlLabel.append(caption);group.append(controlLabel);
 const selection={key,group,label:controlLabel,caption,labelKey:label,product,controls,fill,idField,definition:null};
 wizard.slots.set(key,selection);
 container.append(group);container.classList.remove('hidden');
 refreshWizardSlot(selection);
}
function refreshWizardSlot(slot){
 slot.caption.textContent=t(slot.labelKey);
 const role=slot.idField?'SINK':'SOURCE';
 const choices=wizard.entries.filter(row=>row.product===slot.product&&(!row.roles||Object.hasOwn(row.roles,role)));
 const select=slot.label.querySelector('select')||text('select');
 const hint=text('option',t('connectionChooseSaved'));
 hint.value='';hint.disabled=true;
 select.replaceChildren(hint);
 for(const connection of choices){
  const option=text('option',connection.name+' · '+connection.id);option.value=connection.id;select.append(option);
 }
 select.required=true;
 select.value=slot.definition?.id??'';
 showWizardInputs(slot);
 select.onchange=()=>{
  if(!select.isConnected||wizard?.slots.get(slot.key)!==slot)return;
  selectWizardConnection(slot,choices.find(connection=>connection.id===select.value)||null);
  wizardSourceValid();
  syncWizardChooser(slot);
  if(slot.key==='source'){renderWizardSourceVersion();syncWizardRouteChoosers();}
  window.RivomeshConnectionExplorer?.closeInvalidPicker();
 };
 if(!select.isConnected)slot.label.append(select);
 let create=slot.group.querySelector('[data-wizard-create-connection]');
 if(bridge.can('ACCOUNT_ADMIN')&&catalog?.some(product=>product.id===slot.product)&&availableRoles(slot.product).includes(role)){
  if(!create){
   create=text('button','','quiet');create.type='button';create.dataset.wizardCreateConnection='';
   slot.group.append(create);
  }
  create.textContent=t('connectionCreate');
  create.onclick=()=>openEditor(null,{state:wizard,slot,role});
 }else create?.remove();
 slot.group.querySelector('[data-wizard-catalog-status]')?.remove();
 if(wizard.loading||wizard.error||wizard.next){
  const status=text('div');status.dataset.wizardCatalogStatus='';
  if(wizard.loading)status.append(text('p',t('pending'),'subtle'));
  if(wizard.error)status.append(text('p',wizard.error,'error'));
  if(!wizard.loading){
   const load=text('button',t(wizard.error?'connectionWizardRetry':'connectionWizardMore'),'quiet');
   load.type='button';load.onclick=()=>loadWizardConnections(wizard.next);status.append(load);
  }
  slot.group.append(status);
 }
 syncWizardChooser(slot);
}
function selectWizardConnection(slot,definition){
 if(slot.key==='source'&&slot.definition&&slot.definition.id!==definition?.id){
  wizard.sourceTables=[];
  if($('create-form').elements.sourceScope.value==='TABLES'){
   $('create-form').elements.sourceDatabase.value='';
   $('create-form').elements.pgSchemas.value='';
  }
 }
 slot.definition=definition;
 showWizardInputs(slot);
 if(definition)slot.fill(definition);
}

async function loadWizardConnections(after=null){
 const state=wizard;
 if(!state||state.loading)return;
 state.loading=true;state.error='';syncWizard();
 try{
  const products=catalog?Promise.resolve(catalog):bridge.api('/connection-products').catch(()=>null);
  const [page,profiles]=await Promise.all([bridge.api('/connections?limit=50'+(after?'&after='+encodeURIComponent(after):'')),products]);
  if(wizard===state){
   const fetched=Array.isArray(page.connections)?page.connections:[];
   state.entries=after?[...new Map([...state.entries,...fetched].map(row=>[row.id,row])).values()]:fetched;
   state.next=page.next||null;
   if(!catalog&&Array.isArray(profiles))catalog=profiles;
   if(catalog?.some(product=>product.connectionExplorerRouting==='RATIS_EXECUTOR'))void loadProbeNodes();
  }
 }catch(error){if(wizard===state)state.error=error.message;}
 finally{if(wizard===state){state.loading=false;syncWizard();wizardSourceValid();}}
}
function pickProfile(slot,role){
 if(!slot?.definition?.revision||!Object.hasOwn(slot.definition.roles||{},role)||!bridge.can('ACCOUNT_ADMIN')||
  !bridge.can('TASK_CREATE')||!window.RivomeshConnectionExplorer)return null;
 const product=catalog?.find(row=>row.id===slot.product);
 return explorerCaption(product)&&(!product.connectionExplorerRoles||product.connectionExplorerRoles.includes(role))?product:null;
}
function pickWizardObject(slot,role,anchor,updates,help,multiple){
 const state=wizard,definition=slot.definition,product=pickProfile(slot,role);
 const current=()=>wizard===state&&state?.slots.get(slot.key)===slot&&slot.definition===definition&&anchor.isConnected&&
  !anchor.closest('#step-0, #step-1')?.classList.contains('hidden')&&
  $('create-dialog').open&&bridge.can('TASK_CREATE')&&bridge.can('ACCOUNT_ADMIN');
 if(product&&current())window.RivomeshConnectionExplorer.open(definition,explorerRouting(product),{role,current,updates,help,...multiple});
}
function installPicker(container,caption,select,attribute='data-wizard-object-picker'){
 let button=container.querySelector(':scope > ['+attribute+']');
 if(!caption){button?.remove();return;}
 if(!button){
  button=text('button','','quiet');button.type='button';button.setAttribute(attribute,'');
  container.append(button);
 }
 button.textContent=t(caption);button.onclick=()=>select(button);
}
const validObject=value=>typeof value==='string'&&value.length>0&&value.trim()===value&&!value.includes('\0');
const splitValues=(input,separator)=>input.value.split(separator).map(value=>value.trim()).filter(Boolean);
function extendValues(input,value,separator,distinct=value=>value){
 const values=splitValues(input,separator);
 return values.some(prior=>distinct(prior)===distinct(value))?input.value:[...values,value].join(separator===','?', ':'\n');
}
function sourceSelection(product,kind,scope,item,route=null){
 const f=$('create-form').elements,baseTable=['BASE TABLE','TABLE','PARTITIONED TABLE'].includes(item.type);
 if(!validObject(item.name))return null;
 if(route){
  if(kind!=='TABLE'||!baseTable)return null;
  const namespace=product==='MYSQL'?scope.catalog:scope.schema;
  const included=product==='MYSQL'?splitValues(f.sourceDatabase,',').includes(namespace)
   :product==='POSTGRESQL'?f.pgDatabase.value.trim()===scope.catalog&&splitValues(f.pgSchemas,',').includes(namespace)
   :product==='ORACLE'?f.oraclePdb.value.trim()===scope.catalog&&splitValues(f.oracleTables,/[,\n]/).includes(namespace+'.'+scope.table)
   :f.sqlServerDatabase.value.trim()===scope.catalog&&splitValues(f.sqlServerTables,/[,\n]/).includes(namespace+'.'+scope.table);
  return included?[[route.querySelector('[data-field=sourceDatabase]'),namespace],
   [route.querySelector('[data-field=sourceTable]'),scope.table]]:null;
 }
 const listName=value=>validObject(value)&&!/[\r\n,]/.test(value);
 if(product==='MYSQL')return kind==='CATALOG'&&listName(item.name)?[[f.sourceDatabase,extendValues(f.sourceDatabase,item.name,',')]]:null;
 const database={POSTGRESQL:f.pgDatabase,ORACLE:f.oraclePdb,SQLSERVER:f.sqlServerDatabase}[product];
 if(!database||!validObject(scope.catalog))return null;
 if(kind==='CATALOG'){
  if(product==='ORACLE'&&!/^[A-Z][A-Z0-9_]{0,127}$/.test(scope.catalog))return null;
  return [[database,scope.catalog]];
 }
 if(database.value.trim()&&database.value.trim()!==scope.catalog)return null;
 if(product==='POSTGRESQL')return kind==='SCHEMA'&&listName(scope.schema)
  ?[[database,scope.catalog],[f.pgSchemas,extendValues(f.pgSchemas,scope.schema,',')]]:null;
 if(kind!=='TABLE'||!baseTable)return null;
 const name=scope.schema+'.'+scope.table,oracle=product==='ORACLE',names=oracle?f.oracleTables:f.sqlServerTables;
 const pattern=oracle?/^[A-Z][A-Z0-9_]{0,127}\.[A-Z][A-Z0-9_]{0,127}$/:/^[A-Za-z_][A-Za-z0-9_]{0,127}\.[A-Za-z_][A-Za-z0-9_]{0,127}$/;
 if(!pattern.test(name)||oracle&&!/^[A-Z][A-Z0-9_]{0,127}$/.test(scope.catalog)||
  !oracle&&name.toLowerCase()===f.sqlServerFence.value.trim().toLowerCase())return null;
 const value=extendValues(names,name,/[,\n]/,oracle?undefined:name=>name.toLowerCase());
 return value.split(/[,\n]/).filter(value=>value.trim()).length<=200?[[database,scope.catalog],[names,value]]:null;
}
const configurableTableScope=new Set(['MYSQL','POSTGRESQL']);
const catalogNamespaces=new Set(['MYSQL','OCEANBASE','CLICKHOUSE','DORIS','HIVE','GBASE_8A','GBASE_8S']);
const baseTable=item=>['BASE TABLE','TABLE','PARTITIONED TABLE'].includes(item.type);
function sourceTableNamespace(product,scope){return product==='MYSQL'?scope.catalog:scope.schema;}
function wizardSelectedTables(){
 const f=$('create-form').elements;
 if(!configurableTableScope.has(f.sourceType.value)||f.sourceScope.value!=='TABLES')return null;
 const tables=new Map();
 for(const {scope,item} of wizard?.sourceTables||[]){
  const name=sourceTableNamespace(f.sourceType.value,scope);
  if(!tables.has(name))tables.set(name,[]);
  tables.get(name).push(item.name);
 }
 return Object.fromEntries(tables);
}
function renderSourceScope(){
 const f=$('create-form').elements;
 const allowed=configurableTableScope.has(f.sourceType.value);
 $('wizard-source-scope').hidden=!allowed;
 f.sourceScope.disabled=!allowed;
 const summary=$('wizard-source-tables');
 const tables=wizardSelectedTables();
 summary.hidden=tables===null;
 summary.textContent=tables?Object.entries(tables).flatMap(([schema,names])=>names.map(name=>schema+'.'+name)).join(' · ')||t('wizardScopeChooseTables'):'';
}
function pickSource(slot,anchor){
 const f=$('create-form').elements,product=slot.product;
 const tableMode=configurableTableScope.has(product)&&f.sourceScope.value==='TABLES';
 if(!tableMode&&!['MYSQL','POSTGRESQL','ORACLE','SQLSERVER'].includes(product))return;
 const eligible=entry=>{
  if(!tableMode)return Boolean(sourceSelection(product,entry.kind,entry.scope,entry.item));
  const namespace=sourceTableNamespace(product,entry.scope);
  return entry.kind==='TABLE'&&baseTable(entry.item)&&validObject(entry.item.name)&&validObject(namespace)
    &&!/[\r\n,]/.test(namespace)&&(product!=='POSTGRESQL'||!f.pgDatabase.value.trim()||f.pgDatabase.value.trim()===entry.scope.catalog);
 };
 const selected=tableMode?wizard.sourceTables.map(entry=>[JSON.stringify([entry.kind,entry.scope]),entry]):[];
 pickWizardObject(slot,'SOURCE',anchor,null,tableMode&&product==='POSTGRESQL'?'wizardPublicationMatch':null,{eligible,selected,apply:entries=>{
  if(tableMode){
   if(entries.some(entry=>!eligible(entry)))return false;
   if(product==='POSTGRESQL'&&new Set(entries.map(entry=>entry.scope.catalog)).size>1)return false;
   wizard.sourceTables=entries;
   const namespace=product==='MYSQL'?f.sourceDatabase:f.pgSchemas;
   namespace.value=[...new Set(entries.map(entry=>sourceTableNamespace(product,entry.scope)))].join(', ');
   if(product==='POSTGRESQL'&&entries.length)f.pgDatabase.value=entries[0].scope.catalog;
   namespace.dispatchEvent(new Event('input',{bubbles:true}));
   renderSourceScope();
   return anchor;
  }
  let focus=anchor;
  for(const {kind,scope,item} of entries){
   const updates=sourceSelection(product,kind,scope,item);
   if(updates)for(const [input,value] of updates){input.value=value;focus=input;}
  }
  return focus;
 }});
}
function targetNamespace(product,kind,scope){
 if(catalogNamespaces.has(product))return kind==='CATALOG'?scope.catalog:null;
 return kind==='SCHEMA'?scope.schema:null;
}
function syncTargetMappingPickers(slot,profile){
 const card=slot.key instanceof HTMLElement?slot.key:null;
 if(slot.key!=='destination'&&!card)return;
 const f=$('create-form').elements;
 const fields=card?[...card.querySelectorAll('.mapping-fields input')]
  :[f.targetSchema,...$('first-extra-mappings').querySelectorAll('input')];
 for(const field of fields){
  installPicker(field.closest('label'),profile&&!brokers.has(slot.product)?'wizardChooseNamespace':null,
   button=>pickWizardObject(slot,'SINK',button,(kind,scope)=>{
    const value=targetNamespace(slot.product,kind,scope);
    return validObject(value)?[[field,value]]:null;
   },'wizardTargetExistingOrCreate'));
 }
}
function syncWizardChooser(slot){
 const role=slot.idField?'SINK':'SOURCE',profile=pickProfile(slot,role);
 const explorer=profile?.connectionExplorer;
 if(slot.key==='source'&&explorer==='LOCAL_JDBC'){
  installPicker(slot.group,'explorerOpen',button=>pickSource(slot,button));
  return;
 }
 if(slot.key==='source'&&['LOCAL_KAFKA_TOPICS','LOCAL_REDIS_STREAMS','LOCAL_NATS_STREAMS'].includes(explorer)){
  const kafka=explorer==='LOCAL_KAFKA_TOPICS',f=$('create-form').elements;
  const input=kafka?f.kafkaSourceTopic:explorer==='LOCAL_NATS_STREAMS'?f.natsSourceStream:f.redisSourceStream;
  installPicker(slot.group,explorerCaptions[explorer],button=>pickWizardObject(slot,role,button,
   (kind,scope,item)=>kind===(kafka?'TOPIC':'STREAM')&&validObject(item.name)?[[input,item.name]]:null));
  return;
 }
 syncTargetMappingPickers(slot,profile);
 const field={LOCAL_KAFKA_TOPICS:'topic',LOCAL_REDIS_STREAMS:'stream'}[explorer];
 const target=slot.key==='destination'?$('primary-messaging'):slot.key instanceof HTMLElement?slot.key.querySelector('.messaging-settings'):null;
 if(field&&target){
  installPicker(slot.group,explorerCaptions[explorer],button=>pickWizardObject(slot,role,button,(kind,scope,item)=>{
   const input=target.querySelector('[data-field='+field+']');
   return kind===field.toUpperCase()&&input&&!input.disabled&&validObject(item.name)?[[input,item.name]]:null;
  }));
 }else installPicker(slot.group,null);
}
function syncWizardRouteChooser(row){
 const source=wizard?.slots.get('source');
 const card=row.closest('.target-settings');
 const target=wizard?.slots.get(card||'destination');
 const visible=!row.closest('.table-routes').classList.contains('hidden');
 const available=pickProfile(source,'SOURCE')?.connectionExplorer==='LOCAL_JDBC'&&visible;
 installPicker(row,available?'explorerOpen':null,button=>pickWizardObject(source,'SOURCE',button,
  (kind,scope,item)=>sourceSelection(source.product,kind,scope,item,row),'explorerRouteScope'));
 installPicker(row,visible&&pickProfile(target,'SINK')?'wizardChooseTargetTable':null,button=>
  pickWizardObject(target,'SINK',button,(kind,scope,item)=>{
   if(kind!=='TABLE'||!baseTable(item)||!validObject(scope.table))return null;
   const table=row.querySelector('[data-field=targetTable]'),namespace=row.querySelector('[data-field=targetNamespace]');
   const name=catalogNamespaces.has(target.product)?scope.catalog:scope.schema;
   return validObject(name)?[[namespace,name],[table,scope.table]]:null;
  },'wizardTargetExistingOrCreate'),'data-wizard-target-object-picker');
}
function syncWizardRouteChoosers(){
 for(const row of $('create-form').querySelectorAll('[data-table-route]'))syncWizardRouteChooser(row);
}
function destinationSlot(container,key,product,url,id){
 slot(container,key,product,'connectionTargetChoice',[url],definition=>{url.value=definition.endpoint;},id);
}
function wizardSourceVersion(){
 const entry=wizard?.slots.get('source')?.definition;
 if(!versionedSources.has(entry?.product))return {};
 return {expected:entry.roles?.SOURCE?.expectedVersion, observed:entry.lastTest?.revision===entry.revision
  ?entry.lastTest.serverVersion:null, observedAt:entry.lastTest?.observedAt};
}
function renderWizardSourceVersion(){
 const state=$('wizard-source-version');
 const source=wizard?.slots.get('source');
 state.hidden=!source?.definition||!versionedSources.has(source.product);
 const {expected,observed,observedAt}=wizardSourceVersion();
 state.textContent=[observed?t('connectionDetectedVersion')+' · '+observed:null,
  observedAt&&observed?new Date(observedAt).toLocaleString():null,
  expected?t('connectionExpectedVersion')+' · '+expected:null].filter(Boolean).join(' · ')||t('connectionVersionNotObserved');
}
function syncWizard(){
 if(!wizard)return;
 const form=$('create-form').elements,source=$('wizard-source-connections'),destination=$('wizard-target-connection');
 const product=form.sourceType.value;
 const sources={
  MYSQL:[form.sourceHost],
  POSTGRESQL:[form.pgUrl],
  SQLSERVER:[form.sqlServerUrl],
  ORACLE:[form.oraclePdbUrl],
  KAFKA:[form.kafkaSourceBootstrap,
   form.kafkaSourceSecurity,form.kafkaSourceMechanism,form.kafkaSourceCa],
  REDIS_STREAMS:[form.redisSourceUrl],
  PULSAR:[form.pulsarSourceUrl,form.pulsarSourceAdmin,form.pulsarSourceCluster,
   form.pulsarSourceListener,form.pulsarSourceCa],
  NATS_JETSTREAM:[form.natsSourceUrl,form.natsSourceExtra]
 };
 const setSource=(controls,definition)=>{
  const [address]=controls;
  if(product==='PULSAR'){
   const settings=definition.roles?.SOURCE?.pulsar;
   address.value=definition.endpoint;
   form.pulsarSourceAdmin.value=settings?.adminUrl||'';
   form.pulsarSourceCluster.value=settings?.cluster||'';
   form.pulsarSourceListener.value=settings?.listenerName||'';
   form.pulsarSourceCa.value=settings?.tlsTrustCertsFilePath||'';
   return;
  }
  if(product==='MYSQL'){
   try{
    const uri=new URL(definition.endpoint.slice(5));
    address.value=uri.hostname;form.sourcePort.value=uri.port||3306;
    const additional=definition.roles?.SOURCE?.mysqlGroup?.additionalMembers||[];
    form.mysqlTopology.value=additional.length?'GROUP_REPLICATION':'AUTO';
    form.mysqlGroupNodes.value=additional.length?[uri.hostname+':'+(uri.port||3306),...additional].join(', '):'';
   }catch{address.value='';}
  }else if(product==='KAFKA'){
   const settings=definition.roles?.SOURCE?.kafka;
   const endpoint=definition.endpoint.replace(/^kafka:\/\//,'');
   const broker=/(?:\]|[^:]):[0-9]+$/.test(endpoint)?endpoint:endpoint+':9092';
   address.value=[broker,...(settings?.additionalBootstrapServers||[])].join(', ');
   form.kafkaSourceSecurity.value=settings?.securityProtocol||'PLAINTEXT';
   form.kafkaSourceMechanism.value=settings?.saslMechanism||'PLAIN';
   form.kafkaSourceCa.value=settings?.tlsTrustCertsFilePath||'';
   form.kafkaSourceSecurity.onchange();
  }else address.value=definition.endpoint;
  if(product==='NATS_JETSTREAM')form.natsSourceExtra.value=(definition.roles?.SOURCE?.natsJetStream?.endpoints||[]).join(', ');
  if(product==='MYSQL')form.mysqlTopology.onchange();
 };
 const savedBroker=Object.hasOwn(savedBrokerProfiles,product);
 const controls=savedBroker?[]:sources[product]||sources.MYSQL;
 slot(source,'source',product,'connectionSourceChoice',product==='MYSQL'
  ?[...controls,form.sourcePort,form.mysqlTopology,form.mysqlGroupNodes]:controls,definition=>{if(!savedBroker)setSource(controls,definition);});
 if(product==='ORACLE'){
  const root=[form.oracleRootUrl];
  slot(source,'oracleRoot',product,'connectionOracleRootChoice',root,definition=>setSource(root,definition));
 }else removeWizardSlot('oracleRoot');
 destinationSlot(destination,'destination',form.targetType.value,form.targetUrl,form.targetId);
 const cards=[...$('extra-targets').querySelectorAll('.target-settings')];
 for(const card of cards){
  const input=field=>card.querySelector('[data-field='+field+']');
  destinationSlot(card.querySelector('.wizard-target-slot'),card,input('product').value,input('url'),input('id'));
 }
 const journal=$('wizard-journal-connection');
 if(form.journalMode.value==='EXTERNAL')slot(journal,'journal',form.journalProduct.value,
  'connectionJournalChoice',[form.journalUrl],definition=>{
   form.journalUrl.value=definition.endpoint;
  },form.journalNamespace);
 else{removeWizardSlot('journal');journal.classList.add('hidden');}
 for(const key of wizard.slots.keys())if(key instanceof HTMLElement&&!cards.includes(key))removeWizardSlot(key);
 renderSourceScope();
 renderWizardSourceVersion();
 syncWizardRouteChoosers();
 window.RivomeshConnectionExplorer?.closeInvalidPicker();
}
function wizardSourceValid(check=false){
 const source=wizard?.slots.get('source'),root=wizard?.slots.get('oracleRoot');
 if(!source||!root)return true;
 const chosen=Boolean(source.definition||root.definition);
 const valid=!chosen||Boolean(source.definition&&root.definition&&source.definition.id!==root.definition.id);
 const select=source.label.querySelector('select');
 if(select){select.setCustomValidity(valid?'':t('connectionOraclePair'));if(check&&!valid)select.reportValidity();}
 return valid;
}
function wizardSelectionsValid(role){
 if(!wizard)return true;
 for(const slot of wizard.slots.values()){
  if((slot.idField?'SINK':'SOURCE')===role&&!slot.label.querySelector('select').reportValidity())return false;
 }
 return role!=='SOURCE'||wizardSourceValid(true);
}
function wizardBinding(){
 if(!wizard)return null;
 const bindings={};
 for(const selected of wizard.slots.values()){
  if(!selected.definition||selected.idField&&!selected.idField.isConnected)continue;
  const reference={id:selected.definition.id,revision:selected.definition.revision,role:selected.idField?'SINK':'SOURCE'};
  if(selected.key==='journal')bindings.journal=reference;
  else if(selected.idField)(bindings.targets??={})[selected.idField.value.trim()]=reference;
  else bindings[selected.key]=reference;
 }
 return Object.keys(bindings).length?bindings:null;
}
function clear(){
 pageGeneration++;visible=false;pending=false;catalog=null;entries=[];next=null;error='';testing.clear();
 probeNodesVersion++;probeNodes=[];probeNode='';probeNodesNext=null;probeNodesBusy=false;probeNodesError='';
 closeEditor();closeStatusAccess();closeHistory();endWizard();window.RivomeshConnectionBatch?.close();window.RivomeshConnectionExplorer?.close();window.RivomeshConnectionReadiness?.close();
 window.RivomeshConnectionQueryWorkspace?.close();
 $('connection-list').replaceChildren();$('connection-message').textContent='';
}
window.RivomeshConnections={render,setVisible,clear,brandMark,decorateProduct,replacementFor,productLabel:product=>names[product]||product,
 beginWizard,endWizard,syncWizard,syncWizardRouteChooser,wizardSourceVersion,wizardSelectedTables,wizardBinding,wizardSelectionsValid};
render();
})();
