(()=>{
'use strict';
const views=window.RivomeshSourceRecoveryViews??=Object.create(null);
function appendGaussDdlObservation(parent,ddl,{text,t}){
 const position=ddl.commitCsn?'CSN '+ddl.commitCsn:ddl.commitLsn?'LSN '+ddl.commitLsn:null;
 parent.append(text('p',[position,t('gaussDdlStatements')+' '+ddl.statements,
  ddl.mixed?t('gaussDdlMixed'):null].filter(Boolean).join(' · ')));
 if(!ddl.examples?.length)return;
 const statements=text('ul');
 for(const item of ddl.examples)statements.append(text('li',item.format+' · '+item.operation+' '+item.kind+(item.shape?' · '+item.shape:'')));
 parent.append(statements);
}
function recoveryDetails({text,t,explain}){
 const gaussSlotAheadCode='GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL';
 const gaussReplicationHbaCode='GAUSSDB_CDC_CN_REPLICATION_HBA_MISSING';
 const gaussDnReplicationAuthCode='GAUSSDB_CDC_CN_DN_REPLICATION_AUTH_REQUIRED';
 const gaussPrimarySlotsCoverStartCode='GAUSSDB_CDC_CN_PRIMARY_SLOTS_COVER_START';
function gaussReplicationAccessGuide(){
 const link=text('a',t('gaussReplicationAccessGuide'));
 link.href='https://support.huaweicloud.com/drs_faq/drs_16_1204.html';
 link.target='_blank';
 link.rel='noopener noreferrer';
 return link;
}
function appendGaussPosition(root,position){
 const data=text('dl','','diagnostic-source-column');
 const required=position.approvedStart?'diagnosticsGaussApprovedStart'
  :position.configuredStart?'diagnosticsGaussStart':'diagnosticsGaussJournal';
 for(const [key,value] of [['diagnosticsGaussSlot',position.slot],[required,position.requiredCsn],
  ['diagnosticsGaussNode',position.node],['diagnosticsGaussConfirmed',position.confirmedCsn]]){
  if(value!=null){
   const item=text('dd');item.append(text('code',value));data.append(text('dt',t(key)),item);
  }
 }
 root.append(data);
}

function appendGaussSnapshot(root,snapshot){
 const data=text('dl','','diagnostic-source-column');
 for(const [key,value] of [['diagnosticsGaussSnapshotRequired',snapshot.requiredCsn],
  ['diagnosticsGaussSnapshotVisible',snapshot.visibleThroughCsn]]){
  if(value!=null){
   const item=text('dd');item.append(text('code',value));data.append(text('dt',t(key)),item);
  }
 }
 root.append(data);
 if(snapshot.code)root.append(text('p',explain(snapshot.code)+(snapshot.sqlState?' · SQLSTATE '+snapshot.sqlState:'')));
}

function gaussReplicationHbaGuidance(report){
 const evidence=report.gaussCnRecovery,probe=evidence?.replication;
 if(report.failureCode!==gaussDnReplicationAuthCode&&report.failureCode!==gaussReplicationHbaCode
    &&probe?.code!==gaussReplicationHbaCode)return null;
 const account=report.gaussCnHbaLogin||evidence?.replicationRole?.login;
 const login=/^[a-zA-Z_][a-zA-Z0-9_]{0,62}$/.test(account||'')&&account.toLowerCase()!=='all'
  ?account:'<capture-role>';
 const cn=probe?.hbaExample?.match(/^(hostssl|host) replication (\S+) (\S+) sha256$/);
 const connectionType=cn?.[1]||'host';
 const workerObserved=cn?.[3]?.startsWith('<')?null:cn?.[3];
 const details=text('details','','diagnostics-gauss-hba-example');
 details.open=true;
 const cnRule=text('pre'),dnRule=text('pre');
 const worker=text('input'),network=text('input');
 function address(input,fallback){
  const value=input.value.trim();
  const match=value.match(/^([0-9]{1,3}(?:\.[0-9]{1,3}){3})\/(3[0-2]|[1-2]?[0-9])$/);
  const valid=match&&match[1].split('.').every(octet=>Number(octet)<=255);
  input.setCustomValidity(value&&!valid?t('gaussDnHbaCidrInvalid'):'');
  return valid?value:fallback;
 }
 function update(){
  const workerAddress=address(worker,workerObserved||'<worker-source-cidr>');
  cnRule.textContent=[
   `host all ${login} ${workerAddress} sha256`,
   `${connectionType} replication ${login} ${workerAddress} sha256`
  ].join('\n');
  const cnAddress=address(network,'<cn-source-cidr>');
  dnRule.textContent=`host replication ${login} ${cnAddress} trust`;
 }
 function cidrField(input,key,placeholder){
  input.type='text';input.placeholder=placeholder;
  input.maxLength=18;
  input.addEventListener('input',update);
  const label=text('label');
  label.append(text('span',t(key)),input);
  return label;
 }
 details.append(text('summary',t('gaussReplicationHbaExample')),
  text('h4',t('gaussCnHbaHeading')),
  cidrField(worker,'gaussCnHbaCidr',workerObserved||'192.0.2.17/32'),cnRule,
  text('p',t('gaussReplicationHbaExampleHelp'),'subtle'),gaussReplicationAccessGuide(),
  text('h4',t('gaussDnHbaHeading')),
  cidrField(network,'gaussDnHbaCidr','10.239.0.0/16'),dnRule,
  text('p',t('gaussDnHbaOrder'),'subtle'));
 update();
 const guide=text('a',t('gaussDnReplicationAuthGuide'));
 guide.href='https://support.huaweicloud.com/drs_faq/drs_16_1207.html';
 guide.target='_blank';
 guide.rel='noopener noreferrer';
 details.append(guide);
 return details;
}

function gaussCnRecoveryDetails(report){
 const evidence=report.gaussCnRecovery,unavailable=report.gaussCnRecoveryUnavailable;
 const hba=gaussReplicationHbaGuidance(report);
 if(!evidence&&!unavailable&&!hba)return null;
 const section=text('section','','callout diagnostics-gauss-evidence');
 if(!evidence){
  if(unavailable)section.append(text('p',t('diagnosticsGaussUnavailable')),
   text('p',explain(unavailable)));
  if(hba)section.append(hba);
  return section;
 }
 const {primaries,replication}=evidence;
 section.append(text('p',t('diagnosticsGaussCheckedAt')+' · '+new Date(evidence.observedAt).toLocaleString(),'subtle'));
 if(report.gaussCnSnapshot){
  section.append(text('h3',t('diagnosticsGaussSnapshot')));
  appendGaussSnapshot(section,report.gaussCnSnapshot);
 }
 section.append(text('h3',t('diagnosticsGaussValidation')+' · '+primaries.nodes.length+' / '+primaries.expectedNodes));
 appendGaussPosition(section,evidence);
 if(primaries.code)section.append(text('p',explain(primaries.code)
  +(primaries.sqlState?' · SQLSTATE '+primaries.sqlState:'')));
 if(primaries.nodes.length){
  const table=text('table'),head=text('thead'),columns=text('tr'),body=text('tbody');
  for(const name of [t('diagnosticsGaussNode'),t('diagnosticsGaussConfirmed'),t('diagnosticsGaussActive'),
   'restart_lsn',t('diagnosticsGaussCompare')]){
   const column=text('th',name);column.scope='col';columns.append(column);
  }
  head.append(columns);table.append(head,body);
  for(const node of primaries.nodes){
   const row=text('tr');
   const active=node.active==null?'diagnosticsGaussMissing':node.active?'diagnosticsGaussActiveYes':'diagnosticsGaussActiveNo';
   const comparison=node.ahead?'diagnosticsGaussAhead'
    :node.confirmedCsn===evidence.requiredCsn?'diagnosticsGaussEqual':'diagnosticsGaussBefore';
   for(const value of [node.node,node.confirmedCsn??t('diagnosticsGaussMissing'),t(active),
    node.restartLsn??t('diagnosticsGaussMissing'),node.confirmedCsn==null?'—':t(comparison)])row.append(text('td',value));
   if(node.ahead)row.classList.add('gauss-slot-ahead');
   body.append(row);
  }
  const overflow=text('div','','diagnostics-gauss-table');overflow.append(table);section.append(overflow);
 }
 if(report.sourceAdmission!==gaussPrimarySlotsCoverStartCode
  &&(report.failureCode===gaussSlotAheadCode||primaries.nodes.some(node=>node.ahead)))
  section.append(text('p',t('diagnosticsGaussRecoverSlot')));
 section.append(text('h3',t('diagnosticsGaussReplication')+' · '+replication.port),
  text('p',t('diagnosticsGaussProbeScope'),'subtle'));
 const state=replication.state==='VERIFIED'?'diagnosticsGaussProbeVerified'
  :replication.state==='TIMEOUT'?'diagnosticsGaussProbeTimeout':'diagnosticsGaussProbeFailed';
 section.append(text('p',[t(state),replication.sqlState?'SQLSTATE '+replication.sqlState:null,
  replication.code].filter(Boolean).join(' · '),'diagnostics-probe-result'));
 if(replication.state!=='VERIFIED')section.append(text('p',t(replication.code===gaussReplicationHbaCode?gaussReplicationHbaCode
  :replication.code==='SOURCE_AUTHENTICATION_FAILED'?'diagnosticsGaussProbeAuth':'diagnosticsGaussProbeRepair')));
 if(hba)section.append(hba);
 if(evidence.replicationRole){
  const role=evidence.replicationRole, details=text('details','','diagnostics-gauss-replication-role');
  details.append(text('summary',[t('diagnosticsGaussRoleTitle'),role.login].filter(Boolean).join(' · ')));
  if(typeof role.replicationAttribute==='boolean'){
   const facts=[[t('diagnosticsGaussRoleLogin'),role.canLogin],
    [t('diagnosticsGaussRoleDirect'),role.replicationAttribute],
    [t('diagnosticsGaussRoleInherited'),role.inheritsReplicationRole]];
   details.append(text('p',facts.map(([label,value])=>label+' · '+t(value?'diagnosticsGaussRoleYes':'diagnosticsGaussRoleNo')).join(' / ')));
  }else{
   details.append(text('p',[t('diagnosticsGaussRoleUnknown'),role.sqlState?'SQLSTATE '+role.sqlState:null].filter(Boolean).join(' · ')));
  }
  const guide=text('a',t('diagnosticsGaussRoleGuide'));
  guide.href='https://support.huaweicloud.com/distributed-devg-v8-gaussdb/gaussdb-12-0516.html';
  guide.target='_blank';
  guide.rel='noopener noreferrer';
  details.append(text('p',t('diagnosticsGaussRoleCheckHelp')),text('pre',role.checkSql),
   text('p',t('diagnosticsGaussRoleGrantHelp')),text('pre',role.grantSql),
   text('p',t('diagnosticsGaussRoleProtocolHelp'),'subtle'),guide);
  details.open=replication.code===gaussReplicationHbaCode||replication.code==='SOURCE_AUTHENTICATION_FAILED';
  section.append(details);
 }
 return section;
}


return {appendGaussPosition,appendGaussSnapshot,gaussCnRecoveryDetails,gaussReplicationAccessGuide};
}
function targetPreflight(result,{text,t}){
function gaussNativeLabel(value){
 const key='gaussNative_'+value,label=t(key);
 return label===key?t('gaussNativeUnconfirmed'):label;
}
function renderGaussDistributionReview(result){
 const entries=result?.gaussDistributionReview??result?.projectionPreview?.gaussDistributionReview;
 if(!Array.isArray(entries)||!entries.length)return null;
 const limit=8,review=text('details','','projection-preview gauss-distribution-review');
 review.open=true;
 review.append(text('summary',t('gaussNativeTitle')));
 for(const entry of entries.slice(0,limit)){
  if(!entry||typeof entry.targetId!=='string')continue;
  const target=text('section','','gauss-distribution-target');
  target.append(text('h4',entry.targetId+' · '+gaussNativeLabel(entry.state)),
   text('p',t('gaussNativeWrite')+' · '+gaussNativeLabel(entry.writeGate),'subtle'),
   text('p',t('gaussNativeRecovery')+' · '+gaussNativeLabel(entry.recovery),'subtle'));
  if(entry.state==='CATALOG_OBSERVED'&&entry.review){
   if(entry.review?.managementSchema)target.append(text('p',t('gaussNativeManagementSchema')+' · '+entry.review.managementSchema,'subtle'));
   for(const [field,label] of [['managementDdl','gaussNativeManagementDdl'],['receiptDml','gaussNativeReceiptDml']]){
    if(entry.review?.[field])target.append(text('p',t(label)+' · '+gaussNativeLabel(entry.review[field]),'subtle'));
   }
   const tables=Array.isArray(entry.review?.tables)?entry.review.tables:[];
   if(!tables.length)target.append(text('p',t('gaussNativeEmpty'),'subtle'));
   for(const table of tables.slice(0,limit)){
    if(!table||typeof table.table!=='string')continue;
    const detail=text('details','','gauss-distribution-table');
    const columns=Array.isArray(table.distributionColumns)?table.distributionColumns:[];
    const existing=Array.isArray(table.existing)?table.existing:[];
    detail.append(text('summary',[table.schema,table.table].filter(Boolean).join('.')+' · '+gaussNativeLabel(table.catalogState)));
    for(const [label,value] of [
     ['gaussNativeDistribution',columns.length?columns.slice(0,limit).join(', '):t('gaussNativeUnconfirmed')],
     ['gaussNativeCoverage',gaussNativeLabel(table.identityCoverage)],
     ['gaussNativeUpdate',gaussNativeLabel(table.updateAssessment)],
     ['gaussNativeIndexes',existing.length.toLocaleString()]
    ])detail.append(text('p',t(label)+' · '+value,'subtle'));
    for(const [field,label] of [['schemaDdl','gaussNativeSchemaDdl'],['tableDml','gaussNativeTableDml']]){
     if(table[field])detail.append(text('p',t(label)+' · '+gaussNativeLabel(table[field]),'subtle'));
    }
    if(existing.length){
     const list=text('ul');
     for(const index of existing.slice(0,limit)){
      if(!index||typeof index.name!=='string')continue;
      const flags=[[index.unique,'gaussNativeIndexUnique','gaussNativeIndexNonUnique'],
       [index.valid,'gaussNativeIndexValid','gaussNativeIndexInvalid'],
       [index.ready,'gaussNativeIndexReady','gaussNativeIndexNotReady']];
      list.append(text('li',[index.name,gaussNativeLabel(index.kind),...flags
       .filter(([value])=>typeof value==='boolean').map(([value,yes,no])=>t(value?yes:no))].join(' · ')));
     }
     detail.append(list);
    }
    if(columns.length>limit||existing.length>limit||table.indexesTruncated)detail.append(text('p',t('indexPreviewLimited'),'subtle'));
    target.append(detail);
   }
   if(tables.length>limit||entry.review.truncated)
    target.append(text('p',t('indexPreviewLimited'),'subtle'));
  }
  review.append(target);
 }
 if(entries.length>limit)review.append(text('p',t('indexPreviewLimited'),'subtle'));
 return review.children.length>1?review:null;
}
return renderGaussDistributionReview(result);
}
const gaussSlotAheadCode='GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL';
const gaussReplicationHbaCode='GAUSSDB_CDC_CN_REPLICATION_HBA_MISSING';
const gaussReplicationUnavailableCode='GAUSSDB_CDC_CN_REPLICATION_CONNECTION_UNAVAILABLE';
const gaussDnReplicationAuthCode='GAUSSDB_CDC_CN_DN_REPLICATION_AUTH_REQUIRED';
const gaussPrimarySlotsCoverStartCode='GAUSSDB_CDC_CN_PRIMARY_SLOTS_COVER_START';
const gaussSnapshotFailureCodes=new Set(['GAUSSDB_CDC_SNAPSHOT_BEFORE_SLOT',
 'GAUSSDB_CDC_SNAPSHOT_CSN_UNPROVEN','GAUSSDB_CDC_SNAPSHOT_CSN_UNAVAILABLE']);
function gaussCnRebuildDraft(base,id,slot,csn,suffix,t){
 const bindings=base.connectionBindings;
 if(base.source?.gaussdbCdc?.profile!=='DISTRIBUTED_CN_CSN_EXPERIMENTAL'||!bindings?.source?.id
    ||!base.targets?.length||base.targets.some(target=>target.product!=='POSTGRESQL'||target.tableRoutes?.length
      ||!bindings.targets?.[target.id]?.id||Object.keys(base.sourceTables||{}).some(schema=>
       typeof target.mappings?.[schema]!=='string'||target.mappings[schema]===target.metadataSchema))
    ||base.journal?.mode!=='LOCAL'
    ||!Object.keys(base.sourceTables||{}).length)throw new Error(t('gaussCnRebuildProfile'));
 const targets=base.targets.map(target=>{
  const {url,username,password,...definition}=target;
  const mappings=Object.fromEntries(Object.entries(target.mappings).map(([schema,namespace],index)=>{
   const ending=suffix+'_'+index;
   return [schema,namespace.slice(0,63-ending.length)+ending];
  }));
  return {...definition,mappings,syncMode:'SNAPSHOT_AND_INCREMENTAL',
   businessStructurePolicy:'CREATE_IF_MISSING'};
 });
 const {clusterId,type,database,topology,expectedVersion,gaussdbCdc}=base.source;
 const config={formatVersion:1,pipelineId:id,nodeId:base.nodeId,databases:base.databases,sourceTables:base.sourceTables,
  source:{clusterId,type,database,topology,expectedVersion,postgresql:{},gaussdbCdc:{...gaussdbCdc,slot,startCsn:csn}},
  targets,gaussDdlPolicy:base.gaussDdlPolicy,journal:{mode:'LOCAL',namespace:base.journal.namespace,maxBytes:base.journal.maxBytes}};
 return {config,bindings};
}

async function openCoordinatorRebuild(task,report,{text,t,api,layoutDialog,showManagedDialog,requestId,
 renderMappingPreview,closeCaptureRecovery,setDialog,isCurrent,taskCreated}){
 closeCaptureRecovery();
 const title=t('gaussCnRebuild'),dialog=text('dialog','','failure-review-dialog'),content=text('section');
 const close=text('button',t('closeFailureEvidence'),'quiet'),actions=text('div','','detail-actions');
 setDialog(dialog);dialog.setAttribute('aria-label',title);
 close.onclick=()=>closeCaptureRecovery();
 dialog.addEventListener('cancel',event=>{event.preventDefault();closeCaptureRecovery();});
 layoutDialog(dialog,text('h2',title),close,[content],actions);
 content.append(text('p',t('pending')));document.body.append(dialog);showManagedDialog(dialog);
 try{
  const {config:base}=await api('/tasks/'+encodeURIComponent(task.id)+'/configuration');
  if(!isCurrent(dialog))return;
  const suffix='_rb_'+requestId().slice(-8).toLowerCase();
  const id=document.createElement('input'),slot=document.createElement('input'),csn=document.createElement('input');
  id.value=task.id.slice(0,128-suffix.length)+suffix;slot.value='rm'+suffix;
  csn.inputMode='numeric';
  const layout=text('div','','form-grid'),targetDetails=text('div'),error=text('p','','error'),preview=text('div');
  for(const [name,field] of [['gaussCnRebuildTaskName',id],['pgStartSlot',slot],['gaussStartCsn',csn]]){
   const label=text('label',t(name));label.append(field);layout.append(label);
  }
  const verify=text('button',t('gaussCnRebuildVerify'),'quiet'),create=text('button',t('gaussCnRebuildCreate'),'primary');
  verify.type=create.type='button';create.disabled=true;
  actions.append(verify,create);
  let reviewed=null,revision=0,busy=false,createRequest=null;
  const wireVerified=report.gaussCnRecovery?.replication?.state==='VERIFIED';
  const draft=()=>{
   const value=gaussCnRebuildDraft(base,id.value.trim(),slot.value.trim(),csn.value.trim(),suffix,t);
   if(task.ratisRemote&&task.ownerNodeId)value.ownerNodeId=task.ownerNodeId;
   return value;
  };
  const refreshDraft=()=>{
   reviewed=null;createRequest=null;create.disabled=true;revision++;error.textContent='';preview.replaceChildren();
   const current=draft();
   targetDetails.replaceChildren();
   const createSlot=text('pre');
   if(/^[a-z_][a-z0-9_]{0,62}$/.test(slot.value.trim())&&slot.value.trim()!==base.source.gaussdbCdc.slot){
    createSlot.textContent="SELECT * FROM pg_catalog.pg_create_logical_replication_slot('"+slot.value.trim()
     +"', 'mppdb_decoding', 1);\n\n"
     +"EXECUTE DIRECT ON DATANODES 'SELECT slot_name, confirmed_csn::text, active, restart_lsn "
     +"FROM pg_catalog.pg_get_replication_slots() WHERE slot_name = ''"+slot.value.trim()+"'' "
     +"AND plugin = ''mppdb_decoding'' AND slot_type = ''logical'' AND NOT dummy_standby "
     +"AND datoid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database())';";
   }
   if(createSlot.textContent){
    const helper=text('details');helper.append(text('summary',t('gaussCnRebuildSlotSql')),createSlot);
    targetDetails.append(helper);
   }
   targetDetails.append(text('strong',t('gaussCnRebuildNewTarget')),text('p',current.config.targets.map(target=>
    target.id+' · '+Object.values(target.mappings).join(', ')).join(' / ')));
   verify.disabled=!wireVerified||busy;
  };
  const validate=()=>{
   const value=csn.value.trim(),newSlot=slot.value.trim();
   if(!/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/.test(id.value.trim())||id.value.trim()===task.id
       ||!/^[a-z_][a-z0-9_]{0,62}$/.test(newSlot)||newSlot===base.source.gaussdbCdc.slot
       ||!/^[1-9][0-9]{0,19}$/.test(value)||BigInt(value)>18446744073709551615n)
    throw new Error(t('gaussCnRebuildInvalid'));
   if(!wireVerified)throw new Error(t('gaussCnRecoveryNeedsWire'));
   return draft();
  };
  verify.onclick=async()=>{
   let stamp=revision;
   try{
    const body=validate();busy=true;verify.disabled=true;create.disabled=true;error.textContent='';
    const result=await api('/tasks/preview-mapping',{method:'POST',headers:{'Content-Type':'application/json',
     'X-Request-ID':requestId()},body:JSON.stringify(body)});
    if(!isCurrent(dialog)||stamp!==revision)return;
    renderMappingPreview(preview,result);
    if(!result.projectionPreview)return;
    const blocked=[...(result.projectionPreview.wizardChecks||[]),
     ...(result.projectionPreview.permissionReview?.checks||[])].filter(check=>check.state==='BLOCKED');
    if(blocked.some(check=>check.code!=='GAUSSDB_CDC_KEYLESS_FULL_IDENTITY_REQUIRED'))return;
    if(blocked.length)preview.append(text('p',t('gaussCnRebuildKeyless'),'callout warning'));
    reviewed=JSON.stringify(body);createRequest=requestId();create.disabled=false;
   }catch(failure){if(isCurrent(dialog)&&stamp===revision)error.textContent=failure.message;}
   finally{busy=false;if(isCurrent(dialog))verify.disabled=!wireVerified;}
  };
  create.onclick=async()=>{
   try{
    const body=validate();
    if(reviewed!==JSON.stringify(body))return;
    create.disabled=verify.disabled=true;
    const result=await api('/v1/tasks',{method:'POST',headers:{'Content-Type':'application/json',
     'X-Request-ID':createRequest},body:reviewed});
    if(!isCurrent(dialog))return;
    await taskCreated(result);
   }catch(failure){if(isCurrent(dialog)){error.textContent=failure.message;create.disabled=false;verify.disabled=false;}}
  };
  for(const field of [id,slot,csn])field.addEventListener('input',refreshDraft);
  content.replaceChildren(text('p',t('gaussCnRebuildHelp')),layout,targetDetails,error,preview);
  if(!wireVerified)content.prepend(text('p',t('gaussCnRecoveryNeedsWire'),'callout warning'));
  refreshDraft();
 }catch(error){if(isCurrent(dialog))content.replaceChildren(text('p',error.message,'callout warning'));}
}

function appendGaussBlockedTable(section,{table,code,rowIdentity},{text,t,explain}){
 section.append(text('strong',table),text('p',explain(code)));
 if(rowIdentity){
  const identity={d:'DEFAULT',f:'FULL',i:'USING INDEX',n:'NOTHING'}[rowIdentity.replicaIdentity]||rowIdentity.replicaIdentity;
  section.append(text('p',[rowIdentity.storage,t(rowIdentity.primaryKey?'gaussSourceHasPrimaryKey':'gaussSourceNoPrimaryKey'),
   'REPLICA IDENTITY '+identity].join(' · '),'subtle'));
 }
}
function gaussKeylessTableList(tables,{text,t},expanded=true){
 const list=text('ul');
 for(const table of tables)list.append(text('li',table));
 const details=text('details');
 details.open=expanded;
 details.append(text('summary',t('gaussKeylessTables')+' · '+tables.length),list);
 return details;
}
function csnRange(plan){return plan.slot+' · CSN '+plan.requiredCsn+' → '+plan.resumeCsn;}
const gaussCnDnPermissionCode='GAUSSDB_CDC_CN_DN_CHECK_DENIED';
const gaussLsnSlotFaults=new Set(['GAUSSDB_CDC_SLOT_PROFILE_MISMATCH','GAUSSDB_CDC_SLOT_REQUIRES_LSN']);
function appendGaussLsnSlotCheck(root,configured,{text,t}){
 const slot=configured?.slot;
 if(configured){
  root.append(text('p',t('gaussConfiguredLsnSlot')+' · '+[configured.database,slot,configured.startLsn].join(' · '),'subtle'));
 }
 const scope=/^[a-z_][a-z0-9_]{0,62}$/.test(slot||'')?"WHERE slot_name = '"+slot+"';"
  :"WHERE datoid = (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database())\nORDER BY slot_name;";
 const details=text('details'),pre=text('pre');
 details.append(text('summary',t('gaussLsnSlotCheckSql')));
 pre.append(text('code',"SELECT slot_name, plugin, slot_type, active, confirmed_csn::text,\n"+
  "       confirmed_flush::text, restart_lsn, datoid::text,\n"+
  "       datoid = (SELECT oid FROM pg_catalog.pg_database\n"+
  "                 WHERE datname = pg_catalog.current_database()) AS in_current_database\n"+
  "FROM pg_catalog.pg_get_replication_slots()\n"+scope));
 details.append(text('p',t('gaussLsnSlotCheckSameLogin'),'subtle'),pre);
 root.append(details);
}
function hasGaussCnDnPermissionFault(task){
 return [task.workerErrorCode,task.status?.error_code,task.status?.worker_error_code].includes(gaussCnDnPermissionCode);
}
let dataNodeRiskDialog;
function openDataNodeRisk(task,{text,t,requestId,layoutDialog,api,notify,refresh,showManagedDialog}){
 dataNodeRiskDialog?.close();
 const scope=task.gaussDnRiskScope,dialog=text('dialog','','gauss-dn-risk-dialog');
 const title=text('h2',t('gaussDnRiskTitle')),close=text('button',t('close'),'quiet');
 const consent=text('input'),label=text('label'),error=text('p','','error'),actions=text('div');
 const proceed=text('button',t('gaussDnRiskAction'),'primary'),operationId=requestId();
 consent.type='checkbox';proceed.disabled=true;proceed.type='button';
 consent.onchange=()=>{proceed.disabled=!consent.checked;};
 label.append(consent,document.createTextNode(t('gaussDnRiskAck')));
 error.setAttribute('role','alert');
 actions.append(proceed);
 title.id='gauss-dn-risk-heading';
 dialog.setAttribute('aria-labelledby',title.id);
 close.onclick=()=>dialog.close();
 dialog.addEventListener('close',()=>{dialog.remove();if(dataNodeRiskDialog===dialog)dataNodeRiskDialog=null;},{once:true});
 layoutDialog(dialog,title,close,[text('p',task.id+' · '+scope.database,'subtle'),
  text('p',scope.slot+' · CSN '+scope.resumeCsn,'subtle'),text('p',t('gaussDnRiskHelp'),'callout warning'),label,error],actions);
 proceed.onclick=async()=>{
  if(!consent.checked||proceed.disabled)return;
  proceed.disabled=true;consent.disabled=true;error.textContent='';
  try{
   await api('/tasks/'+encodeURIComponent(task.id)+'/actions',{method:'POST',
    headers:{'Content-Type':'application/json','X-Request-ID':operationId},
    body:JSON.stringify({action:'ACCEPT_GAUSS_DN_RISK',expectedRevision:task.revision,errorCount:task.status.error_count,
     confirmedTaskId:task.id,acceptUnverifiedDnSlots:true,
     ...(task.ratisRemote&&task.ownerNodeId?{expectedOwnerNodeId:task.ownerNodeId}:{})})});
   dialog.close();notify(t('accepted'));await refresh();
  }catch(failure){if(dialog.open){error.textContent=failure.message;consent.disabled=false;proceed.disabled=false;}}
 };
 document.body.append(dialog);dataNodeRiskDialog=dialog;showManagedDialog(dialog);
}
function distributedCapture(task){
 const profile=task.status?.captureProfile??task.status?.sourcePosition?.payload?.profile;
 return ['RUNNING','ERROR'].includes(task.workerState)&&profile==='DISTRIBUTED_CN_CSN_EXPERIMENTAL';
}
function decodeSample(task,api){
 return api('/tasks/'+encodeURIComponent(task.id)+'/diagnostics?decodeProgress=true');
}
function detailProgress(task,{text,t,api}){
 if(!distributedCapture(task))return null;
 const panel=text('section','','task-source-progress'),head=text('header'),total=text('strong',t('pending'));
 const stamp=text('small'),refresh=text('button',t('gaussWalRefresh'),'quiet'),nodes=text('div','','source-nodes');
 refresh.type='button';
 head.append(text('span',t('gaussUnreadWal')),total,stamp,refresh);
 panel.append(head,nodes,text('small',t('gaussWalScope')));
 const size=bytes=>{
  const units=['B','KiB','MiB','GiB','TiB','PiB','EiB'];
  let n=Number(bytes),i=0;
  while(n>=1024&&i<units.length-1){n/=1024;i++;}
  return n.toLocaleString(undefined,{maximumFractionDigits:2})+' '+units[i];
 };
 let next=0;
 async function load(){
  if(refresh.disabled)return;
  refresh.disabled=true;
  panel.setAttribute('aria-busy','true');
  try{
   const sample=await decodeSample(task,api);
   if(!panel.isConnected)return;
   if(sample.connectionUnavailable)throw new Error(t('gaussWalConnectionUnavailable'));
   if(!Number.isFinite(Date.parse(sample.observedAt)))throw new Error(t('diagnosticsGaussUnavailable'));
   const names=Object.keys(sample.nodes||{}),rows=[];
   let sum=0n,count=0;
   for(const name of names){
    const value=sample.decoders?.[name]?.remainingBytes;
    const bytes=/^\d+$/.test(value)?BigInt(value):null;
    if(bytes!==null){sum+=bytes;count++;}
    const item=text('span');
    item.append(text('span',name,'subtle'),text('b',bytes===null?'—':size(bytes)));
    rows.push(item);
   }
   total.textContent=!count?'—':count===names.length?size(sum):t('gaussWalPartial')+' '+size(sum)+' ('+count+'/'+names.length+' DN)';
   stamp.textContent=new Date(sample.observedAt).toLocaleString()+(!count?' · '+t('gaussStatsUnavailable'):'');
   nodes.replaceChildren(...rows);
  }catch(error){
   total.textContent='—';stamp.textContent=error.message;nodes.replaceChildren();
  }finally{
   next=Date.now()+30000;
   refresh.disabled=false;
   panel.removeAttribute('aria-busy');
  }
 }
 refresh.onclick=load;
 panel.refreshIfDue=()=>{if(Date.now()>=next)load();};
 return panel;
}
function diagnosticPanel(task,{text,t,api,renderCaptureProtocolReview,isCurrent,progressOnly}){
 const showCnReview=task.statusAvailable&&
  (task.status?.error_code===gaussDnReplicationAuthCode||gaussSnapshotFailureCodes.has(task.status?.error_code)
   ||task.status?.error_stage==='SOURCE_CONNECT'
   &&[gaussSlotAheadCode,gaussReplicationHbaCode,gaussReplicationUnavailableCode].includes(task.status?.error_code));
 if(progressOnly||!showCnReview){
  if(!distributedCapture(task))return null;
  const element=text('section','','diagnostics-gauss-review'),result=text('div');
  const refresh=text('button',t('diagnosticsRefresh'),'quiet');
  refresh.type='button';result.setAttribute('aria-live','polite');
  element.append(text('h3',t('gaussDecodeTitle')),text('p',t('gaussDecodeHelp'),'subtle'),result,refresh);
  function table(headers,rows){
   const grid=text('table'),box=text('div','','diagnostics-gauss-table');
   for(const [index,values] of [headers,...rows].entries()){
    const row=text('tr');
    for(const value of values)row.append(text(index?'td':'th',String(value??'—')));
    grid.append(row);
   }
   box.append(grid);result.append(box);
  }
  async function load(){
   refresh.disabled=true;
   const previous=panel.decodeProgress;
   delete panel.decodeProgress;
   result.replaceChildren(text('p',t('pending')));
   try{
    const sample=await decodeSample(task,api);
    if(!isCurrent())return;
    if(sample.connectionUnavailable)throw new Error(t('SOURCE_CONNECTION_UNAVAILABLE'));
    if(!sample.observedAt)throw new Error(t('diagnosticsGaussUnavailable'));
    panel.decodeProgress=sample;
    result.replaceChildren(text('p',t('diagnosticsObservedAt')+' · '+new Date(sample.observedAt).toLocaleString(),'subtle'));
    const elapsed=Date.parse(sample.observedAt)-Date.parse(previous?.observedAt);
    const comparable=elapsed>0 && previous.slices.length>0 && previous.slices.length===sample.slices.length;
    const connectionsChanged=comparable && sample.slices.some(s=>
     previous.slices.find(old=>old.slice===s.slice)?.connections!==s.connections);
    const advanced=key=>comparable && /^\d+$/.test(sample[key]) && /^\d+$/.test(previous[key]) && BigInt(sample[key])>BigInt(previous[key]);
    const decoders=Object.entries(sample.decoders||{}),rates=new Map(),ahead=[],behind=[];
    const flow=[],blocked=[];
    const counters=['inputFull','outputFull','transactions','sentTransactions','networkWait','spillBytes'];
    const queueCount=(name,n,key)=>{
     const before=previous?.decoders?.[name]?.[key],value=n[key];
     if(!rates.has(name)||!/^\d+$/.test(before)||!/^\d+$/.test(value)||BigInt(value)<BigInt(before))return value;
     return value+' (+'+(BigInt(value)-BigInt(before))+')';
    };
    const position=lsn=>/^[0-9a-f]{1,8}\/[0-9a-f]{1,8}$/i.test(lsn)
     ?BigInt('0x'+lsn.split('/').map(n=>n.padStart(8,'0')).join('')):null;
    const mib=value=>(Number(value)/1048576).toLocaleString(undefined,{maximumFractionDigits:2});
    for(const [name,n] of decoders){
     const old=previous?.decoders?.[name],from=position(old?.readerLsn),to=position(n.readerLsn);
     if(!(elapsed>0)||from==null||to==null)continue;
     if(to>from)ahead.push(name);
     if(to<from)behind.push(name);
     if(!comparable||connectionsChanged||to<from||counters.some(k=>
      /^\d+$/.test(old[k])&&/^\d+$/.test(n[k])&&BigInt(n[k])<BigInt(old[k])))continue;
     const delta=/^\d+$/.test(n.remainingBytes)&&/^\d+$/.test(old.remainingBytes)
      ?BigInt(n.remainingBytes)-BigInt(old.remainingBytes):null;
     const read=to-from;
     if(delta!==null && read+delta<0n)continue;
     const diff=k=>/^\d+$/.test(old[k])&&/^\d+$/.test(n[k])?BigInt(n[k])-BigInt(old[k]):null;
     const decoded=diff('transactions'),sent=diff('sentTransactions'),wait=diff('networkWait'),spill=diff('spillBytes');
     if(decoded>0n && sent===0n && diff('outputFull')>0n)blocked.push(name);
     const rate=bytes=>bytes===null?'—':mib(Number(bytes)*60000/elapsed);
     const eta=elapsed>=30000 && delta!==null && delta<0n
      ?String(Math.ceil(Number(n.remainingBytes)*elapsed/Number(-delta)/60000)):'—';
     flow.push([name,rate(delta===null?null:read+delta),rate(delta===null?null:-delta),eta,
      decoded?.toString()??'—',sent?.toString()??'—',wait===null?'—':t(wait>0n?'gaussWaitYes':'gaussWaitNo'),spill===null?'—':mib(spill)]);
     rates.set(name,[mib(Number(to-from)*60000/elapsed),delta===null?'—':(delta>0n?'+':'')+mib(delta)]);
    }
    if(sample.slices.length){
     if(connectionsChanged)result.append(text('p',t('gaussReconnect'),'callout warning'));
     if(sample.slices.some(s=>s.queued>0)){
      const waiting=sample.slices.filter(s=>s.queued===0).map(s=>s.slice);
      const hint=waiting.length?' '+t('gaussEmptySlices')+' '+waiting.join(', '):'';
      const moving=advanced('sent')||advanced('confirmed');
      const reading=ahead.length>0||sample.slices.some(s=>{
       const old=previous?.slices.find(item=>item.slice===s.slice);
       return old && /^\d+$/.test(s.received) && /^\d+$/.test(old.received) && BigInt(s.received)>BigInt(old.received);
      });
      const mode=!comparable||connectionsChanged?'gaussQueuedHelp':moving?'gaussMerging':reading?'gaussReading':
       elapsed>=60000?'gaussStill':'gaussQueuedHelp';
      result.append(text('p',t(mode)+hint,mode==='gaussStill'?'callout warning':'callout'));
     }else if(String(sample.sent)==='0' && decoders.some(([,n])=>Number(n.remainingBytes)>0)){
      result.append(text('p',t('gaussScanningWal'),'callout'));
     }
     const sent=String(sample.sent)==='0'?t('gaussNoSend'):t('gaussSentCsn')+' '+sample.sent;
     const receivers=sample.receivers?' · '+t('gaussReceivers')+' '+sample.receivers+' / '+sample.slices.length:'';
     result.append(text('p',sent+' · '+t('gaussConfirmedCsn')+' '+sample.confirmed+receivers));
     if(comparable){
      if(advanced('confirmed'))result.append(text('p',t('gaussConfirmationAdvanced'),'subtle'));
      else if(advanced('sent')){
       const waitingAck=!connectionsChanged && elapsed>=60000 && sample.confirmed===previous.confirmed;
       result.append(text('p',t(waitingAck?'gaussAckWait':'gaussSentAdvanced'),waitingAck?'callout warning':'subtle'));
      }
     }
     table(['gaussSlice','gaussQueued','gaussConnectCount','gaussReceivedCsn'].map(key=>t(key)),sample.slices.map(s=>[s.slice,s.queued,s.connections,s.received]));
    }
    const nodes=Object.entries(sample.nodes);
    if(!sample.slices.length){
     const active=nodes.filter(([,n])=>n.active);
     const moving=active.filter(([name,n])=>{
      const old=previous?.nodes?.[name];
      return elapsed>0 && old?.active && /^\d+$/.test(old.confirmedCsn) && /^\d+$/.test(n.confirmedCsn)
       && BigInt(n.confirmedCsn)>BigInt(old.confirmedCsn);
     });
     result.append(text('p',t(active.length?'gaussDnBusy':'gaussNoSlices'),active.length?'callout':'subtle'));
     if(moving.length)result.append(text('p',t('gaussDnConfirming')+' '+moving.map(([name])=>name).join(', '),'subtle'));
    }
    if(previous && Date.parse(sample.observedAt)>Date.parse(previous.observedAt)
     && sample.confirmed && sample.confirmed===previous.confirmed && sample.sent===previous.sent){
     const advanced=nodes.filter(([name,n])=>n.active && previous.nodes[name]?.active
      && Date.parse(n.walTime)>Date.parse(previous.nodes[name].walTime));
     if(advanced.length)result.append(text('p',t('gaussWalAdvancing')+' '+advanced.map(([name])=>name).join(', '),'callout'));
    }
    if(nodes.length)table([t('diagnosticsGaussNode'),t('diagnosticsGaussActive'),'confirmed_csn','restart_lsn',t('gaussWalTime')],
     nodes.map(([name,n])=>[name,t(n.active?'diagnosticsGaussActiveYes':'diagnosticsGaussActiveNo'),
      n.confirmedCsn||'—',n.restartLsn||'—',n.walTime?new Date(n.walTime).toLocaleString():'—']));
    else result.append(text('p',t('diagnosticsGaussUnavailable'),'subtle'));
    if(decoders.length){
     if(ahead.length)result.append(text('p',t('gaussReaderAhead')+' '+ahead.join(', '),'subtle'));
     if(behind.length)result.append(text('p',t('gaussReaderBehind')+' '+behind.join(', '),'callout warning'));
     result.append(text('p',t('gaussDecoderHelp')+' '+t('gaussRateHelp'),'subtle'));
     table([t('diagnosticsGaussNode'),'reader_lsn',t('gaussDistance'),t('gaussSpeed'),t('gaussDelta'),t('gaussInputFull'),t('gaussOutputFull')],
      decoders.map(([name,n])=>[name,n.readerLsn,n.remainingBytes==null?'—':mib(n.remainingBytes),
       ...(rates.get(name)||['—','—']),queueCount(name,n,'inputFull'),queueCount(name,n,'outputFull')]));
     if(flow.length){
      if(blocked.length)result.append(text('p',t('gaussOutputPressure')+' '+blocked.join(', '),'callout warning'));
      result.append(text('p',t('gaussFlowHelp'),'subtle'));
      table(['diagnosticsGaussNode','gaussProduced','gaussNet','gaussEta','gaussDecoded','gaussDispatched','gaussNetWait','gaussSpill'].map(k=>t(k)),flow);
     }
    }else if(sample.decoderStatusUnavailable)result.append(text('p',t('gaussStatsUnavailable'),'subtle'));
   }catch(error){
    if(isCurrent())result.replaceChildren(text('p',error.message,'callout warning'));
   }finally{refresh.disabled=false;}
  }
  refresh.onclick=load;
  const panel={element,load};
  return panel;
 }
 const gaussReview=text('section','','diagnostics-gauss-review'),gaussResult=text('div');
 const gaussCheck=text('button',t('diagnosticsGaussCheck'),'quiet');
 gaussCheck.type='button';
 gaussReview.append(text('h3',t('diagnosticsGaussReview')),gaussResult,gaussCheck);
 gaussResult.setAttribute('aria-live','polite');
 async function checkCnRecovery(){
  gaussCheck.disabled=true;
  gaussResult.replaceChildren(text('p',t('diagnosticsGaussChecking')));
  try{
   const report=await api('/tasks/'+encodeURIComponent(task.id)+'/capture-recovery');
   if(!isCurrent())return;
   const details=renderCaptureProtocolReview(report);
   gaussResult.replaceChildren(details??text('p',t('diagnosticsGaussUnavailable')));
   if(report.failureCode===gaussSlotAheadCode
    &&(report.gaussCnRecovery||report.gaussCnRecoveryUnavailable))
    gaussResult.prepend(text('p',t('diagnosticsGaussOriginalOrder')));
  }catch(error){
   if(isCurrent())gaussResult.replaceChildren(text('p',error.message,'callout warning'));
  }finally{gaussCheck.disabled=false;}
 }
 gaussCheck.onclick=checkCnRecovery;
 return {element:gaussReview,load:checkCnRecovery};
}
function pipelineFault(task,stage,code){
 if(code==='GAUSSDB_CDC_CSN_ORDER_INVALID'||code==='GAUSSDB_CDC_COMMIT_CSN_MISMATCH')
  return {title:'diagnosticsDecodeLog',help:code,rawCode:true};
 if(hasGaussCnDnPermissionFault(task))return {stage:'SOURCE_CONNECT',code:gaussCnDnPermissionCode,
  title:'gaussCnDnPermissionTitle',help:'gaussCnDnPermissionHelp',rawCode:true,permission:true};
 if(gaussLsnSlotFaults.has(code))return {title:'gaussLsnSlotFaultTitle',help:code,lsnSlot:true};
 if(code===gaussSlotAheadCode)return {title:'diagnosticsGaussSlotBlocked',help:code};
 if(gaussSnapshotFailureCodes.has(code))return {title:'diagnosticsGaussSnapshot',help:code};
 if(code===gaussDnReplicationAuthCode)return {title:'gaussDnReplicationAuthTitle',help:'gaussDnReplicationAuthHelp'};
 if(stage==='DDL'&&code==='GAUSSDB_DDL_STREAM_PROFILE_UNSUPPORTED'
  ||stage==='SOURCE_CONNECT'&&['GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED','GAUSSDB_CENTRALIZED_SNAPSHOT_PROFILE_UNSUPPORTED',
   'GAUSSDB_CDC_CN_DN_CHECK_UNSUPPORTED',gaussReplicationUnavailableCode,gaussReplicationHbaCode].includes(code))
  return {help:code};
 return null;
}
views.GAUSSDB={
 operationDiagnostics:{action:'ACCEPT_GAUSS_DN_RISK',acceptedCode:'GAUSSDB_CDC_CN_DN_RISK_ACCEPTED'},
 failedDiagnostic:event=>event==='GAUSS_DDL_AUTO_BLOCKED',
 readyDiagnostic:event=>['GAUSS_DDL_OUTSIDE_SCOPE','GAUSS_DDL_REPLAYED'].includes(event),
 startupRefusal:'GAUSSDB_SOURCE_TOPOLOGY_UNQUALIFIED',
 taskNotice(root,task,{text,t}){
  if(task.gaussDnRiskAcceptedAt)root.append(text('p',t('gaussDnRiskActive'),'callout warning'));
 },
 exclusionNotice(root,task,ui){
  const tables=task.status?.gaussKeylessIdentityRiskTables;
  if(tables?.length)root.append(ui.text('p',ui.t('gaussKeylessActive')),gaussKeylessTableList(tables,ui,false));
 },
 prioritizeFault:hasGaussCnDnPermissionFault,
 close(){dataNodeRiskDialog?.close();},
 fault:pipelineFault,
 faultDetails(card,task,fault,stage,code,ui){
  const {text,t}=ui;
  if(task.gaussDdlPolicy&&stage==='DDL')card.append(text('p',t('gaussDdlPolicy')+' · '+
   t(task.gaussDdlPolicy==='REVIEW'?'gaussDdlPolicyReview':'gaussDdlPolicyAuto'),'subtle'));
  if(fault?.lsnSlot)appendGaussLsnSlotCheck(card,null,ui);
  if(fault?.permission){
   const sql=text('pre');
   sql.append(text('code',"SHOW enable_nonsysadmin_execute_direct;\nEXECUTE DIRECT ON DATANODES 'SELECT pg_catalog.current_setting(''pgxc_node_name'') AS dn';"));
   card.append(sql);
  }
 },
 faultActions(card,task,fault,ui){
  if(!fault?.permission||!task.gaussDnRiskScope||!Number.isSafeInteger(task.status?.error_count)
   ||task.operations?.some(op=>op.status==='PENDING'))return;
  const proceed=ui.text('button',ui.t('gaussDnRiskAction'),'quiet');
  proceed.type='button';proceed.dataset.gaussDnRisk='';proceed.onclick=()=>openDataNodeRisk(task,ui);card.append(proceed);
 },
 faultRepair(card,task,fault,{text,t,can,editSource}){
  if(!fault?.permission||!task.revision||!editSource)return;
  if(can('ACCOUNT_ADMIN')){
   const edit=text('button',t('gaussRepairSource'),'quiet');
   edit.onclick=()=>editSource('source-repair');card.append(edit);
  }else card.append(text('p',t('gaussRepairAdmin'),'subtle'));
 },
 detailProgress,diagnosticPanel,
 diagnosticPhase(item){return gaussSnapshotFailureCodes.has(item.code)?'SOURCE_SNAPSHOT':null;},
 diagnosticLabel(item){
  if(gaussSnapshotFailureCodes.has(item.code))return 'diagnosticsGaussSnapshot';
  return item.code===gaussSlotAheadCode&&item.gaussSlotPosition?'diagnosticsGaussValidation':null;
 },
 diagnosticHelp(item){
  if(item.code===gaussSlotAheadCode)return 'diagnosticsGaussRecoverSlot';
  if(item.code===gaussDnReplicationAuthCode)return 'gaussDnReplicationAuthHelp';
  if(gaussSnapshotFailureCodes.has(item.code))return 'diagnosticsGaussSnapshotHelp';
  if(item.code==='GAUSSDB_CDC_SLOT_READ_INTERRUPTED'||item.code==='GAUSSDB_CDC_SLOT_ACK_INTERRUPTED')
   return 'gaussCaptureTimeoutHelp';
  return null;
 },
 exclusionReview(plan,ui){
  const {text,t}=ui;
  const keyless=plan.scope==='GAUSS_KEYLESS_IDENTITY_RISK';
  if(!keyless&&plan.scope!=='GAUSS_CN_CSN_RANGE')return null;
  const explanation=keyless
   ?[text('p',t('gaussKeylessImpact'),'callout warning'),gaussKeylessTableList(plan.tables,ui)]
   :[text('p',csnRange(plan)),text('p',t(plan.approvedResumeCsn?'gaussCnVerifiedCsnImpact':'gaussCnGapImpact'),'callout warning')];
  explanation.push(text('p',t('affectedSubscriptions')));
  if(keyless?plan.replicationVerified===false:!plan.replicationVerified)
   explanation.push(text('p',t('gaussCnGapReplication'),'subtle'));
  return {explanation,title:keyless?'gaussKeylessTitle':'gaussCnGapTitle',
   submit:keyless?'gaussKeylessConfirm':plan.approvedResumeCsn?'gaussCnUseNewCsn':'gaussCnGapAction',
   agreement:keyless?'gaussKeylessAgreement':'gaussCnGapAgreement',
   fields:keyless?{}:{resumeCsn:plan.approvedResumeCsn}};
 },
 exclusionHistory(gap,ui){
  if(gap.code==='GAUSSDB_CDC_CN_GAP_SKIPPED')return {title:csnRange(gap)};
  if(gap.code==='GAUSSDB_CDC_KEYLESS_IDENTITY_RISK_ACCEPTED')
   return {title:ui.t('gaussKeylessAction'),details:gaussKeylessTableList(gap.tables,ui,false)};
  return null;
 },

 hasPositionGuidance(report){
  return report.failureCode==='GAUSSDB_DDL_REQUIRES_PLAN'||report.sourceAdmission===gaussPrimarySlotsCoverStartCode||report.failureCode===gaussDnReplicationAuthCode
   ||gaussSnapshotFailureCodes.has(report.failureCode);
 },
 recoveryActions(content,task,report,ui){
  const {text,t,can,openCaptureExclusion}=ui;
  if(report.gaussInitialSlot)appendGaussLsnSlotCheck(content,report.gaussInitialSlot,ui);
  const cnRecovery=views.GAUSSDB.captureProtocol(report,ui);
  if(cnRecovery){
   content.append(cnRecovery);
   const gap=report.gaussCnGapPlan;
   if((gap||[gaussSlotAheadCode,gaussReplicationUnavailableCode,gaussReplicationHbaCode].includes(report.failureCode))
      &&can('TASK_CONFIG')&&!task.operations?.some(operation=>operation.status==='PENDING')){
    const fromReplication=[gaussReplicationUnavailableCode,gaussReplicationHbaCode].includes(report.failureCode);
    const skip=text('button',t(fromReplication?'gaussCnUseNewCsn':'gaussCnGapAction'),'danger');
    skip.type='button';
    const verified=report.gaussCnRecovery?.replication?.state==='VERIFIED';
    const options=text('section','','callout');
    options.append(text('h3',t('gaussCnRecoveryOptions')));
    if(can('TASK_CREATE')){
     const rebuild=text('button',t('gaussCnRebuild'),'quiet');rebuild.type='button';
     rebuild.onclick=()=>openCoordinatorRebuild(task,report,ui);
     options.append(rebuild);
    }
    skip.disabled=!gap;
    if(gap)skip.onclick=()=>openCaptureExclusion(task,{...gap,scope:'GAUSS_CN_CSN_RANGE',errorGeneration:report.errorGeneration,
     approvedResumeCsn:fromReplication?gap.resumeCsn:undefined,
     replicationVerified:verified});
    options.append(skip);
    if(!verified){
     const recheck=text('button',t('diagnosticsGaussCheck'),'quiet');
     recheck.type='button';recheck.onclick=ui.recheck;
     options.append(text('p',t('gaussCnRecoveryNeedsWire')),recheck);
    }
    else if(!gap)options.append(text('p',t('gaussCnRecoveryNoNewCsn')));
    content.append(options);
   }
  }
  return Boolean(cnRecovery);
 },
 recoveryDetails(content,task,report,ui){
  const {text,t,explain,can,openCaptureExclusion,appendDiagnosticSourceColumn}=ui;
  const keylessPlan=report.gaussKeylessRiskPlan;
  if(report.gaussBlockedSourceTable||keylessPlan){
   const section=text('section','','callout warning');
   const blocked=report.gaussBlockedSourceTable;
   if(blocked)appendGaussBlockedTable(section,blocked,ui);
   const tables=keylessPlan?.tables||[];
   const needsFull=blocked?.rowIdentity?.storage==='Astore'&&!blocked.rowIdentity.primaryKey
    &&blocked.rowIdentity.replicaIdentity==='d';
   if(tables.length||needsFull){
    section.append(text('p',t('gaussKeylessAlterRisk')));
    const affected=tables.length?tables:[blocked.table];
    const statements=affected.filter(name=>/^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$/.test(name))
     .map(name=>'ALTER TABLE '+name.split('.').map(part=>'"'+part+'"').join('.')+' REPLICA IDENTITY FULL;');
    if(statements.length){
     const sql=text('details');sql.open=statements.length===1;
     sql.append(text('summary',t('gaussKeylessAlter')),text('pre',statements.join('\n')));
     section.append(sql);
    }
   }
   if(tables.length&&can('TASK_CONFIG')&&task.captureLeaseState!=='CLAIMED'
      &&Number.isSafeInteger(report.errorGeneration)&&report.errorGeneration>=0
      &&/^[a-f0-9]{64}$/.test(keylessPlan.planHash||'')&&!task.operations?.some(operation=>operation.status==='PENDING')){
    const allow=text('button',t('gaussKeylessReviewAction'),'quiet');
    allow.type='button';
    allow.onclick=()=>openCaptureExclusion(task,{...keylessPlan,scope:'GAUSS_KEYLESS_IDENTITY_RISK',
     errorGeneration:report.errorGeneration,
     replicationVerified:report.gaussCnRecovery?report.gaussCnRecovery.replication.state==='VERIFIED':undefined});
    section.append(allow);
   }
   content.append(section);
  }
  if(report.gaussBlockedSourceColumn){
   const blocked=report.gaussBlockedSourceColumn,section=text('section','','callout warning');
   section.append(text('strong',t(blocked.legacy?'diagnosticsOriginalColumnFailure':'diagnosticsSourceColumn')),
    text('p',explain(blocked.code)));
   appendDiagnosticSourceColumn(section,blocked.detail);
   content.append(section);
  }
  if(report.gaussSourceCatalogRechecked)content.append(text('p',t('diagnosticsSourceCatalogRechecked'),'callout'));
 },

 review(content,report,ui){
  const {text,t,explain}=ui;
  if(report.gaussCnReviewDeferred)content.append(text('p',t('gaussCnReviewDeferred'),'subtle'));
  if(report.blockedGaussDdl||report.blockedGaussDdlUnavailable){
   const section=text('section','','callout'),ddl=report.blockedGaussDdl;
   section.append(text('h3',t('gaussDdlBoundary')));
   if(ddl)appendGaussDdlObservation(section,ddl,ui);
   else{
    section.append(text('p',t('gaussDdlBoundaryUnavailable')));
    if(report.blockedGaussDdlCode)section.append(text('p',explain(report.blockedGaussDdlCode)));
   }
   content.append(section);
  }
  if(report.gaussDdlPolicy)content.append(text('p',t('gaussDdlPolicy')+' · '+
   t(report.gaussDdlPolicy==='REVIEW'?'gaussDdlPolicyReview':'gaussDdlPolicyAuto'),'subtle'));
 },
 diagnostic(details,item,ui){
  const {text,t}=ui;
  const {appendGaussPosition,appendGaussSnapshot}=recoveryDetails(ui);
  if(item.gaussSlotPosition)appendGaussPosition(details,item.gaussSlotPosition);
  if(item.gaussDnReplicationAccess){
   const {node,port}=item.gaussDnReplicationAccess;
   details.append(text('p',[t('gaussDnReplicationEndpoint'),[node,port].filter(Boolean).join(':')].filter(Boolean).join(' · ')));
  }
  if(item.gaussProofTimeout){
   const {stream,cut,packets,commits,empty,lastCsn,elapsedSeconds,readerAdvances}=item.gaussProofTimeout;
   if(elapsedSeconds!=null && readerAdvances!=null)details.append(text('p',t('gaussProofDuration')+' '+elapsedSeconds+' s · '+t('gaussProofAdvances')+' '+readerAdvances));
   details.append(text('p',[stream,'cut='+cut,'packets='+packets,'commits='+commits,'empty='+empty,'lastCsn='+lastCsn].join(' · ')));
  }
  if(item.gaussRowProof){
   const {ddlCsn,rowCsn,sameXid,rowCount,hasDdl}=item.gaussRowProof;
   details.append(text('p',`DDL CSN=${ddlCsn} · row CSN=${rowCsn} · sameXid=${sameXid} · rows=${rowCount} · hasDdl=${hasDdl}`));
  }
  if(item.gaussCnOrder){
   if(item.gaussCnOrder.replayFailure)details.append(text('p',t('gaussReplay_'+item.gaussCnOrder.replayFailure),'callout warning'));
   const {kind,lastCsn,currentCsn,nextCsn,wirePosition,openRows,openDdlFrames,replayFrame,expectedCsn,observedCsn}=item.gaussCnOrder;
   if(replayFrame&&expectedCsn&&observedCsn)details.append(text('p',replayFrame+' · '+t('gaussReplayExpected')+' '+expectedCsn+' · '+t('gaussReplayObserved')+' '+observedCsn));
   details.append(text('p',[kind,'lastCSN='+lastCsn,'currentCSN='+currentCsn,'nextCSN='+nextCsn,'wirePosition='+wirePosition,
    ...(openRows==null?[]:['openRows='+openRows]),...(openDdlFrames==null?[]:['openDDL='+openDdlFrames])].join(' · ')));
  }
  if(item.gaussCnFrame){
   const {kind,bytes,wirePosition,currentCsn}=item.gaussCnFrame;
   details.append(text('p',[kind,bytes+' B','wirePosition='+wirePosition,'CSN='+currentCsn].join(' · ')));
  }
  if(item.gaussCnSnapshot)appendGaussSnapshot(details,item.gaussCnSnapshot);
  if(Number.isSafeInteger(item.gaussSlotQueryTimeoutSeconds))
   details.append(text('p',t('gaussCaptureQueryTimeout')+' · '+item.gaussSlotQueryTimeoutSeconds));
  if(item.gaussDdl)appendGaussDdlObservation(details,item.gaussDdl,ui);
 },
 captureProtocol(report,ui){return recoveryDetails(ui).gaussCnRecoveryDetails(report);},
 accessGuide(code,ui){
  const {text,t}=ui;
  if(code==='GAUSSDB_CDC_CN_REPLICATION_HBA_MISSING')return recoveryDetails(ui).gaussReplicationAccessGuide();
  if(code!=='GAUSSDB_CDC_CN_DN_REPLICATION_AUTH_REQUIRED')return null;
  const guide=text('a',t('gaussDnReplicationAuthGuide'));
  guide.href='https://support.huaweicloud.com/drs_faq/drs_16_1207.html';
  guide.target='_blank';
  guide.rel='noopener noreferrer';
  return guide;
 },
 targetPreflight
};
})();

(()=>{
'use strict';
const wizards=window.RivomeshCaptureWizards??=Object.create(null);
wizards.GAUSSDB=({$,t,text,can,explain,wizardSource,clearWizardErrors,wizardMode,targetMode,jdbcTargetProfile})=>{
function jdbcGaussCapture(target, mode){
 return target?.gaussCaptureProfiles?.includes(mode)
  ?? (Boolean(target?.wizard?.gaussCapture)&&['CENTRALIZED_B','CENTRALIZED_B_FULL','CN_INCREMENTAL','CN_FULL','DISTRIBUTED'].includes(mode));
}
function targetPolicy(){
 const mode=wizardGaussMode(),direct=mode==='DISTRIBUTED';
 const incremental=direct||['CENTRALIZED_B','CN_INCREMENTAL'].includes(mode);
 const full=['CENTRALIZED_B_FULL','CN_FULL'].includes(mode);
 return {
  snapshotOnly:!incremental&&!full,
  requiredMode:incremental?'INCREMENTAL_ONLY':full?'SNAPSHOT_AND_INCREMENTAL':null,
  jdbcAllowed:profile=>jdbcGaussCapture(profile,mode),
  messageAllowed:profile=>direct&&Boolean(profile?.gaussCapture),
  preferMessageTarget:direct,
  preferMessage:profile=>Boolean(profile?.defaultGaussCapture),
  existingStructure:profile=>incremental&&jdbcGaussCapture(profile,mode),
  existingStructureHint:'gaussExistingTargetHint',
  baselineHint:'gaussTargetBaselineHint'
 };
}
function planSummary(config,scope){
 const position=config.source?.gaussdbCdc,details=[];
 if(position?.captureQueryTimeoutSeconds!=null||position?.captureSocketTimeoutSeconds!=null){
  details.push([t('gaussCaptureQueryTimeout'),position.captureQueryTimeoutSeconds??15],
   [t('gaussCaptureSocketTimeout'),position.captureSocketTimeoutSeconds??30]);
 }
 if(config.gaussDdlPolicy)details.push([t('gaussDdlPolicy'),
  t(config.gaussDdlPolicy==='REVIEW'?'gaussDdlPolicyReview':'gaussDdlPolicyAuto')]);
 return {scope:config.sourceTables&&scope.length>12
   ?[...Object.keys(config.sourceTables),t('gaussScopeTableCount')+' '+scope.length]:scope,
  start:position?.startCsn||position?.startLsn,slot:position?.slot,details};
}
function requirements(){
 return ({CENTRALIZED_B:'gaussCentralizedIncrementalHelp',CENTRALIZED_B_FULL:'gaussCentralizedFullHelp',
  CN_FULL:'gaussCnFullHelp',CN_INCREMENTAL:'gaussCnIncrementalHelp',
  DISTRIBUTED:'gaussDistributedIncrementalHelp'})[wizardGaussMode()]||'gaussDbSourceRequirements';
}
function installFields(selector, markup){
 const anchor=document.querySelector(selector);
 if(!anchor)return;
 const template=document.createElement('template');
 template.innerHTML=markup;
 anchor.before(template.content);
}
installFields("[data-capture-source-options]", `<section id="gauss-source-profile" class="gauss-source-settings" hidden>
<div class="gauss-source-heading">
<label><span data-i18n="syncMode"></span>
<select name="gaussSourceProfile" disabled aria-describedby="gauss-source-status">
<option value="SNAPSHOT" data-i18n="mode_SNAPSHOT_ONLY"></option>
<option value="INCREMENTAL" data-i18n="mode_INCREMENTAL_ONLY"></option>
<option value="FULL_AND_INCREMENTAL" data-i18n="mode_SNAPSHOT_AND_INCREMENTAL"></option>
</select></label>
<div id="gauss-source-readiness">
<button type="button" id="wizard-reload-gauss-source" class="quiet" data-i18n="gaussProbeAgain" hidden></button>
<button type="button" id="wizard-check-gauss-source" class="quiet" data-i18n="connectionCheckSource" disabled></button>
</div>
</div>
<p id="gauss-source-status" class="subtle" role="status"></p>
<div id="gauss-incremental-fields" hidden>
<div id="gauss-position-fields" class="form-grid gauss-position-fields">
  <div class="gauss-parameter">
    <div class="gauss-parameter-heading"><label for="gauss-slot-input" data-i18n="pgStartSlot"></label><button type="button" class="gauss-field-help-button quiet" data-gauss-field-help="slot" aria-controls="gauss-field-help" aria-expanded="false">?</button></div>
    <input id="gauss-slot-input" name="gaussStartSlot" list="gauss-slot-options" aria-describedby="gauss-slot-status" autocomplete="off" required disabled pattern="[a-z_][a-z0-9_]{0,62}" maxlength="63" spellcheck="false">
    <datalist id="gauss-slot-options"></datalist>
  </div>
  <div class="gauss-parameter">
    <div class="gauss-parameter-heading"><label for="gauss-position-input" id="gauss-position-label" data-i18n="pgStartLsn"></label><button type="button" class="gauss-field-help-button quiet" data-gauss-field-help="position" aria-controls="gauss-field-help" aria-expanded="false">?</button></div>
    <input id="gauss-position-input" name="gaussStartLsn" required disabled maxlength="17" aria-describedby="gauss-position-help gauss-slot-status" spellcheck="false" placeholder="0/16B6E40">
    <small id="gauss-position-help" data-i18n="gaussCnPositionHelp" hidden></small>
  </div>
</div>
<div id="gauss-slot-provision" class="gauss-slot-provision" hidden>
  <div class="gauss-slot-provision-actions">
    <button type="button" id="gauss-provision-slot" class="quiet" data-i18n="gaussSlotProvision"></button>
    <button type="button" id="gauss-manual-slot" class="quiet" data-i18n="gaussSlotManual"></button>
  </div>
  <p id="gauss-slot-provision-status" class="subtle" role="status"></p>
</div>
<div id="gauss-cs-port" class="gauss-parameter" hidden>
  <div class="gauss-parameter-heading"><label for="gauss-port-input" data-i18n="gaussReplicationPort"></label><button type="button" class="gauss-field-help-button quiet" data-gauss-field-help="port" aria-controls="gauss-field-help" aria-expanded="false">?</button></div>
  <input id="gauss-port-input" name="gaussReplicationPort" type="number" min="1" max="65535" aria-describedby="gauss-cn-port-default" disabled>
  <small id="gauss-cn-port-default"></small>
</div>
<details id="gauss-capture-timeouts" hidden>
  <summary data-i18n="gaussCaptureTimeouts"></summary>
  <div class="form-grid">
    <label><span data-i18n="gaussCaptureQueryTimeout"></span><input name="gaussCaptureQueryTimeout" type="number" min="1" max="2147483" step="1" placeholder="15" disabled></label>
    <label><span data-i18n="gaussCaptureSocketTimeout"></span><input name="gaussCaptureSocketTimeout" type="number" min="2" max="2147483" step="1" placeholder="30" disabled></label>
  </div>
  <small data-i18n="gaussCaptureTimeoutHelp"></small>
</details>
<section id="gauss-field-help" class="gauss-field-help" aria-labelledby="gauss-field-help-title" hidden>
  <h3 id="gauss-field-help-title"></h3>
  <p id="gauss-field-help-text"></p>
  <h4 id="gauss-field-help-slot-query" data-i18n="gaussFieldSlotQuery" hidden></h4>
  <div class="gauss-cn-command"><pre><code id="gauss-field-help-sql"></code></pre></div>
  <section id="gauss-field-help-slot-create" aria-labelledby="gauss-field-help-slot-create-title" hidden>
    <h4 id="gauss-field-help-slot-create-title" data-i18n="gaussFieldSlotCreate"></h4>
    <p id="gauss-field-help-slot-create-text"></p>
    <div class="gauss-cn-command"><pre><code id="gauss-field-help-slot-create-sql"></code></pre></div>
    <h4 id="gauss-field-help-slot-check-title"></h4>
    <div class="gauss-cn-command"><pre><code id="gauss-field-help-slot-check-sql"></code></pre></div>
  </section>
  <p id="gauss-field-help-note" class="subtle" hidden></p>
</section>
<label class="inline-check"><input name="gaussDedicatedSlot" type="checkbox" required disabled><span data-i18n="gaussDedicatedSlot"></span></label>
</div>
<p id="gauss-slot-status" class="subtle" role="status" hidden></p>
<details id="gauss-lsn-guide" hidden>
  <summary data-i18n="gaussLsnGuideTitle"></summary>
  <p class="subtle" data-i18n="gaussLsnGuideHelp"></p>
  <div class="gauss-cn-command">
    <pre><code id="gauss-lsn-guide-sql">SELECT slot_name, confirmed_flush::text, confirmed_csn::text, active, restart_lsn
FROM pg_catalog.pg_get_replication_slots()
WHERE plugin = 'mppdb_decoding'
  AND slot_type = 'logical'
  AND NOT coalesce(dummy_standby, false)
  AND datoid = (
    SELECT oid FROM pg_catalog.pg_database
    WHERE datname = pg_catalog.current_database()
  )
ORDER BY slot_name;</code></pre>
  </div>
</details>
<details id="gauss-cn-guide" hidden>
  <summary data-i18n="gaussCnGuideTitle"></summary>
  <p class="subtle" data-i18n="gaussCnGuideConnection"></p>

  <section class="gauss-cn-guide-section" aria-labelledby="gauss-cn-dn-heading">
    <h3 id="gauss-cn-dn-heading" data-i18n="gaussCnGuideDn"></h3>
    <p class="subtle" data-i18n="gaussCnGuideDnHelp"></p>
    <div class="gauss-cn-command">
      <pre><code>EXECUTE DIRECT ON DATANODES
'SELECT pg_catalog.current_setting(''pgxc_node_name'') AS dn';</code></pre>
    </div>
    <p class="subtle" data-i18n="gaussCnGuidePermission"></p>
    <div class="gauss-cn-command">
      <pre><code>SHOW enable_nonsysadmin_execute_direct;</code></pre>
    </div>
  </section>

  <section class="gauss-cn-guide-section" aria-labelledby="gauss-cn-slot-heading">
    <h3 id="gauss-cn-slot-heading" data-i18n="gaussCnGuideSlot"></h3>
    <p class="subtle" data-i18n="gaussCnGuideSlotHelp"></p>
    <div class="gauss-cn-command">
      <pre><code id="gauss-cn-slot-sql">SELECT slot_name, confirmed_csn::text AS confirmed_csn, active
FROM pg_catalog.pg_get_replication_slots()
WHERE plugin = 'mppdb_decoding'
  AND slot_type = 'logical'
  AND datoid = (
    SELECT oid FROM pg_catalog.pg_database
    WHERE datname = pg_catalog.current_database()
  )
ORDER BY slot_name;</code></pre>
    </div>
    <p class="subtle" data-i18n="gaussCnGuideCsn"></p>
    <div class="gauss-cn-command">
      <pre><code id="gauss-cn-dn-slot-sql"></code></pre>
    </div>
    <details class="gauss-cn-create-help">
      <summary data-i18n="gaussCnGuideCreate"></summary>
      <p class="subtle" data-i18n="gaussCnGuideCreateHelp"></p>
      <div class="gauss-cn-command">
        <pre><code>SELECT *
FROM pg_catalog.pg_create_logical_replication_slot(
  'rm_orders_cn', 'mppdb_decoding', 1
);</code></pre>
      </div>
    </details>
  </section>

  <section class="gauss-cn-guide-section" aria-labelledby="gauss-cn-port-heading">
    <h3 id="gauss-cn-port-heading" data-i18n="gaussCnGuidePort"></h3>
    <p class="subtle" data-i18n="gaussCnGuidePortHelp"></p>
    <div class="gauss-cn-command">
      <pre><code id="gauss-cn-port-sql">SHOW port;</code></pre>
    </div>
    <p id="gauss-cn-guide-port" class="subtle"></p>
    <p class="subtle" data-i18n="gaussCnGuideWorker"></p>
  </section>
</details>
</section>`);
installFields("[data-capture-task-options]", `<label id="gauss-ddl-policy-fields" class="hidden" hidden><span data-i18n="gaussDdlPolicy"></span>
<select name="gaussDdlPolicy" aria-describedby="gauss-ddl-policy-help" disabled>
  <option value="AUTO" data-i18n="gaussDdlPolicyAuto"></option>
  <option value="REVIEW" data-i18n="gaussDdlPolicyReview"></option>
</select>
<small id="gauss-ddl-policy-help" data-i18n="gaussDdlPolicyHelp"></small></label>`);
function connectionWizard(){return window.RivomeshConnections?.sourceWizard('GAUSSDB');}
function wizardGaussMode(){
 if(wizardSource()!=='GAUSSDB')return null;
 const mode=$('create-form').elements.gaussSourceProfile.value;
 if(mode==='SNAPSHOT')return mode;
 const topology=connectionWizard()?.probe()?.topology;
 if(topology==='DISTRIBUTED')return mode==='FULL_AND_INCREMENTAL'?'CN_FULL':'CN_INCREMENTAL';
 if(mode==='FULL_AND_INCREMENTAL')return 'CENTRALIZED_B_FULL';
 return topology==='DISTRIBUTED_DN'?'DISTRIBUTED':'CENTRALIZED_B';
}
function gaussSourceFields(){
 const f=$('create-form').elements;
 const enabled=wizardSource()==='GAUSSDB',probe=connectionWizard()?.probe();
 const mode=f.gaussSourceProfile.value,canStream=mode!=='SNAPSHOT',cn=probe?.topology==='DISTRIBUTED';
 $('gauss-source-profile').hidden=!enabled;
 $('gauss-cn-guide').hidden=!enabled||!cn;
 $('gauss-lsn-guide').hidden=!enabled||!['CENTRALIZED','DISTRIBUTED_DN'].includes(probe?.topology);
 if(enabled&&cn)updateGaussCnGuide(f);
 $('wizard-reload-gauss-source').hidden=!probe||Boolean(probe.loading);
 f.gaussSourceProfile.disabled=!enabled;
 for(const option of f.gaussSourceProfile.options){
  option.disabled=option.value==='INCREMENTAL'?probe?.incremental!==true
   :option.value==='FULL_AND_INCREMENTAL'?probe?.fullAndIncremental!==true:probe?.snapshot===false;
 }
 $('gauss-incremental-fields').hidden=!enabled||!canStream;
 for(const field of [f.gaussStartSlot,f.gaussStartLsn,f.gaussDedicatedSlot])field.disabled=!enabled||!canStream;
 $('gauss-cs-port').hidden=f.gaussReplicationPort.disabled=!enabled||!canStream||!cn;
 $('gauss-capture-timeouts').hidden=f.gaussCaptureQueryTimeout.disabled=f.gaussCaptureSocketTimeout.disabled=!enabled||!canStream||cn;
 f.gaussCaptureSocketTimeout.setCustomValidity('');
 const positionLabel=$('gauss-position-label');
 positionLabel.dataset.i18n=cn?'gaussStartCsn':'pgStartLsn';positionLabel.textContent=t(positionLabel.dataset.i18n);
 f.gaussStartLsn.maxLength=cn?20:17;
 f.gaussStartLsn.placeholder=cn?'1056527776':'0/16B6E40';
 const database=f.sourceScope.querySelector('option[value=DATABASE]');
 database.hidden=database.disabled=!enabled;
 if(!enabled&&f.sourceScope.value==='DATABASE')f.sourceScope.value='NAMESPACE';
 const schema=f.sourceScope.querySelector('option[value=NAMESPACE]');
 schema.dataset.i18n=enabled?'gaussScopeSchemas':'wizardScopeNamespace';schema.textContent=t(schema.dataset.i18n);
 const status=probe?.loading?'gaussDetecting':probe?.error?'gaussProbeFailed':
  ({CENTRALIZED:'gaussDetectedCentralized',DISTRIBUTED:'gaussDetectedCoordinator',DISTRIBUTED_DN:'gaussDetectedDn',
    STANDALONE:'gaussDetectedStandalone',UNCONFIRMED:'gaussProbeFailed'})[probe?.topology]||'gaussPickConnection';
 const probeError={
  CONNECTION_AUTHENTICATION_REJECTED:'gaussProbeAuth',
  CONNECTION_NETWORK_UNAVAILABLE:'gaussProbeNetwork',
  CONNECTION_TIMEOUT:'GAUSSDB_SLOT_PROBE_TIMEOUT',
  CONNECTION_REVISION_CHANGED:'gaussProbeRevision',
  CONNECTION_ROLE_UNAVAILABLE:'gaussProbeRole',
  CONNECTION_PROFILE_MISMATCH:'GAUSSDB_SLOT_PROBE_PROFILE_UNSUPPORTED'
 }[probe?.error];
 const issue=probeError||probe?.error||probe?.cnIssue
  ||(probe?.topology==='CENTRALIZED'&&!probe.incremental?'gaussIncrementalUnavailable':null);
 $('gauss-source-status').textContent=[t(status),probe?.nodeName?'· '+probe.nodeName:'',
  probe?.cnPinnedFirstAddress?t('gaussCnPinnedFirstAddress'):'',issue?(t(issue)||issue):'',
  probe?.incremental&&probe.databaseEncoding==='SQL_ASCII'?t('gaussSqlAsciiInfo'):'',
  probe?.captureRoleIssue?t(probe.captureRoleIssue):''].filter(Boolean).join(' ');
 const slots=probe?.slots||[],slotList=$('gauss-slot-options');
 slotList.replaceChildren(...slots.map(slot=>{const option=text('option',slot.csn||slot.lsn||t('gaussCnSlotCsnUnverified'));option.value=slot.name;return option;}));
 renderGaussFieldHelp();
 updateGaussSlotStatus(f);
 renderGaussProvision();
}
function updateGaussSlotStatus(form){
 const probe=connectionWizard()?.probe(),slots=probe?.slots||[];
 const cn=probe?.topology==='DISTRIBUTED',name=form.gaussStartSlot.value.trim();
 const selected=slots.find(slot=>slot.name===name);
 const slotIssue=Object.hasOwn(probe?.slotProblems||{},name)?probe.slotProblems[name]:null;
 const missing=name&&!selected&&/^[a-z_][a-z0-9_]{0,62}$/.test(name)&&!probe?.moreSlots;
 const message=probe?.slotError||slotIssue
  ||(cn&&selected?.csn?'gaussCnSlotVerified':cn&&selected?'gaussCnSlotNeedsDn':null)
  ||(selected?.lsn?'gaussLsnSlotVerified':null)
  ||(missing?'gaussSlotNotFound':probe?.slotIssue)
  ||(probe?.moreSlots?'gaussSlotPartialInventory':null)
  ||(slots.length?(cn?'gaussCnSlotHint':'gaussSlotHint'):(cn?'gaussCnSlotNone':'gaussSlotNone'));
 const catalogIssues=!name&&!slots.length&&!probe?.slotError&&probe?.slotIssue
  ?[...new Set([probe.slotIssue,...Object.values(probe.slotProblems||{})])]:[message];
 let status=catalogIssues.map(t).join(' ').replace('{csn}',selected?.csn||'').replace('{lsn}',selected?.lsn||'');
 if(cn&&selected?.observedCsn)status+=' '+t('gaussCnSlotObserved').replace('{csn}',selected.observedCsn);
 const feedback=$('gauss-slot-status');
 feedback.hidden=wizardSource()!=='GAUSSDB'||probe?.incremental!==true;
 feedback.textContent=feedback.hidden?'':status;
 const help=$('gauss-position-help');
 help.textContent=t(cn?'gaussCnPositionHelp':'gaussLsnPositionHelp');
 help.dataset.i18n=cn?'gaussCnPositionHelp':'gaussLsnPositionHelp';
 help.hidden=!['DISTRIBUTED','CENTRALIZED','DISTRIBUTED_DN'].includes(probe?.topology);
}
function gaussDnSlotSql(slot){
 const bySlot=/^[a-z_][a-z0-9_]{0,62}$/.test(slot)?"\n   AND slot_name = ''"+slot+"''":'';
 return `EXECUTE DIRECT ON DATANODES
'SELECT pg_catalog.current_setting(''pgxc_node_name'') AS dn,
        slot_name, confirmed_csn::text AS confirmed_csn,
        active, restart_lsn
 FROM pg_catalog.pg_get_replication_slots()
 WHERE plugin = ''mppdb_decoding''
   AND slot_type = ''logical''
   AND NOT dummy_standby${bySlot}
   AND datoid = (
     SELECT oid FROM pg_catalog.pg_database
     WHERE datname = pg_catalog.current_database()
   )';`;
}
function updateGaussCnGuide(form){
 const slot=form.gaussStartSlot.value.trim(),query=$('gauss-cn-dn-slot-sql');
 const sql=gaussDnSlotSql(slot);
 if(query.textContent!==sql){
  query.textContent=sql;
  query.closest('.gauss-cn-command').querySelector('output').textContent='';
  if($('gauss-field-help').dataset.field==='position')renderGaussFieldHelp();
 }
 let defaultPort;
 try{
  const endpoint=new URL(form.pgUrl.value.slice(5).replace(/^(postgresql:\/\/[^,/?]+),[^/?]*/, '$1'));
  if(endpoint.protocol==='postgresql:'&&endpoint.hostname)defaultPort=Number(endpoint.port||5432)+1;
 }catch{/* An absent or unparseable address leaves the default rule visible. */}
 if(defaultPort>65535)defaultPort=undefined;
 const expected=defaultPort?t('gaussCnGuideDefaultPort').replace('{port}',String(defaultPort)):t('gaussReplicationPortDefault');
 const override=form.gaussReplicationPort.value;
 const caption=override?t('gaussCnGuideCustomPort').replace('{port}',override):expected;
 const sqlPort=connectionWizard()?.probe()?.sqlPort;
 const observed=sqlPort?t('gaussCnObservedSqlPort').replace('{port}',String(sqlPort))+' ':'';
 form.gaussReplicationPort.placeholder=defaultPort?String(defaultPort):'';
 $('gauss-cn-port-default').textContent=observed+caption;
 $('gauss-cn-guide-port').textContent=observed+caption;
}

const gaussFieldHelpButtons=[...document.querySelectorAll('[data-gauss-field-help]')];
function renderGaussProvision(openHelp=false){
 const root=$('gauss-slot-provision'),status=$('gauss-slot-provision-status'),button=$('gauss-provision-slot');
 const probe=connectionWizard()?.probe(),operation=connectionWizard()?.provisionState();
 const f=$('create-form').elements;
 const available=probe?.slots?.some(slot=>probe.topology==='DISTRIBUTED'?slot.csn:slot.lsn);
 const cnCheckIssue=probe?.topology==='DISTRIBUTED'&&[
  'GAUSSDB_CDC_CN_DN_CHECK_DENIED','GAUSSDB_SLOT_PROBE_DN_UNSUPPORTED','GAUSSDB_SLOT_PROBE_DN_UNAVAILABLE',
  'GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED'
 ].includes(probe.cnIssue)?probe.cnIssue:null;
 $('wizard-reload-gauss-source').disabled=Boolean(operation?.busy);
 root.hidden=$('gauss-incremental-fields').hidden||(!operation&&available);
 if(root.hidden)return;
 const sameDatabase=Boolean(probe?.database)&&probe.database===f.pgDatabase.value;
 button.hidden=Boolean(operation?.ready||available||!can('ACCOUNT_ADMIN'));
 button.disabled=Boolean(operation?.busy||!sameDatabase||probe?.loading||probe?.slotError||probe?.moreSlots);
 status.textContent=operation?.busy?t('gaussSlotProvisionBusy').replace('{slot}',operation.slot):
  operation?.issue==='GAUSSDB_SLOT_CREATE_CANDIDATE_AVAILABLE'?t(operation.issue):
  operation?.issue?t('gaussSlotProvisionError').replace('{slot}',operation.slot)+' '+explain(operation.issue):
  operation?.ready?t('gaussSlotProvisionReady').replace('{slot}',operation.slot):
  probe?.slotError?explain(probe.slotError):
  cnCheckIssue?explain(cnCheckIssue):
  probe?.moreSlots?t('GAUSSDB_SLOT_CREATE_INVENTORY_INCOMPLETE'):
  probe?.slotCreatePermission===false?t('GAUSSDB_SLOT_CREATE_PERMISSION_DENIED'):
  !sameDatabase?t('GAUSSDB_SLOT_CREATE_SOURCE_CHANGED'):t('gaussSlotProvisionHelp');
 if(openHelp&&operation?.issue&&operation.issue!=='GAUSSDB_SLOT_CREATE_CANDIDATE_AVAILABLE')renderGaussFieldHelp('slot');
}
function gaussHelpCode(id,statement,reset){
 const code=$(id);
 if(reset||code.textContent!==statement){
  code.textContent=statement;
  code.closest('.gauss-cn-command').querySelector('output').textContent='';
 }
}
function renderGaussFieldHelp(field=$('gauss-field-help').dataset.field){
 const panel=$('gauss-field-help'),cn=!$('gauss-cs-port').hidden;
 const position=cn?'gaussStartCsn':'pgStartLsn';
 const fields={
  slot:['pgStartSlot',cn?'gaussFieldCnSlot':'gaussFieldLsnSlot',cn?'gauss-cn-slot-sql':'gauss-lsn-guide-sql'],
  position:[position,cn?'gaussFieldCsn':'gaussLsnGuideHelp',cn?'gauss-cn-dn-slot-sql':'gauss-lsn-guide-sql',
   cn?'gaussCnGuidePermission':'gaussFieldLsnMissing'],
  port:['gaussReplicationPort','gaussCnGuidePortHelp','gauss-cn-port-sql','gaussCnGuideWorker']
 };
 if($('gauss-source-profile').hidden||$('gauss-incremental-fields').hidden||field==='port'&&!cn)field=null;
 const label=key=>t('gaussFieldHowTo').replace('{field}',t(key));
 for(const button of gaussFieldHelpButtons){
  const key=button.dataset.gaussFieldHelp;
  button.setAttribute('aria-expanded',String(key===field));
  button.setAttribute('aria-label',label(fields[key][0]));
 }
 panel.hidden=!field;
 if(!field){delete panel.dataset.field;return;}
 const [title,body,query,extra]=fields[field];
 const fieldChanged=panel.dataset.field!==field;
 gaussHelpCode('gauss-field-help-sql',$(query).textContent,fieldChanged);
 panel.dataset.field=field;
 $('gauss-field-help-title').textContent=label(title);
 $('gauss-field-help-text').textContent=t(body);
 const create=$('gauss-field-help-slot-create');
 create.hidden=$('gauss-field-help-slot-query').hidden=field!=='slot';
 if(field==='slot'){
  const operation=connectionWizard()?.provisionState();
  const name=operation?.issue?operation.slot:cn?'rm_task_csn':'rm_task_lsn';
  const sql="SELECT * FROM pg_catalog.pg_create_logical_replication_slot(\n  '"+name+"', 'mppdb_decoding', "+(cn?1:0)+"\n);";
  gaussHelpCode('gauss-field-help-slot-create-sql',sql,fieldChanged);
  const selected=$('gauss-slot-input').value.trim();
  const checkName=operation?.issue?name:/^[a-z_][a-z0-9_]{0,62}$/.test(selected)?selected:name;
  const check=cn?gaussDnSlotSql(checkName):$('gauss-lsn-guide-sql').textContent.replace('ORDER BY slot_name;', "  AND slot_name = '"+checkName+"';");
  $('gauss-field-help-slot-check-title').textContent=t(cn?'gaussFieldCheckCsn':'gaussFieldCheckLsn');
  gaussHelpCode('gauss-field-help-slot-check-sql',check,fieldChanged);
  $('gauss-field-help-slot-create-text').textContent=t(cn?'gaussFieldCreateCnSlot':'gaussFieldCreateLsnSlot').replace('{slot}',name);
 }
 const note=$('gauss-field-help-note');
 note.hidden=!extra;
 note.textContent=extra?t(extra):'';
 (field==='port'?$('gauss-cs-port'):$('gauss-position-fields')).after(panel);
}
function installGaussCnCopies(){
 for(const group of document.querySelectorAll('#gauss-cn-guide .gauss-cn-command,#gauss-lsn-guide .gauss-cn-command,#gauss-field-help .gauss-cn-command')){
  const command=group.querySelector('code');
  const actions=text('div','','gauss-cn-command-actions');
  const button=text('button','','quiet');
  button.type='button';button.dataset.i18n='gaussCnGuideCopy';
  const result=text('output','','subtle');
  result.setAttribute('aria-live','polite');
  button.onclick=async()=>{
   try{
    await navigator.clipboard.writeText(command.textContent);
    result.textContent=t('gaussCnGuideCopied');
   }catch{
    result.textContent=t('gaussCnGuideCopyFailed');
   }
  };
  actions.append(button,result);
  group.append(actions);
 }
}

function applyGaussSlot(edited=false){
 const f=$('create-form').elements;
 const lsn=f.gaussStartLsn;
 const probe=connectionWizard()?.probe();
 const slot=probe?.slots?.find(entry=>entry.name===f.gaussStartSlot.value.trim());
 if(edited||!lsn.value||(!probe?.loading&&!probe?.error&&lsn.value===lsn.dataset.autoPosition)){
  const position=slot?.csn||slot?.lsn||'';
  if(edited||lsn.value!==position)f.gaussDedicatedSlot.checked=false;
  lsn.value=position;
  lsn.dataset.autoPosition=position;
 }
 updateGaussSlotStatus(f);
 renderGaussProvision();
 if($('gauss-field-help').dataset.field==='slot')renderGaussFieldHelp();
 if(!$('gauss-cn-guide').hidden)updateGaussCnGuide(f);
}
function configure(source,f){
 const type=wizardSource();
  Object.assign(source,{type,database:f.pgDatabase.value.trim(),topology:'SINGLE',postgresql:{}});
  const mode=wizardGaussMode();
  if(mode!=='SNAPSHOT'){
   source.expectedVersion='505.2.1.SPC0800';
   const cn=mode.startsWith('CN_'),position=f.gaussStartLsn.value.trim();
   source.gaussdbCdc={profile:cn?'DISTRIBUTED_CN_CSN_EXPERIMENTAL'
    :mode==='DISTRIBUTED'?'DISTRIBUTED_DN_SQL_LSN_EXPERIMENTAL':'CENTRALIZED_B_SQL_LSN_EXPERIMENTAL',
    slot:f.gaussStartSlot.value.trim(),[cn?'startCsn':'startLsn']:position};
   if(cn&&f.gaussReplicationPort.value)source.gaussdbCdc.replicationPort=Number(f.gaussReplicationPort.value);
   if(!cn){
    if(f.gaussCaptureQueryTimeout.value)source.gaussdbCdc.captureQueryTimeoutSeconds=Number(f.gaussCaptureQueryTimeout.value);
    if(f.gaussCaptureSocketTimeout.value)source.gaussdbCdc.captureSocketTimeoutSeconds=Number(f.gaussCaptureSocketTimeout.value);
   }
   if(mode==='DISTRIBUTED')source.gaussdbCdc.nodeName=connectionWizard()?.probe()?.nodeName;
  }
}
function prepareNext(){
 const scope=$('create-form').elements.sourceScope.value;
 if(scope==='DATABASE'||scope==='NAMESPACE'&&wizardGaussMode()!=='SNAPSHOT')return expandScope();
}
async function expandScope(){
 const button=$('next-step');
 button.disabled=true;
 $('wizard-source-tables').textContent=t('gaussScopeLoading');
 try{return Boolean(await connectionWizard()?.expandScope());}
 catch(error){$('wizard-source-scope-error').textContent=error.message;return false;}
 finally{button.disabled=false;window.RivomeshConnections?.renderSourceScope();}
}
function sourceReady(){
 if(connectionWizard()?.provisionState()?.busy){
  $('create-error').textContent=t('gaussSlotProvisionWait');
  return false;
 }
 return true;
}
function validateMode(f){
 const gaussMode=wizardGaussMode();
 const gaussCapture=Boolean(gaussMode&&gaussMode!=='SNAPSHOT');
 if(gaussMode&&connectionWizard()?.probe()?.loading){
  $('create-error').textContent=t('gaussDetecting');
  return false;
 }
 if(gaussMode==='SNAPSHOT'&&connectionWizard()?.probe()?.snapshot===false){
  $('create-error').textContent=t('gaussModeUnavailable');
  return false;
 }
 if(gaussCapture){
  const probe=connectionWizard()?.probe();
  const supported=f.gaussSourceProfile.value==='FULL_AND_INCREMENTAL'?probe?.fullAndIncremental:probe?.incremental;
  if(!supported){
   $('create-error').textContent=t('gaussModeUnavailable');
   f.gaussSourceProfile.focus();
   return false;
  }
 }
 return true;
}
function validatePosition(f){
  const gaussMode=wizardGaussMode();
 if(gaussMode&&gaussMode!=='SNAPSHOT'){
  const cut=f.gaussStartLsn.value.trim(),cn=gaussMode.startsWith('CN_');
  const valid=cn?/^[1-9][0-9]{0,19}$/.test(cut)&&BigInt(cut)<=18446744073709551615n
   :/^[0-9a-f]{1,8}\/[0-9a-f]{1,8}$/i.test(cut)&&!/^0+\/0+$/.test(cut);
  const probe=connectionWizard()?.probe(),slotName=f.gaussStartSlot.value.trim();
  const selected=probe?.slots?.find(slot=>slot.name===slotName),confirmed=cn?selected?.csn:selected?.lsn;
  const wrongSlot=!cn&&Object.hasOwn(probe?.slotProblems||{},slotName)&&probe.slotProblems[slotName]==='GAUSSDB_SLOT_PROBE_FOUND_CSN';
  f.gaussStartSlot.setCustomValidity(wrongSlot?t('GAUSSDB_CDC_SLOT_REQUIRES_LSN'):'');
  const normalizeLsn=value=>value.split('/').map(part=>parseInt(part,16)).join('/');
  const positionError=cut&&!valid?t(cn?'GAUSSDB_CDC_CSN_INVALID':'GAUSSDB_CDC_START_LSN_INVALID'):
   confirmed&&cut&&(cn?cut!==confirmed:normalizeLsn(cut)!==normalizeLsn(confirmed))
    ?cn?t('gaussCnInputPositionMismatch').replace('{csn}',confirmed)
      :t('GAUSSDB_CDC_START_SLOT_MISMATCH')+' · '+confirmed:'';
  f.gaussStartLsn.setCustomValidity(positionError);
  if(!cn){
   const query=Number(f.gaussCaptureQueryTimeout.value||15),socket=Number(f.gaussCaptureSocketTimeout.value||30);
   f.gaussCaptureSocketTimeout.setCustomValidity(socket>query?'':t('GAUSSDB_CDC_CAPTURE_TIMEOUT_INVALID'));
   for(const field of [f.gaussCaptureQueryTimeout,f.gaussCaptureSocketTimeout]){
    if(field.checkValidity())continue;
    $('gauss-capture-timeouts').open=true;
    field.reportValidity();
    return false;
   }
  }
  const tables=window.RivomeshConnections?.wizardSelectedTables();
  const simpleName=/^[a-z_][a-z0-9_]{0,62}$/;
  if(!tables||!Object.keys(tables).length||Object.entries(tables).some(([schema,names])=>
      !simpleName.test(schema)||names.some(name=>!simpleName.test(name)))){
   $('wizard-source-scope-error').textContent=t('gaussIncrementalTableSelection');
   return false;
  }
 }
 return true;
}
function gaussDdlPolicyAvailable(){
 const fields=$('create-form').elements,target=jdbcTargetProfile(fields.targetType.value);
 const mode=wizardGaussMode();
 if(!mode||mode==='SNAPSHOT')return false;
 const supported=target?.gaussDdlProfiles?.includes(mode)
  ?? (mode!=='CENTRALIZED_B'&&jdbcGaussCapture(target,mode)&&target?.recovery?.includes('TRANSACTIONAL_SCHEMA_REPLAY'));
 return supported&&fields.journalMode.value==='LOCAL'&&!$('extra-targets').childElementCount;
}
function updateGaussDdlPolicy(){
 const available=gaussDdlPolicyAvailable();
 const policy=$('gauss-ddl-policy-fields');
 policy.hidden=!available;
 policy.classList.toggle('hidden',!available);
 $('create-form').elements.gaussDdlPolicy.disabled=!available;
}
function install(){
$('create-form').elements.gaussSourceProfile.onchange=()=>{
 clearWizardErrors();wizardMode();
};
$('create-form').elements.gaussStartSlot.oninput=()=>applyGaussSlot(true);
$('create-form').elements.gaussReplicationPort.oninput=event=>updateGaussCnGuide(event.target.form.elements);
installGaussCnCopies();
for(const button of gaussFieldHelpButtons)button.onclick=()=>{
 const panel=$('gauss-field-help'),field=button.dataset.gaussFieldHelp;
 renderGaussFieldHelp(panel.dataset.field===field?null:field);
 if(!panel.hidden)panel.scrollIntoView?.({block:'nearest'});
};
$('create-form').elements.gaussStartLsn.addEventListener('input',event=>{
 delete event.target.dataset.autoPosition;
 $('create-form').elements.gaussDedicatedSlot.checked=false;
});
$('create-form').addEventListener('wizard-gauss-probe',()=>{
 gaussSourceFields();
 if(wizardSource()==='GAUSSDB'){applyGaussSlot();targetMode();}
});
$('wizard-reload-gauss-source').onclick=()=>connectionWizard()?.connectionChanged(true);
$('wizard-check-gauss-source').onclick=()=>connectionWizard()?.check();
$('gauss-provision-slot').onclick=()=>connectionWizard()?.provision();
$('gauss-manual-slot').onclick=()=>{
 renderGaussFieldHelp('slot');
 $('gauss-field-help').scrollIntoView?.({block:'nearest'});
};
$('create-form').addEventListener('wizard-gauss-provision',()=>renderGaussProvision(true));
}
return {
 targetPolicy,planSummary,requirements,databaseLabel:'gaussDbDatabase',
 fields:gaussSourceFields,configure,updatePolicy:updateGaussDdlPolicy,install,
 prepareNext,sourceReady,validateMode,validatePosition,
 taskOptions:()=>gaussDdlPolicyAvailable()?{gaussDdlPolicy:$('create-form').elements.gaussDdlPolicy.value}:{},
 clear:()=>renderGaussFieldHelp(null),
 reset:()=>{
  $('gauss-cn-guide').open=false;
  $('gauss-lsn-guide').open=false;
  $('gauss-cn-guide').querySelector('.gauss-cn-create-help').open=false;
 }
};
};
})();

(()=>{
'use strict';
const sourceWizards=window.RivomeshConnectionSourceWizards??=Object.create(null);
sourceWizards.GAUSSDB=({getWizard,$,t,bridge,renderWizardSourceVersion,syncWizardChooser,
 wizardSelectionsValid,splitValues,validObject,baseTable,renderSourceScope})=>{
function wizardGaussSource(){return getWizard()?.gaussSource?.result;}
function gaussProvisionKey(){
 const f=$('create-form').elements,source=getWizard()?.slots.get('source')?.definition,probe=wizardGaussSource();
 return JSON.stringify([source?.id,source?.revision,probe?.topology,f.pgDatabase.value,f.gaussSourceProfile.value]);
}
function wizardGaussProvision(){
 const operation=getWizard()?.gaussProvision;
 return operation?.key===gaussProvisionKey()?operation:null;
}
async function provisionGaussSlot(){
 const state=getWizard(), source=state?.slots.get('source')?.definition, observed=wizardGaussSource();
 const f=$('create-form').elements;
 if(!source||!observed?.incremental||f.gaussSourceProfile.value==='SNAPSHOT'||observed.loading)return;
 const key=gaussProvisionKey();
 const operation=wizardGaussProvision()||{key,requestId:bridge.requestId()};
 if(operation.busy||operation.ready)return;
 operation.busy=true;
 operation.issue=null;
 operation.slot='rm_'+operation.requestId.slice(3);
 state.gaussProvision=operation;
 const update=()=>f.sourceType.form.dispatchEvent(new Event('wizard-gauss-provision'));
 update();
 try{
  const response=await bridge.resourceApi('/connections/'+encodeURIComponent(source.id)+'/gauss-replication-slot',{
   method:'POST',headers:{'Content-Type':'application/json'},
   body:JSON.stringify({expectedRevision:source.revision,requestId:operation.requestId,
    database:f.pgDatabase.value,topology:observed.topology,mode:f.gaussSourceProfile.value})
  });
  if(getWizard()!==state||wizardGaussProvision()!==operation)return;
  operation.issue=response.issue;
  if(response.csn||response.lsn){
   const probe=wizardGaussSource();
   probe.slots=[{name:response.slot,...(response.csn?{csn:response.csn}:{lsn:response.lsn})},
    ...(probe.slots||[]).filter(slot=>slot.name!==response.slot)];
   if(probe.slotProblems)delete probe.slotProblems[response.slot];
   operation.ready=true;
   f.gaussStartSlot.value=response.slot;
   f.gaussStartSlot.dispatchEvent(new Event('input'));
   f.gaussDedicatedSlot.checked=true;
  }else if(response.issue==='GAUSSDB_SLOT_CREATE_CANDIDATE_AVAILABLE')loadWizardGaussSource(true);
 }catch(error){
  if(getWizard()===state&&wizardGaussProvision()===operation)
   operation.issue=error.code||'GAUSSDB_SLOT_CREATE_UNCONFIRMED';
 }finally{
  operation.busy=false;
  if(getWizard()===state&&wizardGaussProvision()===operation)update();
 }
}
function loadWizardGaussSource(retry=false){
 const state=getWizard(),slot=state?.slots.get('source'),definition=slot?.definition,f=$('create-form').elements;
 if(slot?.product!=='GAUSSDB'||!definition){if(state)state.gaussSource=null;return;}
 const key=definition.id+'/'+definition.revision;
 if(state.gaussSource?.key===key&&!retry)return;
 if(state.gaussSource?.key!==key){
  f.gaussStartSlot.value='';f.gaussStartLsn.value='';f.gaussReplicationPort.value='';f.gaussDedicatedSlot.checked=false;
  state.gaussScope=null;
  f.gaussSourceProfile.value='SNAPSHOT';
 }
 const request={key,result:{loading:true}};
 state.gaussSource=request;
 const current=()=>getWizard()===state&&state.gaussSource===request&&state.slots.get('source')?.definition===definition;
 const update=()=>{if(current())$('create-form').dispatchEvent(new Event('wizard-gauss-probe'));};
 update();
 void bridge.resourceApi('/connections/'+encodeURIComponent(definition.id)+'/gauss-source-options',{
  method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({expectedRevision:definition.revision})
 }).then(result=>{
  if(!current())return;
  if(result.revision!==definition.revision){request.result={error:'CONNECTION_REVISION_CHANGED'};update();return;}
  request.result=result;
  if(!f.pgDatabase.value&&result.database)f.pgDatabase.value=result.database;
  if(!result.snapshot&&result.incremental&&f.gaussSourceProfile.value==='SNAPSHOT')f.gaussSourceProfile.value='INCREMENTAL';
  if(!f.gaussStartSlot.value&&result.slots?.length===1&&!result.moreSlots)f.gaussStartSlot.value=result.slots[0].name;
  renderWizardSourceVersion();
  syncWizardChooser(slot);
  update();
 }).catch(error=>{
  if(current()){request.result={error:error.code||'CONNECTION_PROBE_FAILED'};update();}
 });
}
function gaussBulkSource(){
 const f=$('create-form').elements;
 return f.sourceType.value==='GAUSSDB'&&(f.sourceScope.value==='DATABASE'
  ||f.sourceScope.value==='NAMESPACE'&&f.gaussSourceProfile.value!=='SNAPSHOT');
}
function gaussScopeKey(){
 const f=$('create-form').elements;
 return JSON.stringify([f.sourceScope.value,f.pgDatabase.value,f.sourceScope.value==='DATABASE'?'':f.pgSchemas.value]);
}
async function expandGaussScope(){
 const state=getWizard(),slot=state?.slots.get('source'),definition=slot?.definition,f=$('create-form').elements;
 if(!gaussBulkSource()||!slot||!wizardSelectionsValid('SOURCE'))return false;
 const key=gaussScopeKey();
 if(state.gaussScope?.key===key)return true;
 const request={key};
 state.gaussScope=request;
 const current=()=>getWizard()===state&&state.gaussScope===request&&slot.definition===definition
  &&key===gaussScopeKey()&&gaussBulkSource()&&$('create-dialog').open;
 const fetchPages=async kind=>{
  const entries=[],cursors=new Set();
  const params=new URLSearchParams({role:'SOURCE',catalog:f.pgDatabase.value.trim(),revision:definition.revision,limit:'50',businessOnly:'true'});
  if(kind)params.set('schema',kind);
  do{
   const page=await bridge.resourceApi('/connections/'+encodeURIComponent(definition.id)+'/browse?'+params);
   if(!current())return [];
   if(page.revision!==definition.revision||page.kind!==(kind?'TABLE':'SCHEMA'))throw new Error(t('gaussScopeEmpty'));
   entries.push(...page.items);
   if(!page.next)break;
   if(cursors.has(page.next))throw new Error(t('gaussScopePageInvalid'));
   cursors.add(page.next);params.set('after',page.next);
  }while(current());
  return entries;
 };
 try{
  const database=f.sourceScope.value==='DATABASE';
  const schemas=database?(await fetchPages(null)).map(item=>item.name):splitValues(f.pgSchemas,',');
  const tables=new Map();
  for(const schema of schemas){
   if(!current())return false;
   if(!validObject(schema)||schema.includes(','))throw new Error(t('gaussScopeInvalidNames'));
   const names=(await fetchPages(schema)).filter(baseTable).map(item=>item.name);
   if(names.length)tables.set(schema,names);
   else if(!database)throw new Error(t('gaussScopeEmpty')+' '+schema);
  }
  if(!current())return false;
  if(!tables.size)throw new Error(t('gaussScopeEmpty'));
  if(database)f.pgSchemas.value=[...tables.keys()].join(', ');
  request.tables=Object.fromEntries(tables);
  renderSourceScope();
  return true;
 }finally{if(state.gaussScope===request&&!request.tables)state.gaussScope=null;}
}
function scopeChanged(){
 const state=getWizard();
 if(!state)return;
 const f=$('create-form').elements;
 if(state.gaussScope?.tables&&f.sourceScope.value!=='DATABASE'&&JSON.parse(state.gaussScope.key)[0]==='DATABASE')
  f.pgSchemas.value=f.sourceScope.value==='TABLES'?[...new Set(state.sourceTables.map(entry=>entry.scope.schema))].join(', '):'';
 state.gaussScope=null;
}
function checkWizardSource(){
 const slot=getWizard()?.slots.get('source');
 if(slot?.product==='GAUSSDB'&&slot.definition){
  if(wizardGaussSource()?.error)loadWizardGaussSource(true);
  window.RivomeshConnectionReadiness?.open(slot.definition,'SOURCE');
 }
}

function selectedTables(){
 const resolved=getWizard()?.gaussScope;
 return resolved?.key===gaussScopeKey()?resolved.tables||null:null;
}
function scopeSummary(tables){
 return tables?t('gaussScopeTableCount')+' · '+Object.values(tables).reduce((total,names)=>total+names.length,0):t('gaussScopeResolve');
}
function updateReadiness(source){
 $('wizard-check-gauss-source').disabled=source?.product!=='GAUSSDB'||!source.definition;
}
return {probe:wizardGaussSource,connectionChanged:loadWizardGaussSource,provisionState:wizardGaussProvision,
 provision:provisionGaussSlot,expandScope:expandGaussScope,bulkScope:gaussBulkSource,selectedTables,scopeSummary,
 scopeChanged,updateReadiness,check:checkWizardSource,databasePickerOnly:()=>$('create-form').elements.sourceScope.value==='DATABASE'};
};
})();

(window.RivomeshRelationalText??=Object.create(null)).gaussdb={
 "zh": {
  "gaussSchemaDriftTitle": "GaussDB 结构差异",
  "gaussDdlReview": "审阅 GaussDB DDL",
  "gaussDdlApply": "应用已审阅 DDL",
  "gaussDdlPolicy": "GaussDB 结构变更处理",
  "gaussDdlPolicyAuto": "自动同步并继续",
  "gaussDdlPolicyReview": "暂停并等待审阅",
  "gaussDdlPolicyHelp": "默认自动重放已验证的 DDL。无法验证的事务会保留原断点。",
  "gaussDdlBatchTitle": "同一事务内的列变更",
  "gaussDdlSetDefault": "设置默认值",
  "gaussDdlDropDefault": "移除默认值",
  "gaussDdlSetVarchar": "设置列类型为",
  "gaussDdlDropColumn": "删除列",
  "gaussDdlAddColumn": "新增列",
  "gaussDdlAction_COLUMN_RENAME": "列改名",
  "gaussDdlAction_COLUMN_COMMENT": "同步列注释",
  "gaussDdlAction_COLUMN_SET_NOT_NULL": "设为非空",
  "gaussDdlAction_COLUMN_DROP_NOT_NULL": "允许空值",
  "gaussDdlAction_TABLE_COMMENT": "同步表注释",
  "gaussDdlAction_TABLE_TRUNCATE": "清空表",
  "gaussDdlAction_TABLE_RENAME": "表改名",
  "gaussDdlAction_TABLE_DROP": "删除表",
  "gaussDdlAction_INDEX_CREATE": "新增索引",
  "gaussDdlAction_INDEX_DROP": "删除索引",
  "gaussDdlAction_INDEX_RENAME": "索引改名",
  "gaussDdlAction_INDEX_REBUILD": "重建索引",
  "GAUSSDB_DDL_DROP_COLUMN_DEPENDENCY_UNSUPPORTED": "待删除列涉及键、索引、约束或其他依赖，当前档案无法自动重放。请核对源端记录和目标端依赖。",
  "GAUSSDB_DDL_COLUMN_RENAME_DEPENDENCY_UNSUPPORTED": "待改名列涉及键、索引、约束或其他依赖。已保留原断点。",
  "GAUSSDB_DDL_COLUMN_NULLABILITY_UNSUPPORTED": "待修改列属于身份键或生成列，已保留原断点。",
  "GAUSSDB_DDL_INDEX_NOT_TRACKED": "任务日志中缺少这个索引的原始定义。已保留原断点，请核对源索引和目标映射。",
  "GAUSSDB_DDL_TABLE_RENAME_SCOPE_CONFLICT": "新表名与任务里已记录的表发生冲突。请核对源端名称和目标映射。",
  "GAUSSDB_DDL_TABLE_CREATE_BASELINE_REQUIRED": "检测到新建或重建表。接入需要核对原提交处的表结构和初始数据，已保留原断点。",
  "GAUSSDB_DDL_DEFAULT_TYPE_UNSUPPORTED": "当前只能重放普通整数列的常量默认值变更。请核对列类型和整数范围。",
  "GAUSSDB_DDL_VARCHAR_WIDENING_UNSUPPORTED": "仅支持普通 VARCHAR 列保持原长度或扩宽。请核对日志记录的列类型、原长度及变更后的长度。",
  "gaussDdlBoundary": "断点处的 GaussDB 结构变更",
  "gaussDdlStatements": "DDL 条目",
  "gaussDdlMixed": "同时包含行变更",
  "GAUSSDB_SOURCE_PROBE_DEFERRED": "已读取任务日志，尚未连接源库。可直接审阅 DDL，或单独核对原断点和当前目录。",
  "gaussLiveProbe": "核对源位置和结构差异",
  "gaussReviewRunning": "正在从原断点核对 DDL、行变更及目标结构",
  "gaussIntervalProof": "两路事务 ID 不同。已从原断点分别复读并核对下一笔事务边界，未发现订阅行变更。仅允许手动确认。",
  "gaussDropWarning": "删除列将永久删除该列的所有值。请先确认备份和变更范围。",
  "gaussStartupReview": "审阅范围仅含全量快照前已批准的启动记录及本次结构变更。应用后仍保留历史风险记录，需另行比对源目标数据。",
  "gaussCnReviewDeferred": "可在诊断记录中查看 Worker 捕获的 DDL。审阅方案时会从断点重读结构和行变更，每轮连续 180 秒未观察到同一 DN 的 WAL 读取位置推进就超时，手动审阅单轮最多 15 分钟，自动审阅单轮最多 45 分钟。事务 ID 不同时，支持复核的变更会再读取两次以核对下一笔事务边界。仅订阅范围外的纯注释事务可在复核通过后自动继续。",
  "GAUSSDB_DDL_SOURCE_DDL_UNAVAILABLE": "未能在原断点后读取预期的结构变更，已保留断点。请核对诊断记录。",
  "gaussDdlBoundaryUnavailable": "当前无法从原断点重读 DDL。可下载诊断日志查看 Worker 记录。",
  "gaussDdlConfirm": "批准目标迁移并更新已验证的断点，随后手动恢复任务。",
  "gaussDdlBackfill": "核对的回填行数",
  "gaussDdlFormerConstraint": "已核实目标没有需要删除的旧约束",
  "gaussDdlPending": "迁移已开始，可重新提交本计划以完成迁移。",
  "GAUSSDB_DDL_REQUIRES_PLAN": "检测到 GaussDB 结构变更。可在采集恢复查看事务和校验结果。",
  "GAUSSDB_DDL_BOUNDARY_CHANGED": "重读的事务边界或摘要与已处理的 DDL 不符。已保留源端确认位点。请核对原始日志与复制槽，修复后从原断点恢复，无需重复应用 DDL。",
  "GAUSSDB_DDL_STREAM_PROFILE_UNSUPPORTED": "检测到分布式 GaussDB 结构变更，原采集位点已保留。当前采集路径尚未支持 DDL 重放，可在诊断记录查看提交位点和 DDL 类型。",
  "GAUSSDB_DDL_SOURCE_EXCLUSION": "当前订阅有采集排除记录。即使待应用为零，也无法证明结构变更前的数据完整。如记录均在全量快照前已获批准，可手动审阅支持的非破坏性 DDL。请另行核对源目标数据。",
  "GAUSSDB_DDL_MIGRATION_PENDING": "目标结构迁移尚未完成。可在诊断记录查看重试结果。",
  "GAUSSDB_DDL_MIGRATION_APPLIED": "已应用 GaussDB DDL。请检查目标后恢复任务。",
  "GAUSSDB_DDL_APPROVAL_REQUIRED": "本次结构变更需要人工审批。请审阅 DDL，核对目标和变更内容后再应用。",
  "GAUSSDB_DDL_BATCH_UNSUPPORTED": "当前日志中的 DDL 组合超出支持范围，请核对原始事务。",
  "GAUSSDB_DDL_BACKFILL_UNVERIFIED": "源端和目标端的回填值无法核对一致，请检查缺失、重复和非 ASCII 的编码。",
  "GAUSSDB_DDL_TARGET_CONSTRAINT_REVIEW_REQUIRED": "目标存在旧名称或旧列上的唯一约束，需要单独核对。",
  "GAUSSDB_DDL_SOURCE_CUT_CHANGED": "源端复制槽、目录或待重放事务发生变化，请重新核对。",
  "gaussProofDuration": "已等待",
  "gaussProofAdvances": "检测到 WAL 读取位置推进的采样次数",
  "GAUSSDB_DDL_PROOF_TIMEOUT": "读取原断点处的事务超时，已保留断点。",
  "GAUSSDB_DDL_ROW_XID_MISMATCH": "提交位置相同，但结构变更与行变更的事务 ID 不一致。已保留断点。请手动审阅 DDL，若无法核实事务边界，请下载诊断记录。",
  "GAUSSDB_DDL_ROW_STREAM_UNVERIFIED": "关闭 DDL 输出后，无法确认同一提交位置的行变更，已保留断点。",
  "GAUSSDB_DDL_DELIVERY_NOT_DRAINED": "目标尚未确认变更前的事务，已保留结构变更前的断点。",
  "GAUSSDB_CDC_SLOT_IN_USE": "检查时复制槽正在使用。采集、审阅和释放连接期间可能短暂占用。请等待当前操作结束后重新核对，持续占用时再排查其他任务或客户端。",
  "GAUSSDB_CDC_SLOT_MISSING": "当前数据库找不到配置的专用复制槽。核对数据库、节点和槽名称。",
  "GAUSSDB_CDC_CN_SLOT_INVALID": "协调节点返回的复制槽与采集配置不匹配。核对槽类型、所在数据库和 CSN。",
  "GAUSSDB_CDC_CN_SLOT_MISSING": "当前库未找到指定 CSN 槽。请让 DBA 在 CN 上确认槽名和输出顺序。",
  "GAUSSDB_CDC_CSN_ORDER_INVALID": "协调节点返回了重叠的事务或未递增的 CSN。已停止采集，请在诊断记录中核对前后 CSN 和事务边界。请勿跳过事务或重建复制槽。",
  "GAUSSDB_CDC_COMMIT_CSN_MISMATCH": "协调节点的提交位置与事务 CSN 不符，已停止采集。",
  "GAUSSDB_CDC_CN_STALLED": "主 DN 复制槽持续不活跃，所有分片的日志位置均未推进。正在从持久断点重连。",
  "GAUSSDB_CDC_CN_DISCONNECTED": "与协调节点的复制连接已中断。检查 CN 状态和执行节点的网络。",
  "GAUSSDB_CDC_TRANSACTION_INVALID": "GaussDB 解码日志中的事务边界或事务 ID 不匹配。请保留专用槽及当前位点，并检查采集恢复诊断。",
  "GAUSSDB_SQL_DECODING": "GaussDB SQL 逻辑解码未能完整读取该事务。保留源日志和当前位点，检查解码格式后再恢复。",
  "GAUSSDB_CDC_DURABLE_BOUNDARY_MISSING": "专用槽无法读到持久日志所记录的事务边界。请核对槽的保留范围和任务日志。",
  "gaussCnRecoveryOptions": "GaussDB 恢复方式",
  "gaussCnRecoveryNeedsWire": "CN 复制连接还未通过。请先修复复制端口或认证，再重新核对。",
  "gaussCnRecoveryNoNewCsn": "当前没有核验出可继续的更晚 CSN。可检查原位点或准备新的全量基线。",
  "gaussCnUseNewCsn": "对齐到新 CSN，仅继续增量",
  "gaussCnVerifiedCsnImpact": "沿用已有全量基线，从已核验的新 CSN 继续增量。原位点到新位点之间的变更将被跳过，目标可能缺少这些变更。任务会保存缺口及确认记录。",
  "gaussCnRebuild": "从新全量基线重新同步",
  "gaussCnRebuildHelp": "使用新专用槽和经核对的初始 CSN，将全部所选数据重新同步到空目标 Schema，再从新快照的 CSN 继续增量。",
  "gaussCnRebuildProfile": "此向导支持使用已保存连接、普通 PostgreSQL 表映射及本地日志的分布式 GaussDB 任务。其他配置可使用新建任务向导建立全量基线。",
  "gaussCnRebuildTaskName": "新任务名称",
  "gaussCnRebuildNewTarget": "使用新的空目标 Schema",
  "gaussCnRebuildSlotSql": "创建新源槽的 SQL",
  "gaussCnRebuildInvalid": "请输入不同的新任务名、新复制槽名和已核对的十进制 CSN。",
  "gaussCnRebuildVerify": "预检全量重建",
  "gaussCnRebuildCreate": "创建恢复任务",
  "gaussCnRebuildKeyless": "新任务启动后需要重新确认无主键表的复制身份。可在恢复页审核，或让 DBA 设置合适的复制身份后重试。",
  "gaussCnGapAction": "使用最新确认 CSN 并继续",
  "gaussKeylessAlter": "建议由 DBA 执行的 ALTER TABLE",
  "gaussKeylessAlterRisk": "设置 FULL 后，后续 UPDATE 和 DELETE 会记录完整旧行，可能增加源端 WAL 和槽位空间占用。已写入的日志不会补记旧行。已有同步缺口时，需要重新建立一致的全量基线。",
  "gaussKeylessAction": "接受复制标识风险并继续",
  "gaussKeylessReviewAction": "审核通过",
  "gaussKeylessTitle": "确认无主键表的复制标识风险",
  "gaussKeylessConfirm": "接受风险并继续同步",
  "gaussKeylessTables": "受影响的源表",
  "gaussKeylessImpact": "列出的表会进行全量快照，后续按正常流程同步新增、更新和删除。源库可能漏报更新或删除，目标结果可能不一致。如果收到的事件缺少可用于定位行的完整旧值，任务会保留断点并报错。确认对当前同步基线持续生效。",
  "gaussKeylessAgreement": "我了解源库可能漏报变更，接受目标结果可能不一致，并允许继续同步。",
  "gaussKeylessActive": "已接受这些表的复制标识风险。同步照常处理收到的变更，目标结果可能不一致。",
  "GAUSSDB_CDC_KEYLESS_IDENTITY_RISK_ACCEPTED": "已记录无主键表的复制标识风险，任务将尝试继续。",
  "GAUSSDB_CDC_KEYLESS_REVIEW_STALE": "任务状态或受影响表已变化。请重新检查采集恢复。",
  "gaussCnGapTitle": "确认跳过缺失的 GaussDB 日志",
  "gaussCnGapImpact": "将从各主 DN 当前最大的已确认 CSN 继续。原位点到新位点之间的变更可能漏同步，目标数据可能不一致。任务会保存缺口和确认记录。",
  "gaussCnGapAgreement": "我了解可能漏同步，接受该 CSN 区间的缺口并继续此任务。",
  "gaussCnGapReplication": "CN 复制连接尚未验证通过。提交后任务会尝试继续，复制端口的认证或网络问题仍需要修复。",
  "GAUSSDB_CDC_CN_GAP_SKIPPED": "已记录 GaussDB 采集缺口，任务将尝试从新位点继续。",
  "GAUSSDB_CDC_CN_GAP_REVIEW_STALE": "主 DN 槽位或确认位点已经变化。请重新检查采集恢复并确认最新位点。",
  "GAUSSDB_CDC_CN_GAP_SKIP_UNAVAILABLE": "当前任务无法确认分布式 GaussDB 的采集缺口。",
  "gaussCaptureTimeouts": "逻辑槽超时",
  "gaussCaptureQueryTimeout": "逻辑槽查询超时（秒）",
  "gaussCaptureSocketTimeout": "JDBC 读取超时（秒）",
  "gaussCaptureTimeoutHelp": "逻辑槽查询超时用于读取日志和确认位点。留空使用 15 秒和 30 秒。JDBC 读取超时须大于逻辑槽查询超时。",
  "GAUSSDB_CDC_CAPTURE_TIMEOUT_INVALID": "请输入正整数秒数，并让 JDBC 读取超时大于逻辑槽查询超时。此设置适用于使用 SQL 读取的 LSN 复制槽。",
  "GAUSSDB_CDC_SLOT_READ_INTERRUPTED": "GaussDB 逻辑槽读取查询被取消。Worker 会从持久断点重试。若反复发生，请核对任务的逻辑槽查询超时。",
  "GAUSSDB_CDC_SLOT_ACK_INTERRUPTED": "GaussDB 逻辑槽确认位点的操作被取消。Worker 会从持久断点核对槽位并重试。若反复发生，请核对任务的逻辑槽查询超时。",
  "GAUSSDB_CDC_SNAPSHOT_BEFORE_SLOT": "当前全量快照的可见位点早于任务要求的初始 CSN。继续会漏掉快照与增量起点之间的变更。",
  "GAUSSDB_CDC_SNAPSHOT_CSN_UNPROVEN": "无法证明 CN 快照的完整 CSN。请让 DBA 使用任务账号核对 gs_get_kernel_info() 和 get_gtm_lite_status() 能否返回有效的 CSN 范围。",
  "GAUSSDB_CDC_SNAPSHOT_CSN_UNAVAILABLE": "CN 未能返回可用的快照 CSN。请核对当前库及采集账号能否执行 pg_export_snapshot_and_csn()。",
  "GAUSSDB_CDC_SNAPSHOT_CSN_VERIFIED": "新的只读一致性快照已覆盖任务初始 CSN。主 DN 槽位和复制连接的结果见下方。",
  "GAUSSDB_CDC_CN_PRIMARY_SLOTS_COVER_START": "各主 DN 槽位均覆盖原起点。全量完成后会从一致性快照的 CSN 继续增量。",
  "gaussReplicationAccessGuide": "华为云官方文档 · GaussDB 复制连接访问规则",
  "gaussReplicationHbaExample": "gs_hba.conf 配置示例",
  "gaussReplicationHbaExampleHelp": "请 DBA 核对该 CN 上的规则顺序、采集账号和服务端看到的 Worker 来源地址。IPv4 单地址使用 /32，IPv6 单地址使用 /128。",
  "gaussCnDnPermissionTitle": "GaussDB 主 DN 槽位核对受阻",
  "gaussCnDnPermissionHelp": "用任务绑定的源端账号连接同一个 CN 和数据库，执行下方只读 SQL。当 enable_nonsysadmin_execute_direct 为 off 时，请 DBA 核对该账号的 MONADMIN 权限。",
  "gaussDnRiskAction": "跳过核对并继续",
  "gaussDnRiskTitle": "确认在主 DN 槽位未核对时继续增量",
  "gaussDnRiskHelp": "当前账号权限不足，无法确认每个主 DN 的槽位和日志保留范围。从当前位点继续可能漏同步部分分片的事务，系统可能无法发现这些缺口。",
  "gaussDnRiskAck": "我了解可能漏同步，仍要继续此任务",
  "gaussDnRiskActive": "已接受主 DN 槽位未核对的风险。若核对仍因权限不足，任务会继续尝试增量，同步结果可能有缺口。",
  "GAUSSDB_CDC_CN_DN_RISK_ACCEPTED": "已记录风险确认，Worker 将尝试继续增量。",
  "GAUSSDB_CDC_CN_DN_RISK_SCOPE_CHANGED": "任务或失败记录已变化，请刷新后核对最新状态。",
  "GAUSSDB_CDC_CN_DN_RISK_CONFIRMATION_REQUIRED": "请明确确认这个任务的漏同步风险。",
  "GAUSSDB_CDC_CN_DN_CHECK_UNSUPPORTED": "当前 GaussDB 不支持此主 DN 核对命令。请 DBA 核对版本和 CN 端点。",
  "GAUSSDB_CDC_CN_REPLICATION_CONNECTION_UNAVAILABLE": "执行节点无法连接 CN 复制端口。核对任务配置的复制端口以及代理映射和防火墙。未配置时，RivoMesh 使用 CN SQL 端口加 1。",
  "GAUSSDB_CDC_CN_REPLICATION_HBA_MISSING": "CN 没有匹配此连接的复制访问规则。请 DBA 在 gs_hba.conf 中核对采集账号、Worker 实际来源地址和 SSL 要求。",
  "gaussRepairSource": "修复源端连接",
  "gaussRepairAdmin": "请联系连接管理员为此任务换绑同一源库的采集账号。",
  "gaussLsnSlotFaultTitle": "GaussDB 复制槽与采集模式不匹配",
  "gaussLsnSlotCheckSql": "查看只读槽位核对 SQL",
  "gaussLsnSlotCheckSameLogin": "请用任务的源端账号连接同一个主节点和数据库执行。核对插件、槽类型、数据库归属、占用状态和确认位点。",
  "gaussConfiguredLsnSlot": "任务配置的数据库、专用复制槽和起点 LSN",
  "GAUSSDB_CDC_SLOT_REQUIRES_LSN": "选中的复制槽按 CSN 解码。请让 DBA 为此任务准备输出顺序为 0 的空闲 LSN 槽，并使用新槽的 confirmed_flush 作为初始 LSN。restart_lsn 只表示 WAL 保留起点。",
  "GAUSSDB_CDC_SLOT_PROFILE_MISMATCH": "请确认复制槽是当前数据库的本地 mppdb_decoding 逻辑槽。LSN 采集要求 confirmed_csn 为 0 或空，初始 LSN 使用 confirmed_flush。",
  "GAUSSDB_CDC_INITIAL_SLOT_READY": "已核对配置的复制槽和初始 LSN。任务尚未写入采集位点。",
  "gaussDnReplicationAuthTitle": "GaussDB CN 到主 DN 复制认证失败",
  "gaussDnReplicationAuthHelp": "请 DBA 核对主 DN 的内部复制访问规则、规则顺序和 CN 实际来源地址。GaussDB 要求此链路使用集群配置的 trust 或 GSS 认证。修正后从原断点恢复。",
  "gaussDnReplicationAuthGuide": "华为云官方文档 · 分布式 GaussDB 的 CN 到 DN 复制配置",
  "gaussCnHbaHeading": "CN 的 gs_hba.conf · Worker 到 CN",
  "gaussCnHbaCidr": "CN 实际看到的 Worker 来源 IPv4 地址段",
  "gaussDnHbaHeading": "DN 的 gs_hba.conf · CN 到主 DN",
  "gaussDnHbaCidr": "DN 实际看到的 CN 来源 IPv4 地址段",
  "gaussDnHbaCidrInvalid": "请输入有效的 IPv4 CIDR。",
  "gaussDnHbaOrder": "将指定账号和 CN 网段的规则放在能匹配该网段的通用 sha256 复制规则前面。trust 允许该网段中的主机免密码使用此复制账号，请确认实际来源范围。由 DBA 重载配置后从原断点恢复。",
  "gaussDnReplicationEndpoint": "主 DN 复制端点",
  "GAUSSDB_CDC_CN_DN_REPLICATION_AUTH_REQUIRED": "GaussDB 拒绝了 CN 到主 DN 的内部复制认证。",
  "GAUSS_LEGACY_TARGET_LAYOUT_MIXED": "目标存在两套回执名称。请保持任务停止并核对原有回执。",
  "GAUSS_LEGACY_TARGET_LAYOUT_OBJECT_INVALID": "回执保留位置的对象类型、主键或存储布局不合格。",
  "GAUSS_LEGACY_TARGET_LAYOUT_INCOMPLETE": "已有任务的回执或归属不完整。请检查原目标库及其备份。",
  "GAUSS_LEGACY_TARGET_LAYOUT_CHANGED": "目标端点或回执对象已变化。请重新核对原任务配置和断点。",
  "GAUSS_LEGACY_TARGET_IDENTITY_REQUIRED": "旧回执未匹配当前任务及订阅。新任务请使用独立目标命名空间。",
  "GAUSS_LEGACY_TARGET_ENGINE_UNSUPPORTED": "该端点未通过旧 GAUSS 档案支持的引擎检查。请核对连接产品。",
  "GAUSS_LEGACY_TARGET_TOPOLOGY_UNCONFIRMED": "该端点未通过旧 GAUSS 档案的单机身份检查。请核对实际部署。",
  "gaussLsnGuideTitle": "LSN 槽核对 SQL",
  "gaussLsnGuideHelp": "用任务源端账号在选中的数据库运行此只读查询。空闲 LSN 槽的 confirmed_csn 为 0 或空，起点填 confirmed_flush。",
  "gaussLsnPositionHelp": "填写专用 LSN 槽的 confirmed_flush，格式如 0/16B6E40。",
  "gaussLsnSlotVerified": "已读取当前槽的确认 LSN {lsn}。",
  "gaussSlotNotFound": "当前数据库的可见槽目录未找到这个名称。请核对槽名、数据库和 mppdb_decoding 插件。",
  "gaussSlotPartialInventory": "目录仅展示部分槽。请运行核对 SQL 确认所需的专用槽。",
  "gaussProbeAuth": "源端账号登录被拒绝。请在「连接」核对源端凭据后重新探测。",
  "gaussProbeNetwork": "执行节点无法连接源库。请检查地址、端口和网络。",
  "gaussProbeRevision": "连接已更新。请重新选择最新的连接修订后探测。",
  "gaussProbeRole": "此连接未配置源端用途。请启用源端并保存凭据。",
  "GAUSSDB_SLOT_PROBE_CN_SETTINGS_UNAVAILABLE": "无法读取 CN 的 GTM 和逻辑解码设置。请让 DBA 核对当前连接及参数可读性。",
  "GAUSSDB_REPLICATION_ATTRIBUTE_MISSING": "源端账号缺少 REPLICATION 属性或等效权限。槽目录读取、建槽和日志采集需分别核对。",
  "GAUSSDB_SLOT_PROBE_PROFILE_UNSUPPORTED": "当前实例或拓扑没有可用的增量槽探测档案。请核对连接的节点和内核版本。",
  "GAUSSDB_SLOT_PROBE_PRIMARY_REQUIRED": "当前连接未确认是可写主库。请切换到主库或可写 CN。",
  "GAUSSDB_SLOT_PROBE_UTF8_REQUIRED": "当前增量档案支持 UTF8。分布式还支持按 UTF8 校验的 SQL_ASCII。",
  "gaussSqlAsciiInfo": "SQL_ASCII 库的源端文本按 UTF8 校验。",
  "GAUSSDB_CDC_CLIENT_UTF8_REQUIRED": "SQL_ASCII 源需要 UTF8 客户端编码。请检查连接中的 characterEncoding 设置。",
  "GAUSSDB_CDC_SOURCE_TEXT_NOT_UTF8": "源端文本包含无法按 UTF8 解码的字节。请保留复制槽和持久断点，核对源数据编码。",
  "GAUSSDB_SLOT_PROBE_CENTRALIZED_B_REQUIRED": "集中式增量档案要求 B 兼容模式。请核对当前数据库的兼容模式。",
  "GAUSSDB_SLOT_PROBE_COMPATIBILITY_UNSUPPORTED": "当前数据库的兼容模式超出分布式增量档案支持范围。",
  "GAUSSDB_SLOT_PROBE_KERNEL_UNSUPPORTED": "当前内核版本超出已适配的增量档案范围。请在「检查源端条件」核对版本。",
  "GAUSSDB_SLOT_PROBE_LOGICAL_WAL_REQUIRED": "当前 wal_level 未设为 logical。请让 DBA 检查逻辑解码配置。",
  "GAUSSDB_SLOT_PROBE_FOUND_CSN": "目录中找到 CSN 槽。当前接入需要空闲 LSN 槽，请让 DBA 准备专用槽并核对 confirmed_flush。",
  "GAUSSDB_SLOT_PROBE_FOUND_LSN": "目录中找到 LSN 槽。CN 集群增量需要空闲 CSN 槽，请让 DBA 核对建槽时的输出顺序 1。",
  "GAUSSDB_SLOT_PROBE_ACTIVE": "所需类型的槽正在被会话使用。请核对槽的归属，使用此任务专用的空闲槽。",
  "GAUSSDB_SLOT_PROBE_POSITION_UNAVAILABLE": "槽的确认位点或 WAL 保留起点缺失。请让 DBA 核对槽是否已就绪。",
  "GAUSSDB_SLOT_PROBE_CSN_MISMATCH": "探测到的 CSN 不一致。请逐一核对 CN 和各主 DN 的同名槽，确认起点后再继续。",
  "GAUSSDB_SLOT_PROBE_CATALOG_DENIED": "源端账号无权读取逻辑复制槽目录。请用同一账号运行核对 SQL，交由 DBA 检查授权。",
  "GAUSSDB_SLOT_PROBE_CATALOG_UNSUPPORTED": "当前内核的槽目录函数或返回字段与向导探测要求不兼容。请核对内核版本与档案。",
  "GAUSSDB_SLOT_PROBE_DN_UNSUPPORTED": "当前 CN 拒绝了跨 DN 查询方式。请 DBA 核对 EXECUTE DIRECT 支持情况和限制。",
  "GAUSSDB_SLOT_PROBE_DN_UNAVAILABLE": "从 CN 读取主 DN 槽位时失败。请运行向导 SQL 核对各主 DN 是否可达及槽位是否可读。",
  "GAUSSDB_SLOT_PROBE_TIMEOUT": "槽位探测超时。请检查执行节点到源库的可达性，再点「重新探测」。",
  "gaussScopeDatabase": "整个数据库",
  "gaussScopeSchemas": "所选 Schema",
  "gaussDedicatedSlot": "确认此复制槽仅供本任务使用",
  "gaussPickConnection": "选择源连接后自动识别拓扑及可用同步模式。",
  "gaussDetecting": "正在检查 GaussDB 源端…",
  "gaussProbeAgain": "重新探测",
  "gaussProbeFailed": "无法识别源端拓扑。请检查源端条件并重新探测。",
  "gaussModeUnavailable": "当前源连接不支持所选同步模式。",
  "gaussDetectedCentralized": "已识别集中式 GaussDB。",
  "gaussDetectedStandalone": "已识别单机版 GaussDB，可运行仅全量。",
  "gaussDetectedCoordinator": "已识别分布式协调节点（CN）。集群增量使用 CSN 流（实验）。",
  "gaussReplicationPort": "CN 复制端口（可选）",
  "gaussReplicationPortDefault": "默认 SQL 端口 + 1",
  "gaussStartCsn": "初始 CSN（十进制）",
  "gaussFieldHowTo": "如何获取{field}",
  "gaussFieldSlotQuery": "查询已有槽（只读）",
  "gaussFieldSlotCreate": "创建专用复制槽",
  "gaussFieldCheckLsn": "核对新槽并获取起点 LSN（只读）",
  "gaussFieldCheckCsn": "核对各主 DN 的槽并获取初始 CSN（只读）",
  "gaussSlotProvision": "自动创建并填充",
  "gaussSlotManual": "查看手动建槽 SQL",
  "gaussSlotProvisionHelp": "当前没有已核对的空闲槽。可使用此源账号创建任务专用槽。",
  "gaussSlotProvisionBusy": "正在创建并核对复制槽 {slot}…",
  "gaussSlotProvisionError": "自动创建或核对复制槽 {slot} 失败。",
  "gaussSlotProvisionReady": "已创建并核对专用槽 {slot}，已填入起点。",
  "gaussSlotProvisionWait": "请等待复制槽创建和核对完成。",
  "GAUSSDB_SLOT_CREATE_PERMISSION_DENIED": "当前源账号没有建槽权限。请让有 SYSADMIN、REPLICATION 或继承 gs_role_replication 权限的账号执行下方建槽 SQL。",
  "GAUSSDB_SLOT_CREATE_SOURCE_CHANGED": "数据库或拓扑与探测结果不一致。请选择连接实际指向的源库后重新探测。",
  "GAUSSDB_SLOT_CREATE_BUSY": "同一源库正在准备复制槽。稍后再次核对同一个槽名。",
  "GAUSSDB_SLOT_CREATE_INVENTORY_INCOMPLETE": "当前探测未覆盖全部槽名。请使用只读 SQL 核对候选槽。",
  "GAUSSDB_SLOT_CREATE_CANDIDATE_AVAILABLE": "重新检查时发现已有空闲候选槽，请确认其用途后选择。",
  "GAUSSDB_SLOT_CREATE_PARTIAL": "该槽已出现在部分主 DN。请 DBA 核对同名槽及归属后再处理。",
  "GAUSSDB_SLOT_CREATE_UNCONFIRMED": "数据库尚未确认结果。先运行下方核对 SQL；重试会检查同一个槽名。",
  "GAUSSDB_SLOT_CREATE_CAPACITY": "实例的复制槽或连接已达到上限。请核对现有槽及 max_replication_slots。",
  "GAUSSDB_SLOT_CREATE_UNSUPPORTED": "源端未提供此建槽接口。请核对内核版本和采集模式。",
  "gaussFieldCreateLsnSlot": "请用有复制权限的账号在当前源数据库的可写主节点执行。将 {slot} 换成本任务的专用槽名，保留输出顺序 0。建槽后重新探测，起点填该槽的 confirmed_flush。",
  "gaussFieldCreateCnSlot": "请用有复制权限的账号在当前源数据库的 CN 上执行。将 {slot} 换成本任务的专用槽名，保留输出顺序 1。建槽后重新探测，初始 CSN 使用各主 DN 核对一致的 confirmed_csn。",
  "gaussFieldCnSlot": "用任务的源端账号连接同一 CN 和数据库，查询并填写专用槽的 slot_name，再核对各主 DN。",
  "gaussFieldLsnSlot": "用任务的源端账号连接所选数据库，填写空闲 LSN 槽的 slot_name。槽需要专用于此任务，active 为 false，confirmed_csn 为 0 或空。",
  "gaussFieldCsn": "CN 上的 confirmed_csn 可以是 NULL。请在同一 CN 和数据库运行下方查询，核对各主 DN。只有每个主 DN 都返回空闲的同名槽、有效的 restart_lsn、且 confirmed_csn 为相同的非零十进制数时，向导才会自动填写该值。",
  "gaussFieldLsnMissing": "confirmed_flush 或 restart_lsn 为 NULL 时，向导会留空。请 DBA 在所连接的源库主节点准备 output_order = 0 的专用 mppdb_decoding 槽，再重新探测。起点使用 confirmed_flush。",
  "gaussCnGuideTitle": "CN 增量配置与核对 SQL",
  "gaussCnGuideConnection": "用任务的源端账号在 DBeaver 或 gsql 连接同一个 CN 和源数据库，逐条执行只读查询。",
  "gaussCnGuideDn": "核对各主 DN 的查询权限",
  "gaussCnGuideDnHelp": "保留外层 EXECUTE DIRECT。正常时每个主 DN 返回一个节点名。",
  "gaussCnGuidePermission": "如果返回权限不足，请把报错和以下参数值交给 DBA 核对。REPLICATION 和 EXECUTE DIRECT 分开授权。",
  "gaussCnGuideSlot": "查询专用逻辑复制槽",
  "gaussCnGuideSlotHelp": "先在 CN 列出当前库的 mppdb_decoding 槽。确认槽专用于此任务，再把实际槽名填到上方。",
  "gaussCnGuideCsn": "CN 的槽记录可能只有占位信息。通过下方 SQL 核对各主 DN。填写槽名后只查该槽，留空则列出当前库的候选槽。首次启动前，每个主 DN 应有一行，active 为 false，confirmed_csn 为相同的非零值。首次配置使用这个十进制值。",
  "gaussCnGuideCreate": "没有专用槽时，由 DBA 创建",
  "gaussCnGuideCreateHelp": "以下语句会创建槽。请 DBA 在源数据库的 CN 上将 rm_orders_cn 换成这次任务的专用槽名，保留输出顺序 1。",
  "gaussCnGuidePort": "确认 CN 复制端口",
  "gaussCnGuidePortHelp": "SHOW port 查看当前 CN 的 SQL 端口。向导留空时，Worker 默认在已保存的连接端口上加 1。",
  "gaussCnGuideDefaultPort": "按当前连接计算的默认复制端口为 {port}。",
  "gaussCnGuideCustomPort": "任务将使用填写的复制端口 {port}。",
  "gaussCnObservedSqlPort": "服务器报告的 SQL 端口为 {port}。",
  "gaussCnGuideWorker": "请 DBA 确认实际开放的复制端口（haPort）。如果经过代理或端口映射，请填写 Worker 实际可达的端口，并从 Worker 所在节点检查连通性。",
  "gaussCnGuideCopy": "复制 SQL",
  "gaussCnGuideCopied": "已复制。",
  "gaussCnGuideCopyFailed": "请选中 SQL 后手动复制。",
  "gaussCnSlotHint": "各主 DN 的初始 CSN 一致时，选择槽会自动带入该值。",
  "gaussCnSlotNone": "未发现空闲候选槽。请让 DBA 在此 CN 上准备 mppdb_decoding 专用槽，输出顺序使用 1。",
  "gaussCnSlotCsnUnverified": "初始 CSN 待核对",
  "gaussCnSlotVerified": "各主 DN 已核对一致，当前槽的初始 CSN 为 {csn}。",
  "gaussCnSlotObserved": "CN 自己返回 {csn}。还需核对各主 DN。",
  "gaussCnPositionHelp": "填此槽在各主 DN 上一致的 confirmed_csn，只填原样的十进制数字。建槽 SQL 里的 1 是输出顺序。",
  "gaussCnPinnedFirstAddress": "CN 增量固定使用已保存连接的第一个地址，读取和复制使用同一个 CN。",
  "GAUSSDB_CDC_CONFIG_INVALID": "请核对源端模式、专用槽名和选中的源表。集中式或直连 DN 增量需要单一地址。",
  "GAUSSDB_CDC_SINGLE_ADDRESS_REQUIRED": "当前采集模式需要单一地址。请使用直接指向该节点的已保存连接。",
  "GAUSSDB_CDC_CN_FIRST_ADDRESS_UNAVAILABLE": "首个地址不可达。请检查 Worker 网络或将可达的 CN 设为连接的第一个地址。仍可使用其他地址读取全量。",
  "gaussCnInputPositionMismatch": "请输入已选槽核对通过的初始 CSN {csn}。",
  "gaussCnSlotNeedsDn": "已找到此槽。请在下方核对各主 DN 的槽位，获得一致的初始 CSN 后再填写。",
  "gaussCnIncrementalHelp": "从专用 CSN 槽读取跨 DN 的事务。请准备有主键的空源表和匹配的 PostgreSQL 空目标表。",
  "gaussCnFullHelp": "在同一 CN 快照中读取所选表，按该快照的 CSN 接续跨 DN 增量。无主键 Astore 表需要 REPLICA IDENTITY FULL。",
  "GAUSSDB_CDC_CSN_INVALID": "请输入复制槽初始 CSN 的非零十进制值。",
  "GAUSSDB_CDC_CN_GTM_LITE_REQUIRED": "CN 强一致解码要求 GTM-lite。",
  "GAUSSDB_CDC_CN_DECODING_DISABLED": "CN 解码已在实例上禁用。请由 DBA 联系华为核对版本和配置。",
  "GAUSSDB_CDC_CN_DN_CHECK_DENIED": "当前账号无法通过 CN 核对各主 DN 的槽位。请让 DBA 提供可执行此只读检查的采集账号。",
  "GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED": "请让 DBA 核对 CN 创建的 CSN 槽是否已覆盖所有主 DN。",
  "GAUSSDB_CDC_SNAPSHOT_CSN_CHANGED": "无法证明所有表使用同一个 CN 快照。任务保存原槽位，等待重新校验。",
  "gaussDetectedDn": "已识别分布式数据节点（DN）。此入口采集当前 DN。整库全量和集群增量请选择 CN。",
  "gaussIncrementalUnavailable": "增量需要受支持的 B/UTF8 主库及逻辑 WAL。请查看源端条件。",
  "gaussSlotReadFailed": "无法读取槽目录。请让 DBA 核对该数据库的专用 LSN 槽，然后填写槽名和起点。",
  "gaussSlotHint": "选择已有空闲槽后自动填入该槽当前确认的 LSN。新任务请使用 DBA 为本任务准备的专用槽。",
  "gaussSlotNone": "当前库没有可用的空闲 LSN 槽。请让 DBA 在此库准备 mppdb_decoding 专用槽。",
  "gaussScopeLoading": "正在读取范围内的表…",
  "gaussScopeInvalidNames": "范围包含无法用于映射的 Schema 名称。请单独选择同步对象。",
  "gaussScopeEmpty": "选中的范围内没有可同步的表。",
  "gaussScopePageInvalid": "目录分页未能完成。请重试读取范围。",
  "gaussScopeTableCount": "已从目录解析的表数",
  "gaussScopeResolve": "继续时从目录读取当前业务表，新建的表需重新配置。",
  "GAUSSDB_SLOT_CATALOG_UNAVAILABLE": "读取逻辑复制槽目录失败。请用任务源端账号运行下方核对 SQL，再重新探测。",
  "gaussSourceProfile": "源端采集模式",
  "gaussCentralizedIncremental": "仅增量 · 集中式 B（实验）",
  "gaussCentralizedFullAndIncremental": "全量和增量 · 集中式 B（实验）",
  "gaussDataNode": "DN 节点名",
  "gaussDistributedIncremental": "仅增量 · 分布式直连 DN（实验）",
  "gaussCentralizedIncrementalHelp": "使用 505.2.1.SPC0800 集中式 B/UTF8 主库。选择空测试表，填写独占逻辑槽及其原始 LSN。",
  "gaussCentralizedFullHelp": "使用集中式 B/UTF8 主库和新建的独占逻辑槽。从创建槽起暂停所选源表的写入，直到首次快照完成。无主键行存表需要完整旧行，Ustore 支持默认复制标识，Astore 需要 REPLICA IDENTITY FULL。",
  "gaussDistributedIncrementalHelp": "每个任务直连一个主 DN，使用该节点独立的 LSN 槽，可选消息目标或已有业务结构的 PostgreSQL。需要集群级采集时请选择 CN。",
  "GAUSSDB_CDC_DIRECT_DN_REQUIRED": "请选择直接连接主 DN 的地址，并填写该 DN 的节点名。协调节点地址用于全量。",
  "GAUSSDB_CDC_BASELINE_SLOT_HAS_CHANGES": "逻辑槽已有选中表的变更，无法证明全量切点。请协调 DBA 在暂停这些表写入后，为新基线准备独占槽。",
  "GAUSSDB_CDC_BASELINE_WAL_UNAVAILABLE": "无法读取用于核对全量起点的 WAL 位点。请让 DBA 检查当前内核与账号能否只读查询 WAL 写入和刷盘位置。",
  "GAUSSDB_CDC_BASELINE_WAL_NOT_FLUSHED": "源库 WAL 尚未刷盘，任务会重试。若持续出现，请让 DBA 查看 WAL 写入和刷盘进度。",
  "GAUSSDB_CDC_BASELINE_SNAPSHOT_MISSING": "持久日志缺少首次快照。请让 RivoMesh 运维核对任务日志和首次快照的备份。",
  "gaussCentralizedConnectionMismatch": "已选连接不匹配集中式 B 增量档案。请核对拓扑和内核版本，或选择「仅全量」。",
  "gaussIncrementalTableSelection": "请从库表目录明确选择源表。此档案的 Schema 和表名须为小写字母、数字或下划线。",
  "gaussExistingTargetHint": "请预先创建结构匹配的空目标表。",
  "gaussTargetBaselineHint": "独立测试任务从空基线开始，使用配置的源槽起点。",
  "GAUSSDB_CDC_START_LSN_INVALID": "请输入非零 LSN，例如 0/16B6E40。",
  "gaussDbDatabase": "GaussDB 数据库",
  "gaussDbSourceRequirements": "GaussDB 的已验收单机、集中式主库和分布式协调节点支持仅全量。请选择数据库和读取范围。",
  "GAUSSDB_SOURCE_SNAPSHOT_ONLY": "此 GaussDB 档案仅支持全量。请将所有目标设为仅全量。",
  "GAUSSDB_SOURCE_TOPOLOGY_UNQUALIFIED": "请让 DBA 核对连接拓扑。通过 CN 运行仅全量，或使用主 DN 直连地址配置实验性仅增量。",
  "GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED": "请 GaussDB DBA 确认拓扑。分布式实例需使用固定协调节点（CN）地址，并允许源端账号读取节点目录。",
  "GAUSSDB_CENTRALIZED_SNAPSHOT_PROFILE_UNSUPPORTED": "请 GaussDB DBA 核对源端是否为 505.2.1.SPC0800、B 兼容、UTF8 的集中式主库。",
  "GAUSSDB_CDC_REQUIRES_EXISTING_POSTGRES_TARGET": "请选择 PostgreSQL，并将所有目标设为相同的同步模式。仅增量需要匹配的空目标表和「使用已有结构」。",
  "GAUSSDB_CDC_EMPTY_SOURCE_BASELINE_REQUIRED": "所选源表已有数据。本实验档案从空基线开始，请使用专用空测试表及其原始逻辑槽起点。",
  "GAUSSDB_CDC_FULL_ROW_TABLE_REQUIRED": "当前采集档案要求源表使用 REPLICA IDENTITY FULL。在「检查采集恢复」核对具体表和条件。",
  "GAUSSDB_CDC_REGULAR_ROW_TABLE_REQUIRED": "请选择普通持久行存表。检查表是否存在、是否属于分区或继承结构，以及当前采集档案支持的存储类型。",
  "GAUSSDB_CDC_REPLICA_IDENTITY_UNSUPPORTED": "请让 DBA 核对该表的复制标识。集中式采集使用 REPLICA IDENTITY DEFAULT 或 FULL，Astore 无主键表需要 FULL。",
  "GAUSSDB_CDC_OLD_PRIMARY_KEY_MISSING": "更新或删除日志未提供完整的旧主键。请核对源表主键及解码输出，再从原日志位点恢复。",
  "GAUSSDB_CDC_TEXT_TUPLE_INVALID": "源端返回了当前无法安全识别的文本变更格式。请核对 GaussDB 内核和 mppdb_decoding 解码格式。",
  "GAUSSDB_CDC_ROW_SECURITY_UNSUPPORTED": "该源表启用了行级安全策略，无法确认空基线。请选择专用测试表。",
  "GAUSSDB_CDC_PRIMARY_KEY_REQUIRED": "请 DBA 核对源表主键。本实验档案只采集有主键的表。",
  "GAUSSDB_CDC_KEYLESS_BASELINE_REQUIRED": "无主键表需要先记录快照行的身份。请使用全量和增量，或在当前采集任务中选择有主键的表。",
  "gaussSourceHasPrimaryKey": "有主键",
  "gaussSourceNoPrimaryKey": "无主键",
  "GAUSSDB_CDC_KEYLESS_FULL_IDENTITY_REQUIRED": "无主键表的更新和删除依赖完整旧行。请让 DBA 核对存储类型。Astore 表需要设置 REPLICA IDENTITY FULL。",
  "GAUSSDB_CDC_COLUMN_TYPE_UNSUPPORTED": "源表包含该档案未支持的字段类型。请检查表结构和支持的字段。",
  "GAUSSDB_CDC_CENTRALIZED_REQUIRED": "该实验性采集方式使用集中式 GaussDB 主节点。请让 DBA 确认实例拓扑和数据库入口。",
  "GAUSSDB_CDC_START_SLOT_MISMATCH": "配置的初始位点与专用槽的确认位点不一致。请用源端向导的 SQL 核对当前数据库及槽位。",
  "GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL": "源库逻辑槽的确认位点超过任务要求的起点或持久断点。增量采集已阻断，以避免跳过尚未确认同步的事务。",
  "GAUSSDB_CDC_FULL_ROW_IMAGE_REQUIRED": "变更记录缺少完整的旧行或新行。请让 DBA 核对源表的复制标识及逻辑解码结果。",
  "GAUSSDB_CDC_DEVELOPER_UNAVAILABLE": "此 GaussDB 开发版关闭了逻辑解码。使用仅全量模式，或让 DBA 提供支持逻辑解码的集中式测试实例。"
 },
 "en": {
  "gaussSchemaDriftTitle": "GaussDB schema differences",
  "gaussDdlReview": "Review GaussDB DDL",
  "gaussDdlApply": "Apply reviewed DDL",
  "gaussDdlPolicy": "GaussDB schema change policy",
  "gaussDdlPolicyAuto": "Automatically replay and continue",
  "gaussDdlPolicyReview": "Pause for review",
  "gaussDdlPolicyHelp": "Verified DDL is replayed automatically by default. An unverified transaction keeps the original checkpoint.",
  "gaussDdlBatchTitle": "Column changes in the same transaction",
  "gaussDdlSetDefault": "Set default to",
  "gaussDdlDropDefault": "Drop default",
  "gaussDdlSetVarchar": "Set column type to",
  "gaussDdlDropColumn": "Drop column",
  "gaussDdlAddColumn": "Add column",
  "gaussDdlAction_COLUMN_RENAME": "Rename column",
  "gaussDdlAction_COLUMN_COMMENT": "Sync column comment",
  "gaussDdlAction_COLUMN_SET_NOT_NULL": "Set NOT NULL",
  "gaussDdlAction_COLUMN_DROP_NOT_NULL": "Allow NULL",
  "gaussDdlAction_TABLE_COMMENT": "Sync table comment",
  "gaussDdlAction_TABLE_TRUNCATE": "Truncate table",
  "gaussDdlAction_TABLE_RENAME": "Rename table",
  "gaussDdlAction_TABLE_DROP": "Drop table",
  "gaussDdlAction_INDEX_CREATE": "Create index",
  "gaussDdlAction_INDEX_DROP": "Drop index",
  "gaussDdlAction_INDEX_RENAME": "Rename index",
  "gaussDdlAction_INDEX_REBUILD": "Rebuild index",
  "GAUSSDB_DDL_DROP_COLUMN_DEPENDENCY_UNSUPPORTED": "The column has a key, index, constraint, or other dependency. Review the recorded source schema and the destination dependencies before replaying.",
  "GAUSSDB_DDL_COLUMN_RENAME_DEPENDENCY_UNSUPPORTED": "The renamed column has a key, index, constraint, or other dependency. The original checkpoint was retained.",
  "GAUSSDB_DDL_COLUMN_NULLABILITY_UNSUPPORTED": "The column is part of the row identity or is generated. The original checkpoint was retained.",
  "GAUSSDB_DDL_INDEX_NOT_TRACKED": "The journal does not contain the original index definition. Review the source index and destination mapping.",
  "GAUSSDB_DDL_TABLE_RENAME_SCOPE_CONFLICT": "The new table name conflicts with a table recorded by this task. Review the source names and destination mapping.",
  "GAUSSDB_DDL_TABLE_CREATE_BASELINE_REQUIRED": "A new or recreated table needs a verified schema and initial data at its commit. The original checkpoint was retained.",
  "GAUSSDB_DDL_DEFAULT_TYPE_UNSUPPORTED": "Only constant default changes on ordinary integer columns can be replayed. Check the column type and integer range.",
  "GAUSSDB_DDL_VARCHAR_WIDENING_UNSUPPORTED": "Only same-length or wider changes to ordinary VARCHAR columns are supported. Check the recorded column type, previous length, and requested length.",
  "gaussDdlBoundary": "GaussDB schema changes at the checkpoint",
  "gaussDdlStatements": "DDL records",
  "gaussDdlMixed": "Includes row changes",
  "GAUSSDB_SOURCE_PROBE_DEFERRED": "Task journal loaded. Review DDL directly or check the source position and live catalog separately.",
  "gaussLiveProbe": "Check source position and schema drift",
  "gaussReviewRunning": "Checking DDL, row changes and target schema at the checkpoint",
  "gaussIntervalProof": "Transaction IDs differ. Both streams were reread through the next transaction boundary with no subscribed row changes. Manual approval required.",
  "gaussDropWarning": "Dropping a column permanently removes its values. Verify the backup and change scope before approval.",
  "gaussStartupReview": "Review includes approved pre-snapshot decisions and this schema change. Historical risks remain recorded. Verify source and target data separately.",
  "gaussCnReviewDeferred": "See diagnostics for captured DDL. Reviewing a plan rereads DDL and row changes from the checkpoint, allowing 180 seconds without observed WAL reader progress on any DN and at most 15 minutes per manual pass or 45 minutes per automatic pass. For supported transaction ID conflicts, two extra passes verify the next boundary. Only verified comment-only transactions outside the subscription may continue automatically.",
  "GAUSSDB_DDL_SOURCE_DDL_UNAVAILABLE": "Expected DDL was not available after the saved checkpoint. The checkpoint was retained. Check diagnostics.",
  "gaussDdlBoundaryUnavailable": "Cannot read DDL at the retained checkpoint. Download diagnostics for recorded Worker events.",
  "gaussDdlConfirm": "Approve the destination migration and the verified checkpoint. Resume the task after it completes.",
  "gaussDdlBackfill": "Verified backfill rows",
  "gaussDdlFormerConstraint": "Verified old destination constraint is absent",
  "gaussDdlPending": "Migration started. Submit this plan again to finish the migration.",
  "GAUSSDB_DDL_REQUIRES_PLAN": "GaussDB schema change detected. See capture recovery for the transaction and verification result.",
  "GAUSSDB_DDL_BOUNDARY_CHANGED": "The transaction boundary or digest differs from the recorded DDL. Source acknowledgement retained. Check the original logs and slots, then resume after repair without applying the DDL again.",
  "GAUSSDB_DDL_STREAM_PROFILE_UNSUPPORTED": "Distributed GaussDB schema change detected. The capture checkpoint was retained. This capture profile does not yet replay DDL. See diagnostics for the commit position and DDL types.",
  "GAUSSDB_DDL_SOURCE_EXCLUSION": "This subscription has capture exclusions. Zero pending transactions cannot prove data completeness before the schema change. If all exclusions were approved before the snapshot, review supported non-destructive DDL manually. Compare source and target data separately.",
  "GAUSSDB_DDL_MIGRATION_PENDING": "The destination migration is pending. See diagnostics for retry results.",
  "GAUSSDB_DDL_MIGRATION_APPLIED": "GaussDB DDL applied. Check the destination, then resume the task.",
  "GAUSSDB_DDL_APPROVAL_REQUIRED": "Review the DDL and destination before approving this change.",
  "GAUSSDB_DDL_BATCH_UNSUPPORTED": "The logged DDL batch falls outside the supported profile. Inspect the original transaction.",
  "GAUSSDB_DDL_BACKFILL_UNVERIFIED": "The source and destination backfill could not be matched. Check missing rows, duplicates and non-ASCII codes.",
  "GAUSSDB_DDL_TARGET_CONSTRAINT_REVIEW_REQUIRED": "The destination has the former constraint name or a unique constraint on the old column. Review it separately.",
  "GAUSSDB_DDL_SOURCE_CUT_CHANGED": "The source slot, catalog or pending transaction changed. Review the boundary again.",
  "gaussProofDuration": "Waited",
  "gaussProofAdvances": "Samples with WAL reader progress",
  "GAUSSDB_DDL_PROOF_TIMEOUT": "Timed out reading the transaction at the saved checkpoint. The checkpoint was retained.",
  "GAUSSDB_DDL_ROW_XID_MISMATCH": "Same CSN but different transaction IDs in the DDL and row streams. Checkpoint retained. Review DDL manually and download diagnostics if the boundary remains unverified.",
  "GAUSSDB_DDL_ROW_STREAM_UNVERIFIED": "The row stream could not be verified at the same commit with DDL output disabled. The checkpoint was retained.",
  "GAUSSDB_DDL_DELIVERY_NOT_DRAINED": "The destination has unacknowledged transactions. The checkpoint before the schema change was retained.",
  "GAUSSDB_CDC_SLOT_IN_USE": "The slot was busy during the check. Capture, review or connection cleanup can hold it temporarily. Recheck after the operation finishes before investigating other clients.",
  "GAUSSDB_CDC_SLOT_MISSING": "The dedicated replication slot is missing from the current database. Check the database, node, and slot name.",
  "GAUSSDB_CDC_CN_SLOT_INVALID": "The coordinator returned a slot that does not match the capture configuration. Verify the slot type, database, and CSN.",
  "GAUSSDB_CDC_CN_SLOT_MISSING": "The requested CSN slot is missing. Ask the DBA to verify the slot name and output order.",
  "GAUSSDB_CDC_CSN_ORDER_INVALID": "Capture stopped because the coordinator sent overlapping transactions or a non-increasing CSN. Inspect transaction boundaries and CSNs in diagnostics. Do not skip transactions or recreate the slot.",
  "GAUSSDB_CDC_COMMIT_CSN_MISMATCH": "Capture stopped because the coordinator commit position does not match the transaction CSN.",
  "GAUSSDB_CDC_CN_STALLED": "A primary DN slot stayed inactive and no shard advanced. Reconnecting from the durable checkpoint.",
  "GAUSSDB_CDC_CN_DISCONNECTED": "The replication connection to the coordinator was interrupted. Check coordinator availability and network access.",
  "GAUSSDB_CDC_TRANSACTION_INVALID": "The transaction boundary or ID did not match in the GaussDB decode stream. Preserve the dedicated slot and current checkpoint, then review capture recovery.",
  "GAUSSDB_SQL_DECODING": "GaussDB SQL logical decoding could not read the complete transaction. Retain the source logs and position and check the decoding format before resuming.",
  "GAUSSDB_CDC_DURABLE_BOUNDARY_MISSING": "The dedicated slot cannot read the transaction boundary in the durable journal. Check slot retention and the task journal.",
  "gaussCnRecoveryOptions": "GaussDB recovery options",
  "gaussCnRecoveryNeedsWire": "The CN replication check has not passed. Restore access or authentication and check again.",
  "gaussCnRecoveryNoNewCsn": "No later eligible CSN was verified. Check the original position or prepare a new snapshot baseline.",
  "gaussCnUseNewCsn": "Align to a new CSN and resume incremental capture",
  "gaussCnVerifiedCsnImpact": "Use the existing baseline and start incremental capture at the verified new CSN. Changes between the two positions will be skipped and may be missing at the destination. The task records the gap and approval.",
  "gaussCnRebuild": "Resynchronize from a new full baseline",
  "gaussCnRebuildHelp": "Use a fresh dedicated slot and verified initial CSN to copy all selected data into empty destination schemas, then capture incremental changes from the new snapshot CSN.",
  "gaussCnRebuildProfile": "This wizard supports a distributed GaussDB task with saved connections, standard PostgreSQL mappings and a local journal. For other configurations, create a new task to establish a snapshot baseline.",
  "gaussCnRebuildTaskName": "New task name",
  "gaussCnRebuildNewTarget": "Use new empty destination schemas",
  "gaussCnRebuildSlotSql": "SQL to create a new source slot",
  "gaussCnRebuildInvalid": "Enter a different task name, a fresh slot name, and a verified decimal CSN.",
  "gaussCnRebuildVerify": "Preflight snapshot rebuild",
  "gaussCnRebuildCreate": "Create recovery task",
  "gaussCnRebuildKeyless": "Review keyless table replica identity after starting the new task, or ask the DBA to set an eligible replica identity before retrying.",
  "gaussCnGapAction": "Continue from the latest confirmed CSN",
  "gaussKeylessAlter": "Suggested ALTER TABLE statements for the DBA",
  "gaussKeylessAlterRisk": "FULL logs complete old rows for future updates and deletes and may increase WAL and slot storage. It does not add old rows to existing logs. Establish a new consistent snapshot if there is already a gap.",
  "gaussKeylessAction": "Accept the replica identity risk and continue",
  "gaussKeylessReviewAction": "Approve review",
  "gaussKeylessTitle": "Confirm replica identity risk for tables without a primary key",
  "gaussKeylessConfirm": "Accept the risk and continue",
  "gaussKeylessTables": "Affected source tables",
  "gaussKeylessImpact": "The listed tables receive a snapshot and normal capture of inserts, updates and deletes. The source may omit updates or deletes, so destination data may differ. If a received change lacks a complete old row needed to identify the target row, capture stops at its saved position. This approval applies to the current baseline.",
  "gaussKeylessAgreement": "I accept that the source may omit changes and the destination may be inconsistent.",
  "gaussKeylessActive": "Replica identity risk was accepted for these tables. Received changes are still handled normally. Destination data may be inconsistent.",
  "GAUSSDB_CDC_KEYLESS_IDENTITY_RISK_ACCEPTED": "The replica identity risk was recorded. The task will try to continue.",
  "GAUSSDB_CDC_KEYLESS_REVIEW_STALE": "The task state or affected tables changed. Review capture recovery again.",
  "gaussCnGapTitle": "Confirm skipping unavailable GaussDB log",
  "gaussCnGapImpact": "Capture will continue from the highest confirmed CSN across the primary DNs. Changes between the old and new positions may be missing from the destinations. The task records the gap and this approval.",
  "gaussCnGapAgreement": "I accept that changes in this CSN interval may be lost and want the task to continue.",
  "gaussCnGapReplication": "The CN replication connection has not passed verification. The task will try to resume. Replication authentication or network failures still require repair.",
  "GAUSSDB_CDC_CN_GAP_SKIPPED": "The GaussDB capture gap is recorded. The task will try to continue from the new position.",
  "GAUSSDB_CDC_CN_GAP_REVIEW_STALE": "The primary DN slots or confirmed positions changed. Run capture recovery review again and confirm the new position.",
  "GAUSSDB_CDC_CN_GAP_SKIP_UNAVAILABLE": "A distributed GaussDB capture gap cannot be approved for this task.",
  "gaussCaptureTimeouts": "Logical slot timeouts",
  "gaussCaptureQueryTimeout": "Logical slot query timeout (seconds)",
  "gaussCaptureSocketTimeout": "JDBC read timeout (seconds)",
  "gaussCaptureTimeoutHelp": "The slot query timeout covers log reads and position acknowledgments. Leave blank for 15 and 30 seconds. The JDBC read timeout must exceed the slot query timeout.",
  "GAUSSDB_CDC_CAPTURE_TIMEOUT_INVALID": "Enter positive whole seconds with a JDBC read timeout longer than the slot query timeout. This setting applies to SQL-based LSN slots.",
  "GAUSSDB_CDC_SLOT_READ_INTERRUPTED": "The GaussDB logical slot read was cancelled. The Worker retries from the durable checkpoint. Check the task’s logical slot query timeout if this recurs.",
  "GAUSSDB_CDC_SLOT_ACK_INTERRUPTED": "The GaussDB slot acknowledgment was cancelled. The Worker checks the slot against the durable checkpoint and retries. Check the task’s logical slot query timeout if this recurs.",
  "GAUSSDB_CDC_SNAPSHOT_BEFORE_SLOT": "The snapshot’s visibility cut is earlier than the required initial CSN. Continuing would omit changes between the snapshot and the incremental start.",
  "GAUSSDB_CDC_SNAPSHOT_CSN_UNPROVEN": "The full CN snapshot CSN could not be verified. Ask the DBA to check whether the task login can read valid CSN bounds from gs_get_kernel_info() and get_gtm_lite_status().",
  "GAUSSDB_CDC_SNAPSHOT_CSN_UNAVAILABLE": "The CN did not return a usable snapshot CSN. Verify that the capture login can run pg_export_snapshot_and_csn() in this database.",
  "GAUSSDB_CDC_SNAPSHOT_CSN_VERIFIED": "A fresh read-only consistent snapshot covers the task’s initial CSN. See the primary DN slots and replication connection checks below.",
  "GAUSSDB_CDC_CN_PRIMARY_SLOTS_COVER_START": "All primary DN slots cover the original start. The task will resume incremental capture from the consistent snapshot’s CSN.",
  "gaussReplicationAccessGuide": "Huawei Cloud documentation · GaussDB replication access rules",
  "gaussReplicationHbaExample": "Example gs_hba.conf entry",
  "gaussReplicationHbaExampleHelp": "Ask the DBA to check rule order, the capture login, and the Worker address as seen by this CN. Use /32 for a single IPv4 address and /128 for a single IPv6 address.",
  "gaussCnDnPermissionTitle": "GaussDB primary DN slot check blocked",
  "gaussCnDnPermissionHelp": "Run the read-only SQL below on the same CN and database using the task’s source login. If enable_nonsysadmin_execute_direct is off, ask the DBA to review MONADMIN for this login.",
  "gaussDnRiskAction": "Skip check and continue",
  "gaussDnRiskTitle": "Continue CDC with unverified primary DN slots",
  "gaussDnRiskHelp": "The source login cannot verify each primary DN slot and its log retention. Continuing from the current position may miss transactions on some shards, and RivoMesh may be unable to detect those gaps.",
  "gaussDnRiskAck": "I accept the risk of missing transactions and want to continue this task",
  "gaussDnRiskActive": "Risk acceptance is active. CDC can continue when the primary DN slot check is denied, and the destination may have gaps.",
  "GAUSSDB_CDC_CN_DN_RISK_ACCEPTED": "Risk acceptance recorded. The Worker will attempt to continue CDC.",
  "GAUSSDB_CDC_CN_DN_RISK_SCOPE_CHANGED": "The task or failure changed. Refresh and check its current state.",
  "GAUSSDB_CDC_CN_DN_RISK_CONFIRMATION_REQUIRED": "Explicitly accept the risk of missing transactions for this task.",
  "GAUSSDB_CDC_CN_DN_CHECK_UNSUPPORTED": "This GaussDB does not support the primary DN check. Ask a DBA to verify the version and CN endpoint.",
  "GAUSSDB_CDC_CN_REPLICATION_CONNECTION_UNAVAILABLE": "The Worker cannot connect to the CN replication port. Check the configured port, proxy mapping and firewall. RivoMesh defaults to the CN SQL port plus one.",
  "GAUSSDB_CDC_CN_REPLICATION_HBA_MISSING": "No CN access rule matches this replication connection. Ask the DBA to check the capture login, Worker source address, and SSL requirements in gs_hba.conf.",
  "gaussRepairSource": "Repair source connection",
  "gaussRepairAdmin": "Ask a connection administrator to bind this pipeline to a capture login on the same source database.",
  "gaussLsnSlotFaultTitle": "GaussDB slot does not match the capture mode",
  "gaussLsnSlotCheckSql": "Show read-only slot check SQL",
  "gaussLsnSlotCheckSameLogin": "Run this on the same primary and database with the task’s source login. Verify the plugin, slot type, database, active state, and confirmed position.",
  "gaussConfiguredLsnSlot": "Configured database, dedicated slot and starting LSN",
  "GAUSSDB_CDC_SLOT_REQUIRES_LSN": "The selected slot decodes by CSN. Ask the DBA for an idle dedicated LSN slot with output order 0. Use the new slot’s confirmed_flush as the initial LSN. restart_lsn marks the start of retained WAL.",
  "GAUSSDB_CDC_SLOT_PROFILE_MISMATCH": "Verify that the slot is a local mppdb_decoding logical slot on this database. LSN capture requires a zero or null confirmed_csn and uses confirmed_flush as the initial LSN.",
  "GAUSSDB_CDC_INITIAL_SLOT_READY": "The configured slot and starting LSN were checked. The task has no journaled capture checkpoint yet.",
  "gaussDnReplicationAuthTitle": "GaussDB CN to primary DN replication authentication failed",
  "gaussDnReplicationAuthHelp": "Ask the DBA to check the internal replication rules on the primary DN, the rule order, and the CN source address. GaussDB requires the cluster’s trust or GSS method for this link. Resume from the saved checkpoint after repair.",
  "gaussDnReplicationAuthGuide": "Huawei Cloud documentation · Distributed GaussDB CN to DN replication",
  "gaussCnHbaHeading": "CN gs_hba.conf · Worker to CN",
  "gaussCnHbaCidr": "Worker source IPv4 range as seen by the CN",
  "gaussDnHbaHeading": "DN gs_hba.conf · CN to primary DN",
  "gaussDnHbaCidr": "CN source IPv4 range as seen by the DN",
  "gaussDnHbaCidrInvalid": "Enter a valid IPv4 CIDR.",
  "gaussDnHbaOrder": "Put the rule for this login and CN network before any matching general sha256 replication rule. Trust allows hosts in the range to use this replication login without a password. Verify the source range, have the DBA reload the configuration, then resume from the saved checkpoint.",
  "gaussDnReplicationEndpoint": "Primary DN replication endpoint",
  "GAUSSDB_CDC_CN_DN_REPLICATION_AUTH_REQUIRED": "GaussDB rejected internal replication authentication from the CN to a primary DN.",
  "GAUSS_LEGACY_TARGET_LAYOUT_MIXED": "The destination contains two receipt layouts. Keep the task stopped and verify its original receipts.",
  "GAUSS_LEGACY_TARGET_LAYOUT_OBJECT_INVALID": "The reserved receipt object has an incompatible type, primary key or storage layout.",
  "GAUSS_LEGACY_TARGET_LAYOUT_INCOMPLETE": "An existing task has incomplete receipts or ownership. Check its original database and backup.",
  "GAUSS_LEGACY_TARGET_LAYOUT_CHANGED": "The endpoint or receipt objects changed. Verify the original configuration and checkpoint.",
  "GAUSS_LEGACY_TARGET_IDENTITY_REQUIRED": "The legacy receipt does not match this task and subscription. Give a new task a separate destination namespace.",
  "GAUSS_LEGACY_TARGET_ENGINE_UNSUPPORTED": "This endpoint did not pass engine verification for the legacy GAUSS profile. Review the connection product.",
  "GAUSS_LEGACY_TARGET_TOPOLOGY_UNCONFIRMED": "This endpoint did not pass standalone identity verification for the legacy GAUSS profile. Review the actual deployment.",
  "gaussLsnGuideTitle": "LSN slot verification SQL",
  "gaussLsnGuideHelp": "Run this read-only query in the selected database with the task’s source login. An idle LSN slot reports zero or null confirmed_csn. Its starting position is confirmed_flush.",
  "gaussLsnPositionHelp": "Enter the task’s dedicated LSN slot confirmed_flush, for example 0/16B6E40.",
  "gaussLsnSlotVerified": "The selected slot has confirmed LSN {lsn}.",
  "gaussSlotNotFound": "This slot name was not visible in the current database. Check the name, database, and mppdb_decoding plugin.",
  "gaussSlotPartialInventory": "Only part of the slot catalog is shown. Use the verification SQL to find the dedicated slot.",
  "gaussProbeAuth": "The source rejected the login. Verify the saved source credentials and detect again.",
  "gaussProbeNetwork": "The executor could not reach the source. Check the address, port, and network.",
  "gaussProbeRevision": "The connection changed. Select its latest revision and detect again.",
  "gaussProbeRole": "Enable the source role and save its credentials before detecting again.",
  "GAUSSDB_SLOT_PROBE_CN_SETTINGS_UNAVAILABLE": "The CN’s GTM and decoding settings could not be read. Ask the DBA to check the connection and setting visibility.",
  "GAUSSDB_REPLICATION_ATTRIBUTE_MISSING": "The source login lacks REPLICATION or equivalent privileges. Slot visibility, creation and log consumption require separate checks.",
  "GAUSSDB_SLOT_PROBE_PROFILE_UNSUPPORTED": "Slot detection is unavailable for this instance profile. Verify the connected node and kernel.",
  "GAUSSDB_SLOT_PROBE_PRIMARY_REQUIRED": "The connection could not be verified as a writable primary. Use a primary or writable CN.",
  "GAUSSDB_SLOT_PROBE_UTF8_REQUIRED": "This capture profile accepts UTF8. Distributed capture also accepts SQL_ASCII with UTF8 validation.",
  "gaussSqlAsciiInfo": "Source text in this SQL_ASCII database is validated as UTF8.",
  "GAUSSDB_CDC_CLIENT_UTF8_REQUIRED": "This SQL_ASCII source requires UTF8 client encoding. Check the connection’s characterEncoding setting.",
  "GAUSSDB_CDC_SOURCE_TEXT_NOT_UTF8": "The source returned bytes that cannot be decoded as UTF8. Preserve the replication slot and durable checkpoint and review the source data encoding.",
  "GAUSSDB_SLOT_PROBE_CENTRALIZED_B_REQUIRED": "Centralized capture requires a B-compatible database. Check the database compatibility mode.",
  "GAUSSDB_SLOT_PROBE_COMPATIBILITY_UNSUPPORTED": "The database compatibility mode is outside the distributed capture profile.",
  "GAUSSDB_SLOT_PROBE_KERNEL_UNSUPPORTED": "The source kernel is outside the supported capture profile. Check the version under Check source requirements.",
  "GAUSSDB_SLOT_PROBE_LOGICAL_WAL_REQUIRED": "Ask the DBA to verify logical decoding settings. This profile requires wal_level=logical.",
  "GAUSSDB_SLOT_PROBE_FOUND_CSN": "The catalog contains CSN slots. Ask the DBA for a dedicated idle LSN slot and verify confirmed_flush.",
  "GAUSSDB_SLOT_PROBE_FOUND_LSN": "The catalog contains LSN slots. CN capture requires a dedicated idle CSN slot created with output order 1.",
  "GAUSSDB_SLOT_PROBE_ACTIVE": "A slot of the required type is in use. Verify its owner and select an idle slot dedicated to this task.",
  "GAUSSDB_SLOT_PROBE_POSITION_UNAVAILABLE": "The slot lacks a confirmed position or retained WAL start. Ask the DBA to check whether it is ready.",
  "GAUSSDB_SLOT_PROBE_CSN_MISMATCH": "The observed CSNs differ. Verify that the identically named slot agrees on the CN and primary DNs before continuing.",
  "GAUSSDB_SLOT_PROBE_CATALOG_DENIED": "The source login cannot read the slot catalog. Run the verification SQL with the same login and ask the DBA to review its permissions.",
  "GAUSSDB_SLOT_PROBE_CATALOG_UNSUPPORTED": "The kernel’s slot catalog function or columns are incompatible with this probe. Verify the kernel and capture profile.",
  "GAUSSDB_SLOT_PROBE_DN_UNSUPPORTED": "The CN rejected the cross-DN query form. Ask the DBA to verify EXECUTE DIRECT support and restrictions.",
  "GAUSSDB_SLOT_PROBE_DN_UNAVAILABLE": "The CN could not retrieve primary DN slots. Use the wizard SQL to check DN reachability and slot visibility.",
  "GAUSSDB_SLOT_PROBE_TIMEOUT": "Slot detection timed out. Check reachability from the executor and detect again.",
  "gaussScopeDatabase": "Entire database",
  "gaussScopeSchemas": "Selected schemas",
  "gaussDedicatedSlot": "I confirm this slot is dedicated to this task",
  "gaussPickConnection": "Select a source connection to detect its topology and available sync modes.",
  "gaussDetecting": "Checking the GaussDB source…",
  "gaussProbeAgain": "Detect again",
  "gaussProbeFailed": "Could not identify the source topology. Check the source and retry detection.",
  "gaussModeUnavailable": "This source connection does not support the selected sync mode.",
  "gaussDetectedCentralized": "Centralized GaussDB detected.",
  "gaussDetectedStandalone": "Standalone GaussDB detected. Snapshot only is available.",
  "gaussDetectedCoordinator": "Distributed coordinator (CN) detected. Cluster-wide changes use the experimental CSN stream.",
  "gaussReplicationPort": "CN replication port (optional)",
  "gaussReplicationPortDefault": "Defaults to SQL port + 1",
  "gaussStartCsn": "Initial CSN (decimal)",
  "gaussFieldHowTo": "How to find: {field}",
  "gaussFieldSlotQuery": "Find an existing slot (read-only)",
  "gaussFieldSlotCreate": "Create a dedicated replication slot",
  "gaussFieldCheckLsn": "Verify the new slot and read its starting LSN (read-only)",
  "gaussFieldCheckCsn": "Verify the slot and read its initial CSN on each primary DN (read-only)",
  "gaussSlotProvision": "Create and fill automatically",
  "gaussSlotManual": "Show manual slot SQL",
  "gaussSlotProvisionHelp": "No eligible idle slot was found. Use the source login to create one dedicated to this task.",
  "gaussSlotProvisionBusy": "Creating and checking replication slot {slot}…",
  "gaussSlotProvisionError": "Could not create or verify replication slot {slot}.",
  "gaussSlotProvisionReady": "Dedicated slot {slot} was created and checked. The starting position is filled in.",
  "gaussSlotProvisionWait": "Wait for the slot to be created and checked.",
  "GAUSSDB_SLOT_CREATE_PERMISSION_DENIED": "This source login lacks slot creation privileges. Use an account with SYSADMIN, REPLICATION, or inherited gs_role_replication privileges to run the SQL below.",
  "GAUSSDB_SLOT_CREATE_SOURCE_CHANGED": "The database or topology differs from the earlier check. Select the database used by the saved connection and detect it again.",
  "GAUSSDB_SLOT_CREATE_BUSY": "A replication slot is being prepared for this source database. Check the same slot name again shortly.",
  "GAUSSDB_SLOT_CREATE_INVENTORY_INCOMPLETE": "The slot inventory is incomplete. Check the available slots with the read-only SQL.",
  "GAUSSDB_SLOT_CREATE_CANDIDATE_AVAILABLE": "A fresh check found an idle slot. Verify its ownership before selecting it.",
  "GAUSSDB_SLOT_CREATE_PARTIAL": "The slot exists on only some primary DNs. Ask the DBA to check its ownership and placement.",
  "GAUSSDB_SLOT_CREATE_UNCONFIRMED": "The database did not confirm the result. Check the slot with the SQL below. Retrying checks the same slot name.",
  "GAUSSDB_SLOT_CREATE_CAPACITY": "The instance has reached its slot or connection limit. Check existing slots and max_replication_slots.",
  "GAUSSDB_SLOT_CREATE_UNSUPPORTED": "The source rejected this slot creation interface. Check the kernel version and capture mode.",
  "gaussFieldCreateLsnSlot": "Run this on the writable primary of the current source database with a login that has replication privileges. Replace {slot} with the name dedicated to this task and keep output order 0. Detect the slot again and use its confirmed_flush as the initial LSN.",
  "gaussFieldCreateCnSlot": "Run this on the CN of the current source database with a login that has replication privileges. Replace {slot} with the name dedicated to this task and keep output order 1. Detect the slot again and use the confirmed_csn shared by all primary DNs.",
  "gaussFieldCnSlot": "Connect to the same CN and database with the task’s source login. Find the dedicated slot’s slot_name, then verify it on the primary DNs.",
  "gaussFieldLsnSlot": "Connect to the selected database with the task’s source login. Enter the slot_name of a dedicated idle LSN slot with active=false and a zero or null confirmed_csn.",
  "gaussFieldCsn": "The CN can report a NULL confirmed_csn. Run the query on the same CN and database to check the primary DNs. The wizard fills the value when each primary DN reports the same idle slot, a valid restart_lsn, and the same nonzero decimal confirmed_csn.",
  "gaussFieldLsnMissing": "The wizard leaves the start blank if confirmed_flush or restart_lsn is NULL. Ask the DBA to prepare a dedicated mppdb_decoding slot with output_order = 0 on the connected primary in the source database, then probe again. Use confirmed_flush as the start.",
  "gaussCnGuideTitle": "CN replication setup and check SQL",
  "gaussCnGuideConnection": "In DBeaver or gsql, connect to the same CN and source database as the task using its source login. Run the read-only statements individually.",
  "gaussCnGuideDn": "Check access to the primary DNs",
  "gaussCnGuideDnHelp": "Run the complete EXECUTE DIRECT statement. Expect one name per primary DN.",
  "gaussCnGuidePermission": "If access is denied, give the error and the value below to your DBA. REPLICATION and EXECUTE DIRECT permissions are granted separately.",
  "gaussCnGuideSlot": "Find a dedicated replication slot",
  "gaussCnGuideSlotHelp": "List the mppdb_decoding slots in the source database on the CN. Confirm the slot is dedicated to this task and enter its name above.",
  "gaussCnGuideCsn": "The CN catalog may only contain placeholder entries. Check the primary DNs below. Enter a slot name to filter the query, or leave it blank to list candidates. Before the first start, expect one row per primary DN, active=false, and the same nonzero confirmed_csn. Use that decimal value for the initial CSN.",
  "gaussCnGuideCreate": "Have the DBA create a slot if needed",
  "gaussCnGuideCreateHelp": "This statement creates a slot. Ask your DBA to run it on the source database CN after replacing rm_orders_cn with the task’s dedicated slot name. Keep output order 1.",
  "gaussCnGuidePort": "Confirm the CN replication port",
  "gaussCnGuidePortHelp": "SHOW port reports the CN SQL port. If this field is blank, the worker adds 1 to the port in the saved connection.",
  "gaussCnGuideDefaultPort": "The saved connection gives a default replication port of {port}.",
  "gaussCnGuideCustomPort": "The task will use replication port {port}.",
  "gaussCnObservedSqlPort": "The server reports SQL port {port}.",
  "gaussCnGuideWorker": "Ask the DBA to confirm the exposed replication port (haPort). With a proxy or port mapping, enter the port reachable from the worker and check connectivity from that node.",
  "gaussCnGuideCopy": "Copy SQL",
  "gaussCnGuideCopied": "Copied.",
  "gaussCnGuideCopyFailed": "Select and copy the SQL manually.",
  "gaussCnSlotHint": "Selecting a slot fills the initial CSN when all primary DNs agree.",
  "gaussCnSlotNone": "No idle candidate slot was found. Ask the DBA for a dedicated mppdb_decoding slot with output order 1 on this CN.",
  "gaussCnSlotCsnUnverified": "Initial CSN unverified",
  "gaussCnSlotVerified": "All primary DNs agree. This slot’s initial CSN is {csn}.",
  "gaussCnSlotObserved": "The CN reports {csn}. Check the primary DNs as well.",
  "gaussCnPositionHelp": "Enter the exact decimal confirmed_csn shared by all primary DNs for this slot. The 1 in the create-slot SQL is the output order.",
  "gaussCnPinnedFirstAddress": "CN CDC uses the first configured address for both SQL reads and replication.",
  "GAUSSDB_CDC_CONFIG_INVALID": "Check the source mode, dedicated slot name, and selected tables. Centralized or direct-DN CDC requires one address.",
  "GAUSSDB_CDC_SINGLE_ADDRESS_REQUIRED": "This CDC mode requires one address. Select a saved connection that goes directly to the node.",
  "GAUSSDB_CDC_CN_FIRST_ADDRESS_UNAVAILABLE": "The first address is unreachable. Check the worker network or put a reachable CN first. Other addresses can still serve full loads.",
  "gaussCnInputPositionMismatch": "Enter the verified initial CSN for this slot, {csn}.",
  "gaussCnSlotNeedsDn": "The slot was found. Check the slot on each primary DN below and enter their shared initial CSN.",
  "gaussCnIncrementalHelp": "Capture transactions across data nodes from a dedicated CSN slot. Prepare empty source tables with primary keys and matching empty PostgreSQL tables.",
  "gaussCnFullHelp": "Read selected tables in one coordinator snapshot and capture later transactions from the corresponding CSN. Astore tables without a primary key need REPLICA IDENTITY FULL.",
  "GAUSSDB_CDC_CSN_INVALID": "Enter the nonzero initial slot CSN in decimal.",
  "GAUSSDB_CDC_CN_GTM_LITE_REQUIRED": "Coordinator decoding requires GTM-lite.",
  "GAUSSDB_CDC_CN_DECODING_DISABLED": "Coordinator decoding is disabled. Ask the DBA and Huawei to check version and settings.",
  "GAUSSDB_CDC_CN_DN_CHECK_DENIED": "The login cannot verify slot positions on the data nodes. Ask the DBA for a login that can run the read-only check through the CN.",
  "GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED": "Ask the DBA to confirm that the CN-created CSN slot exists on every primary DN.",
  "GAUSSDB_CDC_SNAPSHOT_CSN_CHANGED": "The coordinator did not prove a common snapshot for all tables. The source slot is retained for a new check.",
  "gaussDetectedDn": "Distributed data node (DN) detected. This endpoint captures this data node. Use a CN for whole-database snapshots or cluster-wide changes.",
  "gaussIncrementalUnavailable": "Change capture requires a supported B/UTF8 primary with logical WAL. Check source readiness.",
  "gaussSlotReadFailed": "Could not read the slot catalog. Ask the DBA for the dedicated LSN slot and enter its name and position.",
  "gaussSlotHint": "Selecting an idle slot fills its confirmed LSN. Use a slot dedicated to this task.",
  "gaussSlotNone": "No idle LSN slot was found. Ask the DBA to prepare a dedicated mppdb_decoding slot in this database.",
  "gaussScopeLoading": "Reading tables in the selected scope…",
  "gaussScopeInvalidNames": "This range contains a schema name that cannot be mapped. Select the objects individually.",
  "gaussScopeEmpty": "There are no eligible tables in the selected scope.",
  "gaussScopePageInvalid": "The catalog returned a repeated page. Retry loading the scope.",
  "gaussScopeTableCount": "Tables resolved from the catalog",
  "gaussScopeResolve": "Continue to load current business tables from the catalog. Configure newly created tables separately.",
  "GAUSSDB_SLOT_CATALOG_UNAVAILABLE": "Could not read the logical slot catalog.",
  "gaussSourceProfile": "Source capture mode",
  "gaussCentralizedIncremental": "Incremental only · centralized B (experimental)",
  "gaussCentralizedFullAndIncremental": "Snapshot and incremental · centralized B (experimental)",
  "gaussDataNode": "DN name",
  "gaussDistributedIncremental": "Incremental only · direct distributed DN (experimental)",
  "gaussCentralizedIncrementalHelp": "Use a centralized 505.2.1.SPC0800 B/UTF8 primary. Select empty test tables and enter the dedicated slot and its original LSN.",
  "gaussCentralizedFullHelp": "Use a centralized B/UTF8 primary and a new dedicated slot. Pause writes to the selected tables from slot creation until the first snapshot completes. Tables without a primary key need full old rows. Ustore supports the default replica identity. Astore requires REPLICA IDENTITY FULL.",
  "gaussDistributedIncrementalHelp": "Connect directly to a primary DN with its own LSN slot. Choose a messaging destination or PostgreSQL with an existing schema. Use a CN for cluster-wide capture.",
  "GAUSSDB_CDC_DIRECT_DN_REQUIRED": "Select a direct primary DN endpoint and enter its node name. Use coordinator endpoints for snapshots.",
  "GAUSSDB_CDC_BASELINE_SLOT_HAS_CHANGES": "The slot already has changes for selected tables. Ask the DBA to prepare a new slot for the baseline while those writes are paused.",
  "GAUSSDB_CDC_BASELINE_WAL_UNAVAILABLE": "The WAL boundary could not be verified. Ask the DBA to check read access to the WAL insert and flush positions for this kernel.",
  "GAUSSDB_CDC_BASELINE_WAL_NOT_FLUSHED": "Source WAL has not flushed yet. The task will retry. If it persists, ask the DBA to check WAL insert and flush progress.",
  "GAUSSDB_CDC_BASELINE_SNAPSHOT_MISSING": "The task journal is missing the initial snapshot. Ask RivoMesh operations to check the journal and snapshot backups.",
  "gaussCentralizedConnectionMismatch": "The selected connection does not match the centralized B capture profile. Verify the topology and kernel or select Snapshot only.",
  "gaussIncrementalTableSelection": "Select source tables from the catalog. This profile requires lowercase identifiers using letters, digits or underscores.",
  "gaussExistingTargetHint": "Pre-create empty destination tables with matching structure.",
  "gaussTargetBaselineHint": "This independent test task uses an empty baseline and the configured source slot position.",
  "GAUSSDB_CDC_START_LSN_INVALID": "Enter a nonzero LSN, such as 0/16B6E40.",
  "gaussDbDatabase": "GaussDB database",
  "gaussDbSourceRequirements": "Qualified standalone servers, centralized primaries and distributed GaussDB coordinators support snapshot-only tasks. Select the database and the tables to read.",
  "GAUSSDB_SOURCE_SNAPSHOT_ONLY": "This GaussDB profile supports snapshots. Set every destination to Snapshot only.",
  "GAUSSDB_SOURCE_TOPOLOGY_UNQUALIFIED": "Ask the DBA to confirm the connection topology. Use a coordinator for snapshot-only or connect directly to a primary DN for experimental incremental capture.",
  "GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED": "Ask the GaussDB DBA to confirm the topology. Distributed instances require a fixed coordinator endpoint and a source account that can read the node catalog.",
  "GAUSSDB_CENTRALIZED_SNAPSHOT_PROFILE_UNSUPPORTED": "Ask the GaussDB DBA to verify the centralized primary uses kernel 505.2.1.SPC0800, B compatibility mode and UTF8.",
  "GAUSSDB_CDC_REQUIRES_EXISTING_POSTGRES_TARGET": "Choose PostgreSQL and use the same sync mode on all destinations. Incremental only requires matching empty tables and Use existing structure.",
  "GAUSSDB_CDC_EMPTY_SOURCE_BASELINE_REQUIRED": "The selected source tables contain data. Use dedicated empty test tables and the original slot position.",
  "GAUSSDB_CDC_FULL_ROW_TABLE_REQUIRED": "This capture profile requires REPLICA IDENTITY FULL. Open Review capture recovery for the affected table and current check.",
  "GAUSSDB_CDC_REGULAR_ROW_TABLE_REQUIRED": "Select regular persistent row-store tables. Verify table existence, partitioning or inheritance, and storage support for this capture profile.",
  "GAUSSDB_CDC_REPLICA_IDENTITY_UNSUPPORTED": "Check the table’s replica identity. Centralized capture uses DEFAULT or FULL, and Astore tables without a primary key require FULL.",
  "GAUSSDB_CDC_OLD_PRIMARY_KEY_MISSING": "An update or delete lacks the complete old primary key. Verify the source key and decoding output before resuming from the saved position.",
  "GAUSSDB_CDC_TEXT_TUPLE_INVALID": "This source returned an unsupported text change format. Verify the GaussDB kernel and mppdb_decoding output.",
  "GAUSSDB_CDC_ROW_SECURITY_UNSUPPORTED": "Row-level security prevents verification of the empty source baseline. Select a dedicated test table.",
  "GAUSSDB_CDC_PRIMARY_KEY_REQUIRED": "Ask the DBA to verify the source primary key. This experimental profile captures tables with primary keys.",
  "GAUSSDB_CDC_KEYLESS_BASELINE_REQUIRED": "A table without a primary key needs a snapshot to establish row identities. Use snapshot and incremental mode or select tables with primary keys.",
  "gaussSourceHasPrimaryKey": "Has a primary key",
  "gaussSourceNoPrimaryKey": "No primary key",
  "GAUSSDB_CDC_KEYLESS_FULL_IDENTITY_REQUIRED": "Updates and deletes on a table without a primary key require full old rows. Ask the DBA to verify the storage type. For Astore, set REPLICA IDENTITY FULL.",
  "GAUSSDB_CDC_COLUMN_TYPE_UNSUPPORTED": "A source column type is unsupported. Review the table structure and supported types.",
  "GAUSSDB_CDC_CENTRALIZED_REQUIRED": "The experimental capture profile uses a centralized GaussDB primary. Ask the DBA to confirm the topology and database endpoint.",
  "GAUSSDB_CDC_START_SLOT_MISMATCH": "The configured start differs from the dedicated slot’s confirmed position. Use the source wizard’s SQL to check the database and slot.",
  "GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL": "The source slot has confirmed a position beyond the task’s required start or durable checkpoint. Capture stopped to avoid skipping transactions that may still need to be replicated.",
  "GAUSSDB_CDC_FULL_ROW_IMAGE_REQUIRED": "A change lacks a complete old or new row. Ask the DBA to check the source table’s replica identity and the decoded records.",
  "GAUSSDB_CDC_DEVELOPER_UNAVAILABLE": "This GaussDB Developer build disables logical decoding. Use snapshot-only mode or ask the DBA for a centralized test instance with logical decoding."
 }
};

(window.RivomeshDdlReviewPlans??=Object.create(null)).DECODED=(plan,profile,{t,presentDdlDestinations})=>{
 const batch=plan.columnBatch;
 const position=(/^\d+$/.test(plan.checkpointBefore)?'CSN ':'LSN ')+plan.checkpointBefore+' → '+plan.checkpointAfter;
 if(!plan.destinations||!plan.checkpointBefore||!plan.checkpointAfter)return null;
 if(batch){
  const validHash=value=>/^[a-f0-9]{64}$/.test(value||'');
  const validMember=({change,destination})=>{
   if(!change?.schema||!change.table||!destination?.relation||(!change.column&&!change.action))return false;
   if(change.dropRename&&(!change.dropColumn||!change.dropRename.from||!change.dropRename.to))return false;
   if(change.binaryConstraint!=null&&(!/^[a-z_][a-z0-9_]{0,62}$/.test(change.binaryConstraint)
      ||!(change.action?.kind==='COLUMN_COMMENT'||String(change.defaultInteger)==='0')))return false;
   if(change.filteredIndex!=null){
    const {name,columns,flag}=change.filteredIndex;
    const identifier=value=>typeof value==='string'&&/^[a-z_][a-z0-9_]{0,62}$/.test(value);
    if(change.nullableType!=='nvarchar2'||!identifier(name)||!identifier(flag)||!Array.isArray(columns)
       ||columns[0]!==change.column||columns.length>32||new Set(columns).size!==columns.length||!columns.every(identifier))return false;
   }
   if(change.additionalColumns!=null&&(!change.nullableType||!Array.isArray(change.additionalColumns)||
    !change.additionalColumns.every(c=>c?.column&&typeof c.nullableType==='string'&&c.nullableType)))return false;
   if(change.action||change.nullableType)return validHash(destination.actionBeforeHash||destination.indexAction?.nativeCutSha256);
   if(change.columnDefault)return validHash(destination.defaultBeforeHash)
    &&(change.columnDefault.integerValue==null||/^-?[0-9]{1,19}$/.test(change.columnDefault.integerValue));
   if(change.dropColumn===true)return validHash(destination.dropBeforeHash);
   if(destination.varcharBeforeHash)return validHash(destination.varcharBeforeHash)&&Number.isSafeInteger(change.width)&&change.width>0;
   return Number.isSafeInteger(destination.constantRows?.count);
  };
  if(!Array.isArray(batch)||!batch.length||!batch.every(member=>member&&validMember(member)))return null;
  return {
   title:t('gaussDdlBatchTitle'),position,pending:'gaussDdlPending',
   notes:[...(plan.intervalDigest?[t('gaussIntervalProof')]:[]),
    ...(plan.startupReceiptDigest?[t('gaussStartupReview')]:[]),
    ...(batch.some(m=>m.change.dropColumn)?[t('gaussDropWarning')]:[])],
   destinations:batch.map(({change,destination})=>{
    if(change.dropRename){
     const pair=change.dropRename;
     return [change.schema+'.'+change.table,t('gaussDdlDropColumn')+' '+change.column,
      t('gaussDdlAction_COLUMN_RENAME')+' '+pair.from+' → '+pair.to,
      t('gaussDdlAction_TABLE_COMMENT'),t('gaussDdlAction_COLUMN_COMMENT')+' '+pair.to].join(' · ')+' → '+destination.relation;
    }
    if(change.nullableType){
     const columns=[change,...(change.additionalColumns||[])].map(c=>
      c.column+' '+c.nullableType.toUpperCase()+(c.width?'('+c.width+')':''));
     const index=change.filteredIndex;
     const suffix=index?' · CREATE INDEX '+index.name+' USING btree ('+index.columns.join(', ')+') WHERE '+index.flag+' = 0':'';
     return change.schema+'.'+change.table+' · '+t('gaussDdlAddColumn')+' '+columns.join(', ')+suffix+' → '+destination.relation;
    }
    const value=change.columnDefault?.integerValue,action=change.action,operand=action?.name||change.column;
    const operation=action?t('gaussDdlAction_'+action.kind)+(action.replacement?' → '+action.replacement:'')
     :change.columnDefault?(value==null?t('gaussDdlDropDefault'):t('gaussDdlSetDefault')+' '+value)
     :change.dropColumn===true?t('gaussDdlDropColumn')
     :destination.varcharBeforeHash?t('gaussDdlSetVarchar')+' VARCHAR('+change.width+')'
     :'BIGINT NOT NULL DEFAULT '+change.defaultInteger;
    const check=change.binaryConstraint?' · '+change.binaryConstraint+' CHECK ('+change.column+' IN (0, 1))':'';
    const rows=destination.constantRows?' · '+t('gaussDdlBackfill')+' '+destination.constantRows.count:'';
    return change.schema+'.'+change.table+' · '+(operand?operand+' ':'')+operation+check+' → '+destination.relation+rows;
   })
  };
 }
 const change=plan.change;
 if(!change?.schema||!change.table||!change.column||!Number.isSafeInteger(change.width)||!Number.isSafeInteger(plan.rows?.count))return null;
 const type=change.width?'VARCHAR('+change.width+')':change.nullableType?.toUpperCase();
 const notes=[t('gaussDdlBackfill')+' · '+plan.rows.count];
 if(change.formerConstraint)notes.push(t('gaussDdlFormerConstraint')+' · '+change.formerConstraint);
 return {
  title:change.schema+'.'+change.table+' · '+change.column+' '+type+(change.nullableType?' NULL':' NOT NULL'),
  position,notes,pending:'gaussDdlPending',
  destinations:presentDdlDestinations(plan.destinations)
 };
};

(window.RivomeshTargetIndexReviews??=Object.create(null)).GAUSSDB=result=>{
 const review=result?.gaussIndexReview||result?.projectionPreview?.gaussIndexReview;
 if(!review)return null;
 const entries=Array.isArray(review.entries)?review.entries:[];
 const notices=[];
 if(entries.some(plan=>plan.targetProduct==='GAUSSDB'))notices.push('indexPreviewGaussDistributed');
 if(review.state==='SOURCE_INDEX_METADATA_UNAVAILABLE')notices.push('indexPreviewSourceUnavailable');
 return {entries,notices,truncated:review.omittedEntries>0};
};
