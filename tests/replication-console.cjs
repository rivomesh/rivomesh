// Exercise the same label and filtering helpers used by the catalog without starting a tenant.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const app = fs.readFileSync(__dirname + '/../runtime/src/main/resources/console/app.js', 'utf8');
const context = {lang:'zh'};
vm.runInNewContext(app.slice(app.indexOf('function replicationLabel('), app.indexOf('let adapterCatalog,')), context);
const role = {role:'SOURCE', status:'VERIFIED', replicationProfiles:[
  {mechanism:'WAL_REPLICATION', verification:'PARTIALLY_VERIFIED'},
  {mechanism:'APPEND_FEED', verification:'VERIFIED'}
]};
assert.equal(context.adapterCaptureLabel(role), 'WAL 复制 / 上游发布变更');
assert.equal(context.replicationStatus(role), 'PARTIALLY_VERIFIED');
context.lang='en';
assert.equal(context.adapterCaptureLabel(role), 'WAL REPLICATION / APPEND FEED');
for(const verification of ['VERIFIED','EXPERIMENTAL','SIMULATED','UNVERIFIED','PARTIALLY_VERIFIED']){
  assert.equal(context.replicationStatus({...role,replicationProfiles:[{verification}]}),verification);
}
assert.equal(context.replicationStatus({...role,status:'PLANNED'}),'PLANNED');
assert.equal(context.replicationStatus({status:'AVAILABLE'}),'AVAILABLE');
assert.equal(context.replicationStatus({...role, replicationReview:{displayStatus:'SIMULATED'}}),'SIMULATED');
context.text=(tag,value)=>({tag,value,children:[],append(...items){this.children.push(...items);}});
const report={level:'LIVE',version:'11.4.13',topology:'primary',operations:['RESUME'],report:'sample.md',artifactSha256:'a'.repeat(64)};
const sample={routeId:'TRANSACTION_LOG',mechanism:'TRANSACTION_LOG',verification:'PARTIALLY_VERIFIED',
 capabilities:['INCREMENTAL'],operations:['INSERT'],requirements:[],handoff:'TABLE_READ_LOCK'};
const proof=context.replicationDetails([sample],{routes:{TRANSACTION_LOG:{reports:[report]}}});
assert.match(JSON.stringify(proof),/Historical live test.*11\.4\.13.*primary.*RESUME.*sample\.md.*a{64}/);
context.lang='zh';
const unlinked=context.replicationDetails([sample],{routes:{TRANSACTION_LOG:{reports:[]}}});
assert.match(JSON.stringify(unlinked),/表读锁.*尚未关联/);
for(const lang of ['zh','en']){
 context.lang=lang;
 const route={routeId:'TICDC_OPEN_V1',mechanism:'DATABASE_CDC',verification:'PARTIALLY_VERIFIED'};
 assert.match(context.adapterCaptureLabel({...role,replicationProfiles:[route,role.replicationProfiles[1]]}),/TiCDC Open Protocol · Kafka/);
}

// A fresh task pins the installed preference. A user-selected compatibility
// route or explicit Auto must survive re-rendering and language changes.
const select={disabled:true,dataset:{},options:[],value:'',
 replaceChildren(){this.options=[];this.value='';},add(option){this.options.push(option);}};
const controls={'create-form':{elements:{captureRouteId:select}},
 'capture-route-row':{classList:{toggle(){}}},'capture-route-label':{},
 'capture-route-hint':{replaceChildren(){},append(){}}};
context.$=id=>controls[id];
context.Option=function(label,value){this.label=label;this.value=value;};
const legacy={...sample,mechanism:'TRANSACTIONAL_OUTBOX',routeId:'TRANSACTIONAL_OUTBOX'};
context.capabilities=[{role:'SOURCE',id:'test',replicationProfiles:[legacy,sample],
 selectableCaptureRoutes:[legacy.routeId,sample.routeId],preferredCaptureRoute:sample.routeId}];
vm.runInNewContext(app.slice(app.indexOf('function captureRouteOptions('),app.indexOf('function sourceMode(')),context);
context.captureRouteOptions('test');
assert.equal(select.value,sample.routeId);
assert.match(select.options[2].label,/Recommended/);
for(const value of [legacy.routeId,'']){
 select.value=value;
 context.captureRouteOptions('test');
 assert.equal(select.value,value);
}
context.captureRouteOptions('other');
assert.equal(select.disabled,true);
context.captureRouteOptions('test');
assert.equal(select.value,sample.routeId);

const multi={...role,id:'MARIADB',replicationProfiles:[legacy,sample],
 selectableCaptureRoutes:[legacy.routeId,sample.routeId],preferredCaptureRoute:sample.routeId};
for(const lang of ['zh','en']){
 context.lang=lang;
 const preferred=context.adapterCaptureLabel(multi);
 assert.match(preferred,/MariaDB Binlog/);
 assert.match(preferred,/新任务优先|Preferred for new tasks/);
 assert.match(preferred,/兼容方式|Compatibility/);
 const db2={...sample,routeId:'DB2_READ_LOG_V1',verification:'SIMULATED',capabilities:['INCREMENTAL']};
 const manual=context.adapterCaptureLabel({...multi,id:'IBM_DB2',preferredCaptureRoute:null,
  replicationProfiles:[legacy,db2],selectableCaptureRoutes:[legacy.routeId,db2.routeId]});
 assert.match(manual,/db2ReadLog/);
 assert.match(manual,/仅增量|Incremental only/);
 assert.match(manual,/需手动选择|Select explicitly/);
 assert.match(manual,/模拟验证|SIMULATED/);
 assert.match(context.adapterCaptureLabel({...multi,selectableCaptureRoutes:[legacy.routeId]}),/未开放选择|Unavailable/);
 assert.match(context.adapterCaptureLabel({...multi,replicationProfiles:[legacy]}),/增量仅支持|outbox only/);
}

{
 const absent={...role,replicationReview:{displayStatus:'VERIFIED',buildStatus:'UNVERIFIED',routes:{}}};
 const covered={...role,replicationReview:{buildStatus:'VERIFIED',routes:{
  TRANSACTION_LOG:{buildScopes:[{status:'VERIFIED',missing:[]}]}
 }}};
 assert.equal(context.replicationStatus(context.reviewedCatalog([absent])[0]),'VERIFIED');
 const [pending,live]=context.reviewedCatalog([absent,covered]);
 assert.equal(context.replicationStatus(pending),'UNVERIFIED');
 assert.equal(context.routeVerification({...sample,verification:'VERIFIED'},pending.replicationReview),'UNVERIFIED');
 assert.equal(context.routeVerification(sample,live.replicationReview),'VERIFIED');
 assert.equal(context.replicationStatus(absent),'VERIFIED');
}

for(const declared of ['SIMULATED','PARTIALLY_VERIFIED']){
 const review={displayStatus:declared,buildStatus:'VERIFIED',routes:{TRANSACTION_LOG:{buildScopes:[{status:'VERIFIED'}]}}};
 assert.equal(context.replicationStatus({...role,replicationReview:review}),'VERIFIED');
 assert.equal(context.routeVerification(sample,review),'VERIFIED');
 assert.equal(context.routeVerification({...sample,routeId:'OTHER'},review),sample.verification);
 review.routes.TRANSACTION_LOG.buildScopes.push({status:'PARTIALLY_VERIFIED'});
 review.buildStatus='PARTIALLY_VERIFIED';
 assert.equal(context.replicationStatus({...role,replicationReview:review}),'PARTIALLY_VERIFIED');
 assert.equal(context.routeVerification(sample,review),'PARTIALLY_VERIFIED');
 review.buildStatus='UNVERIFIED';
 assert.equal(context.replicationStatus({...role,replicationReview:review}),declared);
}
for (const lang of ['zh','en']) {
 context.lang=lang;
 for(const [id,extension] of [['H2_DATABASE','H2Capture'],['SAP_HANA','managed_trigger.py']]){
  assert.ok(context.captureSummary({role:'SOURCE',id,replicationProfiles:[legacy]}).includes(extension));
 }
 assert.ok(!context.captureSummary({role:'SOURCE',id:'GREENPLUM',replicationProfiles:[legacy]}).includes('H2Capture'));
}
context.lang='zh';
context.capabilities=[{role:'SOURCE',id:'evidence',replicationProfiles:[legacy,sample],
 replicationReview:{routes:{TRANSACTION_LOG:{buildScopes:[{status:'VERIFIED',missing:[],checks:[]}],reports:[]}}},
 selectableCaptureRoutes:[legacy.routeId,sample.routeId]}];
context.captureRouteOptions('evidence');
assert.match(select.options[2].label,/已验证/);
assert.match(select.options[1].label,/部分验证/);

for (const lang of ['zh','en']){
 context.lang=lang;
 const product={role:'SOURCE',id:'OSCAR',replicationProfiles:[legacy]};
 assert.match(context.independentCaptureNote(product),/CREATE CDC/);
 assert.equal(context.independentCaptureNote({...product,role:'SINK'}),'');
 assert.equal(context.independentCaptureNote({...product,replicationProfiles:[legacy,sample]}),'');
 const mixed={id:'IBM_DB2',replicationProfiles:[legacy,sample],replicationReview:{routes:{
  [legacy.routeId]:{buildScopes:[{status:'VERIFIED',missing:[]}]},
  [sample.routeId]:{buildScopes:[{status:'PARTIALLY_VERIFIED',missing:['HANDOFF']}]}
 }}};
 assert.deepEqual(context.pendingBuildRoutes(mixed),[sample]);
 assert.equal(context.pendingBuildRoutes({...mixed,registered:false}).length,0);
 assert.equal(context.pendingBuildRoutes({...mixed,status:'PLANNED'}).length,0);
 assert.match(context.routeQualificationHint('GAUSSDB',{routeId:'LOGICAL_REPLICATION'}),/GaussDB/);
 assert.equal(context.routeQualificationHint('UNKNOWN',sample),'');
}
// Optional JSON inventory from recovery.release.catalog(jar, matrix).
if(process.argv[2]){
 const inventory=context.reviewedCatalog(JSON.parse(fs.readFileSync(process.argv[2],'utf8')));
 const matrix=process.argv[3]?JSON.parse(fs.readFileSync(process.argv[3],'utf8')):null;
 const key=(product,role,route)=>JSON.stringify([product,role,route]);
 const routes=new Map(matrix?.routes.map(r=>[key(r.product,r.role,r.routeId),r]));
 if(matrix)assert.equal(routes.size,matrix.routes.length,'duplicate matrix route');
 const totals={};
 let pendingCount=0;
 for(const adapter of inventory){
  const review=adapter.replicationReview;
  const pending=context.pendingBuildRoutes(adapter);
  pendingCount+=pending.length;
  const verified=adapter.replicationProfiles.every(route=>{
   const scopes=review.routes[route.routeId].buildScopes;
   return scopes.length>0&&scopes.every(scope=>scope.status==='VERIFIED'&&!scope.missing.length);
  });
  if(verified)assert.equal(context.replicationStatus(adapter),'VERIFIED',adapter.id+'/'+adapter.role);
  for(const route of adapter.replicationProfiles){
   const scopes=review.routes[route.routeId].buildScopes;
   if(matrix){
    const id=key(adapter.id,adapter.role,route.routeId);
    const row=routes.get(id);
    assert.ok(row,id);
    const scopeKey=scope=>JSON.stringify([scope.version,scope.topology,[...scope.missing].sort()]);
    assert.deepEqual(scopes.map(scopeKey).sort(),row.scopes.map(scopeKey).sort(),id);
    assert.equal(row.liveComplete,!pending.includes(route),id);
    routes.delete(id);
   }
   const grade=context.routeVerification(route,review);
   const expected=!scopes.length?(review.currentBuild?'UNVERIFIED':route.verification):scopes.some(s=>s.missing.length)?'PARTIALLY_VERIFIED':'VERIFIED';
   assert.equal(grade,expected,adapter.id+'/'+route.routeId);
   assert.equal(pending.includes(route), !scopes.length || scopes.some(s=>s.status!=='VERIFIED'||s.missing.length>0));
   totals[grade]=(totals[grade]||0)+1;
  }
 }
 if(matrix){
  assert.equal(pendingCount,matrix.missing);
  assert.equal(routes.size,0,'matrix contains routes absent from the installed catalog');
 }
 console.log('Role count',inventory.length,'Route status',totals,'Pending live tests',pendingCount);
}

for(const [locale,expected] of [['zh',/原生类型保真.*decimal.*缺反例/],['en',/Native type fidelity.*decimal.*Missing negative case/]]){
 context.lang=locale;
 const fidelity={types:['decimal'],results:[{type:'decimal',version:'8',topology:'single',status:'UNVERIFIED',missing:['NEGATIVE']}],reports:[]};
 const details=context.replicationDetails([sample],{routes:{TRANSACTION_LOG:{reports:[],fidelity}}});
 assert.match(JSON.stringify(details),expected);
}
