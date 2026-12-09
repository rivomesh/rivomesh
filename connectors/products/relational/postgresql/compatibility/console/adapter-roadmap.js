(()=>{
'use strict';
const views=window.RivomeshSourceRecoveryViews??=Object.create(null);
function showPostgresRelationEvent(content,review,catalog,{text,t}){
 if(!review)return;
 const section=text('section','','callout');
 section.append(text('h3',t('postgresRelationEvent')));
 if(review.state==='OBSERVED'&&review.event){
  const event=review.event,columns=text('ul');
  section.append(text('p',event.namespace+'.'+event.relation+' · LSN '+event.transactionFinalLsn),
   text('code',review.fingerprint),text('p',t('postgresRelationColumns')+' · '+event.columns.length),columns);
  for(const column of event.columns.slice(0,32))
   columns.append(text('li',column.name+' · OID '+column.typeOid+' · typmod '+column.typeModifier));
  if(event.columns.length>32)section.append(text('p',t('postgresRelationMore')));
  const catalogLabels={MATCH:'postgresRelationCatalogMatch',COLUMN_LAYOUT_CHANGED:'postgresRelationCatalogColumnsChanged',
   REPLICA_IDENTITY_CHANGED:'postgresRelationCatalogIdentityChanged',RELATION_REPLACED:'postgresRelationCatalogReplaced',
   RELATION_RENAMED:'postgresRelationCatalogRenamed',RELATION_NOT_PUBLISHED:'postgresRelationCatalogMissing',
   UNAVAILABLE:'postgresRelationCatalogUnavailable'};
  if(Object.hasOwn(catalogLabels,catalog?.state)){
   const detail=catalog.currentRelationOid==null?'':' · OID '+catalog.currentRelationOid;
   section.append(text('p',t(catalogLabels[catalog.state])+detail));
   if(catalog.state==='UNAVAILABLE'&&catalog.code)section.append(text('code',catalog.code));
  }
 }else{
  section.append(text('p',t('postgresRelationUnavailable')),text('code',review.code||''));
 }
 content.append(section);
}
function showPostgresTruncateEvent(content,review,catalog,{text,t}){
 if(!review)return;
 const section=text('section','','callout');
 section.append(text('h3',t('postgresTruncateEvent')));
 if(review.state==='OBSERVED'&&review.event){
  const event=review.event,relations=text('ul');
  section.append(text('p','LSN '+event.transactionFinalLsn+' · '+(event.cascade?'CASCADE':'RESTRICT')
    +' · '+(event.restartIdentity?'RESTART IDENTITY':'CONTINUE IDENTITY')),
   text('code',review.fingerprint),text('p',t('postgresTruncateTables')+' · '+event.relations.length),relations);
  for(const relation of event.relations.slice(0,32)){
   const oid='OID '+relation.relationOid;
   relations.append(text('li',relation.recordedNamespace==null?oid:
    relation.recordedNamespace+'.'+relation.recordedRelation+' · '+oid));
  }
  if(event.relations.length>32)section.append(text('p',t('postgresTruncateMore')));
  if(catalog?.state==='CHECKED'&&Array.isArray(catalog.relations)){
   const current=text('ul'),labels={MATCH:'postgresTruncateCatalogMatch',
    OID_MATCH_WITHOUT_RECORDED_NAME:'postgresTruncateCatalogNameUnknown',
    RELATION_REPLACED:'postgresRelationCatalogReplaced',RELATION_RENAMED:'postgresRelationCatalogRenamed',
    RELATION_NOT_PUBLISHED:'postgresRelationCatalogMissing'};
   for(const relation of catalog.relations.slice(0,32)){
    const detail=relation.currentRelationOid==null?'':` · ${relation.currentNamespace}.${relation.currentRelation} · OID ${relation.currentRelationOid}`;
    current.append(text('li',`OID ${relation.relationOid} · ${t(labels[relation.state])}${detail}`));
   }
   section.append(text('h4',t('postgresTruncateCatalog')),current);
  }else if(catalog?.state==='UNAVAILABLE'){
   section.append(text('p',t('postgresRelationCatalogUnavailable')));
   if(catalog.code)section.append(text('code',catalog.code));
  }
 }else{
  section.append(text('p',t('postgresTruncateUnavailable')),text('code',review.code||''));
 }
 content.append(section);
}
views.POSTGRESQL={
 review(content,report,ui){
  showPostgresRelationEvent(content,report.blockedRelationEvent,report.blockedRelationCatalog,ui);
  showPostgresTruncateEvent(content,report.blockedTruncateEvent,report.blockedTruncateCatalog,ui);
 }
};
})();

(window.RivomeshDdlReviewPlans??=Object.create(null)).TRUNCATE=plan=>{
 const relations=plan.event?.relations;
 const cuts=plan.relationCuts??[{destinations:plan.destinations}];
 if(!relations?.length||!plan.event.transactionFinalLsn||cuts.length!==relations.length
    ||relations.some((relation,i)=>!relation.recordedNamespace||!relation.recordedRelation
     ||!Object.keys(cuts[i]?.destinations??{}).length||(plan.relationCuts&&cuts[i].relationOid!==relation.relationOid)))return null;
 const name=relation=>relation.recordedNamespace+'.'+relation.recordedRelation;
 return {
  title:(relations.length===1?name(relations[0])+' · ':'')+'TRUNCATE',
  position:'LSN '+plan.event.transactionFinalLsn,
  destinations:relations.length===1?Object.keys(cuts[0].destinations):
   relations.map((relation,i)=>name(relation)+' · '+Object.keys(cuts[i].destinations).join(', '))
 };
};
