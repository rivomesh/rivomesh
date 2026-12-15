window.RivomeshLegacyMessages.brands ??= {};
Object.assign(window.RivomeshLegacyMessages.brands, {
  "KAFKA": {
    "name": "Kafka",
    "mark": [
      "kafka.png",
      "https://kafka.apache.org/"
    ],
    "endpointExample": "kafka://broker.example:9092"
  }
});

Object.assign(window.RivomeshLegacyMessages.brokerWizards, {
  "KAFKA": {
    "source": {
      "label": "Kafka",
      "order": 1,
      "namespace": "kafka",
      "requirements": "kafkaSourceRequirements",
      "configuration": {
        "group": "kafka",
        "fields": {
          "topic": "kafkaSourceTopic",
          "groupId": "kafkaSourceGroup",
          "start": "kafkaSourceStart"
        }
      },
      "staticDestination": true,
      "fields": [
        {
          "name": "kafkaSourceBootstrap",
          "label": "kafkaSourceBootstrap",
          "attributes": {
            "required": true,
            "maxlength": 4096,
            "placeholder": "kafka:9092"
          }
        },
        {
          "name": "kafkaSourceTopic",
          "label": "messageTopic",
          "attributes": {
            "required": true,
            "maxlength": 249,
            "pattern": "[A-Za-z0-9][A-Za-z0-9._\\-]{0,248}"
          }
        },
        {
          "name": "kafkaSourceGroup",
          "label": "kafkaSourceGroup",
          "attributes": {
            "required": true,
            "maxlength": 249,
            "pattern": "[A-Za-z0-9][A-Za-z0-9._\\-]{0,248}"
          }
        },
        {
          "name": "kafkaSourceStart",
          "label": "messageSourceStart",
          "choices": [
            {
              "value": "EARLIEST",
              "label": "messageStartEarliest"
            },
            {
              "value": "LATEST",
              "label": "messageStartLatest"
            }
          ]
        },
        {
          "name": "kafkaSourceSecurity",
          "label": "kafkaSecurity",
          "choices": [
            {
              "value": "PLAINTEXT"
            },
            {
              "value": "SSL"
            },
            {
              "value": "SASL_PLAINTEXT"
            },
            {
              "value": "SASL_SSL"
            }
          ],
          "refresh": true
        },
        {
          "name": "kafkaSourceMechanism",
          "label": "kafkaMechanism",
          "choices": [
            {
              "value": "PLAIN"
            },
            {
              "value": "SCRAM-SHA-256"
            },
            {
              "value": "SCRAM-SHA-512"
            }
          ],
          "conditional": {
            "field": "kafkaSourceSecurity",
            "prefix": "SASL_"
          }
        },
        {
          "name": "kafkaSourceCa",
          "label": "kafkaSourceCa",
          "attributes": {
            "maxlength": 4096,
            "placeholder": "/run/secrets/kafka-ca.pem"
          },
          "conditional": {
            "field": "kafkaSourceSecurity",
            "suffix": "SSL"
          }
        }
      ],
      "nativeRelay": true
    },
    "target": {
      "form": {
        "controls": [
          {
            "order": 3,
            "name": "topic",
            "label": "messageTopic",
            "value": "rivomesh.events"
          },
          {"order": 6, "name": "kafkaPartitions", "label": "kafkaPartitions", "value": "",
           "type": "number", "min": 2, "max": 32, "optional": true},
          {
            "order": 11,
            "name": "securityProtocol",
            "label": "kafkaSecurity",
            "value": "",
            "choices": [
              "PLAINTEXT",
              "SSL",
              "SASL_PLAINTEXT",
              "SASL_SSL"
            ],
            "refresh": true
          },
          {
            "order": 12,
            "name": "saslMechanism",
            "label": "kafkaMechanism",
            "value": "",
            "choices": [
              "PLAIN",
              "SCRAM-SHA-256",
              "SCRAM-SHA-512"
            ]
          }
        ],
        "visible": [
          "topic",
          "routeByKey",
          "kafkaPartitions",
          "securityProtocol"
        ],
        "whenChecked": {"routeByKey": []},
        "optionalNumber": ["kafkaPartitions"],
        "reset": {"routeByKey": false, "kafkaPartitions": ""},
        "text": [
          "topic"
        ],
        "raw": [
          "securityProtocol",
          "saslMechanism"
        ],
        "conditional": {
          "saslMechanism": {
            "field": "securityProtocol",
            "prefix": "SASL_"
          }
        },
        "adjust": {
          "topic": {
            "rejectPrefix": "persistent://",
            "value": "rivomesh.events"
          }
        }
      },
      "label": "Kafka",
      "order": 5,
      "endpointExample": "kafka://127.0.0.1:9092",
      "extraOrder": 5,
      "gaussCapture": true,
      "defaultGaussCapture": true,
      "physicalReceiptReview": {
        "action": "REVIEW_KAFKA_RECEIPTS",
        "label": "review_kafka_receipts",
        "datasetKey": "kafkaReceiptReview"
      }
    },
    "revisionSource": true,
    "savedSecurity": {
      "group": "kafka",
      "sourceSecurity": "PLAINTEXT",
      "brokerField": "additionalBootstrapServers",
      "taskSecurityLabel": "connectionKafkaTaskSecurity",
      "fields": [
        [
          "additionalBootstrapServers",
          "connectionKafkaSourceBrokers",
          null
        ],
        [
          "securityProtocol",
          "kafkaSecurity",
          [
            "PLAINTEXT",
            "SSL",
            "SASL_PLAINTEXT",
            "SASL_SSL"
          ]
        ],
        [
          "saslMechanism",
          "kafkaMechanism",
          [
            "PLAIN",
            "SCRAM-SHA-256",
            "SCRAM-SHA-512"
          ]
        ],
        [
          "tlsTrustCertsFilePath",
          "kafkaSourceCa",
          null
        ]
      ]
    },
    "taskConnection": {
      "fields": [
        "kafkaSourceBootstrap",
        "kafkaSourceSecurity",
        "kafkaSourceMechanism",
        "kafkaSourceCa"
      ]
    },
    "resourceCatalog": {
      "capability": "LOCAL_KAFKA_TOPICS",
      "caption": "explorerTopicsOpen",
      "kind": "TOPIC",
      "sourceField": "kafkaSourceTopic",
      "targetField": "topic"
    }
  }
});

window.RivomeshLegacyMessages.brokerWizards.KAFKA.source.validate=(f,t)=>{
   const addresses=f.kafkaSourceBootstrap.value.split(',').map(address=>address.trim().replace(/^kafka:\/\//,''));
   const valid=addresses.length<=20&&new Set(addresses.map(value=>value.toLowerCase())).size===addresses.length
    &&addresses.every(value=>{const m=/^(?:\[[a-f0-9:.]+\]|[a-z0-9][a-z0-9._-]*):([0-9]{1,5})$/i.exec(value);
     return m&&Number(m[1])>0&&Number(m[1])<=65535;});
   f.kafkaSourceBootstrap.setCustomValidity(valid?'':t('kafkaSourceBootstrapInvalid'));
};

window.RivomeshLegacyMessages.brokerWizards.KAFKA.taskConnection.fill=(fields,definition)=>{
 const settings=definition.roles?.SOURCE?.kafka;
 const endpoint=definition.endpoint.replace(/^kafka:\/\//,'');
 const broker=/(?:\]|[^:]):[0-9]+$/.test(endpoint)?endpoint:endpoint+':9092';
 fields[0].value=[broker,...(settings?.additionalBootstrapServers||[])].join(', ');
 fields[1].value=settings?.securityProtocol||'PLAINTEXT';
 fields[2].value=settings?.saslMechanism||'PLAIN';
 fields[3].value=settings?.tlsTrustCertsFilePath||'';
 fields[1].onchange();
};

window.RivomeshLegacyMessages.brokerWizards.KAFKA.recovery={
 skipHint:destination=>destination?.kafkaSkipAvailable?'recoverySkipKafkaWorkflow':null,
 actions:['REVIEW_KAFKA_RECEIPTS','KAFKA_NOTICE_DISPATCH'],
 kinds:['KAFKA_NOTICE_DISPATCH'],
 create({bridge,text,label,receiptAllowed,paused,base,openReceipt}){
  const {api,t,refresh,requestId}=bridge;
  const kafkaConfiguration=task=>task?.activeConfigurationVersion
   ??(bridge.session()?.ratisTaskCommands?task?.configurationVersion:null);
  const kafkaRecoveryAllowed=task=>receiptAllowed(task)&&(bridge.session()?.taskControlScope==='GLOBAL'||bridge.session()?.ratisKafkaNotices);
  const sequence=/^(0|[1-9][0-9]{0,18})$/,digest=/^[0-9a-f]{64}$/;
  function kafkaReceipt(receipt){
   const proof=receipt.kafkaReview;
   if(receipt.action!=='REVIEW_KAFKA_RECEIPTS'||receipt.status!=='SUCCEEDED')return null;
   if(proof?.status!=='PRECEDING_KAFKA_RECEIPTS_VERIFIED'||proof.target!==receipt.subscriptionId
    ||![proof.epoch,proof.errorGeneration,proof.acknowledgedSequence,proof.failedSequence].every(value=>typeof value==='string'&&sequence.test(value))
    ||!Number.isFinite(Date.parse(proof.observedAt))||!digest.test(proof.observedTopicIdentitySha256||'')
    ||!Array.isArray(proof.nativeReceipts)||!proof.nativeReceipts.length||proof.nativeReceipts.length>256
    ||!proof.nativeReceipts.every(item=>item&&/^[A-Za-z][A-Za-z0-9_]{0,62}$/.test(item.namespace||'')
     &&typeof item.offset==='string'&&sequence.test(item.offset)&&digest.test(item.payloadSha256||'')))
    throw new Error(t('receiptMismatch'));
   const section=text('section'),facts=text('dl'),offsets=text('ul');
   for(const [key,value] of [
    ['kafkaReceiptObservedAt',new Date(proof.observedAt).toLocaleString()],['kafkaReceiptEpoch',proof.epoch],
    ['kafkaReceiptGeneration',proof.errorGeneration],['kafkaReceiptAcknowledged',proof.acknowledgedSequence],
    ['kafkaReceiptFailed',proof.failedSequence],['kafkaReceiptTopic',proof.observedTopicIdentitySha256]
   ])facts.append(label('dt',key),text('dd',value));
   for(const item of proof.nativeReceipts)offsets.append(text('li',item.namespace+' · '+t('kafkaReceiptOffset')+' '+item.offset+' · '+item.payloadSha256));
   section.append(label('h3','kafkaReceiptTitle'),facts,offsets);
   const attempt={REJECTED_BEFORE_SEND:'publicationRejectedBeforeSend',SEND_ATTEMPTED:'publicationSendAttempted',IDLE:'publicationNoAttemptEvidence'}[proof.deliveryAttempt];
   if(attempt)section.append(label('p',attempt));
   return section;
  }
  function kafkaPhysicalReceipt(task,receipt,current){
   const scope=()=>bridge.task(task.id),proof=receipt.kafkaReview;
   const eligible=latest=>receiptAllowed(latest)&&paused(latest)&&bridge.session()?.recoveryReview
    &&typeof kafkaConfiguration(latest)==='string'
    &&latest.destinations?.some(item=>item.id===receipt.subscriptionId&&window.RivomeshLegacyMessages?.brokerWizards?.[item.product]?.target?.physicalReceiptReview);
   if(!proof?.originalFailure||!eligible(scope()))return null;
   const section=text('section'),button=label('button','kafkaPhysicalCheck'),result=text('div');
   section.dataset.kafkaPhysicalReceipt='';result.setAttribute('aria-live','polite');
   button.onclick=async()=>{
    const previous=scope();
    if(!current()||!eligible(previous)||button.disabled)return;
    const revision=previous.revision,version=kafkaConfiguration(previous);
    const responseCurrent=()=>current()&&section.isConnected&&eligible(scope())
     &&scope().revision===revision&&kafkaConfiguration(scope())===version;
    button.disabled=true;result.replaceChildren();
    try{
     const data=await api(base(task)+'/kafka-physical-receipt',{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},
      body:JSON.stringify({expectedRevision:revision,predecessorRequestId:receipt.id})});
     if(!responseCurrent())return;
     const exact=data?.targetId===receipt.subscriptionId&&data?.configurationVersion===version
      &&data?.acknowledgedSequence===proof.acknowledgedSequence;
     if(data?.status==='UNREACHABLE'
      &&((exact&&data.code==='KAFKA_PHYSICAL_RECEIPT_BROKER_UNAVAILABLE')
       ||['OWNER_QUERY_UNAVAILABLE','OWNER_QUERY_FAILED','OWNER_QUERY_TIMEOUT','OWNER_QUERY_EXPIRED'].includes(data.code))){
      result.append(label('p','kafkaPhysicalUnavailable'));return;
     }
     if(!exact)throw new Error(t('receiptMismatch'));
     if(data.status==='MISSING'&&['KAFKA_PHYSICAL_RECEIPT_UNVERIFIED','KAFKA_PHYSICAL_RECEIPT_TOPIC_CHANGED'].includes(data.code)){
      result.append(label('p','kafkaPhysicalMissing'));return;
     }
     if(data.status!=='VERIFIED'||data.code!=='KAFKA_PHYSICAL_RECEIPT_VERIFIED'||!digest.test(data.receiptSha256||'')
      ||![data.publishedAt,data.acknowledgedAt].every(value=>typeof value==='string'&&Number.isFinite(Date.parse(value)))
      ||Date.parse(data.publishedAt)>Date.parse(data.acknowledgedAt))throw new Error(t('receiptMismatch'));
     const details=text('dl');
     for(const [key,value] of [['kafkaPhysicalDigest',data.receiptSha256],['kafkaPhysicalPublished',data.publishedAt],
      ['kafkaPhysicalAcknowledged',data.acknowledgedAt]])details.append(label('dt',key),text('dd',value));
     result.append(label('p','kafkaPhysicalVerified'),details);
    }catch(error){if(responseCurrent())result.append(text('p',error.message,'error'));}
    finally{button.disabled=false;}
   };
   section.append(button,result);return section;
  }
  function kafkaNoticePreflight(task,approval,plan,current){
   const section=text('section'),button=label('button','kafkaNoticePreflight'),result=text('div');
   section.dataset.kafkaNoticePreflight='';result.setAttribute('aria-live','polite');
   const dispatchId=requestId();
   button.onclick=async()=>{
    const revision=plan.task.revision;
    const eligible=()=>{
     const latest=bridge.task(task.id);
     return current()&&section.isConnected&&kafkaRecoveryAllowed(latest)&&paused(latest)&&bridge.session()?.recoveryReview
      &&typeof revision==='string'&&latest.revision===revision;
    };
    if(!eligible()||button.disabled)return;
    button.disabled=true;result.replaceChildren();
    try{
     const check=await api(base(task)+'/kafka-notice-approvals/'+encodeURIComponent(approval.id)+'/preflight',{
      method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},
      body:JSON.stringify({expectedRevision:revision,approvalScopeSha256:approval.approvalScopeSha256})});
     if(!eligible())return;
     const states={VERIFIED:'kafkaPhysicalVerified',MISSING:'kafkaPhysicalMissing',UNREACHABLE:'kafkaPhysicalUnavailable'};
     const status=check?.precedingPhysicalReceipt?.status;
     const ready=check?.status==='SENDER_READY';
     if((!ready&&check?.status!=='SENDER_BLOCKED')||check.executionAuthorized!==false||check.approvalRequestId!==approval.id
      ||check.approvalScopeSha256!==approval.approvalScopeSha256||check.task?.revision!==revision||check.task?.taskId!==task.id
      ||check.task?.configurationVersion!==plan.task.configurationVersion
      ||check.controlTopicId!==plan.controlTopic.topicId||check.payloadSha256!==plan.payloadSha256
      ||check.failure?.failedSequence!==plan.failure.failedSequence||check.failure?.targetId!==plan.controlTopic.targetId
      ||!Object.hasOwn(states,status)||status==='VERIFIED'&&!digest.test(check.precedingPhysicalReceipt.receiptSha256||'')
      ||!Array.isArray(check.blockers)||(ready?(approval.status!=='RECORDED'||status!=='VERIFIED'||check.blockers.length!==0):check.blockers.length===0))
      throw new Error(t('receiptMismatch'));
     const historyMissing=check.blockers.includes('KAFKA_NOTICE_HISTORICAL_OWNERSHIP_UNVERIFIED');
     result.append(label('p',states[status]),label('p',ready?'kafkaNoticeSenderReady':
      historyMissing?'kafkaNoticePreflightBlocked':'kafkaNoticeSenderUnavailable'));
     if(check.blockers.includes('KAFKA_NOTICE_TOPIC_ID_PRODUCE_REQUIRED'))result.append(label('p','kafkaNoticeTopicIdentityRequired'));
     if(ready){
      const send=label('button',plan.terminal?'kafkaSkipExecute':'kafkaNoticeSend'),feedback=text('div');
      feedback.setAttribute('aria-live','polite');
      send.onclick=async()=>{
       if(!eligible()||send.disabled)return;
       send.disabled=true;feedback.replaceChildren();
       try{
        const queued=await api(base(task)+'/kafka-notice-approvals/'+encodeURIComponent(approval.id)+'/dispatch',{
         method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':dispatchId},
         body:JSON.stringify({expectedRevision:revision,approvalScopeSha256:approval.approvalScopeSha256})});
        if(!eligible()||!feedback.isConnected)return;
        if(queued?.kind!=='KAFKA_NOTICE_DISPATCH'||queued.id!==dispatchId||queued.taskId!==task.id
         ||queued.approvalRequestId!==approval.id||queued.approvalScopeSha256!==approval.approvalScopeSha256)
         throw new Error(t('receiptMismatch'));
        const view=label('button','receiptView');
        view.onclick=()=>openReceipt(task,dispatchId);
        feedback.append(text('p',t(queued.status),'badge'),view);
        await refresh();
       }catch(error){
        if(eligible()&&feedback.isConnected)feedback.append(text('p',error.message,'error'));
        send.disabled=false;
       }
      };
      result.append(send,feedback);
     }
    }catch(error){if(eligible())result.append(text('p',error.message,'error'));}
    finally{button.disabled=false;}
   };
   section.append(button,result);return section;
  }
  function kafkaNoticePreview(task,receipt,current){
   const scope=()=>bridge.task(task.id);
   const eligible=latest=>receiptAllowed(latest)&&paused(latest)&&bridge.session()?.recoveryReview
    &&latest.destinations?.some(item=>item.id===receipt.subscriptionId&&item.kafkaNoticePlanningAvailable===true);
   const proof=receipt.kafkaReview;
   if(!proof?.originalFailure||!eligible(scope()))return null;
   const section=text('section'),button=label('button','kafkaNoticePreview'),result=text('div');
   section.dataset.kafkaNoticePreview='';result.setAttribute('aria-live','polite');
   const skipAllowed=kafkaRecoveryAllowed(scope())&&proof.deliveryAttempt==='REJECTED_BEFORE_SEND'
    &&scope()?.destinations?.some(item=>item.id===receipt.subscriptionId&&item.kafkaSkipAvailable===true);
   const skip=text('details'),skipForm=text('form'),reason=text('input'),skipButton=label('button','kafkaSkipPreview');
   const reasonLabel=text('label');
   reason.required=true;reason.minLength=8;reason.maxLength=512;
   reasonLabel.append(label('span','kafkaSkipReason'),reason);skipForm.append(reasonLabel,skipButton);
   skip.append(label('summary','kafkaSkip'),label('p','kafkaSkipWarning'),skipForm);
   const review=async(skipReason=null)=>{
    const activeTask=scope();
    if(!current()||!eligible(activeTask)||button.disabled)return;
    button.disabled=skipButton.disabled=true;result.replaceChildren();
    try{
     const input={expectedRevision:activeTask.revision,predecessorRequestId:receipt.id};
     if(skipReason!==null)input.skipReason=skipReason;
     const data=await api(base(task)+'/kafka-notice-plan',{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':requestId()},
      body:JSON.stringify(input)});
     if(!current()||!section.isConnected||!eligible(scope())||scope().revision!==activeTask.revision)return;
     const plan=data?.plan,topic=plan?.controlTopic,failure=plan?.failure;
     if(data?.status!=='KAFKA_NOTICE_PLAN_REVIEWED'||data?.executionAuthorized!==false
      ||!['KAFKA_NOTICE_GLOBAL_OWNERSHIP_UNVERIFIED','KAFKA_NOTICE_APPROVAL_REQUIRED','KAFKA_NOTICE_WRITER_UNVERIFIED'].includes(data?.publicationBlockCode)
      ||plan?.task?.taskId!==task.id||plan?.predecessorRequestId!==receipt.id||(plan?.terminal?.reason??null)!==skipReason
      ||topic?.targetId!==receipt.subscriptionId||failure?.failedSequence!==proof.failedSequence
      ||!digest.test(data.approvalSha256||'')||!digest.test(plan.payloadSha256||'')
      ||!/^[A-Za-z0-9][A-Za-z0-9._-]{0,248}$/.test(topic.topicName||'')||!/^[A-Za-z0-9_-]{22}$/.test(topic.topicId||''))
      throw new Error(t('receiptMismatch'));
     const details=text('dl');
     for(const [key,value] of [['kafkaNoticeControlTopic',topic.topicName],['kafkaNoticeTopicId',topic.topicId],
      ['kafkaReceiptFailed',failure.failedSequence],['kafkaNoticePayloadSha',plan.payloadSha256],['kafkaNoticePlanSha',data.approvalSha256]])
      details.append(label('dt',key),text('dd',value));
     result.append(label('p',data.publicationBlockCode),details);
     if(skipReason!==null)result.append(label('p','kafkaSkipWarning'),text('p',skipReason));
     const coverage=data.catalogCoverage;
     const coverageCodes={
      KAFKA_NOTICE_CATALOG_SINGLE_TASK_VERIFIED:'VERIFIED_SINGLETON',
      KAFKA_NOTICE_CATALOG_RESTORABLE_ROUTES_VERIFIED:'VERIFIED_AT_REVIEW',
      KAFKA_NOTICE_CATALOG_FIXED_ROUTES_VERIFIED:'VERIFIED_AT_REVIEW',
      KAFKA_NOTICE_CATALOG_PHYSICAL_TOPIC_COLLISION:'CONFLICT',
      KAFKA_NOTICE_CATALOG_NATIVE_IDENTITY_MISSING:'INCOMPLETE',
      KAFKA_NOTICE_CATALOG_RETAINED_REVISION_MISSING:'INCOMPLETE',
      KAFKA_NOTICE_CATALOG_MANAGED_TARGETS_MISSING:'INCOMPLETE',
      KAFKA_NOTICE_CATALOG_REVIEW_LIMIT:'INCOMPLETE'
     };
     if(coverage&&Object.hasOwn(coverageCodes,coverage.code)&&coverageCodes[coverage.code]===coverage.status)
      result.append(label('p',coverage.code));
     const writer=data.writerEntitlement;
     if(writer?.status==='VERIFIED_AT_REVIEW'&&writer.code==='KAFKA_NOTICE_WRITER_EFFECTIVE_PERMISSIONS_VERIFIED')
      result.append(label('p','kafkaNoticeWriterVerified'));
     if(writer?.status==='BLOCKED'&&/^KAFKA_NOTICE_WRITER_[A-Z_]{1,64}$/.test(writer.code||''))
      result.append(label('p','kafkaNoticeWriterBlocked'),text('code',writer.code));
     if(digest.test(data.approvalScopeSha256||'')&&Array.isArray(data.approvalBlockers)){
      const fixed=digest.test(coverage?.fixedHistorySha256||'');
      const approvalId=requestId(),approve=label('button',fixed?'kafkaNoticeApproveFixed':'kafkaNoticeApprove'),approvalResult=text('div');
      approvalResult.setAttribute('aria-live','polite');
      approve.onclick=async()=>{
       if(!current()||!eligible(scope())||scope().revision!==activeTask.revision||approve.disabled)return;
       approve.disabled=true;approvalResult.replaceChildren();
       try{
        const recorded=await api(base(task)+'/kafka-notice-approvals',{method:'POST',
         headers:{'Content-Type':'application/json','X-Request-ID':approvalId},
         body:JSON.stringify({...input,approvalScopeSha256:data.approvalScopeSha256})});
        if(!current()||!approvalResult.isConnected)return;
        if(recorded?.id!==approvalId||recorded?.taskId!==task.id||!['RECORDED','RECORDED_BLOCKED'].includes(recorded?.status)
         ||recorded.executionAuthorized!==false||recorded.approvalScopeSha256!==data.approvalScopeSha256
         ||(recorded.plan?.terminal?.reason??null)!==skipReason)
         throw new Error(t('receiptMismatch'));
        approvalResult.append(label('p',recorded.status==='RECORDED'?'kafkaNoticeApprovedFixed':'kafkaNoticeApprovalRecorded'),text('code',approvalId),kafkaNoticePreflight(task,recorded,plan,current));
       }catch(error){
        if(current()&&approvalResult.isConnected)approvalResult.append(text('p',error.message,'error'));
        approve.disabled=false;
       }
      };
      result.append(label('p',fixed?'kafkaNoticeApprovalFixedNote':'kafkaNoticeApprovalNote'),approve,approvalResult);
     }
    }catch(error){if(current()&&section.isConnected)result.append(text('p',error.message,'error'));}
    finally{button.disabled=skipButton.disabled=false;}
   };
   button.onclick=()=>review();
   skipForm.onsubmit=event=>{event.preventDefault();if(reason.value.trim().length>=8)review(reason.value.trim());};
   section.append(button);
   if(skipAllowed)section.append(skip);
   section.append(result);return section;
  }
  return (task,receipt,current)=>{
   const evidence=kafkaReceipt(receipt);
   return {
    codeLabel:receipt.code==='KAFKA_NOTICE_TRANSACTION_SKIPPED'?'kafkaSkipCompleted':null,
    appendTo(result){
      if(receipt.kind==='KAFKA_NOTICE_DISPATCH'&&receipt.status==='SUCCEEDED'){
       const proof=receipt.nativeReceipt;
       if(!digest.test(proof?.noticeId||'')||!digest.test(proof?.payloadSha256||'')||!/^[A-Za-z0-9_-]{22}$/.test(proof?.topicId||'')
        ||!Number.isSafeInteger(proof?.nativeOffset)||proof.nativeOffset<0)throw new Error(t('receiptMismatch'));
       const details=text('dl');
       for(const [key,value] of [['receiptTarget',proof.targetId],['kafkaReceiptTopic',proof.topicId],
        ['kafkaReceiptOffset',String(proof.nativeOffset)],['kafkaPhysicalDigest',proof.payloadSha256]])
        details.append(label('dt',key),text('dd',value));
       if(receipt.code==='KAFKA_NOTICE_TRANSACTION_SKIPPED'){
        if(!/^[1-9][0-9]{0,18}$/.test(proof.skippedSequence||''))throw new Error(t('receiptMismatch'));
        details.append(label('dt','kafkaSkipSequence'),text('dd',proof.skippedSequence));
       }
       result.append(details);
      }
      if(evidence){
       result.append(evidence);
       const physical=kafkaPhysicalReceipt(task,receipt,current);
       if(physical)result.append(physical);
       const notice=kafkaNoticePreview(task,receipt,current);
       if(notice)result.append(notice);
      }
    }
   };
  };
 }
};

window.RivomeshLegacyMessages.brokerWizards.KAFKA.recovery.register=bridge=>bridge.register({
  review_kafka_receipts:'核对 Kafka 回执',kafkaReceiptTitle:'前一笔已确认事务的 Kafka 回执',
  kafkaReceiptObservedAt:'核对时间',kafkaReceiptEpoch:'任务代次',kafkaReceiptGeneration:'目标错误代次',
  kafkaReceiptAcknowledged:'已确认事务序号',kafkaReceiptFailed:'失败事务序号',kafkaReceiptTopic:'Topic 身份摘要',kafkaReceiptOffset:'位点',
  kafkaPhysicalCheck:'查验物理收据',kafkaPhysicalVerified:'已核实本次故障的确切前序 ACK。',
  kafkaPhysicalMissing:'本次故障的确切前序 ACK 缺少可核实的物理收据。',kafkaPhysicalUnavailable:'暂时无法读取物理收据。',
  kafkaPhysicalDigest:'物理收据摘要',kafkaPhysicalPublished:'日志库发布检查点时间',kafkaPhysicalAcknowledged:'日志库 ACK 时间',
  kafkaNoticePreview:'核对 Kafka 通知计划',kafkaNoticeControlTopic:'专用控制 Topic',kafkaNoticeTopicId:'Topic ID',
  kafkaSkip:'跳过 Kafka 事务',kafkaSkipReason:'跳过原因',kafkaSkipPreview:'核对跳过方案',kafkaSkipExecute:'确认跳过该事务',
  kafkaSkipWarning:'审批并执行后，当前 Kafka 目标会跳过这笔事务并记录一个数据缺口。该操作会推进此订阅的断点。',
  kafkaSkipSequence:'已跳过的事务序号',
  kafkaSkipCompleted:'缺口已登记，订阅断点已推进。',
  KAFKA_NOTICE_CATALOG_FIXED_ROUTES_VERIFIED:'已核对固定 Kafka 主题 ID 和从首次发送起的记录',
  KAFKA_NOTICE_WRITER_UNVERIFIED:'尚未验证通知发送账号和事务能力',
  kafkaNoticePayloadSha:'通知内容摘要',kafkaNoticePlanSha:'计划摘要',
  KAFKA_NOTICE_GLOBAL_OWNERSHIP_UNVERIFIED:'发布受阻。专用 Topic 的全局归属尚未确认。',
  kafkaNoticeWriterVerified:'已核对独立 Kafka 写入身份在这两个 Topic 上的有效权限。',
  kafkaNoticeWriterBlocked:'独立 Kafka 写入身份的权限核对未通过。',
  kafkaNoticeApprove:'登记条件审批',
  kafkaNoticeApprovalNote:'历史物理归属仍待核对。登记审批仅保存本次核对范围，通知不会发送。',
  kafkaNoticeApprovalRecorded:'审批已登记，通知仍未获准发送。',
  kafkaNoticePreflight:'核对发送条件',kafkaNoticePreflightBlocked:'控制 Topic 的历史归属仍待核实，通知继续受阻。',
  kafkaNoticeTopicIdentityRequired:'发送端必须按已审批的物理 Topic UUID 写入，Broker 需支持 UUID 寻址的事务。',
  KAFKA_NOTICE_APPROVAL_REQUIRED:'本次预览已完成，需登记审批后才能发送。',
  kafkaNoticeApproveFixed:'登记审批',kafkaNoticeApprovedFixed:'审批已登记。',
  kafkaNoticeApprovalFixedNote:'已核对历史路由。登记审批后，可单独核对发送条件。',
  kafkaNoticeSenderReady:'已通过发送检查。',kafkaNoticeSenderUnavailable:'发送条件未全部通过。',kafkaNoticeSend:'发送缺口通知',kafka_notice_dispatch:'Kafka 缺口通知发送',
  KAFKA_NOTICE_CATALOG_SINGLE_TASK_VERIFIED:'已核对唯一任务及其唯一配置版本中的 Kafka 目标。',
  KAFKA_NOTICE_CATALOG_RESTORABLE_ROUTES_VERIFIED:'已核对生效和可回退配置当前指向的 Kafka Topic。',
  KAFKA_NOTICE_CATALOG_REVIEW_LIMIT:'管理目录超出这次只读核对的范围。',
  KAFKA_NOTICE_CATALOG_PHYSICAL_TOPIC_COLLISION:'业务 Topic 与专用通知 Topic 指向同一物理资源。',
  KAFKA_NOTICE_CATALOG_NATIVE_IDENTITY_MISSING:'所属节点未提供 Kafka 原生 Topic 标识。',
  KAFKA_NOTICE_CATALOG_RETAINED_REVISION_MISSING:'历史配置仍需补齐物理 Topic 归属证据。',
  KAFKA_NOTICE_CATALOG_MANAGED_TARGETS_MISSING:'其他受管任务或 Kafka 目标仍需补齐物理 Topic 归属证据。',
  KAFKA_NOTICE_PREDECESSOR_REFRESH_REQUIRED:'请在当前任务配置下重新核对 Kafka 回执。',
  PRECEDING_KAFKA_RECEIPTS_VERIFIED:'已核对前一笔 Kafka 回执。',
  KAFKA_RECOVERY_PUBLICATION_UNCERTAIN:'发现后续事务发布记录，无法确认当前投递状态。',
  KAFKA_RECOVERY_PRECEDING_RECEIPT_UNAVAILABLE:'找不到前一笔已确认事务的完整 Kafka 回执。',
  KAFKA_RECOVERY_REQUIRES_PIPELINE_PAUSED:'请先暂停整条同步任务。'
},{
  review_kafka_receipts:'Review Kafka receipts',kafkaReceiptTitle:'Kafka receipts for the preceding acknowledged transaction',
  kafkaReceiptObservedAt:'Reviewed at',kafkaReceiptEpoch:'Pipeline epoch',kafkaReceiptGeneration:'Destination error generation',
  kafkaReceiptAcknowledged:'Acknowledged sequence',kafkaReceiptFailed:'Failed sequence',kafkaReceiptTopic:'Topic identity digest',kafkaReceiptOffset:'Offset',
  kafkaPhysicalCheck:'Check physical receipt',kafkaPhysicalVerified:'Physical receipt verified for the exact preceding ACK.',
  kafkaPhysicalMissing:'No verifiable physical receipt for the exact preceding ACK.',kafkaPhysicalUnavailable:'The physical receipt is temporarily unavailable.',
  kafkaPhysicalDigest:'Physical receipt digest',kafkaPhysicalPublished:'Journal publication checkpoint time',kafkaPhysicalAcknowledged:'Journal ACK time',
  kafkaNoticePreview:'Review Kafka notice plan',kafkaNoticeControlTopic:'Dedicated control topic',kafkaNoticeTopicId:'Topic ID',
  kafkaSkip:'Skip Kafka transaction',kafkaSkipReason:'Reason for the skip',kafkaSkipPreview:'Review transaction skip',kafkaSkipExecute:'Confirm transaction skip',
  kafkaSkipWarning:'Approving and executing the skip records a data gap and advances the checkpoint for this Kafka subscription.',
  kafkaSkipSequence:'Skipped transaction sequence',
  kafkaSkipCompleted:'The gap is recorded and the subscription checkpoint has advanced.',
  KAFKA_NOTICE_CATALOG_FIXED_ROUTES_VERIFIED:'Verified pinned Kafka topic IDs and records from the first send',
  KAFKA_NOTICE_WRITER_UNVERIFIED:'Notice writer permissions or transaction support are unverified',
  kafkaNoticePayloadSha:'Notice payload digest',kafkaNoticePlanSha:'Plan digest',
  KAFKA_NOTICE_GLOBAL_OWNERSHIP_UNVERIFIED:'Publication is blocked until dedicated topic ownership is verified globally.',
  kafkaNoticeWriterVerified:'Verified the effective permissions of the dedicated Kafka writer on these two topics.',
  kafkaNoticeWriterBlocked:'The effective permissions of the dedicated Kafka writer could not be verified.',
  kafkaNoticeApprove:'Record conditional approval',
  kafkaNoticeApprovalNote:'Historical topic ownership needs verification. Recording approval saves the reviewed scope and keeps publication blocked.',
  kafkaNoticeApprovalRecorded:'Approval recorded. Publication is still blocked.',
  kafkaNoticePreflight:'Check sender prerequisites',kafkaNoticePreflightBlocked:'The notice remains blocked until historical control Topic ownership is verified.',
  kafkaNoticeTopicIdentityRequired:'The Kafka broker must support transactional writes addressed to the physical Topic UUID.',
  KAFKA_NOTICE_APPROVAL_REQUIRED:'Preview complete. Record approval before dispatch.',
  kafkaNoticeApproveFixed:'Record approval',kafkaNoticeApprovedFixed:'Approval recorded.',
  kafkaNoticeApprovalFixedNote:'Route history is verified. After recording approval, check the sender prerequisites.',
  kafkaNoticeSenderReady:'Sender prerequisites passed.',kafkaNoticeSenderUnavailable:'Some sender prerequisites remain unmet.',kafkaNoticeSend:'Send gap notice',kafka_notice_dispatch:'Kafka gap notice dispatch',
  KAFKA_NOTICE_CATALOG_SINGLE_TASK_VERIFIED:'Verified the Kafka destination in the sole managed task and its only configuration version.',
  KAFKA_NOTICE_CATALOG_RESTORABLE_ROUTES_VERIFIED:'Verified where active and restorable Kafka configurations point at review time.',
  KAFKA_NOTICE_CATALOG_REVIEW_LIMIT:'The managed catalog exceeds the scope of this read-only review.',
  KAFKA_NOTICE_CATALOG_PHYSICAL_TOPIC_COLLISION:'The business topic and dedicated control topic identify the same physical resource.',
  KAFKA_NOTICE_CATALOG_NATIVE_IDENTITY_MISSING:'The task owner did not provide native Kafka topic identity evidence.',
  KAFKA_NOTICE_CATALOG_RETAINED_REVISION_MISSING:'Historical configurations still require physical topic evidence.',
  KAFKA_NOTICE_CATALOG_MANAGED_TARGETS_MISSING:'Other managed tasks or Kafka destinations still require physical topic evidence.',
  KAFKA_NOTICE_PREDECESSOR_REFRESH_REQUIRED:'Review the Kafka receipts again using the current task configuration.',
  PRECEDING_KAFKA_RECEIPTS_VERIFIED:'Verified the preceding Kafka receipts.',
  KAFKA_RECOVERY_PUBLICATION_UNCERTAIN:'A later publication is visible and its delivery state is uncertain.',
  KAFKA_RECOVERY_PRECEDING_RECEIPT_UNAVAILABLE:'Complete Kafka receipts for the preceding acknowledged transaction are unavailable.',
  KAFKA_RECOVERY_REQUIRES_PIPELINE_PAUSED:'Pause the entire pipeline first.'
});

window.RivomeshLegacyMessages.brokerWizards.KAFKA.target.configurationReadiness={
 key:'fixedKafkaReadiness',
 heading:'configurationKafkaTopicReview',
 scope:'configurationKafkaTopicReadOnly',
 facts:[
  ['observedStartSequence','configurationAdditionSequence'],
  ['earliestOffset','configurationKafkaTopicEarliest'],
  ['latestOffset','configurationKafkaTopicLatest'],
  ['readinessSha256','configurationKafkaTopicEvidence']
 ],
 register:bridge=>bridge.register({
 configurationKafkaTopicReview:'固定 Kafka Topic 预检',
 configurationKafkaTopicReadOnly:'此结果供迁移评审和权限核对使用。',
 configurationKafkaTopicEarliest:'分区最早位点',
 configurationKafkaTopicLatest:'分区最新位点',
 configurationKafkaTopicEvidence:'预检摘要',
 KAFKA_FIXED_TOPIC_PREREQUISITES_OBSERVED:'已核对 Topic 身份、空分区和当前日志切点。',
 KAFKA_FIXED_TOPIC_OWNED:'此 Topic 已有集群归属。请使用未登记的专用 Topic。',
 KAFKA_FIXED_TOPIC_NONEMPTY:'此 Topic 存在历史位点。请为新目标准备一个从未使用的专用 Topic。',
 KAFKA_FIXED_TOPIC_ID_CHANGED:'实际 Topic ID 与配置不同。核对是否重建过 Topic，并更新候选配置。',
 KAFKA_FIXED_TOPIC_MISSING:'未观察到指定 Topic。请核对 Broker、Topic 名及账号的查看权限。',
 KAFKA_FIXED_TOPIC_PARTITION_INVALID:'请使用只有分区 0 的专用 Topic，再次运行预检。',
 KAFKA_FIXED_TOPIC_READ_UNAVAILABLE:'无法核对 Kafka 目录或位点。请检查连接、权限和集群状态。',
 KAFKA_FIXED_TOPIC_STRICT_CLUSTER_REQUIRED:'请在已启用固定 Topic 物理路由的 Ratis 集群中预检。',
 KAFKA_FIXED_TOPIC_PROFILE_INVALID:'保留原任务配置，追加一个预建 Topic 的仅增量 Kafka 目标。'
},{
 configurationKafkaTopicReview:'Fixed Kafka topic review',
 configurationKafkaTopicReadOnly:'Use this result to evaluate the migration and verify permissions.',
 configurationKafkaTopicEarliest:'Earliest partition offset',
 configurationKafkaTopicLatest:'Latest partition offset',
 configurationKafkaTopicEvidence:'Review digest',
 KAFKA_FIXED_TOPIC_PREREQUISITES_OBSERVED:'Topic identity, empty partition and current journal cut were verified.',
 KAFKA_FIXED_TOPIC_OWNED:'This topic has a cluster owner. Use a dedicated topic without an existing claim.',
 KAFKA_FIXED_TOPIC_NONEMPTY:'This topic has offset history. Provision an unused dedicated topic for the new destination.',
 KAFKA_FIXED_TOPIC_ID_CHANGED:'The broker returned a different topic ID. Check whether the topic was recreated and update the candidate.',
 KAFKA_FIXED_TOPIC_MISSING:'The topic was not observed. Check the broker address, topic name and catalog permissions.',
 KAFKA_FIXED_TOPIC_PARTITION_INVALID:'Use a dedicated topic with partition 0 only and run the review again.',
 KAFKA_FIXED_TOPIC_READ_UNAVAILABLE:'Kafka catalog or offsets could not be verified. Check connectivity, privileges and cluster status.',
 KAFKA_FIXED_TOPIC_STRICT_CLUSTER_REQUIRED:'Run this review in a Ratis cluster configured for fixed physical topic routing.',
 KAFKA_FIXED_TOPIC_PROFILE_INVALID:'Keep the existing task configuration and append one changes-only Kafka destination with a pre-created topic.'
})
};

Object.assign(window.RivomeshLegacyMessages.messages.zh, {
  "kafkaPartitions": "预建 Kafka Topic 分区数（可选，2–32）",
  "KAFKA_PARTITION_COUNT_INVALID": "请填写 2 到 32 的分区数，或留空使用单分区。",
  "KAFKA_PARTITION_PROFILE_INCOMPATIBLE": "多分区档案适用于数据库事件发布。固定 Topic 追加、转发和恢复通知使用原有档案。",
  "KAFKA_PARTITION_TOPIC_CHANGED": "原 Kafka Topic 的 UUID 或分区布局发生变化。请按切换计划处理。",
  "KAFKA_PARTITION_TOPIC_NONEMPTY": "预建 Topic 已有其他记录，请使用专用空 Topic。",
  "KAFKA_PARTITION_RECEIPT_CHANGED": "有 Kafka 分区的确认记录缺失或变化。请核对原始位点。",
  "KAFKA_APPEND_RECEIPT_CHANGED": "Kafka 已确认的原生记录发生变化。请恢复原 Topic 的数据并核对回执。",
  "adapterRecovery_NATIVE_KAFKA_PRECEDING_COMMIT": "Kafka 原生前序 COMMIT",
  "adapterRecovery_MANAGED_PHYSICAL_KAFKA": "托管 Kafka 物理 Topic 审批发送",
  "kafkaSourceBootstrap": "Broker 地址（主机:端口，多个用逗号分隔）",
  "kafkaSourceGroup": "此任务专用的消费组",
  "kafkaSourceCa": "CA 证书（可选，选择文件版本或填写执行节点绝对路径）",
  "kafkaSourceRequirements": "使用已创建的 Kafka Topic 和专用消费组。可以保留原始消息转发到 Kafka，或追加到 PostgreSQL。重启后从保存的分区位点继续。",
  "kafkaSourceBootstrapInvalid": "请填写 1–20 个不同的 Broker 地址，例如 kafka:9092。",
  "kafkaSecurity": "Kafka 连接认证",
  "kafkaMechanism": "Kafka SASL 机制",
  "KAFKA_AUTO_CREATION_MUST_BE_DISABLED": "请在全部 Kafka Broker 关闭自动建 Topic，并允许读取该配置；服务仍可显式首次创建。",
  "connectionKafkaSourceBrokers": "其他 Broker 地址（主机:端口，逗号分隔）",
  "CONNECTION_KAFKA_PROFILE_INVALID": "核对 Kafka 的 Broker 地址、协议、认证和 CA 路径。",
  "CONNECTION_KAFKA_DESTINATION_PROFILE_REQUIRED": "请编辑 Kafka 目标连接，设置安全协议与 SASL 机制后重新测试。",
  "connectionKafkaTaskSecurity": "在任务中配置",
  "explorer_TOPIC": "Kafka 主题",
  "CONNECTION_EXPLORER_KAFKA_SECURITY_UNAVAILABLE": "Kafka 主题浏览仅支持无需凭据的明文连接。可在任务配置中直接填写主题名称。",
  "recoverySkipKafkaWorkflow": "此目标使用 Kafka 专用的回执审阅与缺口通知流程。"
});

Object.assign(window.RivomeshLegacyMessages.messages.en, {
  "kafkaPartitions": "Precreated Kafka topic partitions (optional, 2–32)",
  "KAFKA_PARTITION_COUNT_INVALID": "Enter 2 to 32 partitions or leave the field blank for one partition.",
  "KAFKA_PARTITION_PROFILE_INCOMPATIBLE": "The partitioned profile publishes database events. Fixed topic append, relay and recovery notices use their existing profiles.",
  "KAFKA_PARTITION_TOPIC_CHANGED": "The original Kafka topic UUID or partition layout changed. Follow the target cutover plan.",
  "KAFKA_PARTITION_TOPIC_NONEMPTY": "The configured topic already contains other records. Use a dedicated empty topic.",
  "KAFKA_PARTITION_RECEIPT_CHANGED": "A confirmed Kafka partition record is missing or changed. Verify the original offsets.",
  "KAFKA_APPEND_RECEIPT_CHANGED": "A confirmed Kafka record changed. Restore the original topic data and review the receipt.",
  "adapterRecovery_NATIVE_KAFKA_PRECEDING_COMMIT": "Native Kafka preceding COMMIT",
  "adapterRecovery_MANAGED_PHYSICAL_KAFKA": "Approved dispatch to a managed physical Kafka Topic",
  "kafkaSourceBootstrap": "Broker addresses (host:port, comma-separated)",
  "kafkaSourceGroup": "Consumer group dedicated to this task",
  "kafkaSourceCa": "CA certificate (optional, select a version or enter an absolute worker path)",
  "kafkaSourceRequirements": "Use a pre-created Kafka topic and a dedicated consumer group. Forward raw records to Kafka or append them to PostgreSQL. Restart resumes from saved partition positions.",
  "kafkaSourceBootstrapInvalid": "Enter 1–20 distinct broker addresses, for example kafka:9092.",
  "kafkaSecurity": "Kafka security protocol",
  "kafkaMechanism": "Kafka SASL mechanism",
  "KAFKA_AUTO_CREATION_MUST_BE_DISABLED": "Disable automatic topic creation on every Kafka broker and allow reading that configuration. Explicit first-time creation remains available.",
  "connectionKafkaSourceBrokers": "Additional broker addresses (host:port, comma-separated)",
  "CONNECTION_KAFKA_PROFILE_INVALID": "Check Kafka brokers, protocol, authentication and CA path.",
  "CONNECTION_KAFKA_DESTINATION_PROFILE_REQUIRED": "Edit the Kafka destination connection to set its security protocol and SASL mechanism, then test again.",
  "connectionKafkaTaskSecurity": "Configure in the task",
  "explorer_TOPIC": "Kafka topics",
  "CONNECTION_EXPLORER_KAFKA_SECURITY_UNAVAILABLE": "Kafka browsing supports credential-free PLAINTEXT connections. Enter the topic name directly in the task configuration.",
  "recoverySkipKafkaWorkflow": "Use the Kafka receipt review and gap notice workflow for this destination."
});
