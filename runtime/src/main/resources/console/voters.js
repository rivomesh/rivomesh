(()=>{
'use strict';
const bridge=window.RivomeshConfiguration;
const $=id=>document.getElementById(id);
const t=key=>bridge.t(key);
const text=(tag,value,className)=>{
 const element=document.createElement(tag);element.textContent=value;
 if(className)element.className=className;
 return element;
};
const endpoint='/nodes/voters';
let ticket=0,roster=null,last=null,inFlight=false,timer=null,retry=null,visible=false;

bridge.register({
 votersTitle:'Ratis 投票节点',votersJoin:'批准节点入群',votersNodeId:'节点 ID',votersAddress:'Raft 地址（主机:端口）',
 votersCertificate:'证书 SHA-256 指纹',votersPairingCode:'一次性入群凭据',votersRemove:'移除投票节点',
 votersConfirmRemoval:'确认移除投票节点？该节点的证书将失效，并且需要先迁移所有已归属任务。',
 votersRetired:'已移除节点',votersPending:'等待多数派提交和节点追平',votersJoined:'已加入并可投票',votersRemoved:'已移除，原证书已撤销',
 CONTROL_VOTER_PAIRING_REFUSED:'候选节点拒绝入群凭据或身份。请检查节点 ID、地址和凭据。',
 CONTROL_VOTER_PAIRING_UNAVAILABLE:'无法连接候选节点。请检查双向 TLS、证书指纹和网络。',
 CONTROL_VOTER_CONFIGURATION_CHANGED:'成员配置已变化。请刷新后重新核对。',
 CONTROL_VOTER_TASKS_REMAIN:'此节点还有归属任务。请先完成任务迁移。',
 CONTROL_VOTER_CHANGE_PENDING:'已有一个成员变更正在处理。',
 CONTROL_VOTER_CERTIFICATE_RETIRED:'此节点证书已被撤销。请使用新证书和新数据目录。',
 CONTROL_VOTER_DRAINING:'该节点正在下线，暂时无法放置新任务。'
},{
 votersTitle:'Ratis voting members',votersJoin:'Approve a joining node',votersNodeId:'Node ID',votersAddress:'Raft address (host:port)',
 votersCertificate:'Certificate SHA-256 fingerprint',votersPairingCode:'One-time pairing credential',votersRemove:'Remove voter',
 votersConfirmRemoval:'Remove this voter? Its credential will be revoked. Transfer its assigned tasks first.',
 votersRetired:'Removed nodes',votersPending:'Waiting for replication catch-up and quorum commit',votersJoined:'Joined and voting',votersRemoved:'Removed and credential revoked',
 CONTROL_VOTER_PAIRING_REFUSED:'The candidate rejected its pairing credential or identity. Check its ID, address and credential.',
 CONTROL_VOTER_PAIRING_UNAVAILABLE:'The candidate could not be reached. Check mutual TLS, certificate fingerprint and network access.',
 CONTROL_VOTER_CONFIGURATION_CHANGED:'Membership changed. Reload and review the current roster.',
 CONTROL_VOTER_TASKS_REMAIN:'This node still owns tasks. Transfer them before removal.',
 CONTROL_VOTER_CHANGE_PENDING:'A membership change is in progress.',
 CONTROL_VOTER_CERTIFICATE_RETIRED:'This member certificate was retired. Use a new certificate and data directory.',
 CONTROL_VOTER_DRAINING:'This voter is being removed and cannot accept new task placement.'
});

function permitted(){return bridge.session()?.ratisDynamicVoters===true&&bridge.can('ACCOUNT_ADMIN');}
function render(){
 const section=$('voters-panel'),list=$('voters-list');
 section.classList.toggle('hidden',!permitted());
 list.replaceChildren();
 const pending=roster?.pending;
 $('voters-submit').disabled=inFlight||!roster||Boolean(pending);
 for(const voter of roster?.voters??[]){
  const line=text('li',voter.id+' · '+voter.address);
  const remove=text('button',t('votersRemove'),'quiet');
  remove.type='button';remove.dataset.voterId=voter.id;
  remove.disabled=inFlight||Boolean(pending)||roster.voters.length<2;
  remove.onclick=()=>{if(window.confirm(t('votersConfirmRemoval')+' '+voter.id))change({action:'REMOVE',nodeId:voter.id});};
  line.append(remove);list.append(line);
 }
 const outcome=pending??last;
 const states={PENDING:'votersPending',JOINED:'votersJoined',REMOVED:'votersRemoved'};
 $('voters-status').textContent=outcome&&states[outcome.status]
  ?[outcome.nodeId,t(states[outcome.status]),outcome.requestId].join(' · '):'';
 $('voters-progress').textContent=pending&&roster.problem?bridge.explain(roster.problem):'';
 $('voters-retired').textContent=roster?.retiredNodeIds?.length
  ?t('votersRetired')+' · '+roster.retiredNodeIds.join(', '):'';
}

async function load(){
 if(!visible||!permitted()||inFlight)return;
 clearTimeout(timer);
 const current=++ticket,previous=roster?.pending?.requestId??last?.requestId;
 try{
  const snapshot=await bridge.api(endpoint);
  if(current!==ticket)return;
  roster=snapshot;
  if(previous&&!snapshot.pending){
   const receipt=await bridge.api(endpoint+'/'+encodeURIComponent(previous));
   if(current!==ticket)return;
   last=receipt;
  }
  render();
 }catch(error){if(current===ticket)$('voters-error').textContent=error.message;}
 finally{
  if(current===ticket&&visible&&roster?.pending)timer=setTimeout(load,1600);
 }
}

async function change(action){
 if(inFlight||!roster||roster.pending||!permitted())return;
 const body=JSON.stringify({...action,expectedRevision:roster.revision});
 if(retry?.body!==body)retry={body,id:bridge.requestId()};
 const current=++ticket;clearTimeout(timer);
 inFlight=true;$('voters-error').textContent='';render();
 try{
  const receipt=await bridge.api(endpoint,{method:'POST',headers:{'Content-Type':'application/json','X-Request-ID':retry.id},body});
  if(current!==ticket)return;
  last=receipt;retry=null;
  $('voters-form').reset();
 }catch(error){
  if(current===ticket)$('voters-error').textContent=error.message;
 }finally{
  if(current===ticket){
   inFlight=false;
   render();
   await load();
  }
 }
}

function setVisible(value){
 visible=value;
 if(!value)clearTimeout(timer);
 else load();
}
function reset(){
 ticket++;clearTimeout(timer);roster=null;last=null;retry=null;inFlight=false;visible=false;
 $('voters-form').reset();$('voters-error').textContent='';render();
}
$('voters-form').addEventListener('submit',event=>{
 event.preventDefault();
 change({action:'JOIN',nodeId:$('voters-node').value.trim(),address:$('voters-address').value.trim(),
  certificateSha256:$('voters-certificate').value.trim(),pairingCode:$('voters-code').value.trim()});
});
window.RivomeshVoters={load,render,reset,setVisible};
})();
