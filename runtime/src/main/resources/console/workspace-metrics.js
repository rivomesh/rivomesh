(()=>{
'use strict';
const bridge=window.RivomeshConfiguration,t=bridge.t;
bridge.register({
 workspaceMetrics:'查看指标',workspaceMetricsScope:'按小时保留 30 天的采样记录。',
 workspaceMetricsCollector:'采集节点',workspaceMetricsOwnerScope:'此处显示当前任务所属节点的记录。任务迁移前的记录可能位于原节点。',
 workspaceMetricsAssignmentScope:'显示任务本次分配期间的采样。更早的记录可能位于原节点。',
 workspaceMetricsLegacyScope:'显示本节点保留的早期采样。采集时尚未跟踪任务分配。',
 workspaceMetricsDeliveryScope:'目标确认耗时按采集节点保留。',
 workspaceMetricsHistoryAssignment:'任务分配',workspaceMetricsCurrentAssignment:'本次分配',workspaceMetricsPriorAssignment:'历史分配',
 workspaceMetricsPriorScope:'这里显示所选历史分配的采样。',workspaceMetricsEarlierOmitted:'有更早的分配无法从当前历史中核对。',
 workspaceMetricsNodeScope:'此处显示该节点本地采集的记录。',
 workspaceMetricsPeriod:'时间范围',workspaceMetricsMetric:'指标',
 pending_transactions:'待处理事务',journal_pending_bytes:'积压日志大小',
 delivery_latency_ms:'目标确认耗时',running_workers:'本节点运行中的 Worker',
 heap_used_bytes:'管理服务 JVM 堆使用量',process_cpu_nanos:'管理服务 JVM 累计 CPU 时间',
 workspaceLifecycleTime:'观察时间',workspaceLifecycleEvent:'事件',workspaceLifecycleTask:'任务',
 workspaceLifecycleExit:'退出码',workspaceLifecycleEmpty:'所选时间内暂无已记录的进程事件。',
 workspaceLifecycleMore:'列表显示最近 50 条事件。上方统计覆盖所选时间内已记录的全部事件。',
 workspaceSampleTime:'最近一次采样',workspaceSampleStale:'已超过 3 分钟未采样。',
 workspaceSampleMissing:'所选时间内无采样。请检查进程是否运行，或该 JVM 是否支持此指标。',
 'lifecycle.START_ATTEMPT':'启动尝试','lifecycle.START_FAILED':'启动失败','lifecycle.READY':'就绪',
 'lifecycle.EXITED':'退出','lifecycle.RESTARTED':'重启',
 WORKSPACE_METRICS_NO_LOCAL_SERIES:'当前节点没有这项指标。请访问实际执行任务的节点，或等待产生首个样本。',
 WORKSPACE_METRICS_NODE_UNAVAILABLE:'所选节点暂时无法提供历史指标。节点恢复后请重试。',
 WORKSPACE_METRIC_INVALID:'请选择适用于当前对象的指标。',
 WORKSPACE_METRICS_RANGE_INVALID:'请选择 1 至 30 天的时间范围。',
 WORKSPACE_METRICS_UNAVAILABLE:'此节点暂时无法读取指标。'
},{
 workspaceMetrics:'View metrics',workspaceMetricsScope:'Hourly samples are kept for 30 days.',
 workspaceMetricsCollector:'Collecting node',workspaceMetricsOwnerScope:'This view shows samples from the current task owner. Earlier samples may be on the previous owner.',
 workspaceMetricsAssignmentScope:'This view shows samples from the current assignment. Earlier samples may be on the previous executor.',
 workspaceMetricsLegacyScope:'This node retained these earlier samples before assignment tracking began.',
 workspaceMetricsDeliveryScope:'Each collecting node retains its destination acknowledgement times.',
 workspaceMetricsHistoryAssignment:'Task assignment',workspaceMetricsCurrentAssignment:'Current assignment',workspaceMetricsPriorAssignment:'Earlier assignment',
 workspaceMetricsPriorScope:'This view shows samples from the selected earlier assignment.',workspaceMetricsEarlierOmitted:'Some earlier assignments cannot be verified from the retained history.',
 workspaceMetricsNodeScope:'This view shows samples collected by this node.',
 workspaceMetricsPeriod:'Time range',workspaceMetricsMetric:'Metric',
 pending_transactions:'Pending transactions',journal_pending_bytes:'Journal backlog size',
 delivery_latency_ms:'Destination acknowledgement time',running_workers:'Workers running on this node',
 heap_used_bytes:'Management JVM heap used',process_cpu_nanos:'Management JVM cumulative CPU time',
 workspaceLifecycleTime:'Observed at',workspaceLifecycleEvent:'Event',workspaceLifecycleTask:'Task',
 workspaceLifecycleExit:'Exit code',workspaceLifecycleEmpty:'No process events were recorded in this time range.',
 workspaceLifecycleMore:'The list shows the 50 most recent events. Totals cover all recorded events in this time range.',
 workspaceSampleTime:'Last sample',workspaceSampleStale:'No sample in the last 3 minutes.',
 workspaceSampleMissing:'No samples in this time range. Check whether the process is running and its JVM supports this metric.',
 'lifecycle.START_ATTEMPT':'Start attempts','lifecycle.START_FAILED':'Start failures','lifecycle.READY':'Ready',
 'lifecycle.EXITED':'Exits','lifecycle.RESTARTED':'Restarts',
 WORKSPACE_METRICS_NO_LOCAL_SERIES:'This node has no series for this metric. Open the task’s executor or wait for the first sample.',
 WORKSPACE_METRICS_NODE_UNAVAILABLE:'The selected node cannot serve historical metrics right now. Retry when it returns.',
 WORKSPACE_METRIC_INVALID:'Select a metric for this subject.',
 WORKSPACE_METRICS_RANGE_INVALID:'Choose a time range between 1 and 30 days.',
 WORKSPACE_METRICS_UNAVAILABLE:'This node cannot read metrics right now.'
});
const roleMetrics=[
 ['heap_used_bytes','bytes','堆使用量','Heap used'],
 ['heap_max_bytes','bytes','堆上限','Maximum heap'],
 ['threads',null,'平台线程数','Platform threads'],
 ['gc_millis','milliseconds','垃圾回收累计时间','Cumulative garbage-collection time'],
 ['cpu_nanos','nanoseconds','进程累计 CPU 时间','Cumulative process CPU time'],
 ['uptime_ms','milliseconds','进程运行时长','Process uptime'],
 ['lifecycle',null,'启动与退出记录','Starts and exits']
];
const roles=['Controller','Agent','Worker'],roleOptions={},labelsZh={},labelsEn={};
for(const role of roles){
 const prefix=role.toLowerCase()+'_';
 roleOptions[role]=roleMetrics.map(([name,quantity,zh,en])=>{
  const id=prefix+name;
  labelsZh[id]=role+' · '+zh;labelsEn[id]=role+' · '+en;
  return [id,quantity];
 });
}
bridge.register(labelsZh,labelsEn);
const metrics={
 flow:[['pending_transactions'],['journal_pending_bytes','bytes'],...roleOptions.Worker],
 subscription:[['pending_transactions'],['delivery_latency_ms','milliseconds']],
 node:[['running_workers'],...roleOptions.Controller,...roleOptions.Agent,roleOptions.Worker.at(-1),
  ['heap_used_bytes','bytes'],['process_cpu_nanos','nanoseconds']]
};
const lifecycleEvents=['START_ATTEMPT','START_FAILED','READY','EXITED','RESTARTED'];
const ownerCoverage=new Map([
 ['OWNER_ASSIGNMENT','workspaceMetricsAssignmentScope'],['LEGACY_UNBOUND','workspaceMetricsLegacyScope'],
 ['LOCAL_DELIVERY','workspaceMetricsDeliveryScope']
]);
let current=null;
function text(tag,value='',className=''){
 const node=document.createElement(tag);node.textContent=value;if(className)node.className=className;return node;
}
function chooser(labelKey,options){
 const label=text('label','','workspace-metrics-field'),caption=text('span',t(labelKey)),select=text('select');
 label.append(caption,select);
 for(const [value,key] of options){
  const item=text('option',t(key));item.value=value;item.dataset.metricLabel=key;select.append(item);
 }
 return {label,caption,select,labelKey};
}
function close(){
 if(!current)return;
 const {dialog,content}=current;current=null;
 window.RivomeshConnectionMetrics.clear(content);dialog.close();dialog.remove();
}
function readableTime(value){return new Date(value).toLocaleString();}
function renderLifecycle(content,response,scope){
 window.RivomeshConnectionMetrics.clear(content);
 const summary=text('dl','','connection-metrics-summary');
 for(const event of lifecycleEvents){
  const fact=text('div');
  fact.append(text('dt',t('lifecycle.'+event)),text('dd',String(response.totals?.[event]??0)));
  summary.append(fact);
 }
 content.append(summary);
 if(!response.events?.length){content.append(text('p',t('workspaceLifecycleEmpty'),'subtle'));return;}
 const worker=response.role==='WORKER',includeTask=worker&&scope==='node';
 const frame=text('div','','connection-metrics-table-scroll'),table=text('table'),head=text('thead'),headRow=text('tr'),body=text('tbody');
 frame.tabIndex=0;frame.setAttribute('role','region');frame.setAttribute('aria-label',t('workspaceLifecycleEvent'));
 const columns=['workspaceLifecycleTime','workspaceLifecycleEvent'];
 if(includeTask)columns.push('workspaceLifecycleTask');
 if(worker)columns.push('workspaceLifecycleExit');
 for(const key of columns){
  const title=text('th',t(key));title.scope='col';headRow.append(title);
 }
 for(const event of response.events){
  const row=text('tr');
  row.append(text('td',readableTime(event.observedAt)),text('td',t('lifecycle.'+event.event)));
  if(includeTask)row.append(text('td',event.taskId||'—'));
  if(worker)row.append(text('td',event.exitCode==null?'—':String(event.exitCode)));
  body.append(row);
 }
 head.append(headRow);table.append(head,body);frame.append(table);content.append(frame);
 if(response.moreEvents)content.append(text('p',t('workspaceLifecycleMore'),'subtle'));
}
function render(){
 if(!current)return;
 const {title,name,description,content,metric,days,assignment,historyGap,choice,status,response}=current;
 title.textContent=t('workspaceMetrics')+' · '+name;
 const coverage=response?.coverage==='OWNER_LOCAL'?' '+t(ownerCoverage.get(response.seriesProvenance)||'workspaceMetricsOwnerScope'):
  response?.coverage==='PRIOR_ASSIGNMENT'?' '+t('workspaceMetricsPriorScope'):
  response?.coverage==='NODE_LOCAL'?' '+t('workspaceMetricsNodeScope'):'';
 description.replaceChildren();
 if(response?.nodeId){
  const collector=text('span','','workspace-metrics-collector');
  collector.append(t('workspaceMetricsCollector')+' ',text('code',response.nodeId));
  description.append(collector);
 }
 const scope=text('span',t('workspaceMetricsScope')+coverage,'workspace-metrics-retention');
 description.append(scope);
 for(const field of [metric,days]){
  field.caption.textContent=t(field.labelKey);
  for(const item of field.select.options)item.textContent=t(item.dataset.metricLabel);
 }
 assignment.caption.textContent=t(assignment.labelKey);
 assignment.container.hidden=current.priorAssignments.length===0;
 assignment.select.replaceChildren(new Option(t('workspaceMetricsCurrentAssignment'),''),
  ...current.priorAssignments.map((previous,index)=>new Option(t('workspaceMetricsPriorAssignment')+' '+(index+1)+' · '+previous.nodeId,previous.id)));
 assignment.select.value=current.selection;
 historyGap.hidden=!current.earlierAssignmentsOmitted;
 historyGap.textContent=t('workspaceMetricsEarlierOmitted');
 if(status||!response){
  const message=text('p',status||t('pending'),status?'callout warning':'subtle');
  message.setAttribute('role','status');content.replaceChildren(message);return;
 }
 if(response.kind==='LIFECYCLE'){
  renderLifecycle(content,response,current.scope);return;
 }
 if(response.sampleState==='MISSING'){
  content.replaceChildren(text('p',t('workspaceSampleMissing'),'callout warning'));return;
 }
 window.RivomeshConnectionMetrics.render(content,response,{labelKey:choice[0],quantity:choice[1],summary:true});
 if(response.sampleState){
  const fresh=response.sampleState==='RECENT';
  const message=response.lastSampleAt?t('workspaceSampleTime')+' · '+readableTime(response.lastSampleAt):'';
  const detail=fresh?'':t('workspaceSampleStale');
  content.prepend(text('p',[message,detail].filter(Boolean).join(' · '),fresh?'subtle':'callout warning'));
 }
}
function open(path,parameters,name,scope){
 close();
 const dialog=text('dialog','','managed-dialog workspace-metrics-dialog'),title=text('h2'),
  description=text('div','','subtle workspace-metrics-scope'),content=text('section','','workspace-metrics-content');
 title.id='workspace-metrics-title';dialog.setAttribute('aria-labelledby',title.id);
 const exit=text('button','×','quiet');exit.type='button';exit.setAttribute('aria-label',t('connectionClose'));exit.onclick=close;
 dialog.addEventListener('cancel',event=>{event.preventDefault();close();});
 const metric=chooser('workspaceMetricsMetric',metrics[scope].map(([id])=>[id,id]));
 const days=chooser('workspaceMetricsPeriod',[[1,'connectionDay'],[7,'connectionWeek'],[30,'connectionMonth']]);
 const assignment=chooser('workspaceMetricsHistoryAssignment',[]),historyGap=text('p','','subtle workspace-metrics-history-gap');
 assignment.container=text('div','','workspace-metrics-assignment');assignment.container.append(assignment.label);
 days.select.value='7';
 const fields=text('div','','workspace-metrics-fields');fields.append(metric.label,days.label,assignment.container);
 bridge.layoutDialog(dialog,title,exit,[description,fields,historyGap,content]);document.body.append(dialog);
 const state={dialog,title,description,content,metric,days,assignment,historyGap,name,scope,status:null,response:null,version:0,
  priorAssignments:[],earlierAssignmentsOmitted:false,selection:''};
 current=state;
 async function load(){
  const version=++state.version;
  state.choice=metrics[scope].find(([id])=>id===metric.select.value);
  state.status=null;state.response=null;render();
  const query=new URLSearchParams({...parameters,metric:metric.select.value,days:days.select.value});
  if(state.selection)query.set('assignment',state.selection);
  try{
   const response=await bridge.resourceApi(path+'?'+query);
   if(current===state&&version===state.version){
    state.response=response;
    if(!state.selection){
     state.priorAssignments=response.priorAssignments||[];
     state.earlierAssignmentsOmitted=response.earlierAssignmentsOmitted===true;
    }
   }
  }catch(error){if(current===state&&version===state.version)state.status=error.message;}
  if(current===state&&version===state.version)render();
 }
 days.select.onchange=load;
 assignment.select.onchange=()=>{state.selection=assignment.select.value;load();};
 metric.select.onchange=()=>{
  state.selection='';state.priorAssignments=[];state.earlierAssignmentsOmitted=false;load();
 };
 bridge.showManagedDialog(dialog);load();
}
function button(path,parameters,name,scope){
 const action=text('button',t('workspaceMetrics'),'quiet');action.type='button';
 action.dataset.workspaceMetrics=scope;action.onclick=()=>open(path,parameters,name,scope);
 return action;
}
window.RivomeshWorkspaceMetrics={button,close,render};
})();
