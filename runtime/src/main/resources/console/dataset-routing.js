// The wizard freezes concrete source names and destinations. All row evaluation stays in the engine.
(() => {
'use strict';
const atom=['HASH_MOD','MODULO','RANGE','LIST','TIME_WINDOW'];
const kinds=['SINGLE',...atom,'PIPELINE','FIRST_MATCH'];
const lines=value=>value.split(/\r?\n/).map(v=>v.trim()).filter(Boolean);
function matches(pattern,name){
 let i=0,j=0,star=-1,next=0;
 while(i<name.length){
  if(pattern[j]==='*'){star=j++;next=i;}
  else if(pattern[j]==='?'||pattern[j]===name[i]){i++;j++;}
  else if(star>=0){j=star+1;i=++next;}
  else return false;
 }
 while(pattern[j]==='*')j++;
 return j===pattern.length;
}
function editor({text,t,zh,config,databases}){
 const tr=(cn,en)=>zh()?cn:en;
 const el=(tag,cls,value='')=>text(tag,value,cls);
 const button=(where,title,click)=>{
  const btn=el('button','quiet',title);btn.type='button';btn.onclick=click;where.append(btn);return btn;
 };
 const panel=el('details','dataset-routing');
 panel.dataset.routeEditor='';
 const title=el('summary','',t('datasetRouting'));title.dataset.i18n='datasetRouting';panel.append(title);
 function field(parent,key,name,kind='text',choices=[],initial=''){
  const label=el('label'),caption=el('span','',name);
  const input=el(['select','textarea'].includes(kind)?kind:'input');
  if(input.tagName==='INPUT')input.type=kind;
  if(kind==='textarea')input.rows=3;
  if(kind==='checkbox')label.className='ds-check';
  for(const [value,display] of choices){const option=el('option','',display);option.value=value;input.append(option);}
  if(initial!=='')input.value=initial;
  if(key)input.dataset.datasetField=key;
  label.append(...(kind==='checkbox'?[input,caption]:[caption,input]));parent.append(label);
  return input;
 }
 const enabled=field(panel,'enabled',t('datasetEnable'),'checkbox');
 const body=el('div','ds-body');panel.append(body);
 const grid=parent=>{const group=el('div','form-grid');parent.append(group);return group;};
 const section=label=>{const group=el('section','ds-section');group.append(el('h4','',label));body.append(group);return group;};
 const choices=(values,start)=>values.map((key,i)=>[key,t('datasetLabels')[start+i]]);
 const select=(parent,key,name,items,start,initial)=>field(parent,key,t(name),'select',choices(items,start),initial);
 const show=(input,on)=>{input.parentElement.hidden=!on;};
 const error=message=>{throw new Error(message||t('datasetInvalid'));};
 const json=input=>{try{return JSON.parse(input.value);}catch{error(tr('JSON 格式有误，请检查引号和逗号。','Invalid JSON. Check quotes and commas.'));}};
 const sources=section(tr('1　来源表','1　Source tables'));
 const pick=button(sources,tr('从目录选择','Browse catalog'),()=>window.RivomeshConnections.pickDatasetTables(pick,names=>{
  setTables(names);explicitEmpty=false;refresh();return pick;
 }));
 const inputs=field(sources,'inputs',t('datasetInputs'),'textarea');
 inputs.placeholder='sales.orders_00\nsales.orders_01';
 const tableTools=el('div','ds-actions');sources.append(tableTools);
 const pattern=field(tableTools,'pattern',tr('匹配候选表（* 或 ?）','Match candidates (* or ?)'));
 pattern.placeholder='orders_*';
 const list=el('div','ds-list'),count=el('small','subtle');
 const selected=()=>window.RivomeshConnections?.wizardSelectedTables?.();
 const previous=()=>Object.entries(selected()||{}).flatMap(([db,names])=>names.map(n=>db+'.'+n));
 const tableNames=()=>inputs.value.trim()?lines(inputs.value):previous();
 let catalog=[],signature='';
 function setTables(names){
  catalog=[...new Set([...catalog,...tableNames(),...names])];
  inputs.value=names.join('\n');signature='';
 }
 function toggleMatches(on){
  const keep=new Set(explicitEmpty?[]:tableNames());
  for(const check of list.querySelectorAll('input'))if(!check.parentElement.hidden){
   if(on)keep.add(check.value);else keep.delete(check.value);
  }
  setTables([...keep]);explicitEmpty=!keep.size;refresh();
 }
 button(tableTools,tr('勾选匹配','Select matches'),()=>toggleMatches(true));
 button(tableTools,tr('取消匹配','Deselect matches'),()=>toggleMatches(false));
 sources.append(count,list);
 const more=el('div','ds-members');sources.append(more);
 let candidates=[],scopeKey='',explicitEmpty=false;
 function tables(){
  const conn=window.RivomeshConnections?.datasetOptions?.()||{};
  const scope=JSON.stringify([conn.id,conn.revision,databases(),previous()]);
  if(scopeKey!==scope){
   if(scopeKey){catalog=[];inputs.value='';explicitEmpty=false;more.replaceChildren();candidates=[];}
   scopeKey=scope;signature='';
  }
  pick.hidden=!conn.browse;
  const names=explicitEmpty?[]:tableNames(),pool=[...new Set([...previous(),...catalog,...lines(inputs.value)])];
  const sig=JSON.stringify(pool);
  if(sig!==signature){
   signature=sig;list.replaceChildren();
   for(const name of pool){
    const check=field(list,null,name,'checkbox');check.value=name;
    check.onchange=()=>{
     const chosen=new Set(explicitEmpty?[]:tableNames());
     if(check.checked)chosen.add(name);else chosen.delete(name);
     setTables([...chosen]);explicitEmpty=!chosen.size;
    };
   }
  }
  const chosen=new Set(names),glob=pattern.value.trim()||'*';
  let visible=0;
  for(const input of list.querySelectorAll('input')){
   input.checked=chosen.has(input.value);
   input.parentElement.hidden=!(matches(glob,input.value)||matches(glob,input.value.split('.').at(-1)));
   if(!input.parentElement.hidden)visible++;
  }
  count.textContent=tr('已选 '+names.length+' 张 · 匹配 '+visible+' 张，通配仅筛选候选表。',names.length+' selected · '+visible+' matches in this list.');
  list.hidden=!pool.length;tableTools.hidden=!pool.length;
  if(JSON.stringify(conn.extra||[])!==JSON.stringify(candidates)){
   const checked=new Set([...more.querySelectorAll(':checked')].map(x=>x.value+'@'+x.dataset.revision));
   candidates=conn.extra||[];more.replaceChildren();
   if(candidates.length){
    more.append(el('strong','',tr('其他 MySQL 来源（可选）','Additional MySQL sources (optional)')),
     el('p','subtle',tr('按相同库名和表名合并。仅选择独立实例，勿选择同一集群的副本。','Use identical database and table names on independent instances only.')));
    for(const c of candidates){
     const check=field(more,null,c.name,'checkbox');check.value=c.id;check.checked=checked.has(c.id+'@'+c.revision);
     check.dataset.revision=c.revision;
    }
   }
  }
 }
 panel.pins=()=>enabled.checked?Object.fromEntries([...more.querySelectorAll(':checked')].map(x=>
   ['datasetSource_'+x.value,{id:x.value,revision:x.dataset.revision,role:'SOURCE'}])):{};
 const mergeSection=section(tr('2　合并与主键','2　Merge and keys')),mapping=grid(mergeSection);
 const id=field(mapping,'id',t('datasetName'));id.placeholder='orders';
 const merge=select(mapping,'merge','datasetMerge',['NONE','UNION_ALL','KEYED_MERGE','CHANGELOG'],0,'KEYED_MERGE');
 const conflict=select(mapping,'conflict','datasetConflict',['SOURCE','REJECT','PRIORITY','VERSION','EVENT_TIME'],4);
 const decision=field(mapping,'decisionField',t('datasetRank'));
 const alignment=select(mapping,'alignment','datasetAlignment',['STRICT','UNION_COLUMNS','EXPLICIT_MAPPING'],9);
 const renames=field(mapping,'renames',t('datasetRename'),'textarea');renames.placeholder='[{}, {"order_id":"id"}]';
 const hint=el('p','subtle ds-hint');mergeSection.append(hint);
 const index=field(mergeSection,'identityIndex',t('datasetIndex'),'checkbox');
 const rules=section(tr('3　分片规则','3　Sharding'));
 const type=select(grid(rules),'type','datasetRule',kinds,12);
 const builders=el('div','ds-rules');rules.append(builders);
 const advanced=field(rules,'advanced',tr('高级模式 · 手写规则参数 JSON','Advanced · manual rule JSON'),'checkbox');
 const parameters=field(rules,'parameters',t('datasetOptions'),'textarea');
 const outputs=section(tr('4　目标布局','4　Destination layout'));
 const template=field(outputs,'template',tr('目标表名模板','Table name template'));
 outputs.append(el('small','subtle',tr('留空自动命名。{dataset} 为数据集，{path} 为分片路径，{1}、{2} 为各级路径。','Blank uses defaults. {dataset} is the dataset, {path} the shard path, {1} and {2} individual levels.')));
 const override=el('details','ds-json');override.append(el('summary','',tr('高级 · 自定义布局','Advanced · custom layout')));outputs.append(override);
 const bindings=field(override,'bindings',t('datasetBindings'),'textarea');
 bindings.placeholder='[{"path":["east"],"location":{"targetId":"out","namespace":"ods","object":"orders_east"}}]';
 const preview=el('div','ds-flow'),feedback=el('p','error');feedback.setAttribute('aria-live','polite');
 outputs.append(feedback,preview);
 const required=input=>input.value.trim()||error(tr('请填写','Enter ')+input.parentElement.firstChild.textContent);
 const optional=input=>input?.value.trim()||undefined;
 const extras=(container,fallback)=>{
  const row=grid(container);
  const nil=field(row,null,tr('NULL 路径（留空阻断）','NULL route (blank stops)'));
  const other=fallback&&field(row,null,tr('未命中路径（可选）','Fallback route (optional)'));
  return ()=>({...(optional(nil)&&{nullRoute:optional(nil)}),...(other&&optional(other)&&{fallback:optional(other)})});
 };
 function rows(parent,label,create,initial=1){
  const items=new Map(),box=el('div','ds-items');parent.append(box);
  function add(){
   const row=el('div','ds-row'),fields=grid(row);items.set(row,create(fields));box.append(row);
   button(row,tr('移除','Remove'),()=>{items.delete(row);row.remove();refresh();});
  }
  for(let i=0;i<initial;i++)add();
  button(parent,'+ '+label,()=>{add();refresh();});
  return ()=>{if(!items.size)error(tr('请至少添加一条规则。','Add a rule.'));return [...items.values()].map(read=>read());};
 }
 function simple(kind,parent,main){
  const top=grid(parent),mod=kind==='HASH_MOD'||kind==='MODULO';
  const key=field(top,main?'fields':null,kind==='HASH_MOD'?t('datasetFields'):tr('分片字段','Field'));
  if(mod){
   const buckets=field(top,main?'buckets':null,t('datasetBuckets'),'number',[],2);buckets.min=2;buckets.max=4096;
   const extra=extras(parent,false);
   return ()=>{
    const fields=required(key).split(',').map(s=>s.trim()),n=Number(buckets.value);
    if(!Number.isInteger(n)||n<2||n>4096||fields.some(v=>!v)||new Set(fields).size!==fields.length||kind==='MODULO'&&fields.length!==1)error();
    return {...(kind==='MODULO'?{field:fields[0]}:{fields}),buckets:n,...extra()};
   };
  }
  if(kind==='TIME_WINDOW'){
   const unit=field(top,null,tr('窗口','Window'),'select',[['DAY',tr('日','Day')],['MONTH',tr('月','Month')],['WEEK',tr('周','Week')],['QUARTER',tr('季','Quarter')],['YEAR',tr('年','Year')]],'MONTH');
   const zone=field(top,null,tr('时区','Time zone'),'text',[],'Asia/Shanghai');
   const format=field(top,null,tr('字段类型','Field type'),'select',[['DATE','DATE'],['DATETIME','DATETIME'],['TIMESTAMP','TIMESTAMP']]);
   const dates=rows(parent,tr('添加窗口','Add window'),row=>{const date=field(row,null,tr('窗口内日期','Date in window'),'date');return ()=>required(date);});
   const extra=extras(parent,false);
   return ()=>{
    const tz=required(zone);
    try{new Intl.DateTimeFormat('en',{timeZone:tz});}catch{error(tr('请使用有效的时区名称。','Enter a valid time zone.'));}
    const windows=dates().map(d=>{
     if(format.value==='DATE')return d;
     if(format.value==='DATETIME')return d+'T12:00:00';
     // Pick an instant inside the selected civil day even for UTC+14 and UTC-12.
     const sample=['12','06','18'].map(hour=>d+'T'+hour+':00:00Z')
      .find(value=>windowPath(value,{zone:tz,unit:'DAY'})===d);
     if(!sample)error(tr('该时区不存在所选日期。','This day does not exist in the selected zone.'));
     return sample;
    });
    return {field:required(key),unit:unit.value,zone:tz,windows,...extra()};
   };
  }
  const range=kind==='RANGE';
  const read=rows(parent,range?tr('添加区间','Add interval'):tr('添加分组','Add group'),row=>{
   const route=field(row,null,tr('路径名','Route'));route.placeholder='east';
   if(!range){
    const members=field(row,null,tr('字段值（每行一个）','Values (one per line)'),'textarea');
    return ()=>({route:required(route),values:lines(required(members))});
   }
   const bound=lower=>{
    const value=field(row,null,lower?tr('下界（可空）','Lower (optional)'):tr('上界（可空）','Upper (optional)'));
    const inclusive=field(row,null,lower?tr('含下界','Include lower'):tr('含上界','Include upper'),'checkbox');inclusive.checked=lower;
    return ()=>optional(value)?{value:optional(value),inclusive:inclusive.checked}:null;
   };
   const lower=bound(true),upper=bound(false);
   return ()=>({route:required(route),lower:lower(),upper:upper()});
  });
  const extra=extras(parent,true);
  return ()=>({field:required(key),[range?'intervals':'groups']:read(),...extra()});
 }
 function builder(kind,parent){
  if(atom.includes(kind))return simple(kind,parent,true);
  const first=kind==='FIRST_MATCH';
  const read=rows(parent,tr('添加子规则','Add rule'),row=>{
   const priority=first&&field(row,null,tr('优先级（小者优先）','Priority (lowest first)'),'number',[],parent.querySelectorAll(':scope > .ds-items > .ds-row').length+1);
   const select=field(row,null,t('datasetRule'),'select',choices(atom,13),first?'LIST':'HASH_MOD');
   const nested=el('div','ds-nested');row.append(nested);
   let read;
   const render=()=>{nested.replaceChildren();read=simple(select.value,nested,false);};
   select.onchange=render;render();
   return ()=>{
    const rule={type:select.value,version:1,parameters:read()};
    return first?{priority:Number(required(priority)),rule}:rule;
   };
  },2);
  const fallback=first&&field(parent,null,tr('所有分支未命中时的路径','Final fallback'));
  return ()=>{
   const children=read();
   if(!first)return {steps:children};
   if(children.some(c=>!Number.isInteger(c.priority))||new Set(children.map(c=>c.priority)).size!==children.length)
    error(tr('优先级必须为互不重复的整数。','Use unique integer priorities.'));
   return {branches:children,...(optional(fallback)&&{fallback:optional(fallback)})};
  };
 }
 function windowPath(value,p){
  let date;
  if(/Z$|[+-]\d\d:\d\d$/.test(value)){
   const parts=new Intl.DateTimeFormat('en-CA',{timeZone:p.zone,year:'numeric',month:'2-digit',day:'2-digit'}).formatToParts(new Date(value));
   const get=k=>parts.find(item=>item.type===k).value;
   date=get('year')+'-'+get('month')+'-'+get('day');
  }else date=value.slice(0,10);
  if(!/^\d{4}-\d\d-\d\d$/.test(date))error();
  if(p.unit==='YEAR')return date.slice(0,4);
  if(p.unit==='QUARTER')return date.slice(0,4)+'-Q'+Math.ceil(Number(date.slice(5,7))/3);
  if(p.unit==='MONTH')return date.slice(0,7);
  if(p.unit==='WEEK'){
   const monday=new Date(date+'T00:00:00Z');
   monday.setUTCDate(monday.getUTCDate()-(monday.getUTCDay()+6)%7);
   return monday.toISOString().slice(0,10);
  }
  if(p.unit!=='DAY')error(tr('小时窗口请指定自定义布局。','Provide a custom layout for hourly windows.'));
  return date;
 }
 // Only enumerate labels for the layout. The server validates types and recomputes every path.
 function pathsFor({type,parameters:p},depth=0){
  if(depth>15)error();
  if(type==='PIPELINE'){
   let paths=[[]];
   for(const step of p.steps){
    const next=pathsFor(step,depth+1);
    if(paths.length*next.length>4096)error(tr('组合路径超过 4096 个，请缩小范围。','More than 4096 paths. Reduce the layout.'));
    paths=paths.flatMap(a=>next.map(b=>a.concat(b)));
   }
   return paths;
  }
  if(type==='FIRST_MATCH'){
   const paths=p.branches.flatMap(b=>pathsFor(b.rule,depth+1));
   if(p.fallback)paths.push([p.fallback]);
   return [...new Map(paths.map(path=>[JSON.stringify(path),path])).values()];
  }
  let names;
  if(type==='TIME_WINDOW'){
   names=p.windows.map(value=>windowPath(value,p));
   if(new Set(names).size!==names.length)error(tr('多个日期落在同一个时间窗口。','Duplicate time window.'));
  }else if(type==='LIST'||type==='RANGE'){
   if(type==='LIST'){
    const values=p.groups.flatMap(g=>g.values);
    if(new Set(values).size!==values.length)error(tr('同一字段值不能重复分组。','Duplicate list value.'));
   }
   if(type==='RANGE'){
    const starts=new Set(),ends=new Set();
    for(const {lower,upper} of p.intervals){
     const a=lower?.value,b=upper?.value;
     if(lower?.inclusive&&starts.has(a)||upper?.inclusive&&ends.has(b)||lower&&upper&&a===b&&!(lower.inclusive&&upper.inclusive))
      error(tr('请检查重复边界或空区间。','Check for duplicate bounds or empty intervals.'));
     if(lower?.inclusive)starts.add(a);
     if(upper?.inclusive)ends.add(b);
    }
   }
   names=(p.groups||p.intervals).map(x=>x.route);
  }else{
   if(!Number.isInteger(p.buckets)||p.buckets<2||p.buckets>4096)error();
   names=Array.from({length:p.buckets},(_,i)=>String(i));
  }
  if(p.nullRoute)names.push(p.nullRoute);
  if(p.fallback)names.push(p.fallback);
  return [...new Set(names)].map(name=>[name]);
 }
 function outputName(name,path){
  const format=template.value.trim()||(path.length?'{dataset}_{path}':'{dataset}');
  const result=format.replace(/\{([^{}]+)\}/g,(_,token)=>{
   if(token==='dataset')return name;
   const value=token==='path'?path.join('_'):path[Number(token)-1];
   if(!value)error(tr('模板引用了不存在的分片层级。','Unknown template level.'));
   return value.replace(/[^\p{L}\p{N}_]/gu,'_');
  });
  if(/[{}]/.test(result)||new Blob([result]).size>63)error(tr('请检查模板，目标表名最多 63 字节。','Check the template. Limit names to 63 bytes.'));
  return result;
 }
 let current='',readRule;
 const drafts=new Map();
 function syncBuilder(){
  const kind=type.value;
  if(kind!==current){
   if(current)drafts.set(current,{nodes:[...builders.children],readRule,json:parameters.value,advanced:advanced.checked});
   current=kind;
   const draft=drafts.get(kind);
   builders.replaceChildren(...(draft?.nodes||[]));
   parameters.value=draft?.json||'';advanced.checked=draft?.advanced||false;
   readRule=draft?.readRule||(kind!=='SINGLE'?builder(kind,builders):null);
  }
  const custom=kind!=='SINGLE'&&advanced.checked;
  builders.hidden=custom||kind==='SINGLE';
  for(const input of builders.querySelectorAll('input,select,textarea,button'))input.disabled=builders.hidden||!enabled.checked;
  show(advanced,kind!=='SINGLE');show(parameters,custom);
  template.placeholder=kind==='SINGLE'?'{dataset}':'{dataset}_{path}';
 }
 advanced.onchange=()=>{
  if(advanced.checked&&!parameters.value&&readRule)try{parameters.value=JSON.stringify(readRule(),null,2);}catch{parameters.value='';}
 };
 panel.read=(source,selected,targets)=>{
  if(!enabled.checked)return {};
  if(panel.dataset.supported!=='true')error(t('datasetUnsupported'));
  syncBuilder();
  if(targets.some(target=>target.tableRoutes?.length||target.explicitTablesOnly))error(t('datasetInvalid'));
  const name=required(id),raw=explicitEmpty?[]:tableNames();
  if(!raw.length||new Set(raw).size!==raw.length)error(tr('请选择来源表，且不要重复。','Select distinct source tables.'));
  const tables=raw.map(line=>{
   const [database,table,...extra]=line.split('.');
   if(!database||!table||extra.length||!databases().includes(database)||
       selected&&Object.keys(selected).length&&!selected[database]?.includes(table))
    error(tr('来源表须在上一步的范围内，每行填写 库.表。','Use database.table within the selected scope.'));
   return {database,namespace:'',table};
  });
  const keys=[source.clusterId,...Object.values(panel.pins()).map(pin=>pin.id)];
  if(new Set(keys).size!==keys.length)error(tr('来源标识重复，请更换源标识。','Duplicate source ID.'));
  const selections=keys.flatMap(sourceId=>tables.map(table=>({sourceId,...table})));
  if(selections.length>1&&merge.value==='NONE')error(tr('多张表或多个来源需要选择合并方式。','Select a merge mode for multiple inputs.'));
  if(merge.value==='UNION_ALL'&&targets.some(t=>t.syncMode!=='SNAPSHOT_ONLY'))error(tr('保留全部行需要将目标同步模式设为仅全量。','Keep all rows requires snapshot-only mode.'));
  const dataset={id:name,inputs:selections,merge:merge.value,distribution:type.value==='SINGLE'?'SINGLE':'SHARDED'};
  if(type.value!=='SINGLE')dataset.rule={type:type.value,version:1,parameters:advanced.checked?json(parameters):readRule()};
  let layout;
  if(bindings.value.trim())layout=json(bindings);
  else{
   if(targets.length!==1)error(tr('多个目标需在高级布局中指定每条路径的目标。','Map all paths in the custom layout for multiple targets.'));
   const target=targets[0],namespace=Object.values(target.mappings)[0];
   if(!namespace||!target.id)error(tr('请先填写目标标识和映射。','Enter the target ID and mapping.'));
   let paths;
   try{paths=dataset.rule?pathsFor(dataset.rule):[[]];}catch(e){if(e instanceof TypeError||e instanceof RangeError)error();throw e;}
   layout=paths.map(path=>({path,location:{targetId:target.id,namespace,object:outputName(name,path)}}));
  }
  if(!Array.isArray(layout)||!layout.length||layout.some(b=>!Array.isArray(b?.path)||typeof b.location?.object!=='string'||!b.location.object||
    !targets.some(t=>t.id===b.location.targetId&&Object.values(t.mappings).includes(b.location.namespace))))error();
  const names=layout.map(({location:l})=>JSON.stringify([l.targetId,l.namespace,l.object]).toLowerCase());
  if(new Set(names).size!==names.length)error(tr('多个路径指向同一张表，请在模板中加入 {path}。','Duplicate destination. Include {path} in the template.'));
  const policy=merge.value==='KEYED_MERGE'?conflict.value:'SOURCE';
  const route={revision:1,dataset,alignment:alignment.value,conflict:policy,bindings:layout,identityIndex:index.checked};
  if(['VERSION','EVENT_TIME'].includes(policy))route.decisionField=required(decision);
  if(alignment.value==='EXPLICIT_MAPPING'){
   route.renames=json(renames);
   if(!Array.isArray(route.renames)||route.renames.length!==selections.length)error(tr('每张来源表需要一项改名映射。','Supply one column map per input.'));
  }
  return {datasetRouting:route,sourceTables:Object.fromEntries([...new Set(tables.map(i=>i.database))].map(db=>
   [db,tables.filter(i=>i.database===db).map(i=>i.table)]))};
 };
 function graph(route){
  const {dataset:d,bindings:dest}=route;
  const column=(label,rows)=>{
   const box=el('div','ds-box');box.append(el('strong','',label+' · '+rows.length));
   for(const line of rows.slice(0,16))box.append(el('code','',line));
   if(rows.length>16)box.append(el('small','subtle','+ '+(rows.length-16)));
   return box;
  };
  preview.append(column(tr('来源','Sources'),d.inputs.map(i=>i.sourceId+' / '+i.database+'.'+i.table)),
   el('div','ds-join',merge.selectedOptions[0].textContent+' → '+type.selectedOptions[0].textContent),
   column(tr('目标','Targets'),dest.map(b=>(b.path.length?b.path.join('/')+' → ':'')+b.location.targetId+' / '+b.location.namespace+'.'+b.location.object)));
 }
 function refresh(){
  enabled.disabled=false;
  panel.hidden=panel.dataset.supported!=='true'&&!enabled.checked;
  body.hidden=!enabled.checked;
  if(!enabled.checked){
   for(const item of body.querySelectorAll('input,textarea,select,button'))item.disabled=true;
   return;
  }
  const keyed=merge.value==='KEYED_MERGE';
  show(conflict,keyed);show(decision,keyed&&['VERSION','EVENT_TIME'].includes(conflict.value));
  show(renames,alignment.value==='EXPLICIT_MAPPING');
  hint.textContent=keyed?(zh()?[
   '同为 id=1 的两行按来源分别保留，目标增加 _rm_source。',
   '不同来源出现相同主键时阻断，避免覆盖。',
   '输入靠前者优先。主连接在前，附加连接按勾选列表顺序排列。',
   '相同主键保留比较字段数值最大的一行，例如 version。',
   '相同主键保留事件时间最新的一行，比较字段需带时区，例如 updated_at。'
  ]:['Keep id=1 from both sources using _rm_source.','Stop on a duplicated global key.','Earlier inputs win, primary connection first.',
   'Highest numeric field wins, e.g. version.','Latest timestamp wins, e.g. updated_at.'])[conflict.selectedIndex]:t('datasetHint');
  tables();
  syncBuilder();
  for(const input of body.querySelectorAll('input,textarea,select,button'))input.disabled=!!input.closest('[hidden]');
  preview.replaceChildren();feedback.textContent='';
  try{const route=config().datasetRouting;if(route)graph(route);}
  catch(e){feedback.textContent=e.message;}
  preview.hidden=!preview.childElementCount;
 }
 inputs.oninput=()=>{explicitEmpty=false;};
 panel.oninput=event=>{if(event.target.type!=='checkbox'&&event.target.tagName!=='SELECT')refresh();};
 panel.onchange=refresh;
 panel.refresh=refresh;
 return panel;
}
window.RivomeshDatasetEditor={editor,matches};
})();
