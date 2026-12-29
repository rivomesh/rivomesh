'use strict';
window.RivomeshSearchView=({browserTools,grid,fillQuery,node,action,t,filterTree,readNative,submit})=>{
  let pending,onResult;
  const msg=(zh,en)=>document.documentElement.lang.startsWith('en')?en:zh;
  let active='',names=[],fields=[];
  const object=value=>value!==null&&typeof value==='object'&&!Array.isArray(value);
  function parse(text){
    return JSON.parse(text,(_,v,context)=>{
      if(typeof v!=='number')return v;
      if(!Number.isSafeInteger(v)||Object.is(v,-0)||context?.source&&context.source!==String(v))throw Error();
      return v;
    });
  }

  // Translate a limited read-only Console syntax to the same structured server API as the form.
  function compile(text){
    if(!/^(GET|POST)\b/i.test(text))return text;
    const match=/^(?:GET|POST)[ \t]+\/?([a-z][a-z0-9_-]{0,62})\/_search\s*([\s\S]*)$/i.exec(text);
    if(!match)return null;
    try{
      const [,index,raw]=match,body=parse(raw||'{}');
      function only(value,keys){
        if(!object(value)||Object.keys(value).some(k=>!keys.includes(k)))throw Error();
      }
      only(body,['size','from','sort','query']);
      const out={operation:'search',index};
      for(const key of ['size','from'])if(key in body)out[key]=body[key];
      if('sort' in body){
        const sorts=Array.isArray(body.sort)?body.sort:[body.sort];
        if(sorts.length!==1||!object(sorts[0]))throw Error();
        out.sort=sorts[0];
      }
      if('query' in body){
        const q=body.query;
        only(q,['bool','match_all','term','range']);
        if(Object.keys(q).length!==1)throw Error();
        if('match_all' in q)only(q.match_all,[]);
        else{
          if('bool' in q)only(q.bool,['filter']);
          const filters='bool' in q?q.bool.filter:[q];
          if(!Array.isArray(filters)||!filters.length)throw Error();
          for(const filter of filters){
            only(filter,['term','range']);
            const [key]=Object.keys(filter);
            if(Object.keys(filter).length!==1||key in out)throw Error();
            out[key]=filter[key];
          }
        }
      }
      return JSON.stringify(out);
    }catch{return null;}
  }

  function toDsl(query){
    const filters=[];
    for(const key of ['term','range'])if(query[key])filters.push({[key]:query[key]});
    return 'GET /'+query.index+'/_search\n'+JSON.stringify({
      size:query.size,sort:query.sort,query:filters.length>1?{bool:{filter:filters}}:filters[0]||{match_all:{}}
    },null,2);
  }

  function project(host,offset,text,page){
    let query;
    try{query=JSON.parse(text);}catch{return;}
    if(query?.operation==='aggregate'&&page.columns.at(-1)==='doc_count'&&page.rows.length
        &&!page.redactedColumns?.length&&host.querySelector('table')){
      host.prepend(bars(page.rows.map(row=>[row[0],row.at(-1)])));
      return;
    }
    const source=page.columns.indexOf('_source'),id=page.columns.indexOf('_id');
    if(!['search','document'].includes(query?.operation)||source<0||id<0||!page.rows.length||
       page.redactedColumns?.length||page.truncatedCells?.length||!host.querySelector('table'))return;
    const labels=new Map();
    const documents=page.rows.slice(offset,offset+50).map(row=>{
      const values=new Map();
      try{
        const data=JSON.parse(row[source],(_,v,context)=>{
          if(typeof v==='number'&&(!Number.isSafeInteger(v)||Object.is(v,-0)||context?.source&&context.source!==String(v))){
            if(!context?.source||!JSON.rawJSON)throw Error();
            return JSON.rawJSON(context.source);
          }
          return v;
        });
        if(!object(data)||JSON.isRawJSON?.(data))return null;
        function visit(value,path){
          if(path.length<8&&object(value)&&!JSON.isRawJSON?.(value)){
            for(const [key,child] of Object.entries(value))visit(child,[...path,key]);
          }else{
            const key=JSON.stringify(path);
            if(!labels.has(key)&&labels.size>=200)return;
            labels.set(key,path.map(k=>k.replaceAll('\\','\\\\').replaceAll('.','\\.')).join('.'));
            values.set(key,typeof value==='string'?value:JSON.stringify(value));
          }
        }
        visit(data,[]);
        return values;
      }catch{return null;}
    });
    if(!labels.size)return;
    const original=host.firstElementChild,display=node('div');
    const chooser=node('details',null,'search-columns');
    const summary=node('summary',msg('选择本页字段','Choose page fields'));
    const selected=new Set(),options=node('div',null,'search-field-list');
    function render(){
      const keys=[...selected];
      original.hidden=keys.length>0;
      display.replaceChildren();
      if(!keys.length)return;
      const rows=documents.map((doc,i)=>[page.rows[offset+i][id],...keys.map(k=>doc?
        doc.has(k)?doc.get(k):'—':msg('原文不完整','Incomplete source'))]);
      display.append(grid(['_id',...keys.map(k=>labels.get(k))],rows,{}));
    }
    for(const [key,name] of labels){
      const label=node('label'),input=node('input');
      input.type='checkbox';
      input.onchange=()=>{
        if(input.checked)selected.add(key);else selected.delete(key);
        render();
      };
      label.append(input,document.createTextNode(name));options.append(label);
    }
    const clear=action(msg('恢复原始列','Restore columns'),()=>{
      for(const input of options.querySelectorAll('input'))input.checked=false;
      selected.clear();render();
    });
    chooser.append(summary,clear,options);
    host.prepend(chooser);host.append(display);
  }

  function bars(points){
    const chart=node('div',null,'search-bars');
    const max=Math.max(1,...points.map(p=>Number(p[1])));
    for(const [name,value] of points){
      const row=node('div'),title=node('span',name),bar=node('meter');
      title.title=name;
      bar.max=max;bar.value=Number(value);bar.setAttribute('aria-label',name);
      row.append(title,bar,node('span',String(value)));
      chart.append(row);
    }
    return chart;
  }

  function monitor(index){
    const panel=node('details',null,'search-monitor');
    const controls=node('div',null,'detail-actions');
    const graph=node('div'),status=node('span','','subtle');
    status.setAttribute('role','status');
    const metrics=[
      ['primaries/docs/count',msg('文档数','Documents')],
      ['total/store/size_in_bytes',msg('存储字节','Store bytes')],
      ['total/search/query_current',msg('正在查询','Active queries')],
      ['total/search/query_total',msg('查询次数/秒','Queries/s'),true],
      ['total/indexing/index_total',msg('写入次数/秒','Index operations/s'),true]
    ];
    const picker=node('select');
    picker.setAttribute('aria-label',msg('监控指标','Metric'));
    for(const [,title] of metrics)picker.append(node('option',title));
    const samples=[];
    let timer,request;
    function draw(){
      const [key,,rate]=metrics[picker.selectedIndex];
      const points=[];
      for(const [i,sample] of samples.entries()){
        let value=sample.values.get(key);
        if(!Number.isFinite(value))continue;
        if(rate){
          const prior=samples[i-1],old=prior?.values.get(key);
          if(!Number.isFinite(old)||old>value||sample.at<=prior.at)continue;
          value=((value-old)*1000/(sample.at-prior.at)).toFixed(2);
        }
        points.push([new Date(sample.at).toLocaleTimeString(),value]);
      }
      graph.replaceChildren(points.length?bars(points):node('p',msg('暂无有效样本。速率至少需要两次采样。','No samples yet. Rates require two samples.'),'subtle'));
    }
    function stop(){
      clearTimeout(timer);request?.abort();request=null;
      auto.checked=false;refresh.disabled=false;
    }
    async function sample(){
      clearTimeout(timer);
      if(!panel.isConnected||!panel.open||document.hidden){stop();return;}
      if(request)return;
      const current=request=new AbortController();
      refresh.disabled=true;
      status.textContent=t('pending');
      try{
        const page=await readNative({operation:'stats',index},current.signal);
        if(current!==request||!panel.isConnected)return;
        samples.push({at:Date.now(),values:new Map(page.rows.map(([k,v])=>[k,Number(v)]))});
        if(samples.length>20)samples.shift();
        status.textContent=msg('本次会话样本','Session samples')+' · '+samples.length;
        draw();
      }catch{
        if(request===current){stop();status.textContent=t('searchError');}
      }finally{
        if(request===current){
          request=null;refresh.disabled=false;
          if(auto.checked)timer=setTimeout(sample,15000);
        }
      }
    }
    const refresh=action(msg('采样','Sample'),sample);
    const label=node('label'),auto=node('input');auto.type='checkbox';
    label.append(auto,document.createTextNode(msg('每 15 秒采样','Sample every 15 s')));
    auto.onchange=()=>{if(auto.checked)sample();else clearTimeout(timer);};
    picker.onchange=draw;
    controls.append(picker,refresh,label,status);
    panel.append(node('summary',msg('索引监控 · 最近 20 次采样','Index monitoring · last 20 samples')),controls,graph);
    panel.ontoggle=()=>{if(!panel.open)stop();else draw();};
    const observer=new MutationObserver(()=>{
      if(!panel.isConnected){stop();observer.disconnect();}
    });
    observer.observe(browserTools,{childList:true});
    return panel;
  }

  function tools(index){
    active=index;
    fields=[];
    const box=node('div',null,'search-tools');
    browserTools.replaceChildren(box);
    const header=node('strong',index),pager=node('div',null,'detail-actions');
    const form=node('div',null,'search-filters');
    function field(title,type='text',hint=''){
      const label=node('label',title),input=node('input');
      input.type=type;input.placeholder=hint;
      label.append(input);form.append(label);return input;
    }
    function choice(title,options){
      const label=node('label',title),select=node('select');
      for(const [value,name] of options){
        const item=node('option',name);item.value=value;select.append(item);
      }
      label.append(select);form.append(label);return select;
    }
    const key=field(msg('精确匹配字段','Exact field'),'text','status.keyword');
    const value=field(msg('匹配值','Value'),'text',msg('文本或 JSON 标量','Text or JSON scalar'));
    const sort=field(msg('排序字段','Sort field'),'text','@timestamp');
    const direction=choice(msg('顺序','Order'),[['desc',msg('降序','Descending')],['asc',msg('升序','Ascending')]]);
    const date=field(msg('时间字段','Time field'),'text','@timestamp');
    const start=field(msg('开始（本地时间）','Start (local)'),'datetime-local');
    const end=field(msg('结束（不含）','End (exclusive)'),'datetime-local');
    const size=choice(msg('每页','Rows'),['20','10','50'].map(n=>[n,n]));
    const error=node('span','','error');
    function send(query){
      if(box.isConnected)submit(JSON.stringify(query));
    }
    function run(asDsl=false,kind=null){
      error.textContent='';
      const query={operation:'search',index,size:Number(size.value)};
      if(Boolean(key.value.trim())!==Boolean(value.value)){
        error.textContent=msg('请同时填写字段和值。','Provide both a field and a value.');return;
      }
      if(key.value.trim()){
        let term=value.value;
        try{
          const parsed=JSON.parse(term);
          if(typeof parsed==='string'||typeof parsed==='boolean'||Number.isSafeInteger(parsed))term=parsed;
        }catch{}
        query.term={[key.value.trim()]:term};
      }
      if(sort.value.trim())query.sort={[sort.value.trim()]:direction.value};
      if(start.value||end.value){
        if(start.value&&end.value&&start.value>=end.value){
          error.textContent=msg('结束时间须晚于开始时间。','End must be later than start.');return;
        }
        const bounds={};
        if(start.value)bounds.gte=new Date(start.value).getTime();
        if(end.value)bounds.lt=new Date(end.value).getTime();
        query.range={[date.value.trim()||'@timestamp']:bounds};
      }
      if(kind){
        const field=kind==='timeline'?(date.value.trim()||'@timestamp'):aggregateField.value.trim();
        if(!field){error.textContent=msg('请填写聚合字段。','Enter an aggregation field.');return;}
        if(kind==='timeline'&&(!start.value||!end.value)){
          error.textContent=msg('时间分布需要开始和结束时间。','Select both start and end times.');return;
        }
        const summary={operation:'aggregate',index,kind,field};
        if(query.term)summary.term=query.term;
        if(query.range)summary.range=query.range;
        send(summary);return;
      }
      if(asDsl){
        if(!fillQuery(toDsl(query)))error.textContent=msg('请先清空编辑器或新建查询。','Clear the editor or open a new query first.');
      }else send(query);
    }
    form.onkeydown=e=>{if(e.key==='Enter'){e.preventDefault();run();}};
    const prev=action(msg('上一页','Previous'),()=>move(-1));
    const next=action(msg('下一页','Next'),()=>move(1));
    const count=node('span','','subtle');
    let last;
    function move(step){
      if(last)send({...last,from:(last.from||0)+step*(last.size||20)});
    }
    prev.disabled=next.disabled=true;
    onResult=(text,page)=>{
      let query;
      try{query=JSON.parse(text);}catch{}
      last=null;prev.disabled=next.disabled=true;count.textContent='';
      if(query?.operation!=='search'||query.index!==index||!page?.rows)return;
      last=query;
      if(page.columns?.includes('_source')&&!page.redactedColumns?.length){
        const keys=new Set(fields);
        for(const row of page.rows){
          try{
            const source=JSON.parse(row[page.columns.indexOf('_source')]);
            function collect(value,path,depth){
              if(!object(value)||depth>5)return;
              for(const [key,child] of Object.entries(value)){
                if(keys.size>=200)return;
                const name=path+key;
                if(!/^[A-Za-z@][A-Za-z0-9_.@-]{0,127}$/.test(name))continue;
                if(object(child))collect(child,name+'.',depth+1);else keys.add(name);
              }
            }
            collect(source,'',0);
          }catch{}
        }
        updateFields(keys);
      }
      const offset=query.from||0,n=page.rows.length,limit=query.size||20;
      count.textContent=n?String(offset+1)+' – '+(offset+n):msg('无结果','No results');
      prev.disabled=offset<limit;
      next.disabled=n<limit||offset+limit>1000||page.truncated===false;
    };
    const reset=action(msg('重置','Reset'),()=>{tools(index);send({operation:'search',index});});
    pager.append(action(msg('应用筛选','Apply filters'),()=>run()),reset,prev,count,next,error);
    const suggestions=node('datalist');
    suggestions.id='search-mapping-fields';
    for(const input of [key,sort,date])input.setAttribute('list',suggestions.id);
    function updateFields(keys){
      fields=Array.from(keys).slice(0,200);
      suggestions.replaceChildren(...fields.map(name=>{const item=node('option');item.value=name;return item;}));
    }
    const suggest=action(msg('加载字段建议','Load field suggestions'),async()=>{
      suggest.disabled=true;
      try{
        const mapping=await readNative({operation:'mapping',index});
        if(!box.isConnected)return;
        const mapped=mapping.rows.map(row=>row[0]).filter(name=>/^[A-Za-z@][A-Za-z0-9_.@-]{0,127}$/.test(name));
        updateFields(new Set([...mapped,...fields]));
        suggest.textContent=msg('可选字段','Available fields')+' · '+fields.length;
      }catch{error.textContent=t('searchError');}
      finally{suggest.disabled=false;}
    });
    pager.append(suggest,action(msg('填入 DSL','Insert DSL'),()=>run(true)));
    const analysis=node('details',null,'search-analysis');
    const controls=node('div',null,'detail-actions');
    const aggregateField=node('input');
    aggregateField.placeholder=msg('分组或数值字段','Keyword or numeric field');
    aggregateField.setAttribute('aria-label',aggregateField.placeholder);
    aggregateField.setAttribute('list',suggestions.id);
    controls.append(aggregateField,
      action(msg('高频值','Top values'),()=>run(false,'terms')),
      action(msg('数值统计','Numeric stats'),()=>run(false,'stats')),
      action(msg('时间分布','Timeline'),()=>run(false,'timeline')));
    analysis.append(node('summary',msg('聚合分析','Aggregations')),controls,
      node('small',msg('沿用上方筛选。高频值最多 20 项，时间分布使用上方时间字段和范围。','Uses current filters. Top 20 values or a timeline over the time field and range above.'),'subtle'));
    box.append(header,form,pager,suggestions,analysis,monitor(index));
  }
  return {
    title:'searchIndexes',hint:'searchHint',help:'searchHelp',example:'{"operation":"indices"}',
    scopeQuery:compile,scopeError:'searchDslError',bindRows:project,
    completionRange(script,position){
      const left=script.slice(0,position);
      const first=/^(?:GET|POST)\s+\/?([\w-]*)$/i.exec(left);
      if(first){
        const suffix=/^[\w-]*(?:\/_search)?/.exec(script.slice(position))[0];
        return {start:position-first[1].length,end:position+suffix.length,prefix:first[1],kind:'index'};
      }
      if(/^g(e(t)?)?$/i.test(left))return {start:0,end:position,prefix:left,kind:'request'};
      const key=/(?:^|[{,])\s*"([\w.@-]*)$/.exec(left);
      if(!key)return null;
      const field=/"(?:term|range|sort)"\s*:\s*\[?\s*\{\s*"[^"]*$/.test(left);
      const tail=/^[\w.@-]*/.exec(script.slice(position))[0];
      return {start:position-key[1].length,end:position+tail.length,prefix:key[1],kind:field?'field':'key'};
    },
    completionChoices(range){
      if(range.kind==='request'){
        const value=toDsl({index:active||names[0]||'example',size:20});
        return [{label:value.split('\n')[0],value}];
      }
      if(range.kind==='index')return names.map(label=>({label,value:label+'/_search'}));
      return (range.kind==='field'?fields:['query','match_all','term','range','bool','filter','gte','lt','sort','size','from'])
        .map(label=>({label,value:label}));
    },
    normalize:text=>text,
    result(text,page){onResult?.(text,page);},
    configureReplacement({panel,resource,original,replacement,field}){
      panel.className='panel search-change';
      panel.querySelector('summary').textContent=t('searchChange');
      panel.querySelector('p').textContent=t('searchGuide');
      resource.parentElement.querySelector('span').textContent=t('searchKey');
      const op=field('searchAction','select');
      for(const id of ['searchCreate','searchReplace','searchDelete']){
        const option=node('option',t(id));option.value=id;op.append(option);
      }
      resource.parentElement.before(op.parentElement);
      original.readOnly=true;
      let generation=0;
      const load=action(t('searchLoad'),async()=>{
        const ticket=++generation;
        resetValues();
        try{
          const [index,id]=resource.value.split('/');
          const page=await readNative({operation:'document',index,id});
          if(ticket!==generation||!panel.isConnected)return;
          const row=page.rows[0];
          if(page.truncated||page.truncatedCells?.length||page.redactedColumns?.length||
             page.rows.length!==1||row[0]!==index||row[2]!==id||typeof row[5]!=='string')throw Error();
          original.value=row[5];
          if(op.value==='searchReplace')replacement.value=row[5];
        }catch{if(ticket===generation)message.textContent=t('searchInvalid');}
      });
      const message=node('small','','error');
      resource.parentElement.after(load,message);
      function resetValues(){
        original.value=replacement.value=message.textContent='';
        original.dispatchEvent(new Event('input',{bubbles:true}));
      }
      function reset(){
        generation++;
        resetValues();
        original.parentElement.hidden=load.hidden=op.value==='searchCreate';
        replacement.parentElement.hidden=op.value==='searchDelete';
      }
      resource.addEventListener('input',reset);
      op.onchange=reset;
      reset();
      return {failure:'searchInvalid',validate(){
        if(!/^[a-z][a-z0-9_-]{0,62}\/[A-Za-z0-9_-]{1,128}$/.test(resource.value)
          || (op.value!=='searchCreate'&&!original.value)
          || (op.value!=='searchDelete'&&!replacement.value.trim()))throw Error();
      }};
    },
    async browse(parent){
      pending?.abort();
      const request=pending=new AbortController();
      const root=node('div');
      parent.replaceChildren(root);
      const health=action(t('searchHealth'),()=>{if(root.isConnected)submit('{"operation":"health"}');});
      root.before(health,action(msg('节点状态','Nodes'),()=>{if(root.isConnected)submit('{"operation":"nodes"}');}));
      onResult=null;
      active='';names=[];fields=[];
      const more=action(t('sqlMore'),()=>load(more.dataset.after));
      const load=async after=>{
      if(!after)root.append(node('p',t('pending'),'subtle'));
      try{
        more.disabled=true;
        const page=await readNative(after?{operation:'indices',after}:{operation:'indices'},request.signal);
        if(!root.isConnected||request.signal.aborted)return;
        if(!after)root.replaceChildren();
        more.remove();
        if(!after&&!page.rows.length)root.append(node('p',t('searchEmpty'),'subtle'));
        for(const [index] of page.rows){
          names.push(index);
          const item=node('div',null,'search-index-row');
          item.dataset.sqlItem=index;
          const run=operation=>{if(root.isConnected)submit(JSON.stringify({operation,index}));};
          const name=action(index,()=>{if(root.isConnected){tools(index);run('search');}});
          name.title=index;
          item.append(name,action(t('searchStats'),()=>run('stats')),action(t('searchMapping'),()=>run('mapping')),action(t('searchResolve'),()=>run('resolve')),action(msg('分片','Shards'),()=>run('shards')));
          root.append(item);
        }
        if(page.truncated&&page.rows.length){
          more.dataset.after=page.rows.at(-1)[0];more.disabled=false;root.append(more);
        }
        filterTree();
      }catch(error){
        if(after){more.disabled=false;more.textContent=t('sqlRetryView');return;}
        if(root.isConnected&&!request.signal.aborted)
          root.replaceChildren(node('p',t('searchError')+' '+(error.message||''),'error'),
            action(t('sqlRetryView'),()=>this.browse(parent)));
      }
      };
      await load();
    }
  };
};
