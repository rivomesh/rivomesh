'use strict';
window.RivomeshKeyValueView = ({node,action,t,formatJson,tree,filterTree,grid,mountInspector,readNative,valueEditor,changeScope,writeReason,canReplaceString,canManageKeys,planKey,applyKey,previewKey}) => {
  const pagesByType=new Map([['hash','hscan'],['list','listPage'],['set','sscan'],['zset','sortedPage']]);
  const collections=new Set(pagesByType.values());
  const addressable=key=>key && key.length<=512 && !/[\p{Cc}�]/u.test(key);
  const commands=['get','hex','type','ttl','exists','strlen','hlen','llen','scard','zcard','xlen'];
  // Only single-member operations with the same semantics as the guarded change plan.
  const memberCommands=new Map([
    ['HSETNX',['hash','ADD',2]],['HDEL',['hash','REMOVE',1]],
    ['SADD',['set','ADD',1]],['SREM',['set','REMOVE',1]],
    ['RPUSH',['list','ADD',1]],['ZADD',['zset','ADD',3]],['ZREM',['zset','REMOVE',1]]
  ]);
  function memberDraft([type,op,count],args){
    if(args.length!==count)return null;
    if(type==='zset'&&op==='ADD'){
      const [flag,score,member]=args;
      if(flag.toUpperCase()!=='NX'||!/^-?[0-9]+([.][0-9]+)?([eE][+-]?[0-9]+)?$/.test(score)||!Number.isFinite(Number(score)))return null;
      return {type,op,member,value:score};
    }
    return type==='hash'||type==='zset'?{type,op,member:args[0],value:args[1]??''}:{type,op,value:args[0]};
  }
  const keyCommands=[...commands,'hget','hmget','hscan','sscan','set'];
  const eligibleCommands=()=>canManageKeys?.()?[...keyCommands,'del','persist','expire','rename',...Array.from(memberCommands.keys(),k=>k.toLowerCase())]:keyCommands;
  return {
    keyBrowser:true,
    completionRange(script,position){
      if(position!==script.length || /[\r\n]/.test(script))return null;
      const match=/^\s*(?:([a-z]+)\s+)?(\S*)$/i.exec(script);
      if(!match || match[1]&&!eligibleCommands().includes(match[1].toLowerCase()))return null;
      return {start:position-match[2].length,end:position,prefix:match[2],key:Boolean(match[1])};
    },
    completionChoices(range){
      if(!range.key)return [...eligibleCommands().map(op=>op.toUpperCase()+' '),'SCAN 0 MATCH *','KEYS *']
        .map(value=>({label:value.trim(),value}));
      return [...tree.querySelectorAll('[data-sql-item]')].map(item=>item.dataset.sqlItem)
        .filter(key=>addressable(key) && !/\s/.test(key)).map(value=>({label:value,value}));
    },
    title:'keyDirectory',hint:'keyFilter',help:'keyHelp',example:'SCAN 0 MATCH *',
    normalize(text){
      if(text.startsWith('{'))return text;
      const parts=text.split(/\s+/), op=parts[0].toLowerCase(),arg=parts[1];
      if(parts.length===2 && op==='keys')return JSON.stringify({operation:'scan',cursor:'0',pattern:arg});
      if(op==='scan' && /^\d{1,20}$/.test(arg) && (parts.length===2 ||
          parts.length===4 && parts[2].toLowerCase()==='match'))
        return JSON.stringify({operation:'scan',cursor:arg,pattern:parts[3]});
      if(op==='hmget'&&parts.length===2)return JSON.stringify({operation:'hscan',key:arg,cursor:'0'});
      if(op==='hget'&&parts.length===3||op==='hmget'&&parts.length>=3)
        return JSON.stringify({operation:'hmget',key:arg,fields:parts.slice(2)});
      if(['hscan','sscan'].includes(op)&&parts.length===3&&/^\d{1,20}(:\d{1,4})?$/.test(parts[2]))
        return JSON.stringify({operation:op,key:arg,cursor:parts[2]});
      if(parts.length===2 && commands.includes(op))
        return JSON.stringify({operation:op,key:arg});
      return text;
    },
    scopeError:'keyScopeError',
    scopeQuery(text,database){
      let query;
      try {query=JSON.parse(text);} catch {return text;}
      if(!query||Array.isArray(query)||typeof query!=='object')return text;
      if(Object.hasOwn(query,'database') && query.database!==database)return null;
      if(database && !['metrics','databases','slowlog'].includes(query.operation))query.database=database;
      return JSON.stringify(query);
    },
    pages:new WeakMap(),
    browse(parent){
      const root=node('div'), pattern=node('input'), grouped=node('input'), toggle=node('label');
      pattern.value='*';pattern.title=t('keyPattern');
      pattern.maxLength=512;
      pattern.placeholder=t('keyPattern');
      pattern.setAttribute('aria-label',t('keyPattern'));
      grouped.type='checkbox';
      toggle.append(grouped,t('keyGroup'));
      const toolbar=node('div'), list=node('div'), count=node('p',null,'subtle');
      const type=node('select');
      type.setAttribute('aria-label',t('keyAllTypes'));
      root.append(pattern,type,toolbar,toggle,count,list);
      parent.replaceChildren(root);
      const keys=new Set();
      const operations=new Map([
        ['string',['get','hex','strlen']],['hash',['hlen']],['list',['llen']],
        ['set',['scard']],['zset',['zcard']],['stream',['xlen']]
      ]);
      for(const value of ['',...operations.keys()]){
        const option=node('option',value||t('keyAllTypes'));
        option.value=value;
        type.append(option);
      }
      let next='0', active='*', activeType='';
      const view=this;
      let selectedKey='', currentDB='', pending, reading;
      const inspector=node('section',null,'panel kv-inspector');
      const heading=node('div',null,'kv-heading'), detail=node('div',null,'kv-detail');
      const tools=node('div',null,'kv-tools'), stats=node('div',null,'kv-stats'),databases=node('div');
      const filters=node('div',null,'kv-filters'),directory=node('div',null,'kv-directory'),editor=node('div',null,'kv-editor');
      const scope=node('small'),feedback=node('div',null,'kv-feedback'),footer=node('div',null,'kv-footer');
      feedback.setAttribute('role','status');
      root.className='kv-browser';
      toolbar.className='kv-tools';
      list.className='kv-list';
      const report=node('div',null,'kv-report'),multi=node('div',null,'kv-multi');
      const checked=new Set();
      let selecting=false,analysis;
      inspector.append(heading,stats,report,multi,editor,detail);
      function size(bytes){
        if(bytes==null)return t('keyUnknown');
        const n=Number(bytes);
        const power=n>0?Math.max(0,Math.min(4,Math.floor(Math.log(n)/Math.log(1024)))):0;
        return Number((n/1024**power).toFixed(2))+' '+['B','KiB','MiB','GiB','TiB'][power];
      }
      let dbLoad,navigation;
      const abort=()=>{stopMetrics();stats.replaceChildren();samples.length=0;clearTimeout(navigation);dbLoad?.abort();pending?.abort();reading?.abort();analysis?.abort();};
      const visibleKeys=()=>[...list.querySelectorAll('[data-sql-item]')].filter(el=>!el.hidden&&!el.disabled&&
        !el.closest('details:not([open])')).map(el=>el.dataset.sqlItem).slice(0,20);
      function closeReport(){
        analysis?.abort();report.replaceChildren();
      }
      async function analyze(slow){
        closeReport();
        const controller=analysis=new AbortController();
        const live=()=>root.isConnected&&!controller.signal.aborted;
        const body=node('div'),title=node('div',null,'kv-heading');
        title.append(node('strong',t(slow?'kvSlow':'kvAnalyze')),action(t('kvRefresh'),()=>analyze(slow)),action('×',closeReport));
        report.replaceChildren(title,node('p',t(slow?'kvSlowHelp':'kvSample'),'subtle'),body);
        body.textContent=t('pending');
        if(slow){
          try{
            const result=await readNative({operation:'slowlog'},controller.signal);
            if(!live())return;
            const rows=result.rows.map(([id,time,command,duration])=>[id,new Date(time).toLocaleString(),command,duration]);
            body.replaceChildren(rows.length?grid(['ID',t('kvTime'),t('kvCommand'),t('kvDuration')],rows):node('p',t('kvNoSlow')));
          }catch{if(live())body.textContent=t('kvSlowFail');}
          return;
        }
        const sample=visibleKeys(),rows=[];
        if(!sample.length){body.textContent=t('kvNoKeys');return;}
        for(const key of sample){
          if(!live())return;
          body.textContent=t('pending')+' '+(rows.length+1)+' / '+sample.length;
          try{
            const result=await readNative(scoped({operation:'type',key}),controller.signal);
            const [,kind,,bytes]=result.rows[0];
            rows.push({key,kind,bytes:bytes==null?null:Number(bytes)});
          }catch{rows.push({key,kind:t('kvNA'),bytes:null});}
        }
        if(!live())return;
        const known=rows.filter(row=>Number.isFinite(row.bytes));
        const total=known.reduce((sum,row)=>sum+row.bytes,0);
        body.replaceChildren(node('strong',t('kvTotal')+' · '+(known.length?size(total):t('kvNA'))+' · '+known.length+'/'+rows.length));
        for(const {key,kind,bytes} of rows.sort((a,b)=>(b.bytes??-1)-(a.bytes??-1))){
          const line=action('',()=>{closeReport();show(key);});
          line.className='kv-sample';line.title=key;
          const meter=node('progress');meter.max=total||1;
          if(bytes!=null)meter.value=bytes;else meter.hidden=true;
          line.append(node('span',key),node('small',kind),meter,node('strong',size(bytes)));
          body.append(line);
        }
      }
      function clearBatch(){
        selecting=false;checked.clear();multi.replaceChildren();
      }
      function batch(){
        multi.replaceChildren();
        if(!selecting||!canManageKeys())return;
        const bar=node('div',null,'kv-tools'),plans=node('div'),op=node('select'),ttl=node('input');
        for(const id of ['EXPIRE','PERSIST','DELETE']){
          const option=node('option',t('kv'+id));option.value=id;op.append(option);
        }
        ttl.type='number';ttl.min='1';ttl.max='999999999';ttl.placeholder=t('kvSeconds');
        op.setAttribute('aria-label',t('kvBatch'));ttl.setAttribute('aria-label',t('kvSeconds'));
        const choose=action(t('kvSelectVisible'),()=>{
          checked.clear();visibleKeys().forEach(key=>checked.add(key));render();batch();
        });
        const clear=action(t('kvClear'),()=>{checked.clear();render();batch();});
        const preview=action(t('kvPreview'),async()=>{
          const operation=op.value,seconds=operation==='EXPIRE'?ttl.value:'';
          const items=[...checked],host=node('div'),records=[];
          plans.replaceChildren(host);
          preview.disabled=true;
          const live=()=>host.isConnected&&canManageKeys();
          for(const key of items){
            if(!live())return;
            const line=node('div',null,'kv-plan'),state=node('small',t('pending'));
            line.append(node('code',key),state);host.append(line);
            try{
              const result=await readNative({operation:'type',key});
              if(!live())return;
              const [,kind,old]=result.rows[0];
              const plan=await planKey({resource:key,original:kind,replacement:JSON.stringify([operation,kind,'',seconds])});
              if(!plan.id)throw Error();
              line.prepend(node('span',plan.preview+' · TTL '+(old??'—')+(seconds?' → '+seconds+'s':'')));
              state.textContent=t('kvSkipped');
              records.push({key,plan,state});
            }catch{state.textContent=t('scalarFailed');}
          }
          if(!live())return;
          preview.disabled=false;
          if(records.length!==items.length)return;
          const actions=node('div',null,'kv-tools');
          host.append(node('p',t('kvWarning'),'subtle'),actions);
          for(const path of ['SUBMIT','DIRECT']){
            if(!records.every(({plan})=>plan.paths.includes(path)))continue;
            const label=t(path==='DIRECT'?'sqlGridDirect':'sqlGridSubmit')+' · '+items.length;
            actions.append(action(label,()=>{
              actions.replaceChildren(action(t('scalarConfirm')+' · '+label,async()=>{
                actions.replaceChildren();
                for(const control of bar.querySelectorAll('button,select,input'))control.disabled=true;
                for(const {key,plan,state} of records){
                  if(!live())return;
                  state.textContent=t('pending');
                  try{
                    const receipt=await applyKey(path,plan.id);
                    state.textContent=t('scalarState'+receipt.state);
                    if(!live()||receipt.state!==(path==='DIRECT'?'APPLIED':'PROPOSED'))break;
                    checked.delete(key);
                    if(path==='DIRECT'){
                      if(operation==='DELETE')keys.delete(key);
                      if(selectedKey===key)void show(key);
                    }
                  }catch{state.textContent=t('scalarUncertain');break;}
                }
                if(live()){render();host.append(action(t('scalarBack'),batch));}
              }),action(t('kvCancel'),batch));
            }));
          }
        });
        function update(){
          plans.replaceChildren();ttl.hidden=op.value!=='EXPIRE';
          preview.disabled=!checked.size||(!ttl.hidden&&!/^[1-9]\d{0,8}$/.test(ttl.value));
        }
        op.onchange=ttl.oninput=update;update();
        bar.append(node('strong',t('kvSelected')+' '+checked.size+'/20'),choose,clear,op,ttl,preview);
        multi.append(bar,plans);
      }
      const cli=mountInspector(inspector,abort);
      heading.append(node('h2',t('kvDetail')),tools);
      const reason=()=>writeReason?.()??t('kvRestricted');
      const access=node('div',null,'kv-access');
      heading.after(access);
      function renderAccess(){
        access.replaceChildren();
        if(canManageKeys())return;
        access.append(node('small',reason()));
      }
      renderAccess();
      const cliButton=action('>_ '+t('kvCli'),cli);
      const open=action(t('kvOpen'),()=>show(pattern.value));
      open.title=t('kvHint');
      open.disabled=true;
      pattern.oninput=()=>{open.disabled=!addressable(pattern.value)||pattern.value==='*';};
      pattern.onkeydown=e=>{if(e.key==='Enter'){e.preventDefault();e.shiftKey?open.click():scan();}};
      const search=action(t('kvFilter'),()=>scan());
      search.className='primary';
      const row=node('div',null,'kv-options');
      row.append(toggle,open);
      filters.append(pattern,type,search);
      directory.append(list);
      footer.append(count,toolbar);
      root.replaceChildren(databases,node('small',t('kvRemote'),'subtle'),filters,row,scope,feedback,directory,footer);
      const empty=()=>detail.replaceChildren(node('div',t('kvSelect'),'kv-empty'),node('p',t('kvHint'),'subtle'));
      empty();
      const scoped=query=>currentDB&&!['metrics','databases','slowlog'].includes(query.operation)?{...query,database:currentDB}:query;
      const run=async query=>{
        pending?.abort();
        if(query.operation==='scan'&&query.cursor==='0'){
          closeReport();clearBatch();keys.clear();next='0';scope.textContent='';reading?.abort();selectedKey='';empty();render();
          list.replaceChildren();
        }
        const controller=pending=new AbortController();
        const cancel=action(t('kvCancel'),()=>{controller.abort();feedback.replaceChildren();});
        feedback.replaceChildren(node('span',t('pending')),cancel);
        try{
          const result=await readNative(scoped(query),controller.signal);
          if(!root.isConnected||controller.signal.aborted)return;
          feedback.replaceChildren();
          this.pages.get(root)?.(query,result.rows);
        }catch(error){
          if(!controller.signal.aborted&&root.isConnected)feedback.replaceChildren(
            node('span',t(query.operation==='scan'?'kvScanError':'kvReadError'),'error'),
            action(t('kvRetry'),()=>run(query)));
        }
      };
      const scan=()=>run({operation:'scan',cursor:'0',pattern:pattern.value||'*',type:type.value||undefined});
      function copy(text,label){
        const button=action(t(label),async()=>{
          try{
            if(navigator.clipboard?.writeText)await navigator.clipboard.writeText(text);
            else{
              const temp=node('textarea');temp.value=text;button.after(temp);temp.select();
              try{if(!document.execCommand('copy'))throw Error();}finally{temp.remove();}
            }
            button.textContent=t('kvCopied');
          }catch{button.textContent=t('kvCopyFail');}
          setTimeout(()=>button.textContent=t(label),1500);
        });
        return button;
      }
      async function show(key,mode='',cursor='0',previous=[],draft,term='',loaded){
        if(!root.isConnected||!addressable(key))return;
        clearTimeout(navigation);
        reading?.abort();
        const controller=reading=new AbortController();
        const live=()=>root.isConnected&&!controller.signal.aborted;
        const read=query=>readNative(scoped(query),controller.signal);
        selectedKey=key;
        for(const el of list.querySelectorAll('[data-sql-item]'))el.setAttribute('aria-pressed',String(el.dataset.sqlItem===key));
        const bar=node('div',null,'kv-tools'),body=node('div',null,'kv-body'),meta=node('div',null,'kv-meta');
        bar.append(action('↻ '+t('kvRefresh'),()=>show(key)),copy(key,'kvCopyKey'));
        detail.replaceChildren(node('h3',key),meta,bar,body);
        body.append(node('span',t('pending')));
        if(!editor.querySelector('details[open]'))manage();
        try{
          const [,kind,ttl,bytes]=(await read({operation:'type',key})).rows[0];
          if(!live())return;
          if(draft!==undefined&&!draft.op){
            if(kind==='none'){
              if(!canManageKeys()){body.replaceChildren(node('p',reason()));return;}
              manage(key,'string',draft);
              body.replaceChildren(node('p',t('kvDraft')));
              return;
            }
            if(kind!=='string'){body.replaceChildren(node('p',t('kvSetType')));return;}
          }
          if(kind==='none'&&draft?.type&&draft.op==='ADD'&&canManageKeys()){
            manage(key,draft.type,{...draft,op:'CREATE'});
            body.replaceChildren(node('p',t('kvDraft')));
            return;
          }
          if(kind==='none'){body.replaceChildren(node('p',t('kvGone')));return;}
          meta.append(node('strong',kind),node('span','TTL · '+(ttl==null?t('keyUnknown'):String(ttl)==='-1'?t('keyPersistent'):ttl+' s')),
            node('span',size(bytes)));
          if(draft?.op){
            if(draft.type&&draft.type!==kind){
              body.replaceChildren(node('p',t('kvWrongKind')+' · '+kind+' → '+draft.type));
              return;
            }
            if(kind==='stream'||!operations.has(kind)||!canManageKeys()){
              body.replaceChildren(node('p',t('kvRestricted')));
              return;
            }
            manage(key,kind,draft);
            body.replaceChildren(node('p',t('kvDraft')));
            return;
          }
          if(!editor.querySelector('details[open]')&&operations.has(kind)&&kind!=='stream')manage(key,kind);
          if(canManageKeys()&&kind!=='stream')bar.append(action(t('kvModify'),()=>{
            const panel=editor.querySelector('details');
            if(!panel.open)manage(key,kind);
            const current=editor.querySelector('details');
            current.open=true;current.querySelector('select').focus();
          }));
          const page=kind==='stream'?'streamPage':pagesByType.get(kind);
          const canBrowse=!!page;
          const operation=kind==='string'?(mode==='hex'?'hex':'get'):canBrowse?page:operations.get(kind)?.[0];
          if(!operation){body.replaceChildren(node('p',t('keyUnknown')));return;}
          const query={operation,key,...(canBrowse?{cursor}:{})};
          const result=loaded?.kind===kind?loaded.result:await read(query);
          if(!live())return;
          body.replaceChildren();
          if(result.redactedColumns?.length){
            body.append(node('p',t('queryWorkspaceRedacted'),'subtle'));
            return;
          }
          const clipped=result.truncated||result.truncatedCells?.length;
          if(clipped)body.append(node('p',t('kvClipped'),'subtle'));
          if(kind!=='string'&&!canBrowse){
            body.append(node('p',t('kvLength')+' · '+result.rows[0][1]));
            return;
          }
          const drafts=view.editableMembers(JSON.stringify(query),result);
          const edit=clipped||kind==='stream'?null:valueEditor(!!page,drafts);
          if(!edit){
            const badge=node('small',t('kvReadOnly'),'subtle');
            meta.append(badge);
            if(kind==='stream')body.append(node('small',t('kvStreamHint'),'subtle'));
          }
          if(kind==='string'){
            const value=result.rows[0][1];
            if(value==null){body.append(node('p',t('kvGone')));return;}
            const formatted=operation==='get'?formatJson(value):null;
            const display=node('pre',formatted&&mode!=='text'?formatted:value,'kv-content');
            const tabs=node('div',null,'kv-tools');
            for(const id of ['text',...(formatted?['json']:[]),'hex']){
              const button=action(id==='text'?t('kvText'):id.toUpperCase(),()=>show(key,id));
              button.setAttribute('aria-pressed',String(id===(mode||(formatted?'json':'text'))));
              tabs.append(button);
            }
            if(!clipped)tabs.append(copy(value,'kvCopyValue'));
            body.append(tabs,display);
            if(edit&&operation==='get'&&!/[\r\u0000�]/u.test(value)){
              const [before,after]=edit.querySelectorAll('textarea');
              edit.querySelector('input').value=key;
              before.value=after.value=value;
              display.ondblclick=()=>{edit.open=true;after.focus();after.select();};
              bar.append(action(t('kvEdit'),display.ondblclick));
              body.append(edit);
              if(draft!==undefined){
                after.value=draft;edit.open=true;after.focus();
                edit.querySelector('summary').after(node('p',t('kvDraft'),'subtle'));
              }
            }else if(edit&&draft!==undefined)body.append(node('p',t('kvRestricted'),'subtle'));
          }else{
            const more=String(result.rows[0][0]);
            const rows=result.rows.filter(row=>row[1]!=null).map(row=>row.slice(1));
            const records=rows.map(row=>Object.fromEntries(result.columns.slice(1).map((name,i)=>[name,row[i]])));
            if(records.length&&!clipped)bar.append(copy(JSON.stringify(records,null,2),'kvCopyPage'));
            const counter=node('small',null,'subtle');
            const pageLabel=t('kvPage')+' '+(previous.length+1)+' · ';
            counter.textContent=pageLabel+rows.length;
            meta.append(counter);
            const table=grid(result.columns.slice(1).map(name=>t('kv'+name)),rows,result);
            const find=node('input');
            const contains=(row,needle)=>row.some(cell=>cell!=null&&String(cell).toLowerCase().includes(needle));
            if(rows.length>1||more!=='0'||previous.length||term){
              find.value=term;
              find.type='search';find.placeholder=t('kvSearch');
              find.oninput=()=>{
                let matches=0;
                table.querySelectorAll('tbody tr').forEach((tr,i)=>{
                  tr.hidden=!contains(rows[i],find.value.toLowerCase());
                  if(!tr.hidden)matches++;
                });
                counter.textContent=pageLabel+matches+' / '+rows.length;
              };
              const search=node('div',null,'kv-tools kv-find'),status=node('small',null,'subtle');
              status.setAttribute('role','status');
              search.append(find);
              if(more!=='0'){
                const seek=action(t('kvSeek'),async()=>{
                  if(!find.value||seek.disabled)return;
                  if(body.querySelector('details[open]')){status.textContent=t('kvBusy');return;}
                  const needle=find.value.toLowerCase(),history=[...previous,cursor];
                  let next=more;
                  find.disabled=seek.disabled=true;
                  try{
                    for(let n=1;n<=10;n++){
                      status.textContent=t('kvSearching')+' '+n+' / 10';
                      const result=await read({...query,cursor:next});
                      if(!live())return;
                      if(body.querySelector('details[open]')){status.textContent=t('kvBusy');return;}
                      const after=String(result.rows[0][0]);
                      const hit=result.rows.some(row=>row[1]!=null&&contains(row.slice(1),needle));
                      if(hit||after==='0'||n===10||result.truncated||result.truncatedCells?.length){
                        await show(key,'',next,history,undefined,find.value,{kind,result});
                        return;
                      }
                      history.push(next);
                      next=after;
                    }
                  }catch{
                    if(live())status.textContent=t('kvReadError');
                  }finally{
                    find.disabled=seek.disabled=false;
                  }
                });
                seek.dataset.seek='';
                search.append(seek);
                find.onkeydown=e=>{if(e.key==='Enter'){e.preventDefault();seek.click();}};
              }
              search.append(status);
              body.append(search);
              if(term){
                find.oninput();
                if(!table.querySelector('tbody tr:not([hidden])'))status.textContent=t(more==='0'?'kvSearchEnd':'kvSeekMore');
              }
              find.addEventListener('input',()=>{status.textContent='';});
            }
            body.append(table);
            if(edit&&drafts.length){
              body.append(edit);
              view.bindRows(table,0,JSON.stringify(query),result,body);
            }
            if(previous.length)bar.append(action(t('kvPrev'),()=>show(key,'',previous.at(-1),previous.slice(0,-1),undefined,find.value)));
            if(more!=='0')bar.append(action(t('kvNext'),()=>show(key,'',more,[...previous,cursor],undefined,find.value)));
          }
        }catch{
          if(live())body.replaceChildren(node('p',t('kvReadError'),'error'),action(t('kvRetry'),()=>show(key)));
        }
      }
      function manage(key='',kind='string',draft){
        editor.replaceChildren();
        if(!canManageKeys?.())return;
        const panel=node('details'),output=node('div');
        panel.append(node('summary',t('kvManage')+(key?' · '+key:'')));
        editor.append(panel);
        function field(title,tag='input'){
          const control=node(tag),wrap=node('label');
          control.autocomplete='off';
          wrap.append(node('span',t(title)),control);
          panel.append(wrap);
          return control;
        }
        const op=field('kvManage','select'),name=field('scalarKey'),format=field('memberType','select');
        const member=field('kvField'),value=field('kvValue','textarea');
        name.value=key;
        for(const id of ['CREATE','ADD','REMOVE','RENAME','EXPIRE','PERSIST','DELETE']){
          const option=node('option',t('kv'+id));
          option.value=id;
          op.append(option);
        }
        for(const id of ['string',...pagesByType.keys()])format.append(node('option',id));
        format.value=kind;
        if(key)op.value=kind==='string'?'EXPIRE':'ADD';
        const check=action(t('scalarCheck'),()=>{
          if(!name.value||!canManageKeys())return;
          const resource=name.value,operation=op.value,kind=format.value;
          const args=[operation,kind,member.parentElement.hidden?'':member.value,value.parentElement.hidden?'':value.value];
          const host=node('div');
          output.replaceChildren(node('pre',JSON.stringify([resource,...args])),host);
          previewKey(host,{resource,original:operation==='CREATE'?'none':kind,replacement:JSON.stringify(args)},()=>{
            const target=operation==='RENAME'?args[3]:resource;
            if(['DELETE','RENAME'].includes(operation))keys.delete(resource);
            if(operation!=='DELETE')keys.add(target);
            render();
            panel.open=false;
            show(target).then(()=>{if(selectedKey===target&&root.isConnected)detail.prepend(node('p',t('scalarStateAPPLIED'),'subtle'));});
          });
        });
        const cancel=action(t('kvCancel'),()=>{
          panel.open=false;
          if(selectedKey)show(selectedKey);
          else manage();
        });
        const buttons=node('div',null,'kv-tools');
        buttons.append(check,cancel);
        panel.append(buttons,output);
        function update(){
          const indexed=['hash','zset'].includes(format.value);
          member.parentElement.hidden=!indexed||!['CREATE','ADD','REMOVE'].includes(op.value);
          value.parentElement.hidden=['DELETE','PERSIST'].includes(op.value)||indexed&&op.value==='REMOVE';
          check.disabled=!name.value||format.value==='string'&&['ADD','REMOVE'].includes(op.value);
          output.replaceChildren();
        }
        if(draft!==undefined){
          op.value=draft.op||'CREATE';
          member.value=draft.member??'';
          value.value=draft.value??draft;
          panel.open=true;
          update();
          (value.parentElement.hidden?check:value).focus({preventScroll:true});
          panel.scrollIntoView({block:'nearest'});
        }
        panel.oninput=update;
        op.onchange=format.onchange=()=>{member.value='';value.value='';update();};
        update();
      }
      manage();

      const samples=[];
      let timer,metricRequest,watching=false;
      function stopMetrics(){
        watching=false;
        clearTimeout(timer);
        metricRequest?.abort();
      }
      async function sample(automatic=false){
        clearTimeout(timer);
        if(!root.isConnected){stopMetrics();return;}
        if(automatic!==true||!document.hidden){
          metricRequest?.abort();
          const request=metricRequest=new AbortController();
          try{
            const data=await readNative({operation:'metrics'},request.signal);
            if(!root.isConnected||request.signal.aborted)return;
            displayMetrics(data.rows[0]);
          }catch{
            if(!root.isConnected||request.signal.aborted)return;
            stopMetrics();
            stats.replaceChildren(node('small',t('kvReadError')),action(t('kvRetry'),sample));
            return;
          }
        }
        if(watching)timer=setTimeout(()=>sample(true),5000);
      }
      const metricsButton=action(t('keyMetrics'),sample);
      metricsButton.dataset.metrics='';
      tools.append(metricsButton);
      tools.append(action(t('keyDatabases'),loadDatabases));
      tools.append(cliButton);
      const memory=action(t('kvAnalyze'),()=>analyze(false));
      memory.dataset.memory='';tools.append(memory);
      {
        const slow=action(t('kvSlow'),()=>analyze(true));slow.dataset.slow='';tools.append(slow);
      }
      if(canManageKeys()){
        const button=action(t('kvBatch'),()=>{
          if(selecting)clearBatch();else selecting=true;
          render();batch();
        });
        button.dataset.batch='';tools.append(button);
      }
      if(canManageKeys())tools.append(action('+ '+t('kvCREATE'),()=>{
        if(currentDB)return;
        manage();editor.querySelector('details').open=true;editor.querySelector('input').focus();
      }));
      if(canManageKeys())tools.lastElementChild.dataset.create='';
      async function loadDatabases(){
        dbLoad?.abort();
        const controller=dbLoad=new AbortController();
        if(!databases.childElementCount)databases.textContent=t('pending');
        try{
          const result=await readNative({operation:'databases'},controller.signal);
          if(root.isConnected&&!controller.signal.aborted)displayDatabases(result.rows);
        }catch{
          if(root.isConnected&&!controller.signal.aborted){
            databases.querySelector('small')?.remove();
            if(!databases.childElementCount)databases.replaceChildren();
            databases.append(node('small',t('kvDbError')));
          }
        }
      }
      function displayDatabases(rows){
        const selector=node('select');
        selector.setAttribute('aria-label',t('keyDatabases'));
        const available=new Set(rows.map(row=>row[0]).filter(value=>/^\d{1,5}$/.test(value)));
        const configured=rows[0][2]??'0';
        available.delete(configured);
        const totals=node('small',null,'subtle');
        const summarize=()=>{
          const row=rows.find(r=>r[0]===(currentDB||configured));
          totals.textContent=row?.[3]!=null?t('kvKeys')+' '+row[3]+' · '+t('kvExpiring')+' '+row[4]+(Number(row[5])>0?' · '+t('kvAvg')+' '+Math.round(Number(row[5])/1000)+' s':''):'';
        };
        if(currentDB)available.add(currentDB);
        for(const value of ['',...available]){
          const choice=node('option',value?'DB '+value:'DB '+configured+' · '+t('sqlDefaultDatabase'));
          choice.value=value;
          selector.append(choice);
        }
        selector.value=currentDB;
        selector.onchange=()=>{
          if(!root.isConnected||!changeScope(selector.value)){selector.value=currentDB;return;}
          abort();currentDB=selector.value;selectedKey='';empty();feedback.replaceChildren();
          tools.querySelector('[data-batch]')?.toggleAttribute('hidden',!!currentDB);
          tools.querySelector('[data-create]')?.toggleAttribute('hidden',!!currentDB);
          manage();renderAccess();summarize();scope.textContent='';
          closeReport();clearBatch();keys.clear();next='0';active='*';activeType='';pattern.value='*';type.value='';
          render();scan();
        };
        const single=rows[0][1]==='standalone';
        selector.disabled=!single&&!currentDB;
        const label=node('label',null,'kv-db');
        label.append(node('span',t('kvDb')),selector);
        summarize();
        databases.replaceChildren(label,totals);
        if(!single)databases.append(node('small',t('keyDbZero'),'subtle'));
      }
      function displayMetrics([time,memory,clients,rate,...rest]){
        samples.push({keyMemory:memory,keyClients:clients,keyHitRate:rate,kvOps:rest[0],time});
        if(samples.length>30)samples.shift();
        const field=(name,value,unit='')=>{
          const cell=node('div');
          cell.append(node('small',t(name)),node('strong',value==null?t('keyUnknown'):value+unit));
          if(samples.length>1&&Object.hasOwn(samples[0],name)){
            const bars=node('div',null,'kv-trend');
            const peak=Math.max(1,...samples.map(row=>Number(row[name])||0));
            for(const row of samples){
              const bar=node('i');
              bar.style.height=row[name]==null?'0':Math.max(4,Number(row[name])/peak*100)+'%';
              bar.title=row.time+' · '+(row[name]==null?t('keyUnknown'):name==='keyMemory'?size(row[name]):row[name]+unit);
              bars.append(bar);
            }
            cell.append(bars);
          }
          return cell;
        };
        const date=new Date(time);
        const stamp=node('small',t('keyNode')+' · '+(Number.isNaN(date.getTime())?time:date.toLocaleTimeString()));
        stamp.title=time;
        const controls=node('div',null,'kv-tools');
        const toggle=action(t(watching?'kvPause':'kvLive'),()=>{
          if(watching)stopMetrics();
          else {watching=true;sample();}
          toggle.textContent=t(watching?'kvPause':'kvLive');
        });
        toggle.dataset.watch='';
        controls.append(stamp,toggle,action(t('kvRefresh'),sample),action(t('kvCloseMetrics'),()=>{
          stopMetrics();samples.length=0;stats.replaceChildren();
        }));
        stats.replaceChildren(field('keyMemory',size(memory)),field('keyClients',clients),field('keyHitRate',rate,'%'),
          ...rest.map((v,i)=>field('kv'+['Ops','Hits','Misses','Expired','Evicted','Blocked','Peak','Rss','Max','In','Out','Commands'][i],
            i===8&&v==='0'?t('kvUnlimited'):i>=6&&i<=10?size(v):v)),controls);
      }
      function render(){
        toolbar.replaceChildren();
        if(next!=='0' && keys.size<1000)
          toolbar.append(action(t('keyContinue'),()=>run({operation:'scan',cursor:next,pattern:active,type:activeType||undefined})));
        count.textContent=t('keyLoaded')+' · '+keys.size+(next!=='0'&&keys.size>=1000?' · '+t('keyLimit'):'');
        list.replaceChildren();
        if(!keys.size)list.append(node('p',t(next==='0'?'kvEmpty':'kvMore'),'subtle'));
        const folders=new Map();
        for(const key of keys){
          let container=list, prefix='';
          if(grouped.checked){
            for(const part of key.split(':',9).slice(0,-1)){
              prefix+=part+':';
              if(!folders.has(prefix)){
                const folder=node('details',null,'sql-tree-branch'), body=node('div');
                folder.open=true;
                folder.dataset.sqlName=prefix;
                const summary=node('summary'),caption=node('span',part+':');
                caption.title=prefix;
                summary.append(caption);
                folder.append(summary,body);
                container.append(folder);
                folders.set(prefix,body);
              }
              container=folders.get(prefix);
            }
          }
          const item=action('',()=>show(key));
          item.className='kv-key';
          item.dataset.sqlItem=key;
          item.dataset.sqlName=key;
          item.setAttribute('aria-pressed',String(key===selectedKey));
          item.title=key;
          item.append(node('span',prefix?key.slice(prefix.length):key||'""'));
          if(!addressable(key)){item.disabled=true;item.title=t('keyUnsafe');}
          if(selecting){
            const line=node('div',null,'kv-choice'),choice=node('input');
            choice.type='checkbox';choice.checked=checked.has(key);
            choice.setAttribute('aria-label',key);
            choice.disabled=item.disabled||(!choice.checked&&checked.size>=20);
            choice.onchange=()=>{
              if(choice.checked&&checked.size<20)checked.add(key);else checked.delete(key);
              render();batch();
            };
            line.append(choice,item);container.append(line);
          }else container.append(item);
        }
        filterTree();
      }
      view.draftCommand=(text,error)=>{
        const [command,key,value,...extra]=text.trim().split(/\s+/);
        const op=new Map([['SET','SET'],['DEL','DELETE'],['PERSIST','PERSIST'],['EXPIRE','EXPIRE'],['RENAME','RENAME']]).get(command.toUpperCase());
        const spec=memberCommands.get(command.toUpperCase());
        if(!root.isConnected||!op&&!spec)return false;
        const change=spec?memberDraft(spec,text.trim().split(/\s+/).slice(2)):null;
        const needsValue=['SET','EXPIRE','RENAME'].includes(op);
        error.textContent='';
        if(!addressable(key)||(spec?!change||change.member?.length>512:extra.length||needsValue!==(value!==undefined))||/["'\\\r\n]/.test(text)
          ||op==='EXPIRE'&&!/^[1-9]\d{0,8}$/.test(value)||op==='RENAME'&&(!addressable(value)||key===value))
          error.textContent=t(spec?'kvMemberHelp':'kvSetHelp');
        else if(currentDB||(!canManageKeys()&&(op!=='SET'||!canReplaceString())))error.textContent=reason();
        else if(editor.querySelector('details[open]')||detail.querySelector('details[open]'))error.textContent=t('kvBusy');
        else {
          show(key,'','0',[],change??(op==='SET'?value:{op,value:value??''}));
          inspector.scrollIntoView({block:'nearest'});
        }
        return true;
      };
      list.onkeydown=event=>{
        if(!event.target.matches('.kv-key')||event.altKey||event.ctrlKey||event.metaKey)return;
        const keys=[...list.querySelectorAll('.kv-key:not(:disabled)')].filter(el=>el.getClientRects().length);
        const index=keys.indexOf(event.target);
        const target={ArrowDown:index+1,ArrowUp:index-1,Home:0,End:keys.length-1}[event.key];
        if(target===undefined)return;
        event.preventDefault();
        const next=keys[target];
        if(next){
          next.focus({preventScroll:true});
          next.scrollIntoView({block:'nearest'});
          clearTimeout(navigation);
          navigation=setTimeout(()=>{
            if(document.activeElement===next&&!selecting&&!editor.querySelector('details[open]')&&!detail.querySelector('details[open]'))next.click();
          },140);
        }
      };
      grouped.onchange=render;
      type.onchange=scan;
      render();
      this.pages.set(root,(query,rows)=>{
        if(!root.isConnected)return;
        if(query.operation==='databases')return displayDatabases(rows);
        if(query.operation==='metrics')return displayMetrics(rows[0]);
        if(query.operation!=='scan')return;
        if(query.cursor==='0'){
          directory.scrollTop=0;
          reading?.abort();selectedKey='';empty();
          if(!editor.querySelector('details[open]'))manage();
        }
        if(query.cursor==='0')scope.textContent='';
        const state=rows[0][2];
        if(state==='drift'){keys.clear();scope.textContent=t('kvDrift');}
        else if(state==='partial')scope.textContent=t('kvPartial');
        else if(state&&scope.textContent!==t('kvPartial'))scope.textContent=t('kvScope')+' · '+state;
        if(query.cursor!==next||next==='0'||keys.size>=1000||(query.type??'')!==activeType||(query.pattern??'*')!==active)keys.clear();
        active=query.pattern??'*';
        activeType=query.type??'';
        type.value=activeType;
        pattern.value=active;pattern.oninput();
        next=String(rows[0][0]);
        for(const [,key] of rows)if(typeof key==='string')keys.add(key);
        render();
      });
      loadDatabases();
      scan();
    },
    readAfterChange(key,type,locator){
      return type?{operation:pagesByType.get(type),key,cursor:type==='list'?locator:'0'}:{operation:'get',key};
    },
    bindRows(host,offset,text,result,container){
      if(result.truncated||result.truncatedCells?.length||result.redactedColumns?.length)return;
      let query;
      try{query=JSON.parse(text);}catch{return;}
      if(query?.operation==='get'&&typeof result.rows[0]?.[1]==='string'){
        const formatted=formatJson?.(result.rows[0][1]);
        if(formatted){
          const branch=node('details'),stack=[branch];
          branch.append(node('summary','JSON'));
          for(const raw of formatted.split('\n')){
            const line=raw.trim();
            if(/[\[{]$/.test(line)){
              const group=node('details');
              group.open=stack.length===1;
              group.append(node('summary',line));
              stack.at(-1).append(group);
              stack.push(group);
            }else{
              if(/^[}\]]/.test(line))stack.pop();
              stack.at(-1).append(node('div',line));
            }
          }
          host.append(branch);
        }
      }
      const drafts=this.editableMembers(text,result);
      const pick=container.querySelector('[data-member-pick]');
      const panel=container.querySelector('[data-value-preview]');
      host.querySelectorAll('tbody tr').forEach((row,i)=>{
        const values=result.rows[offset+i];
        if(!values)return;
        if(pick&&collections.has(query?.operation)){
          const index=drafts.findIndex(d=>d.locator===values[1]);
          if(index<0)return;
          row.ondblclick=()=>{
            pick.closest('details').open=true;
            pick.value=String(index);
            pick.onchange();
          };
        }else if(panel&&query?.operation==='get'&&values[0]===query.key&&addressable(query.key)
            &&typeof values[1]==='string'&&!/[\r\u0000�]/u.test(values[1])){
          row.ondblclick=()=>{
            const [before,after]=panel.querySelectorAll('textarea');
            panel.open=true;
            panel.querySelector('input').value=query.key;
            before.value=after.value=values[1];
            after.dispatchEvent(new Event('input'));
            after.focus();after.select();
          };
        }
      });
    },
    editableMembers(text,result){
      if(!result || result.truncated || result.truncatedCells?.length || result.redactedColumns?.length)return [];
      let query;
      try {query=JSON.parse(text);} catch {return [];}
      const type=[...pagesByType].find(([,op])=>op===query?.operation)?.[0];
      if(!type || typeof query.key!=='string' || !addressable(query.key))return [];
      const drafts=[];
      for(const [,locator,value] of result.rows){
        const original=type==='set'?'1':value;
        if(typeof locator!=='string'||!addressable(locator)||typeof original!=='string'||/[\r\u0000�]/u.test(original))continue;
        if(type==='list'&&!/^(0|[1-9]\d{0,3})$/.test(locator))continue;
        drafts.push({key:query.key,type,locator,original});
      }
      return drafts;
    },
    result(text,result){
      let query;
      try {query=JSON.parse(text);} catch {return;}
      if(!result?.rows?.length || !(collections.has(query?.operation)||['scan','type','ttl','databases','metrics'].includes(query?.operation)))return;
      if(query.operation==='scan'&&!/^(?:[a-f0-9-]{36}:\d{1,5}:)?\d{1,20}$/.test(String(result.rows[0][0])))return;
      this.pages.get(tree.firstElementChild)?.(query,result.rows);
    }
  };
};
