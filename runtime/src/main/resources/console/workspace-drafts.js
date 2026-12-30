(() => {
  'use strict';

  const maxChanges=16;

  // JDBC codes here are the normalized grid types supplied by the write provider.
  const integerBits=new Map([[-6,8],[5,16],[4,32],[-5,64]]);
  const date=/^\d{4}-\d\d-\d\d$/;
  const time=/^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d{1,9})?$/;
  function calendarDay(text) {
    if (!date.test(text) || text.startsWith('0000')) return false;
    const d=new Date(text+'T00:00:00Z');
    return Number.isFinite(d.getTime()) && d.toISOString().startsWith(text);
  }
  function validScalar(type,value) {
    if (integerBits.has(type)) {
      if (!/^(0|-?[1-9][0-9]{0,18})$/.test(value)) return false;
      const n=BigInt(value);
      return type===-6 ? BigInt.asUintN(8,n)===n : BigInt.asIntN(integerBits.get(type),n)===n;
    }
    switch(type) {
      case 1: case 12: case -9: case 2005: case 2003: return true; // text and native text[] literals
      case -1: case -16:
        // Validate only. Re-encoding JSON would round large integers.
        try { JSON.parse(value); return true; } catch { return false; }
      case 2: return /^-?\d+(\.\d+)?$/.test(value);
      case 7: case 8:
        return /^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$/.test(value)
          && Number.isFinite(type===7?Math.fround(Number(value)):Number(value));
      case 16: return /^(true|false|t|f)$/.test(value);
      case 91: return calendarDay(value);
      case 92: return time.test(value);
      case 93: return calendarDay(value.slice(0,10)) && value[10]===' ' && time.test(value.slice(11));
      case 2014: {
        const zone=/(?:Z|[+-](?:(?:0\d|1[0-7]):[0-5]\d|18:00))$/.exec(value);
        return !!zone && calendarDay(value.slice(0,10)) && /[ T]/.test(value[10])
          && time.test(value.slice(11,zone.index));
      }
      case 1111: return /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/i.test(value);
      default: return false;
    }
  }

  function incomplete(result) {
    return !!((result.truncated && result.moreRows!==true) || result.clipped
      || result.truncatedCells?.length || result.redactedColumns?.length);
  }

  // Missing insert fields mean DEFAULT. SQL NULL and an empty string remain distinct.
  function draft(result) {
    const {references,origin,rows}=result;
    const invalid=()=>{throw new Error('WORKSPACE_DRAFT_INVALID');};
    if (!references?.result || !origin || origin.denial || incomplete(result)
        || references.rows.length!==rows.length || new Set(references.rows).size!==rows.length) invalid();
    if (!origin.columns?.length) invalid();
    for (const row of rows) {
      if (!Array.isArray(row) || row.length!==origin.columns.length) invalid();
      for (const value of row) if (value!==null && typeof value!=='string') invalid();
    }
    const originals=new Map(rows.map((row,i)=>[references.rows[i],row.slice()]));
    const changes=new Map(), history=[];
    let version=0, next=0;
    function replace(id,change) {
      const prior=changes.get(id);
      if (!prior && !originals.has(id) && change?.action!=='INSERT') invalid();
      if (change && !prior && changes.size>=maxChanges) invalid();
      if (history.length===200) history.shift();
      history.push([[id,prior]]);
      apply(id,change);
    }
    function apply(id,change) {
      if (change) changes.set(id,change);
      else changes.delete(id);
      version++;
    }
    function insert() {
      const id='new-'+(++next);
      if (originals.has(id)) invalid();
      replace(id,{action:'INSERT',fields:new Map()});
      return id;
    }
    function set(id,index,value) {
      const col=origin.columns[index],prior=changes.get(id),creating=prior?.action==='INSERT';
      if (!Number.isInteger(index) || !col || col.ordinal!==index || prior?.action==='DELETE'
          || (!col.writable && !(creating && (col.key || col.insertOnly))) || (!creating && (!originals.has(id)||col.key))
          || (value===null && col.key)) invalid();
      validate(col,value);
      const fields=new Map(prior?.fields);
      if (value===undefined || (!creating && originals.get(id)[index]===value)) fields.delete(index);
      else fields.set(index,value);
      replace(id,creating || fields.size ? {action:creating?'INSERT':'UPDATE',fields}:null);
    }
    function validate(col,value) {
      if (value!=null) {
        if (typeof value!=='string' || value.length>8192 || value.includes('\0')) invalid();
        if (!validScalar(col.jdbcType,value)) invalid();
      }
    }
    function paste(text) {
      if(!text || text.length>262144)invalid();
      const lines=text.replaceAll('\r\n','\n').replace(/\n$/,'').split('\n');
      if(lines.length+changes.size>maxChanges)invalid();
      const key=origin.columns.findIndex(col=>col.key);
      if(key<0)invalid();
      const keys=new Set([...originals.values()].map(row=>row[key]));
      for(const change of changes.values())if(change.action==='INSERT')keys.add(change.fields.get(key));
      const staged=lines.map((line,index)=>{
        const cells=line.split('\t');
        try{
          if(cells.length!==origin.columns.length || keys.has(cells[key]) || line.includes('\r'))invalid();
          const fields=new Map();
          for(const [i,value] of cells.entries()){
            const col=origin.columns[i];
            if(col.ordinal!==i || (!col.key&&!col.writable&&!col.insertOnly))invalid();
            validate(col,value);
            fields.set(i,value);
          }
          keys.add(cells[key]);
          const id='new-'+(next+index+1);
          if(originals.has(id))invalid();
          return [id,{action:'INSERT',fields}];
        }catch(error){error.row=index+1;throw error;}
      });
      if(history.length===200)history.shift();
      history.push(staged.map(([id])=>[id,undefined]));
      for(const entry of staged)apply(...entry);
      next+=staged.length;
    }
    function removeMany(ids) {
      const prior=[...new Set(ids)].map(id=>[id,changes.get(id)]);
      if(!prior.length)return;
      let count=changes.size;
      for(const [id,change] of prior){
        if(!originals.has(id) && change?.action!=='INSERT')invalid();
        if(!change)count++;
        else if(change.action==='INSERT')count--;
      }
      if(count>maxChanges)invalid();
      if(history.length===200)history.shift();
      // Reinsert the previous changes in order, including cancelled temporary rows.
      const reset=[...new Set([...changes.keys(),...prior.map(([id])=>id)])].map(id=>[id,null]);
      history.push(reset.concat([...changes]));
      for(const [id] of prior)apply(id,originals.has(id)?{action:'DELETE',fields:new Map()}:null);
    }
    function undo() {
      for(const entry of history.pop()??[])apply(...entry);
    }
    function snapshot() {
      return {result:references.result,version,changes:[...changes].map(([id,{action,fields}])=>({
        action,...(action==='INSERT'?{temporaryId:id}:{row:id}),
        fields:[...fields].map(([ordinal,value])=>({ordinal,value}))
      }))};
    }
    return {insert,set,remove:id=>removeMany([id]),removeMany,undo,paste,snapshot,restore:id=>replace(id,null),
      read(id,index) {
        const fields=changes.get(id)?.fields;
        return fields?.has(index)?fields.get(index):originals.get(id)?.[index];
      }};
  }
  window.RivomeshWorkspaceDraft=draft;
})();

(() => {
  'use strict';
  window.RivomeshDraftDialog=function(result,{preview,submit,requestId,show,signal,row,column,initialAction}) {
    const english=document.documentElement.lang==='en';
    const msg=(zh,en)=>english?en:zh;
    function element(tag,text) {
      const item=document.createElement(tag);
      if(text!=null)item.textContent=text;
      return item;
    }
    function button(title,run) {
      const item=element('button',title);
      item.type='button';
      item.className='quiet';
      item.onclick=run;
      return item;
    }
    const model=window.RivomeshWorkspaceDraft(result);
    const dialog=element('dialog'),strip=element('div'),scroll=element('div'),output=element('div');
    dialog.className='sql-draft-dialog';
    strip.className='sql-draft-toolbar';
    scroll.className='sql-grid-scroll';
    output.setAttribute('aria-live','polite');
    const {origin,references}=result;
    const selected=new Set();
    let frozen=false,previewGeneration=0,sortColumn=null,ascending=true;
    const title=msg('编辑数据','Edit data')+' · '+[origin.database,origin.schema,origin.table].join('.');
    dialog.setAttribute('aria-label',title);
    const pastePanel=element('div');
    const filter=element('input'),count=element('span');
    filter.type='search';
    filter.placeholder=msg('筛选当前结果','Filter loaded results');
    filter.setAttribute('aria-label',filter.placeholder);
    const pageSize=100;
    let page=Math.floor((row??0)/pageSize);
    const move=delta=>{page+=delta;selected.clear();render();scroll.scrollTop=0;};
    const previous=button(msg('上一页','Previous page'),()=>move(-1));
    const next=button(msg('下一页','Next page'),()=>move(1));
    const position=element('span');
    position.setAttribute('aria-live','polite');
    filter.oninput=()=>{page=0;selected.clear();render();};
    function revealAdded(){
      filter.value='';
      sortColumn=null;
      page=Number.MAX_SAFE_INTEGER;
      selected.clear();
    }
    const add=button(msg('新增行','Add row'),()=>change(()=>{model.insert();revealAdded();}));
    const paste=button(msg('批量粘贴','Paste rows'),()=>{
      const area=element('textarea'),warning=element('p');
      area.rows=5;
      area.setAttribute('aria-label',msg('粘贴制表符分隔的行','Paste tab-separated rows'));
      const apply=button(msg('添加到草稿','Add to draft'),()=>{
        try{model.paste(area.value);revealAdded();pastePanel.replaceChildren();output.replaceChildren();render();}
        catch(e){warning.textContent=(e.row?msg('第 '+e.row+' 行 · ','Row '+e.row+' · '):'')+
          msg('请检查列数、类型、重复主键或行数上限。未添加任何行。','Check column count, types, duplicate keys or row limit. No rows added.');}
      });
      previewGeneration++;
      for(const control of dialog.querySelectorAll('button,input'))if(control!==close)control.disabled=true;
      output.replaceChildren();
      pastePanel.replaceChildren(element('p',msg('按列顺序粘贴，不含标题。每行一条，列用制表符分隔。空文本和 NULL 均按原文保留。',
        'Paste rows without headers in column order. Tabs separate fields. Empty text and NULL stay literal.')),
        element('pre',result.columns.join(' · ')),area,warning,apply,
        button(msg('取消','Cancel'),()=>{pastePanel.replaceChildren();output.replaceChildren();render();}));
      area.focus();
    });
    const remove=button(msg('删除选中行','Delete selected'),()=>change(()=>{
      model.removeMany(selected);
      selected.clear();
    }));
    const undo=button(msg('撤销','Undo'),()=>change(()=>model.undo()));
    const save=button(msg('保存并预览 SQL','Save and preview SQL'),async()=>{
      const {version,result:handle,changes}=model.snapshot();
      if(!changes.length)return;
      const attempt=++previewGeneration;
      save.disabled=true;
      output.textContent=msg('正在生成预览…','Preparing preview…');
      try{
        const plan=await preview({result:handle,changes});
        if(!dialog.open || attempt!==previewGeneration || model.snapshot().version!==version)return;
        output.replaceChildren();
        for(const line of plan.lines){
          const text=values=>values.map(v=>origin.columns[v.ordinal].name+' = '+JSON.stringify(v.value)).join(', ');
          output.append(element('strong',line.action),element('pre',text(line.before)+' → '+text(line.after)),
            element('pre',line.statement.template+'\n'+text(line.statement.parameters)));
        }
        review(plan,version,attempt);
      }catch(error){
        if(dialog.open && attempt===previewGeneration && model.snapshot().version===version)output.textContent=error.message;
      }finally{if(dialog.open && attempt===previewGeneration && model.snapshot().version===version)save.disabled=false;}
    });
    const close=button(msg('关闭','Close'),leave);
    function review(plan,version,attempt){
      if(typeof submit!=='function'||typeof requestId!=='function')return;
      const routes=[['SUBMIT',msg('提交审批','Submit for approval')],['DIRECT',msg('直接执行','Execute directly')]]
        .filter(([path])=>plan.availableActions?.includes(path));
      if(!routes.length && !origin.identity){
        output.append(element('p',msg('仅预览，未写入。请核对连接账号的写入权限和表结构可见性。',
          'Preview only. No changes were written. Check the database account and metadata visibility.')));
        return;
      }
      if(!routes.length){
        output.append(element('p',msg('仅预览。请核对当前库的写入授权和集群节点版本。',
          'Preview only. Check write access to this database and cluster node versions.')));
        return;
      }
      const reason=element('input');
      reason.placeholder=msg('变更原因','Reason');
      reason.setAttribute('aria-label',reason.placeholder);
      reason.maxLength=512;
      output.append(reason);
      const buttons=routes.map(([action,title])=>{
        const confirm=button(title,async()=>{
          if(frozen||signal.aborted||attempt!==previewGeneration||version!==model.snapshot().version||!reason.value.trim())return;
          if(!(plan.expiresAt>Date.now())){
            output.textContent=msg('预览已过期，请重新生成。','Preview expired. Prepare a new preview.');
            return;
          }
          const id=requestId();
          frozen=true;
          previewGeneration++;
          for(const control of dialog.querySelectorAll('button,input'))if(control!==close)control.disabled=true;
          output.textContent=msg('正在提交','Submitting')+' · '+id;
          let receipt;
          try{
            receipt=await submit({planId:plan.planId,version:plan.version,action,reason:reason.value.trim()},id);
          }catch{ /* A failed response cannot prove a rollback. */ }
          if(!dialog.open||signal.aborted)return;
          const status={
            PROPOSED:msg('已提交审批','Submitted for approval'),
            COMMITTED:msg('已提交，请刷新查询','Committed. Refresh the query'),
            ROLLED_BACK:msg('已回滚，草稿已保留','Rolled back. Draft retained')
          }[receipt?.state]??msg('结果待核对，请查看变更记录，勿重复提交','Check change history before taking further action');
          output.textContent=[status,id,receipt?.id,receipt?.code].filter(Boolean).join(' · ');
          if(receipt?.state==='ROLLED_BACK'){frozen=false;render();}
        });
        confirm.disabled=true;
        output.append(confirm);
        return confirm;
      });
      reason.oninput=()=>{for(const item of buttons)item.disabled=frozen||!reason.value.trim();};
    }
    function leave(){
      if(frozen)return dialog.close();
      previewGeneration++;
      if(!pastePanel.querySelector('textarea')?.value && !model.snapshot().changes.length && !scroll.querySelector('td [data-grid-editor]'))return dialog.close();
      output.replaceChildren(element('p',msg('放弃未保存的行变更？','Discard the pending changes?')),
        button(msg('返回编辑','Keep editing'),()=>{
          output.replaceChildren();
          if(!pastePanel.childElementCount && !scroll.querySelector('td [data-grid-editor]'))render();
        }),
        button(msg('放弃并关闭','Discard and close'),()=>dialog.close()));
    }
    let editLocks=[];
    function change(fn,focus){
      try{fn();output.replaceChildren();render(focus);}
      catch{output.textContent=msg('请检查字段类型和数值范围，每次最多变更 16 行。','Check the field type and range. Change at most 16 rows at a time.');}
    }
    function render(focus){
      let restore;
      for(const control of editLocks)control.disabled=false;
      editLocks=[];
      const {changes}=model.snapshot();
      add.disabled=undo.disabled=paste.disabled=filter.disabled=false;
      save.disabled=!changes.length;
      const states=new Map(changes.map(c=>[c.row??c.temporaryId,c.action]));
      const all=[...references.rows,...changes.filter(c=>c.action==='INSERT').map(c=>c.temporaryId)];
      const needle=filter.value.trim().toLowerCase();
      const ids=needle?all.filter(id=>origin.columns.some(col=>
        String(model.read(id,col.ordinal)??'').toLowerCase().includes(needle))):all;
      count.textContent=ids.length+' / '+all.length+msg(' 行 · 全部变更 ',' rows · all changes ')+changes.length;
      if(sortColumn!==null){
        const column=origin.columns[sortColumn];
        const numeric=[-6,4,-5,5].includes(column.jdbcType);
        const order=value=>value===undefined?0:value===null?1:2;
        ids.sort((a,b)=>{
          const x=model.read(a,sortColumn),y=model.read(b,sortColumn);
          const comparison=order(x)-order(y) || (x===y?0:numeric?(BigInt(x)<BigInt(y)?-1:1):x.localeCompare(y));
          return ascending?comparison:-comparison;
        });
      }
      const pages=Math.max(1,Math.ceil(ids.length/pageSize));
      page=Math.max(0,Math.min(page,pages-1));
      const start=page*pageSize,visible=ids.slice(start,start+pageSize);
      previous.hidden=next.hidden=position.hidden=pages===1;
      previous.disabled=page===0;
      next.disabled=page===pages-1;
      position.textContent=msg('已加载结果 · ','Loaded rows · ')+(page+1)+' / '+pages;
      for(const id of selected)if(!visible.includes(id)||states.get(id)==='DELETE')selected.delete(id);
      remove.disabled=!selected.size;
      // A plain edit cannot move the row unless the filter or sort depends on its value.
      const existing=focus?.ordinal!=null && !needle && sortColumn===null
        ? scroll.querySelector('tbody')?.rows[visible.indexOf(focus.id)] : null;
      const table=element('table');
      table.className='sql-result-grid';
      const head=table.createTHead().insertRow();
      head.append(element('th',msg('选择','Select')));
      for(const [index,name] of result.columns.entries()){
        const th=element('th'),sorted=sortColumn===index;
        if(sorted)th.setAttribute('aria-sort',ascending?'ascending':'descending');
        const sort=button(name+(sorted?(ascending?' ↑':' ↓'):''),()=>{
          ascending=sorted?!ascending:true;
          page=0;selected.clear();sortColumn=index;
          render();
        });
        sort.title=msg('仅排序当前结果','Sort loaded rows only');
        th.append(sort);
        if(origin.columns[index].insertOnly)th.append(element('small',msg('仅新增时可填','Insert only')));
        head.append(th);
      }
      head.append(element('th',msg('操作','Actions')));
      const body=table.createTBody();
      for(const [n,id] of visible.entries()){
        if(existing && id!==focus.id)continue;
        const tr=body.insertRow(),state=states.get(id),check=element('input');
        check.type='checkbox';
        check.checked=selected.has(id);
        check.disabled=state==='DELETE';
        check.setAttribute('aria-label',msg('选择行 ','Select row ')+(start+n+1));
        check.onchange=()=>{if(check.checked)selected.add(id);else selected.delete(id);remove.disabled=!selected.size;};
        tr.insertCell().append(check);
        for(const col of origin.columns){
          const td=tr.insertCell(),v=model.read(id,col.ordinal);
          td.textContent=v===undefined?'DEFAULT':v===null?'NULL':JSON.stringify(v);
          td.oncopy=event=>{
            if(event.target!==td || td.querySelector('[data-grid-editor]') || !event.clipboardData)return;
            event.preventDefault();
            event.clipboardData.setData('text/plain',v===undefined?'DEFAULT':v===null?'NULL':v);
          };
          if(state==='DELETE'||!(col.writable||state==='INSERT'&&(col.key||col.insertOnly)))continue;
          td.tabIndex=0;
          if(focus?.id===id && focus.ordinal===col.ordinal)restore=td;
          const edit=()=>{
            previewGeneration++;
            if(frozen||pastePanel.childElementCount)return;
            const editing=scroll.querySelector('td [data-grid-editor]');
            if(editing){editing.focus();return;}
            editLocks=[...dialog.querySelectorAll('button,input')].filter(control=>control!==close&&!control.disabled);
            for(const control of editLocks)control.disabled=true;
            output.replaceChildren();
            const multiline=[-1,-16,2005,2003].includes(col.jdbcType) || [1,12,-9].includes(col.jdbcType) && /[\r\n]/.test(v??'');
            const field=element(multiline?'textarea':'input');
            field.dataset.gridEditor='';
            field.placeholder=({16:'true / false',91:'YYYY-MM-DD',92:'HH:mm:ss',
              93:'YYYY-MM-DD HH:mm:ss',2014:'YYYY-MM-DD HH:mm:ss+08:00',2003:'{"a","b"}'})[col.jdbcType]??'';
            field.value=v??'';
            field.setAttribute('aria-label',col.name);
            const target={id,ordinal:col.ordinal};
            const cancel=()=>render(target);
            const update=value=>change(()=>model.set(id,col.ordinal,value),target);
            const commit=()=>update(field.value===(v??'').replace(/\r\n?/g,'\n') && v!=null?v:field.value);
            field.oninput=()=>{save.disabled=true;output.replaceChildren();};
            field.onkeydown=e=>{
              if(e.isComposing)return;
              if(e.key==='Enter' && (!multiline||e.ctrlKey||e.metaKey)){e.preventDefault();commit();}
              if(e.key==='Escape'){e.preventDefault();cancel();}
            };
            td.replaceChildren(field,button(msg('应用','Apply'),commit),button(msg('取消','Cancel'),cancel));
            if(!col.key)td.append(button('NULL',()=>update(null)));
            if(state==='INSERT'&&!col.key)td.append(button('DEFAULT',()=>update(undefined)));
            field.focus();field.select();
          };
          td.ondblclick=edit;
          td.onkeydown=e=>{if(e.key==='F2'){e.preventDefault();edit();}};
        }
        const tools=tr.insertCell();
        if(state)tools.append(element('span',state),button(msg('还原','Restore'),()=>change(()=>model.restore(id))));
      }
      if(existing)existing.replaceWith(body.rows[0]);
      else scroll.replaceChildren(table);
      if(restore)restore.focus();
      else if(focus?.ordinal!=null)filter.focus();
    }
    strip.append(filter,count,previous,position,next,add,paste,remove,undo,save,close);
    dialog.append(element('h2',title),element('p',submit?msg('每次最多变更 16 行。请核对 SQL 后再选择操作。','Change up to 16 rows. Review SQL before choosing an action.'):msg('双击或按 F2 修改。仅生成预览，不会写入数据库。','Double-click or press F2 to edit. Preview only. No database writes.')),strip,pastePanel,scroll,output);
    dialog.oncancel=e=>{e.preventDefault();leave();};
    const dispose=()=>dialog.close();
    signal.addEventListener('abort',dispose,{once:true});
    dialog.onclose=()=>{signal.removeEventListener('abort',dispose);dialog.remove();};
    document.body.append(dialog);
    render();show(dialog);
    if(initialAction==='INSERT')add.click();
    if(initialAction==='DELETE'){
      output.textContent=msg('勾选要删除的行，点击“删除选中行”，再保存并核对 SQL。',
        'Select rows, choose Delete selected, then save and review the SQL.');
      scroll.querySelector('tbody input[type=checkbox]')?.focus();
    }
    if(row!=null)scroll.querySelector('tbody').rows[row%pageSize]?.cells[column+1]?.ondblclick?.();
    return dialog;
  };
})();
