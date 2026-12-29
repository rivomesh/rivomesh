'use strict';
window.RivomeshDocumentView=({node,action,t,tree,filterTree,submit,readNative})=>{
  const directories=new WeakMap();
  function locate(resource){
    const parts=resource.split('/');
    if(parts.length!==2||!parts[0]||!/^([0-9a-f]{24}|0|-?[1-9][0-9]{0,9})$/.test(parts[1]))throw Error();
    return {operation:'document',collection:parts[0],id:parts[1]};
  }
  return {
    readAfterChange:locate,
    configureReplacement({panel,resource,original,replacement,field}){
      panel.className='panel search-change';
      panel.dataset.documentChange='';
      panel.querySelector('summary').textContent=t('docChange');
      panel.querySelector('p').textContent=t('docChangeGuide');
      resource.parentElement.querySelector('span').textContent=t('docResource');
      resource.placeholder='orders/123';
      const op=field('searchAction','select');
      for(const id of ['searchReplace','searchCreate','searchDelete']){
        const option=node('option',t(id));option.value=id;op.append(option);
      }
      resource.parentElement.before(op.parentElement);
      original.readOnly=true;
      const error=node('small','','error');
      let generation=0;
      const load=action(t('docLoadOriginal'),async()=>{
        reset();
        const ticket=generation;
        try{
          const query=locate(resource.value);
          if(op.value==='searchCreate'){
            const _id=query.id.length===24?{$oid:query.id}:{$numberInt:query.id};
            replacement.value=JSON.stringify({_id,version:{$numberLong:'1'}},null,2);
          }else{
            const result=await readNative(query);
            if(ticket!==generation||!panel.isConnected)return;
            if(result.truncated||result.truncatedCells?.length||result.redactedColumns?.length||result.rows.length!==1)throw Error();
            const raw=result.rows[0][0],doc=JSON.parse(raw,(_,value,context)=>{
              if(typeof value!=='number')return value;
              // Preserve numeric lexemes even when JS cannot represent them.
              if(!context?.source||!JSON.rawJSON)throw Error();
              return JSON.rawJSON(context.source);
            });
            if(typeof doc.version?.$numberLong!=='string'||!/^(-?\d+)$/.test(doc.version.$numberLong))throw Error();
            original.value=raw;
            if(op.value==='searchReplace'){
              doc.version.$numberLong=String(BigInt(doc.version.$numberLong)+1n);
              replacement.value=JSON.stringify(doc,null,2);
            }
          }
        }catch{if(ticket===generation)error.textContent=t('docChangeInvalid');}
      });
      resource.parentElement.after(load,error);
      function reset(){
        generation++;
        original.value=replacement.value=error.textContent='';
        original.dispatchEvent(new Event('input',{bubbles:true}));
        original.parentElement.hidden=op.value==='searchCreate';
        replacement.parentElement.hidden=op.value==='searchDelete';
        load.textContent=t(op.value==='searchCreate'?'docTemplate':'docLoadOriginal');
      }
      op.onchange=reset;
      resource.addEventListener('input',reset);
      reset();
      return {failure:'docChangeInvalid',validate(){
        locate(resource.value);
        if(op.value!=='searchCreate'&&!original.value)throw Error();
        if(op.value!=='searchDelete'&&!replacement.value.trim())throw Error();
      }};
    },
    title:'docCollections',hint:'docFilter',help:'docHelp',example:'{"operation":"collections"}',
    normalize:text=>text,
    browse(parent,surfaces=[]){
      const root=node('div'),list=node('div');
      const run=request=>{if(root.isConnected)submit(JSON.stringify(request));};
      root.append(action(t('docLoad'),()=>run({operation:'collections'})),list);
      parent.replaceChildren(root);
      function field(parent,key){
        const label=node('label',t(key)),input=node('input');
        input.maxLength=512;
        label.append(input);
        parent.append(label);
        return input;
      }
      function collection(name){
        const item=node('details');
        item.dataset.sqlName=name;
        item.dataset.sqlItem=name;
        item.append(node('summary',name));
        item.ontoggle=()=>{
          if(!item.open||item.childElementCount>1)return;
          const column=field(item,'docColumn'),type=node('select');
          type.setAttribute('aria-label',t('docType'));
          for(const kind of ['string','integer','true','false','null']){
            const option=node('option',t('doc_'+kind));
            option.value=kind;
            type.append(option);
          }
          item.append(type);
          const value=field(item,'docEquals'),projection=field(item,'docProjection');
          type.onchange=()=>{value.disabled=!['string','integer'].includes(type.value);};
          const feedback=node('p','','error');
          feedback.setAttribute('role','alert');
          const query=(operation,group)=>{
            feedback.textContent='';
            const request={operation,collection:name};
            const key=column.value.trim();
            if(!key && (value.value||type.value!=='string') || key && !/^[A-Za-z_][A-Za-z0-9_.]{0,127}$/.test(key)){
              feedback.textContent=t('docInvalidField');return;
            }
            if(key){
              let scalar=value.value;
              if(type.value==='integer'){
                if(!/^-?(0|[1-9]\d{0,18})$/.test(scalar)||!Number.isSafeInteger(Number(scalar))){
                  feedback.textContent=t('docInvalidNumber');return;
                }
                scalar=Number(scalar);
              }else if(type.value!=='string')scalar=JSON.parse(type.value);
              request.equals={[key]:scalar};
            }
            const valid=field=>/^[A-Za-z_][A-Za-z0-9_]{0,127}$/.test(field);
            if(operation==='find'){
              request.canonical=true;
              if(projection.value.trim()){
                const fields=projection.value.split(',').map(f=>f.trim());
                if(fields.length>64||new Set(fields).size!==fields.length||!fields.every(valid)){
                  feedback.textContent=t('docInvalidField');return;
                }
                request.projection=fields;
              }
            }else{
              if(!valid(group)){feedback.textContent=t('docInvalidField');return;}
              request.field=group;
            }
            run(request);
          };
          item.append(action(t('docFind'),()=>query('find')));
          if(surfaces.includes('DOCUMENT_INDEXES_V1'))
            item.append(action(t('docIndexes'),()=>run({operation:'indexes',collection:name})));
          if(surfaces.includes('DOCUMENT_GROUPS_V1')){
            const group=field(item,'docGroupField');
            item.append(action(t('docGroup'),()=>query('groupSample',group.value.trim())));
          }
          item.append(feedback);
        };
        return item;
      }
      directories.set(root,result=>{
        const names=result.rows.map(row=>row[0]).filter(name=>typeof name==='string'&&name.length<=512);
        list.replaceChildren(...names.map(collection));
        if(!names.length)list.append(node('p',t('docEmpty'),'subtle'));
        if(result.truncated)list.append(node('p',t('sqlTruncated'),'subtle'));
        filterTree();
      });
    },
    result(text,result){
      let query;
      try{query=JSON.parse(text);}catch{return;}
      if(query?.operation==='collections'&&Array.isArray(result?.rows))
        directories.get(tree.firstElementChild)?.(result);
    }
  };
};
