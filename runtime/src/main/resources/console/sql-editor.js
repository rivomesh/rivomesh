(() => {
  'use strict';

  const keywords = new Set(('SELECT FROM WHERE JOIN ON GROUP BY ORDER LIMIT UPDATE INSERT INTO DELETE VALUES WITH '
    + 'HAVING DISTINCT NULL EXPLAIN AS AND OR NOT IS IN EXISTS BETWEEN LIKE ASC DESC OFFSET FETCH USING SET RETURNING '
    + 'LEFT RIGHT FULL INNER OUTER CROSS UNION ALL INTERSECT EXCEPT CASE WHEN THEN ELSE END CREATE ALTER DROP TABLE '
    + 'BEGIN DECLARE EXEC EXECUTE TOP').split(' '));
  const clauses = new Set('FROM WHERE HAVING LIMIT OFFSET FETCH JOIN UNION INTERSECT EXCEPT VALUES SET RETURNING LEFT RIGHT FULL INNER CROSS'.split(' '));
  const joinParts = new Set('LEFT RIGHT FULL INNER CROSS OUTER NATURAL'.split(' '));
  const pair = {'[':']','{':'}','(':')','<':'>'};
  const identifierTail = /[\p{L}\p{N}_$]*$/u;
  const identifierHead = /^[\p{L}\p{N}_$]*/u;
  const newLine = /[\r\n]/;

  function directive(value, dialect) {
    if (/^go(?:[ \t]+\d+|[ \t]*;)?(?:[ \t]*--.*)?$/i.test(value)) {
      return dialect==='SQL_SERVER' && /^go(?:[ \t]*--.*)?$/i.test(value) ? 'batch'
        : dialect==='SQL_SERVER' || !dialect ? 'unsupported' : null;
    }
    if (value==='/' || /^delimiter(?:[ \t]|$)/i.test(value) || /^:[a-z]+(?:[ \t]|$)/i.test(value))
      return 'unsupported';
    return null;
  }

  function scan(script, options, ordinaryEscapes = false) {
    const {dialect, backticks} = options;
    const mysql = dialect==='MYSQL', postgres = dialect==='POSTGRESQL', oracle = dialect==='ORACLE';
    const nested = !mysql && !oracle;
    const basic = /\s+|[\p{L}_][\p{L}\p{N}_$]*|\d+(?:\.\d+)?|[\s\S]/uy;
    const dollar = /\$(?:[\p{L}_][\p{L}\p{N}_]*)?\$/uy;
    const lineBreak = /[\r\n]/g;
    const tokens = [];
    let offset = 0, complete = true;
    let lineStart = 0, lineEnd = 0;
    while (offset < script.length) {
      while (lineEnd <= offset) {
        lineStart = lineEnd;
        lineBreak.lastIndex = lineEnd;
        const nextLine = lineBreak.exec(script);
        lineEnd = nextLine ? nextLine.index+1 : script.length;
      }
      const start = offset, ch = script[offset], next = script[offset+1];
      let kind = 'text';
      const command = /[a-z/:]/i.test(ch) && /^[ \t]*$/.test(script.slice(lineStart,offset))
        ? directive(script.slice(offset,lineEnd).trimEnd(),dialect) : null;
      dollar.lastIndex = offset;
      const tag = (postgres||!dialect) && ch==='$' ? dollar.exec(script)?.[0] : null;
      const opening = oracle ? /^n?q'(\S)/i.exec(script.slice(offset,offset+5)) : null;
      const escapePrefix = (postgres||!dialect) && /[eE]/.test(ch) && next==="'";
      const unicodePrefix = postgres && /[uU]/.test(ch) && next==='&' && /['"]/.test(script[offset+2]||'');
      const dashComment = ch==='-' && next==='-' && (!mysql || /[\x00-\x20\x7f]/.test(script[offset+2]||''));
      if (command) {
        kind = command;
        offset = lineEnd;
      } else if (dashComment || mysql && ch==='#') {
        kind = 'comment';
        offset = lineEnd;
      } else if (ch==='/' && next==='*') {
        kind = 'comment';
        let depth = 1;
        offset += 2;
        while (depth && offset < script.length) {
          if (nested && script.startsWith('/*',offset)) { depth++; offset+=2; }
          else if (script.startsWith('*/',offset)) { depth--; offset+=2; }
          else offset++;
        }
        complete = depth===0;
      } else if (tag || opening) {
        kind = 'literal';
        const delimiter = tag || (pair[opening[1]]||opening[1])+"'";
        const end = script.indexOf(delimiter,offset+(tag?.length||opening[0].length));
        complete = end>=0;
        offset = complete ? end+delimiter.length : script.length;
      } else if (ch==="'" || ch==='"' || (mysql||backticks) && ch==='`'
          || (dialect==='SQL_SERVER'||options.identifierQuote==='[') && ch==='[' || escapePrefix || unicodePrefix) {
        const quote = unicodePrefix ? script[offset+2] : escapePrefix ? next : ch;
        const delimiter = quote==='[' ? ']' : quote;
        kind = quote==="'" || mysql && quote==='"' ? 'literal' : 'identifier';
        const escaped = escapePrefix || !unicodePrefix && ordinaryEscapes && kind==='literal';
        offset += unicodePrefix ? 3 : escapePrefix ? 2 : 1;
        complete = false;
        while (offset < script.length) {
          if (escaped && script[offset]==='\\') {
            offset = Math.min(offset+2,script.length);
          } else if (script[offset]!==delimiter) offset++;
          else if (script[offset+1]===delimiter) offset+=2;
          else { offset++; complete=true; break; }
        }
      } else {
        basic.lastIndex = offset;
        const value = basic.exec(script)[0];
        offset = basic.lastIndex;
        if (/^\s/.test(value)) kind = 'space';
        else if (keywords.has(value.toUpperCase())) kind = 'keyword';
        else if (/^\d/.test(value)) kind = 'literal';
      }
      tokens.push({value:script.slice(start,offset),start,end:offset,kind});
    }
    return {tokens,complete};
  }

  function lex(script, options) {
    const defaultEscapes = options.dialect==='MYSQL';
    const result = scan(script,options,defaultEscapes);
    // SQL mode can vary by connection. Only use boundaries shared by both modes.
    if (script.includes('\\') && ['POSTGRESQL','MYSQL',undefined].includes(options.dialect)) {
      const other = scan(script,options,!defaultEscapes);
      result.ambiguous = result.complete!==other.complete || result.tokens.length!==other.tokens.length
        || result.tokens.some((token,index)=>token.end!==other.tokens[index].end||token.kind!==other.tokens[index].kind);
    }
    return result;
  }

  function compound(tokens,dialect) {
    if (dialect==='SQL_SERVER') return false;
    const words = tokens.filter(token=>token.kind==='keyword'||token.kind==='text');
    return words.some((token,index)=>{
      const word=token.value.toUpperCase();
      if (dialect==='POSTGRESQL')
        return word==='BEGIN' && words[index+1]?.value.toUpperCase()==='ATOMIC';
      return word==='BEGIN' || word==='DECLARE';
    });
  }

  function currentStatement(script, position, options) {
    const {tokens,complete,ambiguous}=lex(script,options);
    if (!complete || ambiguous || tokens.some(token=>token.kind==='unsupported') || compound(tokens,options.dialect))
      return '';
    const batch=options.dialect==='SQL_SERVER';
    let start=0;
    for (const token of tokens) {
      if (batch ? token.kind!=='batch' : token.kind!=='text'||token.value!==';') continue;
      if (token.start>=position) return script.slice(start,token.start).trim();
      start=token.end;
    }
    return script.slice(start).trim();
  }

  function formattedTokens(script,options) {
    const {tokens,complete,ambiguous}=lex(script,options);
    if (!complete||ambiguous||compound(tokens,options.dialect)||tokens.some(token=>token.kind==='unsupported')) return null;
    let depth=0,previous='';
    for (let i=0;i<tokens.length;i++) {
      const token=tokens[i],word=token.value.toUpperCase();
      if (token.kind==='space'||token.kind==='comment') continue;
      if (token.kind==='batch') { depth=0;previous='';continue; }
      if (word==='(') depth++;
      else if (word===')') depth=Math.max(0,depth-1);
      else if (depth===0&&token.kind==='keyword'&&tokens[i-1]?.kind==='space') {
        const by=(word==='GROUP'||word==='ORDER')&&tokens[i+2]?.value.toUpperCase()==='BY';
        const continuedJoin=joinParts.has(previous)&&(word==='JOIN'||word==='OUTER');
        if ((clauses.has(word)||by)&&!continuedJoin&&!newLine.test(tokens[i-1].value))
          tokens[i-1].value='\n';
      }
      previous=word;
    }
    return tokens;
  }

  function format(script,options) {
    return formattedTokens(script,options)?.map(token=>token.value).join('')??null;
  }

  function formattedOffset(tokens,position) {
    let offset=0;
    for(const token of tokens) {
      if(position<=token.end) return offset+Math.min(position-token.start,token.value.length);
      offset+=token.value.length;
    }
    return offset;
  }

  function formatInput(input,options) {
    const source=input.value;
    const tokens=formattedTokens(source,options);
    if(!tokens) return false;
    const formatted=tokens.map(token=>token.value).join('');
    if(formatted===source) return true;
    const start=formattedOffset(tokens,input.selectionStart);
    const end=formattedOffset(tokens,input.selectionEnd);
    const direction=input.selectionDirection;
    input.setRangeText(formatted,0,source.length,'start');
    input.setSelectionRange(start,end,direction);
    return true;
  }

  // Use only names written in this statement. Never fetch a physical table for a CTE.
  function projectedNames(body,name) {
    if (body[0]?.value.toUpperCase()!=='SELECT') return [];
    const names=[];
    let depth=0, begin=1;
    for (let i=1;i<=body.length;i++) {
      const value=body[i]?.value.toUpperCase();
      if (value==='(') depth++;
      if (value===')') depth--;
      if (depth || (value!==',' && value!=='FROM' && i<body.length)) continue;
      const field=body.slice(begin,i);
      const last=name(field.at(-1));
      if (last && (field.length===1 || field.at(-2)?.value.toUpperCase()==='AS'
          || (field.length===3 && name(field[0]) && field[1].value==='.'))) names.push(field.at(-1));
      begin=i+1;
      if (value==='FROM') break;
    }
    return names;
  }

  function cteSources(parts,name) {
    const sources=new Map();
    if (parts[0]?.value.toUpperCase()!=='WITH') return sources;
    let i=1;
    const group=()=>{
      if (parts[i++]?.value!=='(') return null;
      const begin=i;
      let depth=1;
      while (i<parts.length) {
        const value=parts[i++].value;
        if (value==='(') depth++;
        if (value===')' && --depth===0) return parts.slice(begin,i-1);
      }
      return null;
    };
    do {
      const key=name(parts[i++])?.toLowerCase();
      if (!key || sources.has(key)) return null;
      const explicit=parts[i]?.value==='(' ? group() : null;
      if (parts[i++]?.value.toUpperCase()!=='AS') return null;
      const body=group();
      if (!body) return null;
      if (explicit && (!(explicit.length%2) || explicit.some((t,n)=>n%2?t.value!==',':!name(t)))) return null;
      const fields=explicit ? explicit.filter((_,n)=>n%2===0) : projectedNames(body,name);
      sources.set(key,fields.map(token=>({label:name(token),value:token.value,identifier:true})));
      if (parts[i]?.value!==',') break;
      i++;
    } while (i<parts.length);
    parts.splice(0,i);
    return sources;
  }

  // Resolve only flat outer SELECT sources. Never use editor hints to authorize SQL.
  function completionSource(script, start, options) {
    const {tokens,ambiguous}=lex(script,options);
    if (ambiguous) return null;
    const parts=[];
    for (const token of tokens) {
      if (token.value===';' || token.kind==='batch') {
        if (token.start>=start) break;
        parts.length=0;
      } else if (!['comment','space'].includes(token.kind)) parts.push(token);
    }
    const name=t=>t?.kind==='identifier' ? t.value.slice(1,-1).replaceAll(t.value.at(-1).repeat(2),t.value.at(-1))
      : t?.kind==='text' && /^[\p{L}_][\p{L}\p{N}_$]*$/u.test(t.value) ? t.value : null;
    const local=cteSources(parts,name);
    if (!local) return null;
    const dot=parts.findIndex(t=>t.value==='.' && t.end===start);
    const qualifier=name(parts[dot-1]);
    if (!qualifier || parts[0]?.value.toUpperCase()!=='SELECT'
        || parts.slice(1).some(t=>t.value.toUpperCase()==='SELECT'||t.kind==='unsupported')) return null;
    const matches=[];
    for(let i=1;i<parts.length;i++){
      if(!['FROM','JOIN'].includes(parts[i].value.toUpperCase())) continue;
      let schema=null,table=name(parts[++i]);
      if(parts[i+1]?.value==='.') {schema=table;i+=2;table=name(parts[i]);}
      if(!table||['.','('].includes(parts[i+1]?.value)) return null;
      if(parts[i+1]?.value.toUpperCase()==='AS') i++;
      const alias=name(parts[i+1])??table;
      if(alias.toLowerCase()===qualifier.toLowerCase()) matches.push({schema,table});
    }
    if (matches.length!==1) return null;
    const source=matches[0];
    const fields=!source.schema && local.get(source.table.toLowerCase());
    return fields ? {localColumns:fields} : source;
  }

  function completionRange(script, position, options) {
    const {tokens,complete,ambiguous}=lex(script,options);
    if (ambiguous) return null;
    const token=tokens.find(part=>part.start<position&&part.end>=position
        && ['comment','literal','identifier','batch','unsupported'].includes(part.kind));
    if (token?.kind==='identifier' && token.value[0]===options.identifierQuote) {
      const closed=complete||token.end<script.length;
      if (closed ? position===token.end : position!==token.end) return null;
      const quote=pair[token.value[0]]||token.value[0];
      const prefix=script.slice(token.start+1,position).replaceAll(quote+quote,quote);
      return {prefix,start:token.start,end:token.end,identifierOnly:true};
    }
    if (token && !(token.kind==='comment' && token.end===position && newLine.test(token.value.at(-1)))) return null;
    const prefix=identifierTail.exec(script.slice(0,position))[0];
    const suffix=identifierHead.exec(script.slice(position))[0];
    return {prefix,start:position-prefix.length,end:position+suffix.length};
  }

  function hasClientCommands(script,options) {
    const {tokens}=lex(script,options);
    return tokens.some(token=>token.kind==='batch'||token.kind==='unsupported');
  }

  function caretBounds(input,position,editor) {
    // Mirror the textarea's text layout, including wrapped lines and tab stops.
    const mirror=document.createElement('div');
    mirror.className='sql-caret-mirror';
    mirror.setAttribute('aria-hidden','true');
    const style=getComputedStyle(input);
    for (const property of ['font','line-height','letter-spacing','word-spacing','text-align','text-indent',
        'text-transform','direction','tab-size','white-space','overflow-wrap','word-break','padding']) {
      mirror.style.setProperty(property,style.getPropertyValue(property));
    }
    mirror.style.width=input.clientWidth+'px';
    // The extra character gives a trailing newline a measurable line box.
    const value=document.createTextNode(input.value+'\u200b');
    mirror.append(value);
    input.parentElement.append(mirror);
    const range=document.createRange();
    range.setStart(value,position);
    range.collapse(true);
    const caret=range.getBoundingClientRect();
    const origin=mirror.getBoundingClientRect();
    mirror.remove();
    const left=editor.left+input.clientLeft+caret.left-origin.left-input.scrollLeft;
    const top=editor.top+input.clientTop+caret.top-origin.top-input.scrollTop;
    return {left,top,bottom:top+caret.height};
  }

  function attachCompletion(input,list,{enabled,options,choices,rangeFor=completionRange}) {
    let pending=null, selected=-1, composing=false, observers;
    const popover=typeof list.showPopover==='function';
    if (popover) list.setAttribute('popover','manual');
    input.setAttribute('aria-autocomplete','list');
    input.setAttribute('aria-controls',list.id);

    let generation=0;
    function hide() {
      generation++;
      observers?.abort();
      if (popover && list.matches(':popover-open')) list.hidePopover();
      list.hidden=true;
      list.replaceChildren();
      input.removeAttribute('aria-activedescendant');
      selected=-1;
      pending=null;
    }

    function placeMenu() {
      const editor=input.getBoundingClientRect();
      if (!editor.width) return;
      const caret=caretBounds(input,pending.position,editor);
      const viewport=window.visualViewport;
      const left=viewport?.offsetLeft??0, top=viewport?.offsetTop??0;
      const width=viewport?.width??document.documentElement.clientWidth;
      const height=viewport?.height??document.documentElement.clientHeight;
      const gap=6;
      const anchorVisible=caret.bottom>Math.max(editor.top,top) && caret.top<Math.min(editor.bottom,top+height)
        && caret.left>=Math.max(editor.left,left) && caret.left<=Math.min(editor.right,left+width);
      list.style.visibility=anchorVisible?'':'hidden';
      if (!anchorVisible) return;

      list.style.setProperty('--sql-suggestion-width',Math.max(0,width-2*gap)+'px');
      list.style.removeProperty('--sql-suggestion-space');
      const menu=list.getBoundingClientRect();
      const below=top+height-caret.bottom-2*gap, above=caret.top-top-2*gap;
      const placeAbove=below<menu.height && above>below;
      list.style.setProperty('--sql-suggestion-space',Math.max(0,placeAbove?above:below)+'px');
      const x=Math.max(left+gap,Math.min(caret.left,left+width-menu.width-gap));
      const y=placeAbove?caret.top-list.offsetHeight-gap:caret.bottom+gap;
      const origin=popover?{left:0,top:0}:list.offsetParent.getBoundingClientRect();
      list.style.left=x-origin.left+'px';
      list.style.top=y-origin.top+'px';
    }

    function choose(index) {
      if (!pending || !enabled() || input.value!==pending.script || input.selectionStart!==pending.position
          || input.selectionStart!==input.selectionEnd) { hide(); return; }
      const choice=pending.items[index];
      input.setRangeText(choice.value,pending.start,pending.end,'end');
      hide();
      input.dispatchEvent(new Event('input',{bubbles:true}));
      hide();
    }

    async function update(explicit=false) {
      hide();
      if (!enabled() || composing || input.selectionStart!==input.selectionEnd) return;
      const script=input.value, position=input.selectionStart;
      const range=rangeFor(script,position,options());
      if (!range || !explicit && !range.prefix && !range.identifierOnly && script[range.start-1]!=='.') return;
      const prefix=range.prefix.toLowerCase();
      const ticket=generation;
      let candidates=choices(range,script);
      if (candidates?.then) {
        try { candidates=await candidates; } catch { return; }
        if (ticket!==generation || !enabled() || input.value!==script || input.selectionStart!==position
            || input.selectionEnd!==position) return;
      }
      const matches=candidates.filter(choice=>(!range.identifierOnly||choice.identifier)
        && choice.label.toLowerCase().startsWith(prefix));
      const items=[...new Map(matches.map(choice=>[choice.value,choice])).values()].slice(0,10);
      if (!items.length) return;
      pending={...range,script,position,items};
      list.replaceChildren(...items.map((choice,index)=>{
        const option=document.createElement('li');
        option.textContent=choice.label;
        option.id=list.id+'-option-'+index;
        option.setAttribute('role','option');
        option.setAttribute('aria-selected','false');
        option.onmousedown=event=>event.preventDefault();
        option.onclick=()=>choose(index);
        return option;
      }));
      list.hidden=false;
      if (popover) list.showPopover();
      placeMenu();
      observers=new AbortController();
      const signal=observers.signal;
      const reposition=event=>{if (event.target!==list) placeMenu();};
      window.addEventListener('scroll',reposition,{capture:true,signal});
      window.addEventListener('resize',placeMenu,{signal});
      window.visualViewport?.addEventListener('resize',placeMenu,{signal});
      window.visualViewport?.addEventListener('scroll',placeMenu,{signal});
    }

    input.addEventListener('input',event=>event.isComposing ? hide() : update());
    input.addEventListener('compositionstart',()=>{composing=true;hide();});
    input.addEventListener('compositionend',()=>{composing=false;update();});
    input.addEventListener('blur',hide);
    input.addEventListener('pointerdown',hide);
    input.addEventListener('keydown',event=>{
      if (event.defaultPrevented || event.isComposing || composing) return;
      if (event.code==='Space'&&(event.ctrlKey||event.metaKey)&&enabled()) {
        event.preventDefault();update(true);return;
      }
      if (!pending) return;
      if (event.key==='Escape') { event.preventDefault();event.stopPropagation();hide();return; }
      if (event.ctrlKey||event.metaKey||event.altKey||list.style.visibility==='hidden') return;
      if (event.key==='ArrowDown'||event.key==='ArrowUp') {
        event.preventDefault();
        const step=event.key==='ArrowDown'?1:-1, size=list.children.length;
        if (selected>=0) list.children[selected].setAttribute('aria-selected','false');
        selected=selected<0&&step<0?size-1:(selected+step+size)%size;
        const current=list.children[selected];
        current.setAttribute('aria-selected','true');
        input.setAttribute('aria-activedescendant',current.id);
        const option=current.getBoundingClientRect(), menu=list.getBoundingClientRect();
        if (option.top<menu.top) list.scrollTop+=option.top-menu.top;
        else if (option.bottom>menu.bottom) list.scrollTop+=option.bottom-menu.bottom;
      } else if (event.key==='Tab'&&!event.shiftKey || event.key==='Enter'&&selected>=0) {
        event.preventDefault();choose(Math.max(0,selected));
      } else if (['Tab','Enter','ArrowLeft','ArrowRight','Home','End','PageUp','PageDown'].includes(event.key)) hide();
    });
    return {hide};
  }

  window.RivomeshSqlEditor = {lex,currentStatement,format,formatInput,completionRange,completionSource,hasClientCommands,attachCompletion};
})();
