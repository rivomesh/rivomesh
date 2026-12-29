import assert from 'node:assert/strict';
import {mkdtemp,readFile,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {launchChrome} from './chromium.mjs';

const profile=await mkdtemp(join(tmpdir(),'workspace-key-value-'));
let browser;
try {
  browser=await launchChrome(process.argv[2],profile);
  await browser.evaluate(await readFile(new URL('../../runtime/src/main/resources/console/workspace-key-value.js',import.meta.url),'utf8'));
  const report=await browser.evaluate(`(async()=>{
    const tree=document.createElement('div'),calls=[];
    document.body.append(tree);
    function node(tag,text,style){
      const el=document.createElement(tag);
      el.textContent=text??'';
      el.className=style??'';
      return el;
    }
    function action(label,callback){
      const button=node('button',label);
      button.onclick=callback;
      return button;
    }
    const key='test:<script>:two words', inspector=node('div');
    document.body.append(inspector);
    const view=window.RivomeshKeyValueView({node,tree,action,t:k=>k,filterTree(){},
      mountInspector(panel){inspector.append(panel);return ()=>{};},
      valueEditor:()=>null,canManageKeys:()=>false,grid:()=>node('table'),
      async readNative(q){
        calls.push(q);
        if(q.operation==='databases')return {rows:[['0','standalone','0','1','0','0']]};
        if(q.operation==='scan')return {rows:[['0',key]]};
        if(q.operation==='type')return {rows:[[key,'hash','-1','12']]};
        return {columns:['cursor','field','value'],rows:[[q.cursor==='0'?'0:32':'0','field','value']]};
      }});
    const settle=()=>new Promise(resolve=>setTimeout(resolve,0));
    for(const operation of ['hscan','sscan']){
      const command=JSON.parse(view.normalize(operation+' items 0'));
      if(command.operation!==operation||command.key!=='items'||command.cursor!=='0')throw Error('scan shortcut');
    }
    for(const [text,operation,fields] of [['hmget key','hscan'],['HGET key field','hmget',['field']],['HMGET key a b','hmget',['a','b']]]){
      const cmd=JSON.parse(view.normalize(text));
      if(cmd.key!=='key'||cmd.operation!==operation||JSON.stringify(cmd.fields)!==JSON.stringify(fields))throw Error('Hash shortcut');
    }
    view.browse(tree);
    await settle();
    tree.querySelector('[type=checkbox]').click();
    const item=tree.querySelector('[data-sql-item]');
    item.click();await settle();
    const next=()=>[...inspector.querySelectorAll('button')].find(b=>b.textContent==='kvNext');
    next().click();await settle();
    if(next())throw Error('stale page');
    const injected=!!tree.querySelector('script')||!!inspector.querySelector('script');
    tree.replaceChildren();item.click();await settle();
    return {calls,injected};
  })()`);
  const key='test:<script>:two words';
  assert.deepEqual(report,{calls:[{operation:'databases'},{operation:'scan',cursor:'0',pattern:'*'},
    {operation:'type',key},{operation:'hscan',key,cursor:'0'},
    {operation:'type',key},{operation:'hscan',key,cursor:'0:32'}],injected:false});
  console.log('Key browser interaction passed',browser.version);
} finally {
  await browser?.closeGracefully();
  await rm(profile,{recursive:true,force:true});
}
