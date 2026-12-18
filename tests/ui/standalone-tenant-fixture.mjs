// Migrate a disposable standalone controller via the public offline tools.
// Only the working copy receives candidate files. The backup is never started.
import assert from 'node:assert/strict';
import {spawn,spawnSync} from 'node:child_process';
import {once} from 'node:events';
import {randomUUID} from 'node:crypto';
import {copyFileSync,cpSync,mkdirSync,readFileSync,writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {waitFor} from './chromium.mjs';

export async function standaloneFixture(root,jar,port,run){
 const url='http://127.0.0.1:'+port,token=randomUUID();
 const config=join(root,'standalone.json'),original=join(root,'original'),backup=join(root,'backup');
 const candidate=join(root,'candidate'),rollback=join(root,'rollback');
 const controller=dir=>join(dir,'controller.json');
 mkdirSync(join(original,'managed-files'),{recursive:true,mode:0o700});
 mkdirSync(join(original,'connections'),{recursive:true,mode:0o700});
 let child;
 async function start(dataDirectory){
  writeFileSync(config,JSON.stringify({bind:'127.0.0.1',port,authToken:token,dataDirectory,
    tasksDirectory:join(root,'standalone-tasks'),sessions:{publicOrigin:url,secureCookie:false,
      allowInsecureHttp:true}}),{mode:0o600});
  child=spawn('java',['-Xmx196m','-XX:ActiveProcessorCount=2','-jar',jar,'serve',config],{stdio:'ignore'});
  await waitFor(async()=>child.exitCode!==null||(await fetch(url+'/readyz')).ok,'standalone startup',30);
  assert.equal(child.exitCode,null,'standalone exited');
 }
 async function close(){
  if(!child||child.exitCode!==null||child.signalCode!==null)return;
  const exit=once(child,'exit');
  const timeout=setTimeout(()=>child.kill('SIGKILL'),15000);
  try{
   child.kill('SIGTERM');
   const [code,signal]=await exit;
   assert(code===0||code===143||signal==='SIGTERM','standalone did not stop cleanly');
  }finally{clearTimeout(timeout);}
 }
 const admin={Authorization:'Bearer '+token};
 async function accounts(){
  const response=await fetch(url+'/api/accounts',{headers:admin});
  assert.equal(response.status,200);
  return response.json();
 }
 function stage(tool,source,...args){
  const dest=join(root,tool);
  const result=spawnSync('java',['-cp',jar,'io.github.rivomesh.platform.'+tool,source,dest,...args],
    {encoding:'utf8',timeout:30000});
  assert.equal(result.status,0,tool+' '+(result.stderr.match(/TENANT_[A-Z_]+/)?.[0]||'failed'));
  if(result.stdout.trim()==='TENANT_ROLES_CURRENT')return;
  assert(readFileSync(controller(source)).equals(readFileSync(join(dest,'controller.original'))));
  copyFileSync(join(dest,'controller.candidate'),controller(candidate));
 }
 try{
  await start(original);
  const activation=await fetch(url+'/api/accounts/activate',{method:'POST',
   headers:{...admin,'Content-Type':'application/json','X-Request-ID':randomUUID()},
   body:JSON.stringify({expectedRevision:(await accounts()).revision})});
  assert.equal(activation.status,200);
  const prior=await accounts();
  await close();
  cpSync(original,backup,{recursive:true});
  cpSync(backup,candidate,{recursive:true});
  stage('TenantMigration',backup,'legacy-admin','TOKEN');
  await start(candidate);
  await accounts();
  await close();
  stage('TenantRoleMigration',candidate);
  await start(candidate);
  assert.equal((await accounts()).formatVersion,3);
  await run(url,admin);
  await close();
  assert(readFileSync(controller(backup)).equals(readFileSync(controller(original))));
  cpSync(backup,rollback,{recursive:true});
  await start(rollback);
  const restored=await accounts();
  for(const key of ['revision','version','formatVersion','users','tenants','roles'])
   assert(JSON.stringify(restored[key])===JSON.stringify(prior[key]),'rollback mismatch '+key);
  console.log('PASS standalone offline migration and cold rollback');
 }finally{await close();}
}
