import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {spawnSync} from 'node:child_process';

export async function resourceChecks(scoped,spec){
 const manager=await scoped('manager'),reader=await scoped('customreader');
 const expect=(response,status,label)=>{
  assert.equal(response.status,status,label+' '+response.data.code);
  return response.data;
 };
 const pin=async()=>expect(await manager('connections'),200,'connections').connections.find(c=>c.id==='rotate_test').revision;
 const prior=await pin();
 assert(prior);
 const rotate='connections/rotate_test/credentials';
 const change={expectedRevision:prior,credential:randomUUID()};
 assert([403,404].includes((await reader(rotate,'PUT',change)).status));
 expect(await manager(rotate,'PUT',change),200,'rotate');
 assert.notEqual(await pin(),prior);
 const cert=spawnSync('openssl',['req','-x509','-newkey','rsa:2048','-nodes','-days','1','-subj','/CN=parity','-keyout','/dev/null']);
 assert.equal(cert.status,0);
 const file={kind:'CA',name:'parity.pem',base64:cert.stdout.toString('base64')};
 const uploader=await scoped('uploader');
 const saved=expect(await uploader('managed-files','POST',file),201,'upload');
 const version='managed-files/'+saved.id+'/versions/1';
 const download=await scoped('downloader');
 assert.equal(expect(await download(version),200,'download').base64,file.base64);
 const consumer=await scoped('consumer');
 expect(await consumer('managed-files'),200,'file use list');
 for(const api of [consumer,uploader,reader])assert([403,404].includes((await api(version)).status));
 const {config}=expect(await manager('tasks/'+spec.id+'/configuration/connections'),200,'export references');
 expect(await manager('connections','POST',{id:'trusted',name:'trusted',product:'POSTGRESQL',
  endpoint:'jdbc:postgresql://127.0.0.1:1/sample?sslmode=verify-full&sslrootcert=rivomesh://files/'+saved.id+'@1',
  roles:{SINK:{businessSchema:'public'}},username:'fixture',credential:randomUUID()}),201,'file binding');
 const trusted=expect(await manager('connections'),200,'read trusted').connections.find(row=>row.id==='trusted');
 config.connectionBindings.targets['target-1']={id:trusted.id,revision:trusted.revision,role:'SINK'};
 config.source.serverId+=1;
 const yaml=JSON.stringify({...config,pipelineId:'imported_sync'});
 const preview='tasks/import/preview';
 assert([403,404].includes((await reader(preview,'POST',{yaml})).status));
 assert.equal(expect(await manager(preview,'POST',{yaml}),200,'preview YAML').taskId,'imported_sync');
 expect(await manager('tasks','POST',{yaml}),201,'import YAML');
 expect(await manager('tasks/imported_sync'),200,'import detail');
 const auditor=await scoped('auditor');
 const recent=expect(await auditor('audit?type=OPERATION&order=desc&limit=100'),200,'audit').events;
 const action=recent.find(e=>/CONNECTION|TASK/.test(e.action))?.action;
 assert(action,'missing task or connection event '+[...new Set(recent.map(e=>e.action))]);
 const filter='?type=OPERATION&action='+encodeURIComponent(action)+'&order=desc&limit=10';
 const events=expect(await auditor('audit'+filter),200,'filter').events;
 assert(events.length&&events.every(e=>e.action===action),'filtered events');
 const exported=expect(await auditor('audit/export'+filter),200,'export').events;
 assert.deepEqual(exported.map(e=>e.id),events.map(e=>e.id));
 assert(!JSON.stringify(exported).includes(change.credential));
 assert([403,404].includes((await reader('audit/export'+filter)).status));
 console.log('PASS credential rotation, file roles, task preview/import and filtered audit export');
}
