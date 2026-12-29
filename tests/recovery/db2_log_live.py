"""Disposable DB2INST1.EVENTS fixture and trusted local db2reader launcher only."""
import argparse
import getpass
import hashlib
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from release import T, sha
from sink_live import instance, docker
from task_live import wait, worker

CHECKS = ['PASS live insert and rollback', 'PASS offline update delete after reopen',
          'PASS source identity and missing log rejection',
          'PASS Db2 SDK live task, committed insert and rollback',
          'PASS Db2 LOCAL restart, offline update delete and Redis Streams readback']
SCOPE = 'Db2 LUW dedicated single table, db2ReadLog launcher to Redis 7.4.2, LOCAL journal'


def run(jar, port, launcher, password, output):
    digest = sha(jar)
    url = f'jdbc:db2://127.0.0.1:{port}/FIXTURE'
    scope = ['lab',url,'db2inst1','FIXTURE','DB2INST1','EVENTS']
    key = hashlib.sha256(json.dumps(scope,separators=(',',':')).encode()).hexdigest()
    env = os.environ | dict(OUTBOX_PASSWORD=password)
    env.pop('RIVOMESH_DB2_SDK_SOCKET',None)
    if any(ch.isspace() for ch in str(launcher)) or not os.access(launcher, os.X_OK):
        raise ValueError('expected executable fixture launcher with no whitespace')
    with TemporaryDirectory() as temp:
        home=Path(temp)
        subprocess.run(['javac','--release','21','-proc:none','-cp',jar,'-d',home,T/'Db2LiveReader.java',
                        T/'NativeDelivery.java',Path(__file__).with_name('OutboxSql.java')],check=True)
        java=['java','-cp',temp+os.pathsep+str(jar)]
        def sql(statement):
            version=subprocess.check_output(java+['OutboxSql',url,'db2inst1','com.ibm.db2.jcc.DB2Driver'],
                env=env,input=statement,text=True,timeout=60).strip()
            if version!='DB2 v11.5.9.0':
                raise ValueError('expected Db2 LUW 11.5.9.0')
        sql('')
        checks=subprocess.check_output(java+['Db2LiveReader',str(port),launcher],env=env,text=True,timeout=300).splitlines()
        if checks!=CHECKS[:3]:
            raise ValueError('incomplete SDK checks')
        print(*checks,sep='\n',flush=True)
        with instance('redis:7.4.2-alpine',6379,'redis-server','--appendonly','yes','--appendfsync','always') as (broker,pp):
            def redis(*command):
                return docker('exec',broker,'redis-cli','--json','-2',*command)
            wait(lambda:json.loads(redis('PING'))=='PONG')
            prop=f'-Drivomesh.db2.{key}.reader={launcher}'
            config=dict(formatVersion=1,pipelineId='logtest',nodeId='test',databases=['DB2INST1'],
                sourceTables={'DB2INST1':['EVENTS']},source=dict(type='IBM_DB2',clusterId='lab',username='db2inst1',
                    password='${OUTBOX_PASSWORD}',topology='SINGLE',database='FIXTURE',db2=dict(url=url),captureRouteId='DB2_READ_LOG_V1'),
                targets=[dict(product='REDIS_STREAMS',id='stream',url=f'redis://127.0.0.1:{pp}/0',
                    messaging=dict(stream='db2log'),syncMode='INCREMENTAL_ONLY',mappings={'DB2INST1':'mirror'})],
                journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=30000,heartbeatMillis=1000,
                pollIntervalMillis=250,retryDelayMillis=300)
            def expect(proc, condition):
                def ready():
                    if proc.poll() is not None:
                        raise RuntimeError('Db2 worker stopped')
                    return condition()
                wait(ready,180)
            def operations():
                entries=json.loads(redis('XRANGE','db2log','-','+'))
                events=[json.loads(dict(zip(parts[::2],parts[1::2]))['body']) for _,parts in entries]
                if not events or events[-1]['kind']!='COMMIT':
                    return []
                return [e['change']['operation'] for e in events if e['kind']=='ROW']
            worker_env=env | dict(JAVA_TOOL_OPTIONS=prop)
            with worker(jar,home,worker_env,config) as proc:
                # INCREMENTAL_ONLY excludes commits before the target's initial position.
                expect(proc,lambda:int(redis('XLEN','db2log'))>0)
                sql('BEGIN; INSERT INTO events VALUES(1,10); COMMIT; UPDATE events SET note=999 WHERE id=1; ROLLBACK')
                expect(proc,lambda:operations()==['INSERT'])
            checks.append(CHECKS[3])
            print(checks[-1],flush=True)
            sql('BEGIN; UPDATE events SET note=-20 WHERE id=1; DELETE FROM events WHERE id=1; COMMIT')
            with worker(jar,home,worker_env,config) as proc:
                expect(proc,lambda:operations()==['INSERT','UPDATE','DELETE'])
            ops=operations()
            if ops!=['INSERT','UPDATE','DELETE'] or digest!=sha(jar):
                raise ValueError('unexpected replay or build change')
            checks.append(CHECKS[4])
            print(checks[-1],flush=True)
            case=dict(task='WS-90',script='db2_log_live.py',variant=['IBM_DB2'],version='11.5.9.0',scope=SCOPE,
                      result='PASS',assertions=checks,targetImage=docker('inspect','-f','{{.Image}}',broker),
                      outputSha256=hashlib.sha256(('\n'.join(checks)+'\n').encode()).hexdigest())
    with output.open('x') as f:
        json.dump(dict(artifactSha256=digest,formatVersion=3,releaseQualified=False,cases=[case]),f,indent=2)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jar',type=Path)
    parser.add_argument('output',type=Path)
    parser.add_argument('--port',type=int,required=True)
    parser.add_argument('--launcher',type=Path,required=True)
    parser.add_argument('--disposable-db2-fixture',action='store_true',required=True)
    args=parser.parse_args()
    if not 1<=args.port<=65535 or args.output.exists():
        parser.error('expected local port and fresh output')
    run(args.jar.resolve(strict=True),args.port,args.launcher.resolve(strict=True),getpass.getpass(),args.output)
