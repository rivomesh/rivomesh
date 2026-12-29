"""Replay the isolated OceanBase tenant's SDK commits through the packaged task."""
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import tempfile

from release import sha
from sink_live import docker, instance
from task_live import worker, wait, isolated_fault

SCOPE='OceanBase CE 4.4.2.1 MySQL tenant, retained libobcdc prefix to PostgreSQL 17.12'
RPM='b388f90b86617a4b51c65f85925863845e92f3f96d4a9d8f262175d540b15594'
MARKERS=['PASS OceanBase SCN baseline and rollback exclusion',
         'PASS OceanBase offline update delete and committed insert',
         'PASS OceanBase SDK follow recovery',
         'PASS OceanBase changed epoch rejected',
         'PASS OceanBase rewritten prefix rejected']


def evidence(image,markers):
    if markers!=MARKERS or not re.fullmatch('sha256:[a-f0-9]{64}',image):
        raise ValueError('incomplete SDK replay')
    return dict(script='ob_live.py',variant=[],task='WS-78',scope=SCOPE,result='PASS',
                version='4.4.2.1',image=image,rpmSha256=RPM,assertions=markers,
                outputSha256=hashlib.sha256(('\n'.join(markers)+'\n').encode()).hexdigest())


def run(jar,port,tenant,server,password,cid,frames,out):
    digest=sha(jar)
    frames=[re.sub(r'^(EVENT [67] [0-9]+ [0-9]+)(?: +(?:- *)?){0,2}$',r'\1',s)
            for s in frames if s.startswith('EVENT ') and s.split()[1] not in ('4','8')]
    if len(frames)!=17 or '6669727374' not in '\n'.join(frames[:4]):
        raise ValueError('unexpected SDK frames')
    env=os.environ|dict(POSTGRES_PASSWORD=secrets.token_hex(20),USERPASS=password)
    with tempfile.TemporaryDirectory() as tmp, instance('postgres:17.12',5432,options=('-e','POSTGRES_PASSWORD'),env=env) as (pg,pp):
        home=Path(tmp).resolve()
        events=home/'events'
        log=home/'log'
        def opts(epoch='isolated'):
            values=dict(tenant='test',tenantId=tenant,serverUuid=server,directory=home,epoch=epoch)
            return env|dict(JAVA_TOOL_OPTIONS=' '.join(f'-Drivomesh.obcdc.sample.{k}={v}' for k,v in values.items()))
        def target(stmt):
            return docker('exec','-i',pg,'psql','-XqAt','-v','ON_ERROR_STOP=1','-U','postgres',data=stmt+';')
        wait(lambda:target('SHOW server_version').split()[0]=='17.12')
        config=dict(formatVersion=1,pipelineId='obtest',nodeId='test',databases=['grid'],sourceTables={'grid':['events']},
            source=dict(type='OCEANBASE',captureRouteId='OBCDC_V1',clusterId='sample',topology='SINGLE',database='grid',
                        username='obreader@test',password='${USERPASS}',expectedVersion='4.4',
                        jdbc=dict(url=f'jdbc:mysql://127.0.0.1:{port}/grid?sslMode=DISABLED')),
            targets=[dict(product='POSTGRESQL',id='pg',username='postgres',password='${POSTGRES_PASSWORD}',
                          url=f'jdbc:postgresql://127.0.0.1:{pp}/postgres',metadataSchema='receipts',mappings={'grid':'mirror'})],
            journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
        observed=[]
        def passed():
            observed.append(MARKERS[len(observed)])
            print(observed[-1],flush=True)
        def rows():
            return target('SELECT id,note FROM mirror.events ORDER BY id')
        def expect(p,value):
            def check():
                if p.poll() is not None:
                    print([line.strip() for line in log.read_text().splitlines() if 'OceanBaseLogSource.java:' in line])
                    raise RuntimeError('worker exited')
                return rows()==value
            wait(check,45)
        def append(batch):
            with events.open('a') as stream:
                stream.write('\n'.join(batch)+'\n')
        append(frames[:4])
        with worker(jar,home,opts(),config) as proc:
            expect(proc,'1|first\n15|second')
        passed()
        append(frames[4:8])
        with worker(jar,home,opts(),config) as proc:
            expect(proc,'1|changed')
            append(frames[8:11])
            expect(proc,'1|changed\n5|end')
        passed()
        append(frames[11:14])
        with worker(jar,home,opts(),config) as proc:
            expect(proc,'1|changed\n5|again')
            append(frames[14:])
            expect(proc,'1|changed')
        passed()
        for epoch in ('other','isolated'):
            if epoch=='isolated':
                events.write_text(events.read_text().replace('6669727374','6669727375'))
            with isolated_fault(home),worker(jar,home,opts(epoch),config):
                wait(lambda:'OBCDC_BOUNDARY' in log.read_text(),35)
                if rows()!='1|changed':
                    raise ValueError('target advanced across invalid history')
            passed()
        if sha(jar)!=digest:
            raise ValueError('artifact changed')
        case=evidence(docker('inspect',cid,'--format','{{.Image}}'),observed)
        with out.open('x') as stream:
            json.dump(dict(formatVersion=3,releaseQualified=False,artifactSha256=digest,cases=[case]),stream,indent=2)
