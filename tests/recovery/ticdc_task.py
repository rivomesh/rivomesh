"""Packaged TiCDC Open Protocol recovery on a disposable local TiKV cluster."""
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile

from release import sha
from sink_live import instance, docker
from task_live import worker, isolated_fault, wait

SCOPE = 'TiKV TiCDC 8.5.4 Kafka 3.9.2 two partitions to PostgreSQL 17.12'
MARKERS = ['PASS TiCDC snapshot and committed insert excluding rollback',
           'PASS TiCDC offline update and delete replay on worker restart',
           'PASS TiCDC changed binding rejected',
           'PASS TiCDC expired partition offset rejected']


def verify(jar, out, probe, addr):
    digest = sha(jar)
    url = f'jdbc:mysql://{addr}/fixture?useSSL=false'
    def change(action):
        subprocess.run([*probe,url,action],check=True,timeout=90)
    change('ready')
    password = secrets.token_hex(24)
    env = os.environ | dict(POSTGRES_PASSWORD=password, JAVA_TOOL_OPTIONS=' '.join(
        arg for arg in probe if arg.startswith('-Drivomesh.ticdc.')))
    with tempfile.TemporaryDirectory() as tmp, instance('postgres:17.12',5432,options=('-e','POSTGRES_PASSWORD'),env=env) as (pg,port):
        home = Path(tmp)
        config=dict(formatVersion=1,pipelineId='recover',nodeId='test',databases=['fixture'],sourceTables={'fixture':['orders']},
            source=dict(type='TIDB',clusterId='sample',username='root',password='',topology='SINGLE',
                        database='fixture',jdbc=dict(url=url),captureRouteId='TICDC_OPEN_V1'),
            targets=[dict(product='POSTGRESQL',id='pg',username='postgres',password='${POSTGRES_PASSWORD}',
                      url=f'jdbc:postgresql://127.0.0.1:{port}/postgres',metadataSchema='receipts',mappings=dict(fixture='mirror'))],
            journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
        def sql(query):
            return docker('exec','-i',pg,'psql','-XqAt','-v','ON_ERROR_STOP=1','-U','postgres',data=query+';')
        wait(lambda: sql('SHOW server_version').split()[0]=='17.12')
        log=home/'log'
        def rows():
            return sql('SELECT id,note FROM mirror.orders ORDER BY id')
        def expect(p,text):
            def check():
                if p.poll() is not None or 'RIVOMESH_FAILURE_CONTEXT' in log.read_text():
                    raise RuntimeError('worker failed')
                return rows()==text
            wait(check,60)
        observed=[]
        def passed():
            observed.append(MARKERS[len(observed)])
            print(observed[-1],flush=True)
        with worker(jar,home,env,config) as p:
            expect(p,'1|base')
            change('insert')
            expect(p,'1|base\n2|live')
        passed()
        change('offline')
        with worker(jar,home,env,config) as p:
            expect(p,'1|updated')
        passed()
        def reject(options):
            with worker(jar,home,options,config):
                wait(lambda: 'TICDC_BOUNDARY' in log.read_text(),35)
                if rows()!='1|updated':
                    raise AssertionError('changed target')
            passed()
        with isolated_fault(home):
            reject(env|dict(JAVA_TOOL_OPTIONS=env['JAVA_TOOL_OPTIONS'].replace('epoch=e1','epoch=e2')))
        change('expire')
        reject(env)
        if sha(jar)!=digest:
            raise ValueError('artifact changed')
        case=dict(task='WS-67',script='ticdc_task.py',variant=[],scope=SCOPE,
                  result='PASS',assertions=observed,outputSha256=hashlib.sha256(('\n'.join(observed)+'\n').encode()).hexdigest())
        with out.open('x') as stream:
            json.dump(dict(formatVersion=3,releaseQualified=False,artifactSha256=digest,cases=[case]),stream,indent=2)
