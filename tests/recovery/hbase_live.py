"""Run inside hbase_wal.py's isolated, single-region Stargate instance."""
import base64
import hashlib
import json
import os
from pathlib import Path
import secrets
import tempfile
from urllib.request import Request,urlopen

from release import sha
from sink_live import docker,instance
from task_live import worker,wait,isolated_fault

SCOPE='HBase 2.1.3 single region to PostgreSQL 17.12'
ROUTES=['WAL_REPLICATION','APPEND_FEED']


def evidence(route,image,markers):
    if route not in ROUTES or markers!=[f'PASS HBASE {route} {label}' for label in
            ('snapshot and insert','offline update and delete replay','changed epoch refused','missing batch refused')]:
        raise ValueError('incomplete HBase recovery observations')
    return dict(script='hbase_live.py',variant=[route],task='WS-85',scope=SCOPE,image=image,
                version='2.1.3',result='PASS',assertions=markers,
                outputSha256=hashlib.sha256(('\n'.join(markers)+'\n').encode()).hexdigest())


def encode(s):
    return base64.b64encode(s.encode()).decode()


def run(jar,out,cid,url):
    digest=sha(jar)
    def api(path,data=None,method='GET'):
        req=Request(url+'/'+path,None if data is None else json.dumps(data).encode(),
                    headers={'Content-Type':'application/json','Accept':'application/json'},method=method)
        with urlopen(req,timeout=15) as response:
            if method=='GET':
                return json.load(response)
    if api('version/cluster')['Version']!='2.1.3':
        raise ValueError('wrong HBase version')
    def put(table,key,column,value):
        api(table+'/'+key,dict(Row=[dict(key=encode(key),Cell=[{'column':encode(column),'$':encode(value)}])]),'PUT')
    for route in ROUTES:
        wal=route=='WAL_REPLICATION'
        table='orders' if wal else 'events'
        feed='rm_cdc_'+table
        def record(key,data):
            put(feed,key,'rm:data',json.dumps(data))
        def head():
            return json.loads(base64.b64decode(api(feed+'/head')['Row'][0]['Cell'][0]['$']))
        if not wal:
            for name,family in [(table,'f'),(feed,'rm')]:
                api(name+'/schema',dict(name=name,ColumnSchema=[dict(name=family)]),'PUT')
            put(table,'old','f:x','seed')
            record('head',dict(epoch='test',sequence=0))
        def change(n,key,before,after):
            if wal:
                if after:
                    put(table,key,'f:x',after)
                else:
                    api(table+'/'+key+'/f',method='DELETE')
                wait(lambda:head()['sequence']==n,80)
            else:
                def cell(v):
                    return [dict(column_base64=encode('f:x'),value_base64=encode(v),timestamp=1)] if v else None
                record('test-'+str(n),dict(epoch='test',sequence=n,row_key=encode(key),before=cell(before),after=cell(after)))
                record('head',dict(epoch='test',sequence=n))
        env=os.environ|dict(POSTGRES_PASSWORD=secrets.token_hex(20))
        with tempfile.TemporaryDirectory() as tmp,instance('postgres:17.12',5432,options=('-e','POSTGRES_PASSWORD'),env=env) as (pg,pp):
            home=Path(tmp)
            def query(stmt):
                return docker('exec','-i','-e','PGPASSWORD',pg,'psql','-h','127.0.0.1','-XqAt','-v','ON_ERROR_STOP=1',
                              '-U','postgres',data=stmt+';',env=env|dict(PGPASSWORD=env['POSTGRES_PASSWORD']))
            wait(lambda:query('SHOW server_version').split()[0]=='17.12')
            config=dict(formatVersion=1,pipelineId='hbtask',nodeId='test',databases=['default'],sourceTables={'default':[table]},
                source=dict(type='HBASE',clusterId='test',topology='SINGLE',jdbc=dict(url=url),captureRouteId=route),
                targets=[dict(product='POSTGRESQL',id='pg',username='postgres',password='${POSTGRES_PASSWORD}',
                         url=f'jdbc:postgresql://127.0.0.1:{pp}/postgres',metadataSchema='receipts',mappings={'default':'mirror'})],
                journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
            markers=[]
            def passed(label):
                markers.append(f'PASS HBASE {route} {label}')
                print(markers[-1],flush=True)
            log=home/'log'
            def rows():
                return query(f"""SELECT convert_from(row_key,'UTF8'),convert_from(decode(cells::jsonb->0->>'value_base64','base64'),'UTF8')
                                 FROM mirror.{table} ORDER BY 1""")
            def expect(proc,value):
                def check():
                    errors=[s for s in log.read_text().splitlines() if s.startswith('RIVOMESH_FAILURE_CONTEXT') and 'JOURNAL_BUSY' not in s]
                    if proc.poll() is not None or errors:
                        raise RuntimeError(str(errors)[:400])
                    return rows()==value
                wait(check,65)
            with worker(jar,home,env,config) as proc:
                expect(proc,'old|seed')
                change(1,'k',None,'one')
                expect(proc,'k|one\nold|seed')
            passed('snapshot and insert')
            change(2,'k','one','two')
            change(3,'old','seed',None)
            with worker(jar,home,env,config) as proc:
                expect(proc,'k|two')
            passed('offline update and delete replay')
            def reject(label):
                with worker(jar,home,env,config):
                    wait(lambda:'SOURCE_LOG_GAP' in log.read_text(),45)
                    if rows()!='k|two':
                        raise AssertionError('unexpected write')
                passed(label)
            original=head()
            with isolated_fault(home):
                record('head',original|dict(epoch='other'))
                reject('changed epoch refused')
            record('head',original|dict(sequence=4))
            reject('missing batch refused')
            case=evidence(route,docker('inspect',cid,'--format','{{.Image}}'),markers)
        if sha(jar)!=digest:
            raise ValueError('changed artifact')
        with (out/('HBASE-'+route+'-qual.json')).open('x') as stream:
            json.dump(dict(formatVersion=3,releaseQualified=False,artifactSha256=digest,cases=[case]),stream,indent=2)
