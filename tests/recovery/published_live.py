"""Exercise append-feed checkpoints independently from the native capture paths."""
import base64
import hashlib
import json
import os
from pathlib import Path
import secrets
import sys
import tempfile

from release import sha
from document_live import TARGETS,launch
from sink_live import instance,docker
from task_live import wait,worker,isolated_fault

SCOPE='single published batch feed to PostgreSQL 17.12'
PRODUCTS={'APACHE_AGE','REDIS'}


def evidence(product,image,markers):
    if product not in PRODUCTS or markers!=[f'PASS {product} feed {label}' for label in
            ('snapshot and insert','offline update and delete replay','changed epoch refused','missing batch refused')]:
        raise ValueError('incomplete feed observations')
    return dict(script='published_live.py',variant=[product],task='WS-85',scope=SCOPE,image=image,
                version=TARGETS[product][2],result='PASS',assertions=markers,
                outputSha256=hashlib.sha256(('\n'.join(markers)+'\n').encode()).hexdigest())


def run(jar,product):
    env=os.environ|dict(POSTGRES_PASSWORD=secrets.token_hex(20))
    def query(cid,stmt):
        return docker('exec','-i','-e','PGPASSWORD',cid,'psql','-h','127.0.0.1','-XqAt','-v','ON_ERROR_STOP=1',
                      '-U','postgres',data=stmt+';',env=env|dict(PGPASSWORD=env['POSTGRES_PASSWORD']))
    with tempfile.TemporaryDirectory() as tmp,launch(product,env) as (cid,port),instance(
            'postgres:17.12',5432,options=('-e','POSTGRES_PASSWORD'),env=env) as (pg,pp):
        home=Path(tmp)
        wait(lambda:query(pg,'SHOW server_version').split()[0]=='17.12')
        source=dict(type=product,captureRouteId='APPEND_FEED',clusterId='fixture',topology='SINGLE')
        if product=='REDIS':
            namespace,db,table='redis','0','redis_strings'
            source.update(jdbc=dict(url=f'redis://127.0.0.1:{port}/0'))
            def redis(*args):
                return docker('exec',cid,'redis-cli','--raw',*args)
            wait(lambda:'redis_version:7.4.2' in redis('INFO','server'))
            redis('SET','seed','base')
            def publish(k,v):
                if redis('HSET','rm_feed_redis_strings',k,v) not in ('0','1'):
                    raise ValueError('failed to publish batch')
            def row(k,v):
                return [base64.b64encode(s.encode()).decode() for s in (k,v)]+[None]
            read="SELECT convert_from(redis_value,'UTF8') FROM mirror.redis_strings ORDER BY 1"
        elif product=='APACHE_AGE':
            namespace=db='demo'
            table='graph_entities'
            source.update(jdbc=dict(url=f'jdbc:postgresql://127.0.0.1:{port}/postgres'),
                          username='postgres',password='${POSTGRES_PASSWORD}')
            wait(lambda:query(cid,'SELECT 1')=='1')
            if query(cid,"CREATE EXTENSION IF NOT EXISTS age;SELECT extversion FROM pg_extension WHERE extname='age'")!='1.6.0':
                raise ValueError('unexpected AGE version')
            query(cid,"""LOAD 'age'; SET search_path=ag_catalog,public;
                SELECT create_graph('demo');
                SELECT * FROM cypher('demo',$$ CREATE (:Person {name:'base'}) $$) AS (v agtype);
                CREATE TABLE public.rm_graph_feed(graph_name text,record_id text,body jsonb,primary key(graph_name,record_id))""")
            def publish(k,v):
                query(cid,f"""INSERT INTO public.rm_graph_feed VALUES('demo','{k}','{v}'::jsonb)
                           ON CONFLICT(graph_name,record_id) DO UPDATE SET body=excluded.body""")
            def row(k,v):
                return [k,'v','Person',None,None,json.dumps(dict(name=v))]
            read="SELECT properties::jsonb->>'name' FROM mirror.graph_entities ORDER BY 1"
        else:
            raise ValueError(product)
        identity=hashlib.sha256('\0'.join(('fixture',db,table)).encode()).hexdigest()
        def put(k,**attrs):
            publish(k,json.dumps(dict(tableId=identity,**attrs)))
        def head(n,epoch='v1'):
            put('head',epoch=epoch,sequence=n)
        head(0)
        config=dict(formatVersion=1,pipelineId='feedtest',nodeId='test',databases=[namespace],source=source,
                    sourceTables={namespace:[table]},journal=dict(mode='LOCAL',path=str(home/'local')),
                    targets=[dict(product='POSTGRESQL',id='pg',username='postgres',password='${POSTGRES_PASSWORD}',
                             url=f'jdbc:postgresql://127.0.0.1:{pp}/postgres',metadataSchema='receipts',mappings={namespace:'mirror'})],
                    leaseMillis=5000,heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
        markers=[]
        log=home/'log'
        def passed(label):
            markers.append(f'PASS {product} feed {label}')
            print(markers[-1],flush=True)
        def expect(proc,value):
            def check():
                errors=[s for s in log.read_text().splitlines() if s.startswith('RIVOMESH_FAILURE_CONTEXT') and 'JOURNAL_BUSY' not in s]
                if proc.poll() is not None or errors:
                    raise RuntimeError(str(errors)[:360])
                return query(pg,read)==value
            wait(check,50)
        first,second,changed=row('1','first'),row('2','second'),row('1','updated')
        with worker(jar,home,env,config) as proc:
            expect(proc,'base')
            put('v1-1',changes=[dict(op='I',after=first),dict(op='I',after=second)])
            head(1)
            expect(proc,'base\nfirst\nsecond')
        passed('snapshot and insert')
        put('v1-2',changes=[dict(op='U',before=first,after=changed),dict(op='D',before=second)])
        head(2)
        with worker(jar,home,env,config) as proc:
            expect(proc,'base\nupdated')
        passed('offline update and delete replay')
        def reject(label):
            with worker(jar,home,env,config):
                wait(lambda:'PIPELINE_DIAGNOSTIC SOURCE_CONNECT SOURCE_LOG_GAP' in log.read_text(),40)
                if query(pg,read)!='base\nupdated':
                    raise AssertionError('unexpected write')
            passed(label)
        with isolated_fault(home):
            head(2,'other')
            reject('changed epoch refused')
        head(3)
        reject('missing batch refused')
        return evidence(product,docker('inspect',cid,'--format','{{.Image}}'),markers)


if __name__=='__main__':
    jar,product,out=Path(sys.argv[1]).resolve(),sys.argv[2],Path(sys.argv[3])
    digest=sha(jar)
    case=run(jar,product)
    if sha(jar)!=digest:
        raise ValueError('changed artifact')
    with out.open('x') as stream:
        json.dump(dict(formatVersion=3,releaseQualified=False,artifactSha256=digest,cases=[case]),stream,indent=2)
