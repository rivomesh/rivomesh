"""Run packaged workers, including offline changes and restart, on disposable services."""
import json, os, secrets, subprocess, sys, tempfile
from pathlib import Path

tests = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(tests/'recovery'), str(tests/'fixtures/workspace')]
from task_live import wait, worker, isolated_fault
from nosql import docker, instance

jar, classes, port = sys.argv[1:]
jar = Path(jar).resolve()
env = os.environ | dict(POSTGRES_PASSWORD=secrets.token_hex(20), NEBULA_PASSWORD='nebula')
endpoint = f'nebula://127.0.0.1:{int(port)}'
login = dict(username='root', password='${NEBULA_PASSWORD}')
pglogin = dict(username='postgres', password='${POSTGRES_PASSWORD}')

def peer(action):
    return subprocess.check_output(['java','-cp',str(jar)+os.pathsep+classes,
        'io.github.rivomesh.nebula.Peer',port,str(action)], text=True).strip()

def expect(proc, check):
    def ready():
        failures = [line for line in (home/'log').read_text().splitlines()
                    if line.startswith('RIVOMESH_FAILURE_CONTEXT') and 'JOURNAL_BUSY' not in line]
        if proc.poll() is not None or failures:
            print((home/'log').read_text()[-1200:])
            raise RuntimeError('worker failed')
        return check()
    wait(ready, 40)

with tempfile.TemporaryDirectory() as tmp, instance('postgres:17.12',5432,'-c','wal_level=logical',
        options=('-e','POSTGRES_PASSWORD'),env=env) as (pg,pp):
    def sql(query):
        return docker('exec','-i',pg,'psql','-XqAt','-v','ON_ERROR_STOP=1','-U','postgres',data=query+';')
    wait(lambda: docker('exec',pg,'pg_isready','-h','127.0.0.1','-U','postgres') and sql('SHOW server_version').startswith('17.12'))
    url=f'jdbc:postgresql://127.0.0.1:{pp}/postgres'
    def task(name,namespace,table,source,target):
        return dict(formatVersion=1,pipelineId=name,nodeId='test',databases=[namespace],
            sourceTables={namespace:[table]},source=source,targets=[target],chunkSize=1,
            journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,
            heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
    home=Path(tmp)/'source'
    home.mkdir()
    config=task('feedtest','lab','tag_person',
        dict(type='NEBULAGRAPH',captureRouteId='APPEND_FEED',clusterId='fixture',topology='SINGLE',jdbc=dict(url=endpoint),**login),
        dict(product='POSTGRESQL',id='pg',url=url,metadataSchema='receipts',mappings=dict(lab='mirror'),**pglogin))
    peer(0)
    count='SELECT count(*) FROM mirror.tag_person'
    with worker(jar,home,env,config) as proc:
        expect(proc,lambda: sql(count)=='2')
        peer(1)
        expect(proc,lambda: sql(count)=='3')
    peer(2)
    with worker(jar,home,env,config) as proc:
        expect(proc,lambda: sql("SELECT properties::jsonb->>'n' FROM mirror.tag_person WHERE properties::jsonb ? 'n'")=='2')
        peer(3)
        expect(proc,lambda: sql(count)=='2')
    print('PASS NebulaGraph -> PostgreSQL snapshot, I/U/D, restart',flush=True)
    def refused(action):
        peer(action)
        with worker(jar,home,env,config):
            wait(lambda: 'PIPELINE_DIAGNOSTIC SOURCE_CONNECT SOURCE_LOG_GAP' in (home/'log').read_text(),40)
            if sql(count)!='2':
                raise AssertionError('unexpected delivery after '+action)
    with isolated_fault(home):
        refused('other')
    refused('gap')
    print('PASS NebulaGraph changed feed epoch and missing batch refused',flush=True)
    home=Path(tmp)/'target'
    home.mkdir()
    sql("""CREATE SCHEMA demo; CREATE TABLE demo.orders(entity_id text primary key,properties jsonb not null);
        ALTER TABLE demo.orders REPLICA IDENTITY FULL; CREATE PUBLICATION demo FOR TABLE demo.orders;
        INSERT INTO demo.orders VALUES ('a','{}')""")
    config=task('delivery','demo','orders',
        dict(type='POSTGRESQL',clusterId='sample',database='postgres',topology='SINGLE',expectedVersion='17',
            postgresql=dict(url=url,publication='demo',slotPrefix='demo'),**pglogin),
        dict(id='target',product='NEBULAGRAPH',url=endpoint,syncMode='SNAPSHOT_AND_INCREMENTAL',mappings=dict(demo='mirror'),**login))
    def rows():
        data=[json.loads(row[0]) for row in json.loads(peer('read'))]
        return sorted((row['entity_id'],row['properties']) for row in data)
    with worker(jar,home,env,config) as proc:
        expect(proc,lambda: rows()==[('a',{})])
        sql("INSERT INTO demo.orders VALUES ('b','{}')")
        expect(proc,lambda: rows()==[('a',{}),('b',{})])
    sql("""UPDATE demo.orders SET properties='{"n":2}' WHERE entity_id='a'; DELETE FROM demo.orders WHERE entity_id='b'""")
    with worker(jar,home,env,config) as proc:
        expect(proc,lambda: rows()==[('a',{'n':2})])
    print('PASS PostgreSQL -> NebulaGraph snapshot, I/U/D, restart')
