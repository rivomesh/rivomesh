"""Read back native targets after a packaged PostgreSQL task is killed and resumed."""
import base64
import subprocess
import hashlib
import json
import os
from pathlib import Path
import secrets
import sys
import tempfile
from urllib.request import Request, urlopen
from urllib.error import HTTPError

from release import sha
from sink_live import instance, docker
from task_live import worker, wait

STREAMS = {'RABBITMQ','REDIS_STREAMS'}
TARGETS = {
    'HBASE': ('harisekhon/hbase:2.1',8080,'2.1.3'),
    'APACHE_AGE': ('apache/age:release_PG16_1.6.0',5432,'1.6.0'),
    'RABBITMQ': ('rabbitmq:4.3.8-alpine',5672,'4.3.8'),
    'REDIS_STREAMS': ('redis:7.4.2-alpine',6379,'7.4.2'),
    'REDIS': ('redis:7.4.2-alpine', 6379, '7.4.2'),
    'QDRANT': ('qdrant/qdrant:v1.16.3', 6333, '1.16.3'),
    'ELASTICSEARCH': ('docker.elastic.co/elasticsearch/elasticsearch:8.17.4', 9200, '8.17.4'),
    'OPENSEARCH': ('opensearchproject/opensearch:2.19.3', 9200, '2.19.3'),
}
SCOPE = 'PostgreSQL 17.12 pgoutput to isolated single node, local journal'


def evidence(product, image_id, markers):
    expected = [f'PASS {product} {action}' for action in
                ('snapshot readback', 'online insert readback', 'SIGKILL offline update and delete replay readback')]
    if markers != expected:
        raise ValueError('missing native target observation')
    return dict(script='document_live.py', variant=[product], task='WS-90', scope=SCOPE,
                version=TARGETS[product][2], image=image_id, result='PASS', assertions=markers,
                outputSha256=hashlib.sha256(('\n'.join(markers)+'\n').encode()).hexdigest())


def launch(product,env):
    image, port, _ = TARGETS[product]
    if product=='HBASE':
        return instance(image,port,options=('--memory=2g',))
    if product=='APACHE_AGE':
        return instance(image,port,options=('-e','POSTGRES_PASSWORD'),env=env)
    if product == 'RABBITMQ':
        return instance(image,port,options=('-e','RABBITMQ_DEFAULT_USER=rabbit_fixture','-e','RABBITMQ_DEFAULT_PASS',
                        '-e','RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=+S 2:2'),env=env)
    if product in ('REDIS','REDIS_STREAMS'):
        return instance(image, port, 'redis-server','--appendonly','yes','--appendfsync','always')
    if product == 'QDRANT':
        return instance(image, port)
    options = ('--memory=2000m','-e','discovery.type=single-node','--tmpfs',
               f'/usr/share/{product.lower()}/data:rw,size=512m,uid=1000,gid=1000,mode=0700')
    options += (('-e','xpack.security.enabled=false','-e','ingest.geoip.downloader.enabled=false',
                 '-e','ES_JAVA_OPTS=-Xms512m -Xmx512m -XX:ActiveProcessorCount=2') if product=='ELASTICSEARCH'
                else ('-e','DISABLE_SECURITY_PLUGIN=true','-e','DISABLE_INSTALL_DEMO_CONFIG=true',
                      '-e','OPENSEARCH_JAVA_OPTS=-Xms384m -Xmx384m -XX:ActiveProcessorCount=2'))
    return instance(image,port,options=options)


def message_reader(product,cid,port,jar,home,env):
    reader=Path(__file__).resolve().parents[1]/'rabbit/ReplicatedRabbitAcceptance.java'
    if product=='RABBITMQ':
        subprocess.run(['javac','-proc:none','-cp',jar,'-d',home,reader],check=True)
    def events():
        if product=='REDIS_STREAMS':
            records=json.loads(docker('exec',cid,'redis-cli','--json','-2','-n','2','XRANGE','fixture','-','+'))
            for _,fields in records:
                fields=dict(zip(fields[::2],fields[1::2]))
                yield fields['rivomesh_event_id'],fields['body'].encode()
        else:
            path=home/'receipt.json'
            path.unlink(missing_ok=True)
            result=subprocess.run(['java','-cp',str(home)+os.pathsep+str(jar),'io.github.rivomesh.acceptance.ReplicatedRabbitAcceptance',
                port,'STAGE',path,'mirror.__schema','mirror.__transactions','mirror.orders'],env=env,capture_output=True,text=True,timeout=20)
            if result.returncode and 'reply-code=404' in result.stderr:
                return
            if result.returncode:
                raise ValueError(result.stderr[:250])
            for item in json.loads(path.read_text()):
                yield item['id'],base64.b64decode(item['bodyBase64'],validate=True)
    previous={}
    def rows():
        current={}
        for identifier,raw in events():
            if json.loads(raw)['id']!=identifier or current.setdefault(identifier,raw)!=raw:
                raise ValueError('inconsistent event identity')
        if not previous.items() <= current.items():
            raise ValueError('published history lost')
        previous.update(current)
        payloads=[json.loads(raw) for raw in current.values()]
        commits={v['transactionId'] for v in payloads if v['kind']=='COMMIT'}
        snapshots={v['snapshotId'] for v in payloads if v['kind']=='SNAPSHOT_END'}
        if len(snapshots)>1:
            raise ValueError('unexpected new snapshot')
        observed=[]
        for v in payloads:
            if v['kind']=='SNAPSHOT_ROW' and v['snapshotId'] in snapshots:
                observed.append(('snapshot',int(v['change']['after'][0]['value']),int(v['change']['after'][1]['value'])))
            if v['kind']=='ROW' and v['transactionId'] in commits:
                change=v['change']
                cells=change['before'] if change['operation']=='DELETE' else change['after']
                observed.append((change['operation'],int(cells[0]['value']),int(cells[1]['value'])))
        return sorted(observed)
    return rows

def verify(jar, product):
    env = os.environ | dict(POSTGRES_PASSWORD=secrets.token_hex(20))
    env['RM_RABBIT_PASSWORD']=env['RABBITMQ_DEFAULT_PASS']=secrets.token_hex(24)
    with tempfile.TemporaryDirectory() as tmp, launch(product,env) as (cid,port), instance(
            'postgres:17.12',5432,'-c','wal_level=logical',options=('-e','POSTGRES_PASSWORD'),env=env) as (pg,pp):
        home = Path(tmp)
        image_id = docker('inspect',cid,'--format','{{.Image}}')
        def sql(stmt):
            return docker('exec','-i','-e','PGPASSWORD',pg,'psql','-h','127.0.0.1','-XqAt','-v','ON_ERROR_STOP=1','-U','postgres',data=stmt+';',env=env|dict(PGPASSWORD=env['POSTGRES_PASSWORD']))
        wait(lambda: sql('SHOW server_version').split()[0]=='17.12')
        endpoint = f'http://127.0.0.1:{port}'
        def api(path, body=None):
            req = Request(endpoint+path, None if body is None else json.dumps(body).encode(),
                          headers={'Content-Type':'application/json','Accept':'application/json'})
            with urlopen(req, timeout=4) as response:
                return json.load(response)
        table='orders'
        if product=='HBASE':
            def ready():
                try:
                    return bool(api('/version/cluster'))
                except OSError:
                    return False
            wait(ready,120)
            version=api('/version/cluster')['Version']
            schema,pair,field,key='id bigint PRIMARY KEY,n bigint NOT NULL','1,10','n=11','id'
            body=json.dumps(dict(name='rm_orders',ColumnSchema=[dict(name='rm')])).encode()
            with urlopen(Request(endpoint+'/rm_orders/schema',body,{'Content-Type':'application/json'},method='PUT'),timeout=120):
                pass
            def rows():
                data={}
                for entry in api('/rm_orders/*?limit=100').get('Row',[]):
                    k=base64.b64decode(entry['key']).decode()
                    data[k]=base64.b64decode(entry['Cell'][0]['$']).decode()
                operations=[]
                for k,v in data.items():
                    if '-tx-' in k and not k.endswith(('-seal','-intent')):
                        record=json.loads(v)
                        if record['seal'] not in data:
                            return []
                        version=record['version']
                        values=tuple(int(c['value']) for c in version['row']) if version['row'] else ()
                        operations.append((version['operation'],values))
                result=sorted(tuple(int(c['value']) for c in json.loads(v)) for k,v in data.items() if '-live-' in k)
                if result==[(1,11)] and sorted(operations)!=[('DELETE',()),('PUT',(1,11)),('PUT',(2,20))]:
                    raise ValueError('missing sealed HBase versions '+str(operations))
                return result
        elif product=='APACHE_AGE':
            endpoint=f'jdbc:postgresql://127.0.0.1:{port}/postgres'
            def graph(stmt):
                return docker('exec','-i','-e','PGPASSWORD',cid,'psql','-h','127.0.0.1','-XqAt',
                              '-v','ON_ERROR_STOP=1','-U','postgres',data=stmt+';',
                              env=env|dict(PGPASSWORD=env['POSTGRES_PASSWORD']))
            wait(lambda: graph('SELECT 1')=='1')
            version=graph("CREATE EXTENSION IF NOT EXISTS age; SELECT extversion FROM pg_extension WHERE extname='age'")
            table='graph_entities'
            schema='entity_id text PRIMARY KEY,kind text NOT NULL,label text NOT NULL,start_id text,end_id text,properties jsonb NOT NULL'
            pair="""'1','v','Item',NULL,NULL,'{"n":10,"key":1}'"""
            field,key="""properties='{"n":11,"key":1}'""",'entity_id'
            def rows():
                values=graph("""LOAD 'age'; SELECT properties::text FROM mirror."Item" """)
                return sorted((json.loads(v)['key'],json.loads(v)['n']) for v in values.splitlines())
        elif product=='RABBITMQ':
            endpoint=f'amqp://127.0.0.1:{port}'
            wait(lambda:docker('exec',cid,'rabbitmq-diagnostics','-q','check_running') is not None)
            version=docker('exec',cid,'rabbitmq-diagnostics','-q','server_version')
            schema, pair, field, key = 'id bigint PRIMARY KEY,n bigint NOT NULL', '1,10', 'n=11', 'id'
        elif product in ('REDIS','REDIS_STREAMS'):
            endpoint = f'redis://127.0.0.1:{port}/2'
            def redis(*args):
                return docker('exec',cid,'redis-cli','--raw','-n','2',*args)
            version = redis('INFO','server').split('redis_version:')[1].splitlines()[0]
            schema, pair, field, key = 'id bigint PRIMARY KEY,n bigint NOT NULL', "1,10", 'n=11', 'id'
            def rows():
                keys = redis('--scan','--pattern','rivo:mirror:row:orders:*').splitlines()
                values = [json.loads(redis('GET',k)) for k in keys]
                return sorted((int(v['id']),int(v['n'])) for v in values)
        else:
            def ready():
                try:
                    return bool(api('/'))
                except OSError:
                    return False
            wait(ready)
            version = api('/')['version']
            if product == 'QDRANT':
                schema = 'point_id text PRIMARY KEY,vector jsonb NOT NULL,payload jsonb NOT NULL'
                pair,field,key = """'1','[1,0,0]','{"n":10}'""","""payload='{"n":11}'""",'point_id'
                def rows():
                    pts = api('/collections/mirror__orders/points/scroll',dict(limit=10,with_payload=True))['result']['points']
                    return sorted((int(p['id']),p['payload']['n']) for p in pts)
            else:
                version = version['number']
                schema = 'doc_id text PRIMARY KEY,document jsonb NOT NULL'
                pair,field,key = """'1','{"n":10}'""","""document='{"n":11}'""",'doc_id'
                def rows():
                    hits = api('/mirror__orders/_search')['hits']['hits']
                    return sorted((int(h['_id']),h['_source']['n']) for h in hits)
        if version != TARGETS[product][2]:
            raise ValueError('unexpected version '+version)
        sql(f"""CREATE SCHEMA demo; CREATE TABLE demo.{table}({schema});
                ALTER TABLE demo.{table} REPLICA IDENTITY FULL;
                CREATE PUBLICATION demo FOR TABLE demo.{table};
                INSERT INTO demo.{table} VALUES({pair})""")
        target=dict(id='target',product=product,url=endpoint,syncMode='SNAPSHOT_AND_INCREMENTAL',mappings=dict(demo='mirror'))
        if product=='HBASE':
            target['mappings']['demo']='default'
        if product=='APACHE_AGE':
            target.update(username='postgres',password='${POSTGRES_PASSWORD}')
        if product == 'REDIS':
            target['username']='default'
        if product == 'QDRANT':
            target['qdrant']=dict(dimensions=3)
        if product in STREAMS:
            rows=message_reader(product,cid,port,jar,home,env)
            if product=='REDIS_STREAMS':
                target.update(messaging=dict(stream='fixture'))
            else:
                target.update(username='rabbit_fixture',password='${RM_RABBIT_PASSWORD}',
                              messaging=dict(queueType='quorum',replicas=1,autoCreate=True))
        config=dict(formatVersion=1,pipelineId='delivery',nodeId='fixture',databases=['demo'],sourceTables=dict(demo=[table]),
            source=dict(type='POSTGRESQL',clusterId='sample',database='postgres',topology='SINGLE',
                        username='postgres',password='${POSTGRES_PASSWORD}',expectedVersion='17',
                        postgresql=dict(url=f'jdbc:postgresql://127.0.0.1:{pp}/postgres',publication='demo',slotPrefix='demo')),
            targets=[target],journal=dict(mode='LOCAL',path=str(home/'local')),chunkSize=1,
            pollIntervalMillis=150,leaseMillis=5000,heartbeatMillis=300,retryDelayMillis=300)
        markers=[]
        def expect(proc, expected, label):
            if product in STREAMS:
                changes=[('snapshot',1,10),('INSERT',2,20),('UPDATE',1,11),('DELETE',2,20)]
                expected=sorted(changes[:(1,2,4)[len(markers)]])
            def check():
                log=(home/'log').read_text()
                faults = [line for line in log.splitlines() if line.startswith('RIVOMESH_FAILURE_CONTEXT') and 'JOURNAL_BUSY' not in line]
                if proc.poll() is not None or faults:
                    print([line[:1100] for line in faults[-1:]])
                    raise RuntimeError('worker failed')
                try:
                    return rows()==expected
                except HTTPError as error:
                    if error.code != 404:
                        raise
                    return False
            wait(check,50)
            markers.append(f'PASS {product} {label}')
            print(markers[-1],flush=True)
        with worker(jar,home,env,config) as proc:
            expect(proc,[(1,10)],'snapshot readback')
            second=pair.replace('1','2',1).replace('10','20').replace('"key":1','"key":2')
            sql(f'INSERT INTO demo.{table} VALUES({second})')
            expect(proc,[(1,10),(2,20)],'online insert readback')
        sql(f"BEGIN; UPDATE demo.{table} SET {field} WHERE {key}='1'; DELETE FROM demo.{table} WHERE {key}='2'; COMMIT")
        with worker(jar,home,env,config) as proc:
            expect(proc,[(1,11)],'SIGKILL offline update and delete replay readback')
        return evidence(product,image_id,markers)


if __name__=='__main__':
    jar, product, out = Path(sys.argv[1]).resolve(), sys.argv[2], Path(sys.argv[3])
    digest=sha(jar)
    case=verify(jar,product)
    if sha(jar)!=digest:
        raise ValueError('changed artifact')
    with out.open('x') as stream:
        json.dump(dict(formatVersion=3,artifactSha256=digest,releaseQualified=False,cases=[case]),stream,indent=2)
