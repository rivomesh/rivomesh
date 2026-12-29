"""ClickHouse ordered published images. No mutation-log CDC credit."""
import hashlib,json,os,secrets,sys,tempfile
from pathlib import Path
from sink_live import instance,docker
from task_live import wait,worker,isolated_fault
from release import sha


MARKERS=['PASS ClickHouse packaged two-part snapshot insert and readback',
         'PASS ClickHouse offline replay update delete and restart',
         'PASS ClickHouse epoch replacement rejected',
         'PASS ClickHouse partial cross-part batch rejected']


def run(jar,out):
    if out.exists():
        raise ValueError('fresh report required')
    observed=[]
    def passed():
        observed.append(MARKERS[len(observed)])
        print(observed[-1],flush=True)
    digest=sha(jar)
    password=secrets.token_hex(20)
    env=os.environ|dict(POSTGRES_PASSWORD=password,CLICKHOUSE_PASSWORD=password)
    with tempfile.TemporaryDirectory() as tmp, instance('clickhouse/clickhouse-server:25.3-alpine',8123,options=('-e','CLICKHOUSE_PASSWORD'),env=env) as (cid,port), instance('postgres:17.12',5432,options=('-e','POSTGRES_PASSWORD'),env=env) as (pg,pp):
        home=Path(tmp)
        def ch(query):
            return docker('exec','-i',cid,'sh','-c','clickhouse-client --password "$CLICKHOUSE_PASSWORD" --multiquery',data=query)
        def target(query):
            return docker('exec','-i',pg,'psql','-XqAt','-v','ON_ERROR_STOP=1','-U','postgres',data=query+';')
        wait(lambda: ch('SELECT 1')==target('SELECT 1')=='1')
        version=ch('SELECT version()')
        if version!='25.3.14.14' or target('SHOW server_version').split()[0]!='17.12':
            raise ValueError('unexpected versions')
        ch("""CREATE TABLE default.orders(id Int64,n String) ENGINE=MergeTree ORDER BY id;
        INSERT INTO default.orders VALUES(1,'a'),(2,'b');
        CREATE TABLE default.rm_feed_head(table_name String,epoch String,last_seq Int64) ENGINE=Memory;
        CREATE TABLE default.part_a(epoch String,seq Int64,row_no Int32,row_count Int32,image_json String) ENGINE=MergeTree ORDER BY(epoch,seq,row_no);
        CREATE TABLE default.part_b AS default.part_a ENGINE=MergeTree ORDER BY(epoch,seq,row_no);
        CREATE VIEW default.rm_feed_orders AS SELECT * FROM default.part_a UNION ALL SELECT * FROM default.part_b;
        INSERT INTO default.rm_feed_head VALUES('orders','one',1);
        INSERT INTO default.part_a VALUES('one',1,1,1,'["3","Yw=="]');""")
        config=dict(formatVersion=1,pipelineId='recover',nodeId='test',databases=['default'],sourceTables={'default':['orders']},
            source=dict(type='CLICKHOUSE',captureRouteId='APPEND_FEED',clusterId='fixture',topology='SINGLE',username='default',password='${CLICKHOUSE_PASSWORD}',jdbc=dict(url=f'http://127.0.0.1:{port}')),
            targets=[dict(product='POSTGRESQL',id='pg',username='postgres',password='${POSTGRES_PASSWORD}',
                      url=f'jdbc:postgresql://127.0.0.1:{pp}/postgres',metadataSchema='receipts',mappings={'default':'mirror'})],
            journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
        def rows():
            return target("SELECT id,convert_from(n,'UTF8') FROM mirror.orders ORDER BY id")
        def expect(p,expected):
            def check():
                if p.poll() is not None:
                    raise RuntimeError('worker stopped')
                return rows()==expected
            wait(check,35)
        with worker(jar,home,env,config) as p:
            expect(p,'1|a\n2|b\n3|c')
        passed()
        def head(epoch,n):
            ch(f"TRUNCATE TABLE default.rm_feed_head; INSERT INTO default.rm_feed_head VALUES('orders','{epoch}',{n})")
        ch("""INSERT INTO default.part_a VALUES
            ('one',2,1,2,'{"op":"U","before":["3","Yw=="],"after":["3","Y2hhbmdlZA=="]}');
        INSERT INTO default.part_b VALUES ('one',2,2,2,'{"op":"D","before":["2","Yg=="]}')""")
        head('one',2)
        with worker(jar,home,env,config) as p:
            expect(p,'1|a\n3|changed')
        passed()
        def reject():
            with worker(jar,home,env,config):
                wait(lambda:'PIPELINE_DIAGNOSTIC SOURCE_CONNECT SOURCE_LOG_GAP' in (home/'log').read_text(),30)
                if rows()!='1|a\n3|changed':
                    raise AssertionError('unexpected partial write')
            passed()
        with isolated_fault(home):
            head('other',2)
            reject()
        ch("""INSERT INTO default.part_a VALUES('one',3,1,2,'["7","eg=="]')""")
        head('one',3)
        reject()
        if sha(jar)!=digest:
            raise ValueError('artifact changed')
        case=dict(task='WS-84',script='ch_live.py',scope='two-part published feed to PostgreSQL 17.12',
                  variant=[],version=version,result='PASS',assertions=observed,
                  image=docker('inspect','-f','{{.Image}}',cid),
                  outputSha256=hashlib.sha256(('\n'.join(observed)+'\n').encode()).hexdigest())
        out.write_text(json.dumps(dict(formatVersion=3,artifactSha256=digest,releaseQualified=False,
                                       cases=[case]),indent=2)+'\n')


if __name__=='__main__':
    run(Path(sys.argv[1]).resolve(),Path(sys.argv[2]))
