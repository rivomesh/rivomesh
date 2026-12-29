"""Same-product ClickHouse snapshot cuts and independent reads from the business view."""
import json,os,sys,tempfile,secrets
from pathlib import Path
from snapshot_cuts import exercise
tests=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(tests/'fixtures/workspace'),str(tests/'recovery')]
from nosql import instance,docker
from task_live import worker,wait

def run(jar):
    env=os.environ|dict(CLICKHOUSE_PASSWORD=secrets.token_hex(20))
    with tempfile.TemporaryDirectory() as tmp,instance('clickhouse/clickhouse-server:25.8.33.6',8123,options=('-e','CLICKHOUSE_PASSWORD','--cpus=2','--memory=1800m'),env=env) as (cid,port):
        home=Path(tmp)
        def ch(query):
            return docker('exec','-i',cid,'sh','-c','clickhouse-client --password "$CLICKHOUSE_PASSWORD" --multiquery',data=query)
        wait(lambda:ch("SELECT version()")=="25.8.33.6")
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
            targets=[dict(product='CLICKHOUSE',id='dst',username='default',password='${CLICKHOUSE_PASSWORD}',
                          url=f'http://127.0.0.1:{port}',metadataSchema='receipts',mappings={'default':'mirror'})],
            journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
        task=home/'task.json'
        task.write_text(json.dumps(config))
        exercise(jar,task,env=env,cwd=home)
        def rows():
            return ch("SELECT concat(toString(id),'|',n) FROM mirror.orders ORDER BY id")
        def expect(p,expected):
            def check():
                if p.poll() is not None:
                    raise RuntimeError('worker stopped')
                return rows()==expected
            wait(check,35)
        with worker(jar,home,env,config) as p:
            expect(p,'1|a\n2|b\n3|c')
        print("PASS ClickHouse independent readback",rows().splitlines())
        def head(epoch,n):
            ch(f"TRUNCATE TABLE default.rm_feed_head; INSERT INTO default.rm_feed_head VALUES('orders','{epoch}',{n})")
        ch("""INSERT INTO default.part_a VALUES
            ('one',2,1,2,'{"op":"U","before":["3","Yw=="],"after":["3","Y2hhbmdlZA=="]}');
        INSERT INTO default.part_b VALUES ('one',2,2,2,'{"op":"D","before":["2","Yg=="]}')""")
        head('one',2)
        with worker(jar,home,env,config) as p:
            expect(p,'1|a\n3|changed')
        print("PASS ClickHouse independent readback",rows().splitlines())

if __name__=='__main__':
    run(Path(sys.argv[1]).resolve())
