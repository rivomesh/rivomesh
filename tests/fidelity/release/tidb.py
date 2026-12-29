"""FD-09 same-product TiCDC cuts in ticdc_lab's temporary cluster."""
import json,os,subprocess,sys,tempfile
from pathlib import Path
from snapshot_cuts import exercise
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'recovery'))
from task_live import worker,wait

def verify(jar,old,probe,addr,lab,typed):
    url=f'jdbc:mysql://{addr}/fixture?useSSL=false'
    def change(action):
        subprocess.run([*probe,url,action],check=True,timeout=100)
    change('ready')
    env=os.environ|dict(JAVA_TOOL_OPTIONS=' '.join(a for a in probe if a.startswith('-Drivomesh.ticdc.')))
    def sql(query):
        cid=lab('ps','-q','tidb')
        return subprocess.check_output(['docker','run','--rm','--pull=never','--network','container:'+cid,
            'mysql:8.4','mysql','-h127.0.0.1','-P4000','-uroot','-BN','-e',query],text=True,timeout=25).strip()
    with tempfile.TemporaryDirectory() as tmp:
        home=Path(tmp)
        config=dict(formatVersion=1,pipelineId='recover',nodeId='test',databases=['fixture'],sourceTables={'fixture':['orders']},
            source=dict(type='TIDB',clusterId='sample',username='root',password='',topology='SINGLE',
                        database='fixture',jdbc=dict(url=url),captureRouteId='TICDC_OPEN_V1'),
            targets=[dict(product='TIDB',id='dst',username='root',password='',nativeTypeProfile='mysql-variant-v1',
                    url=f'jdbc:mysql://{addr}/?sslMode=DISABLED',metadataSchema='receipts',mappings=dict(fixture='mirror'))],
            journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
        task=home/'task.json'
        task.write_text(json.dumps(config))
        exercise(jar,task,cwd=home,env=env)
        if typed:
            def rows():
                return sql("SELECT id,b+0,HEX(rawval),dt FROM mirror.orders ORDER BY id")
            initial="1\t5\t00FF\t2026-12-29 00:00:00.000009\n3\tNULL\tNULL\tNULL"
            with worker(jar,home,env,config):
                wait(lambda:rows()==initial)
                sql("""BEGIN;INSERT INTO fixture.orders VALUES(99,NULL,NULL,NULL);ROLLBACK;
                     INSERT INTO fixture.orders VALUES(18446744073709551615,7,X'ff0041','2026-12-29 00:00:00.123456')""")
                wait(lambda:rows()==initial+"\n18446744073709551615\t7\tFF0041\t2026-12-29 00:00:00.123456")
                print("PASS TiCDC UINT64_MAX BIT VARBINARY DATETIME(6) null rollback",flush=True)
            sql("UPDATE fixture.orders SET b=3,rawval=X'ff0000' WHERE id=1; DELETE FROM fixture.orders WHERE id>1")
            with worker(old,home,env,config):
                wait(lambda:rows()=="1\t3\tFF0000\t2026-12-29 00:00:00.000009")
            with worker(jar,home,env,config):
                sql("UPDATE fixture.orders SET b=7 WHERE id=1")
                wait(lambda:rows()=="1\t7\tFF0000\t2026-12-29 00:00:00.000009")
                print("PASS TiCDC typed offline update delete and resumed candidate update",flush=True)
            return
        def rows():return sql('SELECT id,note FROM mirror.orders ORDER BY id')
        with worker(jar,home,env,config):
            wait(lambda:rows()=='1\tbase')
            change('insert')
            wait(lambda:rows()=='1\tbase\n2\tlive')
            print('PASS snapshot and committed insert excluding rollback',flush=True)
        change('offline')
        with worker(old,home,env,config):
            wait(lambda:rows()=='1\tupdated')
            print('PASS previous version update and delete',flush=True)
        with worker(jar,home,env,config):
            wait(lambda:'stream_seq' in sql('SHOW COLUMNS FROM receipts.rm_sink_job'))
            assert rows()=='1\tupdated'
        change('expire')
        with worker(jar,home,env,config):
            wait(lambda:'TICDC_BOUNDARY' in (home/'log').read_text(),45)
            assert rows()=='1\tupdated'
            print('PASS expired offset refused')
