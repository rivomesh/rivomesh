"""Same-product Worker cuts for vendor_logical.py's real disposable decoder plugins."""
import json,os,sys,tempfile
from pathlib import Path
from snapshot_cuts import exercise
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'recovery'))
from task_live import worker,wait

def verify(jar,old,code,route,driver,user,database,port,sql,env):
    if not __debug__: raise RuntimeError("assertions required")
    jar,old=Path(jar).resolve(),Path(old).resolve()
    def source(query):
        result=sql(query)
        result.check_returncode()
        return result.stdout.strip()
    source("CREATE DATABASE fddest")
    source("INSERT INTO public.test_log VALUES (1,'first')")
    plugin='decoderbufs' if code=='KINGBASE' else 'mppdb_decoding'
    source("SELECT pg_drop_replication_slot('fixture')")
    source(f"SELECT * FROM pg_create_logical_replication_slot('fixture','{plugin}')")
    prefix=f'jdbc:{driver}://127.0.0.1:{port}/'
    login=dict(username=user,password='${DB_PASSWORD}')
    env=env|dict(JAVA_TOOL_OPTIONS='-Drivomesh.logical.slot_test.slot=fixture')
    with tempfile.TemporaryDirectory() as tmp:
        home=Path(tmp)
        config=dict(formatVersion=1,pipelineId='slot_test',nodeId='test',databases=['public'],sourceTables={'public':['test_log']},
            source=dict(type=code,clusterId='slot_test',topology='SINGLE',database=database,
                        jdbc=dict(url=prefix+database),captureRouteId=route,**login),
            targets=[dict(product=code,id='dst',url=prefix+'fddest',metadataSchema='receipts',mappings={'public':'mirror'},
                          syncMode='SNAPSHOT_AND_INCREMENTAL',**login)],
            journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
        task=home/'task.json'
        task.write_text(json.dumps(config))
        exercise(jar,task,env=env,cwd=home)
        def target(query):
            return source('\\c fddest\n'+query)
        for artifact,action,expected,seq in [
            (jar,"BEGIN;INSERT INTO public.test_log VALUES(99,'rollback');ROLLBACK;INSERT INTO public.test_log VALUES(2,'next')",'1:first,2:next',1),
            (old,"UPDATE public.test_log SET note='changed' WHERE id=1;DELETE FROM public.test_log WHERE id=2",'1:changed',3),
            (jar,"UPDATE public.test_log SET note='again' WHERE id=1",'1:again',4)]:
            source(action)
            with worker(artifact,home,env,config) as proc:
                def ready():
                    if proc.poll() is not None:raise RuntimeError("Worker exited")
                    return target("SELECT string_agg(id::text||':'||note,',' ORDER BY id) FROM mirror.test_log").splitlines()[-1:]==[expected]
                wait(ready,75)
                receipt=target("SELECT stream_seq FROM receipts.rm_sink_job WHERE subscription_id='dst'").splitlines()[-1]
                assert int(receipt)==seq, (receipt,seq)
                print('PASS',route,expected,'receipt',receipt,flush=True)
