"""Replay actual libobcdc events from the isolated test tenant into a separate database."""
import hashlib,json,os,re,subprocess,sys,tempfile
from pathlib import Path
from snapshot_cuts import exercise
tests=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(tests/'fixtures/workspace'),str(tests/'recovery')]
from oceanbase import isolated_tenant
from oceanbase_cdc import verify
from task_live import worker,wait
from nosql import docker
from ob_live import RPM

def run(jar,old,rpm,sdk):
    if not __debug__: raise RuntimeError("assertions required")
    with rpm.open('rb') as stream:
        assert hashlib.file_digest(stream,'sha256').hexdigest()==RPM
    with tempfile.TemporaryDirectory() as tmp:
        home=Path(tmp).resolve()
        subprocess.run(['bsdtar','-xf',rpm,'-C',home],check=True)
        os.environ.update(OB_TEMP_STORE='1',OB_FOLLOW='1',OB_RUNTIME_CP=str(jar),OB_CDC_SDK=str(sdk))
        os.environ.pop('OB_TASK_OUT',None)
        with isolated_tenant(home/'home/admin/oceanbase',sdk,local_image_id='sha256:8e9c9b91bff288ca574ed414c047356744a645c0a2f149c711c18faebf5ef4ae') as (cid,sql,_,root):
            typed=os.getenv('FD_OB_TYPED')=='1'
            verify(cid,sql,typed=typed)
            import secrets
            reader='Rt8@'+secrets.token_hex(12)
            sql(f"CREATE USER fdreader IDENTIFIED BY '{reader}'; GRANT SELECT ON grid.* TO fdreader")
            raw=docker('exec',cid,'cat','/tmp/resumed/events').splitlines()
            frames=[re.sub(r'^(EVENT [67] [0-9]+ [0-9]+)(?: +(?:- *)?){0,2}$',r'\1',s)
                    for s in raw if s.startswith('EVENT ') and s.split()[1] not in ('4','8')]
            assert len(frames)==17
            sql('ALTER SYSTEM SET enable_lock_priority=TRUE')
            wait(lambda:sql("SELECT LOWER(VALUE) FROM oceanbase.GV$OB_PARAMETERS WHERE NAME='enable_lock_priority'")=='true')
            port=docker('port',cid,'2881').split(':')[-1]
            url=f'jdbc:mysql://127.0.0.1:{port}/'
            values=dict(tenant='test',tenantId=sql('SELECT effective_tenant_id()'),serverUuid=sql('SELECT @@server_uuid'),directory=home,epoch='isolated')
            env=os.environ|dict(FD_ROOT=root,FD_READER=reader,JAVA_TOOL_OPTIONS=' '.join(f'-Drivomesh.obcdc.sample.{k}={v}' for k,v in values.items()))
            login=dict(username='root@test',password='${FD_ROOT}')
            config=dict(formatVersion=1,pipelineId='obtest',nodeId='test',databases=['grid'],sourceTables={'grid':['events']},
                source=dict(type='OCEANBASE',captureRouteId='OBCDC_V1',clusterId='sample',topology='SINGLE',database='grid',
                            expectedVersion='4.4',jdbc=dict(url=url+'grid?sslMode=DISABLED'),username='fdreader@test',password='${FD_READER}'),
                targets=[dict(product='OCEANBASE',id='dst',url=url+'?sslMode=DISABLED',metadataSchema='receipts',
                              nativeTypeProfile='mysql-variant-v1',mappings=dict(grid='mirror'),**login)],
                journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
            task=home/'task.json'
            task.write_text(json.dumps(config))
            receipts=[]
            stages=[(4,jar,'1:first,15:second'),(11,old,'1:changed,5:end'),(17,jar,'1:changed')]
            select="SELECT GROUP_CONCAT(CONCAT(id,':',note) ORDER BY id) FROM mirror.events"
            if typed:
                stages=[(4,jar,'1::9999999999.99,15:NULL:NULL'),(11,old,'1:NULL:-0.01,5:E4B8ADE69687:1.20'),(17,jar,'1:NULL:-0.01')]
                select=("SELECT GROUP_CONCAT(CONCAT(id,':',IFNULL(HEX(note),'NULL'),':',IFNULL(CAST(amount AS CHAR),'NULL')) "
                        "ORDER BY id) FROM mirror.events")
                assert sql(select.replace('mirror.events','grid.events'))==stages[-1][2]
            for i,(end,artifact,expected) in enumerate(stages):
                with (home/'events').open('a') as f:
                    f.write('\n'.join(frames[[0,4,11][i]:end])+'\n')
                if not i:exercise(jar,task,env=env,cwd=home)
                with worker(artifact,home,env,config) as proc:
                    def ready():
                        if proc.poll() is not None:
                            raise RuntimeError("Worker exited before target readback")
                        return sql(select)==expected
                    wait(ready,60)
                    print('PASS independent readback',expected,flush=True)
                    receipt=sql("SELECT generation,stream_seq FROM receipts.rm_sink_job WHERE subscription_id='dst'").split()
                    assert len(receipt)==2 and (not receipts or (receipt[0]==receipts[-1][0] and int(receipt[1])==int(receipts[-1][1])+2))
                    receipts.append(receipt)
                    print('PASS stable generation and receipt',receipt[1],flush=True)
if __name__=='__main__':run(*map(lambda p:Path(p).resolve(),sys.argv[1:]))
