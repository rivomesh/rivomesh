"""C3 and two-way Worker compatibility on disposable same-product instances only."""
from pathlib import Path
import json, os, secrets, sys, tempfile
from contextlib import contextmanager
from snapshot_cuts import exercise

tests=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(tests/'fixtures/workspace'),str(tests/'recovery')]
from nosql import instance,docker
from oceanbase import isolated_tenant
from task_live import worker,wait

@contextmanager
def server(product,jar):
    pw=secrets.token_hex(16)
    if product in ('KINGBASE','GBASE_8C'):
        from sink_live import service
        import subprocess
        pw='Grid@8'+pw[:16]
        with service(product,pw) as (login,image), tempfile.TemporaryDirectory() as classes:
            print(image,flush=True)
            subprocess.run(['javac','-d',classes,Path(__file__).with_name('FixtureSql.java')],check=True)
            target=login[0].rsplit('/',1)[0]+'/fddest'
            def sql(query):
                url=target if 'mirror.' in query or 'receipts.' in query else login[0]
                return subprocess.check_output(['java','-cp',classes+os.pathsep+str(jar),'FixtureSql',url,*login[1:]],
                    env=os.environ|dict(FD_DB_PASSWORD=pw),text=True,input=query,timeout=30).strip()
            print(sql('SELECT version()'),flush=True)
            sql('CREATE DATABASE fddest')
            sql('CREATE SCHEMA grid')
            yield login[0],login[1],pw,sql
    elif product in ('CLOUDBERRY','GREENPLUM'):
        from mpp_fixture import cluster
        with cluster(product,pw) as (cid,port,_,_):
            def sql(q,database='postgres'):
                cmd='psql -XqAt -v ON_ERROR_STOP=1 -d '+database
                args=(['su','-','gpadmin','-c',cmd] if product=='GREENPLUM' else
                      ['bash','-ec','source /usr/cloudberry-db/cloudberry-env.sh; source ./gpdemo-env.sh; '+cmd])
                return docker('exec','-i',cid,*args,data=q+';')
            sql("CREATE DATABASE fddest")
            sql("CREATE SCHEMA grid")
            yield port,'gpadmin',pw,sql
    elif product=='OCEANBASE':
        with isolated_tenant(local_image_id="sha256:8e9c9b91bff288ca574ed414c047356744a645c0a2f149c711c18faebf5ef4ae") as (cid,sql,_,root):
            yield docker('port',cid,'2881').split(':')[-1],'root@test',root,sql
    elif product=='TIDB':
        with instance("pingcap/tidb:v8.5.4",4000,"--store=unistore","--path=/tmp/tidb") as (cid,port):
            def sql(q):
                return docker('run','--rm','--pull=never','--network','container:'+cid,'mysql:8.4','mysql','-BN','-uroot','-h127.0.0.1','-P4000','-e',q)
            wait(lambda:sql('SELECT 1')=='1')
            sql("CREATE DATABASE grid; CREATE USER 'reader'@'%' IDENTIFIED BY '"+pw+"'; GRANT ALL ON *.* TO 'reader'@'%'")
            yield port,'reader',pw,sql
    elif product=='MARIADB':
        with instance('mariadb:11.4',3306,options=('-e','MARIADB_ROOT_PASSWORD'),env=os.environ|dict(MARIADB_ROOT_PASSWORD=pw)) as (cid,port):
            def sql(q):
                return docker('exec','-i',cid,'sh','-c','MYSQL_PWD="$MARIADB_ROOT_PASSWORD" mariadb -h127.0.0.1 -uroot -NB',data=q+';')
            wait(lambda:sql('SELECT 1')=='1')
            sql('CREATE DATABASE grid')
            yield port,'root',pw,sql
    else:
        raise ValueError(product)

def test(jar,old,product):
    if jar.samefile(old):
        raise ValueError("separate baseline required")
    with tempfile.TemporaryDirectory() as tmp,server(product,jar) as (port,user,password,sql):
        home=Path(tmp)
        env=os.environ|dict(FD_DB_PASSWORD=password)
        url='jdbc:mysql://127.0.0.1:'+str(port)+'/'
        opts='?useSSL=false' if product=='MARIADB' else '?sslMode=DISABLED&allowPublicKeyRetrieval=true'
        login=dict(username=user,password='${FD_DB_PASSWORD}')
        config=dict(formatVersion=1,pipelineId='outbox',nodeId='test',databases=['grid'],sourceTables={'grid':['orders']},
            source=dict(type=product,clusterId='fixture',topology='SINGLE',database='grid',jdbc=dict(url=url+'grid'+opts),
                        captureRouteId='TRANSACTIONAL_OUTBOX',**login),
            targets=[dict(product=product,id='dst',url=url+opts,metadataSchema='receipts',mappings={'grid':'mirror'},
                          nativeTypeProfile='mysql-variant-v1',**login)],
            journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,
            heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
        read=sql
        if product in ('CLOUDBERRY','GREENPLUM'):
            def read(q):
                return sql(q,'fddest')
            jdbc=f'jdbc:postgresql://127.0.0.1:{port}/postgres'
            config['source'].update(database='postgres',jdbc=dict(url=jdbc))
            config['targets'][0].update(url=jdbc.rsplit('/',1)[0]+'/fddest')
            del config['targets'][0]['nativeTypeProfile']
        if product in ('KINGBASE','GBASE_8C'):
            jdbc=port
            config['source'].update(database=jdbc.rsplit('/',1)[-1],jdbc=dict(url=jdbc))
            config['targets'][0].update(url=jdbc.rsplit('/',1)[0]+'/fddest')
            del config['targets'][0]['nativeTypeProfile']
        integer='BIGINT' if product=='TIDB' else 'INT'
        sql(f"""CREATE TABLE grid.orders(id {integer} PRIMARY KEY,n {integer} NOT NULL);
            CREATE TABLE grid.rm_cdc_head(table_name VARCHAR(64) PRIMARY KEY,epoch VARCHAR(64),last_seq BIGINT);
            CREATE TABLE grid.rm_cdc_orders(_rm_epoch VARCHAR(64),_rm_seq BIGINT,_rm_ordinal INT,
            _rm_side VARCHAR(2),_rm_count INT,id {integer},n {integer},PRIMARY KEY(_rm_epoch,_rm_seq,_rm_ordinal,_rm_side));
            INSERT INTO grid.orders VALUES(1,10); INSERT INTO grid.rm_cdc_head VALUES('orders','run',0)""")
        task=home/'task.json'
        task.write_text(json.dumps(config))
        exercise(jar,task,env=env,cwd=home)
        receipt=None
        current_only=os.getenv('FD_CURRENT_ONLY')=='1'
        for i,artifact in enumerate([jar,jar if current_only else old,jar],1):
            val=10+i
            sql(f"""BEGIN; UPDATE grid.rm_cdc_head SET last_seq={i};
                UPDATE grid.orders SET n={val} WHERE id=1;
                INSERT INTO grid.rm_cdc_orders VALUES('run',{i},1,'U0',1,1,{val-1}),('run',{i},1,'U1',1,1,{val}); COMMIT""")
            with worker(artifact,home,env,config) as p:
                def observed():
                    if p.poll() is not None:
                        raise RuntimeError("Worker exited")
                    return read("SELECT n FROM mirror.orders ORDER BY id")==str(val)
                wait(observed,50)
                current=read("SELECT CONCAT(fingerprint,':',generation,':',stream_seq) FROM receipts.rm_sink_job WHERE subscription_id='dst'")
                identity,seq=current.rsplit(':',1)
                assert identity and int(seq)==i and (receipt is None or identity==receipt),current
                receipt=identity
                print("PASS",product,"independent readback",val,"receipt",seq,flush=True)
        if current_only:
            print("RECOVERY",product,"candidate only; stable fingerprint and generation")
            return
        print("COMPAT",product,"candidate -> previous -> candidate; stable fingerprint and generation")
if __name__=='__main__':
    test(Path(sys.argv[1]).resolve(),Path(sys.argv[2]).resolve(),sys.argv[3])
