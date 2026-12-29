"""Native logical replication between separate PG-mode databases on disposable openGauss."""
import json
import os
from pathlib import Path
import secrets
import sys
import tempfile

from vendor import docker, instance, sha, wait
from snapshot_cuts import exercise
from task_live import worker


def run(jar, old):
    if not __debug__ or sha(jar) == sha(old):
        raise ValueError('assertions and distinct packages required')
    pw = 'Grid@8'+secrets.token_hex(9)
    env = os.environ | dict(GS_PASSWORD=pw)
    opts = ('--memory=3g','--shm-size=512m','-e','GS_PASSWORD','-e','GS_HOST_AUTH_METHOD=sha256',
            '-e','OTHER_PG_CONF=wal_level = logical\nenable_subscription = on')
    print(sha(jar), sha(old))
    with instance('opengauss/opengauss-server:latest',5432,options=opts,env=env) as (cid,port), tempfile.TemporaryDirectory() as tmp:
        home = Path(tmp)
        print(docker('inspect','-f','{{.Image}}',cid))
        def query(sql, database='capture_db'):
            return docker('exec','-i',cid,'su','-','omm','-c',
                          'gsql -XqAt -v ON_ERROR_STOP=1 -d '+database,data=sql+';')
        wait(lambda: docker('exec',cid,'cat','/proc/1/comm')=='gaussdb' and query('SELECT 1','postgres')=='1',200)
        print(query('SELECT version()', 'postgres'))
        docker('exec','--user','omm',cid,'sh','-c',
               'echo "host replication capture 0.0.0.0/0 sha256" >> /var/lib/opengauss/data/pg_hba.conf'
               ' && LD_LIBRARY_PATH=/usr/local/opengauss/lib /usr/local/opengauss/bin/gs_ctl reload -D /var/lib/opengauss/data')
        query("CREATE DATABASE capture_db DBCOMPATIBILITY 'PG'",'postgres')
        query(f"CREATE USER capture WITH REPLICATION PASSWORD '{pw}'")
        query(f"CREATE USER writer PASSWORD '{pw}'")
        query("CREATE DATABASE landing_db OWNER writer DBCOMPATIBILITY 'PG'")
        query("""CREATE SCHEMA sales;
            CREATE TABLE sales.orders(id bigint PRIMARY KEY, note text);
            INSERT INTO sales.orders VALUES(1,'base');
            ALTER TABLE sales.orders REPLICA IDENTITY FULL;
            CREATE PUBLICATION rm_sales FOR TABLE sales.orders;
            GRANT USAGE ON SCHEMA sales TO capture;
            GRANT SELECT ON sales.orders TO capture""")
        url=f'jdbc:postgresql://127.0.0.1:{port}/'
        config=dict(formatVersion=1,pipelineId='gauss',nodeId='test',databases=['sales'],
            sourceTables={'sales':['orders']},leaseMillis=6000,heartbeatMillis=500,pollIntervalMillis=100,retryDelayMillis=300,
            source=dict(type='OPENGAUSS',clusterId='fixture-primary',database='capture_db',
                        username='capture',password='${GS_PASSWORD}',expectedVersion='7.0.0-RC3',
                        postgresql=dict(url=url+'capture_db?sslmode=disable',publication='rm_sales',slotPrefix='rm_sales')),
            journal=dict(mode='LOCAL',path=str(home/'journal')),
            targets=[dict(id='dst',product='OPENGAUSS',mappings=dict(sales='replica'),metadataSchema='sync_meta',
                          username='writer',password='${GS_PASSWORD}',url=url+'landing_db?sslmode=disable')])
        task=home/'task.json'
        task.write_text(json.dumps(config))
        exercise(jar,task,env=env,cwd=home)
        def target(sql):
            return query(sql,'landing_db')
        slot = query("SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE 'rm_sales_%'")
        assert slot and '\n' not in slot
        for artifact, action, expected, seq in [
            (jar,"BEGIN; INSERT INTO sales.orders VALUES(9,'discard'); ROLLBACK; INSERT INTO sales.orders VALUES(2,'live')",'1:base\n2:live',1),
            (old,"UPDATE sales.orders SET note='changed' WHERE id=1; DELETE FROM sales.orders WHERE id=2",'1:changed',3),
            (jar,"INSERT INTO sales.orders VALUES(3,'next')",'1:changed\n3:next',4)]:
            query(action)
            with worker(artifact,home,env,config) as proc:
                def ready():
                    if proc.poll() is not None:
                        raise RuntimeError('Worker exited')
                    return target("SELECT id::text||':'||note FROM replica.orders ORDER BY id")==expected
                wait(ready,60)
                assert target("SELECT stream_seq FROM sync_meta.rm_sink_job WHERE subscription_id='dst'")==str(seq)
                assert query("SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE 'rm_sales_%'")==slot
                print('PASS openGauss',expected.replace('\n',','),'receipt',seq,flush=True)


if __name__=='__main__':
    run(*[Path(x).resolve() for x in sys.argv[1:]])
