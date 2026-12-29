"""Crash/restart a packaged worker against disposable services from outbox-recovery.sh."""
import json
import os
from pathlib import Path
import subprocess as sp
import sys
import time

jar, port, container, *mpp = sys.argv[1:]
if mpp:
    product, source_container = mpp
    if product not in ('CLOUDBERRY','GREENPLUM'):
        raise ValueError(product)
home = Path(os.environ['RIVOMESH_TEST_OUTBOX_STORE'])
url = f'jdbc:h2:tcp://127.0.0.1:{int(port)}/task'
password = os.environ['OUTBOX_PASSWORD']
task = dict(formatVersion=1, nodeId='isolation', pipelineId='outbox-restart',
            source=dict(type='H2_DATABASE', clusterId='source',
                        database='TASK', topology='SINGLE', jdbc=dict(url=url), username='sa', password=password),
            databases=['PUBLIC'], sourceTables={'PUBLIC':['ORDERS']},
            journal=dict(mode='LOCAL', path=str(home/'local')),
            targets=[dict(id='target', product='POSTGRESQL', metadataSchema='sync_meta',
                          url='jdbc:postgresql://127.0.0.1:'+os.environ['RIVOMESH_FIXTURE_PG_PORT']+'/postgres',
                          username='postgres', password=os.environ['RIVOMESH_FIXTURE_PG_PASSWORD'],
                          syncMode='SNAPSHOT_AND_INCREMENTAL', mappings={'PUBLIC':'recovery'})])
if mpp:
    task['source'].update(type=product, database='postgres', username='gpadmin',
                          jdbc=dict(url=f'jdbc:postgresql://127.0.0.1:{int(port)}/postgres'))
    task.update(databases=['public'],sourceTables={'public':['orders']})
    task['targets'][0]['mappings']={'public':'recovery'}
config = home/'task.json'
config.touch(mode=0o600)
config.write_text(json.dumps(task))

def sql(statement):
    if mpp:
        command='psql -XqAt -v ON_ERROR_STOP=1 -d postgres'
        args=(['su','-','gpadmin','-c',command] if product=='GREENPLUM' else
              ['bash','-ec','source /usr/cloudberry-db/cloudberry-env.sh; source ./gpdemo-env.sh; '+command])
        statement=statement.replace('SET AUTOCOMMIT FALSE;', 'BEGIN;').replace('"rm_cdc_ORDERS"', 'rm_cdc_orders').replace("'ORDERS'", "'orders'")
        sp.run(['docker','exec','-i',source_container,*args],input=statement+';',text=True,check=True,timeout=30)
        return
    result=sp.run(['java','-cp',jar,'org.h2.tools.Shell','-url',url,'-user','sa','-password',password,
                   '-sql',statement],capture_output=True,text=True,timeout=20)
    if result.returncode or 'Error:' in result.stdout:
        raise RuntimeError(result.stdout[:240])

trigger = not mpp and os.environ.get("RIVOMESH_TEST_TRIGGER_CP")
if trigger:
    sql("CREATE TABLE ORDERS(id BIGINT PRIMARY KEY,n BIGINT NOT NULL); INSERT INTO orders VALUES(1,10)")
    sp.run(["java", "-cp", trigger, "io.github.rivomesh.h2.capture.H2Capture", url, "sa", "ORDERS"],
           check=True, env=os.environ | {"H2_PASSWORD":password})
else:
    sql("""CREATE TABLE ORDERS(id BIGINT PRIMARY KEY,n BIGINT NOT NULL);
CREATE TABLE rm_cdc_head(table_name VARCHAR(64) PRIMARY KEY,epoch VARCHAR(64),last_seq BIGINT);
CREATE TABLE "rm_cdc_ORDERS"(_rm_epoch VARCHAR(64),_rm_seq BIGINT,_rm_ordinal INT,
_rm_side VARCHAR(2),_rm_count INT,id BIGINT,n BIGINT,PRIMARY KEY(_rm_epoch,_rm_seq,_rm_ordinal,_rm_side));
INSERT INTO orders VALUES(1,10); INSERT INTO rm_cdc_head VALUES('ORDERS','run',0)""")

def target_sql(statement):
    return sp.check_output(['docker','exec',container,'psql','-U','postgres','-v','ON_ERROR_STOP=1',
                            '-Atc',statement],text=True,timeout=10).strip()

table='recovery.orders' if mpp else 'recovery."ORDERS"'
def readback():
    return sp.run(['docker','exec',container,'psql','-U','postgres','-Atc',
                   'select * from '+table+' order by 1'],capture_output=True,text=True,timeout=10)

def await_rows(worker, expected):
    for _ in range(180):
        if worker.poll() is not None:
            break
        rows=readback()
        if not rows.returncode and rows.stdout.strip()==expected:
            return
        time.sleep(.4)
    raise RuntimeError('Worker did not deliver expected rows')

def run(first):
    with (home/'worker.log').open('w') as log:
        worker=sp.Popen(['java','-jar',jar,'run',config],stdout=log,stderr=sp.STDOUT)
        try:
            if first:
                await_rows(worker,'1|10')
                target_sql("SELECT pg_create_logical_replication_slot('observed','test_decoding')")
                if trigger:
                    sql("SET AUTOCOMMIT FALSE; INSERT INTO orders VALUES(999,999); ROLLBACK; INSERT INTO orders VALUES(2,20); COMMIT")
                else:
                    sql("""SET AUTOCOMMIT FALSE; UPDATE rm_cdc_head SET last_seq=1;
INSERT INTO orders VALUES(2,20); INSERT INTO "rm_cdc_ORDERS" VALUES('run',1,1,'I',1,2,20); COMMIT""")
                await_rows(worker,'1|10\n2|20')
            else:
                await_rows(worker,'1|11')
        except Exception:
            print((home/'worker.log').read_text()[-1200:].replace(password,'***').replace(os.environ['RIVOMESH_FIXTURE_PG_PASSWORD'],'***'))
            raise
        finally:
            worker.kill()
            worker.wait(timeout=10)

run(True)
if trigger:
    sql("SET AUTOCOMMIT FALSE; UPDATE orders SET n=11 WHERE id=1; DELETE FROM orders WHERE id=2; COMMIT")
else:
    sql("""SET AUTOCOMMIT FALSE; UPDATE rm_cdc_head SET last_seq=2; UPDATE orders SET n=11 WHERE id=1;
DELETE FROM orders WHERE id=2;
INSERT INTO "rm_cdc_ORDERS" VALUES('run',2,1,'U0',2,1,10),('run',2,1,'U1',2,1,11),('run',2,2,'D',2,2,20); COMMIT""")
run(False)
events = target_sql("SELECT data FROM pg_logical_slot_get_changes('observed',NULL,NULL)")
operations = [line.split(': ')[1] for line in events.splitlines() if line.startswith('table '+table+': ')]
if operations != ['INSERT','UPDATE','DELETE']:
    raise AssertionError(f"Unexpected committed operations {operations}")
print('PASS PostgreSQL WAL confirms one insert, update and delete')
if not (home/'local'/'rivomesh.mv.db').is_file():
    raise AssertionError("missing persistent local journal")
print('PASS packaged local journal task crash, restart and target readback')
