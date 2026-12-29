"""Crash/restart delivery from a compatible isolated source into MPP or Oscar."""
from contextlib import nullcontext
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
from mpp_fixture import cluster
from nosql import docker, instance


def run(jar, product, password, classes, markers, jdbc_target=None):
    secret = secrets.token_hex(24)
    target = cluster(product,password) if not jdbc_target else nullcontext((None,None,None,jdbc_target[1]))
    if jdbc_target:
        source=instance('mysql:8.4',3306,'--server-id=1234','--log-bin=fixture-bin','--binlog-format=ROW',
                        '--binlog-row-image=FULL','--gtid-mode=ON','--enforce-gtid-consistency=ON',
                        options=('-e','MYSQL_ROOT_PASSWORD','-e','MYSQL_ROOT_HOST','-e','MYSQL_DATABASE'),
                        env=os.environ|dict(MYSQL_ROOT_PASSWORD=secret,MYSQL_ROOT_HOST='%',MYSQL_DATABASE='sales'))
    else:
        source=instance('postgres:17.12',5432,'-c','wal_level=logical',options=('-e','POSTGRES_PASSWORD'),
                        env=os.environ|dict(POSTGRES_PASSWORD=secret))
    with target as (cid,port,version,image), tempfile.TemporaryDirectory() as home, source as (db,pp):
        def sql(statement):
            if jdbc_target:
                return docker('exec','-i',db,'sh','-c','MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -h127.0.0.1 -uroot -NB sales',data=statement+';')
            return docker('exec',db,'psql','-v','ON_ERROR_STOP=1','-U','postgres','-XAtc',statement)

        cp=str(jar)
        env=os.environ|dict(OUTBOX_PASSWORD=password)
        if jdbc_target:
            url,image,cp,driver_hash,user,driver,scope=jdbc_target
            command=['java','-cp',classes+os.pathsep+cp,'JdbcSinkReadback',url,user,driver]
            for _ in range(180):
                try:
                    version=subprocess.check_output(command,env=env,text=True,stderr=subprocess.DEVNULL,timeout=15).strip()
                    break
                except subprocess.CalledProcessError:
                    time.sleep(.6)
            else:
                raise TimeoutError(product+' startup')
        else:
            url=f'jdbc:postgresql://127.0.0.1:{port}/postgres'
        if not jdbc_target: user='gpadmin'

        schema = 'rm'+secrets.token_hex(6) if product=='IBM_DB2' else 'recovery'
        metadata = schema+'_meta' if product=='IBM_DB2' else 'sync_meta'
        def read():
            if jdbc_target:
                data=subprocess.check_output(command+['rows',schema],env=env,text=True,stderr=subprocess.DEVNULL,timeout=15)
                return data.strip()
            cmd = "psql -v ON_ERROR_STOP=1 -XAt -d postgres -c 'select * from recovery.orders order by id'"
            args = (['su','-','gpadmin','-c',cmd] if product=='GREENPLUM' else
                    ['bash','-ec','source /usr/cloudberry-db/cloudberry-env.sh; source ./gpdemo-env.sh; '+cmd])
            return docker('exec',cid,*args)

        for _ in range(120):
            try:
                if jdbc_target:
                    if sql('SELECT 1')!='1':
                        continue
                else:
                    docker('exec',db,'pg_isready','-h','127.0.0.1','-U','postgres')
                break
            except subprocess.CalledProcessError:
                time.sleep(.5)
        else:
            raise TimeoutError('source startup')
        if jdbc_target:
            actual=sql('SELECT version()').removesuffix('-log')
            if actual!='8.4.13':
                raise ValueError(actual)
            sql('CREATE TABLE sales.orders(id integer primary key,n integer not null); INSERT INTO sales.orders VALUES(1,10)')
            capture=dict(type='MYSQL',clusterId='fixture',username='root',password=secret,serverId=50121,
                         host='127.0.0.1',port=int(pp),expectedVersion=actual)
        else:
            sql("""CREATE SCHEMA sales; CREATE TABLE sales.orders(id integer primary key,n integer not null);
                   ALTER TABLE sales.orders REPLICA IDENTITY FULL;
                   INSERT INTO sales.orders VALUES(1,10);
                   CREATE PUBLICATION rm_test FOR TABLE sales.orders""")
            capture=dict(type='POSTGRESQL',clusterId='pg-example',topology='SINGLE',database='postgres',
                         username='postgres',password=secret,expectedVersion='17',
                         postgresql=dict(url=f'jdbc:postgresql://127.0.0.1:{pp}/postgres',
                                         publication='rm_test',slotPrefix='rm_test'))
        config=dict(formatVersion=1,nodeId='isolation',pipelineId='sink-restart',databases=['sales'],source=capture,
                    targets=[dict(id='target',product=product,url=url,username=user,password=password,
                                  syncMode='SNAPSHOT_AND_INCREMENTAL',mappings=dict(sales=schema),metadataSchema=metadata)],
                    journal=dict(mode='LOCAL',path=str(Path(home)/'local')),pollIntervalMillis=150,
                    retryDelayMillis=300,leaseMillis=5000,heartbeatMillis=300)
        (Path(home)/'task.json').write_text(json.dumps(config))
        log=Path(home)/'worker.log'

        def await_rows(worker, expected):
            end=time.monotonic()+85
            while worker.poll() is None and time.monotonic()<end:
                try:
                    if read()==expected:
                        return
                except subprocess.CalledProcessError:
                    pass
                time.sleep(.5)
            raise RuntimeError(log.read_text()[-1400:].replace(secret,'***').replace(password,'***'))

        for first in (True,False):
            with log.open('w') as stream:
                worker=subprocess.Popen(['java','-cp',cp,'io.github.rivomesh.Main','run','task.json'],cwd=home,stdout=stream,stderr=subprocess.STDOUT)
                try:
                    if first:
                        await_rows(worker,'1|10')
                        sql('INSERT INTO sales.orders VALUES(2,20)')
                        await_rows(worker,'1|10\n2|20')
                    else:
                        await_rows(worker,'1|11')
                finally:
                    worker.kill()
                    worker.wait(timeout=10)
            if first:
                sql('BEGIN; UPDATE sales.orders SET n=11 WHERE id=1; DELETE FROM sales.orders WHERE id=2; COMMIT')
        output=subprocess.check_output(['java','-cp',classes+os.pathsep+cp,'JdbcDeliveryProbe',
                                        product,url,user],env=os.environ|dict(OUTBOX_PASSWORD=password),timeout=120)
        if markers[1].encode() not in output.splitlines():
            raise ValueError('missing JDBC replay probe')
        return dict(task='WS-90',script='sink_live.py',variant=[product],scope=scope if jdbc_target else 'PostgreSQL 17.12 to two primaries',
                    result='PASS',assertions=markers,version=version,image=image,driverSha256=driver_hash if jdbc_target else 'bundled',
                    outputSha256=hashlib.sha256(output).hexdigest())
