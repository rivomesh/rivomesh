"""Run disposable native row-log tasks through the packaged worker and a PostgreSQL mirror."""
import json
import hashlib
import os
import secrets
import sys
import tempfile
from task_live import wait,worker,isolated_fault
from pathlib import Path

from release import sha
from sink_live import MYSQL, instance, docker


VERSIONS={'MYSQL':'8.4.13','MYSQL57':'5.7.44','PERCONA_SERVER':'8.4.13-13','MARIADB':'11.4.13'}


ROTATION = 'PASS MariaDB checkpoint and row events across rotation'
OFFLINE_ROTATION = 'PASS MariaDB stored checkpoint resumes across offline rotations and rollback'


def markers(profile):
    return [f'PASS {profile} {phase}' for phase in (
        'snapshot insert rollback readback','offline transaction replay update delete restart',
        'identity rejected','purged log rejected')]


def run(jar, profile, output):
    if output.exists():
        raise ValueError('fresh report required')
    product='MYSQL' if profile=='MYSQL57' else profile
    digest=sha(jar)
    secret=secrets.token_hex(18)
    maria=product=='MARIADB'
    image='mysql:5.7' if profile=='MYSQL57' else MYSQL[product]
    env=os.environ|dict(MYSQL_ROOT_PASSWORD=secret,MYSQL_ROOT_HOST='%',MYSQL_DATABASE='sales',POSTGRES_PASSWORD=secret)
    flags=['--server-id=1234','--log-bin=fixture-bin','--binlog-format=ROW','--binlog-row-image=FULL']
    if profile=="MYSQL57":
        flags.append("--log-slave-updates=ON")
    if not maria:
        flags+=['--gtid-mode=ON','--enforce-gtid-consistency=ON']
    with tempfile.TemporaryDirectory() as tmp, instance(image,3306,*flags,options=('-e','MYSQL_ROOT_PASSWORD','-e','MYSQL_ROOT_HOST','-e','MYSQL_DATABASE'),env=env) as (cid,port), instance('postgres:17.12',5432,options=('-e','POSTGRES_PASSWORD'),env=env) as (pg,pp):
        home=Path(tmp)
        client='mariadb' if maria else 'mysql'
        def sql(query):
            return docker('exec','-i',cid,'sh','-c',f'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" {client} -h127.0.0.1 -uroot -NB sales',data=query+';')
        def target(query):
            return docker('exec','-i',pg,'psql','-XqAt','-v','ON_ERROR_STOP=1','-U','postgres',data=query+';')
        wait(lambda: sql('SELECT 1')==target('SELECT 1')=='1')
        version=sql('SELECT version()').removesuffix('-log')
        if version.split('-MariaDB')[0]!=VERSIONS[profile] or target('SHOW server_version').split()[0]!='17.12':
            raise ValueError('unexpected fixture version '+version)
        observed=[]
        def passed():
            observed.append(markers(profile)[len(observed)])
            print(observed[-1],flush=True)
        sql('CREATE TABLE orders(id BIGINT PRIMARY KEY,n BIGINT NOT NULL) ENGINE=InnoDB; INSERT INTO orders VALUES(1,10)')
        if maria:
            sql("CREATE TABLE rm_binlog_config(table_name VARCHAR(64) PRIMARY KEY, replica_id BIGINT, source_epoch VARCHAR(64)); INSERT INTO rm_binlog_config VALUES('orders',53421,'first')")
        source=dict(type=product,clusterId='fixture',username='root',password='${MYSQL_ROOT_PASSWORD}',serverId=50121)
        if product=='MYSQL':
            source.update(host='127.0.0.1',port=int(port),expectedVersion=version)
        else:
            source.update(topology='SINGLE',jdbc=dict(url=f'jdbc:mysql://127.0.0.1:{port}/sales?sslMode=DISABLED&allowPublicKeyRetrieval=true'))
        if maria:
            source['jdbc']['url']=f'jdbc:mysql://127.0.0.1:{port}/sales?useSSL=false'
            source.update(database='sales',captureRouteId='TRANSACTION_LOG')
        config=dict(formatVersion=1,pipelineId='recover',nodeId='test',databases=['sales'],source=source,
            targets=[dict(product='POSTGRESQL',id='pg',username='postgres',password='${POSTGRES_PASSWORD}',
                      url=f'jdbc:postgresql://127.0.0.1:{pp}/postgres',metadataSchema='receipts',mappings=dict(sales='mirror'))],
            journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
        if maria:
            config.update(sourceTables=dict(sales=['orders']))
        log=home/'log'
        def rows():
            return target('SELECT id,n FROM mirror.orders ORDER BY id')
        def expect(p,expected):
            def check():
                if p.poll() is not None or 'RIVOMESH_FAILURE_CONTEXT' in log.read_text() and 'JOURNAL_BUSY' not in log.read_text():
                    raise RuntimeError(product)
                return rows()==expected
            wait(check,40)
        with worker(jar,home,env,config) as p:
            expect(p,'1|10')
            sql('BEGIN; INSERT INTO orders VALUES(9,90); ROLLBACK; INSERT INTO orders VALUES(2,20)')
            expect(p,'1|10\n2|20')
        passed()
        sql('BEGIN; UPDATE orders SET n=11 WHERE id=1; DELETE FROM orders WHERE id=2; COMMIT')
        with worker(jar,home,env,config) as p:
            expect(p,'1|11')
            sql('INSERT INTO orders VALUES(4,40)')
            expect(p,'1|11\n4|40')
        passed()
        def rejected(code):
            with worker(jar,home,env,config):
                wait(lambda: 'PIPELINE_DIAGNOSTIC '+code in log.read_text(),30)
                if rows()!='1|11\n4|40':
                    raise AssertionError('unexpected target change')
            passed()
        # The identity fault pauses the job. Restore the stopped journal before the independent gap test.
        with isolated_fault(home):
            if maria:
                sql("UPDATE rm_binlog_config SET source_epoch='changed'")
                rejected('SOURCE_CONNECT MARIADB_BINLOG_BOUNDARY')
                sql("UPDATE rm_binlog_config SET source_epoch='first'")
            else:
                source['clusterId']='different'
                rejected('JOURNAL_STORAGE JOURNAL_IDENTITY_MISMATCH')
                source['clusterId']='fixture'
        with worker(jar,home,env,config) as p:
            sql('UPDATE orders SET n=42 WHERE id=4')
            expect(p,'1|11\n4|42')
            sql('UPDATE orders SET n=40 WHERE id=4')
            expect(p,'1|11\n4|40')
            if maria:
                sql('FLUSH BINARY LOGS; UPDATE orders SET n=45 WHERE id=4')
                expect(p,'1|11\n4|45')
                sql('UPDATE orders SET n=40 WHERE id=4')
                expect(p,'1|11\n4|40')
                print(ROTATION,flush=True)
        if maria:
            # Start from a committed offset in a previous file. A metadata event
            # must neither commit rolled-back rows nor hide the earlier file.
            first=sql('SHOW MASTER STATUS').split()[0]
            sql('FLUSH BINARY LOGS; INSERT INTO orders VALUES(5,50); '
                'BEGIN; DELETE FROM orders WHERE id=1; ROLLBACK; FLUSH BINARY LOGS; '
                'UPDATE orders SET n=46 WHERE id=4')
            if sql('SHOW MASTER STATUS').split()[0]==first:
                raise AssertionError('binary log did not rotate')
            with worker(jar,home,env,config) as p:
                expect(p,'1|11\n4|46\n5|50')
                sql('BEGIN; DELETE FROM orders WHERE id=5; UPDATE orders SET n=40 WHERE id=4; COMMIT')
                expect(p,'1|11\n4|40')
            print(OFFLINE_ROTATION,flush=True)
        sql('INSERT INTO orders VALUES(3,30); FLUSH BINARY LOGS')
        newest=sql('SHOW BINARY LOGS').splitlines()[-1].split()[0]
        if not newest.startswith('fixture-bin.') or not newest.split('.')[-1].isdigit():
            raise ValueError('unexpected binary log filename')
        def purge():
            # A killed replica can still hold the previous file until the next server write.
            sql(f"PURGE BINARY LOGS TO '{newest}'")
            files=sql('SHOW BINARY LOGS').splitlines()
            if files[0].split()[0]==newest:
                return True
            sql("UPDATE orders SET n=n+1 WHERE id=3")
            return False
        wait(purge,45)
        rejected('SOURCE_CONNECT '+('MARIADB_BINLOG_BOUNDARY' if maria else 'SOURCE_LOG_GAP'))
        if sha(jar)!=digest:
            raise ValueError('artifact changed')
        if maria:
            observed[-1:-1]=[ROTATION,OFFLINE_ROTATION]
        case=dict(task='WS-90',script='binlog_live.py',scope='ROW FULL to PostgreSQL 17.12',
                  variant=[profile],version=VERSIONS[profile],result='PASS',assertions=observed,
                  image=docker('inspect','-f','{{.Image}}',cid),
                  outputSha256=hashlib.sha256(('\n'.join(observed)+'\n').encode()).hexdigest())
        output.write_text(json.dumps(dict(formatVersion=3,artifactSha256=digest,releaseQualified=False,
                                          cases=[case]),indent=2)+'\n')


if __name__=='__main__':
    run(Path(sys.argv[1]).resolve(),sys.argv[2],Path(sys.argv[3]))
