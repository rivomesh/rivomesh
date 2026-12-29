"""WS-89. One isolated MariaDB outbox task replaced by a native row-log task."""
import json
import os
from pathlib import Path
import secrets
import sys
import tempfile

from binlog_live import docker, instance, MYSQL
from rebase import replacement
from release import inventory, sha
from task_live import wait, worker


def run(jar, out):
    digest = sha(jar)
    routes = inventory(jar)
    env = os.environ | dict(MYSQL_ROOT_PASSWORD=secrets.token_hex(20), MYSQL_ROOT_HOST='%',
                            MYSQL_DATABASE='sales', POSTGRES_PASSWORD=secrets.token_hex(20))
    checks = []
    def passed(message):
        checks.append(message)
        print('PASS',message,flush=True)

    with (tempfile.TemporaryDirectory() as tmp,
          instance(MYSQL['MARIADB'],3306,'--server-id=1234','--log-bin=fixture-bin','--binlog-format=ROW',
                   '--binlog-row-image=FULL',options=('-e','MYSQL_ROOT_PASSWORD','-e','MYSQL_ROOT_HOST','-e','MYSQL_DATABASE'),env=env) as (cid,port),
          instance('postgres:17.12',5432,options=('-e','POSTGRES_PASSWORD'),env=env) as (pg,pp)):
        home = Path(tmp)
        def sql(query):
            return docker('exec','-i',cid,'sh','-c','MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mariadb -h127.0.0.1 -uroot -NB sales',data=query+';')
        def target(query):
            return docker('exec','-i',pg,'psql','-XqAt','-v','ON_ERROR_STOP=1','-U','postgres',data=query+';')
        wait(lambda: sql('SELECT 1') == target('SELECT 1') == '1')
        version = sql('SELECT version()').split('-')[0]
        pg_version = target('SHOW server_version').split()[0]
        if (version,pg_version) != ('11.4.13','17.12'):
            raise ValueError('unexpected fixture version')
        sql("""CREATE TABLE orders(id BIGINT PRIMARY KEY,n BIGINT NOT NULL) ENGINE=InnoDB;
            INSERT INTO orders VALUES(1,10);
            CREATE TABLE rm_cdc_head(table_name VARCHAR(64) PRIMARY KEY,epoch VARCHAR(64),last_seq BIGINT);
            INSERT INTO rm_cdc_head VALUES('orders','run',0);
            CREATE TABLE rm_cdc_orders(_rm_epoch VARCHAR(64),_rm_seq BIGINT,_rm_ordinal INT,
            _rm_side VARCHAR(2),_rm_count INT,id BIGINT,n BIGINT,PRIMARY KEY(_rm_epoch,_rm_seq,_rm_ordinal,_rm_side))""")
        sink = dict(product='POSTGRESQL',id='pg',username='postgres',password='${POSTGRES_PASSWORD}',
                    url=f'jdbc:postgresql://127.0.0.1:{pp}/postgres',metadataSchema='old_meta',mappings=dict(sales='previous'))
        before = dict(formatVersion=1,pipelineId='previous',nodeId='test',databases=['sales'],sourceTables=dict(sales=['orders']),
            source=dict(type='MARIADB',clusterId='fixture',username='root',password='${MYSQL_ROOT_PASSWORD}',
                        topology='SINGLE',database='sales',serverId=50121,captureRouteId='TRANSACTIONAL_OUTBOX',
                        jdbc=dict(url=f'jdbc:mysql://127.0.0.1:{port}/sales?useSSL=false')),
            targets=[sink],journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,
            heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
        def read(schema):
            return target(f'SELECT id,n FROM {schema}.orders ORDER BY id')
        def expect(proc,schema,rows):
            def ready():
                if proc.poll() is not None:
                    raise RuntimeError('worker exited')
                return read(schema) == rows
            wait(ready,45)
        with worker(jar,home,env,before) as p:
            expect(p,'previous','1|10')
            sql("""BEGIN; UPDATE rm_cdc_head SET last_seq=1; INSERT INTO orders VALUES(2,20);
                INSERT INTO rm_cdc_orders VALUES('run',1,1,'I',1,2,20); COMMIT""")
            expect(p,'previous','1|10\n2|20')
        passed('original outbox snapshot and insert')
        sql("""CREATE TABLE rm_binlog_config(table_name VARCHAR(64) PRIMARY KEY, replica_id BIGINT, source_epoch VARCHAR(64));
            INSERT INTO rm_binlog_config VALUES('orders',53421,'first')""")
        new_sink = dict(sink,metadataSchema='next_meta',mappings=dict(sales='mirror'))
        def prepare(name):
            if target("SELECT count(*) FROM pg_namespace WHERE nspname IN ('mirror','next_meta')") != '0':
                raise ValueError('target not empty')
            return replacement(before,routes,name,home/name,new_sink,'TRANSACTION_LOG')
        trial = prepare('trial')
        with worker(jar,home,env,trial) as p:
            expect(p,'mirror',read('previous'))
        # Roll back a rehearsal before switching. Only the disposable trial schemas are removed.
        target('DROP SCHEMA mirror CASCADE; DROP SCHEMA next_meta CASCADE')
        sql("""BEGIN; UPDATE rm_cdc_head SET last_seq=2; UPDATE orders SET n=11 WHERE id=1;
            DELETE FROM orders WHERE id=2;
            INSERT INTO rm_cdc_orders VALUES('run',2,1,'U0',2,1,10),('run',2,1,'U1',2,1,11),('run',2,2,'D',2,2,20); COMMIT""")
        with worker(jar,home,env,before) as p:
            expect(p,'previous','1|11')
        passed('rehearsal discarded and original checkpoint resumed')
        checkpoint=home/'local/rivomesh.mv.db'
        original=sha(checkpoint)
        after=prepare('cutover')
        # Only in this disposable database. DDL must precede the snapshot
        # boundary because the native stream rejects DDL after that boundary.
        sql('DROP TABLE rm_cdc_orders,rm_cdc_head')
        with worker(jar,home,env,after) as p:
            expect(p,'mirror',read('previous'))
            sql('INSERT INTO orders VALUES(3,30)')
            expect(p,'mirror','1|11\n3|30')
        passed('fresh native snapshot matched and insert captured without outbox')
        sql('FLUSH BINARY LOGS; BEGIN; UPDATE orders SET n=31 WHERE id=3; DELETE FROM orders WHERE id=1; COMMIT')
        with worker(jar,home,env,after) as p:
            expect(p,'mirror','3|31')
        if sha(checkpoint)!=original or read('previous')!='1|11' or sha(jar)!=digest:
            raise RuntimeError('original state changed')
        passed('restart update and delete with outbox removed and original checkpoint unchanged')
        report=dict(task='WS-89',artifactSha256=digest,source=version,target=pg_version,checks=checks,
                    sourceImage=docker('inspect','-f','{{.Image}}',cid),targetImage=docker('inspect','-f','{{.Image}}',pg),
                    result='PASS',releaseQualified=False)
        with out.open('x') as stream:
            json.dump(report,stream,indent=2)
            stream.write('\n')


if __name__=='__main__':
    run(Path(sys.argv[1]).resolve(),Path(sys.argv[2]))
