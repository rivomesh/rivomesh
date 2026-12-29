"""C3 and packaged downgrade/re-upgrade on disposable DM, HANA, Oscar and GBase 8s targets."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile

from vendor import OUTBOX_DRIVERS, here, isolated, sha, wait
from task_live import worker
from sink_live import service
from snapshot_cuts import exercise


def run(jar, old, product, hxe=None):
    if product == 'SAP_HANA' and hxe is None:
        from hana_matrix import run as start
        from sink_live import docker
        def probe(jar, driver, cid, password):
            port = docker('port', cid, '39041').split(':')[-1]
            login = [f'jdbc:sap://127.0.0.1:{port}', 'SYSTEM', 'com.sap.db.jdbc.Driver']
            return run(jar, old, product, (login, docker('inspect','-f','{{.Image}}',cid), password))
        return start(jar, None, True, probe, ram_log=True)
    if not __debug__ or product not in ('DM', 'GBASE_8S', 'OSCAR', 'SAP_HANA') or sha(jar) == sha(old):
        raise ValueError('require assertions, supported product and distinct artifacts')
    password = 'Grid8'+secrets.token_hex(5) if product=='OSCAR' else 'Grid@8'+secrets.token_hex(9)
    if hxe:
        password = hxe[2]
    driver = here.parents[2]/'deploy/development/drivers'/OUTBOX_DRIVERS[product]
    env = os.environ | dict(FD_DB_PASSWORD=password, OUTBOX_PASSWORD=password)
    print(product, sha(jar), sha(old), driver.name, sha(driver))
    with ExitStack() as stack, tempfile.TemporaryDirectory() as tmp:
        login, image = hxe[:2] if hxe else stack.enter_context(isolated(product, password))
        print(image)
        home = Path(tmp)
        subprocess.run(['javac', '-proc:none', '-d', home, here/'FixtureSql.java',
                        here.parents[1]/'recovery/OutboxSql.java'], check=True)
        cp = os.pathsep.join(map(str, [home, jar, driver]))

        def sql(query, url=login[0], tool='FixtureSql'):
            if hxe and query and (tool == 'OutboxSql' or 'CREATE TABLE' in query):
                query = 'SET SCHEMA SALES;' + query
            return subprocess.check_output(['java', '-cp', cp, tool, url, *login[1:]],
                input=query, text=True, env=env, timeout=30).strip()

        version = sql('', tool='OutboxSql')
        print(version)
        if hxe:
            database, schema, table = 'HXE', 'SALES', 'ORDERS'
            sql('CREATE SCHEMA SALES')
            target, mirror, meta = login[0], 'MIRROR', 'RECEIPTS'
            changes = '"rm_cdc_ORDERS"'
            data, receipt = 'MIRROR.ORDERS', 'RECEIPTS."rm_sink_job"'
        elif product in ('DM','OSCAR'):
            database, schema, table = ('OSRDB' if product=='OSCAR' else version.split()[-1]), 'SYSDBA', 'ORDERS'
            dest, dest_image = stack.enter_context(service(product, password, dm_ram=True, oscar_dest=product=="OSCAR"))
            assert dest_image == image and dest[0] != login[0]
            target, mirror, meta = dest[0], 'MIRROR', 'RECEIPTS'
            changes = '"rm_cdc_ORDERS"'
            data, receipt = 'MIRROR.ORDERS', 'RECEIPTS."rm_sink_job"'
        else:
            database, schema, table = 'fixture', 'gbasedbt', 'orders'
            sql('CREATE DATABASE fddest WITH LOG')
            target = login[0].replace('/fixture:', '/fddest:')
            mirror = meta = 'fddest'
            changes, data, receipt = 'rm_cdc_orders', 'orders', 'rm_sink_job'
        sql(f"""CREATE TABLE orders(id INT PRIMARY KEY,n INT NOT NULL);
            CREATE TABLE rm_cdc_head(table_name VARCHAR(64) PRIMARY KEY,epoch VARCHAR(64),last_seq BIGINT);
            CREATE TABLE {changes}(_rm_epoch VARCHAR(64),_rm_seq BIGINT,_rm_ordinal INT,
            _rm_side VARCHAR(2),_rm_count INT,id INT,n INT,PRIMARY KEY(_rm_epoch,_rm_seq,_rm_ordinal,_rm_side));
            INSERT INTO orders VALUES(1,10); INSERT INTO rm_cdc_head VALUES('{table}','run',0)""")
        auth = dict(username=login[1], password='${FD_DB_PASSWORD}')
        config = dict(formatVersion=1, pipelineId='outbox', nodeId='test', databases=[schema],
            sourceTables={schema:[table]}, source=dict(type=product, clusterId='fixture',
                topology='SINGLE', database=database, jdbc=dict(url=login[0]),
                captureRouteId='TRANSACTIONAL_OUTBOX', **auth),
            targets=[dict(product=product, id='dst', url=target, metadataSchema=meta,
                          mappings={schema:mirror}, **auth)],
            journal=dict(mode='LOCAL', path=str(home/'local')), leaseMillis=5000,
            heartbeatMillis=300, pollIntervalMillis=150, retryDelayMillis=300)
        task = home/'task.json'
        task.write_text(json.dumps(config))
        exercise(jar, task, env=env, cwd=home, driver=driver)
        identity = None
        current_only = os.getenv('FD_CURRENT_ONLY') == '1'
        for seq, artifact in enumerate([jar, jar if current_only else old, jar], 1):
            val = 10 + seq
            sql(f"""BEGIN; UPDATE rm_cdc_head SET last_seq={seq};
                UPDATE orders SET n={val} WHERE id=1;
                INSERT INTO {changes} VALUES('run',{seq},1,'U0',1,1,{val-1});
                INSERT INTO {changes} VALUES('run',{seq},1,'U1',1,1,{val}); COMMIT""", tool='OutboxSql')
            with worker(artifact, home, env, config, driver=driver) as proc:
                def observed():
                    if proc.poll() is not None:
                        raise RuntimeError('Worker exited')
                    return sql(f'SELECT n FROM {data} ORDER BY id', target) == str(val)
                wait(observed, 45)
                current = sql(f"""SELECT fingerprint||':'||generation||':'||stream_seq
                    FROM {receipt} WHERE subscription_id='dst'""", target)
                key, offset = current.rsplit(':', 1)
                assert key and int(offset) == seq and identity in (None, key), current
                identity = key
                print('PASS', product, 'independent readback', val, 'receipt', offset)
        if os.getenv('FD_UPDATES_ONLY') != '1':
            for key, end in [(9, 'ROLLBACK'), (2, 'COMMIT')]:
                sql(f"""BEGIN; UPDATE rm_cdc_head SET last_seq=4;
                    INSERT INTO orders VALUES({key},20);
                    INSERT INTO {changes} VALUES('run',4,1,'I',1,{key},20); {end}""", tool='OutboxSql')
            with worker(jar, home, env, config, driver=driver) as proc:
                def matches(expected, seq):
                    if proc.poll() is not None:
                        raise RuntimeError('Worker exited')
                    rows = sql(f"SELECT id||':'||n FROM {data} ORDER BY id", target)
                    return rows == expected and sql(f"SELECT stream_seq FROM {receipt} WHERE subscription_id='dst'", target) == str(seq)
                wait(lambda: matches('1:13\n2:20', 4), 60)
                print('PASS committed insert and rollback exclusion receipt 4')
                sql(f"""BEGIN; UPDATE rm_cdc_head SET last_seq=5;
                    DELETE FROM orders WHERE id=2;
                    INSERT INTO {changes} VALUES('run',5,1,'D',1,2,20); COMMIT""", tool='OutboxSql')
                wait(lambda: matches('1:13', 5), 60)
                print('PASS delete receipt 5')
        if current_only:
            print('RECOVERY', product, 'candidate only; stable fingerprint and generation')
            return
        print('COMPAT', product, 'candidate -> previous -> candidate; stable fingerprint and generation')


if __name__ == '__main__':
    run(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve(), sys.argv[3])
