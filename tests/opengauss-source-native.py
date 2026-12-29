#!/usr/bin/env python3
"""Check native openGauss full images, durability, and missing-slot protection with a PostgreSQL destination."""
import argparse
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import time


def port():
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        return listener.getsockname()[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact', type=Path, required=True)
    parser.add_argument('--resume-artifact', type=Path, help='Use a second application JAR to resume the original journal')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--source-image', default='opengauss/opengauss-server:latest')
    parser.add_argument('--target-image', default='postgres:17')
    parser.add_argument('--fanout', action='store_true', help='Also land the same openGauss commits on MySQL and a separate openGauss database')
    parser.add_argument('--mysql-image', default='mysql:8.4')
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    artifact = args.artifact.resolve(strict=True)
    resume_artifact = args.resume_artifact.resolve(strict=True) if args.resume_artifact else artifact
    suffix = secrets.token_hex(5)
    origin, target = 'rm-og-source-' + suffix, 'rm-og-target-' + suffix
    mysql_host='rm-og-mysql-'+suffix
    credentials = dict(MYSQL_ROOT_PASSWORD=secrets.token_hex(16),GS_PASSWORD='Rm!8'+secrets.token_hex(10), POSTGRES_PASSWORD=secrets.token_hex(16))
    env = dict(os.environ, **credentials)
    source_port, target_port, mysql_port = port(), port(), port()
    worker = None

    def command(*parts, checked=True, timeout=60):
        result = subprocess.run(parts, env=env, text=True, capture_output=True, timeout=timeout)
        if checked and result.returncode:
            message = result.stdout + result.stderr
            for secret in credentials.values():
                message = message.replace(secret, '[credential]')
            raise RuntimeError(message)
        return result

    def wait_for(label, predicate, maximum=100):
        deadline = time.monotonic() + maximum
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(.5)
        raise AssertionError(label)

    def gauss(sql, database='capture_db', checked=True):
        return command('docker', 'exec', '--user', 'omm', origin, 'env', 'LD_LIBRARY_PATH=/usr/local/opengauss/lib',
                       '/usr/local/opengauss/bin/gsql', '-d', database, '-At', '-v', 'ON_ERROR_STOP=1', '-c', sql,
                       checked=checked)

    def postgres(sql, checked=True):
        return command('docker', 'exec', target, 'psql', '-U', 'postgres', '-At', '-v', 'ON_ERROR_STOP=1',
                       '-c', sql, checked=checked)

    def mysql(sql, checked=True):
        return command('docker','exec',mysql_host,'sh','-c',
                       'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot --default-character-set=utf8mb4 -NB -e "$1"',
                       'mysql',sql,checked=checked)

    def stop():
        nonlocal worker
        if worker is not None:
            if worker.poll() is None:
                worker.kill()
            worker.wait(timeout=15)
            worker = None

    def start(label):
        nonlocal worker
        with (output / label).open('w') as log:
            worker = subprocess.Popen((*cli, 'run', pipeline), env=env, stdout=log, stderr=subprocess.STDOUT)

    def rows_match(sql, expected):
        rows = postgres(sql, checked=False)
        return rows.returncode == 0 and rows.stdout.strip().splitlines() == expected

    def primary_process(container, process):
        observed = command('docker', 'exec', container, 'cat', '/proc/1/comm', checked=False)
        return observed.returncode == 0 and observed.stdout.strip() == process

    base = ('docker','run','-d','--pull=never')
    try:
        command(*base, '--name', origin, '--memory=3g', '--shm-size=512m', '-p', f'127.0.0.1:{source_port}:5432',
                '-e','GS_PASSWORD','-e','GS_HOST_AUTH_METHOD=sha256',
                '-e','OTHER_PG_CONF=wal_level = logical\nenable_subscription = on', args.source_image)
        command(*base, '--name', target, '-p', f'127.0.0.1:{target_port}:5432', '-e', 'POSTGRES_PASSWORD',
                args.target_image)
        if args.fanout:
            command(*base,'--name',mysql_host,'-p',f'127.0.0.1:{mysql_port}:3306','-e','MYSQL_ROOT_PASSWORD',
                    '-e','MYSQL_ROOT_HOST=%','--memory=1g',args.mysql_image,'--innodb-buffer-pool-size=64M')
            wait_for('MySQL startup',lambda: primary_process(mysql_host,'mysqld')
                     and mysql('SELECT 1',checked=False).returncode==0)
        wait_for('openGauss startup', lambda: primary_process(origin,'gaussdb')
                 and gauss('SELECT 1;', 'postgres', checked=False).returncode==0)
        wait_for('PostgreSQL startup', lambda: primary_process(target,'postgres')
                 and postgres('SELECT 1;', checked=False).returncode==0)
        command('docker','exec','--user','omm',origin,'sh','-c',
                'printf "\\nhost replication capture 0.0.0.0/0 sha256\\n" >> /var/lib/opengauss/data/pg_hba.conf'
                ' && LD_LIBRARY_PATH=/usr/local/opengauss/lib /usr/local/opengauss/bin/gs_ctl reload -D /var/lib/opengauss/data')
        gauss("CREATE DATABASE capture_db DBCOMPATIBILITY 'PG';", 'postgres')
        gauss("CREATE USER capture WITH REPLICATION PASSWORD '{}'".format(credentials['GS_PASSWORD']))
        gauss("""
            CREATE SCHEMA sales;
            CREATE TABLE sales.orders (id bigint PRIMARY KEY, value numeric(30,10), note text);
            CREATE TABLE sales.events (note text);
            INSERT INTO sales.orders VALUES (1, 99999999999999999999.1234567890, 'snapshot'),
                                           (3, NULL, 'remaining');
            INSERT INTO sales.events VALUES ('重复'), ('重复');
            ALTER TABLE sales.orders REPLICA IDENTITY FULL;
            ALTER TABLE sales.events REPLICA IDENTITY FULL;
            CREATE PUBLICATION rm_sales FOR TABLE sales.orders,sales.events;
            GRANT USAGE ON SCHEMA sales TO capture;
            GRANT SELECT ON sales.orders,sales.events TO capture;
        """)
        config = dict(formatVersion=1, pipelineId='gauss-source-native', nodeId='local-worker', databases=['sales'],
                      sourceTables=dict(sales=['orders','events']), leaseMillis=6000, heartbeatMillis=500,
                      pollIntervalMillis=100, retryDelayMillis=300, chunkSize=1,
                      source=dict(type='OPENGAUSS', clusterId='fixture-primary', database='capture_db',
                                  username='capture', password='${GS_PASSWORD}', expectedVersion='7.0.0-RC3',
                                  postgresql=dict(url=f'jdbc:postgresql://127.0.0.1:{source_port}/capture_db?sslmode=disable',
                                                  publication='rm_sales',slotPrefix='rm_sales')),
                      journal=dict(mode='LOCAL',path='journal'),
                      targets=[dict(id='pg',product='POSTGRESQL',mappings=dict(sales='replica'),metadataSchema='sync_meta',
                                    username='postgres',password='${POSTGRES_PASSWORD}',
                                    url=f'jdbc:postgresql://127.0.0.1:{target_port}/postgres?sslmode=disable')])
        if args.fanout:
            gauss("CREATE USER writer PASSWORD '{}'".format(credentials['GS_PASSWORD']),'postgres')
            gauss("CREATE DATABASE landing_db OWNER writer DBCOMPATIBILITY 'PG'",'postgres')
            config['targets'].extend([
                dict(id='gauss',product='OPENGAUSS',mappings=dict(sales='replica'),metadataSchema='sync_meta',
                     username='writer',password='${GS_PASSWORD}',
                     url=f'jdbc:postgresql://127.0.0.1:{source_port}/landing_db?sslmode=disable'),
                dict(id='mysql',product='MYSQL',mappings=dict(sales='replica'),metadataSchema='sync_meta',
                     username='root',password='${MYSQL_ROOT_PASSWORD}',
                     url=f'jdbc:mysql://127.0.0.1:{mysql_port}/?sslMode=DISABLED&allowPublicKeyRetrieval=true'),
            ])
        pipeline=output/'pipeline.json'
        pipeline.write_text(json.dumps(config))
        pipeline.chmod(0o600)
        cli=('java','-Xmx384m','-jar',artifact)
        report=json.loads(command(*cli,'check',pipeline).stdout)
        assert report['sourceTables']==2, report
        start('worker.log')
        keyed="SELECT id||'|'||COALESCE(value::text,'NULL')||'|'||note FROM replica.orders ORDER BY id"
        keyless="SELECT note||'|'||count(*) FROM replica.events GROUP BY note ORDER BY note"
        wait_for('Snapshot',lambda: rows_match(keyed,['1|99999999999999999999.1234567890|snapshot','3|NULL|remaining'])
                 and rows_match(keyless,['重复|2']))
        snapshot_query='SELECT snapshot_id FROM sync_meta.rm_sink_table ORDER BY table_id'
        snapshots=postgres(snapshot_query).stdout
        print('PASS openGauss exported snapshots preserve precision, nulls and identical keyless rows', flush=True)
        gauss("""BEGIN; INSERT INTO sales.orders VALUES(8,NULL,'rolled back'); ROLLBACK;
                  INSERT INTO sales.orders VALUES(9,NULL,'inserted');""")
        wait_for('Insert without rolled back row',lambda:rows_match(keyed,
                 ['1|99999999999999999999.1234567890|snapshot','3|NULL|remaining','9|NULL|inserted']))
        print('PASS openGauss committed insert and rollback exclusion',flush=True)
        gauss("""BEGIN; DELETE FROM sales.orders WHERE id=9; UPDATE sales.orders SET id=2,note='move' WHERE id=1;
                  DELETE FROM sales.events WHERE ctid=(SELECT ctid FROM sales.events LIMIT 1); COMMIT;""")
        wait_for('Incremental',lambda: rows_match(keyed,['2|99999999999999999999.1234567890|move','3|NULL|remaining'])
                 and rows_match(keyless,['重复|1']))
        receipt_query = ("SELECT fingerprint, generation, stream_seq FROM sync_meta.rm_sink_job "
                         "WHERE pipeline_id='gauss-source-native' AND stream_seq > 0")
        wait_for('First durable receipt', lambda: bool(postgres(receipt_query).stdout.strip()))
        receipt = postgres(receipt_query).stdout.strip().split('|')
        slot_query = "SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE 'rm_sales_%'"
        original_slot = gauss(slot_query).stdout.strip()
        stop()
        gauss("UPDATE sales.orders SET note='offline' WHERE id=2")
        command('docker','restart','--time','20',origin,timeout=90)
        wait_for('Original openGauss restart',lambda: gauss('SELECT 1;',checked=False).returncode==0)
        cli=('java','-Xmx384m','-jar',resume_artifact)
        start('worker-reopen.log')
        wait_for('Retained LSN',lambda: rows_match(keyed,['2|99999999999999999999.1234567890|offline','3|NULL|remaining']))
        assert snapshots==postgres(snapshot_query).stdout
        resumed = postgres(receipt_query).stdout.strip().split('|')
        assert receipt[:2] == resumed[:2] and int(resumed[2]) > int(receipt[2]), (receipt, resumed)
        assert gauss(slot_query).stdout.strip() == original_slot
        if args.fanout:
            expected=['2|99999999999999999999.1234567890|offline','3|NULL|remaining']
            wait_for('openGauss destination fanout',lambda: gauss(keyed,'landing_db',checked=False).stdout.strip().splitlines()==expected
                     and gauss(keyless,'landing_db',checked=False).stdout.strip()=='重复|1')
            mysql_keyed="SELECT CONCAT(id,'|',COALESCE(value,'NULL'),'|',note) FROM replica.orders ORDER BY id"
            mysql_keyless="SELECT CONCAT(note,'|',COUNT(*)) FROM replica.events GROUP BY note"
            wait_for('MySQL destination fanout',lambda: mysql(mysql_keyed,checked=False).stdout.strip().splitlines()==expected
                     and mysql(mysql_keyless,checked=False).stdout.strip()=='重复|1')
            print('PASS openGauss source fans out the same rows to PostgreSQL, MySQL and openGauss', flush=True)
        print('PASS original source storage and Worker restart retain the replication position and existing snapshots', flush=True)
        stop()
        bound=pipeline.read_bytes()
        foreign=json.loads(bound)
        foreign['source']['clusterId']='other-origin'
        pipeline.write_text(json.dumps(foreign))
        try:
            start('worker-foreign.log')
            wait_for('Reject foreign task identity',lambda: 'JOURNAL_IDENTITY_MISMATCH' in (output/'worker-foreign.log').read_text())
            assert postgres(receipt_query).stdout.strip().split('|')==resumed
            print('PASS openGauss foreign task binding rejected and unchanged receipt',flush=True)
        finally:
            stop()
            pipeline.write_bytes(bound)
        original=gauss(slot_query).stdout.strip()
        assert original.startswith('rm_sales_') and '\n' not in original, original
        assert not gauss("SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE 'rm_s_%' AND slot_name NOT LIKE 'rm_sales_%'").stdout.strip()
        gauss(f"SELECT pg_drop_replication_slot('{original}')")
        starting_rows=postgres(keyed).stdout
        start('worker-slot-lost.log')
        wait_for('Missing-slot refusal', lambda: 'OPENGAUSS_REQUIRED_WAL_UNAVAILABLE' in (output/'worker-slot-lost.log').read_text())
        assert postgres(keyed).stdout==starting_rows and postgres(snapshot_query).stdout==snapshots
        print('PASS a missing slot stops capture without creating a replacement or advancing the target', flush=True)
    except Exception:
        for container in (origin, target):
            result = command('docker', 'logs', '--tail', '80', container, checked=False)
            diagnostics = result.stdout + result.stderr
            for secret in credentials.values():
                diagnostics = diagnostics.replace(secret, '[credential]')
            (output / (container + '.log')).write_text(diagnostics)
        raise
    finally:
        stop()
        containers=[origin,target]+([mysql_host] if args.fanout else [])
        command('docker','rm','-f','-v',*containers,checked=False)


if __name__=='__main__':
    main()
