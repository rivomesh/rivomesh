#!/usr/bin/env python3
"""Exercise the bounded MySQL to GBase 8s profile with an external driver and disposable containers."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import time

ROOT = Path(__file__).resolve().parent
GBASE = 'liaosnet/gbase8s@sha256:e5faf7135eb40d9dcfb08ab08c6993539047a6732d1b03578864c113fe03d825'
MYSQL = 'mysql:8.4'
JAVA = 'maven:3.9-eclipse-temurin-21'
READER = ROOT / 'gbase8s' / 'ReadRows.java'


def main():
    global GBASE
    # Offline imports can lose the registry digest. Only accept the pinned ARM image ID.
    if subprocess.run(['docker','image','inspect',GBASE],capture_output=True).returncode:
        GBASE='sha256:05044fe4a1ab99329e6e7022f71ebe17f56a92c14d3cf50e4b45ad8ccad283fb'
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact', required=True, type=Path)
    parser.add_argument('--jdbc-driver', required=True, type=Path)
    parser.add_argument('--mysql-driver', required=True, type=Path)
    parser.add_argument('--routed', action='store_true', help='Rename the main table within the logged destination database')
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    artifact, driver = args.artifact.resolve(strict=True), args.jdbc_driver.resolve(strict=True)
    mysql_driver = args.mysql_driver.resolve(strict=True)
    output = args.output.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    suffix = secrets.token_hex(5)
    scope = 'rm8sp-' + suffix
    source, target, worker = (scope + '-' + name for name in ('mysql', 'target', 'worker'))
    password = secrets.token_hex(20) + 'Aa21'
    env = dict(os.environ, MYSQL_ROOT_PASSWORD=password, USERPASS=password)
    url = (f'jdbc:gbasedbt-sqli://{target}:9088/rivosync:GBASEDBTSERVER=gbase01;'
           'DB_LOCALE=zh_CN.utf8;CLIENT_LOCALE=zh_CN.utf8;DELIMIDENT=Y')
    config = dict(formatVersion=1, pipelineId='sales8s', nodeId='local-fixture', databases=['sales'],
                  source=dict(type='MYSQL', clusterId='mysql8s-fixture', host=source, port=3306,
                              username='root', password='${MYSQL_ROOT_PASSWORD}', serverId=51203, expectedVersion='8.4'),
                  journal=dict(mode='LOCAL', path='/state/journal'),
                  targets=[dict(id='gbase8s', product='GBASE_8S', url=url, username='gbasedbt',
                                password='${USERPASS}', metadataSchema='rivosync', mappings=dict(sales='rivosync'))],
                  leaseMillis=6000, heartbeatMillis=500, chunkSize=1, pollIntervalMillis=100, retryDelayMillis=200)
    target_table = 'order_history' if args.routed else 'items'
    if args.routed:
        config['targets'][0]['tableRoutes'] = [dict(sourceDatabase='sales', sourceTable='items',
                                                   targetNamespace='rivosync', targetTable=target_table)]
    config_file = output / 'pipeline.yml'
    config_file.write_text(json.dumps(config))
    state = output / 'journal'
    state.mkdir(mode=0o700)
    report = dict(status='FAIL', scope='MYSQL84_GBASE8S_NATIVE_PIPELINE',
                  candidateSha256=hashlib.sha256(artifact.read_bytes()).hexdigest(),
                  driverSha256=hashlib.sha256(driver.read_bytes()).hexdigest(),
                  mysqlDriverSha256=hashlib.sha256(mysql_driver.read_bytes()).hexdigest(),
                  harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  readerSha256=hashlib.sha256(READER.read_bytes()).hexdigest(), checks=[])

    def docker(*args, check=True, sql=None, timeout=120):
        return subprocess.run(('docker', *args), env=env, input=sql, text=True, capture_output=True,
                              timeout=timeout, check=check)

    def eventual(call, message, seconds=100):
        stop = time.monotonic() + seconds
        last = None
        while time.monotonic() < stop:
            try:
                if call():
                    return
            except subprocess.CalledProcessError as error:
                last = (error.stderr or error.stdout or '').replace(password, '[REDACTED]')
            time.sleep(1)
        raise AssertionError(message + ('\n' + last if last else ''))

    def mysql(sql):
        return docker('exec', '-i', source, 'sh', '-c',
                      'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot --batch --skip-column-names --default-character-set=utf8mb4',
                      sql=sql).stdout.strip()

    def dbaccess(sql, database='rivosync'):
        return docker('exec', '-i', target, 'su', '-', 'gbasedbt', '-c', 'dbaccess ' + database + ' -', sql=sql)

    def ready():
        return 'On-Line' in docker('exec', target, 'su', '-', 'gbasedbt', '-c', 'onstat -', check=False).stdout

    def inspect(*sql):
        return docker('run', '--rm', '--pull=never', '--network', scope, '--hostname', 'gbase-reader',
                      '-e', 'USERPASS', '-v', f'{driver}:/app/driver.jar:ro',
                      '-v', f'{READER}:/app/ReadRows.java:ro', '--entrypoint', 'java', JAVA,
                      '--class-path', '/app/driver.jar', '/app/ReadRows.java', url, *sql, timeout=35).stdout.splitlines()

    def worker_args():
        return ('--pull=never', '--network', scope, '--hostname', 'gbase-worker', '--memory', '768m',
                '-e', 'USERPASS', '-e', 'MYSQL_ROOT_PASSWORD', '-v', f'{artifact}:/app/rivomesh.jar:ro',
                '-v', f'{driver}:/app/driver.jar:ro', '-v', f'{mysql_driver}:/app/mysql.jar:ro',
                '-v', f'{config_file}:/app/pipeline.yml:ro',
                '-v', f'{state}:/state', '--entrypoint', 'java', JAVA,
                '-cp', '/app/rivomesh.jar:/app/driver.jar:/app/mysql.jar', 'io.github.rivomesh.Main')

    def passed(label):
        report['checks'].append(label)
        print('PASS ' + label, flush=True)

    def stop_worker():
        logs = docker('logs', worker, check=False)
        if logs.returncode == 0:
            with (output / 'worker.log').open('a') as log:
                log.write((logs.stdout + logs.stderr).replace(password, '[REDACTED]'))
        docker('stop', '--time', '5', worker, check=False)
        docker('rm', '-v', worker, check=False)

    def cli(command, *arguments):
        return docker('exec', worker, 'java', '-cp', '/app/rivomesh.jar:/app/driver.jar:/app/mysql.jar',
                      'io.github.rivomesh.Main', command, '/app/pipeline.yml', *arguments).stdout

    def start():
        docker('create', '--name', worker, *worker_args(), 'run', '/app/pipeline.yml')
        docker('start', worker)

    try:
        docker('network', 'create', '--internal', scope)
        docker('run', '-d', '--pull=never', '--network', scope, '--name', source,
               '-e', 'MYSQL_ROOT_PASSWORD', '-e', 'MYSQL_ROOT_HOST=%', '--memory', '1g',
               '--tmpfs', '/var/lib/mysql:rw,size=512m', MYSQL, '--server-id=8121', '--log-bin=bin',
               '--gtid-mode=ON', '--enforce-gtid-consistency=ON', '--binlog-format=ROW',
               '--binlog-row-image=FULL', '--binlog-transaction-compression=OFF')
        docker('run', '-d', '--pull=never', '--platform', 'linux/arm64', '--network', scope,
               '--name', target, '--hostname', 'gbase-native', '--memory', '3g', '--shm-size', '768m',
               '-e', 'SERVERNAME=gbase01', '-e', 'USERPASS', '-e', 'CPUS=1', '-e', 'MEMS=2048', GBASE)
        eventual(lambda: mysql('SELECT VERSION()').startswith('8.4.'), 'MySQL never became ready')
        report['mysqlVersion'] = mysql('SELECT VERSION()')
        mysql("""
            CREATE DATABASE sales DEFAULT CHARACTER SET utf8mb4;
            CREATE TABLE sales.items (id BIGINT PRIMARY KEY, payload VARCHAR(30) NOT NULL,
                price DECIMAL(30,10), units BIGINT UNSIGNED NOT NULL,
                doubled BIGINT GENERATED ALWAYS AS (id*2) STORED, UNIQUE KEY ux_payload(payload));
            CREATE TABLE sales.tags (tag VARCHAR(12) NOT NULL);
            INSERT INTO sales.items (id,payload,price,units)
                VALUES (1,'中文😀',12345678901234567890.1234567890,18446744073709551615);
            INSERT INTO sales.tags VALUES('same'),('same');
            """)
        eventual(ready, 'GBase 8s never became ready')
        report['targetVersion'] = docker('exec', target, 'su', '-', 'gbasedbt', '-c', 'onstat -V').stdout.strip()
        report['imageIds'] = {image: docker('image', 'inspect', '--format={{.Id}}', image).stdout.strip()
                              for image in (GBASE, MYSQL, JAVA)}
        dbaccess('CREATE DATABASE rivosync WITH LOG;\nCREATE DATABASE unlogged;\n', database='-')
        report['runtimeVersion'] = docker('run', '--rm', '--pull=never', '--network=none',
                                          '--entrypoint', 'java', JAVA, '-version').stderr.splitlines()[0]
        check = docker('run', '--rm', *worker_args(), 'check', '/app/pipeline.yml')
        if 'unbuffered' not in check.stdout:
            raise AssertionError('CLI check did not recognize the native logging contract')
        unlogged = dict(config['targets'][0], url=url.replace('/rivosync:', '/unlogged:'),
                        metadataSchema='unlogged', mappings=dict(sales='unlogged'))
        if args.routed:
            unlogged['tableRoutes'] = [dict(config['targets'][0]['tableRoutes'][0], targetNamespace='unlogged')]
        config_file.write_text(json.dumps(dict(config, targets=[unlogged])))
        refused = docker('run', '--rm', *worker_args(), 'check', '/app/pipeline.yml', check=False)
        config_file.write_text(json.dumps(config))
        if refused.returncode == 0 or 'GBASE8S_UNBUFFERED_NON_ANSI_LOG_REQUIRED' not in refused.stderr:
            raise AssertionError('CLI check must refuse an unlogged native database')
        passed('CLI check accepts the logged database and refuses a native unlogged database')
        if args.routed:
            if target_table not in check.stdout:
                raise AssertionError('CLI check omitted the physical routed table')
            outside = dict(config['targets'][0], tableRoutes=[dict(unlogged['tableRoutes'][0])])
            config_file.write_text(json.dumps(dict(config, targets=[outside])))
            refused = docker('run', '--rm', *worker_args(), 'check', '/app/pipeline.yml', check=False)
            config_file.write_text(json.dumps(config))
            if refused.returncode == 0 or 'GBASE8S_ONE_LOGGED_DATABASE_REQUIRED' not in refused.stderr:
                raise AssertionError('CLI check must refuse a route outside the connected database')
            passed('An explicit route can rename a table, and the CLI rejects routes outside the connected database')
        probe = (f'SELECT id,payload,price,units,doubled FROM {target_table} ORDER BY id',
                 'SELECT COUNT(*) FROM tags',
                 "SELECT idxtype FROM sysindexes i JOIN systables t ON t.tabid=i.tabid "
                 f"WHERE t.tabname='{target_table}' AND i.idxname LIKE 'rm_%'",
                 "SELECT snapshot_id FROM rm_sink_table WHERE snapshot_state='COMPLETE' ORDER BY table_id")
        start()
        snapshots = []

        def snapshot():
            rows = inspect(*probe)
            if rows[:3] != ['1|中文😀|12345678901234567890.1234567890|18446744073709551615|2', '2', 'D'] or len(rows) != 5:
                return False
            snapshots[:] = rows[3:]
            return True

        eventual(snapshot, 'Expected native values, ordinary index and completed snapshots were not visible')
        passed('Automatic native tables and an ordinary index preserve exact values, generated values and duplicate rows')
        mysql("BEGIN; UPDATE sales.items SET id=5,payload='after' WHERE id=1; "
              "DELETE FROM sales.tags WHERE tag='same' LIMIT 1; COMMIT;")
        expected = ['5|after|12345678901234567890.1234567890|18446744073709551615|10', '1', 'D', *snapshots]
        eventual(lambda: inspect(*probe) == expected, 'Primary key move and single duplicate deletion did not commit')
        passed('The MySQL multi-table transaction moves the primary key and removes one duplicate occurrence')

        receipt = "SELECT stream_seq,transaction_id,transaction_hash FROM rm_sink_job WHERE pipeline_id='sales8s'"
        previous = inspect(receipt)[0]
        docker('stop', '--time', '10', target)
        mysql("INSERT INTO sales.items(id,payload,units) VALUES (6,'during-outage',0);")
        time.sleep(3)
        docker('start', target)
        eventual(ready, 'Original GBase engine did not restart')
        expected.insert(1, '6|during-outage|<NULL>|0|12')
        eventual(lambda: inspect(*probe) == expected and inspect(receipt)[0] != previous,
                   'The worker did not catch up on the original target store')
        passed('The original GBase store survives an outage and resumes from its committed receipt')

        docker('kill', worker)
        stop_worker()
        mysql("DELETE FROM sales.items WHERE id=5;")
        start()
        expected.pop(0)
        eventual(lambda: inspect(*probe) == expected, 'Hard Worker restart did not resume the existing snapshots')
        passed('Killing the Worker preserves both original snapshot IDs and continues CDC without a duplicate')

        before_failure = inspect(receipt)[0]
        dbaccess(f'ALTER TABLE {target_table} ADD CONSTRAINT CHECK (id < 10) CONSTRAINT rm8s_guard;\n')
        constraint = "SELECT constrname FROM sysconstraints WHERE constrname='rm8s_guard'"
        if inspect(constraint) != ['rm8s_guard']:
            raise AssertionError('Native CHECK fixture was not installed')
        mysql("BEGIN; UPDATE sales.items SET payload='written first ' WHERE id=6; "
              "INSERT INTO sales.items (id,payload,units) VALUES (20,'replayed',10); COMMIT;")
        failure_generation = []

        def paused():
            sub = json.loads(cli('status'))['subscriptions'][0]
            if sub['state'] != 'PAUSED':
                return False
            failure_generation[:] = [str(sub['errorGeneration'])]
            return True

        eventual(paused, 'Target did not pause on the native SQL constraint error')
        after_failure = inspect(*probe, receipt)
        if after_failure != [*expected, before_failure]:
            raise AssertionError(f'Failed SQL transaction changed native state: expected {[ *expected, before_failure ]!r}, found {after_failure!r}')
        dbaccess(f'ALTER TABLE {target_table} DROP CONSTRAINT rm8s_guard;\n')
        if inspect(constraint):
            raise AssertionError('Native CHECK fixture was not removed')
        cli('resume', 'gbase8s', failure_generation[0])
        expected[0] = '6|written first |<NULL>|0|12'
        expected.insert(1, '20|replayed|<NULL>|10|40')
        eventual(lambda: inspect(*probe) == expected and inspect(receipt)[0] != before_failure,
                   'Repair and resume did not replay the original transaction with exact string values')
        passed('A real CHECK failure rolls back rows and receipt, then repair and resume replay the original transaction')

        last_commit = inspect(receipt)[0]
        mysql("INSERT INTO sales.items (id,payload,units) VALUES (21,'',10);")

        def empty_string_rejected():
            sub = json.loads(cli('status'))['subscriptions'][0]
            return sub['state'] == 'PAUSED' and sub['errorCode'] == 'GBASE8S_EMPTY_STRING_REQUIRES_PLAN'

        eventual(empty_string_rejected, 'The empty string did not stop at the explicit conversion boundary')
        if inspect(*probe, receipt) != [*expected, last_commit]:
            raise AssertionError('An empty source string altered rows or the native receipt')
        passed('An unsupported empty source string pauses at the original receipt without a silent NULL conversion')

        report['snapshotIds'] = snapshots
        report['lastNativeReceipt'] = last_commit
        report['status'] = 'PASS'
    except subprocess.CalledProcessError as failure:
        report['failure'] = ((failure.stdout or '') + '\n' + (failure.stderr or '')).replace(password, '[REDACTED]')
        raise
    except AssertionError as failure:
        report['failure'] = str(failure)
        raise
    finally:
        stop_worker()
        for container in (target, source):
            docker('stop', '--time', '5', container, check=False)
            docker('rm', '-v', container, check=False)
        docker('network', 'rm', scope, check=False)
        report['fixtureRemoved'] = (
            all(docker('container', 'inspect', name, check=False).returncode for name in (source, target, worker))
            and docker('network', 'inspect', scope, check=False).returncode != 0
        )
        if not report['fixtureRemoved']:
            report['status'] = 'FAIL'
        (output / 'manifest.json').write_text(json.dumps(report, indent=2) + '\n')
        if not report['fixtureRemoved']:
            raise RuntimeError('Native fixture cleanup failed')


if __name__ == '__main__':
    main()
