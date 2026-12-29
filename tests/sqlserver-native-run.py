#!/usr/bin/env python3
"""Qualify one native SQL Server CDC source and writer pair in a disposable container."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import secrets
import shutil
import subprocess
import time

IMAGES = {release: f'mcr.microsoft.com/mssql/server:{release}-latest'
          for release in (2017, 2019, 2022, 2025)}
MAJORS = {2017: 14, 2019: 15, 2022: 16, 2025: 17}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--release', type=int, choices=IMAGES, required=True)
    parser.add_argument('--image', help='Optional immutable image reference already pulled by the operator')
    parser.add_argument('--artifact', type=Path, required=True)
    parser.add_argument('--jdbc-driver', type=Path, required=True)
    parser.add_argument('--java', default='java')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--emulated', action='store_true', help='Qualify the linux/amd64 engine under emulation and record the actual host platform')
    parser.add_argument('--scoped-logins', action='store_true', help='Use separate restricted source and destination logins')
    parser.add_argument('--postgres-fanout', action='store_true', help='Check an independent PostgreSQL 17.12 subscription')
    parser.add_argument('--dev-container', help='Execute the exact deployed JAR in a RivoMesh Docker container')
    parser.add_argument('--recovery-boundaries', action='store_true',
                        help='Also test rollback exclusion and replacement of the capture instance in the disposable database')
    args = parser.parse_args()
    if args.recovery_boundaries and (args.dev_container or args.scoped_logins or not args.postgres_fanout):
        parser.error('boundary checks require standalone fan-out and disposable administrator login')
    if os.environ.get('ACCEPT_EULA') != 'Y':
        parser.error('The operator must set ACCEPT_EULA=Y for this disposable Developer instance')
    architecture = platform.machine().lower()
    docker_platform = subprocess.check_output(
        ['docker', 'info', '--format', '{{.OSType}}/{{.Architecture}}'], text=True, timeout=30).strip()
    if not args.emulated and (architecture not in ('amd64', 'x86_64')
                              or docker_platform not in ('linux/amd64', 'linux/x86_64')):
        parser.error('Native qualification requires an x86-64 host and a Linux x86-64 Docker daemon')
    artifact, driver = (path.resolve(strict=True) for path in (args.artifact, args.jdbc_driver))
    output = args.output.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    name = 'rivo-sqlserver-' + secrets.token_hex(5)
    password = 'RvAa9' + secrets.token_hex(16)
    reader_password = 'RvAa9' + secrets.token_hex(16) if args.scoped_logins else password
    writer_password = 'RvAa9' + secrets.token_hex(16) if args.scoped_logins else password
    postgres_password = secrets.token_hex(24)
    env = dict(os.environ, MSSQL_SA_PASSWORD=password, SQLCMDPASSWORD=password,
               RIVO_SQL_READER_PASSWORD=reader_password, RIVO_SQL_WRITER_PASSWORD=writer_password,
               POSTGRES_PASSWORD=postgres_password)
    reader = 'capture_reader' if args.scoped_logins else 'sa'
    writer = 'replica_writer' if args.scoped_logins else 'sa'
    postgres = name + '-pg'
    image = args.image or IMAGES[args.release]
    manifest = {'status': 'FAIL', 'release': args.release, 'image': image, 'checks': [],
                'artifactSha256': hashlib.sha256(artifact.read_bytes()).hexdigest(),
                'driverSha256': hashlib.sha256(driver.read_bytes()).hexdigest(),
                'executionMode': 'AMD64_EMULATION' if args.emulated else 'NATIVE_AMD64',
                'hostArchitecture': architecture, 'dockerPlatform': docker_platform,
                'scopedLogins': args.scoped_logins, 'postgresFanout': args.postgres_fanout}
    worker = None
    dev = args.dev_container
    work = '/tmp/' + name
    dev_command = ('docker', 'exec', '-e', 'RIVO_SQL_READER_PASSWORD', '-e', 'RIVO_SQL_WRITER_PASSWORD')
    if args.postgres_fanout:
        dev_command += ('-e', 'POSTGRES_PASSWORD')
    if dev:
        dev_command += (dev,)

    def cmd(*command, sql=None, check=True):
        return subprocess.run(command, text=True, input=sql, capture_output=True, check=check, timeout=60, env=env)

    def sql(text, database='master'):
        return cmd('docker', 'exec', '-i', '-e', 'SQLCMDPASSWORD', name, 'sh', '-c',
                   'tool=/opt/mssql-tools18/bin/sqlcmd; '
                   'if [ ! -x "$tool" ]; then tool=/opt/mssql-tools/bin/sqlcmd; fi; '
                   'exec "$tool" -S localhost -U sa -C -b -h -1 -W -d "$1"',
                   'sql', database, sql='SET NOCOUNT ON;\nGO\n' + text + '\nGO\n').stdout.strip()

    def pg(text):
        return cmd('docker', 'exec', '-i', postgres, 'psql', '-XAtq', '-v', 'ON_ERROR_STOP=1',
                   '-U', 'postgres', '-d', 'postgres', sql=text + '\n').stdout.strip()

    def redact(value):
        for secret in (password, reader_password, writer_password, postgres_password):
            value = value.replace(secret, '[REDACTED]')
        return value

    def await_until(probe, label, seconds=120):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            try:
                if probe():
                    return
            except subprocess.CalledProcessError:
                pass
            time.sleep(1)
        raise AssertionError(label)

    def checked(label):
        manifest['checks'].append(label)
        print('PASS ' + label, flush=True)

    def java(command, *extra):
        if dev:
            return (*dev_command, 'java', '-cp',
                    '/app/rivomesh.jar:' + work + '/mssql.jar', 'io.github.rivomesh.Main',
                    command, work + '/pipeline.yml', *extra)
        return (args.java, '-cp', os.pathsep.join((str(artifact), str(driver))), 'io.github.rivomesh.Main',
                command, str(output/'pipeline.yml'), *extra)

    def start():
        nonlocal worker
        launch = java('run')
        if dev:
            launch = (*dev_command, 'sh', '-c', 'echo $$ > "$1"; shift; exec "$@"', 'worker',
                      work + '/worker.pid', *launch[len(dev_command):])
        with (output/'worker.log').open('a') as log:
            worker = subprocess.Popen(launch, env=env, stdout=log, stderr=subprocess.STDOUT)

    def stop():
        nonlocal worker
        if worker is not None:
            if dev and worker.poll() is None:
                cmd('docker', 'exec', dev, 'sh', '-c', 'test -r "$1" && kill -KILL "$(cat "$1")"',
                    'worker', work + '/worker.pid', check=False)
            if worker.poll() is None:
                worker.kill()
            worker.wait(timeout=15)
            worker = None

    try:
        manifest['imageId'] = cmd('docker', 'image', 'inspect', '--format', '{{.Id}}', image).stdout.strip()
        network = []
        if dev:
            dev_jar = cmd('docker', 'exec', dev, 'sha256sum', '/app/rivomesh.jar').stdout.split()[0]
            if dev_jar != manifest['artifactSha256']:
                raise AssertionError('The local fixture artifact differs from the deployed artifact')
            cmd('docker', 'exec', dev, 'mkdir', work)
            cmd('docker', 'cp', str(driver), dev + ':' + work + '/mssql.jar')
            network = ['--network', 'rivomesh-dev_default']
            manifest['devContainer'] = dev
        if args.postgres_fanout:
            cmd('docker', 'run', '-d', '--name', postgres, '--pull=never', '-e', 'POSTGRES_PASSWORD',
                '-p', '127.0.0.1::5432', *network, 'postgres:17.12')
        cmd('docker', 'run', '-d', '--name', name, '--pull=never', '--platform', 'linux/amd64',
            '-e', 'ACCEPT_EULA', '-e', 'MSSQL_SA_PASSWORD', '-e', 'MSSQL_AGENT_ENABLED=true',
            '-e', 'MSSQL_PID=Developer', '-p', '127.0.0.1::1433', *network, image)
        def ready():
            state = cmd('docker', 'inspect', '--format', '{{.State.Status}}', name).stdout.strip()
            if state in ('exited', 'dead'):
                raise AssertionError('SQL Server exited during engine startup')
            return sql('SELECT 1;') == '1'
        await_until(ready, 'SQL Server startup', 240)
        version = sql("SELECT CONVERT(varchar(32),SERVERPROPERTY('ProductVersion'));")
        if version.split('.')[0] != str(MAJORS[args.release]):
            raise AssertionError('Container engine release differs from qualification profile')
        manifest['version'] = version
        manifest['edition'] = sql("SELECT CONVERT(varchar(64),SERVERPROPERTY('Edition'));")
        sql('CREATE DATABASE sales;\nGO\nCREATE DATABASE replica;\nGO\nALTER DATABASE sales SET ALLOW_SNAPSHOT_ISOLATION ON;')
        sql('''
            EXEC sys.sp_cdc_enable_db;
            CREATE TABLE dbo.orders(id BIGINT NOT NULL PRIMARY KEY, price DECIMAL(30,10), title NVARCHAR(40));
            CREATE TABLE dbo.tags(label NVARCHAR(40) NOT NULL);
            CREATE TABLE dbo.rivomesh_cdc_fence(id UNIQUEIDENTIFIER NOT NULL PRIMARY KEY);
            EXEC sys.sp_cdc_enable_table @source_schema=N'dbo',@source_name=N'orders',@role_name=NULL;
            EXEC sys.sp_cdc_enable_table @source_schema=N'dbo',@source_name=N'tags',@role_name=NULL,@supports_net_changes=0;
            EXEC sys.sp_cdc_enable_table @source_schema=N'dbo',@source_name=N'rivomesh_cdc_fence',@role_name=NULL;
            BEGIN TRAN;
            INSERT INTO dbo.orders VALUES(1,12345678901234567890.1234567890,N'中文');
            INSERT INTO dbo.tags VALUES(N'duplicate'),(N'duplicate');
            COMMIT;
        ''', 'sales')
        if args.scoped_logins:
            sql(f"""
                CREATE LOGIN {reader} WITH PASSWORD='{reader_password}';
                CREATE LOGIN {writer} WITH PASSWORD='{writer_password}';
                """)
            sql(f"""
                CREATE USER {reader} FOR LOGIN {reader};
                GRANT SELECT ON OBJECT::dbo.orders TO {reader};
                GRANT SELECT ON OBJECT::dbo.tags TO {reader};
                GRANT SELECT, INSERT ON OBJECT::dbo.rivomesh_cdc_fence TO {reader};
                GRANT SELECT ON SCHEMA::cdc TO {reader};
                """, 'sales')
            sql(f"""
                CREATE USER {writer} FOR LOGIN {writer};
                GRANT CREATE SCHEMA, CREATE TABLE TO {writer};
                """, 'replica')
        await_until(lambda: sql('SELECT COUNT(*) FROM cdc.dbo_orders_CT;', 'sales') == '1', 'SQL Agent captures the initial changes')
        port = cmd('docker', 'port', name, '1433/tcp').stdout.strip().rsplit(':', 1)[1]
        def url(db):
            endpoint = name + ':1433' if dev else 'localhost:' + port
            return f'jdbc:sqlserver://{endpoint};databaseName={db};encrypt=true;trustServerCertificate=true;loginTimeout=5'
        config = dict(formatVersion=1, pipelineId='sqlserver_native', leaseMillis=3000, heartbeatMillis=300,
                      pollIntervalMillis=100, source=dict(type='SQLSERVER', database='sales', clusterId='sales_sqlserver',
                      expectedVersion=version, topology='SINGLE', username=reader, password='${RIVO_SQL_READER_PASSWORD}',
                      sqlserver=dict(url=url('sales'), tables=['dbo.orders', 'dbo.tags'])), databases=['dbo'],
                      journal=dict(mode='LOCAL', path='journal'), targets=[dict(id='sql', product='SQLSERVER',
                      url=url('replica'), username=writer, password='${RIVO_SQL_WRITER_PASSWORD}', metadataSchema='rm_meta',
                      mappings={'dbo': 'sales_replica'})])
        if args.postgres_fanout:
            await_until(lambda: pg('SELECT 1;') == '1', 'PostgreSQL startup')
            address = (postgres + ':5432' if dev else 'localhost:' +
                       cmd('docker', 'port', postgres, '5432/tcp').stdout.strip().rsplit(':', 1)[1])
            config['targets'].append(dict(id='pg', product='POSTGRESQL',
                                          url=f'jdbc:postgresql://{address}/postgres?connectTimeout=5',
                                          username='postgres', password='${POSTGRES_PASSWORD}',
                                          metadataSchema='rm_meta', mappings={'dbo': 'sales_replica'}))
            manifest['postgresVersion'] = pg('SHOW server_version;').split()[0]
        (output/'pipeline.yml').write_text(json.dumps(config))
        if dev:
            cmd('docker', 'exec', '-i', dev, 'sh', '-c', 'cat > "$1"', 'config', work + '/pipeline.yml', sql=json.dumps(config))
        cmd(*java('check'))
        start()
        business = """SELECT CONCAT(id,'|',price,'|',UNICODE(LEFT(title,1))) FROM sales_replica.orders ORDER BY id;"""
        tags = 'SELECT COUNT(*) FROM sales_replica.tags;'
        snapshots = "SELECT snapshot_id FROM rm_meta.rm_sink_table WHERE snapshot_state='COMPLETE' ORDER BY table_id;"
        first = '1|12345678901234567890.1234567890|20013'
        await_until(lambda: sql(business, 'replica') == first and sql(tags, 'replica') == '2'
                    and len(sql(snapshots, 'replica').splitlines()) == 2, 'Native snapshots, decimal and Unicode')
        snapshot_ids = sql(snapshots, 'replica')
        pg_business = "SELECT id || '|' || price || '|' || ascii(left(title,1)) FROM sales_replica.orders ORDER BY id;"
        if args.postgres_fanout:
            await_until(lambda: pg(pg_business) == first and pg(tags) == '2', 'PostgreSQL snapshot matches SQL Server')
        if args.scoped_logins:
            checked('Separate restricted CDC and JDBC writer logins bootstrap and publish business rows')
        checked('CDC fence, distinct schemas, exact decimal, Unicode, and keyless duplicate snapshots')
        if args.recovery_boundaries:
            sql("BEGIN TRAN; INSERT INTO dbo.orders VALUES(91,1,N'aborted'); ROLLBACK TRAN;", 'sales')
        sql("BEGIN TRAN; UPDATE dbo.orders SET id=2 WHERE id=1; DELETE TOP(1) FROM dbo.tags; COMMIT;", 'sales')
        second = first.replace('1|', '2|', 1)
        await_until(lambda: sql(business, 'replica') == second and sql(tags, 'replica') == '1', 'Cross-table transaction')
        if args.postgres_fanout:
            await_until(lambda: pg(pg_business) == second and pg(tags) == '1', 'PostgreSQL receives the same cross-table transaction')
        if args.recovery_boundaries:
            if sql("SELECT COUNT(*) FROM cdc.dbo_orders_CT WHERE id=91", 'sales')!='0':
                raise AssertionError('aborted insert appeared before committed transaction')
            checked('Rolled back insert excluded from CDC and both target readbacks')
        checked('Cross-table commit, primary key move and one keyless deletion')

        stop()
        sql("UPDATE dbo.orders SET title=N'next' WHERE id=2;", 'sales')
        start()
        third = second.rsplit('|', 1)[0] + '|110'
        await_until(lambda: sql(business, 'replica') == third and sql(snapshots, 'replica') == snapshot_ids, 'Worker restart')
        checked('Worker restarts from the original LSN and snapshot receipts')

        sql('ALTER DATABASE replica SET OFFLINE WITH ROLLBACK IMMEDIATE;')
        sql("UPDATE dbo.orders SET title=N'after-offline' WHERE id=2;", 'sales')
        await_until(lambda: 'TARGET_RETRYING sql ' in (output/'worker.log').read_text(),
                    'Target outage enters connection retry while delivery stays pending', 45)
        third = second.rsplit('|', 1)[0] + '|97'
        if args.postgres_fanout:
            await_until(lambda: pg(pg_business) == third, 'PostgreSQL advances during the SQL Server outage', 45)
            checked('PostgreSQL receives the transaction while its SQL Server peer remains offline')
        sql('ALTER DATABASE replica SET ONLINE;')
        await_until(lambda: sql(business, 'replica') == third and sql(snapshots, 'replica') == snapshot_ids, 'Target outage recovery')
        checked('Target database returns and the original journal delivers the pending transaction')

        sql('ALTER TABLE sales_replica.orders ADD CONSTRAINT rm_trial_guard CHECK(id<10);', 'replica')
        receipt = "SELECT CONCAT(stream_seq,'|',transaction_hash) FROM rm_meta.rm_sink_job;"
        original_receipt = sql(receipt, 'replica')
        order_title = "SELECT title FROM sales_replica.orders WHERE id=2;"
        inserted_title = "SELECT title FROM sales_replica.orders WHERE id=11;"
        sql("BEGIN TRAN; UPDATE dbo.orders SET title=N'atomic' WHERE id=2;"
            "INSERT INTO dbo.orders VALUES(11,1,N'blocked'); COMMIT;", 'sales')
        paused = {}
        def pause():
            result = next(item for item in json.loads(cmd(*java('status')).stdout)['subscriptions'] if item['id'] == 'sql')
            if result['state'] != 'PAUSED':
                return False
            paused.update(result)
            return True
        await_until(pause, 'Target SQL error pauses its subscription')
        if (sql(order_title, 'replica') != 'after-offline' or sql(inserted_title, 'replica')
                or sql(receipt, 'replica') != original_receipt):
            raise AssertionError('A failed SQL transaction partially updated earlier rows')
        if args.postgres_fanout:
            await_until(lambda: pg(order_title) == 'atomic' and pg(inserted_title) == 'blocked',
                        'PostgreSQL receives the original transaction while its SQL Server peer is paused')
            checked('PostgreSQL commits both changes while its SQL Server peer rolls back and pauses')
        sql('ALTER TABLE sales_replica.orders DROP CONSTRAINT rm_trial_guard;', 'replica')
        cmd(*java('resume', 'sql', str(paused['errorGeneration'])))
        await_until(lambda: sql(order_title, 'replica') == 'atomic' and sql(inserted_title, 'replica') == 'blocked'
                    and sql(receipt, 'replica') != original_receipt,
                    'Original transaction retry')
        checked('Target SQL error rolls back business changes and retries the original transaction')
        stop()
        if args.recovery_boundaries:
            shutil.copytree(output/'journal',output/'before-gap')
            before=(sql(business,'replica'),pg(pg_business),sql(receipt,'replica'))
        sql("INSERT INTO dbo.orders VALUES(12,1,N'lost');", 'sales')
        sql("INSERT INTO dbo.orders VALUES(13,1,N'new-low-water-mark');", 'sales')
        await_until(lambda: sql("SELECT COUNT(*) FROM cdc.dbo_orders_CT WHERE id IN (12,13);", 'sales') == '2',
                    'CDC captures transactions while the Worker is stopped')
        sql("""
            DECLARE @low binary(10) = (SELECT TOP(1) [__$start_lsn] FROM cdc.dbo_orders_CT
                                      WHERE id=13 ORDER BY [__$start_lsn] DESC);
            EXEC sys.sp_cdc_cleanup_change_table @capture_instance=N'dbo_orders', @low_water_mark=@low, @threshold=5000;
            """, 'sales')
        start()
        await_until(lambda: json.loads(cmd(*java('status')).stdout)['errorCode'] == 'SQLSERVER_CDC_RETENTION_GAP',
                    'Reject a cleanup gap at the original checkpoint')
        if len(sql(business, 'replica').splitlines()) != 2 or (args.postgres_fanout and len(pg(pg_business).splitlines()) != 2):
            raise AssertionError('The lost interval must not be silently skipped')
        checked('CDC cleanup overtakes the durable checkpoint and stops capture without moving the target')
        if args.recovery_boundaries:
            stop()
            (output/'journal').rename(output/'gap-journal')
            (output/'before-gap').rename(output/'journal')
            sql('''
                EXEC sys.sp_cdc_disable_table @source_schema=N'dbo',@source_name=N'tags',@capture_instance=N'dbo_tags';
                EXEC sys.sp_cdc_enable_table @source_schema=N'dbo',@source_name=N'tags',@role_name=NULL,@supports_net_changes=0;
            ''','sales')
            start()
            await_until(lambda: json.loads(cmd(*java('status')).stdout)['errorCode'] == 'SQLSERVER_SOURCE_AUTHORITY_CHANGED',
                        'Capture instance replacement must invalidate the original authority')
            if before!=(sql(business,'replica'),pg(pg_business),sql(receipt,'replica')):
                raise AssertionError('rejected capture moved the target')
            checked('Changed CDC capture identity rejected without moving either target')
        manifest['status'] = 'PASS'
    except (AssertionError, subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
        manifest['failure'] = redact(str(error) + '\n' + str(getattr(error, 'stderr', '')))
        raise
    finally:
        stop()
        if dev:
            cmd('docker', 'exec', dev, 'rm', '-r', work, check=False)
        if manifest['status'] != 'PASS':
            lines = cmd('docker', 'logs', '--tail', '80', name, check=False)
            (output/'database.log').write_text(redact(lines.stdout + lines.stderr))
        fixtures = [name, postgres] if args.postgres_fanout else [name]
        cmd('docker', 'rm', '-fv', *fixtures, check=False)
        manifest['fixtureRemoved'] = all(cmd('docker', 'container', 'inspect', container, check=False).returncode != 0
                                         for container in fixtures)
        (output/'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')


if __name__ == '__main__':
    main()
