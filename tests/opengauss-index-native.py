#!/usr/bin/env python3
"""Verify the index review on openGauss or isolated Huawei GaussDB Developer Edition."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import tempfile
import time
import zipfile


RELAY = """
import asyncio

async def copy(reader, writer):
    while data := await reader.read(65_536):
        writer.write(data)
        await writer.drain()

async def relay(client_r, client_w):
    server_w = None
    try:
        server_r, server_w = await asyncio.open_connection('target', 5432)
        print('RELAY_CONNECTED', flush=True)
        tasks = [asyncio.create_task(copy(client_r, server_w)),
                 asyncio.create_task(copy(server_r, client_w))]
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    except OSError:
        pass
    finally:
        client_w.close()
        if server_w is not None:
            server_w.close()

async def main():
    server = await asyncio.start_server(relay, '0.0.0.0', 5432)
    async with server:
        await server.serve_forever()

asyncio.run(main())
"""


def execute(*command, env=None, cwd=None, statement=None, checked=True, timeout=120):
    return subprocess.run(command, env=env, cwd=cwd, input=statement, text=True,
                          capture_output=True, check=checked, timeout=timeout)


def required(check, label, timeout=100):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(1)
    raise AssertionError(label + ' timed out')


def loopback_ports(count):
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for listener in sockets:
            listener.bind(('127.0.0.1', 0))
        return [listener.getsockname()[1] for listener in sockets]


def compose_services(options, source_port, target_port, directory):
    services = {
        'source': {
            'image': options.mysql_image, 'pull_policy': 'never', 'mem_limit': '1600m',
            'ports': [f'127.0.0.1:{source_port}:3306'],
            'environment': {'MYSQL_ROOT_PASSWORD': '${RM_INDEX_SOURCE_PASSWORD}', 'MYSQL_ROOT_HOST': '%'},
            'command': ['--server-id=101', '--log-bin=mysql-bin', '--binlog-format=ROW',
                        '--binlog-row-image=FULL', '--gtid-mode=ON', '--enforce-gtid-consistency=ON',
                        '--log-replica-updates=ON', '--binlog-transaction-compression=OFF'],
            'healthcheck': {
                'test': ['CMD-SHELL', 'MYSQL_PWD="$$MYSQL_ROOT_PASSWORD" mysql -h127.0.0.1 '
                                      '-uroot -e "SELECT 1" >/dev/null 2>&1'],
                'interval': '3s', 'timeout': '5s', 'retries': 65,
            },
        },
        'target': {
            'image': options.gauss_image, 'pull_policy': 'never', 'mem_limit': '2600m', 'shm_size': '512m',
            'ports': [f'127.0.0.1:{target_port}:5432'],
            'environment': {'GS_PASSWORD': '${RM_INDEX_TARGET_PASSWORD}', 'GS_DB': 'sync_test',
                            'GS_USERNAME': 'sync_test', 'GS_HOST_AUTH_METHOD': 'sha256',
                            'OTHER_PG_CONF': 'password_encryption_type = 2'},
            'healthcheck': {
                'test': ['CMD-SHELL', 'test "$$(cat /proc/1/comm)" = gaussdb && '
                        'su - omm -c \'gsql -d sync_test -c "SELECT 1"\' >/dev/null 2>&1'],
                'interval': '3s', 'timeout': '6s', 'retries': 65,
            },
        },
    }
    if options.huawei_developer:
        services['target'] = {
            'image': options.gauss_image, 'pull_policy': 'never', 'mem_limit': '2600m', 'shm_size': '512m',
            'ports': [f'127.0.0.1:{target_port}:5432'],
            'volumes': ['developer-data:/data', str(directory/'developer-password')+':/run/secrets/db-password:ro'],
            'healthcheck': {
                'test': ['CMD-SHELL', 'exec runuser -u omm -- /opt/gauss/bin/gsql -X -q -A -t '
                                      '-d postgres -c "SELECT 1" >/dev/null 2>&1'],
                'interval': '3s', 'timeout': '6s', 'retries': 65,
            },
        }
    return services


def pipeline_configuration(source_port, target_ports, database, schema):
    addresses = ','.join(f'127.0.0.1:{port}' for port in target_ports)
    return {
        'formatVersion': 1, 'pipelineId': f'gauss-index-{database}', 'nodeId': 'native-worker',
        'databases': [database],
        'source': {'type': 'MYSQL', 'clusterId': 'native-index-source', 'host': '127.0.0.1',
                   'port': source_port, 'username': 'root', 'password': '${RM_INDEX_SOURCE_PASSWORD}',
                   'serverId': 652113 if database == 'sales' else 652114},
        'journal': {'mode': 'LOCAL', 'path': f'{database}-journal'},
        'targets': [{'id': 'gauss', 'product': 'GAUSS', 'uniquePolicy': 'DOWNGRADE_BUSINESS',
                     'url': f'jdbc:postgresql://{addresses}/sync_test'
                            '?prepareThreshold=0&connectTimeout=5&socketTimeout=15',
                     'username': 'sync_test', 'password': '${RM_INDEX_TARGET_PASSWORD}',
                     'metadataSchema': f'{schema}_meta', 'mappings': {database: schema}}],
        'chunkSize': 2, 'leaseMillis': 9000, 'heartbeatMillis': 1500,
        'pollIntervalMillis': 150, 'retryDelayMillis': 1000,
    }


def catalog_rows(gauss, prefix):
    result = gauss(f"""
        SELECT ns.nspname, tbl.relname, idx.relname, idx.oid, am.amname,
            CASE WHEN i.indisprimary THEN 'Y' ELSE 'N' END,
            CASE WHEN i.indisunique THEN 'Y' ELSE 'N' END,
            CASE WHEN i.indisvalid AND i.indisready THEN 'Y' ELSE 'N' END,
            pg_get_indexdef(i.indexrelid,1,true),
            CASE WHEN i.indnatts>=2 THEN pg_get_indexdef(i.indexrelid,2,true) ELSE '-' END,
            CASE WHEN i.indnatts>=3 THEN pg_get_indexdef(i.indexrelid,3,true) ELSE '-' END
        FROM pg_catalog.pg_index i
        JOIN pg_catalog.pg_class tbl ON tbl.oid=i.indrelid
        JOIN pg_catalog.pg_namespace ns ON ns.oid=tbl.relnamespace
        JOIN pg_catalog.pg_class idx ON idx.oid=i.indexrelid
        JOIN pg_catalog.pg_am am ON am.oid=idx.relam
        WHERE (ns.nspname='replica' AND tbl.relname='customers')
           OR (ns.nspname='replica_meta' AND tbl.relname IN ('{prefix}job','{prefix}table'))
        ORDER BY ns.nspname,tbl.relname,idx.relname;
    """)
    indexes = []
    for line in result.stdout.splitlines():
        schema, table, name, oid, method, primary, unique, ready, *columns = line.split('|')
        indexes.append({'schema': schema, 'table': table, 'name': name, 'oid': int(oid),
                        'method': method, 'primary': primary == 'Y', 'unique': unique == 'Y',
                        'ready': ready == 'Y',
                        'columns': [column.strip('"') for column in columns if column != '-']})
    return indexes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact', type=Path, required=True)
    parser.add_argument('--java', default='java')
    parser.add_argument('--mysql-image', default='mysql:8.4')
    parser.add_argument('--gauss-image', required=True, help='Locally available Gauss image')
    parser.add_argument('--gauss-version', help='Required server version substring')
    parser.add_argument('--huawei-developer', action='store_true',
                        help='Use the Huawei developer binary in a local image accepting /run/secrets/db-password and /data')
    parser.add_argument('--table-route', action='store_true', help='Verify a renamed table and default route on Huawei Developer B')
    parser.add_argument('--external-journal', action='store_true', help='Store the journal in the native target database with its explicit product profile')
    parser.add_argument('--relay-image', default='python:3.13-slim')
    parser.add_argument('--output', type=Path, required=True)
    options = parser.parse_args()
    if options.table_route and not options.huawei_developer:
        parser.error('--table-route requires --huawei-developer')
    if os.sep in options.java:
        options.java = str(Path(options.java).resolve(strict=True))
    options.gauss_version = options.gauss_version or ('507.0.T1' if options.huawei_developer else '7.0.0-RC3')
    prefix = 'rm_sink_'
    target_product = 'GAUSSDB' if options.huawei_developer else 'OPENGAUSS'
    artifact, output = options.artifact.resolve(), options.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    environment = dict(os.environ, RM_INDEX_SOURCE_PASSWORD='Ri9!' + secrets.token_hex(20),
                       RM_INDEX_TARGET_PASSWORD='Ri8!' + secrets.token_hex(12))
    project = 'rivomesh-opengauss-index-' + secrets.token_hex(5)
    report = {'status': 'FAIL', 'project': project, 'checks': [], 'images': {},
              'targetProfile': 'HUAWEI_DEVELOPER_STANDALONE' if options.huawei_developer else 'OPENGAUSS',
              'artifactSha256': hashlib.sha256(artifact.read_bytes()).hexdigest(),
              'scriptSha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
              'runtimeVersion': execute(options.java, '-version').stderr.splitlines()[0]}
    driver = 'io.github.rivomesh.gaussdb.jdbc.Driver'
    with zipfile.ZipFile(artifact) as package:
        pom = package.read('META-INF/maven/org.opengauss/opengauss-jdbc/pom.properties').decode()
        report['gaussDriver'] = {'class':driver,
                                 'version':next(line[8:] for line in pom.splitlines() if line.startswith('version=')),
                                 'classSha256':hashlib.sha256(package.read(driver.replace('.','/')+'.class')).hexdigest()}

    def observed(message):
        report['checks'].append(message)
        print('PASS ' + message, flush=True)

    def evidence(name, data):
        (output / (name + '.json')).write_text(json.dumps(data, indent=2) + '\n')

    with tempfile.TemporaryDirectory(prefix='rivomesh-opengauss-index-') as directory:
        directory = Path(directory)
        profile = directory / 'compose.json'
        source_port, target_port, *extra_ports = loopback_ports(5 if options.huawei_developer and not options.table_route else 2)
        postgres_port = extra_ports[0] if extra_ports else None
        relay_ports = extra_ports[1:]
        jdbc_ports = relay_ports or [target_port]
        document = {'services': compose_services(options,source_port,target_port,directory)}
        if postgres_port:
            document['services']['postgres'] = {
                'image': 'postgres:17', 'pull_policy': 'never',
                'environment': {'POSTGRES_PASSWORD': '${RM_INDEX_SOURCE_PASSWORD}'},
                'ports': [f'127.0.0.1:{postgres_port}:5432'],
                'healthcheck': {'test': ['CMD', 'pg_isready', '-U', 'postgres', '-h', '127.0.0.1'],
                                'interval': '2s', 'timeout': '5s', 'retries': 45},
            }
        if options.huawei_developer:
            for name, port in zip(('relay-a', 'relay-b'), relay_ports):
                document['services'][name] = {
                    'image': options.relay_image, 'pull_policy': 'never', 'mem_limit': '80m',
                    'ports': [f'127.0.0.1:{port}:5432'],
                    'command': ['python', '-u', '-c', RELAY],
                }
            secret = directory/'developer-password'
            secret.write_text(environment['RM_INDEX_TARGET_PASSWORD']+'\n')
            secret.chmod(0o600)
            document['volumes'] = {'developer-data': {}}
        profile.write_text(json.dumps(document))
        compose_program = ('docker', 'compose', '--env-file', os.devnull,
                           '-p', project, '-f', str(profile))
        program = (options.java, '-Xmx384m', '-jar', str(artifact))
        worker = None
        compose_created = False

        def compose(*args, **kwargs):
            return execute(*compose_program, *args, cwd=directory, env=environment, **kwargs)

        def mysql(statement, checked=True):
            return compose('exec', '-T', 'source', 'sh', '-ec',
                           'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -h127.0.0.1 -uroot -N -B',
                           statement=statement, checked=checked)

        def gauss(statement, checked=True, database='sync_test'):
            if options.huawei_developer:
                return compose('exec','-T','target','runuser','-u','omm','--','/opt/gauss/bin/gsql',
                               '-X','-q','-A','-t','-v','ON_ERROR_STOP=1','-d',database,
                               statement=statement,checked=checked)
            return compose('exec', '-T', 'target', 'su', '-', 'omm', '-c',
                           'gsql -X -q -A -t -v ON_ERROR_STOP=1 -d sync_test',
                           statement=statement, checked=checked)

        def native_rows():
            result = gauss("""SELECT tenant_id, customer_id, coalesce(email,'<null>'),tier,region
                              FROM replica.customers ORDER BY tenant_id,customer_id;""", checked=False)
            return result.stdout.strip().splitlines() if result.returncode == 0 else None

        def snapshot():
            result = gauss(f"""SELECT snapshot_id,snapshot_state,next_part,row_count,last_part_hash
                              FROM replica_meta.{prefix}table;""", checked=False)
            rows = result.stdout.strip().split('|')
            return rows if result.returncode == 0 and len(rows) == 5 and rows[1] == 'COMPLETE' else None

        def receipt():
            line = gauss(f"""SELECT epoch,stream_seq,transaction_id,transaction_hash
                             FROM replica_meta.{prefix}job;""").stdout.strip()
            epoch, sequence, tx, digest = line.split('|')
            return {'epoch': int(epoch), 'sequence': int(sequence), 'transaction': tx, 'digest': digest}

        def start_worker(config, log_name):
            with (output / log_name).open('w') as stream:
                return subprocess.Popen((*program, 'run', str(config)), env=environment, cwd=directory,
                                        stdout=stream, stderr=subprocess.STDOUT)

        def stop_worker(*, abrupt=False):
            if worker is None or worker.poll() is not None:
                return
            if abrupt:
                worker.kill()
            else:
                worker.terminate()
            try:
                worker.wait(timeout=28)
            except subprocess.TimeoutExpired:
                worker.kill()
                worker.wait(timeout=6)

        def verify_table_route():
            nonlocal worker
            mysql('''CREATE DATABASE route_source;
                CREATE TABLE route_source.orders(id INT PRIMARY KEY, email VARCHAR(64) UNIQUE);
                CREATE TABLE route_source.fallback(id INT PRIMARY KEY, note VARCHAR(30));
                INSERT INTO route_source.orders VALUES(1,'first@example.test');
                INSERT INTO route_source.fallback VALUES(1,'initial');''')
            config = pipeline_configuration(source_port, jdbc_ports, 'route_source', 'route_default')
            config['targets'][0]['product'] = target_product
            config['source']['expectedVersion'] = report['versions']['source']
            config['targets'][0]['tableRoutes'] = [{
                'sourceDatabase': 'route_source', 'sourceTable': 'orders',
                'targetNamespace': 'route_archive', 'targetTable': 'order_ledger',
            }]
            task = directory / 'route.json'
            task.write_text(json.dumps(config))
            task.chmod(0o600)
            review = json.loads(execute(*program, 'check', str(task), env=environment, cwd=directory,
                                        timeout=40).stdout)['gaussIndexReview']
            assert review['state'] == 'REVIEWED' and review['tableMappings'] == 2, review
            email = next(item for item in review['entries'] if item['sourceIndex'] == 'email')
            assert email['action'] == 'DOWNGRADE_UNIQUE' and email['targetUnique'] is False, email

            def state():
                data = gauss('''SELECT string_agg(id || ':' || email,',' ORDER BY id) FROM route_archive.order_ledger;
                    SELECT string_agg(id || ':' || note,',' ORDER BY id) FROM route_default.fallback;
                    SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_class c
                        JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                        WHERE n.nspname='route_default' AND c.relname='orders') THEN 'unexpected' ELSE 'unwritten' END;
                    SELECT generation || '|' || stream_seq || '|' || coalesce(transaction_hash,'')
                        FROM route_default_meta.rm_sink_job;
                    SELECT table_id || '|' || snapshot_id || '|' || snapshot_state || '|' || row_count
                        FROM route_default_meta.rm_sink_table ORDER BY table_id;
                    SELECT n.nspname || '.' || t.relname || '|' || t.oid || '|' || i.indexrelid || '|'
                        || CASE WHEN i.indisprimary THEN 't' ELSE 'f' END || '|'
                        || CASE WHEN i.indisunique THEN 't' ELSE 'f' END || '|'
                        || CASE WHEN i.indisvalid THEN 't' ELSE 'f' END
                      FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class t ON t.oid=i.indrelid
                      JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
                     WHERE (n.nspname='route_archive' AND t.relname='order_ledger')
                        OR (n.nspname='route_default' AND t.relname='fallback') ORDER BY 1;''', checked=False)
                if data.returncode:
                    if not re.search(r'does not exist', data.stderr, re.I):
                        raise AssertionError(data.stderr.strip())
                    return None
                lines = data.stdout.strip().splitlines()
                report['lastObservedRouteProbe'] = lines
                if len(lines) != 9 or any('|COMPLETE|1' not in entry for entry in lines[4:6]):
                    return None
                generation, sequence, digest = lines[3].split('|')
                return {'rows': lines[:2], 'defaultOriginal': lines[2], 'generation': generation,
                        'sequence': int(sequence), 'digest': digest, 'snapshots': lines[4:6], 'indexIds': lines[6:]}

            def at(rows, cut):
                actual = state()
                return actual if actual and actual['rows'] == rows and actual['sequence'] == cut else None

            worker = start_worker(task, 'route-worker-initial.log')
            initial = required(lambda: at(['1:first@example.test', '1:initial'], 0), 'Snapshot on explicit and fallback routes', 60)
            assert initial['defaultOriginal'] == 'unwritten', initial
            order_indexes = [index for index in initial['indexIds'] if index.startswith('route_archive.order_ledger|')]
            assert [index.split('|')[-3:] for index in order_indexes].count(['f','f','t']) == 1, order_indexes
            assert [index.split('|')[-3:] for index in order_indexes].count(['t','t','t']) == 1, order_indexes
            observed('Explicit cross-schema rename and default route snapshot preserve the key and ordinary email index')

            mysql("START TRANSACTION; UPDATE route_source.orders SET email='second@example.test' WHERE id=1; "
                  "UPDATE route_source.fallback SET note='mixed' WHERE id=1; COMMIT;")
            first = required(lambda: at(['1:second@example.test', '1:mixed'], 1), 'Mixed native CDC receipt', 50)
            assert first['snapshots'] == initial['snapshots'] and first['indexIds'] == initial['indexIds'], first
            observed('One MySQL transaction writes both physical routes and advances the native receipt once')

            stop_worker(abrupt=True)
            compose('stop', '-t', '12', 'target')
            mysql("START TRANSACTION; INSERT INTO route_source.orders VALUES(2,'outage@example.test'); "
                  "INSERT INTO route_source.fallback VALUES(2,'outage'); COMMIT;")
            compose('up', '-d', '--no-recreate', '--wait', '--wait-timeout', '90', 'target', timeout=110)
            assert compose('ps', '-q', 'target').stdout.strip() == native_container and state() == first
            worker = start_worker(task, 'route-worker-reopened.log')
            final = required(lambda: at(['1:second@example.test,2:outage@example.test', '1:mixed,2:outage'], 2),
                             'Worker resumes the original routed receipt after restart', 60)
            for field in ('generation', 'snapshots', 'indexIds', 'defaultOriginal'):
                assert initial[field] == final[field], final
            assert re.fullmatch('[0-9a-f]{64}', final['digest']) and final['digest'] != first['digest'], final
            evidence('native-table-route', {'initial': initial, 'first': first, 'final': final, 'plannedIndex': email})
            report.pop('lastObservedRouteProbe', None)
            observed('Same target data and local journal preserve the generation, snapshots and native OIDs through restart')

        def pipeline(database, schema):
            task = pipeline_configuration(source_port, jdbc_ports, database, schema)
            task['targets'][0]['product'] = target_product
            if options.external_journal:
                task['journal'] = dict(mode='EXTERNAL', product=target_product,
                    url=task['targets'][0]['url'], username='sync_test',
                    password='${RM_INDEX_TARGET_PASSWORD}', namespace='sync_log')
            return task

        try:
            images = [options.mysql_image, options.gauss_image]
            if relay_ports: images.append(options.relay_image)
            if postgres_port: images.append('postgres:17')
            for name in images:
                image, arch = execute('docker', 'image', 'inspect', '-f',
                                      '{{.Id}}|{{.Architecture}}', name).stdout.strip().split('|')
                report['images'][name] = {'id': image, 'architecture': arch}
            compose_created = True
            compose('up', '-d', '--wait', '--wait-timeout', '320', timeout=345)
            assert compose('port','source','3306').stdout.strip() == f'127.0.0.1:{source_port}'
            assert compose('port','target','5432').stdout.strip() == f'127.0.0.1:{target_port}'
            native_container = compose('ps', '-q', 'target').stdout.strip()
            report['targetContainer'] = native_container
            if options.huawei_developer:
                password = environment['RM_INDEX_TARGET_PASSWORD']
                gauss(f"CREATE USER sync_test WITH PASSWORD '{password}';", database='postgres')
                gauss("CREATE DATABASE sync_test OWNER sync_test DBCOMPATIBILITY 'B';", database='postgres')
            report['versions'] = {'source': mysql('SELECT VERSION();').stdout.strip(),
                                  'target': gauss('SELECT version();').stdout.strip(),
                                  'targetMode': gauss('SHOW sql_compatibility;').stdout.strip()}
            assert report['versions']['source'].startswith('8.4.')
            assert options.gauss_version in report['versions']['target'], report['versions']
            observed('Exact Gauss server version and SQL compatibility mode recorded')
            if options.table_route:
                assert report['versions']['targetMode'] == 'B', report['versions']
                verify_table_route()
                report['status'] = 'PASS'
                return
            gauss("""
                CREATE TABLE rm3_probe_rows (id INT PRIMARY KEY, probe_token VARCHAR(36) NOT NULL);
                CREATE TABLE rm3_probe_receipts (id INT PRIMARY KEY, probe_token VARCHAR(36) NOT NULL);
                GRANT SELECT, INSERT, DELETE ON rm3_probe_rows, rm3_probe_receipts TO sync_test;
            """)
            transaction_probe = Path(__file__).resolve().parent / 'roles' / 'JdbcAtomicReceiptAcceptance.java'
            probe_environment = dict(environment, RIVOMESH_TEST_JDBC_DRIVER=driver,
                                     RIVOMESH_TEST_JDBC_URL=f'jdbc:postgresql://127.0.0.1:{target_port}/sync_test'
                                     '?prepareThreshold=0&connectTimeout=5&socketTimeout=15',
                                     RIVOMESH_TEST_JDBC_USER='sync_test',
                                     RIVOMESH_TEST_JDBC_PASSWORD=environment['RM_INDEX_TARGET_PASSWORD'])
            transaction_contract = execute(options.java, '--class-path', str(artifact), str(transaction_probe),
                                           env=probe_environment, cwd=directory, timeout=45).stdout.splitlines()
            assert transaction_contract[-1] == 'NATIVE_TRANSACTION_CONTRACT_ACCEPTED', transaction_contract
            assert gauss('SELECT (SELECT count(*) FROM rm3_probe_rows)+(SELECT count(*) FROM rm3_probe_receipts);').stdout.strip() == '0'
            evidence('native-transaction-contract', transaction_contract)
            observed('Business rows and receipts commit together and survive native duplicate-key rollback and reopen')
            mysql("""
                CREATE DATABASE sales;
                CREATE TABLE sales.customers (
                    tenant_id BIGINT NOT NULL, customer_id BIGINT NOT NULL, email VARCHAR(64),
                    tier INT NOT NULL, region INT NOT NULL,
                    PRIMARY KEY (tenant_id,customer_id), UNIQUE KEY uk_email (email),
                    KEY ix_rank (tier,region));
                INSERT INTO sales.customers VALUES (1,10,'first@example.test',1,2),
                    (2,10,NULL,3,4),(2,11,NULL,3,5);
                CREATE DATABASE prefix_scope;
                CREATE TABLE prefix_scope.prefix_customer
                    (id BIGINT NOT NULL PRIMARY KEY,email VARCHAR(64), KEY ix_prefix (email(12)));
                INSERT INTO prefix_scope.prefix_customer VALUES (12,'prefix@example.test');
            """)
            source_duplicate=mysql("""INSERT INTO sales.customers
                VALUES (9,10,'first@example.test',5,6);""", checked=False)
            assert source_duplicate.returncode != 0 and 'ERROR 1062' in source_duplicate.stderr
            observed('Source MySQL continues enforcing UNIQUE(email) while accepting multiple SQL NULLs')
            config = directory / 'sales.yml'
            sales_task = pipeline('sales','replica')
            if options.huawei_developer:
                sales_task['targets'][0]['product'] = 'GAUSSDB_DEVELOPER'
                if options.external_journal:
                    sales_task['journal']['product'] = 'GAUSSDB_DEVELOPER'
            config.write_text(json.dumps(sales_task))
            blocked_config = directory / 'blocked.yml'
            blocked_config.write_text(json.dumps(pipeline('prefix_scope','blocked_replica')))

            def check(file):
                result = execute(*program, 'check', str(file), env=environment, cwd=directory, checked=False)
                if result.returncode != 0:
                    detail = result.stderr.strip()
                    for key in ('RM_INDEX_SOURCE_PASSWORD', 'RM_INDEX_TARGET_PASSWORD'):
                        detail = detail.replace(environment[key], '[REDACTED]')
                    raise AssertionError('Pipeline check failed: ' + detail)
                return json.loads(result.stdout)['gaussIndexReview']

            review = check(config)
            evidence('index-check', review)
            assert review['state'] == 'REVIEWED' and review['tableMappings'] == 1
            assert review['indexCounts'] == {'supported':1,'downgradedUnique':1,'replacedGsi':0,
                                             'requiresPlan':0,'distributionPlanRequired':0}
            supported_indexes = {index['sourceIndex']: index for index in review['entries']}
            assert set(supported_indexes) == {'uk_email','ix_rank'}
            assert supported_indexes['uk_email']['action'] == 'DOWNGRADE_UNIQUE'
            assert supported_indexes['ix_rank']['action'] == 'CREATE'
            assert supported_indexes['uk_email']['columns'] == ['email']
            assert supported_indexes['ix_rank']['columns'] == ['tier','region']
            assert not gauss("SELECT nspname FROM pg_namespace WHERE nspname='replica';").stdout.strip()
            observed('The read-only check plans a nonunique email index and ordered two-column secondary index')

            worker = start_worker(config, 'worker-initial.log')
            original_snapshot = required(snapshot, 'First native snapshot')
            assert original_snapshot[2:4] == ['2','3'] and re.fullmatch(r'[0-9a-f]{64}',original_snapshot[4])
            assert native_rows() == ['1|10|first@example.test|1|2','2|10|<null>|3|4','2|11|<null>|3|5']
            indexes = catalog_rows(gauss, prefix)
            evidence('native-indexes-initial', indexes)
            methods = {'btree', 'ubtree'} if options.huawei_developer else {'btree'}
            assert len(indexes) == 5 and all(index['ready'] and index['method'] in methods for index in indexes), indexes
            business = {index['name']:index for index in indexes if index['table'] == 'customers'}
            assert len(business) == 3
            for plan in supported_indexes.values():
                index = business[plan['targetIndex']]
                assert index['columns'] == plan['columns']
                assert not index['primary'] and not index['unique'] and plan['targetUnique'] is False
            keys = {index['table']:index['columns'] for index in indexes if index['primary'] and index['unique']}
            assert keys == {'customers':['tenant_id','customer_id'],
                            f'{prefix}job':['pipeline_id','subscription_id'],
                            f'{prefix}table':['pipeline_id','subscription_id','table_id']}
            observed('Catalog matches the reviewed nonunique indexes and preserves business and receipt primary keys')

            mysql("""START TRANSACTION;
                     UPDATE sales.customers SET email='second@example.test' WHERE tenant_id=1 AND customer_id=10;
                     UPDATE sales.customers SET tenant_id=3 WHERE tenant_id=2 AND customer_id=10;
                     COMMIT;""")
            first_rows = ['1|10|second@example.test|1|2','2|11|<null>|3|5','3|10|<null>|3|4']
            required(lambda: native_rows() == first_rows, 'Composite key CDC')
            first = receipt()
            assert first['sequence'] > 0 and first['transaction'] and re.fullmatch(r'[0-9a-f]{64}',first['digest'])
            observed('One source transaction updates and moves only the intended composite keys')

            compose('stop', '-t', '25', 'target')
            stop_worker(abrupt=True)
            mysql("""START TRANSACTION;
                     DELETE FROM sales.customers WHERE tenant_id=2 AND customer_id=11;
                     INSERT INTO sales.customers VALUES (2,10,'third@example.test',9,8);
                     COMMIT;""")
            compose('up', '-d', '--no-recreate', '--wait', '--wait-timeout', '150', 'target', timeout=175)
            assert compose('ps','-q','target').stdout.strip() == native_container
            assert compose('port','target','5432').stdout.strip() == f'127.0.0.1:{target_port}'
            assert receipt() == first and snapshot() == original_snapshot and native_rows() == first_rows
            assert catalog_rows(gauss, prefix) == indexes
            observed('Original Gauss data keeps the native receipt, completed snapshot and physical index OIDs')

            if options.huawei_developer:
                config.write_text(json.dumps(pipeline('sales','replica')))
            worker = start_worker(config, 'worker-reopen.log')
            final_rows = ['1|10|second@example.test|1|2','2|10|third@example.test|9|8','3|10|<null>|3|4']
            required(lambda: native_rows() == final_rows, 'Receipt continuation after restart')
            second = receipt()
            assert second['sequence'] == first['sequence'] + 1 and second['epoch'] > first['epoch']
            assert second['transaction'] != first['transaction'] and second['digest'] != first['digest']
            assert snapshot() == original_snapshot and catalog_rows(gauss, prefix) == indexes
            evidence('native-resume', {'snapshot':original_snapshot,'first':first,'second':second,'rows':final_rows})
            observed('Worker reopens the original journal and advances exactly one native transaction without creating indexes')
            if options.huawei_developer:
                observed('Legacy Developer configuration resumes with the unified GAUSSDB identifier')
            if options.external_journal:
                assert gauss("SELECT COUNT(*) FROM sync_log.rm_job WHERE pipeline_id='gauss-index-sales'").stdout.strip() == '1'
                observed('The explicit ' + target_product + ' journal retains the original task history across database restart')

            if relay_ports:
                reopen_log = (output/'worker-reopen.log').read_text()
                assert f'/127.0.0.1:{relay_ports[0]}] Connection is established' in reopen_log
                relay_b_before = compose('logs', 'relay-b').stdout.count('RELAY_CONNECTED')
                compose('stop', '-t', '1', 'relay-a')
                mysql("UPDATE sales.customers SET tier=11 WHERE tenant_id=2 AND customer_id=10;")
                final_rows[1] = '2|10|third@example.test|11|8'
                required(lambda: native_rows() == final_rows, 'Same worker resumes via the second endpoint')
                after_relay = receipt()
                relay_b_after = compose('logs', 'relay-b').stdout.count('RELAY_CONNECTED')
                assert worker.poll() is None and relay_b_after > relay_b_before
                assert after_relay['sequence'] == second['sequence'] + 1
                if options.external_journal:
                    assert after_relay['epoch'] >= second['epoch']
                else:
                    assert after_relay['epoch'] == second['epoch']
                assert after_relay['digest'] != second['digest']
                assert snapshot() == original_snapshot and catalog_rows(gauss, prefix) == indexes
                evidence('endpoint-resume', {'model': 'TWO_RELAYS_ONE_STANDALONE_GAUSS',
                                             'before': second, 'after': after_relay, 'rows': final_rows,
                                             'newConnectionsOnSecondEndpoint': relay_b_after-relay_b_before})
                observed('The live worker switches TCP endpoints and advances the original native checkpoint once')
            stop_worker()

            blocked_review = check(blocked_config)
            evidence('blocked-index-check', blocked_review)
            assert blocked_review['state'] == 'REQUIRES_PLAN' and len(blocked_review['entries']) == 1
            entry = blocked_review['entries'][0]
            assert entry['sourceIndex'] == 'ix_prefix' and entry['action'] == 'REQUIRES_PLAN'
            assert entry['reason'] == 'EXPRESSION_PREFIX_ORDER_OR_METHOD_UNSUPPORTED'
            blocked_log = output / 'worker-blocked.log'
            worker = start_worker(blocked_config, blocked_log.name)
            required(lambda: 'TARGET_PAUSED gauss INDEX_CONVERSION_REQUIRES_PLAN' in blocked_log.read_text(),
                     'Prefix index worker refusal')
            assert not gauss("SELECT nspname FROM pg_namespace WHERE nspname='blocked_replica';").stdout.strip()
            observed('Unsupported MySQL prefix index is reported and the writer refuses business DDL')
            stop_worker()

            mysql("""
                CREATE DATABASE keyless_source;
                CREATE TABLE keyless_source.events (value INT, payload JSON);
                INSERT INTO keyless_source.events VALUES
                    (7,JSON_OBJECT('tag','original')),(7,JSON_OBJECT('tag','original')),
                    (8,JSON_OBJECT('tag','survivor'));
            """)
            keyless_config = directory / 'keyless.yml'
            keyless_config.write_text(json.dumps(pipeline('keyless_source', 'keyless_copy')))
            worker = start_worker(keyless_config, 'worker-keyless.log')

            def keyless_rows():
                result=gauss("""SELECT value,payload->>'tag',COUNT(*) FROM keyless_copy.events
                                GROUP BY value,payload->>'tag' ORDER BY value;""",checked=False)
                return result.stdout.strip().splitlines() if result.returncode == 0 else None

            initial=['7|original|2','8|survivor|1']
            required(lambda:keyless_rows()==initial,'Initial duplicate JSON rows in openGauss')
            keyless_snapshot=gauss(f'SELECT snapshot_id FROM keyless_copy_meta.{prefix}table').stdout.strip()
            assert keyless_snapshot
            assert gauss("""SELECT COUNT(*) FROM pg_catalog.pg_index
                            WHERE indrelid='keyless_copy.events'::regclass AND indisprimary AND indisunique""").stdout.strip()=='1'
            observed('Gauss target retains two identical source rows with a separate stable row identity')

            mysql("""UPDATE keyless_source.events SET value=9,payload=JSON_OBJECT('tag','changed')
                     WHERE value=7 LIMIT 1;""")
            required(lambda:keyless_rows()==['7|original|1','8|survivor|1','9|changed|1'],
                     'openGauss updates exactly one keyless occurrence')
            before_restart=gauss(f'SELECT stream_seq FROM keyless_copy_meta.{prefix}job').stdout.strip()
            stop_worker(abrupt=True)
            mysql('DELETE FROM keyless_source.events WHERE value=7 LIMIT 1;')
            worker=start_worker(keyless_config,'worker-keyless-reopen.log')
            required(lambda:keyless_rows()==['8|survivor|1','9|changed|1'],
                     'Original keyless journal resumes the pending delete')
            assert gauss(f'SELECT snapshot_id FROM keyless_copy_meta.{prefix}table').stdout.strip()==keyless_snapshot
            after_restart=gauss(f'SELECT stream_seq FROM keyless_copy_meta.{prefix}job').stdout.strip()
            assert int(after_restart)==int(before_restart)+1
            observed('Gauss target resumes the original keyless JSON snapshot and applies one retained delete')
            if options.huawei_developer:
                fixture = Path(__file__).resolve().parent / 'gauss' / 'ModeledGsiNative.java'
                model_url = pipeline_configuration(source_port, jdbc_ports, 'sales', 'replica')['targets'][0]['url']
                execute(options.java, '-Xmx192m', '-cp', str(artifact), str(fixture), model_url,
                        env=environment, cwd=directory)
                report['gsiFixtureSha256'] = hashlib.sha256(fixture.read_bytes()).hexdigest()
                observed('The sink writes modeled business GSI as a native ordinary index and refuses both identity cases')
                observed('The structure reader shows the modeled email index as nonunique and preserves composite key order')
                snapshot_task = pipeline_configuration(source_port, [target_port], 'replica', 'gauss_snapshot_mysql')
                snapshot_task.update(pipelineId='gauss-snapshot-source', sourceTables={'replica': ['customers']})
                snapshot_task['source'] = dict(type='GAUSSDB', clusterId='gauss-capture', database='sync_test',
                    username='sync_test', password='${RM_INDEX_TARGET_PASSWORD}', expectedVersion='507.0.T1',
                    postgresql=dict(url=f'jdbc:postgresql://127.0.0.1:{target_port}/sync_test?sslmode=disable'))
                snapshot_task['targets'] = [dict(id='mysql', product='MYSQL', syncMode='SNAPSHOT_ONLY',
                    url=f'jdbc:mysql://127.0.0.1:{source_port}/?sslMode=DISABLED&allowPublicKeyRetrieval=true',
                    username='root', password='${RM_INDEX_SOURCE_PASSWORD}', metadataSchema='gauss_snapshot_meta',
                    mappings={'replica': 'gauss_snapshot_mysql'})]
                snapshot_task['journal'] = dict(mode='LOCAL', path='gauss-source-journal')
                snapshot_config = directory / 'gauss-source.yml'
                snapshot_config.write_text(json.dumps(snapshot_task))
                execute(*program,'check',str(snapshot_config),env=environment,cwd=directory,timeout=50)
                execute(*program,'run',str(snapshot_config),env=environment,cwd=directory,timeout=100)
                assert mysql("SELECT concat_ws('|',tenant_id,customer_id,COALESCE(email,'<null>'),tier,region) "
                             "FROM gauss_snapshot_mysql.customers ORDER BY tenant_id,customer_id;").stdout.strip().splitlines() == final_rows
                execute(*program,'run',str(snapshot_config),env=environment,cwd=directory,timeout=50)
                assert mysql("SELECT count(*) FROM gauss_snapshot_mysql.customers").stdout.strip() == str(len(final_rows))
                observed('GaussDB source snapshots native BIGINT, nullable text and composite keys into MySQL and reopens without duplicates')
                snapshot_task['targets'][0]['syncMode'] = 'SNAPSHOT_AND_INCREMENTAL'
                snapshot_config.write_text(json.dumps(snapshot_task))
                rejected = execute(*program, 'check', str(snapshot_config), env=environment, cwd=directory, checked=False)
                assert rejected.returncode != 0 and 'GAUSSDB_SOURCE_SNAPSHOT_ONLY' in rejected.stderr
                observed('GaussDB Developer source rejects incremental capture before starting')
                gauss("""
                    CREATE TABLE replica.character_types (
                        id INT PRIMARY KEY, by_bytes VARCHAR(8), by_alias VARCHAR2(12),
                        by_characters NVARCHAR2(8), large_text CLOB
                    );
                    INSERT INTO replica.character_types VALUES
                        (1,'高高','高高高高','高高高高高高高高',repeat('文',2000)::clob);
                    GRANT SELECT ON replica.character_types TO sync_test;
                """)
                too_long = gauss("INSERT INTO replica.character_types(id,by_bytes) VALUES (2,'高高高');", checked=False)
                assert too_long.returncode != 0 and 'value too long' in too_long.stderr
                snapshot_task.update(pipelineId='gauss-character-types', sourceTables={'replica': ['character_types']},
                                     journal=dict(mode='LOCAL', path='gauss-character-journal'))
                snapshot_task['targets'] = [dict(id='pg', product='POSTGRESQL', syncMode='SNAPSHOT_ONLY',
                    url=f'jdbc:postgresql://127.0.0.1:{postgres_port}/postgres',
                    username='postgres', password='${RM_INDEX_SOURCE_PASSWORD}', metadataSchema='gauss_type_meta',
                    mappings={'replica': 'gauss_type_copy'})]
                snapshot_config.write_text(json.dumps(snapshot_task))
                execute(*program, 'run', str(snapshot_config), env=environment, cwd=directory, timeout=100)
                types = compose('exec', '-T', 'postgres', 'psql', '-U', 'postgres', '-qAt', '-c', """
                    SELECT column_name, data_type, character_maximum_length
                    FROM information_schema.columns WHERE table_schema='gauss_type_copy' AND table_name='character_types' AND column_name<>'id'
                    ORDER BY ordinal_position;
                    SELECT length(by_bytes),octet_length(by_bytes),length(by_alias),octet_length(by_alias),
                           length(by_characters),octet_length(by_characters),length(large_text)
                    FROM gauss_type_copy.character_types;
                """).stdout.strip().splitlines()
                assert types == ['by_bytes|character varying|8','by_alias|character varying|12',
                                 'by_characters|character varying|8','large_text|text|','2|6|4|12|8|24|2000'], types
                observed('GaussDB VARCHAR, VARCHAR2, NVARCHAR2 and CLOB keep their declared PostgreSQL shapes and multilingual data')


            report['status'] = 'PASS'
        except Exception as failure:
            detail = str(failure)
            if isinstance(failure, subprocess.CalledProcessError):
                detail += '\n' + (failure.stdout or '') + '\n' + (failure.stderr or '')
            if compose_created:
                try:
                    logs=compose('logs','--no-color','--tail','40',checked=False,timeout=20)
                    detail+='\n'+logs.stdout
                except (OSError,subprocess.TimeoutExpired):
                    pass
            for key in ('RM_INDEX_SOURCE_PASSWORD','RM_INDEX_TARGET_PASSWORD'):
                detail = detail.replace(environment[key],'[REDACTED]')
            (output / 'failure.log').write_text(detail + '\n')
            raise
        finally:
            try:
                stop_worker()
            finally:
                if compose_created:
                    cleanup = compose('down','--volumes','--remove-orphans',checked=False,timeout=100)
                    report['cleanupExitCode'] = cleanup.returncode
                    if cleanup.returncode:
                        report['status'] = 'FAIL'
                evidence('manifest', report)
            if report.get('cleanupExitCode'):
                raise RuntimeError('Could not clean the openGauss fixture')


if __name__ == '__main__':
    main()
