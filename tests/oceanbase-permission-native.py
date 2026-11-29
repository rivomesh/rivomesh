#!/usr/bin/env python3
"""Check bounded OceanBase CE MySQL-tenant privilege plans on an isolated fixture."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler, Request


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ('artifact', 'java', 'output'):
        parser.add_argument('--' + arg, type=Path, required=True)
    parser.add_argument('--pg-bin', type=Path)
    parser.add_argument('--psql', type=Path)
    parser.add_argument('--probe-only', action='store_true')
    parser.add_argument('--verify-catalog', action='store_true', help='Check saved-connection native and projected relation details')
    parser.add_argument('--image', default='oceanbase/oceanbase-ce:4.3.5.6-106000012026040916')
    options = parser.parse_args()
    if not options.probe_only and (options.pg_bin is None or options.psql is None):
        parser.error('--pg-bin and --psql are required for workflow verification')
    fixture = 'rivomesh-cw07-oceanbase-' + secrets.token_hex(5)
    password = 'Rw8@' + secrets.token_hex(12)
    system_secret = 'Rt9@' + secrets.token_hex(12)
    environment = dict(os.environ, OB_TENANT_PASSWORD=system_secret, OB_SYS_PASSWORD=system_secret,
                       RIVO_OB_TEST_PASSWORD=password)

    def run(*args, sql=None, check=True, timeout=40):
        result = subprocess.run(args, text=True, capture_output=True, input=sql, env=environment, timeout=timeout)
        if check and result.returncode:
            raise RuntimeError((result.stdout + result.stderr).replace(password, '[fixture credential]')
                               .replace(system_secret, '[fixture credential]'))
        return result

    def target(statement, *, admin=True, check=True):
        credential = 'OB_TENANT_PASSWORD' if admin else 'RIVO_OB_TEST_PASSWORD'
        user = 'root@test' if admin else 'permit_writer@test'
        return run('docker', 'exec', '-i', '-e', credential, fixture, 'bash', '-c',
                   'export MYSQL_PWD="${!1}"\nexec obclient -h127.0.0.1 -P2881 -u "$2" -s -N',
                   'ob-permission-fixture', credential, user, sql=statement, check=check)

    # The engine cap, tenant profile and isolation are the documented mini-mode boundary for this test.
    with tempfile.TemporaryDirectory(prefix='rivo-ob-permissions-') as directory:
        temp = Path(directory)
        try:
            run('docker', 'run', '-d', '--pull=never', '--name', fixture, '--label', 'io.github.rivomesh.test=cw07-ob-permissions',
                '--memory=7680m', '--cpus=2', '-p', '127.0.0.1::2881', '-e', 'MODE=mini', '-e', 'OB_MEMORY_LIMIT=6G',
                '-e', 'OB_SYSTEM_MEMORY=1G', '-e', 'OB_TENANT_MEMORY_SIZE=2G', '-e', 'OB_TENANT_MIN_CPU=1',
                '-e', 'OB_DATAFILE_SIZE=2G', '-e', 'OB_LOG_DISK_SIZE=5G', '-e', 'OB_TENANT_LOG_DISK_SIZE=2G',
                '-e', 'OB_SYS_PASSWORD', '-e', 'OB_TENANT_PASSWORD', '-v', '/root/ob', '-v', '/root/.obd/cluster', options.image)
            headroom_deadline = time.monotonic() + 200
            while target('SELECT 1;', check=False).stdout.strip() != '1':
                running = run('docker', 'inspect', '--format', '{{.State.Running}}', fixture).stdout.strip()
                if running != 'true' or time.monotonic() >= headroom_deadline:
                    diagnostics = run('docker', 'logs', '--tail', '30', fixture, check=False)
                    raise RuntimeError('Isolated OceanBase fixture did not become ready: ' +
                        (diagnostics.stdout + diagnostics.stderr).replace(system_secret, '[fixture credential]'))
                time.sleep(2)

            target(f'''
CREATE DATABASE warehouse;
CREATE DATABASE fallback;
CREATE TABLE warehouse.routed_orders(id BIGINT NOT NULL PRIMARY KEY,note VARCHAR(56) NOT NULL);
INSERT INTO warehouse.routed_orders VALUES(2,'target');
CREATE USER 'permit_writer'@'%' IDENTIFIED BY '{password}';
GRANT SELECT ON warehouse.routed_orders TO 'permit_writer'@'%';
''')
            plan = {
                'SELECT': 'SELECT id,note FROM warehouse.routed_orders LIMIT 0',
                'INSERT': 'EXPLAIN INSERT INTO warehouse.routed_orders(id,note) SELECT id,note FROM warehouse.routed_orders WHERE 1=0',
                'UPDATE': 'EXPLAIN UPDATE warehouse.routed_orders SET id=id,note=note WHERE 1=0',
                'DELETE': 'EXPLAIN DELETE FROM warehouse.routed_orders WHERE 1=0',
            }
            denied_codes = {}
            for action in ('INSERT', 'UPDATE', 'DELETE'):
                result = target(plan[action] + ';', admin=False, check=False)
                matched = re.search(r'ERROR\s+(\d+)', result.stderr)
                if not result.returncode or not matched:
                    raise AssertionError(f'{action} was not rejected by a grant check in the native EXPLAIN')
                denied_codes[action] = int(matched.group(1))
            target("GRANT INSERT,UPDATE,DELETE ON warehouse.routed_orders TO 'permit_writer'@'%';")
            observed_plan_rows = [target(statement + ';', admin=False).stdout.strip() for statement in plan.values()]
            assert observed_plan_rows[0] == '' and all(observed_plan_rows[1:])
            target("REVOKE SELECT ON warehouse.routed_orders FROM 'permit_writer'@'%';")
            select_denied = target(plan['SELECT'] + ';', admin=False, check=False)
            match = re.search(r'ERROR\s+(\d+)', select_denied.stderr)
            assert select_denied.returncode and match
            denied_codes['SELECT'] = int(match.group(1))
            assert target('SELECT id,note FROM warehouse.routed_orders;').stdout.strip() == '2\ttarget'
            identity = target('SELECT VERSION(),@@ob_compatibility_mode,effective_tenant_id();', admin=False).stdout.strip().split('\t')
            assert len(identity) == 3 and 'oceanbase' in identity[0].lower() and identity[1] == 'MYSQL' and int(identity[2]) > 1, identity
            report = {'status': 'PASS', 'version': identity[0], 'mode': identity[1], 'tenantId': identity[2],
                      'permissionErrorCodes': denied_codes, 'observerMemoryLimitGiB': 6, 'containerLimitMiB': 7680,
                      'imageId': run('docker', 'inspect', '--format', '{{.Image}}', fixture).stdout.strip(),
                      'scope': 'NATIVE_EXPLAIN_CAPABILITY', 'businessUnchanged': True}
            if not options.probe_only:
                target("GRANT SELECT ON warehouse.routed_orders TO 'permit_writer'@'%';")
                endpoint = run('docker', 'port', fixture, '2881/tcp').stdout.strip()
                report.update(review_workflow(options, temp, target, run, endpoint, password))
            if options.verify_catalog:
                endpoint = run('docker', 'port', fixture, '2881/tcp').stdout.strip().splitlines()[0]
                report['relationCatalog'] = verify_catalog(options, temp, target, environment, endpoint, password)
        finally:
            owned = run('docker', 'inspect', '--format', '{{index .Config.Labels "io.github.rivomesh.test"}}', fixture, check=False)
            if not owned.returncode:
                assert owned.stdout.strip() == 'cw07-ob-permissions'
                run('docker', 'container', 'rm', '--force', '--volumes', fixture)
                assert run('docker', 'inspect', fixture, check=False).returncode != 0
    report['fixtureRemoved'] = True
    options.output.parent.mkdir(parents=True, exist_ok=True)
    options.output.write_text(json.dumps(report, indent=2) + '\n')
    print('PASS OceanBase CE native privilege planning and no application writes')


def verify_catalog(options, temp, target, environment, endpoint, password):
    secret = secrets.token_hex(24)
    target(f"""
CREATE DATABASE catalog_native;
CREATE DATABASE catalog_hidden;
CREATE TABLE catalog_hidden.private_orders(id INT NOT NULL PRIMARY KEY);
CREATE TABLE catalog_native.customer(id BIGINT UNSIGNED NOT NULL PRIMARY KEY);
CREATE TABLE catalog_native.orders(
 id BIGINT UNSIGNED NOT NULL PRIMARY KEY, customer_id BIGINT UNSIGNED,
 amount DECIMAL(9,2) DEFAULT 3.25 COMMENT 'Total',
 units INT DEFAULT 2, computed INT GENERATED ALWAYS AS (units*2) STORED, note VARCHAR(64),
 detail JSON, KEY amount_idx(amount), CONSTRAINT customer_ref FOREIGN KEY(customer_id) REFERENCES catalog_native.customer(id),
 CONSTRAINT valid_total CHECK (amount > 0)) COMMENT='Native orders';
CREATE VIEW catalog_native.order_view AS SELECT id,note FROM catalog_native.orders;
CREATE USER 'catalog_only'@'%' IDENTIFIED BY '{password}';
GRANT SELECT ON catalog_native.* TO 'catalog_only'@'%';
GRANT SHOW VIEW ON catalog_native.order_view TO 'catalog_only'@'%';
""")
    with socket.socket() as reservation:
        reservation.bind(('127.0.0.1', 0))
        port = reservation.getsockname()[1]
    config = temp / 'catalog.json'
    config.write_text(json.dumps({'bind': '127.0.0.1', 'port': port, 'autoStart': False,
                                  'authToken': '${RM_OCEANBASE_CATALOG_TOKEN}', 'dataDirectory': str(temp / 'catalog-state'),
                                  'tasksDirectory': str(temp / 'catalog-tasks')}))
    http = build_opener(ProxyHandler({}))

    def request(path, fields=None):
        req = Request(f'http://127.0.0.1:{port}{path}', headers={'Authorization': 'Bearer ' + secret,
                       'Content-Type': 'application/json'}, data=None if fields is None else json.dumps(fields).encode())
        try:
            response = http.open(req, timeout=18)
        except HTTPError as rejected:
            response = rejected
        with response:
            data = response.read()
            assert password.encode() not in data and secret.encode() not in data
            return response.status, json.loads(data)

    with (temp / 'catalog.log').open('w') as log:
        process = subprocess.Popen([options.java, '-Xmx192m', '-jar', options.artifact.resolve(), 'serve', config],
                                   stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                   env=environment | {'RM_OCEANBASE_CATALOG_TOKEN': secret})
        try:
            deadline = time.monotonic() + 20
            while True:
                try:
                    if request('/readyz')[0] == 200:
                        break
                except (URLError, OSError):
                    pass
                if time.monotonic() >= deadline:
                    raise RuntimeError('OceanBase catalog controller failed to become ready')
                time.sleep(0.25)
            status, connection = request('/api/connections', {'id': 'ocean', 'name': 'OceanBase fixture', 'product': 'OCEANBASE',
                'endpoint': f'jdbc:mysql://{endpoint}/?sslMode=DISABLED', 'username': 'catalog_only@test',
                'credential': password, 'roles': {'SINK': {}}})
            assert status == 201, (status, connection)
            base = '/api/v1/connections/ocean'
            binding = {'revision': connection['revision'], 'role': 'SINK'}
            status, tree = request(base + '/catalog?' + urlencode(binding))
            assert status == 200 and 'catalog_native' in [item['name'] for item in tree['items']], tree
            assert 'catalog_hidden' not in [item['name'] for item in tree['items']], tree
            route = base + '/relation?'
            selection = binding | {'catalog': 'catalog_native', 'table': 'orders'}
            status, response = request(route + urlencode(selection))
            assert status == 200, (status, response)
            detail = response['relation']
            assert detail['nativeSchema'] is None and detail['schema'] is None and detail['comment'] == 'Native orders', detail
            columns = {c['name']: c for c in detail['columns']}
            assert columns['amount']['nativeType'] == 'decimal(9,2)' and columns['amount']['comment'] == 'Total', columns['amount']
            assert 'units' in columns['computed']['generatedExpression'], columns['computed']
            parts = detail['constraintsAndIndexes']
            assert parts['primaryKeys'][0]['column'] == 'id', parts
            assert any(i['name'] == 'amount_idx' for i in parts['indexes']), parts
            assert any(fk['name'] == 'customer_ref' for fk in parts['foreignKeys']), parts
            assert any(c['name'] == 'valid_total' for c in parts['constraints']), parts
            status, projected = request(route + urlencode(selection | {'format': 'POSTGRESQL'}))
            assert status == 200 and projected['relation']['schema'] == 'public', projected
            mapping = {c['name']: c['projection'] for c in projected['relation']['columns']}
            assert mapping['id']['type'] == 'numeric(20,0)' and mapping['detail']['status'] == 'REVIEW_REQUIRED', mapping
            status, view = request(route + urlencode(selection | {'table': 'order_view'}))
            assert status == 200 and 'SELECT' in view['relation']['viewDefinition'].upper(), view
            assert request(route + urlencode(selection | {'catalog': 'catalog_hidden', 'table': 'private_orders'}))[0] == 400
            assert request(route + urlencode(selection | {'schema': 'public'}))[0] == 400
            assert request(route + urlencode(selection | {'revision': 'stale'}))[0] == 409
            with options.artifact.open('rb') as artifact:
                digest = hashlib.file_digest(artifact, 'sha256').hexdigest()
            print('PASS OceanBase MySQL-tenant native relation and bounded PostgreSQL projection', flush=True)
            return {'artifactSha256': digest, 'nativeAndPostgresql': True, 'exactScope': True,
                    'viewDefinition': True, 'formatIncludesConstraints': True}
        finally:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


def review_workflow(options, temp, target, run, endpoint, password):
    with socket.socket() as socket_hold:
        socket_hold.bind(('127.0.0.1', 0))
        pg_port = socket_hold.getsockname()[1]
    data = temp / 'pg'
    pgctl = options.pg_bin / 'pg_ctl'
    run(options.pg_bin / 'initdb', '-D', data, '-U', 'fixture_owner', '--encoding=UTF8', '--no-locale',
        '--auth-local=trust', '--auth-host=scram-sha-256')
    pg_settings = f'-h 127.0.0.1 -p {pg_port} -k {shlex.quote(str(temp))} -c wal_level=logical -c shared_buffers=24MB'
    run(pgctl, '-D', data, '-l', temp / 'postgres.log', '-o', pg_settings, '-w', 'start')
    try:
        def pg(statement):
            return run(options.psql, '-qXAt', '-v', 'ON_ERROR_STOP=1', '-U', 'fixture_owner', '-d', 'postgres',
                       '-p', str(pg_port), '-h', temp, sql=statement).stdout.strip()

        pg(f'''CREATE SCHEMA source;
              CREATE TABLE source.orders(id bigint PRIMARY KEY,note varchar(56));
              ALTER TABLE source.orders REPLICA IDENTITY FULL;
              CREATE PUBLICATION cw07_pub FOR TABLE source.orders;
              CREATE ROLE permit_reader LOGIN REPLICATION PASSWORD '{password}';
              GRANT USAGE ON SCHEMA source TO permit_reader;
              GRANT SELECT ON source.orders TO permit_reader;
              INSERT INTO source.orders VALUES (1,'source');''')
        root = Path(__file__).resolve().parents[1] / 'runtime/src/main/java/io/github/rivomesh'
        review = root / 'cdc/FlowPermissionReview.java'
        run(options.java.with_name('javac'), '--release', '21', '-cp', options.artifact, '-d', temp, review,
            root / 'PipelineEngine.java', root / 'SqlServerCdcSource.java')
        classpath = os.pathsep.join((str(temp), str(options.artifact.resolve())))
        config = temp / 'candidate.yml'
        config.write_text(json.dumps({
            'formatVersion': 1, 'pipelineId': 'oceanbase-permissions', 'nodeId': 'fixture',
            'source': {'type': 'POSTGRESQL', 'clusterId': 'cw07-publisher', 'database': 'postgres',
                       'topology': 'SINGLE', 'username': 'permit_reader', 'password': '${RIVO_OB_TEST_PASSWORD}',
                       'postgresql': {'url': f'jdbc:postgresql://127.0.0.1:{pg_port}/postgres', 'publication': 'cw07_pub'}},
            'databases': ['source'], 'journal': {'mode': 'LOCAL', 'path': './unused'},
            'targets': [{'id': 'oceanbase', 'product': 'OCEANBASE', 'metadataSchema': 'receipts',
                         'url': f'jdbc:mysql://{endpoint}/?useSSL=false&connectTimeout=3000&socketTimeout=10000',
                         'username': 'permit_writer@test', 'password': '${RIVO_OB_TEST_PASSWORD}',
                         'mappings': {'source': 'fallback'}, 'tableRoutes': [{'sourceDatabase': 'source', 'sourceTable': 'orders',
                                                                            'targetNamespace': 'warehouse', 'targetTable': 'routed_orders'}]}]
        }))
        states = {}

        def review_state(label):
            report = json.loads(run(options.java, '-Xmx128m', '-cp', classpath,
                                    'io.github.rivomesh.Main', 'check', config).stdout)['permissionReview']
            assert not report['truncated'], report
            rows = [row for row in report['checks'] if row['target'] == 'oceanbase']
            states[label] = rows
            return {(row['action'], row['object']): (row['state'], row['evidence']) for row in rows}

        job, snapshot, owner = (('RECEIPT_DML', name) for name in
                                ('receipts.rm3_sink_job', 'receipts.rm3_sink_table', 'warehouse._rivomesh_owner_v3'))
        business = ('TARGET_DML', 'warehouse.routed_orders')
        observed = ('OBSERVED', 'OCEANBASE_DML_PLANS_OBSERVED')
        missing_grant = ('BLOCKED', 'RELATION_GRANTS_MISSING')
        missing_objects = review_state('missingReceipts')
        assert ('TARGET_DDL', None) in missing_objects and missing_objects[('TARGET_DDL', None)][0] == 'NOT_ATTEMPTED'
        assert missing_objects[business] == observed, missing_objects
        fresh_objects = (('RECEIPT_DML', name) for name in
                         ('receipts.rm_sink_job', 'receipts.rm_sink_table', 'warehouse._rivomesh_owner'))
        assert all(missing_objects[key] == ('UNCONFIRMED', 'RELATION_MISSING_OR_UNSUPPORTED')
                   for key in fresh_objects), missing_objects
        assert target("SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='receipts';").stdout.strip() == '0'

        target('''
CREATE DATABASE receipts;
CREATE TABLE receipts.rm3_sink_job(pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,
    fingerprint VARCHAR(64) NOT NULL,generation VARCHAR(128) NOT NULL,epoch BIGINT NOT NULL,stream_seq BIGINT NOT NULL,
    transaction_id VARCHAR(512),transaction_hash VARCHAR(64),PRIMARY KEY(pipeline_id,subscription_id));
INSERT INTO receipts.rm3_sink_job VALUES('oceanbase-permissions','oceanbase',REPEAT('a',64),'retained',0,0,NULL,NULL);
CREATE TABLE receipts.rm3_sink_table(pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,
    table_id VARCHAR(64) NOT NULL,schema_version INT NOT NULL,schema_hash VARCHAR(64) NOT NULL,snapshot_id VARCHAR(36),
    snapshot_state VARCHAR(16),next_part INT NOT NULL,row_count BIGINT NOT NULL,last_part_hash VARCHAR(64),
    PRIMARY KEY(pipeline_id,subscription_id,table_id));
CREATE TABLE warehouse._rivomesh_owner_v3(table_name VARCHAR(128) PRIMARY KEY,pipeline_id VARCHAR(128) NOT NULL,
    subscription_id VARCHAR(128) NOT NULL,generation VARCHAR(128) NOT NULL);
GRANT SELECT ON receipts.rm3_sink_job TO 'permit_writer'@'%';
GRANT SELECT ON receipts.rm3_sink_table TO 'permit_writer'@'%';
GRANT SELECT ON warehouse._rivomesh_owner_v3 TO 'permit_writer'@'%';
REVOKE UPDATE ON warehouse.routed_orders FROM 'permit_writer'@'%';
''')
        denied = review_state('denied')
        assert all(denied[key] == missing_grant for key in (job, snapshot, owner, business)), denied
        target('''GRANT INSERT,UPDATE ON receipts.rm3_sink_job TO 'permit_writer'@'%';
                  GRANT INSERT,UPDATE ON receipts.rm3_sink_table TO 'permit_writer'@'%';
                  GRANT INSERT ON warehouse._rivomesh_owner_v3 TO 'permit_writer'@'%';
                  GRANT UPDATE ON warehouse.routed_orders TO 'permit_writer'@'%';''')
        granted = review_state('granted')
        assert all(granted[key] == observed for key in (job, snapshot, owner, business)), granted
        assert all(object is None or not object.startswith('fallback') for _, object in granted), granted
        target("REVOKE INSERT ON receipts.rm3_sink_job FROM 'permit_writer'@'%';")
        revoked = review_state('jobRevoked')
        assert revoked[job] == missing_grant and all(revoked[key] == observed for key in (snapshot, owner, business)), revoked
        assert target('''SELECT id,note FROM warehouse.routed_orders;
                         SELECT COUNT(*) FROM receipts.rm3_sink_job;
                         SELECT COUNT(*) FROM receipts.rm3_sink_table;
                         SELECT COUNT(*) FROM warehouse._rivomesh_owner_v3;''').stdout.strip() == '2\ttarget\n1\n0\n0'
        assert pg('SELECT count(*) FROM pg_replication_slots;') == '0' and not (temp / 'unused').exists()
        with options.artifact.open('rb') as artifact:
            artifact_digest = hashlib.file_digest(artifact, 'sha256').hexdigest()
        return {'scope': 'NATIVE_FLOW_PERMISSION_REVIEW', 'states': states,
                'reviewSha256': hashlib.sha256(review.read_bytes()).hexdigest(),
                'artifactSha256': artifact_digest}
    finally:
        run(pgctl, '-D', data, '-m', 'fast', '-w', 'stop')


if __name__ == '__main__':
    main()
