#!/usr/bin/env python3
"""Check effective KingbaseES or GBase 8c PG-mode grants without review writes."""

import argparse
import hashlib
import json
import os
from pathlib import Path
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
    parser.add_argument('--product', choices=('kingbase', 'gbase8c'), default='kingbase')
    parser.add_argument('--image')
    parser.add_argument('--catalog-probe', action='store_true', help='Verify GBase 8c catalog and JDBC prerequisites only')
    parser.add_argument('--verify-connection-catalog', action='store_true', help='Check the versioned saved-connection catalog')
    parser.add_argument('--driver', type=Path, help='Install the separately supplied vendor JDBC driver for the fixture')
    args = parser.parse_args()
    gbase = args.product == 'gbase8c'
    if args.catalog_probe and not gbase:
        parser.error('--catalog-probe requires --product gbase8c')
    if not (args.catalog_probe or args.verify_connection_catalog) and (args.pg_bin is None or args.psql is None):
        parser.error('--pg-bin and --psql are required for workflow verification')
    image = args.image or ('pgadapter-gbase8c-fixture:v6-s1.3.0b19' if gbase else 'kingbase_v009r001c001b0025_single_arm:v1')
    port = '5432' if gbase else '54321'
    database = 'postgres' if gbase else 'test'
    sql_client = ('gsql', '-qAt', '-U', 'omm') if gbase else ('/home/kingbase/install/kingbase/bin/ksql', '-qXAt', '-U', 'system')
    profile = 'GBASE_8C' if gbase else 'KINGBASE'
    jdbc = 'gbase8c' if gbase else 'kingbase8'
    volume = '/var/lib/gbase8c' if gbase else '/home/kingbase/userdata'
    label = 'cw07-' + args.product
    role_secret = 'Xx8@' + secrets.token_hex(12)
    environment = dict(os.environ, DB_PASSWORD='Xx9@' + secrets.token_hex(12), RIVO_KB_TEST_PASSWORD=role_secret)
    root = Path(__file__).resolve().parents[1]
    fixture = 'rivomesh-' + label + '-' + secrets.token_hex(5)

    def run(*argv, sql=None, check=True, timeout=40):
        result = subprocess.run(argv, text=True, capture_output=True, input=sql, timeout=timeout, env=environment)
        if check and result.returncode:
            raise RuntimeError((result.stdout + result.stderr).replace(role_secret, '[fixture credential]')
                               .replace(environment['DB_PASSWORD'], '[fixture credential]'))
        return result

    def target_sql(sql, check=True):
        return run('docker', 'exec', '-i', fixture, *sql_client, '-p', port, '-d', database,
                   '-v', 'ON_ERROR_STOP=1', sql=sql, check=check)

    with tempfile.TemporaryDirectory(prefix='rivo-kb-grants-') as directory:
        temp = Path(directory)
        with socket.socket() as reserved:
            reserved.bind(('127.0.0.1', 0))
            pg_port = reserved.getsockname()[1]
        data = temp / 'pg'
        pgctl = args.pg_bin / 'pg_ctl' if args.pg_bin else None
        postgres_started = False
        try:
            run('docker', 'run', '-d', '--pull=never', '--name', fixture, '--label', 'io.github.rivomesh.test=' + label,
                '--memory=2g' if gbase else '--memory=1500m', '--cpus=1', '-p', f'127.0.0.1::{port}', '-e', 'DB_PASSWORD',
                '-v', f'{root}/tests/{args.product}/start.sh:/fixture/start.sh:ro', '-v', volume,
                '--entrypoint', '/bin/bash', image, '/fixture/start.sh')
            deadline = time.monotonic() + 90
            while target_sql('SELECT 1;', check=False).stdout.strip() != '1':
                if time.monotonic() >= deadline:
                    logs = run('docker', 'logs', '--tail', '30', fixture, check=False)
                    raise RuntimeError('Disposable vendor fixture did not become ready. ' + logs.stderr.replace(environment['DB_PASSWORD'], '[fixture credential]'))
                time.sleep(1)
            target_sql(f'''
CREATE USER permit_writer PASSWORD '{role_secret}';
CREATE SCHEMA warehouse;
CREATE SCHEMA fallback;
CREATE TABLE warehouse.routed_orders(id bigint PRIMARY KEY,note text);
CREATE TABLE warehouse._rivomesh_owner(table_name varchar(128) PRIMARY KEY,pipeline_id varchar(128),
    subscription_id varchar(128),generation varchar(128));
INSERT INTO warehouse.routed_orders VALUES(1,'target');
''')
            host = run('docker', 'port', fixture, f'{port}/tcp').stdout.strip()
            image_id = run('docker', 'inspect', '--format', '{{.Image}}', fixture).stdout.strip()
            url = f'jdbc:{jdbc}://{host}/{database}?connectTimeout=3&socketTimeout=8'
            if args.verify_connection_catalog:
                report = verify_connection_catalog(args, temp, target_sql, environment, profile, database, url, image_id)
                args.output.parent.mkdir(parents=True, exist_ok=True)
                args.output.write_text(json.dumps(report, indent=2) + '\n')
                print(f'PASS {profile} saved connection catalog, permissions and PostgreSQL type projection')
                return
            if args.catalog_probe:
                report = probe_gbase(args, temp, target_sql, run, url, image_id)
                args.output.parent.mkdir(parents=True, exist_ok=True)
                args.output.write_text(json.dumps(report, indent=2) + '\n')
                print('PASS GBase 8c vendor driver, PG mode, column grants and native row security catalog')
                return
            run(args.pg_bin / 'initdb', '-D', data, '-U', 'fixture_owner', '--encoding=UTF8', '--no-locale',
                '--auth-local=trust', '--auth-host=scram-sha-256')
            pg_settings = f'-h 127.0.0.1 -p {pg_port} -k {shlex.quote(str(temp))} -c wal_level=logical -c shared_buffers=24MB'
            run(pgctl, '-D', data, '-l', temp / 'postgres.log', '-o', pg_settings, '-w', 'start')
            postgres_started = True

            def postgres(sql):
                return run(args.psql, '-qXAt', '-v', 'ON_ERROR_STOP=1', '-U', 'fixture_owner', '-d', 'postgres',
                           '-p', str(pg_port), '-h', temp, sql=sql).stdout.strip()

            postgres(f'''
CREATE SCHEMA source;
CREATE TABLE source.orders(id bigint PRIMARY KEY,note text);
ALTER TABLE source.orders REPLICA IDENTITY FULL;
CREATE PUBLICATION cw07_pub FOR TABLE source.orders;
CREATE ROLE permit_reader LOGIN REPLICATION PASSWORD '{role_secret}';
GRANT USAGE ON SCHEMA source TO permit_reader;
GRANT SELECT ON source.orders TO permit_reader;
INSERT INTO source.orders VALUES (1,'source');
''')
            java_root = root / 'runtime/src/main/java/io/github/rivomesh'
            reviews = java_root / 'cdc/FlowPermissionReview.java'
            run(args.java.with_name('javac'), '--release', '21', '-cp', args.artifact, '-d', temp,
                reviews, java_root / 'PipelineEngine.java', java_root / 'SqlServerCdcSource.java')
            classpath = os.pathsep.join((str(temp), str(args.artifact.resolve())))
            task = temp / 'task.yml'
            task.write_text(json.dumps({
                'formatVersion': 1, 'pipelineId': label, 'nodeId': 'fixture',
                'source': {'type': 'POSTGRESQL', 'database': 'postgres', 'clusterId': 'cw07-publisher',
                           'topology': 'SINGLE', 'username': 'permit_reader', 'password': '${RIVO_KB_TEST_PASSWORD}',
                           'postgresql': {'url': f'jdbc:postgresql://127.0.0.1:{pg_port}/postgres',
                                          'publication': 'cw07_pub'}},
                'databases': ['source'], 'journal': {'mode': 'LOCAL', 'path': './unused'},
                'targets': [{'id': args.product, 'product': profile, 'url': url,
                             'username': 'permit_writer', 'password': '${RIVO_KB_TEST_PASSWORD}', 'metadataSchema': 'receipts',
                             'mappings': {'source': 'fallback'}, 'tableRoutes': [{'sourceDatabase': 'source', 'sourceTable': 'orders',
                                                                                'targetNamespace': 'warehouse', 'targetTable': 'routed_orders'}]}]
            }))
            checks = {}

            def check(label):
                result = run(args.java, '-XX:ActiveProcessorCount=2', '-Xmx128m', '-cp', classpath,
                             'io.github.rivomesh.Main', 'check', task).stdout
                assert role_secret not in result
                permission = json.loads(result)['permissionReview']
                assert not permission['truncated'], permission
                rows = [entry for entry in permission['checks'] if entry['target'] == args.product]
                checks[label] = rows
                assert all(not entry['object'].startswith('fallback') for entry in rows), rows
                return {(entry['action'], entry['object']): (entry['state'], entry['evidence']) for entry in rows}

            metadata_ddl, warehouse_ddl = ('TARGET_DDL', 'receipts'), ('TARGET_DDL', 'warehouse')
            job, snapshot, owner = (('RECEIPT_DML', name) for name in
                                    ('receipts.rm_sink_job', 'receipts.rm_sink_table', 'warehouse._rivomesh_owner'))
            business = ('TARGET_DML', 'warehouse.routed_orders')
            denied = ('BLOCKED', 'RELATION_GRANTS_MISSING')
            allowed = ('OBSERVED', 'RELATION_GRANTS_OBSERVED')
            limited = check('missing')
            assert limited[metadata_ddl] == ('BLOCKED', 'DATABASE_CREATE_MISSING'), limited
            assert limited[warehouse_ddl] == ('BLOCKED', 'SCHEMA_USAGE_CREATE_MISSING'), limited
            assert limited[job] == limited[snapshot] == ('UNCONFIRMED', 'RELATION_MISSING_OR_UNSUPPORTED'), limited
            assert limited[owner] == limited[business] == denied, limited

            target_sql(f'GRANT CREATE ON DATABASE {database} TO permit_writer;')
            assert check('absentSchema')[metadata_ddl] == ('OBSERVED', 'DATABASE_CREATE_GRANTED')
            assert target_sql("SELECT count(*) FROM pg_namespace WHERE nspname='receipts';").stdout.strip() == '0'

            target_sql('''
CREATE SCHEMA receipts;
CREATE TABLE receipts.rm_sink_job(pipeline_id varchar(128) NOT NULL,subscription_id varchar(128) NOT NULL,
    fingerprint varchar(64) NOT NULL,generation varchar(128) NOT NULL,epoch bigint NOT NULL,stream_seq bigint NOT NULL,
    transaction_id varchar(512),transaction_hash varchar(64),PRIMARY KEY(pipeline_id,subscription_id));
CREATE TABLE receipts.rm_sink_table(pipeline_id varchar(128) NOT NULL,subscription_id varchar(128) NOT NULL,
    table_id varchar(64) NOT NULL,schema_version int NOT NULL,schema_hash varchar(64) NOT NULL,snapshot_id varchar(36),
    snapshot_state varchar(16),next_part int NOT NULL,row_count bigint NOT NULL,last_part_hash varchar(64),
    PRIMARY KEY(pipeline_id,subscription_id,table_id));
GRANT USAGE,CREATE ON SCHEMA receipts,warehouse TO permit_writer;
GRANT SELECT ON receipts.rm_sink_job,receipts.rm_sink_table TO permit_writer;
GRANT INSERT(pipeline_id,subscription_id,fingerprint,generation,epoch,stream_seq) ON receipts.rm_sink_job TO permit_writer;
GRANT UPDATE(epoch,stream_seq,transaction_id,transaction_hash) ON receipts.rm_sink_job TO permit_writer;
GRANT INSERT(pipeline_id,subscription_id,table_id,schema_version,schema_hash,next_part,row_count)
    ON receipts.rm_sink_table TO permit_writer;
GRANT UPDATE(snapshot_id,snapshot_state,next_part,row_count,last_part_hash) ON receipts.rm_sink_table TO permit_writer;
GRANT SELECT,INSERT ON warehouse._rivomesh_owner TO permit_writer;
GRANT SELECT(id,note),INSERT(id,note),UPDATE(id,note),DELETE ON warehouse.routed_orders TO permit_writer;
''')
            granted = check('scopedGrants')
            assert granted[metadata_ddl] == granted[warehouse_ddl] == ('OBSERVED', 'SCHEMA_USAGE_CREATE_GRANTED'), granted
            assert all(granted[key] == allowed for key in (job, snapshot, owner, business)), granted

            target_sql('''REVOKE UPDATE(row_count) ON receipts.rm_sink_table FROM permit_writer;
                          REVOKE INSERT(note) ON warehouse.routed_orders FROM permit_writer;''')
            revoked = check('removedColumns')
            assert revoked[snapshot] == revoked[business] == denied and revoked[job] == revoked[owner] == allowed, revoked

            policy = ('CREATE ROW LEVEL SECURITY POLICY visible_orders ON warehouse.routed_orders FOR SELECT USING (id>0);'
                      if gbase else 'CREATE POLICY visible_orders ON warehouse.routed_orders FOR SELECT USING (id>0);')
            target_sql('''GRANT INSERT(note) ON warehouse.routed_orders TO permit_writer;
                          ALTER TABLE warehouse.routed_orders ENABLE ROW LEVEL SECURITY;
                          ''' + policy)
            secured = check('rowSecurity')
            assert secured[business] == ('UNCONFIRMED', 'ROW_SECURITY_ENABLED'), secured
            if gbase:
                target_sql('ALTER TABLE warehouse.routed_orders DISABLE ROW LEVEL SECURITY;')
                assert check('existingPolicy')[business] == ('UNCONFIRMED', 'ROW_SECURITY_POLICY_PRESENT')
                target_sql('''CREATE TABLE warehouse.column_orders(id bigint,note text) WITH (orientation=column);
                              GRANT SELECT,INSERT,UPDATE,DELETE ON warehouse.column_orders TO permit_writer;''')
                column_candidate = json.loads(task.read_text())
                column_candidate['targets'][0]['tableRoutes'][0]['targetTable'] = 'column_orders'
                task.write_text(json.dumps(column_candidate))
                column_check = check('columnStore')
                assert column_check[('TARGET_DML', 'warehouse.column_orders')] == ('UNCONFIRMED', 'RELATION_MISSING_OR_UNSUPPORTED'), column_check
            assert target_sql('''SELECT id,note FROM warehouse.routed_orders;
                              SELECT count(*) FROM receipts.rm_sink_job;
                              SELECT count(*) FROM receipts.rm_sink_table;
                              SELECT count(*) FROM warehouse._rivomesh_owner;''').stdout.strip() == '1|target\n0\n0\n0'
            assert postgres('SELECT count(*) FROM pg_replication_slots;') == '0' and not (temp / 'unused').exists()
            with args.artifact.open('rb') as artifact:
                digest = hashlib.file_digest(artifact, 'sha256').hexdigest()
            report = {'status': 'PASS', 'targetVersion': target_sql('SELECT version();').stdout.strip(), 'mode': 'PG/UTF8',
                      'imageId': image_id, 'checks': checks, 'businessAndReceiptsUnchanged': True,
                      'artifactSha256': digest, 'reviewSha256': hashlib.sha256(reviews.read_bytes()).hexdigest()}
        finally:
            try:
                if postgres_started:
                    run(pgctl, '-D', data, '-m', 'fast', '-w', 'stop')
            finally:
                owned = run('docker', 'inspect', '--format', '{{index .Config.Labels "io.github.rivomesh.test"}}', fixture, check=False)
                if not owned.returncode:
                    assert owned.stdout.strip() == label
                    run('docker', 'container', 'rm', '--force', '--volumes', fixture)
                    assert run('docker', 'inspect', fixture, check=False).returncode != 0
    report['fixtureRemoved'] = True
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + '\n')
    print(f'PASS {profile} PG schema, exact routed and receipt grants, RLS and zero review writes')


def verify_connection_catalog(args, temp, target_sql, environment, profile, database, url, image_id):
    token = secrets.token_hex(24)
    password = environment['RIVO_KB_TEST_PASSWORD']
    limited = 'Yy8@' + secrets.token_hex(12)
    target_sql(f'''
CREATE USER catalog_reader PASSWORD '{password}';
CREATE USER catalog_column_reader PASSWORD '{limited}';
CREATE SCHEMA catalog_sales;
CREATE SCHEMA catalog_hidden;
CREATE TABLE catalog_hidden.backing (id bigint PRIMARY KEY);
CREATE DOMAIN catalog_sales.native_amount AS integer CHECK (VALUE > 0);
CREATE TABLE catalog_sales.customers(id bigint PRIMARY KEY);
CREATE TABLE catalog_sales."Order & mail"(
 id bigint PRIMARY KEY, customer_id bigint CONSTRAINT visible_fkey REFERENCES catalog_sales.customers(id),
 private_id bigint CONSTRAINT private_fkey REFERENCES catalog_hidden.backing(id),
 amount numeric(9,2) DEFAULT 3.25 CONSTRAINT positive_total CHECK(amount>0),
 label varchar(32), data jsonb, custom catalog_sales.native_amount,
 calculated bigint GENERATED ALWAYS AS (id * 2) STORED
);
CREATE INDEX expression_index ON catalog_sales."Order & mail"((id+1));
COMMENT ON TABLE catalog_sales."Order & mail" IS 'Vendor catalog orders';
COMMENT ON COLUMN catalog_sales."Order & mail".label IS 'Customer label';
CREATE VIEW catalog_sales.order_view AS SELECT id FROM catalog_sales."Order & mail";
CREATE TABLE catalog_sales.hidden_rows(id bigint);
GRANT USAGE ON SCHEMA catalog_sales TO catalog_reader,catalog_column_reader;
GRANT SELECT ON TABLE catalog_sales."Order & mail",catalog_sales.order_view,catalog_sales.customers TO catalog_reader;
GRANT SELECT(id,calculated) ON TABLE catalog_sales."Order & mail" TO catalog_column_reader;
''')
    with socket.socket() as hold:
        hold.bind(('127.0.0.1', 0))
        port = hold.getsockname()[1]
    config = temp / 'catalog-platform.json'
    config.write_text(json.dumps({'bind': '127.0.0.1', 'port': port, 'autoStart': False,
                                  'dataDirectory': str(temp / 'catalog-state'), 'tasksDirectory': str(temp / 'catalog-tasks'),
                                  'authToken': '${RM_PG_VENDOR_CATALOG_TOKEN}'}))
    client = build_opener(ProxyHandler({}))

    def request(route, body=None):
        query = Request(f'http://127.0.0.1:{port}' + route, headers={'Authorization': 'Bearer ' + token,
                        'Content-Type': 'application/json'}, data=None if body is None else json.dumps(body).encode())
        try:
            response = client.open(query, timeout=15)
        except HTTPError as rejected:
            response = rejected
        with response:
            data = response.read()
            assert not any(secret.encode() in data for secret in (password, limited, token))
            return response.status, json.loads(data)

    def saved(ident, user, credential):
        status, value = request('/api/connections', {'id': ident, 'name': ident, 'product': profile, 'endpoint': url,
                                'username': user, 'credential': credential, 'roles': {'SINK': {}}})
        assert status == 201, (status, value)
        return '/api/v1/connections/' + ident, {'revision': value['revision'], 'role': 'SINK'}

    def read(connection, operation, **parameters):
        endpoint, binding = connection
        return request(endpoint + '/' + operation + '?' + urlencode(binding | parameters))

    classpath = os.pathsep.join(str(path.resolve()) for path in (args.artifact, args.driver) if path is not None)
    with (temp / 'catalog-runtime.log').open('w') as log:
        process = subprocess.Popen([args.java, '-Xmx192m', '-cp', classpath, 'io.github.rivomesh.Main', 'serve', config],
                                   stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                   env=environment | {'RM_PG_VENDOR_CATALOG_TOKEN': token})
        try:
            deadline = time.monotonic() + 20
            while True:
                try:
                    if request('/readyz')[0] == 200:
                        break
                except (OSError, URLError):
                    pass
                if time.monotonic() >= deadline:
                    raise RuntimeError('Vendor catalog controller did not become ready')
                time.sleep(0.25)
            connection = saved('native-catalog', 'catalog_reader', password)
            focused = saved('limited-catalog', 'catalog_column_reader', limited)
            status, page = read(connection, 'catalog')
            assert status == 200 and [row['name'] for row in page['items']] == [database], page
            status, page = read(connection, 'catalog', catalog=database, schema='catalog_sales', limit=1)
            assert status == 200 and page['next'], page
            status, page = read(connection, 'catalog', catalog=database, schema='catalog_sales', after=page['next'])
            assert status == 200 and all(row['name'] != 'hidden_rows' for row in page['items']), page
            scope = {'catalog': database, 'schema': 'catalog_sales', 'table': 'Order & mail'}
            status, raw = read(connection, 'relation', **scope)
            assert status == 200, (status, raw)
            detail = raw['relation']
            assert detail['nativeSchema'] == 'catalog_sales' and detail['comment'] == 'Vendor catalog orders', detail
            columns = {column['name']: column for column in detail['columns']}
            assert columns['label']['comment'] == 'Customer label' and columns['amount']['defaultExpression'] == '3.25'
            assert columns['calculated']['attributes'] == 'GENERATED' and 'id' in columns['calculated']['generatedExpression']
            indexes = detail['constraintsAndIndexes']
            assert any(index['name'] == 'expression_index' and index['expression'] for index in indexes['indexes'])
            keys = {fk['name']: fk for fk in indexes['foreignKeys']}
            assert keys['visible_fkey']['referencedTable'] == 'customers' and 'referencedTable' not in keys['private_fkey']
            status, raw = read(connection, 'relation', **(scope | {'format': 'POSTGRESQL'}))
            assert status == 200, raw
            columns = {column['name']: column['projection'] for column in raw['relation']['columns']}
            assert columns['amount']['type'] == 'numeric(9,2)' and columns['custom']['status'] == 'UNMAPPED'
            status, raw = read(focused, 'relation', **scope)
            assert status == 200 and [col['name'] for col in raw['relation']['columns']] == ['id', 'calculated'], raw
            assert raw['relation']['columns'][1]['generatedExpression'] is None
            status, view = read(connection, 'relation', **(scope | {'table': 'order_view'}))
            assert status == 200 and view['relation']['viewDefinition'] is None, view
            assert read(connection, 'relation', **(scope | {'table': 'hidden_rows'}))[0] == 400
            assert read(connection, 'relation', **(scope | {'catalog': 'unbound'}))[0] == 409
            assert read(connection, 'relation', **(scope | {'revision': 'stale'}))[0] == 409
            status, databases = read(connection, 'sql-databases')
            assert status == 200 and database in databases['databases'], databases

            def execute(selected, statement):
                endpoint, binding = selected
                return request(endpoint + '/sql', binding | {'database': database, 'sql': statement, 'limit': 2})

            status, result = execute(connection, 'SELECT current_user, current_database()')
            assert status == 200 and result['automaticLimit'] == 100, result
            assert result['results'][0]['rows'] == [['catalog_reader', database]], result
            assert execute(connection, 'INSERT INTO catalog_sales.customers VALUES (1)')[0] == 422
            owner = saved('catalog-owner', 'omm' if profile == 'GBASE_8C' else 'system', environment['DB_PASSWORD'])
            assert execute(owner, 'INSERT INTO catalog_sales.customers VALUES (2)')[0] == 200
            status, result = execute(connection, 'SELECT id FROM catalog_sales.customers')
            assert status == 200 and result['results'][0]['rows'] == [['2']], result
        finally:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
    with args.artifact.open('rb') as artifact:
        digest = hashlib.file_digest(artifact, 'sha256').hexdigest()
    return {'status': 'PASS', 'targetVersion': target_sql('SELECT version();').stdout.strip(), 'mode': 'PG/UTF8',
            'imageId': image_id, 'artifactSha256': digest, 'checks': ['saved product and role', 'scope and pagination',
                'native types and generated columns', 'granted and hidden metadata', 'PostgreSQL projection',
                'native SQL workspace, saved roles, database selection and write permissions']}


def probe_gbase(args, temp, target_sql, run, url, image_id):
    target_sql('''
GRANT CREATE ON DATABASE postgres TO permit_writer;
GRANT USAGE,CREATE ON SCHEMA warehouse TO permit_writer;
GRANT SELECT(id),INSERT(note),UPDATE(note) ON warehouse.routed_orders TO permit_writer;
ALTER TABLE warehouse.routed_orders ENABLE ROW LEVEL SECURITY;
CREATE ROW LEVEL SECURITY POLICY visible_orders ON warehouse.routed_orders FOR SELECT USING (id>0);
''')
    probe = temp / 'GbaseGrantProbe.java'
    probe.write_text('''
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.Gbase8cProfile;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
class GbaseGrantProbe {
    public static void main(String[] args) throws Exception {
        try (var db = JdbcConnections.open("com.gbase8c.Driver", args[0], "permit_writer", System.getenv("RIVO_KB_TEST_PASSWORD"))) {
            var profile = Gbase8cProfile.check(db);
            var observed = new ArrayList<List<Object>>();
            try (var query = db.createStatement(); var rows = query.executeQuery("""
                SELECT a.attname, pg_catalog.has_database_privilege(pg_catalog.current_database(),'CREATE'),
                       pg_catalog.has_schema_privilege(n.oid,'USAGE'), pg_catalog.has_schema_privilege(n.oid,'CREATE'),
                       pg_catalog.has_column_privilege(c.oid,a.attnum,'SELECT'),
                       pg_catalog.has_column_privilege(c.oid,a.attnum,'INSERT'),
                       pg_catalog.has_column_privilege(c.oid,a.attnum,'UPDATE'),
                       c.relkind::text,c.relpersistence::text,c.parttype::text,
                       COALESCE('orientation=row'=ANY(c.reloptions),false),
                       COALESCE('enable_rowsecurity=true'=ANY(c.reloptions),false),
                       EXISTS (SELECT 1 FROM pg_catalog.pg_rlspolicy p WHERE p.polrelid=c.oid)
                  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                  JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
                 WHERE n.nspname='warehouse' AND c.relname='routed_orders' ORDER BY a.attnum
                """)) {
                while (rows.next()) {
                    observed.add(List.of(rows.getString(1),rows.getBoolean(2),rows.getBoolean(3),rows.getBoolean(4),
                            rows.getBoolean(5),rows.getBoolean(6),rows.getBoolean(7),rows.getString(8),rows.getString(9),
                            rows.getString(10),rows.getBoolean(11),rows.getBoolean(12),rows.getBoolean(13)));
                }
            }
            System.out.println(Codec.encode(Map.of("profile", profile, "scopedGrants", observed)));
        }
    }
}
''')
    result = run(args.java, '-Xmx128m', '-cp', args.artifact, probe, url)
    report = json.loads(result.stdout)
    assert report['scopedGrants'] == [
        ['id', True, True, True, True, False, False, 'r', 'p', 'n', True, True, True],
        ['note', True, True, True, False, True, True, 'r', 'p', 'n', True, True, True],
    ], report
    return dict(report, status='PASS', imageId=image_id)


if __name__ == '__main__':
    main()
