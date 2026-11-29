#!/usr/bin/env python3
"""Exercise flow-scoped openGauss target grants on an existing developer service."""

import argparse
from hashlib import file_digest
import json
from pathlib import Path
import secrets
import shlex
import socket
import subprocess
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--classes", type=Path, help="Optional isolated class overlay")
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--psql", default="psql")
    parser.add_argument("--java", default="java")
    parser.add_argument("--gauss-container", default="opengauss")
    parser.add_argument("--gauss-port", type=int, default=5432)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    suffix = secrets.token_hex(6)
    role = 'rm_cw07_' + suffix
    databases = {mode: f'rm_cw07_{mode.lower()}_{suffix}' for mode in ('PG', 'A', 'B')}
    target_secret = 'Aa9!' + secrets.token_urlsafe(20)
    source_secret = secrets.token_hex(20)

    def run(*argv, sql=None, expect_denied=False):
        result = subprocess.run(argv, input=sql, text=True, capture_output=True, timeout=30)
        if expect_denied and result.returncode and '42501' in result.stderr:
            return result.stdout.strip()
        if expect_denied and not result.returncode:
            raise AssertionError('Expected native openGauss privilege denial')
        if result.returncode:
            error = (result.stdout + result.stderr)[-2200:]
            raise RuntimeError(error.replace(target_secret, '[redacted]').replace(source_secret, '[redacted]'))
        return result.stdout.strip()

    def gauss(database, sql, *, expect_denied=False):
        return run('docker', 'exec', '-i', '-u', 'omm', args.gauss_container, 'bash', '-lc',
                   'exec gsql -X -q -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -d "$1" -At',
                   'fixture-gsql', database, sql=sql, expect_denied=expect_denied)

    def gauss_role(database, sql, *, expect_denied=False):
        return gauss(database, f"SET ROLE {role} PASSWORD '{target_secret}';\n{sql}", expect_denied=expect_denied)

    def started():
        return run('docker', 'inspect', '--format', '{{.State.StartedAt}}', args.gauss_container)

    artifact = args.artifact.resolve()
    with artifact.open('rb') as handle:
        digest = file_digest(handle, 'sha256').hexdigest()
    with Path(__file__).open('rb') as handle:
        fixture_digest = file_digest(handle, 'sha256').hexdigest()
    java = [args.java, '-XX:ActiveProcessorCount=2', '-Xmx128m']
    java += (['-cp', f'{args.classes.resolve()}:{artifact}', 'io.github.rivomesh.Main'] if args.classes
             else ['-jar', artifact])
    report = {'status': 'FAIL', 'artifactSha256': digest, 'fixtureSha256': fixture_digest, 'checks': []}
    if args.classes:
        review_class = args.classes / 'io/github/rivomesh/cdc/FlowPermissionReview.class'
        with review_class.open('rb') as handle:
            report['permissionReviewClassSha256'] = file_digest(handle, 'sha256').hexdigest()
    original_start = started()
    created = []
    role_created = False
    with tempfile.TemporaryDirectory(prefix='rm-cw07-gauss-') as temporary:
        fixture = Path(temporary)
        source_data = fixture / 'postgres'
        source_socket = fixture / 'socket'
        source_socket.mkdir(mode=0o700)
        with socket.socket() as reserved:
            reserved.bind(('127.0.0.1', 0))
            port = str(reserved.getsockname()[1])

        def pgtool(name, *options):
            return run(args.pg_bin.resolve() / name, *options)

        def pg(sql):
            return run(args.psql, '-X', '-q', '-At', '-v', 'ON_ERROR_STOP=1', '-U', 'admin', '-h', source_socket,
                       '-p', port, '-d', 'postgres', sql=sql)

        try:
            gauss('postgres', f"CREATE ROLE {role} LOGIN PASSWORD '{target_secret}';")
            role_created = True
            for mode, database in databases.items():
                gauss('postgres', f"CREATE DATABASE {database} DBCOMPATIBILITY '{mode}';")
                created.append(database)
                gauss('postgres', f'REVOKE CONNECT ON DATABASE {database} FROM PUBLIC; '
                      f'GRANT CONNECT ON DATABASE {database} TO {role};')
                assert gauss(database, 'SELECT datcompatibility FROM pg_catalog.pg_database '
                                      'WHERE datname=current_database()') == mode
                gauss(database, f'''
CREATE SCHEMA cw_control;
CREATE SCHEMA cw_data;
CREATE TABLE cw_control.rm_sink_job (pipeline_id varchar(128),subscription_id varchar(128),fingerprint varchar(64),
    generation varchar(128),epoch bigint,stream_seq bigint,transaction_id varchar(512),transaction_hash varchar(64),
    skip_operation varchar(64),skip_hash varchar(64),PRIMARY KEY (pipeline_id,subscription_id));
CREATE TABLE cw_control.rm_sink_table (pipeline_id varchar(128),subscription_id varchar(128),table_id varchar(64),
    schema_version int,schema_hash varchar(64),snapshot_id varchar(36),snapshot_state varchar(16),next_part int,
    row_count bigint,last_part_hash varchar(64),PRIMARY KEY (pipeline_id,subscription_id,table_id));
CREATE TABLE cw_data._rivomesh_owner (table_name varchar(128) PRIMARY KEY,pipeline_id varchar(128),
    subscription_id varchar(128),generation varchar(128));
CREATE TABLE cw_data.mapped_orders (id bigint PRIMARY KEY,note varchar(56),unmanaged varchar(24)) WITH (orientation=row);
INSERT INTO cw_data.mapped_orders VALUES (2,'target','outside projection');
GRANT USAGE ON SCHEMA cw_control, cw_data TO {role};
GRANT SELECT (pipeline_id,subscription_id,fingerprint,generation,epoch,stream_seq,transaction_id,transaction_hash)
    ON cw_control.rm_sink_job TO {role};
GRANT SELECT ON cw_control.rm_sink_table TO {role};
GRANT SELECT ON cw_data._rivomesh_owner TO {role};
GRANT SELECT (id,note) ON cw_data.mapped_orders TO {role};
''')
            report['targetVersion'] = gauss(databases['PG'], 'SELECT pg_catalog.version()')
            report['sourceVersion'] = pgtool('postgres', '--version')
            pgtool('initdb', '-D', source_data, '--username=admin', '--auth-local=trust', '--auth-host=scram-sha-256',
                   '--encoding=UTF8', '--no-locale')
            pgtool('pg_ctl', 'start', '-D', source_data, '-w', '-l', fixture / 'postgres.log', '-o',
                   f'-p {port} -h 127.0.0.1 -c wal_level=logical -c shared_buffers=24MB '
                   f'-c unix_socket_directories={shlex.quote(str(source_socket))}')
            pg(f"CREATE ROLE capture LOGIN REPLICATION PASSWORD '{source_secret}';\n"
               'CREATE SCHEMA origin; CREATE TABLE origin.orders(id bigint PRIMARY KEY,note varchar(56));\n'
               "ALTER TABLE origin.orders REPLICA IDENTITY FULL; INSERT INTO origin.orders VALUES (1,'source');\n"
               'GRANT USAGE ON SCHEMA origin TO capture; GRANT SELECT ON origin.orders TO capture;\n'
               'CREATE PUBLICATION cw07 FOR TABLE origin.orders;')

            def review(mode, sync_mode='SNAPSHOT_AND_INCREMENTAL', distributed=False):
                task = fixture / 'task.json'
                task.write_text(json.dumps({
                    'formatVersion': 1, 'pipelineId': 'cw07-native-opengauss', 'nodeId': 'cw07-check',
                    'source': {'type': 'POSTGRESQL', 'clusterId': 'cw07-source', 'database': 'postgres',
                               'topology': 'SINGLE', 'username': 'capture', 'password': source_secret,
                               'postgresql': {'url': f'jdbc:postgresql://127.0.0.1:{port}/postgres',
                                              'publication': 'cw07', 'slotPrefix': 'cw07'}},
                    'databases': ['origin'], 'journal': {'mode': 'LOCAL', 'path': './unused'},
                    'targets': [{'id': 'gauss', 'product': 'GAUSSDB' if distributed else 'OPENGAUSS', 'username': role,
                                 'password': target_secret, 'metadataSchema': 'cw_control', 'syncMode': sync_mode,
                                 'url': f'jdbc:postgresql://127.0.0.1:{args.gauss_port}/{databases[mode]}',
                                 'mappings': {'origin': 'cw_data'},
                                 'tableRoutes': [{'sourceDatabase': 'origin', 'sourceTable': 'orders',
                                                  'targetNamespace': 'cw_data', 'targetTable': 'mapped_orders'}]}],
                }))
                task.chmod(0o600)
                if distributed:
                    refused = subprocess.run([*java, 'check', task], text=True, capture_output=True, timeout=30)
                    assert refused.returncode and 'GAUSSDB_TARGET_WRITE_UNQUALIFIED' in refused.stderr
                    assert target_secret not in refused.stdout + refused.stderr and source_secret not in refused.stdout + refused.stderr
                    preview = json.loads(refused.stdout)
                    assert preview['gaussDistributionReview'] == [{
                        'targetId': 'gauss', 'state': 'ENGINE_MISMATCH', 'writeGate': 'GAUSSDB_TARGET_WRITE_UNQUALIFIED',
                        'recovery': 'NATIVE_RECOVERY_UNQUALIFIED', 'review': None}], preview
                    assert any(row['action'] == 'SOURCE_READ' for row in preview['permissionReview']['checks']), preview
                    return
                raw = run(*java, 'check', task)
                assert target_secret not in raw and source_secret not in raw
                result = json.loads(raw)
                assert not result['permissionReview']['truncated']
                return {(check['action'], check['object']): (check['state'], check['evidence'])
                        for check in result['permissionReview']['checks'] if check['target'] == 'gauss'}

            expected = {('TARGET_DDL', 'cw_control'), ('TARGET_DDL', 'cw_data'),
                        ('RECEIPT_DML', 'cw_control.rm_sink_job'), ('RECEIPT_DML', 'cw_control.rm_sink_table'),
                        ('RECEIPT_DML', 'cw_data._rivomesh_owner'), ('TARGET_DML', 'cw_data.mapped_orders')}
            owner = ('RECEIPT_DML', 'cw_data._rivomesh_owner')
            business = ('TARGET_DML', 'cw_data.mapped_orders')
            observed = ('OBSERVED', 'RELATION_GRANTS_OBSERVED')
            denied = ('BLOCKED', 'RELATION_GRANTS_MISSING')
            object_query = ("SELECT n.nspname||'.'||c.relname,c.oid FROM pg_catalog.pg_class c "
                            "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
                            "WHERE n.nspname IN ('cw_data','cw_control') AND c.relkind='r' ORDER BY 1")
            receipt_lock = ('SELECT pipeline_id,subscription_id,generation FROM cw_data._rivomesh_owner '
                            "WHERE table_name='no such fixture row' FOR UPDATE;")
            for mode in ('PG', 'A'):
                database = databases[mode]
                original = gauss(database, object_query)
                limited = review(mode)
                assert set(limited) == expected and {value[0] for value in limited.values()} == {'BLOCKED'}, limited
                gauss(database, f'''
GRANT CREATE ON SCHEMA cw_control, cw_data TO {role};
GRANT INSERT (pipeline_id,subscription_id,fingerprint,generation,epoch,stream_seq),
    UPDATE (epoch,stream_seq,transaction_id,transaction_hash) ON cw_control.rm_sink_job TO {role};
GRANT INSERT (pipeline_id,subscription_id,table_id,schema_version,schema_hash,next_part,row_count),
    UPDATE (snapshot_id,snapshot_state,next_part,row_count,last_part_hash) ON cw_control.rm_sink_table TO {role};
GRANT INSERT (table_name,pipeline_id,subscription_id,generation) ON cw_data._rivomesh_owner TO {role};
GRANT INSERT (id,note), UPDATE (id,note), DELETE ON cw_data.mapped_orders TO {role};
''')
                gauss_role(database, receipt_lock, expect_denied=True)
                unlocked = review(mode)
                assert unlocked[owner] == ('BLOCKED', 'RECEIPT_ROW_LOCK_GRANT_MISSING'), unlocked
                assert all(value == observed for key, value in unlocked.items() if key != owner and key[0] != 'TARGET_DDL'), unlocked
                gauss(database, f'GRANT UPDATE (generation) ON cw_data._rivomesh_owner TO {role};')
                assert gauss_role(database, receipt_lock) == ''
                permitted = review(mode)
                assert set(permitted) == expected and {value[0] for value in permitted.values()} == {'OBSERVED'}, permitted
                assert gauss_role(database, "SELECT has_column_privilege('cw_data.mapped_orders','unmanaged','SELECT'),"
                             "has_column_privilege('cw_control.rm_sink_job','skip_operation','SELECT'),"
                             "has_table_privilege('cw_control.rm_sink_job','DELETE'),"
                             "has_table_privilege('cw_control.rm_sink_table','DELETE'),"
                             "has_table_privilege('cw_data._rivomesh_owner','DELETE');") == 'f|f|f|f|f'
                gauss(database, f'REVOKE UPDATE (note) ON cw_data.mapped_orders FROM {role};')
                assert review(mode)[business] == denied
                gauss(database, f'REVOKE DELETE ON cw_data.mapped_orders FROM {role};\n'
                      f'REVOKE UPDATE (stream_seq,transaction_id,transaction_hash) ON cw_control.rm_sink_job FROM {role};')
                snapshot = review(mode, 'SNAPSHOT_ONLY')
                assert set(snapshot) == expected and {value[0] for value in snapshot.values()} == {'OBSERVED'}, snapshot
                gauss(database, f'GRANT UPDATE (note), DELETE ON cw_data.mapped_orders TO {role};\n'
                      f'GRANT UPDATE (stream_seq,transaction_id,transaction_hash) ON cw_control.rm_sink_job TO {role};\n'
                      'ALTER TABLE cw_data.mapped_orders ENABLE ROW LEVEL SECURITY;')
                assert review(mode)[business] == ('UNCONFIRMED', 'ROW_SECURITY_ENABLED')
                gauss(database, 'ALTER TABLE cw_data.mapped_orders DISABLE ROW LEVEL SECURITY;\n'
                      'CREATE ROW LEVEL SECURITY POLICY cw07_select ON cw_data.mapped_orders USING (id > 0);')
                assert review(mode)[business] == ('UNCONFIRMED', 'ROW_SECURITY_ENABLED')
                assert gauss(database, object_query) == original
                assert gauss(database, 'SELECT id,note,unmanaged FROM cw_data.mapped_orders;\n'
                             'SELECT count(*) FROM cw_control.rm_sink_job;\n'
                             'SELECT count(*) FROM cw_control.rm_sink_table;\n'
                             'SELECT count(*) FROM cw_data._rivomesh_owner;') == '2|target|outside projection\n0\n0\n0'
                report['checks'].append(f'{mode}: projected business and precise receipt grants, ownership row lock, '
                                        'snapshot-only mode and row security verified without writing records')
            unsupported = review('B')
            assert set(unsupported) == expected and set(unsupported.values()) == {('UNCONFIRMED', 'CATALOG_UNAVAILABLE')}, unsupported
            report['checks'].append('B compatibility mode remains unconfirmed')
            review('PG', distributed=True)
            report['checks'].append('Explicit distributed flow CHECK reports openGauss identity mismatch while retaining a nonzero CLI exit')
            assert pg('SELECT count(*) FROM pg_replication_slots') == '0' and not (fixture / 'unused').exists()
            report['checks'].append('No flow objects or WAL slots were created and original target rows and OIDs remained')
            report['status'] = 'PASS'
        except (AssertionError, RuntimeError) as failure:
            report['failure'] = str(failure).replace(target_secret, '[redacted]').replace(source_secret, '[redacted]')
        finally:
            if (source_data / 'postmaster.pid').exists():
                pgtool('pg_ctl', 'stop', '-D', source_data, '-m', 'fast', '-w')
            for database in created:
                gauss('postgres', f'DROP DATABASE {database};')
            if role_created:
                gauss('postgres', f'DROP ROLE {role};')
            names = ','.join(f"'{database}'" for database in databases.values())
            report['cleanupVerified'] = gauss('postgres', f"SELECT NOT EXISTS (SELECT 1 FROM pg_database WHERE datname IN ({names})) "
                                              f"AND NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='{role}')") == 't'
            report['targetRestarted'] = started() != original_start
            if not report['cleanupVerified'] or report['targetRestarted']:
                report['status'] = 'FAIL'
    args.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    (args.output / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report, indent=2))
    return report['status'] != 'PASS'


if __name__ == '__main__':
    raise SystemExit(main())
