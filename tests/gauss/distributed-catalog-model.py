#!/usr/bin/env python3
"""Run a Huawei documentation model using a disposable native PostgreSQL process."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('artifact', 'pg-bin', 'psql', 'java', 'output'):
        parser.add_argument('--' + name, type=Path, required=True)
    parser.add_argument('--opengauss-container', help='Explicitly authorized developer container for the negative CLI case')
    parser.add_argument('--opengauss-port', type=int, default=5432)
    parser.add_argument('--verify-saved-catalog', action='store_true', help='Check the saved connection explorer with modeled PGXC catalogs')
    args = parser.parse_args()
    secret = secrets.token_hex(20)

    def run(*command, sql=None, check=True):
        result = subprocess.run(command, input=sql, text=True, capture_output=True, timeout=35,
                                env=dict(os.environ, RIVO_GAUSS_MODEL_PASSWORD=secret))
        if check and result.returncode:
            raise RuntimeError((result.stdout + result.stderr).replace(secret, '[model credential]'))
        return result

    with tempfile.TemporaryDirectory(prefix='rivo-gauss-model-') as directory:
        temp = Path(directory)
        with socket.socket() as reservation:
            reservation.bind(('127.0.0.1', 0))
            port = reservation.getsockname()[1]
        argv = [args.pg_bin / 'pg_ctl', '-D', temp / 'pg']
        run(args.pg_bin / 'initdb', '-D', temp / 'pg', '-U', 'fixture_owner', '--no-locale',
            '--encoding=UTF8', '--auth-local=trust', '--auth-host=scram-sha-256')
        start = [*argv, '-l', temp / 'server.log', '-o', f'-h 127.0.0.1 -p {port} -k {temp} -c shared_buffers=24MB', '-w', 'start']
        run(*start)
        try:
            psql_command = [args.psql, '-XAt', '-v', 'ON_ERROR_STOP=1', '-U', 'fixture_owner', '-d', 'postgres',
                            '-h', temp, '-p', str(port)]

            def psql(statement):
                return run(*psql_command, sql=statement).stdout.strip()

            psql(f'''
CREATE SCHEMA warehouse;
CREATE SCHEMA fallback_warehouse;
CREATE SCHEMA gauss_model;
CREATE TABLE warehouse.orders (tenant_id integer NOT NULL, customer_id integer NOT NULL, email text,
    PRIMARY KEY(tenant_id,customer_id)) PARTITION BY HASH(tenant_id);
CREATE TABLE warehouse.orders_0 PARTITION OF warehouse.orders FOR VALUES WITH (MODULUS 2, REMAINDER 0);
CREATE TABLE warehouse.orders_1 PARTITION OF warehouse.orders FOR VALUES WITH (MODULUS 2, REMAINDER 1);
CREATE INDEX model_ordinary ON warehouse.orders(email);
CREATE INDEX model_gsi ON warehouse.orders(email,tenant_id);
CREATE INDEX model_partition_scope ON warehouse.orders(customer_id);
INSERT INTO warehouse.orders SELECT i,i,'sample@example.test' FROM generate_series(1,10) i;
CREATE TABLE warehouse.invalid(tenant_id integer, customer_id integer);
CREATE TABLE fallback_warehouse.pending(tenant_id integer, customer_id integer);
CREATE TABLE gauss_model.pgxc_class(pcrelid oid PRIMARY KEY, pclocatortype "char", pcattnum int2vector);
INSERT INTO gauss_model.pgxc_class VALUES ('warehouse.orders'::regclass,'H','1'),('warehouse.invalid'::regclass,'H','99'),
    ('fallback_warehouse.pending'::regclass,'H','1');
CREATE TABLE gauss_model.pgxc_node(node_name name PRIMARY KEY, node_type "char");
INSERT INTO gauss_model.pgxc_node VALUES ('model_cn1','C'),('model_cn2','C'),('model_dn1','D'),('model_dn2','D');
CREATE TABLE gauss_model.receipt(id integer PRIMARY KEY, source_sequence bigint NOT NULL);
CREATE VIEW gauss_model.pg_rlspolicy AS SELECT polrelid FROM pg_catalog.pg_policy;
CREATE VIEW gauss_model.pg_class AS
    SELECT c.oid,c.relname,c.relnamespace,c.relowner,c.relpersistence,c.relam,c.reloptions,
           CASE WHEN c.relname='model_gsi' THEN 'G'::"char"
                WHEN c.relname='model_partition_scope' THEN 'I'::"char"
                WHEN c.relkind='p' THEN 'r'::"char"
                WHEN c.relkind='I' THEN 'i'::"char" ELSE c.relkind END AS relkind
      FROM pg_catalog.pg_class c;
CREATE ROLE gauss_model_reader LOGIN PASSWORD '{secret}';
GRANT USAGE ON SCHEMA warehouse,fallback_warehouse,gauss_model TO gauss_model_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA warehouse,fallback_warehouse,gauss_model TO gauss_model_reader;
''')
            if args.verify_saved_catalog:
                psql('''
COMMENT ON TABLE warehouse.orders IS 'Distributed inventory model';
CREATE TABLE warehouse.catalog_partial(visible_value integer, secret_distribution integer);
CREATE INDEX secret_index ON warehouse.catalog_partial(secret_distribution);
INSERT INTO gauss_model.pgxc_class VALUES ('warehouse.catalog_partial'::regclass,'H','2');
GRANT SELECT(visible_value) ON warehouse.catalog_partial TO gauss_model_reader;
CREATE TABLE warehouse.secret_relation(key_value integer);
CREATE SCHEMA hidden_catalog_schema;
CREATE TABLE hidden_catalog_schema.not_in_catalog(key_value integer);
GRANT SELECT ON hidden_catalog_schema.not_in_catalog TO gauss_model_reader;
CREATE VIEW warehouse.catalog_view AS SELECT tenant_id, email FROM warehouse.orders;
GRANT SELECT ON warehouse.catalog_view TO gauss_model_reader;
CREATE TABLE warehouse.model_multiple(first_key integer, second_key integer);
CREATE TABLE warehouse.model_replicated(key_value integer);
INSERT INTO gauss_model.pgxc_class VALUES ('warehouse.model_multiple'::regclass,'H','2 1'),
    ('warehouse.model_replicated'::regclass,'R',NULL);
GRANT SELECT ON warehouse.model_multiple,warehouse.model_replicated TO gauss_model_reader;
''')
            state = '''SELECT c.relname,c.oid FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                         WHERE n.nspname IN ('warehouse','fallback_warehouse','gauss_model') ORDER BY c.oid;
                       SELECT count(*) FROM warehouse.orders;
                       SELECT count(*) FROM fallback_warehouse.pending;
                       SELECT count(*) FROM pg_replication_slots;'''
            baseline = psql(state)
            source = Path(__file__).resolve().parents[2] / 'connectors/products/relational/gaussdb/src/main/java/io/github/rivomesh/GaussDistributionReview.java'
            test = Path(__file__).with_name('DistributedCatalogModel.java').resolve()
            classpath = os.pathsep.join((str(temp), str(args.artifact.resolve())))
            run(args.java.with_name('javac'), '--release', '21', '-cp', args.artifact, '-d', temp, test)
            url = f'jdbc:postgresql://127.0.0.1:{port}/postgres'
            review = [args.java, '-Xmx128m', '-cp', classpath, 'io.github.rivomesh.DistributedCatalogModel', url]
            output = run(*review)
            report = json.loads(output.stdout)
            if args.verify_saved_catalog:
                saved_catalog = test.with_name('DistributedSavedCatalogModel.java')
                run(args.java.with_name('javac'), '--release', '21', '-cp', args.artifact, '-d', temp, saved_catalog)
                explorer = [args.java, '-Xmx128m', '-cp', classpath,
                            'io.github.rivomesh.platform.DistributedSavedCatalogModel', url]
                report['savedConnectionExplorer'] = json.loads(run(*explorer).stdout)
                psql('REVOKE SELECT ON gauss_model.pgxc_class FROM gauss_model_reader')
                try:
                    report['savedConnectionExplorer']['catalogDenied'] = json.loads(run(*explorer, 'catalog-denied').stdout)
                finally:
                    psql('GRANT SELECT ON gauss_model.pgxc_class TO gauss_model_reader')
                print('PASS modeled saved connection catalog, permission scope, PostgreSQL projection and native identity refusal', flush=True)

            def permission(mode='SNAPSHOT_AND_INCREMENTAL'):
                return json.loads(run(*review, mode).stdout)

            limited = permission()['review']
            assert limited['managementDdl'] == 'GRANTS_MISSING' and limited['tables'][0]['tableDml'] == 'GRANTS_MISSING', limited
            psql('GRANT CREATE ON SCHEMA gauss_model,warehouse TO gauss_model_reader; '
                 'GRANT INSERT (tenant_id,customer_id,email) ON warehouse.orders TO gauss_model_reader')
            only_snapshot = permission('SNAPSHOT_ONLY')['review']
            assert only_snapshot['managementDdl'] == 'GRANTS_OBSERVED', only_snapshot
            assert only_snapshot['tables'][0]['tableDml'] == 'GRANTS_OBSERVED', only_snapshot
            assert permission()['review']['tables'][0]['tableDml'] == 'GRANTS_MISSING'
            psql('GRANT UPDATE (tenant_id,customer_id,email),DELETE ON warehouse.orders TO gauss_model_reader')
            permitted = permission()['review']
            assert permitted['tables'][0]['tableDml'] == 'GRANTS_OBSERVED', permitted
            psql('REVOKE UPDATE (email) ON warehouse.orders FROM gauss_model_reader')
            assert permission()['review']['tables'][0]['tableDml'] == 'GRANTS_MISSING'
            psql('GRANT UPDATE (email) ON warehouse.orders TO gauss_model_reader; '
                 'CREATE POLICY preview_limited ON warehouse.orders USING (tenant_id > 0); '
                 'ALTER TABLE warehouse.orders ENABLE ROW LEVEL SECURITY')
            assert permission()['review']['tables'][0]['tableDml'] == 'ROW_SECURITY_UNCONFIRMED'
            psql('REVOKE SELECT ON gauss_model.pgxc_class FROM gauss_model_reader')
            blocked = json.loads(run(*review, 'INCREMENTAL_ONLY', 'catalog-denied').stdout)
            assert blocked['state'] == 'CATALOG_UNAVAILABLE' and blocked['review'] is None, blocked
            psql('GRANT SELECT ON gauss_model.pgxc_class TO gauss_model_reader')
            report['scopedGrantCases'] = ['missing-create-and-write', 'snapshot-column-insert', 'incremental-update-and-delete',
                                          'one-projected-column-revoked', 'row-policy-unconfirmed', 'catalog-denied']

            if args.opengauss_container:
                report['cliNativeNegative'] = open_gauss_negative(args, temp, classpath)
            else:
                report['cliNativeNegative'] = 'NOT_EXERCISED'
            assert baseline == psql(state) and not (temp / 'unused').exists()
            report['transactionRecoveryModel'] = recover_transaction_model(run, psql, psql_command, argv, start, temp)
            report.update({'nativePostgresVersion': psql('SELECT version();'), 'rowCountRelationIdsAndSlotsUnchanged': True,
                           'artifactSha256': file_sha256(args.artifact),
                           'reviewSourceSha256': hashlib.sha256(source.read_bytes()).hexdigest()})
        finally:
            run(*argv, '-m', 'fast', '-w', 'stop')
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + '\n')
    print('PASS documented catalog shapes, actual partition EXPLAIN, and native mismatch guard')


def file_sha256(path):
    with path.open('rb') as binary:
        return hashlib.file_digest(binary, 'sha256').hexdigest()


def recover_transaction_model(run, psql, command, pg_ctl, start, temp):
    psql("BEGIN; INSERT INTO warehouse.orders VALUES (100,100,'committed'); "
         "INSERT INTO gauss_model.receipt VALUES (1,100); COMMIT;")
    fault = subprocess.Popen([*command, '-c', "BEGIN; INSERT INTO warehouse.orders VALUES (101,101,'in flight'); "
                              "UPDATE gauss_model.receipt SET source_sequence=101 WHERE id=1; SELECT pg_sleep(25);"],
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                             env=dict(os.environ, PGAPPNAME='rivomesh_recovery_model'))
    try:
        deadline = time.monotonic() + 10
        while psql("SELECT count(*) FROM pg_stat_activity WHERE application_name='rivomesh_recovery_model' "
                   "AND wait_event='PgSleep' AND xact_start IS NOT NULL") != '1':
            if time.monotonic() >= deadline or fault.poll() is not None:
                raise AssertionError('Uncommitted transaction did not reach the restart barrier')
            time.sleep(.08)
        before = "SELECT source_sequence,(SELECT count(*) FROM warehouse.orders WHERE tenant_id=100)," \
                 "(SELECT count(*) FROM warehouse.orders WHERE tenant_id=101) FROM gauss_model.receipt WHERE id=1;"
        assert psql(before) == '100|1|0'
        run(*pg_ctl, '-m', 'immediate', '-w', 'stop')
        assert fault.wait(timeout=8) != 0
        run(*start)
        assert psql(before) == '100|1|0'
        psql("BEGIN; INSERT INTO warehouse.orders VALUES (101,101,'retried'); "
             "UPDATE gauss_model.receipt SET source_sequence=101 WHERE id=1; COMMIT;")
        assert psql(before) == '101|1|1'
        return {'evidence': 'POSTGRESQL_MODEL_IMMEDIATE_RESTART', 'originalCut': 100, 'retriedCut': 101,
                'uncommittedRowAndReceiptRolledBackTogether': True, 'retryCommittedRowAndReceiptTogether': True}
    finally:
        if fault.poll() is None:
            fault.terminate()
            fault.wait(timeout=8)


def open_gauss_negative(args, temp, classpath):
    role = 'rm_gauss_preview_' + secrets.token_hex(5)
    secret = 'Gt8!' + secrets.token_hex(12)
    container = args.opengauss_container

    def gauss(statement):
        result = subprocess.run(['docker', 'exec', '-i', '-u', 'omm', container, 'bash', '-lc',
                                 'exec gsql -X -q -v ON_ERROR_STOP=1 -d postgres -At'],
                                input=statement, capture_output=True, text=True, timeout=30)
        if result.returncode:
            raise RuntimeError((result.stdout + result.stderr).replace(secret, '[fixture credential]'))
        return result.stdout.strip()

    version = gauss('SELECT pg_catalog.version();')
    assert 'openGauss ' in version, version
    start = ['docker', 'inspect', '--format', '{{.State.StartedAt}}', container]
    started = subprocess.check_output(start, text=True)
    gauss(f"CREATE USER {role} WITH PASSWORD '{secret}';")
    try:
        candidate = temp / 'candidate.yml'
        candidate.write_text(json.dumps({
            'formatVersion': 1, 'pipelineId': 'gauss-model-check', 'nodeId': 'fixture-local',
            'source': {'type': 'POSTGRESQL', 'clusterId': 'unreachable-source', 'database': 'postgres',
                       'topology': 'SINGLE', 'username': role, 'password': '${RIVO_GAUSS_MODEL_PASSWORD}',
                       'postgresql': {'url': 'jdbc:postgresql://127.0.0.1:1/postgres', 'publication': 'model_publication',
                                      'slotPrefix': 'gauss_model'}},
            'databases': ['public'], 'journal': {'mode': 'LOCAL', 'path': './unused'},
            'targets': [{'id': 'warehouse', 'product': 'GAUSSDB', 'username': role,
                         'url': f'jdbc:postgresql://127.0.0.1:{args.opengauss_port}/postgres',
                         'password': '${RIVO_GAUSS_MODEL_PASSWORD}', 'metadataSchema': 'sync_meta',
                         'mappings': {'public': 'warehouse'}}]
        }))
        result = subprocess.run([args.java, '-Xmx128m', '-cp', classpath, 'io.github.rivomesh.GaussDistributionReview',
                                 candidate, 'warehouse'], capture_output=True, text=True, timeout=25,
                                env=dict(os.environ, RIVO_GAUSS_MODEL_PASSWORD=secret))
        assert result.returncode and 'GAUSSDB_TARGET_ENGINE_MISMATCH' in result.stderr, result.stderr.replace(secret, '[fixture credential]')
        assert not result.stdout.strip() and secret not in result.stderr
    finally:
        gauss(f'DROP USER {role};')
        assert gauss(f"SELECT count(*) FROM pg_roles WHERE rolname='{role}';") == '0'
        assert started == subprocess.check_output(start, text=True)
    return {'version': version, 'result': 'GAUSSDB_TARGET_ENGINE_MISMATCH',
            'rejectedBeforeSourceConnection': True, 'temporaryLoginRemoved': True, 'containerRestarted': False}


if __name__ == '__main__':
    main()
