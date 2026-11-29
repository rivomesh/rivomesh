#!/usr/bin/env python3
"""Check flow-scoped SQL Server permissions on an existing disposable developer service."""

import argparse
from hashlib import file_digest
import json
import os
from pathlib import Path
import secrets
import select
import socketserver
import subprocess
import tempfile
import threading
import time


class SqlServerRelay(socketserver.ThreadingTCPServer):
    daemon_threads = True


class SqlServerSocket(socketserver.BaseRequestHandler):
    def handle(self):
        # Docker Desktop's private bridge is not routed to the host. Forward only
        # this fixture's loopback socket to port 1433 in the named developer service.
        argv = ('docker', 'exec', '-i', self.server.container, 'bash', '-c', '''
exec 3<>/dev/tcp/127.0.0.1/1433
cat <&3 &
reader=$!
cat >&3
kill "$reader" 2>/dev/null || true
wait "$reader" 2>/dev/null || true
''')
        with subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as link:
            try:
                while True:
                    ready, _, _ = select.select([self.request, link.stdout], [], [], 15)
                    if not ready:
                        return
                    if self.request in ready:
                        payload = self.request.recv(65536)
                        if not payload:
                            return
                        link.stdin.write(payload)
                        link.stdin.flush()
                    if link.stdout in ready:
                        payload = link.stdout.read1(65536)
                        if not payload:
                            return
                        self.request.sendall(payload)
            except OSError:
                return
            finally:
                link.stdin.close()
                try:
                    link.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    link.kill()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact', type=Path, required=True)
    parser.add_argument('--jdbc-driver', type=Path, required=True)
    parser.add_argument('--classes', type=Path, help='Optional isolated Java build overlay')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--java', default='java')
    parser.add_argument('--verify-catalog', action='store_true')
    parser.add_argument('--container', default='rivomesh-preview-sqlserver')
    args = parser.parse_args()
    suffix = secrets.token_hex(6)
    login = 'rm_cw07_' + suffix
    secret = 'Aa9!' + secrets.token_urlsafe(20)
    source, target = 'rm_cw07_source_' + suffix, 'rm_cw07_target_' + suffix

    def run(*argv, sql=None):
        result = subprocess.run(argv, input=sql, text=True, capture_output=True, timeout=45)
        if result.returncode:
            raise RuntimeError((result.stdout + result.stderr)[-2400:].replace(secret, '[redacted]'))
        return result.stdout.strip()

    def sql(database, statement):
        return run('docker', 'exec', '-i', args.container, 'bash', '-lc',
                   'SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" exec /opt/mssql-tools18/bin/sqlcmd '
                   '-S 127.0.0.1 -U sa -C -d "$1" -b -h-1 -W -s "|"', 'fixture-sqlcmd', database,
                   sql='SET NOCOUNT ON;\n' + statement)

    def uptime():
        return run('docker', 'inspect', '--format', '{{.State.StartedAt}}', args.container)

    artifact = args.artifact.resolve()
    driver = args.jdbc_driver.resolve(strict=True)
    with artifact.open('rb') as handle:
        digest = file_digest(handle, 'sha256').hexdigest()
    with driver.open('rb') as handle:
        driver_digest = file_digest(handle, 'sha256').hexdigest()
    with Path(__file__).open('rb') as handle:
        fixture_digest = file_digest(handle, 'sha256').hexdigest()
    classpath = [str(artifact), str(driver)]
    if args.classes:
        classpath.insert(0, str(args.classes.resolve()))
    entry = [args.java, '-XX:ActiveProcessorCount=2', '-Xmx128m', '-cp', os.pathsep.join(classpath), 'io.github.rivomesh.Main']
    report = {'status': 'FAIL', 'artifactSha256': digest, 'driverSha256': driver_digest,
              'fixtureSha256': fixture_digest, 'classOverlay': bool(args.classes), 'checks': []}
    started = uptime()
    created = []
    login_created = False
    with tempfile.TemporaryDirectory(prefix='rm-cw07-sqlserver-') as directory, \
            SqlServerRelay(('127.0.0.1', 0), SqlServerSocket) as relay:
        relay.container = args.container
        tunnel = threading.Thread(target=relay.serve_forever, daemon=True)
        tunnel.start()
        port = relay.server_address[1]

        def jdbc(database):
            return f'jdbc:sqlserver://127.0.0.1:{port};databaseName={database};encrypt=true;trustServerCertificate=true;loginTimeout=6;socketTimeout=10000'

        try:
            report['sqlServerVersion'] = sql('master', "SELECT CONVERT(varchar(32),SERVERPROPERTY('ProductVersion'));")
            sql('master', f"CREATE LOGIN [{login}] WITH PASSWORD=N'{secret}';")
            login_created = True
            for database in (source, target):
                sql('master', f'CREATE DATABASE [{database}];')
                created.append(database)
            sql('master', f'ALTER DATABASE [{source}] SET ALLOW_SNAPSHOT_ISOLATION ON;')
            sql(source, f'''
EXEC sys.sp_cdc_enable_db;
CREATE TABLE dbo.orders(id bigint PRIMARY KEY, [note] nvarchar(32) NOT NULL);
CREATE TABLE dbo.cdc_fence(id uniqueidentifier PRIMARY KEY);
EXEC sys.sp_cdc_enable_table @source_schema=N'dbo',@source_name=N'orders',@capture_instance=N'review_orders',@role_name=N'cw07_capture_reader';
EXEC sys.sp_cdc_enable_table @source_schema=N'dbo',@source_name=N'cdc_fence',@capture_instance=N'review_fence',@role_name=NULL;
INSERT INTO dbo.orders VALUES(1,N'source');
CREATE USER [{login}] FOR LOGIN [{login}];
GRANT SELECT ON SCHEMA::cdc TO [{login}];
GRANT SELECT ON OBJECT::dbo.orders(id) TO [{login}];
GRANT SELECT ON OBJECT::dbo.cdc_fence TO [{login}];
GRANT VIEW DEFINITION, VIEW DATABASE STATE TO [{login}];
''')
            deadline = time.monotonic() + 25
            while sql(source, "SELECT IIF(sys.fn_cdc_get_max_lsn()>0x00000000000000000000 "
                      "AND sys.fn_cdc_get_min_lsn(N'review_orders')>0x00000000000000000000 "
                      "AND sys.fn_cdc_get_min_lsn(N'review_fence')>0x00000000000000000000,1,0);") != '1':
                assert time.monotonic() < deadline, 'The isolated capture job did not populate the CDC bounds'
                time.sleep(.4)
            sql(target, f'''
CREATE TABLE dbo.routed_orders(id bigint PRIMARY KEY, [note] nvarchar(64) NOT NULL);
INSERT INTO dbo.routed_orders VALUES(2,N'target');
CREATE USER [{login}] FOR LOGIN [{login}];
GRANT VIEW DEFINITION TO [{login}];
GRANT SELECT ON OBJECT::dbo.routed_orders TO [{login}];
''')
            if args.verify_catalog:
                sql(source, f"""
GO
CREATE SCHEMA catalog_fixture;
GO
SET QUOTED_IDENTIFIER ON;
SET ANSI_NULLS ON;
CREATE TABLE catalog_fixture.catalog_people(id BIGINT PRIMARY KEY);
CREATE TABLE catalog_fixture.catalog_orders (
 order_id BIGINT NOT NULL PRIMARY KEY,
 person_id BIGINT REFERENCES catalog_fixture.catalog_people(id),
 label NVARCHAR(26) DEFAULT N'pending',
 calculated AS (order_id * 2) PERSISTED,
 CONSTRAINT catalog_nonnegative CHECK (order_id >= 0)
);
CREATE INDEX catalog_label_index ON catalog_fixture.catalog_orders(label);
CREATE TABLE catalog_fixture.catalog_private(id BIGINT PRIMARY KEY);
GO
CREATE VIEW catalog_fixture.catalog_summary AS SELECT order_id FROM catalog_fixture.catalog_orders;
GO
EXEC sys.sp_addextendedproperty @name=N'MS_Description', @value=N'Catalog table comment',
 @level0type=N'SCHEMA', @level0name=N'catalog_fixture', @level1type=N'TABLE', @level1name=N'catalog_orders';
EXEC sys.sp_addextendedproperty @name=N'MS_Description', @value=N'Catalog column comment',
 @level0type=N'SCHEMA', @level0name=N'catalog_fixture', @level1type=N'TABLE', @level1name=N'catalog_orders',
 @level2type=N'COLUMN', @level2name=N'label';
REVOKE VIEW DEFINITION FROM [{login}];
GRANT VIEW DEFINITION ON OBJECT::catalog_fixture.catalog_orders TO [{login}];
GRANT VIEW DEFINITION ON OBJECT::catalog_fixture.catalog_summary TO [{login}];
GRANT SELECT ON OBJECT::catalog_fixture.catalog_orders TO [{login}];
GRANT SELECT ON OBJECT::catalog_fixture.catalog_people TO [{login}];
GRANT SELECT ON OBJECT::catalog_fixture.catalog_summary TO [{login}];
""")
                classes = Path(directory) / 'catalog-classes'
                classes.mkdir()
                java = Path(args.java)
                javac = str(java.with_name('javac'))
                fixture = Path(__file__).resolve().parent / 'sqlserver/SqlServerCatalogNative.java'
                run(javac, '--release', '21', '-cp', os.pathsep.join(classpath), '-d', classes, fixture)
                result = subprocess.run(
                    [str(java), '-Xmx256m', '-cp', os.pathsep.join([str(classes), *classpath]),
                     'io.github.rivomesh.platform.SqlServerCatalogNative', jdbc(source), source, login],
                    env=dict(os.environ, RM_CATALOG_SQLSERVER_PASSWORD=secret), capture_output=True, text=True, timeout=45,
                )
                if result.returncode:
                    raise RuntimeError((result.stdout + result.stderr)[-3000:].replace(secret, '[redacted]'))
                report['checks'].append(result.stdout.strip())
                print(result.stdout.strip(), flush=True)
                sql(source, f"GRANT VIEW DEFINITION TO [{login}];")
            task = Path(directory) / 'task.json'
            task.write_text(json.dumps({
                'formatVersion': 1, 'pipelineId': 'sqlserver-grants', 'nodeId': 'cw07-check',
                'source': {'type': 'SQLSERVER', 'clusterId': 'cw07-source', 'database': source, 'topology': 'SINGLE',
                           'username': login, 'password': secret,
                           'sqlserver': {'url': jdbc(source), 'fenceTable': 'dbo.cdc_fence', 'tables': ['dbo.orders']}},
                'databases': ['dbo'], 'journal': {'mode': 'LOCAL'},
                'targets': [{'id': 'sql-target', 'product': 'SQLSERVER', 'username': login, 'password': secret, 'url': jdbc(target),
                             'metadataSchema': 'cw07_receipts', 'mappings': {'dbo': 'dbo'},
                             'tableRoutes': [{'sourceDatabase': 'dbo', 'sourceTable': 'orders',
                                              'targetNamespace': 'dbo', 'targetTable': 'routed_orders'}]}],
            }))
            task.chmod(0o600)

            def check():
                raw = run(*entry, 'check', task)
                assert secret not in raw
                observed = json.loads(raw)['permissionReview']
                assert not observed['truncated']
                return {(row['action'], row.get('object')): (row['state'], row['evidence']) for row in observed['checks']}

            source_scope, target_scope = ('SOURCE_READ', 'dbo.orders'), ('TARGET_DML', 'dbo.routed_orders')
            capture_scope, fence_capture = ('CDC', 'cdc.review_orders_CT'), ('CDC', 'cdc.review_fence_CT')
            history_scope, fence_write = ('CDC', 'cdc.ddl_history'), ('SOURCE_FENCE', 'dbo.cdc_fence')
            capture_position, fence_position = ('CDC_POSITION', 'cdc.review_orders_CT'), ('CDC_POSITION', 'cdc.review_fence_CT')
            maximum = ('CDC_POSITION', None)
            metadata_ddl, business_ddl = ('TARGET_DDL', 'cw07_receipts'), ('TARGET_DDL', 'dbo')
            job, snapshots, ownership = (('RECEIPT_DML', qualified) for qualified in
                                         ('cw07_receipts.rm_sink_job', 'cw07_receipts.rm_sink_table', 'dbo._rivomesh_owner'))
            blocked = ('BLOCKED', 'RELATION_GRANTS_MISSING')
            observed = ('OBSERVED', 'RELATION_GRANTS_OBSERVED')
            minimum_observed = ('OBSERVED', 'SQLSERVER_CDC_MINIMUM_LSN_OBSERVED')
            gating_blocked = ('BLOCKED', 'SQLSERVER_CDC_GATING_ROLE_MISSING')
            limited = check()
            assert limited[source_scope] == limited[target_scope] == limited[fence_write] == blocked, limited
            assert limited[capture_scope] == limited[fence_capture] == limited[history_scope] == observed, limited
            assert limited[capture_position] == gating_blocked and limited[fence_position] == minimum_observed, limited
            assert limited[maximum] == ('OBSERVED', 'SQLSERVER_CDC_MAXIMUM_LSN_OBSERVED'), limited
            assert limited[('CDC', None)] == ('NOT_ATTEMPTED', 'SQLSERVER_CDC_NOT_READ'), limited
            assert limited[metadata_ddl] == ('BLOCKED', 'SQLSERVER_DATABASE_CREATE_SCHEMA_MISSING'), limited
            assert limited[business_ddl] == ('BLOCKED', 'SQLSERVER_DATABASE_CREATE_TABLE_MISSING'), limited
            assert all(limited[receipt] == ('UNCONFIRMED', 'RELATION_MISSING_OR_UNSUPPORTED')
                       for receipt in (job, snapshots, ownership)), limited
            report['checks'].append('Independent source, capture tables, history and fence INSERT grants are observed or blocked as scoped')
            sql(source, f'ALTER ROLE cw07_capture_reader ADD MEMBER [{login}];')
            gated = check()
            assert gated[capture_position] == ('UNCONFIRMED', 'SQLSERVER_CDC_MINIMUM_LSN_UNAVAILABLE'), gated
            report['checks'].append('A populated CDC endpoint and exact fence low LSN are observed while a missing role blocks the business low LSN')
            sql(source, f'''
DENY SELECT ON OBJECT::cdc.review_orders_CT([__$command_id]) TO [{login}];
DENY SELECT ON OBJECT::cdc.ddl_history(ddl_lsn) TO [{login}];
GRANT SELECT ON OBJECT::dbo.orders([note]) TO [{login}];
GRANT INSERT ON OBJECT::dbo.cdc_fence TO [{login}];
''')
            capture_denials = check()
            assert capture_denials[capture_scope] == capture_denials[history_scope] == blocked, capture_denials
            assert capture_denials[fence_write] == capture_denials[fence_capture] == observed, capture_denials
            assert capture_denials[capture_position] == minimum_observed, capture_denials
            report['checks'].append('Per-column CDC DENY overrides inherited schema reads without affecting the fence')
            report['checks'].append('The low LSN becomes visible only after gate membership and complete source SELECT; capture image SELECT is separate')
            sql(source, f'''
REVOKE SELECT ON OBJECT::cdc.review_orders_CT([__$command_id]) FROM [{login}];
REVOKE SELECT ON OBJECT::cdc.ddl_history(ddl_lsn) FROM [{login}];
''')
            sql(target, f'GRANT UPDATE ON OBJECT::dbo.routed_orders(id,[note]) TO [{login}];\n'
                f'GRANT INSERT, DELETE ON OBJECT::dbo.routed_orders TO [{login}];')
            allowed = check()
            assert all(allowed[scope] == observed for scope in (source_scope, target_scope, capture_scope,
                                                                 fence_capture, history_scope, fence_write)), allowed
            report['checks'].append('Restored capture and history reads, fence INSERT and destination grants are observed')
            sql(target, f'REVOKE UPDATE ON OBJECT::dbo.routed_orders([note]) FROM [{login}];')
            restricted = check()
            assert restricted[target_scope] == ('BLOCKED', 'RELATION_GRANTS_MISSING'), restricted
            report['checks'].append('Revoking one routed target UPDATE column blocks the target review')
            sql(target, f'''
GRANT UPDATE ON OBJECT::dbo.routed_orders([note]) TO [{login}];
GO
CREATE FUNCTION dbo.cw07_filter(@id bigint) RETURNS TABLE WITH SCHEMABINDING
AS RETURN SELECT 1 AS row_allowed WHERE @id > 0;
GO
CREATE SECURITY POLICY dbo.cw07_rows ADD FILTER PREDICATE dbo.cw07_filter(id) ON dbo.routed_orders WITH (STATE=ON);
''')
            policy = check()
            assert policy[target_scope] == ('UNCONFIRMED', 'ROW_SECURITY_ENABLED'), policy
            report['checks'].append('A visible enabled destination row-security policy leaves grants unconfirmed')
            assert sql(source, 'SELECT id,[note] FROM dbo.orders; SELECT COUNT(*) FROM dbo.cdc_fence;') == '1|source\n0'
            assert sql(target, "SELECT id,[note] FROM dbo.routed_orders; SELECT IIF(SCHEMA_ID(N'cw07_receipts') IS NULL,1,0);") == '2|target\n1'
            report['checks'].append('Original rows, empty capture fence and absent receipt schema are preserved')

            sql(target, f'GRANT CREATE SCHEMA, CREATE TABLE TO [{login}];')
            bootstrap = check()
            assert bootstrap[metadata_ddl] == ('OBSERVED', 'SQLSERVER_SCHEMA_BOOTSTRAP_OBSERVED'), bootstrap
            assert bootstrap[business_ddl] == ('BLOCKED', 'SQLSERVER_SCHEMA_ALTER_MISSING'), bootstrap
            assert sql(target, "SELECT IIF(SCHEMA_ID(N'cw07_receipts') IS NULL,1,0);") == '1'
            report['checks'].append('Database CREATE grants permit the missing schema bootstrap; existing schema still needs ALTER')

            sql(target, f'''
EXEC(N'CREATE SCHEMA cw07_receipts AUTHORIZATION dbo');
CREATE TABLE cw07_receipts.rm_sink_job(pipeline_id varchar(128) NOT NULL,subscription_id varchar(128) NOT NULL,
    fingerprint varchar(64) NOT NULL,generation varchar(128) NOT NULL,epoch bigint NOT NULL,stream_seq bigint NOT NULL,
    transaction_id varchar(512),transaction_hash varchar(64),PRIMARY KEY(pipeline_id,subscription_id));
CREATE TABLE cw07_receipts.rm_sink_table(pipeline_id varchar(128) NOT NULL,subscription_id varchar(128) NOT NULL,
    table_id varchar(64) NOT NULL,schema_version int NOT NULL,schema_hash varchar(64) NOT NULL,snapshot_id varchar(36),
    snapshot_state varchar(16),next_part int NOT NULL,row_count bigint NOT NULL,last_part_hash varchar(64),
    PRIMARY KEY(pipeline_id,subscription_id,table_id));
CREATE TABLE dbo._rivomesh_owner(table_name varchar(128) PRIMARY KEY,pipeline_id varchar(128) NOT NULL,
    subscription_id varchar(128) NOT NULL,generation varchar(128) NOT NULL);
GRANT ALTER ON SCHEMA::dbo TO [{login}];
''')
            receipt_denial = check()
            ddl_allowed = ('OBSERVED', 'SQLSERVER_SCHEMA_CREATE_TABLE_OBSERVED')
            assert receipt_denial[business_ddl] == ddl_allowed, receipt_denial
            assert receipt_denial[metadata_ddl] == ('BLOCKED', 'SQLSERVER_SCHEMA_ALTER_MISSING'), receipt_denial
            assert all(receipt_denial[receipt] == blocked for receipt in (job, snapshots, ownership)), receipt_denial

            sql(target, f'ALTER AUTHORIZATION ON SCHEMA::cw07_receipts TO [{login}];')
            schema_owner = check()
            assert schema_owner[metadata_ddl] == ddl_allowed, schema_owner
            report['checks'].append('ALTER and schema ownership independently provide effective schema table-creation grants')

            sql(target, f'''
ALTER AUTHORIZATION ON SCHEMA::cw07_receipts TO dbo;
GRANT ALTER ON SCHEMA::cw07_receipts TO [{login}];
GRANT SELECT,INSERT ON OBJECT::cw07_receipts.rm_sink_job TO [{login}];
GRANT UPDATE ON OBJECT::cw07_receipts.rm_sink_job(epoch,stream_seq,transaction_id,transaction_hash) TO [{login}];
GRANT SELECT,INSERT ON OBJECT::cw07_receipts.rm_sink_table TO [{login}];
GRANT UPDATE ON OBJECT::cw07_receipts.rm_sink_table(snapshot_id,snapshot_state,next_part,row_count,last_part_hash) TO [{login}];
GRANT SELECT,INSERT ON OBJECT::dbo._rivomesh_owner TO [{login}];
''')
            receipt_observed = check()
            expected_receipt = ('OBSERVED', 'SQLSERVER_RECEIPT_GRANTS_OBSERVED')
            assert all(receipt_observed[receipt] == expected_receipt for receipt in (job, snapshots, ownership)), receipt_observed
            sql(target, f'DENY UPDATE ON OBJECT::cw07_receipts.rm_sink_job(stream_seq) TO [{login}];')
            receipt_restricted = check()
            assert receipt_restricted[job] == blocked, receipt_restricted
            assert receipt_restricted[snapshots] == receipt_restricted[ownership] == expected_receipt, receipt_restricted
            snapshot_only = json.loads(task.read_text())
            snapshot_only['targets'][0]['syncMode'] = 'SNAPSHOT_ONLY'
            task.write_text(json.dumps(snapshot_only))
            receipt_snapshot_only = check()
            assert receipt_snapshot_only[job] == expected_receipt, receipt_snapshot_only
            assert sql(target, 'SELECT COUNT(*) FROM cw07_receipts.rm_sink_job;\n'
                       'SELECT COUNT(*) FROM cw07_receipts.rm_sink_table;\n'
                       'SELECT COUNT(*) FROM dbo._rivomesh_owner;') == '0\n0\n0'
            report['checks'].append('Exact normal receipt grants observe all three tables; denying one job update blocks only that table with zero writes')
            report['checks'].append('Snapshot-only receipt checks require the epoch update and leave incremental sequence updates out of scope')
            report['status'] = 'PASS'
        except (AssertionError, RuntimeError) as failure:
            report['failure'] = str(failure).replace(secret, '[redacted]')
        finally:
            relay.shutdown()
            tunnel.join()
            for database in created:
                sql('master', f'ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{database}];')
            if login_created:
                sql('master', f'DROP LOGIN [{login}];')
            report['cleanupVerified'] = sql('master', f"SELECT IIF(DB_ID(N'{source}') IS NULL AND DB_ID(N'{target}') IS NULL "
                                            f"AND SUSER_ID(N'{login}') IS NULL,1,0);") == '1'
            report['targetRestarted'] = started != uptime()
            if not report['cleanupVerified'] or report['targetRestarted']:
                report['status'] = 'FAIL'
    args.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    (args.output / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report, indent=2))
    return report['status'] != 'PASS'


if __name__ == '__main__':
    raise SystemExit(main())
