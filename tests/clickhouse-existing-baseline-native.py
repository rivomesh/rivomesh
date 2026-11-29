#!/usr/bin/env python3
"""Verify the existing Backup baseline and restart behavior in one disposable ClickHouse server."""

import argparse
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
import urllib.request


VERSION = '25.8.33.6'
IMAGE = f'clickhouse/clickhouse-server:{VERSION}'
LABEL = 'ux11-clickhouse-existing-baseline'
FIXTURE = 'io.github.rivomesh.cdc.ClickHouseExistingBaselineNative'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ('artifact', 'javac', 'java', 'output'):
        parser.add_argument('--' + option, type=Path, required=True)
    args = parser.parse_args()
    name = f'rivo-ch-baseline-{secrets.token_hex(6)}'
    password = 'ChT1' + secrets.token_hex(12)
    environment = dict(os.environ, CLICKHOUSE_PASSWORD=password, CH_TEST_PASSWORD=password)
    reports = {}
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as reservation:
        reservation.bind(('127.0.0.1', 0))
        http_port = reservation.getsockname()[1]

    def run(*command, stdin=None, expected=0, timeout=40):
        result = subprocess.run(command, text=True, input=stdin, env=environment, capture_output=True, timeout=timeout)
        if expected is not None and result.returncode != expected:
            raise AssertionError((result.stdout + result.stderr).replace(password, '[fixture password]'))
        return result

    def sql(statement, expected=0):
        return run('docker', 'exec', '-i', '-e', 'CLICKHOUSE_PASSWORD', name, 'sh', '-c',
                   'exec clickhouse-client --password "$CLICKHOUSE_PASSWORD" --multiquery',
                   stdin=statement, expected=expected)

    def ready():
        until = time.monotonic() + 45
        while time.monotonic() < until:
            result = sql('SELECT version();', expected=None)
            if result.stdout.strip() == VERSION:
                endpoint = run('docker', 'port', name, '8123/tcp').stdout.strip()
                if re.fullmatch(r'127\.0\.0\.1:[0-9]+', endpoint):
                    endpoint = 'http://' + endpoint
                    try:
                        with urllib.request.urlopen(endpoint + '/ping', timeout=1) as response:
                            if response.read() == b'Ok.\n':
                                environment['CH_TEST_URL'] = endpoint
                                return
                    except OSError:
                        pass
            time.sleep(1)
        raise AssertionError('Isolated ClickHouse listener did not become ready')

    fixture = Path(__file__).resolve().parent / 'analytics' / 'ClickHouseExistingBaselineNative.java'
    artifact = args.artifact.resolve()
    with tempfile.TemporaryDirectory(prefix='rivomesh-ch-baseline-') as directory:
        work = Path(directory)
        classes = work / 'classes'
        classes.mkdir()
        run(args.javac, '--release', '21', '-cp', artifact, '-d', classes, fixture)
        profile = work / 'clickhouse.xml'
        profile.write_text('''<clickhouse>
  <listen_host replace="replace">0.0.0.0</listen_host>
  <max_thread_pool_size>256</max_thread_pool_size>
  <background_pool_size>16</background_pool_size>
  <background_schedule_pool_size>4</background_schedule_pool_size>
  <background_message_broker_schedule_pool_size>2</background_message_broker_schedule_pool_size>
  <background_distributed_schedule_pool_size>2</background_distributed_schedule_pool_size>
  <background_buffer_flush_schedule_pool_size>2</background_buffer_flush_schedule_pool_size>
  <max_server_memory_usage>939524096</max_server_memory_usage>
  <metric_log remove="remove"/><asynchronous_metric_log remove="remove"/>
  <backups><allowed_path>/var/lib/clickhouse/user_files/</allowed_path></backups>
</clickhouse>''')

        def phase(action, journal, marker, expected=0):
            journal.mkdir(exist_ok=True)
            output = run(args.java, '-Xmx192m', '-XX:ActiveProcessorCount=2', '-cp',
                         os.pathsep.join(map(str, (classes, artifact))), FIXTURE, action, journal, expected=expected).stdout
            if marker not in output:
                raise AssertionError(f'Native test did not reach {marker}')
            reports[action] = marker

        def writable_backup_cli(command, config, *values, expected=0):
            result = run(args.java, '-Xmx192m', '-XX:ActiveProcessorCount=2', '-jar', artifact,
                         command, config, 'clickhouse', *values, expected=expected)
            return json.loads(result.stdout) if expected == 0 else result

        def writable_backup_plan(seed, database='rm_seed_original', output_table='orders'):
            config = work / (seed + '.yml')
            config.write_text(f"""formatVersion: 1
pipelineId: writable-seed
nodeId: fixture
source:
  type: MYSQL
  clusterId: fixture-mysql
  host: 127.0.0.1
  port: 3306
  username: fixture_reader
  password: fixture-not-used
  serverId: 910301
  topology: AUTO
databases: [sales]
journal:
  mode: LOCAL
  namespace: sync_log
  path: ./data
targets:
  - id: clickhouse
    product: CLICKHOUSE
    url: {environment['CH_TEST_URL']}
    username: rm_baseline_actor
    password: fixture-not-used
    metadataSchema: rm_native_receipts
    syncMode: INCREMENTAL_ONLY
    mappings:
      sales: rm_native_output
    explicitTablesOnly: true
    tableRoutes:
      - sourceDatabase: sales
        sourceTable: orders
        targetNamespace: rm_native_output
        targetTable: {output_table}
    clickhouse:
      secondaryIndexes: NONE
      autoCreate: true
      backupBaseline:
        database: {seed}
        table: orders
""")
            plan = config.with_suffix('.json')
            review = writable_backup_cli('plan-clickhouse-backup-baseline', config, database, 'orders', plan)
            return config, plan, review

        def prepare_backup(config, plan, approval, expected=0):
            return writable_backup_cli('prepare-clickhouse-backup-baseline', config, plan,
                                       '--expect-plan-sha256', approval, expected=expected)

        def assert_stage_rejection(config, plan, digest, code):
            result = prepare_backup(config, plan, digest, expected=1)
            if code not in result.stderr:
                raise AssertionError(result.stderr.replace(password, '[fixture password]'))

        try:
            run('docker', 'run', '-d', '--pull=never', '--name', name,
                '--label', f'io.github.rivomesh.test={LABEL}', '--memory=1280m', '--cpus=1',
                '-p', f'127.0.0.1:{http_port}:8123', '-e', 'CLICKHOUSE_PASSWORD', '-e', 'CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1',
                '-v', '/var/lib/clickhouse', '-v', f'{profile}:/etc/clickhouse-server/config.d/rm-fixture.xml:ro', IMAGE)
            ready()
            sql('''CREATE DATABASE rm_seed_original ENGINE=Atomic;
CREATE TABLE rm_seed_original.orders (id Int64, note String) ENGINE=MergeTree ORDER BY id;
INSERT INTO rm_seed_original.orders VALUES (1,'from backup'),(2,'must preserve');
CREATE TABLE rm_seed_original.unrelated (id Int64) ENGINE=MergeTree ORDER BY id;
CREATE DATABASE rm_seed_changed ENGINE=Atomic;
CREATE TABLE rm_seed_changed.orders (id Int64,note String) ENGINE=MergeTree ORDER BY id;
CREATE TABLE rm_seed_changed.replacement (id Int64,note String) ENGINE=MergeTree ORDER BY id;
CREATE DATABASE rm_collision_output ENGINE=Atomic;
CREATE TABLE rm_collision_output.orders (id Int64, note String) ENGINE=MergeTree ORDER BY id;
INSERT INTO rm_collision_output.orders VALUES (21,'original output');
CREATE DATABASE rm_dup_source ENGINE=Atomic;
CREATE TABLE rm_dup_source.orders (id Int64, note String) ENGINE=MergeTree ORDER BY id;
INSERT INTO rm_dup_source.orders VALUES (1,'last'),(1,'must refuse');
BACKUP DATABASE rm_dup_source TO File('rm-native-duplicate');
CREATE DATABASE rm_dup_backup ENGINE=Backup('rm_dup_source',File('rm-native-duplicate'));
SYSTEM FLUSH LOGS;''')
            environment['RIVOMESH_CLICKHOUSE_OPERATOR_USER'] = 'rm_seed_operator'
            environment['RIVOMESH_CLICKHOUSE_OPERATOR_PASSWORD'] = password
            sql(f'''CREATE USER rm_seed_operator IDENTIFIED WITH sha256_password BY '{password}';
GRANT BACKUP, SHOW TABLES ON rm_seed_original.orders TO rm_seed_operator;
GRANT BACKUP, SHOW TABLES ON rm_seed_changed.orders TO rm_seed_operator;
GRANT SHOW TABLES ON rm_native_output.* TO rm_seed_operator;
GRANT CREATE DATABASE, SHOW TABLES ON rm_seed_backup.* TO rm_seed_operator;
GRANT CREATE DATABASE, SHOW TABLES ON rm_seed_direct.* TO rm_seed_operator;
GRANT CREATE DATABASE, SHOW TABLES ON rm_seed_replaced.* TO rm_seed_operator;
GRANT FILE, CREATE TEMPORARY TABLE ON *.* TO rm_seed_operator;
GRANT SELECT ON system.tables TO rm_seed_operator;
GRANT SELECT ON system.databases TO rm_seed_operator;
GRANT SELECT ON system.backups TO rm_seed_operator;
GRANT SELECT ON system.backup_log TO rm_seed_operator;''')
            config, plan, review = writable_backup_plan('rm_seed_backup')
            digest = review['planSha256']
            assert_stage_rejection(config, plan, '0' * 64, 'WRITABLE_BACKUP_SEED_PLAN_CHANGED')
            operation = review['plan']['operationId']
            backup_file = 'rm_seed_' + operation.replace('-', '')
            # Stop here as if the operator lost the BACKUP command response before mounting the seed.
            sql(f"BACKUP TABLE rm_seed_original.orders TO File('{backup_file}') SETTINGS id='{operation}';"
                "SYSTEM FLUSH LOGS backup_log;")
            sql("INSERT INTO rm_seed_original.orders VALUES (99,'original remains writable');")
            prepared = prepare_backup(config, plan, digest)
            if prepared['status'] != 'SEED_READY' or prepared['capture']['operationId'] != operation:
                raise AssertionError('Native preparation did not resume at the exact existing BACKUP operation')
            if sql("SELECT name FROM system.tables WHERE database='rm_seed_backup';").stdout.strip() != 'orders':
                raise AssertionError('Single-table backup mounted an unrelated database object')
            if sql('SELECT count() FROM rm_seed_original.orders;').stdout.strip() != '3':
                raise AssertionError('Staging did not preserve writable original data')
            if sql('SELECT count() FROM rm_seed_backup.orders;').stdout.strip() != '2':
                raise AssertionError('Later original write leaked into the read-only seed')
            reports['writableBackupLostResponse'] = 'PASS_NATIVE_BACKUP_RESUMED_WITH_EXACT_OPERATION_AND_ORIGINAL_REMAINS_WRITABLE'

            direct_config, direct_plan, direct = writable_backup_plan('rm_seed_direct', output_table='staged_direct')
            direct_ready = prepare_backup(direct_config, direct_plan, direct['planSha256'])
            if direct_ready['status'] != 'SEED_READY':
                raise AssertionError('Direct stage did not complete')
            reports['writableBackupDirect'] = 'PASS_SCOPED_OPERATOR_SUBMISSION_AND_NATIVE_BACKUP_LOG'

            changed_config, changed_plan, changed = writable_backup_plan('rm_seed_replaced', database='rm_seed_changed')
            sql('EXCHANGE TABLES rm_seed_changed.orders AND rm_seed_changed.replacement;')
            assert_stage_rejection(changed_config, changed_plan, changed['planSha256'], 'WRITABLE_BACKUP_SEED_ORIGINAL_CHANGED')
            changed_operation = changed['plan']['operationId']
            changed_file = 'rm_seed_' + changed_operation.replace('-', '')
            # Capture that replacement after the route check, as in a name race during BACKUP submission.
            sql(f"BACKUP TABLE rm_seed_changed.orders TO File('{changed_file}') SETTINGS id='{changed_operation}';"
                "SYSTEM FLUSH LOGS backup_log;")
            assert_stage_rejection(changed_config, changed_plan, changed['planSha256'], 'WRITABLE_BACKUP_SEED_CAPTURED_ORIGINAL_CHANGED')
            if sql("SELECT count() FROM system.databases WHERE name='rm_seed_replaced';").stdout.strip() != '0':
                raise AssertionError('Same-name replacement left a new seed database')
            reports['writableBackupReplacement'] = 'PASS_SAME_NAME_REPLACEMENT_BEFORE_CAPTURE_AND_IN_NATIVE_BACKUP'

            insertion = sql("INSERT INTO rm_seed_backup.orders VALUES (8943,'outside existing keys');", expected=None)
            if insertion.returncode == 0 or 'TABLE_IS_READ_ONLY' not in insertion.stderr:
                raise AssertionError('Native read-only Backup failed to block a new key')
            for mode in ('mismatch', 'collision', 'duplicate'):
                phase(mode, work / mode, 'PASS_BASELINE_REJECTION_NO_NATIVE_OR_H2_RECEIPT')
            journal = work / 'matched'
            phase('crash', journal, 'NATIVE_SCHEMA_AND_BASELINE_COMMITTED_BEFORE_SNAPSHOT_ACK', expected=75)
            time.sleep(1)
            phase('resume', journal, 'PASS_FIRST_RESTART_NATIVE_ROOT_SOURCE_CUT_AND_PK_TOMBSTONE')
            phase('advance', journal, 'PASS_SECOND_RESTART_EXACT_REPLAY_AND_NEXT_TRANSACTION')
            sql(f'''CREATE USER rm_baseline_actor IDENTIFIED WITH sha256_password BY '{password}';
GRANT SELECT ON system.tables TO rm_baseline_actor;
GRANT SELECT ON system.databases TO rm_baseline_actor;
GRANT SELECT ON system.columns TO rm_baseline_actor;
GRANT SELECT ON system.backup_log TO rm_baseline_actor;
GRANT SELECT ON rm_seed_backup.orders TO rm_baseline_actor;
GRANT SELECT,INSERT ON rm_native_receipts.* TO rm_baseline_actor;
GRANT SELECT ON rm_native_output.orders TO rm_baseline_actor;''')
            run('docker', 'restart', name)
            ready()
            if prepare_backup(config, plan, digest) != prepared:
                raise AssertionError('Native restart changed the retained preparation identity')
            receipt = plan.with_name(plan.name + '.seed.json')
            hidden_receipt = receipt.with_suffix('.saved')
            receipt.rename(hidden_receipt)
            assert_stage_rejection(config, plan, digest, 'WRITABLE_BACKUP_SEED_PREPARATION_RECEIPT_MISSING')
            hidden_receipt.rename(receipt)
            reports['writableBackupServerRestart'] = 'PASS_SAME_NATIVE_OPERATION_AND_MANIFEST_AFTER_RESTART'
            phase('verify-server-restart', journal, 'PASS_NATIVE_OBSERVER_RESTART_SAME_BACKUP_UUID_SCOPED_READER')

            def public_objects():
                return sql("""SELECT toString(uuid),engine FROM system.tables
                              WHERE database='rm_seed_original' AND name IN ('orders','orders_candidate')
                              ORDER BY name;""").stdout.strip().splitlines()

            def selected_rows(relation):
                return sql(f"SELECT id,note FROM {relation} ORDER BY id FORMAT TabSeparated;").stdout.strip()

            sql("""CREATE VIEW rm_seed_original.orders_candidate
                   AS SELECT id,note FROM rm_native_output.orders;""")
            old_objects = public_objects()
            old_rows = selected_rows('rm_seed_original.orders')
            live_rows = selected_rows('rm_native_output.orders')
            assert old_rows != live_rows
            sql("EXCHANGE TABLES rm_seed_original.orders AND rm_seed_original.orders_candidate;")
            assert public_objects() == old_objects[::-1]
            assert selected_rows('rm_seed_original.orders') == live_rows
            assert selected_rows('rm_seed_original.orders_candidate') == old_rows
            run('docker', 'kill', name)
            run('docker', 'start', name)
            ready()
            assert public_objects() == old_objects[::-1]
            assert selected_rows('rm_seed_original.orders') == live_rows
            assert selected_rows('rm_seed_original.orders_candidate') == old_rows
            phase('verify-server-restart', journal, 'PASS_NATIVE_OBSERVER_RESTART_SAME_BACKUP_UUID_SCOPED_READER')
            sql("EXCHANGE TABLES rm_seed_original.orders AND rm_seed_original.orders_candidate;")
            assert public_objects() == old_objects
            assert selected_rows('rm_seed_original.orders') == old_rows
            reports['publicReadNameExchange'] = 'PASS_ATOMIC_ALIAS_OLD_UUID_RETAINED_AND_SINK_RECEIPTS_UNCHANGED'

            sql('''ALTER TABLE rm_seed_original.orders DELETE WHERE id=99 SETTINGS mutations_sync=2;
BACKUP DATABASE rm_seed_original TO File('rm-native-replacement');
SYSTEM FLUSH LOGS;
DROP DATABASE rm_seed_backup SYNC;
CREATE DATABASE rm_seed_backup ENGINE=Backup('rm_seed_original',File('rm-native-replacement'));''')
            phase('replaced-seed', journal, 'PASS_SAME_CONTENT_REPLACEMENT_BACKUP_REJECTED_ACTIVE_VIEW_PROTECTED')
            with artifact.open('rb') as packaged:
                digest = hashlib.file_digest(packaged, 'sha256').hexdigest()
            report = {'status': 'PASS', 'version': VERSION, 'artifactSha256': digest, 'nativeReadonlyRefusal': 242,
                      'fixtures': reports}
        finally:
            info = run('docker', 'inspect', '--format', '{{index .Config.Labels "io.github.rivomesh.test"}}', name,
                       expected=None)
            if info.returncode == 0:
                if info.stdout.strip() != LABEL:
                    raise AssertionError('Unexpected fixture identity')
                volumes = run('docker', 'inspect', '--format', '{{range .Mounts}}{{if eq .Type "volume"}}{{println .Name}}{{end}}{{end}}',
                              name).stdout.split()
                run('docker', 'rm', '--force', '--volumes', name)
                for volume in volumes:
                    if run('docker', 'volume', 'inspect', volume, expected=None).returncode == 0:
                        raise AssertionError('Fixture volume remains')
    report['containerAndVolumesRemoved'] = True
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + '\n')
    print('PASS native ClickHouse existing Backup baseline')


if __name__ == '__main__':
    main()
