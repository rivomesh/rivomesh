#!/usr/bin/env python3
"""Verify the PostgreSQL read-only mapping preview on a disposable native publisher."""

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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ('artifact', 'java', 'pg-bin', 'psql', 'output'):
        parser.add_argument('--' + arg, required=True, type=Path)
    options = parser.parse_args()
    password = secrets.token_hex(24)
    environment = dict(os.environ, RIVO_PG_PERMISSION_PASSWORD=password)

    def run(*command, sql=None, check=True):
        result = subprocess.run(command, text=True, capture_output=True, input=sql, env=environment, timeout=30)
        if check and result.returncode:
            raise RuntimeError((result.stdout + result.stderr).replace(password, '[fixture credential]'))
        return result

    with tempfile.TemporaryDirectory(prefix='rivo-pg-permission-') as directory:
        temp = Path(directory)
        with socket.socket() as reservation:
            reservation.bind(('127.0.0.1', 0))
            port = reservation.getsockname()[1]
        data = temp / 'pg'
        pgctl = [options.pg_bin / 'pg_ctl', '-D', data]
        run(options.pg_bin / 'initdb', '-D', data, '-U', 'fixture_owner', '--no-locale', '--encoding=UTF8',
            '--auth-local=trust', '--auth-host=scram-sha-256', '--wal-segsize=1')
        settings = f'-h 127.0.0.1 -p {port} -k {shlex.quote(str(temp))} -c wal_level=logical -c shared_buffers=24MB'
        run(*pgctl, '-l', temp / 'server.log', '-o', settings, '-w', 'start')
        try:
            def psql(statement):
                return run(options.psql, '-XAtq', '-v', 'ON_ERROR_STOP=1', '-U', 'fixture_owner', '-d', 'postgres',
                           '-h', temp, '-p', str(port), sql=statement).stdout.strip()

            psql(f'''
CREATE SCHEMA source;
CREATE TABLE source.orders(id bigint PRIMARY KEY, note text);
ALTER TABLE source.orders REPLICA IDENTITY FULL;
INSERT INTO source.orders VALUES (1,'kept');
CREATE PUBLICATION permit_publication FOR TABLE source.orders;
CREATE ROLE permit_reader LOGIN REPLICATION PASSWORD '{password}';
GRANT USAGE ON SCHEMA source TO permit_reader;
GRANT SELECT ON source.orders TO permit_reader;
SELECT pg_create_logical_replication_slot('explicit_history','pgoutput');
SELECT pg_create_physical_replication_slot('wrong_physical');
''')
            system = psql('SELECT system_identifier FROM pg_control_system();')
            timeline = psql('SELECT timeline_id FROM pg_control_checkpoint();')
            start = psql("SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='explicit_history';")
            old, future = psql(f"SELECT '{start}'::pg_lsn - 1, '{start}'::pg_lsn + 1;").split('|')
            synthetic = hashlib.sha256(b'postgres-permission\ncheck').hexdigest()[:16]
            psql(f"SELECT pg_create_logical_replication_slot('permit_{synthetic}','pgoutput');")
            slots_query = '''SELECT slot_name, plugin, restart_lsn, confirmed_flush_lsn
                               FROM pg_replication_slots ORDER BY slot_name;'''
            before = psql(slots_query)

            repository = Path(__file__).resolve().parents[1]
            source_root = repository / 'runtime/src/main/java/io/github/rivomesh'
            review_source = source_root / 'cdc/FlowPermissionReview.java'
            test = Path(__file__).with_name('PostgresqlPermissionReviewNative.java').resolve()
            run(options.java.with_name('javac'), '--release', '21', '-cp', options.artifact, '-d', temp,
                review_source, test)
            java = [options.java, '-Xmx128m', '-cp', os.pathsep.join((str(temp), str(options.artifact.resolve()))),
                    'io.github.rivomesh.PostgresqlPermissionReviewNative']
            url = f'jdbc:postgresql://127.0.0.1:{port}/postgres'
            document = {
                'formatVersion': 1, 'pipelineId': 'postgres-permission', 'nodeId': 'fixture-node',
                'source': {'type': 'POSTGRESQL', 'clusterId': 'permission-source', 'database': 'postgres',
                           'topology': 'SINGLE', 'username': 'permit_reader', 'password': '${RIVO_PG_PERMISSION_PASSWORD}',
                           'postgresql': {'url': url, 'publication': 'permit_publication', 'slotPrefix': 'permit'}},
                'databases': ['source'], 'sourceTables': {'source': ['orders']}, 'journal': {'mode': 'LOCAL', 'path': './unused'},
                'targets': [{'id': 'target', 'product': 'REDIS_STREAMS', 'syncMode': 'INCREMENTAL_ONLY',
                             'url': 'redis://127.0.0.1:1/0', 'mappings': {'source': 'events'},
                             'messaging': {'stream': 'permissions'}}]
            }
            config = temp / 'fixture.yml'
            checks = {}

            def preview(label, state, evidence, explicit=None):
                if explicit is not None:
                    document['source']['postgresql'].update(explicit)
                config.write_text(json.dumps(document))
                before_review = psql(slots_query)
                output = run(*java, config).stdout
                after_review = psql(slots_query)
                assert before_review == after_review, (label, before_review, after_review)
                assert password not in output
                result = json.loads(output)['permissionReview']
                assert not result['truncated'], result
                by_action = {entry['action']: entry for entry in result['checks']}
                assert by_action['CDC']['state'] == 'NOT_ATTEMPTED', result
                assert by_action['CDC_PUBLICATION']['evidence'] == 'POSTGRESQL_PUBLICATION_SCOPE_OBSERVED', result
                assert by_action['CDC_PUBLICATION']['object'] == 'permit_publication', result
                assert by_action['SOURCE_READ']['object'] == 'source.orders', result
                assert (by_action['CDC_SLOT']['state'], by_action['CDC_SLOT']['evidence']) == (state, evidence), result
                checks[label] = by_action['CDC_SLOT']

            preview('derivedSlot', 'UNCONFIRMED', 'POSTGRESQL_RUNTIME_SLOT_NOT_BOUND')
            document['sourceTables'] = {'source': ['other_table']}
            config.write_text(json.dumps(document))
            rejected = run(*java, config, check=False)
            assert rejected.returncode != 0 and 'POSTGRESQL_PUBLICATION_TABLE_SELECTION_MISMATCH' in rejected.stderr
            document['sourceTables'] = {'source': ['orders']}

            assert checks['derivedSlot']['object'] is None
            historical = {'startSlot': 'explicit_history', 'startLsn': start, 'startSystemId': system, 'startTimeline': timeline}
            preview('retainedSlot', 'OBSERVED', 'POSTGRESQL_HISTORICAL_SLOT_OBSERVED', historical)
            preview('missingSlot', 'BLOCKED', 'POSTGRESQL_HISTORICAL_SLOT_REQUIRED', dict(historical, startSlot='not_present'))
            preview('physicalSlot', 'BLOCKED', 'POSTGRESQL_SLOT_SCOPE_CHANGED', dict(historical, startSlot='wrong_physical'))
            preview('lineage', 'BLOCKED', 'POSTGRESQL_HISTORICAL_START_LINEAGE_CHANGED', dict(historical, startTimeline='2'))
            preview('alreadyConsumed', 'BLOCKED', 'POSTGRESQL_HISTORICAL_START_NOT_RETAINED', dict(historical, startLsn=old))
            preview('futureCut', 'BLOCKED', 'POSTGRESQL_HISTORICAL_START_NOT_CONFIRMED', dict(historical, startLsn=future))
            assert before == psql(slots_query)

            with subprocess.Popen([*java, url, start], text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, env=environment) as hold:
                try:
                    deadline = time.monotonic() + 12
                    while psql("SELECT active FROM pg_replication_slots WHERE slot_name='explicit_history';") != 't':
                        assert hold.poll() is None and time.monotonic() < deadline, 'Fixture did not acquire the slot'
                        time.sleep(.15)
                    preview('busySlot', 'UNCONFIRMED', 'POSTGRESQL_SLOT_IN_USE', historical)
                finally:
                    try:
                        _, errors = hold.communicate('\n', timeout=5)
                    except subprocess.TimeoutExpired:
                        hold.kill()
                        hold.communicate()
                        raise
                assert hold.returncode == 0, errors.replace(password, '[fixture credential]')

            psql('ALTER PUBLICATION permit_publication SET TABLE source.orders WHERE (id>0);')
            refused = run(*java, config, check=False)
            assert refused.returncode and 'POSTGRESQL_PUBLICATION_SCOPE_UNSUPPORTED' in refused.stderr
            psql('ALTER PUBLICATION permit_publication SET TABLE source.orders;')
            assert psql('SELECT id,note FROM source.orders;') == '1|kept' and not (temp / 'unused').exists()

            # Generate a retention failure inside the disposable publisher after confirming the review left all slots intact.
            psql('ALTER SYSTEM SET max_slot_wal_keep_size=0; SELECT pg_reload_conf();')
            deadline = time.monotonic() + 8
            while psql('SHOW max_slot_wal_keep_size;') != '0':
                assert time.monotonic() < deadline
                time.sleep(.15)
            psql(("SELECT pg_logical_emit_message(true, 'permission-fixture', 'retention');\n"
                  'SELECT pg_switch_wal();\n') * 6 + 'CHECKPOINT; CHECKPOINT;')
            assert psql("SELECT wal_status FROM pg_replication_slots WHERE slot_name='explicit_history';") == 'lost'
            preview('lostWal', 'BLOCKED', 'POSTGRESQL_REQUIRED_WAL_UNAVAILABLE', historical)
            report = {'status': 'PASS', 'postgresVersion': psql('SELECT version();'), 'checks': checks,
                      'rowFilterRefused': True, 'slotInventoryAndPositionsUnchangedByPreview': True,
                      'slotLostInExplicitFixtureProcedure': True,
                      'artifactSha256': hashlib.sha256(options.artifact.read_bytes()).hexdigest()}
        finally:
            run(*pgctl, '-m', 'fast', '-w', 'stop')
    options.output.parent.mkdir(parents=True, exist_ok=True)
    options.output.write_text(json.dumps(report, indent=2) + '\n')
    print('PASS PostgreSQL publication scope, slot identity, historical cut, active slot, lost WAL and no preview writes')


if __name__ == '__main__':
    main()
