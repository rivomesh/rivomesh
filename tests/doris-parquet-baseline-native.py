#!/usr/bin/env python3
"""Qualify the detached Doris Parquet baseline against one isolated FE and BE."""

import argparse
import hashlib
import json
import os
import re
from pathlib import Path
import secrets
import subprocess
import tempfile
import time


LABEL = 'ux11-doris-parquet-baseline'
IMAGE = 'apache/doris:all-in-one-4.1.3'
VERSION = 'doris-4.1.3-rc02-7126cf65d96'
FIXTURE = 'io.github.rivomesh.cdc.DorisParquetBaselineNative'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ('artifact', 'javac', 'java', 'output'):
        parser.add_argument('--' + option, type=Path, required=True)
    parser.add_argument('--read-name-cutover', action='store_true',
                        help='Verify the offline forwarding-view cutover after a matching baseline')
    parser.add_argument('--startup-seconds', type=int, default=90,
                        help='Maximum time to wait for the disposable FE and BE (default 90)')
    args = parser.parse_args()
    if args.startup_seconds < 1:
        parser.error('--startup-seconds must be positive')
    name = 'rivo-doris-baseline-' + secrets.token_hex(6)
    password = secrets.token_hex(16)
    environment = dict(os.environ, DORIS_NATIVE_PASSWORD=password, MYSQL_PWD=password)
    observations = {}

    def run(*command, stdin=None, expected=0, timeout=45):
        result = subprocess.run(command, input=stdin, text=True, capture_output=True,
                                timeout=timeout, env=environment)
        if expected is not None and expected != result.returncode:
            raise AssertionError((result.stdout + result.stderr).replace(password, '[fixture password]'))
        return result

    def sql(statement, expected=0, as_reader=False):
        prefix = ('-e', 'MYSQL_PWD') if as_reader else ()
        user = 'rm_cutover_reader' if as_reader else 'root'
        return run('docker', 'exec', '-i', *prefix, name, 'mysql', '--protocol=TCP',
                   '-h127.0.0.1', '-P9030', '-u' + user, '-NB', stdin=statement, expected=expected)

    def ready():
        until = time.monotonic() + args.startup_seconds
        while time.monotonic() < until:
            result = sql('SELECT BackendId,Version,CAST(Alive AS STRING),AvailCapacity FROM BACKENDS();',
                         expected=None)
            parts = result.stdout.strip().split('\t')
            if result.returncode == 0 and len(parts) == 4 and parts[1:3] == [VERSION, '1']:
                # An alive backend may not have reported an available disk to the frontend yet.
                capacity = re.match(r'[0-9]+(?:[.][0-9]+)?', parts[3])
                if capacity is not None and float(capacity[0]) > 0:
                    return parts[0]
            time.sleep(1)
        raise AssertionError('Isolated Doris backend did not report writable disk capacity')

    def set_worker_endpoints():
        environment['DORIS_NATIVE_SQL'] = 'jdbc:mysql://' + run('docker', 'port', name, '9030/tcp').stdout.strip() + '/'
        environment['DORIS_NATIVE_LOAD'] = 'http://' + run('docker', 'port', name, '8040/tcp').stdout.strip()

    artifact = args.artifact.resolve()
    fixture = Path(__file__).resolve().parent / 'analytics' / 'DorisParquetBaselineNative.java'
    with tempfile.TemporaryDirectory(prefix='rivomesh-doris-baseline-') as temporary:
        work = Path(temporary)
        classes, exported, sealed = (work / subdirectory for subdirectory in ('classes', 'export', 'sealed'))
        for directory in (classes, exported, sealed):
            directory.mkdir()
        exported.chmod(0o777)
        run(args.javac, '--release', '21', '-cp', artifact, '-d', classes, fixture)

        def stage(name):
            candidates = list(exported.glob(name + '_*.parquet'))
            if len(candidates) != 1:
                raise AssertionError('Expected one native Parquet export')
            candidates[0].replace(sealed / (name + '.parquet'))

        def phase(action, journal='matched', exit_code=0):
            outcome = run(args.java, '-Xmx256m', '-XX:ActiveProcessorCount=2', '-cp',
                          os.pathsep.join(map(str, (classes, artifact))), FIXTURE, action, work / journal,
                          expected=exit_code)
            marker = outcome.stdout.strip()
            if not marker.startswith('PASS_'):
                raise AssertionError('Missing native milestone for ' + action)
            observations[action] = marker

        def exercise_read_name_cutover():
            def catalog():
                return sql("SELECT TABLE_NAME,TABLE_TYPE FROM information_schema.tables "
                           "WHERE TABLE_SCHEMA='rm_original' AND TABLE_NAME IN ('orders','orders_retained') "
                           "ORDER BY TABLE_NAME;").stdout.strip().splitlines()

            def tablet(table):
                identifier, _, _ = sql(f"SHOW TABLETS FROM rm_original.{table};").stdout.strip().partition('\t')
                if not identifier.isdecimal():
                    raise AssertionError('Expected a native OLAP tablet ID')
                return identifier

            def rows(table, as_reader=False):
                return sql(f"SELECT id,note FROM {table} ORDER BY id;", as_reader=as_reader).stdout.strip()

            phase('name-cut-ready')
            original = 'rm_original.orders'
            retained = 'rm_original.orders_retained'
            managed = 'rm_seed_out.orders'
            before = rows(original, as_reader=True)
            assert before == rows(managed) == '1\t原始\n2\tpreserve'
            original_id = tablet('orders')
            assert catalog() == ['orders\tBASE TABLE']
            sql('ALTER TABLE rm_original.orders RENAME orders_retained;')
            # A fresh operator session recovers from the committed rename before exposing the new view.
            run('docker', 'restart', name, timeout=60)
            assert ready() == environment['DORIS_NATIVE_BACKEND_ID']
            set_worker_endpoints()
            assert catalog() == ['orders_retained\tBASE TABLE']
            assert tablet('orders_retained') == original_id and rows(retained) == before
            sql('CREATE VIEW rm_original.orders AS SELECT id,note FROM rm_seed_out.orders;')
            assert catalog() == ['orders\tVIEW', 'orders_retained\tBASE TABLE']
            definition = sql('SHOW CREATE VIEW rm_original.orders;').stdout
            assert re.search(r'`rm_seed_out`\.`orders`', definition), definition
            assert rows(original, as_reader=True) == before
            forbidden = sql('SELECT * FROM rm_original.orders_retained;', expected=None, as_reader=True)
            assert forbidden.returncode != 0, 'Reader can access the retained physical table by its archive name'
            rejected_write = sql("INSERT INTO rm_original.orders VALUES (99,'unexpected');", expected=None)
            assert rejected_write.returncode != 0, 'Forwarding view accepted a business write'
            (sealed / 'retained.parquet').unlink()
            phase('resume')
            assert rows(original, as_reader=True) == '2\tpreserve\n3\t更新'
            phase('advance')
            assert rows(original, as_reader=True) == '3\t更新\n4\t后续'
            assert rows(retained) == before and tablet('orders_retained') == original_id
            assert sql('SHOW CREATE VIEW rm_original.orders;').stdout == definition
            observations['readNameCutover'] = 'PASS_OLD_NAME_READS_CDC_AFTER_RENAME_RESTART_ARCHIVE_RETAINS_ORIGINAL_TABLET'

        try:
            run('docker', 'run', '-d', '--pull=never', '--name', name, '--label', f'io.github.rivomesh.test={LABEL}',
                '--memory=2560m', '--memory-swap=2560m', '--cpus=1.5', '-e', 'FE_HEAP=512m', '-e', 'BE_HEAP=192m',
                '-e', 'FE_CONFIG_EXTRA=enable_outfile_to_local = true',
                '-e', 'BE_CONFIG_EXTRA=mem_limit = 1536m\nuser_files_secure_path = /rm-sealed',
                '-p', '127.0.0.1::9030', '-p', '127.0.0.1::8040',
                '-v', '/opt/apache-doris/fe/doris-meta', '-v', '/opt/apache-doris/be/storage',
                '-v', f'{exported}:/rm-export:rw', '-v', f'{sealed}:/rm-sealed:ro', IMAGE)
            environment['DORIS_NATIVE_BACKEND_ID'] = ready()
            set_worker_endpoints()
            sql(f'''
CREATE DATABASE rm_original;
CREATE DATABASE rm_seed_meta;
CREATE DATABASE rm_seed_out;
CREATE DATABASE rm_bad_meta;
CREATE DATABASE rm_backend_meta;
CREATE DATABASE rm_collision_meta;
CREATE DATABASE rm_collision_out;
CREATE TABLE rm_original.orders(id BIGINT NOT NULL,note VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1');
INSERT INTO rm_original.orders VALUES (1,'原始'),(2,'preserve');
SELECT id,note FROM rm_original.orders ORDER BY id INTO OUTFILE "file:///rm-export/retained_" FORMAT AS PARQUET;
CREATE TABLE rm_collision_out.orders(id BIGINT NOT NULL,note VARCHAR(64) NOT NULL)
UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES ('replication_num'='1');
INSERT INTO rm_collision_out.orders VALUES (99,'occupied');
CREATE USER 'rm_baseline_writer'@'%' IDENTIFIED BY '{password}';
''')
            for database in ('rm_seed_meta', 'rm_seed_out', 'rm_bad_meta',
                             'rm_backend_meta', 'rm_collision_meta', 'rm_collision_out'):
                sql(f"GRANT SELECT_PRIV,LOAD_PRIV,CREATE_PRIV,SHOW_VIEW_PRIV ON internal.{database}.* "
                    "TO 'rm_baseline_writer'@'%';")
            stage('retained')
            if args.read_name_cutover:
                sql(f"CREATE USER 'rm_cutover_reader'@'%' IDENTIFIED BY '{password}';"
                    "GRANT SELECT_PRIV ON internal.rm_original.orders TO 'rm_cutover_reader'@'%';")
                exercise_read_name_cutover()
            else:
                sql("INSERT INTO rm_original.orders VALUES (1,'wrong replacement'),(3,'late independent write');"
                    'SELECT id,note FROM rm_original.orders WHERE id<3 ORDER BY id '
                    'INTO OUTFILE "file:///rm-export/changed_" FORMAT AS PARQUET;')
                stage('changed')
                mounted = run('docker', 'exec', name, 'touch', '/rm-sealed/rejected', expected=None)
                if mounted.returncode == 0 or 'Read-only file system' not in mounted.stderr:
                    raise AssertionError('Writable fixture seed path')
                for action in ('mismatch', 'collision', 'wrong-backend'):
                    phase(action, action)
                phase('after-seal', exit_code=75)
                time.sleep(1)
                retained, saved, changed = (sealed / item for item in ('retained.parquet', 'retained.keep', 'changed.parquet'))
                retained.rename(saved)
                changed.rename(retained)
                try:
                    phase('changed-file')
                finally:
                    retained.rename(changed)
                    saved.rename(retained)
                phase('after-visible', exit_code=75)
                time.sleep(1)
                retained.rename(saved)
                phase('resume')
                phase('advance')
                physical = sql("SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA='rm_seed_meta' "
                               "AND TABLE_NAME LIKE 'rm_data%';").stdout.strip()
                if not re.fullmatch(r'rm_data_[a-f0-9]{48}', physical):
                    raise AssertionError('Unexpected native backing table identity')
                sql(f"CREATE TABLE rm_seed_meta.rm_replacement LIKE rm_seed_meta.{physical};"
                    f"ALTER TABLE rm_seed_meta.{physical} REPLACE WITH TABLE rm_replacement PROPERTIES ('swap'='true');")
                phase('lost-native')
                actual = sql('SELECT id,note FROM rm_original.orders ORDER BY id;').stdout.strip()
                if actual != '1\twrong replacement\n2\tpreserve\n3\tlate independent write':
                    raise AssertionError('Writable original was changed by baseline delivery')
                observations['original'] = 'PASS_WRITABLE_ORIGINAL_NOT_RELOADED'
        finally:
            item = run('docker', 'inspect', '--format', '{{index .Config.Labels "io.github.rivomesh.test"}}', name, expected=None)
            if item.returncode == 0:
                if item.stdout.strip() != LABEL:
                    raise AssertionError('Unexpected fixture owner')
                volumes = run('docker', 'inspect', '--format',
                              '{{range .Mounts}}{{if eq .Type "volume"}}{{println .Name}}{{end}}{{end}}', name).stdout.split()
                run('docker', 'rm', '--force', '--volumes', name)
                for volume in volumes:
                    if run('docker', 'volume', 'inspect', volume, expected=None).returncode == 0:
                        raise AssertionError('Fixture volume remains')
    with artifact.open('rb') as package:
        artifact_sha256 = hashlib.file_digest(package, 'sha256').hexdigest()
    report = {'status': 'PASS', 'version': VERSION, 'artifactSha256': artifact_sha256,
              'containerAndVolumesRemoved': True, 'fixtures': observations}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + '\n')
    print('PASS native detached Doris Parquet baseline')


if __name__ == '__main__':
    main()
