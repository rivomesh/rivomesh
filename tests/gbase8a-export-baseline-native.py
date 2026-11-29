#!/usr/bin/env python3
"""Verify the scoped native GBase 8a export baseline and Linux Worker restart."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import selectors
import subprocess
import tempfile
import time


LABEL = 'ux11-gbase8a-export'
IMAGE = 'strongduanmu/gbase8a-nolicense:9.5.3.28.12-aarch64'
VERSION = '9.5.3.28.12509af275af'
FIXTURE = 'io.github.rivomesh.cdc.Gbase8aExportProductNative'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ('artifact', 'driver', 'javac', 'output'):
        parser.add_argument('--' + option, type=Path, required=True)
    parser.add_argument('--java-image', default='rivomesh:dev-latest')
    parser.add_argument('--write-fence', action='store_true', help='Probe a native WRITE lock with a separate ordinary writer')
    parser.add_argument('--public-read-name', action='store_true', help='Verify a stopped-table read-name handoff and rollback')
    args = parser.parse_args()
    actor = 'rm_seed_worker'
    password = secrets.token_hex(16)
    name = 'rivo-gbase8a-export-' + secrets.token_hex(6)
    network = name + '-net'
    environment = dict(os.environ, GBASE_NATIVE_PASSWORD=password)
    observations = {}

    def run(*command, stdin=None, expected=0, timeout=55):
        result = subprocess.run(command, input=stdin, text=True, capture_output=True, timeout=timeout, env=environment)
        if expected is not None and expected != result.returncode:
            raise AssertionError((result.stdout + result.stderr).replace(password, '[fixture password]'))
        return result

    def sql(body, expected=0):
        return run('docker', 'exec', '-i', '--user', 'gbase', name, 'bash', '-c',
                   'source ~/.gbase_profile && exec gccli -uroot -N -B --raw',
                   stdin='USE VC vc1;\n' + body, expected=expected, timeout=15)

    def ready():
        limit = time.monotonic() + 240
        status = ''
        while time.monotonic() < limit:
            try:
                result = sql('SELECT VERSION(); SELECT COUNT(*) FROM gbase.nodedatamap;', expected=None)
                rows = result.stdout.strip().splitlines()
                if (result.returncode == 0 and len(rows) == 2 and rows[0] == VERSION
                        and rows[1].isdigit() and int(rows[1]) > 0):
                    return
                status = result.stderr.strip() or 'The virtual cluster has no initialized data-node map'
            except subprocess.TimeoutExpired:
                status = 'SQL readiness probe timed out'
            state = run('docker', 'inspect', '--format', '{{.State.Status}}', name, expected=None).stdout.strip()
            if state and state != 'running':
                break
            time.sleep(1)
        logs = run('docker', 'logs', '--tail', '22', name, expected=None)
        detail = '\n'.join((status, logs.stdout, logs.stderr)).replace(password, '[fixture password]')
        raise AssertionError('Isolated GBase 8a virtual cluster did not become ready\n' + detail)

    def write_fence():
        sql(f"""CREATE TABLE rm_original.lock_probe(id BIGINT NOT NULL) DISTRIBUTED BY ('id');
                GRANT SELECT,INSERT ON rm_original.lock_probe TO '{actor}'@'%';""")
        client = ['docker', 'exec', '-i', '--user', 'gbase', name, 'bash', '-c',
                  'source ~/.gbase_profile && exec gccli -uroot -N -B --raw --unbuffered']
        holder = subprocess.Popen(client, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        writer = None
        try:
            holder.stdin.write("USE VC vc1;\nLOCK TABLES rm_original.lock_probe WRITE;\nSELECT 'LOCK_READY';\n")
            holder.stdin.flush()
            with selectors.DefaultSelector() as ready_streams:
                ready_streams.register(holder.stdout, selectors.EVENT_READ)
                assert ready_streams.select(10), 'Native lock did not report a result'
                if holder.stdout.readline().strip() != 'LOCK_READY':
                    detail = holder.communicate(timeout=10)[1]
                    raise AssertionError(detail.replace(password, '[fixture password]'))
            writer = subprocess.Popen([
                'docker', 'exec', '-i', '-e', 'GBASE_NATIVE_PASSWORD', '--user', 'gbase', name, 'bash', '-c',
                'source ~/.gbase_profile && exec gccli -u rm_seed_worker -p"$GBASE_NATIVE_PASSWORD" -N -B --raw --unbuffered'
            ], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=environment)
            writer.stdin.write("USE VC vc1;\nSELECT 'WRITER_READY';\nINSERT INTO rm_original.lock_probe VALUES (1);\n")
            writer.stdin.close()
            writer.stdin = None
            with selectors.DefaultSelector() as started:
                started.register(writer.stdout, selectors.EVENT_READ)
                assert started.select(10) and writer.stdout.readline().strip() == 'WRITER_READY', 'Ordinary writer did not connect'
            time.sleep(1)
            blocked = writer.poll() is None
            holder.stdin.write("UNLOCK TABLES;\n")
            unlocked, holder_failure = holder.communicate(timeout=10)
            assert holder.returncode == 0 and not unlocked.strip(), holder_failure
            _, writer_error = writer.communicate(timeout=15)
            assert writer.returncode == 0, writer_error.replace(password, '[fixture password]')
            assert sql('SELECT count(*) FROM rm_original.lock_probe;').stdout.strip() == '1'
            return ('PASS_NATIVE_WRITE_LOCK_BLOCKS_ORDINARY_WRITER_UNTIL_RELEASE'
                    if blocked else 'PASS_NATIVE_WRITE_LOCK_DOES_NOT_BLOCK_ORDINARY_WRITER')
        finally:
            for p in (holder, writer):
                if p is not None and p.poll() is None:
                    p.kill()
                    p.wait(timeout=10)

    artifact, driver = args.artifact.resolve(), args.driver.resolve()
    with artifact.open('rb') as package:
        artifact_sha256 = hashlib.file_digest(package, 'sha256').hexdigest()
    source = Path(__file__).resolve().parent / 'gbase8a' / (FIXTURE.rsplit('.', 1)[1] + '.java')
    with tempfile.TemporaryDirectory(prefix='rivomesh-gbase8a-export-') as temp:
        root = Path(temp)
        classes, exported, sealed, journal = (root / part for part in ('classes', 'export', 'sealed', 'journal'))
        for directory in (classes, exported, sealed, journal):
            directory.mkdir()
        exported.chmod(0o777)
        run(args.javac, '--release', '21', '-cp', os.pathsep.join(map(str, (artifact, driver))),
            '-d', classes, source)

        def phase(action, scope='matched', code=0):
            result = run('docker', 'run', '--pull=never', '--rm', '--network', network, '--entrypoint', 'java',
                         '--label', f'io.github.rivomesh.test={LABEL}', '--memory=300m', '--memory-swap=300m', '--cpus=0.75',
                         '-e', 'GBASE_NATIVE_URL', '-e', 'GBASE_NATIVE_PASSWORD', '-e', 'GBASE_NATIVE_ORIGINAL_ID',
                         '-e', 'GBASE_NATIVE_FILE_SHA256', '-e', 'RIVOMESH_GBASE8A_SEED_DIRECTORY=/rm-seed',
                         '-v', f'{sealed}:/rm-seed:ro', '-v', f'{classes}:/rm-classes:ro',
                         '-v', f'{journal}:/rm-journal:rw', '-v', f'{artifact}:/rm-app.jar:ro',
                         '-v', f'{driver}:/rm-driver.jar:ro', args.java_image,
                         '-Xmx144m', '-XX:ActiveProcessorCount=2', '-cp', '/rm-classes:/rm-app.jar:/rm-driver.jar',
                         FIXTURE, action, '/rm-journal/' + scope, '/rm-seed/retained.psv', expected=code)
            observations[action] = result.stdout.strip()
            if not observations[action].startswith('PASS_'):
                raise AssertionError('Missing native milestone for ' + action)

        try:
            # The vendor launcher records the first interface address when provisioning vc1.
            # Attach the private JDBC network only after the default bridge bootstrap has completed.
            run('docker', 'run', '-d', '--pull=never', '--name', name, '--hostname', name, '--network', 'bridge',
                '--label', f'io.github.rivomesh.test={LABEL}', '--memory=1792m', '--memory-swap=1792m', '--cpus=1',
                '-e', 'GBASE_EXTERNAL_PORT_GATE=false', '-v', f'{exported}:/rm-export:rw',
                '-v', f'{sealed}:/rm-sealed:ro', IMAGE, 'init')
            ready()
            run('docker', 'network', 'create', '--label', f'io.github.rivomesh.test={LABEL}', network)
            run('docker', 'network', 'connect', network, name)
            environment['GBASE_NATIVE_URL'] = (
                f'jdbc:gbase://{name}:5258/rm_stage_meta?vcName=vc1&useSSL=false&characterEncoding=UTF-8')
            sql(f'''
CREATE DATABASE rm_original;
CREATE TABLE rm_original.orders(id BIGINT NOT NULL,note VARCHAR(96)) DISTRIBUTED BY ('id');
INSERT INTO rm_original.orders VALUES (1,CONCAT('原始|',CHAR(10))),(2,NULL),(3,'');
CREATE USER '{actor}'@'%' IDENTIFIED BY '{password}';
''')
            if args.write_fence:
                observations['writeLock'] = write_fence()
                print(observations['writeLock'], flush=True)
            for namespace in ('rm_stage_meta', 'rm_stage_data', 'rm_new_bad_meta', 'rm_new_bad'):
                sql(f'CREATE DATABASE {namespace};'
                    f"GRANT SELECT, INSERT, CREATE, CREATE VIEW, SHOW VIEW ON {namespace}.* TO '{actor}'@'%';")
            environment['GBASE_NATIVE_ORIGINAL_ID'] = sql(
                "SELECT table_id FROM information_schema.tables WHERE table_schema='rm_original' AND table_name='orders';").stdout.strip()
            select = """SELECT CAST(id AS CHAR),CASE WHEN note IS NULL THEN 'N' ELSE CONCAT('S',HEX(note)) END
FROM rm_original.orders WHERE id BETWEEN 1 AND 3 ORDER BY id
INTO OUTFILE '/rm-export/desired.psv' FIELDS TERMINATED BY '|' LINES TERMINATED BY '\\n';"""
            sql(select.replace('desired', 'retained'))
            sql("UPDATE rm_original.orders SET note='changed' WHERE id=1;"
                "INSERT INTO rm_original.orders VALUES (4,'only original');")
            sql(select.replace('desired', 'replacement'))
            refused = sql(select.replace('/rm-export/desired', '/rm-sealed/rejected'), expected=None)
            if refused.returncode == 0 or 'Read-only file system' not in refused.stderr:
                raise AssertionError('Native export wrote to the read-only path')
            retained, saved, changed = (sealed / item for item in ('retained.psv', 'retained.keep', 'replacement.psv'))
            for destination in (retained, changed):
                paths = [p for p in exported.glob(destination.name) if p.is_file()]
                paths.extend(p for p in exported.glob(destination.name + '/*') if p.is_file())
                if len(paths) != 1:
                    raise AssertionError('Expected one native export file')
                paths[0].rename(destination)
            environment['GBASE_NATIVE_FILE_SHA256'] = hashlib.sha256(retained.read_bytes()).hexdigest()
            run('docker', 'update', '--memory=1408m', '--memory-swap=1408m', name)
            phase('mismatch', 'negative')
            phase('half', code=75)
            time.sleep(1)
            retained.rename(saved)
            changed.rename(retained)
            try:
                phase('changed-seed')
            finally:
                retained.rename(changed)
                saved.rename(retained)
            phase('visible', code=75)
            time.sleep(1)
            retained.rename(saved)
            phase('resume')
            if args.public_read_name:
                def identified(name):
                    return sql("SELECT table_id FROM information_schema.tables "
                               "WHERE table_schema='rm_original' AND table_name='" + name + "';").stdout.strip()

                def content(relation):
                    return sql(f"SELECT id,HEX(note) FROM {relation} ORDER BY id;").stdout.strip()

                original_id = identified('orders')
                original_rows = content('rm_original.orders')
                managed_rows = content('rm_stage_data.orders')
                assert original_id == environment['GBASE_NATIVE_ORIGINAL_ID'] and original_rows != managed_rows
                assert not identified('orders_previous')
                sql("RENAME TABLE rm_original.orders TO rm_original.orders_previous;")
                # The next client observes the catalog after an interrupted operation.
                assert not identified('orders')
                assert identified('orders_previous') == original_id
                assert content('rm_original.orders_previous') == original_rows
                sql("CREATE VIEW rm_original.orders AS SELECT id,note FROM rm_stage_data.orders;")
                assert content('rm_original.orders') == managed_rows
                assert content('rm_original.orders_previous') == original_rows
                assert content('rm_stage_data.orders') == managed_rows
                sql("DROP VIEW rm_original.orders;")
                assert not identified('orders') and identified('orders_previous') == original_id
                sql("RENAME TABLE rm_original.orders_previous TO rm_original.orders;")
                assert identified('orders') == original_id and content('rm_original.orders') == original_rows
                observations['publicReadName'] = 'PASS_ARCHIVE_ID_RETAINED_READ_NAME_RECOVERED_AND_REVERSED'
            history = sql("SELECT table_name FROM information_schema.tables WHERE table_schema='rm_stage_meta' "
                          "AND table_name LIKE 'rm8a_row_%';").stdout.strip()
            if not re.fullmatch(r'rm8a_row_[a-f0-9]{24}', history):
                raise AssertionError('Unexpected backing table')
            definition = sql(f'SHOW CREATE TABLE rm_stage_meta.{history};').stdout.strip().split('\t', 1)[1]
            replacement, count = re.subn(r'^CREATE TABLE "' + history + r'"',
                                        f'CREATE TABLE rm_stage_meta.{history}', definition, count=1)
            if count != 1:
                raise AssertionError('Unexpected native history definition')
            sql(f'DROP TABLE rm_stage_meta.{history};' + replacement + ';')
            if definition != sql(f'SHOW CREATE TABLE rm_stage_meta.{history};').stdout.strip().split('\t', 1)[1]:
                raise AssertionError('Recreated history shape differed')
            phase('replaced-native')
            actual = sql('SELECT id,HEX(note) FROM rm_original.orders ORDER BY id;').stdout.strip()
            if actual != '1\t6368616E676564\n2\tNULL\n3\t\n4\t6F6E6C79206F726967696E616C':
                raise AssertionError('Writable original changed during certified copy')
            observations['original'] = 'PASS_WRITABLE_ORIGINAL_RETAINED'
        finally:
            owner = run('docker', 'inspect', '--format', '{{index .Config.Labels "io.github.rivomesh.test"}}',
                        name, expected=None)
            if owner.returncode == 0:
                if owner.stdout.strip() != LABEL:
                    raise AssertionError('Unexpected container owner')
                run('docker', 'rm', '--force', '--volumes', name)
            owner = run('docker', 'network', 'inspect', '--format', '{{index .Labels "io.github.rivomesh.test"}}',
                        network, expected=None)
            if owner.returncode == 0:
                if owner.stdout.strip() != LABEL:
                    raise AssertionError('Unexpected network owner')
                run('docker', 'network', 'rm', network)
    with artifact.open('rb') as package:
        if hashlib.file_digest(package, 'sha256').hexdigest() != artifact_sha256:
            raise AssertionError('Packaged artifact changed during the native run')
    report = {'status': 'PASS', 'engine': VERSION, 'artifactSha256': artifact_sha256,
              'fixtures': observations, 'ownedDockerResourcesRemoved': True}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + '\n')
    print('PASS native GBase 8a export baseline')


if __name__ == '__main__':
    main()
