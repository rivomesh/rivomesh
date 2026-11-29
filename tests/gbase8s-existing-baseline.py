#!/usr/bin/env python3
"""Verify the existing-table incremental baseline against the pinned GBase 8s server."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import tempfile
import time


IMAGE = 'rivomesh-fixtures/gbase8s:e5faf7135'
IMAGE_ID = 'sha256:05044fe4a1ab99329e6e7022f71ebe17f56a92c14d3cf50e4b45ad8ccad283fb'
FIXTURE = Path(__file__).with_name('gbase8s') / 'Gbase8sExistingBaselineNative.java'
CASES = {'start': 'rivo8s_match', 'mismatch': 'rivo8s_mismatch', 'raw': 'rivo8s_raw', 'lbac': 'rivo8s_lbac'}
PLAIN_TABLE = '(id BIGINT NOT NULL, sub_id BIGINT NOT NULL, label VARCHAR(80) NOT NULL, PRIMARY KEY(id,sub_id)) LOCK MODE ROW'


def sha256(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def initialize_case(mode, database):
    statements = [f'CREATE DATABASE {database} WITH LOG;', 'GRANT RESOURCE TO baselineverify;',
                  f'CREATE TABLE base_a {PLAIN_TABLE};']
    if mode == 'raw':
        statements.append('CREATE RAW TABLE base_b (id BIGINT,sub_id BIGINT,label VARCHAR(80)) LOCK MODE ROW;')
    elif mode == 'lbac':
        statements.extend(("CREATE SECURITY LABEL COMPONENT fixture_labels SET {'hidden','visible'};",
                           'CREATE SECURITY POLICY fixture_visibility COMPONENTS fixture_labels;',
                           "CREATE SECURITY LABEL fixture_visibility.hidden COMPONENT fixture_labels 'hidden';",
                           'CREATE TABLE base_b (session_label IDSSECURITYLABEL,id BIGINT,sub_id BIGINT,label VARCHAR(80)) '
                           'SECURITY POLICY fixture_visibility LOCK MODE ROW;'))
    else:
        statements.append(f'CREATE TABLE base_b {PLAIN_TABLE};')
    statements.append("INSERT INTO base_a VALUES(1,10,'first');")
    if mode != 'lbac':
        value = 'wrong' if mode == 'mismatch' else 'second'
        statements.append(f"INSERT INTO base_b VALUES(1,10,'{value}');")
    statements.extend(f'GRANT SELECT, INSERT, UPDATE, DELETE ON {table} TO baselineverify;'
                      for table in ('base_a', 'base_b'))
    return '\n'.join(statements) + '\n'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ('artifact', 'jdbc-driver', 'java', 'output'):
        parser.add_argument('--' + option, type=lambda value: Path(value).resolve(), required=True)
    parser.add_argument('--image', default=IMAGE, help='Local alias for the pinned ARM64 fixture image')
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    container = 'rivo-gbase8s-baseline-' + secrets.token_hex(5)
    admin, writer = (secrets.token_hex(18) + 'Aa91' for _ in range(2))
    env = dict(os.environ, USERPASS=admin, GBASE_NATIVE_ADMIN=admin, GBASE_NATIVE_VERIFIER=writer)
    artifact_hash = sha256(args.artifact)

    def run(*command, statement=None, check=True, timeout=50):
        result = subprocess.run(command, input=statement, env=env, capture_output=True, text=True, timeout=timeout)
        detail = (result.stdout + result.stderr).replace(admin, '[fixture credential]').replace(writer, '[fixture credential]')
        if check and result.returncode:
            raise RuntimeError(detail)
        return detail.strip()

    def sql(statement):
        detail = run('docker', 'exec', '-i', container, 'su', '-', 'gbasedbt', '-c', 'dbaccess - -', statement=statement)
        if re.search(r'^\s*-?\d{3,5}:', detail, re.M):
            raise RuntimeError(detail)

    def await_online():
        deadline = time.monotonic() + 100
        while time.monotonic() < deadline:
            if 'On-Line' in run('docker', 'exec', container, 'su', '-', 'gbasedbt', '-c', 'onstat -', check=False):
                return
            time.sleep(.7)
        raise RuntimeError('Private GBase 8s did not come online')

    def started_at():
        return run('docker', 'inspect', '--format', '{{.State.StartedAt}}', container)

    if run('docker', 'image', 'inspect', '--format', '{{.Id}} {{.Architecture}}', args.image) != IMAGE_ID + ' arm64':
        raise RuntimeError('Local image did not match the pinned ARM64 fixture')
    with tempfile.TemporaryDirectory(prefix='rivo-gbase8s-baseline-') as workspace:
        work = Path(workspace)
        classpath = os.pathsep.join(map(str, [args.artifact, args.jdbc_driver]))
        run(args.java.with_name('javac'), '--release', '21', '-cp', classpath, '-d', work, FIXTURE)
        native_classpath = str(work) + os.pathsep + classpath
        cases = {}
        try:
            run('docker', 'run', '-d', '--pull=never', '--platform', 'linux/arm64', '--name', container,
                '--label', 'io.github.rivomesh.test=ux11-8s-baseline', '--memory', '2500m', '--memory-swap', '2500m',
                '--cpus', '1.75', '--shm-size', '768m', '-p', '127.0.0.1::9088', '-e', 'SERVERNAME=gbase01',
                '-e', 'USERPASS', '-e', 'CPUS=1', '-e', 'MEMS=1536', args.image)
            await_online()
            run('docker', 'exec', '-u', '0', container, 'useradd', '-m', 'baselineverify')
            run('docker', 'exec', '-i', '-u', '0', container, 'chpasswd', statement=f'baselineverify:{writer}\n')
            sql('CREATE DATABASE rivo8s_admin WITH LOG;\nGRANT DBSECADM TO gbasedbt;\n')
            for mode, database in CASES.items():
                sql(initialize_case(mode, database))

            def verify(mode, database, journal):
                endpoint = run('docker', 'port', container, '9088/tcp')
                url = f'jdbc:gbasedbt-sqli://{endpoint}/{database}:GBASEDBTSERVER=gbase01;DB_LOCALE=zh_CN.utf8;CLIENT_LOCALE=zh_CN.utf8;DELIMIDENT=Y'
                detail = run(args.java, '-XX:ActiveProcessorCount=2', '-Xmx192m', '-cp', native_classpath,
                             'io.github.rivomesh.cdc.Gbase8sExistingBaselineNative', url, database, work / journal, mode,
                             check=False)
                log = args.output / f'{mode}.log'
                log.write_text(detail + '\n')
                summaries = [line for line in detail.splitlines() if line.startswith('{"')]
                summary = json.loads(summaries[-1]) if summaries else {}
                if summary.get('status') != 'PASS':
                    raise RuntimeError(f'{mode} failed. See {log}')
                cases[mode] = summary
                print('PASS', mode, flush=True)

            for mode, database in CASES.items():
                verify(mode, database, mode)
            verify('lock', CASES['start'], 'start')
            previous = started_at()
            run('docker', 'restart', '--timeout', '12', container)
            await_online()
            if previous == started_at():
                raise RuntimeError('Pinned GBase process did not restart')
            verify('resume', CASES['start'], 'start')
            version = run('docker', 'exec', container, 'su', '-', 'gbasedbt', '-c', 'onstat -V')
        finally:
            run('docker', 'rm', '-fv', container, check=False)
            if run('docker', 'ps', '-aq', '--filter', f'name=^/{container}$'):
                raise RuntimeError('The disposable GBase container still exists')

    if artifact_hash != sha256(args.artifact):
        raise RuntimeError('Packaged artifact changed during acceptance')
    report = dict(status='PASS', artifactSha256=artifact_hash, driverSha256=sha256(args.jdbc_driver),
                  fixtureSha256=sha256(FIXTURE), imageId=IMAGE_ID, nativeVersion=version,
                  input='normalized MySQL GTID fixture transactions', fixtureRemoved=True, cases=cases)
    (args.output / 'manifest.json').write_text(json.dumps(report, indent=2) + '\n')


if __name__ == '__main__':
    main()
