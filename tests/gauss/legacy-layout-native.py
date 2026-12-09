#!/usr/bin/env python3
"""Exercise the GAUSS alias with separate previous and candidate Worker JVMs."""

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


ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / ('connectors/products/relational/gaussdb/src/main/java/io/github/rivomesh/cdc/'
                 'GaussLegacyTargetLayout.java')
NATIVE = ROOT / 'tests/gauss/GaussLegacyLayoutNative.java'


def digest(path):
    with path.open('rb') as source:
        return hashlib.file_digest(source, 'sha256').hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('legacy-artifact', 'candidate-artifact', 'java', 'output'):
        parser.add_argument('--' + name, type=Path, required=True)
    parser.add_argument('--classes', type=Path, help='Optional candidate application class overlay')
    parser.add_argument('--pg-bin', type=Path, help='Host PostgreSQL bin directory for an isolated native instance')
    parser.add_argument('--psql', default='psql')
    parser.add_argument('--gauss-image', help='Cached Huawei Developer Edition image with fixture password-file entrypoint')
    args = parser.parse_args()
    if bool(args.pg_bin) == bool(args.gauss_image):
        parser.error('Choose exactly one native runtime')
    args.output.parent.mkdir(parents=True, exist_ok=True)
    password = 'Rgm8!' + secrets.token_hex(12)
    environment = dict(os.environ, RIVO_GAUSS_LAYOUT_PASSWORD=password)

    def run(*argv, sql=None, check=True, timeout=45):
        result = subprocess.run(argv, input=sql, text=True, capture_output=True, env=environment, timeout=timeout)
        if check and result.returncode:
            raise RuntimeError((result.stdout + result.stderr).replace(password, '[fixture credential]')[-3200:])
        return result

    temp_parent = args.output.parent.resolve() if args.gauss_image else '/tmp'
    with tempfile.TemporaryDirectory(prefix='rivo-gauss-alias-', dir=temp_parent) as directory:
        temporary = Path(directory)
        classes = temporary / 'classes'
        classes.mkdir()
        run(args.java.with_name('javac'), '--release', '21', '-cp', args.candidate_artifact, '-d', classes, NATIVE)
        if args.pg_bin:
            result = postgres(args, run, temporary, classes, password)
        else:
            result = huawei(args, run, temporary, classes, password)
        result.update(legacyArtifactSha256=digest(args.legacy_artifact), candidateArtifactSha256=digest(args.candidate_artifact),
                      reviewSourceSha256=digest(SOURCE), fixtureSourceSha256=digest(NATIVE), fixtureRemoved=True)
        if args.classes:
            result['candidateJdbcSinkClassSha256'] = digest(args.classes / 'io/github/rivomesh/cdc/JdbcSink.class')
    args.output.write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps(result, indent=2))


def exercise(args, run, temporary, classes, endpoint, engine):
    main_class = 'io.github.rivomesh.cdc.GaussLegacyLayoutNative'
    url = f'jdbc:postgresql://{endpoint}/gauss_alias?prepareThreshold=0&connectTimeout=3&socketTimeout=15'
    java = [args.java, '-Xmx128m', '-XX:ActiveProcessorCount=2', '-cp']
    seed = run(*java, os.pathsep.join(map(str, (classes, args.legacy_artifact))), main_class,
               'seed', url, 'alias_writer', temporary, engine, timeout=75).stdout
    seed_objects = json.loads(next(line.removeprefix('LEGACY_SEEDED ') for line in seed.splitlines()
                                   if line.startswith('LEGACY_SEEDED ')))
    print('Previous Worker committed the native receipt before journal acknowledgement', flush=True)

    overlay = [args.classes] if args.classes else []
    classpath = os.pathsep.join(map(str, [classes, *overlay, args.candidate_artifact]))
    verified = run(*java, classpath, main_class, 'verify', url, 'alias_writer', temporary, engine, timeout=90).stdout
    result = json.loads(next(line.removeprefix('REPORT ') for line in verified.splitlines() if line.startswith('REPORT ')))
    assert result['legacyObjects'] == seed_objects
    return result


def postgres(args, run, temporary, classes, password):
    with socket.socket() as reservation:
        reservation.bind(('127.0.0.1', 0))
        port = reservation.getsockname()[1]
    data = temporary / 'postgres'
    pg_ctl = args.pg_bin / 'pg_ctl'
    run(args.pg_bin / 'initdb', '-D', data, '-U', 'fixture_owner', '--no-locale', '--encoding=UTF8',
        '--auth-local=trust', '--auth-host=scram-sha-256')
    run(pg_ctl, '-D', data, '-l', temporary / 'postgres.log', '-o',
        f'-h 127.0.0.1 -p {port} -k {temporary} -c shared_buffers=24MB', '-w', 'start')
    try:
        run(args.psql, '-qXAt', '-v', 'ON_ERROR_STOP=1', '-U', 'fixture_owner', '-d', 'postgres',
            '-h', temporary, '-p', str(port), sql=f"CREATE USER alias_writer PASSWORD '{password}';\n"
            'CREATE DATABASE gauss_alias OWNER alias_writer;')
        result = exercise(args, run, temporary, classes, f'127.0.0.1:{port}', 'POSTGRESQL')
        result['nativeVersion'] = run(args.pg_bin / 'postgres', '--version').stdout.strip()
        result['driver'] = 'org.postgresql.Driver'
        return result
    finally:
        run(pg_ctl, '-D', data, '-m', 'fast', '-w', 'stop')


def huawei(args, run, temporary, classes, password):
    fixture = 'rivo-gauss-alias-' + secrets.token_hex(5)
    label = 'ux02-gauss-legacy-alias'
    secret = temporary / 'password'
    secret.write_text(password + '\n')
    secret.chmod(0o600)

    def sql(statement, database='postgres', check=True):
        return run('docker', 'exec', '-i', fixture, 'runuser', '-u', 'omm', '--', '/opt/gauss/bin/gsql',
                   '-X', '-q', '-A', '-t', '-v', 'ON_ERROR_STOP=1', '-d', database,
                   sql=statement + ';\n', check=check)

    try:
        run('docker', 'run', '-d', '--pull=never', '--name', fixture, '--label', f'io.github.rivomesh.test={label}',
            '--platform', 'linux/arm64', '--memory', '2600m', '--cpus', '2', '--shm-size', '512m',
            '-p', '127.0.0.1::5432', '-v', f'{secret}:/run/secrets/db-password:ro', '-v', '/data', args.gauss_image)
        deadline = time.monotonic() + 300
        while time.monotonic() < deadline:
            ready = sql('SELECT 1', check=False)
            if ready.stdout.strip() == '1':
                break
            state = run('docker', 'inspect', '--format', '{{.State.Running}} {{.State.ExitCode}}', fixture)
            if state.stdout.startswith('false '):
                raise RuntimeError(f'Huawei Developer fixture exited during startup ({state.stdout.strip()})')
            if 'Please use "ALTER ROLE' in ready.stdout + ready.stderr:
                sql(f"ALTER ROLE omm PASSWORD 'A{password}'")
            time.sleep(2)
        else:
            raise RuntimeError('Huawei Developer fixture did not become ready')
        sql(f"CREATE USER alias_writer WITH PASSWORD '{password}'")
        sql("CREATE DATABASE gauss_alias OWNER alias_writer DBCOMPATIBILITY 'B'")
        endpoint = run('docker', 'port', fixture, '5432/tcp').stdout.strip()
        result = exercise(args, run, temporary, classes, endpoint, 'HUAWEI_DEVELOPER_B')
        result['nativeVersion'] = sql('SELECT pg_catalog.version()', 'gauss_alias').stdout.strip()
        result['driver'] = 'io.github.rivomesh.gaussdb.jdbc.Driver'
        result['imageId'] = run('docker', 'image', 'inspect', '--format', '{{.Id}}', args.gauss_image).stdout.strip()
        return result
    finally:
        owned = run('docker', 'inspect', '--format', '{{index .Config.Labels "io.github.rivomesh.test"}}', fixture, check=False)
        if not owned.returncode:
            assert owned.stdout.strip() == label
            run('docker', 'container', 'rm', '--force', '--volumes', fixture)
        assert run('docker', 'inspect', fixture, check=False).returncode


if __name__ == '__main__':
    main()
