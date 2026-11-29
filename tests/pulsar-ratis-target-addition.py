#!/usr/bin/env python3
"""Verify an offline Ratis append with an isolated Pulsar broker and PostgreSQL journal."""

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
from urllib.request import urlopen

import pulsar_fixture


def free_port():
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        return listener.getsockname()[1]


def sha256(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('artifact', 'pg-bin', 'psql', 'java', 'output'):
        parser.add_argument('--' + name, type=lambda value: Path(value).resolve(), required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    password = secrets.token_hex(24)
    suffix = secrets.token_hex(6)
    container = 'rivo-pulsar-append-' + suffix
    artifact = sha256(args.artifact)
    pg_port, wire_port, admin_port = (free_port() for _ in range(3))
    admin = f'http://127.0.0.1:{admin_port}'

    def redact(value):
        return value.replace(password, '[fixture credential]')

    def run(*command, statement=None, check=True):
        result = subprocess.run(command, input=statement, capture_output=True, text=True, timeout=45)
        if check and result.returncode:
            raise RuntimeError(redact(result.stdout + result.stderr))
        return result.stdout.strip()

    def await_broker(timeout):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                with urlopen(admin + '/admin/v2/namespaces/public/default/replication', timeout=.5) as response:
                    if 'standalone' in json.load(response):
                        with socket.create_connection(('127.0.0.1', wire_port), timeout=.5):
                            return
            except (OSError, ValueError):
                pass
            time.sleep(.3)
        raise RuntimeError('Pulsar did not bring up its persistent namespace')

    def broker_state(field):
        return run('docker', 'inspect', '--format', '{{.State.' + field + '}}', container)

    with tempfile.TemporaryDirectory(prefix='rivo-pulsar-append-') as temporary:
        root = Path(temporary)
        data, classes, store = (root / name for name in ('pg', 'classes', 'pulsar'))
        classes.mkdir()
        store.mkdir()
        store.chmod(0o777)
        ctl = (args.pg_bin / 'pg_ctl', '-D', data)
        psql = (args.psql, '-XqAt', '-v', 'ON_ERROR_STOP=1', '-U', 'fixture_owner', '-d', 'postgres',
                '-h', root, '-p', str(pg_port))
        fixture = Path(__file__).with_name('roles') / 'TargetAdditionNative.java'
        run(args.java.with_name('javac'), '--release', '21', '-cp', args.artifact, '-d', classes, fixture)
        run(args.pg_bin / 'initdb', '-D', data, '-U', 'fixture_owner', '--no-locale', '--encoding=UTF8',
            '--auth-local=trust', '--auth-host=scram-sha-256')
        run(*ctl, '-l', root / 'pg.log', '-o', f'-h 127.0.0.1 -p {pg_port} -k {root} -c shared_buffers=32MB', '-w', 'start')
        reports = {}
        try:
            run(*psql, statement=f"ALTER ROLE fixture_owner PASSWORD '{password}';")
            settings = pulsar_fixture.environment('127.0.0.1', wire_port, admin_port)
            settings['PULSAR_MEM'] = '-Xms128m -Xmx490m -XX:MaxDirectMemorySize=230m -XX:ActiveProcessorCount=2'
            broker_args = [argument for key, value in settings.items() for argument in ('-e', f'{key}={value}')]
            run('docker', 'run', '-d', '--pull=never', '--name', container, '--memory', pulsar_fixture.MEMORY,
                '--memory-swap', pulsar_fixture.MEMORY, '--cpus', '1.5',
                '-p', f'127.0.0.1:{wire_port}:{wire_port}', '-p', f'127.0.0.1:{admin_port}:{admin_port}',
                '--mount', f'type=bind,source={store},target={pulsar_fixture.DATA}',
                *broker_args, pulsar_fixture.IMAGE, *pulsar_fixture.COMMAND)
            await_broker(60)
            for mode in ('ratis-pulsar-managed', 'ratis-pulsar-isolation'):
                database = mode.replace('-', '_')
                run(*psql, statement=f'CREATE DATABASE {database};')
                control = root / mode
                control.mkdir()
                log = control / 'fixture.log'
                with log.open('w') as output:
                    child = subprocess.Popen([args.java, '-Xmx256m', '-XX:ActiveProcessorCount=2', '-cp',
                        f'{classes}{os.pathsep}{args.artifact}', 'TargetAdditionNative',
                        f'jdbc:postgresql://127.0.0.1:{pg_port}/{database}?connectTimeout=5&socketTimeout=22',
                        'fixture_owner', f'pulsar://127.0.0.1:{wire_port}', f'{mode}-{suffix}', mode],
                        env=dict(os.environ, TARGET_ADDITION_POSTGRES_PASSWORD=password, TARGET_ADDITION_PULSAR_ADMIN_URL=admin,
                                 TARGET_ADDITION_PULSAR_RESTART_DIR=str(control)), stdout=output, stderr=subprocess.STDOUT)
                try:
                    deadline = time.monotonic() + 240
                    stop, start = control / 'stop-completed', control / 'start-completed'
                    original = broker_state('StartedAt')
                    while child.poll() is None and time.monotonic() < deadline:
                        if (control / 'stop-request').exists() and not stop.exists():
                            run('docker', 'kill', '--signal', 'KILL', container)
                            if broker_state('Running') != 'false':
                                raise RuntimeError('Pulsar did not stop')
                            stop.write_text('confirmed')
                        if (control / 'start-request').exists() and not start.exists():
                            run('docker', 'start', container)
                            await_broker(60)
                            if broker_state('StartedAt') == original:
                                raise RuntimeError('Pulsar did not reopen its persisted store')
                            start.write_text('confirmed')
                        time.sleep(.1)
                    if child.poll() is None or child.returncode:
                        raise RuntimeError(f'{mode} failed. See {args.output / (mode + ".log")}')
                    reports[mode] = json.loads([line for line in log.read_text().splitlines() if line.startswith('{"')][-1])
                    if mode == 'ratis-pulsar-managed' and (
                            not start.exists() or not reports[mode]['nativeReceiptPreservedAndAdvanced']):
                        raise RuntimeError('Missing broker restart or native receipt evidence')
                    print('PASS', mode, flush=True)
                finally:
                    if child.poll() is None:
                        child.kill()
                        child.wait(timeout=10)
                    (args.output / f'{mode}.log').write_text(redact(log.read_text()))
            postgres_version = run(*psql, statement='SHOW server_version;')
            image_id = run('docker', 'image', 'inspect', '--format', '{{.Id}}', pulsar_fixture.IMAGE)
        finally:
            try:
                broker_log = subprocess.run(['docker', 'logs', '--tail', '200', container], capture_output=True,
                                            text=True, timeout=15)
                if broker_log.returncode == 0:
                    (args.output / 'pulsar.log').write_text(redact(broker_log.stdout + broker_log.stderr))
            finally:
                try:
                    run('docker', 'rm', '-fv', container, check=False)
                    remaining = run('docker', 'ps', '-aq', '--filter', f'name=^/{container}$')
                    if remaining:
                        raise RuntimeError(f'Disposable fixture container still exists: {container}')
                finally:
                    run(*ctl, '-m', 'fast', '-w', 'stop')

    if sha256(args.artifact) != artifact:
        raise RuntimeError('Artifact changed during acceptance')
    result = dict(status='PASS', artifactSha256=artifact, fixtureSha256=sha256(fixture), brokerImage=pulsar_fixture.IMAGE,
                  brokerImageId=image_id, postgresVersion=postgres_version, sourcePositions='synthetic MySQL GTIDs',
                  controlTopology='three Ratis services', cases=reports)
    (args.output / 'manifest.json').write_text(json.dumps(result, indent=2) + '\n')


if __name__ == '__main__':
    main()
