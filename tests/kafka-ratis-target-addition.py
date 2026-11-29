#!/usr/bin/env python3
"""Verify fixed Topic append over a three-member Ratis control test and native Kafka."""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import socket
import subprocess
import tempfile
import time


def free_port():
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        return listener.getsockname()[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('artifact', 'pg-bin', 'psql', 'java', 'output'):
        parser.add_argument('--' + name, type=lambda value: Path(value).resolve(), required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    tests = Path(__file__).resolve().parent
    kafka = runpy.run_path(str(tests / 'kafka-notice-writer-run.py'))
    image = 'apache/kafka:4.1.2'
    broker = 'rivo-kafka-append-' + secrets.token_hex(4)
    cluster = base64.urlsafe_b64encode(secrets.token_bytes(16)).decode().rstrip('=')
    postgres_password, kafka_password = (secrets.token_hex(24) for _ in range(2))
    artifact_sha = hashlib.sha256(args.artifact.read_bytes()).hexdigest()

    def redacted(value):
        return value.replace(postgres_password, '[fixture credential]').replace(kafka_password, '[fixture credential]')

    def run(*command, statement=None, timeout=45, check=True):
        result = subprocess.run(command, input=statement, capture_output=True, text=True, timeout=timeout)
        if check and result.returncode:
            raise RuntimeError(redacted(result.stdout + result.stderr))
        return result.stdout.strip()

    def ready(port):
        end = time.monotonic() + 20
        while time.monotonic() < end:
            try:
                with socket.create_connection(('127.0.0.1', port), timeout=.3):
                    return
            except OSError:
                time.sleep(.15)
        raise RuntimeError('Disposable Kafka external listener did not start')

    def broker_recovered(port):
        ready(port)
        end = time.monotonic() + 48
        while time.monotonic() < end:
            try:
                probe = subprocess.run(('docker', 'exec', broker, '/opt/kafka/bin/kafka-topics.sh',
                    '--bootstrap-server', '127.0.0.1:9092', '--list'), capture_output=True, text=True, timeout=12)
                if probe.returncode == 0 and 'rivo_append_base_append' in probe.stdout.splitlines():
                    return
            except subprocess.TimeoutExpired:
                pass
            time.sleep(.5)
        raise RuntimeError('Kafka restarted without the original native topic')

    run('docker', 'image', 'inspect', image)
    with tempfile.TemporaryDirectory(prefix='rivo-kafka-append-') as directory:
        root = Path(directory).resolve()
        root.chmod(0o755)
        classes, data, java_tmp = (root / name for name in ('classes', 'pg', 'tmp'))
        classes.mkdir()
        java_tmp.mkdir()
        pg_port, broker_port = free_port(), free_port()
        ctl = (args.pg_bin / 'pg_ctl', '-D', data)
        run(args.pg_bin / 'initdb', '-D', data, '-U', 'fixture_owner', '--no-locale', '--encoding=UTF8',
            '--auth-local=trust', '--auth-host=scram-sha-256')
        run(*ctl, '-l', root / 'pg.log', '-o', f'-h 127.0.0.1 -p {pg_port} -k {root} -c shared_buffers=24MB',
            '-w', 'start')
        child = None
        log = root / 'fixture.log'
        try:
            run(args.psql, '-XAt', '-v', 'ON_ERROR_STOP=1', '-U', 'fixture_owner', '-d', 'postgres',
                '-h', root, '-p', str(pg_port), statement=f"ALTER ROLE fixture_owner PASSWORD '{postgres_password}';")
            run(args.java.with_name('javac'), '--release', '21', '-cp', args.artifact, '-d', classes,
                tests / 'roles' / 'TargetAdditionNative.java')
            trust, trust_password = kafka['provision_tls'](root, str(args.java.with_name('keytool')))
            kafka['start'](root, broker_port, trust_password, broker, cluster, image=image, persistent=True)
            kafka['provision_users'](broker, kafka_password)
            acls = ('docker', 'exec', broker, '/opt/kafka/bin/kafka-acls.sh', '--bootstrap-server', '127.0.0.1:9092',
                    '--add', '--allow-principal', 'User:fixture-writer')
            run(*acls, '--cluster', '--operation', 'Describe', '--operation', 'DescribeConfigs', '--operation', 'IdempotentWrite')
            run(*acls, '--topic', 'rivo_append_', '--resource-pattern-type', 'prefixed',
                '--operation', 'Describe', '--operation', 'DescribeConfigs', '--operation', 'Read', '--operation', 'Write')
            ready(broker_port)
            env = dict(os.environ, TARGET_ADDITION_POSTGRES_PASSWORD=postgres_password,
                       TARGET_ADDITION_KAFKA_ADMIN='fixture-admin', TARGET_ADDITION_KAFKA_ADMIN_PASSWORD=kafka_password+'-admin',
                       TARGET_ADDITION_KAFKA_USERNAME='fixture-writer', TARGET_ADDITION_KAFKA_PASSWORD=kafka_password+'-writer',
                       TARGET_ADDITION_KAFKA_RESTART_DIR=str(root))
            with log.open('w') as output:
                child = subprocess.Popen([args.java, '-Xmx512m', '-XX:ActiveProcessorCount=2',
                    f'-Djava.io.tmpdir={java_tmp}', f'-Djavax.net.ssl.trustStore={trust}',
                    f'-Djavax.net.ssl.trustStorePassword={trust_password}', '-cp', f'{classes}{os.pathsep}{args.artifact}',
                    'TargetAdditionNative', f'jdbc:postgresql://127.0.0.1:{pg_port}/postgres?connectTimeout=5&socketTimeout=22',
                    'fixture_owner', f'kafka://127.0.0.1:{broker_port}', 'rivo_append_base', 'ratis-kafka-fixed-append'],
                    env=env, stdout=output, stderr=subprocess.STDOUT)
            end = time.monotonic() + 165
            restarted = False
            while child.poll() is None and time.monotonic() < end:
                stop, start = root / 'stop-completed', root / 'start-completed'
                if (root / 'stop-request').exists() and not stop.exists():
                    run('docker', 'kill', '--signal=KILL', broker)
                    stop.write_text('confirmed')
                if (root / 'start-request').exists() and not start.exists():
                    run('docker', 'start', broker)
                    broker_recovered(broker_port)
                    start.write_text('confirmed')
                    restarted = True
                time.sleep(.1)
            if child.poll() != 0:
                raise RuntimeError('Kafka native append failed. See the fixture log.')
            result = json.loads([line for line in log.read_text().splitlines() if line.startswith('{')][-1])
            assert restarted and result['nativeAppendReceipt']
        finally:
            if child is not None and child.poll() is None:
                child.kill()
                child.wait(timeout=10)
            if log.is_file():
                (args.output / log.name).write_text(redacted(log.read_text()))
            broker_log = subprocess.run(('docker', 'logs', broker), capture_output=True, text=True, timeout=15)
            if broker_log.returncode == 0:
                (args.output / 'broker.log').write_text(redacted(broker_log.stdout + broker_log.stderr))
            run('docker', 'rm', '-v', '-f', broker, check=False)
            run(*ctl, '-m', 'fast', '-w', 'stop')
    assert hashlib.sha256(args.artifact.read_bytes()).hexdigest() == artifact_sha
    assert not run('docker', 'ps', '-aq', '--filter', f'name={broker}')
    (args.output / 'manifest.json').write_text(json.dumps(dict(result, artifactSha256=artifact_sha,
        broker=image, brokerRestarted=True, sourcePositions='synthetic MySQL GTIDs'), indent=2) + '\n')
    print('PASS fixed physical Topic, Ratis admission, first native receipt and broker restart')


if __name__ == '__main__':
    main()
