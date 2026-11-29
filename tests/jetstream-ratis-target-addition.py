#!/usr/bin/env python3
"""Run the reserved JetStream target-addition acceptance on isolated host processes."""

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


def free_port():
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        return listener.getsockname()[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('artifact', 'pg-bin', 'psql', 'java', 'nats', 'output'):
        parser.add_argument('--' + name, type=lambda value: Path(value).resolve(), required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    password, token = secrets.token_hex(24), secrets.token_hex(24)

    def redact(text):
        return text.replace(password, '[fixture credential]').replace(token, '[fixture credential]')

    def run(*argv, statement=None, timeout=60):
        result = subprocess.run(argv, input=statement, text=True, capture_output=True, timeout=timeout)
        if result.returncode:
            raise RuntimeError(redact(result.stdout + result.stderr))
        return result.stdout.strip()

    def sha256():
        with args.artifact.open('rb') as artifact:
            return hashlib.file_digest(artifact, 'sha256').hexdigest()

    artifact = sha256()
    with tempfile.TemporaryDirectory(prefix='rivo-jetstream-reserved-') as directory:
        root = Path(directory)
        data, classes, store = (root / name for name in ('pg', 'classes', 'jetstream'))
        classes.mkdir()
        pg_port, nats_port = free_port(), free_port()
        ctl = (args.pg_bin / 'pg_ctl', '-D', data)
        run(args.pg_bin / 'initdb', '-D', data, '-U', 'fixture_owner', '--no-locale', '--encoding=UTF8',
            '--auth-local=trust', '--auth-host=scram-sha-256')
        run(*ctl, '-l', root / 'pg.log', '-o', f'-h 127.0.0.1 -p {pg_port} -k {root} -c shared_buffers=24MB', '-w', 'start')
        broker = None
        child = None
        broker_log, fixture_log = root / 'nats.log', root / 'fixture.log'

        def start_broker():
            with broker_log.open('a') as output:
                process = subprocess.Popen([args.nats, '-js', '-a', '127.0.0.1', '-p', str(nats_port),
                                            '-sd', store, '--auth', token], stdout=output, stderr=subprocess.STDOUT)
            try:
                end = time.monotonic() + 20
                while time.monotonic() < end and process.poll() is None:
                    try:
                        with socket.create_connection(('127.0.0.1', nats_port), timeout=.4) as socket_probe:
                            if socket_probe.recv(1024).startswith(b'INFO '):
                                return process
                    except OSError:
                        pass
                    time.sleep(.1)
                raise RuntimeError('Disposable JetStream broker did not start')
            except BaseException:
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=10)
                raise

        try:
            run(args.psql, '-XAt', '-v', 'ON_ERROR_STOP=1', '-U', 'fixture_owner', '-d', 'postgres',
                '-h', root, '-p', str(pg_port), statement=f"ALTER ROLE fixture_owner PASSWORD '{password}';")
            run(args.java.with_name('javac'), '--release', '21', '-cp', args.artifact, '-d', classes,
                Path(__file__).with_name('roles') / 'TargetAdditionNative.java')
            broker = start_broker()
            initial_pid = broker.pid
            with fixture_log.open('w') as output:
                child = subprocess.Popen([args.java, '-Xmx384m', '-XX:ActiveProcessorCount=2', '-cp',
                    f'{classes}{os.pathsep}{args.artifact}', 'TargetAdditionNative',
                    f'jdbc:postgresql://127.0.0.1:{pg_port}/postgres?connectTimeout=5&socketTimeout=22', 'fixture_owner',
                    f'nats://127.0.0.1:{nats_port}', 'native-' + secrets.token_hex(5), 'ratis-nats-managed'],
                    env=dict(os.environ, TARGET_ADDITION_POSTGRES_PASSWORD=password, TARGET_ADDITION_NATS_TOKEN=token,
                             TARGET_ADDITION_NATS_RESTART_DIR=str(root)), stdout=output, stderr=subprocess.STDOUT)
            deadline = time.monotonic() + 180
            observed_restart = False
            while child.poll() is None and time.monotonic() < deadline:
                stop, start = root / 'stop-completed', root / 'start-completed'
                if (root / 'stop-request').exists() and not stop.exists():
                    broker.kill()
                    broker.wait(timeout=10)
                    stop.write_text('confirmed')
                if (root / 'start-request').exists() and not start.exists():
                    broker = start_broker()
                    assert broker.pid != initial_pid
                    observed_restart = True
                    start.write_text('confirmed')
                time.sleep(.1)
            if child.poll() is None or child.returncode:
                raise RuntimeError('JetStream acceptance failed. See the fixture log.')
            assert observed_restart
            lines = fixture_log.read_text().splitlines()
            result = json.loads([line for line in lines if line.startswith('{')][-1])
            assert result['nativeReceiptPreservedAndAdvanced'] and result['ratisManaged']
        finally:
            for process in (child, broker):
                if process is not None and process.poll() is None:
                    process.kill()
                    process.wait(timeout=10)
            for log in (fixture_log, broker_log):
                if log.exists():
                    (args.output / log.name).write_text(redact(log.read_text()))
            run(*ctl, '-m', 'fast', '-w', 'stop')

    if sha256() != artifact:
        raise RuntimeError('Artifact changed during the native run')
    report = dict(status='PASS', artifactSha256=artifact, natsVersion=run(args.nats, '-v'),
                  postgresVersion=run(args.pg_bin / 'postgres', '--version'),
                  sourcePositions='synthetic MySQL GTIDs', controlTopology='three Ratis services', result=result)
    (args.output / 'manifest.json').write_text(json.dumps(report, indent=2) + '\n')
    print('PASS reserved Stream and Subject claims, remote Ratis apply and JetStream process restart')


if __name__ == '__main__':
    main()
