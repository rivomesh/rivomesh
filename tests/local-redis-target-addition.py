#!/usr/bin/env python3
"""Run local Redis target-addition acceptance with a private H2 file and isolated Redis AOF."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import tempfile
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('artifact', 'java', 'redis-server', 'output'):
        parser.add_argument('--' + name, type=lambda value: Path(value).resolve(), required=True)
    parser.add_argument('--baseline', type=Path, help='Publish the original receipt with an earlier standalone JAR')
    parser.add_argument('--module', type=Path, action='append', default=[], help='Load an external product or dependency JAR')
    parser.add_argument('--chrome', type=Path, help='verify standalone preflight and the recovered receipt through Chrome')
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    baseline = args.baseline.resolve(strict=True) if args.baseline else None
    modules = [path.resolve(strict=True) for path in args.module]
    product_classpath = os.pathsep.join(map(str, [args.artifact, *modules]))
    password = secrets.token_hex(24)

    def checksum():
        with args.artifact.open('rb') as artifact:
            return hashlib.file_digest(artifact, 'sha256').hexdigest()

    artifact = checksum()
    with tempfile.TemporaryDirectory(prefix='rivo-local-redis-addition-') as temporary:
        root = Path(temporary).resolve()
        with socket.socket() as reservation:
            reservation.bind(('127.0.0.1', 0))
            port = reservation.getsockname()[1]
        broker_log = root / 'redis.log'
        config = root / 'redis.conf'
        config.write_text(f'bind 127.0.0.1\nport {port}\ndir {root}\nrequirepass {password}\n'
                          'appendonly yes\nappendfsync always\nmaxmemory-policy noeviction\nsave ""\n')
        config.chmod(0o600)
        broker = None
        fixture = None

        def start_broker():
            with broker_log.open('a') as log:
                process = subprocess.Popen([args.redis_server, config], stdout=log, stderr=subprocess.STDOUT)
            deadline = time.monotonic() + 15
            try:
                while process.poll() is None and time.monotonic() < deadline:
                    try:
                        with socket.create_connection(('127.0.0.1', port), timeout=.4) as probe:
                            probe.sendall(b'PING\r\n')
                            if probe.recv(512).startswith(b'-NOAUTH'):
                                return process
                    except OSError:
                        pass
                    time.sleep(.1)
                raise RuntimeError('Private native Redis failed to start')
            except BaseException:
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=5)
                raise

        try:
            broker = start_broker()
            classes = root / 'classes'
            classes.mkdir()
            compile_result = subprocess.run([args.java.with_name('javac'), '--release', '21', '-cp', product_classpath,
                '-d', classes, Path(__file__).with_name('roles') / 'LocalRedisTargetAdditionNative.java'],
                text=True, capture_output=True, timeout=35)
            if compile_result.returncode:
                raise RuntimeError(compile_result.stderr)
            with (root / 'fixture.log').open('w') as log:
                environment = dict(os.environ, TARGET_ADDITION_REDIS_PASSWORD=password)
                if baseline:
                    environment['TARGET_ADDITION_REDIS_BASELINE'] = str(baseline)
                if args.chrome:
                    environment.update(TARGET_ADDITION_CHROME=str(args.chrome.resolve(strict=True)),
                                       TARGET_ADDITION_CHROME_SCRIPT=str(Path(__file__).resolve().with_name('ui')
                                                                        / 'browser-managed-route.mjs'))
                fixture = subprocess.Popen([args.java, '-Xmx384m', '-XX:ActiveProcessorCount=2', '-cp',
                    f'{classes}{os.pathsep}{product_classpath}', 'io.github.rivomesh.cdc.LocalRedisTargetAdditionNative', root, str(port)],
                    env=environment, stdout=log, stderr=subprocess.STDOUT,
                    start_new_session=True)
            deadline = time.monotonic() + 150
            restarted = root / 'redis-restart-complete'
            while fixture.poll() is None and time.monotonic() < deadline:
                if (root / 'redis-restart-request').exists() and not restarted.exists():
                    broker.kill()
                    broker.wait(timeout=5)
                    broker = start_broker()
                    restarted.write_text('same AOF directory re-opened')
                time.sleep(.08)
            if fixture.poll() is None or fixture.returncode or not restarted.exists():
                raise RuntimeError('Native H2 and Redis fixture failed. See the fixture log.')
            lines = (root / 'fixture.log').read_text().splitlines()
            evidence = json.loads([line for line in lines if line.startswith('{')][-1])
        finally:
            if fixture is not None and fixture.poll() is None:
                os.killpg(fixture.pid, signal.SIGKILL)
                fixture.wait(timeout=8)
            if broker is not None and broker.poll() is None:
                broker.terminate()
                try:
                    broker.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    broker.kill()
                    broker.wait(timeout=5)
            for name in ('fixture.log', 'redis.log'):
                log = root / name
                if log.exists():
                    (args.output / name).write_text(log.read_text().replace(password, '[fixture credential]'))
    if artifact != checksum():
        raise RuntimeError('Candidate artifact changed during the native fixture')
    assert evidence['cli']['hardHaltRecovered'] and evidence['console']['hardHaltRecovered']
    assert evidence['cli']['samePathFileReplacementRejected'] and evidence['lostReceipt']['missingNativeCommitRejected']
    assert evidence['cli']['nativeAnchorHaltAndBrokerRestartRecovered']
    if args.chrome:
        assert len(evidence['console']['browserApproval']['checks']) == len(evidence['console']['browserReceipt']['checks']) == 1
    report = dict(status='PASS', artifactSha256=artifact, redisVersion=subprocess.check_output(
        [args.redis_server, '--version'], text=True).strip(), journal='private file-backed H2',
        sourcePositions='synthetic MySQL GTIDs', result=evidence)
    if baseline:
        report['legacyReceiptArtifact'] = baseline.name
    (args.output / 'manifest.json').write_text(json.dumps(report, indent=2) + '\n')
    print('PASS native Redis and local H2 offline append across both precommit and postcommit JVM halts')


if __name__ == '__main__':
    main()
