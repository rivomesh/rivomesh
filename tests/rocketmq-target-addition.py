#!/usr/bin/env python3
"""Test standalone RocketMQ append against native, disposable broker and journal containers."""

import argparse
import hashlib
import json
from pathlib import Path
import secrets
import subprocess
import tempfile
import time


TESTS = Path(__file__).resolve().parent
ROCKET_IMAGE = 'apache/rocketmq:5.5.0'
POSTGRES_IMAGE = 'postgres:17.12'
JAVA_IMAGE = 'eclipse-temurin:21-jre-jammy'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ('artifact', 'java', 'output'):
        parser.add_argument('--' + argument, type=lambda value: Path(value).resolve(), required=True)
    parser.add_argument('--case', action='append', choices=('rocket', 'rocket-loss', 'rocket-history', 'ratis-rocket-managed'))
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    network = 'rivo-rocket-append-' + secrets.token_hex(4)
    nameserver, broker, postgres = (network + '-' + service for service in ('namesrv', 'broker', 'pg'))
    store = network + '-store'
    password = secrets.token_hex(20)
    launched = []

    def run(*command, timeout=45, check=True):
        result = subprocess.run(command, capture_output=True, text=True, timeout=timeout)
        if check and result.returncode:
            raise RuntimeError((result.stdout + result.stderr).replace(password, '[fixture credential]'))
        return result

    def docker(*options, **settings):
        return run('docker', *options, **settings)

    def start(name, *options):
        launched.append(name)
        docker('run', '-d', '--pull=never', '--name', name, '--network', network, *options)

    def await_ready(description, *command, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                if docker(*command, check=False, timeout=12).returncode == 0:
                    return
            except subprocess.TimeoutExpired:
                pass
            time.sleep(.4)
        raise RuntimeError(description)

    def ready_broker(timeout=85):
        await_ready('RocketMQ broker did not join its nameserver', 'exec', broker, 'bash', '-ec',
                    "exec 3<>/dev/tcp/rocketbroker/10911; "
                    "sh mqadmin clusterList -n rocketnamesrv:9876 | grep -q 'RivomeshTest.*rivomesh-broker'",
                    timeout=timeout)

    with tempfile.TemporaryDirectory(prefix='rivo-rocket-append-') as temporary:
        fixture = Path(temporary)
        classes = fixture / 'classes'
        classes.mkdir()
        before_hash = sha256(args.artifact)
        run(args.java.with_name('javac'), '--release', '21', '-cp', args.artifact,
            '-d', classes, TESTS / 'roles/TargetAdditionNative.java')
        try:
            docker('network', 'create', network)
            docker('volume', 'create', store)
            docker('run', '--rm', '--pull=never', '--network', 'none', '--user', '0:0',
                   '--entrypoint', 'chown', '--mount', f'type=volume,source={store},target=/home/rocketmq/store',
                   ROCKET_IMAGE, 'rocketmq:rocketmq', '/home/rocketmq/store')
            start(nameserver, '--network-alias', 'rocketnamesrv', '--network-alias', 'rocketnamesrv-alt', '--memory', '384m', '--cpus', '1',
                  '-e', 'JAVA_OPT_EXT=-Xms64m -Xmx128m -Xmn32m', ROCKET_IMAGE, 'sh', 'mqnamesrv')
            await_ready('RocketMQ nameserver did not start', 'exec', nameserver, 'bash', '-ec',
                        'exec 3<>/dev/tcp/127.0.0.1/9876')
            start(broker, '--network-alias', 'rocketbroker', '--memory', '1280m', '--cpus', '2',
                  '-e', 'JAVA_OPT_EXT=-Xms160m -Xmx384m -Xmn96m -XX:MaxDirectMemorySize=128m',
                  '--mount', f'type=bind,source={TESTS / "rocketmq-broker.properties"},target=/home/rocketmq/broker.properties,readonly',
                  '--mount', f'type=volume,source={store},target=/home/rocketmq/store',
                  ROCKET_IMAGE, 'sh', 'mqbroker', '-c', '/home/rocketmq/broker.properties')
            start(postgres, '--network-alias', 'postgres', '--memory', '384m', '--cpus', '1',
                  '-e', 'POSTGRES_PASSWORD=' + password, POSTGRES_IMAGE)
            ready_broker()
            await_ready('PostgreSQL did not start', 'exec', '-e', 'PGPASSWORD=' + password, postgres,
                        'psql', '-U', 'postgres', '-h', '127.0.0.1', '-Atc', 'SELECT 1')

            reports = {}
            for mode in args.case or ('rocket', 'rocket-loss', 'rocket-history'):
                database = mode.replace('-', '_')
                docker('exec', postgres, 'psql', '-U', 'postgres', '-v', 'ON_ERROR_STOP=1', '-c',
                       f'CREATE DATABASE {database}')
                control = fixture / mode
                control.mkdir()
                container = network + '-' + mode
                clustered = mode == 'ratis-rocket-managed'
                start(container, '--memory', '768m' if clustered else '512m', '--cpus', '2' if clustered else '1',
                      '-e', 'TARGET_ADDITION_POSTGRES_PASSWORD=' + password,
                      '-e', f'TARGET_ADDITION_ROCKET_RESTART_DIR=/fixture/{mode}',
                      '--mount', f'type=bind,source={fixture},target=/fixture',
                      '--mount', f'type=bind,source={args.artifact},target=/app/rivomesh.jar,readonly',
                      '--entrypoint', 'java', JAVA_IMAGE,
                      '-Xmx384m' if clustered else '-Xmx192m', '-XX:ActiveProcessorCount=2', '-cp', '/fixture/classes:/app/rivomesh.jar',
                      'TargetAdditionNative', f'jdbc:postgresql://postgres:5432/{database}?connectTimeout=5&socketTimeout=22',
                      'postgres', 'rocketmq://rocketnamesrv:9876', mode + '-' + network[-8:], mode)
                deadline = time.monotonic() + (180 if clustered else 120)
                observed_restart = False
                while docker('inspect', '--format', '{{.State.Running}}', container).stdout.strip() == 'true':
                    if time.monotonic() >= deadline:
                        raise RuntimeError(f'Fixture timed out in {mode}')
                    if (control / 'stop-request').exists() and not (control / 'stop-completed').exists():
                        first_process = docker('inspect', '--format', '{{.State.StartedAt}}', broker).stdout
                        docker('kill', '--signal', 'KILL', broker)
                        assert docker('inspect', '--format', '{{.State.Running}}', broker).stdout.strip() == 'false'
                        (control / 'stop-completed').write_text('confirmed')
                    if (control / 'start-request').exists() and not (control / 'start-completed').exists():
                        docker('start', broker)
                        ready_broker()
                        assert docker('inspect', '--format', '{{.State.StartedAt}}', broker).stdout != first_process
                        (control / 'start-completed').write_text('confirmed')
                        observed_restart = True
                    time.sleep(.3)
                detail = docker('logs', container)
                (args.output / f'{mode}.log').write_text((detail.stdout + detail.stderr).replace(password, '[fixture credential]'))
                if docker('inspect', '--format', '{{.State.ExitCode}}', container).stdout.strip() != '0':
                    raise RuntimeError(f'{mode} failed. See {args.output / (mode + ".log")}')
                reports[mode] = json.loads([line for line in detail.stdout.splitlines() if line.startswith('{')][-1])
                if mode in ('rocket', 'ratis-rocket-managed'):
                    assert observed_restart and reports[mode]['nativeReceiptPreservedAndAdvanced']
                print('PASS', mode, flush=True)
        except Exception:
            for container in launched[:3]:
                log = docker('logs', '--tail', '80', container, check=False)
                (args.output / f'{container}.log').write_text((log.stdout + log.stderr).replace(password, '[fixture credential]'))
            raise
        finally:
            docker('rm', '-fv', *launched, check=False)
            docker('volume', 'rm', store, check=False)
            docker('network', 'rm', network, check=False)

    if sha256(args.artifact) != before_hash:
        raise RuntimeError('Artifact changed during the native run')
    result = dict(status='PASS', artifactSha256=before_hash, brokerImage=ROCKET_IMAGE,
                  journalImage=POSTGRES_IMAGE, runtimeImage=JAVA_IMAGE, sourcePositions='synthetic MySQL GTIDs', cases=reports)
    (args.output / 'manifest.json').write_text(json.dumps(result, indent=2) + '\n')


def sha256(path):
    with path.open('rb') as artifact:
        return hashlib.file_digest(artifact, 'sha256').hexdigest()


if __name__ == '__main__':
    main()
