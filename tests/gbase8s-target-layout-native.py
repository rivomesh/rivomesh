#!/usr/bin/env python3
"""Check GBase 8s receipt catalog and table rename semantics on an isolated native database."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time


IMAGE = 'liaosnet/gbase8s@sha256:e5faf7135eb40d9dcfb08ab08c6993539047a6732d1b03578864c113fe03d825'
IMAGE_ID = 'sha256:05044fe4a1ab99329e6e7022f71ebe17f56a92c14d3cf50e4b45ad8ccad283fb'
ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / 'connectors/products/relational/gbase8s/src/main/java/io/github/rivomesh/cdc/Gbase8sProfile.java'
NATIVE = ROOT / 'tests/gbase8s/TargetLayoutNative.java'


def digest(path):
    with path.open('rb') as source:
        return hashlib.file_digest(source, 'sha256').hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ('artifact', 'jdbc-driver', 'java', 'output'):
        parser.add_argument('--' + option, type=Path, required=True)
    parser.add_argument('--image', default=IMAGE, help='Local reference for the same verified pinned image')
    parser.add_argument('--classes', type=Path, help='Compiled app class overlay including the writer layout integration')
    parser.add_argument('--writer', action='store_true', help='Also open and advance both layouts with the candidate writer')
    args = parser.parse_args()
    name = 'rivomesh-gbase8s-layout-' + secrets.token_hex(5)
    password = secrets.token_hex(20) + 'Aa21'
    environment = dict(os.environ, USERPASS=password, RIVOMESH_GBASE8S_TEST_PASSWORD=password)
    result = {'status': 'FAIL', 'image': IMAGE, 'artifactSha256': digest(args.artifact),
              'driverSha256': digest(args.jdbc_driver), 'profileSha256': digest(PROFILE), 'fixtureSha256': digest(NATIVE)}

    def run(*argv, sql=None, check=True, timeout=50):
        process = subprocess.run(argv, text=True, capture_output=True, env=environment, input=sql, timeout=timeout)
        if check and process.returncode:
            raise RuntimeError((process.stdout + process.stderr).replace(password, '[fixture credential]'))
        return process

    with tempfile.TemporaryDirectory(prefix='rivo-gbase8s-layout-') as classes:
        extra = [args.classes] if args.classes else []
        classpath = os.pathsep.join(map(str, [classes, *extra, args.artifact, args.jdbc_driver]))
        run(args.java.with_name('javac'), '--release', '21', '-cp', classpath, '-d', classes, NATIVE)
        try:
            inspect = run('docker', 'image', 'inspect', '--format', '{{.Id}} {{.Architecture}}', args.image).stdout.strip()
            if inspect != f'{IMAGE_ID} arm64':
                raise RuntimeError('The local GBase 8s image did not match the pinned ARM64 image ID')
            result['imageId'] = IMAGE_ID
            run('docker', 'run', '-d', '--pull=never', '--platform', 'linux/arm64', '--name', name,
                '--label', 'io.github.rivomesh.test=ux02-gbase8s-layout', '--memory', '3g', '--cpus', '2',
                '--shm-size', '768m', '-p', '127.0.0.1::9088', '-e', 'SERVERNAME=gbase01', '-e', 'USERPASS',
                '-e', 'CPUS=1', '-e', 'MEMS=2048', args.image)
            deadline = time.monotonic() + 180
            while 'On-Line' not in run('docker', 'exec', name, 'su', '-', 'gbasedbt', '-c', 'onstat -',
                                       check=False).stdout:
                if time.monotonic() >= deadline:
                    raise RuntimeError('GBase 8s did not reach On-Line')
                time.sleep(1)
            databases = ('rivosync', 'rivo_current8s') if args.writer else ('rivosync',)
            for database in databases:
                run('docker', 'exec', '-i', name, 'su', '-', 'gbasedbt', '-c', 'dbaccess - -',
                    sql=f'CREATE DATABASE {database} WITH LOG;\n')
            endpoint = run('docker', 'port', name, '9088/tcp').stdout.strip()
            urls = [f'jdbc:gbasedbt-sqli://{endpoint}/{database}:GBASEDBTSERVER=gbase01;'
                    'DB_LOCALE=zh_CN.utf8;CLIENT_LOCALE=zh_CN.utf8;DELIMIDENT=Y' for database in databases]
            process = run(args.java, '-Xmx128m', '-cp', classpath, 'io.github.rivomesh.cdc.TargetLayoutNative', *urls, timeout=80)
            native = process.stdout.strip().splitlines()
            result['engineVersion'], result['checks'] = native[0], native[1:]
            result['writerTested'] = args.writer
            result['status'] = 'PASS'
        except (RuntimeError, subprocess.TimeoutExpired) as failure:
            result['failure'] = str(failure)
        finally:
            owned = run('docker', 'inspect', '--format', '{{index .Config.Labels "io.github.rivomesh.test"}}', name, check=False)
            if not owned.returncode:
                assert owned.stdout.strip() == 'ux02-gbase8s-layout'
                run('docker', 'container', 'rm', '--force', '--volumes', name)
            result['fixtureRemoved'] = bool(run('docker', 'inspect', name, check=False).returncode)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps(result, indent=2))
    return result['status'] != 'PASS' or not result['fixtureRemoved']


if __name__ == '__main__':
    raise SystemExit(main())
