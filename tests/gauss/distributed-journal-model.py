#!/usr/bin/env python3
"""Rehearse the distributed GaussDB journal contract with an isolated PostgreSQL model."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile


REFERENCES = {
    'hashDesign': 'https://support.huaweicloud.com/intl/en-us/distributed-devg-v10-gaussdb/gaussdb-12-0052.html',
    'tableAndConstraintRename': 'https://support.huaweicloud.com/intl/en-us/distributed-devg-v8-gaussdb/gaussdb-12-0509.html',
    'indexRename': 'https://support.huaweicloud.com/intl/en-us/distributed-ref-v10-gaussdb/gaussdb-08-0193.html',
    'tableLock': 'https://support.huaweicloud.com/intl/en-us/distributed-ref-v10-gaussdb/gaussdb-08-0353.html',
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('artifact', 'pg-bin', 'psql', 'java', 'output'):
        parser.add_argument('--' + name, type=lambda value: Path(value).resolve(), required=True)
    args = parser.parse_args()
    password = secrets.token_hex(20)
    with args.artifact.open('rb') as artifact:
        artifact_hash = hashlib.file_digest(artifact, 'sha256').hexdigest()

    def run(*command, sql=None, timeout=60):
        result = subprocess.run(command, input=sql, capture_output=True, text=True, timeout=timeout)
        if result.returncode:
            raise RuntimeError((result.stdout + result.stderr).replace(password, '[model credential]'))
        return result.stdout.strip()

    with tempfile.TemporaryDirectory(prefix='rivo-gauss-journal-model-') as directory:
        temp = Path(directory)
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            port = listener.getsockname()[1]
        pg = args.pg_bin
        data = temp / 'pg'
        run(pg / 'initdb', '-D', data, '-U', 'fixture_owner', '--no-locale', '--encoding=UTF8',
            '--auth-local=trust', '--auth-host=scram-sha-256')
        ctl = [pg / 'pg_ctl', '-D', data]
        run(*ctl, '-l', temp / 'server.log', '-o',
            f'-h 127.0.0.1 -p {port} -k {temp} -c shared_buffers=24MB', '-w', 'start')
        try:
            psql = [args.psql, '-XAt', '-v', 'ON_ERROR_STOP=1', '-U', 'fixture_owner', '-d', 'postgres',
                    '-h', temp, '-p', str(port)]
            run(*psql, sql=f"ALTER ROLE fixture_owner PASSWORD '{password}'; CREATE SCHEMA sync_log;")
            version = run(*psql, sql='SELECT version();')
            url = f'jdbc:postgresql://127.0.0.1:{port}/postgres?sslmode=disable&connectTimeout=5&socketTimeout=30'
            tasks = []
            for index, task in enumerate(('orders_1', 'orders_2'), 1):
                config = {
                    'formatVersion': 1, 'pipelineId': task, 'nodeId': 'fixture',
                    'source': {'type': 'MYSQL', 'clusterId': 'source-' + task, 'host': 'unused.invalid',
                               'username': 'unused', 'password': 'unused', 'serverId': index + 19110},
                    'databases': ['sales'], 'journal': {'mode': 'EXTERNAL', 'product': 'POSTGRESQL',
                        'namespace': 'sync_log', 'url': url, 'username': 'fixture_owner', 'password': password},
                    'targets': [{'id': 'pg', 'product': 'POSTGRESQL', 'url': url, 'username': 'fixture_owner',
                                 'password': password, 'metadataSchema': 'sync_meta', 'mappings': {'sales': task}}],
                }
                path = temp / (task + '.json')
                path.write_text(json.dumps(config))
                path.chmod(0o600)
                tasks.append(path)
            java_source = Path(__file__).with_name('DistributedJournalModel.java')
            run(args.java.with_name('javac'), '--release', '21', '-cp', args.artifact, '-d', temp, java_source)
            classpath = os.pathsep.join((str(temp), str(args.artifact)))
            report = json.loads(run(args.java, '-Xmx192m', '-XX:ActiveProcessorCount=2', '-cp', classpath,
                                    'io.github.rivomesh.cdc.DistributedJournalModel', *tasks, timeout=90))
        finally:
            run(*ctl, '-m', 'fast', '-w', 'stop')

    with args.artifact.open('rb') as artifact:
        if hashlib.file_digest(artifact, 'sha256').hexdigest() != artifact_hash:
            raise RuntimeError('Artifact changed while the model was running')
    report.update(status='PASS', scope='HUAWEI_DOCUMENTATION_MODEL_ON_POSTGRESQL',
                  commercialDistributedNative='UNVERIFIED', postgres=version, artifactSha256=artifact_hash,
                  references=REFERENCES)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + '\n')
    print(f'PASS Huawei documentation model on PostgreSQL. Report {args.output}')


if __name__ == '__main__':
    main()
