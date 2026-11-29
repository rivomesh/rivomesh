#!/usr/bin/env python3
"""Run a disposable existing-table GaussDB baseline contract on PostgreSQL."""

import argparse
import asyncio
import contextlib
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import struct
import subprocess
import tempfile


REFERENCES = {
    'hashDistribution': 'https://support.huaweicloud.com/eu/distributed-devg-v8-gaussdb/gaussdb-12-0567.html',
    'tableLock': 'https://support.huaweicloud.com/intl/en-us/distributed-ref-v10-gaussdb/gaussdb-08-0353.html',
    'clusterTransactionsV8': 'https://support.huaweicloud.com/distributed-devg-v8-gaussdb/gaussdb-10-0306.html',
    'clusterTransactionsV10': 'https://support.huaweicloud.com/distributed-ref-v10-gaussdb/gaussdb-08-0806.html',
    'transactionMonitoringV10': 'https://support.huaweicloud.com/distributed-ref-v10-gaussdb/gaussdb-08-0813.html',
    'prepareTransactionLimits': 'https://support.huaweicloud.com/distributed-ref-v10-gaussdb/gaussdb-08-0362.html',
}


async def packet(reader):
    header = await reader.readexactly(5)
    length = struct.unpack('!I', header[1:])[0]
    return header, await reader.readexactly(length - 4)


class CoordinatorRelay:
    """Cut specifically before COMMIT or after the upstream confirmed it."""

    def __init__(self, postgres_port):
        self.postgres_port = postgres_port
        self.interrupts = []

    async def accept(self, client_reader, client_writer):
        upstream_writer = None
        try:
            length_bytes = await client_reader.readexactly(4)
            startup = await client_reader.readexactly(struct.unpack('!I', length_bytes)[0] - 4)
            upstream_reader, upstream_writer = await asyncio.open_connection('127.0.0.1', self.postgres_port)
            upstream_writer.write(length_bytes + startup)
            await upstream_writer.drain()
            before = b'application_name\0rivo_before_commit\0' in startup
            after = b'application_name\0rivo_after_commit\0' in startup
            commit_forwarded = False

            async def frontend():
                nonlocal commit_forwarded
                while True:
                    header, body = await packet(client_reader)
                    if header.startswith(b'Q') and body.rstrip(b'\0 ;').upper() == b'COMMIT':
                        if before:
                            self.interrupts.append('COMMIT_REQUEST_DROPPED')
                            return
                        commit_forwarded = after
                    upstream_writer.write(header + body)
                    await upstream_writer.drain()

            async def backend():
                while True:
                    header, body = await packet(upstream_reader)
                    if commit_forwarded and header.startswith(b'C') and body == b'COMMIT\0':
                        self.interrupts.append('COMMITTED_RESULT_DROPPED')
                        return
                    client_writer.write(header + body)
                    await client_writer.drain()

            process = [asyncio.create_task(frontend()), asyncio.create_task(backend())]
            _, pending = await asyncio.wait(process, return_when=asyncio.FIRST_COMPLETED)
            for work in pending:
                work.cancel()
            for result in await asyncio.gather(*process, return_exceptions=True):
                if isinstance(result, Exception) and not isinstance(result, (EOFError, ConnectionError)):
                    raise result
        except (EOFError, ConnectionError):
            pass
        finally:
            for writer in filter(None, (upstream_writer, client_writer)):
                writer.close()
                with contextlib.suppress(ConnectionError):
                    await writer.wait_closed()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('artifact', 'pg-bin', 'psql', 'java', 'output'):
        parser.add_argument('--' + name, type=lambda value: Path(value).resolve(), required=True)
    args = parser.parse_args()
    password = secrets.token_hex(20)
    environment = dict(os.environ, MODEL_DB_PASSWORD=password)

    def run(*command, sql=None, timeout=60):
        process = subprocess.run(command, input=sql, capture_output=True, text=True, env=environment, timeout=timeout)
        if process.returncode:
            raise RuntimeError((process.stdout + process.stderr).replace(password, '[fixture credential]'))
        return process.stdout.strip()

    def artifact_hash():
        with args.artifact.open('rb') as archive:
            return hashlib.file_digest(archive, 'sha256').hexdigest()

    prior_hash = artifact_hash()
    with tempfile.TemporaryDirectory(prefix='rivo-gauss-baseline-') as directory:
        temp = Path(directory)
        data = temp / 'pg'
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            port = listener.getsockname()[1]
        run(args.pg_bin / 'initdb', '-D', data, '-U', 'fixture_owner', '--no-locale', '--encoding=UTF8',
            '--auth-local=trust', '--auth-host=scram-sha-256')
        control = [args.pg_bin / 'pg_ctl', '-D', data]
        startup = ['-l', temp / 'server.log', '-o', f'-h 127.0.0.1 -p {port} -k {temp} -c shared_buffers=24MB', '-w', 'start']
        jdbc_url = ('jdbc:postgresql://127.0.0.1:{}/postgres?sslmode=disable&assumeMinServerVersion=17'
                    '&preferQueryMode=simple&connectTimeout=4&socketTimeout=8')
        classes = os.pathsep.join((str(temp), str(args.artifact)))
        program = [args.java, '-Xmx140m', '-XX:ActiveProcessorCount=2', '-cp', classes,
                   'io.github.rivomesh.cdc.DistributedBaselineModel']

        async def exercise():
            relay = CoordinatorRelay(port)
            listener = await asyncio.start_server(relay.accept, '127.0.0.1', 0)
            async with listener:
                ingress = listener.sockets[0].getsockname()[1]
                report = json.loads(await asyncio.to_thread(run, *program, jdbc_url.format(ingress),
                                                            jdbc_url.format(port), 'exercise'))
            if relay.interrupts != ['COMMIT_REQUEST_DROPPED', 'COMMITTED_RESULT_DROPPED']:
                raise AssertionError('Missing real transport fault: ' + repr(relay.interrupts))
            return dict(report, transportFaults=relay.interrupts)

        run(*control, *startup)
        try:
            psql = [args.psql, '-XAt', '-v', 'ON_ERROR_STOP=1', '-U', 'fixture_owner', '-d', 'postgres', '-h', temp, '-p', str(port)]
            run(*psql, sql=f"ALTER ROLE fixture_owner PASSWORD '{password}';")
            version = run(*psql, sql='SELECT version();')
            java_source = Path(__file__).with_name('DistributedBaselineModel.java')
            run(args.java.with_name('javac'), '--release', '21', '-cp', args.artifact, '-d', temp, java_source)
            report = asyncio.run(exercise())
            run(*control, '-m', 'immediate', '-w', 'stop')
            run(*control, *startup)
            recovered = json.loads(run(*program, jdbc_url.format(port), jdbc_url.format(port), 'reopen'))
            if any(recovered[key] != report[key] for key in ('receiptDigest', 'placementDigest')):
                raise AssertionError('Original receipt or placement changed after model storage crash')
        finally:
            if (data / 'postmaster.pid').exists():
                run(*control, '-m', 'fast', '-w', 'stop')

    if prior_hash != artifact_hash():
        raise RuntimeError('Artifact changed during acceptance')
    report.update(status='PASS', scope='HUAWEI_DOCUMENTATION_MODEL_ON_POSTGRESQL', postgres=version,
                  commercialDistributedNative='UNVERIFIED', coordinatorModel='TWO_LOOPBACK_PATHS_ONE_POSTGRESQL_SERVER',
                  nativePlacementModel='POSTGRESQL_HASH_PARTITIONS_SINGLE_WAL', fixtureRemoved=True,
                  reopenedAcknowledgment=recovered['reopenedAcknowledgment'], artifactSha256=prior_hash, references=REFERENCES)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + '\n')
    print(f'PASS GaussDB documented existing-baseline model. Report {args.output}')


if __name__ == '__main__':
    main()
