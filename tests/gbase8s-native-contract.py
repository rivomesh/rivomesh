#!/usr/bin/env python3
"""Exercise the GBase 8s native transaction contract on a pinned community image."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import time

IMAGE = 'liaosnet/gbase8s@sha256:e5faf7135eb40d9dcfb08ab08c6993539047a6732d1b03578864c113fe03d825'
RUNTIME = 'maven:3.9-eclipse-temurin-21'
PROBE = Path(__file__).resolve().parent / 'roles' / 'JdbcAtomicReceiptAcceptance.java'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--jdbc-driver', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    driver, output = args.jdbc_driver.resolve(strict=True), args.output.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    suffix = secrets.token_hex(5)
    project = 'rivomesh-gbase8s-contract-' + suffix
    network = 'rm8s-' + suffix
    password = secrets.token_hex(18) + 'Aa21'
    environment = dict(os.environ, USERPASS=password, RIVOMESH_TEST_JDBC_PASSWORD=password)
    report = {
        'status': 'FAIL', 'scope': 'GBASE_8S_COMMUNITY_IMAGE_NATIVE_CONTRACT',
        'image': IMAGE, 'runtimeImage': RUNTIME, 'driverSha256': hashlib.sha256(driver.read_bytes()).hexdigest(),
        'probeSha256': hashlib.sha256(PROBE.read_bytes()).hexdigest(), 'checks': [],
    }

    def command(*args, check=True, sql=None, timeout=60):
        return subprocess.run(('docker', *args), capture_output=True, text=True,
                              env=environment, check=check, timeout=timeout, input=sql)

    def dbaccess(sql, database='-'):
        return command('exec', '-i', project, 'su', '-', 'gbasedbt', '-c', 'dbaccess ' + database + ' -', sql=sql)

    def wait_ready():
        for _ in range(100):
            result = command('exec', project, 'su', '-', 'gbasedbt', '-c', 'onstat -', check=False)
            if 'On-Line' in result.stdout:
                return
            time.sleep(1)
        raise RuntimeError('GBase 8s did not reach On-Line')

    def passed(label):
        report['checks'].append(label)
        print('PASS ' + label, flush=True)

    try:
        command('network', 'create', '--internal', network)
        command('run', '-d', '--pull=never', '--platform', 'linux/arm64', '--name', project,
                '--network', network, '--memory', '3g', '--cpus', '2', '--shm-size', '768m',
                '-e', 'SERVERNAME=gbase01', '-e', 'USERPASS', '-e', 'CPUS=1', '-e', 'MEMS=2048', IMAGE)
        wait_ready()
        report['engineVersion'] = command('exec', project, 'su', '-', 'gbasedbt', '-c', 'onstat -V').stdout.strip()
        if not report['engineVersion'].startswith('GBase8sV8.8_'):
            raise AssertionError('Unexpected native engine version')
        report['runtimeVersion'] = command('run', '--rm', '--pull=never', '--network=none',
                                           '--entrypoint', 'java', RUNTIME, '-version').stderr.splitlines()[0]
        dbaccess("""
            CREATE DATABASE rivomesh_probe WITH LOG;
            CREATE TABLE rm3_probe_rows (id INT PRIMARY KEY, probe_token VARCHAR(36) NOT NULL);
            CREATE TABLE rm3_probe_receipts (id INT PRIMARY KEY, probe_token VARCHAR(36) NOT NULL);
            ALTER TABLE rm3_probe_rows LOCK MODE (ROW);
            ALTER TABLE rm3_probe_receipts LOCK MODE (ROW);
        """)
        logged = dbaccess("SELECT is_logging FROM sysmaster:sysdatabases WHERE name='rivomesh_probe';",
                          database='rivomesh_probe').stdout
        if '1' not in {line.strip() for line in logged.splitlines()}:
            raise AssertionError('Probe database must use the native transaction log')
        passed('Native GBase 8s engine runs with a logged database and row-lock scratch tables')

        url = (f'jdbc:gbasedbt-sqli://{project}:9088/rivomesh_probe:'
               'GBASEDBTSERVER=gbase01;DB_LOCALE=zh_CN.utf8;CLIENT_LOCALE=zh_CN.utf8')
        native = command('run', '--rm', '--pull=never', '--network', network, '--hostname', 'jdbc-probe', '--read-only',
                         '--security-opt', 'no-new-privileges', '--cap-drop', 'ALL', '--memory', '448m',
                         '--tmpfs', '/tmp:rw,size=96m',
                         '-v', str(driver) + ':/probe/driver.jar:ro',
                         '-v', str(PROBE) + ':/probe/JdbcAtomicReceiptAcceptance.java:ro',
                         '-e', 'RIVOMESH_TEST_JDBC_PASSWORD', '-e', 'RIVOMESH_TEST_JDBC_USER=gbasedbt',
                         '-e', 'RIVOMESH_TEST_JDBC_DRIVER=com.gbasedbt.jdbc.Driver',
                         '-e', 'RIVOMESH_TEST_JDBC_URL=' + url, '--entrypoint', 'java', RUNTIME,
                         '--class-path', '/probe/driver.jar', '/probe/JdbcAtomicReceiptAcceptance.java')
        report['jdbcChecks'] = native.stdout.splitlines()
        if not report['jdbcChecks'] or report['jdbcChecks'][-1] != 'NATIVE_TRANSACTION_CONTRACT_ACCEPTED':
            raise AssertionError('Native JDBC transaction probe did not finish')
        passed('Operator-supplied JDBC commits and rolls back rows and receipts and rejects duplicate receipt keys')

        dbaccess("""
            BEGIN WORK;
            INSERT INTO rm3_probe_rows VALUES (1,'committed-native-row');
            INSERT INTO rm3_probe_receipts VALUES (1,'committed-native-receipt');
            COMMIT WORK;
        """, database='rivomesh_probe')
        command('restart', '--timeout', '15', project, timeout=45)
        wait_ready()
        rows = dbaccess("SELECT probe_token FROM rm3_probe_rows WHERE id=1; "
                        "SELECT probe_token FROM rm3_probe_receipts WHERE id=1;",
                        database='rivomesh_probe').stdout
        if not {'committed-native-row', 'committed-native-receipt'} <= {line.strip() for line in rows.splitlines()}:
            raise AssertionError('Restart did not preserve the original native row and receipt')
        passed('Restarting the original store keeps the committed business row and receipt')
        report['status'] = 'PASS'
    except subprocess.CalledProcessError as failure:
        detail = ((failure.stdout or '') + '\n' + (failure.stderr or '')).replace(password, '[REDACTED]')
        (output / 'failure.log').write_text(detail)
        raise
    finally:
        command('stop', '--time', '5', project, check=False)
        command('rm', '-v', project, check=False)
        command('network', 'rm', network, check=False)
        report['fixtureRemoved'] = (command('container', 'inspect', project, check=False).returncode != 0
                                    and command('network', 'inspect', network, check=False).returncode != 0)
        if not report['fixtureRemoved']:
            report['status'] = 'FAIL'
        (output / 'manifest.json').write_text(json.dumps(report, indent=2) + '\n')
        if not report['fixtureRemoved']:
            raise RuntimeError('Native fixture cleanup failed')


if __name__ == '__main__':
    main()
