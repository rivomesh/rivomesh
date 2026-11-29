#!/usr/bin/env python3
"""Verify target layout or an existing baseline on one isolated OceanBase CE MySQL tenant."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import tempfile
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ('artifact', 'classes', 'java', 'output'):
        parser.add_argument('--' + option, type=Path, required=True)
    profile = parser.add_mutually_exclusive_group()
    profile.add_argument('--catalog-only', action='store_true')
    profile.add_argument('--existing-baseline', action='store_true')
    args = parser.parse_args()
    name = 'rivomesh-ux02-ob-layout-' + secrets.token_hex(5)
    password = 'RmT9@' + secrets.token_hex(10)
    environment = dict(os.environ, OB_TENANT_PASSWORD=password, OB_SYS_PASSWORD=password, OB_LAYOUT_PASSWORD=password)

    def run(*command, sql=None, timeout=40, check=True):
        try:
            result = subprocess.run(command, text=True, input=sql, env=environment, capture_output=True, timeout=timeout)
        except subprocess.TimeoutExpired as expired:
            captured = (expired.stderr or b'').decode('utf-8', errors='replace').replace(password, '[fixture password]')
            raise AssertionError(f'Activity deadline {timeout}s expired. Captured diagnostic:\n{captured}') from expired
        if check and result.returncode:
            raise AssertionError((result.stdout + result.stderr).replace(password, '[fixture password]'))
        return result

    def native_sql(actor, credential, sql):
        return run('docker', 'exec', '-i', '-e', credential, name, 'sh', '-c',
                   f'export MYSQL_PWD="${credential}"\nexec obclient -h127.0.0.1 -P2881 -u "$1" -s -N',
                   'fixture-client', actor, sql=sql, timeout=30).stdout.strip()

    def wait_for(actor, credential, sql, expected):
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if native_sql(actor, credential, sql) == expected:
                return
            time.sleep(1)
        raise AssertionError('Native fixture setting did not take effect')

    def baseline(classpath, endpoint):
        sys_account = ('root@sys', 'OB_SYS_PASSWORD')
        tenant = ('root@test', 'OB_TENANT_PASSWORD')
        native_sql(*sys_account, "ALTER RESOURCE UNIT test_unit MEMORY_SIZE '3G';")
        wait_for(*sys_account, 'SELECT MEM_ASSIGNED FROM oceanbase.GV$OB_SERVERS;', '5368709120')
        environment.update(OB_TEST_PASSWORD=password,
                           OB_TEST_URL=f'jdbc:mysql://{endpoint}/?useSSL=false&connectTimeout=3000&socketTimeout=45000')
        java = (args.java, '-Xmx192m', '-XX:ActiveProcessorCount=2', '-cp', classpath)
        driver = 'OceanBaseLockOrderingNative'
        run(*java, driver, 'seed', timeout=150)
        native_sql(*tenant, 'ALTER SYSTEM SET enable_lock_priority=TRUE;')
        wait_for(*tenant, "SELECT LOWER(VALUE) FROM oceanbase.GV$OB_PARAMETERS WHERE NAME='enable_lock_priority';", 'true')
        for level in ('serializable', 'repeatable'):
            raw = run(*java, driver, level, timeout=30).stdout
            assert f'PHANTOM_INSERT_COMMITTED_UNDER_{level}_FULL_PRIMARY_SCAN' in raw, raw
        locks = run(*java, driver, 'auto-multi', timeout=40).stdout
        assert 'PASS auto-multi READ locks' in locks, locks
        writer = ('verify_writer@test', 'OB_TENANT_PASSWORD')
        for prefix in ('ux11_fresh_', 'ux11_wrong_'):
            for schema, table in (('receipts', 'rm_sink_job'), ('receipts', 'rm_sink_table'),
                                  ('sales', '_rivomesh_owner'), ('billing', '_rivomesh_owner')):
                primary = native_sql(*writer, f"SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE "
                                    f"WHERE TABLE_SCHEMA='{prefix}{schema}' AND TABLE_NAME='{table}' "
                                    "AND CONSTRAINT_NAME='PRIMARY' ORDER BY ORDINAL_POSITION;")
                assert primary, (schema, table)
        cls = 'io.github.rivomesh.cdc.OceanBaseExistingBaselineNative'
        with tempfile.TemporaryDirectory(prefix='rivomesh-ob-baseline-') as temporary:
            positive = Path(temporary) / 'positive'
            negative = Path(temporary) / 'negative'
            positive.mkdir()
            negative.mkdir()
            start = json.loads(run(*java, cls, positive, 'start', timeout=90).stdout.splitlines()[-1])
            resume = json.loads(run(*java, cls, positive, 'resume', timeout=90).stdout.splitlines()[-1])
            mismatch = run(*java, cls, negative, 'mismatch', timeout=90).stdout
        assert start['status'] == 'PASS' and start['sequence'] == 1, start
        assert resume['status'] == 'PASS' and resume['sequence'] == 2, resume
        assert 'PASS_EQUAL_ROW_COUNT_CONTENT_MISMATCH_WITH_ATOMIC_ROLLBACK' in mismatch, mismatch
        return {'status': 'PASS', 'start': start, 'resume': resume, 'contentMismatchRolledBack': True,
                'nativeBusinessLocks': True, 'tenantMemoryBytes': 3221225472}

    try:
        run('docker', 'run', '-d', '--pull=never', '--name', name, '--label', 'io.github.rivomesh.test=ux02-ob-selector',
            '--memory=7680m', '--cpus=2', '-p', '127.0.0.1::2881', '-e', 'MODE=mini', '-e', 'OB_MEMORY_LIMIT=6G',
            '-e', 'OB_SYSTEM_MEMORY=1G', '-e', 'OB_TENANT_MEMORY_SIZE=2G', '-e', 'OB_TENANT_MIN_CPU=1', '-e', 'OB_DATAFILE_SIZE=2G',
            '-e', 'OB_LOG_DISK_SIZE=5G', '-e', 'OB_TENANT_LOG_DISK_SIZE=2G', '-e', 'OB_SYS_PASSWORD', '-e', 'OB_TENANT_PASSWORD',
            '-v', '/root/ob', '-v', '/root/.obd/cluster', 'oceanbase/oceanbase-ce:4.3.5.6-106000012026040916')
        fixture_environment = run('docker', 'container', 'inspect', '--format', '{{json .Config.Env}}', name).stdout
        observed = dict(item.split('=', 1) for item in json.loads(fixture_environment) if '=' in item)
        if any(observed.get(key) != password for key in ('OB_SYS_PASSWORD', 'OB_TENANT_PASSWORD')):
            raise AssertionError('Private fixture creation environment mismatch')
        start_deadline = time.monotonic() + 300
        while True:
            readiness = run('docker', 'exec', '-i', '-e', 'OB_TENANT_PASSWORD', name, 'sh', '-c',
                            'export MYSQL_PWD="$OB_TENANT_PASSWORD"\nexec obclient -h127.0.0.1 -P2881 -u root@test -s -N',
                            sql='SELECT 1;', check=False, timeout=10)
            if readiness.stdout.strip() == '1':
                break
            if time.monotonic() >= start_deadline:
                diagnostics = run('docker', 'logs', '--tail', '30', name, check=False)
                raise AssertionError((diagnostics.stdout + diagnostics.stderr).replace(password, '[fixture password]'))
            time.sleep(2)
        endpoint = run('docker', 'port', name, '2881/tcp').stdout.strip()
        assert re.fullmatch(r'127\.0\.0\.1:[0-9]+', endpoint)
        environment['OB_LAYOUT_URL'] = f'jdbc:mysql://{endpoint}/?useSSL=false&connectTimeout=3000&socketTimeout=45000'
        classpath = os.pathsep.join(map(str, (args.classes.resolve(), args.artifact.resolve())))
        if args.existing_baseline:
            report = baseline(classpath, endpoint)
        else:
            options = [] if args.catalog_only else ['--with-sink']
            output = run(args.java, '-Xmx192m', '-XX:ActiveProcessorCount=2', '-cp', classpath,
                         'io.github.rivomesh.cdc.OceanBaseTargetLayoutNative', *options, timeout=150).stdout
            report = json.loads(output)
        assert report['status'] == 'PASS'
        with args.artifact.open('rb') as packaged:
            report['artifactSha256'] = hashlib.file_digest(packaged, 'sha256').hexdigest()
        report['javaVersion'] = run(args.java, '-version').stderr.splitlines()[0]
        report['imageId'] = run('docker', 'container', 'inspect', '--format', '{{.Image}}', name).stdout.strip()
        report['withJdbcSink'] = not args.catalog_only
    finally:
        owned = run('docker', 'container', 'inspect', '--format', '{{index .Config.Labels "io.github.rivomesh.test"}}', name, check=False)
        if not owned.returncode:
            assert owned.stdout.strip() == 'ux02-ob-selector'
            volumes = run('docker', 'container', 'inspect', '--format', '{{range .Mounts}}{{if eq .Type "volume"}}{{println .Name}}{{end}}{{end}}', name).stdout.split()
            run('docker', 'container', 'rm', '--force', '--volumes', name)
            assert run('docker', 'container', 'inspect', name, check=False).returncode
            for volume in volumes:
                assert run('docker', 'volume', 'inspect', volume, check=False).returncode
    report['fixtureRemoved'] = True
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + '\n')
    print('PASS native OceanBase fixture and cleanup', flush=True)


if __name__ == '__main__':
    main()
