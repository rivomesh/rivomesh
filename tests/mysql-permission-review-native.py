#!/usr/bin/env python3
"""Verify nonmutating, flow-scoped grants on an isolated MySQL 8.4 server."""

import argparse
import hashlib
import json
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


def run(*command, input=None, timeout=30):
    return subprocess.run(command, input=input, text=True, capture_output=True, check=True, timeout=timeout).stdout


def verify_catalog(command, directory, endpoint, password):
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
    key = secrets.token_hex(20)
    config = directory / 'platform.json'
    config.write_text(json.dumps({'port': port, 'bind': '127.0.0.1', 'authToken': key, 'autoStart': False,
                                  'tasksDirectory': str(directory / 'tasks'), 'dataDirectory': str(directory / 'control')}))
    config.chmod(0o600)

    def request(path, body=None):
        req = Request(f'http://127.0.0.1:{port}' + path, headers={'Authorization': 'Bearer ' + key,
                                                               'Content-Type': 'application/json'},
                      data=json.dumps(body).encode() if body is not None else None)
        with urlopen(req, timeout=8) as response:
            return json.load(response)

    with subprocess.Popen([*command, 'serve', str(config)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as server:
        try:
            deadline = time.monotonic() + 15
            while True:
                try:
                    if request('/readyz')['status'] == 'UP':
                        break
                except URLError:
                    if time.monotonic() >= deadline or server.poll() is not None:
                        raise RuntimeError('Temporary console did not become ready') from None
                time.sleep(0.15)
            definition = request('/api/connections', {'id': 'no-default-database', 'name': 'Test mysql', 'product': 'MYSQL',
                                                       'endpoint': endpoint, 'username': 'scope_catalog', 'credential': password,
                                                       'roles': {'SOURCE': {}}})
            path = '/api/connections/no-default-database'
            query = {'revision': definition['revision'], 'role': 'SOURCE'}
            catalog = request(path + '/browse?' + urlencode(query))
            seen = {entry['name'] for entry in catalog['items']}
            assert catalog['kind'] == 'CATALOG' and 'source_check' in seen and 'target_check' not in seen, catalog
            table_query = {**query, 'catalog': 'source_check', 'table': 'orders', 'limit': 1}
            rows = request(path + '/preview?' + urlencode(table_query))
            assert rows['columns'] == ['id', 'note'] and rows['rows'] == [['1', 'source-row']], rows
            return True
        finally:
            server.terminate()
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait(timeout=5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--java', default='java')
    parser.add_argument('--classes', type=Path, help='Optional isolated Java build overlay')
    parser.add_argument('--image', default='mysql:8.4.13')
    args = parser.parse_args()
    artifact = args.artifact.resolve()
    credentials = [secrets.token_hex(20) for _ in range(4)]
    root, source, target, catalog = credentials
    name = 'rivomesh-native-permissions-' + secrets.token_hex(5)

    def mysql(sql):
        return run('docker', 'exec', '-i', name, 'sh', '-ec',
                   'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -h127.0.0.1 -uroot --batch --skip-column-names', input=sql)

    with tempfile.TemporaryDirectory(prefix='rivomesh-mysql-permissions-') as work:
        data = Path(work) / "mysql-data"
        data.mkdir()
        command = [args.java, '-Xmx192m']
        if args.classes:
            command += ['-cp', str(args.classes.resolve()) + ':' + str(artifact), 'io.github.rivomesh.Main']
        else:
            command += ['-jar', str(artifact)]
        try:
            run('docker', 'run', '--pull=never', '-d', '--name', name, '--memory', '768m', '--cpus', '0.75',
                '-v', str(data) + ':/var/lib/mysql', '-p', '127.0.0.1::3306', '-e', 'MYSQL_ROOT_PASSWORD=' + root,
                args.image, '--gtid-mode=ON', '--enforce-gtid-consistency=ON', '--binlog-row-image=FULL',
                '--binlog-format=ROW', '--server-id=104', '--innodb-buffer-pool-size=64M')
            deadline = time.monotonic() + 120
            while True:
                try:
                    version = mysql('SELECT VERSION();').strip()
                    break
                except subprocess.CalledProcessError:
                    if time.monotonic() >= deadline:
                        raise RuntimeError('Disposable MySQL did not complete initialization') from None
                    time.sleep(1)
            published = run('docker', 'port', name, '3306/tcp').strip()
            if not published.startswith('127.0.0.1:'):
                raise RuntimeError('Disposable MySQL must use a loopback port')
            mysql(f'''
CREATE DATABASE source_check;
CREATE DATABASE target_check;
CREATE TABLE source_check.orders (id INT PRIMARY KEY, note VARCHAR(30));
CREATE TABLE source_check.excluded (id INT PRIMARY KEY) ENGINE=InnoDB;
CREATE TABLE target_check.orders LIKE source_check.orders;
INSERT INTO source_check.orders VALUES (1, 'source-row');
INSERT INTO target_check.orders VALUES (2, 'target-row');
CREATE USER 'scope_capture'@'%' IDENTIFIED BY '{source}';
CREATE USER 'scope_deliver'@'%' IDENTIFIED BY '{target}';
CREATE USER 'scope_catalog'@'%' IDENTIFIED BY '{catalog}';
GRANT REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO 'scope_capture'@'%';
GRANT SELECT ON performance_schema.replication_group_members TO 'scope_capture'@'%';
GRANT SELECT (id) ON source_check.orders TO 'scope_capture'@'%';
GRANT SELECT ON source_check.excluded TO 'scope_capture'@'%';
GRANT SELECT ON target_check.orders TO 'scope_deliver'@'%';
GRANT SELECT ON source_check.orders TO 'scope_catalog'@'%';
''')
            options = 'useSSL=false&allowPublicKeyRetrieval=true&connectTimeout=2000&socketTimeout=5000'
            task = Path(work) / 'task.yml'
            task.write_text(json.dumps({
                'formatVersion': 1, 'pipelineId': 'mysql-privilege-scope', 'nodeId': 'temporary-check',
                'databases': ['source_check'], 'sourceTables': {'source_check': ['orders']},
                'source': {'type': 'MYSQL', 'clusterId': 'scope-mysql', 'host': '127.0.0.1',
                           'port': int(published.rsplit(':', 1)[1]), 'username': 'scope_capture', 'password': source,
                           'jdbcOptions': options, 'serverId': 147212},
                'targets': [{'id': 'review-target', 'product': 'MYSQL', 'username': 'scope_deliver', 'password': target,
                             'url': 'jdbc:mysql://' + published + '/?' + options, 'metadataSchema': 'receipt_check',
                             'mappings': {'source_check': 'target_check'}}],
            }))
            task.chmod(0o600)

            def check():
                before = mysql('SELECT @@GLOBAL.gtid_executed;')
                try:
                    raw = run(*command, 'check', str(task))
                except subprocess.CalledProcessError as failed:
                    output = failed.stderr
                    for credential in credentials:
                        output = output.replace(credential, '[redacted]')
                    raise RuntimeError('Flow check failed: ' + (output.splitlines() or [str(failed.returncode)])[0]) from None
                assert before == mysql('SELECT @@GLOBAL.gtid_executed;'), 'Permission check created a binary log transaction'
                assert all(secret not in raw for secret in credentials), 'Permission report includes a credential'
                report = json.loads(raw)
                assert report['sourceTables']==1
                checked = report['permissionReview']
                assert not checked['truncated']
                return {(row['action'], row.get('object')): row for row in checked['checks']}

            limited = check()
            assert limited[('SOURCE_READ', 'source_check.orders')]['state'] == 'BLOCKED', limited
            assert limited[('TARGET_DML', 'target_check.orders')]['state'] == 'BLOCKED', limited
            mysql('''
GRANT SELECT ON source_check.orders TO 'scope_capture'@'%';
GRANT INSERT, UPDATE, DELETE ON target_check.orders TO 'scope_deliver'@'%';
''')
            granted = check()
            assert granted[('SOURCE_READ', 'source_check.orders')]['evidence'] == 'MYSQL_SELECT_PLAN_OBSERVED', granted
            assert granted[('TARGET_DML', 'target_check.orders')]['evidence'] == 'MYSQL_DML_PLANS_OBSERVED', granted
            assert granted[('CDC', None)]['state'] == 'NOT_ATTEMPTED', granted
            assert granted[('TARGET_DDL', None)]['state'] == 'NOT_ATTEMPTED', granted
            assert granted[('RECEIPT_DML', 'receipt_check')]['state'] == 'NOT_ATTEMPTED', granted
            assert mysql('''
SELECT id,note FROM source_check.orders;
SELECT id,note FROM target_check.orders;
SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='receipt_check';
''').splitlines() == ['1\tsource-row', '2\ttarget-row', '0']
            browsed = verify_catalog(command, Path(work), 'jdbc:mysql://' + published + '/?' + options, catalog)
            evidence = {'status': 'PASS', 'version': version,
                        'artifactSha256': hashlib.file_digest(artifact.open('rb'), 'sha256').hexdigest(),
                        'overlay': bool(args.classes), 'first': list(limited.values()), 'second': list(granted.values()),
                        'gtidAndBusinessRowsPreserved': True, 'catalogueWithoutDefaultDatabase': browsed}
            args.output.mkdir(parents=True, exist_ok=True)
            (args.output / 'manifest.json').write_text(json.dumps(evidence, indent=2) + '\n')
            print('PASS MySQL ' + version + ' scoped read and statement plan privileges')
        finally:
            subprocess.run(['docker', 'rm', '-fv', name], capture_output=True, timeout=20, check=False)


if __name__ == '__main__':
    main()
