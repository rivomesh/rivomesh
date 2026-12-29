"""Exercise both roles against a dedicated loopback PolarDB 8.0 writer.

Requires PyMySQL, JDK and the local mysql:8.4.13 fixture. Only creates and
drops fresh random databases. Never resets binlogs or changes server settings.
"""
import argparse
from contextlib import contextmanager, ExitStack
from getpass import getpass
import json
import os
from pathlib import Path
import secrets
import ssl
from tempfile import TemporaryDirectory

from release import sha
from sink_live import instance
from task_live import wait, worker


def query(connection, sql):
    with connection.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetchall()


def identity(connection):
    markers = query(connection, "SHOW VARIABLES LIKE '%polardb_version%'")
    versions = {value.strip() for name, value in markers if 'polardb_version' in name.lower() and value.strip()}
    if len(versions) != 1:
        raise ValueError('Dedicated PolarDB MySQL writer required')
    version, readonly, enabled, fmt, image, gtid, server = query(connection,
        'SELECT VERSION(), @@GLOBAL.read_only, @@GLOBAL.log_bin, @@GLOBAL.binlog_format, '
        '@@GLOBAL.binlog_row_image, @@GLOBAL.gtid_mode, @@server_uuid')[0]
    if not version.startswith('8.0.') or readonly or not server:
        raise ValueError('PolarDB MySQL 8.0 primary required')
    if (enabled, fmt, image, gtid) != (1, 'ROW', 'FULL', 'ON'):
        raise ValueError('Enable GTID and ROW binary logging with FULL images on the test writer')
    return versions.pop(), server


@contextmanager
def schema(connection):
    name = 'rm_probe_' + secrets.token_hex(10)
    query(connection, 'CREATE DATABASE ' + name)
    try:
        yield name
    finally:
        query(connection, 'DROP DATABASE ' + name)


def exercise(jar, source, sink, source_config, target_config, env):
    with ExitStack() as stack:
        src = stack.enter_context(schema(source))
        dst = stack.enter_context(schema(sink))
        meta = stack.enter_context(schema(sink))
        home = Path(stack.enter_context(TemporaryDirectory()))
        table = src + '.orders'
        def write(sql):
            query(source, sql.replace('@table', table))
        write('CREATE TABLE @table(id BIGINT PRIMARY KEY,n BIGINT NOT NULL) ENGINE=InnoDB')
        write('INSERT INTO @table VALUES(1,10)')
        if 'jdbc' in source_config:
            source_config['jdbc']['url'] = source_config['jdbc']['url'].replace('/?', '/' + src + '?')
        config = dict(formatVersion=1, pipelineId='polarcheck', nodeId='test', databases=[src],
                      source=source_config, targets=[dict(target_config, id='receiver', metadataSchema=meta,
                      mappings={src: dst})], journal=dict(mode='LOCAL', path=str(home/'local')),
                      leaseMillis=5000, heartbeatMillis=300, pollIntervalMillis=150, retryDelayMillis=300)
        def expect(proc, rows):
            def caught_up():
                if proc.poll() is not None:
                    raise RuntimeError('Worker stopped')
                if not query(sink, "SELECT 1 FROM information_schema.tables WHERE table_schema='"
                             + dst + "' AND table_name='orders'"):
                    return False
                return query(sink, 'SELECT id,n FROM ' + dst + '.orders ORDER BY id') == rows
            wait(caught_up, 90)
        with worker(jar, home, env, config) as proc:
            expect(proc, ((1, 10),))
            write('BEGIN')
            write('INSERT INTO @table VALUES(9,90)')
            write('ROLLBACK')
            write('INSERT INTO @table VALUES(2,20)')
            expect(proc, ((1, 10), (2, 20)))
        write('BEGIN')
        write('UPDATE @table SET n=11 WHERE id=1')
        write('DELETE FROM @table WHERE id=2')
        write('COMMIT')
        with worker(jar, home, env, config) as proc:
            expect(proc, ((1, 11),))
            write('INSERT INTO @table VALUES(4,40)')
            expect(proc, ((1, 11), (4, 40)))
        if source_config['type'] == 'POLARDB':
            # Only mutate the temporary task. Neither rotate nor purge the writer's logs.
            config['source'] = dict(source_config, clusterId='replacement')
            with worker(jar, home, env, config):
                wait(lambda: 'PIPELINE_DIAGNOSTIC JOURNAL_STORAGE JOURNAL_IDENTITY_MISMATCH'
                     in (home/'log').read_text(), 30)
                if query(sink, 'SELECT id,n FROM ' + dst + '.orders ORDER BY id') != ((1, 11), (4, 40)):
                    raise RuntimeError('Unexpected writes after source replacement')


def run(jar, port, user, password):
    import pymysql
    digest = sha(jar)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    tls.check_hostname = False
    tls.verify_mode = ssl.CERT_NONE  # Dedicated, authenticated loopback tunnel only.
    with pymysql.connect(host='127.0.0.1', port=port, user=user, password=password,
                         autocommit=True, ssl=tls, read_timeout=30) as polar:
        if not query(polar, "SHOW SESSION STATUS LIKE 'Ssl_cipher'")[0][1]:
            raise ValueError('TLS required')
        before = identity(polar)
        local_password = secrets.token_hex(20)
        env = os.environ | dict(MYSQL_ROOT_PASSWORD=local_password, MYSQL_ROOT_HOST='%')
        with instance('mysql:8.4.13', 3306, '--server-id=1234', '--log-bin=fixture-bin',
                      '--binlog-format=ROW', '--binlog-row-image=FULL', '--gtid-mode=ON',
                      '--enforce-gtid-consistency=ON', options=('-e','MYSQL_ROOT_PASSWORD',
                      '-e','MYSQL_ROOT_HOST'), env=env) as (cid, local_port), ExitStack() as stack:
            def connect():
                try:
                    return stack.enter_context(pymysql.connect(host='127.0.0.1', port=int(local_port),
                        user='root', password=local_password, ssl=tls, autocommit=True, connect_timeout=3))
                except pymysql.OperationalError:
                    return None
            local = None
            def ready():
                nonlocal local
                local = connect()
                return local is not None
            wait(ready)
            env = env | dict(POLAR_PROBE_PASSWORD=password)
            remote_url = f'jdbc:mysql://127.0.0.1:{port}/?sslMode=REQUIRED'
            remote_auth = dict(username=user, password='${POLAR_PROBE_PASSWORD}')
            local_auth = dict(username='root', password='${MYSQL_ROOT_PASSWORD}')
            common = dict(clusterId='fixture', serverId=secrets.randbelow(1000000000)+100000)
            exercise(jar, polar, local,
                dict(type='POLARDB', topology='SINGLE', jdbc=dict(url=remote_url), **common, **remote_auth),
                dict(product='MYSQL', url=f'jdbc:mysql://127.0.0.1:{local_port}/?sslMode=REQUIRED', **local_auth), env)
            exercise(jar, local, polar,
                dict(type='MYSQL', host='127.0.0.1', port=int(local_port), expectedVersion='8.4.13', **common, **local_auth),
                dict(product='POLARDB', url=remote_url, **remote_auth), env)
        if identity(polar) != before or digest != sha(jar):
            raise RuntimeError('Writer or artifact changed')
    return dict(artifactSha256=digest, polarVersion=before[0], roles=['SOURCE','SINK'],
                checks=['snapshot','insert','rollback','offline update/delete','resume','readback','source identity rejection'],
                releaseQualified=False)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jar', type=Path)
    parser.add_argument('--port', type=int, required=True)
    parser.add_argument('--username', required=True)
    parser.add_argument('--dedicated-disposable-primary', action='store_true', required=True)
    args = parser.parse_args()
    if not 0 < args.port <= 65535:
        parser.error('invalid local port')
    print(json.dumps(run(args.jar.resolve(strict=True), args.port, args.username, getpass())))
