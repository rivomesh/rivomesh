"""MT-54. Run with two standalone application JARs built with all bundled connectors.

python3 tests/tenant-upgrade-docker.py PRE_TENANT.jar CANDIDATE.jar
Requires the local eclipse-temurin:21-jre-jammy image. Uses synthetic data only.
"""
import argparse
import json
import os
import secrets
import shutil
import subprocess
import tempfile
import time
import uuid
from contextlib import contextmanager
from pathlib import Path


def docker(*args, stdin=None):
    return subprocess.run(['docker', *args], input=stdin, text=True, capture_output=True,
                          check=True, timeout=60).stdout.strip()


def verify(condition, message):
    if not condition:
        raise RuntimeError(message)


def request(cid, token, path, body=None, method=None, revision=None, expected=200):
    headers = ['Authorization: Bearer ' + token, 'Content-Type: application/json',
               'X-Request-ID: ' + str(uuid.uuid4())]
    if revision:
        headers.append('X-Authorization-Revision: ' + revision)
    config = ''.join('header = ' + json.dumps(header) + '\n' for header in headers)
    if body is not None:
        config += 'data = ' + json.dumps(json.dumps(body)) + '\n'
    response = docker('exec', '-i', cid, 'curl', '--silent', '--show-error', '--max-time', '10',
                      '-K', '-', '-X', method or ('POST' if body is not None else 'GET'),
                      '-w', '\n%{http_code}', 'http://127.0.0.1:8080/api/' + path, stdin=config)
    raw, code = response.rsplit('\n', 1)
    verify(int(code) == expected, f'{path} expected {expected}, received {code}')
    return json.loads(raw)


def run(root, jar, *args, server=False):
    return docker('run', '--rm', '--pull=never', '--network=none', '--cap-drop=ALL',
                  '--user', f'{os.getuid()}:{os.getgid()}',
                  '--mount', f'type=bind,src={jar.resolve(strict=True)},dst=/app.jar,readonly',
                  '--mount', f'type=bind,src={root},dst=/work', *(['-d'] if server else []),
                  '--entrypoint', 'java', 'eclipse-temurin:21-jre-jammy',
                  '-Xmx256m', '-Dh2.bindAddress=127.0.0.1', *args)


@contextmanager
def controller(root, jar, admin):
    cid = run(root, jar, '-jar', '/app.jar', 'serve', '/work/config.json', server=True)
    try:
        deadline = time.monotonic() + 35
        while True:
            try:
                request(cid, admin, 'session')
                break
            except subprocess.CalledProcessError as error:
                if time.monotonic() >= deadline or error.returncode != 7:
                    raise
                time.sleep(.4)
        yield cid
    finally:
        docker('stop', '--time', '30', cid)


def exercise(root, old, current):
    admin, member = secrets.token_hex(32), secrets.token_hex(32)
    data = root / 'data'
    (data / 'managed-files').mkdir(parents=True, mode=0o700)
    (root / 'config.json').write_text(json.dumps(dict(bind='127.0.0.1', authToken=admin,
        tasksDirectory='/work/tasks', dataDirectory='/work/data')))
    with controller(root, old, admin) as cid:
        page = request(cid, admin, 'accounts')
        verify('tenants' not in page, 'Expected a pre-tenant application')
        page = request(cid, admin, 'accounts/activate', dict(expectedRevision=page['revision']))
        page = request(cid, admin, 'accounts', dict(id='reader', enabled=True, role='MEMBER',
                       expectedRevision=page['revision'], token=member), expected=201)
        for name in ['allowed', 'outside']:
            request(cid, admin, 'connections', dict(id=name, name=name, product='POSTGRESQL',
                    username='reader', credential=secrets.token_hex(24), roles={'SINK': {'businessSchema': 'public'}},
                    endpoint='jdbc:postgresql://127.0.0.1:1/reporting'), expected=201)
        request(cid, admin, 'accounts/reader/grants', dict(expectedRevision=page['revision'],
                grants=[dict(permission='WORKSPACE_READ', scope='SELECTED', resourceIds=['allowed'])]), 'PUT')
        before = request(cid, member, 'query-connections')
        verify([c['id'] for c in before['connections']] == ['allowed'], 'Unexpected original scope')

    # The pre-tenant response predates explicit capabilities. Keep every original field.
    read_only = dict(query=True, change=False, submit=False, approve=False, direct=False,
                     metrics=False, exportReturnedRows=True, recovery=False)
    expected = dict(before, connections=[dict(before['connections'][0], workspaceCapabilities=read_only)])
    backup = shutil.copytree(data, root / 'backup')
    package = 'io.github.rivomesh.platform.'
    preview = json.loads(run(root, current, '-cp', '/app.jar', package+'TenantPreflight',
                             '/work/backup/controller.json', '--local-resources'))
    verify(not preview['requiresDrain'], 'Snapshot requires drain')
    report = json.loads(run(root, current, '-cp', '/app.jar', package+'TenantMigration',
                            '/work/backup', '/work/stage', 'legacy-admin', 'TOKEN'))
    verify(report['installed'] is False and report['resources']['connections'] == 2, 'Invalid rehearsal')
    original = (root / 'stage/controller.original').read_bytes()
    verify(original == (backup / 'controller.json').read_bytes() == (data / 'controller.json').read_bytes(),
           'Rehearsal changed the original')
    (root / 'stage/controller.candidate').replace(data / 'controller.json')
    revisions = set()
    for _ in range(2):
        with controller(root, current, admin) as cid:
            verify(request(cid, admin, 'session')['platformOnly'], 'Expected platform view')
            request(cid, admin, 'connections', expected=403)
            choice, = request(cid, member, 'session')['tenantChoices']
            verify(choice['id'] == 'default', 'Unexpected tenant')
            revisions.add(choice['revision'])
            request(cid, member, 'query-connections', expected=403)
            path = 'tenants/default/query-connections'
            request(cid, member, path, expected=409)
            after = request(cid, member, path, revision=choice['revision'])
            verify(expected == after, 'Selected connections, revisions or read-only capabilities changed')
    verify(len(revisions) == 1, 'Grant revision changed after restart')
    data.rename(root / 'upgraded')
    shutil.copytree(backup, data)
    with controller(root, old, admin) as cid:
        verify(request(cid, member, 'query-connections') == before, 'Rollback changed authorized resources')
    print('MT54_PASS standalone upgrade, selected connection scope, restart, offline rollback')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('old', type=Path)
    parser.add_argument('candidate', type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='rivomesh-mt54-') as tmp:
        exercise(Path(tmp).resolve(), args.old, args.candidate)
