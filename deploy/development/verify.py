#!/usr/bin/env python3
"""Verify the persistent Docker development instance and record its deployed artifact."""
import argparse
import http.cookiejar
import json
import os
import re
from pathlib import Path
import subprocess
import time
from urllib.parse import quote, urlsplit
import urllib.request


def checkpoints(tasks):
    states = {}
    for task in tasks:
        status = task.get('status') or {}
        receipts = {entry['id']: int(entry['acknowledged']) for entry in (status.get('subscriptions') or [])
                    if entry.get('acknowledged') is not None}
        if task.get('statusAvailable') and status.get('run_state') and receipts:
            states[task['id']] = {'revision': task['revision'], 'desired': task['desired'],
                                  'state': status['run_state'], 'worker': task['workerState'],
                                  'receipts': receipts}
    return states


def checkpoint_wait_seconds():
    configured = os.environ.get('RIVOMESH_DEV_STARTUP_TIMEOUT_SECONDS', '30')
    if not re.fullmatch(r'[1-9][0-9]{0,4}', configured):
        raise ValueError('RIVOMESH_DEV_STARTUP_TIMEOUT_SECONDS must be a positive number of seconds')
    return int(configured)


def checkpoint_comparison(before, tasks, bindings, strict=False):
    after = checkpoints(tasks)
    listed = {task['id']: task for task in tasks}
    compared, changed, pending = [], [], []
    for name, original in before.items():
        if strict and not isinstance(original.get('bindings'), dict):
            raise ValueError('Strict checkpoint baseline has no connection bindings for ' + name)
        task = listed.get(name)
        if task and (task.get('revision') != original['revision'] or task.get('desired') != original['desired']):
            changed.append(name)
            continue
        current = after.get(name)
        if current is None or any(current['receipts'].get(target, -1) < sequence
                                  for target, sequence in original['receipts'].items()):
            pending.append(name)
        elif original['state'] == 'RUNNING' and original['worker'] == 'RUNNING' and (
                current['state'] != 'RUNNING' or current['worker'] != 'RUNNING'):
            pending.append(name)
        elif (strict or original.get('bindings')) and original['bindings'] != bindings(name):
            pending.append(name)
        else:
            compared.append(name)
    return compared, changed, pending


def verify(capture=None, baseline=None, expected_artifact=None, strict_checkpoints=False, *,
           origin='http://127.0.0.1:8080', container='rivomesh-dev-rivomesh-1',
           token_file=None, output=None):
    root = Path(__file__).resolve().parents[2]
    token_file = token_file or root / 'deploy/development/.env'
    token = dict(line.split('=', 1) for line in token_file.read_text().splitlines()
                 if line.startswith('RIVOMESH_TOKEN='))['RIVOMESH_TOKEN']
    path_prefix = ''
    client = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

    def read(path, headers=None, method='GET'):
        request = urllib.request.Request(origin + path_prefix + path, headers=headers or {}, method=method)
        with client.open(request, timeout=10) as response:
            return response.read()

    def bindings(task_id):
        configuration = json.loads(read('/api/tasks/' + quote(task_id, safe='') + '/configuration'))
        return configuration.get('config', {}).get('connectionBindings') or {}

    assert json.loads(read('/readyz'))['status'] == 'UP', 'RivoMesh is unavailable'
    bearer = {'Authorization': 'Bearer ' + token}
    identity = json.loads(read('/api/session', bearer))
    session_origin = origin
    if node_id := identity.get('standaloneSettingsNode'):
        settings = json.loads(read('/api/nodes/' + quote(node_id, safe='') + '/settings', bearer))
        if address := (settings.get('browserEntry') or {}).get('publicOrigin'):
            parsed = urlsplit(address)
            session_origin = f'{parsed.scheme}://{parsed.netloc}'
            path_prefix = parsed.path.rstrip('/')
    console = read('/')
    assert b'RivoMesh' in console, 'RivoMesh UI is missing'
    # Keep credentials on loopback while exercising the configured origin and cookie path.
    login = json.loads(read('/api/session', bearer | {'Origin': session_origin}, 'POST'))
    session = json.loads(read('/api/session'))
    assert login['csrfToken'] and session['csrfToken'], 'Session cookie was not retained'
    if capture is not None:
        snapshot = checkpoints(json.loads(read('/api/tasks'))['tasks'])
        for task_id, state in snapshot.items():
            state['bindings'] = bindings(task_id)
        capture.write_text(json.dumps(snapshot, indent=2) + '\n')
        return
    connection_count = 0
    cursor = ''
    while True:
        query = '?limit=20&archive=ALL' + ('&after=' + quote(cursor, safe='') if cursor else '')
        page = json.loads(read('/api/connections' + query))
        connection_count += len(page['connections'])
        if not page.get('next'):
            break
        assert page['next'] > cursor, 'Connection pagination did not advance'
        cursor = page['next']
    manuals = sorted(set(re.findall(rb'data-operator-manual="([a-z-]+)"', console)))
    assert manuals and b'id="operations-nav"' in console, 'The operations guide is missing'
    for language in ('zh-CN', 'en'):
        for manual in manuals:
            name = manual.decode('ascii')
            assert read(f'/operations/{language}/{name}.md').lstrip().startswith(b'#'), f'Missing guide {language}/{name}'
    capabilities = json.loads(read('/api/capabilities'))
    assert {(item['id'], item['role']) for item in capabilities} >= {
        ('MYSQL', 'SOURCE'), ('ORACLE', 'SOURCE'), ('ORACLE', 'SINK'), ('SQLSERVER', 'SOURCE'),
        ('SQLSERVER', 'SINK'),
        ('GBASE_8A', 'SINK'),
    }, 'The deployed artifact is missing current adapters'
    image = subprocess.check_output(['docker', 'inspect', '--format', '{{.Image}}', container], text=True).strip()
    jar = subprocess.check_output(['docker', 'exec', container, 'sha256sum', '/app/rivomesh.jar'],
                                  text=True).split()[0]
    if expected_artifact is not None and jar != expected_artifact:
        raise RuntimeError('Running development JAR does not match the refresh candidate')
    result = {'image': image, 'artifactSha256': jar, 'origin': origin,
              'checks': ['readiness', 'console', 'login', 'session refresh', 'connection registry', 'adapter catalog',
                         'operations manuals'],
              'connectionCount': connection_count, 'capabilities': capabilities}
    if baseline is not None:
        prior = json.loads(baseline.read_text())
        deadline = time.monotonic() + checkpoint_wait_seconds()
        while True:
            compared, changed, pending = checkpoint_comparison(
                prior, json.loads(read('/api/tasks'))['tasks'], bindings, strict_checkpoints)
            if strict_checkpoints and changed:
                raise RuntimeError('Development task revision or desired state changed: ' + ', '.join(changed))
            if not pending:
                break
            if time.monotonic() >= deadline:
                raise RuntimeError('Development task checkpoints unavailable after refresh: ' + ', '.join(pending))
            time.sleep(1)
        result['checks'].extend(['existing task checkpoints', 'existing connection bindings'])
        result['comparedTaskCount'] = len(compared)
        result['comparedBoundTaskCount'] = sum(bool(prior[name].get('bindings')) for name in compared)
        result['checkpointBaselineTaskCount'] = len(prior)
        result['changedTasksSkipped'] = changed
    output = output or root / 'target/rivomesh-dev/smoke.json'
    output.parent.mkdir(parents=True, exist_ok=True)
    temp = output.with_suffix('.tmp')
    temp.write_text(json.dumps(result, indent=2) + '\n')
    temp.replace(output)
    print('RivoMesh Docker verification passed for ' + jar)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    operation = parser.add_mutually_exclusive_group()
    operation.add_argument('--capture-checkpoints', type=Path)
    operation.add_argument('--compare-checkpoints', type=Path)
    parser.add_argument('--expected-artifact', help='SHA-256 of the packaged JAR used for refresh')
    parser.add_argument('--strict-checkpoints', action='store_true',
                        help='Reject changed revisions, desired states and connection bindings during comparison')
    arguments = parser.parse_args()
    if arguments.strict_checkpoints and arguments.compare_checkpoints is None:
        parser.error('--strict-checkpoints requires --compare-checkpoints')
    verify(arguments.capture_checkpoints, arguments.compare_checkpoints, arguments.expected_artifact,
           arguments.strict_checkpoints)
