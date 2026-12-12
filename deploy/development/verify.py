#!/usr/bin/env python3
"""Verify the persistent Docker development instance and record its deployed artifact."""
import argparse
import http.cookiejar
import json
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


def preserved_tasks(before, tasks, bindings):
    after = checkpoints(tasks)
    listed = {task['id']: task for task in tasks}
    pending = []
    for name, original in before.items():
        task = listed.get(name)
        if task and (task.get('revision') != original['revision'] or task.get('desired') != original['desired']):
            continue
        current = after.get(name)
        if current is None or any(current['receipts'].get(target, -1) < sequence
                                  for target, sequence in original['receipts'].items()):
            pending.append(name)
        elif original['state'] == 'RUNNING' and original['worker'] == 'RUNNING' and (
                current['state'] != 'RUNNING' or current['worker'] != 'RUNNING'):
            pending.append(name)
        elif original.get('bindings') and original['bindings'] != bindings(name):
            pending.append(name)
    return pending


def verify(capture=None, baseline=None, expected_artifact=None):
    root = Path(__file__).resolve().parents[2]
    token_file = root / 'deploy/development/.env'
    token = dict(line.split('=', 1) for line in token_file.read_text().splitlines()
                 if line.startswith('RIVOMESH_TOKEN='))['RIVOMESH_TOKEN']
    origin = 'http://127.0.0.1:8080'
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
    container = 'rivomesh-dev-rivomesh-1'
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
        deadline = time.monotonic() + 30
        while pending := preserved_tasks(prior, json.loads(read('/api/tasks'))['tasks'], bindings):
            if time.monotonic() >= deadline:
                raise RuntimeError('Development task checkpoints unavailable after refresh: ' + ', '.join(pending))
            time.sleep(1)
        result['checks'].extend(['existing task checkpoints', 'existing connection bindings'])
        result['comparedTaskCount'] = len(prior)
        result['comparedBoundTaskCount'] = sum(bool(state.get('bindings')) for state in prior.values())
    output = root / 'target/rivomesh-dev/smoke.json'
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
    arguments = parser.parse_args()
    verify(arguments.capture_checkpoints, arguments.compare_checkpoints, arguments.expected_artifact)
