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
from urllib.error import HTTPError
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


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def tenant_checkpoint_reader(origin, path_prefix, platform_token):
    path = os.environ.get('RIVOMESH_DEV_TENANT_TOKEN_FILE')
    token = platform_token if path is None else Path(path).read_text().strip()
    if not re.fullmatch(r'[!-~]{1,4096}', token):
        raise ValueError('Invalid tenant token file')
    # Keep the tenant request isolated from the platform cookie jar even when reusing its token.
    tenant_client = urllib.request.build_opener(NoRedirect())
    headers = {'Authorization': 'Bearer ' + token}

    def fetch(endpoint):
        request = urllib.request.Request(origin + path_prefix + endpoint, headers=headers)
        try:
            with tenant_client.open(request, timeout=10) as response:
                return json.load(response)
        except HTTPError as error:
            if error.code not in (401, 403):
                raise
            error.close()
            raise RuntimeError('Refresh blocked: default tenant access denied. Check tenant membership '
                               'and RIVOMESH_DEV_TENANT_TOKEN_FILE.') from error

    context = fetch('/api/session/tenants/default')
    member = context['tenant']
    revision = context['revision']
    if not revision or member['id'] != 'default':
        raise RuntimeError('Default tenant membership required')
    if 'TASK_READ' not in member.get('permissions', []):
        raise RuntimeError('Refresh blocked: tenant-wide TASK_READ required for default tenant checkpoints')
    # A platform account must explicitly enter its tenant for business requests.
    headers['X-Rivomesh-Tenant'] = member['id']
    headers['X-Authorization-Revision'] = revision

    bindings = {}

    def read_tasks():
        page = fetch('/api/tenants/default/tasks')
        if page['tenantId'] != 'default' or page['revision'] != revision:
            raise RuntimeError('Default tenant authorization changed during verification')
        rows = page['tasks']
        if not isinstance(rows, list) or len({row['id'] for row in rows}) != len(rows):
            raise RuntimeError('Invalid tenant checkpoint task list')
        bindings.clear()
        for row in rows:
            value = row['connectionBindings']
            if value is not None and not isinstance(value, dict):
                raise ValueError('Invalid tenant connection bindings')
            bindings[row['id']] = value or {}
        return rows

    return read_tasks, bindings.__getitem__, lambda: fetch('/api/tenants/default/capabilities')


def verify_matrix(matrix, capabilities, artifact):
    if matrix['artifactSha256'] != artifact:
        raise RuntimeError('Unexpected qualification artifact')
    expected = {}
    for row in matrix['routes']:
        key = (row['product'], row['role'], row['routeId'])
        expected[key] = sorted((artifact, s['version'], s['topology'], s['sha256'],
                                'PARTIALLY_VERIFIED' if s['missing'] else 'VERIFIED')
                               for s in row['scopes'])
    actual = {}
    for row in capabilities:
        if row['role'] not in ('SOURCE', 'SINK'):
            continue
        for route, info in row['replicationReview']['routes'].items():
            key = (row['id'], row['role'], route)
            if key in actual:
                raise RuntimeError('Duplicate deployed capability route')
            actual[key] = sorted((s['artifactSha256'], s['version'], s['topology'], s['reportSha256'], s['status'])
                                 for s in info['buildScopes'])
    if not expected or len(expected) != len(matrix['routes']) or expected != actual:
        raise RuntimeError('Deployed capability evidence differs from the qualification matrix')
    return sum(bool(scopes) and all(s[-1] == 'VERIFIED' for s in scopes) for scopes in actual.values())


def verify(capture=None, baseline=None, expected_artifact=None, strict_checkpoints=False, *,
           origin='http://127.0.0.1:8080', container='rivomesh-dev-rivomesh-1',
           token_file=None, output=None, expected_matrix=None):
    root = Path(__file__).resolve().parents[2]
    token_file = token_file or root / 'deploy/development/.env'
    token = dict(line.split('=', 1) for line in token_file.read_text().splitlines()
                 if line.startswith('RIVOMESH_TOKEN='))['RIVOMESH_TOKEN']
    path_prefix = ''
    client = urllib.request.build_opener(NoRedirect(), urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

    def read(path, headers=None, method='GET'):
        request = urllib.request.Request(origin + path_prefix + path, headers=headers or {}, method=method)
        with client.open(request, timeout=10) as response:
            return response.read()

    def read_tasks():
        return json.loads(read('/api/tasks'))['tasks']

    def bindings(task_id):
        configuration = json.loads(read('/api/tasks/' + quote(task_id, safe='') + '/configuration'))
        return configuration.get('config', {}).get('connectionBindings') or {}

    assert json.loads(read('/readyz'))['status'] == 'UP', 'RivoMesh is unavailable'
    bearer = {'Authorization': 'Bearer ' + token}
    identity = json.loads(read('/api/session', bearer))
    session_origin = origin
    address = None
    if identity.get('platformOnly') is True:
        address = os.environ.get('RIVOMESH_DEV_BROWSER_ORIGIN')
    elif node_id := identity.get('standaloneSettingsNode'):
        settings = json.loads(read('/api/nodes/' + quote(node_id, safe='') + '/settings', bearer))
        address = (settings.get('browserEntry') or {}).get('publicOrigin')
    if address:
        parsed = urlsplit(address)
        if (parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username is not None
                or parsed.query or parsed.fragment):
            raise ValueError('Invalid browser origin')
        session_origin = f'{parsed.scheme}://{parsed.netloc}'
        path_prefix = parsed.path.rstrip('/')
    console = read('/')
    assert b'RivoMesh' in console, 'RivoMesh UI is missing'
    # Keep credentials on loopback while exercising the configured origin and cookie path.
    login = json.loads(read('/api/session', bearer | {'Origin': session_origin}, 'POST'))
    session = json.loads(read('/api/session'))
    assert login['csrfToken'] and session['csrfToken'], 'Session cookie was not retained'
    if session.get('platformOnly') is True:
        if identity.get('platformOnly') is not True or login.get('platformOnly') is not True:
            raise RuntimeError('Platform scope changed during verification')
        directory = json.loads(read('/api/platform/tenants'))
        if not directory.get('revision') or not isinstance(directory.get('tenants'), dict):
            raise RuntimeError('Invalid platform directory')
        nodes = json.loads(read('/api/nodes'))
        if 'executionPolicy' in nodes or any(
                {'tasks', 'advertiseUrl'} & row.keys() or not isinstance(row.get('runtimeSettings', False), bool)
                for row in nodes['nodes']):
            raise RuntimeError('Unexpected tenant or management fields in node summary')
        if not isinstance(json.loads(read('/api/capabilities')), list):
            raise RuntimeError('Invalid connector catalog')
        for path in ('/api/tasks', '/api/connections', '/api/managed-files',
                     '/api/query-connections', '/api/workspace-write-connections'):
            try:
                read(path)
            except HTTPError as error:
                error.close()
                if error.code != 403:
                    raise
            else:
                raise RuntimeError('Platform session unexpectedly accessed ' + path)
        checks = ['platform directory', 'global business routes forbidden']
        details = {'platformOnly': True}
        if capture is not None or baseline is not None or expected_matrix is not None:
            read_tasks, bindings, tenant_capabilities = tenant_checkpoint_reader(origin, path_prefix, token)
            strict_checkpoints = True
            checks.append('default tenant checkpoints')
            details['checkpointTenant'] = 'default'
            details['platformOnly'] = False
    else:
        if identity.get('platformOnly') or login.get('platformOnly') or 'tenantChoices' in session:
            raise RuntimeError('Expected a consistent administrator session')
    if capture is not None:
        tasks = read_tasks()
        snapshot = checkpoints(tasks)
        if session.get('platformOnly') and (not snapshot or any(
                task['desired'] == 'RUNNING' and task['id'] not in snapshot for task in tasks)):
            raise RuntimeError('Refresh blocked: default tenant checkpoints unavailable')
        for task_id, state in snapshot.items():
            state['bindings'] = bindings(task_id)
        capture.write_text(json.dumps(snapshot, indent=2) + '\n')
        return
    if not session.get('platformOnly'):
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
        checks = ['connection registry', 'adapter catalog', 'operations manuals']
        details = {'connectionCount': connection_count, 'capabilities': capabilities}
    image = subprocess.check_output(['docker', 'inspect', '--format', '{{.Image}}', container], text=True).strip()
    jar = subprocess.check_output(['docker', 'exec', container, 'sha256sum', '/app/rivomesh.jar'],
                                  text=True).split()[0]
    if expected_artifact is not None and jar != expected_artifact:
        raise RuntimeError('Running development JAR does not match the refresh candidate')
    if expected_matrix is not None:
        rows = tenant_capabilities() if session.get('platformOnly') else capabilities
        details['verifiedRoutes'] = verify_matrix(json.loads(expected_matrix.read_text()), rows, jar)
        checks.append('deployed qualification scopes')
    result = {'image': image, 'artifactSha256': jar, 'origin': origin,
              'checks': ['readiness', 'console', 'login', 'session refresh', *checks], **details}
    if baseline is not None:
        prior = json.loads(baseline.read_text())
        if session.get('platformOnly') and (not isinstance(prior, dict) or not prior):
            raise RuntimeError('Cannot validate default tenant against an empty baseline')
        deadline = time.monotonic() + checkpoint_wait_seconds()
        while True:
            tasks = read_tasks()
            if session.get('platformOnly') and not prior.keys() <= {task['id'] for task in tasks}:
                raise RuntimeError('Baseline tasks missing from authorized default tenant scope')
            compared, changed, pending = checkpoint_comparison(prior, tasks, bindings, strict_checkpoints)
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
    parser.add_argument('--expected-matrix', type=Path)
    parser.add_argument('--strict-checkpoints', action='store_true',
                        help='Reject changed revisions, desired states and connection bindings during comparison')
    arguments = parser.parse_args()
    if arguments.strict_checkpoints and arguments.compare_checkpoints is None:
        parser.error('--strict-checkpoints requires --compare-checkpoints')
    verify(arguments.capture_checkpoints, arguments.compare_checkpoints, arguments.expected_artifact,
           arguments.strict_checkpoints, expected_matrix=arguments.expected_matrix)
