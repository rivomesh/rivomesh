#!/usr/bin/env python3
"""Verify the persistent Docker development instance and record its deployed artifact."""
import http.cookiejar
import json
from pathlib import Path
import subprocess
import urllib.request


def verify():
    root = Path(__file__).resolve().parents[2]
    token_file = root / 'deploy/development/.env'
    token = dict(line.split('=', 1) for line in token_file.read_text().splitlines()
                 if line.startswith('RIVOMESH_TOKEN='))['RIVOMESH_TOKEN']
    origin = 'http://127.0.0.1:8080'
    client = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

    def read(path, headers=None, method='GET'):
        request = urllib.request.Request(origin + path, headers=headers or {}, method=method)
        with client.open(request, timeout=10) as response:
            return response.read()

    assert json.loads(read('/readyz'))['status'] == 'UP', 'RivoMesh is unavailable'
    assert b'RivoMesh' in read('/'), 'RivoMesh UI is missing'
    login = json.loads(read('/api/session', {'Authorization': 'Bearer ' + token, 'Origin': origin}, 'POST'))
    session = json.loads(read('/api/session'))
    assert login['csrfToken'] and session['csrfToken'], 'Session cookie was not retained'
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
    result = {'image': image, 'artifactSha256': jar, 'origin': origin,
              'checks': ['readiness', 'console', 'login', 'session refresh', 'adapter catalog'],
              'capabilities': capabilities}
    output = root / 'target/rivomesh-dev/smoke.json'
    output.parent.mkdir(parents=True, exist_ok=True)
    temp = output.with_suffix('.tmp')
    temp.write_text(json.dumps(result, indent=2) + '\n')
    temp.replace(output)
    print('RivoMesh Docker verification passed for ' + jar)


if __name__ == '__main__':
    verify()
