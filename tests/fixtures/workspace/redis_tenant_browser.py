"""Verify the tenant admin Redis workflow in an isolated browser fixture."""
import os
from pathlib import Path
import subprocess
import sys

from controller import controller
from nosql import docker, instance

browser_test = Path(__file__).resolve().parents[2] / "ui" / "browser-redis-tenant.mjs"
with instance("redis:7.4.2-alpine", 6379) as (cid, port), controller(sys.argv[1], browser=True) as (request, _):
    request('/api/connections', dict(id='cache', name='cache', product='REDIS',
            endpoint=f'redis://127.0.0.1:{port}/0', username='', roles={'SOURCE': {}}), status=201)
    request('/api/accounts/activate', dict(expectedRevision=request('/api/accounts')['revision']))
    request.migrate()
    docker('exec', cid, 'redis-cli', 'RPUSH', 'pages', *map(str, range(165)), 'needle-final')
    subprocess.run(['node', str(browser_test), sys.argv[2], request.url], check=True,
                   env=os.environ | {'FIXTURE_TOKEN': request.testAdmin})
    assert docker('exec', cid, 'redis-cli', 'EXISTS', 'a') == '0'
    assert docker('exec', cid, 'redis-cli', 'GET', 'renamed') == 'a'
    assert int(docker('exec', cid, 'redis-cli', 'TTL', 'renamed')) > 0
    assert docker('exec', cid, 'redis-cli', 'HGET', 'hash1', 'alpha') == 'one'
    assert docker('exec', cid, 'redis-cli', 'HLEN', 'hash1') == '1'
    assert docker('exec', cid, 'redis-cli', 'SCARD', 'set1') == '1'
    assert docker('exec', cid, 'redis-cli', 'ZSCORE', 'zset1', 'first') == '2.5'
    assert docker('exec', cid, 'redis-cli', 'ZCARD', 'zset1') == '1'
    assert docker('exec', cid, 'redis-cli', 'LINDEX', 'pages', '-1') == 'added'
    print('PASS tenant Redis changes, unconfirmed deletion preserved key')
