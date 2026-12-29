"""Compare actual Chrome downloads against the local controller response."""
import json
import os
from pathlib import Path
import subprocess
import sys

from controller import controller
from nosql import docker, instance


def verify(request, product, command, result, token):
    data = dict(command=command, columns=result['columns'], rows=result['rows'])
    browser = Path(__file__).resolve().parents[2]/'ui/browser-native-export.mjs'
    subprocess.run(['node', browser, os.environ['RM_EXPORT_CHROME'], request.url, product],
                   env=os.environ | dict(FIXTURE_TOKEN=token, FIXTURE_EXPORT=json.dumps(data)),
                   check=True, timeout=90)


if __name__ == '__main__':
    jar,product = sys.argv[1:]
    assert product in ('REDIS','REDIS_STREAMS')
    with instance('redis:7.4.2-alpine',6379) as (cid,port), controller(jar,browser=True) as (request,_):
        saved=request('/api/connections',dict(id='events',name='events',product=product,
            endpoint=f'redis://127.0.0.1:{port}/0',username='',roles={'SOURCE':{}}),status=201)
        if product=='REDIS_STREAMS':
            pos=docker('exec',cid,'redis-cli','XADD','orders','*','note','never-export')
            cursor=dict(topic='orders',partition=0,position='0-0',limit=1)
            page=request('/api/v1/connections/events/messages',dict(revision=saved['revision'],cursor=cursor))['results'][0]
            assert page['rows']==[['0',pos,pos.split('-')[0],'16']]
            command=json.dumps(cursor)
        else:
            assert docker('exec',cid,'redis-cli','SET','sample','中文,"example"')=='OK'
            command='GET sample'
            page=dict(columns=['key','value'],rows=[['sample','中文,"example"']])
        request('/api/accounts/activate',dict(expectedRevision=request('/api/accounts')['revision']))
        verify(request, product, command, page, request.testAdmin)
