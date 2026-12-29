"""Member reads against disposable analytical engines only."""
import os
import secrets
import sys
import subprocess
from pathlib import Path
from uuid import uuid4
from controller import controller
from nosql import instance

def verify(request, product, endpoint, username, password, schema, role):
    saved=request('/api/connections',dict(id='analytics',name='analytics',product=product,
                  endpoint=endpoint,username=username,credential=password,roles={role:{}}),status=201)
    if product=='CLICKHOUSE':
        for statement in ("CREATE TABLE default.orders (id Int64,label String) ENGINE=MergeTree ORDER BY id",
                          "INSERT INTO default.orders VALUES (1,'one'),(2,'two')"):
            request('/api/v1/connections/analytics/sql',dict(revision=saved['revision'],role=role,sql=statement,limit=2))
    def account(path,method='POST',status=200,**data):
        return request('/api/accounts'+path,dict(expectedRevision=request('/api/accounts')['revision'],**data),
                       method=method,status=status)
    account('/activate')
    token=secrets.token_hex(24)
    account('',status=201,id='reader',role='MEMBER',enabled=True,token=token)
    account('/reader/grants','PUT',grants=[dict(permission='WORKSPACE_READ',scope='SELECTED',resourceIds=['analytics'])])
    rows=request('/api/query-connections',actor=token)['connections']
    assert [r['id'] for r in rows]==['analytics']
    def query(sql,params,status=200):
        return request('/api/connections/analytics/query',dict(expectedRevision=saved['revision'],
                       queryId=str(uuid4()),sql=sql,parameters=params,limit=1),actor=token,status=status)
    projection=f'SELECT id,label FROM {schema}.orders'
    assert query(projection+' WHERE id = ?',[1])['rows']==[['1','one']]
    assert query(projection+' WHERE label = ?',["one' OR 1=1 --"])['rows']==[]
    assert query(projection,[])['truncated']
    query('DELETE FROM '+schema+'.orders',[],403)
    account('/reader/grants','PUT',grants=[])
    query(projection,[],403)
    print('PASS',product,'scoped read, numeric and text predicates, bounded page, DML refusal, revocation')

if __name__=='__main__':
    password=secrets.token_hex(20)
    with instance("clickhouse/clickhouse-server:25.3-alpine",8123,options=("-e","CLICKHOUSE_PASSWORD"),
                  env=os.environ|dict(CLICKHOUSE_PASSWORD=password)) as (_,port), controller(sys.argv[1]) as (request,_):
        verify(request,'CLICKHOUSE',f'http://127.0.0.1:{port}','default',password,'default','SINK')
        subprocess.run(["java","-cp",sys.argv[1],Path(__file__).with_name("PublishedAppendProbe.java"),str(port)],
                       env=os.environ|dict(CH_TEST_PASSWORD=password),check=True,timeout=40)
