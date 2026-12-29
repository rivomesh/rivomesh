"""Run only in the temporary DM / GBase fixtures, before the container is removed."""
import os
import sys
from controller import controller
from grid_http import review_and_read_only

jar,driver,product,endpoint=sys.argv[1:]
assert product in ('DM','GBASE_8S') and '://127.0.0.1:' in endpoint
dm=product=='DM'
user,database=('SYSDBA','DAMENG') if dm else ('gbasedbt','rm_delivery')
with controller(jar,driver) as (request,_):
    saved=request('/api/connections',dict(id='sync',name='sync',product=product,
                  endpoint=endpoint,username=user,credential=os.environ['OUTBOX_PASSWORD'],
                  roles={'SOURCE':{},'SINK':{}}),status=201)
    api='/api/v1/connections/sync'
    def execute(sql):
        return request(api+'/sql',dict(role='SOURCE',revision=saved['revision'],sql=sql,limit=10))
    execute('CREATE TABLE ws_approval(id INTEGER PRIMARY KEY,n INTEGER NOT NULL)')
    try:
        relation=user.lower()+'.ws_approval'
        review_and_read_only(request,api,saved['revision'],database,
                             relation if dm else 'ws_approval',None,member_table=relation)
        print('PASS',product,'separate reviewer and initiator execution')
    finally:
        execute('DROP TABLE ws_approval')
