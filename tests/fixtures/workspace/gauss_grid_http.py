"""Opt-in, caller-supplied controller. Use only in an authorized test schema."""
import json
import re
import uuid
from urllib.parse import urlencode
from grid_http import exercise


def verify(call, api, scope, schema):
    if not re.fullmatch(r'[a-z_][a-z0-9_]{0,62}', schema) or scope['role'] != 'SOURCE':
        raise ValueError('Invalid test scope')

    def sql(query):
        return call(api+'/sql', scope | dict(sql=query, limit=10))['results'][0]

    if sql('SELECT current_database()')['rows'] != [[scope['database']]]:
        raise RuntimeError('Unexpected database')
    for shape in ('id bigint primary key, n integer',
                  'id bigint primary key, n nvarchar2(60), payload jsonb',
                  'id bigint primary key, n varchar(60) unique, note varchar(60)'):
        name = 'rm_ws_probe_'+uuid.uuid4().hex[:16]
        table = schema+'.'+name
        print('fixture',table,shape,flush=True)
        sql('CREATE TABLE '+table+' ('+shape+') DISTRIBUTE BY HASH (id)')
        try:
            select = 'SELECT * FROM '+table
            page = sql(select)
            assert page['rows']==[] and 'references' in page, page.get('origin',{}).get('denial')
            assert 'identity' not in page['origin']
            if 'integer' in shape:
                sql('INSERT INTO '+table+' VALUES (1,5),(2,6)')
                exercise(call,api,scope['revision'],scope['database'],schema,
                         lambda q:[row[0] for row in sql(q)['rows']],name=name)
                stale = sql(select)
                index = [row[0] for row in stale['rows']].index('1')
                change = dict(action='UPDATE',row=stale['references']['rows'][index],
                              fields=[dict(ordinal=1,value='9')])
                plan = call(api+'/sql/preview',scope | dict(result=stale['references']['result'],changes=[change]))
                sql('UPDATE '+table+' SET n=8 WHERE id=1')
                receipt = call(api+'/sql/submit?'+urlencode(scope),dict(planId=plan['planId'],
                               version=plan['version'],action='DIRECT',reason='isolated conflicting writer'))
                assert receipt['state']=='ROLLED_BACK', receipt.get('code')
                assert sql('SELECT n FROM '+table+' WHERE id=1')['rows']==[['8']]
                print('PASS stale update did not overwrite concurrent value',flush=True)
            else:
                special_types(call,api,scope,page,lambda:sql(select),'unique' in shape)
            print('PASS',shape,flush=True)
        finally:
            sql('DROP TABLE '+table)
            check = ("SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n "
                     "ON n.oid=c.relnamespace WHERE n.nspname='"+schema+"' AND c.relname='"+name+"'")
            assert sql(check)['rows']==[['0']]
            print('removed',name,flush=True)


def special_types(call,api,scope,page,reload_page,unique):
    def save(change):
        plan=call(api+'/sql/preview',scope | dict(result=page['references']['result'],changes=[change]))
        assert 'DIRECT' in plan['availableActions']
        receipt=call(api+'/sql/submit?'+urlencode(scope),dict(planId=plan['planId'],version=plan['version'],
                     action='DIRECT',reason='isolated type check'))
        assert receipt['state']=='COMMITTED',receipt.get('code')
        return reload_page()

    if unique:
        column=page['origin']['columns'][1]
        assert column['insertOnly'] and not column['writable']
    data=['1','测试值','原值' if unique else '{"a":1234567890123456789}']
    page=save(dict(action='INSERT',temporaryId='new-1',fields=[dict(ordinal=i,value=v) for i,v in enumerate(data)]))
    assert page['rows'][0][1]=='测试值'
    if not unique:
        assert json.loads(page['rows'][0][2])==json.loads(data[2])
    index=2 if unique else 1
    page=save(dict(action='UPDATE',row=page['references']['rows'][0],fields=[dict(ordinal=index,value='已改')]))
    assert page['rows'][0][index]=='已改'
    if unique:
        assert page['rows'][0][1]=='测试值'
    page=save(dict(action='DELETE',row=page['references']['rows'][0],fields=[]))
    assert not page['rows']


def text_array(call,api,scope,schema):
    """Exercise explicit array literals without touching existing rows or tables."""
    if not re.fullmatch(r'[a-z_][a-z0-9_]{0,62}',schema) or scope['role']!='SOURCE':
        raise ValueError('Invalid test scope')

    def sql(statement):
        return call(api+'/sql',scope | dict(sql=statement,limit=10))['results'][0]

    if sql('SELECT current_database()')['rows']!=[[scope['database']]]:
        raise RuntimeError('Unexpected database')
    name='rm_ws_array_'+uuid.uuid4().hex[:16]
    table=schema+'.'+name
    select='SELECT * FROM '+table
    print('fixture',table,flush=True)
    sql('CREATE TABLE '+table+' (id bigint primary key, tags text[]) DISTRIBUTE BY HASH (id)')
    try:
        page=sql(select)
        assert 'references' in page,page.get('origin',{}).get('denial')
        for action,value in [('INSERT','{"a,b",NULL,"NULL",中文}'),('UPDATE','{}'),('DELETE',None)]:
            fields=[] if value is None else [dict(ordinal=1,value=value)]
            change=dict(action=action,fields=fields)
            if action=='INSERT':
                fields.insert(0,dict(ordinal=0,value='1'))
                change['temporaryId']='new-1'
            else:
                change['row']=page['references']['rows'][0]
            plan=call(api+'/sql/preview',scope | dict(result=page['references']['result'],changes=[change]))
            assert 'DIRECT' in plan['availableActions']
            receipt=call(api+'/sql/submit?'+urlencode(scope),dict(planId=plan['planId'],version=plan['version'],
                         action='DIRECT',reason='isolated text array round trip'))
            assert receipt['state']=='COMMITTED',receipt.get('code')
            page=sql(select)
            assert page['rows']==([] if value is None else [['1',value]]),action
            print('PASS',action,flush=True)
    finally:
        sql('DROP TABLE '+table)
        assert sql("SELECT count(*) FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid "
                   "WHERE n.nspname='"+schema+"' AND c.relname='"+name+"'")['rows']==[['0']]
        print('removed',name,flush=True)


def cross_dn(call,api,scope,schema):
    """Use two observed DNs. Do not infer the location of a row from its key."""
    if not re.fullmatch(r'[a-z_][a-z0-9_]{0,62}',schema) or scope['role']!='SOURCE':
        raise ValueError('Invalid test scope')

    def sql(statement):
        return call(api+'/sql',scope | dict(sql=statement,limit=32))['results'][0]

    if sql('SELECT current_database()')['rows']!=[[scope['database']]]:
        raise RuntimeError('Unexpected database')
    name='rm_ws_dn_'+uuid.uuid4().hex[:16]
    table=schema+'.'+name
    print('fixture',table,flush=True)
    sql('CREATE TABLE '+table+' (id bigint primary key,n bigint) DISTRIBUTE BY HASH (id)')
    try:
        sql('INSERT INTO '+table+' VALUES '+','.join(f'({i},0)' for i in range(1,25)))
        locations={node:key for key,node in sql('SELECT id,xc_node_id FROM '+table)['rows'] if node}
        assert len(locations)>=2, 'Need at least two distinct DNs'
        keys=list(locations.values())[:2]
        print('Observed DN count',len(locations),flush=True)
        def values():
            return dict(sql('SELECT id,n FROM '+table)['rows'])
        def preview(n):
            result=sql('SELECT * FROM '+table)
            refs=result['references']
            handles={r[0]:h for r,h in zip(result['rows'],refs['rows'])}
            changes=[dict(action='UPDATE',row=handles[k],fields=[dict(ordinal=1,value=n)]) for k in keys]
            return call(api+'/sql/preview',scope|dict(result=refs['result'],changes=changes))
        def execute(plan):
            return call(api+'/sql/submit?'+urlencode(scope),dict(planId=plan['planId'],version=plan['version'],
                        action='DIRECT',reason='isolated distributed grid transaction'))
        initial=values()
        plan=preview('1')
        assert values()==initial
        receipt=execute(plan)
        assert receipt['state']=='COMMITTED' and receipt['affectedRows']==2,receipt.get('code')
        expected=initial|dict.fromkeys(keys,'1')
        assert values()==expected
        print('PASS cross-DN commit and unchanged preview',flush=True)
        plan=preview('2')
        assert keys[1].isdigit()
        sql('UPDATE '+table+' SET n=3 WHERE id='+keys[1])
        receipt=execute(plan)
        assert receipt['state']=='ROLLED_BACK',receipt.get('code')
        assert values()==expected|{keys[1]:'3'}
        print('PASS cross-DN conflict rollback',flush=True)
    finally:
        sql('DROP TABLE '+table)
        assert sql("SELECT count(*) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace=n.oid "
                   "WHERE n.nspname='"+schema+"' AND c.relname='"+name+"'")['rows']==[['0']]
        print('removed',name,flush=True)
