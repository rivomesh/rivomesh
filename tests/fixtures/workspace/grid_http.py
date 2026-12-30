"""Run only against the caller's freshly created, isolated grid fixture."""
from urllib.parse import urlencode

def exercise(request, api, revision, database, schema, read, *, name='grid_rows'):
    scope = dict(revision=revision, role='SOURCE', database=database)
    table = schema + '.' + name
    def page():
        result = request(api+'/sql', scope | dict(sql='SELECT id,n FROM '+table,limit=10))['results'][0]
        assert 'references' in result, result.get('origin')
        assert "DIRECT" in result["references"]["routeHints"]
        return result
    def save(result, changes):
        plan = request(api+'/sql/preview',scope | dict(result=result['references']['result'],changes=changes))
        assert 'DIRECT' in plan['availableActions']
        return request(api+'/sql/submit?'+urlencode(scope),dict(planId=plan['planId'],version=plan['version'],
                      action='DIRECT',reason='isolated grid'))
    result = page()
    def ref(key):
        return result['references']['rows'][[r[0] for r in result['rows']].index(str(key))]
    changes = [dict(action='INSERT',temporaryId='new-1',fields=[dict(ordinal=0,value='3'),dict(ordinal=1,value='5')]),
               dict(action='UPDATE',row=ref(1),fields=[dict(ordinal=1,value='7')]),
               dict(action='DELETE',row=ref(2),fields=[])]
    receipt=save(result,changes)
    assert receipt['state']=='COMMITTED' and receipt['affectedRows']==3,receipt.get('code')
    assert read('SELECT n FROM '+table+' ORDER BY id')==['7','5']
    result=page()
    receipt=save(result,[dict(action='DELETE',row=ref(1),fields=[]),changes[0]])
    assert receipt['state']=='ROLLED_BACK',receipt.get('code')
    assert read('SELECT n FROM '+table+' ORDER BY id')==['7','5']


def empty_grid(request, api, revision, database, table):
    """The same empty table must support inserts on either side of a task."""
    for role in ('SOURCE','SINK'):
        scope = dict(revision=revision, role=role, database=database)
        for selected in ({}, {'database': database}):
            query = dict(revision=revision, role=role, sql='SELECT * FROM '+table, limit=10, **selected)
            page = request(api+'/sql',query)['results'][0]
            assert page['rows']==[] and 'references' in page, (role, selected, page.get('origin'))
        def save(page, change):
            plan=request(api+'/sql/preview', scope | dict(result=page['references']['result'], changes=[change]))
            assert 'DIRECT' in plan['availableActions'], (role, plan.get('code'))
            receipt=request(api+'/sql/submit?'+urlencode(scope),dict(planId=plan['planId'],version=plan['version'],
                            action='DIRECT',reason='isolated empty table'))
            assert receipt['state']=='COMMITTED' and receipt['affectedRows']==1, receipt.get('code')
        save(page,dict(action='INSERT',temporaryId='new-1',fields=[dict(ordinal=0,value='1'),dict(ordinal=1,value='2')]))
        page=request(api+'/sql',query)['results'][0]
        assert page['rows']==[['1','2']]
        save(page,dict(action='DELETE',row=page['references']['rows'][0],fields=[]))
        assert request(api+'/sql',query)['results'][0]['rows']==[]
    print('PASS source and sink, default and explicit database, empty grid insert and delete')


def review_and_read_only(request, api, revision, database, table, readonly, *, member_table=None):
    """Verify approval with an empty table and exercise a separate SELECT-only database account."""
    import secrets
    scope=dict(revision=revision,role='SOURCE',database=database)
    statement='SELECT * FROM '+table
    def accounts(path,body,method='POST',status=200):
        expected=request('/api/accounts')['revision']
        return request('/api/accounts'+path,body|dict(expectedRevision=expected),method=method,status=status)
    accounts('/activate',{})
    reviewer=secrets.token_hex(24)
    accounts('',dict(id='grid-reviewer',role='MEMBER',enabled=True,token=reviewer),status=201)
    accounts('/grid-reviewer/grants',dict(grants=[dict(permission='WORKSPACE_WRITE_APPROVE',
             scope='ALL',resourceIds=[])]),method='PUT')
    def page():
        return request(api+'/sql',scope|dict(sql=statement,limit=10))['results'][0]
    def change(result):
        return dict(result=result['references']['result'],changes=[dict(action='INSERT',temporaryId='new-1',
                    fields=[dict(ordinal=0,value='8'),dict(ordinal=1,value='9')])])
    empty=page()
    assert not empty['rows']
    plan=request(api+'/sql/preview',scope|change(empty))
    assert 'SUBMIT' in plan['availableActions']
    proposal=request(api+'/sql/submit?'+urlencode(scope),dict(planId=plan['planId'],version=plan['version'],
                     action='SUBMIT',reason='isolated approval'))
    path=api+'/write-intents/'+proposal['id']
    decision=dict(expectedVersion=proposal['version'],action='APPROVE')
    assert request(path,decision,status=409)['code']=='WORKSPACE_WRITE_DISTINCT_REVIEWER_REQUIRED'
    approved=request(path,decision,actor=reviewer)
    assert approved['state']=='APPROVED' and not page()['rows']
    execute_approved(request,path,approved,lambda:page()['rows'],[],[['8','9']])
    connection=api.rsplit('/',1)[-1]
    saved=dict(revision=revision)
    if readonly is not None:
        connection='read-only-grid'
        saved=request('/api/connections',readonly|dict(id='read-only-grid',name='read-only-grid',
                      roles={'SOURCE':{'database':database},'SINK':{}}),status=201)
        base='/api/v1/connections/read-only-grid/sql'
        for role in ('SOURCE','SINK'):
            selected=dict(role=role,revision=saved['revision'])
            for extra in ({},dict(database=database)):
                result=request(base,selected|extra|dict(sql=statement,limit=10))['results'][0]
                assert result['rows']==[['8','9']]
                if result.get('references'):
                    preview=request(base+'/preview',selected|dict(database=database)|change(result))
                    assert not preview['availableActions']
        print('PASS independent approval, initiator execution and SELECT-only source and sink')
    # Grant only the SELECT-only connection, never the companion editor login.
    from uuid import uuid4
    reader=secrets.token_hex(24)
    accounts('',dict(id='grid-reader',role='MEMBER',enabled=True,token=reader),status=201)
    accounts('/grid-reader/grants',dict(grants=[dict(permission='WORKSPACE_READ',scope='SELECTED',
             resourceIds=[connection])]),method='PUT')
    directory=request('/api/query-connections',actor=reader)['connections']
    assert [c['id'] for c in directory]==[connection]
    qualified=member_table or table.replace('[','').replace(']','')
    def bounded(sql,status=200):
        return request(f'/api/connections/{connection}/query',dict(expectedRevision=saved['revision'],
                       queryId=str(uuid4()),sql=sql,parameters=[],limit=10),actor=reader,status=status)
    assert bounded('SELECT id,n FROM '+qualified)['rows']==[['8','9']]
    bounded('DELETE FROM '+qualified,403)
    request(api+'/sql',scope|dict(sql=statement,limit=10),actor=reader,status=403)
    print('PASS restricted member query, DML rejection and ungranted native endpoint')


def check_reviewed_rows(request,api,revision,database,execute):
    scope=dict(role="SOURCE",revision=revision,database=database)
    table="business.grid_text"
    execute(f"CREATE TABLE {table}(id bigint PRIMARY KEY, note varchar(60))")
    execute(f"INSERT INTO {table} VALUES(1,NULL)")
    def page():
        return request(api+"/sql",scope|dict(sql=f"SELECT * FROM {table}",limit=10))["results"][0]
    def submit(value,intervene=None):
        current=page()
        assert "references" in current,current.get("origin")
        refs=current["references"]
        change=dict(action="UPDATE",row=refs["rows"][0],fields=[dict(ordinal=1,value=value)])
        plan=request(api+"/sql/preview",scope|dict(result=refs["result"],changes=[change]))
        if intervene:
            execute(intervene)
        return request(api+"/sql/submit?"+urlencode(scope),dict(planId=plan["planId"],version=plan["version"],
                       action="DIRECT",reason="isolated before image check"))
    receipt=submit("中文")
    assert receipt["state"]=="COMMITTED",receipt.get("code")
    assert page()["rows"]==[["1","中文"]]
    receipt=submit("stale",f"UPDATE {table} SET note='other' WHERE id=1")
    assert receipt["state"]=="ROLLED_BACK",receipt.get("code")
    receipt=submit("stale",f"CREATE UNIQUE INDEX grid_extra ON {table}(note)")
    assert receipt["state"]=="ROLLED_BACK",receipt.get("code")
    result=page()
    assert result["rows"]==[["1","other"]] and not result.get("references")
    print("PASS NULL, Unicode, stale row and changed index refusal")


def execute_approved(request,path,approved,read,before,after):
    """Verify both sides of initiator execution across optional hard stops."""
    import os
    recovery=os.environ.get('RM_GRID_RECOVERY')=='1'
    if recovery:
        request.restart(crash=True)
        assert read()==before, 'approved intent executed before initiator confirmation'
    receipt=request(path,dict(expectedVersion=approved['version'],action='EXECUTE'))
    assert receipt['state'] == 'COMMITTED', ('approved execution', receipt['state'], receipt.get('code'))
    assert read() == after, 'approved execution committed but the row did not match'
    if recovery:
        request.restart(crash=True)
        assert read()==after and request(path)['state']=='COMMITTED'
        print('PASS grid crash after approval and after commit, initiator execution and durable readback')
    return receipt
