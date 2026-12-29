"""Disposable MongoDB document workflow, including a separate applicant and reviewer."""
from pathlib import Path
import json
import os
import secrets
import subprocess
import sys
import time
from controller import controller
from nosql import instance,docker


def main(jar,chrome):
    env=os.environ|dict(MONGO_INITDB_ROOT_USERNAME='fixture',MONGO_INITDB_ROOT_PASSWORD=secrets.token_hex(24))
    with instance('mongo:8.0',27017,options=('-e','MONGO_INITDB_ROOT_USERNAME','-e','MONGO_INITDB_ROOT_PASSWORD'),env=env) as (cid,port), controller(jar,browser=True) as (request,_):
        def mongo(code):
            return docker('exec','-i',cid,'sh','-c','exec mongosh --quiet -u fixture -p "$MONGO_INITDB_ROOT_PASSWORD" --authenticationDatabase admin grid --file /dev/stdin',data=code)
        for _ in range(60):
            try:
                if mongo("print(db.adminCommand({getCmdLineOpts:1}).argv.includes('--auth'))")=='true':
                    break
            except subprocess.CalledProcessError:
                pass
            time.sleep(1)
        else:
            raise ValueError('Mongo not ready')
        password=secrets.token_hex(24)
        mongo('db.createCollection("orders");db.createUser({user:"writer",pwd:"'+password+'",roles:["readWrite"]})')
        row=request('/api/connections',dict(id='docs',name='docs',product='MONGODB',username='writer',
                    credential=password,endpoint=f'mongodb://127.0.0.1:{port}/grid?directConnection=true',roles={'SOURCE':{}}),status=201)
        def account(path,**params):
            request('/api/accounts'+path,dict(expectedRevision=request('/api/accounts')['revision'],**params),
                    method='PUT' if path.endswith('/grants') else 'POST',status=201 if not path else 200)
        account('/activate')
        tokens={}
        for role in ('reader','submit','approve','direct'):
            tokens[role]=secrets.token_hex(24)
            account('',id=role,role='MEMBER',enabled=True,token=tokens[role])
            permissions=[] if role=='approve' else ['WORKSPACE_READ']
            if role!='reader':
                permissions.append('WORKSPACE_WRITE_'+role.upper())
            account('/'+role+'/grants',grants=[dict(permission=p,scope='SELECTED',resourceIds=['docs']) for p in permissions])
        def grant(role):
            return request('/api/query-connections',actor=tokens[role])['connections'][0]['nativeRead']
        def plan(role,resource,old,new,status=200):
            auth=grant(role)
            assert bool(auth.get('replacementPreview'))==(role!='reader'),auth
            return request('/api/connections/docs/query/replacement-preview',
                dict(revision=row['revision'],accessVersion=auth['version'],resource=resource,original=old,replacement=new),
                tokens[role],status).get('id')
        def act(role,ticket,verb,state):
            result=request('/api/v1/connections/docs/write-scalar',dict(operation=verb,id=ticket),tokens[role])
            assert result['state']==state,result['state']
        def read(key):
            response=request('/api/connections/docs/query/native',dict(revision=row['revision'],accessVersion=grant('reader')['version'],
                query=json.dumps(dict(operation='document',collection='orders',id=key))),tokens['reader'])
            return response['results'][0]['rows'][0][0]
        oid='64123456789abcdef0123456'
        resource='orders/'+oid
        first=json.dumps(dict(_id={'$oid':oid},version={'$numberLong':'1'},note='before'))
        plan('reader',resource,'',first,403)
        for invalid in (
                first.replace('"1"','"2"'),
                first.replace('$numberLong','$numberInt'),
                first.replace(oid,'64123456789abcdef0123457'),
                first[:-1]+',"note":"duplicate"}',
                first+' {}',
                first[:-1]+',"$where":"unsupported"}'):
            plan('direct',resource,'',invalid,400)
        plan('direct','system.users/'+oid,'',first,400)
        assert mongo('print(db.orders.countDocuments({}))')=='0'
        print('PASS invalid version, identity, duplicate, trailing JSON and restricted collection rejected',flush=True)
        act('direct',plan('direct',resource,'',first),'DIRECT','APPLIED')
        original=read(oid)
        assert json.loads(original)==json.loads(first)
        stale=plan('direct',resource,original,'')
        replacement=json.dumps(json.loads(original)|dict(version={'$numberLong':'2'},note='after'))
        ticket=plan('submit',resource,original,replacement)
        act('submit',ticket,'SUBMIT','PROPOSED')
        act('approve',ticket,'APPROVE','APPROVED')
        assert read(oid)==original
        act('submit',ticket,'EXECUTE','APPLIED')
        act('direct',stale,'DIRECT','REJECTED')
        updated=read(oid)
        assert json.loads(updated)==json.loads(replacement)
        act('direct',plan('direct',resource,updated,''),'DIRECT','APPLIED')
        assert mongo('print(db.orders.countDocuments({}))')=='0'
        print('PASS ObjectId create, submit, approval, execute, stale deletion rejection, direct delete',flush=True)
        script=Path(__file__).resolve().parents[2]/'ui'/'browser-native-live.mjs'
        subprocess.run(['node',script,chrome,request.url],check=True,timeout=90,
            env=os.environ|dict(FIXTURE_TOKEN=tokens['direct'],FIXTURE_DECISION='DOCUMENT'))
        assert mongo('print(db.orders.countDocuments({_id:NumberInt(123),version:NumberLong("1")}))')=='1'
        old=read('123')
        pending=plan('direct','orders/123',old,'')
        mongo('db.orders.updateOne({_id:123},{$set:{note:"outside"}})')
        act('direct',pending,'DIRECT','REJECTED')
        assert json.loads(read('123'))['note']=='outside'
        print('PASS external edit with unchanged version rejected')
        pending=plan('direct','orders/123',read('123'),'')
        mongo('db.orders.drop();db.orders.insertOne({_id:NumberInt(123),version:NumberLong("1"),note:"outside"})')
        act('direct',pending,'DIRECT','REJECTED')
        assert mongo('print(db.orders.countDocuments({}))')=='1'
        print('PASS collection identity change rejected')


if __name__=='__main__':
    main(*sys.argv[1:])
