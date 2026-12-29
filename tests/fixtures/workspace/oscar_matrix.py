"""Use only the ephemeral Oscar fixture with a randomized administrator credential."""
import os
import secrets
from urllib.parse import urlencode
import sys
import subprocess
from pathlib import Path
import time
from controller import controller
from native_roundtrip import roundtrip
from nosql import docker,instance


def run(jar,driver,image='shentongdata/shentongdb:251217-825.2-linux64'):
    password='Grid8'+secrets.token_hex(5)
    platform=docker('image','inspect',image,'--format','{{.Architecture}}')
    opts=('--shm-size','512m','-m','5g','--platform','linux/'+platform,'-e','SHENTONG_PASSWORD')
    with instance(image,2003,options=opts,
                  env=os.environ|dict(SHENTONG_PASSWORD=password)) as (cid,port):
        # The agent starts before SQL. Wait for the database listener on port 2003.
        for _ in range(180):
            if docker('exec',cid,'cat','/proc/1/comm') == 'oscar' and any(fields[1].endswith(f':{2003:04X}') and fields[3]=='0A'
                   for fields in map(str.split,docker('exec',cid,'cat','/proc/net/tcp','/proc/net/tcp6').splitlines()) if len(fields)>3):
                break
            time.sleep(1)
        else:
            raise TimeoutError('Oscar startup')
        # Older multi-arch images require rotation through the local console.
        if 'OSCAR_FIXTURE_INITIAL_PASSWORD' in os.environ:
            result=docker('exec','-i',cid,'sh','-c',
                          """isql -d OSRDB -U SYSDBA -c "alter user SYSDBA password '$SHENTONG_PASSWORD'" """,
                          data=os.environ['OSCAR_FIXTURE_INITIAL_PASSWORD']+'\n')
            if 'ALTER USER' not in result:
                raise RuntimeError('Oscar fixture credential rotation failed')
        if "--log-catalog" in sys.argv:
            results=[]
            for query in ("SELECT version()", "SELECT * FROM SYS_CDC WHERE 1=0", "SELECT relname FROM sys_class WHERE upper(relname) LIKE '%REPL%' OR upper(relname) LIKE '%CDC%' OR upper(relname) LIKE '%LOGM%'",
                          "SELECT proname FROM sys_proc WHERE upper(proname) LIKE '%LOGICAL%' OR upper(proname) LIKE '%REPLICATION%' OR upper(proname) LIKE '%CDC%' OR upper(proname) LIKE '%LOGM%'"):
                try:
                    result=docker('exec','-i',cid,'isql','-d','OSRDB','-U','SYSDBA','-c',query,data=password+'\n')
                except subprocess.CalledProcessError as error:
                    raise RuntimeError((error.stdout+error.stderr).replace(password,'***')[:800]) from error
                results.append(result)
                print(result.replace(password,'***')[:1800])
            assert "SYS_CDC" in results[2]
            def console(sql):
                return docker('exec','-i',cid,'isql','-d','OSRDB','-U','SYSDBA','-c',sql,data=password+'\n')
            def registered():
                return console("SELECT COUNT(*) AS N FROM SYS_CDC c JOIN SYS_CLASS t "
                               "ON c.CDCSOURCEID=t.OID WHERE upper(t.RELNAME)='RM_CDC_TRIAL'")
            def expect_count(output, expected):
                if str(expected) not in (line.strip() for line in output.splitlines()):
                    raise AssertionError("unexpected Oscar count, inspect subscription permissions and table registration")
            console("CREATE TABLE RM_CDC_TRIAL(id INTEGER PRIMARY KEY,n INTEGER NOT NULL)")
            expect_count(registered(),0)
            console("INSERT INTO RM_CDC_TRIAL VALUES(1,1)")
            console("UPDATE RM_CDC_TRIAL SET n=2 WHERE id=1")
            expect_count(console("SELECT COUNT(*) FROM RM_CDC_TRIAL WHERE id=1 AND n=2"),1)
            console("DELETE FROM RM_CDC_TRIAL WHERE id=1")
            expect_count(console("SELECT COUNT(*) FROM RM_CDC_TRIAL"),0)
            expect_count(registered(),0)
            print("PASS Oscar ordinary committed insert update delete did not auto-register SYS_CDC")
            print("PASS Oscar CDC catalog, no subscription assumed")
            return
        endpoint=f'jdbc:oscar://127.0.0.1:{port}/OSRDB'
        if "--browser" in sys.argv:
            from editor_browser import verify_grid
            return verify_grid(jar, sys.argv[sys.argv.index("--browser")+1], dict(product="OSCAR", endpoint=endpoint, username="SYSDBA", credential=password), driver)
        with controller(jar,driver) as (request,_):
            saved=request('/api/connections',dict(id='grid',name='grid',product='OSCAR',
                          endpoint=endpoint,username='SYSDBA',
                          credential=password,roles={'SQL':{}}),status=201)
            def execute(sql,role='SQL',**extra):
                return request('/api/v1/connections/grid/sql',dict(role=role,revision=saved['revision'],
                               sql=sql,limit=10,**extra))['results'][0]
            execute('CREATE TABLE rm_grid(id bigint PRIMARY KEY, n decimal(20,2))')
            execute('INSERT INTO rm_grid VALUES(1,1.00)')
            execute('INSERT INTO rm_grid VALUES(2,9007199254740993.23)')
            for selection in ({},dict(database='OSRDB')):
                result=execute('SELECT id,n FROM rm_grid ORDER BY id LIMIT 1 OFFSET 1',**selection)
                assert result['rows']==[['2','9007199254740993.23']]
            execute('UPDATE rm_grid SET n=3.25 WHERE id=1')
            execute('DELETE FROM rm_grid WHERE id=2')
            assert execute('SELECT id,n FROM rm_grid')['rows']==[['1','3.25']]
            sync=request('/api/connections',dict(id='sync',name='sync',product='OSCAR',
                         endpoint=endpoint,username='SYSDBA',credential=password,
                         roles={'SOURCE':{},'SINK':{}}),status=201)
            import cancel_live
            if cancel_live.selected('OSCAR'):
                return cancel_live.exercise(request,'OSCAR',sync['revision'],'sync')
            execute("CREATE TABLE rm_conditional(id BIGINT PRIMARY KEY, n DECIMAL(20,2))")
            execute("INSERT INTO rm_conditional VALUES(1,1.00)")
            execute("INSERT INTO rm_conditional VALUES(2,9007199254740993.23)")
            roundtrip(request,"/api/v1/connections/sync",sync["revision"],"OSRDB","rm_conditional")
            for role in ('SOURCE','SINK'):
                scope=dict(role=role,revision=sync['revision'])
                catalog=request('/api/v1/connections/sync/catalog?'+urlencode(scope))['items'][0]['name']
                assert catalog=='OSRDB'
                result=request('/api/v1/connections/sync/sql',scope|dict(database=catalog,limit=10,
                               sql='SELECT id,n FROM rm_grid'))
                assert result['results'][0]['rows']==[['1','3.25']]
            from grid_http import exercise,review_and_read_only
            execute("CREATE TABLE grid_rows(id INTEGER PRIMARY KEY, n INTEGER NOT NULL)")
            for i in (1,2):
                execute(f"INSERT INTO grid_rows VALUES({i},{i})")
            exercise(request,"/api/v1/connections/sync",sync["revision"],"OSRDB","SYSDBA",
                     lambda sql:[r[0] for r in execute(sql)["rows"]])
            execute("DELETE FROM grid_rows")
            review_and_read_only(request,"/api/v1/connections/sync",sync["revision"],"OSRDB","sysdba.grid_rows",None)
            print('PASS Oscar grid preview, mixed commit, rollback, independent approval and readback')
            print('PASS Oscar native SQL CRUD, SQL/source/sink roles, saved and explicit database, decimal pagination')


        subprocess.run(["java","-cp",os.pathsep.join([jar,driver]),str(Path(__file__).with_name("JdbcConflictProbe.java")),
                        "OSCAR",str(port)],check=True,timeout=90,env=os.environ|dict(FIXTURE_PASSWORD=password))
        for probe in ('JdbcTableProbe.java','OutboxProbe.java','JdbcDeliveryProbe.java'):
            subprocess.run(['java','-cp',os.pathsep.join([jar,driver]),str(Path(__file__).with_name(probe)),
                            'OSCAR',endpoint,'SYSDBA'],check=True,timeout=100,
                           env=os.environ|dict(OUTBOX_PASSWORD=password))


if __name__=='__main__':
    if sys.argv[1:]==["--log-catalog"]:
        run(None,None)
    else:
        run(*(sys.argv[1:3] if "--browser" in sys.argv else sys.argv[1:]))
