"""Disposable PostgreSQL / openGauss grid acceptance with distinct SQL logins."""
import os
import secrets
import subprocess
import sys
import time
from controller import controller
from grid_http import empty_grid, exercise, review_and_read_only
from nosql import docker, instance


def delivery_guard(request, port, reader):
    """Hold a real PostgreSQL result row until visibility or authorization changes."""
    from concurrent.futures import ThreadPoolExecutor
    from pg_commit_fault import Relay
    from uuid import uuid4
    import socketserver
    import threading

    with socketserver.ThreadingTCPServer(('127.0.0.1', 0), Relay) as server:
        server.daemon_threads = True
        server.port, server.cut = port, b'never'
        server.row_seen, server.resume = threading.Event(), threading.Event()
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            saved = request('/api/connections', dict(id='delivery', name='delivery', product='POSTGRESQL',
                endpoint=f'jdbc:postgresql://127.0.0.1:{server.server_address[1]}/grid?sslmode=disable',
                username='grid_reader', credential=reader, roles={'SOURCE':{'database':'grid'},'SINK':{}}), status=201)
            token = secrets.token_hex(24)
            def grants(items):
                request('/api/accounts/delivery-reader/grants', dict(grants=items,
                        expectedRevision=request('/api/accounts')['revision']), method='PUT')
            request('/api/accounts',dict(id='delivery-reader',role='MEMBER',token=token,enabled=True,
                    expectedRevision=request('/api/accounts')['revision']),status=201)
            grants([dict(permission='WORKSPACE_READ',scope='ALL',resourceIds=[])])
            base = '/api/connections/delivery'
            statement = 'SELECT id,n FROM business.empty_rows'
            def bounded(status):
                return request(base+'/query',dict(expectedRevision=saved['revision'],queryId=str(uuid4()),
                        sql=statement,parameters=[],limit=10),actor=token,status=status)
            assert bounded(200)['rows']==[['8','9']]
            profile=request(base+'/query-profile?revision='+saved['revision'],actor=token)['profile']
            history=base+'/query/history?revision='+saved['revision']+'&profileRevision='+profile['profileRevision']
            assert request(history,actor=token)['entries']
            assert not request(history+'&database=other',actor=token)['entries']
            for role in ('SOURCE','SINK','MEMBER'):
                body = dict(role=role,revision=saved['revision'],database='grid',limit=10,sql=statement)
                server.row_seen.clear()
                server.resume.clear()
                server.pause_row=True
                with ThreadPoolExecutor(max_workers=1) as pool:
                    try:
                        pending = (pool.submit(bounded,403) if role=='MEMBER' else
                                   pool.submit(request,'/api/v1/connections/delivery/sql',body,status=403))
                        assert server.row_seen.wait(5), role
                        if role=='MEMBER':
                            grants([])
                        else:
                            for action in ('archive','restore'):
                                row=request(base+'/'+action,dict(expectedRevision=saved['revision']))
                                assert row['revision']==saved['revision']
                    finally:
                        server.pause_row=False
                        server.resume.set()
                    rejected=pending.result()
                    assert 'results' not in rejected and 'rows' not in rejected
                if role=='MEMBER':
                    bounded(403)
                    request(history,actor=token,status=403)
                else:
                    assert request('/api/v1/connections/delivery/sql',body)['results'][0]['rows']==[['8','9']]
            print('PASS archive/restore on both roles and ALL member revocation during PostgreSQL reads')
        finally:
            server.shutdown()


def stale_structure(request, api, revision, sql):
    from urllib.parse import urlencode
    scope = dict(role="SOURCE", revision=revision, database="grid")
    sql("CREATE FUNCTION business.pass_row() RETURNS trigger AS 'BEGIN RETURN NEW; END;' LANGUAGE plpgsql")
    for create, drop in [
        ("CREATE UNIQUE INDEX other_key ON business.grid_rows(n)", "DROP INDEX business.other_key"),
        ("CREATE TRIGGER row_hook BEFORE UPDATE ON business.grid_rows FOR EACH ROW "
         "EXECUTE PROCEDURE business.pass_row()", "DROP TRIGGER row_hook ON business.grid_rows"),
    ]:
        page = request(api+"/sql",scope | dict(sql='SELECT id,n FROM business.grid_rows ORDER BY "id" DESC, n ASC LIMIT 10',limit=10))["results"][0]
        refs = page["references"]
        change = dict(action="UPDATE", row=refs["rows"][0],fields=[dict(ordinal=1,value="98")])
        plan = request(api+"/sql/preview",scope | dict(result=refs["result"],changes=[change]))
        assert "DIRECT" in plan["availableActions"]
        sql(create)
        try:
            receipt = request(api+"/sql/submit?"+urlencode(scope),dict(planId=plan["planId"],version=plan["version"],
                              action="DIRECT",reason="stale structure"))
            assert receipt["state"]=="ROLLED_BACK", receipt.get("code")
            assert sql("SELECT n FROM business.grid_rows ORDER BY id")==["7","5"]
        finally:
            sql(drop)
    print("PASS index and trigger added after preview reject stale updates")


def pressure(request,api,revision,sql,cid):
    """A disposable logical slot must not be acquired or acknowledged by workspace readers."""
    from concurrent.futures import ThreadPoolExecutor
    sql("SELECT * FROM pg_create_logical_replication_slot('fixture_slot','pgoutput')")
    sql("CREATE TABLE fixture_checkpoint(id int PRIMARY KEY, seq bigint); INSERT INTO fixture_checkpoint VALUES(1,0)")
    sql("SELECT * FROM pg_create_logical_replication_slot('fixture_reader','test_decoding')")
    docker("exec","-d",cid,"pg_recvlogical","-U","postgres","-d","grid","-S","fixture_reader",
           "--start","--no-loop","-s","1","-f","/tmp/fixture-cdc")
    def owner():
        return sql("SELECT active_pid FROM pg_replication_slots WHERE slot_name='fixture_reader' AND active")
    for _ in range(25):
        if owner(): break
        time.sleep(.1)
    reader=owner()
    assert len(reader)==1
    def slot():
        return sql("SELECT active,confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='fixture_slot'")
    def advance(expected):
        start=time.monotonic()
        assert sql("UPDATE fixture_checkpoint SET seq=seq+1 WHERE id=1 RETURNING seq")==[str(expected)]
        for _ in range(30):
            data=docker("exec",cid,"cat","/tmp/fixture-cdc")
            if f"seq[bigint]:{expected}" in data: break
            time.sleep(.05)
        else: raise AssertionError("CDC checkpoint did not arrive")
        elapsed=round((time.monotonic()-start)*1000)
        assert owner()==reader
        return elapsed
    def connections():
        return int(sql("SELECT count(*) FROM pg_stat_activity WHERE usename='grid_editor'")[0])
    before=slot()
    assert len(before)==1 and before[0].startswith("f|")
    times=[advance(1)]
    def hold(token):
        return request(api+"/sql",dict(revision=revision,role="SOURCE",database="grid",executionId=token,
                       sql="SELECT pg_sleep(8)",limit=1),status=422)
    assert connections()==0
    tokens=[secrets.token_hex(12) for _ in range(2)]
    with ThreadPoolExecutor(2) as pool:
        jobs=[pool.submit(hold,t) for t in tokens]
        for _ in range(25):
            if connections()==2: break
            time.sleep(.1)
        assert connections()==2 and slot()==before
        times.append(advance(2))
        for token in tokens:
            assert request(api+"/sql/cancel",dict(executionId=token))["requested"]
        for job in jobs:
            assert job.result(timeout=4)["code"]=="SQL_WORKSPACE_CANCELLED"
    times.append(advance(3))
    assert connections()==0 and slot()==before
    sql("SELECT pg_drop_replication_slot('fixture_slot')")
    print("PASS slot unchanged, SQL connections 0/2/0, same active CDC reader, checkpoint delivery ms",times)


def matrix(jar, product):
    og = product == "OPENGAUSS"
    image = "opengauss/opengauss-server:latest" if og else "postgres:17"
    owner, editor, reader = ("Ri8!" + secrets.token_hex(14) for _ in range(3))
    settings = (dict(GS_PASSWORD=owner, GS_DB="compat_a", GS_HOST_AUTH_METHOD="sha256",
                     OTHER_PG_CONF="password_encryption_type = 2") if og else dict(POSTGRES_PASSWORD=owner))
    options = [arg for key in settings for arg in ("-e", key)]
    if og:
        options.extend(["-m", "2600m", "--shm-size", "512m"])
    command=[] if og else ["-c","wal_level=logical"]
    with instance(image, 5432, *command, options=options, env=os.environ | settings) as (cid, port):
        def sql(query, database="grid"):
            command = (["su","-","omm","-c",f"gsql -X -q -A -t -v ON_ERROR_STOP=1 -d {database}"] if og else
                       ["psql","-XqAt","-v","ON_ERROR_STOP=1","-U","postgres","-d",database])
            return docker("exec","-i",cid,*command,data=query+";").splitlines()

        bootstrap = "compat_a" if og else "postgres"
        for _ in range(150):
            try:
                if docker("exec",cid,"cat","/proc/1/comm") == ("gaussdb" if og else "postgres"):
                    print(sql("SELECT substring(version(),1,50)",bootstrap))
                    break
            except subprocess.CalledProcessError:
                pass
            time.sleep(1)
        else:
            raise TimeoutError(product+" startup")
        sql("CREATE DATABASE grid" + (" DBCOMPATIBILITY 'PG'" if og else ""),bootstrap)
        storage = " WITH (orientation=row,storage_type=astore)" if og else ""
        sql(f"""CREATE SCHEMA business;
            CREATE ROLE grid_editor LOGIN PASSWORD '{editor}';
            CREATE ROLE grid_reader LOGIN PASSWORD '{reader}';
            GRANT USAGE ON SCHEMA business TO grid_editor,grid_reader;
            CREATE TABLE business.grid_rows(id bigint PRIMARY KEY,n bigint){storage};
            CREATE TABLE business.scalar_rows(id integer PRIMARY KEY, title varchar(80), amount numeric(22,2),
                enabled boolean, created timestamp, payload jsonb){storage};
            INSERT INTO business.scalar_rows VALUES(1,'before',9007199254740993.23,true,'2026-12-30 12:00:00','{{"a":1}}');
            INSERT INTO business.scalar_rows(id,title) VALUES(2,'untouched');
            GRANT SELECT,INSERT,UPDATE,DELETE ON business.scalar_rows TO grid_editor;
            CREATE TABLE business.empty_rows(id bigint PRIMARY KEY,n bigint){storage};
            INSERT INTO business.grid_rows VALUES (1,2),(2,3);
            GRANT SELECT,INSERT,UPDATE,DELETE ON business.grid_rows,business.empty_rows TO grid_editor;
            GRANT SELECT ON business.empty_rows TO grid_reader""")
        endpoint=f"jdbc:postgresql://127.0.0.1:{port}/grid?sslmode=disable"
        if "--browser" in sys.argv:
            from editor_browser import verify_grid
            return verify_grid(jar, sys.argv[sys.argv.index("--browser")+1], dict(product=product, endpoint=endpoint, username="grid_editor", credential=editor))
        with controller(jar) as (request,_):
            login=dict(product=product,endpoint=endpoint)
            saved=request("/api/connections",login|dict(id="grid",name="grid",username="grid_editor",
                          credential=editor,roles={"SOURCE":{"database":"grid"},"SINK":{}}),status=201)
            api="/api/v1/connections/grid"
            import cancel_live
            if cancel_live.selected(product):
                return cancel_live.exercise(request,product,saved["revision"])
            if not og: pressure(request,api,saved["revision"],sql,cid)
            from urllib.parse import urlencode
            scope=dict(role="SOURCE",revision=saved["revision"],database="grid")
            result=request(api+"/sql",scope|dict(sql="SELECT * FROM business.scalar_rows ORDER BY id",limit=1))["results"][0]
            assert result["truncated"] and result["moreRows"] and len(result["rows"])==1
            assert "references" in result,result.get("origin")
            refs=result["references"]
            plan=request(api+"/sql/preview",scope|dict(result=refs["result"],changes=[dict(
                action="UPDATE",row=refs["rows"][0],fields=[dict(ordinal=1,value="updated"),
                dict(ordinal=2,value="9007199254740993.21"),dict(ordinal=5,value='{"a":2}')])]))
            receipt=request(api+"/sql/submit?"+urlencode(scope),dict(planId=plan["planId"],version=plan["version"],
                action="DIRECT",reason="isolated mixed scalar test"))
            assert receipt["state"]=="COMMITTED",receipt.get("code")
            assert sql("SELECT amount FROM business.scalar_rows WHERE title='updated' AND payload->>'a'='2'")==["9007199254740993.21"]
            assert sql("SELECT title FROM business.scalar_rows WHERE id=2")==["untouched"]
            print("PASS",product,"row-limited typed grid query, preview and submission")
            exercise(request,api,saved["revision"],"grid","business",sql)
            empty_grid(request,api,saved["revision"],"grid","business.empty_rows")
            stale_structure(request, api, saved["revision"], sql)
            if not og:
                from pg_commit_fault import verify
                verify(request, port, editor, sql)
            review_and_read_only(request,api,saved["revision"],"grid","business.empty_rows",
                                 login|dict(username="grid_reader",credential=reader))
            assert sql("SELECT n FROM business.empty_rows")==["9"]
            if not og:
                delivery_guard(request, port, reader)
            print("PASS",product,"approval readback and mixed transaction rollback")


if __name__=="__main__":
    for product in (sys.argv[2:3] if "--browser" in sys.argv else sys.argv[2:]) or ["POSTGRESQL","OPENGAUSS"]:
        matrix(sys.argv[1],product)
