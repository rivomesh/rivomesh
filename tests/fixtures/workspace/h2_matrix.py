"""Run the packaged H2 driver and local controller against one disposable TCP database."""
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from restricted_reader import restricted_reader
from urllib.parse import urlencode
from controller import controller
from native_roundtrip import roundtrip, estimated_plan
from grid_http import check_reviewed_rows, exercise, empty_grid, review_and_read_only


def run(jar,chrome=None):
    password = secrets.token_hex(24)
    reader=secrets.token_hex(24)
    java = ["java","-Dh2.bindAddress=127.0.0.1","-cp",jar]
    subprocess.run(java + [str(Path(__file__).with_name("JdbcConflictProbe.java"))],check=True)
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1",0))
        port=reservation.getsockname()[1]
    endpoint=f"jdbc:h2:tcp://127.0.0.1:{port}/grid"
    with tempfile.TemporaryDirectory() as home:
        server=subprocess.Popen(java+["org.h2.tools.Server","-tcp","-tcpPort",str(port),"-baseDir",home,"-ifNotExists"])
        try:
            for _ in range(60):
                if server.poll() is not None:
                    raise RuntimeError("H2 exited")
                try:
                    with socket.create_connection(("127.0.0.1",port),timeout=1):
                        break
                except OSError:
                    time.sleep(.2)
            else:
                raise TimeoutError("H2")
            result=subprocess.run(java+["org.h2.tools.Shell","-url",endpoint,"-user","sa","-password",password,
                "-sql","CREATE SCHEMA business; CREATE TABLE business.orders(id bigint primary key, n decimal(20,2));"
                       "CREATE TABLE business.report(id bigint primary key,note varchar(30));"
                       "INSERT INTO business.report VALUES(1,'one'),(2,'two');"
                       "CREATE VIEW business.hidden AS SELECT * FROM business.report;"
                       f"CREATE USER reporter PASSWORD '{reader}';"
                       "GRANT SELECT ON business.report TO reporter; GRANT SELECT ON business.hidden TO reporter;"
                       "INSERT INTO business.orders VALUES(1,1.00),(2,9007199254740993.23); SELECT 'READY'"],
                capture_output=True,text=True)
            assert result.returncode==0 and "READY" in result.stdout and "Error" not in result.stdout
            if "--outbox" in sys.argv:
                import os
                for probe in ("OutboxProbe.java","JdbcDeliveryProbe.java"):
                    subprocess.run(java+[str(Path(__file__).with_name(probe)),"H2_DATABASE",endpoint,"sa"],
                               env=os.environ|{"OUTBOX_PASSWORD":password},check=True,timeout=60)
            if chrome=="--cluster":
                from grid_cluster import exercise_cluster
                def query(sql):
                    output=subprocess.check_output(java+["org.h2.tools.Shell","-url",endpoint,"-user","sa",
                        "-password",password,"-sql","SET SCHEMA business; "+sql],text=True)
                    if "Error:" in output:
                        raise AssertionError(output)
                    return [line.strip() for line in output.splitlines() if line.strip().isdigit()]
                query("CREATE TABLE grid_rows(id bigint PRIMARY KEY,n bigint); INSERT INTO grid_rows VALUES(1,1),(2,2)")
                exercise_cluster(jar,dict(product="H2_DATABASE",endpoint=endpoint,username="sa",credential=password),
                                 query,database="GRID",schema="business")
                return
            if chrome:
                from editor_browser import verify
                with controller(jar,browser=True) as (request,_):
                    request("/api/connections",dict(id="grid",name="grid",product="H2_DATABASE",endpoint=endpoint,
                            username="sa",credential=password,roles={"SOURCE":{},"SINK":{}}),status=201)
                    verify(request,chrome,"H2VERSION","2.2.224","")
                return
            with controller(jar) as (request,_):
                saved=request("/api/connections",dict(id="grid",name="grid",product="H2_DATABASE",endpoint=endpoint,
                              username="sa",credential=password,roles={"SOURCE":{},"SINK":{}}),status=201)
                import cancel_live
                if cancel_live.selected("H2_DATABASE"):
                    return cancel_live.exercise(request,"H2_DATABASE",saved["revision"])
                base="/api/v1/connections/grid"
                for role in ("SOURCE","SINK"):
                    scope=dict(role=role,revision=saved["revision"])
                    catalog=request(base+"/catalog?"+urlencode(scope))["items"][0]["name"]
                    relation=request(base+"/relation?"+urlencode(scope|dict(catalog=catalog,schema="BUSINESS",table="ORDERS")))
                    assert [c["name"] for c in relation["relation"]["columns"]]==["ID","N"]
                    for extra in ({},dict(database=catalog)):
                        rows=request(base+"/sql",scope|extra|dict(limit=10,sql="SELECT id,n FROM business.orders ORDER BY id OFFSET 1 ROWS FETCH NEXT 1 ROWS ONLY"))["results"][0]["rows"]
                        assert rows==[["2","9007199254740993.23"]],rows
                    history=base+"/sql/history?"
                    assert request(history+urlencode(scope|dict(database=catalog)))["entries"]
                    assert not request(history+urlencode(scope|dict(database="OTHER")))["entries"]
                    rejected=request(base+"/sql",scope|dict(database="OTHER",limit=10,sql="SELECT 1"),status=409)
                    assert rejected["code"]=="CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE"
                estimated_plan(request,base,saved["revision"],catalog)
                roundtrip(request,base,saved["revision"],catalog,"business.orders")
                def execute(sql):
                    return request(base+"/sql",dict(role="SOURCE",revision=saved["revision"],sql=sql,limit=10))["results"][0]
                assert catalog=="GRID"
                execute("CREATE TABLE business.generated_rows(id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,n bigint)")
                execute("CREATE TABLE business.composite_rows(id bigint, n bigint,PRIMARY KEY(id,n))")
                for sql in ("SELECT note FROM business.report","SELECT * FROM business.hidden",
                            "SELECT * FROM business.generated_rows","SELECT * FROM business.composite_rows",
                            "SELECT a.id,b.note FROM business.report a JOIN business.report b ON a.id=b.id"):
                    assert not execute(sql).get("references"),sql
                assert execute('SELECT * FROM "BUSINESS"."REPORT"').get("references")
                print("PASS H2 quoted projection, missing key, view, identity, composite key and join boundaries")
                check_reviewed_rows(request,base,saved["revision"],catalog,execute)
                execute("CREATE TABLE business.grid_rows(id bigint PRIMARY KEY, n bigint)")
                execute("INSERT INTO business.grid_rows VALUES(1,1),(2,2)")
                exercise(request,base,saved["revision"],catalog,"business",lambda sql:[r[0] for r in execute(sql)["rows"]])
                execute("DELETE FROM business.grid_rows")
                empty_grid(request,base,saved["revision"],catalog,"business.grid_rows")
                execute("GRANT SELECT ON business.grid_rows TO reporter")
                review_and_read_only(request,base,saved["revision"],catalog,"business.grid_rows",
                                     dict(product="H2_DATABASE",endpoint=endpoint,username="reporter",credential=reader))
            with controller(jar) as (request,_):
                saved=request("/api/connections",dict(id="grid",name="grid",product="H2_DATABASE",endpoint=endpoint,
                              username="sa",credential=password,roles={"SOURCE":{},"SINK":{}}),status=201)
                restricted_reader(request,"H2_DATABASE",endpoint,reader,saved)
                print("PASS H2 HTTP schema, decimal precision, pagination and both roles")
        finally:
            server.terminate()
            server.wait(timeout=10)


if __name__=="__main__":
    run(sys.argv[1],sys.argv[2] if len(sys.argv)==3 and sys.argv[2]!="--outbox" else None)
