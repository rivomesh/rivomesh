"""Exercise provider-owned SQL examples via a disposable AGE database and controller."""
import os,secrets,sys,time
from nosql import instance,docker
from controller import controller
password=secrets.token_hex(24)
reader_password=secrets.token_hex(24)
env=dict(os.environ,POSTGRES_PASSWORD=password)
with instance("apache/age:release_PG16_1.6.0",5432,options=("-e","POSTGRES_PASSWORD"),env=env) as (cid,port):
    for _ in range(75):
        try:
            docker("exec",cid,"pg_isready","-U","postgres","-h","127.0.0.1")
            break
        except Exception: time.sleep(1)
    docker("exec",cid,"psql","-U","postgres","-v","ON_ERROR_STOP=1","-c","""
        CREATE TABLE public.grid_rows(id bigint primary key, n bigint);
        INSERT INTO public.grid_rows VALUES (1,2),(2,3);
        CREATE TABLE public.empty_rows(id bigint primary key, n bigint);
        CREATE ROLE age_reader LOGIN PASSWORD '"""+reader_password+"""';
        GRANT SELECT ON public.empty_rows TO age_reader;
        CREATE TABLE public.report(id integer primary key, note text);
        INSERT INTO public.report VALUES (1,'one'),(2,'two');
        CREATE TABLE public.amounts(id bigint primary key,n numeric(22,2));
        INSERT INTO public.amounts VALUES (1,1),(2,9007199254740993.23);
        CREATE EXTENSION IF NOT EXISTS age;
        LOAD 'age';
        GRANT USAGE ON SCHEMA ag_catalog TO age_reader;
        GRANT SELECT ON ag_catalog.ag_graph TO age_reader;
        SELECT ag_catalog.create_graph('example');
        SELECT * FROM ag_catalog.cypher('example',
          $$ CREATE (:Person {name:'first'})-[:Knows]->(:Person {name:'second'}) $$) AS (v ag_catalog.agtype);
        CREATE TABLE example.report(id integer primary key, note text);
        INSERT INTO example.report VALUES (1,'excluded');
        SELECT ag_catalog.create_graph('rivo_age_hidden');
        SELECT * FROM ag_catalog.cypher('rivo_age_hidden',
          $$ CREATE (:PrivateLabel) $$) AS (v ag_catalog.agtype);
    """)
    docker("exec",cid,"createdb","-U","postgres","second")
    docker("exec",cid,"psql","-U","postgres","-d","second","-v","ON_ERROR_STOP=1","-c",
           "CREATE EXTENSION age; CREATE TABLE public.grid_rows(id bigint primary key,n bigint); INSERT INTO public.grid_rows VALUES(1,222)")
    login=dict(product="APACHE_AGE",
            endpoint=f"jdbc:postgresql://127.0.0.1:{port}/postgres",username="postgres",
            credential=password,roles={"SOURCE":{},"SINK":{}})
    def read(statement):
        return docker("exec",cid,"psql","-U","postgres","-v","ON_ERROR_STOP=1","-Atc",statement).splitlines()
    if "--grid-cluster" in sys.argv or "--cluster" in sys.argv:
        from grid_cluster import exercise_cluster
        exercise_cluster(sys.argv[1],login,read,database="postgres",schema="public",schema_faults=[
            ("CREATE UNIQUE INDEX extra_key ON public.grid_rows(n)", "DROP INDEX public.extra_key")])
        read("DELETE FROM public.grid_rows WHERE id=4 AND n=6")
        assert read("SELECT id FROM public.grid_rows ORDER BY id")==["1","2"]
    if "--cluster" in sys.argv:
        from age_cluster import verify
        verify(sys.argv[1],login)
    with controller(sys.argv[1],driver=".") as (request,_):
        row=request("/api/connections",login|dict(id="graph",name="graph"),status=201)
        products=request("/api/capabilities")
        profile=next(x for x in products if x["id"]=="APACHE_AGE" and "nativeSnapshotUi" in x)
        examples=profile["nativeSnapshotUi"]["examples"]
        profile=next(x for x in request("/api/connection-products") if x["id"]=="APACHE_AGE")
        assert profile["sqlEditorDialect"]=="POSTGRESQL"
        assert "date_trunc" in profile["sqlCompletion"]["functions"]
        assert len(examples)==8
        results=[]
        for item in examples:
            body=dict(role="SOURCE",revision=row["revision"],limit=100,sql=item["query"])
            data=request("/api/v1/connections/graph/sql",body)["results"][0]
            if len(results)==2:
                assert data["columns"]==["src","edge","dst"],data["columns"]
                assert all(isinstance(value,str) for value in data["rows"][0])
            results.append(data["rows"])
        assert any(r[:3]==["public","grid_rows","id"] for r in results[4])
        assert any(r[:2]==["public","grid_rows"] and "PRIMARY KEY" in r[3] for r in results[5])
        assert any(r[:2]==["public","grid_rows"] and int(r[4])>0 for r in results[6])
        assert results[7] and all(r[0]!="example" for rows in results[4:7] for r in rows)
        assert {(r[0],r[2],r[3]) for r in results[0]}=={("example","Person","vertex"),("example","Knows","edge")},results[0]
        assert len(results[1])==2 and len(results[2])==1 and "Knows" in results[2][0][1]
        assert {(r[0],r[1]) for r in results[3]}=={("example","Person"),("example","Knows")}
        assert all(int(r[3])>0 for r in results[3])
        print("PASS AGE label size, scan statistics and hidden graph exclusion")
        print("PASS AGE 1.6.0 HTTP labels, internal graph exclusion, vertices and one hop")

        def graph(query):
            statement = ("SELECT pg_catalog.format('%s', v) FROM ag_catalog.cypher('example', $$ "
                         + query + " $$) AS (v ag_catalog.agtype)")
            return request("/api/v1/connections/graph/sql",
                           body | dict(sql=statement))["results"][0]["rows"]

        match = "MATCH (v:Person {probe: 42}) "
        assert graph("CREATE (v:Person {probe: 42, name:'测试'}) RETURN v.name") == [['"测试"']]
        assert graph(match+"RETURN v.name") == [['"测试"']]
        assert graph(match+"SET v.name='updated' RETURN v.name") == [['"updated"']]
        assert graph(match+"RETURN v.name") == [['"updated"']]
        graph(match+"DELETE v")
        assert graph(match+"RETURN v.name") == []
        assert len(graph("MATCH (v:Person) RETURN v")) == 2
        print("PASS AGE HTTP vertex create, update, delete and readback")

        from native_roundtrip import roundtrip
        roundtrip(request, "/api/v1/connections/graph", row["revision"], "postgres", "public.amounts")
        assert len(graph("MATCH (v:Person) RETURN v")) == 2
        assert len(graph("MATCH ()-[v:Knows]->() RETURN v")) == 1
        print("PASS AGE relational roundtrip and graph isolation")

        from uuid import uuid4
        def account(path,method="POST",status=200,**data):
            return request("/api/accounts"+path,dict(expectedRevision=request("/api/accounts")["revision"],**data),
                           method=method,status=status)
        from grid_http import exercise, empty_grid, review_and_read_only
        api="/api/v1/connections/graph"
        estimate=request(api+"/sql",body|dict(sql="SELECT * FROM public.grid_rows",estimate=True))
        lines=estimate["results"][0]["rows"]
        assert any("grid_rows" in line[0] for line in lines)
        assert not any("actual time" in line[0] for line in lines)
        request(api+"/sql",body|dict(sql="DELETE FROM public.grid_rows",estimate=True),status=400)
        assert read("SELECT COUNT(*) FROM public.grid_rows")==["2"]
        print("PASS AGE estimate without execution and DML refusal")
        for table in ('example.report','example."Person"'):
            page=request(api+"/sql",body|dict(sql="SELECT * FROM "+table))["results"][0]
            assert not page.get("references"),table
        from urllib.parse import urlencode
        scope=dict(revision=row["revision"],role="SOURCE",database="postgres")
        empty_grid(request,api,row["revision"],"postgres","public.empty_rows")
        def edit():
            page=request(api+"/sql",scope|dict(sql="SELECT * FROM public.grid_rows ORDER BY id",limit=10))["results"][0]
            refs=page["references"]
            return request(api+"/sql/preview",scope|dict(result=refs["result"],changes=[
                dict(action="UPDATE",row=refs["rows"][0],fields=[dict(ordinal=1,value="88")])]))
        def reject(plan):
            result=request(api+"/sql/submit?"+urlencode(scope),dict(planId=plan["planId"],version=plan["version"],
                          action="DIRECT",reason="isolated conflict"))
            assert result["state"]=="ROLLED_BACK",result.get("code")
        pending=edit()
        read("UPDATE public.grid_rows SET n=99 WHERE id=1")
        reject(pending)
        assert read("SELECT n FROM public.grid_rows WHERE id=1")==["99"]
        pending=edit()
        read("ALTER TABLE public.grid_rows RENAME TO prior_rows; CREATE TABLE public.grid_rows (LIKE public.prior_rows INCLUDING ALL); INSERT INTO public.grid_rows SELECT * FROM public.prior_rows")
        reject(pending)
        assert read("SELECT n FROM public.grid_rows WHERE id=1")==["99"]
        read("DROP TABLE public.prior_rows; UPDATE public.grid_rows SET n=2 WHERE id=1")
        print("PASS AGE concurrent change and same-name replacement refusal")
        exercise(request,api,row["revision"],"postgres","public",read)
        print("PASS AGE mixed insert/update/delete, atomic rollback and graph exclusion")
        review_and_read_only(request,api,row["revision"],"postgres","public.empty_rows",
                             login|dict(username="age_reader",credential=reader_password))
        token=secrets.token_hex(24)
        account("",status=201,id="report-reader",role="MEMBER",enabled=True,token=token)
        account("/report-reader/grants","PUT",grants=[dict(permission="WORKSPACE_READ",scope="SELECTED",resourceIds=["graph"])])
        entry,=request("/api/query-connections",actor=token)["connections"]
        assert entry["id"]=="graph"
        def restricted(sql,status=200,parameters=None):
            return request("/api/connections/graph/query",dict(expectedRevision=row["revision"],queryId=str(uuid4()),
                           sql=sql,parameters=parameters or [],limit=1),token,status)
        assert restricted("SELECT note FROM public.report WHERE id = ?",parameters=[2])["rows"]==[["two"]]
        assert len(restricted("SELECT id FROM public.report ORDER BY id")["rows"])==1
        restricted("DELETE FROM public.report",403)
        restricted("SELECT id FROM example.person",403)
        restricted("SELECT id FROM example.report",403)
        request("/api/v1/connections/graph/sql",body,token,403)
        account("/report-reader/grants","PUT",grants=[])
        restricted("SELECT id FROM public.report",403)
        print("PASS AGE restricted reporting login, binding, limit, write refusal and revocation")

        pending=edit()
        submit_body=dict(planId=pending["planId"],version=pending["version"],action="DIRECT",reason="scope test")
        denied=request(api+"/sql/submit?"+urlencode(scope|dict(database="second")),submit_body,status=400)
        assert denied["code"]=="WORKSPACE_RESULT_INVALID"
        assert docker("exec",cid,"psql","-U","postgres","-d","second","-Atc","SELECT n FROM public.grid_rows")=="222"
        assert read("SELECT n FROM public.grid_rows ORDER BY id")==["7","5"]
        print("PASS AGE database-bound plan refusal")

        account("/report-reader/grants","PUT",grants=[dict(permission="WORKSPACE_READ",scope="SELECTED",resourceIds=["graph"])])
        request.migrate(token)
        tenant="/api/tenants/default/"
        entry,=request(tenant+"query-connections",actor=token)["connections"]
        assert entry["id"]=="graph"
        query=dict(expectedRevision=entry["revision"],queryId=str(uuid4()),sql="SELECT note FROM public.report WHERE id = ?",parameters=[2],limit=1)
        assert request(tenant+"connections/graph/query",query,token)["rows"]==[["two"]]
        request(tenant+"v1/connections/graph/sql",body,token,403)
        print("PASS AGE tenant migration and member query isolation")
