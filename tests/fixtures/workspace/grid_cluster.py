"""Exercise an independently opted-in JDBC product against a disposable three-voter control plane."""
import os
from pathlib import Path
import runpy
import shutil
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from urllib.parse import urlencode


def exercise_cluster(jar, login, sql, *, schema_faults=(), database="grid", schema="grid"):
    if not schema.isidentifier():
        raise ValueError("Invalid fixture schema")
    routed = runpy.run_path(str(Path(__file__).parents[2]/"workspace-write-postgres-native.py"))["routed_writes"]
    args = SimpleNamespace(artifact=Path(jar), java_home=Path(os.environ["JAVA_HOME"]), chrome=None,
                           csv_provider=None, session_baseline=None)

    if os.environ.get("WS_UPGRADE_BASE"):
        args.fixture_base=Path(os.environ["WS_UPGRADE_BASE"]).resolve()
        assert args.fixture_base.is_file() and args.fixture_base!=args.artifact.resolve()

    def scenario(check, request, create_account, stop, start, ready, wait_for):
        name = "orders-routed"
        resource = "/api/connections/" + name
        base = "/api/v1/connections/" + name
        saved, _ = check("a", "/api/connections", login | dict(id=name, name=name,
                         roles={"SOURCE":{"database":database},"SINK":{}}), status=201)
        revision = saved["revision"]
        reviewer = create_account("grid-reviewer", ["WORKSPACE_WRITE_APPROVE"], ["b"])
        reader = create_account("grid-reader", ["WORKSPACE_READ"])
        def catalog(node):
            return [r["id"] for r in check(node,"/api/query-connections",actor=reader)[0]["connections"]]
        assert all(name in catalog(node) for node in "abc")
        check("b",base+"/write-owner",dict(expectedRevision=revision),"PUT")
        context = dict(role="SOURCE",revision=revision,database=database)
        def propose():
            page, _ = check("a",base+"/sql",context | dict(sql=f"SELECT * FROM {schema}.grid_rows",limit=10))
            refs = page["results"][0]["references"]
            plan, _ = check("a",base+"/sql/preview",context | dict(result=refs["result"],changes=[
                dict(action="INSERT",temporaryId="new-4",fields=[dict(ordinal=0,value="4"),dict(ordinal=1,value="6")])]))
            submit = base+"/sql/submit?"+urlencode(context)
            body = dict(planId=plan["planId"],version=plan["version"],action="SUBMIT",reason="isolated cluster")
            key = "grid_"+plan["planId"]
            receipt,_ = check("a",submit,body,request_id=key)
            assert receipt["executor"]=="b" and receipt["state"]=="PROPOSED"
            assert check("c",submit,body,request_id=key)[0]==receipt
            decision = base+"/write-intents/"+receipt["id"]
            approved,_ = check("b",decision,dict(action="APPROVE",expectedVersion=receipt["version"]),actor=reviewer)
            assert approved["state"]=="APPROVED"
            return decision, approved, dict(action="EXECUTE",expectedVersion=approved["version"])
        for install, restore in schema_faults:
            path, approved, execute = propose()
            before = sql("SELECT id,n FROM grid_rows ORDER BY id")
            sql(install)
            try:
                status, receipt, _ = request("c",path,execute)
                assert status == 200 and receipt["state"] == "ROLLED_BACK", (status,receipt.get("state"))
                assert check("a",path)[0]["state"] == "ROLLED_BACK"
                assert sql("SELECT id,n FROM grid_rows ORDER BY id") == before
            finally:
                sql(restore)
            print("PASS approved plan rejected after",install.split()[1])
        path, approved, execute = propose()
        if getattr(args,"fixture_base",None):
            _,headers=check("a","/api/session",{},actor=reader)
            cookie={"Cookie":headers["Set-Cookie"].split(";",1)[0]}
            def verify():
                for node in "abc":
                    wait_for(lambda:request(node,"/api/query-connections",actor=cookie),
                             lambda r:r[0]==200 and name in [x["id"] for x in r[1]["connections"]],
                             "Lost granted connection during rolling restart")
                    assert request(node,path,actor=cookie)[0] in (403,404)
                wait_for(lambda:request("a",path),lambda r:r[0]==200 and r[1]==approved,"Approval changed")
                assert sql("SELECT COUNT(*) FROM grid_rows")==["2"]
            verify()
            archive=Path(home)/"backup"
            for node in "abc": stop(node)
            for node in "abc":
                volume=Path(home)/("ratis-"+node)
                for folder in ("data","tasks"):
                    if (volume/folder).is_dir():
                        shutil.copytree(volume/folder,archive/node/folder)
                start(node,artifact=args.fixture_base)
            for node in "abc": ready(node)
            for node in "cab":
                stop(node)
                start(node)
                ready(node)
                verify()
                print("PASS rolling voter",node)
            for node in "abc": stop(node)
            for node in "abc":
                volume=Path(home)/("ratis-"+node)
                for folder in ("data","tasks"):
                    if (volume/folder).exists():
                        (volume/folder).rename(volume/(folder+"-upgraded"))
                    if (archive/node/folder).is_dir():
                        shutil.copytree(archive/node/folder,volume/folder)
                start(node,artifact=args.fixture_base)
            for node in "abc": ready(node)
            verify()
            print("PASS restored pre-upgrade volumes, session and pending approval")
            for node in "abc":
                stop(node)
                start(node)
                ready(node)
            verify()
        stop("b")
        assert request("c",path,execute)[0] in (409,503)
        assert sql("SELECT COUNT(*) FROM grid_rows")==["2"]
        start("b")
        ready("b")
        wait_for(lambda:request("a",path),lambda r:r[0]==200 and r[1]==approved,"Lost approval")
        request("c",path,execute,interrupt_receipt=True)
        committed,_ = check("a",path)
        assert committed["state"]=="COMMITTED" and sql("SELECT n FROM grid_rows WHERE id=4")==["6"]
        print("PASS cluster proposal replay, owner restart, interrupted receipt and commit")
        if getattr(args,"fixture_base",None):
            audit="/api/cluster/audit?"+urlencode(dict(request=committed["id"],type="WORKSPACE_CHANGE"))
            events=wait_for(lambda:check("c",audit)[0]["events"],bool,"Approval audit missing")
            assert any(e["code"]=="WORKSPACE_WRITE_APPROVED" and e["actorId"]=="grid-reviewer" for e in events)
            assert request("a",audit,actor=cookie)[0] in (403,404)
            print("PASS cross-node audit scope")
            current=check("a","/api/accounts")[0]["revision"]
            check("b","/api/accounts/grid-reader/grants",dict(expectedRevision=current,grants=[]),"PUT")
            def denied(response):
                status, body, _ = response
                if status in (401,403): return True
                if status == 409 and body.get("code") == "SESSION_REFRESH_REQUIRED": return True
                if status == 200: return name not in [row["id"] for row in body["connections"]]
                raise AssertionError((status, body.get("code") if isinstance(body,dict) else None))
            for node in "abc":
                wait_for(lambda:request(node,"/api/query-connections",actor=cookie),denied,"stale reader")
                assert denied(request(node,"/api/query-connections",actor=reader))
            print("PASS revoked reader across three nodes")

    with TemporaryDirectory() as home:
        routed(args,Path(home),scenario=scenario)
