"""Redis mutation workflow on three disposable voters and an isolated local Redis."""
import json
import os
from pathlib import Path
import runpy
import sys
from concurrent.futures import ThreadPoolExecutor
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from nosql import instance,docker


def main(jar):
    routed=runpy.run_path(str(Path(__file__).parents[2]/"workspace-write-postgres-native.py"))["routed_writes"]
    args=SimpleNamespace(artifact=Path(jar).resolve(),java_home=Path(os.environ["JAVA_HOME"]),
                         chrome=None,csv_provider=None,session_baseline=None)

    def scenario(check,request,create_account,stop,start,ready,wait_for):
        name="orders-routed"
        resource="/api/connections/"+name
        actions="/api/v1/connections/"+name+"/write-scalar"
        row,_=check("a","/api/connections",dict(id=name,name=name,product="REDIS",username="",
                    endpoint=f"redis://127.0.0.1:{port}/0",roles={"SOURCE":{}}),status=201)
        writer=create_account("change-author",["WORKSPACE_READ","WORKSPACE_WRITE_SUBMIT"])
        reviewer=create_account("change-review",["WORKSPACE_WRITE_APPROVE"])
        direct=create_account("change-direct",["WORKSPACE_READ","WORKSPACE_WRITE_DIRECT"])
        entries=check("c","/api/query-connections",actor=writer)[0]["connections"]
        version=next(entry for entry in entries if entry["id"]==name)["nativeRead"]["version"]

        def prepare(node,actor,op="CREATE",value="first"):
            body=dict(revision=row["revision"],accessVersion=version,lifecycle=True,resource="demo",
                      original="none" if op=="CREATE" else "list",replacement=json.dumps([op,"list","",value]))
            return check(node,resource+"/query/replacement-preview",body,actor=actor)[0]["id"]

        def act(node,actor,op,ticket,state):
            response,_=check(node,actions,dict(operation=op,id=ticket),actor=actor)
            assert response["state"]==state,response["state"]

        def inbox(node,actor):
            return {item["id"]:item["state"] for item in check(node,actions,dict(operation="LIST"),actor=actor)[0]["items"]}

        def redis(*cmd):
            return docker("exec",cid,"redis-cli",*cmd)

        entries=check("b","/api/query-connections?limit=20",actor=writer)[0]["connections"]
        assert any(entry["id"]==name and entry["nativeRead"]["keyLifecycle"] for entry in entries)
        approvals=check("c","/api/workspace-write-connections?limit=20",actor=reviewer)[0]["connections"]
        assert any(entry["id"]==name and entry["scalarChanges"] for entry in approvals)
        for op,who,state in [("REJECT",reviewer,"REJECTED"),("CANCEL",writer,"CANCELLED")]:
            ticket=prepare("a",writer,value=op)
            act("b",writer,"SUBMIT",ticket,"PROPOSED")
            act("c",who,op,ticket,state)
            assert inbox("a",writer)[ticket]==state
            assert request("b",actions,dict(operation="EXECUTE",id=ticket),actor=writer)[0]==409
            assert redis("EXISTS","demo")=="0"
        print("PASS permission-specific directories, rejection and withdrawal prevent execution")
        ticket=prepare("a",writer)
        act("b",writer,"SUBMIT",ticket,"PROPOSED")
        assert inbox("c",reviewer)[ticket]=="PROPOSED"
        assert request("a",actions,dict(operation="APPROVE",id=ticket),actor=writer)[0]==403
        act("c",reviewer,"APPROVE",ticket,"APPROVED")
        assert redis("EXISTS","demo")=="0"
        print("PASS cross-node submit and independent approval without dispatch")
        stop("a")
        assert inbox("b",writer)[ticket]=="APPROVED"
        act("b",writer,"EXECUTE",ticket,"APPLIED")
        assert redis("LRANGE","demo","0","-1")=="first"
        start("a")
        ready("a")
        assert inbox("a",writer)[ticket]=="APPLIED"
        page=dict(revision=row["revision"],accessVersion=version,
                  query=json.dumps(dict(operation="listPage",key="demo")))
        result=check("a",resource+"/query/native",page,actor=writer)[0]["results"][0]
        assert result["columns"]==["cursor","index","value"] and result["rows"]==[["0","0","first"]]
        check("a",resource+"/query/native",page|dict(accessVersion="stale"),actor=writer,status=403)
        print("PASS Redis routed list query and stale access rejection")
        print("PASS preview voter stopped, execution with quorum, restarted voter reads receipt")
        ticket=prepare("a",direct,"ADD","once")
        with ThreadPoolExecutor(2) as pool:
            def execute(node):
                return request(node,actions,dict(operation="DIRECT",id=ticket),actor=direct)[0]
            statuses=sorted(pool.map(execute,"bc"))
        assert statuses==[200,409],statuses
        assert redis("LLEN","demo")=="2"
        assert inbox("a",direct)[ticket]=="APPLIED"
        print("PASS concurrent direct requests on two nodes append exactly once")
        ticket=prepare("c",writer,"ADD","stale")
        act("a",writer,"SUBMIT",ticket,"PROPOSED")
        act("b",reviewer,"APPROVE",ticket,"APPROVED")
        check("c",resource+"/archive",dict(expectedRevision=row["revision"]))
        assert request("c",actions,dict(operation="EXECUTE",id=ticket),actor=writer)[0] in (403,409)
        assert redis("LLEN","demo")=="2"
        print("PASS archive after approval prevents cross-node execution")

    with TemporaryDirectory() as home,instance("redis:7.4.2-alpine",6379) as (cid,port):
        routed(args,Path(home),scenario=scenario)


if __name__=="__main__":
    main(sys.argv[1])
