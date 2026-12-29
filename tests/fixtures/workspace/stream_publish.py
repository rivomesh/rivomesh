"""Disposable Redis Stream. Confirmed actions are never sent to a shared broker."""
import secrets
import sys
from controller import controller
from nosql import instance, docker


def main(jar):
    with instance("redis:7.4.2-alpine",6379) as (cid,port), controller(jar) as (request,_):
        def cli(*args):
            return docker("exec",cid,"redis-cli",*args)
        cli("XADD","orders","*","seed","one")
        row=request("/api/connections",dict(id="events",name="events",product="REDIS_STREAMS",
                    endpoint=f"redis://127.0.0.1:{port}/0",username="",roles={"SOURCE":{}}),status=201)

        def account(suffix,method="POST",status=200,**data):
            return request("/api/accounts"+suffix,dict(expectedRevision=request("/api/accounts")["revision"],**data),
                           method=method,status=status)
        account("/activate")
        reader,writer,reviewer,direct=[secrets.token_hex(24) for _ in range(4)]
        for name,token,permission in [("read",reader,"READ"),("writer",writer,"WRITE_SUBMIT"),
                                      ("reviewer",reviewer,"WRITE_APPROVE"),("direct",direct,"WRITE_DIRECT")]:
            account("",status=201,id=name,role="MEMBER",enabled=True,token=token)
            account("/"+name+"/grants","PUT",grants=[dict(permission="WORKSPACE_"+permission,
                    scope="SELECTED",resourceIds=["events"])])
        for prefix in ("/api/","/api/tenants/default/"):
            if prefix!="/api/":
                request.migrate(reader,writer,reviewer,direct)
            def access(actor):
                entry,=request(prefix+"query-connections",actor=actor)["connections"]
                return entry["revision"],entry["nativeRead"]
            revision,grant=access(writer)
            assert grant["publishPreview"] and not access(reader)[1].get("publishPreview")
            preview=prefix+"connections/events/query/replacement-preview"
            actions=prefix+"v1/connections/events/write-scalar"
            payload=dict(revision=revision,accessVersion=grant["version"],resource="orders",
                         publish=True,original="note",replacement="隔离测试")
            request(preview,payload,reader,403)
            request(preview,payload|dict(member=True),writer,400)
            request(preview,payload|dict(accessVersion="obsolete"),writer,403)
            request(preview,payload|dict(replacement="字"*2001),writer,400)
            request(preview,payload|dict(resource="missing"),writer,400)
            assert cli("EXISTS","missing")=="0"
            plan=request(preview,payload,writer)
            assert plan["paths"]==["SUBMIT"] and "XADD" in plan["preview"]
            def act(actor,operation,status=200):
                return request(actions,dict(operation=operation,id=plan["id"]),actor,status).get("state")
            start=int(cli("XLEN","orders"))
            request(actions,dict(operation="SUBMIT",id=plan["id"],replacement="unreviewed"),writer,400)
            assert act(writer,"SUBMIT")=="PROPOSED"
            act(writer,"APPROVE",403)
            act(writer,"EXECUTE",409)
            request.restart()
            item=request(actions,dict(operation="LIST"),reviewer)["items"][0]
            assert item["replacement"]==payload["replacement"] and item["original"]=="note"
            assert act(reviewer,"APPROVE")=="APPROVED"
            assert int(cli("XLEN","orders"))==start
            assert act(writer,"EXECUTE")=="APPLIED"
            act(writer,"EXECUTE",409)
            assert cli("XREVRANGE","orders","+","-","COUNT","1").splitlines()[1:]==["note","隔离测试"]
            plan=request(preview,payload,direct)
            cli("XADD","orders","*","other","intervening")
            assert act(direct,"DIRECT")=="REJECTED"
            plan=request(preview,payload,direct)
            assert act(direct,"DIRECT")=="APPLIED"
            request.restart()
            act(direct,"DIRECT",409)
            assert int(cli("XLEN","orders"))==start+3
            plan=request(preview,payload,writer)
            assert act(writer,"SUBMIT")=="PROPOSED"
            assert act(writer,"CANCEL")=="CANCELLED"
            assert int(cli("XLEN","orders"))==start+3
        print("PASS stream publication submit, approval, execute, direct, stale tail, cancellation and restart replay")


if __name__=="__main__":
    main(sys.argv[1])
