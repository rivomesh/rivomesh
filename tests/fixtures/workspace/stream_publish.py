"""Disposable Redis Stream. Confirmed actions are never sent to a shared broker."""
import sys
from controller import controller
from message_publication import check_preview, publication_actors
from nosql import instance, docker


def main(jar):
    with instance("redis:7.4.2-alpine",6379) as (cid,port), controller(jar) as (request,_):
        def cli(*args):
            return docker("exec",cid,"redis-cli",*args)
        cli("XADD","orders","*","seed","one")
        request("/api/connections",dict(id="events",name="events",product="REDIS_STREAMS",
                    endpoint=f"redis://127.0.0.1:{port}/0",username="",roles={"SOURCE":{}}),status=201)
        reader,writer,reviewer,direct=publication_actors(request)
        for prefix in ("/api/","/api/tenants/default/"):
            if prefix!="/api/":
                request.migrate(reader,writer,reviewer,direct)
            _,preview,actions,payload=check_preview(request,prefix,reader,writer,"orders","note")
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
