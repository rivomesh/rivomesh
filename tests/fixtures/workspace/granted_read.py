"""Upgrade boundary. No real connection or shared controller is used."""
import secrets
import sys
from controller import controller
from nosql import instance, docker


def main(jar):
    with instance("redis:7.4.2-alpine",6379) as (cid,port), controller(jar) as (request,viewer):
        docker("exec",cid,"redis-cli","SET","fixture:1","visible")
        first_id=docker("exec",cid,"redis-cli","XADD","orders","*","field","private-body")
        docker("exec",cid,"redis-cli","-n","2","SET","fixture:1","second-db")
        docker("exec",cid,"redis-cli","HSET","lookup","field","member-value")
        docker("exec",cid,"redis-cli","XGROUP","CREATE","orders","existing","0")
        bindings={}
        for name,product in [("cache","REDIS"),("other","REDIS"),("events","REDIS_STREAMS")]:
            bindings[name]=request("/api/connections",dict(id=name,name=name,product=product,
                endpoint=f"redis://127.0.0.1:{port}/0",username="",roles={"SOURCE":{}}),status=201)
        reader=secrets.token_hex(24)

        def accounts(suffix,body,method="POST",status=200):
            revision=request("/api/accounts")["revision"]
            return request("/api/accounts"+suffix,body|dict(expectedRevision=revision),method=method,status=status)

        accounts("/activate",{})
        accounts("",dict(id="native-reader",role="MEMBER",enabled=True,token=reader),status=201)
        accounts("/native-reader/grants",dict(grants=[dict(permission="WORKSPACE_READ",scope="SELECTED",
                 resourceIds=list(bindings))]),method="PUT")

        writer=secrets.token_hex(24)
        accounts("",dict(id="scalar-writer",role="MEMBER",enabled=True,token=writer),status=201)
        accounts("/scalar-writer/grants",dict(grants=[dict(permission="WORKSPACE_WRITE_SUBMIT",scope="SELECTED",
                 resourceIds=["cache"])]),method="PUT")

        reviewer,direct=secrets.token_hex(24),secrets.token_hex(24)
        for user,token,permission in [("reviewer",reviewer,"APPROVE"),("direct",direct,"DIRECT")]:
            accounts("",dict(id=user,role="MEMBER",enabled=True,token=token),status=201)
            accounts("/"+user+"/grants",dict(grants=[dict(permission="WORKSPACE_WRITE_"+permission,
                     scope="SELECTED",resourceIds=["cache"])]),method="PUT")

        # A connection keeps its task revision across archive/restore. A previously
        # prepared confirmation must still fail, including the first-ever one.
        base="/api/connections/other"
        row=bindings["other"]
        def cycle(row):
            for action in ("archive","restore"):
                row=request(base+"/"+action,dict(expectedRevision=row["revision"]))
                assert "workspaceRead" not in row
            return row
        for action in ("restore","rebind","rotate"):
            grant=next(x for x in request("/api/query-connections",actor=reader)["connections"]
                       if x["id"]=="other")["nativeRead"]
            previous=row["revision"]
            if action=="restore":
                row=cycle(row)
                assert previous==row["revision"]
            else:
                body=dict(expectedRevision=previous,name="other",username="",roles={"SOURCE":{}},
                          endpoint=f"redis://127.0.0.1:{port}/1")
                if action=="rotate":
                    body["credential"]=secrets.token_hex(24)
                row=request(base,body,method="PUT")
                assert previous!=row["revision"]
            request(base+"/query/native",dict(revision=row["revision"],accessVersion=grant["version"],
                    query='{"operation":"get","key":"fixture:1"}'),reader,403)

        for prefix in ("/api/","/api/tenants/default/"):
            if prefix!="/api/":
                request.migrate(reader,writer,reviewer,direct)
                bindings={row["id"]:row for row in request(prefix+"connections")["connections"]}
            def entries():
                return {row["id"]:row for row in request(prefix+"query-connections",actor=reader)["connections"]}

            assert {"cache","events"}<=entries().keys()
            for name in ("cache","events"):
                row=bindings[name]
                base=prefix+"connections/"+name
                query=base+"/query/native"
                change=dict(expectedRevision=row["revision"])
                granted=entries()
                version=granted[name]["nativeRead"]["version"]
                body=dict(revision=row["revision"],accessVersion=version)
                if name=="cache":
                    body["query"]='{"operation":"get","key":"fixture:1"}'
                    assert "visible" in str(request(query,body,reader))
                    request(query,body|dict(query='{"operation":"set","key":"fixture:1","value":"changed"}'),reader,400)
                    for surface,command,marker in [
                        ("COLLECTION_VALUES_V1",'{"operation":"hscan","key":"lookup"}',"member-value"),
                        ("SLOW_LOG_V1",'{"operation":"slowlog"}',"duration_us"),
                        ("INSTANCE_METRICS_V1",'{"operation":"metrics"}',"used_memory_bytes"),
                        ("LOGICAL_DATABASES_V1",'{"operation":"get","database":"2","key":"fixture:1"}',"second-db")]:
                        assert surface in entries()[name]["nativeRead"]["readSurfaces"]
                        data=request(query,body|dict(query=command),reader)
                        assert marker in str(data) and "redis_version" not in str(data)
                        if surface=="LOGICAL_DATABASES_V1":
                            assert "standalone" in str(request(query,body|dict(query='{"operation":"databases"}'),reader))
                            assert "visible" in str(request(query,body,reader))
                    assert "workspaceReadCapabilities" not in row
                    if prefix!="/api/":
                        catalog=request(prefix+"v1/connections")["connections"]
                        admin=next(entry for entry in catalog if entry["id"]==name)["inspectorGrant"]
                        assert admin["keyLifecycle"] and admin["memberPreview"] and admin["replacementPreview"]
                        assert admin["version"]==version
                    stream=body|dict(query='{"operation":"streamPage","key":"orders"}')
                    assert "private-body" in str(request(query,stream,reader))
                    request(query,body|dict(query='{"operation":"streamPage","key":"orders","cursor":"-1"}'),reader,400)
                    preview=base+"/query/replacement-preview"
                    draft=dict(revision=row["revision"],accessVersion=version,resource="fixture:1",
                               original="visible",replacement="changed")
                    form=dict(member=True,revision=row["revision"],accessVersion=version,resource="edit-hash",
                              original='["hash","a","old"]',replacement='["hash","a","new"]')
                    actions=prefix+"v1/connections/cache/write-scalar"
                    def redis(*args):
                        return docker("exec",cid,"redis-cli",*args)
                    for typ,key,locator,old,new,setup,readback in [
                        ("hash","edit-hash","a","old","new",["HSET","edit-hash","a","old"],["HGET","edit-hash","a"]),
                        ("list","edit-list","0","old","new",["RPUSH","edit-list","old"],["LINDEX","edit-list","0"]),
                        ("set","edit-set","a","0","1",["SADD","edit-set","b"],["SISMEMBER","edit-set","a"]),
                        ("zset","edit-z","a","1","2",["ZADD","edit-z","1","a"],["ZSCORE","edit-z","a"])]:
                        import json
                        redis("DEL",key)
                        redis(*setup)
                        redis("EXPIRE",key,"300")
                        expiry=redis("PEXPIRETIME",key)
                        item=form|dict(resource=key,original=json.dumps([typ,locator,old]),replacement=json.dumps([typ,locator,new]))
                        request(preview,item,reader,403)
                        first=request(preview,item,direct)
                        stale=request(preview,item,direct)
                        def apply(plan):
                            return request(actions,dict(operation="DIRECT",id=plan["id"]),direct)["state"]
                        assert apply(first)=="APPLIED"
                        assert apply(stale)=="REJECTED"
                        assert redis(*readback)==new and redis("PEXPIRETIME",key)==expiry
                        if typ=="list":
                            shifted=request(preview,item|dict(original=item["replacement"],replacement=item["original"]),direct)
                            redis("LPUSH",key,new)
                            assert apply(shifted)=="REJECTED" and redis(*readback)==new
                    reverse=form|dict(original=form["replacement"],replacement=form["original"])
                    expiring=request(preview,reverse,direct)
                    redis("EXPIRE","edit-hash","600")
                    assert apply(expiring)=="REJECTED" and redis("HGET","edit-hash","a")=="new"
                    reviewed=request(preview,reverse,writer)
                    for actor,op,state in [(writer,"SUBMIT","PROPOSED"),(reviewer,"APPROVE","APPROVED"),(writer,"EXECUTE","APPLIED")]:
                        assert request(actions,dict(operation=op,id=reviewed["id"]),actor)["state"]==state
                    assert redis("HGET","edit-hash","a")=="old"
                    print("PASS Redis unified collection changes, TTL and stale value")
                    from key_lifecycle import exercise
                    version=exercise(request,redis,base,preview,actions,change,version,reader,writer,direct,reviewer)
                    body["accessVersion"]=version
                    draft["accessVersion"]=version
                    request(preview,draft,reader,403)
                    request(preview,draft|dict(endpoint="invalid"),writer,400)
                    request(preview,draft|dict(original="vis"),writer,400)
                    request(preview,draft|dict(resource="orders"),writer,400)
                    request(preview,draft|dict(resource="missing"),writer,400)
                    request(preview,draft|dict(replacement="a"*16385),writer,400)
                    directory=request(prefix+"query-connections",actor=writer)["connections"]
                    assert len(directory)==1 and directory[0]["nativeRead"]["replacementPreview"]
                    plan=request(preview,draft,writer)
                    assert plan["paths"]==["SUBMIT"] and plan["semantics"]=="ATOMIC"
                    reviewRows=request(prefix+"workspace-write-connections",actor=reviewer)["connections"]
                    assert reviewRows[0]["scalarChanges"]
                    changes=prefix+"v1/connections/cache/write-scalar"
                    def act(who,op,status=200):
                        return request(changes,dict(operation=op,id=plan["id"]),who,status)
                    act(reader,"SUBMIT",403)
                    act(writer,"DIRECT",403)
                    request(changes,dict(operation="SUBMIT",id=plan["id"],replacement="injected"),writer,400)
                    act(writer,"APPROVE",403)
                    act(direct,"DIRECT",403)
                    assert act(writer,"SUBMIT")["state"]=="PROPOSED"
                    act(writer,"APPROVE",403)
                    act(writer,"EXECUTE",409)
                    request.restart()
                    assert request(changes,dict(operation="LIST"),reviewer)["items"][0]["id"]==plan["id"]
                    assert act(reviewer,"APPROVE")["state"]=="APPROVED"
                    request.restart()
                    assert request(changes,dict(operation="LIST"),writer)["items"][0]["state"]=="APPROVED"
                    act(reviewer,"EXECUTE",403)
                    assert act(writer,"EXECUTE")["state"]=="APPLIED"
                    request.restart()
                    assert request(changes,dict(operation="LIST"),writer)["items"][0]["state"]=="APPLIED"
                    act(writer,"EXECUTE",409)
                    assert docker("exec",cid,"redis-cli","GET","fixture:1")=="changed"
                    plan=request(preview,draft|dict(original="changed",replacement="visible"),direct)
                    assert act(direct,"DIRECT")["state"]=="APPLIED"
                    request.restart()
                    assert request(changes,dict(operation="LIST"),direct)["items"][0]["state"]=="APPLIED"
                    act(direct,"DIRECT",409)
                    if prefix=="/api/":
                        events=request("/api/audit?type=WORKSPACE_CHANGE&request="+plan["id"])["events"]
                        assert any(e["action"]=="EXECUTE_DIRECT_WORKSPACE_WRITE" and e["code"]=="APPLIED"
                                   for e in events), [(e["action"],e.get("code")) for e in events]
                        assert all(value not in str(events) for value in ["fixture:1","visible","changed"])
                    plan=request(preview,draft,writer)
                    act(writer,"SUBMIT")
                    assert act(reviewer,"REJECT")["state"]=="REJECTED"
                    act(writer,"EXECUTE",409)
                    plan=request(preview,draft,writer)
                    act(writer,"SUBMIT")
                    assert act(writer,"CANCEL")["state"]=="CANCELLED"
                    act(reviewer,"APPROVE",403)
                    plan=request(preview,draft,writer)
                    act(writer,"SUBMIT")
                    act(reviewer,"APPROVE")
                    docker("exec",cid,"redis-cli","SET","fixture:1","concurrent")
                    assert act(writer,"EXECUTE")["state"]=="REJECTED"
                    assert docker("exec",cid,"redis-cli","GET","fixture:1")=="concurrent"
                    docker("exec",cid,"redis-cli","SET","fixture:1","visible")
                    assert "visible" not in str(plan) and "changed" not in str(plan)
                    assert "visible" in str(request(query,body,reader))
                    plan=request(preview,draft,writer)
                    act(writer,"SUBMIT")
                    act(reviewer,"APPROVE")
                    assert set(entries()[name]["nativeRead"])=={"version","nativeData","nativeSql","readSurfaces"}
                else:
                    body["after"]=None
                    page=request(query,body,reader)
                    assert page["items"][0]["name"]=="orders" and "private-body" not in str(page)
                request(query,body|dict(role="SOURCE"),reader,400)
                request(query,body|dict(accessVersion="stale"),reader,403)
                if name=="events":
                    progress=dict(revision=row["revision"],accessVersion=version,
                                  resource=dict(kind="STREAM",name="orders",offset=0))
                    assert entries()[name]["nativeRead"]["groupProgress"]
                    cursor=entries()[name]["nativeRead"]["messageCursor"] | dict(topic="orders")
                    sample=dict(revision=row["revision"],accessVersion=version,cursor=cursor)
                    page=request(query,sample,reader)
                    assert page["results"][0]["rows"]==[["0",first_id,first_id.split("-")[0],"17"]]
                    assert "private-body" not in str(page)
                    request(query,sample|dict(body=True),reader,400)
                    request(query,sample|dict(accessVersion="stale"),reader,403)
                    result=request(query,progress,reader)
                    assert result["items"][0]["name"]=="existing" and "private-body" not in str(result)
                if name=="cache":
                    expected=row["revision"] if prefix=="/api/" else row["archiveRevision"]
                    for action in ("archive","restore"):
                        saved=request(base+"/"+action,dict(expectedRevision=expected))
                        if prefix!="/api/": expected=saved["archiveRevision"]
                    request(preview,draft,writer,403)
                    act(writer,"EXECUTE",403)
                    request(query,body,reader,403)
                    assert [entry["id"] for entry in request(prefix+"query-connections",actor=writer)["connections"]]==["cache"]
        assert docker("exec",cid,"redis-cli","GET","fixture:1")=="visible"
        print("PASS restart recovery before approval, after approval and after writes, scalar submit, review, direct execution, audit, CAS conflict, isolation, replay and revocation")


if __name__=="__main__":
    main(sys.argv[1])
