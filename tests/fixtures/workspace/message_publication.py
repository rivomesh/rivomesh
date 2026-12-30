"""Publication permissions and previews shared by disposable message brokers."""
import secrets

from controller import controller


def publication_actors(request):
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
    return reader,writer,reviewer,direct


def check_preview(request,prefix,reader,writer,resource,original):
    def access(actor):
        entry,=request(prefix+"query-connections",actor=actor)["connections"]
        return entry["revision"],entry["nativeRead"]
    revision,grant=access(writer)
    assert grant["publishPreview"] and not access(reader)[1].get("publishPreview")
    preview=prefix+"connections/events/query/replacement-preview"
    actions=prefix+"v1/connections/events/write-scalar"
    payload=dict(revision=revision,accessVersion=grant["version"],resource=resource,
                 publish=True,original=original,replacement="隔离测试")
    request(preview,payload,reader,403)
    request(preview,payload|dict(member=True),writer,400)
    request(preview,payload|dict(accessVersion="obsolete"),writer,403)
    request(preview,payload|dict(replacement="字"*2001),writer,400)
    return grant,preview,actions,payload


def publication(jar, product, endpoint, role, resource, partition, *, offsets=False):
    with controller(jar) as (request,_):
        request("/api/connections",dict(id="events",name="events",product=product,
                    endpoint=endpoint,username="",roles={"SOURCE":role}),status=201)
        reader,writer,reviewer,direct=publication_actors(request)
        for prefix in ("/api/","/api/tenants/default/"):
            if prefix!="/api/":
                request.migrate(reader,writer,reviewer,direct)
            grant,preview,actions,payload=check_preview(request,prefix,reader,writer,resource,partition)
            assert grant["publishPartition"]
            request(preview,payload|dict(original="-1"),writer,400)
            request(preview,payload|dict(original="2"),writer,400)
            request(preview,payload|dict(resource="__consumer_offsets"),writer,400)
            plan=request(preview,payload,writer)
            assert plan["paths"]==["SUBMIT"] and "PRODUCE" in plan["preview"]
            def act(actor,operation,status=200):
                return request(actions,dict(operation=operation,id=plan["id"]),actor,status).get("state")
            assert act(writer,"SUBMIT")=="PROPOSED"
            act(writer,"APPROVE",403)
            act(writer,"EXECUTE",409)
            request.restart()
            item=request(actions,dict(operation="LIST"),reviewer)["items"][0]
            assert item["replacement"]==payload["replacement"] and item["original"]==partition
            assert act(reviewer,"APPROVE")=="APPROVED"
            stale=request(preview,payload,direct)
            assert act(writer,"EXECUTE")=="APPLIED"
            act(writer,"EXECUTE",409)
            plan=stale
            assert act(direct,"DIRECT")=="REJECTED"
            plan=request(preview,payload,direct)
            assert act(direct,"DIRECT")=="APPLIED"
            request.restart()
            act(direct,"DIRECT",409)
            plan=request(preview,payload,writer)
            assert act(writer,"SUBMIT")=="PROPOSED"
            assert act(writer,"CANCEL")=="CANCELLED"
            act(writer,"EXECUTE",409)
            if not offsets:
                assert not grant.get("offsetPreview")
                continue
            assert grant["offsetPreview"]
            shift=dict(revision=payload["revision"],accessVersion=grant["version"],resource="fixture",
                       offsetChange=True,original="rewind-test:0:1",replacement="0")
            request(preview,shift,reader,403)
            for invalid in (dict(publish=True),dict(original="rewind-test:0:0"),
                            dict(original="busy:0:1"),dict(original="absent:0:1"),
                            dict(replacement="1"),dict(replacement="3"),dict(original="rewind-test:1:1")):
                request(preview,shift|invalid,writer,400)
            stale=request(preview,shift,direct)
            plan=request(preview,shift,writer)
            assert "REPLAY" in plan["preview"] and plan["paths"]==["SUBMIT"]
            assert act(writer,"SUBMIT")=="PROPOSED"
            act(writer,"APPROVE",403)
            assert act(reviewer,"APPROVE")=="APPROVED"
            assert act(writer,"EXECUTE")=="APPLIED"
            act(writer,"EXECUTE",409)
            plan=stale
            assert act(direct,"DIRECT")=="REJECTED"
            forward=shift|dict(original="rewind-test:0:0",replacement="1")
            plan=request(preview,forward,direct)
            assert "SKIP" in plan["preview"]
            assert act(direct,"DIRECT")=="APPLIED"
            request.restart()
            act(direct,"DIRECT",409)
        if offsets:
            print("PASS Kafka inactive group rewind, approval, forward, stale offset and restart replay")
        print(f"PASS {product.title()} independent approval, submission, execution, stale position and restart replay")
