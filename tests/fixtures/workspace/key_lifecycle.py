"""Run only with granted_read's disposable Redis and scoped identities."""
import json


def exercise(request, redis, base, preview, actions, change, version, reader, writer, direct, reviewer):

    def draft(op, key, kind="string", field="", value=""):
        return dict(lifecycle=True, revision=change["expectedRevision"], accessVersion=version,
                    resource=key, original="none" if op == "CREATE" else kind,
                    replacement=json.dumps([op,kind,field,value]))

    request(preview,draft("CREATE","demo"),reader,403)

    def prepare(*args,actor=direct):
        return request(preview,draft(*args),actor)

    def apply(plan, state="APPLIED"):
        receipt=request(actions,dict(operation="DIRECT",id=plan["id"]),direct)
        assert receipt["state"]==state, receipt["state"]

    plan=prepare("CREATE","demo","string","","first",actor=writer)
    assert redis("EXISTS","demo")=="0"
    for actor,op,state in [(writer,"SUBMIT","PROPOSED"),(reviewer,"APPROVE","APPROVED"),(writer,"EXECUTE","APPLIED")]:
        assert request(actions,dict(operation=op,id=plan["id"]),actor)["state"]==state
    assert redis("GET","demo")=="first"
    stale=prepare("DELETE","demo")
    apply(prepare("EXPIRE","demo","string","","600"))
    assert 0<int(redis("TTL","demo"))<=600
    apply(stale,"REJECTED")
    apply(prepare("PERSIST","demo"))
    assert redis("TTL","demo")=="-1"
    stale=prepare("RENAME","demo","string","","other")
    redis("SET","other","safe")
    apply(stale,"REJECTED")
    assert redis("GET","other")=="safe"
    apply(prepare("RENAME","demo","string","","renamed"))
    assert redis("GET","renamed")=="first" and redis("EXISTS","demo")=="0"
    stale=prepare("DELETE","renamed")
    redis("SET","renamed","second")
    apply(stale,"REJECTED")
    apply(prepare("DELETE","renamed"))
    assert redis("EXISTS","renamed")=="0"
    for kind, size in (("hash","HLEN"),("list","LLEN"),("set","SCARD"),("zset","ZCARD")):
        key="new-"+kind
        indexed=kind in ("hash","zset")
        apply(prepare("CREATE",key,kind,"a" if indexed else "","1"))
        apply(prepare("ADD",key,kind,"b" if indexed else "","2"))
        assert redis(size,key)=="2"
        apply(prepare("REMOVE",key,kind,"b" if indexed else "","" if indexed else "2"))
        assert redis(size,key)=="1"
        apply(prepare("DELETE",key,kind))
        assert redis("EXISTS",key)=="0"
    request(preview,draft("DELETE","other")|dict(accessVersion="stale"),direct,403)
    redis("DEL","other")
    print("PASS Redis key lifecycle, member add/remove, expiry, content drift, rename collision, approval and revocation")
    return version
