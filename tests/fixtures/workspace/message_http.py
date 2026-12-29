"""Read only message metadata through a disposable local controller."""
import json
import secrets
import os
import subprocess
from pathlib import Path
from controller import controller


def verify(jar, product, endpoint, options, cursor, expected):
    chrome = os.environ.get("RIVOMESH_TEST_CHROME")
    with controller(jar, browser=bool(chrome or os.environ.get("RM_EXPORT_CHROME"))) as (request,viewer):
        saved = request("/api/connections", dict(id="events", name="events", product=product, endpoint=endpoint,
                        username="", roles={"SOURCE":options}),status=201)
        path = "/api/v1/connections/events/messages"
        body = dict(revision=saved["revision"],cursor=cursor)
        request(path,body,viewer,403)
        request(path,body | {"body": True},status=400)
        request(path,body | {"cursor":cursor | {"groupId":"verification"}},status=400)
        request(path,body | {"cursor":cursor | {"limit":26}},status=400)
        def directory(kind="ROOT", name=""):
            data=dict(revision=saved["revision"], resource=dict(kind=kind,name=name,offset=0))
            request(path,data,viewer,403)
            request(path,data | {"groupId":"x"},status=400)
            result=request(path,data)
            assert "observedAt" in result and len(result["items"]) <= 50
            return {item["name"]:item for item in result["items"]}
        topics=directory()
        if product=="PULSAR":
            assert "public" in topics
            assert "public/default" in directory("TENANT","public")
            topics=directory("NAMESPACE","public/default")
        assert cursor["topic"] in topics
        details=directory("TOPIC",cursor["topic"])
        if product=="PULSAR":
            assert details["verification"]["fields"]["backlog"]=="1"
        else:
            assert int(details["0"]["fields"]["endOffset"]) >= 2
        def topic_page(topic,offset):
            return request(path,dict(revision=saved["revision"],resource=dict(kind="TOPIC",name=topic,offset=offset)))
        if product=="KAFKA":
            def check_boundary(route,context,actor=None):
                import base64
                for offset,size in enumerate((5999,6000,6001)):
                    position=dict(topic="boundary",partition=0,position=str(offset),limit=1)
                    payload=context|dict(cursor=position)
                    response=request(route,payload,actor) if actor else request(route,payload)
                    rows=response["results"][0]["rows"]
                    assert len(rows)==1 and len(rows[0])==4
                    assert int(rows[0][1])==offset and int(rows[0][3])==size
                    encoded=json.dumps(response)
                    for secret in (b"fixture-private",bytes([size%256])*12):
                        assert base64.b64encode(secret).decode() not in encoded
                    assert "fixture-private" not in encoded and "base64" not in encoded and len(encoded)<4096
            check_boundary(path,body)
            first=topic_page("paged",0)
            assert first["next"]==50
            last=topic_page("paged",first["next"])
            assert not last.get("next") and len(last["items"])==1
            partitions=first["items"]+last["items"]
            assert [p["name"] for p in partitions]==list(map(str,range(51)))
            assert all(p["fields"]["earliestOffset"]==p["fields"]["endOffset"]=="0" for p in partitions)
            assert not topic_page("paged",51)["items"]
        elif product=="PULSAR":
            tail=topic_page(cursor["topic"],1)
            assert [i["name"] for i in tail["items"]]==["verification"]
            assert not tail.get("next") and tail["items"][0]["fields"]["consumers"]=="0"
        print("PASS",product,"directory page boundaries and zero metrics")
        request(path,body|dict(sample="RAW"),status=400)
        request(path,body|dict(sample="MASKED"),viewer,403)
        masked=request(path,body|dict(sample="MASKED"))["results"][0]
        assert masked["columns"][-2:]==["masked_sample","clipped"]
        assert masked["rows"] and all(set(row[4])<=set("•{}[],:…") or row[4] in
            ("[binary]","[empty]","[null]") for row in masked["rows"])
        page = request(path,body)["results"][0]
        assert page["columns"] == ["partition","position","timestamp_ms","bytes"]
        assert [int(row[3]) for row in page["rows"]] == expected
        assert "base64" not in json.dumps(page)
        print("PASS",product,"HTTP metadata, viewer denial and strict cursor")

        # A connection reader can browse metadata until the role grant is revoked.
        token=secrets.token_hex(24)
        def account(suffix, method="POST", status=200, **data):
            return request("/api/accounts"+suffix,dict(expectedRevision=request("/api/accounts")["revision"],**data),
                           method=method,status=status)
        account("/activate")
        account("",status=201,id="observer",role="MEMBER",enabled=True,token=token)
        account("/observer/grants","PUT",grants=[dict(permission="WORKSPACE_READ",scope="ALL",resourceIds=[])])
        base="/api/connections/events"
        entry,=request("/api/query-connections",actor=token)["connections"]
        version=entry["nativeRead"]["version"]
        assert entry["nativeRead"]["messageDirectory"]
        endpoint=base+"/query/native"
        scoped=dict(revision=saved["revision"],accessVersion=version)
        sample_request=scoped|dict(cursor=cursor,sample="MASKED")
        assert request(endpoint,sample_request,token)["results"][0]["rows"]==masked["rows"]
        scope_request=scoped|dict(resource=dict(kind="ROOT",name="",offset=0))
        tree=request(endpoint,scope_request,token)
        assert tree["items"]
        assert request(endpoint,scoped|dict(cursor=cursor),token)["results"][0]["columns"]==page["columns"]
        request(endpoint,scoped|dict(cursor=cursor,body=True),token,400)
        request(path,body,token,403)
        if product=="KAFKA":
            check_boundary(endpoint,scoped,token)
            print("PASS Kafka HTTP boundary sizes, key, header and body isolation")
            progress=dict(kind="TOPIC",name="fixture",offset=0,consumerGroup="verification")
            assert entry["nativeRead"]["groupProgress"]
            def group_page(**changes):
                return request(endpoint,scoped|dict(resource=progress|changes),token)["items"]
            fields=group_page()[0]["fields"]
            assert fields["committedOffset"]=="1" and fields["endOffset"]=="2" and fields["offsetLag"]=="1", fields
            assert group_page(name="paged",offset=50)[0]["fields"]["offsetLag"]=="MISSING"
            request(endpoint,scoped|dict(resource=progress|dict(consumerGroup=" ")),token,400)
            request(endpoint,scoped|dict(resource=progress|dict(kind="ROOT",name="")),token,400)
            print("PASS Kafka group grant, scoped lag and missing commit")
        if os.environ.get('RM_EXPORT_CHROME'):
            from native_export import verify as verify_export
            verify_export(request,product,json.dumps(cursor),page,token)
        if chrome:
            script = Path(__file__).resolve().parents[2] / "ui" / "browser-native-live.mjs"
            subprocess.run(["node", script, chrome, request.url], check=True, timeout=100,
                           env=os.environ | {"FIXTURE_TOKEN":token, "FIXTURE_CURSOR":json.dumps(cursor),
                                             "FIXTURE_SIZES":json.dumps(expected,separators=(",",":"))})
        account("/observer/grants","PUT",grants=[])
        request(endpoint,scope_request,token,403)
        request(endpoint,scoped|dict(cursor=cursor),token,403)
        print("PASS",product,"connection grant, metadata only and revocation")
