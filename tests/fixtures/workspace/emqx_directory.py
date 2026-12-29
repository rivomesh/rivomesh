from controller import controller
import sys,os,secrets,socket,time,urllib.request,base64,json
from nosql import instance,docker
secret=secrets.token_hex(24)
key='testkey1234567890'
def broker():
    return instance('emqx/emqx:5.8.8',18083,'-c','echo "$BOOT" >/tmp/api-keys; unset BOOT; exec /usr/bin/docker-entrypoint.sh /opt/emqx/bin/emqx foreground',options=('--entrypoint','/bin/sh','-p','127.0.0.1::1883','-e','BOOT','-e','EMQX_API_KEY__BOOTSTRAP_FILE=/tmp/api-keys'),env=os.environ|dict(BOOT=key+':'+secret))
def subscriber(cid):
    port=int(docker('port',cid,'1883').split(':')[-1])
    s=socket.create_connection(('127.0.0.1',port),5)
    s.sendall(bytes.fromhex('101100044d515454040200780005')+b'probe')
    assert s.recv(4,socket.MSG_WAITALL)==bytes.fromhex('20020000')
    s.sendall(bytes.fromhex('820900010004')+b'rm/+'+b'\x01')
    assert s.recv(5,socket.MSG_WAITALL)==bytes.fromhex('9003000101')
    for i in range(50):
        topic=f'rm/{i:02d}'.encode()
        s.sendall(bytes.fromhex('820a00020005')+topic+b'\x01')
        assert s.recv(5,socket.MSG_WAITALL)==bytes.fromhex('9003000201')
    return s
def api(port,path):
    auth=base64.b64encode((key+':'+secret).encode()).decode()
    return json.load(urllib.request.urlopen(urllib.request.Request(f'http://127.0.0.1:{port}/api/v5/'+path,headers={'Authorization':'Basic '+auth}),timeout=3))
def ready(port):
    for i in range(180):
        try: return api(port,'nodes')
        except Exception as e:
            if i==179:raise
            time.sleep(1)

with broker() as (cid,port):
    ready(port)
    kind,endpoint,username,role,product="EMQX",f"http://127.0.0.1:{port}",key,{},"EMQX"
    with subscriber(cid) as client, controller(sys.argv[1],driver=".") as (request,_):
        payload=dict(id="sample",name="sample",product=kind,endpoint=endpoint,username=username,roles={"SOURCE":role})
        if username: payload["credential"]=secret
        row=request("/api/connections",payload,status=201)
        mqtt=request("/api/connections",payload|dict(id="mqtt",name="mqtt",endpoint="mqtt://127.0.0.1:1883",
                     username="fixture",credential=secrets.token_hex(20)),status=201)
        assert not mqtt.get("workspaceReadCapability")
        reader=secrets.token_hex(24)
        def account(path,**body):
            request("/api/accounts"+path,dict(expectedRevision=request("/api/accounts")["revision"],**body),
                    method="PUT" if path.endswith("/grants") else "POST",status=201 if not path else 200)
        account("/activate")
        account("",id="reader",role="MEMBER",enabled=True,token=reader)
        account("/reader/grants",grants=[dict(permission="WORKSPACE_READ",scope="SELECTED",resourceIds=["sample"])])
        for prefix in ("/api/","/api/tenants/default/"):
            if prefix!="/api/":
                request.migrate(reader)
                row=next(x for x in request(prefix+"connections")["connections"] if x["id"]=="sample")
            base=prefix+"connections/sample"
            entry=next(x for x in request(prefix+"query-connections",actor=reader)["connections"] if x["id"]=="sample")
            assert entry["nativeRead"]["messageDirectory"]
            version=entry["nativeRead"]["version"]
            body=dict(revision=row["revision"],accessVersion=version,resource=dict(kind="ROOT",name="",offset=0))
            query=base+"/query/native"
            page=request(query,body,reader)

            assert {x["kind"] for x in page["items"]}=={"NODES","METRICS","CLIENTS","SUBSCRIPTIONS","ROUTES"}
            for item in page["items"]:
                section=item["kind"]
                body["resource"].update(kind=section,name=item["name"])
                result=request(query,body,reader)
                rows=result["items"]
                if section in ("ROUTES","SUBSCRIPTIONS"):
                    assert len(rows)==50 and result["next"]==50
                    tail=request(query,body|dict(resource=body["resource"]|dict(offset=50)),reader)
                    assert len(tail["items"])==1 and not tail.get("next")
                    rows+=tail["items"]
                    assert len({r["name"] for r in rows})==51
                    rows=[r for r in rows if r["name"]=="rm/+"]

                assert len(rows)==1,section
                fields=rows[0]["fields"]
                assert not {"password","username","ip_address","log_path","sys_path"} & fields.keys()
                if section=="CLIENTS": assert rows[0]["name"]=="probe" and fields["subscriptions_cnt"]=="51",fields
                if section=="SUBSCRIPTIONS": assert rows[0]["name"]=="rm/+" and fields["clientid"]=="probe" and fields["qos"]=="1"
                if section=="ROUTES": assert rows[0]["name"]=="rm/+" and fields["node"]!="MISSING"
                if section=="METRICS": assert fields["messages.received"].isdigit(),fields
                if section=="NODES": assert "5.8.8" in fields["version"],fields
                print("PASS",prefix,section)
            client.sendall(bytes.fromhex('c000'))
            assert client.recv(2,socket.MSG_WAITALL)==bytes.fromhex('d000')
            request(query,body|dict(accessVersion="stale"),reader,403)
            print("PASS",product,prefix,"connection ACL, directory, detail and stale version")
