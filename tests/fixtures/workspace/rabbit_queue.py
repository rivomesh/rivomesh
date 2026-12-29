"""Create a disposable management endpoint. Never use an existing broker."""
import base64, json, os, secrets, subprocess, sys, time
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import URLError

def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()

secret = secrets.token_hex(24)
image = "rabbitmq:4.1-management-alpine"
cid = docker("run","-d","-p","127.0.0.1::5672","-p","127.0.0.1::15672","-p","127.0.0.1::5552","-e","RABBITMQ_DEFAULT_USER=probe",
             "-e","RABBITMQ_DEFAULT_PASS="+secret,image)
try:
    url = "http://" + docker("port",cid,"15672/tcp")
    def api(path,method="GET",body=None):
        headers = {"Authorization":"Basic "+base64.b64encode(("probe:"+secret).encode()).decode(),
                   "Content-Type":"application/json"}
        req = Request(url+"/api/"+path,headers=headers,method=method,
                      data=None if body is None else json.dumps(body).encode())
        with urlopen(req,timeout=4) as result:
            return json.loads(result.read() or b"null")
    def wait(read):
        for _ in range(60):
            try:
                if value := read(): return value
            except (URLError, OSError): pass
            time.sleep(1)
        raise TimeoutError("RabbitMQ fixture")
    print(wait(lambda:api("overview"))["rabbitmq_version"])
    docker("exec",cid,"rabbitmq-plugins","enable","rabbitmq_stream")
    port = docker("port",cid,"5552/tcp").split(":")[-1]
    api("queues/%2F/events","PUT",dict(durable=True,auto_delete=False,arguments={"x-queue-type":"stream"}))
    api("queues/%2F/filled","PUT",dict(durable=True,auto_delete=False,arguments={"x-queue-type":"stream"}))
    assert api("exchanges/%2F/amq.default/publish","POST",
               dict(properties={},routing_key="filled",payload="sample",payload_encoding="string"))["routed"]
    api("exchanges/%2F/sales","PUT",dict(type="topic",durable=True,auto_delete=False,arguments={}))
    queue = "queues/%2F/inbox"
    api(queue,"PUT",dict(durable=True,auto_delete=False,arguments={}))
    api("bindings/%2F/e/sales/q/inbox","POST",dict(routing_key="order.*",arguments={}))
    assert api("exchanges/%2F/sales/publish","POST",
               dict(properties={},routing_key="order.created",payload="fixture",payload_encoding="string"))["routed"]
    wait(lambda:api(queue).get("messages_ready")==1)
    wait(lambda:api("exchanges/%2F/sales").get("message_stats",{}).get("publish_in")==1)
    subprocess.run(["java","-cp",sys.argv[1],str(Path(__file__).with_name("RabbitDirectoryProbe.java")),url],
                   timeout=90,env=dict(os.environ,QUEUE_TEST_SECRET=secret,STREAM_TEST_PORT=port),check=True)
    from controller import controller
    with controller(sys.argv[1], driver=".") as (request, _):
        base = "/api/connections/sales"
        saved = request("/api/connections", dict(id="sales", name="sales", product="RABBITMQ",
                        endpoint="amqp://"+docker("port",cid,"5672/tcp")+"/%2F", username="probe",
                        credential=secret, roles={"SOURCE":{"rabbitQueue":{"adminUrl":url}}}), status=201)
        assert "workspaceReadCapability" not in saved
        token = secrets.token_hex(24)
        def account(path, **fields):
            request("/api/accounts"+path, dict(expectedRevision=request("/api/accounts")["revision"], **fields),
                    method="PUT" if path.endswith("grants") else "POST", status=200 if path else 201)
        account("/activate")
        account("", id="observer", role="MEMBER", enabled=True, token=token)
        account("/observer/grants", grants=[dict(permission="WORKSPACE_READ",scope="ALL",resourceIds=[])])
        version = request("/api/query-connections",actor=token)["connections"][0]["nativeRead"]["version"]
        entry, = request("/api/query-connections", actor=token)["connections"]
        assert entry["nativeRead"]["messageDirectory"] and not entry["nativeRead"].get("messageCursor")
        endpoint = base+"/query/native"
        for kind, name, expected in [("ROOT","","inbox"), ("QUEUE","inbox","order.*"), ("EXCHANGE","sales","inbox")]:
            body = dict(revision=saved["revision"],accessVersion=version,resource=dict(kind=kind,name=name,offset=0))
            assert expected in json.dumps(request(endpoint,body,token))
        request(endpoint,body|dict(accessVersion="stale"),token,403)
        print("PASS RabbitMQ directory, queue and exchange routes, stale version")
    assert api(queue)["messages_ready"]==1 and api(queue)["consumers"]==0
finally:
    docker("rm","-fv",cid)
