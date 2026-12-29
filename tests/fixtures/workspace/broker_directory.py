"""Isolated directory tests. Only publish randomly allocated loopback ports."""
from pathlib import Path
import os, sys, socket, subprocess, time, secrets, tempfile, contextlib
from concurrent.futures import ThreadPoolExecutor
here=Path(__file__).resolve().parent
sys.path.insert(0,str(here.parents[1]))
import classic_fixture as classic, artemis_fixture as art, rocket_fixture as rocket

def docker(*args):
    return subprocess.check_output(["docker",*args],text=True,timeout=100).strip()

def check_api(product,port,secret):
    from controller import controller
    kind,endpoint,username,role={
        "classic":("ACTIVEMQ_CLASSIC","activemq://127.0.0.1:61616","admin",
                   dict(classic=dict(brokerName=classic.BROKER,adminUrl=f"http://127.0.0.1:{port}/api/jolokia"))),
        "artemis":("ACTIVEMQ_ARTEMIS",f"artemis://127.0.0.1:{port}","rivomesh",dict(artemis=dict(brokerName=art.BROKER))),
        "rocket":("ROCKETMQ",f"rocketmq://127.0.0.1:{port}","",dict(rocketmq=dict(cluster=rocket.CLUSTER,broker=rocket.BROKER,endpoints=[])))
    }[product]
    with controller(sys.argv[1],driver=here) as (request,_):
        payload=dict(id="sample",name="sample",product=kind,endpoint=endpoint,username=username,roles={"SOURCE":role})
        if username: payload["credential"]=secret
        row=request("/api/connections",payload,status=201)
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
                row=request(prefix+"connections")["connections"][0]
            base=prefix+"connections/sample"
            entry=next(x for x in request(prefix+"query-connections",actor=reader)["connections"] if x["id"]=="sample")
            assert entry["nativeRead"]["messageDirectory"]
            version=entry["nativeRead"]["version"]
            body=dict(revision=row["revision"],accessVersion=version,resource=dict(kind="ROOT",name="",offset=0))
            query=base+"/query/native"
            page=request(query,body,reader)
            found=next(x for x in page["items"] if x["name"]=="Orders")
            body["resource"].update(kind=found["kind"],name="Orders")
            assert request(query,body,reader)["items"][0]["fields"]
            request(query,body|dict(accessVersion="stale"),reader,403)
            print("PASS",product,prefix,"connection ACL, directory, detail and stale version")

def test(product):
    secret=secrets.token_hex(16)
    with contextlib.ExitStack() as stack:
        work=Path(stack.enter_context(tempfile.TemporaryDirectory()))
        def run(*args):
            cid=docker("run","-d",*args)
            stack.callback(docker,"rm","-fv",cid)
            return cid
        def port(cid,p):
            return docker("port",cid,str(p)+"/tcp").split(":")[-1]
        if product=="classic":
            with socket.socket() as sock:
                sock.bind(("127.0.0.1",0))
                p=str(sock.getsockname()[1])
            mounts=classic.configuration(work,"http://127.0.0.1:"+p,secret,secrets.token_hex(16))
            xml=work/"activemq.xml"
            xml.write_text(xml.read_text().replace("<destinationPolicy>",'<destinations><queue physicalName="Orders"/></destinations><destinationPolicy>'))
            cid=run("-p","127.0.0.1:"+p+":8161",*[v for m in mounts for v in ("-v",m)],classic.IMAGE)
        elif product=="artemis":
            xml=work/"broker.xml"
            xml.write_text(art.BROKER_SETTINGS.read_text().replace("</core>",'<addresses><address name="Orders"><anycast><queue name="Orders"/></anycast></address></addresses></core>'))
            cid=run("-p","127.0.0.1::61616","-v",str(xml)+":"+art.CONFIG+":ro",
                    *[v for k,x in dict(art.ENVIRONMENT,ARTEMIS_PASSWORD=secret).items() for v in ("-e",k+"="+x)],art.IMAGE)
            p=port(cid,61616)
        else:
            network="dir-"+secrets.token_hex(5)
            docker("network","create",network)
            stack.callback(docker,"network","rm",network)
            cid=run("--network",network,"--network-alias","rocketnamesrv","-p","127.0.0.1::9876","-e","JAVA_OPT_EXT="+rocket.NAME_MEMORY,rocket.IMAGE,"sh","mqnamesrv")
            p=port(cid,9876)
            broker=run("--network",network,"--network-alias","rocketbroker","-v",str(rocket.BROKER_SETTINGS)+":"+rocket.CONFIG+":ro",
                       "-e","JAVA_OPT_EXT="+rocket.BROKER_MEMORY,rocket.IMAGE,"sh","mqbroker","-c",rocket.CONFIG)
        for _ in range(60):
            try:
                with socket.create_connection(("127.0.0.1",int(p)),timeout=1): break
            except OSError: time.sleep(1)
        # A forwarded port can accept TCP while the broker is still booting.
        if product=="classic":
            import http.client
            deadline=time.monotonic()+180
            while time.monotonic()<deadline:
                connection=http.client.HTTPConnection("127.0.0.1",int(p),timeout=3)
                try:
                    connection.request("GET","/api/jolokia/version")
                    if connection.getresponse().status in (200,401,403):
                        break
                except (OSError,http.client.HTTPException):
                    pass
                finally:
                    connection.close()
                time.sleep(1)
            else:
                raise TimeoutError("ActiveMQ Classic admin listener")
        else:
            service,marker=(broker,"boot success") if product=="rocket" else (cid,"AMQ221007")
            deadline=time.monotonic()+180
            while time.monotonic()<deadline:
                log=subprocess.check_output(["docker","logs",service],stderr=subprocess.STDOUT,text=True,timeout=20)
                if marker in log:
                    break
                time.sleep(2)
            else:
                raise TimeoutError(product+" broker startup")
        if product=="rocket":
            result=docker("exec",broker,"sh","mqadmin","updateTopic","-n","rocketnamesrv:9876","-b","rocketbroker:10911","-t","Orders","-r","2","-w","3")
            if "success" not in result: raise AssertionError(result[-300:])
        subprocess.run(["java","-cp",sys.argv[1],str(here/"BrokerDirectoryProbe.java"),product,p],
                       env=dict(os.environ,TEST_SECRET=secret),check=True,timeout=60)
        check_api(product,p,secret)

def check_inquiry(classpath, sdk):
    from controller import controller
    with controller(classpath,driver=here) as (request,_):
        row=request("/api/connections",dict(id="testmq",name="testmq",product="IBM_MQ",
                    endpoint="ibmmq://127.0.0.1:1414/QM1/APP.SVRCONN",username="app",credential="fixture",
                    roles={"SOURCE":{}}),status=201)
        assert "workspaceReadCapability" not in row
        result=request("/api/v1/connections/testmq/messages",
                       dict(revision=row["revision"],resource=dict(kind="ROOT",name="",offset=0)),status=200 if sdk else 409)
        if sdk: assert result["items"][0]["kind"]=="QUEUE_LOOKUP"
        else: assert result["code"]=="MESSAGE_DIRECTORY_SDK_UNAVAILABLE"
        print("PASS IBM directory HTTP, SDK present",sdk)

if __name__=="__main__":
    with ThreadPoolExecutor(3) as pool:
        list(pool.map(test,sys.argv[2:] or ["classic","artemis","rocket"]))
