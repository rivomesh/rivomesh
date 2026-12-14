#!/usr/bin/env python3
"""Verify the same frozen core with and without a separately built Provider."""

import argparse
import base64
import hashlib
import http.server
import json
import os
from pathlib import Path
import re
import runpy
import secrets
import socket
import shutil
import subprocess
import threading
import urllib.error
import urllib.request
import uuid
import zipfile

helpers = runpy.run_path(str(Path(__file__).with_name("message-connector-legacy.py")))
command,wait_for,stop,port = (helpers[name] for name in ("command","wait_for","stop","port"))
ROOT = Path(__file__).resolve().parents[1]
PRODUCT = "RIVOMESH_HTTP_RECEIPT"
LOOPBACK = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class DurableReceiver:
    def __init__(self, path):
        self.path = path
        self.data = json.loads(path.read_text()) if path.exists() else {}
        self.lock = threading.Lock()
        self.fail_ack_once = False
        self.repeat_writes = 0
        receiver = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self): self.handle_request()
            def do_PUT(self): self.handle_request()
            def log_message(self,*args): pass

            def handle_request(self):
                length = int(self.headers.get("Content-Length",0))
                if not 0 <= length <= 1024*1024:
                    self.send_error(413)
                    return
                message = self.rfile.read(length) if length else b""
                with receiver.lock:
                    code,body = receiver.reply(self.command,self.path,self.headers.get("X-Rivomesh-Binding"),message)
                body = body.encode()
                self.send_response(code)
                self.send_header("Content-Length",str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1",0),Handler)
        self.thread = threading.Thread(target=self.server.serve_forever,daemon=True)
        self.thread.start()

    @property
    def origin(self):
        return f"http://127.0.0.1:{self.server.server_port}"

    def save(self):
        temporary = self.path.with_suffix(".tmp")
        with temporary.open("w") as stream:
            json.dump(self.data,stream)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(self.path)

    def reply(self, method, path, binding, message):
        if method=="GET" and path=="/v1/capabilities":
            return 200,"HTTP_RECEIPT_V1"
        match = re.fullmatch(r"/v1/namespaces/([a-z][a-z0-9-]{0,62})(?:/events/([A-Za-z0-9_-]{1,1400}))?",path)
        if not match or not binding:
            return 404,"missing"
        namespace,event = match.groups()
        state = self.data.get(namespace)
        if not state and not event and method=="PUT":
            state = self.data[namespace] = {"id":str(uuid.uuid4()),"binding":binding,"events":{}}
            self.save()
        if state is None:
            return 404,"missing"
        if state["binding"]!=binding:
            return 409,"ownership"
        if event is None:
            return 200,state["id"]
        previous = state["events"].get(event)
        if method=="GET":
            return (200,previous["hash"]) if previous else (404,"missing")
        digest=hashlib.sha256(message).hexdigest()
        if previous:
            self.repeat_writes+=1
            return (200,digest) if previous["hash"]==digest else (409,"event changed")
        state["events"][event]={"hash":digest,"event":json.loads(message)}
        self.save()
        if self.fail_ack_once:
            self.fail_ack_once=False
            return 503,"retry"
        return 200,digest

    def events(self):
        with self.lock:
            return list(self.data.get("managed-test",{}).get("events",{}).values())

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


def launch(java, core, platform, log, plugin=None, mode="serve"):
    classpath = os.pathsep.join(map(str, [core,plugin] if plugin else [core]))
    with log.open("w") as target:
        return subprocess.Popen([java,"-cp",classpath,"io.github.rivomesh.Main",mode,str(platform)],
                                cwd=ROOT,stdout=target,stderr=subprocess.STDOUT)


def auth_request(origin, token, path, value=None):
    body = None if value is None else json.dumps(value).encode()
    headers = {"Authorization":"Bearer "+token,"X-Request-ID":uuid.uuid4().hex}
    if body is not None:
        headers["Content-Type"]="application/json"
    request = urllib.request.Request(origin+path,data=body,headers=headers)
    with LOOPBACK.open(request,timeout=8) as response:
        return json.load(response)


def check_logo(origin, logo):
    assert re.fullmatch(r"/connector-logo/[A-Z0-9_]+/[0-9a-f]{64}\.png",logo),logo
    with LOOPBACK.open(origin+logo,timeout=8) as response:
        body=response.read()
        assert response.headers["Content-Type"]=="image/png" and response.headers["X-Content-Type-Options"]=="nosniff"
        assert "immutable" in response.headers["Cache-Control"]
        assert hashlib.sha256(body).hexdigest()==Path(logo).stem


def free_origin():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1",0))
        return f"http://127.0.0.1:{listener.getsockname()[1]}"


def verify_agent_mismatch(java, core, plugin, output, token, mysql_port, password, destination, config):
    control_origin,agent_origin=free_origin(),free_origin()
    cluster={"id":"receipt-provider-roles","url":f"jdbc:mysql://127.0.0.1:{mysql_port}/spi_control",
             "username":"root","password":password,"driver":"com.mysql.cj.jdbc.Driver","namespace":"spi_control",
             "sharedAccess":True,"sharedTasks":True,"separateExecution":True,
             "taskKey":base64.b64encode(secrets.token_bytes(32)).decode(),"heartbeatMillis":300,"leaseMillis":6000}

    def start_node(node, role, mode, origin, artifact):
        platform=output/(node+".json")
        platform.write_text(json.dumps({"bind":"127.0.0.1","port":int(origin.rsplit(":",1)[1]),
            "authToken":token,"tasksDirectory":str(output/(node+"-tasks")),"dataDirectory":str(output/(node+"-state")),
            "pollMillis":300,"sessions":{"secureCookie":False},
            "cluster":{**cluster,"nodeId":node,"role":role,"advertiseUrl":origin}}))
        platform.chmod(0o600)
        process=launch(java,core,platform,output/(node+("-with-provider" if artifact else "")+".log"),artifact,mode)
        try:
            wait_for(node+" not ready",lambda: auth_request(origin,token,"/readyz"))
            return process
        except BaseException:
            stop(process)
            raise
        finally:
            platform.unlink(missing_ok=True)

    def api(path, body=None):
        return auth_request(control_origin,token,path,body)

    def submit(task_id):
        candidate=json.loads(json.dumps(config))
        candidate.update(pipelineId=task_id,nodeId="agent")
        candidate["targets"][0]["connectorOptions"]["receiptNamespace"]="separate-agent"
        src=api("/api/connections/cluster-source")
        dst=api("/api/connections/cluster-receiver")
        accepted=api("/api/v1/tasks",{"ownerNodeId":"agent","config":candidate,"bindings":{
            "source":{"id":src["id"],"revision":src["revision"],"role":"SOURCE"},
            "targets":{"external":{"id":dst["id"],"revision":dst["revision"],"role":"SINK"}}}})
        assert accepted["ownerNodeId"]=="agent",accepted

    control=agent=None
    try:
        control=start_node("management","CONTROLLER","serve",control_origin,plugin)
        agent=start_node("agent","AGENT","agent",agent_origin,None)
        wait_for("Agent was not registered",lambda: any(row["role"]=="AGENT" for row in api("/api/nodes")["nodes"]))
        api("/api/connections",{"id":"cluster-source","name":"Cluster fixture MySQL","product":"MYSQL",
            "endpoint":f"jdbc:mysql://127.0.0.1:{mysql_port}/fixture","username":"root","credential":password,
            "roles":{"SOURCE":{}}})
        api("/api/connections",{"id":"cluster-receiver","name":"Cluster receipt receiver","product":PRODUCT,
            "endpoint":destination,"roles":{"SINK":{}}})
        submit("missing-agent-provider")

        def mismatch():
            task=api("/api/tasks/missing-agent-provider")
            for operation in task["operations"]:
                if operation.get("code")=="MESSAGE_CONNECTOR_NOT_INSTALLED":
                    return operation["status"]
            if any(operation["status"]=="SUCCEEDED" for operation in task["operations"]):
                raise AssertionError("Agent without the provider accepted the task")

        observed=wait_for("Agent did not report its missing provider",mismatch)
        assert observed in ("REJECTED","FAILED"),observed
        stop(agent)
        agent=start_node("agent","AGENT","agent",agent_origin,plugin)
        submit("aligned-agent-provider")
        task=wait_for("Agent with the provider did not admit the task",lambda: next(
            (operation for operation in api("/api/tasks/aligned-agent-provider")["operations"]
             if operation["status"]=="SUCCEEDED"),None))
        assert task is not None
        return {"missingProvider":"MESSAGE_CONNECTOR_NOT_INSTALLED","matchingProvider":"SUCCEEDED"}
    finally:
        if agent is not None:
            stop(agent)
        if control is not None:
            stop(control)


def build_missing_sdk_variant(java, core, plugin, output):
    classes = output / "sdk-fixture"
    classes.mkdir()
    service = "META-INF/services/io.github.rivomesh.api.ConnectorProvider"
    wrapper = "io.github.rivomesh.fixture.MissingSdkMessageProvider"
    javac = str(Path(java).with_name("javac"))
    command(javac,"--release","21","-cp",os.pathsep.join(map(str,(core,plugin))),
            "-d",str(classes),str(ROOT/"tests/MissingSdkMessageProvider.java"))
    definition = wrapper.replace(".","/")+".class"
    artifact = output / "missing-sdk.jar"
    with zipfile.ZipFile(plugin) as original, zipfile.ZipFile(artifact,"w") as variant:
        for item in original.infolist():
            if item.filename != service:
                variant.writestr(item,original.read(item.filename))
        variant.write(classes/definition,definition)
        variant.writestr(service,wrapper+"\n")
    return artifact


def main():
    global PRODUCT
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java",required=True)
    parser.add_argument("--core",type=Path,required=True)
    parser.add_argument("--plugin",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--chrome")
    parser.add_argument("--product", default=PRODUCT)
    parser.add_argument("--external-core", action="store_true", help="The core excludes bundled executable product modules")
    parser.add_argument("--agent",action="store_true",help="Check different Controller and Agent classpaths")
    args=parser.parse_args()
    if not re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", args.product):
        parser.error("Invalid fixture product ID")
    PRODUCT=args.product
    core, plugin, out = (path.resolve() for path in (args.core,args.plugin,args.output))
    out.mkdir(parents=True,exist_ok=True)
    core_hash=hashlib.file_digest(core.open("rb"),"sha256").hexdigest()
    with zipfile.ZipFile(plugin) as archive:
        resource = f"META-INF/rivomesh/product-details/{PRODUCT}.json"
        product_details = json.loads(archive.read(resource)) if resource in archive.namelist() else None
    token,password=secrets.token_hex(24),secrets.token_hex(16)
    receiver=DurableReceiver(out/"receiver.json")
    mysql="rm-spi-external-"+secrets.token_hex(4)
    origin=free_origin()
    listen=int(origin.rsplit(":",1)[1])
    platform=out/"platform.json"
    platform.write_text(json.dumps({"bind":"127.0.0.1","port":listen,"authToken":token,
        "tasksDirectory":str(out/"tasks"),"dataDirectory":str(out/"controller"),"pollMillis":500,
        "sessions":{"secureCookie":False}}))
    platform.chmod(0o600)
    process=None
    started_mysql=False
    mysql_data=out/"mysql-fixture-data"

    def api(path, value=None):
        try:
            return auth_request(origin,token,path,value)
        except urllib.error.HTTPError as failure:
            raise RuntimeError(f"{path} returned {failure.code}: {failure.read().decode()}") from failure

    def run(label, installed):
        artifact = plugin if installed is True else installed or None
        child=launch(args.java,core,platform,out/(label+".log"),artifact)
        try:
            wait_for(label+" controller not ready",lambda: api("/readyz"))
            return child
        except BaseException:
            stop(child)
            raise

    def browser(mode):
        result=subprocess.run(["node",str(ROOT/"tests/ui/browser-message-provider.mjs"),args.chrome,origin,
            receiver.origin,str(out/"browser-plan.png"),mode], cwd=ROOT,
            env={**os.environ,"RM_PROVIDER_BROWSER_TOKEN":token,"RM_MESSAGE_FIXTURE_PRODUCT":PRODUCT},
            text=True,capture_output=True,timeout=100)
        if result.returncode != 0:
            raise RuntimeError(result.stderr)
        return result.stdout.strip()

    def sql(statement, check=True):
        return command("docker","exec","-e",f"MYSQL_PWD={password}",mysql,"mysql","-h127.0.0.1","-uroot",
                       "-Nse",statement,check=check)

    try:
        process=run("without-provider",False)
        default_catalog={row["id"]:row for row in api("/api/connection-products")}
        assert PRODUCT not in default_catalog
        assert all(row["id"] != PRODUCT for row in api("/api/capabilities") if row["registered"])
        native_logo = (default_catalog.get("NATS_JETSTREAM", {}).get("messageConnector") or {}).get("logo")
        assert bool(native_logo) != args.external_core
        if native_logo:
            check_logo(origin,native_logo)
        stop(process)

        mysql_data.mkdir()
        command("docker","run","-d","--name",mysql,"-p","127.0.0.1::3306","-e",f"MYSQL_ROOT_PASSWORD={password}",
                "-v",str(mysql_data)+":/var/lib/mysql",
                "-e","MYSQL_ROOT_HOST=%","mysql:8.4.13","--server-id=72","--log-bin=mysql-bin",
                "--gtid-mode=ON","--enforce-gtid-consistency=ON","--binlog-row-image=FULL")
        started_mysql=True
        wait_for("MySQL was not ready",lambda: sql("SELECT 1",check=False).returncode==0,seconds=120)
        sql("CREATE DATABASE fixture; CREATE TABLE fixture.orders (id int PRIMARY KEY, note varchar(50));"
            " INSERT INTO fixture.orders VALUES (1,'snapshot');")
        mysql_port=port(mysql,3306)
        process=run("with-provider",True)
        catalog={row["id"]:row for row in api("/api/connection-products")}
        definition=catalog[PRODUCT]["messageConnector"]
        assert definition["options"][0]["key"]=="receiptNamespace" and definition["available"]
        check_logo(origin,definition["logo"])
        capability = next(row for row in api("/api/capabilities") if row["id"] == PRODUCT and row["role"] == "SINK")
        assert capability["registered"]
        if product_details:
            assert all(capability["productDetails"][key] == value for key, value in product_details.items())
        source=api("/api/connections",{"id":"fixture-source","name":"Fixture MySQL","product":"MYSQL",
            "endpoint":f"jdbc:mysql://127.0.0.1:{mysql_port}/fixture","username":"root","credential":password,"roles":{"SOURCE":{}}})
        config={"formatVersion":1,"pipelineId":"provided-target","nodeId":"console-worker",
            "source":{"type":"MYSQL","clusterId":"fixture","serverId":901373,"expectedVersion":"8.4"},
            "databases":["fixture"],"sourceTables":{"fixture":["orders"]},
            "targets":[{"id":"external","product":PRODUCT,"mappings":{"fixture":"orders"},
                        "connectorOptions":{"receiptNamespace":"managed-test"}}],
            "journal":{"mode":"LOCAL","path":str(out/"cli-journal")}}

        def write_cli_config():
            cli=json.loads(json.dumps(config))
            cli["source"].update({"host":"127.0.0.1","port":mysql_port,"username":"root","password":password})
            cli["targets"][0]["url"]=receiver.origin
            cli_path=out/"check-task.json"
            cli_path.write_text(json.dumps(cli))
            cli_path.chmod(0o600)
            return cli_path

        cli_path=write_cli_config()
        classpath=os.pathsep.join(map(str,(core,plugin)))
        check=command(args.java,"-cp",classpath,"io.github.rivomesh.Main","check",str(cli_path))
        assert PRODUCT in check.stdout
        missing=command(args.java,"-jar",str(core),"check",str(cli_path),check=False)
        assert missing.returncode and "MESSAGE_CONNECTOR_NOT_INSTALLED" in missing.stderr
        worker_without_provider=command(args.java,"-jar",str(core),"run",str(cli_path),check=False)
        assert worker_without_provider.returncode and "MESSAGE_CONNECTOR_NOT_INSTALLED" in worker_without_provider.stderr
        unsupported=json.loads(cli_path.read_text())
        unsupported["targets"][0]["syncMode"]="SNAPSHOT_ONLY"
        cli_path.write_text(json.dumps(unsupported))
        for action in ("check","run"):
            result=command(args.java,"-cp",classpath,"io.github.rivomesh.Main",action,str(cli_path),check=False)
            assert result.returncode and "MESSAGE_CONNECTOR_PROFILE_UNSUPPORTED" in result.stderr, result.stderr
        cli_path.unlink()
        config["journal"].pop("path")
        browser_result=None
        if args.chrome:
            browser_result=browser("wizard")
            destination=api("/api/connections/fixture-receiver")
        else:
            destination=api("/api/connections",{"id":"fixture-receiver","name":"Receipt receiver","product":PRODUCT,
                "endpoint":receiver.origin,"roles":{"SINK":{}}})
            api("/api/v1/tasks",{"config":config,"bindings":{
                "source":{"id":source["id"],"revision":source["revision"],"role":"SOURCE"},
                "targets":{"external":{"id":destination["id"],"revision":destination["revision"],"role":"SINK"}}}})
        request={"expectedRevision":destination["revision"],"role":"SINK"}
        stop(process)
        missing_sdk=build_missing_sdk_variant(args.java,core,plugin,out)
        process=run("provider-without-sdk",missing_sdk)
        result=api("/api/connections/fixture-receiver/test",request)
        assert "MESSAGE_CONNECTOR_DEPENDENCY_UNAVAILABLE" in json.dumps(result), result
        stop(process)
        process=run("provider-with-sdk-ready",True)
        result=api("/api/connections/fixture-receiver/test",request)
        assert "CONNECTION_REACHABLE" in json.dumps(result), result
        task=api("/api/tasks/provided-target")
        assert task["targetType"]==PRODUCT
        api("/api/tasks/provided-target/actions",{"action":"START","expectedRevision":task["revision"]})
        wait_for("Provider did not publish its snapshot",lambda: any(row["event"].get("kind")=="SNAPSHOT_END" for row in receiver.events()))
        receiver.fail_ack_once=True
        sql("INSERT INTO fixture.orders VALUES (2,'retry');")

        def ack_after(value):
            task=api("/api/tasks/provided-target")
            state=task.get("status") or {}
            acknowledged=(state.get("subscriptions") or [{}])[0].get("acknowledged",0)
            return task if task.get("statusAvailable") and acknowledged>value else None

        task=wait_for("Provider did not confirm after a lost acknowledgment",lambda: ack_after(0))
        assert receiver.repeat_writes>0
        before=task["status"]["subscriptions"][0]["acknowledged"]
        stop(process)
        sql("INSERT INTO fixture.orders VALUES (3,'restart');")
        process=run("with-provider-restart",True)
        task=wait_for("Independent worker did not resume the external target",lambda: ack_after(before))
        after=task["status"]["subscriptions"][0]["acknowledged"]
        stop(process)
        event_count=len(receiver.events())
        process=run("saved-task-without-provider",False)
        unavailable=api("/api/tasks")
        blocked=next(row for row in unavailable["tasks"] if row["id"]=="provided-target")
        assert blocked["configurationReadOnly"] and blocked["workerState"]=="START_BLOCKED", blocked
        assert blocked["workerErrorCode"]=="MESSAGE_CONNECTOR_NOT_INSTALLED", blocked
        assert blocked["configurationVersion"]==task["configurationVersion"] and not blocked["workerSlotOccupied"], blocked
        assert len(receiver.events())==event_count
        stop(process)
        no_logo=out/"no-logo.jar"
        with zipfile.ZipFile(plugin) as original,zipfile.ZipFile(no_logo,"w") as variant:
            for item in original.infolist():
                if item.filename!="META-INF/rivomesh/http-receipt/logo.png":
                    variant.writestr(item,original.read(item.filename))
        process=run("provider-without-logo",no_logo)
        no_logo_catalog={row["id"]:row for row in api("/api/connection-products")}
        assert not no_logo_catalog[PRODUCT]["messageConnector"]["logo"]
        assert native_logo == (no_logo_catalog.get("NATS_JETSTREAM", {}).get("messageConnector") or {}).get("logo")
        fallback_result=browser("missingLogo") if args.chrome else None
        resumed=wait_for("Restored provider did not retain its checkpoint",lambda: ack_after(after-1))
        assert resumed["status"]["subscriptions"][0]["acknowledged"]==after
        assert len(receiver.events())==event_count
        agent_result=None
        if args.agent:
            stop(process)
            process=None
            sql("CREATE DATABASE spi_control")
            agent_result=verify_agent_mismatch(args.java,core,plugin,out,token,mysql_port,password,receiver.origin,config)
        assert hashlib.file_digest(core.open("rb"),"sha256").hexdigest()==core_hash
        (out/"external-evidence.json").write_text(json.dumps({
            "coreSha256":core_hash,"pluginSha256":hashlib.file_digest(plugin.open("rb"),"sha256").hexdigest(),
            "product":PRODUCT,"nativeLogo":native_logo,
            "externalLogo":definition["logo"],"repeatedConfirmedWrites":receiver.repeat_writes,
            "ackBeforeRestart":before,"ackAfterRestart":after,"missingLogoFallback":True,
            "savedTaskWithoutProvider":"MESSAGE_CONNECTOR_NOT_INSTALLED",
            "workerWithoutProvider":"MESSAGE_CONNECTOR_NOT_INSTALLED",
            "missingSdk":"MESSAGE_CONNECTOR_DEPENDENCY_UNAVAILABLE",
            "unsupportedProfile":"MESSAGE_CONNECTOR_PROFILE_UNSUPPORTED",
            "browser":browser_result,"browserFallback":fallback_result,"agent":agent_result},indent=2)+"\n")
        print(f"EXTERNAL_MESSAGE_PROVIDER_RESUMED {before} -> {after}",flush=True)
    finally:
        if process is not None:
            stop(process)
        receiver.close()
        (out/"check-task.json").unlink(missing_ok=True)
        platform.unlink(missing_ok=True)
        if started_mysql:
            command("docker","rm","-f","-v",mysql,check=False)
        if mysql_data.is_dir(): shutil.rmtree(mysql_data)


if __name__=="__main__":
    main()
