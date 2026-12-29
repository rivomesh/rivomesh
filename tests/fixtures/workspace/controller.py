"""Disposable loopback-only controller fixture."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener


@contextmanager
def controller(jar,driver=None,*,browser=False):
    with tempfile.TemporaryDirectory() as temp, socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()
        admin, viewer = secrets.token_hex(24), secrets.token_hex(24)
        directory = Path(temp)
        config = directory / "config.json"
        settings = {"sessions": dict(enabled=True, publicOrigin=f"http://127.0.0.1:{port}",
                                     secureCookie=False, allowInsecureHttp=True)} if browser else {}
        config.write_text(json.dumps(dict(**settings,bind="127.0.0.1", port=port, authToken=admin,
                          users=[dict(id="visitor", role="VIEWER", token=viewer)],
                          dataDirectory=str(directory/"data"), tasksDirectory=str(directory/"tasks"))))
        opener = build_opener(ProxyHandler({}))

        revisions={}

        def request(path, payload=None, actor=admin, status=200, method=None):
            headers = {"Authorization": "Bearer "+actor, "Content-Type": "application/json",
                       "X-Request-ID": secrets.token_hex(12)}
            if actor in revisions:
                headers["X-Authorization-Revision"]=revisions[actor]
                headers["X-Rivomesh-Tenant"]="default"
            req = Request(f"http://127.0.0.1:{port}"+path, headers=headers, method=method,
                          data=json.dumps(payload).encode() if payload else None)
            try:
                response = opener.open(req, timeout=15)
            except HTTPError as error:
                response = error
            with response:
                value = json.load(response)
                assert response.status == status, (path,response.status,value.get("code") if isinstance(value,dict) else "unexpected list")
                return value

        launch=["-jar",jar] if driver is None else ["-cp",str(jar)+os.pathsep+str(driver),"io.github.rivomesh.Main"]
        def start():
            process = subprocess.Popen(["java", "-Xmx192m", *launch, "serve", config],
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                for _ in range(100):
                    assert process.poll() is None, "Controller startup failed"
                    try:
                        request("/readyz")
                        return process
                    except URLError:
                        time.sleep(.2)
                raise TimeoutError("Controller not ready")
            except BaseException:
                process.terminate()
                process.wait(timeout=15)
                raise

        def migrate(*actors):
            nonlocal process
            data=directory/"data"
            (data/"managed-files").mkdir(exist_ok=True,mode=0o700)
            for tool,options in (("TenantMigration", ["legacy-admin","TOKEN"]),("TenantRoleMigration",[])):
                process.terminate()
                process.wait(timeout=15)
                destination=directory/tool
                out=subprocess.run(["java","-cp",jar,"io.github.rivomesh.platform."+tool,data,destination,*options],
                                   capture_output=True,timeout=30,check=True)
                if out.stdout.strip()!=b"TENANT_ROLES_CURRENT":
                    shutil.copyfile(destination/"controller.candidate",data/"controller.json")
                process=start()
                request("/api/accounts")
            for actor in (admin,*actors):
                revisions[actor]=request("/api/session/tenants/default",actor=actor)["revision"]

        def restart(*, crash=False):
            nonlocal process
            if crash:
                process.kill()
            else:
                process.terminate()
            process.wait(timeout=15)
            process=start()

        if browser: request.testAdmin=admin
        request.url=f"http://127.0.0.1:{port}"
        request.restart=restart
        request.migrate=migrate
        process=start()
        try:
            yield request,viewer
        finally:
            process.terminate()
            process.wait(timeout=15)
