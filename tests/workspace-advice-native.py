#!/usr/bin/env python3
"""Verify versioned workspace advice and its privacy boundary with a loopback model."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
from threading import Event, Thread
import time
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--java", default="java")
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    token, viewer, delegate, key, operational = (secrets.token_hex(24) for _ in range(5))
    environment = os.environ | {"RM_ADVICE_TOKEN": token, "RM_ADVICE_VIEWER": viewer,
                                "RM_ADVICE_DELEGATE": delegate, "RM_ADVICE_KEY": key}
    model_requests = []
    pause, model_entered, resume = Event(), Event(), Event()
    response = {"syncMode": "SNAPSHOT_AND_INCREMENTAL", "businessStructurePolicy": "USE_EXISTING",
                "tips": ["REVIEW_SOURCE_ACCESS"]}
    report = {"status": "FAIL", "checks": []}
    with arguments.artifact.open("rb") as artifact:
        report["artifactSha256"] = hashlib.file_digest(artifact, "sha256").hexdigest()

    class Stub(BaseHTTPRequestHandler):
        def do_POST(self):
            content = self.rfile.read(int(self.headers["Content-Length"]))
            model_requests.append((self.path, self.headers["Authorization"], json.loads(content)))
            if pause.is_set():
                model_entered.set()
                resume.wait(timeout=5)
            body = json.dumps({"choices": [{"finish_reason": "stop",
                                           "message": {"content": json.dumps(response)}}]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_arguments):
            pass

    stub = ThreadingHTTPServer(("127.0.0.1", 0), Stub)
    thread = Thread(target=stub.serve_forever, daemon=True)
    thread.start()
    try:
        with tempfile.TemporaryDirectory(prefix="rivomesh-workspace-advice-") as directory:
            home = Path(directory)
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                port = listener.getsockname()[1]
            endpoints = ["jdbc:mysql://127.0.0.1:1/mysql_fixture",
                         "jdbc:postgresql://127.0.0.1:1/postgresql_fixture"]
            launcher = home / "platform.json"
            launcher.write_text(json.dumps({
                "authToken": "${RM_ADVICE_TOKEN}", "bind": "127.0.0.1", "port": port,
                "dataDirectory": str(home / "data"), "tasksDirectory": str(home / "tasks"),
                "users": [{"id": "reviewer", "role": "VIEWER", "token": "${RM_ADVICE_VIEWER}"},
                          {"id": "delegate", "role": "ADMIN", "token": "${RM_ADVICE_DELEGATE}"}],
                "workspaceAdvice": {"endpoint": f"http://127.0.0.1:{stub.server_port}/v1/chat/completions",
                                    "model": "local-fixture", "apiKeyEnvironment": "RM_ADVICE_KEY"}}))
            client = build_opener(ProxyHandler({}))

            def request(path, value=None, actor=token, method=None):
                headers = {}
                if actor:
                    headers["Authorization"] = "Bearer " + actor
                if value is not None:
                    headers["Content-Type"] = "application/json"
                    headers["X-Request-ID"] = "fixture_" + secrets.token_hex(8)
                query = Request(f"http://127.0.0.1:{port}" + path, headers=headers, method=method,
                                data=None if value is None else json.dumps(value).encode())
                try:
                    opened = client.open(query, timeout=14)
                except HTTPError as failure:
                    opened = failure
                with opened:
                    return opened.status, json.load(opened)

            with (home / "platform.log").open("w") as log:
                server = subprocess.Popen([arguments.java, "-Xmx192m", "-jar", str(arguments.artifact.resolve()),
                                           "serve", str(launcher)], env=environment, stdout=log, stderr=log)
                try:
                    for attempt in range(80):
                        try:
                            if request("/readyz", actor=None)[0] == 200:
                                break
                        except URLError:
                            pass
                        assert server.poll() is None, "Controller stopped before becoming ready"
                        time.sleep(.25)
                    else:
                        raise AssertionError("Controller startup timed out")

                    route = "/api/v1/workspace/advice"
                    assert request(route) == (200, {"available": True})
                    assert request(route, actor=viewer)[0] == 403
                    fixtures = []
                    for (id, product, endpoint, role) in zip(
                            ["mysql-fixture", "postgresql-fixture"], ["MYSQL", "POSTGRESQL"], endpoints, ["SOURCE", "SINK"]):
                        status, connection = request("/api/connections", {
                            "id": id, "name": "Fixture " + id, "product": product, "endpoint": endpoint,
                            "username": "private_account", "credential": operational, "roles": {role: {}}})
                        assert status == 201, (status, connection)
                        fixtures.append({"id": id, "revision": connection["revision"]})
                    advice = {"consent": True, "intent": "DRAFT", "source": fixtures[0], "sink": fixtures[1],
                              "destinationStructure": "EXISTING"}
                    assert request(route, advice, actor=viewer)[0] == 403
                    status, rejected = request(route, advice | {"consent": False})
                    assert status == 400 and rejected.get("code") == "WORKSPACE_ADVICE_CONSENT_REQUIRED", (status, rejected)
                    assert model_requests == []
                    report["checks"].append("administrator authorization and opt-in before any model call")

                    status, received = request(route, advice)
                    assert status == 200 and received["draft"] == {
                        "syncMode": "SNAPSHOT_AND_INCREMENTAL", "businessStructurePolicy": "USE_EXISTING"}, (status, received)
                    path, auth, model = model_requests[-1]
                    assert path == "/v1/chat/completions" and auth == "Bearer " + key
                    sent = json.dumps(model)
                    for value in ["Fixture ", "private_account", operational, key, *endpoints,
                                  *(item["id"] for item in fixtures), *(item["revision"] for item in fixtures)]:
                        assert value not in sent, "Private values were sent to the model"
                    evidence = json.loads(model["messages"][1]["content"])
                    assert set(evidence) == {"sourceProduct", "sinkProduct", "intent", "destinationStructure",
                                             "signals", "allowedModes", "allowedPolicies"}, evidence
                    assert evidence["sourceProduct"] == "MYSQL" and evidence["sinkProduct"] == "POSTGRESQL"
                    report["checks"].append("minimized typed provider payload and reviewed draft")

                    status, diagnosed = request(route, advice | {"intent": "DIAGNOSE"})
                    assert status == 200 and diagnosed["draft"] is None, (status, diagnosed)
                    signals = json.loads(model_requests[-1][2]["messages"][1]["content"])["signals"]
                    assert signals == [{"role": role, "checkId": "LOGIN", "status": "FAILED"}
                                       for role in ["SOURCE", "SINK"]], signals
                    report["checks"].append("local connection preflight yields only allowlisted diagnostic codes")

                    response["sql"] = "DROP TABLE rejected"
                    status, rejected = request(route, advice)
                    assert status != 200 and rejected.get("code") == "WORKSPACE_ADVICE_MODEL_INVALID", (status, rejected)
                    assert "DROP TABLE" not in json.dumps(rejected)
                    status, tasks = request("/api/tasks")
                    assert status == 200 and tasks["tasks"] == [], tasks
                    report["checks"].append("unsafe model response rejected and no task applied automatically")
                    response.pop("sql")

                    status, accounts = request("/api/accounts")
                    assert status == 200
                    status, activated = request("/api/accounts/activate", {"expectedRevision": accounts["revision"]})
                    assert status == 200, (status, activated)
                    pause.set()
                    with ThreadPoolExecutor(max_workers=1) as workers:
                        pending = workers.submit(request, route, advice, delegate)
                        try:
                            assert model_entered.wait(timeout=5), "The delegated request never reached the provider"
                            status, updated = request("/api/accounts/delegate", {
                                "expectedRevision": activated["revision"], "role": "VIEWER", "enabled": True}, method="PUT")
                            assert status == 200, (status, updated)
                        finally:
                            resume.set()
                        status, revoked = pending.result(timeout=8)
                    assert status in (403, 409) and revoked.get("code") in ("FORBIDDEN", "AUTHORIZATION_CHANGED"), (status, revoked)
                    assert "draft" not in revoked and request(route, advice, actor=delegate)[0] == 403
                    report["checks"].append("in-flight role reduction suppresses delivery and rejects subsequent requests")
                    report["status"] = "PASS"
                finally:
                    server.terminate()
                    try:
                        server.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        server.kill()
                        server.wait()
    finally:
        stub.shutdown()
        stub.server_close()
        thread.join(timeout=5)
        arguments.output.parent.mkdir(parents=True, exist_ok=True)
        arguments.output.write_text(json.dumps(report, indent=2) + "\n")
    print("PASS minimized workspace advice, preflight and local model stub")


if __name__ == "__main__":
    main()
