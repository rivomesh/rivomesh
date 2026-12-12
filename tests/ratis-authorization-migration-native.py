#!/usr/bin/env python3
"""Verify the authorization migration fence against a live dynamic-voter Ratis group."""
import argparse
import base64
import hashlib
import json
from pathlib import Path
import runpy
import secrets
import ssl
import subprocess
import tempfile
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

ROOT = Path(__file__).resolve().parent
fixtures = runpy.run_path(str(ROOT / "connection-workspace-native.py"))
network = runpy.run_path(str(ROOT / "ratis-network.py"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--java-home", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="ratis-auth-migration-") as workspace:
        run_fixture(args, Path(workspace))


def run_fixture(args, home):
    node = "localhost"
    network["certificates"](home, [node])
    port, peer = (fixtures["reserve_port"]() for _ in range(2))
    origin = f"http://127.0.0.1:{port}"
    config = home / "platform.json"
    opener = build_opener(ProxyHandler({}))
    code = secrets.token_urlsafe(32)
    password = secrets.token_hex(24)
    recovery = secrets.token_urlsafe(32)
    command = base64.b64encode(secrets.token_bytes(32)).decode()
    certificate = home / node / "peer.pem"
    pin = hashlib.sha256(ssl.PEM_cert_to_DER_cert(certificate.read_text())).hexdigest()
    process = None
    session_headers = {}

    def start(roster):
        nonlocal process
        config.write_text(json.dumps({
            "bind": "127.0.0.1", "port": port, "accessMode": "MANAGED",
            "dataDirectory": str(home / "data"), "tasksDirectory": str(home / "tasks"),
            "sessions": {"secureCookie": False, "publicOrigin": origin},
            "cluster": {
                "id": "dynamic-auth-migration-fixture", "nodeId": node,
                "heartbeatMillis": 350, "leaseMillis": 6000, "authorizationMigrationNodes": roster,
                "ratis": {
                    "peerAddresses": {node: f"localhost:{peer}"}, "dynamicVoters": True,
                    "managedAccess": True, "commandKey": command,
                    "bootstrapCodeSha256": hashlib.sha256(code.encode()).hexdigest(),
                    "recoveryCodeSha256": hashlib.sha256(recovery.encode()).hexdigest(),
                    "tls": {"certificate": str(certificate), "privateKey": str(home / node / "peer.key"),
                            "caCertificate": str(home / node / "ca.pem"), "peerCertificateSha256": {node: pin}},
                },
            },
        }))
        with (home / "controller.log").open("a") as log:
            process = subprocess.Popen([args.java_home / "bin/java", "-Xmx196m", "-XX:ActiveProcessorCount=2",
                                        "-jar", args.artifact.resolve(), "serve", config], stdout=log, stderr=log)
        try:
            fixtures["wait_for"](lambda: request("/readyz", anonymous=True), lambda reply: reply[0] == 200,
                                 "Dynamic voter is not ready")
        except AssertionError as failure:
            log = (home / "controller.log").read_text().splitlines()
            raise AssertionError([line for line in log if line.startswith(("Exception in thread", "Caused by:"))][-8:]) from failure

    def stop():
        nonlocal process
        if process and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=12)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        process = None

    def request(path, body=None, method=None, anonymous=False):
        headers = {} if anonymous else dict(session_headers)
        if body is not None:
            headers.update({"Origin": origin, "Content-Type": "application/json",
                            "X-Request-ID": "dynamic_" + secrets.token_hex(16)})
        req = Request(origin + path, data=json.dumps(body).encode() if body is not None else None,
                      headers=headers, method=method)
        try:
            reply = opener.open(req, timeout=15)
        except HTTPError as error:
            reply = error
        with reply:
            return reply.status, json.load(reply), reply.headers

    def checked(path, body=None, method=None, status=200, anonymous=False):
        code, response, headers = request(path, body, method, anonymous)
        assert code == status, (path, status, code, response.get("code"))
        return response, headers

    def sign_in():
        session, headers = checked("/api/session/password", {"id": "fixture-admin", "password": password}, anonymous=True)
        session_headers["Cookie"] = headers.get("Set-Cookie").split(";")[0]
        session_headers["X-CSRF-Token"] = session["csrfToken"]

    try:
        start([node, "missing"])
        checked("/api/setup", {"code": code, "id": "fixture-admin", "password": password}, status=201, anonymous=True)
        sign_in()
        route = "/api/accounts/authorization-migration"
        blocked, _ = checked(route)
        assert not blocked["eligible"] and blocked["blocker"] == "ACCOUNT_MIGRATION_VOTER_CONFIGURATION_CHANGED"
        checked(route, {"expectedRevision": blocked["expectedRevision"]}, status=409)
        stop()
        start([node])
        sign_in()
        ready, _ = checked(route)
        assert ready["eligible"] and ready["formatVersion"] == 1
        applied, _ = checked(route, {"expectedRevision": ready["expectedRevision"]})
        assert applied["formatVersion"] == 2
        sign_in()
        directory, _ = checked("/api/accounts")
        assert directory["revision"] == applied["revision"]
        assert checked("/api/cluster/audit?action=ACCOUNT_MIGRATE_ROLES")[0]["events"]
        print("PASS dynamic Ratis rejects a mismatched roster and commits conversion with the confirmed membership")
    finally:
        stop()


if __name__ == "__main__":
    main()
