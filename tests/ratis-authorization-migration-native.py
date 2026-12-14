#!/usr/bin/env python3
"""Verify the authorization migration fence against a live dynamic-voter Ratis group."""
import argparse
import base64
import hashlib
import json
from pathlib import Path
import runpy
import re
import secrets
import shutil
import signal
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
    parser.add_argument("--previous-artifact", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="ratis-auth-migration-") as workspace:
        if args.previous_artifact is None:
            run_fixture(args, Path(workspace))
        else:
            run_rolling_fixture(args, Path(workspace))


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
        plan, _ = checked(route)
        assert plan["formatVersion"] == 2 and not plan["eligible"]
        rejected, _ = checked(route, {"expectedRevision": plan["expectedRevision"]}, status=409)
        assert rejected["code"] == "ACCOUNT_ROLES_ALREADY_MIGRATED"
        stop()
        start([node])
        sign_in()
        directory, _ = checked("/api/accounts")
        assert directory["revision"] == plan["expectedRevision"] and directory["formatVersion"] == 2
        assert not checked("/api/cluster/audit?action=ACCOUNT_MIGRATE_ROLES")[0]["events"]
        print("PASS fresh dynamic Ratis starts in format 2 and keeps it across restart")
    finally:
        stop()


def run_rolling_fixture(args, home):
    nodes = ("mesh-a", "mesh-b")
    first, second = nodes
    network["certificates"](home, nodes, dict.fromkeys(nodes, "localhost"))
    addresses = {node: f"localhost:{fixtures['reserve_port']()}" for node in nodes}
    entries = {node: f"http://127.0.0.1:{fixtures['reserve_port']()}" for node in nodes}
    bootstrap, recovery, pairing = (secrets.token_urlsafe(32) for _ in range(3))
    password = secrets.token_hex(24)
    command = base64.b64encode(secrets.token_bytes(32)).decode()
    pins = {node: hashlib.sha256(ssl.PEM_cert_to_DER_cert((home / node / "peer.pem").read_text())).hexdigest()
            for node in nodes}
    opener = build_opener(ProxyHandler({}))
    processes, sessions = {}, {}
    migration = "/api/accounts/authorization-migration"
    voters = "/api/nodes/voters"
    audit = "/api/cluster/audit/export?limit=1000"
    current = args.artifact.resolve(strict=True)
    previous = args.previous_artifact.resolve(strict=True)
    with current.open("rb") as candidate_jar, previous.open("rb") as previous_jar:
        assert hashlib.file_digest(candidate_jar, "sha256").digest() != hashlib.file_digest(previous_jar, "sha256").digest()

    def digest(value):
        return hashlib.sha256(value.encode()).hexdigest()

    def request(node, path, body=None, *, method=None, identity=None, headers=None):
        target = entries[node]
        fields = dict(sessions.get(node, {}) if identity is None else identity)
        if body is not None:
            fields.update({"Content-Type": "application/json", "Origin": target,
                           "X-Request-ID": "dynamic_" + secrets.token_hex(16)})
        fields.update(headers or {})
        req = Request(target + path, data=json.dumps(body).encode() if body is not None else None,
                      method=method, headers=fields)
        try:
            reply = opener.open(req, timeout=10)
        except HTTPError as error:
            reply = error
        with reply:
            return reply.status, json.load(reply), reply.headers

    def checked(node, path, body=None, *, status=200, **kwargs):
        code, response, headers = request(node, path, body, **kwargs)
        assert code == status, (node, path, status, code, response.get("code"))
        return response, headers

    def start(node, artifact, root):
        node_home = home / node
        ratis = {"peerAddresses": {first: addresses[first]}, "dynamicVoters": True,
                 "managedAccess": True, "commandKey": command,
                 "bootstrapCodeSha256": digest(bootstrap), "recoveryCodeSha256": digest(recovery),
                 "tls": {"certificate": str(node_home / "peer.pem"), "privateKey": str(node_home / "peer.key"),
                         "caCertificate": str(node_home / "ca.pem"),
                         "peerCertificateSha256": {name: pins[name] for name in {first, node}}}}
        if node == second:
            ratis.update(joinAddress=addresses[node], joinCodeSha256=digest(pairing))
        state = root / node
        config = node_home / "platform.json"
        cluster = {"id": "dynamic-auth-rolling-fixture", "nodeId": node, "heartbeatMillis": 350,
                   "leaseMillis": 8000, "ratis": ratis}
        if artifact == current:
            cluster["authorizationMigrationNodes"] = nodes
        config.write_text(json.dumps({
            "bind": "127.0.0.1", "port": int(entries[node].rsplit(":", 1)[1]), "accessMode": "MANAGED",
            "dataDirectory": str(state / "data"), "tasksDirectory": str(state / "tasks"),
            "sessions": {"secureCookie": False, "publicOrigin": entries[node]},
            "cluster": cluster,
        }))
        config.chmod(0o600)
        with (node_home / "controller.log").open("a") as log:
            processes[node] = subprocess.Popen([args.java_home / "bin/java", "-Xmx196m", "-XX:ActiveProcessorCount=2",
                "-jar", artifact, "serve", config], stdout=log, stderr=log)

    def stop_all():
        for process in processes.values():
            if process.poll() is None:
                process.send_signal(signal.SIGTERM)
        for process in processes.values():
            try:
                process.wait(timeout=12)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        processes.clear()
        sessions.clear()

    def wait_for(label, test):
        try:
            fixtures["wait_for"](test, bool, label)
        except AssertionError as failure:
            # Java startup errors help distinguish a failed pairing from an incompatible artifact.
            def safe_errors(node):
                lines = (home / node / "controller.log").read_text().splitlines()
                return [line.split(":")[0] + (" " + field.group(1) if (field := re.search(
                    r'Unrecognized field "([a-zA-Z]+)"', line)) else "")
                        for line in lines if line.startswith(("Exception in thread", "Caused by:"))][-8:]
            errors = {node: safe_errors(node) for node in processes}
            raise AssertionError(label, errors) from failure

    def ready(node):
        return request(node, "/readyz", identity={})[0] == 200

    def sign_in(node):
        session, headers = checked(node, "/api/session/password",
            {"id": "fixture-admin", "password": password}, identity={})
        sessions[node] = {"Cookie": headers["Set-Cookie"].split(";", 1)[0], "X-CSRF-Token": session["csrfToken"]}

    def full_start(artifact, state):
        for node in nodes:
            start(node, artifact, state)
        wait_for("Two-voter cluster has a confirmed quorum", lambda: all(ready(node) for node in nodes))
        for node in nodes:
            sign_in(node)

    def matches_roster(node):
        return {v["id"] for v in request(node, voters)[1].get("voters", [])} == set(nodes)

    live, preconversion, postconversion = (home / state for state in ("live", "pre", "post"))
    try:
        start(first, previous, live)
        wait_for("Initial older voter becomes ready", lambda: ready(first))
        checked(first, "/api/setup", {"code": bootstrap, "id": "fixture-admin", "password": password},
                status=201, identity={})
        sign_in(first)
        directory, _ = checked(first, "/api/accounts")
        assert directory.get("formatVersion", 1) == 1
        stop_all()
        start(first, current, live)
        wait_for("Upgraded voter restores the older directory", lambda: ready(first))
        sign_in(first)
        blocked, _ = checked(first, migration)
        assert blocked["formatVersion"] == 1 and blocked["blocker"] == "ACCOUNT_MIGRATION_VOTER_CONFIGURATION_CHANGED", blocked
        start(second, previous, live)
        view, _ = checked(first, voters)
        join = {"action": "JOIN", "nodeId": second, "pairingCode": pairing, "certificateSha256": pins[second],
                "address": addresses[second], "expectedRevision": view["revision"]}
        request_id = "join_mixed_artifacts"
        def admit():
            code, response, _ = request(first, voters, join, headers={"X-Request-ID": request_id})
            if code == 409 and response.get("code") == "CONTROL_VOTER_PAIRING_UNAVAILABLE":
                return False
            assert code == 202, (code, response.get("code"))
            return True
        wait_for("Old voter accepts authenticated pairing", admit)
        wait_for("Old voter is admitted and the mixed group converges", lambda:
            ready(second) and matches_roster(first) and request(first, f"{voters}/{request_id}")[1].get("status") == "JOINED")
        sign_in(second)
        wait_for("Migration observes both artifact digests", lambda:
            request(first, migration)[1].get("blocker") == "ACCOUNT_MIGRATION_MIXED_ARTIFACTS")
        blocked, _ = checked(first, migration)
        checked(first, migration, {"expectedRevision": blocked["expectedRevision"]}, status=409)
        pre_dir, _ = checked(first, "/api/accounts")
        old_view, _ = checked(second, "/api/accounts")
        assert pre_dir["formatVersion"] == 1 and old_view["revision"] == pre_dir["revision"]
        pre_audit, _ = checked(first, audit)
        stop_all()
        shutil.copytree(live, preconversion)
        print("PASS a real older voter joins the live mixed group while the authorization conversion stays fenced", flush=True)

        full_start(current, live)
        wait_for("The upgraded group passes the artifact fence", lambda: request(first, migration)[1].get("eligible"))
        conversion, _ = checked(first, migration)
        committed, _ = checked(first, migration, {"expectedRevision": conversion["expectedRevision"]})
        assert committed["formatVersion"] == 2
        sign_in(first)
        sign_in(second)
        role = {"expectedRevision": committed["revision"], "name": "Restored fixture role",
                "grants": [{"permission": "CONNECTORS_READ", "scope": "ALL", "resourceIds": []}], "members": []}
        role_route = "/api/accounts/roles/restore-check"
        role_receipt = {"X-Request-ID": "role_before_cold_backup"}
        after, _ = checked(first, role_route, role, method="PUT", headers=role_receipt)
        post_audit, _ = checked(second, audit)
        stop_all()
        shutil.copytree(live, postconversion)

        full_start(current, postconversion)
        restored, _ = checked(second, "/api/accounts")
        assert restored["revision"] == after["revision"] and restored["formatVersion"] == 2
        assert restored["roles"]["restore-check"]["grants"] == role["grants"]
        through = post_audit["through"]
        restored_audit, _ = checked(first, f"{audit}&through={through}")
        assert restored_audit["throughHash"] == post_audit["throughHash"]
        replayed, _ = checked(second, role_route, role, method="PUT", headers=role_receipt)
        assert replayed["replayed"] and replayed["revision"] == after["revision"]
        stop_all()
        print("PASS cold restore retains converted grants, the mutation receipt and the exported audit boundary hash", flush=True)

        full_start(previous, preconversion)
        restored_old, _ = checked(second, "/api/accounts")
        assert restored_old["revision"] == pre_dir["revision"]
        assert "restore-check" not in restored_old.get("roles", {})
        old_audit, _ = checked(first, f"{audit}&through={pre_audit['through']}")
        assert old_audit["throughHash"] == pre_audit["throughHash"]
        print("PASS the previous artifact starts with the pre-conversion backup and verifies its old audit boundary", flush=True)
    finally:
        stop_all()


if __name__ == "__main__":
    main()
