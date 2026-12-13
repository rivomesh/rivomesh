#!/usr/bin/env python3
"""Verify fixed Ratis peers on separate Docker endpoints with mutual TLS."""
import argparse
import base64
import hashlib
import json
from pathlib import Path
import secrets
import ssl
import subprocess
import tempfile
import time

NODES = ("mesh-a", "mesh-b", "mesh-c")
PORT = 19111


def run(*args, check=True, timeout=60, input=None):
    return subprocess.run(args, check=check, capture_output=True, text=True,
                          stdin=subprocess.DEVNULL if input is None else None, input=input, timeout=timeout)


def until(label, predicate):
    for _ in range(60):
        if predicate():
            print("PASS", label, flush=True)
            return
        time.sleep(1)
    raise AssertionError(label)


def certificates(root, nodes, hosts=None):
    ca = root / "ca.pem"
    signer = root / "ca.key"
    run("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256", "-days", "2",
        "-subj", "/CN=RivoMesh local network fixture", "-keyout", str(signer), "-out", str(ca))
    for node in nodes:
        home = root / node
        home.mkdir(mode=0o755)
        (home / "ca.pem").write_bytes(ca.read_bytes())
        key = home / "peer.key"
        csr = root / (node + ".csr")
        ext = root / (node + ".ext")
        ext.write_text(f"subjectAltName=DNS:{node if hosts is None else hosts[node]}\nextendedKeyUsage=serverAuth,clientAuth\n")
        run("openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes", "-sha256", "-subj", "/CN=" + node,
            "-keyout", str(key), "-out", str(csr))
        run("openssl", "x509", "-req", "-CA", str(ca), "-CAkey", str(signer), "-CAcreateserial",
            "-days", "2", "-sha256", "-in", str(csr), "-extfile", str(ext), "-out", str(home / "peer.pem"))
        # The real image runs under a nonroot UID. The test key stays private on the host.
        key.chmod(0o644)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--image", default="rivomesh:dev-latest")
    parser.add_argument("--managed-access", action="store_true")
    parser.add_argument("--pin-peer-certificates", action="store_true")
    args = parser.parse_args()
    artifact = args.artifact.resolve(strict=True)
    tag = "rivomesh-ratis-network-" + secrets.token_hex(4)
    names = {node: tag + "-" + node for node in NODES}
    token = secrets.token_hex(24)
    setup_code, password = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    command_key = base64.b64encode(secrets.token_bytes(32)).decode()
    started = []

    def docker(*options, **kwargs):
        return run("docker", *options, **kwargs)

    def request(node, path, authenticated=False):
        headers = ["-H", "Authorization: Bearer " + token] if authenticated else []
        result = docker("exec", names[node], "curl", "-fsS", "--max-time", "4", *headers,
                        "http://127.0.0.1:8080/" + path, check=False)
        return json.loads(result.stdout) if result.returncode == 0 else {}

    def ready(node):
        return request(node, "readyz").get("status") == "UP"

    def identity(node, path, body=None, cookie=None, csrf=None):
        headers = ["-H", "Cookie: " + cookie] if cookie else []
        if body is not None:
            headers += ["-H", "Origin: http://127.0.0.1:8080", "-H", "Content-Type: application/json",
                        "-H", "X-Request-ID: fixture_" + secrets.token_hex(10), "--data-binary", "@-"]
        result = docker("exec", "-i", names[node], "curl", "--max-time", "15", "-sS", "--include", *headers,
                        *(["-H", "X-CSRF-Token: " + csrf] if csrf else []), "http://127.0.0.1:8080/" + path,
                        input=json.dumps(body) if body is not None else None)
        lines = result.stdout.splitlines()
        session = next((line.split(":", 1)[1].strip().split(";", 1)[0]
                        for line in lines if line.lower().startswith("set-cookie:")), None)
        return int(lines[0].split()[1]), json.loads(lines[-1]), session

    def claim():
        if request("mesh-c", "api/setup") != {"managed": True, "required": True}:
            raise AssertionError("Fresh cluster did not offer setup")
        enrollment = {"id": "fixture-admin", "code": setup_code, "password": password}
        if identity("mesh-a", "api/setup", enrollment)[0] != 201 or identity("mesh-b", "api/setup", enrollment)[0] != 409:
            raise AssertionError("Cluster did not commit setup exactly once")
        status, logged_in, cookie = identity("mesh-b", "api/session/password", {"id": "fixture-admin", "password": password})
        if status != 200 or not cookie or logged_in.get("id") != "fixture-admin":
            raise AssertionError("Another entry refused the shared administrator")
        status, accounts, _ = identity("mesh-c", "api/accounts", cookie=cookie)
        if status != 200 or accounts.get("authority") != "SHARED":
            raise AssertionError("The third entry did not accept the replicated session")
        new_admin = {"id": "fixture-api", "role": "ADMIN", "token": token, "enabled": True,
                     "expectedRevision": accounts["revision"]}
        if identity("mesh-c", "api/accounts", new_admin, cookie, logged_in["csrfToken"])[0] != 201:
            raise AssertionError("An authenticated peer could not change shared accounts")
        if identity("mesh-b", "api/session", cookie=cookie)[0] != 401:
            raise AssertionError("An old cookie survived an authorization revision change")
        print("PASS one-time setup, shared password login and cross-node revocation", flush=True)

    with tempfile.TemporaryDirectory(prefix="rivomesh-ratis-network-", dir=artifact.parent) as directory:
        root = Path(directory)
        identities = [*NODES, "outsider"] if args.pin_peer_certificates else NODES
        certificates(root, identities)
        pins = {}
        if args.pin_peer_certificates:
            for node in NODES:
                pem = (root / node / "peer.pem").read_text()
                pins[node] = hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem)).hexdigest()
            for label in ("pem", "key"):
                original = root / "outsider" / f"peer.{label}"
                (root / "mesh-b" / f"outsider.{label}").write_bytes(original.read_bytes())
        docker("network", "create", tag)
        try:
            for node in NODES:
                home = root / node
                platform = {
                    "bind": "127.0.0.1", "port": 8080, "authToken": "${RIVOMESH_TEST_TOKEN}",
                    "tasksDirectory": "/tmp/tasks", "dataDirectory": "/tmp/mesh-data",
                    "cluster": {"id": tag, "nodeId": node, "heartbeatMillis": 300, "leaseMillis": 5000,
                                "ratis": {"peerAddresses": {peer: f"{peer}:{PORT}" for peer in NODES},
                                          "commandKey": "${RIVOMESH_TEST_COMMAND_KEY}",
                                          "tls": {"certificate": "peer.pem", "privateKey": "peer.key", "caCertificate": "ca.pem"}}},
                }
                if args.pin_peer_certificates:
                    platform["cluster"]["ratis"]["tls"]["peerCertificateSha256"] = pins
                if args.managed_access:
                    del platform["authToken"]
                    platform["accessMode"] = "MANAGED"
                    platform["sessions"] = {"secureCookie": False}
                    platform["cluster"]["ratis"].update(managedAccess=True,
                        bootstrapCodeSha256=hashlib.sha256(setup_code.encode()).hexdigest())
                (home / "platform.json").write_text(json.dumps(platform))
                docker("run", "-d", "--name", names[node], "--network", tag, "--network-alias", node,
                       "--no-healthcheck", "--memory", "512m",
                       "--mount", f"type=bind,source={artifact},target=/candidate.jar,readonly",
                       "--mount", f"type=bind,source={home},target=/fixture,readonly",
                       "-e", "RIVOMESH_TEST_TOKEN=" + token, "-e", "RIVOMESH_TEST_COMMAND_KEY=" + command_key,
                       "--entrypoint", "java", args.image, "-Xmx180m", "-XX:ActiveProcessorCount=2",
                       "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn",
                       "-jar", "/candidate.jar", "serve", "/fixture/platform.json")
                started.append(names[node])
            until("three TLS-only peers share one control quorum on distinct container addresses",
                  lambda: all(ready(node) for node in NODES))
            if args.managed_access:
                claim()
            until("each entry reports the same three registered nodes",
                  lambda: all({row["id"] for row in request(node, "api/nodes", True).get("nodes", [])
                               if row.get("state") == "HEALTHY"} == set(NODES) for node in NODES))

            handshake = ("exec", "-i", names["mesh-b"], "openssl", "s_client", "-brief", "-tls1_2",
                         "-connect", f"mesh-a:{PORT}", "-servername", "mesh-a", "-verify_hostname", "mesh-a",
                         "-verify_return_error", "-CAfile", "/fixture/ca.pem")
            authenticated = docker(*handshake, "-cert", "/fixture/peer.pem", "-key", "/fixture/peer.key", check=False)
            if authenticated.returncode or "Verification: OK" not in authenticated.stderr:
                raise AssertionError("An authenticated peer could not verify the server identity")
            rejected = docker(*handshake, check=False)
            if rejected.returncode == 0 or "CONNECTION ESTABLISHED" in rejected.stderr:
                raise AssertionError("The network listener accepted TLS without a client certificate")
            print("PASS matching peer certificates connect and unauthenticated TLS is refused", flush=True)
            if args.pin_peer_certificates:
                outside = docker("exec", "-i", names["mesh-b"], "curl", "--http2", "--max-time", "6", "-sS", "-i",
                                 "--cacert", "/fixture/ca.pem", "--cert", "/fixture/outsider.pem",
                                 "--key", "/fixture/outsider.key", "-H", "Content-Type: application/grpc",
                                 "--data-binary", "@-", f"https://mesh-a:{PORT}/ratis.grpc.AdminProtocolService/groupList",
                                 input="\x00" * 5, check=False)
                if outside.returncode or "grpc-status: 7" not in outside.stdout.lower():
                    raise AssertionError("Raft accepted a certificate signed by the fixture CA outside its pinned membership")
                print("PASS a CA-signed certificate outside the admitted fingerprints cannot call the Raft API", flush=True)
            expected_raft = {"voters": 3, "requiredQuorum": 2, "transport": "MTLS"}
            if any(request(node, "api/nodes", True).get("raft") != expected_raft for node in NODES):
                raise AssertionError("Peers reported different quorum or transport metadata")
            print("PASS all entries report three voters, a two-vote majority and mutual TLS", flush=True)

            docker("stop", "-t", "5", names["mesh-c"])
            until("the remaining two containers keep quorum", lambda: all(ready(node) for node in NODES[:2]))
            docker("start", names["mesh-c"])
            until("the restarted container rejoins using its original local state", lambda: ready("mesh-c"))
            if args.managed_access:
                if request("mesh-c", "api/setup") != {"managed": True, "required": False}:
                    raise AssertionError("A restart re-opened cluster setup")
                status, profile, _ = identity("mesh-c", "api/session/password", {"id": "fixture-admin", "password": password})
                if status != 200 or profile.get("id") != "fixture-admin":
                    raise AssertionError("Restart lost the original account")
                print("PASS restore the original shared administrator after a peer restart", flush=True)
        except BaseException:
            for name in started:
                log = docker("logs", "--tail", "25", name, check=False)
                print(name, log.stderr.replace(token, "[redacted]").replace(command_key, "[redacted]").replace(setup_code, "[redacted]").replace(password, "[redacted]"), flush=True)
            raise
        finally:
            if started:
                docker("rm", "-f", *started, check=False)
            docker("network", "rm", tag, check=False)


if __name__ == "__main__":
    main()
