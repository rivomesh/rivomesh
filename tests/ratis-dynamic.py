#!/usr/bin/env python3
"""Exercise authenticated joins, quorum changes and retired credentials in separate Docker peers."""
import argparse
import base64
import hashlib
import json
from pathlib import Path
import runpy
import secrets
import ssl
import tempfile

BASE = runpy.run_path(str(Path(__file__).with_name("ratis-network.py")))
RUN = BASE["run"]
UNTIL = BASE["until"]
NODES = ["mesh-a", "mesh-b", "mesh-c", "mesh-d", "mesh-e"]
PORT = BASE["PORT"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", required=True, type=Path)
    parser.add_argument("--image", default="rivomesh:dev-latest")
    parser.add_argument("--credentials-only", action="store_true", help="Review TLS and key material on a pinned voter")
    args = parser.parse_args()
    artifact = args.artifact.resolve(strict=True)
    cluster = "rivomesh-dynamic-" + secrets.token_hex(5)
    names = {node: cluster + "-" + node for node in NODES}
    token = secrets.token_hex(24)
    operator = secrets.token_hex(24)
    key = base64.b64encode(secrets.token_bytes(32)).decode()
    codes = {node: secrets.token_urlsafe(32) for node in NODES}
    started = []

    def docker(*options, **kwargs):
        return RUN("docker", *options, **kwargs)

    def api(node, path, data=None, request=None, credential=token):
        headers = ["-H", "Authorization: Bearer " + credential]
        if request:
            headers += ["-H", "X-Request-ID: " + request]
        if data is not None:
            headers += ["-H", "Content-Type: application/json", "--data-binary", "@-"]
        out = docker("exec", "-i", names[node], "curl", "-sS", "--max-time", "14", *headers,
                     "-w", "\n%{http_code}", "http://127.0.0.1:8080/" + path,
                     input=None if data is None else json.dumps(data), check=False)
        if out.returncode:
            return 0, {}
        raw, status = out.stdout.rsplit("\n", 1)
        return int(status), json.loads(raw)

    def verify_status(status, result, code=None):
        actual, payload = result
        if actual != status or code is not None and payload.get("code") != code:
            raise AssertionError(f"Expected {status}/{code}, got {actual}/{payload.get('code')}")
        return payload

    def ready(node):
        return api(node, "readyz")[0] == 200

    route = "api/nodes/voters"

    with tempfile.TemporaryDirectory(prefix="rivomesh-ratis-dynamic-", dir=artifact.parent) as work:
        home = Path(work)
        BASE["certificates"](home, NODES)
        pins = {node: hashlib.sha256(ssl.PEM_cert_to_DER_cert((home / node / "peer.pem").read_text())).hexdigest()
                for node in NODES}
        for node in NODES[-2:]:
            for label in ("pem", "key"):
                (home / NODES[0] / f"{node}.{label}").write_bytes((home / node / f"peer.{label}").read_bytes())

        def launch(node, seed_nodes, join):
            config = {
                "bind": "127.0.0.1", "port": 8080, "authToken": "${RIVOMESH_TEST_TOKEN}",
                "users": [{"id": "read-only-operator", "token": "${RIVOMESH_TEST_OPERATOR}", "role": "OPERATOR"}],
                "tasksDirectory": "/tmp/tasks", "dataDirectory": "/tmp/mesh-data",
                "cluster": {"id": cluster, "nodeId": node, "heartbeatMillis": 300, "leaseMillis": 6000,
                            "ratis": {"peerAddresses": {source: f"{source}:{PORT}" for source in seed_nodes},
                                      "dynamicVoters": True, "commandKey": "${RIVOMESH_TEST_COMMAND_KEY}",
                                      "tls": {"certificate": "peer.pem", "privateKey": "peer.key", "caCertificate": "ca.pem",
                                              "peerCertificateSha256": {source: pins[source] for source in set(seed_nodes) | {node}}}}},
            }
            if join:
                config["cluster"]["ratis"].update(joinAddress=f"{node}:{PORT}",
                                                   joinCodeSha256=hashlib.sha256(codes[node].encode()).hexdigest())
            directory = home / node
            (directory / "platform.json").write_text(json.dumps(config))
            docker("run", "-d", "--name", names[node], "--network", cluster, "--network-alias", node,
                   "--no-healthcheck", "--memory", "512m",
                   "--mount", f"type=bind,source={artifact},target=/candidate.jar,readonly",
                   "--mount", f"type=bind,source={directory},target=/fixture,readonly",
                   "-e", "RIVOMESH_TEST_TOKEN=" + token, "-e", "RIVOMESH_TEST_OPERATOR=" + operator,
                   "-e", "RIVOMESH_TEST_COMMAND_KEY=" + key,
                   "--entrypoint", "java", args.image, "-Xmx200m", "-XX:ActiveProcessorCount=2",
                   "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn", "-jar", "/candidate.jar", "serve", "/fixture/platform.json")
            started.append(names[node])

        def assert_roster(nodes, entries=None):
            target = set(nodes)
            return all({voter["id"] for voter in api(node, route)[1].get("voters", [])} == target
                       and api(node, "api/nodes")[1].get("raft", {}).get("requiredQuorum") == len(target) // 2 + 1
                       for node in (nodes if entries is None else entries))

        docker("network", "create", cluster)
        try:
            launch(NODES[0], NODES[:1], False)
            UNTIL("bootstrap one pinned voting member", lambda: ready(NODES[0]) and assert_roster(NODES[:1]))
            if args.credentials_only:
                node = NODES[0]
                settings = f"api/nodes/{node}/settings"
                credentials = settings + "/credentials/validate"
                UNTIL("voter reports the loaded credential fingerprint", lambda:
                      api(node, settings)[1].get("credentials", {}).get("certificateSha256") == pins[node])
                source = home / node
                candidate = {"commandKey": key, "peerHost": node, "certificate": (source / "peer.pem").read_text(),
                             "privateKey": (source / "peer.key").read_text(), "caCertificate": (source / "ca.pem").read_text()}
                review = verify_status(200, api(node, credentials, candidate, "review_voter_credentials"))
                if not all(review.get(field) is True for field in ("matchesCommandKey", "matchesCertificate", "matchesCa")):
                    raise AssertionError("The reviewed credential set differs from the running voter")
                if key in json.dumps(review) or "PRIVATE KEY" in json.dumps(review):
                    raise AssertionError("The credential review returned secret material")
                verify_status(403, api(node, credentials, candidate, "operator_attempt", operator))
                verify_status(400, api(node, credentials, dict(candidate, peerHost="incorrect.example"),
                                       "incorrect_tls_host"), "RATIS_SETTINGS_CERTIFICATE_HOST_MISMATCH")
                verify_status(400, api(node, credentials, dict(candidate, privateKey=(home / NODES[1] / "peer.key").read_text()),
                                       "incorrect_tls_private"), "RATIS_SETTINGS_CERTIFICATE_INVALID")
                wrong_key = base64.b64encode(secrets.token_bytes(32)).decode()
                verify = verify_status(200, api(node, credentials, {"commandKey": wrong_key}, "different_command_key"))
                if verify.get("matchesCommandKey") is not False:
                    raise AssertionError("A different command key matched the active key")
                same_provider = source / "peer.pem"
                original_pem = same_provider.read_bytes()
                try:
                    same_provider.write_bytes((home / NODES[1] / "peer.pem").read_bytes())
                    verify_status(409, api(node, "api/nodes/recovery-backup", {"nodeId": node, "backupKey": wrong_key},
                                           "reject_changed_mounted_certificate"), "RATIS_RECOVERY_PROFILE_FILES_CHANGED")
                finally:
                    same_provider.write_bytes(original_pem)
                print("PASS active TLS and command key preflight, with wrong material and stale mounted certificate refusal",
                      flush=True)
                return
            original = "join_first_candidate"
            original_body = None
            for size in range(1, len(NODES)):
                voters = NODES[:size]
                node = NODES[size]
                launch(node, voters, True)
                if ready(node):
                    raise AssertionError("Candidate was ready before admission")
                entry = voters[-1]
                state = verify_status(200, api(entry, route))
                plan = {"action": "JOIN", "nodeId": node, "pairingCode": codes[node],
                        "certificateSha256": pins[node], "address": f"{node}:{PORT}", "expectedRevision": state["revision"]}
                request = original if size == 1 else f"join_candidate_{size}"
                if size == 1:
                    original_body = plan.copy()
                    verify_status(403, api(entry, route, plan, request, operator))
                    # Confirm startup of the pairing endpoint by observing an explicit credential rejection.
                    UNTIL("unapproved candidate denies the wrong pairing code", lambda:
                          api(entry, route, dict(plan, pairingCode=secrets.token_urlsafe(32)), request)
                          == (409, {"code": "CONTROL_VOTER_PAIRING_REFUSED"}))
                accepted = api(entry, route, plan, request)
                if accepted[0] == 409 and accepted[1].get("code") == "CONTROL_VOTER_PAIRING_UNAVAILABLE":
                    UNTIL(f"{node} accepts its first-use invitation", lambda: api(entry, route, plan, request)[0] == 202)
                else:
                    verify_status(202, accepted)
                UNTIL(f"join {node} and converge on {size + 1} committed voters",
                      lambda: ready(node) and assert_roster(NODES[:size + 1])
                      and api(node, f"{route}/{request}")[1].get("status") == "JOINED")
                verify_status(202, api(NODES[0], route, plan, request))

            verify_status(202, api(NODES[2], route, original_body, original))
            for index in (4, 3):
                node = NODES[index]
                watchers = NODES[:index]
                entry = watchers[1]
                revision = verify_status(200, api(entry, route))["revision"]
                request = f"remove_candidate_{index}"
                verify_status(202, api(entry, route, {"action": "REMOVE", "nodeId": node, "expectedRevision": revision}, request))
                UNTIL(f"remove {node} and converge on {index} committed voters",
                      lambda: assert_roster(watchers) and api(entry, f"{route}/{request}")[1].get("status") == "REMOVED")
                UNTIL(f"{node} no longer has a usable lease", lambda: not ready(node))
                refused = docker("exec", "-i", names[NODES[0]], "curl", "--http2", "--max-time", "6", "-sS", "-i",
                                 "--cacert", "/fixture/ca.pem", "--cert", f"/fixture/{node}.pem",
                                 "--key", f"/fixture/{node}.key", "-H", "Content-Type: application/grpc",
                                 "--data-binary", "@-", f"https://{NODES[1]}:{PORT}/ratis.grpc.AdminProtocolService/groupList",
                                 input="\x00" * 5)
                if "grpc-status: 7" not in refused.stdout.lower():
                    raise AssertionError("A retired voter certificate still has Raft access")
                print(f"PASS reject the retired certificate for {node}", flush=True)
            docker("stop", "-t", "4", names[NODES[2]])
            UNTIL("three-voter group keeps quorum with one member offline", lambda: assert_roster(NODES[:3], NODES[:2]) and all(ready(node) for node in NODES[:2]))
            docker("start", names[NODES[2]])
            UNTIL("restarted voter rejoins the retained three-member group", lambda: assert_roster(NODES[:3]))
        except Exception:
            for name in started:
                output = docker("logs", "--tail", "30", name, check=False)
                logs = output.stdout + output.stderr
                for secret in (token, operator, key, *codes.values()):
                    logs = logs.replace(secret, "[fixture secret]")
                print(name, logs, flush=True)
            raise
        finally:
            if started:
                docker("rm", "-f", *started, check=False)
            docker("network", "rm", cluster, check=False)
            containers = docker("ps", "-a", "--filter", f"name={cluster}", "--format", "{{.Names}}").stdout.strip()
            if containers:
                raise RuntimeError("Dynamic membership fixture containers were not cleaned up")


if __name__ == "__main__":
    main()
