#!/usr/bin/env python3
"""Verify controlled StatefulSet membership changes and mixed-version Ratis recovery."""
import argparse
import base64
import hashlib
import json
from pathlib import Path
import runpy
import secrets
import ssl
import tempfile

BASE = runpy.run_path(str(Path(__file__).with_name("ratis-kubernetes.py")))
RUN, UNTIL, TLS, ROOT = (BASE[key] for key in ("run", "await_ready", "tls", "ROOT"))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--kubeconfig", required=True, type=Path)
    cli.add_argument("--image", required=True)
    cli.add_argument("--artifact-sha", required=True)
    cli.add_argument("--version", required=True)
    cli.add_argument("--previous-image")
    cli.add_argument("--previous-artifact-sha")
    cli.add_argument("--previous-version")
    cli.add_argument("--profile", choices=("all", "helm", "native", "rollout"), default="all")
    options = cli.parse_args()
    if options.profile in ("all", "rollout") and not all(
            (options.previous_image, options.previous_artifact_sha, options.previous_version)):
        cli.error("rollout requires the previous image, artifact SHA-256 and application version")

    kubeconfig = str(options.kubeconfig.resolve(strict=True))
    suffix = secrets.token_hex(3)

    def fixture(profile, work):
        release = f"ratis-{profile}"
        namespace = release + "-" + suffix
        token = secrets.token_hex(24)
        codes = {ordinal: secrets.token_urlsafe(32) for ordinal in (1, 2)}
        subject = {i: f"{release}-{i}" for i in range(3)}

        def kubectl(*args, **kwargs):
            return RUN("kubectl", "--kubeconfig", kubeconfig, "-n", namespace, "--request-timeout=30s",
                       *args, **kwargs)

        def api(ordinal, path, body=None, request=None):
            headers = ["-H", "Authorization: Bearer " + token]
            if body is not None:
                headers += ["-H", "Content-Type: application/json", "--data-binary", "@-"]
            if request:
                headers += ["-H", "X-Request-ID: " + request]
            result = kubectl("exec", "-i", subject[ordinal], "--", "curl", "-sS", "--max-time", "12", *headers,
                             "-w", "\n%{http_code}", "http://127.0.0.1:8080/" + path,
                             input=None if body is None else json.dumps(body), check=False)
            if result.returncode:
                return 0, {}
            raw, status = result.stdout.rsplit("\n", 1)
            return int(status), json.loads(raw)

        def expect(status, response):
            actual, data = response
            if actual != status:
                raise AssertionError(f"Expected HTTP {status}, got {actual}/{data.get('code')}")
            return data

        kubectl("create", "namespace", namespace)
        try:
            files = TLS(work / "tls", release, namespace, 3)
            key = work / "command-key"
            key.write_text(base64.b64encode(secrets.token_bytes(32)).decode())
            credential = work / "token"
            credential.write_text(token)
            kubectl("create", "secret", "generic", "rivomesh-ratis-tls", *(f"--from-file={path}" for path in files))
            kubectl("create", "secret", "generic", "rivomesh-ratis-control", f"--from-file={key}")
            kubectl("create", "secret", "generic", "rivomesh-auth", f"--from-file={credential}")
            pins = {node: hashlib.sha256(ssl.PEM_cert_to_DER_cert((work / "tls" / f"{node}.pem").read_text())).hexdigest()
                    for node in subject.values()}
            values = work / f"{profile}-values.json"

            def deploy(replicas, image, action, dynamic=True):
                repo, tag = image.rsplit(":", 1)
                ratis = {"enabled": True, "replicas": replicas, "clusterId": release}
                if dynamic:
                    ratis.update(dynamicVoters=True, bootstrapReplicas=1, peerCertificateSha256=pins,
                                 joiningNodes={str(ordinal): {
                                     "codeSha256": hashlib.sha256(codes[ordinal].encode()).hexdigest(),
                                     "seedOrdinals": list(range(ordinal))}
                                     for ordinal in range(1, replicas)})
                values.write_text(json.dumps({"ratis": ratis, "image": {"repository": repo, "tag": tag, "pullPolicy": "Never"}}))
                chart = str(ROOT / "deploy/helm/rivomesh")
                if profile == "native":
                    rendered = RUN("helm", "template", release, chart, "--namespace", namespace, "-f", str(values)).stdout
                    kubectl("apply", "-f", "-", input=rendered)
                else:
                    RUN("helm", action, release, chart, "--kubeconfig", kubeconfig, "--namespace", namespace, "-f", str(values))

            def identities(ordinal):
                node = subject[ordinal]
                pod = json.loads(kubectl("get", "pod", node, "-o", "json").stdout)
                directory = kubectl("exec", node, "--", "cat",
                                   "/app/data/controller/owner-directory-id").stdout.strip()
                sha = kubectl("exec", node, "--", "sha256sum", "/app/rivomesh.jar").stdout.split()[0]
                claim = next(v["persistentVolumeClaim"]["claimName"] for v in pod["spec"]["volumes"] if v["name"] == "data")
                volume = json.loads(kubectl("get", "pvc", claim, "-o", "json").stdout)
                return directory, volume["metadata"]["uid"], sha

            def ready(ordinal):
                return api(ordinal, "readyz")[0] == 200

            def committed(count, ordinal=0):
                return api(ordinal, "api/nodes")[1].get("raft", {}).get("voters") == count

            def place_task(ordinal):
                config = {"formatVersion": 1, "pipelineId": "retained-config", "databases": ["sales"],
                          "source": {"username": "fixture", "host": "test-source"},
                          "targets": [{"id": "pg", "product": "POSTGRESQL", "url": "jdbc:postgresql://test-sink/test",
                                       "username": "fixture", "metadataSchema": "ratis_catalog",
                                       "mappings": {"sales": "retained_target"}}]}
                request = "place_with_pvc_identity"
                expect(202, api(0, "api/tasks", {"ownerNodeId": subject[ordinal], "config": config}, request))
                path = "api/tasks/retained-config/control-commands/" + request
                UNTIL("persist task assignment before changing infrastructure",
                      lambda: api(0, path)[1].get("phase") == "SUCCEEDED")
                return path

            route = "api/nodes/voters"
            if profile != "rollout":
                deploy(1, options.image, "install")
                UNTIL(f"{profile} starts one voting StatefulSet member", lambda: ready(0) and committed(1))
                for ordinal in (1, 2):
                    deploy(ordinal + 1, options.image, "upgrade")
                    UNTIL(f"{profile} starts candidate Pod {ordinal}",
                          lambda: api(ordinal, "healthz")[0] == 200)
                    assert not ready(ordinal), "Candidate was ready without admission"
                    state = expect(200, api(0, route))
                    node = subject[ordinal]
                    request = f"promote_stateful_{ordinal}"
                    payload = {"action": "JOIN", "nodeId": node, "expectedRevision": state["revision"],
                               "address": f"{node}.{release}-peers.{namespace}.svc.cluster.local:19111",
                               "certificateSha256": pins[node], "pairingCode": codes[ordinal]}
                    expect(202, api(0, route, payload, request))
                    UNTIL(f"{profile} promotes candidate Pod {ordinal} after catch-up",
                          lambda: ready(ordinal) and committed(ordinal + 1, ordinal)
                          and api(ordinal, route + "/" + request)[1].get("status") == "JOINED")
                ids = [identities(ordinal) for ordinal in range(3)]
                assert all(value[2] == options.artifact_sha for value in ids)
                receipt = place_task(0)
                state = expect(200, api(1, route))
                refused = expect(409, api(1, route, {"action": "REMOVE", "nodeId": subject[0],
                                                      "expectedRevision": state["revision"]}, "unsafe_remove_owner"))
                assert refused["code"] == "CONTROL_VOTER_TASKS_REMAIN"
                request = "remove_stateful_ordinal_two"
                expect(202, api(1, route, {"action": "REMOVE", "nodeId": subject[2],
                                           "expectedRevision": state["revision"]}, request))
                UNTIL(f"{profile} removes the highest ordinal from quorum before scaling",
                      lambda: api(0, route + "/" + request)[1].get("status") == "REMOVED" and committed(2))
                deploy(2, options.image, "upgrade")
                UNTIL(f"{profile} retains two available StatefulSet members after scale-down",
                      lambda: committed(2) and ready(0) and ready(1)
                      and kubectl("get", "pod", subject[2], check=False).returncode != 0)
                assert [identities(i) for i in range(2)] == ids[:2]
                claims = json.loads(kubectl("get", "pvc", "-o", "json").stdout)["items"]
                assert ids[2][1] in {claim["metadata"]["uid"] for claim in claims}
                assert expect(200, api(1, receipt))["phase"] == "SUCCEEDED"
                print(f"PASS {profile} retains original claim identities and the removed volume", flush=True)
            else:
                deploy(3, options.previous_image, "install", dynamic=False)
                UNTIL("previous application version starts three voters", lambda: all(ready(i) for i in range(3)))
                ids = [identities(i) for i in range(3)]
                assert all(item[2] == options.previous_artifact_sha for item in ids)
                assert all(row["version"] == options.previous_version for row in expect(200, api(0, "api/nodes"))["nodes"])
                receipt = place_task(0)
                original = expect(200, api(1, receipt))
                deploy(3, options.image, "upgrade", dynamic=False)
                for ordinal in (2, 1, 0):
                    pod = subject[ordinal]
                    kubectl("delete", "pod", pod, "--wait=false")
                    survivors = [i for i in range(3) if i != ordinal]
                    assert expect(200, api(survivors[0], receipt)) == original
                    def upgraded():
                        if not ready(ordinal):
                            return False
                        return identities(ordinal)[2] == options.artifact_sha
                    UNTIL(f"roll the newer application through {pod}", upgraded)
                    assert identities(ordinal)[:2] == ids[ordinal][:2]
                def versions_agree():
                    return all({row["version"] for row in expect(200, api(i, "api/nodes"))["nodes"]}
                               == {options.version} for i in range(3))
                UNTIL("all entries report the newer version and the original three voters", versions_agree)
                assert expect(200, api(2, receipt)) == original
                print("PASS mixed-version rollout preserves controller and PVC identities and exact command receipts", flush=True)
        except BaseException:
            diagnostic = kubectl("get", "pods,pvc,events", check=False)
            print(diagnostic.stdout + diagnostic.stderr, flush=True)
            for node in subject.values():
                logs = kubectl("logs", node, "--tail=8", check=False)
                print(node, (logs.stdout + logs.stderr).replace(token, "[fixture secret]"), flush=True)
            raise
        finally:
            kubectl("delete", "namespace", namespace, "--wait=false", check=False)

    profiles = ("helm", "native", "rollout") if options.profile == "all" else (options.profile,)
    with tempfile.TemporaryDirectory(prefix="rivomesh-kind-ratis-") as temporary:
        root = Path(temporary)
        for profile in profiles:
            directory = root / profile
            directory.mkdir()
            fixture(profile, directory)


if __name__ == "__main__":
    main()
