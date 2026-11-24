#!/usr/bin/env python3
"""Verify both Ratis deployment manifests against an isolated Kubernetes API."""
import argparse
import base64
import json
from pathlib import Path
import secrets
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]


def run(*args, input=None, check=True, timeout=240):
    return subprocess.run(args, cwd=ROOT, input=input, check=check, capture_output=True, text=True, timeout=timeout)


def await_ready(label, operation):
    for _ in range(120):
        if result := operation():
            print("PASS", label, flush=True)
            return result
        time.sleep(1)
    raise AssertionError(label)


def tls(root, release, namespace, replicas):
    root.mkdir(mode=0o700)
    ca, key = root / "ca.pem", root / "ca.key"
    run("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256", "-days", "2",
        "-subj", "/CN=RivoMesh Kubernetes fixture", "-out", str(ca), "-keyout", str(key))
    files = [ca]
    for ordinal in range(replicas):
        node = f"{release}-{ordinal}"
        hostname = f"{node}.{release}-peers.{namespace}.svc.cluster.local"
        peer_key, cert, csr, ext = [root / f"{node}.{suffix}" for suffix in ("key", "pem", "csr", "ext")]
        ext.write_text(f"extendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=DNS:{hostname}\n")
        run("openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={node}",
            "-out", str(csr), "-keyout", str(peer_key))
        run("openssl", "x509", "-req", "-CA", str(ca), "-CAkey", str(key), "-CAcreateserial", "-sha256",
            "-days", "2", "-in", str(csr), "-extfile", str(ext), "-out", str(cert))
        files.extend((cert, peer_key))
    return files


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kubeconfig", type=Path, required=True)
    parser.add_argument("--image", default="rivomesh:dev-latest")
    parser.add_argument("--artifact-sha", required=True)
    args = parser.parse_args()
    config = args.kubeconfig.resolve(strict=True).as_posix()

    def kubectl(*command, **kwargs):
        return run("kubectl", "--kubeconfig", config, "--request-timeout=30s", *command, **kwargs)

    def flow(release, namespace, profile, replicas):
        kubectl("create", "namespace", namespace)
        try:
            with tempfile.TemporaryDirectory(prefix="rivomesh-k8s-secrets-") as temporary:
                directory = Path(temporary)
                files = tls(directory / "tls", release, namespace, replicas)
                token = directory / "token"
                token.write_text(secrets.token_hex(24))
                key = directory / "command-key"
                key.write_text(base64.b64encode(secrets.token_bytes(32)).decode())
                kubectl("-n", namespace, "create", "secret", "generic", "rivomesh-ratis-tls",
                        *(f"--from-file={path}" for path in files))
                for name, value in (("rivomesh-auth", token), ("rivomesh-ratis-control", key)):
                    kubectl("-n", namespace, "create", "secret", "generic", name, f"--from-file={value}")

            repository, tag = args.image.rsplit(":", 1)

            def helm_command(action, *settings):
                run("helm", action, release, str(ROOT / "deploy/helm/rivomesh"), "--kubeconfig", config,
                    "--namespace", namespace, "--set", f"ratis.enabled=true,ratis.replicas={replicas},image.pullPolicy=Never",
                    "--set-string", f"image.repository={repository},image.tag={tag}", *settings)

            if profile == "helm":
                helm_command("install")
            else:
                manifest = (ROOT / "deploy/kubernetes/rivomesh-ratis.yaml").read_text()
                manifest = manifest.replace('image: "rivomesh:0.1.0-SNAPSHOT"', f'image: "{args.image}"')
                manifest = manifest.replace("imagePullPolicy: IfNotPresent", "imagePullPolicy: Never")
                kubectl("-n", namespace, "apply", "-f", "-", input=manifest)

            def pods():
                response = kubectl("-n", namespace, "get", "pods", "-l", f"app.kubernetes.io/name={release}", "-o", "json")
                return {item["metadata"]["name"]: item for item in json.loads(response.stdout)["items"]}

            def all_ready():
                current = pods()
                if len(current) != replicas:
                    return None
                for item in current.values():
                    if not any(condition["type"] == "Ready" and condition["status"] == "True"
                               for condition in item["status"].get("conditions", [])):
                        return None
                return current

            initial = await_ready(f"{profile} starts {replicas} independently addressed peers", all_ready)
            identifiers = set()
            for pod in initial:
                sha = kubectl("-n", namespace, "exec", pod, "--", "sha256sum", "/app/rivomesh.jar").stdout.split()[0]
                assert sha == args.artifact_sha, "Unexpected image artifact"
                volumes = initial[pod]["spec"]["volumes"]
                identifiers.add(next(v["persistentVolumeClaim"]["claimName"] for v in volumes if v["name"] == "data"))
            assert len(identifiers) == replicas, "Pods share one data claim"
            print("PASS", profile, "uses one private claim per peer and the pinned application artifact", flush=True)

            if replicas > 1:
                budget = kubectl("-n", namespace, "get", "pdb", release + "-quorum", "-o", "json")
                assert json.loads(budget.stdout)["spec"]["minAvailable"] == replicas // 2 + 1
            if replicas == 3:
                revision = None
                if profile == "helm":
                    helm_command("upgrade", "--set", "platform.pollMillis=1900")
                    old_revision = initial[f"{release}-0"]["metadata"]["labels"]["controller-revision-hash"]
                    updated = kubectl("-n", namespace, "get", "statefulset", release, "-o", "json")
                    revision = json.loads(updated.stdout)["status"].get("updateRevision")
                    if revision is None or revision == old_revision:
                        def update_revision():
                            reply = kubectl("-n", namespace, "get", "statefulset", release, "-o", "json")
                            candidate = json.loads(reply.stdout)["status"].get("updateRevision")
                            return candidate if candidate != old_revision else None
                        revision = await_ready("Helm publishes a new controlled rollout revision", update_revision)

                ordinals = range(replicas - 1, -1, -1) if revision else (replicas - 1,)
                for ordinal in ordinals:
                    pod = f"{release}-{ordinal}"
                    uid = initial[pod]["metadata"]["uid"]
                    path = "/app/data/controller/owner-directory-id"
                    identity = kubectl("-n", namespace, "exec", pod, "--", "cat", path).stdout.strip()
                    kubectl("-n", namespace, "delete", "pod", pod, "--wait=false")

                    def recovered():
                        ready = all_ready()
                        if ready is None or ready[pod]["metadata"]["uid"] == uid:
                            return False
                        return revision is None or ready[pod]["metadata"]["labels"]["controller-revision-hash"] == revision

                    await_ready(f"{profile} returns to Ready after replacing {pod}", recovered)
                    assert kubectl("-n", namespace, "exec", pod, "--", "cat", path).stdout.strip() == identity
                print("PASS", profile, "reuses the original ownership identities and data claims", flush=True)
        except BaseException:
            diagnostic = kubectl("-n", namespace, "get", "pods,pvc,events", check=False)
            print(diagnostic.stdout, diagnostic.stderr, flush=True)
            raise
        finally:
            kubectl("delete", "namespace", namespace, "--wait=false", check=False)

    flow("rivomesh-raft", "rivomesh", "kubectl", 3)
    flow("rivomesh-helm", "rivomesh-helm", "helm", 3)
    flow("rivomesh-single", "rivomesh-single", "helm", 1)
    flow("rivomesh-pair", "rivomesh-pair", "helm", 2)
    flow("rivomesh-even", "rivomesh-even", "helm", 4)


if __name__ == "__main__":
    main()
