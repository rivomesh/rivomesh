#!/usr/bin/env python3
"""Verify a native persistent Pulsar source, confirmed acknowledgements and PostgreSQL recovery."""
import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile

import pulsar_fixture

ROOT = Path(__file__).resolve().parents[1]
PROBE = "io.github.rivomesh.cdc.PulsarIngressAcceptance"


def task():
    return {"formatVersion": 1, "pipelineId": "pulsar-ingress-fixture", "databases": ["pulsar"],
            "leaseMillis": 7000, "heartbeatMillis": 1000, "retryDelayMillis": 500,
            "source": {"type": "PULSAR", "clusterId": "pulsar-fixture",
                       "pulsar": {"url": "pulsar://pulsar:6650", "adminUrl": "http://pulsar:8080", "cluster": "standalone",
                                  "topic": "persistent://public/default/ingress", "subscription": "rivomesh-ingress"}},
            "journal": {"mode": "LOCAL", "path": "journal"},
            "targets": [{"id": "postgres", "product": "POSTGRESQL", "syncMode": "INCREMENTAL_ONLY",
                         "url": "jdbc:postgresql://postgres:5432/postgres", "username": "postgres",
                         "password": "fixture", "metadataSchema": "rm_receipts", "mappings": {"pulsar": "landing"}}]}


def fixture(home, artifact, overlay):
    mounts = [f"{home}:/fixture", f"{artifact}:/app/rivomesh.jar:ro"]
    classpath = "/fixture/classes:/app/rivomesh.jar"
    if overlay:
        mounts.append(f"{overlay}:/app/overlay:ro")
        classpath = "/fixture/classes:/app/overlay:/app/rivomesh.jar"
    java = ["java", "-Xmx256m", "-XX:ActiveProcessorCount=2",
            "-Dio.github.rivomesh.pulsar.internal.slf4j.simpleLogger.defaultLogLevel=warn", "-cp", classpath]
    app = {"image": "eclipse-temurin:21-jre-jammy", "volumes": mounts,
           "user": f"{os.getuid()}:{os.getgid()}"}
    return {"services": {
        "pulsar": {"image": pulsar_fixture.IMAGE, "command": pulsar_fixture.COMMAND,
                   "mem_limit": pulsar_fixture.MEMORY, "environment": pulsar_fixture.environment("pulsar"),
                   "volumes": ["pulsar:" + pulsar_fixture.DATA]},
        "postgres": {"image": "postgres:17.12", "environment": {"POSTGRES_PASSWORD": "fixture"},
                     "volumes": ["postgres:/var/lib/postgresql/data"]},
        "worker": app | {"entrypoint": java + ["io.github.rivomesh.Main", "run", "/fixture/task.yml"]},
        "successor": app | {"entrypoint": java + ["io.github.rivomesh.Main", "run", "/fixture/successor.yml"]},
        "probe": app | {"entrypoint": java + [PROBE]},
        "vendor": app | {"entrypoint": java + ["io.github.rivomesh.transport.pulsar.VendorPulsarAcceptance"],
                         "environment": {"RIVOMESH_PULSAR_ENDPOINT": "pulsar://pulsar:6650",
                                         "RIVOMESH_PULSAR_TEST_TOPIC": "persistent://public/default/vendor-acceptance",
                                         "RIVOMESH_PULSAR_TEST_SUBSCRIPTION": "rivomesh-vendor-probe",
                                         "RIVOMESH_PULSAR_TEST_EVENT": "retained-pulsar-message"}},
    }, "volumes": {"pulsar": {}, "postgres": {}}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, default=ROOT / "runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar")
    parser.add_argument("--overlay", type=Path)
    parser.add_argument("--javac", default=shutil.which("javac"))
    args = parser.parse_args()
    artifact = args.artifact.resolve(strict=True)
    overlay = args.overlay.resolve(strict=True) if args.overlay else None
    with tempfile.TemporaryDirectory(prefix="rivomesh-pulsar-ingress-") as directory:
        home = Path(directory)
        config = home / "compose.json"
        config.write_text(json.dumps(fixture(home, artifact, overlay)), encoding="utf-8")
        (home / "task.yml").write_text(json.dumps(task()), encoding="utf-8")
        (home / "successor.yml").write_text(json.dumps(task() | {"nodeId": "pulsar-successor"}), encoding="utf-8")
        compile_path = f"{overlay}{os.pathsep}{artifact}" if overlay else str(artifact)
        subprocess.run([args.javac, "--release", "21", "-cp", compile_path, "-d", str(home / "classes"),
                        str(ROOT / "tests/pulsar/PulsarIngressAcceptance.java"),
                        str(ROOT / "tests/pulsar/VendorPulsarAcceptance.java")], check=True, timeout=35)
        compose = ["docker", "compose", "-p", "rivomesh-dw08p-" + secrets.token_hex(4), "-f", str(config)]

        def run(*phase, timeout=100):
            subprocess.run([*compose, *phase], check=True, timeout=timeout)

        def probe(*phase):
            run("run", "--rm", "probe", *phase)

        def vendor(*phase):
            result = subprocess.run([*compose, "run", "--rm", "vendor", *phase], check=False, timeout=90,
                                    capture_output=True, text=True)
            print(result.stdout, end="", flush=True)
            if result.returncode != 0:
                print(result.stderr, end="", flush=True)
                result.check_returncode()
            return result.stdout

        try:
            run("up", "-d", "pulsar", "postgres")
            run("exec", "-T", "pulsar", "sh", "-c",
                "for trial in $(seq 1 85); do "
                "curl -fsS --max-time 2 http://127.0.0.1:8080/admin/v2/brokers/health >/dev/null 2>&1 && exit 0; "
                "sleep 2; done; echo 'Pulsar broker did not become healthy' >&2; exit 1", timeout=185)
            probe("initialize")
            produced = vendor("publish")
            native_id = next(line.split()[1] for line in produced.splitlines() if line.startswith("VENDOR_PULSAR_PUBLISHED_ID "))
            vendor("rollback", native_id)
            probe("seed", "1")
            probe("receipt")
            run("up", "-d", "worker")
            probe("verify", "1")
            run("stop", "postgres")
            probe("seed", "2")
            probe("captured")
            run("kill", "-s", "SIGKILL", "worker")
            run("restart", "pulsar")
            run("up", "-d", "postgres", "successor")
            probe("verify", "2")
            vendor("consume", native_id)
            vendor("confirmed")
            probe("identity")
            print("PULSAR_4_0_14_POSTGRESQL_17_12_WORKER_TAKEOVER_OK")
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            subprocess.run([*compose, "logs", "--no-color", "--tail", "90", "pulsar", "worker", "successor"], timeout=25)
            raise
        finally:
            run("down", "-v", "--remove-orphans")


if __name__ == "__main__":
    main()
