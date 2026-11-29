#!/usr/bin/env python3
"""Verify native RocketMQ Pull offsets, PostgreSQL landing and takeover on the original broker store."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
PROBE = "io.github.rivomesh.cdc.RocketIngressAcceptance"
TOKEN = "rocketmq-ingress-console-fixture-admin-551901"


def task():
    return {"formatVersion": 1, "pipelineId": "rocket-ingress-fixture", "databases": ["rocketmq"],
            "leaseMillis": 8000, "heartbeatMillis": 1000, "retryDelayMillis": 600,
            "source": {"type": "ROCKETMQ", "clusterId": "rocket-source",
                       "rocketmq": {"url": "rocketmq://rocketnamesrv:9876", "cluster": "RivomeshTest",
                                    "broker": "rivomesh-broker", "topic": "rm_ingress", "groupId": "rivomesh-ingress"}},
            "journal": {"mode": "LOCAL", "path": "journal"},
            "targets": [{"id": "postgres", "product": "POSTGRESQL", "syncMode": "INCREMENTAL_ONLY",
                         "url": "jdbc:postgresql://postgres:5432/postgres", "username": "postgres",
                         "password": "fixture", "metadataSchema": "rm_receipts", "mappings": {"rocketmq": "landing"}}]}


def fixture(home, artifact, overlay):
    mounts = [f"{home}:/fixture", f"{artifact}:/app/rivomesh.jar:ro"]
    classpath = "/fixture/classes:/app/rivomesh.jar"
    if overlay:
        mounts.append(f"{overlay}:/app/overlay:ro")
        classpath = "/fixture/classes:/app/overlay:/app/rivomesh.jar"
    java = ["java", "-Xmx256m", "-XX:ActiveProcessorCount=2", "-Duser.home=/fixture/user", "-cp", classpath]
    app = {"image": "eclipse-temurin:21-jre-jammy", "volumes": mounts, "user": f"{os.getuid()}:{os.getgid()}"}
    rocket = "apache/rocketmq:5.5.0"
    volume = "rocket:/home/rocketmq/store"
    return {"services": {
        "rocket-init": {"image": rocket, "user": "0:0", "entrypoint": ["chown", "rocketmq:rocketmq", "/home/rocketmq/store"],
                        "volumes": [volume]},
        "rocketnamesrv": {"image": rocket, "environment": {"JAVA_OPT_EXT": "-Xms128m -Xmx256m -Xmn64m -XX:ActiveProcessorCount=2"},
                          "command": ["sh", "mqnamesrv"]},
        "rocketbroker": {"image": rocket, "depends_on": {"rocket-init": {"condition": "service_completed_successfully"}},
                         "environment": {"JAVA_OPT_EXT": "-Xms256m -Xmx512m -Xmn128m -XX:MaxDirectMemorySize=128m -XX:ActiveProcessorCount=2"},
                         "volumes": [volume, f"{home}/broker.properties:/home/rocketmq/broker.properties:ro"],
                         "command": ["sh", "mqbroker", "-c", "/home/rocketmq/broker.properties"]},
        "postgres": {"image": "postgres:17.12", "environment": {"POSTGRES_PASSWORD": "fixture"},
                     "volumes": ["postgres:/var/lib/postgresql/data"]},
        "worker": app | {"entrypoint": java + ["io.github.rivomesh.Main", "run", "/fixture/task.yml"]},
        "successor": app | {"entrypoint": java + ["io.github.rivomesh.Main", "run", "/fixture/successor.yml"]},
        "console": app | {"entrypoint": java + ["io.github.rivomesh.Main", "serve", "/fixture/platform.yml"]},
        "probe": app | {"entrypoint": java + [PROBE]},
    }, "volumes": {"rocket": {}, "postgres": {}}}, java


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, default=ROOT / "runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar")
    parser.add_argument("--overlay", type=Path)
    parser.add_argument("--javac", default=shutil.which("javac"))
    args = parser.parse_args()
    artifact = args.artifact.resolve(strict=True)
    overlay = args.overlay.resolve(strict=True) if args.overlay else None
    with tempfile.TemporaryDirectory(prefix="rivomesh-rocket-ingress-") as directory:
        home = Path(directory)
        config = home / "compose.json"
        contents, java = fixture(home, artifact, overlay)
        config.write_text(json.dumps(contents), encoding="utf-8")
        properties = (ROOT / "tests/rocketmq-broker.properties").read_text(encoding="utf-8")
        (home / "broker.properties").write_text(properties + "\nflushConsumerOffsetInterval=500\n", encoding="utf-8")
        (home / "task.yml").write_text(json.dumps(task()), encoding="utf-8")
        (home / "successor.yml").write_text(json.dumps(task() | {"nodeId": "rocket-successor"}), encoding="utf-8")
        (home / "platform.yml").write_text(json.dumps({"bind": "0.0.0.0", "port": 18080, "authToken": TOKEN,
                                                       "tasksDirectory": "tasks", "dataDirectory": "platform"}), encoding="utf-8")
        compile_path = f"{overlay}{os.pathsep}{artifact}" if overlay else str(artifact)
        subprocess.run([args.javac, "-cp", compile_path, "-d", str(home / "classes"),
                        str(ROOT / "tests/rocketmq/RocketIngressAcceptance.java")], check=True, timeout=35)
        compose = ["docker", "compose", "-p", "rivomesh-dw08m-" + secrets.token_hex(4), "-f", str(config)]

        def run(*phase):
            subprocess.run([*compose, *phase], check=True, timeout=110)

        def probe(*phase):
            run("run", "--rm", "probe", *phase)

        def captured():
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                status = subprocess.run([*compose, "exec", "-T", "worker", *java, "io.github.rivomesh.Main",
                                         "status", "/fixture/task.yml"], capture_output=True, text=True, timeout=15)
                if status.returncode == 0:
                    journal = json.loads(status.stdout)
                    if journal["lastSequence"] == 2:
                        identity = ("rocket-ingress-fixture\0" + journal["generation"]).encode()
                        return "rivomesh-ingress_" + hashlib.sha256(identity).hexdigest()
                time.sleep(0.2)
            raise AssertionError("Original journal did not retain two RocketMQ captures")

        try:
            run("up", "-d", "rocketnamesrv", "rocketbroker", "postgres", "console")
            probe("initialize")
            probe("seed", "1")
            probe("source-api", TOKEN)
            probe("receipt")
            run("up", "-d", "worker")
            probe("verify", "1")
            run("stop", "postgres")
            probe("seed", "2")
            group = captured()
            probe("check-offset", group, "2")
            run("kill", "-s", "SIGKILL", "worker")
            run("restart", "rocketbroker")
            probe("check-offset", group, "2")
            run("up", "-d", "postgres", "successor")
            probe("verify", "2")
            print("ROCKETMQ_5_5_0_POSTGRESQL_17_12_NATIVE_OFFSET_AND_WORKER_TAKEOVER_OK")
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired, AssertionError):
            subprocess.run([*compose, "logs", "--no-color", "--tail", "80", "rocketbroker", "rocketnamesrv", "worker", "successor", "console"], timeout=25)
            raise
        finally:
            run("down", "-v", "--remove-orphans")


if __name__ == "__main__":
    main()
