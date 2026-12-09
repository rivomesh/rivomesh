#!/usr/bin/env python3
"""Verify the Redis Streams 7.4.2 capture profile with native Redis, PostgreSQL, and worker replacement."""
import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
PROBE = "io.github.rivomesh.cdc.RedisIngressAcceptance"
TOKEN = "redis-ingress-catalog-fixture-admin-765432"


def task():
    return {"formatVersion": 1, "pipelineId": "redis-stream-ingress-fixture", "databases": ["redis"],
            "leaseMillis": 5000, "heartbeatMillis": 1000, "retryDelayMillis": 500,
            "source": {"type": "REDIS_STREAMS", "clusterId": "redis-orders", "healthCheckMillis": 1000,
                       "password": "stream-fixture-auth",
                       "redisStreams": {"url": "redis://redis:6379", "stream": "events",
                                        "groupId": "rivomesh-ingress", "start": "EARLIEST"}},
            "journal": {"mode": "LOCAL", "path": "journal"},
            "targets": [{"id": "postgres", "product": "POSTGRESQL", "syncMode": "INCREMENTAL_ONLY",
                         "url": "jdbc:postgresql://postgres:5432/postgres", "username": "postgres",
                         "password": "fixture", "metadataSchema": "rm_receipts", "mappings": {"redis": "landing"}}]}


def fixture(home, artifact, overlay, baseline, modules):
    mounts = [f"{home}:/fixture", f"{artifact}:/app/rivomesh.jar:ro"]
    classpath = "/fixture/classes:/app/rivomesh.jar"
    if overlay:
        mounts.append(f"{overlay}:/app/overlay:ro")
        classpath = "/fixture/classes:/app/overlay:/app/rivomesh.jar"
    for number, module in enumerate(modules, 1):
        container_path = f"/app/module-{number}.jar"
        mounts.append(f"{module}:{container_path}:ro")
        classpath += ":" + container_path
    if baseline:
        mounts.append(f"{baseline}:/app/baseline.jar:ro")
    java = ["java", "-Xmx256m", "-XX:ActiveProcessorCount=2", "-cp", classpath]
    first_worker = java if baseline is None else ["java", "-Xmx256m", "-XX:ActiveProcessorCount=2", "-cp", "/app/baseline.jar"]
    app = {"image": "eclipse-temurin:21-jre-jammy", "volumes": mounts,
           "user": f"{os.getuid()}:{os.getgid()}"}
    return {"services": {
        "redis": {"image": "redis:7.4.2-alpine", "command": ["redis-server", "--appendonly", "yes", "--appendfsync", "always",
                                                                   "--requirepass", "stream-fixture-auth"],
                  "volumes": ["redis:/data"]},
        "postgres": {"image": "postgres:17.12", "environment": {"POSTGRES_PASSWORD": "fixture"},
                     "volumes": ["postgres:/var/lib/postgresql/data"]},
        "worker": app | {"entrypoint": first_worker + ["io.github.rivomesh.Main", "run", "/fixture/task.yml"]},
        "successor": app | {"entrypoint": java + ["io.github.rivomesh.Main", "run", "/fixture/successor.yml"]},
        "console": app | {"entrypoint": java + ["io.github.rivomesh.Main", "serve", "/fixture/platform.yml"]},
        "probe": app | {"entrypoint": java + [PROBE]},
    }, "volumes": {"redis": {}, "postgres": {}}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, default=ROOT / "runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar")
    parser.add_argument("--overlay", type=Path)
    parser.add_argument("--baseline", type=Path, help="Run the first Worker with the earlier standalone JAR")
    parser.add_argument("--module", type=Path, action="append", default=[], help="Load an external product or dependency JAR")
    parser.add_argument("--javac", default=shutil.which("javac"))
    args = parser.parse_args()
    artifact = args.artifact.resolve(strict=True)
    overlay = args.overlay.resolve(strict=True) if args.overlay else None
    baseline = args.baseline.resolve(strict=True) if args.baseline else None
    modules = [path.resolve(strict=True) for path in args.module]
    with tempfile.TemporaryDirectory(prefix="rivomesh-redis-ingress-") as directory:
        home = Path(directory)
        config = home / "compose.json"
        config.write_text(json.dumps(fixture(home, artifact, overlay, baseline, modules)), encoding="utf-8")
        (home / "task.yml").write_text(json.dumps(task()), encoding="utf-8")
        (home / "successor.yml").write_text(json.dumps(task() | {"nodeId": "redis-successor"}), encoding="utf-8")
        (home / "platform.yml").write_text(json.dumps({"bind": "0.0.0.0", "port": 18080, "authToken": TOKEN,
                                                       "tasksDirectory": "tasks", "dataDirectory": "platform"}), encoding="utf-8")
        compile_path = os.pathsep.join(map(str, ([overlay] if overlay else []) + [artifact, *modules]))
        subprocess.run([args.javac, "--release", "21", "-cp", compile_path, "-d", str(home / "classes"),
                        str(ROOT / "tests/redis/RedisIngressAcceptance.java")], check=True, timeout=35)
        compose = ["docker", "compose", "-p", "rivomesh-dw08-" + secrets.token_hex(4), "-f", str(config)]

        def run(*phase):
            subprocess.run([*compose, *phase], check=True, timeout=70)

        def probe(*phase):
            run("run", "--rm", "probe", *phase)

        try:
            run("up", "-d", "redis", "postgres", "console")
            probe("seed", "1-0")
            probe("receipt")
            probe("source-api", TOKEN)
            run("up", "-d", "worker")
            probe("verify", "1")
            run("stop", "postgres")
            probe("seed", "2-0")
            probe("captured", "2-0")
            run("kill", "-s", "SIGKILL", "worker")
            run("restart", "redis")
            run("up", "-d", "postgres", "successor")
            probe("verify", "2")
            probe("retention")
            print("REDIS_7_4_2_POSTGRESQL_17_12_WORKER_TAKEOVER_OK")
            if baseline:
                print("REDIS_STREAMS_LEGACY_WORKER_UPGRADE_OK")
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            subprocess.run([*compose, "logs", "--no-color", "--tail", "80", "redis", "worker", "successor", "console"], timeout=20)
            raise
        finally:
            run("down", "-v", "--remove-orphans")


if __name__ == "__main__":
    main()
