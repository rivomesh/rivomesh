#!/usr/bin/env python3
"""Resume a Redis KV snapshot captured by an older JAR using disposable Redis and PostgreSQL."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import socket
import subprocess
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
HELPERS = runpy.run_path(str(ROOT / "tests/message-connector-legacy.py"))
command, wait_for, stop, port = (HELPERS[name] for name in ("command", "wait_for", "stop", "port"))
PASSWORD = "rivoRedisSourceFixture"
PG_IMAGE = "postgres:17.12"
REDIS_IMAGE = "redis:7.4.2-alpine"


def verify_workspace(java, core, output, redis_port):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        address = listener.getsockname()[1]
    config = output / "platform.json"
    config.write_text(json.dumps({
        "bind": "127.0.0.1", "port": address, "authToken": "${RIVOMESH_REDIS_TEST_TOKEN}",
        "autoStart": False, "sessions": {"secureCookie": False},
        "tasksDirectory": str(output / "tasks"), "dataDirectory": str(output / "controller"),
    }))
    token = secrets.token_hex(32)
    env = dict(os.environ, RIVOMESH_REDIS_TEST_TOKEN=token)

    def request(path, body=None, expected=200):
        headers = {"Authorization": "Bearer " + token}
        if body is not None:
            headers.update({"Content-Type": "application/json", "X-Request-ID": "redis_" + secrets.token_hex(8)})
        message = Request(f"http://127.0.0.1:{address}" + path, headers=headers,
                          data=None if body is None else json.dumps(body).encode())
        try:
            response = urlopen(message, timeout=10)
        except HTTPError as failure:
            response = failure
        with response:
            payload = json.load(response)
            assert response.status == expected, (path, response.status, payload)
            return payload

    with (output / "workspace.log").open("w") as log:
        controller = subprocess.Popen([str(java), "-Xmx192m", "-jar", str(core), "serve", str(config)],
                                      cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            wait_for("Controller readiness", lambda: request("/readyz")["status"] == "UP")
            capabilities = [row for row in request("/api/capabilities") if row["id"] == "REDIS"]
            assert {row["role"] for row in capabilities} == {"SOURCE", "SINK"}
            for row in capabilities:
                assert all(row[key] == "VERIFIED" for key in
                           ("status", "connectionSetup", "sqlWorkspace", "taskJournal", "journalConnection")), row
            logo = capabilities[0]["logo"]
            base = f"http://127.0.0.1:{address}"
            with urlopen(base + logo, timeout=10) as response:
                data = response.read()
                assert response.headers.get_content_type() == "image/png"
                assert hashlib.sha256(data).hexdigest() + ".png" == logo.rsplit("/", 1)[-1]
            with urlopen(base + "/brand/connections/redis.png", timeout=10) as response:
                assert response.read() == data
            connection = request("/api/connections", {
                "id": "redis-kv-source", "name": "Redis KV source", "product": "REDIS",
                "endpoint": f"redis://127.0.0.1:{redis_port}/5", "username": "rivo_source",
                "credential": PASSWORD, "roles": {"SOURCE": {}},
            }, 201)
            login = request("/api/connections/redis-kv-source/test",
                            {"expectedRevision": connection["revision"], "role": "SOURCE"})["lastTest"]
            assert login["status"] == "REACHABLE" and login["code"] == "CONNECTION_REACHABLE", login
            path = "/api/v1/connections/redis-kv-source/sql"
            pin = {"revision": connection["revision"], "role": "SOURCE", "limit": 20}
            value = request(path, pin | {"sql": '{"operation":"get","key":"string:7"}'})
            assert value["results"][0]["rows"] == [["string:7", "值:7"]], value
            page = request(path, pin | {"sql": '{"operation":"scan","pattern":"fixture-never-matches:*"}'})
            result = page["results"][0]
            assert result["columns"] == ["cursor", "key"] and result["rows"][0][1] is None, page
        finally:
            stop(controller)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", type=Path, required=True)
    parser.add_argument("--previous", type=Path, required=True)
    parser.add_argument("--core", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    java, previous, core, output = (path.resolve() for path in (args.java, args.previous, args.core, args.output))
    os.umask(0o077)
    classes, temp, state = (output / part for part in ("classes", "tmp", "state"))
    output.mkdir(parents=True, exist_ok=False)
    for directory in (classes, temp, state, output / "tasks"):
        directory.mkdir()
    suffix = secrets.token_hex(5)
    pg, redis = "rivo-redis-source-pg-" + suffix, "rivo-redis-source-kv-" + suffix
    containers = []
    try:
        command("docker", "run", "-d", "--pull=never", "--name", pg, "-p", "127.0.0.1::5432",
                "-e", "POSTGRES_PASSWORD=" + PASSWORD, PG_IMAGE)
        containers.append(pg)
        command("docker", "run", "-d", "--pull=never", "--name", redis, "-p", "127.0.0.1::6379",
                REDIS_IMAGE, "redis-server", "--requirepass", PASSWORD)
        containers.append(redis)

        def kv(*words, check=True):
            return command("docker", "exec", "-e", "REDISCLI_AUTH=" + PASSWORD, redis,
                           "redis-cli", "--raw", *words, check=check).stdout.strip()

        wait_for("Redis readiness", lambda: kv("PING", check=False) == "PONG")
        wait_for("PostgreSQL readiness", lambda: command(
            "docker", "exec", pg, "pg_isready", "-h", "127.0.0.1", "-U", "postgres", check=False).returncode == 0)
        command("docker", "exec", pg, "createdb", "-U", "postgres", "journal_store")
        allowed = ("info", "client|setinfo", "select", "eval_ro", "dbsize", "scan", "strlen", "get",
                   "pexpiretime", "ping", "exists", "getrange", "type")
        assert kv("ACL", "SETUSER", "rivo_source", "on", ">" + PASSWORD, "~*", "-@all",
                  *("+" + name for name in allowed)) == "OK"

        pg_url = f"jdbc:postgresql://127.0.0.1:{port(pg, 5432)}"
        redis_port = port(redis, 6379)
        command(str(java.with_name("javac")), "--release", "21", "-cp", str(previous), "-d", str(classes),
                str(ROOT / "tests/redis/RedisKeyValueSourceNative.java"))
        for stage, artifact in (("capture", previous), ("resume", core)):
            with (output / (stage + ".log")).open("w") as log:
                result = subprocess.run([
                    str(java), "-Xmx256m", f"-Djava.io.tmpdir={temp}", "-cp",
                    os.pathsep.join((str(classes), str(artifact))), "io.github.rivomesh.RedisKeyValueSourceNative",
                    str(redis_port), pg_url + "/postgres", pg_url + "/journal_store", stage, str(state),
                ], stdout=log, stderr=subprocess.STDOUT, timeout=180)
            assert result.returncode == 0, (output / (stage + ".log")).read_text()

        verify_workspace(java, core, output, redis_port)
        cuts = {mode: json.loads((state / f"cut-{database}.json").read_text())
                for mode, database in (("postgresql", 5), ("h2", 6))}
        artifacts = {}
        for label, artifact in (("previous", previous), ("core", core)):
            with artifact.open("rb") as file:
                artifacts[label] = hashlib.file_digest(file, "sha256").hexdigest()
        (output / "evidence.json").write_text(json.dumps({
            "artifacts": artifacts, "postgres": PG_IMAGE, "redis": REDIS_IMAGE, "snapshots": cuts,
            "savedConnectionWorkspace": True,
        }, indent=2) + "\n")
        print("REDIS_KEY_VALUE_SOURCE_PROVIDER_UPGRADE_ACCEPTED")
    finally:
        for task in state.glob("task-*.json"):
            task.unlink()
        for container in reversed(containers):
            command("docker", "rm", "-f", "-v", container, check=False)


if __name__ == "__main__":
    main()
