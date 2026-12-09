#!/usr/bin/env python3
"""Run a newly registered stateful target against a stable JVM artifact and native Redis storage."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import runpy
import secrets
import socket
import shutil
import subprocess
from zipfile import ZipFile
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

ROOT = Path(__file__).resolve().parents[1]
p = argparse.ArgumentParser(description=__doc__)
p.add_argument("--java", type=Path, required=True)
p.add_argument("--core", type=Path, required=True)
p.add_argument("--dependency", type=Path, action="append", default=[])
p.add_argument("--overlay", type=Path)
p.add_argument("--output", type=Path, required=True)
args = p.parse_args()
BRAND = "FIXTURE_STATEFUL"
base = [path.resolve() for path in (args.core, *args.dependency)]
if args.overlay:
    base.insert(0, args.overlay.resolve())
out = args.output.resolve()
out.mkdir(parents=True)
digest = sha256(args.core.read_bytes()).hexdigest()
classes = out / "classes"
subprocess.run((str(args.java.with_name("javac")), "--release", "21", "-cp", os.pathsep.join(map(str, base)),
                "-d", str(classes), str(ROOT / "tests/stateful/ExternalStateful.java")), check=True, timeout=60)
logo = classes / "META-INF/rivomesh/stateful-fixture/logo.png"
logo.parent.mkdir(parents=True)
shutil.copyfile(ROOT / "connectors/products/nosql/redis/src/main/resources/META-INF/rivomesh/redis/logo.png", logo)
entry = "io.github.rivomesh.fixture.stateful.ExternalStateful"
modules = {}
for label, name in (("provider", entry), ("replacement", entry + "$Replacement")):
    jar = out / f"{label}.jar"
    with ZipFile(jar, "w") as archive:
        for path in sorted(classes.rglob("*")):
            if path.is_file():
                archive.write(path, path.relative_to(classes).as_posix())
        for interface in ("StatefulTargetProvider", "DataWorkspaceProvider"):
            archive.writestr(f"META-INF/services/io.github.rivomesh.api.{interface}", name + "\n")
    modules[label] = jar
suffix = secrets.token_hex(4)
pg = f"rivo-stateful-pg-{suffix}"
redis = f"rivo-stateful-redis-{suffix}"
password, token = secrets.token_hex(24), secrets.token_hex(24)
env = dict(os.environ, POSTGRES_PASSWORD=password, REDISCLI_AUTH=password)
helpers = runpy.run_path(str(ROOT / "tests/message-connector-legacy.py"))
_, wait_for, stop, port = (helpers[n] for n in ("command", "wait_for", "stop", "port"))

def docker(*argv, check=True):
    return subprocess.run(("docker", *argv), env=env, capture_output=True, text=True, check=check, timeout=50)

def pg_sql(sql):
    return docker("exec", pg, "psql", "-U", "postgres", "-d", "postgres", "-At", "-v", "ON_ERROR_STOP=1", "-c", sql).stdout

def kv(*argv, check=True):
    return docker("exec", "-e", "REDISCLI_AUTH", redis, "redis-cli", "--raw", "-n", "2",
                  *argv, check=check).stdout.strip()

with socket.socket() as listener:
    listener.bind(("127.0.0.1", 0))
    console_port = listener.getsockname()[1]
opener = build_opener(ProxyHandler({}))

def request(path, request_body=None, expected=None):
    data = None if request_body is None else json.dumps(request_body).encode()
    try:
        with opener.open(Request(f"http://127.0.0.1:{console_port}" + path, data,
              {"Authorization": "Bearer " + token, "Content-Type": "application/json", "X-Request-ID": secrets.token_hex(18)}), timeout=10) as response:
            assert expected is None or expected == response.status
            return json.load(response)
    except HTTPError as error:
        body = json.load(error)
        if error.code == expected:
            return body
        raise RuntimeError((path, error.code, body)) from error

platform = out / "platform.json"
platform.write_text(json.dumps({"bind": "127.0.0.1", "port": console_port, "authToken": token,
  "tasksDirectory": str(out / "tasks"), "dataDirectory": str(out / "control"), "pollMillis": 500}))
platform.chmod(0o600)

def ctl(label, module=None):
    log = out / (label + ".log")
    with log.open("w") as stream:
        jarpath = os.pathsep.join(map(str, base + ([modules[module]] if module else [])))
        proc = subprocess.Popen([str(args.java), "-cp", jarpath, "io.github.rivomesh.Main", "serve", str(platform)],
                                env=env, stdout=stream, stderr=subprocess.STDOUT)
    try:
        wait_for("Controller readiness", lambda: request("/readyz"))
    except BaseException:
        stop(proc)
        raise
    return proc

def rows():
    return sorted(json.loads(kv("GET", key))["note"] for key in kv("KEYS", "rivo:catalog:row:*").splitlines())

def receipt():
    return json.loads(kv("GET", "rivo:catalog:control") or "{}")

controller = None
containers = []
try:
    docker("run", "-d", "--pull=never", "--name", pg, "-p", "127.0.0.1::5432",
           "-e", "POSTGRES_PASSWORD", "postgres:17.12", "-c", "wal_level=logical")
    containers.append(pg)
    docker("run", "-d", "--pull=never", "--name", redis, "-p", "127.0.0.1::6379",
           "-e", "REDISCLI_AUTH", "redis:7.4.2-alpine", "sh", "-ec",
           'exec redis-server --appendonly yes --appendfsync always --maxmemory-policy noeviction --requirepass "$REDISCLI_AUTH"')
    containers.append(redis)
    wait_for("PostgreSQL readiness", lambda: docker("exec", pg, "pg_isready", "-U", "postgres",
        "-h", "127.0.0.1", check=False).returncode == 0)
    wait_for("Redis readiness", lambda: kv("PING", check=False) == "PONG")
    pg_sql("CREATE SCHEMA sales; CREATE TABLE sales.orders(id bigint primary key, note text not null);"
           " ALTER TABLE sales.orders REPLICA IDENTITY FULL; INSERT INTO sales.orders VALUES (1,'snapshot');"
           " CREATE PUBLICATION external_stateful FOR TABLE sales.orders")
    postgres_url = f"jdbc:postgresql://127.0.0.1:{port(pg,5432)}/postgres"
    redis_url = f"redis://127.0.0.1:{port(redis,6379)}/2"
    controller = ctl("installed", "provider")
    caps = [row for row in request("/api/capabilities") if row["id"] == BRAND]
    assert len(caps) == 1 and caps[0]["role"] == "SINK", caps
    assert caps[0]["statefulTarget"]["profile"] == "FIXTURE_STATEFUL_V1", caps
    profiles = {row["id"]: row for row in request("/api/connection-products")}
    assert {role["role"] for role in profiles[BRAND]["roles"]} == {"SINK","SQL"}, profiles[BRAND]
    logo_url = profiles[BRAND]["dataConnector"]["logo"]
    assert logo_url.startswith(f"/connector-logo/{BRAND}/")
    with opener.open(f"http://127.0.0.1:{console_port}" + logo_url, timeout=10) as response:
        assert response.headers.get_content_type() == "image/png"
        assert response.read(8) == b"\x89PNG\r\n\x1a\n"
    def connection(id, product, endpoint, username, roles):
        return request("/api/connections", {"id": id, "name": id, "product": product, "endpoint": endpoint,
                       "username": username, "credential": password, "roles": roles})
    source = connection("test-source", "POSTGRESQL", postgres_url, "postgres", {"SOURCE": {}})
    sink = connection("test-sink", BRAND, redis_url, "default", {"SINK": {}, "SQL": {}})
    login = request("/api/connections/test-sink/test", {"expectedRevision": sink["revision"], "role": "SINK"})
    assert "REACHABLE" in json.dumps(login), login
    scope = {"revision": sink["revision"], "role": "SQL", "limit": 10,
             "sql": '{"operation":"scan","cursor":"0"}'}
    request("/api/v1/connections/test-sink/sql", scope, 200)
    config = {"formatVersion": 1, "pipelineId": "stateful-external",
              "databases": ["sales"], "sourceTables": {"sales": ["orders"]},
              "source": {"type": "POSTGRESQL", "database": "postgres", "clusterId": "fixture", "topology": "SINGLE",
                         "postgresql": {"publication": "external_stateful", "slotPrefix": "external_stateful"}},
              "journal": {"mode": "LOCAL"},
              "targets": [{"id": "stateful", "product": BRAND, "metadataSchema": "sync_meta",
                           "mappings": {"sales": "catalog"}}]}
    def pin(connection, role):
        return {"id": connection["id"], "revision": connection["revision"], "role": role}
    task = request("/api/v1/tasks", {"config": config, "bindings": {
        "source": pin(source, "SOURCE"), "targets": {"stateful": pin(sink, "SINK")}}})
    path = "/api/tasks/stateful-external"
    current = request(path + "/configuration")["config"]
    assert current["targets"][0]["connectorKind"] == "STATEFUL", current
    assert current["connectionBindings"]["targets"]["stateful"] == pin(sink, "SINK")
    request(path + "/actions", {"action": "START", "expectedRevision": task["revision"]})
    wait_for("initial snapshot", lambda: rows() == ["snapshot"])
    pg_sql("INSERT INTO sales.orders VALUES (2,'incremental')")
    wait_for("incremental applied", lambda: rows() == ["incremental", "snapshot"] and receipt().get("sequence") >= 1)
    before = receipt()
    stop(controller)
    controller = ctl("without")
    assert BRAND not in {item["id"] for item in request("/api/connection-products")}
    blocked = request(path)
    assert blocked["workerState"] == "START_BLOCKED" and blocked["problem"] == "STATEFUL_TARGET_PROVIDER_NOT_INSTALLED", blocked
    assert request(path + "/actions", {"action": "START", "expectedRevision": blocked["revision"]}, 409)
    assert receipt() == before
    pg_sql("UPDATE sales.orders SET note='after restart' WHERE id=1")
    stop(controller)
    controller = ctl("restored", "replacement")
    task = request(path)
    if task.get("workerState") != "RUNNING":
        request(path + "/actions", {"action": "START", "expectedRevision": task["revision"]})
    wait_for("original receipt resumed", lambda: rows() == ["after restart", "incremental"] and receipt()["sequence"] == before["sequence"] + 1)
    after = receipt()
    assert before["binding"] == after["binding"] and before["origin"] == after["origin"], (before, after)
    assert digest == sha256(args.core.read_bytes()).hexdigest()
    print(f"EXTERNAL_STATEFUL_TARGET_RESUMED sequence {before['sequence']}->{after['sequence']} with identical core and fingerprint")
finally:
    if controller:
        stop(controller)
    platform.unlink(missing_ok=True)
    for container in reversed(containers):
        docker("rm", "-fv", container, check=False)
