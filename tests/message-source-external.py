#!/usr/bin/env python3
"""Exercise a new message source on an unchanged core with native Redis and PostgreSQL."""

import argparse
from base64 import b64decode
from hashlib import file_digest
import json
import os
from pathlib import Path
import runpy
import secrets
import socket
import subprocess
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
shared = runpy.run_path(str(ROOT / "tests/message-connector-legacy.py"))
command, wait_for, stop, port = (shared[key] for key in ("command", "wait_for", "stop", "port"))
MAIN = "io.github.rivomesh.Main"
PRODUCT = "FIXTURE_REDIS_MESSAGE"
PIPELINE = "external-event-channel"
MISSING = "MESSAGE_SOURCE_PROVIDER_NOT_INSTALLED"
LOGO = b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAABgAAAAYCAIAAABvFaqvAAAAlklEQVR4nKXVbQqAIAwG4F2mI3XGbtYB+h8kGGL7eN3eQAjJPejUKed1"
    "t7btB926IP1DWyNc5g6tvBBnzUrriv1BKB8ob1lFQxnLVRwIW5HiQ5EFlBCyFlYQpIKXuUOQtcDIAoRH1pbGQCqezJE7i/KugbUUztE"
    "yI6mTnczr4q7ld9q1dGHL1zanHhGKtYRWlPX3FRnWA/cJlB68q8y4AAAAAElFTkSuQmCC")


def sha(path):
    with path.open("rb") as source:
        return file_digest(source, "sha256").hexdigest()


def package(args):
    classes = args.output / "classes"
    classpath = os.pathsep.join(map(str, (args.core, args.redis)))
    command(str(args.java.with_name("javac")), "--release", "21", "-cp", classpath, "-d", str(classes),
            str(ROOT / "tests/connectors/ExternalMessageSource.java"))
    entry = "io.github.rivomesh.fixture.message.ExternalMessageSource"
    modules = {}
    for label, implementation, has_logo in (
            ("original", entry, True), ("replacement", entry + "$Replacement", False)):
        jar = args.output / (label + ".jar")
        with ZipFile(jar, "w") as archive:
            for path in sorted(classes.rglob("*.class")):
                archive.write(path, path.relative_to(classes).as_posix())
            archive.writestr("META-INF/services/io.github.rivomesh.api.MessageSourceProvider", implementation + "\n")
            if has_logo:
                archive.writestr("META-INF/rivomesh/event-channel/logo.png", LOGO)
        modules[label] = jar
    return modules


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("java", "core", "redis", "postgres", "output"):
        parser.add_argument("--" + name, type=lambda path: Path(path).absolute(), required=True)
    parser.add_argument("--dependency", type=lambda path: Path(path).resolve(strict=True), action="append", default=[])
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True, mode=0o700)
    checksum = sha(args.core)
    runtime_tree_digest = runpy.run_path(str(ROOT / "tests/product-bundle-isolation.py"))["core_tree_digest"]
    runtime = runtime_tree_digest()
    modules = package(args)

    suffix = secrets.token_hex(4)
    pg, redis = (f"rivo-message-source-{service}-{suffix}" for service in ("pg", "redis"))
    password, token = secrets.token_hex(24), secrets.token_hex(24)
    environment = dict(os.environ, POSTGRES_PASSWORD=password, REDISCLI_AUTH=password)
    containers = []
    controller = None
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        console_port = listener.getsockname()[1]
    platform = args.output / "platform.json"
    platform.write_text(json.dumps({"bind": "127.0.0.1", "port": console_port, "pollMillis": 500, "authToken": token,
                                    "dataDirectory": str(args.output / "control"),
                                    "tasksDirectory": str(args.output / "tasks")}))
    platform.chmod(0o600)

    def docker(*args, check=True):
        return subprocess.run(("docker", *args), env=environment, text=True, capture_output=True, check=check, timeout=50)

    def query(statement):
        return docker("exec", pg, "psql", "-U", "postgres", "-At", "-v", "ON_ERROR_STOP=1", "-c", statement).stdout.strip()

    def broker(*arguments, mode="--raw", check=True):
        return docker("exec", "-e", "REDISCLI_AUTH", redis, "redis-cli", mode,
                      *arguments, check=check).stdout.strip()

    def invoker(module):
        jars = [args.core, args.redis, args.postgres, *args.dependency]
        if module:
            jars.append(modules[module])
        return (str(args.java), "-Xmx256m", "-cp", os.pathsep.join(map(str, jars)), MAIN)

    def request(path, body=None, expected=200):
        address = f"http://127.0.0.1:{console_port}{path}"
        payload = None if body is None else json.dumps(body).encode()
        req = Request(address, payload, {"Authorization": "Bearer " + token, "Content-Type": "application/json",
                                         "X-Request-ID": "fixture_" + secrets.token_hex(12)})
        try:
            with urlopen(req, timeout=10) as response:
                assert response.status == expected, (path, response.status, expected)
                return response.read() if response.headers.get_content_type() == "image/png" else json.load(response)
        except HTTPError as failure:
            response = json.load(failure)
            if failure.code == expected:
                return response
            raise RuntimeError((path, failure.code, response)) from failure

    def serve(label, module=None):
        with (args.output / (label + ".log")).open("w") as stream:
            running = subprocess.Popen((*invoker(module), "serve", str(platform)), env=environment,
                                       stdout=stream, stderr=subprocess.STDOUT)
        try:
            wait_for("Controller ready", lambda: request("/readyz"))
        except BaseException:
            stop(running)
            raise
        return running

    def native_state(message_id, sequence):
        rows = query("SELECT message_id FROM landing.messages ORDER BY message_id").splitlines()
        if rows != [f"{i}-0" for i in range(1, sequence + 1)]:
            return None
        assert query("SELECT convert_from(decode(message_fields->0->>'value','base64'),'UTF8') "
                     "FROM landing.messages ORDER BY message_id").splitlines() == ["first", "second"][:sequence]
        groups = json.loads(broker("XINFO", "GROUPS", "events", mode="--json"))
        if len(groups) != 1 or groups[0]["pending"] != 0 or groups[0]["last-delivered-id"] != message_id:
            return None
        receipt = query("SELECT fingerprint,generation,stream_seq,transaction_id,transaction_hash "
                        f"FROM rm_receipts.rm_sink_job WHERE pipeline_id='{PIPELINE}' AND subscription_id='sink'").split("|")
        if len(receipt) != 5 or receipt[2] != str(sequence):
            return None
        assert len(receipt[0]) == 64 and receipt[1] and receipt[3] and len(receipt[4]) == 64, receipt
        return {"fingerprint": receipt[0], "generation": receipt[1], "sequence": int(receipt[2]),
                "transactionId": receipt[3], "transactionHash": receipt[4], "redisGroup": groups[0]["name"],
                "messageId": groups[0]["last-delivered-id"], "pending": groups[0]["pending"]}

    try:
        docker("run", "-d", "--pull=never", "--name", pg, "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD", "postgres:17.12")
        containers.append(pg)
        docker("run", "-d", "--pull=never", "--name", redis, "-p", "127.0.0.1::6379", "-e", "REDISCLI_AUTH",
               "redis:7.4.2-alpine", "sh", "-ec",
               'exec redis-server --appendonly yes --appendfsync always --requirepass "$REDISCLI_AUTH"')
        containers.append(redis)
        wait_for("PostgreSQL ready", lambda: docker("exec", pg, "pg_isready", "-U", "postgres",
                                                   "-h", "127.0.0.1", check=False).returncode == 0)
        wait_for("Redis ready", lambda: broker("PING", check=False) == "PONG")
        assert broker("XADD", "events", "1-0", "payload", "first") == "1-0"
        pg_url, redis_url = (f"jdbc:postgresql://127.0.0.1:{port(pg, 5432)}/postgres",
                             f"redis://127.0.0.1:{port(redis, 6379)}")
        draft = {"formatVersion": 1, "pipelineId": PIPELINE, "databases": ["redis"],
                 "source": {"type": PRODUCT, "clusterId": "fixture", "topology": "SINGLE",
                            "message": {"options": {"eventChannel": "events", "consumerGroup": "fixture"}}},
                 "journal": {"mode": "LOCAL"},
                 "targets": [{"id": "sink", "product": "POSTGRESQL", "syncMode": "INCREMENTAL_ONLY",
                              "metadataSchema": "rm_receipts", "mappings": {"redis": "landing"}}]}
        inline = json.loads(json.dumps(draft))
        inline["pipelineId"] = PIPELINE + "-preflight"
        inline["source"]["connectorKind"] = "MESSAGE_SOURCE"
        inline["source"]["password"] = "${REDISCLI_AUTH}"
        inline["source"]["message"]["url"] = redis_url
        inline["targets"][0].update(url=pg_url, username="postgres", password="${POSTGRES_PASSWORD}")
        task_file = args.output / "cli.json"
        task_file.write_text(json.dumps(inline))

        def cli(module):
            return subprocess.run((*invoker(module), "check", str(task_file)), env=environment,
                                  text=True, capture_output=True, timeout=30)

        missing = cli(None)
        assert missing.returncode != 0 and MISSING in missing.stderr, missing.stderr
        installed = cli("original")
        assert installed.returncode == 0, installed.stderr
        for code, options in (
                ("MESSAGE_SOURCE_OPTION_REQUIRED", {"eventChannel": "events"}),
                ("MESSAGE_SOURCE_OPTION_UNKNOWN", {"eventChannel": "events", "consumerGroup": "fixture", "otherOption": "no"}),
                ("MESSAGE_SOURCE_OPTION_INVALID", {"eventChannel": "events", "consumerGroup": 3})):
            invalid = json.loads(json.dumps(inline))
            invalid["source"]["message"]["options"] = options
            task_file.write_text(json.dumps(invalid))
            rejected = cli("original")
            assert rejected.returncode != 0 and code in rejected.stderr, rejected.stderr
        assert json.loads(broker("XINFO", "GROUPS", "events", mode="--json")) == []

        controller = serve("installed", "original")
        profiles = {item["id"]: item for item in request("/api/connection-products")}
        assert {role["role"] for role in profiles[PRODUCT]["roles"]} == {"SOURCE"}, profiles[PRODUCT]
        capabilities = [row for row in request("/api/capabilities") if row["id"] == PRODUCT]
        assert len(capabilities) == 1 and capabilities[0]["role"] == "SOURCE", capabilities
        source_profile = capabilities[0]["messageSource"]
        assert source_profile["namespace"] == "redis" and source_profile["profile"] == "fixture-event-channel-v1"
        logo = source_profile["logo"]
        assert logo.startswith(f"/connector-logo/{PRODUCT}/") and request(logo) == LOGO

        def connection(id, product, endpoint, role, username):
            return request("/api/connections", {"id": id, "name": id, "product": product, "endpoint": endpoint,
                                               "username": username, "credential": password, "roles": {role: {}}}, 201)

        source = connection("fixture-source", PRODUCT, redis_url, "SOURCE", "default")
        target = connection("fixture-target", "POSTGRESQL", pg_url, "SINK", "postgres")
        probed = request("/api/connections/fixture-source/test", {"expectedRevision": source["revision"], "role": "SOURCE"})
        assert probed["lastTest"]["status"] == "REACHABLE" and password not in json.dumps(probed), probed
        catalog = request("/api/v1/connections/fixture-source/catalog?role=SOURCE&revision=" + source["revision"])
        assert catalog["kind"] == "STREAM" and any(item["name"] == "events" for item in catalog["items"]), catalog

        def pin(connection, role):
            return {"id": connection["id"], "revision": connection["revision"], "role": role}

        bindings = {"source": pin(source, "SOURCE"), "targets": {"sink": pin(target, "SINK")}}
        task = request("/api/v1/tasks", {"config": draft, "bindings": bindings}, 201)
        path = "/api/tasks/" + PIPELINE
        config = request(path + "/configuration")["config"]
        assert config["source"]["connectorKind"] == "MESSAGE_SOURCE" and config["connectionBindings"] == bindings
        exported = request("/api/v1/tasks/" + PIPELINE + "/configuration/export")["yaml"]
        assert "eventChannel" in exported and "fixture-source" in exported
        assert all(value not in exported for value in (redis_url, pg_url, password))
        request(path + "/actions", {"action": "START", "expectedRevision": task["revision"]}, 202)
        before = wait_for("Original worker applied the first message", lambda: native_state("1-0", 1))

        stop(controller)
        controller = serve("without")
        assert PRODUCT not in {item["id"] for item in request("/api/connection-products")}
        request(logo, expected=404)
        blocked = request(path)
        assert blocked["workerState"] == "START_BLOCKED" and blocked["problem"] == MISSING, blocked
        request(path + "/actions", {"action": "START", "expectedRevision": blocked["revision"]}, 409)
        assert native_state("1-0", 1) == before
        assert broker("XADD", "events", "2-0", "payload", "second") == "2-0"

        stop(controller)
        controller = serve("restored", "replacement")
        restored = [row for row in request("/api/capabilities") if row["id"] == PRODUCT]
        assert len(restored) == 1 and not restored[0]["messageSource"]["logo"], restored
        request(logo, expected=404)
        task = request(path)
        if task["workerState"] != "RUNNING":
            request(path + "/actions", {"action": "START", "expectedRevision": task["revision"]}, 202)
        after = wait_for("Replacement worker resumed the original receipt", lambda: native_state("2-0", 2))
        for key in ("fingerprint", "generation", "redisGroup"):
            assert before[key] == after[key], (before, after)
        for key in ("transactionId", "transactionHash"):
            assert before[key] != after[key], (before, after)
        assert sha(args.core) == checksum and runtime_tree_digest() == runtime
        (args.output / "manifest.json").write_text(json.dumps({
            "status": "PASS", "coreSha256": checksum, "runtimeSourceSha256": runtime,
            "product": PRODUCT, "before": before, "after": after, "missingProvider": MISSING,
            "bundledLogo": logo, "replacementWithoutLogo": True
        }, indent=2) + "\n")
        print(f"EXTERNAL_MESSAGE_SOURCE_RESUMED sequence {before['sequence']}->{after['sequence']} with unchanged core")
    finally:
        if controller:
            stop(controller)
        platform.unlink(missing_ok=True)
        for container in reversed(containers):
            docker("rm", "-fv", container, check=False)


if __name__ == "__main__":
    main()
