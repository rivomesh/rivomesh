#!/usr/bin/env python3
"""Verify PostgreSQL connection adoption and optional catalogue reads through Ratis entries."""

import argparse
import base64
from contextlib import ExitStack
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import shlex
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4


TASK = "/api/tasks/orders"
CONNECTIONS = "/api/connections"
CONFIGURATION = TASK + "/configuration"
BINDINGS = CONFIGURATION + "/connections"
PEERS = "abc"


def ports(count):
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for reservation in sockets:
            reservation.bind(("127.0.0.1", 0))
        return [reservation.getsockname()[1] for reservation in sockets]


def await_value(read, accept, label, seconds=45):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            result = read()
            if accept(result):
                return result
        except (OSError, subprocess.CalledProcessError):
            pass
        time.sleep(0.25)
    raise AssertionError(label)


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def run(args, home, report):
    artifact, binaries = args.artifact.resolve(), args.pg_bin.resolve()
    psql = args.psql.resolve() if args.psql else binaries / "psql"
    database, socket_dir = home / "postgres", home / "sockets"
    socket_dir.mkdir(mode=0o700)
    db_port, *available = ports(7)
    web_ports = dict(zip(PEERS, available[:3]))
    peer_ports = dict(zip(PEERS, available[3:]))
    admin_token, viewer_token, old_source, old_target, new_source, new_target, obsolete = (
        secrets.token_hex(24) for _ in range(7))
    sensitive = [old_source, old_target, new_source, new_target, obsolete, admin_token, viewer_token]
    command_key = base64.b64encode(secrets.token_bytes(32)).decode()
    sensitive.append(command_key)
    env = dict(os.environ, RM_BINDING_ADMIN=admin_token, RM_BINDING_VIEWER=viewer_token,
               RM_BINDING_COMMAND_KEY=command_key)
    loopback = build_opener(ProxyHandler({}))

    def passed(label):
        report["checks"].append(label)
        print("PASS " + label, flush=True)

    def diagnostics():
        if ("receipt" in report and (not args.verify_batch or "batch" in report)
                and (not args.verify_browse or "catalogue" in report)
                and (not args.verify_tls or "tls" in report)):
            return
        logs = sorted(home.glob("*.log")) + sorted(home.glob("*/data/logs/*.log"))
        for log in logs:
            with log.open("rb") as stream:
                stream.seek(max(0, log.stat().st_size - 5000))
                tail = stream.read().decode(errors="replace")
            for secret in sensitive:
                tail = tail.replace(secret, "[REDACTED]")
            print(f"{log.relative_to(home)}\n{tail}", file=sys.stderr)

    def pg(command, *options, sql=None, environment=None):
        return subprocess.run([binaries / command, *options], input=sql, text=True, env=environment,
                              capture_output=True, check=True, timeout=25)

    def sql(db, statement):
        result = subprocess.run([psql, "-XAt", "-v", "ON_ERROR_STOP=1", "-h", str(socket_dir), "-p", str(db_port),
                                 "-U", "admin", "-d", db], input=statement + "\n", text=True,
                                capture_output=True, check=True, timeout=20)
        return result.stdout.strip()

    def reject_credential(db, name, credential):
        result = subprocess.run([psql, "-wXAt", "-h", "127.0.0.1", "-p", str(db_port), "-U", name, "-d", db,
                                 "-c", "SELECT 1"], env=dict(os.environ, PGPASSWORD=credential, PGCONNECT_TIMEOUT="3"),
                                capture_output=True, text=True, timeout=8)
        assert result.returncode != 0 and "password authentication failed" in result.stderr

    def request(node, path, method="GET", data=None, request_id=None, viewer=False):
        headers = {"Authorization": "Bearer " + (viewer_token if viewer else admin_token),
                   "Content-Type": "application/json", "X-Request-ID": request_id or "cw05_" + uuid4().hex}
        query = Request(f"http://127.0.0.1:{web_ports[node]}{path}", headers=headers, method=method,
                        data=json.dumps(data).encode() if data is not None else None)
        try:
            with loopback.open(query, timeout=20 if "/browse?" in path else 8) as reply:
                status, raw = reply.status, reply.read()
        except HTTPError as rejected:
            status, raw = rejected.code, rejected.read()
        assert not any(value.encode() in raw for value in sensitive), "HTTP returned a fixture secret"
        return status, json.loads(raw)

    def http(node, path, method="GET", data=None, status=200, request_id=None):
        code, result = request(node, path, method, data, request_id)
        assert code == status, f"{method} {path}: {code} {result.get('code')} (expected {status})"
        return result

    def start(node, stack, suffix=""):
        log = stack.enter_context((home / (node + suffix + ".log")).open("w"))
        controller = subprocess.Popen(["nice", "-n", "15", args.java, "-XX:ActiveProcessorCount=2", "-Xmx144m",
                                       "-jar", artifact, "serve", home / (node + ".json")], stdout=log,
                                      stderr=subprocess.STDOUT, env=env, cwd=home)
        stack.callback(stop, controller)
        return controller

    def ready(node):
        return request(node, "/readyz")[0] == 200

    def finish(node, operation, task=TASK, owner="a"):
        _, receipt = await_value(lambda: request(node, task + "/control-commands/" + operation),
                                    lambda value: value[0] == 200 and value[1].get("phase") in
                                    {"SUCCEEDED", "REJECTED", "FAILED", "UNKNOWN"}, operation)
        assert receipt["phase"] == "SUCCEEDED", f"{operation}: {receipt.get('phase')} {receipt.get('code')}"
        assert receipt["ownerNodeId"] == owner
        return receipt

    def command(node, action, operation=None):
        operation = operation or "cw05_" + action.lower() + "_worker"
        revision = http(node, TASK)["revision"]
        http(node, TASK + "/actions", "POST", {"action": action, "expectedRevision": revision,
                                              "expectedOwnerNodeId": "a"}, 202, operation)
        return operation

    def rows(expected):
        return await_value(lambda: sql("destination", "SELECT string_agg(id::text, ',' ORDER BY id) FROM replica.orders;"),
                           lambda values: values == expected, "target rows " + expected, 90)

    def cut():
        row = sql("destination", "SELECT generation, fingerprint, epoch, stream_seq FROM receipts.rm_sink_job "
                  "WHERE pipeline_id='orders' AND subscription_id='pg';")
        generation, fingerprint, epoch, sequence = row.split("|")
        return generation, fingerprint, int(epoch), int(sequence)

    def snapshot():
        return sql("destination", "SELECT snapshot_id FROM receipts.rm_sink_table WHERE pipeline_id='orders';")

    def slot():
        return sql("source", "SELECT slot_name FROM pg_replication_slots WHERE database='source' AND plugin='pgoutput';")

    def slot_lsn():
        return sql("source", "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE database='source' "
                   "AND plugin='pgoutput';")

    def connection(name, endpoint, username, credential, role):
        return {"id": name, "name": name, "product": "POSTGRESQL", "username": username,
                "endpoint": endpoint, "roles": {role: {"credential": credential}}}

    def preflight(connection_id, revision, role):
        result = http("c", CONNECTIONS + f"/{connection_id}/preflight", "POST",
                      {"expectedRevision": revision, "role": role})
        assert result["role"] == role and result["revision"] == revision, result
        return {check["id"]: check["status"] for check in result["checks"]}

    tls_parameters = {}
    ssl_options = ""
    if args.verify_tls:
        certificate_directory = home / "tls"
        certificate_directory.mkdir(mode=0o700)
        foreign_authority = certificate_directory / "untrusted"
        foreign_authority.mkdir(mode=0o700)
        trusted_tls = runpy.run_path(str(Path(__file__).with_name("connection-workspace-native.py")))["trusted_tls"]
        ca, key, cert = trusted_tls(certificate_directory)
        rejected_ca, _, _ = trusted_tls(foreign_authority)
        tls_parameters = {"sslmode": "verify-full", "sslrootcert": str(ca), "channelBinding": "require"}
        ssl_options = f" -c ssl=on -c ssl_key_file={shlex.quote(str(key))} -c ssl_cert_file={shlex.quote(str(cert))}"

    def jdbc(database_name, host=None, **options):
        host = host or ("localhost" if args.verify_tls else "127.0.0.1")
        params = {"connectTimeout": 3, "socketTimeout": 15} | tls_parameters | options
        return f"jdbc:postgresql://{host}:{db_port}/{database_name}?{urlencode(params)}"

    source_url = jdbc("source")
    target_url = jdbc("destination")
    group = "binding-" + uuid4().hex[:12]
    with ExitStack() as stack:
        stack.callback(diagnostics)
        pg("initdb", "-D", str(database), "--username=admin", "--encoding=UTF8", "--auth-local=trust",
           "--auth-host=scram-sha-256", "--no-locale")
        if args.verify_tls:
            hba = database / "pg_hba.conf"
            hba.write_text("\n".join("hostssl" + line[4:] if line.startswith("host ") else line
                                     for line in hba.read_text().splitlines()) + "\n")
        pg("pg_ctl", "start", "-D", str(database), "-w", "-l", str(home / "postgres.log"), "-o",
           f"-p {db_port} -h 127.0.0.1 -c wal_level=logical -c shared_buffers=16MB -c max_connections=20 "
           f"-c unix_socket_directories={shlex.quote(str(socket_dir))}" + ssl_options)
        stack.callback(pg, "pg_ctl", "stop", "-D", str(database), "-m", "immediate", "-w")
        sql("postgres", f"""
CREATE ROLE capture LOGIN REPLICATION PASSWORD '{old_source}';
CREATE ROLE apply_worker LOGIN PASSWORD '{old_target}';
CREATE DATABASE source;
CREATE DATABASE destination OWNER apply_worker;
""")
        sql("source", """
CREATE SCHEMA sales;
CREATE TABLE sales.orders(id integer PRIMARY KEY, note text NOT NULL);
ALTER TABLE sales.orders REPLICA IDENTITY FULL;
INSERT INTO sales.orders VALUES (1,'snapshot');
GRANT USAGE ON SCHEMA sales TO capture;
GRANT SELECT ON sales.orders TO capture;
CREATE PUBLICATION binding_capture FOR TABLE sales.orders;
""")
        if args.verify_tls:
            sql("source", "GRANT USAGE ON SCHEMA sales TO apply_worker;")
        for node in PEERS:
            tasks = home / node / "tasks"
            tasks.mkdir(parents=True, mode=0o700)
            config = {"bind": "127.0.0.1", "port": web_ports[node], "tasksDirectory": str(tasks),
                      "dataDirectory": str(home / node / "data"), "autoStart": node == "a", "pollMillis": 150,
                      "workerHeapMiB": 128, "users": [
                          {"id": "admin", "role": "ADMIN", "token": "${RM_BINDING_ADMIN}"},
                          {"id": "viewer", "role": "VIEWER", "token": "${RM_BINDING_VIEWER}"}],
                      "cluster": {"id": group, "nodeId": node, "heartbeatMillis": 500, "leaseMillis": 12000,
                                  "ratis": {"peers": peer_ports, "commandKey": "${RM_BINDING_COMMAND_KEY}",
                                            "voterOnlyNodes": ["c"]}}}
            (home / (node + ".json")).write_text(json.dumps(config))
        pipeline = {"formatVersion": 1, "pipelineId": "orders", "nodeId": "a", "databases": ["sales"],
                    "source": {"type": "POSTGRESQL", "clusterId": group, "topology": "SINGLE", "database": "source",
                               "username": "capture", "password": old_source,
                               "postgresql": {"url": source_url, "publication": "binding_capture",
                                              "slotPrefix": "binding_native"}},
                    "targets": [{"id": "pg", "product": "POSTGRESQL", "url": target_url, "username": "apply_worker",
                                 "password": old_target, "mappings": {"sales": "replica"}, "metadataSchema": "receipts"}],
                    "journal": {"mode": "LOCAL"}, "leaseMillis": 7500, "heartbeatMillis": 500,
                    "pollIntervalMillis": 150, "retryDelayMillis": 200, "chunkSize": 1}
        (home / "a" / "tasks" / "orders.yml").write_text(json.dumps(pipeline))
        controllers = {node: start(node, stack) for node in PEERS}
        await_value(lambda: all(ready(node) for node in PEERS), bool, "Ratis quorum readiness", 90)
        rows("1")
        sql("source", "INSERT INTO sales.orders VALUES (2,'online');")
        rows("1,2")
        initial, snapshot_id, original_slot = cut(), snapshot(), slot()
        relation = sql("destination", "SELECT 'replica.orders'::regclass::oid;")
        assert initial[3] > 0 and snapshot_id and original_slot
        stopped = command("b", "STOP")
        finish("c", stopped)
        await_value(slot, lambda name: name == original_slot and sql("source", "SELECT active FROM pg_replication_slots "
                    "WHERE database='source' AND plugin='pgoutput';") == "f", "original slot released")
        initial = cut()
        if args.verify_tls:
            original_lsn = slot_lsn()
            assert original_lsn, "the original PostgreSQL slot has no durable checkpoint"
        passed("A native flow has a snapshot and CDC receipt and stops through a different management entry")

        original = http("b", CONFIGURATION)
        assert "connectionBindings" not in original["config"]
        assert isinstance(original["config"]["source"]["password"], dict)
        previous = connection("capture", source_url, "capture", old_source if args.verify_tls else obsolete, "SOURCE")
        if args.verify_tls:
            previous["roles"]["SINK"] = {"username": "apply_worker", "credential": old_target, "businessSchema": "sales"}
        first = http("c", CONNECTIONS, "POST", previous, 201)
        if args.verify_tls:
            view = http("b", CONNECTIONS + "/capture")
            assert view["endpoint"] == source_url and "sslmode=verify-full" in view["endpoint"], view
            assert view["roles"]["SINK"]["username"] == "apply_worker", view
            assert all(view["roles"][role]["credentialOverride"] for role in ("SOURCE", "SINK")), view
            source_checks = preflight("capture", first["revision"], "SOURCE")
            sink_checks = preflight("capture", first["revision"], "SINK")
            assert source_checks["POSTGRESQL_REPLICATION_ROLE"] == "VERIFIED", source_checks
            assert sink_checks["DESTINATION_BUSINESS_SCHEMA"] == "VERIFIED", sink_checks
            native_rejections = {}
            for connection_id, endpoint in (("wrong-ca", jdbc("source", sslrootcert=str(rejected_ca))),
                                             ("wrong-host", jdbc("source", host="127.0.0.1"))):
                rejected = http("c", CONNECTIONS, "POST", connection(connection_id, endpoint, "capture", old_source,
                                                                    "SOURCE"), 201)
                revision = rejected["revision"]
                checks = preflight(connection_id, revision, "SOURCE")
                assert checks["LOGIN"] == "FAILED", checks
                scope = {"revision": revision, "role": "SOURCE", "catalog": "source", "schema": "sales"}
                status, failure = request("c", f"/api/v1/connections/{connection_id}/catalog?" + urlencode(scope))
                assert status >= 400 and "items" not in failure and failure.get("code"), (status, failure)
                native_rejections[connection_id] = {"login": checks["LOGIN"], "catalogueCode": failure["code"]}
                if connection_id == "wrong-ca":
                    wrong_ca_revision = revision
            passed("PostgreSQL verify-full admits the trusted saved endpoint and rejects a foreign CA or incorrect hostname")
        source = connection("capture", source_url, "capture", new_source, "SOURCE")
        if args.verify_tls:
            source["roles"]["SINK"] = {"username": "apply_worker", "businessSchema": "sales"}
        source.pop("id")
        source.pop("product")
        source["expectedRevision"] = first["revision"]
        current = http("b", CONNECTIONS + "/capture", "PUT", source)
        target = http("c", CONNECTIONS, "POST", connection("apply", target_url, "apply_worker", new_target, "SINK"), 201)
        assert http("a", CONNECTIONS + "/capture")["revision"] == current["revision"]
        assert http("b", CONNECTIONS + "/apply")["revision"] == target["revision"]
        stale = {"source": {"id": "capture", "revision": first["revision"], "role": "SOURCE"}}
        rejected = request("b", BINDINGS + "/validate", "POST",
                           {"expectedRevision": original["revision"], "bindings": stale})
        assert rejected[0] == 409 and rejected[1]["code"] == "CONNECTION_REVISION_CHANGED"
        bindings = {"source": {"id": "capture", "revision": current["revision"], "role": "SOURCE"},
                    "targets": {"pg": {"id": "apply", "revision": target["revision"], "role": "SINK"}}}
        body = {"expectedRevision": original["revision"], "bindings": bindings}
        assert request("c", BINDINGS + "/validate", "POST", body, viewer=True)[0] == 403
        assert request("c", CONNECTIONS + "/capture", viewer=True)[0] == 403
        preview = http("b", BINDINGS + "/validate", "POST", body)
        assert preview["migrationRequired"] is False and preview["stateStoreChanged"] is False
        assert any(path.startswith("/connectionBindings") for path in preview["changedPaths"])
        operation = "cw05_bind_stopped_flow"
        http("c", BINDINGS, "PUT", body, 202, operation)
        finish("b", operation)
        updated = http("b", CONFIGURATION)
        assert updated["revision"] != original["revision"] and updated["config"]["connectionBindings"] == bindings
        assert http("a", CONFIGURATION)["config"]["connectionBindings"] == bindings
        assert isinstance(updated["config"]["targets"][0]["password"], dict)
        rejected = request("b", BINDINGS, "PUT", body)
        assert rejected[0] == 409 and rejected[1]["code"] == "REVISION_CHANGED"
        assert cut() == initial and snapshot() == snapshot_id
        passed("Peer entry previews and commits pinned source and target credentials without changing the stopped cut")
        passed("Stale connection and task revisions, and viewer access to binding and credentials, are refused")

        for node in PEERS:
            raft = home / node / "data" / "ratis-control"
            records = [path.read_bytes() for path in raft.rglob("*") if path.is_file() and path.name.startswith("log")]
            assert any(b"connections/capture" in raw for raw in records), f"Missing replicated record at {node}"
            assert not any(secret.encode() in raw for secret in sensitive for raw in records), f"Plaintext raft log at {node}"
        passed("All three replicated Raft logs contain the connection key and no fixture credential")
        for node in PEERS:
            for retired in ("/api/v1/metadata-collections", "/api/v1/exchange"):
                assert request(node, retired)[0] == 404
        passed("Retired collection and exchange routes are absent on every Ratis controller")

        sql("postgres", f"ALTER ROLE capture PASSWORD '{new_source}';")
        reject_credential("source", "capture", old_source)
        if args.verify_tls:
            source_checks = preflight("capture", current["revision"], "SOURCE")
            sink_checks = preflight("capture", current["revision"], "SINK")
            assert source_checks["POSTGRESQL_REPLICATION_ROLE"] == "VERIFIED", source_checks
            assert sink_checks["DESTINATION_BUSINESS_SCHEMA"] == "VERIFIED", sink_checks
            native_scope = {"revision": current["revision"], "role": "SOURCE", "catalog": "source", "schema": "sales"}
            catalog = http("c", "/api/v1/connections/capture/catalog?" + urlencode(native_scope))
            assert [entry["name"] for entry in catalog["items"]] == ["orders"], catalog
            assert slot_lsn() == original_lsn, (slot_lsn(), original_lsn)
            passed("Only the SOURCE credential rotates on the saved connection and V1 catalogue works while SINK keeps its own credential")
        sql("postgres", f"ALTER ROLE apply_worker PASSWORD '{new_target}';")
        reject_credential("destination", "apply_worker", old_target)

        draft = json.loads(json.dumps(updated["config"]))
        draft["targets"][0]["mappings"] = {"sales": "draft_target"}
        projection_route = CONFIGURATION + "/preview-mapping"
        payload = {"config": draft, "expectedRevision": updated["revision"]}
        assert request("c", projection_route, "POST", payload, viewer=True)[0] == 403
        assert request("c", projection_route, "POST", {**payload, "expectedRevision": original["revision"]})[0] == 409
        projection = http("c", projection_route, "POST", payload)
        assert projection["nodeId"] == "a" and projection["observedAt"], projection
        assert projection["projectionPreview"]["tables"][0]["targetNamespace"] == "draft_target", projection
        assert not any(secret in json.dumps(projection) for secret in sensitive)
        assert http("b", CONFIGURATION)["config"]["targets"][0]["mappings"] == {"sales": "replica"}
        assert cut() == initial and snapshot() == snapshot_id and slot() == original_slot
        passed("Ratis draft mapping runs on the owner using saved credentials and leaves the task revision, slot and receipts intact")

        if args.verify_browse:
            sql("source", "CREATE TABLE sales.private_orders(id integer PRIMARY KEY);")
            path = CONNECTIONS + "/capture"
            pinned = {"revision": current["revision"], "role": "SOURCE", "executorNodeId": "b"}

            def browse(kind, names, **scope):
                page = http("c", path + "/browse?" + urlencode(pinned | scope))
                assert page["nodeId"] == "b" and page["revision"] == current["revision"], page
                assert page["kind"] == kind and [item["name"] for item in page["items"]] == names, page
                assert "rows" not in page and "endpoint" not in page, page
                return page

            browse("CATALOG", ["source"])
            browse("SCHEMA", ["sales"], catalog="source", after="public")
            browse("TABLE", ["orders"], catalog="source", schema="sales")
            selected = {"catalog": "source", "schema": "sales", "table": "orders", "limit": 1}
            first_page = browse("COLUMN", ["id"], **selected)
            browse("COLUMN", ["note"], **selected, after=first_page["next"])
            assert request("c", path + "/browse?" + urlencode(pinned), viewer=True)[0] == 403
            denied = http("c", path + "/browse?" + urlencode(pinned | {"executorNodeId": "c"}), status=409)
            assert denied["code"] == "CONNECTION_EXECUTOR_UNAVAILABLE"
            denied_path, denied_revision = (CONNECTIONS + "/wrong-ca", wrong_ca_revision) if args.verify_tls else (
                path, current["revision"])
            denied_scope = pinned | {"revision": denied_revision, "role": "SINK"}
            denied = http("c", denied_path + "/browse?" + urlencode(denied_scope), status=409)
            assert denied["code"] == "CONNECTION_ROLE_DISABLED"
            denied = http("c", path + "/browse?" + urlencode(pinned | {"revision": first["revision"]}), status=409)
            assert denied["code"] == "CONNECTION_REVISION_CHANGED"
            denied = http("c", path + "/preview?" + urlencode(pinned | selected), status=400)
            assert denied["code"] == "CONNECTION_EXPLORER_REQUEST_INVALID"
            local = http("c", path + "/preview?" + urlencode({"revision": current["revision"], "role": "SOURCE"} | selected))
            assert local["nodeId"] == "c" and len(local["rows"]) == 1, local
            public = "/api/v1/connections/capture"
            v1 = http("c", public + "/catalog?" + urlencode(pinned | {"catalog": "source", "schema": "sales"}))
            assert v1["nodeId"] == "b" and [item["name"] for item in v1["items"]] == ["orders"]
            relation_scope = pinned | {"catalog": "source", "schema": "sales", "table": "orders", "format": "POSTGRESQL"}
            result = http("c", public + "/relation?" + urlencode(relation_scope))
            assert result["nodeId"] == "b" and result["revision"] == current["revision"], result
            assert result["relation"]["columns"][0]["projection"]["type"] == "integer"
            assert result["relation"]["constraintsAndIndexes"]["primaryKeys"][0]["column"] == "id"
            assert request("c", public + "/relation?" + urlencode(relation_scope), viewer=True)[0] == 403
            passed("Remote PostgreSQL catalogue preserves table grants, pagination, role and revision, while row preview stays local")
            report["catalogue"] = {"ingress": "c", "executor": "b", "visibleObjectsOnly": True,
                                   "deniedRoleViewerVoterAndStaleRevision": True, "localRowsOnly": True}

        stop(controllers["a"])
        sql("source", "INSERT INTO sales.orders VALUES (3,'offline');")
        controllers["a"] = start("a", stack, "-restarted")
        await_value(lambda: ready("a"), bool, "owner recovery", 90)
        assert http("b", CONFIGURATION)["config"]["connectionBindings"] == bindings
        assert http("a", TASK)["desired"] == "STOPPED" and cut() == initial
        resumed = command("c", "START")
        finish("b", resumed)
        rows("1,2,3")
        delivered = cut()
        assert delivered[:2] == initial[:2] and delivered[2] > initial[2] and delivered[3] == initial[3] + 1
        assert snapshot() == snapshot_id and slot() == original_slot
        assert sql("destination", "SELECT 'replica.orders'::regclass::oid;") == relation
        report["receipt"] = {"beforeSequence": initial[3], "afterSequence": delivered[3],
                             "targetOid": relation, "snapshotPreserved": True, "slotPreserved": True,
                             "generationPreserved": True, "fingerprintPreserved": True}
        passed("After the owner restarts, CDC uses the rotated credentials and delivers the offline commit once")
        if args.verify_tls:
            resumed_lsn = await_value(slot_lsn, lambda value: sql("source", f"SELECT '{value}'::pg_lsn > "
                                      f"'{original_lsn}'::pg_lsn;") == "t", "original slot advances after resumed CDC")
            ssl_sessions = sql("source", "SELECT ssl FROM pg_stat_ssl WHERE pid IN (SELECT active_pid "
                               "FROM pg_replication_slots WHERE database='source' AND plugin='pgoutput');")
            assert ssl_sessions == "t", ssl_sessions
            report["tls"] = {"mode": "verify-full", "channelBinding": "require", "serverTlsOnly": True,
                             "independentRoleRotation": True, "v1Catalogue": True, "credentialsRedacted": True,
                             "rejections": native_rejections, "originalSlot": original_slot,
                             "originalConfirmedLsn": original_lsn, "resumedConfirmedLsn": resumed_lsn}
            passed("The original native replication slot advances its LSN over TLS after restart without rewriting the target snapshot")
        if not args.verify_batch:
            return

        finish("b", command("c", "STOP", "cw05_stop_for_batch"))
        sibling_config = deepcopy(pipeline)
        sibling_config.update(pipelineId="orders_sibling", nodeId="b")
        sibling_config["source"]["postgresql"]["slotPrefix"] = "binding_sibling"
        sibling_config["targets"][0].update(password=new_target, metadataSchema="sibling_receipts",
                                           mappings={"sales": "replica_side"})
        sibling = "/api/tasks/orders_sibling"
        seed_operation = "cw05_create_bound_sibling"
        http("c", "/api/tasks", "POST", {"ownerNodeId": "b", "config": sibling_config,
                                        "bindings": {"source": bindings["source"]}}, 202, seed_operation)
        finish("c", seed_operation, sibling, "b")
        before = {path: http("c", path + "/configuration") for path in (TASK, sibling)}
        assert all(http("c", path)["desired"] == "STOPPED" for path in before)
        assert all(task["config"]["connectionBindings"]["source"] == bindings["source"] for task in before.values())
        batch_secret = secrets.token_hex(24)
        sensitive.append(batch_secret)
        source["roles"]["SOURCE"] = {"credential": batch_secret}
        source["expectedRevision"] = current["revision"]
        active = http("b", CONNECTIONS + "/capture", "PUT", source)
        next_pin = {"id": "capture", "revision": active["revision"], "role": "SOURCE"}
        planned = {path: {"expectedRevision": task["revision"], "bindings": {"source": next_pin}}
                   for path, task in before.items()}
        for path, body in planned.items():
            check = http("c", path + "/configuration/connections/validate", "POST", body)
            assert check["migrationRequired"] is False and check["stateStoreChanged"] is False
            assert "/connectionBindings/source/revision" in check["changedPaths"]
            assert set(check["changedPaths"]) <= {"/connectionBindings/source/revision", "/source/password"}

        stop(controllers["a"])
        await_value(lambda: ready("b") and ready("c"), bool, "quorum without task owner", 90)
        first_batch = "cw05_batch_orders"
        accepted = http("c", BINDINGS, "PUT", planned[TASK], 202, first_batch)
        assert accepted["phase"] == "QUEUED" and accepted["requestId"] == first_batch
        assert http("b", TASK + "/control-commands/latest") == accepted
        assert http("b", TASK + "/control-commands/" + first_batch) == accepted
        assert http("b", CONFIGURATION)["revision"] == before[TASK]["revision"]
        assert http("c", sibling + "/control-commands/latest")["requestId"] == seed_operation
        assert http("c", sibling + "/configuration")["revision"] == before[sibling]["revision"]

        second_batch = "cw05_batch_sibling"
        http("c", sibling + "/configuration/connections", "PUT", planned[sibling], 202, second_batch)
        side_receipt = finish("c", second_batch, sibling, "b")
        assert http("c", sibling + "/control-commands/latest") == side_receipt
        assert http("b", TASK + "/control-commands/latest") == accepted
        controllers["a"] = start("a", stack, "-batch-restarted")
        await_value(lambda: ready("a"), bool, "queued task owner recovers", 90)
        first_receipt = finish("b", first_batch)
        assert http("c", TASK + "/control-commands/latest") == first_receipt
        for path in planned:
            visible = http("c", path + "/configuration")
            assert visible["revision"] != before[path]["revision"]
            assert visible["config"]["connectionBindings"]["source"] == next_pin
            assert http("c", path)["desired"] == "STOPPED"
        assert cut() == delivered and snapshot() == snapshot_id
        report["batch"] = {"taskCount": len(planned), "commands": [first_batch, second_batch],
                           "queuedReconciled": True, "siblingIndependent": True, "checkpointPreserved": True}
        passed("A shared connection revision is applied to two stopped tasks with independent receipts")
        passed("The queued task reconciles through its exact receipt after owner restart without resubmission")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", required=True, type=Path)
    parser.add_argument("--pg-bin", required=True, type=Path)
    parser.add_argument("--psql", type=Path)
    parser.add_argument("--java", default="java")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--verify-batch", action="store_true", help="Also verify two stopped tasks sharing one connection")
    parser.add_argument("--verify-browse", action="store_true", help="Also verify remote catalogue and local row scope")
    parser.add_argument("--verify-tls", action="store_true", help="Require verified PostgreSQL TLS and exercise independent saved credentials")
    args = parser.parse_args()
    with args.artifact.open("rb") as artifact:
        digest = hashlib.file_digest(artifact, "sha256").hexdigest()
    report = {"status": "FAIL", "artifactSha256": digest, "checks": [],
              "postgresVersion": subprocess.check_output([args.pg_bin / "postgres", "--version"], text=True).strip(),
              "runtime": subprocess.run([args.java, "-version"], capture_output=True, text=True,
                                        check=True).stderr.splitlines()[0]}
    try:
        with tempfile.TemporaryDirectory(prefix="rm-bind-") as temporary:
            run(args, Path(temporary), report)
        report["status"] = "PASS"
    finally:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
