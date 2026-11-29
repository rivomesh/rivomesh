#!/usr/bin/env python3
"""Verify read-only PostgreSQL route recovery observations on two isolated native instances."""
import argparse
import base64
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--artifact", type=Path, required=True)
parser.add_argument("--postgres-bin", type=Path, required=True)
parser.add_argument("--java", default="java")
parser.add_argument("--javac", default="javac")
parser.add_argument("--psql", default="psql")
parser.add_argument("--ratis-console", action="store_true",
                    help="check the real signed owner response using a disposable three-member Ratis group")
args = parser.parse_args()

with tempfile.TemporaryDirectory(prefix="rm-xdb-review-", dir="/tmp") as directory:
    root = Path(directory).resolve()
    password = secrets.token_hex(18)
    secret = root / "password"
    secret.write_text(password + "\n")
    secret.chmod(0o600)
    environment = dict(os.environ, PGPASSWORD=password, RIVOMESH_CROSS_ROUTE_PG_PASSWORD=password)
    with socket.socket() as a, socket.socket() as b:
        a.bind(("127.0.0.1", 0))
        b.bind(("127.0.0.1", 0))
        ports = dict(original=a.getsockname()[1], candidate=b.getsockname()[1])
    processes = []

    def run(command, timeout=25, expected_returncode=0):
        result = subprocess.run(command, env=environment, text=True, capture_output=True, timeout=timeout)
        if result.returncode != expected_returncode:
            raise RuntimeError(result.stderr.replace(password, "[redacted]"))
        return result.stdout.strip()

    def sql(server, statement, *, database=None):
        return run([args.psql, "-h", "127.0.0.1", "-p", str(ports[server]), "-U", "postgres", "-d", database or server,
                    "-XqAt", "-v", "ON_ERROR_STOP=1", "-c", statement], timeout=5)

    def start(server):
        data = root / server
        run([args.postgres_bin / "initdb", "-D", data, "-U", "postgres", "--auth=scram-sha-256", "--pwfile=" + str(secret),
             "--no-locale", "-E", "UTF8"])
        log_file = root / f"{server}.log"
        with log_file.open("wb") as log:
            process = subprocess.Popen([args.postgres_bin / "postgres", "-D", data, "-h", "127.0.0.1", "-p", str(ports[server]),
                                        "-k", root, "-c", "shared_buffers=16MB", "-c", "max_prepared_transactions=4"],
                                       stdout=log, stderr=log)
        processes.append(process)
        until = time.monotonic() + 10
        while True:
            try:
                version = sql(server, "SHOW server_version", database="postgres")
                sql(server, f"CREATE DATABASE {server}", database="postgres")
                return version
            except RuntimeError:
                if process.poll() is not None or time.monotonic() >= until:
                    raise RuntimeError(log_file.read_text().replace(password, "[redacted]"))
                time.sleep(0.2)

    def signed_owner_recovery(java):
        native = root / "owner-fixture"
        native.mkdir(mode=0o700)
        urls = []
        for server, port in ports.items():
            database = "ratis_" + server
            sql(server, f"CREATE DATABASE {database}", database="postgres")
            urls.append(f"jdbc:postgresql://127.0.0.1:{port}/{database}")
        run(java + ["io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePreflightNative", *urls, native, "retain-proof"])
        configs = [native / "original.json", native / "candidate.json"]
        packaged = [args.java, "-Xmx160m", "-XX:ActiveProcessorCount=2", "-jar", args.artifact]
        plan = native / "review.json"
        digest = json.loads(run(packaged + ["review-postgres-cross-database-route", *configs,
                                           "--export-plan", plan]))["documentSha256"]
        state = native / "coordination"
        state.mkdir(mode=0o700)
        run(java + ["io.github.rivomesh.cdc.PostgresCrossDatabaseRouteExecutionNative", *configs, plan, digest, state,
                    "true", "false", "CANDIDATE_COMMITTED"], expected_returncode=86)

        original, candidate = [json.loads(path.read_text()) for path in configs]
        original["nodeId"] = "owner"
        nodes = ("owner", "agent", "voter")
        with ExitStack() as reservations:
            sockets = [reservations.enter_context(socket.socket()) for _ in range(2 * len(nodes))]
            for listener in sockets:
                listener.bind(("127.0.0.1", 0))
            allocated = [listener.getsockname()[1] for listener in sockets]
        web = dict(zip(nodes, allocated[:len(nodes)]))
        peers = dict(zip(nodes, allocated[len(nodes):]))
        group = "route-recovery-" + secrets.token_hex(6)
        admin = secrets.token_hex(25)
        viewer = secrets.token_hex(25)
        key = base64.b64encode(secrets.token_bytes(32)).decode()
        node_environment = dict(environment, ROUTE_RECOVERY_ADMIN=admin, ROUTE_RECOVERY_VIEWER=viewer,
                                ROUTE_RECOVERY_KEY=key)
        logs = []
        for node in nodes:
            workspace = native / node
            tasks = workspace / "tasks"
            tasks.mkdir(mode=0o700, parents=True)
            config = workspace / "platform.json"
            config.write_text(json.dumps({
                "port": web[node], "bind": "127.0.0.1", "autoStart": False,
                "tasksDirectory": str(tasks), "dataDirectory": str(workspace / "state"),
                "authToken": "${ROUTE_RECOVERY_ADMIN}",
                "users": [{"id": "route-recovery-viewer", "role": "VIEWER", "token": "${ROUTE_RECOVERY_VIEWER}"}],
                "cluster": {"id": group, "nodeId": node, "heartbeatMillis": 500, "leaseMillis": 12000,
                            "ratis": {"peers": peers, "commandKey": "${ROUTE_RECOVERY_KEY}", "voterOnlyNodes": ["voter"]}},
            }))
            log_path = workspace / "console.log"
            logs.append(log_path)
            with log_path.open("wb") as log:
                processes.append(subprocess.Popen(packaged + ["serve", config], env=node_environment,
                                                  stdout=log, stderr=subprocess.STDOUT))

        local = build_opener(ProxyHandler({}))

        def request(path, body=None, actor=admin, node="voter"):
            headers = {"Authorization": "Bearer " + actor, "Content-Type": "application/json",
                       "X-Request-ID": "route_recovery_" + secrets.token_hex(12)}
            data = None if body is None else json.dumps(body).encode()
            query = Request(f"http://127.0.0.1:{web[node]}" + path, data=data, headers=headers)
            try:
                with local.open(query, timeout=12) as response:
                    return response.status, json.load(response)
            except HTTPError as error:
                return error.code, json.load(error)

        def await_ready(check, label, seconds=30):
            until = time.monotonic() + seconds
            seen = None
            while time.monotonic() < until:
                try:
                    seen = check()
                    if seen[0] == 200:
                        return seen[1]
                except URLError:
                    pass
                time.sleep(0.2)
            excerpt = "\n".join(path.read_text()[-1500:] for path in logs)
            for sensitive in (admin, viewer, key, password):
                excerpt = excerpt.replace(sensitive, "[redacted]")
            raise AssertionError((label, seen, excerpt))

        for node in nodes:
            await_ready(lambda: request("/readyz", node=node), f"{node} ready")
        status, created = request("/api/tasks", {"config": original, "ownerNodeId": "owner"})
        assert status == 202, (status, created)
        path = "/api/tasks/" + original["pipelineId"] + "/configuration"
        saved = await_ready(lambda: request(path), "stopped task is published", seconds=20)
        draft = saved["config"]
        assert draft["targets"][0]["password"] != password
        for field in ("url", "metadataSchema", "tableRoutes"):
            draft["targets"][0][field] = candidate["targets"][0][field]
        action = path + "/review-cross-database-route"
        body = {"config": draft, "expectedRevision": saved["revision"]}
        denied, rejection = request(action, body, viewer)
        assert denied == 403 and rejection["code"] == "FORBIDDEN", (denied, rejection)
        outdated, rejection = request(action, dict(body, expectedRevision="00000000-0000-0000-0000-000000000000"))
        assert outdated == 409 and rejection["code"] == "REVISION_CHANGED", (outdated, rejection)
        status, result = request(action, body)
        assert status == 200 and result["nodeId"] == "owner", (status, result)
        observed = result["routeRecovery"]
        assert "planDownload" not in result and "routeReview" not in result and password not in json.dumps(result)
        assert observed["state"] == "NATIVE_RECOVERY_REVIEW_REQUIRED"
        assert observed["decisionAuthority"] == "STANDALONE_CUSTODY_REQUIRED"
        assert observed["original"]["reservation"] == "PENDING"
        assert observed["original"]["preparedTransactions"] == "OBSERVED_UNVERIFIED"
        assert observed["candidate"]["reservation"] == "APPLIED"
        assert observed["candidate"]["commitWitness"] == "OBSERVED_UNVERIFIED"
        assert sql("original", "SELECT count(*) FROM pg_prepared_xacts WHERE database=current_database()",
                   database="ratis_original") == "1"
        assert sql("candidate", "SELECT stream_seq FROM candidate_meta.rm_sink_job", database="ratis_candidate") == "1"
        assert request(path)[1]["revision"] == saved["revision"]
        print("PASS Ratis voter-only endpoint reports the exact owner observation, preserves the fence, and denies stale/viewer requests",
              flush=True)

    try:
        for server in ports:
            print(server, start(server), flush=True)
        classes = root / "classes"
        classes.mkdir()
        seeder = Path(__file__).with_name("PostgresCrossDatabaseRoutePreflightNative.java")
        observation = Path(__file__).with_name("PostgresCrossDatabaseRouteRecoveryNative.java")
        run([args.javac, "--release", "21", "-cp", args.artifact, "-d", classes, seeder, observation])
        java = [args.java, "-Xmx192m", "-XX:ActiveProcessorCount=2", "-cp", os.pathsep.join(map(str, (classes, args.artifact)))]
        urls = [f"jdbc:postgresql://127.0.0.1:{port}/{server}" for server, port in ports.items()]
        run(java + ["io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePreflightNative", *urls, root, "retain-proof"])
        configs = [root / "original.json", root / "candidate.json"]
        command = java + ["io.github.rivomesh.cdc.PostgresCrossDatabaseRouteRecoveryNative", *configs]
        plan = root / "route.json"
        state = root / "state"
        state.mkdir(mode=0o700)
        print(run(command + [plan, state]), flush=True)

        before = {
            "original": sql("original", "SELECT to_jsonb(j) FROM sync_log.rm_job j"),
            "candidate": sql("candidate", "SELECT to_jsonb(j) FROM candidate_meta.rm_sink_job j"),
        }
        clean = json.loads(run(command))
        assert clean["original"]["reservation"] == clean["candidate"]["reservation"] == "APPLIED"
        assert clean["decisionAuthority"] == "STANDALONE_CUSTODY_REQUIRED"
        witness = "rm_route_cut_" + clean["operationId"].replace("-", "")
        sql("candidate", f"UPDATE candidate_meta.{witness} SET proof='invalid'")
        conflict = json.loads(run(command))
        assert conflict["state"] == "NATIVE_EVIDENCE_CONFLICT"
        assert conflict["candidate"]["commitWitness"] == "CONFLICT"
        assert before["original"] == sql("original", "SELECT to_jsonb(j) FROM sync_log.rm_job j")
        assert before["candidate"] == sql("candidate", "SELECT to_jsonb(j) FROM candidate_meta.rm_sink_job j")
        print("PASS malformed witness is surfaced without altering either writer receipt", flush=True)
        if args.ratis_console:
            failure_seam = Path(__file__).with_name("PostgresCrossDatabaseRouteExecutionNative.java")
            run([args.javac, "--release", "21", "-cp", args.artifact, "-d", classes, failure_seam])
            signed_owner_recovery(java)
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
