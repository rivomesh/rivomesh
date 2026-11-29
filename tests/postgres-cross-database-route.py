#!/usr/bin/env python3
"""Verify PostgreSQL cross-database route proofs using two disposable databases."""
import argparse
import base64
from contextlib import ExitStack
import hashlib
import json
import os
import shutil
from pathlib import Path
import secrets
import signal
import socket
import stat
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--artifact", type=Path, required=True)
parser.add_argument("--postgres-bin", type=Path, required=True)
parser.add_argument("--psql", default="psql")
parser.add_argument("--java", default="java")
parser.add_argument("--javac", default="javac")
parser.add_argument("--prepared-transactions", action="store_true", help="include the test-only prepared transaction crash experiment")
parser.add_argument("--console-review", action="store_true", help="verify the packaged standalone console review endpoint")
parser.add_argument("--ratis-console-review", action="store_true", help="also review through a three-member Ratis cluster")
parser.add_argument("--ratis-console-execute", action="store_true", help="recover a two-database cutover through a three-member Ratis cluster")
parser.add_argument("--ratis-independent", action="store_true", help="place the Ratis cutover databases on separate PostgreSQL instances")
parser.add_argument("--ratis-owner-loss", action="store_true", help="discard the first owner's data and recover on another execution node")
parser.add_argument("--ratis-loss-after-candidate", action="store_true", help="lose the owner after the candidate commits and before the original commits")
parser.add_argument("--ratis-loss-before-prepare", action="store_true", help="lose the owner after recording the candidate XID and before PostgreSQL prepares it")
parser.add_argument("--ratis-loss-before-intent", action="store_true", help="lose the owner after command acceptance and before native intent")
parser.add_argument("--ratis-recreate-original", action="store_true", help="bring back the original node ID with an empty directory before takeover")
parser.add_argument("--chrome", type=Path, help="submit the managed cutover in Chrome and reopen its receipt after owner restart")
args = parser.parse_args()
if (args.ratis_independent or args.ratis_owner_loss) and not args.ratis_console_execute:
    parser.error("--ratis-independent and --ratis-owner-loss require --ratis-console-execute")
loss_stages = (args.ratis_loss_after_candidate, args.ratis_loss_before_prepare, args.ratis_loss_before_intent)
if (any(loss_stages) or args.ratis_recreate_original) and not args.ratis_owner_loss:
    parser.error("Explicit loss stages require --ratis-owner-loss")
if sum(loss_stages) > 1:
    parser.error("Choose one loss stage")
if args.chrome and (not args.ratis_console_execute or args.ratis_owner_loss):
    parser.error("--chrome requires --ratis-console-execute with original-owner restart")
fixture = Path(__file__).with_name("PostgresCrossDatabaseRoutePreflightNative.java")

def console_review(root, environment, password, reviewed, *, clustered=False, managed_sql=None):
    console = root / ("ratis-console" if clustered else "standalone-console")
    console.mkdir(mode=0o700)
    nodes = ("owner", "agent", "voter") if clustered else ("local",)
    with ExitStack() as allocated:
        sockets = [allocated.enter_context(socket.socket()) for _ in range(len(nodes) * 2)]
        for listener in sockets:
            listener.bind(("127.0.0.1", 0))
        ports = [listener.getsockname()[1] for listener in sockets]
    web = dict(zip(nodes, ports))
    peers = dict(zip(nodes, ports[len(nodes):]))
    token, viewer, operator = (secrets.token_hex(24) for _ in range(3))
    environment = dict(environment, RM_CROSS_ROUTE_ADMIN=token, RM_CROSS_ROUTE_VIEWER=viewer, RM_CROSS_ROUTE_OPERATOR=operator,
                       RM_CROSS_ROUTE_KEY=base64.b64encode(secrets.token_bytes(32)).decode())
    original = json.loads((root / "original.json").read_bytes())
    candidate = json.loads((root / "candidate.json").read_bytes())
    if clustered:
        original["nodeId"] = nodes[0]
    group = "route-" + secrets.token_hex(6)
    http = build_opener(ProxyHandler({}))

    def browser_step(stage, values):
        script = Path(__file__).with_name("ui") / "browser-managed-route.mjs"
        fixture = {"address": f"http://127.0.0.1:{web['voter']}", "taskId": original["pipelineId"],
                   "admin": token, **values}
        result = subprocess.run(["node", script, args.chrome, stage], input=json.dumps(fixture), env=environment,
                                capture_output=True, text=True, timeout=180)
        if result.returncode:
            excerpt = result.stderr
            for sensitive in (password, token, viewer, operator, environment["RM_CROSS_ROUTE_KEY"]):
                excerpt = excerpt.replace(sensitive, "[redacted]")
            raise RuntimeError(excerpt)
        observed = json.loads(result.stdout)
        for check in observed["checks"]:
            print(f"PASS {observed['version']} {check}", flush=True)
        return observed

    def request(path, body=None, actor=token, entry=nodes[-1], request_id=None):
        headers = {"Authorization": "Bearer " + actor, "Content-Type": "application/json",
                   "X-Request-ID": request_id or "route_native_" + secrets.token_hex(12)}
        data = None if body is None else json.dumps(body).encode()
        query = Request(f"http://127.0.0.1:{web[entry]}" + path, data=data, headers=headers)
        try:
            with http.open(query, timeout=15) as response:
                return response.status, json.load(response)
        except HTTPError as error:
            return error.code, json.load(error)

    def stop(process):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)

    with ExitStack() as cleanup:
        processes = []

        def start_console(config, log):
            with log.open("ab") as output:
                process = subprocess.Popen([args.java, "-Xmx160m", "-XX:ActiveProcessorCount=2", "-jar", args.artifact,
                                            "serve", config], env=environment, stdout=output, stderr=subprocess.STDOUT)
            cleanup.callback(stop, process)
            return process, log

        for node in nodes:
            directory = console / node
            tasks = directory / "tasks"
            tasks.mkdir(mode=0o700, parents=True)
            if not clustered:
                task_file = tasks / "original.yml"
                task_file.write_text(json.dumps(original))
                task_file.chmod(0o600)
            platform = {
                "port": web[node], "bind": "127.0.0.1", "autoStart": False,
                "tasksDirectory": str(tasks), "dataDirectory": str(directory / "state"),
                "authToken": "${RM_CROSS_ROUTE_ADMIN}",
                "sessions": {"secureCookie": False},
                "users": [
                    {"id": "cross-route-viewer", "role": "VIEWER", "token": "${RM_CROSS_ROUTE_VIEWER}"},
                    {"id": "cross-route-operator", "role": "OPERATOR", "token": "${RM_CROSS_ROUTE_OPERATOR}"},
                ],
            }
            if clustered:
                platform["cluster"] = {"id": group, "nodeId": node, "heartbeatMillis": 500, "leaseMillis": 12000,
                                       "ratis": {"peers": peers, "commandKey": "${RM_CROSS_ROUTE_KEY}",
                                                 "voterOnlyNodes": ["voter"]}}
                if node == "owner" and args.ratis_loss_before_intent:
                    platform["pollMillis"] = 60_000
            config = directory / "platform.json"
            config.write_text(json.dumps(platform))
            log = directory / "console.log"
            processes.append(start_console(config, log))

        def wait_for(read, label, seconds):
            deadline = time.monotonic() + seconds
            status, data = 0, {}
            while time.monotonic() < deadline:
                try:
                    status, data = read()
                    if status == 200:
                        return data
                except URLError:
                    pass
                if any(process.poll() is not None for process, _ in processes):
                    break
                time.sleep(0.2)
            excerpt = "\n".join(log.read_text()[-2400:] for _, log in processes)
            for sensitive in (password, token, viewer, operator, environment["RM_CROSS_ROUTE_KEY"]):
                excerpt = excerpt.replace(sensitive, "[redacted]")
            raise RuntimeError(f"{label}: {status} {data.get('code', '')} " + excerpt)

        if clustered:
            for node in nodes:
                wait_for(lambda: request("/readyz", entry=node), f"Ratis node {node} readiness", 45)
            status, created = request("/api/tasks", {"config": original, "ownerNodeId": nodes[0]})
            assert status == 202, (status, created)
        path = "/api/tasks/" + original["pipelineId"] + "/configuration"
        saved = wait_for(lambda: request(path), "Console task configuration", 20)
        revision = saved["revision"]
        draft = saved["config"]
        assert draft["targets"][0]["password"] != password
        for field in ("url", "metadataSchema", "tableRoutes"):
            draft["targets"][0][field] = candidate["targets"][0][field]
        route = path + "/review-cross-database-route"
        body = {"config": draft, "expectedRevision": revision}
        forbidden, result = request(route, body, viewer)
        assert forbidden == 403 and result["code"] == "FORBIDDEN", (forbidden, result)
        outdated, result = request(route, dict(body, expectedRevision="00000000-0000-0000-0000-000000000000"))
        assert outdated == 409 and result["code"] == "REVISION_CHANGED", (outdated, result)
        status, result = request(route, body)
        assert status == 200 and result["routeReview"] == reviewed, (status, result)
        assert result["nodeId"] and result["observedAt"] and password not in json.dumps(result)
        download = result["planDownload"]
        document = download["document"].encode("utf-8")
        digest = download["documentSha256"]
        assert hashlib.sha256(document).hexdigest() == digest
        assert password.encode() not in document and b"before cut" not in document
        plan = console / "review.json"
        plan.write_bytes(document)
        plan.chmod(0o600)
        args_verify = [args.java, "-Xmx160m", "-jar", args.artifact, "review-postgres-cross-database-route",
                       root / "original.json", root / "candidate.json", "--verify-plan", plan, "--expect-plan-sha256", digest]
        verified = subprocess.run(args_verify, env=environment, capture_output=True, text=True, timeout=20)
        assert verified.returncode == 0, verified.stderr.replace(password, "[redacted]")
        assert json.loads(verified.stdout)["plan"]["review"] == reviewed
        if clustered:
            assert result["nodeId"] == nodes[0], result
        status, unchanged = request(path)
        assert status == 200 and unchanged["revision"] == revision
        assert unchanged["config"]["targets"][0]["tableRoutes"] == original["targets"][0]["tableRoutes"]
        if not clustered:
            assert json.loads(task_file.read_bytes()) == original
        scope = "Ratis voter-only entry" if clustered else "standalone console"
        print(f"PASS {scope} matches the CLI using saved credential references; stale revision and viewer refused", flush=True)
        if managed_sql is None:
            if not reviewed["cut"]["retainedProjectionVerified"]:
                assert "managedReviewProof" not in result, result
            return

        proof = result["managedReviewProof"]
        command = path + "/route-cutover"
        operation = json.loads(document)["operationId"]
        approval = dict(download, reviewProof=proof, confirmOfflineExclusive=True)
        status, refused = request(command, dict(body, crossDatabaseRoute=dict(approval, confirmOfflineExclusive=False)))
        assert status == 400 and refused["code"] == "CROSS_DATABASE_ROUTE_PLAN_INVALID", (status, refused)
        status, refused = request(command, dict(body, crossDatabaseRoute=approval), viewer)
        assert status == 403 and refused["code"] == "FORBIDDEN", (status, refused)
        if args.chrome:
            status, refused = request(route, body, operator)
            assert status == 403 and refused["code"] == "FORBIDDEN", (status, refused)
            status, refused = request(command, dict(body, crossDatabaseRoute=approval), operator)
            assert status == 403 and refused["code"] == "FORBIDDEN", (status, refused)
        approval_request = dict(body, crossDatabaseRoute=approval, expectedOwnerNodeId="owner")
        task = path.removesuffix("/configuration")

        def await_receipt(request_id):
            def read():
                status, receipt = request(task + "/control-commands/" + request_id)
                return (201 if receipt.get("phase") in ("QUEUED", "ACCEPTED") else status), receipt
            return wait_for(read, "Finish managed cutover", 60)

        def change_agent_policy(action):
            policy_path = "/api/cluster/execution"
            status, policy = request(policy_path)
            assert status == 200, policy
            status, receipt = request(policy_path, {"action": action, "expectedRevision": policy["revision"], "nodeId": "agent"})
            assert status == 202 and receipt["status"] == "COMMITTED", receipt

        id_changed = "cutover_changed_proof"
        status, queued = request(command, dict(approval_request, crossDatabaseRoute=dict(approval, reviewProof="0" * 64)),
                                 request_id=id_changed)
        assert status == 202 and queued["phase"] == "QUEUED", (status, queued)
        rejected = await_receipt(id_changed)
        assert rejected["phase"] == "REJECTED" and rejected["code"] == "CROSS_DATABASE_ROUTE_APPROVAL_CHANGED", rejected
        assert managed_sql("SELECT to_regnamespace('candidate_meta') IS NULL", "ratis_candidate") == "t"
        before_snapshot = managed_sql("SELECT snapshot_id FROM sync_meta.rm_sink_table", "ratis_original")
        before_cut = managed_sql("SELECT generation || ':' || (next_seq - 1)::text FROM sync_log.rm_job", "ratis_original")
        prepared = "SELECT count(*) FROM pg_prepared_xacts WHERE database=current_database() AND gid LIKE 'rm_route_%'"
        trigger_tag = "CREATE TABLE" if args.ratis_loss_before_prepare else "CREATE SCHEMA"
        trigger_prefix = 'CREATE TABLE "candidate_meta"."rm_route_cut_' if args.ratis_loss_before_prepare else 'CREATE SCHEMA "candidate_meta"'
        managed_sql(f"""
            CREATE FUNCTION await_test_owner_loss() RETURNS event_trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF position('{trigger_prefix}' IN current_query()) > 0 THEN
                    PERFORM pg_advisory_xact_lock(873112);
                END IF;
            END $$;
            CREATE EVENT TRIGGER pause_candidate_test_fixture ON ddl_command_start WHEN TAG IN ('{trigger_tag}')
                EXECUTE FUNCTION await_test_owner_loss();
            """, "ratis_candidate")
        postgres_url = candidate["targets"][0]["url"].split("/", 3)[2].split(":")
        blocker = subprocess.Popen([args.psql, "-h", postgres_url[0], "-p", postgres_url[1], "-U", "postgres",
                                    "-d", "ratis_candidate", "-XqAt", "-v", "ON_ERROR_STOP=1", "-c",
                                    "SELECT pg_advisory_lock(873112); SELECT pg_sleep(120)"], env=environment,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        cleanup.callback(stop, blocker)

        def wait_sql(statement, database, expected):
            until = time.monotonic() + 35
            while time.monotonic() < until:
                actual = managed_sql(statement, database)
                if actual == expected:
                    return
                time.sleep(0.06)
            raise AssertionError((statement, actual, expected))

        wait_sql("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND objid=873112 AND granted",
                 "ratis_candidate", "1")
        if args.chrome:
            patch = {field: candidate["targets"][0][field] for field in ("url", "metadataSchema", "tableRoutes")}
            browser = browser_step("approve", {"limited": {"VIEWER": viewer, "OPERATOR": operator}, "targetPatch": patch})
            submitted = browser["submission"]
            managed_id, approval_request = submitted["requestId"], submitted["body"]
            assert approval_request["expectedRevision"] == revision
            assert approval_request["config"] == draft
            assert approval_request["expectedOwnerNodeId"] == "owner"
            submitted_plan = approval_request["crossDatabaseRoute"]
            submitted_document = submitted_plan["document"].encode()
            digest = submitted_plan["documentSha256"]
            assert hashlib.sha256(submitted_document).hexdigest() == digest
            document = json.loads(submitted_document)
            assert document["review"] == reviewed
            operation = document["operationId"]
        else:
            managed_id = "managed_cutover_original_owner"
            status, queued = request(command, approval_request, request_id=managed_id)
            assert status == 202 and queued["phase"] == "QUEUED", (status, queued)
        if args.ratis_loss_before_intent:
            def accepted():
                status, receipt = request(task + "/control-commands/" + managed_id)
                return (status if receipt.get("phase") == "ACCEPTED" else 201), receipt

            wait_for(accepted, "Accept command before the original executor's first maintenance poll", 25)
            assert managed_sql("SELECT to_regclass('sync_log._rivomesh_route_cutover_intent') IS NULL", "ratis_original") == "t"
        else:
            wait_sql("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND objid=873112 AND NOT granted",
                     "ratis_candidate", "1")
        status, task_view = request(task, entry="owner")
        pending = next(item for item in task_view["operations"] if item["id"] == managed_id)
        assert status == 200 and pending["status"] == "PENDING" and "crossDatabaseRoute" not in pending, pending
        assert pending["result"] == {"operationId": operation, "documentSha256": digest, "sequence": 1}, pending
        original_prepared = "0" if args.ratis_loss_before_intent else "1"
        assert managed_sql(prepared, "ratis_original") == original_prepared
        assert managed_sql(prepared, "ratis_candidate") == "0"
        verification_blocker = None
        if args.ratis_loss_after_candidate:
            verification_blocker = subprocess.Popen([args.psql, "-h", postgres_url[0], "-p", postgres_url[1], "-U", "postgres",
                "-d", "ratis_candidate", "-XqAt", "-v", "ON_ERROR_STOP=1", "-c",
                "BEGIN; LOCK TABLE copied.ledger IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(120)"],
                env=environment, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            cleanup.callback(stop, verification_blocker)
            wait_sql("SELECT count(*) FROM pg_locks WHERE relation='copied.ledger'::regclass AND NOT granted",
                     "ratis_candidate", "1")
            managed_sql("SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype='advisory' AND objid=873112 AND granted",
                        "ratis_candidate")
            stop(blocker)
            wait_sql("SELECT to_regclass('candidate_meta.rm_sink_job') IS NOT NULL", "ratis_candidate", "t")
            assert managed_sql(prepared, "ratis_original") == "1"
            assert managed_sql(prepared, "ratis_candidate") == "0"
            assert managed_sql("SELECT stream_seq FROM candidate_meta.rm_sink_job", "ratis_candidate") == "1"
            print("PASS candidate committed while the original remains prepared", flush=True)
        if args.ratis_recreate_original:
            change_agent_policy("PAUSE_NODE")
        owner, owner_log = processes[0]
        owner.kill()
        owner.wait(timeout=10)
        managed_sql("SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype='advisory' AND objid=873112 AND granted",
                    "ratis_candidate")
        stop(blocker)
        if verification_blocker is not None:
            managed_sql("SELECT pg_terminate_backend(pid) FROM pg_locks WHERE relation='copied.ledger'::regclass"
                        " AND mode='AccessExclusiveLock' AND granted", "ratis_candidate")
            stop(verification_blocker)
        managed_sql("DROP EVENT TRIGGER pause_candidate_test_fixture", "ratis_candidate")
        assert managed_sql(prepared, "ratis_original") == original_prepared
        assert managed_sql("SELECT to_regnamespace('candidate_meta') IS NULL", "ratis_candidate") == (
            "f" if args.ratis_loss_after_candidate else "t")
        status, replay = request(command, approval_request, request_id=managed_id)
        assert status == 202 and replay["requestId"] == managed_id and replay["phase"] in ("QUEUED", "ACCEPTED"), replay
        if not args.ratis_loss_before_intent and not args.ratis_recreate_original:
            other = json.loads(json.dumps(candidate))
            other["pipelineId"] = "competing-route"
            other["source"]["serverId"] += 1
            status, queue = request("/api/tasks", {"config": other, "ownerNodeId": "agent"})
            assert status == 202 and queue["phase"] == "QUEUED", (status, queue)
            cutoff = time.monotonic() + 15
            competing = {}
            while time.monotonic() < cutoff:
                _, competing = request("/api/tasks/competing-route/control-commands/" + queue["requestId"])
                if competing.get("phase") == "REJECTED":
                    break
                time.sleep(0.2)
            assert competing.get("phase") == "REJECTED" and competing["code"] == "DESTINATION_OVERLAP", competing
        expected_owner = "owner"
        if args.ratis_owner_loss:
            expected_owner = "agent"
            processes.pop(0)
            owner_state = console / "owner/state"
            assert owner_state.is_dir() and not (owner_state / "postgres-route-cutovers").exists()
            shutil.rmtree(owner_state)
            shutil.rmtree(console / "owner/tasks")
            assert owner.poll() is not None and not owner_state.exists()
            if args.ratis_recreate_original:
                (console / "owner/tasks").mkdir(mode=0o700)
                processes.insert(0, start_console(console / "owner/platform.json", owner_log))
                wait_for(lambda: request("/readyz", entry="owner"), "Original node ID rejoins with a new directory", 50)
                assert owner_state.is_dir()
                change_agent_policy("RESUME_NODE")
                print("PASS original node ID registered again with an empty workspace before takeover", flush=True)
        else:
            processes[0] = start_console(console / "owner/platform.json", owner_log)
            wait_for(lambda: request("/readyz", entry="owner"), "Restarted task owner", 35)
        committed = await_receipt(managed_id)
        if args.ratis_loss_before_prepare:
            assert committed["phase"] == "FAILED" and committed["code"] == "CROSS_DATABASE_ROUTE_ABORTED", committed
            assert committed["ownerNodeId"] == expected_owner, committed
            assert managed_sql(prepared, "ratis_original") == managed_sql(prepared, "ratis_candidate") == "0"
            assert managed_sql("SELECT generation || ':' || (next_seq - 1)::text FROM sync_log.rm_job", "ratis_original") == before_cut
            assert managed_sql("SELECT snapshot_id FROM sync_meta.rm_sink_table", "ratis_original") == before_snapshot
            assert managed_sql("SELECT stream_seq FROM sync_meta.rm_sink_job", "ratis_original") == "1"
            assert managed_sql("SELECT to_regnamespace('candidate_meta') IS NULL", "ratis_candidate") == "t"
            assert managed_sql("SELECT state FROM _rivomesh_cutover._rivomesh_route_cutover_intent", "ratis_candidate") == "ABORTED"
            applied = wait_for(lambda: request(path), "Restored original configuration", 15)
            assert applied["config"]["targets"][0]["url"] == original["targets"][0]["url"]
            print("PASS recipient rolls back an attempted but absent PREPARE and preserves the original cut", flush=True)
            return
        assert committed["phase"] == "SUCCEEDED" and committed["code"] == "CROSS_DATABASE_ROUTE_APPLIED", committed
        assert committed["ownerNodeId"] == expected_owner, committed
        assert managed_sql(prepared, "ratis_original") == managed_sql(prepared, "ratis_candidate") == "0"
        assert managed_sql("SELECT generation || ':' || (next_seq - 1)::text FROM sync_log.rm_job", "ratis_original") == before_cut
        assert managed_sql("SELECT snapshot_id FROM candidate_meta.rm_sink_table", "ratis_candidate") == before_snapshot
        assert managed_sql("SELECT stream_seq FROM candidate_meta.rm_sink_job", "ratis_candidate") == "1"
        assert managed_sql("SELECT operation::text FROM _rivomesh_cutover._rivomesh_route_cutover_intent WHERE state='APPLIED'",
                           "ratis_candidate") == operation
        final = wait_for(lambda: request(path), "Published candidate configuration", 15)
        assert final["revision"] != revision and final["config"]["targets"][0]["tableRoutes"] == draft["targets"][0]["tableRoutes"]
        assert final["config"]["targets"][0]["url"] == draft["targets"][0]["url"]
        scenario = "recipient after original data-directory loss" if args.ratis_owner_loss else "restarted original owner"
        print(f"PASS Ratis holds both claims and {scenario} publishes the once-committed cut with its original checkpoint", flush=True)
        if args.chrome:
            browser_step("receipt", {"operationId": operation})


with tempfile.TemporaryDirectory(prefix="rivomesh-cross-route-") as directory:
    root = Path(directory)
    password = secrets.token_hex(18)
    secret = root / "initial-password"
    secret.write_text(password + "\n")
    secret.chmod(0o600)
    environment = dict(os.environ, PGPASSWORD=password, RIVOMESH_CROSS_ROUTE_PG_PASSWORD=password)
    with socket.socket() as allocated, socket.socket() as secondary:
        allocated.bind(("127.0.0.1", 0))
        port = allocated.getsockname()[1]
        secondary.bind(("127.0.0.1", 0))
        candidate_port = secondary.getsockname()[1] if args.prepared_transactions or args.ratis_independent else port

    def execute(command, timeout=30, expected_return=0):
        finished = subprocess.run(command, env=environment, capture_output=True, text=True, timeout=timeout)
        if finished.returncode != expected_return:
            raise RuntimeError(finished.stderr.replace(password, "[redacted]"))
        return finished.stdout.strip()

    def expect_failure(code, command):
        try:
            execute(command)
        except RuntimeError as failure:
            assert code in str(failure), str(failure)
        else:
            raise AssertionError("Expected " + code)

    def sql(statement, database="postgres", postgres_port=None):
        resolved_port = postgres_port or (candidate_port if database == "candidate" else port)
        return execute([args.psql, "-h", "127.0.0.1", "-p", str(resolved_port), "-U", "postgres", "-d", database,
                        "-XqAt", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose", "-c", statement], timeout=5)

    def initialize(data):
        execute([args.postgres_bin / "initdb", "-D", data, "-U", "postgres", "--auth=scram-sha-256",
                 "--pwfile=" + str(secret), "--no-locale", "-E", "UTF8"], timeout=90)

    def start_postgres(data, postgres_port):
        settings = ["-c", "max_prepared_transactions=8", "-c", "shared_buffers=16MB"] if args.prepared_transactions or args.ratis_console_execute else []
        with (root / (data.name + ".log")).open("ab") as log:
            return subprocess.Popen([args.postgres_bin / "postgres", "-D", data, "-p", str(postgres_port),
                                     "-h", "127.0.0.1", "-k", root] + settings, stdout=log, stderr=log)

    def wait_postgres(process, postgres_port):
        end = time.monotonic() + 20
        while True:
            try:
                return sql("SHOW server_version", postgres_port=postgres_port)
            except RuntimeError:
                if process.poll() is not None or time.monotonic() >= end:
                    raise
                time.sleep(0.2)

    def restart_postgres(process, data, postgres_port):
        process.send_signal(signal.SIGQUIT)
        process.wait(timeout=10)
        return start_postgres(data, postgres_port)

    original_data = root / "original-pg"
    candidate_data = root / "candidate-pg"
    initialize(original_data)
    postgres = start_postgres(original_data, port)
    candidate_postgres = None
    try:
        print("PostgreSQL", wait_postgres(postgres, port), flush=True)
        if candidate_port != port:
            initialize(candidate_data)
            candidate_postgres = start_postgres(candidate_data, candidate_port)
            assert wait_postgres(candidate_postgres, candidate_port) == wait_postgres(postgres, port)
            identity = "SELECT system_identifier FROM pg_control_system()"
            assert sql(identity, postgres_port=port) != sql(identity, postgres_port=candidate_port)
        sql("CREATE DATABASE original")
        sql("CREATE DATABASE candidate", postgres_port=candidate_port)
        classes = root / "classes"
        classes.mkdir()
        execute([args.javac, "--release", "21", "-cp", args.artifact, "-d", classes, fixture])
        jdbc = f"jdbc:postgresql://127.0.0.1:{port}"
        output = execute([args.java, "-Xmx256m", "-cp", os.pathsep.join((str(classes), str(args.artifact))),
                          "io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePreflightNative",
                          jdbc + "/original", f"jdbc:postgresql://127.0.0.1:{candidate_port}/candidate", root], timeout=90)
        print(output, flush=True)
        cli = [args.java, "-Xmx256m", "-jar", args.artifact, "review-postgres-cross-database-route",
               root / "original.json", root / "candidate.json"]
        reviewed = json.loads(execute(cli))
        assert reviewed["state"] == "COPY_VERIFIED" and reviewed["verifiedRows"] == 2 and reviewed["cut"]["sequence"] == 1
        print("PASS CLI returns the exact review from the packaged command", flush=True)

        old_state = sql("SELECT to_jsonb(j)::text FROM sync_log.rm_job j", "original")
        candidate_metadata = "SELECT to_regnamespace('candidate_meta') IS NULL AND to_regclass('copied._rivomesh_owner') IS NULL"
        if args.console_review:
            console_review(root, environment, password, reviewed)
        if args.ratis_console_review:
            console_review(root, environment, password, reviewed, clustered=True)
        if args.console_review or args.ratis_console_review:
            assert sql("SELECT to_jsonb(j)::text FROM sync_log.rm_job j", "original") == old_state
            assert sql(candidate_metadata, "candidate") == "t"
        if args.ratis_console_execute:
            managed = root / "managed"
            managed.mkdir()
            managed_candidate_port = candidate_port if args.ratis_independent else port
            sql("CREATE DATABASE ratis_original")
            sql("CREATE DATABASE ratis_candidate", postgres_port=managed_candidate_port)

            def managed_sql(statement, database):
                return sql(statement, database, managed_candidate_port if database == "ratis_candidate" else port)

            execute([args.java, "-Xmx256m", "-cp", os.pathsep.join((str(classes), str(args.artifact))),
                     "io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePreflightNative", jdbc + "/ratis_original",
                     f"jdbc:postgresql://127.0.0.1:{managed_candidate_port}/ratis_candidate", managed, "retain-proof"], timeout=90)
            common = [args.java, "-Xmx256m", "-jar", args.artifact, "review-postgres-cross-database-route"]
            managed_review = json.loads(execute(common + [managed / "original.json", managed / "candidate.json"]))
            console_review(managed, environment, password, managed_review, clustered=True, managed_sql=managed_sql)
            fixture_classpath = os.pathsep.join(map(str, (classes, args.artifact)))
            execute([args.javac, "--release", "21", "-cp", fixture_classpath, "-d", classes,
                     fixture.with_name("PostgresCrossDatabaseRoutePreparedNative.java")])
            execute([args.java, "-Xmx160m", "-cp", fixture_classpath,
                     "io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePreparedNative",
                     "resume-original" if args.ratis_loss_before_prepare else "resume",
                     managed / "original.json", managed / "candidate.json"])
            if args.ratis_loss_before_prepare:
                assert managed_sql("SELECT note FROM replica.items WHERE id=3", "ratis_original") == "after cut"
                assert managed_sql("SELECT count(*) FROM copied.ledger WHERE id=3", "ratis_candidate") == "0"
                assert managed_sql("SELECT acknowledged FROM sync_log.rm_subscription", "ratis_original") == "2"
                print("PASS original target advanced from 1 to 2 after the interrupted prepare was rolled back", flush=True)
            else:
                assert managed_sql("SELECT note FROM copied.ledger WHERE id=3", "ratis_candidate") == "after cut"
                assert managed_sql("SELECT count(*) FROM replica.items WHERE id=3", "ratis_original") == "0"
                assert managed_sql("SELECT acknowledged FROM sync_log.rm_subscription", "ratis_original") == "2"
                profile = "independent PostgreSQL systems" if args.ratis_independent else "one PostgreSQL system"
                print(f"PASS native journal and sink adapters advanced the original checkpoint from 1 to 2 on {profile}", flush=True)
        path = root / "review.json"
        exported = json.loads(execute(cli + ["--export-plan", path]))
        document = path.read_bytes()
        digest = hashlib.sha256(document).hexdigest()
        assert exported["state"] == "PLAN_EXPORTED" and exported["documentSha256"] == digest
        assert exported["plan"] == json.loads(document)
        assert exported["plan"]["formatVersion"] == 1 and exported["plan"]["review"] == reviewed
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert password.encode() not in document and b"before cut" not in document

        def verify(plan_path=path, expected_digest=digest, command=cli):
            return command + ["--verify-plan", plan_path, "--expect-plan-sha256", expected_digest]

        verified = json.loads(execute(verify()))
        assert verified == dict(exported, state="PLAN_REVERIFIED")
        assert old_state == sql("SELECT to_jsonb(j)::text FROM sync_log.rm_job j", "original")
        assert sql(candidate_metadata, "candidate") == "t"
        print("PASS fresh JVM rechecks the private plan's operation ID and exact cut without writing either database", flush=True)

        expect_failure("CROSS_DATABASE_ROUTE_PLAN_EXISTS", cli + ["--export-plan", path])
        assert path.read_bytes() == document
        other = root / "changed-plan.json"
        other.write_bytes(document + b"\n")
        expect_failure("CROSS_DATABASE_ROUTE_PLAN_DIGEST_CHANGED", verify(other))
        link = root / "linked-plan.json"
        link.symlink_to(path)
        expect_failure("CROSS_DATABASE_ROUTE_PLAN_INVALID", verify(link))
        duplicate = b'{"formatVersion":1,' + document[1:]
        other.write_bytes(duplicate)
        expect_failure("CROSS_DATABASE_ROUTE_PLAN_INVALID", verify(other, hashlib.sha256(duplicate).hexdigest()))
        print("PASS immutable publication refuses replacement, tampering, symlinks, and ambiguous plan JSON", flush=True)

        changed = root / "changed-candidate.json"
        changed_config = json.loads((root / "candidate.json").read_text())
        changed_config["targets"][0]["tableRoutes"][0]["targetTable"] = "unexpected"
        changed.write_text(json.dumps(changed_config))
        expect_failure("CROSS_DATABASE_ROUTE_PLAN_CONFIG_CHANGED", verify(command=cli[:-1] + [changed]))
        sql("UPDATE copied.ledger SET note='changed' WHERE id=2", "candidate")
        expect_failure("CROSS_DATABASE_ROUTE_ROWS_MISMATCH", verify())
        sql("UPDATE copied.ledger SET note='before cut' WHERE id=2", "candidate")
        sql("UPDATE sync_log.rm_job SET epoch=epoch+1", "original")
        expect_failure("CROSS_DATABASE_ROUTE_PLAN_CUT_CHANGED", verify())
        print("PASS rechecking refuses changed configuration, same-count replacement rows, and a stale epoch", flush=True)

        if args.prepared_transactions:
            sql("UPDATE sync_log.rm_job SET epoch=epoch-1", "original")
            preparation = fixture.with_name("PostgresCrossDatabaseRoutePreparedNative.java")
            classpath = os.pathsep.join((str(classes), str(args.artifact)))
            execute([args.javac, "--release", "21", "-cp", classpath, "-d", classes, preparation])
            prepared_cli = [args.java, "-Xmx256m", "-cp", classpath,
                            "io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePreparedNative"]
            operation = exported["plan"]["operationId"]
            gid_a = "rm_fixture_a_" + operation
            gid_b = "rm_fixture_b_" + operation
            ids = "SELECT gid FROM pg_prepared_xacts WHERE database=current_database() ORDER BY gid"

            def fixture_step(step, expected_return=0):
                execute(prepared_cli + [step, cli[-2], cli[-1], path, digest], expected_return=expected_return)

            def assert_prepared(original, candidate):
                assert sql(ids, "original") == original
                assert sql(ids, "candidate") == candidate

            def refuse_write(statement, database):
                try:
                    sql(statement, database)
                except RuntimeError as failure:
                    assert "55P03" in str(failure), str(failure)
                else:
                    raise AssertionError("A prepared transaction lost its writer fence")

            def assert_original_fenced():
                assert sql("SELECT to_jsonb(j)::text FROM sync_log.rm_job j", "original") == old_state
                refuse_write("SELECT owner FROM sync_log.rm_job FOR UPDATE NOWAIT", "original")
                refuse_write("SELECT stream_seq FROM sync_meta.rm_sink_job FOR UPDATE NOWAIT", "original")
                refuse_write("BEGIN; LOCK TABLE replica.items IN ROW EXCLUSIVE MODE NOWAIT", "original")

            fixture_step("prepare-original", expected_return=86)
            assert_prepared(gid_a, "")
            assert_original_fenced()
            assert sql(candidate_metadata, "candidate") == "t"
            sql(f"ROLLBACK PREPARED '{gid_a}'", "original")
            assert_prepared("", "")
            assert json.loads(execute(verify())) == verified
            print("PASS loss after preparing only the original rolls back to the exact reviewed cut", flush=True)

            fixture_step("prepare-both", expected_return=86)
            assert_prepared(gid_a, gid_b)
            assert_original_fenced()
            refuse_write("BEGIN; LOCK TABLE copied.ledger IN ROW EXCLUSIVE MODE NOWAIT", "candidate")
            sql(f"ROLLBACK PREPARED '{gid_b}'", "candidate")
            sql(f"ROLLBACK PREPARED '{gid_a}'", "original")
            assert_prepared("", "")
            assert json.loads(execute(verify())) == verified
            print("PASS abort before decision rolls back both prepared witnesses and leaves the old cut intact", flush=True)

            fixture_step("prepare-both", expected_return=86)
            decision_file = root / "commit-decision.json"
            decision = {"operation": operation, "planSha256": digest, "decision": "COMMIT"}
            with decision_file.open("x") as record:
                json.dump(decision, record)
                record.flush()
                os.fsync(record.fileno())
            directory_fd = os.open(root, os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)

            postgres = restart_postgres(postgres, original_data, port)
            candidate_postgres = restart_postgres(candidate_postgres, candidate_data, candidate_port)
            wait_postgres(postgres, port)
            wait_postgres(candidate_postgres, candidate_port)
            assert json.loads(decision_file.read_text()) == decision
            assert_prepared(gid_a, gid_b)
            assert_original_fenced()
            refuse_write("BEGIN; LOCK TABLE copied.ledger IN ROW EXCLUSIVE MODE NOWAIT", "candidate")
            sql(f"COMMIT PREPARED '{gid_b}'", "candidate")
            candidate_postgres = restart_postgres(candidate_postgres, candidate_data, candidate_port)
            wait_postgres(candidate_postgres, candidate_port)
            assert_prepared(gid_a, "")
            assert_original_fenced()
            cut = reviewed["cut"]
            witness = "SELECT operation,plan_sha256,generation,stream_seq,receipt FROM "
            expected_witness = f"{operation}|{digest}|{cut['generation']}|{cut['sequence']}|{cut['targetReceiptSha256']}"
            assert sql(witness + "candidate_meta.rm_cross_route_fixture", "candidate") == expected_witness
            sql(f"COMMIT PREPARED '{gid_a}'", "original")
            assert_prepared("", "")
            assert sql(witness + "sync_log.rm_cross_route_fixture", "original") == expected_witness
            fixture_step("resume")
            assert sql("SELECT count(*) FROM replica.items", "original") == "2"
            assert sql("SELECT note FROM copied.ledger WHERE id=3", "candidate") == "after cut"
            assert sql("SELECT stream_seq FROM candidate_meta.rm_sink_job", "candidate") == "2"
            assert sql("SELECT acknowledged FROM sync_log.rm_subscription", "original") == "2"
            print("PASS independent servers recover both fences and the first commit; real adapters resume at the original receipt", flush=True)
    finally:
        for process in (postgres, candidate_postgres):
            if process is not None and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
