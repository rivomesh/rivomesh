#!/usr/bin/env python3
"""Exercise managed PostgreSQL 2→4 expansion through three disposable Ratis controllers."""

import argparse
import base64
from contextlib import ExitStack
import copy
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import subprocess
import tempfile
import time
import uuid
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--postgres-bin", type=Path, required=True)
    parser.add_argument("--mysql-image", default="mysql:8.4")
    parser.add_argument("--psql", default="psql")
    parser.add_argument("--java", default="java")
    parser.add_argument("--javac", default="javac")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    artifact = args.artifact.resolve(strict=True)
    password = secrets.token_hex(18)
    pg_admin = secrets.token_hex(18)
    pg_passwords = {label: secrets.token_hex(18) for label in ("local", "remote", "extra_local", "extra_remote")}
    container = "rivomesh-bucket-test-" + secrets.token_hex(6)
    labels = ("local", "remote")
    catalogs = (*labels, "extra_local", "extra_remote")
    journal_host = labels[0]

    def host(label):
        return label.removeprefix("extra_")

    def execute(command, *, expected=0, env=None, timeout=25):
        result = subprocess.run(command, env=env, capture_output=True, text=True, timeout=timeout)
        if result.returncode != expected:
            message = result.stderr
            for secret in (password, pg_admin, *pg_passwords.values()):
                message = message.replace(secret, "[redacted]")
            raise RuntimeError(message)
        return result.stdout.strip()

    def listening_ports():
        with ExitStack() as allocated:
            listeners = [allocated.enter_context(socket.socket()) for _ in labels]
            for listener in listeners:
                listener.bind(("127.0.0.1", 0))
            return dict(zip(labels, [listener.getsockname()[1] for listener in listeners]))

    def wait_for(label, check, timeout=60):
        end = time.monotonic() + timeout
        last = ""
        while time.monotonic() < end:
            try:
                if check():
                    print("PASS " + label, flush=True)
                    return
            except (RuntimeError, subprocess.TimeoutExpired) as bad:
                last = str(bad)
            time.sleep(0.25)
        raise AssertionError(label + "\n" + last)

    def stop(process, how=signal.SIGTERM):
        if process.poll() is None:
            process.send_signal(how)
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)

    with tempfile.TemporaryDirectory(prefix="rm-bucket-native-", dir="/tmp") as tmp, ExitStack() as cleanup:
        root = Path(tmp).resolve()
        ports = listening_ports()
        processes = {}

        def launch(command, log, env=None):
            with (root / log).open("ab") as output:
                child = subprocess.Popen(command, env=env, stdout=output, stderr=subprocess.STDOUT)
            cleanup.callback(stop, child)
            return child

        def pg(label, sql, *, expected=0):
            return execute([args.psql, "-h", "127.0.0.1", "-p", str(ports[host(label)]), "-U", "postgres", "-d",
                            "bucket_" + label, "-XqAtw", "-v", "ON_ERROR_STOP=1", "-c", sql], expected=expected,
                           env=dict(os.environ, PGPASSWORD=pg_admin))

        def pg_role(label):
            return "bucket_enrollee" if label.startswith("extra_") else "bucket_writer"

        def start_pg(label):
            processes[label] = launch([args.postgres_bin / "postgres", "-D", root / label, "-p", str(ports[label]),
                                       "-h", "127.0.0.1", "-k", root, "-c", "max_prepared_transactions=8",
                                       "-c", "wal_level=logical", "-c", "shared_buffers=24MB"], label + ".log")

        for label in labels:
            pg_admin_file = root / ("postgres-password-" + label)
            pg_admin_file.touch(mode=0o600)
            pg_admin_file.write_text(pg_admin + "\n")
            execute([args.postgres_bin / "initdb", "-D", root / label, "--auth-host=scram-sha-256",
                     "--auth-local=trust", "--pwfile=" + str(pg_admin_file), "-U", "postgres",
                     "--no-locale", "-E", "UTF8"], timeout=60)
            start_pg(label)
            client = [args.psql, "-h", "127.0.0.1", "-p", str(ports[label]), "-U", "postgres", "-d", "postgres",
                      "-XqAtw", "-v", "ON_ERROR_STOP=1", "-c"]
            pg_env = dict(os.environ, PGPASSWORD=pg_admin)
            wait_for("PostgreSQL " + label + " accepts loopback connections",
                     lambda: execute([*client, "SELECT 1"], env=pg_env) == "1")
            for catalog in (name for name in catalogs if host(name) == label):
                role = pg_role(catalog)
                execute([*client, f"CREATE ROLE {role} LOGIN PASSWORD '{pg_passwords[catalog]}'"], env=pg_env)
                execute([*client, "CREATE DATABASE bucket_" + catalog + " OWNER " + role], env=pg_env)
                execute([*client, "ALTER DATABASE bucket_" + catalog + " SET synchronous_commit TO off"], env=pg_env)
                pg(catalog, "GRANT EXECUTE ON FUNCTION pg_control_system() TO " + role)

        def mysql(sql):
            return execute(["docker", "exec", "-e", "MYSQL_PWD=" + password, container, "mysql", "--no-defaults",
                            "--protocol=tcp", "-h127.0.0.1", "-uroot", "-NBse", sql])

        execute(["docker", "run", "-d", "--name", container, "--memory=768m", "--cpus=0.75", "-p", "127.0.0.1::3306",
                 "-e", "MYSQL_ROOT_PASSWORD=" + password, "-e", "MYSQL_ROOT_HOST=%", args.mysql_image, "--mysqlx=0",
                 "--server-id=11", "--log-bin=source-bin", "--binlog-format=ROW", "--binlog-row-image=FULL",
                 "--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--binlog-transaction-compression=OFF"], timeout=70)
        cleanup.callback(lambda: subprocess.run(["docker", "rm", "-fv", container], capture_output=True, timeout=30))
        mysql_port = int(execute(["docker", "port", container, "3306/tcp"]).rsplit(":", 1)[1])
        wait_for("MySQL supplies a real GTID source", lambda: mysql("SELECT 1") == "1")
        mysql("CREATE DATABASE sales; CREATE TABLE sales.items(id BIGINT PRIMARY KEY,note VARCHAR(50)); "
              "INSERT INTO sales.items VALUES(-9223372036854775808,'最小值'),(-3,NULL),(-2,'even'),"
              "(1,'before'),(4,'four'),(7,'seven')")

        def target(label, bucket):
            return dict(id=label, product="POSTGRESQL",
                        url=f"jdbc:postgresql://127.0.0.1:{ports[host(label)]}/bucket_{label}?sslmode=disable",
                        username=pg_role(label), password=pg_passwords[label], mappings={"sales": "curated"}, explicitTablesOnly=True,
                        metadataSchema="sync_meta",
                        tableRoutes=[dict(sourceDatabase="sales", sourceTable="items", targetNamespace="curated",
                                          targetTable="orders", shardKey="id", shardCount=2, shardBucket=bucket)])

        original = dict(formatVersion=1, pipelineId="bucket-exchange", nodeId="native-bucket", databases=["sales"],
                        pollIntervalMillis=100, leaseMillis=4000, heartbeatMillis=500,
                        source=dict(type="MYSQL", host="127.0.0.1", port=mysql_port, clusterId="bucket-source",
                                    username="root", password=password, serverId=3877),
                        journal=dict(mode="EXTERNAL", product="POSTGRESQL", namespace="sync_log",
                                     url=target(journal_host, 0)["url"], username=pg_role(journal_host),
                                     password=pg_passwords[journal_host]),
                        targets=[target("local", 0), target("remote", 1)])
        config = root / "original.json"
        next_config = root / "candidate.json"
        candidate = copy.deepcopy(original)
        for bucket, catalog in enumerate(catalogs[2:], 2):
            candidate["targets"].append(target(catalog, bucket))
            pg(catalog, "SET ROLE " + pg_role(catalog) + "; CREATE SCHEMA curated; "
                        "CREATE TABLE curated.orders(id bigint PRIMARY KEY,note varchar(50))")
        for dest in candidate["targets"]:
            dest["tableRoutes"][0]["shardCount"] = 4
        for path, definition in ((config, original), (next_config, candidate)):
            path.write_text(json.dumps(definition))
            path.chmod(0o600)
        overlay = root / "fixture-overlay"
        overlay.mkdir(mode=0o700)
        # Compile a private controller with one abrupt-exit checkpoint. The packaged app is unchanged.
        controller_source = Path(__file__).resolve().parent.parent / "runtime/src/main/java/io/github/rivomesh/platform/TaskService.java"
        source = controller_source.read_text()
        marker = "},step->{},pristine::set);"
        assert source.count(marker) == 1, "Build the artifact from the matching controller source"
        instrumented = (
            '},step->{if(step.equals(System.getProperty("rivomesh.fixture.bucket-expansion.crash")))'
            'Runtime.getRuntime().halt(86);},pristine::set);'
        )
        fixture = overlay / "TaskService.java"
        fixture.write_text(source.replace(marker, instrumented))
        execute([args.javac, "-cp", artifact, "-d", overlay, fixture], timeout=45)
        jvm = [args.java, "-Xmx192m", "-XX:ActiveProcessorCount=2"]
        worker = launch([*jvm, "-jar", artifact, "run", config], "worker-original.log")

        def rows(label):
            return pg(label, "SELECT coalesce(jsonb_agg(jsonb_build_array(id,note) ORDER BY id),'[]') FROM curated.orders")

        def progress():
            return pg(journal_host, "SELECT string_agg(acknowledged::text,',' ORDER BY subscription_id) FROM sync_log.rm_subscription")

        def receipts(label):
            return pg(label, "SELECT fingerprint,generation,epoch,stream_seq,transaction_id,transaction_hash FROM sync_meta.rm_sink_job")

        def snapshots():
            return [pg(label, "SELECT snapshot_id,snapshot_state,next_part,row_count,last_part_hash FROM sync_meta.rm_sink_table")
                    for label in labels]

        def cut():
            return pg(journal_host, "SELECT generation,epoch,normalized_seq,next_seq,md5(captured) FROM sync_log.rm_job")

        def fingerprint():
            return pg(journal_host, "SELECT fingerprint FROM sync_log.rm_job")

        wait_for("actual MySQL full load reaches both native PostgreSQL buckets", lambda: progress() == "0,0"
                 and len(json.loads(rows("local")) or []) == len(json.loads(rows("remote")) or []) == 3)
        mysql("UPDATE sales.items SET note='first change' WHERE id IN(-3,4)")
        wait_for("both sinks acknowledge the actual MySQL transaction", lambda: progress() == "1,1")
        stop(worker)
        wait_for("original Worker releases the journal lease",
                 lambda: pg(journal_host, "SELECT owner IS NULL OR lease_until<EXTRACT(EPOCH FROM clock_timestamp())*1000 "
                            "FROM sync_log.rm_job") == "t")
        versions = {"postgres": pg("local", "SHOW server_version"), "mysql": mysql("SELECT VERSION()")}
        systems = [pg(label, "SELECT system_identifier FROM pg_control_system()") for label in labels]
        assert len(set(systems)) == 2
        before_rows = [rows(label) for label in labels]
        before_receipts = [receipts(label) for label in labels]
        before_cut, before_snapshots, before_fingerprint = cut(), snapshots(), fingerprint()

        nodes = ("owner", "agent", "voter")
        with ExitStack() as allocated:
            sockets = [allocated.enter_context(socket.socket()) for _ in range(6)]
            for listener in sockets:
                listener.bind(("127.0.0.1", 0))
            locations = [listener.getsockname()[1] for listener in sockets]
        web = dict(zip(nodes, locations[:3]))
        peers = dict(zip(nodes, locations[3:]))
        admin = secrets.token_hex(24)
        ratis_key = base64.b64encode(secrets.token_bytes(32)).decode()
        cluster = "bucket-" + secrets.token_hex(5)
        app_classpath = str(overlay) + os.pathsep + str(artifact)
        controllers = {}
        for node in nodes:
            directory = root / ("node-" + node)
            (directory / "tasks").mkdir(mode=0o700, parents=True)
            data = dict(bind="127.0.0.1", port=web[node], authToken=admin, autoStart=False,
                        tasksDirectory=str(directory / "tasks"), dataDirectory=str(directory / "data"),
                        cluster=dict(id=cluster, nodeId=node, heartbeatMillis=500, leaseMillis=12000,
                                     ratis=dict(peers=peers, commandKey=ratis_key, voterOnlyNodes=["voter"])))
            platform_path = directory / "platform.json"
            platform_path.write_text(json.dumps(data))
            platform_path.chmod(0o600)
            flags = ["-Drivomesh.fixture.bucket-expansion.crash=COMMITTED_2"] if node == "owner" else []
            controllers[node] = launch([*jvm, *flags, "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn",
                                        "-cp", app_classpath, "io.github.rivomesh.Main", "serve", platform_path],
                                       node + ".controller.log")

        opener = build_opener(ProxyHandler({}))

        def request(path, body=None, *, node="voter", op=None):
            headers = dict(Authorization="Bearer " + admin)
            headers["Content-Type"] = "application/json"
            headers["X-Request-ID"] = op or "bucket_" + secrets.token_hex(8)
            payload = None if body is None else json.dumps(body).encode()
            call = Request("http://127.0.0.1:" + str(web[node]) + path, data=payload, headers=headers)
            try:
                with opener.open(call, timeout=12) as response:
                    return response.status, json.load(response)
            except HTTPError as failure:
                return failure.code, json.load(failure)
            except (URLError, TimeoutError) as failure:
                raise RuntimeError(str(failure)) from failure

        for node in nodes:
            wait_for("Ratis controller " + node + " reaches quorum", lambda: request("/readyz", node=node)[0] == 200)
        status, created = request("/api/tasks", {"config": original, "ownerNodeId": "owner"})
        assert status == 202, (status, created)
        endpoint = "/api/tasks/" + original["pipelineId"]
        cfg = endpoint + "/configuration"
        wait_for("Ratis owner configuration is queryable from the voter", lambda: request(cfg)[0] == 200)
        saved = request(cfg)[1]
        draft = saved["config"]
        for retained in draft["targets"]:
            assert set(retained["password"]) == {"$rivomeshSecret"}
            retained["tableRoutes"][0]["shardCount"] = 4
        for name in ("journal", "source"):
            assert set(draft[name]["password"]) == {"$rivomeshSecret"}
        draft["targets"].extend(candidate["targets"][2:])
        review_body = dict(config=draft, expectedRevision=saved["revision"])
        wrong = copy.deepcopy(review_body)
        wrong["config"]["targets"][2]["password"] = draft["targets"][0]["password"]
        status, rejected = request(cfg + "/review-cross-database-route", wrong)
        assert status == 409 and rejected["code"] == "CONFIG_SECRET_REFERENCE_CHANGED", (status, rejected)
        status, review = request(cfg + "/review-cross-database-route", review_body)
        assert status == 200 and review["bucketExpansionReview"]["sequence"] == 1, (status, review)
        assert review["bucketExpansionReview"]["candidateRows"] == [2, 2, 1, 1]
        approval = dict(review["planDownload"], reviewProof=review["managedReviewProof"], confirmOfflineExclusive=True)
        submission = dict(review_body, crossDatabaseRoute=approval, expectedOwnerNodeId="owner")
        operation = "expand_four_authorized"
        status, queued = request(cfg + "/route-cutover", submission, op=operation)
        assert status == 202, (status, queued)
        wait_for("actual owner JVM exits after the first new catalog commits", lambda: controllers["owner"].poll() == 86)
        assert progress() == "1,1" and fingerprint() == before_fingerprint
        assert pg("extra_local", "SELECT count(*) FROM pg_prepared_xacts WHERE database=current_database() "
                                 "AND starts_with(gid,'rm_bucket_x_')") == "0"
        assert pg("extra_remote", "SELECT count(*) FROM pg_prepared_xacts WHERE database=current_database() "
                                  "AND starts_with(gid,'rm_bucket_x_')") == "1"
        shutil.rmtree(root / "node-owner" / "data")
        competitor = copy.deepcopy(candidate)
        competitor["pipelineId"] = "bucket-overlap"
        competitor["source"]["serverId"] += 1
        competitor["journal"]["namespace"] = "other_log"
        competitor["targets"] = [competitor["targets"][2]]
        for name in ("shardCount", "shardBucket", "shardKey"):
            competitor["targets"][0]["tableRoutes"][0].pop(name)
        status, claim = request("/api/tasks", {"config": competitor, "ownerNodeId": "agent"}, op="competing_bucket_claim")
        assert status == 202, (status, claim)
        collision = "/api/tasks/bucket-overlap/control-commands/" + claim["requestId"]
        wait_for("simultaneous claim of newly staged catalog is rejected",
                 lambda: request(collision)[1].get("code") == "DESTINATION_OVERLAP")
        pending = endpoint + "/control-commands/" + operation
        wait_for("second Ratis executor publishes the same approved expansion",
                 lambda: request(pending)[1].get("phase") == "SUCCEEDED", timeout=110)
        receipt = request(pending)[1]
        assert receipt["code"] in ("BUCKET_EXPANSION_APPLIED", "BUCKET_EXPANSION_ALREADY_APPLIED"), receipt
        wait_for("Ratis configuration is published with four targets",
                 lambda: len(request(cfg)[1].get("config", {}).get("targets", [])) == 4)
        published = request(cfg)[1]["config"]
        assert all(set(item["password"]) == {"$rivomeshSecret"} for item in published["targets"])
        authority = dict(voters=3, retainedSequence=1, finishedPhase=receipt["phase"], operation=operation,
                         resourceClaimConflict="DESTINATION_OVERLAP", originalVoterDirectoryLost=True,
                         existingSecretReferencesRetained=True, newCredentials="separate SCRAM accounts")
        assert before_cut == cut() and before_snapshots == snapshots() and fingerprint() != before_fingerprint
        assert progress() == "1,1,1,1"
        for group, label in enumerate(catalogs):
            observed = json.loads(rows(label))
            expected = [row for row in json.loads(before_rows[group % 2]) if row[0] % 4 == group]
            assert observed == expected
            assert receipts(label).partition("|")[2] == before_receipts[group % 2].partition("|")[2]
        mysql("START TRANSACTION; UPDATE sales.items SET id=-6,note='moved' WHERE id=-3; "
              "INSERT INTO sales.items VALUES(3,'epilogue'); COMMIT")
        status, started = request(endpoint + "/actions",
                                  dict(action="START", expectedRevision=request(cfg)[1]["revision"],
                                       expectedOwnerNodeId="agent"), op="start_expanded_catalogs")
        assert status == 202, (status, started)
        wait_for("real Worker resumes all four subscriptions after authority takeover",
                 lambda: progress() == "2,2,2,2" and [-6, "moved"] in json.loads(rows("extra_local"))
                 and [3, "epilogue"] in json.loads(rows("extra_remote")))
        status, stopped = request(endpoint + "/actions",
                                  dict(action="STOP", expectedRevision=request(cfg)[1]["revision"],
                                       expectedOwnerNodeId="agent"), op="stop_expanded_catalogs")
        assert status == 202, (status, stopped)
        stopped_receipt = endpoint + "/control-commands/" + stopped["requestId"]
        wait_for("managed Worker stops cleanly", lambda: request(stopped_receipt)[1].get("phase") == "SUCCEEDED")
        mysql("DELETE FROM sales.items WHERE id=-9223372036854775808")
        launch([*jvm, "-jar", artifact, "run", next_config], "worker-expanded-restarted.log")
        wait_for("restarted Worker keeps all four original-cut subscriptions through acknowledgment 3",
                 lambda: progress() == "3,3,3,3" and before_snapshots == snapshots()
                 and not any(row[0] == -9223372036854775808 for row in json.loads(rows("local"))))
        with artifact.open("rb") as packaged:
            digest = hashlib.file_digest(packaged, "sha256").hexdigest()
        manifest = dict(profile="managed PostgreSQL 2→4 native API acceptance",
                        javaAuthority="packaged platform with a fixture-only abrupt exit checkpoint",
                        packagedWorkerSha256=digest, versions=versions, authority=authority,
                        sequence={"cut": 1, "afterRestart": 3})
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n")
        print("PASS wrote " + str(args.out), flush=True)
        return


if __name__ == "__main__":
    main()
