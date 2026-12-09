#!/usr/bin/env python3
"""Prove a two-database bucket exchange using a real MySQL Worker and native PostgreSQL 2PC."""

import argparse
from contextlib import ExitStack
import copy
import hashlib
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import tempfile
import time
import uuid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--baseline", type=Path, help="Earlier bundled JAR used for original delivery and approval")
    parser.add_argument("--postgres-bin", type=Path, required=True)
    parser.add_argument("--mysql-image", default="mysql:8.4")
    parser.add_argument("--psql", default="psql")
    parser.add_argument("--java", default="java")
    parser.add_argument("--javac", default="javac")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--expand-four", action="store_true", help="Exercise native standalone expansion from two to four catalogs")
    parser.add_argument("--journal-on-second-bucket", action="store_true",
                        help="Use bucket 1 as the existing journal host during four-catalog expansion")
    args = parser.parse_args()
    if args.journal_on_second_bucket and not args.expand_four:
        parser.error("--journal-on-second-bucket requires --expand-four")
    artifact = args.artifact.resolve(strict=True)
    baseline = args.baseline.resolve(strict=True) if args.baseline else None
    password = secrets.token_hex(18)
    container = "rivomesh-bucket-test-" + secrets.token_hex(6)
    labels = ("local", "remote")
    catalogs = labels + (("extra_local", "extra_remote") if args.expand_four else ())
    journal_host = labels[int(args.journal_on_second_bucket)]

    def host(label):
        return label.removeprefix("extra_")

    def execute(command, *, expected=0, env=None, timeout=25):
        result = subprocess.run(command, env=env, capture_output=True, text=True, timeout=timeout)
        if result.returncode != expected:
            raise RuntimeError(result.stderr.replace(password, "[redacted]"))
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
                            "bucket_" + label, "-XqAtw", "-v", "ON_ERROR_STOP=1", "-c", sql], expected=expected)

        def start_pg(label):
            processes[label] = launch([args.postgres_bin / "postgres", "-D", root / label, "-p", str(ports[label]),
                                       "-h", "127.0.0.1", "-k", root, "-c", "max_prepared_transactions=8",
                                       "-c", "wal_level=logical", "-c", "shared_buffers=24MB"], label + ".log")

        for label in labels:
            execute([args.postgres_bin / "initdb", "-D", root / label, "-A", "trust", "-U", "postgres",
                     "--no-locale", "-E", "UTF8"], timeout=60)
            start_pg(label)
            client = [args.psql, "-h", "127.0.0.1", "-p", str(ports[label]), "-U", "postgres", "-d", "postgres",
                      "-XqAtw", "-v", "ON_ERROR_STOP=1", "-c"]
            wait_for("PostgreSQL " + label + " accepts loopback connections",
                     lambda: execute([*client, "SELECT 1"]) == "1")
            execute([*client, "CREATE ROLE bucket_writer LOGIN; GRANT EXECUTE ON FUNCTION pg_control_system() TO bucket_writer"])
            for catalog in (name for name in catalogs if host(name) == label):
                execute([*client, "CREATE DATABASE bucket_" + catalog + " OWNER bucket_writer"])
                execute([*client, "ALTER DATABASE bucket_" + catalog + " SET synchronous_commit TO off"])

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
                        username="bucket_writer", mappings={"sales": "curated"}, explicitTablesOnly=True,
                        metadataSchema="sync_meta",
                        tableRoutes=[dict(sourceDatabase="sales", sourceTable="items", targetNamespace="curated",
                                          targetTable="orders", shardKey="id", shardCount=2, shardBucket=bucket)])

        original = dict(formatVersion=1, pipelineId="bucket-exchange", nodeId="native-bucket", databases=["sales"],
                        pollIntervalMillis=100, leaseMillis=4000, heartbeatMillis=500,
                        source=dict(type="MYSQL", host="127.0.0.1", port=mysql_port, clusterId="bucket-source",
                                    username="root", password=password, serverId=3877),
                        journal=dict(mode="EXTERNAL", product="POSTGRESQL", namespace="sync_log",
                                     url=target(journal_host, 0)["url"], username="bucket_writer"),
                        targets=[target("local", 0), target("remote", 1)])
        config = root / "original.json"
        next_config = root / "candidate.json"
        candidate = copy.deepcopy(original)
        if args.expand_four:
            for bucket, catalog in enumerate(catalogs[2:], 2):
                candidate["targets"].append(target(catalog, bucket))
                pg(catalog, "SET ROLE bucket_writer; CREATE SCHEMA curated; "
                            "CREATE TABLE curated.orders(id bigint PRIMARY KEY,note varchar(50))")
            for dest in candidate["targets"]:
                dest["tableRoutes"][0]["shardCount"] = 4
        else:
            for dest in candidate["targets"]:
                dest["tableRoutes"][0]["shardBucket"] = 1 - dest["tableRoutes"][0]["shardBucket"]
        for path, definition in ((config, original), (next_config, candidate)):
            path.write_text(json.dumps(definition))
            path.chmod(0o600)
        coordinator = root / "state"
        coordinator.mkdir(mode=0o700)
        classes = root / "classes"
        classes.mkdir()
        driver = "PostgresBucketExpansionNative" if args.expand_four else "PostgresBucketExchangeNative"
        fixture_source = Path(__file__).with_name(driver + ".java")
        execute([args.javac, "-cp", artifact, "-d", classes, fixture_source])
        jvm = [args.java, "-Xmx192m", "-XX:ActiveProcessorCount=2"]
        exchange = [*jvm, "-cp", str(classes) + os.pathsep + str(artifact),
                    "io.github.rivomesh.cdc." + driver, config, next_config]
        worker = launch([*jvm, "-jar", baseline or artifact, "run", config], "worker-original.log")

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

        def prepared():
            return [pg(label, "SELECT count(*) FROM pg_prepared_xacts WHERE database=current_database() AND gid LIKE 'rm_bucket_x_%'")
                    for label in labels]

        def review():
            return json.loads(execute(exchange))

        def execution(operation, approval, abort, phase):
            return [*exchange, coordinator, str(operation), approval, str(abort).lower(), phase]

        def run(operation, phase="", *, abort=False, expected=0):
            output = execute(execution(operation, digest, abort, phase), expected=expected, timeout=28)
            if expected == 0:
                return json.loads(output)["code"]

        def reject(argv, error):
            output = subprocess.run(argv, capture_output=True, text=True, timeout=25)
            assert output.returncode != 0 and error in output.stderr, output.stderr.replace(password, "[redacted]")

        wait_for("actual MySQL full load reaches both native PostgreSQL buckets", lambda: progress() == "0,0"
                 and len(json.loads(rows("local")) or []) == len(json.loads(rows("remote")) or []) == 3)
        mysql("UPDATE sales.items SET note='first change' WHERE id IN(-3,4)")
        wait_for("both sinks acknowledge the actual MySQL transaction", lambda: progress() == "1,1")
        reject(exchange, "CROSS_DATABASE_ROUTE_STOP_WORKER_REQUIRED")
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
        before_objects = [pg(label, "SELECT 'curated.orders'::regclass::oid,'curated.orders_pkey'::regclass::oid") for label in labels]

        if args.expand_four:
            def attempts():
                return [pg(label, "SELECT count(*) FROM pg_prepared_xacts WHERE database=current_database() "
                                  "AND gid LIKE 'rm_bucket_x_%'") for label in catalogs]

            def approved():
                return json.loads(execute(exchange, timeout=36))

            def command(operation, digest, phase="", abort=False):
                return [*exchange, coordinator, str(operation), digest, str(abort).lower(), phase]

            def expand(operation, phase="", *, abort=False, expected=0):
                result = execute(command(operation, approval, phase, abort), expected=expected, timeout=36)
                return json.loads(result)["code"] if expected == 0 else None

            invalid = copy.deepcopy(candidate)
            invalid["targets"][2]["url"] = invalid["targets"][0]["url"]
            invalid["targets"][2]["mappings"]["sales"] = "separate_schema"
            invalid["targets"][2]["tableRoutes"][0]["targetNamespace"] = "separate_schema"
            invalid_path = root / "overlap.json"
            invalid_path.touch(mode=0o600)
            invalid_path.write_text(json.dumps(invalid))
            reject([*jvm, "-jar", artifact, "check", invalid_path], "SHARD_BUCKET_ASSIGNMENT_INVALID")
            assert len(json.loads(execute([*jvm, "-jar", artifact, "check", next_config]))["tableRoutes"]) == 4
            wrong_system = copy.deepcopy(candidate)
            left_url, right_url = [dest["url"] for dest in wrong_system["targets"][2:]]
            wrong_system["targets"][2]["url"] = right_url
            wrong_system["targets"][3]["url"] = left_url
            wrong_system_path = root / "wrong-system.json"
            wrong_system_path.touch(mode=0o600)
            wrong_system_path.write_text(json.dumps(wrong_system))
            reject([*jvm, "-jar", artifact, "review-postgres-bucket-expansion", config, wrong_system_path],
                   "BUCKET_EXPANSION_CATALOG_TOPOLOGY_CHANGED")
            print("PASS candidate catalogs attached to the wrong PostgreSQL systems are rejected", flush=True)
            review = approved()
            cli_review = ["review-postgres-bucket-expansion", config, next_config]
            assert json.loads(execute([*jvm, "-jar", artifact, *cli_review])) == review
            if baseline:
                assert json.loads(execute([*jvm, "-jar", baseline, *cli_review])) == review
                print("PASS original Worker receipts and baseline expansion approval are compatible", flush=True)
            assert review["candidateRows"] == [2, 2, 1, 1] and review["sequence"] == 1
            approval = review["reviewSha256"]
            pg("extra_local", "INSERT INTO curated.orders VALUES (2,'occupied')")
            reject(exchange, "BUCKET_EXPANSION_CANDIDATE_CATALOG_OCCUPIED")
            pg("extra_local", "DELETE FROM curated.orders")
            assert approved() == review
            pg("extra_local", "SET ROLE bucket_writer; DROP TABLE curated.orders; CREATE TABLE curated.orders(id bigint PRIMARY KEY,note varchar(50))")
            reject(command(uuid.uuid4(), approval), "BUCKET_EXPANSION_APPROVAL_CHANGED")
            approval = approved()["reviewSha256"]
            assert approval != review["reviewSha256"]
            print("PASS staged catalog vacancy and original physical table identity are digest-bound", flush=True)
            operation = uuid.uuid4()
            expand(operation, "PREPARED_3", expected=86)
            assert attempts() == ["1"] * 4 and fingerprint() == before_fingerprint
            expand(operation, "REMOTE_ROLLED_BACK", abort=True, expected=86)
            assert attempts() == ["1" if catalog == journal_host else "0" for catalog in catalogs]
            assert expand(operation, abort=True) == "BUCKET_EXPANSION_ABORTED"
            assert expand(operation, abort=True) == "BUCKET_EXPANSION_ABORTED"
            assert attempts() == ["0"] * 4 and before_rows == [rows(label) for label in labels]
            assert all(pg(label, "SELECT to_regnamespace('sync_meta') IS NULL") == "t" for label in catalogs[2:])
            assert before_cut == cut() and before_snapshots == snapshots()
            print("PASS all four prepared transactions roll back before the durable commit decision", flush=True)

            operation = uuid.uuid4()
            expand(operation, "COMMIT_DECIDED", expected=86)
            assert attempts() == ["1"] * 4
            decision = coordinator / (str(operation) + ".decision.json")
            saved_decision = decision.with_suffix(".saved")
            decision.rename(saved_decision)
            try:
                reject(command(operation, approval), "BUCKET_EXPANSION_DECISION_REQUIRED")
                assert attempts() == ["1"] * 4
            finally:
                saved_decision.rename(decision)
            reject(command(operation, approval, abort=True), "BUCKET_EXPANSION_COMMIT_IRREVERSIBLE")
            expand(operation, "COMMITTED_2", expected=86)
            assert attempts() == ["1", "1", "0", "1"] and before_fingerprint == fingerprint()
            assert progress() == "1,1"
            reject([*jvm, "-jar", artifact, *cli_review], "BUCKET_EXPANSION_FOREIGN_PREPARED")
            reject([*jvm, "-jar", artifact, "status", next_config], "JOURNAL_IDENTITY_MISMATCH")
            pg(journal_host, "SET lock_timeout='300ms'; UPDATE sync_log.rm_job SET owner='unwanted' "
                             "WHERE pipeline_id='bucket-exchange'", expected=1)
            prior_hash = receipts("extra_local").split("|")[-1]
            pg("extra_local", "UPDATE sync_meta.rm_sink_job SET transaction_hash=repeat('1',64)")
            reject(command(operation, approval), "BUCKET_EXPANSION_CANDIDATE_RECEIPT_CHANGED")
            assert attempts() == ["1", "1", "0", "1"]
            witness = "sync_meta.rm_bucket_" + operation.hex
            prior_witness = pg("extra_local", "SELECT proof FROM " + witness)
            pg("extra_local", "UPDATE " + witness + " SET proof=repeat('2',64)")
            reject(command(operation, approval), "BUCKET_EXPANSION_WITNESS_CHANGED")
            pg("extra_local", "SET synchronous_commit=on; UPDATE " + witness + " SET proof='" + prior_witness + "'")
            pg("extra_local", "SET synchronous_commit=on; UPDATE sync_meta.rm_sink_job SET transaction_hash='" + prior_hash + "'")
            pg("extra_local", "SET ROLE bucket_writer; ALTER TABLE sync_meta.rm_sink_job RENAME TO old_job; "
               "CREATE TABLE sync_meta.rm_sink_job (LIKE sync_meta.old_job INCLUDING ALL); "
               "INSERT INTO sync_meta.rm_sink_job SELECT * FROM sync_meta.old_job")
            reject(command(operation, approval), "BUCKET_EXPANSION_WITNESS_CHANGED")
            pg("extra_local", "SET synchronous_commit=on; SET ROLE bucket_writer; DROP TABLE sync_meta.rm_sink_job; "
               "ALTER TABLE sync_meta.old_job RENAME TO rm_sink_job")
            for label in labels:
                stop(processes[label], signal.SIGQUIT)
                start_pg(label)
                wait_for(label + " recovers native decisions after immediate restart", lambda: pg(label, "SELECT 1") == "1")
            assert attempts() == ["1", "1", "0", "1"]
            cli_apply = [*jvm, "-jar", artifact, "apply-postgres-bucket-expansion", config, next_config,
                         "--review-sha256", approval, "--operation", str(operation), "--state-directory", coordinator,
                         "--confirm-offline-exclusive-readers-writers"]
            assert json.loads(execute(cli_apply))["code"] == "BUCKET_EXPANSION_APPLIED"
            assert expand(operation) == "BUCKET_EXPANSION_ALREADY_APPLIED"
            assert attempts() == ["0"] * 4 and progress() == "1,1,1,1"
            assert before_cut == cut() and before_snapshots == snapshots() and fingerprint() != before_fingerprint
            assert before_objects == [pg(label, "SELECT 'curated.orders'::regclass::oid,'curated.orders_pkey'::regclass::oid")
                                      for label in labels]
            assert [pg(label, "SELECT snapshot_id FROM sync_meta.rm_sink_table") for label in catalogs] == [before_snapshots[0].split("|")[0]] * 4
            for group, label in enumerate(catalogs):
                observed = json.loads(rows(label))
                expected = [row for row in json.loads(before_rows[group % 2]) if row[0] % 4 == group]
                assert observed == expected
                assert receipts(label).partition("|")[2] == before_receipts[group % 2].partition("|")[2]
            print("PASS partial commit survives both process failures and preserves original snapshot, OIDs and native receipts", flush=True)
            mysql("START TRANSACTION; UPDATE sales.items SET id=-6,note='moved' WHERE id=-3; "
                  "INSERT INTO sales.items VALUES(3,'epilogue'); COMMIT")
            worker = launch([*jvm, "-jar", artifact, "run", next_config], "worker-expanded.log")
            wait_for("real Worker resumes all four subscriptions and moves a key to a new catalog",
                     lambda: progress() == "2,2,2,2" and [-6, "moved"] in json.loads(rows("extra_local"))
                     and [3, "epilogue"] in json.loads(rows("extra_remote")) and [-3, "first change"] not in json.loads(rows("remote")))
            stop(worker)
            mysql("DELETE FROM sales.items WHERE id=-9223372036854775808")
            launch([*jvm, "-jar", artifact, "run", next_config], "worker-expanded-restarted.log")
            wait_for("restarted Worker preserves all four original-cut subscriptions through acknowledgment 3",
                     lambda: progress() == "3,3,3,3" and before_snapshots == snapshots()
                     and not any(row[0] == -9223372036854775808 for row in json.loads(rows("local"))))
            with artifact.open("rb") as packaged:
                artifact_hash = hashlib.file_digest(packaged, "sha256").hexdigest()
            manifest = dict(profile="packaged offline PostgreSQL bucket expansion 2→4 across four catalogs on two unchanged PostgreSQL systems",
                            versions=versions, sequence={"cut": 1, "afterRestart": 3}, nativeSystems=2, participants=4,
                            journalBucket=labels.index(journal_host),
                            scenarios=["duplicate/occupied catalog refused", "stale physical identity refused",
                                       "missing decision and altered delivery refused", "replaced native receipt OID refused",
                                       "conflicting approval and Worker generation were fenced", "four prepared rollback",
                                       "commit interrupted after first database",
                                       "both systems restarted", "real MySQL Worker continuation"], packagedWorkerSha256=artifact_hash)
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n")
            print("PASS wrote " + str(args.out), flush=True)
            return

        def assert_original():
            assert prepared() == ["0", "0"]
            assert before_rows == [rows(label) for label in labels]
            assert before_receipts == [receipts(label) for label in labels]
            assert (before_cut, before_snapshots, before_fingerprint) == (cut(), snapshots(), fingerprint())

        barrier = launch([args.psql, "-h", "127.0.0.1", "-p", str(ports["remote"]), "-U", "postgres", "-d",
                          "bucket_remote", "-XqAtw", "-c", "BEGIN; LOCK TABLE curated.orders IN ROW EXCLUSIVE MODE; SELECT pg_sleep(50)"],
                         "reader-barrier.log", env=dict(os.environ, PGAPPNAME="bucket-exchange-fixture"))
        wait_for("remote application holds a conflicting relation lock", lambda: pg("remote",
                 "SELECT count(*) FROM pg_stat_activity WHERE application_name='bucket-exchange-fixture' AND wait_event='PgSleep'") == "1")
        reject(exchange, "BUCKET_EXCHANGE_RELATION_BUSY")
        assert pg("remote", "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                  "WHERE application_name='bucket-exchange-fixture'") == "t"
        stop(barrier)
        assert_original()
        print("PASS active Worker and conflicting target sessions block cutover", flush=True)
        approved = review()
        assert approved["sequence"] == 1 and approved["localRows"] == approved["remoteRows"] == 3
        digest = approved["reviewSha256"]
        cli_review = ["review-postgres-bucket-exchange", config, next_config]
        assert json.loads(execute([*jvm, "-jar", artifact, *cli_review])) == approved
        if baseline:
            assert json.loads(execute([*jvm, "-jar", baseline, *cli_review])) == approved
            print("PASS original Worker receipts and baseline exchange approval are compatible", flush=True)
        pg("remote", "UPDATE curated.orders SET note='external change' WHERE id=1")
        reject(execution(uuid.uuid4(), digest, False, ""), "BUCKET_EXCHANGE_APPROVAL_CHANGED")
        pg("remote", "UPDATE curated.orders SET note='before' WHERE id=1")
        assert review() == approved
        assert_original()
        print("PASS review is repeatable and a stale reviewed data digest blocks writes", flush=True)

        operation = uuid.uuid4()
        run(operation, "LOCAL_PREPARED", expected=86)
        assert prepared() == ["1", "0"]
        assert fingerprint() == before_fingerprint
        pg("local", "SET lock_timeout='300ms'; UPDATE sync_log.rm_job SET owner='unwanted' WHERE pipeline_id='bucket-exchange'", expected=1)
        assert run(operation, abort=True) == "BUCKET_EXCHANGE_ABORTED"
        assert run(operation, abort=True) == "BUCKET_EXCHANGE_ABORTED"
        assert_original()
        print("PASS lost coordinator after local PREPARE rolls back with original delivery intact", flush=True)

        operation = uuid.uuid4()
        run(operation, "REMOTE_BEFORE_PREPARE", expected=86)
        assert prepared() == ["1", "0"]
        assert run(operation) == "BUCKET_EXCHANGE_ABORTED"
        assert_original()
        print("PASS recovery distinguishes recorded remote XID from a native prepared transaction", flush=True)

        operation = uuid.uuid4()
        run(operation, "REMOTE_PREPARED", expected=86)
        assert prepared() == ["1", "1"]
        run(operation, "REMOTE_ROLLED_BACK", abort=True, expected=86)
        assert prepared() == ["1", "0"]
        assert run(operation, abort=True) == "BUCKET_EXCHANGE_ABORTED"
        assert_original()
        print("PASS committed abort decision resumes after rolling back only one database", flush=True)

        operation = uuid.uuid4()
        run(operation, "COMMIT_DECIDED", expected=86)
        assert prepared() == ["1", "1"]
        decision = coordinator / (str(operation) + ".decision.json")
        saved_decision = decision.with_suffix(".saved")
        decision.rename(saved_decision)
        try:
            reject(execution(operation, digest, False, ""), "BUCKET_EXCHANGE_DECISION_REQUIRED")
            assert prepared() == ["1", "1"]
        finally:
            saved_decision.rename(decision)
        reject(execution(operation, digest, True, ""), "BUCKET_EXCHANGE_COMMIT_IRREVERSIBLE")
        run(operation, "REMOTE_COMMITTED", expected=86)
        assert prepared() == ["1", "0"] and fingerprint() == before_fingerprint
        assert before_rows[0] == rows("remote")
        stop(processes["remote"], signal.SIGQUIT)
        start_pg("remote")
        wait_for("committed destination and witness survive a remote database crash", lambda: rows("remote") == before_rows[0])
        witness = "sync_meta.rm_bucket_" + operation.hex
        original_witness = pg("remote", "SELECT proof FROM " + witness)
        assert len(original_witness) == 64
        pg("remote", "UPDATE " + witness + " SET proof=repeat('0',64)")
        reject(execution(operation, digest, False, ""), "BUCKET_EXCHANGE_WITNESS_CHANGED")
        pg("remote", "UPDATE " + witness + " SET proof='" + original_witness + "'")
        pg("remote", "UPDATE curated.orders SET note='divergent' WHERE id=4")
        reject(execution(operation, digest, False, ""), "BUCKET_EXCHANGE_REMOTE_COMMIT_CHANGED")
        pg("remote", "UPDATE curated.orders SET note='first change' WHERE id=4")
        pg("remote", "UPDATE sync_meta.rm_sink_job SET transaction_hash=repeat('1',64)")
        reject(execution(operation, digest, False, ""), "BUCKET_EXCHANGE_REMOTE_COMMIT_CHANGED")
        target_tx_hash = before_receipts[1].split("|")[-1]
        pg("remote", "UPDATE sync_meta.rm_sink_job SET transaction_hash='" + target_tx_hash + "'")
        stop(processes["local"], signal.SIGQUIT)
        start_pg("local")
        wait_for("original journal instance restarts while its commit is still prepared", lambda: prepared() == ["1", "0"])
        assert fingerprint() == before_fingerprint
        cli_apply = [*jvm, "-jar", artifact, "apply-postgres-bucket-exchange", config, next_config,
                     "--review-sha256", digest, "--operation", str(operation), "--state-directory", coordinator,
                     "--confirm-offline-exclusive-readers-writers"]
        assert json.loads(execute(cli_apply))["code"] == "BUCKET_EXCHANGE_APPLIED"
        assert run(operation) == "BUCKET_EXCHANGE_ALREADY_APPLIED"
        assert prepared() == ["0", "0"]
        assert (before_cut, before_snapshots) == (cut(), snapshots())
        assert [rows(label) for label in labels] == before_rows[::-1]
        assert before_objects == [pg(label, "SELECT 'curated.orders'::regclass::oid,'curated.orders_pkey'::regclass::oid") for label in labels]
        assert fingerprint() != before_fingerprint
        for label, before in zip(labels, before_receipts):
            after = receipts(label)
            assert after.split("|")[0] == fingerprint() and before.partition("|")[2] == after.partition("|")[2]
        stale = subprocess.run([*jvm, "-jar", artifact, "status", config], capture_output=True, text=True, timeout=15)
        assert stale.returncode != 0 and "JOURNAL_IDENTITY_MISMATCH" in stale.stderr
        print("PASS both databases recover the same commit, preserve native IDs and exact cut, and reject the old configuration", flush=True)

        mysql("START TRANSACTION; UPDATE sales.items SET id=-6,note='moved' WHERE id=-3; "
              "INSERT INTO sales.items VALUES(3,'epilogue'); COMMIT")
        worker = launch([*jvm, "-jar", artifact, "run", next_config], "worker-new-buckets.log")
        wait_for("candidate Worker applies a cross-bucket MySQL transaction from the retained position", lambda:
                 progress() == "2,2" and [-6, "moved"] in json.loads(rows("remote"))
                 and [3, "epilogue"] in json.loads(rows("local"))
                 and all(item[0] != -3 for label in labels for item in json.loads(rows(label))))
        stop(worker)
        mysql("DELETE FROM sales.items WHERE id=-9223372036854775808")
        launch([*jvm, "-jar", artifact, "run", next_config], "worker-new-buckets-restarted.log")
        wait_for("Worker restart consumes the next actual GTID with unchanged snapshot receipts", lambda:
                 progress() == "3,3" and before_snapshots == snapshots()
                 and not any(item[0] == -9223372036854775808 for item in json.loads(rows("remote"))))
        with artifact.open("rb") as packaged:
            artifact_hash = hashlib.file_digest(packaged, "sha256").hexdigest()
        manifest = dict(profile="offline two-instance bucket exchange with a PostgreSQL-owned Worker role", versions=versions,
                        source="actual MySQL GTID snapshot and CDC", oldBuckets={"local": 0, "remote": 1},
                        newBuckets={"local": 1, "remote": 0}, sequence={"cut": 1, "afterRestart": 3},
                        coordinator="private-file decision serialization",
                        packagedExchange=True,
                        faultCuts=["local prepared", "remote XID persisted before prepare", "remote rolled back",
                                   "both prepared with COMMIT durable", "remote committed", "both PostgreSQL processes restarted"],
                        refusals=["active Worker", "conflicting relation lock", "stale review", "missing durable decision",
                                  "abort after commit decision", "mutated witness", "divergent committed remote rows",
                                  "changed remote transaction receipt", "old Worker configuration"],
                        packagedWorkerSha256=artifact_hash)
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n")
        print("PASS wrote " + str(args.out), flush=True)


if __name__ == "__main__":
    main()
