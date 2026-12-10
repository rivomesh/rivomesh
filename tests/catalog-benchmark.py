#!/usr/bin/env python3
"""Measure catalog snapshots, restart or a separately journaled destination outage."""

import argparse
from contextlib import ExitStack, contextmanager
from datetime import datetime
import hashlib
import json
import os
import re
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import uuid

from catalog_cdc_timing import JFC, timing_report


ROOT = Path(__file__).resolve().parents[1]


def run_profile(args, directory, report):
    names = [(f"source_{n:04d}", f"copy_{n:04d}") for n in range(1, args.schemas + 1)]
    pad = "x" * args.payload_bytes
    shutil.copyfile(args.artifact, directory / "app.jar")
    with (directory / "app.jar").open("rb") as app:
        report["artifactSha256"] = hashlib.file_digest(app, "sha256").hexdigest()
    environment = dict(os.environ, RIVOMESH_BENCH_DIR=str(directory), RIVOMESH_BENCH_CPUS=str(args.cpus),
                       RIVOMESH_BENCH_DB_MEMORY="1g", RIVOMESH_BENCH_WORKER_MEMORY="1g",
                       RIVOMESH_BENCH_WORKER_HEAP_MIB="256", RIVOMESH_BENCH_WORKER_IMAGE="eclipse-temurin:21-jre-jammy")
    compose = ["docker", "compose", "--env-file", os.devnull, "-p", "rivomesh-catalog-" + uuid.uuid4().hex[:12],
               "-f", str(ROOT / "tests/benchmark-compose.yml")]
    config = {
        "formatVersion": 1, "pipelineId": "catalog", "nodeId": "catalog-worker",
        "source": {"clusterId": "catalog-source", "host": "mysql", "port": 3306,
                   "username": "root", "password": "Bench@Test123", "serverId": 911310,
                   "topology": "AUTO", "expectedVersion": "8.4"},
        "databases": [source for source, _ in names],
        "targets": [{"id": "postgres", "product": "POSTGRESQL", "username": "postgres",
                     "password": "Bench@Test123", "metadataSchema": "catalog_checkpoints",
                     "url": "jdbc:postgresql://postgres:5432/bench?connectTimeout=5&socketTimeout=30",
                     "mappings": dict(names)}],
        "journal": {"mode": "LOCAL", "path": "/bench/journal"}, "chunkSize": 50,
        "leaseMillis": 8000, "heartbeatMillis": 500, "pollIntervalMillis": 100,
    }
    database_services = ["mysql", "postgres"]
    targets = {"postgres": "postgres"}
    if args.slow_target:
        additional_services = ["logstore"]
        if args.fanout:
            additional_services.append("faststore")
            targets["postgres-fast"] = "faststore"
            fast = dict(config["targets"][0], id="postgres-fast")
            fast["url"] = fast["url"].replace("//postgres:", "//faststore:")
            config["targets"].append(fast)
        overrides = directory / "services.json"
        services = {service: {
            "extends": {"file": str(ROOT / "tests/benchmark-compose.yml"), "service": "postgres"}
        } for service in additional_services}
        if args.sustained_seconds:
            environment["RIVOMESH_BENCH_COMMIT_TIMESTAMPS"] = "on"
            (directory / "cdc-phases.jfc").write_text(JFC)
            services["worker"] = {"environment": {"JAVA_TOOL_OPTIONS": (
                "-XX:StartFlightRecording=filename=/bench/cdc-phases.jfr,settings=/bench/cdc-phases.jfc,"
                "dumponexit=true,maxsize=32m"
            )}}
        overrides.write_text(json.dumps({"services": services}))
        compose.extend(("-f", str(overrides)))
        database_services.extend(additional_services)
        config["journal"] = {"mode": "EXTERNAL", "product": "POSTGRESQL", "namespace": "catalog_journal",
                             "url": "jdbc:postgresql://logstore:5432/bench?connectTimeout=5&socketTimeout=30",
                             "username": "postgres", "password": "Bench@Test123",
                             "maxBytes": 12 * args.schemas * (args.payload_bytes + 1024)}
    (directory / "pipeline.json").write_text(json.dumps(config))

    def execute(*arguments, sql=None, check=True, timeout=180):
        return subprocess.run([*compose, *arguments], env=environment, input=sql,
                              text=True, capture_output=True, check=check, timeout=timeout)

    mysql_command = ("exec", "-T", "-e", "MYSQL_PWD=Bench@Test123", "mysql", "mysql",
                     "-uroot", "--batch", "--raw", "--skip-column-names")

    def mysql(sql):
        return execute(*mysql_command, sql=sql).stdout.strip()

    @contextmanager
    def mysql_producer(sql):
        input_file = directory / "sustained.sql"
        output_file = directory / "source-gtids.txt"
        input_file.write_text(sql)
        with input_file.open() as sql_input, output_file.open("w") as output, (directory / "writer.err").open("w") as errors:
            process = subprocess.Popen([*compose, *mysql_command], env=environment,
                                       stdin=sql_input, stdout=output, stderr=errors, text=True)
            try:
                yield process, output_file
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=10)


    def postgres(sql, service="postgres"):
        return execute("exec", "-T", service, "psql", "-X", "-v", "ON_ERROR_STOP=1",
                       "-U", "postgres", "-d", "bench", "-At", "-F", "\t", sql=sql).stdout.strip()

    def wait(condition, label):
        deadline = time.monotonic() + args.timeout
        while time.monotonic() < deadline:
            if result := condition():
                return result
            services = execute("ps", "--status", "running", "--services").stdout.splitlines()
            if "worker" not in services:
                raise RuntimeError("CATALOG_WORKER_EXITED")
            time.sleep(0.5)
        raise RuntimeError(label)

    def finished_snapshots():
        for target_id, service in targets.items():
            if postgres("SELECT to_regclass('catalog_checkpoints.rm_sink_table');", service) == "":
                return False
            if postgres("SELECT count(*) FROM catalog_checkpoints.rm_sink_table "
                        f"WHERE pipeline_id='catalog' AND subscription_id='{target_id}' "
                        "AND snapshot_state='COMPLETE' AND row_count=2;", service) != str(args.schemas):
                return False
        return True

    def snapshot_ids():
        return {target_id: postgres("SELECT table_id,snapshot_id FROM catalog_checkpoints.rm_sink_table "
                                   f"WHERE pipeline_id='catalog' AND subscription_id='{target_id}' ORDER BY table_id;",
                                   service) for target_id, service in targets.items()}

    def change_sequence():
        return int(postgres("SELECT stream_seq FROM catalog_checkpoints.rm_sink_job WHERE pipeline_id='catalog' "
                            "AND subscription_id='postgres';"))

    def binlog_position():
        coordinates = mysql("SHOW BINARY LOG STATUS;").split("\t")
        return coordinates[0], int(coordinates[1])

    def ordered_rows(side):
        statements = [f"SELECT '{source}' AS namespace_id,id,version,label,pad "
                      f"FROM {source if side == 'source' else target}.items" for source, target in names]
        return " UNION ALL ".join(statements) + " ORDER BY namespace_id,id;"

    def expected_rows(ids):
        return "\n".join(f"{source}\t{identity}\t{version}\t{source}-{label}\t{pad}"
                         for source, _ in names for identity, version, label in ids)

    def verify_content(phase, ids):
        content = expected_rows(ids)
        if mysql(ordered_rows("source")) != content:
            raise RuntimeError("CATALOG_SOURCE_CONTENT_MISMATCH_" + phase.upper())
        query = ordered_rows("target")
        for target_id, service in targets.items():
            if postgres(query, service) != content:
                raise RuntimeError("CATALOG_TARGET_CONTENT_MISMATCH_" + phase.upper() + "_" + target_id.upper())
        report["phases"][phase].update(rowCount=len(content.splitlines()),
                                       contentSha256=hashlib.sha256(content.encode()).hexdigest())

    def run_slow_target(snapshots, acknowledged):
        sustained = args.sustained_seconds
        transactions = sustained * 4 if sustained else 24
        hold_seconds = args.hold_seconds
        quota = config["journal"]["maxBytes"]
        measurement = report["phases"]["backpressure"] = {
            "logicalQuotaBytes": quota, "transactions": transactions,
            "changes": transactions * args.schemas, "maxObservedLogicalBytes": 0,
        }

        def state():
            point = json.loads(postgres(
                "SELECT json_build_object('capture',j.captured::json,'sequence',j.next_seq-1,"
                "'epoch',j.epoch,'generation',j.generation,'state',j.run_state,'leaseUntil',j.lease_until,"
                "'pending',j.pending_bytes,'snapshots',j.snapshot_bytes,'identity',j.identity_bytes,"
                "'fingerprint',j.fingerprint,'subscriptions',(SELECT json_object_agg(s.subscription_id,"
                "json_build_object('ack',s.acknowledged,'state',s.run_state)) FROM catalog_journal.rm_subscription s "
                "WHERE s.pipeline_id=j.pipeline_id)) FROM catalog_journal.rm_job j WHERE j.pipeline_id='catalog';",
                "logstore"))
            logical = point["pending"] + point["snapshots"] + point["identity"]
            if min(point["pending"], point["snapshots"], point["identity"]) < 0 or logical > quota:
                raise RuntimeError("CATALOG_LOGICAL_JOURNAL_QUOTA_EXCEEDED")
            measurement["maxObservedLogicalBytes"] = max(measurement["maxObservedLogicalBytes"], logical)
            return point

        def subscription_acks(point):
            subscriptions = point["subscriptions"]
            if set(subscriptions) != set(targets) or any(sub["state"] != "RUNNING" for sub in subscriptions.values()):
                raise RuntimeError("CATALOG_SUBSCRIPTION_STATE_UNEXPECTED")
            return {target_id: sub["ack"] for target_id, sub in subscriptions.items()}

        def cut(point):
            position = point["capture"]["payload"]
            return position["file"], int(position["offset"])

        def durable_state(point):
            return tuple(point[field] for field in ("capture", "sequence", "epoch", "state", "generation", "fingerprint"))

        def drained():
            point = state()
            return point if point["pending"] == point["snapshots"] == 0 and point["sequence"] == acknowledged else None

        original = wait(drained, "CATALOG_INITIAL_EXTERNAL_JOURNAL_NOT_DRAINED")
        if set(subscription_acks(original).values()) != {acknowledged} or original["state"] != "RUNNING":
            raise RuntimeError("CATALOG_INITIAL_EXTERNAL_JOURNAL_UNEXPECTED")
        containers = {service: execute("ps", "-q", service).stdout.strip()
                      for service in ["logstore", *targets.values()]}
        if not all(containers.values()) or len(set(containers.values())) != len(containers):
            raise RuntimeError("CATALOG_EXTERNAL_JOURNAL_NOT_INDEPENDENT")
        statements = ["SET @observed_gtids = @@GLOBAL.gtid_executed;"]
        for version in range(1, transactions + 1):
            statements.append("START TRANSACTION;")
            statements.extend(f"UPDATE {source}.items SET version={version},label='{source}-delayed' WHERE id=1;"
                              for source, _ in names)
            statements.extend(("COMMIT;", "SELECT GTID_SUBTRACT(@@GLOBAL.gtid_executed,@observed_gtids);",
                               "SET @observed_gtids = @@GLOBAL.gtid_executed;"))
            if sustained:
                statements.append("DO SLEEP(0.25);")
        sql = "\n".join(statements)

        with ExitStack() as producer:
            if sustained:
                producer_started = time.monotonic()
                writer, writer_output = producer.enter_context(mysql_producer(sql))

                def both_streaming():
                    point = state()
                    if writer.poll() is not None:
                        raise RuntimeError("CATALOG_SOURCE_STOPPED_BEFORE_OUTAGE")
                    return min(subscription_acks(point).values()) >= acknowledged + 4

                wait(both_streaming, "CATALOG_TARGETS_NOT_STREAMING_BEFORE_OUTAGE")
            target = containers["postgres"]
            hold_checked = False
            try:
                execute("pause", "postgres")
                if subprocess.check_output(["docker", "inspect", "--format", "{{.State.Paused}}", target],
                                           text=True, timeout=30).strip() != "true":
                    raise RuntimeError("CATALOG_TARGET_PAUSE_UNVERIFIED")
                measurement["targetContainerPaused"] = True
                started = time.monotonic()
                if not sustained:
                    producer_started = started
                    source_output = mysql(sql)
                    source_finished = time.monotonic()
                source_at_pause = binlog_position()

                def backpressure():
                    logs = execute("logs", "--no-color", "--no-log-prefix", "--tail", "100", "worker")
                    if "JOURNAL_BACKPRESSURE" not in (logs.stdout + "\n" + logs.stderr).splitlines():
                        return None
                    point = state()
                    acks = subscription_acks(point)
                    if not (point["state"] == "RUNNING" and acks["postgres"] < point["sequence"]
                            and (sustained or acks["postgres"] == acknowledged)
                            and point["pending"] > 0 and original["sequence"] < point["sequence"]
                            < original["sequence"] + transactions):
                        raise RuntimeError("CATALOG_BACKPRESSURE_WITHOUT_DURABLE_STALL")
                    return point

                stalled = wait(backpressure, "CATALOG_JOURNAL_BACKPRESSURE_NOT_OBSERVED")
                source_head = binlog_position()
                if cut(stalled)[0] != source_head[0] or cut(stalled)[1] >= source_head[1]:
                    raise RuntimeError("CATALOG_DURABLE_CUT_NOT_BEHIND_SOURCE")
                measurement["pressureStartedAfterSeconds"] = time.monotonic() - started
                if args.fanout:
                    paused_ack = subscription_acks(stalled)["postgres"]

                    def fast_caught_up():
                        point = state()
                        acks = subscription_acks(point)
                        if durable_state(point) != durable_state(stalled) or acks["postgres"] != paused_ack:
                            raise RuntimeError("CATALOG_DURABLE_CUT_MOVED_BEFORE_FAST_ACK")
                        return point if acks["postgres-fast"] == point["sequence"] else None

                    stalled = wait(fast_caught_up, "CATALOG_FAST_TARGET_DID_NOT_ACKNOWLEDGE_RETAINED_PREFIX")
                    measurement["fastTargetAcknowledgedAfterSeconds"] = time.monotonic() - started

                measurement.update(durableCapture={"file": cut(stalled)[0], "offset": cut(stalled)[1]},
                                   frozenCaptureSequence=stalled["sequence"],
                                   frozenAcknowledged=subscription_acks(stalled)["postgres"],
                                   frozenAcknowledgments=subscription_acks(stalled),
                                   frozenPendingBytes=stalled["pending"], frozenSnapshotBytes=stalled["snapshots"],
                                   frozenIdentityBytes=stalled["identity"])
                if not sustained:
                    measurement["sourceTransactionsBeyondCapture"] = transactions - (stalled["sequence"] - original["sequence"])
                if args.fanout:
                    visible_version = stalled["sequence"] - original["sequence"]
                    if postgres(ordered_rows("target"), targets["postgres-fast"]) != expected_rows(
                            ((1, visible_version, "delayed"), (2, 0, "second"))):
                        raise RuntimeError("CATALOG_FAST_TARGET_DID_NOT_APPLY_RETAINED_PREFIX")
                    measurement["fastTargetVerifiedThrough"] = stalled["sequence"]
                observed_from = time.monotonic()
                samples = 1
                while True:
                    time.sleep(0.5)
                    current = state()
                    if sustained and writer.poll() is not None:
                        raise RuntimeError("CATALOG_SOURCE_STOPPED_DURING_OUTAGE")
                    if (durable_state(current) != durable_state(stalled)
                            or subscription_acks(current) != subscription_acks(stalled)):
                        raise RuntimeError("CATALOG_DURABLE_CUT_MOVED_DURING_PRESSURE")
                    samples += 1
                    if time.monotonic() - observed_from >= hold_seconds:
                        break
                if current["leaseUntil"] <= stalled["leaseUntil"]:
                    raise RuntimeError("CATALOG_LEASE_DID_NOT_RENEW_DURING_PRESSURE")
                measurement.update(frozenSeconds=time.monotonic() - observed_from, frozenSamples=samples,
                                   leaseRenewedDuringPressure=True)
                retained_order = postgres("SELECT transaction_id FROM catalog_journal.rm_log "
                                          f"WHERE pipeline_id='catalog' AND stream_seq>{measurement['frozenAcknowledged']} "
                                          "ORDER BY stream_seq;", "logstore").lower().splitlines()
                measurement["retainedTransactionCount"] = len(retained_order)
                measurement["journalRelationBytes"] = int(postgres(
                    "SELECT COALESCE(SUM(pg_total_relation_size(c.oid)),0) FROM pg_class c "
                    "JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='catalog_journal' AND c.relkind='r';",
                    "logstore"))
                if sustained:
                    if binlog_position() == source_at_pause:
                        raise RuntimeError("CATALOG_SOURCE_DID_NOT_WRITE_DURING_OUTAGE")
                    measurement["sourceAdvancedWhileTargetPaused"] = True
                else:
                    execute("kill", "-s", "SIGKILL", "worker")
                    after_kill = state()
                    if (durable_state(after_kill) != durable_state(stalled)
                            or subscription_acks(after_kill) != subscription_acks(stalled)):
                        raise RuntimeError("CATALOG_DURABLE_CUT_CHANGED_ON_WORKER_LOSS")
                hold_checked = True
            finally:
                unpause = execute("unpause", "postgres", check=False)
                measurement["targetUnpauseExitCode"] = unpause.returncode
                if unpause.returncode and hold_checked:
                    raise RuntimeError("CATALOG_TARGET_UNPAUSE_FAILED")

            if sustained:
                resumed_at = time.monotonic()

                def delivery_resumed():
                    point = state()
                    if writer.poll() is not None:
                        raise RuntimeError("CATALOG_SOURCE_STOPPED_BEFORE_TARGET_RESUMED")
                    return min(subscription_acks(point).values()) > stalled["sequence"]

                wait(delivery_resumed, "CATALOG_TARGET_DID_NOT_RESUME_WHILE_SOURCE_WRITING")
                measurement["bothTargetsResumedAfterSeconds"] = time.monotonic() - resumed_at

                def producer_finished():
                    point = state()
                    subscription_acks(point)
                    if point["epoch"] != original["epoch"] or point["state"] != "RUNNING":
                        raise RuntimeError("CATALOG_WORKER_LOST_DURING_SUSTAINED_LOAD")
                    return writer.poll() is not None

                wait(producer_finished, "CATALOG_CONTINUOUS_SOURCE_TIMED_OUT")
                if writer.returncode:
                    raise RuntimeError("CATALOG_CONTINUOUS_SOURCE_FAILED")
                source_finished = time.monotonic()
                source_output = writer_output.read_text()

        source_order = source_output.lower().splitlines()
        if (len(source_order) != transactions or len(set(source_order)) != transactions
                or any(not re.fullmatch(r"[a-f0-9-]{36}:[0-9]+", gtid) for gtid in source_order)):
            raise RuntimeError("CATALOG_SOURCE_GTID_ORDER_UNAVAILABLE")
        measurement["sourceWriteSeconds"] = source_finished - producer_started
        final_cut = binlog_position()
        measurement["sourceFinalCut"] = {"file": final_cut[0], "offset": final_cut[1]}
        if cut(original)[0] == final_cut[0]:
            measurement["binlogBytes"] = final_cut[1] - cut(original)[1]
        expected_prefix = source_order[measurement["frozenAcknowledged"] - acknowledged:stalled["sequence"] - acknowledged]
        if retained_order != expected_prefix:
            raise RuntimeError("CATALOG_RETAINED_TRANSACTIONS_CHANGED")

        def recovered():
            point = state()
            final_sequence = acknowledged + transactions
            epoch_matches = point["epoch"] == stalled["epoch"] if sustained else point["epoch"] > stalled["epoch"]
            return point if (point["state"] == "RUNNING" and epoch_matches
                             and point["generation"] == original["generation"] and cut(point) == final_cut
                             and point["fingerprint"] == original["fingerprint"]
                             and point["sequence"] == final_sequence
                             and set(subscription_acks(point).values()) == {final_sequence}) else None

        started = time.monotonic()
        if not sustained:
            execute("up", "-d", "worker")
        final = wait(recovered, "CATALOG_BACKPRESSURE_RECOVERY_TIMED_OUT")
        recovery_seconds = time.monotonic() - started
        if snapshot_ids() != snapshots:
            raise RuntimeError("CATALOG_SNAPSHOT_IDENTIFIERS_CHANGED")
        receipts = postgres("SELECT stream_seq,transaction_id FROM catalog_journal.rm_receipt "
                            "WHERE pipeline_id='catalog' ORDER BY stream_seq;", "logstore").lower().splitlines()
        expected_receipts = [f"{sequence}\t{gtid}" for sequence, gtid in enumerate(source_order, acknowledged + 1)]
        if receipts != expected_receipts:
            raise RuntimeError("CATALOG_JOURNAL_RECEIPT_ORDER_CHANGED")
        target_hashes = set()
        for target_id, service in targets.items():
            receipt = postgres("SELECT stream_seq,transaction_id,transaction_hash FROM catalog_checkpoints.rm_sink_job "
                               f"WHERE pipeline_id='catalog' AND subscription_id='{target_id}';", service).split("\t")
            if (len(receipt) != 3 or receipt[:2] != [str(final["sequence"]), source_order[-1]]
                    or not re.fullmatch(r"[a-f0-9]{64}", receipt[2])):
                raise RuntimeError("CATALOG_FINAL_TARGET_RECEIPT_MISMATCH")
            target_hashes.add(receipt[2])
        if len(target_hashes) != 1:
            raise RuntimeError("CATALOG_TARGET_RECEIPT_HASHES_DIFFER")
        phase = "sustained" if sustained else "restart"
        report["phases"][phase] = {"seconds": recovery_seconds, "changes": transactions * args.schemas,
                                       "oldEpoch": stalled["epoch"], "newEpoch": final["epoch"],
                                       "finalCapture": {"file": cut(final)[0], "offset": cut(final)[1]},
                                       "finalAcknowledged": final["sequence"],
                                       "finalAcknowledgments": subscription_acks(final),
                                       "journalReceiptCount": len(receipts),
                                       "sourceTransactionOrderVerified": True, "snapshotIdentifiersUnchanged": True}
        verify_content(phase, ((1, transactions, "delayed"), (2, 0, "second")))
        wait(lambda: state()["pending"] == 0, "CATALOG_JOURNAL_BACKLOG_NOT_RECLAIMED")
        remaining = postgres("SELECT (SELECT count(*) FROM catalog_journal.rm_log WHERE pipeline_id='catalog')"
                             "+(SELECT count(*) FROM catalog_journal.rm_normalized WHERE pipeline_id='catalog');",
                             "logstore")
        if remaining != "0":
            raise RuntimeError("CATALOG_RETAINED_PAYLOAD_NOT_COLLECTED")
        report["phases"][phase]["pendingLogicalBytesAfterCollection"] = 0
        if sustained:
            return final["epoch"], acknowledged, final["sequence"]
        return None

    try:
        docker_info = subprocess.check_output(["docker", "info", "--format", "{{json .}}"], text=True, timeout=30)
        docker = json.loads(docker_info)
        report["docker"] = {key: docker[key] for key in
                            ("NCPU", "MemTotal", "Architecture", "Driver", "OperatingSystem", "ServerVersion")}
        execute("up", "-d", "--wait", "--wait-timeout", "180", *database_services)
        report["mysqlVersion"] = mysql("SELECT @@version;")
        report["postgreSQLVersion"] = postgres("SHOW server_version;")
        if args.slow_target:
            report["journalPostgreSQLVersion"] = postgres("SHOW server_version;", "logstore")
        seed = []
        for source, _ in names:
            seed.extend((f"CREATE DATABASE {source} CHARACTER SET utf8mb4;",
                         f"CREATE TABLE {source}.items (id BIGINT PRIMARY KEY,version INT NOT NULL,"
                         f"label VARCHAR(100) NOT NULL,pad VARCHAR({args.payload_bytes}) NOT NULL) ENGINE=InnoDB;",
                         f"INSERT INTO {source}.items VALUES (1,0,'{source}-first','{pad}'),"
                         f"(2,0,'{source}-second','{pad}');"))
        mysql("\n".join(seed))
        snapshot_start = time.monotonic()
        execute("up", "-d", "--no-deps", "worker")
        wait(finished_snapshots, "CATALOG_SNAPSHOT_TIMED_OUT")
        snapshots = snapshot_ids()
        if any(len(rows.splitlines()) != args.schemas for rows in snapshots.values()):
            raise RuntimeError("CATALOG_SNAPSHOTS_MISSING")
        report["phases"]["snapshot"] = {"seconds": time.monotonic() - snapshot_start}
        verify_content("snapshot", ((1, 0, "first"), (2, 0, "second")))
        report["snapshotIdentifiersSha256"] = hashlib.sha256(snapshots["postgres"].encode()).hexdigest()
        before = change_sequence()

        timing_cut = None
        if args.slow_target:
            timing_cut = run_slow_target(snapshots, before)
        else:
            binlog_before = binlog_position()
            started = time.monotonic()
            statements = ["START TRANSACTION;"]
            for source, _ in names:
                statements.extend((f"UPDATE {source}.items SET version=1,label='{source}-updated' WHERE id=1;",
                                   f"DELETE FROM {source}.items WHERE id=2;",
                                   f"INSERT INTO {source}.items VALUES (3,1,'{source}-added','{pad}');"))
            mysql("\n".join([*statements, "COMMIT;"]))
            wait(lambda: change_sequence() > before, "CATALOG_COMMIT_TIMED_OUT")
            report["phases"]["cdc"] = {"seconds": time.monotonic() - started, "changes": args.schemas * 3}
            binlog_after = binlog_position()
            if binlog_before[0] == binlog_after[0]:
                report["phases"]["cdc"]["binlogBytes"] = binlog_after[1] - binlog_before[1]
            verify_content("cdc", ((1, 1, "updated"), (3, 1, "added")))

            execute("kill", "-s", "SIGKILL", "worker")
            before = change_sequence()
            mysql("\n".join(["START TRANSACTION;", *(f"UPDATE {source}.items SET version=2 WHERE id=1;"
                                                      for source, _ in names), "COMMIT;"]))
            started = time.monotonic()
            execute("up", "-d", "worker")
            wait(lambda: change_sequence() > before, "CATALOG_RESTART_TIMED_OUT")
            if snapshot_ids() != snapshots:
                raise RuntimeError("CATALOG_SNAPSHOT_IDENTIFIERS_CHANGED")
            report["phases"]["restart"] = {"seconds": time.monotonic() - started, "changes": args.schemas}
            verify_content("restart", ((1, 2, "updated"), (3, 1, "added")))
        ids = execute("ps", "-q", *database_services, "worker").stdout.split()
        inspection = json.loads(subprocess.check_output(["docker", "inspect", *ids], text=True, timeout=30))
        report["containers"] = [{"service": item["Config"]["Labels"]["com.docker.compose.service"],
                                 "image": item["Image"], "nanoCpus": item["HostConfig"]["NanoCpus"],
                                 "memoryBytes": item["HostConfig"]["Memory"]} for item in inspection]
        if ({i["service"] for i in report["containers"]} != {*database_services, "worker"}
                or any(i["nanoCpus"] != args.cpus * 10**9 or i["memoryBytes"] != 2**30
                       for i in report["containers"])):
            raise RuntimeError("CATALOG_RESOURCE_LIMITS_UNVERIFIED")
        report["workerJvm"] = execute("exec", "-T", "worker", "java", "-version").stderr.splitlines()[0]
        if timing_cut is not None:
            epoch, first, last = timing_cut
            execute("stop", "--timeout", "30", "worker")
            recording = directory / "cdc-phases.jfr"
            shutil.copyfile(recording, args.output / recording.name)
            rows = postgres("SELECT stream_seq,pg_xact_commit_timestamp(xmin) FROM catalog_journal.rm_receipt "
                            f"WHERE pipeline_id='catalog' AND stream_seq>{first} ORDER BY stream_seq;", "logstore")
            (args.output / "journal-commit-times.tsv").write_text(rows + "\n")
            committed = {int(sequence): datetime.fromisoformat(stamp)
                         for sequence, stamp in (row.split("\t") for row in rows.splitlines())}
            if set(committed) != set(range(first + 1, last + 1)):
                raise RuntimeError("CATALOG_JOURNAL_COMMIT_TIMES_INCOMPLETE")
            profile = timing_report(args.jfr, recording, committed, targets, epoch)
            if profile["sourceCommitToJournalCommit"]["samples"] != len(committed):
                raise RuntimeError("CATALOG_SOURCE_COMMIT_TIMES_INCOMPLETE")
            report["phases"]["cdcTiming"] = profile
        report["status"] = "PASSED"
    except Exception:
        logs = execute("logs", "--no-color", "--tail", "60", "worker", check=False, timeout=30)
        (args.output / "worker.log").write_text(logs.stdout.replace("Bench@Test123", "[REDACTED]"))
        raise
    finally:
        cleanup = execute("down", "-v", "--remove-orphans", check=False)
        report["cleanupExitCode"] = cleanup.returncode
        if cleanup.returncode:
            report["status"] = "FAILED"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--schemas", type=int, help="Default: 256 for the catalog, 32 for --slow-target")
    parser.add_argument("--slow-target", action="store_true", help="Pause the destination independently of its external journal")
    parser.add_argument("--fanout", action="store_true", help="Keep a second PostgreSQL destination online during --slow-target")
    parser.add_argument("--sustained-seconds", type=int, default=0, help="Minimum paced write time with --fanout")
    parser.add_argument("--jfr", default=shutil.which("jfr"), help="JDK Flight Recorder reader for --sustained-seconds")
    parser.add_argument("--hold-seconds", type=int, default=5, help="Seconds to verify the stalled cut during --slow-target")
    parser.add_argument("--payload-bytes", type=int, default=8192)
    parser.add_argument("--cpus", type=int, default=2)
    parser.add_argument("--timeout", type=int, default=360)
    args = parser.parse_args()
    if args.fanout and not args.slow_target:
        parser.error("--fanout requires --slow-target")
    if not 5 <= args.hold_seconds <= 600:
        parser.error("--hold-seconds must be between 5 and 600")
    if args.sustained_seconds and (not args.fanout or not args.jfr
                                   or not 60 <= args.sustained_seconds <= 600
                                   or args.hold_seconds > args.sustained_seconds - 20
                                   or args.timeout < args.sustained_seconds):
        parser.error("Sustained writes require --fanout, jfr, 60..600 seconds, and time for recovery after the hold")
    if args.schemas is None:
        args.schemas = 32 if args.slow_target else 256
    if not args.artifact.is_file() or not (1 <= args.schemas <= 512 and 1 <= args.cpus <= 8
                                          and 32 <= args.payload_bytes <= 8192 and 30 <= args.timeout <= 1800):
        parser.error("an artifact, 1..512 schemas, 1..8 CPUs, 32..8192 payload bytes and timeout 30..1800 are required")
    args.output.mkdir(parents=True, exist_ok=True)
    (ROOT / "target").mkdir(exist_ok=True)
    report = {"status": "FAILED", "schemaCount": args.schemas, "payloadBytesPerRow": args.payload_bytes,
              "cpusPerContainer": args.cpus,
              "workerHeapMiB": 256, "journalMode": "EXTERNAL" if args.slow_target else "LOCAL",
              "destinationCount": 2 if args.fanout else 1, "phases": {}}
    try:
        with tempfile.TemporaryDirectory(prefix="rivomesh-catalog-", dir=ROOT / "target") as scratch:
            run_profile(args, Path(scratch), report)
    except Exception as failure:
        report["failureClass"] = type(failure).__name__
        if isinstance(failure, RuntimeError):
            report["failureCode"] = str(failure)
    finally:
        (args.output / "manifest.json").write_text(json.dumps(report, indent=2) + "\n")
    return 0 if report["status"] == "PASSED" else 1


if __name__ == "__main__":
    raise SystemExit(main())
