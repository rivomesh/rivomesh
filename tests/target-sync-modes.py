#!/usr/bin/env python3
"""Verify snapshot-only completion and isolation on disposable MySQL and PostgreSQL."""

import argparse
import http.cookiejar
from pathlib import Path
import json
import secrets
import subprocess
import tempfile
import time
import uuid
import urllib.request

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--image", required=True, help="RivoMesh candidate image")
parser.add_argument("--mysql-historical", action="store_true", help="Verify MySQL GTID replay, expiry and DDL refusal")
parser.add_argument("--incremental", action="store_true", help="Verify a native Redis Streams changes-only target")
parser.add_argument("--database-incremental", action="store_true", help="Verify an existing PostgreSQL baseline with only CDC writes")
parser.add_argument("--local-database-incremental", action="store_true", help="Test restart with the embedded H2 journal on a Docker volume")
parser.add_argument("--postgres-database-incremental", action="store_true", help="Verify and resume an existing target with native PostgreSQL pgoutput")
parser.add_argument("--mysql-database-incremental", action="store_true", help="Verify and resume an existing MySQL 8.4 InnoDB target")
args = parser.parse_args()
scope = "rivomesh-target-modes-" + uuid.uuid4().hex[:10]
mysql, pg, mixed, snapshot, console, redis, incremental = (scope + "-" + suffix for suffix in
    ("mysql", "pg", "mixed", "snapshot", "console", "redis", "incremental"))
database_incremental=scope+"-database-incremental"
local_incremental=scope+"-local-incremental"
local_journal=scope+"-journal"
postgres_source=scope+"-postgres-source"
postgres_incremental=scope+"-postgres-incremental"
mysql_destination=scope+"-mysql-destination"
mysql_incremental=scope+"-mysql-incremental"
historical_workers = {case: scope+"-"+case for case in ("history", "history-ddl", "history-purged")}
password = secrets.token_hex(16)


def docker(*command, allow_failure=False, timeout=60):
    result = subprocess.run(["docker", *command], capture_output=True, text=True, timeout=timeout)
    if result.returncode and not allow_failure:
        raise RuntimeError(result.stderr.replace(password, "[redacted]"))
    return result


def until(label, probe, timeout=100):
    deadline = time.monotonic() + timeout
    failure = ""
    while time.monotonic() < deadline:
        try:
            if probe():
                print("PASS", label, flush=True)
                return
        except (RuntimeError, subprocess.TimeoutExpired) as current:
            failure = str(current)
        time.sleep(1)
    raise AssertionError(label + (" (" + failure + ")" if failure else ""))


def source(sql):
    return docker("exec", mysql, "sh", "-ec", 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -NBse "$1"',
                  "mysql", sql).stdout.strip()


def target(sql):
    return docker("exec", pg, "psql", "-U", "postgres", "-d", "test", "-XqAt",
                  "-v", "ON_ERROR_STOP=1", "-c", sql).stdout.strip()


def rows(namespace):
    return target("SELECT string_agg(id::text,',' ORDER BY id) FROM " + namespace + ".items")


def subscriptions(task):
    return target("SELECT subscription_id,run_state,acknowledged FROM sync_log.rm_subscription"
                  + f" WHERE pipeline_id='{task}' ORDER BY subscription_id")


with tempfile.TemporaryDirectory(prefix=scope + "-") as scratch:
    fixture = Path(scratch)

    def save(task, targets, server_id, directory=fixture, database="sales"):
        outputs = []
        for target_id, schema, mode in targets:
            output = dict(id=target_id, product="POSTGRESQL", metadataSchema="sync_meta", mappings={database: schema},
                          url="jdbc:postgresql://sink:5432/test?sslmode=disable", username="postgres", password=password)
            if target_id == "events":
                output = dict(id=target_id, product="REDIS_STREAMS", url="redis://redis:6379/2",
                              mappings={"sales": schema}, messaging=dict(stream="TARGET_MODES"),
                              syncMode="INCREMENTAL_ONLY")
            elif mode == "INCREMENTAL_ONLY":
                output["syncMode"] = "INCREMENTAL_ONLY"
                output["tableRoutes"] = [dict(sourceDatabase=database, sourceTable="orders",
                                              targetNamespace="baseline_history", targetTable="received")]
            elif mode:
                output["syncMode"] = "SNAPSHOT_ONLY"
            outputs.append(output)
        document = dict(formatVersion=1, pipelineId=task, nodeId="mode-fixture", databases=[database],
                        chunkSize=1, pollIntervalMillis=100, leaseMillis=10000, heartbeatMillis=1000,
                        source=dict(type="MYSQL", host="source", clusterId="fixture-source", topology="AUTO",
                                    username="root", password=password, serverId=server_id),
                        journal=dict(mode="EXTERNAL", product="POSTGRESQL", namespace="sync_log",
                                     url="jdbc:postgresql://sink:5432/test?sslmode=disable",
                                     username="postgres", password=password), targets=outputs)
        path = directory / (task + (".json" if directory == fixture else ".yml"))
        path.write_text(json.dumps(document))
        path.chmod(0o600)

    def start(task, name, volume=None):
        storage = ["--mount", f"type=volume,source={volume},target=/journal"] if volume else []
        docker("run", "-d", "--name", name, "--network", scope, "--no-healthcheck", "--memory", "768m",
               "--cpus", "1", "--user", "0", "-v", scratch + ":/fixture:ro", *storage, "--entrypoint", "java", args.image,
               "-Xmx256m", "-jar", "/app/rivomesh.jar", "run", "/fixture/" + task + ".json")

    def command(task, name, *options):
        return docker("run", "--rm", "--network", scope, "--no-healthcheck", "--memory", "512m",
                      "--user", "0", "-v", scratch + ":/fixture:ro", "--entrypoint", "java", args.image,
                      "-Xmx192m", "-jar", "/app/rivomesh.jar", name, "/fixture/" + task + ".json", *options)

    def wait_success(name):
        assert docker("wait", name, timeout=120).stdout.strip() == "0", (
            docker("logs", name, allow_failure=True).stderr.replace(password, "[redacted]"))

    def events(stream="TARGET_MODES"):
        payload=docker("exec", redis, "redis-cli", "--json", "-2", "-n", "2",
                       "XRANGE", stream, "-", "+").stdout.strip()
        return [json.loads(dict(zip(fields[::2], fields[1::2]))["body"]) for _, fields in json.loads(payload)]

    def verify_mysql_history():
        docker("run", "-d", "--name", redis, "--network", scope, "--network-alias", "redis",
               "--memory", "128m", "redis:7.4.2-alpine", "redis-server", "--appendonly", "yes",
               "--appendfsync", "always")
        until("Redis accepts connections for historical replay",
              lambda: docker("exec", redis, "redis-cli", "PING").stdout.strip() == "PONG")

        def history_task(case, origin, server_id):
            save(case, [("events", "history", False)], server_id)
            path = fixture / (case + ".json")
            config = json.loads(path.read_text())
            config["mysqlStartGtidSet"] = origin
            config["source"]["expectedVersion"] = "8.4"
            config["targets"][0]["messaging"]["stream"] = case
            path.write_text(json.dumps(config))
            start(case, historical_workers[case])

        def row_ids():
            return [event["change"]["after"][0]["value"] for event in events("history") if event["kind"] == "ROW"]

        cut_query = "SELECT position_hash FROM sync_log.rm_subscription_start WHERE pipeline_id='history'"
        source("CREATE TABLE sales.inventory(id INT PRIMARY KEY)")
        cut = source("SELECT @@GLOBAL.gtid_executed")
        source("INSERT INTO sales.items VALUES(41); INSERT INTO sales.items VALUES(42)")
        target("""CREATE SCHEMA sync_log;
          CREATE TABLE sync_log.rm_schema (
            pipeline_id VARCHAR(128) NOT NULL, table_id VARCHAR(64) NOT NULL, schema_version INTEGER NOT NULL,
            payload TEXT NOT NULL, payload_hash VARCHAR(64) NOT NULL, PRIMARY KEY(pipeline_id,table_id,schema_version));
          CREATE FUNCTION sync_log.hold_second_schema() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN
            IF NEW.pipeline_id='history' AND EXISTS
                (SELECT FROM sync_log.rm_schema WHERE pipeline_id='history') THEN
              PERFORM pg_sleep(90);
            END IF;
            RETURN NEW;
          END $$;
          CREATE TRIGGER hold_second_schema BEFORE INSERT ON sync_log.rm_schema
          FOR EACH ROW EXECUTE FUNCTION sync_log.hold_second_schema()""")
        history_task("history", cut, 19251)
        until("the first catalog entry commits before completing the historical bootstrap",
              lambda: target("SELECT count(*) FROM sync_log.rm_schema WHERE pipeline_id='history'") == "1")
        assert target("SELECT captured IS NULL FROM sync_log.rm_job WHERE pipeline_id='history'") == "t"
        assert not events("history")
        docker("rm", "-f", historical_workers["history"])
        target("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=current_database()"
               " AND wait_event='PgSleep' AND query LIKE '%rm_schema%'")
        target("DROP TRIGGER hold_second_schema ON sync_log.rm_schema; DROP FUNCTION sync_log.hold_second_schema()")
        start("history", historical_workers["history"])
        until("restart completes the partial catalog and replays only the two historical rows",
              lambda: subscriptions("history") == "events|RUNNING|2" and
              [event["kind"] for event in events("history")] ==
              ["SCHEMA", "SCHEMA", "BEGIN", "ROW", "COMMIT", "BEGIN", "ROW", "COMMIT"])
        assert row_ids() == ["41", "42"]
        original_hash = target(cut_query)
        assert len(original_hash) == 64
        assert target("SELECT position_json::jsonb->'payload'->>'gtidSet' FROM sync_log.rm_subscription_start"
                      " WHERE pipeline_id='history'") == cut
        assert not target("SELECT 1 FROM sync_log.rm_snapshot_ack WHERE pipeline_id='history'")
        docker("stop", "--time", "20", historical_workers["history"])
        docker("rm", historical_workers["history"])
        source("INSERT INTO sales.items VALUES(43)")
        start("history", historical_workers["history"])
        until("a recreated Worker continues from its receipt without resetting the configured GTID",
              lambda: subscriptions("history") == "events|RUNNING|3" and row_ids() == ["41", "42", "43"])
        assert target(cut_query) == original_hash
        assert len(events("history")) == 11
        docker("stop", "--time", "20", historical_workers["history"])

        before_ddl = source("SELECT @@GLOBAL.gtid_executed")
        source("INSERT INTO sales.items VALUES(44); ALTER TABLE sales.items RENAME COLUMN id TO item_id")
        history_task("history-ddl", before_ddl, 19252)
        until("an unreviewed DDL blocks historical replay before any event is published",
              lambda: "MYSQL_HISTORICAL_DDL_REQUIRES_COMPATIBLE_WINDOW" in docker("logs", historical_workers["history-ddl"]).stderr)
        assert not events("history-ddl")
        assert target("SELECT captured IS NULL FROM sync_log.rm_job WHERE pipeline_id='history-ddl'") == "t"

        before_purge = source("SELECT @@GLOBAL.gtid_executed")
        source("INSERT INTO sales.items (item_id) VALUES(45); FLUSH BINARY LOGS")
        active_file = source("SHOW BINARY LOG STATUS").split("\t")[0]
        assert active_file.startswith("mysql-bin.") and active_file[10:].isdigit()
        source("PURGE BINARY LOGS TO '" + active_file + "'")
        assert source("SELECT GTID_SUBSET(@@GLOBAL.gtid_purged, '" + before_purge + "')") == "0"
        history_task("history-purged", before_purge, 19253)
        until("purged GTIDs fail closed before any event is published",
              lambda: "SOURCE_LOG_GAP" in docker("logs", historical_workers["history-purged"]).stderr)
        assert not events("history-purged")
        assert target("SELECT captured IS NULL FROM sync_log.rm_job WHERE pipeline_id='history-purged'") == "t"

    def verify_incremental():
        docker("run", "-d", "--name", redis, "--network", scope, "--network-alias", "redis",
               "--memory", "128m", "redis:7.4.2-alpine", "redis-server", "--appendonly", "yes",
               "--appendfsync", "always")
        until("Redis Streams accepts connections",
              lambda: docker("exec", redis, "redis-cli", "PING").stdout.strip() == "PONG")
        save("incremental", [("events", "changes", False)], 19224)
        start("incremental", incremental)
        until("only a schema event is emitted for previously existing rows",
              lambda: [event["kind"] for event in events()] == ["SCHEMA"])
        cut_query = "SELECT position_hash FROM sync_log.rm_subscription_start WHERE pipeline_id='incremental'"
        original_cut = target(cut_query)
        assert len(original_cut) == 64
        source("INSERT INTO sales.items VALUES(4)")
        until("only the post-start change and its transaction boundaries reach Redis",
              lambda: [event["kind"] for event in events()] == ["SCHEMA", "BEGIN", "ROW", "COMMIT"]
              and subscriptions("incremental") == "events|RUNNING|1")
        assert events()[2]["change"]["after"][0]["value"] == "4"
        docker("stop", "--time", "20", incremental)
        docker("rm", incremental)
        docker("stop", "--time", "10", redis)
        source("INSERT INTO sales.items VALUES(5)")
        until("sibling SQL pipeline continues during the Redis outage",
              lambda: rows("stream_copy") == "1,2,3,4,5")
        start("incremental", incremental)
        docker("start", redis)
        until("the original incremental boundary and receipt survive Worker and Redis restart",
              lambda: subscriptions("incremental") == "events|RUNNING|2" and len(events()) == 7)
        assert target(cut_query) == original_cut
        assert [event["change"]["after"][0]["value"] for event in events() if event["kind"] == "ROW"] == ["4", "5"]
        assert not target("SELECT 1 FROM sync_log.rm_snapshot_ack WHERE pipeline_id='incremental'")
        until("no snapshot payload is retained for changes-only targets",
              lambda: target("SELECT snapshot_bytes FROM sync_log.rm_job WHERE pipeline_id='incremental'") == "0")
        docker("stop", "--time", "20", incremental)

    def verify_database_incremental():
        source("""CREATE DATABASE baseline_sales;
            CREATE TABLE baseline_sales.alpha(id INT PRIMARY KEY,note VARCHAR(64));
            CREATE TABLE baseline_sales.orders(tenant INT,id INT,payload JSON,PRIMARY KEY(tenant,id));
            INSERT INTO baseline_sales.alpha VALUES(1,'original');
            INSERT INTO baseline_sales.orders VALUES(7,1,'{"n":18446744073709551615,"flag":true}'),(7,2,NULL)""")
        target("""CREATE SCHEMA baseline_existing; CREATE SCHEMA baseline_history;
            CREATE TABLE baseline_existing.alpha(id BIGINT PRIMARY KEY,note VARCHAR(64));
            INSERT INTO baseline_existing.alpha VALUES(1,'original')""")
        unchanged = target("SELECT xmin::text FROM baseline_existing.alpha WHERE id=1")
        save("baseline", [("existing", "baseline_existing", "INCREMENTAL_ONLY"),
                          ("stream", "baseline_other", False)], 19225, database="baseline_sales")
        start("baseline", database_incremental)
        failure = "FROM sync_log.rm_subscription WHERE pipeline_id='baseline' AND subscription_id='existing'"
        until("a missing target table pauses verification and is left for the operator to provision", lambda: target(
            "SELECT run_state||'|'||error_code " + failure) == "PAUSED|TARGET_BASELINE_TABLE_MISSING"
            and target("SELECT to_regclass('baseline_history.received') IS NULL") == "t")
        target("""CREATE TABLE baseline_history.received(tenant BIGINT,id BIGINT,payload JSONB,PRIMARY KEY(tenant,id));
            INSERT INTO baseline_history.received VALUES(7,1,'{"n":1,"flag":true}'),(7,2,NULL)""")
        command("baseline", "resume", "existing", target("SELECT error_generation " + failure))
        until("a same-row-count mismatch pauses only the existing database target", lambda: target(
            "SELECT run_state||'|'||error_code " + failure) == "PAUSED|TARGET_BASELINE_ROW_MISMATCH"
            and target("SELECT count(*) FROM baseline_other.orders") == "2")
        assert target("SELECT count(*) FROM sync_meta.rm_sink_table WHERE pipeline_id='baseline' AND subscription_id='existing'") == "0"
        assert target("SELECT to_regclass('baseline_existing._rivomesh_owner') IS NULL") == "t"
        assert target("SELECT count(*) FROM sync_log.rm_snapshot_ack WHERE pipeline_id='baseline' AND subscription_id='existing'") == "0"
        assert int(target("SELECT snapshot_bytes FROM sync_log.rm_job WHERE pipeline_id='baseline'")) > 0
        source("""START TRANSACTION; INSERT INTO baseline_sales.alpha VALUES(2,'pending');
            UPDATE baseline_sales.orders SET payload='{"n":2}' WHERE tenant=7 AND id=1;
            DELETE FROM baseline_sales.orders WHERE tenant=7 AND id=2; COMMIT""")
        until("the sibling receives the pending transaction while baseline data stays untouched",
              lambda: subscriptions("baseline") == "existing|PAUSED|0\nstream|RUNNING|1"
              and target("SELECT count(*) FROM baseline_existing.alpha") == "1")
        target("UPDATE baseline_history.received SET payload='{\"flag\":true,\"n\":18446744073709551615}' WHERE tenant=7 AND id=1")
        command("baseline", "resume", "existing", target("SELECT error_generation " + failure))
        until("correcting the original baseline releases the retained transaction without copying business data",
              lambda: subscriptions("baseline") == "existing|RUNNING|1\nstream|RUNNING|1"
              and target("SELECT payload->>'n' FROM baseline_history.received") == "2"
              and target("SELECT string_agg(id::text,',' ORDER BY id) FROM baseline_existing.alpha") == "1,2")
        assert target("SELECT xmin::text FROM baseline_existing.alpha WHERE id=1") == unchanged
        assert target("SELECT to_regclass('baseline_existing.orders') IS NULL") == "t"
        receipts = "SELECT string_agg(snapshot_id,',' ORDER BY table_id) FROM sync_meta.rm_sink_table " \
                   "WHERE pipeline_id='baseline' AND subscription_id='existing' AND snapshot_state='COMPLETE'"
        original = target(receipts)
        assert len(original.split(",")) == 2
        until("snapshot payload is reclaimed only after both targets record their baselines",
              lambda: target("SELECT snapshot_bytes FROM sync_log.rm_job WHERE pipeline_id='baseline'") == "0")
        docker("stop", "--time", "20", database_incremental)
        docker("rm", database_incremental)
        source("INSERT INTO baseline_sales.alpha VALUES(3,'after-stop')")
        start("baseline", database_incremental)
        until("restart uses the persisted baseline with reclaimed chunks and unchanged snapshot IDs",
              lambda: subscriptions("baseline") == "existing|RUNNING|2\nstream|RUNNING|2"
              and target(receipts) == original and target("SELECT count(*) FROM baseline_existing.alpha") == "3")
        docker("stop", "--time", "20", database_incremental)

    def verify_local_database_incremental():
        source("CREATE DATABASE local_sales; CREATE TABLE local_sales.items(id INT PRIMARY KEY); "
               "INSERT INTO local_sales.items VALUES(1)")
        target("CREATE SCHEMA local_copy; CREATE TABLE local_copy.items(id BIGINT PRIMARY KEY); "
               "INSERT INTO local_copy.items VALUES(1)")
        previous_row_version = target("SELECT xmin::text FROM local_copy.items")
        save("baseline-local", [("existing", "local_copy", "INCREMENTAL_ONLY")], 19226, database="local_sales")
        config = fixture / "baseline-local.json"
        document = json.loads(config.read_text())
        document["targets"][0].pop("tableRoutes")
        document["journal"] = dict(mode="LOCAL", path="/journal/data")
        config.write_text(json.dumps(document))
        docker("volume", "create", local_journal)
        start("baseline-local", local_incremental, volume=local_journal)
        snapshot_query = "SELECT snapshot_id FROM sync_meta.rm_sink_table WHERE pipeline_id='baseline-local' AND snapshot_state='COMPLETE'"
        until("the preloaded PostgreSQL baseline is ready with the embedded H2 journal", lambda: bool(target(snapshot_query)))
        snapshot_id = target(snapshot_query)
        docker("stop", "--time", "20", local_incremental)
        docker("rm", local_incremental)
        source("INSERT INTO local_sales.items VALUES(2)")
        start("baseline-local", local_incremental, volume=local_journal)
        until("the original H2 volume resumes CDC on the preloaded table without a fresh baseline",
              lambda: target("SELECT stream_seq FROM sync_meta.rm_sink_job WHERE pipeline_id='baseline-local'") == "1"
              and target(snapshot_query) == snapshot_id and rows("local_copy") == "1,2")
        assert target("SELECT xmin::text FROM local_copy.items WHERE id=1") == previous_row_version
        assert not target("SELECT 1 FROM sync_log.rm_job WHERE pipeline_id='baseline-local'")
        docker("stop", "--time", "20", local_incremental)

    def verify_postgres_database_incremental():
        def pg_source(sql):
            return docker("exec", postgres_source, "psql", "-U", "postgres", "-d", "capture_db", "-XqAt",
                          "-v", "ON_ERROR_STOP=1", "-c", sql).stdout.strip()

        docker("run", "-d", "--name", postgres_source, "--network", scope, "--network-alias", "pg-source",
               "--memory", "512m", "-e", "POSTGRES_PASSWORD=" + password, "-e", "POSTGRES_DB=capture_db",
               "postgres:17.12", "-c", "wal_level=logical", "-c", "max_replication_slots=8")
        until("the PostgreSQL source accepts logical replication connections", lambda: pg_source("SHOW wal_level") == "logical")
        pg_source("""CREATE SCHEMA sales; CREATE TABLE sales.items(id BIGINT PRIMARY KEY,payload JSONB);
            ALTER TABLE sales.items REPLICA IDENTITY FULL;
            INSERT INTO sales.items VALUES(1,'{"amount":12345678901234567890}');
            CREATE PUBLICATION rm_baseline FOR TABLE sales.items""")
        target("""CREATE SCHEMA replica_baseline; CREATE TABLE replica_baseline.items(id BIGINT PRIMARY KEY,payload JSONB);
            INSERT INTO replica_baseline.items VALUES(1,'{"amount":12345678901234567890}')""")
        version = target("SELECT xmin::text FROM replica_baseline.items")
        save("baseline-pg", [("existing", "replica_baseline", "INCREMENTAL_ONLY")], 19227)
        config = fixture / "baseline-pg.json"
        document = json.loads(config.read_text())
        document["targets"][0].pop("tableRoutes")
        document["source"] = dict(type="POSTGRESQL", clusterId="postgres-fixture", topology="SINGLE", database="capture_db",
            expectedVersion="17", username="postgres", password=password,
            postgresql=dict(url="jdbc:postgresql://pg-source:5432/capture_db", publication="rm_baseline", slotPrefix="rm_baseline"))
        config.write_text(json.dumps(document))
        start("baseline-pg", postgres_incremental)
        snapshot_query = "SELECT snapshot_id FROM sync_meta.rm_sink_table WHERE pipeline_id='baseline-pg' AND snapshot_state='COMPLETE'"
        until("PostgreSQL pgoutput verifies the existing target against its own source snapshot", lambda: bool(target(snapshot_query)))
        original_snapshot = target(snapshot_query)
        original_slot = pg_source("SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")
        assert original_slot and target("SELECT xmin::text FROM replica_baseline.items") == version
        docker("stop", "--time", "20", postgres_incremental)
        docker("rm", postgres_incremental)
        pg_source("INSERT INTO sales.items VALUES(2,'{\"amount\":42}')")
        start("baseline-pg", postgres_incremental)
        until("the original PostgreSQL slot replays outage changes to the existing target", lambda:
              subscriptions("baseline-pg") == "existing|RUNNING|1" and rows("replica_baseline") == "1,2"
              and target(snapshot_query) == original_snapshot)
        assert pg_source("SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary") == original_slot
        assert target("SELECT xmin::text FROM replica_baseline.items WHERE id=1") == version
        docker("stop", "--time", "20", postgres_incremental)

    def verify_mysql_database_incremental():
        docker("run", "-d", "--name", mysql_destination, "--network", scope, "--network-alias", "mysql-sink",
               "--memory", "768m", "--tmpfs", "/var/lib/mysql:rw,size=512m", "-e", "MYSQL_ROOT_PASSWORD=" + password,
               "-e", "MYSQL_ROOT_HOST=%", "mysql:8.4.13", "--innodb-buffer-pool-size=64M")
        mysql_client = ["docker", "exec", "-i", mysql_destination, "sh", "-ec",
                        'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -NB --unbuffered "$@"', "mysql"]

        def replica(sql, allow_failure=False):
            return docker(*mysql_client[1:], "-e", sql, allow_failure=allow_failure)

        def destination(sql):
            return replica(sql).stdout.strip()

        until("independent MySQL 8.4.13 InnoDB destination is available",
              lambda: destination("SELECT @@version") == "8.4.13")
        source("""CREATE DATABASE mysql_baseline;
            CREATE TABLE mysql_baseline.alpha(id BIGINT PRIMARY KEY,note VARCHAR(32));
            CREATE TABLE mysql_baseline.orders(id BIGINT PRIMARY KEY,payload JSON);
            INSERT INTO mysql_baseline.alpha VALUES(1,'original');
            INSERT INTO mysql_baseline.orders VALUES(1,JSON_OBJECT('n',18446744073709551615))""")
        destination("""CREATE DATABASE existing_copy; CREATE DATABASE existing_history;
            CREATE TABLE existing_copy.alpha(id BIGINT PRIMARY KEY,note VARCHAR(32));
            INSERT INTO existing_copy.alpha VALUES(1,'original');
            CREATE TABLE existing_history.received(id BIGINT PRIMARY KEY,payload JSON);
            INSERT INTO existing_history.received VALUES(1,JSON_OBJECT('n',1))""")
        task = "mysql_existing"
        save(task, [("existing", "existing_copy", "INCREMENTAL_ONLY"), ("stream", "mysql_baseline_copy", False)],
             19241, database="mysql_baseline")
        path = fixture / (task + ".json")
        definition = json.loads(path.read_text())
        existing = definition['targets'][0]
        existing.update(product="MYSQL", url="jdbc:mysql://mysql-sink:3306/?sslMode=DISABLED&allowPublicKeyRetrieval=true", username="root")
        existing['tableRoutes'][0]['targetNamespace'] = "existing_history"
        path.write_text(json.dumps(definition))
        start(task, mysql_incremental)
        subscription = "FROM sync_log.rm_subscription WHERE pipeline_id='mysql_existing' AND subscription_id='existing'"
        sink_tables = "FROM sync_meta.rm_sink_table WHERE pipeline_id='mysql_existing' AND subscription_id='existing'"
        until("same-row-count MySQL mismatch pauses only the preloaded target",
              lambda: target("SELECT run_state||'|'||error_code " + subscription) == "PAUSED|TARGET_BASELINE_ROW_MISMATCH"
                      and target("SELECT COUNT(*) FROM mysql_baseline_copy.orders") == "1")
        assert destination("SELECT COUNT(*) " + sink_tables) == "0"
        assert destination("SELECT COUNT(*) FROM existing_copy._rivomesh_owner") == "0"
        assert destination("SELECT JSON_EXTRACT(payload,'$.n') FROM existing_history.received") == "1"
        source("UPDATE mysql_baseline.alpha SET note='queued' WHERE id=1; INSERT INTO mysql_baseline.orders VALUES(2,JSON_OBJECT('n',2))")
        until("PostgreSQL sibling delivers while MySQL awaits baseline repair",
              lambda: subscriptions(task) == "existing|PAUSED|0\nstream|RUNNING|2")
        destination("UPDATE existing_history.received SET payload=JSON_OBJECT('n',18446744073709551615) WHERE id=1")

        with subprocess.Popen(mysql_client, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL, text=True) as owner:
            owner.stdin.write("BEGIN; INSERT INTO existing_history._rivomesh_owner VALUES('received','other','other','other');\n")
            owner.stdin.flush()
            try:
                until("fixture holds the second destination's ownership record", lambda: destination(
                    "SELECT COUNT(*)>0 FROM performance_schema.data_locks WHERE OBJECT_SCHEMA='existing_history'"
                    " AND OBJECT_NAME='_rivomesh_owner' AND LOCK_TYPE='TABLE' AND LOCK_MODE='IX'") == "1")
                command(task, "resume", "existing", target("SELECT error_generation " + subscription))
                until("baseline holds the primary-key gap through receipt preparation", lambda: destination(
                    "SELECT COUNT(*)>0 FROM performance_schema.data_locks WHERE OBJECT_SCHEMA='existing_history'"
                    " AND OBJECT_NAME='received' AND INDEX_NAME='PRIMARY' AND LOCK_DATA='supremum pseudo-record'") == "1")
                outside_write = replica("SET SESSION innodb_lock_wait_timeout=1; INSERT INTO existing_history.received VALUES(99,NULL)",
                                        allow_failure=True)
                assert outside_write.returncode and "1205" in outside_write.stderr
            finally:
                owner.stdin.write("ROLLBACK;\n")
                owner.stdin.close()
                owner.wait(timeout=15)

        until("MySQL claims both verified tables and applies only queued changes",
              lambda: subscriptions(task) == "existing|RUNNING|2\nstream|RUNNING|2"
                      and destination("SELECT note FROM existing_copy.alpha") == "queued"
                      and destination("SELECT id FROM existing_history.received ORDER BY id") == "1\n2")
        snapshots = destination("SELECT snapshot_id " + sink_tables + " ORDER BY table_id")
        assert len(snapshots.splitlines()) == 2
        docker("kill", mysql_incremental)
        docker("rm", mysql_incremental)
        source("DELETE FROM mysql_baseline.orders WHERE id=1")
        start(task, mysql_incremental)
        until("recreated Worker keeps both snapshot IDs and replays the original stream",
              lambda: subscriptions(task) == "existing|RUNNING|3\nstream|RUNNING|3"
                      and destination("SELECT id FROM existing_history.received") == "2")
        assert destination("SELECT snapshot_id " + sink_tables + " ORDER BY table_id") == snapshots
        assert destination("SELECT stream_seq FROM sync_meta.rm_sink_job WHERE pipeline_id='mysql_existing'") == "3"

    def start_console():
        tasks = fixture / "tasks"
        tasks.mkdir()
        save("managed", [("managed-batch", "managed_copy", True)], 19223, directory=tasks)
        platform = dict(bind="0.0.0.0", port=8080, authToken=password, tasksDirectory="/fixture/tasks",
                        dataDirectory="/fixture/state", autoStart=True, workerHeapMiB=128, pollMillis=200,
                        sessions=dict(secureCookie=False))
        platform_file = fixture / "platform.json"
        platform_file.write_text(json.dumps(platform))
        platform_file.chmod(0o600)
        docker("run", "-d", "--name", console, "--network", scope, "--memory", "900m",
               "--cpus", "2", "--user", "0", "-p", "127.0.0.1::8080", "-v", scratch + ":/fixture",
               args.image, "serve", "/fixture/platform.json")
        published = docker("port", console, "8080/tcp").stdout.strip()
        return "http://" + published

    def console_task(origin):
        client = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        request = urllib.request.Request(origin + "/api/session", method="POST",
                                         headers={"Authorization": "Bearer " + password, "Origin": origin})
        try:
            with client.open(request, timeout=3):
                pass
            with client.open(origin + "/api/tasks/managed", timeout=3) as response:
                return json.load(response)
        except (OSError, ValueError) as failure:
            raise RuntimeError(str(failure).replace(password, "[redacted]")) from failure

    def completed_console_task(origin):
        task = console_task(origin)
        return task.get("statusAvailable") and task.get("workerState") == "SNAPSHOT_DONE" \
            and task["status"].get("phase") == "SNAPSHOT_DONE"

    try:
        docker("network", "create", scope)
        docker("run", "-d", "--name", mysql, "--network", scope, "--network-alias", "source",
               "--memory", "768m", "-e", "MYSQL_ROOT_PASSWORD=" + password, "-e", "MYSQL_ROOT_HOST=%", "mysql:8.4.13",
               "--server-id=111", "--log-bin=mysql-bin", "--binlog-format=ROW", "--binlog-row-image=FULL",
               "--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--binlog-transaction-compression=OFF")
        docker("run", "-d", "--name", pg, "--network", scope, "--network-alias", "sink",
               "--memory", "384m", "-e", "POSTGRES_PASSWORD=" + password, "-e", "POSTGRES_DB=test", "postgres:17.12")
        until("MySQL 8.4.13 accepts connections", lambda: source("SELECT @@version") == "8.4.13")
        until("PostgreSQL accepts connections", lambda: target("SELECT 1") == "1")
        source("CREATE DATABASE sales; CREATE TABLE sales.items(id INT PRIMARY KEY); INSERT INTO sales.items VALUES(1)")
        if args.mysql_historical:
            verify_mysql_history()
            raise SystemExit(0)
        if args.mysql_database_incremental:
            verify_mysql_database_incremental()
            raise SystemExit(0)
        save("mixed", [("snapshot", "snapshot_copy", True), ("stream", "stream_copy", False)], 19221)
        start("mixed", mixed)
        until("both targets receive the same initial snapshot",
              lambda: rows("snapshot_copy") == rows("stream_copy") == "1"
              and subscriptions("mixed") == "snapshot|SNAPSHOT_DONE|0\nstream|RUNNING|0")
        source("INSERT INTO sales.items VALUES(2)")
        until("the stream advances and reclaims history without writing to the completed target",
              lambda: rows("snapshot_copy") == "1" and rows("stream_copy") == "1,2"
              and subscriptions("mixed") == "snapshot|SNAPSHOT_DONE|0\nstream|RUNNING|1"
              and target("SELECT count(*) FROM sync_log.rm_log WHERE pipeline_id='mixed'") == "0")
        docker("stop", "--time", "20", mixed)
        docker("rm", mixed)
        source("INSERT INTO sales.items VALUES(3)")
        start("mixed", mixed)
        until("mixed task restarts at the original stream receipt and leaves the snapshot intact",
              lambda: rows("snapshot_copy") == "1" and rows("stream_copy") == "1,2,3"
              and subscriptions("mixed") == "snapshot|SNAPSHOT_DONE|0\nstream|RUNNING|2")
        save("snapshot", [("batch", "batch_copy", True)], 19222)
        start("snapshot", snapshot)
        wait_success(snapshot)
        assert rows("batch_copy") == "1,2,3" and subscriptions("snapshot") == "batch|SNAPSHOT_DONE|0"
        assert target("SELECT next_seq,captured IS NULL,snapshot_bytes FROM sync_log.rm_job WHERE pipeline_id='snapshot'") == "1|t|0"
        print("PASS snapshot-only task releases its payload and exits without opening CDC", flush=True)
        docker("rm", snapshot)
        origin = start_console()
        until("console recognizes the stopped snapshot Worker as completed",
              lambda: completed_console_task(origin) and rows("managed_copy") == "1,2,3")
        epoch = target("SELECT epoch FROM sync_log.rm_job WHERE pipeline_id='managed'")
        if args.incremental:
            verify_incremental()
        docker("stop", "--time", "20", mixed)
        if args.database_incremental:
            verify_database_incremental()
        if args.local_database_incremental:
            verify_local_database_incremental()
        if args.postgres_database_incremental:
            verify_postgres_database_incremental()
        docker("stop", "--time", "20", mysql)
        start("snapshot", snapshot)
        wait_success(snapshot)
        assert rows("batch_copy") == "1,2,3" and subscriptions("snapshot") == "batch|SNAPSHOT_DONE|0"
        print("PASS completed snapshot-only task starts and exits cleanly while the source is offline", flush=True)
        docker("restart", "--time", "15", console)
        origin = "http://" + docker("port", console, "8080/tcp").stdout.strip()
        until("restarted console restores the completed task without relaunching its Worker",
              lambda: completed_console_task(origin) and
              target("SELECT epoch FROM sync_log.rm_job WHERE pipeline_id='managed'") == epoch)
    finally:
        for name in (mixed, snapshot, console, incremental, database_incremental, local_incremental,
                     postgres_incremental, postgres_source, mysql_incremental, mysql_destination,
                     redis, mysql, pg, *historical_workers.values()):
            docker("rm", "-fv", name, allow_failure=True)
        if args.local_database_incremental:
            docker("volume", "rm", local_journal, allow_failure=True)
        docker("network", "rm", scope, allow_failure=True)
