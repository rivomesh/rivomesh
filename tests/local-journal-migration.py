#!/usr/bin/env python3
"""Exercise offline journal migration on native MySQL to PostgreSQL."""

import argparse
import hashlib
import json
import os
import re
from pathlib import Path
import secrets
import shlex
import subprocess
import tempfile
import time
import uuid

import clickhouse_keeper_fixture
from analytical_layout_rebuild import verify_rebuild

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--image", required=True, help="RivoMesh image with /app/rivomesh.jar")
parser.add_argument("--legacy-image", help="Seed the original journal with an image that creates rm3_ objects")
parser.add_argument("--external-defaults", action="store_true",
                    help="Verify implicit namespaces and an existing external journal")
parser.add_argument("--clickhouse-keeper", action="store_true", help="Run the ClickHouse receipt migration with three data and Keeper replicas")
parser.add_argument("--analytical-fresh-only", action="store_true",
                    help="Verify fresh analytical physical names without seeding a legacy artifact")
parser.add_argument("--analytical-rebuild", action="store_true",
                    help="Rebuild a legacy analytical target in separate namespaces and verify restart")
parser.add_argument("--clickhouse-changes-only", action="store_true",
                    help="Verify a new ClickHouse materialization from a durable CDC cut")
parser.add_argument("--test-artifact", type=Path, help="Mount this packaged artifact into the test Worker")
external = parser.add_mutually_exclusive_group()
external.add_argument("--external-postgres", action="store_true", help="Migrate an external PostgreSQL journal in place")
external.add_argument("--external-gauss", action="store_true", help="Migrate an external openGauss journal in place")
external.add_argument("--external-mysql", action="store_true", help="Migrate a dedicated external MySQL journal in place")
external.add_argument("--postgres-target-rename", action="store_true", help="Migrate a PostgreSQL target with a current journal")
external.add_argument("--postgres-ownership-rename", action="store_true", help="Migrate a business schema shared by two PostgreSQL targets")
external.add_argument("--mysql-target-rename", action="store_true", help="Migrate the receipt and ownership tables of a MySQL target")
external.add_argument("--clickhouse-receipt-rename", action="store_true", help="Migrate an Atomic ClickHouse receipt table")
external.add_argument("--doris-receipt-rename", action="store_true", help="Migrate a Doris receipt table in place")
external.add_argument("--hive-receipt-rename", action="store_true", help="Migrate a Hive ACID receipt table in place")
parser.add_argument("--gauss-developer-image", help="Use an existing Huawei Developer Edition image for --external-gauss")
gauss_rehearsal = parser.add_mutually_exclusive_group()
gauss_rehearsal.add_argument("--gauss-bootstrap-only", action="store_true",
                    help="Verify a fresh Developer Edition journal and restart without a legacy binary")
gauss_rehearsal.add_argument("--gauss-model-legacy", action="store_true",
                    help="Rehearse a legacy layout created from a closed Developer Edition journal")
parser.add_argument("--mysql-journal-version", default="8.4.13", help="MySQL image tag for the external journal")
parser.add_argument("--mysql-target-version", default="8.4.13", help="MySQL image tag for the target migration")
parser.add_argument("--mysql-target-journal", action="store_true", help="Use an external journal on the same MySQL server as the target")
parser.add_argument("--assigned-writer", action="store_true", help="Enroll a standalone writer on the external journal")
parser.add_argument("--shared-schema", action="store_true", help="Migrate a schema shared by two tasks")
parser.add_argument("--shared-ownership", action="store_true", help="Share a MySQL business database across different receipt databases")
parser.add_argument("--same-task-targets", action="store_true", help="Share a target schema between two subscriptions of one task")
args = parser.parse_args()
analytical_receipt = args.clickhouse_receipt_rename or args.doris_receipt_rename or args.hive_receipt_rename
if args.clickhouse_keeper and not args.clickhouse_receipt_rename:
    parser.error("--clickhouse-keeper requires --clickhouse-receipt-rename")
if (args.external_postgres or args.external_gauss or args.external_mysql or args.postgres_target_rename
        or args.postgres_ownership_rename or args.mysql_target_rename or analytical_receipt) and not (
            args.legacy_image or args.gauss_bootstrap_only or args.gauss_model_legacy or args.external_defaults
            or args.analytical_fresh_only or args.clickhouse_changes_only):
    parser.error("External migration requires --legacy-image")
if args.analytical_fresh_only and (not analytical_receipt or args.legacy_image):
    parser.error("--analytical-fresh-only requires one analytical engine and the current image")
if args.analytical_rebuild and (not analytical_receipt or not args.legacy_image):
    parser.error("--analytical-rebuild requires one analytical engine and --legacy-image")
if args.analytical_rebuild and args.clickhouse_keeper:
    parser.error("--analytical-rebuild is scoped to standalone Atomic ClickHouse, Doris or Hive")
if args.clickhouse_changes_only and (not args.clickhouse_receipt_rename or args.clickhouse_keeper
        or args.legacy_image or args.analytical_rebuild or args.analytical_fresh_only):
    parser.error("--clickhouse-changes-only requires the standalone ClickHouse fixture and a current Worker")
if args.test_artifact and not args.clickhouse_changes_only:
    parser.error("--test-artifact requires --clickhouse-changes-only")
if args.external_defaults and (not (args.external_postgres or args.external_mysql or args.external_gauss)
        or args.legacy_image or args.shared_schema or args.assigned_writer or args.gauss_model_legacy or args.gauss_bootstrap_only):
    parser.error("--external-defaults requires one external journal and the current image")
if args.assigned_writer and not args.external_postgres:
    parser.error("--assigned-writer requires --external-postgres")
if args.gauss_developer_image and not args.external_gauss:
    parser.error("--gauss-developer-image requires --external-gauss")
if args.gauss_bootstrap_only and (not args.gauss_developer_image or args.shared_schema or args.legacy_image):
    parser.error("--gauss-bootstrap-only requires --gauss-developer-image with one current Worker")
if args.gauss_model_legacy and (not args.gauss_developer_image or args.legacy_image):
    parser.error("--gauss-model-legacy uses the current image with --gauss-developer-image")
if args.shared_schema and not (args.external_postgres or args.external_gauss or args.external_mysql
                              or args.postgres_target_rename or args.mysql_target_rename):
    parser.error("--shared-schema requires an external migration profile")
if args.shared_ownership and not (args.mysql_target_rename and args.shared_schema):
    parser.error("--shared-ownership requires --mysql-target-rename and --shared-schema")
if args.same_task_targets and not (args.shared_schema and args.postgres_target_rename):
    parser.error("--same-task-targets requires --shared-schema and --postgres-target-rename")
if args.mysql_target_journal and not args.mysql_target_rename:
    parser.error("--mysql-target-journal requires --mysql-target-rename")
shared_target = args.postgres_target_rename and args.shared_schema
shared_mysql_target = args.mysql_target_rename and args.shared_schema
image = args.image
tag = "rivomesh-local-copy-" + uuid.uuid4().hex[:8]
password = secrets.token_hex(15)
gauss_password = "Rivo_Aa1!" + secrets.token_hex(10)
mysql, pg, gauss, old, new = [tag + suffix for suffix in ("-mysql", "-pg", "-gauss", "-old", "-new")]
mysql_journal = tag + "-mysql-journal"
mysql_sink = tag + "-mysql-target"
clickhouse = tag + "-clickhouse"
doris = tag + "-doris"
hive = tag + "-hive"
hive_meta, hive_data = hive + "-metadata", hive + "-warehouse"
peer_old, peer_new = tag + "-peer-old", tag + "-peer-new"

def redact(detail):
    return detail.replace(password, "[redacted]").replace(gauss_password, "[redacted]")

def docker(*args, allowed=False, timeout=60):
    completed = subprocess.run(["docker", *map(str,args)], capture_output=True, text=True, timeout=timeout)
    if completed.returncode and not allowed:
        raise RuntimeError(redact(completed.stderr))
    return completed if allowed else completed.stdout.strip()

def until(description, condition, timeout=150):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = condition()
            if result:
                print("PASS", description, flush=True)
                return result
        except (RuntimeError, subprocess.TimeoutExpired):
            pass
        time.sleep(1)
    raise AssertionError(description)

def source(statement):
    return mysql_query(mysql, statement)

def mysql_query(container, statement):
    return docker("exec","-e","MYSQL_PWD="+password,container,"mysql","-h127.0.0.1","-uroot","-Nse",statement)

def target(statement):
    return docker("exec",pg,"psql","-U","postgres","-d","test","-At","-v","ON_ERROR_STOP=1","-c",statement)

def journal_sql(statement, database="sync_test"):
    if args.gauss_developer_image:
        return docker("exec", gauss, "runuser", "-u", "omm", "--", "/opt/gauss/bin/gsql",
                      "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-d", database, "-c", statement)
    if args.external_gauss:
        return docker("exec", gauss, "su", "-", "omm", "-c",
                      "gsql -X -q -A -t -v ON_ERROR_STOP=1 -d sync_test -c " + shlex.quote(statement))
    return target(statement)

def rows(schema="replica", table="items"):
    return target(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {schema}.{table}")

def receipt(schema="sync_meta", subscription=None):
    prefix = "rm_sink_" if target(f"SELECT to_regclass('{schema}.rm_sink_job') IS NOT NULL") == "t" else "rm3_sink_"
    scope = f" WHERE pipeline_id='{subscription[0]}' AND subscription_id='{subscription[1]}'" if subscription else ""
    generation, sequence = target(f"SELECT generation,stream_seq FROM {schema}.{prefix}job" + scope).split("|")
    return (generation,int(sequence))

def prepare_target(invoke, filename, schema):
    if target(f"SELECT to_regclass('{schema}.rm3_sink_job') IS NOT NULL") == "t":
        migrated = invoke("migrate-postgres-target", f"/fixture/{filename}.json", "pg", "--confirm-offline")
        assert migrated.returncode == 0, redact(migrated.stderr)
    prepare_ownership(invoke, filename, "peer_copy" if schema == "peer_meta" else "replica")

def prepare_ownership(invoke, filename, schema, target_id="pg"):
    if target(f"SELECT to_regclass('{schema}._rivomesh_owner_v3') IS NOT NULL") == "t":
        migrated = invoke("migrate-postgres-ownership", f"/fixture/{filename}.json", target_id, schema, "--confirm-offline")
        assert migrated.returncode == 0, redact(migrated.stderr)

def mysql_target_migration(invoke, launch_candidate):
    def sql(statement):
        return mysql_query(mysql_sink, statement)

    def migrate(*extra):
        return invoke("migrate-mysql-target", "/fixture/original.json", "mysql", "--confirm-offline", *extra)

    def receipt_at(prefix):
        return sql(f"SELECT generation,stream_seq FROM sync_meta.{prefix}job").split("\t")

    def lease_ended():
        if args.mysql_target_journal:
            return sql("SELECT COUNT(*) FROM sync_log.rm_job WHERE owner IS NOT NULL"
                       " AND lease_until > UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000") == "0"
        return target("SELECT COUNT(*) FROM sync_log.rm_job WHERE owner IS NOT NULL"
                      " AND lease_until > EXTRACT(EPOCH FROM clock_timestamp())*1000") == "0"

    def exists(schema, table):
        return sql(f"SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA='{schema}'"
                   f" AND TABLE_NAME='{table}'") == "1"

    until("legacy MySQL target completes its snapshot", lambda: sql("SELECT COUNT(*) FROM replica.items") == "1")
    source("INSERT INTO sales.items VALUES(2,'before-target-migration')")
    until("legacy MySQL target records the first transaction", lambda: receipt_at("rm3_sink_")[1] == "1")
    before = receipt_at("rm3_sink_")
    old_ownership = sql("SELECT * FROM replica._rivomesh_owner_v3")
    active = migrate()
    assert active.returncode and "MYSQL_TARGET_MIGRATION_STOP_WORKER_REQUIRED" in active.stderr, redact(active.stderr)
    docker("stop", "--time", "20", old)
    until("legacy journal lease expires", lease_ended, 20)
    sql("CREATE DATABASE observer; CREATE VIEW observer.position AS SELECT stream_seq FROM sync_meta.rm3_sink_job")
    blocked = migrate()
    assert blocked.returncode and "MYSQL_TARGET_MIGRATION_DEPENDENT_VIEW" in blocked.stderr, redact(blocked.stderr)
    sql("DROP DATABASE observer")
    sql("CREATE TABLE replica._rivomesh_owner LIKE replica._rivomesh_owner_v3")
    blocked = migrate()
    assert blocked.returncode and "MYSQL_TARGET_MIGRATION_NAME_COLLISION" in blocked.stderr, redact(blocked.stderr)
    assert exists("sync_meta", "rm3_sink_job") and not exists("sync_meta", "rm_sink_job")
    sql("DROP TABLE replica._rivomesh_owner")
    sql("INSERT INTO replica._rivomesh_owner_v3 VALUES('peer-table','peer-task','peer-sink','peer-generation')")
    blocked = migrate()
    assert blocked.returncode and "MYSQL_TARGET_MIGRATION_SHARED_SCOPE" in blocked.stderr, redact(blocked.stderr)
    sql("DELETE FROM replica._rivomesh_owner_v3 WHERE table_name='peer-table'")
    print("PASS MySQL target prevents partial migration with blocked receipts or ownership", flush=True)

    migrated = migrate()
    assert migrated.returncode == 0, redact(migrated.stderr)
    result = json.loads(migrated.stdout)
    assert result["generation"] == before[0] and result["acknowledged"] == int(before[1])
    assert result["objects"] == 3 and result["affectedSubscriptions"] == 1 and receipt_at("rm_sink_") == before
    assert not exists("sync_meta", "rm3_sink_job") and not exists("replica", "_rivomesh_owner_v3")
    assert sql("SELECT * FROM replica._rivomesh_owner") == old_ownership
    rolled_back = migrate("--rollback", result["checkpointSha256"])
    assert rolled_back.returncode == 0, redact(rolled_back.stderr)
    assert receipt_at("rm3_sink_") == before and not exists("replica", "_rivomesh_owner")
    repeated = migrate()
    assert repeated.returncode == 0 and json.loads(repeated.stdout) == result, redact(repeated.stderr)
    source("INSERT INTO sales.items VALUES(3,'during-target-cutover')")
    launch_candidate()
    until("MySQL target resumes from the original generation and position",
          lambda: sql("SELECT GROUP_CONCAT(id ORDER BY id) FROM replica.items") == "1,2,3"
          and receipt_at("rm_sink_") == [before[0], "2"])
    docker("stop", "--time", "20", new)
    until("candidate journal lease expires", lease_ended, 20)
    rejected = migrate("--rollback", result["checkpointSha256"])
    assert rejected.returncode and "MYSQL_TARGET_MIGRATION_CHECKPOINT_CHANGED" in rejected.stderr, redact(rejected.stderr)
    assert sql("SELECT * FROM replica._rivomesh_owner") == old_ownership
    print("PASS MySQL receipt and ownership rename, rollback and uninterrupted sequence", flush=True)

def mysql_shared_target_migration(invoke, launch_legacy_peer, launch_candidate, launch_peer):
    peer_metadata = "peer_meta" if args.shared_ownership else "sync_meta"
    peer_relation = "replica.invoices" if args.shared_ownership else "peer_copy.items"

    def sql(statement):
        return mysql_query(mysql_sink, statement)

    def receipt_at(prefix, peer=False):
        schema, pipeline = (peer_metadata, "orders_peer") if peer else ("sync_meta", "orders")
        return sql(f"SELECT generation,stream_seq FROM {schema}.{prefix}job WHERE pipeline_id='{pipeline}'"
                   " AND subscription_id='mysql'").split("\t")

    def lease_ended(peer=False):
        pipeline = "orders_peer" if peer else "orders"
        if args.mysql_target_journal:
            return sql(f"SELECT COUNT(*) FROM sync_log.rm_job WHERE pipeline_id='{pipeline}' AND owner IS NOT NULL"
                       " AND lease_until > UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000") == "0"
        namespace = "sync_log_peer" if peer else "sync_log"
        return target(f"SELECT COUNT(*) FROM {namespace}.rm_job WHERE owner IS NOT NULL"
                      " AND lease_until > EXTRACT(EPOCH FROM clock_timestamp())*1000") == "0"

    def migrate(*extra, peer="/fixture/peer.json"):
        scope = ("--peer", peer, "mysql") if peer else ()
        return invoke("migrate-mysql-target", "/fixture/original.json", "mysql", "--confirm-offline", *scope, *extra)

    def source_rows(row):
        if args.shared_ownership:
            source(f"START TRANSACTION; INSERT INTO sales.items VALUES({row},'source'); "
                   f"INSERT INTO peer_sales.invoices VALUES({row},'source'); COMMIT")
        else:
            source(f"INSERT INTO sales.items VALUES({row},'source')")

    until("primary MySQL snapshot completes", lambda: sql("SELECT COUNT(*) FROM replica.items") == "1")
    launch_legacy_peer()
    until("peer MySQL snapshot completes", lambda: sql(f"SELECT COUNT(*) FROM {peer_relation}") == "1")
    source_rows(2)
    legacy = "rm3_sink_"
    current = "rm_sink_"
    until("both legacy MySQL receipts reach position one",
          lambda: receipt_at(legacy)[1] == "1" and receipt_at(legacy, peer=True)[1] == "1")
    before, before_peer = receipt_at(legacy), receipt_at(legacy, peer=True)
    docker("stop", "--time", "20", old)
    until("primary MySQL journal lease expires", lease_ended, 20)
    rejected = migrate()
    assert rejected.returncode and "MYSQL_TARGET_MIGRATION_STOP_WORKER_REQUIRED" in rejected.stderr, redact(rejected.stderr)
    docker("stop", "--time", "20", peer_old)
    until("peer MySQL journal lease expires", lambda: lease_ended(peer=True), 20)
    rejected = migrate(peer=None)
    assert rejected.returncode and "MYSQL_TARGET_MIGRATION_SHARED_SCOPE" in rejected.stderr, redact(rejected.stderr)
    rejected = migrate(peer="/fixture/wrong-database.json")
    assert rejected.returncode and "MYSQL_TARGET_MIGRATION_SERVER_MISMATCH" in rejected.stderr, redact(rejected.stderr)
    assert receipt_at(legacy) == before and receipt_at(legacy, peer=True) == before_peer
    print("PASS shared MySQL migration refuses an active or omitted peer and a different server", flush=True)

    owners = sql("SELECT * FROM replica._rivomesh_owner_v3 ORDER BY table_name")
    sql(f"UPDATE {peer_metadata}.rm3_sink_job SET stream_seq=2 WHERE pipeline_id='orders_peer'")
    rejected = migrate()
    assert rejected.returncode and "MYSQL_TARGET_MIGRATION_CHECKPOINT_CHANGED" in rejected.stderr, redact(rejected.stderr)
    sql(f"UPDATE {peer_metadata}.rm3_sink_job SET stream_seq=1 WHERE pipeline_id='orders_peer'")
    migrated = migrate()
    assert migrated.returncode == 0, redact(migrated.stderr)
    result = json.loads(migrated.stdout)
    assert result["affectedSubscriptions"] == 2 and result["objects"] == (5 if args.shared_ownership else 4)
    assert receipt_at(current) == before and receipt_at(current, peer=True) == before_peer
    assert sql("SELECT * FROM replica._rivomesh_owner ORDER BY table_name") == owners
    rolled_back = migrate("--rollback", result["checkpointSha256"])
    assert rolled_back.returncode == 0, redact(rolled_back.stderr)
    assert receipt_at(legacy) == before and receipt_at(legacy, peer=True) == before_peer
    reversed_order = invoke("migrate-mysql-target", "/fixture/peer.json", "mysql", "--confirm-offline",
                            "--peer", "/fixture/original.json", "mysql")
    assert reversed_order.returncode == 0, redact(reversed_order.stderr)
    assert json.loads(reversed_order.stdout)["checkpointSha256"] == result["checkpointSha256"]
    print("PASS shared MySQL receipts and ownership roll back together with an order-independent proof", flush=True)

    source_rows(3)
    launch_peer()
    until("peer MySQL target resumes from its original generation",
          lambda: sql(f"SELECT GROUP_CONCAT(id ORDER BY id) FROM {peer_relation}") == "1,2,3"
          and receipt_at(current, peer=True) == [before_peer[0], "2"])
    docker("stop", "--time", "20", peer_new)
    until("resumed peer MySQL journal lease expires", lambda: lease_ended(peer=True), 20)
    assert receipt_at(current) == before
    rejected = migrate("--rollback", result["checkpointSha256"])
    assert rejected.returncode and "MYSQL_TARGET_MIGRATION_CHECKPOINT_CHANGED" in rejected.stderr, redact(rejected.stderr)
    launch_candidate()
    until("primary MySQL target resumes independently",
          lambda: sql("SELECT GROUP_CONCAT(id ORDER BY id) FROM replica.items") == "1,2,3"
          and receipt_at(current) == [before[0], "2"])
    print("PASS peer-only progress blocks rollback and both MySQL targets resume at position two", flush=True)

def postgres_ownership_migration(before, invoke, launch_candidate, launch_peer):
    def migrate(*extra, include_peer=True):
        scope = ("--peer", "/fixture/peer.json", "pg") if include_peer else ()
        return invoke("migrate-postgres-ownership", "/fixture/original.json", "pg", "replica",
                      "--confirm-offline", *scope, *extra)

    def oid(name):
        return target(f"SELECT to_regclass('replica.{name}')::oid")

    def lease_ended(namespace):
        return target(f"SELECT COUNT(*) FROM {namespace}.rm_job WHERE owner IS NOT NULL"
                      " AND lease_until > EXTRACT(EPOCH FROM clock_timestamp())*1000") == "0"

    before_peer = receipt("peer_meta")
    rejected = migrate()
    assert rejected.returncode and "POSTGRES_TARGET_MIGRATION_STOP_WORKER_REQUIRED" in rejected.stderr, redact(rejected.stderr)
    docker("stop", "--time", "20", old)
    until("primary journal lease expires", lambda: lease_ended("sync_log"), 20)
    active = migrate()
    assert active.returncode and "POSTGRES_TARGET_MIGRATION_STOP_WORKER_REQUIRED" in active.stderr, redact(active.stderr)
    docker("stop", "--time", "20", peer_old)
    until("different receipt schema's journal lease expires", lambda: lease_ended("sync_log_peer"), 20)
    rejected = migrate(include_peer=False)
    assert rejected.returncode and "POSTGRES_OWNERSHIP_SUBSCRIPTION_MISSING" in rejected.stderr, redact(rejected.stderr)
    assert oid("_rivomesh_owner_v3") and not oid("_rivomesh_owner")
    original = target("SELECT * FROM replica._rivomesh_owner_v3 ORDER BY table_name")
    object_id, index_id = oid("_rivomesh_owner_v3"), oid("_rivomesh_owner_v3_pkey")
    target("CREATE VIEW replica.owner_test AS SELECT table_name,pipeline_id FROM replica._rivomesh_owner_v3")
    view = target("SELECT * FROM replica.owner_test ORDER BY table_name")
    target("CREATE VIEW replica._rivomesh_owner_pkey AS SELECT 1")
    conflict = migrate()
    assert conflict.returncode and "POSTGRES_TARGET_MIGRATION_NAME_COLLISION" in conflict.stderr, redact(conflict.stderr)
    assert oid("_rivomesh_owner_v3") == object_id and oid("_rivomesh_owner_v3_pkey") == index_id and not oid("_rivomesh_owner")
    target("DROP VIEW replica._rivomesh_owner_pkey")
    migrated = migrate()
    assert migrated.returncode == 0, redact(migrated.stderr)
    result = json.loads(migrated.stdout)
    assert result["affectedSubscriptions"] == 2 and result["objectId"] == int(object_id)
    assert oid("_rivomesh_owner") == object_id and oid("_rivomesh_owner_pkey") == index_id and not oid("_rivomesh_owner_v3")
    assert target("SELECT * FROM replica._rivomesh_owner ORDER BY table_name") == original
    assert target("SELECT * FROM replica.owner_test ORDER BY table_name") == view
    assert receipt() == before and receipt("peer_meta") == before_peer
    rolled_back = migrate("--rollback", result["checkpointSha256"])
    assert rolled_back.returncode == 0, redact(rolled_back.stderr)
    assert oid("_rivomesh_owner_v3") == object_id and oid("_rivomesh_owner_v3_pkey") == index_id and not oid("_rivomesh_owner")
    migrated = migrate()
    assert migrated.returncode == 0 and json.loads(migrated.stdout) == result, redact(migrated.stderr)
    print("PASS shared ownership keeps rows, original table and index OIDs, dependencies and both native receipts", flush=True)

    source("START TRANSACTION; INSERT INTO sales.items VALUES(3,'outage'); "
           "INSERT INTO peer_sales.invoices VALUES(3,'outage'); COMMIT")
    launch_peer()
    until("peer continues through the renamed shared ownership table",
          lambda: rows("replica", "invoices") == "1,2,3" and receipt("peer_meta") == (before_peer[0], before_peer[1] + 1))
    docker("stop", "--time", "20", peer_new)
    until("resumed peer releases its lease", lambda: lease_ended("sync_log_peer"), 20)
    assert receipt() == before
    rejected = migrate("--rollback", result["checkpointSha256"])
    assert rejected.returncode and "POSTGRES_TARGET_MIGRATION_CHECKPOINT_CHANGED" in rejected.stderr, redact(rejected.stderr)
    launch_candidate()
    until("primary continues through the renamed shared ownership table",
          lambda: rows() == "1,2,3" and receipt() == (before[0], before[1] + 1))
    print("PASS advancing only the peer blocks rollback and both targets resume independently", flush=True)

def postgres_target_migration(before, invoke, launch_candidate, launch_peer):
    peer_config, peer_id = ("original", "pg_peer") if args.same_task_targets else ("peer", "pg")
    peer_scope = ("--peer", f"/fixture/{peer_config}.json", peer_id) if shared_target else ()
    primary_key = ("orders", "pg")
    peer_key = ("orders" if args.same_task_targets else "orders_peer", peer_id)

    def migrate(*extra, scope=peer_scope):
        return invoke("migrate-postgres-target", "/fixture/original.json", "pg", "--confirm-offline", *scope, *extra)

    def lease_ended(namespace):
        return target(f"SELECT COUNT(*) FROM {namespace}.rm_job WHERE owner IS NOT NULL"
                      " AND lease_until > EXTRACT(EPOCH FROM clock_timestamp())*1000") == "0"
    def oid(name):
        return target(f"SELECT to_regclass('sync_meta.{name}')::oid")

    rejected = migrate()
    assert rejected.returncode and "POSTGRES_TARGET_MIGRATION_STOP_WORKER_REQUIRED" in rejected.stderr, redact(rejected.stderr)
    docker("stop", "--time", "20", old)
    until("legacy task has released the journal lease", lambda: lease_ended("sync_log"), 20)
    if shared_target:
        peer_before = receipt(subscription=peer_key)
        if not args.same_task_targets:
            rejected = migrate()
            assert rejected.returncode and "POSTGRES_TARGET_MIGRATION_STOP_WORKER_REQUIRED" in rejected.stderr, redact(rejected.stderr)
            docker("stop", "--time", "20", peer_old)
            until("peer task has released its own journal lease", lambda: lease_ended("sync_log_peer"), 20)
        rejected = migrate(scope=())
        assert rejected.returncode and "POSTGRES_TARGET_MIGRATION_SHARED_SCHEMA" in rejected.stderr, redact(rejected.stderr)
        duplicate = migrate(*peer_scope)
        assert duplicate.returncode and "POSTGRES_TARGET_MIGRATION_DUPLICATE_SUBSCRIPTION" in duplicate.stderr, redact(duplicate.stderr)
        rejected = migrate(scope=("--peer", "/fixture/wrong-database.json", peer_id))
        assert rejected.returncode and "POSTGRES_TARGET_MIGRATION_DATABASE_MISMATCH" in rejected.stderr, redact(rejected.stderr)
        target(f"UPDATE sync_meta.rm3_sink_job SET stream_seq=stream_seq+1 WHERE pipeline_id='{peer_key[0]}'"
               f" AND subscription_id='{peer_key[1]}'")
        rejected = migrate()
        assert rejected.returncode and "POSTGRES_TARGET_MIGRATION_CHECKPOINT_MISMATCH" in rejected.stderr, redact(rejected.stderr)
        target(f"UPDATE sync_meta.rm3_sink_job SET stream_seq=stream_seq-1 WHERE pipeline_id='{peer_key[0]}'"
               f" AND subscription_id='{peer_key[1]}'")
        assert receipt(subscription=peer_key) == peer_before
        print("PASS shared target requires the exact roster, database identity and matching receipts", flush=True)
    source("INSERT INTO sales.items VALUES(3,'during-target-cutover')")
    old_job, old_index = oid("rm3_sink_job"), oid("rm3_sink_job_pkey")
    owners = target("TABLE replica._rivomesh_owner_v3")
    peer_owners = target("TABLE peer_copy._rivomesh_owner_v3") if shared_target else None
    target("CREATE VIEW sync_meta.receipt_view AS SELECT generation,stream_seq FROM sync_meta.rm3_sink_job")
    old_view = target("TABLE sync_meta.receipt_view")
    target("CREATE FUNCTION sync_meta.rm3_record_target_write() RETURNS trigger LANGUAGE plpgsql "
           "AS $$ BEGIN RETURN NULL; END; $$")
    held_writer = migrate()
    assert held_writer.returncode and "POSTGRES_TARGET_MIGRATION_RELEASE_TARGET_WRITER_REQUIRED" in held_writer.stderr, redact(held_writer.stderr)
    target("DROP FUNCTION sync_meta.rm3_record_target_write()")
    target("CREATE VIEW sync_meta.rm_sink_table_pkey AS SELECT 1")
    collision = migrate()
    assert collision.returncode and "POSTGRES_TARGET_MIGRATION_NAME_COLLISION" in collision.stderr, redact(collision.stderr)
    assert oid("rm3_sink_job") == old_job and not oid("rm_sink_job")
    target("DROP VIEW sync_meta.rm_sink_table_pkey")
    print("PASS a name collision rolls back all PostgreSQL target DDL", flush=True)

    migrated = migrate()
    assert migrated.returncode == 0, redact(migrated.stderr)
    result = json.loads(migrated.stdout)
    assert result["generation"] == before[0] and result["acknowledged"] == before[1]
    assert result["affectedSubscriptions"] == (2 if shared_target else 1)
    assert oid("rm_sink_job") == old_job and oid("rm_sink_job_pkey") == old_index and not oid("rm3_sink_job")
    assert target("TABLE replica._rivomesh_owner_v3") == owners and target("TABLE sync_meta.receipt_view") == old_view
    rolled_back = migrate("--rollback", result["checkpointSha256"])
    assert rolled_back.returncode == 0, redact(rolled_back.stderr)
    assert oid("rm3_sink_job") == old_job and oid("rm3_sink_job_pkey") == old_index and not oid("rm_sink_job")
    if shared_target:
        migrated = invoke("migrate-postgres-target", f"/fixture/{peer_config}.json", peer_id, "--confirm-offline",
                          "--peer", "/fixture/original.json", "pg")
        assert migrated.returncode == 0, redact(migrated.stderr)
        assert json.loads(migrated.stdout)["checkpointSha256"] == result["checkpointSha256"]
    else:
        migrated = migrate()
        assert migrated.returncode == 0 and json.loads(migrated.stdout) == result, redact(migrated.stderr)
    print("PASS PostgreSQL target keeps the receipt OIDs, view and write ownership through rename and rollback", flush=True)
    prepare_ownership(invoke, "original", "replica")
    if shared_target:
        prepare_ownership(invoke, peer_config, "peer_copy", peer_id)
    if shared_target and not args.same_task_targets:
        launch_peer()
        until("only the peer subscription advances after cutover",
              lambda: rows("peer_copy") == "1,2,3" and receipt(subscription=peer_key) == (peer_before[0], peer_before[1]+1))
        docker("stop", "--time", "20", peer_new)
        until("peer task has released its lease after resume", lambda: lease_ended("sync_log_peer"), 20)
        assert receipt(subscription=primary_key) == before
        rejected = migrate("--rollback", result["checkpointSha256"])
        assert rejected.returncode and "POSTGRES_TARGET_MIGRATION_CHECKPOINT_CHANGED" in rejected.stderr, redact(rejected.stderr)
        print("PASS peer-only progress invalidates the shared rollback receipt", flush=True)
    launch_candidate()
    until("PostgreSQL target resumes from its original receipt",
          lambda: rows() == "1,2,3" and receipt(subscription=primary_key) == (before[0], before[1] + 1))
    if shared_target:
        until("peer target keeps the original generation and delivers the next row",
              lambda: rows("peer_copy") == "1,2,3" and receipt(subscription=peer_key) == (peer_before[0], peer_before[1]+1))
        assert target("TABLE peer_copy._rivomesh_owner") == peer_owners
    docker("stop", "--time", "20", new)
    until("candidate task has released the journal lease", lambda: lease_ended("sync_log"), 20)
    rejected = migrate("--rollback", result["checkpointSha256"])
    assert rejected.returncode and "POSTGRES_TARGET_MIGRATION_CHECKPOINT_CHANGED" in rejected.stderr, redact(rejected.stderr)
    assert receipt(subscription=primary_key) == (before[0], before[1] + 1) and target("TABLE replica._rivomesh_owner") == owners
    print("PASS old PostgreSQL rollback receipt is invalid after new delivery", flush=True)

def mysql_migration(before, invoke, launch_candidate, launch_peer, launch_fresh):
    def sql(statement):
        return mysql_query(mysql_journal, statement)

    def migration(*extra):
        scope = ("--shared-schema",) if args.shared_schema else ()
        return invoke("migrate-mysql-journal", "/fixture/original.json", "--confirm-offline", *scope, *extra)

    def lease_ended(table):
        return sql(f"SELECT COUNT(*) FROM sync_log.{table} WHERE owner IS NOT NULL"
                   " AND lease_until>UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000") == "0"

    def layout(prefix):
        return sql(f"SELECT COUNT(*) FROM information_schema.TABLES"
                   f" WHERE TABLE_SCHEMA='sync_log' AND TABLE_NAME='{prefix}job'") == "1"

    rejected = invoke("status", "/fixture/original.json")
    assert rejected.returncode and "JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED" in rejected.stderr
    rejected = migration()
    assert rejected.returncode and "MYSQL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED" in rejected.stderr, redact(rejected.stderr)
    assert not layout("rm_") and layout("rm3_")
    docker("stop", "--time", "20", old)
    if args.shared_schema:
        rejected = migration()
        assert rejected.returncode and "MYSQL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED" in rejected.stderr, redact(rejected.stderr)
        assert not layout("rm_")
        docker("stop", "--time", "20", peer_old)
        peer_before = receipt("peer_meta")
    until("legacy MySQL writer lease is released or expired", lambda: lease_ended("rm3_job"), 20)
    if args.shared_schema:
        rejected = invoke("migrate-mysql-journal", "/fixture/original.json", "--confirm-offline")
        assert rejected.returncode and "MYSQL_JOURNAL_MIGRATION_SHARED_NAMESPACE" in rejected.stderr, redact(rejected.stderr)
        assert not layout("rm_")
        print("PASS MySQL checks the shared scope and requires its peer to stop", flush=True)
    sql("RENAME TABLE sync_log.rm3_job TO sync_log.header_probe")
    rejected = invoke("status", "/fixture/original.json")
    assert rejected.returncode and "JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED" in rejected.stderr
    assert not layout("rm_")
    sql("RENAME TABLE sync_log.header_probe TO sync_log.rm3_job")
    source("INSERT INTO sales.items VALUES(3,'during-offline-cutover')")
    sql("CREATE TABLE sync_log.rm_job (collision INT) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin")
    rejected = migration()
    assert rejected.returncode and "MYSQL_JOURNAL_MIGRATION_NAME_COLLISION" in rejected.stderr
    assert layout("rm3_")
    sql("DROP TABLE sync_log.rm_job")
    sql("CREATE DATABASE migration_observer; CREATE VIEW migration_observer.position AS SELECT generation FROM sync_log.rm3_job")
    rejected = migration()
    assert rejected.returncode and "MYSQL_JOURNAL_MIGRATION_DEPENDENT_VIEW" in rejected.stderr, redact(rejected.stderr)
    assert layout("rm3_") and not layout("rm_")
    sql("DROP DATABASE migration_observer")
    cut = sql("SELECT generation,next_seq,captured FROM sync_log.rm3_job ORDER BY pipeline_id")
    renamed = migration()
    assert renamed.returncode == 0, redact(renamed.stderr)
    summary = json.loads(renamed.stdout)
    assert summary["generation"] == before[0] and summary["lastSequence"] == before[1]
    assert summary["acknowledgments"] == {"pg": before[1]} and summary["prefix"] == "rm_"
    assert summary["affectedTasks"] == 1 + args.shared_schema
    assert not layout("rm3_") and layout("rm_")
    assert sql("SELECT generation,next_seq,captured FROM sync_log.rm_job ORDER BY pipeline_id") == cut and receipt() == before
    sql("ALTER TABLE sync_log.rm_identity RENAME INDEX rm_identity_hash TO rm3_identity_hash")
    rejected = invoke("status", "/fixture/original.json")
    assert rejected.returncode and "JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED" in rejected.stderr
    repaired = migration()
    assert repaired.returncode == 0 and json.loads(repaired.stdout) == summary, redact(repaired.stderr)
    print("PASS MySQL incomplete index rename blocks startup and resumes from the same journal cut", flush=True)
    rolled_back = migration("--rollback", summary["checkpointSha256"])
    assert rolled_back.returncode == 0, redact(rolled_back.stderr)
    assert layout("rm3_") and not layout("rm_")
    assert sql("SELECT generation,next_seq,captured FROM sync_log.rm3_job ORDER BY pipeline_id") == cut
    renamed = migration()
    assert renamed.returncode == 0 and json.loads(renamed.stdout) == summary, redact(renamed.stderr)
    prepare_target(invoke, "original", "sync_meta")
    if args.shared_schema:
        prepare_target(invoke, "peer", "peer_meta")
        launch_peer()
        until("the peer resumes from its MySQL journal position",
              lambda: rows("peer_copy") == "1,2,3" and receipt("peer_meta") == (peer_before[0], peer_before[1] + 1))
        docker("stop", "--time", "20", peer_new)
        until("peer MySQL writer lease is released or expired", lambda: lease_ended("rm_job"), 20)
        assert receipt() == before
        stale = migration("--rollback", summary["checkpointSha256"])
        assert stale.returncode and "MYSQL_JOURNAL_MIGRATION_CHECKPOINT_CHANGED" in stale.stderr
        print("PASS MySQL refuses rollback after only the peer advances", flush=True)
    launch_candidate()
    until("candidate resumes the MySQL journal and delivers the outage transaction",
          lambda: rows() == "1,2,3" and receipt() == (before[0], before[1] + 1))
    docker("stop", "--time", "20", new)
    until("candidate MySQL writer lease is released or expired", lambda: lease_ended("rm_job"), 20)
    stale = migration("--rollback", summary["checkpointSha256"])
    assert stale.returncode and "MYSQL_JOURNAL_MIGRATION_CHECKPOINT_CHANGED" in stale.stderr
    assert layout("rm_") and not layout("rm3_") and receipt() == (before[0], before[1] + 1)
    print("PASS MySQL tables, original GTID and target acknowledgment verified through rollback and resume", flush=True)
    launch_fresh()
    until("a fresh MySQL journal completes snapshot", lambda: rows("fresh_copy") == "1,2,3")
    assert sql("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA='fresh_log'"
               " AND LEFT(TABLE_NAME,4)='rm3_'") == "0"
    assert sql("SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA='fresh_log'"
               " AND TABLE_NAME='rm_identity' AND INDEX_NAME='rm_identity_hash'") == "4"
    print("PASS fresh MySQL journal tables and indexes use unversioned names", flush=True)

def model_gauss_legacy_layout():
    """Recreate the pre-release names on the disposable, quiesced developer journal."""
    def identifier(name):
        assert re.fullmatch(r"[a-zA-Z0-9_]+", name), name
        return f'"{name}"'

    def legacy(name):
        assert name.startswith("rm_"), name
        return identifier("rm3_" + name[3:])

    for entry in journal_sql("""
            SELECT t.relname,k.conname FROM pg_catalog.pg_constraint k
            JOIN pg_catalog.pg_class t ON t.oid=k.conrelid
            JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
            WHERE n.nspname='sync_log' AND left(k.conname,3)='rm_' ORDER BY k.oid
            """).splitlines():
        table, name = entry.split("|")
        journal_sql(f"ALTER TABLE sync_log.{identifier(table)} RENAME CONSTRAINT {identifier(name)} TO {legacy(name)}")
    for kind, command in (("i", "INDEX"), ("r", "TABLE")):
        for name in journal_sql(f"""
                SELECT c.relname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname='sync_log' AND c.relkind='{kind}' AND left(c.relname,3)='rm_' ORDER BY c.oid
                """).splitlines():
            journal_sql(f"ALTER {command} sync_log.{identifier(name)} RENAME TO {legacy(name)}")


def external_migration(before, invoke, launch_candidate, launch_peer):
    def migration(*extra):
        scope = ("--shared-schema",) if args.shared_schema else ()
        return invoke("migrate-postgres-journal", "/fixture/original.json", "--confirm-offline", *scope, *extra)

    def relation_oid(name):
        return journal_sql("SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n"
                           " ON n.oid=c.relnamespace WHERE n.nspname='sync_log' AND c.relname='" + name + "'")

    def lease_ended(table):
        return journal_sql(f"SELECT count(*) FROM sync_log.{table} WHERE owner IS NOT NULL"
                           " AND lease_until>EXTRACT(EPOCH FROM clock_timestamp())*1000") == "0"

    if args.gauss_model_legacy:
        docker("stop", "--time", "20", old)
        if args.shared_schema:
            docker("stop", "--time", "20", peer_old)
        until("Developer Edition journal is offline before modeling the legacy layout", lambda: lease_ended("rm_job"), 20)
        model_gauss_legacy_layout()
        journal_sql("UPDATE sync_log.rm3_job SET owner='fixture-lease',"
                    " lease_until=CAST(EXTRACT(EPOCH FROM clock_timestamp())*1000 AS BIGINT)+60000"
                    " WHERE pipeline_id='orders'")

    rejected = invoke("status", "/fixture/original.json")
    assert rejected.returncode and "JOURNAL_OBJECT_NAMES_MIGRATION_REQUIRED" in rejected.stderr
    assert not relation_oid("rm_job"), "Opening an old journal installed an empty checkpoint"
    rejected = migration()
    assert rejected.returncode and "POSTGRES_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED" in rejected.stderr
    assert not relation_oid("rm_job"), "An active journal was renamed"
    print("PASS regular startup and migration refuse an active legacy journal", flush=True)

    if args.gauss_model_legacy:
        if args.shared_schema:
            journal_sql("UPDATE sync_log.rm3_job SET owner='fixture-peer',"
                        " lease_until=CAST(EXTRACT(EPOCH FROM clock_timestamp())*1000 AS BIGINT)+60000"
                        " WHERE pipeline_id='orders_peer'")
        journal_sql("UPDATE sync_log.rm3_job SET owner=NULL,lease_until=0 WHERE pipeline_id='orders'")
    else:
        docker("stop", "--time", "20", old)
    if args.shared_schema:
        rejected = migration()
        assert rejected.returncode and "POSTGRES_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED" in rejected.stderr
        assert not relation_oid("rm_job")
        if args.gauss_model_legacy:
            journal_sql("UPDATE sync_log.rm3_job SET owner=NULL,lease_until=0 WHERE pipeline_id='orders_peer'")
        else:
            docker("stop", "--time", "20", peer_old)
    until("legacy writer lease is released or expired", lambda: lease_ended("rm3_job"), 20)
    if args.shared_schema:
        rejected = invoke("migrate-postgres-journal", "/fixture/original.json", "--confirm-offline")
        assert rejected.returncode and "POSTGRES_JOURNAL_MIGRATION_SHARED_NAMESPACE" in rejected.stderr
        assert not relation_oid("rm_job")
        peer_before = receipt("peer_meta")
        print("PASS an active peer and missing shared-scope confirmation both refuse migration", flush=True)
    source("INSERT INTO sales.items VALUES(3,'during-offline-cutover')")
    journal_sql("CREATE VIEW sync_log.checkpoint_view AS SELECT generation,next_seq FROM sync_log.rm3_job")
    checkpoint = journal_sql("SELECT generation,next_seq FROM sync_log.checkpoint_view")
    job_oid = relation_oid("rm3_job")
    index_oid = relation_oid("rm3_identity_hash")
    assert job_oid and index_oid
    placement = journal_sql("SELECT assignment_id::text FROM sync_log.rm3_writer_assignment") if args.assigned_writer else None
    journal_sql("CREATE VIEW sync_log.rm_identity_hash AS SELECT 1 AS collision")
    rejected = migration()
    assert rejected.returncode and "POSTGRES_JOURNAL_MIGRATION_NAME_COLLISION" in rejected.stderr, redact(rejected.stderr)
    assert not relation_oid("rm_job") and relation_oid("rm3_job_pkey")
    assert journal_sql("SELECT generation,next_seq FROM sync_log.checkpoint_view") == checkpoint
    if args.assigned_writer:
        assert journal_sql("SELECT assignment_id::text FROM sync_log.rm3_writer_assignment") == placement
    journal_sql("DROP VIEW sync_log.rm_identity_hash")
    print("PASS a late index collision rolls back earlier DDL", flush=True)

    result = migration()
    assert result.returncode == 0, redact(result.stderr)
    summary = json.loads(result.stdout)
    assert summary["generation"] == before[0] and summary["lastSequence"] == before[1]
    assert summary["acknowledgments"] == {"pg": before[1]} and summary["prefix"] == "rm_"
    assert summary["affectedTasks"] == 1 + args.shared_schema
    assert relation_oid("rm_job") == job_oid
    assert relation_oid("rm_identity_hash") == index_oid
    assert journal_sql("SELECT generation,next_seq FROM sync_log.checkpoint_view") == checkpoint
    if args.assigned_writer:
        assert journal_sql("SELECT assignment_id::text FROM sync_log.rm_writer_assignment") == placement
    assert receipt() == before
    rolled_back = migration("--rollback", summary["checkpointSha256"])
    assert rolled_back.returncode == 0, redact(rolled_back.stderr)
    assert not relation_oid("rm_job") and relation_oid("rm3_job") == job_oid
    repeated = migration()
    assert repeated.returncode == 0, redact(repeated.stderr)
    assert json.loads(repeated.stdout) == summary
    print("PASS original relations and dependent view survive rename and rollback", flush=True)
    prepare_target(invoke, "original", "sync_meta")
    if args.shared_schema:
        prepare_target(invoke, "peer", "peer_meta")
        launch_peer()
        until("peer resumes the new row from its original GTID",
              lambda: rows("peer_copy") == "1,2,3" and receipt("peer_meta") == (peer_before[0], peer_before[1]+1))
        docker("stop", "--time", "20", peer_new)
        until("peer lease is released or expired", lambda: lease_ended("rm_job"), 20)
        assert receipt() == before
        rejected = migration("--rollback", summary["checkpointSha256"])
        assert rejected.returncode and "POSTGRES_JOURNAL_MIGRATION_CHECKPOINT_CHANGED" in rejected.stderr
        print("PASS progress on only the peer invalidates the shared rollback receipt", flush=True)
    launch_candidate()
    until("new Worker delivers the outage row from the original GTID",
          lambda: rows() == "1,2,3" and receipt() == (before[0], before[1]+1))
    docker("stop", "--time", "20", new)
    until("candidate writer lease is released or expired", lambda: lease_ended("rm_job"), 20)
    rejected = migration("--rollback", summary["checkpointSha256"])
    assert rejected.returncode and "POSTGRES_JOURNAL_MIGRATION_CHECKPOINT_CHANGED" in rejected.stderr
    assert relation_oid("rm_job") == job_oid and receipt() == (before[0], before[1]+1)
    print("PASS old migration receipt refuses rollback after target progress", flush=True)

def doris_sql(statement, headings=False):
    return docker("exec", doris, "mysql", "--protocol=TCP", "-h127.0.0.1", "-P9030", "-uroot",
                  "-B" if headings else "-NB", "-e", statement)

def hive_sql(statement):
    return docker("exec", hive, "beeline", "--silent=true", "--showHeader=false", "--outputformat=tsv2",
                  "-u", "jdbc:hive2://127.0.0.1:10000/default;auth=noSasl", "-n", "hive", "-e", statement, timeout=120)


def verify_analytical_receipt_migration(invoke, launch):
    product = "hive" if args.hive_receipt_rename else "doris" if args.doris_receipt_rename else "clickhouse"
    prefix = product.upper() + "_RECEIPT_MIGRATION"
    metadata = "warehouse_meta"
    timeout = 300 if args.hive_receipt_rename else 150

    def sql(statement):
        if args.hive_receipt_rename:
            return hive_sql(statement)
        if args.doris_receipt_rename:
            return doris_sql(statement)
        return docker("exec", clickhouse, "sh", "-ec",
                      'exec clickhouse-client --user sync_test --password "$CLICKHOUSE_PASSWORD" --query "$1"',
                      "clickhouse-client", statement)

    def delivered(namespace="replica"):
        return ",".join(sql(f"SELECT id FROM `{namespace}`.`items` ORDER BY id").splitlines())

    def keeper_names(name):
        query = f"SELECT concat('receipt:',toString(uuid)) FROM system.tables WHERE database='{metadata}' AND name='{name}'"
        return [docker("exec", f"{tag}-{member}", "sh", "-ec",
                       'exec clickhouse-client --user sync_test --password "$CLICKHOUSE_PASSWORD" --query "$1"',
                       "clickhouse-client", query) for member in clickhouse_keeper_fixture.REPLICAS]

    def migrate(*options):
        return invoke(f"migrate-{product}-receipts", "/fixture/original.json", "analytics", "--confirm-offline",
                      *options, command_timeout=240 if args.hive_receipt_rename else 60)

    def receipt(name, database=metadata):
        if args.hive_receipt_rename:
            if sql(f"SHOW TABLES IN {database} LIKE '{name}'") != name:
                return ""
            resource = sql(f"SHOW TBLPROPERTIES {database}.{name} ('rivomesh.resource')").split()[-1]
            assert re.fullmatch(r"[0-9a-f]{32}", resource), resource
            return resource
        if args.doris_receipt_rename:
            exists = sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_SCHEMA='{database}' AND TABLE_NAME='{name}'")
            if exists != "1":
                return ""
            headings, *tablets = doris_sql(f"SHOW TABLETS FROM {database}.{name}", headings=True).splitlines()
            ordinal = headings.split("\t").index("TabletId")
            identities = {row.split("\t")[ordinal] for row in tablets}
            assert identities
            return hashlib.sha256(",".join(sorted(identities)).encode()).hexdigest()
        return sql(f"SELECT toString(uuid) FROM system.tables WHERE database='{database}' AND name='{name}'")

    def acknowledged(sequence):
        return target("SELECT acknowledged FROM sync_log.rm_subscription"
                      " WHERE pipeline_id='orders' AND subscription_id='analytics'") == str(sequence)

    def worker_offline():
        return target("SELECT count(*) FROM sync_log.rm_job WHERE owner IS NOT NULL"
                      " AND lease_until>EXTRACT(EPOCH FROM clock_timestamp())*1000") == "0"

    def root_names(task):
        suffix=hashlib.sha256(f"{task}:analytics".encode()).hexdigest()
        root=product+"_"+suffix[:48] if product!="clickhouse" else "ch_"+suffix
        return "rm3_"+root,"rm_"+root

    if args.clickhouse_changes_only:
        def progress():
            raw = target("""
                SELECT row_to_json(q) FROM (
                    SELECT j.generation,s.acknowledged,st.position_json::jsonb->'payload'->>'gtidSet' AS cut,
                           (SELECT count(*) FROM sync_log.rm_snapshot_ack a
                              WHERE a.pipeline_id=j.pipeline_id AND a.subscription_id='analytics') AS snapshots
                    FROM sync_log.rm_job j JOIN sync_log.rm_subscription s USING(pipeline_id)
                    JOIN sync_log.rm_subscription_start st USING(pipeline_id,subscription_id)
                    WHERE j.pipeline_id='orders' AND s.subscription_id='analytics'
                ) q
                """)
            return json.loads(raw) if raw else None

        def view_rows():
            return sql("SELECT id,note FROM replica.items ORDER BY id")

        def ready(sequence, rows):
            current = progress()
            return current if current and current["acknowledged"] == sequence and view_rows() == rows else None

        original_gtid = source("SELECT @@GLOBAL.gtid_executed")
        initial = until("ClickHouse creates an empty view while the PostgreSQL peer receives the snapshot",
                        lambda: ready(0, "") if target("SELECT id FROM full_copy.items") == "1" else None, timeout)
        assert initial["snapshots"] == 0 and initial["cut"] == original_gtid
        root = receipt(root_names("orders")[1])
        assert root
        source("INSERT INTO sales.items VALUES(2,'first-change')")
        first = until("ClickHouse materializes only post-cut changes", lambda: ready(1, "2\tfirst-change"), timeout)
        assert first["cut"] == initial["cut"] and first["generation"] == initial["generation"]
        docker("stop", "--time", "20", old)
        until("the Worker releases its lease before restart", worker_offline)
        source("START TRANSACTION; UPDATE sales.items SET note='changed-baseline-row' WHERE id=1; "
               "DELETE FROM sales.items WHERE id=2; INSERT INTO sales.items VALUES(3,'new-row'); COMMIT")
        docker("start", old)
        second = until("the same ClickHouse receipt resumes the stopped task", lambda: ready(2,
                       "1\tchanged-baseline-row\n3\tnew-row"), timeout)
        assert second["cut"] == initial["cut"] and second["generation"] == initial["generation"]
        assert second["snapshots"] == 0 and receipt(root_names("orders")[1]) == root
        until("the full peer independently catches up to the same source transaction",
              lambda: target("SELECT id FROM full_copy.items ORDER BY id") == "1\n3", timeout)
        docker("stop", "--time", "20", old)
        sql("CREATE DATABASE fresh_copy ENGINE=Atomic")
        sql("CREATE TABLE fresh_copy.items (id Int32,note String) ENGINE=MergeTree ORDER BY id")
        sql("INSERT INTO fresh_copy.items VALUES (91,'external-row')")
        external = receipt("items", "fresh_copy")
        launch(fresh, "fresh-analytics", image)
        until("the changes-only target refuses an existing business table",
              lambda: target("SELECT error_code FROM sync_log.rm_subscription WHERE pipeline_id='orders_fresh'"
                             " AND subscription_id='analytics'") == "DESTINATION_ALREADY_OWNED", timeout)
        assert external and receipt("items", "fresh_copy") == external
        assert sql("SELECT id,note FROM fresh_copy.items") == "91\texternal-row"
        assert target("SELECT acknowledged FROM sync_log.rm_subscription WHERE pipeline_id='orders_fresh'"
                      " AND subscription_id='analytics'") == "0"
        print(json.dumps({"status": "PASS", "engine": "ClickHouse 25.8.33.6 Atomic",
                          "acknowledgments": [0, 1, 2], "nativeReceiptRootRetained": True,
                          "noInitialSnapshotDelivery": True, "fullSnapshotPeerPreserved": True,
                          "externalTableUnchanged": True}), flush=True)
        return

    view_query = {
        "doris":"SHOW CREATE VIEW `replica`.`items`",
        "hive":"SHOW CREATE TABLE `replica`.`items`",
        "clickhouse":"SELECT toString(uuid),create_table_query FROM system.tables WHERE database='replica' AND name='items'",
    }[product]

    if args.analytical_rebuild:
        verify_rebuild(product, source, sql, target, until, receipt, root_names, view_query,
                       lambda: docker("stop", "--time", "20", old),
                       lambda: launch(fresh, "fresh-analytics", image),
                       lambda: docker("stop", "--time", "20", fresh),
                       lambda: docker("start", fresh), timeout)
        return

    def verify_new_names(expected):
        until("a separate new analytical task completes its snapshot with version-neutral objects",
              lambda: delivered("fresh_copy")==expected, timeout)
        assert re.search(r"\brm_data_[a-f0-9]+",sql(view_query.replace("replica","fresh_copy")))
        old_root,new_root=root_names("orders_fresh")
        assert receipt(new_root) and not receipt(old_root)

    if args.analytical_fresh_only:
        verify_new_names("1")
        return

    legacy,current=root_names("orders")
    until("legacy analytical target receives the snapshot", lambda: delivered()=="1", timeout)
    source("INSERT INTO sales.items VALUES(2,'before-receipt-rename')")
    until("legacy analytical target confirms the first CDC transaction", lambda: delivered()=="1,2" and acknowledged(1), timeout)
    original_identity=receipt(legacy)
    assert original_identity and not receipt(current)
    view=sql(view_query)
    denied=migrate()
    assert denied.returncode and prefix+"_STOP_WORKER_REQUIRED" in denied.stderr, redact(denied.stderr)
    docker("stop", "--time", "20", old)
    until("legacy writer lease is closed", worker_offline)
    if args.clickhouse_keeper:
        inactive = tag+"-"+clickhouse_keeper_fixture.REPLICAS[-1]
        docker("stop", inactive)
        until("Keeper marks one data replica offline", lambda: sql(
            f"SELECT active_replicas FROM system.replicas WHERE database='{metadata}' AND table='{legacy}'") == "2")
        denied=migrate()
        assert denied.returncode and "CLICKHOUSE_KEEPER_RECEIPT_DDL_PENDING" in denied.stderr, redact(denied.stderr)
        assert receipt(legacy)==original_identity and not receipt(current)
        docker("start", inactive)
        until("all Keeper data replicas regain the original receipt",
              lambda: keeper_names(legacy)==["receipt:"+original_identity]*3)
    else:
        collision_definition = {
            "doris":"(id INT NOT NULL) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES (\"replication_num\"=\"1\")",
            "hive":"(id INT) STORED AS ORC",
            "clickhouse":"(id Int32) ENGINE=Memory",
        }[product]
        sql(f"CREATE TABLE {metadata}.{current}{collision_definition}")
        denied=migrate()
        assert denied.returncode and prefix+"_NAME_COLLISION" in denied.stderr, redact(denied.stderr)
        sql(f"DROP TABLE {metadata}.{current}")
    migrated=migrate()
    assert migrated.returncode==0, redact(migrated.stderr)
    result=json.loads(migrated.stdout)
    assert result["acknowledged"]==1 and result["tableIdentity"]==original_identity and receipt(current)==original_identity
    assert not receipt(legacy) and delivered()=="1,2"
    if args.clickhouse_keeper:
        assert keeper_names(current)==["receipt:"+original_identity]*3 and keeper_names(legacy)==[""]*3
    assert sql(view_query)==view
    replay=migrate()
    assert replay.returncode==0 and json.loads(replay.stdout)==result, redact(replay.stderr)
    rollback=migrate("--rollback",result["checkpointSha256"])
    assert rollback.returncode==0 and receipt(legacy)==original_identity and not receipt(current), redact(rollback.stderr)
    replay=migrate()
    assert replay.returncode==0 and json.loads(replay.stdout)==result, redact(replay.stderr)
    source("INSERT INTO sales.items VALUES(3,'while-stopped')")
    launch(new,"original",image)
    until("analytical target continues from its original durable receipt", lambda: delivered()=="1,2,3" and acknowledged(2), timeout)
    docker("stop", "--time", "20", new)
    until("resumed writer lease is closed",worker_offline)
    rejected=migrate("--rollback",result["checkpointSha256"])
    assert rejected.returncode and prefix+"_CHECKPOINT_CHANGED" in rejected.stderr, redact(rejected.stderr)
    assert receipt(current)==original_identity and not receipt(legacy)
    print("PASS rename, rollback, retry, unchanged view, and stale proof refusal", flush=True)
    restore_layout = {
        "doris":f"ALTER TABLE {metadata}.{current} RENAME {legacy}",
        "hive":f"ALTER TABLE {metadata}.{current} RENAME TO {metadata}.{legacy}",
        "clickhouse":f"RENAME TABLE {metadata}.{current} TO {metadata}.{legacy}",
    }[product]
    sql(restore_layout)
    launch(peer_new,"original",image)
    until("the new Worker reports the legacy receipt layout",
          lambda: target("SELECT error_code FROM sync_log.rm_subscription WHERE pipeline_id='orders' AND subscription_id='analytics'")
          == prefix+"_REQUIRED")
    assert receipt(legacy)==original_identity and not receipt(current) and delivered()=="1,2,3"
    docker("stop", "--time", "20", peer_new)
    until("paused writer lease is closed",worker_offline)
    remigrated=migrate()
    assert remigrated.returncode==0, redact(remigrated.stderr)
    error_generation=target("SELECT error_generation FROM sync_log.rm_subscription WHERE pipeline_id='orders' AND subscription_id='analytics'")
    resumed=invoke("resume","/fixture/original.json","analytics",error_generation)
    assert resumed.returncode==0, redact(resumed.stderr)
    source("INSERT INTO sales.items VALUES(4,'after-operator-resume')")
    launch(peer_old,"original",image)
    until("previously paused target resumes after the operator migrates it",
          lambda: delivered()=="1,2,3,4" and acknowledged(3), timeout)
    launch(fresh,"fresh-analytics",image)
    verify_new_names("1,2,3,4")
    assert re.search(r"\brm3_data_[a-f0-9]+",sql(view_query))


def verify_external_defaults(invoke, launch):
    def sql(statement):
        return mysql_query(mysql_journal, statement) if args.external_mysql else journal_sql(statement)

    def schema_exists():
        return sql("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='sync_log'") == "1"

    def status(config, expected=None):
        result = invoke("status", f"/fixture/{config}.json")
        if expected:
            assert result.returncode and expected in result.stderr, redact(result.stderr)
        else:
            assert result.returncode == 0, redact(result.stderr)
            return json.loads(result.stdout)

    def expect_namespace_refusal():
        status("implicit-journal", "JOURNAL_NAMESPACE_MIGRATION_REQUIRED")
        assert not schema_exists()

    until("explicit existing layout delivers its snapshot", lambda: rows() == "1")
    source("INSERT INTO sales.items VALUES(2,'before-upgrade')")
    until("existing target receipt reaches one",
          lambda: rows() == "1,2" and receipt("rivomesh_v3")[1] == 1)
    before = receipt("rivomesh_v3")
    docker("stop", "--time", "20", old)
    now = ("UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000" if args.external_mysql
           else "EXTRACT(EPOCH FROM clock_timestamp())*1000")
    until("existing writer lease is closed", lambda: sql(
        "SELECT COUNT(*) FROM rivomesh_v3.rm_job WHERE owner IS NOT NULL AND lease_until>" + now) == "0")
    expect_namespace_refusal()
    status("implicit-target", "JOURNAL_IDENTITY_MISMATCH")
    assert target("SELECT COUNT(*) FROM pg_catalog.pg_namespace WHERE nspname='sync_meta'") == "0"
    rename = ("RENAME TABLE rivomesh_v3.{from_name} TO rivomesh_v3.{to_name}" if args.external_mysql
              else "ALTER TABLE rivomesh_v3.{from_name} RENAME TO {to_name}")
    sql(rename.format(from_name="rm_job", to_name="rm3_job"))
    expect_namespace_refusal()
    sql(rename.format(from_name="rm3_job", to_name="rm_job"))
    assert status("original")["generation"] == before[0]
    source("INSERT INTO sales.items VALUES(3,'while-stopped')")
    launch(new, "original", image)
    until("explicit legacy names resume the original target receipt",
          lambda: rows() == "1,2,3" and receipt("rivomesh_v3") == (before[0], 2))
    launch(peer_new, "defaults", image)
    until("fresh task creates the default namespaces alongside existing data",
          lambda: rows("default_copy") == "1,2,3" and schema_exists()
          and target("SELECT COUNT(*) FROM sync_meta.rm_sink_job WHERE pipeline_id='orders_defaults'") == "1")
    assert sql("SELECT COUNT(*) FROM sync_log.rm_job WHERE pipeline_id='orders_defaults'") == "1"
    assert receipt("rivomesh_v3") == (before[0], 2)


with tempfile.TemporaryDirectory(prefix="rivomesh-journal-migration-") as temp:
    fixture = Path(temp)
    task = dict(formatVersion=1,pipelineId="orders",nodeId="migration-fixture",
        source=dict(type="MYSQL",host="source",clusterId="fixture-source",topology="AUTO",
                    username="root",password=password,serverId=19112),
        databases=["sales"],chunkSize=10,leaseMillis=10000,heartbeatMillis=1000,
        journal=dict(mode="LOCAL",namespace="rivomesh_v3",path="/fixture/original"),
        targets=[dict(id="pg",product="POSTGRESQL",url="jdbc:postgresql://sink:5432/test?sslmode=disable",
                      username="postgres",password=password,metadataSchema="sync_meta",mappings=dict(sales="replica"))])
    if (args.external_postgres or args.external_gauss or args.external_mysql or args.postgres_target_rename
            or args.postgres_ownership_rename or args.mysql_target_rename or analytical_receipt):
        task["journal"] = dict(mode="EXTERNAL", product="POSTGRESQL", namespace="sync_log",
                               url="jdbc:postgresql://sink:5432/test?sslmode=disable",
                               username="postgres", password=password)
        if args.assigned_writer:
            task["journal"]["writerAssignment"] = str(uuid.uuid4())
        if args.external_gauss:
            task["journal"].update(product="GAUSS", url="jdbc:postgresql://journal:5432/sync_test?sslmode=disable",
                                   username="sync_test", password=gauss_password)
        if args.external_mysql:
            task["journal"].update(product="MYSQL", url="jdbc:mysql://journal:3306/?useSSL=false&allowPublicKeyRetrieval=true",
                                   username="root", password=password)
        if args.mysql_target_rename:
            task["targets"][0].update(id="mysql", product="MYSQL", username="root",
                     url="jdbc:mysql://target_mysql:3306/?useSSL=false&allowPublicKeyRetrieval=true")
            if args.mysql_target_journal:
                task["journal"].update(product="MYSQL", username="root", url=task["targets"][0]["url"])
        candidate = task
    else:
        candidate = dict(task, journal=dict(mode="LOCAL", path="/fixture/candidate"))
    if args.clickhouse_receipt_rename:
        task["targets"][0].update(id="analytics",product="CLICKHOUSE",url="http://clickhouse:8123",
                                  username="sync_test",metadataSchema="warehouse_meta")
        if args.clickhouse_keeper:
            task["targets"][0]["clickhouse"] = {"keeperReplicas": 3}
        if args.clickhouse_changes_only:
            task["targets"][0]["syncMode"] = "INCREMENTAL_ONLY"
            task["targets"].append(dict(id="full_peer",product="POSTGRESQL",
                url="jdbc:postgresql://sink:5432/test?sslmode=disable",username="postgres",password=password,
                metadataSchema="full_meta",mappings={"sales": "full_copy"}))
    if args.doris_receipt_rename:
        task["targets"][0].update(id="analytics",product="DORIS",url="jdbc:mysql://doris:9030/?useSSL=false",
                                  username="root",password="",metadataSchema="warehouse_meta",
                                  doris=dict(loadUrl="http://doris:8040",replicas=1,buckets=1))
    if args.hive_receipt_rename:
        task["targets"][0].update(id="analytics",product="HIVE",url="jdbc:hive2://hive:10000/default;auth=noSasl",
                                  username="hive",password="",metadataSchema="warehouse_meta",
                                  hive=dict(acknowledgeIndexOmission=True))
    if args.same_task_targets:
        task["targets"].append(dict(task["targets"][0], id="pg_peer", mappings=dict(sales="peer_copy")))
    documents = {"original.json": task, "candidate.json": candidate}
    if analytical_receipt:
        documents["fresh-analytics.json"] = dict(task,pipelineId="orders_fresh",
                source=dict(task["source"],serverId=19116),
                targets=[dict(task["targets"][0],mappings={"sales":"fresh_copy"})])
        if args.analytical_rebuild:
            rebuilt = documents["fresh-analytics.json"]
            rebuilt["journal"] = dict(task["journal"], namespace="fresh_log")
            rebuilt["targets"][0]["metadataSchema"] = "fresh_meta"
    if args.external_defaults:
        task["journal"]["namespace"] = "rivomesh_v3"
        task["targets"][0]["metadataSchema"] = "rivomesh_v3"
        implicit_journal = {k:v for k,v in task["journal"].items() if k != "namespace"}
        implicit_target = {k:v for k,v in task["targets"][0].items() if k != "metadataSchema"}
        documents.update({
            "implicit-journal.json": dict(task, journal=implicit_journal),
            "implicit-target.json": dict(task, targets=[implicit_target]),
            "defaults.json": dict(task, pipelineId="orders_defaults", journal=implicit_journal,
                                  source=dict(task["source"], serverId=19115),
                                  targets=[dict(implicit_target, mappings={"sales":"default_copy"})]),
        })
    for filename,data in documents.items():
        path=fixture/filename
        path.write_text(json.dumps(data))
        path.chmod(0o600)
    if (args.shared_schema and not args.same_task_targets) or args.postgres_ownership_rename:
        peer = dict(task, pipelineId="orders_peer", source=dict(task["source"], serverId=19113),
                    targets=[dict(task["targets"][0], metadataSchema="peer_meta", mappings=dict(sales="peer_copy"))])
        if shared_target:
            peer["journal"] = dict(task["journal"], namespace="sync_log_peer")
            peer["targets"][0]["metadataSchema"] = "sync_meta"
            peer["targets"][0]["url"] += "&ApplicationName=peer-migration"
        if args.postgres_ownership_rename:
            peer["journal"] = dict(task["journal"], namespace="sync_log_peer")
            peer["databases"] = ["peer_sales"]
            peer["targets"][0]["mappings"] = {"peer_sales": "replica"}
        if shared_mysql_target:
            peer["journal"] = dict(task["journal"], namespace="sync_log" if args.mysql_target_journal else "sync_log_peer")
            if args.shared_ownership:
                peer["databases"] = ["peer_sales"]
                peer["targets"][0]["mappings"] = {"peer_sales": "replica"}
            else:
                peer["targets"][0]["metadataSchema"] = "sync_meta"
            peer["targets"][0]["url"] += "&connectionAttributes=migration:peer"
        path = fixture/"peer.json"
        path.write_text(json.dumps(peer))
        path.chmod(0o600)
    if shared_target:
        peer_task = task if args.same_task_targets else peer
        wrong_targets = [dict(item, url=item["url"].replace("/test?", "/wrong_target?")) for item in peer_task["targets"]]
        path = fixture/"wrong-database.json"
        path.write_text(json.dumps(dict(peer_task, targets=wrong_targets)))
        path.chmod(0o600)
    if shared_mysql_target:
        wrong_target = dict(peer["targets"][0], url=peer["targets"][0]["url"].replace("target_mysql", "source"))
        path = fixture/"wrong-database.json"
        path.write_text(json.dumps(dict(peer, targets=[wrong_target])))
        path.chmod(0o600)
    fresh = tag + "-fresh"
    if args.external_mysql:
        task_fresh = dict(task, pipelineId="orders_fresh", source=dict(task["source"], serverId=19114),
                          journal=dict(task["journal"], namespace="fresh_log"),
                          targets=[dict(task["targets"][0], metadataSchema="fresh_meta", mappings=dict(sales="fresh_copy"))])
        path = fixture/"fresh.json"
        path.write_text(json.dumps(task_fresh))
        path.chmod(0o600)
    def launch(container, name, selected_image):
        jar_mount = ("-v", str(args.test_artifact.resolve()) + ":/app/rivomesh.jar:ro") if args.test_artifact else ()
        docker("run","-d","--name",container,"--network",tag,"--no-healthcheck","--memory","900m",
               "--cpus","1","--user","0","-v",temp+":/fixture",*jar_mount,"--entrypoint","java",selected_image,
               "-Xmx256m","-XX:ActiveProcessorCount=2","-jar","/app/rivomesh.jar","run","/fixture/"+name+".json")
    def invoke(*arguments, selected_image=image, command_timeout=60):
        return docker("run","--rm","--network",tag,"--memory","512m","--cpus","1","--user","0",
                      "-v",temp+":/fixture","--entrypoint","java",selected_image,"-Xmx192m","-jar","/app/rivomesh.jar",
                      *arguments,allowed=True,timeout=command_timeout)
    def migration():
        return invoke("migrate-local-journal", "/fixture/original.json", "/fixture/candidate.json")
    def catalog(directory, namespace, prefix):
        statement = (
            "SELECT (SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA='"
            + namespace + "' AND TABLE_NAME='" + prefix + "job') AS JOB_TABLE, "
            "(SELECT COUNT(*) FROM INFORMATION_SCHEMA.INDEXES WHERE INDEX_SCHEMA='"
            + namespace + "' AND INDEX_NAME='" + prefix + "identity_hash') AS IDENTITY_INDEX"
        )
        return docker("run", "--rm", "--memory", "384m", "--cpus", "1", "--user", "0",
                      "-v", temp+":/fixture", "--entrypoint", "java", image, "-Xmx96m",
                      "-cp", "/app/rivomesh.jar", "org.h2.tools.Shell", "-url",
                      "jdbc:h2:file:/fixture/"+directory+"/rivomesh;IFEXISTS=TRUE;AUTO_SERVER=FALSE",
                      "-user", "", "-password", "", "-sql", statement)

    def keeper_compose(*command, ignore_errors=False):
        file = fixture/"keeper.json"
        result = subprocess.run(["docker", "compose", "-p", tag, "-f", str(file), *command],
                                env=dict(os.environ, RM_PG_PASSWORD=password), capture_output=True, text=True, timeout=120)
        if result.returncode and not ignore_errors:
            raise RuntimeError(redact(result.stderr))

    try:
        docker("network","create",tag)
        docker("run","-d","--name",mysql,"--network",tag,"--network-alias","source","--memory","768m","--cpus","1",
            "-e","MYSQL_ROOT_PASSWORD="+password,"-e","MYSQL_ROOT_HOST=%","mysql:8.4.13",
            "--server-id=1","--log-bin=mysql-bin","--binlog-format=ROW","--binlog-row-image=FULL",
            "--gtid-mode=ON","--enforce-gtid-consistency=ON","--log-replica-updates=ON","--binlog-transaction-compression=OFF",
            "--innodb-buffer-pool-size=64M","--performance-schema=OFF")
        docker("run","-d","--name",pg,"--network",tag,"--network-alias","sink","--memory","384m","--cpus","1",
            "-e","POSTGRES_PASSWORD="+password,"-e","POSTGRES_DB=test","postgres:17.12")
        if args.clickhouse_receipt_rename:
            if args.clickhouse_keeper:
                topology = {"services": {}, "networks": {"default": {"external": True, "name": tag}}}
                clickhouse_keeper_fixture.configure(fixture, topology)
                for replica in clickhouse_keeper_fixture.REPLICAS:
                    topology["services"][replica]["container_name"] = tag+"-"+replica
                (fixture/"keeper.json").write_text(json.dumps(topology))
                keeper_compose("up", "-d", *clickhouse_keeper_fixture.KEEPERS, *clickhouse_keeper_fixture.REPLICAS)
                for replica in clickhouse_keeper_fixture.REPLICAS:
                    def run_on_replica(statement):
                        return docker("exec", tag+"-"+replica, "sh", "-ec",
                            'exec clickhouse-client --user sync_test --password "$CLICKHOUSE_PASSWORD" --query "$1"',
                            "clickhouse-client", statement)
                    until("ClickHouse replica "+replica+" is ready", lambda: run_on_replica("SELECT 1")=="1")
                    for database in ("warehouse_meta", "replica", "fresh_copy"):
                        run_on_replica(f"CREATE DATABASE {database} ENGINE=Replicated('/rivomesh/{database}','one','{replica}')")
            else:
                docker("run", "-d", "--name", clickhouse, "--network", tag, "--network-alias", "clickhouse",
                       "--memory", "1800m", "-e", "CLICKHOUSE_USER=sync_test",
                       "-e", "CLICKHOUSE_PASSWORD="+password, "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1",
                       "clickhouse/clickhouse-server:25.8.33.6")
            until("ClickHouse is ready", lambda: docker("exec", clickhouse, "sh", "-ec",
                        'exec clickhouse-client --user sync_test --password "$CLICKHOUSE_PASSWORD" --query "SELECT 1"') == "1")
        if args.doris_receipt_rename:
            docker("run", "-d", "--name", doris, "--network", tag, "--network-alias", "doris", "--memory", "6g",
                   "--cpus", "3", "-e", "FE_HEAP=768m", "-e", "BE_HEAP=256m", "-e", "BE_CONFIG_EXTRA=mem_limit = 2g",
                   "-v", "/opt/apache-doris/fe/doris-meta", "-v", "/opt/apache-doris/be/storage",
                   "apache/doris:all-in-one-4.1.3")
            def backend_ready():
                catalog = doris_sql("SHOW BACKENDS", headings=True).splitlines()
                if not catalog:
                    return False
                headings, *backends = catalog
                alive = headings.split("\t").index("Alive")
                return any(row.split("\t")[alive] == "true" for row in backends)
            until("Doris backend is alive", backend_ready)
        if args.hive_receipt_rename:
            hive_image="apache/hive:4.0.1"
            hive_config=Path(__file__).resolve().parent/"hive/hive-site.xml"
            hive_mounts=("-v", f"{hive_meta}:/opt/hive/rivomesh-meta",
                         "-v", f"{hive_data}:/opt/hive/data/warehouse",
                         "-v", str(hive_config)+":/opt/hive/conf/hive-site.xml:ro")
            docker("run", "--rm", "--user", "root", *hive_mounts, "--entrypoint", "bash", hive_image, "-euc",
                   "chown -R hive:hive /opt/hive/rivomesh-meta /opt/hive/data/warehouse; "
                   "su hive -s /bin/bash -c 'schematool -dbType derby -initSchema'")
            docker("run", "-d", "--name", hive, "--network", tag, "--network-alias", "hive", "--memory", "5g",
                   "--cpus", "3", *hive_mounts, "--tmpfs", "/run/rivomesh-hive:rw,nosuid,nodev,noexec,size=64k,mode=1777",
                   "-e", "SERVICE_NAME=hiveserver2", "-e", "IS_RESUME=true", "-e", "HADOOP_HEAPSIZE=1536",
                   "-e", "HADOOP_CLIENT_OPTS=-Xmx1536m", "-e", "HIVESERVER2_PID_DIR=/run/rivomesh-hive", hive_image)
            until("HiveServer2 is ready", lambda: hive_sql("SELECT 1") == "1", 240)
        if args.gauss_developer_image:
            docker("image", "inspect", args.gauss_developer_image)
            secret = fixture/"developer-password"
            secret.write_text(gauss_password+"\n")
            secret.chmod(0o600)
            docker("run", "-d", "--pull=never", "--name", gauss, "--network", tag,
                   "--network-alias", "journal", "--memory", "2600m", "--shm-size", "512m",
                   "-v", str(secret)+":/run/secrets/db-password:ro", "-v", "/data",
                   args.gauss_developer_image)
            until("GaussDB Developer Edition accepts connections",
                  lambda: journal_sql("SELECT 1", "postgres") == "1", 600)
            journal_sql(f"CREATE USER sync_test WITH PASSWORD '{gauss_password}'", "postgres")
            journal_sql("CREATE DATABASE sync_test OWNER sync_test DBCOMPATIBILITY 'B'", "postgres")
            print("External journal", journal_sql("SELECT version()"), "mode", journal_sql("SHOW sql_compatibility"), flush=True)
        elif args.external_gauss:
            docker("run", "-d", "--name", gauss, "--network", tag, "--network-alias", "journal", "--memory", "2600m",
                   "--shm-size", "512m", "-e", "GS_PASSWORD="+gauss_password, "-e", "GS_DB=sync_test",
                   "-e", "GS_USERNAME=sync_test", "-e", "GS_HOST_AUTH_METHOD=sha256", "-e",
                   "OTHER_PG_CONF=password_encryption_type = 2", "opengauss/opengauss-server:latest")
            until("openGauss journal accepts connections",
                  lambda: journal_sql("SELECT version()") if docker("exec", gauss, "cat", "/proc/1/comm") == "gaussdb" else None)
        if args.external_mysql:
            docker("run", "-d", "--name", mysql_journal, "--network", tag, "--network-alias", "journal",
                   "--memory", "768m", "--cpus", "1", "-e", "MYSQL_ROOT_PASSWORD="+password,
                   "-e", "MYSQL_ROOT_HOST=%", "mysql:"+args.mysql_journal_version,
                   "--innodb-buffer-pool-size=64M", "--performance-schema=OFF")
            version = until("external MySQL journal is ready", lambda: mysql_query(mysql_journal, "SELECT VERSION()"))
            print("External journal", version, flush=True)
        if args.mysql_target_rename:
            docker("run", "-d", "--name", mysql_sink, "--network", tag, "--network-alias", "target_mysql",
                   "--memory", "768m", "--cpus", "1", "-e", "MYSQL_ROOT_PASSWORD="+password,
                   "-e", "MYSQL_ROOT_HOST=%", "mysql:"+args.mysql_target_version,
                   "--innodb-buffer-pool-size=64M", "--performance-schema=OFF")
            version = until("MySQL target is ready", lambda: mysql_query(mysql_sink, "SELECT VERSION()"))
            print("MySQL target", version, flush=True)
        until("MySQL 8.4.13 is ready",lambda:source("SELECT @@version")=="8.4.13")
        until("PostgreSQL accepts connections",lambda:docker("exec",pg,"pg_isready","-U","postgres","-d","test").endswith("accepting connections"))
        if shared_target:
            target("CREATE DATABASE wrong_target")
        source("CREATE DATABASE sales; CREATE TABLE sales.items(id INT PRIMARY KEY,note VARCHAR(50)); INSERT INTO sales.items VALUES(1,'snapshot')")
        if args.postgres_ownership_rename or args.shared_ownership:
            source("CREATE DATABASE peer_sales; CREATE TABLE peer_sales.invoices(id INT PRIMARY KEY,note VARCHAR(50));"
                   " INSERT INTO peer_sales.invoices VALUES(1,'snapshot')")
        if args.assigned_writer:
            enrolled = invoke("init-writer", "/fixture/original.json", selected_image=args.legacy_image)
            assert enrolled.returncode == 0, redact(enrolled.stderr)
            if args.shared_schema:
                enrolled = invoke("init-writer", "/fixture/peer.json", selected_image=args.legacy_image)
                assert enrolled.returncode == 0, redact(enrolled.stderr)
        launch(old,"fresh-analytics" if args.analytical_fresh_only else "original",args.legacy_image or image)
        if analytical_receipt:
            verify_analytical_receipt_migration(invoke, launch)
            raise SystemExit(0)
        if args.external_defaults:
            verify_external_defaults(invoke, launch)
            raise SystemExit(0)
        if args.mysql_target_rename:
            if shared_mysql_target:
                mysql_shared_target_migration(invoke, lambda: launch(peer_old, "peer", args.legacy_image),
                                              lambda: launch(new, "candidate", image),
                                              lambda: launch(peer_new, "peer", image))
            else:
                mysql_target_migration(invoke, lambda: launch(new, "candidate", image))
            raise SystemExit(0)
        until("snapshot reaches PostgreSQL",lambda:rows()=="1")
        if args.postgres_ownership_rename:
            launch(peer_old, "peer", args.legacy_image)
            until("peer snapshot reaches the shared business schema", lambda: rows("replica", "invoices") == "1")
            source("START TRANSACTION; INSERT INTO sales.items VALUES(2,'before-migration'); "
                   "INSERT INTO peer_sales.invoices VALUES(2,'before-migration'); COMMIT")
            until("two management schemas acknowledge a shared business transaction",
                  lambda: rows() == "1,2" and rows("replica", "invoices") == "1,2"
                  and receipt()[1] > 0 and receipt("peer_meta")[1] > 0)
            postgres_ownership_migration(receipt(), invoke, lambda: launch(new, "candidate", image),
                                         lambda: launch(peer_new, "peer", image))
            print(json.dumps(dict(resumedSequence=receipt()[1], peerSequence=receipt("peer_meta")[1], rows=rows())))
            raise SystemExit(0)
        if args.shared_schema and not args.same_task_targets:
            launch(peer_old, "peer", args.legacy_image or image)
        if args.shared_schema:
            until("the peer snapshot reaches its own target schema", lambda: rows("peer_copy") == "1")
        source("INSERT INTO sales.items VALUES(2,'before-migration')")
        main_subscription = ("orders", "pg") if shared_target else None
        until("first CDC transaction carries a native acknowledgment",
              lambda: rows() == "1,2" and receipt(subscription=main_subscription)[1] > 0)
        before=receipt(subscription=main_subscription)
        if args.gauss_bootstrap_only:
            assert journal_sql("SELECT count(*) FROM sync_log.rm_job WHERE pipeline_id='orders'") == "1"
            docker("stop", "--time", "20", old)
            until("the first GaussDB journal lease expires", lambda: journal_sql(
                "SELECT count(*) FROM sync_log.rm_job WHERE owner IS NOT NULL"
                " AND lease_until>EXTRACT(EPOCH FROM clock_timestamp())*1000") == "0")
            source("INSERT INTO sales.items VALUES(3,'during-journal-restart')")
            launch(new, "candidate", image)
            until("the existing GaussDB schema and original GTID survive a Worker restart",
                  lambda: rows() == "1,2,3" and receipt() == (before[0], before[1]+1))
            raise SystemExit(0)
        if args.shared_schema:
            peer_schema = "sync_meta" if shared_target else "peer_meta"
            peer_subscription = ("orders", "pg_peer") if args.same_task_targets else ("orders_peer", "pg") if shared_target else None
            until("the peer records an independent target acknowledgment",
                  lambda: rows("peer_copy") == "1,2" and receipt(peer_schema, peer_subscription)[1] > 0)
        if args.external_postgres or args.external_gauss:
            external_migration(before, invoke, lambda: launch(new, "candidate", image), lambda: launch(peer_new, "peer", image))
            print(json.dumps(dict(beforeSequence=before[1],resumedSequence=receipt()[1],rows=rows())))
            raise SystemExit(0)
        if args.postgres_target_rename:
            postgres_target_migration(before, invoke, lambda: launch(new, "candidate", image),
                                      lambda: launch(peer_new, "peer", image))
            print(json.dumps(dict(beforeSequence=before[1],resumedSequence=receipt(subscription=main_subscription)[1],rows=rows())))
            raise SystemExit(0)
        if args.external_mysql:
            mysql_migration(before, invoke, lambda: launch(new, "candidate", image),
                            lambda: launch(peer_new, "peer", image), lambda: launch(fresh, "fresh", image))
            print(json.dumps(dict(beforeSequence=before[1],resumedSequence=receipt()[1],rows=rows())))
            raise SystemExit(0)
        blocked=migration()
        assert blocked.returncode and "LOCAL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED" in blocked.stderr
        assert not (fixture/"candidate").exists()
        print("PASS active Worker blocks the offline copy",flush=True)
        docker("stop","--time","20",old)
        assert receipt()==before
        source("INSERT INTO sales.items VALUES(3,'during-offline-cutover')")
        for attempt in range(8):
            copy_result=migration()
            if copy_result.returncode==0 or "LOCAL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED" not in copy_result.stderr:
                break
            assert not (fixture/"candidate").exists()
            time.sleep(2)
        assert copy_result.returncode==0,redact(copy_result.stderr)
        summary=json.loads(copy_result.stdout)
        assert summary["generation"]==before[0] and summary["lastSequence"]==before[1]
        assert summary["acknowledgments"]=={"pg":before[1]} and summary["toNamespace"]=="sync_log"
        assert (fixture/"original"/"rivomesh.mv.db").is_file()
        print("PASS copied journal preserves generation and physical target receipt",flush=True)
        expected_row = r"^1\s*\|\s*1\s*$"
        assert re.search(expected_row, catalog("original", "rivomesh_v3", "rm3_" if args.legacy_image else "rm_"), re.M)
        assert re.search(expected_row, catalog("candidate", "sync_log", "rm_"), re.M)
        assert re.search(r"^0\s*\|\s*0\s*$", catalog("candidate", "sync_log", "rm3_"), re.M)
        print("PASS source catalog is intact and candidate tables and indexes have unversioned names", flush=True)
        prepare_target(invoke, "candidate", "sync_meta")
        launch(new,"candidate",image)
        until("new Worker delivers the outage row from the original GTID",
              lambda: rows()=="1,2,3" and receipt()==(before[0],before[1]+1))
        print(json.dumps(dict(beforeSequence=before[1],resumedSequence=receipt()[1],rows=rows())))
    except (Exception, KeyboardInterrupt):
        services = [old, new]
        if analytical_receipt:
            receiver = hive if args.hive_receipt_rename else doris if args.doris_receipt_rename else clickhouse
            services.extend((peer_old, peer_new, receiver))
        if args.external_mysql:
            services.extend((fresh, mysql_journal))
        if args.external_gauss:
            services.append(gauss)
        for container in services:
            failure=docker("logs","--tail","24",container,allowed=True)
            print(redact(failure.stdout+failure.stderr),flush=True)
        raise
    finally:
        if args.clickhouse_keeper and (fixture/"keeper.json").exists():
            keeper_compose("down", "--volumes", "--remove-orphans", ignore_errors=True)
        docker("rm","-fv",old,new,peer_old,peer_new,pg,mysql,gauss,mysql_journal,mysql_sink,clickhouse,doris,hive,fresh,allowed=True)
        if args.hive_receipt_rename:
            docker("volume","rm",hive_meta,hive_data,allowed=True)
        docker("network","rm",tag,allowed=True)
