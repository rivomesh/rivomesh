#!/usr/bin/env python3
"""Exercise the PostgreSQL primitives for an offline two-to-four hash split."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--postgres-bin", type=Path, required=True)
parser.add_argument("--psql", default="psql")
parser.add_argument("--staged", action="store_true", help="Exercise a synthetic cut with durable copy ranges above the one-shot budget")
args = parser.parse_args()

SETUP = """
CREATE SCHEMA target;
CREATE TABLE target.orders (id bigint PRIMARY KEY, note text, total integer NOT NULL) PARTITION BY HASH (id);
CREATE TABLE target.orders_p0 PARTITION OF target.orders FOR VALUES WITH (MODULUS 2, REMAINDER 0);
CREATE TABLE target.orders_p1 PARTITION OF target.orders FOR VALUES WITH (MODULUS 2, REMAINDER 1);
CREATE INDEX orders_total ON target.orders (total);
CREATE VIEW target.summary AS SELECT count(*) AS count, sum(total) AS total FROM target.orders;
INSERT INTO target.orders SELECT id, CASE WHEN id % 7 <> 0 THEN id || ' order' END, id * id
  FROM generate_series(-128, 128) id;
CREATE TABLE target.unrelated (id integer PRIMARY KEY);
CREATE SCHEMA proof;
CREATE TABLE proof.cut (generation text, sequence bigint, snapshot_id text, fingerprint text);
INSERT INTO proof.cut VALUES ('original-generation', 14, 'original-snapshot', 'before');
CREATE TABLE proof.layout (parent_oid oid, leaves oid[]);
INSERT INTO proof.layout SELECT 'target.orders'::regclass, array_agg(inhrelid ORDER BY inhrelid)
  FROM pg_inherits WHERE inhparent='target.orders'::regclass;
"""

LOCK_TARGET = """
BEGIN;
SET LOCAL lock_timeout='1s';
SET LOCAL statement_timeout='10s';
LOCK TABLE ONLY target.orders, ONLY target.orders_p0, ONLY target.orders_p1 IN ACCESS EXCLUSIVE MODE NOWAIT;
"""

SPLIT = LOCK_TARGET + """
ALTER TABLE target.orders DETACH PARTITION target.orders_p0;
ALTER TABLE target.orders DETACH PARTITION target.orders_p1;
ALTER TABLE target.orders_p0 RENAME TO previous_p0;
ALTER TABLE target.orders_p1 RENAME TO previous_p1;
""" + "\n".join(
    f"CREATE TABLE target.orders_p{i} PARTITION OF target.orders FOR VALUES WITH (MODULUS 4, REMAINDER {i});"
    for i in range(4)
) + """
INSERT INTO target.orders (id,note,total)
  SELECT id,note,total FROM target.previous_p0 UNION ALL SELECT id,note,total FROM target.previous_p1;
DO $$
DECLARE mismatch boolean;
BEGIN
  WITH original AS (SELECT id,note,total FROM target.previous_p0 UNION ALL SELECT id,note,total FROM target.previous_p1),
       moved AS (SELECT id,note,total FROM target.orders)
  SELECT EXISTS ((SELECT * FROM original EXCEPT ALL SELECT * FROM moved) UNION ALL
                 (SELECT * FROM moved EXCEPT ALL SELECT * FROM original)) INTO mismatch;
  IF mismatch THEN RAISE EXCEPTION 'fixture data differs'; END IF;
END $$;
DROP TABLE target.previous_p0, target.previous_p1 RESTRICT;
UPDATE proof.cut SET fingerprint='after' WHERE fingerprint='before';
UPDATE proof.layout SET leaves=(SELECT array_agg(inhrelid ORDER BY inhrelid) FROM pg_inherits
  WHERE inhparent='target.orders'::regclass);
"""

LAYOUT = """
SELECT jsonb_build_object('parent','target.orders'::regclass::oid,'view','target.summary'::regclass::oid,
  'pkey','target.orders_pkey'::regclass::oid,'index','target.orders_total'::regclass::oid,
  'leaves',(SELECT jsonb_agg(jsonb_build_array(c.oid,c.relname,pg_get_expr(c.relpartbound,c.oid)) ORDER BY c.relname)
    FROM pg_class c JOIN pg_inherits i ON i.inhrelid=c.oid WHERE i.inhparent='target.orders'::regclass),
  'cut',(SELECT to_jsonb(c) FROM proof.cut c),'layout',(SELECT to_jsonb(l) FROM proof.layout l),
  'rows',(SELECT md5(jsonb_agg(to_jsonb(o) ORDER BY id)::text) FROM target.orders o),
  'summary',(SELECT to_jsonb(s) FROM target.summary s));
"""

def exercise_staged(sql, start_transaction, restart):
    sql("""
        INSERT INTO target.orders SELECT n, CASE WHEN n%7<>0 THEN repeat(md5(n::text),26) END, n
          FROM generate_series(1000,200999) n;
        CREATE SCHEMA replacement;
        CREATE TABLE proof.copy_ranges (low_id bigint PRIMARY KEY, high_id bigint, rows bigint, digest text);
        CREATE TABLE proof.staged_layout (parent oid, original oid[], replacement oid[]);
        INSERT INTO proof.staged_layout SELECT parent_oid,leaves,NULL FROM proof.layout;
        CREATE ROLE stage_reader LOGIN;
        REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;
        SET synchronous_commit=on;
        """ + "\n".join(f"""
        CREATE TABLE replacement.orders_p{i} (LIKE target.orders INCLUDING ALL);
        ALTER TABLE replacement.orders_p{i} ADD CONSTRAINT reshape_bucket
          CHECK (pg_catalog.satisfies_hash_partition('target.orders'::regclass,4,{i},id));
        """ for i in range(4)) + """
        CREATE VIEW proof.staged_rows AS
        """ + " UNION ALL ".join(f"SELECT * FROM replacement.orders_p{i}" for i in range(4)) + ";")
    before = sql("SELECT 'target.orders'::regclass::oid,'target.orders_pkey'::regclass::oid,"
                 "'target.orders_total'::regclass::oid,'target.summary'::regclass::oid;")
    size = int(sql("SELECT sum(octet_length(to_jsonb(o)::text)) FROM target.orders o;"))
    assert size > 128 * 1024**2

    def copy_rows(low, high):
        return "\n".join(f"""
            INSERT INTO replacement.orders_p{i} (id,note,total)
            SELECT id,note,total FROM target.orders
            WHERE id BETWEEN {low} AND {high}
              AND pg_catalog.satisfies_hash_partition('target.orders'::regclass,4,{i},id);
            """ for i in range(4))

    def verify_rows(low, high):
        return f"""
            WITH a AS (SELECT id,note,total FROM target.orders WHERE id BETWEEN {low} AND {high}),
                 b AS (SELECT id,note,total FROM proof.staged_rows WHERE id BETWEEN {low} AND {high})
            SELECT NOT EXISTS ((SELECT * FROM a EXCEPT ALL SELECT * FROM b)
                               UNION ALL (SELECT * FROM b EXCEPT ALL SELECT * FROM a));
            """

    def range_proof(low, high):
        return f"""
            SELECT {low},{high},count(*),encode(sha256(convert_to(coalesce(
               string_agg(encode(sha256(convert_to(to_jsonb(r)::text,'UTF8')),'hex'),'' ORDER BY id)
               ,''),'UTF8')),'hex')
              FROM proof.staged_rows r WHERE id BETWEEN {low} AND {high};
            """

    def verify_receipt(low, high):
        observed = sql(range_proof(low,high))
        retained = sql(f"SELECT * FROM proof.copy_ranges WHERE low_id={low};")
        return observed==retained and sql(verify_rows(low,high))=="t"

    ranges = [(n, min(n+9999,200999)) for n in range(-128,201000,10000)]
    first = ranges[0]
    sql("BEGIN; SET LOCAL synchronous_commit=on;" + copy_rows(*first)
        + "INSERT INTO proof.copy_ranges " + range_proof(*first) + "COMMIT;")
    active = start_transaction("hash-staged-copy", "BEGIN;" + copy_rows(*ranges[1]))
    restart()
    assert active.wait(timeout=10) != 0
    assert sql("SELECT count(*) FROM proof.copy_ranges;") == "1"
    assert verify_receipt(*first)
    assert sql(f"SELECT count(*) FROM proof.staged_rows WHERE id BETWEEN {ranges[1][0]} AND {ranges[1][1]};") == "0"
    assert sql("SELECT NOT has_database_privilege('stage_reader','postgres','CONNECT');") == "t"
    print("PASS immediate PostgreSQL restart preserves completed copy ranges and rolls back an incomplete range", flush=True)

    bucket = int(sql("SELECT i FROM generate_series(0,3) i WHERE "
                     "pg_catalog.satisfies_hash_partition('target.orders'::regclass,4,i,-128::bigint);"))
    sql(f"UPDATE replacement.orders_p{bucket} SET note='changed' WHERE id=-128;")
    assert not verify_receipt(*first)
    sql(f"UPDATE replacement.orders_p{bucket} SET note=(SELECT note FROM target.orders WHERE id=-128) WHERE id=-128;")
    assert verify_receipt(*first)
    print("PASS a changed staged row fails the retained range receipt before publication", flush=True)

    for low, high in ranges[1:]:
        sql("BEGIN; SET LOCAL synchronous_commit=on;" + copy_rows(low,high)
            + "INSERT INTO proof.copy_ranges " + range_proof(low,high) + "COMMIT;")
    assert all(verify_receipt(low,high) for low,high in ranges)
    assert sql("SELECT count(*),sum(rows) FROM proof.copy_ranges;") == f"{len(ranges)}|200257"
    sql("UPDATE proof.staged_layout SET replacement=ARRAY["+
        ",".join(f"'replacement.orders_p{i}'::regclass::oid" for i in range(4))+"];")

    publish = LOCK_TARGET + """
        SET LOCAL synchronous_commit=on;
        ALTER TABLE target.orders DETACH PARTITION target.orders_p0;
        ALTER TABLE target.orders DETACH PARTITION target.orders_p1;
        DROP TABLE target.orders_p0,target.orders_p1 RESTRICT;
        """ + "\n".join(f"""
        ALTER TABLE replacement.orders_p{i} SET SCHEMA target;
        ALTER TABLE target.orders ATTACH PARTITION target.orders_p{i} FOR VALUES WITH (MODULUS 4, REMAINDER {i});
        """ for i in range(4)) + """
        UPDATE proof.cut SET fingerprint='after' WHERE fingerprint='before';
        UPDATE proof.layout SET leaves=(SELECT replacement FROM proof.staged_layout);
        """
    interrupted = start_transaction("hash-staged-publish", publish)
    restart()
    assert interrupted.wait(timeout=10) != 0
    assert sql("SELECT fingerprint FROM proof.cut;") == "before"
    assert sql("SELECT array_agg(inhrelid ORDER BY inhrelid)=(SELECT original FROM proof.staged_layout)"
               " FROM pg_inherits WHERE inhparent='target.orders'::regclass;") == "t"
    assert all(verify_receipt(low,high) for low,high in ranges)
    start = time.monotonic()
    sql(publish + "COMMIT;")
    elapsed = time.monotonic() - start
    restart()
    assert sql("SELECT fingerprint,sequence,generation,snapshot_id FROM proof.cut;") == "after|14|original-generation|original-snapshot"
    assert sql("SELECT 'target.orders'::regclass::oid,'target.orders_pkey'::regclass::oid,"
               "'target.orders_total'::regclass::oid,'target.summary'::regclass::oid;") == before
    assert sql("SELECT array_agg(inhrelid ORDER BY inhrelid)=(SELECT replacement FROM proof.staged_layout)"
               " FROM pg_inherits WHERE inhparent='target.orders'::regclass;") == "t"
    assert sql("SELECT count(*) FROM target.orders;") == "200257"
    print(f"PASS staged native SQL publication retains the parent, indexes, view and synthetic cut. "
          f"Rows=200257 canonicalBytes={size} publishSeconds={elapsed:.3f}", flush=True)

with tempfile.TemporaryDirectory(prefix="rm-ux14-hash-", dir="/tmp") as directory, ExitStack() as cleanup:
    root = Path(directory).resolve()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    subprocess.run([args.postgres_bin / "initdb", "-D", root / "pg", "-A", "trust", "-U", "postgres", "--no-locale", "-E", "UTF8"],
                   check=True, capture_output=True, timeout=45)
    log = cleanup.enter_context((root / "postgres.log").open("wb"))
    server_command = [args.postgres_bin / "postgres", "-D", root / "pg", "-h", "127.0.0.1", "-p", str(port),
                      "-k", root, "-c", "wal_level=logical", "-c", "shared_buffers=16MB"]
    postgres = subprocess.Popen(server_command, stdout=log, stderr=log)

    def stop(process):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=8)

    cleanup.callback(stop, postgres)
    psql = [args.psql, "-h", "127.0.0.1", "-p", str(port), "-U", "postgres", "-d", "postgres", "-XqAt",
            "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose", "-f", "-"]

    def sql(statement, expected_error=None):
        result = subprocess.run(psql, input=statement, capture_output=True, text=True, timeout=12)
        if expected_error is None:
            assert result.returncode == 0, result.stderr
        else:
            assert result.returncode != 0 and expected_error in result.stderr, result.stderr
        return result.stdout.strip()

    def wait_sql(statement, expected):
        until = time.monotonic() + 12
        while time.monotonic() < until:
            try:
                if sql(statement) == expected:
                    return
            except AssertionError:
                if postgres.poll() is not None:
                    raise
            time.sleep(0.05)
        raise AssertionError((statement, expected))

    def start_transaction(name, statement):
        process = subprocess.Popen(psql, env=dict(os.environ, PGAPPNAME=name), stdin=subprocess.PIPE,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        cleanup.callback(stop, process)
        with process.stdin as stream:
            stream.write(statement + "\nSELECT pg_sleep(40);\nCOMMIT;\n")
        try:
            wait_sql(f"SELECT count(*) FROM pg_stat_activity WHERE application_name='{name}' AND wait_event='PgSleep';", "1")
        except AssertionError:
            if process.poll() is not None:
                raise AssertionError(process.stderr.read()) from None
            raise
        return process

    def interrupt(name, process):
        assert sql(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='{name}';") == "t"
        assert process.wait(timeout=10) != 0, process.stderr.read()

    def restart():
        global postgres
        postgres.send_signal(signal.SIGQUIT)
        postgres.wait(timeout=10)
        postgres = subprocess.Popen(server_command, stdout=log, stderr=log)
        cleanup.callback(stop, postgres)
        wait_sql("SELECT 1;","1")

    wait_sql("SELECT 1;", "1")
    assert 170000 <= int(sql("SHOW server_version_num;")) < 180000
    print("PostgreSQL", sql("SHOW server_version;"), flush=True)
    sql(SETUP)
    if args.staged:
        exercise_staged(sql, start_transaction, restart)
        raise SystemExit(0)
    before = json.loads(sql(LAYOUT))

    writer = start_transaction("hash-old-writer", "BEGIN; UPDATE target.orders_p0 SET note='held' WHERE id >= 0;")
    sql(LOCK_TARGET + "COMMIT;", expected_error="55P03")
    interrupt("hash-old-writer", writer)
    assert json.loads(sql(LAYOUT)) == before
    print("PASS a previously opened leaf writer prevents starting the split", flush=True)

    sql("CREATE VIEW target.leaf_dependency AS SELECT id FROM target.orders_p0;")
    sql(SPLIT + "COMMIT;", expected_error="2BP01")
    assert json.loads(sql(LAYOUT)) == before
    sql("DROP VIEW target.leaf_dependency;")
    print("PASS a direct leaf view blocks DROP RESTRICT and rolls back the whole split", flush=True)

    sql("CREATE PUBLICATION leaf_publication FOR TABLE target.orders_p0;")
    assert sql("SELECT count(*) FROM pg_publication_rel WHERE prrelid='target.orders_p0'::regclass;") == "1"
    assert sql("BEGIN; DROP TABLE target.orders_p0 RESTRICT; SELECT count(*) FROM pg_publication_rel; ROLLBACK;") == "0"
    sql("DROP PUBLICATION leaf_publication;")
    assert json.loads(sql(LAYOUT)) == before
    print("PASS publication membership needs an explicit admission check before leaf replacement", flush=True)

    coordinator = start_transaction("hash-reshape", SPLIT)
    for table in ("orders", "orders_p0", "orders_p1"):
        sql(f"SET lock_timeout='100ms'; UPDATE target.{table} SET note='external' WHERE id=1;", expected_error="55P03")
    sql("INSERT INTO target.unrelated VALUES (1);")
    interrupt("hash-reshape", coordinator)
    assert json.loads(sql(LAYOUT)) == before
    print("PASS reshape blocks parent and leaf writers, and loss before commit restores topology, rows and receipts", flush=True)

    sql(SPLIT + "COMMIT;")
    after = json.loads(sql(LAYOUT))
    for key in ("parent", "view", "pkey", "index", "rows", "summary"):
        assert after[key] == before[key], key
    assert after["cut"] == dict(before["cut"], fingerprint="after")
    assert after["layout"]["parent_oid"] == before["layout"]["parent_oid"]
    assert len(after["layout"]["leaves"]) == 4 and not set(before["layout"]["leaves"]) & set(after["layout"]["leaves"])
    assert [row[2] for row in after["leaves"]] == [f"FOR VALUES WITH (modulus 4, remainder {i})" for i in range(4)]
    assert sql("SELECT count(DISTINCT tableoid) FROM target.orders;") == "4"
    assert sql("SELECT count(*) FROM pg_inherits i JOIN pg_index k ON i.inhrelid=k.indexrelid "
               "WHERE i.inhparent IN ('target.orders_pkey'::regclass,'target.orders_total'::regclass) AND k.indisvalid;") == "8"
    print("PASS one commit preserves parent/view/index identities and exact rows while replacing both leaves and publishing receipts", flush=True)
