#!/usr/bin/env python3
"""Verify snapshot, CDC, restart and atomic handling of cross-encoding sync."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time


def command(*args, check=True, env=None):
    return subprocess.run(args, text=True, capture_output=True, check=check, env=env, timeout=55)


def wait_for(description, ready, log=None):
    deadline = time.monotonic() + 50
    while time.monotonic() < deadline:
        if ready():
            return
        time.sleep(0.2)
    raise AssertionError(f"{description}\n{log.read_text()[-6000:] if log else ''}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--java", default="java")
    parser.add_argument("--case", choices=("mysql", "postgresql", "both"), default="both")
    args = parser.parse_args()
    prefix = "rm-encoding-" + secrets.token_hex(4)
    secret = secrets.token_hex(20)
    env = dict(os.environ, MYSQL_ROOT_PASSWORD=secret, MYSQL_PWD=secret)
    cli = (args.java, "-Xmx256m", "-XX:ActiveProcessorCount=2", "-jar", str(args.artifact.resolve()))

    with ExitStack() as cleanup:
        root = Path(cleanup.enter_context(tempfile.TemporaryDirectory(prefix=prefix))).resolve()

        def container(engine, port, image, *options, flags=()):
            name = prefix + "-" + engine
            command("docker", "run", "--rm", "-d", "--pull=never", "--name", name,
                    "-p", f"127.0.0.1::{port}", *options, image, *flags, env=env)
            cleanup.callback(command, "docker", "stop", name, check=False)
            address = command("docker", "port", name, f"{port}/tcp").stdout.strip().rsplit(":", 1)[1]
            return name, int(address)

        pg, pg_port = container("pg", 5432, "postgres:17.12", "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                                flags=("postgres", "-c", "wal_level=logical"))

        def pg_sql(sql, database="postgres", check=True):
            return command("docker", "exec", "-e", "PGCLIENTENCODING=UTF8", pg,
                           "psql", "-U", "postgres", "-d", database, "-XqAt", "-v", "ON_ERROR_STOP=1",
                           "-c", sql, check=check).stdout.strip()

        wait_for("PostgreSQL readiness", lambda: pg_sql("SELECT 1", check=False) == "1")

        def endpoint(database):
            return f"jdbc:postgresql://127.0.0.1:{pg_port}/{database}?sslmode=disable"

        def target(label, database, source, **options):
            return {"id": label, "product": "POSTGRESQL", "url": endpoint(database), "username": "postgres",
                    "metadataSchema": label + "_meta", "mappings": {source: label}, **options}

        def task(name, source, namespace, targets):
            cfg = root / (name + ".json")
            cfg.touch(mode=0o600)
            cfg.write_text(json.dumps({
                "formatVersion": 1, "pipelineId": name, "nodeId": "character-sets",
                "databases": [namespace], "sourceTables": {namespace: ["items"]}, "source": source,
                "pollIntervalMillis": 100, "leaseMillis": 4000, "heartbeatMillis": 500,
                "journal": {"mode": "LOCAL", "path": str(root / name)}, "targets": targets
            }))
            check = command(*cli, "check", str(cfg), check=False, env=env)
            assert check.returncode == 0, check.stderr
            return cfg

        def start(cfg):
            path = cfg.with_suffix(".log")
            with path.open("ab") as log_file:
                worker = subprocess.Popen([*cli, "run", str(cfg)], stdout=log_file, stderr=subprocess.STDOUT, env=env)
            cleanup.callback(stop, worker)
            return worker

        def receipt(label, database):
            row = pg_sql("SELECT fingerprint,generation,stream_seq,transaction_hash "
                         f"FROM {label}_meta.rm_sink_job WHERE subscription_id='{label}'", database)
            fingerprint, generation, sequence, digest = row.split("|")
            assert len(fingerprint) == 64 and generation and len(digest) == 64, row
            return fingerprint, generation, int(sequence), digest

        if args.case in ("mysql", "both"):
            mysql, mysql_port = container("mysql", 3306, "mysql:8.4.13",
                                          "-e", "MYSQL_ROOT_PASSWORD", "-e", "MYSQL_ROOT_HOST=%",
                                          flags=("--server-id=194", "--log-bin=mysql-bin", "--gtid-mode=ON",
                                                 "--enforce-gtid-consistency=ON", "--binlog-row-image=FULL",
                                                 "--binlog-transaction-compression=OFF"))

            def mysql_sql(sql, check=True):
                return command("docker", "exec", "-e", "MYSQL_PWD", mysql, "mysql", "--protocol=TCP",
                               "-h127.0.0.1", "-uroot", "--default-character-set=utf8mb4", "-BN",
                               "-e", sql, check=check, env=env).stdout.strip()

            wait_for("MySQL readiness", lambda: mysql_sql("SELECT 1", check=False) == "1")
            mysql_sql("CREATE DATABASE sample; CREATE TABLE sample.items("
                      "id INT PRIMARY KEY, west VARCHAR(30) CHARACTER SET latin1, "
                      "wide VARCHAR(30) CHARACTER SET utf8mb4, bytes VARBINARY(10)); "
                      "INSERT INTO sample.items VALUES (1,_latin1 X'80818D8F909D20','世界',X'8081FF'),"
                      "(2,NULL,NULL,NULL);")
            cfg = task("mysql-to-utf8", {"type": "MYSQL", "host": "127.0.0.1", "port": mysql_port,
                       "username": "root", "password": "${MYSQL_ROOT_PASSWORD}", "serverId": 941766,
                       "clusterId": "encoding-mysql", "expectedVersion": "8.4"}, "sample",
                       [target("mysql_copy", "postgres", "sample")])
            worker = start(cfg)

            def verify_mysql(label):
                source = mysql_sql("SELECT id,COALESCE(HEX(CONVERT(west USING utf8mb4)),'NULL'),"
                                   "COALESCE(HEX(wide),'NULL'),COALESCE(HEX(bytes),'NULL') "
                                   "FROM sample.items ORDER BY id").replace("\t", "|").lower()
                query = "SELECT id,COALESCE(encode(convert_to(west,'UTF8'),'hex'),'NULL')," \
                        "COALESCE(encode(convert_to(wide,'UTF8'),'hex'),'NULL')," \
                        "COALESCE(encode(bytes,'hex'),'NULL') FROM mysql_copy.items ORDER BY id"
                if label == "snapshot":
                    assert source.startswith("1|e282acc281c28dc28fc290c29d20|"), source
                try:
                    wait_for(label, lambda: pg_sql(query, check=False).lower() == source, cfg.with_suffix(".log"))
                except AssertionError as failure:
                    raise AssertionError(f"{failure}\nExpected {source}\nActual {pg_sql(query, check=False)}") from failure

            verify_mysql("snapshot")
            mysql_sql("START TRANSACTION; UPDATE sample.items SET west=_latin1 X'9D908F8D8180',wide='增量' WHERE id=1;"
                      "DELETE FROM sample.items WHERE id=2;"
                      "INSERT INTO sample.items VALUES (3,_latin1 X'80E920',NULL,X'002080'); COMMIT;")
            verify_mysql("incremental")
            before = receipt("mysql_copy", "postgres")
            stop(worker)
            mysql_sql("UPDATE sample.items SET west=_latin1 X'819D20',wide='重启' WHERE id=3;")
            start(cfg)
            verify_mysql("restart")
            after = receipt("mysql_copy", "postgres")
            assert after[:2] == before[:2] and after[2] == before[2] + 1 and after[3] != before[3], (before, after)
            print("PASS MySQL latin1 and utf8mb4 to PostgreSQL UTF8, snapshot, CDC and durable restart", flush=True)

        if args.case in ("postgresql", "both"):
            pg_sql("CREATE DATABASE utf_copy")
            pg_sql("CREATE DATABASE latin_copy ENCODING 'LATIN1' LOCALE 'C' TEMPLATE template0")
            pg_sql("CREATE SCHEMA source; CREATE TABLE source.items(id integer PRIMARY KEY, note varchar(40)); "
                   "INSERT INTO source.items VALUES (1,'café '),(2,NULL); "
                   "ALTER TABLE source.items REPLICA IDENTITY FULL; "
                   "CREATE PUBLICATION encoding_pub FOR TABLE source.items;")
            cfg = task("cross-encoding", {"type": "POSTGRESQL", "database": "postgres", "clusterId": "encoding-pg",
                       "username": "postgres", "postgresql": {"url": endpoint("postgres"),
                       "publication": "encoding_pub", "slotPrefix": "encoding"}}, "source",
                       [target("latin_copy", "latin_copy", "source", nativeTypeProfile="postgresql-scalar-v2"),
                        target("utf_copy", "utf_copy", "source", nativeTypeProfile="postgresql-scalar-v2")])

            def read_rows(table, database="postgres", check=True):
                return pg_sql("SELECT id,COALESCE(encode(convert_to(note,'UTF8'),'hex'),'NULL') "
                              f"FROM {table}.items ORDER BY id", database, check)

            def verify_pg(label):
                rows = read_rows("source")
                wait_for(label, lambda: read_rows("utf_copy", "utf_copy", check=False) == rows
                         and read_rows("latin_copy", "latin_copy", check=False) == rows, cfg.with_suffix(".log"))

            worker = start(cfg)
            verify_pg("snapshot")
            pg_sql("BEGIN; UPDATE source.items SET note='déjà vu ' WHERE id=1; "
                   "DELETE FROM source.items WHERE id=2; INSERT INTO source.items VALUES (3,'ño'); COMMIT;")
            verify_pg("incremental")
            first = receipt("latin_copy", "latin_copy")
            stop(worker)
            pg_sql("UPDATE source.items SET note='après ' WHERE id=3;")
            start(cfg)
            verify_pg("restart")
            before_fault = receipt("latin_copy", "latin_copy")
            assert before_fault[:2] == first[:2] and before_fault[2] == first[2] + 1
            previous_rows = read_rows("latin_copy", "latin_copy")
            pg_sql("BEGIN; UPDATE source.items SET note='should roll back' WHERE id=1; "
                   "INSERT INTO source.items VALUES (4,'汉'); COMMIT; "
                   "INSERT INTO source.items VALUES (5,'other target continued');")
            wait_for("unrepresentable text pauses the LATIN1 target",
                     lambda: "SQL_22P05" in cfg.with_suffix(".log").read_text(), cfg.with_suffix(".log"))
            wait_for("the UTF8 target continues", lambda: read_rows("utf_copy", "utf_copy") == read_rows("source"))
            assert read_rows("latin_copy", "latin_copy") == previous_rows
            assert receipt("latin_copy", "latin_copy") == before_fault
            print("PASS PostgreSQL UTF8 to LATIN1 with native types, restart and encoding error rollback", flush=True)


def stop(worker):
    if worker.poll() is None:
        worker.kill()
        worker.wait(timeout=15)


if __name__ == "__main__":
    main()
