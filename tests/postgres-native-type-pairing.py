#!/usr/bin/env python3
"""Exercise PostgreSQL native target mappings and restart across application versions."""
import argparse
import json
from pathlib import Path
import secrets
import subprocess
import tempfile
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--baseline-artifact", type=Path, help="Build that supports the integer-only Boolean option")
    parser.add_argument("--image", default="postgres:17.12")
    parser.add_argument("--psql", default="psql")
    parser.add_argument("--java", default="java")
    parser.add_argument("--rollback-check", action="store_true", help="Replay new writes on the baseline, then upgrade again")
    parser.add_argument("--snapshot-cuts", action="store_true", help="Interrupt the test Worker before delivery and before ACK")
    args = parser.parse_args()
    if args.rollback_check and (not args.baseline_artifact or args.baseline_artifact.samefile(args.artifact)):
        parser.error("--rollback-check requires a separate --baseline-artifact")

    with tempfile.TemporaryDirectory(prefix="rm-native-pair-", dir="/tmp") as temporary:
        root = Path(temporary).resolve()
        container = "rivomesh-native-pair-" + secrets.token_hex(6)
        workers = {}

        def docker(*options, check=True):
            return subprocess.run(["docker", *options], text=True, capture_output=True, check=check, timeout=60).stdout.strip()

        def sql(statement, database="postgres"):
            return subprocess.run([args.psql, "-XqAtw", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1",
                                   "-p", str(port), "-U", "postgres", "-d", database, "-c", statement],
                                  capture_output=True, text=True, timeout=10)

        def require_sql(statement, database="postgres"):
            result = sql(statement, database)
            assert result.returncode == 0, result.stderr
            return result.stdout.strip()

        def stop_worker(config, abrupt=False):
            worker = workers.pop(config, None)
            if worker is None or worker.poll() is not None:
                return
            if abrupt:
                worker.kill()
            else:
                worker.terminate()
            try:
                worker.wait(timeout=15)
            except subprocess.TimeoutExpired:
                worker.kill()
                worker.wait(timeout=10)

        try:
            docker("run", "-d", "--name", container, "-p", "127.0.0.1::5432",
                   "-e", "POSTGRES_HOST_AUTH_METHOD=trust", args.image, "postgres", "-c", "wal_level=logical")
            port = int(docker("port", container, "5432/tcp").rsplit(":", 1)[1])
            deadline = time.monotonic() + 30
            while sql("SELECT 1").returncode != 0:
                if time.monotonic() >= deadline:
                    raise AssertionError(docker("logs", container))
                time.sleep(0.2)
            require_sql("CREATE DATABASE warehouse")
            require_sql("CREATE SCHEMA sales; CREATE TABLE sales.orders("
                        "id integer PRIMARY KEY, units smallint, score bigint, "
                        "description varchar(5000), note varchar, price numeric(12,4), "
                        "rounded numeric(4,-2), fraction numeric(2,4)); "
                        "ALTER TABLE sales.orders REPLICA IDENTITY FULL; "
                        "INSERT INTO sales.orders VALUES"
                        "(1,-32768,9223372036854775807,repeat('汉',4200),'initial ',99999999.9999,153,0.0034),"
                        "(2,32767,10,'old',NULL,-0.0001,NULL,NULL); "
                        "CREATE PUBLICATION pair_publication FOR TABLE sales.orders;")

            def endpoint(database):
                return f"jdbc:postgresql://127.0.0.1:{port}/{database}?sslmode=disable"

            def target(label, **options):
                return {"id": label, "product": "POSTGRESQL", "url": endpoint("warehouse"), "username": "postgres",
                        "metadataSchema": f"{label}_meta", "mappings": {"sales": label}, **options}

            def task(name, targets):
                config = root / f"{name}.json"
                config.write_text(json.dumps({
                    "formatVersion": 1, "pipelineId": name, "nodeId": "native-pair", "databases": ["sales"],
                    "pollIntervalMillis": 100, "leaseMillis": 4000, "heartbeatMillis": 500,
                    "source": {"type": "POSTGRESQL", "database": "postgres", "clusterId": "type-pair",
                               "username": "postgres", "postgresql": {"url": endpoint("postgres"),
                                   "publication": "pair_publication", "slotPrefix": "type_pair"}},
                    "sourceTables": {"sales": ["orders"]}, "journal": {"mode": "LOCAL", "path": str(root / name)},
                    "targets": targets
                }))
                config.chmod(0o600)
                return config

            profile = "postgresql-scalar-v2"
            integer_config = task("type-pairing", [target("native_copy", preserveNativeTypes=True), target("legacy_copy")])
            scalar_config = task("type-pairing-scalar", [target("scalar_copy", nativeTypeProfile=profile)])
            shape_config = task("type-pairing-shape", [
                target("shape_check", nativeTypeProfile=profile, businessStructurePolicy="USE_EXISTING",
                       url=endpoint("warehouse") + "&unknownLength=4096")
            ])
            require_sql("CREATE SCHEMA shape_check; CREATE TABLE shape_check.orders("
                        "id integer PRIMARY KEY, units smallint, score bigint, "
                        "description varchar(5000), note varchar, price numeric(12,4), "
                        "rounded numeric(6,0), fraction numeric(4,4));", "warehouse")

            def check_shape(mismatch=None):
                result = subprocess.run([args.java, "-Xmx256m", "-jar", args.artifact, "check", shape_config],
                                        capture_output=True, text=True, timeout=40)
                if mismatch is None:
                    assert result.returncode == 0, result
                    for declaration in ("SMALLINT", "INTEGER", "VARCHAR(5000)", "VARCHAR", "NUMERIC(12,4)"):
                        assert declaration in result.stdout, result.stdout
                else:
                    assert result.returncode != 0 and "TARGET_COLUMN_TYPE_MISMATCH" in result.stderr, (mismatch, result)

            check_shape()
            for column, invalid, exact in (("id", "bigint", "integer"),
                                           ("description", "varchar(4999)", "varchar(5000)"),
                                           ("note", "varchar(4096)", "varchar"),
                                           ("price", "numeric(13,4)", "numeric(12,4)"),
                                           ("price", "numeric(12,3)", "numeric(12,4)")):
                require_sql(f"ALTER TABLE shape_check.orders ALTER COLUMN {column} TYPE {invalid};", "warehouse")
                check_shape(column)
                require_sql(f"ALTER TABLE shape_check.orders ALTER COLUMN {column} TYPE {exact};", "warehouse")

            def start_worker(config, artifact):
                log = config.with_suffix(".log")
                with log.open("ab") as output:
                    workers[config] = subprocess.Popen([args.java, "-Xmx256m", "-XX:ActiveProcessorCount=2", "-jar",
                                                        artifact, "run", config], stdout=output, stderr=subprocess.STDOUT)

            def wait_for_rows(config, *labels):
                columns = "id,units,score,description,note,price,rounded,fraction"
                expected = require_sql(f"SELECT {columns} FROM sales.orders ORDER BY id")
                deadline = time.monotonic() + 45
                while time.monotonic() < deadline and workers[config].poll() is None:
                    results = [sql(f"SELECT {columns} FROM {label}.orders ORDER BY id", "warehouse") for label in labels]
                    if all(row.returncode == 0 and row.stdout.strip() == expected for row in results):
                        return
                    time.sleep(0.2)
                raise AssertionError(config.with_suffix(".log").read_text()[-4000:])

            def receipt(label):
                row = require_sql("SELECT fingerprint,generation,stream_seq,transaction_hash "
                                  f"FROM {label}_meta.rm_sink_job WHERE subscription_id='{label}'", "warehouse")
                fingerprint, generation, sequence, digest = row.split("|")
                assert len(fingerprint) == 64 and generation and len(digest) == 64, row
                return fingerprint, generation, int(sequence)

            start_worker(integer_config, args.baseline_artifact or args.artifact)
            wait_for_rows(integer_config, "native_copy", "legacy_copy")
            if args.snapshot_cuts:
                from fidelity.release.snapshot_cuts import exercise
                exercise(args.artifact, scalar_config, java=args.java)
            start_worker(scalar_config, args.artifact)
            wait_for_rows(scalar_config, "scalar_copy")

            for label, types in [
                ("native_copy", "integer,smallint,bigint,text,text,numeric(12,4),numeric(6,0),numeric(4,4)"),
                ("legacy_copy", "bigint,bigint,bigint,text,text,numeric(12,4),numeric(6,0),numeric(4,4)"),
                ("scalar_copy", "integer,smallint,bigint,character varying(5000),character varying,numeric(12,4),numeric(6,0),numeric(4,4)"),
            ]:
                assert require_sql("SELECT string_agg(pg_catalog.format_type(a.atttypid,a.atttypmod),',' ORDER BY a.attnum) "
                                   f"FROM pg_catalog.pg_attribute a WHERE a.attrelid='{label}.orders'::regclass "
                                   "AND a.attnum>0 AND NOT a.attisdropped", "warehouse") == types

            require_sql("BEGIN; UPDATE sales.orders SET units=17, price=-123.4567, note='updated ' WHERE id=1; "
                        "DELETE FROM sales.orders WHERE id=2; "
                        "INSERT INTO sales.orders VALUES(2147483647,0,-9223372036854775808,'new',NULL,0,-247,0.0099); COMMIT;")
            wait_for_rows(integer_config, "native_copy", "legacy_copy")
            wait_for_rows(scalar_config, "scalar_copy")
            labels = ("native_copy", "legacy_copy", "scalar_copy")
            before = {label: receipt(label) for label in labels}
            stop_worker(integer_config, abrupt=True)
            stop_worker(scalar_config, abrupt=True)

            require_sql("BEGIN; UPDATE sales.orders SET units=-3, description=repeat('界',5000) WHERE id=2147483647; "
                        "INSERT INTO sales.orders VALUES(3,7,NULL,NULL,'after restart',NULL,NULL,NULL); COMMIT;")
            start_worker(integer_config, args.artifact)
            start_worker(scalar_config, args.artifact)
            wait_for_rows(integer_config, "native_copy", "legacy_copy")
            wait_for_rows(scalar_config, "scalar_copy")

            for label in labels:
                after = receipt(label)
                assert after[:2] == before[label][:2] and after[2] == before[label][2] + 1, (label, before[label], after)

            for config in (integer_config, scalar_config):
                log = config.with_suffix(".log").read_text()
                assert log.count("PIPELINE_STAGE SNAPSHOT_COMPLETE ") == 1, log
            print("PASS PostgreSQL native projection, target shape checks, snapshot and CDC, durable restart")
            if args.baseline_artifact is not None:
                print("PASS baseline default and integer-only targets resumed on the new artifact")
            if args.rollback_check:
                for number, version in enumerate((args.baseline_artifact, args.artifact), 1):
                    prior = {label: receipt(label) for label in labels[:2]}
                    stop_worker(integer_config, abrupt=True)
                    require_sql(f"UPDATE sales.orders SET units={number} WHERE id=3")
                    start_worker(integer_config, version)
                    wait_for_rows(integer_config, "native_copy", "legacy_copy")
                    for label, old in prior.items():
                        now = receipt(label)
                        assert old[:2] == now[:2] and now[2] == old[2] + 1
                print("COMPAT PostgreSQL default and integer previous -> candidate -> previous -> candidate")
        finally:
            for config in list(workers):
                stop_worker(config)
            docker("rm", "-fv", container, check=False)


if __name__ == "__main__":
    main()
