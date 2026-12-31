#!/usr/bin/env python3
"""Verify opt-in native types and legacy receipt compatibility on separate MySQL servers."""
import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time


def run(*args, env, check=True):
    return subprocess.run(args, text=True, capture_output=True, check=check, env=env, timeout=60)


def wait_for(label, ready, log=None):
    deadline = time.monotonic() + (180 if label.endswith(" ready") else 60)
    while time.monotonic() < deadline:
        if ready():
            return
        time.sleep(0.25)
    raise AssertionError(label + ("\n" + log.read_text()[-5000:] if log else ""))


def stop(worker):
    if worker.poll() is None:
        worker.kill()
        worker.wait(timeout=15)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fidelity", action="store_true")
    parser.add_argument("--extended",action="store_true")
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--baseline-artifact", type=Path)
    parser.add_argument("--java", default="java")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rollback-check", action="store_true", help="Replay new writes on the baseline, then upgrade again")
    parser.add_argument("--snapshot-cuts", action="store_true", help="Interrupt the test Worker before delivery and before ACK")
    args = parser.parse_args()
    if args.rollback_check and (not args.baseline_artifact or args.baseline_artifact.samefile(args.artifact)):
        parser.error("--rollback-check requires a separate --baseline-artifact")
    secret = secrets.token_hex(20)
    env = dict(os.environ, MYSQL_ROOT_PASSWORD=secret, MYSQL_PWD=secret)
    cli = (args.java, "-Xmx256m", "-XX:ActiveProcessorCount=2", "-jar")
    prefix = "rvm-mysql-pair-" + secrets.token_hex(5)
    report = {"status": "FAIL", "checks": []}

    def accepted(check):
        report["checks"].append(check)
        print("PASS " + check, flush=True)

    try:
        with ExitStack() as cleanup:
            root = Path(cleanup.enter_context(tempfile.TemporaryDirectory(prefix=prefix))).resolve()

            def database(role, server_id):
                name = prefix + "-" + role
                run("docker", "run", "--rm", "-d", "--pull=never", "--name", name,
                    "-p", "127.0.0.1::3306", "-e", "MYSQL_ROOT_PASSWORD", "-e", "MYSQL_ROOT_HOST=%",
                    "mysql:8.4.13", "--server-id=" + str(server_id), "--log-bin=mysql-bin", "--gtid-mode=ON",
                    "--enforce-gtid-consistency=ON", "--binlog-row-image=FULL", "--binlog-transaction-compression=OFF",
                    env=env)
                cleanup.callback(run, "docker", "stop", name, env=env, check=False)
                port = run("docker", "port", name, "3306/tcp", env=env).stdout.strip().rsplit(":", 1)[1]

                def query(statement, check=True):
                    return run("docker", "exec", "-e", "MYSQL_PWD", name, "mysql", "--protocol=TCP",
                               "-h127.0.0.1", "-uroot", "--default-character-set=utf8mb4",
                               "-BN", "-e", statement, env=env, check=check).stdout.strip()

                wait_for(role + " ready", lambda: query("SELECT 1", check=False) == "1")
                return query, int(port)

            src, source_port = database("source", 201)
            dst, target_port = database("target", 202)
            report["sourceVersion"] = src("SELECT @@version")
            report["targetVersion"] = dst("SELECT @@version")
            for key, artifact in (("artifactSha256", args.artifact), ("baselineSha256", args.baseline_artifact)):
                if artifact:
                    with artifact.open("rb") as jar:
                        report[key] = hashlib.file_digest(jar, "sha256").hexdigest()

            schema = (
                "id INT UNSIGNED PRIMARY KEY, tiny TINYINT, small SMALLINT UNSIGNED, medium MEDIUMINT, "
                "medium_u MEDIUMINT UNSIGNED, large BIGINT UNSIGNED, money DECIMAL(24,5), "
                "fixed_bytes BINARY(4), variable_bytes VARBINARY(12), "
                "note VARCHAR(40), timestamp_value DATETIME(6), large_bytes LONGBLOB"
            )
            src("CREATE DATABASE sample; CREATE TABLE sample.items(" + schema + "); "
                "INSERT INTO sample.items VALUES "
                "(4294967295,-128,65535,-8388608,16777215,18446744073709551615,9999999999999999999.12345,"
                "X'80FF',X'0080FF00','初始 ', '2026-12-01 01:02:03.004000',X'01FF'), "
                "(2,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL);")
            key_schema = "(id BINARY(4) PRIMARY KEY, amount SMALLINT)"
            src("CREATE TABLE sample.binary_keys" + key_schema + "; "
                "INSERT INTO sample.binary_keys VALUES (X'80',1),(X'84',2);")
            dst("CREATE DATABASE existing_copy; CREATE TABLE existing_copy.items(" + schema + "); "
                "CREATE TABLE existing_copy.binary_keys" + key_schema + ";")

            def target(name, **options):
                return {"id": name, "product": "MYSQL", "url": f"jdbc:mysql://127.0.0.1:{target_port}/"
                        "?allowPublicKeyRetrieval=true&sslMode=DISABLED&connectionTimeZone=UTC",
                        "username": "root", "password": "${MYSQL_ROOT_PASSWORD}", "metadataSchema": name + "_meta",
                        "mappings": {"sample": name}, **options}

            def task(name, targets, replica_id=93201, tables=("items", "binary_keys")):
                config = root / (name + ".json")
                config.touch(mode=0o600)
                config.write_text(json.dumps({
                    "formatVersion": 1, "pipelineId": name, "nodeId": "mysql-type-pair",
                    "databases": ["sample"], "sourceTables": {"sample": list(tables)},
                    "source": {"type": "MYSQL", "host": "127.0.0.1", "port": source_port,
                               "username": "root", "password": "${MYSQL_ROOT_PASSWORD}", "serverId": replica_id,
                               "clusterId": "mysql-type-pair", "expectedVersion": "8.4"},
                    "pollIntervalMillis": 100, "leaseMillis": 4000, "heartbeatMillis": 500,
                    "journal": {"mode": "LOCAL", "path": str(root / name)}, "targets": targets
                }))
                return config

            profile = {"nativeTypeProfile": "mysql-scalar-v1"}
            native = task("mysql-native", [target("native_copy", **profile),
                target("existing_copy", businessStructurePolicy="USE_EXISTING", **profile)])
            legacy = task("mysql-legacy", [target("legacy_copy")], replica_id=93202, tables=("items",))

            def check(config):
                return run(*cli, args.artifact, "check", config, env=env, check=False)

            result = check(native)
            assert result.returncode == 0, result
            for declaration in ("INT UNSIGNED", "TINYINT", "SMALLINT UNSIGNED", "MEDIUMINT",
                                "MEDIUMINT UNSIGNED", "BIGINT UNSIGNED", "DECIMAL(24,5)", "BINARY(4)", "VARBINARY(12)"):
                assert '"' + declaration + '"' in result.stdout, (declaration, result.stdout)
            wrong_target = target("wrong_pair", **profile) | {"product": "POSTGRESQL",
                "url": "jdbc:postgresql://127.0.0.1:5432/sample"}
            invalid = check(task("mysql-wrong-target", [wrong_target]))
            assert invalid.returncode != 0 and "TARGET_NATIVE_TYPE_PROFILE_UNSUPPORTED" in invalid.stderr, invalid
            accepted("CLI previews native declarations and rejects a cross-product profile")

            for wrong, right in (
                ("MODIFY small SMALLINT", "MODIFY small SMALLINT UNSIGNED"),
                ("MODIFY id BIGINT UNSIGNED NOT NULL", "MODIFY id INT UNSIGNED NOT NULL"),
                ("MODIFY fixed_bytes BINARY(3)", "MODIFY fixed_bytes BINARY(4)"),
                ("MODIFY variable_bytes VARBINARY(13)", "MODIFY variable_bytes VARBINARY(12)"),
                ("MODIFY money DECIMAL(25,5)", "MODIFY money DECIMAL(24,5)"),
                ("MODIFY money DECIMAL(24,4)", "MODIFY money DECIMAL(24,5)"),
            ):
                dst("ALTER TABLE existing_copy.items " + wrong)
                result = check(native)
                assert result.returncode != 0 and "TARGET_COLUMN_TYPE_MISMATCH" in result.stderr, (wrong, result)
                dst("ALTER TABLE existing_copy.items " + right)
            accepted("existing tables require exact type, signedness, length, precision and scale")

            def start(config, artifact):
                path = config.with_suffix(".log")
                with path.open("ab") as log:
                    worker = subprocess.Popen([*cli, artifact, "run", config], env=env, stdout=log, stderr=subprocess.STDOUT)
                cleanup.callback(stop, worker)
                return worker

            if args.fidelity:
                shape = ("(id INT AUTO_INCREMENT PRIMARY KEY, sku INT NOT NULL DEFAULT 97, flags BIT(7), "
                         "color ENUM('red','blue') DEFAULT 'red', "
                         "labels SET('a','b'), stamp DATETIME(6), UNIQUE KEY uk_sku(sku), KEY ix_pair(sku,id)) "
                         "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci")
                src("SET SESSION sql_mode='STRICT_TRANS_TABLES,NO_AUTO_VALUE_ON_ZERO'; "
                    "CREATE TABLE sample.strict_items" + shape + "; INSERT INTO sample.strict_items VALUES "
                    "(0,11,NULL,NULL,NULL,NULL),"
                    "(1,22,7,'red','a,b','2026-01-02 03:04:05.123456'),(2,33,NULL,NULL,NULL,NULL)")
                dst("CREATE DATABASE strict_existing; CREATE TABLE strict_existing.strict_items"+shape)
                copies = ("strict_copy","strict_existing")
                cfg = task("pf-native", [target("strict_copy"),target("strict_existing",businessStructurePolicy="USE_EXISTING")],
                           93207, ("strict_items",))
                def review():
                    result = check(cfg)
                    assert result.returncode == 0, result.stderr
                    return json.loads(result.stdout)["projectionPreview"]["fidelity"]
                candidate = review()
                assert candidate.get("admitted"), candidate
                draft = json.loads(cfg.read_text())
                pinned = draft | {"fidelityPlan": candidate["reference"]}
                cfg.write_text(json.dumps(pinned))
                assert review()["digest"] == candidate["digest"]
                accepted("physical source, empty and pre-created targets yield a repeatable, pinned plan")
                def synchronized():
                    sql = "SELECT id,sku,flags+0,color,labels,stamp FROM {}.strict_items ORDER BY id"
                    rows = src(sql.format("sample"))
                    wait_for("strict data mismatch", lambda: all(dst(sql.format(d),False) == rows for d in copies),
                             cfg.with_suffix(".log"))
                if args.snapshot_cuts:
                    from fidelity.release.snapshot_cuts import exercise
                    exercise(args.artifact,cfg,java=args.java,env=env)
                    src("UPDATE sample.strict_items SET stamp='2026-12-31 12:00:00.000007' WHERE id=2")
                    accepted("strict snapshot interruptions before delivery and after commit")
                active = start(cfg,args.artifact)
                synchronized()
                for sql in ("SELECT COLUMN_NAME,COLUMN_TYPE,IS_NULLABLE,COLLATION_NAME,EXTRA,COLUMN_DEFAULT FROM information_schema.columns "
                            "WHERE TABLE_SCHEMA='{}' AND TABLE_NAME='strict_items' ORDER BY ORDINAL_POSITION",
                            "SELECT INDEX_NAME,NON_UNIQUE,SEQ_IN_INDEX,COLUMN_NAME FROM information_schema.statistics "
                            "WHERE TABLE_SCHEMA='{}' AND TABLE_NAME='strict_items' ORDER BY INDEX_NAME,SEQ_IN_INDEX"):
                    expected = src(sql.format("sample"))
                    assert expected and all(expected == dst(sql.format(d)) for d in copies)
                dst("INSERT INTO strict_copy.strict_items(sku) VALUES (22)",False)
                assert dst("SELECT COUNT(*) FROM strict_copy.strict_items") == "3"
                src("BEGIN; UPDATE sample.strict_items SET color='blue',flags=3 WHERE id=1; "
                    "DELETE FROM sample.strict_items WHERE id=2; INSERT INTO sample.strict_items(id,sku) VALUES(3,33); COMMIT")
                synchronized()
                src("BEGIN; UPDATE sample.strict_items SET sku=98 WHERE id=3; "
                    "UPDATE sample.strict_items SET sku=33 WHERE id=1; "
                    "UPDATE sample.strict_items SET sku=22 WHERE id=3; COMMIT")
                synchronized()
                stop(active)
                assert review()["digest"] == candidate["digest"]
                src("UPDATE sample.strict_items SET sku=44 WHERE id=1")
                active = start(cfg,args.artifact)
                synchronized()
                stop(active)
                accepted("pinned snapshot, binlog, unique and composite indexes, native values and restart")
                cfg.write_text(json.dumps(draft | {"fidelityPlan": candidate["reference"] | {"digest": "0"*64}}))
                assert check(cfg).returncode != 0
                changed = json.loads(json.dumps(pinned))
                changed["targets"][0]["mappings"]["sample"] = "strict_unreviewed"
                cfg.write_text(json.dumps(changed))
                assert "FIDELITY_PLAN_CHANGED" in check(cfg).stderr
                changed = json.loads(json.dumps(pinned))
                changed["targets"][0].update(profile)
                cfg.write_text(json.dumps(changed))
                assert "FIDELITY_LEGACY_PROFILE_CONFLICT" in check(cfg).stderr
                cfg.write_text(json.dumps(pinned))
                dst("ALTER TABLE strict_copy.strict_items ALTER COLUMN sku SET DEFAULT 98")
                assert check(cfg).returncode != 0
                dst("ALTER TABLE strict_copy.strict_items ALTER COLUMN sku SET DEFAULT 97")
                assert review()["digest"] == candidate["digest"]
                dst("ALTER TABLE strict_copy.strict_items DROP INDEX ix_pair")
                assert check(cfg).returncode != 0
                # Review the damaged destination alone, without the separate legacy USE_EXISTING policy.
                cfg.write_text(json.dumps(draft | {"targets":draft["targets"][:1]}))
                blocked = review()
                assert not blocked["admitted"] and "MYSQL_DEFINITION_MISMATCH" in json.dumps(blocked), blocked
                accepted("tampered plan, default and index drift fail before delivery")
                tables = [f"wide{i:02}" for i in range(65)]
                fields = ", ".join(f"field{i:02} INT" for i in range(1,65))
                src(";".join(f"CREATE TABLE sample.{name} (id INT PRIMARY KEY,{fields}) ENGINE=InnoDB"
                             for name in tables))
                cfg = task("pf-wide", [target("strict_wide")], 93208, tables)
                assert review()["admitted"]
                src("ALTER TABLE sample.wide64 MODIFY field64 TEXT")
                rejected = review()
                assert not rejected["admitted"] and "field64" in json.dumps(rejected), rejected
                assert "reference" not in rejected
                accepted("real 65-table by 65-column scope includes an unsupported final field")

            if args.extended:
                shape = ("(id binary(4) PRIMARY KEY, u bigint unsigned, n decimal(20,6), b bit(3), "
                         "e enum('low','high'), labels set('A','B'), title varchar(20), dt datetime(6)) "
                         "ENGINE=InnoDB CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_cs")
                src("CREATE TABLE sample.typed"+shape+"; INSERT INTO sample.typed VALUES "
                    "(X'AB',18446744073709551615,12.340000,b'101','high','A,B','中文','2026-01-01 01:02:03.123456'),"
                    "(X'FF',NULL,NULL,NULL,NULL,NULL,NULL,NULL); CREATE TABLE sample.duplicates(x INT);"
                    "INSERT INTO sample.duplicates VALUES(1),(1)")
                dst("CREATE DATABASE typed_old; CREATE TABLE typed_old.typed"+shape)
                profile2 = {"nativeTypeProfile":"mysql-scalar-v2"}
                cfg=task("typed",[target("typed_new",**profile2),target("typed_old",businessStructurePolicy="USE_EXISTING",**profile2)],
                         93203,("typed",))
                result=check(cfg)
                assert result.returncode==0,result.stderr
                dst("ALTER TABLE typed_old.typed MODIFY title varchar(20) COLLATE utf8mb4_0900_ai_ci")
                bad=check(cfg)
                assert bad.returncode!=0 and "TARGET_COLUMN_TYPE_MISMATCH" in bad.stderr,bad.stderr
                dst("ALTER TABLE typed_old.typed MODIFY title varchar(20) COLLATE utf8mb4_0900_as_cs")
                bad=check(task("duplicate",[target("dupes",**profile2)],93204,("duplicates",)))
                assert bad.returncode!=0,bad
                def typed():
                    sql="SELECT HEX(id),u,n,b+0,e,labels,HEX(title),dt FROM {}.typed ORDER BY id"
                    rows=src(sql.format("sample"))
                    wait_for("typed mismatch "+rows,lambda:all(dst(sql.format(d),False)==rows for d in ("typed_old","typed_new")),cfg.with_suffix(".log"))
                active=start(cfg,args.artifact)
                typed()
                definition = ("SELECT COLUMN_NAME,COLUMN_TYPE,CHARACTER_SET_NAME,COLLATION_NAME,IS_NULLABLE,COLUMN_KEY "
                              "FROM information_schema.columns WHERE table_schema='{}' AND table_name='typed' "
                              "ORDER BY ordinal_position")
                expected = src(definition.format("sample"))
                assert expected and all(dst(definition.format(d)) == expected for d in ("typed_old","typed_new"))
                src("BEGIN; DELETE FROM sample.typed; ROLLBACK; BEGIN; UPDATE sample.typed SET b=b'011',e='low',labels='B',"
                    "dt='2026-01-01 01:02:03.000009' WHERE id=X'AB000000'; DELETE FROM sample.typed WHERE id=X'FF000000';"
                    "INSERT INTO sample.typed VALUES (X'88',1,-0.000001,0,'high','','A',NULL); COMMIT")
                typed()
                stop(active)
                src("UPDATE sample.typed SET labels='A' WHERE id=X'88000000'")
                active=start(cfg,args.artifact)
                typed()
                stop(active)
                assert cfg.with_suffix(".log").read_text().count("PIPELINE_STAGE SNAPSHOT_COMPLETE ") == 1
                accepted("v2 native BIT, ENUM, SET, collation, keyless guard, DATETIME(6) snapshot, CDC and resume")

            def read(query, database, check_rows=True, trim_legacy_padding=False):
                fixed = "TRIM(TRAILING X'00' FROM fixed_bytes)" if trim_legacy_padding else "fixed_bytes"
                return query(f"SELECT id,tiny,small,medium,medium_u,large,money,HEX({fixed}),HEX(variable_bytes),"
                             f"HEX(note),timestamp_value,HEX(large_bytes) FROM {database}.items ORDER BY id",
                             check=check_rows)

            def synchronized(label, config, *destinations, trim_legacy_padding=False):
                expected = read(src, "sample", trim_legacy_padding=trim_legacy_padding)
                assert expected, label

                def target_rows():
                    return {name: read(dst, name, False, trim_legacy_padding) for name in destinations}

                try:
                    wait_for(label, lambda: all(rows == expected for rows in target_rows().values()),
                             config.with_suffix(".log"))
                except AssertionError as failure:
                    raise AssertionError(f"{failure}\nSource rows: {expected!r}\nTarget rows: {target_rows()!r}") from None

            def binary_keys_synced(label):
                select = "SELECT HEX(id),amount FROM {}.binary_keys ORDER BY id"
                expected = src(select.format("sample"))
                wait_for(label, lambda: all(dst(select.format(name), check=False) == expected
                                            for name in ("native_copy", "existing_copy")), native.with_suffix(".log"))

            if args.snapshot_cuts:
                from fidelity.release.snapshot_cuts import exercise
                exercise(args.artifact, native, java=args.java, env=env)
            upgrade_native = args.rollback_check and args.fidelity and not args.snapshot_cuts
            native_worker = start(native, args.baseline_artifact if upgrade_native else args.artifact)
            legacy_worker = start(legacy, args.baseline_artifact or args.artifact)
            synchronized("native snapshot", native, "native_copy", "existing_copy")
            binary_keys_synced("binary primary key snapshot")
            synchronized("legacy snapshot", legacy, "legacy_copy")
            native_types = "int unsigned,tinyint,smallint unsigned,mediumint,mediumint unsigned,bigint unsigned," \
                "decimal(24,5),binary(4),varbinary(12),varchar(40),datetime(6),longblob"
            legacy_types = "decimal(20,0),bigint,decimal(20,0),bigint,decimal(20,0),decimal(20,0)," \
                "decimal(24,5),longblob,longblob,varchar(40),datetime(6),longblob"
            for name, types in (("native_copy", native_types), ("legacy_copy", legacy_types)):
                observed = dst("SELECT GROUP_CONCAT(COLUMN_TYPE ORDER BY ORDINAL_POSITION) FROM information_schema.COLUMNS "
                               f"WHERE TABLE_SCHEMA='{name}' AND TABLE_NAME='items'")
                assert observed == types, (name, types, observed)
            accepted("snapshot preserves native definitions and byte values while default projection still runs")

            src("START TRANSACTION; UPDATE sample.items SET tiny=127,medium=8388607,money=-0.12345,note='更新 ' WHERE id=4294967295; "
                "DELETE FROM sample.items WHERE id=2; INSERT INTO sample.items VALUES "
                "(3,0,0,0,8388608,9223372036854775808,1.23456,X'00002000',X'FF',NULL,NULL,X'00'); "
                "UPDATE sample.binary_keys SET amount=17 WHERE id=CAST(X'80' AS BINARY(4)); "
                "DELETE FROM sample.binary_keys WHERE id=CAST(X'84' AS BINARY(4)); "
                "INSERT INTO sample.binary_keys VALUES (X'91',3); COMMIT;")
            synchronized("native CDC", native, "native_copy", "existing_copy")
            binary_keys_synced("binary primary key CDC")
            synchronized("legacy CDC", legacy, "legacy_copy", trim_legacy_padding=True)
            assert dst("SELECT HEX(fixed_bytes) FROM legacy_copy.items WHERE id=3") == "000020"
            assert dst("SELECT HEX(fixed_bytes) FROM native_copy.items WHERE id=3") == "00002000"
            accepted("CDC preserves unsigned limits, decimals, NULL and binary padding including fixed binary keys")
            accepted("the old artifact still writes its historical unpadded BLOB for fixed binary values")

            def receipt(name):
                row = dst("SELECT fingerprint,generation,stream_seq,transaction_hash "
                          f"FROM {name}_meta.rm_sink_job WHERE subscription_id='{name}'")
                fingerprint, generation, sequence, digest = row.split("\t")
                assert len(fingerprint) == 64 and generation and len(digest) == 64, row
                return fingerprint, generation, int(sequence), digest

            names = ("native_copy", "existing_copy", "legacy_copy")
            before = {name: receipt(name) for name in names}
            stop(native_worker)
            stop(legacy_worker)
            src("START TRANSACTION; UPDATE sample.items SET small=32768,medium_u=16777215,note='重启 ' WHERE id=3; "
                "UPDATE sample.binary_keys SET amount=23 WHERE id=CAST(X'91' AS BINARY(4)); COMMIT;")
            native_worker = start(native, args.artifact)
            legacy_worker = start(legacy, args.artifact)
            synchronized("native restart", native, "native_copy", "existing_copy")
            binary_keys_synced("binary primary key restart")
            synchronized("legacy restart", legacy, "legacy_copy", trim_legacy_padding=True)
            for name in names:
                after = receipt(name)
                assert after[:2] == before[name][:2] and after[2] == before[name][2] + 1 and after[3] != before[name][3]
            assert dst("SELECT HEX(fixed_bytes) FROM legacy_copy.items WHERE id=3") == "000020"
            for config, tables in ((native, 2), (legacy, 1)):
                log = config.with_suffix(".log").read_text()
                assert log.count("PIPELINE_STAGE SNAPSHOT_COMPLETE ") == tables, log[-5000:]
            accepted("forced restart retains fingerprints, generations and receipt sequence without a new snapshot")
            if args.rollback_check:
                for number, version in enumerate((args.baseline_artifact, args.artifact), 1):
                    checked = names if upgrade_native else ("legacy_copy",)
                    prior = {name: receipt(name) for name in checked}
                    stop(legacy_worker)
                    if upgrade_native:
                        stop(native_worker)
                    src(f"UPDATE sample.items SET small={number} WHERE id=3")
                    legacy_worker = start(legacy, version)
                    if upgrade_native:
                        native_worker = start(native, version)
                        synchronized("native version switch", native, "native_copy", "existing_copy")
                    synchronized("version switch", legacy, "legacy_copy", trim_legacy_padding=True)
                    for name, old in prior.items():
                        now = receipt(name)
                        assert old[:2] == now[:2] and now[2] == old[2] + 1 and now[3] != old[3]
                print("COMPAT MySQL default previous -> candidate -> previous -> candidate")
                if upgrade_native:
                    accepted("native v1 and default profiles retain their identity through upgrade, rollback and upgrade")
            report["status"] = "PASS"
    finally:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
