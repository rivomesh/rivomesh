#!/usr/bin/env python3
"""Validate per-destination routes with native MySQL, PostgreSQL and optional SQL Server, openGauss or KingbaseES."""
import argparse
from copy import deepcopy
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
import uuid

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--image", required=True)
parser.add_argument("--artifact", type=Path, help="Mount a candidate JAR in the runtime image")
parser.add_argument("--sqlserver-driver", type=Path, help="Add a routed SQL Server destination with this JDBC driver")
parser.add_argument("--sqlserver-container", help="Use an existing test container and create a disposable database")
parser.add_argument("--sqlserver-incremental", action="store_true",
                    help="Verify a preloaded SQL Server destination before applying MySQL changes")
parser.add_argument("--network", help="Docker network shared with the existing SQL Server test container")
parser.add_argument("--opengauss-image", help="Add a disposable openGauss target with the specified image")
parser.add_argument("--opengauss-incremental", action="store_true",
                    help="Verify a preloaded openGauss destination before applying MySQL changes")
parser.add_argument("--migrate-opengauss-from", help="Create real legacy receipts with an older Rivomesh image and migrate them")
parser.add_argument("--model-opengauss-legacy-receipts", action="store_true",
                    help="Rename receipts in a disposable stopped openGauss fixture and exercise migration")
parser.add_argument("--kingbase-driver", type=Path, help="Add a KingbaseES PG-mode target with this JDBC driver")
parser.add_argument("--kingbase-incremental", action="store_true",
                    help="Verify a preloaded KingbaseES PG-mode destination before applying MySQL changes")
parser.add_argument("--migrate-kingbase-from", help="Create real legacy KingbaseES receipts with an older Rivomesh image")
parser.add_argument("--gbase8c-incremental-image",
                    help="Verify a preloaded GBase 8c PG-mode target with this fixture image")
args = parser.parse_args()
if (bool(args.sqlserver_container) != bool(args.network) or args.sqlserver_container and not args.sqlserver_driver):
    parser.error("An existing SQL Server test container requires --network and --sqlserver-driver")
if args.sqlserver_incremental and (not args.sqlserver_driver or args.migrate_opengauss_from or args.migrate_kingbase_from):
    parser.error("--sqlserver-incremental requires --sqlserver-driver and the current application image")
if args.opengauss_incremental and (not args.opengauss_image or args.migrate_opengauss_from):
    parser.error("--opengauss-incremental requires --opengauss-image and the current application image")
if args.kingbase_incremental and (not args.kingbase_driver or args.migrate_kingbase_from):
    parser.error("--kingbase-incremental requires --kingbase-driver and the current application image")
if sum((args.sqlserver_incremental, args.opengauss_incremental, args.kingbase_incremental, bool(args.gbase8c_incremental_image))) > 1:
    parser.error("Select one changes-only destination per run")
if args.migrate_opengauss_from and not args.opengauss_image:
    parser.error("--migrate-opengauss-from requires --opengauss-image")
if args.model_opengauss_legacy_receipts and (not args.opengauss_image
        or args.migrate_opengauss_from or args.opengauss_incremental):
    parser.error("--model-opengauss-legacy-receipts requires a full openGauss fixture and the current image")
if args.migrate_kingbase_from and not args.kingbase_driver:
    parser.error("--migrate-kingbase-from requires --kingbase-driver")
profiles = [value for value in (args.opengauss_image, args.kingbase_driver, args.gbase8c_incremental_image) if value]
if len(profiles)>1:
    parser.error("Select one PostgreSQL-compatible vendor per run")
compatible_target = ("gauss" if args.opengauss_image else "kingbase" if args.kingbase_driver
                     else "gbase8c" if args.gbase8c_incremental_image else None)
compatible_name, compatible_namespace, compatible_table = {
    "gauss": ("openGauss","routed_archive","invoice_ledger"),
    "kingbase": ("KingbaseES","kingbase_archive","invoices"),
    "gbase8c": ("GBase 8c","gbase8c_archive","invoice_ledger"),
}.get(compatible_target,(None,None,None))
legacy_image = args.migrate_opengauss_from or args.migrate_kingbase_from
scope = "rivomesh-table-routes-" + uuid.uuid4().hex[:8]
source_db, pg, mysql, sqlserver, compatible_db, worker = (
    scope + "-" + part for part in ("source", "pg", "mysql", "sqlserver", "compatible", "worker"))
network = args.network or scope
sqlserver = args.sqlserver_container or sqlserver
sql_database = "route_" + scope.rsplit("-", 1)[1]
password = secrets.token_hex(16)
sql_password = "Rivo_Aa9!" + secrets.token_hex(12)
gauss_password = "Rivo_Ga9!" + secrets.token_hex(10)
gbase_password = "Rivo_Ga9_" + secrets.token_hex(10)
environment = dict(os.environ, MYSQL_ROOT_PASSWORD=password, POSTGRES_PASSWORD=password,
                   MSSQL_SA_PASSWORD=sql_password, GS_PASSWORD=gauss_password,
                   DB_PASSWORD=gbase_password if args.gbase8c_incremental_image else gauss_password)


def redact(value):
    for credential in (password,sql_password,gauss_password,gbase_password):
        value=value.replace(credential,"[redacted]")
    return value


def docker(*command, check=True, timeout=60, statement=None):
    result = subprocess.run(["docker", *command], env=environment, capture_output=True, text=True,
                            timeout=timeout, input=statement)
    if result.returncode and check:
        raise RuntimeError(redact(result.stderr or result.stdout))
    return result


def until(label, condition, timeout=120, log_container=None):
    deadline = time.monotonic() + timeout
    reason = ""
    while time.monotonic() < deadline:
        try:
            if condition():
                print("PASS", label, flush=True)
                return
        except RuntimeError as failure:
            reason = str(failure)
        time.sleep(1)
    logs = docker("logs", "--tail", "35", log_container or worker, check=False)
    detail = redact(logs.stdout + logs.stderr)
    raise AssertionError(f"{label}\n{reason}\n{detail}")


def my(server, sql):
    return docker("exec", server, "sh", "-ec", 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -NBse "$1"',
                  "mysql", sql).stdout.strip()


def psql(sql, database="warehouse_a"):
    return docker("exec", pg, "psql", "-U", "postgres", "-XqAt", "-v", "ON_ERROR_STOP=1",
                  "-d", database, "-c", sql).stdout.strip()


def sql_server(sql, database=sql_database):
    return docker("exec", sqlserver, "sh", "-ec",
                  'export SQLCMDPASSWORD="${MSSQL_SA_PASSWORD:-${SA_PASSWORD:?}}"; '
                  'tool=/opt/mssql-tools18/bin/sqlcmd; if [ ! -x "$tool" ]; then tool=/opt/mssql-tools/bin/sqlcmd; fi; '
                  'exec "$tool" -S localhost -U sa -C -b -h -1 -W -d "$1" -Q "$2"',
                  "sqlcmd", database, "SET NOCOUNT ON; " + sql).stdout.strip()


def compatible_sql(sql):
    if args.gbase8c_incremental_image:
        return docker("exec", "-i", compatible_db,"gsql","-U","omm","-d","postgres","-p","5432",
                      "-XqAt","-v","ON_ERROR_STOP=1",statement=sql+"\n").stdout.strip()
    if args.kingbase_driver:
        return docker("exec", "-i", compatible_db, "/home/kingbase/install/kingbase/bin/ksql",
                      "-U", "system", "-d", "test", "-p", "54321", "-XqAt", "-v", "ON_ERROR_STOP=1",
                      statement=sql + "\n").stdout.strip()
    return docker("exec", "-i", compatible_db, "su", "-", "omm", "-c",
                  "gsql -X -q -A -t -v ON_ERROR_STOP=1 -d sync_test", statement=sql + "\n").stdout.strip()


def route(source_table, namespace, name):
    return dict(sourceDatabase="sales", sourceTable=source_table, targetNamespace=namespace, targetTable=name)


with tempfile.TemporaryDirectory(prefix=scope + "-") as scratch:
    fixture = Path(scratch)

    def write(task, filename):
        path = fixture / filename
        path.write_text(json.dumps(task))
        path.chmod(0o600)

    def app(action, name, *arguments, worker_name=None, image=None):
        flags = ["-d", "--name", worker_name] if worker_name else ["--rm"]
        binary = "/app/rivomesh.jar"
        if args.artifact and not image:
            flags += ["-v", str(args.artifact.resolve(strict=True)) + ":/fixture-rivomesh.jar:ro"]
            binary = "/fixture-rivomesh.jar"
        runtime = ["-jar", binary]
        drivers = [driver for driver in (args.sqlserver_driver, args.kingbase_driver) if driver]
        if drivers:
            classpath = [binary]
            for number, driver in enumerate(drivers):
                mount = f"/fixtures-driver-{number}.jar"
                flags += ["-v", str(driver.resolve(strict=True)) + ":" + mount + ":ro"]
                classpath.append(mount)
            runtime = ["-cp", ":".join(classpath), "io.github.rivomesh.Main"]
        return docker("run", *flags, "--network", network, "--no-healthcheck", "--memory", "768m",
                      "--user", "0", "-v", scratch + ":/fixture:ro", "--entrypoint", "java", image or args.image,
                      "-Xmx256m", *runtime, action, "/fixture/" + name, *arguments, check=worker_name is not None)

    def acknowledgments():
        return psql("SELECT string_agg(subscription_id||'='||acknowledged,',' ORDER BY subscription_id) "
                    "FROM sync_log.rm_subscription WHERE pipeline_id='routing'")

    def observed(items, invoices, sequence, finance_cut=None):
        finance_rows, finance_sequence = finance_cut or (invoices, sequence)
        targets = ["finance", "mysql", "warehouse"]
        if args.sqlserver_driver:
            targets.append("sqlserver")
            if sql_server("SELECT STRING_AGG(CONCAT(id,':',note),',') WITHIN GROUP (ORDER BY id) FROM archive.invoice_ledger") != invoices:
                return False
        if compatible_target:
            targets.append(compatible_target)
            if compatible_sql(f"SELECT string_agg(id||':'||note,',' ORDER BY id) FROM {compatible_namespace}.{compatible_table};") != invoices:
                return False
        expected = ",".join(f"{target}={finance_sequence if target == 'finance' else sequence}"
                            for target in sorted(targets))
        return (psql("SELECT string_agg(id||':'||note,',' ORDER BY id) FROM curated.current_items") == items
                and psql("SELECT string_agg(id||':'||note,',' ORDER BY id) FROM fallback_copy.invoices") == invoices
                and psql("SELECT string_agg(id||':'||note,',' ORDER BY id) FROM routed.invoice_history", "warehouse_b") == finance_rows
                and my(mysql, "SELECT GROUP_CONCAT(CONCAT(id,':',note) ORDER BY id) FROM mysql_curated.active_items") == items
                and my(mysql, "SELECT GROUP_CONCAT(CONCAT(id,':',note) ORDER BY id) FROM mysql_finance.open_invoices") == invoices
                and acknowledgments() == expected)

    def migrate_compatible_target():
        def receipts(*options):
            return app("migrate-postgres-target", "normal.json", compatible_target, "--confirm-offline", *options)

        def ownership(*options):
            return app("migrate-postgres-ownership", "normal.json", compatible_target, compatible_namespace, "--confirm-offline", *options)

        def physical(prefix, owner):
            return compatible_sql(f"""
                SELECT 'sync_meta.{prefix}job'::regclass::oid, 'sync_meta.{prefix}table'::regclass::oid,
                    'sync_meta.{prefix}job_pkey'::regclass::oid,
                    '{compatible_namespace}.{owner}'::regclass::oid FROM sync_meta.{prefix}job;
                SELECT generation,stream_seq,transaction_id,transaction_hash FROM sync_meta.{prefix}job;
                SELECT snapshot_id,next_part,row_count,last_part_hash FROM sync_meta.{prefix}table ORDER BY table_id;
                SELECT table_name,pipeline_id,subscription_id,generation FROM {compatible_namespace}.{owner} ORDER BY table_name;
            """)

        denied = receipts()
        assert denied.returncode and "POSTGRES_TARGET_MIGRATION_STOP_WORKER_REQUIRED" in denied.stderr, redact(denied.stderr)
        if args.model_opengauss_legacy_receipts:
            docker("stop", "--time", "15", worker)
            docker("rm", worker)
            until("the original Worker released its journal lease", lambda: psql(
                "SELECT owner IS NULL OR lease_until<=extract(epoch FROM clock_timestamp())*1000 "
                "FROM sync_log.rm_job WHERE pipeline_id='routing'") == "t")
            renames = compatible_sql('''
                SELECT 'ALTER ' || CASE c.relkind WHEN 'i' THEN 'INDEX ' ELSE 'TABLE ' END
                     || quote_ident(n.nspname) || '.' || quote_ident(c.relname)
                     || ' RENAME TO ' || quote_ident('rm3_' || substr(c.relname, 4)) || ';'
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname='sync_meta' AND left(c.relname,8)='rm_sink_' AND c.relkind IN ('r','i')
                ORDER BY c.relkind DESC, c.relname;
            ''')
            assert len(renames.splitlines()) >= 4, renames
            compatible_sql(renames + f"\nALTER TABLE {compatible_namespace}._rivomesh_owner RENAME TO _rivomesh_owner_v3;"
                f"ALTER INDEX {compatible_namespace}._rivomesh_owner_pkey RENAME TO _rivomesh_owner_v3_pkey;")
        legacy = physical("rm3_sink_", "_rivomesh_owner_v3")
        check = app("check", "normal.json")
        assert check.returncode and "POSTGRES_TARGET_MIGRATION_REQUIRED" in check.stderr, redact(check.stderr)
        assert physical("rm3_sink_", "_rivomesh_owner_v3") == legacy
        print("PASS read-only preflight reports legacy receipts without modifying them", flush=True)
        if not args.model_opengauss_legacy_receipts:
            docker("stop", "--time", "15", worker)
            docker("rm", worker)
        app("run", "normal.json", worker_name=worker)
        until(f"new Worker refuses the old {compatible_name} receipt layout without replacing it",
              lambda: psql(f"SELECT error_code FROM sync_log.rm_subscription WHERE subscription_id='{compatible_target}'")
              == "POSTGRES_TARGET_MIGRATION_REQUIRED")
        docker("stop", "--time", "15", worker)
        docker("rm", worker)
        until(f"the stopped {compatible_name} worker's journal lease is released or expired", lambda: psql(
            "SELECT owner IS NULL OR lease_until<=extract(epoch FROM clock_timestamp())*1000 "
            "FROM sync_log.rm_job WHERE pipeline_id='routing'") == "t")
        assert physical("rm3_sink_", "_rivomesh_owner_v3") == legacy
        compatible_sql("CREATE VIEW sync_meta.receipt_view AS SELECT stream_seq FROM sync_meta.rm3_sink_job;")
        compatible_sql("ALTER TABLE sync_meta.rm3_sink_job ENABLE ROW LEVEL SECURITY;")
        denied = receipts()
        assert denied.returncode and "POSTGRES_TARGET_MIGRATION_UNSUPPORTED_OBJECT" in denied.stderr, redact(denied.stderr)
        compatible_sql("ALTER TABLE sync_meta.rm3_sink_job DISABLE ROW LEVEL SECURITY;")
        compatible_sql("CREATE TABLE sync_meta.blocker(id integer); CREATE INDEX rm_sink_job_pkey ON sync_meta.blocker(id);")
        denied = receipts()
        assert denied.returncode and "POSTGRES_TARGET_MIGRATION_NAME_COLLISION" in denied.stderr, redact(denied.stderr)
        assert physical("rm3_sink_", "_rivomesh_owner_v3") == legacy
        compatible_sql("DROP TABLE sync_meta.blocker;")
        print(f"PASS active lease, row security and name collision prevent {compatible_name} migration", flush=True)

        new_receipts = receipts()
        assert new_receipts.returncode == 0, redact(new_receipts.stderr)
        receipt_proof = json.loads(new_receipts.stdout)["checkpointSha256"]
        check = app("check", "normal.json")
        assert check.returncode and "POSTGRES_OWNERSHIP_MIGRATION_REQUIRED" in check.stderr, redact(check.stderr)
        new_ownership = ownership()
        assert new_ownership.returncode == 0, redact(new_ownership.stderr)
        ownership_proof = json.loads(new_ownership.stdout)["checkpointSha256"]
        check = app("check", "normal.json")
        assert check.returncode == 0, redact(check.stderr)
        print("PASS preflight identifies remaining ownership work and succeeds after both renames", flush=True)
        assert physical("rm_sink_", "_rivomesh_owner") == legacy
        assert compatible_sql("SELECT stream_seq FROM sync_meta.receipt_view;") == "3"
        for migrate, proof in ((ownership, ownership_proof), (receipts, receipt_proof)):
            rollback = migrate("--rollback", proof)
            assert rollback.returncode == 0, redact(rollback.stderr)
        assert physical("rm3_sink_", "_rivomesh_owner_v3") == legacy
        for migrate in (receipts, ownership):
            result = migrate()
            assert result.returncode == 0, redact(result.stderr)
        print(f"PASS {compatible_name} migration and rollback preserve object IDs, view, target ownership and checkpoints", flush=True)
        error_generation = psql(f"SELECT error_generation FROM sync_log.rm_subscription WHERE subscription_id='{compatible_target}'")
        resumed = app("resume", "normal.json", compatible_target, error_generation)
        assert resumed.returncode == 0, redact(resumed.stderr)
        my(source_db, "INSERT INTO sales.invoices VALUES (4,'during-migration')")
        app("run", "normal.json", worker_name=worker)
        until(f"{compatible_name} resumes the original journal and target checkpoint after both renames",
              lambda: observed("1:two", "1:paid,2:new,3:held,4:during-migration", 4))
        assert compatible_sql("SELECT stream_seq FROM sync_meta.receipt_view;") == "4"
        docker("stop", "--time", "15", worker)
        docker("rm", worker)
        until("the migrated worker's journal lease is released or expired", lambda: psql(
            "SELECT owner IS NULL OR lease_until<=extract(epoch FROM clock_timestamp())*1000 "
            "FROM sync_log.rm_job WHERE pipeline_id='routing'") == "t")
        stale = ownership("--rollback", ownership_proof)
        assert stale.returncode and "POSTGRES_TARGET_MIGRATION_CHECKPOINT_CHANGED" in stale.stderr, redact(stale.stderr)
        print("PASS a target that has advanced rejects rollback with the original proof", flush=True)

        fresh = deepcopy(task)
        fresh["pipelineId"] = "fresh-compatible"
        fresh["targets"] = [deepcopy(t) for t in task["targets"] if t["id"] == compatible_target]
        fresh["targets"][0].update(metadataSchema="fresh_meta", explicitTablesOnly=True,
                                  tableRoutes=[route("invoices", "fresh_archive", "ledger")])
        write(fresh, "fresh.json")
        app("run", "fresh.json", worker_name=worker)
        until(f"fresh {compatible_name} routes create version-neutral receipts and ownership", lambda: compatible_sql("""
            SELECT count(*) FROM fresh_archive.ledger;
            SELECT stream_seq FROM fresh_meta.rm_sink_job;
            SELECT table_name FROM fresh_archive._rivomesh_owner ORDER BY table_name;
        """) == "4\n0\nledger")
        my(source_db, "INSERT INTO sales.invoices VALUES (5,'fresh-route')")
        until(f"fresh {compatible_name} routes deliver CDC to the same renamed table", lambda: compatible_sql("""
            SELECT id||':'||note FROM fresh_archive.ledger WHERE id=5;
            SELECT stream_seq FROM fresh_meta.rm_sink_job;
        """) == "5:fresh-route\n1")

    def verify_sqlserver_incremental(base, product):
        task = deepcopy(base)
        task.update(pipelineId="sqlserver_baseline", databases=["baseline_sales"], chunkSize=2)
        task["source"]["serverId"] = 11887
        existing = deepcopy(product)
        existing.update(id="existing", syncMode="INCREMENTAL_ONLY", explicitTablesOnly=False,
                        mappings={"baseline_sales": "baseline_existing"},
                        tableRoutes=[dict(sourceDatabase="baseline_sales", sourceTable="orders",
                                          targetNamespace="baseline_history", targetTable="received")])
        companion = dict(id="companion", product="POSTGRESQL", url=base["journal"]["url"], username="postgres",
                         password=password, mappings={"baseline_sales": "sqlserver_baseline_companion"})
        task["targets"] = [existing, companion]
        name = "sqlserver-baseline.json"
        write(task, name)
        source_ddl = """
            CREATE DATABASE baseline_sales;
            CREATE TABLE baseline_sales.alpha(id BIGINT PRIMARY KEY,note VARCHAR(30) NOT NULL);
            CREATE TABLE baseline_sales.orders(tenant BIGINT,id BIGINT,payload JSON,PRIMARY KEY(tenant,id));
            INSERT INTO baseline_sales.alpha VALUES(1,'original');
            INSERT INTO baseline_sales.orders VALUES(7,1,'{"n":18446744073709551615,"flag":true}'),(7,2,NULL);
            """
        my(source_db, source_ddl)
        sql_server("EXEC(N'CREATE SCHEMA baseline_existing')")
        sql_server("EXEC(N'CREATE SCHEMA baseline_history')")
        sql_server("CREATE TABLE baseline_existing.alpha(id BIGINT PRIMARY KEY,note NVARCHAR(60) NOT NULL); "
                   "INSERT INTO baseline_existing.alpha VALUES(1,N'original');")
        version = sql_server("SELECT CONVERT(varchar(32),SERVERPROPERTY('ProductVersion'))")
        print("SQL Server target build", version, flush=True)
        checked = app("check", name)
        assert checked.returncode == 0, redact(checked.stderr)
        docker("rm", "-f", worker)
        app("run", name, worker_name=worker)
        state = "FROM sync_log.rm_subscription WHERE pipeline_id='sqlserver_baseline'"
        failure = state + " AND subscription_id='existing'"
        receipts = "FROM sync_meta.rm_sink_table WHERE pipeline_id='sqlserver_baseline' AND subscription_id='existing'"

        def paused(code):
            return psql("SELECT run_state||'|'||error_code " + failure) == "PAUSED|" + code

        def resume():
            generation = psql("SELECT error_generation " + failure)
            result = app("resume", name, "existing", generation)
            assert result.returncode == 0, redact(result.stderr)

        def acknowledged(sequence, existing_sequence=None):
            return psql("SELECT string_agg(subscription_id||'='||acknowledged,',' ORDER BY subscription_id) "
                        + state) == f"companion={sequence},existing={sequence if existing_sequence is None else existing_sequence}"

        def snapshots():
            return sql_server("SELECT snapshot_id " + receipts + " ORDER BY table_id")

        until("SQL Server leaves missing business tables for the operator to provision",
              lambda: paused("TARGET_BASELINE_TABLE_MISSING") and
              sql_server("SELECT ISNULL(OBJECT_ID('baseline_history.received'),0)") == "0")
        sql_server("""CREATE TABLE baseline_history.received(tenant BIGINT,id BIGINT,payload NVARCHAR(MAX),
                   PRIMARY KEY(tenant,id),CONSTRAINT original_guard CHECK(id>0));
                   INSERT INTO baseline_history.received VALUES(7,1,N'{"n":1,"flag":true}'),(7,2,NULL);""")
        resume()
        until("SQL Server refuses additional constraints before claiming the tables",
              lambda: paused("TARGET_BASELINE_UNSUPPORTED_TABLE"))
        sql_server("ALTER TABLE baseline_history.received DROP CONSTRAINT original_guard")
        resume()
        until("SQL Server same-count mismatch rolls back all claims and baseline receipts",
              lambda: paused("TARGET_BASELINE_ROW_MISMATCH"))
        assert sql_server("SELECT COUNT_BIG(*) " + receipts) == "0"
        assert sql_server("SELECT ISNULL(OBJECT_ID('baseline_existing._rivomesh_owner'),0)") == "0"
        assert psql("SELECT COUNT(*) FROM sync_log.rm_snapshot_ack WHERE pipeline_id='sqlserver_baseline' "
                    "AND subscription_id='existing'") == "0"
        my(source_db, """START TRANSACTION; INSERT INTO baseline_sales.alpha VALUES(2,'queued');
            UPDATE baseline_sales.orders SET payload='{"n":5}' WHERE tenant=7 AND id=1;
            DELETE FROM baseline_sales.orders WHERE tenant=7 AND id=2; COMMIT""")
        until("PostgreSQL receives the next transaction while SQL Server stays at its original baseline",
              lambda: acknowledged(1,0) and
              sql_server("SELECT id FROM baseline_existing.alpha ORDER BY id") == "1")
        sql_server("""UPDATE baseline_history.received SET payload=N'{"flag":true,"n":18446744073709551615}'
                      WHERE tenant=7 AND id=1""")

        sql_shell = ('export SQLCMDPASSWORD="${MSSQL_SA_PASSWORD:-${SA_PASSWORD:?}}"; '
                     'tool=/opt/mssql-tools18/bin/sqlcmd; if [ ! -x "$tool" ]; then tool=/opt/mssql-tools/bin/sqlcmd; fi; '
                     'exec "$tool" -S localhost -U sa -C -b -d "$1"')
        client = ["docker", "exec", "-i", sqlserver, "sh", "-ec", sql_shell, "sqlcmd", sql_database]
        with subprocess.Popen(client, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL, text=True) as blocker:
            blocker.stdin.write("BEGIN TRAN; SELECT TOP (1) 1 FROM baseline_history.received WITH (TABLOCKX,HOLDLOCK);\nGO\n")
            blocker.stdin.flush()
            try:
                def write_lock(table):
                    return sql_server("SELECT COUNT(*) FROM sys.dm_tran_locks WHERE resource_database_id=DB_ID() "
                                      f"AND resource_associated_entity_id=OBJECT_ID(N'{table}') "
                                      "AND resource_type='OBJECT' AND request_mode='X' AND request_status='GRANT'") == "1"

                until("fixture locks the second target table", lambda: write_lock("baseline_history.received"), 10)
                resume()
                until("SQL Server holds an exclusive business table lock during baseline adoption",
                      lambda: write_lock("baseline_existing.alpha"), 10)
                outside = subprocess.run(client, capture_output=True, text=True, timeout=10,
                                         input="SET LOCK_TIMEOUT 750; INSERT INTO baseline_existing.alpha VALUES(99,N'outside');\nGO\n")
                assert outside.returncode and "1222" in outside.stdout + outside.stderr
                print("PASS an independent SQL Server write times out while baseline locks are held", flush=True)
            finally:
                blocker.stdin.write("ROLLBACK;\nGO\n")
                blocker.stdin.close()
                blocker.wait(timeout=10)

        until("repairing the original baseline allows SQL Server to apply exactly the retained transaction",
              lambda: acknowledged(1) and sql_server("SELECT id FROM baseline_existing.alpha ORDER BY id") == "1\n2"
              and sql_server("SELECT CONCAT(tenant,':',id,':',JSON_VALUE(payload,'$.n')) "
                             "FROM baseline_history.received") == "7:1:5")
        original = snapshots()
        assert len(original.splitlines()) == 2, original
        assert sql_server("SELECT note FROM baseline_existing.alpha WHERE id=1") == "original"
        until("the journal reclaims snapshot chunks after both destinations acknowledge",
              lambda: psql("SELECT snapshot_bytes FROM sync_log.rm_job WHERE pipeline_id='sqlserver_baseline'") == "0")
        docker("kill", worker)
        docker("rm", worker)
        my(source_db, "UPDATE baseline_sales.orders SET id=3 WHERE tenant=7 AND id=1")
        app("run", name, worker_name=worker)
        until("recreated Worker resumes the SQL Server receipt with the same snapshot IDs",
              lambda: acknowledged(2) and snapshots() == original and
              sql_server("SELECT CONCAT(tenant,':',id) FROM baseline_history.received") == "7:3")

    def verify_compatible_incremental(base, product):
        open_gauss = product["product"] == "GAUSS"
        policy = "ROW LEVEL SECURITY POLICY" if product["product"]!="KINGBASE" else "POLICY"
        fixture_owner = "sync_test" if open_gauss else "rivomesh_writer" if args.gbase8c_incremental_image else None
        owner = "AUTHORIZATION "+fixture_owner if fixture_owner else ""
        task = deepcopy(base)
        task.update(pipelineId="compatible_baseline", databases=["baseline_sales"], chunkSize=2)
        task["source"]["serverId"] = 11889
        existing = deepcopy(product)
        existing.update(id="existing", syncMode="INCREMENTAL_ONLY", explicitTablesOnly=False,
                        mappings={"baseline_sales": "baseline_existing"},
                        tableRoutes=[dict(sourceDatabase="baseline_sales", sourceTable="orders",
                                          targetNamespace="baseline_history", targetTable="received")])
        companion = dict(id="companion", product="POSTGRESQL", url=base["journal"]["url"], username="postgres",
                         password=password, mappings={"baseline_sales": "compatible_baseline_companion"})
        task["targets"] = [existing, companion]
        name = "compatible-baseline.json"
        write(task, name)
        my(source_db, """
            CREATE DATABASE baseline_sales;
            CREATE TABLE baseline_sales.alpha(id BIGINT PRIMARY KEY,note VARCHAR(30) NOT NULL);
            CREATE TABLE baseline_sales.orders(tenant BIGINT,id BIGINT,payload BIGINT,PRIMARY KEY(tenant,id));
            INSERT INTO baseline_sales.alpha VALUES(1,'original');
            INSERT INTO baseline_sales.orders VALUES(7,1,19),(7,2,NULL);
            """)
        compatible_sql(f"""
            CREATE SCHEMA baseline_existing {owner};
            CREATE SCHEMA baseline_history {owner};
            CREATE TABLE baseline_existing.alpha(id BIGINT PRIMARY KEY,note VARCHAR(30) NOT NULL);
            INSERT INTO baseline_existing.alpha VALUES(1,'original');
            CREATE TABLE baseline_history.received(tenant BIGINT,id BIGINT,payload BIGINT,PRIMARY KEY(tenant,id));
            INSERT INTO baseline_history.received VALUES(7,1,1),(7,2,NULL);
            CREATE {policy} guard_row ON baseline_history.received USING (id<>2);
            ALTER TABLE baseline_history.received ENABLE ROW LEVEL SECURITY;
            """)
        if fixture_owner:
            compatible_sql(f"ALTER TABLE baseline_existing.alpha OWNER TO {fixture_owner}; "
                           f"ALTER TABLE baseline_history.received OWNER TO {fixture_owner};")
        checked = app("check", name)
        assert checked.returncode == 0, redact(checked.stderr)
        if open_gauss:
            wrong_engine = deepcopy(task)
            mistaken = wrong_engine["targets"][0]
            mistaken.update(url=base["journal"]["url"],username="postgres",password=password)
            wrong_engine["targets"] = [mistaken]
            write(wrong_engine,"opengauss-profile-postgresql.json")
            refused = app("check", "opengauss-profile-postgresql.json")
            assert refused.returncode != 0, redact(refused.stdout)
            print("PASS openGauss changes-only qualification rejects a different database engine before writes", flush=True)
        docker("rm", "-f", worker)
        app("run", name, worker_name=worker)
        state = "FROM sync_log.rm_subscription WHERE pipeline_id='compatible_baseline'"
        failure = state + " AND subscription_id='existing'"
        receipts = "FROM sync_meta.rm_sink_table WHERE pipeline_id='compatible_baseline' AND subscription_id='existing'"

        def paused(code):
            return psql("SELECT run_state||'|'||error_code " + failure) == "PAUSED|" + code

        def resume():
            generation = psql("SELECT error_generation " + failure)
            result = app("resume", name, "existing", generation)
            assert result.returncode == 0, redact(result.stderr)

        def acknowledged(sequence, existing_sequence=None):
            return psql("SELECT string_agg(subscription_id||'='||acknowledged,',' ORDER BY subscription_id) "
                        + state) == f"companion={sequence},existing={sequence if existing_sequence is None else existing_sequence}"

        def snapshots():
            return compatible_sql("SELECT snapshot_id " + receipts + " ORDER BY table_id")

        until(f"{compatible_name} refuses an existing target with row-level security before recording ownership",
              lambda: paused("REPAIR_DEPENDENCY_PLAN_REQUIRED"))
        compatible_sql(f"DROP {policy} guard_row ON baseline_history.received; "
                       "ALTER TABLE baseline_history.received DISABLE ROW LEVEL SECURITY;")
        resume()
        until(f"{compatible_name} rejects equal counts with a mismatching baseline row",
              lambda: paused("TARGET_BASELINE_ROW_MISMATCH"))
        assert compatible_sql("SELECT COUNT(*) " + receipts) == "0"
        assert compatible_sql("SELECT COUNT(*) FROM pg_catalog.pg_tables WHERE schemaname='baseline_existing' "
                              "AND tablename='_rivomesh_owner'") == "0"
        my(source_db, """START TRANSACTION; INSERT INTO baseline_sales.alpha VALUES(2,'queued');
            UPDATE baseline_sales.orders SET payload=5 WHERE tenant=7 AND id=1;
            DELETE FROM baseline_sales.orders WHERE tenant=7 AND id=2; COMMIT""")
        until(f"PostgreSQL receives the next transaction while {compatible_name} waits for baseline repair",
              lambda: acknowledged(1,0) and compatible_sql("SELECT id FROM baseline_existing.alpha") == "1")
        compatible_sql("UPDATE baseline_history.received SET payload=19 WHERE tenant=7 AND id=1")
        resume()
        until(f"{compatible_name} adopts both preloaded tables and only applies the retained transaction",
              lambda: acknowledged(1) and compatible_sql("SELECT id FROM baseline_existing.alpha ORDER BY id") == "1\n2"
              and compatible_sql("SELECT tenant||':'||id||':'||payload FROM baseline_history.received") == "7:1:5")
        original = snapshots()
        assert len(original.splitlines()) == 2, original
        assert compatible_sql("SELECT note FROM baseline_existing.alpha WHERE id=1") == "original"
        docker("kill", worker)
        docker("rm", worker)
        my(source_db, "UPDATE baseline_sales.orders SET id=3 WHERE tenant=7 AND id=1")
        app("run", name, worker_name=worker)
        until(f"recreated Worker resumes {compatible_name} using the same snapshot IDs",
              lambda: acknowledged(2) and snapshots() == original and
              compatible_sql("SELECT tenant||':'||id FROM baseline_history.received") == "7:3")

    sql_database_created = False
    try:
        if not args.network:
            docker("network", "create", network)
        docker("run", "-d", "--name", source_db, "--network", network, "--memory", "768m",
               "-e", "MYSQL_ROOT_PASSWORD", "-e", "MYSQL_ROOT_HOST=%", "mysql:8.4.13", "--server-id=81",
               "--log-bin=mysql-bin", "--binlog-format=ROW", "--binlog-row-image=FULL",
               "--gtid-mode=ON", "--enforce-gtid-consistency=ON")
        docker("run", "-d", "--name", mysql, "--network", network, "--memory", "768m",
               "-e", "MYSQL_ROOT_PASSWORD", "-e", "MYSQL_ROOT_HOST=%", "mysql:8.4.13")
        docker("run", "-d", "--name", pg, "--network", network, "--memory", "512m",
               "-e", "POSTGRES_PASSWORD", "-e", "POSTGRES_DB=warehouse_a", "postgres:17.12")
        if args.gbase8c_incremental_image:
            fixtures=Path(__file__).resolve().parent/"gbase8c"
            docker("run","-d","--name",compatible_db,"--network",network,"--memory","2g","--cpus","2",
                   "--shm-size","512m","-e","DB_PASSWORD","-v",str(fixtures/"start.sh")+":/fixture/start.sh:ro",
                   "-v",str(fixtures/"health.sh")+":/fixture/health.sh:ro","--entrypoint","/bin/bash",
                   args.gbase8c_incremental_image,"/fixture/start.sh")
            until("GBase 8c accepts connections",lambda: docker("exec",compatible_db,"/bin/bash",
                  "/fixture/health.sh",check=False).returncode==0,180,log_container=compatible_db)
            print("GBase 8c fixture",compatible_sql("SELECT version();"),flush=True)
        if args.opengauss_image:
            docker("run", "-d", "--name", compatible_db, "--network", network, "--memory", "2600m", "--shm-size", "512m",
                   "-e", "GS_PASSWORD", "-e", "GS_DB=sync_test", "-e", "GS_USERNAME=sync_test",
                   "-e", "GS_HOST_AUTH_METHOD=sha256", "-e", "OTHER_PG_CONF=password_encryption_type = 2",
                   args.opengauss_image)
            until("openGauss accepts connections", lambda: docker("exec", compatible_db, "cat", "/proc/1/comm").stdout.strip() == "gaussdb"
                  and compatible_sql("SELECT 1;") == "1", 180, log_container=compatible_db)
            print("openGauss fixture", compatible_sql("SELECT version();"), flush=True)
        if args.kingbase_driver:
            startup = Path(__file__).resolve().parent / "kingbase" / "start.sh"
            docker("run", "-d", "--name", compatible_db, "--network", network,
                   "--memory", "1500m", "--cpus", "2", "-e", "DB_PASSWORD",
                   "-v", str(startup) + ":/fixture/start.sh:ro", "--entrypoint", "/bin/bash",
                   "kingbase_v009r001c001b0025_single_arm:v1", "/fixture/start.sh")
            until("KingbaseES accepts connections", lambda: compatible_sql("SELECT 1;") == "1", 180)
            print("KingbaseES fixture", compatible_sql("SELECT version();"), flush=True)
        if args.sqlserver_driver:
            if args.sqlserver_container:
                sql_password = docker("exec", sqlserver, "sh", "-ec",
                                      'printf %s "${MSSQL_SA_PASSWORD:-${SA_PASSWORD:?}}"').stdout
                assert sql_password, "SQL Server test credentials were unavailable in the container"
            else:
                docker("run", "-d", "--name", sqlserver, "--network", network,
                       "--platform", "linux/amd64", "--memory", "3g", "--cpus", "2",
                       "-e", "ACCEPT_EULA=Y", "-e", "MSSQL_PID=Developer", "-e", "MSSQL_SA_PASSWORD",
                       "mcr.microsoft.com/mssql/server:2025-latest")
            until("SQL Server accepts connections", lambda: sql_server("SELECT 1", "master") == "1", 210)
            sql_server(f"CREATE DATABASE [{sql_database}]", "master")
            sql_database_created = True
        until("MySQL source and target accept connections", lambda: my(source_db, "SELECT 1") == my(mysql, "SELECT 1") == "1")
        until("PostgreSQL accepts connections", lambda: psql("SELECT 1") == "1")
        psql("CREATE DATABASE warehouse_b")
        my(source_db, "CREATE DATABASE sales; CREATE TABLE sales.items(id INT PRIMARY KEY,note VARCHAR(64)); "
           "CREATE TABLE sales.invoices(id INT PRIMARY KEY,note VARCHAR(64),UNIQUE KEY uq_note(note)); "
           "INSERT INTO sales.items VALUES(1,'one'); INSERT INTO sales.invoices VALUES(1,'draft')")
        pg_url = f"jdbc:postgresql://{pg}:5432/warehouse_a?sslmode=disable"
        targets = [
            dict(id="warehouse", product="POSTGRESQL", url=pg_url, username="postgres", password=password,
                 mappings={"sales": "fallback_copy"}, tableRoutes=[route("items", "curated", "current_items")]),
            dict(id="finance", product="POSTGRESQL", url=pg_url.replace("warehouse_a", "warehouse_b"),
                 username="postgres", password=password, mappings={"sales": "unused_default"}, explicitTablesOnly=True,
                 tableRoutes=[route("invoices", "routed", "invoice_history")]),
            dict(id="mysql", product="MYSQL",
                 url=f"jdbc:mysql://{mysql}:3306/?useSSL=false&allowPublicKeyRetrieval=true",
                 username="root", password=password, mappings={"sales": "unused_mysql"}, explicitTablesOnly=True,
                 tableRoutes=[route("items", "mysql_curated", "active_items"),
                              route("invoices", "mysql_finance", "open_invoices")]),
        ]
        if args.sqlserver_driver:
            targets.append(dict(id="sqlserver", product="SQLSERVER",
                url=f"jdbc:sqlserver://{sqlserver}:1433;databaseName={sql_database};encrypt=true;trustServerCertificate=true",
                username="sa", password=sql_password, mappings={"sales": "unused_sqlserver"}, explicitTablesOnly=True,
                tableRoutes=[route("invoices", "archive", "invoice_ledger")]))
        if args.opengauss_image:
            targets.append(dict(id="gauss", product="GAUSS", uniquePolicy="DOWNGRADE_BUSINESS",
                url=f"jdbc:postgresql://{compatible_db}:5432/sync_test?prepareThreshold=0&connectTimeout=5&socketTimeout=15",
                username="sync_test", password=gauss_password, mappings={"sales": "unused_gauss"}, explicitTablesOnly=True,
                tableRoutes=[route("invoices", "routed_archive", "invoice_ledger")]))
        if args.kingbase_driver:
            targets.append(dict(id="kingbase", product="KINGBASE",
                url=f"jdbc:kingbase8://{compatible_db}:54321/test?connectTimeout=10&socketTimeout=30",
                username="system", password=gauss_password, mappings={"sales": compatible_namespace}))
        if args.gbase8c_incremental_image:
            targets.append(dict(id="gbase8c",product="GBASE_8C",
                url=f"jdbc:gbase8c://{compatible_db}:5432/postgres?prepareThreshold=0&connectTimeout=5&socketTimeout=15",
                username="rivomesh_writer",password=gbase_password,mappings={"sales":"unused_gbase8c"},
                explicitTablesOnly=True,tableRoutes=[route("invoices",compatible_namespace,compatible_table)]))
        task = dict(formatVersion=1, pipelineId="routing", nodeId="table-routes", databases=["sales"],
                    chunkSize=1, leaseMillis=7000, heartbeatMillis=1000, pollIntervalMillis=100,
                    source=dict(type="MYSQL", host=source_db, clusterId="routing-source", topology="AUTO",
                                username="root", password=password, serverId=11882),
                    journal=dict(mode="EXTERNAL", product="POSTGRESQL", url=pg_url, namespace="sync_log",
                                 username="postgres", password=password), targets=targets)
        write(task, "normal.json")
        preview = app("check", "normal.json")
        assert preview.returncode == 0, redact(preview.stderr)
        positions = {(r["target"], r["sourceTable"], r["targetNamespace"], r["targetTable"])
                     for r in json.loads(preview.stdout)["tableRoutes"]}
        expected_positions = {("warehouse", "items", "curated", "current_items"), ("warehouse", "invoices", "fallback_copy", "invoices"),
                              ("finance", "invoices", "routed", "invoice_history"), ("mysql", "items", "mysql_curated", "active_items"),
                              ("mysql", "invoices", "mysql_finance", "open_invoices")}
        if args.sqlserver_driver:
            expected_positions.add(("sqlserver", "invoices", "archive", "invoice_ledger"))
        if args.opengauss_image:
            expected_positions.add(("gauss", "invoices", "routed_archive", "invoice_ledger"))
        if args.gbase8c_incremental_image:
            expected_positions.add(("gbase8c","invoices",compatible_namespace,compatible_table))
        assert expected_positions == positions
        conflict = deepcopy(task)
        conflict["targets"][0]["tableRoutes"] = [route("items", "fallback_copy", "invoices")]
        write(conflict, "conflict.json")
        rejected = app("check", "conflict.json")
        assert rejected.returncode and "TABLE_ROUTE_COLLISION" in rejected.stderr, redact(rejected.stderr)
        print("PASS preview resolves explicit and fallback routes and rejects a collision before writing", flush=True)
        app("run", "normal.json", worker_name=worker, image=legacy_image)
        until("each native destination snapshots the planned physical tables", lambda: observed("1:one", "1:draft", 0))
        assert psql("SELECT to_regclass('fallback_copy.items') IS NULL") == "t"
        assert psql("SELECT to_regnamespace('unused_default') IS NULL", "warehouse_b") == "t"
        assert psql("SELECT count(*) FROM curated._rivomesh_owner WHERE table_name='current_items'") == "1"
        if args.opengauss_image:
            index_count = compatible_sql("""
                SELECT sum(CASE WHEN i.indisprimary THEN 1 ELSE 0 END),
                    sum(CASE WHEN NOT i.indisunique THEN 1 ELSE 0 END)
                FROM pg_index i JOIN pg_class t ON t.oid=i.indrelid
                    JOIN pg_namespace s ON s.oid=t.relnamespace
                WHERE s.nspname='routed_archive' AND t.relname='invoice_ledger';
            """)
            assert index_count == "1|1", "Expected one openGauss primary key and one ordinary business index"
            print("PASS openGauss keeps the primary key and creates a nonunique business index on the renamed table", flush=True)
        my(source_db, "START TRANSACTION; UPDATE sales.items SET note='two' WHERE id=1; "
                      "INSERT INTO sales.items VALUES(2,'added'); UPDATE sales.invoices SET note='paid' WHERE id=1; COMMIT")
        until("transactional fanout applies changes to the same names", lambda: observed("1:two,2:added", "1:paid", 1))
        docker("stop", "--time", "15", worker)
        docker("rm", worker)
        changed = deepcopy(task)
        changed["targets"][0]["tableRoutes"][0]["targetTable"] = "rebound"
        write(changed, "changed.json")
        rejected = app("status", "changed.json")
        assert rejected.returncode and "JOURNAL_IDENTITY_MISMATCH" in rejected.stderr, redact(rejected.stderr)
        my(source_db, "START TRANSACTION; DELETE FROM sales.items WHERE id=2; "
                      "INSERT INTO sales.invoices VALUES(2,'new'); COMMIT")
        app("run", "normal.json", worker_name=worker, image=legacy_image)
        until("restart preserves routed ownership, skips omitted tables, and resumes all destination checkpoints",
              lambda: observed("1:two", "1:paid,2:new", 2))
        assert psql("SELECT to_regclass('curated.rebound') IS NULL") == "t"
        psql("ALTER TABLE routed.invoice_history ADD CONSTRAINT route_fault CHECK (note <> 'held')", "warehouse_b")
        my(source_db, "INSERT INTO sales.invoices VALUES (3,'held')")
        until("other routed subscriptions commit while the finance target is paused",
              lambda: observed("1:two", "1:paid,2:new,3:held", 3, finance_cut=("1:paid,2:new", 2)))
        error_generation = psql("SELECT error_generation FROM sync_log.rm_subscription "
                                "WHERE pipeline_id='routing' AND subscription_id='finance' AND run_state='PAUSED'")
        assert error_generation.isdigit(), "Expected a paused routed subscription with an error generation"
        psql("ALTER TABLE routed.invoice_history DROP CONSTRAINT route_fault", "warehouse_b")
        resumed = app("resume", "normal.json", "finance", error_generation)
        assert resumed.returncode == 0, redact(resumed.stderr)
        until("resuming the failed target redelivers the original transaction to the routed table",
              lambda: observed("1:two", "1:paid,2:new,3:held", 3))
        if legacy_image or args.model_opengauss_legacy_receipts:
            migrate_compatible_target()
        elif args.opengauss_image:
            assert compatible_sql("SELECT stream_seq FROM sync_meta.rm_sink_job;") == "3"
            assert compatible_sql("SELECT table_name FROM routed_archive._rivomesh_owner;") == "invoice_ledger"
            print("PASS fresh openGauss targets create version-neutral receipts and ownership", flush=True)
        if args.sqlserver_incremental:
            verify_sqlserver_incremental(task, next(target for target in targets if target["product"] == "SQLSERVER"))
        if args.opengauss_incremental or args.kingbase_incremental or args.gbase8c_incremental_image:
            verify_compatible_incremental(task,next(target for target in targets if target["id"]==compatible_target))
    finally:
        for name in (worker, mysql, pg, source_db):
            docker("rm", "-fv", name, check=False)
        if compatible_target:
            docker("rm", "-fv", compatible_db, check=False)
        if args.sqlserver_container:
            if sql_database_created:
                sql_server(f"ALTER DATABASE [{sql_database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; "
                           f"DROP DATABASE [{sql_database}]", "master")
        else:
            if args.sqlserver_driver:
                docker("rm", "-fv", sqlserver, check=False)
            docker("network", "rm", network, check=False)
