#!/usr/bin/env python3
"""Exercise SQL Server target migration in a disposable database on an existing test engine."""

import argparse
from copy import deepcopy
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import tempfile
import time

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--container", required=True, help="Existing SQL Server Developer test container")
parser.add_argument("--network", required=True, help="Docker network used by the test engine and disposable fixtures")
parser.add_argument("--runtime-image", default="rivomesh:dev-latest")
parser.add_argument("--artifact", type=Path, required=True)
parser.add_argument("--legacy-artifact", type=Path, required=True)
parser.add_argument("--jdbc-driver", type=Path, required=True)
parser.add_argument("--shared", choices=["receipts", "ownership"])
args = parser.parse_args()
artifact = args.artifact.resolve(strict=True)
legacy = args.legacy_artifact.resolve(strict=True)
driver = args.jdbc_driver.resolve(strict=True)
tag = "rivo-sql-target-" + secrets.token_hex(5)
database = tag.replace("-", "_")
source, peer_source, journal, old, new, old_peer, new_peer = [
    tag + suffix for suffix in ("-source", "-peer-source", "-log", "-old", "-new", "-old-peer", "-new-peer")]
source_password = secrets.token_hex(16)
sql_password_command = 'printf %s "${MSSQL_SA_PASSWORD:-${SA_PASSWORD:?}}"'
sql_tool = ('export SQLCMDPASSWORD="${MSSQL_SA_PASSWORD:-${SA_PASSWORD:?}}"; '
            'tool=/opt/mssql-tools18/bin/sqlcmd; '
            'if [ ! -x "$tool" ]; then tool=/opt/mssql-tools/bin/sqlcmd; fi; '
            'exec "$tool" -S localhost -U sa -C -b -h -1 -W -d "$1"')


def docker(*command, stdin=None, check=True, environment=None):
    result = subprocess.run(["docker", *map(str, command)], input=stdin, capture_output=True,
                            text=True, timeout=55, env=environment)
    if check and result.returncode:
        raise RuntimeError(result.stderr[:1200].replace(source_password, "[redacted]"))
    return result


def sql(statement, scope=database):
    return docker("exec", "-i", args.container, "sh", "-c", sql_tool, "sql", scope,
                  stdin="SET NOCOUNT ON;\nGO\n" + statement + "\nGO\n").stdout.strip()


def start_mysql(container):
    docker("run", "-d", "--name", container, "--network", args.network, "--memory", "700m", "--cpus", "1",
           "-e", "MYSQL_ROOT_PASSWORD="+source_password, "-e", "MYSQL_ROOT_HOST=%", "mysql:8.4.13",
           "--server-id=1901", "--log-bin=mysql-bin", "--binlog-format=ROW", "--binlog-row-image=FULL",
           "--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--log-replica-updates=ON",
           "--performance-schema=OFF", "--innodb-buffer-pool-size=64M")


def mysql(statement, container=source):
    return docker("exec", "-e", "MYSQL_PWD="+source_password, container, "mysql", "-h127.0.0.1",
                  "-uroot", "-Nse", statement).stdout.strip()


def pg(statement):
    return docker("exec", journal, "psql", "-XAtq", "-U", "postgres", "-d", "test",
                  "-v", "ON_ERROR_STOP=1", "-c", statement).stdout.strip()


def until(label, check, timeout=120):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if check():
                print("PASS", label, flush=True)
                return
        except RuntimeError:
            pass
        time.sleep(1)
    raise AssertionError(label)


sql_password = docker("exec", args.container, "sh", "-c", sql_password_command).stdout
environment = dict(os.environ, RIVO_MIGRATION_SQLSERVER_PASSWORD=sql_password)
created = False
with tempfile.TemporaryDirectory(prefix=tag+"-") as temp:
    def app(binary, command, *extra, container=None, config="task"):
        runner = ["-d", "--name", container] if container else ["--rm"]
        return docker("run", *runner, "--network", args.network, "--no-healthcheck", "--user", "0",
                      "--memory", "640m", "--cpus", "1", "-e", "RIVO_MIGRATION_SQLSERVER_PASSWORD",
                      "-v", temp+":/fixture:ro", "-v", str(binary)+":/application.jar:ro",
                      "-v", str(driver)+":/sqlserver.jar:ro", "--entrypoint", "java", args.runtime_image,
                      "-Xmx256m", "-cp", "/application.jar:/sqlserver.jar", "io.github.rivomesh.Main",
                      command, f"/fixture/{config}.yml", *extra, check=False, environment=environment)

    def check_run(result):
        assert result.returncode == 0, result.stderr.replace(source_password, "[redacted]").replace(sql_password, "[redacted]")
        return result.stdout

    def migrate(*extra, config="task"):
        return app(artifact, "migrate-sqlserver-target", "sql", "--confirm-offline", *extra, config=config)

    peer_metadata = "rm_meta" if args.shared == "receipts" else "peer_meta"
    peer_destination = "replica" if args.shared == "ownership" else "peer_replica"
    peers = ("--peer", "/fixture/peer.yml", "sql") if args.shared else ()

    def receipt(prefix, peer=False):
        schema = peer_metadata if peer else "rm_meta"
        pipeline = "sqlserver_peer_rename" if peer else "sqlserver_target_rename"
        return sql(f"SELECT CONCAT(generation,'|',stream_seq,'|',transaction_hash) FROM {schema}.{prefix}job"
                   f" WHERE pipeline_id='{pipeline}'")

    def oid(qualified):
        return sql(f"SELECT COALESCE(CONVERT(varchar(16),OBJECT_ID(N'{qualified}')),'missing')")

    def lease_ended(namespace="sync_log"):
        return pg(f"SELECT COUNT(*) FROM {namespace}.rm_job WHERE owner IS NOT NULL"
                  " AND lease_until>EXTRACT(EPOCH FROM clock_timestamp())*1000") == "0"

    def write_config(name, conf):
        path = Path(temp)/f"{name}.yml"
        path.write_text(json.dumps(conf))
        path.chmod(0o600)

    def owned(table):
        return sql(f"SELECT CONCAT(table_name,'|',pipeline_id,'|',subscription_id,'|',generation) FROM replica.{table}"
                   " ORDER BY table_name")

    try:
        sql(f"CREATE DATABASE [{database}];", "master")
        created = True
        version = sql("SELECT CONVERT(varchar(32),SERVERPROPERTY('ProductVersion'));")
        print("SQL Server", version, flush=True)
        start_mysql(source)
        if args.shared:
            start_mysql(peer_source)
        docker("run", "-d", "--name", journal, "--network", args.network, "--memory", "384m",
               "-e", "POSTGRES_PASSWORD="+source_password, "-e", "POSTGRES_DB=test", "postgres:17.12")
        until("MySQL and PostgreSQL journal are ready", lambda: mysql("SELECT 1") == "1" and pg("SELECT 1") == "1")
        mysql("CREATE DATABASE sales; CREATE TABLE sales.items(id BIGINT PRIMARY KEY, price DECIMAL(20,4));"
              " INSERT INTO sales.items VALUES(1,12.3400)")
        if args.shared:
            until("independent peer MySQL is ready", lambda: mysql("SELECT 1", peer_source) == "1")
            mysql("CREATE DATABASE peers; CREATE TABLE peers.invoices(id BIGINT PRIMARY KEY);"
                  " INSERT INTO peers.invoices VALUES(1)", peer_source)
        task = dict(formatVersion=1, pipelineId="sqlserver_target_rename", nodeId="fixture", leaseMillis=8000,
                    heartbeatMillis=1000, databases=["sales"], source=dict(type="MYSQL", host=source, topology="AUTO",
                    serverId=1902, clusterId=tag, username="root", password=source_password),
                    journal=dict(mode="EXTERNAL", product="POSTGRESQL", url=f"jdbc:postgresql://{journal}:5432/test?sslmode=disable",
                    namespace="sync_log", username="postgres", password=source_password),
                    targets=[dict(id="sql", product="SQLSERVER", mappings={"sales":"replica"},
                    url=f"jdbc:sqlserver://{args.container}:1433;databaseName={database};encrypt=true;trustServerCertificate=true;loginTimeout=5",
                    username="sa", password="${RIVO_MIGRATION_SQLSERVER_PASSWORD}", metadataSchema="rm_meta")])
        write_config("task", task)
        check_run(app(legacy, "run", container=old))
        until("legacy SQL Server snapshot arrives", lambda: sql("SELECT COUNT(*) FROM replica.items") == "1")
        mysql("INSERT INTO sales.items VALUES(2,34.5600)")
        until("legacy SQL Server receipt advances to one",
              lambda: receipt("rm3_sink_").split("|")[1] == "1"
              and pg("SELECT acknowledged FROM sync_log.rm_subscription") == "1")
        before = receipt("rm3_sink_")
        job_oid = oid("rm_meta.rm3_sink_job")
        owner_oid = oid("replica._rivomesh_owner_v3")
        if args.shared:
            peer = deepcopy(task)
            peer.update(pipelineId="sqlserver_peer_rename", databases=["peers"])
            peer["source"].update(host=peer_source, clusterId=tag+"-peer")
            peer["journal"]["namespace"] = "peer_log"
            peer["targets"][0].update(mappings={"peers":peer_destination}, metadataSchema=peer_metadata)
            write_config("peer", peer)
            wrong = deepcopy(peer)
            wrong["targets"][0]["url"] = wrong["targets"][0]["url"].replace(
                f"databaseName={database};", "databaseName=master;")
            write_config("wrong", wrong)
            check_run(app(legacy, "run", container=old_peer, config="peer"))
            until("peer SQL Server snapshot arrives",
                  lambda: sql(f"SELECT COUNT(*) FROM {peer_destination}.invoices") == "1")
            mysql("INSERT INTO peers.invoices VALUES(2)", peer_source)
            until("peer receipt advances to one",
                  lambda: receipt("rm3_sink_", True).split("|")[1] == "1"
                  and pg("SELECT acknowledged FROM peer_log.rm_subscription") == "1")
            peer_before = receipt("rm3_sink_", True)
            peer_job_oid = oid(f"{peer_metadata}.rm3_sink_job")
        ownership = owned("_rivomesh_owner_v3")
        old_key = sql("SELECT name FROM sys.key_constraints WHERE parent_object_id=OBJECT_ID(N'rm_meta.rm3_sink_job')")
        assert re.fullmatch(r"PK__rm3_sink__[A-Za-z0-9]+", old_key)
        active = migrate(*peers)
        assert active.returncode and "SQLSERVER_TARGET_MIGRATION_STOP_WORKER_REQUIRED" in active.stderr
        docker("stop", "--time", "20", old)
        until("legacy journal lease expires", lease_ended)
        if args.shared:
            active = migrate(*peers)
            assert active.returncode and "SQLSERVER_TARGET_MIGRATION_STOP_WORKER_REQUIRED" in active.stderr
            docker("stop", "--time", "20", old_peer)
            until("peer journal lease expires", lambda: lease_ended("peer_log"))
            missing = migrate()
            assert missing.returncode and "SQLSERVER_TARGET_MIGRATION_SHARED_SCOPE" in missing.stderr
            mismatch = migrate("--peer", "/fixture/wrong.yml", "sql")
            assert mismatch.returncode and "SQLSERVER_TARGET_MIGRATION_DATABASE_MISMATCH" in mismatch.stderr, mismatch.stderr
            sql(f"UPDATE {peer_metadata}.rm3_sink_job SET stream_seq=2 WHERE pipeline_id='sqlserver_peer_rename';")
            mismatch = migrate(*peers)
            assert mismatch.returncode and "SQLSERVER_TARGET_MIGRATION_CHECKPOINT_CHANGED" in mismatch.stderr
            sql(f"UPDATE {peer_metadata}.rm3_sink_job SET stream_seq=1 WHERE pipeline_id='sqlserver_peer_rename';")
            print("PASS shared scope rejects missing or active peer, another database, or a mismatched peer receipt", flush=True)
        sql("CREATE VIEW rm_meta.migration_probe AS SELECT stream_seq FROM rm_meta.rm3_sink_job;")
        refused = migrate(*peers)
        assert refused.returncode and "SQLSERVER_TARGET_MIGRATION_DEPENDENT_MODULE" in refused.stderr
        sql("DROP VIEW rm_meta.migration_probe;")
        collision = old_key.replace("rm3_sink", "rm_sink")
        sql(f"CREATE TABLE rm_meta.migration_probe(id INT NOT NULL CONSTRAINT [{collision}] PRIMARY KEY);")
        refused = migrate(*peers)
        assert refused.returncode and "SQLSERVER_TARGET_MIGRATION_NAME_COLLISION" in refused.stderr, refused.stderr
        assert oid("rm_meta.rm3_sink_job") == job_oid and oid("replica._rivomesh_owner_v3") == owner_oid
        assert oid("rm_meta.rm_sink_job") == "missing"
        sql("DROP TABLE rm_meta.migration_probe;")
        print("PASS SQL Server migration refuses active tasks and dependent views and rolls back on a key collision", flush=True)
        result = json.loads(check_run(migrate(*peers)))
        assert result["acknowledged"] == 1
        assert result["objects"] == {None: 3, "receipts": 4, "ownership": 5}[args.shared]
        assert result["affectedSubscriptions"] == (2 if args.shared else 1)
        assert oid("rm_meta.rm_sink_job") == job_oid and oid("replica._rivomesh_owner") == owner_oid
        assert receipt("rm_sink_") == before
        assert sql("SELECT name FROM sys.key_constraints WHERE parent_object_id=OBJECT_ID(N'rm_meta.rm_sink_job')") == collision
        assert owned("_rivomesh_owner") == ownership
        if args.shared:
            assert receipt("rm_sink_", True) == peer_before and oid(f"{peer_metadata}.rm_sink_job") == peer_job_oid
            rollback = migrate("--peer", "/fixture/task.yml", "sql", "--rollback", result["checkpointSha256"], config="peer")
            assert json.loads(check_run(rollback))["checkpointSha256"] == result["checkpointSha256"]
        else:
            check_run(migrate("--rollback", result["checkpointSha256"]))
        assert oid("rm_meta.rm3_sink_job") == job_oid and oid("replica._rivomesh_owner_v3") == owner_oid
        assert receipt("rm3_sink_") == before
        assert json.loads(check_run(migrate(*peers))) == result
        if args.shared:
            mysql("INSERT INTO peers.invoices VALUES(3)", peer_source)
            check_run(app(artifact, "run", container=new_peer, config="peer"))
            until("only the peer advances to two",
                  lambda: sql(f"SELECT COUNT(*) FROM {peer_destination}.invoices") == "3"
                  and receipt("rm_sink_", True).split("|")[1] == "2"
                  and pg("SELECT acknowledged FROM peer_log.rm_subscription") == "2"
                  and receipt("rm_sink_") == before)
            docker("stop", "--time", "20", new_peer)
            until("new peer journal lease expires", lambda: lease_ended("peer_log"))
            stale = migrate(*peers, "--rollback", result["checkpointSha256"])
            assert stale.returncode and "SQLSERVER_TARGET_MIGRATION_CHECKPOINT_CHANGED" in stale.stderr
        mysql("INSERT INTO sales.items VALUES(3,56.7800)")
        check_run(app(artifact, "run", container=new))
        until("SQL Server resumes at the original target cut",
              lambda: sql("SELECT COUNT(*) FROM replica.items") == "3"
              and receipt("rm_sink_").split("|")[:2] == [before.split("|")[0], "2"]
              and pg("SELECT acknowledged FROM sync_log.rm_subscription") == "2")
        docker("stop", "--time", "20", new)
        until("new journal lease expires", lease_ended)
        stale = migrate(*peers, "--rollback", result["checkpointSha256"])
        assert stale.returncode and "SQLSERVER_TARGET_MIGRATION_CHECKPOINT_CHANGED" in stale.stderr
        print("PASS SQL Server retains native object identities and ownership through rename, rollback and original-position resume", flush=True)
    except Exception:
        for container in (old, new, old_peer, new_peer):
            output = docker("logs", "--tail", "12", container, check=False).stdout
            print(output.replace(source_password, "[redacted]").replace(sql_password, "[redacted]"), flush=True)
        raise
    finally:
        docker("rm", "-fv", source, peer_source, journal, old, new, old_peer, new_peer, check=False)
        if created:
            sql(f"DROP DATABASE [{database}];", "master")
