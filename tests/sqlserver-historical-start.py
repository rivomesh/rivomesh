#!/usr/bin/env python3
"""Verify SQL Server CDC commit-LSN replay against an isolated catalog on an existing test server."""
import argparse
import copy
import json
from pathlib import Path
import secrets
import subprocess
import time


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--artifact", required=True, type=Path)
parser.add_argument("--sqlserver-container", required=True)
parser.add_argument("--runtime-container", required=True)
parser.add_argument("--network", required=True, help="Docker network shared by the two test containers")
parser.add_argument("--output", required=True, type=Path)
args = parser.parse_args()
scope = "rivo_lsn_" + secrets.token_hex(5)
directory = "/tmp/" + scope
redis = scope.replace("_", "-") + "-redis"
args.output.mkdir(mode=0o700, parents=True, exist_ok=False)


def docker(*command, data=None, checked=True):
    result = subprocess.run(("docker", *command), input=data, text=True, capture_output=True, timeout=60)
    if checked and result.returncode:
        raise RuntimeError(f"Docker {command[0]} failed: {result.stderr[:500]}")
    return result.stdout.strip()


def sql(statement, database=scope):
    return docker("exec", "-i", args.sqlserver_container, "sh", "-ec", """
        export SQLCMDPASSWORD="$MSSQL_SA_PASSWORD"
        tool=/opt/mssql-tools18/bin/sqlcmd
        if ! test -x "$tool"; then tool=/opt/mssql-tools/bin/sqlcmd; fi
        exec "$tool" -S localhost -U sa -C -b -h -1 -W -d "$1"
        """, "sqlcmd", database, data="SET NOCOUNT ON;\nGO\n" + statement + "\nGO\n")


def until(label, predicate, timeout=100):
    end = time.monotonic() + timeout
    failure = None
    while time.monotonic() < end:
        try:
            if predicate():
                print("PASS", label, flush=True)
                return
        except RuntimeError as unavailable:
            failure = unavailable
        time.sleep(0.5)
    raise AssertionError(label) from failure


def events(stream):
    raw = docker("exec", redis, "redis-cli", "--json", "-2", "XRANGE", stream, "-", "+")
    return [json.loads(dict(zip(fields[::2], fields[1::2]))["body"]) for _, fields in json.loads(raw)]


def rows(stream):
    return [event["change"]["after"][0]["value"] for event in events(stream) if event["kind"] == "ROW"]


def start(task, name):
    config = directory + "/" + name + ".json"
    docker("exec", "-i", args.runtime_container, "sh", "-ec", 'umask 077; cat > "$1"', "config", config,
           data=json.dumps(task))
    with (args.output / (name + ".log")).open("ab") as log:
        return subprocess.Popen(("docker", "exec", args.runtime_container, "sh", "-ec", """
            echo $$ > "$1/worker.pid"
            exec java -Xmx256m -cp "$1/rivomesh.jar:/app/drivers/*" io.github.rivomesh.Main run "$2"
            """, "historical-start", directory, config), stdout=log, stderr=subprocess.STDOUT)


def stop(worker):
    if worker is not None and worker.poll() is None:
        docker("exec", args.runtime_container, "sh", "-c", 'kill "$(cat "$1/worker.pid")"', "stop", directory,
               checked=False)
        worker.wait(timeout=25)


def assert_refused(task, name, expected):
    rejected = copy.deepcopy(task)
    rejected["pipelineId"] = name
    rejected["journal"]["path"] = directory + "/" + name
    rejected["targets"][0]["messaging"]["stream"] = name
    worker = start(rejected, name)
    try:
        until(expected, lambda: expected in (args.output / (name + ".log")).read_text())
        assert not events(name)
    finally:
        stop(worker)


secret = docker("exec", args.sqlserver_container, "sh", "-ec", 'test -n "$MSSQL_SA_PASSWORD"; printf "%s" "$MSSQL_SA_PASSWORD"')
worker = None
database_created = False
try:
    docker("exec", args.runtime_container, "mkdir", "-m", "700", directory)
    docker("cp", str(args.artifact.resolve(strict=True)), args.runtime_container + ":" + directory + "/rivomesh.jar")
    docker("run", "-d", "--pull=never", "--name", redis, "--network", args.network, "--memory", "128m", "redis:7.4.2-alpine",
           "redis-server", "--appendonly", "yes", "--appendfsync", "always", "--maxmemory-policy", "noeviction")
    until("Redis test target is ready", lambda: docker("exec", redis, "redis-cli", "PING") == "PONG")
    sql(f"CREATE DATABASE [{scope}]", "master")
    database_created = True
    sql(f"ALTER DATABASE [{scope}] SET ALLOW_SNAPSHOT_ISOLATION ON", "master")
    sql("""
        EXEC sys.sp_cdc_enable_db;
        CREATE TABLE dbo.orders (id BIGINT NOT NULL PRIMARY KEY, title NVARCHAR(40) NOT NULL);
        CREATE TABLE dbo.rivomesh_cdc_fence (id UNIQUEIDENTIFIER NOT NULL PRIMARY KEY);
        EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'orders', @role_name=NULL;
        EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'rivomesh_cdc_fence', @role_name=NULL;
        INSERT INTO dbo.orders VALUES (1,N'before cut');
    """)
    capture = "SELECT CONVERT(varchar(22),MAX(__$start_lsn),1) FROM cdc.dbo_orders_CT WHERE id=1"
    until("the original SQL Server commit is visible in CDC", lambda: sql(capture).startswith("0x"))
    start_lsn = sql(capture)
    guid = sql("SELECT database_guid FROM sys.database_recovery_status WHERE database_id=DB_ID()")
    print("SQL Server", sql("SELECT CONVERT(varchar(30),SERVERPROPERTY('ProductVersion'))"), flush=True)
    sql("BEGIN TRANSACTION; INSERT INTO dbo.orders VALUES (2,N'first'),(3,N'second'); COMMIT;")
    url = f"jdbc:sqlserver://{args.sqlserver_container}:1433;databaseName={scope};encrypt=true;trustServerCertificate=true"
    task = dict(formatVersion=1, pipelineId=scope, databases=["dbo"], leaseMillis=4000, heartbeatMillis=500,
                source=dict(type="SQLSERVER", clusterId=scope, database=scope, topology="SINGLE", username="sa", password=secret,
                            sqlserver=dict(url=url, tables=["dbo.orders"], startLsn=start_lsn, startDatabaseGuid=guid)),
                journal=dict(mode="LOCAL", path=directory + "/journal"),
                targets=[dict(id="events", product="REDIS_STREAMS", syncMode="INCREMENTAL_ONLY", url=f"redis://{redis}:6379/0",
                              mappings={"dbo": "history"}, messaging=dict(stream="history"))])
    def delivered(expected):
        log = (args.output / "history.log").read_text().replace(secret, "[redacted]")
        if worker.poll() is not None or "TARGET_PAUSED" in log:
            raise AssertionError("Worker failed before replay: " + log[-1300:])
        return rows("history") == expected

    worker = start(task, "history")
    until("only changes after the specified CDC commit arrive", lambda: delivered(["2", "3"]))
    assert [event["kind"] for event in events("history")] == ["SCHEMA", "BEGIN", "ROW", "ROW", "COMMIT"]
    stop(worker)
    sql("INSERT INTO dbo.orders VALUES (4,N'after restart')")
    worker = start(task, "history")
    until("the restarted Worker continues from the original journal", lambda: delivered(["2", "3", "4"]))
    stop(worker)
    worker = None

    wrong_database = copy.deepcopy(task)
    wrong_database["source"]["sqlserver"]["startDatabaseGuid"] = "00000000-0000-0000-0000-000000000001"
    assert_refused(wrong_database, "wrong_database", "SQLSERVER_HISTORICAL_START_DATABASE_CHANGED")
    ahead = copy.deepcopy(task)
    ahead["source"]["sqlserver"]["startLsn"] = "ffffffffffffffffffff"
    assert_refused(ahead, "ahead", "SQLSERVER_CDC_POSITION_AHEAD_OF_CAPTURE")
    sql("""
        DECLARE @mark binary(10) = (SELECT MAX(__$start_lsn) FROM cdc.dbo_orders_CT WHERE id=4);
        EXEC sys.sp_cdc_cleanup_change_table @capture_instance=N'dbo_orders', @low_water_mark=@mark, @threshold=5000;
    """)
    assert_refused(task, "expired", "SQLSERVER_CDC_RETENTION_GAP")
finally:
    try:
        stop(worker)
        if database_created:
            sql(f"ALTER DATABASE [{scope}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{scope}];", "master")
    finally:
        docker("rm", "-fv", redis, checked=False)
        docker("exec", args.runtime_container, "rm", "-rf", directory, checked=False)
