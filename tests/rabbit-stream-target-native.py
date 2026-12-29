#!/usr/bin/env python3
"""Verify relational CDC delivery and same-store recovery on a native RabbitMQ Stream."""

import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

from broker_source_fixture import (
    await_value, isolate_rabbit_stream_host, rabbit_stream_cluster_writer, rabbit_stream_listener,
    rejoin_rabbit_stream_host, remove_rabbit_stream_cluster, reserve_port, start_rabbit_stream_cluster,
    stop_rabbit_stream_host,
)


def command(*args, env=None, input=None):
    return subprocess.run(args, env=env, input=input, text=True, check=True, capture_output=True, timeout=45).stdout.strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--java", default="java")
    parser.add_argument("--mysql-image", default="mysql:8.4.13")
    parser.add_argument("--rabbit-image", default="rabbitmq:4.3.8-alpine")
    topology = parser.add_mutually_exclusive_group()
    topology.add_argument("--tls", action="store_true", help="Use a TLS-only Stream listener with a private CA")
    topology.add_argument("--cluster", action="store_true", help="Stop the writer in a three-broker Stream cluster")
    parser.add_argument("--super-stream", action="store_true", help="Validate three fixed native partitions")
    parser.add_argument("--simulate-hosts", action="store_true",
                        help="Isolate and rejoin the writer, then crash the new writer after replica recovery")
    database = parser.add_mutually_exclusive_group()
    database.add_argument("--postgres-image", help="Use the given PostgreSQL image instead of MySQL")
    database.add_argument("--sqlserver-image", help="Use the given SQL Server linux/amd64 image instead of MySQL")
    parser.add_argument("--sqlserver-driver", type=Path, help="Path to the SQL Server JDBC driver")
    parser.add_argument("--historical", action="store_true", help="Start PostgreSQL or SQL Server at a prepared LSN")
    args = parser.parse_args()
    if args.simulate_hosts and not (args.cluster and args.super_stream):
        parser.error("--simulate-hosts requires --cluster --super-stream")
    postgres, sqlserver = bool(args.postgres_image), bool(args.sqlserver_image)
    if args.historical and not (postgres or sqlserver):
        parser.error("--historical requires --postgres-image or --sqlserver-image")
    if (args.cluster or args.super_stream) and (postgres or sqlserver):
        parser.error("--cluster and --super-stream use the MySQL source fixture")
    if sqlserver != bool(args.sqlserver_driver and args.sqlserver_driver.is_file()):
        parser.error("--sqlserver-image and a readable --sqlserver-driver are required together")

    engine = "postgresql" if postgres else "sqlserver" if sqlserver else "mysql"
    run_id = f"rm-{engine}-stream-" + secrets.token_hex(5)
    database_name, rabbit_name = run_id + "-db", run_id + "-rabbit"
    token, database_password, rabbit_password, writer_password = (secrets.token_hex(24) for _ in range(4))
    if sqlserver:
        database_password = "RvAa9" + database_password
    env = os.environ | {"MYSQL_ROOT_PASSWORD": database_password, "POSTGRES_PASSWORD": database_password,
                       "MSSQL_SA_PASSWORD": database_password, "ACCEPT_EULA": "Y", "RABBITMQ_DEFAULT_USER": "fixture",
                       "RABBITMQ_DEFAULT_PASS": rabbit_password, "RM_RABBIT_TEST_PASSWORD": rabbit_password,
                       "RM_RABBIT_TEST_WRITER_PASSWORD": writer_password}
    broker_port, console_port = reserve_port(), reserve_port()
    while broker_port == console_port:
        console_port = reserve_port()

    def docker(*args, input=None):
        return command("docker", *args, env=env, input=input)

    def sql(statement, catalog="business"):
        if sqlserver:
            return docker("exec", "-i", database_name, "sh", "-ec", """
                export SQLCMDPASSWORD="$MSSQL_SA_PASSWORD"
                tool=/opt/mssql-tools18/bin/sqlcmd
                if [ ! -x "$tool" ]; then tool=/opt/mssql-tools/bin/sqlcmd; fi
                exec "$tool" -S localhost -U sa -C -b -h -1 -W -d "$1"
                """, "sqlcmd", catalog, input="SET NOCOUNT ON;\nGO\n" + statement + "\nGO\n")
        if postgres:
            return docker("exec", "-i", database_name, "psql", "-U", "postgres", "-d", "postgres",
                          "-qAt", "-v", "ON_ERROR_STOP=1", input=statement)
        return docker("exec", "-i", database_name, "sh", "-ec",
                      'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -h127.0.0.1 -uroot -BN', input=statement)

    def sqlserver_capture_lsn(condition):
        return sql("SELECT LOWER(CONVERT(varchar(20),MAX(__$start_lsn),2)) "
                   f"FROM cdc.dbo_orders_CT WHERE {condition};")

    def start_database():
        flags = ("run", "-d", "--pull", "never", "--name", database_name)
        if sqlserver:
            docker(*flags, "--platform", "linux/amd64", "--memory", "3g", "-p", "127.0.0.1::1433",
                   "-e", "ACCEPT_EULA", "-e", "MSSQL_SA_PASSWORD", "-e", "MSSQL_AGENT_ENABLED=true",
                   "-e", "MSSQL_PID=Developer", args.sqlserver_image)
            version = await_value(lambda: sql("SELECT CONVERT(varchar(32),SERVERPROPERTY('ProductVersion'));", "master"),
                                  lambda result: result.split(".")[0] in {"14", "15", "16", "17"},
                                  "SQL Server startup", 210)
            sql("CREATE DATABASE business;\nGO\nALTER DATABASE business SET ALLOW_SNAPSHOT_ISOLATION ON;", "master")
            sql("""
                EXEC sys.sp_cdc_enable_db;
                CREATE TABLE dbo.orders(id BIGINT NOT NULL PRIMARY KEY,note NVARCHAR(40));
                CREATE TABLE dbo.rivomesh_cdc_fence(id UNIQUEIDENTIFIER NOT NULL PRIMARY KEY);
                EXEC sys.sp_cdc_enable_table @source_schema=N'dbo',@source_name=N'orders',@role_name=NULL;
                EXEC sys.sp_cdc_enable_table @source_schema=N'dbo',@source_name=N'rivomesh_cdc_fence',@role_name=NULL;
                INSERT INTO dbo.orders VALUES(1,'excluded-baseline');
                """)
            start = await_value(lambda: sqlserver_capture_lsn("id=1"), lambda result: len(result) == 20,
                                "Original SQL Server commit LSN", 120)
            port = int(docker("port", database_name, "1433/tcp").split(":")[-1])
            cdc = {"tables": ["dbo.orders"]}
            if args.historical:
                cdc.update(startLsn=start, startDatabaseGuid=sql(
                    "SELECT database_guid FROM sys.database_recovery_status WHERE database_id=DB_ID();"))
                sql("INSERT INTO dbo.orders VALUES(2,'first-live-change');")
            url = f"jdbc:sqlserver://127.0.0.1:{port};databaseName=business;encrypt=true;trustServerCertificate=true"
            return version, url, "sa", {"type": "SQLSERVER", "clusterId": "fixture-sqlserver",
                                      "database": "business", "topology": "SINGLE", "sqlserver": cdc}
        base = (*flags, "--memory", "768m")
        if postgres:
            docker(*base, "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD", args.postgres_image,
                   "-c", "wal_level=logical", "-c", "max_replication_slots=8", "-c", "max_wal_senders=8")
            # The entrypoint's initialization server accepts local socket traffic before TCP is ready.
            await_value(lambda: docker("exec", database_name, "pg_isready", "-h", "127.0.0.1"),
                        lambda value: "accepting connections" in value, "PostgreSQL TCP startup", 70)
            version = sql("SHOW server_version;").split()[0]
            assert version.split(".")[0] in {"17", "18"}, version
            sql("CREATE SCHEMA business; CREATE TABLE business.orders(id INT PRIMARY KEY,note VARCHAR(40)); "
                "ALTER TABLE business.orders REPLICA IDENTITY FULL; "
                "CREATE PUBLICATION orders_out FOR TABLE business.orders; "
                "INSERT INTO business.orders VALUES(1,'excluded-baseline');")
            port = int(docker("port", database_name, "5432/tcp").split(":")[-1])
            settings = {"publication": "orders_out", "slotPrefix": "rabbit_fixture"}
            if args.historical:
                slot = "rabbit_fixture_history"
                settings.update(startSlot=slot, startSystemId=sql("SELECT system_identifier FROM pg_control_system();"),
                                startTimeline=sql("SELECT timeline_id FROM pg_control_checkpoint();"),
                                startLsn=sql(f"SELECT lsn FROM pg_create_logical_replication_slot('{slot}', 'pgoutput');"))
                sql("INSERT INTO business.orders VALUES(2,'first-live-change');")
            return version, f"jdbc:postgresql://127.0.0.1:{port}/postgres", "postgres", {
                "type": "POSTGRESQL", "clusterId": "fixture-postgres", "database": "postgres",
                "postgresql": settings,
            }
        docker(*base, "--tmpfs", "/var/lib/mysql:rw,size=512m", "-p", "127.0.0.1::3306",
               "-e", "MYSQL_ROOT_PASSWORD", "-e", "MYSQL_ROOT_HOST=%", args.mysql_image,
               "--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--binlog-row-image=FULL",
               "--server-id=104", "--innodb-buffer-pool-size=64M")
        version = await_value(lambda: sql("SELECT VERSION()"), lambda value: value.startswith("8.4."), "MySQL startup", 70)
        sql("CREATE DATABASE business; CREATE TABLE business.orders(id INT PRIMARY KEY,note VARCHAR(40)); "
            "INSERT INTO business.orders VALUES(1,'excluded-baseline');")
        port = int(docker("port", database_name, "3306/tcp").split(":")[-1])
        return version, f"jdbc:mysql://127.0.0.1:{port}/?useSSL=false&allowPublicKeyRetrieval=true", "root", {
            "type": "MYSQL", "clusterId": "fixture-mysql", "serverId": 174212,
        }

    def position(status):
        return (status.get("sourcePosition") or {}).get("payload", {})

    def acknowledged(status):
        return next((int(item["acknowledged"]) for item in status.get("subscriptions", [])
                     if item["id"] == "rabbit"), 0)

    with tempfile.TemporaryDirectory(prefix=run_id, dir="/tmp") as directory:
        home = Path(directory)
        untrusted_env = env
        listener, mounts, env = rabbit_stream_listener(home, broker_port, args.tls, env)
        stream_scheme = "rabbitmq-stream+tls" if args.tls else "rabbitmq-stream"
        fixture = Path(__file__).resolve().parent / "rabbit/RabbitStreamFixture.java"
        artifact = str(args.artifact.resolve())
        java = [args.java, "-Xmx256m", "-XX:ActiveProcessorCount=2"]
        if sqlserver:
            java += ["-cp", artifact + os.pathsep + str(args.sqlserver_driver.resolve()), "io.github.rivomesh.Main"]
        else:
            java += ["-jar", artifact]

        partition_names = ["orders-0", "orders-1", "orders-2"] if args.super_stream else ["orders"]

        def stream(action, name="orders"):
            return command(args.java, "-cp", artifact, str(fixture), str(broker_port), action, name, "fixture", env=env)

        def events():
            return [json.loads(line.removeprefix("FIXTURE_EVENT ")) | {"fixturePartition": name}
                    for name in partition_names for line in stream("read", name).splitlines()
                    if line.startswith("FIXTURE_EVENT ")]

        def messages(rows):
            return [event for event in rows if event["kind"] == "ROW"]

        def api(path, payload=None):
            request = Request(f"http://127.0.0.1:{console_port}" + path,
                              data=None if payload is None else json.dumps(payload).encode(),
                              headers={"Authorization": "Bearer " + token, "Content-Type": "application/json",
                                       "X-Request-ID": "rabbit_stream_" + secrets.token_hex(12)})
            try:
                response = opener.open(request, timeout=12)
            except HTTPError as error:
                response = error
            with response:
                return response.status, json.load(response)

        def stop(worker):
            if worker is None or worker.poll() is not None:
                return
            worker.terminate()
            try:
                worker.wait(timeout=20)
            except subprocess.TimeoutExpired:
                worker.kill()
                worker.wait(timeout=8)

        opener = build_opener(ProxyHandler({}))
        platform = home / "platform.json"
        platform.write_text(json.dumps({"port": console_port, "bind": "127.0.0.1", "authToken": token,
                                        "tasksDirectory": str(home / "tasks"), "dataDirectory": str(home / "state"),
                                        "autoStart": False, "pollMillis": 200}))
        platform.chmod(0o600)
        process = None
        cluster = {}
        task_id = engine + "-stream"
        task = "/api/tasks/" + task_id
        with (home / "rivomesh.log").open("w") as log:
            def start():
                return subprocess.Popen([*java, "serve", str(platform)],
                                        stdout=log, stderr=subprocess.STDOUT, env=env)

            try:
                amqp_args = ("-p", "127.0.0.1::5672", "-p", "127.0.0.1::15672",
                             "-e", "RM_RABBIT_TEST_WRITER_PASSWORD")
                if args.cluster:
                    cluster = start_rabbit_stream_cluster(docker, home, args.rabbit_image, rabbit_name, broker_port,
                                                          amqp_args, separate_volumes=args.simulate_hosts)
                else:
                    docker("run", "-d", "--pull", "never", "--name", rabbit_name, "--memory", "768m",
                           "-e", "RABBITMQ_DEFAULT_USER", "-e", "RABBITMQ_DEFAULT_PASS", *amqp_args,
                           "-e", "RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=+S 2:2 +sbwt none +sbwtdcpu none +sbwtdio none",
                           "-p", f"127.0.0.1:{broker_port}:{listener}", *mounts,
                           args.rabbit_image, "sh", "-ec",
                           "rabbitmq-plugins enable --offline rabbitmq_stream rabbitmq_management >/dev/null; exec rabbitmq-server")
                version, source_url, source_user, settings = start_database()
                await_value(lambda: stream("prepare-super" if args.super_stream else "prepare"),
                            lambda value: "FIXTURE_READY" in value, "Stream startup", 70)
                process = start()
                await_value(lambda: api("/readyz"), lambda result: result[0] == 200, "Console startup")
                docker("exec", rabbit_name, "sh", "-ec", 'rabbitmqctl add_user queue-writer "$RM_RABBIT_TEST_WRITER_PASSWORD"')
                docker("exec", rabbit_name, "rabbitmqctl", "set_permissions", "-p", "/", "queue-writer", "^$", ".*", "^$")
                amqp = docker("port", rabbit_name, "5672/tcp")
                admin = docker("port", rabbit_name, "15672/tcp")
                for role, username, password, role_settings in (
                    ("SOURCE", "fixture", rabbit_password, {"rabbitQueue": {"adminUrl": f"http://{admin}"}}),
                    ("SINK", "queue-writer", writer_password, {}),
                ):
                    connection_id = "amqp-" + role.lower()
                    result, saved = api("/api/connections", {
                        "id": connection_id, "name": connection_id, "product": "RABBITMQ",
                        "endpoint": f"amqp://{amqp}/%2F", "username": username, "credential": password,
                        "roles": {role: role_settings},
                    })
                    assert result == 201 and set(saved["roles"]) == {role}, saved
                    result, login = api(f"/api/connections/{connection_id}/test", {"role": role, "expectedRevision": saved["revision"]})
                    assert result == 200 and login["lastTest"]["status"] == "REACHABLE", login
                    assert login["lastTest"]["role"] == role, login

                result, saved = api("/api/connections", {
                    "id": "native-stream", "name": "Native Stream", "product": "RABBITMQ_STREAM",
                    "endpoint": ",".join(f"{stream_scheme}://127.0.0.1:{port}/%2F"
                                         for port in (cluster.values() if cluster else [broker_port])),
                    "username": "fixture", "credential": rabbit_password, "roles": {"SINK": {}},
                })
                assert result == 201, saved
                result, login = api("/api/connections/native-stream/test", {"role": "SINK", "expectedRevision": saved["revision"]})
                assert result == 200 and login["lastTest"]["status"] == "REACHABLE", login
                if args.tls:
                    untrusted = subprocess.run([args.java, "-cp", artifact, str(fixture), str(broker_port),
                                                "ready", "orders", "fixture"], timeout=20, capture_output=True, text=True,
                                               env=untrusted_env | {"RM_RABBIT_TEST_TLS": "true"})
                    assert untrusted.returncode != 0 and ("PKIX" in untrusted.stderr or "SSLHandshake" in untrusted.stderr)
                    result, wrong = api("/api/connections", {
                        "id": "wrong-stream-host", "name": "Wrong TLS peer", "product": "RABBITMQ_STREAM",
                        "endpoint": f"{stream_scheme}://localhost:{broker_port}/%2F",
                        "username": "fixture", "credential": rabbit_password, "roles": {"SINK": {}},
                    })
                    assert result == 201, wrong
                    result, refused = api("/api/connections/wrong-stream-host/test",
                                          {"role": "SINK", "expectedRevision": wrong["revision"]})
                    assert result == 200 and refused["lastTest"]["status"] == "FAILED", refused
                    assert refused["lastTest"]["code"] == "CONNECTION_TLS_REJECTED", refused
                result, source = api("/api/connections", {"id": engine, "name": settings["type"], "product": settings["type"],
                                     "endpoint": source_url, "username": source_user, "credential": database_password,
                                     "roles": {"SOURCE": {"expectedVersion": version}}})
                assert result == 201, source
                namespace = "dbo" if sqlserver else "business"
                table = namespace + ".orders"
                result, created = api("/api/v1/tasks", {"config": {
                    "formatVersion": 1, "pipelineId": task_id, "databases": [namespace],
                    "source": settings,
                    "targets": [{"id": "rabbit", "product": "RABBITMQ_STREAM", "syncMode": "INCREMENTAL_ONLY",
                                 "mappings": {namespace: "orders_out"}, "messaging": {
                                     "stream": "orders", "autoCreate": False, "replicas": 1,
                                     **({"superStreamPartitions": 3} if args.super_stream else {})}}]},
                    "bindings": {"source": {"id": engine, "revision": source["revision"]},
                                 "targets": {"rabbit": {"id": "native-stream", "revision": saved["revision"]}}}})
                assert result == 201, created
                result, started = api(task + "/actions", {"expectedRevision": created["revision"], "action": "START"})
                assert result == 202, started
                def status():
                    return api(task)[1].get("status") or {}

                await_value(status, lambda view: view.get("run_state") == "RUNNING" and position(view)
                            and any(target.get("startPosition") for target in view.get("subscriptions", [])),
                            "Durable incremental cut")
                if not args.historical:
                    sql(f"INSERT INTO {table} VALUES(2,'first-live-change');")
                def committed(rows, count):
                    data = messages(rows)
                    receipts = {event["transactionId"] for event in rows if event["kind"] == "COMMIT"}
                    return len({event["id"] for event in data}) == count and all(event["transactionId"] in receipts for event in data)

                initial = await_value(events, lambda rows: committed(rows, 1), "Native first confirmed transaction", 85)
                stable = messages(initial)[0]
                delivered = await_value(status, lambda view: acknowledged(view) >= stable["sequence"],
                                        "Confirmed first publication receipt")
                assert "first-live-change" in json.dumps(stable) and "excluded-baseline" not in json.dumps(initial)
                extra_count = 18 if args.super_stream else 0
                if cluster:
                    active_stream = stable["fixturePartition"]
                    leader = await_value(lambda: rabbit_stream_cluster_writer(docker, rabbit_name, active_stream, 3),
                                         bool, "Original Stream writer with two replicas", 60)
                    network = rabbit_name + "-net"
                    observer = next(node for node in cluster if node != leader)
                    if args.simulate_hosts:
                        original_host = isolate_rabbit_stream_host(docker, network, leader, observer)
                        print("RABBITMQ_STREAM_TARGET_ORIGINAL_HOST_NETWORK_ISOLATED", flush=True)
                    else:
                        docker("stop", leader)
                    broker_port = cluster[observer]
                    successor = await_value(lambda: rabbit_stream_cluster_writer(docker, observer, active_stream, 2),
                                            lambda node: node and node != leader, "Stream writer takes over on original storage", 110)
                    assert successor in cluster
                    sql(f"UPDATE {table} SET note='offline-update' WHERE id=2;")
                    elected = await_value(events, lambda rows: committed(rows, 2), "Delivery with original leader offline", 85)
                    await_value(status, lambda view: acknowledged(view) >= max(row["sequence"] for row in messages(elected)),
                                "New leader acknowledgement was journaled")
                    stop(process)
                    sql(f"DELETE FROM {table} WHERE id=2;")
                    for i in range(extra_count):
                        sql(f"INSERT INTO {table} VALUES({i + 10},'partition-check-{i}');")
                    process = start()
                else:
                    docker("stop", rabbit_name)
                    separator = "\nGO\n" if sqlserver else " "
                    sql(f"UPDATE {table} SET note='offline-update' WHERE id=2;{separator}DELETE FROM {table} WHERE id=2;")
                    for i in range(extra_count):
                        sql(f"INSERT INTO {table} VALUES({i + 10},'partition-check-{i}');")
                    if postgres:
                        slot = position(delivered)["slot"]
                        durable_before = position(delivered)["lsn"]
                        persisted = await_value(status, lambda view: view.get("lastSequence", 0) >= delivered["lastSequence"] + 2
                                                and position(view).get("lsn") != durable_before,
                                                "PostgreSQL offline transactions persisted in the journal")
                        offline_lsn = position(persisted)["lsn"]
                        assert acknowledged(persisted) == acknowledged(delivered)
                        assert slot.replace("_", "").isalnum()
                        await_value(lambda: sql(f"SELECT confirmed_flush_lsn >= '{offline_lsn}'::pg_lsn "
                                                f"FROM pg_replication_slots WHERE slot_name='{slot}';"),
                                    lambda result: result == "t", "Slot acknowledged the journaled WAL during the outage")
                    elif sqlserver:
                        delete_lsn = await_value(lambda: sqlserver_capture_lsn("id=2 AND __$operation=1"),
                                                 lambda result: len(result) == 20, "Offline SQL Server delete captured", 85)
                        persisted = await_value(status, lambda view: position(view).get("lsn", "") >= delete_lsn,
                                                "SQL Server offline transactions persisted in the journal", 85)
                        assert acknowledged(persisted) < persisted["lastSequence"]
                    else:
                        pending_gtid = sql("SELECT @@GLOBAL.gtid_executed;")
                        await_value(status, lambda view: position(view).get("gtidSet") == pending_gtid,
                                    "MySQL offline transactions persisted in the journal")
                    stop(process)
                    docker("start", rabbit_name)
                    await_value(lambda: stream("ready", partition_names[0]), lambda value: "FIXTURE_READY" in value,
                                "Original Stream recovery", 70)
                    process = start()
                restored = await_value(events, lambda rows: committed(rows, 3 + extra_count),
                                       "Recovered transactions after Stream and Worker restart", 85)
                actual = {event["id"]: event for event in messages(restored)}
                assert actual[stable["id"]] == stable
                assert {message["change"]["operation"] for message in actual.values()} == {"INSERT", "UPDATE", "DELETE"}, actual
                assert "offline-update" in json.dumps(restored) and "excluded-baseline" not in json.dumps(restored)
                if postgres:
                    caught_up = await_value(status, lambda view: acknowledged(view) >= persisted["lastSequence"],
                                            "All journaled PostgreSQL transactions have destination receipts")
                    assert position(caught_up)["slot"] == slot
                    stop(process)
                    sql(f"SELECT pg_drop_replication_slot('{slot}');")
                    process = start()
                    rejected = await_value(status, lambda view: view.get("error_code") == "POSTGRESQL_REQUIRED_WAL_UNAVAILABLE",
                                           "Restart refuses the missing logical slot")
                    assert position(rejected)["lsn"] == position(caught_up)["lsn"]
                    assert acknowledged(rejected) == acknowledged(caught_up)
                    assert sql(f"SELECT count(*) FROM pg_replication_slots WHERE slot_name='{slot}';") == "0"
                    assert events() == restored
                if sqlserver:
                    caught_up = await_value(status, lambda view: acknowledged(view) >= persisted["lastSequence"],
                                            "All journaled SQL Server transactions have destination receipts", 85)
                    stop(process)
                    before_gap = events()
                    sql("INSERT dbo.orders VALUES(3,'outside-journal');\nGO\nINSERT dbo.orders VALUES(4,'after-gap');")
                    cutoff = await_value(lambda: sqlserver_capture_lsn("id=4"), lambda result: len(result) == 20,
                                         "SQL Server retention boundary", 85)
                    sql(f"DECLARE @mark binary(10)=0x{cutoff}; EXEC sys.sp_cdc_cleanup_change_table "
                        "@capture_instance=N'dbo_orders',@low_water_mark=@mark,@threshold=5000;")
                    minimum = sql("SELECT LOWER(CONVERT(varchar(20),sys.fn_cdc_get_min_lsn(N'dbo_orders'),2));")
                    assert minimum > position(caught_up)["lsn"]
                    process = start()
                    rejected = await_value(status, lambda view: view.get("error_code") == "SQLSERVER_CDC_RETENTION_GAP",
                                           "Restart refuses a SQL Server CDC retention gap", 85)
                    assert position(caught_up)["lsn"] <= position(rejected)["lsn"] < minimum
                    assert acknowledged(rejected) >= acknowledged(caught_up)
                    assert events() == before_gap
                if args.super_stream:
                    schemas = {event["fixturePartition"] for event in restored if event["kind"] == "SCHEMA"}
                    rows = messages(restored)
                    assert schemas == set(partition_names)
                    assert {event["fixturePartition"] for event in rows} == set(partition_names)
                    for row in rows:
                        native = [event for event in restored if event["transactionId"] == row["transactionId"]]
                        assert [event["kind"] for event in native] == ["BEGIN", "ROW", "COMMIT"], native
                        assert {event["fixturePartition"] for event in native} == {row["fixturePartition"]}
                    caught_up = await_value(status, lambda view: acknowledged(view) >= max(row["sequence"] for row in rows),
                                            "All partition receipts persisted")
                    print("RABBITMQ_SUPER_STREAM_TARGET_FIXED_ROUTING_CONFIRMATION_AND_REPLAY_OK", flush=True)
                    if args.simulate_hosts:
                        rejoin_rabbit_stream_host(docker, network, leader, original_host)
                        for name in partition_names:
                            await_value(lambda: rabbit_stream_cluster_writer(docker, observer, name, 3),
                                        bool, f"Rejoined replica for {name}", 100)
                        active = await_value(lambda: rabbit_stream_cluster_writer(docker, observer, active_stream, 3),
                                             lambda writer: writer and writer != leader, "Writer after original replica rejoined")
                        stop_rabbit_stream_host(docker, active)
                        broker_port = cluster[leader]
                        await_value(lambda: rabbit_stream_cluster_writer(docker, leader, active_stream, 2),
                                    lambda writer: writer and writer != active, "Quorum uses the rejoined host", 110)
                        sql(f"INSERT INTO {table} VALUES(98,'after-second-host-fault');")
                        recovered = await_value(events, lambda rows: committed(rows, 4 + extra_count),
                                                "Confirmed publications after the second host fault", 110)
                        prior_events = {(event["fixturePartition"], event["id"]): event for event in restored}
                        after = {(event["fixturePartition"], event["id"]): event for event in recovered}
                        assert all(after.get(key) == event for key, event in prior_events.items())
                        latest = next(row for row in messages(recovered) if row["id"] not in {event["id"] for event in rows})
                        assert "after-second-host-fault" in json.dumps(latest)
                        final = await_value(status, lambda view: acknowledged(view) >= latest["sequence"],
                                            "New publication receipt persisted after the second host fault")
                        assert acknowledged(final) > acknowledged(caught_up)
                        print("RABBITMQ_SUPER_STREAM_TARGET_REJOIN_SECOND_HOST_CRASH_RECEIPTS_OK", flush=True)
                        return
                    stop(process)
                    stream("delete", partition_names[0])
                    sql(f"INSERT INTO {table} VALUES(99,'must-not-be-sent');")
                    process = start()
                    paused = await_value(status, lambda view: any(
                        sub["errorCode"] == "RABBIT_STREAM_TARGET_SUPER_STREAM_PARTITIONS_CHANGED"
                        for sub in view.get("subscriptions", [])), "Publisher rejects changed partition topology")
                    assert acknowledged(paused) == acknowledged(caught_up)
                    print("RABBITMQ_SUPER_STREAM_TARGET_MISSING_PARTITION_FENCED_OK", flush=True)
                    if not cluster:
                        stop(process)
                        stream("delete-super")
                        stream("prepare-super")
                        process = start()
                        view = await_value(lambda: api(task)[1], lambda result: bool(result.get("revision")),
                                           "Reload paused target")
                        sub = next(sub for sub in paused["subscriptions"] if sub["id"] == "rabbit")
                        result, response = api(task + "/actions", {"action": "RESUME_TARGET", "expectedRevision": view["revision"],
                            "subscriptionId": sub["id"], "errorCount": sub["errorGeneration"]})
                        assert result == 202, response
                        rejected = await_value(status, lambda view: any(sub["errorCode"] == "RABBIT_STREAM_TARGET_ORIGIN_MISSING"
                                               for sub in view.get("subscriptions", [])), "Publisher rejects replacement origins")
                        assert acknowledged(rejected) == acknowledged(caught_up)
                        assert events() == []
                        print("RABBITMQ_SUPER_STREAM_TARGET_REPLACEMENT_FENCED_OK", flush=True)
                if cluster:
                    assert docker("inspect", "--format", "{{.State.Running}}", leader) == "false"
                    print("RABBITMQ_STREAM_THREE_BROKER_TARGET_LEADER_AND_WORKER_TAKEOVER_OK", flush=True)
                if args.tls:
                    print("RABBITMQ_STREAM_TLS_TARGET_TRUST_HOSTNAME_AND_REPLAY_OK", flush=True)
                print("RABBITMQ_SHARED_AMQP_INDEPENDENT_ROLE_LOGINS_OK", flush=True)
                print(f"{engine.upper()} {version}: RABBITMQ_STREAM_INCREMENTAL_RECOVERY_OK "
                      f"({'prepared LSN' if args.historical else 'current position'})", flush=True)
            except (AssertionError, subprocess.CalledProcessError) as failure:
                diagnostics = (home / "rivomesh.log").read_text()
                for secret in (token, database_password, rabbit_password, writer_password):
                    diagnostics = diagnostics.replace(secret, "[redacted]")
                print("\n".join(diagnostics.splitlines()[-30:]))
                if process is not None and process.poll() is None:
                    try:
                        for route in (task, task + "/diagnostics?limit=8"):
                            status, evidence = api(route)
                            summary = json.dumps(evidence)
                            for secret in (token, database_password, rabbit_password, writer_password):
                                summary = summary.replace(secret, "[redacted]")
                            print(status, summary)
                    except OSError:
                        pass
                if isinstance(failure, subprocess.CalledProcessError):
                    raise RuntimeError("Native fixture command failed") from None
                raise
            finally:
                stop(process)
                if cluster:
                    remove_rabbit_stream_cluster(cluster, rabbit_name + "-net", separate_volumes=args.simulate_hosts)
                subprocess.run(["docker", "rm", "-f", "-v", database_name, rabbit_name],
                               check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


if __name__ == "__main__":
    main()
