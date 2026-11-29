#!/usr/bin/env python3
"""Exercise a packaged offline PostgreSQL route move with a real MySQL source and real Workers."""
import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import tempfile
import time


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--artifact", type=Path, required=True)
parser.add_argument("--postgres-bin", type=Path, required=True)
parser.add_argument("--mysql-docker", required=True, metavar="CACHED_IMAGE")
parser.add_argument("--psql", default="psql")
parser.add_argument("--java", default="java")
parser.add_argument("--javac", default="javac")
args = parser.parse_args()
artifact = args.artifact.resolve(strict=True)


def stop(process, stop_signal=signal.SIGTERM):
    if process is not None and process.poll() is None:
        process.send_signal(stop_signal)
        try:
            process.wait(timeout=12)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


with tempfile.TemporaryDirectory(prefix="rm-xdb-", dir="/tmp") as directory:
    root = Path(directory).resolve()
    password = secrets.token_hex(18)
    secret = root / "postgres-password"
    secret.write_text(password + "\n")
    secret.chmod(0o600)
    pg_env = dict(os.environ, PGPASSWORD=password)
    with socket.socket() as source, socket.socket() as target:
        source.bind(("127.0.0.1", 0))
        target.bind(("127.0.0.1", 0))
        ports = dict(original=source.getsockname()[1], candidate=target.getsockname()[1])
    container = "rivomesh-cross-db-mysql-" + secrets.token_hex(6)
    servers = {}
    worker = None
    worker_log = None
    packaged = [args.java, "-XX:ActiveProcessorCount=2", "-Xmx256m", "-jar", artifact]

    def execute(command, *, env=None, stdin=None, code=0, timeout=30):
        result = subprocess.run(command, env=env, input=stdin, text=True, capture_output=True, timeout=timeout)
        if result.returncode != code:
            raise RuntimeError(result.stderr.replace(password, "[redacted]"))
        return result.stdout.strip()

    def postgres(server, statement, *, database=None, stdin=None):
        return execute([args.psql, "-h", "127.0.0.1", "-p", str(ports[server]), "-U", "postgres", "-d", database or server,
                        "-XqAt", "-v", "ON_ERROR_STOP=1", "-c", statement], env=pg_env, stdin=stdin, timeout=6)

    def mysql(statement):
        return execute(["docker", "exec", "-e", "MYSQL_PWD=" + password, container, "mysql", "--no-defaults",
                        "--protocol=tcp", "-h127.0.0.1", "-uroot", "-NBse", statement], timeout=10)

    def wait_for(description, check, seconds=35, check_worker=False):
        end = time.monotonic() + seconds
        latest = None
        while time.monotonic() < end:
            if check_worker and worker.poll() is not None:
                log = worker_log.read_text().replace(password, "[redacted]")
                raise AssertionError(f"Worker exited before {description}\n{log[-3500:]}")
            try:
                value = check()
                if value:
                    print("PASS", description, flush=True)
                    return value
            except (RuntimeError, subprocess.TimeoutExpired) as unavailable:
                latest = unavailable
            time.sleep(0.07)
        raise AssertionError(description) from latest

    def start_postgres(server, initialize=False):
        data = root / (server + "-pg")
        if initialize:
            execute([args.postgres_bin / "initdb", "-D", data, "-U", "postgres", "--auth=scram-sha-256",
                     "--pwfile=" + str(secret), "--no-locale", "-E", "UTF8"], timeout=65)
        server_log = root / (server + ".log")
        with server_log.open("ab") as log:
            servers[server] = subprocess.Popen([
                args.postgres_bin / "postgres", "-D", data, "-h", "127.0.0.1", "-p", str(ports[server]), "-k", root,
                "-c", "shared_buffers=16MB", "-c", "max_prepared_transactions=4"], stdout=log, stderr=log)
        def ready():
            if servers[server].poll() is not None:
                log = server_log.read_text().replace(password, "[redacted]")
                raise AssertionError(f"{server} PostgreSQL exited during startup\n{log[-3500:]}")
            return postgres(server, "SELECT 1", database="postgres") == "1"

        wait_for(server + " PostgreSQL instance is ready", ready, seconds=15)

    def start_worker(config, name):
        global worker, worker_log
        worker_log = root / (name + ".log")
        with worker_log.open("wb") as log:
            worker = subprocess.Popen(packaged + ["run", config], stdout=log, stderr=subprocess.STDOUT)

    def configuration(path, document):
        path.write_text(json.dumps(document))
        path.chmod(0o600)
        return path

    def gtid():
        return mysql("SELECT @@GLOBAL.gtid_executed")

    def latest_mysql_gtid(executed):
        # Each fixture uses one MySQL server and one contiguous GTID source.
        native, interval = executed.split(":", 1)
        return native + ":" + interval.rsplit(":", 1)[-1].rsplit("-", 1)[-1]

    def route_case(source_database, suffix, retain_cdc):
        global worker
        original_database = "original" + suffix
        candidate_database = "candidate" + suffix

        def original(statement):
            return postgres("original", statement, database=original_database)

        def candidate(statement, stdin=None):
            return postgres("candidate", statement, database=candidate_database, stdin=stdin)

        def acknowledged():
            value = original("SELECT acknowledged FROM sync_log.rm_subscription WHERE subscription_id='pg'")
            return int(value) if value else -1

        def captured():
            return original("SELECT captured FROM sync_log.rm_job")

        def normalized(sequence):
            return original(f"SELECT EXISTS(SELECT 1 FROM sync_log.rm_normalized WHERE stream_seq={sequence})") == "t"

        def offline():
            wait_for("original Worker lease has released or expired", lambda: original("""
                SELECT owner IS NULL OR lease_until <= (extract(epoch from clock_timestamp())*1000)::bigint
                FROM sync_log.rm_job
                """) == "t")

        def business(server, qualified):
            return server(f"SELECT string_agg(id||':'||note,',' ORDER BY id) FROM {qualified}")

        mysql(f"CREATE DATABASE {source_database}; CREATE TABLE {source_database}.items("
              f"id BIGINT PRIMARY KEY,note VARCHAR(50)); INSERT INTO {source_database}.items VALUES(1,'snapshot')")
        for database, server in [(original_database, "original"), (candidate_database, "candidate")]:
            postgres(server, "CREATE DATABASE " + database, database="postgres")
        original_url = f"jdbc:postgresql://127.0.0.1:{ports['original']}/{original_database}?sslmode=disable"
        candidate_url = f"jdbc:postgresql://127.0.0.1:{ports['candidate']}/{candidate_database}?sslmode=disable"
        definition = dict(formatVersion=1, pipelineId="cross-mysql" + suffix, nodeId="cross-route-native",
                          databases=[source_database], pollIntervalMillis=7000 if retain_cdc else 100,
                          leaseMillis=4000, heartbeatMillis=500,
                          source=dict(type="MYSQL", host="127.0.0.1", port=mysql_port, clusterId="native-mysql",
                                      username="root", password=password, serverId=33811),
                          journal=dict(mode="EXTERNAL", product="POSTGRESQL", url=original_url, namespace="sync_log",
                                       username="postgres", password=password),
                          targets=[dict(id="pg", product="POSTGRESQL", url=original_url, username="postgres", password=password,
                                        metadataSchema="sync_meta", mappings={source_database: "replica"}, explicitTablesOnly=True,
                                        tableRoutes=[dict(sourceDatabase=source_database, sourceTable="items",
                                                          targetNamespace="replica", targetTable="items")])])
        after = copy.deepcopy(definition)
        after["targets"][0].update(url=candidate_url, metadataSchema="candidate_meta")
        after["targets"][0]["tableRoutes"][0].update(targetNamespace="copied", targetTable="ledger")
        before_config = configuration(root / ("original" + suffix + ".json"), definition)
        after_config = configuration(root / ("candidate" + suffix + ".json"), after)
        start_worker(before_config, "original" + suffix)
        wait_for("actual original Worker completes the MySQL snapshot", lambda: acknowledged() == 0
                 and business(original, "replica.items") == "1:snapshot"
                 and bool(original("SELECT snapshot_id FROM sync_log.rm_snapshot_ack WHERE subscription_id='pg'")),
                 check_worker=True)
        cut_sequence = 0
        if retain_cdc:
            mysql(f"INSERT INTO {source_database}.items VALUES(2,'collected')")
            wait_for("actual original Worker acknowledges a native MySQL transaction", lambda: acknowledged() == 1,
                     check_worker=True)
            wait_for("normal Worker collection removes the ACKed normalized payload and keeps its immutable source receipt",
                     lambda: not normalized(1) and bool(original("SELECT payload_hash FROM sync_log.rm_receipt WHERE stream_seq=1")),
                     check_worker=True)
            for sequence in range(2, 5):
                mysql(f"INSERT INTO {source_database}.items VALUES({sequence + 1},'retained-{sequence}')")
                wait_for("actual original Worker acknowledges native sequence " + str(sequence), lambda: acknowledged() == sequence,
                         check_worker=True)
                stop(worker, signal.SIGKILL)
                offline()
                if normalized(sequence):
                    cut_sequence = sequence
                    print("PASS retained native projected receipt at sequence", cut_sequence, flush=True)
                    break
                if sequence != 4:
                    start_worker(before_config, f"original{suffix}-retry-{sequence}")
            if cut_sequence == 0:
                print("The normal collector won all nonzero cuts. Running the independent sequence-zero profile.", flush=True)
                return False
        else:
            stop(worker)
            offline()
            assert acknowledged() == 0

        old_business = business(original, "replica.items")
        old_sink = json.loads(original("SELECT to_jsonb(r) FROM sync_meta.rm_sink_job r"))
        old_schema_receipt = original("SELECT to_jsonb(r) FROM sync_meta.rm_sink_table r")
        cut_position = captured()
        cut_gtid = json.loads(cut_position)["payload"]["gtidSet"]
        expected_gtid = gtid()
        assert mysql(f"SELECT GTID_SUBTRACT('{expected_gtid}','{cut_gtid}'),GTID_SUBTRACT('{cut_gtid}','{expected_gtid}')") == ""
        candidate("CREATE SCHEMA copied; CREATE TABLE copied.ledger(id BIGINT PRIMARY KEY,note VARCHAR(50))")
        rows = original("COPY (SELECT id,note FROM replica.items ORDER BY id) TO STDOUT WITH CSV")
        candidate("COPY copied.ledger FROM STDIN WITH CSV", stdin=rows + "\n")
        assert business(candidate, "copied.ledger") == old_business
        plan_path = root / ("route-plan" + suffix + ".json")
        export = json.loads(execute(packaged + ["review-postgres-cross-database-route", before_config, after_config,
                                                "--export-plan", plan_path]))
        plan = export["plan"]
        digest = export["documentSha256"]
        cut = plan["review"]["cut"]
        assert cut["sequence"] == cut_sequence and cut["generation"] == old_sink["generation"]
        assert cut["sourcePositionSha256"] == hashlib.sha256(cut_position.encode()).hexdigest()
        assert cut["targetReceiptSha256"] == old_sink["transaction_hash"]
        assert cut["retainedProjectionVerified"] == bool(cut_sequence)
        print(f"PASS packaged review binds native MySQL GTIDs, previous sink receipt, and copied rows at sequence {cut_sequence}", flush=True)

        state = root / ("state" + suffix)
        state.mkdir(mode=0o700)
        execute(test_java + ["io.github.rivomesh.cdc.PostgresCrossDatabaseRouteExecutionNative",
                             before_config, after_config, plan_path, digest, state, "true", "false", "CANDIDATE_COMMITTED"], code=86)
        assert original("SELECT count(*) FROM pg_prepared_xacts WHERE database=current_database()") == "1"
        assert candidate("SELECT count(*) FROM pg_prepared_xacts WHERE database=current_database()") == "0"
        assert business(candidate, "copied.ledger") == old_business
        assert candidate("SELECT stream_seq FROM candidate_meta.rm_sink_job") == str(cut_sequence)
        assert captured() == cut_position and acknowledged() == cut_sequence
        mysql(f"START TRANSACTION; UPDATE {source_database}.items SET note='during-outage' WHERE id=1;"
              f"INSERT INTO {source_database}.items VALUES(99,'offline-insert'); COMMIT")
        offline_gtid = gtid()
        assert offline_gtid != expected_gtid and captured() == cut_position
        stop(servers["candidate"], signal.SIGQUIT)
        start_postgres("candidate")
        command = packaged + ["apply-postgres-cross-database-route", before_config, after_config, "--plan", plan_path,
                              "--expect-plan-sha256", digest, "--state-directory", state, "--confirm-offline-exclusive-writers"]
        result = json.loads(execute(command))
        assert result["state"] == "CROSS_DATABASE_ROUTE_APPLIED" and result["sequence"] == cut_sequence
        assert original("SELECT count(*) FROM pg_prepared_xacts WHERE database=current_database()") == "0"
        print("PASS lost candidate commit confirmation recovered after PostgreSQL restart with original captured GTID unchanged", flush=True)
        start_worker(after_config, "candidate" + suffix)
        wait_for("real candidate Worker resumes the MySQL downtime transaction at the next original sequence",
                 lambda: acknowledged() == cut_sequence + 1
                 and candidate("SELECT note FROM copied.ledger WHERE id=1") == "during-outage"
                 and candidate("SELECT note FROM copied.ledger WHERE id=99") == "offline-insert", check_worker=True)
        assert candidate("SELECT snapshot_id FROM candidate_meta.rm_sink_table") == cut["snapshotId"]
        assert candidate("SELECT transaction_id FROM candidate_meta.rm_sink_job").lower() == latest_mysql_gtid(offline_gtid).lower()

        mysql(f"START TRANSACTION; DELETE FROM {source_database}.items WHERE id=99;"
              f"UPDATE {source_database}.items SET note='streaming-after-cut' WHERE id=1; COMMIT")
        live_gtid = gtid()
        wait_for("real post-cut MySQL update and delete apply only to the new target",
                 lambda: acknowledged() == cut_sequence + 2
                 and candidate("SELECT note FROM copied.ledger WHERE id=1") == "streaming-after-cut"
                 and candidate("SELECT count(*) FROM copied.ledger WHERE id=99") == "0", check_worker=True)
        assert candidate("SELECT stream_seq FROM candidate_meta.rm_sink_job") == str(cut_sequence + 2)
        assert candidate("SELECT transaction_id FROM candidate_meta.rm_sink_job").lower() == latest_mysql_gtid(live_gtid).lower()
        assert json.loads(captured())["payload"]["gtidSet"].lower() == live_gtid.lower()
        assert business(original, "replica.items") == old_business
        retired = json.loads(original("SELECT to_jsonb(r) FROM sync_meta.rm_sink_job r"))
        assert old_sink.pop("fingerprint") != retired.pop("fingerprint") and old_sink == retired
        assert old_schema_receipt == original("SELECT to_jsonb(r) FROM sync_meta.rm_sink_table r")
        assert json.loads(execute(command)) == result
        print("PASS snapshot identity, journal generation, GTID continuity, and old business rows and receipt match the cut", flush=True)
        return True

    try:
        for server in ports:
            start_postgres(server, initialize=True)
        assert postgres("original", "SELECT system_identifier FROM pg_control_system()", database="postgres") != postgres(
            "candidate", "SELECT system_identifier FROM pg_control_system()", database="postgres")
        mysql_options = ["--server-id=3311", "--log-bin=source-bin", "--binlog-format=ROW", "--binlog-row-image=FULL",
                         "--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--binlog-transaction-compression=OFF"]
        execute(["docker", "run", "--pull=never", "--rm", "-d", "--name", container, "--memory=768m", "--cpus=0.75",
                 "--label", "rivomesh.verify=postgres-cross-database-mysql", "-p", "127.0.0.1::3306",
                 "-e", "MYSQL_ROOT_PASSWORD=" + password, "-e", "MYSQL_ROOT_HOST=%", args.mysql_docker,
                 "--lower-case-table-names=1", "--mysqlx=0", "--innodb-buffer-pool-size=64M", *mysql_options], timeout=65)
        mysql_port = int(execute(["docker", "port", container, "3306/tcp"]).rsplit(":", 1)[1])
        wait_for("private cached MySQL instance is ready", lambda: mysql("SELECT 1") == "1", seconds=60)
        version = mysql("SELECT VERSION()")
        assert version.startswith("8.4.")
        print("MySQL", version, "/ PostgreSQL", postgres("original", "SHOW server_version", database="postgres"), flush=True)
        classes = root / "classes"
        classes.mkdir()
        fixture = Path(__file__).with_name("PostgresCrossDatabaseRouteExecutionNative.java")
        execute([args.javac, "--release", "21", "-cp", artifact, "-d", classes, fixture])
        test_java = [args.java, "-XX:ActiveProcessorCount=2", "-Xmx256m", "-cp", os.pathsep.join(map(str, (classes, artifact)))]
        if not route_case("sales", "", retain_cdc=True):
            assert route_case("sales_zero", "_zero", retain_cdc=False)
    finally:
        stop(worker)
        for process in servers.values():
            stop(process)
        subprocess.run(["docker", "rm", "-f", container], text=True, capture_output=True, timeout=15)
