#!/usr/bin/env python3
"""Verify the built-in H2 product against native H2, MySQL and PostgreSQL servers."""

import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import re
import runpy
import secrets
import subprocess
from urllib.error import HTTPError
from urllib.parse import urlencode

HELPERS = runpy.run_path(str(Path(__file__).with_name("message-connector-external.py")))
command, wait_for, port, launch, stop, free_origin, request, check_logo = (
    HELPERS[key] for key in ("command", "wait_for", "port", "launch", "stop", "free_origin", "auth_request", "check_logo")
)
H2 = "H2_DATABASE"
MAIN = "io.github.rivomesh.Main"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("java", "artifact", "output"):
        parser.add_argument("--" + key, type=lambda value: Path(value).absolute(), required=True)
    parser.add_argument("--resume-artifact", type=lambda value: Path(value).resolve(strict=True))
    args = parser.parse_args()
    root = args.output
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    data = root / "database"
    data.mkdir()
    token, h2_password, mysql_password, pg_password = (secrets.token_hex(20) for _ in range(4))
    tcp_port = free_origin().rsplit(":", 1)[1]
    origin = free_origin()
    mysql = "rm-h2-product-" + secrets.token_hex(5)
    postgres = "rm-h2-pg-" + secrets.token_hex(5)
    platform = root / "platform.json"
    write(platform, {"bind": "127.0.0.1", "port": int(origin.rsplit(":", 1)[1]), "authToken": token,
        "tasksDirectory": str(root / "tasks"), "dataDirectory": str(root / "controller"), "pollMillis": 500,
        "sessions": {"secureCookie": False}, "workspaceAdvice": {"endpoint": "retired", "apiKeyEnvironment": "RM_LEGACY_MODEL_TOKEN"}})

    def endpoint(database):
        return f"jdbc:h2:tcp://127.0.0.1:{tcp_port}/{database}"

    def h2_sql(database, sql):
        return command(str(args.java), "-cp", str(args.artifact), "org.h2.tools.Shell",
                       "-url", endpoint(database), "-user", "sa", "-password", h2_password,
                       "-sql", sql, "-list", check=False).stdout

    def mysql_sql(sql, check=True):
        return command("docker", "exec", "-e", f"MYSQL_PWD={mysql_password}", mysql,
                       "mysql", "--protocol=TCP", "-h127.0.0.1", "-uroot", "-BNe", sql, check=check)

    def pg_sql(sql, check=True):
        result = command("docker", "exec", "-e", f"PGPASSWORD={pg_password}", postgres,
                         "psql", "-h", "127.0.0.1", "-U", "postgres", "-Atq",
                         "-v", "ON_ERROR_STOP=1", "-c", sql, check=False)
        if check and result.returncode:
            raise RuntimeError(result.stderr)
        return result

    def api(path, payload=None):
        try:
            return request(origin, token, path, payload)
        except HTTPError as failure:
            raise RuntimeError(f"{path}: {failure.code}: {failure.read().decode()}") from failure

    def controller(log, artifact=None):
        process = launch(str(args.java), artifact or args.artifact, platform, root / log)
        try:
            wait_for("controller readiness", lambda: api("/readyz"))
        except BaseException:
            stop(process)
            raise
        return process

    def save(ident, product, address, user, password, roles):
        return api("/api/connections", {"id": ident, "name": ident, "product": product, "endpoint": address,
            "username": user, "credential": password, "roles": {role: {} for role in roles}})

    def probe(connection, role):
        tested = api(f"/api/connections/{connection['id']}/test",
                     {"expectedRevision": connection["revision"], "role": role})
        assert "CONNECTION_REACHABLE" in json.dumps(tested), tested

    def bound(connection, role):
        return {"id": connection["id"], "revision": connection["revision"], "role": role}

    def start(config, bindings):
        api("/api/v1/tasks", {"config": config, "bindings": bindings})
        task = f"/api/tasks/{config['pipelineId']}"
        api(task + "/actions", {"action": "START", "expectedRevision": api(task)["revision"]})

    def receipt(task="h2-incremental"):
        assert task in {"h2-incremental", "h2-pg-incremental"}
        result = h2_sql("target", f"""SELECT FINGERPRINT || '|' || GENERATION || '|' || STREAM_SEQ || '|' ||
            TRANSACTION_HASH AS PROOF FROM "sync_meta"."rm_sink_job"
            WHERE PIPELINE_ID = '{task}' AND STREAM_SEQ > 0""")
        match = re.search(r"PROOF:\s+([a-f0-9]{64}\|[^\r\n]+)", result)
        return match.group(1).split("|") if match else None

    config = {"formatVersion": 1, "nodeId": "h2-test", "journal": {"mode": "EXTERNAL", "product": H2, "namespace": "journal"},
              "targets": [{"id": "target-1", "product": H2, "metadataSchema": "sync_meta"}]}

    with ExitStack() as cleanup:
        log = cleanup.enter_context((root / "h2.log").open("w"))
        server = subprocess.Popen([args.java, "-Dh2.bindAddress=127.0.0.1", "-cp", args.artifact, "org.h2.tools.Server",
            "-tcp", "-tcpPort", tcp_port, "-baseDir", data, "-ifNotExists"], stdout=log, stderr=log)
        cleanup.callback(stop, server)
        wait_for("H2 TCP", lambda: "H2_OK" in h2_sql("source", "SELECT 'H2_OK'"))
        for database in ("target", "journal"):
            assert "H2_OK" in h2_sql(database, "SELECT 'H2_OK'")
        output = h2_sql("source", """CREATE TABLE PUBLIC.ORDERS (ID BIGINT PRIMARY KEY, NOTE VARCHAR(50),
            SAMPLE_TIME TIME(6), PAYLOAD JSON, OBSERVED TIMESTAMP(6) WITH TIME ZONE);
            INSERT INTO PUBLIC.ORDERS VALUES (1,'native snapshot',TIME '12:30:00.123456',
                JSON '{"qty":2}',TIMESTAMP WITH TIME ZONE '2026-01-02 09:10:11.123456+08:00')""")
        assert "Error" not in output, output

        command("docker", "run", "--rm", "-d", "--pull=never", "--name", mysql, "-p", "127.0.0.1::3306",
                "--tmpfs", "/var/lib/mysql:rw,mode=1777", "-e", f"MYSQL_ROOT_PASSWORD={mysql_password}",
                "-e", "MYSQL_ROOT_HOST=%", "mysql:8.4.13", "--server-id=83", "--log-bin=mysql-bin",
                "--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--binlog-row-image=FULL",
                "--innodb-buffer-pool-size=64M")
        cleanup.callback(command, "docker", "stop", mysql, check=False)
        wait_for("MySQL readiness", lambda: mysql_sql("SELECT 1", check=False).returncode == 0)
        mysql_sql("CREATE DATABASE fixture; CREATE TABLE fixture.orders (id bigint PRIMARY KEY, note varchar(50));"
                  "INSERT INTO fixture.orders VALUES (1,'initial');")
        mysql_port = port(mysql, 3306)

        command("docker", "run", "--rm", "-d", "--pull=never", "--name", postgres, "-p", "127.0.0.1::5432",
                "--tmpfs", "/var/lib/postgresql/data:rw,mode=1777", "-e", f"POSTGRES_PASSWORD={pg_password}",
                "postgres:17.12", "-c", "wal_level=logical")
        cleanup.callback(command, "docker", "stop", postgres, check=False)
        wait_for("PostgreSQL readiness", lambda: pg_sql("SELECT 1", check=False).returncode == 0)
        pg_sql("""CREATE SCHEMA h2_source; CREATE TABLE h2_source.orders (id bigint PRIMARY KEY, note text);
            ALTER TABLE h2_source.orders REPLICA IDENTITY FULL;
            INSERT INTO h2_source.orders VALUES (1,'postgres snapshot');
            CREATE PUBLICATION h2_pub FOR TABLE h2_source.orders;""")
        pg_url = f"jdbc:postgresql://127.0.0.1:{port(postgres, 5432)}/postgres"

        snapshot = json.loads(json.dumps(config))
        snapshot.update(pipelineId="h2-snapshot",
            source={"type": H2, "clusterId": "h2-source", "database": "SOURCE", "topology": "SINGLE"},
            databases=["PUBLIC"], sourceTables={"PUBLIC": ["ORDERS"]})
        snapshot["targets"][0].update(syncMode="SNAPSHOT_ONLY", mappings={"PUBLIC": "h2copy"})
        direct = json.loads(json.dumps(snapshot))
        direct["source"].update(jdbc={"url": endpoint("source")}, username="sa", password=h2_password)
        direct["targets"][0].update(url=endpoint("target"), username="sa", password=h2_password)
        direct["journal"].update(url=endpoint("journal"), username="sa", password=h2_password)
        cli_file = root / "task-check.json"
        write(cli_file, direct)
        try:
            checked = command(str(args.java), "-cp", str(args.artifact), MAIN, "check", str(cli_file), check=False)
            assert checked.returncode == 0, checked.stderr
            assert json.loads(checked.stdout)["journal"]["storageProfile"] == "H2_MVSTORE_JOURNAL_V1"
        finally:
            cli_file.unlink()

        with ExitStack() as first:
            first.callback(stop, controller("controller.log"))
            try:
                request(origin, token, "/api/v1/workspace/advice", {})
            except HTTPError as failure:
                assert failure.code == 404, failure.code
            else:
                raise AssertionError("workspace advice endpoint is still registered")
            products = {row["id"]: row for row in api("/api/connection-products")}
            product = products[H2]
            assert {"SOURCE", "SINK", "SQL"} <= {role["role"] for role in product["roles"]}, product
            check_logo(origin, product["jdbcConnector"]["logo"])
            capabilities = [row for row in api("/api/capabilities") if row["id"] == H2]
            roles = {row["role"]: row for row in capabilities}
            assert {"SOURCE", "SINK", "JOURNAL"} <= roles.keys(), roles
            for role in ("SOURCE", "SINK"):
                assert roles[role]["status"] == roles[role]["sqlWorkspace"] == "VERIFIED", roles[role]
                assert roles[role]["journalConnection"] == "VERIFIED", roles[role]

            source = save("h2-source", H2, endpoint("source"), "sa", h2_password, ["SOURCE"])
            target = save("h2-target", H2, endpoint("target"), "sa", h2_password, ["SINK"])
            journal = save("h2-journal", H2, endpoint("journal"), "sa", h2_password, ["SINK"])
            for database, role in [(source, "SOURCE"), (target, "SINK"), (journal, "SINK")]:
                probe(database, role)
            for database, role in [(source, "SOURCE"), (target, "SINK")]:
                checks = api(f"/api/connections/{database['id']}/preflight",
                    {"expectedRevision": database["revision"], "role": role})["checks"]
                assert any(row["id"] == "CONNECTION_PRODUCT_PROFILE" and row["status"] == "VERIFIED"
                           for row in checks), checks
            scope = {"revision": source["revision"], "role": "SOURCE"}
            path = "/api/v1/connections/h2-source"
            catalog = api(path + "/catalog?" + urlencode(scope))["items"][0]["name"]
            page = api(path + "/catalog?" + urlencode(scope | {"catalog": catalog}))
            assert any(item["name"] == "PUBLIC" for item in page["items"]), page
            page = api(path + "/relation?" + urlencode(scope | {"catalog": catalog, "schema": "PUBLIC", "table": "ORDERS"}))
            assert [item["name"] for item in page["relation"]["columns"]] == ["ID", "NOTE", "SAMPLE_TIME", "PAYLOAD", "OBSERVED"], page
            result = api(path + "/sql", scope | {"sql": "SELECT NOTE FROM PUBLIC.ORDERS", "limit": 2})
            assert result["results"][0]["rows"] == [["native snapshot"]], result
            preflight = api("/api/connections/h2-journal/preflight",
                {"expectedRevision": journal["revision"], "role": "SINK", "journalNamespace": "journal"})
            assert any(row["status"] == "VERIFIED" for row in preflight["checks"]), preflight

            targets = {"target-1": bound(target, "SINK")}
            bindings = {"targets": targets, "journal": bound(journal, "SINK")}
            start(snapshot, bindings | {"source": bound(source, "SOURCE")})
            wait_for("H2 source full load", lambda: "native snapshot" in
                h2_sql("target", 'SELECT "NOTE" FROM "h2copy"."ORDERS" WHERE "ID"=1'))

            values = h2_sql("target", """SELECT "SAMPLE_TIME", "PAYLOAD", "OBSERVED"
                FROM "h2copy"."ORDERS" WHERE "ID"=1""")
            assert all(value in values for value in ("12:30:00.123456", '{"qty":2}', "01:10:11.123456")), values

            pg_connection = save("postgres-h2", "POSTGRESQL", pg_url, "postgres", pg_password, ["SOURCE", "SINK"])
            pg_snapshot = json.loads(json.dumps(snapshot))
            pg_snapshot["pipelineId"] = "h2-to-pg-snapshot"
            pg_snapshot["targets"][0].update(product="POSTGRESQL", mappings={"PUBLIC": "h2_postgres"})
            start(pg_snapshot, bindings | {"source": bound(source, "SOURCE"),
                  "targets": {"target-1": bound(pg_connection, "SINK")}})
            wait_for("H2 full load to PostgreSQL", lambda: pg_sql("""SELECT "PAYLOAD"->>'qty'
                FROM h2_postgres."ORDERS" WHERE "ID"=1""", check=False).stdout.strip() == "2")

            pg_incremental = json.loads(json.dumps(config))
            pg_incremental.update(pipelineId="h2-pg-incremental",
                source={"type": "POSTGRESQL", "clusterId": "postgres-h2", "topology": "SINGLE",
                        "database": "postgres", "expectedVersion": "17",
                        "postgresql": {"publication": "h2_pub", "slotPrefix": "h2_pg"}},
                databases=["h2_source"], sourceTables={"h2_source": ["orders"]})
            pg_incremental["targets"][0]["mappings"] = {"h2_source": "pg_replica"}
            start(pg_incremental, bindings | {"source": bound(pg_connection, "SOURCE")})
            wait_for("PostgreSQL full load to H2", lambda: "postgres snapshot" in
                h2_sql("target", 'SELECT "note" FROM "pg_replica"."orders" WHERE "id"=1'))
            pg_sql("INSERT INTO h2_source.orders VALUES (2,'postgres change');")
            pg_before = wait_for("first PostgreSQL incremental receipt", lambda: receipt("h2-pg-incremental"))

            mysql_connection = save("mysql-h2", "MYSQL", f"jdbc:mysql://127.0.0.1:{mysql_port}/fixture",
                                    "root", mysql_password, ["SOURCE"])
            incremental = json.loads(json.dumps(config))
            incremental.update(pipelineId="h2-incremental", source={"type": "MYSQL", "clusterId": "mysql-h2",
                "serverId": 918510, "expectedVersion": "8.4"}, databases=["fixture"], sourceTables={"fixture": ["orders"]})
            incremental["targets"][0]["mappings"] = {"fixture": "replica"}
            start(incremental, bindings | {"source": bound(mysql_connection, "SOURCE")})
            wait_for("MySQL full load to H2", lambda: "initial" in
                h2_sql("target", 'SELECT "note" FROM "replica"."orders" WHERE "id"=1'))
            mysql_sql("INSERT INTO fixture.orders VALUES (2,'inserted')")
            before = wait_for("first H2 incremental receipt", receipt)

        mysql_sql("START TRANSACTION; UPDATE fixture.orders SET note='resumed' WHERE id=1;"
                  "DELETE FROM fixture.orders WHERE id=2; COMMIT;")
        pg_sql("BEGIN; UPDATE h2_source.orders SET note='postgres resumed' WHERE id=1;"
               "DELETE FROM h2_source.orders WHERE id=2; COMMIT;")
        cleanup.callback(stop, controller("restarted.log", args.resume_artifact))
        after = wait_for("H2 continuation receipt", lambda: value if
                         (value := receipt()) and int(value[2]) == int(before[2]) + 1 else None)
        assert after[:2] == before[:2] and after[3] != before[3]
        assert "resumed" in h2_sql("target", 'SELECT "note" FROM "replica"."orders" WHERE "id"=1')
        assert "MISSING" in h2_sql("target", """SELECT CASE WHEN COUNT(*)=0 THEN 'MISSING' ELSE 'PRESENT' END
            FROM "replica"."orders" WHERE "id"=2""")
        pg_after = wait_for("PostgreSQL to H2 continuation receipt", lambda: value if
                            (value := receipt("h2-pg-incremental")) and int(value[2]) == int(pg_before[2]) + 1 else None)
        assert pg_after[:2] == pg_before[:2] and pg_after[3] != pg_before[3]
        assert "postgres resumed" in h2_sql("target", 'SELECT "note" FROM "pg_replica"."orders" WHERE "id"=1')
        assert "MISSING" in h2_sql("target", """SELECT CASE WHEN COUNT(*)=0 THEN 'MISSING' ELSE 'PRESENT' END
            FROM "pg_replica"."orders" WHERE "id"=2""")
    print("H2_TCP_SOURCE_TARGET_CONSOLE_EXTERNAL_JOURNAL_AND_RESTART_ACCEPTED")


def write(path, document):
    path.touch(mode=0o600, exist_ok=False)
    path.write_text(json.dumps(document))


if __name__ == "__main__":
    main()
