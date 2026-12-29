#!/usr/bin/env python3
"""Exercise the saved-connection SQL workspace against a disposable Dameng database."""

import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener

from broker_source_fixture import await_value, reserve_port


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--driver", type=Path, required=True)
    parser.add_argument("--java", type=Path, required=True)
    parser.add_argument("--outbox",action="store_true")
    args = parser.parse_args()
    project = "rvm-dm-workspace-" + secrets.token_hex(5)
    token = secrets.token_hex(24)
    reader, writer = (secrets.token_hex(12) for _ in range(2))
    fixture_file = Path(__file__).resolve().with_name("dm-compose.yml")
    opener = build_opener(ProxyHandler({}))
    compose = ["docker", "compose", "--env-file", os.devnull, "-p", project, "-f", fixture_file]

    def run(*command, data=None, check=True, timeout=60):
        return subprocess.run([*compose, *command], input=data, text=True, capture_output=True,
                              check=check, timeout=timeout)

    with tempfile.TemporaryDirectory(prefix=project) as directory:
        home = Path(directory)
        port, control = reserve_port(), reserve_port()
        overlay = home / "ports.json"
        overlay.write_text(json.dumps({"services": {"dm": {"ports": [f"127.0.0.1:{port}:5236"]}}}))
        compose.extend(("-f", overlay))
        config = home / "platform.json"
        config.write_text(json.dumps({"bind": "127.0.0.1", "port": control, "autoStart": False,
                                      "authToken": "${RM_DM_WORKSPACE_TOKEN}", "dataDirectory": str(home / "state"),
                                      "tasksDirectory": str(home / "tasks")}))

        def request(path, document=None):
            entry = Request(f"http://127.0.0.1:{control}" + path,
                            headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
                            data=None if document is None else json.dumps(document).encode())
            try:
                response = opener.open(entry, timeout=15)
            except HTTPError as denied:
                response = denied
            with response:
                body = response.read()
                assert not any(value.encode() in body for value in (token, reader, writer))
                return response.status, json.loads(body)

        def save(ident, user, password):
            code, body = request("/api/connections", {"id": ident, "name": ident, "product": "DM",
                "endpoint": f"jdbc:dm://127.0.0.1:{port}?connectTimeout=3000&socketTimeout=5000",
                "username": user, "credential": password, "roles": {"SINK": {}}})
            assert code == 201, body
            return "/api/v1/connections/" + ident, {"revision": body["revision"], "role": "SINK"}

        def execute(connection, statement):
            route, binding = connection
            return request(route + "/sql", binding | {"sql": statement, "limit": 2})

        runtime = None
        try:
            run("up", "--pull", "never", "-d", "--wait", "--wait-timeout", "120", "dm", timeout=130)
            if args.outbox:
                for probe in ("JdbcTableProbe.java","JdbcConflictProbe.java","OutboxProbe.java","JdbcDeliveryProbe.java"):
                    subprocess.run([args.java,"-cp",os.pathsep.join(map(str,(args.artifact,args.driver))),
                                    Path(__file__).parent/"fixtures/workspace"/probe,"DM",
                                    f"jdbc:dm://127.0.0.1:{port}","SYSDBA"],
                                   env=os.environ|dict(OUTBOX_PASSWORD="Sync@Test123"),check=True,timeout=80)
                subprocess.run([sys.executable,Path(__file__).parent/"fixtures/workspace/table_approval.py",
                                args.artifact,args.driver,"DM",f"jdbc:dm://127.0.0.1:{port}"],
                               env=os.environ|dict(OUTBOX_PASSWORD="Sync@Test123"),check=True,timeout=80)
            process = run("exec", "-T", "dm", "sh", "-ec",
                r'exec /opt/dmdbms/bin/disql -S "SYSDBA/\"$SYSDBA_PWD\"@127.0.0.1:5236"', data=f"""
CREATE USER RM_READER IDENTIFIED BY "Dm8!{reader}";
CREATE USER RM_WRITER IDENTIFIED BY "Dm8!{writer}";
GRANT CREATE SESSION TO RM_READER;
GRANT CREATE SESSION, CREATE TABLE TO RM_WRITER;
CREATE TABLE RM_WRITER.EVENTS (ID INTEGER PRIMARY KEY, NOTE VARCHAR(40));
GRANT SELECT ON RM_WRITER.EVENTS TO RM_READER;
EXIT;
""")
            assert "[-" not in process.stdout, process.stdout.replace(reader, "[redacted]").replace(writer, "[redacted]")
            with (home / "runtime.log").open("w") as log:
                runtime = subprocess.Popen([args.java, "-Xmx192m", "-cp",
                    os.pathsep.join(str(path.resolve()) for path in (args.artifact, args.driver)),
                    "io.github.rivomesh.Main", "serve", config], env=os.environ | {"RM_DM_WORKSPACE_TOKEN": token},
                    stdout=log, stderr=subprocess.STDOUT)
                await_value(lambda: request("/readyz")[0], lambda code: code == 200, "RivoMesh API")
                source = save("dm-reader", "RM_READER", "Dm8!" + reader)
                target = save("dm-writer", "RM_WRITER", "Dm8!" + writer)
                path, binding = source
                code, page = request(path + "/catalog?" + urlencode(binding))
                assert code == 200 and len(page["items"]) == 1, page
                catalog = page["items"][0]["name"]
                code, schema = request(path + "/relation?" + urlencode(
                    binding | {"catalog": catalog, "schema": "RM_WRITER", "table": "EVENTS"}))
                assert code == 200 and [column["name"] for column in schema["relation"]["columns"]] == ["ID", "NOTE"], schema
                assert execute(source, "INSERT INTO RM_WRITER.EVENTS VALUES (1,'denied')")[0] == 422
                code, result = execute(target, "INSERT INTO RM_WRITER.EVENTS VALUES (2,'allowed')")
                assert code == 200, result
                code, result = execute(source, "SELECT ID, NOTE FROM RM_WRITER.EVENTS ORDER BY ID")
                assert code == 200 and result["results"][0]["rows"] == [["2", "allowed"]], result
                def rows(statement):
                    code, result = execute(source, statement)
                    assert code == 200, result
                    return result["results"][0]["rows"]

                table = "RM_WRITER.EVENTS"
                assert execute(target, f"INSERT INTO {table} VALUES (3,NULL)")[0] == 200
                page = f"SELECT ID, NOTE FROM {table} ORDER BY ID OFFSET 1 ROWS FETCH NEXT 1 ROWS ONLY"
                assert rows(page) == [["3", None]]
                assert execute(source, f"UPDATE {table} SET NOTE='denied' WHERE ID=3")[0] == 422
                assert execute(target, f"UPDATE {table} SET NOTE='更新' WHERE ID=3 AND NOTE IS NULL")[0] == 200
                assert execute(target, f"DELETE FROM {table} WHERE ID=3 AND NOTE IS NULL")[0] == 200
                assert rows(page) == [["3", "更新"]]
                assert execute(source, f"DELETE FROM {table} WHERE ID=3")[0] == 422
                assert execute(target, f"DELETE FROM {table} WHERE ID=3 AND NOTE='更新'")[0] == 200
                assert rows(f"SELECT ID, NOTE FROM {table}") == [["2", "allowed"]]
                print("DAMENG_SAVED_ROLE_NATIVE_CATALOG_SQL_WRITE_AND_PERMISSION_REFUSAL_OK", flush=True)
        finally:
            if runtime is not None:
                runtime.terminate()
                try:
                    runtime.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    runtime.kill()
                    runtime.wait(timeout=5)
            run("down", "-v", "--remove-orphans", check=False)


if __name__ == "__main__":
    main()
