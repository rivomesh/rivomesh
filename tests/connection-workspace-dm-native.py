#!/usr/bin/env python3
"""Exercise the saved-connection SQL workspace against a disposable Dameng database."""

import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess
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
