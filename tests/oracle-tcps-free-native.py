#!/usr/bin/env python3
"""Exercise Oracle Free TCPS with a native server wallet and explicit JSSE trust."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener


PROBE = r'''
package io.github.rivomesh.platform;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.OracleTcpsAddress;
import java.sql.SQLException;

public final class OracleFreeTcpsProbe {
    public static void main(String[] args) throws Exception {
        String url = args[0];
        boolean expectTls = "read".equals(args[1]);
        if (!OracleTcpsAddress.isValid(url)) throw new AssertionError("Fixture TCPS address was not admitted");
        try (var connection = JdbcConnections.open("oracle.jdbc.OracleDriver", url, "RM_QUERY",
                                                   System.getenv("RM_ORACLE_QUERY_PASSWORD"),
                                                   ConnectionExplorer.timeoutProperties("ORACLE"))) {
            if (!expectTls) throw new AssertionError("Invalid Oracle TLS identity was accepted");
            try (var statement = connection.prepareStatement("""
                    SELECT SYS_CONTEXT('USERENV','NETWORK_PROTOCOL'), SYS_CONTEXT('USERENV','CON_NAME'),
                           SYS_CONTEXT('USERENV','SESSION_USER') FROM DUAL
                    """); var result = statement.executeQuery()) {
                if (!result.next() || !"tcps".equalsIgnoreCase(result.getString(1)) || !"FREEPDB1".equals(result.getString(2))
                        || !"RM_QUERY".equals(result.getString(3))) throw new AssertionError("TCPS service or identity mismatch");
            }
            try (var statement = connection.prepareStatement("SELECT label FROM RM_FIXTURE.ORDERS WHERE id = ?")) {
                statement.setInt(1, 1);
                try (var result = statement.executeQuery()) {
                    if (!result.next() || !"scoped-read".equals(result.getString(1)) || result.next())
                        throw new AssertionError("The configured reporting user could not read its approved row");
                }
            }
        } catch (SQLException rejected) {
            if (expectTls) throw rejected;
            if (OracleTcpsAddress.tlsRejected(rejected)) return;
            throw new AssertionError("Connection was rejected for a reason other than TLS identity or trust", rejected);
        }
    }
}
'''


def run(*command, data=None, env=None, timeout=60):
    return subprocess.run(command, input=data, env=env, check=True, timeout=timeout,
                          text=True, capture_output=True).stdout.strip()


def ready(check, timeout=150):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if observed := check():
                return observed
        except (OSError, subprocess.CalledProcessError, URLError):
            pass
        time.sleep(.6)
    raise AssertionError("Oracle Free fixture did not become ready")


def setup_wallet(args, folder, env):
    wallet = folder / "wallet"
    wallet.mkdir()
    java = args.java_home / "bin/java"
    libraries = os.pathsep.join(str(jar.resolve()) for jar in args.wallet_tool)
    wallet_password = env["RM_ORACLE_WALLET"]
    certificate = folder / "server.pem"
    dn = "CN=verified.oracle.test"
    for command in [
        ["create", "-wallet", wallet, "-pwd", wallet_password, "-auto_login"],
        ["add", "-wallet", wallet, "-pwd", wallet_password, "-dn", dn, "-keysize", "2048",
         "-self_signed", "-validity", "2"],
        ["export", "-wallet", wallet, "-pwd", wallet_password, "-dn", dn, "-cert", certificate],
    ]:
        try:
            run(java, "-cp", libraries, "oracle.security.pki.textui.OraclePKITextUI", "wallet", *command)
        except subprocess.CalledProcessError as failure:
            summary = (failure.stdout + failure.stderr).replace(wallet_password, "[redacted]")
            raise AssertionError(summary[-2200:]) from None
    assert (wallet / "cwallet.sso").is_file() and certificate.is_file(), "Native Oracle wallet was not created"
    trust = folder / "trust.p12"
    run(args.java_home / "bin/keytool", "-importcert", "-noprompt", "-storetype", "PKCS12",
        "-keystore", trust, "-storepass:env", "RM_ORACLE_TRUST", "-alias", "fixture", "-file", certificate, env=env)
    return trust


def listener_config(folder):
    wallet = """
WALLET_LOCATION=(SOURCE=(METHOD=FILE)(METHOD_DATA=(DIRECTORY=/opt/oracle/query-wallet)))
SSL_CLIENT_AUTHENTICATION=FALSE
TLS_CLIENT_AUTHENTICATION=FALSE
TLS_VERSION=1.2
"""
    (folder / "listener.ora").write_text("""
LISTENER =
  (DESCRIPTION_LIST =
    (DESCRIPTION =
      (ADDRESS = (PROTOCOL = IPC)(KEY = EXTPROC_FOR_FREE))
      (ADDRESS = (PROTOCOL = TCP)(HOST = 0.0.0.0)(PORT = 1521))
      (ADDRESS = (PROTOCOL = TCPS)(HOST = 0.0.0.0)(PORT = 2484))
    )
  )
DEFAULT_SERVICE_LISTENER = FREE
""" + wallet)
    (folder / "sqlnet.ora").write_text("""
NAMES.DIRECTORY_PATH=(EZCONNECT,TNSNAMES)
DISABLE_OOB=ON
""" + wallet)


def direct(args, folder, port, trust, env, report):
    compile_path = os.pathsep.join([str(args.artifact.resolve()), str(args.jdbc_driver.resolve())])
    source = folder / "OracleFreeTcpsProbe.java"
    source.write_text(PROBE)
    run(args.java_home / "bin/javac", "--release", "21", "-cp", compile_path, "-d", folder, source)
    cp = os.pathsep.join([str(folder), compile_path])
    hosts = folder / "hosts"
    hosts.write_text("127.0.0.1 localhost verified.oracle.test wrong.oracle.test" + chr(10))
    java = args.java_home / "bin/java"
    base = [java, "-Xmx192m", f"-Djdk.net.hosts.file={hosts}", "-Doracle.net.ssl_version=1.2"]
    trusted = [f"-Djavax.net.ssl.trustStore={trust}", "-Djavax.net.ssl.trustStoreType=PKCS12",
               "-Djavax.net.ssl.trustStorePassword=" + env["RM_ORACLE_TRUST"]]
    identity_suffix = "?ssl_server_dn_match=true&oracle.net.ssl_allow_weak_dn_match=false"

    for host, accepted, options in [("verified.oracle.test", True, trusted),
                                    ("wrong.oracle.test", False, trusted), ("verified.oracle.test", False, [])]:
        endpoint = f"jdbc:oracle:thin:@tcps://{host}:{port}/FREEPDB1" + identity_suffix
        try:
            run(*base, *options, "-cp", cp, "io.github.rivomesh.platform.OracleFreeTcpsProbe",
                endpoint, "read" if accepted else "reject", env=env, timeout=25)
        except subprocess.CalledProcessError as failure:
            diagnostics = (failure.stdout + failure.stderr).replace(env["RM_ORACLE_TRUST"], "[redacted]")
            raise AssertionError(diagnostics[-3500:]) from None
    report["checks"] += ["Oracle TCPS wallet, trusted matching certificate, FREEPDB1 service and scoped account",
                         "wrong hostname and untrusted certificate rejected before returning a connection"]


def console_api(args, folder, port, trust, env, report):
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        control = reservation.getsockname()[1]
    token = secrets.token_hex(24)
    env = env | {"RM_ORACLE_CONSOLE": token}
    configuration = folder / "platform.json"
    platform = {"bind": "127.0.0.1", "port": control, "authToken": "${RM_ORACLE_CONSOLE}",
                "dataDirectory": str(folder / "data"), "tasksDirectory": str(folder / "tasks")}
    if args.workspace_chrome:
        platform["sessions"] = {"secureCookie": False}
    configuration.write_text(json.dumps(platform))
    hosts = folder / "hosts"
    cp = os.pathsep.join([str(args.artifact.resolve()), str(args.jdbc_driver.resolve())])
    client = build_opener(ProxyHandler({}))

    def request(path, document=None, method=None, auth=True):
        headers = {"Authorization": "Bearer " + token} if auth else {}
        body = None
        if document is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(document).encode()
        query = Request(f"http://127.0.0.1:{control}" + path, body, headers, method=method)
        try:
            response = client.open(query, timeout=14)
        except HTTPError as error:
            response = error
        with response:
            return response.status, json.load(response)

    launch = [args.java_home / "bin/java", "-Xmx192m", f"-Djdk.net.hosts.file={hosts}", "-Doracle.net.ssl_version=1.2",
              f"-Djavax.net.ssl.trustStore={trust}", "-Djavax.net.ssl.trustStoreType=PKCS12",
              "-Djavax.net.ssl.trustStorePassword=" + env["RM_ORACLE_TRUST"],
              "-cp", cp, "io.github.rivomesh.Main", "serve", configuration]
    with (folder / "console.log").open("w") as log:
        process = subprocess.Popen(launch, env=env, stdout=log, stderr=log)
        try:
            ready(lambda: request("/readyz", auth=False)[0] == 200, 18)

            def saved(id, address, role="SINK"):
                return request("/api/connections", {"id": id, "name": id, "product": "ORACLE", "endpoint": address,
                    "username": "RM_QUERY", "credential": env["RM_ORACLE_QUERY_PASSWORD"],
                    "roles": {role: {"businessSchema": "RM_FIXTURE"} if role == "SINK" else {}}})

            short = f"jdbc:oracle:thin:@tcps://verified.oracle.test:{port}/FREEPDB1"
            status, definition = saved("oracle-free-tcps", short)
            suffix = "?ssl_server_dn_match=true&oracle.net.ssl_allow_weak_dn_match=false"
            assert status == 201 and definition["endpoint"] == short + suffix, (status, definition)
            assert env["RM_ORACLE_QUERY_PASSWORD"] not in json.dumps(definition)
            status, changed = request("/api/connections/oracle-free-tcps",
                {"expectedRevision": definition["revision"], "name": "native-edit", "endpoint": short,
                 "username": "RM_QUERY"}, method="PUT")
            assert status == 200 and changed["endpoint"] == short + suffix, (status, changed)

            for name, option in [("weak", "?ssl_server_dn_match=false"), ("wallet", "?wallet_location=/private")]:
                status, bad = saved("oracle-" + name, short + option)
                assert status == 400 and bad.get("code") == "CONNECTION_ORACLE_TCPS_OPTIONS_UNSUPPORTED", (status, bad)
            status, source = saved("oracle-tcps-source", short, "SOURCE")
            assert status == 201 and source["endpoint"] == short + suffix, (status, source)
            status, tested = request("/api/connections/oracle-tcps-source/test",
                {"expectedRevision": source["revision"], "role": "SOURCE"})
            assert status == 200 and tested["lastTest"]["status"] == "REACHABLE", (status, tested)
            report["checks"].append("saved Oracle source and destination use canonical TCPS identity checking and reject weak or arbitrary wallet options")

            revision = changed["revision"]
            status, tested = request("/api/connections/oracle-free-tcps/test", {"expectedRevision": revision, "role": "SINK"})
            assert status == 200 and tested["lastTest"]["status"] == "REACHABLE", (status, tested)
            selection = urlencode({"revision": revision, "role": "SINK", "catalog": "FREEPDB1",
                                   "schema": "RM_FIXTURE", "table": "ORDERS"})
            status, relation = request("/api/v1/connections/oracle-free-tcps/relation?" + selection)
            assert status == 200 and {column["name"] for column in relation["relation"]["columns"]} == {"ID", "LABEL"}, (status, relation)
            report["checks"].append("packaged Controller login and V1 Oracle relation catalog over TCPS")

            status, wrong = saved("oracle-wrong-host", short.replace("verified.oracle.test", "wrong.oracle.test"))
            assert status == 201, (status, wrong)
            status, tested = request("/api/connections/oracle-wrong-host/test",
                                     {"expectedRevision": wrong["revision"], "role": "SINK"})
            assert status == 200 and tested["lastTest"]["code"] == "CONNECTION_TLS_REJECTED", (status, tested)
            stale = selection.replace(revision, wrong["revision"])
            status, rejected = request("/api/v1/connections/oracle-wrong-host/relation?" + stale)
            assert status == 409 and rejected.get("code") == "CONNECTION_TLS_REJECTED", (status, rejected)
            report["checks"].append("wrong hostname rejected for connection test and metadata with a sanitized TLS code")

            if args.workspace_chrome:
                status, denied = request("/api/v1/connections/oracle-free-tcps/sql",
                    {"revision": revision, "role": "SINK", "database": "FREEPDB1", "limit": 2,
                     "sql": 'DELETE FROM RM_FIXTURE."Sales Q1"'})
                assert status == 422 and denied["code"] == "SQL_WORKSPACE_DATABASE_ERROR", (status, denied)
                subprocess.run(["node", Path(__file__).parent / "ui/browser-sql-native.mjs", args.workspace_chrome,
                                f"http://127.0.0.1:{control}", "oracle", "oracle-free-tcps", revision],
                               env=env | {"RIVOMESH_NATIVE_BROWSER_TOKEN": token}, check=True, timeout=120)
                report["checks"].append("Chrome Oracle quoted completion, alternative strings, CSV and cancellation history")
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--jdbc-driver", type=Path, required=True)
    parser.add_argument("--java-home", type=Path, required=True)
    parser.add_argument("--wallet-tool", type=Path, action="append", required=True,
                        help="Local Oracle PKI CLI and provider dependency JAR. Repeat for each JAR.")
    parser.add_argument("--image", default="gvenzl/oracle-free:23-slim")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--with-api", action="store_true", help="Also verify saved profiles and native catalog through the Controller API")
    parser.add_argument("--workspace-chrome", type=Path, help="Verify the packaged SQL editor through Chrome")
    args = parser.parse_args()
    if args.workspace_chrome:
        args.with_api = True
    report = {"status": "FAIL", "checks": [], "image": args.image}
    for name, path in [("artifactSha256", args.artifact), ("driverSha256", args.jdbc_driver)]:
        with path.open("rb") as stream:
            report[name] = hashlib.file_digest(stream, "sha256").hexdigest()
    name = "rvm-oracle-tcps-" + secrets.token_hex(5)
    volume = name + "-wallet"
    root, password, wallet = ("RvAa9!" + secrets.token_hex(18) for _ in range(3))
    env = os.environ | {"ORACLE_PASSWORD": root, "RM_ORACLE_QUERY_PASSWORD": password,
                        "RM_ORACLE_WALLET": wallet, "RM_ORACLE_TRUST": secrets.token_hex(20)}

    def docker(*command, data=None, timeout=55):
        return run("docker", *command, data=data, env=env, timeout=timeout)

    def sql(statement):
        return docker("exec", "-i", "--user", "oracle", name, "sqlplus", "-S", "/ as sysdba",
                      data="WHENEVER SQLERROR EXIT SQL.SQLCODE" + chr(10) +
                      "SET HEADING OFF FEEDBACK OFF PAGESIZE 0" + chr(10) + statement + chr(10) + "EXIT" + chr(10))

    try:
        with tempfile.TemporaryDirectory(prefix="rvm-oracle-tcps-") as directory:
            folder = Path(directory)
            trust = setup_wallet(args, folder, env)
            listener_config(folder)
            install = """
chown oracle:oinstall /staged
chmod 0700 /staged
install -o oracle -g oinstall -m 0600 /fixture/wallet/cwallet.sso /fixture/wallet/ewallet.p12 /staged/
install -o oracle -g oinstall -m 0644 /fixture/listener.ora /fixture/sqlnet.ora /staged/
"""
            docker("volume", "create", volume)
            docker("run", "--rm", "-v", str(folder) + ":/fixture:ro", "-v", volume + ":/staged",
                   "--user", "root", "--entrypoint", "/bin/bash", args.image, "-ec", install)
            launch = """
cp /opt/oracle/query-wallet/listener.ora /opt/oracle/query-wallet/sqlnet.ora "$ORACLE_HOME/network/admin/"
exec container-entrypoint.sh
"""
            docker("run", "-d", "--name", name, "--memory", "4g", "--cpus", "4", "-e", "ORACLE_PASSWORD",
                   "-p", "127.0.0.1::2484", "-v", volume + ":/opt/oracle/query-wallet",
                   "--entrypoint", "/bin/bash", args.image, "-ec", launch)
            try:
                ready(lambda: "freepdb1" in docker("exec", name, "lsnrctl", "services").lower())
            except AssertionError:
                log = docker("logs", "--tail", "40", name)
                for secret in (root, password, wallet):
                    log = log.replace(secret, "[redacted]")
                raise AssertionError(log) from None
            ready(lambda: sql("SELECT open_mode FROM v$pdbs WHERE name='FREEPDB1';").strip() == "READ WRITE")
            report["databaseVersion"] = sql("SELECT version_full FROM v$instance;").strip()
            seed = f"""
ALTER SESSION SET CONTAINER=FREEPDB1;
CREATE USER RM_FIXTURE IDENTIFIED BY "{root}" QUOTA 2M ON USERS;
CREATE TABLE RM_FIXTURE.ORDERS(id INTEGER PRIMARY KEY, label VARCHAR2(30));
INSERT INTO RM_FIXTURE.ORDERS VALUES(1, 'scoped-read');
CREATE USER RM_QUERY IDENTIFIED BY "{password}";
GRANT CREATE SESSION TO RM_QUERY;
GRANT SELECT ON RM_FIXTURE.ORDERS TO RM_QUERY;
COMMIT;
"""
            if args.workspace_chrome:
                seed += """
CREATE TABLE RM_FIXTURE."Sales Q1"("Item Value" VARCHAR2(40));
INSERT INTO RM_FIXTURE."Sales Q1" VALUES ('quoted result');
GRANT SELECT ON RM_FIXTURE."Sales Q1" TO RM_QUERY;
GRANT SELECT ON SYS.V_$SESSION TO RM_QUERY;
GRANT SELECT ON SYS.V_$SQL TO RM_QUERY;
COMMIT;
"""
            try:
                sql(seed)
            except subprocess.CalledProcessError as failure:
                details = failure.stdout + failure.stderr
                for secret in (root, password, wallet):
                    details = details.replace(secret, "[redacted]")
                raise AssertionError(details[-2600:]) from None
            endpoint = docker("port", name, "2484/tcp").splitlines()[0].rsplit(":", 1)[-1]
            try:
                direct(args, folder, endpoint, trust, env, report)
                if args.with_api:
                    console_api(args, folder, endpoint, trust, env, report)
            except AssertionError as failure:
                traces = docker("exec", name, "bash", "-ec",
                    "find /opt/oracle/diag/tnslsnr -path '*/trace/listener.log' -exec tail -14 {} +")
                for secret in (root, password, wallet, env["RM_ORACLE_TRUST"]):
                    traces = traces.replace(secret, "[redacted]")
                raise AssertionError(str(failure) + chr(10) + traces[-3600:]) from None
            report["status"] = "PASS"
    finally:
        subprocess.run(["docker", "stop", "-t", "5", name], env=env, capture_output=True, timeout=30)
        subprocess.run(["docker", "rm", name], env=env, capture_output=True, timeout=30)
        subprocess.run(["docker", "volume", "rm", volume], env=env, capture_output=True, timeout=30)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + chr(10))
    print("PASS Oracle Free native TCPS wallet, scoped JDBC and certificate identity")


if __name__ == "__main__":
    main()
