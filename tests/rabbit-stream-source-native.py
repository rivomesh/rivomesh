#!/usr/bin/env python3
"""Verify RabbitMQ native offsets and PostgreSQL rows using disposable brokers and state."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
from urllib.error import HTTPError
from urllib.request import Request, build_opener, ProxyHandler

from broker_source_fixture import await_value, reserve_port


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--psql", type=Path)
    parser.add_argument("--java", default="java")
    parser.add_argument("--image", default="rabbitmq:4.3.8-alpine")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    artifact = args.artifact.resolve()
    with artifact.open("rb") as data:
        report = {"status": "FAIL", "artifactSha256": hashlib.file_digest(data, "sha256").hexdigest(),
                  "rabbitImage": args.image, "checks": []}
    args.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    node = "rivomesh-dw-rabbit-stream-" + secrets.token_hex(5)
    token, broker_secret, pg_secret = (secrets.token_hex(24) for _ in range(3))
    env = os.environ | {"RABBITMQ_DEFAULT_USER": "fixture", "RABBITMQ_DEFAULT_PASS": broker_secret,
                        "RM_RABBIT_RECEIPT_PASSWORD": broker_secret, "RM_RABBIT_RECEIPT_PG_PASSWORD": pg_secret,
                        "RM_RABBIT_RECEIPT_TOKEN": token}

    def docker(*command):
        return subprocess.run(["docker", *command], check=True, env=env, capture_output=True, text=True, timeout=60).stdout.strip()

    def checked(label):
        print("PASS " + label, flush=True)
        report["checks"].append(label)

    try:
        with tempfile.TemporaryDirectory(prefix="rm-rabbit-", dir="/tmp") as directory:
            home = Path(directory)
            database, sockets = home / "postgres", home / "sockets"
            sockets.mkdir(mode=0o700)
            broker_port, pg_port, control = reserve_port(), reserve_port(), reserve_port()
            while len({broker_port, pg_port, control}) != 3:
                broker_port, pg_port, control = reserve_port(), reserve_port(), reserve_port()
            database_password = home / "pg.pass"
            database_password.write_text(pg_secret + "\n")
            database_password.chmod(0o600)

            def pg(executable, *command, sql=None):
                binary = args.psql if executable == "psql" and args.psql else args.pg_bin / executable
                return subprocess.run([binary, *command], input=sql, check=True, capture_output=True, text=True, timeout=40).stdout.strip()

            def rows():
                return pg("psql", "-AtX", "-v", "ON_ERROR_STOP=1", "-h", str(sockets), "-p", str(pg_port),
                          "-U", "admin", "-d", "postgres", sql="SELECT native_offset, convert_from(message_value,'UTF8') "
                          "FROM inbox.messages ORDER BY native_offset;")

            native_conf = home / "rabbitmq.conf"
            native_conf.write_text(f"stream.listeners.tcp.1 = 5552\nstream.advertised_host = 127.0.0.1\n"
                                   f"stream.advertised_port = {broker_port}\n")
            native_conf.chmod(0o644)
            pg("initdb", "-D", str(database), "--username=admin", "--pwfile", str(database_password),
               "--auth-local=trust", "--auth-host=scram-sha-256", "--encoding=UTF8", "--no-locale")
            pg("pg_ctl", "start", "-D", str(database), "-w", "-l", str(home / "postgres.log"),
               "-o", f"-p {pg_port} -h 127.0.0.1 -c unix_socket_directories={sockets}")
            process = None
            try:
                report["postgresVersion"] = pg("postgres", "--version")
                docker("run", "-d", "--pull", "never", "--name", node, "--hostname", "dw-rabbit-stream",
                       "--memory", "768m", "-e", "RABBITMQ_DEFAULT_USER", "-e", "RABBITMQ_DEFAULT_PASS",
                       "-e", "RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=+S 2:2 +sbwt none +sbwtdcpu none +sbwtdio none",
                       "-p", f"127.0.0.1:{broker_port}:5552", "-v", f"{native_conf}:/etc/rabbitmq/rabbitmq.conf:ro",
                       args.image, "sh", "-ec", "rabbitmq-plugins enable --offline rabbitmq_stream >/dev/null; exec rabbitmq-server")
                await_value(lambda: docker("exec", node, "rabbitmq-diagnostics", "-q", "ping"),
                            lambda text: "succeeded" in text, "RabbitMQ startup")
                support = home / "RabbitStreamFixture.java"
                support.write_text('''import io.github.rivomesh.rabbitstream.internal.client.Environment;
import io.github.rivomesh.rabbitstream.internal.client.OffsetSpecification;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

class RabbitStreamFixture {
    public static void main(String[] args) throws Exception {
        try (var environment = Environment.builder().host("127.0.0.1").port(Integer.parseInt(args[0]))
                .username("fixture").password(System.getenv("RM_RABBIT_RECEIPT_PASSWORD")).build()) {
            if ("ready".equals(args[1])) {
                environment.streamExists("orders");
                System.out.println("ready");
                return;
            }
            if ("replace".equals(args[1])) environment.deleteStream("orders");
            if ("seed".equals(args[1]) || "replace".equals(args[1])) environment.streamCreator().stream("orders").create();
            if ("offset".equals(args[1])) {
                try (var consumer = environment.consumerBuilder().stream("orders").name(args[2])
                        .manualTrackingStrategy().builder().offset(OffsetSpecification.next())
                        .messageHandler((context, message) -> context.processed()).build()) {
                    System.out.println(consumer.storedOffset());
                }
            } else try (var producer = environment.producerBuilder().stream("orders").build()) {
                var result = new CompletableFuture<Boolean>();
                producer.send(producer.messageBuilder().addData(args[2].getBytes(StandardCharsets.UTF_8)).build(),
                        status -> result.complete(status.isConfirmed()));
                if (!result.get(6, TimeUnit.SECONDS)) throw new IllegalStateException("BROKER_PUBLISH_NOT_CONFIRMED");
            }
        }
    }
}
''')

                def native(operation, value):
                    return subprocess.run([args.java, "-cp", artifact, support, str(broker_port), operation, value],
                                          env=env, check=True, capture_output=True, text=True, timeout=15).stdout.strip()

                await_value(lambda: native("ready", ""), lambda result: result == "ready", "native Stream listener startup")
                native("seed", "first")
                platform = home / "platform.json"
                platform.write_text(json.dumps({"bind": "127.0.0.1", "port": control,
                    "authToken": "${RM_RABBIT_RECEIPT_TOKEN}", "dataDirectory": str(home / "state"),
                    "tasksDirectory": str(home / "tasks"), "pollMillis": 200, "autoStart": False}))
                opener = build_opener(ProxyHandler({}))

                def request(path, method="GET", payload=None):
                    message = Request(f"http://127.0.0.1:{control}" + path, method=method,
                                      data=None if payload is None else json.dumps(payload).encode(), headers={
                                          "Authorization": "Bearer " + token, "Content-Type": "application/json",
                                          "X-Request-ID": "rabbit_" + secrets.token_hex(12),
                                      })
                    try:
                        response = opener.open(message, timeout=6)
                    except HTTPError as denied:
                        response = denied
                    with response:
                        return response.status, json.load(response)

                def start(log):
                    return subprocess.Popen([args.java, "-Xmx256m", "-jar", artifact, "serve", platform],
                                            env=env, stdout=log, stderr=subprocess.STDOUT)

                task = "/api/tasks/rabbit-native"
                with (home / "platform.log").open("w") as log:
                    process = start(log)
                    await_value(lambda: request("/readyz"), lambda result: result[0] == 200, "RivoMesh startup")
                    status, created = request("/api/tasks", "POST", {"config": {"formatVersion": 1,
                        "pipelineId": "rabbit-native", "databases": ["rabbitmq"], "source": {
                            "type": "RABBITMQ_STREAM", "clusterId": "fixture-rabbit", "username": "fixture",
                            "password": "${RM_RABBIT_RECEIPT_PASSWORD}", "rabbitStream": {
                                "host": "127.0.0.1", "port": broker_port, "stream": "orders", "consumer": "native-fixture"}},
                        "targets": [{"id": "postgres", "product": "POSTGRESQL", "syncMode": "INCREMENTAL_ONLY",
                            "url": f"jdbc:postgresql://127.0.0.1:{pg_port}/postgres", "username": "admin",
                            "password": "${RM_RABBIT_RECEIPT_PG_PASSWORD}", "metadataSchema": "control",
                            "mappings": {"rabbitmq": "inbox"}}]}})
                    assert status == 201, created
                    status, launched = request(task + "/actions", "POST", {"expectedRevision": created["revision"], "action": "START"})
                    assert status == 202, launched

                    def cursor():
                        return request(task)[1].get("status", {}).get("sourcePosition", {}).get("payload", {})

                    try:
                        await_value(rows, lambda result: result == "0|first", "first PostgreSQL message")
                    except AssertionError as missing:
                        view = request(task)[1]
                        raise AssertionError({"workerState": view.get("workerState"), "problem": view.get("problem"),
                                              "status": view.get("status"), "diagnostics": request(task + "/diagnostics?limit=6")}) from missing
                    consumed = cursor()
                    await_value(lambda: native("offset", consumed["consumer"]), lambda offset: offset == "0", "broker native offset 0")
                    checked("RabbitMQ named native offset 0 is confirmed and PostgreSQL has the exact first row")

                    docker("restart", node)
                    await_value(lambda: native("ready", ""), lambda result: result == "ready", "native Stream listener recovery")
                    native("publish", "second")
                    restored = await_value(rows, lambda result: [line.split("|", 1)[1] for line in result.splitlines()]
                                           == ["first", "second"], "resume after broker restart")
                    second_offset = restored.splitlines()[1].split("|", 1)[0]
                    await_value(lambda: native("offset", consumed["consumer"]), lambda offset: offset == second_offset, "second native offset")
                    checked("Restarting the broker preserves the named offset and the running task resumes without duplicating the first row")

                    process.terminate()
                    process.wait(timeout=20)
                    native("publish", "third")
                    process = start(log)
                    final = await_value(rows, lambda result: [line.split("|", 1)[1] for line in result.splitlines()]
                                        == ["first", "second", "third"], "resume after controller restart")
                    final_offset = final.splitlines()[2].split("|", 1)[0]
                    await_value(lambda: native("offset", consumed["consumer"]), lambda offset: offset == final_offset, "third native offset")
                    checked("The controller restarts from the retained message witness and reconciles the durable native offset")

                    process.terminate()
                    process.wait(timeout=20)
                    native("replace", "replacement")
                    process = start(log)
                    await_value(lambda: request(task), lambda result:
                                result[0] == 200 and result[1].get("status", {}).get("error_code")
                                == "RABBIT_STREAM_SOURCE_RETAINED_OFFSET_UNAVAILABLE", "same-name stream replacement refused")
                    assert rows() == final
                    checked("A replacement stream without the retained offset is refused without changing delivered rows")
                report["status"] = "PASS"
            finally:
                if process is not None and process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=20)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
                pg("pg_ctl", "stop", "-D", str(database), "-w", "-m", "fast")
    finally:
        subprocess.run(["docker", "rm", "-f", "-v", node], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
        (args.output / "manifest.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
