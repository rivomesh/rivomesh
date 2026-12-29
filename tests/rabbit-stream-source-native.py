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

from broker_source_fixture import (
    await_value, isolate_rabbit_stream_host, rabbit_stream_cluster_writer, rabbit_stream_listener,
    rejoin_rabbit_stream_host, remove_rabbit_stream_cluster, reserve_port, start_rabbit_stream_cluster,
    stop_rabbit_stream_host,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    postgres = parser.add_mutually_exclusive_group(required=True)
    postgres.add_argument("--pg-bin", type=Path)
    postgres.add_argument("--postgres-image", help="Use an isolated local PostgreSQL container")
    parser.add_argument("--psql", type=Path)
    parser.add_argument("--java", default="java")
    parser.add_argument("--image", default="rabbitmq:4.3.8-alpine")
    topology = parser.add_mutually_exclusive_group()
    topology.add_argument("--tls", action="store_true", help="Use a TLS-only Stream listener with a private CA")
    topology.add_argument("--cluster", action="store_true", help="Stop the writer in a three-broker Stream cluster")
    parser.add_argument("--super-stream", action="store_true", help="Validate three fixed native partitions")
    parser.add_argument("--simulate-hosts", action="store_true",
                        help="Isolate and rejoin the writer, then crash the new writer after replica recovery")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.simulate_hosts and not (args.cluster and args.super_stream):
        parser.error("--simulate-hosts requires --cluster --super-stream")
    artifact = args.artifact.resolve()
    with artifact.open("rb") as data:
        report = {"status": "FAIL", "artifactSha256": hashlib.file_digest(data, "sha256").hexdigest(),
                  "rabbitImage": args.image, "tls": args.tls, "cluster": args.cluster,
                  "superStream": args.super_stream, "simulatedHosts": args.simulate_hosts, "checks": []}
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

    cluster = {}
    pg_container = None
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
                if pg_container:
                    return subprocess.run(["docker", "exec", "-i", pg_container, executable, *command],
                                          input=sql, check=True, capture_output=True, text=True, timeout=40).stdout.strip()
                binary = args.psql if executable == "psql" and args.psql else args.pg_bin / executable
                return subprocess.run([binary, *command], input=sql, check=True, capture_output=True, text=True, timeout=40).stdout.strip()

            def rows():
                prefix = "stream_name," if args.super_stream else ""
                order = "stream_name," if args.super_stream else ""
                address = [] if pg_container else ["-h", str(sockets), "-p", str(pg_port)]
                return pg("psql", "-AtX", "-v", "ON_ERROR_STOP=1", *address,
                          "-U", "admin", "-d", "postgres", sql=f"SELECT {prefix}native_offset, convert_from(message_value,'UTF8') "
                          f"FROM inbox.messages ORDER BY {order}native_offset;")

            listener, mounts, env = rabbit_stream_listener(home, broker_port, args.tls, env)
            if args.postgres_image:
                env["POSTGRES_PASSWORD"] = pg_secret
                pg_container = docker("run", "-d", "--pull", "never", "-e", "POSTGRES_USER=admin",
                                      "-e", "POSTGRES_PASSWORD", "-e", "POSTGRES_DB=postgres",
                                      "-p", f"127.0.0.1:{pg_port}:5432", args.postgres_image).strip()
                await_value(lambda: docker("exec",pg_container,"pg_isready","-h","127.0.0.1","-U","admin","-d","postgres"),
                            lambda result: "accepting connections" in result, "PostgreSQL TCP startup", 70)
            else:
                pg("initdb", "-D", str(database), "--username=admin", "--pwfile", str(database_password),
                   "--auth-local=trust", "--auth-host=scram-sha-256", "--encoding=UTF8", "--no-locale")
                pg("pg_ctl", "start", "-D", str(database), "-w", "-l", str(home / "postgres.log"),
                   "-o", f"-p {pg_port} -h 127.0.0.1 -c unix_socket_directories={sockets}")
            process = None
            try:
                report["postgresVersion"] = pg("postgres", "--version")
                if args.cluster:
                    cluster = start_rabbit_stream_cluster(docker, home, args.image, node, broker_port,
                                                          separate_volumes=args.simulate_hosts)
                else:
                    docker("run", "-d", "--pull", "never", "--name", node, "--hostname", "dw-rabbit-stream",
                           "--memory", "768m", "-e", "RABBITMQ_DEFAULT_USER", "-e", "RABBITMQ_DEFAULT_PASS",
                           "-e", "RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=+S 2:2 +sbwt none +sbwtdcpu none +sbwtdio none",
                           "-p", f"127.0.0.1:{broker_port}:{listener}", *mounts,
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
        String stream = args[3];
        var builder = Environment.builder().host("127.0.0.1").port(Integer.parseInt(args[0]))
                .username("fixture").password(System.getenv("RM_RABBIT_RECEIPT_PASSWORD"));
        if (Boolean.parseBoolean(System.getenv("RM_RABBIT_TEST_TLS"))) builder.tls();
        try (var environment = builder.build()) {
            if ("prepare-super".equals(args[1])) {
                environment.streamCreator().stream(stream).superStream().partitions(3).creator().create();
                return;
            }
            if ("delete-super".equals(args[1])) {
                environment.deleteSuperStream(stream);
                return;
            }
            if ("delete".equals(args[1])) {
                environment.deleteStream(stream);
                return;
            }
            if ("ready".equals(args[1])) {
                environment.streamExists(stream);
                System.out.println("ready");
                return;
            }
            if ("replace".equals(args[1])) environment.deleteStream(stream);
            if ("seed".equals(args[1]) || "replace".equals(args[1])) environment.streamCreator().stream(stream).create();
            if ("offset".equals(args[1])) {
                try (var consumer = environment.consumerBuilder().stream(stream).name(args[2])
                        .manualTrackingStrategy().builder().offset(OffsetSpecification.next())
                        .messageHandler((context, message) -> context.processed()).build()) {
                    System.out.println(consumer.storedOffset());
                }
            } else try (var producer = environment.producerBuilder().stream(stream).build()) {
                var result = new CompletableFuture<Boolean>();
                producer.send(producer.messageBuilder().addData(args[2].getBytes(StandardCharsets.UTF_8)).build(),
                        status -> result.complete(status.isConfirmed()));
                if (!result.get(6, TimeUnit.SECONDS)) throw new IllegalStateException("BROKER_PUBLISH_NOT_CONFIRMED");
            }
        }
    }
}
''')

                def native(operation, value="", stream="orders"):
                    latest = subprocess.run([args.java, "-cp", artifact, support, str(broker_port), operation, value, stream],
                                            env=env, check=True, capture_output=True, text=True, timeout=20)
                    return latest.stdout.strip()

                await_value(lambda: native("ready", ""), lambda result: result == "ready", "native Stream listener startup")
                names = ["orders-0", "orders-1", "orders-2"]
                if args.super_stream:
                    native("prepare-super")
                    for index, partition in enumerate(names):
                        native("publish", f"first-{index}", partition)
                else:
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
                                "host": "127.0.0.1", "port": broker_port, "tls": args.tls,
                                "additionalEndpoints": [f"rabbitmq-stream://127.0.0.1:{port}/%2F"
                                                        for port in list(cluster.values())[1:]],
                                "stream": "orders", "consumer": "native-fixture",
                                **({"superStreamPartitions": 3} if args.super_stream else {})}},
                        "targets": [{"id": "postgres", "product": "POSTGRESQL", "syncMode": "INCREMENTAL_ONLY",
                            "url": f"jdbc:postgresql://127.0.0.1:{pg_port}/postgres", "username": "admin",
                            "password": "${RM_RABBIT_RECEIPT_PG_PASSWORD}", "metadataSchema": "control",
                            "mappings": {"rabbitmq": "inbox"}}]}})
                    assert status == 201, created
                    status, launched = request(task + "/actions", "POST", {"expectedRevision": created["revision"], "action": "START"})
                    assert status == 202, launched

                    def cursor():
                        return request(task)[1].get("status", {}).get("sourcePosition", {}).get("payload", {})

                    if args.super_stream:
                        def assert_partition_offsets(expected):
                            vector = await_value(cursor, lambda result: all(name in result for name in names),
                                                 "Super Stream checkpoint vector")
                            assert vector["superStream"] == "orders"
                            for name, value in zip(names, expected):
                                position = json.loads(vector[name])["payload"]
                                assert position["stream"] == name and int(position["last"]) == value, position
                                await_value(lambda: native("offset", position["consumer"], name),
                                            lambda offset: int(offset) == value, f"native tracking for {name}")

                        initial = "\n".join(f"{name}|0|first-{i}" for i, name in enumerate(names))
                        await_value(rows, lambda result: result == initial, "same native offsets in all partitions")
                        assert_partition_offsets([0, 0, 0])
                        checked("Three partitions share native offset 0 without colliding in PostgreSQL")

                        if cluster:
                            leader = await_value(lambda: rabbit_stream_cluster_writer(docker, node, names[0], 3),
                                                 bool, "Original partition writer", 60)
                            network = node + "-net"
                            observer = next(member for member in cluster if member != leader)
                            if args.simulate_hosts:
                                original_host = isolate_rabbit_stream_host(docker, network, leader, observer)
                                checked("Disconnected the original writer's network while its process and local volume stayed up")
                            else:
                                docker("stop", leader)
                            broker_port = cluster[observer]
                            await_value(lambda: rabbit_stream_cluster_writer(docker, observer, names[0], 2),
                                        lambda writer: writer and writer != leader, "New partition writer", 110)
                        else:
                            docker("restart", node)
                        await_value(lambda: native("ready", stream=names[0]), lambda result: result == "ready",
                                    "Super Stream broker recovery", 85)
                        native("publish", "second-0", names[0])
                        def expect_messages(result, expected):
                            return [(name, value) for name, _, value in (line.split("|", 2) for line in result.splitlines())] == expected

                        expected_messages = [(names[0], "first-0"), (names[0], "second-0"), (names[1], "first-1"),
                                             (names[2], "first-2")]
                        restarted = await_value(rows, lambda result: expect_messages(result, expected_messages),
                                                "one partition resumes after broker outage")
                        second_0 = int(restarted.splitlines()[1].split("|")[1])
                        assert second_0 > 0
                        assert_partition_offsets([second_0, 0, 0])
                        process.terminate()
                        process.wait(timeout=20)
                        native("publish", "second-2", names[2])
                        process = start(log)
                        expected_messages.append((names[2], "second-2"))
                        expected = await_value(rows, lambda result: expect_messages(result, expected_messages),
                                               "controller resumes independent offsets", 100 if args.simulate_hosts else 35)
                        second_2 = int(expected.splitlines()[-1].split("|")[1])
                        assert second_2 > 0
                        assert_partition_offsets([second_0, 0, second_2])
                        checked("Broker and Controller recovery preserve each partition cursor without duplicating delivery")

                        if args.simulate_hosts:
                            rejoin_rabbit_stream_host(docker, network, leader, original_host)
                            for name in names:
                                await_value(lambda: rabbit_stream_cluster_writer(docker, observer, name, 3),
                                            bool, f"Rejoined replica for {name}", 100)
                            active = await_value(lambda: rabbit_stream_cluster_writer(docker, observer, names[0], 3),
                                                 lambda writer: writer and writer != leader, "Writer after original replica rejoined")
                            stop_rabbit_stream_host(docker, active)
                            broker_port = cluster[leader]
                            await_value(lambda: rabbit_stream_cluster_writer(docker, leader, names[0], 2),
                                        lambda writer: writer and writer != active, "Quorum uses the rejoined host", 110)
                            await_value(lambda: native("ready", stream=names[0]), lambda result: result == "ready",
                                        "Rejoined broker listener is usable", 70)
                            native("publish", "post-rejoin-0", names[0])
                            expected_messages.insert(2, (names[0], "post-rejoin-0"))
                            after_second_fault = await_value(rows, lambda result: expect_messages(result, expected_messages),
                                                             "Capture continues after losing the second host", 90)
                            latest_0 = int(after_second_fault.splitlines()[2].split("|")[1])
                            assert latest_0 > second_0
                            assert_partition_offsets([latest_0, 0, second_2])
                            checked("After rejoining the original host and crashing the active writer, capture preserved all rows and native offsets")
                            report["status"] = "PASS"
                            return

                        process.terminate()
                        process.wait(timeout=20)
                        native("delete", stream=names[1])
                        process = start(log)

                        def error_code():
                            return request(task)[1].get("status", {}).get("error_code")

                        await_value(error_code, lambda code: code == "RABBIT_STREAM_SOURCE_SUPER_STREAM_PARTITIONS_CHANGED",
                                    "source refuses a missing partition")
                        if cluster:
                            assert docker("inspect", "--format", "{{.State.Running}}", leader) == "false"
                            assert rows() == expected
                            checked("After electing a new writer the source still rejects loss of a partition")
                            report["status"] = "PASS"
                            return
                        process.terminate()
                        process.wait(timeout=20)
                        native("delete-super")
                        native("prepare-super")
                        native("publish", "replacement-do-not-deliver", names[0])
                        process = start(log)
                        view = await_value(lambda: request(task)[1], lambda result: result.get("status", {}).get("error_count", 0) > 0,
                                           "Reload paused source")
                        status, response = request(task + "/actions", "POST", {"action": "RESUME",
                            "expectedRevision": view["revision"], "errorCount": view["status"]["error_count"]})
                        assert status == 202, response
                        await_value(error_code, lambda code: code == "RABBIT_STREAM_SOURCE_RETAINED_OFFSET_UNAVAILABLE",
                                    "source refuses a same-name replacement")
                        assert rows() == expected
                        checked("A missing partition and a replacement Super Stream cannot advance delivery")
                        report["status"] = "PASS"
                        return

                    try:
                        await_value(rows, lambda result: result == "0|first", "first PostgreSQL message")
                    except AssertionError as missing:
                        view = request(task)[1]
                        raise AssertionError({"workerState": view.get("workerState"), "problem": view.get("problem"),
                                              "status": view.get("status"), "diagnostics": request(task + "/diagnostics?limit=6")}) from missing
                    consumed = cursor()
                    await_value(lambda: native("offset", consumed["consumer"]), lambda offset: offset == "0", "broker native offset 0")
                    checked("RabbitMQ named native offset 0 is confirmed and PostgreSQL has the exact first row")

                    if cluster:
                        leader = await_value(lambda: rabbit_stream_cluster_writer(docker, node, "orders", 3),
                                             bool, "Original writer and both replicas", 60)
                        docker("stop", leader)
                        observer = next(member for member in cluster if member != leader)
                        broker_port = cluster[observer]
                        await_value(lambda: rabbit_stream_cluster_writer(docker, observer, "orders", 2),
                                    lambda successor: successor and successor != leader, "New native Stream writer", 60)
                    else:
                        docker("restart", node)
                    await_value(lambda: native("ready", ""), lambda result: result == "ready", "native Stream listener recovery")
                    native("publish", "second")
                    restored = await_value(rows, lambda result: [line.split("|", 1)[1] for line in result.splitlines()]
                                           == ["first", "second"], "resume after broker restart")
                    second_offset = restored.splitlines()[1].split("|", 1)[0]
                    await_value(lambda: native("offset", consumed["consumer"]), lambda offset: offset == second_offset, "second native offset")
                    checked("A new broker writer preserves the named offset and the running task resumes" if cluster else
                            "Restarting the broker preserves the named offset and the running task resumes without duplicating the first row")

                    process.terminate()
                    process.wait(timeout=20)
                    native("publish", "third")
                    process = start(log)
                    final = await_value(rows, lambda result: [line.split("|", 1)[1] for line in result.splitlines()]
                                        == ["first", "second", "third"], "resume after controller restart")
                    final_offset = final.splitlines()[2].split("|", 1)[0]
                    await_value(lambda: native("offset", consumed["consumer"]), lambda offset: offset == final_offset, "third native offset")
                    checked("The controller restarts from the retained message witness and reconciles the durable native offset")

                    if cluster:
                        assert docker("inspect", "--format", "{{.State.Running}}", leader) == "false"
                        checked("The Stream source and Controller recover with the original broker still offline")
                    else:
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
            except (AssertionError, subprocess.CalledProcessError):
                if args.super_stream:
                    if (home / "platform.log").is_file():
                        diagnostics = (home / "platform.log").read_text(errors="replace")
                        for secret in (token, broker_secret, pg_secret):
                            diagnostics = diagnostics.replace(secret, "[redacted]")
                        print("\n".join(diagnostics.splitlines()[-25:]), flush=True)
                    worker_log = home / "state/logs/rabbit-native.log"
                    if worker_log.is_file():
                        diagnostics = worker_log.read_text(errors="replace")
                        for secret in (token, broker_secret, pg_secret):
                            diagnostics = diagnostics.replace(secret, "[redacted]")
                        print("\n".join(diagnostics.splitlines()[-18:]), flush=True)
                    if process is not None and process.poll() is None:
                        print(request(task)[1].get("status", {}).get("error_code"), rows(), flush=True)
                raise
            finally:
                if process is not None and process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=20)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
                if not pg_container:
                    pg("pg_ctl", "stop", "-D", str(database), "-w", "-m", "fast")
    finally:
        if pg_container:
            subprocess.run(["docker","rm","-f","-v",pg_container],check=True,stdout=subprocess.DEVNULL)
        if cluster:
            remove_rabbit_stream_cluster(cluster, node + "-net", separate_volumes=args.simulate_hosts)
        subprocess.run(["docker", "rm", "-f", "-v", node], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
        (args.output / "manifest.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
