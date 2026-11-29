#!/usr/bin/env python3
"""Verify durable Artemis CORE source acknowledgement against PostgreSQL and real broker faults."""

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

import artemis_fixture
from broker_source_fixture import await_value, create_bound_task, reserve_port

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--artifact", type=Path, required=True)
parser.add_argument("--pg-bin", type=Path, required=True)
parser.add_argument("--psql", type=Path)
parser.add_argument("--java", default="java")
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()
artifact = args.artifact.resolve()
fixture_name = "rivomesh-dw-artemis-ingress-" + secrets.token_hex(5)
secret, token, pg_secret = (secrets.token_hex(24) for _ in range(3))
env = (
    os.environ
    | artemis_fixture.ENVIRONMENT
    | {
        "ARTEMIS_PASSWORD": secret,
        "RM_ARTEMIS_SOURCE_FIXTURE_PASS": secret,
        "RM_ARTEMIS_SOURCE_FIXTURE_TOKEN": token,
    }
)
with artifact.open("rb") as stream:
    report = {
        "status": "FAIL",
        "artifactSha256": hashlib.file_digest(stream, "sha256").hexdigest(),
        "brokerImage": artemis_fixture.IMAGE,
        "checks": [],
    }


def accepted(message):
    report["checks"].append(message)
    print("PASS " + message, flush=True)


def docker(*arguments):
    return subprocess.run(
        ["docker", *arguments],
        check=True,
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
    ).stdout.strip()


try:
    with tempfile.TemporaryDirectory(prefix="rm-artemis-", dir="/tmp") as temporary:
        state = Path(temporary)
        broker_port, pg_port, api_port = (reserve_port() for _ in range(3))
        while len({broker_port, pg_port, api_port}) != 3:
            broker_port, pg_port, api_port = (reserve_port() for _ in range(3))
        source = state / "ArtemisIngressFixture.java"
        source.write_text("""import org.apache.activemq.artemis.api.core.*;
import org.apache.activemq.artemis.api.core.client.*;
import org.apache.activemq.artemis.core.remoting.impl.netty.NettyConnectorFactory;
import java.nio.charset.StandardCharsets;
import java.util.Map;

class ArtemisIngressFixture {
    public static void main(String[] args) throws Exception {
        var endpoint = new TransportConfiguration(NettyConnectorFactory.class.getName(), Map.of(
                "host", "127.0.0.1", "port", Integer.parseInt(args[0]), "useEpoll", false,
                "useKQueue", false, "nioRemotingThreads", 1));
        try (var locator=ActiveMQClient.createServerLocatorWithoutHA(endpoint)) {
            locator.setUseGlobalPools(false).setThreadPoolMaxSize(2).setScheduledThreadPoolMaxSize(1)
                   .setCallTimeout(3000).setReconnectAttempts(0).setInitialConnectAttempts(1).setBlockOnDurableSend(true);
            try (var factory=locator.createSessionFactory(); var session=factory.createSession("rivomesh",
                    System.getenv("RM_ARTEMIS_SOURCE_FIXTURE_PASS"),false,true,true,false,0)) {
                var queue=new SimpleString("rivomesh.ingress");
                if ("ready".equals(args[1])) { System.out.println("ready"); return; }
                if ("count".equals(args[1])) { System.out.println(session.queueQuery(queue).getMessageCount()); return; }
                if ("replace".equals(args[1])) session.deleteQueue(queue);
                if ("replace".equals(args[1]) || "seed".equals(args[1])) {
                    if (!session.addressQuery(queue).isExists()) session.createAddress(queue, RoutingType.ANYCAST, false);
                    session.createQueue(new QueueConfiguration(queue).setAddress(queue).setRoutingType(RoutingType.ANYCAST)
                           .setDurable(true).setTemporary(false).setNonDestructive(false).setExclusive(true).setMaxConsumers(1)
                           .setAutoDelete(false).setPurgeOnNoConsumers(false).setLastValue(false).setRingSize(-1L)
                           .setAutoCreateAddress(true));
                }
                try (var producer=session.createProducer(queue)) {
                    var message=session.createMessage(Message.BYTES_TYPE,true,0,System.currentTimeMillis(),(byte)4);
                    message.getBodyBuffer().writeBytes(args[2].getBytes(StandardCharsets.UTF_8));
                    producer.send(message);
                }
            }
        }
    }
}
""")

        def native(operation, value=""):
            return subprocess.run(
                [
                    args.java,
                    "-cp",
                    artifact,
                    source,
                    str(broker_port),
                    operation,
                    value,
                ],
                env=env,
                text=True,
                capture_output=True,
                check=True,
                timeout=15,
            ).stdout.strip()

        db_dir, socks = state / "db", state / "sockets"
        socks.mkdir()
        pg_pass = state / "pg.pass"
        pg_pass.write_text(pg_secret + "\n")
        pg_pass.chmod(0o600)

        def pg(binary, *arguments, sql=None):
            path = (
                args.psql
                if binary == "psql" and args.psql is not None
                else args.pg_bin / binary
            )
            return subprocess.run(
                [path, *arguments],
                input=sql,
                check=True,
                capture_output=True,
                text=True,
                timeout=40,
            ).stdout.strip()

        def start_db():
            pg(
                "pg_ctl",
                "start",
                "-D",
                str(db_dir),
                "-w",
                "-l",
                str(state / "postgres.log"),
                "-o",
                f"-p {pg_port} -h 127.0.0.1 -c unix_socket_directories={socks}",
            )

        def stop_db():
            pg("pg_ctl", "stop", "-D", str(db_dir), "-w", "-m", "fast")

        def values():
            data = pg(
                "psql",
                "-AtX",
                "-v",
                "ON_ERROR_STOP=1",
                "-h",
                str(socks),
                "-p",
                str(pg_port),
                "-U",
                "admin",
                "-d",
                "postgres",
                sql="SELECT convert_from(message_value,'UTF8') FROM inbox.messages ORDER BY native_id;",
            )
            return data.splitlines()

        pg(
            "initdb",
            "-D",
            str(db_dir),
            "--username=admin",
            "--pwfile",
            str(pg_pass),
            "--auth-local=trust",
            "--auth-host=scram-sha-256",
            "--no-locale",
            "--encoding=UTF8",
        )
        report["postgresVersion"] = pg("postgres", "--version")
        start_db()
        controller = None
        try:
            docker(
                "run",
                "-d",
                "--pull",
                "never",
                "--name",
                fixture_name,
                "--hostname",
                "dw-artemis-ingress",
                "--memory",
                artemis_fixture.MEMORY,
                "-p",
                f"127.0.0.1:{broker_port}:61616",
                "-v",
                str(artemis_fixture.BROKER_SETTINGS.resolve())
                + ":"
                + artemis_fixture.CONFIG
                + ":ro",
                *sum(
                    (
                        ["-e", name]
                        for name in artemis_fixture.ENVIRONMENT
                        | {"ARTEMIS_PASSWORD": secret}
                    ),
                    [],
                ),
                artemis_fixture.IMAGE,
            )
            await_value(
                lambda: native("ready"),
                lambda result: result == "ready",
                "Artemis CORE listener",
                timeout=50,
            )
            try:
                native("seed", "first")
            except subprocess.CalledProcessError as error:
                raise AssertionError(error.stderr.splitlines()[-10:]) from error
            config = state / "platform.json"
            config.write_text(
                json.dumps(
                    {
                        "bind": "127.0.0.1",
                        "port": api_port,
                        "authToken": "${RM_ARTEMIS_SOURCE_FIXTURE_TOKEN}",
                        "dataDirectory": str(state / "platform"),
                        "tasksDirectory": str(state / "tasks"),
                        "pollMillis": 200,
                        "autoStart": False,
                    }
                )
            )
            opener = build_opener(ProxyHandler({}))

            def api(route, method="GET", document=None):
                request = Request(
                    f"http://127.0.0.1:{api_port}" + route,
                    method=method,
                    headers={
                        "Authorization": "Bearer " + token,
                        "Content-Type": "application/json",
                        "X-Request-ID": "artemis_" + secrets.token_hex(12),
                    },
                    data=None if document is None else json.dumps(document).encode(),
                )
                try:
                    response = opener.open(request, timeout=7)
                except HTTPError as denied:
                    response = denied
                with response:
                    return response.status, json.load(response)

            with (state / "controller.log").open("w") as log:

                def serve():
                    instance = subprocess.Popen(
                        [args.java, "-Xmx256m", "-jar", artifact, "serve", config],
                        env=env,
                        stdout=log,
                        stderr=subprocess.STDOUT,
                    )
                    return instance

                controller = serve()
                await_value(
                    lambda: api("/readyz"),
                    lambda result: result[0] == 200,
                    "controller startup",
                )
                task = "/api/tasks/artemis-ingress"
                task_config = {
                    "formatVersion": 1,
                    "pipelineId": "artemis-ingress",
                    "databases": ["artemis"],
                    "source": {
                        "type": "ACTIVEMQ_ARTEMIS",
                        "clusterId": "fixture-artemis",
                        "username": "rivomesh",
                        "artemis": {
                            "url": f"artemis://127.0.0.1:{broker_port}",
                            "queue": "rivomesh.ingress",
                            "brokerName": artemis_fixture.BROKER,
                        },
                    },
                    "targets": [
                        {
                            "id": "writer",
                            "product": "POSTGRESQL",
                            "syncMode": "INCREMENTAL_ONLY",
                            "url": f"jdbc:postgresql://127.0.0.1:{pg_port}/postgres",
                            "username": "admin",
                            "metadataSchema": "control",
                            "mappings": {"artemis": "inbox"},
                        }
                    ],
                }
                created = create_bound_task(api, task_config, "artemis", ("brokerName",), secret, pg_secret)
                accepted("Saved source and sink roles probe and bind by revision and export only references")
                status, response = api(
                    task + "/actions",
                    "POST",
                    {"action": "START", "expectedRevision": created["revision"]},
                )
                assert status == 202, (status, response)

                def observe(read, predicate, label):
                    try:
                        return await_value(read, predicate, label)
                    except AssertionError as blocked:
                        view = api(task)[1]
                        raise AssertionError(
                            {
                                "label": label,
                                "workerState": view.get("workerState"),
                                "problem": view.get("problem"),
                                "status": view.get("status"),
                                "diagnostics": api(task + "/diagnostics?limit=6"),
                            }
                        ) from blocked

                observe(
                    values,
                    lambda result: result == ["first"],
                    "first committed database message",
                )
                observe(
                    lambda: native("count"),
                    lambda result: result == "0",
                    "first native transaction ACK",
                )
                accepted(
                    "Persistent CORE bytes arrive at PostgreSQL and original durable queue acknowledges the message"
                )
                stop_db()
                native("publish", "second")
                observe(
                    lambda: native("count"),
                    lambda result: result == "0",
                    "second message durable source acknowledgement",
                )
                accepted(
                    "Artemis acknowledges after the local journal persists even while PostgreSQL is offline"
                )
                controller.terminate()
                controller.wait(timeout=22)
                docker("restart", fixture_name)
                await_value(
                    lambda: native("ready"),
                    lambda result: result == "ready",
                    "original broker restart",
                )
                native("publish", "third")
                start_db()
                controller = serve()
                observe(
                    values,
                    lambda result: result == ["first", "second", "third"],
                    "replay after broker and controller restart",
                )
                observe(
                    lambda: native("count"),
                    lambda result: result == "0",
                    "third native transaction ACK",
                )
                accepted(
                    "Original broker and controller restart replay the journal and queue without duplicate rows"
                )
                controller.terminate()
                controller.wait(timeout=22)
                native("replace", "replacement")
                controller = serve()
                observe(
                    lambda: api(task),
                    lambda result: result[0] == 200
                    and result[1].get("status", {}).get("error_code")
                    == "ARTEMIS_SOURCE_QUEUE_CHANGED",
                    "refuse a different native queue with the same name",
                )
                assert values() == ["first", "second", "third"]
                accepted(
                    "Replacing the durable queue with the same name refuses the old journal and preserves delivered rows"
                )
            report["status"] = "PASS"
        finally:
            if controller and controller.poll() is None:
                controller.terminate()
                try:
                    controller.wait(timeout=22)
                except subprocess.TimeoutExpired:
                    controller.kill()
                    controller.wait(timeout=5)
            if (db_dir / "postmaster.pid").exists():
                stop_db()
finally:
    subprocess.run(
        ["docker", "rm", "-f", "-v", fixture_name],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    args.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    (args.output / "manifest.json").write_text(json.dumps(report, indent=2) + "\n")
