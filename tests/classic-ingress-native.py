#!/usr/bin/env python3
"""Verify durable Classic OpenWire source acknowledgement against PostgreSQL and real broker faults."""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
from zipfile import ZipFile
from urllib.error import HTTPError
from urllib.request import Request, build_opener, ProxyHandler

import classic_fixture
from broker_source_fixture import await_value, create_bound_task, reserve_port

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--artifact", type=Path, required=True)
parser.add_argument("--pg-bin", type=Path, required=True)
parser.add_argument("--psql", type=Path)
parser.add_argument("--java", default="java")
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()
artifact = args.artifact.resolve()
with ZipFile(artifact) as contents:
    if "org/apache/activemq/ActiveMQConnectionFactory.class" not in contents.namelist():
        parser.error("--artifact must be the packaged runtime JAR with the OpenWire SDK")
fixture_name = "rivomesh-dw-classic-ingress-" + secrets.token_hex(5)
secret, token, pg_secret = (secrets.token_hex(24) for _ in range(3))
env = (
    os.environ
    | {
        "ACTIVEMQ_OPTS_MEMORY": classic_fixture.MEMORY,
        "RM_CLASSIC_SOURCE_FIXTURE_PASS": secret,
        "RM_CLASSIC_SOURCE_FIXTURE_TOKEN": token,
    }
)
with artifact.open("rb") as stream:
    report = {
        "status": "FAIL",
        "artifactSha256": hashlib.file_digest(stream, "sha256").hexdigest(),
        "brokerImage": classic_fixture.IMAGE,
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
    with tempfile.TemporaryDirectory(prefix="rm-classic-", dir="/tmp") as temporary:
        state = Path(temporary)
        broker_port, admin_port, pg_port, api_port = (reserve_port() for _ in range(4))
        while len({broker_port, admin_port, pg_port, api_port}) != 4:
            broker_port, admin_port, pg_port, api_port = (reserve_port() for _ in range(4))
        marker = secrets.token_hex(16)
        source = state / "ClassicIngressFixture.java"
        source.write_text("""import io.github.rivomesh.classic.internal.jms.DeliveryMode;
import io.github.rivomesh.classic.internal.jms.Session;
import io.github.rivomesh.transport.classic.ClassicTransport.Ingress;
import org.apache.activemq.ActiveMQConnectionFactory;
import java.nio.charset.StandardCharsets;

class ClassicIngressFixture {
    public static void main(String[] args) throws Exception {
        var factory = new ActiveMQConnectionFactory("tcp://127.0.0.1:" + args[0]);
        factory.setWatchTopicAdvisories(false);
        factory.setAlwaysSyncSend(true);
        factory.setConnectResponseTimeout(3000);
        factory.setSendTimeout(3000);
        factory.setCloseTimeout(3000);
        var connection = factory.createConnection("admin", System.getenv("RM_CLASSIC_SOURCE_FIXTURE_PASS"));
        try {
            connection.start();
            if (args[1].equals("ready")) { System.out.println("ready"); return; }
            var session = connection.createSession(true, Session.SESSION_TRANSACTED);
            try {
                var producer = session.createProducer(session.createQueue("rivomesh.ingress"));
                if (args[1].equals("seed")) {
                    var marker = session.createTextMessage(Ingress.MARKER_PREFIX + args[4]);
                    marker.setStringProperty(Ingress.MARKER_PROPERTY, "OWNER");
                    producer.send(marker, DeliveryMode.PERSISTENT, 4, 0);
                }
                var bytes = session.createBytesMessage();
                bytes.setLongProperty(Ingress.SEQUENCE_PROPERTY, Long.parseLong(args[2]));
                bytes.writeBytes(args[3].getBytes(StandardCharsets.UTF_8));
                producer.send(bytes, DeliveryMode.PERSISTENT, 4, 0);
                session.commit();
            } finally { session.close(); }
        } finally { connection.close(); }
    }
}
""")

        def native(operation, sequence=0, value=""):
            return subprocess.run(
                [
                    args.java, "-cp", artifact, source, str(broker_port),
                    operation, str(sequence), value, marker,
                ],
                env=env,
                text=True,
                capture_output=True,
                check=True,
                timeout=15,
            ).stdout.strip()

        opener = build_opener(ProxyHandler({}))
        admin_origin = f"http://127.0.0.1:{admin_port}"
        broker_bean = f"org.apache.activemq:type=Broker,brokerName={classic_fixture.BROKER}"
        queue = "rivomesh.ingress"
        queue_bean = f"{broker_bean},destinationType=Queue,destinationName={queue}"

        def admin(document):
            credentials = base64.b64encode(("admin:" + secret).encode()).decode()
            request = Request(
                admin_origin + "/api/jolokia/",
                method="POST",
                headers={
                    "Authorization": "Basic " + credentials,
                    "Content-Type": "application/json",
                    "Referer": admin_origin + "/",
                },
                data=json.dumps(document).encode(),
            )
            with opener.open(request, timeout=8) as response:
                result = json.load(response)
            if result.get("status") != 200:
                raise OSError(f"Classic Jolokia status {result.get('status')}")
            return result["value"]

        def broker_queue(operation):
            return admin({
                "type": "exec", "mbean": broker_bean,
                "operation": operation + "(java.lang.String)", "arguments": [queue],
            })

        def queue_count():
            return admin({"type": "read", "mbean": queue_bean, "attribute": "QueueSize"})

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
                sql="SELECT convert_from(message_value,'UTF8') FROM inbox.messages ORDER BY queue_sequence;",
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
            mounts = classic_fixture.configuration(state, admin_origin, secret, secrets.token_hex(24))
            # Docker Desktop reaches the isolated test container through its desktop gateway.
            broker_config = state / "activemq.xml"
            broker_config.write_text(broker_config.read_text().replace(
                "<value>172.16.0.0/12</value>",
                "<value>172.16.0.0/12</value><value>192.168.65.0/24</value>",
            ))
            docker(
                "run", "-d", "--pull", "never", "--name", fixture_name,
                "--hostname", "dw-classic-ingress", "--memory", "640m",
                "-e", "ACTIVEMQ_OPTS_MEMORY",
                "-p", f"127.0.0.1:{broker_port}:61616",
                "-p", f"127.0.0.1:{admin_port}:8161",
                *[value for mount in mounts for value in ("-v", mount)],
                classic_fixture.IMAGE,
            )
            await_value(
                lambda: native("ready"),
                lambda result: result == "ready",
                "Classic OpenWire listener",
                timeout=50,
            )
            await_value(
                lambda: admin({"type": "read", "mbean": broker_bean, "attribute": "BrokerVersion"}),
                lambda version: isinstance(version, str),
                "Classic Jolokia management",
                timeout=45,
            )
            broker_queue("addQueue")
            try:
                native("seed", 1, "first")
            except subprocess.CalledProcessError as error:
                raise AssertionError(error.stderr.splitlines()[-10:]) from error
            config = state / "platform.json"
            config.write_text(
                json.dumps(
                    {
                        "bind": "127.0.0.1",
                        "port": api_port,
                        "authToken": "${RM_CLASSIC_SOURCE_FIXTURE_TOKEN}",
                        "dataDirectory": str(state / "platform"),
                        "tasksDirectory": str(state / "tasks"),
                        "pollMillis": 200,
                        "autoStart": False,
                    }
                )
            )
            def api(route, method="GET", document=None):
                request = Request(
                    f"http://127.0.0.1:{api_port}" + route,
                    method=method,
                    headers={
                        "Authorization": "Bearer " + token,
                        "Content-Type": "application/json",
                        "X-Request-ID": "classic_" + secrets.token_hex(12),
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
                task = "/api/tasks/classic-ingress"
                task_config = {
                    "formatVersion": 1,
                    "pipelineId": "classic-ingress",
                    "databases": ["classic"],
                    "source": {
                        "type": "ACTIVEMQ_CLASSIC",
                        "clusterId": "fixture-classic",
                        "username": "admin",
                        "classic": {
                            "url": f"activemq://127.0.0.1:{broker_port}",
                            "queue": queue,
                            "adminUrl": admin_origin + "/api/jolokia/",
                            "brokerName": classic_fixture.BROKER,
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
                            "mappings": {"classic": "inbox"},
                        }
                    ],
                }
                created = create_bound_task(api, task_config, "classic", ("brokerName", "adminUrl"), secret, pg_secret)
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
                    queue_count,
                    lambda result: result == 1,
                    "first native transaction ACK",
                )
                accepted(
                    "Persistent OpenWire bytes arrive at PostgreSQL and original durable queue acknowledges the message"
                )
                stop_db()
                native("publish", 2, "second")
                observe(
                    queue_count,
                    lambda result: result == 1,
                    "second message durable source acknowledgement",
                )
                accepted(
                    "Classic acknowledges after the local journal persists even while PostgreSQL is offline"
                )
                controller.terminate()
                controller.wait(timeout=22)
                docker("restart", fixture_name)
                await_value(
                    lambda: native("ready"),
                    lambda result: result == "ready",
                    "original broker restart",
                )
                native("publish", 3, "third")
                start_db()
                controller = serve()
                observe(
                    values,
                    lambda result: result == ["first", "second", "third"],
                    "replay after broker and controller restart",
                )
                observe(
                    queue_count,
                    lambda result: result == 1,
                    "third native transaction ACK",
                )
                accepted(
                    "Original broker and controller restart replay the journal and queue without duplicate rows"
                )
                controller.terminate()
                controller.wait(timeout=22)
                broker_queue("removeQueue")
                broker_queue("addQueue")
                native("seed", 4, "replacement")
                controller = serve()
                observe(
                    lambda: api(task),
                    lambda result: result[0] == 200
                    and result[1].get("status", {}).get("error_code")
                    == "CLASSIC_SOURCE_QUEUE_CHANGED",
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
