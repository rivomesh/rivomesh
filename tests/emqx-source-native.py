#!/usr/bin/env python3
"""Exercise a saved EMQX MQTT 5 source, its durable session and journal-backed PostgreSQL landing."""

import argparse
import json
from pathlib import Path
import secrets
import subprocess
import tempfile
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

from broker_source_fixture import await_value, reserve_port
from mqtt_fixture import PacketTypes, Peer, Properties, docker, emqx_tls_fixture, start_emqx, wait_emqx


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, required=True)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--psql", type=Path)
    parser.add_argument("--java", default="java")
    parser.add_argument("--tls", action="store_true")
    parser.add_argument("--broker-image", default="emqx:5.8.8")
    args = parser.parse_args()
    broker = "rivomesh-emqx-source-" + secrets.token_hex(5)
    token, source_secret, sink_secret, pg_secret = [secrets.token_hex(24) for _ in range(4)]
    port = reserve_port()
    pg_port = reserve_port()
    task = "/api/tasks/emqx-source"
    topic = "rivomesh/source/orders"
    opener = build_opener(ProxyHandler({}))

    def api(path, payload=None):
        message = Request(f"http://127.0.0.1:{port}{path}",
                          method="GET" if payload is None else "POST",
                          data=None if payload is None else json.dumps(payload).encode(),
                          headers={"Authorization": "Bearer " + token, "Content-Type": "application/json",
                                   "X-Request-ID": "emqx-source-" + secrets.token_hex(10)})
        try:
            with opener.open(message, timeout=8) as response:
                return response.status, json.load(response)
        except HTTPError as error:
            return error.code, json.load(error)

    def status():
        response = api(task)[1]
        return response.get("status") or {}

    def position():
        return status().get("sourcePosition", {}).get("payload") or {}

    def task_error():
        return status().get("error_code")

    with tempfile.TemporaryDirectory(prefix="emqx-in-", dir="/tmp") as directory:
        home = Path(directory)
        database, sockets = home / "postgres", home / "sockets"
        sockets.mkdir(mode=0o700)
        pg_password = home / "pg.pass"
        pg_password.write_text(pg_secret + "\n")
        pg_password.chmod(0o600)
        process = None
        pg_running = False

        def pg(executable, *command, sql=None):
            binary = args.psql if executable == "psql" and args.psql else args.pg_bin / executable
            return subprocess.run([binary, *command], input=sql, check=True, capture_output=True,
                                  text=True, timeout=35).stdout.strip()

        def start_postgres():
            nonlocal pg_running
            pg("pg_ctl", "start", "-D", str(database), "-w", "-l", str(home / "postgres.log"),
               "-o", f"-p {pg_port} -h 127.0.0.1 -c unix_socket_directories={sockets}")
            pg_running = True

        def stop_postgres():
            nonlocal pg_running
            if pg_running:
                pg("pg_ctl", "stop", "-D", str(database), "-m", "fast", "-w")
                pg_running = False

        def rows():
            output = pg("psql", "-AtX", "-v", "ON_ERROR_STOP=1", "-h", str(sockets), "-p", str(pg_port),
                        "-U", "admin", "-d", "postgres",
                        sql="SELECT event_id,encode(message_value,'hex') FROM inbox.messages ORDER BY event_id")
            return output.splitlines()

        java, tls = emqx_tls_fixture(home, args.java) if args.tls else (args.java, None)
        ca = tls[0] if tls else None

        def start_worker():
            nonlocal process
            with (home / "runtime.log").open("a") as log:
                process = subprocess.Popen([java, "-Xmx256m", "-XX:ActiveProcessorCount=2", "-jar",
                                            str(args.artifact.resolve()), "serve", str(config)],
                                           stdout=log, stderr=subprocess.STDOUT)
            await_value(lambda: api("/readyz"), lambda result: result[0] == 200, "Worker startup")

        def stop_worker():
            nonlocal process
            if process is not None and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)

        def action(name):
            code, current = api(task)
            assert code == 200, (code, current)
            request = {"expectedRevision": current["revision"], "action": name}
            if name == "RESUME":
                request["errorCount"] = current["status"]["error_count"]
            code, result = api(task + "/actions", request)
            assert code == 202, (code, result)
            return result

        def publish(event_id, body):
            with Peer(mqtt_port, "sink", sink_secret, "publisher-" + secrets.token_hex(6),
                      ca=ca, session_expiry=0) as peer:
                assert peer.connected.get(timeout=8)[1].value == 0
                properties = Properties(PacketTypes.PUBLISH)
                if event_id is not None:
                    properties.UserProperty = [("rivomesh-event-id", event_id)]
                info = peer.client.publish(topic, body, qos=1, properties=properties)
                assert info.rc == 0
                assert peer.publications.get(timeout=8).value == 0, "No durable subscriber route"

        def expect_rows(*events):
            expected = [f"{key}|{body.hex()}" for key, body in sorted(events)]
            await_value(rows, lambda result: result == expected, f"PostgreSQL rows {expected}", 45)

        def sequence():
            return status().get("lastSequence")

        try:
            pg("initdb", "-D", str(database), "--username=admin", "--pwfile", str(pg_password),
               "--auth-local=trust", "--auth-host=scram-sha-256", "--encoding=UTF8", "--no-locale")
            start_postgres()
            print(pg("postgres", "--version"), flush=True)
            mqtt_port = start_emqx(home, broker, args.broker_image, source_secret, sink_secret, tls, durable=True)
            scheme = "mqtts" if tls else "mqtt"
            config = home / "platform.json"
            config.write_text(json.dumps({"bind": "127.0.0.1", "port": port, "authToken": token,
                "dataDirectory": str(home / "state"), "tasksDirectory": str(home / "tasks"),
                "autoStart": False, "pollMillis": 200}))
            config.chmod(0o600)
            start_worker()

            def connection(name, product, endpoint, username, secret, role):
                code, saved = api("/api/connections", {"id": name, "name": name, "product": product,
                    "endpoint": endpoint, "username": username, "credential": secret, "roles": {role: {}}})
                assert code == 201, (code, saved)
                return {"id": name, "revision": saved["revision"]}

            def test_login(binding, expected):
                code, checked = api("/api/connections/" + binding["id"] + "/test",
                                    {"expectedRevision": binding["revision"], "role": "SOURCE"})
                assert code == 200 and checked["lastTest"]["code"] == expected, (code, checked)

            endpoint = f"{scheme}://127.0.0.1:{mqtt_port}"
            source = connection("mqtt", "EMQX", endpoint, "source", source_secret, "SOURCE")
            test_login(source, "CONNECTION_REACHABLE")
            test_login(connection("bad-emqx", "EMQX", endpoint, "source", "bad-password", "SOURCE"),
                       "CONNECTION_AUTHENTICATION_FAILED")
            if tls:
                test_login(connection("wrong-host", "EMQX", f"{scheme}://localhost:{mqtt_port}",
                                      "source", source_secret, "SOURCE"), "CONNECTION_TLS_REJECTED")
            jdbc = f"jdbc:postgresql://127.0.0.1:{pg_port}/postgres"
            target = connection("pg", "POSTGRESQL", jdbc, "admin", pg_secret, "SINK")
            payload = {"config": {"formatVersion": 1, "pipelineId": "emqx-source", "databases": ["emqx"],
                "source": {"type": "EMQX", "clusterId": "fixture-emqx", "emqx": {"topic": topic}},
                "targets": [{"id": "pg", "product": "POSTGRESQL", "syncMode": "INCREMENTAL_ONLY",
                             "metadataSchema": "rm_control", "mappings": {"emqx": "inbox"}}]},
                "bindings": {"source": source, "targets": {"pg": target}}}
            payload["config"]["source"]["emqx"]["url"] = endpoint
            code, denied = api("/api/v1/tasks", payload)
            assert code == 400 and denied["code"] == "CONNECTION_TASK_INLINE_ENDPOINT", (code, denied)
            del payload["config"]["source"]["emqx"]["url"]
            code, created = api("/api/v1/tasks", payload)
            assert code == 201, (code, created)
            code, exported = api("/api/v1/tasks/emqx-source/configuration/export")
            assert code == 200, exported
            assert all(private not in exported["yaml"] for private in (endpoint, jdbc, source_secret, pg_secret))
            print("EMQX_SOURCE_SAVED_CONNECTION_AND_AUTH_OK", flush=True)

            action("START")
            client_id = await_value(position, lambda item: bool(item.get("clientId")), "original subscription baseline")["clientId"]
            first = ("first", b"\x00\x01payload\xff")
            publish(*first)
            expect_rows(first)
            assert sequence() == 1

            stop_postgres()
            second, third = ("second", b"pg-offline-1"), ("third", b"pg-offline-2")
            publish(*second)
            publish(*third)
            # Receive Maximum is one. Appending both while PostgreSQL is offline
            # proves the first message was acknowledged via the durable journal.
            await_value(sequence, lambda seq: seq == 3, "both messages journaled while PostgreSQL is offline")
            print("EMQX_SOURCE_PUBACK_AFTER_JOURNAL_WITH_TARGET_OFFLINE_OK", flush=True)

            stop_worker()
            fourth = ("fourth", b"worker-offline")
            publish(*fourth)
            docker("restart", broker)
            wait_emqx(broker, mqtt_port)
            start_postgres()
            start_worker()
            action("START")
            expect_rows(first, second, third, fourth)
            assert sequence() == 4 and position()["clientId"] == client_id
            publish(*first)
            fifth = ("fifth", b"after-stable-id-replay")
            publish(*fifth)
            expect_rows(first, second, third, fourth, fifth)
            assert sequence() == 5
            print("EMQX_SOURCE_ORIGINAL_STORE_RESTART_AND_STABLE_ID_DEDUP_OK", flush=True)

            # Leave the Worker alive during a Broker outage. It must recover the
            # original durable subscription without a manual START/RESUME.
            docker("restart", broker)
            wait_emqx(broker, mqtt_port)
            sixth = ("sixth", b"while-original-worker-reconnects")
            publish(*sixth)
            expect_rows(first, second, third, fourth, fifth, sixth)
            assert sequence() == 6 and position()["clientId"] == client_id
            print("EMQX_SOURCE_LIVE_BROKER_OUTAGE_AUTOMATIC_RESUME_OK", flush=True)

            # Reusing an ID for different data must stop without moving the checkpoint.
            publish(first[0], b"different-body")
            await_value(task_error, lambda value: value == "TRANSACTION_CONTENT_CHANGED", "conflicting event ID")
            assert sequence() == 6 and position()["eventId"] == sixth[0]
            stop_worker()
            with Peer(mqtt_port, "source", source_secret, client_id, ca=ca, session_expiry=0) as purge:
                present, reply = purge.connected.get(timeout=8)
                assert not present and reply.value == 0
            start_worker()
            action("RESUME")
            await_value(task_error, lambda value: value == "EMQX_SOURCE_SESSION_LOST", "missing original MQTT session")
            assert sequence() == 6 and position()["eventId"] == sixth[0]
            stop_worker()
            with Peer(mqtt_port, "source", source_secret, client_id, clean_start=False, ca=ca, session_expiry=0) as probe:
                present, reply = probe.connected.get(timeout=8)
                assert not present and reply.value == 0, "A failed resume left a new session behind"
            print("EMQX_SOURCE_LOST_SESSION_AND_CONTENT_CONFLICT_PRESERVE_POSITION_OK", flush=True)
        except Exception:
            if (home / "runtime.log").exists():
                output = (home / "runtime.log").read_text()
                for secret in (token, source_secret, sink_secret, pg_secret):
                    output = output.replace(secret, "[redacted]")
                print(output[-16000:], flush=True)
                try:
                    view = api(task)[1]
                    print(json.dumps({key: view.get(key) for key in ("workerState", "problem", "status")}), flush=True)
                    print(json.dumps(api(task + "/diagnostics?limit=6")[1]), flush=True)
                except OSError:
                    pass
            raise
        finally:
            stop_worker()
            stop_postgres()
            docker("rm", "-fv", broker, check=False)


if __name__ == "__main__":
    main()
