#!/usr/bin/env python3
"""Verify MySQL CDC to EMQX through saved connections, MQTT PUBACK and journal recovery."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
from queue import Empty
import secrets
import subprocess
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

from broker_source_fixture import await_value, reserve_port
from mqtt_fixture import Peer, docker, emqx_tls_fixture, start_emqx, wait_emqx


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", required=True, type=Path)
    parser.add_argument("--java", default="java")
    parser.add_argument("--module", type=Path, action="append", default=[], help="Load a product or SDK JAR")
    parser.add_argument("--tls", action="store_true", help="Use a private trust anchor and strict hostname checking")
    parser.add_argument("--downstream-consumption", action="store_true",
                        help="Check independent subscriptions and work sharing on the same target")
    parser.add_argument("--durable-session", action="store_true",
                        help="Verify publication to an offline durable subscriber across a broker restart")
    parser.add_argument("--mysql-image",default="mysql:8.4.13")
    parser.add_argument("--broker-image", default="emqx:5.8.8")
    args = parser.parse_args()
    artifact = args.artifact.resolve(strict=True)
    if args.module:
        classpath = os.pathsep.join(str(path.resolve(strict=True)) for path in (artifact, *args.module))
        launch = ["-cp", classpath, "io.github.rivomesh.Main"]
    else:
        launch = ["-jar", str(artifact)]
    run = "rivomesh-emqx-target-" + secrets.token_hex(5)
    broker, mysql = run + "-broker", run + "-mysql"
    topic = "rivomesh/fixture/orders"
    token, root_secret, source_secret, sink_secret = [secrets.token_hex(24) for _ in range(4)]
    env = os.environ | {"MYSQL_ROOT_PASSWORD": root_secret}
    port = reserve_port()
    task = "/api/tasks/emqx-native"
    opener = build_opener(ProxyHandler({}))

    def api(path, payload=None):
        msg = Request(f"http://127.0.0.1:{port}" + path,
                      method="GET" if payload is None else "POST",
                      data=None if payload is None else json.dumps(payload).encode(),
                      headers={"Authorization": "Bearer " + token, "Content-Type": "application/json",
                               "X-Request-ID": "emqx_" + secrets.token_hex(10)})
        try:
            with opener.open(msg, timeout=8) as response:
                return response.status, json.load(response)
        except HTTPError as denied:
            return denied.code, json.load(denied)

    def sql(statement):
        return subprocess.run(["docker", "exec", "-i", mysql, "sh", "-ec",
            'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql --protocol=TCP -h127.0.0.1 -uroot -BN'], input=statement,
            capture_output=True, text=True, check=True, timeout=35).stdout.strip()

    def status():
        return api(task)[1].get("status") or {}

    def subscription():
        return next((row for row in status().get("subscriptions", []) if row["id"] == "mqtt"), {})

    def stop(process):
        if process is None or process.poll() is not None:
            return
        process.terminate()
        try:
            process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)

    with tempfile.TemporaryDirectory(prefix=run) as folder:
        home = Path(folder)
        process = None
        try:
            java, tls = args.java, None
            if args.tls:
                java, tls = emqx_tls_fixture(home, java)
            mqtt_port = start_emqx(home, broker, args.broker_image, source_secret, sink_secret, tls,
                                   durable=args.durable_session)
            scheme = "mqtts" if args.tls else "mqtt"
            subprocess.run(["docker", "run", "-d", "--pull", "never", "--name", mysql, "--memory", "1024m",
                            "--tmpfs", "/var/lib/mysql:rw,size=512m", "-p", "127.0.0.1::3306",
                            "-e", "MYSQL_ROOT_PASSWORD", "-e", "MYSQL_ROOT_HOST=%", args.mysql_image,
                            "--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--binlog-row-image=FULL",
                            "--server-id=104", "--innodb-buffer-pool-size=64M"],
                           check=True, capture_output=True, env=env, timeout=40)
            await_value(lambda: sql("SELECT VERSION()"), lambda version: version.startswith("8.4."),
                        "MySQL 8.4 listener", 80)
            sql("CREATE DATABASE business; CREATE TABLE business.orders(id INT PRIMARY KEY,note VARCHAR(40));"
                "INSERT INTO business.orders VALUES(1,'excluded-baseline');")
            mysql_port = int(docker("port", mysql, "3306/tcp").rsplit(":", 1)[1])
            config = home / "platform.json"
            config.write_text(json.dumps({"bind": "127.0.0.1", "port": port, "authToken": token,
                                          "dataDirectory": str(home / "state"), "tasksDirectory": str(home / "tasks"),
                                          "autoStart": False, "pollMillis": 200}))
            config.chmod(0o600)
            with (home / "runtime.log").open("w") as log:
                def start():
                    worker = subprocess.Popen([java, "-Xmx256m", "-XX:ActiveProcessorCount=2",
                                               *launch, "serve", str(config)],
                                              stdout=log, stderr=subprocess.STDOUT)
                    return worker

                process = start()
                await_value(lambda: api("/readyz"), lambda response: response[0] == 200, "RivoMesh API")
                code, source = api("/api/connections", {"id": "mysql", "name": "MySQL", "product": "MYSQL",
                    "endpoint": f"jdbc:mysql://127.0.0.1:{mysql_port}/?useSSL=false&allowPublicKeyRetrieval=true",
                    "username": "root", "credential": root_secret, "roles": {"SOURCE": {"expectedVersion": "8.4"}}})
                assert code == 201, source
                attempts = [("emqx", "127.0.0.1", sink_secret, "CONNECTION_REACHABLE"),
                            ("bad-emqx", "127.0.0.1", secrets.token_hex(24), "CONNECTION_AUTHENTICATION_FAILED")]
                if args.tls:
                    attempts.append(("wrong-emqx-host", "localhost", sink_secret, "CONNECTION_TLS_REJECTED"))
                for name, host, password, expected in attempts:
                    code, destination = api("/api/connections", {"id": name, "name": name, "product": "EMQX",
                        "endpoint": f"{scheme}://{host}:{mqtt_port}", "username": "sink",
                        "credential": password, "roles": {"SINK": {}}})
                    assert code == 201, destination
                    code, report = api(f"/api/connections/{name}/test",
                                       {"role": "SINK", "expectedRevision": destination["revision"]})
                    assert code == 200, report
                    assert report["lastTest"]["code"] == expected, report
                    if name == "emqx":
                        sink = destination
                        assert report["lastTest"]["status"] == "REACHABLE", report
                if args.tls:
                    print("EMQX_TLS_REAL_CERT_AND_WRONG_HOSTNAME_OK", flush=True)
                print("EMQX_SAVED_CONNECTION_AND_AUTHENTICATION_OK", flush=True)

                code, created = api("/api/v1/tasks", {"config": {"formatVersion": 1,
                    "pipelineId": "emqx-native", "databases": ["business"],
                    "source": {"type": "MYSQL", "clusterId": "fixture-mysql", "serverId": 174212},
                    "targets": [{"id": "mqtt", "product": "EMQX", "syncMode": "INCREMENTAL_ONLY",
                                 "messaging": {"topic": topic, "autoCreate": False},
                                 "mappings": {"business": "orders_out"}}]},
                    "bindings": {"source": {"id": "mysql", "revision": source["revision"]},
                                 "targets": {"mqtt": {"id": "emqx", "revision": sink["revision"]}}}})
                assert code == 201, created
                _, exported = api("/api/v1/tasks/emqx-native/configuration/export")
                assert root_secret not in exported["yaml"] and sink_secret not in exported["yaml"]
                code, started = api(task + "/actions", {"expectedRevision": created["revision"], "action": "START"})
                assert code == 202, started
                await_value(subscription, lambda item: item.get("errorCode") == "EMQX_SUBSCRIBER_UNAVAILABLE",
                            "MQTT PUBACK reports missing subscriber", 80)
                assert subscription()["acknowledged"] == 0
                print("EMQX_WITHOUT_SUBSCRIBERS_PRESERVES_JOURNAL_OK", flush=True)

                events = []

                def collect(peer, count):
                    end = time.monotonic() + 90
                    while len({event["transactionId"] for event in events if event["kind"] == "COMMIT"}) < count:
                        if time.monotonic() >= end:
                            raise AssertionError("MQTT transaction was not committed")
                        try:
                            msg = peer.received.get(timeout=2)
                        except Empty:
                            continue
                        event = json.loads(msg.payload)
                        assert msg.qos == 1 and not msg.retain and msg.topic == topic
                        assert msg.properties.ContentType == "application/json"
                        assert dict(msg.properties.UserProperty)["rivomesh-event-id"] == event["id"]
                        assert peer.client.ack(msg.mid, msg.qos) == 0
                        events.append(event)

                def subscribed(peer, topic_filter=topic):
                    assert peer.connected.get(timeout=10)[1].value == 0
                    assert peer.client.subscribe(topic_filter, qos=1)[0] == 0
                    assert [reason.value for reason in peer.subscribed.get(timeout=10)] == [1]

                with Peer(mqtt_port, "source", source_secret, "acceptance-receiver", ca=tls[0] if tls else None,
                          session_expiry=0) as peer:
                    subscribed(peer)
                    sql("INSERT INTO business.orders VALUES(2,'live-order');")
                    collect(peer, 1)
                    first = await_value(subscription, lambda item: item.get("acknowledged", 0) > 0,
                                        "MQTT broker receipt durably journaled")
                print("EMQX_LIVE_TRANSACTION_AND_ACK_OK", flush=True)
                docker("stop", broker)
                sql("UPDATE business.orders SET note='outage-update' WHERE id=2; DELETE FROM business.orders WHERE id=2;")
                await_value(status, lambda view: view.get("lastSequence", 0) >= int(first["acknowledged"]) + 2,
                            "Both offline changes saved", 90)
                assert int(subscription()["acknowledged"]) == int(first["acknowledged"])
                stop(process)
                docker("start", broker)
                wait_emqx(broker, mqtt_port)
                with Peer(mqtt_port, "source", source_secret, "acceptance-receiver", ca=tls[0] if tls else None,
                          session_expiry=0) as peer:
                    subscribed(peer)
                    process = start()
                    collect(peer, 3)
                rows = {event["id"]: event for event in events if event["kind"] == "ROW"}
                assert sorted(row["change"]["operation"] for row in rows.values()) == ["DELETE", "INSERT", "UPDATE"]
                assert "outage-update" in json.dumps(events) and "excluded-baseline" not in json.dumps(events)
                await_value(subscription, lambda item: int(item.get("acknowledged", 0)) >=
                            max(row["sequence"] for row in rows.values()), "Recovered MQTT checkpoints")
                print("EMQX_MYSQL_CDC_PUBACK_AND_JOURNAL_RESTART_REPLAY_OK", flush=True)

                if args.downstream_consumption:
                    with ExitStack() as downstream:
                        def consumer(name, topic_filter):
                            peer = downstream.enter_context(Peer(mqtt_port, "source", source_secret, name,
                                ca=tls[0] if tls else None, session_expiry=0))
                            subscribed(peer, topic_filter)
                            return peer

                        independent = consumer("independent", topic)
                        other_group = consumer("other-group", "$share/other/" + topic)
                        workers = [consumer(f"worker-{index}", "$share/workers/" + topic) for index in range(2)]
                        before = int(subscription()["acknowledged"])
                        for key in range(20, 28):
                            sql(f"INSERT INTO business.orders VALUES({key},'shared-order');")
                        await_value(subscription, lambda item: int(item.get("acknowledged", 0)) == before + 8,
                                    "Broker-confirmed downstream test transactions", 90)
                        expected = set()
                        for peer in (independent, other_group, *workers):
                            received = set()
                            while True:
                                try:
                                    packet = peer.received.get(timeout=4)
                                except Empty:
                                    break
                                event = json.loads(packet.payload)
                                if event["sequence"] <= before:
                                    continue
                                assert packet.topic == topic and packet.qos == 1
                                assert dict(packet.properties.UserProperty)["rivomesh-event-id"] == event["id"]
                                assert event["id"] not in received, "Duplicate without a broker retry"
                                received.add(event["id"])
                                assert peer.client.ack(packet.mid, packet.qos) == 0
                            if peer is independent:
                                assert len(received) == 24, "Independent subscription did not receive eight full transactions"
                                expected = received
                            elif peer is other_group:
                                assert expected == received, "Second group missed a publication"
                            else:
                                assert received and received <= expected, "Missing worker deliveries or duplicated group delivery"
                                expected -= received
                        assert not expected, "Shared group missed a publication"
                    print("EMQX_INDEPENDENT_SUBSCRIPTIONS_AND_SHARED_WORKERS_OK", flush=True)

                if args.durable_session:
                    durable_client = "offline-durable-subscriber"
                    ca = tls[0] if tls else None
                    before = int(subscription()["acknowledged"])
                    with Peer(mqtt_port, "source", source_secret, durable_client, ca=ca, session_expiry=300) as peer:
                        subscribed(peer)
                    sql("INSERT INTO business.orders VALUES(40,'durable-offline-order');")
                    await_value(subscription, lambda item: int(item.get("acknowledged", 0)) > before,
                                "RivoMesh PUBACK with the durable subscriber offline", 90)
                    docker("restart", broker)
                    wait_emqx(broker, mqtt_port)
                    with Peer(mqtt_port, "source", source_secret, durable_client, clean_start=False,
                              ca=ca, session_expiry=300) as peer:
                        present, reason = peer.connected.get(timeout=10)
                        assert present and reason.value == 0
                        collect(peer, len({event["transactionId"] for event in events if event["kind"] == "COMMIT"}) + 1)
                    assert any(event["kind"] == "ROW" and event["sequence"] > before
                               and "durable-offline-order" in json.dumps(event) for event in events)
                    print("EMQX_RIVOMESH_OFFLINE_PUBACK_AND_DURABLE_DELIVERY_AFTER_RESTART_OK", flush=True)
        except (AssertionError, OSError, subprocess.SubprocessError):
            try:
                print("Latest target status", subscription(), flush=True)
            except OSError:
                pass
            worker_log = home / "state/logs/emqx-native.log"
            if worker_log.is_file():
                message = worker_log.read_text()
                for secret in (token, root_secret, source_secret, sink_secret):
                    message = message.replace(secret, "[redacted]")
                print("\n".join(message.splitlines()[-24:]), flush=True)
            raise
        finally:
            stop(process)
            docker("rm", "-f", "-v", broker, mysql, check=False)


if __name__ == "__main__":
    main()
