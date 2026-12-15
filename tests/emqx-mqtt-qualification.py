#!/usr/bin/env python3
"""Qualify the native EMQX MQTT 5 protocol on an isolated Docker broker (requires paho-mqtt 2.x)."""

import argparse
from pathlib import Path
from queue import Empty
import secrets
import tempfile

import paho.mqtt.client as mqtt

from mqtt_fixture import Peer, docker, start_emqx, wait_emqx


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", default="emqx:5.8.8")
    parser.add_argument("--durable", action="store_true", help="Enable durable sessions and restart the broker")
    args = parser.parse_args()
    identifier = secrets.token_hex(5)
    broker = f"rivomesh-emqx-qualification-{identifier}"
    topic = f"rivomesh/qualification/{identifier}"
    subscription = f"rivomesh-source-{identifier}"
    source_password, sink_password = secrets.token_hex(18), secrets.token_hex(18)
    try:
        with tempfile.TemporaryDirectory(prefix="rm-emqx-") as folder:
            port = start_emqx(Path(folder), broker, args.image, source_password, sink_password,
                              durable=args.durable)

            with Peer(port, "source", secrets.token_hex(18), subscription + "-bad") as rejected:
                _, reason = rejected.connected.get(timeout=10)
                assert reason.value in (134, 135), reason
            with Peer(port, "source", source_password, subscription) as source:
                assert source.connected.get(timeout=10)[1].value == 0
                assert source.client.subscribe(topic, qos=1)[0] == mqtt.MQTT_ERR_SUCCESS
                assert [reason.value for reason in source.subscribed.get(timeout=10)] == [1]

            if args.durable:
                shared = "$share/workers/" + topic
                for expiry, expected in ((120, 0x9E), (0, 1)):
                    with Peer(port, "source", source_password, subscription + "-worker",
                              session_expiry=expiry) as worker:
                        assert worker.connected.get(timeout=10)[1].value == 0
                        assert worker.client.subscribe(shared, qos=1)[0] == mqtt.MQTT_ERR_SUCCESS
                        reasons = worker.subscribed.get(timeout=10)
                        assert [reason.value for reason in reasons] == [expected], reasons
                print("EMQX_DURABLE_SHARED_REFUSED_TRANSIENT_SHARED_ACCEPTED")

            payload = b"rivomesh-mqtt-offline"
            with Peer(port, "sink", sink_password, subscription + "-publisher") as sink:
                assert sink.connected.get(timeout=10)[1].value == 0
                assert sink.client.publish(topic, payload, qos=1).rc == mqtt.MQTT_ERR_SUCCESS
                reason = sink.publications.get(timeout=10).value
                assert reason in (0, 16)
                print(f"EMQX_OFFLINE_SUBSCRIPTION_PUBACK={reason}", flush=True)

            if args.durable:
                docker("restart", broker)
                wait_emqx(broker, port)
            with Peer(port, "source", source_password, subscription, clean_start=False) as source:
                present, reason = source.connected.get(timeout=10)
                assert present and reason.value == 0
                first = source.received.get(timeout=10)
                assert not first.dup and first.payload == payload and first.qos == 1
            with Peer(port, "source", source_password, subscription, clean_start=False) as source:
                assert source.connected.get(timeout=10)[0]
                replay = source.received.get(timeout=10)
                assert replay.dup and replay.mid == first.mid and replay.payload == payload
                assert source.client.ack(replay.mid, replay.qos) == mqtt.MQTT_ERR_SUCCESS
            with Peer(port, "source", source_password, subscription, clean_start=False) as source:
                assert source.connected.get(timeout=10)[0]
                try:
                    source.received.get(timeout=2)
                except Empty:
                    pass
                else:
                    raise AssertionError("ACKNOWLEDGED_MQTT_PACKET_REPLAYED")
            print("EMQX_MQTT5_AUTH_QOS1_OFFLINE_SESSION_REDELIVERY_AND_ACK_OK")
            if args.durable:
                print("EMQX_MQTT5_DURABLE_SOURCE_SESSION_SURVIVES_BROKER_RESTART_OK")
    finally:
        docker("rm", "-f", "-v", broker, check=False)


if __name__ == "__main__":
    main()
