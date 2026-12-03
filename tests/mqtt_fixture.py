from pathlib import Path
from queue import Queue
import shutil
import socket
import subprocess

import paho.mqtt.client as mqtt
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

from broker_source_fixture import await_value, reserve_port


def docker(*command, check=True):
    return subprocess.run(["docker", *command], check=check, capture_output=True, text=True, timeout=40).stdout.strip()


class Peer:
    def __init__(self, port, role, password, client_id, clean_start=True, ca=None, session_expiry=120):
        self.connected = Queue()
        self.subscribed = Queue()
        self.publications = Queue()
        self.received = Queue()
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=client_id, protocol=mqtt.MQTTv5,
                                  manual_ack=True)
        self.client.username_pw_set(role, password)
        if ca is not None:
            self.client.tls_set(ca_certs=str(ca))
        self.client.on_connect = lambda _, __, flags, reason, ___: self.connected.put((flags.session_present, reason))
        self.client.on_subscribe = lambda _, __, ___, reasons, ____: self.subscribed.put(reasons)
        self.client.on_message = lambda _, __, message: self.received.put(message)
        self.client.on_publish = lambda _, __, ___, reason, ____: self.publications.put(reason)
        properties = Properties(PacketTypes.CONNECT)
        properties.SessionExpiryInterval = session_expiry
        self.client.connect("127.0.0.1", port, keepalive=10, clean_start=clean_start, properties=properties)
        self.client.loop_start()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.client.disconnect()
        self.client.loop_stop()


def start_emqx(path, broker, image, source_password, sink_password, tls=None, durable=False):
    config = path / "base.hocon"
    options = """
authentication = [{
  mechanism = password_based
  backend = built_in_database
  user_id_type = username
  password_hash_algorithm { name = sha256, salt_position = suffix }
  bootstrap_file = "/opt/emqx/etc/rivomesh-auth.csv"
  bootstrap_type = plain
}]
"""
    broker_settings = []
    if durable:
        options += "\ndurable_sessions.enable = true\n"
        broker_settings = ["-e", "EMQX_CLUSTER__DISCOVERY_STRATEGY=singleton"]
    mounts = []
    listener = "1883"
    if tls is not None:
        cert, key = tls
        options += """
listeners.ssl.default {
  bind = "0.0.0.0:8883"
  ssl_options {
    certfile = "/opt/emqx/etc/rivomesh-cert.pem"
    keyfile = "/opt/emqx/etc/rivomesh-key.pem"
  }
}
"""
        mounts = ["-v", f"{cert}:/opt/emqx/etc/rivomesh-cert.pem:ro", "-v", f"{key}:/opt/emqx/etc/rivomesh-key.pem:ro"]
        listener = "8883"
    port = reserve_port()
    config.write_text(options)
    users = path / "auth.csv"
    users.write_text(f"user_id,password,is_superuser\nsource,{source_password},false\nsink,{sink_password},false\n")
    config.chmod(0o644)
    users.chmod(0o644)
    docker("run", "-d", "--name", broker, "--hostname", "rivomesh.emqx.local",
           "-e", "EMQX_NODE_NAME=emqx@rivomesh.emqx.local", *broker_settings, "--memory", "768m", "-p", f"127.0.0.1:{port}:{listener}", *mounts,
           "-v", f"{config}:/opt/emqx/etc/base.hocon:ro",
           "-v", f"{users}:/opt/emqx/etc/rivomesh-auth.csv:ro", image)
    wait_emqx(broker, port)
    return port


def wait_emqx(broker, port):
    def ready():
        state = docker("inspect", "--format", "{{.State.Status}}", broker)
        if state in {"exited", "dead"}:
            log = docker("logs", "--tail", "35", broker)
            raise AssertionError(f"EMQX stopped during startup:\n{log}")
        return docker("exec", broker, "emqx", "ctl", "status")

    await_value(ready, lambda state: "is started" in state, "EMQX process readiness", 75)

    def listening():
        with socket.create_connection(("127.0.0.1", port), timeout=2):
            return True

    await_value(listening, bool, "EMQX published listener readiness", 45)



def emqx_tls_fixture(home, java):
    cert, key = home / "emqx-cert.pem", home / "emqx-key.pem"
    subprocess.run(["openssl", "req", "-x509", "-nodes", "-newkey", "rsa:2048", "-days", "1",
                    "-subj", "/CN=emqx-fixture", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-keyout", str(key), "-out", str(cert)], check=True, capture_output=True, timeout=20)
    key.chmod(0o644)
    original_java = Path(shutil.which(java) or java).resolve()
    jdk = home / "jdk"
    shutil.copytree(original_java.parents[1], jdk, symlinks=True)
    subprocess.run([str(jdk / "bin/keytool"), "-importcert", "-noprompt", "-cacerts", "-storepass", "changeit",
                    "-alias", "emqx-fixture", "-file", str(cert)], check=True, capture_output=True, timeout=20)
    return str(jdk / "bin/java"), (cert, key)
