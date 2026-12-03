"""Local controls for disposable broker ingress acceptance tests."""

import json
import secrets
import socket
import subprocess
import time
from urllib.error import URLError


def reserve_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def await_value(read, condition, label, timeout=35):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = read()
            if condition(result):
                return result
        except (OSError, URLError, subprocess.CalledProcessError):
            pass
        time.sleep(0.3)
    raise AssertionError(label)


def create_bound_task(api, config, profile_key, role_fields, source_secret, target_secret):
    source, target = config["source"], config["targets"][0]
    source_profile = source[profile_key]
    source_endpoint = source_profile.pop("url")
    source_role = {field: source_profile.pop(field) for field in role_fields}
    target_endpoint = target.pop("url")
    source_login, target_login = (role.pop("username") for role in (source, target))
    source_id, target_id = config["pipelineId"] + "-source", config["pipelineId"] + "-writer"

    status, saved_source = api("/api/connections", "POST", {
        "id": source_id, "name": "Native source", "product": source["type"],
        "endpoint": source_endpoint, "username": source_login, "credential": source_secret,
        "roles": {"SOURCE": {profile_key: source_role}},
    })
    assert status == 201, (status, saved_source)
    status, saved_target = api("/api/connections", "POST", {
        "id": target_id, "name": "Native PostgreSQL writer", "product": "POSTGRESQL",
        "endpoint": target_endpoint, "username": target_login, "credential": target_secret,
        "roles": {"SINK": {}},
    })
    assert status == 201, (status, saved_target)
    status, tested = api("/api/connections/" + source_id + "/test", "POST", {
        "expectedRevision": saved_source["revision"], "role": "SOURCE",
    })
    assert status == 200 and tested["lastTest"]["status"] == "REACHABLE", (status, tested)
    bindings = {
        "source": {"id": source_id, "revision": saved_source["revision"]},
        "targets": {target["id"]: {"id": target_id, "revision": saved_target["revision"]}},
    }
    source_profile["url"] = source_endpoint
    status, inline = api("/api/v1/tasks", "POST", {"config": config, "bindings": bindings})
    assert status == 400 and inline["code"] == "CONNECTION_TASK_INLINE_ENDPOINT", (status, inline)
    del source_profile["url"]

    status, created = api("/api/v1/tasks", "POST", {"config": config, "bindings": bindings})
    assert status == 201, (status, created)
    path = "/api/v1/tasks/" + config["pipelineId"] + "/configuration/export"
    status, exported = api(path)
    assert status == 200, (status, exported)
    yaml = exported["yaml"]
    for private in (source_secret, target_secret, source_endpoint, target_endpoint, *source_role.values()):
        assert private not in yaml, "Managed source or target connection settings leaked into task export"
    assert saved_source["revision"] in yaml and saved_target["revision"] in yaml
    assert all(field + ":" not in yaml for field in role_fields)
    assert source_profile["queue"] in yaml
    return created


def rabbit_stream_listener(home, advertised_port, tls, environment):
    """Configure a disposable Stream listener and its executor-side trust store."""
    config = home / "rabbitmq.conf"
    if not tls:
        config.write_text(f"stream.listeners.tcp.1 = 5552\nstream.advertised_host = 127.0.0.1\n"
                          f"stream.advertised_port = {advertised_port}\n")
        config.chmod(0o644)
        return 5552, ["-v", f"{config}:/etc/rabbitmq/rabbitmq.conf:ro"], environment

    def tool(*args):
        subprocess.run(args, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=20)

    ca, ca_key = home / "stream-ca.pem", home / "stream-ca.key"
    cert, key = home / "stream-cert.pem", home / "stream-key.pem"
    request, extensions = home / "stream.csr", home / "stream-ext.conf"
    tool("openssl", "req", "-x509", "-newkey", "rsa:2048", "-sha256", "-nodes", "-days", "2",
         "-subj", "/CN=RivoMesh stream test CA", "-keyout", ca_key, "-out", ca)
    tool("openssl", "req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=fixture",
         "-keyout", key, "-out", request)
    extensions.write_text("subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n")
    tool("openssl", "x509", "-req", "-in", request, "-CA", ca, "-CAkey", ca_key,
         "-CAcreateserial", "-out", cert, "-days", "2", "-sha256", "-extfile", extensions)
    store = home / "stream-trust.p12"
    tool("keytool", "-importcert", "-noprompt", "-alias", "fixture-ca", "-file", ca,
         "-keystore", store, "-storetype", "PKCS12", "-storepass", "changeit")
    config.write_text(f"stream.listeners.tcp = none\nstream.listeners.ssl.1 = 5551\n"
                      f"stream.advertised_tls_host = 127.0.0.1\nstream.advertised_tls_port = {advertised_port}\n"
                      "ssl_options.cacertfile = /etc/rabbitmq/fixture-ca.pem\n"
                      "ssl_options.certfile = /etc/rabbitmq/fixture-cert.pem\n"
                      "ssl_options.keyfile = /etc/rabbitmq/fixture-key.pem\n"
                      "ssl_options.verify = verify_none\nssl_options.fail_if_no_peer_cert = false\n")
    mounts = []
    for local, target in ((config, "rabbitmq.conf"), (ca, "fixture-ca.pem"),
                          (cert, "fixture-cert.pem"), (key, "fixture-key.pem")):
        local.chmod(0o644)
        mounts.extend(("-v", f"{local}:/etc/rabbitmq/{target}:ro"))
    options = environment.get("JAVA_TOOL_OPTIONS", "")
    environment = environment | {
        "JAVA_TOOL_OPTIONS": (options + f" -Djavax.net.ssl.trustStore={store} "
                              "-Djavax.net.ssl.trustStorePassword=changeit").strip(),
        "RM_RABBIT_TEST_TLS": "true",
        "RIVOMESH_RABBIT_STREAM_CA_PEM": str(ca),
    }
    return 5551, mounts, environment

def start_rabbit_stream_cluster(docker, home, image, primary, primary_port, primary_args=(), *, separate_volumes=False):
    """Create three Stream peers with native advertised ports on the test host."""
    network = primary + "-net"
    nodes = {primary: primary_port}
    while len(nodes) < 3:
        port = reserve_port()
        if port not in nodes.values():
            nodes[f"{primary}-{len(nodes)}"] = port
    plugins = home / "stream-cluster-plugins"
    plugins.write_text("[rabbitmq_management,rabbitmq_stream,rabbitmq_stream_management].\n")
    plugins.chmod(0o644)
    cookie = home / "stream-cluster-cookie"
    cookie.write_text(secrets.token_hex(24) + "\n")
    cookie.chmod(0o600)
    try:
        docker("network", "create", network)
        for index, (name, port) in enumerate(nodes.items()):
            config = home / f"stream-cluster-{index}.conf"
            config.write_text("stream.listeners.tcp.1 = 5552\nstream.advertised_host = 127.0.0.1\n"
                              f"stream.advertised_port = {port}\nqueue_leader_locator = client-local\n")
            config.chmod(0o644)
            storage = ()
            erlang_args = "+S 2:2 +sbwt none +sbwtdcpu none +sbwtdio none"
            if separate_volumes:
                erlang_args += " -kernel net_ticktime 12"
                volume = name + "-data"
                docker("volume", "create", volume)
                storage = ("--mount", f"type=volume,source={volume},target=/var/lib/rabbitmq")
            docker("run", "-d", "--pull", "never", "--name", name, "--hostname", name, "--network", network, *storage,
                   "--memory", "768m", "-v", f"{cookie}:/tmp/stream-cluster-cookie:ro", "-e", "RABBITMQ_DEFAULT_USER",
                   "-e", "RABBITMQ_DEFAULT_PASS",
                   "-e", f"RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS={erlang_args}",
                   "-p", f"127.0.0.1:{port}:5552", "-v", f"{config}:/etc/rabbitmq/rabbitmq.conf:ro",
                   "-v", f"{plugins}:/etc/rabbitmq/enabled_plugins:ro",
                   *(primary_args if index == 0 else ()), image, "sh", "-ec",
                   "install -m 400 -o rabbitmq -g rabbitmq /tmp/stream-cluster-cookie /var/lib/rabbitmq/.erlang.cookie; "
                   "exec docker-entrypoint.sh rabbitmq-server")
        for name in nodes:
            def ready():
                state = docker("inspect", "--format", "{{.State.Status}}", name)
                if state in {"exited", "dead"}:
                    log = docker("logs", "--tail", "180", name)
                    errors = [line for line in log.splitlines() if "error" in line.lower() or "BOOT" in line]
                    raise AssertionError(f"RabbitMQ startup failed on {name}: {errors[:16]}")
                docker("exec", "-u", "rabbitmq", name, "rabbitmq-diagnostics", "-q", "check_running")
                return True
            await_value(ready, bool, "RabbitMQ cluster member startup", 70)
            if name != primary:
                try:
                    docker("exec", "-u", "rabbitmq", name, "rabbitmqctl", "-q", "join_cluster", "rabbit@" + primary)
                except subprocess.CalledProcessError as failure:
                    raise AssertionError("RabbitMQ test node could not join its cluster: "
                                         + (failure.stderr or failure.stdout or "")[:2000]) from None
        if separate_volumes:
            assert {_rabbit_host_identity(docker, name)[1] for name in nodes} == {name + "-data" for name in nodes}
        return nodes
    except BaseException:
        remove_rabbit_stream_cluster(nodes, network, separate_volumes=separate_volumes)
        raise


def rabbit_stream_cluster_writer(docker, observer, stream, expected_members):
    rows = json.loads(docker("exec", observer, "timeout", "10", "rabbitmq-streams", "-q", "stream_status",
                             "--vhost", "/", "--formatter", "json", stream))
    running = [row for row in rows if isinstance(row.get("epoch"), int)]
    writers = [row for row in running if row["role"] == "writer"]
    if len(running) != expected_members or len(writers) != 1:
        return None
    return writers[0]["node"].removeprefix("rabbit@")


def _rabbit_host_identity(docker, node):
    container = json.loads(docker("inspect", node))[0]
    assert container["State"]["Running"], node
    data = next(mount for mount in container["Mounts"] if mount["Destination"] == "/var/lib/rabbitmq")
    assert data["Type"] == "volume" and data["Name"] == node + "-data", node
    return container["State"]["Pid"], data["Name"]


def isolate_rabbit_stream_host(docker, network, node, observer):
    """Disconnect the host's interface while the broker process and its volume stay in place."""
    identity = _rabbit_host_identity(docker, node)

    def networks():
        return json.loads(docker("inspect", "--format", "{{json .NetworkSettings.Networks}}", node))

    address = networks()[network]["IPAddress"]

    def listener_reachable():
        try:
            docker("exec", observer, "nc", "-n", "-w", "2", address, "5552", "-e", "/bin/true")
            return True
        except subprocess.CalledProcessError:
            return False

    assert listener_reachable(), "Peer can reach the writer on the container network before the fault"
    docker("network", "disconnect", network, node)
    assert _rabbit_host_identity(docker, node) == identity
    assert network not in networks()
    await_value(listener_reachable, lambda reachable: not reachable, "Isolated broker is unreachable from its peer", 15)
    return identity

def rejoin_rabbit_stream_host(docker, network, node, identity):
    docker("network", "connect", network, node)
    assert _rabbit_host_identity(docker, node) == identity
    assert network in json.loads(docker("inspect", "--format", "{{json .NetworkSettings.Networks}}", node))


def stop_rabbit_stream_host(docker, node):
    """Simulate a second host crash, including loss of access to that host's volume."""
    _, volume = _rabbit_host_identity(docker, node)
    docker("kill", node)
    assert docker("inspect", "--format", "{{.State.Running}}", node) == "false"
    assert docker("volume", "inspect", "--format", "{{.Name}}", volume) == volume


def remove_rabbit_stream_cluster(nodes, network, *, separate_volumes=False):
    subprocess.run(["docker", "rm", "-f", "-v", *nodes], check=False,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=40)
    if separate_volumes:
        volumes = [f"{node}-data" for node in nodes]
        subprocess.run(["docker", "volume", "rm", *volumes], check=False,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=15)
    subprocess.run(["docker", "network", "rm", network], check=False,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=15)
