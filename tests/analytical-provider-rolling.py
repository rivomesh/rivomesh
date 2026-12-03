#!/usr/bin/env python3
"""Exercise analytical provider qualification and rolling replacement with a retained Agent volume."""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import urllib.error
import urllib.request
import uuid
import zipfile

ROOT = Path(__file__).resolve().parents[1]
PRODUCT = "RIVOMESH_CH_ATOMIC"
TASK = "rolling-analytical"
BUILTIN = "rolling-builtin"
helpers = runpy.run_path(str(ROOT / "tests/message-connector-external.py"))
command, wait_for, stop, port, launch, free_origin, auth_request = (
    helpers[key] for key in ("command", "wait_for", "stop", "port", "launch", "free_origin", "auth_request")
)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def incompatible_provider(java, core, plugin, output):
    classes = output / "incompatible-classes"
    classes.mkdir()
    descriptor = "META-INF/services/io.github.rivomesh.api.AnalyticalTargetProvider"
    provider = "IncompatibleAnalyticalProvider"
    command(str(Path(java).with_name("javac")), "--release", "21", "-cp", os.pathsep.join(map(str, (core, plugin))),
            "-d", str(classes), str(ROOT / "tests/IncompatibleAnalyticalProvider.java"))
    variant = output / "incompatible-provider.jar"
    with zipfile.ZipFile(plugin) as original, zipfile.ZipFile(variant, "w") as result:
        for member in original.infolist():
            if member.filename != descriptor:
                result.writestr(member, original.read(member.filename))
        result.write(classes / (provider + ".class"), provider + ".class")
        result.writestr(descriptor, provider + "\n")
    return variant


class Fixture:
    def __init__(self, args):
        self.java = args.java
        self.previous, self.core, self.plugin, self.output = (
            path.resolve() for path in (args.previous, args.core, args.plugin, args.output)
        )
        self.output.mkdir(parents=True, mode=0o700, exist_ok=False)
        self.hashes = {name: digest(path) for name, path in (
            ("previousCoreSha256", self.previous), ("candidateCoreSha256", self.core), ("providerSha256", self.plugin))}
        self.origins = {name: free_origin() for name in ("management", "execution")}
        self.token, self.mysql_secret, self.clickhouse_secret = (secrets.token_hex(24) for _ in range(3))
        tag = "rivomesh-rolling-provider-" + uuid.uuid4().hex[:8]
        self.mysql_name, self.clickhouse_name = tag + "-mysql", tag + "-ch"
        self.cluster = None
        self.nodes = {}
        self.containers = []

    def api(self, path, payload=None):
        body = None if payload is None else json.dumps(payload).encode()
        headers = {"Authorization": "Bearer " + self.token, "X-Request-ID": uuid.uuid4().hex,
                   "Content-Type": "application/json"}
        request = urllib.request.Request(self.origins["management"] + path, data=body, headers=headers)
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)

    def mysql(self, sql, check=True):
        return command("docker", "exec", self.mysql_name, "sh", "-c",
                       'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -h127.0.0.1 -uroot -BNe "$1"',
                       "mysql-query", sql, check=check)

    def clickhouse(self, sql, check=True):
        return command("docker", "exec", self.clickhouse_name, "sh", "-c",
                       'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query "$1"',
                       "clickhouse-query", sql, check=check).stdout.strip()

    def initialize(self):
        command("docker", "run", "-d", "--name", self.mysql_name, "-p", "127.0.0.1::3306",
                "-e", f"MYSQL_ROOT_PASSWORD={self.mysql_secret}", "-e", "MYSQL_ROOT_HOST=%", "mysql:8.4.13",
                "--server-id=84", "--log-bin=mysql-bin", "--gtid-mode=ON", "--enforce-gtid-consistency=ON",
                "--binlog-row-image=FULL", "--innodb-buffer-pool-size=64M")
        self.containers.append(self.mysql_name)
        command("docker", "run", "-d", "--name", self.clickhouse_name, "-p", "127.0.0.1::8123",
                "--ulimit", "nofile=262144:262144", "-v",
                f"{ROOT / 'tests/clickhouse-config.xml'}:/etc/clickhouse-server/config.d/stage3.xml:ro",
                "-e", "CLICKHOUSE_USER=rivomesh", "-e", f"CLICKHOUSE_PASSWORD={self.clickhouse_secret}",
                "clickhouse/clickhouse-server:25.8.33.6")
        self.containers.append(self.clickhouse_name)
        try:
            wait_for("MySQL readiness", lambda: self.mysql("SELECT 1", check=False).returncode == 0, seconds=180)
        except RuntimeError as failure:
            error = self.mysql("SELECT 1", check=False).stderr.strip().replace(self.mysql_secret, "[redacted]")
            raise RuntimeError(f"MySQL readiness: {error}") from failure
        wait_for("ClickHouse readiness", lambda: self.clickhouse("SELECT version()", check=False))
        self.mysql("CREATE DATABASE rolling_control; CREATE DATABASE fixture; "
                   "CREATE TABLE fixture.orders (id INT PRIMARY KEY, note VARCHAR(50)); "
                   "INSERT INTO fixture.orders VALUES (1,'snapshot');")
        self.mysql_port = port(self.mysql_name, 3306)
        self.endpoint = f"http://127.0.0.1:{port(self.clickhouse_name, 8123)}"
        # Keep Controller metadata out of the fixture’s source stream while sharing one MySQL container.
        self.cluster = {"id": "analytical-provider-rolling", "driver": "com.mysql.cj.jdbc.Driver",
                        "url": f"jdbc:mysql://127.0.0.1:{self.mysql_port}/rolling_control?sessionVariables=sql_log_bin%3D0",
                        "username": "root", "password": self.mysql_secret, "namespace": "rolling_control",
                        "sharedAccess": True, "sharedTasks": True, "separateExecution": True,
                        "taskKey": base64.b64encode(secrets.token_bytes(32)).decode(),
                        "heartbeatMillis": 500, "leaseMillis": 15000}

    def start_node(self, node, label, artifact, plugin, failure=None):
        origin = self.origins[node]
        management = node == "management"
        config = self.output / f"{node}.json"
        log = self.output / f"{label}.log"
        config.write_text(json.dumps({
            "bind": "127.0.0.1", "port": int(origin.rsplit(":", 1)[1]), "authToken": self.token,
            "tasksDirectory": str(self.output / (node + "-tasks")),
            "dataDirectory": str(self.output / (node + "-state")), "pollMillis": 300,
            "sessions": {"secureCookie": False},
            "cluster": {**self.cluster, "nodeId": node, "role": "CONTROLLER" if management else "AGENT",
                        "advertiseUrl": origin},
        }))
        config.chmod(0o600)
        child = launch(self.java, artifact, config, log, plugin, "serve" if management else "agent")
        self.nodes[node] = child
        try:
            if failure is not None:
                child.wait(timeout=35)
                assert child.returncode and failure in log.read_text(), f"{label}: expected {failure}"
                return

            def ready():
                if child.poll() is not None:
                    raise AssertionError(f"{label} exited before readiness. See {log.name}")
                return auth_request(origin, self.token, "/readyz") == {"status": "UP"}

            wait_for(f"{label} readiness", ready)
        finally:
            config.unlink(missing_ok=True)

    def stop_node(self, node):
        previous = self.nodes.pop(node, None)
        if previous:
            stop(previous)

    def connections(self):
        definitions = [
            ("fixture-source", "MySQL source", "MYSQL", "SOURCE",
             f"jdbc:mysql://127.0.0.1:{self.mysql_port}/fixture", "root", self.mysql_secret),
            ("fixture-analytical", "External ClickHouse", PRODUCT, "SINK",
             self.endpoint, "rivomesh", self.clickhouse_secret),
            ("fixture-builtin", "Built-in ClickHouse", "CLICKHOUSE", "SINK",
             self.endpoint, "rivomesh", self.clickhouse_secret),
        ]
        self.references = {}
        for name, label, product, role, endpoint, user, secret in definitions:
            result = self.api("/api/connections", {"id": name, "name": label, "product": product, "endpoint": endpoint,
                                                  "username": user, "credential": secret, "roles": {role: {}}})
            self.references[name] = {"id": name, "revision": result["revision"], "role": role}

    def submit(self, task, provider=True, auto=False, server_id=901375, namespace=None):
        product = PRODUCT if provider else "CLICKHOUSE"
        namespace = namespace or ("replica_external" if provider else "replica_builtin")
        target = {"id": "out", "product": product, "metadataSchema": namespace + "_meta",
                  "mappings": {"fixture": namespace}}
        if provider:
            target.update(connectorKind="ANALYTICAL", connectorOptions={"indexPolicy": "DATA_SKIPPING"})
        payload = {
            "config": {"formatVersion": 1, "pipelineId": task, "nodeId": "execution",
                       "source": {"type": "MYSQL", "clusterId": "fixture", "serverId": server_id, "expectedVersion": "8.4"},
                       "databases": ["fixture"], "sourceTables": {"fixture": ["orders"]},
                       "journal": {"mode": "LOCAL"}, "targets": [target]},
            "bindings": {"source": self.references["fixture-source"],
                         "targets": {"out": self.references["fixture-analytical" if provider else "fixture-builtin"]}},
            **({"placement": "AUTO"} if auto else {"ownerNodeId": "execution"}),
        }
        return self.api("/api/v1/tasks", payload)

    def task(self, task):
        return self.api("/api/tasks/" + task)

    def operation(self, task, status, code=None):
        return next((entry for entry in self.task(task)["operations"]
                     if entry["status"] == status and (code is None or entry.get("code") == code)), None)

    def start_task(self, task):
        self.api(f"/api/tasks/{task}/actions", {"action": "START", "expectedRevision": self.task(task)["revision"]})

    def expect_blocked(self, code):
        def observation():
            row = self.task(TASK)
            if row.get("workerState") != "START_BLOCKED" or row.get("problem") != code:
                return None
            assert row["desired"] == "RUNNING" and row["workerSlotOccupied"] is False
            assert row["ownerState"] == "HEALTHY" and row["statusAvailable"] is False
            return row
        return wait_for("Blocked owner observation " + code, observation)

    def acknowledged(self, task, sequence):
        view = self.task(task)
        if not view["statusAvailable"]:
            return False
        rows = view["status"].get("subscriptions", [])
        return rows and rows[0]["acknowledged"] == sequence

    def target(self):
        root = "rm_ch_" + hashlib.sha256((TASK + ":out").encode()).hexdigest()
        physical = self.clickhouse("SELECT toString(uuid) FROM system.tables WHERE database='replica_external_meta' AND name='"
                                   + root + "'")
        receipts = self.clickhouse("SELECT id, toString(hash) FROM replica_external_meta." + root
                                   + " WHERE kind='RECEIPT' FORMAT TSV")
        return physical, set(receipts.splitlines())

    def evidence(self):
        config = self.output / "execution-state/worker-configs" / (TASK + ".yml")
        classpath = os.pathsep.join(map(str, (self.core, self.plugin)))
        return json.loads(command(self.java, "-cp", classpath,
                                  str(ROOT / "tests/AnalyticalRollingEvidence.java"), str(config)).stdout)

    def malformed_restarts(self):
        registry = self.output / "execution-state/controller.json"
        committed = registry.read_bytes()
        state = json.loads(committed)
        control = state["tasks"][TASK]
        version = self.output / "execution-state/config-versions" / TASK / control["configurationVersion"]
        yaml_file, metadata_file = version.with_suffix(".yml"), version.with_suffix(".json")
        original_yaml, original_metadata = yaml_file.read_bytes(), metadata_file.read_bytes()
        try:
            yaml_file.write_bytes(original_yaml + b"invalidTrailingField: true\n")
            self.start_node("execution", "bad-local-hash", self.core, None, "OWNER_LOCAL_CONFIGURATION_INVALID")
            yaml_file.write_bytes(original_yaml.replace(b'indexPolicy: "DATA_SKIPPING"', b'indexPolicy: "NONE"'))
            assert yaml_file.read_bytes() != original_yaml, "Changed provider option was not found"
            metadata = json.loads(original_metadata)
            metadata["documentHash"] = digest(yaml_file)
            metadata_file.write_text(json.dumps(metadata))
            control["configurationHash"] = digest(metadata_file)
            registry.write_text(json.dumps(state))
            self.start_node("execution", "changed-authority-projection", self.core, None,
                            "OWNER_CONFIGURATION_PROJECTION_CHANGED")
        finally:
            yaml_file.write_bytes(original_yaml)
            metadata_file.write_bytes(original_metadata)
            registry.write_bytes(committed)

    def run(self):
        variant = incompatible_provider(self.java, self.core, self.plugin, self.output)
        self.initialize()
        self.start_node("management", "controller", self.core, self.plugin)
        self.start_node("execution", "previous-without-provider", self.previous, None)
        self.connections()
        try:
            self.submit("unqualified-auto", auto=True)
        except urllib.error.HTTPError as failure:
            assert failure.code == 409 and json.load(failure)["code"] == "AGENT_PLACEMENT_UNAVAILABLE"
        else:
            raise AssertionError("Automatic placement accepted the Agent without the provider")
        assert self.mysql("SELECT count(*) FROM rolling_control.rmc_task_authority "
                          "WHERE task_id='unqualified-auto'").stdout.strip() == "0"
        refused = self.submit("unqualified-explicit")
        assert refused["ownerNodeId"] == "execution"
        wait_for("Explicit assignment rejection",
                 lambda: self.operation("unqualified-explicit", "REJECTED", "ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED"))
        assert not (self.output / "execution-state/worker-configs/unqualified-explicit.yml").exists()
        print("ANALYTICAL_PROVIDER_PLACEMENT_REFUSED auto and explicit", flush=True)

        self.stop_node("execution")
        self.start_node("execution", "previous-with-provider", self.previous, self.plugin)
        self.submit(TASK)
        self.submit(BUILTIN, provider=False, server_id=901376)
        for task in (TASK, BUILTIN):
            wait_for(task + " CREATE", lambda: self.operation(task, "SUCCEEDED"))
            self.start_task(task)
        for namespace in ("replica_external", "replica_builtin"):
            wait_for(namespace + " snapshot", lambda: self.clickhouse(
                f"SELECT note FROM {namespace}.orders WHERE id=1", check=False) == "snapshot")
        self.mysql("INSERT INTO fixture.orders VALUES (2,'before upgrade')")
        for task in (TASK, BUILTIN):
            wait_for(task + " first commit", lambda: self.acknowledged(task, 1))
        original_view = self.task(TASK)
        self.stop_node("execution")
        original = self.evidence()
        physical, receipts = self.target()
        assert physical and receipts and original["snapshots"] and original["receipt"]["stream_seq"] == "1"
        self.malformed_restarts()
        print("ANALYTICAL_PROVIDER_ROLLING_INVALID_CONFIGURATION_REJECTED", flush=True)

        for sequence, module, code in (
                (2, None, "ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED"),
                (3, variant, "CONNECTOR_SPI_VERSION_UNSUPPORTED")):
            self.start_node("execution", "candidate-" + code.lower(), self.core, module)
            blocked = self.expect_blocked(code)
            assert blocked["configurationVersion"] == original_view["configurationVersion"]
            self.mysql(f"INSERT INTO fixture.orders VALUES ({sequence + 1},'while blocked {sequence}')")
            wait_for("Healthy built-in pipeline stays schedulable", lambda: self.acknowledged(BUILTIN, sequence))
            assert self.target() == (physical, receipts) and self.evidence() == original
            print(f"ANALYTICAL_PROVIDER_ROLLING_BLOCKED {code} with built-in ACK {sequence}", flush=True)
            self.stop_node("execution")

        self.start_node("execution", "candidate-compatible-provider", self.core, self.plugin)
        wait_for("Retained external Worker resumes", lambda: self.acknowledged(TASK, 3))
        resumed = self.task(TASK)
        assert resumed["configurationVersion"] == original_view["configurationVersion"]
        assert resumed["ownerNodeId"] == original_view["ownerNodeId"]
        assert self.clickhouse("SELECT id,note FROM replica_external.orders ORDER BY id FORMAT TSV") == self.clickhouse(
            "SELECT id,note FROM replica_builtin.orders ORDER BY id FORMAT TSV")
        qualified = self.submit("qualified-auto", auto=True, server_id=901377, namespace="replica_auto")
        assert qualified["ownerNodeId"] == "execution"
        wait_for("Qualified automatic assignment", lambda: self.operation("qualified-auto", "SUCCEEDED"))
        self.stop_node("execution")
        recovered = self.evidence()
        final_target, final_receipts = self.target()
        assert final_target == physical and receipts < final_receipts
        assert recovered["fingerprint"] == original["fingerprint"]
        assert recovered["job"]["generation"] == original["job"]["generation"]
        assert recovered["job"]["captured"] != original["job"]["captured"]
        assert int(recovered["job"]["epoch"]) > int(original["job"]["epoch"])
        assert recovered["snapshots"] == original["snapshots"]
        assert recovered["receipt"]["stream_seq"] == "3" and recovered["receipt"] != original["receipt"]
        (self.output / "evidence.json").write_text(json.dumps({
            **self.hashes, "product": PRODUCT, "configurationVersion": resumed["configurationVersion"],
            "databaseVersion": self.clickhouse("SELECT version()"), "targetIdentity": physical,
            "acknowledgments": [1, 3], "originalReceiptCount": len(receipts),
            "receiptCountAfterRecovery": len(final_receipts),
            "captureEpochBefore": int(original["job"]["epoch"]), "captureEpochAfter": int(recovered["job"]["epoch"]),
            "capturePositionAdvanced": True, "snapshotRetained": True, "owner": resumed["ownerNodeId"],
            "automaticPlacementRejected": "AGENT_PLACEMENT_UNAVAILABLE",
            "explicitAssignmentRejected": "ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED",
            "retainedConfigurationRejections": ["OWNER_LOCAL_CONFIGURATION_INVALID", "OWNER_CONFIGURATION_PROJECTION_CHANGED"],
            "blockedProviderCodes": ["ANALYTICAL_TARGET_PROVIDER_NOT_INSTALLED", "CONNECTOR_SPI_VERSION_UNSUPPORTED"],
            "healthyWorkerAcknowledgmentsWhileBlocked": [2, 3], "qualifiedAutomaticPlacement": qualified["ownerNodeId"],
        }, indent=2) + "\n")
        print("ANALYTICAL_PROVIDER_ROLLING_RESUMED 1 -> 3", flush=True)

    def close(self):
        for node in ("execution", "management"):
            self.stop_node(node)
        for container in reversed(self.containers):
            command("docker", "rm", "-f", "-v", container, check=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True)
    parser.add_argument("--previous", type=Path, required=True)
    parser.add_argument("--core", type=Path, required=True)
    parser.add_argument("--plugin", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    fixture = Fixture(parser.parse_args())
    try:
        fixture.run()
    finally:
        fixture.close()


if __name__ == "__main__":
    main()
