#!/usr/bin/env python3
"""Verify legacy broker tasks against the same core with or without their product JARs."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import secrets
import socket
import subprocess
import tempfile
from zipfile import ZipFile
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
controller = runpy.run_path(str(ROOT / "tests/csv-native.py"))["controller"]
PRODUCTS = {
    "EMQX": ("emqx", "emqx", "mqtt://broker.example:1883", {"topic": "fixture/orders", "sessionExpirySeconds": 3600},
             {"topic": "fixture/orders"}, True),
    "IBM_MQ": ("ibmMq", "ibmmq", "ibmmq://broker.example:1414/QM1/APP.SVRCONN", {"queue": "FIXTURE.ORDERS"},
               {"stream": "FIXTURE.ORDERS"}, True),
    "ACTIVEMQ_ARTEMIS": ("artemis", "artemis", "artemis://broker.example:61616",
                        {"queue": "orders", "brokerName": "fixture"}, {"stream": "orders", "broker": ""}, True),
    "ACTIVEMQ_CLASSIC": ("classic", "classic", "activemq://broker.example:61616",
                        {"queue": "orders", "adminUrl": "http://broker.example:8161/api/jolokia/", "brokerName": "fixture"},
                        {"stream": "orders", "adminUrl": "http://broker.example:8161/api/jolokia/", "broker": "fixture"}, True),
    "PULSAR": ("pulsar", "pulsar", "pulsar://broker.example:6650",
               {"adminUrl": "http://broker.example:8080", "cluster": "standalone",
                "topic": "persistent://public/default/ingress", "subscription": "fixture"},
               {"adminUrl": "http://broker.example:8080", "cluster": "standalone",
                "topic": "persistent://public/default/orders"}, False),
    "ROCKETMQ": ("rocketmq", "rocketmq", "rocketmq://broker.example:9876",
                 {"cluster": "fixture", "broker": "fixture", "topic": "ingress", "groupId": "fixture",
                  "endpoints": ["rocketmq://second.example:9876", "rocketmq://first.example:9876"]},
                 {"cluster": "fixture", "broker": "fixture", "topic": "orders", "minimumRetentionHours": 24,
                  "replicas": 2, "rocketmqControllerEndpoints": ["rocketmq://controller.example:9877"]}, False),
    "KAFKA": ("kafka", "kafka", "kafka://broker.example:9092",
              {"bootstrapServers": ["broker.example:9092", "backup.example:9092"], "topic": "fixture_in", "groupId": "fixture"},
              {"topic": "fixture_out"}, False),
    "RABBITMQ_QUEUE": ("rabbitQueue", "rabbitmq", "amqp://broker.example:5672/%2F",
                       {"queue": "fixture_in", "adminUrl": "http://broker.example:15672"}, None, True),
    "RABBITMQ": (None, "rabbitmq", "amqp://broker.example:5672/%2F",
                 None, {"queueType": "classic"}, True),
    "RABBITMQ_STREAM": ("rabbitStream", "rabbitmq", "rabbitmq-stream://broker.example:5552",
                        {"host": "broker.example", "stream": "fixture_in", "consumer": "fixture", "port": 5551, "tls": True,
                         "additionalEndpoints": ["rabbitmq-stream+tls://backup.example:5551"], "superStreamPartitions": 3},
                        {"stream": "fixture_out", "superStreamPartitions": 3}, True),
}
MISSING = {"SOURCE": "MESSAGE_SOURCE_PROVIDER_NOT_INSTALLED", "SINK": "MESSAGE_CONNECTOR_NOT_INSTALLED"}
ROLES = {(product, role) for product, entry in PRODUCTS.items()
         for role, settings in zip(MISSING, entry[3:5]) if settings is not None}

INVALID_TARGET_OPTIONS = {
    "IBM_MQ": ({"replicas": 2}, "IBM_MQ_TARGET_PROFILE_INVALID"),
    "EMQX": ({"autoCreate": True}, "EMQX_INCREMENTAL_PROFILE_REQUIRED"),
    "RABBITMQ_STREAM": ({"replicas": 2}, "RABBIT_STREAM_TARGET_DEDICATED_PROFILE_REQUIRED"),
    "PULSAR": ({"pulsarDedicatedTopic": True}, "PULSAR_DEDICATED_TOPIC_PROFILE_REQUIRED"),
    "ROCKETMQ": ({"rocketmqControllerEndpoints": ["rocketmq://controller.example:9877"] * 2},
                 "ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID"),
    "KAFKA": ({"securityProtocol": None}, "KAFKA_SECURITY_INVALID"),
}

FINGERPRINTS = """
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.DestinationGapNotice;
import io.github.rivomesh.cdc.DestinationReceiptReview;
import io.github.rivomesh.cdc.OfflineTargetAddition;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Function;

class LegacyBrokerFingerprints {
    public static void main(String[] files) throws Exception {
        var definition = Class.forName("io.github.rivomesh.platform.TaskDefinition");
        var create = definition.getDeclaredConstructor(PipelineConfig.class, String.class);
        var destinations = definition.getDeclaredMethod("destinations", String.class);
        create.setAccessible(true);
        destinations.setAccessible(true);
        var claims = Class.forName("io.github.rivomesh.platform.TaskResourceClaims");
        var plan = claims.getDeclaredMethod("ratisPlan", definition, Function.class);
        plan.setAccessible(true);
        Function<String, String> hash = Codec::sha256;
        for (String file : files) {
            try {
                var task = PipelineConfig.load(Path.of(file));
                var view = create.newInstance(task, "");
                var resources = Codec.encode(List.of(destinations.invoke(view, (String) null),
                        destinations.invoke(view, "fixture-generation"), plan.invoke(null, view, hash),
                        task.targets.stream().map(target -> List.of(DestinationReceiptReview.supports(target),
                                DestinationGapNotice.supports(target), OfflineTargetAddition.supportsOwnerApply(target))).toList()));
                System.out.println(task.fingerprint() + "\\t" + resources);
            } catch (IllegalArgumentException missing) {
                System.out.println(missing.getMessage());
            }
        }
    }
}
"""

WIRE_COMPATIBILITY = """
import io.github.rivomesh.cdc.Codec;

class LegacyMessageWire {
    public static void main(String[] args) throws Exception {
        for (int i = 0; i < args.length; i += 2) {
            var type = Class.forName(args[i]);
            var decoded = Codec.JSON.readValue(args[i + 1], type);
            System.out.println(Codec.encode(decoded));
        }
    }
}
"""


def audit_runtime():
    tokens = re.compile(r"kafka|pulsar|rocketmq|rabbit|activemq|artemis|ibm[_ -]?mq|emqx|nats|redis[_ -]?streams"
                        r"|super[_ -]?stream|queueType",
                        re.IGNORECASE)
    hits = [str(path.relative_to(ROOT)) for path in sorted((ROOT / "runtime/src").rglob("*"))
            if path.is_file() and path.suffix.lower() in {".java", ".js", ".json", ".html", ".xml", ".yaml", ".yml",
                                                       ".properties", ".svg", ".txt", ".md", ""}
            and (tokens.search(path.name) or tokens.search(path.read_text(encoding="utf-8", errors="replace")))]
    assert not hits, "Message product references in runtime/src: " + ", ".join(hits)


def legacy_wire(java, classpath, source):
    platform = "io.github.rivomesh.platform."
    commands = ["NOTICE_PLAN", "NOTICE_APPROVAL", "NOTICE_PREFLIGHT", "NOTICE_DISPATCH", "CATALOG_PROBE", "PHYSICAL_RECEIPT"]
    request = {"kind": "KAFKA_NOTICE_DISPATCH", "taskId": "fixture", "kafkaSkipReason": "Fixture reason",
               "kafkaNoticePredecessor": {}}
    observation = {"target": "fixture", "status": "PRECEDING_KAFKA_RECEIPTS_VERIFIED",
                   "observedAt": "2026-12-08T00:00:00Z", "epoch": "1", "errorGeneration": "1",
                   "acknowledgedSequence": "1", "failedSequence": "2", "observedTopicIdentitySha256": "a" * 64,
                   "nativeReceipts": [{"namespace": "orders", "offset": "1", "payloadSha256": "b" * 64}]}
    cases = [(platform + "TaskRequest", request | {"kind": "KAFKA_" + command}) for command in commands]
    cases.extend([
        (platform + "DurableCommands$Stored", {"request": request, "kafkaReview": observation}),
        (platform + "RatisTaskCommands$Command", {"action": request["kind"], "kafkaReview": observation,
                                                 "kafkaConfigurationVersion": "fixture-version"}),
        (platform + "TaskService$Operation", {"action": "REVIEW_KAFKA_RECEIPTS", "kafkaReview": observation,
                                             "createdAt": "2026-12-08T00:00:00Z"}),
        (platform + "PlatformConfig", {"kafkaPhysicalOwnershipEvidence": True, "kafkaNoticeWriters": [],
                                       "cluster": {"ratis": {"fixedKafkaRoutes": True}}}),
        ("io.github.rivomesh.PipelineConfig", {"kafkaHistoryFromFirstSend": True}),
        ("io.github.rivomesh.PipelineConfig$Messaging", {"kafkaAppend": True, "rabbitReceiptStream": True,
                                                        "rabbitOfflineOrigin": "fixture-origin", "pulsarDedicatedTopic": True,
                                                        "rabbitOfflineOwnerNode": "node-a", "rocketmqControllerEndpoints": ["host:9877"]}),
        ("io.github.rivomesh.recovery.SkipPlan", {"messageSkip": True, "kafkaTerminal": True}),
    ])
    arguments = [value for name, document in cases for value in (name, json.dumps(document))]
    result = subprocess.check_output([java, "-cp", classpath, source, *arguments], cwd=ROOT, text=True, timeout=45)
    wire = []
    for (name, _), line in zip(cases, result.splitlines(), strict=True):
        if name == platform + "PlatformConfig":
            config = json.loads(line)
            # The retired model integration is outside the persisted broker protocol.
            config.pop("workspaceAdvice", None)
            line = json.dumps(config, separators=(",", ":"))
        elif name == "io.github.rivomesh.PipelineConfig$Messaging":
            line = json.loads(line)
        wire.append(line)
    return wire


def fixtures(directory):
    files = []
    missing = []
    validation = {}
    login = {"username": "fixture", "password": "test-only"}
    for product, (options_group, namespace, endpoint, source_options, target_options, authenticated) in PRODUCTS.items():
        broker_login = login if authenticated else {}
        base = {"formatVersion": 1, "journal": {"mode": "LOCAL", "path": str(directory / "journal")},
                "nodeId": "fixture"}
        source_config = ({"url": endpoint} if options_group not in ("kafka", "rabbitStream") else {}) | (source_options or {})
        source = {"type": product, "clusterId": "fixture", **broker_login, options_group: source_config}
        jdbc = {"id": "postgres", "product": "POSTGRESQL", "url": "jdbc:postgresql://db.example:5432/fixture",
                "syncMode": "INCREMENTAL_ONLY", "metadataSchema": "rm_receipts", **login, "mappings": {namespace: "landing"}}
        incoming = base | {"pipelineId": f"{product.lower()}-incoming", "databases": [namespace],
                           "source": source, "targets": [jdbc]}
        mysql = {"type": "MYSQL", "clusterId": "fixture", "host": "db.example", "serverId": 21991, **login}
        broker = {"id": "broker", "product": product, "url": endpoint, "syncMode": "INCREMENTAL_ONLY",
                  "messaging": {"autoCreate": False, **(target_options or {})}, "mappings": {"fixture": "out"}, **broker_login}
        outgoing = base | {"pipelineId": f"{product.lower()}-outgoing", "databases": ["fixture"],
                           "source": mysql, "targets": [broker]}
        variants = [(incoming, "SOURCE"), (outgoing, "SINK")]
        if product == "PULSAR":
            dedicated = broker | {"messaging": broker["messaging"] | {"autoCreate": True, "pulsarDedicatedTopic": True}}
            variants.append((outgoing | {"pipelineId": "pulsar-dedicated", "targets": [dedicated]}, "SINK"))
        if product == "KAFKA":
            fixed = broker | login | {"messaging": broker["messaging"] | {
                "kafkaAppend": True, "securityProtocol": "SASL_SSL", "saslMechanism": "SCRAM-SHA-256",
                "physicalTopic": {"clusterSha256": "a" * 64, "topicId": "AAAAAAAAAAAAAAAAAAAAAQ"}
            }}
            variants.append((outgoing | {
                "pipelineId": "kafka-fixed-append", "targets": [fixed],
                "journal": {"mode": "EXTERNAL", "url": "jdbc:postgresql://journal/test", "username": "fixture"}
            }, "SINK"))
        if product == "RABBITMQ":
            prepared = broker | {"url": "amqp://127.0.0.1:5672/rivo.offline." + "a" * 32,
                                 "messaging": broker["messaging"] | {
                                     "rabbitReceiptStream": True, "adminUrl": "http://127.0.0.1:15672",
                                     "rabbitOfflineOrigin": "b" * 64, "rabbitOfflineOwnerNode": "owner-a"
                                 }}
            variants.append((outgoing | {"pipelineId": "rabbit-prepared", "targets": [prepared]}, "SINK"))
        if product in INVALID_TARGET_OPTIONS:
            options, code = INVALID_TARGET_OPTIONS[product]
            invalid = broker | {"messaging": broker["messaging"] | options}
            name = product.lower() + "-invalid"
            variants.append((outgoing | {"pipelineId": name, "targets": [invalid]}, "SINK"))
            validation[name + ".json"] = code
        for task, role in variants:
            if (product, role) not in ROLES:
                continue
            file = directory / (task["pipelineId"] + ".json")
            file.write_text(json.dumps(task))
            files.append(file)
            missing.append(MISSING[role])
    return files, missing, validation


def capabilities(java, classpath, directory, installed):
    directory.mkdir()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    config = directory / "platform.json"
    config.write_text(json.dumps({
        "bind": "127.0.0.1", "port": port, "autoStart": False,
        "authToken": "${RM_CSV_FIXTURE_TOKEN}", "dataDirectory": str(directory / "data"),
        "tasksDirectory": str(directory / "tasks"),
    }))
    with controller(java, classpath, config, os.environ, "controller", directory, secrets.token_hex(24), port) as request:
        rows = [row for row in request("/api/capabilities") if row["id"] in PRODUCTS]
        connections = [row for row in request("/api/connection-products") if row["id"] in PRODUCTS]
        recovery = {
            "kafka-notice-plan": "KAFKA_NOTICE_REQUEST_INVALID",
            "kafka-notice-approvals": "KAFKA_NOTICE_APPROVAL_REQUEST_INVALID",
            "kafka-notice-approvals/fixture_approval/preflight": "KAFKA_NOTICE_PREFLIGHT_REQUEST_INVALID",
            "kafka-notice-approvals/fixture_approval/dispatch": "KAFKA_NOTICE_DISPATCH_REQUEST_INVALID",
            "kafka-physical-receipt": "KAFKA_PHYSICAL_RECEIPT_REQUEST_INVALID",
        }
        for path, code in recovery.items():
            assert request("/api/tasks/fixture/" + path, {}, expected=400)["code"] == code, path
        logos = {}
        for resource in ("kafka.png", "pulsar.png", "rabbitmq.svg", "rocketmq.png", "artemis.png",
                         "activemq-classic.png", "emqx.png", "ibm-mq.png"):
            with urlopen(f"http://127.0.0.1:{port}/brand/connections/{resource}", timeout=15) as image:
                assert image.headers.get_content_type() == ("image/svg+xml" if resource.endswith(".svg") else "image/png")
                logos[resource] = hashlib.sha256(image.read()).hexdigest()
        assert request("/brand/connections/fixture-missing.png", expected=404)["code"] == "NOT_FOUND"
    assert {(row["id"], row["role"]) for row in rows} == ROLES
    if installed:
        assert all(row["status"] in ("VERIFIED", "AVAILABLE") and not row.get("providerProblem") for row in rows), rows
    else:
        assert all(row["status"] == "PLANNED" and row.get("providerProblem") == MISSING[row["role"]] for row in rows), rows
    return rows, connections, logos


def main():
    audit_runtime()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", default="java")
    parser.add_argument("--core", type=Path, required=True)
    parser.add_argument("--bundled", type=Path, required=True)
    parser.add_argument("--previous", type=Path, required=True)
    parser.add_argument("--postgres", type=Path, required=True)
    parser.add_argument("--module", type=Path, action="append", required=True,
                        help="Product or runtime SDK JAR, including Paho MQTT 5 for EMQX")
    args = parser.parse_args()

    core = args.core.resolve(strict=True)
    original_digest = hashlib.sha256(core.read_bytes()).digest()
    publication = "io/github/rivomesh/cdc/KafkaNoticePublication.class"
    with ZipFile(args.bundled) as jar:
        assert publication in jar.namelist(), "The bundled distribution lacks the Kafka notice publisher"
    with ZipFile(core) as jar:
        assert publication not in jar.namelist(), "The Kafka notice publisher must ship only with its product"
        assert not any(name.startswith(("io/github/rivomesh/cdc/Emqx", "io/github/rivomesh/cdc/IbmMq",
                                       "io/github/rivomesh/transport/ibmmq/", "org/eclipse/paho/",
                                       "io/github/rivomesh/transport/artemis/", "io/github/rivomesh/transport/classic/",
                                       "io/github/rivomesh/transport/pulsar/", "io/github/rivomesh/transport/rocketmq/",
                                       "io/github/rivomesh/transport/rabbitstream/", "io/github/rivomesh/kafka/notice/",
                                       "org/apache/kafka/", "com/rabbitmq/client/"))
                       for name in jar.namelist())

    with tempfile.TemporaryDirectory(prefix="rivomesh-broker-provider-") as temporary:
        directory = Path(temporary)
        source = directory / "LegacyBrokerFingerprints.java"
        source.write_text(FINGERPRINTS)
        configs, missing, validation = fixtures(directory)
        installed = os.pathsep.join(str(module.resolve(strict=True)) for module in (core, args.postgres, *args.module))
        absent = os.pathsep.join(str(module.resolve(strict=True)) for module in (core, args.postgres))
        bundled = str(args.bundled.resolve(strict=True))
        previous = str(args.previous.resolve(strict=True))
        wire = directory / "LegacyMessageWire.java"
        wire.write_text(WIRE_COMPATIBILITY)
        assert legacy_wire(args.java, bundled, wire) == legacy_wire(args.java, previous, wire)
        assert legacy_wire(args.java, absent, wire) == legacy_wire(args.java, bundled, wire)

        def fingerprints(classpath):
            return subprocess.check_output([args.java, "-cp", classpath, source, *configs],
                                           cwd=ROOT, text=True, timeout=45).splitlines()

        fixture = ROOT / "tests/messaging/SavedMessageConnections.java"
        classes = directory / "registry-fixture"
        classes.mkdir()
        javac = Path(args.java).with_name("javac")
        subprocess.run([javac, "--release", "21", "-cp", previous, "-d", classes, fixture],
                       cwd=ROOT, check=True, timeout=45)

        def saved_connections(classpath, mode, path):
            result = subprocess.check_output(
                [args.java, "-cp", f"{classes}{os.pathsep}{classpath}",
                 "io.github.rivomesh.platform.SavedMessageConnections", mode, path],
                cwd=ROOT, text=True, timeout=45)
            return json.loads(result)

        old_registry = directory / "saved-by-previous"
        expected_connections = saved_connections(previous, "write", old_registry)
        for name, classpath in (("bundled", bundled), ("installed", installed)):
            assert saved_connections(classpath, "read", old_registry) == expected_connections, name
            updated_registry = directory / f"saved-by-{name}"
            assert saved_connections(classpath, "write", updated_registry) == expected_connections, name
            assert saved_connections(previous, "read", updated_registry) == expected_connections, name

        expected = fingerprints(previous)
        assert len(expected) == len(configs), expected
        for path, value in zip(configs, expected):
            fingerprint, _, resources = value.partition("\t")
            if path.name in validation:
                assert value == validation[path.name], (path.name, value)
            else:
                assert len(fingerprint) == 64 and len(json.loads(resources)) == 4, (path.name, value)
        for classpath in (bundled, installed):
            actual = fingerprints(classpath)
            assert actual == expected, [(file.name, before, after) for file, before, after
                                        in zip(configs, expected, actual) if before != after]
        assert fingerprints(absent) == missing
        absent_logos = capabilities(args.java, absent, directory / "absent", False)[2]
        installed_catalog = capabilities(args.java, installed, directory / "installed", True)
        assert installed_catalog == capabilities(args.java, bundled, directory / "bundled", True) == capabilities(
            args.java, previous, directory / "previous", True)
        assert installed_catalog[2] == absent_logos

    assert hashlib.sha256(core.read_bytes()).digest() == original_digest
    print(f"BROKER_V1_MODULES_ISOLATED: {len(configs) - len(validation)} fingerprints, {len(validation)} validation codes, "
          f"{len(expected_connections)} saved connections readable in both directions, matching consumer resources, "
          "reservation claims, recovery eligibility, V1 wire records, product-free runtime sources, five legacy routes, "
          "eight same-origin logos and missing-provider codes")


if __name__ == "__main__":
    main()
