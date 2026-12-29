"""Fault a Ratis majority while a real MySQL to PostgreSQL task uses a local journal."""
import argparse
import base64
from contextlib import contextmanager
import datetime
import hashlib
import json
import math
import os
import pty
import re
import select
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import threading
import time
import uuid

from ratis_fixture_tls import certificates


class DockerCommandTimeout(RuntimeError):
    pass


class SoakRecoveryTimeout(RuntimeError):
    def __init__(self, failure, expected):
        super().__init__(str(failure))
        self.expected = expected


def docker(*args, stdin=None, timeout=30):
    try:
        result = subprocess.run(("docker", *args), text=True, input=stdin, capture_output=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        raise DockerCommandTimeout(f"Docker command exceeded {timeout} seconds") from None
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip()[:500] or "Docker command failed")
    return result.stdout.strip()

def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def until(check, label, seconds=60):
    end = time.monotonic() + seconds
    last_error = None
    while time.monotonic() < end:
        try:
            if check():
                print("PASS", label, flush=True)
                return
        except RuntimeError as error:
            last_error = error
        time.sleep(0.4)
    raise RuntimeError("Timed out waiting for " + label) from last_error

tag = "rivomesh-ratis-native-" + uuid.uuid4().hex[:8]
names = {"mysql": tag + "-mysql", "pg": tag + "-pg", "runtime": tag + "-runtime"}
root = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--artifact", type=Path, default=root / "runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar")
parser.add_argument("--runtime-image", default="rivomesh:dev-latest")
profile = parser.add_mutually_exclusive_group()
profile.add_argument("--handoff", action="store_true",
                     help="Transfer an expired writer through the external journal and SQL target fences")
parser.add_argument("--handoff-journal-provider", type=Path, help="Use the independent fixture journal JAR for --handoff")
parser.add_argument("--handoff-journal-replacement", type=Path, help="Replace the fixture journal JAR on recipient restart")
parser.add_argument("--handoff-postgresql-provider", type=Path, help="Load PostgreSQL targets into an external core for --handoff")
profile.add_argument("--routed", action="store_true",
                     help="Submit a durable STOP through another entry while the task owner is offline")
profile.add_argument("--data-archives", action="store_true",
                     help="Verify an isolated data replica majority restores the same native journal")
profile.add_argument("--data-durability", action="store_true",
                     help="Verify periodic replication and synchronous durability before target delivery")
profile.add_argument("--data-failover", action="store_true", help="Verify automatic writer and original-position recovery on an independent volume")
profile.add_argument("--offline-task-backup", action="store_true", help="Recover encrypted replicated task configuration from a surviving control majority")
profile.add_argument("--managed-auto-failover", action="store_true", help="Move a managed replicated task to another Controller automatically")
profile.add_argument("--managed-data-restore", action="store_true", help="Restore a managed replicated journal after losing the local copy")
profile.add_argument("--workspace-baseline", type=Path, help="Roll three live voters forward and back with a real CDC checkpoint")
profile.add_argument("--execution-policy", action="store_true", help="Pause one node and stop the entire cluster from other voting nodes")
profile.add_argument("--journal-migration", action="store_true", help="Migrate a stopped task journal and rename a PostgreSQL route through another Ratis node")
profile.add_argument("--partition-route-cutover", action="store_true",
                     help="Relocate a native PostgreSQL hash parent through Ratis while retaining the partition layout")
profile.add_argument("--partition-leaf-batch-cutover", action="store_true",
                     help="Relocate native PostgreSQL hash leaves through one Ratis cutover")
profile.add_argument("--partition-parent-rename", action="store_true",
                     help="Rename a PostgreSQL hash parent and derived leaves through a Ratis owner restart")
profile.add_argument("--control-topology", type=int, choices=range(1, 6),
                     help="Run native CDC and exercise quorum at the selected voter count")
profile.add_argument("--soak-seconds", type=int, default=0,
                     help="Continuously inject control faults and verify MySQL to PostgreSQL recovery")
profile.add_argument("--node-settings", action="store_true", help="Review and apply settings from another voter")
profile.add_argument("--task-lifecycle", action="store_true", help="Verify archive, resume and delete against real target receipts")
profile.add_argument("--catalog-structure", action="store_true", help="Read live task catalogs through another voting node")
profile.add_argument("--capacity-report", type=Path, help="Measure a steady-state MySQL to PostgreSQL capacity sample")
parser.add_argument("--soak-report", type=Path, help="Append one JSON result per completed fault cycle")
parser.add_argument("--retain-failed-journal", action="store_true", help="Save a private H2 backup of the synthetic fixture on soak failure")
parser.add_argument("--runtime-memory", default="1g", help="Docker memory limit per fixture runtime")
parser.add_argument("--runtime-processors", type=int, default=0, help="View of CPUs per test Controller JVM")
parser.add_argument("--controller-heap", type=int, default=180, help="Controller heap in MiB")
parser.add_argument("--worker-heap", type=int, default=128, help="Worker heap in MiB")
parser.add_argument("--verify-assignment-metrics", action="store_true",
                    help="Verify retained task and subscription metrics after managed automatic failover")
parser.add_argument("--with-managed-ca", action="store_true",
                    help="Use a pinned PostgreSQL CA during managed automatic failover")
parser.add_argument("--isolated-controllers", action="store_true",
                    help="Put each Controller and data peer in a separate TLS-enabled container and simulate whole-node loss")
profile.add_argument("--jdbc-provider", type=Path,
                    help="Roll the standalone PostgreSQL Text provider under a three-voter control plane")
args = parser.parse_args()
native_partition_cutover = args.partition_route_cutover or args.partition_leaf_batch_cutover or args.partition_parent_rename
routed_route_cutover = args.journal_migration or native_partition_cutover
if args.soak_seconds < 0 or bool(args.soak_seconds) != bool(args.soak_report):
    parser.error("--soak-seconds must be positive and requires --soak-report")
if args.retain_failed_journal and not args.soak_report:
    parser.error("--retain-failed-journal requires --soak-report")
if args.verify_assignment_metrics and not args.managed_auto_failover:
    parser.error("--verify-assignment-metrics requires --managed-auto-failover")
if args.with_managed_ca and not args.managed_auto_failover:
    parser.error("--with-managed-ca requires --managed-auto-failover")
if args.isolated_controllers and not args.managed_auto_failover:
    parser.error("--isolated-controllers requires --managed-auto-failover")
if args.runtime_processors < 0 or args.runtime_processors > 32:
    parser.error("--runtime-processors must be in 0..32")
if not 128 <= args.controller_heap <= 2048 or not 64 <= args.worker_heap <= 2048:
    parser.error("Controller heap must be 128..2048 MiB and Worker heap must be 64..2048 MiB")
if not args.handoff and (args.handoff_journal_provider or args.handoff_journal_replacement
                         or args.handoff_postgresql_provider):
    parser.error("handoff provider options require --handoff")
if args.handoff_journal_replacement and not args.handoff_journal_provider:
    parser.error("the replacement requires --handoff-journal-provider")
jar = args.artifact.resolve(strict=True)
baseline = args.workspace_baseline.resolve(strict=True) if args.workspace_baseline else None
if baseline and (baseline == jar or args.jdbc_provider):
    parser.error("workspace rolling checks require distinct self-contained artifacts")
provider = args.jdbc_provider.resolve(strict=True) if args.jdbc_provider else None
handoff_journal = args.handoff_journal_provider.resolve(strict=True) if args.handoff_journal_provider else None
handoff_replacement = (args.handoff_journal_replacement.resolve(strict=True)
                       if args.handoff_journal_replacement else None)
handoff_postgresql = (args.handoff_postgresql_provider.resolve(strict=True)
                      if args.handoff_postgresql_provider else None)
handoff_product = "RIVOMESH_EXTERNAL_JOURNAL" if handoff_journal else "POSTGRESQL"
handoff_endpoint = "jdbc:fixture-journal://" if handoff_journal else "jdbc:postgresql://"
provider_nodes = {"a", "c"} if provider else set()
image = args.runtime_image
state_volume = tag + "-state"
restored_volume = tag + "-restored-state"
token = secrets.token_hex(24)
password = secrets.token_hex(18)
peers = {"a": 19311, "b": 19312}
ports = {"a":19301, "b":19302}
if args.handoff or args.managed_auto_failover or provider or args.offline_task_backup or routed_route_cutover or args.workspace_baseline or args.execution_policy or args.routed or args.soak_seconds or args.task_lifecycle or args.catalog_structure or args.data_archives or args.node_settings or args.capacity_report:
    peers["c"] = 19313
    ports["c"] = 19303
if args.control_topology:
    members = "abcde"[:args.control_topology]
    peers = {member: 19311 + index for index, member in enumerate(members)}
    ports = {member: 19301 + index for index, member in enumerate(members)}
if args.managed_data_restore:
    peers, ports = {"a": 19311}, {"a": 19301}
if args.isolated_controllers:
    names.pop("runtime")
    names.update({node: f"{tag}-{node}" for node in peers})
if args.handoff:
    names["pg2"] = tag + "-pg2"
command_key = base64.b64encode(secrets.token_bytes(32)).decode("ascii")
archive_key = base64.b64encode(secrets.token_bytes(32)).decode("ascii") if args.managed_data_restore or args.managed_auto_failover or args.offline_task_backup else None
assignments = {node: str(uuid.uuid4()) for node in ("a", "b")}

def runtime_container(node=None):
    return names[node] if args.isolated_controllers else names["runtime"]


def psql(statement, database="test", node="pg"):
    return docker("exec", names[node], "psql", "-U", "postgres", "-d", database,
                  "-At", "-v", "ON_ERROR_STOP=1", "-c", statement)

def mysql(statement, timeout=30):
    return docker("exec", "-e", "MYSQL_PWD="+password, names["mysql"], "mysql", "-h127.0.0.1",
                  "-uroot", "-Nse", statement, timeout=timeout)

def api(node, path, authorized=False, body=None, request=None, accept_error=False, method="POST", timeout=25,
        transport_timeout=None):
    headers = ["-H", "Authorization: Bearer " + token] if authorized else []
    if body is not None:
        headers += ["-X", method, "-H", "Content-Type: application/json", "-H", "X-Request-ID: " + request,
                    "--data-binary", json.dumps(body)]
    limits = {} if transport_timeout is None else {"timeout": transport_timeout}
    return docker("exec", runtime_container(node), "curl", "-sS" if accept_error else "-fsS", "--max-time", str(timeout),
                  *headers, f"http://127.0.0.1:{ports[node]}/{path}", **limits)


def soak_control(node, endpoint, expected, record, cycle, phase, body=None, request=None):
    budget = 30
    started = time.monotonic()
    expires = started + budget
    transient = {"CONTROL_STORE_UNAVAILABLE", "OWNER_QUERY_UNAVAILABLE", "OWNER_QUERY_CAPACITY", "OWNER_QUERY_TIMEOUT"}
    attempt = 0
    last_transient = None
    last_application = None
    last_transport = None

    def fail(code):
        record({"kind": "failure", "cycle": cycle, "phase": phase, "node": node, "endpoint": endpoint,
                "requestId": request, "code": code, "lastTransientCode": last_transient,
                "lastApplicationCode": last_application, "lastTransportCode": last_transport,
                "attempts": attempt, "budgetMillis": budget * 1000,
                "elapsedMillis": round((time.monotonic() - started) * 1000, 2)})
        raise RuntimeError(f"Cycle {cycle} {phase} on {node} failed: {code}") from None

    while True:
        remaining = expires - time.monotonic()
        if remaining <= 0:
            fail("CONTROL_REQUEST_DEADLINE_EXCEEDED")
        attempt += 1
        try:
            response = json.loads(api(node, endpoint, True, body, request, accept_error=True,
                                      timeout=max(0.001, min(10, remaining)), transport_timeout=remaining))
        except DockerCommandTimeout:
            last_transport = "DOCKER_COMMAND_TIMEOUT"
            fail("CONTROL_REQUEST_DEADLINE_EXCEEDED" if time.monotonic() >= expires else "CONTROL_TRANSPORT_TIMEOUT")
        except RuntimeError as failure:
            if not str(failure).startswith("curl: (28)"):
                last_transport = "CONTROL_TRANSPORT_FAILED"
                fail(last_transport)
            last_transport = code = "HTTP_RESPONSE_TIMEOUT"
        except ValueError:
            fail("CONTROL_RESPONSE_INVALID")
        else:
            if not isinstance(response, dict):
                fail("CONTROL_RESPONSE_INVALID")
            if expected in response:
                if time.monotonic() >= expires:
                    fail("CONTROL_REQUEST_DEADLINE_EXCEEDED")
                return response
            code = response.get("code")
            if not isinstance(code, str) or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", code):
                fail("CONTROL_RESPONSE_INVALID")
            last_application = code
            if code not in transient:
                fail(code)
        last_transient = code
        record({"kind": "transient", "node": node, "endpoint": endpoint, "code": code,
                "requestId": request, "cycle": cycle, "phase": phase, "attempt": attempt})
        # An ambiguous mutation may already be committed. Retain both the request ID and body on every attempt.
        remaining = expires - time.monotonic()
        if remaining > 0:
            time.sleep(min(0.4, remaining))


def handoff_launch(journal=True, replacement=False):
    classpath = ["/candidate.jar"]
    if handoff_postgresql:
        classpath.append("/postgresql.jar")
    if journal and handoff_journal:
        classpath.append("/journal-replacement.jar" if replacement and handoff_replacement else "/journal.jar")
    return ("-cp", ":".join(classpath), "io.github.rivomesh.Main") if len(classpath) > 1 else ("-jar", classpath[0])


def start(node, configuration=None, replacement_journal=False, *, candidate=False):
    log_level = "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn " if args.soak_seconds else ""
    processors = f"-XX:ActiveProcessorCount={args.runtime_processors} " if args.runtime_processors else ""
    launch = "-cp /candidate.jar:/provider.jar io.github.rivomesh.Main" if node in provider_nodes else "-jar /candidate.jar"
    if baseline and not candidate:
        launch = "-jar /baseline.jar"
    if args.handoff:
        launch = " ".join(handoff_launch(replacement=replacement_journal))
    docker("exec", "-d", runtime_container(node), "bash", "-c",
           f'echo $$ >/tmp/{node}.pid && exec java -Xmx{args.controller_heap}m {processors}{log_level}{launch} serve "$1" >/tmp/{node}.log 2>&1',
           "start-controller", configuration or f"/fixture/{node}.json")


def start_runtime(config, volume=None, restored=False, seed_tasks=True):
    state = ["--mount", f"type=volume,source={volume},target=/tmp/state"] if volume else []
    credentials = ["-e", "RATIS_FIXTURE_PASSWORD="+password] if args.routed and not restored else []
    if archive_key:
        credentials += ["-e", "RATIS_ARCHIVE_KEY="+archive_key]
    plugin_mount = ["--mount", f"type=bind,source={baseline},target=/baseline.jar,readonly"] if baseline else []
    for module, mounted_path in ((provider, "/provider.jar"), (handoff_journal, "/journal.jar"),
                                 (handoff_replacement, "/journal-replacement.jar"),
                                 (handoff_postgresql, "/postgresql.jar")):
        if module:
            plugin_mount += ["--mount", f"type=bind,source={module},target={mounted_path},readonly"]
    for node in peers if args.isolated_controllers else (None,):
        network_alias = ["--network-alias", f"mesh-{node}"] if node else []
        fixture = config / node if node else config
        docker("run", "-d", "--name", runtime_container(node), "--network", tag, *network_alias,
               "--memory", args.runtime_memory, "--no-healthcheck", "-e", "RIVOMESH_TEST_TOKEN="+token,
               *credentials, *state, "--mount", f"type=bind,source={jar},target=/candidate.jar,readonly",
               *plugin_mount, "--mount", f"type=bind,source={fixture},target=/fixture,readonly",
               "--entrypoint", "sleep", image, "infinity")
    if seed_tasks:
        docker("exec", names["runtime"], "bash", "-c",
               "umask 077; for n in a b; do mkdir -p /tmp/tasks/$n; cp /fixture/orders-$n.yaml /tmp/tasks/$n/orders.yaml; done")

WORKER_PID_SCRIPT = """for process in /proc/[0-9]*; do
                    [[ -r "$process/cmdline" ]] || continue
                    IFS= read -r -d '' exe < "$process/cmdline" 2>/dev/null || continue
                    [[ "${exe##*/}" == java ]] || continue
                    cmd=$(tr '\\0' ' ' < "$process/cmdline" 2>/dev/null) || continue
                    [[ ( "$cmd" == *"/tmp/state/$1/worker-configs/$2.yml"* ||
                         "$cmd" == *"/tmp/state/$1/config-versions/$2/"*".yml"* ) &&
                       ( "$cmd" == *" run "* || "$cmd" == *" ratis-data-run "* || "$cmd" == *" ratis-data-supervise "* ) ]] && basename "$process"
                  done
                  exit 0"""


def worker_pid(node="a", task="orders"):
    return docker("exec", runtime_container(node), "bash", "-c", WORKER_PID_SCRIPT, "worker-pid", node, task)


def start_task(node, request):
    path = "api/tasks/orders"
    task = json.loads(api(node, path, True))
    api(node, path + "/actions", True, {"action": "START", "expectedRevision": task["revision"]}, request)


def require_duplicate_start_refused(request, node="b"):
    start_task(node, request)
    until(lambda: any(op["id"] == request and op["status"] == "FAILED" and
                      op["code"] == "RATIS_TASK_OWNER_MISMATCH"
                      for op in json.loads(api(node, "api/tasks/orders", True))["operations"]),
          f"Ratis refuses duplicate START on node {node}")
    require(not worker_pid(node), "The non-owner launched a CDC Worker")


def rows(node="pg"):
    return psql("SELECT string_agg(id::text || ':' || note, ',' ORDER BY id) FROM replica.items", node=node)

def checkpoint(node="pg"):
    raw = psql("SELECT generation, epoch, stream_seq FROM sync_meta.rm_sink_job "
               f"WHERE pipeline_id='orders' AND subscription_id='{node}'", node=node)
    generation, epoch, sequence = raw.split("|")
    return generation, int(epoch), int(sequence)


def kill_process(pid, node=None):
    docker("exec", runtime_container(node), "bash", "-c", 'kill -KILL "$1"', "kill-fixture", pid)


def stop_fixture_process(process):
    node = process.removeprefix("data-")
    kill_process(docker("exec", runtime_container(node), "cat", f"/tmp/{process}.pid"), node)


def verify_workspace_rolling():
    for node in peers:
        until(lambda: "UP" in api(node, "readyz"), f"baseline {node} ready")
    mysql("INSERT INTO sales.items VALUES(2,'before')")
    expected = "1:snapshot,2:before"
    until(lambda: rows() == expected, "baseline increment")
    prior = checkpoint()
    for row_id, candidate in enumerate((True, False), 3):
        for node in "cba":
            docker("exec", runtime_container(node), "bash", "-ec",
                   'pid=$(cat /tmp/"$1".pid); kill -TERM "$pid"; '
                   'for i in {1..100}; do kill -0 "$pid" 2>/dev/null || exit 0; sleep .2; done; exit 1',
                   "stop-controller", node)
            start(node, candidate=candidate)
            until(lambda: "UP" in api(node, "readyz"), f"rejoined {node} candidate={candidate}", seconds=90)
            current = checkpoint()
            require(current[0] == prior[0] and current[2] == prior[2] and rows() == expected,
                    "generation, receipt sequence or target rows changed during restart")
        mysql(f"INSERT INTO sales.items VALUES({row_id},'after')")
        expected += f",{row_id}:after"
        until(lambda: rows() == expected, f"increment after candidate={candidate}", seconds=120)
        current = checkpoint()
        require(current[0] == prior[0] and current[1] > prior[1] and current[2] == prior[2]+1,
                "expected one transaction on the same generation and a new owner epoch")
        prior = current
    print("PASS rolling upgrade and rollback preserved live CDC checkpoint", flush=True)


def verify_execution_policy():
    path = "api/cluster/execution"

    def policy(node):
        return json.loads(api(node, path, True))

    def change(origin, action, request, node=None):
        body = {"action":action, "expectedRevision":policy(origin)["revision"]}
        if node:
            body["nodeId"] = node
        receipt = json.loads(api(origin, path, True, body, request))
        require(receipt["status"] == "COMMITTED", "Execution policy was not committed")
        return body, receipt

    def count(schema):
        return psql(f"SELECT count(*) FROM {schema}.items")

    def observed(origin, node, hold):
        page = json.loads(api(origin,"api/nodes",True))
        return any(item["id"] == node and item["state"] == "HEALTHY"
                   and item["executionHold"] == hold and item["executionQuiescent"]
                   for item in page["nodes"])

    until(lambda: count("peer_replica") == "1" and bool(worker_pid("b","orders_peer"))
          and "UP" in api("c","readyz"), "two independent Workers and all voters are ready")
    node_c = next(item for item in json.loads(api("a", "api/nodes", True))["nodes"] if item["id"] == "c")
    require(node_c["role"] == "CONTROLLER" and node_c["runningCapacity"] == 0 and not node_c["tasks"],
            "The voter-only controller can execute tasks")
    prior = checkpoint()
    body, receipt = change("c", "PAUSE_NODE", "pause_node_a", "a")
    require(json.loads(api("b", path, True, body, "pause_node_a")) == receipt,
            "Other voter returned a different receipt for the same pause")
    wait_code = "NODE_EXECUTION_PAUSED"
    until(lambda: observed("b", "a", wait_code) and not worker_pid(), "node A fences its Worker and reports exit")
    mysql("INSERT INTO sales.items VALUES(2,'peer-continues')")
    until(lambda: count("peer_replica") == "2", "node B continues while A is paused")
    require(checkpoint() == prior, "The paused node advanced its target receipt")
    kill_process(docker("exec", names["runtime"], "cat", "/tmp/a.pid"))
    require(policy("c")["pausedNodes"] == ["a"], "One execution node and the voter lost control quorum")
    require("UP" in api("b", "readyz"), "The remaining execution node lost its registration")
    print("PASS one execution node plus the voter-only member retain the committed policy", flush=True)
    start("a")
    until(lambda: observed("c", "a", wait_code) and "UP" in api("a", "readyz"), "restarted A recovers its execution pause")
    require(not worker_pid(), "Restart bypassed a committed pause")
    change("b", "STOP_ALL", "stop_all_nodes")
    until(lambda: observed("c", "a", "CLUSTER_EXECUTION_STOPPED")
          and observed("c", "b", "CLUSTER_EXECUTION_STOPPED") and not worker_pid("b", "orders_peer"),
          "cluster stop fences both active execution nodes")
    mysql("INSERT INTO sales.items VALUES(3,'cluster-held')")
    require(count("peer_replica") == "2" and checkpoint() == prior, "A held worker advanced during cluster stop")
    require("UP" in api("b","readyz"), "Stopping Workers also stopped the control plane")
    peer_task = "api/tasks/orders_peer"
    revision = json.loads(api("b", peer_task, True))["revision"]
    api("c", peer_task + "/actions", True, {"action":"CHECK", "expectedRevision":revision,
                                          "expectedOwnerNodeId":"b"}, "check_held_worker")
    until(lambda: json.loads(api("c", peer_task + "/control-commands/check_held_worker", True))["phase"] == "SUCCEEDED",
          "regular task control remains available while execution is stopped")
    change("c", "RESUME_ALL", "resume_all_nodes")
    until(lambda: count("peer_replica") == "3" and observed("c", "a", wait_code),
          "releasing the cluster stop preserves the node pause")
    change("b", "RESUME_NODE", "resume_node_a", "a")
    until(lambda: count("replica") == "3" and bool(worker_pid()), "node A resumes its retained changes")
    restored = checkpoint()
    require(restored[0] == prior[0] and restored[2] == prior[2] + 2, "Node resumed from a different journal cut")
    audit = json.loads(api("c", "api/cluster/audit?limit=100", True))
    require({event["action"] for event in audit["events"] if event["kind"] == "EXECUTION_POLICY"}
            == {"PAUSE_NODE", "STOP_ALL", "RESUME_ALL", "RESUME_NODE"}, "Cluster audit missed the execution policy operations")


def verify_journal_migration():
    task = "api/tasks/orders"

    def detail(node="c"):
        return json.loads(api(node, task, True))

    def command(action, request, revision, entry="c"):
        return json.loads(api(entry, task + "/actions", True,
                              {"action": action, "expectedRevision": revision, "expectedOwnerNodeId": "a"}, request))

    def receipt(request, node="b"):
        return json.loads(api(node, task + "/control-commands/" + request, True))

    until(lambda: detail().get("ownerNodeId") == "a", "another console resolves the task owner", seconds=90)
    mysql("INSERT INTO sales.items VALUES(2,'before-migration')")
    until(lambda: rows() == "1:snapshot,2:before-migration", "native CDC establishes the original checkpoint")
    original = checkpoint()
    command("STOP", "journal_migration_stop", detail()["revision"])
    until(lambda: receipt("journal_migration_stop")["phase"] == "SUCCEEDED" and not worker_pid()
          and psql("SELECT count(*) FROM managed_log.rm_job WHERE owner IS NOT NULL AND "
                   "lease_until >= extract(epoch from clock_timestamp())*1000") == "0",
          "the stopped owner releases the journal")
    table_oid = psql("SELECT 'managed_log.rm_job'::regclass::oid")
    psql('''DO $$ DECLARE item record; BEGIN
        FOR item IN SELECT c.conname,t.relname FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid
            JOIN pg_namespace n ON n.oid=t.relnamespace WHERE n.nspname='managed_log' AND left(c.conname,3)='rm_' LOOP
            EXECUTE format('ALTER TABLE managed_log.%I RENAME CONSTRAINT %I TO %I',item.relname,item.conname,'rm3_'||substr(item.conname,4));
        END LOOP;
        FOR item IN SELECT c.relname,c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname='managed_log' AND left(c.relname,3)='rm_' AND c.relkind IN ('r','i') LOOP
            EXECUTE format('ALTER %s managed_log.%I RENAME TO %I',CASE item.relkind WHEN 'r' THEN 'TABLE' ELSE 'INDEX' END,
                item.relname,'rm3_'||substr(item.relname,4));
        END LOOP;
    END $$''')
    action = "MIGRATE_POSTGRES_JOURNAL"
    until(lambda: detail().get("journalMigrationAction") == action,
          "the remote console detects the original owner's legacy journal", seconds=90)
    revision = detail()["revision"]
    process = docker("exec", names["runtime"], "cat", "/tmp/a.pid")
    docker("exec", names["runtime"], "bash", "-c", 'kill -STOP "$1"', "pause-journal-owner", process)
    request = "postgres_journal_migration"
    queued = command(action, request, revision, "b")
    require(queued["phase"] == "QUEUED" and receipt(request, "c") == queued,
            "Migration was not durably routed while the owner was suspended")
    kill_process(process)
    start("a")
    until(lambda: receipt(request)["phase"] == "SUCCEEDED", "the restarted owner completes the routed migration", seconds=150)
    result = receipt(request)
    require(result["code"] == "POSTGRES_JOURNAL_MIGRATION_APPLIED" and command(action, request, revision) == result,
            "Migration replay on a different console did not return the completed receipt")
    require(psql("SELECT 'managed_log.rm_job'::regclass::oid") == table_oid and checkpoint() == original,
            "Migration replaced the original journal or changed its target checkpoint")
    require(psql("SELECT to_regclass('managed_log.rm3_job') IS NULL") == "t",
            "The old journal table remains registered")
    command("START", "journal_migration_resume", detail()["revision"])
    mysql("INSERT INTO sales.items VALUES(3,'after-migration')")
    until(lambda: rows() == "1:snapshot,2:before-migration,3:after-migration",
          "the original task resumes from its retained checkpoint", seconds=120)
    recovered = checkpoint()
    require(recovered[0] == original[0] and recovered[2] == original[2] + 1,
            "Recovered delivery changed the generation or skipped a transaction")


def verify_route_cutover(partitioned=False, leaf_batch=False):
    task = "api/tasks/orders"
    route = task + "/configuration"
    table_name = "items" if partitioned else "items_renamed"
    leaves = ("hash_leaf_a", "hash_leaf_b")
    ddl_relation = '"hash_leaf_b"."items_p1"' if leaf_batch else f'"replica"."{table_name}"'
    relocated_parent = "replica.items" if leaf_batch else f"alternate.{table_name}"

    def leaf_schemas(namespace):
        return (namespace + "_first", namespace)

    def detail(node="c"):
        return json.loads(api(node, task, True))

    def receipt(request):
        return json.loads(api("b", task + "/control-commands/" + request, True))

    def command(action, request):
        api("c", task + "/actions", True,
            {"action": action, "expectedRevision": detail()["revision"], "expectedOwnerNodeId": "a"}, request)

    command("STOP", "stop_for_route_cutover")
    until(lambda: receipt("stop_for_route_cutover")["phase"] == "SUCCEEDED" and not worker_pid()
          and psql("SELECT count(*) FROM managed_log.rm_job WHERE owner IS NOT NULL AND "
                   "lease_until >= extract(epoch from clock_timestamp())*1000") == "0",
          "the stopped task releases its lease before changing routes")
    oid = psql("SELECT 'replica.items'::regclass::oid")
    before = checkpoint()
    original = json.loads(api("c", route, True))["config"]

    def physical_partitions(parent, schemas=leaves):
        parts = psql(f"""SELECT n.nspname,c.relname,c.oid,pg_get_expr(c.relpartbound,c.oid)
            FROM pg_inherits i JOIN pg_class c ON c.oid=i.inhrelid JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE i.inhparent='{parent}'::regclass ORDER BY c.relname""").splitlines()
        require(len(parts) == len(schemas) and all(part.startswith(f"{schema}|items_p{index}|")
                for index, (part, schema) in enumerate(zip(parts, schemas))), "The expected native partition leaves are missing")
        layout = psql("SELECT layout_hash FROM sync_meta.rm_sink_shard_layout WHERE pipeline_id='orders' AND subscription_id='pg'")
        snapshot = psql("SELECT snapshot_id FROM sync_meta.rm_sink_table WHERE pipeline_id='orders' AND subscription_id='pg'")
        owners = [psql(f"SELECT table_name,generation FROM {schema}._rivomesh_owner WHERE pipeline_id='orders'")
                  for schema in schemas]
        require(layout and snapshot and owners == [f"items_p{index}|{before[0]}" for index in range(len(schemas))],
                "Partition layout, snapshot, or exact leaf ownership evidence is missing")
        return [part.split("|", 2)[2] for part in parts], layout, snapshot

    original_partitions = physical_partitions("replica.items") if partitioned else None
    if partitioned:
        psql("CREATE VIEW public.partitioned_route_rows AS SELECT id,note FROM replica.items")

    def reserve(namespace, task_id, server_id, node="b", expected="SUCCEEDED", retry_unavailable=False):
        peer = dict(original, pipelineId=task_id, nodeId=node, journal={"mode": "LOCAL"},
                    source=dict(original["source"], serverId=server_id, password=password),
                    targets=[dict(original["targets"][0], password=password, metadataSchema=task_id + "_meta",
                                  mappings={"sales": namespace}, explicitTablesOnly=False, tableRoutes=[])])
        request = "reserve_" + task_id
        body = {"config": peer, "ownerNodeId": node}
        if retry_unavailable:
            def submit():
                try:
                    api("c", "api/tasks", True, body, request)
                    return True
                except RuntimeError as unavailable:
                    if "returned error: 503" not in str(unavailable):
                        raise AssertionError("Unexpected competing placement admission error") from unavailable
                    return False

            until(submit, f"the surviving voters accept the competing placement for {namespace}", seconds=45)
        else:
            api("c", "api/tasks", True, body, request)
        path = f"api/tasks/{task_id}/control-commands/{request}"

        def placed():
            response = json.loads(api("c", path, True))
            if response["phase"] in ("SUCCEEDED", "FAILED", "REJECTED"):
                if response["phase"] != expected or expected == "REJECTED" and response["code"] != "DESTINATION_OVERLAP":
                    raise AssertionError(f"Unexpected namespace placement result: {response['phase']} {response['code']}")
                return True
            return False

        until(placed, f"competing placement for {namespace} reaches {expected}", seconds=90)

    def cutover(namespace, request):
        revision = detail()["revision"]
        projected = {}

        def coherent_projection():
            projected.update(json.loads(api("c", route, True)))
            return projected["revision"] == revision

        until(coherent_projection, "the remote configuration matches the current task revision")
        config = projected["config"]
        target = config["targets"][0]
        rule = dict(target["tableRoutes"][0])
        if leaf_batch:
            rule.update(shardSchemas=list(leaf_schemas(namespace)))
        else:
            rule.update(targetNamespace=namespace, targetTable=table_name)
        route_config = dict(config, targets=[dict(target, tableRoutes=[rule])])
        body = {"config": route_config, "expectedRevision": revision}
        preview = json.loads(api("c", route + "/validate", True, body, request + "_preview"))
        require(preview.get("migrationRequired") and preview.get("routeCutoverAvailable"),
                "The remote preview did not expose the cross-schema cutover")
        queued = json.loads(api("c", route + "/route-cutover", True, dict(body, expectedOwnerNodeId="a"), request))
        require(queued["phase"] == "QUEUED", "The remote route cutover was not durably queued")

    reserve("reserved", "reservation_peer", 19338)
    if partitioned:
        reserve(leaves[0], "reserved_partition_leaf", 19342, expected="REJECTED")
    blocked = "blocked_route_resource_claim"
    cutover("reserved", blocked)
    until(lambda: receipt(blocked)["phase"] == "FAILED", "cluster destination conflict rejects a cutover")
    require(receipt(blocked)["code"] == "DESTINATION_OVERLAP"
            and psql("SELECT 'replica.items'::regclass::oid") == oid
            and psql(f"SELECT to_regclass('reserved.{table_name}') IS NULL") == "t" and checkpoint() == before,
            "A conflicting resource claim changed the original table or checkpoint")

    psql(f"""CREATE FUNCTION rollback_routed_cutover() RETURNS event_trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF current_query() LIKE 'ALTER TABLE {ddl_relation} SET SCHEMA "rollback_space"%' THEN
            RAISE EXCEPTION 'fixture aborts cross-schema cutover';
          END IF;
        END $$;
        CREATE EVENT TRIGGER rollback_routed_cutover ON ddl_command_start
          WHEN TAG IN ('ALTER TABLE') EXECUTE FUNCTION rollback_routed_cutover();
        """)
    failed = "rollback_cross_schema_route"
    cutover("rollback_space", failed)
    until(lambda: receipt(failed)["phase"] == "FAILED", "the database rolls back the staged route change")
    psql("DROP EVENT TRIGGER rollback_routed_cutover; DROP FUNCTION rollback_routed_cutover()")
    require(psql("SELECT 'replica.items'::regclass::oid") == oid and checkpoint() == before,
            "A rolled-back route changed the original relation or checkpoint")
    reserve("rollback_space", "released_failed_namespace", 19341, node="c")
    if leaf_batch:
        require(physical_partitions("replica.items") == original_partitions,
                "A failure on the second leaf did not roll back the entire batch")
        reserve(leaf_schemas("rollback_space")[0], "released_failed_first_leaf", 19345, node="c")

    psql(f"""CREATE FUNCTION pause_routed_cutover() RETURNS event_trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF current_query() LIKE 'ALTER TABLE {ddl_relation} SET SCHEMA %' THEN
            PERFORM pg_sleep(25);
          END IF;
        END $$;
        CREATE EVENT TRIGGER pause_routed_cutover ON ddl_command_start
          WHEN TAG IN ('ALTER TABLE') EXECUTE FUNCTION pause_routed_cutover();
        """)
    request = "rename_route_from_remote"
    cutover("alternate", request)
    until(lambda: psql("SELECT count(*) FROM pg_stat_activity WHERE wait_event='PgSleep' AND "
                       "query LIKE 'ALTER TABLE %SET SCHEMA%'") == "1",
          "the owner holds both Ratis namespace claims before moving the table")
    kill_process(docker("exec", names["runtime"], "cat", "/tmp/a.pid"))
    psql("DROP EVENT TRIGGER pause_routed_cutover; DROP FUNCTION pause_routed_cutover()")
    require(psql("SELECT 'replica.items'::regclass::oid") == oid and checkpoint() == before,
            "The interrupted PostgreSQL cutover did not roll back")
    reserve("alternate", "interrupted_cutover_peer", 19340, expected="REJECTED", retry_unavailable=True)
    if leaf_batch:
        reserve(leaf_schemas("alternate")[0], "interrupted_cutover_first_leaf", 19346, expected="REJECTED")
    if partitioned:
        require(physical_partitions("replica.items") == original_partitions,
                "Rollback changed the leaf attachments, identities, or receipts")
        reserve(leaves[1], "interrupted_partition_leaf", 19343, expected="REJECTED")
    start("a")
    until(lambda: receipt(request)["phase"] == "SUCCEEDED",
          "the restarted owner moves the table across namespaces", seconds=150)
    require(receipt(request)["code"] == "ROUTE_CUTOVER_APPLIED"
            and psql(f"SELECT '{relocated_parent}'::regclass::oid") == oid and checkpoint() == before,
            "The new route did not retain the physical relation and exact checkpoint")
    projected = json.loads(api("b", route, True))
    projected_rule = projected["config"]["targets"][0]["tableRoutes"][0]
    require(projected_rule.get("shardSchemas") == list(leaf_schemas("alternate")) if leaf_batch
            else projected_rule["targetNamespace"] == "alternate",
            "The remote configuration did not publish the cutover result")
    reserve("replica", "retained_old_namespace", 19339, node="c", expected="REJECTED")
    if partitioned:
        relocated = physical_partitions(relocated_parent, leaf_schemas("alternate") if leaf_batch else leaves)
        if leaf_batch:
            require(relocated[0] == original_partitions[0] and relocated[1] != original_partitions[1]
                    and relocated[2] == original_partitions[2], "Leaf cutover changed an identity, bound, or retained snapshot")
            require(all(not psql(f"SELECT table_name FROM {schema}._rivomesh_owner WHERE pipeline_id='orders'") for schema in leaves),
                    "An old leaf retained a conflicting native ownership row")
        else:
            require(relocated == original_partitions, "Parent cutover changed a partition identity, bound, ownership, or retained snapshot")
        reserve(leaves[0], "retained_partition_leaf", 19344, node="c", expected="REJECTED")
        print("PASS native parent and original leaves keep exact topology, ownership, and receipts", flush=True)
    command("START", "start_after_route_cutover")
    row_id = 3 if partitioned else 4
    mysql(f"INSERT INTO sales.items VALUES({row_id},'after-route-cutover')")
    until(lambda: psql(f"SELECT count(*) FROM {relocated_parent} WHERE id={row_id} AND note='after-route-cutover'") == "1",
          "native CDC resumes into the relocated relation", seconds=120)
    after = checkpoint()
    require(after[0] == before[0] and after[2] == before[2] + 1,
            "Route cutover skipped a transaction or replaced the generation")
    if partitioned:
        require(psql("SELECT string_agg(id::text||':'||note,',' ORDER BY id) FROM public.partitioned_route_rows")
                == "1:snapshot,2:before-route-cutover,3:after-route-cutover",
                "Dependent view lost the original physical parent or a retained row")


def verify_partition_parent_rename():
    task = "api/tasks/orders"
    route = task + "/configuration"
    candidate_name = "items_renamed"

    def receipt(request):
        return json.loads(api("b", task + "/control-commands/" + request, True))

    def command(action, request):
        current = json.loads(api("c", task, True))
        api("c", task + "/actions", True,
            {"action": action, "expectedRevision": current["revision"], "expectedOwnerNodeId": "a"}, request)

    def native_identity(name):
        parent = "replica." + name
        return psql(f"""WITH tree AS (SELECT '{parent}'::regclass::oid AS id
            UNION SELECT inhrelid FROM pg_inherits WHERE inhparent='{parent}'::regclass)
            SELECT 'relation', c.oid::text, coalesce(pg_get_expr(c.relpartbound,c.oid),'parent')
                FROM tree JOIN pg_class c ON tree.id=c.oid
            UNION ALL SELECT 'index',i.indexrelid::text,c.relname
                FROM pg_index i JOIN tree ON tree.id=i.indrelid JOIN pg_class c ON c.oid=i.indexrelid
            UNION ALL SELECT 'constraint',k.oid::text,k.conname FROM pg_constraint k JOIN tree ON tree.id=k.conrelid
            ORDER BY 1,2,3""")

    def cutover(request):
        revision = json.loads(api("c", task, True))["revision"]
        projected = {}

        def coherent_projection():
            projected.update(json.loads(api("c", route, True)))
            return projected["revision"] == revision

        until(coherent_projection, "the remote configuration matches the current hash task")
        config = projected["config"]
        config["targets"][0]["tableRoutes"][0]["targetTable"] = candidate_name
        body = {"config": config, "expectedRevision": projected["revision"]}
        preview = json.loads(api("c", route + "/validate", True, body, request + "_preview"))
        require(preview.get("migrationRequired") and preview.get("routeCutoverAvailable"), "The remote preview refused native rename")
        queued = json.loads(api("c", route + "/route-cutover", True, dict(body, expectedOwnerNodeId="a"), request))
        require(queued["phase"] == "QUEUED", "The remote rename was not durably queued")

    command("STOP", "stop_before_hash_rename")
    until(lambda: receipt("stop_before_hash_rename")["phase"] == "SUCCEEDED" and not worker_pid()
          and psql("SELECT owner IS NULL OR lease_until < extract(epoch FROM clock_timestamp())*1000 "
                   "FROM managed_log.rm_job WHERE pipeline_id='orders'") == "t",
          "the Worker releases the journal before renaming the hash parent")
    original = checkpoint()
    identities = native_identity("items")
    layout = psql("SELECT layout_hash FROM sync_meta.rm_sink_shard_layout WHERE pipeline_id='orders'")
    snapshot = psql("SELECT snapshot_id FROM sync_meta.rm_sink_table WHERE pipeline_id='orders'")
    require(layout and snapshot, "The original layout and snapshot receipts are missing")
    psql("CREATE VIEW public.partitioned_rename_view AS SELECT id,note FROM replica.items")
    psql(f"CREATE TABLE hash_leaf_b.{candidate_name}_p1(id BIGINT)")
    conflicting = "conflicting_hash_rename"
    cutover(conflicting)
    until(lambda: receipt(conflicting)["phase"] == "FAILED", "an owned route rejects an existing candidate leaf")
    require(receipt(conflicting)["code"] == "ROUTE_CUTOVER_DESTINATION_EXISTS"
            and checkpoint() == original and native_identity("items") == identities,
            "The collision changed an original relation or its checkpoint")
    psql(f"DROP TABLE hash_leaf_b.{candidate_name}_p1")

    ddl = f'ALTER TABLE "hash_leaf_b"."items_p1" RENAME TO "{candidate_name}_p1"'
    psql(f"""CREATE FUNCTION pause_hash_rename() RETURNS event_trigger LANGUAGE plpgsql AS $$
        BEGIN IF current_query() LIKE '{ddl}%' THEN PERFORM pg_sleep(25); END IF; END $$;
        CREATE EVENT TRIGGER pause_hash_rename ON ddl_command_start WHEN TAG IN ('ALTER TABLE')
            EXECUTE FUNCTION pause_hash_rename()""")
    request = "approved_hash_parent_rename"
    cutover(request)
    until(lambda: psql(f"SELECT count(*) FROM pg_stat_activity WHERE wait_event='PgSleep' AND query LIKE '{ddl}%'") == "1",
          "the original owner begins the final native leaf rename")
    kill_process(docker("exec", names["runtime"], "cat", "/tmp/a.pid"))
    psql("DROP EVENT TRIGGER pause_hash_rename; DROP FUNCTION pause_hash_rename()")
    require(checkpoint() == original and native_identity("items") == identities,
            "Owner loss did not roll back the parent and both leaves")
    start("a")
    until(lambda: receipt(request)["phase"] == "SUCCEEDED", "the returning owner completes the accepted hash rename", seconds=150)
    require(receipt(request)["code"] == "ROUTE_CUTOVER_APPLIED" and checkpoint() == original
            and native_identity(candidate_name) == identities,
            "Recovered rename changed native OIDs, bounds, constraints, indexes, or checkpoint")
    require(psql("SELECT layout_hash FROM sync_meta.rm_sink_shard_layout WHERE pipeline_id='orders'") == layout
            and psql("SELECT snapshot_id FROM sync_meta.rm_sink_table WHERE pipeline_id='orders'") == snapshot
            and len(psql("SELECT route_rename_proof FROM sync_meta.rm_sink_shard_layout WHERE pipeline_id='orders'")) == 64,
            "The recovered rename departed from the original snapshot/layout or did not record its proof")
    for schema, table in (("replica", candidate_name), ("hash_leaf_a", candidate_name + "_p0"),
                          ("hash_leaf_b", candidate_name + "_p1")):
        require(psql(f"SELECT table_name,generation FROM {schema}._rivomesh_owner WHERE pipeline_id='orders'") == f"{table}|{original[0]}",
                "The recovered rename did not preserve exact native ownership")
    until(lambda: json.loads(api("c", route, True))["config"]["targets"][0]["tableRoutes"][0]["targetTable"] == candidate_name,
          "another node publishes the renamed route")
    command("START", "resume_after_hash_rename")
    mysql("INSERT INTO sales.items VALUES(3,'after-route-cutover')")
    until(lambda: psql("SELECT string_agg(id::text||':'||note,',' ORDER BY id) FROM public.partitioned_rename_view")
          == "1:snapshot,2:before-route-cutover,3:after-route-cutover", "CDC resumes through the preserved dependent view")
    after = checkpoint()
    require(after[0] == original[0] and after[2] == original[2]+1, "The recovered route did not advance exactly once")


def verify_control_topology():
    members = list(peers)
    majority = len(members) // 2 + 1
    survivors, stopped = members[:majority], members[majority:]
    entry = survivors[-1]
    path = "api/cluster/execution"

    def set_execution(action, request_id):
        revision = json.loads(api(entry, path, True))["revision"]
        body = {"action": action, "expectedRevision": revision}
        receipt = json.loads(api(entry, path, True, body, request_id))
        require(receipt["status"] == "COMMITTED", "The control operation was not committed")
        return body, receipt

    def stop(node):
        kill_process(docker("exec", names["runtime"], "cat", f"/tmp/{node}.pid"))

    for node in stopped:
        stop(node)
    if stopped:
        until(lambda: all("UP" in api(node, "readyz") for node in survivors), "the surviving majority is ready")
    mysql("INSERT INTO sales.items VALUES(2,'majority')")
    until(lambda: rows() == "1:snapshot,2:majority", "CDC continues with only a majority", seconds=120)
    stop_body, held = set_execution("STOP_ALL", "matrix_stop")
    until(lambda: not worker_pid(), "the stop committed by the surviving majority fences the Worker")
    prior = checkpoint()
    mysql("INSERT INTO sales.items VALUES(3,'while-held')")
    require(checkpoint() == prior, "The target advanced while execution was held")
    set_execution("RESUME_ALL", "matrix_resume")
    until(lambda: rows() == "1:snapshot,2:majority,3:while-held", "release resumes at the retained offset", seconds=120)
    if len(members) > 1:
        stop(survivors[-1])
        until(lambda: not worker_pid(), "the still-running owner fences its Worker after losing quorum")
        cut = checkpoint()
        mysql("INSERT INTO sales.items VALUES(4,'without-quorum')")
        require(checkpoint() == cut and not worker_pid(), "The minority advanced the target")
        start(survivors[-1])
        until(lambda: rows() == "1:snapshot,2:majority,3:while-held,4:without-quorum",
              "restored quorum replays the retained source transaction", seconds=120)
        resumed = checkpoint()
        require(resumed[0] == cut[0] and resumed[2] == cut[2] + 1,
                "Quorum recovery changed the generation or skipped the pending sequence")
    for node in stopped:
        start(node)
    until(lambda: all("UP" in api(node, "readyz") for node in members), "every configured voter is ready")
    require(json.loads(api(members[-1], path, True, stop_body, "matrix_stop")) == held,
            "An entry returned a different historical execution receipt")


def handoff():
    mysql("INSERT INTO sales.items VALUES(2,'previous-owner')")
    until(lambda: all(rows(node) == "1:snapshot,2:previous-owner" for node in ("pg", "pg2")),
          "original worker delivers CDC to both targets before losing its node")
    original_checkpoints = {node: checkpoint(node) for node in ("pg", "pg2")}
    original_fingerprint = psql("SELECT fingerprint FROM handoff_log.rm_job WHERE pipeline_id='orders'", "handoff_journal")
    original_position = psql("SELECT captured FROM handoff_log.rm_job WHERE pipeline_id='orders'", "handoff_journal")
    require(re.fullmatch("[0-9a-f]{64}", original_fingerprint) and bool(original_position),
            "The original Writer did not persist its configuration identity and source position")
    expected_fences = {node: (generation, epoch + 1, sequence)
                       for node, (generation, epoch, sequence) in original_checkpoints.items()}
    until(lambda: worker_pid().isdigit(), "the original Worker is running")
    original_pid = worker_pid()
    require(original_pid.isdigit(), "The original Worker exited before the fault could be injected")
    kill_process(docker("exec", names["runtime"], "cat", "/tmp/a.pid"))
    kill_process(original_pid)
    until(lambda: not worker_pid(), "original Worker is offline")
    until(lambda: 'UP' in api("b", "readyz") and 'UP' in api("c", "readyz"), "remaining voters can commit")

    route = "api/tasks/orders/ratis-handoff/"
    request = {"originalNode": "a", "previousAssignment": assignments["a"]}
    def inspect_plan():
        nonlocal plan
        plan = json.loads(api("b", route + "plan", True, request, "preview_handoff"))
        return "approval" in plan

    plan = None
    until(inspect_plan, "native lease expired and the reviewed cut is available")
    approved = dict(request, approval=plan["approval"])
    def execute(request_id):
        response = None
        def available():
            nonlocal response
            response = json.loads(api("b", route + "execute", True, approved, request_id, accept_error=True))
            return response.get("code") not in {"TASK_BUSY", "CONTROL_STORE_UNAVAILABLE",
                                                "NODE_REGISTRATION_FENCED", "NODE_REGISTRATION_EXPIRED", "CONTROL_FAILED"}
        until(available, "recipient accepts a handoff request")
        return response

    psql("""CREATE FUNCTION sync_meta.hold_fence() RETURNS trigger LANGUAGE plpgsql
          AS $$BEGIN RAISE EXCEPTION 'fixture fence write blocked'; END$$;
          CREATE TRIGGER hold_fence BEFORE UPDATE ON sync_meta.rm_sink_job
          FOR EACH ROW EXECUTE FUNCTION sync_meta.hold_fence()""", node="pg2")
    execute_id = "approved_handoff_orders"
    response = execute(execute_id)
    require(response.get("state") != "COMPLETED", "The handoff ignored the failed target fence")
    resumed = json.loads(api("b", route.rstrip("/"), True))
    require(resumed.get("state") == "RESERVED" and resumed.get("requestId") == execute_id
            and resumed.get("plan", {}).get("approval") == plan["approval"],
            "The approved handoff could not be recovered from another browser session: " + str(resumed)
            + ", execute returned " + str(response))
    parked = psql("SELECT run_state FROM handoff_log.rm_job WHERE pipeline_id='orders'", "handoff_journal")
    require(parked == "HANDOFF_PARKED" and checkpoint() == expected_fences["pg"]
            and checkpoint("pg2") == original_checkpoints["pg2"],
            "The journal and one successful target fence did not retain their progress after the second target failed")
    require(not worker_pid("b"), "The recipient started before all fences were ready")
    print("PASS Second target failure leaves the handoff parked and retains the first target fence", flush=True)

    kill_process(docker("exec", names["runtime"], "cat", "/tmp/b.pid"))
    psql("DROP TRIGGER hold_fence ON sync_meta.rm_sink_job; DROP FUNCTION sync_meta.hold_fence()", node="pg2")
    start("a")
    start("b", replacement_journal=bool(handoff_replacement))
    until(lambda: 'UP' in api("b", "readyz"), "handoff recipient restored its original control directory")
    if handoff_replacement:
        command = docker("exec", names["runtime"], "bash", "-c", r'tr "\0" " " </proc/$(cat /tmp/b.pid)/cmdline')
        require("/journal-replacement.jar" in command, "Recipient restart did not load the replacement journal JAR")
        print("PASS Recipient restarted with an independently built journal Provider", flush=True)
    wrong_id = execute("different_handoff")
    require(wrong_id.get("code") == "HANDOFF_CONTROL_CHANGED",
            "A different request was allowed to replace the parked handoff: " + str(wrong_id))
    executed = execute(execute_id)
    require(executed.get("state") == "COMPLETED" and executed.get("ownerNodeId") == "b",
            "The recipient did not become the owner: " + str(executed))
    require(execute(execute_id) == executed, "The completion receipt changed when replayed")
    require(all(checkpoint(node) == expected_fences[node] for node in ("pg", "pg2")),
            "Replaying the fences changed the original generation or stream sequence")
    require(psql("SELECT fingerprint FROM handoff_log.rm_job WHERE pipeline_id='orders'", "handoff_journal")
            == original_fingerprint
            and psql("SELECT captured FROM handoff_log.rm_job WHERE pipeline_id='orders'", "handoff_journal")
            == original_position, "Handoff changed the pinned fingerprint or source position")
    print("PASS Same request resumes across restart and advances only the native target epoch", flush=True)

    until(lambda: 'UP' in api("a", "readyz"), "old node restores its control directory")
    require_duplicate_start_refused("retired_writer_restart", "a")
    original_launch = " ".join(handoff_launch())
    docker("exec", "-d", names["runtime"], "bash", "-c",
           f"timeout 8s java -Xmx100m {original_launch} run /fixture/orders-a.yaml >/tmp/retired-worker.log 2>&1")
    until(lambda: "PIPELINE_RETRY Fenced" in docker("exec", names["runtime"], "cat", "/tmp/retired-worker.log"),
          "old Worker is rejected by the native journal even when invoked directly", 12)
    require(all(checkpoint(node) == expected_fences[node] for node in ("pg", "pg2")),
            "The retired Worker changed a target checkpoint")
    mysql("INSERT INTO sales.items VALUES(3,'new-owner')")
    start_task("b", "start_handoff_recipient")
    until(lambda: all(rows(node) == "1:snapshot,2:previous-owner,3:new-owner" for node in ("pg", "pg2")),
          "recipient resumes CDC on both targets at the original checkpoint")
    for node, (generation, epoch, sequence) in expected_fences.items():
        resumed_generation, resumed_epoch, resumed_sequence = checkpoint(node)
        require(resumed_generation == generation and resumed_epoch > epoch and resumed_sequence == sequence + 1,
                "The recipient did not resume the original generation at the next position on " + node)


def routed_commands(document):
    until(lambda: 'UP' in api("c", "readyz"), "third control entry is ready")
    placement_id = "remote_placement"
    placement = dict(document, pipelineId=placement_id, nodeId="c", source=dict(document["source"], serverId=19325),
                     targets=[dict(document["targets"][0], mappings={"sales": "replica_placement"})])
    placement_request = "placement_before_crash"
    placement_route = f"api/tasks/{placement_id}/control-commands/{placement_request}"
    assigned_process = docker("exec", names["runtime"], "cat", "/tmp/c.pid")
    docker("exec", names["runtime"], "bash", "-c", 'kill -STOP "$1"', "stop-placement-owner", assigned_process)
    queued_placement = json.loads(api("b", "api/tasks", True, {"config": placement, "ownerNodeId": "c"}, placement_request))
    require(queued_placement.get("phase") == "QUEUED", "The recipient processed placement before the fault")
    kill_process(assigned_process)
    require(json.loads(api("a", placement_route, True)) == queued_placement,
            "The placement was lost when the assigned node exited")
    start("c")
    until(lambda: json.loads(api("b", placement_route, True))["phase"] == "SUCCEEDED",
          "a chosen execution node recovers a queued new task after a forced restart")
    require(json.loads(api("c", f"api/tasks/{placement_id}", True))["desired"] == "STOPPED",
            "The placed task started without a separate command")
    require(psql("SELECT to_regclass('replica_placement.items') IS NULL") == "t",
            "Placing a stopped task wrote to its target")
    until(lambda: 'UP' in api("c", "readyz"), "the assigned node is ready again")
    rival_id = "orders_overlap"
    rival = dict(document, pipelineId=rival_id, nodeId="c", source=dict(document["source"], serverId=19322))
    api("c", "api/tasks", True, {"config": rival}, "create_overlapping_task")
    rival_path = "api/tasks/" + rival_id
    rivals_revision = json.loads(api("c", rival_path, True))["revision"]
    api("c", rival_path + "/actions", True, {"action": "START", "expectedRevision": rivals_revision}, "start_overlapping_task")
    until(lambda: any(op.get("id") == "start_overlapping_task" and op.get("status") == "FAILED"
                      and op.get("code") == "DESTINATION_OVERLAP"
                      for op in json.loads(api("c", rival_path, True))["operations"]),
          "another node refuses the same target namespace before starting a Worker")
    task = "api/tasks/orders"
    path = task + "/actions"
    original = json.loads(api("a", task, True))
    worker = worker_pid()
    require(worker.isdigit(), "The original CDC Worker is not running")
    old_checkpoint = checkpoint()
    kill_process(docker("exec", names["runtime"], "cat", "/tmp/a.pid"))
    kill_process(worker)
    until(lambda: not worker_pid(), "task owner and Worker are offline")
    def catalog_owner(node):
        catalog = json.loads(api(node, "api/cluster/tasks", True))
        return next((task.get("ownerNodeId") for task in catalog["tasks"] if task["id"] == "orders"), None)
    until(lambda: all(catalog_owner(node) == "a" for node in ("b", "c")),
          "both surviving entries show the same offline owner")
    command_id = "offline_stop_orders"
    body = {"action": "STOP", "expectedRevision": original["revision"], "expectedOwnerNodeId": "a"}
    queued = json.loads(api("b", path, True, body, command_id))
    require(queued.get("phase") == "QUEUED", "The surviving majority did not retain the offline command")
    receipt = task + "/control-commands/" + command_id
    require(json.loads(api("c", receipt, True)) == queued, "The second surviving entry returned a different receipt")
    require(json.loads(api("c", task + "/control-commands/latest", True)) == queued,
            "The other entry could not recover the latest request without its ID")
    require(json.loads(api("c", path, True, body, command_id)) == queued, "Request ID replay created another command")
    mysql("INSERT INTO sales.items VALUES(2,'after-stop')")
    start("a")
    until(lambda: json.loads(api("b", receipt, True))["phase"] == "SUCCEEDED", "offline STOP reaches its owner after restart")
    require(not worker_pid() and checkpoint() == old_checkpoint and rows() == "1:snapshot",
            "The original Worker advanced the target despite the earlier STOP")
    configuration_path = task + "/configuration"
    configuration = None
    def published():
        nonlocal configuration
        configuration = json.loads(api("c", configuration_path, True))
        return configuration.get("revision") == json.loads(api("a", task, True))["revision"]
    until(published, "a remote entry reads the latest configuration projection")
    require(isinstance(configuration["config"]["source"]["password"], dict) and password not in json.dumps(configuration),
            "A remote configuration response revealed a credential")
    document = configuration["config"]
    document["chunkSize"] = 2
    revision = configuration["revision"]
    plan = json.loads(api("b", configuration_path + "/validate", True,
                          {"expectedRevision": revision, "config": document}, "preview_routed_edit"))
    require(not plan["migrationRequired"] and "/chunkSize" in plan["changedPaths"],
            "A remote entry returned a different review from the owner")
    edit_id = "routed_edit_orders"
    edit_receipt = task + "/control-commands/" + edit_id
    api("c", configuration_path, True, {"expectedRevision": revision, "config": document}, edit_id, method="PUT")
    until(lambda: json.loads(api("b", edit_receipt, True))["phase"] == "SUCCEEDED",
          "another entry updates the stopped task through Ratis")
    updated = json.loads(api("a", configuration_path, True))
    require(updated["config"]["chunkSize"] == 2 and updated["revision"] != revision,
            "The Ratis update did not replace the active revision on the owner")
    versions = json.loads(api("c", configuration_path + "/history", True))["versions"]
    require([version["action"] for version in versions] == ["EDIT_CONFIG", "IMPORT_BASELINE"],
            "The owner did not serve its configuration history through the remote entry")
    rollback = json.loads(api("c", configuration_path + "/restore/validate", True,
                              {"expectedRevision": updated["revision"], "reference": versions[1]["reference"]},
                              "preview_routed_restore"))
    require(not rollback["migrationRequired"] and "/chunkSize" in rollback["changedPaths"],
            "An owner-side restore review did not honor the retained version")
    require(checkpoint() == old_checkpoint and not worker_pid(),
            "The configuration change advanced the stopped task checkpoint")
    stopped = json.loads(api("a", task, True))
    require(stopped.get("desired") == "STOPPED", "The owner did not persist the stopped state")
    resume = {"action": "START", "expectedRevision": stopped["revision"], "expectedOwnerNodeId": "a"}
    start_id = "routed_start_orders"
    api("c", path, True, resume, start_id)
    until(lambda: rows() == "1:snapshot,2:after-stop", "routed START resumes native CDC from the retained position")
    actual_checkpoint = checkpoint()
    require(actual_checkpoint[0] == old_checkpoint[0] and actual_checkpoint[2] == old_checkpoint[2] + 1,
            "The routed start did not resume the task journal generation")
    require(json.loads(api("b", task + "/control-commands/" + start_id, True))["ownerNodeId"] == "a",
            "The command result did not retain its original owner")
    audit_entry = json.loads(api("b", "api/cluster/audit", True))
    audit_peer = json.loads(api("c", "api/cluster/audit?through=" + str(audit_entry["through"]), True))
    require(audit_entry["throughHash"] == audit_peer["throughHash"] and audit_entry["events"] == audit_peer["events"],
            "The surviving entries disagree on the shared audit history")
    require(any(event["action"] == "CREATE" and event["code"] == "TASK_CREATED" for event in audit_entry["events"]),
            "Task placement did not commit a shared audit result")


def routed_sql_recovery():
    task = "api/tasks/orders"
    psql("ALTER TABLE replica.items ADD CONSTRAINT orders_test_reject CHECK (note <> 'reject')")
    mysql("INSERT INTO sales.items VALUES(3,'reject'); INSERT INTO sales.items VALUES(4,'after-skip')")
    paused_task = None

    def target_paused():
        nonlocal paused_task
        paused_task = json.loads(api("b", task, True))
        return any(target["state"] == "PAUSED" for target in paused_task["status"].get("subscriptions", []))

    def run_recovery(entry, request_id, body):
        api(entry, task + "/actions", True, body, request_id)
        result = None

        def completed():
            nonlocal result
            result = json.loads(api("c", task + "/control-commands/" + request_id, True))
            return result["phase"] in ("SUCCEEDED", "REJECTED", "FAILED", "UNKNOWN")

        until(completed, body["action"] + " returns a shared receipt")
        require(result["phase"] == "SUCCEEDED", body["action"] + " returned " + result["code"])

    until(target_paused, "a PostgreSQL constraint pauses the target and another entry sees the failure")
    run_recovery("b", "routed_pause_for_native_review",
                 {"action": "PAUSE", "expectedRevision": paused_task["revision"]})
    def pipeline_paused():
        nonlocal paused_task
        paused_task = json.loads(api("b", task, True))
        return paused_task["status"].get("run_state") == "PAUSED" and not worker_pid()
    until(pipeline_paused, "the full pipeline is paused and the Worker is stopped before the skip")
    sub = next(target for target in paused_task["status"]["subscriptions"] if target["id"] == "pg")
    generation = int(sub["errorGeneration"])
    review = "routed_review_native_failure"
    run_recovery("b", review, {"action": "FAILURE_REVIEW", "expectedRevision": paused_task["revision"],
                               "subscriptionId": "pg", "errorCount": generation})
    reviewed_task = json.loads(api("c", task, True))
    evidence = next(op["failureEvidenceId"] for op in reviewed_task["operations"] if op["id"] == review)
    summary = json.loads(api("b", task + "/failure-evidence/" + evidence, True))
    raw_path = task + "/failure-evidence/" + evidence + "/events"
    page_request = {"view": "RAW", "from": 0, "limit": 10}
    original_page = json.loads(api("b", raw_path, True, page_request, "raw_evidence_before_restore"))
    require(original_page["hash"] == summary["hash"] and original_page["events"], "Original recovery evidence is empty")
    require(len(summary["hash"]) == 64, "The remote entry cannot read the reviewed transaction identity")
    run_recovery("c", "routed_skip_native_failure",
                 {"action": "SKIP_TRANSACTION", "expectedRevision": reviewed_task["revision"], "subscriptionId": "pg",
                  "errorCount": generation, "skip": {"evidenceId": evidence, "evidenceHash": summary["hash"],
                                                     "reason": "Reviewed fixture constraint rejection", "acceptDataLoss": True}})
    skipped_task = json.loads(api("b", task, True))
    sub = next(target for target in skipped_task["status"]["subscriptions"] if target["id"] == "pg")
    if sub["state"] == "PAUSED":
        run_recovery("b", "routed_resume_native_target",
                     {"action": "RESUME_TARGET", "expectedRevision": skipped_task["revision"], "subscriptionId": "pg",
                      "errorCount": int(sub["errorGeneration"])})
    skipped_task = json.loads(api("b", task, True))
    if skipped_task["status"]["run_state"] == "PAUSED":
        run_recovery("c", "routed_resume_native_pipeline",
                     {"action": "RESUME", "expectedRevision": skipped_task["revision"],
                      "errorCount": int(skipped_task["status"]["error_count"])})
    until(lambda: rows() == "1:snapshot,2:after-stop,4:after-skip", "the next transaction reaches PostgreSQL after the approved skip")
    old_worker = worker_pid()
    kill_process(docker("exec", names["runtime"], "cat", "/tmp/a.pid"))
    if old_worker.isdigit():
        kill_process(old_worker)
    evidence_path = task + "/failure-evidence/" + evidence
    until(lambda: all(json.loads(api(entry, evidence_path, True)) == summary for entry in ("b", "c")),
          "the encrypted failure summary remains readable while its owner is offline")
    review_receipt = task + "/recovery-receipts/" + review
    skip_receipt = task + "/recovery-receipts/routed_skip_native_failure"
    verified = json.loads(api("b", review_receipt, True))
    skipped = json.loads(api("b", skip_receipt, True))
    require(verified == json.loads(api("c", review_receipt, True))
            and skipped == json.loads(api("c", skip_receipt, True)), "Recovery receipts differ across surviving entries")
    require(verified["status"] == "SUCCEEDED" and verified["references"]["failureEvidenceId"] == evidence,
            "Review receipt does not identify the committed evidence")
    require(skipped["status"] == "SUCCEEDED" and skipped["references"]["skipPlanId"] == skipped["id"]
            and skipped["references"]["failureEvidenceId"] == evidence and "acceptDataLoss" not in skipped,
            "Skip receipt lost its approved references or exposed an approval payload")
    print("PASS recovery receipts remain readable and scoped while their owner is offline", flush=True)
    return raw_path, page_request, original_page


def routed_security_audit():
    def browser(node, route, *options):
        return docker("exec", names["runtime"], "curl", "-sS", "--max-time", "20", *options,
                      f"http://127.0.0.1:{ports[node]}/api/session{route}")

    login = browser("b", "", "--include", "-X", "POST", "-H", "Authorization: Bearer " + token)
    cookie = next(line.split(":", 1)[1].strip().split(";", 1)[0]
                  for line in login.splitlines() if line.lower().startswith("set-cookie:"))
    csrf = json.loads(login.splitlines()[-1])["csrfToken"]
    require(json.loads(browser("c", "", "-H", "Cookie: " + cookie)).get("csrfToken") == csrf,
            "Browser session was not available through the second control entry")
    kill_process(docker("exec", names["runtime"], "cat", "/tmp/c.pid"))
    until(lambda: "CONTROL_STORE_UNAVAILABLE" in api("b", "readyz", accept_error=True),
          "remaining node is in the minority before a login attempt")
    require(json.loads(browser("b", "", "-H", "Cookie: " + cookie)).get("code") == "CONTROL_STORE_UNAVAILABLE",
            "A minority node authenticated a browser session without the shared store")
    request = "minority_login_audit"
    denied = json.loads(api("b", "api/session", body={}, request=request, accept_error=True))
    require(denied["code"] == "UNAUTHORIZED", "Login without authentication was not denied")
    kill_process(docker("exec", names["runtime"], "cat", "/tmp/b.pid"))
    start("b")
    until(lambda: "UP" in api("b", "healthz"), "audit origin restarts from its original volume")
    start("c")
    request_hash = hashlib.sha256(request.encode()).hexdigest()

    def mirrored(node):
        page = json.loads(api(node, "api/cluster/audit", True))
        matches = [event for event in page["events"] if event.get("clientRequestHash") == request_hash
                   and event.get("kind") == "HTTP_END" and event.get("originNodeId") == "b"]
        return len(matches) == 1 and matches[0].get("code") == "UNAUTHORIZED" and len(matches[0].get("originHash", "")) == 64

    until(lambda: all(mirrored(node) for node in ("b", "c")),
          "minority login event survives restart and is mirrored once after quorum returns")
    refreshed = json.loads(browser("b", "", "-H", "Cookie: " + cookie))
    require(refreshed.get("csrfToken") == csrf, "The original browser session was lost during restart")
    logout = json.loads(browser("c", "/logout", "-X", "POST", "-H", "Cookie: " + cookie,
                                "-H", "Origin: https://127.0.0.1:" + str(ports["c"]), "-H", "X-CSRF-Token: " + csrf))
    require(logout.get("status") == "SIGNED_OUT"
            and json.loads(browser("b", "", "-H", "Cookie: " + cookie)).get("code") == "UNAUTHORIZED",
            "Logout through another entry did not revoke the shared browser session")
    print("PASS browser session survives a node restart and logout revokes it through all entries", flush=True)


def data_archives():
    journal_config = "/tmp/state/a/worker-configs/orders.yml"
    backup = "/tmp/orders-cold.zip"
    target_journal = "/tmp/state/a/journals/orders"
    key = base64.b64encode(secrets.token_bytes(32)).decode()
    operation = str(uuid.uuid4())

    def app(*command, archive_key=key):
        return docker("exec", "-i", names["runtime"], "bash", "-ec",
                      'IFS= read -r RATIS_ARCHIVE_KEY; export RATIS_ARCHIVE_KEY; exec java "$@"',
                      "archive-command", "-Xmx128m", "-XX:ActiveProcessorCount=2",
                      "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn", "-jar", "/candidate.jar", *command,
                      stdin=archive_key + "\n", timeout=120)

    for name in ("data-a", "data-b", "data-c"):
        docker("exec", "-d", names["runtime"], "bash", "-c",
               'echo $$ >/tmp/"$1".pid; exec java -Xmx160m -XX:ActiveProcessorCount=2 -jar /candidate.jar '
               'ratis-data-peer /fixture/"$1".json >/tmp/"$1".log 2>&1', "data-peer", name)
    prior = checkpoint()
    docker("exec", names["runtime"], "bash", "-c", 'kill -TERM "$(cat /tmp/a.pid)"')
    until(lambda: not worker_pid(), "source worker closes before the independent archive is taken")
    def settled():
        return docker("exec", names["runtime"], "bash", "-c",
                      'pid=$(cat /tmp/a.pid); if [[ -r /proc/$pid/cmdline ]] && IFS= read -r -d "" exe </proc/$pid/cmdline; then echo running; else echo stopped; fi') == "stopped"
    until(settled, "original controller releases the task journal")
    for node in ("b", "c"):
        docker("exec", names["runtime"], "bash", "-c", 'kill -TERM "$(cat /tmp/$1.pid)"', "stop-control-peer", node)
    capture = None
    def cold_capture():
        nonlocal capture
        try:
            capture = json.loads(app("ratis-data-capture", journal_config, backup))
        except RuntimeError as denial:
            if "DATA_REPLICA_STOP_WORKER_REQUIRED" not in str(denial):
                raise ValueError("Cold journal capture failed") from denial
            return False
        return True
    until(cold_capture, "H2 capture waits for the previous execution lease to expire")
    require(capture["generation"] == prior[0], "Archive has the wrong original journal generation")
    require(docker("exec", names["runtime"], "stat", "-c", "%a", backup) == "600",
            "Temporary journal archive exposes data")
    request = ("ratis-data-publish", "/fixture/data-a.json", journal_config, backup, "-", operation)
    published = json.loads(app(*request))
    require(published["generation"] == prior[0] and published["capturedSequence"] == capture["sequence"],
            "Published manifest does not identify the captured journal")
    require(json.loads(app(*request)) == published, "Retry of the same archive changed its publication")
    docker("exec", names["runtime"], "bash", "-c", 'kill -KILL "$(cat /tmp/data-a.pid)"')
    docker("exec", names["runtime"], "mv", target_journal, "/tmp/previous-orders-journal")
    arguments = ("ratis-data-stage", "/fixture/data-b.json", journal_config, operation, target_journal)
    try:
        app(*arguments, archive_key=command_key)
    except RuntimeError as denied:
        require("CONTROL_PAYLOAD_INVALID" in str(denied), "Wrong key produced an unexpected result")
    else:
        raise RuntimeError("Wrong archive key recovered the independent journal")

    restored = json.loads(app(*arguments))
    require(restored == capture, "Majority archive changed the original journal identity or position")
    require(docker("exec", names["runtime"], "stat", "-c", "%a", target_journal+"/rivomesh.mv.db") == "600",
            "Recovered raw journal exposes data")
    print("PASS independent data majority retains the committed H2 image with one data voter offline", flush=True)
    for member in ("data-b", "data-c"):
        docker("exec", names["runtime"], "bash", "-c", 'kill -TERM "$(cat /tmp/$1.pid)"', "stop-data-peer", member)
    mysql("INSERT INTO sales.items VALUES(23,'data-archive-restore')")
    for node in ("a", "b", "c"):
        start(node)
    until(lambda: "23:data-archive-restore" in rows(), "replacement journal continues from the original source position",
          seconds=120)
    after = checkpoint()
    require(after[0] == prior[0] and after[2] == prior[2] + 1,
            "The restored checkpoint changed journal generation or repeated a transaction")
    print("PASS data archive stages the original journal and retains native destination fencing", flush=True)


def start_data_peer(name):
    docker("exec", "-d", runtime_container(name.removeprefix("data-")), "bash", "-c",
           'echo $$ >/tmp/"$1".pid; exec java -Xmx200m -XX:ActiveProcessorCount=2 -jar /candidate.jar '
           'ratis-data-peer /fixture/"$1".json >/tmp/"$1".log 2>&1', "data-peer", name)


def verify_offline_task_backup(task):
    document = dict(task, journal={"mode": "LOCAL", "replicateLocalJournal": True})
    route = "api/tasks/orders/configuration"
    admission = "replicated_task_enrollment"
    api("b", "api/tasks", True, {"ownerNodeId": "a", "config": document}, admission)
    until(lambda: json.loads(api("c", "api/tasks/orders/control-commands/" + admission, True))["phase"] == "SUCCEEDED",
          "Ratis commits the owner's replicated configuration")
    revision = json.loads(api("b", route, True))["revision"]
    backup_key = base64.b64encode(secrets.token_bytes(32)).decode("ascii")
    body = {"backupKey": backup_key, "expectedRevision": revision}
    kill_process(docker("exec", names["runtime"], "cat", "/tmp/a.pid"))
    archive = {}

    def backup():
        result = json.loads(api("b", route + "/backup", True, body, "offline_configuration_backup", True))
        if result.get("type") != "RIVOMESH_TASK_CONFIGURATION":
            return False
        archive.update(result)
        return True

    until(backup, "the surviving majority exports an encrypted task backup while its owner is offline", seconds=100)
    require(archive["taskId"] == "orders" and archive["encryptedYaml"].startswith("v1.")
            and password not in json.dumps(archive), "The offline backup exposed raw configuration")
    anonymous = json.loads(api("c", route + "/backup", False, body, "anonymous_configuration_export", True))
    require(anonymous["code"] == "UNAUTHORIZED", "The exporter admitted an unauthenticated request")
    denied = json.loads(api("c", route + "/backup", True, dict(body, expectedRevision=str(uuid.uuid4())),
                            "stale_offline_configuration", True))
    require(denied["code"] == "REVISION_CHANGED", "The exporter accepted a stale task revision")
    reused = json.loads(api("c", route + "/backup", True, dict(body, backupKey=command_key),
                            "reused_recovery_key", True))
    require(reused["code"] == "RATIS_RECOVERY_BACKUP_KEY_REUSED", "The exporter reused the cluster authority key")
    audit = json.loads(api("c", "api/cluster/audit?limit=100", True))
    require(any(event["action"] == "EXPORT_OFFLINE_TASK_CONFIGURATION" and event["taskId"] == "orders"
                for event in audit["events"]), "The offline configuration export was not audited")
    start("a")
    until(lambda: "UP" in api("a", "readyz"), "the original owner returns")
    preview = json.loads(api("c", route + "/backup/validate", True, dict(body, archive=archive),
                             "validate_recovered_configuration"))
    require(preview["migrationRequired"] is False and preview["changedPaths"] == [],
            "The backup did not restore the original configuration and credential values")


def verify_external_jdbc_rolling(original):
    for node in peers:
        start(node)
    until(lambda: all("UP" in api(node, "readyz") for node in peers), "three control voters are ready")
    candidate = dict(original, targets=[dict(original["targets"][0], product="RIVOMESH_PG_TEXT",
                                            connectorKind="JDBC", connectorOptions={"textStorage": "TEXT"})])
    path = "api/tasks/orders"

    def receipt(request):
        result = json.loads(api("c", path + "/control-commands/" + request, True, accept_error=True))
        if result.get("phase") == "FAILED":
            raise AssertionError("Ratis command rejected: " + str(result.get("code")))
        return result.get("phase") == "SUCCEEDED"

    def configuration():
        return json.loads(api("a", path + "/configuration", True))

    def operate(action, request, revision):
        return json.loads(api("c", path + "/actions", True,
                              {"action": action, "expectedOwnerNodeId": "a", "expectedRevision": revision},
                              request, accept_error=True))

    def stop_controller(node):
        pid = docker("exec", names["runtime"], "cat", f"/tmp/{node}.pid")
        docker("exec", names["runtime"], "kill", "-TERM", pid)
        until(lambda: not docker("exec", names["runtime"], "sh", "-c",
              'test ! -e "/proc/$1/cmdline" || tr "\\0" " " < "/proc/$1/cmdline"', "stopped", pid),
              "the original Controller is drained")

    api("c", "api/tasks", True, {"config": candidate, "ownerNodeId": "a"}, "enroll_external_jdbc")
    until(lambda: receipt("enroll_external_jdbc"), "Ratis enrolls the external JDBC target")
    original_config = configuration()
    version = original_config["configurationVersion"]
    version_file = f"/tmp/state/a/config-versions/orders/{version}.yml"
    configuration_digest = docker("exec", names["runtime"], "sha256sum", version_file)
    operate("START", "start_external_jdbc", original_config["revision"])
    until(lambda: rows() == "1:snapshot", "the external provider publishes the initial snapshot")
    require(psql("SELECT data_type FROM information_schema.columns WHERE table_schema='replica' AND column_name='note'")
            == "text", "The PostgreSQL writer did not use the provider's physical type option")
    mysql("INSERT INTO sales.items VALUES(2,'before-rolling')")
    until(lambda: rows() == "1:snapshot,2:before-rolling", "the external provider confirms CDC")
    revision = configuration()["revision"]
    stop_controller("a")
    until(lambda: not worker_pid(), "the shutdown drains the original Worker")
    before = checkpoint()

    provider_nodes.remove("a")
    start("a")
    until(lambda: "UP" in api("a", "readyz"), "the original voter returns without the provider")
    products = json.loads(api("a", "api/connection-products", True))
    require(all(row["id"] != "RIVOMESH_PG_TEXT" for row in products), "The removed provider is still registered")
    operate("START", "missing_external_jdbc", revision)
    mysql("INSERT INTO sales.items VALUES(3,'after-rolling')")
    time.sleep(10)
    require(not worker_pid() and checkpoint() == before,
            "A Controller without the provider started a Worker or advanced the checkpoint")
    print("PASS without the provider the original journal and target receipt stay at the same position", flush=True)
    stop_controller("a")

    provider_nodes.add("a")
    start("a")
    until(lambda: "UP" in api("a", "readyz"), "the original voter returns with the provider installed")
    restored = configuration()
    # API credential placeholders are signed with the mutable action revision.
    require(restored["configurationVersion"] == version
            and docker("exec", names["runtime"], "sha256sum", version_file) == configuration_digest,
            "The stored configuration changed during the rolling replacement")
    operate("START", "restart_external_jdbc", restored["revision"])
    until(lambda: rows() == "1:snapshot,2:before-rolling,3:after-rolling",
          "the original Worker journal replays the transaction through the restored provider", seconds=120)
    after = checkpoint()
    require(after[0] == before[0] and after[1] > before[1] and after[2] == before[2] + 1,
            "The rolling replacement did not preserve the native journal and fence its predecessor")
    print("RATIS_EXTERNAL_JDBC_ROLLING_ACCEPTED artifact=" + hashlib.sha256(jar.read_bytes()).hexdigest()
          + " provider=" + hashlib.sha256(provider.read_bytes()).hexdigest(), flush=True)


def managed_ca_target():
    def openssl(*arguments):
        subprocess.run(("openssl", *map(str, arguments)), check=True, capture_output=True, timeout=20)

    def save(path, body, request):
        reply = json.loads(api("a", path, True, body, request, accept_error=True))
        require("code" not in reply, str(reply.get("code")))
        return reply

    with tempfile.TemporaryDirectory(prefix="rivomesh-ratis-managed-ca-") as temporary:
        directory = Path(temporary)
        for name in ("ca", "unrelated"):
            openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=" + name,
                    "-addext", "basicConstraints=critical,CA:TRUE", "-keyout", directory / (name + ".key"),
                    "-out", directory / (name + ".pem"))
        native = directory / "sink.ext"
        native.write_text("subjectAltName=DNS:sink\nextendedKeyUsage=serverAuth\n")
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=sink",
                "-keyout", directory / "sink.key", "-out", directory / "sink.csr")
        openssl("x509", "-req", "-in", directory / "sink.csr", "-CA", directory / "ca.pem",
                "-CAkey", directory / "ca.key", "-set_serial", "1", "-days", "2", "-extfile", native,
                "-out", directory / "sink.pem")
        for filename in ("sink.key", "sink.pem"):
            docker("cp", str(directory / filename), names["pg"] + ":/tmp/" + filename)
            docker("exec", "-u", "root", names["pg"], "chown", "postgres:postgres", "/tmp/" + filename)
        docker("exec", "-u", "root", names["pg"], "chmod", "600", "/tmp/sink.key")
        psql("ALTER SYSTEM SET ssl_cert_file='/tmp/sink.pem'")
        psql("ALTER SYSTEM SET ssl_key_file='/tmp/sink.key'")
        psql("ALTER SYSTEM SET ssl=on")
        psql("SELECT pg_reload_conf()")

        def content(filename):
            return {"kind":"CA", "name":"worker-ca.pem",
                    "base64":base64.b64encode((directory / filename).read_bytes()).decode("ascii")}

        saved = save("api/managed-files", content("ca.pem"), "upload_managed_worker_ca")
        connection = save("api/connections", {
            "id":"managed-db-sink", "name":"Verified PostgreSQL sink", "product":"POSTGRESQL",
            "endpoint":"jdbc:postgresql://sink:5432/test?sslmode=verify-full&sslrootcert=rivomesh://files/" + saved["id"] + "@1",
            "username":"postgres", "credential":password
        }, "save_managed_worker_sink")
        rotated = save("api/managed-files/" + saved["id"] + "/versions",
                       dict(content("unrelated.pem"), expectedVersion=1), "rotate_managed_worker_ca")
        require(rotated["version"] == 2, "The unrelated CA was not published as version 2")
        original_digest = hashlib.sha256((directory / "ca.pem").read_bytes()).hexdigest()
    bindings = {"targets":{"pg":{"id":connection["id"],"revision":connection["revision"],"role":"SINK"}}}
    return bindings, saved["id"], original_digest


def verify_managed_auto_failover(original):
    for peer in ("data-a", "data-b", "data-c"):
        start_data_peer(peer)
    for node in ("a", "b", "c"):
        start(node)
    until(lambda: all("UP" in api(node, "readyz") for node in peers),
          "all control voters are ready, including the voting-only node", seconds=150)
    path = "api/tasks/orders"
    candidate = dict(original, leaseMillis=15000,
                     journal={"mode": "LOCAL", "replicateLocalJournal": True, "automaticFailover": True})

    def receipt(request, node="b"):
        return json.loads(api(node, path + "/control-commands/" + request, True))

    def catalog(node):
        tasks = json.loads(api(node, "api/cluster/tasks", True))["tasks"]
        return next((task for task in tasks if task["id"] == "orders"), {})

    def owner(node, expected):
        task = catalog(node)
        return task.get("ownerNodeId") == expected and not task["placementPending"]

    def metric_history(node, assignment=None, subscription=None):
        metrics_path = path + "/metrics?metric=pending_transactions&days=1"
        if assignment is not None:
            metrics_path += "&assignment=" + str(uuid.UUID(assignment))
        if subscription is not None:
            metrics_path += "&subscription=" + subscription
        return json.loads(api(node, metrics_path, True, accept_error=True, timeout=12))

    def policy(action, request, node=None):
        path = "api/cluster/execution"
        revision = json.loads(api("c", path, True))["revision"]
        body = {"action": action, "expectedRevision": revision}
        if node:
            body["nodeId"] = node
        require(json.loads(api("c", path, True, body, request))["status"] == "COMMITTED",
                "Execution policy did not commit")

    def stop_owner(node):
        if args.isolated_controllers:
            container = runtime_container(node)
            docker("kill", "--signal", "KILL", container)
            require(docker("inspect", "--format", "{{.State.Running}}/{{.State.Pid}}", container) == "false/0",
                    f"Controller or data peer on simulated host {node} might still be running")
            print(f"PASS simulated host {node} is offline with its Controller, Worker and data peer", flush=True)
        else:
            stop_fixture_process(node)
            until(lambda: not worker_pid(node), f"the failed Controller {node} leaves no orphan Worker")
            discard_local_journal(node)

    def discard_local_journal(node):
        docker("exec", runtime_container(node), "mv", f"/tmp/state/{node}/journals/orders",
               f"/tmp/lost-{node}-journal")

    def verify_pinned_ca(node):
        if args.with_managed_ca:
            content = json.loads(api(node, f"api/managed-files/{ca_id}/versions/1", True))
            require(hashlib.sha256(base64.b64decode(content["base64"], validate=True)).hexdigest() == ca_digest,
                    f"The pinned CA was unavailable or changed on node {node}")
            print(f"PASS node {node} reads the original pinned CA from the surviving quorum", flush=True)

    enrollment = {"config": candidate, "ownerNodeId": "a"}
    if args.with_managed_ca:
        bindings, ca_id, ca_digest = managed_ca_target()
        enrollment["bindings"] = bindings
    api("c", "api/tasks", True, enrollment, "enroll_automatic_task")
    until(lambda: receipt("enroll_automatic_task")["phase"] == "SUCCEEDED", "Ratis enrolls the recoverable task")
    revision = json.loads(api("a", path, True))["revision"]
    api("c", path + "/actions", True,
        {"action": "START", "expectedOwnerNodeId": "a", "expectedRevision": revision}, "start_automatic_task")
    until(lambda: rows() == "1:snapshot" and worker_pid(), "the original automatic Worker publishes its native snapshot", seconds=180)
    mysql("INSERT INTO sales.items VALUES(2,'before-owner-loss')")
    until(lambda: rows() == "1:snapshot,2:before-owner-loss", "the source owner confirms the first CDC transaction")
    initial = checkpoint()
    prior_metrics = {}
    subscription_id = candidate["targets"][0]["id"]
    if args.verify_assignment_metrics:
        for scope in (None, subscription_id):
            def initial_series():
                result = metric_history("c", subscription=scope)
                if (result.get("nodeId") != "a" or result.get("seriesProvenance") != "OWNER_ASSIGNMENT"
                        or not result.get("buckets")):
                    return False
                prior_metrics[scope] = {item["start"] for item in result["buckets"]}
                return True

            until(initial_series, "the original owner records " + ("subscription" if scope else "task") + " samples",
                  seconds=100)
    capacity = dict(original, pipelineId="capacity", nodeId="b",
                    source=dict(original["source"], serverId=19333),
                    targets=[dict(original["targets"][0], metadataSchema="capacity_meta", mappings={"sales":"capacity_replica"})])
    api("c", "api/tasks", True, {"config": capacity, "ownerNodeId": "b"}, "create_capacity_task")
    capacity_path = "api/tasks/capacity"

    def capacity_action(action, request):
        revision = json.loads(api("b", capacity_path, True))["revision"]
        return api("c", capacity_path + "/actions", True,
                   {"action":action,"expectedRevision":revision,"expectedOwnerNodeId":"b"}, request)

    until(lambda: json.loads(api("c", capacity_path + "/control-commands/create_capacity_task", True))["phase"] == "SUCCEEDED",
          "the backup executor registers a competing capacity task")
    capacity_action("START", "consume_backup_capacity")
    until(lambda: worker_pid("b","capacity"), "the backup executor fills its single Worker slot")

    policy("PAUSE_NODE", "pause_automatic_owner", "a")
    until(lambda: not worker_pid(), "intentional node hold stops the original Worker")
    stop_owner("a")
    mysql("INSERT INTO sales.items VALUES(3,'after-first-owner-loss')")

    def old_expired():
        nodes = json.loads(api("c","api/nodes",True))["nodes"]
        return any(node["id"] == "a" and node["state"] != "HEALTHY" for node in nodes)

    until(old_expired, "the old owner lease expires")
    require(owner("c", "a") and not worker_pid("b") and checkpoint() == initial,
            "An intentional node hold allowed automatic migration")
    policy("STOP_ALL", "stop_all_automatic_tasks")
    policy("RESUME_NODE", "resume_automatic_owner", "a")
    require(owner("c", "a") and not worker_pid("b") and checkpoint() == initial,
            "Removing a node pause bypassed the cluster hold")
    policy("PAUSE_NODE", "retain_pause_until_capacity_check", "a")
    policy("RESUME_ALL", "resume_all_automatic_tasks")
    until(lambda: worker_pid("b","capacity"), "the unrelated task resumes when the cluster hold is released")
    policy("RESUME_NODE", "allow_automatic_capacity_check", "a")
    time.sleep(5)
    require(owner("c", "a") and not worker_pid("b") and worker_pid("b","capacity") and checkpoint() == initial,
            "Automatic migration exceeded the candidate's Worker capacity")
    print("PASS automatic migration waits while the candidate has no capacity", flush=True)
    for peer in ("data-b","data-c"):
        stop_fixture_process(peer)
    capacity_action("STOP", "release_backup_capacity")
    until(lambda: not worker_pid("b","capacity"), "the backup executor releases its Worker slot")
    time.sleep(5)
    require(owner("c","a") and not worker_pid("b") and checkpoint() == initial,
            "Automatic migration proceeded without a data majority")
    print("PASS the control majority leaves ownership unchanged without a data majority", flush=True)
    for peer in ("data-b","data-c"):
        start_data_peer(peer)
    until(lambda: owner("c","b"), "another Controller materializes the committed task configuration", seconds=140)
    until(lambda: rows() == "1:snapshot,2:before-owner-loss,3:after-first-owner-loss" and worker_pid("b"),
          "the new owner restores the independent journal and delivers the pending transaction", seconds=180)
    verify_pinned_ca("b")
    relocated = checkpoint()
    require(relocated[0] == initial[0] and relocated[1] > initial[1] and relocated[2] == initial[2] + 1,
            "Automatic migration did not preserve the journal generation and advance the target writer fence")

    prior_assignment = {}
    if args.verify_assignment_metrics:
        def new_series():
            result = metric_history("c")
            assignments = [item for item in result.get("priorAssignments", []) if item["nodeId"] == "a"]
            if (result.get("nodeId") != "b" or result.get("seriesProvenance") != "OWNER_ASSIGNMENT"
                    or not result.get("buckets") or len(assignments) != 1):
                return False
            prior_assignment.update(assignments[0])
            return True

        until(new_series, "the replacement owner records a new series and advertises the original assignment", seconds=100)
        unavailable = metric_history("c", prior_assignment["id"])
        require(unavailable.get("code") == "WORKSPACE_METRICS_NODE_UNAVAILABLE" and not unavailable.get("buckets"),
                "An offline predecessor must report a gap and cannot return another owner's history")

    if args.isolated_controllers:
        docker("start", runtime_container("a"))
        discard_local_journal("a")
        start_data_peer("data-a")
    start("a")
    until(lambda: "UP" in api("a","readyz"), "the original controller returns with stale local task state")
    mysql("INSERT INTO sales.items VALUES(4,'after-old-owner-returns')")
    until(lambda: psql("SELECT count(*) FROM replica.items WHERE id=4") == "1", "the current owner keeps delivering after the old node returns")
    retained = checkpoint()
    require(not worker_pid() and retained[0] == relocated[0] and retained[1] == relocated[1] and retained[2] == relocated[2] + 1,
            "The returned former controller launched a second writer")
    if args.verify_assignment_metrics:
        for scope, observed in prior_metrics.items():
            def retained_series():
                result = metric_history("c", prior_assignment["id"], scope)
                buckets = {item["start"] for item in result.get("buckets", [])}
                return result.get("coverage") == "PRIOR_ASSIGNMENT" and result.get("nodeId") == "a" and observed <= buckets

            until(retained_series, "the former owner serves its original " + ("subscription" if scope else "task") + " series")

    require(bool(worker_pid("b")), "The active Worker is missing before the second owner failure")
    stop_owner("b")
    mysql("INSERT INTO sales.items VALUES(5,'after-second-owner-loss')")
    until(lambda: owner("c","a"), "the surviving Controller reclaims the task after a second owner failure", seconds=150)
    until(lambda: psql("SELECT count(*) FROM replica.items WHERE id=5") == "1",
          "the twice-recovered task advances its native checkpoint", seconds=180)
    verify_pinned_ca("a")
    final = checkpoint()
    require(final[0] == retained[0] and final[1] > retained[1] and final[2] == retained[2] + 1 and not worker_pid("c"),
            "Repeated failover changed the data generation, repeated a transaction, or scheduled a voting-only node")
    audit = json.loads(api("c", "api/cluster/audit?limit=100", True))
    moves = [event["subjectId"] for event in audit["events"] if event["action"] == "AUTOMATIC_TASK_FAILOVER"]
    require(sorted(moves) == ["a", "b"], "The shared audit omitted a completed failover")
    require(rows() == "1:snapshot,2:before-owner-loss,3:after-first-owner-loss,4:after-old-owner-returns,5:after-second-owner-loss",
            "The destination did not retain exactly the five expected rows")
    print(f"PASS both failovers are audited and five target rows retain one journal generation "
          f"with checkpoint {initial[2]} -> {final[2]}", flush=True)


def verify_managed_data_restore():
    for member in ("data-a", "data-b", "data-c"):
        start_data_peer(member)
    start("a")
    until(lambda: rows() == "1:snapshot", "the managed replica publishes its original snapshot", seconds=150)
    mysql("INSERT INTO sales.items VALUES(2,'before-journal-loss')")
    until(lambda: rows() == "1:snapshot,2:before-journal-loss", "the managed Worker confirms a replicated CDC transaction")
    before = checkpoint()
    process = worker_pid()
    require(process.isdigit(), "The replicated Worker must be managed by the console process")
    kill_process(docker("exec", names["runtime"], "cat", "/tmp/a.pid"))
    until(lambda: not worker_pid(), "the original managed Worker exits after the controller dies")
    docker("exec", names["runtime"], "mv", "/tmp/state/a/journals/orders", "/tmp/unavailable-managed-journal")
    mysql("INSERT INTO sales.items VALUES(3,'after-journal-loss')")
    start("a")
    until(lambda: rows() == "1:snapshot,2:before-journal-loss,3:after-journal-loss",
          "the same task owner restores the replicated journal and continues CDC", seconds=180)
    after = checkpoint()
    require(after[0] == before[0] and after[1] > before[1] and after[2] == before[2] + 1,
            "Managed recovery changed the journal generation or skipped a retained transaction")
    docker("exec", names["runtime"], "test", "-f", "/tmp/state/a/journals/orders/rivomesh.mv.db")


def verify_replicated_delivery():
    key = base64.b64encode(secrets.token_bytes(32)).decode()
    pipeline = "/fixture/orders-a.yaml"
    processes = []

    def stop(name, force=False):
        docker("exec", names["runtime"], "bash", "-c", 'kill "$2" "$(cat /tmp/$1.pid)" 2>/dev/null || true',
               "stop-replica", name, "-KILL" if force else "-TERM")

    def launch(label, *command):
        script = ('echo $$ >/tmp/"$1".pid; log=/tmp/"$1".log; shift; '
                  'IFS= read -r RATIS_ARCHIVE_KEY; export RATIS_ARCHIVE_KEY; '
                  'exec java -Xmx256m -XX:ActiveProcessorCount=2 -jar /candidate.jar "$@" >"$log" 2>&1')
        process = subprocess.Popen(("docker", "exec", "-i", names["runtime"], "bash", "-ec", script, "archive", label, *command),
                                   stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, text=True)
        process.stdin.write(key + "\n")
        process.stdin.close()
        processes.append(process)
        return process

    def call(*command, timeout=35):
        return docker("exec", "-i", names["runtime"], "bash", "-ec",
                      'IFS= read -r RATIS_ARCHIVE_KEY; export RATIS_ARCHIVE_KEY; exec java "$@"',
                      "archive-command", "-Xmx128m", "-XX:ActiveProcessorCount=2",
                      "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn", "-jar", "/candidate.jar", *command,
                      stdin=key + "\n", timeout=timeout)

    def head():
        return json.loads(call("ratis-data-head", "/fixture/data-c.json", "orders"))

    try:
        for member in ("data-a", "data-b", "data-c"):
            start_data_peer(member)
        if args.data_failover:
            writer = launch("supervised-a", "ratis-data-supervise", "/fixture/data-a.json", pipeline)
            until(lambda: rows() == "1:snapshot", "first supervised writer applies the native snapshot", seconds=120)
            mysql("INSERT INTO sales.items VALUES(33,'before-volume-loss')")
            until(lambda: rows() == "1:snapshot,33:before-volume-loss",
                  "first supervised writer confirms its native transaction", seconds=120)
            before = checkpoint()
            previous = head()
            require(previous is not None and previous["generation"] == before[0]
                    and previous["capturedSequence"] >= before[2], "Before-loss receipt is absent from data quorum")
            standby = launch("supervised-b", "ratis-data-supervise", "/fixture/data-b.json", "/fixture/orders-b.yaml")
            until(lambda: docker("exec", names["runtime"], "test", "-f", "/tmp/supervised-b.pid") == "",
                  "second supervisor is running as a candidate")
            require(checkpoint() == before, "Standby changed checkpoint while the writer is active")
            stop("data-c", force=True)
            stop("supervised-a", force=True)
            writer.wait(timeout=20)
            docker("exec", names["runtime"], "mv", "/tmp/state/a/journals/orders", "/tmp/unavailable-original-journal")
            mysql("INSERT INTO sales.items VALUES(34,'automatically-resumed')")
            def recovered():
                if standby.poll() is not None:
                    raise ValueError(docker("exec", names["runtime"], "tail", "-14", "/tmp/supervised-b.log"))
                return rows() == "1:snapshot,33:before-volume-loss,34:automatically-resumed"
            until(recovered, "standby acquires a committed writer lease and resumes from a separate volume", seconds=150)
            after = checkpoint()
            require(after[0] == before[0] and after[1] > before[1] and after[2] == before[2] + 1,
                    "Automated failover changed generation or skipped a transaction")
            docker("exec", names["runtime"], "test", "-f", "/tmp/state/b/journals/orders/rivomesh.mv.db")
            docker("exec", names["runtime"], "test", "!", "-d", "/tmp/state/a/journals/orders")
            launch("returned-a", "ratis-data-supervise", "/fixture/data-a.json", pipeline)
            mysql("INSERT INTO sales.items VALUES(35,'after-original-rejoins')")
            until(lambda: rows() == "1:snapshot,33:before-volume-loss,34:automatically-resumed,35:after-original-rejoins",
                  "new writer retains its native fence after the former owner returns", seconds=120)
            final = checkpoint()
            require(final[0] == after[0] and final[1] == after[1] and final[2] == after[2] + 1,
                    "Returned owner advanced the target epoch or delivered a duplicate")
            print("PASS supervised CDC keeps the same generation after loss of the original worker and journal volume", flush=True)

            stop("supervised-b", force=True)
            standby.wait(timeout=20)
            docker("exec", names["runtime"], "mv", "/tmp/state/b/journals/orders", "/tmp/unavailable-second-journal")
            mysql("INSERT INTO sales.items VALUES(36,'second-volume-loss')")
            until(lambda: rows() == "1:snapshot,33:before-volume-loss,34:automatically-resumed,35:after-original-rejoins,36:second-volume-loss",
                  "surviving data majority permits a second automatic takeover after another volume loss", seconds=150)
            repeated = checkpoint()
            require(repeated[0] == final[0] and repeated[1] > final[1] and repeated[2] == final[2] + 1,
                    "Repeated takeover changed the journal generation or failed to advance exactly one source event")
            return
        original = launch("original", "run", pipeline)
        until(lambda: rows() == "1:snapshot", "native snapshot applies before data replica enrollment", seconds=120)
        base = checkpoint()
        observer = launch("follower", "ratis-data-follow", "/fixture/data-a.json", pipeline, "5")
        mysql("INSERT INTO sales.items VALUES(9,'mirrored-while-running')")
        def mirroring():
            if observer.poll() is not None:
                raise ValueError(docker("exec", names["runtime"], "tail", "-12", "/tmp/follower.log"))
            current = head()
            return current is not None and current["generation"] == base[0] and current["capturedSequence"] >= 1
        until(mirroring, "online publisher captures while the native CDC worker is running", seconds=120)
        until(lambda: "9:mirrored-while-running" in rows(), "native CDC delivers the mirrored transaction")
        stop("follower")
        observer.wait(timeout=20)
        stop("original")
        original.wait(timeout=20)
        standalone = launch("replicated", "ratis-data-run", "/fixture/data-a.json", pipeline)
        def new_epoch():
            if standalone.poll() is not None:
                raise ValueError(docker("exec", names["runtime"], "tail", "-12", "/tmp/replicated.log"))
            current = head()
            return current is not None and current["journalEpoch"] > base[1] and checkpoint()[1] > base[1]
        until(new_epoch, "synchronous worker commits its fresh journal lease to the separate data group", seconds=120)
        prior = checkpoint()
        stop("data-b", force=True)
        stop("data-c", force=True)
        mysql("INSERT INTO sales.items VALUES(10,'held-until-replica-quorum')")
        time.sleep(8)
        minority = checkpoint()
        visible = rows()
        require(minority[0] == prior[0] and minority[2] == prior[2] and "10:held-until-replica-quorum" not in visible,
                f"The target delivered without a data majority. Prior checkpoint={prior}, current={minority}")
        start_data_peer("data-b")
        until(lambda: "10:held-until-replica-quorum" in rows(),
              "target catches up at the retained offset after recovering the data majority", seconds=150)
        after = checkpoint()
        retained = head()
        require(after[0] == prior[0] and after[2] == prior[2] + 1 and retained["capturedSequence"] >= after[2],
                "Confirmed target delivery is missing from the independent data archive")
        print("PASS synchronous data archive gate retains the source and target commit sequence", flush=True)
    except Exception:
        for name in ("original", "follower", "replicated", "supervised-a", "supervised-b", "returned-a", "data-a", "data-b", "data-c"):
            try:
                print(docker("exec", names["runtime"], "tail", "-14", f"/tmp/{name}.log"), file=sys.stderr)
            except RuntimeError:
                pass
        raise
    finally:
        for name in ("original", "follower", "replicated", "supervised-a", "supervised-b", "returned-a"):
            try: stop(name)
            except RuntimeError: pass
        for process in processes:
            if process.poll() is None:
                try: process.wait(timeout=6)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def publish_node_settings(config):
    path = "api/nodes/b/settings"
    prior = None

    def observe():
        nonlocal prior
        prior = json.loads(api("c", path, True))
        return prior.get("active") and prior.get("effective")

    until(observe, "a remote entry loads current runtime settings")
    revision = prior["revision"]
    capacity = prior["effective"]["maxRunningTasks"] + 1
    browser_entry = {"publicOrigin": "https://mesh.example.test", "secureCookie": True}
    settings = dict(prior["effective"], maxRunningTasks=capacity)
    request = "publish_node_settings"
    payload = {"expectedRevision": revision, "settings": settings}
    denied = json.loads(api("a", path+"/validate", False, payload, request, True))
    require(denied.get("code") == "UNAUTHORIZED", "Unauthenticated settings preview was allowed")
    legacy = dict(payload, settings=dict(settings, browserEntry=browser_entry))
    require(json.loads(api("a", path+"/validate", True, legacy, request, True)).get("code") == "FORBIDDEN",
            "A node-specific change could override cluster public access")
    access = "api/session/browser-entry"
    browser = dict(browser_entry, expectedRevision="", allowInsecureHttp=False)
    invalid = dict(browser, publicOrigin="http://127.0.0.1:8080", secureCookie=False)
    refused = json.loads(api("a", access+"/validate", True, invalid, request, True))
    require(refused.get("code") == "RATIS_SETTINGS_BROWSER_ENTRY_INVALID", "Cluster accepted HTTP without confirmation")
    callback = browser_entry["publicOrigin"] + "/auth/oidc/callback"
    preview = json.loads(api("a", access+"/validate", True, browser, request))
    require(preview.get("callbackUrl") == callback, "Preview did not show the future callback")
    operation = "publish_cluster_browser"
    publication = json.loads(api("a", access, True, browser, operation, method="PUT"))
    require(publication == json.loads(api("c", access, True, browser, operation, method="PUT")),
            "Browser release was not idempotent across nodes")
    require(json.loads(api("a", access+"/validate", True, browser, request, True)).get("code") == "RATIS_SETTINGS_CHANGED",
            "The old browser revision was accepted")
    def staged_browser():
        rows = json.loads(api("c", access, True))["nodes"]
        return len(rows) == 3 and all(row["phase"] == "RESTART_REQUIRED" for row in rows)
    until(staged_browser, "all voters stage one global browser publication")
    assessment = json.loads(api("a", path+"/validate", True, payload, request))
    require(assessment["phase"] == "VALIDATED" and assessment["requiresRestart"], "Settings preview skipped restart review")
    committed = json.loads(api("c", path, True, payload, request, accept_error=True, method="PUT"))
    require(committed.get("phase") == "PUBLISHED", "Settings change lacked its committed receipt: "+str(committed.get("code")))
    require(committed == json.loads(api("a", path, True, payload, request, method="PUT")),
            "The settings receipt differed across entries")
    stale = json.loads(api("a", path+"/validate", True, payload, request, True))
    require(stale.get("code") == "RATIS_SETTINGS_CHANGED", "The stale baseline allowed another settings publication")

    def staged():
        current = json.loads(api("a", path, True))
        return current.get("phase") == "RESTART_REQUIRED" and current.get("revision") == committed["revision"]

    until(staged, "voter saves the reviewed settings to its original volume before restart")
    staged_state = json.loads(api("a", path, True))
    require(staged_state["effective"]["maxRunningTasks"] == capacity - 1
            and staged_state.get("browserEntry") == prior.get("browserEntry")
            and "browserEntry" not in staged_state["published"],
            "Runtime or browser settings changed before the planned restart")
    docker("exec", names["runtime"], "bash", "-c", 'kill -TERM "$(cat /tmp/b.pid)"')
    until(lambda: docker("exec", names["runtime"], "bash", "-c",
                         'pid=$(cat /tmp/b.pid); if [[ -r /proc/$pid/cmdline ]] && IFS= read -r -d "" exe </proc/$pid/cmdline; then echo running; else echo stopped; fi') == "stopped",
          "the selected voter finishes a graceful restart")
    start("b")

    def applied():
        current = json.loads(api("a", path, True))
        return current.get("phase") == "APPLIED" and current.get("revision") == committed["revision"] \
            and current["effective"]["maxRunningTasks"] == capacity \
            and current.get("browserEntry") == browser_entry and current.get("callbackUrl") == callback

    until(applied, "the chosen voter applies the approved settings after restart")
    overview = json.loads(api("c", "api/nodes", True))
    require(next(node["runningCapacity"] for node in overview["nodes"] if node["id"] == "b") == capacity,
            "The agreed settings do not match the controller's actual capacity")
    audit = json.loads(api("c", "api/cluster/audit", True))
    require(any(event["action"] == "RATIS_NODE_SETTINGS" and event.get("subjectId") == "b"
                and event.get("correlation") == committed["revision"] for event in audit["events"]),
            "The settings publication did not produce a shared audit record")
    print("PASS setting publication, staging, restart and runtime observation agree across entries", flush=True)
    deployment = json.loads(api("a", path, True))["deployment"]
    startup_file = config / "b.json"
    candidate = json.loads(startup_file.read_text())
    candidate["validationArchiveDirectory"] = "/tmp/state/b/report-archive"
    document = json.dumps(candidate)
    args = {"yaml": document, "expectedDigest": deployment["activeDigest"], "expectedPublishedDigest": ""}
    other = json.loads(document)
    other["cluster"]["id"] = "unexpected-cluster"
    denied = json.loads(api("c", path+"/deployment/validate", True, dict(args, yaml=json.dumps(other)),
                            "wrong_cluster_profile", True))
    require(denied.get("code") == "RATIS_SETTINGS_DEPLOYMENT_AUTHORITY_CHANGED", "Foreign deployment profile was accepted")
    review = json.loads(api("c", path+"/deployment/validate", True, args, "deployment_review"))
    require(review["phase"] == "VALIDATED" and not review["matchesActive"], "Deployment preview skipped file validation")
    operation = "publish_deployment_profile"
    publication = json.loads(api("a", path+"/deployment", True, args, operation, accept_error=True, method="PUT"))
    require(publication.get("phase") == "PUBLISHED" and publication.get("digest") == review["digest"],
            "Deployment profile was not published: "+str(publication.get("code")))
    pending = json.loads(api("c", path, True))["deployment"]
    require(pending["phase"] == "PUBLISHED" and pending["publishedDigest"] == publication["digest"]
            and pending["activeDigest"] != publication["digest"], "Deployment was reported before activation")
    docker("exec", names["runtime"], "bash", "-c", 'kill -TERM "$(cat /tmp/b.pid)"')
    until(lambda: docker("exec", names["runtime"], "bash", "-c",
                         'pid=$(cat /tmp/b.pid); if [[ -r /proc/$pid/cmdline ]] && IFS= read -r -d "" exe </proc/$pid/cmdline; then echo running; else echo stopped; fi') == "stopped",
          "destination voter stops before loading its reviewed deployment profile")
    startup_file.write_text(document)
    start("b")
    def deployment_applied():
        current = json.loads(api("c", path, True))
        profile = current.get("deployment", {})
        return profile.get("phase") == "APPLIED" and profile.get("publishedDigest") == publication["digest"] \
            and current["validationArchiveConfigured"]
    until(deployment_applied, "the exact reviewed deployment file reports applied after restart")
    audit = json.loads(api("c", "api/cluster/audit", True))
    require(any(event["action"] == "RATIS_DEPLOYMENT_PROFILE" and event.get("subjectId") == "b"
                and event.get("correlation") == publication["digest"] for event in audit["events"]),
            "Deployment publication did not produce a shared audit record")
    print("PASS published deployment revision and active fingerprint match across entries", flush=True)



def coordinated_backup(config):
    key = base64.b64encode(secrets.token_bytes(32)).decode()
    backup_path = "api/nodes/recovery-backup"
    backup_file = config / "node-a-recovery.json"
    backup = None

    def fetch():
        nonlocal backup
        backup = json.loads(api("b", backup_path, True, {"nodeId": "a", "backupKey": key}, "node_recovery_export"))
        return backup.get("nodeId") == "a"

    until(fetch, "another entry exports the execution node's encrypted configuration")
    encoded = json.dumps(backup)
    require(all(secret not in encoded for secret in (key, token, password, command_key)), "Backup reveals a secret")
    body = {"bundle": backup, "backupKey": key}
    summary = json.loads(api("c", backup_path+"/preview", True, body, "node_recovery_preview"))
    owner_id = docker("exec", names["runtime"], "cat", "/tmp/state/a/owner-directory-id")
    require(summary["volumeOwner"] == owner_id and int(summary["appliedIndex"]) > 0
            and summary["workerSecretNames"] == ["RATIS_FIXTURE_PASSWORD"], "Recovery dependency inventory differs")
    require(password not in json.dumps(summary) and command_key not in json.dumps(summary), "Preview reveals a secret")
    rejected = json.loads(api("c", backup_path+"/preview", True, dict(body, backupKey=command_key),
                              "node_recovery_invalid_key", True))
    require(rejected.get("code") == "RATIS_RECOVERY_BUNDLE_AUTHENTICATION_FAILED", "Wrong key opened a backup")
    unauthenticated = json.loads(api("c", backup_path, False, {"nodeId": "a", "backupKey": key},
                                     "node_recovery_unauthenticated", True))
    require(unauthenticated.get("code") == "UNAUTHORIZED", "Unauthenticated node backup was allowed")
    backup_file.write_text(encoded)
    print("PASS a third entry previews dependency names and rejects the wrong key", flush=True)
    return key


def restore_config(key, volume, output):
    command = ["docker", "exec", "-it", names["runtime"], "java", "-Xmx96m", "-jar", "/candidate.jar",
               "restore-ratis-node-config", "/fixture/node-a-recovery.json", volume, "/tmp/tasks/a", output]
    master, terminal = pty.openpty()
    process = subprocess.Popen(command, stdin=terminal, stdout=terminal, stderr=terminal)
    os.close(terminal)
    result = bytearray()
    sent = False
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if not select.select([master], [], [], 0.1)[0]:
                if process.poll() is not None:
                    break
                continue
            try:
                output = os.read(master, 8192)
            except OSError:
                break
            if not output:
                break
            result.extend(output)
            if not sent and b"Backup encryption key:" in result:
                os.write(master, (key + "\n").encode())
                sent = True
        return process.wait(timeout=3), result.decode(errors="replace")
    finally:
        os.close(master)
        if process.poll() is None:
            process.kill()
            process.wait()


def restore_evidence_volume(config, evidence, key):
    for node in ("b", "c"):
        docker("exec", names["runtime"], "bash", "-c", f'kill -TERM "$(cat /tmp/{node}.pid)"')
    def controllers_stopped():
        return docker("exec", names["runtime"], "bash", "-c",
                      """for node in b c; do
                           pid=$(cat /tmp/$node.pid)
                           if IFS= read -r -d '' exe 2>/dev/null </proc/$pid/cmdline && [[ "${exe##*/}" == java ]]; then exit 1; fi
                         done
                         echo stopped""") == "stopped"
    until(controllers_stopped, "remaining controllers close their state before the volume backup")
    docker("exec", names["runtime"], "cp", "-a", "/tmp/tasks", "/tmp/state/task-volume")
    old_checkpoint = checkpoint()
    docker("rm", "-f", names["runtime"])
    docker("volume", "create", restored_volume)
    docker("run", "--rm", "--user", "0", "--entrypoint", "bash",
           "--mount", f"type=volume,source={state_volume},target=/original,readonly",
           "--mount", f"type=volume,source={restored_volume},target=/restored", image, "-ec",
           "cp -a /original/. /restored/ && chown --reference=/original /restored && chmod --reference=/original /restored")
    start_runtime(config, restored_volume, restored=True)
    docker("exec", names["runtime"], "bash", "-ec", "cp -a /tmp/state/task-volume/. /tmp/tasks/")
    code, rejected = restore_config(key, "/tmp/state/b", "/tmp/wrong-config")
    require(code != 0 and "RATIS_RECOVERY_VOLUME_IDENTITY_CHANGED" in rejected, "A different volume accepted the backup")
    code, result = restore_config(key, "/tmp/state/a", "/tmp/recovered-config")
    require(code == 0 and "RATIS_NODE_CONFIGURATION_RESTORED" in result, "Offline CLI did not recover the profile")
    require(password not in result and key not in result and token not in result, "Offline CLI printed a secret")
    document = json.loads(docker("exec", names["runtime"], "cat", "/tmp/recovered-config/platform.json"))
    require(document["autoStart"] is False and document["workerEnvironmentFile"] == "worker-environment.json",
            "Recovered profile did not preserve explicit secret grants or disabled startup")
    require(docker("exec", names["runtime"], "stat", "-c", "%a", "/tmp/recovered-config/worker-environment.json") == "600",
            "Restored worker dependency permissions expose credentials")
    start("a", "/tmp/recovered-config/platform.json")
    for node in ("b", "c"):
        start(node)
    until(lambda: all("UP" in api(node, "readyz") for node in ("a", "b", "c")),
          "three controllers recover on a distinct Docker volume")
    path, body, original = evidence
    until(lambda: json.loads(api("c", path, True, body, "raw_evidence_after_restore")) == original,
          "raw failure evidence is unchanged after restoring the original authority on a new volume")
    start_task("a", "restart_after_node_archive")
    mysql("INSERT INTO sales.items VALUES(100,'after-node-restore')")
    until(lambda: "100:after-node-restore" in rows(), "CDC launches from the restored secret and sends new transactions")
    require(checkpoint()[0] == old_checkpoint[0], "Restored runtime changed the task journal generation")
    print("PASS node configuration, original volume identity, credentials and checkpoint recover together", flush=True)


def capacity():
    transactions = 50
    rounds = 3
    baseline = checkpoint()
    samples = []
    artifact = None
    with jar.open("rb") as packaged:
        artifact = hashlib.file_digest(packaged, "sha256").hexdigest()
    for cycle in range(rounds):
        first = cycle * transactions + 2
        maximum = first + transactions - 1
        statements = [f"INSERT INTO sales.items VALUES({row},'capacity-{row}')" for row in range(first, maximum + 1)]
        started = time.monotonic()
        mysql("; ".join(statements))
        submitted = time.monotonic()
        expected_sequence = baseline[2] + (cycle + 1) * transactions
        def delivered():
            actual = checkpoint()
            if actual[0] != baseline[0] or actual[2] > expected_sequence:
                raise ValueError("Capacity sample changed journal generation or target order")
            return actual[2] == expected_sequence
        until(delivered, f"capacity batch {cycle+1} advances the exact checkpoint", seconds=180)
        elapsed = time.monotonic() - started
        require(psql("SELECT count(*) FROM replica.items "
                     f"WHERE id BETWEEN {first} AND {maximum} AND note='capacity-' || id::text") == str(transactions),
                "Native target rows differ from the capacity sample")
        usage = docker("stats", "--no-stream", "--format", "{{json .}}", *names.values())
        samples.append({"transactions": transactions, "sourceSubmitMillis": round((submitted - started)*1000, 2),
                        "endToEndMillis": round(elapsed*1000, 2), "transactionsPerSecond": round(transactions/elapsed, 2),
                        "resources": [json.loads(row) for row in usage.splitlines()]})
    report = {"artifactSha256": artifact, "runtimeMemory": args.runtime_memory,
              "runtimeProcessorsPerController": args.runtime_processors, "votingControllers": 3, "workerHeapMiB": args.worker_heap, "controllerHeapMiB": args.controller_heap,
              "hardware": docker("info", "--format", "cpus={{.NCPU}} memoryBytes={{.MemTotal}} architecture={{.Architecture}}"),
              "workload": "MySQL source and PostgreSQL sink on one Docker host. 3 serial batches of 50 one-row commits.",
              "rows": rounds * transactions + 1, "samples": samples}
    with args.capacity_report.open("x") as output:
        json.dump(report, output, indent=2)
        output.write("\n")
    print(f"PASS measured {rounds * transactions} native transactions with exact target checkpoints", flush=True)


def verify_catalog_structure():
    path = "api/tasks/orders"
    revision = json.loads(api("a", path, True))["revision"]
    psql("ALTER TABLE replica.items ADD CONSTRAINT positive_id CHECK (id > 0)")

    def structure(selection):
        return json.loads(api("b", path + "/structure", True,
                              {"selection": selection, "expectedRevision": revision},
                              "structure_fixture"))
    scope = structure({})
    require(scope["configuration"]["source"]["namespaces"] == ["sales"], "The configured namespace was not reported")
    require(structure({"namespace": "sales"})["tables"] == ["items"], "Live MySQL table catalog differs")
    target_structure = structure({"target": "pg", "namespace": "replica", "table": "items"})
    require(target_structure["ownerNodeId"] == "a" and target_structure["observedAt"],
            "The structure read did not run on the physical task owner")
    require([column["name"] for column in target_structure["table"]["columns"]] == ["id", "note"]
            and target_structure["table"]["primaryKeys"][0]["column"] == "id", "Live PostgreSQL columns or key differ")
    print("PASS live source and target structure routed from a second entry", flush=True)

    constraints = target_structure["table"]["constraints"]
    require({"name": "positive_id", "type": "CHECK"} in constraints, "The PostgreSQL check constraint was not observed")
    refused = json.loads(api("c", path + "/structure", True,
                              {"selection": {"namespace": "information_schema"}, "expectedRevision": revision},
                              "structure_outside_scope", accept_error=True))
    require(refused.get("code") == "STRUCTURE_NAMESPACE_NOT_CONFIGURED", "Structure read escaped the configured namespace")

    stopped = json.loads(api("b", path + "/actions", True,
                             {"action": "STOP", "expectedRevision": revision, "expectedOwnerNodeId": "a"},
                             "structure_stop_fixture"))
    require(stopped.get("phase") == "QUEUED", "Unable to stop fixture before source DDL")
    until(lambda: not worker_pid(), "structure fixture stops before source DDL")
    revision = json.loads(api("a", path, True))["revision"]
    extra = [f"orders_{i:02}" for i in range(22)]
    mysql("; ".join(f"CREATE TABLE sales.{table} (id INT PRIMARY KEY)" for table in extra + ["rm3_sink_job"]))
    psql("; ".join(f"CREATE TABLE replica.{table} (id INT PRIMARY KEY)" for table in extra))
    for selection, expected in (({"namespace": "sales"}, ["items", *extra, "rm3_sink_job"]),
                                ({"target": "pg", "namespace": "replica"}, ["items", *extra])):
        first = structure(selection)
        require(first["tables"] == expected[:20] and first.get("next") == expected[19],
                "The native structure first page or cursor differs")
        second = structure(dict(selection, after=first["next"]))
        require(second["tables"] == expected[20:] and second.get("next") is None,
                "The native structure second page differs")
    require(structure({"namespace": "sales", "table": "rm3_sink_job"})["table"]["name"] == "rm3_sink_job",
            "A legitimate source table was mistaken for a target control table")
    print("PASS native table pages and a source table named like a control object", flush=True)


def verify_task_lifecycle():
    path = "api/tasks/orders"

    def view():
        return json.loads(api("a", path, True))

    def command(action, expected, **details):
        request = "fixture_" + action.lower() + "_" + uuid.uuid4().hex[:8]
        body = {"action": action, "expectedRevision": view()["revision"], "expectedOwnerNodeId": "a", **details}
        accepted = json.loads(api("b", path + "/actions", True, body, request))
        require(accepted.get("phase") == "QUEUED", "The other entry did not commit the lifecycle request")
        receipt = path + "/control-commands/" + request
        until(lambda: json.loads(api("c", receipt, True)).get("phase") == "SUCCEEDED", f"{action} is visible at another entry")
        require(json.loads(api("a", receipt, True)).get("code") == expected, "Unexpected lifecycle receipt")
        return request, body

    mysql("INSERT INTO sales.items VALUES(2,'before-archive')")
    until(lambda: rows() == "1:snapshot,2:before-archive", "initial transaction reaches the native target")
    first = checkpoint()
    version = view()["configurationVersion"]
    command("STOP", "LOCAL_STOPPED")
    command("ARCHIVE_TASK", "TASK_ARCHIVED")
    require(view()["desired"] == "ARCHIVED" and not worker_pid(), "The archived task still has a running Worker")
    mysql("INSERT INTO sales.items VALUES(3,'during-archive')")
    require(checkpoint() == first, "The archived task applied new target data")
    command("RESTORE_ARCHIVED_TASK", "TASK_ARCHIVE_RESTORED")
    require(view()["desired"] == "STOPPED" and view()["configurationVersion"] == version,
            "Restore changed the configuration or started the Worker")
    command("START", "START_REQUESTED")
    until(lambda: rows() == "1:snapshot,2:before-archive,3:during-archive", "restore resumes the original native checkpoint")
    restored = checkpoint()
    require(restored[0] == first[0] and restored[2] == first[2] + 1, "Restore changed generation or skipped a transaction")
    command("STOP", "LOCAL_STOPPED")
    command("ARCHIVE_TASK", "TASK_ARCHIVED")
    request, body = command("DELETE_ARCHIVED_TASK", "TASK_DELETED", confirmedTaskId="orders")
    require(json.loads(api("c", path, True, accept_error=True)).get("code") == "TASK_NOT_FOUND", "Deleted task remained visible")
    repeated = json.loads(api("c", path + "/actions", True, body, request))
    require(repeated.get("phase") == "SUCCEEDED", "The deletion request could not be replayed")
    require(checkpoint() == restored and rows() == "1:snapshot,2:before-archive,3:during-archive",
            "Task deletion removed or changed native target state")


def recovery_worker_observation(recovering, started_on):
    result = {}
    try:
        observed = docker("exec", names["runtime"], "bash", "-c", """
            pids=($("$BASH" -c "$3" worker-pid "$1" orders))
            printf 'pids=%s\\n' "${pids[*]}"
            owner="http://127.0.0.1:$2"
            ready=$(curl -sS --max-time 1 "$owner/readyz" 2>/dev/null) || ready='{}'
            printf 'ready=%s\\n' "$ready"
            if [[ "$ready" == *'"UP"'* ]]; then
                task=$(curl -sS --max-time 1 -H "Authorization: Bearer $RIVOMESH_TEST_TOKEN" \\
                            "$owner/api/tasks/orders" 2>/dev/null) || task='{}'
                printf 'task=%s\\n' "$task"
            fi
            tail -n 8 "/tmp/state/$1/logs/orders.log.events" 2>/dev/null || true
        """, "recovery-worker-state", "a", str(ports["a"]), WORKER_PID_SCRIPT, timeout=4)
        for line in observed.splitlines():
            if line.startswith("pids="):
                result["workerPids"] = [int(pid) for pid in line[5:].split() if pid.isdecimal()]
            elif line.startswith("ready="):
                result["ownerReadiness"] = json.loads(line[6:]).get("status", "UNAVAILABLE")
            elif line.startswith("task="):
                task = json.loads(line[5:])
                result["task"] = {key: task[key] for key in ("code", "desired", "workerState", "problem",
                                  "captureLeaseState", "observedAt", "statusAvailable", "workerErrorStage", "workerErrorCode")
                                  if key in task}
                status = task.get("status") or {}
                result["task"]["status"] = {key: status[key] for key in ("phase", "epoch", "captured_sequence",
                                            "covered_sequence", "error_code") if key in status}
            else:
                fields = line.split(" ", 3)
                if len(fields) == 4 and fields[2] in {"CAPTURE_READY", "CAPTURE_FAILURE", "RETRY", "WORKER_EXITED",
                                                     "WORKER_START_FAILED", "WORKER_RESTARTING"}:
                    if datetime.datetime.fromisoformat(fields[1]) >= started_on:
                        result.setdefault("workerEvents", []).append({"at": fields[1], "event": fields[2], "detail": fields[3]})
    except (RuntimeError, ValueError, AttributeError, TypeError):
        result["diagnosticsCode"] = "RECOVERY_WORKER_OBSERVATION_UNAVAILABLE"
    result["observedOn"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    result["elapsedRecoveryMillis"] = round((time.monotonic() - recovering) * 1000, 2)
    return result


@contextmanager
def observe_recovery_worker(recovering, started_on):
    stop = threading.Event()
    observations = []

    def sample():
        # Poll only a slow recovery and keep owner reads off the timed verification path.
        delay = 20
        for _ in range(7):
            if stop.wait(delay):
                return
            observations.append(recovery_worker_observation(recovering, started_on))
            delay = 12

    thread = threading.Thread(target=sample, name="soak-worker-observation", daemon=True)
    thread.start()
    try:
        yield observations
    finally:
        stop.set()
        thread.join()


def target_row_match(maximum):
    return f"id BETWEEN 1 AND {maximum} AND note = CASE WHEN id=1 THEN 'snapshot' ELSE 'soak-' || id::text END"


def report_failed_target(phase, expected=None):
    try:
        # Read rows and receipt in one database snapshot while the Worker may still be advancing.
        matching = "NULL" if expected is None else f"count(*) FILTER (WHERE {target_row_match(expected['rows'])})"
        observation = psql(f"""
            SELECT generation,epoch,stream_seq,counts.total,counts.last_id,counts.matching
            FROM sync_meta.rm_sink_job CROSS JOIN (
                SELECT count(*) AS total, max(id) AS last_id, {matching} AS matching FROM replica.items
            ) AS counts WHERE pipeline_id='orders' AND subscription_id='pg'
        """)
        print(f"Physical target at {phase} (generation|epoch|sequence|rows|max_id|matching_rows):", observation, file=sys.stderr)
        generation, epoch, sequence, rows, max_id, matched = observation.split("|")
        if expected is not None:
            return {"phase": phase, "observedOn": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                    "elapsedRecoveryMillis": round((time.monotonic() - expected["recovering"]) * 1000, 2),
                    "generation": generation, "epoch": int(epoch), "sequence": int(sequence), "rows": int(rows),
                    "maxId": int(max_id) if max_id else None, "matchingRows": int(matched) if matched else None}
    except (RuntimeError, ValueError) as failure:
        print(f"Unable to read the physical target at {phase}:", str(failure), file=sys.stderr)


def late_delivery(expected, observation):
    generation, epoch, sequence = expected["cutoff"]
    rows = expected["rows"]
    if observation and observation["generation"] == generation and observation["epoch"] > epoch \
            and observation["sequence"] == sequence + expected["batch"] \
            and observation["rows"] == observation["maxId"] == observation["matchingRows"] == rows:
        return {"kind": "late-delivery", "status": "FAILED_DEADLINE", "cycle": expected["cycle"],
                "expectedRows": rows, "requestId": expected["requestId"],
                "originalControlReceiptMatched": True, "originalControlReceiptSha256": expected["receiptDigest"],
                "cutoffTargetReceipt": {"generation": generation, "epoch": epoch, "sequence": sequence},
                "targetObservation": observation}


def report_failed_control():
    for node in peers:
        try:
            health = json.loads(api(node, "healthz", accept_error=True, timeout=4))
            ready = json.loads(api(node, "readyz", accept_error=True, timeout=4))
            page = json.loads(api(node, "api/nodes", True, accept_error=True, timeout=6))
            state = {key: page.get(key) for key in ("localNodeEpoch", "localProblem", "code")}
            state["health"] = health.get("status")
            state["readiness"] = ready.get("status")
            print(f"Control voter {node} at failure: {json.dumps(state)}", file=sys.stderr)
        except (RuntimeError, ValueError) as failure:
            print(f"Control voter {node} diagnostics unavailable: {failure}", file=sys.stderr)
    try:
        pressure = docker("exec", names["runtime"], "bash", "-c",
                          'for name in cpu.stat cpu.pressure io.pressure memory.events; do '
                          'path=/sys/fs/cgroup/$name; if test -r "$path"; then printf "%s\\n" "$name"; cat "$path"; fi; done',
                          timeout=8)
        print("Controller container resource pressure at failure", pressure, file=sys.stderr)
    except RuntimeError as failure:
        print(f"Controller resource diagnostics unavailable: {failure}", file=sys.stderr)


def read_failed_local_journal(expected=None):
    first = report_failed_target("first failure observation", expected)
    # Read safe positions before cleaning up the fixture.
    try:
        print("Fixture storage at failure", docker("exec", names["runtime"], "df", "-Pk", "/tmp/state"), file=sys.stderr)
    except RuntimeError:
        pass
    database = ("jdbc:h2:file:/tmp/state/a/journals/orders/rivomesh;"
                "AUTO_SERVER=TRUE;IFEXISTS=TRUE;WRITE_DELAY=0;LOCK_TIMEOUT=2000")
    shell = ("exec", names["runtime"], "java", "-Xmx64m", "-cp", "/candidate.jar",
             "org.h2.tools.Shell", "-url", database, "-user", "", "-password", "", "-sql")
    try:
        catalog = docker(*shell, """
            SELECT TABLE_SCHEMA || ':' || TABLE_NAME AS JOURNAL_LAYOUT FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_TYPE='BASE TABLE' AND TABLE_NAME IN ('rm_job','rm3_job')
        """, timeout=30)
        layouts = re.findall(r"(?m)^([A-Za-z_][A-Za-z0-9_]{0,62}):(rm(?:3)?_)job\s*$", catalog)
        if len(layouts) != 1:
            raise RuntimeError("Expected one physical journal layout")
        namespace, prefix = layouts[0]

        def table(suffix):
            return f'"{namespace}"."{prefix}{suffix}"'

        statement = f"""
            SELECT job.next_seq, job.normalized_seq, job.epoch, job.pending_bytes, job.error_code,
              (SELECT MAX(sub.acknowledged) FROM {table('subscription')} sub
                WHERE sub.pipeline_id=job.pipeline_id) AS MAX_TARGET_ACK,
              (SELECT MIN(event.stream_seq) FROM {table('log')} event
                WHERE event.pipeline_id=job.pipeline_id) AS FIRST_RETAINED_EVENT,
              (SELECT MAX(event.stream_seq) FROM {table('log')} event
                WHERE event.pipeline_id=job.pipeline_id) AS LAST_RETAINED_EVENT,
              (SELECT MAX(event.stream_seq) FROM {table('normalized')} event
                WHERE event.pipeline_id=job.pipeline_id) AS LAST_NORMALIZED_EVENT,
              (SELECT MAX(receipt.stream_seq) FROM {table('receipt')} receipt
                WHERE receipt.pipeline_id=job.pipeline_id) AS LAST_SOURCE_RECEIPT
            FROM {table('job')} job WHERE job.pipeline_id='orders'
        """
        journal = docker(*shell, statement, timeout=30)
        if "NEXT_SEQ" not in journal or "Error:" in journal:
            raise RuntimeError("The SQL diagnostic did not return a journal checkpoint")
        print("Local journal at failure", journal, file=sys.stderr)
    except RuntimeError as failure:
        print("Unable to read the local journal after the failure", str(failure), file=sys.stderr)
    if args.retain_failed_journal:
        local = args.soak_report.with_suffix(".failed-journal.zip")
        inside = "/tmp/failed-journal.zip"
        try:
            docker("exec", names["runtime"], "java", "-Xmx128m", "-cp", "/candidate.jar",
                   "org.h2.tools.Shell", "-url", database, "-user", "", "-password", "",
                   "-sql", f"BACKUP TO '{inside}'", timeout=60)
            with tempfile.TemporaryDirectory(prefix=".journal-", dir=local.parent) as staged:
                backup = Path(staged) / "backup.zip"
                docker("cp", names["runtime"] + ":" + inside, str(backup), timeout=60)
                os.chmod(backup, 0o600)
                os.link(backup, local)
            print("Saved failed fixture journal", local.name, file=sys.stderr)
        except (OSError, RuntimeError) as failure:
            print("Unable to retain the failed fixture journal", type(failure).__name__, file=sys.stderr)
    last = report_failed_target("end of diagnostics", expected)
    if expected is not None:
        delivery = late_delivery(expected, first) or late_delivery(expected, last)
        if delivery is not None:
            delivery["workerObservation"] = recovery_worker_observation(expected["recovering"], expected["startedOn"])
            try:
                with args.soak_report.open("a") as report:
                    report.write(json.dumps(delivery) + "\n")
            except OSError as failure:
                print("Unable to append late-delivery diagnostics", type(failure).__name__, file=sys.stderr)


def soak():
    batch = 20
    progress = 1
    round_trip_latencies = []
    control_recovery = []
    data_recovery_times = []
    peak_resources = {}
    peak_memory_events = {}
    started = time.monotonic()
    deadline = started + args.soak_seconds
    next_hour = started + 3600

    def p95(samples):
        return round(sorted(samples)[math.ceil(len(samples) * 0.95) - 1], 2)

    def memory_mebibytes(text):
        match = re.match(r"([0-9.]+) *([A-Za-z]+)", text or "")
        if match is None:
            return 0
        factor = {"B": 1 / (1024 * 1024), "KiB": 1 / 1024, "MiB": 1, "GiB": 1024}
        return float(match.group(1)) * factor.get(match.group(2), 0)

    last_target_probe = None

    def verified_target(maximum):
        nonlocal last_target_probe
        querying = time.monotonic()
        count = psql(f"SELECT count(*) FROM replica.items WHERE {target_row_match(maximum)}")
        last_target_probe = {
            "expectedRows": maximum,
            "matchingRows": int(count) if count.isdecimal() else None,
            "elapsedMillis": round((time.monotonic() - started) * 1000, 2),
            "queryMillis": round((time.monotonic() - querying) * 1000, 2),
        }
        return count == str(maximum)

    with args.soak_report.open("x") as report, jar.open("rb") as artifact:
        def record(document):
            report.write(json.dumps(document) + "\n")
            report.flush()

        def insert(first, count):
            lock = "'rivomesh-soak-source-batch'"
            owned = f"IS_USED_LOCK({lock}) = CONNECTION_ID()"
            # Docker timing out does not tell us whether its MySQL client is still running.
            # Serialize attempts on the server and only insert rows absent from the prior attempt.
            commands = [f"SELECT GET_LOCK({lock}, 45)"]
            commands += [
                f"INSERT INTO sales.items (id, note) SELECT {row}, 'soak-{row}' FROM DUAL "
                f"WHERE {owned} AND NOT EXISTS (SELECT 1 FROM sales.items WHERE id = {row})"
                for row in range(first, first + count)
            ]
            commands.append(f"SELECT COUNT(*) FROM sales.items WHERE {owned} "
                            f"AND id BETWEEN {first} AND {first + count - 1} AND note = CONCAT('soak-', id)")
            for attempt in range(1, 4):
                try:
                    result = mysql("; ".join(commands), timeout=90)
                    require(result.splitlines() == ["1", str(count)],
                            f"Source rows {first} to {first + count - 1} could not be verified")
                    return
                except DockerCommandTimeout:
                    record({"kind": "transient", "code": "SOURCE_DOCKER_TIMEOUT",
                            "firstRow": first, "rows": count, "attempt": attempt})
                    if attempt == 3:
                        raise

        record({"kind": "fixture", "artifactSha256": hashlib.file_digest(artifact, "sha256").hexdigest(),
                "requestedSeconds": args.soak_seconds, "runtimeMemory": args.runtime_memory,
                "measurementStartedOn": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                "runtimeProcessorsPerController": args.runtime_processors, "controllerHeapMiB": args.controller_heap,
                "workerHeapMiB": args.worker_heap, "controllerHeartbeatMillis": 2000, "controllerLeaseMillis": 15000,
                "localStorageAtStart": docker("exec", names["runtime"], "df", "-Pk", "/tmp/state"),
                "hardware": docker("info", "--format", "cpus={{.NCPU}} memoryBytes={{.MemTotal}} architecture={{.Architecture}}")})
        while not control_recovery or time.monotonic() < deadline:
            cycle = len(control_recovery) + 1
            path = "api/tasks/orders"
            task = soak_control("b", path, "revision", record, cycle, "PRE_CYCLE_TASK_REVISION")
            request = f"soak_check_{cycle:08}"
            soak_control("b", path + "/actions", "phase", record, cycle, "PRE_CYCLE_CHECK_SUBMIT",
                         {"action": "CHECK", "expectedRevision": task["revision"]}, request)
            receipt_path = path + "/control-commands/" + request
            until(lambda: json.loads(api("c", receipt_path, True)).get("phase") == "SUCCEEDED",
                  f"cycle {cycle} persists a control receipt")
            receipt = json.loads(api("c", receipt_path, True))

            kill_process(docker("exec", names["runtime"], "cat", "/tmp/b.pid"))
            before = checkpoint()
            writing = time.monotonic()
            insert(progress + 1, batch)
            progress += batch
            last_target_probe = None
            try:
                until(lambda: verified_target(progress), f"cycle {cycle} delivers while one voter is offline")
            except RuntimeError:
                record({"kind": "failure", "cycle": cycle, "phase": "QUORUM_TARGET_ROWS",
                        "expectedRows": progress, "lastTargetProbe": last_target_probe,
                        "elapsedBatchMillis": round((time.monotonic() - writing) * 1000, 2)})
                raise
            round_trip_latencies.append((time.monotonic() - writing) * 1000)
            active = checkpoint()
            require(active[0] == before[0] and active[2] == before[2] + batch,
                    "Target stream sequence changed generation or skipped a transaction under quorum")

            kill_process(docker("exec", names["runtime"], "cat", "/tmp/c.pid"))
            until(lambda: not worker_pid(), f"cycle {cycle} stops the Worker after quorum loss")
            # A valid writer can be replaced while two voters remain. Compare the exact
            # target state once the Worker has stopped and before inserting minority data.
            cutoff = checkpoint()
            require(cutoff[0] == active[0] and cutoff[1] >= active[1] and cutoff[2] == active[2],
                    f"Worker shutdown changed the native transaction receipt: before={active} cutoff={cutoff}")
            insert(progress + 1, batch)
            progress += batch
            minority = checkpoint()
            require(minority == cutoff, f"The minority changed the target checkpoint: cutoff={cutoff} observed={minority}")
            recovering = time.monotonic()
            recovery_started_on = datetime.datetime.now(datetime.timezone.utc)
            phase = "RECOVERED_CONTROL_RECEIPT"
            last_target_probe = None
            with observe_recovery_worker(recovering, recovery_started_on) as worker_observations:
                try:
                    start("b")
                    until(lambda: json.loads(api("b", receipt_path, True)) == receipt,
                          f"cycle {cycle} recovers the original committed receipt")
                    control_recovery.append((time.monotonic() - recovering) * 1000)
                    phase = "RECOVERED_TARGET_ROWS"
                    until(lambda: verified_target(progress), f"cycle {cycle} delivers the retained batch after restart")
                except RuntimeError as failure:
                    record({"kind": "failure", "cycle": cycle, "phase": phase, "expectedRows": progress,
                            "recoveryStartedOn": recovery_started_on.isoformat(), "lastTargetProbe": last_target_probe,
                            "workerObservations": list(worker_observations),
                            "controlRecoveryMillis": round(control_recovery[-1], 2) if phase == "RECOVERED_TARGET_ROWS" else None,
                            "elapsedRecoveryMillis": round((time.monotonic() - recovering) * 1000, 2)})
                    if phase == "RECOVERED_TARGET_ROWS":
                        digest = hashlib.sha256(json.dumps(receipt, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
                        expected = {"cycle": cycle, "recovering": recovering, "startedOn": recovery_started_on,
                                    "rows": progress, "cutoff": cutoff, "batch": batch, "requestId": request,
                                    "receiptDigest": digest}
                        raise SoakRecoveryTimeout(failure, expected) from failure
                    raise
                data_recovery = (time.monotonic() - recovering) * 1000
            data_recovery_times.append(data_recovery)
            final = checkpoint()
            require(final[0] == cutoff[0] and final[1] > cutoff[1] and final[2] == cutoff[2] + batch,
                    "Recovered target stream points do not match the retained transactions")
            rejoining = time.monotonic()
            start("c")
            until(lambda: "UP" in api("c", "readyz"), f"cycle {cycle} restores all voters")
            all_voters_ready = (time.monotonic() - rejoining) * 1000
            usage = [json.loads(row) for row in
                     docker("stats", "--no-stream", "--format", "{{json .}}", *names.values()).splitlines()]
            for sample in usage:
                container = sample.get("Container")
                kind = next((kind for kind, name in names.items() if name == container), container)
                peak = peak_resources.setdefault(kind, {"memoryMiB": 0, "cpuPercent": 0})
                peak["memoryMiB"] = round(max(peak["memoryMiB"], memory_mebibytes(sample.get("MemUsage"))), 2)
                peak["cpuPercent"] = max(peak["cpuPercent"], float(sample.get("CPUPerc", "0").rstrip("%") or "0"))
            memory_events = {key: int(value) for key, value in
                             (row.split() for row in docker("exec", names["runtime"], "bash", "-c",
                              "cat /sys/fs/cgroup/memory.events 2>/dev/null || true").splitlines())}
            for key, value in memory_events.items():
                peak_memory_events[key] = max(value, peak_memory_events.get(key, 0))
            record({"kind": "cycle", "cycle": cycle, "rows": progress, "sequence": final[2],
                    "quorumWriterEpoch": active[1], "minorityCutoffEpoch": cutoff[1], "recoveredWriterEpoch": final[1],
                    "controlRecoveryMillis": round(control_recovery[-1], 2),
                    "dataRecoveryMillis": round(data_recovery, 2),
                    "recoveryStartedOn": recovery_started_on.isoformat(), "workerObservations": worker_observations,
                    "lastVoterReadyMillis": round(all_voters_ready, 2),
                    "quorumBatchMillis": round(round_trip_latencies[-1], 2),
                    "quorumBatchTransactionsPerSecond": round(batch * 1000 / round_trip_latencies[-1], 2),
                    "resources": usage, "memoryEvents": memory_events})
            if time.monotonic() >= next_hour:
                record({"kind": "hourly", "cycles": cycle, "rows": progress,
                        "elapsedSeconds": round(time.monotonic() - started, 2),
                        "controlRecoveryP95Millis": p95(control_recovery)})
                next_hour += 3600
        count = len(control_recovery)
        control_p95 = p95(control_recovery)
        verdict = "PASS" if control_p95 <= 30_000 else "FAIL"
        record({"kind": "summary", "status": verdict, "cycles": count, "rows": progress,
                "elapsedSeconds": round(time.monotonic() - started, 2), "controlRecoveryP95Millis": control_p95,
                "dataRecoveryP95Millis": p95(data_recovery_times), "quorumBatchP95Millis": p95(round_trip_latencies),
                "peakQuorumBatchMillis": round(max(round_trip_latencies), 2),
                "sampledResourcePeaks": peak_resources, "memoryEvents": peak_memory_events})
        require(verdict == "PASS", "P95 control recovery exceeded 30 seconds")


with tempfile.TemporaryDirectory(prefix="rivomesh-ratis-native-") as tmp:
    config = Path(tmp)
    os.chmod(config, 0o755)
    tls = {"certificate": "peer.pem", "privateKey": "peer.key", "caCertificate": "ca.pem"}
    if args.isolated_controllers:
        certificates(config, peers, {member: f"mesh-{member}" for member in peers})
    for member in peers:
        cfg = {"bind":"127.0.0.1", "port":ports[member], "authToken":"${RIVOMESH_TEST_TOKEN}",
               "tasksDirectory":f"/tmp/tasks/{member}", "dataDirectory":f"/tmp/state/{member}",
               "autoStart":member == "a" or args.execution_policy and member == "b", "pollMillis":100, "workerHeapMiB":args.worker_heap,
               "cluster":{"id":tag,"nodeId":member,"heartbeatMillis":200,"leaseMillis":2400,"ratis":{"peers":peers}}}
        if routed_route_cutover or args.workspace_baseline or args.execution_policy or args.routed or args.soak_seconds or args.task_lifecycle or args.catalog_structure or args.data_archives or args.node_settings or args.capacity_report:
            cfg["cluster"]["ratis"]["commandKey"] = command_key
            cfg["cluster"]["leaseMillis"] = 15000 if args.soak_seconds or args.capacity_report else 9000 if args.data_archives else 5000
        if args.managed_data_restore or args.offline_task_backup:
            cfg["dataReplicaProfile"] = "/fixture/data-a.json"
            cfg["cluster"]["ratis"]["commandKey"] = command_key
            cfg["cluster"]["heartbeatMillis"] = 1000
            cfg["cluster"]["leaseMillis"] = 9000
        if args.managed_auto_failover:
            cfg["maxRunningTasks"] = 1
            ratis = cfg["cluster"]["ratis"]
            ratis.update(commandKey=command_key, voterOnlyNodes=["c"])
            if args.isolated_controllers:
                ratis.pop("peers")
                ratis.update(peerAddresses={node: f"mesh-{node}:{port}" for node, port in peers.items()}, tls=tls)
            cfg["cluster"].update(heartbeatMillis=1000, leaseMillis=9000)
            if member != "c":
                cfg["dataReplicaProfile"] = f"/fixture/data-{member}.json"
        if provider:
            cfg["cluster"]["ratis"].update(commandKey=command_key, voterOnlyNodes=["c"])
            cfg["cluster"].update(heartbeatMillis=1000, leaseMillis=9000)
        if args.control_topology:
            cfg["cluster"]["ratis"]["commandKey"] = command_key
            cfg["cluster"]["heartbeatMillis"] = 2000
            cfg["cluster"]["leaseMillis"] = 15000
        if args.execution_policy:
            cfg["cluster"]["ratis"]["voterOnlyNodes"] = ["c"]
        if args.soak_seconds or args.capacity_report:
            cfg["cluster"]["heartbeatMillis"] = 2000
        if args.routed:
            cfg["workerSecretReferences"] = {task_id: ["RATIS_FIXTURE_PASSWORD"]
                                              for task_id in ("orders", "remote_placement", "orders_overlap")}
        home = config / member if args.isolated_controllers else config
        (home / (member+".json")).write_text(json.dumps(cfg))
    task = {"formatVersion":1,"pipelineId":"orders","nodeId":"a",
            "source":{"host":"source","database":"sales","username":"root","password":password,
                      "clusterId":tag,"serverId":19321},
            "databases":["sales"],"chunkSize":1,"heartbeatMillis":300,"leaseMillis":15000 if args.soak_seconds or args.capacity_report else 9000 if args.data_archives else 5000,
            "pollIntervalMillis":100,"retryDelayMillis":200,"journal":{"mode":"LOCAL"},
            "targets":[{"id":"pg","product":"POSTGRESQL","url":"jdbc:postgresql://sink:5432/test",
                        "username":"postgres","password":password,"metadataSchema":"sync_meta","mappings":{"sales":"replica"}}]}
    if args.data_archives or args.data_durability or args.data_failover or args.managed_data_restore or args.managed_auto_failover or args.offline_task_backup:
        data_hosts = {node: f"mesh-{node}" if args.isolated_controllers else "127.0.0.1" for node in "abc"}
        data_peers = {f"data-{node}": f"{data_hosts[node]}:{19411 + index}" for index, node in enumerate("abc")}
        for data_id in data_peers:
            profile = {"id": tag+"-data", "nodeId": data_id, "peers": data_peers,
                       "dataDirectory": "/tmp/data-replica/"+data_id, "archiveKeyEnvironment": "RATIS_ARCHIVE_KEY"}
            home = config
            if args.isolated_controllers:
                home = config / data_id.removeprefix("data-")
                profile["tls"] = tls
            (home / (data_id + ".json")).write_text(json.dumps(profile))
    if args.managed_data_restore:
        task["leaseMillis"] = 15000
        task["journal"]["replicateLocalJournal"] = True
    if routed_route_cutover:
        task["journal"] = {"mode": "EXTERNAL", "product": "POSTGRESQL", "namespace": "managed_log",
                           "url": "jdbc:postgresql://sink:5432/test", "username": "postgres", "password": password}
        task["targets"][0].update(explicitTablesOnly=True, tableRoutes=[
            {"sourceDatabase": "sales", "sourceTable": "items", "targetNamespace": "replica", "targetTable": "items"}])
        if native_partition_cutover:
            task["targets"][0]["tableRoutes"][0].update(shardKey="id", shardCount=2, shardSchemas=["hash_leaf_a", "hash_leaf_b"])
    if args.data_durability or args.data_failover:
        task["journal"]["path"] = "/tmp/state/a/journals/orders"
        task["leaseMillis"] = 15000
    if args.routed:
        task["source"]["password"] = "${RATIS_FIXTURE_PASSWORD}"
    for member in ("a", "b"):
        document = dict(task, nodeId=member)
        if args.execution_policy and member == "b":
            document.update(pipelineId="orders_peer", source=dict(task["source"],serverId=19322),
                            targets=[dict(task["targets"][0], metadataSchema="peer_meta", mappings={"sales":"peer_replica"})])
        if args.data_failover:
            document["journal"] = dict(task["journal"], path=f"/tmp/state/{member}/journals/orders")
        if args.handoff:
            document["journal"] = {"mode":"EXTERNAL", "product":handoff_product,
                                   "url":handoff_endpoint + "sink:5432/handoff_journal", "namespace":"handoff_log",
                                   "username":"postgres", "password":password, "managedWriter":True,
                                   "splitStoreHandoff":True, "writerAssignment":assignments[member]}
            document["targets"] = [*task["targets"], dict(task["targets"][0], id="pg2",
                                  url="jdbc:postgresql://sink2:5432/test")]
        (config / f"orders-{member}.yaml").write_text(json.dumps(document))
    try:
        docker("network","create",tag)
        if args.offline_task_backup:
            start_runtime(config, seed_tasks=False)
            for node in peers:
                start(node)
            until(lambda: all("UP" in api(node, "readyz") for node in peers),
                  "three control voters accept the recovery configuration", seconds=120)
            verify_offline_task_backup(task)
            raise SystemExit(0)
        if args.node_settings:
            start_runtime(config, seed_tasks=False)
            for node in peers:
                start(node)
            until(lambda: all("UP" in api(node, "readyz") for node in peers), "all settings voters acquire a lease")
            publish_node_settings(config)
            raise SystemExit(0)
        docker("run","-d","--name",names["mysql"],"--network",tag,"--network-alias","source",
               "-e","MYSQL_ROOT_PASSWORD="+password,"-e","MYSQL_ROOT_HOST=%","mysql:8.4",
               "--server-id=19320","--log-bin=mysql-bin","--gtid-mode=ON","--enforce-gtid-consistency=ON",
               "--binlog-format=ROW","--binlog-row-image=FULL")
        docker("run","-d","--name",names["pg"],"--network",tag,"--network-alias","sink",
               "-e","POSTGRES_PASSWORD="+password,"-e","POSTGRES_DB=test","postgres:17")
        if args.handoff:
            docker("run","-d","--name",names["pg2"],"--network",tag,"--network-alias","sink2",
                   "-e","POSTGRES_PASSWORD="+password,"-e","POSTGRES_DB=test","postgres:17")
        until(lambda: mysql("SELECT 1") == "1", "MySQL fixture", seconds=180)
        until(lambda: psql("SELECT 1") == "1", "PostgreSQL fixture")
        print("MySQL", mysql("SELECT VERSION()"), flush=True)
        print(psql("SELECT VERSION()"), flush=True)
        if args.handoff:
            until(lambda: psql("SELECT 1", node="pg2") == "1", "second PostgreSQL target")
            psql("CREATE DATABASE handoff_journal", "postgres")
        mysql("CREATE DATABASE sales; CREATE TABLE sales.items (id BIGINT PRIMARY KEY, note VARCHAR(30)); INSERT INTO sales.items VALUES(1,'snapshot')")
        if args.routed:
            docker("volume", "create", state_volume)
            docker("run", "--rm", "--user", "0", "--entrypoint", "chown",
                   "--mount", f"type=volume,source={state_volume},target=/state", image, "10001:10001", "/state")
        start_runtime(config, state_volume if args.routed else None, seed_tasks=not (args.managed_auto_failover or provider))
        if provider:
            verify_external_jdbc_rolling(task)
            raise SystemExit(0)
        if args.managed_auto_failover:
            verify_managed_auto_failover(task)
            raise SystemExit(0)
        if args.managed_data_restore:
            verify_managed_data_restore()
            raise SystemExit(0)
        if args.data_durability or args.data_failover:
            verify_replicated_delivery()
            raise SystemExit(0)
        if args.handoff:
            if handoff_journal:
                try:
                    docker("exec", names["runtime"], "java", "-Xmx140m", *handoff_launch(journal=False),
                           "init-writer", "/fixture/orders-a.yaml")
                except RuntimeError as missing:
                    require("JOURNAL_STORE_PROVIDER_NOT_INSTALLED" in str(missing), "Wrong missing journal error")
                else:
                    raise RuntimeError("Managed writer registration unexpectedly worked without the journal Provider")
                require(psql("SELECT to_regnamespace('handoff_log') IS NULL", "handoff_journal") == "t",
                        "Missing journal registration changed database objects")
                print("PASS Missing journal Provider blocks writer registration before DDL", flush=True)
            docker("exec", names["runtime"], "java", "-Xmx140m", *handoff_launch(),
                   "init-writer", "/fixture/orders-a.yaml")
        if args.control_topology:
            for node in peers:
                start(node)
            until(lambda: all("UP" in api(node, "readyz") for node in peers),
                  "all configured voters are ready", seconds=180)
            until(lambda: rows() == "1:snapshot", "native snapshot applies", seconds=120)
            verify_control_topology()
            raise SystemExit(0)
        start("a")
        until(lambda: 'UP' in api("a","healthz"), "HTTP starts on one voting node")
        try:
            api("a","readyz")
        except RuntimeError:
            pass
        else:
            raise RuntimeError("Minority was ready")
        controllers = json.loads(api("a", "api/tasks", True))
        require(any(t["id"] == "orders" for t in controllers["tasks"]),
                "Task is missing from the original controller " + str(controllers.get("invalidConfigs")))
        require(not worker_pid(), "A Worker started before the control quorum was ready")
        require(psql("SELECT to_regclass('replica.items') IS NULL") == "t", "Snapshot ran before registration")
        start("b")
        if args.handoff or routed_route_cutover or args.workspace_baseline or args.execution_policy or args.routed or args.soak_seconds or args.task_lifecycle or args.catalog_structure or args.data_archives or args.node_settings or args.capacity_report:
            start("c")
        until(lambda: rows() == "1:snapshot", "snapshot applies after quorum", seconds=120)
        until(lambda: 'UP' in api("b","readyz"), "second voting node is ready")
        if baseline:
            verify_workspace_rolling()
        elif args.handoff:
            handoff()
        elif args.journal_migration:
            verify_journal_migration()
            verify_route_cutover()
        elif native_partition_cutover:
            until(lambda: json.loads(api("c", "api/tasks/orders", True)).get("ownerNodeId") == "a",
                  "the third voter resolves the partitioned task owner", seconds=90)
            mysql("INSERT INTO sales.items VALUES(2,'before-route-cutover')")
            until(lambda: rows() == "1:snapshot,2:before-route-cutover", "native CDC reaches a drained partitioned parent")
            if args.partition_parent_rename:
                verify_partition_parent_rename()
            else:
                verify_route_cutover(partitioned=True, leaf_batch=args.partition_leaf_batch_cutover)
        elif args.execution_policy:
            verify_execution_policy()
        elif args.data_archives:
            data_archives()
        elif args.routed:
            routed_commands(task)
            backup_key = coordinated_backup(config)
            evidence = routed_sql_recovery()
            routed_security_audit()
            restore_evidence_volume(config, evidence, backup_key)
        elif args.soak_seconds:
            until(lambda: "UP" in api("c", "readyz"), "third voter is ready for fault injection")
            soak()
        elif args.task_lifecycle:
            until(lambda: "UP" in api("c", "readyz"), "third voter can read lifecycle receipts")
            verify_task_lifecycle()
        elif args.catalog_structure:
            until(lambda: "UP" in api("c", "readyz"), "third voter can route structure reads")
            verify_catalog_structure()
        elif args.capacity_report:
            until(lambda: "UP" in api("c", "readyz"), "all three voters are ready for the capacity sample")
            capacity()
        else:
            require_duplicate_start_refused("second_node_start_before")
            mysql("INSERT INTO sales.items VALUES(2,'before')")
            until(lambda: rows() == "1:snapshot,2:before", "pre-fault increment")
            prior_checkpoint = checkpoint()
            original = worker_pid()
            require(original.isdigit(), "Could not identify the running CDC Worker")
            docker("exec",names["runtime"],"bash","-c",'kill -KILL "$(cat /tmp/b.pid)"')
            until(lambda: not worker_pid(), "actual CDC Worker exits after minority lease expires")
            mysql("INSERT INTO sales.items VALUES(3,'during')")
            time.sleep(2)
            require(rows() == "1:snapshot,2:before" and checkpoint() == prior_checkpoint,
                    "A target write occurred without a control quorum")
            print("PASS No PostgreSQL change when the source receives a transaction during the minority interval", flush=True)
            start("b")
            until(lambda: rows() == "1:snapshot,2:before,3:during", "same original journal replays outage data after quorum returns")
            recovered_checkpoint = checkpoint()
            require(recovered_checkpoint[0] == prior_checkpoint[0]
                    and recovered_checkpoint[1] > prior_checkpoint[1]
                    and recovered_checkpoint[2] == prior_checkpoint[2] + 1,
                    "The physical checkpoint did not resume one transaction on the same journal generation")
            replacement = worker_pid()
            require(replacement.isdigit() and replacement != original, "The CDC Worker did not return as a new process")
            epoch = json.loads(api("a","api/nodes",True))["localNodeEpoch"]
            require(epoch >= 2, "The node resumed with its expired registration epoch")
            print("PASS Original owner runs a new Worker under its renewed registration", flush=True)
            until(lambda: 'UP' in api("b","readyz"), "second voting node rejoins")
            require_duplicate_start_refused("second_node_start_after")
            require(checkpoint() == recovered_checkpoint, "The non-owner changed the target checkpoint")
    except Exception as failure:
        if args.soak_seconds:
            report_failed_control()
            read_failed_local_journal(failure.expected if isinstance(failure, SoakRecoveryTimeout) else None)
        for name in ("mysql", "pg"):
            try:
                print(docker("logs", "--tail", "12", names[name]).replace(password, "[redacted]"), file=sys.stderr)
            except RuntimeError:
                pass
        for name in peers:
            try:
                print(docker("exec",runtime_container(name),"tail","-24","/tmp/"+name+".log"), file=sys.stderr)
                if name in ("a", "b"):
                    print(api(name, "api/tasks", True), file=sys.stderr)
                    faults = docker("exec", runtime_container(name), "bash", "-c",
                                    'grep -A 32 "^PIPELINE_OWNER_FAILURE" "$1" | tail -75', "journal-diagnostics",
                                    f"/tmp/state/{name}/logs/orders.log")
                    print(faults, file=sys.stderr)
                    print(docker("exec", runtime_container(name), "tail", "-24",
                                 f"/tmp/state/{name}/logs/orders.log"), file=sys.stderr)
            except RuntimeError:
                pass
        raise
    finally:
        subprocess.run(["docker", "rm", "-fv", *names.values()], capture_output=True)
        if args.routed:
            subprocess.run(["docker", "volume", "rm", state_volume, restored_volume], capture_output=True)
        subprocess.run(["docker", "network", "rm", tag], capture_output=True)
