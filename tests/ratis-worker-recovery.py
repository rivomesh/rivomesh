"""Fault a Ratis majority while a real MySQL to PostgreSQL task uses a local journal."""
import argparse
import base64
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
import time
import uuid

def docker(*args, stdin=None, timeout=30):
    try:
        result = subprocess.run(("docker", *args), text=True, input=stdin, capture_output=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"Docker command exceeded {timeout} seconds") from None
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
parser.add_argument("--artifact", type=Path, default=root / "sync-app/target/rivomesh-app-0.1.0-SNAPSHOT.jar")
parser.add_argument("--runtime-image", default="rivomesh:dev-latest")
profile = parser.add_mutually_exclusive_group()
profile.add_argument("--handoff", action="store_true",
                     help="Transfer an expired writer through the external journal and SQL target fences")
profile.add_argument("--routed", action="store_true",
                     help="Submit a durable STOP through another entry while the task owner is offline")
profile.add_argument("--data-archives", action="store_true",
                     help="Verify an isolated data replica majority restores the same native journal")
profile.add_argument("--data-durability", action="store_true",
                     help="Verify periodic replication and synchronous durability before target delivery")
profile.add_argument("--data-failover", action="store_true", help="Verify automatic writer and original-position recovery on an independent volume")
profile.add_argument("--soak-seconds", type=int, default=0,
                     help="Continuously inject control faults and verify MySQL to PostgreSQL recovery")
profile.add_argument("--node-settings", action="store_true", help="Review and apply settings from another voter")
profile.add_argument("--task-lifecycle", action="store_true", help="Verify archive, resume and delete against real target receipts")
profile.add_argument("--capacity-report", type=Path, help="Measure a steady-state MySQL to PostgreSQL capacity sample")
parser.add_argument("--soak-report", type=Path, help="Append one JSON result per completed fault cycle")
parser.add_argument("--runtime-memory", default="1g", help="Docker memory limit for the shared fixture runtime")
parser.add_argument("--runtime-processors", type=int, default=0, help="View of CPUs per test Controller JVM")
parser.add_argument("--controller-heap", type=int, default=180, help="Controller heap in MiB")
parser.add_argument("--worker-heap", type=int, default=128, help="Worker heap in MiB")
args = parser.parse_args()
if args.soak_seconds < 0 or bool(args.soak_seconds) != bool(args.soak_report):
    parser.error("--soak-seconds must be positive and requires --soak-report")
if args.runtime_processors < 0 or args.runtime_processors > 32:
    parser.error("--runtime-processors must be in 0..32")
if not 128 <= args.controller_heap <= 2048 or not 64 <= args.worker_heap <= 2048:
    parser.error("Controller heap must be 128..2048 MiB and Worker heap must be 64..2048 MiB")
jar = args.artifact.resolve(strict=True)
image = args.runtime_image
state_volume = tag + "-state"
restored_volume = tag + "-restored-state"
token = secrets.token_hex(24)
password = secrets.token_hex(18)
peers = {"a": 19311, "b": 19312}
ports = {"a":19301, "b":19302}
if args.handoff or args.routed or args.soak_seconds or args.task_lifecycle or args.data_archives or args.node_settings or args.capacity_report:
    peers["c"] = 19313
    ports["c"] = 19303
if args.handoff:
    names["pg2"] = tag + "-pg2"
command_key = base64.b64encode(secrets.token_bytes(32)).decode("ascii")
assignments = {node: str(uuid.uuid4()) for node in ("a", "b")}

def psql(statement, database="test", node="pg"):
    return docker("exec", names[node], "psql", "-U", "postgres", "-d", database,
                  "-At", "-v", "ON_ERROR_STOP=1", "-c", statement)

def mysql(statement):
    return docker("exec", "-e", "MYSQL_PWD="+password, names["mysql"], "mysql", "-h127.0.0.1", "-uroot", "-Nse", statement)

def api(node, path, authorized=False, body=None, request=None, accept_error=False, method="POST"):
    headers = ["-H", "Authorization: Bearer " + token] if authorized else []
    if body is not None:
        headers += ["-X", method, "-H", "Content-Type: application/json", "-H", "X-Request-ID: " + request,
                    "--data-binary", json.dumps(body)]
    return docker("exec", names["runtime"], "curl", "-sS" if accept_error else "-fsS", "--max-time", "25",
                  *headers, f"http://127.0.0.1:{ports[node]}/{path}")

def start(node, configuration=None):
    log_level = "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn " if args.soak_seconds else ""
    processors = f"-XX:ActiveProcessorCount={args.runtime_processors} " if args.runtime_processors else ""
    docker("exec", "-d", names["runtime"], "bash", "-c",
           f'echo $$ >/tmp/{node}.pid && exec java -Xmx{args.controller_heap}m {processors}{log_level}-jar /candidate.jar serve "$1" >/tmp/{node}.log 2>&1',
           "start-controller", configuration or f"/fixture/{node}.json")


def start_runtime(config, volume=None, restored=False, seed_tasks=True):
    state = ["--mount", f"type=volume,source={volume},target=/tmp/state"] if volume else []
    credentials = ["-e", "RATIS_FIXTURE_PASSWORD="+password] if args.routed and not restored else []
    docker("run", "-d", "--name", names["runtime"], "--network", tag, "--memory", args.runtime_memory,
           "--no-healthcheck", "-e", "RIVOMESH_TEST_TOKEN="+token, *credentials, *state,
           "--mount", f"type=bind,source={jar},target=/candidate.jar,readonly",
           "--mount", f"type=bind,source={config},target=/fixture,readonly",
           "--entrypoint", "sleep", image, "infinity")
    if seed_tasks:
        docker("exec", names["runtime"], "bash", "-c",
               "umask 077; for n in a b; do mkdir -p /tmp/tasks/$n; cp /fixture/orders-$n.yaml /tmp/tasks/$n/orders.yaml; done")

def worker_pid(node="a"):
    return docker("exec", names["runtime"], "bash", "-c",
                  """for process in /proc/[0-9]*; do
                    [[ -r "$process/cmdline" ]] || continue
                    IFS= read -r -d '' exe < "$process/cmdline" 2>/dev/null || continue
                    [[ "${exe##*/}" == java ]] || continue
                    cmd=$(tr '\\0' ' ' < "$process/cmdline" 2>/dev/null) || continue
                    [[ "$cmd" == *java*" run "*"/tmp/state/$1/worker-configs/orders.yml"* ]] && basename "$process"
                  done
                  exit 0""", "worker-pid", node)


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
    raw = psql("SELECT generation, epoch, stream_seq FROM sync_meta.rm3_sink_job "
               f"WHERE pipeline_id='orders' AND subscription_id='{node}'", node=node)
    generation, epoch, sequence = raw.split("|")
    return generation, int(epoch), int(sequence)


def kill_process(pid):
    docker("exec", names["runtime"], "bash", "-c", 'kill -KILL "$1"', "kill-fixture", pid)


def handoff():
    mysql("INSERT INTO sales.items VALUES(2,'previous-owner')")
    until(lambda: all(rows(node) == "1:snapshot,2:previous-owner" for node in ("pg", "pg2")),
          "original worker delivers CDC to both targets before losing its node")
    original_checkpoints = {node: checkpoint(node) for node in ("pg", "pg2")}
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
          CREATE TRIGGER hold_fence BEFORE UPDATE ON sync_meta.rm3_sink_job
          FOR EACH ROW EXECUTE FUNCTION sync_meta.hold_fence()""", node="pg2")
    execute_id = "approved_handoff_orders"
    response = execute(execute_id)
    require(response.get("state") != "COMPLETED", "The handoff ignored the failed target fence")
    resumed = json.loads(api("b", route.rstrip("/"), True))
    require(resumed.get("state") == "RESERVED" and resumed.get("requestId") == execute_id
            and resumed.get("plan", {}).get("approval") == plan["approval"],
            "The approved handoff could not be recovered from another browser session: " + str(resumed)
            + ", execute returned " + str(response))
    parked = psql("SELECT run_state FROM handoff_log.rm3_job WHERE pipeline_id='orders'", "handoff_journal")
    require(parked == "HANDOFF_PARKED" and checkpoint() == expected_fences["pg"]
            and checkpoint("pg2") == original_checkpoints["pg2"],
            "The journal and one successful target fence did not retain their progress after the second target failed")
    require(not worker_pid("b"), "The recipient started before all fences were ready")
    print("PASS Second target failure leaves the handoff parked and retains the first target fence", flush=True)

    kill_process(docker("exec", names["runtime"], "cat", "/tmp/b.pid"))
    psql("DROP TRIGGER hold_fence ON sync_meta.rm3_sink_job; DROP FUNCTION sync_meta.hold_fence()", node="pg2")
    start("a")
    start("b")
    until(lambda: 'UP' in api("b", "readyz"), "handoff recipient restored its original control directory")
    wrong_id = execute("different_handoff")
    require(wrong_id.get("code") == "HANDOFF_CONTROL_CHANGED",
            "A different request was allowed to replace the parked handoff: " + str(wrong_id))
    executed = execute(execute_id)
    require(executed.get("state") == "COMPLETED" and executed.get("ownerNodeId") == "b",
            "The recipient did not become the owner: " + str(executed))
    require(execute(execute_id) == executed, "The completion receipt changed when replayed")
    require(all(checkpoint(node) == expected_fences[node] for node in ("pg", "pg2")),
            "Replaying the fences changed the original generation or stream sequence")
    print("PASS Same request resumes across restart and advances only the native target epoch", flush=True)

    until(lambda: 'UP' in api("a", "readyz"), "old node restores its control directory")
    require_duplicate_start_refused("retired_writer_restart", "a")
    docker("exec", "-d", names["runtime"], "bash", "-c",
           "timeout 8s java -Xmx100m -jar /candidate.jar run /fixture/orders-a.yaml >/tmp/retired-worker.log 2>&1")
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


def verify_replicated_delivery():
    key = base64.b64encode(secrets.token_bytes(32)).decode()
    pipeline = "/fixture/orders-a.yaml"
    processes = []

    def start_data(name):
        docker("exec", "-d", names["runtime"], "bash", "-c",
               'echo $$ >/tmp/"$1".pid; exec java -Xmx200m -XX:ActiveProcessorCount=2 -jar /candidate.jar '
               'ratis-data-peer /fixture/"$1".json >/tmp/"$1".log 2>&1', "data-peer", name)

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
            start_data(member)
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
        start_data("data-b")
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
    settings = dict(prior["effective"], maxRunningTasks=capacity)
    request = "publish_node_settings"
    payload = {"expectedRevision": revision, "settings": settings}
    denied = json.loads(api("a", path+"/validate", False, payload, request, True))
    require(denied.get("code") == "UNAUTHORIZED", "Unauthenticated settings preview was allowed")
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
    require(json.loads(api("a", path, True))["effective"]["maxRunningTasks"] == capacity - 1,
            "Runtime settings changed before the planned restart")
    docker("exec", names["runtime"], "bash", "-c", 'kill -TERM "$(cat /tmp/b.pid)"')
    until(lambda: docker("exec", names["runtime"], "bash", "-c",
                         'pid=$(cat /tmp/b.pid); if [[ -r /proc/$pid/cmdline ]] && IFS= read -r -d "" exe </proc/$pid/cmdline; then echo running; else echo stopped; fi') == "stopped",
          "the selected voter finishes a graceful restart")
    start("b")

    def applied():
        current = json.loads(api("a", path, True))
        return current.get("phase") == "APPLIED" and current.get("revision") == committed["revision"] \
            and current["effective"]["maxRunningTasks"] == capacity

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


def read_failed_local_journal():
    # Collect positions only. A failed run cleans up the fixture's original journal.
    database = ("jdbc:h2:file:/tmp/state/a/journals/orders/rivomesh;"
                "AUTO_SERVER=TRUE;IFEXISTS=TRUE;WRITE_DELAY=0;LOCK_TIMEOUT=2000")
    statement = """
        SELECT job.next_seq, job.normalized_seq, job.epoch, job.pending_bytes,
          (SELECT MAX(sub.acknowledged) FROM "rivomesh_v3"."rm3_subscription" sub
            WHERE sub.pipeline_id=job.pipeline_id) AS MAX_TARGET_ACK,
          (SELECT MIN(event.stream_seq) FROM "rivomesh_v3"."rm3_log" event
            WHERE event.pipeline_id=job.pipeline_id) AS FIRST_RETAINED_EVENT,
          (SELECT MAX(event.stream_seq) FROM "rivomesh_v3"."rm3_log" event
            WHERE event.pipeline_id=job.pipeline_id) AS LAST_RETAINED_EVENT,
          (SELECT MAX(receipt.stream_seq) FROM "rivomesh_v3"."rm3_receipt" receipt
            WHERE receipt.pipeline_id=job.pipeline_id) AS LAST_SOURCE_RECEIPT
        FROM "rivomesh_v3"."rm3_job" job WHERE job.pipeline_id='orders'
    """
    try:
        journal = docker("exec", names["runtime"], "java", "-Xmx64m", "-cp", "/candidate.jar",
                         "org.h2.tools.Shell", "-url", database, "-user", "", "-password", "",
                         "-sql", statement, timeout=30)
        print("Local journal at failure", journal, file=sys.stderr)
    except RuntimeError as failure:
        print("Unable to read the local journal after the failure", str(failure), file=sys.stderr)
    try:
        print("Physical target checkpoint at failure", checkpoint(), file=sys.stderr)
    except RuntimeError as failure:
        print("Unable to read the physical target after the failure", str(failure), file=sys.stderr)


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

    def insert(first, count):
        commands = [f"INSERT INTO sales.items VALUES({row},'soak-{row}')"
                    for row in range(first, first + count)]
        mysql("; ".join(commands))

    def verified_target(maximum):
        return psql("SELECT count(*) FROM replica.items "
                    f"WHERE id <= {maximum} AND (id=1 AND note='snapshot' OR note='soak-' || id::text)") == str(maximum)

    with args.soak_report.open("x") as report, jar.open("rb") as artifact:
        def record(document):
            report.write(json.dumps(document) + "\n")
            report.flush()

        record({"kind": "fixture", "artifactSha256": hashlib.file_digest(artifact, "sha256").hexdigest(),
                "requestedSeconds": args.soak_seconds, "runtimeMemory": args.runtime_memory,
                "measurementStartedOn": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                "runtimeProcessorsPerController": args.runtime_processors, "controllerHeapMiB": args.controller_heap,
                "workerHeapMiB": args.worker_heap,
                "hardware": docker("info", "--format", "cpus={{.NCPU}} memoryBytes={{.MemTotal}} architecture={{.Architecture}}")})
        transient = {"CONTROL_STORE_UNAVAILABLE", "OWNER_QUERY_UNAVAILABLE", "OWNER_QUERY_CAPACITY", "OWNER_QUERY_TIMEOUT"}

        def control(node, endpoint, expected, body=None, request=None):
            expires = time.monotonic() + 30
            while True:
                response = json.loads(api(node, endpoint, True, body, request, accept_error=True))
                if expected in response:
                    return response
                code = response.get("code")
                if code not in transient or time.monotonic() >= expires:
                    raise RuntimeError(f"Control request {endpoint} on {node} failed: {code}")
                record({"kind": "transient", "node": node, "endpoint": endpoint, "code": code})
                time.sleep(0.4)

        while not control_recovery or time.monotonic() < deadline:
            cycle = len(control_recovery) + 1
            path = "api/tasks/orders"
            task = control("b", path, "revision")
            request = f"soak_check_{cycle:08}"
            control("b", path + "/actions", "phase", {"action": "CHECK", "expectedRevision": task["revision"]}, request)
            receipt_path = path + "/control-commands/" + request
            until(lambda: json.loads(api("c", receipt_path, True)).get("phase") == "SUCCEEDED",
                  f"cycle {cycle} persists a control receipt")
            receipt = json.loads(api("c", receipt_path, True))

            kill_process(docker("exec", names["runtime"], "cat", "/tmp/b.pid"))
            before = checkpoint()
            writing = time.monotonic()
            insert(progress + 1, batch)
            progress += batch
            until(lambda: verified_target(progress), f"cycle {cycle} delivers while one voter is offline")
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
            start("b")
            until(lambda: json.loads(api("b", receipt_path, True)) == receipt,
                  f"cycle {cycle} recovers the original committed receipt")
            control_recovery.append((time.monotonic() - recovering) * 1000)
            until(lambda: verified_target(progress), f"cycle {cycle} delivers the retained batch after restart")
            data_recovery = (time.monotonic() - recovering) * 1000
            data_recovery_times.append(data_recovery)
            final = checkpoint()
            require(final[0] == cutoff[0] and final[1] > cutoff[1] and final[2] == cutoff[2] + batch,
                    "Recovered target stream points do not match the retained transactions")
            start("c")
            until(lambda: "UP" in api("c", "readyz"), f"cycle {cycle} restores all voters")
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
    for member in peers:
        cfg = {"bind":"127.0.0.1", "port":ports[member], "authToken":"${RIVOMESH_TEST_TOKEN}",
               "tasksDirectory":f"/tmp/tasks/{member}", "dataDirectory":f"/tmp/state/{member}",
               "autoStart":member == "a", "pollMillis":100, "workerHeapMiB":args.worker_heap,
               "cluster":{"id":tag,"nodeId":member,"heartbeatMillis":200,"leaseMillis":2400,"ratis":{"peers":peers}}}
        if args.routed or args.soak_seconds or args.task_lifecycle or args.data_archives or args.node_settings or args.capacity_report:
            cfg["cluster"]["ratis"]["commandKey"] = command_key
            cfg["cluster"]["leaseMillis"] = 15000 if args.soak_seconds or args.capacity_report else 9000 if args.data_archives else 5000
        if args.soak_seconds or args.capacity_report:
            cfg["cluster"]["heartbeatMillis"] = 500 if args.soak_seconds else 2000
        if args.routed:
            cfg["workerSecretReferences"] = {task_id: ["RATIS_FIXTURE_PASSWORD"]
                                              for task_id in ("orders", "remote_placement", "orders_overlap")}
        (config / (member+".json")).write_text(json.dumps(cfg))
    task = {"formatVersion":1,"pipelineId":"orders","nodeId":"a",
            "source":{"host":"source","database":"sales","username":"root","password":password,
                      "clusterId":tag,"serverId":19321},
            "databases":["sales"],"chunkSize":1,"heartbeatMillis":300,"leaseMillis":15000 if args.soak_seconds or args.capacity_report else 9000 if args.data_archives else 5000,
            "pollIntervalMillis":100,"retryDelayMillis":200,"journal":{"mode":"LOCAL"},
            "targets":[{"id":"pg","product":"POSTGRESQL","url":"jdbc:postgresql://sink:5432/test",
                        "username":"postgres","password":password,"metadataSchema":"sync_meta","mappings":{"sales":"replica"}}]}
    if args.data_archives or args.data_durability or args.data_failover:
        data_peers = {f"data-{node}": f"127.0.0.1:{19411 + index}" for index, node in enumerate("abc")}
        for data_id in data_peers:
            profile = {"id": tag+"-data", "nodeId": data_id, "peers": data_peers,
                       "dataDirectory": "/tmp/data-replica/"+data_id, "archiveKeyEnvironment": "RATIS_ARCHIVE_KEY"}
            (config / (data_id + ".json")).write_text(json.dumps(profile))
    if args.data_durability or args.data_failover:
        task["journal"]["path"] = "/tmp/state/a/journals/orders"
        task["leaseMillis"] = 15000
    if args.routed:
        task["source"]["password"] = "${RATIS_FIXTURE_PASSWORD}"
    for member in ("a", "b"):
        document = dict(task, nodeId=member)
        if args.data_failover:
            document["journal"] = dict(task["journal"], path=f"/tmp/state/{member}/journals/orders")
        if args.handoff:
            document["journal"] = {"mode":"EXTERNAL", "product":"POSTGRESQL",
                                   "url":"jdbc:postgresql://sink:5432/handoff_journal", "namespace":"handoff_log",
                                   "username":"postgres", "password":password, "managedWriter":True,
                                   "splitStoreHandoff":True, "writerAssignment":assignments[member]}
            document["targets"] = [*task["targets"], dict(task["targets"][0], id="pg2",
                                  url="jdbc:postgresql://sink2:5432/test")]
        (config / f"orders-{member}.yaml").write_text(json.dumps(document))
    try:
        docker("network","create",tag)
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
        start_runtime(config, state_volume if args.routed else None)
        if args.data_durability or args.data_failover:
            verify_replicated_delivery()
            raise SystemExit(0)
        if args.handoff:
            docker("exec", names["runtime"], "java", "-Xmx140m", "-jar", "/candidate.jar",
                   "init-writer", "/fixture/orders-a.yaml")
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
        if args.handoff or args.routed or args.soak_seconds or args.task_lifecycle or args.data_archives or args.node_settings or args.capacity_report:
            start("c")
        until(lambda: rows() == "1:snapshot", "snapshot applies after quorum", seconds=120)
        until(lambda: 'UP' in api("b","readyz"), "second voting node is ready")
        if args.handoff:
            handoff()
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
    except Exception:
        if args.soak_seconds:
            read_failed_local_journal()
        for name in ("mysql", "pg"):
            try:
                print(docker("logs", "--tail", "12", names[name]).replace(password, "[redacted]"), file=sys.stderr)
            except RuntimeError:
                pass
        for name in peers:
            try:
                print(docker("exec",names["runtime"],"tail","-24","/tmp/"+name+".log"), file=sys.stderr)
                if name in ("a", "b"):
                    print(api(name, "api/tasks", True), file=sys.stderr)
                    faults = docker("exec", names["runtime"], "bash", "-c",
                                    'grep -A 32 "^PIPELINE_OWNER_FAILURE" "$1" | tail -75', "journal-diagnostics",
                                    f"/tmp/state/{name}/logs/orders.log")
                    print(faults, file=sys.stderr)
                    print(docker("exec", names["runtime"], "tail", "-24",
                                 f"/tmp/state/{name}/logs/orders.log"), file=sys.stderr)
            except RuntimeError:
                pass
        raise
    finally:
        subprocess.run(["docker", "rm", "-fv", *names.values()], capture_output=True)
        if args.routed:
            subprocess.run(["docker", "volume", "rm", state_volume, restored_volume], capture_output=True)
        subprocess.run(["docker", "network", "rm", tag], capture_output=True)
