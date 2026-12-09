#!/usr/bin/env python3
"""Exercise hash-partitioned PostgreSQL delivery with disposable native MySQL and PostgreSQL instances."""
import argparse
import base64
import copy
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--artifact", type=Path, required=True)
parser.add_argument("--java", default="java")
mysql_runtime = parser.add_mutually_exclusive_group(required=True)
mysql_runtime.add_argument("--mysql-bin", type=Path)
mysql_runtime.add_argument("--mysql-docker", metavar="IMAGE", help="Use a disposable MySQL image bound to loopback")
parser.add_argument("--postgres-bin", type=Path, required=True)
parser.add_argument("--psql", default="psql")
parser.add_argument("--cross-database", action="store_true", help="Also verify independently committed shards across two PostgreSQL databases")
parser.add_argument("--local-journal", action="store_true", help="Use an embedded H2 journal for shard tasks")
parser.add_argument("--route-cutover", action="store_true", help="Exercise controlled replacement of a live table route")
partition_cutover = parser.add_mutually_exclusive_group()
partition_cutover.add_argument("--partition-route-cutover", action="store_true",
                               help="Move a native hash parent within one PostgreSQL database while retaining its partitions")
partition_cutover.add_argument("--partition-leaf-cutover", action="store_true",
                               help="Move one native hash partition to another PostgreSQL schema with the same parent and remainder")
partition_cutover.add_argument("--partition-leaf-batch-cutover", action="store_true",
                               help="Move two native hash partitions as one PostgreSQL transaction")
partition_cutover.add_argument("--partition-parent-rename", action="store_true",
                               help="Rename a native hash parent and its derived leaf names in their existing schemas")
partition_cutover.add_argument("--partition-hash-reshape", action="store_true",
                               help="Resize native PostgreSQL hash leaves without losing the cut")
partition_cutover.add_argument("--partition-hash-rekey", action="store_true",
                               help="Change a composite-key hash table on a dedicated PostgreSQL 17 database")
partition_cutover.add_argument("--partition-hash-staged", action="store_true",
                               help="Resume an approved staged PostgreSQL hash resize above the one-shot budget")
parser.add_argument("--ratis-reshape", action="store_true", help="Apply the final reshape through native three-node Ratis")
parser.add_argument("--ratis-managed-rekey", action="store_true", help="Drive the dedicated Ratis rekey endpoints and automatic takeover")
parser.add_argument("--ratis-rekey-lost-directory", action="store_true", help="Also make the original executor directory unavailable after commit")
parser.add_argument("--abort-staged-reshape", action="store_true", help="Withdraw the staged reshape before publication and resume the original Worker")
parser.add_argument("--reshape-count-matrix", action="store_true", help="Verify all six transitions among two, four and eight leaves")
parser.add_argument("--reshape-cross-schema", action="store_true", help="Verify cross-schema expansion and reduction within the count matrix")
parser.add_argument("--reshape-wide", action="store_true", help="Verify 3 to 32 distinct leaf schemas and reduction to 3")
parser.add_argument("--reshape-capacity", action="store_true", help="Verify the 100,000-row boundary with a native MySQL snapshot")
parser.add_argument("--reshape-v1-artifact", type=Path, help="Produce the first two-to-four receipt with the earlier reshape artifact")
parser.add_argument("--cutover-baseline-artifact", type=Path,
                    help="Seed the original route with an earlier packaged application before cutting over")
parser.add_argument("--cutover-fanout", action="store_true", help="Verify a route cutover with two colocated PostgreSQL subscriptions")
parser.add_argument("--managed-journal-migration", action="store_true", help="Migrate a stopped console task's external PostgreSQL journal")
parser.add_argument("--managed-mysql-journal-migration", action="store_true", help="Migrate a stopped console task's independent MySQL journal")
parser.add_argument("--managed-local-journal-migration", action="store_true", help="Migrate a stopped console task with a local H2 journal")
parser.add_argument("--managed-gauss-journal-migration", metavar="CONTAINER", help="Migrate a stopped task using an isolated database in a running openGauss test container")
parser.add_argument("--managed-route-cutover", action="store_true", help="Recover a console route cutover after PostgreSQL commits and before the controller updates its registry")
args = parser.parse_args()
if (args.ratis_reshape or args.reshape_count_matrix or args.reshape_v1_artifact) and not args.partition_hash_reshape:
    parser.error("reshape flags require --partition-hash-reshape")
if args.reshape_v1_artifact and args.ratis_reshape and not args.reshape_count_matrix:
    parser.error("run the first cutover on the older artifact and the last on Ratis using --reshape-count-matrix")
if args.reshape_cross_schema and not (args.partition_hash_reshape and args.reshape_count_matrix):
    parser.error("--reshape-cross-schema requires --partition-hash-reshape and --reshape-count-matrix")
if args.reshape_wide and (not args.partition_hash_reshape or args.reshape_count_matrix or args.reshape_v1_artifact):
    parser.error("--reshape-wide requires --partition-hash-reshape and uses its own count matrix and artifact")
if args.reshape_capacity and (not args.partition_hash_reshape or args.reshape_count_matrix or args.reshape_wide or args.reshape_v1_artifact):
    parser.error("--reshape-capacity requires --partition-hash-reshape and uses the current artifact")
if args.ratis_rekey_lost_directory and not (args.ratis_managed_rekey and args.partition_hash_rekey):
    parser.error("--ratis-rekey-lost-directory requires --ratis-managed-rekey and --partition-hash-rekey")
if args.abort_staged_reshape and not args.partition_hash_staged:
    parser.error("--abort-staged-reshape requires --partition-hash-staged")
if args.mysql_docker and args.managed_mysql_journal_migration:
    parser.error("--managed-mysql-journal-migration requires --mysql-bin for the second MySQL instance")


def port():
    with socket.socket(socket.AF_INET) as allocated:
        allocated.bind(("127.0.0.1", 0))
        return allocated.getsockname()[1]


def wait_for(label, probe, timeout=75):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if probe():
                print("PASS", label, flush=True)
                return
        except (RuntimeError, subprocess.TimeoutExpired):
            pass
        time.sleep(0.4)
    raise AssertionError(label)


def stop(process, force=False):
    if process.poll() is None:
        if force:
            process.kill()
        else:
            process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=15)


with tempfile.TemporaryDirectory(prefix="rivomesh-hash-shards-") as scratch:
    root = Path(scratch)
    mysql_port, pg_port = port(), port()
    token = secrets.token_hex(16)
    pg_password = root / "pg-password"
    pg_password.write_text(token + "\n")
    pg_password.chmod(0o600)
    mysql_socket = root / "mysql.sock"
    mysql_container = "rivomesh-hash-shards-" + secrets.token_hex(6) if args.mysql_docker else None
    servers = []
    workers = []

    def execute(command, env=None, return_error=False, timeout=30):
        result = subprocess.run(command, capture_output=True, text=True, env=env, timeout=timeout)
        if result.returncode and not return_error:
            raise RuntimeError(result.stderr.replace(token, "[redacted]").replace(token[:20], "[redacted]"))
        return result if return_error else result.stdout.strip()

    def launch(command, name):
        with (root / name).open("wb") as output:
            return subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT)

    def mysql(statement, *, anonymous=False, socket_path=mysql_socket):
        if mysql_container:
            return execute(["docker", "exec", "-e", "MYSQL_PWD=" + token, mysql_container, "mysql",
                            "--no-defaults", "--protocol=socket", "-uroot", "-NBse", statement])
        return execute([args.mysql_bin / "mysql", "--no-defaults", "--protocol=socket",
                        f"--socket={socket_path}", "-uroot", "-NBse", statement],
                       dict(os.environ, MYSQL_PWD="" if anonymous else token))

    def pg(statement, database="postgres"):
        return execute([args.psql, "-h", "127.0.0.1", "-p", str(pg_port), "-U", "postgres",
                        "-d", database, "-XqAt", "-v", "ON_ERROR_STOP=1", "-c", statement],
                       dict(os.environ, PGPASSWORD=token))

    def write(name, value):
        destination = root / name
        destination.write_text(json.dumps(value))
        destination.chmod(0o600)
        return destination

    def app(action, definition, *options, artifact=None):
        return [args.java, "-Xmx256m", "-jar", (artifact or args.artifact).resolve(), action, definition, *options]

    def subscriptions(definition, pipeline):
        if args.local_journal:
            rows = json.loads(execute(app("status", definition)))["subscriptions"]
            return {row["id"]: row for row in rows}
        rows = pg("SELECT subscription_id,acknowledged,run_state,error_generation,coalesce(error_code,'')"
                  f" FROM sync_log.rm_subscription WHERE pipeline_id='{pipeline}'")
        result = {}
        for row in rows.splitlines():
            sub_id, ack, state, generation, code = row.split("|", 4)
            result[sub_id] = dict(acknowledged=int(ack), state=state, errorGeneration=int(generation), errorCode=code)
        return result

    def shard():
        receipt = subscriptions(configuration, "shards").get("pg")
        if receipt is None:
            raise RuntimeError("The shard subscription has not been initialized")
        return receipt

    def checkpoint():
        return str(shard()["acknowledged"])

    def recorded_rows():
        return pg("SELECT string_agg(id||':'||note,',' ORDER BY id) FROM curated.orders")

    def snapshot():
        return pg("SELECT snapshot_id FROM sync_meta.rm_sink_table WHERE pipeline_id='shards' AND subscription_id='pg'")

    def partition_for(key):
        return pg(f"SELECT n FROM generate_series(0,1) n WHERE "
                  f"satisfies_hash_partition('curated.orders'::regclass,2,n,{key}::bigint)")

    def leaf_name(partition):
        return ("archive" if str(partition) == "1" else "curated") + f".orders_p{partition}"

    def key_for(partition, first):
        return pg(f"SELECT k FROM generate_series({first},{first + 100}) k WHERE "
                  f"satisfies_hash_partition('curated.orders'::regclass,2,{partition},k::bigint) LIMIT 1")

    def assert_rejected(definition, code):
        result = execute(app("check", definition), return_error=True)
        assert result.returncode and code in result.stderr, result.stderr.replace(token, "[redacted]")

    def across_databases(original):
        stop(workers[-1], force=True)
        for name in ("shard_a", "shard_b"):
            pg("CREATE DATABASE " + name)
        mysql("CREATE TABLE sales.distributed(id BIGINT PRIMARY KEY,note VARCHAR(50)); "
              "INSERT INTO sales.distributed VALUES(2,'even'),(-3,'odd')")
        distributed = copy.deepcopy(original)
        distributed["pipelineId"] = "cross-db"
        distributed["source"]["serverId"] = 3199
        if args.local_journal:
            distributed["journal"]["path"] = str(root / "journal-cross-db")
        prototype = distributed["targets"].pop()
        for bucket, database in enumerate(("shard_a", "shard_b")):
            target = copy.deepcopy(prototype)
            target.update(id=database, url=prototype["url"].replace("/postgres?", "/" + database + "?"))
            target["tableRoutes"] = [dict(sourceDatabase="sales", sourceTable="distributed", targetNamespace="curated",
                                          targetTable="orders", shardKey="id", shardCount=2, shardBucket=bucket)]
            distributed["targets"].append(target)
        incomplete = copy.deepcopy(distributed)
        incomplete["targets"].pop()
        assert_rejected(write("incomplete.json", incomplete), "SHARD_BUCKET_ASSIGNMENT_INCOMPLETE")
        repeated_catalog = copy.deepcopy(distributed)
        repeated_catalog["targets"][1].update(url=distributed["targets"][0]["url"], mappings=dict(sales="second"))
        repeated_catalog["targets"][1]["tableRoutes"][0]["targetNamespace"] = "second"
        assert_rejected(write("repeated-catalog.json", repeated_catalog), "SHARD_BUCKET_ASSIGNMENT_INVALID")
        filename = write("cross-db.json", distributed)
        routes = json.loads(execute(app("check", filename)))["tableRoutes"]
        assert {route["shardBucket"] for route in routes} == {0, 1}

        def rows(database):
            return pg("SELECT coalesce(string_agg(id||':'||note,',' ORDER BY id),'') FROM curated.orders", database)

        def receipts():
            progress = subscriptions(filename, "cross-db")
            return ",".join(f"{sub_id}:{progress[sub_id]['acknowledged']}" for sub_id in sorted(progress))

        workers.append(launch(app("run", filename), "worker-buckets-1.log"))
        wait_for("each physical database receives only its shard, including a negative key", lambda:
                 receipts() == "shard_a:0,shard_b:0" and rows("shard_a") == "2:even" and rows("shard_b") == "-3:odd")
        pg("ALTER TABLE curated.orders ADD CONSTRAINT hold_move CHECK (note <> 'held')", "shard_b")
        mysql("UPDATE sales.distributed SET id=3,note='held' WHERE id=2")
        wait_for("the old database commits the delete while the destination database pauses", lambda:
                 receipts() == "shard_a:1,shard_b:0" and rows("shard_a") == "" and rows("shard_b") == "-3:odd"
                 and subscriptions(filename, "cross-db")["shard_b"]["state"] == "PAUSED")

        stop(workers[-1], force=True)
        mysql("INSERT INTO sales.distributed VALUES(4,'queued')")
        workers.append(launch(app("run", filename), "worker-buckets-2.log"))
        wait_for("a restarted Worker keeps the two independent receipt positions", lambda:
                 receipts() == "shard_a:2,shard_b:0" and rows("shard_a") == "4:queued")
        generation = str(subscriptions(filename, "cross-db")["shard_b"]["errorGeneration"])
        pg("ALTER TABLE curated.orders DROP CONSTRAINT hold_move", "shard_b")
        execute(app("resume", filename, "shard_b", generation))
        wait_for("the paused database replays the missing insert and both ledgers catch up", lambda:
                 receipts() == "shard_a:2,shard_b:2" and rows("shard_a") == "4:queued"
                 and rows("shard_b") == "-3:odd,3:held")

    def reshape_ratis(original, candidate, layout_table, retiring_schema=None):
        count = candidate["targets"][0]["tableRoutes"][0]["shardCount"]
        native_count = "SELECT count(*) FROM pg_inherits WHERE inhparent='reshape_target.orders'::regclass"
        nodes = ("owner", "worker", "voter")
        api_ports = {node: port() for node in nodes}
        peer_ports = {node: port() for node in nodes}
        group = "reshape-" + secrets.token_hex(6)
        key = base64.b64encode(secrets.token_bytes(32)).decode()
        auth = secrets.token_hex(24)
        servers_by_node = {}
        owner_state = root / "ratis-owner-state"
        pg("ALTER DATABASE postgres SET synchronous_commit TO off")
        for node in nodes:
            definitions = root / ("ratis-" + node + "-tasks")
            definitions.mkdir(mode=0o700)
            config = write("reshape-platform-" + node + ".json", {
                "bind": "127.0.0.1", "port": api_ports[node], "authToken": auth, "autoStart": False,
                "tasksDirectory": str(definitions), "dataDirectory": str(root / ("ratis-" + node + "-state")),
                "cluster": {"id": group, "nodeId": node, "heartbeatMillis": 500, "leaseMillis": 15000,
                            "ratis": {"peers": peer_ports, "commandKey": key, "voterOnlyNodes": ["voter"]}}
            })
            servers_by_node[node] = config
            workers.append(launch(app("serve", config), "reshape-" + node + ".log"))
        owner = workers[-3]

        def request(path, data=None, request_id=None, node="voter", expected=200):
            args_body = None if data is None else json.dumps(data).encode()
            headers = {"Authorization": "Bearer " + auth, "Content-Type": "application/json",
                       "X-Request-ID": request_id or "reshape_" + secrets.token_hex(12)}
            http = urllib.request.Request(f"http://127.0.0.1:{api_ports[node]}{path}", headers=headers, data=args_body)
            try:
                with urllib.request.urlopen(http, timeout=12) as response:
                    assert response.status == expected
                    return json.load(response)
            except urllib.error.HTTPError as failure:
                if failure.code == expected:
                    return json.load(failure)
                raise RuntimeError(f"HTTP {failure.code} during {path}") from failure
            except urllib.error.URLError as failure:
                raise RuntimeError(f"Console unavailable during {path}") from failure

        endpoint = "/api/tasks/hash-reshape"
        config_path = endpoint + "/configuration"
        for node in nodes:
            wait_for(f"native Ratis {node} becomes ready", lambda: request("/readyz", node=node))
        request("/api/tasks", {"config": original, "ownerNodeId": "owner"}, "reshape_create", expected=202)
        wait_for("voter reaches the existing stopped task on its owner", lambda: request(config_path).get("revision"))
        saved = request(config_path)
        draft = copy.deepcopy(saved["config"])
        draft["targets"][0]["tableRoutes"] = candidate["targets"][0]["tableRoutes"]
        body = {"config": draft, "expectedRevision": saved["revision"]}
        preview = request(config_path + "/validate", body)
        assert preview.get("migrationRequired") and preview.get("routeCutoverAvailable"), preview

        barrier = subprocess.Popen([args.psql, "-h", "127.0.0.1", "-p", str(pg_port), "-U", "postgres", "-d", "postgres",
                                    "-XqAt", "-v", "ON_ERROR_STOP=1", "-c",
                                    f"BEGIN; LOCK TABLE {layout_table} IN ACCESS SHARE MODE; SELECT pg_sleep(80)"],
                                   env=dict(os.environ, PGPASSWORD=token, PGAPPNAME="reshape_proof_barrier"),
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        workers.append(barrier)
        wait_for("read-only SQL barrier holds the shared layout table", lambda:
                 pg("SELECT count(*) FROM pg_stat_activity WHERE application_name='reshape_proof_barrier' AND wait_event='PgSleep'") == "1")
        request_id = "reshape_owner_recovery"
        route = config_path + "/route-cutover"
        queued = request(route, dict(body, expectedOwnerNodeId="owner"), request_id, expected=202)
        assert queued["phase"] == "QUEUED"
        wait_for("owner blocks before persisting PostgreSQL reshape evidence", lambda:
                 pg("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE "
                    "'%ADD COLUMN IF NOT EXISTS route_reshape_evidence%' AND pid<>pg_backend_pid()") == "1", timeout=20)
        owner_state.chmod(0o500)
        try:
            assert pg("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='reshape_proof_barrier'") == "t"
            wait_for("PostgreSQL commits the reshape while durable owner publication is blocked", lambda:
                     pg(native_count) == str(count))
            persisted = json.loads((owner_state / "controller.json").read_text())
            pending = next(op for op in persisted["tasks"]["hash-reshape"]["operations"] if op["id"] == request_id)
            assert pending["status"] == "PENDING"
            stop(owner, force=True)
        finally:
            owner_state.chmod(0o700)
        servers[0].send_signal(signal.SIGQUIT)
        servers[0].wait(timeout=10)
        servers[0] = launch([args.postgres_bin / "postgres", "-D", root / "postgres", "-p", str(pg_port),
                             "-h", "127.0.0.1", "-k", root], "postgres-reshape-restart.log")
        wait_for("the committed layout survives immediate PostgreSQL restart", lambda: pg(native_count) == str(count))
        competing = copy.deepcopy(candidate)
        competing["pipelineId"] = "hash-reshape-competitor"
        competing["source"]["serverId"] += 1
        if retiring_schema:
            competing["targets"][0].update(mappings={"sales": retiring_schema}, tableRoutes=[
                dict(sourceDatabase="sales", sourceTable="reshape_items",
                     targetNamespace=retiring_schema, targetTable="released_namespace_probe")])
        rejected = request("/api/tasks", {"config": competing, "ownerNodeId": "worker"}, "reshape_competitor", expected=202)
        compete_url = "/api/tasks/hash-reshape-competitor/control-commands/" + rejected["requestId"]
        wait_for("another node cannot claim the reserved schema while the original owner is down", lambda:
                 request(compete_url).get("phase") == "REJECTED", timeout=25)
        assert request(compete_url)["code"] == "DESTINATION_OVERLAP"
        workers.append(launch(app("serve", servers_by_node["owner"]), "reshape-owner-restarted.log"))
        url = endpoint + "/control-commands/" + request_id
        wait_for("the returning Ratis owner reconciles and publishes the original reshape request", lambda:
                 request(url).get("phase") == "SUCCEEDED", timeout=85)
        assert request(url)["code"] == "ROUTE_CUTOVER_ALREADY_APPLIED"
        assert request(config_path)["config"]["targets"][0]["tableRoutes"][0]["shardCount"] == count
        result = next(op["result"] for op in request(endpoint, node="owner")["operations"] if op["id"] == request_id)
        if retiring_schema:
            competing["pipelineId"] = "hash-reshape-after-recovery"
            competing["source"]["serverId"] += 1
            created = request("/api/tasks", {"config": competing, "ownerNodeId": "worker"},
                              "reshape_released_schema", expected=202)
            released_url = "/api/tasks/hash-reshape-after-recovery/control-commands/" + created["requestId"]
            wait_for("the competing request settles after release of the retired schema", lambda:
                     request(released_url).get("phase") in ("SUCCEEDED", "REJECTED"), timeout=25)
            released = request(released_url)
            assert released["phase"] == "SUCCEEDED", released
            print("PASS a separate task acquires the old-only schema after atomic Ratis publication", flush=True)

        def start():
            status = request(endpoint, node="owner")
            request(endpoint + "/actions", {"action": "START", "expectedRevision": status["revision"],
                                            "expectedOwnerNodeId": "owner"}, "reshape_resume_worker", expected=202)

        return result, start

    def verify_reshape(original, journal_url):
        stop(workers[-1])
        original_count, expanded_count = (3, 32) if args.reshape_wide else (2, 4)
        expected_rows = 100_000 if args.reshape_capacity else 257
        expanded_schemas = ([f"reshape_edge_{i:02d}" for i in range(expanded_count)] if args.reshape_wide
                            else ["reshape_target"] * expanded_count)
        note_width = 1024 if args.reshape_capacity else 50
        mysql(f"CREATE TABLE sales.reshape_items(id BIGINT PRIMARY KEY,note VARCHAR({note_width})); "
              "INSERT INTO sales.reshape_items VALUES "
              + ",".join(f"({row},{'NULL' if row % 7 == 0 else repr('row-'+str(row))})" for row in range(-128, 129)))
        if args.reshape_capacity:
            mysql("""
                INSERT INTO sales.reshape_items
                WITH RECURSIVE digits (n) AS (
                  SELECT 0 UNION ALL SELECT n+1 FROM digits WHERE n<9
                )
                SELECT id, IF(MOD(id,7)=0,NULL,CONCAT('扩容-',LPAD(id,960,'x')))
                  FROM (SELECT 10000 + a.n + 10*b.n + 100*c.n + 1000*d.n + 10000*e.n AS id
                          FROM digits a CROSS JOIN digits b CROSS JOIN digits c CROSS JOIN digits d CROSS JOIN digits e) seed
                 WHERE id < 109743
                """)
        if args.reshape_count_matrix:
            mysql("CREATE DATABASE side_source; CREATE TABLE side_source.reused_leaf(id BIGINT PRIMARY KEY,note VARCHAR(50)); "
                  "INSERT INTO side_source.reused_leaf VALUES(1,'unrelated owner')")
        original = copy.deepcopy(original)
        original["pipelineId"] = "hash-reshape"
        original["source"]["serverId"] = 3377
        original["journal"] = dict(mode="EXTERNAL", product="POSTGRESQL", url=journal_url, namespace="sync_log",
                                   username="postgres", password=token)
        original["targets"][0].update(mappings={"sales": "reshape_target"}, explicitTablesOnly=True,
                                      tableRoutes=[dict(sourceDatabase="sales", sourceTable="reshape_items",
                                                        targetNamespace="reshape_target", targetTable="orders",
                                                        shardKey="id", shardCount=original_count)])
        candidate = copy.deepcopy(original)
        expanded_rule = candidate["targets"][0]["tableRoutes"][0]
        expanded_rule["shardCount"] = expanded_count
        if args.reshape_wide:
            expanded_rule["shardSchemas"] = expanded_schemas
        previous = write("hash-reshape-original.json", original)
        next_file = write("hash-reshape-candidate.json", candidate)
        layout_filter = " WHERE pipeline_id='hash-reshape' AND subscription_id='pg'"
        layout_table = "sync_meta.rm_sink_shard_layout"
        parent = "reshape_target.orders"

        def cutover(error=None, left=previous, right=next_file, artifact=None):
            command = app("migrate-postgres-route", left, right, "--confirm-offline", artifact=artifact)
            if error:
                report = execute(command, return_error=True)
                assert report.returncode and error in report.stderr, report.stderr
                return
            return json.loads(execute(command, timeout=45))

        def acknowledged():
            return pg("SELECT acknowledged FROM sync_log.rm_subscription" + layout_filter)

        def snapshot_id():
            return pg("SELECT snapshot_id FROM sync_meta.rm_sink_table" + layout_filter)

        def native_ids():
            return pg("SELECT string_agg(inhrelid::text,',' ORDER BY substring(leaf.relname FROM '^orders_p([0-9]+)$')::integer) "
                      "FROM pg_inherits JOIN pg_class leaf ON leaf.oid=inhrelid "
                      "WHERE inhparent='reshape_target.orders'::regclass").split(",")

        def state():
            return (pg(f"SELECT '{parent}'::regclass::oid, 'reshape_target.orders_pkey'::regclass::oid"), native_ids(),
                    pg(f"SELECT md5(jsonb_agg(to_jsonb(t) ORDER BY id)::text) FROM {parent} t"), snapshot_id(), acknowledged(),
                    pg("SELECT generation,fingerprint FROM sync_log.rm_job WHERE pipeline_id='hash-reshape'"),
                    pg(f"SELECT layout_hash FROM {layout_table}{layout_filter}"),
                    pg("SELECT string_agg(table_name,',' ORDER BY table_name) FROM reshape_target._rivomesh_owner "
                       "WHERE pipeline_id='hash-reshape'"))

        def verify_placements(config, past):
            rule = config["targets"][0]["tableRoutes"][0]
            schemas = rule.get("shardSchemas", [rule["targetNamespace"]] * rule["shardCount"])
            expected = {(schema, f"orders_p{i}") for i, schema in enumerate(schemas)}
            actual = pg("SELECT n.nspname,c.relname,pg_get_expr(c.relpartbound,c.oid) FROM pg_inherits i "
                        "JOIN pg_class c ON c.oid=i.inhrelid JOIN pg_namespace n ON n.oid=c.relnamespace "
                        "WHERE i.inhparent='reshape_target.orders'::regclass").splitlines()
            assert set(actual) == {f"{schema}|orders_p{i}|FOR VALUES WITH (modulus {len(schemas)}, remainder {i})"
                                   for i, schema in enumerate(schemas)}, actual
            expected.add(("reshape_target", "orders"))
            for schema in set(schemas) | set(past) | {"reshape_target"}:
                actual = pg(f"SELECT table_name FROM {schema}._rivomesh_owner WHERE pipeline_id='hash-reshape' ORDER BY table_name")
                assert set(actual.splitlines()) == {name for namespace, name in expected if namespace == schema}, (schema, actual)

        workers.append(launch(app("run", previous), "worker-reshape-1.log"))
        wait_for(f"{expected_rows:,} MySQL snapshot rows reach {original_count} native PostgreSQL leaves", lambda:
                 acknowledged() == "0" and bool(snapshot_id()) and len(native_ids()) == original_count
                 and pg(f"SELECT count(*) FROM {parent}") == str(expected_rows), timeout=180 if args.reshape_capacity else 75)
        mysql("UPDATE sales.reshape_items SET note='before cut' WHERE id=12")
        wait_for("the original Worker checkpoints live MySQL DML", lambda: acknowledged() == "1")
        cutover("ROUTE_CUTOVER_STOP_WORKER_REQUIRED")
        stop(workers[-1])
        wait_for("the original Worker releases its journal", lambda: pg("SELECT owner IS NULL OR "
                 "lease_until<EXTRACT(EPOCH FROM clock_timestamp())*1000 FROM sync_log.rm_job WHERE pipeline_id='hash-reshape'") == "t")

        pg(f"CREATE VIEW public.reshape_view AS SELECT id,note FROM {parent}")
        view_oid = pg("SELECT 'public.reshape_view'::regclass::oid")
        before = state()
        verify_placements(original, [])
        old_writer = subprocess.Popen([args.psql, "-h", "127.0.0.1", "-p", str(pg_port), "-U", "postgres", "-d", "postgres",
                                       "-XqAt", "-v", "ON_ERROR_STOP=1", "-c", "BEGIN; "
                                       "LOCK TABLE reshape_target.orders_p0 IN ROW EXCLUSIVE MODE; SELECT pg_sleep(60)"],
                                      env=dict(os.environ, PGPASSWORD=token, PGAPPNAME="reshape_existing_writer"),
                                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        workers.append(old_writer)
        wait_for("an open session holds a PostgreSQL leaf write lock", lambda:
                 pg("SELECT count(*) FROM pg_stat_activity WHERE application_name='reshape_existing_writer' AND wait_event='PgSleep'") == "1")
        cutover("ROUTE_CUTOVER_RESHAPE_RELATION_BUSY")
        assert pg("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='reshape_existing_writer'") == "t"
        assert state() == before
        pg("CREATE PUBLICATION reshape_leaf_profile FOR TABLE reshape_target.orders_p0")
        cutover("ROUTE_CUTOVER_RESHAPE_DEPENDENCY_UNSUPPORTED")
        assert state() == before
        pg("DROP PUBLICATION reshape_leaf_profile")
        pg("CREATE VIEW public.leaf_profile AS SELECT id FROM reshape_target.orders_p0")
        cutover("ROUTE_CUTOVER_RESHAPE_DEPENDENCY_UNSUPPORTED")
        pg("DROP VIEW public.leaf_profile")
        pg("ALTER TABLE reshape_target.orders_p0 ALTER COLUMN note SET (n_distinct=5)")
        cutover("ROUTE_CUTOVER_RESHAPE_DEPENDENCY_UNSUPPORTED")
        pg("ALTER TABLE reshape_target.orders_p0 ALTER COLUMN note RESET (n_distinct)")
        collision_bucket = expanded_count - 1
        collision_schema = expanded_schemas[collision_bucket]
        collision = f"{collision_schema}.orders_p{collision_bucket}"
        if args.reshape_wide:
            pg(f"CREATE SCHEMA {collision_schema}")
        pg(f"CREATE TABLE {collision} (id bigint)")
        cutover("ROUTE_CUTOVER_DESTINATION_EXISTS")
        pg(f"DROP TABLE {collision}")
        if args.reshape_wide:
            pg(f"DROP SCHEMA {collision_schema}")
        extra_count = 100_001 - expected_rows
        pg(f"INSERT INTO {parent} SELECT id,'over quota' FROM generate_series(1000000,{999999 + extra_count}) id")
        cutover("ROUTE_CUTOVER_RESHAPE_COPY_LIMIT")
        pg(f"DELETE FROM {parent} WHERE id >= 1000000")
        pg(f"ALTER TABLE {layout_table} ADD COLUMN IF NOT EXISTS route_reshape_evidence VARCHAR(2048); "
           f"ALTER TABLE {layout_table} ADD CONSTRAINT fixture_no_proof CHECK (route_reshape_evidence IS NULL)")
        cutover("fixture_no_proof")
        assert state() == before
        if args.reshape_wide:
            assert pg("SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'reshape_edge_%'") == "0"
        else:
            assert pg("SELECT to_regclass('reshape_target.orders_p2') IS NULL AND to_regclass('reshape_target.orders_p3') IS NULL") == "t"
        pg(f"ALTER TABLE {layout_table} DROP CONSTRAINT fixture_no_proof")
        print("PASS stopped reshape rejects external dependencies, occupied names and copy limits, and late proof failure rolls back", flush=True)

        ratis_first = args.ratis_reshape and not (args.reshape_count_matrix or args.reshape_wide)
        started = time.monotonic()
        applied, resume = reshape_ratis(original, candidate, layout_table) if ratis_first else (cutover(artifact=args.reshape_v1_artifact), None)
        if args.reshape_capacity:
            duration = time.monotonic() - started
            canonical_bytes = int(pg(f"SELECT sum(octet_length(to_jsonb(row_data)::text)) FROM {parent} row_data"))
            relation_bytes = int(pg(f"SELECT sum(pg_total_relation_size(inhrelid)) FROM pg_inherits "
                                    f"WHERE inhparent='{parent}'::regclass"))
            assert canonical_bytes > 16 * 1024**2 and relation_bytes > 64 * 1024**2
            print(f"RESHAPE_CAPACITY rows={expected_rows} canonicalBytes={canonical_bytes} relationBytes={relation_bytes} "
                  f"ratis={ratis_first} fixtureSeconds={duration:.3f}", flush=True)
        after = state()
        initial_code = "ROUTE_CUTOVER_ALREADY_APPLIED" if ratis_first else "ROUTE_CUTOVER_APPLIED"
        assert applied["code"] == initial_code and applied["sequence"] == "1"
        assert applied["hashReshape"] == {"previousLeaves": original_count, "currentLeaves": expanded_count, "parentOid": before[0].split("|")[0],
                                          "previousLeafOids": before[1], "currentLeafOids": after[1], "verifiedRows": expected_rows}
        assert before[0] == after[0] and before[2:5] == after[2:5]
        assert before[5].split("|")[0] == after[5].split("|")[0] and before[6] != after[6]
        assert not set(before[1]) & set(after[1]) and len(after[1]) == expanded_count
        verify_placements(candidate, [])
        assert pg("SELECT 'public.reshape_view'::regclass::oid") == view_oid
        assert dict(applied, code="ROUTE_CUTOVER_ALREADY_APPLIED") == cutover()
        pg(f"UPDATE {parent} SET note='tampered' WHERE id=12")
        cutover("ROUTE_CUTOVER_RESHAPE_EVIDENCE_CHANGED")
        pg(f"UPDATE {parent} SET note='before cut' WHERE id=12")
        assert state() == after
        assert "JOURNAL_IDENTITY_MISMATCH" in execute(app("status", previous), return_error=True).stderr
        print(f"PASS both fingerprints, {expanded_count} native leaf OIDs and the same parent/rows are verified on replay", flush=True)

        old_bucket = pg(f"SELECT tableoid='{collision}'::regclass FROM {parent} WHERE id=12")
        new_bucket = collision_bucket - 1 if old_bucket == "t" else collision_bucket
        next_leaf = f"{expanded_schemas[new_bucket]}.orders_p{new_bucket}"
        new_id = pg(f"SELECT id FROM generate_series(1000,2000) id WHERE "
                    f"satisfies_hash_partition('{parent}'::regclass,{expanded_count},{new_bucket},id::bigint) LIMIT 1")
        mysql(f"UPDATE sales.reshape_items SET id={new_id},note='after cut' WHERE id=12")
        if resume:
            resume()
        else:
            workers.append(launch(app("run", next_file), "worker-reshape-2.log"))
        wait_for("real MySQL CDC moves the updated key to a new leaf and retains the original snapshot", lambda:
                 acknowledged() == "2" and snapshot_id() == before[3]
                 and pg(f"SELECT id,note,tableoid='{next_leaf}'::regclass FROM {parent} "
                        f"WHERE id IN (12,{new_id})") == f"{new_id}|after cut|t")

        if not (args.reshape_count_matrix or args.reshape_wide):
            return
        stop(workers[-1])
        wait_for("the expanded Worker releases its journal for subsequent reshape", lambda:
                 pg("SELECT owner IS NULL OR lease_until<EXTRACT(EPOCH FROM clock_timestamp())*1000 "
                    "FROM sync_log.rm_job WHERE pipeline_id='hash-reshape'") == "t")

        if args.reshape_wide:
            at_cut = state()
            if args.ratis_reshape:
                reduced, resume = reshape_ratis(candidate, original, layout_table, expanded_schemas[-1])
            else:
                reduced = cutover(left=next_file, right=previous)
            shrunk = state()
            assert reduced["sequence"] == at_cut[4] == "2"
            assert reduced["hashReshape"] == {"previousLeaves": 32, "currentLeaves": 3, "parentOid": before[0].split("|")[0],
                                             "previousLeafOids": at_cut[1], "currentLeafOids": shrunk[1], "verifiedRows": 257}
            assert shrunk[0] == at_cut[0] and shrunk[2:5] == at_cut[2:5]
            assert not set(shrunk[1]) & set(at_cut[1]) and shrunk[6] != at_cut[6]
            assert pg("SELECT 'public.reshape_view'::regclass::oid") == view_oid
            verify_placements(original, expanded_schemas)
            assert dict(reduced, code="ROUTE_CUTOVER_ALREADY_APPLIED") == cutover(left=next_file, right=previous)
            mysql(f"UPDATE sales.reshape_items SET note='after reduction to 3' WHERE id={new_id}")
            if args.ratis_reshape:
                resume()
            else:
                workers.append(launch(app("run", previous), "worker-reshape-wide-resume.log"))
            wait_for("the Worker keeps its original snapshot and reaches sequence 3 after reduction", lambda:
                     acknowledged() == "3" and snapshot_id() == before[3]
                     and pg(f"SELECT note FROM {parent} WHERE id={new_id}") == "after reduction to 3")
            return

        current, current_file, current_count = candidate, next_file, 4
        for step, count in enumerate((8, 4, 2, 8, 2), start=1):
            proposed = copy.deepcopy(current)
            proposed_rule = proposed["targets"][0]["tableRoutes"][0]
            proposed_rule["shardCount"] = count
            if args.reshape_cross_schema and step == 4:
                proposed_rule["shardSchemas"] = ["reshape_target", "reshape_old_a", "reshape_target", "reshape_old_b"] * 2
            if args.reshape_cross_schema and step == 5:
                proposed_rule["shardSchemas"] = ["reshape_new_a", "reshape_new_b"]
            proposed_file = write(f"hash-reshape-{step}.json", proposed)
            old = state()
            if step == 2:
                proof = pg(f"SELECT route_reshape_evidence FROM {layout_table}{layout_filter}")
                pg(f"ALTER TABLE {layout_table} ADD CONSTRAINT fixture_hold_proof CHECK "
                   f"(pipeline_id<>'hash-reshape' OR route_reshape_evidence=$fixture${proof}$fixture$)")
                cutover("fixture_hold_proof", current_file, proposed_file)
                assert state() == old and pg(f"SELECT route_reshape_evidence FROM {layout_table}{layout_filter}") == proof
                pg(f"ALTER TABLE {layout_table} DROP CONSTRAINT fixture_hold_proof")
                print("PASS a late shrink failure restores the prior receipt, eight leaves and all original ownership", flush=True)
                mysql(f"UPDATE sales.reshape_items SET note='after failed reduction' WHERE id={new_id}")
                recovered_worker = launch(app("run", current_file), "worker-reshape-after-rollback.log")
                workers.append(recovered_worker)
                wait_for("the original eight-leaf Worker resumes after the failed reduction", lambda:
                         acknowledged() == "3" and snapshot_id() == before[3]
                         and pg(f"SELECT note FROM {parent} WHERE id={new_id}") == "after failed reduction")
                stop(recovered_worker)
                wait_for("the eight-leaf Worker releases the journal at the new cut", lambda:
                         pg("SELECT owner IS NULL OR lease_until<EXTRACT(EPOCH FROM clock_timestamp())*1000 "
                            "FROM sync_log.rm_job WHERE pipeline_id='hash-reshape'") == "t")
                old = state()
            if args.reshape_cross_schema and step == 4:
                pg("CREATE ROLE reshape_foreign_owner NOLOGIN; CREATE SCHEMA reshape_old_a AUTHORIZATION reshape_foreign_owner")
                cutover("ROUTE_CUTOVER_RESHAPE_SCHEMA_OWNERSHIP", current_file, proposed_file)
                assert state() == old
                pg("DROP SCHEMA reshape_old_a; DROP ROLE reshape_foreign_owner")
                pg("CREATE SCHEMA reshape_old_a; CREATE TABLE reshape_old_a._rivomesh_owner "
                   "(table_name varchar(128) PRIMARY KEY, pipeline_id varchar(128) NOT NULL, "
                   "subscription_id varchar(128) NOT NULL, generation varchar(128) NOT NULL CHECK (generation <> ''))")
                cutover("ROUTE_CUTOVER_RESHAPE_SCHEMA_OWNERSHIP", current_file, proposed_file)
                assert state() == old
                pg("DROP TABLE reshape_old_a._rivomesh_owner; DROP SCHEMA reshape_old_a")
                proof = pg(f"SELECT route_reshape_evidence FROM {layout_table}{layout_filter}")
                pg(f"ALTER TABLE {layout_table} ADD CONSTRAINT fixture_hold_schema CHECK "
                   f"(pipeline_id<>'hash-reshape' OR route_reshape_evidence=$fixture${proof}$fixture$)")
                cutover("fixture_hold_schema", current_file, proposed_file)
                assert state() == old and pg("SELECT count(*) FROM pg_namespace WHERE nspname IN ('reshape_old_a','reshape_old_b')") == "0"
                pg(f"ALTER TABLE {layout_table} DROP CONSTRAINT fixture_hold_schema")
                print("PASS foreign ownership and nonstandard ownership tables are rejected, and late failure removes uncommitted schemas", flush=True)
            use_ratis = args.ratis_reshape and step == 5
            if use_ratis:
                result, resume = reshape_ratis(current, proposed, layout_table, "reshape_old_a" if args.reshape_cross_schema else None)
            else:
                result = cutover(left=current_file, right=proposed_file)
            new = state()
            assert result["sequence"] == old[4] and result["hashReshape"] == {
                "previousLeaves": current_count, "currentLeaves": count, "parentOid": old[0].split("|")[0],
                "previousLeafOids": old[1], "currentLeafOids": new[1], "verifiedRows": 257}
            assert old[0] == new[0] and old[2:5] == new[2:5]
            assert old[5].split("|")[0] == new[5].split("|")[0] and old[6] != new[6]
            assert not set(old[1]) & set(new[1])
            verify_placements(proposed, current["targets"][0]["tableRoutes"][0].get("shardSchemas", []))
            if args.reshape_cross_schema and step == 5:
                assert pg("SELECT to_regclass('reshape_old_a.orders_p1') IS NULL AND "
                          "to_regclass('reshape_old_b.orders_p3') IS NULL") == "t"
            assert pg("SELECT 'public.reshape_view'::regclass::oid") == view_oid
            assert dict(result, code="ROUTE_CUTOVER_ALREADY_APPLIED") == cutover(left=current_file, right=proposed_file)
            print(f"PASS {current_count}→{count} preserves exact cut and rows with retired claims removed", flush=True)
            if step == 2:
                unrelated = copy.deepcopy(proposed)
                unrelated["pipelineId"] = "reused-leaf"
                unrelated["source"]["serverId"] = 3379
                unrelated["databases"] = ["side_source"]
                unrelated["targets"][0]["mappings"] = {"side_source": "reshape_target"}
                unrelated["targets"][0]["tableRoutes"] = [dict(sourceDatabase="side_source", sourceTable="reused_leaf",
                                                            targetNamespace="reshape_target", targetTable="orders_p7")]
                unrelated_file = write("hash-reused-leaf.json", unrelated)
                unrelated_worker = launch(app("run", unrelated_file), "worker-reshape-reused-leaf.log")
                workers.append(unrelated_worker)
                wait_for("another scoped Worker acquires the retired leaf name", lambda:
                         pg("SELECT note FROM reshape_target.orders_p7 WHERE id=1") == "unrelated owner")
                assert dict(result, code="ROUTE_CUTOVER_ALREADY_APPLIED") == cutover(left=current_file, right=proposed_file)
                cutover("ROUTE_CUTOVER_DESTINATION_EXISTS", proposed_file, current_file)
                stop(unrelated_worker)
                assert pg("SELECT pipeline_id FROM reshape_target._rivomesh_owner WHERE table_name='orders_p7'") == "reused-leaf"
                pg("DROP TABLE reshape_target.orders_p7; DELETE FROM reshape_target._rivomesh_owner WHERE pipeline_id='reused-leaf'")
                print("PASS replay leaves the unrelated claim intact and reverse expansion refuses its occupied name", flush=True)
            if args.reshape_cross_schema and step == 4:
                cross_key = pg(f"SELECT id FROM generate_series(3000,4000) id WHERE "
                               f"satisfies_hash_partition('{parent}'::regclass,8,3,id::bigint) LIMIT 1")
                mysql(f"UPDATE sales.reshape_items SET id={cross_key},note='remote leaf' WHERE id={new_id}")
                cross_worker = launch(app("run", proposed_file), "worker-reshape-cross-schema.log")
                workers.append(cross_worker)
                wait_for("the Worker uses the new schema and continues the original snapshot", lambda:
                         acknowledged() == "4" and snapshot_id() == before[3]
                         and pg(f"SELECT id,note,tableoid='reshape_old_b.orders_p3'::regclass FROM {parent} "
                                f"WHERE id IN ({new_id},{cross_key})") == f"{cross_key}|remote leaf|t")
                new_id = cross_key
                stop(cross_worker)
                wait_for("the Worker releases its unchanged journal after using the new schema", lambda:
                         pg("SELECT owner IS NULL OR lease_until<EXTRACT(EPOCH FROM clock_timestamp())*1000 "
                            "FROM sync_log.rm_job WHERE pipeline_id='hash-reshape'") == "t")
                print("PASS real MySQL CDC moves a row to a leaf in a new PostgreSQL schema", flush=True)
            current, current_file, current_count = proposed, proposed_file, count

        mysql(f"UPDATE sales.reshape_items SET note='after all reshapes' WHERE id={new_id}")
        if args.ratis_reshape:
            resume()
        else:
            workers.append(launch(app("run", current_file), "worker-reshape-matrix-resume.log"))
        final_sequence = "5" if args.reshape_cross_schema else "4"
        wait_for("real CDC resumes from the previous cut on the final two-leaf layout", lambda:
                 acknowledged() == final_sequence and snapshot_id() == before[3]
                 and pg(f"SELECT note FROM {parent} WHERE id={new_id}") == "after all reshapes")
        if args.reshape_cross_schema:
            assert pg(f"SELECT n.nspname FROM {parent} t JOIN pg_class c ON c.oid=t.tableoid "
                      f"JOIN pg_namespace n ON n.oid=c.relnamespace WHERE t.id={new_id}") in ("reshape_new_a", "reshape_new_b")
            print("PASS resumed Worker advances the existing cut on the two replacement schema placements", flush=True)

    def verify_staged_reshape(original, url):
        stop(workers[-1])
        destination = "staged_target"
        target_url = url.replace("/postgres?", f"/{destination}?")
        pg(f"CREATE ROLE stage_owner LOGIN PASSWORD '{token}'; CREATE ROLE stage_reader LOGIN PASSWORD '{token}'; "
           "CREATE SCHEMA _rivomesh_rekey AUTHORIZATION stage_owner; "
           "GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO stage_owner")
        pg(f"CREATE DATABASE {destination} OWNER stage_owner")

        def target(statement):
            return pg(statement, destination)

        target("GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO stage_owner")
        mysql("CREATE TABLE sales.stage_items(id BIGINT PRIMARY KEY,note VARCHAR(900));")
        mysql("""
            INSERT INTO sales.stage_items
            WITH RECURSIVE digits(n) AS (
              SELECT 0 UNION ALL SELECT n+1 FROM digits WHERE n<9
            )
            SELECT id,IF(MOD(id,7)=0,NULL,RPAD(CONCAT('payload-',id),820,'-')) FROM (
              SELECT a.n+10*b.n+100*c.n+1000*d.n+10000*e.n+100000*f.n-128 AS id
              FROM digits a CROSS JOIN digits b CROSS JOIN digits c CROSS JOIN digits d
              CROSS JOIN digits e CROSS JOIN digits f WHERE f.n<3
            ) seed WHERE id<200129
            """)
        task = copy.deepcopy(original)
        task["pipelineId"] = "hash-staged"
        task["source"]["serverId"] += 110
        task["journal"].update(url=target_url, username="stage_owner")
        task["targets"][0].update(url=target_url, username="stage_owner", tableRoutes=[dict(
            sourceDatabase="sales", sourceTable="stage_items", targetNamespace="curated", targetTable="orders",
            shardKey="id", shardCount=2)])
        candidate = copy.deepcopy(task)
        candidate["targets"][0]["tableRoutes"][0]["shardCount"] = 4
        original_config, candidate_config = write("stage-original.json", task), write("stage-candidate.json", candidate)

        def gate():
            return pg(f"SELECT datallowconn,has_database_privilege('stage_reader',datname,'CONNECT') "
                      f"FROM pg_database WHERE datname='{destination}'")

        def alter_fixture(statement):
            assert gate() == "f|f"
            pg(f"ALTER DATABASE {destination} ALLOW_CONNECTIONS true")
            try:
                return target(statement)
            finally:
                pg(f"ALTER DATABASE {destination} ALLOW_CONNECTIONS false")

        def identities():
            return target("SELECT 'curated.orders'::regclass::oid, 'curated.orders_pkey'::regclass::oid, "
                          "'curated.stage_reader_view'::regclass::oid")

        def layout():
            return target("SELECT string_agg(inhrelid::text,',' ORDER BY inhrelid) FROM pg_inherits "
                          "WHERE inhparent='curated.orders'::regclass")

        def checkpoint():
            return target("SELECT generation,epoch,next_seq,captured FROM sync_log.rm_job"), target(
                 "SELECT snapshot_id,row_count FROM sync_meta.rm_sink_table")

        worker = launch(app("run", original_config), "worker-staged-before.log")
        workers.append(worker)
        wait_for("the actual Worker snapshots 200,257 keyed source rows", lambda:
                 target("SELECT count(*) FROM curated.orders") == "200257"
                 and target("SELECT acknowledged FROM sync_log.rm_subscription") == "0", timeout=100)
        mysql("UPDATE sales.stage_items SET note='before staged resize' WHERE id=12")
        wait_for("the original worker applies real MySQL CDC", lambda: target("SELECT acknowledged FROM sync_log.rm_subscription") == "1")
        stop(worker)
        wait_for("the original worker releases its journal", lambda:
                 target("SELECT owner IS NULL OR lease_until<EXTRACT(EPOCH FROM clock_timestamp())*1000 FROM sync_log.rm_job") == "t")
        target("CREATE VIEW curated.stage_reader_view AS SELECT id,note FROM curated.orders")
        before_identity, before_layout, before_cut = identities(), layout(), checkpoint()
        plan = root / "staged-plan.json"
        reviewed = json.loads(execute(app("review-postgres-staged-reshape", original_config, candidate_config,
                                         "--operation", "oversized", "--export-plan", plan)))
        assert reviewed["code"] == "POSTGRES_STAGED_RESHAPE_REVIEWED" and reviewed["sequence"] == 1
        assert reviewed["rows"] == 200257 and reviewed["ranges"] > 40
        apply = app("apply-postgres-staged-reshape", original_config, candidate_config, "--plan", plan,
                    "--expect-plan-sha256", reviewed["sha256"], "--confirm-offline-exclusive-database")
        invalid = apply.copy()
        invalid[-2] = "0"*64
        expected = execute(invalid, return_error=True)
        assert expected.returncode and "POSTGRES_STAGED_RESHAPE_APPROVAL_CHANGED" in expected.stderr and gate() == "t|t", expected.stderr
        target("""
            CREATE FUNCTION sync_meta.hold_copy() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
              IF (to_jsonb(NEW)->>'route_staged_reshape')::jsonb->>'copied' = '2' THEN
                 PERFORM pg_sleep(30);
              END IF;
              RETURN NEW;
            END $$;
            CREATE TRIGGER stage_fault_point BEFORE UPDATE ON sync_meta.rm_sink_shard_layout
              FOR EACH ROW EXECUTE FUNCTION sync_meta.hold_copy();
            """)
        copier = launch(apply, "worker-staged-abrupt.log")
        workers.append(copier)
        wait_for("staged resize commits the first chunk and holds the second chunk before commit", lambda:
                 gate() == "f|f" and pg("SELECT count(*) FROM pg_stat_activity WHERE datname='staged_target' AND wait_event='PgSleep'") == "1")
        stop(copier, force=True)
        servers[0].send_signal(signal.SIGQUIT)
        servers[0].wait(timeout=12)
        servers[0] = launch([args.postgres_bin / "postgres", "-D", root / "postgres", "-p", str(pg_port),
                             "-h", "127.0.0.1", "-k", root], "postgres-staged-restarted.log")
        wait_for("PostgreSQL restart retains the denied reader admission", lambda: gate() == "f|f")
        stage = alter_fixture("SELECT nspname FROM pg_namespace WHERE nspname LIKE '_rm_hash_stage_%'")
        assert stage.startswith("_rm_hash_stage_")
        assert alter_fixture(f"SELECT number FROM {stage}.copy_ranges") == "0"
        assert alter_fixture("SELECT (route_staged_reshape::jsonb)->>'copied' FROM sync_meta.rm_sink_shard_layout") == "1"
        print("PASS PostgreSQL restart retains the verified first copy and rolls back the unfinished second copy", flush=True)

        saved = alter_fixture(f"SELECT evidence FROM {stage}.copy_ranges WHERE number=0")
        alter_fixture(f"DELETE FROM {stage}.copy_ranges WHERE number=0")
        refused = execute(apply, return_error=True)
        assert refused.returncode and "POSTGRES_STAGED_RESHAPE_RANGE_RECEIPT_CHANGED" in refused.stderr and gate() == "f|f", refused.stderr
        alter_fixture(f"INSERT INTO {stage}.copy_ranges VALUES (0,'{saved}'); DROP TRIGGER stage_fault_point ON sync_meta.rm_sink_shard_layout")
        bucket = alter_fixture("SELECT i FROM generate_series(0,3) i WHERE "
                               "pg_catalog.satisfies_hash_partition('curated.orders'::regclass,4,i,12::bigint)")
        alter_fixture(f"UPDATE {stage}.orders_p{bucket} SET note='invalid' WHERE id=12")
        refused = execute(apply, return_error=True)
        assert refused.returncode and "POSTGRES_STAGED_RESHAPE_RANGE_ROWS_CHANGED" in refused.stderr and gate() == "f|f", refused.stderr
        alter_fixture(f"UPDATE {stage}.orders_p{bucket} SET note='before staged resize' WHERE id=12")
        print("PASS missing receipt and changed staged row refuse recovery while readers remain fenced", flush=True)
        if args.abort_staged_reshape:
            original_result = json.loads(execute([*apply, "--abort"], timeout=120))
            assert original_result == dict(code="POSTGRES_STAGED_RESHAPE_ORIGINAL", operation="oversized", rows=200257, replay=False, sequence=1)
            assert checkpoint() == before_cut and identities() == before_identity and layout() == before_layout and gate() == "t|t"
            assert target(f"SELECT count(*) FROM pg_namespace WHERE nspname='{stage}'") == "0"
            mysql("UPDATE sales.stage_items SET id=-1000,note='after staged abort' WHERE id=12")
            workers.append(launch(app("run", original_config), "worker-staged-after-abort.log"))
            wait_for("approved abort restores the original topology, removes verified temporary state and resumes old Worker", lambda:
                     target("SELECT acknowledged FROM sync_log.rm_subscription") == "2"
                     and target("SELECT id||':'||note FROM curated.stage_reader_view WHERE id=-1000") == "-1000:after staged abort"
                     and target("SELECT snapshot_id,row_count FROM sync_meta.rm_sink_table") == before_cut[1])
            return
        held = subprocess.Popen([args.psql, "-h", "127.0.0.1", "-p", str(pg_port), "-U", "postgres", "-d", "postgres",
                                 "-XqAt", "-v", "ON_ERROR_STOP=1", "-c",
                                 "BEGIN; SELECT * FROM _rivomesh_rekey.operations FOR UPDATE; SELECT pg_sleep(100)"],
                                env=dict(os.environ, PGPASSWORD=token, PGAPPNAME="stage_hold_admission"),
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        workers.append(held)
        wait_for("the fixture holds the admission restore transaction", lambda:
                 pg("SELECT count(*) FROM pg_stat_activity WHERE application_name='stage_hold_admission' AND wait_event='PgSleep'") == "1")
        publisher = launch(apply, "worker-staged-publish.log")
        workers.append(publisher)
        wait_for("four leaves commit before access reopens", lambda:
                 pg("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' "
                    "AND query LIKE '%UPDATE _rivomesh_rekey.operations SET outcome=%' AND pid<>pg_backend_pid()") == "1", timeout=90)
        stop(publisher, force=True)
        servers[0].send_signal(signal.SIGQUIT)
        servers[0].wait(timeout=12)
        servers[0] = launch([args.postgres_bin / "postgres", "-D", root / "postgres", "-p", str(pg_port),
                             "-h", "127.0.0.1", "-k", root], "postgres-staged-published.log")
        wait_for("PostgreSQL restart still retains closed admission after native publication", lambda: gate() == "f|f")
        assert alter_fixture("SELECT count(*) FROM pg_inherits WHERE inhparent='curated.orders'::regclass") == "4"
        applied = json.loads(execute(apply, timeout=120))
        print("PASS restart after native publication proves the original approval before restoring database access", flush=True)
        assert applied == dict(code="POSTGRES_STAGED_RESHAPE_APPLIED", operation="oversized", rows=200257, replay=False, sequence=1)
        assert checkpoint() == before_cut and identities() == before_identity and gate() == "t|t"
        assert len(layout().split(",")) == 4 and set(before_layout.split(",")).isdisjoint(layout().split(","))
        assert json.loads(execute(apply)) == dict(applied, replay=True)
        mysql("UPDATE sales.stage_items SET id=-1000,note='after staged resize' WHERE id=12")
        workers.append(launch(app("run", candidate_config), "worker-staged-after.log"))
        wait_for("the resumed real Worker preserves its snapshot and applies the MySQL key move", lambda:
                 target("SELECT acknowledged FROM sync_log.rm_subscription") == "2"
                 and target("SELECT id||':'||note FROM curated.stage_reader_view WHERE id=-1000") == "-1000:after staged resize"
                 and target("SELECT snapshot_id,row_count FROM sync_meta.rm_sink_table") == before_cut[1])
        print("PASS original parent, index, view and snapshot preserved while all four native leaves replace the prior layout", flush=True)

    def verify_rekey(original, maintenance_url):
        stop(workers[-1])
        destination = "rekey_target"
        target_url = maintenance_url.replace("/postgres?", f"/{destination}?")
        pg(f"CREATE ROLE rekey_owner LOGIN PASSWORD '{token}'; CREATE ROLE rekey_app LOGIN PASSWORD '{token}'; "
           "CREATE SCHEMA _rivomesh_rekey AUTHORIZATION rekey_owner; "
           "GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO rekey_owner")
        pg(f"CREATE DATABASE {destination} OWNER rekey_owner")
        pg("GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO rekey_owner", destination)
        mysql("CREATE TABLE sales.rekey_items(tenant_id BIGINT NOT NULL,customer_id BIGINT NOT NULL,order_id BIGINT NOT NULL,"
              "note VARCHAR(60),PRIMARY KEY(tenant_id,customer_id,order_id)); INSERT INTO sales.rekey_items VALUES "
              + ",".join(f"({i},{i*6+4},{i+1000},{'NULL' if i%7==0 else repr('row-'+str(i))})" for i in range(-128,129)))
        task = copy.deepcopy(original)
        task["pipelineId"] = "hash-rekey"
        task["source"]["serverId"] += 100
        task["journal"].update(url=target_url, username="rekey_owner")
        task["targets"][0].update(url=target_url, username="rekey_owner", tableRoutes=[dict(
            sourceDatabase="sales", sourceTable="rekey_items", targetNamespace="curated", targetTable="orders",
            shardKey="tenant_id", shardCount=2)])
        if args.ratis_managed_rekey:
            os.environ["RIVOMESH_REKEY_PG_FIXTURE"] = token
            os.environ["RIVOMESH_REKEY_MYSQL_FIXTURE"] = token
            task["source"]["password"] = "${RIVOMESH_REKEY_MYSQL_FIXTURE}"
            task["journal"]["password"] = "${RIVOMESH_REKEY_PG_FIXTURE}"
            task["targets"][0]["password"] = "${RIVOMESH_REKEY_PG_FIXTURE}"
        candidate = copy.deepcopy(task)
        candidate["targets"][0]["tableRoutes"][0]["shardKey"] = "customer_id"
        current_file, candidate_file = write("rekey-original.json", task), write("rekey-candidate.json", candidate)

        def target(statement):
            return pg(statement, destination)

        def native():
            return (
                target("SELECT pg_get_partkeydef('curated.orders'::regclass), 'curated.orders'::regclass::oid, "
                       "'curated.orders_pkey'::regclass::oid, 'curated.orders_p0'::regclass::oid, 'curated.orders_p1'::regclass::oid"),
                target("SELECT md5(jsonb_agg(to_jsonb(o) ORDER BY tenant_id,customer_id,order_id)::text) FROM curated.orders o"),
                target("SELECT generation,epoch,next_seq,captured FROM sync_log.rm_job"),
                target("SELECT snapshot_id,row_count FROM sync_meta.rm_sink_table"),
                target("SELECT acknowledged FROM sync_log.rm_subscription"),
            )

        def grant():
            return pg(f"SELECT datallowconn,has_database_privilege('rekey_app',datname,'CONNECT') "
                      f"FROM pg_database WHERE datname='{destination}'")

        def review(operation, previous=None):
            plan = root / f"rekey-{operation}.json"
            command = app("review-postgres-hash-key", current_file, candidate_file, "--maintenance-url", maintenance_url,
                          "--operation", operation, "--export-plan", plan)
            if previous:
                command.extend(["--previous-operation", previous])
            report = json.loads(execute(command))
            assert report["code"] == "POSTGRES_REKEY_REVIEWED" and report["rows"] == 257 and report["sequence"] == 1
            return app("apply-postgres-hash-key", current_file, candidate_file, "--maintenance-url", maintenance_url,
                       "--plan", plan, "--expect-plan-sha256", report["sha256"], "--confirm-offline-exclusive-database")

        def session(database, role, statement, name):
            process = subprocess.Popen([args.psql, "-h", "127.0.0.1", "-p", str(pg_port), "-U", role, "-d", database,
                                        "-XqAt", "-v", "ON_ERROR_STOP=1", "-c", statement],
                                       env=dict(os.environ, PGPASSWORD=token, PGAPPNAME=name),
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            workers.append(process)
            wait_for(f"{name} reached the native SQL barrier", lambda:
                     pg(f"SELECT count(*) FROM pg_stat_activity WHERE application_name='{name}' AND wait_event='PgSleep'") == "1")
            return process

        def restart_database(label):
            servers[0].send_signal(signal.SIGQUIT)
            servers[0].wait(timeout=12)
            servers[0] = launch([args.postgres_bin / "postgres", "-D", root / "postgres", "-p", str(pg_port),
                                 "-h", "127.0.0.1", "-k", root], f"postgres-rekey-{label}.log")
            wait_for("PostgreSQL restart preserves closed reader admission", lambda: grant() == "f|f")

        def start_management():
            nodes = ("owner", "worker", "voter")
            api_ports, peer_ports = ({node:port() for node in nodes} for _ in range(2))
            auth = secrets.token_hex(24)
            group = "managed-rekey-" + secrets.token_hex(6)
            command_key = base64.b64encode(secrets.token_bytes(32)).decode()
            processes = {}
            for node in nodes:
                path = root / (node + "-rekey-tasks")
                path.mkdir(mode=0o700)
                platform = write("rekey-platform-"+node+".json", {
                    "bind":"127.0.0.1", "port":api_ports[node], "authToken":auth, "autoStart":False,
                    "tasksDirectory":str(path), "dataDirectory":str(root/(node+"-rekey-state")),
                    "workerSecretReferences":{"hash-rekey":["RIVOMESH_REKEY_PG_FIXTURE","RIVOMESH_REKEY_MYSQL_FIXTURE"]},
                    "cluster":{"id":group,"nodeId":node,"heartbeatMillis":500,"leaseMillis":15000,
                               "ratis":{"peers":peer_ports,"commandKey":command_key,"voterOnlyNodes":["voter"]}}
                })
                child = launch(app("serve",platform),"rekey-ratis-"+node+".log")
                workers.append(child)
                processes[node]=child

            def request(path, data=None, request_id=None, node="voter", expected=200):
                headers={"Authorization":"Bearer "+auth,"Content-Type":"application/json"}
                if request_id: headers["X-Request-ID"]=request_id
                body=None if data is None else json.dumps(data).encode()
                http=urllib.request.Request(f"http://127.0.0.1:{api_ports[node]}{path}",headers=headers,data=body)
                try:
                    with urllib.request.urlopen(http,timeout=14) as response:
                        assert response.status==expected, response.status
                        return json.load(response)
                except urllib.error.HTTPError as failure:
                    try:
                        response=json.load(failure)
                    except json.JSONDecodeError:
                        raise RuntimeError(f"HTTP {failure.code} during {path} returned no JSON") from failure
                    if failure.code==expected:return response
                    raise RuntimeError(f"HTTP {failure.code} during {path}: {response}") from failure
                except urllib.error.URLError as failure:
                    raise RuntimeError(f"Console unavailable during {path}") from failure

            for node in nodes:
                wait_for(f"native Ratis {node} is ready",lambda: request("/readyz",node=node))
            request("/api/tasks",{"config":task,"ownerNodeId":"owner"},"create-managed-rekey",expected=202)
            endpoint="/api/tasks/hash-rekey"
            config_path=endpoint+"/configuration"
            wait_for("voter sees the real stopped rekey task on its current owner",lambda: request(config_path).get("revision"))
            saved=request(config_path)
            assert saved.get("postgresRekeyAvailable") is True, saved.keys()
            draft=copy.deepcopy(saved["config"])
            assert all(isinstance(value, dict) and "$rivomeshSecret" in value for value in (
                draft["source"]["password"], draft["journal"]["password"], draft["targets"][0]["password"]))
            draft["targets"][0]["tableRoutes"][0]["shardKey"]=candidate["targets"][0]["tableRoutes"][0]["shardKey"]
            base={"config":draft,"expectedRevision":saved["revision"],"expectedOwnerNodeId":"owner"}

            def approved(operation):
                stage={"role":"rekey_owner","passwordReference":"RIVOMESH_REKEY_PG_FIXTURE","operation":operation,
                       "previousOperation":"stopped-before-apply"}
                reviewed=request(config_path+"/review-postgres-rekey",dict(base,rekey=stage))
                assert reviewed["nodeId"]=="owner" and reviewed["rekeyPlan"]["sequence"]==1, reviewed
                proof=reviewed["rekeyPlan"]
                stage.update(document=proof["document"],sha256=proof["sha256"],reviewProof=reviewed["reviewProof"],
                             confirmOfflineExclusiveDatabase=True)
                return dict(base,rekey=stage)

            wrong=approved("tampered-rekey-approval")
            wrong["rekey"]["reviewProof"]="0"*64
            request(config_path+"/postgres-rekey",wrong,"tampered-rekey-approval",expected=202)
            bad_url=endpoint+"/control-commands/tampered-rekey-approval"
            wait_for("owner rejects tampered proof before touching database admission",lambda:
                     request(bad_url).get("phase")=="REJECTED")
            assert request(bad_url)["code"]=="POSTGRES_REKEY_APPROVAL_CHANGED" and grant()=="t|t"
            return processes["owner"],request,endpoint,approved("completed-native")

        worker = launch(app("run", current_file), "worker-rekey-before.log")
        workers.append(worker)
        wait_for("the actual Worker snapshots the composite-key table", lambda:
                 target("SELECT count(*) FROM curated.orders") == "257" and target("SELECT acknowledged FROM sync_log.rm_subscription") == "0")
        mysql("UPDATE sales.rekey_items SET note='before rekey' WHERE tenant_id=12")
        wait_for("original real MySQL log reaches acknowledgment one", lambda:
                 target("SELECT acknowledged FROM sync_log.rm_subscription") == "1")
        stop(worker)
        wait_for("the rekey Worker has released its journal", lambda:
                 target("SELECT owner IS NULL OR lease_until<EXTRACT(EPOCH FROM clock_timestamp())*1000 FROM sync_log.rm_job") == "t")
        before = native()
        assert before[0].startswith("HASH (tenant_id)|")
        target("CREATE VIEW curated.refuse_view AS SELECT * FROM curated.orders")
        denied = execute(app("review-postgres-hash-key", current_file, candidate_file, "--maintenance-url", maintenance_url,
                             "--operation", "dependency", "--export-plan", root / "rekey-dependency.json"), return_error=True)
        assert denied.returncode and "POSTGRES_REKEY_DEPENDENCY_UNSUPPORTED" in denied.stderr, denied.stderr
        target("DROP VIEW curated.refuse_view")

        initial = review("stopped-before-apply")
        wrong = initial.copy()
        wrong[-2] = "0" * 64
        denied = execute(wrong, return_error=True)
        assert denied.returncode and "POSTGRES_REKEY_APPROVAL_CHANGED" in denied.stderr and grant() == "t|t"
        reader = session(destination, "rekey_app", "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT pg_sleep(60)", "rekey_reader_hold")
        interrupted = launch(initial, "rekey-before-native-crash.log")
        workers.append(interrupted)
        wait_for("the product denies new connections before waiting for existing readers", lambda: grant() == "f|f")
        assert interrupted.poll() is None
        stop(interrupted, force=True)
        stop(reader, force=True)
        restart_database("before-native")
        rolled_back = json.loads(execute([*initial, "--abort"]))
        assert rolled_back["code"] == "POSTGRES_REKEY_ORIGINAL" and native() == before and grant() == "t|t"
        print("PASS abort of an interrupted product operation verifies the original native cut and restores admission", flush=True)

        if args.ratis_managed_rekey:
            committed, control, endpoint, submission = start_management()
        else:
            approved = review("completed-native", previous="stopped-before-apply")
        reader = session(destination, "rekey_app", "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT pg_sleep(60)", "rekey_reader_hold")
        if args.ratis_managed_rekey:
            control(endpoint+"/configuration/postgres-rekey",submission,"completed-native",expected=202)
        else:
            committed = launch(approved, "rekey-after-native-crash.log")
            workers.append(committed)
        wait_for("same approved request holds both database admission and its durable operation row", lambda: grant() == "f|f"
                 and pg("SELECT operation FROM _rivomesh_rekey.operations") == "completed-native")
        session("postgres", "postgres", "BEGIN; SELECT * FROM _rivomesh_rekey.operations FOR UPDATE; SELECT pg_sleep(60)", "rekey_publish_hold")
        assert pg("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='rekey_reader_hold'") == "t"
        assert reader.wait(timeout=10) != 0
        wait_for("verified native commit precedes the locked admission-restoration update", lambda:
                 pg("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' "
                    "AND query LIKE '%UPDATE _rivomesh_rekey.operations SET outcome=%' AND pid<>pg_backend_pid()") == "1")
        stop(committed, force=True)
        if args.ratis_rekey_lost_directory:
            (root / "owner-rekey-state").rename(root / "offline-original-rekey-state")
            print("PASS the original executor directory is unavailable to the surviving Ratis members", flush=True)
        restart_database("after-native")
        if args.ratis_managed_rekey:
            command_url=endpoint+"/control-commands/completed-native"
            wait_for("Ratis automatically recovers the same approved operation on the eligible executor",lambda:
                     control(command_url).get("phase")=="SUCCEEDED",timeout=105)
            assert control(command_url)["code"]=="POSTGRES_REKEY_APPLIED",control(command_url)
            row=control(endpoint,node="worker")
            recovered=next(op["result"] for op in row["operations"] if op["id"]=="completed-native")
            assert control(endpoint+"/configuration")["config"]["targets"][0]["tableRoutes"][0]["shardKey"]=="customer_id"
        else:
            recovered = json.loads(execute(approved))
        assert recovered == dict(code="POSTGRES_REKEY_APPLIED", operation="completed-native", rows=257, sequence=1, replay=False)
        after = native()
        assert after[0].startswith("HASH (customer_id)|") and set(before[0].split("|")[1:]).isdisjoint(after[0].split("|")[1:])
        assert before[1:] == after[1:] and grant() == "t|t"
        if not args.ratis_managed_rekey:
            assert json.loads(execute(approved)) == dict(recovered, replay=True)
        print("PASS committed product rekey recovers by exact native receipt, replaces physical identities and restores admission", flush=True)

        mysql("UPDATE sales.rekey_items SET customer_id=9001,note='after rekey' WHERE tenant_id=12")
        if args.ratis_managed_rekey:
            control(endpoint+"/actions",{"action":"START","expectedRevision":row["revision"],"expectedOwnerNodeId":"worker"},
                    "start-managed-rekey",expected=202)
        else:
            workers.append(launch(app("run", candidate_file), "worker-rekey-after.log"))
        wait_for("the actual Worker updates the new hash key and resumes from the original snapshot", lambda:
                 target("SELECT acknowledged FROM sync_log.rm_subscription") == "2"
                 and target("SELECT customer_id,note FROM curated.orders WHERE tenant_id=12") == "9001|after rekey"
                 and target("SELECT snapshot_id,row_count FROM sync_meta.rm_sink_table") == before[3])

    def verify_cutover(original, journal_url):
        hash_rename = args.partition_parent_rename
        leaf_batch = args.partition_leaf_batch_cutover
        leaf_move = args.partition_leaf_cutover or leaf_batch
        partitioned = args.partition_route_cutover or leaf_move or hash_rename
        original_parent = "old_route.old_orders"
        original_leaves = ["old_leaf_a", "old_leaf_b"]
        new_leaves = ["z_leaf", "moved_leaf_b"] if leaf_batch else ["z_leaf", "old_leaf_b"] if leaf_move else original_leaves
        stop(workers[-1], force=True)
        mysql("CREATE TABLE sales.cut_items(id BIGINT PRIMARY KEY,note VARCHAR(50)); "
              "INSERT INTO sales.cut_items VALUES(1,'original')")
        source = copy.deepcopy(original)
        source["pipelineId"] = "route-cutover"
        source["source"]["serverId"] = 3200
        source["journal"] = dict(mode="EXTERNAL", product="POSTGRESQL", url=journal_url, namespace="sync_log",
                                 username="postgres", password=token)
        target = source["targets"][0]
        target["mappings"] = dict(sales="old_route")
        target["tableRoutes"] = [dict(sourceDatabase="sales", sourceTable="cut_items",
                                      targetNamespace="old_route", targetTable="old_orders")]
        if partitioned:
            target["tableRoutes"][0].update(shardKey="id", shardCount=2, shardSchemas=original_leaves)
        if args.cutover_fanout:
            sibling = copy.deepcopy(target)
            sibling.update(id="peer", mappings=dict(sales="sibling_copy"), tableRoutes=[
                dict(sourceDatabase="sales", sourceTable="cut_items", targetNamespace="sibling_copy", targetTable="cut_items")])
            source["targets"].append(sibling)
        candidate = copy.deepcopy(source)
        target_name = "old_orders" if partitioned and not hash_rename else "renamed_orders"
        new_schema = "old_route" if leaf_move or hash_rename else "new_route"
        target_relation = new_schema + "." + target_name
        source_relation = "old_leaf_a.old_orders_p0" if leaf_move else original_parent
        destination_schema = "z_leaf" if leaf_move else new_schema
        destination_name = "old_orders_p0" if leaf_move else target_name
        destination_relation = destination_schema + "." + destination_name
        candidate_rule = candidate["targets"][0]["tableRoutes"][0]
        candidate_rule.update(targetNamespace=new_schema, targetTable=target_name)
        if leaf_move:
            candidate_rule.update(shardSchemas=new_leaves)
        previous_file = write("routes-old.json", source)
        candidate_file = write("routes-new.json", candidate)

        def transition(left, right, optional=False):
            return execute(app("migrate-postgres-route", left, right, "--confirm-offline"), return_error=optional)

        def settled(sequence, relation, expected):
            return (pg("SELECT acknowledged FROM sync_log.rm_subscription WHERE pipeline_id='route-cutover' ORDER BY subscription_id")
                    == "\n".join([str(sequence)] * len(source["targets"]))
                    and pg(f"SELECT string_agg(id||':'||note,',' ORDER BY id) FROM {relation}") == expected
                    and (not args.cutover_fanout or pg("SELECT string_agg(id||':'||note,',' ORDER BY id) FROM sibling_copy.cut_items") == expected))

        def manifest():
            return pg("SELECT snapshot_id FROM sync_meta.rm_sink_table WHERE pipeline_id='route-cutover' AND subscription_id='pg'")

        def partitions(leaf_schemas=original_leaves, parent_name="old_orders"):
            native_ids = pg(f"SELECT '{leaf_schemas[0]}.{parent_name}_p0'::regclass::oid, '{leaf_schemas[1]}.{parent_name}_p1'::regclass::oid")
            layout = pg("SELECT layout_hash FROM sync_meta.rm_sink_shard_layout WHERE pipeline_id='route-cutover' AND subscription_id='pg'")
            owners = [pg(f"SELECT table_name FROM {schema}._rivomesh_owner WHERE pipeline_id='route-cutover' ORDER BY table_name")
                      for schema in leaf_schemas]
            assert layout and owners == [f"{parent_name}_p0", f"{parent_name}_p1"]
            return native_ids, layout

        def hash_objects(parent):
            return pg(f"""WITH tree AS (SELECT '{parent}'::regclass::oid AS id
                UNION SELECT inhrelid FROM pg_inherits WHERE inhparent='{parent}'::regclass)
                SELECT 'index', i.indexrelid::text, c.relname FROM pg_index i JOIN tree ON tree.id=i.indrelid
                    JOIN pg_class c ON c.oid=i.indexrelid
                UNION ALL SELECT 'constraint', k.oid::text, k.conname FROM pg_constraint k JOIN tree ON tree.id=k.conrelid
                ORDER BY 1,2,3""")

        workers.append(launch(app("run", previous_file, artifact=args.cutover_baseline_artifact), "worker-route-1.log"))
        wait_for("the original route completes its native snapshot", lambda:
                 settled(0, "old_route.old_orders", "1:original") and bool(manifest()))
        original_id = pg("SELECT 'old_route.old_orders'::regclass::oid")
        original_moved_id = pg(f"SELECT '{source_relation}'::regclass::oid")
        original_snapshot = manifest()
        original_layout = partitions() if partitioned else None
        pg("CREATE VIEW public.original_route_view AS SELECT id,note FROM old_route.old_orders")
        original_objects = hash_objects(original_parent) if hash_rename else None
        mysql("INSERT INTO sales.cut_items VALUES(2,'before')")
        wait_for("the original route commits changes before the planned cut", lambda:
                 settled(1, "old_route.old_orders", "1:original,2:before"))
        busy = transition(previous_file, candidate_file, True)
        assert busy.returncode and "ROUTE_CUTOVER_STOP_WORKER_REQUIRED" in busy.stderr, busy.stderr
        stop(workers[-1])
        wait_for("the stopped route Worker releases its lease", lambda:
                 pg("SELECT owner IS NULL OR lease_until<EXTRACT(EPOCH FROM clock_timestamp())*1000 "
                    "FROM sync_log.rm_job WHERE pipeline_id='route-cutover'") == "t")

        if partitioned:
            repartitioned = copy.deepcopy(candidate)
            repartitioned["targets"][0]["tableRoutes"][0].update(
                targetNamespace="reshape_and_move", shardCount=3, shardSchemas=[*original_leaves, "extra_leaf"])
            invalid = transition(previous_file, write("routes-repartition.json", repartitioned), True)
            assert invalid.returncode and "ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED" in invalid.stderr, invalid.stderr
            assert partitions() == original_layout
            print("PASS moving the hash parent and resizing it requires separate migrations", flush=True)

        if args.cutover_fanout:
            peer_receipt = "WHERE pipeline_id='route-cutover' AND subscription_id='peer'"
            peer_oid = pg("SELECT 'sibling_copy.cut_items'::regclass::oid")
            pg("UPDATE sync_meta.rm_sink_job SET stream_seq=0 " + peer_receipt)
            inconsistent = transition(previous_file, candidate_file, True)
            assert inconsistent.returncode and "WRITER_ASSIGNMENT_TARGET_CHECKPOINT_CHANGED" in inconsistent.stderr
            assert pg("SELECT 'old_route.old_orders'::regclass::oid") == original_id
            pg("UPDATE sync_meta.rm_sink_job SET stream_seq=1 " + peer_receipt)

        if not partitioned:
            pg(f"CREATE SCHEMA {destination_schema}; CREATE TABLE {destination_relation}(id int)")
            occupied = transition(previous_file, candidate_file, True)
            assert occupied.returncode and "ROUTE_CUTOVER_DESTINATION_EXISTS" in occupied.stderr, occupied.stderr
            pg(f"DROP TABLE {destination_relation}; CREATE TABLE {destination_schema}._rivomesh_owner_v3(marker int)")
            legacy = transition(previous_file, candidate_file, True)
            assert legacy.returncode and "POSTGRES_OWNERSHIP_MIGRATION_REQUIRED" in legacy.stderr, legacy.stderr
            assert pg("SELECT 'old_route.old_orders'::regclass::oid") == original_id
            assert manifest() == original_snapshot
            assert settled(1, "old_route.old_orders", "1:original,2:before")
            pg(f"DROP TABLE {destination_schema}._rivomesh_owner_v3")
            print("PASS occupied destinations and legacy ownership leave the original cut untouched", flush=True)

        collision_index = "old_orders_pkey"
        collision_schema = destination_schema
        if leaf_move:
            losing_leaf = len(original_leaves) - 1 if leaf_batch else 0
            collision_schema = new_leaves[losing_leaf]
            losing_relation = f"{original_leaves[losing_leaf]}.old_orders_p{losing_leaf}"
            collision_index = pg(f"SELECT quote_ident(c.relname) FROM pg_class c JOIN pg_index i ON i.indexrelid=c.oid "
                                 f"WHERE i.indrelid='{losing_relation}'::regclass AND i.indisprimary")
            assert collision_index
        if hash_rename:
            collision_schema = original_leaves[-1]
            collision_index = f"{target_name}_p{len(original_leaves)-1}"
        pg(f"CREATE SCHEMA IF NOT EXISTS {collision_schema}; CREATE TABLE {collision_schema}.blocker(id int); "
           f"CREATE INDEX {collision_index} ON {collision_schema}.blocker(id)")
        collision = transition(previous_file, candidate_file, True)
        assert collision.returncode, "Expected the physical index conflict to abort cutover"
        assert pg("SELECT 'old_route.old_orders'::regclass::oid") == original_id
        assert pg(f"SELECT to_regclass('{destination_relation}') IS NULL") == "t"
        if leaf_move:
            assert partitions() == original_layout
            assert all(not pg(f"SELECT to_regclass('{schema}._rivomesh_owner')")
                       for schema in new_leaves if schema not in original_leaves)
        if leaf_batch:
            assert collision_index in collision.stderr and "already exists" in collision.stderr, collision.stderr
            assert pg(f"SELECT to_regnamespace('{destination_schema}') IS NULL") == "t"
            print("PASS an index collision on the second leaf rolls back the first leaf and both reservations", flush=True)
        assert manifest() == original_snapshot
        if args.cutover_fanout:
            assert pg("SELECT 'sibling_copy.cut_items'::regclass::oid") == peer_oid
            assert pg("SELECT count(DISTINCT fingerprint) FROM sync_meta.rm_sink_job WHERE pipeline_id='route-cutover'") == "1"
            assert pg("SELECT stream_seq FROM sync_meta.rm_sink_job " + peer_receipt) == "1"
        assert settled(1, "old_route.old_orders", "1:original,2:before")
        pg(f"DROP INDEX {collision_schema}.{collision_index}")
        print("PASS a destination index collision rolls back the physical move and receipt transition", flush=True)

        if hash_rename:
            pg(f"""CREATE FUNCTION reject_second_leaf_rename() RETURNS event_trigger LANGUAGE plpgsql AS $$
                BEGIN IF current_query() LIKE 'ALTER TABLE "{original_leaves[-1]}"."old_orders_p1" RENAME TO "{target_name}_p1"%' THEN
                    RAISE EXCEPTION 'fixture rejects the second leaf rename';
                END IF; END $$;
                CREATE EVENT TRIGGER reject_second_leaf_rename ON ddl_command_start WHEN TAG IN ('ALTER TABLE')
                    EXECUTE FUNCTION reject_second_leaf_rename()""")
            failed = transition(previous_file, candidate_file, True)
            assert failed.returncode and "fixture rejects the second leaf rename" in failed.stderr, failed.stderr
            pg("DROP EVENT TRIGGER reject_second_leaf_rename; DROP FUNCTION reject_second_leaf_rename()")
            assert partitions() == original_layout and hash_objects(original_parent) == original_objects
            assert pg(f"SELECT to_regclass('{target_relation}') IS NULL") == "t" and manifest() == original_snapshot
            print("PASS failure on the last leaf restores the parent, the first leaf, and their catalogue identities", flush=True)

        moved = json.loads(transition(previous_file, candidate_file))
        assert moved["code"] == "ROUTE_CUTOVER_APPLIED" and moved["sequence"] == "1"

        def verify_moved_relations(receipt):
            if hash_rename:
                assert receipt["relations"] == [
                    {"from": '"old_route"."old_orders"', "to": f'"old_route"."{target_name}"', "relationOid": original_id},
                    *[{"from": f'"{schema}"."old_orders_p{r}"', "to": f'"{schema}"."{target_name}_p{r}"', "relationOid": oid}
                      for r, (schema, oid) in enumerate(zip(original_leaves, original_layout[0].split("|")))]
                ]
                return
            if not leaf_batch:
                assert receipt["relationOid"] == original_moved_id
                assert receipt["from"] == ".".join(f'"{part}"' for part in source_relation.split("."))
                assert receipt["to"] == ".".join(f'"{part}"' for part in destination_relation.split("."))
                return
            assert receipt["relations"] == [
                {"from": f'"{old}"."old_orders_p{r}"', "to": f'"{new}"."old_orders_p{r}"', "relationOid": oid}
                for r, (old, new, oid) in enumerate(zip(original_leaves, new_leaves, original_layout[0].split("|")))
            ]

        verify_moved_relations(moved)
        if args.cutover_fanout:
            assert moved["targetId"] == "pg"
            assert pg("SELECT 'sibling_copy.cut_items'::regclass::oid") == peer_oid
            assert pg("SELECT count(DISTINCT fingerprint) FROM sync_meta.rm_sink_job WHERE pipeline_id='route-cutover'") == "1"
        assert pg(f"SELECT '{target_relation}'::regclass::oid") == original_id
        assert pg("SELECT string_agg(note,',' ORDER BY id) FROM public.original_route_view") == "original,before"
        assert pg(f"SELECT to_regclass('{source_relation}') IS NULL") == "t"
        assert pg(f"SELECT table_name FROM {destination_schema}._rivomesh_owner WHERE pipeline_id='route-cutover'") == destination_name
        source_schema, source_name = source_relation.split(".")
        assert not pg(f"SELECT table_name FROM {source_schema}._rivomesh_owner "
                      f"WHERE pipeline_id='route-cutover' AND table_name='{source_name}'")
        if leaf_move:
            after_ids, after_digest = partitions(new_leaves)
            assert after_ids == original_layout[0] and after_digest != original_layout[1]
            assert pg("SELECT 'old_route.old_orders'::regclass::oid") == original_id
            assert all(not pg(f"SELECT table_name FROM {schema}._rivomesh_owner WHERE pipeline_id='route-cutover'")
                       for schema in original_leaves if schema not in new_leaves)
        assert manifest() == original_snapshot
        if hash_rename:
            assert partitions(parent_name=target_name) == original_layout and hash_objects(target_relation) == original_objects
            pg(f"CREATE INDEX route_rename_tamper ON {target_relation}(id)")
            tampered = transition(previous_file, candidate_file, True)
            assert tampered.returncode and "ROUTE_CUTOVER_RELATION_CHANGED" in tampered.stderr, tampered.stderr
            pg("DROP INDEX old_route.route_rename_tamper")
            print("PASS a changed native index catalogue prevents replay of the recorded rename", flush=True)
        old_status = execute(app("status", previous_file), return_error=True)
        assert old_status.returncode and "JOURNAL_IDENTITY_MISMATCH" in old_status.stderr
        assert json.loads(transition(previous_file, candidate_file))["code"] == "ROUTE_CUTOVER_ALREADY_APPLIED"
        assert json.loads(transition(candidate_file, previous_file))["code"] == "ROUTE_CUTOVER_APPLIED"
        assert manifest() == original_snapshot and pg("SELECT 'old_route.old_orders'::regclass::oid") == original_id
        if leaf_move or hash_rename:
            assert partitions() == original_layout
        verify_moved_relations(json.loads(transition(previous_file, candidate_file)))
        if args.partition_route_cutover:
            assert partitions() == original_layout
            print("PASS hash parent and leaves keep native IDs, layout receipt and leaf ownership across both moves", flush=True)
        if leaf_move:
            assert partitions(new_leaves) == (after_ids, after_digest)
            print("PASS relocating hash leaves preserves native identities and reversibly rebinds the original layout receipt", flush=True)
        if hash_rename:
            assert partitions(parent_name=target_name) == original_layout and hash_objects(target_relation) == original_objects
            print("PASS renaming the hash parent and leaves preserves table, index, and constraint OIDs", flush=True)
        print("PASS table OID, dependent view, ownership and replay-safe cutover survive forward and reverse", flush=True)

        mysql("INSERT INTO sales.cut_items VALUES(3,'after')")
        workers.append(launch(app("run", candidate_file), "worker-route-2.log"))
        wait_for("restart sends the next transaction to the new route without a new snapshot", lambda:
                 settled(2, target_relation, "1:original,2:before,3:after") and manifest() == original_snapshot)

        if not args.managed_route_cutover:
            return
        stop(workers[-1])
        wait_for("the current route Worker releases the lease before console cutover", lambda:
                 pg("SELECT owner IS NULL OR lease_until<EXTRACT(EPOCH FROM clock_timestamp())*1000 "
                    "FROM sync_log.rm_job WHERE pipeline_id='route-cutover'") == "t")
        task_dir, state_dir = root / "route-console-tasks", root / "route-console-state"
        task_dir.mkdir()
        definition = task_dir / "route-cutover.yml"
        definition.write_bytes(candidate_file.read_bytes()); definition.chmod(0o600)
        platform, endpoint, operator, api, submit, operation = task_console("route-cutover", task_dir, state_dir)
        wait_for("console loads the current route", lambda: api(endpoint).get("statusAvailable"))
        revision = api(endpoint)["revision"]
        body = dict(config=source, expectedRevision=revision)
        route = endpoint + "/configuration"
        preview = api(route + "/validate", "POST", body, "route-preview")
        assert preview.get("migrationRequired") and preview.get("routeCutoverAvailable")
        api(route + "/route-cutover", "POST", body, "route-denied", operator, 403)
        changed = copy.deepcopy(body)
        changed["config"]["retryDelayMillis"] = 321
        assert not api(route + "/validate", "POST", changed, "route-invalid-preview").get("routeCutoverAvailable")
        api(route + "/route-cutover", "POST", changed, "route-invalid", expected=409)
        move_command = "SET SCHEMA" if partitioned and not hash_rename else "RENAME TO"
        ddl = f'ALTER TABLE "{destination_schema}"."{destination_name}" {move_command} %'
        pg(f"""CREATE FUNCTION pause_console_route_rename() RETURNS event_trigger LANGUAGE plpgsql AS $$
            BEGIN
              IF current_query() LIKE '{ddl}' THEN
                PERFORM pg_sleep(8);
              END IF;
            END $$;
            CREATE EVENT TRIGGER pause_console_route_rename ON ddl_command_start
               WHEN TAG IN ('ALTER TABLE') EXECUTE FUNCTION pause_console_route_rename()""")
        api(route + "/route-cutover", "POST", body, "route-console-cutover", expected=202)
        def console_ddl_started():
            entry = api(endpoint)
            op = next(item for item in entry["operations"] if item["id"] == "route-console-cutover")
            if op["status"] != "PENDING":
                raise AssertionError(f"Cutover finished before the barrier: {op['status']} {op.get('code')}")
            return pg("SELECT count(*) FROM pg_stat_activity WHERE wait_event='PgSleep' "
                      f"AND query LIKE '{ddl}'") == "1"

        try:
            wait_for("controller persisted the cutover before sending PostgreSQL DDL", console_ddl_started, timeout=15)
        except AssertionError:
            print("Route controller diagnostic", api(endpoint).get("problem"), flush=True)
            raise
        state_dir.chmod(0o500)
        try:
            wait_for("PostgreSQL commits while controller state cannot be published", lambda:
                     pg(f"SELECT to_regclass('{source_relation}') IS NOT NULL") == "t")
            registry = json.loads((state_dir / "controller.json").read_text())
            pending = next(op for op in registry["tasks"]["route-cutover"]["operations"] if op["id"] == "route-console-cutover")
            assert pending["status"] == "PENDING"
            stop(workers[-1], force=True)
        finally:
            state_dir.chmod(0o700)
        pg("DROP EVENT TRIGGER pause_console_route_rename; DROP FUNCTION pause_console_route_rename()")
        workers.append(launch(app("serve", platform), "worker-route-console-restarted.log"))
        wait_for("restarted controller verifies the committed move and publishes the staged configuration", lambda:
                 operation("route-console-cutover", "SUCCEEDED", "ROUTE_CUTOVER_ALREADY_APPLIED")
                 and api(endpoint)["desired"] == "STOPPED")
        current = api(route)["config"]["targets"][0]["tableRoutes"][0]
        assert current["targetNamespace"] == "old_route" and current["targetTable"] == "old_orders"
        assert pg("SELECT 'old_route.old_orders'::regclass::oid") == original_id and manifest() == original_snapshot
        if partitioned:
            assert partitions() == original_layout
        if hash_rename:
            assert hash_objects(original_parent) == original_objects
        api(route + "/route-cutover", "POST", body, "route-console-cutover", expected=202)
        mysql("INSERT INTO sales.cut_items VALUES(4,'after console cutover')")
        submit("START", "route-console-start")
        wait_for("console starts the migrated task from the retained snapshot and cut", lambda:
                 settled(3, "old_route.old_orders", "1:original,2:before,3:after,4:after console cutover")
                 and manifest() == original_snapshot)
        submit("STOP", "route-console-stop")
        wait_for("console route Worker stops before cleanup", lambda: operation("route-console-stop", "SUCCEEDED"))

    def task_console(task_id, task_dir, state_dir):
        console_port = port()
        operator_token = secrets.token_hex(24)
        platform = write(task_id + "-platform.json", dict(bind="127.0.0.1", port=console_port, authToken=token,
            users=[dict(id="reader", token=operator_token, role="OPERATOR")], tasksDirectory=str(task_dir),
            dataDirectory=str(state_dir), autoStart=False, pollMillis=250))
        workers.append(launch(app("serve", platform), f"worker-{task_id}-console.log"))

        def api(path, method="GET", data=None, request_id=None, credential=token, expected=200):
            headers = {"Authorization": "Bearer " + credential}
            if data is not None:
                headers.update({"Content-Type": "application/json", "X-Request-ID": request_id})
            req = urllib.request.Request(f"http://127.0.0.1:{console_port}{path}",
                                         data=json.dumps(data).encode() if data is not None else None,
                                         headers=headers, method=method)
            try:
                response = urllib.request.urlopen(req, timeout=4)
            except urllib.error.HTTPError as error:
                response = error
            except OSError as error:
                raise RuntimeError("Console unavailable") from error
            with response:
                result = json.load(response)
                if response.status != expected:
                    raise RuntimeError(f"HTTP {response.status}: {result.get('code')}")
                return result

        endpoint = f"/api/tasks/{task_id}"

        def submit(action, identifier, credential=token, expected=202):
            task = api(endpoint)
            body = dict(action=action, expectedRevision=task["revision"])
            api(endpoint + "/actions", "POST", body, identifier, credential, expected)
            return body

        def operation(identifier, expected, code=None):
            op = next((item for item in api(endpoint)["operations"] if item["id"] == identifier), None)
            if not op or op["status"] == "PENDING":
                return bool(op and expected == "PENDING")
            if op["status"] != expected or code is not None and op["code"] != code:
                raise AssertionError(f"{identifier}: expected {expected} {code}, received {op['status']} {op.get('code')}")
            return True

        return platform, endpoint, operator_token, api, submit, operation

    def verify_managed_journal(original, journal_url, mysql_journal=None, gauss_journal=None):
        stop(workers[-1])
        mysql_log = mysql_journal is not None
        gauss_log = gauss_journal is not None
        product = "MYSQL" if mysql_log else "GAUSS" if gauss_log else "POSTGRESQL"
        family = "POSTGRES" if product == "POSTGRESQL" else product
        suffix = "" if product == "POSTGRESQL" else "_" + product.lower()
        source_table, destination, metadata = "managed_items" + suffix, "managed_copy" + suffix, "managed_meta" + suffix
        task_id = "managed-journal" + suffix.replace("_", "-")
        action = f"MIGRATE_{family}_JOURNAL"
        code_prefix = "MYSQL_JOURNAL_MIGRATION_" if mysql_log else "POSTGRES_JOURNAL_MIGRATION_"
        mysql(f"CREATE TABLE sales.{source_table}(id BIGINT PRIMARY KEY,note VARCHAR(50)); "
              f"INSERT INTO sales.{source_table} VALUES(1,'snapshot')")
        task = copy.deepcopy(original)
        task.update(pipelineId=task_id, leaseMillis=4000)
        task["source"]["serverId"] = {"POSTGRESQL": 3201, "MYSQL": 3202, "GAUSS": 3204}[product]
        username, password = gauss_journal[1:] if gauss_log else ("root" if mysql_log else "postgres", token)
        task["journal"] = dict(mode="EXTERNAL", product=product, url=journal_url,
                               namespace="managed_log", username=username, password=password)
        task["targets"][0].update(mappings=dict(sales=destination), metadataSchema=metadata, tableRoutes=[
            dict(sourceDatabase="sales", sourceTable=source_table, targetNamespace=destination, targetTable="orders")])
        task_dir = root / (task_id + "-tasks")
        task_dir.mkdir()
        definition = task_dir / (task_id + ".yml")
        definition.write_text(json.dumps(task))
        definition.chmod(0o600)
        workers.append(launch(app("run", definition), f"worker-{task_id}-old.log"))
        wait_for(f"{task_id} seeds its original snapshot", lambda: pg(f"SELECT count(*) FROM {destination}.orders") == "1")
        mysql(f"INSERT INTO sales.{source_table} VALUES(2,'before migration')")
        wait_for(f"{task_id} reaches sequence one", lambda: pg(f"SELECT stream_seq FROM {metadata}.rm_sink_job") == "1")
        stop(workers[-1])

        def sql(statement):
            if mysql_log:
                return mysql(statement, socket_path=mysql_journal)
            return gauss_journal[0](statement) if gauss_log else pg(statement)

        def table_id(prefix):
            if mysql_log:
                return sql(f"SELECT TABLE_ID FROM information_schema.INNODB_TABLES WHERE NAME='managed_log/{prefix}job'")
            return sql(f"SELECT 'managed_log.{prefix}job'::regclass::oid")

        def rename_mysql(before, after):
            tables = sql("SELECT TABLE_NAME FROM information_schema.TABLES "
                         f"WHERE TABLE_SCHEMA='managed_log' AND LEFT(TABLE_NAME,{len(before)})='{before}'")
            assert tables
            sql("RENAME TABLE " + ",".join(f"managed_log.`{name}` TO managed_log.`{after + name[len(before):]}`"
                                                    for name in tables.splitlines()))

        clock_sql = "UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))" if mysql_log else "EXTRACT(EPOCH FROM clock_timestamp())"
        wait_for("original managed task lease is released", lambda: sql(
            f"SELECT COUNT(*) FROM managed_log.rm_job WHERE owner IS NOT NULL AND lease_until >= {clock_sql}*1000") == "0")
        original_oid = table_id("rm_")
        snapshot_id = pg(f"SELECT snapshot_id FROM {metadata}.rm_sink_table")
        if mysql_log:
            sql("ALTER TABLE managed_log.rm_identity RENAME INDEX rm_identity_hash TO rm3_identity_hash")
            rename_mysql("rm_", "rm3_")
        else:
            sql("""DO $$ DECLARE item record; BEGIN
            FOR item IN SELECT c.conname,t.relname FROM pg_constraint c JOIN pg_class t ON t.oid=c.conrelid
                JOIN pg_namespace n ON n.oid=t.relnamespace WHERE n.nspname='managed_log' AND left(c.conname,3)='rm_' LOOP
                EXECUTE format('ALTER TABLE managed_log.%I RENAME CONSTRAINT %I TO %I',item.relname,item.conname,'rm3_'||substr(item.conname,4));
            END LOOP;
            FOR item IN SELECT c.relname,c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname='managed_log' AND left(c.relname,3)='rm_' AND c.relkind IN ('r','i') LOOP
                EXECUTE format('ALTER %s managed_log.%I RENAME TO %I',CASE item.relkind WHEN 'r' THEN 'TABLE' ELSE 'INDEX' END,
                    item.relname,'rm3_'||substr(item.relname,4));
            END LOOP;
        END $$""")
        platform, endpoint, operator_token, api, submit, operation = task_console(task_id, task_dir, root / (task_id + "-state"))

        wait_for("stopped console task reports the legacy journal", lambda: api(endpoint).get("journalMigrationAction") == action)
        submit(action, "journal-denied", operator_token, 403)
        sql("UPDATE managed_log.rm3_job SET owner='lease-fixture',lease_until=9223372036854775807")
        submit(action, "journal-lease")
        wait_for("console migration refuses a live database lease and leaves the objects in place", lambda:
                 operation("journal-lease", "FAILED", code_prefix + "STOP_WORKER_REQUIRED") and table_id("rm3_") == original_oid)
        sql("UPDATE managed_log.rm3_job SET owner=NULL,lease_until=0")
        columns = sql("SELECT column_name FROM information_schema.columns WHERE table_schema='managed_log' "
                      "AND table_name='rm3_job' ORDER BY ordinal_position").splitlines()
        assert "pipeline_id" in columns
        quote = '`' if mysql_log else '"'
        select = ",".join("'peer'" if name == "pipeline_id" else quote + name + quote for name in columns)
        sql(f"INSERT INTO managed_log.rm3_job SELECT {select} FROM managed_log.rm3_job")
        submit(action, "journal-shared")
        wait_for("console migration refuses a shared journal", lambda:
                 operation("journal-shared", "FAILED", code_prefix + "SHARED_NAMESPACE"))
        sql("DELETE FROM managed_log.rm3_job WHERE pipeline_id='peer'")

        if mysql_log:
            rename_mysql("rm3_", "rm_")
            assert table_id("rm_") == original_oid
            wait_for("partially migrated MySQL journal still requires migration", lambda:
                     api(endpoint).get("journalMigrationAction") == action)
            body = submit(action, "journal-apply")
        elif gauss_log:
            body = submit(action, "journal-apply")
        else:
            pg("""CREATE FUNCTION pause_managed_journal_rename() RETURNS event_trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF current_query() LIKE 'ALTER TABLE "managed_log"."rm3_%' THEN
                        PERFORM pg_sleep(25);
                    END IF;
                END $$;
                CREATE EVENT TRIGGER pause_managed_journal_rename ON ddl_command_start
                    WHEN TAG IN ('ALTER TABLE') EXECUTE FUNCTION pause_managed_journal_rename()""")
            body = submit(action, "journal-apply")
            paused_rename = "wait_event='PgSleep' AND query LIKE 'ALTER TABLE \"managed_log\".\"rm3_%'"
            wait_for("native DDL is in flight and the request is durable", lambda:
                     operation("journal-apply", "PENDING")
                     and pg(f"SELECT count(*) FROM pg_stat_activity WHERE {paused_rename}") == "1")
            stop(workers[-1], force=True)
            pg(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE {paused_rename}")
            wait_for("the interrupted transaction releases its locks with the original journal intact", lambda:
                     table_id("rm3_") == original_oid
                     and pg(f"SELECT count(*) FROM pg_stat_activity WHERE {paused_rename}") == "0")
            pg("DROP EVENT TRIGGER pause_managed_journal_rename; DROP FUNCTION pause_managed_journal_rename()")
            workers.append(launch(app("serve", platform), "worker-managed-console-restarted.log"))
        wait_for(f"{task_id} migrates its original journal and stays stopped", lambda:
                 operation("journal-apply", "SUCCEEDED", code_prefix + "APPLIED")
                 and api(endpoint)["desired"] == "STOPPED" and table_id("rm_") == original_oid)
        api(endpoint + "/actions", "POST", body, "journal-apply", expected=202)
        submit(action, "journal-reconcile")
        wait_for("a retry can verify an already-current journal and return its original cut", lambda:
                 operation("journal-reconcile", "SUCCEEDED", code_prefix + "APPLIED"))
        receipts = [op["result"] for op in api(endpoint)["operations"] if op["id"] in ("journal-apply", "journal-reconcile")]
        assert len(receipts) == 2 and receipts[0] == receipts[1] and receipts[0]["acknowledgments"] == {"pg": 1}
        if mysql_log:
            sql("ALTER TABLE managed_log.rm_identity RENAME INDEX rm_identity_hash TO rm3_identity_hash")
            rename_mysql("rm_", "rm3_")
            submit(action, "journal-full-migration")
            wait_for("console also migrates the full legacy MySQL layout", lambda:
                     operation("journal-full-migration", "SUCCEEDED", code_prefix + "APPLIED") and table_id("rm_") == original_oid)
            full = next(op["result"] for op in api(endpoint)["operations"] if op["id"] == "journal-full-migration")
            assert full == receipts[0]
        mysql(f"INSERT INTO sales.{source_table} VALUES(3,'after migration')")
        submit("START", "journal-resume")
        wait_for("a console-started Worker resumes to sequence two without replacing the snapshot", lambda:
                 pg(f"SELECT stream_seq FROM {metadata}.rm_sink_job") == "2"
                 and pg(f"SELECT snapshot_id FROM {metadata}.rm_sink_table") == snapshot_id
                 and pg(f"SELECT count(*) FROM {destination}.orders") == "3")
        submit("STOP", "journal-stop")
        wait_for("managed Worker is stopped before fixture cleanup", lambda: operation("journal-stop", "SUCCEEDED"))

    def verify_managed_local_journal(original):
        stop(workers[-1])
        task_id = "managed-local-journal"
        state_dir, task_dir = root / "local-state", root / "local-tasks"
        journal_dir = state_dir / "journals" / task_id
        task_dir.mkdir()
        mysql("CREATE TABLE sales.local_items(id BIGINT PRIMARY KEY,note VARCHAR(50)); "
              "INSERT INTO sales.local_items VALUES(1,'snapshot')")
        task = copy.deepcopy(original)
        task.update(pipelineId=task_id, leaseMillis=4000,
                    journal=dict(mode="LOCAL", namespace="pre_release_log", path=str(journal_dir)))
        task["source"]["serverId"] = 3203
        task["targets"][0].update(mappings=dict(sales="local_copy"), metadataSchema="local_meta", tableRoutes=[
            dict(sourceDatabase="sales", sourceTable="local_items", targetNamespace="local_copy", targetTable="orders")])
        old = write("local-old.json", task)
        workers.append(launch(app("run", old), "worker-managed-local-old.log"))
        wait_for("local legacy task seeds the target", lambda: pg("SELECT count(*) FROM local_copy.orders") == "1")
        mysql("INSERT INTO sales.local_items VALUES(2,'before migration')")
        wait_for("local legacy task reaches sequence one", lambda: pg("SELECT stream_seq FROM local_meta.rm_sink_job") == "1")
        stop(workers[-1])
        snapshot = pg("SELECT snapshot_id FROM local_meta.rm_sink_table")
        task["journal"] = dict(mode="LOCAL")
        definition = task_dir / (task_id + ".yml")
        definition.write_text(json.dumps(task))
        definition.chmod(0o600)

        def h2(statement, location=journal_dir / "rivomesh", auto_server=False):
            url = f"jdbc:h2:file:{location};IFEXISTS=TRUE;AUTO_SERVER={'TRUE' if auto_server else 'FALSE'}"
            output = execute([args.java, "-Xmx128m", "-cp", args.artifact, "org.h2.tools.Shell", "-url", url,
                              "-user", "", "-password", "", "-sql", statement])
            if "Error:" in output:
                raise RuntimeError(output)
            return output

        h2("""UPDATE "pre_release_log"."rm_job" SET owner='fixture',lease_until=9223372036854775807""")
        platform, endpoint, operator, api, submit, operation = task_console(task_id, task_dir, state_dir)
        action = "MIGRATE_LOCAL_JOURNAL"
        wait_for("console identifies the old local H2 namespace", lambda:
                 api(endpoint).get("journalMigrationAction") == action
                 and api(endpoint).get("problem") == "JOURNAL_NAMESPACE_MIGRATION_REQUIRED")
        submit(action, "local-denied", operator, 403)
        submit(action, "local-lease")
        wait_for("console refuses an active H2 journal lease", lambda:
                 operation("local-lease", "FAILED", "LOCAL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED"))
        stop(workers[-1])
        h2('UPDATE "pre_release_log"."rm_job" SET owner=NULL,lease_until=0')
        before = (journal_dir / "rivomesh.mv.db").stat().st_ino
        workers.append(launch(app("serve", platform), "worker-managed-local-resumed.log"))
        wait_for("restarted console detects the legacy journal", lambda: api(endpoint).get("journalMigrationAction") == action)
        body = submit(action, "local-apply")
        wait_for("console switches to the migrated H2 journal and keeps the task stopped", lambda:
                 operation("local-apply", "SUCCEEDED", "LOCAL_JOURNAL_MIGRATION_APPLIED")
                 and api(endpoint)["desired"] == "STOPPED")
        receipt = next(op["result"] for op in api(endpoint)["operations"] if op["id"] == "local-apply")
        assert receipt["fromNamespace"] == "pre_release_log" and receipt["toNamespace"] == "sync_log"
        assert receipt["acknowledgments"] == {"pg": 1}
        assert before != (journal_dir / "rivomesh.mv.db").stat().st_ino
        retained = journal_dir / "before-rename-local-apply"
        assert (retained.with_suffix(".mv.db")).is_file()
        backup = h2('SELECT generation FROM "pre_release_log"."rm_job"', retained)
        assert receipt["generation"] in backup
        assert not list(journal_dir.glob(".rename-*"))
        stop(workers[-1], force=True)
        workers.append(launch(app("serve", platform), "worker-managed-local-restarted.log"))
        wait_for("migrated H2 status and operation are readable after restart", lambda:
                 api(endpoint).get("statusAvailable") and operation("local-apply", "SUCCEEDED"))
        api(endpoint + "/actions", "POST", body, "local-apply", expected=202)
        mysql("INSERT INTO sales.local_items VALUES(3,'after migration')")
        submit("START", "local-start")
        wait_for("local journal resumes to sequence two on the original snapshot", lambda:
                 pg("SELECT stream_seq FROM local_meta.rm_sink_job") == "2"
                 and pg("SELECT snapshot_id FROM local_meta.rm_sink_table") == snapshot
                 and pg("SELECT count(*) FROM local_copy.orders") == "3")
        submit("STOP", "local-stop")
        wait_for("local Worker stops before cleanup", lambda: operation("local-stop", "SUCCEEDED"))

    try:
        execute([args.postgres_bin / "initdb", "-D", root / "postgres", "-U", "postgres",
                 "--auth=scram-sha-256", "--pwfile=" + str(pg_password), "--no-locale", "-E", "UTF8"], timeout=90)
        servers.append(launch([args.postgres_bin / "postgres", "-D", root / "postgres", "-p", str(pg_port),
                               "-h", "127.0.0.1", "-k", root], "postgres.log"))
        wait_for("disposable PostgreSQL is ready", lambda: pg("SELECT 1") == "1")

        log_options = ["--server-id=11", "--log-bin=source-bin", "--binlog-format=ROW", "--binlog-row-image=FULL",
                       "--gtid-mode=ON", "--enforce-gtid-consistency=ON", "--binlog-transaction-compression=OFF"]
        if mysql_container:
            execute(["docker", "run", "-d", "--name", mysql_container, "--memory=768m", "--cpus=0.75",
                     "-p", "127.0.0.1::3306", "-e", "MYSQL_ROOT_PASSWORD=" + token, "-e", "MYSQL_ROOT_HOST=%",
                     args.mysql_docker, "--lower-case-table-names=1", "--mysqlx=0", *log_options], timeout=90)
            mysql_port = int(execute(["docker", "port", mysql_container, "3306/tcp"]).rsplit(":", 1)[1])
            wait_for("disposable MySQL is ready", lambda: execute([
                "docker", "exec", "-e", "MYSQL_PWD=" + token, mysql_container, "mysql", "--no-defaults",
                "--protocol=tcp", "-h127.0.0.1", "-uroot", "-NBse", "SELECT 1"]) == "1")
        else:
            server = [args.mysql_bin / "mysqld", "--no-defaults", f"--basedir={args.mysql_bin.parent.resolve()}",
                      f"--datadir={root / 'mysql'}", "--lower-case-table-names=1", "--mysqlx=0"]
            execute([*server, "--initialize-insecure"], timeout=90)
            servers.append(launch([*server, f"--socket={mysql_socket}", f"--port={mysql_port}",
                                   "--bind-address=127.0.0.1", *log_options], "mysql.log"))
            wait_for("disposable MySQL is ready", lambda: mysql("SELECT 1", anonymous=True) == "1")
            mysql(f"ALTER USER 'root'@'localhost' IDENTIFIED BY '{token}'", anonymous=True)
        mysql("CREATE DATABASE sales; CREATE TABLE sales.items(id BIGINT PRIMARY KEY,note VARCHAR(50)); "
              "INSERT INTO sales.items VALUES(1,'original'); "
              "CREATE TABLE sales.keyless(id BIGINT); CREATE TABLE sales.orders_p0(id BIGINT PRIMARY KEY)")
        print("MySQL " + mysql("SELECT VERSION()") + " / PostgreSQL " + pg("SHOW server_version"), flush=True)
        url = f"jdbc:postgresql://127.0.0.1:{pg_port}/postgres?sslmode=disable"
        route = dict(sourceDatabase="sales", sourceTable="items", targetNamespace="curated", targetTable="orders",
                     shardKey="id", shardCount=2, shardSchemas=["curated", "archive"])
        task = dict(formatVersion=1, pipelineId="shards", nodeId="native-shards", databases=["sales"],
                    pollIntervalMillis=100, leaseMillis=4000, heartbeatMillis=500,
                    source=dict(type="MYSQL", host="127.0.0.1", port=mysql_port, clusterId="shard-source",
                                username="root", password=token, serverId=3198),
                    journal=dict(mode="EXTERNAL", product="POSTGRESQL", url=url, namespace="sync_log",
                                 username="postgres", password=token),
                    targets=[dict(id="pg", product="POSTGRESQL", url=url, username="postgres", password=token,
                                  mappings=dict(sales="curated"), explicitTablesOnly=True, tableRoutes=[route])])
        if args.local_journal:
            task["journal"] = dict(mode="LOCAL", path=str(root / "journal-shards"), namespace="sync_log")
        configuration = write("task.json", task)
        planned = json.loads(execute(app("check", configuration)))["tableRoutes"][0]
        assert planned["shardCount"] == 2 and [leaf["namespace"] for leaf in planned["partitions"]] == ["curated", "archive"]

        missing_key = copy.deepcopy(task)
        missing_key["targets"][0]["tableRoutes"][0]["sourceTable"] = "keyless"
        assert_rejected(write("keyless.json", missing_key), "HASH_SHARD_PRIMARY_KEY_REQUIRED")
        overlap = copy.deepcopy(task)
        overlap["targets"][0]["explicitTablesOnly"] = False
        assert_rejected(write("collision.json", overlap), "TABLE_ROUTE_COLLISION")
        print("PASS keyless schema and a physical partition name collision are refused", flush=True)

        workers.append(launch(app("run", configuration), "worker-1.log"))
        wait_for("initial snapshot uses the declared partitioned table", lambda: checkpoint() == "0"
                 and recorded_rows() == "1:original" and bool(snapshot()))
        initial_snapshot = snapshot()
        original_leaf = partition_for(1)
        new_leaf = str(1 - int(original_leaf))
        moved_key = key_for(new_leaf, 100)
        blocked_key = key_for(original_leaf, 300)
        pg(f"ALTER TABLE {leaf_name(original_leaf)} ADD CONSTRAINT reject_test_note CHECK (note <> 'blocked')")
        mysql(f"START TRANSACTION; UPDATE sales.items SET id={moved_key},note='moved' WHERE id=1; "
              f"INSERT INTO sales.items VALUES({blocked_key},'blocked'); COMMIT")
        wait_for("a failed write rolls back the preceding cross-partition move", lambda:
                 shard()["state"] == "PAUSED"
                 and checkpoint() == "0" and recorded_rows() == "1:original")
        generation = str(shard()["errorGeneration"])
        pg(f"ALTER TABLE {leaf_name(original_leaf)} DROP CONSTRAINT reject_test_note")
        execute(app("resume", configuration, "pg", generation))
        wait_for("retry commits the moved row and advances the original transaction once", lambda:
                 checkpoint() == "1" and recorded_rows() == f"{moved_key}:moved,{blocked_key}:blocked"
                 and pg(f"SELECT tableoid::regclass FROM curated.orders WHERE id={moved_key}") == leaf_name(new_leaf))

        stop(workers[-1], force=True)
        mysql("INSERT INTO sales.items VALUES(1000,'after restart')")
        workers.append(launch(app("run", configuration), "worker-2.log"))
        wait_for("Worker restart keeps the snapshot and advances the same checkpoint", lambda:
                 checkpoint() == "2" and snapshot() == initial_snapshot
                 and recorded_rows() == f"{moved_key}:moved,{blocked_key}:blocked,1000:after restart")

        pg("ALTER TABLE curated.orders DETACH PARTITION curated.orders_p0")
        mysql("INSERT INTO sales.items VALUES(2000,'after detach')")
        wait_for("a detached partition stops delivery without advancing the receipt", lambda:
                 shard()["errorCode"] == "HASH_SHARD_LAYOUT_CHANGED"
                 and checkpoint() == "2" and pg("SELECT count(*) FROM curated.orders WHERE id=2000") == "0")
        if args.cross_database:
            across_databases(task)
        if args.partition_hash_reshape:
            verify_reshape(task,url)
        if args.partition_hash_rekey:
            verify_rekey(task,url)
        if args.partition_hash_staged:
            verify_staged_reshape(task,url)
        if (args.route_cutover or args.cutover_fanout or args.managed_route_cutover or args.partition_route_cutover
                or args.partition_leaf_cutover or args.partition_leaf_batch_cutover or args.partition_parent_rename):
            verify_cutover(task,url)
        if args.managed_journal_migration:
            verify_managed_journal(task,url)
        if args.managed_local_journal_migration:
            verify_managed_local_journal(task)
        if args.managed_mysql_journal_migration:
            journal_socket, journal_port = root / "mysql-journal.sock", port()
            journal_server = [args.mysql_bin / "mysqld", "--no-defaults", f"--basedir={args.mysql_bin.parent.resolve()}",
                              f"--datadir={root / 'mysql-journal'}", "--lower-case-table-names=1", "--mysqlx=0"]
            execute([*journal_server, "--initialize-insecure"], timeout=90)
            servers.append(launch([*journal_server, f"--socket={journal_socket}", f"--port={journal_port}",
                                   "--bind-address=127.0.0.1", "--skip-log-bin"], "mysql-journal.log"))
            wait_for("independent MySQL journal server is ready", lambda:
                     mysql("SELECT 1", anonymous=True, socket_path=journal_socket) == "1")
            mysql(f"ALTER USER 'root'@'localhost' IDENTIFIED BY '{token}'", anonymous=True, socket_path=journal_socket)
            verify_managed_journal(task, f"jdbc:mysql://127.0.0.1:{journal_port}/?sslMode=DISABLED&allowPublicKeyRetrieval=true",
                                   journal_socket)
        if args.managed_gauss_journal_migration:
            container = args.managed_gauss_journal_migration
            address = execute(["docker", "port", container, "5432/tcp"]).splitlines()[0]
            gauss_port = int(address.rsplit(":", 1)[-1])
            username = "rmtest_" + secrets.token_hex(5)
            database = username
            password = "Rivo-A1!" + token[:20]

            def gauss(statement, db="postgres"):
                return execute(["docker", "exec", "-u", "omm", container, "bash", "-lc",
                                'exec gsql -d "$1" -XqAt -v ON_ERROR_STOP=1 -c "$2"', "gsql", db, statement])

            print(gauss("SELECT version()"), flush=True)
            gauss(f"CREATE USER {username} WITH PASSWORD '{password}'")
            try:
                gauss(f"CREATE DATABASE {database} OWNER {username}")
                try:
                    verify_managed_journal(task, f"jdbc:postgresql://127.0.0.1:{gauss_port}/{database}?sslmode=disable",
                                           gauss_journal=(lambda statement: gauss(statement, database), username, password))
                finally:
                    stop(workers[-1])
                    gauss(f"DROP DATABASE {database}")
            finally:
                gauss(f"DROP USER {username}")

    except Exception:
        for log in root.glob("worker-*.log"):
            print(log.name, log.read_text(errors="replace")[-4000:].replace(token, "[redacted]").replace(token[:20], "[redacted]"), flush=True)
        raise
    finally:
        for process in reversed(workers):
            stop(process)
        for process in reversed(servers):
            stop(process)
        if mysql_container:
            execute(["docker", "rm", "-fv", mysql_container], return_error=True)
