#!/usr/bin/env python3
"""Exercise the standalone cross-database cutover and crash boundaries against two independent PostgreSQL servers."""
import argparse
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import tempfile
import time


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--artifact", type=Path, required=True)
parser.add_argument("--baseline", type=Path, help="Earlier bundled JAR used to export the first cutover plan")
parser.add_argument("--journal-product", help="Installed journal provider to use for the fixture")
parser.add_argument("--postgres-bin", type=Path, required=True)
parser.add_argument("--java", default="java")
parser.add_argument("--javac", default="javac")
parser.add_argument("--psql", default="psql")
args = parser.parse_args()

with tempfile.TemporaryDirectory(prefix="rivomesh-cross-execute-") as directory:
    root = Path(directory).resolve()
    password = secrets.token_hex(18)
    secret = root / "password"
    secret.write_text(password + "\n")
    secret.chmod(0o600)
    env = dict(os.environ, PGPASSWORD=password, RIVOMESH_CROSS_ROUTE_PG_PASSWORD=password)
    if args.journal_product:
        env["RIVOMESH_CROSS_ROUTE_JOURNAL_PRODUCT"] = args.journal_product
    with socket.socket() as a, socket.socket() as b:
        a.bind(("127.0.0.1", 0))
        b.bind(("127.0.0.1", 0))
        ports = dict(original=a.getsockname()[1], candidate=b.getsockname()[1])
    processes = {}
    admin_processes = []

    def invoke(command, exit_code=0, failure=None):
        result = subprocess.run(command, env=env, text=True, capture_output=True, timeout=35)
        safe_error = result.stderr.replace(password, "[redacted]")
        if result.returncode != exit_code or (failure and failure not in safe_error):
            raise AssertionError(f"Expected {failure or exit_code}, observed {result.returncode}: {safe_error}")
        return result.stdout.strip()

    def sql(server, statement, database=None, failure=None):
        return invoke([args.psql, "-h", "127.0.0.1", "-p", str(ports[server]), "-U", "postgres",
                       "-d", database or server, "-XqAt", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose", "-c", statement],
                      exit_code=1 if failure else 0, failure=failure)

    def start(server, initialize=False):
        files = root / server
        if initialize:
            invoke([args.postgres_bin / "initdb", "-D", files, "-U", "postgres", "--auth=scram-sha-256",
                    "--pwfile=" + str(secret), "--no-locale", "-E", "UTF8"])
        with (root / f"{server}.log").open("ab") as log:
            processes[server] = subprocess.Popen([args.postgres_bin / "postgres", "-D", files, "-h", "127.0.0.1",
                                                   "-p", str(ports[server]), "-k", root, "-c", "shared_buffers=16MB",
                                                   "-c", "max_prepared_transactions=4"], stdout=log, stderr=log)
        until = time.monotonic() + 12
        while True:
            try:
                return sql(server, "SHOW server_version", "postgres")
            except AssertionError:
                if processes[server].poll() is not None or time.monotonic() >= until:
                    raise
                time.sleep(0.2)

    def crash(server):
        processes[server].send_signal(signal.SIGQUIT)
        processes[server].wait(timeout=10)
        start(server)

    def gids(server):
        return sql(server, "SELECT gid FROM pg_prepared_xacts WHERE database=current_database()")

    def original_fenced():
        sql("original", "SELECT owner FROM sync_log.rm_job FOR UPDATE NOWAIT", failure="55P03")
        sql("original", "SELECT stream_seq FROM sync_meta.rm_sink_job FOR UPDATE NOWAIT", failure="55P03")
        sql("original", "BEGIN; LOCK TABLE replica.items IN ROW EXCLUSIVE MODE NOWAIT", failure="55P03")

    def review(name, config_paths=None, launcher=None):
        file = root / f"{name}.json"
        result = json.loads(invoke((launcher or packaged) + ["review-postgres-cross-database-route", *(config_paths or configs),
                                              "--export-plan", file]))
        assert result["plan"]["review"]["cut"]["retainedProjectionVerified"]
        return result["plan"]["operationId"], file, result["documentSha256"]

    def cutover(plan, state, halt="", abort=False, confirm=True, failure=None, config_paths=None):
        _, path, digest = plan
        if not halt:
            command = packaged + ["apply-postgres-cross-database-route", *(config_paths or configs), "--plan", path,
                                  "--expect-plan-sha256", digest, "--state-directory", state]
            if confirm:
                command.append("--confirm-offline-exclusive-writers")
            if abort:
                command.append("--abort")
            return invoke(command, exit_code=1 if failure else 0, failure=failure)
        return invoke(java + ["io.github.rivomesh.cdc.PostgresCrossDatabaseRouteExecutionNative",
                              *(config_paths or configs), path, digest, state, str(confirm).lower(), str(abort).lower(), halt],
                      exit_code=86 if halt else 1 if failure else 0, failure=failure)

    def receipt(server, schema, plan):
        table = "rm_route_cut_" + plan[0].replace("-", "")
        return sql(server, f"SELECT proof FROM {schema}.{table}")

    try:
        source_id = None
        for server in ports:
            print(server, start(server, initialize=True))
            current_id = sql(server, "SELECT system_identifier FROM pg_control_system()", "postgres")
            assert current_id != source_id
            source_id = current_id
            sql(server, f"CREATE DATABASE {server}", "postgres")
        classes = root / "classes"
        classes.mkdir()
        filenames = ["PostgresCrossDatabaseRoutePreflightNative.java", "PostgresCrossDatabaseRoutePreparedNative.java",
                     "PostgresCrossDatabaseRouteExecutionNative.java"]
        invoke([args.javac, "--release", "21", "-cp", args.artifact, "-d", classes,
                *[Path(__file__).with_name(name) for name in filenames]])
        java = [args.java, "-Xmx256m", "-cp", os.pathsep.join(map(str, (classes, args.artifact)))]
        packaged = [args.java, "-Xmx256m", "-jar", args.artifact]
        configs = [root / "original.json", root / "candidate.json"]
        urls = [f"jdbc:postgresql://127.0.0.1:{port}/{server}" for server, port in ports.items()]
        print(invoke(java + ["io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePreflightNative", *urls, root, "retain-proof"]))
        state = root / "state"
        state.mkdir(mode=0o700)
        other = root / "other"
        other.mkdir(mode=0o700)
        read_job = "SELECT to_jsonb(j) FROM sync_log.rm_job j"
        read_sink = "SELECT to_jsonb(j) FROM sync_meta.rm_sink_job j"
        starting_job = sql("original", read_job)
        starting_sink = sql("original", read_sink)
        starting_snapshot = sql("original", "SELECT to_jsonb(t) FROM sync_meta.rm_sink_table t")

        sql("original", "CREATE DATABASE alternate", "postgres")
        alternate = root / "alternate"
        alternate.mkdir()
        alternate_configs = [alternate / "original.json", alternate / "candidate.json"]
        alternate_url = f"jdbc:postgresql://127.0.0.1:{ports['original']}/alternate"
        invoke(java + ["io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePreflightNative",
                       alternate_url, urls[1], alternate, "retain-proof", "reuse-copy"])
        alternate_job = sql("original", read_job, "alternate")
        competing = review("competing", alternate_configs)

        if args.baseline:
            baseline = [args.java, "-Xmx256m", "-jar", args.baseline]
            rollback = review("rollback", launcher=baseline)
            _, plan_path, plan_digest = rollback
            verified = json.loads(invoke(packaged + ["review-postgres-cross-database-route", *configs,
                                                      "--verify-plan", plan_path, "--expect-plan-sha256", plan_digest]))
            assert verified["documentSha256"] == plan_digest
            print("PASS original V1 plan reviewed by the earlier JAR keeps its digest and exact cut")
        else:
            rollback = review("rollback")
        cutover(rollback, state, confirm=False, failure="CROSS_DATABASE_ROUTE_EXECUTION_ARGS_INVALID")
        cutover(rollback, state, halt="ORIGINAL_PREPARED")
        assert gids("original") and not gids("candidate")
        original_fenced()
        cutover(rollback, other, failure="FOREIGN_PREPARED_TRANSACTION")
        crash("candidate")
        cutover(competing, other, failure="FOREIGN_ACTIVE_COORDINATOR", config_paths=alternate_configs)
        assert sql("original", read_job, "alternate") == alternate_job
        assert not sql("original", "SELECT gid FROM pg_prepared_xacts WHERE database=current_database()", "alternate")
        assert sql("candidate", "SELECT state FROM _rivomesh_cutover._rivomesh_route_cutover_intent") == "PENDING"
        sql("candidate", "UPDATE copied.ledger SET note='reject abort' WHERE id=2")
        cutover(rollback, state, abort=True, failure="CROSS_DATABASE_ROUTE_ROWS_MISMATCH")
        assert json.loads((state / f"{rollback[0]}.decision.json").read_bytes())["outcome"] == "OPEN"
        sql("candidate", "UPDATE copied.ledger SET note='before cut' WHERE id=2")
        cutover(rollback, state, halt="ABORT_DECIDED", abort=True)
        assert gids("original")
        assert json.loads(cutover(rollback, state))["state"] == "CROSS_DATABASE_ROUTE_ABORTED"
        assert not gids("original") and not gids("candidate")
        assert sql("original", read_job) == starting_job and sql("original", read_sink) == starting_sink
        assert sql("original", "SELECT to_jsonb(t) FROM sync_meta.rm_sink_table t") == starting_snapshot
        assert sql("candidate", "SELECT to_regnamespace('candidate_meta') IS NULL") == "t"
        print("PASS exact offline proof, private operation directory, active writer fence, and crash-safe prior-cut abort")
        print("PASS a separately reviewed different original cannot use the reserved candidate after server crash")

        rollback_both = review("rollback-both")
        cutover(rollback_both, state, halt="BOTH_PREPARED")
        cutover(rollback_both, state, halt="CANDIDATE_ROLLED_BACK", abort=True)
        assert gids("original") and not gids("candidate")
        original_fenced()
        assert json.loads(cutover(rollback_both, state))["state"] == "CROSS_DATABASE_ROUTE_ABORTED"
        assert sql("original", read_job) == starting_job and sql("original", read_sink) == starting_sink
        assert sql("candidate", "SELECT to_regnamespace('candidate_meta') IS NULL") == "t"
        print("PASS both-prepared abort resumes after loss of the candidate rollback confirmation")

        wrong_xid = review("wrong-xid")
        cutover(wrong_xid, state, halt="ORIGINAL_PREPARED")
        reused = gids("original")
        sql("original", f"ROLLBACK PREPARED '{reused}'")
        sql("original", f"BEGIN; SELECT pg_current_xact_id(); PREPARE TRANSACTION '{reused}'")
        cutover(wrong_xid, state, abort=True, failure="FOREIGN_PREPARED_TRANSACTION")
        sql("original", f"ROLLBACK PREPARED '{reused}'")
        assert json.loads(cutover(wrong_xid, state, abort=True))["state"] == "CROSS_DATABASE_ROUTE_ABORTED"
        print("PASS reused prepared ID with a different transaction XID is refused")

        capacity = review("capacity")
        for index in range(4):
            sql("candidate", f"BEGIN; SELECT pg_current_xact_id(); PREPARE TRANSACTION 'capacity_{index}'", "postgres")
        cutover(capacity, state, failure="PREPARED_TRANSACTION_CAPACITY")
        assert gids("original") and not gids("candidate")
        original_fenced()
        assert json.loads((state / f"{capacity[0]}.decision.json").read_bytes())["outcome"] == "OPEN"
        for index in range(4):
            sql("candidate", f"ROLLBACK PREPARED 'capacity_{index}'", "postgres")
        assert json.loads(cutover(capacity, state, abort=True))["state"] == "CROSS_DATABASE_ROUTE_ABORTED"
        print("PASS native slot exhaustion retains in-flight evidence and remains safely abortable")

        apply = review("commit")
        cutover(apply, state, halt="BOTH_PREPARED")
        assert gids("original") and gids("candidate")
        original_fenced()
        sql("candidate", "BEGIN; LOCK TABLE copied.ledger IN ROW EXCLUSIVE MODE NOWAIT", failure="55P03")
        cutover(apply, state, halt="COMMIT_DECIDED")
        cutover(apply, state, abort=True, failure="COMMIT_DECISION_IRREVERSIBLE")
        decision_path = state / f"{apply[0]}.decision.json"
        decision = decision_path.read_bytes()
        backup = state / "test-exact-decision-backup"
        decision_path.rename(backup)
        cutover(apply, state, abort=True, failure="DECISION_FILE_REQUIRED")
        backup.rename(decision_path)
        decision_path.write_bytes(decision + b"\n")
        cutover(apply, state, abort=True, failure="COORDINATOR_STATE_INVALID")
        decision_path.write_bytes(decision)
        assert gids("original") and gids("candidate")
        print("PASS absent or changed local decision preserves both prepared transactions")
        crash("original")
        crash("candidate")
        assert gids("original") and gids("candidate")
        original_fenced()
        cutover(apply, state, halt="CANDIDATE_COMMITTED")
        crash("candidate")
        assert gids("original") and not gids("candidate")
        assert len(receipt("candidate", "candidate_meta", apply)) == 64
        original_fenced()
        sql("candidate", "UPDATE copied.ledger SET note='refuse commit' WHERE id=2")
        cutover(apply, state, failure="CROSS_DATABASE_ROUTE_PLAN_ROWS_CHANGED")
        original_fenced()
        sql("candidate", "UPDATE copied.ledger SET note='before cut' WHERE id=2")
        for action in [
            ["pause", configs[0]],
            ["resume-pipeline", configs[0], "0"],
            ["resume", configs[0], "pg", "0"],
        ]:
            admin_processes.append(subprocess.Popen(packaged + action, env=env, text=True, stdout=subprocess.PIPE,
                                                   stderr=subprocess.PIPE))
        before = time.monotonic() + 12
        during = """
            SELECT count(*) FROM pg_stat_activity
            WHERE datname=current_database() AND wait_event_type='Lock' AND query LIKE '%SELECT epoch,owner,lease_until%FOR UPDATE%'
            """
        while sql("original", during) != "3":
            assert all(action.poll() is None for action in admin_processes)
            assert time.monotonic() < before, "Old administration requests did not wait for the original fenced row"
            time.sleep(0.2)
        cutover(apply, state, halt="ORIGINAL_COMMITTED")
        for action in admin_processes:
            _, error = action.communicate(timeout=5)
            assert action.returncode == 1 and "JOURNAL_IDENTITY_MISMATCH" in error, error
        assert sql("original", "SELECT run_state FROM sync_log.rm_job") == "RUNNING"
        print("PASS stale pause and both resume commands recheck expected identity after the original writer fence")
        assert not gids("original") and not gids("candidate")
        assert len(receipt("original", "sync_log", apply)) == 64
        assert (state / f"{apply[0]}.decision.json").read_bytes() == decision
        assert json.loads(cutover(apply, state))["state"] == "CROSS_DATABASE_ROUTE_APPLIED"
        invoke(java + ["io.github.rivomesh.cdc.PostgresCrossDatabaseRoutePreparedNative", "resume", *configs])
        assert sql("original", "SELECT count(*) FROM replica.items") == "2"
        assert sql("candidate", "SELECT note FROM copied.ledger WHERE id=3") == "after cut"
        assert sql("candidate", "SELECT stream_seq FROM candidate_meta.rm_sink_job") == "2"
        assert json.loads(cutover(apply, state))["state"] == "CROSS_DATABASE_ROUTE_APPLIED"
        print("PASS both server restarts, lost B/A commits, exact B recheck, and real adapters continue only on the candidate")
    finally:
        for action in admin_processes:
            if action.poll() is None:
                action.kill()
                action.wait(timeout=5)
        for process in processes.values():
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
