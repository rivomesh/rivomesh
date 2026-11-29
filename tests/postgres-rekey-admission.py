#!/usr/bin/env python3
"""Qualify PostgreSQL 17 admission and recovery with independent controller JVMs."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import runpy
import select
import socket
import subprocess
import tempfile
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--postgres-bin", type=Path, required=True)
    parser.add_argument("--psql", default="psql")
    parser.add_argument("--java", type=Path, required=True)
    parser.add_argument("--classpath", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    binary = args.postgres_bin.resolve()
    fixture = runpy.run_path(str(Path(__file__).with_name("postgres-hash-key-replacement-feasibility.py")))
    evidence = {"scope": "NATIVE_CONNECTION_ADMISSION_WITH_SYNTHETIC_CUTOVER_RECEIPT", "checks": []}

    def passed(label):
        evidence["checks"].append(label)
        print("PASS " + label, flush=True)

    with tempfile.TemporaryDirectory(prefix="rivo-rekey-admission-") as temporary, ExitStack() as cleanup:
        root = Path(temporary)
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        data = root / "pg"
        subprocess.run([binary / "initdb", "-D", data, "--auth=trust", "-U", "fixture_admin", "--no-locale", "-E", "UTF8"],
                       check=True, capture_output=True, timeout=30)
        control = [binary / "pg_ctl", "-D", data]
        startup = ["-l", root / "postgres.log", "-o", f"-h 127.0.0.1 -p {port} -k {root} -c max_prepared_transactions=2", "-w", "start"]

        def pg_ctl(*options):
            result = subprocess.run([*control, *options], capture_output=True, text=True, timeout=30)
            assert result.returncode == 0, result.stderr

        def stop_postgres():
            if (data / "postmaster.pid").exists():
                pg_ctl("-m", "immediate", "-w", "stop")

        pg_ctl(*startup)
        cleanup.callback(stop_postgres)
        target_name = "rekey_destination"
        psql = [args.psql, "-h", "127.0.0.1", "-p", str(port), "-XqAt", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose"]

        def sql(statement, database="postgres", role="fixture_admin", error=None):
            result = subprocess.run([*psql, "-U", role, "-d", database, "-f", "-"], input=statement,
                                    capture_output=True, text=True, timeout=12)
            if error is None:
                assert result.returncode == 0, result.stderr
            else:
                assert result.returncode != 0 and error in result.stderr, result.stderr
            return result.stdout.strip()

        def wait(label, condition, timeout=12):
            end = time.monotonic() + timeout
            while time.monotonic() < end:
                if condition():
                    return
                time.sleep(.06)
            raise AssertionError(label)

        def open_process(command, **kwargs):
            child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                     text=True, **kwargs)

            def stop_child():
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=8)
                for stream in (child.stdin, child.stdout, child.stderr):
                    if not stream.closed:
                        stream.close()

            cleanup.callback(stop_child)
            return child

        def output(child, expected, timeout=20):
            ready, _, _ = select.select([child.stdout], [], [], timeout)
            observed = child.stdout.readline().strip() if ready else ""
            assert observed == expected, (observed, child.stderr.read() if child.poll() is not None else "still running")

        def killed(child):
            child.kill()
            assert child.wait(timeout=8) != 0

        def app_query(statement="SELECT 1;", error=None, role="rekey_reader"):
            return sql(statement, database=target_name, role=role, error=error)

        def allow():
            return sql(f"SELECT datallowconn FROM pg_database WHERE datname='{target_name}';")

        def acl():
            return sql(f"SELECT has_database_privilege('rekey_reader','{target_name}','CONNECT');")

        def native_state():
            return json.loads(sql(fixture["OBSERVE"], database=target_name, role="rekey_owner"))

        def restart():
            stop_postgres()
            pg_ctl(*startup)

        evidence["postgres"] = sql("SHOW server_version;")
        sql("CREATE ROLE rekey_owner LOGIN; CREATE ROLE rekey_reader LOGIN;"
            "CREATE SCHEMA _rivomesh_rekey AUTHORIZATION rekey_owner;"
            "GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO rekey_owner;")
        sql(f"CREATE DATABASE {target_name} OWNER rekey_owner;")
        sql("GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO rekey_owner;", database=target_name)
        sql(fixture["SETUP"] + "GRANT USAGE ON SCHEMA target TO rekey_reader;"
            "GRANT SELECT ON target.unrelated TO rekey_reader;", database=target_name, role="rekey_owner")
        before = native_state()
        (root / "before.json").write_text(json.dumps(before))
        (root / "observe.sql").write_text(fixture["OBSERVE"])
        (root / "swap.sql").write_text(fixture["COPY_AND_SWAP"].lstrip().removeprefix("BEGIN;"))
        target_url = f"jdbc:postgresql://127.0.0.1:{port}/{target_name}?connectTimeout=4&socketTimeout=12"
        guard_url = f"jdbc:postgresql://127.0.0.1:{port}/postgres?connectTimeout=4&socketTimeout=12"
        java = [args.java.resolve(), "-cp", args.classpath, "io.github.rivomesh.cdc.PostgresRekeyAdmissionNative"]
        binding = subprocess.run([*java, "inspect", target_url], capture_output=True, text=True, timeout=12)
        assert binding.returncode == 0, binding.stderr
        identity = binding.stdout.strip()
        oid = int(identity.split("|")[2])

        def command(mode, op, previous="-", proof="a" * 64, expected_identity=identity):
            return [*java, mode, target_url, guard_url, expected_identity, op, previous, proof, root]

        def checked(mode, op, previous="-", proof="a" * 64, expected=None, error=None, **kwargs):
            result = subprocess.run(command(mode, op, previous, proof, **kwargs), capture_output=True, text=True, timeout=23)
            if error:
                assert result.returncode != 0 and error in result.stderr, (result.stdout, result.stderr)
            else:
                assert result.returncode == 0 and result.stdout.strip() == expected, (result.stdout, result.stderr)

        checked("recover", "wrong_database", error="POSTGRES_REKEY_IDENTITY_CHANGED",
                expected_identity=identity.replace(f"|{oid}|", f"|{oid+1}|"))
        sql(f"GRANT CONNECT ON DATABASE {target_name} TO rekey_reader;")
        checked("recover", "unexpected_acl", error="POSTGRES_REKEY_ADMISSION_CHANGED")
        sql(f"REVOKE CONNECT ON DATABASE {target_name} FROM rekey_reader;")
        sql("BEGIN; INSERT INTO target.unrelated VALUES (42); PREPARE TRANSACTION 'rekey-witness';", database=target_name, role="rekey_owner")
        checked("recover", "prepared", error="POSTGRES_REKEY_PREPARED_TRANSACTION_PRESENT")
        sql("ROLLBACK PREPARED 'rekey-witness';", database=target_name, role="rekey_owner")
        assert allow() == acl() == "t"
        passed("Physical identity mismatch, an unexpected CONNECT grant and a prepared transaction refuse admission before fencing")

        read = open_process([*psql, "-U", "rekey_reader", "-d", target_name, "-f", "-"], env=dict(os.environ, PGAPPNAME="rekey_preexisting_reader"))
        read.stdin.write("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM target.unrelated;\n")
        read.stdin.flush()
        output(read, "0")
        starting = open_process([*psql, "-U", "fixture_admin", "-d", target_name, "-f", "-"],
                                env=dict(os.environ, PGAPPNAME="rekey_starting_reader", PGOPTIONS="-c post_auth_delay=6"))
        starting.stdin.write("SELECT count(*) FROM target.unrelated;\n")
        starting.stdin.flush()
        wait("pre-authorized connection holds a startup lock before stats registration", lambda:
             sql(f"SELECT count(*) FROM pg_locks WHERE locktype='object' AND database=0 AND classid='pg_database'::regclass AND objid={oid};") == "1"
             and sql("SELECT count(*) FROM pg_stat_activity WHERE application_name='rekey_starting_reader';") == "0")
        waiting = open_process(command("pause-before", "original", proof="a" * 64))
        wait("opening maintenance closes admission", lambda: allow() == "f")
        app_query(error="is not currently accepting connections")
        checked("recover", "original", error="POSTGRES_REKEY_ALREADY_RUNNING")
        with read.stdin as stream:
            stream.write("ROLLBACK;\n")
        assert read.wait(timeout=8) == 0, read.stderr.read()
        assert not select.select([waiting.stdout], [], [], .15)[0]
        output(starting, "0")
        assert not select.select([waiting.stdout], [], [], .15)[0]
        starting.stdin.close()
        assert starting.wait(timeout=8) == 0, starting.stderr.read()
        output(waiting, "DRAINED")
        passed("Both a repeatable-read transaction and a permitted pre-registration connection must leave before native work")
        killed(waiting)
        restart()
        assert allow() == acl() == "f"
        app_query(error="is not currently accepting connections")
        checked("recover", "original", proof="b" * 64, error="POSTGRES_REKEY_APPROVAL_CHANGED")
        checked("recover", "other", error="POSTGRES_REKEY_ANOTHER_OPERATION_PENDING")
        reconnected = open_process(command("recover-window", "original", proof="a" * 64))
        output(reconnected, "OWNER_RECONNECT_WINDOW")
        assert allow() == "t" and acl() == "f"
        app_query(error="permission denied for database")
        output(reconnected, "ORIGINAL:false")
        assert reconnected.wait(timeout=8) == 0, reconnected.stderr.read()
        assert allow() == acl() == "t" and native_state() == before and app_query() == "1"
        checked("recover", "original", expected="ORIGINAL:true")
        passed("Controller loss before native work and PostgreSQL reboot preserve the durable fence; owner-only recovery restores the original grant")

        changing = open_process(command("pause-after", "applied", previous="original", proof="b" * 64))
        output(changing, "NATIVE_COMMITTED")
        killed(changing)
        restart()
        assert allow() == acl() == "f"
        app_query(error="is not currently accepting connections")
        checked("refuse-proof", "applied", previous="original", proof="b" * 64, error="FIXTURE_UNCONFIRMED_NATIVE_RECEIPT")
        assert allow() == acl() == "f"
        checked("recover", "applied", previous="original", proof="b" * 64, expected="APPLIED:false")
        assert allow() == acl() == "t" and app_query() == "1"
        after = native_state()
        assert after["rows"] == before["rows"] and after["parent"] != before["parent"]
        assert after["cut"]["snapshot"] == before["cut"]["snapshot"] and after["cut"]["stream_seq"] == before["cut"]["stream_seq"]
        checked("recover", "applied", previous="original", proof="b" * 64, expected="APPLIED:true")
        checked("recover", "original", error="POSTGRES_REKEY_PREVIOUS_OPERATION_CHANGED")
        passed("Crash after real rekey commit preserves the fence. Unknown native results stay closed, exact receipt restores admission and stale approval cannot refence")

    evidence["status"] = "PASS"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(evidence, indent=2) + "\n")


if __name__ == "__main__":
    main()
