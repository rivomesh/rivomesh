#!/usr/bin/env python3
"""Exercise MongoDB connector upgrades and native receipt recovery in disposable services."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import secrets
import socket
import subprocess
import uuid

ROOT = Path(__file__).resolve().parents[1]
MONGO_IMAGE = "mongo@sha256:479e85ced54ffb8a40dade1dcde2da2a9ae858515b9415e9cc54bfb8f0575d01"
helpers = runpy.run_path(str(ROOT / "tests/message-connector-legacy.py"))
command, wait_for, stop, port = (helpers[name] for name in ("command", "wait_for", "stop", "port"))


def digest(path):
    with path.open("rb") as contents:
        return hashlib.file_digest(contents, "sha256").hexdigest()


def available_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def source_upgrade(java, previous, current, output, classes, pg_endpoint, journal_url, endpoint, password):
    command(str(java.with_name("javac")), "--release", "21", "-cp", str(current), "-d", str(classes),
            str(ROOT / "tests/mongodb/MongoCdcNative.java"))
    env = {**os.environ, "RIVOMESH_MONGO_FIXTURE_PASSWORD": password}
    reports = {}
    for mode, journal in (("local", str(output / "source-local-journal")), ("postgresql", journal_url)):
        database = f"mongo_source_{mode}"
        checkpoint = output / f"source-{mode}-checkpoint.json"
        for phase, artifact in (("previous", previous), ("candidate", current)):
            with (output / f"source-{mode}-{phase}.log").open("w") as log:
                subprocess.run([str(java), f"-Djava.io.tmpdir={output}", "-cp",
                                os.pathsep.join((str(classes), str(artifact))), "io.github.rivomesh.MongoCdcNative",
                                endpoint(database), pg_endpoint, journal, "reader", "fixture_admin",
                                phase, str(checkpoint)], check=True, stdout=log, stderr=subprocess.STDOUT,
                               env=env, timeout=180)
        reports[mode] = {
            "previous": json.loads(checkpoint.read_text()),
            "candidate": json.loads(checkpoint.with_name(checkpoint.name + ".resumed").read_text()),
        }
        print(f"MONGODB_SOURCE_WORKER_UPGRADE {mode}", flush=True)
    return reports


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True, type=Path)
    parser.add_argument("--previous", required=True, type=Path)
    parser.add_argument("--core", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--three-voters", action="store_true",
                        help="Run a three-member replica set and elect a new primary during the Worker upgrade")
    parser.add_argument("--source-upgrade", action="store_true",
                        help="Verify Change Streams across Worker artifacts using H2 and PostgreSQL journals")
    parser.add_argument("--source-boundaries", action="store_true",
                        help="Use a small disposable oplog and test expired history and recreated collections")
    args = parser.parse_args()
    if args.source_boundaries and (not args.three_voters or args.source_upgrade):
        parser.error("--source-boundaries requires a separate --three-voters run")
    java = args.java.resolve()
    previous, current, output = (path.resolve() for path in (args.previous, args.core, args.output))
    previous_sha, current_sha = digest(previous), digest(current)
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    tag = "rivomesh-stage3-mongo-" + uuid.uuid4().hex[:8]
    postgres, mongo = tag + "-postgres", tag + "-mongo"
    password = secrets.token_hex(24)
    mongo_port = available_port()
    voters = [mongo_port]
    while args.three_voters and len(voters) < 3:
        candidate = available_port()
        if candidate not in voters:
            voters.append(candidate)
    shell_port = mongo_port if args.three_voters else 27017
    task = output / "fixture.json"
    child = None

    def pg(sql):
        command("docker", "exec", postgres, "psql", "-U", "postgres", "-d", "postgres", "-v",
                "ON_ERROR_STOP=1", "-c", sql)

    def source_slot():
        result = command("docker", "exec", postgres, "psql", "-U", "postgres", "-d", "postgres", "-At",
                         "-v", "ON_ERROR_STOP=1", "-c", "SELECT slot_name, confirmed_flush_lsn "
                         "FROM pg_replication_slots WHERE slot_name LIKE 'fixture_slot_%'")
        slot_name, lsn = result.stdout.strip().split("|")
        major, minor = lsn.split("/")
        position = int(major, 16) << 32 | int(minor, 16)
        return slot_name, lsn, position

    def mongo_shell(js, check=True, member=None, authenticate=True):
        return command("docker", "exec", mongo, "sh", "-c",
                       'if [ "$3" = yes ]; then '
                       'set -- "$1" "$2" -u "$MONGO_INITDB_ROOT_USERNAME" -p "$MONGO_INITDB_ROOT_PASSWORD" '
                       '--authenticationDatabase admin; else set -- "$1" "$2"; fi; '
                       'program="$1"; member="$2"; shift 2; exec mongosh --quiet --port "$member" "$@" --eval "$program"',
                       "mongo-check", js, str(member or shell_port), "yes" if authenticate else "no", check=check)

    def ready(js):
        result = mongo_shell(js, check=False)
        if result.returncode:
            raise ValueError(result.stderr.strip())
        return result.stdout.strip() == "true"

    def observe():
        result = mongo_shell("""
            const data = db.getSiblingDB("upgrade");
            const collections = Object.fromEntries(data.getCollectionInfos().map(row => [row.name, row.info.uuid]));
            const root = data.receipts.findOne({_id: "checkpoint"});
            const row = data.orders.findOne({"row.id": NumberLong("11")});
            const line = data.lines.findOne({"row.id": NumberLong("1")});
            const snapshots = data.receipts.find({state: "COMPLETE"}).sort({_id: 1}).toArray();
            print(EJSON.stringify({
                collections, root, row, line, snapshots,
                orders: String(data.orders.countDocuments()), lines: String(data.lines.countDocuments())
            }, {relaxed: false}));
        """)
        return json.loads(result.stdout.strip())

    def status(artifact):
        result = command(str(java), "-jar", str(artifact), "status", str(task))
        return json.loads(result.stdout)

    def start(label, artifact):
        with (output / (label + ".log")).open("w") as log:
            return subprocess.Popen([str(java), "-jar", str(artifact), "run", str(task)],
                                    stdout=log, stderr=subprocess.STDOUT)

    def native_sequence(observation):
        return int(observation["root"]["sequence"]["$numberLong"])

    try:
        subprocess.run(["docker", "run", "-d", "--name", postgres, "-p", "127.0.0.1::5432",
                        "-e", "POSTGRES_PASSWORD", "postgres:17.12", "-c", "wal_level=logical"],
                       env={**os.environ, "POSTGRES_PASSWORD": password}, check=True, capture_output=True, timeout=60)
        mapping = [arg for member in voters for arg in
                   ("-p", f"127.0.0.1:{member}:{member if args.three_voters else 27017}")]
        primary = ("exec gosu mongodb mongod --replSet rs0 --bind_ip_all --port $1 "
                   "--keyFile /etc/rivomesh-fixture/auth-key" if args.three_voters else
                   "exec docker-entrypoint.sh mongod --replSet rs0 --bind_ip_all "
                   "--keyFile /etc/rivomesh-fixture/auth-key")
        testing = (["--oplogSize","4","--syncdelay","1",
                    "--setParameter","minSnapshotHistoryWindowInSeconds=1"] if args.source_boundaries else [])
        primary += " " + " ".join(testing)
        mounts = ["--tmpfs", "/data/db:uid=999,gid=999,mode=0700,size=384m"] if args.three_voters else []
        subprocess.run(["docker", "run", "-d", "--name", mongo, *mapping, *mounts,
                        "-e", "MONGO_INITDB_ROOT_USERNAME=fixture_admin", "-e", "MONGO_INITDB_ROOT_PASSWORD",
                        "-e", "RM_MONGO_KEY", "--entrypoint", "sh", MONGO_IMAGE, "-ec",
                        'mkdir -p /etc/rivomesh-fixture /data/member1 /data/member2; umask 077; '
                        'printf "%s" "$RM_MONGO_KEY" > /etc/rivomesh-fixture/auth-key; '
                        'chown mongodb:mongodb /etc/rivomesh-fixture/auth-key /data/member1 /data/member2; '
                        + primary, "mongo-primary", str(shell_port)],
                       env={**os.environ, "RM_MONGO_KEY": secrets.token_hex(192), "MONGO_INITDB_ROOT_PASSWORD": password},
                       check=True, capture_output=True, timeout=75)
        wait_for("PostgreSQL readiness", lambda: command("docker", "exec", postgres, "pg_isready", "-h", "127.0.0.1",
                  "-U", "postgres", check=False).returncode == 0)
        def hello(program):
            result = mongo_shell("print(" + program + ")", check=False, authenticate=not args.three_voters)
            return result.returncode == 0 and result.stdout.strip() == "true"

        wait_for("MongoDB replica process readiness", lambda: hello("db.hello().isreplicaset === true"), seconds=120)
        for index, member in enumerate(voters[1:], 1):
            directory = f"/data/member{index}"
            command("docker", "exec", "--user", "mongodb", mongo, "mongod", "--fork", "--replSet", "rs0",
                    "--bind_ip_all", "--port", str(member), "--dbpath", directory, "--logpath", directory + "/server.log",
                    "--keyFile", "/etc/rivomesh-fixture/auth-key", *testing, timeout=60)
        advertised = voters if args.three_voters else [27017]
        members = [{"_id": index, "host": f"localhost:{member}", "priority": 2 if index == 0 else 1}
                   for index, member in enumerate(advertised)]
        mongo_shell('rs.initiate({_id:"rs0",members:' + json.dumps(members) + '})', authenticate=not args.three_voters)
        wait_for("MongoDB primary readiness", lambda: hello("db.hello().isWritablePrimary === true"), seconds=90)
        if args.three_voters:
            mongo_shell('db.getSiblingDB("admin").createUser({user:process.env.MONGO_INITDB_ROOT_USERNAME,'
                        'pwd:process.env.MONGO_INITDB_ROOT_PASSWORD,roles:["root"]})', authenticate=False)
        mongo_shell("""
            db.getSiblingDB("admin").createUser({user:"writer",pwd:process.env.MONGO_INITDB_ROOT_PASSWORD,
                roles:["upgrade","native_full","native_recovery"].map(db => ({role:"readWrite",db}))});
        """)
        pg_endpoint = f"jdbc:postgresql://127.0.0.1:{port(postgres, 5432)}/postgres"

        def endpoint(database):
            if args.three_voters:
                hosts = ",".join(f"localhost:{member}" for member in voters)
                return f"mongodb://{hosts}/{database}?replicaSet=rs0&authSource=admin"
            return f"mongodb://127.0.0.1:{mongo_port}/{database}?replicaSet=rs0&directConnection=true&authSource=admin"

        if args.source_boundaries:
            mongo_shell('db.getSiblingDB("admin").createUser({user:"reader",pwd:process.env.MONGO_INITDB_ROOT_PASSWORD,'
                        'roles:[{role:"read",db:"mongo_source_local"}]})')
            classes=output/"classes"
            classes.mkdir()
            command(str(java.with_name("javac")), "--release","21","-cp",str(current),"-d",str(classes),
                    str(ROOT/"tests/mongodb/MongoCdcNative.java"))
            with (output / "boundaries.log").open("w") as log:
                subprocess.run([str(java), "-cp", os.pathsep.join((str(classes),str(current))),
                                "io.github.rivomesh.MongoCdcNative", endpoint("mongo_source_local"),
                                pg_endpoint, str(output / "boundaries"), "reader", "fixture_admin", "boundaries"],
                               env={**os.environ, "RIVOMESH_MONGO_FIXTURE_PASSWORD": password},
                               check=True, stdout=log, stderr=subprocess.STDOUT, timeout=100)
            print("MONGODB_HISTORY_AND_IDENTITY_REJECTED",flush=True)
            if digest(current)!=current_sha:
                raise ValueError("candidate changed")
            (output/"boundaries.json").write_text(json.dumps(dict(coreSha256=current_sha,mongoImage=MONGO_IMAGE,
                mongo=mongo_shell("print(db.version())").stdout.strip(),voters=len(voters),
                outputSha256=digest(output/"boundaries.log"))))
            return

        pg("""
            CREATE SCHEMA fixture;
            CREATE TABLE fixture.orders (id BIGINT PRIMARY KEY, note text, amount numeric(12,2), payload bytea);
            CREATE TABLE fixture.lines (id BIGINT PRIMARY KEY, note text);
            ALTER TABLE fixture.orders REPLICA IDENTITY FULL;
            ALTER TABLE fixture.lines REPLICA IDENTITY FULL;
            INSERT INTO fixture.orders VALUES (11,'snapshot',10.25,decode('00ff','hex')), (22,'delete',NULL,NULL);
            INSERT INTO fixture.lines VALUES (1,'retain');
            CREATE PUBLICATION fixture_publication FOR TABLE fixture.orders, fixture.lines;
        """)
        config = {
            "formatVersion": 1, "pipelineId": "mongo-destination-upgrade", "nodeId": "fixture",
            "source": {"type": "POSTGRESQL", "clusterId": "fixture", "topology": "SINGLE", "database": "postgres",
                       "username": "postgres", "password": password, "postgresql": {
                           "url": pg_endpoint, "publication": "fixture_publication", "slotPrefix": "fixture_slot"}},
            "databases": ["fixture"], "sourceTables": {"fixture": ["orders", "lines"]}, "chunkSize": 1,
            "journal": {"mode": "LOCAL", "path": str(output / "journal")},
            "targets": [{"id": "mongo", "product": "MONGODB", "metadataSchema": "receipts",
                         "mappings": {"fixture": "upgrade"}, "url": endpoint("upgrade"),
                         "username": "writer", "password": password}],
        }
        task.write_text(json.dumps(config))
        task.chmod(0o600)
        previous_plan, current_plan = (json.loads(command(str(java), "-jar", str(artifact), "check", str(task)).stdout)
                                       for artifact in (previous, current))
        assert previous_plan == current_plan, (previous_plan, current_plan)
        child = start("old-worker", previous)
        wait_for("old Worker snapshot",
                 lambda: ready('print(db.getSiblingDB("upgrade").receipts.countDocuments({state:"COMPLETE"}) === 2)'))
        pg("INSERT INTO fixture.lines VALUES (2,'old Worker CDC');")
        wait_for("old Worker increment",
                 lambda: ready('print(db.getSiblingDB("upgrade").lines.countDocuments({"row.id":NumberLong("2")}) === 1)'))
        before = observe()
        wait_for("old Worker acknowledgment",
                 lambda: status(previous)["subscriptions"][0]["acknowledged"] == native_sequence(before))
        stop(child)
        child = None
        before = observe()
        before_state = status(previous)
        before_slot = source_slot()
        assert before["root"]["hash"] and len(before["snapshots"]) == 2 and before["orders"] == "2"
        assert before["row"]["row"]["amount"]["$numberDecimal"] == "10.25"
        assert before["row"]["row"]["payload"]["$binary"]["base64"] == "AP8="

        pg("""
            BEGIN;
            UPDATE fixture.orders SET note='after swap' WHERE id=11;
            DELETE FROM fixture.orders WHERE id=22;
            INSERT INTO fixture.lines VALUES(3,'new Worker CDC');
            COMMIT;
        """)
        if args.three_voters:
            wait_for("three healthy MongoDB voters", lambda: ready(
                "print(rs.status().members.filter(member => member.health === 1 && [1,2].includes(member.state)).length === 3)"),
                     seconds=120)
            mongo_shell("rs.stepDown(120, 30)", check=False)

            def elected_voter():
                for member in voters[1:]:
                    attempt = mongo_shell("print(db.hello().isWritablePrimary === true)", check=False, member=member)
                    if attempt.returncode == 0 and attempt.stdout.strip() == "true":
                        return member
                return None

            shell_port = wait_for("new MongoDB primary elected by the other voters", elected_voter, seconds=90)
            print("MONGODB_TARGET_PRIMARY_CHANGED", flush=True)
        else:
            command("docker", "restart", mongo)
            wait_for("MongoDB primary readiness after restart", lambda: ready("print(db.hello().isWritablePrimary === true)"),
                     seconds=120)
        child = start("new-worker", current)
        wait_for("new Worker applied original journal", lambda: ready(
            'print(db.getSiblingDB("upgrade").lines.countDocuments({"row.id":NumberLong("3")}) === 1)'))
        after = observe()
        after_state = wait_for("new Worker acknowledgment", lambda: (
            observed if (observed := status(current))["subscriptions"][0]["acknowledged"] == native_sequence(after)
            else None))
        assert after["collections"] == before["collections"] and after["snapshots"] == before["snapshots"]
        assert after["line"]["_id"] == before["line"]["_id"] and after["row"]["_id"] == before["row"]["_id"]
        assert after["row"]["row"]["note"] == "after swap" and after["orders"] == "1" and after["lines"] == "3"
        assert after["row"]["row"]["amount"] == before["row"]["row"]["amount"]
        assert after["row"]["row"]["payload"] == before["row"]["row"]["payload"]
        assert after["root"]["binding"] == before["root"]["binding"]
        assert after["root"]["transaction"] != before["root"]["transaction"] and after["root"]["hash"] != before["root"]["hash"]
        assert before_state["generation"] == after_state["generation"] and before_state["epoch"] < after_state["epoch"]
        assert native_sequence(after) == native_sequence(before) + 1
        after_slot = wait_for("original PostgreSQL slot advanced", lambda: (
            observed if (observed := source_slot())[0] == before_slot[0] and observed[2] > before_slot[2] else None))
        print(f"MONGODB_TARGET_WORKER_UPGRADE {native_sequence(before)} -> {native_sequence(after)}", flush=True)
        stop(child)
        child = None

        classes = output / "classes"
        classes.mkdir()
        command(str(java.with_name("javac")), "--release", "21", "-cp", str(current), "-d", str(classes),
                str(ROOT / "tests/mongodb/MongoSinkNative.java"))
        suite = subprocess.run([str(java), f"-Djava.io.tmpdir={output}", "-cp", os.pathsep.join((str(classes), str(current))),
                                "io.github.rivomesh.MongoSinkNative", pg_endpoint, endpoint("native_full"),
                                endpoint("native_recovery"), "LOCAL", "writer"],
                               env={**os.environ, "RIVOMESH_MONGO_FIXTURE_PASSWORD": password},
                               capture_output=True, text=True, timeout=180)
        (output / "native-recovery.log").write_text(suite.stdout + suite.stderr)
        suite.check_returncode()
        print(suite.stdout.strip(), flush=True)
        source_reports = None
        if args.source_upgrade:
            pg("CREATE DATABASE source_journal")
            mongo_shell("""
                db.getSiblingDB("admin").createUser({user:"reader",pwd:process.env.MONGO_INITDB_ROOT_PASSWORD,
                    roles:["mongo_source_local","mongo_source_postgresql"].map(db => ({role:"read",db}))});
            """)
            source_reports = source_upgrade(java, previous, current, output, classes, pg_endpoint,
                                           pg_endpoint.rsplit("/", 1)[0] + "/source_journal", endpoint, password)
        assert digest(previous) == previous_sha and digest(current) == current_sha
        (output / "acceptance.json").write_text(json.dumps({
            "previousSha256": previous_sha, "coreSha256": current_sha,
            "postgres": "17.12", "mongo": mongo_shell("print(db.version())").stdout.strip(),
            "mongoImage": MONGO_IMAGE, "previousSequence": native_sequence(before), "sequence": native_sequence(after),
            "postgresSlot": before_slot[0], "previousFlushedLsn": before_slot[1], "flushedLsn": after_slot[1],
            "nativeRecovery": True,
            "voters": len(voters), "primaryChanged": args.three_voters,
            **({"sourceUpgrade": source_reports} if source_reports is not None else {}),
        }, indent=2) + "\n")
    except Exception:
        for container in (mongo, postgres):
            logs = command("docker", "logs", "--tail", "100", container, check=False, timeout=15)
            summary = []
            for line in (logs.stdout + logs.stderr).splitlines():
                try:
                    entry = json.loads(line)
                    summary.append(f"{entry.get('s', '')} {entry.get('msg', '')}")
                except (TypeError, ValueError):
                    summary.append(line.replace(password, "[fixture credential]"))
            (output / (container + ".log")).write_text("\n".join(summary) + "\n")
        raise
    finally:
        if child is not None:
            stop(child)
        task.unlink(missing_ok=True)
        command("docker", "rm", "-f", "-v", mongo, postgres, check=False)


if __name__ == "__main__":
    main()
