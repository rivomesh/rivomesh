#!/usr/bin/env python3
"""Verify a frozen core against data created by a pre-Provider NATS task."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]


def command(*args, check=True, timeout=75):
    return subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=timeout, check=check)


def wait_for(label, probe, seconds=65):
    until = time.monotonic() + seconds
    error = None
    while time.monotonic() < until:
        try:
            value = probe()
            if value:
                return value
        except (ValueError, OSError, subprocess.SubprocessError) as problem:
            error = problem
        time.sleep(0.5)
    raise RuntimeError(label) from error


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(20)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(10)


def port(container, service_port):
    return int(command("docker","port",container,f"{service_port}/tcp").stdout.strip().rsplit(":",1)[-1])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", required=True)
    parser.add_argument("--previous", type=Path, required=True)
    parser.add_argument("--core", type=Path, required=True)
    parser.add_argument("--provider", type=Path, action="append", default=[],
                        help="Product or driver JAR used only by the replacement runtime")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True,exist_ok=True)
    suffix = secrets.token_hex(4)
    mysql, nats = "rm-spi-sql-"+suffix, "rm-spi-nats-"+suffix
    password = secrets.token_hex(18)
    containers = []
    process = None
    try:
        command("docker","run","-d","--name",mysql,"-p","127.0.0.1::3306","-e",f"MYSQL_ROOT_PASSWORD={password}",
                "-e","MYSQL_ROOT_HOST=%","mysql:8.4.13","--server-id=71","--log-bin=mysql-bin",
                "--gtid-mode=ON","--enforce-gtid-consistency=ON","--binlog-row-image=FULL")
        containers.append(mysql)
        command("docker","run","-d","--name",nats,"-p","127.0.0.1::4222","nats:2.11.8-alpine","-js","-sd","/data")
        containers.append(nats)

        def sql(statement, check=True):
            return command("docker","exec","-e",f"MYSQL_PWD={password}",mysql,"mysql","-h127.0.0.1","-uroot",
                           "-Nse",statement,check=check)

        wait_for("MySQL was not ready",lambda: sql("SELECT 1",check=False).returncode==0)
        sql("CREATE DATABASE fixture; CREATE TABLE fixture.orders (id int PRIMARY KEY, note varchar(50));"
            " INSERT INTO fixture.orders VALUES (1,'snapshot');")
        task = out/"legacy-task.json"
        task.write_text(json.dumps({
            "formatVersion":1,"pipelineId":"retained-nats","nodeId":"fixture",
            "source":{"type":"MYSQL","host":"127.0.0.1","port":port(mysql,3306),"username":"root",
                      "password":password,"expectedVersion":"8.4","clusterId":"fixture","serverId":901372},
            "databases":["fixture"],"sourceTables":{"fixture":["orders"]},
            "targets":[{"id":"native","product":"NATS_JETSTREAM","url":f"nats://127.0.0.1:{port(nats,4222)}",
                        "mappings":{"fixture":"orders"},"messaging":{"stream":"ORDERS"}}],
            "journal":{"mode":"LOCAL","path":str(out/"journal")}
        }))
        task.chmod(0o600)

        def classpath(artifact):
            entries = [artifact, *args.provider] if artifact == args.core else [artifact]
            return os.pathsep.join(str(entry.resolve()) for entry in entries)

        def run(artifact,label):
            with (out / (label+".log")).open("w") as log:
                return subprocess.Popen([args.java, "-cp", classpath(artifact), "io.github.rivomesh.Main", "run", str(task)],
                                        cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)

        def evidence(artifact):
            raw=command(args.java,"-cp",classpath(artifact),str(ROOT/"tests/MessageConnectorReceipts.java"),str(task))
            return json.loads(raw.stdout)

        def receipt(artifact, after):
            result=evidence(artifact)
            return result if int(result["receipt"]["stream_seq"]) > after else None

        process=run(args.previous,"previous")
        wait_for("Old task did not initialize",lambda: evidence(args.previous))
        sql("INSERT INTO fixture.orders VALUES (2,'old-journal');")
        original=wait_for("Old task did not confirm its transaction",lambda: receipt(args.previous,0))
        stop(process)
        retained=evidence(args.core)
        assert retained==evidence(args.previous) and retained["identity"]==original["identity"], "Existing receipt or fingerprint changed"
        assert retained["job"]["fingerprint"]==retained["configurationFingerprint"]
        assert retained["transport"]["payload"].startswith("NATS_V1:")
        sequence=int(retained["receipt"]["stream_seq"])
        sql("INSERT INTO fixture.orders VALUES (3,'resume');")
        process=run(args.core,"core")
        resumed=wait_for("New task did not continue from the original stream",lambda: receipt(args.core,sequence))
        assert resumed["identity"]==retained["identity"] and resumed["job"]["generation"]==retained["job"]["generation"]
        assert resumed["job"]["captured"]!=retained["job"]["captured"]
        assert int(resumed["transport"]["payload"].split(":")[1]) > int(retained["transport"]["payload"].split(":")[1])
        (out/"legacy-evidence.json").write_text(json.dumps({
            "previousSha256":hashlib.file_digest(args.previous.open("rb"),"sha256").hexdigest(),
            "coreSha256":hashlib.file_digest(args.core.open("rb"),"sha256").hexdigest(),
            "retained":retained,"resumed":resumed},indent=2)+"\n")
        print(f"NATS_PROVIDER_LEGACY_RESUMED {sequence} -> {resumed['receipt']['stream_seq']}",flush=True)
    finally:
        if process is not None:
            stop(process)
        if "task" in locals():
            task.unlink(missing_ok=True)
        for name in reversed(containers):
            command("docker","rm","-f","-v",name,check=False)


if __name__=="__main__":
    main()
