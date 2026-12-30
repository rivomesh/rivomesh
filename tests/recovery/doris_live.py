"""Disposable Apache Doris ARM64 FE and BE, distinct source and target tasks."""
from contextlib import contextmanager, ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys

from release import sha
from sink_live import docker
from task_live import wait
from analytical_replay import MARKERS, exercise_source, exercise_sink

VERSION = "doris-4.1.6-rc02-816200977"
SCOPE = "single ARM64 FE and BE, one bucket and replica, PostgreSQL 17.12 peer"


def evidence(role, images, version, assertions):
    if (
        role not in MARKERS
        or assertions != MARKERS[role]
        or version != VERSION
        or set(images) != {"fe", "be"}
        or len(set(images.values())) != 2
        or any(not re.fullmatch("sha256:[0-9a-f]{64}", v) for v in images.values())
    ):
        raise ValueError("invalid Doris task evidence")
    return dict(
        script="doris_live.py",
        task="WS-90",
        variant=[role],
        scope=SCOPE,
        images=images,
        version=version,
        assertions=assertions,
        result="PASS",
        outputSha256=hashlib.sha256(("\n".join(assertions) + "\n").encode()).hexdigest(),
    )


@contextmanager
def cluster(*, local_load=False):
    network = "rm-doris-" + secrets.token_hex(6)
    fe, be = network + "-fe", network + "-be"
    with ExitStack() as cleanup:
        docker("network", "create", network)
        cleanup.callback(docker, "network", "rm", network)
        images = {}
        for role, name, options, command in [
            (
                "fe",
                fe,
                ["--memory", "2g", "-p", "127.0.0.1::9030"],
                'sed -i "s/8192m/768m/g" fe/conf/fe.conf; exec fe/bin/start_fe.sh --console',
            ),
            (
                "be",
                be,
                [
                    *(["-p","127.0.0.1::8040"] if local_load else []),
                    "--memory",
                    "5g",
                    "--tmpfs",
                    "/opt/apache-doris/be/storage:size=512m",
                    "-e",
                    "SKIP_CHECK_ULIMIT=true",
                ],
                'sed -i "s/2048m/256m/g" be/conf/be.conf; echo "mem_limit = 4g" >>be/conf/be.conf; exec be/bin/start_be.sh --console',
            ),
        ]:
            cid = docker(
                "run",
                "--pull=never",
                "-d",
                "--name",
                name,
                "--network",
                network,
                "--cpus",
                "2",
                *options,
                "--entrypoint",
                "bash",
                "apache/doris:" + role + "-4.1.6",
                "-ec",
                command,
            )
            cleanup.callback(docker, "rm", "-fv", cid)
            images[role] = docker("inspect", "-f", "{{.Image}}", cid)

        def sql(statement):
            return docker(
                "exec", "-i", fe, "mysql", "-h127.0.0.1", "-P9030", "-uroot", "-NB", data=statement + ";"
            )

        ip = docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", be)
        wait(lambda: bool(sql("SHOW FRONTENDS")), 180)
        sql(f"ALTER SYSTEM ADD BACKEND '{ip}:9050'")

        def ready():
            fields = sql("SHOW BACKENDS").split("\t")
            return len(fields) > 21 and fields[9] == "true" and fields[21] == VERSION

        wait(ready, 180)
        yield network, sql, images


@contextmanager
def delivery(d, jar, home, env, config, driver):
    name = d + "-worker"
    (home / "task.json").write_text(json.dumps(config))
    with (home / "log").open("w") as log:
        proc = subprocess.Popen(
            [
                "docker",
                "run",
                "--pull=never",
                "--name",
                name,
                "--network",
                d,
                "-w",
                "/work",
                "--user",
                f"{os.getuid()}:{os.getgid()}",
                "-v",
                f"{home}:/work",
                "-v",
                f"{jar}:/app.jar:ro",
                "-v",
                f"{driver}:/jdbc.jar:ro",
                "-e",
                "OUTBOX_PASSWORD",
                "-e",
                "POSTGRES_PASSWORD",
                "eclipse-temurin:21-jre-jammy",
                "java",
                "-Xmx256m",
                "-cp",
                "/app.jar:/jdbc.jar",
                "io.github.rivomesh.Main",
                "run",
                "task.json",
            ],
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            yield proc
        except BaseException:
            print(
                [
                    s
                    for s in (home / "log").read_text().splitlines()
                    if s.startswith(("PIPELINE_DIAGNOSTIC", "Exception", "Caused by"))
                ][-4:]
            )
            raise
        finally:
            docker("rm", "-fv", name)
            proc.wait(timeout=30)


def source(d, sql, jar, driver, *, same_product=None):
    fe = d + "-fe"
    p = docker("port", fe, "9030").split(":")[-1]
    db = "rm" + secrets.token_hex(4)
    secret = secrets.token_hex(17)
    env = os.environ | dict(OUTBOX_PASSWORD=secret, POSTGRES_PASSWORD=secret)
    props = ' DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num"="1")'
    sql(
        f"""CREATE DATABASE {db};
    CREATE USER '{db}'@'%' IDENTIFIED BY '{secret}';
    GRANT SELECT_PRIV ON {db}.* TO '{db}'@'%';
    USE {db};
    CREATE TABLE orders(id BIGINT NOT NULL,n BIGINT NOT NULL) DUPLICATE KEY(id){props};
    INSERT INTO orders VALUES(1,10),(2,20);
    CREATE TABLE rm_feed_head(table_name VARCHAR(45) NOT NULL, epoch VARCHAR(45),last_seq BIGINT) UNIQUE KEY(table_name){props.replace('HASH(id)','HASH(table_name)')};
    CREATE TABLE rm_feed_orders(epoch VARCHAR(45),seq BIGINT,row_no INT,row_count INT,image_json STRING) DUPLICATE KEY(epoch,seq,row_no){props.replace('HASH(id)','HASH(seq)')};
    INSERT INTO rm_feed_orders VALUES('one',1,1,1,'["3","30"]');
    INSERT INTO rm_feed_head VALUES('orders','one',1)"""
    )

    def publish(epoch, seq):
        sql(f"INSERT INTO {db}.rm_feed_head VALUES('orders','{epoch}',{seq})")

    url = f"jdbc:mysql://127.0.0.1:{p}/{db}"
    if same_product is not None:
        return same_product(fe, VERSION, url, db, sql, publish, env)
    return exercise_source("DORIS", url, db, sql, publish, jar, driver, env)


def sink(d, sql, jar, driver):
    fe = d + "-fe"
    db = "rm" + secrets.token_hex(4)
    secret = secrets.token_hex(17)
    env = os.environ | dict(OUTBOX_PASSWORD=secret, POSTGRES_PASSWORD=secret)
    from functools import partial

    destination = dict(
        id="doris",
        product="DORIS",
        url=f"jdbc:mysql://{fe}:9030/?useSSL=false&connectTimeout=3000&socketTimeout=10000",
        username="root",
        password="",
        mappings={"sales": db + "copy"},
        metadataSchema=db + "meta",
        doris=dict(loadUrl=f"http://{d}-be:8040", replicas=1, buckets=1),
    )
    return exercise_sink(db, sql, jar, driver, env, destination, partial(delivery, d), d)


if __name__ == "__main__":
    jar, driver, out = (Path(arg).resolve() for arg in sys.argv[1:])
    if not __debug__ or out.exists() or not driver.is_file():
        raise ValueError("require assertions, a JDBC driver and fresh output")
    digest = sha(jar)
    with cluster() as (network, sql, images):
        cases = []
        for role, run in [("SOURCE", source), ("SINK", sink)]:
            case = evidence(role, images, VERSION, run(network, sql, jar, driver))
            cases.append(case)
            print(role, case["assertions"], flush=True)
    if digest != sha(jar):
        raise ValueError("artifact changed")
    out.write_text(
        json.dumps(dict(formatVersion=3, artifactSha256=digest, releaseQualified=False, cases=cases), indent=2)
        + "\n"
    )
