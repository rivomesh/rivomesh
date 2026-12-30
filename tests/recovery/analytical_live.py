"""In-process JDBC readback against isolated analytical engines, using a PostgreSQL 17.12 peer."""
from pathlib import Path
import hashlib, json, os, re, secrets, subprocess, sys, tempfile

from analytical_replay import MARKERS, exercise_source, exercise_sink
from task_live import wait
from sink_live import instance, docker
from release import sha

PROFILES = {
    "HIVE": ("apache/hive:4.0.1", "4.0.1", "HiveServer2, Derby metastore, local ORC ACID tables"),
    "STARROCKS": ("starrocks/allin1-ubuntu:3.5.8", "3.5.8", "single FE and BE, single replica OLAP, separate single-row update and delete transactions"),
}


def evidence(product, role, image, version, driver, checks):
    _, release, scope = PROFILES[product]
    if (
        role not in MARKERS
        or checks != MARKERS[role]
        or not re.fullmatch("sha256:[0-9a-f]{64}", image)
        or not re.fullmatch("bundled" if product == "HIVE" else "[a-f0-9]{64}", driver)
        or not re.fullmatch(re.escape(release) + r"(?:[- ][a-zA-Z0-9._-]+)?", version)
    ):
        raise ValueError("invalid analytical worker evidence")
    return dict(
        task="WS-90",
        script="analytical_live.py",
        variant=[product, role],
        scope=scope + ", PostgreSQL 17.12 peer, persistent local journal",
        version=version,
        result="PASS",
        image=image,
        driverSha256=driver,
        assertions=checks,
        outputSha256=hashlib.sha256(("\n".join(checks) + "\n").encode()).hexdigest(),
    )


def main(jar, product, out, driver=None):
    if not __debug__ or (driver is None) != (product == "HIVE") or out.exists():
        raise ValueError("require assertions, correct driver and fresh output")
    digest = sha(jar)
    driver_hash = sha(driver) if driver else "bundled"
    with tempfile.TemporaryDirectory() as tmp:
        cases = []

        def record(role, cid, version, checks):
            print(role, checks, flush=True)
            cases.append(
                evidence(product, role, docker("inspect", "-f", "{{.Image}}", cid), version, driver_hash, checks)
            )

        (hive if product == "HIVE" else starrocks)(jar, driver, Path(tmp), record)
    if (
        sha(jar) != digest
        or (driver and sha(driver) != driver_hash)
        or [c["variant"][1] for c in cases] != ["SOURCE", "SINK"]
    ):
        raise ValueError("artifact changed or incomplete replay")
    with out.open("x") as f:
        json.dump(dict(formatVersion=3, artifactSha256=digest, releaseQualified=False, cases=cases), f, indent=2)


def hive(jar, driver, x, record, *, same_product=None):
    site = x / "hive-site.xml"
    # Plain SASL is the default JDBC workspace endpoint. Only expose the test server on loopback.
    site.write_text((Path(__file__).parents[1] / "hive/hive-site.xml").read_text().replace(">NOSASL<", ">NONE<"))
    subprocess.run(
        ["javac", "-proc:none", "-cp", jar, "-d", x, Path(__file__).with_name("HiveFixtureSql.java")], check=True
    )
    secret = secrets.token_hex(15)
    env = os.environ | dict(POSTGRES_PASSWORD=secret, OUTBOX_PASSWORD=secret)
    options = (
        "--memory=5g",
        "--cpus=3",
        "--tmpfs",
        "/opt/hive/rivomesh-meta:rw,size=300m,mode=1777",
        "--tmpfs",
        "/opt/hive/data/warehouse:rw,size=512m,mode=1777",
        "-v",
        str(site) + ":/opt/hive/conf/hive-site.xml:ro",
        "-e",
        "SERVICE_NAME=hiveserver2",
        "-e",
        "HADOOP_HEAPSIZE=1536",
        "-e",
        "HADOOP_CLIENT_OPTS=-Xmx1536m -Djdk.lang.Process.launchMechanism=vfork",
        "-e",
        "HIVESERVER2_PID_DIR=/tmp",
    )
    with instance("apache/hive:4.0.1", 10000, options=options) as (cid, p):
        url = f"jdbc:hive2://127.0.0.1:{p}/default"

        def sql(statement):
            return subprocess.run(
                ["java", "-cp", str(jar) + os.pathsep + str(x), "HiveFixtureSql", url],
                input=statement,
                text=True,
                capture_output=True,
                timeout=300,
                check=True,
            ).stdout.strip()

        try:
            wait(lambda: sql("SELECT version()").startswith("4.0.1"), 210)
            version = sql("SELECT version()")
            db = "rm" + secrets.token_hex(4)
            sql(
                f"""CREATE DATABASE {db};USE {db};
            CREATE TABLE orders(id BIGINT,n BIGINT) STORED AS ORC TBLPROPERTIES('transactional'='true');
            INSERT INTO orders VALUES(1,10),(2,20);
            CREATE TABLE rm_feed_head(table_name STRING,epoch STRING,last_seq BIGINT) STORED AS ORC TBLPROPERTIES('transactional'='true');
            CREATE TABLE rm_feed_orders(epoch STRING,seq BIGINT,row_no INT,row_count INT,image_json STRING) STORED AS ORC TBLPROPERTIES('transactional'='true');
            INSERT INTO rm_feed_orders VALUES('one',1,1,1,'["3","30"]');
            INSERT INTO rm_feed_head VALUES('orders','one',1)"""
            )

            def publish(epoch, seq):
                sql(f"UPDATE {db}.rm_feed_head SET epoch='{epoch}',last_seq={seq} WHERE table_name='orders'")

            if same_product is not None:
                return same_product(cid, version, url, db, sql, publish, env)
            record(
                "SOURCE", cid, version, exercise_source("HIVE", url, db, sql, publish, jar, None, env, timeout=240)
            )
            dest = dict(
                id="hive",
                product="HIVE",
                url=url,
                username="hive",
                password="",
                mappings={"sales": db + "copy"},
                metadataSchema=db + "meta",
                hive=dict(acknowledgeIndexOmission=True, queryTimeoutSeconds=300),
            )
            record("SINK", cid, version, exercise_sink(db, sql, jar, None, env, dest, timeout=360))
        except subprocess.CalledProcessError as e:
            print(e.stderr.replace(secret, "***")[-1200:])
            raise


def starrocks(jar, driver, x, record, *, same_product=None):
    secret = secrets.token_hex(14)
    env = os.environ | dict(POSTGRES_PASSWORD=secret, OUTBOX_PASSWORD=secret)
    with instance("starrocks/allin1-ubuntu:3.5.8", 9030, options=("--memory=6g",)) as (cid, p):

        def sql(statement, *, headers=False):
            return docker(
                "exec",
                "-i",
                cid,
                "mysql",
                "--protocol=TCP",
                "-h127.0.0.1",
                "-P9030",
                "-uroot",
                *([] if headers else ["-N"]),
                "--raw",
                "--batch",
                data=statement.rstrip("; \n") + ";\n",
            )

        try:

            def ready():
                lines = sql("SHOW BACKENDS", headers=True).splitlines()
                if len(lines) < 2:
                    return False
                alive = lines[0].split("\t").index("Alive")
                # Heartbeats can precede the first disk capacity report.
                capacity = lines[0].split("\t").index("TotalCapacity")
                return any(row[alive] == "true" and float(row[capacity].split()[0]) > 0
                           for row in (line.split("\t") for line in lines[1:]))

            wait(ready, 200)
            version = sql("SELECT current_version()")
            db = "rm" + secrets.token_hex(4)
            url = f"jdbc:mysql://127.0.0.1:{p}/{db}"
            sql(
                f"""CREATE DATABASE {db};
            CREATE USER '{db}'@'%' IDENTIFIED BY '{secret}';
            GRANT SELECT ON ALL TABLES IN DATABASE {db} TO USER '{db}'@'%';
            USE {db};
            CREATE TABLE orders(id BIGINT NOT NULL,n BIGINT NOT NULL) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num"="1");
            INSERT INTO orders VALUES(1,10),(2,20);
            CREATE TABLE rm_feed_head(table_name VARCHAR(45) NOT NULL,epoch VARCHAR(45),last_seq BIGINT) PRIMARY KEY(table_name) DISTRIBUTED BY HASH(table_name) BUCKETS 1 PROPERTIES("replication_num"="1");
            CREATE TABLE rm_feed_orders(epoch VARCHAR(45),seq BIGINT,row_no INT,row_count INT,image_json VARCHAR(2048)) DUPLICATE KEY(epoch,seq,row_no) DISTRIBUTED BY HASH(seq) BUCKETS 1 PROPERTIES("replication_num"="1");
            INSERT INTO rm_feed_orders VALUES('one',1,1,1,'["3","30"]');
            INSERT INTO rm_feed_head VALUES('orders','one',1)"""
            )

            def publish(epoch, seq):
                sql(f"INSERT INTO {db}.rm_feed_head VALUES('orders','{epoch}',{seq})")

            if same_product is not None:
                return same_product(cid, version, url, db, sql, publish, env)
            record("SOURCE", cid, version, exercise_source("STARROCKS", url, db, sql, publish, jar, driver, env))
            destination = dict(
                id="sr",
                product="STARROCKS",
                url=f"jdbc:mysql://127.0.0.1:{p}/?sslMode=DISABLED",
                username="root",
                password="",
                mappings={"sales": db + "copy"},
                metadataSchema=db + "meta",
            )
            record("SINK", cid, version, exercise_sink(db, sql, jar, driver, env, destination))
        except subprocess.CalledProcessError as e:
            print(e.stderr.replace(secret, "***")[-600:])
            raise


if __name__ == "__main__":
    jar, product, out, *extra = sys.argv[1:]
    main(Path(jar).resolve(), product, Path(out), *(Path(d).resolve() for d in extra))
