"""Self-contained GBase 8a FREE VC1 qualification, without external connections."""
import hashlib, json, os, re, secrets, subprocess, sys
from pathlib import Path
from analytical_replay import exercise_source, exercise_sink, MARKERS
from release import sha
from sink_live import instance, docker
from task_live import wait

IMAGE = "strongduanmu/gbase8a-nolicense:9.5.3.28.12-aarch64"
VERSION = "9.5.3.28.12509af275af"
SCOPE = "GBase 8a FREE single vc1, PostgreSQL 17.12 peer, persistent local journal"


def evidence(role, image, version, driver, checks):
    if (
        version != VERSION
        or role not in MARKERS
        or checks != MARKERS[role]
        or not re.fullmatch("sha256:[a-f0-9]{64}", image)
        or not re.fullmatch("[a-f0-9]{64}", driver)
    ):
        raise ValueError("invalid GBase recovery evidence")
    return dict(
        script="gbase8a_live.py",
        task="WS-90",
        variant=[role],
        scope=SCOPE,
        image=image,
        version=version,
        driverSha256=driver,
        assertions=checks,
        result="PASS",
        outputSha256=hashlib.sha256(("\n".join(checks) + "\n").encode()).hexdigest(),
    )


def main(jar, driver, out, roles, *, same_product=None):
    if not __debug__ or not roles or not set(roles) <= MARKERS.keys():
        raise ValueError("require assertions and valid roles")
    digest, driver_hash = sha(jar), sha(driver)
    name = "rm8a" + secrets.token_hex(5)
    secret = secrets.token_hex(16)
    env = os.environ | dict(POSTGRES_PASSWORD=secret, OUTBOX_PASSWORD=secret)
    # The FREE image stores the data-node address in a binary map. Keep it inside
    # this container's own network namespace, independent of the default bridge.
    launch = "ip addr add 172.17.0.5/32 dev lo; exec /usr/local/bin/gbase8a-entrypoint.sh start"
    with instance(
        IMAGE,
        5258,
        "-ec",
        launch,
        options=(
            "--hostname",
            name,
            "--memory=1792m",
            "--cpus=1",
            "--cap-add=NET_ADMIN",
            "--shm-size=512m",
            "--entrypoint",
            "bash",
            "-e",
            "GBASE_IP=172.17.0.5",
            "-e",
            "GBASE_EXTERNAL_PORT_GATE=false",
        ),
    ) as (cid, port):
        image = docker("inspect", "-f", "{{.Image}}", cid)

        def sql(query):
            result = subprocess.run(
                [
                    "docker",
                    "exec",
                    "-i",
                    "--user",
                    "gbase",
                    cid,
                    "bash",
                    "-c",
                    "source ~/.gbase_profile && exec timeout 12 gccli -uroot -N -B --raw",
                ],
                input="USE VC vc1;\n" + query.rstrip("; \n") + ";\n",
                capture_output=True,
                text=True,
                timeout=20,
                check=True,
            )
            if "ERROR " in result.stderr:
                raise subprocess.CalledProcessError(1, "gccli", stderr=result.stderr.replace(secret, "***"))
            return result.stdout.strip()

        def ready():
            if docker("inspect", "-f", "{{.State.Running}}", cid) != "true":
                raise RuntimeError("8a startup failed")
            rows = sql("SELECT VERSION(); SELECT COUNT(*) FROM gbase.nodedatamap").splitlines()
            return len(rows) == 2 and rows[0] == VERSION and int(rows[1]) > 0

        wait(ready, 240)
        version = sql("SELECT VERSION()")
        print(version)
        db = "rm" + secrets.token_hex(4)
        url = f"jdbc:gbase://127.0.0.1:{port}/{db}?vcName=vc1&useSSL=false&characterEncoding=UTF-8"
        sql(
            f"""CREATE DATABASE {db};
        CREATE USER '{db}'@'%' IDENTIFIED BY '{secret}';
        GRANT ALL ON *.* TO '{db}'@'%';"""
        )
        for role in roles:
            path = out / f"gb8a-{role.lower()}.json"
            if path.exists():
                raise FileExistsError(path)
            if role == "SOURCE":
                sql(
                    f"""USE {db};
                CREATE TABLE orders(id BIGINT NOT NULL,n BIGINT NOT NULL) DISTRIBUTED BY ('id');
                INSERT INTO orders VALUES(1,10),(2,20);
                CREATE TABLE rm_feed_head(table_name VARCHAR(45) NOT NULL,epoch VARCHAR(45),last_seq BIGINT) DISTRIBUTED BY ('table_name');
                CREATE TABLE rm_feed_orders(epoch VARCHAR(45),seq BIGINT,row_no INT,row_count INT,image_json VARCHAR(2048)) DISTRIBUTED BY ('seq');
                INSERT INTO rm_feed_orders VALUES('one',1,1,1,'["3","30"]');
                INSERT INTO rm_feed_head VALUES('orders','one',1)"""
                )

                def publish(epoch, seq):
                    sql(f"UPDATE {db}.rm_feed_head SET epoch='{epoch}',last_seq={seq} WHERE table_name='orders'")

                if same_product is not None:
                    return same_product(cid, version, url, db, sql, publish, env)
                checks = exercise_source("GBASE_8A", url, db, sql, publish, jar, driver, env)
            else:
                destination = dict(
                    id="gb",
                    product="GBASE_8A",
                    url=url,
                    username=db,
                    password="${OUTBOX_PASSWORD}",
                    mappings={"sales": db + "copy"},
                    metadataSchema=db + "meta",
                )
                checks = exercise_sink(db, sql, jar, driver, env, destination)
            case = evidence(role, image, version, driver_hash, checks)
            if digest != sha(jar) or driver_hash != sha(driver):
                raise ValueError("artifacts changed")
            with path.open("x") as output:
                json.dump(
                    dict(formatVersion=3, artifactSha256=digest, releaseQualified=False, cases=[case]),
                    output,
                    indent=2,
                )
            print(role, checks)


if __name__ == "__main__":
    try:
        main(*(Path(arg).resolve() for arg in sys.argv[1:4]), sys.argv[4:] or list(MARKERS))
    except subprocess.CalledProcessError as exc:
        if exc.cmd == "gccli":
            print(exc.stderr[:300])
        raise
