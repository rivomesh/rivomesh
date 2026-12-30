"""Run through relational_roundtrip.py with an isolated HXE and local ngdbc driver."""
import argparse
import io
import json
import os
from pathlib import Path
import secrets
import subprocess
import tarfile
import time

from nosql import docker
from controller import controller


def verify(jar, driver, cid, password):
    port = int(docker("port", cid, "39041").split(":")[-1])
    endpoint = f"jdbc:sap://127.0.0.1:{port}"
    with controller(jar, driver) as (request, _):
        saved = request("/api/connections", dict(id="grid", name="grid", product="SAP_HANA",
                        endpoint=endpoint, username="SYSTEM", credential=password, roles={"SQL": {}}), status=201)

        def execute(sql):
            return request("/api/v1/connections/grid/sql", dict(role="SQL", revision=saved["revision"],
                           sql=sql, limit=10))["results"][0]

        assert execute("SELECT DATABASE_NAME FROM SYS.M_DATABASE")["rows"] == [["HXE"]]
        # Catalog visibility alone cannot prove a recoverable external change feed.
        catalog=execute("SELECT VIEW_NAME FROM SYS.VIEWS WHERE SCHEMA_NAME='SYS' AND VIEW_NAME IN "
                        "('M_LOG_SEGMENTS','M_LOG_BUFFERS','M_REMOTE_SUBSCRIPTIONS',"
                        "'M_SERVICE_REPLICATION','M_SYSTEM_REPLICATION','M_TRANSACTIONS') ORDER BY VIEW_NAME")
        print("HXE monitoring views", [row[0] for row in catalog["rows"]], flush=True)
        for storage in ("ROW", "COLUMN"):
            table = "RM_GRID_" + secrets.token_hex(6).upper()
            execute(f"CREATE {storage} TABLE {table}(id BIGINT PRIMARY KEY, n DECIMAL(20,2))")
            try:
                execute(f"INSERT INTO {table} VALUES(1,1.00)")
                execute(f"INSERT INTO {table} VALUES(2,9007199254740993.23)")
                result = execute(f"SELECT id,n FROM {table} ORDER BY id LIMIT 1 OFFSET 1")
                assert result["rows"] == [["2", "9007199254740993.23"]]
                execute(f"UPDATE {table} SET n=3.25 WHERE id=1")
                execute(f"DELETE FROM {table} WHERE id=2")
                assert execute(f"SELECT id,n FROM {table}")["rows"] == [["1", "3.25"]]
            finally:
                execute(f"DROP TABLE {table}")
            print("PASS HXE", storage, "SQL CRUD and decimal pagination")
    for probe in ("OutboxProbe.java", "JdbcDeliveryProbe.java"):
        subprocess.run(["java", "-cp", os.pathsep.join([str(jar), str(driver)]),
                        str(Path(__file__).with_name(probe)), "SAP_HANA", endpoint, "SYSTEM"],
                       env=os.environ | {"OUTBOX_PASSWORD": password}, timeout=300, check=True)


def start_registered_tenant(cid):
    # On Rosetta the daemon may stop processing reload signals after starting diserver.
    # Only start the tenant registered by this image when its process is absent.
    docker("exec", "-d", cid, "bash", "-lc", """
        cd "$SAP_RETRIEVAL_PATH" || exit 1
        grep -Fq '[indexserver.HXE]' daemon.ini || exit 1
        grep -A12 -F '[indexserver.HXE]' daemon.ini | grep -Fxq 'instanceids = 40' || exit 1
        grep -A12 -F '[indexserver.HXE]' daemon.ini | grep -Fxq 'environment = DBNAME=HXE,DBID=3' || exit 1
        command -v pgrep >/dev/null || exit 1
        pgrep -x hdbindexserver >/dev/null && exit 0
        export DBNAME=HXE DBID=3
        exec hdbindexserver -port 39040 >trace/rm-hxe.out 2>&1
    """)


def run(jar, driver, rosetta, probe=verify, *, ram_log=False, paired=False):
    password = secrets.token_hex(13) + "Az4"
    data = json.dumps({"master_password": password}).encode()
    tar = io.BytesIO()
    with tarfile.open(fileobj=tar, mode="w") as archive:
        entry = tarfile.TarInfo("hxepw.json")
        entry.mode, entry.uid, entry.gid, entry.size = 0o600, 12000, 79, len(data)
        archive.addfile(entry, io.BytesIO(data))
    cid = docker("create", "--pull=never", "--platform", "linux/amd64", "--hostname", "hxehost",
                 *(["--tmpfs", "/hana/mounts/log:uid=12000,gid=79,mode=0750,size=3g"] if ram_log else []),
                 "--memory", "10g", "--cpus", "6", "--shm-size", "2g", "-p", "127.0.0.1::39041",
                 *(["-p", "127.0.0.1::39044"] if paired else []),
                 "--ulimit", "nofile=1048576:1048576", "--sysctl", "kernel.shmmax=1073741824",
                 "--sysctl", "kernel.shmmni=32768", "--sysctl", "kernel.shmall=8388608",
                 "--sysctl", "net.ipv4.ip_local_port_range=40000 60999", "saplabs/hanaexpress:latest",
                 "--passwords-url", "file:///tmp/hxepw.json", "--agree-to-sap-license")
    try:
        subprocess.run(["docker", "cp", "-a", "-", cid + ":/tmp"], input=tar.getvalue(), check=True)
        docker("start", cid)
        if ram_log:
            # Isolated Express only. Default 1 GiB tenant segments exhaust the bounded tmpfs.
            docker("exec", cid, "sh", "-ec",
                   "mkdir -p /hana/mounts/system/config; set -C; "
                   "printf '[persistence]\nlog_segment_size_mb=64\n' > /hana/mounts/system/config/global.ini")
        tenant_wait = 0
        for _ in range(420):
            if docker("inspect", "-f", "{{.State.Running}}", cid) != "true":
                raise RuntimeError("HXE stopped before tenant initialization")
            log = docker("logs", "--tail", "100", cid)
            if rosetta and "Creating tenant database" in log:
                tenant_wait += 1
                if tenant_wait == 20:
                    start_registered_tenant(cid)
            if "Startup finished" in log:
                return probe(jar, driver, cid, password)
            time.sleep(3)
        raise TimeoutError("HXE tenant did not finish startup")
    finally:
        docker("rm", "-fv", cid)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar")
    parser.add_argument("driver")
    parser.add_argument("--agree-to-sap-license", action="store_true", required=True)
    parser.add_argument("--rosetta", action="store_true", help="Start a stalled registered HXE indexserver on Docker Desktop")
    args = parser.parse_args()
    run(args.jar, args.driver, args.rosetta)
