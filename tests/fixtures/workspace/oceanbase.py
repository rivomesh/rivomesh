"""OceanBase CE 4.4.2.1. Run only against the disposable user tenant created here."""
from contextlib import contextmanager
import os, re
import secrets
import subprocess
import sys
import time
import tempfile

from controller import controller
from grid_optin import access
from grid_cluster import exercise_cluster
from nosql import docker


def verify(jar, port, password, sql):
    login = dict(product="OCEANBASE", endpoint=f"jdbc:mysql://127.0.0.1:{port}/grid?sslMode=DISABLED",
                 username="fixture@test", credential=password)
    if "--browser" in sys.argv:
        from editor_browser import verify_grid
        return verify_grid(jar, sys.argv[sys.argv.index("--browser")+1], login)
    if "--outbox" in sys.argv:
        import outbox
        return outbox.verify(jar,login,sql)
    with controller(jar) as (request, _):
        access(request, login, None, read_only=True)
    # Only this disposable tenant receives database-level metadata grants.
    sql("GRANT SELECT ON *.* TO fixture; GRANT TRIGGER ON grid.* TO fixture;"
        "CREATE TABLE grid.grid_rows(id BIGINT PRIMARY KEY,n BIGINT);"
        "CREATE TABLE grid.empty_rows LIKE grid.grid_rows;"
        "INSERT INTO grid.grid_rows VALUES(1,2),(2,3);"
        "CREATE TABLE grid.secondary_key(id BIGINT PRIMARY KEY,n BIGINT,KEY(n));"
        "CREATE TABLE grid.composite_key(id BIGINT,n BIGINT,PRIMARY KEY(id,n))")

    def rows(statement):
        return sql("USE grid; " + statement).splitlines()

    if "--cluster" in sys.argv:
        return exercise_cluster(jar, login, rows)
    with controller(jar) as (request, _):
        access(request, login, rows, metadata_grant="SELECT", unsupported=("secondary_key","composite_key"))


@contextmanager
def isolated_tenant(cdc_dir=None,sdk=None,*,local_image_id=None):
    env = dict(OB_SYS_PASSWORD="Rt9@" + secrets.token_hex(14),
               OB_TENANT_PASSWORD="Rt8@" + secrets.token_hex(14),
               MODE="mini", OB_MEMORY_LIMIT="6G", OB_SYSTEM_MEMORY="1G",
               OB_TENANT_MEMORY_SIZE="3G", OB_TENANT_MIN_CPU="1",
               OB_DATAFILE_SIZE="1G", OB_LOG_DISK_SIZE="4G", OB_TENANT_LOG_DISK_SIZE="2G")
    args = [part for name in env for part in ("-e", name)]
    if cdc_dir:
        args.extend(["-v",f"{cdc_dir}:/probe:ro"])
    if sdk:
        args.extend(["-v",f"{sdk}:/sdk:ro"])
    image = "oceanbase/oceanbase-ce@sha256:eaa2c3b3513fa21e4a658f197c1deb93c9d6b6eb742cfa5ef0f085f82b9cec54"
    if local_image_id is not None:
        if not re.fullmatch("sha256:[a-f0-9]{64}",local_image_id):
            raise ValueError("Expected pinned local image ID")
        image=local_image_id
    store = None
    if os.getenv("OB_TEMP_STORE") == "1":
        store = tempfile.TemporaryDirectory()
        args.extend(["-v",store.name+":/root/ob"])
    cid = docker("run", "--pull=never", "-d", "--memory=9500m" if cdc_dir else "--memory=7680m", "-p", "127.0.0.1::2881",
                 *args, image, env=os.environ | env)
    try:
        def sql(statement):
            return docker("exec", "-i", cid, "bash", "-c",
                          'MYSQL_PWD="$OB_TENANT_PASSWORD" obclient -h127.0.0.1 -P2881 -uroot@test -s -N',
                          data=statement + ";")
        deadline = time.monotonic() + 900
        while time.monotonic() < deadline:
            if docker("inspect","--format","{{.State.Running}}",cid)!="true":
                raise RuntimeError("OceanBase fixture exited during startup")
            try:
                if sql("SELECT effective_tenant_id()>1 AND @@ob_compatibility_mode='MYSQL'") == "1":
                    break
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                pass
            time.sleep(5)
        else:
            raise TimeoutError("OceanBase test tenant")
        password = "Rt7@" + secrets.token_hex(14)
        sql("CREATE DATABASE grid; CREATE TABLE grid.report(id BIGINT PRIMARY KEY,note VARCHAR(32)) "
            "DEFAULT CHARSET=utf8mb4; INSERT INTO grid.report VALUES (1,'fixture');"
            f"CREATE USER fixture IDENTIFIED BY '{password}'; GRANT SELECT,INSERT,UPDATE,DELETE ON grid.* TO fixture")
        try:
            sql("SET SESSION TRANSACTION READ ONLY; START TRANSACTION READ ONLY; INSERT INTO grid.report VALUES(2,'x')")
        except subprocess.CalledProcessError as error:
            if "1792" not in error.stderr:
                raise
        else:
            raise AssertionError("Read-only transaction allowed writes")
        yield cid,sql,password,env['OB_TENANT_PASSWORD']
    finally:
        docker("rm", "-fv", cid)
        if store:
            store.cleanup()


def main(jar, cdc_dir=None, probe=None, sdk=None):
    with isolated_tenant(cdc_dir,sdk) as (cid,sql,password,_):
        if probe:
            return probe(cid,sql)
        verify(jar, docker("port", cid, "2881").split(":")[-1], password, sql)


if __name__ == "__main__":
    main(sys.argv[1])
