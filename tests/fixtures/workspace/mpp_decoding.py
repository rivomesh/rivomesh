"""Probe only disposable two-primary clusters. Physical mirroring is not a CDC signal."""
import json
import secrets
import select
from pathlib import Path
import tempfile
import subprocess
import sys
from mpp_wal_check import validate
from mpp_fixture import MPP, cluster, docker


def probe(product):
    cloud = product == "CLOUDBERRY"
    with cluster(product, secrets.token_hex(16)) as (cid, _, version, image):
        def client(port=None):
            command = "psql -XqAt -v ON_ERROR_STOP=1 -d postgres"
            if port is not None:
                mode = "gp_role" if cloud else "gp_session_role"
                command = f"PGOPTIONS='-c {mode}=utility' {command} -p {int(port)}"
            args = (["bash", "-ec", "source /usr/cloudberry-db/cloudberry-env.sh; source ./gpdemo-env.sh; " + command]
                    if cloud else ["su", "-", "gpadmin", "-c", command])
            return ["exec", "-i", cid, *args]

        def sql(query, port=None):
            return docker(*client(port), data=query + ";\n")

        plugin = "test_decoding" if cloud else "rm_gp_probe"
        if not cloud:
            with tempfile.TemporaryDirectory() as work:
                base = Path(work)
                docker("cp", cid + ":/usr/local/gpdb/include", str(base))
                source = Path(__file__).resolve().parents[3]/"connectors/products/analytical/greenplum/native/rm_gp_probe.c"
                (base/"rm_gp_probe.c").write_bytes(source.read_bytes())
                docker("run","--rm","--platform","linux/amd64","--network=none","--pull=never",
                       "-v",f"{base}:/w","-w","/w","gcc:12","gcc","-Iinclude/postgresql/server",
                       "-Iinclude/postgresql/internal","-Iinclude","-fPIC","-shared",
                       "-o","rm_gp_probe.so","rm_gp_probe.c")
                docker("cp",str(base/"rm_gp_probe.so"),cid+":/usr/local/gpdb/lib/postgresql/")
        if cloud:
            try:
                docker("exec",cid,"bash","-ec","source /usr/cloudberry-db/cloudberry-env.sh; source ./gpdemo-env.sh; export USER=gpadmin; gpconfig -c wal_level -v logical --skipvalidation && gpstop -ar")
            except subprocess.CalledProcessError as e:
                print(e.stdout[-450:],e.stderr[-450:],file=sys.stderr)
                raise
        else:
            for setting in ("wal_level", "max_replication_slots"):
                try:
                    print(setting, sql("SHOW " + setting), file=sys.stderr)
                except subprocess.CalledProcessError as error:
                    print(error.stderr[:240], file=sys.stderr)
            try:
                subprocess.run(["docker","exec",cid,"su","-","gpadmin","-c","gpconfig -c wal_level -v logical --skipvalidation && gpconfig -c max_replication_slots -v 8 --skipvalidation && gpstop -ar"],check=True,timeout=150,text=True,capture_output=True)
            except subprocess.CalledProcessError as e:
                print(e.stdout[-450:],e.stderr[-450:],file=sys.stderr)
                raise
        primaries = sql("SELECT content,port FROM gp_segment_configuration WHERE role='p' AND content>=0 ORDER BY content")
        nodes = [("coordinator", None)] + [line.split("|") for line in primaries.splitlines()]
        if len(nodes) < 3 or version not in sql("SELECT version()"):
            raise ValueError("unexpected fixture")
        result = dict(product=product, version=version, image=image, nodes={})
        sql("CREATE TABLE rm_wal_orders(id integer PRIMARY KEY,n integer) DISTRIBUTED BY (id)")
        if cloud:
            sql("ALTER TABLE rm_wal_orders REPLICA IDENTITY FULL")
        sql("INSERT INTO rm_wal_orders VALUES(0,0)")
        topology = "SELECT content,dbid,port,role,status FROM gp_segment_configuration ORDER BY content,dbid"
        result["topology"] = sql(topology).splitlines()
        for name, port in nodes:
            state = result["nodes"][name] = {}
            for key, query in (
                ("connection", "SELECT 1"),
                ("settings", "SELECT name,setting,enumvals FROM pg_settings WHERE name IN ('wal_level','max_replication_slots') ORDER BY name"),
                ("interfaces", "SELECT proname FROM pg_proc WHERE proname IN ('pg_create_logical_replication_slot','pg_logical_slot_get_changes','pg_export_snapshot') ORDER BY proname"),
                ("slot", f"SELECT slot_name FROM pg_create_logical_replication_slot('rm_disposable_probe','{plugin}')")
            ):
                try:
                    state[key] = sql(query, port).splitlines()
                except subprocess.CalledProcessError as e:
                    if key == "connection":
                        raise
                    state[key] = {"error": e.stderr.strip()[:350]}
        # The disposable fixture owns the only writer. No DML between slot creation and snapshot.
        result["snapshot"] = sql("SELECT gp_segment_id,id,n FROM rm_wal_orders ORDER BY id").splitlines()
        def lsn(port):
            return sql("SELECT " + ("pg_current_wal_insert_lsn()" if cloud else "pg_current_xlog_insert_location()"), port)
        starts = {k: lsn(p) for k,p in nodes}
        sql("BEGIN; INSERT INTO rm_wal_orders VALUES(101,909); ROLLBACK")
        # Allocate a distributed XID first but commit it last. Never sort by XID.
        with subprocess.Popen(["docker", *client()], text=True, stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as writer:
            try:
                writer.stdin.write("BEGIN ISOLATION LEVEL READ COMMITTED; INSERT INTO rm_wal_orders VALUES(13,13);\n\\echo ready\n")
                writer.stdin.flush()
                if not select.select([writer.stdout], [], [], 20)[0] or writer.stdout.readline().strip() != "ready":
                    raise ValueError("First transaction did not reach the barrier")
                sql("BEGIN; INSERT INTO rm_wal_orders SELECT i,i FROM generate_series(1,12) i; COMMIT")
                _, errors = writer.communicate("UPDATE rm_wal_orders SET n=n+50; DELETE FROM rm_wal_orders WHERE id<6 OR id=13; COMMIT;\n", timeout=30)
                if writer.returncode:
                    raise ValueError(errors[:300])
            finally:
                if writer.poll() is None:
                    writer.kill()
        result["overlap"] = True
        result["expected"] = sql("SELECT id,n FROM rm_wal_orders ORDER BY id").splitlines()
        if result["topology"] != sql(topology).splitlines():
            raise ValueError("Topology changed during capture")
        for k,port in nodes:
            end = lsn(port)
            sql("CHECKPOINT", port)
            directory = sql("SHOW data_directory", port)
            dump = (f"pg_waldump -p {directory}/pg_wal" if cloud else f"pg_xlogdump -p {directory}/pg_xlog")
            command = dump + f" -s {starts[k]} -e {end} -r Transaction"
            args = (["bash", "-ec", "source /usr/cloudberry-db/cloudberry-env.sh; " + command]
                    if cloud else ["su", "-", "gpadmin", "-c", command])
            result["nodes"][k]["physical"] = dict(start=starts[k], end=end,
                records=docker("exec",cid,*args).splitlines())
        if cloud:
            result["distributed"] = sql("SELECT * FROM gp_distributed_log ORDER BY distributed_xid::text DESC LIMIT 60").splitlines()
        for name, port in nodes:
            state = result["nodes"][name]
            if state["slot"] == ["rm_disposable_probe"]:
                try:
                    peek = "SELECT * FROM pg_logical_slot_peek_changes('rm_disposable_probe',NULL,NULL)"
                    state["events"] = sql(peek,port).splitlines()
                    if sql(peek,port).splitlines() != state["events"]:
                        raise ValueError("non-repeatable slot read")
                except subprocess.CalledProcessError as e:
                    if name != "coordinator":
                        raise
                    state["events"] = {"error":e.stderr[:320]}
        result["localCommitPositions"] = validate(result)
        result["scope"] = "bounded two-primary 2PC WAL, isolated quiesced snapshot, int4 fixture only"
        from mpp_replay import recover
        ports = dict(nodes)

        def acknowledge(name):
            if name == "1" and sql(peek, ports["0"]):
                raise ValueError("First slot lost its acknowledgement")
            consume = peek.replace("_peek_changes", "_get_changes")
            if sql(consume, ports[name]).splitlines() != result["nodes"][name]["events"] or sql(peek, ports[name]):
                raise ValueError("Slot did not advance")

        result["recovery"] = recover(result, acknowledge)
        result["splitAckChecked"] = True
        for name, port in nodes:
            sql("SELECT pg_drop_replication_slot('rm_disposable_probe')", port)
        return result


if __name__ == "__main__":
    for product in sys.argv[1:] or MPP:
        print(json.dumps(probe(product)), flush=True)
