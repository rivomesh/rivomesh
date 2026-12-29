"""Greenplum 6 and Cloudberry 2.2 isolated SQL workspace. Only uses fresh loopback containers."""
import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent/"fixtures"/"workspace"))
from controller import controller
import cancel_live
from nosql import docker
from mpp_fixture import cluster
from workspace_batch import digest, RECOVERY_MARKER


def verify(jar, port, product, password):
    with controller(jar) as (request,_):
        row = request("/api/connections",dict(id="mpp",name="mpp",product=product,
                      endpoint=f"jdbc:postgresql://127.0.0.1:{port}/postgres",username="gpadmin",
                      credential=password,roles={"SOURCE":{},"SINK":{}}),status=201)

        def sql(statement, status=200):
            result = request("/api/v1/connections/mpp/sql", dict(revision=row["revision"],role="SINK",
                             database="postgres",limit=10,sql=statement),status=status)
            return result["results"][0].get("rows",[]) if status == 200 else result["code"]

        version = sql("SELECT version()")[0][0]
        assert LABELS[product] in version
        if cancel_live.selected(product):
            return cancel_live.exercise(request,product,row['revision'],'mpp')
        sql("CREATE TABLE orders(id int PRIMARY KEY, balance decimal(20,2)) DISTRIBUTED BY (id)")
        sql("INSERT INTO orders SELECT i,1.50 FROM generate_series(1,64) AS g(i)")
        segments = sql("SELECT gp_segment_id,count(*) FROM orders GROUP BY gp_segment_id")
        assert len(segments)>=2 and sum(int(row[1]) for row in segments)==64
        assert sql("SELECT id FROM orders ORDER BY id LIMIT 1 OFFSET 63")==[["64"]]
        sql("UPDATE orders SET balance=9007199254740993.23 WHERE id=1")
        assert sql("SELECT balance FROM orders WHERE id=1")==[["9007199254740993.23"]]
        origin = sql("SELECT gp_segment_id FROM orders WHERE id=1")[0][0]
        sql("INSERT INTO orders SELECT i,0 FROM generate_series(1001,1064) AS g(i)")
        destination, segment = sql(f"SELECT id,gp_segment_id FROM orders WHERE id>1000 AND gp_segment_id<>{int(origin)} LIMIT 1")[0]
        sql("DELETE FROM orders WHERE id>1000")
        sql(f"UPDATE orders SET id={int(destination)} WHERE id=1")
        assert sql("SELECT id,gp_segment_id FROM orders WHERE id=1 OR id>1000")==[[destination,segment]]
        # At least one row fails. The statement must leave all participating segments unchanged.
        sql("UPDATE orders SET balance=100/(id-32)",422)
        assert sql("SELECT count(*) FROM orders WHERE balance=1.50")==[["63"]]
        sql("DELETE FROM orders WHERE id>1000 AND balance=1.50")
        assert sql("SELECT balance FROM orders WHERE id>1000")==[["9007199254740993.23"]]
        sql("DELETE FROM orders WHERE id>1000")
        assert sql("SELECT count(*) FROM orders")==[["63"]]
        sql("CREATE TABLE history(id int, n int) WITH (appendonly=true,orientation=column) DISTRIBUTED BY (id) "
            "PARTITION BY RANGE (id) (START (1) END (101) EVERY (50))")
        sql("INSERT INTO history VALUES(1,4),(51,5)")
        assert sql("SELECT count(DISTINCT tableoid) FROM history")==[["2"]]
        sql("UPDATE history SET n=n+1 WHERE id>=1")
        assert sql("SELECT id,n FROM history ORDER BY id")==[["1","5"],["51","6"]]
        sql("DELETE FROM history WHERE id=51")
        assert sql("SELECT id,n FROM history")==[["1","5"]]
        from grid_http import exercise,review_and_read_only
        sql("CREATE TABLE public.grid_rows(id INTEGER PRIMARY KEY,n INTEGER NOT NULL) DISTRIBUTED BY (id)")
        sql("INSERT INTO public.grid_rows VALUES (1,1),(2,2)")
        api="/api/v1/connections/mpp"
        exercise(request,api,row["revision"],"postgres","public",lambda statement:[r[0] for r in sql(statement)])
        sql("DELETE FROM public.grid_rows")
        review_and_read_only(request,api,row["revision"],"postgres","public.grid_rows",None)
        return len(segments)


LABELS = {'GREENPLUM': 'Greenplum Database 6.25.3', 'CLOUDBERRY': 'Apache Cloudberry 2.2.0-incubating'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar",type=Path)
    parser.add_argument("output",type=Path,nargs="?")
    parser.add_argument("--replication",action="store_true")
    parser.add_argument("--outbox",action="store_true")
    parser.add_argument("--browser",type=Path)
    parser.add_argument("--product",choices=LABELS,default="GREENPLUM")
    args = parser.parse_args()
    product=args.product
    password=secrets.token_hex(24)
    if not args.output and not args.browser and not cancel_live.selected(product):
        parser.error("output required")
    if not __debug__ or (args.output and args.output.exists()):
        parser.error("Use assertions and a new output path")
    artifact = digest(args.jar)
    with cluster(product,password) as (cid,port,release,image):
        if args.replication:
            import mpp_recovery
            return mpp_recovery.run(args.jar,product,release+" "+image,cid,port,password,args.output)
        if cancel_live.selected(product):
            return verify(args.jar,port,product,password)
        if args.browser:
            from editor_browser import verify_grid
            return verify_grid(args.jar,args.browser,dict(product=product,
                endpoint=f"jdbc:postgresql://127.0.0.1:{port}/postgres",username="gpadmin",
                credential=password))
        visibility=Path(__file__).parent/'recovery/DistributedSnapshot.java'
        result=subprocess.check_output(['java','-cp',str(args.jar),str(visibility),str(port)],env=os.environ|dict(FIXTURE_PASSWORD=password),text=True,timeout=90)
        if not result.startswith('PASS distributed repeatable read'):
            raise ValueError('missing distributed snapshot checks')
        print(result.strip(),flush=True)
        os.environ['RM_GRID_RECOVERY']='1'
        segments = verify(args.jar,port,product,password)
        conflict=Path(__file__).parent/"fixtures/workspace/JdbcConflictProbe.java"
        subprocess.run(["java","-cp",str(args.jar),str(conflict),product,str(port)],
                       env=os.environ|dict(FIXTURE_PASSWORD=password),check=True,timeout=90)
        if args.outbox:
            create="psql -v ON_ERROR_STOP=1 -d postgres -c 'CREATE SCHEMA business'"
            if cloud:
                docker("exec",cid,"bash","-ec","source /usr/cloudberry-db/cloudberry-env.sh; source ./gpdemo-env.sh; "+create)
            else:
                docker("exec",cid,"su","-","gpadmin","-c",create)
            probe=Path(__file__).parent/"fixtures/workspace/OutboxProbe.java"
            output=subprocess.check_output(["java","-cp",str(args.jar),str(probe),product,
                            f"jdbc:postgresql://127.0.0.1:{port}/postgres","gpadmin"],
                           env=os.environ|dict(OUTBOX_PASSWORD=password),text=True,timeout=100)
            marker=f"PASS {product} snapshot, ordered insert/update/delete, resume and gap"
            if marker not in output.splitlines():
                raise ValueError("Missing outbox checks")
            print(marker,flush=True)
    assert digest(args.jar)==artifact
    evidence = dict(product=product,version=release+" "+image,artifact=artifact,
                    topology=f"single host, {segments} segments",actions=["query","preview","submit","approve","direct","readback","recovery"],
                    assertions=[RECOVERY_MARKER,result.strip()],visibility_sha256=digest(visibility),
                    conflict_sha256=digest(conflict), fixture=Path(__file__).name,script_sha256=digest(Path(__file__)))
    if args.outbox:
        evidence["assertions"].append(marker)
        evidence["outbox_sha256"]=digest(probe)
    args.output.write_text(json.dumps(evidence,indent=2)+"\n")
    print("PASS",product,"distributed key update, precision, statement rollback and conditional delete")


if __name__ == "__main__":
    main()
