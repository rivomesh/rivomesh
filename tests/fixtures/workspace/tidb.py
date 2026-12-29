"""UniStore exercises SQL contracts only. Distributed TiKV acceptance is separate."""
import secrets
import subprocess
import sys
import time
from controller import controller
from grid_cluster import exercise_cluster
from grid_optin import access
from nosql import instance, docker
from tikv import distributed


def main(jar):
    native="--tikv" in sys.argv
    backend=distributed() if native else instance("pingcap/tidb:v8.5.4",4000,"--store=unistore","--path=/tmp/tidb")
    with backend as (cid,port):
        client=docker("run","--rm","-d","--network","container:"+cid,"--entrypoint","sleep","mysql:8.4","900")
        try:
            def sql(statement):
                return docker("exec","-i",client,"mysql","-BN","-uroot","-h127.0.0.1","-P4000",
                              data="USE grid; "+statement+";").splitlines()
            for _ in range(75):
                try:
                    docker("exec","-i",client,"mysql","-uroot","-h127.0.0.1","-P4000",data="CREATE DATABASE grid;")
                    break
                except subprocess.CalledProcessError:
                    time.sleep(1)
            else:
                raise TimeoutError("TiDB startup")
            if native:
                assert sql("SELECT count(*) FROM information_schema.cluster_info WHERE type='tikv'")==["3"]
                print("PASS three TiKV stores registered")
            password=secrets.token_hex(24)
            sql(f"CREATE USER 'fixture'@'%' IDENTIFIED BY '{password}'; GRANT SELECT ON *.* TO 'fixture'@'%';"
                "GRANT ALL PRIVILEGES ON grid.* TO 'fixture'@'%'; CREATE TABLE grid_rows(id BIGINT PRIMARY KEY,n BIGINT);"
                "INSERT INTO grid_rows VALUES(1,2),(2,3); CREATE TABLE empty_rows(id BIGINT PRIMARY KEY,n BIGINT);"
                "CREATE TABLE report(id BIGINT PRIMARY KEY,note VARCHAR(32)) DEFAULT CHARSET=utf8mb4;"
                "INSERT INTO report VALUES (1,'fixture')")
            print(sql("SELECT @@version"))
            try:
                sql("START TRANSACTION; SET @rivo_read_ts=@@tidb_current_ts; ROLLBACK;"
                    "START TRANSACTION READ ONLY AS OF TIMESTAMP TIDB_PARSE_TSO(@rivo_read_ts);"
                    "UPDATE report SET note='blocked'; ROLLBACK")
            except subprocess.CalledProcessError as failure:
                assert "read-only staleness transactions" in failure.stderr
            else:
                raise AssertionError("Snapshot allowed writes")
            print("PASS enforced read-only snapshot")
            login=dict(product="TIDB",endpoint=f"jdbc:mysql://127.0.0.1:{port}/grid?sslMode=PREFERRED",
                       username="fixture",credential=password)
            if "--browser" in sys.argv:
                from editor_browser import verify_grid
                return verify_grid(jar, sys.argv[sys.argv.index("--browser")+1], login)
            if "--outbox" in sys.argv:
                import outbox
                return outbox.verify(jar,login,sql)
            if "--cluster" in sys.argv:
                return exercise_cluster(jar,login,sql)
            sql("CREATE TABLE composite_key(a BIGINT,b BIGINT,PRIMARY KEY(a,b));"
                "CREATE TABLE by_hash(id BIGINT PRIMARY KEY,n BIGINT) PARTITION BY HASH(id) PARTITIONS 2;"
                "CREATE TABLE secondary_key(id BIGINT PRIMARY KEY,n BIGINT,KEY(n));"
                "CREATE TABLE parent_row(id BIGINT PRIMARY KEY,n BIGINT);"
                "CREATE TABLE child_row(id BIGINT PRIMARY KEY,n BIGINT,"
                "FOREIGN KEY(n) REFERENCES parent_row(id))")
            with controller(jar) as (request,_):
                def ddl_cycle():
                    sql("ALTER TABLE report ADD COLUMN discarded BIGINT; ALTER TABLE report DROP COLUMN discarded")
                access(request,login,sql,metadata_grant="SELECT",ddl_cycle=ddl_cycle,
                       unsupported=("composite_key","by_hash","secondary_key","parent_row","child_row"))
        finally:
            docker("rm","-f","-v",client)


if __name__=="__main__":
    main(sys.argv[1])
