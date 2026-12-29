"""WS-12 isolated driver semantics, using only the random loopback endpoint of our Docker container."""
import os
from urllib.parse import urlencode
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
from controller import controller
from grid_http import exercise, empty_grid
from nosql import instance, docker


def pressure(request, api, revision, sql):
    from concurrent.futures import ThreadPoolExecutor
    def readers():
        return int(sql("SELECT COUNT(*) FROM information_schema.processlist WHERE user='fixture'")[0])
    def query(token):
        return request(api+"/sql",dict(revision=revision,role="SOURCE",database="grid",executionId=token,
                       sql="SELECT SLEEP(8)",limit=1),status=422)
    baseline=readers()
    before=sql("SELECT id,n FROM grid_rows ORDER BY id")
    tokens=[secrets.token_hex(12) for _ in range(2)]
    with ThreadPoolExecutor(2) as pool:
        jobs=[pool.submit(query,t) for t in tokens]
        for _ in range(30):
            peak=readers()
            if peak>=baseline+2: break
            if any(job.done() for job in jobs): break
            time.sleep(.1)
        for job in jobs:
            if job.done(): raise AssertionError(job.result().get("code"))
        assert peak==baseline+2,peak
        started=time.monotonic()
        for _ in range(8):
            result=request(api+"/sql",dict(revision=revision,role="SOURCE",database="grid",
                           sql="SELECT 1",limit=1),status=409)
            assert result["code"]=="SQL_WORKSPACE_BUSY",result["code"]
        elapsed=time.monotonic()-started
        assert sql("SELECT id,n FROM grid_rows ORDER BY id")==before
        for t in tokens:
            assert request(api+"/sql/cancel",dict(executionId=t))["requested"]
        for job in jobs:
            assert job.result(timeout=4)["code"]=="SQL_WORKSPACE_CANCELLED"
    assert readers()==baseline
    print(f"PASS SQL readers {baseline}/{peak}/{readers()}, rejected 8 in {elapsed:.3f}s, cancelled both")


def main(jar):
    env = os.environ | {"MYSQL_ROOT_PASSWORD": secrets.token_hex(24), "MYSQL_DATABASE": "grid",
                        "MYSQL_USER": "fixture", "MYSQL_PASSWORD": secrets.token_hex(24)}
    options = tuple(option for key in ("MYSQL_ROOT_PASSWORD", "MYSQL_DATABASE", "MYSQL_USER", "MYSQL_PASSWORD")
                    for option in ("-e", key))
    with instance("mysql:8.4", 3306, "--skip-log-bin", options=options, env=env) as (cid, port), tempfile.TemporaryDirectory() as out:
        for _ in range(90):
            try:
                docker("exec", cid, "sh", "-c",
                       'MYSQL_PWD="$MYSQL_PASSWORD" mysql -h127.0.0.1 -ufixture grid -e "SELECT 1"')
                break
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            raise RuntimeError("MySQL fixture unavailable")
        subprocess.run(["javac","--release","21","-proc:none","-cp",jar,"-d",out,
                        Path(__file__).with_name("MysqlRowsProbe.java")], check=True)
        subprocess.run(["java","-cp",out+os.pathsep+jar,"io.github.rivomesh.MysqlRowsProbe",port],
                       env=os.environ | {"MYSQL_PASSWORD":env["MYSQL_PASSWORD"]},check=True,timeout=45)

        def sql(statement):
            return docker("exec","-i",cid,"sh","-c",'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql --default-character-set=utf8mb4 -N -B -uroot grid',
                          data=statement+";").splitlines()
        sql("CREATE TABLE grid_rows(id bigint PRIMARY KEY,n bigint) ENGINE=InnoDB; INSERT INTO grid_rows VALUES(1,2),(2,3)")
        if "--browser" in sys.argv:
            from editor_browser import verify_grid
            return verify_grid(jar, sys.argv[sys.argv.index("--browser")+1], dict(product="MYSQL", endpoint=f"jdbc:mysql://127.0.0.1:{port}/grid?sslMode=PREFERRED", username="fixture", credential=env["MYSQL_PASSWORD"]))
        with controller(jar) as (request,viewer):
            saved=request("/api/connections",dict(id="grid",name="grid",product="MYSQL",
                    endpoint=f"jdbc:mysql://127.0.0.1:{port}/grid?sslMode=PREFERRED",
                    username="fixture",credential=env["MYSQL_PASSWORD"],roles={"SOURCE":{"database":"grid"},"SINK":{}}),status=201)
            api="/api/v1/connections/grid"
            pressure(request,api,saved["revision"],sql)
            page=request(api+"/sql",dict(revision=saved["revision"],role="SOURCE",database="grid",
                             sql="SELECT id,n FROM grid.grid_rows",limit=10))
            assert "references" in page["results"][0] and not page["results"][0]["origin"].get("identity")
            sql("CREATE TABLE orders(id BIGINT PRIMARY KEY,note VARCHAR(60)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;"
                "INSERT INTO orders VALUES(1,'snapshot'),(2,NULL)")
            scope=dict(revision=saved["revision"],role="SOURCE",database="grid")
            def load():
                return request(api+"/sql",scope|dict(sql="SELECT * FROM `grid`.`orders`",limit=10))["results"][0]
            def preview(result):
                assert "references" in result, (result.get("origin",{}).get("denial"),list(result))
                refs=result["references"]
                keys={row[0]:ref for row,ref in zip(result["rows"],refs["rows"])}
                changes=[dict(action="UPDATE",row=keys["1"],fields=[dict(ordinal=1,value="改动")]),
                         dict(action="DELETE",row=keys["2"],fields=[]),
                         dict(action="INSERT",temporaryId="new-1",fields=[dict(ordinal=0,value="3"),dict(ordinal=1,value="é")])]
                return request(api+"/sql/preview",scope|dict(result=refs["result"],changes=changes))
            def submit(plan):
                return request(api+"/sql/submit?"+urlencode(scope),dict(planId=plan["planId"],version=plan["version"],
                               action="DIRECT",reason="isolated text grid"))["state"]
            assert not preview(load())["availableActions"]
            sql("GRANT PROCESS ON *.* TO 'fixture'@'%'")
            for name,definition in {
                "unique_only":"id BIGINT NOT NULL UNIQUE,n BIGINT",
                "composite":"id BIGINT,n BIGINT,PRIMARY KEY(id,n)",
                "generated_id":"id BIGINT AUTO_INCREMENT PRIMARY KEY,n BIGINT",
                "derived":"id BIGINT PRIMARY KEY,n BIGINT GENERATED ALWAYS AS (id+1) STORED",
                "binary_data":"id BIGINT PRIMARY KEY,n VARBINARY(16)",
                "timed":"id BIGINT PRIMARY KEY,n TIMESTAMP(6)",
                "priced":"id BIGINT PRIMARY KEY,n DECIMAL(30,12)",
            }.items():
                sql(f"CREATE TABLE {name}({definition}) ENGINE=InnoDB")
                result=request(api+"/sql",scope|dict(sql=f"SELECT * FROM grid.{name}",limit=10))["results"][0]
                assert not result.get("references"),name
            sql("CREATE TRIGGER change_orders BEFORE UPDATE ON orders FOR EACH ROW SET NEW.note='changed'")
            assert not load().get("references")
            sql("DROP TRIGGER change_orders")
            print("PASS MySQL HTTP grid rejects ambiguous keys, generated fields, triggers and lossy types")
            plan=preview(load())
            assert "DIRECT" in plan["availableActions"]
            sql("UPDATE orders SET note='SNAPSHOT' WHERE id=1")
            assert submit(plan)=="ROLLED_BACK"
            assert sql("SELECT count(*) FROM orders")==["2"]
            assert submit(preview(load()))=="COMMITTED"
            assert sql("SELECT note FROM orders ORDER BY id")==["改动","é"]
            print("PASS MySQL VARCHAR draft-only preview, case-sensitive conflicts and mixed saves")
            sql("CREATE TABLE empty_rows(id BIGINT PRIMARY KEY,n BIGINT) ENGINE=InnoDB")
            empty_grid(request,api,saved["revision"],"grid","grid.empty_rows")
            exercise(request,api,saved["revision"],"grid","grid",sql)
            print("PASS isolated MySQL saved-account HTTP grid and rollback")

            from grid_http import review_and_read_only
            password=secrets.token_hex(24)
            sql(f"CREATE USER reader IDENTIFIED BY '{password}'; GRANT SELECT ON grid.* TO reader")
            review_and_read_only(request,api,saved["revision"],"grid","grid.empty_rows",dict(
                product="MYSQL",endpoint=f"jdbc:mysql://127.0.0.1:{port}/grid?sslMode=PREFERRED",
                username="reader",credential=password))

        from grid_cluster import exercise_cluster
        sql("DELETE FROM grid_rows; INSERT INTO grid_rows VALUES(1,2),(2,3)")
        exercise_cluster(jar,dict(product="MYSQL",endpoint=f"jdbc:mysql://127.0.0.1:{port}/grid?sslMode=PREFERRED",
                         username="fixture",credential=env["MYSQL_PASSWORD"]),sql,schema_faults=[
            ("CREATE UNIQUE INDEX extra_key ON grid_rows(n)", "DROP INDEX extra_key ON grid_rows"),
            ("CREATE TRIGGER adjust BEFORE INSERT ON grid_rows FOR EACH ROW SET NEW.n=99","DROP TRIGGER adjust")
        ])


if __name__ == "__main__":
    main(sys.argv[1])
