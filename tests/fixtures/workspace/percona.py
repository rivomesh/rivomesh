"""Isolated Percona Server, using the packaged driver and random loopback port."""
import os
import secrets
import subprocess
import sys
import time
from controller import controller
from grid_cluster import exercise_cluster
from grid_optin import access
from nosql import instance, docker


def main(jar, *, simulate_polar=False):
    settings = dict(MYSQL_ROOT_PASSWORD=secrets.token_hex(24), MYSQL_DATABASE="grid",
                    MYSQL_USER="fixture", MYSQL_PASSWORD=secrets.token_hex(24))
    options = tuple(arg for key in settings for arg in ("-e", key))
    image = "mysql:8.0" if simulate_polar else "percona/percona-server:8.4"
    with instance(image,3306,options=options,env=os.environ | settings) as (cid,port):
        def sql(statement):
            return docker("exec","-i",cid,"sh","-c",'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -N -B -uroot grid',
                          data=statement+";").splitlines()
        for _ in range(120):
            try:
                docker("exec",cid,"sh","-c",'MYSQL_PWD="$MYSQL_PASSWORD" mysql -h127.0.0.1 -ufixture grid -e "SELECT 1"')
                break
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            raise TimeoutError("Percona startup")
        print(sql("SELECT @@version,@@version_comment"))
        sql("GRANT PROCESS ON *.* TO 'fixture'@'%'; CREATE TABLE grid_rows(id BIGINT PRIMARY KEY,n BIGINT) ENGINE=InnoDB;"
            "INSERT INTO grid_rows VALUES(1,2),(2,3); CREATE TABLE empty_rows LIKE grid_rows;"
            "CREATE TABLE report(id BIGINT PRIMARY KEY,note VARCHAR(32)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;"
            "INSERT INTO report VALUES (1,'fixture')")
        if simulate_polar:
            sql("GRANT SELECT ON performance_schema.global_variables TO 'fixture'@'%'")
        login=dict(product="POLARDB" if simulate_polar else "PERCONA_SERVER",endpoint=f"jdbc:mysql://127.0.0.1:{port}/grid?sslMode=PREFERRED",
                   username="fixture",credential=settings["MYSQL_PASSWORD"])
        if "--browser" in sys.argv:
            from editor_browser import verify_grid
            return verify_grid(jar, sys.argv[sys.argv.index("--browser")+1], login)
        if "--cluster" in sys.argv:
            return exercise_cluster(jar,login,sql)
        with controller(jar) as (request,_):
            access(request,login,sql,rotate=lambda password: sql(
                f"ALTER USER 'fixture'@'%' IDENTIFIED BY '{password}'"))


if __name__=="__main__":
    main(sys.argv[1])
