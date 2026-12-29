"""Run the packaged JDBC driver against a new loopback-only MariaDB container."""
import os
import secrets
import subprocess
import sys
import time
from pathlib import Path
from nosql import instance, docker
from controller import controller
from grid_optin import access


def main(jar):
    settings = dict(MARIADB_ROOT_PASSWORD=secrets.token_hex(24), MARIADB_DATABASE='grid',
                    MARIADB_USER='fixture', MARIADB_PASSWORD=secrets.token_hex(24))
    options = tuple(arg for key in settings for arg in ('-e', key))
    env = os.environ | settings
    with instance('mariadb:11.4',3306, options=options,env=env) as (cid,port):
        for _ in range(60):
            try:
                docker('exec',cid,'healthcheck.sh','--connect','--innodb_initialized')
                break
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            raise TimeoutError('MariaDB startup')
        subprocess.run(['java','-cp',jar,Path(__file__).with_name('MariaDbSemantics.java'),port],
                       env=os.environ | {'MARIADB_PASSWORD':settings['MARIADB_PASSWORD']},check=True,timeout=60)

        docker("exec","-i",cid,"sh","-c",'MYSQL_PWD="$MARIADB_PASSWORD" mariadb -ufixture grid',
               data="CREATE TABLE report(id BIGINT PRIMARY KEY,note VARCHAR(32)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4; INSERT INTO report VALUES (1,'fixture');")
        def sql(statement):
            return docker("exec","-i",cid,"sh","-c",'MYSQL_PWD="$MARIADB_ROOT_PASSWORD" mariadb -N -B -uroot grid',
                          data=statement+";").splitlines()
        sql("GRANT PROCESS ON *.* TO 'fixture'@'%'; CREATE TABLE grid_rows(id BIGINT PRIMARY KEY,n BIGINT) ENGINE=InnoDB;"
            "INSERT INTO grid_rows VALUES(1,2),(2,3); CREATE TABLE empty_rows LIKE grid_rows")
        login=dict(product="MARIADB",endpoint=f"jdbc:mysql://127.0.0.1:{port}/grid?sslMode=PREFERRED",
                   username="fixture",credential=settings["MARIADB_PASSWORD"])
        if "--browser" in sys.argv:
            from editor_browser import verify_grid
            return verify_grid(jar, sys.argv[sys.argv.index("--browser")+1], login)
        if "--outbox" in sys.argv:
            import outbox
            return outbox.verify(jar,login,sql)
        if "--cluster" in sys.argv:
            from grid_cluster import exercise_cluster
            return exercise_cluster(jar,login,sql)
        with controller(jar) as (request,_):
            access(request,login,sql)


if __name__=='__main__':
    main(sys.argv[1])
