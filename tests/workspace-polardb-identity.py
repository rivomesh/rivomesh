"""Negative live fixture. Ordinary MySQL must never count as PolarDB evidence."""
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time

sys.path.insert(0,str(Path(__file__).resolve().parent/"fixtures"/"workspace"))
from controller import controller
from nosql import instance, docker


def main(jar):
    config = dict(MYSQL_ROOT_PASSWORD=secrets.token_hex(24), MYSQL_DATABASE="grid",
                  MYSQL_USER="fixture", MYSQL_PASSWORD=secrets.token_hex(24))
    options = tuple(arg for key in config for arg in ("-e",key))
    with instance("mysql:8.4",3306,"--skip-log-bin",options=options,env=os.environ | config) as (cid,port):
        for _ in range(90):
            try:
                docker("exec",cid,"sh","-c",'MYSQL_PWD="$MYSQL_PASSWORD" mysql -h127.0.0.1 -ufixture grid -e "SELECT 1"')
                break
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            raise TimeoutError("MySQL")
        with controller(jar) as (request,_):
            saved = request("/api/connections",dict(id="polar",name="polar",product="POLARDB",
                            endpoint=f"jdbc:mysql://127.0.0.1:{port}/grid?sslMode=REQUIRED",
                            username="fixture",credential=config["MYSQL_PASSWORD"],
                            roles={"SOURCE":{},"SINK":{}}),status=201)
            for role in ("SOURCE","SINK"):
                error = request("/api/v1/connections/polar/sql",
                                dict(role=role, revision=saved["revision"], database="grid",
                                     sql="SELECT 1", limit=10),status=409)
                assert error["code"] == "CONNECTION_PROFILE_MISMATCH", error.get("code")
            print("PASS ordinary MySQL rejected before fixture DDL")


if __name__ == "__main__":
    main(sys.argv[1])
