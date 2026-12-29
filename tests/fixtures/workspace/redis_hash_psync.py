"""Run DB 3 hash PSYNC on a disposable primary with an attached replica."""
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
from nosql import instance, docker

image = "redis:7.4.2-alpine"
env = dict(os.environ, POSTGRES_PASSWORD=secrets.token_hex(16))
with tempfile.TemporaryDirectory() as classes, tempfile.TemporaryDirectory() as state:
    subprocess.run(["javac","-proc:none","--release","21","-cp",sys.argv[1],"-d",classes,
                    Path(__file__).with_name("RedisPsyncPipeline.java"), Path(__file__).with_name("RedisPsyncProbe.java")], check=True)
    with instance("postgres:17.12",5432,options=("-e","POSTGRES_PASSWORD"),env=env) as (pg,pgport), \
         instance(image,6379,"redis-server","--repl-diskless-sync","no",
                  "--hash-max-listpack-entries","0") as (master,port):
        replica = docker("run","-d","--pull=never","--rm","--network","container:"+master,image,
                         "redis-server","--port","6380","--replicaof","127.0.0.1","6379")
        try:
            for _ in range(90):
                time.sleep(.5)
                try:
                    docker("exec",pg,"pg_isready","-U","postgres","-h","127.0.0.1")
                    if "master_link_status:up" in docker("exec",replica,"redis-cli","-p","6380","info","replication"):
                        break
                except subprocess.CalledProcessError:
                    continue
            else:
                raise RuntimeError("replica not ready")
            subprocess.run(["java","-cp",classes+os.pathsep+sys.argv[1],"io.github.rivomesh.RedisPsyncPipeline",
                            port,pgport,state,"hash"],env=env,check=True,timeout=100)
            subprocess.run(["java","-cp",classes+os.pathsep+sys.argv[1],"io.github.rivomesh.cdc.RedisPsyncProbe",
                            port,state,"hash"],check=True,timeout=80)
        finally:
            docker("rm","-f","-v",replica)
