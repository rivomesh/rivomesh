"""Exercise a PSYNC source only against a disposable standalone Redis with a private state directory."""
from nosql import instance
from pathlib import Path
import tempfile
import subprocess
import sys
import os

with tempfile.TemporaryDirectory() as d, tempfile.TemporaryDirectory() as state:
    subprocess.run(["javac","-proc:none","--release","21","-cp",sys.argv[1],"-d",d,
                    Path(__file__).with_name("RedisPsyncProbe.java")],check=True)
    with instance("redis:7.4.2-alpine",6379,"redis-server","--repl-diskless-sync","no",
                  "--repl-backlog-size","64kb") as (cid,port):
        subprocess.run(["java","-cp",d+os.pathsep+sys.argv[1],"io.github.rivomesh.cdc.RedisPsyncProbe",
                        str(port),state],check=True,timeout=65)

import secrets
import time
from nosql import docker
with tempfile.TemporaryDirectory() as d, tempfile.TemporaryDirectory() as state:
    subprocess.run(["javac","-proc:none","--release","21","-cp",sys.argv[1],"-d",d,
                    Path(__file__).with_name("RedisPsyncPipeline.java")],check=True)
    env=dict(os.environ,POSTGRES_PASSWORD=secrets.token_hex(16))
    with instance("postgres:17.12",5432,options=("-e","POSTGRES_PASSWORD"),env=env) as (pg,pgport), \
            instance("redis:7.4.2-alpine",6379,"redis-server","--repl-diskless-sync","no") as (_,port):
        for _ in range(60):
            try:
                docker("exec",pg,"pg_isready","-U","postgres","-h","127.0.0.1")
                break
            except subprocess.CalledProcessError:
                time.sleep(1)
        subprocess.run(["java","-cp",d+os.pathsep+sys.argv[1],"io.github.rivomesh.RedisPsyncPipeline",
                        str(port),str(pgport),state],env=env,check=True,timeout=100)
