"""Run the packaged workspace and isolated conditional changes against disposable loopback-only Docker services."""
import contextlib
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time


def docker(*args, env=None, data=None, timeout=40):
    return subprocess.run(["docker", *args], env=env, input=data, text=True, capture_output=True,
                          check=True, timeout=timeout).stdout.strip()


@contextlib.contextmanager
def instance(image, port, *command, options=(), env=None):
    cid = docker("run", "-d", "--pull=never", "--rm", "--memory=768m", "-p", f"127.0.0.1::{port}",
                 *options, image, *command, env=env)
    try:
        yield cid, docker("port", cid, str(port)).split(":")[-1]
    finally:
        docker("rm", "-f", "-v", cid)


def main(jar):
    secret, editor = secrets.token_hex(24), secrets.token_hex(24)
    env = os.environ | {"MONGO_INITDB_ROOT_USERNAME": "fixture", "MONGO_INITDB_ROOT_PASSWORD": secrets.token_hex(24)}
    with instance("redis:7.4.2-alpine", 6379) as (redis, rp), instance(
            "mongo:8.0", 27017, options=("-e", "MONGO_INITDB_ROOT_USERNAME", "-e", "MONGO_INITDB_ROOT_PASSWORD"),
            env=env) as (mongo, mp), tempfile.TemporaryDirectory() as home:
        shell = ('exec mongosh --quiet -u fixture -p "$MONGO_INITDB_ROOT_PASSWORD" '
                 '--authenticationDatabase admin grid --file /dev/stdin')
        for _ in range(60):
            try:
                if docker("exec", "-i", mongo, "sh", "-c", shell,
                          data="print(db.adminCommand({getCmdLineOpts:1}).argv.includes('--auth'))") == "true":
                    break
            except subprocess.CalledProcessError:
                pass
            time.sleep(1)
        else:
            raise RuntimeError("MongoDB fixture unavailable")
        docker("exec", "-i", mongo, "sh", "-c", shell, data="""
db.visible.insertMany([{_id:1,n:NumberLong("9223372036854775807"),other:"hidden"},
    {_id:2,n:NumberLong("42"),other:"x".repeat(10000)}])
db.privateData.insertOne({_id:1})
db.createRole({role:'reader',privileges:[{resource:{db:'grid',collection:'visible'},actions:['find','listIndexes']}],roles:[]})
db.createUser({user:'reader',pwd:'%s',roles:['reader']})
db.editable.insertMany([{_id:1,version:NumberLong("1"),value:"old"}, {_id:2,version:[NumberLong("1")],value:"old"}])
db.createRole({role:'edit',privileges:[{resource:{db:'grid',collection:'editable'},actions:['find','update']}],roles:[]})
db.createUser({user:'editor',pwd:'%s',roles:['edit']})
""" % (secret,editor))
        docker("exec", redis, "redis-cli", "EVAL",
               "for i=1,128 do redis.call('SET','fixture:'..i,'row','EX',300) end return 128", "0")
        subprocess.run(["javac","--release","21","-proc:none","-cp",jar,"-d",home,
                        Path(__file__).with_name("ConditionalRowsProbe.java")],check=True)
        subprocess.run(["java","-cp",os.pathsep.join([home,jar]),"io.github.rivomesh.cdc.ConditionalRowsProbe",rp,mp],
                       env=os.environ | {"GRID_EDITOR":editor},timeout=60,check=True)
        probe = Path(__file__).with_name("NoSqlProbe.java")
        subprocess.run(["javac", "--release", "21", "-cp", jar, "-d", home, probe], check=True)
        subprocess.run(["java", "-cp", os.pathsep.join([home, jar]), "NoSqlProbe", rp, mp],
                       env=os.environ | {"GRID_SECRET": secret}, timeout=60, check=True)


if __name__ == "__main__":
    main(sys.argv[1])
