"""Disposable Redis, MongoDB and browser test. Never use an existing connection."""
from pathlib import Path
import json
import os
import secrets
import subprocess
import sys
import time

from controller import controller
from nosql import instance, docker


def main(jar, chrome):
    env = os.environ | {"MONGO_INITDB_ROOT_USERNAME":"fixture", "MONGO_INITDB_ROOT_PASSWORD":secrets.token_hex(24)}
    with instance("redis:7.4.2-alpine", 6379) as (cid, port), controller(jar,browser=True) as (request, _), instance(
            "mongo:8.0", 27017, options=("-e", "MONGO_INITDB_ROOT_USERNAME", "-e", "MONGO_INITDB_ROOT_PASSWORD"),
            env=env) as (mongo, mp):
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
        password=secrets.token_hex(24)
        docker("exec","-i",mongo,"sh","-c",shell,data="""
db.visible.insertMany([{n:NumberLong("9223372036854775807"), category:"demo", other:"omitted"}, {category:"other"}])
db.privateData.insertOne({n:0})
db.createRole({role:'reader',privileges:[{resource:{db:'grid',collection:'visible'},actions:['find','listIndexes']}],roles:[]})
db.createUser({user:'reader',pwd:'%s',roles:['reader']})
""" % password)
        docs=request("/api/connections",dict(id="docs",name="docs",product="MONGODB",username="reader",
            credential=password,endpoint=f"mongodb://127.0.0.1:{mp}/grid?directConnection=true",roles={"SOURCE":{}}),status=201)
        docker("exec",cid,"redis-cli","CONFIG","SET","slowlog-log-slower-than","0")
        docker("exec", cid, "redis-cli", "SET", "fixture:1", "first-db")
        docker("exec", cid, "redis-cli", "-n", "2", "SET", "fixture:1", "second-db")
        docker("exec", cid, "redis-cli", "XADD", "events", "*", "name", "stream-test")
        docker("exec", cid, "redis-cli", "HSET", "lookup", "field", "member-value")
        row = request("/api/connections", dict(id="cache", name="cache", product="REDIS",
                      endpoint=f"redis://127.0.0.1:{port}/0", username="", roles={"SOURCE": {}}), status=201)
        reader = secrets.token_hex(24)

        def accounts(path, payload, method="POST", status=200):
            revision = request("/api/accounts")["revision"]
            request("/api/accounts" + path, payload | dict(expectedRevision=revision), method=method, status=status)

        accounts("/activate", {})
        accounts("", dict(id="cache-reader", role="MEMBER", enabled=True, token=reader), status=201)
        accounts("/cache-reader/grants", dict(grants=[dict(permission="WORKSPACE_READ", scope="SELECTED",
                 resourceIds=["cache","docs"])]), method="PUT")
        entries=request("/api/query-connections",actor=reader)["connections"]
        assert {item["id"] for item in entries}=={"cache","docs"}
        version=next(x for x in entries if x["id"]=="docs")["nativeRead"]["version"]
        script = Path(__file__).resolve().parents[2] / "ui" / "browser-native-live.mjs"
        subprocess.run(["node", script, chrome, request.url], check=True, timeout=100,
                       env=os.environ | {"FIXTURE_TOKEN": reader})
        editor = secrets.token_hex(24)
        accounts("", dict(id="cache-editor", role="MEMBER", enabled=True, token=editor), status=201)
        accounts("/cache-editor/grants", dict(grants=[
            dict(permission=permission, scope="SELECTED", resourceIds=["cache"])
            for permission in ("WORKSPACE_READ", "WORKSPACE_WRITE_DIRECT")]), method="PUT")
        def redis(*cmd):
            return docker("exec", cid, "redis-cli", *cmd)

        redis("RPUSH","items","old")
        redis("SADD","users","b")
        redis("ZADD","rank","1","a")
        redis("EXPIRE","lookup","300")
        expiry = redis("PEXPIRETIME","lookup")
        subprocess.run(["node", script, chrome, request.url], check=True, timeout=100,
                       env=os.environ | {"FIXTURE_TOKEN": editor, "FIXTURE_MEMBERS":"1"})
        for key in ("items","rank"):
            assert 0 < int(redis("TTL",key)) <= 600
        assert redis("GET","created-browser") == "created"
        assert redis("HGET","lookup","field") == "new"
        assert redis("PEXPIRETIME","lookup") == expiry
        assert redis("LINDEX","items","0") == "new"
        assert redis("SISMEMBER","users","a") == "1"
        assert redis("ZSCORE","rank","a") == "2"
        print("PASS four collection edits, physical readback and preserved hash expiry")
        applicant,reviewer=secrets.token_hex(24),secrets.token_hex(24)
        for user,token,permission in [('requester',applicant,'SUBMIT'),('reviewer',reviewer,'APPROVE')]:
            accounts("",dict(id=user,role="MEMBER",enabled=True,token=token),status=201)
            accounts('/'+user+'/grants',dict(grants=[dict(permission='WORKSPACE_WRITE_'+permission,
                     scope='SELECTED',resourceIds=['cache'])]),method='PUT')
        for decision,token in [('SUBMIT',applicant),('APPROVE',reviewer),('EXECUTE',applicant)]:
            subprocess.run(["node",script,chrome,request.url],check=True,timeout=100,
                           env=os.environ|{"FIXTURE_TOKEN":token,"FIXTURE_DECISION":decision})
            for key in ('items','rank'):
                ttl=int(redis('TTL',key))
                assert ttl==-1 if decision=='EXECUTE' else ttl>0
        print("PASS Redis batch approval did not write until applicant execution")
        for op in (dict(operation="indexes"),dict(operation="groupSample",field="category")):
            request("/api/connections/docs/query/native",
                    dict(revision=docs["revision"],accessVersion=version,
                         query=json.dumps(op | dict(collection="visible"))),reader)
        print("PASS MongoDB indexes and grouping follow connection read access")


if __name__ == "__main__":
    main(*sys.argv[1:])
