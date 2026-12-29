"""Tenant browser publication against disposable loopback Redis only."""
import os
from pathlib import Path
import subprocess
import sys
import time

here=Path(__file__).resolve().parent
sys.path.insert(0,str(here/"fixtures"/"workspace"))
from controller import controller
from nosql import docker, instance

with instance("redis:7.4.2-alpine",6379) as (cid,port), controller(sys.argv[1],browser=True) as (request,_):
    def cli(*args):
        return docker("exec",cid,"redis-cli",*args)
    cli("XADD","orders","*","seed","one")
    request("/api/connections",dict(id="events",name="events",product="REDIS_STREAMS",
            endpoint=f"redis://127.0.0.1:{port}/0",username="",roles={"SOURCE":{}}),status=201)
    request("/api/accounts/activate",dict(expectedRevision=request("/api/accounts")["revision"]))
    request.migrate()
    subprocess.run(["node",here/"ui"/"browser-stream-publish.mjs",sys.argv[2],request.url],check=True,
                   env=os.environ|{"FIXTURE_TOKEN":request.testAdmin},timeout=90)
    for _ in range(20):
        if cli("XLEN","orders")=="2":
            break
        time.sleep(.1)
    assert cli("XLEN","orders")=="2"
    assert cli("XREVRANGE","orders","+","-","COUNT","1").splitlines()[1:]==["message","browser-check"]
    print("PASS tenant browser stream publish and independent readback")
