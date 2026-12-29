"""Test shipped product hints and disposable tenant sessions in Chrome."""
from pathlib import Path
import os
import secrets
import subprocess
import sys
from controller import controller
from nosql import instance

browser = Path(__file__).resolve().parents[2]/"ui"/"browser-editor-profiles.mjs"


def verify(request, chrome, fn, marker, arguments, *, estimate=True):
    products = {item["id"]:item for item in request("/api/connection-products")}
    for product in """H2_DATABASE KINGBASE GBASE_8C OSCAR DM GBASE_8S IBM_DB2 ORACLE SAP_HANA
                       GREENPLUM CLOUDBERRY CLICKHOUSE DORIS STARROCKS HIVE GBASE_8A""".split():
        hints = products[product]["sqlCompletion"]
        assert hints["version"] == 1 and hints["keywords"] and hints["functions"], product
    print("PASS 16 packaged SQL completion profiles",flush=True)
    request('/api/accounts/activate', dict(expectedRevision=request('/api/accounts')['revision']))
    request.migrate()
    subprocess.run(['node',str(browser),chrome,request.url,fn,marker,arguments, "estimate" if estimate else "export-only"],check=True,timeout=85,
                   env=os.environ | {'FIXTURE_TOKEN':request.testAdmin})


def verify_grid(jar, chrome, login, driver=None):
    with controller(jar, driver, browser=True) as (request, _):
        request("/api/connections", dict(id="grid", name="grid", roles={"SINK":{}}, **login), status=201)
        verify(request, chrome, "SELECT", "74259", "74259", estimate=False)


if __name__ == "__main__":
    jar,chrome=sys.argv[1:]
    password=secrets.token_hex(20)
    with instance("clickhouse/clickhouse-server:25.3-alpine",8123,options=("-e","CLICKHOUSE_PASSWORD"),
                  env=os.environ|dict(CLICKHOUSE_PASSWORD=password)) as (_,port), controller(jar,browser=True) as (request,_):
        request("/api/connections",dict(id="ch",name="ClickHouse",product="CLICKHOUSE",
                endpoint=f"http://127.0.0.1:{port}",username="default",credential=password,roles={"SINK":{}}),status=201)
        verify(request,chrome,"toStartOfDay","2024-05-06","toDateTime('2024-05-06 12:00:00')")
