"""Run admission through the packaged config loader. Does not open remote endpoints."""
import json
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile

tests = Path(__file__).resolve().parents[2]
rel = runpy.run_path(str(tests/"relational-provider-v1.py"))
ana = runpy.run_path(str(tests/"analytical-product-v1.py"))
with tempfile.TemporaryDirectory() as temp:
    folder = Path(temp)
    probe = folder/"AnalyticalProductWire.java"
    probe.write_text(ana["PROBE"])
    files = list(ana["fixtures"](folder))
    hbase = json.loads((folder/"GREENPLUM-source.json").read_text())
    hbase["source"] = dict(type="HBASE", clusterId="test", topology="SINGLE", jdbc=dict(url="http://fixture:8080"))
    maria = dict(rel["configurations"]())["mariadb-snapshot"]
    tidb = dict(rel["configurations"]())["tidb-snapshot"]
    for config, choices in [(tidb,["TICDC_OPEN_V1","TRANSACTIONAL_OUTBOX"]), (maria,["TRANSACTION_LOG","TRANSACTIONAL_OUTBOX"]), (hbase,["APPEND_FEED","WAL_REPLICATION"])]:
        paths = []
        for i, route in enumerate([None,*choices,"UNDECLARED",choices[0]]):
            config["targets"][0]["syncMode"] = "SNAPSHOT_ONLY" if i==4 else "SNAPSHOT_AND_INCREMENTAL"
            if route:
                config["source"]["captureRouteId"] = route
            path = folder/f"route-{i}.json"
            path.write_text(json.dumps(config))
            paths.append(path)
        result = subprocess.check_output(["java","-cp",sys.argv[1],str(probe),*paths],text=True)
        rows = [json.loads(line) for line in result.splitlines()[1:]]
        assert all(isinstance(x,dict) for x in rows[:3]),rows
        assert len({x["fingerprint"] for x in rows[:3]})==3,rows
        assert rows[3:]==["CAPTURE_ROUTE_UNDECLARED","CAPTURE_ROUTE_REQUIRES_CHANGES"],rows
        print("PASS",config["source"]["type"],"AUTO, pinned fingerprints, unknown route and snapshot-only rejection")

from controller import controller
with controller(sys.argv[1]) as (request,_):
    rows=request("/api/capabilities")
    for product, expected in [("KINGBASE",{"TRANSACTIONAL_OUTBOX","KINGBASE_DECODERBUFS_V1"}),
                              ("GBASE_8C",{"TRANSACTIONAL_OUTBOX","GBASE8C_MPPDB_V1"}),
                              ("REDIS",{"APPEND_FEED","REDIS_PSYNC_V1"}),
                              ("APACHE_AGE",{"APPEND_FEED","AGE_PGOUTPUT_V1"}),
                              ("TIDB",{"TICDC_OPEN_V1","TRANSACTIONAL_OUTBOX"}),
                              ("MARIADB",{"TRANSACTION_LOG","TRANSACTIONAL_OUTBOX"}),
                              ("HBASE",{"WAL_REPLICATION","APPEND_FEED"})]:
        row,=[x for x in rows if x["id"]==product and x["role"]=="SOURCE"]
        actual=set(row.get("selectableCaptureRoutes",[]))
        assert actual==expected,(product,actual)
        assert actual<={r["routeId"] for r in row["replicationProfiles"]}
        print("PASS",product,"selectable capture API")
