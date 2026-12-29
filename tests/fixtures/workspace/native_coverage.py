"""Describe development evidence without promoting probes to product qualification."""
from pathlib import Path
import hashlib
import json
import re
import sys

# A successful probe supports only the observations in its own scope.
ROUTES = [
    ("TIDB","ticdc_lab.py","source and JDBC mirror","failover"),
    ("OCEANBASE","oceanbase_cdc.py","SDK tenant and row replay","multi-tenant isolation and native task"),
    ("IBM_DB2","log_boundaries.py","simulation","vendor capture"),
    ("REDIS","redis_psync_source.py","source to PostgreSQL","failover"),
    ("APACHE_AGE","age_logical.py","source and protocol","failover"),
    ("KINGBASE","vendor_logical.py","source to PostgreSQL","failover"),
    ("GBASE_8C","vendor_logical.py","source to PostgreSQL","failover"),
    ("GBASE_8S","gbase8s_cdc.py","committed rows and LSN replay","retention gap and task integration"),
    ("DM","dm_log_probe.py","archive SQL evidence","transaction boundaries"),
    ("OSCAR","oscar_matrix.py","catalog","subscription"),
    ("SAP_HANA","hana_matrix.py","catalog and outbox","supported log export"),
    ("CLICKHOUSE","clickhouse_mutation.py","negative control","row change feed"),
    ("DORIS",None,None,"version and retention"),
    ("STARROCKS",None,None,"shard recovery"),
    ("HIVE",None,None,"transaction log"),
    ("GBASE_8A","gbase8a_log.py","coordinator settings","row feed and shard recovery"),
]

def coverage(report):
    result={}
    for product,script,scope,gap in ROUTES:
        if report.get("formatVersion")==3:
            if product=="DM": gap="general redo decoding and retired baseline recovery"
            if product=="IBM_DB2": script,scope="test_db2_native_log.py","synthetic LRI validation"
        variant={"GBASE_8S":["--records"],"KINGBASE":["kingbase"],"GBASE_8C":["gbase8c"],"OSCAR":["--log-catalog"]}.get(product,[])
        cases=[c for c in report["cases"] if c["script"]==script and c["variant"]==variant and c["scope"]==scope]
        if len(cases)>1:
            raise ValueError("duplicate evidence for "+product)
        evidence=cases[0]["result"] if cases else "MISSING"
        result[product]=dict(scope=scope,probe=evidence,nextCheck=gap)
    return result

def validated(report,jar):
    with Path(jar).open("rb") as stream:
        if report.get("artifactChanged") or report["artifactSha256"]!=hashlib.file_digest(stream,"sha256").hexdigest():
            raise ValueError("artifact mismatch")
    if report.get("releaseQualified") is not False:
        raise ValueError("development evidence only")
    if report.get("formatVersion",1) not in (1,2,3):
        raise ValueError("unsupported evidence format")
    if report.get("formatVersion") in (2,3):
        for case in report["cases"]:
            if case["result"] not in ("PASS","FAIL","SKIPPED"):
                raise ValueError("invalid case result")
            if case["result"]!="PASS":
                continue
            if not re.fullmatch("[0-9a-f]{64}",case.get("outputSha256","")) or not case.get("assertions"):
                raise ValueError("missing run evidence")
            markers={
                ("oceanbase_cdc.py","SDK tenant and row replay"):{"PASS OceanBase SDK tenant and row replay","PASS OceanBase commit SCN before and after images"},
                ("gbase8s_cdc.py","committed rows and LSN replay"):{"PASS GBase 8s rollback excluded during replay","PASS GBase 8s JDBC reconnect and LSN replay","PASS GBase 8s invalid LSN rejection","PASS GBase 8s committed row images"},
                ("test_db2_native_log.py","synthetic LRI validation"):{"OK"},
            }.get((case["script"],case["scope"]),set())
            if report["formatVersion"]==3:
                markers.update({
                    ("oceanbase_cdc.py","SDK tenant and row replay"):{"PASS OceanBase receiver tenant rejection and mirror"},
                    ("gbase8s_cdc.py","committed rows and LSN replay"):{"PASS GBase v66 receiver restart and mirror"},
                    ("test_db2_native_log.py","synthetic LRI validation"):{"PASS simulated Db2 LRI rollback delete chain gap and mirror"},
                    ("db2_native_log.py","SDK synthetic frame"):{"PASS Db2 SDK layout","PASS Db2 SDK synthetic LRI ranges",
                        "PASS simulated Db2 LRI rollback delete chain gap and mirror"},
                    ("dm_log_probe.py","archive SQL evidence"):{"PASS DM8 archived log row operations","PASS DM8 XID rollback, commit SCN resume and isolated target readback"}
                }.get((case["script"],case["scope"]),set()))
            if not markers.issubset(case["assertions"]):
                raise ValueError("missing scope assertions")
    rows=coverage(report)
    if report.get("coverage",rows)!=rows:
        raise ValueError("coverage does not match cases")
    return rows

def complete(report,rows):
    """The development gate requires a successful, unambiguous run of each defined check."""
    required={("oceanbase_cdc.py","vendor log replay"),("psync_recovery.py","protocol"),("capture_selection.py","admission"),
              ("log_boundaries.py","simulation")}
    if report.get("formatVersion") in (2,3):
        required.add(("test_db2_native_log.py","synthetic LRI validation"))
    if report.get("formatVersion")==3:
        required.add(("db2_native_log.py","SDK synthetic frame"))
    seen=set()
    for case in report["cases"]:
        pair=(case["script"],case["scope"])
        identity=(*pair,tuple(case["variant"]))
        if identity in seen or case["result"]!="PASS":
            return False
        seen.add(identity)
        expected=["--layout-only"] if pair==("db2_native_log.py","SDK synthetic frame") else []
        if case["variant"]==expected:
            required.discard(pair)
    return not required and all(not row["scope"] or row["probe"]=="PASS" for row in rows.values())


if __name__=="__main__":
    data=json.loads(Path(sys.argv[2]).read_text())
    rows=validated(data,sys.argv[1])
    for name,r in rows.items():
        print(name,r["scope"] or "-",r["probe"],r["nextCheck"],sep=" | ")
    sys.exit(0 if complete(data,rows) else 1)
