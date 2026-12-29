"""Run independent WS-67..75 development checks and retain evidence by scope."""
import argparse
import os
from native_coverage import coverage
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile

here=Path(__file__).resolve().parent
root=here.parents[2]
parser=argparse.ArgumentParser(description=__doc__)
parser.add_argument("jar",type=Path)
parser.add_argument("report",type=Path)
parser.add_argument("--scripts",nargs="+",help="Run a subset and retain SKIPPED for all other checks")
parser.add_argument("--scope",action="append",help="Restrict execution to the named evidence scope")
parser.add_argument("--live",action="store_true",help="Include isolated preloaded Docker images")
parser.add_argument("--gbase8a",action="store_true",help="Also inspect the isolated 8a coordinator on a compatible Docker network")
parser.add_argument("--hana-driver",type=Path)
parser.add_argument("--agree-to-sap-license",action="store_true")
parser.add_argument("--rosetta",action="store_true")
parser.add_argument("--accept-db2-license",action="store_true",help="Run only the isolated Db2 SDK layout check")
args=parser.parse_args()
if bool(args.hana_driver)!=args.agree_to_sap_license:
    parser.error("HXE requires both --hana-driver and --agree-to-sap-license")
jar=args.jar.resolve()
with jar.open("rb") as f:
    digest=hashlib.file_digest(f,"sha256").hexdigest()
report={"formatVersion":3,"artifactSha256":digest,"cases":[],"releaseQualified":False}
cases=[
    ("WS-68/70/73","simulation","log_boundaries.py",[jar],("PASS simulated unsigned log chain","PASS simulated shard restart","SIMULATED oceanbase","SIMULATED db2","PASS packaged replay oceanbase","PASS packaged replay db2")),
    ("WS-70","synthetic LRI validation","test_db2_native_log.py",[],("OK","PASS simulated Db2 LRI rollback delete chain gap and mirror")),
    ("WS-74","admission","capture_selection.py",[jar],tuple(f"PASS {name} selectable capture API" for name in ("REDIS","TIDB","HBASE","MARIADB","APACHE_AGE","KINGBASE","GBASE_8C"))),
    ("WS-67","source and JDBC mirror","ticdc_lab.py",[jar],"TICDC_RESUME_GAP_MIRROR_VERIFIED"),
    ("WS-69","source to PostgreSQL","redis_psync_source.py",[jar],("PASS Redis PSYNC to PostgreSQL","PASS Redis PSYNC baseline, offline update, restart, atomic delete/insert, backlog and missing image")),
    ("WS-86","hash DB 3 replica","redis_hash_psync.py",[jar],("PASS Redis hash PSYNC DB 3 replica","PASS Hash identity backlog replay")),
    ("WS-69","protocol","psync_recovery.py",[],"PASS Redis RDB"),
    ("WS-71","source and protocol","age_logical.py",[jar],("PASS AGE slot","PASS AGE rejected foreign binding and excluded rollback","PASS AGE Java","PASS AGE pgoutput to PostgreSQL")),
    ("WS-71","source to PostgreSQL","vendor_logical.py",["kingbase","--pipeline",jar],("PASS kingbase","PASS KINGBASE task","PASS KINGBASE replaced source rejected")),
    ("WS-71","source to PostgreSQL","vendor_logical.py",["gbase8c","--pipeline",jar],("PASS gbase8c","PASS GBASE_8C task","PASS GBASE_8C replaced source rejected")),
    ("WS-68","vendor log replay","oceanbase_cdc.py",[],"PASS OceanBase cross-partition log replay"),
    ("WS-72","committed rows and LSN replay","gbase8s_cdc.py",["--records"],("PASS GBase v66 receiver restart and mirror","PASS GBase 8s committed row images","PASS GBase 8s JDBC reconnect and LSN replay","PASS GBase 8s invalid LSN rejection","PASS GBase 8s rollback excluded during replay")),
    ("WS-85","published points recovery","qdrant_delivery.py",[jar],("PASS Qdrant published snapshot insert update offline delete and PostgreSQL readback","PASS QDRANT delete replay, rewritten history and changed epoch rejection")),
    ("WS-85","published index recovery","verify_capture.py",[jar],("ELASTICSEARCH full, published I/U/D and restart verified by PostgreSQL readback","OPENSEARCH full, published I/U/D and restart verified by PostgreSQL readback","QDRANT_OFFLINE_DELETE_AND_OVERLAP_VERIFIED","PASS ELASTICSEARCH delete replay, rewritten history and changed epoch rejection","PASS OPENSEARCH delete replay, rewritten history and changed epoch rejection")),
    ("WS-84","published analytical recovery","analytical_reader.py",[jar],"PASS ClickHouse two-part feed gap, replay and mirror readback"),
    ("WS-80","archive SQL evidence","dm_log_probe.py",[jar],("PASS DM8 native archive snapshot rollback update SCN resume delete and corrupt prefix refusal","PASS DM8 archived log row operations","PASS DM8 XID rollback, commit SCN resume and isolated target readback")),
    ("WS-72","catalog","oscar_matrix.py",["--log-catalog"],"PASS Oscar CDC catalog"),
    ("WS-73","coordinator settings","gbase8a_log.py",[],"PASS GBase 8a coordinator"),
    ("WS-73","negative control","clickhouse_mutation.py",[],("PASS ClickHouse 25.3","PASS ClickHouse lightweight delete")),
]
if os.environ.get("OB_CDC_SDK"):
    cases.append(("WS-68","SDK tenant and row replay","oceanbase_cdc.py",[],
                  ("PASS OceanBase receiver tenant rejection and mirror","PASS OceanBase SDK tenant and row replay","PASS OceanBase commit SCN before and after images")))
if args.hana_driver:
    cases.append(("WS-72","catalog and outbox","hana_matrix.py",
                  [jar,args.hana_driver.resolve(),"--agree-to-sap-license"]+(["--rosetta"] if args.rosetta else []),
                  ("HXE monitoring views","PASS HXE ROW","PASS HXE COLUMN",
                   "PASS SAP_HANA snapshot","PASS SAP_HANA target snapshot")))
if args.accept_db2_license:
    cases.append(("WS-70","SDK synthetic frame","db2_native_log.py",
                  ["--accept-db2-license","--layout-only"],("PASS Db2 SDK layout","PASS Db2 SDK synthetic LRI ranges",
                  "PASS simulated Db2 LRI rollback delete chain gap and mirror")))
if args.scripts and set(args.scripts)-{case[2] for case in cases}:
    parser.error("Unknown check in --scripts")
if args.scope and not any(scope in args.scope and (not args.scripts or script in args.scripts)
                          for _,scope,script,_,_ in cases):
    parser.error("No matching scope")
def save():
    report["coverage"]=coverage(report)
    temporary=args.report.with_suffix(args.report.suffix+".tmp")
    temporary.write_text(json.dumps(report,indent=2)+"\n")
    temporary.replace(args.report)

for task,scope,script,parameters,marker in cases:
    case=dict(task=task,scope=scope,script=script,variant=[str(p) for p in parameters if not isinstance(p,Path) and p not in ("--pipeline","--agree-to-sap-license","--rosetta","--accept-db2-license")],result="SKIPPED")
    report["cases"].append(case)
    save()
    if args.scope and scope not in args.scope:
        continue
    if args.scripts and script not in args.scripts:
        continue
    if script=="oceanbase_cdc.py" and not os.environ.get("OB_CDC_RPM"):
        continue
    if scope=="coordinator settings" and not args.gbase8a:
        continue
    if not args.live and scope not in ("simulation","admission","synthetic LRI validation"):
        continue
    if not __debug__:
        raise RuntimeError("Qualification requires assertions")
    with tempfile.TemporaryFile(mode="w+") as log, tempfile.TemporaryDirectory() as capture:
        env=os.environ.copy()
        env.pop("PYTHONOPTIMIZE",None)
        if scope!="SDK tenant and row replay":
            env.pop("OB_CDC_SDK",None)
        adapter={"SDK synthetic frame":"db2sdk","SDK tenant and row replay":"ocean","committed rows and LSN replay":"gbase",
                 "synthetic LRI validation":"db2"}.get(scope)
        if adapter=="ocean":
            env["OB_RUNTIME_CP"]=str(jar)
            marker=(*marker,"PASS OceanBase capture SCN snapshot, partial commit, restart and prefix rejection")
            if env.get("OB_FOLLOW")=="1":
                marker=(*marker,"PASS OceanBase follow live update and delete after overlap")
        if adapter=="gbase":
            env["GBASE_RUNTIME_CP"]=str(jar)
            marker=(*marker,"PASS GBase live smart blob reconnect and unacknowledged update redelivery",
                    "PASS GBase native source snapshot, live insert and offline delete recovery")
        env.pop("WS_CAPTURE_DIR",None)
        if adapter:
            env["WS_CAPTURE_DIR"]=capture
        run=subprocess.run([sys.executable,here/script,*parameters],stdout=log,
                           stderr=subprocess.STDOUT,cwd=root,env=env)
        if adapter and run.returncode==0:
            run=subprocess.run(["java","-cp",jar,here/"NativeDelivery.java",adapter,capture],
                               stdout=log,stderr=subprocess.STDOUT,cwd=root,env=env)
        log.seek(0)
        output=log.read()
        required=(marker,) if isinstance(marker,str) else marker
        case["result"]="PASS" if run.returncode==0 and all(m in output for m in required) else "FAIL"
        case["outputSha256"]=hashlib.sha256(output.encode()).hexdigest()
        case["assertions"]=[m for m in required if m in output]
        print(task,script,*case["variant"],scope,case["result"],flush=True)
        if case["result"]=="FAIL":
            print(output[-4500:],file=sys.stderr)
    save()
with jar.open("rb") as f:
    if hashlib.file_digest(f,"sha256").hexdigest()!=digest:
        report["artifactChanged"]=True
        save()
        sys.exit("Artifact changed during qualification")
sys.exit(int(any(case["result"]=="FAIL" for case in report["cases"])))
