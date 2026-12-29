"""Isolated Db2 11.5.9 LUW log API fixture. Requires explicit license acceptance."""
import argparse
import os
from pathlib import Path
import re
import secrets
import subprocess
import time
import sys

from nosql import docker


def startup_failure(diag):
    # Do not export raw diagnostic lines (paths, users, SQL and object names).
    if "db2sysc exited prematurely." in diag:
        return "DB2_SYSTEM_CONTROLLER_EXITED"
    if "sqloWaitIPCWaitPost" in diag and "ENOMSG" in diag:
        return "DB2_IPC_TIMEOUT"
    return "DB2_MANAGER_START_FAILED"


def setup_diagnostic(cid):
    try:
        diag = docker("exec",cid,"tail","-n","400",
                      "/home/db2inst1/sqllib/db2dump/DIAG0000/db2diag.log")
    except (subprocess.SubprocessError, UnicodeError):
        return "DB2_DIAGNOSTIC_UNAVAILABLE"
    return startup_failure(diag)


def check(output):
    blocks=output.split("RANGE\n")
    if len(blocks)!=3 or not blocks[1].strip() or blocks[1]!=blocks[2]:
        raise AssertionError("log replay differs")
    # Match the row opcodes accepted by Db2LogReader.
    operations={"161":"D","162":"I","163":"U","164":"D","165":"I"}
    pending={}
    compensating=set()
    completed=[]
    previous=None
    for line in blocks[1].splitlines():
        if not re.fullmatch(r"(?:0|[1-9][0-9]{0,19})/(?:0|[1-9][0-9]{0,19}) [0-9a-f]{12} [0-9a-f]{4} (?:0|[1-9][0-9]{0,2})",line):
            raise AssertionError("malformed log frame")
        position,unit,kind,op=line.split()
        if kind not in ("004e","0084","0041","0043"):
            raise AssertionError("unsupported record kind")
        if kind!="004e" and op!="0":
            raise AssertionError("unexpected operation payload")
        if kind=="004e" and op not in operations:
            raise AssertionError("unknown row operation")
        coordinate=tuple(map(int,position.split("/")))
        if len(coordinate)!=2 or any(n<0 or n>=1<<64 for n in coordinate):
            raise AssertionError("invalid LRI")
        if previous is not None and coordinate<=previous:
            raise AssertionError("repeated or regressing LRI")
        previous=coordinate
        if kind=="0043":
            if unit not in pending:
                raise AssertionError("orphan compensation")
            compensating.add(unit)
        elif unit in compensating:
            if kind!="0041":
                raise AssertionError("partial rollback")
            compensating.remove(unit)
        if kind=="004e" and op in operations:
            pending.setdefault(unit,[]).append(operations[op])
        if kind in ("0084","0041"):
            if unit not in pending:
                raise AssertionError("orphan transaction end")
            completed.append((kind,pending.pop(unit)))
    if pending or completed!=[("0084",["I"]),("0041",["U"]),("0084",["U","D"])]:
        raise AssertionError(completed)


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--accept-db2-license",required=True,action="store_true")
    parser.add_argument("--layout-only",action="store_true")
    parser.add_argument("--jar",type=Path)
    parser.add_argument("--setup-timeout",type=int,default=600,help="Maximum engine initialization wait in seconds")
    parser.add_argument("--overlay",action="store_true")
    args=parser.parse_args()
    if args.setup_timeout <= 0:
        parser.error("--setup-timeout must be positive")
    if not args.layout_only and not (args.jar and args.jar.is_file()):
        parser.error("--jar is required for live image verification")
    cid=docker("run","-d","--platform","linux/amd64","--pull=never","--network","none",
               "--hostname","db2test","--memory","5g","--shm-size","1g","--cap-add","IPC_LOCK",
               "--cap-add","SYS_RESOURCE","-e","LICENSE=accept","-e","DB2INST1_PASSWORD",
               "-e","DBNAME=fixture","-e","BLU=false","-e","ENABLE_ORACLE_COMPATIBILITY=false",
               "-e","TO_CREATE_SAMPLEDB=false","-e","PERSISTENT_HOME=false",
               *(["--entrypoint","sleep"] if args.layout_only else []),
               "icr.io/db2_community/db2:11.5.9.0",*(["120"] if args.layout_only else []),
               env=dict(os.environ,DB2INST1_PASSWORD="Rt8"+secrets.token_hex(12)))
    try:
        for name in ("db2_archive.sh","db2_read_range.h","db2log.sqc","db2_records.h","db2_checkpoint.h","db2_log_layout.c"):
            path=Path(__file__).with_name(name)
            if name=="db2_records.h":
                from db2_images import NATIVE
                path=NATIVE/name
            docker("cp",str(path),cid+":/tmp/"+name)
        layout=docker("exec","-i",cid,"bash",data=r"""
set -eu
cd /tmp
gcc -std=gnu11 -I/opt/ibm/db2/V11.5/include db2_log_layout.c -o layout
./layout
for scenario in short payload trailing; do
  if ./layout "$scenario" >/dev/null; then exit 1; else test $? = 3; fi
done
""")
        if layout!="7/29 ab0000000000 004e 161":
            raise AssertionError("unexpected binary layout")
        print("PASS Db2 SDK layout and truncated record rejection",flush=True)
        replay=docker("exec",cid,"/tmp/layout","replay")+"\n"
        check(replay)
        if os.getenv("WS_CAPTURE_DIR"):
            (Path(os.environ["WS_CAPTURE_DIR"])/"headers").write_text(replay.split("RANGE\n")[1])
        print("PASS Db2 SDK synthetic LRI ranges",flush=True)
        if args.layout_only:
            sys.exit(0)
        deadline=time.monotonic()+args.setup_timeout
        while time.monotonic()<deadline:
            logs=docker("logs",cid)
            if "SQL1042C" in logs:
                raise RuntimeError("SQL1042C "+setup_diagnostic(cid))
            if "Setup has completed" in logs:
                break
            if docker("inspect","-f","{{.State.Running}}",cid)!="true":
                raise RuntimeError("Db2 setup stopped")
            time.sleep(3)
        else:
            raise TimeoutError("Db2 setup "+setup_diagnostic(cid))
        setup=r"""
set -e
umask 077
mkdir -p /tmp/ws70/archive
cd /tmp/ws70
db2 update db cfg for fixture using logarchmeth1 DISK:/tmp/ws70/archive
db2 force applications all
sleep 3
db2 backup db fixture to /dev/null
db2 connect to fixture
db2 "create table events(id integer not null primary key,note integer not null) data capture changes"
db2 -x "select tbspaceid,tableid from syscat.tables where tabschema=current schema and tabname='EVENTS'" > object.ids
cp /tmp/db2log.sqc /tmp/db2_read_range.h /tmp/db2_records.h /tmp/db2_checkpoint.h .
db2 prep db2log.sqc
gcc -std=gnu11 -I"$HOME/sqllib/include" -L"$HOME/sqllib/lib64" db2log.c -ldb2 -o db2log
db2 connect reset
db2 terminate
set -o pipefail
source /tmp/db2_archive.sh
active=$(db2 get db cfg for fixture | sed -n 's/^ *Path to log files *= *//p')
test -n "$active" && test -d "$active" || exit 8
archive_boundary archive before-capture
./db2log capture > first.headers
sha256sum fixture.lri > checkpoint.sha256
db2 archive log for database fixture
db2 terminate
for attempt in {1..60}; do
    archive_boundary archive after-capture
    if segment=$(capture_segment before-capture after-capture); then break; fi
    sleep 1
done
segment=$(capture_segment before-capture after-capture)
# Require ordinary recycling, not a destructive removal of live log files.
for attempt in {1..32}; do
    if archive_only "$segment" "$active" archive; then break; fi
    db2 connect to fixture
    db2 "insert into events values ($attempt,42)"
    db2 connect reset
    db2 archive log for database fixture
    db2 terminate
    sleep 1
done
archive_only "$segment" "$active" archive
db2stop force
db2start
archive_only "$segment" "$active" archive
sha256sum -c checkpoint.sha256
./db2log resume > second.headers
cmp first.headers second.headers

"""
        run=subprocess.run(["docker","exec","-i",cid,"su","-","db2inst1"],input=setup,text=True,
                           capture_output=True,timeout=360,check=True)
        def read_file(name):
            return docker("exec",cid,"cat","/tmp/ws70/"+name)+"\n"
        space,table=map(int,read_file("object.ids").split())
        first,second=map(read_file,("first.headers","second.headers"))
        def headers(data):
            lines=data.splitlines()
            if len(lines) not in (9,10) or lines[0]!="RANGE":
                raise AssertionError("unexpected SDK range")
            return "RANGE\n"+"".join(line.rsplit(" ",1)[0]+"\n" for line in lines[1:-1])
        check(headers(first)+headers(second))
        from db2_images import verify
        verify(args.jar,space,table,first,second,args.overlay)
        if not args.overlay:
            from db2_archive_task import verify_archive
            verify_archive(args.jar,space,table,first,read_file("capture.pages"),second,read_file("resume.pages"))
            print("PASS Db2 bound archive source and LOCAL journal takeover")
        print("PASS Db2 archived segment absent from active directory before resume")
        print("PASS Db2 recoverable log operations and replay after archive rotation and instance restart")
    finally:
        docker("rm","-fv",cid)
