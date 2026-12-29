"""Inspect the actual log interfaces on a disposable DM server with its own temporary archive directory."""
from pathlib import Path
import os
import tempfile
import sys
import re
import time
import secrets
import subprocess

if "--same-product" in sys.argv and (len(sys.argv)!=4 or sys.argv[2]!="--same-product"):
    raise SystemExit("expected candidate.jar --same-product previous.jar")

compose=["docker","compose","--env-file",os.devnull,"-p","rm72"+secrets.token_hex(6),
         "-f",str(Path(__file__).resolve().parents[2]/"dm-compose.yml")]
env=dict(os.environ,RIVOMESH_DM_IMAGE="dm8:dm8_20250924_rev288894_HWarm_kylin10_64")
jar=Path(sys.argv[1]).resolve() if len(sys.argv)>1 else None
home=tempfile.TemporaryDirectory()
if jar:
    override=Path(home.name)/"loopback.yml"
    override.write_text('services: {dm: {ports: ["127.0.0.1::5236"]}}')
    compose+=["-f",str(override)]
try:
    subprocess.run([*compose,"up","-d","--wait","--wait-timeout","180","--pull","never","dm"],
                   env=env,check=True,timeout=210)
    def query(statement):
        return subprocess.run([*compose,"exec","-T","dm","sh","-ec",
        r'exec /opt/dmdbms/bin/disql -S "SYSDBA/\"$SYSDBA_PWD\"@127.0.0.1:5236"'],
        env=env,check=True,capture_output=True,text=True,timeout=45,input=statement)
    result=query("""
SELECT BANNER FROM V$VERSION;
SELECT OBJECT_NAME,OBJECT_TYPE FROM DBA_OBJECTS WHERE UPPER(OBJECT_NAME) LIKE '%LOGMNR%' OR UPPER(OBJECT_NAME) LIKE '%LOGMINER%';
SELECT ARCH_MODE FROM V$DATABASE;
SELECT PROCEDURE_NAME FROM DBA_PROCEDURES WHERE OBJECT_NAME='DBMS_LOGMNR';
EXIT;
""")
    print(result.stdout)
    assert "288894" in result.stdout and "DBMS_LOGMNR" in result.stdout
    assert re.search(r"ARCH_MODE\s+-+\s+-+\s+1\s+N\b",result.stdout)
    assert "START_LOGMNR" in result.stdout and "END_LOGMNR" in result.stdout
    print("PASS DM8 LogMiner package present, archive mode off")
    print(query("""
ALTER DATABASE MOUNT;
ALTER DATABASE ARCHIVELOG;
ALTER DATABASE ADD ARCHIVELOG 'type=local,dest=/opt/dmdbms/data/fixture_arch,file_size=64,space_limit=1024';
ALTER DATABASE OPEN;
CALL SP_SET_PARA_VALUE(1,'RLOG_APPEND_LOGIC',1);
CREATE TABLE RM_LOG_PROBE(ID INTEGER PRIMARY KEY,NOTE VARCHAR(40));
INSERT INTO RM_LOG_PROBE VALUES(1,'first');
COMMIT;
ALTER SYSTEM SWITCH LOGFILE;
EXIT;
""").stdout)
    time.sleep(3)
    print(query("""
UPDATE RM_LOG_PROBE SET NOTE='discard' WHERE ID=1;
ROLLBACK;
UPDATE RM_LOG_PROBE SET NOTE='changed' WHERE ID=1;
COMMIT;
ALTER SYSTEM SWITCH LOGFILE;
EXIT;
""").stdout)
    time.sleep(3)
    print(query("""
DELETE FROM RM_LOG_PROBE WHERE ID=1;
COMMIT;
ALTER SYSTEM SWITCH LOGFILE;
EXIT;
""").stdout)
    time.sleep(3)
    print(query("ALTER SYSTEM SWITCH LOGFILE;\nEXIT;\n").stdout)
    time.sleep(3)
    files=subprocess.check_output([*compose,"exec","-T","dm","find","/opt/dmdbms/data/fixture_arch","-name","*.log"],
                                  env=env,text=True).splitlines()
    print(files)
    assert len(files)>=3, "missing archive rotation"
    commands=[]
    for file in sorted(files):
        assert re.fullmatch(r"/opt/dmdbms/data/fixture_arch/[A-Za-z0-9_.-]+",file)
        commands.append(f"CALL DBMS_LOGMNR.ADD_LOGFILE('{file}',DBMS_LOGMNR.ADDFILE);")
    def mine(archives):
        return query("\n".join(archives)+"""
CALL DBMS_LOGMNR.START_LOGMNR(OPTIONS=>2128);
SELECT SCN, XID, OPERATION FROM V$LOGMNR_CONTENTS;
SELECT OPERATION,COUNT(*) FROM V$LOGMNR_CONTENTS GROUP BY OPERATION;
SELECT SCN,OPERATION,SEG_NAME,SQL_REDO FROM V$LOGMNR_CONTENTS WHERE SQL_REDO LIKE '%RM_LOG_PROBE%';
CALL DBMS_LOGMNR.END_LOGMNR();
EXIT;
""").stdout
    mined=mine(commands)

    repeated=mine(commands)
    def transactions(output, resumed=False):
        if "[-" in output:
            raise ValueError("DM mining query failed")
        events=re.findall(r"^\s*\d+\s+(\d+)\s+(0x[0-9A-Fa-f]{16})\s+(\w+)\s*$",output,re.M)
        rows=re.findall(r'^\s*\d+\s+(\d+)\s+(INSERT|UPDATE|DELETE)\s+NULL\s*\n\s*((?:INSERT INTO|UPDATE|DELETE FROM) "SYSDBA"\."RM_LOG_PROBE".*)$',output,re.M)
        redo={(scn,op):statement for scn,op,statement in rows}
        assert len(redo)==len(rows)==(3 if resumed else 4)
        pending={}
        commits=[]
        aborted=[]
        last=0
        for scn,xid,op in events:
            assert int(scn)>last
            last=int(scn)
            if op=="START":
                assert xid not in pending
                pending[xid]=[]
            elif op in ("COMMIT","ROLLBACK"):
                batch=pending.pop(xid)
                assert len(batch)==1
                (commits if op=="COMMIT" else aborted).append((last,*batch[0]))
            else:
                pending[xid].append((op,redo.pop((scn,op))))
        assert not pending and not redo
        assert len(aborted)==1 and "'discard'" in aborted[0][2]
        if resumed:
            assert [c[1] for c in commits]==["UPDATE","DELETE"]
            return commits
        assert [c[1] for c in commits]==["INSERT","UPDATE","DELETE"]
        assert "'first'" in commits[0][2] and "'changed'" in commits[1][2]
        return commits
    commits=transactions(mined)
    replay=transactions(repeated)
    assert commits==replay
    if jar:
        port=subprocess.check_output([*compose,"port","dm","5236"],env=env,text=True).strip().split(":")[-1]
        driver=Path(__file__).resolve().parents[3]/"deploy/development/drivers/*"
        cp=os.pathsep.join([home.name,str(jar),str(driver)])
        subprocess.run(["javac","-proc:none","-cp",cp,"-d",home.name,Path(__file__).with_name("DmArchiveProbe.java")],check=True)
        info=Path(home.name)/"anchor"
        subprocess.run(["java","-cp",cp,"io.github.rivomesh.DmArchiveProbe",port,str(commits[0][0]),info],
                       check=True,timeout=120)
    # Reopen the miner without the original insert archive. Require exact overlap
    # at the durable commit before delivering the offline delete.
    resumed=transactions(mine(commands[1:]),resumed=True)
    if resumed[0]!=commits[1] or resumed[1:]!=[commits[2]]:
        raise ValueError("DM archive overlap mismatch")
    print("PASS DM8 resume after retiring first archive with commit overlap")
    import sqlite3
    with sqlite3.connect(":memory:") as target:
        target.execute("CREATE TABLE RM_LOG_PROBE(ID INTEGER PRIMARY KEY, NOTE VARCHAR(40))")
        for (_,_,statement),expected in zip(commits,[[(1,"first")],[(1,"changed")],[]],strict=True):
            # Execute only an exact allowlisted fixture statement on an isolated target.
            allowed = {"INSERT INTO \"SYSDBA\".\"RM_LOG_PROBE\"(\"ID\", \"NOTE\") VALUES(1, 'first')",
                       "UPDATE \"SYSDBA\".\"RM_LOG_PROBE\" SET \"NOTE\" = 'changed' WHERE \"ID\" = 1",
                       'DELETE FROM "SYSDBA"."RM_LOG_PROBE" WHERE "ID" = 1'}
            if statement.strip() not in allowed: raise ValueError("Unexpected DM redo")
            target.execute(statement.replace('"SYSDBA".',''))
            assert target.execute("SELECT * FROM RM_LOG_PROBE").fetchall()==expected
    print("PASS DM8 XID rollback, commit SCN resume and isolated target readback")
    print("PASS DM8 archived log row operations")
    if jar and len(sys.argv)==4 and sys.argv[2]=='--same-product':
        sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"fidelity/release"))
        from native_worker import dm
        dm(jar,Path(sys.argv[3]).resolve(),port,info.read_text(),commits[0][0],query)
    elif jar and len(sys.argv)==3:
        sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"recovery"))
        from dm_live import run
        cid=subprocess.check_output([*compose,"ps","-q","dm"],env=env,text=True).strip()
        run(jar,port,info.read_text(),commits[0][0],query,cid,Path(sys.argv[2]))

finally:
    subprocess.run([*compose,"down","-v"],env=env,check=True,timeout=100)
