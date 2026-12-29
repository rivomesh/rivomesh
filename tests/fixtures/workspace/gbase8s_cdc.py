"""Inspect installed GBase 8s CDC routines in an isolated database."""
from nosql import docker
import os
import secrets
import time
import re
import subprocess
import sys
from pathlib import Path

if "--previous" in sys.argv and "--same-product" not in sys.argv:
    raise SystemExit("--previous requires --same-product")
if "--same-product" in sys.argv and ("--records" not in sys.argv or "--task" in sys.argv or not os.getenv("GBASE_RUNTIME_CP")):
    raise SystemExit("--same-product requires --records and GBASE_RUNTIME_CP, without --task")

password="Aa8@"+secrets.token_hex(10)

cid=docker("run","--pull=never","--rm","-d","-p","127.0.0.1::9088",*(["--tmpfs","/opt/gbase/data:size=5g,uid=1000,gid=1000","--memory=7g"]
            if "--ram" in sys.argv else ["--memory=3g"]),"--cpus=2","--shm-size=768m",
           "-e","SERVERNAME=gbase01","-e","USERPASS","-e","CPUS=1","-e","MEMS=2048",
           "rivomesh-fixtures/gbase8s:e5faf7135",env=dict(os.environ,USERPASS=password))
try:
    def cli(command,data=None):
        return docker("exec","-i","-e","DBLANG=en_us",cid,"su","-","gbasedbt","-c",command,data=data)
    for _ in range(180):
        try:
            if "On-Line" in cli("onstat - || true"):
                break
        except Exception:
            pass
        time.sleep(1)
    else:
        raise TimeoutError("8s startup")
    print(cli("onstat -V"))
    cli("dbaccess - /opt/gbase/etc/syscdcv1.sql >/tmp/install.log 2>&1")
    result=cli("dbaccess - - 2>&1","""
create database fixture with log;
create table events(id integer primary key, note varchar(40));
database syscdcv1;
execute function cdc_set_fullrowlogging('fixture:gbasedbt.events',1);
create function probe() returning int,int,int,int,int;
define h,rc,started,stopped,closed int;
let h = cdc_opensess('gbase01',0,1,10,1,0);
let rc = cdc_startcapture(h,0,'fixture:gbasedbt.events','id,note',1);
let started = cdc_activatesess(h,0);
let stopped = cdc_deactivatesess(h);
let closed = cdc_closesess(h);
return h,rc,started,stopped,closed;
end function;
execute function probe();
""")
    assert re.search(r"^\s*0\s*$",result,re.M),result
    assert re.search(r"^\s*[1-9]\d*\s+0\s+0\s+0\s+0\s*$",result,re.M),result
    print("PASS GBase 8s full-row logging, open, startcapture, activation, deactivation and close")
    if "--records" in sys.argv:
        driver=Path(__file__).resolve().parents[3]/"deploy/development/drivers/gbasedbt-jdbc-3.6.3.32.jar"
        subprocess.run(["java","-cp",str(driver),str(Path(__file__).with_name("Gbase8sLogProbe.java")),
                        docker("port",cid,"9088/tcp").split(":")[-1]],check=True,timeout=40,
                       env=dict(os.environ,USERPASS=password))
        if os.getenv("GBASE_RUNTIME_CP"):
            import tempfile
            with tempfile.TemporaryDirectory() as tmp:
                cp=os.pathsep.join([tmp,str(driver),os.environ["GBASE_RUNTIME_CP"]])
                subprocess.run(["javac","-proc:none","-cp",cp,"-d",tmp,
                    *[str(Path(__file__).with_name(name+".java")) for name in ("Gbase8sLogProbe","GbaseLiveDelivery")]],check=True)
                port=docker("port",cid,"9088/tcp").split(":")[-1]
                anchor=Path(tmp)/"anchor"
                same="--same-product" in sys.argv
                task="--task" in sys.argv or same
                if same:
                    cli("dbaccess fixture - 2>&1","insert into events values(1,'base');\n")
                subprocess.run(["java","-cp",cp,"GbaseLiveDelivery",port,*([anchor] if task else [])],
                    check=True,timeout=180,env=dict(os.environ,USERPASS=password))
                if same:
                    sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"fidelity/release"))
                    from native_worker import gbase
                    old=Path(sys.argv[sys.argv.index("--previous")+1]).resolve() if "--previous" in sys.argv else None
                    gbase(Path(os.environ["GBASE_RUNTIME_CP"]).resolve(),driver,port,password,anchor.read_text(),cli,old)
                elif task:
                    sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"recovery"))
                    from gbase_live import run
                    run(Path(os.environ["GBASE_RUNTIME_CP"]).resolve(),driver,port,password,anchor.read_text(),
                        cli,cid,Path(sys.argv[sys.argv.index("--task")+1]))
finally:
    docker("rm","-fv",cid)
