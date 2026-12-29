"""Test ODBC and registered HanaAdapter subscriptions within an isolated HXE only."""
import json
import os
import secrets
import re
from contextlib import contextmanager
from pathlib import Path
import subprocess
from nosql import docker


def setup(cid, password, rosetta):
    # The internal client follows SYSTEMDB redirects on the container network.
    # Only the tenant JDBC port is published to the host.
    sql = """
import sys
from hdbcli import dbapi
db = dbapi.connect(address='localhost',port=39013,databaseName='SYSTEMDB',
                   user='SYSTEM',password=sys.stdin.readline().strip())
cursor = db.cursor()
cursor.execute("ALTER DATABASE HXE ADD 'dpserver'")
db.close()
"""
    import shlex
    with subprocess.Popen(["docker","exec","-i",cid,"bash","-lc","python3 -c "+shlex.quote(sql)],
                          stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                          text=True) as process:
        try:
            process.communicate(input=password+"\n",timeout=15)
        except subprocess.TimeoutExpired:
            if rosetta:
                docker("exec","-d",cid,"bash","-lc", """
                    cd "$SAP_RETRIEVAL_PATH" || exit 1
                    grep -A10 -Fx '[dpserver.HXE]' daemon.ini | grep -Fxq 'instanceids = 43' || exit 1
                    grep -A10 -Fx '[dpserver.HXE]' daemon.ini | grep -Fxq 'environment = DBNAME=HXE,DBID=3' || exit 1
                    command -v pgrep >/dev/null || exit 1
                    pgrep -x hdbdpserver >/dev/null && exit 0
                    export DBNAME=HXE DBID=3
                    exec hdbdpserver -port 39043 >trace/rm-dp.out 2>&1
                """)
            try:
                process.communicate(timeout=140)
            except subprocess.TimeoutExpired:
                process.kill()
                raise
        if process.returncode:
            raise RuntimeError("HXE service registration failed")


@contextmanager
def registered_agent(bootstrap, cid, port, password):
    if bootstrap is None:
        yield None
        return
    # Bind a fresh, non-SYSTEM account only to this disposable HXE. Never forward the master password.
    name = "RM_AGENT_" + secrets.token_hex(6).upper()
    secret = "Ag7" + secrets.token_hex(15)
    import shlex
    create = """
import sys
from hdbcli import dbapi
db=dbapi.connect(address="localhost",port=39041,user="SYSTEM",password=sys.stdin.readline().strip())
s=db.cursor()
s.execute('CREATE USER RM_AGENT_ADMIN PASSWORD "' + sys.stdin.readline().strip() + '" NO FORCE_FIRST_PASSWORD_CHANGE')
s.execute('GRANT AGENT ADMIN, ADAPTER ADMIN TO RM_AGENT_ADMIN')
db.close()
"""
    subprocess.run(["docker","exec","-i",cid,"bash","-lc","python3 -c "+shlex.quote(create)],
                   input=password+"\n"+secret+"\n",text=True,stdout=subprocess.DEVNULL,
                   stderr=subprocess.DEVNULL,timeout=30,check=True)
    def invoke(action):
        subprocess.run([str(bootstrap.resolve()),action,name,"127.0.0.1",port,"RM_AGENT_ADMIN"],
                       input=secret+"\n",text=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,
                       timeout=120,check=True)
    try:
        invoke("register")
        yield name
    finally:
        invoke("unregister")


def check(driver, cid, password, output, rosetta=False, bootstrap=None):
    host, number = docker("port", cid, "39041").rsplit(":",1)
    if host != "127.0.0.1" or not number.isdecimal() or not 0<int(number)<=65535:
        raise ValueError("Expected isolated loopback port")
    setup(cid, password, rosetta)
    adapter = "HanaAdapter" if bootstrap else "hanaodbc"
    with registered_agent(bootstrap,cid,number,password) as agent:
        cmd = ["java","-cp",str(driver),str(Path(__file__).with_name("HanaSubscription.java")),number]
        if agent:
            cmd.append(agent)
        result = subprocess.run(cmd, env=os.environ | dict(HXE_SECRET=password),text=True,
                                capture_output=True,timeout=300)
    required = ["virtualRead","registration","queue","baseline","distribute","handoff","delivery"]
    if agent:
        required.insert(0,"agentRegistration")
    allowed = {key:"PASS" for key in required}
    allowed.update(adapter=adapter,blocker="NO_AGENT_OR_AGENT_GROUP")
    stages = {}
    for line in result.stdout.splitlines():
        key, sep, value = line.partition("=")
        if not sep:
            continue
        if (key in allowed and allowed[key]==value or
            key in ("sqlCode","agents","dpserver") and re.fullmatch(r"-?[0-9]{1,10}",value) or
            key=="version" and re.fullmatch(r"2[.]00[.]089[.][0-9.]+",value)):
            if key in stages:
                raise RuntimeError("Duplicate HXE evidence")
            stages[key] = value
    passed = (result.returncode == 0 and stages.get("adapter")==adapter and
              stages.get("dpserver")=="1" and "version" in stages and
              (not agent or int(stages.get("agents",0))>0) and
              not {"sqlCode","blocker"}.intersection(stages) and
              [key for key in stages if key in required]==required)
    report = dict(image=docker("inspect","-f","{{.Image}}",cid), adapter=adapter,
                  result="PASS" if passed else "BLOCKED",
                  steps={"setup":{"serviceRegistration":"PASS"}, "subscription":stages})
    output.write_text(json.dumps(report,indent=2)+"\n")
    if not passed:
        raise RuntimeError("HXE subscription did not prove delivery. See isolated probe report.")
