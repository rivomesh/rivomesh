"""Inspect the isolated 8a coordinator and its SQL log surface. Never use configured connections."""
from contextlib import contextmanager
import secrets
import subprocess
import time

image="strongduanmu/gbase8a-nolicense:9.5.3.28.12-aarch64"

@contextmanager
def coordinator():
    name="rm73-"+secrets.token_hex(5)
    cid=subprocess.check_output(["docker","run","--pull=never","--name",name,"--hostname",name,
                                 "-d","--memory=1792m","--cpus=1","-e","GBASE_EXTERNAL_PORT_GATE=false",
                                 # The image contains a binary node map pinned to .5. Keep it offline.
                                 "--network=none","--cap-add=NET_ADMIN","--shm-size=512m",
                                 "-e","GBASE_IP=172.17.0.5","--entrypoint","bash",image,"-ec",
                                 "ip link add eth0 type dummy; ip addr add 172.17.0.5/24 dev eth0; "
                                 "ip link set eth0 up; exec /usr/local/bin/gbase8a-entrypoint.sh start"],text=True).strip()
    try:
        def sql(statement):
            return subprocess.run(["docker","exec","-i","--user","gbase",cid,"bash","-c",
                                   "source ~/.gbase_profile && exec timeout 10 gccli -uroot -N -B --raw"],
                                  text=True,input="USE VC vc1;\n"+statement+";\n",
                                  timeout=15,capture_output=True)
        deadline=time.monotonic()+240
        while time.monotonic()<deadline:
            if subprocess.check_output(["docker","inspect","-f","{{.State.Running}}",cid],text=True).strip()!="true":
                raise RuntimeError("8a launcher exited")
            try:
                result=sql("SELECT VERSION(); SELECT COUNT(*) FROM gbase.nodedatamap")
            except subprocess.TimeoutExpired:
                continue
            rows=result.stdout.strip().splitlines()
            if result.returncode==0 and len(rows)==2 and rows[0]=="9.5.3.28.12509af275af" and rows[1].isdigit() and int(rows[1])>0:
                break
            time.sleep(2)
        else:
            raise RuntimeError("8a coordinator unavailable")
        print(result.stdout)
        yield sql
    finally:
        subprocess.run(["docker","rm","-fv",cid],check=True)

if __name__=="__main__":
    with coordinator() as sql:
        writes=sql('''CREATE DATABASE rm_logcheck;
            CREATE TABLE rm_logcheck.orders(id BIGINT NOT NULL,n BIGINT) DISTRIBUTED BY ('id');
            INSERT INTO rm_logcheck.orders VALUES(1,10),(2,20);
            UPDATE rm_logcheck.orders SET n=11 WHERE id=1;
            DELETE FROM rm_logcheck.orders WHERE id=2;
            SELECT id,n FROM rm_logcheck.orders ORDER BY id''')
        if writes.returncode or writes.stdout.strip()!="1\t11":
            raise AssertionError("GBase 8a DML readback failed")
        print("PASS GBase 8a coordinator insert update delete and readback")
        observations=[]
        for statement in ("SHOW VARIABLES LIKE 'log_bin'","SHOW VARIABLES LIKE '%binlog%'",
                          "SHOW MASTER STATUS","SHOW BINARY LOGS",
                          "SELECT table_schema,table_name FROM information_schema.tables WHERE lower(table_name) LIKE '%binlog%' OR lower(table_name) LIKE '%cdc%'"):
            result=sql(statement)
            observations.append(result)
        enabled,settings,status,logs,catalog=observations
        assert enabled.returncode==0 and enabled.stdout.strip()=="log_bin\tOFF"
        assert settings.returncode==0 and "binlog_format\tSTATEMENT" in settings.stdout
        assert status.returncode!=0 and "1064" in status.stderr
        assert logs.returncode!=0 and "1381" in logs.stderr
        assert catalog.returncode==0 and not catalog.stdout.strip()
        print("PASS GBase 8a coordinator binary log off, statement format, no row feed inferred")
