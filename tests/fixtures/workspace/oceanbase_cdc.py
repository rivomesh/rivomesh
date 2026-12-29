"""Isolated OceanBase CE 4.4.2.1 aarch64 SDK and diagnostic-tool checks."""
import hashlib
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

import oceanbase
from nosql import docker


def verify(cid, sql, *, typed=False):
    sdk=bool(os.environ.get("OB_CDC_SDK"))
    follow=sdk and os.getenv("OB_FOLLOW")=="1"
    tenant=sql("SELECT effective_tenant_id()")
    def start(name, resume=0):
        command=(f"/sdk/ld-linux-aarch64.so.1 --library-path /sdk:/probe/lib64:/root/demo/lib "
                 f"/sdk/probe conf {resume}" if sdk else
                 f"LD_LIBRARY_PATH=/probe/lib64:/root/demo/lib /probe/bin/obcdc_tailf -f conf -o -i -R 18 -T {resume}")
        if follow and name=="resumed":
            command+=" --follow"
        docker("exec","-d",cid,"bash","-ec",f"""
            umask 077
            mkdir -p /tmp/{name}/etc
            cd /tmp/{name}
            cp /probe/etc/*.yaml etc/
            cat > conf <<END
cluster_user=root@sys
cluster_password=$OB_SYS_PASSWORD
rootserver_list=$(hostname -i):2882:2881
tb_white_list=test.grid.*
memory_limit=4G
working_mode=storage
enable_verify_mode=0
END
            {command} >result 2>&1 || {{ echo $? >failed; exit 1; }}
            touch done
        """)

    def wait(name,pattern):
        deadline=time.monotonic()+80
        while time.monotonic()<deadline:
            state=docker("exec",cid,"bash","-c",
                         f"cd /tmp/{name} && if test -f failed; then cat failed; elif ({pattern}); then echo ready; fi")
            if state.isdigit():
                if follow:
                    print("SDK event counts",docker("exec",cid,"bash","-c",
                          f"cd /tmp/{name} && cut -d' ' -f1,2 events | sort | uniq -c"))
                    print("SDK termination",docker("exec",cid,"bash","-c",
                          f"cd /tmp/{name} && grep -Eo 'SIG[A-Z]+|0x[0-9a-f]{{8,16}}' result | tail -20"))
                raise RuntimeError(f"OceanBase {name} reader exited with code {state}")
            if state=="ready":
                return
            time.sleep(1)
        raise TimeoutError(name)

    def records(name):
        if follow and name=="resumed":
            wait(name,"test $(grep -c '^EVENT 7 ' events) -eq 3")
        else:
            wait(name,"test -f done")
        if sdk:
            lines=docker("exec",cid,"cat",f"/tmp/{name}/events").splitlines()
            rows=[line.split() for line in lines if line.startswith("EVENT ")]
            rows=[row for row in rows if row[1] not in ("4","8")]
            if os.getenv("WS_CAPTURE_DIR"): (Path(os.environ["WS_CAPTURE_DIR"])/name).write_text("\n".join(" ".join(row) for row in rows))
            assert all(row[2]==tenant for row in rows)
            assert [int(row[1]) for row in rows]==[6,0,0,7,6,1,2,7,6,0,7]
            commits=[]
            for first,last in ((0,3),(4,7),(8,10)):
                assert all(row[3]==rows[first][3] for row in rows[first:last+1])
                commits.append(int(rows[first][3]))
            assert commits[0]<commits[1]<commits[2]
            images=[row[4:] for row in rows if row[1] in ("0","1","2")]
            def image(before,after):
                def fields(pair):
                    return ["2",*(v.encode().hex() for v in pair)] if pair else ["0"]
                return ["test.grid","events",*fields(before),*fields(after)]
            one=("1","first")
            two=("15","second")
            assert sorted(images[:2])==sorted([image(None,one),image(None,two)])
            assert images[2:]==[image(one,("1","changed")),image(two,None),image(None,("5","end"))]
            return commits,images
        text=docker("exec",cid,"cat",f"/tmp/{name}/result")
        assert "ignored" not in text and "outside" not in text
        assert re.findall(r"\[(INSERT|UPDATE|DELETE)\]",text)==["INSERT","INSERT","UPDATE","DELETE"]
        assert text.count("DB=[test.grid] TB=[events]")==4
        commits=re.findall(r"COMMIT +TM=\[(\d+)\]",text)
        assert len(commits)==2 and int(commits[0])<int(commits[1])
        assert re.findall(r"BEGIN +TM=\[(\d+)\]",text)==commits
        ids=re.findall(r"TB=\[events\][^\n]*\n\s*UNIQUE_ID=\[([^]]+)\]",text)
        assert len(ids)==4 and ids[0]==ids[1]!=ids[2]==ids[3], ids
        assert text.count("[second]")==2 and text.count("[first]")==2 and "[changed]" in text
        return commits,ids

    if sdk:
        sql("ALTER SYSTEM SET undo_retention=600")
        if os.getenv("OB_RUNTIME_CP"):
            import secrets
            password="Rt7@"+secrets.token_hex(16)
            sql(f"CREATE USER obreader IDENTIFIED BY '{password}'; GRANT SELECT ON grid.* TO obreader")
    if typed:
        assert sdk and follow
        sql("CREATE TABLE grid.events(id INT PRIMARY KEY,note VARCHAR(8),amount DECIMAL(12,2))")
        start("resumed")
        wait("resumed","grep -q HEARTBEAT events")
        sql("""BEGIN; INSERT INTO grid.events VALUES(3,'ignored',0); ROLLBACK;
               BEGIN; INSERT INTO grid.events VALUES(1,'',9999999999.99),(15,NULL,NULL); COMMIT;
               BEGIN; UPDATE grid.events SET note=NULL,amount=-0.01 WHERE id=1;
               DELETE FROM grid.events WHERE id=15; COMMIT;
               INSERT INTO grid.events VALUES(5,CONVERT(0xE4B8ADE69687 USING utf8mb4),1.20);
               UPDATE grid.events SET note='',amount=0.00 WHERE id=5;
               DELETE FROM grid.events WHERE id=5""")
        wait("resumed","test $(grep -c '^EVENT 7 ' events) -eq 5")
        print("PASS OceanBase SDK typed five commits",flush=True)
        return
    start("initial")
    wait("initial","grep -q '^EVENT 4 ' events" if sdk else "grep -q HEARTBEAT result")
    sql("""create database excluded;
        create table excluded.events(id int primary key,note varchar(32));
        insert into excluded.events values(1,'outside');
        create table grid.events(id int primary key,note varchar(32))
        partition by range(id)(partition a values less than(10), partition b values less than(maxvalue));
        begin;insert into grid.events values (1,'first'),(15,'second');commit;
        begin;update grid.events set note='changed' where id=1;delete from grid.events where id=15;commit;
        begin;insert into grid.events values(3,'ignored');rollback""")
    if sdk:
        sql("insert into grid.events values(5,'end')")
    initial=records("initial")
    if sdk:
        states=["","1:first,15:second","1:changed","1:changed,5:end"]
        for index,scn in enumerate(initial[0]):
            for offset in (-1,0):
                data=sql(f"SELECT COALESCE(GROUP_CONCAT(CONCAT(id,':',note) ORDER BY id),'empty') FROM grid.events AS OF SNAPSHOT {scn+offset}")
                assert data==(states[index+1+offset] or 'empty'),(index,offset,scn,data)
        print("PASS OceanBase commit SCN before and after images")
        if os.getenv("OB_RUNTIME_CP"):
            with tempfile.TemporaryDirectory() as tmp:
                port=docker("port",cid,"2881").split(":")[-1]
                data=docker("exec",cid,"cat","/tmp/initial/events").splitlines()
                frames=[x for x in data if x.startswith("EVENT ") and x.split()[1] not in ("4","8")]
                Path(tmp,"frames").write_text("\n".join(frames)+"\n")
                cp=os.environ["OB_RUNTIME_CP"]
                subprocess.run(["javac","-proc:none","-cp",cp,"-d",tmp,str(Path(__file__).with_name("OceanBaseLogProbe.java"))],check=True)
                subprocess.run(["java","-cp",tmp+os.pathsep+cp,"io.github.rivomesh.OceanBaseLogProbe",
                                port,tmp,tenant,sql("SELECT @@server_uuid")],check=True,env=dict(os.environ,OB_READER=password))
    # Request an overlap, even for an SDK that treats the lower bound as exclusive.
    start("resumed",int(initial[0][0])//1000-(1 if sdk else 0))
    assert records("resumed")==initial
    if follow:
        sql("update grid.events set note='again' where id=5; delete from grid.events where id=5")
        wait("resumed","test $(grep -c '^EVENT 7 ' events) -eq 5")
        lines=docker("exec",cid,"cat","/tmp/resumed/events").splitlines()
        tail=[line.split() for line in lines if line.startswith("EVENT ")][-6:]
        assert [int(row[1]) for row in tail]==[6,1,7,6,2,7]
        assert int(tail[5][3])>int(tail[2][3])>initial[0][-1]
        assert all(row[2]==tenant for row in tail)
        assert tail[1][-1]=="again".encode().hex() and tail[4][-2]==tail[1][-1]
        print("PASS OceanBase follow live update and delete after overlap")
    if os.getenv("OB_TASK_OUT"):
        if not follow or not os.getenv("OB_RUNTIME_CP") or not __debug__:
            raise ValueError("packaged task requires SDK follow and assertions")
        import sys
        sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"recovery"))
        from ob_live import run
        run(Path(cp).resolve(),port,tenant,sql("SELECT @@server_uuid"),password,cid,lines,Path(os.environ["OB_TASK_OUT"]))
    print("PASS OceanBase SDK tenant and row replay" if sdk else "PASS OceanBase cross-partition log replay")


if __name__=="__main__":
    rpm=Path(os.environ["OB_CDC_RPM"]).resolve()
    with tempfile.TemporaryDirectory() as directory, rpm.open("rb") as f:
        if hashlib.file_digest(f,"sha256").hexdigest()!="b388f90b86617a4b51c65f85925863845e92f3f96d4a9d8f262175d540b15594":
            raise ValueError("unexpected OceanBase CDC RPM")
        f.seek(0)
        subprocess.run(["bsdtar","-xf","-"],stdin=f,cwd=directory,check=True)
        sdk=os.environ.get("OB_CDC_SDK")
        oceanbase.main(None,Path(directory)/"home/admin/oceanbase",verify,Path(sdk).resolve() if sdk else None)
