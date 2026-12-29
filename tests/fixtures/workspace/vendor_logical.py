"""Probe logical decoding in disposable vendor images, with no host port."""
from pathlib import Path
import os
import sys
from nosql import docker,instance
import secrets
import subprocess
import tempfile
import time

tests=Path(__file__).resolve().parents[2]



def fields(payload):
    """Minimal wire reader for the two scalar wire types observed in this fixture."""
    cursor=iter(payload)
    def integer(byte):
        value=byte&127
        for shift in range(7,71,7):
            if byte<128:
                return value
            byte=next(cursor)
            value|=(byte&127)<<shift
        raise ValueError("oversized varint")
    result={}
    for byte in cursor:
        key=integer(byte)
        assert key>>3 and key&7 in (0,2)
        value=integer(next(cursor))
        if key&7==2:
            assert value<=len(payload)
            value=bytes(next(cursor) for _ in range(value))
        result.setdefault(key>>3,[]).append(value)
    return result


def decoderbufs(frames):
    messages=[fields(bytes.fromhex(line)) for line in frames.splitlines()]
    assert len(messages)%2==0
    def image(cells):
        if not cells:
            return None
        key,note=map(fields,cells)
        assert key[1]==[b"id"] and key[2]==[23] and note[1]==[b"note"] and note[2]==[1043]
        return key[4][0],note[9][0].decode("utf8")
    for row,commit in zip(messages[::2],messages[1::2]):
        assert row[1]==commit[1] and commit[9]==[1] and row[10][0]<commit[10][0]
        assert row[3]==[b"public"] and row[4]==[b"test_log"]
        yield (commit[10][0],("INSERT","UPDATE","DELETE")[row[5][0]],
               image(row.get(7)),image(row.get(6)))


def mppdb(frames):
    import re,json
    lines=frames.splitlines()
    assert len(lines)%3==0
    for begin,body,commit in zip(lines[::3],lines[1::3],lines[2::3]):
        tx=re.fullmatch(r"BEGIN (\d+)",begin)[1]
        csn=re.fullmatch(r"COMMIT "+tx+r" \(at [^)]+\) CSN (\d+)",commit)[1]
        row=json.loads(body)
        assert row["table_name"]=="public.test_log"
        def image(prefix):
            if not row[prefix+"_name"]:
                assert not row[prefix+"_val"] and not row[prefix+"_type"]
                return None
            assert row[prefix+"_name"]==["id","note"]
            assert row[prefix+"_type"]==["integer","character varying"]
            key,note=row[prefix+"_val"]
            assert re.fullmatch(r"'(?:[^'\\]|'')*'",note)
            return int(key),note[1:-1].replace("''","'")
        yield int(csn),row["op_type"],image("old_keys"),image("columns")


def mirror(path,changes,interrupt=False):
    import sqlite3
    from contextlib import closing
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS mirror(id INTEGER PRIMARY KEY,note TEXT);
            CREATE TABLE IF NOT EXISTS progress(seq INTEGER);
            INSERT INTO progress SELECT 0 WHERE NOT EXISTS(SELECT 1 FROM progress);
        """)
        for seq,op,before,after in changes:
            with db:
                if seq<=db.execute("SELECT seq FROM progress").fetchone()[0]:
                    continue
                if before:
                    assert db.execute("DELETE FROM mirror WHERE id=? AND note=?",before).rowcount==1
                if after:
                    db.execute("INSERT INTO mirror VALUES(?,?)",after)
                if op=="DELETE" and interrupt:
                    db.rollback()
                    break
                db.execute("UPDATE progress SET seq=?",(seq,))
        return db.execute("SELECT * FROM mirror").fetchall(),db.execute("SELECT seq FROM progress").fetchone()[0]


def probe(product,image,volume,client):
    env=dict(os.environ,DB_PASSWORD="Aa7@"+secrets.token_hex(16))
    def run(*args,data=None):
        return subprocess.run(["docker",*args],env=env,input=data,capture_output=True,text=True,timeout=40)
    port=54321 if product=="kingbase" else 5432
    script=(tests/product/"start.sh").read_text()
    if product=="kingbase":
        script=script.replace("-p 54321 -c", "-p 54321 -c wal_level=logical -c max_replication_slots=5 -c")
    else:
        script=script.replace("port = 5432","port = 5432\nwal_level = logical\nmax_replication_slots = 5")
        # This local-only probe uses the initialization owner. Do not race the JDBC
        # bootstrap account creation with the mandatory first-login rotation.
        script=script.split('gbased -D "$data" -M primary &')[0]+'exec gbased -D "$data" -M primary\n'
    with tempfile.TemporaryDirectory() as folder:
        fixture=Path(folder)/"start.sh"
        fixture.write_text(script)
        fixture.chmod(0o644)
        process=run("run","--pull=never","-d","--memory=2600m","--shm-size=512m","--cpus=2","-e","DB_PASSWORD", "-p",f"127.0.0.1::{port}",
                    "-v",f"{fixture}:/fixture/start.sh:ro","-v",volume,"--entrypoint","/bin/bash",image,"/fixture/start.sh")
        process.check_returncode()
        cid=process.stdout.strip()
        def sql(query):
            return run("exec","-i",cid,*client.split(),"-v","ON_ERROR_STOP=1",data=query+";\n")
        try:
            for _ in range(180):
                ready=sql("SELECT 1")
                if product=="gbase8c" and "ALTER ROLE" in ready.stderr:
                    new_password="Zx8@"+secrets.token_hex(9)
                    reset=sql("ALTER ROLE omm PASSWORD '"+new_password+"'")
                    if reset.returncode:
                        raise RuntimeError(reset.stderr.replace(new_password,"***")[:180])
                    continue
                if ready.stdout.strip()=="1":
                    break
                if run("inspect","-f","{{.State.Running}}",cid).stdout.strip()!="true":
                    raise RuntimeError(product+" failed startup")
                time.sleep(1)
            assert sql("SHOW wal_level").stdout.strip()=="logical"
            assert sql("CREATE TABLE public.test_log(id int primary key, note varchar(64))").returncode==0
            sql("ALTER TABLE public.test_log REPLICA IDENTITY FULL").check_returncode()
            if product=="gbase8c" and "--pipeline" in sys.argv:
                secret="Aa7@"+secrets.token_hex(12)
                created=sql("CREATE USER slot_reader WITH LOGIN SYSADMIN PASSWORD '"+secret+"'")
                if created.returncode:
                    raise RuntimeError(created.stderr.replace(secret,"***")[:200])
                env["DB_PASSWORD"]=secret
            for plugin in (("decoderbufs",) if product=="kingbase" else ("mppdb_decoding","sql_decoding","pgoutput")):
                result=sql(f"SELECT * FROM pg_create_logical_replication_slot('fixture','{plugin}')")
                if result.returncode:
                    print(product,plugin,result.stderr[:180])
                    continue
                print(product,plugin,"slot created")
                if plugin=="pgoutput":
                    raise RuntimeError("binary publication probe required")
                for query in ("INSERT INTO public.test_log VALUES(1,'first')",
                              "UPDATE public.test_log SET note='中文' WHERE id=1",
                              "DELETE FROM public.test_log WHERE id=1"):
                    sql(query).check_returncode()
                def read(mode):
                    if product=="kingbase":
                        result=sql(f"SELECT encode(data,'hex') FROM pg_logical_slot_{mode}_binary_changes('fixture',NULL,NULL)")
                    else:
                        result=sql(f"SELECT data FROM pg_logical_slot_{mode}_changes('fixture',NULL,NULL)")
                    if result.returncode:
                        raise RuntimeError(result.stderr[:250])
                    return result.stdout.strip()
                frames=read("peek")
                decode=decoderbufs if product=="kingbase" else mppdb
                changes=list(decode(frames))
                assert [c[1:] for c in changes]==[
                    ("INSERT",None,(1,"first")),
                    ("UPDATE",(1,"first"),(1,"中文")),
                    ("DELETE",(1,"中文"),None)]
                assert changes[0][0]<changes[1][0]<changes[2][0]
                path=Path(folder)/"mirror.db"
                assert mirror(path,changes,True)==([(1,"中文")],changes[1][0])
                for _ in range(2):
                    replay=list(decode(read("peek")))
                    assert replay==changes
                    assert mirror(path,replay)==([],changes[2][0])
                assert frames==read("get") and not read("peek")
                print("PASS",product,plugin,"full before images, rollback, offline replay, delete and acknowledgement")
                if "--pipeline" in sys.argv:
                    cp=sys.argv[sys.argv.index("--pipeline")+1]
                    if product=="gbase8c":
                        code,route,driver,user,database="GBASE_8C","GBASE8C_MPPDB_V1","gbase8c","slot_reader","postgres"
                    else:
                        code,route,driver,user,database="KINGBASE","KINGBASE_DECODERBUFS_V1","kingbase8","system","test"
                    hostport=docker("port",cid,str(port)).split(":")[-1]
                    if "--same-product" in sys.argv:
                        sys.path.insert(0,str(tests/"fidelity/release"))
                        from slots import verify
                        return verify(cp,sys.argv[sys.argv.index("--same-product")+1],code,route,driver,user,database,hostport,sql,env)
                    with tempfile.TemporaryDirectory() as state, instance("postgres:17.12",5432,
                            options=("-e","POSTGRES_PASSWORD"),env=dict(env,POSTGRES_PASSWORD=env["DB_PASSWORD"])) as (pg,dest):
                        for _ in range(60):
                            try:
                                docker("exec",pg,"pg_isready","-U","postgres","-h","127.0.0.1")
                                break
                            except subprocess.CalledProcessError:
                                time.sleep(1)
                        subprocess.run(["javac","-proc:none","-cp",cp,"-d",state,Path(__file__).with_name("VendorSlotPipeline.java")],check=True)
                        subprocess.run(["java","-cp",state+os.pathsep+cp,"io.github.rivomesh.VendorSlotPipeline",
                                        f"jdbc:{driver}://127.0.0.1:{hostport}/{database}",f"jdbc:postgresql://127.0.0.1:{dest}/postgres",
                                        state,code,route,user,database],env=dict(env,POSTGRES_PASSWORD=env["DB_PASSWORD"]),timeout=100,check=True)
                return
            raise RuntimeError(product+" logical plugin unavailable")
        finally:
            run("rm","-fv",cid).check_returncode()


if __name__=="__main__":
    import sys
    if "kingbase" in sys.argv:
        probe("kingbase","kingbase_v009r001c001b0025_single_arm:v1","/home/kingbase/userdata",
              "/home/kingbase/install/kingbase/bin/ksql -qXAt -U system -p 54321 -d test")
    if "gbase8c" in sys.argv:
        probe("gbase8c","pgadapter-gbase8c-fixture:v6-s1.3.0b19","/var/lib/gbase8c","gsql -qAt -U omm -p 5432 -d postgres")
