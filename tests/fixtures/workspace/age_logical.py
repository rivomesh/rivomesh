"""Read real pgoutput frames for AGE graph labels. No access to configured connections."""
import json
import tempfile
import sys
from pathlib import Path
import os
import secrets
import subprocess
import time
from nosql import instance, docker


def decode(frames):
    relations = {}
    events = []
    for raw in frames.splitlines():
        data = bytes.fromhex(raw)
        kind = chr(data[0])
        if kind in ("B","C"):
            events.append(kind)
            continue
        oid = data[1:5]
        if kind == "Y":
            namespace, typename, tail = data[5:].split(b"\0")
            assert namespace==b"ag_catalog" and typename in (b"agtype",b"graphid") and not tail
            continue
        if kind == "R":
            schema, label, rest = data[5:].split(b"\0", 2)
            assert schema == b"demo" and rest[:1] == b"f"
            relations[oid] = label.decode()
            continue
        assert kind in "IUD", kind
        data = data[5:]
        images = {}
        while data:
            side = chr(data[0])
            assert side in "ON" and side not in images
            fields = int.from_bytes(data[1:3], "big")
            data = data[3:]
            row = []
            for _ in range(fields):
                assert data[:1] == b"t"
                length = int.from_bytes(data[1:5], "big")
                row.append(data[5:5+length].decode())
                data = data[5+length:]
            images[side] = (*map(int,row[:-1]),json.loads(row[-1]))
        events.append((kind,relations[oid],images))
    return events


jar=Path(sys.argv[1]).resolve() if len(sys.argv)>1 else None
password=secrets.token_hex(20)
with tempfile.TemporaryDirectory() as directory, instance("apache/age:release_PG16_1.6.0",5432,"postgres","-c","wal_level=logical",
              options=("-e","POSTGRES_PASSWORD"),env=dict(os.environ,POSTGRES_PASSWORD=password)) as (cid,port):
    def sql(query):
        try:
            return docker("exec",cid,"psql","-XqAt","-U","postgres","-v","ON_ERROR_STOP=1","-c",
                          "LOAD 'age'; SET search_path=ag_catalog,public; "+query)
        except subprocess.CalledProcessError as error:
            raise RuntimeError(error.stderr) from error

    for _ in range(60):
        try:
            docker("exec",cid,"pg_isready","-U","postgres","-h","127.0.0.1")
            break
        except subprocess.CalledProcessError:
            time.sleep(1)
    docker("exec",cid,"psql","-U","postgres","-v","ON_ERROR_STOP=1","-c","CREATE EXTENSION IF NOT EXISTS age")
    sql("""SELECT create_graph('demo');
           SELECT create_vlabel('demo','Person');
           SELECT create_elabel('demo','Knows');
           ALTER TABLE demo."Person" REPLICA IDENTITY FULL;
           ALTER TABLE demo."Knows" REPLICA IDENTITY FULL;
           CREATE PUBLICATION fixture FOR TABLE demo."Person",demo."Knows";""")
    def cypher(query):
        sql("SELECT * FROM cypher('demo',$$ "+query+" $$) AS (v agtype)")
    cypher("CREATE (:Person {name:'seed'})")
    # Quiescent baseline, private mirror outside the publication.
    sql("""CREATE TABLE public.mirror(label text, id bigint, image jsonb, PRIMARY KEY(label,id));
           CREATE TABLE public.progress(singleton boolean PRIMARY KEY CHECK(singleton), pos numeric NOT NULL);
           INSERT INTO public.progress VALUES(true,0);
           INSERT INTO public.mirror SELECT 'Person',id::text::bigint,
              jsonb_build_array(id::text::bigint,properties::text::jsonb) FROM demo."Person";""")
    sql("SELECT pg_create_logical_replication_slot('probe','pgoutput')")
    cypher("CREATE (:Person {name:'one'})-[:Knows]->(:Person {name:'two'})")
    cypher("MATCH (v:Person {name:'one'}) SET v.name='中文'")
    cypher("MATCH (v:Person {name:'中文'}) DETACH DELETE v")
    def read(action):
        return sql("SELECT encode(data,'hex') FROM pg_logical_slot_"+action+
                   "_binary_changes('probe',NULL,NULL,'proto_version','1','publication_names','fixture')")
    frames = read("peek")
    if jar:
        root=Path(directory)
        (root/"frames").write_text(frames)
        (root/"labels").write_text(sql("SELECT oid::text||'='||relname FROM pg_class WHERE relnamespace='demo'::regnamespace AND relkind='r'"))
    assert frames and frames == read("peek")
    events = decode(frames)
    assert [e if isinstance(e,str) else e[0] for e in events] == list("BIIICBUCBDDC"), events
    nodes = {e[2]["N"][0] for e in events[1:4] if e[1]=="Person"}
    edge, = [e[2]["N"] for e in events[1:4] if e[1]=="Knows"]
    assert nodes == set(edge[1:3])
    update = events[6][2]
    assert update["O"][-1]["name"] == "one" and update["N"][-1]["name"] == "中文"
    assert {e[1]:e[2]["O"] for e in events[9:11]} == {"Person":update["N"], "Knows":edge}
    def apply(batch,interrupt=False):
        decoded=iter(event for event in decode(batch) if not isinstance(event,str))
        transactions=[]
        changes=None
        for line in batch.splitlines():
            raw=bytes.fromhex(line)
            if raw[:1]==b"B":
                assert changes is None and len(raw)==21
                begin=int.from_bytes(raw[1:9],"big")
                changes=[]
            elif raw[:1]==b"C":
                assert len(raw)==26 and int.from_bytes(raw[2:10],"big")==begin
                end=int.from_bytes(raw[10:18],"big")
                assert end>begin and (not transactions or end>transactions[-1][0])
                transactions.append((end,changes))
                changes=None
            elif raw[:1] in (b"I",b"U",b"D"):
                changes.append(next(decoded))
        assert changes is None and next(decoded,None) is None
        for seq,(end,changes) in enumerate(transactions):
            commands=[]
            for kind,label,images in changes:
                assert label in ("Person","Knows")
                def literal(row):
                    return "convert_from(decode('"+json.dumps(row).encode().hex()+"','hex'),'UTF8')::jsonb"
                if kind in ("D","U"):
                    old=images["O"]
                    commands.append(f"DELETE FROM public.mirror WHERE label='{label}' AND id={old[0]} AND image={literal(old)};"
                                    "IF NOT FOUND THEN RAISE EXCEPTION 'missing before image'; END IF;")
                if kind in ("I","U"):
                    new=images["N"]
                    commands.append(f"INSERT INTO public.mirror VALUES ('{label}',{new[0]},{literal(new)});")
            stop=interrupt and seq==2
            sql(f"""BEGIN;
                DO $mirror$ BEGIN
                IF (SELECT pos FROM public.progress FOR UPDATE)<{end} THEN
                    {" ".join(commands)}
                    UPDATE public.progress SET pos={end};
                END IF;
                END $mirror$;
                {"ROLLBACK" if stop else "COMMIT"};""")
            if stop:
                return
        assert sql("SELECT pos FROM public.progress")==str(transactions[-1][0])

    for interrupted in (True,False,False):
        batch=read("peek")
        assert frames==batch
        apply(batch,interrupted)
        if interrupted:
            assert sql("SELECT count(*) FROM public.mirror")=="4"
        else:
            assert sql("""SELECT string_agg(image->1->>'name',',' ORDER BY image->1->>'name')
                       FROM public.mirror""")=="seed,two"
            assert sql("SELECT count(*) FROM public.mirror")=="2"
    assert frames==read("get") and not read("peek")
    print("PASS AGE pgoutput vertex, edge, agtype, update, cascade delete, replay and acknowledgement")

    if jar:
        here=Path(__file__).resolve().parent
        subprocess.run(["javac","-proc:none","-cp",jar,"-d",root,here/"AgeDecodeProbe.java",here/"AgeSourceProbe.java",here/"AgePipeline.java"],check=True)
        cp=str(root)+os.pathsep+str(jar)
        subprocess.run(["java","-cp",cp,"io.github.rivomesh.age.AgeDecodeProbe",root],check=True)
        subprocess.run(["java","-cp",cp,
                        "io.github.rivomesh.age.AgeSourceProbe",f"jdbc:postgresql://127.0.0.1:{port}/postgres"],
                       check=True,timeout=45,env=dict(os.environ,POSTGRES_PASSWORD=password))

        with instance("postgres:17.12",5432,options=("-e","POSTGRES_PASSWORD"),
                      env=dict(os.environ,POSTGRES_PASSWORD=password)) as (target,pg):
            for _ in range(60):
                try:
                    docker("exec",target,"pg_isready","-U","postgres","-h","127.0.0.1")
                    break
                except subprocess.CalledProcessError:
                    time.sleep(1)
            subprocess.run(["java","-cp",cp,"io.github.rivomesh.AgePipeline",
                            f"jdbc:postgresql://127.0.0.1:{port}/postgres",
                            f"jdbc:postgresql://127.0.0.1:{pg}/postgres",root],
                           check=True,timeout=95,env=dict(os.environ,POSTGRES_PASSWORD=password))
