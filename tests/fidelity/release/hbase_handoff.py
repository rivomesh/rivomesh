"""Run only inside the disposable WalProbe fixture. Never address a configured cluster."""
import base64
import json
import os
from pathlib import Path
import subprocess
import urllib.request
from matrix import digest


def run(root, cid, url, probe, docker, current, old):
    if digest(current)==digest(old):
        raise ValueError("two builds required")
    print("candidate",digest(current),"previous",digest(old),flush=True)
    print("image",docker("inspect","-f","{{.Image}}",cid),"plugin",digest(root/"wal.jar"),flush=True)
    subprocess.run(["javac","-proc:none","-cp",current,"-d",root,Path(__file__).with_name("HBaseHandoff.java")],check=True)

    def put(path, obj):
        req=urllib.request.Request(url+path,json.dumps(obj).encode(),{"Content-Type":"application/json"},method="PUT")
        with urllib.request.urlopen(req,timeout=20) as res:
            if res.status not in (200,201):
                raise RuntimeError(res.status)

    def b64(data):
        return base64.b64encode(data.encode()).decode()

    def row(path,key,column,value):
        put(path+key,dict(Row=[dict(key=b64(key),Cell=[{"column":b64(column),"$":b64(value)}])]))

    for route,table,count in [("APPEND_FEED","events",3),("WAL_REPLICATION","orders",5)]:
        path="/rm_cdc_"+table+"/"
        checkpoint=root/(route+".json")
        def step(jar,stage):
            print("candidate" if jar==current else "previous",stage,flush=True)
            subprocess.run(["java","-ea","-cp",str(root)+os.pathsep+str(jar),"HBaseHandoff",
                            url,route,checkpoint,str(stage)],check=True,timeout=60)

        def event(key,doc):
            row(path,key,"rm:data",json.dumps(doc))

        if table=="events":
            for name,family in [("events","f"),("rm_cdc_events","rm")]:
                put("/"+name+"/schema",dict(name=name,ColumnSchema=[dict(name=family)]))
            row("/events/","seed","f:x","seed")
            event("head",dict(epoch="run",sequence=0))
        step(old,"seed")
        a,b=([dict(column_base64=b64("f:x"),value_base64=b64(v),timestamp=t)] for t,v in [(1,"old"),(2,"new")])
        if table=="orders":
            probe("changes")
        else:
            for n,(before,after) in enumerate([(None,a),(a,b),(b,None)],1):
                event("run-"+str(n),dict(epoch="run",sequence=n,row_key=b64("k"),before=before,after=after))
            event("head",dict(epoch="run",sequence=3))
        for n in range(1,count+1):
            step(current if n%2 else old,n)
        with urllib.request.urlopen(urllib.request.Request(url+path+"head",headers={"Accept":"application/json"}),timeout=15) as res:
            head=json.loads(base64.b64decode(json.load(res)["Row"][0]["Cell"][0]["$"]))
        if head["sequence"]!=count:
            raise AssertionError(head)
        head["sequence"]+=1
        if table=="orders":
            head["wal"]+=1
        before=checkpoint.read_bytes()
        event(head["epoch"]+"-"+str(count+1),dict(head,row_key=b64("k"),before=None,
              after=[a[0],dict(a[0],value_base64=b64("conflict"))]))
        event("head",head)
        step(current,"conflict")
        if checkpoint.read_bytes()!=before:
            raise AssertionError("advanced checkpoint")
