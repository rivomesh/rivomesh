"""Qdrant workspace against an isolated loopback collection."""
import json, sys, subprocess, time, urllib.request
from nosql import instance
from pathlib import Path

with instance("qdrant/qdrant:v1.16.3",6333) as (_,port):
    url="http://127.0.0.1:"+port
    def send(path,data,method="PUT"):
        req=urllib.request.Request(url+path,method=method,data=json.dumps(data).encode(),
                                   headers={"Content-Type":"application/json"})
        with urllib.request.urlopen(req,timeout=5) as result: assert json.load(result)["status"]=="ok"
    for _ in range(60):
        try:
            with urllib.request.urlopen(url,timeout=2): break
        except OSError: time.sleep(.25)
    send("/collections/example",{"vectors":{"size":3,"distance":"Cosine"}})
    send("/collections/example/points?wait=true",{"points":[
        {"id":1,"vector":[1,0,0],"payload":{"label":"first"}},
        {"id":2,"vector":[0,1,0],"payload":{"label":"x"*9000}},
        {"id":9007199254740993,"vector":[0,0,1],"payload":{}}]})
    send("/collections/aliases",{"actions":[{"create_alias":{"collection_name":"example","alias_name":"orders"}}]},"POST")
    from snapshot_read_http import verify
    verify(sys.argv[1],"QDRANT",url,[
        (dict(operation="describe",collection="orders"),"dimensions"),
        (dict(operation="point",collection="orders",id="1"),"payload"),
        (dict(operation="nearest",collection="orders",vector=[1,0,0]),"score")])
    subprocess.run(["java","-cp",sys.argv[1],str(Path(__file__).with_name("VectorProbe.java")),url],check=True,timeout=45)
