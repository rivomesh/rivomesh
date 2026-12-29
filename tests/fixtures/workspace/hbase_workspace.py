"""Exercise historical cell lookup against disposable Stargate, including tenant revocation."""
import json
import sys
import time
import urllib.request
from nosql import instance
from snapshot_read_http import verify

with instance("harisekhon/hbase:2.1", 8080, options=("--memory=2g",)) as (_, port):
    url = "http://127.0.0.1:" + port

    def put(path, data):
        req = urllib.request.Request(url + path, json.dumps(data).encode(),
                                     {"Content-Type": "application/json"}, method="PUT")
        with urllib.request.urlopen(req, timeout=10) as response:
            assert response.status in (200, 201)

    for attempt in range(90):
        try:
            put("/events/schema", dict(name="events", ColumnSchema=[dict(name="f", VERSIONS=3)]))
            break
        except OSError:
            if attempt == 89:
                raise
            time.sleep(1)
    put("/events/k", {"Row": [{"key": "aw==", "Cell": [
        {"column": "Zjp4", "timestamp": 1714000000000, "$": "/wA="},
        {"column": "Zjp4", "timestamp": 1714000000001, "$": "AQ=="}]}]})
    row = dict(operation="get", table="events", row="k")
    verify(sys.argv[1], "HBASE", url, [
        (dict(operation="families", table="events"), "family"),
        (row, "value_base64"),
        (row | dict(timestamp=1714000000000), "timestamp"),
        (row | dict(timestamp=1714000000000, family="f"), "timestamp")])
    import subprocess
    from pathlib import Path
    put("/rm_orders/schema",dict(name="rm_orders",ColumnSchema=[dict(name="rm")]))
    subprocess.run(["java","-cp",sys.argv[1],str(Path(__file__).with_name("HBasePublicationProbe.java")),url],
                   check=True,timeout=60)
    import base64
    def encoded(value):
        return base64.b64encode(value.encode()).decode()
    put("/rm_cdc_events/schema",dict(name="rm_cdc_events",ColumnSchema=[dict(name="rm")]))
    def event(key,sequence,**fields):
        content=json.dumps(dict(epoch="run",sequence=sequence,**fields))
        put("/rm_cdc_events/"+key,{"Row":[{"key":encoded(key),"Cell":[{"column":encoded("rm:data"),"$":encoded(content)}]}]})
    a,b=([dict(column_base64="Zjp4",value_base64=encoded(v),timestamp=1)] for v in ("old","new"))
    import tempfile
    event("head",0)
    with tempfile.TemporaryDirectory() as directory:
        ready = Path(directory)/"ready"
        subprocess.run(["javac","-proc:none","-cp",sys.argv[1],"-d",directory,
                        str(Path(__file__).with_name("HBaseFeedProbe.java"))],check=True)
        with subprocess.Popen(["java","-cp",directory+":"+sys.argv[1],"HBaseFeedProbe",
                               url,str(ready)],stdin=subprocess.PIPE) as probe:
            try:
                for _ in range(600):
                    if ready.exists() or probe.poll() is not None:
                        break
                    time.sleep(.1)
                assert ready.exists(), "Snapshot did not complete"
                event("run-1",1,row_key="aw==",before=None,after=a)
                event("run-2",2,row_key="aw==",before=a,after=b)
                event("run-3",3,row_key="aw==",before=b,after=None)
                event("head",4)
                probe.communicate(b"1",timeout=60)
                assert probe.returncode == 0
            finally:
                if probe.poll() is None:
                    probe.kill()
