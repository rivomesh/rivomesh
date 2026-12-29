"""Exercise packaged task admission and the same capability rows the browser consumes."""
from controller import controller
from pathlib import Path
import json
import runpy
import subprocess
import sys
import tempfile

tests=Path(__file__).resolve().parents[2]
rel=runpy.run_path(str(tests/"relational-provider-v1.py"))
ana=runpy.run_path(str(tests/"analytical-product-v1.py"))
products={"POLARDB","PERCONA_SERVER","TIDB","OCEANBASE","GREENPLUM","CLOUDBERRY","HBASE"}
products.update(ana["ENDPOINTS"])
keyed={"OPENSEARCH","ELASTICSEARCH","APACHE_AGE","QDRANT"}
products.update(keyed)
jar=sys.argv[1]
with tempfile.TemporaryDirectory() as temp:
    folder=Path(temp)
    probe=folder/"AnalyticalProductWire.java"
    probe.write_text(ana["PROBE"])
    cases=[]
    def add(product,role,task):
        for mode in ("SNAPSHOT_ONLY","SNAPSHOT_AND_INCREMENTAL"):
            task["targets"][0]["syncMode"]=mode
            file=folder/f"{product}-{role}-{mode}.json"
            file.write_text(json.dumps(task))
            cases.append(file)
    for file in ana["fixtures"](folder):
        product,role=file.stem.split("-",1)
        if role in ("source","target"):
            add(product,role,json.loads(file.read_text()))
    for name,task in rel["configurations"]():
        product=task["source"].get("type")
        if name.endswith("-snapshot") and product in products:
            add(product,"both",task)
    hb=json.loads((folder/"GREENPLUM-source.json").read_text())
    hb["source"]=dict(type="HBASE",clusterId="test",topology="SINGLE",jdbc=dict(url="http://fixture:8080"))
    add("HBASE","source",hb)
    target=json.loads((folder/"GREENPLUM-target.json").read_text())
    target["targets"][0].update(product="HBASE",url="http://fixture:8080",metadataSchema="sync_meta",uniquePolicy="DOWNGRADE_BUSINESS")
    add("HBASE","target",target)
    for product in sorted(keyed):
        task=json.loads((folder/"GREENPLUM-target.json").read_text())
        dest=task["targets"][0]
        dest.update(product=product,url="http://fixture:9200",metadataSchema="sync_meta",uniquePolicy="DOWNGRADE_BUSINESS")
        if product=="APACHE_AGE":
            dest["url"]="jdbc:postgresql://fixture:5432/test"
            task["sourceTables"]["warehouse"]=["graph_entities"]
        if product=="QDRANT":
            dest.update(url="http://fixture:6333",qdrant={"dimensions":2})
        add(product,"target",task)
    lines=subprocess.check_output(["java","-cp",jar,str(probe),*cases],text=True).splitlines()[1:]
    assert len(lines)==len(cases)==48
    failed=[]
    for file,line in zip(cases,lines):
        value=json.loads(line)
        if not (isinstance(value,dict) and len(value["fingerprint"])==64):
            failed.append((file.name,value))
    assert not failed,failed
    print("PASS task profiles",len(cases))
with controller(jar) as (request,_):
    rows=request("/api/capabilities")
    for product in sorted(products):
        for role in ("SOURCE","SINK"):
            row,=[r for r in rows if r["id"]==product and r["role"]==role]
            assert row["status"]!="PLANNED" and row["note"] and row["noteZh"],product
            if role=="SINK" and product in keyed:
                assert row["sinkChangeProtocol"]=="KEYED_PUBLICATION_V1" and "幂等" in row["noteZh"],product
            if product in ana["ENDPOINTS"] or product=="HBASE":
                profile=row["nativeProfiles"]
                assert "SNAPSHOT" in profile, (product,role)
                if product=="STARROCKS" and role=="SINK":
                    assert row["sinkChangeProtocol"]=="SEALED_APPEND_V1"
                elif product=="HBASE" and role=="SINK":
                    assert row["sinkChangeProtocol"]=="HBASE_VERSIONED_ROWS_V1"
                    assert "STARGATE_VERSIONED_ROWS / SNAPSHOT,INCREMENTAL" in profile
                elif role!="SOURCE" or product not in {"CLOUDBERRY","CLICKHOUSE","DORIS","HIVE","STARROCKS","GBASE_8A"}:
                    assert "INCREMENTAL" in profile, (product,role)
            if role=="SOURCE" and product in {"CLICKHOUSE","HIVE","GBASE_8A","DORIS","STARROCKS"}:
                assert row.get("changeProtocol")=="PUBLISHED_APPEND_V1" and "rm_feed_head" in row["noteZh"], product
            if role=="SOURCE" and product in {"TIDB","OCEANBASE","GREENPLUM","CLOUDBERRY","HBASE"}:
                expected="HBASE_ORDERED_FEED_V1" if product=="HBASE" else "TRANSACTIONAL_OUTBOX_V1"
                assert row.get("changeProtocol")==expected,product
        print("PASS source and target",product)
