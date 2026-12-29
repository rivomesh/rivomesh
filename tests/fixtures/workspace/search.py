"""Search test data is seeded exclusively inside the disposable Docker service."""
import base64
import os
import secrets
import json
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from nosql import instance


def main(jar):
    password = "Aa1!" + secrets.token_hex(20)
    user_password = "Bb2!" + secrets.token_hex(20)
    options = ("-e","discovery.type=single-node","-e","OPENSEARCH_INITIAL_ADMIN_PASSWORD",
               "-e","plugins.security.ssl.http.enabled=false",
               "-e","OPENSEARCH_JAVA_OPTS=-Xms256m -Xmx256m -XX:ActiveProcessorCount=2")
    with instance("opensearchproject/opensearch:2.19.3",9200,options=options,
                  env=os.environ|{"OPENSEARCH_INITIAL_ADMIN_PASSWORD":password}) as (_,port):
        url = "http://127.0.0.1:"+port
        headers = {"Authorization":"Basic "+base64.b64encode(("admin:"+password).encode()).decode(),
                   "Content-Type":"application/json"}
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        def put(path, data):
            request = urllib.request.Request(url+path, data=json.dumps(data).encode(), method="PUT",
                                             headers=headers)
            with opener.open(request, timeout=10) as response:
                return json.load(response)
        for _ in range(90):
            try:
                with opener.open(urllib.request.Request(url,headers=headers),timeout=3):
                    break
            except OSError:
                time.sleep(1)
        else:
            raise RuntimeError("OpenSearch fixture unavailable")
        put("/fixture",{"settings":{"number_of_shards":1,"number_of_replicas":0},
                        "mappings":{"properties":{"label":{"type":"keyword"}}}})
        put("/privatefixture",{"settings":{"number_of_shards":1,"number_of_replicas":0}})
        security = "/_plugins/_security/api/"
        put(security+"roles/fixture_read",{"cluster_permissions":["cluster:monitor/main"],
                "index_permissions":[{"index_patterns":["fixture"],"allowed_actions":["read","indices:admin/mappings/get","indices:admin/get","indices:monitor/stats"]}]})
        put(security+"internalusers/fixture_reader",{"password":user_password})
        put(security+"rolesmapping/fixture_read",{"users":["fixture_reader"]})
        for i,label in enumerate(["match","match","large"]):
            put(f"/fixture/_doc/{i}?refresh=true",{"label":label,"text":"a"*9000 if i==2 else "short"})
        put("/fixture/_alias/visible",{"filter":{"term":{"label":"match"}}})
        with tempfile.TemporaryDirectory() as out:
            subprocess.run(["java","-cp",jar,Path(__file__).with_name("SearchAliasProbe.java"),url],
                           env=os.environ|{"SEARCH_FIXTURE_SECRET":password},check=True,timeout=40)
        from snapshot_read_http import verify
        verify(jar,"OPENSEARCH",url,[
            (dict(operation="resolve",index="fixture"),"uuid"),
            (dict(operation="document",index="fixture",id="0"),"_primary_term")],"fixture_reader",user_password)
        editor_password = "Cc3!" + secrets.token_hex(20)
        put(security+"roles/fixture_edit",{"cluster_permissions":["indices:data/write/bulk"],
            "index_permissions":[{"index_patterns":["fixture"],"allowed_actions":["read","write","indices:admin/get"]}]})
        put(security+"internalusers/fixture_editor",{"password":editor_password})
        put(security+"rolesmapping/fixture_edit",{"users":["fixture_editor"]})
        with tempfile.TemporaryDirectory() as out:
            subprocess.run(["javac","--release","21","-proc:none","-cp",jar,"-d",out,
                            Path(__file__).with_name("SearchChangeProbe.java")],check=True)
            subprocess.run(["java","-cp",out+":"+jar,"io.github.rivomesh.cdc.SearchChangeProbe",url],
                           env=os.environ|{"GRID_EDITOR":editor_password},check=True,timeout=40)
            source = Path(__file__).with_name("SearchBrowseProbe.java")
            subprocess.run(["javac","--release","21","-cp",jar,"-d",out,source],check=True)
            subprocess.run(["java","-cp",out+":"+jar,"SearchBrowseProbe",url],check=True,timeout=45,
                           env=os.environ|{"RM_SEARCH_PASSWORD":user_password})


if __name__ == "__main__":
    main(sys.argv[1])
