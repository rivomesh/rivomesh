"""Search test data is seeded exclusively inside the disposable Docker service."""
import json
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from nosql import instance


def main(jar):
    options = ("-e","discovery.type=single-node","-e","DISABLE_SECURITY_PLUGIN=true",
               "-e","DISABLE_INSTALL_DEMO_CONFIG=true","-e","OPENSEARCH_JAVA_OPTS=-Xms256m -Xmx256m -XX:ActiveProcessorCount=2")
    with instance("opensearchproject/opensearch:2.19.3",9200,options=options) as (_,port):
        url = "http://127.0.0.1:"+port
        def put(path, data):
            request = urllib.request.Request(url+path, data=json.dumps(data).encode(), method="PUT",
                                             headers={"Content-Type":"application/json"})
            with urllib.request.urlopen(request, timeout=10) as response:
                return json.load(response)
        for _ in range(90):
            try:
                with urllib.request.urlopen(url,timeout=3):
                    break
            except OSError:
                time.sleep(1)
        else:
            raise RuntimeError("OpenSearch fixture unavailable")
        put("/fixture",{"settings":{"number_of_shards":1,"number_of_replicas":0},
                        "mappings":{"properties":{"label":{"type":"keyword"}}}})
        for i,label in enumerate(["match","match","large"]):
            put(f"/fixture/_doc/{i}?refresh=true",{"label":label,"text":"a"*9000 if i==2 else "short"})
        with tempfile.TemporaryDirectory() as out:
            source = Path(__file__).with_name("SearchBrowseProbe.java")
            subprocess.run(["javac","--release","21","-cp",jar,"-d",out,source],check=True)
            subprocess.run(["java","-cp",out+":"+jar,"SearchBrowseProbe",url],check=True,timeout=45)


if __name__ == "__main__":
    main(sys.argv[1])
