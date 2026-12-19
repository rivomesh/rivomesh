"""Read a retained entry by ID without touching a verification subscription."""
import json
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from nosql import docker, instance


def main(jar):
    with instance("apachepulsar/pulsar:4.0.14", 8080, "bash", "-c",
                  "bin/apply-config-from-env.py conf/standalone.conf && exec bin/pulsar standalone --no-functions-worker --no-stream-storage",
                  options=("-e", "PULSAR_MEM=-Xms128m -Xmx320m -XX:MaxDirectMemorySize=128m -XX:ActiveProcessorCount=2",
                           "-e", "PULSAR_PREFIX_advertisedAddress=127.0.0.1",
                           "-e", "PULSAR_PREFIX_allowAutoTopicCreation=false")) as (cid, port):
        url = "http://127.0.0.1:"+port
        path = "/admin/v2/persistent/public/default/fixture"

        def api(route, method="GET"):
            with urllib.request.urlopen(urllib.request.Request(url+route,method=method),timeout=5) as response:
                return json.loads(response.read() or "null")

        for _ in range(90):
            try:
                api("/admin/v2/namespaces/public/default")
                break
            except OSError:
                time.sleep(1)
        else:
            raise RuntimeError("Pulsar fixture unavailable")
        api(path,"PUT")
        docker("exec",cid,"bin/pulsar-admin","topics","create-subscription","-s","verification",
               "persistent://public/default/fixture")
        docker("exec",cid,"bin/pulsar-client","produce","persistent://public/default/fixture","-m","grid")
        position = api(path+"/lastMessageId")
        def snapshot():
            return {name:(sub["msgBacklog"],len(sub["consumers"])) for name,sub in api(path+"/stats")["subscriptions"].items()}
        before = snapshot()
        assert before == {"verification": (1,0)}, before
        with tempfile.TemporaryDirectory() as out:
            source = Path(__file__).with_name("PulsarBrowseProbe.java")
            subprocess.run(["javac","--release","21","-cp",jar,"-d",out,source],check=True)
            subprocess.run(["java","-cp",out+":"+jar,"PulsarBrowseProbe",url,
                            f"{position['ledgerId']}:{position['entryId']}"],check=True,timeout=45)
        assert before == snapshot()
        print("PASS unchanged Pulsar subscriptions, consumers and backlog")


if __name__ == "__main__":
    main(sys.argv[1])
