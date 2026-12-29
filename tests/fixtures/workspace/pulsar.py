"""Read a retained entry by ID without touching a verification subscription."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from controller import controller
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from message_http import verify
from message_publication import publication
from nosql import docker, instance


def verify_statistics(jar, url, path):
    """Keep real broker metadata available while selectively failing its stats endpoint."""
    class Proxy(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            route = self.path.split("?", 1)[0]
            if route == path + "/stats" and self.server.fault:
                status, data = self.server.fault, b'{"reason":"fixture"}'
            elif route in (path + "/stats", path + "/partitions"):
                with urllib.request.urlopen(url + self.path, timeout=5) as upstream:
                    status, data = upstream.status, upstream.read()
            else:
                self.send_error(404)
                return
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as proxy, controller(jar) as (request, _):
        proxy.fault = None
        thread = threading.Thread(target=proxy.serve_forever, daemon=True)
        thread.start()
        try:
            options = dict(pulsar=dict(adminUrl=f"http://127.0.0.1:{proxy.server_port}", cluster="standalone"))
            saved = request("/api/connections", dict(id="stats", name="stats", product="PULSAR",
                            endpoint="pulsar://127.0.0.1:6650", username="", roles={"SOURCE": options}), status=201)
            query = dict(revision=saved["revision"], resource=dict(kind="TOPIC",
                         name="persistent://public/default/fixture", offset=0))
            for status, expected in [(403, "FORBIDDEN"), (504, "TIMEOUT"), (404, "MISSING"), (200, None)]:
                proxy.fault = status if expected else None
                result = request("/api/v1/connections/stats/messages", query)
                fields = result["items"][0]["fields"]
                assert fields["partitions"] == "0" and result["observedAt"]
                if expected:
                    assert fields == {"partitions": "0", "statistics": expected}, fields
                else:
                    assert float(fields["messagesOutPerSecond"]) == 0 and "statistics" not in fields
                    assert result["items"][1]["fields"]["backlog"] == "1"
            print("PASS Pulsar partial stats denial, gateway timeout, missing stats and recovery")
        finally:
            proxy.shutdown()
            thread.join()


def main(jar):
    with instance("apachepulsar/pulsar:4.0.14", 8080, "bash", "-c",
                  "bin/apply-config-from-env.py conf/standalone.conf && exec bin/pulsar standalone --no-functions-worker --no-stream-storage",
                  options=("-p", "127.0.0.1:6650:6650", "-e", "PULSAR_MEM=-Xms128m -Xmx320m -XX:MaxDirectMemorySize=128m -XX:ActiveProcessorCount=2",
                           "-e", "PULSAR_PREFIX_advertisedAddress=127.0.0.1",
                           "-e", "PULSAR_PREFIX_allowAutoTopicCreation=false")) as (cid, port):
        url = "http://127.0.0.1:"+port
        path = "/admin/v2/persistent/public/default/fixture"

        def api(route, method="GET"):
            with urllib.request.urlopen(urllib.request.Request(url+route,method=method),timeout=30 if method=="PUT" else 5) as response:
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
        boundary="/admin/v2/persistent/public/default/ws-boundary"
        api(boundary,"PUT")
        docker("exec",cid,"bin/pulsar-admin","topics","create-subscription","-s","verification",
               "persistent://public/default/ws-boundary")
        with tempfile.TemporaryDirectory() as out:
            source = Path(__file__).with_name("PulsarBrowseProbe.java")
            subprocess.run(["javac","--release","21","-cp",jar,"-d",out,source],check=True)
            subprocess.run(["java","-cp",out+":"+jar,"PulsarBrowseProbe",url,
                            f"{position['ledgerId']}:{position['entryId']}"],check=True,timeout=45)
        boundary_stats=api(boundary+"/stats")["subscriptions"]
        assert list(boundary_stats)==["verification"]
        assert boundary_stats["verification"]["msgBacklog"]==3 and not boundary_stats["verification"]["consumers"]
        verify_statistics(jar, url, path)
        verify(jar,"PULSAR","pulsar://127.0.0.1:6650",dict(pulsar=dict(adminUrl=url,cluster="standalone")),
               dict(topic="persistent://public/default/fixture",partition=0,
                    position=f"{position['ledgerId']}:{position['entryId']}",limit=1),[4])
        topic="persistent://public/default/ws-publish"
        publish_path="/admin/v2/persistent/public/default/ws-publish"
        api(publish_path,"PUT")
        docker("exec",cid,"bin/pulsar-admin","topics","create-subscription","-s","verification",topic)
        docker("exec",cid,"bin/pulsar-client","produce",topic,"-m","seed")
        publication(jar,"PULSAR","pulsar://127.0.0.1:6650",
                    dict(pulsar=dict(adminUrl=url,cluster="standalone")),topic,"0")
        stats=api(publish_path+"/stats")["subscriptions"]
        assert list(stats)==["verification"] and stats["verification"]["msgBacklog"]==5
        assert not stats["verification"]["consumers"]
        for index in range(2,6):
            with urllib.request.urlopen(url+publish_path+"/subscription/verification/position/"+str(index),timeout=5) as response:
                assert response.read()=="隔离测试".encode()
        print("PASS Pulsar independent retained payload readback")
        partitioned=topic+"-split"
        docker("exec",cid,"bin/pulsar-admin","topics","create-partitioned-topic",partitioned,"-p","2")
        paths=[publish_path+"-split-partition-"+str(i) for i in range(2)]
        for index in range(2):
            physical=partitioned+"-partition-"+str(index)
            docker("exec",cid,"bin/pulsar-admin","topics","create-subscription","-s","verification",physical)
            docker("exec",cid,"bin/pulsar-client","produce",physical,"-m","seed")
        def backlog():
            return [api(route+"/stats")["subscriptions"]["verification"]["msgBacklog"] for route in paths]
        assert backlog()==[1,1]
        publication(jar,"PULSAR","pulsar://127.0.0.1:6650",
                    dict(pulsar=dict(adminUrl=url,cluster="standalone")),partitioned,"1")
        assert backlog()==[1,5]
        print("PASS Pulsar explicit partition isolation")
        assert before == snapshot()
        print("PASS unchanged Pulsar subscriptions, consumers and backlog")


if __name__ == "__main__":
    main(sys.argv[1])
