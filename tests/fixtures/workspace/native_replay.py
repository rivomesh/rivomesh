"""Destructive readback tests on disposable containers only."""
import json
import subprocess
import sys
import tempfile
from urllib.request import urlopen, Request
from verify_capture import ready, postgres, HERE
from nosql import docker, instance


def run(home, product, url, read):
    with subprocess.Popen(["java","-cp",home+":"+sys.argv[1],"NativeReplayProbe",product,url],
                          stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True) as child:
        try:
            for n in (1,2,3):
                line=child.stdout.readline().strip()
                assert line=="READBACK "+str(n), line
                assert read()==(None if n==3 else n),n
                child.stdin.write("OK\n")
                child.stdin.flush()
            assert child.wait(timeout=20)==0
        finally:
            if child.poll() is None:
                child.kill()
        print("PASS",product,"insert, update, delete and lost ack recovery",flush=True)


def test(home, product):
    if product=="APACHE_AGE":
        with instance("apache/age:release_PG16_1.6.0",5432,options=("-e","POSTGRES_PASSWORD=testAge")) as (cid,port):
            postgres(cid)
            def sql(q):
                return docker("exec",cid,"psql","-At","-U","postgres","-v","ON_ERROR_STOP=1","-c",q)
            sql("CREATE EXTENSION IF NOT EXISTS age")
            def read():
                value=sql('''SELECT properties::text FROM demo."Person"''')
                return json.loads(value)["revision"] if value else None
            run(home,product,f"jdbc:postgresql://127.0.0.1:{port}/postgres",read)
    elif product=="QDRANT":
        with instance("qdrant/qdrant:v1.16.3",6333) as (_,port):
            url="http://127.0.0.1:"+port
            ready(lambda:urlopen(url+"/readyz",timeout=2).read())
            def read():
                req=Request(url+"/collections/demo__orders/points",b'{"ids":[1],"with_payload":true}',{"Content-Type":"application/json"})
                rows=json.load(urlopen(req,timeout=5))["result"]
                return rows[0]["payload"]["revision"] if rows else None
            run(home,product,url,read)
    else:
        elastic=product=="ELASTICSEARCH"
        image="docker.elastic.co/elasticsearch/elasticsearch:8.17.4" if elastic else "opensearchproject/opensearch:2.19.3"
        options=("--memory=1600m","-e","discovery.type=single-node")
        options+=(("-e","xpack.security.enabled=false","-e","ES_JAVA_OPTS=-Xms512m -Xmx512m") if elastic else
                  ("-e","DISABLE_SECURITY_PLUGIN=true","-e","DISABLE_INSTALL_DEMO_CONFIG=true","-e","OPENSEARCH_JAVA_OPTS=-Xms384m -Xmx384m -XX:ActiveProcessorCount=2"))
        with instance(image,9200,options=options) as (_,port):
            url="http://127.0.0.1:"+port
            ready(lambda:urlopen(url+"/_cluster/health?wait_for_status=yellow",timeout=2).read())
            def read():
                rows=json.load(urlopen(url+"/demo__orders/_search",timeout=5))["hits"]["hits"]
                assert len(rows)<=1
                return rows[0]["_source"]["revision"] if rows else None
            run(home,product,url,read)


if __name__=="__main__":
    with tempfile.TemporaryDirectory() as home:
        subprocess.run(["javac","-proc:none","--release","21","-cp",sys.argv[1],"-d",home,
                        HERE/"NativeReplayProbe.java",HERE/"StarRocksAppendProbe.java"],check=True)
        for product in sys.argv[2:] or ["QDRANT","APACHE_AGE","ELASTICSEARCH","OPENSEARCH"]:
            test(home,product)
