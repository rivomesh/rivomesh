import base64
import sys,os,subprocess,secrets,contextlib
from pathlib import Path
from urllib.request import Request,urlopen
root=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(root),str(root/'fixtures/workspace')]
from verify_capture import instance,ready,docker
from broker_source_fixture import reserve_port
from pulsar_fixture import IMAGE,COMMAND,MEMORY,environment

@contextlib.contextmanager
def broker(image,ports,env,mem,*cmd):
    cid=docker("run","-d","--pull=never","--memory",mem,
        *(v for p,q in ports for v in ("-p",f"127.0.0.1:{p}:{q}")),
        *(v for k,w in env.items() for v in ("-e",k+"="+w)),image,*cmd)
    try:yield cid
    finally:docker("rm","-fv",cid)

def run():
    port,a,b=reserve_port(),reserve_port(),reserve_port()
    endpoint=f"127.0.0.1:{port}"
    settings = {
        "CLUSTER_ID": base64.urlsafe_b64encode(secrets.token_bytes(16)).decode().rstrip("="),
        "KAFKA_NODE_ID": "1",
        "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@127.0.0.1:9093",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,LOCAL:PLAINTEXT",
        "KAFKA_LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093,LOCAL://:9094",
        "KAFKA_ADVERTISED_LISTENERS": "PLAINTEXT://" + endpoint + ",LOCAL://127.0.0.1:9094",
        "KAFKA_INTER_BROKER_LISTENER_NAME": "PLAINTEXT",
        "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
        "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS": "2",
        "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
        "KAFKA_HEAP_OPTS": "-Xms128m -Xmx320m -XX:ActiveProcessorCount=2",
    }
    os.environ["POSTGRES_PASSWORD"]=secrets.token_hex(16)
    with broker("apache/kafka:3.9.2",[(port,9092)],settings,"950m") as kafka, \
         broker(IMAGE,[(a,a),(b,b)],environment("127.0.0.1",a,b),MEMORY,*COMMAND), \
         instance("postgres:17.12",5432,options=("-e","POSTGRES_PASSWORD")) as (_,pg):
        url=f'http://127.0.0.1:{b}/admin/v2/'
        ready(lambda:urlopen(url+'namespaces/public/default',timeout=3).status==200)
        for name in ('pin','pout','cross','batch'):
            urlopen(Request(url+'persistent/public/default/'+name,headers={'Content-Type':'application/json'},data=b'',method='PUT'),timeout=10).close()
        subprocess.run(['java','-ea','-Dorg.slf4j.simpleLogger.defaultLogLevel=warn','-cp',sys.argv[1],
            'BrokerRoutes',endpoint,f'pulsar://127.0.0.1:{a}',pg],check=True,timeout=100)
run()
