"""Independent source/target on loopback. Only Redis shares a process (DB 0 and DB 1)."""
import os, secrets, contextlib, subprocess, sys, time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'fixtures/workspace'))
from nosql import instance,docker

profiles={
    'ACTIVEMQ_ARTEMIS':('apache/artemis:2.57.0',61616,(),['bash','-c','echo > /dev/tcp/127.0.0.1/61616']),
    'ACTIVEMQ_CLASSIC':('apache/activemq:5.19.12',61616,(),['bash','-c','echo > /dev/tcp/127.0.0.1/61616']),
    'EMQX':('emqx/emqx:5.8.8',1883,(),['sh','-c','grep -qi ":075B " /proc/net/tcp']),
    'REDIS_STREAMS':('redis:7.4.2-alpine',6379,(),['redis-cli','ping']),
    'NATS_JETSTREAM':('nats:2.11.8-alpine',4222,('-js',),['sh','-c','nc -w 1 127.0.0.1 4222 </dev/null | grep INFO']),
    'RABBITMQ_STREAM':('rabbitmq:4.3.8-alpine',5552,('sh','-ec','rabbitmq-plugins enable --offline rabbitmq_stream && exec rabbitmq-server'),['sh','-c','nc -z 127.0.0.1 5552']),
    'RABBITMQ_QUEUE':('rabbitmq:4.3.8-alpine',5672,(),['sh','-c','nc -z 127.0.0.1 5672'])
}
for product in sys.argv[2:] or profiles:
    image,port,command,ready=profiles[product]
    with contextlib.ExitStack() as stack:
        options=('--cpus=2',)
        if product.startswith('RABBITMQ'):
            options+=('-e','RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=+S 2:2')
        env=os.environ.copy()
        if product=='ACTIVEMQ_ARTEMIS':
            env['ARTEMIS_PASSWORD']=secrets.token_hex(16)
            options+=('--tmpfs','/var/lib/artemis-instance/data:rw,uid=1001,gid=1001,size=512m','-e','ARTEMIS_USER=fixture','-e','ARTEMIS_PASSWORD','-e','EXTRA_ARGS=--no-autotune')
        nodes=[stack.enter_context(instance(image,port,*command,options=options,env=env))
               for _ in range(1 if product=='REDIS_STREAMS' else 2)]
        for cid,_ in nodes:
            for _ in range(40):
                try:
                    docker('exec',cid,*ready)
                    break
                except subprocess.CalledProcessError:
                    time.sleep(1)
            else:raise RuntimeError(product+' startup')
        test=['StreamPair'] if product=='RABBITMQ_STREAM' else ['BrokerPairs',product]
        if product=='EMQX':test=['MqttPair']
        if product=='ACTIVEMQ_CLASSIC':test=['ClassicPair']
        if product=='ACTIVEMQ_ARTEMIS':test=['ArtemisPair']
        subprocess.run(['java','-ea','-cp',sys.argv[1],*test,nodes[0][1],nodes[-1][1]],env=env,check=True,timeout=75)
