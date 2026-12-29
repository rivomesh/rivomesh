"""Local RocketMQ broker advertises only its randomly reserved loopback port."""
import contextlib,sys,tempfile,subprocess,secrets,time,socket
from pathlib import Path
root=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(root),str(root/'fixtures/workspace')]
import rocket_fixture as fixture
from nosql import instance,docker

with contextlib.ExitStack() as stack:
    network='fd19-'+secrets.token_hex(5)
    docker('network','create',network)
    stack.callback(docker,'network','rm',network)
    ns,port=stack.enter_context(instance(fixture.IMAGE,9876,'sh','mqnamesrv',
            options=('--network',network,'--network-alias','rocketnamesrv','-e','JAVA_OPT_EXT='+fixture.NAME_MEMORY)))
    home=Path(stack.enter_context(tempfile.TemporaryDirectory()))
    with socket.socket() as s:
        s.bind(('127.0.0.1',0))
        listen=str(s.getsockname()[1])
    cfg=home/'broker.properties'
    cfg.write_text(fixture.BROKER_SETTINGS.read_text().replace('brokerIP1=rocketbroker','brokerIP1=127.0.0.1')
                   +'\nregisterNameServerPeriod=6000\nlistenPort='+listen+'\n')
    broker=docker('run','--pull=never','--rm','-d','--network',network,'-p','127.0.0.1:'+listen+':'+listen,
                  '-v',str(cfg)+':'+fixture.CONFIG+':ro','-e','JAVA_OPT_EXT='+fixture.BROKER_MEMORY,
                  fixture.IMAGE,'sh','mqbroker','-c',fixture.CONFIG)
    stack.callback(docker,'rm','-f','-v',broker)
    for _ in range(60):
        if 'boot success' in docker('logs',broker):break
        time.sleep(1)
    else:raise RuntimeError('RocketMQ startup')
    for topic in ('OrdersIn','OrdersOut'):
        result=docker('exec',broker,'sh','mqadmin','updateTopic','-n','rocketnamesrv:9876','-b','127.0.0.1:'+listen,
                      '-t',topic,'-r','2','-w','2')
        assert 'success' in result,result[-200:]
    subprocess.run(['java','-ea','-cp',sys.argv[1],'RocketPair',port],cwd=home,timeout=75,check=True)
