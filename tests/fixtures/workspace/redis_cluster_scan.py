"""Disposable Redis Cluster. Published ports are loopback only."""
from nosql import docker
import os,sys,subprocess,tempfile,time,random
from pathlib import Path

base=random.randrange(18000,25000)
ports=list(map(str,range(base,base+3)))
addresses=['127.0.0.1:'+p for p in ports]
endpoints=['redis://'+a+'/0' for a in addresses]
publish=[arg for p in ports for arg in ('-p','127.0.0.1:'+p+':'+p)]
cid=docker('run','-d','--rm','--pull=never',*publish,'redis:7.4.2-alpine','sleep','240')
try:
    for p in ports:
        docker('exec',cid,'redis-server','--port',p,'--cluster-enabled','yes','--cluster-config-file',
               '/tmp/node-'+p+'.conf','--cluster-announce-ip','127.0.0.1','--daemonize','yes','--protected-mode','no')
    docker('exec',cid,'redis-cli','--cluster','create',*addresses,'--cluster-replicas','0','--cluster-yes')
    for _ in range(50):
        if all('cluster_state:ok' in docker('exec',cid,'redis-cli','-p',p,'cluster','info') for p in ports):
            break
        time.sleep(.2)
    docker('exec',cid,'sh','-ec',f'for i in $(seq 1 24); do redis-cli -c -p {base} SET key:$i key:$i; done')
    with tempfile.TemporaryDirectory() as dest:
        subprocess.run(['javac','-proc:none','-cp',sys.argv[1],'-d',dest,Path(__file__).with_name('RedisClusterScanProbe.java')],check=True)
        cmd=['java','-cp',dest+os.pathsep+sys.argv[1],'RedisClusterScanProbe',endpoints[0]]
        subprocess.run(cmd+['partial'],check=True,env=os.environ|{'RIVOMESH_REDIS_SCAN_NODES':''})
        subprocess.run(cmd,check=True,env=os.environ|{'RIVOMESH_REDIS_SCAN_NODES':','.join(endpoints)})
finally:
    docker('rm','-f','-v',cid)
