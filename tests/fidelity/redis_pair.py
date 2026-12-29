import sys,tempfile,subprocess,os,secrets
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'fixtures/workspace'))
from verify_capture import ready,instance,docker
os.environ['FD_PASS']=secrets.token_hex(16)
def redis():
    return instance('redis:7.4.2-alpine',6379,'sh','-c','exec redis-server --repl-diskless-sync no --appendonly yes --appendfsync always --requirepass "$FD_PASS"',options=('-e','FD_PASS'))
for mode in (["feed"],["log"],[]):
    with redis() as (src,a),redis() as (dest,b),tempfile.TemporaryDirectory() as tmp:
        for cid in [src,dest]:
            ready(lambda:'PONG' in docker('exec',cid,'sh','-c','REDISCLI_AUTH="$FD_PASS" redis-cli ping'))
        subprocess.run(['java','-cp',sys.argv[1],'io.github.rivomesh.RedisPair',a,b,tmp,*mode],check=True,timeout=140)
