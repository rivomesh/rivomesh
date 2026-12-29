import sys,tempfile,subprocess
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'fixtures/workspace'))
from verify_capture import ready,instance,docker
with instance("mongo:8.0",27017,"--replSet","rs","--bind_ip_all") as (cid,port),tempfile.TemporaryDirectory() as tmp:
    def shell(js):
        return docker("exec",cid,"mongosh","--quiet","--eval",js)
    ready(lambda:shell("db.adminCommand({ping:1})"))
    shell("rs.initiate({_id:'rs',members:[{_id:0,host:'localhost:27017'}]})")
    ready(lambda:'true' in shell("db.hello().isWritablePrimary"))
    import os,secrets
    os.environ["FD_PASS"]=secrets.token_hex(18)
    shell("db.getSiblingDB('replica').createUser({user:'writer',pwd:'"+os.environ["FD_PASS"]+"',roles:['dbOwner']})")
    subprocess.run(['java','-cp',sys.argv[1],'io.github.rivomesh.MongoPair',f'mongodb://127.0.0.1:{port}/',tmp],check=True,timeout=100)
