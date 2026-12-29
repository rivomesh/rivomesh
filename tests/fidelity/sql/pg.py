import os,secrets,sys,tempfile,subprocess
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'fixtures/workspace'))
from verify_capture import instance,ready,docker
os.environ["POSTGRES_PASSWORD"]=secrets.token_hex(20)
with instance("postgres:17.12",5432,"postgres","-c","wal_level=logical",options=("-e","POSTGRES_PASSWORD")) as (cid,port), tempfile.TemporaryDirectory() as tmp:
    ready(lambda:docker('exec',cid,'pg_isready','-h','127.0.0.1','-U','postgres'))
    subprocess.run(['java','-ea','-cp',sys.argv[1],'PostgresPair',f'jdbc:postgresql://127.0.0.1:{port}/postgres?prepareThreshold=1',tmp],check=True,timeout=280)
    subprocess.run(["java","-ea","-cp",sys.argv[1],"SqlMatrix",f"jdbc:postgresql://127.0.0.1:{port}/postgres?prepareThreshold=1"],check=True,timeout=180)
