import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import urllib.request
from verify_capture import instance, postgres, ready

env = dict(os.environ, POSTGRES_PASSWORD=secrets.token_hex(16))
with tempfile.TemporaryDirectory() as home, tempfile.TemporaryDirectory() as state:
    subprocess.run(['javac','-proc:none','-cp',sys.argv[1],'-d',home,Path(__file__).with_name('IndexRecovery.java'),Path(__file__).with_name('QdrantDelivery.java')],check=True)
    with instance('qdrant/qdrant:v1.16.3',6333) as (_,port), instance(
            'postgres:17.12',5432,options=('-e','POSTGRES_PASSWORD'),env=env) as (cid,pg):
        postgres(cid)
        url='http://127.0.0.1:'+port
        ready(lambda:urllib.request.urlopen(url+'/readyz',timeout=2).read())
        subprocess.run(['java','-cp',home+os.pathsep+sys.argv[1],'io.github.rivomesh.cdc.IndexRecovery',
                        'QDRANT',url],check=True,timeout=90)
        subprocess.run(['java','-cp',home+os.pathsep+sys.argv[1],'io.github.rivomesh.QdrantDelivery',
                        url,'jdbc:postgresql://127.0.0.1:'+pg+'/postgres',state],env=env,check=True,timeout=150)
