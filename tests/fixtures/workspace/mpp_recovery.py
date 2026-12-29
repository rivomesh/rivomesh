"""Exercise the outbox adapter and a separate packaged task on isolated MPP and PostgreSQL."""
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
from nosql import docker, instance
from workspace_batch import digest

HERE = Path(__file__).parent


def expected(product):
    return [f'PASS {product} -> PostgreSQL snapshot, rollback, replay and resume',
                 'PASS rejected previous outbox epoch',
                 f'PASS {product} snapshot, ordered insert/update/delete, resume and gap',
                 'PASS PostgreSQL WAL confirms one insert, update and delete',
                 'PASS packaged local journal task crash, restart and target readback']


def run(jar, product, version, source, port, password, output):
    artifact = digest(jar)
    pg = docker('image','inspect','--format','{{.Id}}','postgres:17.12')
    secret = secrets.token_hex(24)
    with tempfile.TemporaryDirectory() as home, instance(pg,5432,'-c','wal_level=logical',
            options=('-e','POSTGRES_PASSWORD'),env=os.environ|dict(POSTGRES_PASSWORD=secret)) as (target,tp):
        for _ in range(60):
            try:
                docker('exec',target,'pg_isready','-h','127.0.0.1','-U','postgres')
                break
            except subprocess.CalledProcessError:
                time.sleep(.5)
        else:
            raise TimeoutError('PostgreSQL startup')
        env=os.environ|dict(OUTBOX_PASSWORD=password,RIVOMESH_TEST_OUTBOX_STORE=home,
                            RIVOMESH_FIXTURE_PG_PORT=tp,RIVOMESH_FIXTURE_PG_PASSWORD=secret)
        create="psql -v ON_ERROR_STOP=1 -d postgres -c 'CREATE SCHEMA business'"
        if product=='CLOUDBERRY':
            docker("exec",source,"bash","-ec","source /usr/cloudberry-db/cloudberry-env.sh; source ./gpdemo-env.sh; "+create)
        else:
            docker("exec",source,"su","-","gpadmin","-c",create)
        checks=[]
        for command in (['java','-cp',jar,HERE/'OutboxProbe.java',product,
                         f'jdbc:postgresql://127.0.0.1:{port}/postgres','gpadmin'],
                        [sys.executable,'-E',HERE/'outbox_task.py',jar,port,target,product,source]):
            log=subprocess.check_output(command,env=env,text=True,timeout=200)
            print(log,flush=True)
            checks.extend(log.splitlines())
        markers=expected(product)
        if not set(markers)<=set(checks) or digest(jar)!=artifact:
            raise ValueError('incomplete MPP test')
        with output.open('x') as stream:
            json.dump(dict(artifactSha256=artifact,formatVersion=3,releaseQualified=False,
                cases=[dict(task='WS-90',scope='two primaries to PostgreSQL 17.12',script='mpp_recovery.py',
                            variant=[product],version=version,targetImage=pg,result='PASS',assertions=markers,
                            outputSha256=hashlib.sha256(('\n'.join(checks)+'\n').encode()).hexdigest())]),stream,indent=2)
            stream.write('\n')
