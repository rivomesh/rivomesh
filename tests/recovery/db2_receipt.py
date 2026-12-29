"""Synthetic Db2 input and a disposable real PostgreSQL receiver. Does not certify Db2."""
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile

from release import sha, T
from sink_live import docker, instance
from task_live import wait
from db2_images import export, simulated


def run(jar):
    digest = sha(jar)
    env = os.environ | {'POSTGRES_PASSWORD': secrets.token_hex(24)}
    with tempfile.TemporaryDirectory() as tmp, instance('postgres:17.12', 5432,
            options=('-e','POSTGRES_PASSWORD'), env=env) as (cid, port):
        path = Path(tmp)/'range'
        path.write_text(export(simulated(162,161)))
        subprocess.run(['javac','-proc:none','--release','21','-cp',jar,'-d',tmp,
                        T/'NativeDelivery.java',T/'Db2Range.java',T/'Db2Receipt.java'],check=True)

        def sql(query):
            return docker('exec','-i',cid,'psql','-XqAt','-v','ON_ERROR_STOP=1','-U','postgres',data=query)
        wait(lambda: sql('SELECT 1')=='1')
        version = sql('SHOW server_version').split()[0]
        if version != '17.12':
            raise ValueError('unexpected target version')
        sql('CREATE TABLE events(id int primary key,note int not null);'
            'CREATE TABLE receipt(seq bigserial primary key,tx text unique not null,cursor_json text not null)')

        def worker(mode, expected):
            result = subprocess.run(['java','-cp',tmp+os.pathsep+str(jar),'Db2Receipt',path,port,mode],
                                    env=env,timeout=45)
            if result.returncode != expected:
                raise AssertionError('worker exit '+str(result.returncode))
            return sql("SELECT id,note FROM events; SELECT cursor_json::json->'payload'->>'commit' FROM receipt ORDER BY seq")
        if worker('crash',73) != '1|10\n7/1':
            raise AssertionError('uncommitted transaction visible')
        if worker('restart',0) != '7/1\n7/6':
            raise AssertionError('restart lost changes')
        if worker('repeat',0) != '7/1\n7/6' or sha(jar)!=digest:
            raise AssertionError('duplicate delivery or artifact drift')
        return dict(artifactSha256=digest,source='SIMULATED_DB2_DMS',target='PostgreSQL '+version,
                    receiver='test JDBC receiver',releaseQualified=False,
                    checks=['rollback on process halt','reopen persisted cursor','no duplicate after second restart'])


if __name__=='__main__':
    print(json.dumps(run(Path(sys.argv[1]).resolve()),indent=2))
