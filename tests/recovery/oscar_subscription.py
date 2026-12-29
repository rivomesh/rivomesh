"""Isolated system CDC + PostgreSQL durable checkpoints. No existing endpoints."""
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time

from sink_live import service, instance, docker

root = Path(__file__).resolve().parents[2]
reader = root/"connectors/products/relational/oscar/native/OscarCdcWindow.java"


def run(jar, output):
    password = 'Grid@8'+secrets.token_hex(9)
    env = os.environ | dict(OUTBOX_PASSWORD=password, POSTGRES_PASSWORD=secrets.token_hex(18))
    with service("OSCAR",password) as (login,image), tempfile.TemporaryDirectory() as work, \
            instance('postgres:17.12',5432,options=('-e','POSTGRES_PASSWORD'),env=env) as (pg,port):
        cp = os.pathsep.join([work,str(jar),str(root/"deploy/development/drivers/oscarJDBC16.jar")])
        command = ['java','-cp',cp,'OscarSubscription',*login[:2],f'jdbc:postgresql://127.0.0.1:{port}/postgres']
        subprocess.run(['javac','-d',work,str(reader),str(Path(__file__).with_name("OscarSubscription.java"))],check=True)
        deadline = time.monotonic()+240
        while subprocess.run(command+['ready'],env=env,capture_output=True,timeout=30).returncode:
            if time.monotonic()>deadline:
                raise TimeoutError('Oscar or PostgreSQL JDBC unavailable')
            time.sleep(3)
        checks = {}
        for phase,expected in [('install',0),('crash',77),('resume',0),('repeat',0),('reject',0)]:
            result = subprocess.run(command+[phase],env=env,capture_output=True,text=True,timeout=70)
            if result.returncode!=expected:
                raise RuntimeError((result.stdout+result.stderr).replace(password,'***').replace(env['POSTGRES_PASSWORD'],'***')[-900:])
            checks[phase] = result.stdout.strip()
            print(phase,checks[phase],flush=True)
        output.write_text(json.dumps(dict(image=image,postgres=docker('inspect','-f','{{.Image}}',pg),
            mechanism="CREATE CDC BY PRIMARY KEY",checks=checks),indent=2)+'\n')


if __name__ == "__main__":
    import sys
    run(Path(sys.argv[1]).resolve(),Path(sys.argv[2]))
