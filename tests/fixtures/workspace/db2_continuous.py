"""Open the installed Db2 route with a simulated JDBC catalog and a growing local SDK stream."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from db2_images import HERE, simulated, export, NATIVE
import socket
import time

with tempfile.TemporaryDirectory() as folder:
    root = Path(folder)
    jar = Path(sys.argv[1]).resolve()
    with jar.open('rb') as stream:
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    subprocess.run(['javac','-proc:none','--release','21','-cp',jar,'-d',root,
                    HERE/'NativeDelivery.java',HERE/'Db2Continuous.java'],check=True)
    export(simulated(162,161), reader=root)
    launcher = root/'launch'
    launcher.write_text("""#!/bin/sh
set -eu
cd "$(dirname "$0")"
head=$(cat state)
chain=lab
if test "$head" = 8; then chain=other; head=7; fi
if test "$1" = HEAD || test "$1" = "7/$head"; then
    exec ./poll "$head" "$chain" "$1"
fi
exec ./poll "$head" "$chain" "$1" < "${1#7/}"
""")
    launcher.chmod(0o700)
    command = ['java','-cp',str(root)+os.pathsep+str(jar),'Db2Continuous',root]
    env = dict(os.environ)
    env.pop('RIVOMESH_DB2_SDK_SOCKET',None)
    result = subprocess.check_output(command,text=True,timeout=60,env=env)
    # Use the production socket service and a test executable for the SDK boundary.
    address = str(root/'s')
    env['RIVOMESH_DB2_SDK_SOCKET']=address
    helper=root/'reader'
    helper.write_text("""#!/bin/sh
set -eu
if test "$1" = --check; then exit 0; fi
read -r user
read -r password
read -r schema
read -r table
test "$user/$password/$schema/$table" = reader/test/FIXTURE/EVENTS || exit 23
grep -qx 'Hostname=localhost' "$DB2CLIINIPATH/db2cli.ini" || exit 21
grep -qx 'Port=50000' "$DB2CLIINIPATH/db2cli.ini" || exit 21
if test -e reject; then exit 26; fi
exec ./launch "$1"
""")
    helper.chmod(0o700)
    program=(NATIVE/'sdk_service.py').read_text().replace('/run/rm-sdk/db2.sock',address)
    (root/'service.py').write_text(program)
    server=subprocess.Popen([sys.executable,'service.py'],cwd=root,env=dict(env,LICENSE='accept'))
    try:
        for _ in range(100):
            if Path(address).is_socket(): break
            time.sleep(.05)
        subprocess.run([sys.executable,'service.py','--health'],cwd=root,check=True)
        for bad in (b'[]', b'["a","b"]', b'x'*32768):
            with socket.socket(socket.AF_UNIX) as client:
                client.settimeout(5)
                client.connect(address)
                client.sendall(bad+b'\n')
                if client.recv(100)!=b'DB2_SDK_PAGE_INVALID\n':
                    raise AssertionError('unbounded or invalid request')
        sidecar=subprocess.check_output(command+['socket'],text=True,timeout=60,env=env)
        (root/'reject').touch()
        subprocess.run(command+['reject','DB2_SDK_CAPTURE_REQUIRED'],timeout=30,env=env,check=True)
    finally:
        server.terminate()
        server.wait(timeout=5)
    subprocess.run(command+['reject','DB2_SDK_UNAVAILABLE'],timeout=30,env=env,check=True)
    print(json.dumps(dict(artifactSha256=digest,liveDb2=False,releaseQualified=False,
                          route='DB2_READ_LOG_V1',result=result.strip(),sidecar=sidecar.strip()),indent=2))
