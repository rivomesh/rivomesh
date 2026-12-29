"""Single-node GaussDB simulation only. Never emits distributed CN evidence."""
import subprocess
import secrets
import sys
import tempfile
import time
from pathlib import Path
import os
import threading
import socketserver
from nosql import instance, docker
from pg_commit_fault import Relay


def run(jar, image):
    password = "Ws9!" + secrets.token_hex(12)
    with tempfile.TemporaryDirectory() as directory:
        secret = Path(directory)/"password"
        secret.touch(mode=0o600)
        secret.write_text(password+"\n")
        with instance(image,5432,options=("--memory=2600m","--shm-size=512m","-v","/data","-v",f"{secret}:/run/secrets/db-password:ro")) as (cid,port):
            def bootstrap(statement):
                return docker("exec","-i",cid,"runuser","-u","omm","--","/opt/gauss/bin/gsql",
                              "-X","-q","-A","-t","-v","ON_ERROR_STOP=1","-d","postgres",data=statement+";\n")
            for _ in range(150):
                try:
                    if bootstrap("SELECT 1")=="1":
                        break
                except subprocess.CalledProcessError:
                    pass
                time.sleep(2)
            else:
                raise RuntimeError("Local GaussDB unavailable")
            bootstrap(f"CREATE USER grid_editor WITH PASSWORD '{password}'")
            bootstrap("CREATE DATABASE grid_b OWNER grid_editor DBCOMPATIBILITY 'B'")
            exercise(jar,port,password)


def exercise(jar,port,password):
    here=Path(__file__).parent
    with tempfile.TemporaryDirectory() as out, socketserver.ThreadingTCPServer(("127.0.0.1",0),Relay) as server:
        subprocess.run(["javac","-proc:none","-cp",jar,"-d",out,here/"GaussGridProbe.java",
                        here/"GaussLocalFault.java"],check=True)
        server.daemon_threads=True
        server.port=int(port)
        threading.Thread(target=server.serve_forever,daemon=True).start()
        try:
            for cut,state,conflict in [(b"never","COMMITTED",False),(b"never","ROLLED_BACK",True),
                                       (b"INSERT ","ROLLED_BACK",False),(b"COMMIT","OUTCOME_UNKNOWN",False)]:
                server.cut,server.drops=cut,0
                subprocess.run(["java","-cp",out+os.pathsep+jar,"io.github.rivomesh.GaussLocalFault",str(port),
                                str(server.server_address[1]),state,str(conflict)],check=True,timeout=45,
                               env=os.environ|{"WS_LOCAL_PASSWORD":password})
                assert server.drops==int(cut!=b"never")
                print("PASS simulated CN",cut,state)
        finally:
            server.shutdown()


if __name__=="__main__":
    run(*sys.argv[1:])
