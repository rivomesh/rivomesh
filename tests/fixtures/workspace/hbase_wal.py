"""Build a separate RegionServer JAR and exercise native replication in a disposable container."""
from pathlib import Path
import subprocess as sp
import sys
import tempfile
import time
import urllib.request
from nosql import docker

src = Path(__file__).resolve().parents[3]/"connectors/products/nosql/hbase/replication"
image = "harisekhon/hbase:2.1"
with tempfile.TemporaryDirectory() as directory:
    root = Path(directory)
    cid = docker("create","--pull=never","--platform","linux/amd64","-m","2g","-p","127.0.0.1::8080",image)
    try:
        sp.run(["docker","cp",cid+":/hbase/lib",directory],check=True)
        cp = str(root/"lib/*")
        sp.run(["javac","--release","8","-proc:none","-cp",cp,"-d",str(root/"plugin"),
                str(src/"OrderedWalEndpoint.java"),str(src/"SeedFeed.java"),str(src/"NativeCells.java")],check=True)
        sp.run(["jar","cf",str(root/"wal.jar"),"-C",str(root/"plugin"),"."],check=True)
        sp.run(["javac","--release","8","-proc:none","-cp",cp+":"+str(root/"plugin"),
                "-d",directory,str(src/"WalProbe.java")],check=True)
        docker("cp",str(root/"wal.jar"),cid+":/hbase/lib/rivomesh-wal.jar")
        docker("cp",str(root/"WalProbe.class"),cid+":/tmp/")
        docker("start",cid)
        url="http://127.0.0.1:"+docker("port",cid,"8080").split(":")[-1]
        def probe(mode):
            sp.run(["docker","exec","-e","HBASE_CLASSPATH=/tmp",cid,"/hbase/bin/hbase","WalProbe",mode],
                   timeout=180,check=True)
        for _ in range(90):
            try:
                with urllib.request.urlopen(url+"/version/cluster", timeout=5) as response:
                    if response.status == 200:
                        break
            except OSError:
                pass
            time.sleep(1)
        else:
            raise TimeoutError("Stargate unavailable")
        probe("seed")
        if len(sys.argv)==4 and sys.argv[2]=="--handoff":
            sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"fidelity/release"))
            from hbase_handoff import run
            run(root,cid,url,probe,docker,Path(sys.argv[1]).resolve(),Path(sys.argv[3]).resolve())
        elif len(sys.argv)==3:
            sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"recovery"))
            from hbase_live import run
            run(Path(sys.argv[1]).resolve(),Path(sys.argv[2]),cid,url)
        else:
            sp.run(["javac","-proc:none","-cp",sys.argv[1],"-d",directory,
                    str(Path(__file__).with_name("HBaseWalRead.java"))],check=True)
            with sp.Popen(["java","-cp",directory+":"+sys.argv[1],"HBaseWalRead",url],
                          stdin=sp.PIPE,stdout=sp.PIPE,text=True) as app:
                try:
                    assert app.stdout.readline().strip()=="READY"
                    probe("changes")
                    out,_=app.communicate("1",timeout=100)
                    assert app.returncode==0 and "PASS native WAL" in out
                    print(out)
                finally:
                    if app.poll() is None:
                        app.kill()
    finally:
        docker("rm","-fv",cid)
