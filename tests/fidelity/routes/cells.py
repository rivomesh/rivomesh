"""Build a separate RegionServer JAR and exercise native replication in a disposable container."""
from pathlib import Path
import subprocess as sp
import sys
import tempfile
import time
import threading
import urllib.request
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"fixtures/workspace"))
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
                "-d",directory,str(Path(__file__).with_name("CellRoute.java"))],check=True)
        docker("cp",str(root/"wal.jar"),cid+":/hbase/lib/rivomesh-wal.jar")
        docker("cp",str(root/"CellRoute.class"),cid+":/tmp/")
        docker("start",cid)
        url="http://127.0.0.1:"+docker("port",cid,"8080").split(":")[-1]
        def probe(mode):
            sp.run(["docker","exec","-e","HBASE_CLASSPATH=/tmp",cid,"/hbase/bin/hbase","CellRoute",mode],
                   timeout=180,check=True)
        for _ in range(240):
            try:
                with urllib.request.urlopen(url+"/version/cluster", timeout=5) as response:
                    if response.status == 200:
                        break
            except OSError:
                pass
            time.sleep(1)
        else:
            raise TimeoutError("Stargate unavailable")
        if len(sys.argv)==3 and sys.argv[2]=='--readback':
            import hashlib
            jar=Path(sys.argv[1]).resolve()
            for f in [jar,root/'wal.jar']:
                with f.open('rb') as stream:
                    print(f.name,hashlib.file_digest(stream,'sha256').hexdigest(),flush=True)
            print(docker('inspect','-f','{{.Image}}',cid),flush=True)
            sp.run(['javac','-proc:none','-cp',jar,'-d',root,Path(__file__).with_name('CellReadback.java')],check=True)
            stages=[]
            with sp.Popen(['docker','exec','-i','-e','HBASE_CLASSPATH=/tmp',cid,'/hbase/bin/hbase','CellRoute','readback'],
                          stdin=sp.PIPE,stdout=sp.PIPE,text=True) as proc:
                timer=threading.Timer(300,proc.kill)
                timer.daemon=True
                timer.start()
                for line in proc.stdout:
                    print(line,end='',flush=True)
                    if line.startswith('CHECK '):
                        _,stage,version=line.split()
                        sp.run(['java','-ea','-cp',str(root)+':'+str(jar),
                                'io.github.rivomesh.hbase.CellReadback',url,stage,version],check=True,timeout=40)
                        stages.append(stage)
                        proc.stdin.write('Y')
                        proc.stdin.flush()
                timer.cancel()
                if proc.wait(timeout=20) or stages!=['snapshot','append','wal-put','wal-drift','wal-range','wal-family']:
                    raise AssertionError(stages)
        else:
            probe("native")
        if len(sys.argv)==2:
            import json, hashlib
            sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"release"))
            from snapshot_cuts import exercise
            jar=Path(sys.argv[1]).resolve()
            for f in [jar, root/"wal.jar"]:
                with f.open("rb") as stream:
                    print(f.name,hashlib.file_digest(stream,"sha256").hexdigest(),flush=True)
            for route in ("WAL_REPLICATION","APPEND_FEED"):
                home=root/route
                home.mkdir()
                config=dict(formatVersion=1,pipelineId='hbtest',nodeId='test',databases=['default'],
                    sourceTables={'default':['original']},
                    source=dict(type='HBASE',clusterId='test',topology='SINGLE',jdbc=dict(url=url),captureRouteId=route),
                    targets=[dict(product='HBASE',id='dest',url=url,syncMode='SNAPSHOT_AND_INCREMENTAL',
                                  mappings={'default':'mirror'})],
                    journal=dict(mode='LOCAL',path=str(home/'local')))
                task=home/'task.json'
                task.write_text(json.dumps(config))
                try:
                    exercise(jar,task,cwd=home)
                except AssertionError as exc:
                    print('BLOCKED',route,exc,flush=True)
                else:
                    raise AssertionError("C3 cuts reached, resume and inspect the target before crediting recovery")
            sys.exit(1)
    finally:
        docker("rm","-fv",cid)
