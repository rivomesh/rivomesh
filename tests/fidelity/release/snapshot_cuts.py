"""Hard-stop disposable Workers at both C3 boundaries. No changes to the packaged JAR."""
import os
from pathlib import Path
import subprocess
import tempfile

SOURCE = Path(__file__).resolve().parents[3] / "runtime/src/main/java/io/github/rivomesh/cdc/SnapshotDispatcher.java"


def exercise(jar, config, *, java="java", env=None, cwd=None, driver=None, timeout=90):
    jar = Path(jar).resolve()
    config = Path(config).resolve()
    code = SOURCE.read_text()
    for phase, anchor, before, status in [
        ("journal", "SinkAdapter.SnapshotCheckpoint cp=", True, 81),
        ("commit", "sink.finishSnapshot(lease.epoch,table,snapshot);", False, 82),
    ]:
        if code.count(anchor) != 1:
            raise RuntimeError("C3 injection point changed")
        hook = ('if ("'+phase+'".equals(System.getProperty("fd.stop"))) {'
                'if (!"COMPLETE".equals(snapshot.state) || snapshot.rows<1) throw new AssertionError();'
                'synchronized(SnapshotDispatcher.class){'
                'System.out.println("FD_STOP '+phase+' "+snapshot.snapshotId+" "+snapshot.rows);'
                'System.out.flush();Runtime.getRuntime().halt('+str(status)+');}}')
        code = code.replace(anchor, hook+anchor if before else anchor+hook)
    with tempfile.TemporaryDirectory() as temp:
        source = Path(temp)/SOURCE.name
        source.write_text(code)
        subprocess.run(["javac","-proc:none","-cp",jar,"-d",temp,source],check=True)
        first = None
        for phase, status in [("journal",81),("commit",82)]:
            command = [java,"-Xmx256m","-XX:ActiveProcessorCount=2","-Dfd.stop="+phase,
                                   "-cp",temp+os.pathsep+str(jar)+(os.pathsep+str(driver) if driver else ""),"io.github.rivomesh.Main","run",config]
            try:
                proc = subprocess.run(command,cwd=cwd,env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=timeout)
            except subprocess.TimeoutExpired as error:
                import re
                codes = re.findall(rb'"code":"([A-Z_0-9]+)"', error.stdout or b"")
                raise AssertionError((phase,"timeout",codes[-3:])) from None
            with config.with_suffix(".log").open("ab") as log:
                log.write(proc.stdout)
            marks = [line.split()[2:] for line in proc.stdout.splitlines()
                     if line.startswith(b"FD_STOP "+phase.encode()+b" ")]
            if proc.returncode != status or len(marks)!=1 or len(marks[0])!=2 or b"null" in marks[0]:
                hints = [l[:140] for l in proc.stdout.decode(errors="replace").splitlines()
                         if l.startswith(("Exception","Caused by","PIPELINE_STAGE","PIPELINE_DIAGNOSTIC"))]
                raise AssertionError((phase,proc.returncode,hints[-4:]))
            if first is not None and marks[0] != first:
                raise AssertionError("Worker replaced the snapshot after restart")
            first = marks[0]
            print("CUT",phase,"exit",status,"snapshot",first[0].decode(),"rows",first[1].decode(),flush=True)
