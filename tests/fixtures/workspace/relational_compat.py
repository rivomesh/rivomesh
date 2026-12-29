"""WS-38a development-only fallback. Does not emit production release evidence."""
from pathlib import Path
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent


def run(jar):
    with tempfile.TemporaryDirectory() as classes:
        subprocess.run(["javac","-proc:none","--release","21","-cp",jar,"-d",classes,
                        HERE/"JdbcDialectSimulation.java",HERE/"JdbcConflictProbe.java",HERE/"JdbcTableProbe.java"],check=True)
        java=["java","-cp",classes+":"+str(jar)]
        subprocess.run(java+["io.github.rivomesh.platform.JdbcDialectSimulation"],check=True)
        for product in ("ORACLE","IBM_DB2","SAP_HANA"):
            subprocess.run(java+["JdbcConflictProbe","SIMULATE",product],check=True,timeout=45)
            subprocess.run(java+["JdbcTableProbe",product],check=True,timeout=45)


if __name__=="__main__":
    run(Path(sys.argv[1]).resolve(strict=True))
