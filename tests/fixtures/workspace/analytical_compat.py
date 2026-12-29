"""Local compatibility qualification. Uses the packaged SPI and H2, never a remote account."""
from pathlib import Path
import os
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent


def run(jar):
    with tempfile.TemporaryDirectory() as classes:
        probes = ["JdbcTableProbe", "AnalyticalCompatibility", "StarRocksAppendProbe"]
        subprocess.run(["javac", "-proc:none", "--release", "21", "-cp", jar, "-d", classes,
                        *(HERE / (name + ".java") for name in probes)], check=True)
        java = ["java", "-cp", os.pathsep.join((classes, str(jar)))]
        for name in probes:
            args = ["CLOUDBERRY"] if name == "JdbcTableProbe" else []
            subprocess.run([*java, name, *args], timeout=45, check=True)


if __name__ == "__main__":
    run(Path(sys.argv[1]).resolve(strict=True))
