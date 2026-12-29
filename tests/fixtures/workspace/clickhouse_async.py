"""Run a fixed mutation against a disposable, network-isolated ClickHouse."""
from pathlib import Path
import subprocess
import sys
import tempfile
import time


def main(jar):
    source = Path(__file__).with_name("ClickHouseAsyncProbe.java")
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run(["javac", "-proc:none", "--release", "21", "-cp", jar, "-d", tmp, source], check=True)
        cid = subprocess.check_output(["docker", "run", "--network", "none", "-d",
                                       "clickhouse/clickhouse-server:25.3-alpine"], text=True).strip()
        try:
            for _ in range(60):
                if not subprocess.run(["docker", "exec", cid, "clickhouse-client", "--query", "SELECT 1"],
                                      capture_output=True, timeout=10).returncode:
                    break
                time.sleep(.5)
            else:
                raise TimeoutError("ClickHouse unavailable")
            subprocess.run(["java", "-cp", tmp+":"+jar, "io.github.rivomesh.platform.ClickHouseAsyncProbe",
                            cid, tmp+"/claims"], check=True, timeout=100)
        finally:
            subprocess.run(["docker", "rm", "-fv", cid], check=True)


if __name__ == "__main__":
    main(sys.argv[1])
