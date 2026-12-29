"""JDK 21 and disposable local Docker Compose lab. Preload the five images first."""
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import time
import tempfile

here = Path(__file__).resolve().parent
with socket.socket() as port:
    port.bind(("127.0.0.1", 0))
    os.environ["TICDC_PORT"] = str(port.getsockname()[1])
compose = ["docker", "compose", "-f", str(here/"ticdc-lab.yml"), "-p", "rm67"+secrets.token_hex(6)]


def lab(*args):
    return subprocess.check_output([*compose, *args], text=True, timeout=150).strip()


classes = tempfile.TemporaryDirectory()
try:
    subprocess.run(["javac", "-proc:none", "--release", "21", "-cp", sys.argv[1], "-d", classes.name,
                    str(here/"TiCdcProbe.java")], check=True)
    if len(sys.argv)==4 and sys.argv[2]=='--same-product':
        override=Path(classes.name)/"storage.yml"
        override.write_text('services:\n  tikv:\n    tmpfs: ["/tmp/tikv:size=12g"]\n')
        compose.extend(["-f",str(override)])
    lab("up", "-d", "--pull", "never")
    cdc = ("exec", "-T", "cdc")
    lab(*cdc, "curl", "--retry", "20", "--retry-all-errors", "--retry-connrefused", "--retry-delay", "1",
        "-fsS", "-X", "POST", "-d", '{"replication.max-replicas":1}', "http://pd:2379/pd/api/v1/config")
    addr = lab("port", "tidb", "4000")
    prefix = "-Drivomesh.ticdc.sample."
    probe = ["java", "-cp", classes.name+os.pathsep+sys.argv[1], prefix+"security=PLAINTEXT", prefix+"topic=events",
             prefix+"epoch=e1", prefix+"brokers=127.0.0.1:"+os.environ["TICDC_PORT"], "io.github.rivomesh.TiCdcProbe"]
    deadline = time.monotonic()+180
    while time.monotonic()<deadline:
        try:
            with socket.create_connection(("127.0.0.1", int(addr.split(":")[-1])), 2) as conn:
                if conn.recv(1):
                    break
        except OSError:
            pass
        time.sleep(1)
    else:
        raise TimeoutError("TiDB did not send the MySQL greeting: "+lab("ps","--all"))
    typed=len(sys.argv)==4 and sys.argv[2]=='--same-product' and os.getenv('FD_TYPED')=='1'
    if typed:
        from_tidb=lab("ps","-q","tidb")
        subprocess.run(["docker","run","--rm","--pull=never","--network","container:"+from_tidb,
            "mysql:8.4","mysql","-h127.0.0.1","-P4000","-uroot","-e",
            """CREATE DATABASE fixture;
               CREATE TABLE fixture.orders(id bigint unsigned primary key,b bit(3),rawval varbinary(8),dt datetime(6));
               INSERT INTO fixture.orders VALUES(1,5,X'00ff','2026-12-29 00:00:00.000009'),(3,NULL,NULL,NULL)"""],
            timeout=60,check=True)
    else:
        subprocess.run([*probe, f"jdbc:mysql://{addr}/?useSSL=false", "init"], check=True, timeout=60)
    lab(*cdc, "sh", "-c", """printf '[filter]\nrules = ["fixture.orders"]\n' >/tmp/fixture.toml""")
    lab(*cdc, "/cdc", "cli", "changefeed", "create", "--server=http://127.0.0.1:8300",
        "--changefeed-id=probe", "--config=/tmp/fixture.toml",
        "--sink-uri=kafka://broker:29092/events?protocol=open-protocol&partition-num=2&replication-factor=1&kafka-version=3.9.0")
    if len(sys.argv)==4 and sys.argv[2]=='--same-product':
        sys.path.insert(0,str(here.parents[1]/"fidelity/release"))
        from tidb import verify
        verify(Path(sys.argv[1]).resolve(),Path(sys.argv[3]).resolve(),probe,addr,lab,typed)
    elif len(sys.argv)==3:
        sys.path.insert(0, str(here.parents[1]/"recovery"))
        from ticdc_task import verify
        verify(Path(sys.argv[1]).resolve(),Path(sys.argv[2]),probe,addr)
    else:
        subprocess.run([*probe, f"jdbc:mysql://{addr}/fixture?useSSL=false"], check=True, timeout=220)
finally:
    try: lab("down", "-v")
    finally: classes.cleanup()
