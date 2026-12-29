"""Verify Redis replication boundaries on a disposable single-node server."""
import socket
from pathlib import Path
import tempfile
import subprocess
from nosql import instance, docker


def frame(*args):
    return (f"*{len(args)}\r\n" + "".join(f"${len(x)}\r\n{x}\r\n" for x in args)).encode()


def transaction(stream, frames):
    raw = bytearray()
    size = 0
    commands = []
    while True:
        line = stream.readline()
        assert line.startswith(b"*"), line
        raw.extend(line)
        size += len(line)
        parts = []
        for _ in range(int(line[1:])):
            head = stream.readline()
            assert head.startswith(b"$")
            length = int(head[1:])
            data = stream.read(length + 2)
            assert len(data) == length + 2 and data.endswith(b"\r\n")
            parts.append(data[:-2].decode())
            raw.extend(head)
            raw.extend(data)
            size += len(head) + len(data)
        cmd = parts[0].upper()
        if cmd in ("PING", "SELECT"):
            continue
        commands.append([cmd, *parts[1:]])
        if cmd == "EXEC" or commands[0][0] != "MULTI":
            frames.append(bytes(raw))
            return size, commands


def test():
    frames = []
    with instance("redis:7.4.2-alpine", 6379, "redis-server", "--repl-diskless-sync", "no", "--repl-backlog-size", "64kb") as (cid, port):
        def write(*args):
            return docker("exec", cid, "redis-cli", *args)

        def connect():
            return socket.create_connection(("127.0.0.1", int(port)), timeout=10)

        assert write("SET", "sample", "baseline") == "OK"
        assert write("SET","number","-123456")=="OK"
        assert write("SET","compressed","abc"*400,"EX","300")=="OK"
        with connect() as sock, sock.makefile("rb") as stream:
            sock.sendall(frame("PSYNC", "?", "-1"))
            header = stream.readline()
            while header == b"\n":
                header = stream.readline()
            status, identity, offset = header.decode().split()
            assert status == "+FULLRESYNC"
            length = int(stream.readline()[1:])
            snapshot = stream.read(length)
            assert len(snapshot) == length and b"sample" in snapshot and b"baseline" in snapshot
            subprocess.run(["docker","exec","-i",cid,"sh","-c","cat >/tmp/base.rdb && redis-check-rdb /tmp/base.rdb"],
                           input=snapshot, check=True, stdout=subprocess.DEVNULL)
            write("SET", "sample", "changed")
            consumed, change = transaction(stream, frames)
            assert change == [["SET","sample","changed"]]
            next_byte = int(offset) + consumed + 1
        assert write("DEL","sample") == "1"
        with connect() as sock, sock.makefile("rb") as stream:
            sock.sendall(frame("PSYNC",identity,str(next_byte)))
            assert stream.readline().startswith(b"+CONTINUE")
            assert transaction(stream, frames)[1] == [["DEL","sample"]]
            with connect() as writer, writer.makefile("rb") as ack:
                writer.sendall(frame("MULTI")+frame("SET","a","1")+frame("SET","b","2")+frame("EXEC"))
                assert [ack.readline().strip() for _ in range(6)] == [b"+OK",b"+QUEUED",b"+QUEUED",b"*2",b"+OK",b"+OK"]
            assert transaction(stream, frames)[1] == [["MULTI"],["SET","a","1"],["SET","b","2"],["EXEC"]]
            assert write("PEXPIRE","a","200") == "1"
            expire = transaction(stream, frames)[1]
            assert len(expire)==1 and expire[0][:2]==["PEXPIREAT","a"] and int(expire[0][2])>0
            assert transaction(stream, frames)[1] == [["DEL","a"]]
        with tempfile.TemporaryDirectory() as directory:
            here = Path(__file__).resolve().parent
            decoder = here.parents[2]/"connectors/products/nosql/redis/src/main/java/io/github/rivomesh/cdc/RedisReplicationStream.java"
            subprocess.run(["javac","-proc:none","--release","21","-d",directory,decoder,decoder.with_name("RedisStringRdb.java"),here/"RedisReplicationProbe.java"],check=True)
            baseline = Path(directory)/"base.rdb"
            baseline.write_bytes(snapshot)
            files = []
            for i, payload in enumerate(frames):
                path = Path(directory)/str(i)
                path.write_bytes(payload)
                files.append(path)
            subprocess.run(["java","-cp",directory,"io.github.rivomesh.cdc.RedisReplicationProbe",
                            identity,str(int(offset)+1),baseline,*files],check=True)
        # Overflow the bounded backlog without changing the replication identity.
        with connect() as writer, writer.makefile("rb") as ack:
            for _ in range(32):
                writer.sendall(frame("SET","filler","x"*16384))
                assert ack.readline()==b"+OK\r\n"
        with connect() as sock, sock.makefile("rb") as stream:
            sock.sendall(frame("PSYNC",identity,str(next_byte)))
            reply=stream.readline().split()
            assert reply[:2]==[b"+FULLRESYNC",identity.encode()],reply
        with connect() as sock, sock.makefile("rb") as stream:
            sock.sendall(frame("PSYNC","0"*40,str(next_byte)))
            assert stream.readline().startswith(b"+FULLRESYNC")
        print("PASS Redis RDB, SET, byte resume, offline DEL, MULTI/EXEC, expiry, backlog gap, changed identity")


if __name__ == "__main__":
    test()
