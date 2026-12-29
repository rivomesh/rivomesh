"""Private one-PD, three-store fixture. Only the SQL port is published on loopback."""
from contextlib import contextmanager, ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
import secrets
import time
from nosql import docker


@contextmanager
def distributed():
    network = "grid-" + secrets.token_hex(8)
    with ExitStack() as stack:
        docker("network","create",network)
        stack.callback(docker,"network","rm",network)

        config=Path(stack.enter_context(TemporaryDirectory()))/"tikv.toml"
        config.write_text('memory-usage-limit = "1GB"\n[storage.block-cache]\ncapacity = "128MB"\n')

        def launch(kind, alias, *args, options=()):
            cid=docker("run","-d","--pull=never","--network",network,"--network-alias",alias,
                       "--cpus","2","--memory","2560m" if kind=="tikv" else "1536m",*options,"pingcap/"+kind+":v8.5.4",*args)
            stack.callback(docker,"rm","-f","-v",cid)
            return cid

        launch("pd","pd","--name=pd","--data-dir=/tmp/pd","--client-urls=http://0.0.0.0:2379",
               "--peer-urls=http://0.0.0.0:2380","--advertise-client-urls=http://pd:2379",
               "--advertise-peer-urls=http://pd:2380","--initial-cluster=pd=http://pd:2380")
        stores=[]
        for index in range(3):
            name="store"+str(index)
            store=launch("tikv",name,"--addr=0.0.0.0:20160","--advertise-addr="+name+":20160",
                   "--data-dir=/tmp/tikv","--pd=pd:2379","--config=/tmp/tikv.toml",
                   options=("-v",str(config)+":/tmp/tikv.toml:ro"))
            stores.append(store)
        # A fresh ARM image loads debug symbols long after the RPC port opens.
        # Do not measure application deadlines during this CPU and memory spike.
        time.sleep(5)
        deadline=time.monotonic()+180
        while any("backtrace-loade" in docker("top",store,"-T","-o","pid,tid,pcpu,comm") for store in stores):
            if time.monotonic()>deadline:
                raise TimeoutError("TiKV startup did not settle")
            time.sleep(3)
        db=launch("tidb","db","--store=tikv","--path=pd:2379",options=("-p","127.0.0.1::4000"))
        yield db,docker("port",db,"4000").split(":")[-1]
