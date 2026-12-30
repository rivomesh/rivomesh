"""Fresh loopback-only MPP services shared by workspace and replication tests."""
from contextlib import contextmanager
import time
from nosql import instance, docker

MPP={'GREENPLUM':('andruche/greenplum:6','6.25.3'),
     'CLOUDBERRY':('rivomesh-fixtures/cloudberry:2.2.0-arm64','2.2.0-incubating')}

def initialize_cloudberry(cid, password):
    # Random password and host loopback port only. Use stdin for the credential.
    docker("exec","-i",cid,"bash","-ec", """
        source /usr/cloudberry-db/cloudberry-env.sh
        export PORT_BASE=5432 NUM_PRIMARY_MIRROR_PAIRS=2 WITH_MIRRORS=false
        gpdemo </dev/null
        source ./gpdemo-env.sh
        conf=$(psql -XAt -d postgres -c 'show hba_file')
        psql -X -v ON_ERROR_STOP=1 -d postgres
        echo 'host all gpadmin 0.0.0.0/0 md5' >> "$conf"
        psql -XAt -d postgres -c 'select pg_reload_conf()'
    """, timeout=180, data=f"ALTER ROLE gpadmin PASSWORD '{password}';\n")


def create_business_schema(product, cid):
    create = "psql -v ON_ERROR_STOP=1 -d postgres -c 'CREATE SCHEMA business'"
    if product == "CLOUDBERRY":
        docker("exec", cid, "bash", "-ec",
               "source /usr/cloudberry-db/cloudberry-env.sh; source ./gpdemo-env.sh; " + create)
    else:
        docker("exec", cid, "su", "-", "gpadmin", "-c", create)


@contextmanager
def cluster(product,password):
    tag, release = MPP[product]
    image = docker("image","inspect","--format","{{.Id}}",tag)
    cloud = product=='CLOUDBERRY'
    options = (("--hostname","cbtest","--shm-size=1g","--memory=4g") if cloud else
               ("--hostname","localhost","--platform","linux/amd64","--shm-size","512m","--memory=2g"))
    command = ("sleep","600")
    with instance(image,5432,*command,options=options) as (cid,port):
        if cloud:
            initialize_cloudberry(cid,password)
        else:
            # gpstart stalls during its utility-mode probe on Rosetta. Start both
            # stock segments, then the coordinator with gpstart's normal-mode flag.
            era=int(time.time())
            for data in ('data1/gpsne0','data2/gpsne1','master/gpsne-1'):
                master='-E ' if data.startswith('master/') else ''
                docker('exec',cid,'su','-','gpadmin','-c',
                       f'GPERA={era} pg_ctl -o "{master}-c gp_segment_connect_timeout=8" '
                       f'-D /data/{data} -l /tmp/{data.split("/")[-1]}.log -w start')
            if docker('exec',cid,'su','-','gpadmin','-c',"psql -XAt -d postgres -c 'SELECT 1'",timeout=20)!='1':
                raise RuntimeError('Greenplum coordinator unavailable')
        yield cid,port,release,image
