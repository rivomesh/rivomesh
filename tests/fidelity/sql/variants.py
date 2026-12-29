"""Run only against fresh, loopback-bound fixtures. Supply the packaged JAR and a scratch directory."""
from pathlib import Path
import os, subprocess, secrets, sys, time
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'fixtures/workspace'))
from nosql import instance, docker
from oceanbase import isolated_tenant

jar,out=sys.argv[1:3]
subprocess.run(['javac','-cp',jar,'-d',out,str(Path(__file__).with_name('Variants.java'))],check=True)

def run(product,port,password,user='fixture'):
    subprocess.run(['java','-ea','-cp',out+os.pathsep+jar,'io.github.rivomesh.Variants',product,port,user],
                   check=True,env=os.environ|{'PAIR_PASS':password},timeout=110)

for product in sys.argv[3:] or ['MARIADB','PERCONA_SERVER','TIDB','OCEANBASE']:
    if product=='OCEANBASE':
        with isolated_tenant(local_image_id="sha256:8e9c9b91bff288ca574ed414c047356744a645c0a2f149c711c18faebf5ef4ae") as (cid,sql,password,root):
            run(product,docker('port',cid,'2881').split(':')[-1],root,'root@test')
            assert sql("SELECT CONCAT(id,':',amount) FROM grid.dest")=='1:-0.01'
        continue
    if product=='TIDB':
        with instance("pingcap/tidb:v8.5.4",4000,"--store=unistore","--path=/tmp/tidb") as (cid,port):
            run(product,port,'','root')
            assert docker('run','--rm','--pull=never','--network','container:'+cid,'mysql:8.4','mysql','-BN','-uroot','-h127.0.0.1','-P4000','-e',
                          'SELECT HEX(rawval) FROM grid.dest')=='FF0000'
        continue
    maria=product=='MARIADB'
    prefix='MARIADB' if maria else 'MYSQL'
    settings={prefix+'_'+k:v for k,v in dict(ROOT_PASSWORD=secrets.token_hex(16),DATABASE='grid',USER='fixture',PASSWORD=secrets.token_hex(16)).items()}
    with instance('mariadb:11.4' if maria else 'percona/percona-server:8.4',3306,
                  options=tuple(v for k in settings for v in ('-e',k)),env=os.environ|settings) as (cid,port):
        run(product,port,settings[prefix+'_PASSWORD'])
        cli='mariadb' if maria else 'mysql'
        assert docker('exec',cid,'sh','-c',f'MYSQL_PWD="${prefix}_PASSWORD" {cli} -ufixture -BN grid -e "SELECT amount FROM dest"')=='-0.01'
