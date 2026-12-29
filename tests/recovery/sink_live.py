"""Run one packaged H2 -> JDBC delivery test per disposable local target."""
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess as sp
import sys
import tempfile
import time
from release import T,sha

sys.path.insert(0,str(T))
from nosql import instance,docker
from mpp_fixture import MPP
import mpp_sink
from compatible_matrix import PRODUCTS

ROOT=Path(__file__).resolve().parent
MYSQL={'MYSQL':'mysql:8.4','MARIADB':'mariadb:11.4','PERCONA_SERVER':'percona/percona-server:8.4','TIDB':'pingcap/tidb:v8.5.4'}
DRIVERS={'SAP_HANA':'ngdbc-2.25.9.jar','OSCAR':'oscarJDBC16.jar','DM':'DmJdbcDriver18-8.1.3.140.jar'}
TARGETS={'IBM_DB2',*MPP,'GAUSSDB','OCEANBASE','H2_DATABASE','OPENGAUSS',*DRIVERS,*MYSQL,*PRODUCTS}


def scope(product):
    if product in MPP:
        return 'PostgreSQL 17.12 to two primaries'
    if product in ('GAUSSDB','SAP_HANA','IBM_DB2'):
        return 'MySQL 8.4.13 to '+product
    if product == 'OSCAR':
        return 'MySQL 8.4.13 to Oscar'
    return 'H2 TCP to isolated JDBC'


def markers(product):
    return [f'PASS {product} packaged snapshot insert crash offline update delete readback',
            f'PASS {product} target snapshot, replay, rollback, update, delete, restart']


@contextmanager
def service(product,password,*,gauss_mode="B",dm_ram=False,oscar_dest=False):
    if product=='OCEANBASE':
        from oceanbase import isolated_tenant
        with isolated_tenant() as (cid,admin,_,tenant_password):
            admin("ALTER SYSTEM SET enable_lock_priority=TRUE")
            from task_live import wait
            wait(lambda:admin("SELECT LOWER(VALUE) FROM oceanbase.GV$OB_PARAMETERS WHERE NAME='enable_lock_priority'")=='true')
            port=docker('port',cid,'2881').split(':')[-1]
            yield [f'jdbc:mysql://127.0.0.1:{port}/?sslMode=DISABLED','root@test','com.mysql.cj.jdbc.Driver',tenant_password],docker('inspect','-f','{{.Image}}',cid)
        return
    if product=='H2_DATABASE':
        yield ['local','sa','org.h2.Driver'],'bundled'
        return
    if product=='GAUSSDB':
        image='tokenhub-dev-gaussdb:9508a5d903f5'
        from task_live import wait
        with tempfile.TemporaryDirectory() as root:
            secret=Path(root)/'password'
            secret.touch(mode=0o600)
            secret.write_text(password+'\n')
            options=('--memory=2600m','--shm-size=512m','-v','/data','-v',f'{secret}:/run/secrets/db-password:ro')
            with instance(image,5432,options=options) as (cid,port):
                def bootstrap(query):
                    return docker('exec','-i',cid,'runuser','-u','omm','--','/opt/gauss/bin/gsql',
                                  '-X','-q','-A','-t','-v','ON_ERROR_STOP=1','-d','postgres',data=query+';\n')
                wait(lambda:bootstrap('SELECT 1')=='1',240)
                version=bootstrap('SELECT version()')
                print(version[:110],flush=True)
                if '507.0.T1' not in version:
                    raise ValueError('unexpected Huawei Developer release')
                bootstrap(f"CREATE USER sink_test WITH PASSWORD '{password}'")
                if gauss_mode not in ("B","PG"):
                    raise ValueError("unsupported GaussDB fixture dialect")
                bootstrap(f"CREATE DATABASE grid OWNER sink_test DBCOMPATIBILITY '{gauss_mode}'")
                yield [f'jdbc:postgresql://127.0.0.1:{port}/grid?prepareThreshold=0&connectTimeout=5&socketTimeout=15',
                       'sink_test','io.github.rivomesh.gaussdb.jdbc.Driver'],docker('inspect','-f','{{.Image}}',cid)
        return
    if product=='OPENGAUSS':
        image='opengauss/opengauss-server:latest'
        env=dict(GS_PASSWORD=password,GS_DB='compat_a',GS_HOST_AUTH_METHOD='sha256',
                 OTHER_PG_CONF='password_encryption_type = 2')
        opts=['--memory','2600m','--shm-size','512m']
        for k in env:
            opts.extend(['-e',k])
        with instance(image,5432,options=opts,env=os.environ|env) as (cid,port):
            admin,client='omm','gsql -d compat_a'
            def sql(query):
                return docker('exec','-i',cid,'su','-',admin,'-c',client+' -XqAt -v ON_ERROR_STOP=1',data=query+';')
            for _ in range(240):
                try:
                    if docker('exec',cid,'cat','/proc/1/comm')=='gaussdb' and sql('SELECT 1')=='1':
                        break
                except sp.CalledProcessError:
                    pass
                time.sleep(1)
            else:
                raise TimeoutError(product)
            sql(f"CREATE ROLE sink_test LOGIN PASSWORD '{password}'")
            sql("CREATE DATABASE grid OWNER sink_test DBCOMPATIBILITY 'PG'")
            yield [f'jdbc:postgresql://127.0.0.1:{port}/grid?sslmode=disable','sink_test','org.postgresql.Driver'],docker('inspect','-f','{{.Image}}',cid)
        return
    if product=='DM':
        files=T.parents[1]/'dm'
        env=dict.fromkeys(['SYSDBA_PWD','SYSSSO_PWD','SYSAUDITOR_PWD'],password)
        opts=['--memory','2g','--entrypoint','/bin/bash','-v',f"{files}/start.sh:/fixture/start.sh:ro"]
        if dm_ram:
            opts.extend(['--tmpfs','/opt/dmdbms/data:size=3g,mode=1777','--memory=4g'])
        for k in [*env,'UNICODE_FLAG=1','CASE_SENSITIVE=1','BLANK_PAD_MODE=1','PAGE_SIZE=32','BUFFER=128','TIME_ZONE=+00:00']:
            opts.extend(['-e',k])
        with instance('dm8:dm8_20250924_rev288894_HWarm_kylin10_64',5236,'/fixture/start.sh',options=opts,env=os.environ|env) as (cid,port):
            for _ in range(90):
                try:
                    docker('exec','-i',cid,'bash','-s',data=(files/'health.sh').read_text())
                    break
                except sp.CalledProcessError:
                    time.sleep(1)
            else:
                raise TimeoutError(product)
            yield [f'jdbc:dm://127.0.0.1:{port}','SYSDBA','dm.jdbc.driver.DmDriver'],docker('inspect','-f','{{.Image}}',cid)
        return
    if product=='OSCAR':
        image='shentongdata/shentongdb:251217-825.2-linux64'
        platform=docker('image','inspect',image,'--format','{{.Architecture}}')
        opts=('--shm-size','512m','-m','5g','--platform','linux/'+platform,'-e','SHENTONG_PASSWORD')
        command=()
        database='OSRDB'
        if oscar_dest:
            # The stock image uses OSRDB for every instance. Give the second
            # fixture its own catalog identity without weakening the loop guard.
            database='FDDEST'
            opts+=('--entrypoint','bash')
            command=('-ec', """export SZ_OSCAR_HOME=/opt/ShenTong
cd "$SZ_OSCAR_HOME"
PYTHONPATH=/scripts/shentong python -c 'import preparedb as p; p.set_dbhome(); p.init_agent(); p.set_license(); p.init_db(dbname="FDDEST"); p.config_db(dbname="FDDEST")'
oscaragent -c &
exec oscar -d FDDEST -o normal""")
        with instance(image,2003,*command,options=opts,env=os.environ|dict(SHENTONG_PASSWORD=password)) as (cid,port):
            for _ in range(120):
                if docker('exec',cid,'bash','-c',
                          'if [ "$(cat /proc/1/comm)" = oscar ] && (: >/dev/tcp/127.0.0.1/2003) 2>/dev/null; then echo ready; fi')=='ready':
                    break
                time.sleep(1)
            else:
                raise TimeoutError('Oscar fixture listener unavailable')
            if 'OSCAR_FIXTURE_INITIAL_PASSWORD' in os.environ:
                result=docker('exec','-i',cid,'sh','-c',
                              f"""isql -d {database} -U SYSDBA -c "alter user SYSDBA password '$SHENTONG_PASSWORD'" """,
                              data=os.environ['OSCAR_FIXTURE_INITIAL_PASSWORD']+'\n')
                if 'ALTER USER' not in result:
                    raise RuntimeError('Oscar fixture credential rotation failed')
            yield [f'jdbc:oscar://127.0.0.1:{port}/{database}','SYSDBA','com.oscar.Driver'],docker('inspect','-f','{{.Image}}',cid)
        return
    if product in PRODUCTS:
        directory,image,port,scheme,user,database,client,volume=PRODUCTS[product]
        script=T.parents[1]/directory/'start.sh'
        options=('-e','DB_PASSWORD','--entrypoint','/bin/bash','-v',str(script)+':/fixture/start.sh:ro','-v',volume)
        with instance(image,port,'/fixture/start.sh',options=options,env=os.environ|dict(DB_PASSWORD=password)) as (cid,mapped):
            for _ in range(100):
                try:
                    if directory=='gbase8c':
                        docker('exec',cid,'test','-f','/var/lib/gbase8c/bootstrap.ready')
                    if docker('exec',cid,client,'-p',str(port),'-U','omm' if directory=='gbase8c' else user,
                              '-d',database,'-Atc','SELECT 1')=='1':
                        break
                except sp.CalledProcessError:
                    pass
                time.sleep(1)
            else:
                raise TimeoutError(product)
            yield [f'jdbc:{scheme}://127.0.0.1:{mapped}/{database}',user,f'com.{scheme}.Driver'],docker('inspect','-f','{{.Image}}',cid)
        return
    tidb=product=='TIDB'
    env=os.environ|dict(MYSQL_ROOT_PASSWORD=password,MYSQL_ROOT_HOST='%')
    options=() if tidb else ('-e','MYSQL_ROOT_PASSWORD','-e','MYSQL_ROOT_HOST')
    command=('--store=unistore','--path=/tmp/tidb') if tidb else ()
    with instance(MYSQL[product],4000 if tidb else 3306,*command,options=options,env=env) as (cid,port):
        yield [f'jdbc:mysql://127.0.0.1:{port}/?sslMode=DISABLED&allowPublicKeyRetrieval=true','root','com.mysql.cj.jdbc.Driver'],docker('inspect','-f','{{.Image}}',cid)


def run(jar,out,products,*,hxe=None,db2=None):
    digest=sha(jar)
    cases=[]
    if out.exists() or not products or len(set(products))!=len(products) or not set(products)<=TARGETS:
        raise ValueError('use a fresh report and unique supported products')
    def save(case):
        if sha(jar)!=digest:
            raise ValueError('artifact changed')
        cases.append(case)
        out.write_text(json.dumps(dict(artifactSha256=digest,formatVersion=3,releaseQualified=False,cases=cases),indent=2)+'\n')
        print('PASS',case['variant'][0],case['version'],flush=True)

    with tempfile.TemporaryDirectory() as classes:
        sp.run(['javac','-proc:none','-cp',jar,'-d',classes,ROOT/'SinkTask.java',T/'JdbcDeliveryProbe.java',T/'JdbcSinkReadback.java'],check=True)
        for product in products:
            password=('Grid8' if product=='OSCAR' else 'Grid@8')+secrets.token_hex(5)
            if product=='IBM_DB2':
                if not db2:
                    raise ValueError('run db2_live.py with an isolated Db2')
                connection,password=db2
            if product=='SAP_HANA':
                if not hxe:
                    raise ValueError('run hana_live.py with an isolated HXE')
                connection,password=hxe
            if product in MPP:
                save(mpp_sink.run(jar,product,password,classes,markers(product)))
                continue
            cp=str(jar)
            if product in DRIVERS:
                cp+=os.pathsep+str(ROOT.parents[1]/'deploy/development/drivers'/DRIVERS[product])
            with tempfile.TemporaryDirectory() as home,(connection if product in ('SAP_HANA','IBM_DB2') else service(product,password)) as (args,image):
                if product=='OCEANBASE':
                    password=args[3]
                driverHash=sha(Path(cp.split(os.pathsep)[-1])) if product in DRIVERS else 'bundled'
                if product in ('OSCAR','GAUSSDB','SAP_HANA','IBM_DB2'):
                    case=mpp_sink.run(jar,product,password,classes,markers(product),(args[0],image,cp,driverHash,args[1],args[2],scope(product)))
                    if product in DRIVERS and driverHash!=sha(Path(cp.split(os.pathsep)[-1])):
                        raise ValueError('driver changed')
                    save(case)
                    continue
                with sp.Popen(['java','-Dh2.bindAddress=127.0.0.1','-cp',classes+os.pathsep+cp,
                               'SinkTask',product,*args[:2],cp,args[2]],cwd=home,env=os.environ|dict(OUTBOX_PASSWORD=password),
                              stdout=sp.PIPE,stderr=sp.STDOUT,start_new_session=True) as result:
                    try:
                        output,_=result.communicate(timeout=300)
                    except BaseException:
                        if result.poll() is None:
                            os.killpg(result.pid,signal.SIGKILL)
                        raise
                lines=output.decode(errors='replace').splitlines()
                if result.returncode or not set(markers(product))<=set(lines):
                    log=Path(home)/'worker.log'
                    if log.exists():
                        print([line.replace(password,"***")[:330] for line in log.read_text().splitlines() if line.startswith(('PIPELINE','Exception','Caused by','RIVOMESH_FAILURE_CONTEXT'))][-5:])
                    print([line.replace(password,'***')[:150] for line in lines if line.startswith(('Exception','Caused by','Error'))][:5])
                    raise RuntimeError(product)
                if product in DRIVERS and driverHash!=sha(Path(cp.split(os.pathsep)[-1])):
                    raise ValueError('driver changed')
                version=next(line[8:] for line in lines if line.startswith('VERSION '))
                save(dict(task='WS-90',script='sink_live.py',variant=[product],scope='H2 TCP to isolated JDBC',
                                  result='PASS',assertions=markers(product),version=version,image=image,driverSha256=driverHash,
                                  outputSha256=hashlib.sha256(output).hexdigest()))


if __name__=='__main__':
    run(Path(sys.argv[1]).resolve(),Path(sys.argv[2]),sys.argv[3:])
