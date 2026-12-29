"""WS-90. Packaged outbox workers, PostgreSQL WAL readback and independent boundary faults."""
from contextlib import contextmanager, nullcontext
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile

from release import sha
from sink_live import service, instance, docker, PRODUCTS, DRIVERS, ROOT
from task_live import wait, worker, isolated_fault

OUTBOX_DRIVERS=DRIVERS|{'GBASE_8S':'gbasedbt-jdbc-3.6.3.32.jar'}
VERSIONS = {'IBM_DB2':'DB2 v11.5.9.0','SAP_HANA':'2.00.089','OCEANBASE':'4.4.2.1','GBASE_8S':'8.8','OSCAR':'神通数据库管理系统V8.0.251217 ', 'DM':'8.1.4.80', 'MARIADB':'11.4.13-MariaDB-', 'TIDB':'8.0.11-TiDB-v8.5.4',
            'KINGBASE':'KingbaseES V009R001C001B0025 on ','GBASE_8C':'(GBase8cV6 S1.3.0B19 build '}
SCOPE = 'single table transactional outbox to PostgreSQL 17.12, persistent local journal'
CHECKS = ['snapshot and committed insert excluding rollback',
          'restart and replay offline update delete with exact WAL readback',
          'changed epoch rejected', 'missing transaction rejected']


@contextmanager
def gbase_service(password,*,ram=False):
    opts=('--memory=3g','--cpus=2','--shm-size=768m','-e','SERVERNAME=gbase01','-e','USERPASS','-e','CPUS=1','-e','MEMS=2048')
    if ram:
        opts+=('--tmpfs','/opt/gbase/data:size=5g,uid=1000,gid=1000','--memory=7g')
    with instance('rivomesh-fixtures/gbase8s:e5faf7135',9088,options=opts,env=os.environ|dict(USERPASS=password)) as (cid,port):
        def cli(command,data=''):
            return docker('exec','-i','-e','DBLANG=en_us',cid,'su','-','gbasedbt','-c',command,data=data)
        wait(lambda:'On-Line' in cli('onstat - || true'),180)
        cli('dbaccess - - 2>&1','create database fixture with log;\n')
        url=f'jdbc:gbasedbt-sqli://127.0.0.1:{port}/fixture:GBASEDBTSERVER=gbase01;DB_LOCALE=zh_CN.utf8;CLIENT_LOCALE=zh_CN.utf8;DELIMIDENT=Y'
        yield [url,'gbasedbt','com.gbasedbt.jdbc.Driver'],docker('inspect','-f','{{.Image}}',cid)



def run(jar, product, output, tenant=None, *, hxe=None, db2=None, trigger=False):
    if trigger and product not in ('SAP_HANA','OSCAR'):
        raise ValueError(product)
    if product=='OCEANBASE' and tenant is None:
        import oceanbase
        return oceanbase.main(jar,probe=lambda cid,sql: run(jar,product,output,(cid,sql)))
    digest = sha(jar)
    password = 'Grid@8'+secrets.token_hex(9)
    if product=='IBM_DB2':
        if not db2 or tenant:
            raise ValueError('run db2_live.py with an isolated Db2')
        connection,password=db2
    if product=='SAP_HANA':
        if not hxe:
            raise ValueError('run hana_live.py with an isolated HXE')
        connection,password=hxe
    env = os.environ | dict(OUTBOX_PASSWORD=password,POSTGRES_PASSWORD=secrets.token_hex(20))
    upper = product in ('IBM_DB2','DM','OSCAR','SAP_HANA')
    mysql = product in ('MARIADB','TIDB')
    driver = ROOT.parents[1]/'deploy/development/drivers'/OUTBOX_DRIVERS[product] if product in OUTBOX_DRIVERS else None
    driver_hash = sha(driver) if driver else None
    cp = str(jar) + (os.pathsep+str(driver) if driver else '')
    if tenant:
        cid,admin=tenant
        obport=docker('port',cid,'2881').split(':')[-1]
        admin(f"CREATE USER observer_test IDENTIFIED BY '{password}'; GRANT ALL ON grid.* TO observer_test")
        jdbc=f'jdbc:mysql://127.0.0.1:{obport}/grid?sslMode=DISABLED'
        connection=nullcontext(([jdbc,'observer_test@test','com.mysql.cj.jdbc.Driver'],docker('inspect','-f','{{.Image}}',cid)))
    elif not hxe and not db2:
        connection=gbase_service(password) if product=='GBASE_8S' else service(product,password)
    with (tempfile.TemporaryDirectory() as tmp, connection as (login,image),
          instance('postgres:17.12',5432,'-c','wal_level=logical',options=('-e','POSTGRES_PASSWORD'),env=env) as (pg,port)):
        home = Path(tmp)
        subprocess.run(['javac','-proc:none','-d',home,Path(__file__).with_name('OutboxSql.java')],check=True)
        schema='RM'+secrets.token_hex(6).upper() if product=='IBM_DB2' else None
        def sql(query, bootstrap=False):
            cmd = ['java','-cp',str(home)+os.pathsep+cp,'OutboxSql',*login]
            if product=='GBASE_8S':
                query=query.replace('CREATE SCHEMA sales;', '').replace('sales.', '').replace('BIGINT','INT')
            if tenant:
                query=query.replace('CREATE SCHEMA sales;', '').replace('sales.', 'grid.')
            if product=='IBM_DB2':
                query=query.replace('CREATE SCHEMA sales;', 'CREATE SCHEMA '+schema+';').replace('sales.',schema+'.')
                query=query.replace(' BIGINT PRIMARY KEY',' BIGINT NOT NULL PRIMARY KEY').replace('VARCHAR(64) PRIMARY KEY','VARCHAR(64) NOT NULL PRIMARY KEY')
                query=query.replace('(_rm_epoch VARCHAR(64),_rm_seq BIGINT,_rm_ordinal INT,','(_rm_epoch VARCHAR(64) NOT NULL,_rm_seq BIGINT NOT NULL,_rm_ordinal INT NOT NULL,')
                query=query.replace('_rm_side VARCHAR(2),','_rm_side VARCHAR(2) NOT NULL,')
                for field in ('_rm_epoch','_rm_seq','_rm_ordinal','_rm_side','_rm_count'):
                    query=query.replace(field, '"'+field+'"')
            if product in ('SAP_HANA','IBM_DB2'):
                query = query.replace('sales.', 'SALES.').replace('rm_cdc_orders','"rm_cdc_ORDERS"').replace("'orders'", "'ORDERS'")
            elif upper:
                query = query.replace('CREATE SCHEMA sales;', '').replace('sales.', 'SYSDBA.').replace('rm_cdc_orders','"rm_cdc_ORDERS"').replace("'orders'", "'ORDERS'")
            if bootstrap and product=='TIDB':
                cmd.append('bootstrap')
            result = subprocess.run(cmd,input=query,env=env,text=True,capture_output=True,timeout=30)
            if result.returncode:
                if bootstrap:
                    raise subprocess.CalledProcessError(result.returncode,cmd)
                raise ValueError(result.stderr.replace(password,'***')[:450])
            return result.stdout.strip()
        def target(query):
            return docker('exec','-i',pg,'psql','-XqAt','-v','ON_ERROR_STOP=1','-U','postgres',data=query+';')
        wait(lambda: target('SHOW server_version').split()[0]=='17.12')
        wait(lambda: bool(sql('',True)), 300 if product=='OSCAR' else 90)
        version = sql('')
        if tenant and 'OceanBase' in version and '4.4.2.1' in version:
            version='4.4.2.1'
        if not version.startswith(VERSIONS[product]):
            raise ValueError(version)
        print(product,version,flush=True)
        schema, table = (schema or 'SYSDBA','ORDERS') if upper else ('sales','orders')
        if tenant:
            database=schema='grid'
        elif product=='GBASE_8S':
            database,schema='fixture','gbasedbt'
        elif product=='IBM_DB2':
            database='FIXTURE'
        elif product=='SAP_HANA':
            database,schema='HXE','SALES'
        elif product=='OSCAR':
            database = 'OSRDB'
        elif product=='DM':
            version,database = version.split()
        else:
            database = 'sales' if mysql else PRODUCTS[product][5]
        url = login[0].replace('/?', '/sales?') if mysql else login[0]
        epoch = "run"
        if trigger:
            sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"tools"/"capture"))
            from managed_trigger import statements
            from profiles import plans
            addon = next(p for p in plans(product) if p.mechanism == "TRIGGER")
            sql("CREATE SCHEMA sales; CREATE TABLE sales.orders(id BIGINT PRIMARY KEY,n BIGINT NOT NULL); INSERT INTO sales.orders VALUES(1,10)")
            epoch = secrets.token_hex(16)
            for statement in statements(schema,table,["ID","N"],epoch=epoch,product=product):
                command=['java','-cp',str(home)+os.pathsep+cp,'OutboxSql',*login,"ddl","single"]
                result=subprocess.run(command,input=statement,env=env,text=True,capture_output=True,timeout=30)
                if result.returncode:
                    raise ValueError(result.stderr.replace(password,'***')[:450])
        else:
            sql("""CREATE SCHEMA sales;
            CREATE TABLE sales.orders(id BIGINT PRIMARY KEY,n BIGINT NOT NULL);
            CREATE TABLE sales.rm_cdc_head(table_name VARCHAR(64) PRIMARY KEY,epoch VARCHAR(64),last_seq BIGINT);
            CREATE TABLE sales.rm_cdc_orders(_rm_epoch VARCHAR(64),_rm_seq BIGINT,_rm_ordinal INT,
              _rm_side VARCHAR(2),_rm_count INT,id BIGINT,n BIGINT,PRIMARY KEY(_rm_epoch,_rm_seq,_rm_ordinal,_rm_side));
            INSERT INTO sales.orders VALUES(1,10); INSERT INTO sales.rm_cdc_head VALUES('orders','run',0)""")
        config = dict(formatVersion=1,pipelineId='outbox',nodeId='test',databases=[schema],sourceTables={schema:[table]},
            source=dict(type=product,clusterId='fixture',username=login[1],password='${OUTBOX_PASSWORD}',
                        topology='SINGLE',database=database,jdbc=dict(url=url),captureRouteId='TRANSACTIONAL_OUTBOX'),
            targets=[dict(product='POSTGRESQL',id='pg',username='postgres',password='${POSTGRES_PASSWORD}',
                          url=f'jdbc:postgresql://127.0.0.1:{port}/postgres',metadataSchema='receipts',mappings={schema:'mirror'})],
            journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,
            heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
        if product=="IBM_DB2":
            config["source"]["db2"]=config["source"].pop("jdbc")
        log = home/'log'
        checks = []
        def passed():
            checks.append(CHECKS[len(checks)])
            print('PASS',product,checks[-1],flush=True)
        def rows():
            if upper:
                return target('SELECT "ID","N" FROM mirror."ORDERS" ORDER BY "ID"')
            return target('SELECT id,n FROM mirror.orders ORDER BY id')
        def expect(p,expected):
            def ready():
                if p.poll() is not None:
                    raise RuntimeError('worker exited')
                return rows()==expected
            wait(ready,45)
        with worker(jar,home,env,config,driver=driver) as p:
            expect(p,'1|10')
            target("SELECT pg_create_logical_replication_slot('observed','test_decoding')")
            for key,action in [(9,'ROLLBACK'),(2,'COMMIT')]:
                if trigger:
                    sql(f"BEGIN; INSERT INTO sales.orders VALUES({key},{key*10}); {action}")
                    continue
                sql(f"""BEGIN; UPDATE sales.rm_cdc_head SET last_seq=1; INSERT INTO sales.orders VALUES({key},{key*10});
                    INSERT INTO sales.rm_cdc_orders VALUES('run',1,1,'I',1,{key},{key*10}); {action}""")
            expect(p,'1|10\n2|20')
        passed()
        if trigger:
            sql("BEGIN; UPDATE sales.orders SET n=11 WHERE id=1; DELETE FROM sales.orders WHERE id=2; COMMIT")
        else:
            sql("""BEGIN; UPDATE sales.rm_cdc_head SET last_seq=2; UPDATE sales.orders SET n=11 WHERE id=1;
            DELETE FROM sales.orders WHERE id=2;
            INSERT INTO sales.rm_cdc_orders VALUES('run',2,1,'U0',2,1,10);
            INSERT INTO sales.rm_cdc_orders VALUES('run',2,1,'U1',2,1,11);
            INSERT INTO sales.rm_cdc_orders VALUES('run',2,2,'D',2,2,20); COMMIT""")
        with worker(jar,home,env,config,driver=driver) as p:
            expect(p,'1|11')
        events = target("SELECT data FROM pg_logical_slot_get_changes('observed',NULL,NULL)")
        operations = [line.split(': ')[1] for line in events.splitlines() if line.startswith(f'table mirror.{table}: ') or line.startswith(f'table mirror."{table}": ')]
        if operations != ['INSERT','UPDATE','DELETE']:
            raise ValueError(operations)
        passed()
        for change in ("epoch='other'",f"epoch='{epoch}', last_seq=3"):
            sql('UPDATE sales.rm_cdc_head SET '+change)
            with isolated_fault(home), worker(jar,home,env,config,driver=driver):
                wait(lambda: 'SOURCE_LOG_GAP' in log.read_text(),30)
                if rows()!='1|11':
                    raise ValueError('target changed after fault')
            passed()
        if sha(jar)!=digest:
            raise ValueError('artifact changed')
        case = dict(task='WS-90',script='outbox_live.py',scope=SCOPE,variant=[product],version=version,
                    image=image,targetImage=docker('inspect','-f','{{.Image}}',pg),result='PASS',assertions=checks,
                    outputSha256=hashlib.sha256(('\n'.join(checks)+'\n').encode()).hexdigest())
        if trigger:
            case.update(script=addon.component,scope=product+' row triggers plus ' + SCOPE,
                        mechanism=addon.mechanism,management=addon.management,reader=addon.reader)
        if driver:
            if sha(driver)!=driver_hash:
                raise ValueError('driver changed')
            case['driverSha256'] = driver_hash
        with output.open('x') as stream:
            json.dump(dict(artifactSha256=digest,formatVersion=3,releaseQualified=False,cases=[case]),stream,indent=2)
            stream.write('\n')


if __name__=='__main__':
    if sys.argv[4:] not in ([],["--trigger"]):
        raise SystemExit("Expected JAR PRODUCT OUTPUT [--trigger]")
    run(Path(sys.argv[1]).resolve(),sys.argv[2],Path(sys.argv[3]),trigger=bool(sys.argv[4:]))
