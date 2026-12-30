"""Run a bounded native image round trip across two packaged versions on disposable databases."""
import os,secrets,subprocess,sys,tempfile
from pathlib import Path
from contextlib import contextmanager
here=Path(__file__).resolve().parent
sys.path.insert(0,str(here.parents[1]/'recovery'))
from outbox_live import service, gbase_service, OUTBOX_DRIVERS
from sink_live import instance,docker
from task_live import wait
from release import sha

cases={
 'GBASE_8S':('GBASE_8S','TRANSACTIONAL_OUTBOX GBASE8S_CDC_V66','id serial primary key,n money(12,2),spanval interval day(3) to fraction(5),dt datetime year to fraction(5)',"1.25,'1 02:03:04.12345','2026-12-29 01:02:03.12345'","n=2.50"),
 'SQLSERVER':('TSQL','DATABASE_CDC','id int primary key,ts datetime2(7),g uniqueidentifier,v nvarchar(8),tz datetimeoffset(7)',"'2026-12-29T01:02:03.1234567',newid(),N'中文','2026-12-29T01:02:03.1234567+05:30'","v=N'next'"),
 'ORACLE':('ORACLE','TRANSACTION_LOG','id number(9) primary key,n number(20,6),dt date,rawval raw(8),lobval clob',"99999999999999.123456,to_date('2026-12-29 11:12:13','YYYY-MM-DD HH24:MI:SS'),hextoraw('FF00'),rpad(to_clob('x'),70000,'x')","lobval=lobval||'y'"),
 'IBM_DB2':('DB2','TRANSACTIONAL_OUTBOX DB2_READ_LOG_V1','id integer not null primary key,v varchar(8),n decfloat(34),t timestamp(6)',"NULL,decfloat('1.234567890123456789012345678901234E+45'),timestamp '2026-12-29 11:12:13.123456'","v=''"),
 'SAP_HANA':('HANA','TRANSACTIONAL_OUTBOX','id integer primary key,v nvarchar(8),dt seconddate,n smalldecimal',"N'中文','2026-12-29 10:11:12',0.00123","n=0.000001"),

 'KINGBASE':('PG','TRANSACTIONAL_OUTBOX KINGBASE_DECODERBUFS_V1','id int primary key,v varchar(8),n numeric(12,2)',"'中文',-0.10","n=9999999999.99"),
 'GBASE_8C':('PG','TRANSACTIONAL_OUTBOX GBASE8C_MPPDB_V1','id int primary key,v varchar(8),b bytea',"'中文',decode('ff00','hex')","b=decode('00','hex')"),
 'OPENGAUSS':('PG','LOGICAL_REPLICATION','id int primary key,n numeric(12,2),t timestamp(6),v varchar(8)',"1.20,'2026-12-29 01:02:03.000004',''","v=NULL"),
 'DM':('DM','TRANSACTIONAL_OUTBOX DM_LOGMNR_V1','id int primary key,note varchar2(8),n number(12,2)',"'中文',1.23","n=-0.01"),
 'OSCAR':('OSCAR','TRANSACTIONAL_OUTBOX','id int primary key,n decimal(12,2),padded char(8),dt timestamp(6)',"1.25,'xy ',timestamp '2026-12-29 01:02:03.000001'","n=2.10"),
 'GAUSSDB':('B','LOGICAL_REPLICATION','id int primary key,n numeric(20,6),v nvarchar2(8),large_text clob,rawval bytea,a text[],j jsonb,t timestamptz',"""99999999999999.120000,'中文',repeat('x',70000),decode('ff00','hex'),ARRAY['a',NULL],'{"k":1}','2026-12-29 01:02:03.123456+05:30'""","n=-0.000001"),
}


@contextmanager
def isolated(product,password):
    if product=='GBASE_8S':
        with gbase_service(password,ram=True) as value:
            yield value
        return
    if product not in ('IBM_DB2','SQLSERVER','ORACLE'):
        with service(product,password) as value:
            yield value
        return
    if product=='SQLSERVER':
        image='mcr.microsoft.com/mssql/server:2025-latest'
        port=1433
        secret='MSSQL_SA_PASSWORD'
        opts=['--tmpfs','/var/opt/mssql/data:uid=10001,gid=0,size=2g','-e','ACCEPT_EULA=Y','-e','MSSQL_PID=Developer']
        marker='ready for client connections'
        login=['jdbc:sqlserver://127.0.0.1:{};databaseName=tempdb;encrypt=false','sa','com.microsoft.sqlserver.jdbc.SQLServerDriver']
    elif product=='ORACLE':
        image='gvenzl/oracle-free:23-slim'
        port=1521
        secret='ORACLE_PASSWORD'
        opts=['--tmpfs','/opt/oracle/oradata:uid=54321,gid=54321,size=5g']
        marker='DATABASE IS READY TO USE'
        login=['jdbc:oracle:thin:@//127.0.0.1:{}/FREEPDB1','system','oracle.jdbc.OracleDriver']
    else:
        image='icr.io/db2_community/db2:11.5.9.0'
        port=50000
        secret='DB2INST1_PASSWORD'
        opts=['--hostname','db2test','--cap-add','IPC_LOCK','--cap-add','SYS_RESOURCE','-e','LICENSE=accept',
              '-e','DBNAME=fixture','-e','BLU=false','-e','TO_CREATE_SAMPLEDB=false','-e','PERSISTENT_HOME=false']
        marker='Setup has completed'
        login=['jdbc:db2://127.0.0.1:{}/FIXTURE','db2inst1','com.ibm.db2.jcc.DB2Driver']
    arch=docker('image','inspect',image,'--format','{{.Architecture}}')
    # Oracle data files on tmpfs count against the same cgroup as its SGA.
    memory='7g' if product=='ORACLE' else '5g'
    opts.extend(['--memory',memory,'--shm-size','1g','--platform','linux/'+arch,'-e',secret])
    with instance(image,port,options=opts,env=os.environ|{secret:password}) as (cid,mapped):
        def ready():
            if docker('inspect','-f','{{.State.Running}}',cid)!='true':
                raise RuntimeError('fixture exited')
            log=docker('logs',cid)
            if product=='IBM_DB2' and 'SQL1042C' in log:
                raise RuntimeError('SQL1042C: database manager startup failed')
            return marker in log
        wait(ready,900 if product in ("IBM_DB2","ORACLE") else 360)
        if product=="SQLSERVER":
            wait(lambda: "1" in docker("exec",cid,"sh","-c",
                '/opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -Q "SELECT 1"'),90)
        login[0]=login[0].format(mapped)
        yield login,docker('inspect','-f','{{.Image}}',cid)


def run(current,previous,product,route,*,hxe=None,db2=None):
    dialect,routes,*sql=cases[product]
    selected=routes.split() if route=='both' and product=='IBM_DB2' else [route]
    if not __debug__ or not set(selected)<=set(routes.split()) or sha(current)==sha(previous):
        raise ValueError("require assertions, distinct artifacts and valid route")
    password='Grid8'+secrets.token_hex(5) if product=='OSCAR' else 'Grid@8'+secrets.token_hex(9)
    if db2:
        if product!='IBM_DB2' or hxe:
            raise ValueError('require a Db2 pair fixture')
        password=db2[2]
    print(product,route,sha(current),sha(previous),flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run(['javac','-proc:none','-cp',current,'-d',tmp,here/'VendorRows.java',
                        here.parent/'sql/SqlMatrix.java',here.parent/'sql/Pairs.java'],check=True)
        def check(login,image,password,route):
            if product=="OPENGAUSS": login[2]="io.github.rivomesh.gaussdb.jdbc.Driver"

            print(image,flush=True)
            driver=here.parents[2]/'deploy/development/drivers'/{'SQLSERVER':'mssql-jdbc-13.2.1.jre11.jar','ORACLE':'ojdbc8.jar',**OUTBOX_DRIVERS}.get(product,'none')
            sequence=[previous,current,previous,current]
            if product in ('DM','GBASE_8S','OSCAR'):
                sequence=[current,previous,current,previous]
            if os.getenv('FD_CURRENT_ONLY')=='1':
                sequence=[current]*4
                print('candidate only; no upgrade/rollback claim',flush=True)
            fixture=dict(FD_PASSWORD=password)
            if product=='IBM_DB2':
                fixture['FD_DB2_RUN']=secrets.token_hex(5)
            jcc=os.getenv('FD_DB2_JCC') if product=='IBM_DB2' else None
            if jcc:
                jcc=Path(jcc).resolve(strict=True)
                print('external JCC',jcc.name,sha(jcc),flush=True)
            for phase,jar in zip(['init','update','delete','verify'],sequence):
                entries=[tmp,jcc,jar] if jcc else [tmp,jar,driver]
                subprocess.run(['java','-ea','-cp',os.pathsep.join(map(str,entries)),'VendorRows',
                                *login,product,dialect,route,phase,*sql],env=os.environ|fixture,
                               check=True,timeout=300 if db2 else 90)

        if product=='SAP_HANA':
            from hana_matrix import run as start
            def probe(jar,driver,cid,pw):
                port=docker('port',cid,'39041').split(':')[-1]
                check([f'jdbc:sap://127.0.0.1:{port}','SYSTEM','com.sap.db.jdbc.Driver'],docker('inspect','-f','{{.Image}}',cid),pw,route)
            if hxe is None:
                start(current,None,True,probe,ram_log=True)
            else:
                probe(current,None,*hxe)
        elif db2:
            for choice in selected:
                check(*db2[:2],password,choice)
        else:
            with isolated(product,password) as (login,image):
                for choice in selected:
                    check(login,image,password,choice)

if __name__=='__main__':
    current,previous=map(Path,sys.argv[1:3])
    run(current,previous,*sys.argv[3:])
