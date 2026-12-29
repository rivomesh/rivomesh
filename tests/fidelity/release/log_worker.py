"""Release C3: run the same journal on alternating packages, read via native clients."""
import json
import os
from pathlib import Path
import secrets
import sys
import tempfile

from vendor import here, docker, instance, sha, wait
from snapshot_cuts import exercise
from task_live import worker


def verify(jar, old, driver, env, source, dest, schema, write, rows, receipt):
    if not __debug__ or sha(jar)==sha(old):
        raise ValueError('distinct packages and assertions required')
    print(source['type'],sha(jar),sha(old),driver.name,sha(driver))
    with tempfile.TemporaryDirectory() as tmp:
        home=Path(tmp)
        config=dict(formatVersion=1,pipelineId='native',nodeId='test',databases=[schema],
                    leaseMillis=6000,heartbeatMillis=400,pollIntervalMillis=150,retryDelayMillis=500,
                    source=source,targets=[dest],journal=dict(mode='LOCAL',path=str(home/'local')))
        task=home/'task.json'
        task.write_text(json.dumps(config))
        exercise(jar,task,env=env,cwd=home,driver=driver)
        # CDC windows may include BARRIER transactions in addition to business commits.
        previous=0
        for artifact,action,expected,commits in [
            (jar,'insert','1:base\n2:live',1),
            (old,'change','1:changed',2),
            (jar,'resume','1:changed\n3:next',1)]:
            write(action)
            with worker(artifact,home,env,config,driver=driver) as proc:
                def ready():
                    if proc.poll() is not None:
                        raise RuntimeError('Worker exited')
                    return rows()==expected
                wait(ready,90)
                seq=int(receipt())
                assert seq >= previous+commits, (action,previous,seq)
                previous=seq
                print('PASS',action,expected.replace('\n',','),'receipt',seq,flush=True)


def sqlserver(jar,old):
    env=os.environ | dict(MSSQL_SA_PASSWORD='Grid@8'+secrets.token_hex(10))
    driver=here.parents[2]/'deploy/development/drivers/mssql-jdbc-13.2.1.jre11.jar'
    opts=('--platform','linux/amd64','--memory=5g','--tmpfs','/var/opt/mssql/data:uid=10001,gid=0,size=2g',
          '-e','ACCEPT_EULA=Y','-e','MSSQL_SA_PASSWORD','-e','MSSQL_PID=Developer','-e','MSSQL_AGENT_ENABLED=true')
    with instance('mcr.microsoft.com/mssql/server:2025-latest',1433,options=opts,env=env) as (cid,port):
        print(docker('inspect','-f','{{.Image}}',cid))
        def sql(text,db='sales'):
            return docker('exec','-i',cid,'sh','-c',
                'SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" /opt/mssql-tools18/bin/sqlcmd -C -b -h -1 -W -S localhost -U sa -d "$1"',
                'sql',db,data='SET NOCOUNT ON;\nGO\n'+text+'\nGO\n')
        wait(lambda: sql('SELECT 1','master')=='1',240)
        version=sql("SELECT CONVERT(varchar(32),SERVERPROPERTY('ProductVersion'))",'master')
        print(version)
        sql('CREATE DATABASE sales;\nGO\nCREATE DATABASE replica;\nGO\nALTER DATABASE sales SET ALLOW_SNAPSHOT_ISOLATION ON;','master')
        sql("""EXEC sys.sp_cdc_enable_db;
            CREATE TABLE dbo.orders(id bigint NOT NULL PRIMARY KEY,note nvarchar(40));
            CREATE TABLE dbo.rivomesh_cdc_fence(id uniqueidentifier NOT NULL PRIMARY KEY);
            EXEC sys.sp_cdc_enable_table @source_schema=N'dbo',@source_name=N'orders',@role_name=NULL;
            EXEC sys.sp_cdc_enable_table @source_schema=N'dbo',@source_name=N'rivomesh_cdc_fence',@role_name=NULL;
            INSERT INTO dbo.orders VALUES(1,N'base');""")
        def url(db):
            return f'jdbc:sqlserver://127.0.0.1:{port};databaseName={db};encrypt=true;trustServerCertificate=true;loginTimeout=5'
        auth=dict(username='sa',password='${MSSQL_SA_PASSWORD}')
        source=dict(type='SQLSERVER',database='sales',clusterId='sales_sqlserver',topology='SINGLE',
                    expectedVersion=version,sqlserver=dict(url=url('sales'),tables=['dbo.orders']),**auth)
        dest=dict(product='SQLSERVER',id='dst',url=url('replica'),metadataSchema='rm_meta',mappings={'dbo':'mirror'},**auth)
        def write(action):
            sql(dict(insert="BEGIN TRAN; INSERT INTO dbo.orders VALUES(9,'discard'); ROLLBACK TRAN; INSERT INTO dbo.orders VALUES(2,'live');",
                     change="UPDATE dbo.orders SET note='changed' WHERE id=1; DELETE FROM dbo.orders WHERE id=2;",
                     resume="INSERT INTO dbo.orders VALUES(3,'next');")[action])
        verify(jar,old,driver,env,source,dest,'dbo',write,
               lambda:sql("SELECT CONCAT(id,':',note) FROM mirror.orders ORDER BY id",'replica'),
               lambda:sql("SELECT stream_seq FROM rm_meta.rm_sink_job WHERE subscription_id='dst'",'replica'))


if __name__=='__main__':
    sqlserver(*[Path(x).resolve() for x in sys.argv[1:]])
