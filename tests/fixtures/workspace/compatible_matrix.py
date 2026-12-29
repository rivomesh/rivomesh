"""Isolated native SQL checks for the repository's two PostgreSQL-compatible fixtures."""
from pathlib import Path
import os
import secrets
import sys
import time
import subprocess
from controller import controller
from native_roundtrip import roundtrip, estimated_plan
from grid_http import check_reviewed_rows, exercise, empty_grid, review_and_read_only
from restricted_reader import restricted_reader
from nosql import docker, instance

PRODUCTS={
    'KINGBASE': ('kingbase','kingbase_v009r001c001b0025_single_arm:v1',54321,'kingbase8','system','test',
                 '/home/kingbase/install/kingbase/bin/ksql','/home/kingbase/userdata'),
    'GBASE_8C': ('gbase8c','pgadapter-gbase8c-fixture:v6-s1.3.0b19',5432,'gbase8c','rivomesh_writer','postgres',
                 '/opt/gbase8c/bin/gsql','/var/lib/gbase8c')
}


def matrix(jar,product):
    directory,image,port,driver,user,database,client,volume=PRODUCTS[product]
    script=Path(__file__).resolve().parents[2]/directory/'start.sh'
    password='Grid@8'+secrets.token_hex(10)
    opts=('-e','DB_PASSWORD','--entrypoint','/bin/bash','-v',str(script)+':/fixture/start.sh:ro','-v',volume)
    with instance(image,port,'/fixture/start.sh',options=opts,env=os.environ|dict(DB_PASSWORD=password)) as (cid,mapped):
        def read(sql):
            return docker('exec',cid,client,'-p',str(port),'-U','omm' if directory=='gbase8c' else user,
                          '-d',database,'-Atc',sql)
        for _ in range(100):
            try:
                if directory=='gbase8c':
                    docker('exec',cid,'test','-f','/var/lib/gbase8c/bootstrap.ready')
                if read('SELECT 1')=='1':
                    break
            except subprocess.CalledProcessError:
                if docker('ps','-q','--filter','id='+cid)=='':
                    raise RuntimeError('fixture exited') from None
            time.sleep(1)
        else:
            raise TimeoutError(product)
        print(product,read('SELECT version()')[:90])
        subprocess.run(["java","-cp",jar,str(Path(__file__).with_name("JdbcConflictProbe.java")),
                        product,mapped],env=os.environ|dict(FIXTURE_PASSWORD=password),check=True)
        with controller(jar) as (request,_):
            endpoint=f'jdbc:{driver}://127.0.0.1:{mapped}/{database}'
            saved=request('/api/connections',dict(id='grid',name='grid',product=product,endpoint=endpoint,
                          username=user,credential=password,roles={'SOURCE':{},'SINK':{}}),status=201)
            import cancel_live
            if cancel_live.selected(product):
                return cancel_live.exercise(request,product,saved["revision"])
            scope=dict(revision=saved['revision'],role='SINK')
            def execute(sql,extra=None):
                return request('/api/v1/connections/grid/sql',scope|(extra or {})|dict(sql=sql,limit=10))['results'][0]
            execute('CREATE SCHEMA business')
            execute('CREATE TABLE business.orders(id bigint primary key,n decimal(20,2))')
            execute('INSERT INTO business.orders VALUES(1,1.00),(2,9007199254740993.23)')
            for role in ('SOURCE','SINK'):
                for extra in ({},dict(database=database)):
                    rows=execute('SELECT id,n FROM business.orders ORDER BY id LIMIT 1 OFFSET 1',extra|dict(role=role))['rows']
                    assert rows==[['2','9007199254740993.23']],rows
            estimated_plan(request,"/api/v1/connections/grid",saved["revision"],database)
            roundtrip(request,"/api/v1/connections/grid",saved["revision"],database,"business.orders")
            assert read('SELECT count(*) FROM business.orders')=='2'
            print('PASS',product,'native SQL source, sink, explicit and implicit database, decimal pagination')
            reader='Report@8'+secrets.token_hex(12)
            docker('exec','-i',cid,client,'-p',str(port),'-U','omm' if directory=='gbase8c' else user,
                   '-d',database,'-v','ON_ERROR_STOP=1',data=f"CREATE USER reporter WITH LOGIN PASSWORD '{reader}';\nALTER ROLE reporter SET default_transaction_read_only = on;\n")
            execute("CREATE TABLE business.report(id bigint PRIMARY KEY, note varchar(60))")
            execute("INSERT INTO business.report VALUES (1,'one'),(2,'two')")
            execute("CREATE VIEW business.hidden AS SELECT id FROM business.report")
            execute("GRANT USAGE ON SCHEMA business TO reporter")
            execute("GRANT SELECT ON business.report TO reporter")
            execute("GRANT SELECT ON business.hidden TO reporter")
            execute("CREATE TABLE business.grid_rows(id bigint PRIMARY KEY, n bigint)")
            execute("INSERT INTO business.grid_rows VALUES(1,1),(2,2)")
            api="/api/v1/connections/grid"
            check_reviewed_rows(request,api,saved["revision"],database,execute)
            exercise(request,api,saved["revision"],database,"business",lambda sql:read(sql).splitlines())
            execute("DELETE FROM business.grid_rows")
            empty_grid(request,api,saved["revision"],database,"business.grid_rows")
            execute("GRANT SELECT ON business.grid_rows TO reporter")
            review_and_read_only(request,api,saved["revision"],database,"business.grid_rows",
                                 dict(product=product,endpoint=endpoint,username="reporter",credential=reader))
        with controller(jar) as (request,_):
            saved=request('/api/connections',dict(id='grid',name='grid',product=product,endpoint=endpoint,
                          username=user,credential=password,roles={'SOURCE':{},'SINK':{}}),status=201)
            restricted_reader(request,product,endpoint,reader,saved)
        if "--cluster" in sys.argv:
            from grid_cluster import exercise_cluster
            read("DELETE FROM business.grid_rows")
            read("INSERT INTO business.grid_rows VALUES(1,1),(2,2)")
            def verify(sql):
                return read(sql.replace("FROM grid_rows","FROM business.grid_rows")).splitlines()
            exercise_cluster(jar,dict(product=product,endpoint=endpoint,username=user,credential=password),
                             verify,database=database,schema="business")
        if "--browser" in sys.argv:
            from editor_browser import verify
            with controller(jar,browser=True) as (request,_):
                request('/api/connections',dict(id='grid',name='grid',product=product,endpoint=endpoint,
                        username=user,credential=password,roles={'SOURCE':{},'SINK':{}}),status=201)
                verify(request,sys.argv[sys.argv.index("--browser")+1],"COALESCE","74259","NULL, 74259")
        if "--outbox" in sys.argv:
            for probe in ("OutboxProbe.java","JdbcDeliveryProbe.java"):
                subprocess.run(["java","-cp",jar,str(Path(__file__).with_name(probe)),product,
                                f"jdbc:{driver}://127.0.0.1:{mapped}/{database}",user],
                               env=os.environ|dict(OUTBOX_PASSWORD=password),check=True,timeout=80)



if __name__=='__main__':
    matrix(*sys.argv[1:3])
