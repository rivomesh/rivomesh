"""Two independent servers and a packaged Worker. Private containers and journal per run."""
from pathlib import Path
import os, secrets, sys, tempfile
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'recovery'))
from binlog_live import instance, docker, worker, wait, MYSQL

def verify(jar,product):
    maria=product=='MARIADB'
    simulated=product=='POLARDB'
    image='mysql:8.0' if simulated else MYSQL[product]
    secret=secrets.token_hex(18)
    env=os.environ|dict(MYSQL_ROOT_PASSWORD=secret,MYSQL_ROOT_HOST='%',MYSQL_DATABASE='sales')
    flags=['--server-id=1234','--log-bin=fixture-bin','--binlog-format=ROW','--binlog-row-image=FULL']
    if not maria:
        flags+=['--gtid-mode=ON','--enforce-gtid-consistency=ON']
    def server(*options):
        return instance(image,3306,*options,options=('-e','MYSQL_ROOT_PASSWORD','-e','MYSQL_ROOT_HOST','-e','MYSQL_DATABASE'),env=env)
    with tempfile.TemporaryDirectory() as tmp,server(*flags) as (src,port),server('--server-id=1235') as (dst,writer):
        home=Path(tmp)
        client='mariadb' if maria else 'mysql'
        def sql(query,cid=src):
            return docker('exec','-i',cid,'sh','-c',f'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" {client} -h127.0.0.1 -uroot -NB sales',data=query+';')
        wait(lambda: sql('SELECT 1')==sql('SELECT 1',dst)=='1')
        if maria:
            shape="id INT PRIMARY KEY,note VARCHAR(8) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"
            value="CONVERT(0xe4b8adf09f9880 USING utf8mb4)"
            sql("CREATE TABLE rm_binlog_config(table_name VARCHAR(64) PRIMARY KEY, replica_id BIGINT, source_epoch VARCHAR(64)); INSERT INTO rm_binlog_config VALUES('orders',53421,'first')")
        elif simulated:
            shape="id BIGINT UNSIGNED PRIMARY KEY,note VARCHAR(8) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin,dt DATETIME(6)"
            value="CONVERT(0xe4b8adf09f9880 USING utf8mb4),'2026-12-29 00:00:00.000009'"
        else:
            shape="id BIGINT UNSIGNED PRIMARY KEY,note BINARY(4)"
            value="X'80'"
        ddl=f"CREATE TABLE orders({shape}, amount DECIMAL(12,2)) ENGINE=InnoDB"
        sql(ddl)
        sql("CREATE DATABASE reused; USE reused; "+ddl,dst)
        key=1 if maria else 18446744073709551615
        sql(f"INSERT INTO orders VALUES({key},{value},9999999999.99)")
        def url(p,db):
            if maria:
                return f'jdbc:mysql://127.0.0.1:{p}/{db}?useSSL=false'
            return f'jdbc:mysql://127.0.0.1:{p}/{db}?sslMode=DISABLED&allowPublicKeyRetrieval=true'
        login=dict(username='root',password='${MYSQL_ROOT_PASSWORD}')
        source=dict(type=product,clusterId='fixture',serverId=50121,topology='SINGLE',jdbc=dict(url=url(port,'sales')),**login)
        if maria:
            source.update(database='sales',captureRouteId='TRANSACTION_LOG')
        def target(name):
            t=dict(product=product,id=name,url=url(writer,''),metadataSchema=name+'_meta',mappings=dict(sales=name),
                   nativeTypeProfile='mysql-variant-v1',**login)
            return t
        config=dict(formatVersion=1,pipelineId='recover',nodeId='test',databases=['sales'],source=source,
                    sourceTables=dict(sales=['orders']),targets=[target('fresh'),target('reused')],
                    journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,
                    heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
        def expect(p):
            columns="id,HEX(note),amount"+(",dt" if simulated else "")
            query="SELECT "+columns+" FROM {}.orders ORDER BY id"
            rows=sql(query.format('sales'))
            def same():
                log=(home/'log').read_text().replace(secret,'***')
                if p.poll() is not None or 'RIVOMESH_FAILURE_CONTEXT' in log and 'JOURNAL_BUSY' not in log:
                    print(log[-4800:])
                    raise RuntimeError(product)
                return all(sql(query.format(db),dst)==rows for db in ['fresh','reused'])
            wait(same,45)
        previous=Path(os.environ['FD_PREVIOUS_JAR']).resolve() if 'FD_PREVIOUS_JAR' in env else jar
        if os.getenv('FD_SNAPSHOT_CUTS')=='1':
            import json
            sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
            from fidelity.release.snapshot_cuts import exercise
            task=home/'task.json'
            task.write_text(json.dumps(config))
            exercise(jar, task, env=env, cwd=home)
        with worker(previous,home,env,config) as p:
            expect(p)
            sql("BEGIN; DELETE FROM orders; ROLLBACK; INSERT INTO orders(id,note,amount) VALUES(2,NULL,NULL)")
            expect(p)
        sql(f"BEGIN; UPDATE orders SET amount=-0.01 WHERE id={key}; DELETE FROM orders WHERE id=2; COMMIT")
        for artifact in ([jar,previous,jar] if previous!=jar else [jar,jar]):
            with worker(artifact,home,env,config) as p:
                expect(p)
                sql(f"UPDATE orders SET amount=amount+0.02 WHERE id={key}")
                expect(p)
        if previous!=jar:
            print("COMPAT",product,"previous -> candidate -> previous -> candidate, persisted journal and fresh/reused targets")
        if simulated:
            # Default mode validates existing tables when provisioning, not during CLI check.
            sql("CREATE DATABASE narrow; USE narrow; "+ddl.replace("DATETIME(6)","DATETIME(3)"),dst)
            config.update(pipelineId='negative',targets=[target('narrow')],
                          journal=dict(mode='LOCAL',path=str(home/'negative')))
            with worker(jar,home,env,config) as p:
                wait(lambda: 'TARGET_COLUMN_TYPE_MISMATCH' in (home/'log').read_text(),40)
                assert sql("SELECT COUNT(*) FROM narrow.orders",dst)=='0'
        print("SIMULATED" if simulated else "PASS",product,'Worker snapshot+binlog same-product fresh/reused targets, rollback, offline replay, twice restarted')

if __name__=='__main__':
    jar=Path(sys.argv[1]).resolve()
    if sys.argv[2]=='POLARDB':
        from polardb_sim import simulated_jar
        with simulated_jar(jar) as simulated:
            verify(simulated,'POLARDB')
    else:
        verify(jar,sys.argv[2])
