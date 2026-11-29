#!/usr/bin/env python3
"""Qualify adoption of two preloaded DM8 tables on a dedicated disposable server."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ('artifact', 'driver', 'java', 'output'):
        parser.add_argument('--'+option, type=Path, required=True)
    parser.add_argument('--classes', type=Path)
    parser.add_argument('--dm-fixture', type=Path, help='Optionally consume a dedicated disposable baseline fixture')
    parser.add_argument('--dm-image', default='dm8:dm8_20250924_rev288894_HWarm_kylin10_64')
    args = parser.parse_args()
    if args.dm_fixture:
        fixture = json.loads(args.dm_fixture.read_text())
        if not re.fullmatch(r'rivo-dm-baseline-[a-f0-9]{10}',fixture['name']) or args.dm_fixture.stat().st_mode & 0o077:
            parser.error('Expected a private JSON descriptor for a dedicated DM baseline fixture')
    else:
        fixture = {'name':'rivo-dm-baseline-'+secrets.token_hex(5),
                   'password':'RivD9x'+secrets.token_hex(14), 'image':args.dm_image}
    dm = fixture['name']
    artifact, driver, java = (path.resolve(strict=True) for path in (args.artifact,args.driver,args.java))
    output = args.output.resolve()
    output.mkdir(mode=0o700, parents=True)
    fixture_source = Path(__file__).with_name('DmExistingBaselineFixture.java').resolve()
    mysql = 'rivo-dm-baseline-mysql-'+secrets.token_hex(5)
    mysql_secret = 'RivM9x'+secrets.token_hex(14)
    admin = fixture['password']
    writer = 'DM_BASELINE_WRITER'
    env = dict(os.environ, MYSQL_ROOT_PASSWORD=mysql_secret, DM_BASELINE_PASSWORD=admin,
               SYSDBA_PWD=admin, SYSSSO_PWD=admin, SYSAUDITOR_PWD=admin)
    classpath = os.pathsep.join(([str(args.classes.resolve(strict=True))] if args.classes else [])+[str(artifact),str(driver)])
    program = [str(java),'-Xmx320m','-XX:ActiveProcessorCount=2','-cp',classpath,'io.github.rivomesh.Main']
    task, logs = output/'task.json', output/'worker.log'
    worker = None
    report = {'status':'FAIL','checks':[], 'artifactSha256':hashlib.sha256(artifact.read_bytes()).hexdigest(),
              'driverSha256':hashlib.sha256(driver.read_bytes()).hexdigest(), 'mysqlImage':'mysql:8.4.13', 'dmImage':fixture['image']}
    if args.classes:
        report['classOverlaySha256'] = {p.relative_to(args.classes).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
                                       for p in sorted(args.classes.rglob('*.class'))}

    def run(*command, data=None, timeout=35):
        process = subprocess.run(command,input=data,text=True,capture_output=True,env=env,timeout=timeout)
        reportable=(process.stdout+process.stderr).replace(admin,'[fixture-secret]').replace(mysql_secret,'[fixture-secret]')
        if process.returncode:
            raise RuntimeError(reportable)
        return process.stdout

    def dm_sql(sql, principal='SYSDBA', *arguments):
        result = run(java,'-Xmx96m','-cp',str(output)+os.pathsep+str(driver),'DmExistingBaselineFixture',principal,*arguments,data=sql)
        return [line.removeprefix('RM:') for line in result.splitlines() if line.startswith('RM:')]

    def mysql_sql(sql):
        return run('docker','exec','-i',mysql,'sh','-ec',
                   'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -h127.0.0.1 -uroot -N -B',data=sql).strip()

    def endpoint(name, port):
        address = run('docker','port',name,port+'/tcp').strip()
        assert re.fullmatch(r'127\.0\.0\.1:[0-9]+',address), address
        return address

    def wait(check, label, timeout=55):
        end = time.monotonic()+timeout
        last = None
        while time.monotonic()<end:
            try:
                if check(): return
            except RuntimeError as error:
                last = error
            time.sleep(.3)
        raise AssertionError(label) from last

    def record(label):
        report['checks'].append(label)
        print('PASS '+label,flush=True)

    def start():
        nonlocal worker
        with logs.open('ab') as stream:
            worker=subprocess.Popen([*program,'run',task],env=env,stdout=stream,stderr=subprocess.STDOUT)

    def stop():
        nonlocal worker
        if worker is not None and worker.poll() is None:
            worker.kill()
            worker.wait(timeout=12)
        worker=None

    def state():
        return json.loads(run(*program,'status',task))['subscriptions'][0]

    def paused(code):
        def matches():
            subscription=state()
            if subscription['state']!='PAUSED': return False
            assert subscription.get('errorCode')==code, subscription.get('errorCode')
            return True
        wait(matches,code)

    def resume():
        run(*program,'resume',task,'dm',str(state()['errorGeneration']))

    try:
        run(java.with_name('javac'),'-d',output,fixture_source)
        if not args.dm_fixture:
            files=Path(__file__).resolve().parent
            run('docker','run','-d','--pull=never','--name',dm,'--memory=2g','--cpus=1','-p','127.0.0.1::5236',
                '--entrypoint','/bin/bash','--health-cmd','/bin/bash /fixture/health.sh','--health-interval','3s',
                '-v',str(files/'start.sh')+':/fixture/start.sh:ro','-v',str(files/'health.sh')+':/fixture/health.sh:ro',
                '-e','SYSDBA_PWD','-e','SYSSSO_PWD','-e','SYSAUDITOR_PWD','-e','UNICODE_FLAG=1',
                '-e','CASE_SENSITIVE=1','-e','BLANK_PAD_MODE=1','-e','PAGE_SIZE=32','-e','BUFFER=128',
                '-e','TIME_ZONE=+00:00',fixture['image'],'/fixture/start.sh')
        url='jdbc:dm://'+endpoint(dm,'5236')+'?connectTimeout=3000&socketTimeout=15000'
        env['DM_BASELINE_URL']=url
        run('docker','run','-d','--pull=never','--name',mysql,'--memory=1g','--cpus=1',
            '-p','127.0.0.1::3306','-e','MYSQL_ROOT_PASSWORD','-e','MYSQL_ROOT_HOST=%','mysql:8.4.13',
            '--innodb-buffer-pool-size=64M','--server-id=92541','--log-bin=bin','--gtid-mode=ON',
            '--enforce-gtid-consistency=ON','--binlog-format=ROW','--binlog-row-image=FULL','--binlog-transaction-compression=OFF')
        wait(lambda: mysql_sql('SELECT VERSION();')=='8.4.13','MySQL 8.4.13 startup')
        wait(lambda: run('docker','inspect','--format','{{.State.Health.Status}}',dm).strip()=='healthy',
             'Native DM startup',90)
        mysql_sql('''CREATE DATABASE dm_baseline_source;
            CREATE TABLE dm_baseline_source.alpha(id BIGINT PRIMARY KEY,tag VARCHAR(20) NOT NULL);
            INSERT INTO dm_baseline_source.alpha VALUES(1,'same');
            CREATE TABLE dm_baseline_source.orders(tenant BIGINT,id BIGINT,payload JSON,PRIMARY KEY(tenant,id));
            INSERT INTO dm_baseline_source.orders VALUES(7,1,'{"n":18446744073709551615}');''')
        dm_sql(f'''CREATE USER {writer} IDENTIFIED BY "{admin}";
            GRANT CREATE SESSION, CREATE TABLE TO {writer};
            GRANT VTI TO {writer};
            GRANT SELECT ON SYS.DBA_TABLES TO {writer};
            GRANT SELECT ON SYS.DBA_TRIGGERS TO {writer};
            GRANT SELECT ON SYS.DBA_TAB_COLS TO {writer};
            GRANT SELECT ON SYS.DBA_INDEXES TO {writer};
            CREATE SCHEMA DM_BASELINE_META AUTHORIZATION {writer};
            CREATE SCHEMA DM_BASELINE_A AUTHORIZATION {writer};
            CREATE SCHEMA DM_BASELINE_B AUTHORIZATION {writer};
            CREATE SCHEMA DM_BASELINE_OUTSIDE AUTHORIZATION SYSDBA;
            CREATE TABLE DM_BASELINE_META."rm_sink_job" (
                pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,fingerprint VARCHAR(64) NOT NULL,
                generation VARCHAR(128) NOT NULL,epoch BIGINT NOT NULL,stream_seq BIGINT NOT NULL,transaction_id VARCHAR(512),
                transaction_hash VARCHAR(64),layout_origin VARCHAR(16) DEFAULT 'FRESH' NOT NULL,PRIMARY KEY(pipeline_id,subscription_id));
            CREATE TABLE DM_BASELINE_META."rm_sink_table" (
                pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,table_id VARCHAR(64) NOT NULL,
                schema_version INTEGER NOT NULL,schema_hash VARCHAR(64) NOT NULL,snapshot_id VARCHAR(36),snapshot_state VARCHAR(16),
                next_part INTEGER NOT NULL,row_count BIGINT NOT NULL,last_part_hash VARCHAR(64),PRIMARY KEY(pipeline_id,subscription_id,table_id));
            CREATE TABLE DM_BASELINE_A."_rivomesh_owner" (
                table_name VARCHAR(128) PRIMARY KEY,pipeline_id VARCHAR(128) NOT NULL,
                subscription_id VARCHAR(128) NOT NULL,generation VARCHAR(128) NOT NULL);
            CREATE TABLE DM_BASELINE_B."_rivomesh_owner" (
                table_name VARCHAR(128) PRIMARY KEY,pipeline_id VARCHAR(128) NOT NULL,
                subscription_id VARCHAR(128) NOT NULL,generation VARCHAR(128) NOT NULL);
            GRANT SELECT, INSERT, UPDATE, DELETE ON DM_BASELINE_META."rm_sink_job" TO {writer};
            GRANT SELECT, INSERT, UPDATE, DELETE ON DM_BASELINE_META."rm_sink_table" TO {writer};
            GRANT SELECT, INSERT, UPDATE, DELETE ON DM_BASELINE_A."_rivomesh_owner" TO {writer};
            GRANT SELECT, INSERT, UPDATE, DELETE ON DM_BASELINE_B."_rivomesh_owner" TO {writer};
            CREATE TABLE DM_BASELINE_A."alpha"("id" BIGINT PRIMARY KEY,"tag" VARCHAR(80) NOT NULL);
            INSERT INTO DM_BASELINE_A."alpha" VALUES(1,'same');
            CREATE TABLE DM_BASELINE_B."received"("tenant" BIGINT,"id" BIGINT,"payload" CLOB,PRIMARY KEY("tenant","id"));
            INSERT INTO DM_BASELINE_B."received" VALUES(7,1,'{{"n":0}}');
            GRANT SELECT, INSERT, UPDATE, DELETE ON DM_BASELINE_A."alpha" TO {writer};
            GRANT SELECT, INSERT, UPDATE, DELETE ON DM_BASELINE_B."received" TO {writer};
            CREATE TABLE DM_BASELINE_OUTSIDE.REFROW(tenant BIGINT,id BIGINT,
                FOREIGN KEY(tenant,id) REFERENCES DM_BASELINE_B."received"("tenant","id"));
            COMMIT;''')
        catalog_scope = dm_sql('''SELECT 'RM:' || NAME || '|' || TYPE$ FROM SYS.VSYSOBJECTS
            WHERE NAME='DM_BASELINE_META';
            SELECT 'RM:' || COUNT(*) FROM SYS.DBA_TABLES
            WHERE OWNER='DM_BASELINE_META' AND TABLE_NAME IN ('rm_sink_job','rm_sink_table');''', writer)
        assert catalog_scope == ['DM_BASELINE_META|SCH','2'], catalog_scope
        report['jdbcMetadata'] = dm_sql('',writer,'DM_BASELINE_META')
        task.write_text(json.dumps(dict(formatVersion=1,pipelineId='dm_existing_native',nodeId='fixture',
            databases=['dm_baseline_source'],leaseMillis=6000,heartbeatMillis=600,pollIntervalMillis=150,retryDelayMillis=300,
            source=dict(type='MYSQL',expectedVersion='8.4.13', clusterId='dm-existing-source',host='127.0.0.1',
                        port=int(endpoint(mysql,'3306').rsplit(':',1)[1]),username='root',password='${MYSQL_ROOT_PASSWORD}',serverId=92542),
            journal=dict(mode='LOCAL',path='journal'), targets=[dict(id='dm',product='DM',syncMode='INCREMENTAL_ONLY',
                url=url,username=writer,password='${DM_BASELINE_PASSWORD}',metadataSchema='DM_BASELINE_META',
                dm=dict(acknowledgeTextConversions=True),
                mappings={'dm_baseline_source':'DM_BASELINE_A'},tableRoutes=[dict(sourceDatabase='dm_baseline_source',
                    sourceTable='orders',targetNamespace='DM_BASELINE_B',targetTable='received')])])) )
        task.chmod(0o600)
        start()
        paused('DM_BASELINE_CATALOG_GRANTS_REQUIRED')
        dm_sql(f'GRANT SELECT ON SYS.DBA_CONSTRAINTS TO {writer};')
        resume()
        paused('TARGET_FOREIGN_KEYS_REQUIRE_PLAN')
        dm_sql('DROP TABLE DM_BASELINE_OUTSIDE.REFROW;')
        resume()
        paused('TARGET_BASELINE_ROW_MISMATCH')

        def counters():
            return dm_sql('''SELECT 'RM:' || stream_seq FROM DM_BASELINE_META."rm_sink_job";
                SELECT 'RM:' || COUNT(*) FROM DM_BASELINE_META."rm_sink_table";
                SELECT 'RM:' || COUNT(*) FROM DM_BASELINE_A."_rivomesh_owner";
                SELECT 'RM:' || COUNT(*) FROM DM_BASELINE_B."_rivomesh_owner";''')

        assert counters()==['0','0','0','0'], counters()
        record('Scoped dictionary denial, hidden inbound foreign key and equal-count mismatch leave claims and receipts empty')
        mysql_sql('''START TRANSACTION; UPDATE dm_baseline_source.alpha SET tag='live' WHERE id=1;
            UPDATE dm_baseline_source.orders SET payload='{"n":2}' WHERE tenant=7 AND id=1; COMMIT;''')
        dm_sql('''UPDATE DM_BASELINE_B."received" SET "payload"='{"n":18446744073709551615}';
            COMMIT;''')
        lock_source = output/'HoldDmBaselineLock.java'
        lock_source.write_text('''import java.sql.*;
class HoldDmBaselineLock {
    public static void main(String[] args) throws Exception {
        Class.forName("dm.jdbc.driver.DmDriver");
        try (var db=DriverManager.getConnection(System.getenv("DM_BASELINE_URL"),"SYSDBA",System.getenv("DM_BASELINE_PASSWORD"));
             var query=db.createStatement()) {
            db.setAutoCommit(false);
            query.execute("LOCK TABLE DM_BASELINE_B.\\"received\\" IN ROW EXCLUSIVE MODE NOWAIT");
            System.out.println("LOCKED");
            System.in.read();
            db.rollback();
        }
    }
}
''')
        with subprocess.Popen([java,'-Xmx96m','-cp',driver,lock_source],stdin=subprocess.PIPE,stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT,text=True,env=env) as lock:
            try:
                assert lock.stdout.readline().strip()=='LOCKED'
                resume()
                wait(lambda: 'TARGET_RETRYING dm DM_BASELINE_TABLE_BUSY' in logs.read_text(), 'Native competing write fence')
                assert counters()==['0','0','0','0']
            finally:
                lock.stdin.close()
                lock.wait(timeout=12)

        def sequence(n):
            return counters()==[str(n),'2','1','1']

        def snapshots():
            return dm_sql('''SELECT 'RM:' || snapshot_id FROM DM_BASELINE_META."rm_sink_table" ORDER BY table_id;
                SELECT 'RM:' || generation FROM DM_BASELINE_META."rm_sink_job";''')

        wait(lambda: sequence(1),'Verified baseline delivers first retained transaction')
        start_ids=snapshots()
        assert len(start_ids)==3
        record('A competing writer blocks both claims. Release adopts the unchanged baseline and delivers queued CDC once')
        stop()
        mysql_sql('''START TRANSACTION; UPDATE dm_baseline_source.alpha SET tag='restart' WHERE id=1;
            UPDATE dm_baseline_source.orders SET id=2,payload='{"n":3}' WHERE tenant=7 AND id=1; COMMIT;''')
        start()
        wait(lambda: sequence(2),'Original native receipts advance after Worker restart')
        assert snapshots()==start_ids
        assert dm_sql('SELECT \'RM:\' || "tag" FROM DM_BASELINE_A."alpha";')==['restart']
        assert dm_sql('SELECT \'RM:\' || "id" || \'|\' || JSON_VALUE("payload",\'$.n\') FROM DM_BASELINE_B."received";')==['2|3']
        report.update(status='PASS',snapshotIds=start_ids[:2],generation=start_ids[2],acknowledged=2)
        record('Worker restart preserves both original snapshot IDs and the native generation')
    except (AssertionError, RuntimeError, subprocess.TimeoutExpired) as error:
        report['failure']=str(error).replace(admin,'[fixture-secret]').replace(mysql_secret,'[fixture-secret]')
        raise
    finally:
        stop()
        names = [mysql,dm]
        for name in names:
            subprocess.run(['docker','rm','-f','-v',name],capture_output=True,timeout=60)
        report['fixtureRemoved']=all(subprocess.run(['docker','inspect',name],capture_output=True).returncode for name in names)
        if not report['fixtureRemoved']:
            report['status']='FAIL'
        (output/'manifest.json').write_text(json.dumps(report,indent=2)+'\n')


if __name__=='__main__':
    main()
