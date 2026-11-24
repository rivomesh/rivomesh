#!/usr/bin/env python3
"""MySQL to Oracle PDB acceptance on disposable native engines."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import time

MYSQL = 'mysql:8.4'
ORACLE = 'container-registry.oracle.com/database/free:latest'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact', type=Path, required=True)
    parser.add_argument('--jdbc-driver', type=Path, required=True)
    parser.add_argument('--java', default='java')
    parser.add_argument('--image', default=ORACLE)
    parser.add_argument('--pdb', default='FREEPDB1')
    parser.add_argument('--oracle-platform')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch("[A-Z][A-Z0-9_]{0,29}", args.pdb):
        parser.error("Expected an unquoted uppercase PDB name")
    artifact = args.artifact.resolve(strict=True)
    driver = args.jdbc_driver.resolve(strict=True)
    output = args.output.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    prefix = 'rivo-oracle-target-' + secrets.token_hex(4)
    mysql, oracle = prefix + '-mysql', prefix + '-oracle'
    password = 'RvAa9' + secrets.token_hex(12)
    env = dict(os.environ, MYSQL_ROOT_PASSWORD=password, ORACLE_PWD=password,
               RIVO_ORACLE_TARGET_PASSWORD=password)
    result = dict(status='FAIL', checks=[], artifactSha256=hashlib.sha256(artifact.read_bytes()).hexdigest(),
                  driverSha256=hashlib.sha256(driver.read_bytes()).hexdigest(), image=args.image)
    worker = None

    def cmd(*values, sql=None, check=True, timeout=60):
        return subprocess.run(values, input=sql, text=True, capture_output=True,
                              check=check, timeout=timeout, env=env)

    def docker(*values, **kwargs):
        return cmd('docker', *values, **kwargs)

    def mysql_sql(sql):
        return docker('exec', '-i', mysql, 'sh', '-c',
                      'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -N -B --default-character-set=utf8mb4',
                      sql=sql).stdout.strip()

    def oracle_sql(sql, pdb=True):
        text = ('SET HEADING OFF FEEDBACK OFF PAGESIZE 0 LINESIZE 32767 TRIMSPOOL ON\n'
                'WHENEVER SQLERROR EXIT FAILURE ROLLBACK\n'
                + (f'ALTER SESSION SET CONTAINER={args.pdb};\n' if pdb else '')
                + sql + '\nEXIT\n')
        return docker('exec', '-i', oracle, 'sqlplus', '-L', '-s', '/', 'as', 'sysdba', sql=text).stdout.strip()

    def await_until(fn, message, seconds=100):
        limit = time.monotonic() + seconds
        latest = None
        while time.monotonic() < limit:
            try:
                if fn():
                    return
            except subprocess.CalledProcessError as problem:
                latest = problem.stderr or problem.stdout
            time.sleep(.5)
        raise AssertionError(message + (': ' + latest if latest else ''))

    def checked(message):
        result['checks'].append(message)
        print('PASS ' + message, flush=True)

    def java_args(command):
        return (args.java, '-cp', str(artifact) + os.pathsep + str(driver),
                'io.github.rivomesh.Main', command, str(output / 'pipeline.yml'))

    def start():
        nonlocal worker
        with (output / 'worker.log').open('a') as log:
            worker = subprocess.Popen(java_args('run'), env=env, stdout=log, stderr=subprocess.STDOUT)

    def stop():
        nonlocal worker
        if worker is not None:
            worker.kill()
            worker.wait(timeout=15)
            worker = None

    try:
        docker('run', '-d', '--name', mysql, '--pull=never', '-p', '127.0.0.1::3306',
               '-e', 'MYSQL_ROOT_PASSWORD', '-e', 'MYSQL_ROOT_HOST=%', '--memory=1g',
               '--tmpfs','/var/lib/mysql:rw,size=512m','--tmpfs','/var/run/mysqld:rw,size=8m',
               MYSQL, '--innodb-buffer-pool-size=64M', '--server-id=9227', '--log-bin=bin', '--gtid-mode=ON',
               '--enforce-gtid-consistency=ON', '--binlog-format=ROW',
               '--binlog-row-image=FULL', '--binlog-transaction-compression=OFF')
        platform = ('--platform', args.oracle_platform) if args.oracle_platform else ()
        docker('run', '-d', '--name', oracle, '--pull=never', *platform, '-e', 'ORACLE_PWD',
               '-p', '127.0.0.1::1521', '--memory=3g', '--cpus=2', '--shm-size=1g', args.image)
        await_until(lambda: mysql_sql('SELECT VERSION();').startswith('8.4.'), 'MySQL startup')
        mysql_sql("""
            CREATE DATABASE sales DEFAULT CHARACTER SET utf8mb4;
            CREATE TABLE sales.items(id BIGINT PRIMARY KEY, price DECIMAL(30,10) NOT NULL,
                 title VARCHAR(40), payload JSON, UNIQUE KEY title_lookup(title));
            CREATE TABLE sales.tags(tag VARCHAR(20) NOT NULL);
            INSERT INTO sales.items VALUES(1,12345678901234567890.1234567890,'中文😀 ',JSON_OBJECT('n',1));
            INSERT INTO sales.tags VALUES('same'),('same');
            """)
        await_until(lambda: docker('inspect','-f','{{.State.Health.Status}}',oracle).stdout.strip()=='healthy',
                    'Oracle Free startup', seconds=210)
        result['sourceVersion'] = mysql_sql('SELECT VERSION();')
        result['targetVersion'] = oracle_sql('SELECT version_full FROM v$instance;', pdb=False)
        oracle_sql(f'''
            CREATE USER RIVO_TARGET IDENTIFIED BY "{password}" QUOTA 100M ON USERS;
            CREATE USER RIVO_META IDENTIFIED BY "{password}" QUOTA 100M ON USERS;
            GRANT CREATE SESSION, CREATE TABLE TO RIVO_TARGET;
            GRANT CREATE ANY TABLE, CREATE ANY INDEX, SELECT ANY TABLE, INSERT ANY TABLE,
                  UPDATE ANY TABLE, DELETE ANY TABLE TO RIVO_TARGET;
            ''')
        mysql_port = docker('port',mysql,'3306/tcp').stdout.strip().rsplit(':',1)[1]
        oracle_port = docker('port',oracle,'1521/tcp').stdout.strip().rsplit(':',1)[1]
        config = dict(formatVersion=1,pipelineId='oracle_target_probe',nodeId='fixture',
                      source=dict(type='MYSQL',clusterId='mysql-fixture',host='127.0.0.1',port=int(mysql_port),
                                  username='root',password='${MYSQL_ROOT_PASSWORD}',serverId=92282),
                      databases=['sales'],journal=dict(mode='LOCAL',path='journal'),
                      leaseMillis=6000,heartbeatMillis=500,pollIntervalMillis=100,retryDelayMillis=250,
                      chunkSize=1,targets=[dict(id='ora',product='ORACLE',
                          url=f'jdbc:oracle:thin:@//127.0.0.1:{oracle_port}/{args.pdb}',username='RIVO_TARGET',
                          password='${RIVO_ORACLE_TARGET_PASSWORD}',metadataSchema='RIVO_META',
                          mappings={'sales':'RIVO_TARGET'})])
        (output/'pipeline.yml').write_text(json.dumps(config))
        cmd(*java_args('check'))
        start()

        row = """SELECT "id"||'|'||TO_CHAR("price",'FM99999999999999999990D0000000000',
                  'NLS_NUMERIC_CHARACTERS=''.,''')||'|'||LENGTH("title")||'|'||
                  JSON_VALUE("payload",'$.n' RETURNING NUMBER) FROM RIVO_TARGET."items" ORDER BY "id";"""
        first = '1|12345678901234567890.1234567890|4|1'
        tags = 'SELECT COUNT(*) FROM RIVO_TARGET."tags";'
        snaps = '''SELECT snapshot_id FROM RIVO_META."rm3_sink_table"
                   WHERE snapshot_state='COMPLETE' ORDER BY table_id;'''
        await_until(lambda: oracle_sql(row)==first and oracle_sql(tags)=='2' and len(oracle_sql(snaps).splitlines())==2,
                    'Native snapshots and exact types')
        snapshot_ids = oracle_sql(snaps)
        checked('Oracle automatic tables and numeric, Unicode and JSON values plus keyless multiplicity')
        mysql_sql("BEGIN; UPDATE sales.items SET id=2 WHERE id=1; DELETE FROM sales.tags LIMIT 1; COMMIT;")
        second = first.replace('1|','2|',1)
        await_until(lambda: oracle_sql(row)==second and oracle_sql(tags)=='1','Multi-table commit')
        checked('A source transaction moves a numeric key and removes one keyless occurrence')
        stop()
        mysql_sql("UPDATE sales.items SET payload=JSON_OBJECT('n',2) WHERE id=2;")
        start()
        third = second[:-1] + '2'
        await_until(lambda: oracle_sql(row)==third and oracle_sql(snaps)==snapshot_ids,'Original snapshots and CDC restart')
        checked('Worker restart preserves snapshot IDs and continues from the existing receipt')
        receipt = '''SELECT stream_seq||'|'||transaction_hash FROM RIVO_META."rm3_sink_job";'''
        before = oracle_sql(receipt)
        oracle_sql('ALTER TABLE RIVO_TARGET."items" ADD CONSTRAINT RM_TEST_GUARD CHECK ("id"<10);')
        mysql_sql("BEGIN; UPDATE sales.items SET payload=JSON_OBJECT('n',3) WHERE id=2;"
                  "INSERT INTO sales.items VALUES(20,1,'failure',JSON_OBJECT('n',20)); COMMIT;")
        paused = {}
        def status_paused():
            state = json.loads(cmd(*java_args('status')).stdout)['subscriptions'][0]
            if state['state'] != 'PAUSED':
                return False
            paused.update(state)
            return True
        await_until(status_paused,'Native SQL error pause')
        if oracle_sql(row)!=third or oracle_sql(receipt)!=before:
            raise AssertionError('Native failed transaction advanced rows or receipts')
        oracle_sql('ALTER TABLE RIVO_TARGET."items" DROP CONSTRAINT RM_TEST_GUARD;')
        cmd(*java_args('resume'),'ora',str(paused['errorGeneration']))
        await_until(lambda: oracle_sql(row).splitlines() == [third[:-1] + '3', '20|1.0000000000|7|20']
                    and oracle_sql(receipt)!=before, 'SQL repair and exact replay')
        checked('A native SQL error rolls back business and receipts, then replays after repair')
        result['snapshotIds'] = snapshot_ids.splitlines()
        result['status'] = 'PASS'
    except (AssertionError, subprocess.CalledProcessError) as problem:
        try:
            result['lastTargetRows'] = oracle_sql(row).splitlines()
        except (UnboundLocalError, subprocess.CalledProcessError):
            pass
        result['failure'] = (str(problem) + '\n' + str(getattr(problem,'stdout',''))
                             + str(getattr(problem,'stderr',''))).replace(password,'[REDACTED]')
        raise
    finally:
        stop()
        for role, name in [('mysql',mysql),('oracle',oracle)]:
            if result['status']=='FAIL':
                logs=docker('logs','--tail','60',name,check=False)
                if logs.returncode==0:
                    (output/(role+'.log')).write_text((logs.stdout+logs.stderr).replace(password,'[REDACTED]'))
            docker('stop','--time','5',name,check=False)
            docker('rm','-v',name,check=False)
        result['fixtureRemoved'] = all(docker('container','inspect',n,check=False).returncode for n in (mysql,oracle))
        if not result['fixtureRemoved']:
            result['status'] = 'FAIL'
        (output/'manifest.json').write_text(json.dumps(result,indent=2)+'\n')


if __name__ == '__main__':
    main()
