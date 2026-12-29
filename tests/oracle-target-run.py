#!/usr/bin/env python3
"""MySQL to Oracle PDB acceptance on disposable native engines."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import time

MYSQL = 'mysql:8.4'
ORACLE = 'container-registry.oracle.com/database/free:latest'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact', type=Path, required=True)
    parser.add_argument('--legacy-artifact', type=Path, help='Worker build using the legacy receipt and ownership layout')
    parser.add_argument('--jdbc-driver', type=Path, required=True)
    parser.add_argument('--classes', type=Path, help='Candidate class overlay for the incremental baseline test')
    parser.add_argument('--java', default='java')
    parser.add_argument('--mysql-image', default=MYSQL)
    parser.add_argument('--image', default=ORACLE)
    parser.add_argument('--oradata-tmpfs', action='store_true',
                        help='Use a disposable in-memory Oracle data directory for this Worker restart test')
    parser.add_argument('--pdb', default='FREEPDB1')
    parser.add_argument('--oracle-platform')
    parser.add_argument('--routed', action='store_true', help='Move the primary table into a separate pre-provisioned schema')
    parser.add_argument('--incremental-existing', action='store_true', help='Verify Oracle adoption of two preloaded routed tables')
    parser.add_argument('--shared', action='store_true', help='Migrate two subscriptions sharing the management schema')
    parser.add_argument('--oracle-journal', action='store_true', help='Store the task journal in a dedicated Oracle PDB schema')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch("[A-Z][A-Z0-9_]{0,29}", args.pdb):
        parser.error("Expected an unquoted uppercase PDB name")
    if args.oracle_journal and args.oradata_tmpfs:
        parser.error('--oracle-journal restarts the database and requires persistent Oracle data')
    if args.oracle_journal and (args.legacy_artifact or args.incremental_existing):
        parser.error('--oracle-journal exercises the current snapshot/CDC profile')
    if args.shared and not args.legacy_artifact:
        parser.error('--shared requires --legacy-artifact')
    if args.incremental_existing and (args.legacy_artifact or args.routed or args.shared):
        parser.error('--incremental-existing has its own independently routed test profile')
    if args.classes and not args.incremental_existing:
        parser.error('--classes requires --incremental-existing')
    artifact = args.artifact.resolve(strict=True)
    legacy_artifact = args.legacy_artifact.resolve(strict=True) if args.legacy_artifact else None
    driver = args.jdbc_driver.resolve(strict=True)
    classes = args.classes.resolve(strict=True) if args.classes else None
    output = args.output.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    prefix = 'rivo-oracle-target-' + secrets.token_hex(4)
    mysql, oracle = prefix + '-mysql', prefix + '-oracle'
    password = 'RvAa9' + secrets.token_hex(12)
    env = dict(os.environ, MYSQL_ROOT_PASSWORD=password, ORACLE_PWD=password, ORACLE_PASSWORD=password,
               RIVO_ORACLE_TARGET_PASSWORD=password)
    result = dict(status='FAIL', checks=[], artifactSha256=hashlib.sha256(artifact.read_bytes()).hexdigest(),
                  driverSha256=hashlib.sha256(driver.read_bytes()).hexdigest(), image=args.image)
    if legacy_artifact:
        result['legacyArtifactSha256'] = hashlib.sha256(legacy_artifact.read_bytes()).hexdigest()
    if classes:
        result['classOverlaySha256'] = {p.relative_to(classes).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
                                        for p in sorted(classes.rglob('*.class'))}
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

    def java_args(command, archive=artifact):
        classpath = [str(archive), str(driver)]
        if classes:
            classpath.insert(0, str(classes))
        return (args.java, '-Xmx384m', '-cp', os.pathsep.join(classpath),
                'io.github.rivomesh.Main', command, str(output / 'pipeline.yml'))

    def start(archive=artifact):
        nonlocal worker
        with (output / 'worker.log').open('a') as log:
            worker = subprocess.Popen(java_args('run', archive), env=env, stdout=log, stderr=subprocess.STDOUT)

    def expect_failure(process, expected):
        if process.returncode == 0 or expected not in process.stdout + process.stderr:
            raise AssertionError(f'Expected {expected}, got {process.stdout}{process.stderr}')

    def migrate(*options, check=True, include_peer=True):
        peers = ('--peer', str(output / 'pipeline.yml'), 'peer') if args.shared and include_peer else ()
        return cmd(*java_args('migrate-oracle-target'), 'ora', '--confirm-offline', *peers, *options, check=check)

    def snapshots(prefix):
        return f'''SELECT snapshot_id FROM RIVO_META."{prefix}table"
                   WHERE subscription_id='ora' AND snapshot_state='COMPLETE' ORDER BY table_id;'''

    def checkpoint(prefix, target='ora'):
        return f'''SELECT stream_seq||'|'||transaction_hash FROM RIVO_META."{prefix}job" WHERE subscription_id='{target}';'''

    def layout(prefix, ownership):
        return oracle_sql(f'''
            SELECT o.OWNER||'|'||o.OBJECT_ID||'|'||p.CONSTRAINT_NAME||'|'||i.OBJECT_ID
              FROM DBA_OBJECTS o JOIN DBA_CONSTRAINTS p ON p.OWNER=o.OWNER AND p.TABLE_NAME=o.OBJECT_NAME
              JOIN DBA_OBJECTS i ON i.OWNER=p.INDEX_OWNER AND i.OBJECT_NAME=p.INDEX_NAME AND i.OBJECT_TYPE='INDEX'
             WHERE o.OBJECT_TYPE='TABLE' AND p.CONSTRAINT_TYPE='P'
               AND ((o.OWNER='RIVO_META' AND o.OBJECT_NAME IN ('{prefix}job','{prefix}table'))
                    OR (o.OWNER IN ('RIVO_TARGET','RIVO_ARCHIVE','RIVO_PEER') AND o.OBJECT_NAME='{ownership}'))
             ORDER BY o.OWNER,o.OBJECT_ID;
            ''')

    def stop():
        nonlocal worker
        if worker is not None:
            worker.kill()
            worker.wait(timeout=15)
            worker = None

    def existing_baseline(config):
        result['catalogVisibility'] = oracle_sql('''SELECT owner||'.'||object_name||'|'||object_type
            FROM DBA_OBJECTS WHERE object_name IN ('DBA_OLS_STATUS','DBA_TRIGGERS','DBA_POLICIES',
                'DBA_XS_APPLIED_POLICIES','REDACTION_POLICIES','DBA_CONSTRAINTS') ORDER BY 1;
            SELECT table_owner||'.'||table_name FROM DBA_SYNONYMS
                WHERE owner='PUBLIC' AND synonym_name='DBA_OLS_STATUS';''').splitlines()
        config['targets'][0].update(syncMode='INCREMENTAL_ONLY', tableRoutes=[dict(
            sourceDatabase='sales', sourceTable='items', targetNamespace='RIVO_ARCHIVE', targetTable='ORDERS')])
        peer = dict(config['targets'][0], id='peer', syncMode='SNAPSHOT_AND_INCREMENTAL', mappings={'sales':'RIVO_PEER'})
        peer.pop('tableRoutes')
        config['targets'].append(peer)
        mysql_sql('''DROP TABLE sales.tags; CREATE TABLE sales.tags(id BIGINT PRIMARY KEY,tag VARCHAR(20) NOT NULL);
                     INSERT INTO sales.tags VALUES(1,'original');''')
        oracle_sql(f'''
            CREATE USER RIVO_ARCHIVE IDENTIFIED BY "{password}" QUOTA 100M ON USERS;
            CREATE USER RIVO_PEER IDENTIFIED BY "{password}" QUOTA 100M ON USERS;
            GRANT SELECT ON LBACSYS.DBA_OLS_STATUS TO RIVO_TARGET;
            GRANT SELECT ON SYS.DBA_TRIGGERS TO RIVO_TARGET;
            GRANT SELECT ON SYS.DBA_POLICIES TO RIVO_TARGET;
            GRANT SELECT ON SYS.DBA_XS_APPLIED_POLICIES TO RIVO_TARGET;
            GRANT SELECT ON SYS.REDACTION_POLICIES TO RIVO_TARGET;
            CREATE TABLE RIVO_ARCHIVE.ORDERS ("id" NUMBER(19,0) PRIMARY KEY, "price" NUMBER(30,10) NOT NULL,
                "title" VARCHAR2(40 CHAR), "payload" CLOB);
            INSERT INTO RIVO_ARCHIVE.ORDERS VALUES(1,12345678901234567890.1234567890,UNISTR('\\4E2D\\6587\\D83D\\DE00 '),'{{"n":1}}');
            CREATE TABLE RIVO_TARGET."tags" ("id" NUMBER(19,0) PRIMARY KEY,"tag" VARCHAR2(20 CHAR) NOT NULL);
            INSERT INTO RIVO_TARGET."tags" VALUES(1,'mismatch');
            GRANT REFERENCES ON RIVO_ARCHIVE.ORDERS TO RIVO_META;
            CREATE TABLE RIVO_META.BASELINE_CHILD (id NUMBER REFERENCES RIVO_ARCHIVE.ORDERS("id"));
            CREATE OR REPLACE TRIGGER RIVO_TARGET.BASELINE_GUARD BEFORE UPDATE ON RIVO_TARGET."tags"
            FOR EACH ROW BEGIN NULL; END;
            /
            CREATE OR REPLACE FUNCTION RIVO_ARCHIVE.DENY_ROWS(s VARCHAR2, t VARCHAR2) RETURN VARCHAR2 AS
            BEGIN RETURN '1=0'; END;
            /
            BEGIN SYS.DBMS_RLS.ADD_POLICY(object_schema=>'RIVO_ARCHIVE',object_name=>'ORDERS',policy_name=>'RM_DENY',
                 function_schema=>'RIVO_ARCHIVE',policy_function=>'DENY_ROWS',statement_types=>'SELECT'); END;
            /
            COMMIT;
            ''')
        (output/'pipeline.yml').write_text(json.dumps(config))
        (output/'pipeline.yml').chmod(0o600)
        cmd(*java_args('check'))
        start()

        def subscription():
            state = json.loads(cmd(*java_args('status')).stdout)
            return next(s for s in state['subscriptions'] if s['id']=='ora')

        def paused(code):
            await_until(lambda: subscription().get('errorCode')==code and subscription()['state']=='PAUSED', code, 35)
            assert oracle_sql('SELECT stream_seq FROM RIVO_META."rm_sink_job" WHERE subscription_id=\'ora\';')=='0'

        def resume():
            cmd(*java_args('resume'),'ora',str(subscription()['errorGeneration']))

        paused('ORACLE_BASELINE_CATALOG_GRANTS_REQUIRED')
        oracle_sql('GRANT SELECT ON SYS.DBA_CONSTRAINTS TO RIVO_TARGET;')
        resume()
        paused('ORACLE_BASELINE_LOCK_GRANT_REQUIRED')
        oracle_sql('GRANT SELECT ON RIVO_ARCHIVE.ORDERS TO RIVO_TARGET;')
        resume()
        paused('ORACLE_BASELINE_ROW_POLICY_UNQUALIFIED')
        oracle_sql("BEGIN SYS.DBMS_RLS.DROP_POLICY('RIVO_ARCHIVE','ORDERS','RM_DENY'); END;\n/")
        resume()
        paused('TARGET_FOREIGN_KEYS_REQUIRE_PLAN')
        oracle_sql('DROP TABLE RIVO_META.BASELINE_CHILD PURGE;')
        resume()
        paused('TARGET_TRIGGERS_REQUIRE_PLAN')
        oracle_sql('DROP TRIGGER RIVO_TARGET.BASELINE_GUARD;')
        resume()
        paused('TARGET_BASELINE_ROW_MISMATCH')
        assert not oracle_sql(snapshots('rm_sink_'))
        assert oracle_sql('SELECT COUNT(*) FROM RIVO_ARCHIVE."_rivomesh_owner";')=='0'
        assert oracle_sql('SELECT COUNT(*) FROM RIVO_TARGET."_rivomesh_owner";')=='0'
        assert oracle_sql('SELECT "tag" FROM RIVO_TARGET."tags";')=='mismatch'
        assert oracle_sql('SELECT JSON_VALUE("payload",\'$.n\') FROM RIVO_ARCHIVE.ORDERS;')=='1'
        checked('Missing catalog or lock grants, VPD, cross-schema FK, trigger and equal-count mismatch leave claims and receipts empty')

        mysql_sql('''START TRANSACTION; UPDATE sales.items SET payload=JSON_OBJECT('n',2) WHERE id=1;
                     UPDATE sales.tags SET tag='live' WHERE id=1; COMMIT;''')
        current = checkpoint('rm_sink_')
        await_until(lambda: oracle_sql(checkpoint('rm_sink_', 'peer')).startswith('1|'), 'Full-load peer advances during Oracle baseline pause')
        assert oracle_sql(current)=='0|'
        oracle_sql('UPDATE RIVO_TARGET."tags" SET "tag"=\'original\' WHERE "id"=1;\nCOMMIT;')
        with subprocess.Popen(['docker','exec','-i',oracle,'sqlplus','-L','-s','/','as','sysdba'],
                              stdin=subprocess.PIPE,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,text=True) as locker:
            try:
                locker.stdin.write(f'ALTER SESSION SET CONTAINER={args.pdb};\n'
                                   'LOCK TABLE RIVO_TARGET."tags" IN EXCLUSIVE MODE NOWAIT;\n')
                locker.stdin.flush()
                await_until(lambda: oracle_sql('''SELECT COUNT(*) FROM v$locked_object l JOIN DBA_OBJECTS o
                    ON o.object_id=l.object_id WHERE o.owner='RIVO_TARGET' AND o.object_name='tags' AND l.locked_mode=6;''')=='1',
                    'Fixture holds the second table write lock',10)
                resume()
                await_until(lambda: 'ORACLE_BASELINE_TABLE_BUSY' in (output/'worker.log').read_text(), 'Oracle sees competing write lock',15)
                assert oracle_sql(current)=='0|' and not oracle_sql(snapshots('rm_sink_'))
            finally:
                locker.stdin.write('ROLLBACK;\nEXIT\n')
                locker.stdin.close()
                locker.wait(timeout=10)

        await_until(lambda: oracle_sql(current).startswith('1|'), 'Oracle applies retained mixed CDC after lock release')
        initial = oracle_sql(snapshots('rm_sink_'))
        generation = oracle_sql('SELECT generation FROM RIVO_META."rm_sink_job" WHERE subscription_id=\'ora\';')
        assert len(initial.splitlines())==2 and oracle_sql('SELECT "tag" FROM RIVO_TARGET."tags";')=='live'
        assert oracle_sql('SELECT JSON_VALUE("payload",\'$.n\') FROM RIVO_ARCHIVE.ORDERS;')=='2'
        checked('A competing Oracle lock leaves both receipts empty. Release applies the retained transaction exactly once')
        stop()
        mysql_sql('''START TRANSACTION; UPDATE sales.items SET payload=JSON_OBJECT('n',3) WHERE id=1;
                     UPDATE sales.tags SET tag='restart' WHERE id=1; COMMIT;''')
        start()
        await_until(lambda: oracle_sql(current).startswith('2|'), 'Original Oracle receipt advances after Worker restart')
        assert oracle_sql(snapshots('rm_sink_'))==initial
        assert oracle_sql('SELECT generation FROM RIVO_META."rm_sink_job" WHERE subscription_id=\'ora\';')==generation
        assert oracle_sql('SELECT "tag" FROM RIVO_TARGET."tags";')=='restart'
        assert oracle_sql('SELECT JSON_VALUE("payload",\'$.n\') FROM RIVO_ARCHIVE.ORDERS;')=='3'
        result.update(snapshotIds=initial.splitlines(),generation=generation,receipt=oracle_sql(current))
        checked('Recreated Worker retains both snapshot receipts and resumes at the original Oracle generation')

    try:
        docker('run', '-d', '--name', mysql, '--pull=never', '-p', '127.0.0.1::3306',
               '-e', 'MYSQL_ROOT_PASSWORD', '-e', 'MYSQL_ROOT_HOST=%', '--memory=1g',
               '--tmpfs','/var/lib/mysql:rw,size=512m','--tmpfs','/var/run/mysqld:rw,size=8m',
               args.mysql_image, '--innodb-buffer-pool-size=64M', '--server-id=9227', '--log-bin=bin', '--gtid-mode=ON',
               '--enforce-gtid-consistency=ON', '--binlog-format=ROW',
               '--binlog-row-image=FULL', '--binlog-transaction-compression=OFF')
        platform = ('--platform', args.oracle_platform) if args.oracle_platform else ()
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            listener_port = listener.getsockname()[1]
        storage = ('--tmpfs', '/opt/oracle/oradata:rw,size=5500m,mode=0755,uid=54321,gid=54321',
                   '--memory=7g') if args.oradata_tmpfs else ('--memory=3g',)
        docker('run', '-d', '--name', oracle, '--pull=never', *platform, '-e', 'ORACLE_PWD', '-e', 'ORACLE_PASSWORD',
               '-p', f'127.0.0.1:{listener_port}:1521', *storage, '--cpus=2', '--shm-size=1g', args.image)
        await_until(lambda: mysql_sql('SELECT VERSION();').startswith('8.4.'), 'MySQL startup')
        mysql_sql("""
            CREATE DATABASE sales DEFAULT CHARACTER SET utf8mb4;
            CREATE TABLE sales.items(id BIGINT PRIMARY KEY, price DECIMAL(30,10) NOT NULL,
                 title VARCHAR(40), payload JSON, UNIQUE KEY title_lookup(title));
            CREATE TABLE sales.tags(tag VARCHAR(20) NOT NULL);
            INSERT INTO sales.items VALUES(1,12345678901234567890.1234567890,'中文😀 ',JSON_OBJECT('n',1));
            INSERT INTO sales.tags VALUES('same'),('same');
            """)
        if args.image == 'container-registry.oracle.com/database/free:latest-lite':
            # Free can open its PDB briefly before the startup hook restarts the instance.
            await_until(lambda: docker('inspect','-f','{{.State.Health.Status}}',oracle).stdout.strip()=='healthy',
                        'Oracle Free initialization', seconds=300)
        await_until(lambda: oracle_sql("SELECT open_mode FROM v$pdbs WHERE name=SYS_CONTEXT('USERENV','CON_NAME');")
                    == 'READ WRITE', 'Oracle PDB startup', seconds=210)
        result['sourceVersion'] = mysql_sql('SELECT VERSION();')
        result['targetVersion'] = oracle_sql('SELECT version_full FROM v$instance;', pdb=False)
        # Free Lite omits USERS in its PDB. Only provision it inside the disposable test instance.
        if args.image == 'container-registry.oracle.com/database/free:latest-lite':
            oracle_sql("""
                DECLARE n NUMBER;
                BEGIN
                    SELECT COUNT(*) INTO n FROM dba_tablespaces WHERE tablespace_name='USERS';
                    IF n=0 THEN
                        EXECUTE IMMEDIATE 'CREATE TABLESPACE USERS DATAFILE ''/opt/oracle/oradata/rm-users.dbf'' SIZE 128M';
                    END IF;
                END;
                /
                ALTER DATABASE DEFAULT TABLESPACE USERS;""")
        oracle_sql(f'''
            CREATE USER RIVO_TARGET IDENTIFIED BY "{password}" QUOTA 100M ON USERS;
            CREATE USER RIVO_META IDENTIFIED BY "{password}" QUOTA 100M ON USERS;
            GRANT CREATE SESSION, CREATE TABLE TO RIVO_TARGET;
            GRANT CREATE ANY TABLE, CREATE ANY INDEX, SELECT ANY TABLE, INSERT ANY TABLE,
                  UPDATE ANY TABLE, DELETE ANY TABLE TO RIVO_TARGET;
            ''')
        if args.routed:
            oracle_sql(f'CREATE USER RIVO_ARCHIVE IDENTIFIED BY "{password}" QUOTA 100M ON USERS;')
        if args.shared:
            oracle_sql(f'CREATE USER RIVO_PEER IDENTIFIED BY "{password}" QUOTA 100M ON USERS;')
        if legacy_artifact:
            oracle_sql('''
                GRANT ALTER ANY TABLE, LOCK ANY TABLE TO RIVO_TARGET;
                GRANT SELECT ON SYS.DBA_OBJECTS TO RIVO_TARGET;
                GRANT SELECT ON SYS.DBA_DEPENDENCIES TO RIVO_TARGET;
                GRANT SELECT ON SYS.DBA_SYNONYMS TO RIVO_TARGET;
                ''')
        items_table = 'RIVO_ARCHIVE."orders"' if args.routed else 'RIVO_TARGET."items"'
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
        if args.oracle_journal:
            oracle_sql(f'''
                CREATE USER RIVO_JOURNAL IDENTIFIED BY "{password}" QUOTA 100M ON USERS;
                GRANT CREATE SESSION, CREATE TABLE TO RIVO_JOURNAL;
                ''')
            config['journal'] = dict(mode='EXTERNAL', product='ORACLE',
                url=config['targets'][0]['url'], username='RIVO_JOURNAL',
                password='${RIVO_ORACLE_TARGET_PASSWORD}', namespace='RIVO_JOURNAL')
            result['journalProduct'] = 'ORACLE'
        if args.incremental_existing:
            existing_baseline(config)
            result['status'] = 'PASS'
            return
        if args.routed:
            config['targets'][0]['tableRoutes'] = [dict(sourceDatabase='sales', sourceTable='items',
                                                       targetNamespace='RIVO_ARCHIVE', targetTable='orders')]
        if args.shared:
            config['targets'].append(dict(config['targets'][0], id='peer', mappings={'sales':'RIVO_PEER'}))
            config['targets'][-1].pop('tableRoutes', None)
        (output/'pipeline.yml').write_text(json.dumps(config))
        cmd(*java_args('check'))
        start(legacy_artifact or artifact)

        row = f"""SELECT "id"||'|'||TO_CHAR("price",'FM99999999999999999990D0000000000',
                  'NLS_NUMERIC_CHARACTERS=''.,''')||'|'||LENGTH("title")||'|'||
                  JSON_VALUE("payload",'$.n' RETURNING NUMBER) FROM {items_table} ORDER BY "id";"""
        first = '1|12345678901234567890.1234567890|4|1'
        tags = 'SELECT COUNT(*) FROM RIVO_TARGET."tags";'
        snaps = snapshots('rm3_sink_' if legacy_artifact else 'rm_sink_')
        await_until(lambda: oracle_sql(row)==first and oracle_sql(tags)=='2' and len(oracle_sql(snaps).splitlines())==2,
                    'Native snapshots and exact types')
        snapshot_ids = oracle_sql(snaps)
        checked('Oracle automatic tables and numeric, Unicode and JSON values plus keyless multiplicity')
        mysql_sql("BEGIN; UPDATE sales.items SET id=2 WHERE id=1; DELETE FROM sales.tags LIMIT 1; COMMIT;")
        second = first.replace('1|','2|',1)
        await_until(lambda: oracle_sql(row)==second and oracle_sql(tags)=='1','Multi-table commit')
        checked('A source transaction moves a numeric key and removes one keyless occurrence')
        if legacy_artifact:
            original_receipt = oracle_sql(checkpoint('rm3_sink_'))
            original_layout = layout('rm3_sink_', '_rivomesh_owner_v3')
            if args.shared:
                await_until(lambda: oracle_sql(checkpoint('rm3_sink_', 'peer')) == original_receipt,
                            'Peer settles on the same native transaction')
            assert len(original_layout.splitlines()) == 3 + args.routed + args.shared
            expect_failure(migrate(check=False), 'ORACLE_TARGET_MIGRATION_STOP_WORKER_REQUIRED')
        stop()
        if legacy_artifact:
            expect_failure(cmd(*java_args('check'), check=False), 'ORACLE_TARGET_MIGRATION_REQUIRED')
            oracle_sql('CREATE TABLE RIVO_META."rm_sink_table" (id NUMBER PRIMARY KEY);')

            def collision_after_lease():
                attempt = migrate(check=False)
                if 'ORACLE_TARGET_MIGRATION_STOP_WORKER_REQUIRED' in attempt.stderr:
                    return False
                expect_failure(attempt, 'ORACLE_TARGET_MIGRATION_NAME_COLLISION')
                return True

            await_until(collision_after_lease, 'Migration recognizes the conflicting current name after the lease expires')
            oracle_sql('DROP TABLE RIVO_META."rm_sink_table" PURGE;')
            if args.shared:
                expect_failure(migrate(check=False, include_peer=False), 'ORACLE_TARGET_MIGRATION_SHARED_SCOPE')
            oracle_sql('CREATE VIEW RIVO_META.migration_dependency AS SELECT stream_seq FROM RIVO_META."rm3_sink_job";')
            expect_failure(migrate(check=False), 'ORACLE_TARGET_MIGRATION_DEPENDENT_OBJECT')
            oracle_sql('DROP VIEW RIVO_META.migration_dependency;')
            oracle_sql('''
                INSERT INTO RIVO_TARGET."_rivomesh_owner_v3" VALUES ('peer','undeclared','ora','peer-generation');
                COMMIT;
                ''')
            expect_failure(migrate(check=False), 'ORACLE_TARGET_MIGRATION_SHARED_SCOPE')
            oracle_sql('''
                DELETE FROM RIVO_TARGET."_rivomesh_owner_v3" WHERE table_name='peer';
                COMMIT;
                ''')
            assert layout('rm3_sink_', '_rivomesh_owner_v3') == original_layout
            assert oracle_sql(checkpoint('rm3_sink_')) == original_receipt
            checked('Migration blocks legacy preflight, live leases, target-name collisions, dependent views and undeclared ownership')

            # Produce the layout left by an interruption between Oracle's implicit DDL commits.
            oracle_sql('ALTER TABLE RIVO_META."rm3_sink_table" RENAME TO "rm_sink_table";')
            expect_failure(cmd(*java_args('check'), check=False), 'ORACLE_TARGET_MIGRATION_REQUIRED')
            migration = json.loads(migrate().stdout)
            proof = migration['checkpointSha256']
            assert migration['objects'] == len(original_layout.splitlines())
            assert migration['acknowledged'] == int(original_receipt.split('|')[0])
            assert migration['prefix'] == 'rm_sink_' and migration['affectedSubscriptions'] == 1 + args.shared
            assert json.loads(migrate().stdout) == migration
            assert layout('rm_sink_', '_rivomesh_owner') == original_layout
            assert not layout('rm3_sink_', '_rivomesh_owner_v3')
            assert oracle_sql(checkpoint('rm_sink_')) == original_receipt
            expect_failure(migrate('--rollback', '0' * 64, check=False), 'ORACLE_TARGET_MIGRATION_CHECKPOINT_CHANGED')
            oracle_sql('ALTER TABLE RIVO_META."rm_sink_job" RENAME TO "rm3_sink_job";')
            expect_failure(cmd(*java_args('check'), check=False), 'ORACLE_TARGET_MIGRATION_REQUIRED')
            rollback = json.loads(migrate('--rollback', proof).stdout)
            assert rollback['prefix'] == 'rm3_sink_' and rollback['checkpointSha256'] == proof
            assert layout('rm3_sink_', '_rivomesh_owner_v3') == original_layout
            assert oracle_sql(checkpoint('rm3_sink_')) == original_receipt
            assert json.loads(migrate().stdout) == migration
            assert oracle_sql(snapshots('rm_sink_')) == snapshot_ids
            cmd(*java_args('check'))
            checked('An interrupted migration and rollback preserve table and primary index IDs, receipts and ownership')
            result['migration'] = migration
            snaps = snapshots('rm_sink_')
        else:
            assert layout('rm_sink_', '_rivomesh_owner') and not layout('rm3_sink_', '_rivomesh_owner_v3')
            checked('A new target uses the current receipt and ownership names')
        mysql_sql("UPDATE sales.items SET payload=JSON_OBJECT('n',2) WHERE id=2;")
        if args.oracle_journal:
            docker('restart', '--time', '15', oracle, timeout=90)
            await_until(lambda: oracle_sql(
                f"SELECT open_mode FROM v$pdbs WHERE name='{args.pdb}';", pdb=False) == 'READ WRITE',
                'Original Oracle PDB reopens')
        start()
        third = second[:-1] + '2'
        await_until(lambda: oracle_sql(row)==third and oracle_sql(snaps)==snapshot_ids,'Original snapshots and CDC restart')
        if args.shared:
            await_until(lambda: oracle_sql(row.replace(items_table, 'RIVO_PEER."items"')) == third,
                        'Peer continues after migration from the shared checkpoint')
        checked('Worker restart preserves snapshot IDs and continues from the existing receipt')
        if args.oracle_journal:
            assert oracle_sql('SELECT COUNT(*) FROM RIVO_JOURNAL."rm_job";') == '1'
            checked('The Oracle PDB journal reopens with the original storage and recovers the offline transaction')

        receipt = checkpoint('rm_sink_')
        before = oracle_sql(receipt)
        oracle_sql(f'ALTER TABLE {items_table} ADD CONSTRAINT RM_TEST_GUARD CHECK ("id"<10);')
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
        oracle_sql(f'ALTER TABLE {items_table} DROP CONSTRAINT RM_TEST_GUARD;')
        cmd(*java_args('resume'),'ora',str(paused['errorGeneration']))
        await_until(lambda: oracle_sql(row).splitlines() == [third[:-1] + '3', '20|1.0000000000|7|20']
                    and oracle_sql(receipt)!=before, 'SQL repair and exact replay')
        checked('A native SQL error rolls back business and receipts, then replays after repair')
        if legacy_artifact:
            stop()

            def stale_proof_after_lease():
                attempt = migrate('--rollback', proof, check=False)
                if 'ORACLE_TARGET_MIGRATION_STOP_WORKER_REQUIRED' in attempt.stderr:
                    return False
                expect_failure(attempt, 'ORACLE_TARGET_MIGRATION_CHECKPOINT_CHANGED')
                return True

            await_until(stale_proof_after_lease, 'New Worker progress invalidates the old rollback proof')
            assert layout('rm_sink_', '_rivomesh_owner') == original_layout
            checked('Rollback refuses an old proof after the migrated Worker advances its checkpoint')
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
