#!/usr/bin/env python3
"""Reviewed MySQL DDL and PostgreSQL journal/target atomicity on disposable services."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
MYSQL_IMAGES = {
    '5.7': 'mysql:5.7',
    '8.0': 'mysql:8.0.46',
    '8.2': 'mysql:8.2.0',
    '8.4': 'mysql:8.4',
}
POSTGRES = 'postgres:17.12'
JAVA = 'eclipse-temurin:21-jre-jammy'


def eventually(predicate, label, timeout=120):
    stop = time.monotonic() + timeout
    while time.monotonic() < stop:
        try:
            result = predicate()
            if result:
                return result
        except subprocess.CalledProcessError:
            pass
        time.sleep(.5)
    raise AssertionError(label)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact', type=Path, required=True)
    parser.add_argument('--module', type=Path, help='Load a connector JAR beside an external-products core')
    parser.add_argument('--previous-artifact', type=Path,
                        help='Persist the split UNIQUE intent with the previous release before recovering with the candidate')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--target-count', type=int, choices=(1, 2), default=2)
    parser.add_argument('--split-journal', action='store_true',
                        help='Recover one approved DDL across three PostgreSQL databases')
    parser.add_argument('--mysql-version', choices=MYSQL_IMAGES, default='8.4')
    parser.add_argument('--routed', action='store_true', help='Apply reviewed DDL to renamed and relocated PostgreSQL tables')
    args = parser.parse_args()
    if args.split_journal and args.target_count != 2:
        parser.error('--split-journal requires two PostgreSQL destinations')
    if args.previous_artifact and not args.split_journal:
        parser.error('--previous-artifact requires --split-journal')
    artifact = args.artifact.resolve(strict=True)
    previous = args.previous_artifact.resolve(strict=True) if args.previous_artifact else None
    module = args.module.resolve(strict=True) if args.module else None
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    project = 'rivomesh-mysql-ddl-' + secrets.token_hex(5)
    mysql_image = MYSQL_IMAGES[args.mysql_version]
    password = secrets.token_hex(24)
    env = dict(os.environ, MYSQL_ROOT_PASSWORD=password, POSTGRES_PASSWORD=password, COMPOSE_DISABLE_ENV_FILE='1')
    report = dict(status='FAIL', artifactSha256=hashlib.sha256(artifact.read_bytes()).hexdigest(), project=project,
                  checks=[], harnessSha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  mysqlImage=mysql_image, postgresImage=POSTGRES, runtimeImage=JAVA, targetCount=args.target_count,
                  splitJournal=args.split_journal, routed=args.routed)
    if previous:
        report['previousArtifactSha256'] = hashlib.sha256(previous.read_bytes()).hexdigest()
    if module:
        report['moduleSha256'] = hashlib.sha256(module.read_bytes()).hexdigest()

    def passed(label):
        report['checks'].append(label)
        print('PASS ' + label, flush=True)

    with tempfile.TemporaryDirectory(prefix='mysql-ddl-', dir=ROOT/'target') as temporary:
        fixture = Path(temporary)
        services = {
            'mysql': dict(image=mysql_image, mem_limit='1g',
                          environment=dict(MYSQL_ROOT_HOST='%', MYSQL_ROOT_PASSWORD='${MYSQL_ROOT_PASSWORD}'),
                          command=['--server-id=2001','--log-bin=bin','--gtid-mode=ON','--enforce-gtid-consistency=ON',
                                   '--binlog-format=ROW','--binlog-row-image=FULL',
                                   '--innodb-buffer-pool-size=64M'],
                          tmpfs=['/var/lib/mysql:rw,size=512m','/var/run/mysqld:rw,size=8m']),
            'pg': dict(image=POSTGRES,environment=dict(POSTGRES_DB='ddl_test',POSTGRES_PASSWORD='${POSTGRES_PASSWORD}'),
                       tmpfs=['/var/lib/postgresql/data:rw,size=256m','/var/run/postgresql:rw,size=8m']),
            'runner': dict(image=JAVA,mem_limit='1g',environment=dict(MYSQL_ROOT_PASSWORD='${MYSQL_ROOT_PASSWORD}',
                                                                  POSTGRES_PASSWORD='${POSTGRES_PASSWORD}'),
                           volumes=[str(fixture)+':/fixture:ro',str(artifact)+':/app/rivomesh.jar:ro'],
                           entrypoint=['java','-jar','/app/rivomesh.jar'], command=['run','/fixture/task.yml']),
        }
        if module:
            runner = services['runner']
            runner['volumes'].append(str(module) + ':/app/connector.jar:ro')
            runner['entrypoint'] = ['java', '-cp', '/app/rivomesh.jar:/app/connector.jar', 'io.github.rivomesh.Main']
        if previous:
            services['previous-runner'] = dict(services['runner'],
                volumes=[str(fixture)+':/fixture:ro',str(previous)+':/app/rivomesh.jar:ro'],
                entrypoint=['java','-jar','/app/rivomesh.jar'])
        if args.mysql_version == '5.7':
            services['mysql']['platform'] = 'linux/amd64'
            services['mysql']['command'].append('--log-slave-updates=ON')
        else:
            services['mysql']['command'].append('--binlog-transaction-compression=OFF')
        if args.split_journal:
            services.update({'pg-target': services['pg'], 'pg-copy-target': services['pg']})
        composefile = fixture/'docker-compose.json'
        composefile.write_text(json.dumps(dict(services=services)))
        pg_url = 'jdbc:postgresql://pg:5432/ddl_test?connectTimeout=3&socketTimeout=15'
        config = dict(formatVersion=1,pipelineId='approved_ddl',nodeId='ddl-fixture',databases=['sales'],
                      source=dict(type='MYSQL',clusterId='mysql-ddl',host='mysql',port=3306,
                                  username='root',password='${MYSQL_ROOT_PASSWORD}',topology='ASYNC',expectedVersion=args.mysql_version),
                      journal=dict(mode='EXTERNAL',product='POSTGRESQL',url=pg_url,username='postgres',
                                   password='${POSTGRES_PASSWORD}',namespace='ddl_journal'),
                      targets=[dict(id='pg',product='POSTGRESQL',url=pg_url,username='postgres',
                                    password='${POSTGRES_PASSWORD}',metadataSchema='ddl_meta',mappings=dict(sales='sales_copy'))],
                      pollIntervalMillis=100,retryDelayMillis=250,chunkSize=20,leaseMillis=6000,heartbeatMillis=500)
        if args.target_count == 2:
            config['targets'].append(dict(config['targets'][0], id='pg-copy', metadataSchema='ddl_meta_copy', uniquePolicy='PRESERVE',
                                          mappings=dict(sales='sales_copy_two')))
        targets = config['targets']
        if args.routed:
            for ordinal,target in enumerate(targets,1):
                target['tableRoutes']=[dict(sourceDatabase='sales',sourceTable='orders',
                                            targetNamespace='routed_'+str(ordinal),targetTable='history_orders')]

        def destination(target):
            if args.routed:
                rule=target['tableRoutes'][0]
                return rule['targetNamespace'],rule['targetTable']
            return target['mappings']['sales'],'orders'

        primary_namespace,primary_table=destination(targets[0])
        if args.split_journal:
            for target,service in zip(targets,('pg-target','pg-copy-target')):
                target['url']=pg_url.replace('://pg:',f'://{service}:')
        (fixture/'task.yml').write_text(json.dumps(config))

        def compose(*arguments, check=True):
            return subprocess.run(['docker','compose','-p',project,'-f',str(composefile),*arguments],
                                  cwd=ROOT,env=env,text=True,capture_output=True,timeout=180,check=check)

        def mysql(sql, database=None):
            return compose('exec','-T','mysql','sh','-ec',
                           'export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"; exec mysql --protocol=TCP -h127.0.0.1 -uroot -NB "$@"',
                           'mysql',*(['--database='+database] if database else []),'--execute',sql).stdout.strip()

        def pg(sql, service='pg'):
            return compose('exec','-T',service,'psql','-XAt','-U','postgres','-d','ddl_test','-v','ON_ERROR_STOP=1','-c',sql).stdout.strip()

        def cli(command,*parameters,check=True,old=False):
            return compose('run','--rm','--no-deps','previous-runner' if old else 'runner',command,
                           '/fixture/task.yml',*parameters,check=check)

        def failed(command, expected, *parameters, old=False):
            result=cli(command,*parameters,check=False,old=old)
            if result.returncode==0 or expected not in result.stderr+result.stdout:
                raise AssertionError((expected,result.returncode,
                                      (result.stderr+result.stdout).replace(password,'[REDACTED]')[-1800:]))

        def target_rows(query):
            return tuple(pg(query.format(schema=destination(target)[0], table=destination(target)[1], metadata=target['metadataSchema']),
                            target['id']+'-target' if args.split_journal else 'pg') for target in targets)

        def column(name):
            return target_rows("SELECT count(*) FROM information_schema.columns WHERE table_schema='{schema}'"
                               " AND table_name='{table}' AND column_name='"+name+"'")

        def journal_state():
            return pg("SELECT run_state,error_generation,error_code,coalesce(captured::jsonb#>>'{payload,gtidSet}',''),"
                      "next_seq-1 FROM ddl_journal.rm_job").split('|')

        def target_position():
            return target_rows("SELECT stream_seq,transaction_id,transaction_hash FROM {metadata}.rm_sink_job")

        def same_cut():
            captured = journal_state()[4]
            return all(position.split('|')[0] == captured for position in target_position())

        def snapshots():
            source = pg("SELECT snapshot_id,schema_version,next_part,row_count FROM ddl_journal.rm_snapshot")
            materialized = target_rows("SELECT snapshot_id,schema_version,next_part,row_count FROM {metadata}.rm_sink_table")
            return source, materialized

        def same_migrated_snapshots(original,version=2):
            source, materialized = snapshots()
            expected = []
            for item in original[1]:
                fields = item.split('|')
                fields[1] = str(version)
                expected.append('|'.join(fields))
            return source == original[0] and materialized == tuple(expected)

        def every(value):
            return (value,) * args.target_count

        try:
            postgres_services=['pg','pg-target','pg-copy-target'] if args.split_journal else ['pg']
            compose('up','-d','mysql',*postgres_services)
            eventually(lambda:mysql('SELECT 1')=='1','MySQL fixture did not start')
            for service in postgres_services:
                eventually(lambda:pg('SELECT 1',service)=='1',service+' fixture did not start')
            if args.split_journal:
                assert len({pg('SELECT system_identifier FROM pg_control_system()',service)
                            for service in postgres_services})==3
            report['mysqlVersion']=mysql('SELECT @@version')
            report['postgresVersion']=pg('SHOW server_version')
            mysql("CREATE DATABASE sales; CREATE TABLE sales.orders(id INT PRIMARY KEY, note VARCHAR(40));"
                  "INSERT INTO sales.orders VALUES (1,'first')")
            compose('up','-d','runner')
            eventually(lambda:target_rows("SELECT note FROM {schema}.{table} WHERE id=1")==every('first'),'snapshot did not arrive')
            mysql("UPDATE sales.orders SET note='before' WHERE id=1")
            eventually(lambda:target_rows("SELECT note FROM {schema}.{table} WHERE id=1")==every('before')
                       and same_cut(), 'original DML did not drain')
            original_snapshots=snapshots()
            original_target=target_position()
            original_gtid=journal_state()[3]
            assert all(item.split('|')[1]=='1' for item in (original_snapshots[0], *original_snapshots[1]))
            passed('The original snapshot and nonzero PostgreSQL transaction receipt reach the same capture cut')

            query='ALTER TABLE orders ADD COLUMN score INT NULL'
            (fixture/'original.sql').write_bytes(query.encode('utf-8'))
            (fixture/'changed.sql').write_bytes((query+"\n").encode('utf-8'))
            mysql(query,'sales')
            eventually(lambda:journal_state()[2]=='DDL_PLAN_REQUIRED','the native Query event did not stop capture')
            state=journal_state()
            generation=state[1]
            assert state[3]==original_gtid and column('score')==every('0')
            failed('plan-mysql-ddl','MYSQL_DDL_ORIGINAL_QUERY_MISMATCH','/fixture/changed.sql',generation)
            review=json.loads(cli('plan-mysql-ddl','/fixture/original.sql',generation).stdout)
            plan,approved=review['plan'],review['sha256']
            assert json.loads(cli('plan-mysql-ddl','--binlog',generation).stdout)==review
            assert review['state']=='REVIEWED' and plan['schemaVersion']==2 and plan['column']=='score'
            assert set(plan['destinations']) == {target['id'] for target in targets}
            assert {value['relation'] for value in plan['destinations'].values()} == {
                f'"{destination(target)[0]}"."{destination(target)[1]}"' for target in targets}
            assert plan['sourceGtid']==mysql("SELECT GTID_SUBTRACT(@@global.gtid_executed,'"+original_gtid+"')")
            assert journal_state()==state and target_position()==original_target and snapshots()==original_snapshots
            passed('Native original Query bytes and exact last GTID produce a read-only, generation-bound plan')

            operation=str(uuid.uuid4())
            failed('apply-mysql-ddl','MYSQL_DDL_APPROVED_PLAN_CHANGED','/fixture/original.sql',generation,'0'*64,operation)
            if args.split_journal:
                def block_second():
                    pg("CREATE FUNCTION public.block_fixture_ddl() RETURNS event_trigger LANGUAGE plpgsql "
                       "AS $$ BEGIN RETURN; END $$; CREATE EVENT TRIGGER block_fixture_ddl ON ddl_command_end "
                       "EXECUTE FUNCTION public.block_fixture_ddl()", 'pg-copy-target')

                def restore_second():
                    pg("DROP EVENT TRIGGER block_fixture_ddl; DROP FUNCTION public.block_fixture_ddl()", 'pg-copy-target')

                block_second()
                failed('apply-mysql-ddl','MYSQL_DDL_TARGET_EVENT_TRIGGER_PRESENT','--binlog',generation,approved,operation)
                held=journal_state()
                assert held[0]=='ERROR' and held[2]=='MYSQL_DDL_MIGRATION_PENDING'
                assert held[1]==generation and held[3:]==state[3:] and column('score')==('1','0')
                assert target_position()==original_target
                assert pg('SELECT count(*) FROM ddl_journal.rm_schema')=='1'
                failed('resume-pipeline','MYSQL_DDL_MIGRATION_PENDING',generation)
                passed('Interrupting the second PostgreSQL target preserves the exact MySQL checkpoint and durably fences generic resume')

                intent='ddl_journal.rm_approved_mysql_ddl_intent'
                original_hash=pg(f'SELECT payload_hash FROM {intent}')
                assert len(original_hash)==64
                pg(f"UPDATE {intent} SET payload_hash=repeat('0',64)")
                failed('plan-mysql-ddl','MYSQL_DDL_INTENT_INVALID','--binlog',generation)
                assert journal_state()==held and column('score')==('1','0')
                pg(f"UPDATE {intent} SET payload_hash='{original_hash}'")
                mysql("UPDATE sales.orders SET score=147 WHERE id=1")
                resumed_review=json.loads(cli('plan-mysql-ddl','--binlog',generation).stdout)
                assert resumed_review==dict(review,commitInProgress=True)
                restore_second()
                retry=str(uuid.uuid4())
                applied=json.loads(cli('apply-mysql-ddl','--binlog',generation,approved,retry).stdout)
                replay=json.loads(cli('apply-mysql-ddl','--binlog',generation,approved,operation).stdout)
                assert applied['state']=='APPLIED' and replay['state']=='REPLAYED'
                assert replay['receipt']['plan']==applied['receipt']['plan']==plan
                assert column('score')==every('1') and same_migrated_snapshots(original_snapshots)
                assert pg(f'SELECT count(*) FROM {intent}')=='0'
                cli('resume-pipeline',str(applied['receipt']['resumeGeneration']))
                compose('up','-d','runner')
                eventually(lambda:target_rows('SELECT score FROM {schema}.{table}')==every('147') and same_cut(),
                           'split DDL recovery did not deliver the post-approval GTID')
                passed('Digest corruption is refused and a fresh process recovers the original ordered plan after later source writes')

                mysql('ALTER TABLE orders ADD UNIQUE INDEX uq_note (note)','sales')
                eventually(lambda:journal_state()[2]=='DDL_PLAN_REQUIRED','split index DDL did not stop capture')
                next_generation=journal_state()[1]
                idx=json.loads(cli('plan-mysql-ddl','--binlog',next_generation).stdout)
                if previous:
                    assert json.loads(cli('plan-mysql-ddl','--binlog',next_generation,old=True).stdout)==idx
                index=idx['plan']['destinations']['pg']['index']['targetName']
                assert index.isalnum() or all(ch.isalnum() or ch=='_' for ch in index)
                blocked_id=str(uuid.uuid4())
                block_second()
                failed('apply-mysql-ddl','MYSQL_DDL_TARGET_EVENT_TRIGGER_PRESENT','--binlog',
                       next_generation,idx['sha256'],blocked_id,old=previous is not None)
                assert journal_state()[2]=='MYSQL_DDL_MIGRATION_PENDING'
                if previous:
                    assert json.loads(cli('plan-mysql-ddl','--binlog',next_generation).stdout)==dict(idx,commitInProgress=True)
                pg(f'DROP INDEX {primary_namespace}."{index}"; CREATE UNIQUE INDEX "{index}" ON {primary_namespace}.{primary_table}(note)','pg-target')
                restore_second()
                failed('apply-mysql-ddl','MYSQL_DDL_TARGET_CUT_CHANGED','--binlog',next_generation,idx['sha256'],blocked_id)
                assert journal_state()[2]=='MYSQL_DDL_MIGRATION_PENDING'
                pg(f'DROP INDEX {primary_namespace}."{index}"; CREATE INDEX "{index}" ON {primary_namespace}.{primary_table}(note)','pg-target')
                final=json.loads(cli('apply-mysql-ddl','--binlog',next_generation,idx['sha256'],blocked_id).stdout)
                assert final['state']=='APPLIED'
                if previous:
                    replayed=json.loads(cli('apply-mysql-ddl','--binlog',next_generation,idx['sha256'],blocked_id,old=True).stdout)
                    assert replayed['state']=='REPLAYED' and replayed['receipt']==final['receipt']
                    passed('Previous and candidate releases share the plan digest, recover an old split intent and replay the new receipt')
                for target in targets:
                    dest=idx['plan']['destinations'][target['id']]['index']
                    schema,table=destination(target)
                    assert pg("SELECT indisunique FROM pg_index WHERE indexrelid=to_regclass('"
                              +schema+"."+dest['targetName']+"')",target['id']+'-target')==('t' if dest['unique'] else 'f')
                assert same_migrated_snapshots(original_snapshots,version=3)
                cli('resume-pipeline',str(final['receipt']['resumeGeneration']))
                compose('up','-d','runner')
                mysql("UPDATE sales.orders SET note='after split approval' WHERE id=1")
                eventually(lambda:target_rows('SELECT note FROM {schema}.{table}')==every('after split approval')
                           and same_cut(),'split index recovery did not deliver native CDC')
                passed('Split UNIQUE approval verifies the already committed native index shape, rejects a changed index and resumes both policies')

                mysql('ALTER TABLE orders RENAME INDEX uq_note TO uq_remarks','sales')
                eventually(lambda:journal_state()[2]=='DDL_PLAN_REQUIRED','split RENAME INDEX did not stop capture')
                rename_generation=journal_state()[1]
                rename=json.loads(cli('plan-mysql-ddl','--binlog',rename_generation).stdout)
                assert rename['plan']['index']==dict(name='uq_note',columns=['note'],sourceUnique=True,renameTo='uq_remarks')

                def index_identity(target, which):
                    name=rename['plan']['destinations'][target['id']][which]['targetName']
                    schema,table=destination(target)
                    return pg("SELECT c.oid,pg_relation_filenode(c.oid),i.indisunique FROM pg_class c "
                              "JOIN pg_index i ON i.indexrelid=c.oid WHERE c.oid=to_regclass('"+schema+"."+name+"')",
                              target['id']+'-target')

                initial_oids=tuple(index_identity(target,'index') for target in targets)
                assert all(initial_oids)
                rename_id=str(uuid.uuid4())
                block_second()
                failed('apply-mysql-ddl','MYSQL_DDL_TARGET_EVENT_TRIGGER_PRESENT','--binlog',
                       rename_generation,rename['sha256'],rename_id)
                assert journal_state()[2]=='MYSQL_DDL_MIGRATION_PENDING'
                assert index_identity(targets[0],'renamedIndex')==initial_oids[0]
                assert index_identity(targets[1],'index')==initial_oids[1]
                first_projection=rename['plan']['destinations']['pg']['renamedIndex']['targetName']
                pg(f'ALTER INDEX {primary_namespace}."{first_projection}" RENAME TO fixture_original; '
                   f'CREATE INDEX "{first_projection}" ON {primary_namespace}.{primary_table}(note)','pg-target')
                restore_second()
                failed('apply-mysql-ddl','MYSQL_DDL_TARGET_CUT_CHANGED','--binlog',
                       rename_generation,rename['sha256'],rename_id)
                assert index_identity(targets[1],'index')==initial_oids[1]
                pg(f'DROP INDEX {primary_namespace}."{first_projection}"; '
                   f'ALTER INDEX {primary_namespace}.fixture_original RENAME TO "{first_projection}"','pg-target')
                renamed=json.loads(cli('apply-mysql-ddl','--binlog',rename_generation,rename['sha256'],rename_id).stdout)
                assert renamed['state']=='APPLIED'
                assert tuple(index_identity(target,'renamedIndex') for target in targets)==initial_oids
                assert all(not index_identity(target,'index') for target in targets)
                assert same_migrated_snapshots(original_snapshots,version=4)
                cli('resume-pipeline',str(renamed['receipt']['resumeGeneration']))
                compose('up','-d','runner')
                mysql('UPDATE sales.orders SET score=187 WHERE id=1')
                eventually(lambda:target_rows('SELECT score FROM {schema}.{table}')==every('187') and same_cut(),
                           'split index rename did not resume incremental CDC')
                passed('Split RENAME INDEX rejects a same-definition substitute and preserves both original index OIDs and snapshots')

                mysql('ALTER TABLE orders DROP INDEX uq_remarks','sales')
                eventually(lambda:journal_state()[2]=='DDL_PLAN_REQUIRED','split DROP INDEX did not stop capture')
                drop_generation=journal_state()[1]
                drop=json.loads(cli('plan-mysql-ddl','--binlog',drop_generation).stdout)
                assert drop['plan']['index']==dict(name='uq_remarks',columns=['note'],sourceUnique=True,drop=True)

                def native_indexes():
                    found=[]
                    for target in targets:
                        name=rename['plan']['destinations'][target['id']]['renamedIndex']['targetName']
                        schema,table=destination(target)
                        found.append(pg("SELECT to_regclass('"+schema+"."+name+"') IS NOT NULL",target['id']+'-target'))
                    return tuple(found)

                drop_id=str(uuid.uuid4())
                block_second()
                failed('apply-mysql-ddl','MYSQL_DDL_TARGET_EVENT_TRIGGER_PRESENT','--binlog',
                       drop_generation,drop['sha256'],drop_id)
                assert native_indexes()==('f','t') and journal_state()[2]=='MYSQL_DDL_MIGRATION_PENDING'
                restore_second()
                dropped=json.loads(cli('apply-mysql-ddl','--binlog',drop_generation,drop['sha256'],drop_id).stdout)
                assert dropped['state']=='APPLIED' and native_indexes()==('f','f')
                assert same_migrated_snapshots(original_snapshots,version=5)
                assert target_rows("SELECT count(*) FROM pg_constraint WHERE contype='p' "
                                   "AND conrelid=to_regclass('{schema}.{table}')")==every('1')
                cli('resume-pipeline',str(dropped['receipt']['resumeGeneration']))
                compose('up','-d','runner')
                mysql("INSERT INTO sales.orders VALUES(2,'after split approval',99)")
                eventually(lambda:target_rows("SELECT count(*) FROM {schema}.{table} WHERE note='after split approval'")
                           ==every('2') and same_cut(),'CDC stopped after removal of the projected UNIQUE')
                passed('Split DROP INDEX verifies both prior projections, resumes after one removal and carries now-valid duplicates with primary keys')
                report['status']='PASS'
                return

            pg("CREATE FUNCTION ddl_journal.force_fixture_rollback() RETURNS trigger LANGUAGE plpgsql AS "
               "$$ BEGIN RAISE EXCEPTION 'fixture migration rollback'; END $$; "
               "CREATE TRIGGER force_fixture_rollback BEFORE INSERT ON ddl_journal.rm_schema "
               "FOR EACH ROW WHEN (NEW.schema_version=2) EXECUTE FUNCTION ddl_journal.force_fixture_rollback()")
            failed('apply-mysql-ddl','fixture migration rollback','/fixture/original.sql',generation,approved,operation)
            assert journal_state()==state and target_position()==original_target and snapshots()==original_snapshots
            assert column('score')==every('0') and pg('SELECT count(*) FROM ddl_journal.rm_schema')=='1'
            pg('DROP TRIGGER force_fixture_rollback ON ddl_journal.rm_schema; DROP FUNCTION ddl_journal.force_fixture_rollback()')
            passed('Failure after PostgreSQL ALTER rolls back the target DDL, source cut, state and request receipt')

            applied=json.loads(cli('apply-mysql-ddl','/fixture/original.sql',generation,approved,operation).stdout)
            receipt=applied['receipt']
            new_state=journal_state()
            assert applied['state']=='APPLIED' and receipt['plan']==plan and receipt['approvedSha256']==approved
            assert new_state[0]=='PAUSED' and new_state[1]==str(receipt['resumeGeneration'])
            assert new_state[3]==mysql('SELECT @@global.gtid_executed') and new_state[4]==state[4]
            assert column('score')==every('1') and target_rows('SELECT score IS NULL FROM {schema}.{table} WHERE id=1')==every('t')
            assert target_position()==original_target and pg("SELECT string_agg(schema_version::text, ',' ORDER BY schema_version) FROM ddl_journal.rm_schema")=='1,2'
            assert same_migrated_snapshots(original_snapshots)
            assert pg('SELECT count(*) FROM ddl_journal.rm_approved_mysql_ddl')=='1'
            passed('The approved PostgreSQL DDL, two schema versions, native receipt and single MySQL GTID commit together')

            replay=json.loads(cli('apply-mysql-ddl','/fixture/original.sql',generation,approved,operation).stdout)
            assert replay['state']=='REPLAYED' and replay['receipt']==receipt and journal_state()==new_state
            failed('apply-mysql-ddl','MYSQL_DDL_REQUEST_CONFLICT','/fixture/original.sql',generation,'0'*64,operation)
            cli('resume-pipeline',str(receipt['resumeGeneration']))
            compose('up','-d','runner')
            mysql("UPDATE sales.orders SET score=9 WHERE id=1; INSERT INTO sales.orders VALUES(2,'after',NULL)")
            eventually(lambda:target_rows("SELECT id,note,coalesce(score::text,'NULL') FROM {schema}.{table} ORDER BY id")
                       ==every('1|before|9\n2|after|NULL'), 'post-migration DML was not applied')
            compose('kill','-s','SIGKILL','runner')
            mysql("UPDATE sales.orders SET score=16 WHERE id=2")
            compose('up','-d','runner')
            eventually(lambda:target_rows('SELECT score FROM {schema}.{table} WHERE id=2')==every('16')
                       and same_cut(), 'versioned CDC did not resume after SIGKILL')
            assert same_migrated_snapshots(original_snapshots)
            passed('Retry returns the original receipt, then post-DDL CDC and Worker restart reuse the original snapshots')

            compose('stop','-t','10','runner')
            backup_state=journal_state()
            backup_receipts=target_position()
            compose('exec','-T','pg','pg_dump','-U','postgres','-d','ddl_test',
                    '--format=custom','--file=/tmp/rivomesh-ddl-cut.dump')
            mysql("UPDATE sales.orders SET score=27 WHERE id=2")
            compose('exec','-T','pg','sh','-ec',
                    'dropdb -U postgres ddl_test && createdb -U postgres ddl_test && '
                    'pg_restore --exit-on-error -U postgres -d ddl_test /tmp/rivomesh-ddl-cut.dump')
            assert journal_state()==backup_state and target_position()==backup_receipts
            assert target_rows('SELECT score FROM {schema}.{table} WHERE id=2')==every('16')
            restored=json.loads(cli('apply-mysql-ddl','/fixture/original.sql',generation,approved,operation).stdout)
            assert restored['state']=='REPLAYED' and restored['receipt']==receipt
            assert same_migrated_snapshots(original_snapshots)
            compose('up','-d','runner')
            eventually(lambda:target_rows('SELECT score FROM {schema}.{table} WHERE id=2')==every('27')
                       and same_cut(), 'restored schema state did not resume post-backup CDC')
            passed('Restoring the common PostgreSQL backup preserves the migration receipt and resumes the original cut')

            second='ALTER TABLE `sales`.`orders` ADD `wide_score` BIGINT'
            (fixture/'wide.sql').write_bytes(second.encode('utf-8'))
            mysql(second,'sales')
            eventually(lambda:journal_state()[2]=='DDL_PLAN_REQUIRED','second DDL did not stop capture')
            second_generation=journal_state()[1]
            wide_review=json.loads(cli('plan-mysql-ddl','/fixture/wide.sql',second_generation).stdout)
            assert wide_review['plan']['schemaVersion']==3 and wide_review['plan']['column']=='wide_score'
            wide_applied=json.loads(cli('apply-mysql-ddl','--binlog',second_generation,wide_review['sha256'],
                                        str(uuid.uuid4())).stdout)
            assert wide_applied['state']=='APPLIED' and column('wide_score')==every('1')
            assert pg("SELECT string_agg(schema_version::text, ',' ORDER BY schema_version) FROM ddl_journal.rm_schema")=='1,2,3'
            cli('resume-pipeline',str(wide_applied['receipt']['resumeGeneration']))
            compose('up','-d','runner')
            mysql('UPDATE sales.orders SET wide_score=9223372036854775000 WHERE id=2')
            eventually(lambda:target_rows('SELECT wide_score FROM {schema}.{table} WHERE id=2')
                       ==every('9223372036854775000') and same_cut(), 'second schema version did not deliver exact BIGINT')
            assert same_migrated_snapshots(original_snapshots,version=3)
            passed('A second reviewed BIGINT addition retains all three schema versions and delivers an exact 64-bit update')

            third='ALTER TABLE orders ADD COLUMN details JSON NULL'
            (fixture/'json.sql').write_bytes(third.encode('utf-8'))
            mysql(third,'sales')
            eventually(lambda:journal_state()[2]=='DDL_PLAN_REQUIRED','third DDL did not stop capture')
            json_generation=journal_state()[1]
            json_review=json.loads(cli('plan-mysql-ddl','/fixture/json.sql',json_generation).stdout)
            assert json_review['plan']['schemaVersion']==4 and json_review['plan']['column']=='details'
            json_apply=json.loads(cli('apply-mysql-ddl','/fixture/json.sql',json_generation,json_review['sha256'],
                                       str(uuid.uuid4())).stdout)
            assert json_apply['state']=='APPLIED'
            assert target_rows('SELECT details IS NULL FROM {schema}.{table} WHERE id=1')==every('t')
            cli('resume-pipeline',str(json_apply['receipt']['resumeGeneration']))
            compose('up','-d','runner')
            mysql("UPDATE sales.orders SET details=JSON_OBJECT('n',CAST(18446744073709551615 AS UNSIGNED),"
                  "'tags',JSON_ARRAY('alpha',NULL)) WHERE id=2")
            eventually(lambda:target_rows("SELECT details->>'n',details->'tags'->>0,details->'tags'->1 "
                                          "FROM {schema}.{table} WHERE id=2")==every('18446744073709551615|alpha|null')
                       and same_cut(), 'new JSONB column did not preserve native JSON values')
            assert same_migrated_snapshots(original_snapshots,version=4)
            passed('A reviewed JSON addition materializes exact JSONB values after advancing the existing snapshots to version four')

            index='ALTER TABLE orders ADD UNIQUE INDEX uq_note (note)'
            mysql(index,'sales')
            eventually(lambda:journal_state()[2]=='DDL_PLAN_REQUIRED','index DDL did not stop capture')
            index_generation=journal_state()[1]
            index_review=json.loads(cli('plan-mysql-ddl','--binlog',index_generation).stdout)
            reviewed_index=index_review['plan']
            assert reviewed_index['schemaVersion']==5
            assert reviewed_index['index']==dict(name='uq_note',columns=['note'],sourceUnique=True)
            index_projections={target:entry['index'] for target,entry in reviewed_index['destinations'].items()}
            assert index_projections['pg']['action']=='DOWNGRADE_UNIQUE' and not index_projections['pg']['unique']
            if args.target_count==2:
                assert index_projections['pg-copy']['action']=='CREATE' and index_projections['pg-copy']['unique']
            index_receipt=json.loads(cli('apply-mysql-ddl','--binlog',index_generation,index_review['sha256'],
                                         str(uuid.uuid4())).stdout)['receipt']
            for target in targets:
                schema,table=destination(target)
                projection=index_projections[target['id']]
                assert pg("SELECT i.indisunique,pg_get_indexdef(i.indexrelid,1,true) "
                          "FROM pg_index i WHERE i.indexrelid=to_regclass('"+schema+"."+projection['targetName']+"')"
                          )==('t|note' if projection['unique'] else 'f|note')
            assert same_migrated_snapshots(original_snapshots,version=5)
            cli('resume-pipeline',str(index_receipt['resumeGeneration']))
            compose('up','-d','runner')
            mysql("UPDATE sales.orders SET note='indexed' WHERE id=2")
            eventually(lambda:target_rows('SELECT note FROM {schema}.{table} WHERE id=2')==every('indexed')
                       and same_cut(), 'native index change did not continue CDC')
            passed('Approved UNIQUE addition applies each PostgreSQL index policy and restarts with the original snapshots')

            decimal='ALTER TABLE orders ADD COLUMN exact_amount DECIMAL(65, 30) NULL'
            mysql(decimal,'sales')
            eventually(lambda:journal_state()[2]=='DDL_PLAN_REQUIRED','DECIMAL DDL did not stop capture')
            decimal_generation=journal_state()[1]
            decimal_review=json.loads(cli('plan-mysql-ddl','--binlog',decimal_generation).stdout)
            decimal_plan=decimal_review['plan']
            assert decimal_plan['schemaVersion']==6 and decimal_plan['column']=='exact_amount'
            assert decimal_plan['mysqlType']=='decimal(65,30)'
            decimal_receipt=json.loads(cli('apply-mysql-ddl','--binlog',decimal_generation,decimal_review['sha256'],
                                           str(uuid.uuid4())).stdout)['receipt']
            for target in targets:
                schema,table=destination(target)
                assert pg("SELECT numeric_precision,numeric_scale,is_nullable FROM information_schema.columns "
                          "WHERE table_schema='"+schema+"' AND table_name='"+table+"' AND column_name='exact_amount'")=='65|30|YES'
            assert target_rows('SELECT exact_amount IS NULL FROM {schema}.{table} WHERE id=1')==every('t')
            assert same_migrated_snapshots(original_snapshots,version=6)
            cli('resume-pipeline',str(decimal_receipt['resumeGeneration']))
            compose('up','-d','runner')
            exact='-12345678901234567890123456789012345.123456789012345678901234567890'
            mysql(f'UPDATE sales.orders SET exact_amount={exact} WHERE id=2')
            eventually(lambda:target_rows('SELECT exact_amount FROM {schema}.{table} WHERE id=2')==every(exact)
                       and same_cut(), 'DECIMAL addition did not preserve the exact native value')
            passed('Reviewed DECIMAL addition preserves precision, scale, existing nulls and exact CDC on the original snapshots')

            mysql('ALTER TABLE orders ADD COLUMN exact_count BIGINT UNSIGNED NULL','sales')
            eventually(lambda:journal_state()[2]=='DDL_PLAN_REQUIRED','unsigned DDL did not stop capture')
            unsigned_generation=journal_state()[1]
            unsigned_review=json.loads(cli('plan-mysql-ddl','--binlog',unsigned_generation).stdout)
            unsigned_plan=unsigned_review['plan']
            assert unsigned_plan['schemaVersion']==7 and unsigned_plan['column']=='exact_count'
            assert unsigned_plan['mysqlType']=='bigint unsigned'
            unsigned_receipt=json.loads(cli('apply-mysql-ddl','--binlog',unsigned_generation,unsigned_review['sha256'],
                                            str(uuid.uuid4())).stdout)['receipt']
            for target in targets:
                schema,table=destination(target)
                assert pg("SELECT numeric_precision,numeric_scale,is_nullable FROM information_schema.columns "
                          "WHERE table_schema='"+schema+"' AND table_name='"+table+"' AND column_name='exact_count'")=='20|0|YES'
            assert target_rows('SELECT exact_count IS NULL FROM {schema}.{table} WHERE id=1')==every('t')
            assert same_migrated_snapshots(original_snapshots,version=7)
            cli('resume-pipeline',str(unsigned_receipt['resumeGeneration']))
            compose('up','-d','runner')
            maximum='18446744073709551615'
            mysql(f'UPDATE sales.orders SET exact_count={maximum} WHERE id=2')
            eventually(lambda:target_rows('SELECT exact_count FROM {schema}.{table} WHERE id=2')==every(maximum)
                       and same_cut(), 'unsigned addition did not preserve the exact maximum')
            passed('Approved BIGINT UNSIGNED uses exact NUMERIC(20,0) and delivers the UINT64 maximum')

            mysql('ALTER TABLE orders RENAME KEY uq_note TO uq_remarks','sales')
            eventually(lambda:journal_state()[2]=='DDL_PLAN_REQUIRED','RENAME KEY did not stop capture')
            rename_generation=journal_state()[1]
            rename=json.loads(cli('plan-mysql-ddl','--binlog',rename_generation).stdout)
            assert rename['plan']['index']['renameTo']=='uq_remarks'

            def projection_oid(target, key):
                schema,table=destination(target)
                name=rename['plan']['destinations'][target['id']][key]['targetName']
                return pg(f"SELECT to_regclass('{schema}.{name}')::oid")

            original_oids=tuple(projection_oid(target,'index') for target in targets)
            assert all(original_oids)
            renamed=json.loads(cli('apply-mysql-ddl','--binlog',rename_generation,rename['sha256'],str(uuid.uuid4())).stdout)
            assert renamed['state']=='APPLIED'
            assert tuple(projection_oid(target,'renamedIndex') for target in targets)==original_oids
            assert all(not projection_oid(target,'index') for target in targets)
            assert same_migrated_snapshots(original_snapshots,version=8)
            cli('resume-pipeline',str(renamed['receipt']['resumeGeneration']))
            compose('up','-d','runner')
            mysql("UPDATE sales.orders SET note='retained index' WHERE id=2")
            eventually(lambda:target_rows('SELECT note FROM {schema}.{table} WHERE id=2')==every('retained index')
                       and same_cut(),'CDC stopped after approved index rename')
            passed('Approved RENAME KEY preserves both native index OIDs and resumes incremental data')

            stale='ALTER TABLE orders ADD COLUMN late_score BIGINT'
            (fixture/'late.sql').write_bytes(stale.encode('utf-8'))
            mysql(stale,'sales')
            eventually(lambda:journal_state()[2]=='DDL_PLAN_REQUIRED','final DDL did not stop capture')
            held=journal_state()
            mysql("UPDATE sales.orders SET score=31 WHERE id=1")
            failed('plan-mysql-ddl','MYSQL_DDL_SOURCE_HEAD_CHANGED','/fixture/late.sql',held[1])
            assert journal_state()==held and column('late_score')==every('0')
            assert target_rows('SELECT score FROM {schema}.{table} WHERE id=1')==every('9')
            passed('Additional upstream transactions prevent a stale catalog from authorizing the next DDL')
            report['status']='PASS'
        finally:
            if report['status']!='PASS':
                logs=compose('logs','--no-color','--tail','100',check=False)
                (output/'runtime-redacted.log').write_text((logs.stdout+logs.stderr).replace(password,'[REDACTED]'))
            clean=compose('down','-v','--remove-orphans',check=False)
            report['cleanupExitCode']=clean.returncode
            label='label=com.docker.compose.project='+project
            report['remaining']={resource:len(subprocess.check_output(['docker',*command,'--filter',label],text=True).splitlines())
                                 for resource,command in {'containers':['ps','-aq'],'volumes':['volume','ls','-q'],
                                                          'networks':['network','ls','-q']}.items()}
            (output/'manifest.json').write_text(json.dumps(report,indent=2)+'\n')
            if report['status']=='PASS' and (clean.returncode or any(report['remaining'].values())):
                raise AssertionError('Fixture cleanup failed')


if __name__ == '__main__':
    main()
