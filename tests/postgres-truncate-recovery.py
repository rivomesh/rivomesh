#!/usr/bin/env python3
"""Test reviewed PostgreSQL TRUNCATE at its original native transaction boundary."""
import argparse
from hashlib import file_digest
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--artifact', type=Path, required=True)
parser.add_argument('--output', type=Path, required=True)
parser.add_argument('--source-image', default='postgres:17.12')
parser.add_argument('--multi', action='store_true', help='Include two keyed tables in one TRUNCATE frame')
parser.add_argument('--cascade', action='store_true', help='Exercise a source cascade and target foreign keys')
parser.add_argument('--restart-identity', action='store_true', help='Project a source identity reset to plain target columns')
parser.add_argument('--managed', action='store_true', help='Review, approve and resume through the Controller API')
parser.add_argument('--browser', type=Path, help='Use the specified Chrome executable for managed approval')
args = parser.parse_args()
if args.cascade and not args.multi:
    parser.error('--cascade requires --multi')
if args.browser and (not args.managed or not os.access(args.browser,os.X_OK)):
    parser.error('--browser requires --managed and an executable Chrome path')
artifact = args.artifact.resolve(strict=True)
output = args.output.resolve()
output.mkdir(parents=True, exist_ok=True)
project = 'rivomesh-reviewed-truncate-' + secrets.token_hex(5)
password = secrets.token_urlsafe(30)
environment = dict(os.environ, RM_FIXTURE_PG_PASSWORD=password, COMPOSE_DISABLE_ENV_FILE='1')
admin, viewer = secrets.token_urlsafe(30), secrets.token_urlsafe(30)
environment.update(RM_FIXTURE_PG_ADMIN=admin, RM_FIXTURE_PG_VIEWER=viewer)

with artifact.open('rb') as package:
    report = dict(status='FAIL', artifactSha256=file_digest(package, 'sha256').hexdigest(),
                  sourceImage=args.source_image, targetImage='postgres:17.12', managed=args.managed, multi=args.multi, cascade=args.cascade, restartIdentity=args.restart_identity, checks=[])


def passed(check):
    report['checks'].append(check)
    print('PASS ' + check, flush=True)


def eventually(predicate, label):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except subprocess.CalledProcessError:
            pass
        time.sleep(0.5)
    raise AssertionError(label)


with tempfile.TemporaryDirectory(prefix='postgres-truncate-', dir=output) as temp:
    folder = Path(temp)
    postgres = dict(environment=dict(POSTGRES_DB='fixture', POSTGRES_PASSWORD='${RM_FIXTURE_PG_PASSWORD}'),
                    healthcheck=dict(test=['CMD','pg_isready','-h','127.0.0.1','-U','postgres','-d','fixture'],
                                     interval='2s', timeout='3s', retries=45))
    runner = dict(image='eclipse-temurin:21-jre-jammy', entrypoint=['java','-Xmx192m','-jar','/app.jar'],
                  environment=dict(RM_FIXTURE_PG_PASSWORD='${RM_FIXTURE_PG_PASSWORD}'),
                  volumes=[str(artifact)+':/app.jar:ro', str(folder/'pipeline.json')+':/pipeline.json:ro'],
                  command=['run','/pipeline.json'])
    if args.managed:
        runner['ports'] = ['127.0.0.1::8080']
        runner['volumes'].append(str(folder)+':/fixture')
        runner['command'] = ['serve','/fixture/platform.json']
        runner['environment'].update(RM_FIXTURE_PG_ADMIN='${RM_FIXTURE_PG_ADMIN}',
                                     RM_FIXTURE_PG_VIEWER='${RM_FIXTURE_PG_VIEWER}')
        (folder/'tasks').mkdir()
        (folder/'platform.json').write_text(json.dumps(dict(bind='0.0.0.0',port=8080,
            authToken='${RM_FIXTURE_PG_ADMIN}',users=[dict(id='viewer',role='VIEWER',token='${RM_FIXTURE_PG_VIEWER}')],
            sessions=dict(secureCookie=False),
            tasksDirectory='/fixture/tasks',dataDirectory='/fixture/platform',autoStart=True,pollMillis=200,workerHeapMiB=192)))
    manifest = {'services': {'source': dict(postgres, image=args.source_image, command=['postgres','-c','wal_level=logical']),
                              'target': dict(postgres, image='postgres:17.12'), 'runner': runner}}
    (folder/'compose.json').write_text(json.dumps(manifest))
    destination = 'jdbc:postgresql://target:5432/fixture?connectTimeout=3&socketTimeout=10'
    source = 'jdbc:postgresql://source:5432/fixture?connectTimeout=3&socketTimeout=10'
    account = dict(username='postgres', password='${RM_FIXTURE_PG_PASSWORD}')
    pipeline = dict(formatVersion=1,pipelineId='pg_truncate',nodeId='fixture',databases=['sales'],
                    source=dict(type='POSTGRESQL',clusterId='original-pg',topology='SINGLE',database='fixture',**account,
                                postgresql=dict(url=source,publication='fixture_capture',slotPrefix='fixture')),
                    targets=[dict(id=target,product='POSTGRESQL',url=destination,**account,
                                  mappings=dict(sales=schema),metadataSchema=metadata,postgresExistingForeignKeys=args.cascade)
                             for target,schema,metadata in [('pg','copy_sales','copy_meta'),
                                                            ('pg-peer','copy_peer','peer_meta')]],
                    journal=dict(mode='EXTERNAL',product='POSTGRESQL',url=destination,namespace='receipt_log',**account),
                    chunkSize=32,leaseMillis=5000,heartbeatMillis=300,pollIntervalMillis=100,retryDelayMillis=200)
    (folder/'pipeline.json').write_text(json.dumps(pipeline))
    if args.managed:
        (folder/'tasks/pg_truncate.yml').write_text(json.dumps(pipeline))

    def compose(*commands, check=True):
        return subprocess.run(['docker','compose','-p',project,'-f',str(folder/'compose.json'),*map(str,commands)],
                              env=environment,check=check,capture_output=True,text=True)

    def sql(service, statement):
        return compose('exec','-T',service,'psql','-XqAt','-v','ON_ERROR_STOP=1','-U','postgres','-d','fixture','-c',
                       statement).stdout.strip()

    def cli(action, *arguments, check=True):
        return compose('run','--rm','--no-deps','-T','runner',action,'/pipeline.json',*arguments,check=check)

    http = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def address():
        port=compose('port','runner','8080').stdout.strip().rsplit(':',1)[1]
        return 'http://127.0.0.1:'+port

    def api(path='', body=None, token=admin, request_id=None):
        headers={'Authorization':'Bearer '+token,'Content-Type':'application/json',
                 'X-Request-ID':request_id or str(uuid.uuid4())}
        request=urllib.request.Request(address()+'/api/tasks/pg_truncate'+path,
                data=None if body is None else json.dumps(body).encode(),headers=headers)
        with http.open(request,timeout=20) as response:
            return json.load(response)

    def operation_result(request_id):
        return next((op for op in api()['operations'] if op['id']==request_id and op['status']!='PENDING'),None)

    def resume(action,generation,subscription=None):
        if not args.managed:
            return cli('resume-pipeline',generation) if action=='RESUME' else cli('resume',subscription,generation)
        body=dict(action=action,expectedRevision=api()['revision'],errorCount=int(generation))
        if subscription is not None:
            body['subscriptionId']=subscription
        request_id=str(uuid.uuid4())
        api('/actions',body,request_id=request_id)
        result=eventually(lambda:operation_result(request_id),'managed resume did not finish')
        assert result['status']=='SUCCEEDED',result

    def job():
        return sql('target',"SELECT concat_ws('|',run_state,error_generation,coalesce(error_code,''),"
                   "captured,next_seq) FROM receipt_log.rm3_job").split('|')

    def target_rows(schema='copy_sales'):
        items = sql('target',f"SELECT id||':'||label FROM {schema}.items ORDER BY id")
        audit = sql('target',f"SELECT id||':'||label FROM {schema}.audit_items ORDER BY id")
        return (items,audit)+((
            sql('target',f"SELECT id||':'||label FROM {schema}.notes ORDER BY id"),
        ) if args.multi else ())

    def mirrored(expected):
        return target_rows()==target_rows('copy_peer')==expected

    def snapshots():
        return tuple(sql('target',f'SELECT table_id,snapshot_id,schema_version FROM {schema}.rm3_sink_table ORDER BY table_id')
                     for schema in ('copy_meta','peer_meta'))

    def receipt():
        return sql('target','SELECT stream_seq,transaction_id,transaction_hash FROM copy_meta.rm3_sink_job')

    try:
        compose('up','-d','--wait','--wait-timeout','110','source','target')
        identity=' GENERATED BY DEFAULT AS IDENTITY (START WITH 9)' if args.restart_identity else ''
        sql('source',f"""CREATE SCHEMA sales;
            CREATE TABLE sales.items(id bigint{identity} primary key,label text);
            CREATE TABLE sales.audit_items(id bigint primary key,label text);
            ALTER TABLE sales.items REPLICA IDENTITY FULL;
            ALTER TABLE sales.audit_items REPLICA IDENTITY FULL;
            CREATE PUBLICATION fixture_capture FOR TABLE sales.items,sales.audit_items;
            INSERT INTO sales.items VALUES(1,'old item');
            INSERT INTO sales.audit_items VALUES(1,'initial');""")
        if args.multi:
            fk=' REFERENCES sales.items(id)' if args.cascade else ''
            sql('source',f"""CREATE TABLE sales.notes(id bigint primary key{fk},label text);
                ALTER TABLE sales.notes REPLICA IDENTITY FULL;
                ALTER PUBLICATION fixture_capture ADD TABLE sales.notes;
                INSERT INTO sales.notes VALUES(1,'old note');""")
        old_note = ('1:old note',) if args.multi else ()
        note_id = 9 if args.cascade else 7
        new_note = (f'{note_id}:replacement note',) if args.multi else ()
        compose('up','-d','runner')
        eventually(lambda:mirrored(('1:old item','1:initial')+old_note),'initial copy did not finish')
        if args.cascade:
            for schema in ('copy_sales','copy_peer'):
                sql('target',f'ALTER TABLE {schema}.notes ADD CONSTRAINT notes_parent_fk '
                             f'FOREIGN KEY(id) REFERENCES {schema}.items(id)')
        if args.managed:
            query="SELECT epoch||':'||owner FROM receipt_log.rm3_job WHERE run_state='RUNNING'"
            owner=eventually(lambda:sql('target',query),'the capture owner did not start')
            candidate=api()
            request_id=str(uuid.uuid4())
            api('/postgres-truncate/approve',dict(expectedRevision=candidate['revision'],
                    failureGeneration=int(job()[1]),approvedSha256='0'*64),request_id=request_id)
            result=eventually(lambda:operation_result(request_id),'the mismatched approval did not finish')
            assert result['status']=='FAILED' and result['code']=='POSTGRESQL_TRUNCATE_CUT_CHANGED',result
            assert sql('target',query)==owner and api()['desired']=='RUNNING'
            passed('A mismatched approval keeps a healthy capture worker on its existing owner and epoch')
        sql('source',"UPDATE sales.audit_items SET label='predecessor' WHERE id=1")
        original_rows=('1:old item','1:predecessor')+old_note
        eventually(lambda:mirrored(original_rows),'original checkpoint was not reached')
        eventually(lambda:sql('target',"""SELECT bool_and(r.acknowledged=j.next_seq-1) FROM receipt_log.rm3_subscription r
                     JOIN receipt_log.rm3_job j USING(pipeline_id)""")=='t','original acknowledgment was not durable')
        original_job,original_snapshots,original_receipt=job(),snapshots(),receipt()
        slot=sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")
        extra_table=', ONLY sales.notes' if args.multi and not args.cascade else ''
        extra_row=f"INSERT INTO sales.notes VALUES({note_id},'replacement note');" if args.multi else ''
        action='CASCADE' if args.cascade else 'RESTRICT'
        identity_action='RESTART' if args.restart_identity else 'CONTINUE'
        insert_item="INSERT INTO sales.items(label) VALUES('replacement');" if args.restart_identity else                     "INSERT INTO sales.items VALUES(9,'replacement');"
        if args.restart_identity:
            assert sql('source',"SELECT nextval(pg_get_serial_sequence('sales.items','id'))")=='9'
        sql('source',f"""BEGIN;
            INSERT INTO sales.audit_items VALUES(2,'before truncate');
            TRUNCATE ONLY sales.items{extra_table} {identity_action} IDENTITY {action};
            {insert_item}
            {extra_row}
            INSERT INTO sales.audit_items VALUES(3,'after truncate');
            COMMIT;""")
        paused=eventually(lambda: job() if job()[2]=='POSTGRESQL_TRUNCATE_REQUIRES_PLAN' else None,
                          'original truncate did not pause capture')
        assert paused[3:]==original_job[3:] and receipt()==original_receipt
        assert mirrored(original_rows)
        passed('Original WAL transaction pauses as a whole at the durable predecessor')

        generation=paused[1]
        if args.cascade:
            sql('target', 'CREATE TABLE copy_sales.outside(id bigint primary key REFERENCES copy_sales.items(id));'
                          'INSERT INTO copy_sales.outside VALUES (1)')
            refused=cli('plan-postgres-truncate',generation,check=False)
            assert refused.returncode and 'REPAIR_DEPENDENCY_PLAN_REQUIRED' in refused.stderr, refused.stderr
            assert sql('target','SELECT id FROM copy_sales.outside')=='1' and mirrored(original_rows)
            sql('target','DROP TABLE copy_sales.outside')
            passed('Review refuses a foreign key crossing the approved target table boundary')
        plan=json.loads(cli('plan-postgres-truncate',generation).stdout)
        source_tables=('items','notes') if args.multi else ('items',)
        assert plan['plan']['event']['cascade']==args.cascade
        assert plan['plan']['event']['restartIdentity']==args.restart_identity
        assert plan['plan']['event']['relations']==[dict(recordedNamespace='sales',recordedRelation=table,
            relationOid=int(sql('source',f"SELECT 'sales.{table}'::regclass::oid"))) for table in source_tables]
        cuts=plan['plan']['relationCuts'] if args.multi else [plan['plan']]
        if args.multi:
            assert [cut['relationOid'] for cut in cuts]==[relation['relationOid'] for relation in plan['plan']['event']['relations']]
            assert len({cut['snapshotId'] for cut in cuts})==2
            passed('The review binds both original relation OIDs, snapshots and target cuts in WAL order')
        if args.cascade:
            sql('target','ALTER TABLE copy_sales.notes DROP CONSTRAINT notes_parent_fk; '
                         'ALTER TABLE copy_sales.notes ADD CONSTRAINT notes_parent_fk FOREIGN KEY(id) REFERENCES copy_sales.items(id)')
            refused=cli('approve-postgres-truncate',generation,plan['sha256'],str(uuid.uuid4()),check=False)
            assert refused.returncode and 'POSTGRESQL_TRUNCATE_APPROVAL_CHANGED' in refused.stderr
            revised=json.loads(cli('plan-postgres-truncate',generation).stdout)
            assert revised['sha256']!=plan['sha256']
            plan=revised
            passed('Recreating an otherwise identical target foreign key requires a new approval')
        for cut in cuts:
            assert all(cut['snapshotId'] in snapshots for snapshots in original_snapshots)
            assert set(cut['destinations'])=={'pg','pg-peer'}
        operation=str(uuid.uuid4())
        refused=cli('approve-postgres-truncate',generation,'0'*64,operation,check=False)
        assert refused.returncode and 'POSTGRESQL_TRUNCATE_APPROVAL_CHANGED' in refused.stderr
        if args.managed:
            review=api('/capture-recovery')
            assert review['postgresTruncateReviewAvailable'] and review['errorGeneration']==int(generation)
            scope=dict(expectedRevision=api()['revision'],failureGeneration=int(generation))
            assert api('/postgres-truncate/review',scope)==plan
            approval=dict(scope,approvedSha256=plan['sha256'])
            for endpoint,data in (('review',scope),('approve',approval)):
                try:
                    api('/postgres-truncate/'+endpoint,data,token=viewer)
                except urllib.error.HTTPError as error:
                    assert error.code==403
                else:
                    raise AssertionError('Viewer can '+endpoint+' a transaction')
            if args.browser:
                script=Path(__file__).resolve().with_name('ui')/'browser-native-ddl.mjs'
                browser=subprocess.run(['node',str(script),str(args.browser.resolve())],input=json.dumps(
                    dict(address=address(),token=admin,taskId='pg_truncate',profile='POSTGRESQL',multi=args.multi)),
                    capture_output=True,text=True,timeout=240)
                if browser.returncode:
                    (output/'chrome-redacted.log').write_text(browser.stderr.replace(admin,'[REDACTED]'))
                    raise AssertionError('Chrome PostgreSQL approval failed, see redacted log')
                report['browser']=observed=json.loads(browser.stdout)
                assert observed['status']=='PASS' and len(observed['checks'])==2
                operation=observed['operationId']
                for check in observed['checks']:
                    passed(check)
            else:
                api('/postgres-truncate/approve',approval,request_id=operation)
            recorded=eventually(lambda:operation_result(operation),'managed approval did not finish')
            assert recorded['status']=='SUCCEEDED' and recorded['code']=='POSTGRESQL_TRUNCATE_APPROVED',recorded
            assert api()['desired']=='PAUSED'
            api('/postgres-truncate/approve',approval,request_id=operation)
            assert operation_result(operation)==recorded
            approved=recorded['result']
            passed('Managed administration blocks Viewer access and records one idempotent approval while keeping the task paused')
        else:
            approved=json.loads(cli('approve-postgres-truncate',generation,plan['sha256'],operation).stdout)
        assert approved['state']=='APPROVED'
        duplicate=json.loads(cli('approve-postgres-truncate',generation,plan['sha256'],operation).stdout)
        assert duplicate['state']=='REPLAYED' and duplicate['approval']==approved['approval']
        assert job()[3:]==original_job[3:] and receipt()==original_receipt
        passed('A generation-bound approval can be replayed while it leaves capture and sink cuts unchanged')

        sql('target','ALTER TABLE copy_sales.audit_items ADD CHECK (id<3)')
        resume('RESUME',approved['approval']['resumeGeneration'])
        compose('up','-d','runner')
        paused_target=eventually(lambda:sql('target',"SELECT error_generation FROM receipt_log.rm3_subscription "
                                     "WHERE run_state='PAUSED' AND subscription_id='pg'"),'target SQL error did not pause')
        assert target_rows()==original_rows and receipt()==original_receipt
        expected=('9:replacement','1:predecessor\n2:before truncate\n3:after truncate')+new_note
        eventually(lambda:target_rows('copy_peer')==expected,'the peer subscription did not apply the complete transaction')
        passed('An error after truncate rolls back the whole target transaction while the PostgreSQL peer completes it')
        sql('target','ALTER TABLE copy_sales.audit_items DROP CONSTRAINT audit_items_id_check')
        resume('RESUME_TARGET',paused_target,'pg')
        eventually(lambda:mirrored(expected),'approved original transaction did not fully replay')
        assert receipt()!=original_receipt and snapshots()==original_snapshots
        assert sql('source',"SELECT slot_name FROM pg_replication_slots WHERE plugin='pgoutput' AND NOT temporary")==slot
        compose('kill','-s','SIGKILL','runner')
        sql('source',"UPDATE sales.items SET label='after restart' WHERE id=9")
        compose('up','-d','runner')
        eventually(lambda:mirrored(('9:after restart',expected[1])+new_note),'restart lost original replication cut')
        assert snapshots()==original_snapshots
        passed('Exact original WAL and the same logical slot preserve mixed DML, snapshots and restart continuation')
        if args.restart_identity:
            assert sql('source','SELECT id FROM sales.items')=='9'
            for schema in ('copy_sales','copy_peer'):
                assert not sql('target',f"SELECT pg_get_serial_sequence('{schema}.items','id')")
            passed('Source RESTART IDENTITY resets the actual sequence and both plain target columns receive its explicit value')

        sql('target','CREATE SEQUENCE copy_sales.fixture_owned_sequence OWNED BY copy_sales.items.id')
        sql('source','TRUNCATE ONLY sales.items RESTART IDENTITY CASCADE')
        unsupported=eventually(lambda:job() if job()[2]=='POSTGRESQL_TRUNCATE_REQUIRES_PLAN' else None,
                               'RESTART IDENTITY should preserve a reviewable barrier')
        refused=cli('plan-postgres-truncate',unsupported[1],check=False)
        assert refused.returncode and 'POSTGRESQL_TRUNCATE_TARGET_OWNED_SEQUENCE_REQUIRES_PLAN' in refused.stderr
        assert mirrored(('9:after restart',expected[1])+new_note)
        passed('An owned target sequence blocks RESTART IDENTITY replay and preserves all target tables')
        report['status']='PASS'
    finally:
        if report['status']!='PASS':
            logs=compose('logs','--no-color','--tail','80',check=False)
            (output/'runtime-redacted.log').write_text((logs.stdout+logs.stderr).replace(password,'[REDACTED]')
                .replace(admin,'[REDACTED]').replace(viewer,'[REDACTED]'))
        cleanup=compose('down','-v','--remove-orphans',check=False)
        report['cleanupExitCode']=cleanup.returncode
        label='label=com.docker.compose.project='+project
        report['remaining']={name:len(subprocess.check_output(['docker',*command,'--filter',label],text=True).splitlines())
                             for name,command in {'containers':['ps','-aq'],'volumes':['volume','ls','-q'],
                                                  'networks':['network','ls','-q']}.items()}
        (output/'manifest.json').write_text(json.dumps(report,indent=2)+'\n')
        if report['status']=='PASS' and (cleanup.returncode or any(report['remaining'].values())):
            raise AssertionError('Fixture cleanup failed')
