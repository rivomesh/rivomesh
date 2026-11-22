#!/usr/bin/env python3
"""Verify Controller approval and Redis business continuation from real MySQL 8.4 CDC."""
import argparse
import hashlib
import http.client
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


def eventually(check, message, timeout=100):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if result := check():
                return result
        except (urllib.error.URLError, http.client.RemoteDisconnected, subprocess.CalledProcessError):
            pass
        time.sleep(0.5)
    raise AssertionError(message)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    artifact = args.artifact.resolve(strict=True)
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    project = 'rivomesh-managed-message-skip-' + secrets.token_hex(5)
    variables = {name: secrets.token_urlsafe(24) for name in ('PASSWORD', 'ADMIN', 'VIEWER')}
    environment = dict(os.environ, **{'RM_SKIP_'+key: value for key, value in variables.items()})
    report = {'status':'FAIL', 'artifactSha256':hashlib.sha256(artifact.read_bytes()).hexdigest(), 'checks':[]}

    def passed(message):
        report['checks'].append(message)
        print('PASS '+message, flush=True)

    with tempfile.TemporaryDirectory(prefix=project) as temporary:
        folder = Path(temporary)
        (folder/'tasks').mkdir()
        services = {
            'source': {'image':'mysql:8.4', 'environment':{'MYSQL_ROOT_PASSWORD':'${RM_SKIP_PASSWORD}',
                        'MYSQL_ROOT_HOST':'%'},
                       'command':['--server-id=10','--log-bin=mysql-bin','--binlog-format=ROW',
                                  '--binlog-row-image=FULL','--gtid-mode=ON','--enforce-gtid-consistency=ON',
                                  '--binlog-transaction-compression=OFF']},
            'postgres': {'image':'postgres:17.12',
                         'environment':{'POSTGRES_PASSWORD':'${RM_SKIP_PASSWORD}','POSTGRES_DB':'fixture'}},
            'redis': {'image':'redis:7.4.2-alpine','command':['redis-server','--appendonly','yes']},
            'console': {'image':'eclipse-temurin:21-jre-jammy',
                        'entrypoint':['java','-Xmx192m','-jar','/app.jar'],
                        'ports':['127.0.0.1::8080'], 'environment':{name:'${'+name+'}' for name in environment if name.startswith('RM_SKIP_')},
                        'volumes':[str(artifact)+':/app.jar:ro',str(folder)+':/fixture'],
                        'command':['serve','/fixture/platform.json']},
        }
        (folder/'compose.json').write_text(json.dumps({'services':services}))
        (folder/'platform.json').write_text(json.dumps(dict(bind='0.0.0.0', port=8080,
            authToken='${RM_SKIP_ADMIN}', users=[dict(id='viewer',role='VIEWER',token='${RM_SKIP_VIEWER}')],
            sessions=dict(secureCookie=False),tasksDirectory='/fixture/tasks',dataDirectory='/fixture/control',
            autoStart=True,pollMillis=200,workerHeapMiB=192)))
        postgres_url = 'jdbc:postgresql://postgres:5432/fixture?connectTimeout=3'
        postgres_auth = dict(username='postgres',password='${RM_SKIP_PASSWORD}')
        pipeline = dict(formatVersion=3,pipelineId='redis_skip',nodeId='fixture',databases=['sales'],
            source=dict(type='MYSQL',clusterId='fixture-mysql',host='source',port=3306,username='root',
                        password='${RM_SKIP_PASSWORD}',serverId=28708),
            journal=dict(mode='EXTERNAL',product='POSTGRESQL',url=postgres_url,namespace='receipt_log',**postgres_auth),
            targets=[dict(id='redis',product='REDIS_STREAMS',url='redis://redis:6379',
                         metadataSchema='redis_metadata',mappings=dict(sales='redis_sales'),
                         messaging=dict(stream='redis_skip_business',maxMessageBytes=8192,
                                        gapNotice=True,retainPublicationAttempts=True)),
                     dict(id='peer',product='POSTGRESQL',url=postgres_url,metadataSchema='peer_metadata',
                          mappings=dict(sales='peer_sales'),**postgres_auth)],
            chunkSize=32,leaseMillis=7000,heartbeatMillis=1000,pollIntervalMillis=150,retryDelayMillis=200)
        (folder/'tasks'/'redis_skip.yml').write_text(json.dumps(pipeline))

        def compose(*args, check=True):
            return subprocess.run(['docker','compose','--env-file',os.devnull,'-p',project,'-f',str(folder/'compose.json'),*args],
                                  env=environment,capture_output=True,text=True,timeout=90,check=check)

        def mysql(sql):
            return compose('exec','-T','source','sh','-ec',
                           'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -h 127.0.0.1 -uroot -NB -e "$1"',
                           'fixture',sql).stdout.strip()

        def pg(sql):
            return compose('exec','-T','postgres','psql','-XAtq','-v','ON_ERROR_STOP=1',
                           '-U','postgres','-d','fixture','-c',sql).stdout.strip()

        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

        def api(path='', body=None, request_id=None, role='ADMIN'):
            headers = {'Authorization':'Bearer '+variables[role], 'Content-Type':'application/json',
                       'X-Request-ID':request_id or str(uuid.uuid4())}
            request = urllib.request.Request(url+path, headers=headers,
                data=None if body is None else json.dumps(body).encode())
            with opener.open(request,timeout=20) as response:
                return json.load(response)

        def action(name, subscription=None, generation=None, fields=None, role='ADMIN'):
            body = {'action':name, 'expectedRevision':api()['revision']}
            if subscription is not None:
                body.update(subscriptionId=subscription,errorCount=int(generation))
            elif generation is not None:
                body['errorCount']=int(generation)
            body.update(fields or {})
            request_id = str(uuid.uuid4())
            api('/actions',body,request_id,role)
            result = eventually(lambda:next((op for op in api()['operations']
                                             if op['id']==request_id and op['status']!='PENDING'),None),
                                name+' did not finish')
            assert result['status']=='SUCCEEDED',result
            return result

        def acknowledgments():
            line=pg("SELECT string_agg(subscription_id||':'||acknowledged,',' ORDER BY subscription_id) "
                    "FROM receipt_log.rm3_subscription WHERE pipeline_id='redis_skip'")
            return line

        try:
            compose('up','-d','source','postgres','redis')
            eventually(lambda:mysql('SELECT 1')=='1','MySQL not ready')
            eventually(lambda:pg('SELECT 1')=='1','PostgreSQL not ready')
            mysql("CREATE DATABASE sales; CREATE TABLE sales.items(id BIGINT NOT NULL PRIMARY KEY,payload TEXT NOT NULL);"
                  "INSERT INTO sales.items VALUES(1,'snapshot')")
            compose('up','-d','console')
            port = compose('port','console','8080').stdout.strip().rsplit(':',1)[1]
            url = 'http://127.0.0.1:'+port+'/api/tasks/redis_skip'
            eventually(lambda:api().get('revision'),'Controller did not load the task')
            eventually(lambda:pg("SELECT payload FROM peer_sales.items WHERE id=1")=='snapshot','Initial SQL snapshot')
            eventually(lambda:pg("SELECT run_state FROM receipt_log.rm3_publication_snapshot "
                                 "WHERE subscription_id='redis'")=='COMPLETE','Initial Redis snapshot')
            mysql("INSERT INTO sales.items VALUES(2,'native predecessor')")
            eventually(lambda:acknowledgments()=='peer:1,redis:1','Both targets did not commit the predecessor')
            mysql("INSERT INTO sales.items VALUES(3,REPEAT('x',16000))")
            failed = eventually(lambda:pg("SELECT error_generation FROM receipt_log.rm3_subscription "
                                          "WHERE subscription_id='redis' AND error_code='MESSAGE_TOO_LARGE'"),
                                'Actual Worker did not refuse a large message')
            eventually(lambda:acknowledgments()=='peer:2,redis:1','Peer did not continue on the original source')
            action('PAUSE')
            review = action('FAILURE_REVIEW','redis',failed)['result']
            observation = review.get('checkpointObservation')
            assert observation and observation['verdict']=='CHECKPOINT_NOT_ADVANCED' and observation['sequence']==2,review
            scope = dict(skip=dict(evidenceId=observation['evidenceId'],evidenceHash=observation['evidenceHash'],
                                   reason='Approving the oversized fixture row after reviewing the durable failure',
                                   acceptDataLoss=True))
            try:
                action('SKIP_TRANSACTION','redis',failed,scope,role='VIEWER')
            except urllib.error.HTTPError as rejected:
                assert rejected.code==403
            else:
                raise AssertionError('Viewer was allowed to skip a message transaction')
            passed('Controller verifies the real MySQL pre-send failure and refuses Viewer approval')
            accepted = action('SKIP_TRANSACTION','redis',failed,scope)
            receipt = accepted['result']['receipt']
            assert receipt['outcome']=='SKIPPED' and receipt['nativeGapNotice']['plan']['failedSequence']==2
            assert acknowledgments()=='peer:2,redis:2'
            assert pg("SELECT stream_seq FROM receipt_log.rm3_publication WHERE subscription_id='redis'")=='1'
            assert pg("SELECT count(*) FROM peer_sales.items")=='3'
            passed('Managed approval advances the selected logical subscription and preserves the original native business receipt')
            code = pg("SELECT error_generation FROM receipt_log.rm3_subscription WHERE subscription_id='redis'")
            action('RESUME_TARGET','redis',code)
            pause_generation = pg("SELECT error_generation FROM receipt_log.rm3_job")
            action('RESUME',generation=pause_generation)
            mysql("INSERT INTO sales.items VALUES(4,'after resume')")
            eventually(lambda:acknowledgments()=='peer:3,redis:3','Original Worker did not continue after skip')
            assert pg("SELECT stream_seq FROM receipt_log.rm3_publication WHERE subscription_id='redis'")=='3'
            passed('Real MySQL CDC continues from the original source and snapshots with the retained skip')
            report['status']='PASS'
        finally:
            if report['status']!='PASS':
                logs=compose('logs','--no-color','--tail','44',check=False)
                detail=logs.stdout+logs.stderr
                for secret in variables.values():
                    detail=detail.replace(secret,'[REDACTED]')
                (output/'redacted.log').write_text(detail)
            report['cleanupExitCode']=compose('down','-v','--remove-orphans',check=False).returncode
            (output/'manifest.json').write_text(json.dumps(report,indent=2)+'\n')
            assert report['cleanupExitCode']==0


if __name__=='__main__':
    main()
