"""Packaged GBase 8s v66 task using the isolated fixture's retained commit anchor."""
import sys
import log_task_report
import json
import os
from pathlib import Path
import secrets
import tempfile

from release import sha
from sink_live import docker, instance
from task_live import worker, wait, isolated_fault

SCOPE='GBase 8s single owner syscdcv1 with frozen baseline to PostgreSQL 17.12'
MARKERS=['PASS GBase task snapshot and committed inserts excluding rollback',
         'PASS GBase task offline update and delete recovery',
         'PASS GBase changed epoch rejected','PASS GBase invalid commit anchor rejected']


def run(jar,driver,port,password,anchor,cli,cid,out):
    restart,commit=map(int,anchor.split())
    if not 0<restart<commit:
        raise ValueError('invalid fixture anchor')
    digest=sha(jar)
    env=os.environ|dict(POSTGRES_PASSWORD=secrets.token_hex(20),USERPASS=password)
    def opts(epoch='fixture',end=commit):
        values=dict(server='gbase01',epoch=epoch,restart=restart,commit=end)
        return env|dict(JAVA_TOOL_OPTIONS=' '.join(f'-Drivomesh.gbase8s.fixture.{k}={v}' for k,v in values.items()))
    with tempfile.TemporaryDirectory() as tmp,instance('postgres:17.12',5432,options=('-e','POSTGRES_PASSWORD'),env=env) as (pg,pp):
        home=Path(tmp)
        log=home/'log'
        def target(stmt):
            return docker('exec','-i','-e','PGPASSWORD',pg,'psql','-h','127.0.0.1','-XqAt','-v','ON_ERROR_STOP=1',
                          '-U','postgres',data=stmt+';',env=env|dict(PGPASSWORD=env['POSTGRES_PASSWORD']))
        wait(lambda:target('SHOW server_version').split()[0]=='17.12')
        def source(stmt):
            result=cli('dbaccess fixture - 2>&1',stmt+';\n')
            if 'Error' in result or 'error' in result:
                raise ValueError(result[:340])
        url=f'jdbc:gbasedbt-sqli://127.0.0.1:{port}/fixture:GBASEDBTSERVER=gbase01;DB_LOCALE=zh_CN.utf8;CLIENT_LOCALE=zh_CN.utf8;DELIMIDENT=Y'
        config=dict(formatVersion=1,pipelineId='gbase',nodeId='test',databases=['gbasedbt'],sourceTables={'gbasedbt':['events']},
            source=dict(type='GBASE_8S',captureRouteId='GBASE8S_CDC_V66',clusterId='fixture',topology='SINGLE',database='fixture',
                        username='gbasedbt',password='${USERPASS}',expectedVersion='8.8',jdbc=dict(url=url)),
            targets=[dict(product='POSTGRESQL',id='pg',username='postgres',password='${POSTGRES_PASSWORD}',
                          url=f'jdbc:postgresql://127.0.0.1:{pp}/postgres',metadataSchema='receipts',mappings={'gbasedbt':'mirror'})],
            journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
        observed=[]
        def passed():
            observed.append(MARKERS[len(observed)])
            print(observed[-1],flush=True)
        def rows():
            return target('SELECT id,note FROM mirror.events ORDER BY id')
        def expect(p,value):
            def check():
                errors=[s for s in log.read_text().splitlines() if s.startswith('RIVOMESH_FAILURE_CONTEXT') and 'JOURNAL_BUSY' not in s]
                if p.poll() is not None or errors:
                    raise RuntimeError(str(errors)[:460])
                return rows()==value
            wait(check,55)
        with worker(jar,home,opts(),config,driver=driver) as proc:
            expect(proc,'')
            source("BEGIN WORK; INSERT INTO events VALUES(101,'rollback'); ROLLBACK WORK; INSERT INTO events VALUES(1,'base'); INSERT INTO events VALUES(2,'live')")
            expect(proc,'1|base\n2|live')
        passed()
        source("UPDATE events SET note='changed' WHERE id=1; DELETE FROM events WHERE id=2")
        with worker(jar,home,opts(),config,driver=driver) as proc:
            # Advance the idle CDC tail. This later commit must follow the offline changes.
            wait(lambda:'1|changed' in rows().splitlines(),55)
            source("INSERT INTO events VALUES(3,'next')")
            source("UPDATE events SET note='next' WHERE id=3")
            expect(proc,'1|changed\n3|next')
        passed()
        with isolated_fault(home),worker(jar,home,opts(epoch='other'),config,driver=driver):
            wait(lambda:'GBASE8S_CDC_BOUNDARY' in log.read_text(),40)
            if rows()!='1|changed\n3|next':
                raise ValueError('target advanced across changed epoch')
        passed()
        config['journal']['path']=str(home/'invalid')
        config['pipelineId']='gbase_invalid'
        config['targets'][0].update(mappings={'gbasedbt':'invalid'},metadataSchema='invalid_meta')
        with worker(jar,home,opts(end=commit+1),config,driver=driver):
            wait(lambda:'PIPELINE_DIAGNOSTIC SOURCE_CONNECT GBASE8S_FRAME_OR_GAP' in log.read_text(),40)
            if target("SELECT to_regclass('invalid.events')") or rows()!='1|changed\n3|next':
                raise ValueError('accepted invalid anchor')
        passed()
        if sha(jar)!=digest:
            raise ValueError('changed artifact')
        case=log_task_report.evidence(sys.modules[__name__],docker('inspect',cid,'--format','{{.Image}}'),observed,driver)
        with out.open('x') as stream:
            json.dump(dict(formatVersion=3,releaseQualified=False,artifactSha256=digest,cases=[case]),stream,indent=2)
