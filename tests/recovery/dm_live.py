"""Exercise packaged DM LogMiner replication on the disposable archive probe."""
from release import T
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


SCOPE='DM8 8.1.4.80 single owner retained archives ID and NOTE to PostgreSQL 17.12'
MARKERS=['PASS DM archive baseline and insert excluding rollback',
         'PASS DM offline update and delete recovery',
         'PASS DM changed baseline rejected','PASS DM missing prefix rejected']


def run(jar,port,anchor,commit,query,cid,out):
    database,first=anchor.split()
    driver=T.parents[2]/'deploy/development/drivers/DmJdbcDriver18-8.1.3.140.jar'
    digest=sha(jar)
    env=os.environ|dict(POSTGRES_PASSWORD=secrets.token_hex(20),USERPASS='Sync@Test123')
    def opts(start=first,end=commit):
        return env|dict(JAVA_TOOL_OPTIONS=f'-Drivomesh.dm.probe.firstArchive={start} -Drivomesh.dm.probe.baselineCommit={end}')
    with tempfile.TemporaryDirectory() as tmp,instance('postgres:17.12',5432,options=('-e','POSTGRES_PASSWORD'),env=env) as (pg,pp):
        home=Path(tmp)
        log=home/'log'
        def target(stmt):
            return docker('exec','-i','-e','PGPASSWORD',pg,'psql','-h','127.0.0.1','-XqAt','-v','ON_ERROR_STOP=1',
                          '-U','postgres',data=stmt+';',env=env|dict(PGPASSWORD=env['POSTGRES_PASSWORD']))
        wait(lambda:target('SHOW server_version').split()[0]=='17.12')

        def source(stmt):
            query(stmt+';\nCOMMIT;\nALTER SYSTEM SWITCH LOGFILE;\nEXIT;\n')
        config=dict(formatVersion=1,pipelineId='dmtest',nodeId='test',databases=['SYSDBA'],sourceTables={'SYSDBA':['RM_LOG_PROBE']},
            source=dict(type='DM',captureRouteId='DM_LOGMNR_V1',clusterId='probe',topology='SINGLE',database=database,
                        username='SYSDBA',password='${USERPASS}',jdbc=dict(url=f'jdbc:dm://127.0.0.1:{port}')),
            targets=[dict(product='POSTGRESQL',id='pg',username='postgres',password='${POSTGRES_PASSWORD}',
                          url=f'jdbc:postgresql://127.0.0.1:{pp}/postgres',metadataSchema='receipts',mappings={'SYSDBA':'mirror'})],
            journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
        observed=[]
        def passed():
            observed.append(MARKERS[len(observed)])
            print(observed[-1],flush=True)
        def rows():
            return target('SELECT "ID","NOTE" FROM mirror."RM_LOG_PROBE" ORDER BY "ID"')
        def expect(p,value):
            def check():
                errors=[s for s in log.read_text().splitlines() if s.startswith('RIVOMESH_FAILURE_CONTEXT') and 'JOURNAL_BUSY' not in s]
                if p.poll() is not None or errors:
                    raise RuntimeError(str(errors)[:460])
                return rows()==value
            wait(check,55)

        with worker(jar,home,opts(),config,driver=driver) as proc:
            expect(proc,'')
            source("INSERT INTO RM_LOG_PROBE VALUES(2,'base');\nCOMMIT;\nINSERT INTO RM_LOG_PROBE VALUES(3,'live')")
            expect(proc,'2|base\n3|live')
        passed()
        source("UPDATE RM_LOG_PROBE SET NOTE='discard' WHERE ID=2;\nROLLBACK;\nUPDATE RM_LOG_PROBE SET NOTE='changed' WHERE ID=2;\nCOMMIT;\nDELETE FROM RM_LOG_PROBE WHERE ID=3")
        with worker(jar,home,opts(),config,driver=driver) as proc:
            expect(proc,'2|changed')
        passed()
        with isolated_fault(home),worker(jar,home,opts(end=commit+1),config,driver=driver):
            wait(lambda:'DM_LOGMNR_BOUNDARY' in log.read_text(),40)
            if rows()!='2|changed':
                raise ValueError('target advanced across changed baseline')
        passed()
        config['journal']['path']=str(home/'invalid')
        config['pipelineId']='dm_invalid'
        config['targets'][0].update(mappings={'SYSDBA':'invalid'},metadataSchema='invalid_meta')
        with worker(jar,home,opts(start=int(first)+1),config,driver=driver):
            wait(lambda:'DM_LOGMNR_BOUNDARY' in log.read_text(),40)
            if target("SELECT to_regclass('invalid.\"RM_LOG_PROBE\"')") or rows()!='2|changed':
                raise ValueError('accepted invalid anchor')
        passed()
        if sha(jar)!=digest:
            raise ValueError('changed artifact')
        case=log_task_report.evidence(sys.modules[__name__],docker('inspect',cid,'--format','{{.Image}}'),observed,driver)
        with out.open('x') as stream:
            json.dump(dict(formatVersion=3,releaseQualified=False,artifactSha256=digest,cases=[case]),stream,indent=2)
