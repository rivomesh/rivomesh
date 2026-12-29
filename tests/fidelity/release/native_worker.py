"""Same-product C3 on real, disposable log capture fixtures."""
import json
import os
from pathlib import Path
import subprocess
import tempfile

from vendor import here, sha, wait
from snapshot_cuts import exercise
from task_live import worker


def verify(jar, driver, password, settings, source, dest, table, receipt, write, old=None):
    product, route, database, schema, name, url, user = source
    target, mirror, meta, jdbc = dest
    if not __debug__ or target == url or not driver.is_file():
        raise ValueError("require assertions, independent target and JDBC driver")
    if old:
        assert sha(jar) != sha(old)
        print('previous',sha(old))
    env = os.environ | dict(FD_DB_PASSWORD=password, JAVA_TOOL_OPTIONS=' '.join(
        f'-Drivomesh.{k}={v}' for k,v in settings.items()))
    print(product, route, sha(jar), driver.name, sha(driver))
    auth = dict(username=user, password='${FD_DB_PASSWORD}')
    with tempfile.TemporaryDirectory() as tmp:
        home = Path(tmp)
        config = dict(formatVersion=1, pipelineId='native', nodeId='test', databases=[schema],
            sourceTables={schema:[name]}, source=dict(type=product, captureRouteId=route,
                clusterId='probe' if product == 'DM' else 'fixture', topology='SINGLE', database=database, jdbc=dict(url=url), **auth),
            targets=[dict(product=product, id='dst', url=target, metadataSchema=meta,
                          mappings={schema:mirror}, **auth)],
            journal=dict(mode='LOCAL', path=str(home/'local')), leaseMillis=5000,
            heartbeatMillis=300, pollIntervalMillis=150, retryDelayMillis=300)
        if product == 'GBASE_8S':
            config['source']['expectedVersion'] = '8.8'
        task = home/'task.json'
        task.write_text(json.dumps(config))
        subprocess.run(['javac','-proc:none','-d',home,here/'FixtureSql.java'],check=True)
        def read(query):
            return subprocess.check_output(['java','-cp',tmp+os.pathsep+str(driver),'FixtureSql',
                target,user,jdbc],input=query,text=True,timeout=30,
                env=os.environ | dict(FD_DB_PASSWORD=password)).strip()
        exercise(jar, task, env=env, cwd=home, driver=driver)
        receipts = iter((1,3,4) if product == 'GBASE_8S' else (4,6,7))
        for artifact, action, expected in [
            (jar, "INSERT INTO {t} VALUES(2,'live')", '1:base\n2:live'),
            (old or jar, "UPDATE {t} SET note='changed' WHERE id=1; DELETE FROM {t} WHERE id=2", '1:changed'),
            (jar, "INSERT INTO {t} VALUES(3,'next')", '1:changed\n3:next')]:
            write(action.format(t=name))
            with worker(artifact,home,env,config,driver=driver) as proc:
                def ready():
                    if proc.poll() is not None:
                        raise RuntimeError('Worker exited')
                    return read(f"SELECT id||':'||note FROM {table} ORDER BY id") == expected
                wait(ready,75)
                seq=read(f"SELECT stream_seq FROM {receipt} WHERE subscription_id='dst'")
                assert int(seq) == next(receipts), seq
                print('PASS',route,expected.replace('\n',','),'receipt',seq,flush=True)


def gbase(jar,driver,port,password,anchor,cli,old):
    restart,commit=map(int,anchor.split())
    assert 0 < restart < commit
    opts=dict(server='gbase01',epoch='fixture',restart=restart,commit=commit)
    settings={'gbase8s.fixture.'+k:v for k,v in opts.items()}
    url=f'jdbc:gbasedbt-sqli://127.0.0.1:{port}/fixture:GBASEDBTSERVER=gbase01;DB_LOCALE=zh_CN.utf8;CLIENT_LOCALE=zh_CN.utf8;DELIMIDENT=Y'
    cli('dbaccess - - 2>&1','create database fddest with log;\n')
    def write(action):
        result=cli('dbaccess fixture - 2>&1',action+';\n')
        if 'error' in result.lower():
            raise ValueError(result[:350])
    verify(jar,driver,password,settings,('GBASE_8S','GBASE8S_CDC_V66','fixture','gbasedbt','events',url,'gbasedbt'),
        (url.replace('/fixture:', '/fddest:'),'fddest','fddest','com.gbasedbt.jdbc.Driver'),
        'events','rm_sink_job',write,old)


def dm(jar,old,port,anchor,commit,query):
    from sink_live import service
    database,first=anchor.split()
    password='Sync@Test123'
    driver=here.parents[2]/'deploy/development/drivers/DmJdbcDriver18-8.1.3.140.jar'
    settings={'dm.probe.firstArchive':first,'dm.probe.baselineCommit':commit}
    with service('DM',password,dm_ram=True) as (login,image):
        print(image)
        def write(action):
            # The frozen snapshot already has key 1, with its update and deletion in the archive.
            if action.startswith('INSERT') and "(2," in action:
                action="INSERT INTO RM_LOG_PROBE VALUES(1,'base'); "+action
            result=query(action.replace('; ',';\nCOMMIT;\n')+';\nCOMMIT;\nALTER SYSTEM SWITCH LOGFILE;\nEXIT;\n')
            if '错误' in result.stdout or 'error' in result.stdout.lower():
                raise RuntimeError('DM fixture mutation failed')
        verify(jar,driver,password,settings,
            ('DM','DM_LOGMNR_V1',database,'SYSDBA','RM_LOG_PROBE',f'jdbc:dm://127.0.0.1:{port}','SYSDBA'),
            (login[0],'MIRROR','RECEIPTS',login[2]),'MIRROR.RM_LOG_PROBE','RECEIPTS."rm_sink_job"',write,old)
