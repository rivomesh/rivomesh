"""Exercise two disposable Db2 LUW databases using the packaged JCC driver."""
import argparse
import getpass
import os
import hashlib
import json
import secrets
import tempfile
import subprocess
from pathlib import Path

import vendor
import vendor_recovery


def local(port, database):
    if not 1 <= port <= 65535:
        raise ValueError('expected loopback port')
    return f'jdbc:db2://127.0.0.1:{port}/{database}'


def log_pair(current, login, password, target, launcher):
    """Incremental only. Never reuse an outbox position or claim a snapshot."""
    database = login[0].rsplit('/',1)[1]
    scope = ['lab', login[0], login[1], database, 'DB2INST1', 'EVENTS']
    key = hashlib.sha256(json.dumps(scope,separators=(',',':')).encode()).hexdigest()
    suffix = secrets.token_hex(5).upper()
    mirror, meta = 'D'+suffix, 'M'+suffix
    env = os.environ | dict(FD_DB_PASSWORD=password, OUTBOX_PASSWORD=password,
                            JAVA_TOOL_OPTIONS=f'-Drivomesh.db2.{key}.reader={launcher}')
    print('DB2_READ_LOG_V1',vendor.sha(current),'packaged JCC, same build restarts',flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        home = Path(tmp)
        subprocess.run(['javac','-proc:none','-d',home,vendor.here/'FixtureSql.java',
                        vendor.here.parents[1]/'recovery/OutboxSql.java'],check=True)
        def sql(statement, read=False):
            output = subprocess.check_output(['java','-cp',tmp+os.pathsep+str(current),
                'FixtureSql' if read else 'OutboxSql',target if read else login[0],*login[1:]],
                input=statement,env=env,text=True,timeout=180).strip()
            if not read:
                assert output.startswith('DB2 v11.5.9.0')
            return output
        sql('CREATE TABLE DB2INST1.EVENTS(ID INT NOT NULL PRIMARY KEY, NOTE INT NOT NULL) DATA CAPTURE CHANGES')
        auth = dict(username=login[1],password='${FD_DB_PASSWORD}')
        config = dict(formatVersion=1,pipelineId='db2log',nodeId='test',databases=['DB2INST1'],
            sourceTables={'DB2INST1':['EVENTS']},source=dict(type='IBM_DB2',clusterId='lab',topology='SINGLE',
            database=database,db2=dict(url=login[0]),captureRouteId='DB2_READ_LOG_V1',**auth),
            targets=[dict(product='IBM_DB2',id='dst',url=target,metadataSchema=meta,syncMode='INCREMENTAL_ONLY',
                          mappings={'DB2INST1':mirror},**auth)],
            journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=30000,heartbeatMillis=1000,
            pollIntervalMillis=1000,retryDelayMillis=500)
        receipt = f"""SELECT fingerprint||':'||generation||':'||stream_seq FROM {meta}."rm_sink_job" WHERE subscription_id='dst'"""
        identity = None
        offset = -1
        for i in range(3):
            if i==1:
                sql("BEGIN; UPDATE EVENTS SET NOTE=-20 WHERE ID=1; COMMIT")
            if i==2:
                sql("BEGIN; DELETE FROM EVENTS WHERE ID=1; INSERT INTO EVENTS VALUES(2,30); COMMIT")
            with vendor_recovery.worker(current,home,env,config) as proc:
                def expect(condition):
                    def ready():
                        if proc.poll() is not None:
                            raise RuntimeError('Db2 log Worker exited')
                        return condition()
                    vendor.wait(ready,300)
                if i==0:
                    expect(lambda:bool(sql(receipt,True)))
                    sql("BEGIN; INSERT INTO EVENTS VALUES(1,10); COMMIT; UPDATE EVENTS SET NOTE=999 WHERE ID=1; ROLLBACK")
                expected = ['1:10','1:-20','2:30'][i]
                expect(lambda:sql(f"SELECT ID||':'||NOTE FROM {mirror}.EVENTS ORDER BY ID",True)==expected)
                position=sql(receipt,True)
                ident,number=position.rsplit(':',1)
                assert ident and identity in (None,ident) and int(number)>offset
                identity,offset=ident,int(number)
                print('PASS Db2 log independent readback',expected,'receipt',offset,flush=True)
        print('PASS Db2 incremental only, offline update and delete, two LOCAL restarts')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('current', type=Path)
    p.add_argument('previous', type=Path)
    p.add_argument('--source', type=int, required=True, help='port for disposable FIXTURE')
    p.add_argument('--database', choices=['FIXTURE','FDSRC','FDDEST'], default='FIXTURE')
    p.add_argument('--destination', type=int, help='port for disposable FDDEST')
    p.add_argument('--sdk-launcher', type=Path, help='Db2 reader bound to DB2INST1.EVENTS in the source')
    p.add_argument('--disposable-db2-fixture', action='store_true', required=True)
    args = p.parse_args()
    if not __debug__ or os.environ.get('FD_CURRENT_ONLY') or os.environ.get('FD_UPDATES_ONLY'):
        p.error('require assertions and full checks')
    current, previous = args.current.resolve(strict=True), args.previous.resolve(strict=True)
    image = vendor.docker('image', 'inspect', '-f', '{{.Id}}', 'icr.io/db2_community/db2:11.5.9.0')
    pw = getpass.getpass()
    login = [local(args.source, args.database), 'db2inst1', 'com.ibm.db2.jcc.DB2Driver']
    if args.sdk_launcher:
        if not args.destination or not os.access(args.sdk_launcher, os.X_OK):
            p.error('log verification needs a destination and trusted executable reader')
        print(image,flush=True)
        log_pair(current, login, pw, local(args.destination,'FDDEST'), args.sdk_launcher.resolve())
    elif args.destination is None:
        vendor.run(current, previous, 'IBM_DB2', 'both', db2=(login, image, pw))
    else:
        vendor_recovery.run(current, previous, 'IBM_DB2',
                            db2=(login, image, pw, local(args.destination, 'FDDEST')))


if __name__ == '__main__':
    main()
