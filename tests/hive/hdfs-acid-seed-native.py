#!/usr/bin/env python3
"""Verify a bounded Hive ACID logical export and HDFS snapshot with a private native fixture."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET


IMAGE = 'apache/hive:4.0.1'
LABEL = 'io.rivomesh.fixture=hive-acid-seed'
PATH = '/rivomesh/seed'
ROOT = 'hdfs://127.0.0.1:9000' + PATH
SNAPSHOT = PATH + '/.snapshot/approved'
CUT = {'generation':'fixture-generation', 'snapshot':'fixture-original-snapshot', 'sequence':7, 'sourcePosition':'fixture:7'}
PROJECTION = "CONCAT(CAST(id AS STRING),'|',CAST(balance AS STRING),'|',COALESCE(note,'<NULL>'))"
EXPECTED = ['1|18446744073709551615.42|changed', '3|-9.75|<NULL>']
SETUP = '''CREATE DATABASE seed_model;
CREATE TABLE seed_model.accounts(id BIGINT,balance DECIMAL(22,2),note STRING)
CLUSTERED BY(id) INTO 1 BUCKETS STORED AS ORC
TBLPROPERTIES('transactional'='true','transactional_properties'='default');
INSERT INTO seed_model.accounts VALUES (1,1.00,'old'),(2,99.01,'deleted'),(3,-9.75,NULL);
UPDATE seed_model.accounts SET balance=18446744073709551615.42,note='changed' WHERE id=1;
DELETE FROM seed_model.accounts WHERE id=2;
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--java', required=True, type=Path, help='Temurin 21 java with javac and jar in the same directory')
    parser.add_argument('--hive-jdbc', required=True, type=Path, help='Apache Hive JDBC 4.0.1 standalone jar')
    args = parser.parse_args()
    name = 'rivo-hive-seed-' + secrets.token_hex(5)
    args.output.mkdir(parents=True,exist_ok=True)
    report = {'status':'FAIL','scope':'NATIVE_HIVE_LOGICAL_EXPORT_HDFS_SNAPSHOT_SYNTHETIC_SOURCE_CUT','checks':[]}

    def run(*command, data=None, timeout=40, expected_error=None):
        result = subprocess.run(command,input=data,capture_output=True,timeout=timeout)
        if expected_error is not None:
            assert result.returncode != 0 and expected_error.lower() in result.stderr.decode(errors='replace').lower(), result.stderr.decode(errors='replace')
        elif result.returncode != 0:
            raise RuntimeError(result.stderr.decode(errors='replace')[-5000:])
        return result.stdout

    def shell(*command, **options):
        return run('docker','exec','-i',name,*command,**options)

    def hdfs(*command, **options):
        return shell('env','HADOOP_CONF_DIR=/fixture-run/hadoop-config','HADOOP_HEAPSIZE_MAX=224',
                     'HADOOP_OPTS=-XX:ActiveProcessorCount=2','/opt/hadoop/bin/hdfs',*command,**options)

    def sql(statement, seconds=110):
        return shell('env','HADOOP_HEAPSIZE_MAX=192','HADOOP_CLIENT_OPTS=-Xmx192m -XX:ActiveProcessorCount=2',
                     '/opt/hive/bin/beeline','--silent=true','--showHeader=false','--outputformat=tsv2',
                     '-u','jdbc:hive2://127.0.0.1:10000/default;auth=noSasl','-n','fixture','-e',statement,
                     timeout=seconds).decode().splitlines()

    def ready():
        until = time.monotonic()+125
        while time.monotonic()<until:
            running = run('docker','inspect','--format','{{.State.Running}}',name).decode().strip()
            if running!='true': raise RuntimeError('Private Hive/HDFS fixture stopped during startup')
            try:
                shell('test','-f','/fixture-run/ready')
                if sql('SELECT 1;',seconds=15)==['1']: return
            except (RuntimeError,subprocess.TimeoutExpired):
                time.sleep(2)
        raise RuntimeError('HiveServer2 did not become ready')

    def install_hook():
        java = args.java.resolve(strict=True)
        hive_jdbc = args.hive_jdbc.resolve(strict=True)
        with tempfile.TemporaryDirectory(prefix='rivo-hive-hook-') as folder:
            temp = Path(folder)
            classes = temp/'classes'
            classes.mkdir()
            exe = temp/'hive-exec-4.0.1.jar'
            jar = temp/'rivomesh-acid-seed-fixture.jar'
            run('docker','cp',name+':/opt/hive/lib/hive-exec-4.0.1.jar',exe)
            source = Path(__file__).with_name('AcidSeedExportWitness.java').resolve()
            run(java.with_name('javac'),'--release','8','-cp',os.pathsep.join((str(exe),str(hive_jdbc))),'-d',classes,source)
            run(java.with_name('jar'),'cf',jar,'-C',classes,'.')
            run('docker','cp',jar,name+':/fixture-run/rivomesh-acid-seed-fixture.jar')
            shell('touch','/fixture-run/hook-ready')

    def pass_check(message):
        report['checks'].append(message)
        print('PASS '+message,flush=True)

    def properties(data):
        return dict(line.split('=',1) for line in data.decode().splitlines() if '=' in line)

    def observed_exports():
        path_list = shell('bash','-ec',"printf '%s\\n' /fixture-run/observed-*.txt").decode().splitlines()
        return [properties(shell('cat',path)) for path in path_list]

    def file_proof(path):
        listing = hdfs('dfs','-ls',path).decode().splitlines()
        files = sorted(line.split()[-1] for line in listing if line.startswith('-') and not line.split()[-1].rsplit('/',1)[-1].startswith(('_','.')))
        assert files and len(files)<=8, listing
        digests = {}
        for file in files:
            content = hdfs('dfs','-cat',file)
            assert content.startswith(b'ORC'), 'Expected binary ORC content on HDFS'
            digests[file.rsplit('/',1)[-1]] = hashlib.sha256(content).hexdigest()
        return digests

    def snapshot_identity():
        # HDFS 3.3.6 does not expose the monotonic native snapshot ID in its documented client listing.
        # A checked NameNode checkpoint gives this test independent, administrative evidence.
        hdfs('dfsadmin','-safemode','enter')
        try:
            hdfs('dfsadmin','-saveNamespace')
            images = shell('bash','-ec',"printf '%s\\n' /fixture-run/namenode/current/fsimage_*").decode().splitlines()
            image = sorted(path for path in images if re.search(r'/fsimage_\d+$',path))[-1]
        finally:
            hdfs('dfsadmin','-safemode','leave')
        shell('rm','-f','/fixture-run/image.xml')
        hdfs('oiv','-p','XML','-i',image,'-o','/fixture-run/image.xml')
        xml = ET.fromstring(shell('cat','/fixture-run/image.xml'))
        candidates = [node for node in xml.findall('.//SnapshotSection/snapshot') if node.findtext('root/name')=='approved']
        assert len(candidates)==1, ET.tostring(xml.find('.//SnapshotSection'),encoding='unicode')
        native = candidates[0]
        identity = properties(shell('cat','/fixture-run/namenode/current/VERSION'))
        assert native.findtext('id') is not None and identity.get('clusterID') and identity.get('blockpoolID')
        return {'snapshotId':int(native.findtext('id')),'rootInode':int(native.findtext('root/id')),
                'clusterId':identity['clusterID'],'blockPoolId':identity['blockpoolID']}

    def block_ids(path):
        listing = hdfs('fsck',path,'-files','-blocks').decode()
        blocks = sorted(set(re.findall(r'BP-[^\s:]+:blk_-?\d+_\d+',listing)))
        assert blocks and 'Status: HEALTHY' in listing, listing
        return blocks

    owned = False
    try:
        fixtures = Path(__file__).resolve().parent
        run('docker','run','-d','--pull=never','--name',name,'--label',LABEL,'--memory=3g','--cpus=2','--pids-limit=512',
            '--user','root','--entrypoint','/bin/bash','--network','none','--workdir','/fixture-run',
            '-v',str(fixtures/'hdfs-acid-seed-fixture.sh')+':/fixture/start.sh:ro',IMAGE,'/fixture/start.sh')
        owned = True
        actual = run('docker','inspect','--format','{{index .Config.Labels "io.rivomesh.fixture"}} {{.HostConfig.Memory}} {{.Config.Image}}',name).decode().strip()
        assert actual == 'hive-acid-seed 3221225472 '+IMAGE, actual
        owned = True
        install_hook()
        ready()
        report['hadoop'] = hdfs('version').decode().splitlines()[0]
        report['imageId'] = run('docker','inspect','--format','{{.Image}}',name).decode().strip()
        report['hiveImage'] = IMAGE
        sql(SETUP)
        assert sql('SELECT '+PROJECTION+' FROM seed_model.accounts ORDER BY id;')==EXPECTED
        export = f"INSERT OVERWRITE DIRECTORY '{ROOT}/rows' STORED AS ORC SELECT id,balance,note FROM seed_model.accounts;"
        sql(export)
        exports = observed_exports()
        assert len(exports)==1, exports
        witness = exports[0]
        assert int(witness['tableId'])>0 and int(witness['highWatermark'])==3
        assert witness['location'].endswith('/seed_model.db/accounts') and 'seed_model.accounts:3:' in witness['validWriteIds']
        assert re.fullmatch(r'[0-9a-f-]{36}',witness['hms']) and witness['validTxns']
        files = file_proof(PATH+'/rows')
        seal = json.dumps({'sourceCut':CUT,'exportQuery':witness,'files':files},sort_keys=True).encode()
        shell('bash','-ec','cat > /fixture-run/seed-proof.json',data=seal)
        hdfs('dfs','-put','/fixture-run/seed-proof.json',PATH+'/seed-proof.json')
        hdfs('dfsadmin','-allowSnapshot',PATH)
        hdfs('dfs','-createSnapshot',PATH,'approved')
        native = snapshot_identity()
        assert hdfs('dfs','-cat',SNAPSHOT+'/seed-proof.json')==seal
        assert file_proof(SNAPSHOT+'/rows')==files
        native_blocks = block_ids(SNAPSHOT+'/rows')
        pass_check('The actual HS2 logical ORC export applies updates/deletes and records its ACID write IDs, HMS identity and original fixture cut')

        sql(f"CREATE EXTERNAL TABLE seed_model.frozen(id BIGINT,balance DECIMAL(22,2),note STRING) STORED AS ORC "
            f"LOCATION 'hdfs://127.0.0.1:9000{SNAPSHOT}/rows';")
        assert sql('SELECT '+PROJECTION+' FROM seed_model.frozen ORDER BY id;')==EXPECTED
        hdfs('dfs','-rm',SNAPSHOT+'/seed-proof.json',expected_error='read-only snapshot')
        sql("UPDATE seed_model.accounts SET balance=0.01 WHERE id=1; INSERT INTO seed_model.accounts VALUES (4,2.00,'later');")
        hdfs('dfs','-mv',PATH+'/rows',PATH+'/parked-rows')
        assert not hdfs('dfs','-test','-e',PATH+'/rows',expected_error='')
        assert sql('SELECT '+PROJECTION+' FROM seed_model.frozen ORDER BY id;')==EXPECTED
        pass_check('Hive reads typed rows from the native read-only HDFS snapshot while live data and export staging files change')

        run('docker','restart','-t','15',name,timeout=35)
        ready()
        assert sql('SELECT '+PROJECTION+' FROM seed_model.frozen ORDER BY id;')==EXPECTED
        assert snapshot_identity()==native and hdfs('dfs','-cat',SNAPSHOT+'/seed-proof.json')==seal
        assert file_proof(SNAPSHOT+'/rows')==files
        pass_check('HiveServer2 and HDFS restart preserve the original snapshot identity, committed typed rows and seed manifest')

        hdfs('dfs','-mv',PATH+'/parked-rows',PATH+'/rows')
        hdfs('dfs','-deleteSnapshot',PATH,'approved')
        hdfs('dfs','-createSnapshot',PATH,'approved')
        replacement = snapshot_identity()
        assert replacement == dict(native,snapshotId=native['snapshotId']+1)
        assert file_proof(SNAPSHOT+'/rows')==files and hdfs('dfs','-cat',SNAPSHOT+'/seed-proof.json')==seal
        assert block_ids(SNAPSHOT+'/rows')==native_blocks
        pass_check('A same-name snapshot with identical data, HDFS blocks and manifest has a different native snapshot ID')
        report.update(status='PASS', sourceCut=CUT, hmsWitness=witness, originalSnapshot=native,
                      replacementSnapshot=replacement, files=files, liveBlocksPreserved=len(native_blocks),
                      manifestSha256=hashlib.sha256(seal).hexdigest(), verifiedRows=len(EXPECTED))
    except Exception as failure:
        report['failure']=str(failure)
        if owned:
            logs = subprocess.run(['docker','logs','--tail','80',name],capture_output=True,timeout=12)
            (args.output/'failed-bootstrap.log').write_bytes(logs.stdout+logs.stderr)
            for component in ('hs2','namenode','datanode'):
                log = subprocess.run(['docker','exec',name,'tail','-100',f'/fixture-run/log/{component}.log'],capture_output=True,timeout=12)
                (args.output/(component+'.log')).write_bytes(log.stdout+log.stderr)
        raise
    finally:
        if owned:
            result = subprocess.run(['docker','rm','-f','-v',name],capture_output=True,timeout=40)
            checked = subprocess.run(['docker','inspect',name],capture_output=True,timeout=12)
            report['fixtureRemoved']=result.returncode==0 and checked.returncode!=0
            if not report['fixtureRemoved']: report['status']='FAIL'
        (args.output/'manifest.json').write_text(json.dumps(report,indent=2)+'\n')


if __name__=='__main__':
    main()
