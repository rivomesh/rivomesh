#!/usr/bin/env python3
"""Exercise a configured private MySQL 8.4/Hive 4.0.1/HDFS 3.4.2 seed fixture through a real Worker restart."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact', required=True, type=Path)
    parser.add_argument('--java', required=True, type=Path)
    parser.add_argument('--task', required=True, type=Path, help='fresh fixture task with the approved snapshot')
    parser.add_argument('--truststore', required=True, type=Path, help='JKS that trusts the private NameNode')
    parser.add_argument('--mysql-container', required=True)
    parser.add_argument('--hive-container', required=True)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    jdk, artifact, task = (p.resolve(strict=True) for p in (args.java, args.artifact, args.task))
    truststore = args.truststore.resolve(strict=True)
    args.output.mkdir(parents=True, exist_ok=True)
    if list(args.output.iterdir()):
        raise RuntimeError('Pass an empty output directory')
    if not os.environ.get('HIVE_NATIVE_MYSQL_FIXTURE_PASSWORD'):
        raise RuntimeError('Set the disposable MySQL fixture password in HIVE_NATIVE_MYSQL_FIXTURE_PASSWORD')
    options = [str(jdk), '-XX:ActiveProcessorCount=2', '-Xmx512m',
               '-Djavax.net.ssl.trustStore='+str(truststore),
               '-Djavax.net.ssl.trustStorePassword='+os.environ.get('HIVE_NATIVE_TRUSTSTORE_PASSWORD','fixture-only')]

    def run(*command, timeout=120, env=None):
        return subprocess.run(command, check=True, text=True, capture_output=True, timeout=timeout, env=env).stdout

    def container(name, product):
        label = run('docker','inspect','--format','{{index .Config.Labels "io.rivomesh.fixture"}}',name).strip()
        if label != 'hive-detached-worker'+('-source' if product=='mysql' else ''):
            raise RuntimeError('A matching disposable fixture label is required')

    def port(name, internal):
        address = run('docker','port',name,str(internal)+'/tcp').strip()
        if not address.startswith('127.0.0.1:') or '\n' in address:
            raise RuntimeError('Fixture must expose exactly one loopback endpoint per service')
        return address

    def mysql(statement):
        env = {**os.environ,'MYSQL_PWD':os.environ['HIVE_NATIVE_MYSQL_FIXTURE_PASSWORD']}
        return run('docker','exec','-e','MYSQL_PWD',args.mysql_container,'mysql','--protocol=tcp',
                   '-h127.0.0.1','-uroot','--batch','-N','-e',statement,env=env)

    def hive(statement):
        return run('docker','exec',args.hive_container,'env','HADOOP_CLIENT_OPTS=-Xmx192m -XX:ActiveProcessorCount=2',
                   '/opt/hive/bin/beeline','--silent=true','--showHeader=false','--outputformat=tsv2',
                   '-u','jdbc:hive2://127.0.0.1:10000/default;auth=noSasl','-n','fixture','-e',statement)

    def collect(probe, sequence, expected, worker):
        deadline = time.monotonic() + 180
        failure = None
        while worker.poll() is None and time.monotonic() < deadline:
            try:
                return json.loads(run(*probe,str(task),str(sequence),*expected,timeout=30))
            except (subprocess.CalledProcessError,subprocess.TimeoutExpired) as error:
                failure = error
                time.sleep(2)
        raise RuntimeError(f'Worker failed to produce verified sequence {sequence}') from failure

    container(args.mysql_container,'mysql')
    container(args.hive_container,'hive')
    worker = None
    with tempfile.TemporaryDirectory(prefix='rivo-hive-worker-evidence-') as classes:
        source = Path(__file__).with_name('HiveWorkerSeedEvidence.java').resolve(strict=True)
        run(str(jdk.with_name('javac')),'-cp',str(artifact),'-d',classes,str(source))
        probe = [*options,'-cp',os.pathsep.join((classes,str(artifact))),'io.github.rivomesh.cdc.HiveWorkerSeedEvidence']
        run(*probe,str(task),'verify-fixture',port(args.mysql_container,3306),
            port(args.hive_container,10000),port(args.hive_container,9871))
        assert mysql('SELECT VERSION(), @@gtid_mode').strip() == '8.4.13\tON'
        try:
            with (args.output/'first-worker.log').open('w') as first:
                worker = subprocess.Popen([*options,'-jar',str(artifact),'run',str(task)],stdout=first,stderr=first)
            base = collect(probe,0,['1|18446744073709551615.42|changed','3|-9.75|null'],worker)
            assert base['acknowledged'] == 0 and base['snapshotSourcePositionHash'] == base['currentSourcePositionHash']
            mysql("UPDATE source_live.orders SET id=2,note='updated' WHERE id=1")
            changed = collect(probe,1,['2|18446744073709551615.42|updated','3|-9.75|null'],worker)
            assert changed['acknowledged'] == 1 and changed['currentSourcePositionHash'] != base['currentSourcePositionHash']
            worker.kill()
            if worker.wait(timeout=20) != -9:
                raise RuntimeError('Worker did not exit after SIGKILL')
            worker = None
            assert hive("DROP TABLE seed_model.frozen_live; SELECT COUNT(*) FROM seed_model.accounts").strip() == '2'
            run('docker','exec',args.hive_container,'env','HADOOP_CONF_DIR=/fixture-run/hadoop-config',
                'HADOOP_HEAPSIZE_MAX=192','HADOOP_OPTS=-XX:ActiveProcessorCount=2',
                '/opt/hadoop/bin/hdfs','dfs','-deleteSnapshot','/rivomesh/seed','approved')
            mysql("START TRANSACTION; DELETE FROM source_live.orders WHERE id=3; INSERT INTO source_live.orders VALUES (4,10.99,'after restart'); COMMIT")
            with (args.output/'restarted-worker.log').open('w') as restarted:
                worker = subprocess.Popen([*options,'-jar',str(artifact),'run',str(task)],stdout=restarted,stderr=restarted)
            final = collect(probe,2,['2|18446744073709551615.42|updated','4|10.99|after restart'],worker)
            assert final['acknowledged'] == 2 and final['currentSourcePositionHash'] != changed['currentSourcePositionHash']
            for point in (changed,final):
                for key in ('generation','snapshotId','nativeSnapshotId','nativeSealHash','snapshotSourcePositionHash'):
                    assert point[key] == base[key], key
            with artifact.open('rb') as package:
                artifact_digest = hashlib.file_digest(package,'sha256').hexdigest()
            report = {'status':'PASS','artifactSha256':artifact_digest,
                      'scope':'MYSQL_8_4_13_HIVE_4_0_1_HADOOP_3_4_2_TLS_DETACHED_WORKER',
                      'seedWithdrawnAfterPublication':True,'before':base,'committed':changed,'restarted':final}
            (args.output/'manifest.json').write_text(json.dumps(report,indent=2)+'\n')
            print('PASS native cut, publication, Worker SIGKILL and source sequence 2 with HDFS seed withdrawn')
        finally:
            if worker is not None and worker.poll() is None:
                worker.kill()
                worker.wait(timeout=20)


if __name__ == '__main__':
    main()
