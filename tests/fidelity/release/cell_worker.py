"""Independent SDK Get checks across both C3 cuts, on isolated HBase only."""
import json
import os
import re
import subprocess
import sys
import threading
from pathlib import Path
from snapshot_cuts import exercise
from matrix import digest

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'recovery'))
from task_live import worker


def verify(jar,root,cid,url):
    if not re.fullmatch('[0-9a-f]{64}',cid):
        raise ValueError('disposable container required')
    print('candidate',digest(jar),'plugin',digest(root/'wal.jar'),flush=True)
    print(subprocess.check_output(['docker','inspect','-f','{{.Image}}',cid],text=True).strip())
    with subprocess.Popen(['docker','exec','-i','-e','HBASE_CLASSPATH=/tmp',cid,'/hbase/bin/hbase','CellWorker'],
                          stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True) as probe:
        def stage():
            for line in probe.stdout:
                if line.startswith('PASS '):
                    print(line,end='',flush=True)
                if line.startswith('STAGE '):
                    return line.split()[1:]
            raise AssertionError('cell probe failed')

        def proceed():
            probe.stdin.write('Y')
            probe.stdin.flush()

        timer=threading.Timer(540,probe.kill)
        timer.daemon=True
        timer.start()
        try:
            for route,name in [('APPEND_FEED','appendcells'),('WAL_REPLICATION','walcells')]:
                table,source,target=stage()
                if table!=name or not all(re.fullmatch('[0-9a-f]{32}',region) for region in [source,target]):
                    raise AssertionError('unexpected table or region')
                home=root/name
                home.mkdir()
                launcher=home/'writer'
                launcher.write_text('#!/bin/sh\nexec docker exec -i '+cid+' /hbase/bin/hbase '
                    'io.github.rivomesh.hbase.replication.NativeCellWriter '
                    +name+' mirror:'+name+' '+source+' '+target+' 2>>"'+str(home/'client.log')+'"\n')
                launcher.chmod(0o700)
                env=os.environ|dict(JAVA_TOOL_OPTIONS='-Drivomesh.hbase.cellWriter='+str(launcher))
                config=dict(formatVersion=1,pipelineId='hbtest',nodeId='test',databases=['default'],
                    sourceTables={'default':[name]},
                    source=dict(type='HBASE',clusterId='test',topology='SINGLE',jdbc=dict(url=url),captureRouteId=route),
                    targets=[dict(product='HBASE',id='dest',url=url,syncMode='SNAPSHOT_AND_INCREMENTAL',
                                  mappings={'default':'mirror'})],
                    journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,heartbeatMillis=300,
                    pollIntervalMillis=250,retryDelayMillis=300)
                task=home/'task.json'
                task.write_text(json.dumps(config))
                print(route,flush=True)
                try:
                    exercise(jar,task,cwd=home,env=env,timeout=120)
                    with worker(jar,home,env,config):
                        proceed()
                        if stage()!=['verified']:
                            raise AssertionError('missing verification')
                    proceed()
                except BaseException:
                    for file in [home/'client.log',home/'task.log',home/'log']:
                        if file.exists():
                            print(file.name,file.read_text()[-1400:])
                    raise
            if probe.wait(timeout=20):
                raise AssertionError('probe failed')
        finally:
            timer.cancel()
            if probe.poll() is None:
                probe.kill()
