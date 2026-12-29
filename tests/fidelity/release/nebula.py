"""Exercise the released tag feed into a separate graph space. Native edges are checked by NebulaPair."""
import json,os,subprocess,sys,tempfile
from pathlib import Path
from snapshot_cuts import exercise
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'recovery'))
from task_live import wait,worker

jar,classes,port=sys.argv[1:]
jar=Path(jar).resolve()
env=os.environ|dict(NEBULA_PASSWORD='nebula')
endpoint='nebula://127.0.0.1:'+port
login=dict(username='root',password='${NEBULA_PASSWORD}')

def peer(action):
    return subprocess.check_output(['java','-cp',str(jar)+os.pathsep+classes,
        'io.github.rivomesh.nebula.Peer',port,str(action)],text=True,timeout=25)

def rows():
    return {row['entity_id']:row['properties'] for row in
            (json.loads(r[0]) for r in json.loads(peer('read')))}

with tempfile.TemporaryDirectory() as tmp:
    home=Path(tmp)
    config=dict(formatVersion=1,pipelineId='feedtest',nodeId='test',databases=['lab'],sourceTables={'lab':['tag_person']},
        source=dict(type='NEBULAGRAPH',captureRouteId='APPEND_FEED',clusterId='fixture',topology='SINGLE',jdbc=dict(url=endpoint),**login),
        targets=[dict(id='target',product='NEBULAGRAPH',url=endpoint,syncMode='SNAPSHOT_AND_INCREMENTAL',mappings=dict(lab='mirror'),**login)],
        journal=dict(mode='LOCAL',path=str(home/'local')),leaseMillis=5000,heartbeatMillis=300,pollIntervalMillis=150,retryDelayMillis=300)
    path=home/'task.json'
    path.write_text(json.dumps(config))
    peer(0)
    exercise(jar,path,env=env,cwd=home)
    with worker(jar,home,env,config) as proc:
        wait(lambda:len(rows())==2,40)
        initial=rows()
        peer(1)
        wait(lambda:rows().get('["c"]')=={'n':1},40)
    peer(2)
    with worker(jar,home,env,config) as proc:
        wait(lambda:rows().get('["c"]')=={'n':2},40)
        peer(3)
        wait(lambda:rows()==initial,40)
    print("PASS NebulaGraph independent tag readback, I/U/D and offline update")
