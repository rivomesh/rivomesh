"""Recover an isolated graph publication, independently checking both vertices and ranked edges."""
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
        'io.github.rivomesh.nebula.GraphPeer',port,str(action)],text=True,timeout=25)

def rows():
    return json.loads(peer('read'))

a=['a','Ada',30]
b=['b','Bob',42]
loop=['a','a',-1,'loop']
edges=[loop,['a','b',0,'parallel'],['a','b',1,'knows']]
initial=[[a,b],edges]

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
        wait(lambda:rows()==initial,40)
        print("PASS native VID, parallel edges at ranks 0 and 1 and self-loop at -1")
        peer(1)
        wait(lambda:rows()==[[a,['b','new',22]],edges],40)
    peer(2)
    with worker(jar,home,env,config) as proc:
        wait(lambda:rows()==[[a],[loop]],40)
        print("PASS offline dependent deletion and preserved self-loop")
        peer(3)
        wait(lambda:rows()==initial,40)
    print("PASS NebulaGraph restart and complete native graph readback")
