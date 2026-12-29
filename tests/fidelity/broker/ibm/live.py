"""Opt-in only. Requires the local IBM client SDK and an accepted developer license."""
import contextlib,os,secrets,subprocess,sys,time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[3]/'fixtures/workspace'))
from nosql import instance,docker
if os.environ.get('ACCEPT_IBM_DEVELOPER_LICENSE')!='yes':
    raise SystemExit('IBM developer license acceptance required')
with contextlib.ExitStack() as stack:
    env=os.environ|dict(MQ_APP_PASSWORD=secrets.token_hex(24),MQ_ADMIN_PASSWORD=secrets.token_hex(24))
    nodes=[]
    for i,name in enumerate(('FDSOURCE','FDTARGET')):
        nodes.append(stack.enter_context(instance('icr.io/ibm-messaging/mq:9.4.5.1-r1',1414,env=env,
            options=('--platform','linux/amd64','--memory=1g','--hostname',f'pair-{i}','-e','LICENSE=accept',
                     '-e',f'MQ_QMGR_NAME={name}','-e','MQ_APP_PASSWORD','-e','MQ_ADMIN_PASSWORD'))))
    for (cid,_),name in zip(nodes,('FDSOURCE','FDTARGET')):
        for _ in range(90):
            try:
                if 'STATUS(RUNNING)' in docker('exec','-i',cid,'runmqsc',name,data='DISPLAY LSSTATUS(*) STATUS\n'):
                    break
            except subprocess.CalledProcessError:pass
            time.sleep(1)
        else:raise RuntimeError('IBM MQ listener')
    subprocess.run(['java','-ea','-cp',sys.argv[1],'IbmPair',nodes[0][1],nodes[1][1]],env=env,check=True,timeout=70)
