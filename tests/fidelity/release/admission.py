"""Configuration-only check of analytical same-product Worker routing. No network calls."""
import json,subprocess,sys,tempfile
from pathlib import Path
from matrix import inventory,digest

schemes=dict(DORIS='mysql',STARROCKS='mysql',HIVE='hive2',GBASE_8A='gbase',GREENPLUM='postgresql',CLOUDBERRY='postgresql')
def run(jar):
    print('Configuration only',digest(jar),flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        home=Path(tmp)
        paths=[]
        for key,_ in inventory():
            if key.count('/')!=4:continue
            _,p,route,target,_=key.split('/')
            if p not in schemes:continue
            prefix='jdbc:'+schemes[p]+'://127.0.0.1:'
            login=dict(username='fixture',password='fixture')
            source=dict(type=p,captureRouteId=route,clusterId='sample',topology='SINGLE',database='grid',
                        jdbc=dict(url=prefix+'32001/grid'),**login)
            sink=dict(product=target,id='dst',url=prefix+'32002/grid',mappings=dict(grid='mirror'),**login)
            config=dict(formatVersion=1,pipelineId='sample',nodeId='test',databases=['grid'],sourceTables={'grid':['orders']},
                        source=source,targets=[sink],journal=dict(mode='LOCAL',path=str(home/'local')))
            file=home/key.replace('/','-')
            file.write_text(json.dumps(config))
            paths.append(file)
        subprocess.run(['javac','-proc:none','-cp',jar,'-d',home,Path(__file__).with_name('Admission.java')],check=True)
        subprocess.run(['java','-cp',str(home)+':'+str(jar),'Admission',*paths],check=True)
if __name__=='__main__':run(Path(sys.argv[1]))
