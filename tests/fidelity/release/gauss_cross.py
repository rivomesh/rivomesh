"""Use distinct disposable instances, preserving the fixture's PG compatibility mode."""
from vendor import here,service,instance,wait,docker,os,sys,secrets,cases,tempfile,subprocess,sha,Path
jar=Path(sys.argv[1])
prev=Path(sys.argv[2]) if len(sys.argv)>2 else jar
if len(sys.argv)>2 and sha(prev)==sha(jar):
    raise ValueError('distinct artifacts required for rollback')
password='Grid@8'+secrets.token_hex(10)
with tempfile.TemporaryDirectory() as tmp:
    subprocess.run(['javac','-proc:none','-cp',jar,'-d',tmp,here/'VendorRows.java',here/'GaussCross.java',
                    here.parent/'sql/SqlMatrix.java',here.parent/'sql/Pairs.java'],check=True)
    with service('GAUSSDB',password,gauss_mode='PG') as (login,image),instance('postgres:17.12',5432,
        options=('-e','POSTGRES_USER','-e','POSTGRES_PASSWORD'),
        env=os.environ|dict(POSTGRES_USER=login[1],POSTGRES_PASSWORD=password)) as (cid,port):
        wait(lambda:docker('exec',cid,'pg_isready','-U',login[1]).endswith('accepting connections'))
        print(sha(jar),image,docker('inspect','-f','{{.Image}}',cid),flush=True)
        for phase,artifact in zip(('init','update','delete','verify'),(prev,jar,prev,jar)):
            print(phase,sha(artifact),flush=True)
            subprocess.run(['java','-ea','-cp',tmp+os.pathsep+str(artifact),'GaussCross',*login,
                        f'jdbc:postgresql://127.0.0.1:{port}/postgres',*cases['GAUSSDB'][2:4],phase],
                       check=True,timeout=60,env=os.environ|dict(FD_PASSWORD=password))
