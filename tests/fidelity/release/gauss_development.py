"""FD-30 development only. Isolated JDBC stores plus synthetic tuples, never live slot evidence."""
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor
from vendor import here,service,instance,wait,docker,os,sys,secrets,cases,tempfile,subprocess,sha,Path


def run(jar, tmp, product):
    password='Grid@8'+secrets.token_hex(10)
    same=product=='GAUSSDB'
    with ExitStack() as stack:
        login,image=stack.enter_context(service('GAUSSDB',password,gauss_mode='B' if same else 'PG'))
        target=login[0]
        print(product,image,flush=True)
        if not same:
            cid,port=stack.enter_context(instance('postgres:17.12',5432,
                options=('-e','POSTGRES_USER','-e','POSTGRES_PASSWORD'),
                env=os.environ|dict(POSTGRES_USER=login[1],POSTGRES_PASSWORD=password)))
            wait(lambda:docker('exec',cid,'pg_isready','-U',login[1]).endswith('accepting connections'))
            target=f'jdbc:postgresql://127.0.0.1:{port}/postgres'
            print(product,docker('inspect','-f','{{.Image}}',cid),flush=True)
        for phase,code in [('journal',81),('commit',82),('resume',0),('verify',0)]:
            result=subprocess.run(['java','-ea','-cp',tmp+os.pathsep+str(jar),'GaussDevelopment',
                *login,product,target,*cases['GAUSSDB'][2:4],phase,Path(tmp)/product],
                timeout=90,env=os.environ|dict(FD_PASSWORD=password))
            print(product,phase,'exit',result.returncode,flush=True)
            if result.returncode!=code:
                raise RuntimeError(f'{product} {phase} exit {result.returncode}, expected {code}')


if __name__=='__main__':
    jar=Path(sys.argv[1])
    print('DEVELOPMENT ONLY | simulated slot |',sha(jar),flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run(['javac','-proc:none','-cp',jar,'-d',tmp,here/'VendorRows.java',
            here/'GaussDevelopment.java',here/'GaussFrames.java',here.parent/'sql/SqlMatrix.java',
            here.parent/'sql/Pairs.java'],check=True)
        with ThreadPoolExecutor(max_workers=2) as pool:
            checks=[pool.submit(run,jar,tmp,product) for product in ('GAUSSDB','POSTGRESQL')]
            for check in checks:
                check.result()
        print('PASS FD-30 development: GaussDB positive, GaussDB recovery, PostgreSQL recovery')
