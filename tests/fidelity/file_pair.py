import csv,os,subprocess,sys,tempfile
from pathlib import Path
with tempfile.TemporaryDirectory() as tmp:
    env=os.environ|{'RIVOMESH_CSV_ROOT':tmp+'/csv','RIVOMESH_PARQUET_ROOT':tmp+'/parquet'}
    subprocess.run(['java','-cp',sys.argv[1],'io.github.rivomesh.FilePair',tmp],env=env,check=True,timeout=120)
    with (Path(tmp)/'csv/outbox/copy__items.csv').open(encoding='utf-8-sig',newline='') as f:
        assert list(csv.reader(f))==[['id','value'],['001','x,\ny'],['002',r'\N'],['003','']]
