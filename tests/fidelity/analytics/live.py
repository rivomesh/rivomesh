"""Disposable SQL fixtures only. Use the packaged provider on both sides of each native round trip."""
from pathlib import Path
import os, json, subprocess, sys, tempfile, time, secrets
from decimal import Decimal
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'fixtures/workspace'))
from nosql import instance,docker
from mpp_fixture import cluster

def verify(product,rows,mode):
    with tempfile.TemporaryDirectory() as temp:
        path=Path(temp)/'query'
        path.write_text(rows)
        def invoke(cp, action):
            return subprocess.check_output(['java','-ea','-cp',cp,'BusinessViews',product,str(path),action],text=True)
        previous=os.getenv("FD_PREVIOUS_JAR")
        if previous and mode=='encode':
            fixtures,jar=sys.argv[1].rsplit(os.pathsep,1)
            if os.path.samefile(jar,previous):
                raise ValueError("separate baseline required")
            old=fixtures+os.pathsep+previous
            for cp in [old,sys.argv[1],old,sys.argv[1]]:
                path.write_text(invoke(cp,'encode'))
            print("COMPAT",product,"native rows old -> candidate -> old -> candidate")
            return path.read_text()
        if previous and mode=='verify':
            fixtures=sys.argv[1].rsplit(os.pathsep,1)[0]
            invoke(fixtures+os.pathsep+previous,'verify')
            print("PASS",product,"old reader independently verified candidate output")
        return invoke(sys.argv[1],mode)

def clickhouse():
    with instance('clickhouse/clickhouse-server:25.8.33.6',9000,options=('--cpus=2',)) as (cid,_):
        def sql(query,rows=None):
            return docker('exec','-i',cid,'clickhouse-client','--query',query,data=rows)
        for _ in range(60):
            try:
                assert sql('SELECT version()').startswith('25.8.33.6')
                break
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            raise RuntimeError('ClickHouse startup')
        columns='id UInt64,v1 DateTime64(6),v2 Nullable(String),v3 Array(Nullable(Int32)),v4 Map(String, Int32),v5 Tuple(Int32, String),v6 LowCardinality(String)'
        for table in ['origin','dest','lossy']:
            engine='ReplacingMergeTree' if table=='lossy' else 'MergeTree'
            sql(f'CREATE TABLE {table} ({columns}) ENGINE={engine} ORDER BY id')
        assert sql('DESCRIBE TABLE origin')==sql('DESCRIBE TABLE dest')
        assert sql("SELECT engine FROM system.tables WHERE database=currentDatabase() AND name='dest'")=='MergeTree'
        row="(18446744073709551615,'2026-12-29 00:00:00.000009','x',[1,NULL],map('a',1),(2,'文'),'c')"
        sql("INSERT INTO origin VALUES "+row+","+row+",(2,'2026-12-29 00:00:00.000000',NULL,[],map(),(0,''),'')")
        def read(table):
            return sql(f'SELECT * FROM {table} SETTINGS output_format_json_quote_64bit_integers=0 FORMAT JSONCompactEachRow')
        data=verify('CLICKHOUSE',read('origin'),'encode')
        for table in ['dest','lossy']:
            sql('INSERT INTO '+table+' FORMAT JSONCompactEachRow',data)
            sql('OPTIMIZE TABLE '+table+' FINAL')
            verify('CLICKHOUSE',read(table),'verify' if table=='dest' else 'reject')
        assert sql('SELECT count() FROM dest')=='3' and sql('SELECT count() FROM lossy FINAL')=='2'
        print('PASS ClickHouse MergeTree 3/3 and ReplacingMergeTree 2/3 rejected')

def mpp(product,compat=False):
    cloud=product=='CLOUDBERRY'
    with cluster("CLOUDBERRY" if compat else product,secrets.token_hex(16)) as (cid,port,version,image):
        def sql(statement):
            cmd='psql -XqAt -v ON_ERROR_STOP=1 -d postgres'
            args=['bash','-ec','source /usr/cloudberry-db/cloudberry-env.sh; source ./gpdemo-env.sh; '+cmd] if cloud or compat else ['su','-','gpadmin','-c',cmd]
            return docker('exec','-i',cid,*args,data=statement+';\n',timeout=120)
        assert version in sql('SELECT version()')
        fields='v1 varchar(8),v2 numeric(12,2)' if cloud else 'v1 numeric(12,2),v2 integer[]'
        sql(f'CREATE TABLE origin(id integer primary key,{fields}) DISTRIBUTED BY(id)')
        sql('CREATE TABLE dest (LIKE origin INCLUDING ALL) DISTRIBUTED BY(id)')
        for table in ['origin','dest']:
            assert sql(f"SELECT count(*) FROM pg_constraint WHERE conrelid='{table}'::regclass AND contype='p'")=='1'
            assert sql(f"SELECT count(*) FROM gp_distribution_policy WHERE localoid='{table}'::regclass")=='1'
        def catalog(table):
            return sql(f"SELECT attname,format_type(atttypid,atttypmod),attnotnull FROM pg_attribute WHERE attrelid='{table}'::regclass AND attnum>0 ORDER BY attnum")
        assert catalog('origin')==catalog('dest')
        if cloud:
            sql("CREATE TABLE drift(id integer, v1 varchar(8), v2 numeric(12,2)) PARTITION BY RANGE (id) DISTRIBUTED BY (id)")
            key=sql("SELECT a.attname FROM pg_partitioned_table p JOIN pg_attribute a ON p.partrelid=a.attrelid AND a.attnum=p.partattrs[0] WHERE p.partrelid='drift'::regclass")
            assert key=='id'
            verify(product,key,'partition')
            assert sql('SELECT count(*) FROM drift')=='0'
            print('PASS CLOUDBERRY incompatible range partition rejected before write')
        values="1,'中文',9999999999.99" if cloud else "1,9999999999.99,ARRAY[1,NULL,-3]"
        sql(f"INSERT INTO origin VALUES ({values}),(2,NULL,NULL); BEGIN; DELETE FROM origin; ROLLBACK")
        def read(table):
            return sql(f"SELECT '['||id||','||coalesce(to_json(v1)::text,'null')||','||coalesce(to_json(v2)::text,'null')||']' FROM {table} ORDER BY id")
        rows=verify(product,read('origin'),'encode')
        for line in rows.splitlines():
            i,x,y=json.loads(line,parse_float=Decimal)
            if x is None:
                sql('INSERT INTO dest VALUES (2,NULL,NULL)')
            elif cloud:
                assert x=='中文'
                sql(f"INSERT INTO dest VALUES ({i},'中文',{y})")
            else:
                array=','.join('NULL' if v is None else str(int(v)) for v in y)
                sql(f'INSERT INTO dest VALUES ({i},{x},ARRAY[{array}])')
        verify(product,read('dest'),'verify')
        assert read('origin')==read('dest')
        if not cloud and not compat:
            print('Greenplum image',docker('inspect','-f','{{.Image}}',cid))
            assert sql("SELECT count(*) FROM gp_segment_configuration WHERE role='p' AND content>=0 AND status='u'")=='2'
            print('Greenplum source',read('origin'))
            print('Greenplum destination',read('dest'))
            sql("UPDATE dest SET v2=ARRAY[1,-3] WHERE id=1")
            altered=read('dest')
            assert altered!=read('origin')
            verify(product,altered,'reject')
            print('PASS GREENPLUM lost NULL array element rejected',altered)
        print('PASS SIMULATED via Cloudberry' if compat else 'PASS',product,version,'distributed snapshot and independent readback')
def gbase_precision():
    from gbase8a_log import coordinator
    with coordinator() as execute:
        def sql(statement):
            r=execute(statement)
            r.check_returncode()
            return r.stdout.strip()
        sql('CREATE DATABASE fd')
        sql("CREATE TABLE fd.origin(id int NOT NULL,v1 decimal(12,2),v2 char(8),v3 varbinary(8),v4 timestamp(6) NULL) DISTRIBUTED BY ('id')")
        print(sql('SHOW CREATE TABLE fd.origin'))
        sample="(1,9999999999.99,'文 ',0xff0000,'2026-12-29 00:00:00.000009')"
        sql(f'INSERT INTO fd.origin VALUES {sample},{sample},(2,NULL,NULL,NULL,NULL)')
        raw=sql("SELECT id,v1,hex(v2),hex(v3),date_format(v4,'%Y-%m-%d %H:%i:%s.%f'),microsecond(v4) FROM fd.origin ORDER BY id")
        print(raw)
        import base64
        rows=[]
        for line in raw.splitlines():
            i,n,v,b,ts,us=line.split('\t')
            if i=='2':
                assert n==v==b==ts==us=='NULL'
                rows.append('[2,null,null,null,null]')
            else:
                assert (i,n,bytes.fromhex(v).decode(),b)==('1','9999999999.99','文       ','FF0000')
                assert ts=='2026-12-29 00:00:00.000000' and us=='0'
                vals=[bytes.fromhex(v).decode(),base64.b64encode(bytes.fromhex(b)).decode(),ts]
                rows.append('[1,'+n+','+','.join(map(json.dumps,vals))+']')
        assert len(rows)==3 and rows[0]==rows[1] and rows[2].startswith('[2,')
        observed='\n'.join(rows)
        # The control changes only the lost microseconds. Exclude rejection due to
        # padding, binary encoding or duplicate handling.
        verify('GBASE_8A',observed.replace('.000000','.000009'),'verify')
        verify('GBASE_8A',observed,'reject')
        print('PASS GBASE_8A precision loss rejected: 9 us -> 0 us')

def doris():
    sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'recovery'))
    from doris_live import cluster as disposable, VERSION
    product='DORIS'
    with disposable() as (_,sql,images):
        print(product,VERSION,images)
        sql('CREATE DATABASE fd')
        for name in ('origin','dest'):
            sql(f"""CREATE TABLE fd.{name}(id LARGEINT NOT NULL,v1 DECIMAL(12,2),v2 ARRAY<INT>,
                v3 MAP<STRING,INT>,v4 STRUCT<n:INT,s:STRING>) DUPLICATE KEY(id)
                DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num"="1")""")
        schema=sql('DESC fd.origin')
        print(schema)
        assert schema==sql('DESC fd.dest')
        sample="(170141183460469231731687303715884105727,9999999999.99,[1,NULL],map('k',4),named_struct('n',3,'s','文'))"
        sql(f'INSERT INTO fd.origin VALUES {sample},{sample},(2,NULL,NULL,NULL,NULL)')
        def read(table):
            result=sql(f'SELECT * FROM fd.{table} ORDER BY id')
            print(table,result)
            return '\n'.join('['+','.join('null' if v=='NULL' else v for v in line.split('\t'))+']'
                             for line in result.splitlines())
        rows=read('origin')
        encoded=verify(product,rows,'encode')
        values=[]
        for line in encoded.splitlines():
            i,n,a,m,s=json.loads(line,parse_float=Decimal)
            if n is None:
                assert a is None and m is None and s is None
                values.append(f'({i},NULL,NULL,NULL,NULL)')
            else:
                assert a[1] is None and len(a)==2 and list(m)==['k'] and s['s']=='文'
                values.append(f"({i},{n},[{a[0]},NULL],map('k',{m['k']}),named_struct('n',{s['n']},'s','{s['s']}'))")
        sql('INSERT INTO fd.dest VALUES '+','.join(values))
        back=read('dest')
        verify(product,back,'verify')
        assert back==rows
        sql('INSERT INTO fd.dest VALUES (2,NULL,NULL,NULL,NULL)')
        verify(product,read('dest'),'reject')
        print('PASS DORIS native duplicate rows, nulls, nested values and extra row rejected')

if __name__=='__main__':
    for product in sys.argv[2:]:
        try:
            if product=='CLICKHOUSE':clickhouse()
            elif product=='DORIS':doris()
            elif product=='GBASE_8A_PRECISION':gbase_precision()
            elif product=='GREENPLUM_COMPAT':mpp('GREENPLUM',True)
            elif product in ('GREENPLUM','CLOUDBERRY'):mpp(product)
            else:raise ValueError(product)
        except subprocess.CalledProcessError as e:
            print((e.stderr or '')[-500:])
            raise
