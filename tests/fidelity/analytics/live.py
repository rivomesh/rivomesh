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
def gbase_precision(roundtrip=False, *, datetime=False):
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
        def read(name, micros=0):
            raw=sql(f"SELECT id,v1,hex(v2),hex(v3),date_format(v4,'%Y-%m-%d %H:%i:%s.%f'),microsecond(v4) FROM fd.{name} ORDER BY id")
            print(name,raw)
            import base64
            rows=[]
            for line in raw.splitlines():
                i,n,v,b,ts,us=line.split('\t')
                if i=='2':
                    assert n==v==b==ts==us=='NULL'
                    rows.append('[2,null,null,null,null]')
                else:
                    assert (i,n,bytes.fromhex(v).decode(),b)==('1','9999999999.99','文       ','FF0000')
                    assert ts==f'2026-12-29 00:00:00.{micros:06d}' and us==str(micros)
                    vals=[bytes.fromhex(v).decode(),base64.b64encode(bytes.fromhex(b)).decode(),ts]
                    rows.append('[1,'+n+','+','.join(map(json.dumps,vals))+']')
            assert len(rows)==3 and rows[0]==rows[1] and rows[2].startswith('[2,')
            return '\n'.join(rows)
        observed=read('origin')
        # The control changes only the lost microseconds. Exclude rejection due to
        # padding, binary encoding or duplicate handling.
        verify('GBASE_8A',observed.replace('.000000','.000009'),'verify')
        verify('GBASE_8A',observed,'reject')
        print('PASS GBASE_8A precision loss rejected: 9 us -> 0 us')

        if not roundtrip:
            return
        # Compare only the stored native values. Keep the fractional precision
        # rejection above independent from cross-build row compatibility.
        import base64
        classes,jar=sys.argv[1].rsplit(os.pathsep,1)
        old=os.environ['FD_PREVIOUS_JAR']
        if os.path.samefile(old,jar):
            raise ValueError('distinct baseline required')
        if datetime:
            # DATETIME has no (6) suffix on this version. Test it independently
            # of TIMESTAMP, whose lossy storage remains a negative control.
            sql("CREATE TABLE fd.precise(id int NOT NULL,v1 decimal(12,2),v2 char(8),v3 varbinary(8),v4 datetime NULL) DISTRIBUTED BY ('id')")
            print(sql('SHOW CREATE TABLE fd.precise'))
            sql(f'INSERT INTO fd.precise VALUES {sample},{sample},(2,NULL,NULL,NULL,NULL)')
            observed=read('precise',9)
        def transcode(artifact,rows):
            with tempfile.TemporaryDirectory() as tmp:
                path=Path(tmp)/'native'
                path.write_text(rows)
                result=subprocess.check_output(['java','-ea','-cp',classes+os.pathsep+artifact,
                    'BusinessViews','GBASE_8A',str(path),'encode' if datetime else 'native-roundtrip',
                    *(['DATETIME'] if datetime else [])],text=True).strip()
                assert [json.loads(x,parse_float=Decimal) for x in result.splitlines()]==[
                    json.loads(x,parse_float=Decimal) for x in observed.splitlines()]
                return result
        encoded=observed
        for artifact in ((jar,) if datetime else (old,jar,old,jar)):
            encoded=transcode(artifact,encoded)
        sql('CREATE TABLE fd.dest LIKE fd.'+('precise' if datetime else 'origin'))
        values=[]
        for line in encoded.splitlines():
            i,n,c,b,t=json.loads(line,parse_float=Decimal)
            if n is None:
                values.append(f'({i},NULL,NULL,NULL,NULL)')
            else:
                values.append(f"({i},{n},'{c}',0x{base64.b64decode(b).hex()},'{t}')")
        sql('INSERT INTO fd.dest VALUES '+','.join(values))
        back=read('dest',9 if datetime else 0)
        assert back==observed
        if datetime:
            transcode(jar,back)
            print('PASS GBASE_8A native DATETIME 9 us preserved, duplicate rows and NULL verified')
            return
        transcode(old,back)
        print('PASS GBASE_8A native rows old -> candidate -> old -> candidate, old reader verified destination')
        print('LIMIT stored timestamp seconds only; microsecond sample remains unsupported')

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

def hive_tables(sql):
    product='HIVE'
    prefix='fd'+secrets.token_hex(4)
    src,dst=prefix+'origin',prefix+'dest'
    def read(table):
        lines=sql(f"SELECT * FROM {table}").splitlines()
        rows=[]
        for line in lines:
            parts=line.split('\t')
            if len(parts)!=6: raise ValueError(line)
            parts[5]=json.dumps(parts[5])
            rows.append('['+','.join(parts)+']')
        return '\n'.join(sorted(rows))
    def insert(table,part,values):
        return "".join(f"INSERT INTO {table} PARTITION(v5='{part}') SELECT {v[1:-1]};" for v in values)
    def encode(row):
        i,n,a,m,s,part=json.loads(row,parse_float=Decimal)
        if n is None:
            assert part=='p2' and a is m is s is None
            return f"({int(i)},NULL,if(false,array(1),null),if(false,map('k',4),null),if(false,named_struct('n',3,'s','文'),null))"
        assert part=='p1' and a==[1,None] and m=={'k':4} and s=={'n':3,'s':'文'}
        return f"({int(i)},{n},array({a[0]},cast(null as int)),map('k',{m['k']}),named_struct('n',{s['n']},'s','文'))"
    schema='(id INT,v1 DECIMAL(12,2),v2 ARRAY<INT>,v3 MAP<STRING,INT>,v4 STRUCT<n:INT,s:STRING>) PARTITIONED BY (v5 STRING) STORED AS ORC'
    sample="(1,9999999999.99,array(1,cast(null as int)),map('k',4),named_struct('n',3,'s','文'))"
    sparse="(2,NULL,if(false,array(1),null),if(false,map('k',4),null),if(false,named_struct('n',3,'s','文'),null))"
    sql(f'CREATE TABLE {src}{schema};CREATE TABLE {dst}{schema};'+insert(src,'p1',[sample,sample])+insert(src,'p2',[sparse]))
    rows=read(src)
    print('Hive source',rows,flush=True)
    encoded=verify(product,rows,'encode').splitlines()
    sql(insert(dst,'p1',[encode(x) for x in encoded[:2]])+insert(dst,'p2',[encode(encoded[2])]))
    back=read(dst)
    print('Hive destination',back,flush=True)
    verify(product,back,'verify')
    assert back==rows
    sql(insert(dst,'p2',[sparse]))
    altered=read(dst)
    assert len(altered.splitlines())==4
    verify(product,altered,'reject')
    print('PASS HIVE ORC partitions, decimal, nested values, NULLs and duplicate drift rejected')

def hive():
    tests=Path(__file__).resolve().parents[2]
    with tempfile.TemporaryDirectory() as tmp:
        site=Path(tmp)/'hive-site.xml'
        site.write_text((tests/'hive/hive-site.xml').read_text().replace('>NOSASL<','>NONE<'))
        opts=('--memory=5g','--cpus=3','--tmpfs','/opt/hive/rivomesh-meta:rw,size=300m,mode=1777',
              '--tmpfs','/opt/hive/data/warehouse:rw,size=512m,mode=1777','-v',str(site)+':/opt/hive/conf/hive-site.xml:ro',
              '-e','SERVICE_NAME=hiveserver2','-e','HADOOP_HEAPSIZE=1536','-e','HADOOP_CLIENT_OPTS=-Xmx1536m','-e','HIVESERVER2_PID_DIR=/tmp')
        subprocess.run(['javac','-proc:none','-cp',sys.argv[1],'-d',tmp,tests/'recovery/HiveFixtureSql.java'],check=True)
        with instance('apache/hive:4.0.1',10000,options=opts) as (cid,port):
            def sql(statement):
                return subprocess.run(['java','-cp',tmp+os.pathsep+sys.argv[1],'HiveFixtureSql',
                        'jdbc:hive2://127.0.0.1:'+str(port)+'/default'],input=statement,text=True,
                        capture_output=True,check=True,timeout=300).stdout.strip()
            for attempt in range(60):
                try:
                    version=sql('SELECT version()')
                    break
                except subprocess.CalledProcessError:
                    if attempt==59:raise
                    time.sleep(3)
            assert version.startswith('4.0.1 ')
            print(version,docker('inspect','-f','{{.Image}}',cid),flush=True)
            hive_tables(sql)

def starrocks():
    with instance('starrocks/allin1-ubuntu:3.5.8',9030,options=('--memory=6g',)) as (cid,port):
        def sql(query):
            return docker('exec','-i',cid,'mysql','--protocol=TCP','-h127.0.0.1','-P9030','-uroot',
                          '-N','--raw','--batch',data=query.rstrip('; \n')+';\n',timeout=120)
        for attempt in range(100):
            try:
                if '\ttrue\t' in sql('SHOW BACKENDS'):
                    break
            except subprocess.CalledProcessError:
                pass
            time.sleep(3)
        else:
            raise TimeoutError('StarRocks BE unavailable')
        version=sql('SELECT current_version()')
        print(version,docker('inspect','-f','{{.Image}}',cid),flush=True)
        assert '3.5.8' in version
        sql('CREATE DATABASE fd')
        for name in ('origin','dest'):
            sql(f"""CREATE TABLE fd.{name}(id LARGEINT NOT NULL,v1 DECIMAL(12,2),v2 ARRAY<INT>,v3 JSON)
                DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num"="1")""")
        sample="""(cast('-170141183460469231731687303715884105728' as LARGEINT),9999999999.99,[1,NULL],parse_json('{"k":9007199254740993}'))"""
        sql(f'INSERT INTO fd.origin VALUES {sample},{sample},(2,NULL,NULL,NULL)')
        def read(name, micros=0):
            raw=sql(f'SELECT * FROM fd.{name} ORDER BY id')
            print(name,raw,flush=True)
            return '\n'.join('['+','.join('null' if v=='NULL' else v for v in line.split('\t'))+']' for line in raw.splitlines())
        rows=read('origin')
        values=[]
        for line in verify('STARROCKS',rows,'encode').splitlines():
            i,n,a,j=json.loads(line,parse_float=Decimal)
            if n is None:
                assert a is j is None
                values.append(f'({i},NULL,NULL,NULL)')
            else:
                assert a==[1,None] and j=={'k':9007199254740993}
                values.append(f"""(cast('{i}' as LARGEINT),{n},[{a[0]},NULL],parse_json('{json.dumps(j)}'))""")
        sql('INSERT INTO fd.dest VALUES '+','.join(values))
        back=read('dest')
        verify('STARROCKS',back,'verify')
        assert rows==back
        sql('INSERT INTO fd.dest VALUES (2,NULL,NULL,NULL)')
        verify('STARROCKS',read('dest'),'reject')
        print('PASS STARROCKS duplicate counts, LARGEINT, decimal, JSON, array and NULLs')

if __name__=='__main__':
    for product in sys.argv[2:]:
        try:
            if product=='CLICKHOUSE':clickhouse()
            elif product=='DORIS':doris()
            elif product=='HIVE':hive()
            elif product=='STARROCKS':starrocks()
            elif product=='GBASE_8A_DATETIME':gbase_precision(True,datetime=True)
            elif product=='GBASE_8A_NATIVE':gbase_precision(True)
            elif product=='GBASE_8A_PRECISION':gbase_precision()
            elif product=='GREENPLUM_COMPAT':mpp('GREENPLUM',True)
            elif product in ('GREENPLUM','CLOUDBERRY'):mpp(product)
            else:raise ValueError(product)
        except subprocess.CalledProcessError as e:
            print((e.stderr or '')[-500:])
            raise
