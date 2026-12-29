"""Inspect only an isolated Greenplum 6 cluster and check distributed DML visibility."""
import json
import tempfile
import shutil
from pathlib import Path
import subprocess
import sys
import time
from release import T
sys.path.insert(0,str(T))
from nosql import instance,docker

image=docker('image','inspect','--format','{{.Id}}','andruche/greenplum:6')
with instance(image,5432,options=('--platform','linux/amd64','--shm-size','512m','--memory=2g')) as (cid,_):
    def query(sql):
        return docker('exec','-i',cid,'su','-','gpadmin','-c','psql -XqAt -v ON_ERROR_STOP=1 -d postgres',data=sql+';')
    for _ in range(100):
        try:
            if query('SELECT 1')=='1':
                break
        except subprocess.CalledProcessError:
            pass
        time.sleep(1)
    else:
        raise TimeoutError('Greenplum startup')
    version=query('SELECT version()')
    if 'Greenplum Database 6.' not in version:
        raise ValueError('unexpected fixture')
    funcs=query("""SELECT DISTINCT proname FROM pg_proc WHERE proname IN
        ('pg_create_logical_replication_slot','pg_logical_slot_get_changes','pg_logical_slot_peek_changes',
         'pg_replication_slot_advance','pg_drop_replication_slot') ORDER BY proname""").splitlines()
    settings=query("""SELECT name,setting FROM pg_settings WHERE name IN
        ('wal_level','max_replication_slots','max_wal_senders') ORDER BY name""").splitlines()
    slot={}
    if '--logical' in sys.argv:
        # Only the freshly created loopback fixture. Never modify an existing cluster.
        def admin(command):
            return subprocess.run(['docker','exec',cid,'su','-','gpadmin','-c',command],
                                  check=True,capture_output=True,text=True,timeout=180).stdout
        for command in ('gpconfig -c wal_level -v logical --skipvalidation',
                        'gpconfig -c max_replication_slots -v 4 --skipvalidation',
                        'gpstop -ar'):
            try:
                admin(command)
            except subprocess.CalledProcessError as exc:
                print((exc.stdout+exc.stderr)[-850:],file=sys.stderr)
                raise
        slot['walLevel']=query('SHOW wal_level')
    plugin='test_decoding'
    if '--probe' in sys.argv:
        if '--logical' not in sys.argv:
            raise ValueError('probe requires --logical')
        plugin='gp_probe'
        with tempfile.TemporaryDirectory() as work:
            shutil.copy(Path(__file__).with_name('gp_probe.c'),work)
            docker('cp',cid+':/usr/local/gpdb/include/.',work+'/include')
            subprocess.run(['docker','run','--rm','--pull=never','--platform','linux/amd64',
                            '--network','none','-v',work+':/build','-w','/build','gcc:12',
                            'gcc','-fPIC','-shared','-Iinclude/postgresql/server','-Iinclude',
                            '-o','gp_probe.so','gp_probe.c'],check=True)
            docker('cp',work+'/gp_probe.so',cid+':/usr/local/gpdb/lib/postgresql/gp_probe.so')
        slot['plugin']=plugin
    if 'pg_create_logical_replication_slot' in funcs:
        try:
            slot['initial']=query(f"SELECT * FROM pg_create_logical_replication_slot('rm_probe','{plugin}')")
        except subprocess.CalledProcessError as exc:
            slot['error']=exc.stderr.strip()[:400]
    segment_slots = {}

    def segment_query(port, sql):
        command = f"PGOPTIONS='-c gp_session_role=utility' psql -XqAt -v ON_ERROR_STOP=1 -d postgres -p {int(port)}"
        return docker('exec','-i',cid,'su','-','gpadmin','-c',command,data=sql+';')

    if '--probe' in sys.argv:
        ports = query("SELECT port FROM gp_segment_configuration WHERE content>=0 AND role='p' ORDER BY content")
        for port in ports.splitlines():
            try:
                segment_slots[port] = dict(initial=segment_query(port,
                    "SELECT * FROM pg_create_logical_replication_slot('rm_seg','gp_probe')"))
            except subprocess.CalledProcessError as exc:
                segment_slots[port] = dict(error=exc.stderr.strip()[:400])
    query("""CREATE TABLE orders(id int PRIMARY KEY,n int) DISTRIBUTED BY(id);
             INSERT INTO orders SELECT i,i FROM generate_series(1,500) AS i""")
    segments=query('SELECT DISTINCT gp_segment_id FROM orders ORDER BY gp_segment_id').splitlines()
    query('BEGIN; UPDATE orders SET n=n+1; DELETE FROM orders WHERE id=1; ROLLBACK')
    if query('SELECT count(*),sum(n) FROM orders')!='500|125250':
        raise ValueError('rollback')
    query('BEGIN; UPDATE orders SET n=n+1; DELETE FROM orders WHERE id=1; COMMIT')
    if query('SELECT count(*),sum(n) FROM orders')!='499|125748':
        raise ValueError('commit')
    if 'initial' in slot:
        try:
            for operation in ('peek','get'):
                try:
                    messages=query(f"SELECT * FROM pg_logical_slot_{operation}_changes('rm_probe',NULL,NULL)")
                    slot[operation]=dict(total=len(messages.splitlines()),
                                         ordersMessages=sum('orders' in line for line in messages.splitlines()))
                except subprocess.CalledProcessError as exc:
                    slot[operation]=dict(error=exc.stderr.strip()[:500])
        finally:
            query("SELECT pg_drop_replication_slot('rm_probe')")
    for port, result in segment_slots.items():
        if 'initial' not in result:
            continue
        for op in ('peek', 'get'):
            try:
                rows = segment_query(port, f"SELECT * FROM pg_logical_slot_{op}_changes('rm_seg',NULL,NULL)")
                result[op] = dict(total=len(rows.splitlines()), ordersMessages=rows.count('orders:'))
            except subprocess.CalledProcessError as exc:
                result[op] = dict(error=exc.stderr.strip()[:500])
        segment_query(port, "SELECT pg_drop_replication_slot('rm_seg')")
    print(json.dumps(dict(image=image,version=version,functions=funcs,settings=settings,slot=slot,
                          segmentSlots=segment_slots, observedSegments=segments,coordinatorDML='PASS',nativeQualified=False),indent=2))
