#!/usr/bin/env python3
"""Rehearse an offline PostgreSQL 17 hash-key change using disposable data and synthetic receipts."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time


SETUP = """
CREATE SCHEMA target;
CREATE TABLE target.orders (tenant_id bigint, customer_id bigint, order_id bigint, note varchar(50),
    total numeric(12,2) NOT NULL, PRIMARY KEY (tenant_id,customer_id,order_id)) PARTITION BY HASH (tenant_id);
CREATE TABLE target.orders_p0 PARTITION OF target.orders FOR VALUES WITH (MODULUS 2, REMAINDER 0);
CREATE TABLE target.orders_p1 PARTITION OF target.orders FOR VALUES WITH (MODULUS 2, REMAINDER 1);
CREATE INDEX orders_total ON target.orders(total);
INSERT INTO target.orders SELECT id, 6*id+4, id+1000,
  CASE WHEN id%7<>0 THEN id||' fixtures: 中文' END, id*id*0.13
  FROM generate_series(-128,128) id;
CREATE TABLE target.unrelated(id int PRIMARY KEY);
CREATE SCHEMA receipt;
CREATE TABLE receipt.cut (pipeline text PRIMARY KEY, generation text, snapshot text, source_position text,
  stream_seq bigint, epoch bigint, fingerprint text, physical_oid oid, layout jsonb, operation text);
INSERT INTO receipt.cut SELECT 'fixture','original-generation','original-snapshot','fixture-position-14',14,3,'before',
  'target.orders'::regclass,(SELECT jsonb_agg(inhrelid ORDER BY inhrelid) FROM pg_inherits WHERE inhparent='target.orders'::regclass),NULL;
"""

LOCK_TABLE = """
BEGIN;
SET LOCAL synchronous_commit=on;
SET LOCAL lock_timeout='1s';
SET LOCAL statement_timeout='10s';
LOCK TABLE target.orders IN ACCESS EXCLUSIVE MODE NOWAIT;
"""

CHECK_PROFILE = """
DO $profile$
DECLARE parent_oid oid := 'target.orders'::regclass;
BEGIN
  IF NOT EXISTS (SELECT FROM receipt.cut WHERE pipeline='fixture' AND generation='original-generation'
          AND snapshot='original-snapshot' AND stream_seq=14 AND epoch=3
          AND fingerprint='before' AND physical_oid=parent_oid AND operation IS NULL)
    THEN RAISE EXCEPTION 'HASH_KEY_CUT_CHANGED'; END IF;
  IF (SELECT count(*) FROM target.orders)>300 OR (SELECT count(*) FROM pg_partition_tree(parent_oid)
          WHERE isleaf AND level=1)<>2
    THEN RAISE EXCEPTION 'HASH_KEY_PROFILE_UNSUPPORTED'; END IF;
  IF pg_get_partkeydef(parent_oid) <> 'HASH (tenant_id)' OR NOT EXISTS (
      SELECT FROM pg_constraint WHERE conrelid=parent_oid AND contype='p'
        AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, customer_id, order_id)')
    THEN RAISE EXCEPTION 'HASH_KEY_PROFILE_UNSUPPORTED'; END IF;
  IF EXISTS (
    WITH watched AS (SELECT relid FROM pg_partition_tree(parent_oid))
    SELECT FROM pg_depend WHERE refclassid='pg_class'::regclass AND refobjid IN (SELECT relid FROM watched)
      AND classid IN ('pg_rewrite'::regclass,'pg_statistic_ext'::regclass,'pg_policy'::regclass)
    UNION ALL SELECT FROM pg_constraint WHERE contype='f' AND (conrelid IN (SELECT relid FROM watched)
      OR confrelid IN (SELECT relid FROM watched))
    UNION ALL SELECT FROM pg_publication WHERE puballtables
    UNION ALL SELECT FROM pg_publication_rel WHERE prrelid IN (SELECT relid FROM watched)
    UNION ALL SELECT FROM pg_publication_namespace p JOIN pg_class t ON p.pnnspid=t.relnamespace
      WHERE t.oid IN (SELECT relid FROM watched)
    UNION ALL SELECT FROM pg_class WHERE oid IN (SELECT relid FROM watched) AND (relacl IS NOT NULL
       OR reloptions IS NOT NULL OR relrowsecurity OR relforcerowsecurity OR relreplident <> 'd')
    UNION ALL SELECT FROM pg_attribute WHERE attrelid IN (SELECT relid FROM watched) AND attacl IS NOT NULL
  ) THEN RAISE EXCEPTION 'HASH_KEY_DEPENDENCY_UNSUPPORTED'; END IF;
END
$profile$;
"""

COPY_AND_SWAP = LOCK_TABLE + CHECK_PROFILE + """
CREATE TABLE target.orders_stage (LIKE target.orders INCLUDING ALL) PARTITION BY HASH (customer_id);
CREATE TABLE target.orders_tmp0 PARTITION OF target.orders_stage FOR VALUES WITH (MODULUS 2, REMAINDER 0);
CREATE TABLE target.orders_tmp1 PARTITION OF target.orders_stage FOR VALUES WITH (MODULUS 2, REMAINDER 1);
INSERT INTO target.orders_stage SELECT * FROM target.orders;
DO $copy$
BEGIN
  IF EXISTS ((SELECT * FROM target.orders EXCEPT ALL SELECT * FROM target.orders_stage) UNION ALL
             (SELECT * FROM target.orders_stage EXCEPT ALL SELECT * FROM target.orders))
    THEN RAISE EXCEPTION 'HASH_KEY_ROWS_CHANGED'; END IF;
END
$copy$;
ALTER TABLE target.orders RENAME TO orders_prior;
ALTER TABLE target.orders_stage RENAME TO orders;
DROP TABLE target.orders_prior RESTRICT;
ALTER TABLE target.orders_tmp0 RENAME TO orders_p0;
ALTER TABLE target.orders_tmp1 RENAME TO orders_p1;
ALTER TABLE target.orders RENAME CONSTRAINT orders_stage_pkey TO orders_pkey;
ALTER INDEX target.orders_stage_total_idx RENAME TO orders_total;
DO $receipt$
BEGIN
  UPDATE receipt.cut SET fingerprint='after',physical_oid='target.orders'::regclass,
    layout=(SELECT jsonb_agg(inhrelid ORDER BY inhrelid) FROM pg_inherits WHERE inhparent='target.orders'::regclass),
    operation='switch-hash-key'
  WHERE pipeline='fixture' AND generation='original-generation' AND snapshot='original-snapshot'
    AND stream_seq=14 AND epoch=3 AND fingerprint='before';
  IF NOT FOUND THEN RAISE EXCEPTION 'HASH_KEY_CUT_CHANGED'; END IF;
END
$receipt$;
"""

SAME_PARENT_SPLIT = """
BEGIN;
LOCK TABLE leaf_model.orders IN ACCESS EXCLUSIVE MODE NOWAIT;
ALTER TABLE leaf_model.orders DETACH PARTITION leaf_model.original0;
ALTER TABLE leaf_model.orders DETACH PARTITION leaf_model.original1;
""" + '\n'.join(
    f'CREATE TABLE leaf_model.orders_p{remainder} PARTITION OF leaf_model.orders '
    f'FOR VALUES WITH (MODULUS 4,REMAINDER {remainder});' for remainder in range(4)
) + """
INSERT INTO leaf_model.orders SELECT * FROM leaf_model.original0 UNION ALL SELECT * FROM leaf_model.original1;
DROP TABLE leaf_model.original0,leaf_model.original1 RESTRICT;
COMMIT;
"""

OBSERVE = """
SELECT jsonb_build_object('parent','target.orders'::regclass::oid,'index','target.orders_total'::regclass::oid,
  'primary','target.orders_pkey'::regclass::oid,'key',pg_get_partkeydef('target.orders'::regclass),
  'leaves',(SELECT jsonb_agg(jsonb_build_array(c.oid,c.relname,pg_get_expr(c.relpartbound,c.oid)) ORDER BY c.oid)
      FROM pg_class c JOIN pg_inherits i ON i.inhrelid=c.oid WHERE i.inhparent='target.orders'::regclass),
  'cut',(SELECT to_jsonb(c) FROM receipt.cut c WHERE pipeline='fixture'),
  'rows',(SELECT encode(sha256(convert_to(jsonb_agg(to_jsonb(o) ORDER BY tenant_id,customer_id,order_id)::text,'UTF8')),
      'hex') FROM target.orders o),
  'placement',(SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(o.order_id,(tableoid::regclass)::text)
      ORDER BY tenant_id,customer_id,order_id)::text,'UTF8')),'hex') FROM target.orders o));
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--postgres-bin', type=Path, required=True)
    parser.add_argument('--psql', default='psql')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    binary = args.postgres_bin.resolve()
    evidence = {'scope': 'NATIVE_SQL_FEASIBILITY_SYNTHETIC_RECEIPT', 'checks': []}

    def passed(label):
        evidence['checks'].append(label)
        print('PASS ' + label, flush=True)

    with tempfile.TemporaryDirectory(prefix='rivo-hash-key-') as folder, ExitStack() as cleanup:
        root = Path(folder).resolve()
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            port = listener.getsockname()[1]
        data = root / 'pg'
        subprocess.run([binary/'initdb','-D',data,'--auth-local=trust','--auth-host=reject','-U','fixture_owner',
                        '--encoding=UTF8','--no-locale'],check=True,capture_output=True,timeout=30)
        control = [binary/'pg_ctl','-D',data]

        def postgres(*options):
            result = subprocess.run([*control,*options],capture_output=True,text=True,timeout=30)
            assert result.returncode == 0, result.stderr

        def stop_server():
            if (data/'postmaster.pid').exists():
                postgres('-m','fast','-w','stop')

        startup = ['-l',root/'postgres.log','-o',f"-h '' -p {port} -k {root} -c wal_level=logical -c shared_buffers=24MB",'-w','start']
        postgres(*startup)
        cleanup.callback(stop_server)
        psql = [args.psql,'-h',root,'-p',str(port),'-U','fixture_owner','-XqAt','-v','ON_ERROR_STOP=1',
                '-v','VERBOSITY=verbose','-f','-']

        def sql(statement, error=None, database='postgres'):
            result = subprocess.run([*psql,'-d',database],input=statement,capture_output=True,text=True,timeout=15)
            if error is None:
                assert result.returncode == 0, result.stderr
            else:
                assert result.returncode != 0 and error in result.stderr, result.stderr
            return result.stdout.strip()

        def open_client(name, database='postgres'):
            child = subprocess.Popen([*psql,'-d',database],env=dict(os.environ,PGAPPNAME=name),stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)

            def stop_child():
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=8)
                child.stdout.close()
                child.stderr.close()

            cleanup.callback(stop_child)
            return child

        def await_boundary(child, condition):
            until = time.monotonic() + 10
            while time.monotonic() < until:
                if child.poll() is not None:
                    raise AssertionError(child.stderr.read())
                if sql('SELECT count(*) FROM pg_stat_activity WHERE '+condition+';') == '1':
                    return
                time.sleep(.05)
            raise AssertionError('Model phase did not reach the intended session boundary')

        def start_blocked(name, statement):
            child = open_client(name)
            with child.stdin as stream:
                stream.write(statement + "\nSELECT pg_sleep(35);\n\\echo CONTROL_ACKNOWLEDGED\n")
            await_boundary(child,f"application_name='{name}' AND wait_event='PgSleep'")
            return child

        def terminate_backend(name, child):
            assert sql(f"SELECT pg_terminate_backend(pid,5000) FROM pg_stat_activity WHERE application_name='{name}';") == 't'
            assert child.wait(timeout=8) != 0
            assert 'CONTROL_ACKNOWLEDGED' not in child.stdout.read()

        def acquire_snapshot(name, database='postgres'):
            child = open_client(name,database)
            child.stdin.write('BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM target.unrelated;\n')
            child.stdin.flush()
            await_boundary(child,f"application_name='{name}' AND state='idle in transaction' AND backend_xmin IS NOT NULL")
            return child

        def read_snapshot(child, relation):
            with child.stdin as stream:
                stream.write(f'SELECT count(*) FROM {relation}; ROLLBACK;\n')
            assert child.wait(timeout=8) == 0, child.stderr.read()
            return [int(line) for line in child.stdout.read().splitlines()]

        def view():
            return json.loads(sql(OBSERVE))

        def plan(column):
            document = json.loads(sql(f'EXPLAIN (COSTS OFF, FORMAT JSON) SELECT * FROM target.orders WHERE {column}=10;'))

            def relations(node):
                names = [node['Relation Name']] if 'Relation Name' in node else []
                return names + [name for child in node.get('Plans', []) for name in relations(child)]

            return relations(document[0]['Plan'])

        def resolve(before, observed):
            if observed == before:
                return 'ORIGINAL'
            old_oids = {before['parent'],before['index'],before['primary'],*[row[0] for row in before['leaves']]}
            current_oids = {observed['parent'],observed['index'],observed['primary'],*[row[0] for row in observed['leaves']]}
            committed = dict(before['cut'],fingerprint='after',physical_oid=observed['parent'],
                             layout=[row[0] for row in observed['leaves']],operation='switch-hash-key')
            if (observed['cut'] == committed and observed['rows'] == before['rows'] and observed['key'] == 'HASH (customer_id)'
                    and old_oids.isdisjoint(current_oids)
                    and [row[1:] for row in observed['leaves']] == [row[1:] for row in before['leaves']]):
                return 'COMMITTED'
            return 'UNCONFIRMED'

        version = sql('SHOW server_version;')
        assert version.split('.')[0] == '17', version
        assert sql('SHOW fsync;') == sql('SHOW full_page_writes;') == 'on'
        sql(SETUP)
        before = view()
        assert len(plan('tenant_id')) == 1 and len(plan('customer_id')) == 2
        writer = start_blocked('hash_key_writer','BEGIN; UPDATE target.orders_p1 SET note=note;')
        sql(LOCK_TABLE+'ROLLBACK;',error='55P03')
        terminate_backend('hash_key_writer',writer)
        passed('A preexisting direct leaf writer refuses the recursive exclusive lock')

        dependencies = [
            ('CREATE VIEW target.watch AS SELECT * FROM target.orders;', 'DROP VIEW target.watch;'),
            ('CREATE VIEW target.watch AS SELECT * FROM target.orders_p0;', 'DROP VIEW target.watch;'),
            ('''CREATE TABLE target.watch (tenant_id bigint,customer_id bigint,order_id bigint,
               FOREIGN KEY (tenant_id,customer_id,order_id) REFERENCES target.orders);''', 'DROP TABLE target.watch;'),
            ('CREATE PUBLICATION watch FOR TABLE target.orders;', 'DROP PUBLICATION watch;'),
            ('CREATE PUBLICATION watch FOR TABLE target.orders_p0;', 'DROP PUBLICATION watch;'),
            ('CREATE PUBLICATION watch FOR TABLES IN SCHEMA target;', 'DROP PUBLICATION watch;'),
            ('CREATE PUBLICATION watch FOR ALL TABLES;', 'DROP PUBLICATION watch;'),
            ('GRANT SELECT (note) ON target.orders TO PUBLIC;', 'REVOKE SELECT (note) ON target.orders FROM PUBLIC;'),
        ]
        for install, remove in dependencies:
            sql(install)
            sql(COPY_AND_SWAP+'COMMIT;',error='HASH_KEY_DEPENDENCY_UNSUPPORTED')
            assert view() == before
            sql(remove)
        passed('Parent/leaf views, inbound foreign key, publication memberships and delegated access block replacement')

        interrupted = start_blocked('hash_key_interrupted',COPY_AND_SWAP)
        sql("SET lock_timeout='100ms'; SELECT count(*) FROM target.orders;",error='55P03')
        sql("SET lock_timeout='100ms'; UPDATE target.orders_p0 SET note=note;",error='55P03')
        sql('INSERT INTO target.unrelated VALUES (1);')
        terminate_backend('hash_key_interrupted',interrupted)
        assert resolve(before,view()) == 'ORIGINAL'
        passed('Backend termination after copy and rename restores original parent, leaves, indexes, rows and receipt')

        old_snapshot = acquire_snapshot('hash_key_repeatable_read')
        unacknowledged = start_blocked('hash_key_committed',COPY_AND_SWAP+'COMMIT;')
        after = view()
        assert read_snapshot(old_snapshot,'target.orders') == [1,0]
        assert sql('SELECT count(*) FROM target.orders;') == '257'
        passed('A repeatable-read snapshot established before a parent replacement sees zero rows until transaction end')

        terminate_backend('hash_key_committed',unacknowledged)
        postgres('-m','immediate','-w','stop')
        postgres(*startup)
        assert view() == after
        assert resolve(before,after) == 'COMMITTED'
        assert after['key'] == 'HASH (customer_id)' and after['rows'] == before['rows']
        assert len(plan('tenant_id')) == 2 and len(plan('customer_id')) == 1
        assert after['placement'] != before['placement']
        old_oids = {before['parent'],before['index'],before['primary'],*[row[0] for row in before['leaves']]}
        new_oids = {after['parent'],after['index'],after['primary'],*[row[0] for row in after['leaves']]}
        assert len(old_oids) == len(new_oids) == 5 and old_oids.isdisjoint(new_oids)
        assert [row[1:] for row in after['leaves']] == [row[1:] for row in before['leaves']]
        sql('INSERT INTO target.orders SELECT * FROM target.orders LIMIT 1;',error='23505')
        sql(COPY_AND_SWAP+'COMMIT;', error='HASH_KEY_CUT_CHANGED')
        assert view() == after
        passed('Commit before acknowledgment preserves exact rows and source cut and rejects reapplying the original revision')

        for fault in ("DELETE FROM receipt.cut", "UPDATE receipt.cut SET physical_oid=0", "UPDATE receipt.cut SET stream_seq=15"):
            uncertain = json.loads(sql('BEGIN;'+fault+';'+OBSERVE+'ROLLBACK;'))
            assert resolve(before,uncertain) == 'UNCONFIRMED'
        assert view() == after
        passed('Missing or mismatched receipt cannot approve a swapped parent')

        sql('''CREATE SCHEMA leaf_model;
            CREATE TABLE leaf_model.orders (LIKE target.orders INCLUDING ALL) PARTITION BY HASH(tenant_id);
            CREATE TABLE leaf_model.original0 PARTITION OF leaf_model.orders FOR VALUES WITH (MODULUS 2,REMAINDER 0);
            CREATE TABLE leaf_model.original1 PARTITION OF leaf_model.orders FOR VALUES WITH (MODULUS 2,REMAINDER 1);
            INSERT INTO leaf_model.orders SELECT * FROM target.orders;''')
        leaf_parent = sql("SELECT 'leaf_model.orders'::regclass::oid;")
        old_snapshot = acquire_snapshot('same_parent_repeatable_read')
        sql(SAME_PARENT_SPLIT)
        assert read_snapshot(old_snapshot,'leaf_model.orders') == [1,0]
        assert sql("SELECT 'leaf_model.orders'::regclass::oid;") == leaf_parent
        assert sql('SELECT count(*) FROM leaf_model.orders;') == '257'
        passed('The same stale-reader visibility gap also occurs during a two-to-four split that preserves the parent OID')

        guarded_db = 'rivo_guarded_target'
        sql('CREATE DATABASE '+guarded_db+';')
        sql(SETUP,database=guarded_db)
        guarded_before = json.loads(sql(OBSERVE,database=guarded_db))
        stale_reader = acquire_snapshot('hash_key_draining_reader',guarded_db)
        authority = open_client('hash_key_maintenance_authority',guarded_db)
        authority.stdin.write("SELECT set_config('application_name','hash_key_maintenance_authority',false);\n")
        authority.stdin.flush()
        await_boundary(authority,"application_name='hash_key_maintenance_authority' AND state='idle'")
        connections = f"SELECT count(*) FROM pg_stat_activity WHERE datname='{guarded_db}' AND backend_type='client backend';"
        sql('ALTER DATABASE '+guarded_db+' ALLOW_CONNECTIONS false;')
        try:
            refuse_connection = 'is not currently accepting connections'
            sql('SELECT 1;',error=refuse_connection,database=guarded_db)
            assert sql(connections) == '2'
            assert read_snapshot(stale_reader,'target.orders') == [0,257]
            assert sql(connections) == '1'
            assert sql(f"SELECT count(*) FROM pg_prepared_xacts WHERE database='{guarded_db}';") == '0'
            with authority.stdin as stream:
                stream.write(COPY_AND_SWAP + 'COMMIT;\n' + OBSERVE)
            assert authority.wait(timeout=12) == 0, authority.stderr.read()
            guarded_after = json.loads(authority.stdout.read().splitlines()[-1])
            assert resolve(guarded_before,guarded_after) == 'COMMITTED'
            sql('SELECT 1;',error=refuse_connection,database=guarded_db)
            postgres('-m','immediate','-w','stop')
            postgres(*startup)
            sql('SELECT 1;',error=refuse_connection,database=guarded_db)
        finally:
            sql('ALTER DATABASE '+guarded_db+' ALLOW_CONNECTIONS true;')
        assert json.loads(sql(OBSERVE,database=guarded_db)) == guarded_after
        passed('The maintenance DB can deny new connections, drain old readers and run the swap through its sole retained authority')
        passed('Connection denial persists across server crash and the external maintenance DB can restore it')

    evidence.update(status='PASS', postgres=version, rows=257, original=before, replacement=after, fixtureRemoved=True,
                    parentReplacementStaleSnapshotRows=0,sameParentSplitStaleSnapshotRows=0,
                    readerDrain='DEDICATED_DATABASE_NO_NEW_CONNECTIONS_SINGLE_RETAINED_AUTHORITY',
                    references={'partitioning':'https://www.postgresql.org/docs/17/ddl-partitioning.html',
                                'locking':'https://www.postgresql.org/docs/17/sql-lock.html',
                                'rename':'https://www.postgresql.org/docs/17/sql-altertable.html',
                                'snapshots':'https://www.postgresql.org/docs/17/mvcc-caveats.html',
                                'connectionAdmission':'https://www.postgresql.org/docs/17/sql-alterdatabase.html'})
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(evidence,indent=2)+'\n')


if __name__ == '__main__':
    main()
