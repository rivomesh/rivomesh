#!/usr/bin/env python3
"""Verify Oracle source identity and SCN flashback with a disposable Oracle CDB/PDB."""

import argparse
import base64
from contextlib import contextmanager
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import signal
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import artemis_fixture
import classic_fixture
import pulsar_fixture
import rocket_fixture


def execute(*args, stdin=None, env=None, timeout=120, checked=True):
    return subprocess.run(args, input=stdin, env=env, text=True, capture_output=True,
                          timeout=timeout, check=checked)


def required(check, description, timeout=240):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if value := check():
            return value
        time.sleep(2)
    raise AssertionError(description + ' timed out')


def mine_archive(sql, start, end, select_rows, *, checked=True, committed_only=True, dictionary_start=None):
    assert start.isdecimal() and end.isdecimal() and int(end)>int(start)
    options='dbms_logmnr.dict_from_online_catalog'
    first_file = start
    if dictionary_start is not None:
        assert dictionary_start.isdecimal() and int(dictionary_start)<=int(start)
        first_file = dictionary_start
        options='dbms_logmnr.dict_from_redo_logs + dbms_logmnr.ddl_dict_tracking'
    if committed_only:
        options+=' + dbms_logmnr.committed_data_only'
    return sql(f"""
        DECLARE
            added NUMBER := 0;
        BEGIN
            FOR file_row IN (
                SELECT DISTINCT name FROM v$archived_log
                WHERE resetlogs_change#=(SELECT resetlogs_change# FROM v$database)
                  AND name IS NOT NULL AND status='A' AND deleted='NO'
                  AND first_change# <= {end} AND next_change# > {first_file}
            ) LOOP
                dbms_logmnr.add_logfile(
                    logfilename=>file_row.name,
                    options=>CASE WHEN added=0 THEN dbms_logmnr.new ELSE dbms_logmnr.addfile END);
                added := added + 1;
            END LOOP;
            dbms_logmnr.start_logmnr(
                startscn=>{start}, endscn=>{end},
                options=>{options});
        END;
        /
        {select_rows}
        EXEC dbms_logmnr.end_logmnr
    """,checked=checked)


def ddl_dictionary_evidence(sql, output, observed):
    def scn():
        return sql('SELECT current_scn FROM v$database;').stdout.strip()

    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
        CREATE TABLE rivo_app.rivo_ddl_history(id NUMBER(12) PRIMARY KEY,note VARCHAR2(50));
        ALTER TABLE rivo_app.rivo_ddl_history ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
        INSERT INTO rivo_app.rivo_ddl_history VALUES(1,'original');
        COMMIT;""")
    dictionary_start = scn()
    built = sql('EXEC dbms_logmnr_d.build(options=>dbms_logmnr_d.store_in_redo_logs);', checked=False)
    start = scn()
    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
        UPDATE rivo_app.rivo_ddl_history SET note='old layout' WHERE id=1;
        COMMIT;
        ALTER TABLE rivo_app.rivo_ddl_history ADD EXTRA NUMBER(12);
        UPDATE rivo_app.rivo_ddl_history SET note='new layout',extra=9876 WHERE id=1;
        COMMIT;""")
    end = scn()
    sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
    select = f"""
        SET LONG 32767 LONGCHUNKSIZE 32767
        SELECT JSON_OBJECT('scn' VALUE TO_CHAR(scn),'operation' VALUE operation,'info' VALUE info,
                'status' VALUE status,'continues' VALUE csf,
                'redoHex' VALUE RAWTOHEX(UTL_RAW.CAST_TO_RAW(sql_redo)),
                'undoHex' VALUE RAWTOHEX(UTL_RAW.CAST_TO_RAW(sql_undo))
                NULL ON NULL RETURNING CLOB)
        FROM v$logmnr_contents
        WHERE src_con_name='FREEPDB1' AND
          ((seg_owner='RIVO_APP' AND table_name='RIVO_DDL_HISTORY' AND operation='UPDATE')
           OR (operation='DDL' AND UPPER(sql_redo) LIKE '%RIVO_DDL_HISTORY%'))
          AND scn>={start} AND scn<{end}
        ORDER BY scn,rs_id,ssn;
    """

    def rows(result):
        result_rows = [json.loads(line) for line in result.stdout.splitlines() if line.lstrip().startswith('{')]
        for row in result_rows:
            for key in ('redo','undo'):
                encoded = row.get(key+'Hex')
                row[key] = bytes.fromhex(encoded).decode('utf-8', errors='replace') if encoded else None
        return result_rows

    online = rows(mine_archive(sql,start,end,select))
    assert [row['operation'] for row in online]==['UPDATE','DDL','UPDATE'],online
    evidence = {'dictionaryBuildExit':built.returncode,'dictionaryBuildCodes':re.findall(r'ORA-\d+',built.stdout),
                'startScn':start,'endScnExclusive':end,'onlineCatalog':online}
    if not built.returncode:
        historical = mine_archive(sql,start,end,select,checked=False,dictionary_start=dictionary_start)
        evidence.update(historicalDictionaryExit=historical.returncode,
                        historicalDictionaryCodes=re.findall(r'ORA-\d+',historical.stdout),
                        historicalDictionary=rows(historical))
        if not historical.returncode:
            history=evidence['historicalDictionary']
            assert [row['operation'] for row in history]==['UPDATE','DDL','UPDATE'],history
            assert all(row['status']==0 and row['continues']==0 for row in history),history
            assert "'old layout'" in history[0]['redo'] and '"EXTRA"' not in history[0]['redo'],history
            assert '"EXTRA"' in history[2]['redo'] and "'9876'" in history[2]['redo'],history
            assert history==rows(mine_archive(sql,start,end,select,dictionary_start=dictionary_start))
            audit=mine_archive(sql,start,end,f"""
                SET LONG 32767 LONGCHUNKSIZE 32767
                SELECT JSON_OBJECT('scn' VALUE TO_CHAR(scn),'commitScn' VALUE TO_CHAR(commit_scn),
                    'operation' VALUE operation,'pdb' VALUE src_con_name,'uid' VALUE TO_CHAR(src_con_uid),
                    'guid' VALUE RAWTOHEX(src_con_guid),'info' VALUE info,'status' VALUE status,'continues' VALUE csf,
                    'xid' VALUE RAWTOHEX(xid),'recordSet' VALUE TRIM(rs_id),'statementSequence' VALUE ssn,
                    'owner' VALUE seg_owner,'table' VALUE table_name,'rollback' VALUE rollback,
                    'redoHex' VALUE RAWTOHEX(UTL_RAW.CAST_TO_RAW(sql_redo)) NULL ON NULL RETURNING CLOB)
                FROM v$logmnr_contents WHERE operation='DDL' AND scn>={start} AND scn<{end}
                  AND (src_con_name='FREEPDB1' OR src_con_name IS NULL)
                ORDER BY scn,rs_id,ssn;
            """,dictionary_start=dictionary_start)
            evidence['dictionaryDdlRows']=rows(audit)
            observed('Archived dictionary tracking returns both table layouts and byte-identical results on reread')
    (output/'oracle-ddl-dictionary.json').write_text(json.dumps(evidence,indent=2)+'\n')
    observed('The closed Oracle archive records before-change DML, the exact ADD COLUMN, and after-change DML in SCN order')


def verify_virtual_archive(changes):
    assert len(changes)==4 and all(len(row)==8 and row[2:4]==['0','0'] for row in changes), changes
    assert len({(row[4],row[5]) for row in changes})==1, changes
    assert len(changes[0][4])==16 and changes[0][5].isdecimal(), changes
    assert all('"AMOUNT"' in sql and '"DERIVED"' not in sql for row in changes for sql in row[6:]), changes
    updates=[row for row in changes if row[:2]==['RIVO_VIRTUAL_ROWS','UPDATE']]
    inserted=[row for row in changes if row[:2]==['RIVO_VIRTUAL_ROWS','INSERT']]
    deleted=[row for row in changes if row[:2]==['RIVO_VIRTUAL_KEYLESS','DELETE']]
    assert len(updates)==2 and len(inserted)==len(deleted)==1, changes
    assert "'7'" in updates[0][6] and "'5'" in updates[0][7], changes
    assert "'5'" in updates[1][6] and "'-8'" in updates[1][7], changes
    assert '"AMOUNT" IS NULL' in inserted[0][6] and ',NULL)' in inserted[0][7], changes
    assert "'3'" in deleted[0][6] and "'3'" in deleted[0][7], changes


def virtual_evidence(sql, output, observed):
    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
        CREATE TABLE rivo_app.rivo_virtual_rows (
            id NUMBER(12) PRIMARY KEY, amount NUMBER(12),
            derived NUMBER(16,0) GENERATED ALWAYS AS (amount*2) VIRTUAL);
        CREATE TABLE rivo_app.rivo_virtual_keyless (
            amount NUMBER(12), derived NUMBER(16,0) GENERATED ALWAYS AS (amount*2) VIRTUAL);
        ALTER TABLE rivo_app.rivo_virtual_rows ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
        ALTER TABLE rivo_app.rivo_virtual_keyless ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
        INSERT INTO rivo_app.rivo_virtual_rows(id,amount) VALUES(1,7);
        INSERT INTO rivo_app.rivo_virtual_keyless(amount) VALUES(3);
        INSERT INTO rivo_app.rivo_virtual_keyless(amount) VALUES(3);
        COMMIT;""")
    sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
    start=sql('SELECT current_scn FROM v$database;').stdout.strip()
    assert start.isdecimal()
    shape=sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
        SELECT table_name||'|'||data_type||'|'||data_precision||'|'||data_scale||'|'||
            virtual_column||'|'||default_length||'|'||data_default_vc||'|'||NVL(TO_CHAR(segment_column_id),'NONE')
        FROM all_tab_cols
        WHERE owner='RIVO_APP' AND table_name IN ('RIVO_VIRTUAL_ROWS','RIVO_VIRTUAL_KEYLESS')
          AND column_name='DERIVED' ORDER BY table_name;
        UPDATE rivo_app.rivo_virtual_rows SET amount=5 WHERE id=1;
        UPDATE rivo_app.rivo_virtual_rows SET amount=-8 WHERE id=1;
        INSERT INTO rivo_app.rivo_virtual_rows(id,amount) VALUES(2,NULL);
        DELETE FROM rivo_app.rivo_virtual_keyless WHERE ROWNUM=1;
        COMMIT;
        SELECT 'NEW|'||amount||'|'||derived FROM rivo_app.rivo_virtual_rows WHERE id=1;
        SELECT 'NULL|'||COUNT(*) FROM rivo_app.rivo_virtual_rows WHERE id=2 AND amount IS NULL AND derived IS NULL;
    """).stdout.splitlines()
    shape=[line.strip() for line in shape if '|' in line]
    (output/'native-virtual-dictionary.json').write_text(json.dumps(shape,indent=2)+'\n')

    end=sql('SELECT current_scn FROM v$database;').stdout.strip()
    sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
    mined=mine_archive(sql,start,end,"""
        SELECT table_name||'|'||operation||'|'||status||'|'||csf||'|'||RAWTOHEX(xid)||'|'||commit_scn
          ||'|'||sql_undo||'|'||sql_redo
        FROM v$logmnr_contents
        WHERE seg_owner='RIVO_APP' AND table_name IN ('RIVO_VIRTUAL_ROWS','RIVO_VIRTUAL_KEYLESS')
          AND src_con_name='FREEPDB1'
        ORDER BY scn, rs_id, ssn;
    """).stdout.splitlines()
    changes=[line.strip().split('|',7) for line in mined if '|' in line]
    (output/'native-virtual-archive.json').write_text(json.dumps(changes,indent=2)+'\n')

    presence=mine_archive(sql,start,end,"""
        SELECT scn||'|'||
            dbms_logmnr.column_present(redo_value,'FREEPDB1:RIVO_APP.RIVO_VIRTUAL_ROWS.AMOUNT')||'|'||
            dbms_logmnr.column_present(undo_value,'FREEPDB1:RIVO_APP.RIVO_VIRTUAL_ROWS.AMOUNT')||'|'||
            dbms_logmnr.column_present(redo_value,'FREEPDB1:RIVO_APP.RIVO_VIRTUAL_ROWS.DERIVED')||'|'||
            dbms_logmnr.column_present(undo_value,'FREEPDB1:RIVO_APP.RIVO_VIRTUAL_ROWS.DERIVED')
        FROM v$logmnr_contents
        WHERE seg_owner='RIVO_APP' AND table_name='RIVO_VIRTUAL_ROWS' AND src_con_name='FREEPDB1'
          AND operation='UPDATE' AND status=0 AND csf=0
        ORDER BY scn, rs_id, ssn;
    """,checked=False)
    present_rows=[line.strip().split('|') for line in presence.stdout.splitlines() if '|' in line]
    (output/'native-virtual-column-presence.json').write_text(json.dumps({
        'fields':['scn','amountRedo','amountUndo','derivedRedo','derivedUndo'],
        'rows':present_rows,'exitCode':presence.returncode,
        'oracleErrors':[line for line in presence.stdout.splitlines() if line.startswith('ORA-')],
    },indent=2)+'\n')
    flashback=sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
        SELECT 'OLD|'||amount||'|'||derived FROM rivo_app.rivo_virtual_rows AS OF SCN {start} WHERE id=1;
        SELECT 'KEYLESS|'||COUNT(*) FROM rivo_app.rivo_virtual_keyless AS OF SCN {start} WHERE derived=6;
    """,checked=False)
    operands=sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
        SELECT 'OLD|'||amount||'|'||(amount*2) FROM rivo_app.rivo_virtual_rows AS OF SCN {start} WHERE id=1;
        SELECT 'KEYLESS|'||COUNT(*) FROM rivo_app.rivo_virtual_keyless AS OF SCN {start} WHERE amount*2=6;
    """,checked=False)
    historical=[line.strip() for line in flashback.stdout.splitlines() if '|' in line]
    recomputed=[line.strip() for line in operands.stdout.splitlines() if '|' in line]
    (output/'native-virtual-flashback.json').write_text(json.dumps({
        'scn':start,'rows':historical,'exitCode':flashback.returncode,
        'oracleErrors':[line for line in flashback.stdout.splitlines() if line.startswith('ORA-')],
        'physicalExpressionRows':recomputed,'physicalExpressionExitCode':operands.returncode,
        'physicalExpressionErrors':[line for line in operands.stdout.splitlines() if line.startswith('ORA-')],
    },indent=2)+'\n')
    assert shape[-2:]==['NEW|-8|-16','NULL|1'], shape
    assert len(shape)==4 and all('|NUMBER|16|0|YES|10|"AMOUNT"*2' in line for line in shape[:2]), shape
    observed('Oracle dictionary exposes virtual NUMBER definitions and source reads preserve negative products and NULL')
    verify_virtual_archive(changes)
    observed('Archived LogMiner supplies keyed and keyless physical operands, including intermediate values in one transaction')
    if presence.returncode==0 and len(present_rows)==2 and all(row[1:]==['1','1','0','0'] for row in present_rows):
        observed('LogMiner COLUMN_PRESENT confirms physical operands are present and virtual values are absent')
    assert operands.returncode==0 and recomputed==['OLD|7|14','KEYLESS|2'], operands.stdout
    assert flashback.returncode==0 and historical==['OLD|7|14','KEYLESS|2'], flashback.stdout
    observed('Oracle Flashback at the original SCN computes historical virtual values and exact keyless multiplicity')


def lob_evidence(sql, output, observed, *, verify_preflight=None):
    variants={
        'RIVO_BF_BLOB':('BASICFILE','BLOB'),
        'RIVO_BF_CLOB':('BASICFILE','CLOB'),
        'RIVO_SF_BLOB':('SECUREFILE','BLOB'),
        'RIVO_SF_CLOB':('SECUREFILE','CLOB'),
    }

    def write(table, kind, call):
        return f"""DECLARE locator {kind};
        BEGIN
            SELECT payload INTO locator FROM rivo_app.{table} WHERE id=5 FOR UPDATE;
            {call}
        END;
        /"""

    for table,(storage,kind) in variants.items():
        original="TO_BLOB(HEXTORAW('001122FF'))" if kind=='BLOB' else "TO_CLOB('clob-old')"
        chunk="UTL_RAW.CAST_TO_RAW(RPAD('A',5000,'A'))" if kind=='BLOB' else "RPAD('A',5000,'A')"
        sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
            CREATE TABLE rivo_app.{table} (id NUMBER(12) PRIMARY KEY, payload {kind})
                LOB(payload) STORE AS {storage} (ENABLE STORAGE IN ROW);
            ALTER TABLE rivo_app.{table} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
            GRANT SELECT, FLASHBACK ON rivo_app.{table} TO C##RIVO_PROBE;
            INSERT INTO rivo_app.{table} VALUES(1,{original});
            INSERT INTO rivo_app.{table} VALUES(2,EMPTY_{kind}());
            INSERT INTO rivo_app.{table} VALUES(3,NULL);
            INSERT INTO rivo_app.{table} VALUES(4,NULL);
            INSERT INTO rivo_app.{table} VALUES(5,EMPTY_{kind}());
            {write(table,kind,f'DBMS_LOB.WRITEAPPEND(locator,5000,{chunk});')}
            COMMIT;""")
    tables=','.join("'"+table+"'" for table in variants)
    storage_rows=sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
        SELECT table_name||'|'||securefile||'|'||in_row FROM all_lobs
        WHERE owner='RIVO_APP' AND table_name IN ({tables}) AND column_name='PAYLOAD'
        ORDER BY table_name;""").stdout.splitlines()
    storage=[row.strip().split('|') for row in storage_rows if '|' in row]
    (output/'native-lob-storage.json').write_text(json.dumps(storage,indent=2)+'\n')
    assert storage==[[table,'YES' if mode=='SECUREFILE' else 'NO','YES']
                     for table,(mode,_) in variants.items()],storage
    sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
    start=sql('SELECT current_scn FROM v$database;').stdout.strip()
    assert start.isdecimal()

    for table,(_,kind) in variants.items():
        middle="TO_BLOB(HEXTORAW('AABBCCDD'))" if kind=='BLOB' else "TO_CLOB('clob-middle')"
        final="TO_BLOB(HEXTORAW('CAFEBABE'))" if kind=='BLOB' else "TO_CLOB('clob-final')"
        fragment="HEXTORAW('00FF')" if kind=='BLOB' else "'XY'"
        sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
            UPDATE rivo_app.{table} SET payload={middle} WHERE id=1;
            UPDATE rivo_app.{table} SET payload={final} WHERE id=1;
            DECLARE locator {kind};
            BEGIN
                SELECT payload INTO locator FROM rivo_app.{table} WHERE id=1 FOR UPDATE;
                DBMS_LOB.WRITE(locator,2,2,{fragment});
            END;
            /
            {write(table,kind,f'DBMS_LOB.WRITE(locator,2,4999,{fragment});')}
            DELETE FROM rivo_app.{table} WHERE id=2;
            UPDATE rivo_app.{table} SET payload=EMPTY_{kind}() WHERE id=3;
            COMMIT;""")
    end=sql('SELECT current_scn FROM v$database;').stdout.strip()
    sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
    query=f"""
        SET LONG 32767 LONGCHUNKSIZE 32767
        SELECT JSON_OBJECT('table' VALUE table_name, 'operation' VALUE operation, 'scn' VALUE TO_CHAR(scn),
          'xid' VALUE RAWTOHEX(xid), 'commitScn' VALUE TO_CHAR(commit_scn), 'status' VALUE status,
          'continues' VALUE csf, 'redo' VALUE sql_redo, 'undo' VALUE sql_undo NULL ON NULL RETURNING CLOB)
        FROM v$logmnr_contents WHERE src_con_name='FREEPDB1' AND (
          (seg_owner='RIVO_APP' AND table_name IN ({tables})) OR
          operation IN ('SEL_LOB_LOCATOR','LOB_WRITE','LOB_TRIM','LOB_ERASE'))
        ORDER BY commit_scn,rawtohex(xid),scn,rs_id,ssn;
    """
    def archive(name):
        result=mine_archive(sql,start,end,query)
        records=[json.loads(line) for line in result.stdout.splitlines() if line.lstrip().startswith('{')]
        (output/name).write_text(json.dumps(records,indent=2)+'\n')
        return records

    original=archive('native-lob-archive.json')
    replay=archive('native-lob-archive-replay.json')
    assert original and original==replay
    for table in variants:
        assert any(row['table']==table for row in original), table
    observed('Closed Oracle LOB archive returns a deterministic native record stream on replay')

    native_values={}
    for table,(_,kind) in variants.items():
        content='DBMS_LOB.SUBSTR(payload,20,1)'
        tail='DBMS_LOB.SUBSTR(payload,4,4997)'
        if kind=='BLOB':
            content=f'RAWTOHEX({content})'
            tail=f'RAWTOHEX({tail})'
        projection=(f"""id||'|'||CASE WHEN payload IS NULL THEN 'NULL' ELSE
                    TO_CHAR(DBMS_LOB.GETLENGTH(payload))||'|'||CASE WHEN id=5 THEN {tail}
                    ELSE {content} END END""")
        select=sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
            SELECT 'OLD|'||{projection} FROM rivo_app.{table} AS OF SCN {start} ORDER BY id;
            SELECT 'NEW|'||{projection} FROM rivo_app.{table} ORDER BY id;""",checked=False)
        native_values[table]={
            'rows':[row.strip() for row in select.stdout.splitlines() if row.lstrip().startswith(('OLD|','NEW|'))],
            'error':[row for row in select.stdout.splitlines() if row.startswith('ORA-')],
            'exitCode':select.returncode,
        }
    (output/'native-lob-flashback.json').write_text(json.dumps(native_values,indent=2)+'\n')
    for table,(_,kind) in variants.items():
        old,new,old_tail,new_tail=(('001122FF','CA00FFBE','41414141','414100FF') if kind=='BLOB'
                                  else ('clob-old','cXYb-final','AAAA','AAXY'))
        assert native_values[table]['exitCode']==0,native_values[table]
        assert native_values[table]['rows']==[
            f'OLD|1|{len(old)//2 if kind=="BLOB" else len(old)}|{old}',
            'OLD|2|0|','OLD|3|NULL','OLD|4|NULL',f'OLD|5|5000|{old_tail}',
            f'NEW|1|{len(new)//2 if kind=="BLOB" else len(new)}|{new}',
            'NEW|3|0|','NEW|4|NULL',f'NEW|5|5000|{new_tail}',
        ],native_values[table]
    observed('Oracle Flashback distinguishes real LOB bytes, empty values and SQL NULL under both storage modes')
    if verify_preflight is not None:
        refusals={}
        for table,(mode,_) in variants.items():
            expected=('ORACLE_SECUREFILES_LOB_UNDO_UNAVAILABLE' if mode=='SECUREFILE'
                      else 'ORACLE_BASICFILES_LOB_REQUIRES_PROFILE')
            result=verify_preflight(table,start,end)
            assert result.returncode and expected in result.stderr,(table,result.stderr)
            refusals[table]=expected
        (output/'native-lob-preflight.json').write_text(json.dumps(refusals,indent=2)+'\n')
        observed('The restricted Oracle source role receives the expected BasicFiles and SecureFiles preflight errors')


def seed_savepoint_tables(sql):
    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
        CREATE TABLE rivo_app.rivo_savepoint_rows (id NUMBER(12) PRIMARY KEY, note VARCHAR2(60));
        CREATE TABLE rivo_app.rivo_savepoint_keyless (note VARCHAR2(60));
        ALTER TABLE rivo_app.rivo_savepoint_rows ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
        ALTER TABLE rivo_app.rivo_savepoint_keyless ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
        GRANT SELECT, FLASHBACK ON rivo_app.rivo_savepoint_rows TO C##RIVO_PROBE;
        GRANT SELECT, FLASHBACK ON rivo_app.rivo_savepoint_keyless TO C##RIVO_PROBE;""")
    sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
        INSERT INTO rivo_app.rivo_savepoint_rows VALUES (1,'initial');
        INSERT INTO rivo_app.rivo_savepoint_rows VALUES (2,'move-restored');
        INSERT INTO rivo_app.rivo_savepoint_rows VALUES (3,'delete-restored');
        INSERT INTO rivo_app.rivo_savepoint_keyless VALUES ('duplicate');
        INSERT INTO rivo_app.rivo_savepoint_keyless VALUES ('duplicate');
        INSERT INTO rivo_app.rivo_savepoint_keyless VALUES ('untouched');
        COMMIT;""")


def savepoint_evidence(sql, output, observed, review):
    tables=['RIVO_APP.RIVO_SAVEPOINT_ROWS','RIVO_APP.RIVO_SAVEPOINT_KEYLESS']

    def evidence(name, content):
        (output/('savepoint-'+name+'.json')).write_text(json.dumps(content,indent=2)+'\n')

    def snapshot(at, *, after_ddl=False):
        result=sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
            SELECT 'ROW|'||id||'|'||note FROM rivo_app.rivo_savepoint_rows AS OF SCN {at} ORDER BY id;
            SELECT 'KEYLESS|'||note||'|'||COUNT(*) FROM rivo_app.rivo_savepoint_keyless AS OF SCN {at}
                GROUP BY note ORDER BY note;""",checked=False)
        if after_ddl and result.returncode and 'ORA-01466' in result.stdout:
            return None
        assert result.returncode==0,(at,result.stdout,result.stderr)
        return [line.strip() for line in result.stdout.splitlines() if line.strip().startswith(('ROW|','KEYLESS|'))]

    def flashback_baseline():
        scn=sql('SELECT current_scn FROM v$database;').stdout.strip()
        assert scn.isdecimal()
        data=snapshot(scn,after_ddl=True)
        return (scn,data) if data else None

    start,baseline=required(flashback_baseline,'Savepoint Flashback anchor after fixture DDL',30)
    assert baseline==['ROW|1|initial','ROW|2|move-restored','ROW|3|delete-restored',
                      'KEYLESS|duplicate|2','KEYLESS|untouched|1'],baseline
    sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
        INSERT INTO rivo_app.rivo_savepoint_rows VALUES (4,'prefix-kept');
        SAVEPOINT outer_step;
        UPDATE rivo_app.rivo_savepoint_rows SET note='first-unsaved' WHERE id=1;
        SAVEPOINT inner_step;
        UPDATE rivo_app.rivo_savepoint_rows SET note='second-unsaved' WHERE id=1;
        DELETE FROM rivo_app.rivo_savepoint_rows WHERE id=3;
        DELETE FROM rivo_app.rivo_savepoint_keyless WHERE note='duplicate' AND ROWNUM=1;
        ROLLBACK TO inner_step;
        UPDATE rivo_app.rivo_savepoint_rows SET id=20,note='move-unsaved' WHERE id=2;
        INSERT INTO rivo_app.rivo_savepoint_rows VALUES (98,'insert-unsaved');
        INSERT INTO rivo_app.rivo_savepoint_keyless VALUES ('keyless-unsaved');
        ROLLBACK TO outer_step;
        UPDATE rivo_app.rivo_savepoint_rows SET note='retained-after' WHERE id=1;
        DELETE FROM rivo_app.rivo_savepoint_keyless WHERE note='duplicate' AND ROWNUM=1;
        INSERT INTO rivo_app.rivo_savepoint_keyless VALUES ('retained-new');
        COMMIT;""")
    middle=sql('SELECT current_scn FROM v$database;').stdout.strip()
    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
        UPDATE rivo_app.rivo_savepoint_rows SET note='full-rollback-sentinel' WHERE id=2;
        INSERT INTO rivo_app.rivo_savepoint_rows VALUES (99,'full-rollback-insert');
        ROLLBACK;
        INSERT INTO rivo_app.rivo_savepoint_rows VALUES (5,'tail-kept');
        COMMIT;""")
    end=sql('SELECT current_scn FROM v$database;').stdout.strip()
    assert all(scn.isdecimal() for scn in (start,middle,end)) and int(start)<int(middle)<int(end)
    sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')

    table_scope="""seg_owner='RIVO_APP' AND table_name IN ('RIVO_SAVEPOINT_ROWS','RIVO_SAVEPOINT_KEYLESS')
                   AND src_con_name='FREEPDB1'"""
    def rows(condition, *, committed_only=True):
        query=f"""
            SET LONG 32767 LONGCHUNKSIZE 32767
            SELECT JSON_OBJECT('table' VALUE table_name, 'operation' VALUE operation,
                'scn' VALUE TO_CHAR(scn), 'startScn' VALUE TO_CHAR(start_scn), 'commitScn' VALUE TO_CHAR(commit_scn),
                'xid' VALUE RAWTOHEX(xid), 'rollback' VALUE rollback, 'rowId' VALUE row_id,
                'rsId' VALUE rs_id, 'ssn' VALUE ssn, 'sequence' VALUE sequence#,
                'ubaFile' VALUE ubafil, 'ubaBlock' VALUE ubablk, 'ubaRecord' VALUE ubarec, 'ubaSequence' VALUE ubasqn,
                'object' VALUE data_obj#, 'status' VALUE status, 'continues' VALUE csf,
                'redo' VALUE sql_redo, 'undo' VALUE sql_undo NULL ON NULL RETURNING CLOB)
            FROM v$logmnr_contents WHERE {condition}
            ORDER BY commit_scn,rawtohex(xid),scn,rs_id,ssn;
        """
        result=mine_archive(sql,start,end,query,committed_only=committed_only)
        return [json.loads(line) for line in result.stdout.splitlines() if line.lstrip().startswith('{')]

    committed=rows(table_scope)
    repeated=rows(table_scope)
    evidence('committed-archive',committed)
    evidence('committed-replay',repeated)
    assert committed and committed==repeated
    observed('The closed Oracle archive produces the same savepoint records on repeated reads')
    unfiltered=rows(table_scope,committed_only=False)
    evidence('unfiltered-archive',unfiltered)
    assert any('full-rollback-sentinel' in (record['redo'] or '') for record in unfiltered)
    assert all('full-rollback-sentinel' not in ((record['undo'] or '')+(record['redo'] or ''))
               and 'full-rollback-insert' not in ((record['undo'] or '')+(record['redo'] or ''))
               for record in committed)
    observed('The committed-only archive excludes the separate fully rolled back transaction')

    prefix={record['xid'] for record in committed if 'prefix-kept' in (record['redo'] or '')}
    suffix={record['xid'] for record in committed if 'tail-kept' in (record['redo'] or '')}
    assert len(prefix)==len(suffix)==1 and prefix.isdisjoint(suffix)
    mixed_xid=next(iter(prefix))
    assert len(mixed_xid)==16 and all(digit in '0123456789ABCDEF' for digit in mixed_xid)
    transactions=rows(f"RAWTOHEX(xid)='{mixed_xid}'")
    evidence('mixed-xid-archive',transactions)
    assert transactions and all(record['xid']==mixed_xid for record in transactions)
    mixed=[record for record in committed if record['xid']==mixed_xid]
    raw_mixed=[record for record in unfiltered if record['xid']==mixed_xid]
    assert len(mixed)==4 and all(record['rollback']==record['status']==record['continues']==0 for record in mixed)
    assert len(raw_mixed)==18 and sum(record['rollback']==1 for record in raw_mixed)==7,raw_mixed
    assert all(record['undo'] is None for record in raw_mixed if record['rollback']==1)
    for value in ('first-unsaved','second-unsaved','move-unsaved','insert-unsaved','keyless-unsaved'):
        assert any(value in (record['redo'] or '') for record in raw_mixed)
        assert all(value not in ((record['redo'] or '')+(record['undo'] or '')) for record in mixed)
    observed('Committed-only LogMiner removes seven canceled changes and their seven incomplete compensation records')

    snapshots={scn:snapshot(scn) for scn in (start,middle,end)}
    evidence('flashback',snapshots)
    assert snapshots[start]==baseline,snapshots
    retained=['ROW|1|retained-after','ROW|2|move-restored','ROW|3|delete-restored','ROW|4|prefix-kept']
    keyless=['KEYLESS|duplicate|1','KEYLESS|retained-new|1','KEYLESS|untouched|1']
    assert snapshots[middle]==retained+keyless and snapshots[end]==retained+['ROW|5|tail-kept']+keyless,snapshots
    observed('Flashback proves the surviving same-row update, restored primary key, delete and keyless multiplicities')

    preview={}
    for name,lower,upper in [('mixed',start,middle),('tail',middle,end)]:
        result=review(tables,lower,upper)
        preview[name]={'exitCode':result.returncode}
        if result.returncode==0:
            preview[name]['decoded']=json.loads(result.stdout)['archiveWindow']['decoded']
        else:
            preview[name]['error']=next((line.strip().split(': ')[-1]
                                          for line in result.stderr.splitlines() if 'ORACLE_' in line),'UNKNOWN')
    evidence('product-preflight',preview)
    assert preview['mixed']['exitCode']==0,preview
    assert preview['mixed']['decoded']['committedTransactions']==1,preview
    assert preview['mixed']['decoded']['operations']=={'INSERT':2,'UPDATE':1,'DELETE':1},preview
    assert preview['tail']['exitCode']==0,preview
    assert preview['tail']['decoded']['committedTransactions']==1,preview
    assert preview['tail']['decoded']['operations']=={'INSERT':1},preview
    observed('The exact product probe decodes only four surviving changes and one independently selected clean commit')


def seed_native_json(sql):
    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
        CREATE TABLE rivo_app.rivo_native_jr (id NUMBER(12) PRIMARY KEY, payload JSON, note VARCHAR2(50));
        CREATE TABLE rivo_app.rivo_native_jk (tag VARCHAR2(20), payload JSON);
        CREATE TABLE rivo_app.rivo_json_control (token VARCHAR2(30) PRIMARY KEY);
        GRANT SELECT, FLASHBACK ON rivo_app.rivo_native_jr TO C##RIVO_PROBE;
        GRANT SELECT, FLASHBACK ON rivo_app.rivo_native_jk TO C##RIVO_PROBE;
        GRANT SELECT, FLASHBACK ON rivo_app.rivo_json_control TO C##RIVO_PROBE;""")
    supplemental={}
    for table in ('RIVO_NATIVE_JR','RIVO_NATIVE_JK','RIVO_JSON_CONTROL'):
        result=sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
            ALTER TABLE rivo_app.{table} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;""",checked=False)
        supplemental[table]={'exitCode':result.returncode,'errors':oracle_errors(result)}
    assert supplemental['RIVO_JSON_CONTROL']['exitCode']==0,supplemental
    sql(r"""ALTER SESSION SET CONTAINER=FREEPDB1;
        INSERT INTO rivo_app.rivo_native_jr VALUES
            (1,JSON('{"z":"caf\u00e9 \ud83d\ude00","n":9007199254740993,"a":[true,null,0.125]}'),'base');
        INSERT INTO rivo_app.rivo_native_jr VALUES(2,NULL,'sql-null');
        INSERT INTO rivo_app.rivo_native_jr VALUES(3,JSON('null'),'json-null');
        INSERT INTO rivo_app.rivo_native_jr VALUES(4,JSON_SCALAR(DATE '2024-02-29'),'typed-date');
        INSERT INTO rivo_app.rivo_native_jr VALUES(5,JSON_SCALAR(HEXTORAW('00FF')),'typed-binary');
        INSERT INTO rivo_app.rivo_native_jk VALUES('duplicate',JSON('{"counter":5,"nil":null}'));
        INSERT INTO rivo_app.rivo_native_jk VALUES('duplicate',JSON('{"counter":5,"nil":null}'));
        COMMIT;""")
    return supplemental


def oracle_errors(result):
    return [line.strip() for line in (result.stdout+'\n'+result.stderr).splitlines()
            if line.lstrip().startswith(('ORA-','SP2-'))]


def native_json_evidence(options, sql, pdb_service, environment, observed, review, supplemental):
    keyed='RIVO_NATIVE_JR'
    keyless='RIVO_NATIVE_JK'
    control='RIVO_JSON_CONTROL'

    def evidence(name, content):
        (options.output/f'native-json-{name}.json').write_text(json.dumps(content,indent=2)+'\n')

    evidence('supplemental',supplemental)
    data_types=sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
        SELECT table_name||'|'||column_name||'|'||data_type FROM all_tab_cols
        WHERE owner='RIVO_APP' AND table_name IN ('RIVO_NATIVE_JR','RIVO_NATIVE_JK')
          AND column_name='PAYLOAD' ORDER BY table_name;""").stdout.splitlines()
    assert [line.strip() for line in data_types if '|' in line]==[
        'RIVO_NATIVE_JK|PAYLOAD|JSON','RIVO_NATIVE_JR|PAYLOAD|JSON']

    def current_scn():
        scn=sql('SELECT current_scn FROM v$database;').stdout.strip()
        assert scn.isdecimal()
        return scn

    def flashback_ready():
        scn=current_scn()
        check=sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
            SELECT 'KEYED|'||COUNT(*) FROM rivo_app.{keyed} AS OF SCN {scn};
            SELECT 'KEYLESS|'||COUNT(*) FROM rivo_app.{keyless} AS OF SCN {scn};""",checked=False)
        if check.returncode and 'ORA-01466' in check.stdout:
            return None
        assert check.returncode==0,oracle_errors(check)
        assert [line.strip() for line in check.stdout.splitlines() if '|' in line]==['KEYED|5','KEYLESS|2']
        return scn

    build=sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
        EXEC SYS.DBMS_LOGMNR_D.BUILD(OPTIONS=>SYS.DBMS_LOGMNR_D.STORE_IN_REDO_LOGS)
        SELECT 'DICT|'||MAX(start_scn) FROM SYS.DBA_LOGMNR_DICTIONARY_BUILDLOG;""",checked=False)
    dictionary_scn=next((line.strip().split('|')[1] for line in build.stdout.splitlines()
                         if line.lstrip().startswith('DICT|')),None)
    dictionary={'exitCode':build.returncode,'errors':oracle_errors(build),'startScn':dictionary_scn}
    evidence('pdb-dictionary',dictionary)
    positions={'baseline':required(flashback_ready,'Native JSON Flashback anchor after DDL',30)}
    sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
    changes={
        'insert':"""
            INSERT INTO rivo_app.rivo_native_jr VALUES(6,JSON('{"inserted":[1,true,null]}'),'inserted');
            INSERT INTO rivo_app.rivo_native_jr VALUES(7,
                JSON(TO_CLOB('{"pad":"')||RPAD('x',3500,'x')||RPAD('x',3500,'x')||'","tail":"native-end"}'),
                'large');
            INSERT INTO rivo_app.rivo_native_jk VALUES('inserted',JSON('false'));""",
        'replace':"""
            UPDATE rivo_app.rivo_native_jr SET payload=JSON('{"replaced":2.125,"old":null}') WHERE id=1;
            UPDATE rivo_app.rivo_native_jr SET payload=JSON('null') WHERE id=2;
            UPDATE rivo_app.rivo_native_jr SET payload=NULL WHERE id=3;
            UPDATE rivo_app.rivo_native_jr SET note='scalar-only' WHERE id=5;
            UPDATE rivo_app.rivo_native_jk SET payload=JSON('true') WHERE tag='inserted';""",
        'path-update':"""
            UPDATE rivo_app.rivo_native_jr
                SET payload=JSON_TRANSFORM(payload, SET '$.inserted[0]'=19) WHERE id=6;
            UPDATE rivo_app.rivo_native_jr
                SET payload=JSON_TRANSFORM(payload, SET '$.tail'='path-edited') WHERE id=7;
            UPDATE rivo_app.rivo_native_jk
                SET payload=JSON_TRANSFORM(payload, SET '$.counter'=8) WHERE tag='duplicate' AND ROWNUM=1;""",
        'delete':"""
            DELETE FROM rivo_app.rivo_native_jr WHERE id IN (6,7);
            DELETE FROM rivo_app.rivo_native_jk WHERE tag='duplicate'
                AND JSON_VALUE(payload,'$.counter' RETURNING NUMBER)=5;""",
    }
    for step,statements in changes.items():
        sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
            {statements}
            INSERT INTO rivo_app.{control} VALUES('{step}');
            COMMIT;""")
        positions[step]=current_scn()
    end=current_scn()
    sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
    evidence('positions',positions)
    assert all(int(a)<int(b) for a,b in zip(positions.values(),list(positions.values())[1:]))

    def raw_rows(condition, *, committed_only=True):
        query=f"""
            SET LONG 32767 LONGCHUNKSIZE 32767
            SELECT JSON_OBJECT('owner' VALUE seg_owner, 'segment' VALUE seg_name, 'table' VALUE table_name,
                'object' VALUE data_obj#, 'pdb' VALUE src_con_name, 'operation' VALUE operation,
                'scn' VALUE TO_CHAR(scn), 'commitScn' VALUE TO_CHAR(commit_scn), 'xid' VALUE RAWTOHEX(xid),
                'rowId' VALUE row_id, 'rsId' VALUE rs_id, 'ssn' VALUE ssn, 'status' VALUE status,
                'continues' VALUE csf, 'rollback' VALUE rollback, 'info' VALUE info,
                'redo' VALUE sql_redo, 'undo' VALUE sql_undo NULL ON NULL RETURNING CLOB)
            FROM v$logmnr_contents WHERE {condition}
            ORDER BY commit_scn,RAWTOHEX(xid),scn,rs_id,ssn;
        """
        result=mine_archive(sql,positions['baseline'],end,query,committed_only=committed_only)
        return [json.loads(line) for line in result.stdout.splitlines() if line.lstrip().startswith('{')]

    xids={}
    markers=raw_rows(f"src_con_name='FREEPDB1' AND seg_owner='RIVO_APP' AND table_name='{control}'")
    for step in changes:
        selected=[row for row in markers if row['operation']=='INSERT' and f"'{step}'" in (row['redo'] or '')]
        assert len(selected)==1 and re.fullmatch('[0-9A-F]{16}',selected[0]['xid']),selected
        xids[step]=selected[0]['xid']
    assert len(set(xids.values()))==len(changes)
    evidence('markers',{'xids':xids,'rows':markers})
    scope='RAWTOHEX(xid) IN ('+','.join(f"'{xid}'" for xid in xids.values())+')'
    rows=raw_rows(scope)
    reproduced=raw_rows(scope)
    evidence('archive',rows)
    evidence('archive-replay',reproduced)
    assert rows and rows==reproduced
    evidence('archive-unfiltered',raw_rows(scope,committed_only=False))
    observed('Closed LogMiner reads preserve every marker XID and give the same archived record stream on replay')

    archived_json=[row for row in rows if row['table'] in (keyed,keyless)]
    assert {row['xid'] for row in archived_json}==set(xids.values())
    assert {row['table'] for row in archived_json}=={keyed,keyless}
    evidence('traditional-archive-shape',{
        'nativeRows':len(archived_json),
        'reportedUnsupported':sum(row['operation']=='UNSUPPORTED' and row['status']==2 and
                                  row['redo']==row['undo']=='Unsupported' for row in archived_json),
        'scalarInsertRows':sum(row['operation']=='INSERT' and row['status']==0 for row in markers),
    })

    def read_candidate(mode, prefix, table, column, function):
        qualified=f'{prefix}RIVO_APP.{table}.{column}'
        query=f"""
            SET LONG 32767 LONGCHUNKSIZE 32767
            SELECT JSON_OBJECT('operation' VALUE operation, 'xid' VALUE RAWTOHEX(xid),
                'rowId' VALUE row_id, 'rsId' VALUE rs_id, 'ssn' VALUE ssn,
                'redo' VALUE DBMS_LOGMNR.{function}(redo_value,'{qualified}'),
                'undo' VALUE DBMS_LOGMNR.{function}(undo_value,'{qualified}') NULL ON NULL RETURNING CLOB)
            FROM v$logmnr_contents
            WHERE {scope} AND seg_owner='RIVO_APP' AND table_name='{table}'
            ORDER BY commit_scn,scn,rs_id,ssn;
        """
        if mode=='root':
            result=mine_archive(sql,positions['baseline'],end,query,checked=False)
        else:
            result=sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
                BEGIN
                    SYS.DBMS_LOGMNR.START_LOGMNR(STARTSCN=>{dictionary_scn}, ENDSCN=>{end},
                        OPTIONS=>SYS.DBMS_LOGMNR.DDL_DICT_TRACKING+SYS.DBMS_LOGMNR.DICT_FROM_REDO_LOGS);
                END;
                /
                {query}
                EXEC SYS.DBMS_LOGMNR.END_LOGMNR
                """,checked=False)
        return {
            'exitCode':result.returncode,'errors':oracle_errors(result),
            'rows':[json.loads(line) for line in result.stdout.splitlines() if line.lstrip().startswith('{')],
        }

    def mine_pair(mode,prefix,table,column):
        return {entry:read_candidate(mode,prefix,table,column,function)
                for entry,function in (('presence','COLUMN_PRESENT'),('values','MINE_VALUE'))}

    def scalar_proven(pair):
        return pair['values']['exitCode']==pair['presence']['exitCode']==0 and (
            len(pair['values']['rows'])==len(pair['presence']['rows'])==len(changes) and
            {row['redo'] for row in pair['values']['rows']}==set(changes) and
            all(row['redo']==1 for row in pair['presence']['rows']))

    controls=[]
    selected=None
    for mode in ('pdb','root'):
        if mode=='pdb' and (build.returncode or not dictionary_scn or not dictionary_scn.isdecimal()):
            continue
        for prefix in ('FREEPDB1:',''):
            pair=mine_pair(mode,prefix,control,'TOKEN')
            supported=scalar_proven(pair)
            controls.append({'mode':mode,'prefix':prefix,'scalarConfirmed':supported,'result':pair})
            if supported and selected is None:
                selected=(mode,prefix)
    evidence('mine-controls',controls)
    candidates={}
    if selected is not None:
        candidates={table:mine_pair(*selected,table,'PAYLOAD') for table in (keyed,keyless)}
        observed('A known VARCHAR2 marker independently validates COLUMN_PRESENT and MINE_VALUE')
    evidence('mine-value',{'validatedControl':selected,'tables':candidates})
    refusals={}
    for table in (keyed,keyless):
        result=review([f'RIVO_APP.{table}'],positions['baseline'],end)
        code='ORACLE_REDO_COLUMN_TYPE_UNSUPPORTED'
        assert result.returncode and code in result.stderr,(table,result.stderr)
        refusals[table]=code
    evidence('refusals',refusals)
    observed('Current product preflight refuses native JSON tables and preserves the documented capture boundary')

    def sql_snapshot():
        helper=Path(__file__).resolve().parent/'oracle'/'NativeJsonFlashback.java'
        command=(options.java,'-cp',str(options.jdbc_driver.resolve()),str(helper),pdb_service,*positions.values())
        result=execute(*command,env=environment,checked=False)
        if result.returncode:
            (options.output/'native-json-jdbc-failure.log').write_text(result.stderr)
            result.check_returncode()
        output={}
        for line in result.stdout.splitlines():
            scn,table,row_id,key,kind,typed,serialized,raw_kind,raw=line.split('\t')
            def decode(value):
                return None if value=='-' else base64.b64decode(value,validate=True)
            text=decode(serialized)
            driver_text=decode(typed)
            raw_bytes=decode(raw)
            output.setdefault(scn,[]).append({
                'table':table,'rowId':row_id,'key':key,'kind':kind,
                'serialized':None if text is None else text.decode('utf-8'),
                'serializedSha256':None if text is None else hashlib.sha256(text).hexdigest(),
                'typedText':None if driver_text is None else driver_text.decode('utf-8'),
                'rawKind':raw_kind,'rawBase64':None if raw_bytes is None else raw,
            })
        return output

    snapshots=sql_snapshot()
    assert snapshots==sql_snapshot() and snapshots.keys()==set(positions.values())
    evidence('jdbc-flashback',snapshots)

    def value(record):
        text=record['serialized']
        return json.loads(text,parse_int=Decimal,parse_float=Decimal) if text is not None else None

    def typed_value(text):
        def number(token):
            return ('number',Decimal(token))
        return json.loads(text,parse_int=number,parse_float=number)

    for snapshot in snapshots.values():
        assert all((row['serialized'] is None)==(row['kind']=='SQL_NULL') for row in snapshot)
        for row in snapshot:
            if row['kind'] not in ('SQL_NULL','DATE','BINARY'):
                assert typed_value(row['typedText'])==typed_value(row['serialized']),row
    states={step:{record['key']:record for record in snapshots[scn] if record['table']==keyed}
            for step,scn in positions.items()}
    base=states['baseline']
    assert value(base['1'])=={'z':'café 😀','n':Decimal('9007199254740993'),'a':[True,None,Decimal('0.125')]}
    assert base['2']['kind']=='SQL_NULL' and base['2']['serialized'] is None
    assert base['3']['kind']=='NULL' and base['3']['serialized']=='null'
    assert base['4']['kind']=='DATE' and base['5']['kind']=='BINARY'
    assert value(states['insert']['6'])=={'inserted':[1,True,None]}
    assert value(states['insert']['7'])=={'pad':'x'*7000,'tail':'native-end'}
    assert value(states['replace']['1'])=={'replaced':Decimal('2.125'),'old':None}
    assert states['replace']['2']['kind']=='NULL' and states['replace']['3']['kind']=='SQL_NULL'
    assert value(states['path-update']['6'])=={'inserted':[19,True,None]}
    assert value(states['path-update']['7'])=={'pad':'x'*7000,'tail':'path-edited'}
    assert set(states['delete'])==set(base)
    for step,counters in [('baseline',[5,5]),('path-update',[5,8]),('delete',[8])]:
        duplicates=[value(record)['counter'] for record in snapshots[positions[step]]
                    if record['table']==keyless and record['key']=='duplicate']
        assert sorted(duplicates)==counters,duplicates
    observed('Restricted JDBC Flashback repeats exact serialized JSON bytes and preserves nulls, extended types and keyless values')

    comparisons=[]
    previous=positions['baseline']
    for step in changes:
        after=positions[step]
        before_rows={(row['table'],row['rowId']):row for row in snapshots[previous]}
        after_rows={(row['table'],row['rowId']):row for row in snapshots[after]}
        for identity in sorted(before_rows.keys()|after_rows.keys()):
            before_row=before_rows.get(identity)
            after_row=after_rows.get(identity)
            scalar_only=step=='replace' and identity[0]==keyed and after_row is not None and after_row['key']=='5'
            if before_row==after_row and not scalar_only:
                continue
            table,row_id=identity
            operation='INSERT' if before_row is None else 'DELETE' if after_row is None else 'UPDATE'
            records=[row for row in rows if (row['table'],row['rowId'],row['xid'],row['operation'])
                     ==(table,row_id,xids[step],operation)]

            def image_matches(side, expected):
                if expected is None or table not in candidates:
                    return None
                if len(records)!=1:
                    return False
                item=records[0]
                matched={}
                for entry in ('presence','values'):
                    for row in candidates[table][entry]['rows']:
                        if (row['xid'],row['rsId'],row['ssn'])==(item['xid'],item['rsId'],item['ssn']):
                            matched[entry]=row[side]
                if matched.get('presence')!=1 or 'values' not in matched:
                    return False
                logged=matched['values']
                if expected['kind']=='SQL_NULL':
                    return logged is None
                if not isinstance(logged,str) or expected['kind'] in ('DATE','BINARY'):
                    return False
                try:
                    return typed_value(logged)==typed_value(expected['serialized'])
                except json.JSONDecodeError:
                    return False

            comparisons.append({
                'step':step,'table':table,'rowId':row_id,'key':(after_row or before_row)['key'],
                'xid':xids[step],'operation':operation,'scalarOnlyUpdate':scalar_only,
                'beforeKind':None if before_row is None else before_row['kind'],
                'afterKind':None if after_row is None else after_row['kind'],
                'beforeTextSha256':None if before_row is None else before_row['serializedSha256'],
                'afterTextSha256':None if after_row is None else after_row['serializedSha256'],
                'sqlRecords':[{'rsId':row['rsId'],'ssn':row['ssn'],'status':row['status'],
                               'continues':row['continues'],'rollback':row['rollback']} for row in records],
                'mineValueMatchesBefore':image_matches('undo',before_row),
                'mineValueMatchesAfter':image_matches('redo',after_row),
            })
        previous=after
    evidence('image-comparison',comparisons)
    assert len(comparisons)==14,comparisons


def raw_evidence(sql, output, observed):
    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
        CREATE TABLE rivo_app.rivo_raw_probe (id NUMBER(12) PRIMARY KEY, octets RAW(32));
        ALTER TABLE rivo_app.rivo_raw_probe ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;""")
    start = sql('SELECT current_scn FROM v$database;').stdout.strip()
    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
        INSERT INTO rivo_app.rivo_raw_probe VALUES(1,HEXTORAW('000AFF80'));
        INSERT INTO rivo_app.rivo_raw_probe VALUES(2,NULL);
        COMMIT;""")
    snapshot = sql('SELECT current_scn FROM v$database;').stdout.strip()
    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
        UPDATE rivo_app.rivo_raw_probe SET octets=HEXTORAW('00FF10') WHERE id=1;
        DELETE FROM rivo_app.rivo_raw_probe WHERE id=2;
        COMMIT;""")
    end = sql('SELECT current_scn FROM v$database;').stdout.strip()
    sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
    flashback = sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
        SELECT id||'|'||COALESCE(RAWTOHEX(octets),'NULL') FROM rivo_app.rivo_raw_probe AS OF SCN {snapshot} ORDER BY id;""").stdout.strip()
    assert flashback.splitlines() == ['1|000AFF80','2|NULL']
    archived = mine_archive(sql,start,end,"""
        SELECT operation||'|'||status||'|'||csf||'|'||sql_redo||'|'||sql_undo
        FROM v$logmnr_contents
        WHERE seg_owner='RIVO_APP' AND table_name='RIVO_RAW_PROBE' AND src_con_name='FREEPDB1'
          AND operation IN ('INSERT','UPDATE','DELETE','UNSUPPORTED')
        ORDER BY scn,rs_id,ssn;
    """).stdout
    rows=[line.strip().split('|',4) for line in archived.splitlines() if '|' in line]
    assert len(rows)==4 and all(row[1:3]==['0','0'] and len(row)==5 for row in rows), rows
    assert sorted(row[0] for row in rows)==['DELETE','INSERT','INSERT','UPDATE']
    assert any('00FF10' in row[3].upper() and '000AFF80' in row[4].upper() for row in rows if row[0]=='UPDATE')
    (output/'native-raw-redo.json').write_text(json.dumps({'flashback': flashback.splitlines(), 'archives': rows},indent=2)+'\n')
    observed('Native Oracle RAW redo and undo retain binary values, NULL, and the original Flashback image')


@contextmanager
def listener_failover(output, upstream):
    relay = Path(__file__).with_name('loopback-relay.py').resolve()
    with socket.socket() as a, socket.socket() as b:
        a.bind(('127.0.0.1',0))
        b.bind(('127.0.0.1',0))
        ports = (a.getsockname()[1], b.getsockname()[1])
    processes = {}

    def start(label, port):
        log = output/f'listener-{label}.log'
        with log.open('w') as stream:
            processes[label] = subprocess.Popen((sys.executable,str(relay),str(port),str(upstream)),
                                                stdout=stream,stderr=subprocess.STDOUT)
        required(lambda:'READY' in log.read_text(),f'Oracle listener relay {label}',10)

    def stop(label):
        child = processes.pop(label)
        child.kill()
        child.wait(timeout=10)

    try:
        start('a',ports[0])
        addresses = ','.join(f'127.0.0.1:{port}' for port in ports)
        def url(service):
            return (f'jdbc:oracle:thin:@//{addresses}/{service}'
                    '?failover=on&load_balance=off&transport_connect_timeout=2&retry_count=0')
        yield url('FREE'),url('FREEPDB1'),lambda:stop('a'),lambda:start('b',ports[1])
    finally:
        for label in list(processes):
            stop(label)


def oceanbase_oracle_sql_model(sql, observed):
    # Run shared Oracle SQL semantics on the Free engine as a model for the pending target dialect.
    owner = 'ALTER SESSION SET CONTAINER=FREEPDB1;\n'
    sql(owner+"""
        CREATE TABLE rivo_app.rivo_ob_model_rows (
            id NUMBER(12,0) PRIMARY KEY, amount NUMBER(38,5), note VARCHAR2(40 CHAR), octets RAW(16));
        CREATE TABLE rivo_app.rivo_ob_model_receipt (
            stream_seq NUMBER(19,0) PRIMARY KEY, transaction_id VARCHAR2(36 CHAR));
        INSERT INTO rivo_app.rivo_ob_model_rows VALUES (1,123456789012345678901234567890123.12345,'',HEXTORAW('0000FF80'));
        INSERT INTO rivo_app.rivo_ob_model_receipt VALUES (1,'original');
        COMMIT;
    """)
    shape = sql(owner+"""
        SELECT CASE WHEN amount=123456789012345678901234567890123.12345
                          AND note IS NULL AND RAWTOHEX(octets)='0000FF80'
                    THEN 'EXACT' ELSE 'DIFFERENT' END
          FROM rivo_app.rivo_ob_model_rows WHERE id=1;
    """).stdout.strip()
    assert shape == 'EXACT', shape
    observed('Oracle-compatible SQL model retains NUMBER and RAW exactly and exposes empty VARCHAR2 as SQL NULL')

    rejected = sql(owner+"""
        UPDATE rivo_app.rivo_ob_model_rows SET amount=2 WHERE id=1;
        INSERT INTO rivo_app.rivo_ob_model_receipt VALUES (1,'duplicate');
        COMMIT;
    """, checked=False)
    assert rejected.returncode != 0 and 'ORA-00001' in rejected.stdout+rejected.stderr
    kept = sql(owner+"""
        SELECT transaction_id||':'||(SELECT COUNT(*) FROM rivo_app.rivo_ob_model_rows
          WHERE id=1 AND amount=123456789012345678901234567890123.12345)
          FROM rivo_app.rivo_ob_model_receipt WHERE stream_seq=1;
    """).stdout.strip()
    assert kept == 'original:1', kept
    observed('Oracle-compatible SQL model rolls back a business update when the receipt primary key rejects a duplicate')

    ddl_boundary = sql(owner+"""
        INSERT INTO rivo_app.rivo_ob_model_rows VALUES (2,0,NULL,NULL);
        INSERT INTO rivo_app.rivo_ob_model_receipt VALUES (2,'before-ddl');
        CREATE INDEX rivo_app.rivo_ob_model_amount ON rivo_app.rivo_ob_model_rows(amount);
        ROLLBACK;
        SELECT transaction_id||':'||(SELECT COUNT(*) FROM rivo_app.rivo_ob_model_rows WHERE id=2)
          FROM rivo_app.rivo_ob_model_receipt WHERE stream_seq=2;
    """).stdout.strip()
    assert ddl_boundary == 'before-ddl:1', ddl_boundary
    observed('Oracle-compatible SQL model requires a separate DDL phase because CREATE INDEX commits prior DML')


def pipeline_profile(options, oracle, sql, root_service, pdb_service, environment, observed, listener_switch=None):
    target = oracle + '-pg'
    redis = oracle + '-redis'
    kafka = oracle + '-kafka'
    kafka_topic = 'rivomesh.oracle.parity'
    jetstream = oracle + '-jetstream'
    jetstream_name = 'RM_ORACLE_PARITY'
    jetstream_image = 'nats:2.11.8-alpine'
    rabbit = oracle + '-rabbit'
    rabbit_image = 'rabbitmq:4.3.8-alpine' if options.rabbit_stream else 'rabbitmq:4.1.4-alpine'
    rabbit_stream_name = 'oracle_events'
    classic = oracle + '-classic'
    pulsar = oracle + '-pulsar'
    artemis = oracle + '-artemis'
    rocket = oracle + '-rocketmq'
    nameserver = oracle + '-nameserver'
    pulsar_topic = 'persistent://public/default/rivomesh-oracle-parity'
    clickhouse = oracle + '-ch'
    mysql = oracle + ('-ob' if options.oceanbase_target else '-my')
    mysql_protocol_target = options.mysql_target or options.oceanbase_target
    mysql_name = 'OceanBase MySQL mode' if options.oceanbase_target else 'MySQL'
    kingbase = oracle + '-kb'
    gauss = oracle + '-gauss'
    gbase = oracle + '-gbase'
    dameng = oracle + '-dm'
    doris = oracle + '-doris'
    hive = oracle + '-hive'
    env = dict(environment, POSTGRES_PASSWORD=secrets.token_urlsafe(32), RM_ORACLE_TEST_TOKEN=secrets.token_urlsafe(32))
    if options.ddl_apply_column or options.credential_rotation:
        env['RM_ORACLE_TEST_VIEWER']=secrets.token_urlsafe(32)
    if options.rabbitmq or options.rabbit_stream:
        env['RM_RABBIT_PASSWORD'] = secrets.token_urlsafe(32)
        env['RABBITMQ_DEFAULT_PASS'] = env['RM_RABBIT_PASSWORD']
        env['RM_RABBIT_TEST_PASSWORD'] = env['RM_RABBIT_PASSWORD']
    if options.classic:
        env['RM_CLASSIC_ADMIN']=secrets.token_urlsafe(32)
        env['RM_CLASSIC_READER']=secrets.token_urlsafe(32)
    if options.artemis:
        env['RM_ARTEMIS_PASSWORD']=secrets.token_urlsafe(32)
        env['ARTEMIS_PASSWORD']=env['RM_ARTEMIS_PASSWORD']
    if options.clickhouse:
        env['CLICKHOUSE_PASSWORD']=secrets.token_hex(24)
    if options.mysql_target:
        env['MYSQL_ROOT_PASSWORD']=secrets.token_hex(24)
    if options.oceanbase_target:
        env['OB_TENANT_PASSWORD']='Ob8!'+secrets.token_hex(10)
    if options.kingbase_target:
        env['KINGBASE_FIXTURE_PASSWORD']='Kb!'+secrets.token_hex(12)
    if options.gauss_target:
        env['GS_PASSWORD']='Ri8!'+secrets.token_hex(12)
    if options.gbase8c_target:
        env['RM_ORACLE_GBASE_PASSWORD']='Ri8@'+secrets.token_hex(12)
    if options.dm_target:
        env['RM_PG_DM_PASSWORD']='Dm8!'+secrets.token_hex(10)
    if options.date_values or mysql_protocol_target or options.kingbase_target or options.gauss_target or options.gbase8c_target or options.dm_target or options.doris_target or options.hive_target:
        env['TZ'] = 'America/New_York'
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    platform = None
    dev = options.dev_container
    work = '/tmp/' + oracle
    secrets_args = ('-e', 'RM_ORACLE_TEST_TOKEN', '-e', 'RIVOMESH_ORACLE_PROBE_PASSWORD', '-e', 'POSTGRES_PASSWORD')
    dev_exec = ('docker', 'exec', *secrets_args, dev) if dev else None
    long_transaction = None
    output = options.output
    program = (options.java, '-cp', str(options.artifact.resolve()) + os.pathsep
               + str(options.jdbc_driver.resolve()), 'io.github.rivomesh.Main')

    def target_sql(statement, checked=True):
        return execute('docker','exec',target,'psql','-v','ON_ERROR_STOP=1','-U','postgres','-d','sync_test',
                       '-At','-c',statement,checked=checked).stdout.strip()

    def dm_sql(statement, checked=True):
        return execute(options.java,'-cp',str(options.artifact.resolve())+os.pathsep+str(dm_probe_classes),
                       'DmSourceTargetProbe',statement,env=env,checked=checked).stdout.strip()

    def doris_sql(statement, checked=True):
        return execute('docker','exec',doris,'mysql','--protocol=TCP','-h127.0.0.1','-P9030','-uroot',
                       '--skip-column-names','--batch','--raw','-e',statement,checked=checked).stdout.strip('\n')

    def hive_compose(*args, checked=True, timeout=120):
        return execute('docker','compose','-p',hive,'-f',str(hive_document),*args,
                       checked=checked,timeout=timeout)

    def hive_sql(statement, checked=True):
        return hive_compose('exec','-T','hive','beeline','--silent=true','--showHeader=false',
                            '--outputformat=tsv2','--nullemptystring=false','-u',
                            'jdbc:hive2://127.0.0.1:10000/default;auth=noSasl','-e',statement,
                            checked=checked).stdout.strip('\n')

    def analytics_values(query, namespace, stage):
        def raw(value):
            return base64.b64encode(bytes.fromhex(value)).decode()

        wide=Decimal('12345678901234567890123456.123456789012')
        keys=[(1,raw('000aff80' if stage==0 else '00ff10')),(2,'NULL')]
        keyless=[raw('0100ff')]*2+['NULL'] if stage==0 else [raw('0100ff' if stage==1 else 'ffff00')]
        types=[('A',wide,'2024-03-10 02:17:19')] if stage==0 else [('Z',wide,'NULL')]
        binary=[(raw('000aff80' if stage==0 else '81ff00'),1),(raw('000aff8020'),2)]
        if stage<2:
            types.append(('A ',Decimal(2),'NULL'))
        else:
            keys.append((3,raw('aa0080')))
            binary.append((raw('00ff10'),3))

        def rows(table, columns):
            result=query(f'SELECT {columns} FROM {namespace}.{table}',checked=False)
            return [line.split('\t') for line in result.splitlines()]

        return (sorted((int(row),value) for row,value in rows('RIVO_SYNC_RAW_ROWS',"ID,COALESCE(OCTETS,'NULL')"))==keys and
                sorted(row[0] for row in rows('RIVO_SYNC_RAW_KEYLESS',"COALESCE(OCTETS,'NULL')"))==sorted(keyless) and
                sorted((key,Decimal(value),date.replace('T',' ')) for key,value,date in
                       rows('RIVO_SYNC_MYSQL_TYPES',"CODE,AMOUNT,COALESCE(OCURRED,'NULL')"))==sorted(types) and
                sorted((key,int(value)) for key,value in rows('RIVO_SYNC_RAW_KEYS','OCTETS,ID'))==sorted(binary))

    def dm_types():
        rows=dm_sql("""
            SELECT "CODE","AMOUNT",TO_CHAR("OCURRED",'YYYY-MM-DD HH24:MI:SS')
            FROM "dm_copy"."RIVO_SYNC_MYSQL_TYPES" ORDER BY "CODE" """,checked=False).splitlines()
        normalized=[]
        for row in rows:
            code,amount,ocurred=row.split('|')
            normalized.append(code.encode().hex().upper()+'|'+amount+'|'+ocurred)
        return normalized

    def dm_binary_keys():
        rows=dm_sql("""
            SELECT "OCTETS","ID" FROM "dm_copy"."RIVO_SYNC_RAW_KEYS" """,checked=False).splitlines()
        return sorted((row.upper() for row in rows),key=lambda row:row.split('|',1)[0])

    def kb_sql(statement, checked=True):
        return execute('docker','exec',kingbase,'/home/kingbase/install/kingbase/bin/ksql',
                       '-U','system','-d','test','-p','54321','-At','-F','|','-c',statement,
                       checked=checked).stdout.strip()

    def gauss_sql(statement, checked=True):
        return execute('docker','exec','-i',gauss,'su','-','omm','-c',
                       'gsql -X -q -A -t -v ON_ERROR_STOP=1 -d sync_test',
                       stdin=statement+';\n',checked=checked).stdout.strip()

    def gbase_sql(statement, checked=True):
        return execute('docker','exec',gbase,'/opt/gbase8c/bin/gsql','-U','omm','-d','postgres',
                       '-At','-v','ON_ERROR_STOP=1','-c',statement,checked=checked).stdout.strip()

    def relation_types(query, schema):
        return query(f"""
            SELECT upper(encode(convert_to("CODE",'UTF8'),'hex')),"AMOUNT"::text,
                   COALESCE(TO_CHAR("OCURRED",'YYYY-MM-DD HH24:MI:SS'),'<NULL>')
            FROM {schema}."RIVO_SYNC_MYSQL_TYPES" ORDER BY encode(convert_to("CODE",'UTF8'),'hex')""",
                      checked=False).splitlines()

    def relation_binary_keys(query, schema):
        return query(f"""
            SELECT upper(encode("OCTETS",'hex')),"ID" FROM {schema}."RIVO_SYNC_RAW_KEYS"
            ORDER BY encode("OCTETS",'hex')""",checked=False).splitlines()

    def kb_types():
        return relation_types(kb_sql,'kb_copy')

    def kb_binary_keys():
        return relation_binary_keys(kb_sql,'kb_copy')

    def relational_values(query, schema, types, keys, keyless):
        return (relation_types(query,schema)==types and relation_binary_keys(query,schema)==keys and
                sorted(query(f"""SELECT COALESCE(upper(encode("OCTETS",'hex')),'<NULL>')
                             FROM {schema}."RIVO_SYNC_RAW_KEYLESS" """,checked=False).splitlines())==keyless)

    relational_targets={}
    if options.gauss_target:
        relational_targets['openGauss A mode']=(gauss_sql,'ga_copy','ga_meta','rm_sink_')
    if options.gbase8c_target:
        relational_targets['GBase 8c PG/UTF8']=(gbase_sql,'gb_copy','gb_meta','rm3_sink_')

    def mysql_sql(statement, checked=True):
        command = ('MYSQL_PWD="$OB_TENANT_PASSWORD" obclient -h127.0.0.1 -P2881 -uroot@test -NB -e "$1"'
                   if options.oceanbase_target else
                   'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql --protocol=TCP --host=127.0.0.1 -uroot -NB -e "$1"')
        return execute('docker','exec',mysql,'sh','-c',command,'sh',statement,checked=checked).stdout.strip()

    def mysql_types():
        return mysql_sql("""
            SELECT CONCAT(HEX(CODE),'|',AMOUNT,'|',IFNULL(DATE_FORMAT(OCURRED,'%Y-%m-%d %H:%i:%s'),'<NULL>'))
            FROM mysql_copy.RIVO_SYNC_MYSQL_TYPES ORDER BY HEX(CODE)""",checked=False).splitlines()

    def mysql_binary_keys():
        return mysql_sql('SELECT CONCAT(HEX(OCTETS),\'|\',ID) FROM mysql_copy.RIVO_SYNC_RAW_KEYS ORDER BY HEX(OCTETS)',
                         checked=False).splitlines()

    def mysql_keyless_raw():
        return mysql_sql("SELECT IFNULL(HEX(OCTETS),'<NULL>') FROM mysql_copy.RIVO_SYNC_RAW_KEYLESS",
                         checked=False).splitlines()

    def ch_sql(statement, checked=True):
        return execute('docker','exec',clickhouse,'sh','-c',
                       'clickhouse-client --user sync_test --password "$CLICKHOUSE_PASSWORD" --query "$1"',
                       'sh',statement,checked=checked).stdout.strip()

    def ch_raw_rows(table, keyed=False):
        value = "if(isNull(OCTETS),'<NULL>',lower(hex(assumeNotNull(OCTETS))))"
        selected = f"concat(toString(ID),'|',{value})" if keyed else value
        order = 'ID' if keyed else value
        return ch_sql(f'SELECT {selected} FROM ch_app.`{table}` ORDER BY {order}',checked=False).splitlines()

    def stop_platform(force=False):
        nonlocal platform
        if platform is None:
            return
        if platform.poll() is None:
            def terminate(kind):
                if dev:
                    execute('docker', 'exec', dev, 'bash', '-c',
                            'test -s "$1" && kill -s "$2" -- "-$(cat "$1")"', 'stop',
                            work + '/platform.pid', kind.name, checked=False)
                else:
                    os.killpg(platform.pid, kind)
            terminate(signal.SIGKILL if force else signal.SIGTERM)
            try:
                platform.wait(timeout=30)
            except subprocess.TimeoutExpired:
                terminate(signal.SIGKILL)
                platform.wait(timeout=10)
        platform = None

    def start_platform(config, filename):
        nonlocal platform
        if dev:
            command = (*dev_exec, 'setsid', '--wait', 'sh', '-c',
                       'echo $$ > "$1"; shift; exec "$@"', 'start', work + '/platform.pid',
                       'java', '-cp', '/app/rivomesh.jar:' + work + '/ojdbc.jar', 'io.github.rivomesh.Main',
                       'serve', work + '/' + config.name)
        else:
            command = (*program, 'serve', str(config))
        with (output/filename).open('w') as logs:
            platform = subprocess.Popen(command, env=env, stdout=logs, stderr=subprocess.STDOUT,
                                        start_new_session=True)

    def api(path, payload=None):
        if dev:
            flags = ('-H', 'Content-Type: application/json', '-H', 'X-Request-ID: oracle_' + secrets.token_hex(12),
                     '--data-binary', '@-') if payload is not None else ()
            result = execute('docker', 'exec', '-i', '-e', 'RM_ORACLE_TEST_TOKEN', dev, 'sh', '-c',
                             'exec curl -fsS --max-time 8 -H "Authorization: Bearer $RM_ORACLE_TEST_TOKEN" "$@"',
                             'curl', *flags, base + path, env=env, checked=False, timeout=15,
                             stdin=json.dumps(payload) if payload is not None else None)
            return json.loads(result.stdout) if result.returncode == 0 else {}
        headers = {'Authorization':'Bearer '+env['RM_ORACLE_TEST_TOKEN']}
        if payload is not None:
            headers.update({'Content-Type':'application/json','X-Request-ID':'oracle_'+secrets.token_hex(12)})
        request = urllib.request.Request(base+path,headers=headers,
                                         data=json.dumps(payload).encode() if payload is not None else None)
        try:
            timeout=150 if options.ddl_track_dictionary and path.endswith('/capture-recovery') else 10
            with opener.open(request,timeout=timeout) as response:
                return json.load(response)
        except (OSError,urllib.error.URLError):
            return {}

    def progress():
        return api('/api/tasks/oracle_native').get('status',{})

    def verify_credential_rotation(snapshots):
        task_route='/api/tasks/oracle_native'

        def request(method, suffix, payload, token='RM_ORACLE_TEST_TOKEN'):
            headers={'Authorization':'Bearer '+env[token],'Content-Type':'application/json',
                     'X-Request-ID':'oracle_'+secrets.token_hex(12)}
            interaction=urllib.request.Request(base+task_route+suffix, method=method, headers=headers,
                                               data=json.dumps(payload).encode() if payload is not None else None)
            try:
                with opener.open(interaction,timeout=15) as response:
                    return response.status,json.load(response)
            except urllib.error.HTTPError as failure:
                return failure.code,json.load(failure)

        def command(verb, expected='SUCCEEDED'):
            current=api(task_route)
            status,_=request('POST','/actions',{'action':verb,'expectedRevision':current['revision']})
            assert status==202,(verb,status)
            def completed():
                operations=api(task_route).get('operations',[])
                if operations and operations[-1]['action']==verb and operations[-1]['status']!='PENDING':
                    assert operations[-1]['status']==expected,(verb,operations[-1].get('code'))
                    return True
                return False
            required(completed,'the '+verb+' receipt')

        command('STOP')
        required(lambda:api(task_route).get('workerState')=='STOPPED','worker stops before credential rotation')
        checkpoint=progress()['sourcePosition']['payload']
        receipt_query='SELECT generation,stream_seq FROM copy_meta.rm_sink_job'
        receipt=target_sql(receipt_query)
        replacement='RmOracle_'+secrets.token_hex(12)
        sql(f'ALTER USER C##RIVO_PROBE IDENTIFIED BY "{replacement}" CONTAINER=ALL;')
        sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
            INSERT INTO rivo_app.rivo_orders VALUES(31,'committed during credential rotation');
            COMMIT;""")
        rotate()
        command('CHECK','FAILED')
        command('START')

        def credential_failure():
            task=api(task_route)
            status=task.get('status',{})
            return (task.get('workerErrorCode') or status.get('worker_error_code'))=='SOURCE_AUTHENTICATION_FAILED'
        required(credential_failure,'the Worker reports a structured source login failure')
        def retained_diagnostic():
            page=api(task_route+'/diagnostics?limit=20')
            if any(event.get('code')=='SOURCE_AUTHENTICATION_FAILED' for event in page.get('events',[])):
                return page
            return None
        events=required(retained_diagnostic,'the retained capture diagnostic')
        assert all(replacement not in json.dumps(event) for event in events['events'])
        command('STOP')
        required(lambda:api(task_route).get('workerState')=='STOPPED','worker stops before configuration save')
        status,_=request('GET','/configuration',None,token='RM_ORACLE_TEST_VIEWER')
        assert status==403
        status,document=request('GET','/configuration',None)
        assert status==200
        source_config=document['config']['source']['oracle']
        preserved=source_config['pdb']['password']
        assert isinstance(preserved,dict) and isinstance(source_config['root']['password'],dict)
        assert replacement not in json.dumps(document) and env['RIVOMESH_ORACLE_PROBE_PASSWORD'] not in json.dumps(document)
        source_config['root']['password']=replacement
        payload={'expectedRevision':document['revision'],'config':document['config']}
        status,preview=request('POST','/configuration/validate',payload)
        assert status==200 and not preview['migrationRequired'] and replacement not in json.dumps(preview)
        status,_=request('PUT','/configuration',payload)
        assert status==200
        assert target_sql(receipt_query)==receipt
        assert progress()['sourcePosition']['payload']==checkpoint
        command('CHECK')
        command('START')
        value_query='SELECT "NOTE" FROM copy_app."RIVO_ORDERS" WHERE "ID"=31'
        required(lambda:target_sql(value_query,checked=False)=='committed during credential rotation',
                 'the retained Oracle transaction is delivered after credential rotation')
        assert target_sql('SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')==snapshots
        required(lambda:int(progress().get('capture_scn','0'))>int(checkpoint['scn']),
                 'the original Oracle SCN advances')
        generation,sequence=receipt.split('|')
        later_generation,later_sequence=target_sql(receipt_query).split('|')
        assert later_generation==generation and int(later_sequence)>int(sequence)
        assert target_sql('SELECT COUNT(*) FROM copy_app."RIVO_ORDERS" WHERE "ID"=31')=='1'
        observed('Managed Oracle root credential rotation preserves the PDB credential, original snapshot and SCN history')

    def hive_cut(snapshot_count):
        status=progress()
        sub=next((item for item in status.get('subscriptions',[]) if item['id']=='hive'),None)
        if (not status.get('capture_scn') or status.get('phase')!='STREAMING'
                or status.get('completed_tables')!=snapshot_count or sub is None or sub['state']!='RUNNING'
                or sub['safeCoveredSequence']!=status['captured_sequence']):
            return None
        suffix=hashlib.sha256(b'oracle_native:hive').hexdigest()[:48]
        observed=hive_sql("SELECT id,hash FROM hive_meta.rm_hive_"+suffix+
                          " WHERE kind='RECEIPT' ORDER BY id").splitlines()
        receipts=set(observed)
        assert len(receipts)==len(observed),'Hive receipt was duplicated'
        return (status['sourcePosition'],receipts) if receipts else None

    def redis_events():
        raw = execute('docker','exec',redis,'redis-cli','--json','-2','-n','2','XRANGE','RM_ORACLE_PARITY','-','+').stdout
        records = []
        for position, fields in json.loads(raw):
            properties = dict(zip(fields[::2], fields[1::2]))
            event = json.loads(properties['body'])
            assert properties['rivomesh_event_id'] == event['id']
            records.append((position,event))
        return records

    def kafka_events():
        result=execute('docker','exec',kafka,'/opt/kafka/bin/kafka-console-consumer.sh',
                       '--bootstrap-server','127.0.0.1:9092','--topic',kafka_topic,'--partition','0',
                       '--offset','earliest','--timeout-ms','2000',
                       '--property','print.offset=true',checked=False,timeout=25)
        events=[]
        for line in result.stdout.splitlines():
            offset,body=line.split('\t',1)
            events.append((int(offset.removeprefix('Offset:')),json.loads(body)))
        assert [offset for offset,_ in events]==list(range(len(events)))
        return events

    def inspect_jetstream(operation):
        reader=Path(__file__).resolve().parent/'nats/JetStreamFixtureReader.java'
        return execute(options.java,'-cp',str(options.artifact.resolve()),str(reader),
                       jetstream_url,jetstream_name,operation,checked=False,timeout=25)

    def jetstream_events():
        result=inspect_jetstream('read')
        if result.returncode and re.search(r'\b10059\b',result.stderr):
            return []
        result.check_returncode()
        events=[json.loads(line) for line in result.stdout.splitlines()]
        assert [sequence for sequence,_ in events]==list(range(1,len(events)+1))
        assert len({event['id'] for _,event in events})==len(events)
        return events

    def rabbit_events():
        reader = Path(__file__).resolve().parent/'rabbit/ReplicatedRabbitAcceptance.java'
        queues = ['oracle_events.__schema', 'oracle_events.__transactions',
                  *('oracle_events.'+table.split('.')[1] for table in source_tables)]
        with tempfile.TemporaryDirectory(prefix='oracle-amqp-consumer-') as directory:
            receipt = Path(directory)/'deliveries.json'
            read = execute(options.java, '-cp', str(options.artifact.resolve()), str(reader), rabbit_port,
                           'STAGE', str(receipt), *queues, env=env, checked=False, timeout=30)
            if read.returncode and any(code in read.stderr for code in ('reply-code=404', 'Connection refused')):
                return []
            read.check_returncode()
            deliveries = json.loads(receipt.read_text())
        exact = {}
        for delivery in deliveries:
            raw = base64.b64decode(delivery['bodyBase64'], validate=True)
            assert raw == exact.setdefault(delivery['id'], raw), 'AMQP repeated an event ID with different bytes'
        events = [(identifier, json.loads(raw)) for identifier, raw in exact.items()]
        stage = {'SCHEMA':0, 'SNAPSHOT_BEGIN':1, 'SNAPSHOT_ROW':2, 'SNAPSHOT_END':3,
                 'BEGIN':0, 'ROW':1, 'COMMIT':2}
        events.sort(key=lambda item: (item[1].get('sequence') or 0, stage[item[1]['kind']],
                                      item[1].get('ordinal') or 0, item[0]))
        return events

    def rabbit_stream_probe(action):
        reader = Path(__file__).resolve().parent / 'rabbit/RabbitStreamFixture.java'
        return execute(options.java, '-cp', str(options.artifact.resolve()), str(reader), rabbit_port,
                       action, rabbit_stream_name, 'rabbit_fixture', env=env, checked=False, timeout=30)

    def rabbit_stream_events():
        result = rabbit_stream_probe('read')
        result.check_returncode()
        events = {}
        for line in result.stdout.splitlines():
            if not line.startswith('FIXTURE_EVENT '):
                continue
            raw = line.removeprefix('FIXTURE_EVENT ')
            identifier = json.loads(raw)['id']
            assert raw == events.setdefault(identifier, raw), 'Stream replay changed an existing event ID'
        return [(identifier, json.loads(raw)) for identifier, raw in events.items()]

    def rabbit_diagnostics(*command):
        return execute('docker','exec','-u','rabbitmq',rabbit,'rabbitmq-diagnostics','-q',*command,
                       checked=False)

    def rabbit_reachable():
        if rabbit_diagnostics('check_running').returncode != 0:
            return False
        try:
            with socket.create_connection(('127.0.0.1', int(rabbit_port)), timeout=2):
                return True
        except OSError:
            return False

    def classic_inspect(*arguments):
        reader=Path(__file__).resolve().parent/'classic/ClassicFixtureReader.java'
        return execute(options.java,'-cp',str(options.artifact.resolve()),str(reader),'127.0.0.1',
                       classic_wire_port,classic_admin_port,*arguments,env=env,checked=False,timeout=30)

    def classic_events():
        generation=target_sql("SELECT generation FROM copy_meta.rm_sink_job WHERE pipeline_id='oracle_native'",
                              checked=False)
        if not re.fullmatch(r'[0-9a-f-]{36}',generation):
            return []
        result=classic_inspect('oracle_native','classic',generation)
        result.check_returncode()
        records=[json.loads(line) for line in result.stdout.splitlines()]
        assert len({record[0][0] for record in records})==len(records)
        assert len({event['id'] for _,event in records})==len(records)
        return records

    def pulsar_reachable():
        try:
            with opener.open(pulsar_admin+'/admin/v2/namespaces/public/default',timeout=2) as response:
                return response.status==200
        except (OSError, urllib.error.URLError):
            return False

    def pulsar_events():
        reader=Path(__file__).resolve().parent/'pulsar/PulsarFixtureReader.java'
        result=execute(options.java,'-cp',str(options.artifact.resolve()),str(reader),
                       pulsar_url,pulsar_admin,pulsar_topic,timeout=45)
        records=[json.loads(line) for line in result.stdout.splitlines()]
        assert len({tuple(position[:2]) for position,_ in records})==len(records)
        assert len({event['id'] for _,event in records})==len(records)
        return records

    def artemis_inspect(*arguments):
        reader=Path(__file__).resolve().parent/'artemis/ArtemisFixtureReader.java'
        return execute(options.java,'-cp',str(options.artifact.resolve()),str(reader),'127.0.0.1',
                       artemis_port,*arguments,env=env,checked=False,timeout=30)

    def artemis_events():
        generation=target_sql("SELECT generation FROM copy_meta.rm_sink_job WHERE pipeline_id='oracle_native'",
                              checked=False)
        if not re.fullmatch(r'[0-9a-f-]{36}',generation):
            return []
        result=artemis_inspect('oracle_native','artemis',generation)
        result.check_returncode()
        records=[json.loads(line) for line in result.stdout.splitlines()]
        assert len({position[0] for position,_ in records})==len(records)
        assert len({event['id'] for _,event in records})==len(records)
        return records

    def rocket_inspect(*arguments):
        reader=Path(__file__).resolve().parent/'rocketmq/RocketFixtureReader.java'
        return execute(options.java,'-cp',str(options.artifact.resolve()),str(reader),
                       rocket_nameserver,*arguments,checked=False,timeout=30)

    def rocket_events():
        generation=target_sql("SELECT generation FROM copy_meta.rm_sink_job WHERE pipeline_id='oracle_native'",
                              checked=False)
        if not re.fullmatch(r'[0-9a-f-]{36}',generation):
            return []
        result=rocket_inspect('oracle_native','rocketmq',generation)
        result.check_returncode()
        records=[json.loads(line) for line in result.stdout.splitlines()]
        assert len({event['id'] for _,event in records})==len(records)
        return records

    def message_cut(read,kind,count):
        events=read()
        return events if sum(event['kind']==kind and (kind!='COMMIT' or event['totalChanges']>0)
                             for _,event in events)==count else None

    confirmed_targets={}
    if options.redis:
        confirmed_targets['Redis Streams']=redis_events
    if options.kafka:
        confirmed_targets['Kafka']=kafka_events
    if options.jetstream:
        confirmed_targets['JetStream']=jetstream_events
    if options.rabbitmq:
        confirmed_targets['RabbitMQ']=rabbit_events
    if options.classic:
        confirmed_targets['ActiveMQ Classic']=classic_events
    if options.pulsar:
        confirmed_targets['Pulsar']=pulsar_events
    if options.artemis:
        confirmed_targets['Artemis']=artemis_events
    if options.rocketmq:
        confirmed_targets['RocketMQ']=rocket_events

    def row_note():
        return target_sql('SELECT "NOTE" FROM copy_app."RIVO_ORDERS" WHERE "ID"=1',checked=False)

    def date_rows(table, key=False):
        value = """COALESCE(TO_CHAR("EVENT_AT",'YYYY-MM-DD HH24:MI:SS'),'<NULL>')"""
        column = '"ID"||\'|\'||'+value if key else value
        order = '"ID"' if key else '"EVENT_AT" NULLS LAST'
        return target_sql(f'SELECT {column} FROM copy_app."{table}" ORDER BY {order}',checked=False).splitlines()

    def virtual_rows(keyed=False, decimal=False):
        table='RIVO_SYNC_VIRTUAL_ROWS' if keyed else 'RIVO_SYNC_VIRTUAL_KEYLESS'
        columns = (('UNIT_PRICE','PRICE_FACTOR','LINE_VALUE','ADJUSTED_PRICE','PRICE_DIFFERENCE') if decimal
                   else ('AMOUNT','ADJUSTMENT','DERIVED','SUM_VALUE','DIFFERENCE','SCALED_SUM','PRODUCT_VALUE'))
        values="||'|'||".join(f"""COALESCE("{column}"::text,'<NULL>')"""
                              for column in columns)
        selected=f'''"ID"||'|'||{values}''' if keyed else values
        order='"ID"' if keyed else '"AMOUNT" NULLS LAST'
        return target_sql(f'SELECT {selected} FROM copy_app."{table}" ORDER BY {order}',checked=False).splitlines()

    def raw_rows(table, keyed=False):
        value = """COALESCE(encode("OCTETS",'hex'),'<NULL>')"""
        selected = f""" "ID"||'|'||{value} """ if keyed else value
        order = '"ID"' if keyed else value
        return target_sql(f'SELECT {selected} FROM copy_app."{table}" ORDER BY {order}',
                          checked=False).splitlines()

    def rotate():
        sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')

    source_tables = ['RIVO_APP.RIVO_ORDERS', 'RIVO_APP.RIVO_KEYLESS']
    if options.managed_image_journal:
        import oracle_image_journal
        write_images = oracle_image_journal.configure(sql,execute,options,pdb_service,environment)
        write_images('seed')
        rotate()
        source_tables.append(oracle_image_journal.TABLE)
    if options.character_pipeline:
        import oracle_character_evidence
        source_tables += [f'RIVO_APP.{table}' for table in oracle_character_evidence.TABLES]
    if options.text_json:
        sql(r"""ALTER SESSION SET CONTAINER=FREEPDB1;
            CREATE TABLE rivo_app.rivo_json_rows (
                id NUMBER(12) PRIMARY KEY,
                payload VARCHAR2(1000 BYTE) CHECK (payload IS JSON (STRICT WITH UNIQUE KEYS)),
                plain VARCHAR2(100 BYTE),
                CHECK (plain IS JSON (STRICT WITH UNIQUE KEYS)) DISABLE NOVALIDATE);
            CREATE TABLE rivo_app.rivo_json_keyless (
                "payload" VARCHAR2(100 BYTE) CHECK ("payload" IS JSON (STRICT WITH UNIQUE KEYS)));
            CREATE TABLE rivo_app.rivo_native_json (
                id NUMBER(12) PRIMARY KEY, payload JSON);
            CREATE TABLE rivo_app.rivo_json_key (
                payload VARCHAR2(100 BYTE) PRIMARY KEY
                    CHECK (payload IS JSON (STRICT WITH UNIQUE KEYS)));
            INSERT INTO rivo_app.rivo_json_rows VALUES
                (1,'{"name":"O''Brien","number":123456789012345678901,"where":"\u53f0\u5317"}','{value:12}');
            INSERT INTO rivo_app.rivo_json_rows VALUES (2,NULL,NULL);
            INSERT INTO rivo_app.rivo_json_rows VALUES (3,'null',NULL);
            INSERT INTO rivo_app.rivo_json_keyless VALUES ('{"value":7}');
            INSERT INTO rivo_app.rivo_json_keyless VALUES ('{"value":7}');
            COMMIT;
            GRANT SELECT, FLASHBACK ON rivo_app.rivo_json_rows TO C##RIVO_PROBE;
            GRANT SELECT, FLASHBACK ON rivo_app.rivo_json_keyless TO C##RIVO_PROBE;
            GRANT SELECT, FLASHBACK ON rivo_app.rivo_native_json TO C##RIVO_PROBE;
            GRANT SELECT, FLASHBACK ON rivo_app.rivo_json_key TO C##RIVO_PROBE;
            ALTER TABLE rivo_app.rivo_json_rows ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
            ALTER TABLE rivo_app.rivo_json_keyless ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;""")
        for invalid in ('{unquoted:1}', '{"same":1,"same":2}'):
            duplicate=sql(f"ALTER SESSION SET CONTAINER={options.pdb};\n"
                          f"INSERT INTO rivo_app.rivo_json_rows VALUES (99,'{invalid}',NULL);",checked=False)
            assert duplicate.returncode and 'ORA-02290' in duplicate.stdout
        observed('The active Oracle text constraint rejects lax syntax and duplicate object keys')
        rotate()
        source_tables += ['RIVO_APP.RIVO_JSON_ROWS', 'RIVO_APP.RIVO_JSON_KEYLESS']
    if options.date_values:
        sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
            CREATE TABLE rivo_app.rivo_date_rows (id NUMBER(12) PRIMARY KEY, event_at DATE);
            CREATE TABLE rivo_app.rivo_date_keyless (event_at DATE);
            INSERT INTO rivo_app.rivo_date_rows VALUES
                (1,TO_DATE('2024-02-29 15:17:19','YYYY-MM-DD HH24:MI:SS'));
            INSERT INTO rivo_app.rivo_date_rows VALUES (2,NULL);
            INSERT INTO rivo_app.rivo_date_keyless VALUES
                (TO_DATE('2024-03-10 02:17:19','YYYY-MM-DD HH24:MI:SS'));
            INSERT INTO rivo_app.rivo_date_keyless VALUES
                (TO_DATE('2024-03-10 03:17:19','YYYY-MM-DD HH24:MI:SS'));
            COMMIT;
            GRANT SELECT, FLASHBACK ON rivo_app.rivo_date_rows TO C##RIVO_PROBE;
            GRANT SELECT, FLASHBACK ON rivo_app.rivo_date_keyless TO C##RIVO_PROBE;
            ALTER TABLE rivo_app.rivo_date_rows ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
            ALTER TABLE rivo_app.rivo_date_keyless ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;""")
        rotate()
        source_tables += ['RIVO_APP.RIVO_DATE_ROWS','RIVO_APP.RIVO_DATE_KEYLESS']

    if options.virtual_columns:
        sql('''ALTER SESSION SET CONTAINER=FREEPDB1;
            CREATE TABLE rivo_app.rivo_sync_virtual_rows (
                id NUMBER(12) PRIMARY KEY, amount NUMBER(8), adjustment NUMBER(8),
                unit_price NUMBER(8,2), price_factor NUMBER(7,3),
                derived NUMBER(16,0) GENERATED ALWAYS AS (amount*2) VIRTUAL,
                sum_value NUMBER(16,0) GENERATED ALWAYS AS (amount+adjustment) VIRTUAL,
                difference NUMBER(16,0) GENERATED ALWAYS AS (amount-adjustment) VIRTUAL,
                scaled_sum NUMBER(16,0) GENERATED ALWAYS AS ((amount+adjustment)*3) VIRTUAL,
                product_value NUMBER(16,0) GENERATED ALWAYS AS (amount*adjustment) VIRTUAL,
                line_value NUMBER(15,5) GENERATED ALWAYS AS (unit_price*price_factor) VIRTUAL,
                adjusted_price NUMBER(11,3) GENERATED ALWAYS AS ((unit_price+price_factor)*3) VIRTUAL,
                price_difference NUMBER(10,3) GENERATED ALWAYS AS (unit_price-price_factor) VIRTUAL);
            CREATE TABLE rivo_app.rivo_sync_virtual_keyless (
                amount NUMBER(8), adjustment NUMBER(8),
                unit_price NUMBER(8,2), price_factor NUMBER(7,3),
                derived NUMBER(16,0) GENERATED ALWAYS AS (amount*2) VIRTUAL,
                sum_value NUMBER(16,0) GENERATED ALWAYS AS (amount+adjustment) VIRTUAL,
                difference NUMBER(16,0) GENERATED ALWAYS AS (amount-adjustment) VIRTUAL,
                scaled_sum NUMBER(16,0) GENERATED ALWAYS AS ((amount+adjustment)*3) VIRTUAL,
                product_value NUMBER(16,0) GENERATED ALWAYS AS (amount*adjustment) VIRTUAL,
                line_value NUMBER(15,5) GENERATED ALWAYS AS (unit_price*price_factor) VIRTUAL,
                adjusted_price NUMBER(11,3) GENERATED ALWAYS AS ((unit_price+price_factor)*3) VIRTUAL,
                price_difference NUMBER(10,3) GENERATED ALWAYS AS (unit_price-price_factor) VIRTUAL);
            CREATE TABLE rivo_app.rivo_sync_virtual_unsupported (
                amount NUMBER(12), derived NUMBER(16,0) GENERATED ALWAYS AS (ABS(amount)) VIRTUAL);
            ALTER TABLE rivo_app.rivo_sync_virtual_rows ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
            ALTER TABLE rivo_app.rivo_sync_virtual_keyless ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
            GRANT SELECT, FLASHBACK ON rivo_app.rivo_sync_virtual_rows TO C##RIVO_PROBE;
            GRANT SELECT, FLASHBACK ON rivo_app.rivo_sync_virtual_keyless TO C##RIVO_PROBE;
            GRANT SELECT, FLASHBACK ON rivo_app.rivo_sync_virtual_unsupported TO C##RIVO_PROBE;
            INSERT INTO rivo_app.rivo_sync_virtual_rows(id,amount,adjustment,unit_price,price_factor) VALUES(1,7,-2,0.10,-1.005);
            INSERT INTO rivo_app.rivo_sync_virtual_keyless(amount,adjustment,unit_price,price_factor) VALUES(3,2,3.10,2.125);
            INSERT INTO rivo_app.rivo_sync_virtual_keyless(amount,adjustment,unit_price,price_factor) VALUES(3,2,3.10,2.125);
            INSERT INTO rivo_app.rivo_sync_virtual_keyless(amount,adjustment,unit_price,price_factor) VALUES(4,1,-4.20,1.001);
            COMMIT;''')
        rotate()
        source_tables += ['RIVO_APP.RIVO_SYNC_VIRTUAL_ROWS','RIVO_APP.RIVO_SYNC_VIRTUAL_KEYLESS']

    if options.raw_values:
        sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
            CREATE TABLE rivo_app.rivo_sync_raw_rows (id NUMBER(12) PRIMARY KEY, octets RAW(32));
            CREATE TABLE rivo_app.rivo_sync_raw_keyless (octets RAW(16));
            INSERT INTO rivo_app.rivo_sync_raw_rows VALUES (1,HEXTORAW('000aff80'));
            INSERT INTO rivo_app.rivo_sync_raw_rows VALUES (2,NULL);
            INSERT INTO rivo_app.rivo_sync_raw_keyless VALUES (HEXTORAW('0100ff'));
            INSERT INTO rivo_app.rivo_sync_raw_keyless VALUES (HEXTORAW('0100ff'));
            INSERT INTO rivo_app.rivo_sync_raw_keyless VALUES (NULL);
            COMMIT;
            GRANT SELECT, FLASHBACK ON rivo_app.rivo_sync_raw_rows TO C##RIVO_PROBE;
            GRANT SELECT, FLASHBACK ON rivo_app.rivo_sync_raw_keyless TO C##RIVO_PROBE;
            ALTER TABLE rivo_app.rivo_sync_raw_rows ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
            ALTER TABLE rivo_app.rivo_sync_raw_keyless ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;""")
        rotate()
        source_tables += ['RIVO_APP.RIVO_SYNC_RAW_ROWS','RIVO_APP.RIVO_SYNC_RAW_KEYLESS']

    if mysql_protocol_target or options.kingbase_target or options.gauss_target or options.gbase8c_target or options.dm_target or options.doris_target or options.hive_target:
        sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
            CREATE TABLE rivo_app.rivo_sync_mysql_types
                (code VARCHAR2(20 CHAR) PRIMARY KEY, amount NUMBER(38,12) NOT NULL, ocurred DATE);
            CREATE TABLE rivo_app.rivo_sync_raw_keys (octets RAW(16) PRIMARY KEY, id NUMBER(12));
            INSERT INTO rivo_app.rivo_sync_mysql_types VALUES
                ('A',12345678901234567890123456.123456789012,
                 TO_DATE('2024-03-10 02:17:19','YYYY-MM-DD HH24:MI:SS'));
            INSERT INTO rivo_app.rivo_sync_mysql_types VALUES ('A ',2.000000000000,NULL);
            INSERT INTO rivo_app.rivo_sync_raw_keys VALUES (HEXTORAW('000aff80'),1);
            INSERT INTO rivo_app.rivo_sync_raw_keys VALUES (HEXTORAW('000aff8020'),2);
            ALTER TABLE rivo_app.rivo_sync_mysql_types ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
            ALTER TABLE rivo_app.rivo_sync_raw_keys ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
            GRANT SELECT, FLASHBACK ON rivo_app.rivo_sync_mysql_types TO C##RIVO_PROBE;
            GRANT SELECT, FLASHBACK ON rivo_app.rivo_sync_raw_keys TO C##RIVO_PROBE;
            COMMIT;""")
        rotate()
        source_tables += ['RIVO_APP.RIVO_SYNC_MYSQL_TYPES','RIVO_APP.RIVO_SYNC_RAW_KEYS']

    started=False
    started_redis=False
    started_kafka=False
    started_jetstream=False
    started_rabbit=False
    started_classic=False
    started_pulsar=False
    pulsar_volume=None
    started_artemis=False
    artemis_directory=None
    rocket_directory=None
    rocket_network=None
    started_nameserver=False
    started_rocket=False
    classic_directory=None
    jetstream_volume=None
    started_clickhouse=False
    started_mysql=False
    started_kingbase=False
    started_gauss=False
    started_gbase=False
    started_dameng=False
    started_doris=False
    hive_document=None
    ob_directory=None
    try:
        if options.hive_target:
            profile = Path(__file__).resolve().parent/'hive/hive-site.xml'
            data = ['metadata:/opt/hive/rivomesh-meta','warehouse:/opt/hive/data/warehouse',
                    str(profile)+':/opt/hive/conf/hive-site.xml:ro']
            image='apache/hive:4.0.1'
            hive_document=output/'hive-compose.json'
            hive_document.write_text(json.dumps(dict(
                services={
                    'hive_init':dict(image=image,user='root',volumes=data,entrypoint=['bash','-euc'],
                                     command=['chown -R hive:hive /opt/hive/rivomesh-meta /opt/hive/data/warehouse; '
                                              "su hive -s /bin/bash -c 'schematool -dbType derby -initSchema'"]),
                    'hive':dict(image=image,mem_limit='4g',cpus=3,volumes=data,ports=['127.0.0.1::10000'],
                                depends_on=dict(hive_init=dict(condition='service_completed_successfully')),
                                tmpfs=['/run/rivomesh-hive:rw,nosuid,nodev,noexec,size=64k,mode=1777'],
                                environment=dict(SERVICE_NAME='hiveserver2',IS_RESUME='true',HADOOP_HEAPSIZE='1536',
                                                 HADOOP_CLIENT_OPTS='-Xmx1536m',
                                                 HIVESERVER2_PID_DIR='/run/rivomesh-hive')),
                },
                volumes=dict(metadata={},warehouse={}),
            )))
            hive_compose('up','-d','hive',timeout=240)
            required(lambda:hive_sql('SELECT 1',checked=False)=='1','HiveServer2 available',240)
            hive_port=hive_compose('port','hive','10000').stdout.strip().rsplit(':',1)[1]
            (output/'hive-version.txt').write_text(hive_sql('SELECT version()')+'\n')
        if options.doris_target:
            execute('docker','run','--rm','-d','--name',doris,
                    '--label','io.github.rivomesh.test=oracle-source-target',
                    '-p','127.0.0.1::9030','-p','127.0.0.1::8040','--memory','7g','--cpus','3',
                    '-e','FE_HEAP=768m','-e','BE_HEAP=256m','-e','BE_CONFIG_EXTRA=mem_limit = 4g',
                    'apache/doris:all-in-one-4.1.3')
            started_doris=True
            required(lambda:doris_sql('SELECT 1',checked=False)=='1' and
                     '\ttrue\t' in doris_sql('SHOW BACKENDS',checked=False),'Doris target ready',180)
            doris_port,load_port=(execute('docker','port',doris,port+'/tcp').stdout.strip().rsplit(':',1)[1]
                                  for port in ('9030','8040'))
            (output/'doris-version.txt').write_text(doris_sql('SELECT VERSION()')+'\n')
        if options.dm_target:
            fixtures=Path(__file__).resolve().parent/'dm'
            dm_probe_classes=output/'dm-probe'
            dm_probe_classes.mkdir(exist_ok=True)
            execute(str(Path(options.java).with_name('javac')),'-cp',str(options.artifact.resolve()),
                    '-d',str(dm_probe_classes),str(fixtures/'DmSourceTargetProbe.java'))
            dm_env=dict(env,SYSDBA_PWD=env['RM_PG_DM_PASSWORD'],SYSAUDITOR_PWD=env['RM_PG_DM_PASSWORD'],
                        SYSSSO_PWD=env['RM_PG_DM_PASSWORD'])
            execute('docker','run','--rm','-d','--name',dameng,
                    '--label','io.github.rivomesh.test=oracle-source-target','-p','127.0.0.1::5236',
                    '--memory','2g','--cpus','2','-e','SYSDBA_PWD','-e','SYSAUDITOR_PWD','-e','SYSSSO_PWD',
                    '-e','UNICODE_FLAG=1','-e','CASE_SENSITIVE=1','-e','BLANK_PAD_MODE=1','-e','PAGE_SIZE=32',
                    '-e','BUFFER=128','-e','TIME_ZONE=+00:00',
                    '-v',str(fixtures/'start.sh')+':/fixture/start.sh:ro',
                    '-v',str(fixtures/'health.sh')+':/fixture/health.sh:ro',
                    '--entrypoint','/bin/bash','dm8:dm8_20250924_rev288894_HWarm_kylin10_64','/fixture/start.sh',
                    env=dm_env)
            started_dameng=True
            required(lambda:execute('docker','exec',dameng,'/bin/bash','/fixture/health.sh',checked=False).returncode==0,
                     'Dameng target ready',150)
            dm_port=execute('docker','port',dameng,'5236/tcp').stdout.strip().rsplit(':',1)[1]
            env['RIVOMESH_DM_PROBE_URL']=f'jdbc:dm://127.0.0.1:{dm_port}'
            (output/'dm-version.txt').write_text(dm_sql('--version')+'\n')
        if options.kingbase_target:
            fixture=Path(__file__).resolve().parent/'kingbase/start.sh'
            execute('docker','run','--rm','-d','--name',kingbase,
                    '--label','io.github.rivomesh.test=oracle-source-target','-p','127.0.0.1::54321',
                    '--memory','1500m','--cpus','2','--stop-signal','SIGINT',
                    '-e','DB_PASSWORD','-v',str(fixture)+':/fixture/start.sh:ro',
                    '--entrypoint','/bin/bash','kingbase_v009r001c001b0025_single_arm:v1','/fixture/start.sh',
                    env=dict(env,DB_PASSWORD=env['KINGBASE_FIXTURE_PASSWORD']))
            started_kingbase=True
            required(lambda:kb_sql('SELECT 1',checked=False)=='1','Kingbase target ready',120)
            kb_port=execute('docker','port',kingbase,'54321/tcp').stdout.strip().rsplit(':',1)[1]
            (output/'kingbase-version.txt').write_text(kb_sql('SELECT version()')+'\n')
        if options.gauss_target:
            execute('docker','run','--rm','-d','--name',gauss,
                    '--label','io.github.rivomesh.test=oracle-source-target','-p','127.0.0.1::5432',
                    '--memory','2600m','--shm-size','512m','--tmpfs','/var/lib/opengauss:rw,size=1536m',
                    '-e','GS_PASSWORD','-e','GS_DB=sync_test','-e','GS_USERNAME=sync_test',
                    '-e','GS_HOST_AUTH_METHOD=sha256','-e','OTHER_PG_CONF=password_encryption_type = 2',
                    'opengauss/opengauss-server:latest',env=env)
            started_gauss=True
            required(lambda:execute('docker','exec',gauss,'cat','/proc/1/comm',checked=False).stdout.strip()=='gaussdb'
                     and gauss_sql('SELECT 1',checked=False)=='1','openGauss target ready',120)
            gauss_port=execute('docker','port',gauss,'5432/tcp').stdout.strip().rsplit(':',1)[1]
            assert 'openGauss 7.0.0-RC3' in gauss_sql('SELECT VERSION()')
            assert gauss_sql('SHOW sql_compatibility')=='A'
            (output/'gauss-version.txt').write_text(gauss_sql('SELECT VERSION()')+'\n')
        if options.gbase8c_target:
            fixture=Path(__file__).resolve().parent/'gbase8c'
            execute('docker','run','--rm','-d','--name',gbase,'--pull','never',
                    '--label','io.github.rivomesh.test=oracle-source-target','-p','127.0.0.1::5432',
                    '--memory','2g','--cpus','2','--mount','type=volume,dst=/var/lib/gbase8c',
                    '--mount',f'type=bind,src={fixture}/start.sh,dst=/fixture/start.sh,readonly',
                    '--mount',f'type=bind,src={fixture}/health.sh,dst=/fixture/health.sh,readonly',
                    '-e','DB_PASSWORD','rivomesh-gbase8c-fixture:V6_S1.3.0B19',
                    env=dict(env,DB_PASSWORD=env['RM_ORACLE_GBASE_PASSWORD']))
            started_gbase=True
            required(lambda:execute('docker','exec',gbase,'/bin/bash','/fixture/health.sh',
                                    checked=False).returncode==0,'GBase 8c target ready',180)
            gbase_port=execute('docker','port',gbase,'5432/tcp').stdout.strip().rsplit(':',1)[1]
            gbase_version=gbase_sql('SELECT VERSION()')
            assert 'GBase8c' in gbase_version and 'B19' in gbase_version
            assert gbase_sql('SHOW sql_compatibility')=='PG' and gbase_sql('SHOW server_encoding')=='UTF8'
            (output/'gbase8c-version.txt').write_text(gbase_version+'\n')
        if mysql_protocol_target:
            if options.oceanbase_target:
                ob_directory=tempfile.TemporaryDirectory(prefix='oceanbase-data-',dir=output.resolve())
                execute('docker','run','--rm','-d','--name',mysql,
                        '--label','io.github.rivomesh.test=oracle-source-target','-p','127.0.0.1::2881',
                        '--memory','10g','--cpus','6','--mount',f'type=bind,src={ob_directory.name},dst=/root/ob',
                        '-e','MODE=mini','-e','OB_MEMORY_LIMIT=8G','-e','OB_SYSTEM_MEMORY=1G',
                        '-e','OB_TENANT_MEMORY_SIZE=3G','-e','OB_TENANT_LOG_DISK_SIZE=2G',
                        '-e','OB_TENANT_MIN_CPU=1','-e','OB_DATAFILE_SIZE=2G','-e','OB_LOG_DISK_SIZE=5G',
                        '-e','OB_TENANT_PASSWORD','oceanbase/oceanbase-ce:4.3.5.6-106000012026040916',env=env)
            else:
                execute('docker','run','--rm','-d','--name',mysql,
                        '--label','io.github.rivomesh.test=oracle-source-target','-p','127.0.0.1::3306',
                        '--tmpfs','/var/lib/mysql:rw,size=768m,mode=1777',
                        '-e','MYSQL_ROOT_PASSWORD','-e','MYSQL_ROOT_HOST=%','mysql:8.4',env=env)
            started_mysql=True
            required(lambda:mysql_sql('SELECT 1',checked=False)=='1',f'{mysql_name} target ready',240)
            internal_port='2881/tcp' if options.oceanbase_target else '3306/tcp'
            mysql_port=execute('docker','port',mysql,internal_port).stdout.strip().rsplit(':',1)[1]
            (output/'mysql-version.txt').write_text(mysql_sql('SELECT VERSION()')+'\n')
        if options.clickhouse:
            started_clickhouse=True
            execute('docker','run','--rm','-d','--name',clickhouse,
                    '--label','io.github.rivomesh.test=oracle-source-target','-p','127.0.0.1::8123',
                    '--tmpfs','/var/lib/clickhouse:rw,size=768m,mode=1777',
                    '-e','CLICKHOUSE_USER=sync_test','-e','CLICKHOUSE_PASSWORD',
                    '-e','CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1','clickhouse/clickhouse-server:25.8.33.6',env=env)
            required(lambda:ch_sql('SELECT 1',checked=False)=='1','ClickHouse target ready',60)
            ch_port=execute('docker','port',clickhouse,'8123/tcp').stdout.strip().rsplit(':',1)[1]
            observed_version=ch_sql('SELECT version()')
            (output/'clickhouse-version.txt').write_text(observed_version+'\n')
        if options.redis:
            execute('docker','run','--rm','-d','--name',redis,
                    '--label','io.github.rivomesh.test=oracle-source-target','-p','127.0.0.1::6379',
                    'redis:7.4.2-alpine','redis-server','--appendonly','yes','--appendfsync','always')
            started_redis=True
            required(lambda:execute('docker','exec',redis,'redis-cli','PING',checked=False).stdout.strip()=='PONG',
                     'Redis target ready',30)
            redis_port=execute('docker','port',redis,'6379/tcp').stdout.strip().rsplit(':',1)[1]
        if options.kafka:
            with socket.create_server(('127.0.0.1',0)) as reservation:
                kafka_port=reservation.getsockname()[1]
            execute('docker','run','--rm','-d','--name',kafka,
                    '--label','io.github.rivomesh.test=oracle-source-target',
                    '-p',f'127.0.0.1:{kafka_port}:9094','--memory','1200m',
                    '--tmpfs','/tmp/kafka-oracle-data:rw,size=640m,mode=1777',
                    '-e','KAFKA_HEAP_OPTS=-Xms256m -Xmx512m','-e','KAFKA_NODE_ID=1',
                    '-e','KAFKA_PROCESS_ROLES=broker,controller',
                    '-e','KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9093',
                    '-e','KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER',
                    '-e','KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL',
                    '-e','KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT',
                    '-e','KAFKA_LISTENERS=INTERNAL://:9092,EXTERNAL://:9094,CONTROLLER://127.0.0.1:9093',
                    '-e',f'KAFKA_ADVERTISED_LISTENERS=INTERNAL://127.0.0.1:9092,EXTERNAL://127.0.0.1:{kafka_port}',
                    '-e','KAFKA_AUTO_CREATE_TOPICS_ENABLE=false','-e','KAFKA_LOG_DIRS=/tmp/kafka-oracle-data',
                    '-e','KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1','-e','KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0',
                    'apache/kafka:4.1.2')
            started_kafka=True
            required(lambda:execute('docker','exec',kafka,'/opt/kafka/bin/kafka-topics.sh',
                                    '--bootstrap-server','127.0.0.1:9092','--list',
                                    checked=False,timeout=20).returncode==0,'Kafka target ready',90)
            version=execute('docker','exec',kafka,'/opt/kafka/bin/kafka-topics.sh','--version').stdout.strip()
            (output/'kafka-version.txt').write_text(version+'\n')
        if options.jetstream:
            with socket.create_server(('127.0.0.1',0)) as reservation:
                jetstream_port=reservation.getsockname()[1]
            execute('docker','run','-d','--name',jetstream,
                    '--label','io.github.rivomesh.test=oracle-source-target','--memory','256m',
                    '-p',f'127.0.0.1:{jetstream_port}:4222','--mount','type=volume,dst=/data',
                    jetstream_image,'nats-server','--jetstream','--store_dir','/data')
            started_jetstream=True
            jetstream_volume=execute('docker','inspect','--format',
                '{{range .Mounts}}{{if eq .Destination "/data"}}{{.Name}}{{end}}{{end}}',jetstream).stdout.strip()
            assert re.fullmatch('[a-f0-9]{64}',jetstream_volume)
            jetstream_url=f'nats://127.0.0.1:{jetstream_port}'
            required(lambda:inspect_jetstream('ready').returncode==0,'JetStream target ready',60)
            version=execute('docker','exec',jetstream,'nats-server','--version').stdout.strip()
            (output/'jetstream-version.txt').write_text(version+'\n')
        if options.rabbitmq or options.rabbit_stream:
            with socket.socket() as reservation:
                reservation.bind(('127.0.0.1',0))
                rabbit_port=str(reservation.getsockname()[1])
            rabbit_args = ['docker','run','-d','--name',rabbit,
                           '-p',f'127.0.0.1:{rabbit_port}:{5552 if options.rabbit_stream else 5672}',
                           '-e','RABBITMQ_DEFAULT_USER=rabbit_fixture','-e','RABBITMQ_DEFAULT_PASS',
                           '-e','RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=+S 2:2 +A 4',
                           '-e','RABBITMQ_CTL_ERL_ARGS=+S 1:1 +A 2']
            if options.rabbit_stream:
                native_config = output.resolve() / 'rabbit-stream.conf'
                native_config.write_text('stream.listeners.tcp.1 = 5552\nstream.advertised_host = 127.0.0.1\n'
                                         f'stream.advertised_port = {rabbit_port}\n')
                rabbit_args += ['-v', f'{native_config}:/etc/rabbitmq/rabbitmq.conf:ro', rabbit_image,
                                'sh','-ec','rabbitmq-plugins enable --offline rabbitmq_stream; exec rabbitmq-server']
            else:
                rabbit_args.append(rabbit_image)
            execute(*rabbit_args, env=env)
            started_rabbit=True
            required(rabbit_reachable,'RabbitMQ target reachable through its host port',60)
            if options.rabbit_stream:
                required(lambda:rabbit_stream_probe('prepare').returncode==0, 'Native Stream provisioned',60)
            version=rabbit_diagnostics('server_version')
            version.check_returncode()
            (output/'rabbit-version.txt').write_text(version.stdout.strip()+'\n')
        if options.classic:
            with socket.socket() as wire, socket.socket() as admin:
                wire.bind(('127.0.0.1',0))
                admin.bind(('127.0.0.1',0))
                classic_wire_port=str(wire.getsockname()[1])
                classic_admin_port=str(admin.getsockname()[1])
            classic_directory=tempfile.TemporaryDirectory(prefix='oracle-classic-',dir=output)
            origin=f'http://127.0.0.1:{classic_admin_port}'
            mounts=classic_fixture.configuration(Path(classic_directory.name),origin,env['RM_CLASSIC_ADMIN'],
                                                 env['RM_CLASSIC_READER'])
            volumes=[argument for mount in mounts for argument in ('-v',mount)]
            execute('docker','run','-d','--name',classic,'--memory','768m',
                    '-p',f'127.0.0.1:{classic_wire_port}:61616','-p',f'127.0.0.1:{classic_admin_port}:8161',
                    '-e','ACTIVEMQ_OPTS_MEMORY='+classic_fixture.MEMORY,
                    '--mount','type=volume,dst='+classic_fixture.CONTAINER_HOME+'/data',*volumes,classic_fixture.IMAGE)
            started_classic=True
            required(lambda:classic_inspect().stdout.strip()=='5.19.12','Classic KahaDB ready',90)
            (output/'classic-version.txt').write_text('5.19.12\n')
        if options.pulsar:
            with socket.create_server(('127.0.0.1',0)) as wire, socket.create_server(('127.0.0.1',0)) as admin:
                wire_port=wire.getsockname()[1]
                admin_port=admin.getsockname()[1]
            pulsar_url=f'pulsar://127.0.0.1:{wire_port}'
            pulsar_admin=f'http://127.0.0.1:{admin_port}'
            broker_environment=pulsar_fixture.environment('127.0.0.1',wire_port,admin_port)
            broker_env_args=[argument for key,value in broker_environment.items() for argument in ('-e',f'{key}={value}')]
            execute('docker','run','-d','--name',pulsar,'--memory',pulsar_fixture.MEMORY,
                    '--label','io.github.rivomesh.test=oracle-source-target',
                    '-p',f'127.0.0.1:{wire_port}:{wire_port}','-p',f'127.0.0.1:{admin_port}:{admin_port}',
                    '--mount','type=volume,dst='+pulsar_fixture.DATA,*broker_env_args,
                    pulsar_fixture.IMAGE,*pulsar_fixture.COMMAND)
            started_pulsar=True
            pulsar_volume=execute('docker','inspect','--format',
                '{{range .Mounts}}{{if eq .Destination "/pulsar/data"}}{{.Name}}{{end}}{{end}}',pulsar).stdout.strip()
            assert re.fullmatch('[a-f0-9]{64}',pulsar_volume)
            required(pulsar_reachable,'Pulsar persistent namespace ready',120)
        if options.artemis:
            with socket.create_server(('127.0.0.1',0)) as reservation:
                artemis_port=str(reservation.getsockname()[1])
            artemis_directory=tempfile.TemporaryDirectory(prefix='oracle-artemis-',dir=output)
            folder=Path(artemis_directory.name).resolve()
            journal=folder/'data'
            journal.mkdir()
            store=str(journal)+':'+artemis_fixture.DATA
            # Only this bounded fixture shares its disk with the disposable Oracle database.
            # Keep enough space for the journal while leaving the production policy untouched.
            assert shutil.disk_usage(journal).free >= 512*1024*1024
            configuration=folder/'broker.xml'
            source_config=artemis_fixture.BROKER_SETTINGS.read_text()
            disk_limit='<max-disk-usage>90</max-disk-usage>'
            assert source_config.count(disk_limit)==1
            configuration.write_text(source_config.replace(disk_limit,
                f'<max-disk-usage>{artemis_fixture.ORACLE_FIXTURE_DISK_LIMIT}</max-disk-usage>'))
            execute('docker','run','--rm','--user','0:0','-v',store,'--entrypoint','sh',
                    artemis_fixture.IMAGE,*artemis_fixture.INIT_COMMAND[1:])
            broker_env_args=[argument for key,value in artemis_fixture.ENVIRONMENT.items()
                             for argument in ('-e',f'{key}={value}')]
            execute('docker','run','-d','--name',artemis,'--memory',artemis_fixture.MEMORY,
                    '--label','io.github.rivomesh.test=oracle-source-target','-p',f'127.0.0.1:{artemis_port}:61616',
                    '-e','ARTEMIS_PASSWORD',*broker_env_args,'-v',store,
                    '-v',str(configuration)+':'+artemis_fixture.CONFIG+':ro',
                    artemis_fixture.IMAGE,'run',env=env)
            started_artemis=True
            required(lambda:artemis_inspect().returncode==0,'Artemis Core ready',120)
        if options.rocketmq:
            with socket.create_server(('127.0.0.1',0)) as reservation:
                broker_port=reservation.getsockname()[1]
            rocket_directory=tempfile.TemporaryDirectory(prefix='oracle-rocketmq-',dir=output)
            folder=Path(rocket_directory.name).resolve()
            journal=folder/'store'
            journal.mkdir()
            store=str(journal)+':'+rocket_fixture.DATA
            configuration=folder/'broker.properties'
            configuration.write_text(rocket_fixture.BROKER_SETTINGS.read_text().replace('brokerIP1=rocketbroker',
                'brokerIP1=127.0.0.1')+f'listenPort={broker_port}\n')
            execute('docker','run','--rm','--user','0:0','-v',store,'--entrypoint','sh',
                    rocket_fixture.IMAGE,*rocket_fixture.INIT_COMMAND[1:])
            rocket_network=rocket+'-net'
            execute('docker','network','create','--label','io.github.rivomesh.test=oracle-source-target',rocket_network)
            execute('docker','run','-d','--name',nameserver,'--memory','512m','--network',rocket_network,
                    '--network-alias','rocketnamesrv','-p','127.0.0.1::9876',
                    '-e','JAVA_OPT_EXT='+rocket_fixture.NAME_MEMORY,rocket_fixture.IMAGE,'sh','mqnamesrv')
            started_nameserver=True
            nameserver_port=execute('docker','port',nameserver,'9876/tcp').stdout.strip().rsplit(':',1)[1]
            rocket_nameserver='127.0.0.1:'+nameserver_port
            execute('docker','run','-d','--name',rocket,'--memory','800m','--network',rocket_network,
                    '-p',f'127.0.0.1:{broker_port}:{broker_port}','-e','JAVA_OPT_EXT='+rocket_fixture.BROKER_MEMORY,
                    '-v',store,'-v',str(configuration)+':'+rocket_fixture.CONFIG+':ro',
                    rocket_fixture.IMAGE,'sh','mqbroker','-c',rocket_fixture.CONFIG)
            started_rocket=True
            required(lambda:rocket_inspect().returncode==0,'RocketMQ synchronous broker ready',120)
        network = ('--network', 'rivomesh-dev_default') if dev else ()
        execute('docker','run','--rm','-d','--name',target,*network,
                '--label','io.github.rivomesh.test=oracle-source-target','-p','127.0.0.1::5432',
                '-e','POSTGRES_PASSWORD','-e','POSTGRES_DB=sync_test','postgres:17.12',env=env)
        started=True
        required(lambda:target_sql('SELECT 1',checked=False)=='1','PostgreSQL ready',60)
        target_port=execute('docker','port',target,'5432/tcp').stdout.strip().rsplit(':',1)[1]
        sql("""GRANT SELECT ON sys.v_$transaction TO C##RIVO_PROBE;
            GRANT SELECT ON sys.v_$pdb_incarnation TO C##RIVO_PROBE;""")
        with tempfile.TemporaryDirectory(prefix='rivomesh-oracle-pipeline-') as tmp:
            folder=Path(tmp).resolve()
            tasks=folder/'tasks'
            tasks.mkdir()

            def endpoint(url):
                return {'url':url,'username':'C##RIVO_PROBE','password':'${RIVOMESH_ORACLE_PROBE_PASSWORD}'}

            pipeline={
                'formatVersion':1,'pipelineId':'oracle_native','nodeId':'oracle-agent','databases':['RIVO_APP'],
                'source':{'type':'ORACLE','clusterId':'oracle-native','database':options.pdb,
                          'expectedVersion':options.expected_version,'topology':'SINGLE',
                          'oracle':{'root':endpoint(root_service),'pdb':endpoint(pdb_service),
                                    'tables':source_tables,
                                    'archivePollMillis':500}},
                'targets':[{'id':'pg','product':'POSTGRESQL',
                            'url':f'jdbc:postgresql://127.0.0.1:{target_port}/sync_test?connectTimeout=3',
                            'username':'postgres','password':'${POSTGRES_PASSWORD}','mappings':{'RIVO_APP':'copy_app'},
                            'metadataSchema':'copy_meta'}],
                'chunkSize':2,'heartbeatMillis':500,'leaseMillis':5000,'pollIntervalMillis':150,
            }
            if options.credential_rotation:
                pipeline['source']['oracle']['pdb']['username']='RIVO_PDB_READER'
            if options.ddl_track_dictionary:
                dictionary_start=sql('SELECT current_scn FROM v$database;').stdout.strip()
                assert dictionary_start.isdecimal()
                sql('EXEC dbms_logmnr_d.build(options=>dbms_logmnr_d.store_in_redo_logs);')
                sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
                pipeline['source']['oracle']['archiveDictionaryStartScn']=dictionary_start
            if options.ddl_apply_column:
                primary=pipeline['targets'][0]
                pipeline['journal']=dict(mode='EXTERNAL',product='POSTGRESQL',namespace='archive_journal',
                                         **{key:primary[key] for key in ('url','username','password')})
                pipeline['targets'].append(dict(primary,id='peer',metadataSchema='peer_meta',mappings={'RIVO_APP':'peer_app'}))
            if options.redis:
                pipeline['targets'].append(dict(id='redis',product='REDIS_STREAMS',
                                                url=f'redis://127.0.0.1:{redis_port}/2',
                                                mappings={'RIVO_APP':'oracle_events'},
                                                messaging=dict(stream='RM_ORACLE_PARITY')))
            if options.kafka:
                pipeline['targets'].append(dict(id='kafka',product='KAFKA',
                                                url=f'kafka://127.0.0.1:{kafka_port}',
                                                mappings={'RIVO_APP':'oracle_events'},
                                                messaging=dict(topic=kafka_topic,autoCreate=True,replicas=1)))
            if options.jetstream:
                pipeline['targets'].append(dict(id='jetstream',product='NATS_JETSTREAM',url=jetstream_url,
                                                mappings={'RIVO_APP':'oracle_events'},
                                                messaging=dict(stream=jetstream_name,autoCreate=True,replicas=1)))
            if options.rabbitmq:
                pipeline['targets'].append(dict(id='rabbit',product='RABBITMQ',
                                                url=f'amqp://127.0.0.1:{rabbit_port}',username='rabbit_fixture',
                                                password='${RM_RABBIT_PASSWORD}',mappings={'RIVO_APP':'oracle_events'},
                                                messaging=dict(queueType='quorum',replicas=1,autoCreate=True)))
            if options.rabbit_stream:
                pipeline['targets'].append(dict(id='rabbit_stream',product='RABBITMQ_STREAM',
                    syncMode='INCREMENTAL_ONLY',url=f'rabbitmq-stream://127.0.0.1:{rabbit_port}/%2F',
                    username='rabbit_fixture',password='${RM_RABBIT_PASSWORD}',mappings={'RIVO_APP':'oracle_events'},
                    messaging=dict(stream=rabbit_stream_name,replicas=1,autoCreate=False)))
            if options.classic:
                pipeline['targets'].append(dict(id='classic',product='ACTIVEMQ_CLASSIC',
                    url=f'activemq://127.0.0.1:{classic_wire_port}',username='admin',
                    password='${RM_CLASSIC_ADMIN}',mappings={'RIVO_APP':'oracle_events'},
                    messaging=dict(stream='rivomesh',broker=classic_fixture.BROKER,autoCreate=True,
                                   adminUrl=f'http://127.0.0.1:{classic_admin_port}/api/jolokia/',
                                   connectTimeoutMillis=1500,requestTimeoutMillis=3000)))
            if options.pulsar:
                pipeline['targets'].append(dict(id='pulsar',product='PULSAR',url=pulsar_url,
                    mappings={'RIVO_APP':'oracle_events'},
                    messaging=dict(topic=pulsar_topic,cluster='standalone',adminUrl=pulsar_admin,
                                   replicas=1,autoCreate=True)))
            if options.artemis:
                pipeline['targets'].append(dict(id='artemis',product='ACTIVEMQ_ARTEMIS',
                    url=f'artemis://127.0.0.1:{artemis_port}',username='rivomesh',password='${RM_ARTEMIS_PASSWORD}',
                    mappings={'RIVO_APP':'oracle_events'},
                    messaging=dict(stream='rivomesh',broker=artemis_fixture.BROKER,autoCreate=True,
                                   replicas=1,connectTimeoutMillis=1500,requestTimeoutMillis=3000)))
            if options.rocketmq:
                pipeline['targets'].append(dict(id='rocketmq',product='ROCKETMQ',
                    url='rocketmq://'+rocket_nameserver,mappings={'RIVO_APP':'oracle_events'},
                    messaging=dict(topic=rocket_fixture.PREFIX,cluster=rocket_fixture.CLUSTER,broker=rocket_fixture.BROKER,
                                   autoCreate=True,connectTimeoutMillis=1500,requestTimeoutMillis=3500)))
            if options.dm_target:
                pipeline['targets'].append(dict(id='dm',product='DM',url=env['RIVOMESH_DM_PROBE_URL'],
                                                username='SYSDBA',password='${RM_PG_DM_PASSWORD}',
                                                metadataSchema='dm_meta',mappings={'RIVO_APP':'dm_copy'},
                                                dm=dict(acknowledgeTextConversions=True)))
            if options.hive_target:
                pipeline['chunkSize']=1000
                pipeline['targets'].append(dict(id='hive',product='HIVE',
                                                url=f'jdbc:hive2://127.0.0.1:{hive_port}/default;auth=noSasl',
                                                username='hive',password='',metadataSchema='hive_meta',
                                                mappings={'RIVO_APP':'hive_app'},
                                                hive=dict(acknowledgeIndexOmission=True,queryTimeoutSeconds=300)))
            if options.doris_target:
                pipeline['targets'].append(dict(id='doris',product='DORIS',
                                                url=f'jdbc:mysql://127.0.0.1:{doris_port}/?useSSL=false&connectTimeout=3000',
                                                username='root',password='',metadataSchema='doris_meta',
                                                mappings={'RIVO_APP':'doris_app'},
                                                doris=dict(loadUrl=f'http://127.0.0.1:{load_port}',replicas=1,buckets=1)))
            if options.kingbase_target:
                pipeline['targets'].append(dict(id='kb',product='KINGBASE',
                                                url=f'jdbc:kingbase8://127.0.0.1:{kb_port}/test'
                                                    '?connectTimeout=4&socketTimeout=20',
                                                username='system',password='${KINGBASE_FIXTURE_PASSWORD}',
                                                metadataSchema='kb_meta',mappings={'RIVO_APP':'kb_copy'}))
            if options.gauss_target:
                pipeline['targets'].append(dict(id='gauss',product='GAUSS',
                                                url=f'jdbc:postgresql://127.0.0.1:{gauss_port}/sync_test'
                                                    '?prepareThreshold=0&connectTimeout=5&socketTimeout=20',
                                                username='sync_test',password='${GS_PASSWORD}',
                                                metadataSchema='ga_meta',mappings={'RIVO_APP':'ga_copy'}))
            if options.gbase8c_target:
                pipeline['targets'].append(dict(id='gbase8c',product='GBASE_8C',
                                                url=f'jdbc:gbase8c://127.0.0.1:{gbase_port}/postgres'
                                                    '?prepareThreshold=0&connectTimeout=5&socketTimeout=20',
                                                username='rivomesh_writer',password='${RM_ORACLE_GBASE_PASSWORD}',
                                                metadataSchema='gb_meta',mappings={'RIVO_APP':'gb_copy'}))
            if mysql_protocol_target:
                mysql_user='root@test' if options.oceanbase_target else 'root'
                password_env='OB_TENANT_PASSWORD' if options.oceanbase_target else 'MYSQL_ROOT_PASSWORD'
                pipeline['targets'].append(dict(id='my',product='OCEANBASE' if options.oceanbase_target else 'MYSQL',
                                                url=f'jdbc:mysql://127.0.0.1:{mysql_port}/?sslMode=DISABLED'
                                                    '&allowPublicKeyRetrieval=true&connectTimeout=3000',
                                                username=mysql_user,password='${'+password_env+'}',
                                                metadataSchema='mysql_meta',mappings={'RIVO_APP':'mysql_copy'}))
            if options.clickhouse:
                pipeline['targets'].append(dict(id='ch',product='CLICKHOUSE',
                                                url=f'http://127.0.0.1:{ch_port}',username='sync_test',
                                                password='${CLICKHOUSE_PASSWORD}',metadataSchema='ch_meta',
                                                mappings={'RIVO_APP':'ch_app'}))
            if options.savepoint_pipeline or options.character_pipeline:
                pipeline['targets'].append(dict(
                    pipeline['targets'][0],id='pg_peer',metadataSchema='copy_peer_meta',
                    mappings={'RIVO_APP':'copy_peer_app'},
                ))
            if options.virtual_columns:
                pipeline['source']['oracle']['allowVirtualNumericColumns']=True
            task_file=tasks/'oracle_native.yml'
            task_file.write_text(json.dumps(pipeline))
            checked=execute(*program,'check',str(task_file),env=env)
            assert json.loads(checked.stdout)['sourceTables']==len(source_tables)
            if options.gauss_target:
                gauss_sql("CREATE DATABASE incompatible_mode DBCOMPATIBILITY='B'")
                negative=folder/'wrong-gauss-mode.json'
                gauss_target=next(target for target in pipeline['targets'] if target['id']=='gauss')
                wrong_mode=dict(gauss_target,url=gauss_target['url'].replace('/sync_test?','/incompatible_mode?'))
                negative.write_text(json.dumps(dict(pipeline,targets=[wrong_mode])))
                denied=execute(*program,'check',str(negative),env=env,checked=False)
                assert denied.returncode and 'OPENGAUSS_ORACLE_MODE_A_REQUIRED' in denied.stderr,denied.stderr
                observed('Oracle to openGauss preflight refuses a live B-mode database')
            if options.text_json:
                invalid_profile=folder/'unsupported.yml'
                source_oracle=pipeline['source']['oracle']
                for table,error in [
                    ('RIVO_NATIVE_JSON','ORACLE_REDO_COLUMN_TYPE_UNSUPPORTED'),
                    ('RIVO_JSON_KEY','ORACLE_TEXT_JSON_PRIMARY_KEY_UNSUPPORTED'),
                ]:
                    source_oracle['tables']=['RIVO_APP.'+table]
                    invalid_profile.write_text(json.dumps(pipeline))
                    denied=execute(*program,'check',str(invalid_profile),env=env,checked=False)
                    assert denied.returncode and error in denied.stderr
                source_oracle['tables']=source_tables
                observed('Preflight refuses native binary JSON and textual JSON source keys')

            if options.virtual_columns:
                invalid=folder/'virtual-unsupported.yml'
                source_oracle=pipeline['source']['oracle']
                for tables,allow,code in [
                    (source_tables,False,'ORACLE_VIRTUAL_COLUMN_REQUIRES_PROFILE'),
                    (['RIVO_APP.RIVO_SYNC_VIRTUAL_UNSUPPORTED'],True,'ORACLE_VIRTUAL_EXPRESSION_UNSUPPORTED'),
                ]:
                    source_oracle.update(tables=tables,allowVirtualNumericColumns=allow)
                    invalid.write_text(json.dumps(pipeline))
                    denied=execute(*program,'check',str(invalid),env=env,checked=False)
                    assert denied.returncode and code in denied.stderr
                source_oracle.update(tables=source_tables,allowVirtualNumericColumns=True)
                observed('Preflight requires explicit virtual column admission and refuses function expressions')

            # Keep DML started before the snapshot open through the first archive rotation.
            sid_args = ('-e', 'ORACLE_SID=' + options.oracle_sid) if options.oracle_sid else ()
            long_transaction=subprocess.Popen(('docker','exec','-i',*sid_args,oracle,'sqlplus','-L','-s','/','as','sysdba'),
                                              stdin=subprocess.PIPE,stdout=subprocess.PIPE,
                                              stderr=subprocess.STDOUT,text=True)
            long_transaction.stdin.write("WHENEVER SQLERROR EXIT FAILURE ROLLBACK\n"
                                         f"ALTER SESSION SET CONTAINER={options.pdb};\n"
                                         "EXEC DBMS_APPLICATION_INFO.SET_MODULE('RIVOMESH_FIXTURE_LONG',NULL);\n"
                                         "UPDATE rivo_app.rivo_orders SET note='long transaction' WHERE id=1;\n")
            long_transaction.stdin.flush()
            active_query=("SELECT t.start_scn FROM v$transaction t JOIN v$session s "
                          "ON s.taddr=RAWTOHEX(t.addr) AND s.con_id=t.con_id "
                          "WHERE s.module='RIVOMESH_FIXTURE_LONG' AND "
                          "s.con_id=(SELECT con_id FROM v$pdbs WHERE name='FREEPDB1');")
            before=required(lambda:sql(active_query).stdout.strip() or None,'the marked Oracle transaction is active',45)
            assert before.isdecimal()
            required(lambda:int(sql('SELECT current_scn FROM v$database;').stdout.strip())>int(before),
                     'the source SCN advances while the marked transaction is open',45)

            with socket.create_server(('127.0.0.1',0)) as reservation:
                bind_port=reservation.getsockname()[1]
            base='http://127.0.0.1:'+str(bind_port)
            config=folder/'platform.json'
            platform_settings={'bind':'127.0.0.1','port':bind_port,'tasksDirectory':str(tasks),
                                          'dataDirectory':str(folder/'state'),'autoStart':True,
                                          'authToken':'${RM_ORACLE_TEST_TOKEN}','pollMillis':250,
                                          'sessions':{'secureCookie':False},'workerHeapMiB':256}
            if options.ddl_apply_column or options.credential_rotation:
                platform_settings['users']=[{'id':'fixture-viewer','role':'VIEWER','token':'${RM_ORACLE_TEST_VIEWER}'}]
            config.write_text(json.dumps(platform_settings))
            try:
                if dev:
                    digest = execute('docker', 'exec', dev, 'sha256sum', '/app/rivomesh.jar').stdout.split()[0]
                    assert digest == hashlib.sha256(options.artifact.read_bytes()).hexdigest()
                    execute('docker', 'exec', dev, 'mkdir', '-p', work + '/tasks')
                    execute('docker', 'cp', str(options.jdbc_driver), dev + ':' + work + '/ojdbc.jar')
                    pipeline['source']['oracle']['root']['url'] = f'jdbc:oracle:thin:@//{oracle}:1521/{options.root_service}'
                    pipeline['source']['oracle']['pdb']['url'] = f'jdbc:oracle:thin:@//{oracle}:1521/{options.pdb}'
                    pipeline['targets'][0]['url'] = f'jdbc:postgresql://{target}:5432/sync_test?connectTimeout=3'
                    execute('docker', 'exec', '-i', dev, 'sh', '-c', 'cat > "$1"', 'copy',
                            work + '/tasks/' + task_file.name, stdin=json.dumps(pipeline))
                    platform_settings.update(tasksDirectory='tasks', dataDirectory='state')
                    execute('docker', 'exec', '-i', dev, 'sh', '-c', 'cat > "$1"', 'copy',
                            work + '/' + config.name, stdin=json.dumps(platform_settings))
                start_platform(config,'worker-platform.log')
                required(lambda:row_note()=='after' and progress().get('capture_scn'),'native Oracle snapshot',90)
                if options.text_json:
                    before_json='SELECT "PAYLOAD"::text FROM copy_app."RIVO_JSON_ROWS" WHERE "ID"=1'
                    snapshot_json=required(lambda:target_sql(before_json,checked=False),'Oracle JSON snapshot',90)
                    assert json.loads(snapshot_json)=={
                        'name': "O'Brien", 'number': 123456789012345678901, 'where': '\u53f0\u5317',
                    }
                    assert target_sql('SELECT pg_typeof("PAYLOAD")::text||\'|\'||pg_typeof("PLAIN")::text||\'|\'||"PLAIN" '
                                      'FROM copy_app."RIVO_JSON_ROWS" WHERE "ID"=1')=='jsonb|character varying|{value:12}'
                    required(lambda:target_sql('SELECT COUNT(*) FROM copy_app."RIVO_JSON_ROWS" '
                                               'WHERE ("ID"=2 AND "PAYLOAD" IS NULL) OR '
                                               '("ID"=3 AND "PAYLOAD"=\'null\'::jsonb)')=='2',
                             'SQL NULL versus JSON null',90)
                    required(lambda:target_sql('SELECT COUNT(*) FROM copy_app."RIVO_JSON_KEYLESS"',checked=False)=='2',
                             'keyless JSON snapshot',90)
                    observed('Flashback materializes strict JSONB, preserves NULL versus JSON null and retains plain VARCHAR2')
                if options.date_values:
                    required(lambda:date_rows('RIVO_DATE_ROWS',key=True)==['1|2024-02-29 15:17:19','2|<NULL>']
                             and date_rows('RIVO_DATE_KEYLESS')==['2024-03-10 02:17:19','2024-03-10 03:17:19'],
                             'Oracle DATE Flashback snapshot',90)
                    assert target_sql('SELECT pg_typeof("EVENT_AT")::text FROM copy_app."RIVO_DATE_ROWS" '
                                      'WHERE "ID"=1')=='timestamp without time zone'
                    observed('Flashback preserves Oracle DATE leap day, NULL, seconds and two distinct local clocks across a JVM DST gap')
                if options.virtual_columns:
                    required(lambda:virtual_rows(True)==['1|7|-2|14|5|9|15|-14']
                             and virtual_rows()==['3|2|6|5|1|15|6','3|2|6|5|1|15|6','4|1|8|5|3|15|4'],
                             'Oracle virtual NUMBER snapshot',90)
                    assert virtual_rows(True,decimal=True)==['1|0.10|-1.005|-0.10050|-2.715|1.105']
                    assert virtual_rows(decimal=True)==['3.10|2.125|6.58750|15.675|0.975']*2+['-4.20|1.001|-4.20420|-9.597|-5.201']
                    observed('Flashback independently verifies keyed derived values and preserves keyless duplicate multiplicity')
                    observed('Flashback preserves decimal products, scaled sums and differences with their declared output scales')
                if options.raw_values:
                    required(lambda:raw_rows('RIVO_SYNC_RAW_ROWS',True)==['1|000aff80','2|<NULL>']
                             and sorted(raw_rows('RIVO_SYNC_RAW_KEYLESS'))==['0100ff','0100ff','<NULL>'],
                             'Oracle RAW Flashback snapshot',90)
                    assert target_sql('SELECT pg_typeof("OCTETS")::text FROM copy_app."RIVO_SYNC_RAW_ROWS" '
                                      'WHERE "ID"=1')=='bytea'
                    if options.clickhouse:
                        required(lambda:ch_raw_rows('RIVO_SYNC_RAW_ROWS',True)==['1|000aff80','2|<NULL>']
                                 and sorted(ch_raw_rows('RIVO_SYNC_RAW_KEYLESS'))==['0100ff','0100ff','<NULL>'],
                                 'ClickHouse Oracle RAW materialized snapshot',120)
                        observed('ClickHouse materializes the original Oracle RAW snapshot with exact NULL and duplicate counts')
                    observed('Flashback preserves Oracle RAW bytes, SQL NULL and keyless duplicate multiplicity')
                if mysql_protocol_target:
                    expected_before=['41|12345678901234567890123456.123456789012|2024-03-10 02:17:19',
                                     '4120|2.000000000000|<NULL>']
                    required(lambda:mysql_types()==expected_before
                             and mysql_binary_keys()==['000AFF80|1','000AFF8020|2']
                             and sorted(mysql_keyless_raw())==['0100FF','0100FF','<NULL>'],
                             f'{mysql_name} copies Oracle DATE, exact DECIMAL, both kinds of keys and keyless duplicates',90)
                    shape=mysql_sql("""SELECT CONCAT(COLUMN_NAME,'|',COLUMN_TYPE,'|',IFNULL(COLLATION_NAME,''))
                        FROM information_schema.COLUMNS WHERE TABLE_SCHEMA='mysql_copy'
                        AND TABLE_NAME IN ('RIVO_SYNC_MYSQL_TYPES','RIVO_SYNC_RAW_KEYS')
                        AND COLUMN_NAME IN ('CODE','OCTETS','OCURRED') ORDER BY COLUMN_NAME""")
                    assert sorted(shape.splitlines())==['CODE|varchar(20)|utf8mb4_0900_bin',
                                                         'OCTETS|varbinary(16)|','OCURRED|datetime(6)|'],shape
                    mysql_snapshot_query=("SELECT snapshot_id FROM mysql_meta.rm_sink_table "
                                          "WHERE snapshot_state='COMPLETE' ORDER BY table_id")
                    original_mysql_snapshots=required(
                        lambda: observed_ids if len((observed_ids:=mysql_sql(mysql_snapshot_query)).splitlines())
                        ==len(source_tables) else None,f'all {mysql_name} target snapshots complete',90)
                    observed(f'{mysql_name} preserves civil DATE, exact NUMBER, trailing-space-distinct text keys, RAW keys and keyless duplicates')
                    if options.oceanbase_target:
                        assert mysql_sql('SELECT @@lower_case_table_names')=='1'
                        assert mysql_sql("SELECT TABLE_NAME FROM information_schema.TABLES "
                                         "WHERE TABLE_SCHEMA='mysql_copy' AND TABLE_NAME='RIVO_SYNC_MYSQL_TYPES'")=='rivo_sync_mysql_types'
                        observed('The MySQL-mode tenant stores the selected Oracle table name in lowercase under lower_case_table_names=1')
                if options.kingbase_target:
                    expected_before=['41|12345678901234567890123456.123456789012|2024-03-10 02:17:19',
                                     '4120|2.000000000000|<NULL>']
                    required(lambda:kb_types()==expected_before
                             and kb_binary_keys()==['000AFF80|1','000AFF8020|2'],
                             'Kingbase copies Oracle DATE, exact DECIMAL and both kinds of keys',120)
                    kb_snapshot_query=("SELECT snapshot_id FROM kb_meta.rm_sink_table "
                                       "WHERE snapshot_state='COMPLETE' ORDER BY table_id")
                    original_kb_snapshots=required(
                        lambda: observed_ids if len((observed_ids:=kb_sql(kb_snapshot_query)).splitlines())
                        ==len(source_tables) else None,'all Kingbase target snapshots complete',120)
                    observed('Kingbase preserves civil DATE, exact Oracle NUMBER, text keys and RAW primary keys')
                relational_snapshots={}
                for name,(query,schema,meta,prefix) in relational_targets.items():
                    required(lambda:relational_values(query,schema,
                            ['41|12345678901234567890123456.123456789012|2024-03-10 02:17:19','4120|2.000000000000|<NULL>'],
                            ['000AFF80|1','000AFF8020|2'],['0100FF','0100FF','<NULL>']),
                            f'{name} copies Oracle DATE, exact NUMBER, text and RAW keys and keyless duplicates',120)
                    snapshot_query=(f"SELECT snapshot_id FROM {meta}.{prefix}table "
                                    "WHERE snapshot_state='COMPLETE' ORDER BY table_id")
                    snapshot_ids=required(
                        lambda: ids if len((ids:=query(snapshot_query)).splitlines())==len(source_tables)
                        else None,f'all {name} snapshots complete',90)
                    relational_snapshots[name]=(snapshot_query,snapshot_ids)
                    observed(f'{name} preserves Oracle civil DATE, exact NUMBER, SQL NULL and keyless duplicates')
                if options.dm_target:
                    expected_before=['41|12345678901234567890123456.123456789012|2024-03-10 02:17:19',
                                     '4120|2.000000000000|<NULL>']
                    required(lambda:dm_types()==expected_before
                             and dm_binary_keys()==['000AFF80|1','000AFF8020|2'],
                             'Dameng copies Oracle DATE, exact DECIMAL and both kinds of keys',120)
                    dm_snapshot_query=("SELECT snapshot_id FROM \"dm_meta\".\"rm3_sink_table\" "
                                       "WHERE snapshot_state='COMPLETE' ORDER BY table_id")
                    original_dm_snapshots=required(
                        lambda: observed_ids if len((observed_ids:=dm_sql(dm_snapshot_query)).splitlines())
                        ==len(source_tables) else None,'all Dameng target snapshots complete',120)
                    observed('Dameng preserves civil DATE, exact Oracle NUMBER, text keys and RAW primary keys')
                if options.doris_target:
                    required(lambda:analytics_values(doris_sql,'doris_app',0),'Oracle exact Doris snapshot with duplicates',180)
                    observed('Doris retains exact Oracle NUMBER, civil DATE, RAW, SQL NULL and keyless duplicates')
                if options.hive_target:
                    required(lambda:analytics_values(hive_sql,'hive_app',0),'Oracle rows in the Hive ACID view',240)
                    observed('Hive retains exact Oracle NUMBER, civil DATE, RAW, SQL NULL and keyless duplicates')
                snapshot_query = ("SELECT snapshot_id FROM copy_meta.rm_sink_table "
                                  "WHERE snapshot_state='COMPLETE' ORDER BY table_id")
                snapshots = required(
                    lambda: ids if len((ids := target_sql(snapshot_query)).splitlines()) == len(source_tables) else None,
                    'all Oracle-source snapshots have a complete target receipt', 90)
                assert target_sql('SELECT COUNT(*) FROM copy_app."RIVO_KEYLESS"')=='1'
                checkpoint=progress()['sourcePosition']['payload']
                assert int(checkpoint['archiveStartScn'])<=int(before)<int(checkpoint['scn']), (before,checkpoint)
                assert len(checkpoint['pdbIncarnation'].split(':'))==2
                observed('Oracle Flashback snapshots keyed and keyless tables while retaining the pre-snapshot transaction floor')
                if options.credential_rotation:
                    verify_credential_rotation(snapshots)
                    return
                if options.managed_image_journal:
                    required(lambda:oracle_image_journal.verify(target_sql,('SEED',),output/'image-snapshot.json'),
                             'Oracle application-managed full-image snapshot',60)
                    observed('Managed journal snapshot preserves the original framed BasicFiles, SecureFiles and OSON bytes')
                    write_images('online')
                    write_images('discard')
                message_baselines={}
                message_snapshots={}
                for name,read in confirmed_targets.items():
                    baseline=required(lambda:message_cut(read,'SNAPSHOT_END',len(source_tables)),
                                      f'Oracle {name} snapshot completion',60)
                    snapshot_events={event['snapshotId'] for _,event in baseline if event['kind']=='SNAPSHOT_END'}
                    message_baselines[name]=baseline
                    message_snapshots[name]=snapshot_events
                    assert len(snapshot_events)==len(source_tables)
                    assert {event['schema']['sourceEngine'] for _,event in baseline if event['kind']=='SCHEMA'}=={'ORACLE'}
                    observed(f'{name} receives the Oracle SCN-anchored Flashback snapshots and normalized table schemas')
                    if options.raw_values:
                        raw_columns={event['schema']['name']:next(column for column in event['schema']['columns']
                                     if column['name']=='OCTETS') for _,event in baseline
                                     if event['kind']=='SCHEMA' and event['schema']['name'].startswith('RIVO_SYNC_RAW_')}
                        assert {name:(column['type'],column['length']) for name,column in raw_columns.items()} == {
                            'RIVO_SYNC_RAW_ROWS':('BYTES',32), 'RIVO_SYNC_RAW_KEYLESS':('BYTES',16),
                        }, raw_columns

                rotate()
                def archive_while_open():
                    status=progress()
                    assert status.get('run_state')!='ERROR', (status.get('error_code'),status.get('error_stage'))
                    return int(status.get('capture_scn','0'))>int(checkpoint['scn'])
                required(archive_while_open,'archive-only progress while the Oracle transaction remains open',
                         150 if options.ddl_track_dictionary else 45)
                assert row_note()=='after'
                online_raw=("""
                    UPDATE rivo_app.rivo_sync_raw_rows SET octets=HEXTORAW('00ff10') WHERE id=1;
                    DELETE FROM rivo_app.rivo_sync_raw_keyless WHERE octets=HEXTORAW('0100ff') AND ROWNUM=1;
                    DELETE FROM rivo_app.rivo_sync_raw_keyless WHERE octets IS NULL;
                """ if options.raw_values else '')
                online_mysql=("""
                    UPDATE rivo_app.rivo_sync_mysql_types SET code='Z',ocurred=NULL WHERE code='A';
                    UPDATE rivo_app.rivo_sync_raw_keys SET octets=HEXTORAW('81ff00') WHERE id=1;
                """ if mysql_protocol_target or options.kingbase_target or options.gauss_target or options.gbase8c_target or options.dm_target or options.doris_target or options.hive_target else '')
                out,_=long_transaction.communicate(online_raw+online_mysql+"COMMIT;\nEXIT\n",timeout=30)
                assert long_transaction.returncode==0,out
                long_transaction=None
                if options.text_json:
                    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
                        UPDATE rivo_app.rivo_json_rows SET payload='[true,{"version":2}]' WHERE id=1;
                        DELETE FROM rivo_app.rivo_json_keyless WHERE ROWNUM=1;
                        COMMIT;""")
                if options.date_values:
                    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
                        UPDATE rivo_app.rivo_date_rows SET event_at=NULL WHERE id=1;
                        UPDATE rivo_app.rivo_date_rows SET
                            event_at=TO_DATE('2024-03-10 02:17:19','YYYY-MM-DD HH24:MI:SS') WHERE id=2;
                        DELETE FROM rivo_app.rivo_date_keyless
                            WHERE event_at=TO_DATE('2024-03-10 02:17:19','YYYY-MM-DD HH24:MI:SS');
                        COMMIT;""")
                if options.virtual_columns:
                    virtual_start=sql('SELECT current_scn FROM v$database;').stdout.strip()
                    sql('''ALTER SESSION SET CONTAINER=FREEPDB1;
                        UPDATE rivo_app.rivo_sync_virtual_rows SET amount=5,unit_price=2.05 WHERE id=1;
                        UPDATE rivo_app.rivo_sync_virtual_rows SET amount=-8,adjustment=4,unit_price=-8.12,price_factor=4.005 WHERE id=1;
                        INSERT INTO rivo_app.rivo_sync_virtual_rows(id,amount,adjustment,unit_price,price_factor) VALUES (2,NULL,6,NULL,6.001);
                        DELETE FROM rivo_app.rivo_sync_virtual_keyless WHERE amount=3 AND ROWNUM=1;
                        COMMIT;''')
                    virtual_end=sql('SELECT current_scn FROM v$database;').stdout.strip()
                rotate()
                required(lambda:row_note()=='long transaction','long Oracle transaction delivered after commit',60)
                observed('Oracle LogMiner delivers an earlier-started transaction only after its archive contains the commit')
                message_online={}
                for name,read in confirmed_targets.items():
                    online=required(lambda:message_cut(read,'COMMIT',1),f'Oracle archived commit in {name}',60)
                    baseline=message_baselines[name]
                    assert online[:len(baseline)]==baseline
                    message_online[name]=online
                    commits = [event for _,event in online if event['kind']=='COMMIT' and event['totalChanges']>0]
                    assert len(commits)==1 and commits[0]['position']['sourceType']=='ORACLE'
                    assert int(commits[0]['position']['payload']['scn'])>=int(checkpoint['scn'])
                    assert commits[0]['position']['payload']['xid']
                    observed(f'The native {name} event carries the full original Oracle XID and archived commit SCN')
                if options.raw_values:
                    required(lambda:raw_rows('RIVO_SYNC_RAW_ROWS',True)==['1|00ff10','2|<NULL>']
                             and raw_rows('RIVO_SYNC_RAW_KEYLESS')==['0100ff'],
                             'Oracle archived RAW update and delete',60)
                    if options.clickhouse:
                        required(lambda:ch_raw_rows('RIVO_SYNC_RAW_ROWS',True)==['1|00ff10','2|<NULL>']
                                 and ch_raw_rows('RIVO_SYNC_RAW_KEYLESS')==['0100ff'],
                                 'ClickHouse Oracle RAW keyless archived delete',90)
                        observed('ClickHouse applies the Oracle archived RAW update and removes exactly one duplicate')
                    observed('Archived Oracle RAW redo and undo update exact bytes and remove one matching keyless row')
                if mysql_protocol_target:
                    expected_online=['4120|2.000000000000|<NULL>','5A|12345678901234567890123456.123456789012|<NULL>']
                    required(lambda:mysql_types()==expected_online
                             and mysql_binary_keys()==['000AFF8020|2','81FF00|1']
                             and mysql_keyless_raw()==['0100FF'],
                             f'{mysql_name} applies both Oracle key changes and deletes exactly one keyless duplicate',90)
                    observed(f'Oracle archived CDC changes text and RAW keys in {mysql_name} and removes exactly one keyless duplicate')
                if options.kingbase_target:
                    expected_online=['4120|2.000000000000|<NULL>','5A|12345678901234567890123456.123456789012|<NULL>']
                    required(lambda:kb_types()==expected_online
                             and kb_binary_keys()==['000AFF8020|2','81FF00|1'],
                             'Kingbase applies archived primary-key changes',90)
                    observed('Kingbase applies both original Oracle text and RAW key changes')
                for name,(query,schema,_,_) in relational_targets.items():
                    required(lambda:relational_values(query,schema,
                            ['4120|2.000000000000|<NULL>','5A|12345678901234567890123456.123456789012|<NULL>'],
                            ['000AFF8020|2','81FF00|1'],['0100FF']),
                            f'{name} applies Oracle key moves and removes a single keyless occurrence',90)
                    observed(f'{name} applies Oracle text and RAW key moves and removes exactly one duplicate')
                if options.dm_target:
                    expected_online=['4120|2.000000000000|<NULL>','5A|12345678901234567890123456.123456789012|<NULL>']
                    required(lambda:dm_types()==expected_online
                             and dm_binary_keys()==['000AFF8020|2','81FF00|1'],
                             'Dameng applies archived primary-key changes',120)
                    observed('Dameng applies both original Oracle text and RAW key changes')
                if options.doris_target:
                    required(lambda:analytics_values(doris_sql,'doris_app',1),'Doris Oracle archive key changes',180)
                    observed('Doris applies both Oracle key changes and removes exactly one duplicate occurrence')
                if options.hive_target:
                    required(lambda:analytics_values(hive_sql,'hive_app',1),'Oracle rows in the Hive ACID view',240)
                    hive_prior,hive_receipts=required(lambda:hive_cut(len(source_tables)),
                                                      'Hive acknowledges the original snapshot and online SCN',240)
                    observed('Hive applies both Oracle key changes and removes exactly one duplicate occurrence')
                if options.text_json:
                    required(lambda:json.loads(target_sql(before_json))==[True,{'version':2}]
                             and target_sql('SELECT COUNT(*) FROM copy_app."RIVO_JSON_KEYLESS"')=='1',
                             'Oracle archived JSON update and keyless removal',60)
                    observed('Archived JSON updates and a keyless JSON delete preserve typed values and one occurrence')
                if options.date_values:
                    required(lambda:date_rows('RIVO_DATE_ROWS',key=True)==['1|<NULL>','2|2024-03-10 02:17:19']
                             and date_rows('RIVO_DATE_KEYLESS')==['2024-03-10 03:17:19'],
                             'Oracle DATE archived redo and undo',60)
                    observed('Archived redo and undo preserve Oracle DATE and NULL, and identify the exact keyless row across the DST gap')

                if options.virtual_columns:
                    required(lambda:virtual_rows(True)==['1|-8|4|-16|-4|-12|-12|-32','2|<NULL>|6|<NULL>|<NULL>|<NULL>|<NULL>|<NULL>']
                             and virtual_rows()==['3|2|6|5|1|15|6','4|1|8|5|3|15|4'],
                             'Oracle virtual NUMBER archived redo',60)
                    assert virtual_rows(True,decimal=True)==['1|-8.12|4.005|-32.52060|-12.345|-12.125',
                                                           '2|<NULL>|6.001|<NULL>|<NULL>|<NULL>']
                    assert virtual_rows(decimal=True)==['3.10|2.125|6.58750|15.675|0.975','-4.20|1.001|-4.20420|-9.597|-5.201']
                    observed('Archived updates and SQL NULL preserve each arithmetic result and delete one exact keyless row')
                    mined=mine_archive(sql,virtual_start,virtual_end,"""
                        SELECT operation||'|'||status||'|'||csf||'|'||sql_undo||'|'||sql_redo
                        FROM v$logmnr_contents
                        WHERE seg_owner='RIVO_APP' AND src_con_name='FREEPDB1'
                          AND table_name IN ('RIVO_SYNC_VIRTUAL_ROWS','RIVO_SYNC_VIRTUAL_KEYLESS')
                          AND operation IN ('UPDATE','INSERT','DELETE')
                        ORDER BY scn,rs_id,ssn;
                    """).stdout.splitlines()
                    records=[line.strip().split('|',4) for line in mined if '|' in line]
                    (output/'native-virtual-arithmetic-redo.json').write_text(json.dumps(records,indent=2)+'\n')
                    assert sorted(row[0] for row in records)==['DELETE','INSERT','UPDATE','UPDATE'], records
                    assert all(row[1:3]==['0','0'] and all(any('"'+name+'"' in image for image in row[3:])
                               for name in ('AMOUNT','ADJUSTMENT','UNIT_PRICE','PRICE_FACTOR')) for row in records), records
                    assert all(not any('"'+name+'"' in image for name in ('DERIVED','SUM_VALUE','DIFFERENCE','SCALED_SUM','PRODUCT_VALUE',
                                                                        'LINE_VALUE','ADJUSTED_PRICE','PRICE_DIFFERENCE'))
                               for row in records for image in row[3:]), records
                    observed('Native redo and undo contain all physical operands and omit the integer and decimal generated values')

                if options.managed_image_journal:
                    required(lambda:oracle_image_journal.verify(target_sql,('SEED','MIDDLE','FINAL'),
                                                                  output/'image-archive.json'),
                             'Committed native before and after images delivered',90)
                    observed('Managed journal retains both changes in one source transaction and excludes rolled-back images')
                if options.rabbit_stream:
                    stream_online = required(lambda:message_cut(rabbit_stream_events,'COMMIT',1),
                                             'First archived Oracle transaction in the native Stream',75)
                    assert all(not event['kind'].startswith('SNAPSHOT_') for _,event in stream_online)
                    first_commit = next(event for _,event in stream_online
                                        if event['kind']=='COMMIT' and event['totalChanges']>0)
                    assert first_commit['position']['sourceType']=='ORACLE'
                    assert first_commit['position']['payload']['xid']
                    assert int(first_commit['position']['payload']['scn'])>=int(checkpoint['scn'])

                    def stream_receipt(status):
                        return next(item['acknowledged'] for item in status['subscriptions'] if item['id']=='rabbit_stream')

                    required(lambda:stream_receipt(progress())>=first_commit['sequence'],
                             'First native Stream transaction has a journal receipt',45)
                    execute('docker','stop',rabbit)
                    observed('RabbitMQ native Stream receives Oracle archived CDC with the original XID and SCN')
                else:
                    stop_platform(force=True)
                if options.jetstream:
                    execute('docker','restart','--timeout','20',jetstream)
                    required(lambda:inspect_jetstream('ready').returncode==0,'JetStream restarts with the original volume',60)
                    assert jetstream_events()==message_online['JetStream']
                    observed('The JetStream broker restarts on its original volume with unchanged sequence numbers and event payloads')
                if options.rabbitmq:
                    execute('docker','restart','--timeout','20',rabbit)
                    required(rabbit_reachable,'RabbitMQ restarts on its original host port',60)
                    required(lambda:rabbit_events()==message_online['RabbitMQ'],
                             'RabbitMQ retains its original messages after restart',45)
                    observed('RabbitMQ restarts on its original storage with the original AMQP event IDs and messages')
                if options.classic:
                    execute('docker','kill','-s','SIGKILL',classic)
                    execute('docker','start',classic)
                    required(lambda:classic_inspect().stdout.strip()=='5.19.12','Classic original-volume restart',90)
                    assert classic_events()==message_online['ActiveMQ Classic']
                    observed('Classic KahaDB restart keeps original JMS IDs, serialized bytes and event IDs')
                if options.pulsar:
                    execute('docker','kill','-s','SIGKILL',pulsar)
                    execute('docker','start',pulsar)
                    required(pulsar_reachable,'Pulsar original-volume restart',120)
                    assert pulsar_events()==message_online['Pulsar']
                    observed('Pulsar restart keeps original ledger entries, serialized bytes and event IDs')
                if options.artemis:
                    execute('docker','kill','-s','SIGKILL',artemis)
                    execute('docker','start',artemis)
                    required(lambda:artemis_inspect().returncode==0,'Artemis original-volume restart',120)
                    assert artemis_events()==message_online['Artemis']
                    observed('Artemis journal restart keeps original Core message IDs, serialized bytes and event IDs')
                if options.rocketmq:
                    execute('docker','kill','-s','SIGKILL',rocket)
                    execute('docker','start',rocket)
                    required(lambda:rocket_inspect().returncode==0,'RocketMQ original-volume restart',120)
                    assert rocket_events()==message_online['RocketMQ']
                    observed('RocketMQ restart keeps original queue and CommitLog offsets, serialized bytes and event IDs')
                offline_raw=("""
                    INSERT INTO rivo_app.rivo_sync_raw_rows VALUES(3,HEXTORAW('aa0080'));
                    UPDATE rivo_app.rivo_sync_raw_keyless SET octets=HEXTORAW('ffff00')
                        WHERE octets=HEXTORAW('0100ff');
                """ if options.raw_values else '')
                offline_mysql=("""
                    DELETE FROM rivo_app.rivo_sync_mysql_types WHERE code='A ';
                    INSERT INTO rivo_app.rivo_sync_raw_keys VALUES(HEXTORAW('00ff10'),3);
                """ if mysql_protocol_target or options.kingbase_target or options.gauss_target or options.gbase8c_target or options.dm_target or options.doris_target or options.hive_target else '')
                sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
                    INSERT INTO rivo_app.rivo_orders VALUES(4,'offline');
                    DELETE FROM rivo_app.rivo_keyless WHERE ROWNUM=1;
                """+offline_raw+offline_mysql+"COMMIT;")
                if options.text_json:
                    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
                        INSERT INTO rivo_app.rivo_json_rows VALUES (4,'{"after":"restart"}',NULL);
                        UPDATE rivo_app.rivo_json_keyless SET "payload"='{"value":8}';
                        COMMIT;""")
                if options.date_values:
                    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
                        INSERT INTO rivo_app.rivo_date_rows VALUES(3,DATE '2025-01-01');
                        UPDATE rivo_app.rivo_date_keyless
                            SET event_at=TO_DATE('2024-03-10 02:11:00','YYYY-MM-DD HH24:MI:SS');
                        COMMIT;""")
                if options.virtual_columns:
                    sql('''ALTER SESSION SET CONTAINER=FREEPDB1;
                        INSERT INTO rivo_app.rivo_sync_virtual_rows(id,amount,adjustment,unit_price,price_factor) VALUES (3,11,NULL,11.23,NULL);
                        UPDATE rivo_app.rivo_sync_virtual_keyless SET amount=-9,adjustment=-3,unit_price=-9.90,price_factor=-3.010 WHERE amount=3;
                        COMMIT;''')
                if options.managed_image_journal:
                    write_images('offline')
                rotate()
                required_sql='SELECT "NOTE" FROM copy_app."RIVO_ORDERS" WHERE "ID"=4'
                if options.rabbit_stream:
                    required(lambda:target_sql(required_sql)=='offline'
                             and target_sql('SELECT COUNT(*) FROM copy_app."RIVO_KEYLESS"')=='0',
                             'Offline Stream does not block Oracle journal capture or the sibling SQL destination',90)
                    downtime=progress()
                    assert downtime['lastSequence']>stream_receipt(downtime)>=first_commit['sequence']
                    assert int(downtime['capture_scn'])>int(first_commit['position']['payload']['scn'])
                    stop_platform(force=True)
                    execute('docker','start',rabbit)
                    required(lambda:rabbit_stream_probe('ready').returncode==0, 'Original native Stream starts',60)
                    assert rabbit_stream_events()==stream_online
                start_platform(config,'worker-restart.log')
                required(lambda:target_sql(required_sql)=='offline'
                         and target_sql('SELECT COUNT(*) FROM copy_app."RIVO_KEYLESS"')=='0',
                         'Oracle archive catch-up after SIGKILL',75)
                assert snapshots==target_sql('SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')
                if options.rabbit_stream:
                    observed('The sibling PostgreSQL destination retains its rows and original snapshots across Worker restart')
                    recovered = required(lambda:message_cut(rabbit_stream_events,'COMMIT',2),
                                         'Native Stream replays the journaled Oracle transaction after restart',75)
                    assert recovered[:len(stream_online)]==stream_online
                    tail=[event for _,event in recovered[len(stream_online):] if event['kind']=='ROW']
                    assert {event['change']['operation'] for event in tail}=={'INSERT','DELETE'}
                    assert 'offline' in json.dumps(tail)
                    required(lambda:stream_receipt(progress())>=downtime['lastSequence'],
                             'Native Stream confirms the retained Oracle backlog',45)
                    observed('RabbitMQ Stream and Worker restart replays journaled Oracle work with stable event IDs and no snapshots')
                else:
                    observed('Oracle offline archived work replays after Controller and Worker SIGKILL using the original snapshots')
                if options.managed_image_journal:
                    required(lambda:oracle_image_journal.verify(target_sql,('SEED','MIDDLE','FINAL','PARTIAL','DELETE','NULLS'),
                                                                  output/'image-restarted.json'),
                             'Offline managed Oracle images after Worker restart',90)
                    observed('Original SCN resumes framed LOB and OSON images with source deletes and SQL NULL distinct from JSON null')
                for name,read in confirmed_targets.items():
                    online=message_online[name]
                    recovered=required(lambda:message_cut(read,'COMMIT',2),
                                       f'{name} catches up with the original Oracle SCN after restart',60)
                    assert recovered[:len(online)]==online
                    assert {event['snapshotId'] for _,event in recovered if event['kind']=='SNAPSHOT_END'}==message_snapshots[name]
                    if options.raw_values:
                        images=json.dumps([event for _,event in recovered[len(online):] if event['kind']=='ROW'])
                        for value in ('qgCA','AQD/','//8A'):
                            assert value in images,(value,images)
                    observed(f'Oracle restart appends the offline transaction and preserves prior {name} positions and snapshots')
                if options.raw_values:
                    required(lambda:raw_rows('RIVO_SYNC_RAW_ROWS',True)==['1|00ff10','2|<NULL>','3|aa0080']
                             and raw_rows('RIVO_SYNC_RAW_KEYLESS')==['ffff00'],
                             'Oracle archived RAW restart',60)
                    if options.clickhouse:
                        required(lambda:ch_raw_rows('RIVO_SYNC_RAW_ROWS',True)==['1|00ff10','2|<NULL>','3|aa0080']
                                 and ch_raw_rows('RIVO_SYNC_RAW_KEYLESS')==['ffff00'],
                                 'ClickHouse resumes Oracle archived RAW after restart',90)
                        observed('ClickHouse resumes the Oracle archived SCN with the original keyless identity')
                    observed('Oracle RAW bytes resume from the original SCN and retain binary row images')
                if mysql_protocol_target:
                    required(lambda:mysql_types()==['5A|12345678901234567890123456.123456789012|<NULL>']
                             and mysql_binary_keys()==['000AFF8020|2','00FF10|3','81FF00|1']
                             and mysql_keyless_raw()==['FFFF00'],
                             f'{mysql_name} consumes the original archived SCN after forced restart',90)
                    assert original_mysql_snapshots==mysql_sql(mysql_snapshot_query)
                    observed(f'{mysql_name} resumes at the original Oracle SCN and keeps each original snapshot')
                for name,(query,schema,_,_) in relational_targets.items():
                    required(lambda:relational_values(query,schema,
                            ['5A|12345678901234567890123456.123456789012|<NULL>'],
                            ['000AFF8020|2','00FF10|3','81FF00|1'],['FFFF00']),
                            f'{name} applies Oracle archives from the original SCN after forced restart',90)
                    snapshot_query,snapshot_ids=relational_snapshots[name]
                    assert snapshot_ids==query(snapshot_query)
                    observed(f'{name} applies offline Oracle work at the original SCN with the original snapshots')
                if options.kingbase_target:
                    required(lambda:kb_types()==['5A|12345678901234567890123456.123456789012|<NULL>']
                             and kb_binary_keys()==['000AFF8020|2','00FF10|3','81FF00|1'],
                             'Kingbase consumes archived Oracle work after forced restart',90)
                    assert original_kb_snapshots==kb_sql(kb_snapshot_query)
                    observed('Kingbase resumes Oracle at the original SCN and keeps each original snapshot')
                if options.dm_target:
                    required(lambda:dm_types()==['5A|12345678901234567890123456.123456789012|<NULL>']
                             and dm_binary_keys()==['000AFF8020|2','00FF10|3','81FF00|1'],
                             'Dameng consumes archived Oracle work after forced restart',120)
                    assert original_dm_snapshots==dm_sql(dm_snapshot_query)
                    observed('Dameng resumes Oracle at the original SCN and keeps each original snapshot')
                if options.doris_target:
                    required(lambda:analytics_values(doris_sql,'doris_app',2),'Oracle archived Doris restart',180)
                    observed('Doris resumes offline Oracle work on the original SCN')
                if options.hive_target:
                    required(lambda:analytics_values(hive_sql,'hive_app',2),'Oracle rows in the Hive ACID view',240)
                    hive_next,new_receipts=required(lambda:hive_cut(len(source_tables)),
                                                    'Hive acknowledges the recovered Oracle archive',240)
                    assert int(hive_next['payload']['scn'])>int(hive_prior['payload']['scn'])
                    assert hive_receipts<new_receipts,'Hive did not retain and advance its prior native receipts'
                    observed('Hive resumes offline Oracle work on the original SCN')
                if options.text_json:
                    required(lambda:target_sql('SELECT "PAYLOAD"->>\'after\' FROM copy_app."RIVO_JSON_ROWS" '
                                               'WHERE "ID"=4')=='restart'
                             and target_sql('SELECT "payload"->>\'value\' FROM copy_app."RIVO_JSON_KEYLESS"')=='8',
                             'Oracle archived JSON restart',60)
                    assert snapshots==target_sql('SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')
                    observed('JSON CDC resumes after SIGKILL with the original Flashback snapshot IDs')
                if options.date_values:
                    required(lambda:date_rows('RIVO_DATE_ROWS',key=True)==
                             ['1|<NULL>','2|2024-03-10 02:17:19','3|2025-01-01 00:00:00']
                             and date_rows('RIVO_DATE_KEYLESS')==['2024-03-10 02:11:00'],
                             'Oracle DATE archived restart',60)
                    assert snapshots==target_sql('SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')
                    observed('Oracle DATE offline insert and keyless update resume after SIGKILL with original snapshot IDs')

                if options.virtual_columns:
                    required(lambda:virtual_rows(True)==['1|-8|4|-16|-4|-12|-12|-32','2|<NULL>|6|<NULL>|<NULL>|<NULL>|<NULL>|<NULL>',
                                                          '3|11|<NULL>|22|<NULL>|<NULL>|<NULL>|<NULL>']
                             and virtual_rows()==['-9|-3|-18|-12|-6|-36|27','4|1|8|5|3|15|4'],'Oracle virtual NUMBER restart',60)
                    assert virtual_rows(True,decimal=True)==['1|-8.12|4.005|-32.52060|-12.345|-12.125',
                                                           '2|<NULL>|6.001|<NULL>|<NULL>|<NULL>',
                                                           '3|11.23|<NULL>|<NULL>|<NULL>|<NULL>']
                    assert virtual_rows(decimal=True)==['-9.90|-3.010|29.79900|-38.730|-6.890','-4.20|1.001|-4.20420|-9.597|-5.201']
                    assert snapshots==target_sql('SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id')
                    observed('PostgreSQL resumes integer and decimal virtual NUMBER after the Oracle archived gap with its original snapshot IDs')

                if options.character_pipeline:
                    oracle_character_evidence.verify_pipeline(
                        sql,target_sql,progress,rotate,lambda:stop_platform(force=True),
                        lambda:start_platform(config,'worker-character-restart.log'),required,output,observed)
                    return

                if options.savepoint_pipeline:
                    required(lambda:target_sql('SELECT "NOTE" FROM copy_peer_app."RIVO_ORDERS" WHERE "ID"=4',
                                               checked=False)=='offline',
                             'Secondary Oracle subscription reaches the original good commit',60)

                    def receipt_and_rows(schema, metadata):
                        state=target_sql(f"""
                            SELECT json_build_object(
                                'orders',(SELECT json_agg(json_build_array("ID","NOTE") ORDER BY "ID")
                                          FROM {schema}."RIVO_ORDERS"),
                                'keyless',(SELECT json_agg("VALUE" ORDER BY "VALUE")
                                           FROM {schema}."RIVO_KEYLESS"),
                                'snapshots',(SELECT json_agg(json_build_array(table_id,snapshot_id,next_part,row_count)
                                                             ORDER BY table_id) FROM {metadata}.rm_sink_table),
                                'checkpoint',(SELECT json_build_array(stream_seq,transaction_id,transaction_hash)
                                              FROM {metadata}.rm_sink_job));
                        """)
                        return json.loads(state)

                    def native_cut():
                        return {key:receipt_and_rows(schema,metadata) for key,schema,metadata in (
                            ('pg','copy_app','copy_meta'),('pg_peer','copy_peer_app','copy_peer_meta'))}

                    def source_rows(scn):
                        assert scn.isdecimal()
                        result=sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
                            SELECT 'ORDER|'||id||'|'||note FROM rivo_app.rivo_orders AS OF SCN {scn} ORDER BY id;
                            SELECT 'KEYLESS|'||value FROM rivo_app.rivo_keyless AS OF SCN {scn} ORDER BY value;
                            """,checked=False)
                        assert result.returncode==0,(scn,result.stdout,result.stderr)
                        lines=[line.strip().split('|',2) for line in result.stdout.splitlines() if '|' in line]
                        return {
                            'orders':[[int(row[1]),row[2]] for row in lines if row[0]=='ORDER'],
                            'keyless':[int(row[1]) for row in lines if row[0]=='KEYLESS'],
                        }

                    def drained_cut():
                        status=progress()
                        if not status.get('capture_scn') or 'captured_sequence' not in status:
                            return None
                        views=native_cut()
                        if all(item['checkpoint'][0]==int(status['captured_sequence']) for item in views.values()):
                            return status,views
                        return None

                    before_savepoint,previous=required(drained_cut,'Both target receipts reach the captured position',45)
                    assert previous['pg']['orders']==previous['pg_peer']['orders']
                    assert previous['pg']['keyless']==previous['pg_peer']['keyless']

                    def retained_cut(prior, orders, keyless, description):
                        def retained():
                            point=drained_cut()
                            if point is None:
                                return None
                            status,views=point
                            for target,view in views.items():
                                if view['orders']!=orders or view['keyless']!=keyless:
                                    return None
                                assert view['snapshots']==prior[target]['snapshots']
                                assert view['checkpoint'][0]>prior[target]['checkpoint'][0]
                                assert view['checkpoint'][1] and view['checkpoint'][2]
                            assert all(status.get(field) is None for field in ('error_code','error_stage')), status
                            return status,views
                        return required(retained,description,75)

                    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
                        INSERT INTO rivo_app.rivo_orders VALUES (71,'savepoint-prefix-kept');
                        INSERT INTO rivo_app.rivo_keyless VALUES (887);
                        INSERT INTO rivo_app.rivo_keyless VALUES (887);
                        SAVEPOINT fixture_cut;
                        UPDATE rivo_app.rivo_orders SET note='savepoint-rolled-back' WHERE id=1;
                        DELETE FROM rivo_app.rivo_keyless WHERE value=887 AND ROWNUM=1;
                        INSERT INTO rivo_app.rivo_keyless VALUES (889);
                        ROLLBACK TO fixture_cut;
                        UPDATE rivo_app.rivo_orders SET note='savepoint-suffix-kept' WHERE id=1;
                        COMMIT;""")
                    rotate()
                    old_orders=previous['pg']['orders']
                    old_keyless=previous['pg']['keyless'] or []
                    assert all(row[0]<71 for row in old_orders) and all(value<887 for value in old_keyless)
                    orders=[[key,'savepoint-suffix-kept' if key==1 else note] for key,note in old_orders]
                    orders.append([71,'savepoint-prefix-kept'])
                    online_status,online=retained_cut(previous,orders,old_keyless+[887,887],
                                                       'Both targets reach the first committed savepoint result')
                    online_source=source_rows(online_status['capture_scn'])
                    assert online_source=={'orders':orders,'keyless':old_keyless+[887,887]},online_source
                    observed('Both PostgreSQL subscriptions apply the surviving savepoint changes and retain duplicate keyless rows')

                    stop_platform(force=True)
                    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
                        UPDATE rivo_app.rivo_orders SET note='savepoint-offline-kept' WHERE id=71;
                        SAVEPOINT offline_cut;
                        UPDATE rivo_app.rivo_orders SET id=73 WHERE id=71;
                        DELETE FROM rivo_app.rivo_orders WHERE id=1;
                        INSERT INTO rivo_app.rivo_keyless VALUES (889);
                        ROLLBACK TO offline_cut;
                        DELETE FROM rivo_app.rivo_keyless WHERE value=887 AND ROWNUM=1;
                        INSERT INTO rivo_app.rivo_orders VALUES (72,'offline-tail-kept');
                        COMMIT;""")
                    rotate()
                    assert native_cut()==online
                    start_platform(config,'worker-savepoint-restart.log')
                    offline_orders=[[key,'savepoint-offline-kept' if key==71 else note] for key,note in orders]
                    offline_orders.append([72,'offline-tail-kept'])
                    offline_status,offline=retained_cut(online,offline_orders,old_keyless+[887],
                                                         'Both original subscriptions resume with only offline survivors')
                    offline_source=source_rows(offline_status['capture_scn'])
                    assert offline_source=={'orders':offline_orders,'keyless':old_keyless+[887]},offline_source
                    assert int(before_savepoint['capture_scn'])<int(online_status['capture_scn'])<int(offline_status['capture_scn'])
                    (output/'savepoint-target-receipts.json').write_text(json.dumps({
                        'before':{'sourcePosition':before_savepoint['sourcePosition'],'targets':previous},
                        'online':{'sourcePosition':online_status['sourcePosition'],'targets':online,'flashback':online_source},
                        'restart':{'sourcePosition':offline_status['sourcePosition'],'targets':offline,'flashback':offline_source},
                    },indent=2)+'\n')
                    observed('Both original PostgreSQL receipts advance after SIGKILL with no canceled row changes or resnapshot')
                    return

                if options.source_restart or listener_switch:
                    receipt_sql='SELECT stream_seq,transaction_id,transaction_hash FROM copy_meta.rm_sink_job'
                    snapshot_sql='SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id'
                    def ready_source_cut():
                        status=progress()
                        receipt=target_sql(receipt_sql)
                        return (status,receipt) if status.get('sourcePosition') and receipt.startswith(str(status.get('captured_sequence','-'))+'|') else None

                    before, receipt=required(ready_source_cut,'target reaches the original Oracle archive cut',60)
                    snapshots=target_sql(snapshot_sql)
                    assert snapshots and before['capture_scn']
                    old_port=execute('docker','port',oracle,'1521/tcp').stdout.strip()
                    if listener_switch:
                        assert 'UPSTREAM_CONNECTED' in (output/'listener-a.log').read_text()
                        listener_switch[0]()
                    else:
                        sql('SHUTDOWN ABORT')

                    def unavailable_capture():
                        status=progress()
                        stage=status.get('error_stage') or status.get('worker_error_stage')
                        return status if status.get('capture_scn')==before['capture_scn'] and stage in (
                            'SOURCE_CONNECT','SOURCE_READ') else None

                    waiting=required(unavailable_capture,'Worker detects the stopped source at its durable SCN',55)
                    assert target_sql(receipt_sql)==receipt and target_sql(snapshot_sql)==snapshots
                    assert waiting.get('error_stage') not in ('DDL','SOURCE_DECODE')
                    if listener_switch:
                        observed('Loss of all configured JDBC routes holds the durable SCN, receipt and snapshots')
                        listener_switch[1]()
                    else:
                        observed('Oracle process loss leaves the original captured SCN, target receipt and snapshots in place')
                        sql('STARTUP')

                    assert execute('docker','port',oracle,'1521/tcp').stdout.strip()==old_port
                    required(lambda:sql("SELECT open_mode FROM v$pdbs WHERE name='FREEPDB1';",checked=False).stdout.strip()
                             =='READ WRITE','same Oracle listener and PDB recover',options.startup_timeout)
                    sql("ALTER SESSION SET CONTAINER=FREEPDB1;\n"
                        "UPDATE rivo_app.rivo_orders SET note='oracle-source-returned' WHERE id=1;\nCOMMIT;")
                    rotate()
                    required(lambda:row_note()=='oracle-source-returned',
                             'the same task automatically applies new archived work after source restart',90)
                    after, new_receipt=required(ready_source_cut,'same PostgreSQL target confirms the new Oracle archive position',60)
                    assert int(after['capture_scn'])>int(before['capture_scn']) and new_receipt!=receipt
                    assert target_sql(snapshot_sql)==snapshots
                    for field in ('databaseId','resetlogsScn','pdbGuid','pdbUid','pdbIncarnation'):
                        assert before['sourcePosition']['payload'][field]==after['sourcePosition']['payload'][field]
                    if listener_switch:
                        assert 'UPSTREAM_CONNECTED' in (output/'listener-b.log').read_text()
                        observed('The existing task reconnects via the second JDBC route and resumes the same Oracle SCN lineage and snapshots')
                    else:
                        observed('The Oracle task automatically resumes at the stable listener with the original DBID, incarnation, SCN lineage and snapshots')

                if options.archive_file_loss:
                    receipt_sql='SELECT stream_seq,transaction_id,transaction_hash FROM copy_meta.rm_sink_job'
                    snapshot_sql='SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id'

                    def confirmed_cut():
                        status=progress()
                        receipt=target_sql(receipt_sql)
                        if status.get('capture_scn') and receipt.startswith(str(status.get('captured_sequence','-'))+'|'):
                            return status,receipt
                        return None

                    original, receipt=required(confirmed_cut,'target acknowledges the original SCN',60)
                    snapshots=target_sql(snapshot_sql)
                    old_note=row_note()
                    stop_platform(force=True)
                    rotate()
                    thread,sequence=sql("SELECT thread#||' '||sequence# FROM v$log WHERE status='CURRENT';").stdout.split()
                    assert thread.isdecimal() and sequence.isdecimal()
                    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
                        UPDATE rivo_app.rivo_orders SET note='archive-file-restored' WHERE id=1;
                        COMMIT;""")
                    rotate()
                    archived=sql(f"""SELECT DISTINCT name FROM v$archived_log
                        WHERE thread#={thread} AND sequence#={sequence} AND name IS NOT NULL
                          AND status='A' AND deleted='NO'
                          AND resetlogs_change#=(SELECT resetlogs_change# FROM v$database);""").stdout.strip()
                    assert archived.startswith('/') and len(archived.splitlines())==1, archived
                    held=archived+'.rivo-file-loss'
                    execute('docker','exec',oracle,'mv','--',archived,held)
                    try:
                        start_platform(config,'worker-archive-file-loss.log')

                        def read_failure():
                            status=progress()
                            # The worker classifies a missing archive during decoding as a log gap.
                            for prefix in ('','worker_'):
                                if (status.get(prefix+'error_stage') in ('SOURCE_READ','SOURCE_DECODE')
                                        and status.get(prefix+'error_code')=='ORACLE_ARCHIVE_LOG_GAP'):
                                    return status
                            return None

                        failed=required(read_failure,'LogMiner detects the missing physical archive file',75)
                        assert failed['capture_scn']==original['capture_scn']
                        assert target_sql(receipt_sql)==receipt and target_sql(snapshot_sql)==snapshots and row_note()==old_note
                        observed('A cataloged archive with no physical file leaves the durable SCN, rows and receipts unchanged')
                    finally:
                        stop_platform(force=True)
                        execute('docker','exec',oracle,'mv','--',held,archived)
                    start_platform(config,'worker-archive-file-restored.log')
                    route='/api/tasks/oracle_native'
                    def paused_capture():
                        task=api(route)
                        return task if task.get('status',{}).get('run_state')=='ERROR' else None

                    paused=required(paused_capture,'Controller reads the paused capture',60)
                    assert api(route+'/actions',{'action':'RESUME','expectedRevision':paused['revision'],
                                                'errorCount':int(paused['status']['error_count'])})
                    required(lambda:row_note()=='archive-file-restored','replay of the restored archive',90)
                    resumed,new_receipt=required(confirmed_cut,'target acknowledges the restored archive',60)
                    assert int(resumed['capture_scn'])>int(original['capture_scn']) and new_receipt!=receipt
                    assert target_sql(snapshot_sql)==snapshots
                    observed('Restoring the same archive file and restarting replays the original commit with the same snapshots')

                if options.ddl_review:
                    def ddl_cut():
                        return (
                            target_sql('SELECT stream_seq,transaction_id,transaction_hash FROM copy_meta.rm_sink_job'),
                            target_sql('SELECT snapshot_id FROM copy_meta.rm_sink_table ORDER BY table_id'),
                            target_sql('SELECT "ID","NOTE" FROM copy_app."RIVO_ORDERS" ORDER BY "ID"'),
                            target_sql("SELECT column_name FROM information_schema.columns WHERE table_schema='copy_app' "
                                       "AND table_name='RIVO_ORDERS' ORDER BY ordinal_position"),
                        )

                    def drained_ddl_cut():
                        status=progress()
                        scopes=('copy_meta','peer_meta') if options.ddl_apply_column else ('copy_meta',)
                        if status.get('capture_scn') and all(status.get('captured_sequence')==target_sql(
                                f'SELECT stream_seq FROM {schema}.rm_sink_job',checked=False) for schema in scopes):
                            return status,ddl_cut()
                        return None

                    review_start,original_cut=required(drained_ddl_cut,'Oracle target reaches the original DDL cut',45)
                    durable=review_start['capture_scn']
                else:
                    durable=progress()['capture_scn']
                column_type,source_value,target_value,target_expr,target_type={
                    'NUMBER':('NUMBER(12)','765' if options.ddl_track_dictionary else '876',
                              '765' if options.ddl_track_dictionary else '876','"EXTRA"','bigint'),
                    'DATE':('DATE',"TO_DATE('2025-07-09 13:45:56','YYYY-MM-DD HH24:MI:SS')",
                            '2025-07-09 13:45:56','"EXTRA"','timestamp without time zone'),
                    'RAW':('RAW(16)',"HEXTORAW('00FF1000')",'00ff1000',"""encode("EXTRA",'hex')""",'bytea'),
                }[options.ddl_column_type]
                if options.ddl_track_dictionary:
                    stop_platform(force=True)
                    sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
                        UPDATE rivo_app.rivo_orders SET note='old archived layout' WHERE id=1;
                        COMMIT;
                        ALTER TABLE rivo_app.rivo_orders ADD EXTRA {column_type};
                        UPDATE rivo_app.rivo_orders SET note='new archived layout',extra={source_value} WHERE id=1;
                        COMMIT;""")
                    rotate()
                    start_platform(config,'worker-dictionary-restart.log')
                else:
                    sql(f'ALTER SESSION SET CONTAINER=FREEPDB1;\nALTER TABLE rivo_app.rivo_orders ADD EXTRA {column_type};')
                    rotate()
                def ddl_pause():
                    status=progress()
                    if status.get('run_state')=='ERROR':
                        assert status.get('error_code')=='ORACLE_REDO_DDL_REQUIRES_PLAN', (
                            status.get('error_code'),status.get('error_stage'))
                        return status
                    return None
                result=required(ddl_pause,'Oracle DDL accepted as a typed refusal',
                                210 if options.ddl_track_dictionary else 60)
                if options.ddl_track_dictionary:
                    assert int(result['capture_scn'])>int(durable)
                    assert all(target_sql(f'SELECT "NOTE" FROM {schema}."RIVO_ORDERS" WHERE "ID"=1')=='old archived layout'
                               for schema in ('copy_app','peer_app'))
                    assert ddl_cut()[1]==original_cut[1]
                    original_cut=ddl_cut()
                    durable=result['capture_scn']
                    observed('Restart reads the original archived dictionary and delivers the old-layout transaction before DDL')
                assert result['capture_scn']==durable and result['error_stage']=='DDL'
                observed('Unreviewed Oracle DDL stops at the preserved SCN and exposes the DDL phase')
                if options.ddl_review:
                    route='/api/tasks/oracle_native/capture-recovery'
                    scope='CURRENT_ORACLE_PDB_CATALOG_VS_JOURNAL'

                    def report(state,columns=None,code=None):
                        current=api(route)
                        schema=current.get('schemaDrift',{})
                        if schema.get('scope')!=scope or schema.get('state')!=state:
                            return None
                        if code is not None and schema.get('code')!=code:
                            return None
                        if columns is not None:
                            changes=schema.get('tables',[])
                            if len(changes)!=1 or changes[0]['columns']['added']!=columns:
                                return None
                        return current

                    first=required(lambda:report('CHANGES_VISIBLE',['EXTRA']),'Oracle current PDB schema diff',45)
                    assert first['phase']=='DDL' and first['sourceAdmission']=='SOURCE_CHECKPOINT_AVAILABLE'
                    assert first['scope']=='UNPROVEN_SOURCE_RANGE'
                    assert set(first['affectedSubscriptions'])==({'pg','peer'} if options.ddl_apply_column else {'pg'})
                    assert first['actions']==['PRESERVE_SOURCE_LOGS','REVIEW_NEW_BASELINE']
                    original_table,=first['schemaDrift']['tables']
                    assert (original_table['database'],original_table['table'],original_table['change'])==(
                        'RIVO_APP','RIVO_ORDERS','TABLE_CHANGED')
                    assert original_table['recordedVersion']==1 and ddl_cut()==original_cut
                    observed('Oracle capture review reports the saved schema against the current PDB without changing either cut')

                    if options.ddl_apply_column:
                        cut=first['errorGeneration']
                        assert first['oracleColumnReviewAvailable']
                        task_route='/api/tasks/oracle_native'
                        def post(route,body,request=None,token='RM_ORACLE_TEST_TOKEN'):
                            headers={'Authorization':'Bearer '+env[token],'Content-Type':'application/json',
                                     'X-Request-ID':request or 'oracle_'+secrets.token_hex(12)}
                            interaction=urllib.request.Request(base+task_route+route,data=json.dumps(body).encode(),headers=headers)
                            with opener.open(interaction,timeout=150 if options.ddl_track_dictionary else 90) as response:
                                return json.load(response)
                        def ddl_cli(action,*args,checked=True):
                            result=execute(*program,action,str(task_file),*map(str,args),env=env,checked=False,
                                           timeout=180 if options.ddl_track_dictionary else 120)
                            if checked and result.returncode:
                                codes=sorted(set(re.findall(r'(?:ORACLE|MYSQL|JOURNAL|SOURCE|POSTGRESQL|REPAIR)_[A-Z0-9_]+|ORA-\d+',result.stderr)))
                                raise AssertionError(f'{action} rejected with {codes}')
                            return result
                        review_input={'failureGeneration':cut,'expectedRevision':api(task_route)['revision']}
                        try:
                            post('/oracle-column/review',review_input,token='RM_ORACLE_TEST_VIEWER')
                        except urllib.error.HTTPError as denied:
                            assert denied.code==403
                        else:
                            raise AssertionError('Viewer could review the historical Oracle column operation')
                        review=post('/oracle-column/review',review_input)
                        if not options.ddl_track_dictionary:
                            assert json.loads(ddl_cli('plan-oracle-column',cut).stdout)==review
                        plan=review['plan']
                        assert plan['column']=='EXTRA' and plan['schemaVersion']==2
                        if options.ddl_column_type=='NUMBER':
                            assert plan['precision']==12 and plan['scale']==0 and 'oracleType' not in plan
                        else:
                            assert plan['oracleType']==column_type
                        assert set(plan['destinations'])=={'pg','peer'}
                        assert plan['sourceBeforeSha256']==first['checkpointHash'] and ddl_cut()==original_cut
                        request='oracle_apply_column_'+secrets.token_hex(8)
                        if not options.ddl_track_dictionary:
                            denied=ddl_cli('apply-oracle-column',cut,'0'*64,request,checked=False)
                            assert denied.returncode and 'ORACLE_DDL_APPROVED_PLAN_CHANGED' in denied.stderr,denied.stderr
                        assert ddl_cut()==original_cut
                        target_sql("""
                            CREATE FUNCTION archive_journal.refuse_definition_fixture() RETURNS trigger
                            LANGUAGE plpgsql AS $$
                            BEGIN
                                IF NEW.schema_version=2 THEN RAISE EXCEPTION 'ORACLE_COLUMN_TEST_JOURNAL_FAILURE'; END IF;
                                RETURN NEW;
                            END
                            $$;
                            CREATE TRIGGER refuse_definition_fixture BEFORE INSERT ON archive_journal.rm_schema
                            FOR EACH ROW EXECUTE FUNCTION archive_journal.refuse_definition_fixture();
                        """)
                        failed=ddl_cli('apply-oracle-column',cut,review['sha256'],request,checked=False)
                        assert failed.returncode and 'ORACLE_COLUMN_TEST_JOURNAL_FAILURE' in failed.stderr,failed.stderr
                        target_sql('DROP TRIGGER refuse_definition_fixture ON archive_journal.rm_schema; '
                                   'DROP FUNCTION archive_journal.refuse_definition_fixture();')
                        assert ddl_cut()==original_cut
                        assert target_sql("SELECT count(*) FROM information_schema.columns "
                                          "WHERE table_schema IN ('copy_app','peer_app') "
                                          "AND table_name='RIVO_ORDERS' AND column_name='EXTRA'")=='0'
                        observed('Failure during journal schema commit rolls back both native column changes and the source cut')
                        apply_input=dict(review_input,approvedSha256=review['sha256'])
                        post('/oracle-column/apply',apply_input,request=request)
                        operation=required(lambda:next((op for op in api(task_route).get('operations',[])
                                                       if op['id']==request and op['status']!='PENDING'),None),
                                           'Controller completes the native Oracle migration',
                                           180 if options.ddl_track_dictionary else 90)
                        assert operation['status']=='SUCCEEDED',operation.get('code')
                        receipt=operation['result']
                        assert receipt==json.loads(ddl_cli('apply-oracle-column',cut,review['sha256'],request).stdout)
                        assert receipt['receipt']['plan']==plan
                        assert int(plan['closedScn'])>=int(plan['eventScn'])
                        if options.ddl_track_dictionary:
                            assert int(plan['closedScn'])>int(plan['eventScn'])
                        assert target_sql("SELECT (captured::jsonb)->'payload'->>'scn' FROM archive_journal.rm_job")==plan['closedScn']
                        for schema in ('copy_app','peer_app'):
                            assert target_sql(f'SELECT count(*) FROM {schema}."RIVO_ORDERS" WHERE "EXTRA" IS NOT NULL')=='0'
                            assert target_sql(f'SELECT pg_typeof("EXTRA") FROM {schema}."RIVO_ORDERS" WHERE "ID"=1')==target_type
                        assert ddl_cut()[:3]==original_cut[:3]
                        observed('The exact Oracle archive plan applies a nullable column atomically to both PostgreSQL targets and replays its receipt')
                        stop_platform(force=True)
                        if not options.ddl_track_dictionary:
                            sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
                                UPDATE rivo_app.rivo_orders SET extra={source_value} WHERE id=1;
                                COMMIT;""")
                            rotate()
                        start_platform(config,'oracle-after-column.log')
                        revision=required(lambda:api(task_route).get('revision'),'Controller restarts with the paused migration',60)
                        post('/actions',{'action':'RESUME','errorCount':receipt['receipt']['resumeGeneration'],
                                         'expectedRevision':revision})
                        def resumed_values():
                            status=progress()
                            if status.get('run_state')=='ERROR':
                                detail=api(route)
                                native=detail.get('blockedArchiveEvent',{}).get('event',{})
                                if native:
                                    rows=mine_archive(sql,native['archiveStartScn'],native['archiveEndScnExclusive'],f"""
                                        SELECT operation||'|'||scn||'|'||status||'|'||info||'|'||sql_redo
                                        FROM v$logmnr_contents WHERE operation='DDL' AND src_con_name='FREEPDB1'
                                        AND scn>={plan['eventScn']} ORDER BY scn,rs_id,ssn;
                                    """).stdout
                                    detail['fixtureArchivedRows']=rows
                                elif options.ddl_track_dictionary:
                                    anchor=status['sourcePosition']['payload']
                                    end=sql("SELECT MAX(next_change#) FROM v$archived_log WHERE archived='YES' AND "
                                            "resetlogs_change#=(SELECT resetlogs_change# FROM v$database);").stdout.strip()
                                    audit=mine_archive(sql,anchor['archiveStartScn'],end,f"""
                                        SET LONG 32767 LONGCHUNKSIZE 32767
                                        SELECT JSON_OBJECT('scn' VALUE TO_CHAR(scn),'commitScn' VALUE TO_CHAR(commit_scn),
                                            'info' VALUE info,'status' VALUE status,'continues' VALUE csf,'xid' VALUE RAWTOHEX(xid),
                                            'recordSet' VALUE TRIM(rs_id),'statementSequence' VALUE ssn,'owner' VALUE seg_owner,
                                            'table' VALUE table_name,'rollback' VALUE rollback,
                                            'redoHex' VALUE RAWTOHEX(UTL_RAW.CAST_TO_RAW(sql_redo))
                                            NULL ON NULL RETURNING CLOB)
                                        FROM v$logmnr_contents WHERE operation='DDL' AND src_con_name='FREEPDB1'
                                          AND scn>={plan['eventScn']} ORDER BY scn,rs_id,ssn;
                                    """,dictionary_start=anchor['archiveDictionaryStartScn'],checked=False)
                                    detail['fixtureArchivedRows']=audit.stdout
                                (output/'oracle-column-resume-refusal.json').write_text(json.dumps(detail,indent=2)+'\n')
                                raise AssertionError('Resume encountered '+str(status.get('error_code'))+' at '+str(status.get('capture_scn')))
                            if options.ddl_track_dictionary:
                                return all(target_sql(f'SELECT "NOTE",{target_expr} FROM {schema}."RIVO_ORDERS" WHERE "ID"=1')
                                           =='new archived layout|'+target_value for schema in ('copy_app','peer_app'))
                            return all(target_sql(f'SELECT {target_expr} FROM {schema}."RIVO_ORDERS" WHERE "ID"=1')==target_value
                                       for schema in ('copy_app','peer_app'))
                        required(resumed_values,'original Oracle archive capture resumes after approved column addition',
                                 180 if options.ddl_track_dictionary else 90)
                        assert ddl_cut()[1]==original_cut[1]
                        observed('Both subscriptions reuse the original snapshots and resume Oracle archive CDC with the added column')
                        if options.ddl_track_dictionary:
                            return
                        _,safe_cut=required(drained_ddl_cut,'both subscriptions drain post-migration CDC',60)
                        sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
                            UPDATE rivo_app.rivo_orders SET note='pending before next DDL' WHERE id=1;
                            COMMIT;
                            ALTER TABLE rivo_app.rivo_orders ADD EXTRA_LATER NUMBER(12);""")
                        rotate()
                        required(lambda:progress().get('error_code')=='ORACLE_REDO_DDL_REQUIRES_PLAN',
                                 'Oracle historical DDL blocks a mixed archive',60)
                        denied=ddl_cli('plan-oracle-column',api(route)['errorGeneration'],checked=False)
                        assert denied.returncode and 'ORACLE_DDL_PRECEDING_TRANSACTIONS_REQUIRE_REPLAY' in denied.stderr,denied.stderr
                        assert ddl_cut()==safe_cut
                        observed('A committed transaction ahead of the next archived DDL prevents approval and holds the original cuts')
                        return

                    if options.ddl_fingerprint:
                        evidence=first.get('blockedArchiveEvent',{})
                        event=evidence.get('event',{})
                        anchor=review_start['sourcePosition']['payload']
                        upper=event.get('archiveEndScnExclusive') or sql(
                            "SELECT MAX(next_change#) FROM v$archived_log WHERE archived='YES' AND "
                            "resetlogs_change#=(SELECT resetlogs_change# FROM v$database);").stdout.strip()
                        assert upper.isdecimal() and durable.isdecimal()
                        raw=mine_archive(sql,anchor['archiveStartScn'],upper,f"""
                            SET LONG 32767 LONGCHUNKSIZE 32767
                            SELECT JSON_OBJECT('eventScn' VALUE TO_CHAR(scn),'recordSetId' VALUE TRIM(rs_id),
                                'statementSequence' VALUE TO_CHAR(ssn),'info' VALUE info,'status' VALUE status,
                                'continues' VALUE csf,'rollback' VALUE rollback,'pdbUid' VALUE TO_CHAR(src_con_uid),
                                'pdbGuid' VALUE RAWTOHEX(src_con_guid),
                                'redoHex' VALUE RAWTOHEX(UTL_RAW.CAST_TO_RAW(sql_redo)) NULL ON NULL RETURNING CLOB)
                            FROM v$logmnr_contents WHERE operation='DDL' AND src_con_name='FREEPDB1' AND scn>{durable}
                            ORDER BY commit_scn,RAWTOHEX(xid),scn,rs_id,ssn;
                        """).stdout
                        rows=[json.loads(line) for line in raw.splitlines() if line.lstrip().startswith('{')]
                        (output/'oracle-ddl-blocked-archive.json').write_text(
                            json.dumps({'report':evidence,'rows':rows},indent=2)+'\n')
                        assert evidence.get('state')=='OBSERVED',evidence
                        matches=[row for row in rows if all(row.get(key)==event.get(key)
                                 for key in ('eventScn','recordSetId','statementSequence'))]
                        item,=matches
                        assert item['status']==item['continues']==item['rollback']==0
                        kinds={'USER DDL':'USER_DDL','USER DDL (PlSql=0 RecDep=0)':'USER_DDL',
                               'INTERNAL DDL':'INTERNAL_DDL'}
                        assert kinds[item['info']]==event['kind']
                        assert hashlib.sha256(bytes.fromhex(item['redoHex'])).hexdigest()==event['decodedSqlSha256']
                        assert event['checkpointSha256']==first['checkpointHash']
                        action=first['blockedArchiveOperation']
                        assert action=={'state':'MATCHED','kind':'ADD_NULLABLE_NUMBER','owner':'RIVO_APP',
                                        'table':'RIVO_ORDERS','column':'EXTRA','precision':12,'scale':0},action
                        observed('The blocked failure fingerprint matches the exact archived DDL row')

                    sql('ALTER SESSION SET CONTAINER=FREEPDB1;\n'
                        'ALTER TABLE rivo_app.rivo_orders ADD EXTRA_NOTE VARCHAR2(30 BYTE);')
                    if options.ddl_fingerprint:
                        sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
                            INSERT INTO rivo_app.rivo_orders (id,note,extra_note) VALUES
                                (84,'later-load','later-unapplied');
                            COMMIT;""")
                        rotate()
                    later=required(lambda:report('CHANGES_VISIBLE',['EXTRA','EXTRA_NOTE']),
                                   'Oracle schema review sees a later DDL',45)
                    later_table,=later['schemaDrift']['tables']
                    assert later_table['recordedSha256']==original_table['recordedSha256']
                    assert later_table['liveSha256']!=original_table['liveSha256']
                    observed('A later PDB DDL updates the advisory live digest while preserving the recorded schema hash')

                    sql('ALTER SESSION SET CONTAINER=FREEPDB1;\n'
                        'ALTER TABLE rivo_app.rivo_orders ADD EXTRA_TIME TIMESTAMP(6);')
                    unavailable=required(lambda:report('UNAVAILABLE',code='ORACLE_REDO_COLUMN_TYPE_UNSUPPORTED'),
                                         'Out-of-profile Oracle schema view',45)
                    for lookup in (later,unavailable):
                        assert lookup['checkpointHash']==first['checkpointHash']
                        assert lookup['errorGeneration']==first['errorGeneration']
                        if options.ddl_fingerprint:
                            assert lookup['blockedArchiveEvent']==first['blockedArchiveEvent']
                            assert lookup['blockedArchiveOperation']==first['blockedArchiveOperation']
                    assert progress()['sourcePosition']==review_start['sourcePosition'] and ddl_cut()==original_cut
                    (output/'oracle-ddl-capture-review.json').write_text(
                        json.dumps({'first':first,'later':later,'unavailable':unavailable},indent=2)+'\n')
                    observed('An unsupported current Oracle shape reports its cause without moving the durable source and target cuts')
                    if options.ddl_fingerprint:
                        observed('Later archived Oracle DDL and DML leave the recorded fault fingerprint unchanged')
                if options.date_values:
                    start=sql('SELECT current_scn FROM v$database;').stdout.strip()
                    sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
                        INSERT INTO rivo_app.rivo_date_rows VALUES
                            (4,TO_DATE('1900-01-02 03:04:05 BC','YYYY-MM-DD HH24:MI:SS AD','NLS_DATE_LANGUAGE=AMERICAN'));
                        COMMIT;""")
                    end=sql('SELECT current_scn FROM v$database;').stdout.strip()
                    assert start.isdecimal() and end.isdecimal() and int(end)>int(start)
                    rotate()
                    probe=folder/'date-boundary.json'
                    probe.write_text(json.dumps({
                        'sourceId':'oracle-date-boundary','pdbName':options.pdb,'root':endpoint(root_service),
                        'pdb':endpoint(pdb_service),'tables':['RIVO_APP.RIVO_DATE_ROWS'],
                        'archiveWindow':{'startScn':start,'endScnExclusive':end,'decodeCommitted':True},
                    }))
                    denied=execute(*program,'probe-oracle',str(probe),env=env,checked=False)
                    assert denied.returncode and 'ORACLE_DATE_VALUE_OUT_OF_RANGE' in denied.stderr, denied.stderr
                    observed('A BCE Oracle DATE is refused in a closed native archive without losing its sign')
            finally:
                stop_platform()
                if dev:
                    (folder/'state').mkdir(exist_ok=True)
                    execute('docker', 'cp', dev + ':' + work + '/state/logs', str(folder/'state'), checked=False)
                    execute('docker', 'exec', dev, 'rm', '-rf', '--', work)
                for path in (folder/'state'/'logs').glob('*.log'):
                    log=path.read_text(errors='replace')
                    for name in ('RIVOMESH_ORACLE_PROBE_PASSWORD','POSTGRES_PASSWORD',
                                 'RM_ORACLE_TEST_TOKEN','RM_ORACLE_TEST_VIEWER','CLICKHOUSE_PASSWORD','MYSQL_ROOT_PASSWORD','OB_TENANT_PASSWORD','GS_PASSWORD','RM_ORACLE_GBASE_PASSWORD','KINGBASE_FIXTURE_PASSWORD','RM_PG_DM_PASSWORD','RM_RABBIT_PASSWORD',
                                 'RM_CLASSIC_ADMIN','RM_CLASSIC_READER','RM_ARTEMIS_PASSWORD'):
                        if env.get(name):
                            log=log.replace(env[name],'[REDACTED]')
                    (output/(path.stem+'-redacted.log')).write_text(log)
    finally:
        if long_transaction is not None and long_transaction.poll() is None:
            long_transaction.communicate('ROLLBACK;\nEXIT\n',timeout=30)
        if started_redis:
            execute('docker','stop','--time','10',redis)
        if started_kafka:
            execute('docker','stop','--time','20',kafka)
        if started_jetstream:
            execute('docker','stop','--time','20',jetstream,checked=False)
            execute('docker','rm','-f','-v',jetstream)
            if jetstream_volume:
                assert execute('docker','volume','inspect',jetstream_volume,checked=False).returncode!=0
        if started_rabbit:
            execute('docker','rm','-f','-v',rabbit)
        if started_classic:
            execute('docker','rm','-f','-v',classic)
        if started_pulsar:
            execute('docker','rm','-f','-v',pulsar)
            if pulsar_volume:
                assert execute('docker','volume','inspect',pulsar_volume,checked=False).returncode!=0
        if started_artemis:
            execute('docker','rm','-f','-v',artemis)
        if artemis_directory is not None:
            artemis_directory.cleanup()
        if started_rocket:
            execute('docker','rm','-f','-v',rocket)
        if started_nameserver:
            execute('docker','rm','-f','-v',nameserver)
        if rocket_network is not None:
            execute('docker','network','rm',rocket_network)
        if rocket_directory is not None:
            rocket_directory.cleanup()
        if classic_directory is not None:
            classic_directory.cleanup()
        if started_clickhouse:
            execute('docker','stop','--time','10',clickhouse,checked=False)
        if started_mysql:
            execute('docker','stop','--time','60' if options.oceanbase_target else '10',mysql)
        if ob_directory is not None:
            ob_directory.cleanup()
        if started_gbase:
            execute('docker','stop','--time','45',gbase)
        if started_gauss:
            execute('docker','stop','--time','30',gauss)
        if started_kingbase:
            execute('docker','stop','--time','15',kingbase)
        if started_dameng:
            execute('docker','stop','--time','20',dameng)
        if started_doris:
            execute('docker','stop','--time','30',doris)
        if hive_document is not None:
            hive_compose('down','-v','--remove-orphans',timeout=180)
        if started:
            execute('docker','stop','--time','30',target)


def historical_scn(options, oracle, sql, root_service, pdb_service, environment, observed):
    import copy
    redis = oracle + '-redis'
    thread = None
    worker = None
    sql("""GRANT SELECT ON sys.v_$transaction TO C##RIVO_PROBE;
        GRANT SELECT ON sys.v_$pdb_incarnation TO C##RIVO_PROBE;""")

    def broker(*parts):
        return execute('docker','exec',redis,'redis-cli',*parts).stdout.strip()

    def events(stream='ORACLE_HISTORICAL'):
        entries = json.loads(broker('--json','-2','XRANGE',stream,'-','+'))
        return [json.loads(dict(zip(fields[::2],fields[1::2]))['body']) for _,fields in entries]

    def changes(stream='ORACLE_HISTORICAL'):
        return [int(record['change']['after'][0]['value']) for record in events(stream) if record['kind']=='ROW']

    def data_commits(stream='ORACLE_HISTORICAL'):
        return [event['transactionId'] for event in events(stream)
                if event['kind']=='COMMIT' and not event['transactionId'].endswith(':archive')]

    def decode_cut(token):
        body = token.split('.')[0]
        return json.loads(base64.urlsafe_b64decode(body + '='*(-len(body)%4)))

    def encode_cut(cut):
        body = base64.urlsafe_b64encode(json.dumps(cut,separators=(',', ':')).encode()).decode().rstrip('=')
        return body + '.' + hashlib.sha256(body.encode()).hexdigest()

    def stop(process):
        if process is not None and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=12)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=8)

    try:
        execute('docker','run','-d','--pull=never','--name',redis,'-p','127.0.0.1::6379',
                '--memory','256m','redis:7.4.2-alpine','redis-server','--appendonly','yes',
                '--appendfsync','always','--maxmemory-policy','noeviction')
        redis_port = execute('docker','port',redis,'6379/tcp').stdout.strip().rsplit(':',1)[1]
        required(lambda: broker('PING')=='PONG','Redis ready for Oracle replay',30)
        with tempfile.TemporaryDirectory(prefix='rivomesh-oracle-scn-') as temp:
            root = Path(temp)
            config = root/'pipeline.json'
            java = (options.java,'-Xmx256m','-XX:ActiveProcessorCount=2','-cp',
                    str(options.artifact.resolve())+os.pathsep+str(options.jdbc_driver.resolve()),
                    'io.github.rivomesh.Main')
            credential = dict(username='C##RIVO_PROBE',password='${RIVOMESH_ORACLE_PROBE_PASSWORD}')
            definition = dict(formatVersion=1,pipelineId='oracle_historical',nodeId='oracle-history-test',
                              databases=['RIVO_APP'],source=dict(type='ORACLE',topology='SINGLE',
                                  clusterId='oracle-history',database=options.pdb,oracle=dict(
                                      root=dict(url=root_service,**credential),pdb=dict(url=pdb_service,**credential),
                                      tables=['RIVO_APP.RIVO_ORDERS'],archivePollMillis=500)),
                              targets=[dict(id='events',product='REDIS_STREAMS',syncMode='INCREMENTAL_ONLY',
                                  url=f'redis://127.0.0.1:{redis_port}/0',mappings={'RIVO_APP':'sales'},
                                  messaging=dict(stream='ORACLE_HISTORICAL'))],
                              journal=dict(mode='LOCAL',path='journal'),leaseMillis=6000,heartbeatMillis=500)

            def save(document):
                config.write_text(json.dumps(document))
                config.chmod(0o600)

            def check(document, expected=None):
                save(document)
                result=execute(*java,'check',str(config),env=environment,checked=False)
                if expected:
                    assert result.returncode and expected in result.stderr, result.stderr
                    observed(expected)
                    return None
                result.check_returncode()
                return json.loads(result.stdout)

            def start():
                with (options.output/'historical-worker.log').open('a') as log:
                    return subprocess.Popen([*java,'run',str(config)],env=environment,
                                            stdout=log,stderr=subprocess.STDOUT)

            def rotate():
                sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')

            def execute_pdb(statement):
                return sql('ALTER SESSION SET CONTAINER=FREEPDB1;\n'+statement)

            with (options.output/'historical-sqlplus.log').open('wb') as trace:
                thread = subprocess.Popen(['docker','exec','-i',oracle,'sqlplus','-L','-s','/','as','sysdba'],
                                          stdin=subprocess.PIPE,stdout=trace,stderr=subprocess.STDOUT,text=True)
            thread.stdin.write(f"WHENEVER SQLERROR EXIT FAILURE ROLLBACK\nALTER SESSION SET CONTAINER={options.pdb};\n"
                               "EXEC DBMS_SESSION.SET_IDENTIFIER('RIVO_SCN_SPANNING')\n"
                               "INSERT INTO rivo_app.rivo_orders (id,note) VALUES(21,'before cut, after commit');\n")
            thread.stdin.flush()
            active = required(lambda: sql("""SELECT t.start_scn FROM v$transaction t
                   JOIN v$session s ON s.saddr=t.ses_addr WHERE s.client_identifier='RIVO_SCN_SPANNING';""")
                   .stdout.strip(),'Oracle transaction active across the requested cut',40)
            prepared = check(definition)['oracleStartCut']
            token = prepared['preparedCut']
            parsed = decode_cut(token)
            position = parsed['position']['payload']
            assert int(position['archiveStartScn'])<=int(active)<int(prepared['scn']), (position,active)
            definition['source']['oracle']['startCut']=token
            check(definition,'ORACLE_HISTORICAL_START_NOT_ARCHIVED')
            assert not events()
            thread.stdin.write("INSERT INTO rivo_app.rivo_orders (id,note) VALUES(22,'after cut, same commit');\nCOMMIT;\nEXIT\n")
            thread.stdin.close()
            assert thread.wait(timeout=30)==0
            thread=None
            execute_pdb("INSERT INTO rivo_app.rivo_orders (id,note) VALUES(31,'after cut');\nCOMMIT;")
            rotate()
            assert check(definition)['oracleHistoricalStart']==prepared['scn']
            bad=copy.deepcopy(definition)
            bad['source']['oracle']['startCut']=token[:-1]+('0' if token[-1]!='0' else '1')
            check(bad,'ORACLE_HISTORICAL_CUT_INVALID')
            bad=copy.deepcopy(definition)
            identity=copy.deepcopy(parsed)
            identity['position']['payload']['pdbGuid']='0'*32
            bad['source']['oracle']['startCut']=encode_cut(identity)
            check(bad,'ORACLE_SOURCE_AUTHORITY_CHANGED')
            assert not events()
            save(definition)
            worker=start()
            required(lambda: changes()==[21,22,31] and
                     len(data_commits())==2,
                     'Complete historical transactions after a prepared cut',100)
            row_transactions = [event['transactionId'] for event in events() if event['kind']=='ROW']
            assert row_transactions[0]==row_transactions[1]!=row_transactions[2], row_transactions
            observed('Oracle replays both changes in the spanning transaction and excludes its earlier committed baseline')
            original=[event['id'] for event in events()]
            stop(worker)
            worker=None
            execute_pdb("INSERT INTO rivo_app.rivo_orders (id,note) VALUES(41,'retained while worker offline');\nCOMMIT;")
            rotate()
            worker=start()
            required(lambda: changes()==[21,22,31,41] and
                     len(data_commits())==3,
                     'Restart from the Oracle historical journal',100)
            assert [event['id'] for event in events()][:len(original)]==original
            observed('Oracle worker restart preserves historical delivery and only sends the newly retained transaction')
            stop(worker)
            worker=None
            later = copy.deepcopy(definition)
            later['pipelineId']='oracle_historical_later'
            later['journal']['path']='journal-later'
            later['targets'][0]['messaging']['stream']='ORACLE_LATER'
            later['source']['oracle']['startScn']=str(int(prepared['scn'])-1)
            check(later,'ORACLE_HISTORICAL_START_BEFORE_CUT')
            later['source']['oracle']['startScn']='99999999999999999999'
            check(later,'ORACLE_HISTORICAL_START_AHEAD')
            later_scn=sql('SELECT current_scn FROM v$database;').stdout.strip()
            assert int(later_scn)>int(prepared['scn'])
            later['source']['oracle']['startScn']=later_scn
            execute_pdb("INSERT INTO rivo_app.rivo_orders (id,note) VALUES(51,'after explicitly selected SCN');\nCOMMIT;")
            rotate()
            assert check(later)['oracleHistoricalStart']==later_scn
            worker=start()
            required(lambda: changes('ORACLE_LATER')==[51] and
                     len(data_commits('ORACLE_LATER'))==1,
                     'The later SCN excludes intervening commits',100)
            observed('Oracle reuses the prepared archive floor for a later SCN and excludes earlier commits')
            stop(worker)
            worker=None
            archive_floor=int(position['archiveStartScn'])
            archive=sql(f"""SELECT name FROM v$archived_log WHERE thread#=1
                AND resetlogs_change#=(SELECT resetlogs_change# FROM v$database)
                AND status='A' AND deleted='NO' AND first_change#<={archive_floor} AND next_change#>{archive_floor};""")
            names=archive.stdout.strip().splitlines()
            assert len(names)==1 and names[0].startswith('/opt/oracle/'), names
            filename=names[0]
            saved=filename+'.fixture-removed'
            execute('docker','exec',oracle,'mv','--',filename,saved)
            try:
                check(definition,'ORACLE_ARCHIVE_LOG_GAP')
                assert changes()==[21,22,31,41]
            finally:
                execute('docker','exec',oracle,'mv','--',saved,filename)
            assert check(definition)['oracleHistoricalStart']==prepared['scn']
            execute_pdb("ALTER TABLE rivo_app.rivo_orders ADD history_layout NUMBER(5);")
            check(definition,'ORACLE_HISTORICAL_SCHEMA_CHANGED')
    finally:
        stop(worker)
        stop(thread)
        execute('docker','rm','-fv',redis,checked=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact', required=True, type=Path)
    parser.add_argument('--jdbc-driver', required=True, type=Path)
    parser.add_argument('--java', default='java')
    parser.add_argument('--dev-container', help='Run the baseline Oracle-to-PostgreSQL Controller and Worker in the deployed Docker container')
    parser.add_argument('--oracle-memory', help='Override the disposable Oracle container memory limit, for example 6g')
    parser.add_argument('--oradata-root', type=Path,
                        help='Create a disposable Oracle data directory on this Docker-shared filesystem')
    parser.add_argument('--oradata-tmpfs', action='store_true',
                        help='Use a disposable in-memory Oracle data directory on a Docker host with enough RAM')
    parser.add_argument('--startup-timeout', type=int, default=240,
                        help='Seconds to wait for the disposable Oracle image to become healthy')
    parser.add_argument('--image', default='container-registry.oracle.com/database/free@sha256:'
                        'f5a1791bf5628fd1a97e07584ff5ac5537da5021c23e70f5083f48c8fcd6476e')
    parser.add_argument('--oracle-platform', help='Platform for the selected Oracle image')
    parser.add_argument('--init-archivelog', action='store_true',
                        help='Use the initdb hook provided by the gvenzl XE image to enable ARCHIVELOG')
    parser.add_argument('--root-service', default='FREE')
    parser.add_argument('--oracle-sid', help='Oracle instance SID for local SQL*Plus administration')
    parser.add_argument('--pdb', default='FREEPDB1')
    parser.add_argument('--expected-version', default='23.26')
    parser.add_argument('--logminer', action='store_true', help='Also verify archive redo and committed-only row images')
    parser.add_argument('--hive-target', action='store_true', help='Verify the Oracle source through native Hive')
    parser.add_argument('--doris-target', action='store_true', help='Verify the Oracle source through native Doris')
    parser.add_argument('--dm-target', action='store_true', help='Verify the Oracle source through native Dameng')
    parser.add_argument('--gbase8c-target', action='store_true', help='Verify the Oracle source through native GBase 8c PG/UTF8')
    parser.add_argument('--gauss-target', action='store_true', help='Verify the Oracle source through native openGauss A mode')
    parser.add_argument('--kingbase-target', action='store_true', help='Verify the Oracle source through native Kingbase PG mode')
    mysql_protocol = parser.add_mutually_exclusive_group()
    mysql_protocol.add_argument('--mysql-target', action='store_true', help='Verify the Oracle source through native MySQL 8.4')
    mysql_protocol.add_argument('--oceanbase-target', action='store_true', help='Verify the Oracle source through native OceanBase MySQL mode')
    parser.add_argument('--clickhouse', action='store_true', help='Materialize the Oracle RAW profile into ClickHouse')
    parser.add_argument('--raw-values', action='store_true',
                        help='Verify Flashback and archived RAW byte values through restart')
    parser.add_argument('--kafka', action='store_true', help='Add Kafka to the Oracle CDC restart profile')
    parser.add_argument('--jetstream', action='store_true', help='Add native JetStream to the Oracle CDC restart profile')
    rabbit_modes = parser.add_mutually_exclusive_group()
    rabbit_modes.add_argument('--rabbitmq', action='store_true', help='Add RabbitMQ queues to the Oracle CDC restart profile')
    rabbit_modes.add_argument('--rabbit-stream', action='store_true', help='Verify native RabbitMQ Stream with Oracle archive CDC')
    parser.add_argument('--classic', action='store_true', help='Add native ActiveMQ Classic to the Oracle CDC restart profile')
    parser.add_argument('--pulsar', action='store_true', help='Add native Pulsar to the Oracle CDC restart profile')
    parser.add_argument('--artemis', action='store_true', help='Add Artemis Core to the Oracle CDC restart profile')
    parser.add_argument('--rocketmq', action='store_true', help='Add native RocketMQ to the Oracle CDC restart profile')
    parser.add_argument('--redis', action='store_true' '' .rstrip(), help='Add Redis Streams to the Oracle CDC restart profile')
    parser.add_argument('--raw-evidence', action='store_true', help='Inspect Flashback and archived redo for Oracle RAW')
    parser.add_argument('--pipeline', action='store_true', help='Also verify archive CDC to PostgreSQL after Worker restart')
    parser.add_argument('--credential-rotation', action='store_true',
                        help='Rotate only the Oracle root credential through the controller and prove the saved SCN resumes')
    source_fault = parser.add_mutually_exclusive_group()
    source_fault.add_argument('--source-restart', action='store_true',
                              help='Abort and restart the Oracle instance at its original listener and archive position')
    source_fault.add_argument('--source-endpoint-failover', action='store_true',
                              help='Simulate endpoint loss and reconnect to the same Oracle Free instance')
    source_fault.add_argument('--archive-file-loss', action='store_true',
                              help='Remove and restore one physical archive in the disposable Oracle instance')
    parser.add_argument('--text-json', action='store_true', help='Also verify constrained VARCHAR2 to PostgreSQL JSONB')
    parser.add_argument('--date-values', action='store_true', help='Also verify Oracle DATE to PostgreSQL TIMESTAMP')
    parser.add_argument('--virtual-columns', action='store_true',
                        help='Check opt-in Oracle integer and decimal virtual columns through full and archived replication')
    parser.add_argument('--virtual-evidence', action='store_true',
                        help='Inspect Oracle virtual NUMBER metadata, Flashback values and actual archived DML')
    parser.add_argument('--oceanbase-oracle-sql-model', action='store_true',
                        help='Model Oracle-mode target SQL on Free without a native OceanBase Oracle tenant')
    parser.add_argument('--managed-image-journal', action='store_true',
                        help='Verify complete LOB and OSON images through an application-managed Oracle journal')
    parser.add_argument('--lob-evidence', action='store_true',
                        help='Inspect native BasicFiles and SecureFiles BLOB/CLOB Flashback and archived DML')
    parser.add_argument('--lob-preflight', action='store_true',
                        help='Verify the specific LOB refusal codes from the Java probe')
    parser.add_argument('--native-json-evidence', action='store_true',
                        help='Compare Oracle native JSON Flashback values and archived before/after records')
    parser.add_argument('--character-evidence', action='store_true',
                        help='Compare Oracle Unicode, fixed padding and national character archive images')
    parser.add_argument('--character-pipeline', action='store_true',
                        help='Verify Oracle character snapshots and recovery through two PostgreSQL subscriptions')
    parser.add_argument('--ddl-review', action='store_true',
                        help='Verify the current PDB schema comparison at a preserved archived DDL fault')
    parser.add_argument('--ddl-fingerprint', action='store_true',
                        help='Match the original fault fingerprint to its archive record before later DDL and DML')
    parser.add_argument('--ddl-dictionary-evidence', action='store_true',
                        help='Compare live and archived LogMiner dictionaries across a nullable column addition')
    parser.add_argument('--ddl-apply-column', action='store_true',
                        help='Verify one approved Oracle nullable column addition with colocated PostgreSQL targets and journal')
    parser.add_argument('--ddl-column-type', choices=('NUMBER','DATE','RAW'), default='NUMBER',
                        help='Choose the added Oracle column type for --ddl-apply-column')
    parser.add_argument('--ddl-track-dictionary', action='store_true',
                        help='Verify old and new transactions in the same archive around an approved nullable column addition')
    parser.add_argument('--savepoint-evidence', action='store_true',
                        help='Compare archived partial rollback, its Flashback outcome and the exact Java probe')
    parser.add_argument('--savepoint-pipeline', action='store_true',
                        help='Verify archived savepoints and SIGKILL restart through two PostgreSQL subscriptions')
    parser.add_argument('--historical-scn', action='store_true', help='Replay Redis delivery from a prepared Oracle SCN')
    parser.add_argument('--output', required=True, type=Path)
    options = parser.parse_args()
    if options.oracle_sid and not re.fullmatch(r'[A-Za-z][A-Za-z0-9_]{0,29}', options.oracle_sid):
        parser.error('--oracle-sid expects a local Oracle instance identifier')
    if not re.fullmatch(r"[A-Z][A-Z0-9_]{0,29}", options.pdb):
        parser.error('--pdb expects an unquoted uppercase Oracle identifier')
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,127}", options.root_service):
        parser.error('--root-service expects an Oracle service name')
    if not re.fullmatch(r"(?:19|21)(?:[.][0-9]+){4}|23[.]26(?:[.][0-9]+){3}|19|21|23[.]26",
                        options.expected_version):
        parser.error('--expected-version expects 19, 21, 23.26 or an exact release')
    if options.oracle_memory and not re.fullmatch(r'[1-9][0-9]*[mg]', options.oracle_memory):
        parser.error('--oracle-memory expects a positive Docker memory limit such as 6g')
    if options.dev_container and (not options.pipeline or any((
            options.source_endpoint_failover, options.ddl_apply_column, options.redis, options.kafka, options.jetstream,
            options.rabbitmq, options.rabbit_stream, options.classic, options.pulsar, options.artemis, options.rocketmq, options.clickhouse,
            options.mysql_target, options.oceanbase_target, options.kingbase_target, options.gauss_target,
            options.gbase8c_target, options.dm_target, options.doris_target, options.hive_target))):
        parser.error('--dev-container requires the Oracle-to-PostgreSQL pipeline without extra targets or listener profiles')
    if options.credential_rotation and (not options.pipeline or not options.logminer or options.dev_container):
        parser.error('--credential-rotation requires the local --pipeline and --logminer profile')
    if options.source_endpoint_failover and (options.root_service, options.pdb) != ('FREE', 'FREEPDB1'):
        parser.error('the dual-listener fixture requires the Free service names')
    if options.startup_timeout<1:
        parser.error('--startup-timeout must be positive')
    if options.oradata_tmpfs and (options.oradata_root is not None or options.source_restart):
        parser.error('--oradata-tmpfs is for Worker restart tests without an Oracle restart')
    if options.historical_scn and not options.logminer:
        parser.error('--historical-scn requires --logminer')
    if options.ddl_dictionary_evidence and not options.logminer:
        parser.error('--ddl-dictionary-evidence requires --logminer')
    if options.ddl_track_dictionary and not options.ddl_apply_column:
        parser.error('--ddl-track-dictionary requires --ddl-apply-column')
    if options.ddl_column_type!='NUMBER' and not options.ddl_apply_column:
        parser.error('--ddl-column-type requires --ddl-apply-column')
    if options.ddl_apply_column:
        if not options.pipeline or options.ddl_fingerprint:
            parser.error('--ddl-apply-column uses the managed --pipeline DDL review profile')
        options.ddl_review=True
    if options.hive_target and not options.raw_values:
        parser.error('--hive-target requires --raw-values')
    if options.doris_target and not options.raw_values:
        parser.error('--doris-target requires --raw-values')
    if options.dm_target and not options.raw_values:
        parser.error('--dm-target requires --raw-values')
    if options.gbase8c_target and not options.raw_values:
        parser.error('--gbase8c-target requires --raw-values')
    if options.gauss_target and not options.raw_values:
        parser.error('--gauss-target requires --raw-values')
    if options.kingbase_target and not options.raw_values:
        parser.error('--kingbase-target requires --raw-values')
    if options.mysql_target and not options.raw_values:
        parser.error('--mysql-target requires --raw-values')
    if options.oceanbase_target and not options.raw_values:
        parser.error('--oceanbase-target requires --raw-values')
    if options.clickhouse and not options.raw_values:
        parser.error('--clickhouse requires --raw-values')
    if options.raw_values and (not options.pipeline or options.text_json or options.date_values
                               or options.virtual_columns or options.savepoint_pipeline or options.character_pipeline):
        parser.error('--raw-values uses the baseline Oracle --pipeline profile')
    if (options.redis or options.kafka or options.jetstream or options.rabbitmq or options.rabbit_stream or options.classic or options.pulsar or options.artemis or options.rocketmq) and (not options.pipeline or options.text_json or options.date_values
                                           or options.virtual_columns or options.savepoint_pipeline or options.character_pipeline):
        parser.error('Messaging destinations use the baseline Oracle --pipeline profile')
    if options.rabbit_stream and any((options.redis, options.kafka, options.jetstream, options.classic, options.pulsar,
                                      options.artemis, options.rocketmq, options.ddl_apply_column, options.credential_rotation)):
        parser.error('--rabbit-stream exercises the RabbitMQ Stream and PostgreSQL destinations')
    if options.raw_evidence and not options.logminer:
        parser.error('--raw-evidence requires --logminer')
    if (options.source_restart or options.source_endpoint_failover or options.archive_file_loss) and (
            not options.pipeline or options.character_pipeline or options.savepoint_pipeline):
        parser.error('source recovery faults require the baseline Oracle --pipeline profile')
    if options.pipeline and not options.logminer:
        parser.error('--pipeline requires --logminer')
    if options.managed_image_journal and (not options.pipeline or options.character_pipeline or options.savepoint_pipeline):
        parser.error('--managed-image-journal requires the baseline --logminer --pipeline profile')
    if options.text_json and not options.pipeline:
        parser.error('--text-json requires --pipeline')
    if options.date_values and not options.pipeline:
        parser.error('--date-values requires --pipeline')
    if options.virtual_columns and not options.pipeline:
        parser.error('--virtual-columns requires --pipeline')
    if options.virtual_evidence and not options.logminer:
        parser.error('--virtual-evidence requires --logminer')
    if options.lob_evidence and not options.logminer:
        parser.error('--lob-evidence requires --logminer')
    if options.lob_preflight and not options.lob_evidence:
        parser.error('--lob-preflight requires --lob-evidence')
    if options.native_json_evidence and not options.logminer:
        parser.error('--native-json-evidence requires --logminer')
    if options.character_evidence and not options.logminer:
        parser.error('--character-evidence requires --logminer')
    if options.character_pipeline and not options.pipeline:
        parser.error('--character-pipeline requires --pipeline')
    if options.character_pipeline and (options.character_evidence or options.savepoint_pipeline):
        parser.error('--character-pipeline uses its own archive transactions and target restart')
    if options.ddl_review and (not options.pipeline or options.character_pipeline or options.savepoint_pipeline):
        parser.error('--ddl-review requires --pipeline with the normal Oracle DDL fault scenario')
    if options.ddl_fingerprint and not options.ddl_review:
        parser.error('--ddl-fingerprint requires --ddl-review')
    if options.savepoint_evidence and not options.logminer:
        parser.error('--savepoint-evidence requires --logminer')
    if options.savepoint_pipeline and not options.pipeline:
        parser.error('--savepoint-pipeline requires --pipeline')
    options.output.mkdir(parents=True, exist_ok=True)
    name = 'rivomesh-oracle-source-' + secrets.token_hex(5)
    password = 'Rm9x' + secrets.token_hex(12)
    environment = dict(os.environ, ORACLE_PWD='Rm9s' + secrets.token_hex(12),
                       RIVOMESH_ORACLE_PROBE_PASSWORD=password)
    environment['ORACLE_PASSWORD'] = environment['ORACLE_PWD']
    report = {'artifactSha256': hashlib.sha256(options.artifact.read_bytes()).hexdigest(),
              'driverSha256': hashlib.sha256(options.jdbc_driver.read_bytes()).hexdigest(),
              'image': options.image, 'expectedVersion': options.expected_version, 'pdb': options.pdb,
              'runtimeVersion': execute(options.java,'-version').stderr.splitlines()[0],
              'textJson': options.text_json, 'dateValues': options.date_values,
              'virtualEvidence': options.virtual_evidence, 'virtualColumns':options.virtual_columns,
              'lobEvidence':options.lob_evidence, 'lobPreflight':options.lob_preflight,
              'nativeJsonEvidence':options.native_json_evidence,
              'characterEvidence':options.character_evidence,
              'characterPipeline':options.character_pipeline,
              'ddlReview':options.ddl_review,
              'ddlFingerprint':options.ddl_fingerprint,
              'ddlDictionaryEvidence':options.ddl_dictionary_evidence,
              'ddlApplyColumn':options.ddl_apply_column,'ddlTrackDictionary':options.ddl_track_dictionary,
              'ddlColumnType':options.ddl_column_type,
              'savepointEvidence':options.savepoint_evidence, 'savepointPipeline':options.savepoint_pipeline,
              'startupTimeoutSeconds':options.startup_timeout, 'sourceRestart':options.source_restart,
              'devContainer':options.dev_container,
              'oracleMemory':options.oracle_memory or ('7g' if options.oradata_tmpfs else '3g'),
              'archiveFileLoss':options.archive_file_loss,
              'sourceRestartKind':'SQLPLUS_SHUTDOWN_ABORT_AND_STARTUP' if options.source_restart else None,
              'sourceEndpointFailoverModel':options.source_endpoint_failover,
              'oceanbaseOracleSqlModel':options.oceanbase_oracle_sql_model,
              'managedImageJournal':options.managed_image_journal,
              'redis': options.redis, 'kafka': options.kafka, 'jetstream': options.jetstream, 'rabbitmq':options.rabbitmq, 'rabbitStream':options.rabbit_stream,
              'classic':options.classic,
              'pulsar':options.pulsar,
              'artemis':options.artemis,
              'rocketmq':options.rocketmq,
              'rawEvidence': options.raw_evidence, 'rawValues': options.raw_values,
              'clickhouse': options.clickhouse, 'mysqlTarget':options.mysql_target, 'oceanbaseTarget':options.oceanbase_target,
              'gaussTarget':options.gauss_target, 'gbase8cTarget':options.gbase8c_target,
              'kingbaseTarget':options.kingbase_target, 'dmTarget':options.dm_target,
              'dorisTarget':options.doris_target, 'hiveTarget':options.hive_target, 'project': name,
              'hostMountedOracleData': options.oradata_root is not None,
              'oracleDataTmpfs': options.oradata_tmpfs,
              'harnessSha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
              'checks': [], 'status': 'FAIL'}

    def sql(statement, checked=True):
        statement = statement.replace('FREEPDB1', options.pdb)
        script = ('SET HEADING OFF FEEDBACK OFF PAGESIZE 0 LINESIZE 32767 VERIFY OFF\n'
                  'WHENEVER SQLERROR EXIT FAILURE ROLLBACK\n' + statement + '\nEXIT\n')
        sid_args = ('-e', 'ORACLE_SID=' + options.oracle_sid) if options.oracle_sid else ()
        return execute('docker', 'exec', '-i', *sid_args, name, 'sqlplus', '-L', '-s', '/', 'as', 'sysdba',
                       stdin=script, checked=checked)

    def observed(message):
        report['checks'].append(message)
        print('PASS ' + message, flush=True)

    started = False
    oracle_data = None
    init_archive = None
    try:
        mount = []
        if options.oradata_root is not None:
            oracle_data = tempfile.TemporaryDirectory(prefix='oracle-data-', dir=options.oradata_root.resolve())
            # The parent directory stays private while the container's Oracle UID writes the disposable directory.
            os.chmod(oracle_data.name, 0o777)
            mount = ['-v', oracle_data.name + ':/opt/oracle/oradata',
                     '--tmpfs','/opt/oracle/admin:rw,size=64m,mode=0777',
                     '--tmpfs','/opt/oracle/diag:rw,size=128m,mode=0777',
                     '--tmpfs','/opt/oracle/audit:rw,size=64m,mode=0777',
                     '--tmpfs','/tmp:rw,size=256m,mode=1777']
        if options.oradata_tmpfs:
            mount=['--tmpfs','/opt/oracle/oradata:rw,size=5500m,mode=0755,uid=54321,gid=54321']
        if options.init_archivelog:
            init_archive = tempfile.TemporaryDirectory(prefix='rivomesh-oracle-init-')
            hook = Path(init_archive.name) / 'enable-archive.sql'
            hook.write_text("WHENEVER SQLERROR EXIT FAILURE\nSHUTDOWN IMMEDIATE\nSTARTUP MOUNT\n"
                            "ALTER DATABASE ARCHIVELOG;\nALTER DATABASE OPEN;\nALTER PLUGGABLE DATABASE ALL OPEN;\n")
            hook.chmod(0o644)
            mount += ['-v', str(hook) + ':/container-entrypoint-initdb.d/10-enable-archive.sql:ro']
        binding='127.0.0.1::1521'
        if options.source_restart:
            with socket.socket() as reserved:
                reserved.bind(('127.0.0.1',0))
                binding=f'127.0.0.1:{reserved.getsockname()[1]}:1521'
        platform = ('--platform', options.oracle_platform) if options.oracle_platform else ()
        network = ('--network', 'rivomesh-dev_default') if options.dev_container else ()
        sid_args = ('-e', 'ORACLE_SID=' + options.oracle_sid) if options.oracle_sid else ()
        execute('docker', 'run', '-d', '--name', name, *platform, *mount, *network, *sid_args,
                '--label', 'io.github.rivomesh.test=oracle-source', '--cpus=2', '--memory=' + report['oracleMemory'],
                '--shm-size=1g', '-p', binding, '-e', 'ORACLE_PWD', '-e', 'ORACLE_PASSWORD',
                '-e', 'ENABLE_ARCHIVELOG=true', '-e', 'ENABLE_FORCE_LOGGING=true',
                options.image, env=environment, timeout=240)
        started = True
        def oracle_ready():
            state = json.loads(execute('docker','inspect','-f','{{json .State}}',name).stdout)
            if state['Status'] in ('exited','dead'):
                raise RuntimeError('The isolated Oracle fixture stopped before becoming healthy')
            if 'Health' in state:
                return state['Health']['Status'] == 'healthy'
            archive = " AND (SELECT log_mode FROM v$database)='ARCHIVELOG'" if options.init_archivelog else ""
            trial = sql(f"SELECT COUNT(*) FROM v$pdbs WHERE name='{options.pdb}' AND open_mode='READ WRITE'{archive};", checked=False)
            return trial.returncode == 0 and trial.stdout.strip() == '1'

        required(oracle_ready, 'Oracle database health', options.startup_timeout)
        port = execute('docker', 'port', name, '1521/tcp').stdout.strip().rsplit(':', 1)[1]
        report['sourceVersion'] = sql('SELECT version_full FROM v$instance;').stdout.strip()
        if report['sourceVersion'] != options.expected_version and not report['sourceVersion'].startswith(options.expected_version + '.'):
            raise AssertionError(f"Expected {options.expected_version}, got {report['sourceVersion']}")
        if sql("SELECT log_mode FROM v$database;").stdout.strip() != 'ARCHIVELOG':
            sql('SHUTDOWN IMMEDIATE\nSTARTUP MOUNT\nALTER DATABASE ARCHIVELOG;\n'
                'ALTER DATABASE OPEN;\nALTER PLUGGABLE DATABASE ALL OPEN;')
        if sql('SELECT force_logging FROM v$database;').stdout.strip() != 'YES':
            sql('ALTER DATABASE FORCE LOGGING;')
        supplemental = sql('SELECT supplemental_log_data_min FROM v$database;').stdout.strip()
        if supplemental not in ('YES', 'IMPLICIT'):
            sql('ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;')
        # Free Lite omits USERS in its PDB. Only provision it inside the disposable test instance.
        if options.image == 'container-registry.oracle.com/database/free:latest-lite':
            sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
                DECLARE n NUMBER;
                BEGIN
                    SELECT COUNT(*) INTO n FROM dba_tablespaces WHERE tablespace_name='USERS';
                    IF n=0 THEN
                        EXECUTE IMMEDIATE 'CREATE TABLESPACE USERS DATAFILE ''/opt/oracle/oradata/rm-users.dbf'' SIZE 128M';
                    END IF;
                END;
                /
                ALTER DATABASE DEFAULT TABLESPACE USERS;""")
        sql(f"""CREATE USER C##RIVO_PROBE IDENTIFIED BY "{password}" CONTAINER=ALL;
            GRANT CREATE SESSION TO C##RIVO_PROBE CONTAINER=ALL;
            GRANT SELECT ON sys.v_$database TO C##RIVO_PROBE CONTAINER=ALL;
            GRANT SELECT ON sys.v_$instance TO C##RIVO_PROBE CONTAINER=ALL;
            GRANT SELECT ON sys.v_$pdbs TO C##RIVO_PROBE CONTAINER=ALL;
            GRANT SELECT ON sys.v_$thread TO C##RIVO_PROBE;
            GRANT SELECT ON sys.v_$archived_log TO C##RIVO_PROBE;
            ALTER USER C##RIVO_PROBE SET CONTAINER_DATA=(CDB$ROOT,FREEPDB1) CONTAINER=CURRENT;
            ALTER SESSION SET CONTAINER=FREEPDB1;
            CREATE USER RIVO_APP NO AUTHENTICATION DEFAULT TABLESPACE USERS QUOTA 20M ON USERS;
            CREATE TABLE rivo_app.rivo_orders(id NUMBER(12) PRIMARY KEY, note VARCHAR2(50));
            CREATE TABLE rivo_app.rivo_keyless(value NUMBER(12));
            INSERT INTO rivo_app.rivo_orders VALUES(1,'before');
            INSERT INTO rivo_app.rivo_keyless VALUES(7);
            INSERT INTO rivo_app.rivo_keyless VALUES(7);
            COMMIT;
            GRANT SELECT, FLASHBACK ON rivo_app.rivo_orders TO C##RIVO_PROBE;
            GRANT SELECT, FLASHBACK ON rivo_app.rivo_keyless TO C##RIVO_PROBE;
            """)
        if options.credential_rotation:
            sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
                CREATE USER RIVO_PDB_READER IDENTIFIED BY "{password}";
                GRANT CREATE SESSION TO RIVO_PDB_READER;
                GRANT SELECT ON sys.v_$pdbs TO RIVO_PDB_READER;
                GRANT SELECT, FLASHBACK ON rivo_app.rivo_orders TO RIVO_PDB_READER;
                GRANT SELECT, FLASHBACK ON rivo_app.rivo_keyless TO RIVO_PDB_READER;""")
        if options.logminer:
            sql("""GRANT LOGMINING TO C##RIVO_PROBE;
                GRANT EXECUTE ON sys.dbms_logmnr TO C##RIVO_PROBE;
                GRANT SELECT ON sys.v_$logmnr_contents TO C##RIVO_PROBE;""")
            sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
                ALTER TABLE rivo_app.rivo_orders ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
                ALTER TABLE rivo_app.rivo_keyless ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;""")
            sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
        if options.savepoint_evidence:
            seed_savepoint_tables(sql)
        if options.native_json_evidence:
            native_json_supplemental=seed_native_json(sql)
        if options.character_evidence or options.character_pipeline:
            import oracle_character_evidence
            oracle_character_evidence.seed(sql)
        root_service = f'jdbc:oracle:thin:@//127.0.0.1:{port}/{options.root_service}'
        pdb_service = f'jdbc:oracle:thin:@//127.0.0.1:{port}/{options.pdb}'
        document = {
            'sourceId': 'oracle-fixture', 'pdbName': options.pdb,
            'root': {'url': root_service, 'username': 'C##RIVO_PROBE',
                     'password': '${RIVOMESH_ORACLE_PROBE_PASSWORD}'},
            'pdb': {'url': pdb_service, 'username': 'C##RIVO_PROBE',
                    'password': '${RIVOMESH_ORACLE_PROBE_PASSWORD}'},
            'tables': ['RIVO_APP.RIVO_ORDERS', 'RIVO_APP.RIVO_KEYLESS']
        }
        with tempfile.TemporaryDirectory(prefix='rivomesh-oracle-') as directory:
            profile = Path(directory) / 'oracle.json'
            profile.write_text(json.dumps(document))
            program = (options.java, '-cp', str(options.artifact.resolve()) + os.pathsep
                       + str(options.jdbc_driver.resolve()), 'io.github.rivomesh.Main', 'probe-oracle',
                       str(profile))
            def fresh_anchor():
                attempt=execute(*program,env=environment,checked=False)
                if attempt.returncode and 'ORA-01466' in attempt.stderr:
                    return None  # The disposable fixture has just changed the table definitions.
                attempt.check_returncode()
                return json.loads(attempt.stdout)

            result=required(fresh_anchor,'Flashback anchor after fixture DDL',20)
            anchor = result['snapshotAnchor']
            assert anchor['sourceType'] == 'ORACLE' and anchor['sourceId'] == 'oracle-fixture'
            assert anchor['payload']['scn'].isdecimal() and anchor['payload']['resetlogsScn'].isdecimal()
            assert len(anchor['payload']['pdbGuid']) == 32
            assert report['sourceVersion'] == result['sourceVersion']
            observed('Oracle root and PDB identity produce a typed DBID, incarnation, PDB GUID and SCN anchor')
            assert result['tables'] == [
                {'table': 'RIVO_APP.RIVO_ORDERS', 'primaryKey': True, 'containsRows': True},
                {'table': 'RIVO_APP.RIVO_KEYLESS', 'primaryKey': False, 'containsRows': True}]
            observed('The restricted read role can flash back keyed and keyless source tables at the same SCN')

            scn = anchor['payload']['scn']
            values = sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
                UPDATE rivo_app.rivo_orders SET note='after' WHERE id=1;
                DELETE FROM rivo_app.rivo_keyless WHERE ROWNUM=1;
                COMMIT;
                SELECT note FROM rivo_app.rivo_orders AS OF SCN {scn} WHERE id=1;
                SELECT COUNT(*) FROM rivo_app.rivo_keyless AS OF SCN {scn};
                SELECT note FROM rivo_app.rivo_orders WHERE id=1;
                SELECT COUNT(*) FROM rivo_app.rivo_keyless;
                """).stdout.split()
            assert values == ['before', '2', 'after', '1'], values
            observed('Historical SCN keeps the original row and duplicate multiplicity after source changes')

            document['pdb']['url'] = root_service
            profile.write_text(json.dumps(document))
            denied = execute(*program, env=environment, checked=False)
            assert denied.returncode != 0 and 'ORACLE_PDB_AUTHORITY_MISMATCH' in denied.stderr
            observed('A root connection substituted for the PDB is refused before flashback')
            if options.logminer:
                sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
                    INSERT INTO rivo_app.rivo_orders VALUES(2,'rolled back');
                    ROLLBACK;""")
                end = sql('SELECT current_scn FROM v$database;').stdout.strip()
                assert end.isdecimal() and int(end) > int(scn)
                sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
                mined = mine_archive(sql,scn,end,"""
                    SELECT operation||'|'||commit_scn||'|'||RAWTOHEX(xid)||'|'||sql_undo||'|'||sql_redo
                    FROM v$logmnr_contents
                    WHERE seg_owner='RIVO_APP' AND table_name='RIVO_ORDERS' AND src_con_name='FREEPDB1'
                    AND operation IN ('INSERT','UPDATE','DELETE') AND status=0;
                    SELECT operation||'|'||commit_scn||'|'||RAWTOHEX(xid)||'|'||sql_undo||'|'||sql_redo
                    FROM v$logmnr_contents
                    WHERE seg_owner='RIVO_APP' AND table_name='RIVO_KEYLESS' AND src_con_name='FREEPDB1'
                    AND operation IN ('INSERT','UPDATE','DELETE') AND status=0;
                """).stdout.splitlines()
                changes = [line.strip().split('|') for line in mined if '|' in line]
                updates = [row for row in changes if row[0]=='UPDATE']
                deletes = [row for row in changes if row[0]=='DELETE']
                assert len(changes)==2 and len(updates)==len(deletes)==1, changes
                assert updates[0][1:3]==deletes[0][1:3], changes
                assert "'before'" in updates[0][3] and "'after'" in updates[0][4], changes
                assert '"VALUE"' in deletes[0][3].upper() and "'7'" in deletes[0][3], changes
                assert int(updates[0][1]) > int(scn), changes
                observed('LogMiner reads archived before/after and keyless undo with one XID and excludes the rolled-back insert')
                (options.output / 'native-synthetic-redo.json').write_text(json.dumps(changes, indent=2) + '\n')
                document['pdb']['url'] = pdb_service
                document['archiveWindow'] = {'startScn': scn, 'endScnExclusive': end}
                profile.write_text(json.dumps(document))
                coverage = json.loads(execute(*program, env=environment).stdout)['archiveWindow']
                assert coverage['kind']=='CATALOG_CONTIGUOUS'
                assert coverage['startScn']==scn and coverage['endScnExclusive']==end and coverage['segments']>0
                observed('One Oracle redo thread has continuous catalog coverage for the retained SCN window')
                document['archiveWindow']['decodeCommitted'] = True
                profile.write_text(json.dumps(document))
                typed = json.loads(execute(*program, env=environment).stdout)['archiveWindow']['decoded']
                assert typed['committedTransactions']==1 and typed['operations']=={'UPDATE':1,'DELETE':1}
                assert len(typed['contentSha256'])==64
                last=typed['lastCommit']
                assert last['sourceId']==anchor['sourceId'] and last['sourceType']=='ORACLE'
                for field in ('databaseId','resetlogsScn','pdbGuid','pdbUid'):
                    assert last['payload'][field]==anchor['payload'][field]
                assert last['payload']['scn']==updates[0][1] and last['payload']['xid']==updates[0][2]
                replayed = json.loads(execute(*program, env=environment).stdout)['archiveWindow']['decoded']
                assert replayed==typed
                observed('The Java probe decodes one committed Oracle transaction and repeats the same typed content hash')
                sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
                    INSERT INTO rivo_app.rivo_orders VALUES(3,'outside archives');
                    COMMIT;""")
                live_end = sql('SELECT current_scn FROM v$database;').stdout.strip()
                assert live_end.isdecimal() and int(live_end)>int(end)
                document['archiveWindow']['endScnExclusive'] = live_end
                profile.write_text(json.dumps(document))
                missing = execute(*program, env=environment, checked=False)
                assert missing.returncode and 'ORACLE_ARCHIVE_LOG_GAP' in missing.stderr
                observed('An unarchived part of the requested SCN window is refused')
                sql('ALTER SYSTEM ARCHIVE LOG CURRENT;')
                extended = json.loads(execute(*program, env=environment).stdout)['archiveWindow']['decoded']
                assert extended['committedTransactions']==2
                assert extended['operations']=={'UPDATE':1,'DELETE':1,'INSERT':1}
                assert int(extended['lastCommit']['payload']['scn']) > int(last['payload']['scn'])
                assert extended['lastCommit']['payload']['xid']!=last['payload']['xid']
                assert extended['contentSha256']!=typed['contentSha256']
                observed('After archive rotation, a second complete commit has a distinct typed SCN and XID')
            def archive_preview(selected,start,end):
                document['tables']=selected
                document['archiveWindow']={'startScn':start,'endScnExclusive':end,'decodeCommitted':True}
                profile.write_text(json.dumps(document))
                return execute(*program,env=environment,checked=False)

            if options.lob_evidence:
                lob_preflight=lambda table,start,end:archive_preview([f'RIVO_APP.{table}'],start,end)
                lob_evidence(sql,options.output,observed,verify_preflight=lob_preflight if options.lob_preflight else None)
            if options.savepoint_evidence:
                savepoint_evidence(sql,options.output,observed,archive_preview)
            if options.native_json_evidence:
                native_json_evidence(options,sql,pdb_service,environment,observed,
                                     archive_preview,native_json_supplemental)
            if options.character_evidence:
                oracle_character_evidence.observe(sql,mine_archive,required,options.output,observed,archive_preview)
        if options.raw_evidence:
            raw_evidence(sql,options.output,observed)
        if options.ddl_dictionary_evidence:
            ddl_dictionary_evidence(sql,options.output,observed)
        if options.pipeline:
            if options.source_endpoint_failover:
                with listener_failover(options.output, int(port)) as (root_url,pdb_url,lose,recover):
                    pipeline_profile(options,name,sql,root_url,pdb_url,environment,observed,(lose,recover))
            else:
                pipeline_profile(options,name,sql,root_service,pdb_service,environment,observed)
        if options.historical_scn:
            historical_scn(options,name,sql,root_service,pdb_service,environment,observed)
        if options.dm_target:
            report['dmVersion']=(options.output/'dm-version.txt').read_text().strip()
        if options.kingbase_target:
            report['kingbaseVersion']=(options.output/'kingbase-version.txt').read_text().strip()
        if options.mysql_target:
            report['mysqlVersion']=(options.output/'mysql-version.txt').read_text().strip()
        if options.gbase8c_target:
            report['gbase8cVersion']=(options.output/'gbase8c-version.txt').read_text().strip()
        if options.gauss_target:
            report['gaussVersion']=(options.output/'gauss-version.txt').read_text().strip()
        if options.oceanbase_target:
            report['oceanbaseVersion']=(options.output/'mysql-version.txt').read_text().strip()
        if options.kafka:
            report['kafkaVersion']=(options.output/'kafka-version.txt').read_text().strip()
        if options.jetstream:
            reader=Path(__file__).resolve().parent/'nats/JetStreamFixtureReader.java'
            report.update(jetstreamVersion=(options.output/'jetstream-version.txt').read_text().strip(),
                          jetstreamReaderSha256=hashlib.sha256(reader.read_bytes()).hexdigest(),jetstreamReplicas=1)
        if options.rabbitmq or options.rabbit_stream:
            reader_name='RabbitStreamFixture.java' if options.rabbit_stream else 'ReplicatedRabbitAcceptance.java'
            reader=Path(__file__).resolve().parent/'rabbit'/reader_name
            report.update(rabbitVersion=(options.output/'rabbit-version.txt').read_text().strip(),
                          rabbitReaderSha256=hashlib.sha256(reader.read_bytes()).hexdigest(),rabbitReplicas=1)
        if options.classic:
            reader=Path(__file__).resolve().parent/'classic/ClassicFixtureReader.java'
            report.update(classicVersion=(options.output/'classic-version.txt').read_text().strip(),
                          classicImage=classic_fixture.IMAGE,classicReaderSha256=hashlib.sha256(reader.read_bytes()).hexdigest())
        if options.pulsar:
            reader=Path(__file__).resolve().parent/'pulsar/PulsarFixtureReader.java'
            image_id=execute('docker','image','inspect','--format','{{.Id}}',pulsar_fixture.IMAGE).stdout.strip()
            report.update(pulsarImage=pulsar_fixture.IMAGE,pulsarImageId=image_id,
                          pulsarReaderSha256=hashlib.sha256(reader.read_bytes()).hexdigest(),pulsarReplicas=1)
        if options.artemis:
            reader=Path(__file__).resolve().parent/'artemis/ArtemisFixtureReader.java'
            image_id=execute('docker','image','inspect','--format','{{.Id}}',artemis_fixture.IMAGE).stdout.strip()
            report.update(artemisImage=artemis_fixture.IMAGE,artemisImageId=image_id,
                          artemisReaderSha256=hashlib.sha256(reader.read_bytes()).hexdigest(),
                          artemisFixtureDiskLimitPercent=artemis_fixture.ORACLE_FIXTURE_DISK_LIMIT)
        if options.rocketmq:
            reader=Path(__file__).resolve().parent/'rocketmq/RocketFixtureReader.java'
            image_id=execute('docker','image','inspect','--format','{{.Id}}',rocket_fixture.IMAGE).stdout.strip()
            report.update(rocketImage=rocket_fixture.IMAGE,rocketImageId=image_id,
                          rocketReaderSha256=hashlib.sha256(reader.read_bytes()).hexdigest())
        if options.clickhouse:
            report['clickhouseVersion']=(options.output/'clickhouse-version.txt').read_text().strip()
        if options.virtual_evidence:
            virtual_evidence(sql,options.output,observed)
        if options.oceanbase_oracle_sql_model:
            oceanbase_oracle_sql_model(sql,observed)
        report['status'] = 'PASS'
    except Exception as failure:
        detail = str(failure)
        if isinstance(failure, subprocess.CalledProcessError):
            detail += '\n' + (failure.stdout or '') + '\n' + (failure.stderr or '')
        for secret in (password, environment['ORACLE_PWD']):
            detail = detail.replace(secret, '[REDACTED]')
        traces = execute('docker','logs','--tail','70',name,checked=False)
        log = detail + '\n' + traces.stdout + traces.stderr
        for secret in (password, environment['ORACLE_PWD']):
            log = log.replace(secret,'[REDACTED]')
        (options.output / 'failure.log').write_text(log + '\n')
        raise
    finally:
        if started:
            execute('docker', 'stop', '--time', '45', name, checked=False)
            cleanup = execute('docker', 'rm', '-f', '-v', name, checked=False)
            report['cleanupExitCode'] = cleanup.returncode
            report['remainingContainers'] = len(execute('docker','ps','-aq','--filter','name='+name).stdout.splitlines())
            if cleanup.returncode or report['remainingContainers']:
                report['status'] = 'FAIL'
        if init_archive is not None:
            init_archive.cleanup()
        if oracle_data is not None:
            oracle_data.cleanup()
            report['remainingOracleDataDirectories'] = int(Path(oracle_data.name).exists())
        (options.output / 'manifest.json').write_text(json.dumps(report, indent=2) + '\n')


if __name__ == '__main__':
    main()
