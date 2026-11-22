"""Native Oracle application-managed LOB/OSON witness and downstream verification."""
import hashlib
import json
from pathlib import Path
import secrets

WRITER = Path(__file__).resolve().parent/'oracle/ManagedImageJournal.java'
TABLE = 'RIVO_APP.RIVO_IMAGE_LOG'
STORES = ('BASIC', 'SECURE')


def configure(sql, execute, options, pdb_service, environment):
    password = 'Ri8Aa' + secrets.token_hex(16)
    sql(f"""CREATE USER C##RIVO_IMAGE_WRITER IDENTIFIED BY "{password}" CONTAINER=ALL;
        GRANT CREATE SESSION TO C##RIVO_IMAGE_WRITER CONTAINER=ALL;
        ALTER SESSION SET CONTAINER=FREEPDB1;
        CREATE TABLE {TABLE} (
           STORE VARCHAR2(8), EVENT_ID VARCHAR2(12), SIDE_NAME VARCHAR2(6), COLUMN_NO NUMBER(2),
           PART NUMBER(6), IMAGE_STATE VARCHAR2(8) NOT NULL, IMAGE_SHA VARCHAR2(64), CHUNK_BYTES RAW(512),
           PRIMARY KEY(STORE, EVENT_ID, SIDE_NAME, COLUMN_NO, PART));
        ALTER TABLE {TABLE} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
        GRANT SELECT, FLASHBACK ON {TABLE} TO C##RIVO_PROBE;
        GRANT INSERT ON {TABLE} TO C##RIVO_IMAGE_WRITER;
    """)
    for store in STORES:
        storage = 'BASICFILE' if store == 'BASIC' else 'SECUREFILE'
        table = f'RIVO_APP.RIVO_IMG_{store}'
        sql(f"""ALTER SESSION SET CONTAINER=FREEPDB1;
            CREATE TABLE {table} (ID NUMBER(12) PRIMARY KEY, BPAY BLOB, CPAY CLOB, JPAY JSON)
              LOB (BPAY) STORE AS {storage} LOB (CPAY) STORE AS {storage};
            GRANT SELECT, INSERT, UPDATE, DELETE ON {table} TO C##RIVO_IMAGE_WRITER;
        """)
    storage = sql("""ALTER SESSION SET CONTAINER=FREEPDB1;
        SELECT table_name||':'||column_name||':'||securefile FROM all_lobs
         WHERE owner='RIVO_APP' AND table_name IN ('RIVO_IMG_BASIC','RIVO_IMG_SECURE')
           AND column_name IN ('BPAY','CPAY')
         ORDER BY table_name,column_name;
    """).stdout.splitlines()
    assert storage[-4:] == ['RIVO_IMG_BASIC:BPAY:NO', 'RIVO_IMG_BASIC:CPAY:NO',
                            'RIVO_IMG_SECURE:BPAY:YES', 'RIVO_IMG_SECURE:CPAY:YES'], storage

    def run(phase):
        execute(options.java, '--class-path', str(options.jdbc_driver.resolve()), str(WRITER), pdb_service, phase,
                env=dict(environment, RM_ORACLE_IMAGE_PASSWORD=password), timeout=45)

    return run


def verify(target_sql, expected, output):
    rows = target_sql('''SELECT "STORE", "EVENT_ID", "SIDE_NAME", "COLUMN_NO", "PART", "IMAGE_STATE",
        COALESCE("IMAGE_SHA",'-'), COALESCE(encode("CHUNK_BYTES",'hex'),'-')
        FROM copy_app."RIVO_IMAGE_LOG" ORDER BY 1,2,3,4,5''', checked=False).splitlines()
    groups = {}
    for line in rows:
        store, event, side, column, part, state, digest, chunk = line.split('|')
        groups.setdefault((store, event, side, int(column)), []).append((int(part), state, digest, chunk))
    required = {(store,event,side,column) for store in STORES for event in expected
                for side in ('BEFORE','AFTER') for column in range(3)}
    if set(groups) != required:
        return False
    images = {}
    proof = []
    for key, entries in sorted(groups.items()):
        assert [part for part, *_ in entries] == list(range(len(entries)))
        assert len({(state,digest) for _,state,digest,_ in entries}) == 1
        _, state, digest, _ = entries[0]
        if state == 'VALUE':
            value = b''.join(bytes.fromhex(chunk) for _,_,_,chunk in entries)
            assert hashlib.sha256(value).hexdigest() == digest
        else:
            assert state in ('ABSENT','SQL_NULL') and entries == [(0,state,'-','-')]
            value = None
        images[key] = (state,value)
        proof.append(dict(store=key[0], event=key[1], side=key[2], column=key[3],
                          state=state, bytes=len(value or b''), sha256=digest))
    transitions = {'SEED':(None,1),'MIDDLE':(1,2),'FINAL':(2,3),'PARTIAL':(3,6),'DELETE':(6,None),'NULLS':(None,5)}
    seen = {}
    for (store,event,side,column),(state,value) in images.items():
        ordinal = transitions[event][side=='AFTER']
        if ordinal is None:
            assert state == 'ABSENT'
        elif ordinal == 5 and column != 2:
            assert state == 'SQL_NULL'
        else:
            assert state == 'VALUE' and value
            if column == 0:
                expected_value = (b'\x00\x06\x06' + b'\x03'*2096 if ordinal == 6
                                  else b'\x00' + bytes([ordinal])*2098) + b'\xff'
                assert value == expected_value
            elif column == 1:
                expected_value = ('注'+('海𐀁3'*300)[1:] if ordinal == 6 else f'海𐀁{ordinal}'*300)
                assert value == expected_value.encode()
            else:
                assert value == seen.setdefault((store,ordinal),value)
    output.write_text(json.dumps(proof, indent=2) + '\n')
    return proof
