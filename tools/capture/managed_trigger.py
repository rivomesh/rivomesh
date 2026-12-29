"""Generate HANA or Oscar trigger statements for a new, quiesced single-table feed."""
import argparse
import re
import uuid


def statements(schema, table, columns, *, epoch=None, product="SAP_HANA"):
    names = (schema, table, *columns)
    if not columns or len(set(columns)) != len(columns) or any(
        not re.fullmatch(r"[A-Z][A-Z0-9_]{0,56}", name) for name in names
    ) or table.startswith("RM_CDC_"):
        raise ValueError("Use unique uppercase unquoted column names in physical order")
    head = f'"{schema}".RM_CDC_HEAD'
    source = f'"{schema}"."{table}"'
    log = f'"{schema}"."rm_cdc_{table}"'
    epoch = epoch or uuid.uuid4().hex
    if not re.fullmatch(r"[a-f0-9]{32}", epoch):
        raise ValueError("Invalid epoch")
    fields = ','.join(f'"{c}"' for c in columns)
    if product == "OSCAR":
        yield from oscar_statements(schema,table,columns,source,head,log,epoch,fields)
        return
    if product != "SAP_HANA":
        raise ValueError(product)
    yield f"""CREATE ROW TABLE {head}(TABLE_NAME VARCHAR(64) PRIMARY KEY, EPOCH VARCHAR(64) NOT NULL,
        LAST_SEQ BIGINT NOT NULL, RM_TX BIGINT, RM_COUNT INT NOT NULL)"""
    yield f"""CREATE ROW TABLE {log} AS (SELECT CAST('' AS VARCHAR(64)) AS _RM_EPOCH, CAST(0 AS BIGINT) AS _RM_SEQ,
        CAST(0 AS INTEGER) AS _RM_ORDINAL, CAST('' AS VARCHAR(2)) AS _RM_SIDE,
        CAST(0 AS INTEGER) AS _RM_COUNT,{fields} FROM {source}) WITH NO DATA"""
    yield f"ALTER TABLE {log} ADD PRIMARY KEY (_RM_EPOCH,_RM_SEQ,_RM_ORDINAL,_RM_SIDE)"
    for op, sides in [('INSERT',[('NEW','I')]), ('UPDATE',[('OLD','U0'),('NEW','U1')]), ('DELETE',[('OLD','D')])]:
        refs = ', '.join(f'{side} ROW {side}ROW' for side, _ in sides)
        writes = []
        for side, kind in sides:
            values = ','.join(f':{side}ROW."{c}"' for c in columns)
            writes.append(f"INSERT INTO {log} VALUES (:ep,:s,:n,'{kind}',:n,{values});")
        yield f"""CREATE TRIGGER "{schema}"."RM_CDC_{table}_{op}" AFTER {op} ON {source}
        REFERENCING {refs} FOR EACH ROW BEGIN
        DECLARE tx BIGINT;
        DECLARE s BIGINT;
        DECLARE n INT;
        DECLARE ep VARCHAR(64);
        SELECT UPDATE_TRANSACTION_ID INTO tx FROM SYS.M_TRANSACTIONS WHERE CONNECTION_ID=CURRENT_CONNECTION;
        IF :tx IS NULL OR :tx <= 0 THEN SIGNAL SQL_ERROR_CODE 10001 SET MESSAGE_TEXT='Missing update transaction'; END IF;
        UPDATE {head} SET LAST_SEQ=CASE WHEN RM_TX=:tx THEN LAST_SEQ ELSE LAST_SEQ+1 END,
            RM_COUNT=CASE WHEN RM_TX=:tx THEN RM_COUNT+1 ELSE 1 END, RM_TX=:tx WHERE TABLE_NAME='{table}';
        SELECT EPOCH,LAST_SEQ,RM_COUNT INTO ep,s,n FROM {head} WHERE TABLE_NAME='{table}';
        IF :n>1 THEN UPDATE {log} SET _RM_COUNT=:n WHERE _RM_EPOCH=:ep AND _RM_SEQ=:s; END IF;
        {' '.join(writes)}
        END"""
    yield f"INSERT INTO {head} VALUES ('{table}','{epoch}',0,NULL,0)"


def oscar_statements(schema, table, columns, source, head, log, epoch, fields):
    marker = f'"{schema}"."RM_TX_{table}"'
    yield f"""CREATE TABLE {head}(TABLE_NAME VARCHAR(64) PRIMARY KEY, EPOCH VARCHAR(64) NOT NULL,
        LAST_SEQ BIGINT NOT NULL, RM_COUNT INT NOT NULL)"""
    yield f"""CREATE TABLE {log} AS SELECT CAST('x' AS VARCHAR(64)) AS _RM_EPOCH, CAST(0 AS BIGINT) AS _RM_SEQ,
        CAST(0 AS INTEGER) AS _RM_ORDINAL, CAST('I' AS VARCHAR(2)) AS _RM_SIDE,
        CAST(0 AS INTEGER) AS _RM_COUNT,{fields} FROM {source} WHERE 1=0"""
    yield f"CREATE UNIQUE INDEX RM_CDC_{table}_KEY ON {log} (_RM_EPOCH,_RM_SEQ,_RM_ORDINAL,_RM_SIDE)"
    yield f"CREATE GLOBAL TEMPORARY TABLE {marker}(SEEN INT) ON COMMIT DELETE ROWS"
    for op,sides in [('INSERT',[('NEW','I')]),('UPDATE',[('OLD','U0'),('NEW','U1')]),('DELETE',[('OLD','D')])]:
        writes=[]
        for side,kind in sides:
            values = ','.join(f':{side}."{c}"' for c in columns)
            writes.append(f"INSERT INTO {log} VALUES (v_ep,v_s,v_n,'{kind}',v_n,{values});")
        yield f"""CREATE TRIGGER "{schema}"."RM_CDC_{table}_{op}" AFTER {op} ON {source}
        FOR EACH ROW DECLARE
            v_seen INTEGER;
            v_s BIGINT;
            v_n INTEGER;
            v_ep VARCHAR(64);
        BEGIN
            SELECT COUNT(*) INTO v_seen FROM {marker};
            IF v_seen=0 THEN
                INSERT INTO {marker} VALUES (1);
                UPDATE {head} SET LAST_SEQ=LAST_SEQ+1, RM_COUNT=1 WHERE TABLE_NAME='{table}';
            ELSE
                UPDATE {head} SET RM_COUNT=RM_COUNT+1 WHERE TABLE_NAME='{table}';
            END IF;
            SELECT EPOCH,LAST_SEQ,RM_COUNT INTO v_ep,v_s,v_n FROM {head} WHERE TABLE_NAME='{table}';
            IF v_n>1 THEN UPDATE {log} SET _RM_COUNT=v_n WHERE _RM_EPOCH=v_ep AND _RM_SEQ=v_s; END IF;
            {' '.join(writes)}
        END;"""
    yield f"INSERT INTO {head} VALUES ('{table}','{epoch}',0,0)"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--product",choices=["SAP_HANA","OSCAR"],default="SAP_HANA")
    parser.add_argument("schema")
    parser.add_argument("table")
    parser.add_argument("columns", nargs="+")
    args = parser.parse_args()
    for ddl in statements(args.schema, args.table, args.columns, product=args.product):
        print(ddl.rstrip(";") + ";")
