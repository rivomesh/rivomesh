"""Prove why an insert-driven materialized view cannot be selected as a CDC route."""
from nosql import docker, instance
import time
import subprocess

with instance("clickhouse/clickhouse-server:25.3-alpine",9000) as (cid,_):
    def sql(statement):
        return docker("exec",cid,"clickhouse-client","--query",statement)
    for _ in range(90):
        try:
            if sql("SELECT 1")=="1":
                break
        except subprocess.CalledProcessError:
            time.sleep(1)
    assert sql("SELECT version()").startswith("25.3.")
    sql("CREATE TABLE source_rows (id UInt64,v String) ENGINE=MergeTree ORDER BY id")
    sql("CREATE MATERIALIZED VIEW changes ENGINE=MergeTree ORDER BY id AS SELECT * FROM source_rows")
    sql("INSERT INTO source_rows VALUES(1,'a'),(2,'b')")
    rows="SELECT * FROM {} ORDER BY id FORMAT TSV"
    initial=sql(rows.format("source_rows"))
    assert initial=="1\ta\n2\tb" and sql(rows.format("changes"))==initial
    sql("ALTER TABLE source_rows UPDATE v='changed' WHERE id=1 SETTINGS mutations_sync=1")
    sql("ALTER TABLE source_rows DELETE WHERE id=2 SETTINGS mutations_sync=1")
    assert sql(rows.format("source_rows"))=="1\tchanged"
    assert sql(rows.format("changes"))==initial
    # Mutation metadata describes predicates, not the affected row images.
    metadata=sql("SELECT command,is_done FROM system.mutations WHERE database=currentDatabase() AND table='source_rows' ORDER BY mutation_id FORMAT TSV")
    commands=metadata.splitlines()
    assert len(commands)==2 and all(line.endswith("\t1") for line in commands),metadata
    assert "UPDATE" in commands[0] and "DELETE" in commands[1]
    assert sql("SELECT count() FROM system.columns WHERE database='system' AND table='mutations' AND name IN ('before','after','row_data')")=="0"
    sql("ALTER TABLE source_rows DELETE WHERE id=999 SETTINGS mutations_sync=1")
    assert sql("SELECT count() FROM system.mutations WHERE database=currentDatabase() AND table='source_rows' AND is_done")== "3"
    assert sql(rows.format("source_rows"))=="1\tchanged" and sql(rows.format("changes"))==initial
    # A lightweight delete initially masks the row. Verify after the mask has
    # been applied as well, so a delayed merge cannot explain the stale view.
    sql("DELETE FROM source_rows WHERE id=1 SETTINGS lightweight_deletes_sync=2")
    assert sql("SELECT count() FROM source_rows")=="0"
    assert sql(rows.format("changes"))==initial
    sql("ALTER TABLE source_rows APPLY DELETED MASK SETTINGS mutations_sync=1")
    assert sql("SELECT count() FROM source_rows")=="0"
    assert sql(rows.format("changes"))==initial
    sql("INSERT INTO source_rows VALUES (1,'replacement')")
    assert sql(rows.format("source_rows"))=="1\treplacement"
    assert sql("SELECT v FROM changes WHERE id=1 ORDER BY v FORMAT TSV")=="a\nreplacement"
    print("PASS ClickHouse lightweight delete, mask application and key reuse negative control")
    print("PASS ClickHouse 25.3 materialized view omitted committed mutation and delete, retain explicit feed")
