"""Shared native SQL assertions for disposable tables owned by the caller."""
from decimal import Decimal

def roundtrip(request, base, revision, database, table):
    def sql(statement, role="SINK"):
        body = dict(role=role, revision=revision, database=database, limit=10, sql=statement)
        return request(base+"/sql", body)["results"][0].get("rows", [])

    def snapshot():
        return sql(f"SELECT id,n FROM {table} ORDER BY id", "SOURCE")

    original = snapshot()
    assert len(original)==2 and original[0][0]=="1" and Decimal(original[0][1])==1
    assert original[1]==["2","9007199254740993.23"]
    sql(f"INSERT INTO {table} VALUES (3,NULL)")
    assert snapshot() == original + [["3",None]]
    sql(f"UPDATE {table} SET n=-9007199254740993.23 WHERE id=3 AND n IS NULL")
    expected = original + [["3","-9007199254740993.23"]]
    assert snapshot() == expected
    sql(f"DELETE FROM {table} WHERE id=3 AND n IS NULL")
    assert snapshot() == expected
    sql(f"DELETE FROM {table} WHERE id=3 AND n=-9007199254740993.23")
    assert snapshot() == original
    print("PASS native SQL insert, conditional update, stale delete and cross-role readback")


def estimated_plan(request, base, revision, database):
    payload = dict(role="SOURCE",revision=revision,database=database,limit=10,estimate=True)
    statement = "SELECT id FROM business.orders LIMIT 2"
    result = request(base+"/sql",payload | dict(sql=statement))["results"][0]
    assert "references" not in result and "orders" in str(result["rows"]).lower(), result["columns"]
    for sql in ("EXPLAIN ANALYZE "+statement, "DELETE FROM business.orders",
                statement+"; SELECT 1", "SELECT now() FROM business.orders"):
        request(base+"/sql", payload | dict(sql=sql),status=400)
    print("PASS estimated plan, no row tokens, blocked ANALYZE, DML, scripts and function calls")
