"""Opt-in loopback tunnel to a dedicated PolarDB MySQL primary and disposable schema."""
import argparse
import getpass
import re
import uuid

from controller import controller
from native_roundtrip import roundtrip


def verify(request, revision, database):
    if not re.fullmatch("[a-z_][a-z0-9_]{0,62}", database):
        raise ValueError("Expected simple fixture schema")
    base = "/api/v1/connections/polar"

    def sql(statement, role="SINK"):
        payload = dict(revision=revision, role=role, database=database, limit=10, sql=statement)
        return request(base+"/sql", payload)["results"][0].get("rows", [])

    versions=set()
    for role in ("SOURCE","SINK"):
        markers = sql("SHOW VARIABLES LIKE '%polardb_version%'", role)
        version=next((value.strip() for key,value in markers
                      if "polardb_version" in key.lower() and value and value.strip()), None)
        if not version:
            raise RuntimeError("No PolarDB version marker")
        versions.add(version)
        if sql("SELECT DATABASE(), @@GLOBAL.read_only", role) not in (
                [[database,"0"]], [[database,"false"]]):
            raise RuntimeError("Unexpected schema or read-only endpoint")
    if len(versions)!=1:
        raise RuntimeError("PolarDB role versions differ")
    print("PolarDB", version)
    table = database+".rm_ws_"+uuid.uuid4().hex
    sql(f"CREATE TABLE {table}(id bigint PRIMARY KEY,n decimal(20,2)) ENGINE=InnoDB")
    try:
        sql(f"INSERT INTO {table} VALUES(1,1.00),(2,9007199254740993.23)")
        assert sql(f"SELECT id,n FROM {table} ORDER BY id LIMIT 1 OFFSET 1","SOURCE") == [["2","9007199254740993.23"]]
        roundtrip(request,base,revision,database,table)
    finally:
        sql("DROP TABLE "+table)
    return "PolarDB "+version, "dedicated MySQL primary, InnoDB"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--username", required=True)
    parser.add_argument("--dedicated-disposable-primary", action="store_true", required=True)
    parser.add_argument("--evidence-dir", help="New directory for release evidence after successful cleanup")
    args = parser.parse_args()
    if not __debug__ or not 1 <= args.port <= 65535 or not re.fullmatch("[a-z_][a-z0-9_]{0,62}",args.database):
        parser.error("Invalid port, schema or disabled assertions")
    from dedicated_evidence import verify_dedicated
    def exercise():
        with controller(args.jar) as (request,_):
            saved = request("/api/connections",dict(id="polar", name="polar", product="POLARDB",
                            endpoint=f"jdbc:mysql://127.0.0.1:{args.port}/{args.database}?sslMode=REQUIRED",
                            username=args.username,credential=getpass.getpass(),roles={"SOURCE":{},"SINK":{}}),status=201)
            return verify(request,saved["revision"],args.database)
    verify_dedicated("POLARDB", args.jar, args.evidence_dir, exercise)
