"""Dedicated disposable distributed GaussDB only. Never run against shared or business CNs."""
import argparse
import getpass
import re
import uuid

from controller import controller
from pg_commit_fault import verify
import gauss_grid_http


def run(jar, port, database, schema, username, password):
    if not all(re.fullmatch("[a-z_][a-z0-9_]{0,62}", name) for name in (database, schema, username)):
        raise ValueError("Use simple lowercase fixture identifiers")
    if not 1 <= port <= 65535 or not password:
        raise ValueError("Missing fixture login")
    with controller(jar) as (request, _):
        row = request("/api/connections", dict(id="control", name="control", product="GAUSSDB",
                      endpoint=f"jdbc:postgresql://127.0.0.1:{port}/{database}?sslmode=disable",
                      username=username, credential=password, roles={"SOURCE":{"database":database}}), status=201)

        def sql(statement):
            result = request("/api/v1/connections/control/sql", dict(revision=row["revision"], role="SOURCE",
                             database=database, sql=statement, limit=10))["results"][0]
            return [record[0] for record in result.get("rows", [])]

        if sql("SELECT current_database()") != [database]:
            raise RuntimeError("Wrong database")
        nodes = int(sql("SELECT count(*) FROM pg_catalog.pgxc_node WHERE node_type='D'")[0])
        if nodes < 2:
            raise RuntimeError("Distributed database required")
        version = sql("SELECT version()")[0]
        print("Fixture version", version)
        scope = dict(role="SOURCE", revision=row["revision"], database=database)
        for check in (gauss_grid_http.verify, gauss_grid_http.text_array, gauss_grid_http.cross_dn):
            check(request, "/api/v1/connections/control", scope, schema)
        table = schema + ".rm_ws_fault_" + uuid.uuid4().hex[:16]
        print("Fixture table", table, flush=True)
        sql(f"CREATE TABLE {table} (id bigint PRIMARY KEY, n bigint) DISTRIBUTE BY HASH (id)")
        try:
            sql(f"INSERT INTO {table} VALUES (1,2)")
            verify(request, port, password, sql, product="GAUSSDB", database=database,
                   username=username, table=table)
        finally:
            sql(f"DROP TABLE {table}")
    return version, f"dedicated CN relay, {nodes} registered DNs, observed cross-DN write"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar")
    parser.add_argument("--port", type=int, required=True, help="Loopback-only isolated CN test port")
    for field in ("database", "schema", "username"):
        parser.add_argument("--" + field, required=True)
    parser.add_argument("--dedicated-disposable-cn", action="store_true", required=True)
    parser.add_argument("--evidence-dir", help="New directory for release evidence after successful cleanup")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Assertions must be enabled")
    from dedicated_evidence import verify_dedicated
    verify_dedicated("GAUSSDB", args.jar, args.evidence_dir,
                     lambda: run(args.jar, args.port, args.database, args.schema, args.username, getpass.getpass()))
