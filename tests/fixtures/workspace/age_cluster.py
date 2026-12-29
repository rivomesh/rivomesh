"""AGE SQL and graph routing on a disposable three-voter control plane."""
import os
from uuid import uuid4
from pathlib import Path
import runpy
from tempfile import TemporaryDirectory
from types import SimpleNamespace


def verify(jar, login):
    route = runpy.run_path(str(Path(__file__).parents[2]/"workspace-write-postgres-native.py"))["routed_writes"]
    args = SimpleNamespace(artifact=Path(jar), java_home=Path(os.environ["JAVA_HOME"]),
                           chrome=None, csv_provider=None, session_baseline=None)

    def scenario(check, request, create_account, stop, start, ready, wait_for):
        name = "orders-routed"
        base = "/api/v1/connections/" + name
        saved, _ = check("a", "/api/connections", login | dict(id=name, name=name), status=201)
        revision = saved["revision"]
        reader = create_account("age-reader", ["WORKSPACE_READ"])
        context = dict(role="SOURCE", revision=revision, limit=10)
        query = "SELECT id,n FROM public.amounts ORDER BY id"
        graph = ("SELECT pg_catalog.format('%s', v) FROM ag_catalog.cypher('example', "
                 "$$ MATCH (v:Person) RETURN v $$) AS (v ag_catalog.agtype)")

        def sql(node, statement, role="SOURCE"):
            result, _ = check(node, base+"/sql", context | dict(role=role, sql=statement))
            return result["results"][0]

        def report(node):
            item, = check(node, "/api/query-connections", actor=reader)[0]["connections"]
            assert item["id"] == name
            data, _ = check(node, "/api/connections/"+name+"/query",
                    dict(expectedRevision=revision,queryId=str(uuid4()),limit=1,
                         sql="SELECT note FROM public.report WHERE id = ?", parameters=[2]), actor=reader)
            assert data["rows"]==[["two"]]

        for node in "abc":
            report(node)
            check(node,base+"/sql",context | dict(sql=query),actor=reader,status=403)
        before = sql("b",query)["rows"]
        assert len(before)==2
        people = sql("c",graph)
        assert len(people["rows"])==2 and not people.get("references")
        sql("a","INSERT INTO public.amounts VALUES(17,17.23)","SINK")
        assert sql("b",query)["rows"]==before+[["17","17.23"]]
        stop("a")
        try:
            assert sql("c",query)["rows"]==before+[["17","17.23"]]
        finally:
            start("a")
            ready("a")
        report("a")
        sql("b","DELETE FROM public.amounts WHERE id=17 AND n=17.23","SINK")
        assert sql("a",query)["rows"]==before
        assert sorted(sql("a",graph)["rows"])==sorted(people["rows"])
        print("PASS AGE three voters, reader isolation, graph and SQL, restart and cleanup")

    with TemporaryDirectory() as home:
        route(args,Path(home),scenario=scenario)
