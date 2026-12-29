"""Check provider templates and authorization through real HTTP routes."""
from controller import controller
import json, secrets

def verify(jar, product, endpoint, queries, username="", credential=None, *, selects=()):
    with controller(jar,driver=".") as (request,_):
        row=request("/api/connections",dict(id="sample",name="sample",product=product,
            endpoint=endpoint,username=username,credential=credential,roles={"SOURCE":{}}),status=201)
        assert "workspaceReadCapability" not in row
        capabilities=request("/api/capabilities")
        profile=next(x for x in capabilities if x["id"]==product and "nativeSnapshotUi" in x)
        templates={json.loads(example["query"])["operation"] for example in profile["nativeSnapshotUi"]["examples"]}
        reader=secrets.token_hex(24)
        def account(path,**body):
            request("/api/accounts"+path,dict(expectedRevision=request("/api/accounts")["revision"],**body),
                    method="PUT" if path.endswith("/grants") else "POST",status=201 if not path else 200)
        account("/activate")
        account("",id="reader",role="MEMBER",enabled=True,token=reader)
        account("/reader/grants",grants=[dict(permission="WORKSPACE_READ",scope="SELECTED",resourceIds=["sample"])])
        for prefix in ("/api/","/api/tenants/default/"):
            if prefix!="/api/":
                request.migrate(reader)
                row=request(prefix+"connections")["connections"][0]
            base=prefix+"connections/sample"
            version=next(x for x in request(prefix+"query-connections",actor=reader)["connections"]
                         if x["id"]==row["id"])["nativeRead"]["version"]
            path=base+"/query/native"
            for query,expected in queries:
                assert query["operation"] in templates
                body=dict(revision=row["revision"],accessVersion=version,query=json.dumps(query))
                result=request(path,body,reader)["results"][0]
                assert expected in result["columns"] and result["rows"]
            for sql,expected in selects:
                result=request(path,body|dict(query=sql),reader)["results"][0]
                assert result["rows"] == expected, result["columns"]
            request(path,body|dict(accessVersion="stale"),reader,403)
            print("PASS",product,prefix,"templates, scoped reads and revocation")
