"""Shared saved-login checks for isolated relational fixtures."""
import secrets
from uuid import uuid4


def restricted_reader(request, product, endpoint, reader, saved):
    base="/api/v1/connections/grid"
    row=request("/api/connections",dict(id="report",name="report",product=product,endpoint=endpoint,
                  username="reporter",credential=reader,roles={"SOURCE":{}}),status=201)
    def account(path,method="POST",status=200,**data):
        return request("/api/accounts"+path,dict(expectedRevision=request("/api/accounts")["revision"],**data),
                       method=method,status=status)
    account("/activate")
    token=secrets.token_hex(24)
    account("",status=201,id="reader",role="MEMBER",enabled=True,token=token)
    account("/reader/grants","PUT",grants=[dict(permission="WORKSPACE_READ",scope="SELECTED",resourceIds=["report"])])
    entry,=request("/api/query-connections",actor=token)["connections"]
    assert entry["id"]=="report"
    def query(sql,status=200,params=None):
        return request("/api/connections/report/query",dict(expectedRevision=row["revision"],queryId=str(uuid4()),
                       sql=sql,parameters=params or [],limit=1),token,status)
    assert query("SELECT note FROM business.report WHERE id = ?",params=[2])["rows"]==[["two"]]
    assert len(query("SELECT id FROM business.report")["rows"])==1
    query("DELETE FROM business.report",403)
    query("SELECT id FROM business.hidden",403)
    query("SELECT id FROM business.orders",403)
    query("SELECT table_name FROM information_schema.tables",400)
    request("/api/v1/connections/report/sql",dict(role="SOURCE",revision=row["revision"],sql="SELECT 1",limit=1),token,403)
    for verb,relation in (("REVOKE","FROM"),("GRANT","TO")):
        request(base+"/sql",dict(role="SOURCE",revision=saved["revision"],limit=1,
                sql=f"{verb} SELECT ON business.report {relation} reporter"))
        if verb=="REVOKE":
            query("SELECT id FROM business.report",403)
    assert query("SELECT note FROM business.report WHERE id = ?",params=[1])["rows"]==[["one"]]
    account("/reader/grants","PUT",grants=[])
    query("SELECT id FROM business.report",403)
    account("/reader/grants","PUT",grants=[dict(permission="WORKSPACE_READ",scope="SELECTED",resourceIds=["report"])])
    request.migrate(token)
    tenant="/api/tenants/default/"
    entry,=request(tenant+"query-connections",actor=token)["connections"]
    assert entry["id"]=="report"
    body=dict(expectedRevision=entry["revision"],queryId=str(uuid4()),sql="SELECT note FROM business.report WHERE id = ?",
              parameters=[2],limit=1)
    assert request(tenant+"connections/report/query",body,token)["rows"]==[["two"]]
    print("PASS",product,"scoped saved reader, binding, budget, view and DML refusal, revocation")
