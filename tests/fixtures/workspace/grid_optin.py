"""Connection ACL and transaction acceptance for compatible JDBC fixtures."""
import secrets
from urllib.parse import urlencode
from uuid import uuid4
from grid_http import exercise, empty_grid, execute_approved


def access(request,login,sql,*,metadata_grant="PROCESS",ddl_cycle=None,unsupported=(),read_only=False,rotate=None):
    product=login["product"]
    saved=request("/api/connections",login | dict(id="grid-optin",name="grid-optin",
                  roles={"SOURCE":{"database":"grid"},"SINK":{}}),status=201)
    import cancel_live
    if cancel_live.selected(product):
        return cancel_live.exercise(request,product,saved["revision"],"grid-optin")
    assert "workspaceReadCapability" not in saved
    reader=secrets.token_hex(24)
    def accounts(path,body,method="POST",status=200):
        revision=request("/api/accounts")["revision"]
        return request("/api/accounts"+path,body|dict(expectedRevision=revision),method=method,status=status)
    accounts("/activate",{})
    accounts("",dict(id="sql-reader",role="MEMBER",enabled=True,token=reader),status=201)
    def grant_read():
        accounts("/sql-reader/grants",dict(grants=[dict(permission="WORKSPACE_READ",scope="ALL",resourceIds=[])]),method="PUT")
    grant_read()
    reviewer=secrets.token_hex(24)
    accounts("",dict(id="sql-reviewer",role="MEMBER",enabled=True,token=reviewer),status=201)
    accounts("/sql-reviewer/grants",dict(grants=[dict(permission="WORKSPACE_WRITE_APPROVE",scope="ALL",resourceIds=[])]),method="PUT")
    def catalog():
        return request("/api/query-connections",actor=reader)["connections"]
    def assert_revoked():
        denied = request("/api/query-connections",actor=reader,status=403)
        assert denied["code"] == "FORBIDDEN"
    def query(sql,status=200):
        return request("/api/connections/grid-optin/query",dict(expectedRevision=saved["revision"],
             queryId=str(uuid4()),sql=sql,parameters=[],limit=10),actor=reader,status=status)
    select="SELECT id,note FROM grid.report"
    assert [row["id"] for row in catalog()]==["grid-optin"]
    assert query(select)["rows"]==[["1","fixture"]]
    query("DELETE FROM grid.report",403)
    if read_only:
        accounts("/sql-reader/grants",dict(grants=[]),method="PUT")
        assert_revoked()
        query(select,403)
        print("PASS",product,"bounded SELECT, denied write and connection ACL revocation")
        return
    api="/api/v1/connections/grid-optin"
    scope=dict(revision=saved["revision"],role="SOURCE",database="grid")
    def page():
        return request(api+"/sql",scope|dict(sql="SELECT * FROM grid.grid_rows",limit=10))["results"][0]
    result=page()
    assert "references" in result, result.get("origin")
    refs=result["references"]
    assert "DIRECT" in refs["routeHints"], refs["routeHints"]
    plan=request(api+"/sql/preview",scope|dict(result=refs["result"],changes=[
        dict(action="DELETE",row=refs["rows"][0],fields=[])]))
    assert "DIRECT" in plan["availableActions"],plan.get("code")
    accounts("/sql-reader/grants",dict(grants=[]),method="PUT")
    assert_revoked()
    query(select,403)
    print("PASS",product,"bounded SELECT, denied write and connection ACL revocation")
    assert sql("SELECT COUNT(*) FROM grid_rows")==["2"]
    refs=page()["references"]
    plan=request(api+"/sql/preview",scope|dict(result=refs["result"],changes=[
        dict(action="INSERT",temporaryId="new-4",fields=[dict(ordinal=0,value="4"),dict(ordinal=1,value="6")])]))
    proposal=request(api+"/sql/submit?"+urlencode(scope),dict(planId=plan["planId"],version=plan["version"],
                     action="SUBMIT",reason="isolated approval"))
    assert proposal["state"]=="PROPOSED"
    intent=api+"/write-intents/"+proposal["id"]
    denied=request(intent,dict(expectedVersion=proposal["version"],action="APPROVE"),status=409)
    assert denied["code"]=="WORKSPACE_WRITE_DISTINCT_REVIEWER_REQUIRED",denied.get("code")
    assert request(intent)["state"]=="PROPOSED"
    approval=request(intent,dict(expectedVersion=proposal["version"],action="APPROVE"),actor=reviewer)
    assert approval["state"]=="APPROVED" and sql("SELECT COUNT(*) FROM grid_rows")==["2"]
    execute_approved(request,intent,approval,lambda:sql("SELECT n FROM grid_rows WHERE id=4"),[],["6"])
    sql("DELETE FROM grid_rows WHERE id=4")
    print("PASS", product, "separate reviewer, approval and proposer execution")
    empty_grid(request,api,saved["revision"],"grid","grid.empty_rows")
    exercise(request,api,saved["revision"],"grid","grid",sql)
    print("PASS", product, "stale plan rejected, mixed grid changes and atomic rollback")

    for name in unsupported:
        result=request(api+"/sql",scope|dict(sql="SELECT * FROM grid."+name,limit=10))["results"][0]
        assert "references" not in result, name
    if unsupported:
        print("PASS", product, "unsupported layouts remain read-only")

    def edit_note(*, optional=False):
        result=request(api+"/sql",scope|dict(sql="SELECT * FROM grid.report",limit=10))["results"][0]
        if optional and "references" not in result:
            return {"availableActions":[]}
        refs=result["references"]
        return request(api+"/sql/preview",scope|dict(result=refs["result"],changes=[
            dict(action="UPDATE",row=refs["rows"][0],fields=[dict(ordinal=1,value="edited")])]))
    def reject(plan):
        receipt=request(api+"/sql/submit?"+urlencode(scope),dict(planId=plan["planId"],version=plan["version"],
                        action="DIRECT",reason="isolated conflict"))
        assert receipt["state"]=="ROLLED_BACK",receipt.get("code")
        assert sql("SELECT note FROM report")==["FIXTURE"]
    plan=edit_note()
    sql("UPDATE report SET note='FIXTURE'")
    reject(plan)
    if ddl_cycle:
        plan=edit_note()
        ddl_cycle()
        reject(plan)
        print("PASS", product, "stale plan after schema round trip")
    plan=edit_note()
    sql("RENAME TABLE report TO old_report; CREATE TABLE report LIKE old_report; INSERT INTO report SELECT * FROM old_report")
    reject(plan)
    sql(f"REVOKE {metadata_grant} ON *.* FROM 'fixture'@'%'")
    assert not edit_note(optional=True)["availableActions"]
    grant_read()
    assert query(select)["rows"]==[["1","FIXTURE"]]
    accounts("/sql-reader/grants",dict(grants=[]),method="PUT")
    assert_revoked()
    print("PASS", product, "case-only conflict, physical replacement and metadata visibility")
    if rotate:
        # Restore the fixture metadata grant, then leave an approval outstanding across credential rotation.
        sql(f"GRANT {metadata_grant} ON *.* TO 'fixture'@'%'")
        refs=page()["references"]
        plan=request(api+"/sql/preview",scope|dict(result=refs["result"],changes=[
            dict(action="INSERT",temporaryId="new-5",fields=[dict(ordinal=0,value="5"),dict(ordinal=1,value="7")])]))
        pending=request(api+"/sql/submit?"+urlencode(scope),dict(planId=plan["planId"],version=plan["version"],
                        action="SUBMIT",reason="credential rotation"))
        path=api+"/write-intents/"+pending["id"]
        before=request(path)
        password=secrets.token_hex(24)
        rotate(password)
        updated=request("/api/connections/grid-optin",dict(expectedRevision=saved["revision"],name="grid-optin",
                        endpoint=login["endpoint"],username=login["username"],credential=password,
                        roles={"SOURCE":{"database":"grid"},"SINK":{}}),method="PUT")
        assert updated["revision"]!=saved["revision"]
        assert_revoked()
        assert request(path)==before
        request(path,dict(expectedVersion=pending["version"],action="APPROVE"),actor=reviewer,status=409)
        assert sql("SELECT COUNT(*) FROM grid_rows WHERE id=5")==["0"]
        print("PASS rotation preserves pending proposal, rejects approval and clears reads")
