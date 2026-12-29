"""Same session across voters, with CSV present on a/b only and data on b only."""
import os
from pathlib import Path
import runpy
import sys
import secrets
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from urllib.parse import urlencode


def scenario(check, request, create_account, stop, start, ready, wait_for):
    reports = home / "ratis-b/csv/reports"
    reports.mkdir()
    (reports/"orders.csv").write_text("id,note\n1,only-on-b\n")
    saved, _ = check("a", "/api/connections", dict(id="orders-routed", name="reports",
                     product="CSV", endpoint="csv://local/reports", roles={"SOURCE": {}}), status=201)
    reader = create_account("reports-user", ["WORKSPACE_READ"], ["a","b","c"])
    session, headers = check("a", "/api/session", {}, actor=reader)
    cookie = {"Cookie": headers["Set-Cookie"].split(";",1)[0], "X-CSRF-Token": session["csrfToken"]}
    base = "/api/connections/orders-routed/file-preview"
    query = "?" + urlencode(dict(revision=saved["revision"]))
    for node, code in [("a", "SNAPSHOT_FILE_DATASET_NOT_ACCESSIBLE"), ("c", "SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED")]:
        denied, _ = check("b", base+query+"&executor="+node, actor=cookie, status=409)
        assert denied["code"] == code, denied["code"]
    preview = dict(revision=saved["revision"], executor="b", sql="SELECT * FROM orders LIMIT 1")
    assert check("a", base, preview, actor=cookie)[0]["rows"] == [["1", "only-on-b"]]
    print("PASS heterogeneous provider and executor isolation", flush=True)

def tenants(check, request, create_account, stop, start, ready, wait_for):
    token = secrets.token_hex(24)
    check("b", "/api/accounts", dict(expectedRevision=check("a", "/api/accounts")[0]["revision"],
          id="reports-user", role="MEMBER", enabled=True, token=token), status=201)
    revision = check("c", "/api/platform/tenants")[0]["revision"]
    check("b", "/api/platform/tenants/north", dict(expectedRevision=revision, name="North",
          status="ACTIVE", loginMethods=["TOKEN"], confirmed=True,
          members={"reports-user":["TENANT_ADMIN"]}), "PUT")
    session, headers = check("a", "/api/session", {}, actor=token)
    cookie = {"Cookie": headers["Set-Cookie"].split(";",1)[0], "X-CSRF-Token": session["csrfToken"]}
    revision = check("a", "/api/session/tenants/north", actor=cookie)[0]["revision"]
    tenant_cookie = cookie | {"X-Rivomesh-Tenant":"north", "X-Authorization-Revision":revision}
    for node in "abc":
        north = check(node, "/api/tenants/north/v1/connections", actor=tenant_cookie)[0]
        assert not north["connections"]
        for path in ["/api/session/tenants/default","/api/tenants/default/query-connections"]:
            status, body, _ = request(node, path, actor=cookie | {"X-Rivomesh-Tenant":"default"})
            assert status in (403,404), (node,path,status,body.get("code"))
        status, body, _ = request(node, "/api/tenants/default/connections/orders-routed/query/native",
                                  {}, actor=tenant_cookie)
        assert status in (403,404,409), (node,status,body.get("code"))
    print("PASS cross-tenant denial and tenant header isolation across all three voters")


if __name__ == "__main__":
    routed = runpy.run_path(str(Path(__file__).parents[2]/"workspace-write-postgres-native.py"))["routed_writes"]
    args = SimpleNamespace(artifact=Path(sys.argv[1]), java_home=Path(os.environ["JAVA_HOME"]),
                           chrome=None, csv_provider=Path(sys.argv[2]), session_baseline=None)
    args.bootstrap_tenant = True
    with TemporaryDirectory() as tmp:
        home = Path(tmp)
        routed(args, home, scenario=tenants)
    args.bootstrap_tenant = False
    with TemporaryDirectory() as tmp:
        home = Path(tmp)
        routed(args, home, scenario=scenario)
