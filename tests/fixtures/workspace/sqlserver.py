"""Disposable Developer instance using the local SQL Server image and an explicitly accepted license."""
import os
import secrets
import subprocess
import sys
import time
from urllib.parse import urlencode
from controller import controller
from grid_http import empty_grid
from nosql import instance, docker


def main(jar,driver):
    if os.getenv("ACCEPT_EULA")!="Y":
        raise SystemExit("Requires existing SQL Server Developer license acceptance")
    env=os.environ|{"MSSQL_SA_PASSWORD":"Dev!"+secrets.token_hex(17)+"Aa9"}
    opts=("--platform","linux/amd64","-e","ACCEPT_EULA","-e","MSSQL_SA_PASSWORD","-e","MSSQL_PID=Developer","-m","3g")
    with instance("mcr.microsoft.com/mssql/server:2025-latest",1433,options=opts,env=env) as (cid,port):
        def sql(query):
            return docker("exec",cid,"sh","-c",'export SQLCMDPASSWORD="$MSSQL_SA_PASSWORD"; exec /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -h -1 -b -W -Q "$1"', "sh",query)
        for _ in range(100):
            try:
                sql("SELECT 1")
                break
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            raise RuntimeError("Fixture startup failed")
        sql("CREATE DATABASE grid")
        sql("USE grid; CREATE TABLE dbo.orders(id bigint primary key,title nvarchar(80),amount decimal(18,2));"
            " INSERT dbo.orders VALUES (1,N'one',10.50),(2,NULL,22.00)")
        with controller(jar,driver) as (request,_):
            saved=request("/api/connections",dict(id="grid",name="grid",product="SQLSERVER",
                endpoint=f"jdbc:sqlserver://127.0.0.1:{port};databaseName=grid;encrypt=true;trustServerCertificate=true",
                username="sa",credential=env["MSSQL_SA_PASSWORD"],roles={"SOURCE":{"database":"grid"},"SINK":{}}),status=201)
            api="/api/v1/connections/grid"
            scope=dict(revision=saved["revision"],role="SOURCE",database="grid")
            def preview():
                page=request(api+"/sql",scope|dict(sql="SELECT * FROM [dbo].[orders]",limit=10))["results"][0]
                assert page.get("references"),page.get("origin")
                refs=page["references"]
                keys={r[0]:ref for r,ref in zip(page["rows"],refs["rows"])}
                return request(api+"/sql/preview",scope|dict(result=refs["result"],changes=[
                    dict(action="UPDATE",row=keys["1"],fields=[dict(ordinal=1,value="修改"),dict(ordinal=2,value="12.30")]),
                    dict(action="DELETE",row=keys["2"],fields=[]),
                    dict(action="INSERT",temporaryId="new-1",fields=[dict(ordinal=0,value="3"),dict(ordinal=1,value="新增"),dict(ordinal=2,value="0.01")])]))
            def submit(plan):
                assert "DIRECT" in plan["availableActions"]
                return request(api+"/sql/submit?"+urlencode(scope),dict(planId=plan["planId"],version=plan["version"],
                    action="DIRECT",reason="isolated SQL Server grid"))
            sql("USE grid; CREATE TABLE dbo.empty_rows(id bigint primary key,n bigint)")
            empty_grid(request,api,saved["revision"],"grid","[dbo].[empty_rows]")
            plan=preview()
            sql("USE grid; UPDATE dbo.orders SET title=N'ONE' WHERE id=1")
            assert submit(plan)["state"]=="ROLLED_BACK"
            saved=submit(preview())
            assert saved["state"]=="COMMITTED",saved.get("code")
            assert "PASS" in sql("USE grid; IF (SELECT COUNT(*) FROM dbo.orders)=2 AND EXISTS(SELECT 1 FROM dbo.orders WHERE id=1 AND title=N'修改' AND amount=12.30) AND EXISTS(SELECT 1 FROM dbo.orders WHERE id=3 AND title=N'新增' AND amount=0.01) PRINT 'PASS'")
            print("PASS SQL Server grid Unicode, decimal, nulls, conflicts and mixed commit")

            from grid_http import review_and_read_only
            password="Grid!"+secrets.token_hex(18)+"Aa9"
            sql(f"CREATE LOGIN grid_reader WITH PASSWORD='{password}'; USE grid; CREATE USER grid_reader FOR LOGIN grid_reader;"
                " GRANT SELECT ON dbo.empty_rows TO grid_reader")
            review_and_read_only(request,api,scope["revision"],"grid","[dbo].[empty_rows]",dict(
                product="SQLSERVER",endpoint=f"jdbc:sqlserver://127.0.0.1:{port};databaseName=grid;encrypt=true;trustServerCertificate=true",
                username="grid_reader",credential=password))

if __name__=="__main__":
    main(*sys.argv[1:])
