"""Elasticsearch workspace through both controller routes on a temporary loopback service."""
import json
import sys
from urllib.request import Request, build_opener, ProxyHandler
from nosql import instance
from verify_capture import ready
from snapshot_read_http import verify

urlopen = build_opener(ProxyHandler({})).open


def changes(jar,url):
    from controller import controller
    import secrets
    with controller(jar,driver=".") as (request,_):
        row=request("/api/connections",dict(id="sample",name="sample",product="ELASTICSEARCH",
            endpoint=url,username="",credential=None,roles={"SOURCE":{}}),status=201)
        def account(path,**body):
            request("/api/accounts"+path,dict(expectedRevision=request("/api/accounts")["revision"],**body),
                    method="PUT" if path.endswith("/grants") else "POST",status=201 if not path else 200)
        account("/activate")
        actors={}
        for role in ("reader","submit","approve","direct"):
            actors[role]=secrets.token_hex(24)
            account("",id=role,role="MEMBER",enabled=True,token=actors[role])
            permissions=["WORKSPACE_READ"] if role!="approve" else []
            if role!="reader":
                permissions.append("WORKSPACE_WRITE_"+role.upper())
            account("/"+role+"/grants",grants=[dict(permission=p,scope="SELECTED",resourceIds=["sample"]) for p in permissions])
        reader=actors["reader"]
        entry=request("/api/query-connections",actor=reader)["connections"][0]
        version=entry["nativeRead"]["version"]
        caps=entry["workspaceCapabilities"]
        assert caps["query"] and caps["metrics"] and caps["exportReturnedRows"] and not caps["change"]
        for role in ("approve","submit","direct"):
            caps=request("/api/workspace-write-connections",actor=actors[role])["connections"][0]["workspaceCapabilities"]
            assert caps[role] and caps["change"]==(role!="approve") and not caps["query"],caps
        def query(data,status=200):
            return request("/api/connections/sample/query/native",dict(revision=row["revision"],
                accessVersion=version,query=json.dumps(data)),reader,status)
        for operation,column in [("nodes","cpu"),("shards","state")]:
            data=dict(operation=operation)
            if operation=="shards":
                data["index"]="fixture"
            result=query(data)["results"][0]
            assert column in result["columns"] and result["rows"]
        summary=dict(operation="aggregate",index="fixture",field="label",kind="terms")
        assert query(summary)["results"][0]["rows"]==[["selected","1"]]
        stats=query(summary|dict(field="price",kind="stats"))["results"][0]["rows"][0]
        assert list(map(float,stats))==[1,32,32,32,32]
        timeline=summary|dict(kind="timeline",field="created",term={"label":"selected"},
                              range={"created":{"gte":1704067200000,"lt":1704067220000}})
        buckets=query(timeline)["results"][0]["rows"]
        assert len(buckets)==20 and buckets[0][-1]=="1" and sum(int(row[-1]) for row in buckets)==1
        assert query(summary|dict(term={"label":"missing"}))["results"][0]["rows"]==[]
        for invalid in (dict(kind="timeline"),dict(field="*"),dict(script="unsafe"),dict(kind="unknown")):
            query(summary|invalid,400)
        print("PASS filtered terms, numeric stats, bounded timeline and invalid aggregations")
        filtered=dict(operation="search",index="fixture",size=1,sort={"created":"desc"},
                      term={"label":"selected"},range={"created":{"gte":1704067199000,"lt":1704067201000}})
        assert query(filtered)["results"][0]["rows"][0][0]=="0"
        assert not query(filtered|dict(range={"created":{"gte":1000,"lt":3000}}))["results"][0]["rows"]
        assert query(filtered|dict(range={"early":{"gte":1000,"lt":3000}}))["results"][0]["rows"][0][0]=="0"
        assert not query({**filtered,"from":1})["results"][0]["rows"]
        for invalid in (dict(size=51),dict(sort={"created":"bad"}),dict(range={"created":{"gte":1,"lt":1}}),
                        dict(script="not allowed"),{"from":1001}):
            query(filtered|invalid,400)
        print("PASS nodes, shards, combined filters, pagination and invalid options")
        def preview(role,before,after,status=200):
            actor=actors[role]
            grant=request("/api/query-connections",actor=actor)["connections"][0]["nativeRead"]
            assert bool(grant.get("replacementPreview"))==(status!=403)
            return request("/api/connections/sample/query/replacement-preview",dict(revision=row["revision"],
                accessVersion=grant["version"],resource="fixture/new",original=before,replacement=after),actor,status).get("id")
        def act(role,ticket,op,expected):
            result=request("/api/v1/connections/sample/write-scalar",dict(operation=op,id=ticket),actors[role])
            assert result["state"]==expected,result["state"]
        first='{"label":"first"}'
        second='{"label":"second"}'
        preview("reader","",first,403)
        act("direct",preview("direct","",first),"DIRECT","APPLIED")
        stale=preview("direct",first,"")
        ticket=preview("submit",first,second)
        act("submit",ticket,"SUBMIT","PROPOSED")
        act("approve",ticket,"APPROVE","APPROVED")
        act("submit",ticket,"EXECUTE","APPLIED")
        act("direct",stale,"DIRECT","REJECTED")
        assert json.load(urlopen(url+"/fixture/_doc/new"))["_source"]["label"]=="second"
        act("direct",preview("direct",second,""),"DIRECT","APPLIED")
        assert json.load(urlopen(url+"/fixture/_count"))["count"]==1
        revoked=preview("direct","",first)
        account("/direct/grants",grants=[dict(permission="WORKSPACE_READ",scope="SELECTED",resourceIds=["sample"])])
        request("/api/v1/connections/sample/write-scalar",dict(operation="DIRECT",id=revoked),actors["direct"],status=403)
        preview("direct","",first,403)
        assert json.load(urlopen(url+"/fixture/_count"))["count"]==1
        print("PASS document create, submitted replacement, stale delete refusal and direct delete")


def main(jar):
    options = ('--memory=1600m', '--tmpfs', '/usr/share/elasticsearch/data:rw,uid=1000,gid=0,size=768m', '-e', 'discovery.type=single-node', '-e', 'xpack.security.enabled=false',
               '-e', 'ES_JAVA_OPTS=-Xms512m -Xmx512m')
    with instance('docker.elastic.co/elasticsearch/elasticsearch:8.17.4', 9200, options=options) as (_, port):
        url = 'http://127.0.0.1:'+port
        ready(lambda: urlopen(url+'/_cluster/health?wait_for_status=yellow', timeout=2).read(), attempts=300)
        for path, data in [('/fixture', {'settings':{'number_of_replicas':0}, 'mappings':{'properties':{'label':{'type':'keyword'},'created':{'type':'date'},'early':{'type':'date','format':'epoch_millis'}}}}),
                           ('/fixture/_doc/0?refresh=true', {'label':'selected','created':1704067200000,'early':2000,'price':32})]:
            with urlopen(Request(url+path, data=json.dumps(data).encode(), method='PUT',
                                 headers={'Content-Type':'application/json'}), timeout=60) as response:
                assert response.status in (200,201)
        changes(jar,url)
        verify(jar,'ELASTICSEARCH',url,[
            (dict(operation='indices'),'index'),
            (dict(operation='health'),'metric'),
            (dict(operation='stats',index='fixture'),'metric'),
            (dict(operation='mapping',index='fixture'),'field'),
            (dict(operation='search',index='fixture',term={'label':'selected'}),'_source'),
            (dict(operation='resolve',index='fixture'),'uuid'),
            (dict(operation='document',index='fixture',id='0'),'_primary_term')],
            selects=[('SELECT label FROM fixture', [['selected']])])
        print('PASS Elasticsearch scoped document read and stale access refusal')


if __name__ == '__main__':
    main(sys.argv[1])
