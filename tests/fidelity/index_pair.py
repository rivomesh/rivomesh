"""Run the real provider pair twice and check the published alias independently."""
from pathlib import Path
import json, subprocess, sys, tempfile, urllib.request
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'fixtures/workspace'))
from verify_capture import instance, ready

cp,product=sys.argv[1:]
search=product!='QDRANT'
elastic=product=='ELASTICSEARCH'
image='qdrant/qdrant:v1.16.3'
options=()
if search:
    image='docker.elastic.co/elasticsearch/elasticsearch:8.17.4' if elastic else 'opensearchproject/opensearch:2.19.3'
    options=('--memory=2200m','--tmpfs',f'/usr/share/{product.lower()}/data:rw,size=512m,uid=1000,gid=1000,mode=0700',
             '-e','discovery.type=single-node')
    options+=('-e','xpack.security.enabled=false','-e','ES_JAVA_OPTS=-Xms512m -Xmx512m -XX:ActiveProcessorCount=2') if elastic else (
        '-e','DISABLE_SECURITY_PLUGIN=true','-e','DISABLE_INSTALL_DEMO_CONFIG=true','-e','OPENSEARCH_JAVA_OPTS=-Xms512m -Xmx512m -XX:ActiveProcessorCount=2')

def request(path,data=None,method=None):
    body=None if data is None else json.dumps(data).encode()
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(urllib.request.Request(url+path,body,{'Content-Type':'application/json'},method=method),timeout=25) as res:
        return json.load(res)

with instance(image,9200 if search else 6333,options=options) as (_,port), tempfile.TemporaryDirectory() as tmp:
    url='http://127.0.0.1:'+port
    ready(lambda:request('/'))
    if search:
        definition={'settings':{'number_of_replicas':0,'analysis':{'analyzer':{'words':{'type':'standard'}}}},
                    'mappings':{'_routing':{'required':True},'properties':{'tag':{'type':'keyword'},'title':{'type':'text','analyzer':'words'},'items':{'type':'nested','properties':{'k':{'type':'keyword'}}}}},'aliases':{'business':{}}}
        request('/items',definition,'PUT')
        doc={'tag':'A','title':'Some Title','items':[{'k':'x'}]}
        request('/items/_doc/abc?routing=r1&refresh=true',doc,'PUT')
    else:
        request('/collections/items',{'vectors':{'v':{'size':3,'distance':'Dot'}},'sparse_vectors':{'s':{}}},'PUT')
        points=[{'id':i,'vector':{'v':[float(i),0.25,-0.5],'s':{'indices':[3,124],'values':[0.5,1.25]}},'payload':{'ok':i<3}} for i in (1,2,3)]
        request('/collections/items/points?wait=true',{'points':points},'PUT')
    subprocess.run(['java','-cp',cp,'io.github.rivomesh.IndexPair',product,url,tmp],check=True,timeout=100)
    if search:
        index=next(iter(request('/copy__business').values()))
        assert index['mappings']['properties']==definition['mappings']['properties']
        assert index['settings']['index']['analysis']==definition['settings']['analysis']
        hit=request('/copy__items/_doc/abc?routing=r1')
        assert hit['_source']==doc and hit['_routing']=='r1'
        result=request('/copy__business/_search',{'query':{'term':{'tag':'A'}},'aggs':{'tags':{'terms':{'field':'tag'}}}})
        assert result['hits']['hits'][0]['_id']=='abc' and result['aggregations']['tags']['buckets'][0]['doc_count']==1
    else:
        root='/collections/copy__items/points'
        actual=request(root,{'ids':[1,2,3],'with_payload':True,'with_vector':True})['result']
        for p in actual:p.pop('order_value',None)
        assert sorted(actual,key=lambda p:p['id'])==points,actual
        best=request(root+'/query',{'query':[1,0,0],'using':'v','filter':{'must':[{'key':'ok','match':{'value':True}}]},'limit':2})['result']['points']
        assert [p['id'] for p in best]==[2,1] and all(abs(p['score']-p['id'])<1e-6 for p in best)
    print('PASS',product)
