"""Verify packaged console output against independently audited route reports."""
import json
import subprocess
import sys
import zipfile
from pathlib import Path

from release import audit, catalog, sha


def verify(jar, matrix, index):
    digest = sha(jar)
    pin = sha(matrix)
    adapters = catalog(jar, matrix, pin)
    baseline = catalog(jar)
    routes = {}
    for row in baseline:
        for route in row['replicationProfiles']:
            for field in ("operations", "requirements", "capabilities"):
                route[field].sort()
            key = row['id'], row['role'], route['routeId']
            if key in routes or row['replicationReview']['routes'][key[-1]]['buildScopes']:
                raise ValueError(key)
            routes[key] = route
    rows = audit(routes, digest, index)
    missing = sum(not row['liveComplete'] for row in rows)
    if not rows or json.loads(matrix.read_bytes()) != dict(artifactSha256=digest, missing=missing, routes=rows):
        raise ValueError('matrix does not match audited reports')
    expected = {}
    for row in rows:
        key = row['product'], row['role'], row['routeId']
        expected[key] = [dict(artifactSha256=digest, version=s['version'], topology=s['topology'],
                          status='PARTIALLY_VERIFIED' if s['missing'] else 'VERIFIED',
                          checks=s['passed'], missing=s['missing'], reportSha256=s['sha256'],
                          failoverSupported=s['failoverSupported']) for s in row['scopes']]
    for adapter in adapters:
        review = adapter['replicationReview']
        if not all(adapter[k].strip() for k in ('note','noteZh')) or review['roleStatus'] != adapter['status']:
            raise ValueError(adapter['id'])
        for route in adapter['replicationProfiles']:
            for field in ("operations", "requirements", "capabilities"):
                route[field].sort()
            key = adapter['id'], adapter['role'], route['routeId']
            if routes[key] != route or review['routes'][key[-1]]['buildScopes'] != expected.pop(key):
                raise ValueError(key)
    if expected:
        raise ValueError('missing routes')
    with zipfile.ZipFile(jar) as archive:
        js = archive.read('console/app.js').decode()
    functions = js[js.index('function replicationLabel('):js.index('function adapterCaptureLabel(')]
    harness = """
const assert=require('node:assert/strict');
const text=(tag,textContent)=>({textContent,append(...kids){this.textContent+=' '+kids.map(x=>x.textContent).join(' ')}});
let lang;
const inventory=JSON.parse(require('node:fs').readFileSync(0,'utf8'));
for(const a of typeof reviewedCatalog==='function'?reviewedCatalog(inventory):inventory){
 const review=a.replicationReview;
 const profiles=a.replicationProfiles;
 const scopesFor=r=>review.routes[r.routeId].buildScopes;
 const complete=r=>scopesFor(r).length>0 && scopesFor(r).every(s=>s.status==='VERIFIED' && !s.missing.length);
 const build=!profiles.some(r=>scopesFor(r).length)?'UNVERIFIED':
             profiles.every(complete)?'VERIFIED':'PARTIALLY_VERIFIED';
 const graded=typeof routeVerification==='function';
 if(graded)assert.equal(review.buildStatus,build,a.id+' '+a.role);
 const expected=graded&&['AVAILABLE','VERIFIED'].includes(a.status)&&(review.currentBuild||build!=='UNVERIFIED')?build:review.displayStatus;
 assert.equal(replicationStatus(a),expected,a.id+' '+a.role);
 assert.equal(replicationStatus({...a,replicationReview:null}),review.displayStatus);
 for(lang of ['zh','en']) for(const r of a.replicationProfiles){
  const out=replicationDetails([r],review).textContent;
  const scopes=review.routes[r.routeId].buildScopes;
  assert.equal(out.includes(lang==='zh'?'当前构建实测':'Current build test'),scopes.length>0);
  const grade=graded&&scopes.length?(complete(r)?'VERIFIED':'PARTIALLY_VERIFIED'):review.currentBuild?'UNVERIFIED':r.verification;
  if(graded)assert.equal(routeVerification(r,review),grade,a.id+' '+r.routeId);
  const terms=[r.routeId,...(r.mechanism?[replicationRouteLabel(r)]:[]),replicationLabel(grade),...r.operations,
               ...r.capabilities.map(replicationLabel),...r.requirements.map(replicationLabel)];
  for(const s of scopes)terms.push(s.version,s.topology,s.artifactSha256,replicationLabel(s.status),
                                    ...s.checks.map(replicationLabel),...s.missing.map(replicationLabel));
  for(const term of terms)assert(out.includes(term),a.id+' '+term);
 }
}
"""
    subprocess.run(['node','-e',functions+harness],input=json.dumps(adapters),text=True,check=True)
    if sha(jar) != digest or sha(matrix) != pin:
        raise ValueError('artifact or matrix changed')
    return dict(artifactSha256=digest, matrixSha256=pin, products=len({a['id'] for a in adapters}),
                roles=len(adapters), routes=len(rows), languages=['zh','en'], liveComplete=len(rows)-missing,
                missing=missing)


if __name__ == '__main__':
    print(json.dumps(verify(*map(Path,sys.argv[1:])),indent=2))
