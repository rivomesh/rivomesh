"""Audit one full packaged catalog against external, route-specific live evidence."""
from pathlib import Path
import argparse
import hashlib
import json
import os
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]
T = ROOT/'tests/fixtures/workspace'


def sha(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream,'sha256').hexdigest()


def catalog(jar, matrix=None, pin=None):
    with tempfile.TemporaryDirectory() as directory:
        cp = os.pathsep.join([directory,str(jar),str(ROOT/'deploy/development/drivers/*')])
        subprocess.run(['javac','-proc:none','-cp',cp,'-d',directory,T/'SourceCapabilityInventory.java'],check=True)
        opts=[] if matrix is None else ['-Drivomesh.qualification.matrix='+str(matrix.resolve()),
                                         '-Drivomesh.qualification.sha256='+(pin or sha(matrix))]
        output = subprocess.check_output(['java',*opts,'-cp',cp,'io.github.rivomesh.platform.SourceCapabilityInventory','--json'],text=True,stderr=subprocess.PIPE)
    return [json.loads(line) for line in output.splitlines()]


def inventory(jar):
    rows = {}
    for item in catalog(jar):
        for route in item['replicationProfiles']:
            key=(item['id'],item['role'],route['routeId'])
            if key in rows:
                raise ValueError('duplicate route')
            rows[key]=route
    if not rows:
        raise ValueError('empty inventory')
    return rows


def checks(route):
    caps=set(route['capabilities'])
    required={'REAL_INSTANCE','TASK','READBACK','RESTART'} | set(route['operations']) | caps
    if caps & {'INCREMENTAL','INCREMENTAL_APPLY','STREAM_CONSUME','STREAM_PUBLISH'}:
        required.add('REPLAY')
    if caps & {'INCREMENTAL','STREAM_CONSUME'}:
        required.update({'GAP_REJECTED','IDENTITY_CHANGED'})
    if 'SNAPSHOT_AND_INCREMENTAL' in caps:
        required.add('HANDOFF')
    if route.get('mechanism') in {'TRANSACTION_LOG','LOGICAL_REPLICATION','DATABASE_CDC','TRANSACTIONAL_OUTBOX'}:
        required.add('ROLLBACK')
    return required


def inspect_report(entry, routes, artifact, base):
    key=tuple(entry[k] for k in ('product','role','routeId'))
    if key not in routes or entry['artifactSha256']!=artifact or entry['level']!='LIVE':
        raise ValueError('unknown route, wrong artifact or non-live evidence')
    path=(base/entry['file']).resolve()
    if not path.is_relative_to(base) or not path.is_file():
        raise ValueError('invalid report path or digest')
    raw=path.read_bytes()
    if hashlib.sha256(raw).hexdigest()!=entry['sha256']:
        raise ValueError('report digest mismatch')
    data=json.loads(raw)
    for name in ('product','role','routeId','artifactSha256','level','version','topology'):
        if not isinstance(entry[name],str) or not entry[name].strip() or entry[name]!=data[name]:
            raise ValueError('scope mismatch '+name)
    if data['result']!='PASS' or not isinstance(data['checks'],dict) or not data['checks'] or any(
            v!='PASS' for v in data['checks'].values()):
        raise ValueError('failed or empty evidence')
    if not isinstance(data['failoverSupported'],bool):
        raise ValueError('missing failover scope')
    required=checks(routes[key])
    if data['failoverSupported']:
        required.add('FAILOVER')
    return key, dict(missing=sorted(required-set(data['checks'])),
                     passed=sorted(required.intersection(data['checks'])),
                     failoverSupported=data['failoverSupported'])


def audit(routes,artifact,index):
    rows={}
    if index:
        base=index.resolve().parent
        for entry in json.loads(index.read_text()):
            key,verified=inspect_report(entry,routes,artifact,base)
            scope=(*key,entry['version'],entry['topology'])
            if scope in rows:
                raise ValueError('duplicate scope')
            rows[scope]=dict(**verified,report=entry['file'],sha256=entry['sha256'])
    matrix=[]
    for key,route in sorted(routes.items()):
        scopes=[dict(version=k[3],topology=k[4],**v) for k,v in rows.items() if k[:3]==key]
        matrix.append(dict(product=key[0],role=key[1],routeId=key[2],declared=route['verification'],
                           required=sorted(checks(route)),scopes=scopes,liveComplete=bool(scopes) and all(not r['missing'] for r in scopes)))
    return matrix


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jar',type=Path)
    parser.add_argument('output',type=Path)
    parser.add_argument('--index',type=Path)
    args=parser.parse_args()
    jar=args.jar.resolve()
    digest=sha(jar)
    rows=audit(inventory(jar),digest,args.index)
    if sha(jar)!=digest:
        raise ValueError('artifact changed')
    missing=sum(not row['liveComplete'] for row in rows)
    args.output.write_text(json.dumps(dict(artifactSha256=digest,missing=missing,routes=rows),indent=2)+'\n')
    print('Routes:',len(rows),'Missing complete live evidence:',missing)
    raise SystemExit(int(missing!=0))
