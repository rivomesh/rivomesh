"""Check development contracts and emit the outstanding release work for a single build."""
import argparse
import csv
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from qualification import route_audit
from release import ROOT, T, catalog, sha

ACTIONS = set('query preview submit approve direct readback recovery cancel export metrics'.split())
ANALYTICAL = set('CLICKHOUSE DORIS STARROCKS GBASE_8A HIVE'.split())
OUTBOX = {'OSCAR', 'SAP_HANA', 'IBM_DB2'}


def boundaries(profiles, decisions):
    result = {}
    for entry in profiles:
        product = entry['id']
        if entry['role'] != 'SOURCE' or product not in ANALYTICAL | OUTBOX:
            continue
        route = 'APPEND_FEED' if product in ANALYTICAL else 'TRANSACTIONAL_OUTBOX'
        condition = {'FULL_ROW_IMAGE','QUIESCED_SNAPSHOT'} if product in ANALYTICAL else {'PRIMARY_KEY'}
        profile, = entry['replicationProfiles']
        review = entry['replicationReview']['routes'][route]
        if (product in result or profile['routeId'] != route or profile['mechanism'] != route
                or review['selectionPolicy'] != 'LEGACY_COMPATIBLE'
                or entry.get('preferredCaptureRoute')
                or set(profile['operations']) != {'INSERT','UPDATE','DELETE'}
                or not {'SNAPSHOT','INCREMENTAL','SNAPSHOT_AND_INCREMENTAL'} <= set(profile['capabilities'])
                or not (condition | {'BUSINESS_COOPERATION','SINGLE_TABLE'}) <= set(profile['requirements'])):
            raise ValueError('unexpected cooperative contract '+product)
        decision, = [d for d in decisions if d['product']==product]
        if decision['decision']!='UNKNOWN' or decision['nativeInScope'] or not decision['limit'].strip():
            raise ValueError('review native integration before changing contract '+product)
        result[product] = dict(route=route, version=decision['version'], native=decision['decision'],
                               requirements=sorted(profile['requirements']), pending=decision['limit'])
    if result.keys() != ANALYTICAL | OUTBOX:
        raise ValueError('missing product contract')
    return result


def backlog(digest, actions, matrix, gate):
    if any(doc['artifactSha256'] != digest for doc in (matrix,gate)):
        raise ValueError('different build')
    routes = matrix['routes']
    audit = route_audit(routes)
    if audit != gate['routeAudit'] or matrix['missing'] != audit['incompleteRoutes']:
        raise ValueError('route audit drift')
    products = {r['product'] for r in routes}
    keys = {(a['product'],a['action']) for a in actions}
    if (not products or len(keys)!=len(actions)
            or keys!={(p,a) for p in products for a in ACTIONS}):
        raise ValueError('missing or duplicate workspace action')
    blockers = set(gate['blockers'])
    pending = {}
    for a in actions:
        state,product,action = a['state'],a['product'],a['action']
        if state not in ('UNVERIFIED','SIMULATED','READ_ONLY','WRITTEN') or (
                state!='UNVERIFIED' and (a['artifact']!=digest or not a['reference'])):
            raise ValueError('invalid workspace evidence')
        missing = state in ('UNVERIFIED','SIMULATED') or (
            state=='READ_ONLY' and action in ('submit','approve','direct'))
        if missing != (f'WORKSPACE/{product}/{action}' in blockers):
            raise ValueError('workspace release drift')
        if missing:
            pending.setdefault(product,{})[action]=state
    for r in routes:
        key = '/'.join(r[k] for k in ('product','role','routeId'))
        if r['liveComplete'] == (key+'/EVIDENCE' in blockers):
            raise ValueError('replication release drift '+key)
    if (pending or audit['gaps'] or blockers) and gate['blocked'] is not True:
        raise ValueError('open release incorrectly accepted')
    return dict(products=len(products),workspaceActions=len(keys),routes=len(routes),
                missingActions=sum(map(len,pending.values())),missingRoutes=audit['incompleteRoutes'],
                workspace=pending,replication=audit['gaps'],releaseBlocked=gate['blocked'])


def probes(jar, *, explicit=False):
    hana=ROOT/'connectors/products/relational/sap-hana/tests'
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run(['javac','-proc:none','--release','21','-cp',jar,'-d',tmp,T/'NativeDelivery.java',
                        hana/'Driver.java',hana/'WorkspaceCompatibility.java',hana/'HanaCompatibility.java'],check=True)
        def check(cmd):
            return subprocess.check_output(cmd,text=True,timeout=180,cwd=tmp).splitlines()
        java=['java','-cp',tmp+os.pathsep+str(jar)]
        checks=check(java+['io.github.rivomesh.HanaCompatibility','outbox']+(['explicit'] if explicit else []))
        checks+=check(java+['NativeDelivery','db2'])
        checks+=check([sys.executable,T/'analytical_compat.py',jar])
        required={'PASS simulated HANA rollback and update/delete replay after reopen',
                  'PASS simulated Db2 LRI rollback delete chain gap and mirror'}
        required.update(f'PASS {p} simulated shard recovery, target rollback, replay and source replacement'
                        for p in ANALYTICAL)
        if not required.issubset(checks):
            raise ValueError('incomplete simulation')
        return sorted(required)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jar',type=Path)
    parser.add_argument('batch',type=Path)
    parser.add_argument('workspace',type=Path)
    parser.add_argument('--require-release',action='store_true')
    args=parser.parse_args()
    jar=args.jar.resolve()
    digest=sha(jar)
    batch=args.batch
    def read(name):
        return json.loads((batch/name).read_text())
    def run(script,*argv):
        proc=subprocess.run([sys.executable,'-E',script,jar,*argv],text=True,stdout=subprocess.PIPE)
        if proc.returncode not in (0,1) or not proc.stdout:
            raise ValueError('audit failed '+str(script))
        return proc
    current=run(Path(__file__).with_name('release_gate.py'),'--index',batch/'live/index.json',
                '--matrix',batch/'matrix.json','--scope-manifest',batch/'scope.json',
                '--workspace-batch',args.workspace)
    gate=json.loads(current.stdout)
    if current.returncode!=int(gate['blocked']) or gate!=read('gate.json'):
        raise ValueError('regenerate release gate')
    actions=run(ROOT/'tests/workspace-release-audit.py',args.workspace)
    rows=list(csv.DictReader(io.StringIO(actions.stdout)))
    if rows!=list(csv.DictReader(io.StringIO((args.workspace/'matrix.csv').read_text()))):
        raise ValueError('regenerate workspace matrix')
    decisions=read('decisions.json')
    if decisions['artifactSha256']!=digest:
        raise ValueError('stale decisions')
    report=dict(artifactSha256=digest,contracts=boundaries(catalog(jar),decisions['decisions']),
                simulated=probes(jar),**backlog(digest,rows,read('matrix.json'),gate))
    if sha(jar)!=digest:
        raise ValueError('build changed')
    print(json.dumps(report,indent=2,sort_keys=True,ensure_ascii=False))
    return int(args.require_release and gate['blocked'])


if __name__=='__main__':
    sys.exit(main())
