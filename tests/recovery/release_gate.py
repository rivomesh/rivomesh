"""WS-96. Recheck the route matrix and SDD dependencies. Never grant release from a task count alone."""
import argparse
import csv
import io
import subprocess
import sys
import json
from pathlib import Path

from qualification import dependency_audit, route_audit
from delivery_status import releasable, validate
from native_scope import check_decisions, reconcile
from console_scope import verify
from release import ROOT, sha, audit, inventory

SDD = ROOT/'docs/sdd/021-interactive-workspace'


def blockers(tasks,rows):
    required={'WS-50'}|{f'WS-{i}' for i in range(76,97)}
    items={row['id']:row for row in tasks}
    done={key for key,row in items.items() if releasable(row,items)}
    missing=sorted(required-done)
    if not rows:
        missing.append('EMPTY_INVENTORY')
    for row in rows:
        key='/'.join(row[k] for k in ('product','role','routeId'))
        if not row['liveComplete']:
            missing.append(key+'/EVIDENCE')
        if row['declared']!='VERIFIED':
            missing.append(key+'/DECLARATION')
    return missing


def workspace(jar,batches):
    if not batches:
        return ['WORKSPACE_BATCH_REQUIRED']
    result=subprocess.run([sys.executable,'-E',ROOT/'tests/workspace-release-audit.py',jar,*batches],
                          text=True,stdout=subprocess.PIPE)
    if result.returncode not in (0,1) or not result.stdout:
        raise ValueError('workspace batch audit failed')
    rows=list(csv.DictReader(io.StringIO(result.stdout)))
    missing=[f"WORKSPACE/{row['product']}/{row['action']}" for row in rows
             if row['state'] in ('UNVERIFIED','SIMULATED')
             or row['state']=='READ_ONLY' and row['action'] in ('submit','approve','direct')]
    if not rows or result.returncode:
        missing.append('WORKSPACE_AUDIT_BLOCKED')
    return sorted(missing)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('jar',type=Path)
    parser.add_argument('--index',type=Path)
    parser.add_argument('--scope-manifest',type=Path)
    parser.add_argument('--matrix',type=Path)
    parser.add_argument('--workspace-batch',type=Path,action='append')
    parser.add_argument('--checkpoint-export',type=Path)
    args=parser.parse_args()
    jar=args.jar.resolve()
    digest=sha(jar)
    routes=inventory(jar)
    rows=audit(routes,digest,args.index)
    live = route_audit(rows)
    dependencies = None
    coverage=['NATIVE_SCOPE_MANIFEST_REQUIRED']
    if args.scope_manifest:
        manifest=json.loads(args.scope_manifest.read_text())
        check_decisions(manifest,digest,rows)
        native = reconcile(routes,manifest,digest,rows)
        dependencies = dependency_audit(manifest,native,args.checkpoint_export)
        coverage = native['blockers'] + ['WS-93/' + reason for reason in dependencies['blockers']]
    if sha(jar)!=digest:
        raise ValueError('artifact changed')
    tasks=json.loads((SDD/'requirements.json').read_text())['requirements']
    validate(tasks)
    pending=blockers(tasks,rows)
    if not live['complete']:
        pending.append('WS-94/INCOMPLETE_ROUTES')
    pending.extend(coverage)
    pending.extend(workspace(jar,args.workspace_batch))
    if not args.matrix:
        pending.append('CONSOLE_MATRIX_REQUIRED')
    elif verify(jar,args.matrix,args.index)['artifactSha256']!=digest:
        raise ValueError('console artifact mismatch')
    if sha(jar)!=digest:
        raise ValueError("artifact changed during audit")
    print(json.dumps(dict(artifactSha256=digest,blocked=bool(pending),blockers=pending,
                          taskAudit=dependencies,routeAudit=live),indent=2))
    raise SystemExit(int(bool(pending)))
