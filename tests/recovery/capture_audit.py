"""Read-only migration audit. Consume sanitized runtime facts only, never print connection settings."""
import json
import sys
from pathlib import Path
from release import inventory, sha
from feasibility import NATIVE, COOP


def plan(routes, tasks):
    sources={}
    for (product,role,key),route in routes.items():
        if role=='SOURCE' and 'INCREMENTAL' in route['capabilities']:
            sources.setdefault(product,{})[key]=route
    seen=set()
    for task in tasks:
        name=task['task']
        if not name or name in seen:
            raise ValueError('duplicate or empty task')
        seen.add(name)
        product=task['product']
        choices=sources.get(product,{})
        active=task.get('activeRoute')
        pinned=task.get('captureRouteId')
        result=dict(task=name,product=product)
        if task.get('snapshotOnly') is True and (active or pinned):
            result['decision']='INSPECT_CHECKPOINT'
        elif task.get('snapshotOnly') is True:
            result['decision']='NOT_INCREMENTAL'
        elif not active or active not in choices or (pinned and active!=pinned):
            result['decision']='INSPECT_CHECKPOINT'
        elif choices[active]['mechanism'] not in COOP:
            result['decision']='KEEP_NATIVE_OR_STREAM'
        else:
            alternatives=[key for key,r in choices.items()
                          if r['mechanism'] in NATIVE
                          and r['verification'] in {'VERIFIED','PARTIALLY_VERIFIED'}
                          and set(r['operations']) >= set(choices[active]['operations'])
                          and set(r['capabilities']) >= set(choices[active]['capabilities'])]
            result['decision']='KEEP_COOPERATIVE'
            if len(alternatives)==1:
                candidate=alternatives[0]
                result.update(decision='REBASE_REQUIRED',candidate=candidate,
                              requirements=sorted(choices[candidate]['requirements']),
                              handoff=choices[candidate]['handoff'])
        yield result


if __name__=='__main__':
    jar,tasks=map(Path,sys.argv[1:])
    before=sha(jar)
    result=list(plan(inventory(jar),json.loads(tasks.read_text())))
    if before!=sha(jar):
        raise ValueError('build changed')
    print(json.dumps(dict(artifactSha256=before,plans=result),indent=2))
