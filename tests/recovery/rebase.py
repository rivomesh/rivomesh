"""Build a separate local-journal task. Never reinterpret a cooperative offset as a native offset."""
from copy import deepcopy
from pathlib import Path
import re

from feasibility import COOP, NATIVE


def replacement(original, routes, task_id, directory, target, candidate):
    source = original['source']
    product = source['type']
    active = routes[product,'SOURCE',source['captureRouteId']]
    native = routes[product,'SOURCE',candidate]
    if (active['mechanism'] not in COOP or native['mechanism'] not in NATIVE
            or 'SNAPSHOT_AND_INCREMENTAL' not in native['capabilities']
            or not set(active['capabilities']) <= set(native['capabilities'])
            or not set(active['operations']) <= set(native['operations'])):
        raise ValueError('incompatible capture semantics')
    journal = original['journal']
    if not Path(directory).is_absolute() or not Path(journal['path']).is_absolute() or Path(directory).is_symlink():
        raise ValueError('absolute journal paths required')
    path = Path(directory).resolve()
    old = Path(journal['path']).resolve()
    if (journal['mode'] != 'LOCAL' or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,62}',task_id) or task_id == original['pipelineId']
            or path.exists() or old.is_relative_to(path) or path.is_relative_to(old)):
        raise ValueError('new task and independent empty journal required')
    prior, = original['targets']
    if (prior['product'] != 'POSTGRESQL' or target['product'] != prior['product'] or target['url'] != prior['url']
            or set(target['mappings']) != set(prior['mappings'])
            or target.get('syncMode','SNAPSHOT_AND_INCREMENTAL') != 'SNAPSHOT_AND_INCREMENTAL'):
        raise ValueError('target scope changed')
    before = {prior['metadataSchema'], *prior['mappings'].values()}
    after = [target['metadataSchema'], *target['mappings'].values()]
    if (len(set(after)) != len(after) or any(not re.fullmatch('[a-z][a-z0-9_]{0,62}',name)
            or name in {v.lower() for v in before} or name.startswith('pg_')
            or name in ('public','information_schema') for name in after)):
        raise ValueError('target namespaces overlap')
    result = deepcopy(original)
    result['pipelineId'] = task_id
    result['source']['captureRouteId'] = candidate
    result['journal']['path'] = str(path)
    result['targets'] = [deepcopy(target)]
    return result


def reviewed_patch(original, routes, manifest, native, checkpoint_export, task_id, directory, namespaces):
    """Return only changed fields, with no connection data or credentials."""
    from qualification import dependency_audit
    audit = dependency_audit(manifest, native, checkpoint_export)
    if set(audit['blockers']) - {'COOPERATIVE_DEPENDENCIES_REMAIN', 'SCOPE_OR_TASK_BLOCKED',
                                 'NATIVE_SCOPE_PENDING'}:
        raise ValueError('incomplete or mismatched checkpoint export')
    name = original['pipelineId']
    binding, = [row for row in manifest['tasks'] if row['task'] == name]
    proposal, = [row for row in native['migrations'] if row['task'] == name]
    if (proposal['action'] != 'REBASE_NEW_TASK' or binding['product'] != original['source']['type']
            or original['source'].get('captureRouteId') != binding['activeRoute']
            or any(row['task'] == task_id for row in manifest['tasks'])):
        raise ValueError('unqualified replacement or mismatched task')
    if set(namespaces) != {'metadataSchema','mappings'}:
        raise ValueError('only target namespaces may change')
    prior, = original['targets']
    candidate = proposal['sourcePatch']['captureRouteId']
    result = replacement(original,routes,task_id,directory,{**prior,**namespaces},candidate)
    return dict(originalTask=name, preserveCheckpoint=True, pipelineId=result['pipelineId'],
                journal={'path':result['journal']['path']}, source={'captureRouteId':candidate},
                target={'id':prior['id'],**namespaces}, rollback='RESUME_ORIGINAL_BEFORE_CUTOVER')


if __name__ == '__main__':
    import argparse
    import json
    from native_scope import check_decisions, reconcile
    from release import inventory, audit, sha

    parser = argparse.ArgumentParser(description='Print a reviewed migration patch without writing a task')
    for field in ('jar','index','manifest','checkpoint_export','original','namespaces','new_journal'):
        parser.add_argument(field,type=Path)
    parser.add_argument('new_task')
    args = parser.parse_args()
    digest = sha(args.jar)
    routes = inventory(args.jar)
    matrix = audit(routes,digest,args.index)
    manifest = json.loads(args.manifest.read_text())
    check_decisions(manifest,digest,matrix)
    native = reconcile(routes,manifest,digest,matrix)
    patch = reviewed_patch(json.loads(args.original.read_text()),routes,manifest,native,
                           args.checkpoint_export,args.new_task,args.new_journal,
                           json.loads(args.namespaces.read_text()))
    if sha(args.jar) != digest:
        raise ValueError('artifact changed')
    print(json.dumps(patch,indent=2))
