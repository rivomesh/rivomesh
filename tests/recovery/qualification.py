"""WS-93/94. Reconcile task bindings and independently re-count live checks by scope."""
import json
from pathlib import Path

BINDING = ('task', 'product', 'version', 'topology', 'activeRoute', 'captureRouteId')


def bindings(rows):
    result = {}
    for row in rows:
        key = row['task']
        values = tuple(row.get(field) for field in BINDING[1:])
        if (not isinstance(key, str) or not key.strip() or key in result or
                any(not isinstance(v, str) or not v.strip() for v in values[:-1])):
            raise ValueError('invalid or duplicate checkpoint binding')
        result[key] = values
    return result


def dependency_audit(manifest, native, inventory):
    """Match an independently supplied sanitized checkpoint export, including an explicit empty estate."""
    issues = []
    if not native['inventoryComplete']:
        issues.append('TASK_INVENTORY_INCOMPLETE')
    if inventory is None:
        issues.append('CHECKPOINT_EXPORT_REQUIRED')
    else:
        export = json.loads(Path(inventory).read_text())
        if (export.get('artifactSha256') != native['artifactSha256'] or
                export.get('complete') is not True or type(export.get('count')) is not int or
                export['count'] != len(export['tasks'])):
            raise ValueError('incomplete checkpoint export or different artifact')
        if bindings(export['tasks']) != bindings(manifest['tasks']):
            issues.append('CHECKPOINT_BINDINGS_DIFFER')
    if native['unresolvedDependencies']:
        issues.append('COOPERATIVE_DEPENDENCIES_REMAIN')
    if not native['nativeCoverageComplete']:
        issues.append('NATIVE_SCOPE_PENDING')
    if native['blockers']:
        issues.append('SCOPE_OR_TASK_BLOCKED')
    return dict(complete=not issues, tasks=len(manifest['tasks']),
                dependencies=native['unresolvedDependencies'], blockers=issues)


def route_audit(rows):
    """Never combine partial evidence from different versions, topologies or roles."""
    gaps = []
    scopes = 0
    seen = set()
    for row in rows:
        key = '/'.join(row[k] for k in ('product','role','routeId'))
        if key in seen or not row['required']:
            raise ValueError('duplicate path or missing check contract')
        seen.add(key)
        if not row['scopes']:
            gaps.append(dict(path=key, missing=['LIVE_REPORT', *row['required']]))
        identities = set()
        for scope in row['scopes']:
            identity = scope['version'], scope['topology']
            if identity in identities:
                raise ValueError('duplicate topology')
            identities.add(identity)
            scopes += 1
            required = set(row['required'])
            if scope['failoverSupported']:
                required.add('FAILOVER')
            missing = required.difference(scope['passed'])
            if set(scope['missing']) != missing:
                raise ValueError('inconsistent scope evidence')
            if missing:
                gaps.append(dict(path=key, version=identity[0], topology=identity[1], missing=sorted(missing)))
        if row['liveComplete'] != (bool(identities) and all(not s['missing'] for s in row['scopes'])):
            raise ValueError('inconsistent route verdict')
    return dict(complete=bool(seen) and not gaps, routes=len(seen), scopes=scopes,
                incompleteRoutes=len({g['path'] for g in gaps}), gaps=gaps)
