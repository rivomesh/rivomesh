"""Reconcile versioned native support decisions with installed paths and sanitized task bindings."""
import hashlib
import json
from pathlib import Path
import sys

from feasibility import NATIVE, COOP
from release import audit, inventory, sha


def check_decisions(manifest, digest, matrix):
    """Require all reviewed versions, including unqualified or missing topologies."""
    from version_scope import VERSIONS
    expected = {(product, version) for product, versions in VERSIONS.items()
                for version in versions.split('|')}
    rows = manifest['scopes']
    if {(row['product'], row['version']) for row in rows} != expected:
        raise ValueError('version inventory differs from reviewed releases')
    sources = {(row['product'], scope['version'], scope['topology'], row['routeId']): scope['sha256']
               for row in matrix if row['role']=='SOURCE' for scope in row['scopes']}
    verified = {}
    required = set()
    actual = set()
    for row in rows:
        key = tuple(row[k] for k in ('product','version','topology'))
        actual.add(key)
        path = Path(row['basis'])
        if path not in verified:
            raw = path.read_bytes()
            ledger = json.loads(raw)
            if ledger.get('artifactSha256') != digest:
                raise ValueError('decision ledger from another build')
            records = {}
            for entry in ledger['decisions']:
                scope = tuple(entry[k] for k in ('product','version','topology'))
                if scope in records:
                    raise ValueError('duplicate ledger decision')
                records[scope] = entry
                required.add(scope)
            verified[path] = hashlib.sha256(raw).hexdigest(), records
        checksum, records = verified[path]
        record = records.get(key)
        if not record or checksum != row['sha256'] or any(
                record.get(k) != row.get(k) for k in ('decision','routeId','operations','capabilities')):
            raise ValueError('scope differs from reviewed decision')
        evidence = sources.get((*key, row.get('routeId')))
        if record.get('reportSha256') != evidence:
            raise ValueError('different live report for decision')
    if actual != required:
        raise ValueError('incomplete ledger topology inventory')


def reconcile(routes, manifest, digest, matrix):
    tested = {(r["product"], s["version"], s["topology"], r["routeId"])
              for r in matrix if r["role"] == "SOURCE" for s in r["scopes"] if not s["missing"]}
    if manifest.get('artifactSha256') != digest:
        raise ValueError('scope inventory from another build')
    incremental = {(p, key): r for (p, role, key), r in routes.items()
                   if role == 'SOURCE' and 'INCREMENTAL' in r['capabilities']}
    products = {p for p, _ in incremental}
    native_scopes = {(product, version, topology) for product, version, topology, key in tested
                     if incremental.get((product, key), {}).get('mechanism') in NATIVE}
    remaining = products.copy()
    qualified = set()
    feasible = set()
    unresolved = set()
    excluded = set()
    if not remaining:
        raise ValueError('no incremental products')
    scopes = {}
    blocked = []
    eligible = covered = 0
    live = set()
    for item in manifest['scopes']:
        scope = tuple(item[k] for k in ('product', 'version', 'topology'))
        product = scope[0]
        if (not all(isinstance(x, str) and x.strip() for x in scope) or scope in scopes
                or product not in products):
            raise ValueError('invalid or duplicate scope')
        remaining.discard(product)
        key = '/'.join(scope)
        decision = item['decision']
        scopes[scope] = item
        if decision == 'UNKNOWN':
            unresolved.add(scope)
            blocked.append(key + '/FEASIBILITY')
            continue
        path = Path(item['basis'])
        if not path.is_file() or sha(path) != item['sha256']:
            raise ValueError('missing or changed decision basis')
        if decision == 'UNAVAILABLE':
            excluded.add(scope)
            if scope in native_scopes:
                blocked.append(key + '/CONFLICTING_LIVE_EVIDENCE')
            continue
        if decision != 'FEASIBLE':
            raise ValueError('invalid decision')
        eligible += 1
        feasible.add(scope)
        candidate = incremental.get((product, item['routeId']))
        if not item['operations'] or 'INCREMENTAL' not in item['capabilities']:
            raise ValueError('invalid native requirements')
        if ((*scope, item['routeId']) in tested and candidate and candidate['mechanism'] in NATIVE
                and set(candidate['operations']) >= set(item['operations'])
                and set(candidate['capabilities']) >= set(item['capabilities'])):
            live.add(scope)
            if candidate['verification'] == 'VERIFIED':
                qualified.add(scope)
                covered += 1
            else:
                blocked.append(key + '/DECLARATION')
        else:
            blocked.append(key + '/NATIVE_COVERAGE')
    blocked.extend('/'.join(scope) + '/MISSING_LIVE_SCOPE'
                   for scope in native_scopes.difference(scopes))
    blocked.extend(p + '/NO_SCOPE' for p in sorted(remaining))
    # A product needs all applicable versions and topologies. Never round a
    # partially reviewed denominator up to a release decision.
    summaries = []
    for product in sorted(products):
        def count(items):
            return sum(key[0] == product for key in items)
        total = count(feasible)
        unknown = count(unresolved)
        complete = count(qualified)
        conflict = count(excluded & native_scopes) or count(native_scopes.difference(scopes))
        state = ('REVIEW_REQUIRED' if unknown or conflict or product in remaining else
                 'UNAVAILABLE' if not total else
                 'VERIFIED' if complete == total else 'INCOMPLETE')
        summaries.append(dict(product=product, feasible=total, unknown=unknown, excluded=count(excluded),
                              live=count(live), verified=complete, state=state))
    complete_coverage = bool(eligible) and all(row['state'] in ('UNAVAILABLE','VERIFIED') for row in summaries)
    if not eligible:
        blocked.append('NO_FEASIBLE_NATIVE_SCOPE')
    migrations = []
    tasks = set()
    dependencies = 0
    if manifest.get('completeTaskInventory') is not True:
        blocked.append('TASK_INVENTORY_INCOMPLETE')
    for row in manifest['tasks']:
        name = row['task']
        if not name or name in tasks:
            raise ValueError('invalid task identity')
        tasks.add(name)
        scope = tuple(row[k] for k in ('product', 'version', 'topology'))
        active = row.get('activeRoute')
        route = incremental.get((scope[0], active))
        if (scope not in scopes or not route or row.get('captureRouteId') not in (None, '', active)):
            blocked.append(name + '/INSPECT_CHECKPOINT')
        elif route['mechanism'] in NATIVE and scopes[scope]['decision'] == 'UNAVAILABLE':
            blocked.append(name + '/CONFLICTING_ACTIVE_ROUTE')
        elif route['mechanism'] not in NATIVE | COOP:
            blocked.append(name + '/UNKNOWN_MECHANISM')
        elif scopes[scope]['decision'] == 'FEASIBLE' and route['mechanism'] in NATIVE:
            if active != scopes[scope]['routeId']:
                blocked.append(name + '/ROUTE_MISMATCH')
        elif route['mechanism'] in COOP and scopes[scope]['decision'] != 'UNAVAILABLE':
            dependencies += 1
            blocked.append(name + '/COOPERATIVE_DEPENDENCY')
            decision = scopes[scope]
            replacement = decision.get('routeId')
            candidate = incremental.get((scope[0], replacement))
            proposal = dict(task=name, activeRoute=active, action='HOLD', preserveCheckpoint=True)
            migrations.append(proposal)
            if (decision['decision'] != 'FEASIBLE' or not candidate
                    or (*scope, replacement) not in tested
                    or candidate['verification'] != 'VERIFIED' or candidate['mechanism'] not in NATIVE
                    or '/'.join(scope) + '/NATIVE_COVERAGE' in blocked):
                proposal['reason']='NO_VERIFIED_REPLACEMENT'
            elif (not set(candidate['operations']) >= set(route['operations'])
                    or not set(candidate['capabilities']) >= set(route['capabilities'])
                    or 'SNAPSHOT_AND_INCREMENTAL' not in candidate['capabilities']):
                proposal['reason']='LOSS_OF_SEMANTICS'
            elif (manifest.get('completeTaskInventory') is not True or row.get('snapshotOnly')
                    or row.get('newJournalEmpty') is not True or row.get('newTargetEmpty') is not True
                    or not set(candidate['requirements']) <= set(row.get('confirmedRequirements',[]))):
                proposal['reason']='MISSING_PREREQUISITES'
            else:
                proposal.update(action='REBASE_NEW_TASK', sourcePatch={'captureRouteId':replacement},
                                handoff=candidate['handoff'], rollback='RESUME_ORIGINAL_BEFORE_CUTOVER')
    return dict(artifactSha256=digest, feasibleScopes=eligible, coveredScopes=covered,
                unknownScopes=len(unresolved), excludedScopes=len(excluded), products=summaries,
                verifiedProducts=[row['product'] for row in summaries if row['state']=='VERIFIED'],
                nativeCoverageComplete=complete_coverage,
                liveCompleteScopes=len(live), liveCompleteProducts=sorted({scope[0] for scope in live}),
                inventoryComplete=manifest.get('completeTaskInventory') is True,
                unresolvedDependencies=dependencies, migrations=migrations, blockers=sorted(blocked))


if __name__ == '__main__':
    jar, manifest, index = map(Path, sys.argv[1:])
    digest = sha(jar)
    routes = inventory(jar)
    data = json.loads(manifest.read_text())
    matrix = audit(routes,digest,index)
    check_decisions(data,digest,matrix)
    result = reconcile(routes,data,digest,matrix)
    if sha(jar) != digest:
        raise ValueError('artifact changed')
    print(json.dumps(result, indent=2))
    raise SystemExit(int(bool(result['blockers'])))
