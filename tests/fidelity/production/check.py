"""RM-SDD-027. Profile and planner checks against packaged services, without test providers."""
import argparse
import hashlib
import json
import os
import subprocess
import tempfile
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
SDD = ROOT / 'docs/sdd'
HTTP = 'RIVOMESH_HTTP_RECEIPT'
MODES = {'snapshot', 'changes', 'combined'}


def read(path):
    return json.loads(path.read_text(encoding='utf-8'))


def unique(items, label):
    duplicates = [key for key, count in Counter(items).items() if count > 1]
    if duplicates:
        raise ValueError(f'duplicate {label}: {duplicates}')


def same(actual, expected, label):
    if set(actual) != set(expected):
        raise ValueError(f'{label}: missing {set(expected)-set(actual)}, extra {set(actual)-set(expected)}')


def baseline():
    roles = {('H2_DATABASE', 'JOURNAL'): [], (HTTP, 'SINK'): []}
    for pair in read(SDD / '022-connector-fidelity/baseline.json')['pairs']:
        for side in ('source', 'sink'):
            key = (pair[side], side.upper())
            if key in roles:
                raise ValueError(f'duplicate baseline role: {key}')
            roles[key] = pair[side + 'Routes']
    return roles


def owners(spec, roles):
    ids = [item['id'] for item in spec['requirements']]
    coverage = spec['coverage']
    products = [product for group in coverage.values() for product in group]
    unique(products, 'acceptance owner')
    same(products, {product for product, _ in roles}, 'product coverage')
    for owner, group in coverage.items():
        if owner not in ids or not group:
            raise ValueError(f'invalid owner: {owner}')
    return {product: owner for owner, group in coverage.items() for product in group}


def check_roles(rows, expected):
    unique(((row['id'], row['role']) for row in rows), 'role')
    actual = {(row['id'], row['role']): row['profiles'] for row in rows}
    same(actual, expected, 'roles')
    for key, profiles in actual.items():
        unique((p['routeId'] for p in profiles), f'{key} route')
        frozen = {p['route']: p for p in expected[key]}
        same([p['routeId'] for p in profiles], frozen, f'{key} routes')
        for profile in profiles:
            route = profile['routeId']
            for old, new in [('modes','capabilities'), ('operations','operations'),
                             ('requires','requirements'), ('mechanism','mechanism'), ('handoff','handoff')]:
                original, loaded = frozen[route][old], profile.get(new)
                if isinstance(original, list):
                    original, loaded = sorted(original), sorted(loaded)
                if original != loaded:
                    raise ValueError(f'{key} {route} {old}: {original} != {loaded}')
    return actual


def check_matrix(matrix, roles):
    sources = {p: v for (p, role), v in roles.items() if role == 'SOURCE'}
    sinks = {p: v for (p, role), v in roles.items() if role == 'SINK'}
    same(matrix, {s + '/' + t for s in sources for t in sinks}, 'pairs')
    counts = Counter()
    for key, modes in matrix.items():
        same(modes, MODES, key)
        if not all(isinstance(v, str) and v for v in modes.values()):
            raise ValueError(f'{key}: missing decision')
        src, dst = key.split('/')
        if not sinks[dst]:
            scope = 'UNPROFILED_TARGET'
        elif all('STREAM_CONSUME' in p['capabilities'] for p in sources[src]):
            scope = 'STREAM_SOURCE'
        elif all('STREAM_PUBLISH' in p['capabilities'] or p['capabilities'] == ['TARGET_APPLY']
                 for p in sinks[dst]):
            scope = 'PROVIDER_TARGET'
        else:
            scope = 'ROW_NECESSARY_CONDITIONS'
        counts[scope] += 1
        matrix[key] = {'scope': scope, 'modes': modes}
    return counts


def check_plans(report):
    plans = report['syntheticPlans']
    same(plans, {'MYSQL','POSTGRESQL','GAUSSDB'}, 'synthetic plans')
    if not report['providers']:
        raise ValueError('no FidelityProvider registered')
    for product, plan in plans.items():
        if plan['pinned'] == 'ACCEPTED':
            raise ValueError(f'{product}: placeholder reference accepted')
        if plan['pinned'] != 'FIDELITY_INSPECTION_REQUIRED':
            raise ValueError(f'{product}: unexpected pinned failure')
        if not plan['defaultColumn']['type'] or not plan['index'][0]['action'] or not plan['fidelity']['policy']:
            raise ValueError(f'{product}: incomplete planning evidence')
        if product != 'GAUSSDB' and not plan['explicitProfileColumn']['type']:
            raise ValueError(f'{product}: missing explicit profile')
        draft = plan['newTask']
        if draft['origin'] != 'CREATE' or draft['pinned'] or draft['targets']['out']['policy'] != 'STRICT_NATIVE':
            raise ValueError(f'{product}: new task did not request native fidelity')
        if draft['admitted'] is not False:
            raise ValueError(f'{product}: synthetic catalog passed without a live source')
        if set(plan['rowOperations']) != {'INSERT','UPDATE','DELETE'}:
            raise ValueError(f'{product}: unexpected row operations')
        if plan['guardedOperations'] != (['TRUNCATE'] if product == 'POSTGRESQL' else []):
            raise ValueError(f'{product}: guarded operations changed')
        if not isinstance(plan['fullOpTransfer'], bool):
            raise ValueError(f'{product}: missing operation decision')


def digest(path):
    value = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            value.update(block)
    return value.hexdigest()


def extension(directory, artifact):
    files = list((ROOT / 'connectors/products' / directory / 'target').glob(artifact + '-[0-9]*.jar'))
    if len(files) != 1:
        raise ValueError(f'specify one {artifact} artifact, found {files}')
    return files[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('app','csv','http'):
        parser.add_argument('--' + name, type=Path)
    parser.add_argument('--output', type=Path, default=ROOT / 'target/production-fidelity/report.json')
    args = parser.parse_args()
    app = args.app or Path(subprocess.check_output(['python3', ROOT / 'build/runtime_artifact.py'], text=True).strip())
    csv = args.csv or extension('lakehouse/csv', 'rivomesh-csv-file-provider')
    http = args.http or extension('messaging/http-receipt', 'rivomesh-http-receipt-provider')
    roles = baseline()
    spec = read(SDD / '027-production-fidelity/requirements.json')
    artifacts = [app, csv, http]
    hashes = {file.name: digest(file) for file in artifacts}
    result = {'evidence': 'STATIC_AND_SYNTHETIC_ONLY', 'sha256': hashes, 'owners': owners(spec, roles)}
    with tempfile.TemporaryDirectory() as classes:
        subprocess.run(['javac', '-proc:none', '-cp', app, '-d', classes, HERE / 'ProductionProbe.java'], check=True)
        for name, jars in [('bundled', [app]), ('extended', artifacts)]:
            classpath = os.pathsep.join([classes, *map(str, jars)])
            data = json.loads(subprocess.check_output(['java', '-cp', classpath, 'io.github.rivomesh.ProductionProbe']))
            expected = {k: v for k, v in roles.items() if name == 'extended' or k[0] not in ('CSV', HTTP)}
            loaded = check_roles(data['rows'], expected)
            check_plans(data)
            data['artifacts'] = [file.name for file in jars]
            data['counts'] = check_matrix(data['matrix'], loaded)
            result[name] = data
            print(name, len(loaded), 'roles,', sum(map(len, loaded.values())), 'routes,', len(data['matrix']), 'pairs')
    if hashes != {file.name: digest(file) for file in artifacts}:
        raise ValueError('assembly changed during probe')
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2, sort_keys=True) + '\n')


if __name__ == '__main__':
    main()
