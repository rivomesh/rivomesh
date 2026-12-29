"""Validate packaged JDBC pipeline admission without connecting to business endpoints."""
import json
import os
from pathlib import Path
from controller import controller
import runpy
import subprocess
import sys
import tempfile

fixture = runpy.run_path(str(Path(__file__).parents[2] / 'relational-provider-v1.py'))
fixture['JDBC'].update({
    'H2_DATABASE': ('jdbc:h2:tcp://fixture:9092/test', 'test'),
    'SAP_HANA': ('jdbc:sap://fixture:30015', 'TENANT'),
    'OSCAR': ('jdbc:oscar://fixture:2003/OSRDB', 'OSRDB'),
})

def configurations():
    # Oracle uses separate root and PDB settings, outside the single-endpoint catalog.
    yield from fixture['configurations']()
    target = fixture['target']('ORACLE', 'RIVO_TARGET', 'jdbc:oracle:thin:@//fixture:1521/FREEPDB1')
    target.update(username='RIVO_TARGET', metadataSchema='RIVO_META')
    yield 'oracle-target', {
        'formatVersion': 1, 'nodeId': 'local', 'pipelineId': 'oracle-target',
        'databases': ['business'], 'targets': [target],
        'source': {'type': 'MYSQL', 'clusterId': 'fixture', 'host': 'fixture',
                   'username': 'reader', 'expectedVersion': '8.4', 'serverId': 12901},
    }


with tempfile.TemporaryDirectory() as folder:
    runner = Path(folder) / 'RelationalV1Evidence.java'
    runner.write_text(fixture['RUNNER'])
    subprocess.run(['javac', '-cp', sys.argv[1], '-d', folder, runner], check=True)
    cases = {}
    seen = set()
    products = set(fixture['JDBC']) | {'ORACLE'}
    expected = {item.lower().replace('_', '-') + '-' + side
                for item in products for side in ('source', 'target')}
    for name, task in configurations():
        product = task['source'].get('type') if name.endswith('-source') else task['targets'][0]['product']
        if name not in expected:
            continue
        assert name == product.lower().replace('_', '-') + '-' + name.split('-')[-1]
        seen.add(name)
        for mode in ('SNAPSHOT_ONLY', 'SNAPSHOT_AND_INCREMENTAL'):
            task['targets'][0]['syncMode'] = mode
            path = Path(folder) / f'{name}-{mode}.json'
            path.write_text(json.dumps(task))
            cases[path] = (name, mode, task['source']['type'], task['targets'][0]['product'])
    assert seen == expected, seen ^ expected
    result = subprocess.run(['java', '-cp', os.pathsep.join([sys.argv[1], folder]),
                             'io.github.rivomesh.RelationalV1Evidence', *cases],
                            stdout=subprocess.PIPE, text=True, check=True, timeout=90)
    evidence = json.loads(result.stdout)
    for path, (name, mode, source, target) in cases.items():
        actual = evidence[path.name]
        if (actual['source'], actual['target']) != (source, target) or not actual.get('targetDriver'):
            raise AssertionError((name, mode, 'Unexpected product or missing target driver'))
        print('PASS', name, mode)


def check_capabilities(rows):
    for product in sorted(products):
        for role in ('SOURCE', 'SINK'):
            matches = [row for row in rows if row['id'] == product and row['role'] == role]
            assert len(matches) == 1, (product, role, len(matches))
            row = matches[0]
            assert row['status'] != 'PLANNED' and row['noteZh'] and row['note'], (product, role)
            if product in ('OSCAR', 'SAP_HANA'):
                assert row['status'] == 'VERIFIED', role
                if role == 'SOURCE':
                    assert row['sqlWorkspace'] == row['connectionSetup'] == 'VERIFIED'
                if product == 'SAP_HANA':
                    assert '2.00.089.06 / HXE_SINGLE_TENANT / SNAPSHOT,INCREMENTAL' in row['nativeProfiles']
                else:
                    for version in ('7.0.8 ARM64', '8.0.251217 AMD64'):
                        assert version + ' / SINGLE / SNAPSHOT,INCREMENTAL' in row['nativeProfiles'], role
            if role == 'SOURCE' and product != 'ORACLE':
                assert row.get('changeProtocol') == 'TRANSACTIONAL_OUTBOX_V1', product
                assert '变更表' in row['noteZh'] and 'outbox' in row['note'].lower(), product
                if row.get('nativeProfiles'):
                    assert 'INCREMENTAL' in row['nativeProfiles'], product
        print('PASS catalog', product)


with controller(sys.argv[1]) as (request, _):
    check_capabilities(request('/api/capabilities'))
