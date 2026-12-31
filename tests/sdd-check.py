#!/usr/bin/env python3
"""Check SDD IDs, bilingual task/acceptance traces, dependency graph and completion evidence."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
package = ROOT / 'docs/sdd/001-control-recovery-compatibility'
data = json.loads((package / 'requirements.json').read_text())
requirements = data['requirements']
states = ('DONE', 'PARTIAL', 'NEW')
ids = {item['id'] for item in requirements}
assert len(ids) == len(requirements), 'Duplicate requirement ID'
assert all(item['status'] in states for item in requirements)
counts = Counter(item['status'] for item in requirements)
completed = {item['id']: item for item in requirements if item['status'] == 'DONE'}
progress = json.loads((package / 'progress-reports.json').read_text())
assert progress['currentSdd'] == {state: counts[state] for state in states}, 'Progress totals differ from the requirements'
baseline = json.loads((ROOT / 'docs/verification/baseline.json').read_text())
archived = {item['id']: item['verification'] for item in baseline['acceptedRequirements']}
assert len(archived) == len(baseline['acceptedRequirements']), 'Duplicate accepted evidence'
assert archived.keys() == completed.keys(), 'Accepted evidence and completed requirements differ'
visiting, visited = set(), set()
index = {item['id']: item for item in requirements}


def visit(identity):
    assert identity in ids, 'Unknown dependency: ' + identity
    assert identity not in visiting, 'Dependency cycle: ' + identity
    if identity in visited:
        return
    visiting.add(identity)
    for dependency in index[identity]['dependsOn']:
        visit(dependency)
    visiting.remove(identity)
    visited.add(identity)


for identity in ids:
    visit(identity)
for suffix in ('', '.en'):
    locale = 'en' if suffix else 'zh-CN'
    tasks = (package / ('tasks' + suffix + '.md')).read_text()
    acceptance = (package / ('acceptance' + suffix + '.md')).read_text()
    specification = (package / ('spec' + suffix + '.md')).read_text()
    assert 'v' + data['version'] in specification, 'Specification version differs'
    assert Counter(re.findall(r'^- \[[ x]\] T-([A-Z]{2}-\d{2}) ', tasks, re.M)) == Counter(ids)
    rows = {}
    for line in acceptance.splitlines():
        if line.startswith('| AC-'):
            _, key, requirement, criteria, verdict, end = line.split('|')
            identity = requirement.strip()
            assert key.strip() == 'AC-' + identity and identity not in rows, 'Invalid acceptance row ' + line
            assert identity in index and criteria.strip() == index[identity]['acceptance'][locale], (
                'Acceptance text differs: ' + identity + ' ' + locale)
            rows[identity] = verdict.strip()
    assert rows.keys() == ids, 'Acceptance IDs differ from the requirements'
    for item in requirements:
        identity = item['id']
        expected = 'x' if item['status'] == 'DONE' else ' '
        assert '- [' + expected + '] T-' + identity + ' ' in tasks, 'Task status differs: ' + identity
        assert '| ' + identity + ' | ' + item['priority'] + ' / ' + item['status'] + ' |' in specification
        if item['status'] == 'DONE':
            assert re.search(r'PASS|DONE|Accepted|已验收|通过', rows[identity], re.I), 'Missing accepted verdict: ' + identity
for item in requirements:
    identity = item['id']
    assert re.fullmatch(r'[A-Z]{2}-\d{2}', identity), 'Invalid requirement ID: ' + identity
    assert re.fullmatch(r'P[0-9]', item['priority']), 'Invalid priority: ' + identity
    for field in ('title', 'gap', 'acceptance'):
        for locale in ('zh-CN', 'en'):
            assert item[field][locale].strip(), 'Missing ' + locale + ' ' + field + ': ' + identity
    for evidence in item['evidence']:
        assert (ROOT / evidence).exists(), 'Missing evidence: ' + evidence
    if item['status'] == 'DONE':
        evidence = item['verification']
        assert evidence == archived[identity], 'Completed evidence differs from archive: ' + identity
        assert re.fullmatch(r'[a-f0-9]{64}', evidence['artifactSha256']), 'Invalid artifact hash: ' + identity
        archive = ROOT / evidence['archive']
        assert archive.is_file() and evidence['artifactSha256'] in archive.read_text(), 'Unlinked completion evidence'
        criteria = json.dumps(item['acceptance'], sort_keys=True, ensure_ascii=False, separators=(',', ':'))
        assert sha256(criteria.encode()).hexdigest() == evidence['criteriaSha256'], 'Accepted criteria changed: ' + identity
extension_requirements = {
    item['id']
    for path in (ROOT / 'docs/sdd').glob('*/requirements.json')
    for item in json.loads(path.read_text())['requirements']
}


def verify_extension(package_name):
    extension = ROOT / 'docs/sdd' / package_name
    spec = json.loads((extension / 'requirements.json').read_text())
    items = {row['id']: row for row in spec['requirements']}
    assert len(items) == len(spec['requirements']), 'Duplicate requirement in ' + package_name
    for key, item in items.items():
        assert all(reference in extension_requirements and reference not in items
                   for reference in item.get('related', [])), 'Invalid cross-spec reference: ' + key
    for suffix, locale in (('', 'zh-CN'), ('.en', 'en')):
        accepted = (extension / ('acceptance' + suffix + '.md')).read_text()
        tasks = (extension / ('tasks' + suffix + '.md')).read_text()
        summary = (extension / ('spec' + suffix + '.md')).read_text()
        for key, item in items.items():
            status = item['status']
            assert status in states and set(item['dependsOn']) <= items.keys()
            marker = 'x' if status == 'DONE' else ' '
            assert f'- [{marker}] T-{key} ' in tasks
            assert item['acceptance'][locale] in summary
            assert f"| AC-{key} | {item['acceptance'][locale]} | {status} |" in accepted
            if status == 'DONE':
                evidence = item['verification']
                assert (ROOT / evidence).is_file(), 'Missing completion evidence in ' + package_name
                assert all(items[parent]['status'] == 'DONE' for parent in item['dependsOn'])
    print('SDD_TRACKED', spec['specId'], 'v' + spec['version'], dict(Counter(item['status'] for item in items.values())))


def fidelity_scope(package):
    """Pin RM-SDD-022 inputs while allowing progress and evidence updates."""
    scope = json.loads((package / 'requirements.json').read_text())
    for item in scope['requirements']:
        item.pop('status')
        item.pop('verification', None)
    scope['inventory'] = json.loads((package / 'baseline.json').read_text())
    for suffix in ('', '.en'):
        spec = (package / ('spec' + suffix + '.md')).read_text()
        scope['spec' + suffix] = re.sub(r' / (NEW|PARTIAL|DONE) \|', ' |', spec)
        acceptance = (package / ('acceptance' + suffix + '.md')).read_text()
        scope['acceptance' + suffix] = re.sub(
            r' \| (NEW|PARTIAL|DONE) \| [^|]* \|$', ' |', acceptance, flags=re.M)
        tasks = (package / ('tasks' + suffix + '.md')).read_text()
        tasks = re.sub(r'^- \[[ x]\] T-FD-', '- T-FD-', tasks, flags=re.M)
        scope['tasks' + suffix] = re.sub(r' · (NEW|PARTIAL|DONE)$', '', tasks, flags=re.M)
        plan = (package / ('plan' + suffix + '.md')).read_text()
        scope['ownership' + suffix] = plan.rsplit('\n## ', 1)[1]
    encoded = json.dumps(scope, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    return sha256(encoded.encode()).hexdigest()


verify_extension('002-first-release-connectors')
verify_extension('003-ratis-control')
verify_extension('004-task-operations-and-routing')
verify_extension('005-connection-workspace')
verify_extension('006-connector-architecture-and-console')
verify_extension('007-data-workspace-and-message-sources')
verify_extension('008-connection-first-console')
verify_extension('009-native-sql-workspace')
verify_extension('010-connection-guided-wizard')
verify_extension('011-oracle-gauss-profiles')
verify_extension('012-task-node-diagnostics')
verify_extension('013-data-workspace-governance')
verify_extension('014-sync-performance')
verify_extension('015-managed-connection-files')
verify_extension('016-downstream-message-consumption')
verify_extension('017-realtime')
verify_extension('018-multi-tenancy')
verify_extension('020-ratis-tenants')
verify_extension('021-interactive-workspace')
verify_extension('022-connector-fidelity')
verify_extension('023-code-governance')
verify_extension('024-code-reduction')
reduction = ROOT / 'docs/sdd/024-code-reduction'
scope = json.loads((reduction / 'requirements.json').read_text())['requirements']
for number, item in enumerate(scope, 1):
    key = item['id']
    assert key == f'CR-{number:02}' and all(dep < key for dep in item['dependsOn']), key
    status = item.pop('status')
    for suffix, locale in (('', 'zh-CN'), ('.en', 'en')):
        tasks = (reduction / ('tasks' + suffix + '.md')).read_text().splitlines()
        rows = [line for line in tasks if f'] T-{key} ' in line]
        assert len(rows) == 1 and item['title'][locale] in rows[0] and rows[0].endswith(' · ' + status), key
    if status == 'DONE':
        evidence = (ROOT / item.pop('verification')).resolve()
        assert reduction in evidence.parents and f'## {key} ' in evidence.read_text(), key
# Pin IDs, prerequisites, acceptance text, baseline digests and all candidate owners together.
frozen = [scope, json.loads((reduction / 'baseline.json').read_text())]
assert sha256(json.dumps(frozen, sort_keys=True).encode()).hexdigest() == (
    'f1f3c27be6365b6a05bb8d82fc63f3a0d8f68b45aa619c18262da2df9809c7e0'), 'RM-SDD-024 scope or baseline changed'
verify_extension('025-connector-consolidation')
consolidation = ROOT / 'docs/sdd/025-connector-consolidation/requirements.json'
assigned = Counter(group for task in json.loads(consolidation.read_text())['requirements'] for group in task['groups'])
assert assigned == Counter('C12 C13 C20 C21 C22 C24 C26 C27 C36 C37 C38 C39 C41 C42 C44 C45 C46 C47 C49 C50 C51 C53 C56 C58 C60'.split()), (
    'RM-SDD-025 must assign the agreed 25 groups exactly once')


def verify_frozen_tasks(package_name, expected_hash):
    verify_extension(package_name)
    package_dir = ROOT / 'docs/sdd' / package_name
    spec = json.loads((package_dir / 'requirements.json').read_text())
    for item in spec['requirements']:
        if item.pop('status') == 'DONE':
            evidence = (ROOT / item.pop('verification')).resolve()
            assert package_dir in evidence.parents and f"## {item['id']} " in evidence.read_text(), item['id']
    # 026 froze the task list only. Include the ownership map for scopes with product coverage.
    frozen = spec if 'coverage' in spec else spec['requirements']
    assert sha256(json.dumps(frozen, sort_keys=True).encode()).hexdigest() == expected_hash, (
        spec['specId'] + ' requirements, dependencies, coverage or acceptance criteria changed')
    return spec


verify_frozen_tasks('026-dataset-routing', '3adddfb4bbadad33167a1d78114ab9cbb3b862d683b129048c0d0b44e38e4c0a')
production = verify_frozen_tasks('027-production-fidelity', 'ffb37d69ae91c3071dbd54267e34c1dc7925d66ffd739f62f4597ee23827de0b')
from fidelity.production.check import baseline, owners
owners(production, baseline())
fidelity = ROOT / 'docs/sdd/022-connector-fidelity'
assert fidelity_scope(fidelity) == (fidelity / 'scope.sha256').read_text().strip(), \
    'RM-SDD-022 frozen scope changed. Review the scope diff separately from implementation.'
from recovery.delivery_status import check as check_workspace_delivery
check_workspace_delivery(ROOT / 'docs/sdd/021-interactive-workspace')
manuals = sorted((ROOT / 'docs').rglob('*.md')) + [
    ROOT / 'README.md', ROOT / 'CONTRIBUTING.md', ROOT / 'tests/README.md',
]
for path in manuals:
    for target in re.findall(r'\[[^\]]*\]\(([^)]+)\)', path.read_text()):
        if '://' not in target and not target.startswith('#'):
            assert (path.parent / target.split('#')[0]).exists(), str(path.relative_to(ROOT)) + ': broken link ' + target

legacy_task_version = re.compile(r'(?<![A-Za-z0-9_])V[23](?![A-Za-z0-9_])')
public_copy = [ROOT / 'README.md']
for locale in ('en', 'zh-CN'):
    public_copy.extend((ROOT / 'docs' / locale).glob('*.md'))
console = ROOT / 'runtime/src/main/resources/console'
public_copy.extend(console.glob('*.html'))
public_copy.extend(console.glob('*.js'))
for path in public_copy:
    assert not legacy_task_version.search(path.read_text()), (
        'Obsolete task format wording in ' + str(path.relative_to(ROOT)))

catalog = (ROOT / 'runtime/src/main/java/io/github/rivomesh/platform/AdapterCatalog.java').read_text()
sources = set(re.findall(r'add\(rows,"([A-Z0-9_]+)",Role\.SOURCE\b', catalog))
sinks = set(re.findall(r'add\(rows,"([A-Z0-9_]+)",Role\.SINK\b', catalog))
sinks.update(re.findall(r'addVerifiedBroker\(rows,"([A-Z0-9_]+)"', catalog))
message_catalog_path = 'META-INF/rivomesh/message-connector-v1.json'
message_catalog_paths = sorted((ROOT / 'connectors/products').glob('*/*/compatibility/' + message_catalog_path))
message_catalog = [entry for path in message_catalog_paths for entry in json.loads(path.read_text())]
sources.update(profile['id'] for profile in message_catalog if profile['providerCatalog'] and profile.get('source'))
sinks.update(profile['id'] for profile in message_catalog if profile['providerCatalog'])
for path in (ROOT / 'connectors/products').glob('*/*/compatibility/META-INF/rivomesh/broker-capabilities-v1.json'):
    for profile in json.loads(path.read_text()):
        (sources if profile['role'] == 'SOURCE' else sinks).add(profile['product'])
sinks.discard('GAUSS_POSTGRESQL')
sinks.update(('GAUSS', 'GBASE_8A', 'GBASE_8S'))
products = sources | sinks
profiles = ('5.7.44', '8.0.46', '8.2.0', '8.4.13', '17.12', '23.26.4.0.0',
            'Temurin 21', 'X-Request-ID', 'expectedRevision',
            '/api/capabilities', '/api/session/logout', '/api/tasks/{id}/capture-recovery',
            '/api/tasks/{id}/recovery-plans', '/api/tasks/{id}/gap-verifications',
            '/api/tasks/{id}/corrections', '/api/tasks/{id}/validations')
for locale in ('en', 'zh-CN'):
    manual = (ROOT / 'docs' / locale / 'compatibility.md').read_text()
    for token in sorted(products) + list(profiles):
        assert token in manual, 'Missing compatibility profile or route: ' + locale + ' ' + token
    source_start, source_end, sink_start, sink_end = (
        ('## Sources and coordinates', '## Targets and consistency',
         '### Target evidence on Temurin 21', '### Domestic transactional recovery by mode')
        if locale == 'en' else
        ('## 源版本和坐标', '## 目标产品和一致性',
         '### Temurin 21 目标产品实测档案', '### 国产事务库按模式恢复'))
    source_matrix = manual.split(source_start, 1)[1].split(source_end, 1)[0]
    sink_matrix = manual.split(sink_start, 1)[1].split(sink_end, 1)[0]
    for product in sorted(sources):
        assert re.search(r'^\| `' + product + r'`', source_matrix, re.M), 'Missing source table row: ' + locale + ' ' + product
    for product in sorted(sinks):
        assert re.search(r'^\| `' + product + r'`', sink_matrix, re.M), 'Missing sink table row: ' + locale + ' ' + product
print('SDD_ACCEPTED', data['specId'], 'v' + data['version'], len(ids), 'requirements;', dict(counts))
print('DOCS_CHECKED', len(manuals), 'Markdown files and', len(products), 'connector IDs in both languages')
