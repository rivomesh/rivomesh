"""Validate the packaged SourceCapabilityInventory --json against its archived report index."""
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
archive = root / "docs/sdd/021-interactive-workspace"
index = json.loads((root / "runtime/src/main/resources/replication-evidence.json").read_text())
seen = set()
reports = []
for line in Path(sys.argv[1]).read_text().splitlines():
    row = json.loads(line)
    review = row['replicationReview']
    assert row['status'] == review['roleStatus']
    for route in row['replicationProfiles']:
        identity = row['id'], row['role'], route['routeId']
        assert identity not in seen, identity
        seen.add(identity)
        info = review['routes'][route['routeId']]
        assert (info['evidence'] == 'UNLINKED') == (not info['reports'])
        if route['verification'] == 'SIMULATED':
            assert review['displayStatus'] != 'VERIFIED'
        if 'QUIESCED_SNAPSHOT' in route['requirements']:
            assert route['handoff'] == 'QUIESCED'
        if identity == ('MARIADB','SOURCE','TRANSACTION_LOG'):
            assert route['handoff'] == 'TABLE_READ_LOCK'
        for report in info['reports']:
            assert identity == (report['product'],report['role'],report['routeId'])
            assert report['artifactSha256'] in (archive / report['report']).read_text()
            assert report['version'] and report['topology'] and report['operations']
            assert report not in reports
            reports.append(report)
assert seen and len(reports) == len(index) and all(r in reports for r in index)
print(f'PASS {len(seen)} distinct product/role routes and {len(reports)} historical reports')
