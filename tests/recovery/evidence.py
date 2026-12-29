"""Combine ordered attempts for a single build. Never count skipped cases as retries."""
import csv
import json
from pathlib import Path
import sys

from qualify import ROUTES, digest, manifest
from native_coverage import validated, complete


def combine(jar, attempts):
    latest = {}
    history = []
    for path in attempts:
        report = json.loads(path.read_text())
        validated(report, jar)
        if report['formatVersion'] != 3:
            raise ValueError('version 3 required')
        seen = set()
        for case in report['cases']:
            key = case['script'], case['scope'], tuple(case['variant'])
            if key in seen:
                raise ValueError('duplicate case in run')
            seen.add(key)
            if case['result'] != 'SKIPPED':
                latest[key] = case
                history.append(dict(attempt=len(history)+1, run=digest(path), case=case))
    merged = dict(formatVersion=3, artifactSha256=digest(jar), releaseQualified=False,
                  cases=list(latest.values()), history=history)
    rows = validated(merged, jar)
    merged['coverage'] = rows
    merged['completeProbeSuite'] = complete(merged, rows)
    return merged


def matrix(folder, merged):
    if manifest(folder)!=json.loads((folder/'contracts.json').read_text()):
        raise ValueError('contract files changed')
    if (folder/'artifact.sha256').read_text().strip()!=merged['artifactSha256']:
        raise ValueError('contract artifact mismatch')
    journal = (folder/'journal.txt').read_text().splitlines()
    analytics = (folder/'analytics.txt').read_text().splitlines()
    outbox = (folder/'outbox.txt').read_text()
    products = {row[0] for row in ROUTES}
    results = []
    with (folder/'replication.csv').open(encoding='utf-8-sig') as stream:
        for row in csv.DictReader(stream):
            name = row['product']
            if name not in products or row['role']!='SOURCE':
                continue
            route = row['routeId']
            if journal.count('PASS normalized journal takeover '+name+'/'+route)!=1:
                raise ValueError('missing takeover '+name+'/'+route)
            extra = ''
            if route=='TRANSACTIONAL_OUTBOX':
                if 'PASS simulated outbox takeover snapshot insert update delete replay lag purge epoch' not in outbox:
                    raise ValueError('missing outbox')
                extra = 'shared H2 outbox'
            if name in {'CLICKHOUSE','HIVE','GBASE_8A','DORIS','STARROCKS'}:
                if 'PASS '+name+' simulated shard recovery, target rollback, replay and source replacement' not in analytics:
                    raise ValueError('missing analytical recovery '+name)
                extra = 'simulated shards'
            probe = merged['coverage'][name]
            results.append([name, route, 'SIMULATED', extra, probe['scope'], probe['probe'], probe['nextCheck']])
    if {row[0] for row in results}!=products:
        raise ValueError('incomplete inventory')
    return results


def compatibility(merged):
    # Only the shared contracts and the named non-licensed probes are in this scope.
    # complete() separately enforces the full suite including HXE and the Db2 SDK.
    required = {('capture_selection.py','admission'), ('log_boundaries.py','simulation'),
                ('psync_recovery.py','protocol'), ('oceanbase_cdc.py','vendor log replay')}
    for case in merged['cases']:
        if case['result']!='PASS':
            return False
        if not case['variant']:
            required.discard((case['script'],case['scope']))
    return not required and all(
        not row['scope'] or row['probe']=='PASS'
        for name,row in merged['coverage'].items() if name!='SAP_HANA'
    )


if __name__=='__main__':
    jar, folder, *attempts = map(Path, sys.argv[1:])
    merged = combine(jar, attempts)
    rows = matrix(folder, merged)
    merged['localCompatibility'] = compatibility(merged)
    print('Local compatibility:',merged['localCompatibility'])
    with (folder/'matrix.csv').open('w', newline='') as stream:
        writer = csv.writer(stream, lineterminator='\n')
        writer.writerow(['product','route','decodedJournalTakeover','additionalContract',
                         'separateProductProbe','probeResult','remainingVendorCheck'])
        writer.writerows(rows)
    (folder/'probes.json').write_text(json.dumps(merged, indent=2)+'\n')
    print('Shared contracts:',len(rows),'Complete probe suite:',merged['completeProbeSuite'])
    if not merged['completeProbeSuite']:
        sys.exit(1)
