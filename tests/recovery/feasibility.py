"""Classify installed incremental paths without inferring technical impossibility from missing providers."""
from collections import defaultdict
from pathlib import Path
import csv
import sys
from release import inventory, sha

NATIVE={'TRANSACTION_LOG','WAL_REPLICATION','LOGICAL_REPLICATION','CHANGE_STREAM','DATABASE_CDC'}
COOP={'TRANSACTIONAL_OUTBOX','APPEND_FEED'}


def classify(routes):
    products=defaultdict(list)
    for (product,role,_),profile in routes.items():
        sources=products[product]
        if role=='SOURCE':
            sources.append(profile)
    for product,sources in sorted(products.items()):
        changes=[r for r in sources if 'INCREMENTAL' in r['capabilities']]
        native=[r for r in changes if r['mechanism'] in NATIVE]
        cooperative=[r for r in changes if r['mechanism'] in COOP]
        if not sources:
            state='TARGET_ONLY'
        elif native:
            state='NATIVE_PATH'
        elif changes:
            state='NATIVE_UNRESOLVED'
        elif any('STREAM_CONSUME' in r['capabilities'] for r in sources):
            state='MESSAGE_CONSUMER'
        elif all(set(r['capabilities'])=={'SNAPSHOT'} for r in sources):
            state='SNAPSHOT_ONLY'
        else:
            state='REVIEW_REQUIRED'
        yield [product,state,'|'.join(sorted(r['routeId'] for r in native)),
               '|'.join(sorted(r['routeId'] for r in cooperative)),
               '|'.join(sorted(r['verification'] for r in native)),
               '|'.join(sorted({k for r in native for k in r['requirements']}))]


if __name__=='__main__':
    jar=Path(sys.argv[1])
    before=sha(jar)
    rows=list(classify(inventory(jar)))
    if sha(jar)!=before:
        raise ValueError('artifact changed')
    output=csv.writer(sys.stdout,lineterminator='\n')
    output.writerow(['product','installed','native','cooperative','nativeLevel','nativeRequirements','artifactSha256'])
    output.writerows([*row,before] for row in rows)
