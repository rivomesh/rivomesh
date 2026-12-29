"""Join the two isolated PostgreSQL source runs for one artifact and fixture."""
import hashlib
import json
from pathlib import Path
import sys

from release import sha

HARNESS = Path(__file__).resolve().parents[1] / 'postgres-source-run.py'
SCOPE = 'PostgreSQL 17.12 pgoutput single primary, local journal, PostgreSQL readback and MySQL TRUNCATE review'
CHECKS = (
    ('PostgreSQL 17 consistent snapshot maps two schemas, JSONB, numeric, bytea and keyless duplicates',
     'A pgoutput transaction spans mapped schemas and updates exactly one keyless occurrence',
     'Destination SQL failure retains the typed source transaction and replays after explicit resume',
     'SIGKILL and restart reuse the original slot and snapshot with continuing LSN',
     'The missing slot is refused and the last durable LSN remains available'),
    ('Preflight refuses to start a publication that silently omits TRUNCATE',
     'Rolled back insert is absent on both targets after the next published commit',
     'A published multi-table TRUNCATE retains the original LSN and both original receipts with no partial inserts',
     'The native TRUNCATE message retains both relation OIDs, CASCADE, RESTART IDENTITY and the original LSN binding',
     'Current publication distinguishes the renamed OID and removed relation while native evidence and target cuts remain unchanged',
     'Restoring the stopped LOCAL journal preserves the original TRUNCATE evidence, failure generation and target snapshots'),
)


def evidence(digest, runs):
    if len(runs) != 2:
        raise ValueError('both PostgreSQL runs required')
    for i, (run, checks) in enumerate(zip(runs, CHECKS)):
        if (run['artifactSha256'] != digest or run['status'] != 'PASS'
                or run.get('truncateReview', False) is not bool(i)
                or run['harnessSha256'] != sha(HARNESS)
                or run['sourceImage'] != 'postgres:17.12' or run['sourceVersion'].split()[0] != '17.12'
                or run['sourceImageId'] != runs[0]['sourceImageId'] or not run['sourceImageId']
                or run['failover'] is not False or run['cleanupExitCode'] != 0
                or (i == 1 and 'remaining' not in run)
                or ('remaining' in run and run['remaining'] != dict(containers=0, volumes=0, networks=0))
                or not set(checks).issubset(run['checks'])):
            raise ValueError('incomplete PostgreSQL recovery run')
    return dict(script='pg_live.py', task='WS-90', scope=SCOPE, variant=[], result='PASS',
                assertions=list(CHECKS[0]+CHECKS[1]), runs=runs,
                outputSha256=hashlib.sha256(json.dumps(runs,sort_keys=True).encode()).hexdigest())


if __name__ == '__main__':
    jar, default, truncate, output = map(Path, sys.argv[1:])
    digest = sha(jar)
    fields = ('artifactSha256','status','truncateReview','harnessSha256','sourceImage','sourceVersion',
              'sourceImageId','failover','cleanupExitCode','remaining','checks')
    runs = [{k:v for k,v in json.loads(path.read_text()).items() if k in fields} for path in (default,truncate)]
    case = evidence(digest, runs)
    with output.open('x') as stream:
        json.dump(dict(formatVersion=3,artifactSha256=digest,releaseQualified=False,cases=[case]),stream,indent=2)
