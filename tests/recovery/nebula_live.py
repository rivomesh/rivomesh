"""Bind the disposable graph fixture to one immutable JAR, with a separate case per direction."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys

from release import ROOT, sha

SCRIPT = 'nebula_live.py'
MARKERS = {
    'SOURCE': ['PASS graph catalog, ranked edge, snapshot, I/U/D, duplicate replay, gap rejection',
               'PASS NebulaGraph -> PostgreSQL snapshot, I/U/D, restart',
               'PASS NebulaGraph changed feed epoch and missing batch refused'],
    'SINK': ['PASS PostgreSQL -> NebulaGraph snapshot, I/U/D, restart'],
}


def evidence(role):
    markers = MARKERS[role]
    scope = ('single partition tag, published feed to PostgreSQL 17.12' if role == 'SOURCE'
             else 'PostgreSQL 17.12 to single partition rm_row projection')
    return dict(script=SCRIPT,variant=[role],scope=scope,version='3.8.0',result='PASS',
                assertions=markers,outputSha256=hashlib.sha256(('\n'.join(markers)+'\n').encode()).hexdigest())


def run(jar, out):
    digest = sha(jar)
    output = subprocess.check_output(['bash','tests/nebulagraph/live.sh',jar.resolve()],
                                     cwd=ROOT,text=True,timeout=600)
    if sha(jar)!=digest or any(output.splitlines().count(s)!=1 for lines in MARKERS.values() for s in lines):
        raise ValueError('incomplete graph fixture or changed artifact')
    with out.open('x') as stream:
        json.dump(dict(formatVersion=3,releaseQualified=False,artifactSha256=digest,
                       cases=[evidence(role) for role in MARKERS]),stream,indent=2)
    print(output)


if __name__=='__main__':
    run(*map(Path,sys.argv[1:]))
