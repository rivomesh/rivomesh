"""Collect only same-build, isolated MongoDB 8.0 replica set evidence."""
import hashlib
import json
from pathlib import Path
import re
import sys

from release import sha

IMAGE = 'mongo@sha256:479e85ced54ffb8a40dade1dcde2da2a9ae858515b9415e9cc54bfb8f0575d01'
SOURCE = 'MONGODB_SOURCE_SNAPSHOT_CDC_COMMIT_AND_RESUME_VERIFIED'
TARGET = 'MONGODB_TARGET_FULL_CDC_RESTART_AND_COMMIT_RECOVERY_VERIFIED'
BOUNDARIES = ['PASS MongoDB expired oplog rejected','PASS MongoDB recreated collection rejected']


def evidence(version, boundaries):
    if not re.fullmatch(r'8\.0\.\d+',version) or type(boundaries) is not bool:
        raise ValueError('unexpected MongoDB test scope')
    markers=[TARGET,'target primary changed','local '+SOURCE,'postgresql '+SOURCE]
    if boundaries:
        markers.extend(BOUNDARIES)
    return dict(script='mongodb-target-provider.py',variant=['three-voters'],scope='MongoDB with PostgreSQL 17.12',
                version=version,image=IMAGE,result='PASS',assertions=markers,sourceBoundaries=boundaries,
                outputSha256=hashlib.sha256('\n'.join(markers).encode()).hexdigest())


def collect(root,digest,edge=None):
    data=json.loads((root/'acceptance.json').read_text())
    if (data['coreSha256']!=digest or data['previousSha256']!=digest or data['mongoImage']!=IMAGE
            or data['voters']!=3 or data['primaryChanged'] is not True or data['postgres']!='17.12'
            or data['nativeRecovery'] is not True or data['sequence']!=data['previousSequence']+1
            or TARGET not in (root/'native-recovery.log').read_text().splitlines()):
        raise ValueError('incomplete MongoDB recovery or different build')
    for mode in ['local','postgresql']:
        run=data['sourceUpgrade'][mode]
        a,b=run['previous'],run['candidate']
        if (SOURCE not in (root/f'source-{mode}-candidate.log').read_text().splitlines()
                or not a['tokenHash'] or not b['tokenHash'] or a['tokenHash']==b['tokenHash']
                or a['sequence']>=b['sequence'] or any(a[k]!=b[k] for k in
                ('fingerprint','generation','cut','collectionIdentity','snapshotPositions'))):
            raise ValueError('missing resume evidence for '+mode)
    if edge:
        boundary=json.loads((edge/'boundaries.json').read_text())
        log=edge/'boundaries.log'
        if (boundary['outputSha256']!=sha(log) or any(boundary[field]!=data[field] for field in
                ('coreSha256','mongoImage','mongo','voters')) or not set(BOUNDARIES).issubset(log.read_text().splitlines())):
            raise ValueError('incomplete MongoDB negative tests')
    return evidence(data['mongo'],edge is not None)


if __name__=='__main__':
    jar,root,out,*edge=map(Path,sys.argv[1:])
    digest=sha(jar)
    out.write_text(json.dumps(dict(artifactSha256=digest,formatVersion=3,releaseQualified=False,
                                   cases=[collect(root,digest,*edge)]),indent=2)+'\n')
