"""Write build-bound H2 evidence only after the complete crash test exits successfully."""
from pathlib import Path
import hashlib
import json
import subprocess
import sys
from release import ROOT,sha

jar,path=map(Path,sys.argv[1:])
digest=sha(jar)
output=subprocess.check_output(['bash',ROOT/'tests/outbox-recovery.sh',jar.resolve()],cwd=ROOT,
                               stderr=subprocess.STDOUT,timeout=300)
markers=['PASS H2_DATABASE -> PostgreSQL snapshot, rollback, replay and resume',
         'PASS H2_DATABASE snapshot, ordered insert/update/delete, resume and gap',
         'PASS PostgreSQL WAL confirms one insert, update and delete',
         'PASS packaged local journal task crash, restart and target readback']
if sha(jar)!=digest or not all(m.encode() in output.splitlines() for m in markers):
    raise ValueError('artifact changed or missing outbox evidence')
path.write_text(json.dumps(dict(artifactSha256=digest,formatVersion=3,releaseQualified=False,
    cases=[dict(task='WS-89',scope='H2 TCP to PostgreSQL 17.12',script='outbox-recovery.sh',
                variant=[],result='PASS',assertions=markers,outputSha256=hashlib.sha256(output).hexdigest())]),indent=2)+'\n')
