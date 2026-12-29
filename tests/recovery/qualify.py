"""Rebuild the deployed route inventory and exercise the shared recovery contracts."""
import csv
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
T = HERE.parent / 'fixtures/workspace'
sys.path.insert(0, str(T))
from native_coverage import ROUTES


def run(*args):
    return subprocess.check_output(args, text=True)


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def manifest(folder):
    return {name:digest(folder/name) for name in
            ['artifact.sha256','replication.csv','journal.txt','analytics.txt','outbox.txt']}


def inventory(jar, out, tmp):
    cp = os.pathsep.join([str(tmp), str(jar), 'deploy/development/drivers/*'])
    run('javac', '-proc:none', '-cp', cp, '-d', tmp, T/'SourceCapabilityInventory.java',
        T/'OutboxProbe.java', HERE/'JournalTakeover.java', HERE/'OutboxTakeover.java')
    data = run('java', '-cp', cp, 'io.github.rivomesh.platform.SourceCapabilityInventory', '--json')
    routes = tmp/'routes'
    routes.write_text(data)
    print(run(sys.executable, HERE.parent/'replication-report-check.py', routes))
    keys = []
    with (out/'replication.csv').open('w', newline='', encoding='utf-8-sig') as stream:
        writer = csv.writer(stream, lineterminator='\n')
        fields = ['routeId', 'mechanism', 'capabilities', 'operations', 'requirements', 'handoff', 'verification']
        writer.writerow(['product', 'role', *fields, 'noteZh'])
        for item in map(json.loads, data.splitlines()):
            for profile in item['replicationProfiles']:
                values = [profile.get(k) for k in fields]
                writer.writerow([item['id'], item['role'],
                                 *['|'.join(v) if isinstance(v, list) else v for v in values], item.get('noteZh')])
                if item['role']=='SOURCE' and 'SNAPSHOT_AND_INCREMENTAL' in profile['capabilities']:
                    if not {'INSERT','UPDATE','DELETE'} <= set(profile['operations']):
                        raise ValueError(profile)
                    keys.append(item['id']+'/'+profile['routeId'])
    if not {row[0] for row in ROUTES} <= {key.split('/')[0] for key in keys} or len(keys)!=len(set(keys)):
        raise ValueError('missing product or duplicate route')
    listing = tmp/'list'
    listing.write_text('\n'.join(keys))
    java = ['java', '-Dh2.bindAddress=127.0.0.1', '-cp', cp]
    for folder in ['journal','nodes']:
        (tmp/folder).mkdir()
    results = run(*java, 'JournalTakeover', tmp/'journal', listing)
    if results.splitlines() != ['PASS normalized journal takeover '+k for k in keys]:
        raise ValueError('incomplete takeover run')
    (out/'journal.txt').write_text(results)
    (out/'outbox.txt').write_text(run(*java, 'OutboxTakeover', tmp/'nodes'))
    (out/'analytics.txt').write_text(run(sys.executable, T/'analytical_compat.py', jar))
    print(len(keys), 'simulated decoded routes passed')


if __name__ == '__main__':
    jar, out = map(Path, sys.argv[1:3])
    out.mkdir(parents=True, exist_ok=True)
    sha = digest(jar)
    (out/'contracts.json').unlink(missing_ok=True)
    with tempfile.TemporaryDirectory() as folder:
        inventory(jar.resolve(), out, Path(folder))
    if digest(jar)!=sha:
        raise ValueError('artifact changed')
    (out/'artifact.sha256').write_text(sha+'\n')
    (out/'contracts.json').write_text(json.dumps(manifest(out),indent=2)+'\n')
