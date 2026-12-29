"""Exercise the packaged runtime loader with mismatched qualification inputs."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from release import catalog, sha


def negative(jar, matrix):
    original = json.loads(matrix.read_bytes())
    rejected = []
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder)/'matrix.json'
        for scenario in ('pin','artifact','missing-route','duplicate-scope','failed-check','level'):
            data = copy.deepcopy(original)
            row = next(row for row in data['routes'] if row['liveComplete'])
            pin = None
            if scenario=='pin':
                pin = '0'*64
            elif scenario=='artifact':
                data['artifactSha256']='0'*64
            elif scenario=='missing-route':
                data['routes'].remove(row)
            elif scenario=='duplicate-scope':
                row['scopes'].append(row['scopes'][0])
            elif scenario=='failed-check':
                row['scopes'][0]['passed'].remove('RESTART')
            elif scenario=='level':
                row['declared']='INVALID'
            path.write_text(json.dumps(data))
            try:
                catalog(jar,path,pin)
            except subprocess.CalledProcessError as ex:
                if 'QUALIFICATION_' not in (ex.stderr or ''):
                    raise
                rejected.append(scenario)
                continue
            raise ValueError('accepted '+scenario)
    return dict(artifactSha256=sha(jar),rejected=rejected)


if __name__=='__main__':
    print(json.dumps(negative(*map(Path,sys.argv[1:])),indent=2))
